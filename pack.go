package vfs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"hanzo.ai/vfs/pkg/backend"
	"hanzo.ai/vfs/pkg/readahead"
)

// packTarget is the size at which the open pack is uploaded. A pack is sealed
// chunks laid end to end; where each lies is in the chunk table, so a pack has no
// header and needs no index of its own. Packs are what keep the object count
// proportional to bytes divided by 16 MiB rather than to chunks. They stay under
// the single-request limit of the S3 backend so each is one PUT.
const packTarget = 16 << 20

// packID names a pack: 128 random bits, since a pack's records are written
// before its bytes are final. Integrity does not rest on the name: every chunk
// is checked against its own hash when read.
type packID [16]byte

func packKey(id packID) string {
	h := hex.EncodeToString(id[:])
	return "pack/" + h[:2] + "/" + h
}

// pack is the open pack of a generation: chunks sealed since the last upload.
type pack struct {
	id  packID
	buf []byte
}

// packRoom is what a pack's buffer holds beyond the size at which it is sent: a frame may
// end past it, by at most a chunk and its seal.
const packRoom = maxChunk + 64<<10

func (p *pack) empty() bool { return len(p.buf) == 0 }

// add appends a sealed frame and returns where it lies.
func (p *pack) add(frame []byte) (where, error) {
	if p.empty() {
		if _, err := rand.Read(p.id[:]); err != nil {
			return where{}, err
		}
		if p.buf == nil {
			p.buf = packSlabs.Get(packTarget + packRoom)[:0]
		}
	}
	w := where{pack: p.id, off: uint64(len(p.buf)), n: uint64(len(frame))}
	p.buf = append(p.buf, frame...)
	return w, nil
}

// packed is a pack that is full, and on its way to the store.
type packed struct {
	id   packID
	buf  []byte
	v    *Volume
	done atomic.Bool
}

// packer lays the sealed chunks of a generation into packs and hands each full one to the
// uploader, whichever worker sealed the chunk. Where a frame lies is decided when it is
// added, so a record that points at it can be written before the pack is on its way.
type packer struct {
	g  *generation
	up *uploader

	mu      sync.Mutex
	cur     pack
	streams [3]pack
}

func (pk *packer) target() int {
	if pk.g != nil && pk.g.v != nil && pk.g.v.cfg.PackTargetBytes > 0 {
		return min(pk.g.v.cfg.PackTargetBytes, packTarget)
	}
	return packTarget
}

func (pk *packer) add(frame []byte) (where, error) {
	pk.mu.Lock()
	defer pk.mu.Unlock()
	w, err := pk.cur.add(frame)
	if err == nil && len(pk.cur.buf) >= packTarget {
		pk.send()
	}
	return w, err
}

func (pk *packer) addClassified(class int, frame []byte) (where, error) {
	if pk.g == nil || pk.g.v == nil || pk.g.v.cfg.PackClassifier == nil {
		if pk.target() == packTarget {
			return pk.add(frame)
		}
		pk.mu.Lock()
		defer pk.mu.Unlock()
		w, err := pk.cur.add(frame)
		if err == nil && len(pk.cur.buf) >= pk.target() {
			pk.send()
		}
		return w, err
	}
	if class < 0 || class >= len(pk.streams) {
		class = 1
	}
	pk.mu.Lock()
	defer pk.mu.Unlock()
	w, err := pk.streams[class].add(frame)
	if err == nil && len(pk.streams[class].buf) >= pk.target() {
		pk.sendStream(class)
	}
	return w, err
}

// flush sends the open pack, whatever its size.
func (pk *packer) flush() {
	pk.mu.Lock()
	defer pk.mu.Unlock()
	if !pk.cur.empty() {
		pk.send()
	}
	for i := range pk.streams {
		if !pk.streams[i].empty() {
			pk.sendStream(i)
		}
	}
}

func (pk *packer) sendStream(class int) {
	saved := pk.cur
	pk.cur = pk.streams[class]
	pk.streams[class] = pack{}
	pk.send()
	pk.cur = saved
}

// send hands the open pack to the uploader. mu is held.
func (pk *packer) send() {
	// A pack is memory made from changes that are already counted, and lives beside them until the
	// store has it. A Volume with a pack on its way waits for the Budget before it makes another; one
	// with none makes one, so that a spent Budget never keeps a publication from starting.
	v := pk.g.v
	for v.packs.Load() > 0 {
		spent, freed := v.mem.full()
		if !spent {
			break
		}
		select {
		case <-freed:
			continue
		case <-pk.up.ctx.Done():
		}
		break
	}
	p := &packed{id: pk.cur.id, buf: pk.cur.buf, v: pk.g.v}
	pk.cur = pack{}
	pk.g.packs = append(pk.g.packs, p)
	p.v.packs.Add(int64(len(p.buf)))
	p.v.mem.add(int64(len(p.buf)))
	pk.up.put(packKey(p.id), p.buf, p.finish)
}

// finish is called when the store has the pack: its bytes are not needed again, and the buffer
// goes back to the pool. The pack was held until now so that a request that was tried again
// read the same bytes.
func (p *packed) finish() {
	n := int64(len(p.buf))
	buf := p.buf
	p.buf = nil
	p.done.Store(true)
	packSlabs.Put(buf)
	if p.v.packs.Add(-n) >= 0 {
		p.v.mem.add(-n)
	}
}

func (v *Volume) chunkNS() []byte {
	ns := make([]byte, 1+len(v.id))
	ns[0] = 'c'
	copy(ns[1:], v.id[:])
	return ns
}

// readChunkPiece reads pc.n bytes of chunk pc.id starting at pc.at into dst.
// Tier 1 checks the in-memory RAM LRU; Tier 2 performs an authenticated sub-chunk
// pread directly from the local NVMe disk cache (1.0x disk read amplification,
// zero backend GETs); Tier 3 coalesces cold misses via singleflight.
func (v *Volume) readChunkPiece(ctx context.Context, root ref, pc piece, dst []byte) error {
	if plain, ok := v.chunks.get(pc.id); ok {
		v.t.sh.getTier().metrics.chunkRAMHits.Add(1)
		copy(dst, plain[pc.at:pc.at+uint64(pc.n)])
		return nil
	}
	if dc := v.t.sh.diskCache(); dc != nil {
		if _, ok := dc.GetRange(v.chunkNS(), pc.id[:], int64(pc.at), dst); ok {
			return nil
		}
	}
	plain, err := v.getChunk(ctx, root, pc.id)
	if err != nil {
		return err
	}
	copy(dst, plain[pc.at:pc.at+uint64(pc.n)])
	return nil
}

// getChunk returns the plaintext of a chunk, checked against its id, reading the chunk
// table of the tree whose root is given. No lock is held: callers that miss the same
// chunk share one fetch.
func (v *Volume) getChunk(ctx context.Context, root ref, id chunkID) ([]byte, error) {
	if p, ok := v.chunks.get(id); ok {
		v.t.sh.getTier().metrics.chunkRAMHits.Add(1)
		return p, nil
	}
	return v.fills.do(ctx, id, func(fetchCtx context.Context) ([]byte, error) {
		return v.fetchChunk(fetchCtx, root, id)
	})
}

func (v *Volume) fetchChunk(ctx context.Context, root ref, id chunkID) ([]byte, error) {
	if p, ok := v.chunks.get(id); ok {
		v.t.sh.getTier().metrics.chunkRAMHits.Add(1)
		return p, nil
	}
	dc := v.t.sh.diskCache()
	if dc != nil {
		if plain, ok := dc.Get(v.chunkNS(), id[:]); ok {
			v.chunks.add(id, plain, int64(len(plain)))
			return plain, nil
		}
	}
	rec, ok, err := v.t.get(ctx, root, keyChunk(id))
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("%w: chunk %x is in no table", ErrCorrupt, id[:6])
	}
	w, err := decodeWhere(rec)
	if err != nil {
		return nil, err
	}
	frame, err := v.be.GetRange(ctx, packKey(w.pack), int64(w.off), int64(w.n))
	if err != nil {
		if errors.Is(err, backend.ErrNotFound) {
			return nil, fmt.Errorf("%w: pack %x is missing", ErrCorrupt, w.pack[:6])
		}
		return nil, fmt.Errorf("vfs: read chunk %x: %w", id[:6], err)
	}
	v.t.sh.getTier().metrics.chunkBackendGETs.Add(1)
	v.t.sh.getTier().metrics.chunkBackendBytes.Add(uint64(len(frame)))
	plain, err := unseal(v.c, chunkAAD(v.id, id), frame)
	if err != nil {
		return nil, fmt.Errorf("vfs: open chunk %x: %w", id[:6], err)
	}
	if sumChunk(plain) != id {
		return nil, fmt.Errorf("%w: chunk %x does not hash to its id", ErrCorrupt, id[:6])
	}
	if dc != nil {
		dc.Put(v.chunkNS(), id[:], plain)
	}
	v.chunks.add(id, plain, int64(len(plain)))
	return plain, nil
}

// fetchChunks returns the validated plaintext for every requested chunk ID,
// coalescing adjacent cache misses from the same pack into single ranged GETs
// when request and byte amplification justify it, while participating in
// per-chunk singleflight with v.fills.
func (v *Volume) fetchChunks(ctx context.Context, root ref, ids []chunkID, pol readahead.CoalescePolicy) (map[chunkID][]byte, error) {
	out := make(map[chunkID][]byte, len(ids))
	var misses []chunkID
	seen := make(map[chunkID]struct{}, len(ids))
	for _, id := range ids {
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		if p, ok := v.chunks.get(id); ok {
			out[id] = p
			continue
		}
		misses = append(misses, id)
	}
	if len(misses) == 0 {
		return out, nil
	}
	if len(misses) == 1 {
		p, err := v.getChunk(ctx, root, misses[0])
		if err != nil {
			return nil, err
		}
		out[misses[0]] = p
		return out, nil
	}

	owned, waited := v.fills.claimBatch(misses)
	var retErr error
	defer func() {
		failErr := retErr
		if failErr == nil {
			failErr = context.Canceled
		}
		for id, c := range owned {
			v.fills.resolve(id, c, nil, failErr)
			delete(owned, id)
		}
	}()

	if len(owned) > 0 {
		if err := v.fetchOwnedCoalesced(ctx, root, owned, out, pol); err != nil {
			retErr = err
			return nil, err
		}
	}

	for id, c := range waited {
		select {
		case <-c.done:
		case <-ctx.Done():
			retErr = ctx.Err()
			return nil, retErr
		}
		if c.err != nil {
			if (errors.Is(c.err, context.Canceled) || errors.Is(c.err, context.DeadlineExceeded)) && ctx.Err() == nil {
				p, err := v.getChunk(ctx, root, id)
				if err != nil {
					retErr = err
					return nil, err
				}
				out[id] = p
				continue
			}
			retErr = c.err
			return nil, c.err
		}
		out[id] = c.v
	}
	return out, nil
}

// prefetchChunks fetches cache-missed chunks into v.chunks using coalesced
// ranged GETs, skipping any chunks already cached or already in flight.
func (v *Volume) prefetchChunks(ctx context.Context, root ref, ids []chunkID, pol readahead.CoalescePolicy) {
	if ctx.Err() != nil || len(ids) == 0 {
		return
	}
	var misses []chunkID
	for _, id := range ids {
		if _, ok := v.chunks.get(id); !ok {
			misses = append(misses, id)
		}
	}
	if len(misses) == 0 {
		return
	}
	owned, _ := v.fills.claimBatch(misses)
	if len(owned) == 0 {
		return
	}
	var retErr error
	defer func() {
		failErr := retErr
		if failErr == nil {
			failErr = context.Canceled
		}
		for id, c := range owned {
			v.fills.resolve(id, c, nil, failErr)
			delete(owned, id)
		}
	}()
	retErr = v.fetchOwnedCoalesced(ctx, root, owned, nil, pol)
}

func (v *Volume) fetchOwnedCoalesced(ctx context.Context, root ref, owned map[chunkID]*flight[[]byte], out map[chunkID][]byte, pol readahead.CoalescePolicy) error {
	type target struct {
		id chunkID
		w  where
	}
	targets := make([]target, 0, len(owned))
	spans := make([]readahead.ChunkSpan, 0, len(owned))
	dc := v.t.sh.diskCache()
	for id := range owned {
		if p, ok := v.chunks.get(id); ok {
			v.t.sh.getTier().metrics.chunkRAMHits.Add(1)
			v.fills.resolve(id, owned[id], p, nil)
			delete(owned, id)
			if out != nil {
				out[id] = p
			}
			continue
		}
		if dc != nil {
			if p, ok := dc.Get(v.chunkNS(), id[:]); ok {
				v.chunks.add(id, p, int64(len(p)))
				v.fills.resolve(id, owned[id], p, nil)
				delete(owned, id)
				if out != nil {
					out[id] = p
				}
				continue
			}
		}
		rec, ok, err := v.t.get(ctx, root, keyChunk(id))
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("%w: chunk %x is in no table", ErrCorrupt, id[:6])
		}
		w, err := decodeWhere(rec)
		if err != nil {
			return err
		}
		idx := len(targets)
		targets = append(targets, target{id: id, w: w})
		spans = append(spans, readahead.ChunkSpan{
			Index:   idx,
			PackKey: packKey(w.pack),
			Offset:  int64(w.off),
			Length:  int64(w.n),
		})
	}
	if len(spans) == 0 {
		return nil
	}

	ranges := readahead.PlanRanges(spans, pol)
	for _, rg := range ranges {
		if err := ctx.Err(); err != nil {
			return err
		}
		buf, err := v.be.GetRange(ctx, rg.PackKey, rg.Offset, rg.Length)
		if err != nil {
			if errors.Is(err, backend.ErrNotFound) {
				t0 := targets[rg.Chunks[0].Index]
				return fmt.Errorf("%w: pack %x is missing", ErrCorrupt, t0.w.pack[:6])
			}
			t0 := targets[rg.Chunks[0].Index]
			return fmt.Errorf("vfs: read chunk %x: %w", t0.id[:6], err)
		}
		v.t.sh.getTier().metrics.chunkBackendGETs.Add(1)
		v.t.sh.getTier().metrics.chunkBackendBytes.Add(uint64(len(buf)))
		for _, cs := range rg.Chunks {
			tg := targets[cs.Index]
			rel := cs.Offset - rg.Offset
			if rel < 0 || rel+cs.Length > int64(len(buf)) {
				return fmt.Errorf("%w: short ranged read for chunk %x", ErrCorrupt, tg.id[:6])
			}
			frame := buf[rel : rel+cs.Length]
			plain, err := unseal(v.c, chunkAAD(v.id, tg.id), frame)
			if err != nil {
				return fmt.Errorf("vfs: open chunk %x: %w", tg.id[:6], err)
			}
			if sumChunk(plain) != tg.id {
				return fmt.Errorf("%w: chunk %x does not hash to its id", ErrCorrupt, tg.id[:6])
			}
			if dc != nil {
				dc.Put(v.chunkNS(), tg.id[:], plain)
			}
			v.chunks.add(tg.id, plain, int64(len(plain)))
			if c, ok := owned[tg.id]; ok {
				v.fills.resolve(tg.id, c, plain, nil)
				delete(owned, tg.id)
			}
			if out != nil {
				out[tg.id] = plain
			}
		}
	}
	return nil
}
