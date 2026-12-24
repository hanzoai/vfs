package vfs

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"sync"
	"time"

	"hanzo.ai/vfs/internal/blake3"
	"hanzo.ai/vfs/pkg/backend"
)

const (
	// DefaultGrace is the default minimum age an unmarked object must reach (by
	// the store's own clock) before Collect deletes it (SPECIFICATION 11.1).
	DefaultGrace = 10 * time.Minute

	// storeClockGranularity is the extra second added to Grace to account for
	// stores such as S3 that report Object.Modified truncated down to whole
	// seconds (SPECIFICATION 11.1).
	storeClockGranularity = time.Second

	defaultCollectConcurrency = 8
	maxCollectConcurrency     = 64
	gcProbeExtName            = "gc"
)

// ErrCollectInProgress is returned by TriggerCollect when a collection is
// already running on the same Volume.
var ErrCollectInProgress = errors.New("vfs: collection already in progress")

// activeCollects tracks in-flight asynchronous collections per Volume without
// adding lock contention to Volume's write path.
var activeCollects sync.Map

// CollectOptions configures online mark-and-sweep reclamation (SPECIFICATION 11.1).
type CollectOptions struct {
	// Grace is the minimum age an unmarked object must reach, measured by the
	// store's own clock, before it is deleted. Zero uses DefaultGrace.
	// Negative values are rejected with fs.ErrInvalid.
	Grace time.Duration

	// DryRun marks live objects and computes what would be reclaimed without
	// deleting any shards or packs.
	DryRun bool

	// Concurrency bounds parallel Delete calls during sweep. Zero uses 8.
	Concurrency int

	// Retained lists additional committed Heads (for example live snapshots)
	// whose reachable shards and packs must be preserved.
	Retained []Head

	// RetainedRoots lists additional metadata tree roots whose reachable shards
	// and packs must be preserved.
	RetainedRoots [][32]byte
}

// CollectReport summarizes one online collection pass.
type CollectReport struct {
	Seq       uint64    // Head.Seq of the committed Head marked from
	StoreTime time.Time // store clock time learned via probe
	Grace     time.Duration
	DryRun    bool

	LiveShards int
	LivePacks  int
	LiveBytes  int64

	ReclaimedShards int
	ReclaimedPacks  int
	ReclaimedBytes  int64

	SkippedYoung      int
	SkippedYoungBytes int64

	JournalSegmentsReclaimed uint64
	JournalBytesReclaimed    uint64

	// Unknown lists keys in the store whose shape is not a known Volume object
	// (head, valid meta/, valid pack/, or valid ext/). They are never deleted
	// (SPECIFICATION 3.1).
	Unknown []string
}

// CollectResult is the asynchronous outcome delivered by TriggerCollect.
type CollectResult struct {
	Report *CollectReport
	Err    error
}

// Head returns a snapshot of the Volume's last committed Head.
func (v *Volume) Head() Head {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.head
}

// ReclaimJournal reclaims any local journal segments whose records are all
// published to the object store. It does file I/O off the write path without
// blocking Append or Sync, and is a no-op on a read-only Volume.
func (v *Volume) ReclaimJournal() (segments uint64, bytes uint64, err error) {
	if v.led == nil {
		return 0, 0, nil
	}
	j := v.led.j
	before := j.Stats()
	if err := j.Reclaim(); err != nil {
		if st := j.State(); st.Err != nil {
			v.mu.Lock()
			v.failed = st.Err
			v.mu.Unlock()
		}
		after := j.Stats()
		return after.ReclaimedSegments - before.ReclaimedSegments,
			after.ReclaimedBytes - before.ReclaimedBytes, err
	}
	after := j.Stats()
	return after.ReclaimedSegments - before.ReclaimedSegments,
		after.ReclaimedBytes - before.ReclaimedBytes, nil
}

// Collect runs online mark-and-sweep garbage collection on the Volume at
// cfg.Backend without claiming a Round or blocking concurrent writers
// (SPECIFICATION 11.1). It does not close cfg.Backend.
func Collect(ctx context.Context, cfg Config, opts CollectOptions) (*CollectReport, error) {
	cfg, err := cfg.valid()
	if err != nil {
		return nil, err
	}
	cfg.Round = 0
	v := newVolume(cfg)
	return v.collect(ctx, opts, false)
}

// Collect runs online reclamation on v without blocking concurrent writes:
// if v is attached with a local journal it reclaims published journal segments,
// then performs mark-and-sweep over the object store preserving the committed
// Head, any in-memory root on v, and every retained snapshot root in opts.
func (v *Volume) Collect(ctx context.Context, opts CollectOptions) (*CollectReport, error) {
	return v.collect(ctx, opts, true)
}

// TriggerCollect starts v.Collect asynchronously in a background goroutine and
// returns a channel that receives one CollectResult when done. If a collection
// is already running on v, the channel immediately yields ErrCollectInProgress.
func (v *Volume) TriggerCollect(ctx context.Context, opts CollectOptions) <-chan CollectResult {
	ch := make(chan CollectResult, 1)
	if _, loaded := activeCollects.LoadOrStore(v, struct{}{}); loaded {
		ch <- CollectResult{Err: ErrCollectInProgress}
		return ch
	}
	go func() {
		defer activeCollects.Delete(v)
		rep, err := v.Collect(ctx, opts)
		ch <- CollectResult{Report: rep, Err: err}
	}()
	return ch
}

type gcCandidate struct {
	key  string
	size int64
	mod  time.Time
	pack bool
}

func (v *Volume) collect(ctx context.Context, opts CollectOptions, liveVol bool) (*CollectReport, error) {
	if opts.Grace < 0 {
		return nil, fmt.Errorf("%w: grace duration must be non-negative", fs.ErrInvalid)
	}
	grace := opts.Grace
	if grace == 0 {
		grace = DefaultGrace
	}
	conc := opts.Concurrency
	if conc <= 0 {
		conc = defaultCollectConcurrency
	}
	if conc > maxCollectConcurrency {
		conc = maxCollectConcurrency
	}

	rep := &CollectReport{
		Grace:  grace,
		DryRun: opts.DryRun,
	}

	// Reclaim any published local journal segments off the write path.
	if liveVol && v.led != nil {
		segs, bytes, err := v.ReclaimJournal()
		rep.JournalSegmentsReclaimed = segs
		rep.JournalBytesReclaimed = bytes
		if err != nil {
			return rep, err
		}
	}

	// 1. Read the initial Head to verify the Volume exists, reject unknown
	// Needs bits (SPEC 11.1), and obtain ID/Seed for the store-clock probe.
	h0, err := v.fetchHead(ctx)
	if err != nil {
		return rep, err
	}

	// 2. Learn the store's own clock BEFORE listing by writing a sealed
	// extension probe object, listing it, and deleting it (SPEC 11.1).
	// Probing before List is conservative: storeNow <= actual time during List.
	storeNow, probeKey, err := v.probeStoreClock(ctx, h0)
	if err != nil {
		return rep, err
	}
	rep.StoreTime = storeNow

	// 3. List all objects in the store before reading the Head we mark from
	// (SPEC 11.1: "marks from the Head it reads after the listing, not before,
	// so a commit that landed during the listing is marked").
	candidates, unknown, err := v.listCandidates(ctx, probeKey)
	if err != nil {
		return rep, err
	}
	sort.Strings(unknown)
	rep.Unknown = unknown

	// 4. Read the committed Head AFTER listing and mark every reachable shard
	// and pack from it, from any live in-memory root on v, and from every
	// retained snapshot root.
	h, err := v.fetchHead(ctx)
	if err != nil {
		return rep, err
	}
	if h.ID != h0.ID {
		return rep, fmt.Errorf("%w: volume id changed during collection", ErrCorrupt)
	}
	rep.Seq = h.Seq

	roots := make([]ref, 0, 1+len(opts.Retained)+len(opts.RetainedRoots)+2)
	roots = append(roots, h.Root)
	for _, rh := range opts.Retained {
		if rh.ID != (volumeID{}) && rh.ID != h.ID {
			return rep, fmt.Errorf("%w: retained head belongs to another volume", fs.ErrInvalid)
		}
		if rh.Root != none {
			roots = append(roots, rh.Root)
		}
	}
	for _, r := range opts.RetainedRoots {
		if rf := ref(r); rf != none {
			roots = append(roots, rf)
		}
	}
	if liveVol {
		v.mu.RLock()
		if v.root != none {
			roots = append(roots, v.root)
		}
		if v.gen != nil && v.gen.root != none {
			roots = append(roots, v.gen.root)
		}
		v.mu.RUnlock()
	}

	markedShards, markedPacks, err := v.markRoots(ctx, h.ID, roots)
	if err != nil {
		return rep, err
	}

	// 5. Sweep: delete only unmarked meta/ and pack/ objects whose store-clock
	// modification time is strictly older than grace + storeClockGranularity.
	cutoff := storeNow.Add(-(grace + storeClockGranularity))
	var toDelete []gcCandidate
	for _, c := range candidates {
		marked := false
		if c.pack {
			marked = markedPacks[c.key]
		} else {
			marked = markedShards[c.key]
		}
		if marked {
			if c.pack {
				rep.LivePacks++
			} else {
				rep.LiveShards++
			}
			rep.LiveBytes += c.size
			continue
		}
		if !c.mod.Before(cutoff) {
			rep.SkippedYoung++
			rep.SkippedYoungBytes += c.size
			continue
		}
		toDelete = append(toDelete, c)
	}

	if opts.DryRun || len(toDelete) == 0 {
		for _, c := range toDelete {
			if c.pack {
				rep.ReclaimedPacks++
			} else {
				rep.ReclaimedShards++
			}
			rep.ReclaimedBytes += c.size
		}
		return rep, nil
	}

	if err := v.sweepCandidates(ctx, toDelete, conc, rep); err != nil {
		return rep, err
	}
	return rep, nil
}

func (v *Volume) fetchHead(ctx context.Context) (Head, error) {
	payload, _, err := v.fence.Get(ctx, headKey)
	if err != nil {
		if errors.Is(err, backend.ErrNotFound) {
			return Head{}, fmt.Errorf("vfs: no volume at %s: %w", v.be, fs.ErrNotExist)
		}
		return Head{}, err
	}
	return v.readHead(payload)
}

func (v *Volume) probeStoreClock(ctx context.Context, h Head) (time.Time, string, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return time.Time{}, "", err
	}
	rest := extRest(h.Seed, gcProbeExtName, nonce[:])
	probeKey := extObjectKey(gcProbeExtName, rest)
	sealed, err := seal(v.c, extAAD(h.ID, gcProbeExtName, rest), nil)
	if err != nil {
		return time.Time{}, "", err
	}
	if err := v.be.Put(ctx, probeKey, sealed); err != nil {
		return time.Time{}, "", fmt.Errorf("vfs: collect clock probe write: %w", err)
	}
	defer func() {
		_ = v.be.Delete(context.WithoutCancel(ctx), probeKey)
	}()

	objs, errCh := v.be.List(ctx, probeKey)
	var storeNow time.Time
	found := false
	for obj := range objs {
		if obj.Key == probeKey {
			storeNow = obj.Modified
			found = true
		}
	}
	if err := <-errCh; err != nil {
		return time.Time{}, "", fmt.Errorf("vfs: collect clock probe list: %w", err)
	}
	if !found || storeNow.IsZero() {
		return time.Time{}, "", errors.New("vfs: collect clock probe returned no modification time")
	}
	if err := v.be.Delete(ctx, probeKey); err != nil {
		return time.Time{}, "", fmt.Errorf("vfs: collect clock probe delete: %w", err)
	}
	return storeNow, probeKey, nil
}

func (v *Volume) listCandidates(ctx context.Context, probeKey string) ([]gcCandidate, []string, error) {
	objs, errCh := v.be.List(ctx, "")
	var candidates []gcCandidate
	var unknown []string
	for obj := range objs {
		switch {
		case obj.Key == headKey || obj.Key == probeKey:
		case isShardKey(obj.Key):
			candidates = append(candidates, gcCandidate{key: obj.Key, size: obj.Size, mod: obj.Modified})
		case isPackKey(obj.Key):
			candidates = append(candidates, gcCandidate{key: obj.Key, size: obj.Size, mod: obj.Modified, pack: true})
		case isExtKey(obj.Key):
		default:
			unknown = append(unknown, obj.Key)
		}
	}
	if err := <-errCh; err != nil {
		return nil, nil, err
	}
	return candidates, unknown, nil
}

func (v *Volume) markRoots(ctx context.Context, id volumeID, roots []ref) (map[string]bool, map[string]bool, error) {
	markedShards := map[string]bool{}
	markedPacks := map[string]bool{}
	seen := map[ref]bool{}
	aad := shardAAD(id)

	var walk func(rf ref) error
	walk = func(rf ref) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if rf == none || seen[rf] {
			return nil
		}
		seen[rf] = true
		key := shardKey(rf)
		markedShards[key] = true

		sealed, _, err := v.be.Get(ctx, key, maxShard)
		if err != nil {
			return fmt.Errorf("vfs: collect mark shard %s: %w", key, err)
		}
		if blake3.Sum(sealed) != rf {
			return fmt.Errorf("%w: shard %s hash mismatch during collect", ErrCorrupt, key)
		}
		plain, err := unseal(v.c, aad, sealed)
		if err != nil {
			return fmt.Errorf("vfs: collect unseal shard %s: %w", key, err)
		}
		n, err := decodeNode(plain)
		if err != nil {
			return fmt.Errorf("vfs: collect decode shard %s: %w", key, err)
		}
		if n.level > 0 {
			for _, val := range n.vals {
				if err := walk(ref(val)); err != nil {
					return err
				}
			}
			return nil
		}
		for i, k := range n.keys {
			if len(k) > 0 && k[0] == tChunk {
				w, err := decodeWhere(n.vals[i])
				if err != nil {
					return fmt.Errorf("vfs: collect decode chunk %s: %w", key, err)
				}
				markedPacks[packKey(w.pack)] = true
			}
		}
		return nil
	}

	for _, r := range roots {
		if err := walk(r); err != nil {
			return nil, nil, err
		}
	}
	return markedShards, markedPacks, nil
}

func (v *Volume) sweepCandidates(ctx context.Context, items []gcCandidate, conc int, rep *CollectReport) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan gcCandidate)
	var (
		mu       sync.Mutex
		firstErr error
		wg       sync.WaitGroup
	)
	workers := min(conc, len(items))
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for c := range jobs {
				if err := v.be.Delete(ctx, c.key); err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
						cancel()
					}
					mu.Unlock()
					return
				}
				mu.Lock()
				if c.pack {
					rep.ReclaimedPacks++
				} else {
					rep.ReclaimedShards++
				}
				rep.ReclaimedBytes += c.size
				mu.Unlock()
			}
		}()
	}

	for _, c := range items {
		select {
		case jobs <- c:
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			if firstErr != nil {
				return firstErr
			}
			return ctx.Err()
		}
	}
	close(jobs)
	wg.Wait()
	return firstErr
}

// isShardKey reports whether key has the exact shape meta/<2 lower hex>/<64 lower hex>
// with the 2-hex prefix matching the first byte of the hash (SPECIFICATION 3).
func isShardKey(key string) bool {
	if len(key) != 5+2+1+64 || !strings.HasPrefix(key, "meta/") || key[7] != '/' {
		return false
	}
	prefix, rest := key[5:7], key[8:]
	return isLowerHex(prefix) && isLowerHex(rest) && rest[:2] == prefix
}

// isPackKey reports whether key has the exact shape pack/<2 lower hex>/<32 lower hex>
// with the 2-hex prefix matching the first byte of the id (SPECIFICATION 3).
func isPackKey(key string) bool {
	if len(key) != 5+2+1+32 || !strings.HasPrefix(key, "pack/") || key[7] != '/' {
		return false
	}
	prefix, rest := key[5:7], key[8:]
	return isLowerHex(prefix) && isLowerHex(rest) && rest[:2] == prefix
}

// isExtKey reports whether key has the exact shape ext/<name>/<64 lower hex>
// where <name> is 1 to 32 bytes of a-z, 0-9, or - (SPECIFICATION 3.1).
func isExtKey(key string) bool {
	if !strings.HasPrefix(key, "ext/") {
		return false
	}
	rem := key[4:]
	name, rest, ok := strings.Cut(rem, "/")
	if !ok || len(name) == 0 || len(name) > 32 || len(rest) != 64 || !isLowerHex(rest) {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}

func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return len(s) > 0
}
