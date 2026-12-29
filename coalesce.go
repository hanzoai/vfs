// Copyright 2025 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package vfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"hanzo.ai/vfs/pkg/backend"
)

// maxCoalescedSpan caps one coalesced backend.GetRange span so memory and
// tail latency stay bounded even on large multi-chunk reads.
const (
	maxCoalescedSpan = 4 << 20
	maxCoalesceGap   = 256 << 10
)

type coalescePolicy struct {
	enabled bool
	maxGap  uint64
}

var coalescePolicies sync.Map // *Volume -> coalescePolicy

// SetCoalesceReads enables or disables coalescing adjacent uncached chunk
// reads from the same pack into a single backend.GetRange call (HIP-1345,
// CETOFS). When enabled, maxGap bounds the skipped byte gap tolerated between
// two frames in one GetRange (0 merges strictly contiguous frames; capped at
// 256 KiB). Every frame is still independently unsealed against
// chunkAAD(volumeID, chunkID) and verified against its BLAKE3 chunk ID.
func (v *Volume) SetCoalesceReads(enabled bool, maxGap int64) {
	if !enabled {
		coalescePolicies.Delete(v)
		return
	}
	if maxGap < 0 {
		maxGap = 0
	}
	if maxGap > maxCoalesceGap {
		maxGap = maxCoalesceGap
	}
	coalescePolicies.Store(v, coalescePolicy{enabled: true, maxGap: uint64(maxGap)})
}

func (v *Volume) coalesceSetting() (coalescePolicy, bool) {
	val, ok := coalescePolicies.Load(v)
	if !ok {
		return coalescePolicy{}, false
	}
	p := val.(coalescePolicy)
	return p, p.enabled
}

type locatedChunk struct {
	id chunkID
	w  where
}

// fetchCoalesced satisfies a multi-piece read by merging adjacent uncached
// chunks stored in the same pack into a single backend.GetRange call.
func (v *Volume) fetchCoalesced(ctx context.Context, root ref, pieces []piece, p []byte, maxGap uint64) error {
	resolved := make(map[chunkID][]byte, len(pieces))
	var missing []chunkID
	seen := make(map[chunkID]struct{}, len(pieces))
	for _, pc := range pieces {
		if _, ok := resolved[pc.id]; ok {
			continue
		}
		if plain, ok := v.chunks.get(pc.id); ok {
			resolved[pc.id] = plain
			continue
		}
		if _, dup := seen[pc.id]; !dup {
			seen[pc.id] = struct{}{}
			missing = append(missing, pc.id)
		}
	}

	if len(missing) == 1 {
		plain, err := v.getChunk(ctx, root, missing[0])
		if err != nil {
			return err
		}
		resolved[missing[0]] = plain
	} else if len(missing) > 1 {
		locs := make([]locatedChunk, 0, len(missing))
		for _, id := range missing {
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
			locs = append(locs, locatedChunk{id: id, w: w})
		}

		// Parallel workers seal chunks in completion order, so a file's chunks
		// often land in the same pack out of file-offset order. Sort by
		// (pack, off) before grouping runs so contiguous frames coalesce.
		slices.SortFunc(locs, func(a, b locatedChunk) int {
			if c := bytes.Compare(a.w.pack[:], b.w.pack[:]); c != 0 {
				return c
			}
			switch {
			case a.w.off < b.w.off:
				return -1
			case a.w.off > b.w.off:
				return 1
			default:
				return 0
			}
		})

		for i := 0; i < len(locs); {
			j := i + 1
			pack := locs[i].w.pack
			start := locs[i].w.off
			end := locs[i].w.off + locs[i].w.n
			for j < len(locs) {
				next := locs[j].w
				if next.pack != pack || next.off < end {
					break
				}
				gap := next.off - end
				nextEnd := next.off + next.n
				if gap > maxGap || nextEnd-start > maxCoalescedSpan {
					break
				}
				end = nextEnd
				j++
			}
			if j-i == 1 {
				plain, err := v.getChunk(ctx, root, locs[i].id)
				if err != nil {
					return err
				}
				resolved[locs[i].id] = plain
			} else {
				span := end - start
				buf, err := v.be.GetRange(ctx, packKey(pack), int64(start), int64(span))
				if err != nil {
					if errors.Is(err, backend.ErrNotFound) {
						return fmt.Errorf("%w: pack %x is missing", ErrCorrupt, pack[:6])
					}
					return fmt.Errorf("vfs: read coalesced pack %x: %w", pack[:6], err)
				}
				if uint64(len(buf)) < span {
					return fmt.Errorf("%w: pack %x short range read: got %d want %d", ErrCorrupt, pack[:6], len(buf), span)
				}
				for k := i; k < j; k++ {
					lc := locs[k]
					rel := lc.w.off - start
					frame := buf[rel : rel+lc.w.n]
					plain, err := unseal(v.c, chunkAAD(v.id, lc.id), frame)
					if err != nil {
						return fmt.Errorf("vfs: open chunk %x: %w", lc.id[:6], err)
					}
					if sumChunk(plain) != lc.id {
						return fmt.Errorf("%w: chunk %x does not hash to its id", ErrCorrupt, lc.id[:6])
					}
					v.chunks.add(lc.id, plain, int64(len(plain)))
					resolved[lc.id] = plain
				}
			}
			i = j
		}
	}

	for _, pc := range pieces {
		plain := resolved[pc.id]
		copy(p[pc.to:pc.to+pc.n], plain[pc.at:])
	}
	return nil
}
