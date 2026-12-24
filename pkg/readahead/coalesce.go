// Package readahead implements adaptive sequential read-ahead and same-pack
// range-request coalescing for hanzoai/vfs (HIP-1342, issue #19).
package readahead

import (
	"cmp"
	"slices"
)

// Default coalescing bounds. Gaps up to 64 KiB within the same pack are bridged
// into one ranged GET only when the combined span stays within 8 MiB and the
// byte amplification ratio (bytesFetched / bytesUsed) does not exceed 1.25x.
const (
	DefaultMaxGapBytes      int64   = 64 << 10
	DefaultMaxSpanBytes     int64   = 8 << 20
	DefaultMaxAmplification float64 = 1.25
	DefaultMaxChunksPerSpan int     = 16
)

// ChunkSpan identifies a sealed chunk frame inside a pack object.
type ChunkSpan struct {
	Index   int    // caller-supplied index into the request slice
	PackKey string // backend key of the pack (e.g. "pack/ab/...")
	Offset  int64  // byte offset inside the pack
	Length  int64  // byte length of the sealed frame
}

// End returns the exclusive end byte offset of the span.
func (s ChunkSpan) End() int64 { return s.Offset + s.Length }

// CoalescePolicy controls when adjacent reads from the same pack are merged
// into a single ranged GET.
type CoalescePolicy struct {
	MaxGapBytes      int64   // maximum unused gap between consecutive chunks to bridge
	MaxSpanBytes     int64   // maximum total length of one coalesced ranged GET
	MaxAmplification float64 // maximum allowed totalSpanBytes / usefulBytes (>= 1.0)
	MaxChunksPerSpan int     // maximum chunks combined into one ranged GET
}

// DefaultCoalescePolicy returns the default pack range-request coalescing policy.
func DefaultCoalescePolicy() CoalescePolicy {
	return CoalescePolicy{
		MaxGapBytes:      DefaultMaxGapBytes,
		MaxSpanBytes:     DefaultMaxSpanBytes,
		MaxAmplification: DefaultMaxAmplification,
		MaxChunksPerSpan: DefaultMaxChunksPerSpan,
	}
}

func (p CoalescePolicy) normalized() CoalescePolicy {
	if p.MaxGapBytes < 0 {
		p.MaxGapBytes = 0
	}
	if p.MaxSpanBytes <= 0 {
		p.MaxSpanBytes = DefaultMaxSpanBytes
	}
	if p.MaxAmplification < 1.0 {
		p.MaxAmplification = 1.0
	}
	if p.MaxChunksPerSpan <= 0 {
		p.MaxChunksPerSpan = DefaultMaxChunksPerSpan
	}
	return p
}

// CoalescedRange is one planned ranged GET against a single pack object.
type CoalescedRange struct {
	PackKey     string
	Offset      int64
	Length      int64
	UsefulBytes int64
	Chunks      []ChunkSpan
}

// Amplification returns the ratio of bytes fetched to useful bytes requested.
func (r CoalescedRange) Amplification() float64 {
	if r.UsefulBytes <= 0 {
		return 1.0
	}
	return float64(r.Length) / float64(r.UsefulBytes)
}

// PlanRanges groups chunk spans by pack, sorts each pack's spans by offset,
// and coalesces adjacent reads into single ranged GETs whenever the gap,
// total span bound, chunk count, and byte amplification ratio justify it.
func PlanRanges(spans []ChunkSpan, policy CoalescePolicy) []CoalescedRange {
	if len(spans) == 0 {
		return nil
	}
	pol := policy.normalized()

	sorted := make([]ChunkSpan, 0, len(spans))
	for _, s := range spans {
		if s.Length <= 0 || s.Offset < 0 {
			continue
		}
		sorted = append(sorted, s)
	}
	if len(sorted) == 0 {
		return nil
	}

	slices.SortFunc(sorted, func(a, b ChunkSpan) int {
		if c := cmp.Compare(a.PackKey, b.PackKey); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Offset, b.Offset); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Length, b.Length); c != 0 {
			return c
		}
		return cmp.Compare(a.Index, b.Index)
	})

	var out []CoalescedRange
	cur := CoalescedRange{
		PackKey:     sorted[0].PackKey,
		Offset:      sorted[0].Offset,
		Length:      sorted[0].Length,
		UsefulBytes: sorted[0].Length,
		Chunks:      []ChunkSpan{sorted[0]},
	}
	curEnd := sorted[0].End()

	for _, next := range sorted[1:] {
		if next.PackKey != cur.PackKey {
			out = append(out, cur)
			cur = CoalescedRange{
				PackKey:     next.PackKey,
				Offset:      next.Offset,
				Length:      next.Length,
				UsefulBytes: next.Length,
				Chunks:      []ChunkSpan{next},
			}
			curEnd = next.End()
			continue
		}

		// Compute union contribution of next against the current range.
		gap := next.Offset - curEnd
		newEnd := max(curEnd, next.End())
		newSpan := newEnd - cur.Offset

		// Useful bytes increase only by the non-overlapping portion of next.
		addedUseful := next.Length
		if next.Offset < curEnd {
			overlap := min(curEnd, next.End()) - next.Offset
			addedUseful = max(int64(0), next.Length-overlap)
		}
		newUseful := cur.UsefulBytes + addedUseful

		canMerge := gap <= pol.MaxGapBytes &&
			newSpan <= pol.MaxSpanBytes &&
			len(cur.Chunks) < pol.MaxChunksPerSpan &&
			newUseful > 0 &&
			float64(newSpan)/float64(newUseful) <= pol.MaxAmplification

		if canMerge {
			cur.Length = newSpan
			cur.UsefulBytes = newUseful
			cur.Chunks = append(cur.Chunks, next)
			curEnd = newEnd
		} else {
			out = append(out, cur)
			cur = CoalescedRange{
				PackKey:     next.PackKey,
				Offset:      next.Offset,
				Length:      next.Length,
				UsefulBytes: next.Length,
				Chunks:      []ChunkSpan{next},
			}
			curEnd = next.End()
		}
	}
	out = append(out, cur)
	return out
}
