package vfs

import (
	"sort"
	"sync"
)

// Extent represents a contiguous range in a sparse file.
type Extent struct {
	Offset uint64
	Length uint64
	Hash   []byte
}

// RASKIndex implements a compact in-memory range index.
type RASKIndex struct {
	mu      sync.RWMutex
	extents []Extent
}

func NewRASKIndex() *RASKIndex {
	return &RASKIndex{extents: make([]Extent, 0)}
}

// Lookup finds the extent containing the given offset.
func (r *RASKIndex) Lookup(offset uint64) (Extent, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	idx := sort.Search(len(r.extents), func(i int) bool {
		return r.extents[i].Offset > offset
	})

	if idx == 0 {
		return Extent{}, false
	}

	e := r.extents[idx-1]
	if offset < e.Offset+e.Length {
		return e, true
	}
	return Extent{}, false
}

// Insert adds a new extent and maintains order.
func (r *RASKIndex) Insert(e Extent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.extents = append(r.extents, e)
	sort.Slice(r.extents, func(i, j int) bool {
		return r.extents[i].Offset < r.extents[j].Offset
	})
}
