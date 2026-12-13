package vfs

import (
	"fmt"
	"testing"
)

func BenchmarkRASKLookup(b *testing.B) {
	idx := NewRASKIndex()
	for i := 0; i < 10000; i++ {
		idx.Insert(Extent{Offset: uint64(i * 1024), Length: 1024})
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx.Lookup(uint64(5000 * 1024))
	}
}

func TestRASKCorrectness(t *testing.T) {
	idx := NewRASKIndex()
	idx.Insert(Extent{Offset: 0, Length: 100})
	idx.Insert(Extent{Offset: 200, Length: 100})

	if _, ok := idx.Lookup(50); !ok {
		t.Errorf("Failed to find existing extent")
	}
	if _, ok := idx.Lookup(150); ok {
		t.Errorf("Found non-existent extent")
	}
}
