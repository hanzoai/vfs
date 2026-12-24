package chunkcache

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"hanzo.ai/vfs/internal/blake3"
)

func makeChunk(t *testing.T, size int) ([]byte, []byte) {
	t.Helper()
	data := make([]byte, size)
	if _, err := rand.Read(data); err != nil {
		t.Fatal(err)
	}
	sum := blake3.Sum(data)
	return sum[:], data
}

func TestCachePutGetRangeAndAmplification(t *testing.T) {
	dir := t.TempDir()
	c, err := Open(Config{Dir: dir, MaxBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	ns := []byte("vol-1")
	key, data := makeChunk(t, 512<<10) // 512 KiB chunk

	if !c.Put(ns, key, data) {
		t.Fatal("Put returned false")
	}

	// Sub-chunk 4 KiB range read: must return exact bytes with 1.0x read amplification.
	const readOff = 128 << 10
	const readLen = 4096
	dst := make([]byte, readLen)
	n, ok := c.GetRange(ns, key, readOff, dst)
	if !ok || n != readLen {
		t.Fatalf("GetRange = (%d, %v), want (%d, true)", n, ok, readLen)
	}
	if !bytes.Equal(dst, data[readOff:readOff+readLen]) {
		t.Fatal("GetRange bytes mismatch")
	}

	st := c.Stats()
	if st.RangeHits != 1 || st.DiskReadBytes != readLen || st.RequestedBytes != readLen {
		t.Fatalf("unexpected stats after GetRange: %+v", st)
	}
	if amp := st.ReadAmplification(); amp != 1.0 {
		t.Fatalf("ReadAmplification = %.3f, want 1.000", amp)
	}

	// Unaligned sub-chunk range read also returns exact bytes at 1.0x amplification.
	unaligned := make([]byte, 1337)
	n, ok = c.GetRange(ns, key, 4099, unaligned)
	if !ok || n != 1337 || !bytes.Equal(unaligned, data[4099:4099+1337]) {
		t.Fatalf("unaligned GetRange failed: n=%d ok=%v", n, ok)
	}

	// Full chunk read.
	got, ok := c.Get(ns, key)
	if !ok || !bytes.Equal(got, data) {
		t.Fatalf("Get failed: ok=%v len=%d", ok, len(got))
	}
}

func TestCacheStrictByteBound(t *testing.T) {
	dir := t.TempDir()
	const chunkSz = 64 << 10
	const capBytes = 4 * chunkSz
	c, err := Open(Config{Dir: dir, MaxBytes: capBytes, DisableAdmission: true})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	ns := []byte("vol-bound")
	for i := 0; i < 12; i++ {
		k, d := makeChunk(t, chunkSz)
		c.Put(ns, k, d)
		if st := c.Stats(); st.UsedBytes > capBytes {
			t.Fatalf("UsedBytes %d exceeded cap %d after insert %d", st.UsedBytes, capBytes, i)
		}
	}
	st := c.Stats()
	if st.Entries != 4 || st.UsedBytes != capBytes || st.Evictions != 8 {
		t.Fatalf("unexpected bound stats: %+v", st)
	}

	// Oversized entry exceeding MaxBytes is refused.
	bigK, bigD := makeChunk(t, capBytes+1)
	if c.Put(ns, bigK, bigD) {
		t.Fatal("Put admitted entry larger than MaxBytes")
	}
}

func TestCacheTinyLFUAdmissionScanResistance(t *testing.T) {
	const chunkSz = 16 << 10
	const slots = 8
	const capBytes = slots * chunkSz

	ns := []byte("vol-lfu")
	type item struct{ k, d []byte }
	hot := make([]item, slots)
	for i := range hot {
		k, d := makeChunk(t, chunkSz)
		hot[i] = item{k, d}
	}
	scan := make([]item, slots*4)
	for i := range scan {
		k, d := makeChunk(t, chunkSz)
		scan[i] = item{k, d}
	}

	runWorkload := func(disableAdmission bool) (hotHits int, rejected uint64) {
		c, err := Open(Config{Dir: t.TempDir(), MaxBytes: capBytes, DisableAdmission: disableAdmission})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		// Populate and warm hot working set repeatedly.
		for _, it := range hot {
			c.Put(ns, it.k, it.d)
		}
		for round := 0; round < 6; round++ {
			for _, it := range hot {
				if _, ok := c.Get(ns, it.k); !ok {
					t.Fatalf("hot item missing during warmup")
				}
			}
		}
		// One-hit sequential scan of 4x cache capacity.
		for _, it := range scan {
			c.Put(ns, it.k, it.d)
		}
		// Measure how many hot working-set items survived.
		for _, it := range hot {
			if _, ok := c.Get(ns, it.k); ok {
				hotHits++
			}
		}
		return hotHits, c.Stats().Rejected
	}

	lruHits, _ := runWorkload(true)
	lfuHits, rejected := runWorkload(false)
	if lruHits != 0 {
		t.Fatalf("pure LRU kept %d hot items after 4x scan, want 0", lruHits)
	}
	if lfuHits != slots {
		t.Fatalf("TinyLFU kept %d/%d hot items after 4x scan, want all %d", lfuHits, slots, slots)
	}
	if rejected == 0 {
		t.Fatal("TinyLFU reported 0 rejections during scan")
	}
}

func TestCacheCorruptFileSelfHeals(t *testing.T) {
	dir := t.TempDir()
	c, err := Open(Config{Dir: dir, MaxBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	ns := []byte("vol-corrupt")
	k, d := makeChunk(t, 64<<10)
	if !c.Put(ns, k, d) {
		t.Fatal("Put failed")
	}

	// Flip 1 bit in the cached file on NVMe.
	p := filepath.Join(dir, hex.EncodeToString(ns), hex.EncodeToString(k)[:2], hex.EncodeToString(k)+".chk")
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	raw[8192] ^= 0x01
	if err := os.WriteFile(p, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	// Sub-chunk range read on the corrupted 4 KiB block must detect corruption and evict.
	dst := make([]byte, 4096)
	if _, ok := c.GetRange(ns, k, 8192, dst); ok {
		t.Fatal("GetRange returned ok on corrupted block")
	}
	if st := c.Stats(); st.CorruptEvictions != 1 || st.Entries != 0 {
		t.Fatalf("expected 1 corrupt eviction and 0 entries, got %+v", st)
	}
	if _, err := os.Stat(p); !os.IsNotExist(err) {
		t.Fatalf("corrupt file still exists on disk: %v", err)
	}

	// Re-admit clean chunk, corrupt again, and verify full Get also detects and evicts.
	if !c.Put(ns, k, d) {
		t.Fatal("re-Put failed")
	}
	raw, _ = os.ReadFile(p)
	raw[100] ^= 0x80
	_ = os.WriteFile(p, raw, 0o600)
	if _, ok := c.Get(ns, k); ok {
		t.Fatal("Get returned ok on corrupted chunk")
	}
	if st := c.Stats(); st.CorruptEvictions != 2 {
		t.Fatalf("expected 2 corrupt evictions, got %+v", st)
	}
}

func TestCachePersistenceAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	ns := []byte("vol-persist")
	k, d := makeChunk(t, 128<<10)

	c1, err := Open(Config{Dir: dir, MaxBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if !c1.Put(ns, k, d) {
		t.Fatal("Put failed")
	}
	if err := c1.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen a brand new Cache pointing at the same NVMe directory.
	c2, err := Open(Config{Dir: dir, MaxBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	got, ok := c2.Get(ns, k)
	if !ok || !bytes.Equal(got, d) {
		t.Fatalf("reopened cache missed warm chunk: ok=%v", ok)
	}
	dst := make([]byte, 4096)
	n, ok := c2.GetRange(ns, k, 4096, dst)
	if !ok || n != 4096 || !bytes.Equal(dst, d[4096:8192]) {
		t.Fatalf("reopened cache GetRange failed: n=%d ok=%v", n, ok)
	}
}

func TestCacheConcurrentAccess(t *testing.T) {
	dir := t.TempDir()
	c, err := Open(Config{Dir: dir, MaxBytes: 2 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	ns := []byte("vol-conc")
	type item struct{ k, d []byte }
	items := make([]item, 16)
	for i := range items {
		k, d := makeChunk(t, 64<<10)
		items[i] = item{k, d}
	}

	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			dst := make([]byte, 4096)
			for i := 0; i < 40; i++ {
				it := items[(id+i)%len(items)]
				c.Put(ns, it.k, it.d)
				if got, ok := c.Get(ns, it.k); ok && !bytes.Equal(got, it.d) {
					t.Errorf("data mismatch in concurrent Get")
				}
				if n, ok := c.GetRange(ns, it.k, 4096, dst); ok && (n != 4096 || !bytes.Equal(dst, it.d[4096:8192])) {
					t.Errorf("data mismatch in concurrent GetRange")
				}
			}
		}(g)
	}
	wg.Wait()
}
