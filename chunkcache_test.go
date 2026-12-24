package vfs_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hanzo.ai/vfs"
	"hanzo.ai/vfs/internal/storetest"
	"hanzo.ai/vfs/pkg/backend"
	"lux.network/age"
)

type countingBackend struct {
	backend.Backend
	gets      atomic.Int64
	getRanges atomic.Int64
	getBytes  atomic.Int64
	onGet     func(ctx context.Context, key string)
	onRange   func(ctx context.Context, key string, off, n int64)
}

func (cb *countingBackend) Get(ctx context.Context, key string, max int64) ([]byte, backend.Version, error) {
	cb.gets.Add(1)
	if cb.onGet != nil {
		cb.onGet(ctx, key)
	}
	b, ver, err := cb.Backend.Get(ctx, key, max)
	if err == nil {
		cb.getBytes.Add(int64(len(b)))
	}
	return b, ver, err
}

func (cb *countingBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	cb.getRanges.Add(1)
	if cb.onRange != nil {
		cb.onRange(ctx, key, off, n)
	}
	b, err := cb.Backend.GetRange(ctx, key, off, n)
	if err == nil {
		cb.getBytes.Add(int64(len(b)))
	}
	return b, err
}

func (cb *countingBackend) reset() {
	cb.gets.Store(0)
	cb.getRanges.Store(0)
	cb.getBytes.Store(0)
}

func newTestCipher(t *testing.T) vfs.Cipher {
	t.Helper()
	id, err := age.GenerateHybridIdentity()
	if err != nil {
		t.Fatal(err)
	}
	return vfs.Hybrid(id)
}

func setupChunkCacheVolume(t *testing.T, payload []byte) (backend.Backend, vfs.Cipher, vfs.InodeID) {
	t.Helper()
	ctx := context.Background()
	mem := storetest.NewMem()
	c := newTestCipher(t)
	if err := vfs.Create(ctx, vfs.Config{Backend: mem, Cipher: c}); err != nil {
		t.Fatal(err)
	}
	v, err := vfs.Attach(ctx, vfs.Config{
		Backend: mem,
		Cipher:  c,
		Round:   1,
		Journal: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ino, err := v.Create(ctx, vfs.RootInode, "data.bin", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	f, err := v.Open(ctx, ino.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(ctx, payload, 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := v.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	// Detach backend from Close so mem stays usable for subsequent Opens.
	return mem, c, ino.ID
}

func TestDiskCacheWarmReadZeroBackendGETs(t *testing.T) {
	ctx := context.Background()
	payload := make([]byte, 3<<20) // 3 MiB across multiple FastCDC chunks
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	mem, c, ino := setupChunkCacheVolume(t, payload)
	cacheDir := t.TempDir()

	// Pass 1: warm the local NVMe disk cache.
	cb1 := &countingBackend{Backend: mem}
	v1, err := vfs.Open(ctx, vfs.Config{Backend: cb1, Cipher: c})
	if err != nil {
		t.Fatal(err)
	}
	if err := v1.EnableDiskCache(vfs.DiskCacheConfig{Dir: cacheDir, MaxBytes: 64 << 20}); err != nil {
		t.Fatal(err)
	}
	f1, err := v1.Open(ctx, ino)
	if err != nil {
		t.Fatal(err)
	}
	got1 := make([]byte, len(payload))
	if n, err := f1.ReadAt(ctx, got1, 0); err != nil || n != len(payload) || !bytes.Equal(got1, payload) {
		t.Fatalf("pass 1 ReadAt = %d, %v", n, err)
	}
	if cb1.getRanges.Load() == 0 {
		t.Fatal("expected cold pass 1 to fetch chunks from backend")
	}
	if err := v1.DisableDiskCache(); err != nil {
		t.Fatal(err)
	}

	// Pass 2: brand new Volume (empty RAM), same NVMe cacheDir.
	// Reset backend counters right after Open (Head fetch) so we measure data + shard reads.
	cb2 := &countingBackend{Backend: mem}
	v2, err := vfs.Open(ctx, vfs.Config{Backend: cb2, Cipher: c})
	if err != nil {
		t.Fatal(err)
	}
	if err := v2.EnableDiskCache(vfs.DiskCacheConfig{Dir: cacheDir, MaxBytes: 64 << 20}); err != nil {
		t.Fatal(err)
	}
	cb2.reset()

	f2, err := v2.Open(ctx, ino)
	if err != nil {
		t.Fatal(err)
	}
	got2 := make([]byte, len(payload))
	if n, err := f2.ReadAt(ctx, got2, 0); err != nil || n != len(payload) || !bytes.Equal(got2, payload) {
		t.Fatalf("pass 2 ReadAt = %d, %v", n, err)
	}
	if cb2.gets.Load() != 0 || cb2.getRanges.Load() != 0 {
		t.Fatalf("warm NVMe read made remote requests: gets=%d getRanges=%d, want 0/0", cb2.gets.Load(), cb2.getRanges.Load())
	}
	st := v2.CacheStats()
	if !st.DiskEnabled || st.Disk.RangeHits == 0 {
		t.Fatalf("expected warm disk range hits, got %+v", st)
	}
}

func TestSingleflight100ConcurrentChunkReaders(t *testing.T) {
	ctx := context.Background()
	payload := make([]byte, 256<<10) // single chunk (256 KiB)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	mem, c, ino := setupChunkCacheVolume(t, payload)

	gate := make(chan struct{})
	firstEntered := make(chan struct{}, 1)
	cb := &countingBackend{
		Backend: mem,
		onRange: func(ctx context.Context, key string, off, n int64) {
			select {
			case firstEntered <- struct{}{}:
			default:
			}
			select {
			case <-gate:
			case <-ctx.Done():
			}
		},
	}

	v, err := vfs.Open(ctx, vfs.Config{Backend: cb, Cipher: c})
	if err != nil {
		t.Fatal(err)
	}
	f, err := v.Open(ctx, ino)
	if err != nil {
		t.Fatal(err)
	}
	// Warm metadata shards first so we isolate the chunk singleflight.
	// Reset counters after Open.
	cb.reset()

	const readers = 100
	var wg sync.WaitGroup
	errs := make(chan error, readers)
	start := make(chan struct{})

	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			buf := make([]byte, 4096)
			n, err := f.ReadAt(ctx, buf, 0)
			if err != nil || n != 4096 || !bytes.Equal(buf, payload[:4096]) {
				errs <- errors.New("chunk read mismatch")
			}
		}()
	}
	close(start)
	<-firstEntered
	time.Sleep(25 * time.Millisecond) // let all 99 peer readers queue onto the flight
	close(gate)
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatal(err)
	}
	if got := cb.getRanges.Load(); got != 1 {
		t.Fatalf("backend GetRange calls for %d concurrent chunk readers = %d, want 1", readers, got)
	}
	st := v.CacheStats()
	if st.ChunkFlights != 1 {
		t.Fatalf("ChunkFlights = %d, want 1", st.ChunkFlights)
	}
	if st.ChunkCoalesced < 50 {
		t.Fatalf("ChunkCoalesced = %d, expected heavy coalescing across %d readers", st.ChunkCoalesced, readers)
	}
}

func TestSingleflight100ConcurrentShardReaders(t *testing.T) {
	ctx := context.Background()
	payload := make([]byte, 128<<10)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	mem, c, ino := setupChunkCacheVolume(t, payload)

	gate := make(chan struct{})
	firstShard := make(chan struct{}, 1)
	var shardGETs atomic.Int64
	cb := &countingBackend{
		Backend: mem,
		onGet: func(ctx context.Context, key string) {
			if strings.HasPrefix(key, "meta/") {
				shardGETs.Add(1)
				select {
				case firstShard <- struct{}{}:
				default:
				}
				select {
				case <-gate:
				case <-ctx.Done():
				}
			}
		},
	}

	v, err := vfs.Open(ctx, vfs.Config{Backend: cb, Cipher: c})
	if err != nil {
		t.Fatal(err)
	}

	const readers = 100
	var wg sync.WaitGroup
	errs := make(chan error, readers)
	start := make(chan struct{})
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			in, err := v.Stat(ctx, ino)
			if err != nil || in.Size != uint64(len(payload)) {
				errs <- errors.New("stat mismatch")
			}
		}()
	}
	close(start)
	<-firstShard
	time.Sleep(25 * time.Millisecond)
	close(gate)
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatal(err)
	}
	if got := shardGETs.Load(); got != 1 {
		t.Fatalf("backend shard GETs for %d concurrent shard readers = %d, want 1", readers, got)
	}
	st := v.CacheStats()
	if st.ShardFlights != 1 {
		t.Fatalf("ShardFlights = %d, want 1", st.ShardFlights)
	}
}

func TestSingleflightLeaderCancelDoesNotAbortWaiters(t *testing.T) {
	ctx := context.Background()
	payload := make([]byte, 256<<10)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	mem, c, ino := setupChunkCacheVolume(t, payload)

	gate := make(chan struct{})
	entered := make(chan struct{}, 1)
	cb := &countingBackend{
		Backend: mem,
		onRange: func(ctx context.Context, key string, off, n int64) {
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-gate:
			case <-ctx.Done():
			}
		},
	}

	v, err := vfs.Open(ctx, vfs.Config{Backend: cb, Cipher: c})
	if err != nil {
		t.Fatal(err)
	}
	f, err := v.Open(ctx, ino)
	if err != nil {
		t.Fatal(err)
	}
	cb.reset()

	leaderCtx, leaderCancel := context.WithCancel(ctx)
	leaderErr := make(chan error, 1)
	go func() {
		buf := make([]byte, 4096)
		_, err := f.ReadAt(leaderCtx, buf, 0)
		leaderErr <- err
	}()
	<-entered

	const followers = 40
	var wg sync.WaitGroup
	followerErrs := make(chan error, followers)
	for i := 0; i < followers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 4096)
			n, err := f.ReadAt(ctx, buf, 0)
			if err != nil || n != 4096 || !bytes.Equal(buf, payload[:4096]) {
				followerErrs <- errors.New("follower read failed")
			}
		}()
	}
	time.Sleep(25 * time.Millisecond)

	// Cancel leader mid-flight; followers must still finish on the same single fetch.
	leaderCancel()
	if err := <-leaderErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("leader err = %v, want context.Canceled", err)
	}
	close(gate)
	wg.Wait()
	close(followerErrs)
	for err := range followerErrs {
		t.Fatal(err)
	}
	if got := cb.getRanges.Load(); got != 1 {
		t.Fatalf("backend GetRange calls = %d, want 1 despite leader cancel", got)
	}
}

func TestDiskCacheCleanOnlyNeverAdmitsDirtyWrites(t *testing.T) {
	ctx := context.Background()
	mem := storetest.NewMem()
	c := newTestCipher(t)
	if err := vfs.Create(ctx, vfs.Config{Backend: mem, Cipher: c}); err != nil {
		t.Fatal(err)
	}
	v, err := vfs.Attach(ctx, vfs.Config{
		Backend: mem,
		Cipher:  c,
		Round:   1,
		Journal: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := v.EnableDiskCache(vfs.DiskCacheConfig{Dir: t.TempDir(), MaxBytes: 64 << 20}); err != nil {
		t.Fatal(err)
	}

	ino, err := v.Create(ctx, vfs.RootInode, "dirty.bin", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	f, err := v.Open(ctx, ino.ID)
	if err != nil {
		t.Fatal(err)
	}
	before := v.CacheStats().Disk
	dirty := make([]byte, 512<<10)
	if _, err := rand.Read(dirty); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(ctx, dirty, 0); err != nil {
		t.Fatal(err)
	}
	// Read back dirty unsettled data; it must come from the live layer, never disk cache.
	got := make([]byte, len(dirty))
	if n, err := f.ReadAt(ctx, got, 0); err != nil || n != len(dirty) || !bytes.Equal(got, dirty) {
		t.Fatalf("dirty ReadAt = %d, %v", n, err)
	}
	after := v.CacheStats().Disk
	if after.Admitted != before.Admitted || after.UsedBytes != before.UsedBytes {
		t.Fatalf("dirty data entered disk cache: before=%+v after=%+v", before, after)
	}
}

func TestSubChunkRangeReadAmplification(t *testing.T) {
	ctx := context.Background()
	payload := make([]byte, 2<<20) // 2 MiB
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	mem, c, ino := setupChunkCacheVolume(t, payload)
	cb := &countingBackend{Backend: mem}

	v, err := vfs.Open(ctx, vfs.Config{Backend: cb, Cipher: c})
	if err != nil {
		t.Fatal(err)
	}
	if err := v.EnableDiskCache(vfs.DiskCacheConfig{Dir: t.TempDir(), MaxBytes: 64 << 20}); err != nil {
		t.Fatal(err)
	}
	f, err := v.Open(ctx, ino)
	if err != nil {
		t.Fatal(err)
	}
	cb.reset()

	// Cold 4 KiB read fetches whole sealed chunk from backend (amplification >> 1).
	buf := make([]byte, 4096)
	if n, err := f.ReadAt(ctx, buf, 0); err != nil || n != 4096 || !bytes.Equal(buf, payload[:4096]) {
		t.Fatalf("cold 4K ReadAt = %d, %v", n, err)
	}
	coldAmp := float64(v.CacheStats().ChunkBackendBytes) / 4096.0
	if coldAmp < 16.0 {
		t.Fatalf("expected cold whole-chunk read amplification >= 16x, got %.2fx", coldAmp)
	}

	// Drop RAM cache so subsequent 4 KiB reads hit the local NVMe disk cache via GetRange.
	v.DropMemoryCache()
	cb.reset()

	const warmReads = 64
	for i := 0; i < warmReads; i++ {
		off := int64((i * 4096) % (64 << 10))
		if n, err := f.ReadAt(ctx, buf, off); err != nil || n != 4096 || !bytes.Equal(buf, payload[off:off+4096]) {
			t.Fatalf("warm sub-chunk ReadAt[%d] = %d, %v", i, n, err)
		}
	}
	if cb.getRanges.Load() != 0 {
		t.Fatalf("warm sub-chunk reads triggered %d backend GetRange calls, want 0", cb.getRanges.Load())
	}
	st := v.CacheStats()
	if st.Disk.RangeHits < warmReads {
		t.Fatalf("Disk.RangeHits = %d, want >= %d", st.Disk.RangeHits, warmReads)
	}
	if amp := st.Disk.ReadAmplification(); amp != 1.0 {
		t.Fatalf("warm NVMe sub-chunk ReadAmplification = %.3f, want 1.000", amp)
	}
}

func TestDiskCacheCorruptFileTransparentFallback(t *testing.T) {
	ctx := context.Background()
	payload := make([]byte, 256<<10)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	mem, c, ino := setupChunkCacheVolume(t, payload)
	cacheDir := t.TempDir()
	cb := &countingBackend{Backend: mem}

	v, err := vfs.Open(ctx, vfs.Config{Backend: cb, Cipher: c})
	if err != nil {
		t.Fatal(err)
	}
	if err := v.EnableDiskCache(vfs.DiskCacheConfig{Dir: cacheDir, MaxBytes: 64 << 20}); err != nil {
		t.Fatal(err)
	}
	f, err := v.Open(ctx, ino)
	if err != nil {
		t.Fatal(err)
	}
	// Warm the disk cache.
	buf := make([]byte, 4096)
	if _, err := f.ReadAt(ctx, buf, 0); err != nil {
		t.Fatal(err)
	}
	v.DropMemoryCache()
	cb.reset()

	// Corrupt every .chk file in cacheDir.
	var corrupted int
	_ = filepath.WalkDir(cacheDir, func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(d.Name(), ".chk") {
			raw, rerr := os.ReadFile(p)
			if rerr == nil && len(raw) > 16 {
				raw[16] ^= 0xff
				_ = os.WriteFile(p, raw, 0o600)
				corrupted++
			}
		}
		return nil
	})
	if corrupted == 0 {
		t.Fatal("no .chk files found to corrupt")
	}

	// ReadAt must detect corruption, evict, refetch from backend, and return exact data.
	if n, err := f.ReadAt(ctx, buf, 0); err != nil || n != 4096 || !bytes.Equal(buf, payload[:4096]) {
		t.Fatalf("fallback ReadAt after corruption = %d, %v", n, err)
	}
	if cb.getRanges.Load() == 0 {
		t.Fatal("expected transparent fallback fetch from backend after disk corruption")
	}
	if st := v.CacheStats(); st.Disk.CorruptEvictions == 0 {
		t.Fatalf("expected CorruptEvictions > 0, got %+v", st.Disk)
	}
}
