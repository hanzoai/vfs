// Command chunkcachebench benchmarks hanzoai/vfs local NVMe chunk caching,
// singleflight miss coalescing, sub-chunk range read amplification, and
// TinyLFU scan-resistant admission beside a Plain NVMe baseline (HIP-1342, #17).
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"lux.network/age"

	"hanzo.ai/vfs"
	"hanzo.ai/vfs/internal/blake3"
	"hanzo.ai/vfs/internal/storetest"
	"hanzo.ai/vfs/pkg/backend"
	"hanzo.ai/vfs/pkg/chunkcache"
)

type countingBackend struct {
	backend.Backend
	gets      atomic.Int64
	getRanges atomic.Int64
	getBytes  atomic.Int64
	delay     time.Duration
}

func (cb *countingBackend) Get(ctx context.Context, key string, max int64) ([]byte, backend.Version, error) {
	if cb.delay > 0 && strings.HasPrefix(key, "meta/") {
		time.Sleep(cb.delay)
	}
	cb.gets.Add(1)
	b, ver, err := cb.Backend.Get(ctx, key, max)
	if err == nil {
		cb.getBytes.Add(int64(len(b)))
	}
	return b, ver, err
}

func (cb *countingBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if cb.delay > 0 {
		time.Sleep(cb.delay)
	}
	cb.getRanges.Add(1)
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

type report struct {
	FileSizeMiB            float64 `json:"file_size_mib"`
	PlainNVMeWarmMBs       float64 `json:"plain_nvme_warm_mbs"`
	VFSRAMWarmMBs          float64 `json:"vfs_ram_warm_mbs"`
	VFSNVMeWarmMBs         float64 `json:"vfs_nvme_warm_mbs"`
	VFSNVMeWarmBackendGETs int64   `json:"vfs_nvme_warm_backend_gets"`

	ConcurrentReaders int     `json:"concurrent_readers"`
	ChunkColdGETs     int64   `json:"chunk_cold_gets_per_100_readers"`
	ChunkCoalesced    uint64  `json:"chunk_coalesced"`
	ChunkColdMs       float64 `json:"chunk_cold_ms"`
	ShardColdGETs     int64   `json:"shard_cold_gets_per_100_readers"`
	ShardCoalesced    uint64  `json:"shard_coalesced"`
	ShardColdMs       float64 `json:"shard_cold_ms"`

	PlainNVMe4KReadAmp   float64 `json:"plain_nvme_4k_read_amp"`
	PlainNVMe4KLatencyUs float64 `json:"plain_nvme_4k_latency_us"`
	Cold4KReadAmp        float64 `json:"cold_4k_read_amp"`
	WarmNVMeFullChunkAmp float64 `json:"warm_nvme_full_chunk_amp"`
	WarmNVMeSubChunkAmp  float64 `json:"warm_nvme_sub_chunk_amp"`
	WarmNVMeSubChunkUs   float64 `json:"warm_nvme_sub_chunk_us"`
	WarmNVMeSubChunkGETs int64   `json:"warm_nvme_sub_chunk_backend_gets"`

	LRUHotSurvivalPct     float64 `json:"lru_hot_survival_pct"`
	TinyLFUHotSurvivalPct float64 `json:"tinylfu_hot_survival_pct"`
}

func main() {
	sizeMiB := flag.Int("size-mib", 16, "dataset size in MiB for warm-read throughput")
	readers := flag.Int("readers", 100, "concurrent readers for singleflight test")
	asJSON := flag.Bool("json", false, "emit JSON output")
	flag.Parse()

	rep, err := runBench(*sizeMiB, *readers)
	if err != nil {
		fmt.Fprintf(os.Stderr, "chunkcachebench: %v\n", err)
		os.Exit(1)
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(rep)
		return
	}

	fmt.Printf("# HIP-1342 (#17) Local NVMe Chunk Cache & Singleflight Benchmark\n\n")
	fmt.Printf("## 1. Warm Read Throughput (%.0f MiB file)\n\n", rep.FileSizeMiB)
	fmt.Printf("| Path | Throughput (MiB/s) | Remote Backend GETs |\n")
	fmt.Printf("| --- | ---: | ---: |\n")
	fmt.Printf("| Plain NVMe baseline | %.1f | 0 |\n", rep.PlainNVMeWarmMBs)
	fmt.Printf("| VFS NVMe disk cache (RAM cold) | %.1f | %d |\n", rep.VFSNVMeWarmMBs, rep.VFSNVMeWarmBackendGETs)
	fmt.Printf("| VFS RAM cache | %.1f | 0 |\n\n", rep.VFSRAMWarmMBs)

	fmt.Printf("## 2. Singleflight Cold Miss (%d Concurrent Readers)\n\n", rep.ConcurrentReaders)
	fmt.Printf("| Target | Backend GETs / %d Readers | Coalesced Readers | Wall Time (ms) |\n", rep.ConcurrentReaders)
	fmt.Printf("| --- | ---: | ---: | ---: |\n")
	fmt.Printf("| Immutable Chunk | %d | %d | %.2f |\n", rep.ChunkColdGETs, rep.ChunkCoalesced, rep.ChunkColdMs)
	fmt.Printf("| Immutable Shard | %d | %d | %.2f |\n\n", rep.ShardColdGETs, rep.ShardCoalesced, rep.ShardColdMs)

	fmt.Printf("## 3. 4 KiB Random Read Amplification\n\n")
	fmt.Printf("| Read Path | Read Amplification | Avg Latency (us) | Remote GETs |\n")
	fmt.Printf("| --- | ---: | ---: | ---: |\n")
	fmt.Printf("| Plain NVMe pread (4 KiB) | %.2fx | %.2f | 0 |\n", rep.PlainNVMe4KReadAmp, rep.PlainNVMe4KLatencyUs)
	fmt.Printf("| VFS Cold 4 KiB (whole sealed chunk) | %.2fx | n/a | 1 |\n", rep.Cold4KReadAmp)
	fmt.Printf("| VFS Warm NVMe full-chunk read | %.2fx | n/a | 0 |\n", rep.WarmNVMeFullChunkAmp)
	fmt.Printf("| VFS Warm NVMe sub-chunk range read | %.2fx | %.2f | %d |\n\n", rep.WarmNVMeSubChunkAmp, rep.WarmNVMeSubChunkUs, rep.WarmNVMeSubChunkGETs)

	fmt.Printf("## 4. Scan-Resistant Admission (4x Capacity Cold Scan)\n\n")
	fmt.Printf("| Policy | Hot Working-Set Survival |\n")
	fmt.Printf("| --- | ---: |\n")
	fmt.Printf("| Pure LRU | %.1f%% |\n", rep.LRUHotSurvivalPct)
	fmt.Printf("| W-TinyLFU Admission | %.1f%% |\n", rep.TinyLFUHotSurvivalPct)
}

func runBench(sizeMiB, readers int) (report, error) {
	ctx := context.Background()
	tmpDir, err := os.MkdirTemp("", "vfs-chunkcachebench-*")
	if err != nil {
		return report{}, err
	}
	defer os.RemoveAll(tmpDir)

	size := sizeMiB << 20
	payload := make([]byte, size)
	if _, err := rand.Read(payload); err != nil {
		return report{}, err
	}

	plainPath := filepath.Join(tmpDir, "plain.bin")
	if err := os.WriteFile(plainPath, payload, 0o600); err != nil {
		return report{}, err
	}
	if _, err := os.ReadFile(plainPath); err != nil {
		return report{}, err
	}
	const seqPasses = 5
	t0 := time.Now()
	for i := 0; i < seqPasses; i++ {
		if _, err := os.ReadFile(plainPath); err != nil {
			return report{}, err
		}
	}
	plainDur := time.Since(t0)
	plainMBs := float64(seqPasses*sizeMiB) / plainDur.Seconds()

	pf, err := os.Open(plainPath)
	if err != nil {
		return report{}, err
	}
	buf4k := make([]byte, 4096)
	const ops4k = 500
	t0 = time.Now()
	for i := 0; i < ops4k; i++ {
		off := int64((i * 4096) % (size - 4096))
		if _, err := pf.ReadAt(buf4k, off); err != nil {
			_ = pf.Close()
			return report{}, err
		}
	}
	plain4kUs := float64(time.Since(t0).Microseconds()) / float64(ops4k)
	_ = pf.Close()

	id, err := age.GenerateHybridIdentity()
	if err != nil {
		return report{}, err
	}
	cipher := vfs.Hybrid(id)
	mem := storetest.NewMem()
	if err := vfs.Create(ctx, vfs.Config{Backend: mem, Cipher: cipher}); err != nil {
		return report{}, err
	}
	wvol, err := vfs.Attach(ctx, vfs.Config{
		Backend: mem,
		Cipher:  cipher,
		Round:   1,
		Journal: filepath.Join(tmpDir, "journal"),
	})
	if err != nil {
		return report{}, err
	}
	ino, err := wvol.Create(ctx, vfs.RootInode, "dataset.bin", 0o644)
	if err != nil {
		return report{}, err
	}
	wf, err := wvol.Open(ctx, ino.ID)
	if err != nil {
		return report{}, err
	}
	if _, err := wf.WriteAt(ctx, payload, 0); err != nil {
		return report{}, err
	}
	if err := wf.Close(); err != nil {
		return report{}, err
	}
	if err := wvol.Flush(ctx); err != nil {
		return report{}, err
	}

	cacheDir := filepath.Join(tmpDir, "nvme-cache")
	cb := &countingBackend{Backend: mem}
	rvol, err := vfs.Open(ctx, vfs.Config{Backend: cb, Cipher: cipher})
	if err != nil {
		return report{}, err
	}
	if err := rvol.EnableDiskCache(vfs.DiskCacheConfig{Dir: cacheDir, MaxBytes: int64(size * 4)}); err != nil {
		return report{}, err
	}
	rf, err := rvol.Open(ctx, ino.ID)
	if err != nil {
		return report{}, err
	}
	readBuf := make([]byte, size)
	if _, err := rf.ReadAt(ctx, readBuf, 0); err != nil {
		return report{}, err
	}

	t0 = time.Now()
	for i := 0; i < seqPasses; i++ {
		if _, err := rf.ReadAt(ctx, readBuf, 0); err != nil {
			return report{}, err
		}
	}
	vfsRAMMBs := float64(seqPasses*sizeMiB) / time.Since(t0).Seconds()

	cb.reset()
	var nvmeTotal time.Duration
	for i := 0; i < seqPasses; i++ {
		rvol.DropMemoryCache()
		ts := time.Now()
		if _, err := rf.ReadAt(ctx, readBuf, 0); err != nil {
			return report{}, err
		}
		nvmeTotal += time.Since(ts)
	}
	vfsNVMeMBs := float64(seqPasses*sizeMiB) / nvmeTotal.Seconds()
	vfsNVMeGETs := cb.gets.Load() + cb.getRanges.Load()

	cbCold := &countingBackend{Backend: mem}
	cvol, err := vfs.Open(ctx, vfs.Config{Backend: cbCold, Cipher: cipher})
	if err != nil {
		return report{}, err
	}
	coldCacheDir := filepath.Join(tmpDir, "amp-cache")
	if err := cvol.EnableDiskCache(vfs.DiskCacheConfig{Dir: coldCacheDir, MaxBytes: int64(size * 4)}); err != nil {
		return report{}, err
	}
	cf, err := cvol.Open(ctx, ino.ID)
	if err != nil {
		return report{}, err
	}
	cbCold.reset()
	if _, err := cf.ReadAt(ctx, buf4k, 0); err != nil {
		return report{}, err
	}
	coldBytes := cvol.CacheStats().ChunkBackendBytes
	coldAmp := float64(coldBytes) / 4096.0
	warmFullAmp := float64(cvol.CacheStats().Disk.UsedBytes) / 4096.0

	cvol.DropMemoryCache()
	cbCold.reset()
	t0 = time.Now()
	for i := 0; i < ops4k; i++ {
		off := int64((i * 4096) % (64 << 10))
		if _, err := cf.ReadAt(ctx, buf4k, off); err != nil {
			return report{}, err
		}
	}
	subChunkUs := float64(time.Since(t0).Microseconds()) / float64(ops4k)
	subChunkAmp := cvol.CacheStats().Disk.ReadAmplification()
	subChunkGETs := cbCold.getRanges.Load()

	cbSF := &countingBackend{Backend: mem, delay: 15 * time.Millisecond}
	sfVol, err := vfs.Open(ctx, vfs.Config{Backend: cbSF, Cipher: cipher})
	if err != nil {
		return report{}, err
	}
	cbSF.reset()
	t0 = time.Now()
	var wg sync.WaitGroup
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = sfVol.Stat(ctx, ino.ID)
		}()
	}
	wg.Wait()
	shardMs := float64(time.Since(t0).Microseconds()) / 1000.0
	shardGETs := cbSF.gets.Load()
	shardCoal := sfVol.CacheStats().ShardCoalesced

	sff, err := sfVol.Open(ctx, ino.ID)
	if err != nil {
		return report{}, err
	}
	cbSF.reset()
	t0 = time.Now()
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b := make([]byte, 4096)
			_, _ = sff.ReadAt(ctx, b, 0)
		}()
	}
	wg.Wait()
	chunkMs := float64(time.Since(t0).Microseconds()) / 1000.0
	chunkGETs := cbSF.getRanges.Load()
	chunkCoal := sfVol.CacheStats().ChunkCoalesced

	lruPct, lfuPct := measureScanResistance(tmpDir)

	return report{
		FileSizeMiB:            float64(sizeMiB),
		PlainNVMeWarmMBs:       plainMBs,
		VFSRAMWarmMBs:          vfsRAMMBs,
		VFSNVMeWarmMBs:         vfsNVMeMBs,
		VFSNVMeWarmBackendGETs: vfsNVMeGETs,
		ConcurrentReaders:      readers,
		ChunkColdGETs:          chunkGETs,
		ChunkCoalesced:         chunkCoal,
		ChunkColdMs:            chunkMs,
		ShardColdGETs:          shardGETs,
		ShardCoalesced:         shardCoal,
		ShardColdMs:            shardMs,
		PlainNVMe4KReadAmp:     1.0,
		PlainNVMe4KLatencyUs:   plain4kUs,
		Cold4KReadAmp:          coldAmp,
		WarmNVMeFullChunkAmp:   warmFullAmp,
		WarmNVMeSubChunkAmp:    subChunkAmp,
		WarmNVMeSubChunkUs:     subChunkUs,
		WarmNVMeSubChunkGETs:   subChunkGETs,
		LRUHotSurvivalPct:      lruPct,
		TinyLFUHotSurvivalPct:  lfuPct,
	}, nil
}

func measureScanResistance(baseDir string) (lruPct, lfuPct float64) {
	const chunkSz = 16 << 10
	const slots = 16
	const capBytes = slots * chunkSz
	ns := []byte("bench-lfu")
	type item struct{ k, d []byte }
	mk := func() item {
		d := make([]byte, chunkSz)
		_, _ = rand.Read(d)
		s := blake3.Sum(d)
		return item{k: s[:], d: d}
	}
	hot := make([]item, slots)
	for i := range hot {
		hot[i] = mk()
	}
	scan := make([]item, slots*4)
	for i := range scan {
		scan[i] = mk()
	}
	run := func(name string, disableAdmission bool) float64 {
		c, err := chunkcache.Open(chunkcache.Config{
			Dir:              filepath.Join(baseDir, name),
			MaxBytes:         capBytes,
			DisableAdmission: disableAdmission,
		})
		if err != nil {
			return 0
		}
		defer c.Close()
		for _, it := range hot {
			c.Put(ns, it.k, it.d)
		}
		for r := 0; r < 6; r++ {
			for _, it := range hot {
				c.Get(ns, it.k)
			}
		}
		for _, it := range scan {
			c.Put(ns, it.k, it.d)
		}
		hits := 0
		for _, it := range hot {
			if _, ok := c.Get(ns, it.k); ok {
				hits++
			}
		}
		return 100.0 * float64(hits) / float64(slots)
	}
	return run("lru-scan", true), run("lfu-scan", false)
}
