package vfs

import (
	"sync"
	"sync/atomic"

	"hanzo.ai/vfs/pkg/chunkcache"
)

// DiskCacheConfig configures the optional bounded local NVMe disk cache for
// clean, validated immutable chunks and shards.
type DiskCacheConfig = chunkcache.Config

// DiskCacheStats reports occupancy, hit/miss, admission, and read-amplification
// metrics for the local NVMe disk cache.
type DiskCacheStats = chunkcache.Stats

// CacheStats captures end-to-end RAM, NVMe disk cache, singleflight coalescing,
// and backend fetch metrics for a Volume.
type CacheStats struct {
	ChunkRAMHits      uint64
	ShardRAMHits      uint64
	ChunkBackendGETs  uint64
	ChunkBackendBytes uint64
	ShardBackendGETs  uint64
	ShardBackendBytes uint64
	ChunkFlights      uint64 // singleflight backend fetches started for chunks
	ChunkCoalesced    uint64 // concurrent chunk readers coalesced onto an in-flight fetch
	ShardFlights      uint64 // singleflight backend fetches started for shards
	ShardCoalesced    uint64 // concurrent shard readers coalesced onto an in-flight fetch
	DiskEnabled       bool
	Disk              DiskCacheStats
}

type cacheMetrics struct {
	chunkRAMHits      atomic.Uint64
	shardRAMHits      atomic.Uint64
	chunkBackendGETs  atomic.Uint64
	chunkBackendBytes atomic.Uint64
	shardBackendGETs  atomic.Uint64
	shardBackendBytes atomic.Uint64
}

type diskTier struct {
	mu      sync.RWMutex
	disk    *chunkcache.Cache
	metrics cacheMetrics
}

var tierInitMu sync.RWMutex

func (s *shards) getTier() *diskTier {
	tierInitMu.RLock()
	t := s.tier
	tierInitMu.RUnlock()
	if t != nil {
		return t
	}
	tierInitMu.Lock()
	defer tierInitMu.Unlock()
	if s.tier == nil {
		s.tier = &diskTier{}
	}
	return s.tier
}

func (s *shards) diskCache() *chunkcache.Cache {
	tierInitMu.RLock()
	t := s.tier
	tierInitMu.RUnlock()
	if t == nil {
		return nil
	}
	t.mu.RLock()
	dc := t.disk
	t.mu.RUnlock()
	return dc
}

// EnableDiskCache attaches a bounded local NVMe disk cache to v for clean,
// validated immutable chunks and shards. Authoritative dirty/unflushed data
// never enters the disk cache.
func (v *Volume) EnableDiskCache(cfg DiskCacheConfig) error {
	dc, err := chunkcache.Open(cfg)
	if err != nil {
		return err
	}
	t := v.t.sh.getTier()
	t.mu.Lock()
	prev := t.disk
	t.disk = dc
	t.mu.Unlock()
	if prev != nil {
		return prev.Close()
	}
	return nil
}

// DisableDiskCache detaches and closes any local NVMe disk cache attached to v.
func (v *Volume) DisableDiskCache() error {
	tierInitMu.RLock()
	t := v.t.sh.tier
	tierInitMu.RUnlock()
	if t == nil {
		return nil
	}
	t.mu.Lock()
	prev := t.disk
	t.disk = nil
	t.mu.Unlock()
	if prev != nil {
		return prev.Close()
	}
	return nil
}

// DropMemoryCache clears the in-memory decoded chunk and shard LRU caches
// without affecting dirty/unflushed writes or the local NVMe disk cache.
func (v *Volume) DropMemoryCache() {
	v.chunks.clear()
	v.t.sh.cache.clear()
}

// CacheStats returns a snapshot of v's RAM cache, NVMe disk cache, singleflight
// coalescing, and backend GET counters.
func (v *Volume) CacheStats() CacheStats {
	cf, cs := v.fills.stats()
	var sf, ss uint64
	if v.t.sh.read != nil {
		sf, ss = v.t.sh.read.stats()
	}
	t := v.t.sh.getTier()
	st := CacheStats{
		ChunkRAMHits:      t.metrics.chunkRAMHits.Load(),
		ShardRAMHits:      t.metrics.shardRAMHits.Load(),
		ChunkBackendGETs:  t.metrics.chunkBackendGETs.Load(),
		ChunkBackendBytes: t.metrics.chunkBackendBytes.Load(),
		ShardBackendGETs:  t.metrics.shardBackendGETs.Load(),
		ShardBackendBytes: t.metrics.shardBackendBytes.Load(),
		ChunkFlights:      cf,
		ChunkCoalesced:    cs,
		ShardFlights:      sf,
		ShardCoalesced:    ss,
	}
	if dc := v.t.sh.diskCache(); dc != nil {
		st.DiskEnabled = true
		st.Disk = dc.Stats()
	}
	return st
}
