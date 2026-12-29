package chunkcache

import (
	"container/list"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"hanzo.ai/vfs/internal/blake3"
)

const (
	// DefaultMaxBytes is the default bounded local NVMe disk cache size (1 GiB).
	DefaultMaxBytes int64 = 1 << 30
	// DefaultSubChunkBlockSize is the default 4 KiB page granularity for
	// authenticated sub-chunk range reads.
	DefaultSubChunkBlockSize = 4096
)

// Config configures a local NVMe disk cache for validated immutable chunks and shards.
type Config struct {
	// Dir is the local directory where cached entries are stored (required).
	Dir string
	// MaxBytes is the hard byte cap on local disk usage (default DefaultMaxBytes).
	MaxBytes int64
	// DisableAdmission disables TinyLFU admission filtering under capacity
	// pressure, falling back to pure bounded LRU.
	DisableAdmission bool
	// DisableVerify disables BLAKE3 integrity verification on disk cache hits.
	DisableVerify bool
	// SubChunkBlockSize sets the per-block digest granularity for sub-chunk
	// range read verification (default DefaultSubChunkBlockSize = 4096).
	SubChunkBlockSize int
}

// Stats captures observability counters for the local NVMe disk cache.
type Stats struct {
	Entries          int
	UsedBytes        int64
	MaxBytes         int64
	Hits             uint64
	RangeHits        uint64
	Misses           uint64
	Admitted         uint64
	Rejected         uint64
	Evictions        uint64
	CorruptEvictions uint64
	DiskReadBytes    uint64
	RequestedBytes   uint64
	DiskWriteBytes   uint64
}

// ReadAmplification returns DiskReadBytes / RequestedBytes, or 0 when no bytes
// have been requested from the disk cache.
func (s Stats) ReadAmplification() float64 {
	if s.RequestedBytes == 0 {
		return 0
	}
	return float64(s.DiskReadBytes) / float64(s.RequestedBytes)
}

type cacheKey struct {
	ns  string
	key string
}

type entry struct {
	k           cacheKey
	hash64      uint64
	path        string
	size        int64
	blockHashes []uint64 // 64-bit BLAKE3 digest per SubChunkBlockSize block
}

// Cache is a bounded, concurrency-safe local NVMe disk cache for clean,
// validated immutable chunks and shards. It never holds dirty or uncommitted
// data; any corrupt or missing file is automatically evicted and treated as a
// miss so the caller falls back to the authoritative object store.
type Cache struct {
	dir       string
	maxBytes  int64
	admission bool
	verify    bool
	blockSize int

	mu     sync.Mutex
	closed bool
	used   int64
	ll     *list.List
	items  map[cacheKey]*list.Element
	lfu    *tinyLFU

	hits             atomic.Uint64
	rangeHits        atomic.Uint64
	misses           atomic.Uint64
	admitted         atomic.Uint64
	rejected         atomic.Uint64
	evictions        atomic.Uint64
	corruptEvictions atomic.Uint64
	diskReadBytes    atomic.Uint64
	requestedBytes   atomic.Uint64
	diskWriteBytes   atomic.Uint64
}

// Open initializes or reopens a bounded local disk cache at cfg.Dir.
// Existing .chk files in cfg.Dir are indexed so warm entries survive restarts.
func Open(cfg Config) (*Cache, error) {
	if cfg.Dir == "" {
		return nil, errors.New("chunkcache: Dir is required")
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = DefaultMaxBytes
	}
	if cfg.SubChunkBlockSize <= 0 {
		cfg.SubChunkBlockSize = DefaultSubChunkBlockSize
	}
	if err := os.MkdirAll(cfg.Dir, 0o700); err != nil {
		return nil, fmt.Errorf("chunkcache: mkdir %s: %w", cfg.Dir, err)
	}
	hints := int(cfg.MaxBytes / (256 << 10))
	c := &Cache{
		dir:       cfg.Dir,
		maxBytes:  cfg.MaxBytes,
		admission: !cfg.DisableAdmission,
		verify:    !cfg.DisableVerify,
		blockSize: cfg.SubChunkBlockSize,
		ll:        list.New(),
		items:     make(map[cacheKey]*list.Element),
		lfu:       newTinyLFU(hints),
	}
	if err := c.scanExisting(); err != nil {
		return nil, err
	}
	return c, nil
}

type diskRecord struct {
	k     cacheKey
	path  string
	size  int64
	mtime time.Time
}

func (c *Cache) scanExisting() error {
	var found []diskRecord
	err := filepath.WalkDir(c.dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			return nil
		}
		name := d.Name()
		if strings.Contains(name, ".tmp.") {
			_ = os.Remove(p)
			return nil
		}
		if !strings.HasSuffix(name, ".chk") {
			return nil
		}
		rel, err := filepath.Rel(c.dir, p)
		if err != nil {
			return nil
		}
		parts := strings.Split(filepath.ToSlash(rel), "/")
		if len(parts) != 3 {
			return nil
		}
		nsBytes, err1 := hex.DecodeString(parts[0])
		keyBytes, err2 := hex.DecodeString(strings.TrimSuffix(parts[2], ".chk"))
		if err1 != nil || err2 != nil || len(keyBytes) == 0 {
			_ = os.Remove(p)
			return nil
		}
		info, err := d.Info()
		if err != nil || info.Size() <= 0 {
			_ = os.Remove(p)
			return nil
		}
		found = append(found, diskRecord{
			k:     cacheKey{ns: string(nsBytes), key: string(keyBytes)},
			path:  p,
			size:  info.Size(),
			mtime: info.ModTime(),
		})
		return nil
	})
	if err != nil {
		return fmt.Errorf("chunkcache: scan %s: %w", c.dir, err)
	}
	// Newest mtime goes to the front of the LRU; oldest gets trimmed first if over budget.
	sort.Slice(found, func(i, j int) bool {
		return found[i].mtime.Before(found[j].mtime)
	})
	for _, rec := range found {
		if rec.size > c.maxBytes {
			_ = os.Remove(rec.path)
			continue
		}
		e := &entry{
			k:      rec.k,
			hash64: hashCacheKey(rec.k),
			path:   rec.path,
			size:   rec.size,
		}
		c.items[rec.k] = c.ll.PushFront(e)
		c.used += e.size
		c.lfu.increment(e.hash64)
	}
	for c.used > c.maxBytes && c.ll.Len() > 0 {
		el := c.ll.Back()
		victim := el.Value.(*entry)
		c.ll.Remove(el)
		delete(c.items, victim.k)
		c.used -= victim.size
		_ = os.Remove(victim.path)
	}
	return nil
}

func hashCacheKey(k cacheKey) uint64 {
	h := blake3.New()
	_, _ = h.WriteString(k.ns)
	_, _ = h.Write([]byte{0})
	_, _ = h.WriteString(k.key)
	sum := h.Sum(nil)
	return binary.LittleEndian.Uint64(sum[:8])
}

func (c *Cache) entryPath(ns, key []byte) string {
	nsHex := hex.EncodeToString(ns)
	if nsHex == "" {
		nsHex = "00"
	}
	keyHex := hex.EncodeToString(key)
	prefix := keyHex
	if len(prefix) > 2 {
		prefix = prefix[:2]
	}
	return filepath.Join(c.dir, nsHex, prefix, keyHex+".chk")
}

func computeBlockHashes(data []byte, blockSize int) []uint64 {
	if blockSize <= 0 || len(data) == 0 {
		return nil
	}
	n := (len(data) + blockSize - 1) / blockSize
	out := make([]uint64, n)
	for i := 0; i < n; i++ {
		lo := i * blockSize
		hi := min(lo+blockSize, len(data))
		sum := blake3.Sum(data[lo:hi])
		out[i] = binary.LittleEndian.Uint64(sum[:8])
	}
	return out
}

// Get reads a full validated entry from the local NVMe disk cache.
// On a miss or integrity failure it returns (nil, false).
func (c *Cache) Get(ns, key []byte) ([]byte, bool) {
	ck := cacheKey{ns: string(ns), key: string(key)}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, false
	}
	h64 := hashCacheKey(ck)
	c.lfu.increment(h64)
	el, ok := c.items[ck]
	if !ok {
		c.mu.Unlock()
		c.misses.Add(1)
		return nil, false
	}
	e := el.Value.(*entry)
	c.ll.MoveToFront(el)
	path := e.path
	expectedSize := e.size
	c.mu.Unlock()

	data, err := os.ReadFile(path)
	if err != nil || int64(len(data)) != expectedSize {
		c.evictCorrupt(ck, path)
		c.misses.Add(1)
		return nil, false
	}
	if c.verify && len(key) == 32 {
		sum := blake3.Sum(data)
		if string(sum[:]) != string(key) {
			c.evictCorrupt(ck, path)
			c.misses.Add(1)
			return nil, false
		}
	}
	c.hits.Add(1)
	c.diskReadBytes.Add(uint64(len(data)))
	c.requestedBytes.Add(uint64(len(data)))
	return data, true
}

// GetRange reads a sub-chunk byte range [off, off+len(dst)) directly from the
// local NVMe cached file via pread, achieving 1.0x disk read amplification
// instead of reading the entire sealed chunk.
//
// When verification is enabled and block hashes are indexed for aligned blocks,
// GetRange authenticates each covered block and automatically evicts corrupt
// files on mismatch.
func (c *Cache) GetRange(ns, key []byte, off int64, dst []byte) (int, bool) {
	if off < 0 || len(dst) == 0 {
		return 0, false
	}
	ck := cacheKey{ns: string(ns), key: string(key)}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return 0, false
	}
	h64 := hashCacheKey(ck)
	c.lfu.increment(h64)
	el, ok := c.items[ck]
	if !ok {
		c.mu.Unlock()
		c.misses.Add(1)
		return 0, false
	}
	e := el.Value.(*entry)
	c.ll.MoveToFront(el)
	path := e.path
	entrySize := e.size
	bHashes := e.blockHashes
	c.mu.Unlock()

	if off+int64(len(dst)) > entrySize {
		c.evictCorrupt(ck, path)
		c.misses.Add(1)
		return 0, false
	}

	f, err := os.Open(path)
	if err != nil {
		c.evictCorrupt(ck, path)
		c.misses.Add(1)
		return 0, false
	}
	n, err := f.ReadAt(dst, off)
	_ = f.Close()
	if err != nil && !errors.Is(err, io.EOF) {
		c.evictCorrupt(ck, path)
		c.misses.Add(1)
		return 0, false
	}
	if n != len(dst) {
		c.evictCorrupt(ck, path)
		c.misses.Add(1)
		return 0, false
	}

	if c.verify && len(bHashes) > 0 && c.blockSize > 0 {
		bs := int64(c.blockSize)
		// Verify every complete block covered by [off, off+len(dst)).
		firstBlock := (off + bs - 1) / bs
		lastEnd := off + int64(n)
		for b := firstBlock; ; b++ {
			bStart := b * bs
			if bStart >= lastEnd {
				break
			}
			bEnd := min(bStart+bs, entrySize)
			if bEnd > lastEnd {
				break
			}
			idx := int(b)
			if idx < len(bHashes) {
				slice := dst[bStart-off : bEnd-off]
				sum := blake3.Sum(slice)
				if binary.LittleEndian.Uint64(sum[:8]) != bHashes[idx] {
					c.evictCorrupt(ck, path)
					c.misses.Add(1)
					return 0, false
				}
			}
		}
	}

	c.rangeHits.Add(1)
	c.diskReadBytes.Add(uint64(n))
	c.requestedBytes.Add(uint64(len(dst)))
	return n, true
}

// Put admits a clean, already-validated immutable entry into the bounded NVMe
// disk cache. Returns true if the entry is now cached on disk, or false if it
// was rejected by the TinyLFU admission filter or exceeds MaxBytes.
func (c *Cache) Put(ns, key, data []byte) bool {
	if len(key) == 0 || len(data) == 0 {
		return false
	}
	size := int64(len(data))
	if size > c.maxBytes {
		return false
	}
	ck := cacheKey{ns: string(ns), key: string(key)}
	h64 := hashCacheKey(ck)

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return false
	}
	c.lfu.increment(h64)
	if el, ok := c.items[ck]; ok {
		e := el.Value.(*entry)
		if e.blockHashes == nil && c.verify {
			e.blockHashes = computeBlockHashes(data, c.blockSize)
		}
		c.ll.MoveToFront(el)
		c.mu.Unlock()
		return true
	}
	// Under capacity pressure, apply W-TinyLFU admission filtering so one-hit
	// scans do not displace frequently accessed chunks.
	if c.admission && c.used+size > c.maxBytes && c.ll.Len() > 0 {
		victim := c.ll.Back().Value.(*entry)
		if !c.lfu.shouldAdmit(h64, victim.hash64) {
			c.mu.Unlock()
			c.rejected.Add(1)
			return false
		}
	}
	c.mu.Unlock()

	dstPath := c.entryPath(ns, key)
	if err := writeAtomic(dstPath, data); err != nil {
		return false
	}
	var bHashes []uint64
	if c.verify {
		bHashes = computeBlockHashes(data, c.blockSize)
	}

	var toRemove []string
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = os.Remove(dstPath)
		return false
	}
	if el, ok := c.items[ck]; ok {
		e := el.Value.(*entry)
		if e.blockHashes == nil {
			e.blockHashes = bHashes
		}
		c.ll.MoveToFront(el)
		c.mu.Unlock()
		return true
	}
	for c.used+size > c.maxBytes && c.ll.Len() > 0 {
		el := c.ll.Back()
		victim := el.Value.(*entry)
		c.ll.Remove(el)
		delete(c.items, victim.k)
		c.used -= victim.size
		toRemove = append(toRemove, victim.path)
		c.evictions.Add(1)
	}
	e := &entry{
		k:           ck,
		hash64:      h64,
		path:        dstPath,
		size:        size,
		blockHashes: bHashes,
	}
	c.items[ck] = c.ll.PushFront(e)
	c.used += size
	c.mu.Unlock()

	for _, p := range toRemove {
		_ = os.Remove(p)
	}
	c.admitted.Add(1)
	c.diskWriteBytes.Add(uint64(size))
	return true
}

func writeAtomic(dstPath string, data []byte) error {
	dir := filepath.Dir(dstPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	var rnd [8]byte
	_, _ = rand.Read(rnd[:])
	tmpPath := dstPath + ".tmp." + hex.EncodeToString(rnd[:])
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func (c *Cache) evictCorrupt(ck cacheKey, path string) {
	c.mu.Lock()
	if el, ok := c.items[ck]; ok {
		e := el.Value.(*entry)
		c.ll.Remove(el)
		delete(c.items, ck)
		c.used -= e.size
		c.corruptEvictions.Add(1)
	}
	c.mu.Unlock()
	_ = os.Remove(path)
}

// Delete removes an entry from the cache and deletes its file from disk.
func (c *Cache) Delete(ns, key []byte) {
	ck := cacheKey{ns: string(ns), key: string(key)}
	var path string
	c.mu.Lock()
	if el, ok := c.items[ck]; ok {
		e := el.Value.(*entry)
		c.ll.Remove(el)
		delete(c.items, ck)
		c.used -= e.size
		path = e.path
	}
	c.mu.Unlock()
	if path != "" {
		_ = os.Remove(path)
	}
}

// Stats returns a snapshot of the disk cache's counters and occupancy.
func (c *Cache) Stats() Stats {
	c.mu.Lock()
	entries := len(c.items)
	used := c.used
	c.mu.Unlock()
	return Stats{
		Entries:          entries,
		UsedBytes:        used,
		MaxBytes:         c.maxBytes,
		Hits:             c.hits.Load(),
		RangeHits:        c.rangeHits.Load(),
		Misses:           c.misses.Load(),
		Admitted:         c.admitted.Load(),
		Rejected:         c.rejected.Load(),
		Evictions:        c.evictions.Load(),
		CorruptEvictions: c.corruptEvictions.Load(),
		DiskReadBytes:    c.diskReadBytes.Load(),
		RequestedBytes:   c.requestedBytes.Load(),
		DiskWriteBytes:   c.diskWriteBytes.Load(),
	}
}

// Close marks the cache closed while preserving clean files on disk for warm
// reuse on subsequent Opens.
func (c *Cache) Close() error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	return nil
}
