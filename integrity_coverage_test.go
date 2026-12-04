package vfs_test

import (
	"context"
	"sort"
	"testing"

	"hanzo.ai/vfs"
	"hanzo.ai/vfs/internal/storetest"
	"hanzo.ai/vfs/pkg/backend"
)

// What Verify can see, measured rather than asserted.
//
// Its nine Damage kinds are not nine equal detectors. Verify reaches an object in a fixed
// order and stops at the first check that fails, and the checks before the expensive ones are
// functions of the name the tree already stores: a shard's ref is the BLAKE3 of its sealed
// bytes, and a chunk frame is sealed with an AEAD bound to the Volume and the chunk id. A
// store can only change bytes, so it can never reach ShardSeal, ShardShape, ChunkTable or
// ChunkHash: the cheaper check fires first, every time. Those four detect a lying encoder -- a
// wrong key, a wrong AAD, a wrong metadata format -- not a store that rotted. The tests below
// pin that partition down, so the four are not mistaken for untested code and the five that
// matter are not mistaken for the whole.

// readingMem records what a Volume asks its store for: the bound of each read, and how much
// came back. Verify's peak memory is its store's answer to the largest bound it names, so the
// bound is the number that has to stay put as a volume grows.
type readingMem struct {
	backend.Backend
	gets        int
	peakRequest int64
	peakReturn  int
	returned    int64
}

func (r *readingMem) Get(ctx context.Context, key string, max int64) ([]byte, backend.Version, error) {
	b, v, err := r.Backend.Get(ctx, key, max)
	r.gets++
	if max > r.peakRequest {
		r.peakRequest = max
	}
	if len(b) > r.peakReturn {
		r.peakReturn = len(b)
	}
	r.returned += int64(len(b))
	return b, v, err
}

func readProfile(t *testing.T, total int) (peakRequest int64, peakReturn int, returned int64) {
	t.Helper()
	be, c, v := memWithTarget(t, 4<<20)
	// One file, so every byte of it is a chunk a pack holds rather than an inline value.
	write(t, v, vfs.RootInode, "f", content(11, total))
	flush(t, v)
	v.Close()

	rm := &readingMem{Backend: be}
	ro := reopen(t, rm, c)
	defer ro.Close()
	rm.gets, rm.peakRequest, rm.peakReturn, rm.returned = 0, 0, 0, 0

	r, err := ro.Verify(ctx, vfs.VerifyOptions{All: true})
	if err != nil {
		t.Fatalf("verify %d bytes: %v", total, err)
	}
	if r.Bytes != rm.returned {
		t.Fatalf("report counts %d bytes read, the store returned %d", r.Bytes, rm.returned)
	}
	return rm.peakRequest, rm.peakReturn, rm.returned
}

// TestVerifyReadsOnePackAtATime measures the memory bound instead of stating it: a Volume eight
// times larger must not make Verify ask its store for a larger object. One volume at a time,
// one object of it in memory, whatever the volume holds.
func TestVerifyReadsOnePackAtATime(t *testing.T) {
	// packRead is the largest bound Verify names: pack.go reads a pack at
	// packTarget+packRoom = 16 MiB + maxChunk + 64 KiB, and a shard at maxShard = 1 MiB.
	const packRead = 16<<20 + 4<<20 + 64<<10

	sizes := []int{2 << 20, 9 << 20, sized(12<<20, 28<<20)}
	var first int64
	for i, n := range sizes {
		peak, ret, _ := readProfile(t, n)
		if peak > packRead {
			t.Fatalf("%d-byte volume: verify asked for %d bytes at once, more than one pack (%d)",
				n, peak, packRead)
		}
		if ret > int(peak) {
			t.Fatalf("%d-byte volume: the store returned %d bytes for a bound of %d", n, ret, peak)
		}
		if i == 0 {
			first = peak
			continue
		}
		if peak != first {
			t.Fatalf("%d-byte volume: verify's largest read is %d on a %d-byte volume and %d on a %d-byte one; it grew with the store",
				n, peak, n, first, sizes[0])
		}
	}
}

// TestVerifyKindsReachableFromTheStore is the partition: every way a store can be wrong about an
// object it still holds, and the kinds each way produces. A mutation that yields one of the four
// encoder-only kinds would mean the check order no longer protects the expensive checks.
func TestVerifyKindsReachableFromTheStore(t *testing.T) {
	reachable := map[vfs.Damage]bool{
		vfs.ShardMissing: true, vfs.ShardName: true,
		vfs.PackMissing: true, vfs.PackShort: true, vfs.ChunkSeal: true,
	}
	encoderOnly := []vfs.Damage{vfs.ShardSeal, vfs.ShardShape, vfs.ChunkTable, vfs.ChunkHash}

	// fixture is one Volume holding a pack and a small file whose bytes live in a shard. The
	// store keeps shards the Head no longer names, so a mutation is applied to every shard:
	// nothing verifies an unreferenced object, and that is not a fault.
	fixture := func(t *testing.T) (*storetest.Mem, vfs.Cipher) {
		t.Helper()
		be, c, v := memWithTarget(t, 64<<10)
		write(t, v, vfs.RootInode, "big", content(12, 300<<10))
		write(t, v, vfs.RootInode, "small", content(13, 40))
		flush(t, v)
		v.Close()
		return be, c
	}
	kindOf := func(t *testing.T, be *storetest.Mem, c vfs.Cipher) vfs.Damage {
		t.Helper()
		ro := reopen(t, be, c)
		defer ro.Close()
		r, _ := ro.Verify(ctx, vfs.VerifyOptions{All: true})
		if r == nil || len(r.Damaged) == 0 {
			return 0
		}
		return r.Damaged[0].Kind
	}
	aPack := func(t *testing.T, be *storetest.Mem) string {
		t.Helper()
		packs := keysWith(be, "pack/")
		if len(packs) == 0 {
			t.Fatal("the fixture wrote no pack")
		}
		sort.Strings(packs)
		return packs[0]
	}

	seen := map[vfs.Damage]bool{}

	t.Run("a bit flipped in a shard", func(t *testing.T) {
		be, c := fixture(t)
		for _, k := range keysWith(be, "meta/") {
			b := be.Dump()[k]
			b[len(b)/2] ^= 0xFF
			if err := be.Put(ctx, k, b); err != nil {
				t.Fatal(err)
			}
			if d := kindOf(t, be, c); d != 0 {
				seen[d] = true
				if d != vfs.ShardName {
					t.Fatalf("a shard with a flipped bit: %v, want %v", d, vfs.ShardName)
				}
			}
			b[len(b)/2] ^= 0xFF
			if err := be.Put(ctx, k, b); err != nil {
				t.Fatal(err)
			}
		}
		if !seen[vfs.ShardName] {
			t.Fatal("no shard reported a name that does not match its bytes")
		}
	})

	t.Run("a shard gone", func(t *testing.T) {
		be, c := fixture(t)
		for _, k := range keysWith(be, "meta/") {
			if err := be.Delete(ctx, k); err != nil {
				t.Fatal(err)
			}
		}
		d := kindOf(t, be, c)
		if d != vfs.ShardMissing {
			t.Fatalf("every shard deleted: %v, want %v", d, vfs.ShardMissing)
		}
		seen[d] = true
	})

	t.Run("a bit flipped in a pack", func(t *testing.T) {
		for _, where := range []string{"first", "middle", "last"} {
			be, c := fixture(t)
			key := aPack(t, be)
			b := be.Dump()[key]
			switch where {
			case "first":
				b[0] ^= 0xFF
			case "middle":
				b[len(b)/2] ^= 0xFF
			case "last":
				b[len(b)-1] ^= 0xFF
			}
			if err := be.Put(ctx, key, b); err != nil {
				t.Fatal(err)
			}
			d := kindOf(t, be, c)
			if d != vfs.ChunkSeal {
				t.Fatalf("a pack with its %s byte flipped: %v, want %v", where, d, vfs.ChunkSeal)
			}
			seen[d] = true
		}
	})

	t.Run("a pack shorter than what it holds", func(t *testing.T) {
		be, c := fixture(t)
		key := aPack(t, be)
		if err := be.Put(ctx, key, be.Dump()[key][:16]); err != nil {
			t.Fatal(err)
		}
		d := kindOf(t, be, c)
		if d != vfs.PackShort {
			t.Fatalf("a truncated pack: %v, want %v", d, vfs.PackShort)
		}
		seen[d] = true
	})

	t.Run("a pack gone", func(t *testing.T) {
		be, c := fixture(t)
		if err := be.Delete(ctx, aPack(t, be)); err != nil {
			t.Fatal(err)
		}
		d := kindOf(t, be, c)
		if d != vfs.PackMissing {
			t.Fatalf("a deleted pack: %v, want %v", d, vfs.PackMissing)
		}
		seen[d] = true
	})

	for _, d := range encoderOnly {
		if seen[d] {
			t.Fatalf("%v was reported for a store that only changed bytes; the check order that makes the expensive checks unreachable from below the cipher is gone", d)
		}
	}
	for d := range reachable {
		if !seen[d] {
			t.Errorf("%v was never reported, though a store that changes bytes can produce it", d)
		}
	}
	if len(seen) != len(reachable) {
		t.Fatalf("%d kinds reported, %d reachable from the store", len(seen), len(reachable))
	}
}

// TestVerifyDoesNotVouchForBytesPastTheLastFrame declares the one limit the coverage above has:
// the frames a chunk table names are authenticated, and a pack's length is not. Bytes appended
// after the last frame are outside every check, and nothing reads them either. The asymmetry is
// the point -- the last byte of the last frame is caught, one byte past it is not -- so a caller
// that treats a whole pack as authenticated bytes would be reading more than Verify measured.
func TestVerifyDoesNotVouchForBytesPastTheLastFrame(t *testing.T) {
	be, c, v := memWithTarget(t, 64<<10)
	write(t, v, vfs.RootInode, "big", content(14, 70<<10))
	flush(t, v)
	v.Close()

	packs := keysWith(be, "pack/")
	if len(packs) == 0 {
		t.Fatal("the fixture wrote no pack")
	}
	sort.Strings(packs)
	key := packs[0]
	orig := append([]byte(nil), be.Dump()[key]...)

	verifyErr := func(t *testing.T) error {
		t.Helper()
		ro := reopen(t, be, c)
		defer ro.Close()
		_, err := ro.Verify(ctx, vfs.VerifyOptions{All: true})
		return err
	}

	b := append([]byte(nil), orig...)
	b[len(b)-1] ^= 0xFF
	if err := be.Put(ctx, key, b); err != nil {
		t.Fatal(err)
	}
	if err := verifyErr(t); err == nil {
		t.Fatal("the last byte of a pack was flipped inside its last frame and Verify reported the Head whole")
	}

	grown := append(append([]byte(nil), orig...), 0xA5, 0xA5)
	if err := be.Put(ctx, key, grown); err != nil {
		t.Fatal(err)
	}
	if err := verifyErr(t); err != nil {
		t.Fatalf("two bytes appended past the last frame changed the verdict: %v", err)
	}
	if err := be.Put(ctx, key, orig); err != nil {
		t.Fatal(err)
	}
}

// TestVerifyNamesTheFrameThatIsShort: PackShort is the fault a report is read for, so it has to
// name the place, not just the pack. Where the frames fall inside a pack depends on the chunk
// boundaries, which the Volume's seed draws, so the two cuts below are stated in terms any
// chunking satisfies: a pack cut inside its first frame names offset 0, and a pack cut by one byte
// names a frame that ends at the pack's last byte -- that is, the frames tile the pack exactly,
// which is the fact TestVerifyDoesNotVouchForBytesPastTheLastFrame turns around.
func TestVerifyNamesTheFrameThatIsShort(t *testing.T) {
	fixture := func(t *testing.T) (*storetest.Mem, vfs.Cipher, string) {
		t.Helper()
		be, c, v := memWithTarget(t, 64<<10)
		write(t, v, vfs.RootInode, "big", content(15, 300<<10))
		flush(t, v)
		v.Close()
		packs := keysWith(be, "pack/")
		if len(packs) == 0 {
			t.Fatal("the fixture wrote no pack")
		}
		sort.Strings(packs)
		return be, c, packs[0]
	}
	only := func(t *testing.T, be *storetest.Mem, c vfs.Cipher) vfs.Fault {
		t.Helper()
		ro := reopen(t, be, c)
		defer ro.Close()
		r, err := ro.Verify(ctx, vfs.VerifyOptions{All: true})
		if err == nil || r == nil || len(r.Damaged) != 1 {
			t.Fatalf("verify a cut pack: err = %v, faults = %d", err, len(r.Damaged))
		}
		if r.Chunks != 0 && r.Damaged[0].Kind != vfs.PackShort {
			t.Fatalf("kind %v, want %v", r.Damaged[0].Kind, vfs.PackShort)
		}
		return r.Damaged[0]
	}

	t.Run("cut inside the first frame", func(t *testing.T) {
		be, c, key := fixture(t)
		full := len(be.Dump()[key])
		if err := be.Put(ctx, key, be.Dump()[key][:16]); err != nil {
			t.Fatal(err)
		}
		f := only(t, be, c)
		if f.Kind != vfs.PackShort || f.Key != key {
			t.Fatalf("fault %v on %q, want %v on %q", f.Kind, f.Key, vfs.PackShort, key)
		}
		if f.Off != 0 || f.N == 0 || f.N > uint64(full) {
			t.Fatalf("fault names off=%d n=%d inside a %d-byte pack cut to 16: the head of the pack is the first frame",
				f.Off, f.N, full)
		}
	})

	t.Run("cut by one byte", func(t *testing.T) {
		be, c, key := fixture(t)
		full := len(be.Dump()[key])
		if err := be.Put(ctx, key, be.Dump()[key][:full-1]); err != nil {
			t.Fatal(err)
		}
		f := only(t, be, c)
		if f.Kind != vfs.PackShort || f.Key != key {
			t.Fatalf("fault %v on %q, want %v on %q", f.Kind, f.Key, vfs.PackShort, key)
		}
		if f.Off+f.N != uint64(full) {
			t.Fatalf("fault names off=%d n=%d, which ends at %d in a %d-byte pack: the frame that reaches the cut ends at the pack",
				f.Off, f.N, f.Off+f.N, full)
		}
		if f.Off > 0 && f.N >= uint64(full) {
			t.Fatalf("fault names %d bytes from offset %d of a %d-byte pack: it named the pack, not the frame",
				f.N, f.Off, full)
		}
	})
}
