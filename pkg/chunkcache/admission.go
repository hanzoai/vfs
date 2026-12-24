// Package chunkcache provides a bounded local NVMe disk cache for clean,
// validated immutable chunks and shards, with W-TinyLFU admission filtering
// and authenticated sub-chunk range reads.
package chunkcache

import (
	"math/bits"
)

// tinyLFU implements a 4-bit Count-Min Sketch paired with a Doorkeeper bitset
// (the frequency-sketch admission policy used by Caffeine / Ristretto).
//
// It is used strictly for clean, immutable cache entries (never authoritative
// dirty data). When the cache is at capacity, a newly fetched candidate is
// admitted only if its estimated access frequency is at least as high as the
// LRU eviction victim's, preventing sequential scans from thrashing hot data.
//
// All methods must be called while holding the owning cache's mutex.
type tinyLFU struct {
	width      uint64 // power-of-two number of 4-bit counters per row
	mask       uint64
	rows       [4][]uint64 // each uint64 packs 16 x 4-bit counters
	doorkeeper []uint64    // 1-bit-per-slot bloom filter for one-hit-wonders
	dkMask     uint64
	additions  uint64
	resetAt    uint64
}

func newTinyLFU(capacityHints int) *tinyLFU {
	w := uint64(nextPow2(max(capacityHints, 256)))
	if w > 1<<20 {
		w = 1 << 20
	}
	words := (w + 15) / 16
	dkBits := w * 2
	dkWords := (dkBits + 63) / 64

	t := &tinyLFU{
		width:      w,
		mask:       w - 1,
		doorkeeper: make([]uint64, dkWords),
		dkMask:     dkBits - 1,
		resetAt:    w * 10,
	}
	for i := range t.rows {
		t.rows[i] = make([]uint64, words)
	}
	return t
}

func nextPow2(n int) int {
	if n <= 1 {
		return 1
	}
	return 1 << bits.Len(uint(n-1))
}

// hashRow derives four independent 64-bit hashes from a 64-bit key digest.
var rowSeeds = [4]uint64{
	0x9e3779b97f4a7c15,
	0xbf58476d1ce4e5b9,
	0x94d049bb133111eb,
	0xd6e8feb86659fd93,
}

func mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func (t *tinyLFU) dkHas(h uint64) bool {
	b1 := mix64(h^0x517cc1b727220a95) & t.dkMask
	b2 := mix64(h^0x2545f4914f6cdd1d) & t.dkMask
	return (t.doorkeeper[b1>>6]&(1<<(b1&63)) != 0) &&
		(t.doorkeeper[b2>>6]&(1<<(b2&63)) != 0)
}

func (t *tinyLFU) dkSet(h uint64) {
	b1 := mix64(h^0x517cc1b727220a95) & t.dkMask
	b2 := mix64(h^0x2545f4914f6cdd1d) & t.dkMask
	t.doorkeeper[b1>>6] |= 1 << (b1 & 63)
	t.doorkeeper[b2>>6] |= 1 << (b2 & 63)
}

// increment records one observation of key hash h.
func (t *tinyLFU) increment(h uint64) {
	if !t.dkHas(h) {
		t.dkSet(h)
	} else {
		for r := 0; r < 4; r++ {
			idx := mix64(h^rowSeeds[r]) & t.mask
			word := idx >> 4
			shift := (idx & 15) * 4
			cur := (t.rows[r][word] >> shift) & 0x0f
			if cur < 0x0f {
				t.rows[r][word] += uint64(1) << shift
			}
		}
	}
	t.additions++
	if t.additions >= t.resetAt {
		t.reset()
	}
}

// estimate returns the estimated recent frequency of h in [0, 16].
func (t *tinyLFU) estimate(h uint64) uint8 {
	minVal := uint8(0x0f)
	for r := 0; r < 4; r++ {
		idx := mix64(h^rowSeeds[r]) & t.mask
		word := idx >> 4
		shift := (idx & 15) * 4
		v := uint8((t.rows[r][word] >> shift) & 0x0f)
		if v < minVal {
			minVal = v
		}
	}
	if t.dkHas(h) {
		minVal++
	}
	return minVal
}

// shouldAdmit reports whether a candidate entry should displace an eviction victim.
func (t *tinyLFU) shouldAdmit(candidateHash, victimHash uint64) bool {
	return t.estimate(candidateHash) >= t.estimate(victimHash)
}

// reset halves every 4-bit counter and clears the doorkeeper so older history
// ages out gracefully.
func (t *tinyLFU) reset() {
	const maskEven = 0x7777777777777777
	for r := 0; r < 4; r++ {
		row := t.rows[r]
		for i := range row {
			row[i] = (row[i] >> 1) & maskEven
		}
	}
	clear(t.doorkeeper)
	t.additions >>= 1
}
