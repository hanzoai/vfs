package readahead

import (
	"context"
	"sync"
	"sync/atomic"
)

// Default adaptive sequential read-ahead parameters.
const (
	DefaultConfirmReads    int    = 2
	DefaultInitialWindow   int64  = 1 << 20 // 1 MiB
	DefaultMaxWindow       int64  = 8 << 20 // 8 MiB
	DefaultMaxChunks       int    = 16
	DefaultSequentialSlack uint64 = 64 << 10 // 64 KiB
)

// Policy configures per-handle adaptive sequential read-ahead.
type Policy struct {
	// ConfirmReads is the number of consecutive sequential reads required
	// before launching background prefetch (minimum 2).
	ConfirmReads int
	// InitialWindow is the starting prefetch byte budget once sequential
	// access is confirmed.
	InitialWindow int64
	// MaxWindow caps the adaptive prefetch byte budget per handle.
	MaxWindow int64
	// MaxChunks caps the number of following chunks prefetched per wave.
	MaxChunks int
	// SequentialSlack allows small forward gaps between consecutive reads
	// while still counting the stream as sequential.
	SequentialSlack uint64
}

// DefaultPolicy returns the default adaptive sequential read-ahead policy.
func DefaultPolicy() Policy {
	return Policy{
		ConfirmReads:    DefaultConfirmReads,
		InitialWindow:   DefaultInitialWindow,
		MaxWindow:       DefaultMaxWindow,
		MaxChunks:       DefaultMaxChunks,
		SequentialSlack: DefaultSequentialSlack,
	}
}

func (p Policy) normalized() Policy {
	if p.ConfirmReads < 2 {
		p.ConfirmReads = DefaultConfirmReads
	}
	if p.InitialWindow <= 0 {
		p.InitialWindow = DefaultInitialWindow
	}
	if p.MaxWindow < p.InitialWindow {
		p.MaxWindow = p.InitialWindow
	}
	if p.MaxChunks <= 0 {
		p.MaxChunks = DefaultMaxChunks
	}
	return p
}

// Decision describes what read-ahead action to take for an observed read.
type Decision struct {
	Sequential  bool   // true when the read continued a sequential stream
	Trigger     bool   // true when a background prefetch wave should start
	Cancelled   bool   // true when an in-flight prefetch was cancelled due to non-sequential seek
	FromOffset  uint64 // file offset where prefetching should begin
	BudgetBytes int64  // maximum bytes to prefetch in this wave
	MaxChunks   int    // maximum chunks to prefetch in this wave
	WindowBytes int64  // current adaptive read-ahead window
}

// Tracker detects sequential read streams on a file handle, adaptively grows
// a byte-limited prefetch window, and manages cancellable background prefetch
// goroutines so random seeks and handle closes cancel stale I/O immediately.
type Tracker struct {
	pol Policy

	mu              sync.Mutex
	closed          bool
	hasLast         bool
	lastEnd         uint64
	streak          int
	window          int64
	prefetchedUntil uint64

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewTracker constructs a Tracker with the given policy.
func NewTracker(pol Policy) *Tracker {
	return &Tracker{pol: pol.normalized()}
}

// Observe records a read of [off, off+length) and returns the read-ahead decision.
// On non-sequential seeks (backward seeks or forward jumps beyond SequentialSlack),
// any in-flight prefetch is cancelled immediately and the adaptive window resets.
func (t *Tracker) Observe(off, length uint64) Decision {
	if length == 0 {
		return Decision{}
	}
	end := off + length
	if end < off {
		return Decision{}
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return Decision{}
	}

	if !t.hasLast {
		t.hasLast = true
		t.lastEnd = end
		t.streak = 1
		return Decision{}
	}

	// Sequential if continuing forward within slack, or overlapping forward progress.
	isSeq := (off >= t.lastEnd && off-t.lastEnd <= t.pol.SequentialSlack) ||
		(off < t.lastEnd && end > t.lastEnd)

	if !isSeq {
		cancelled := false
		if t.cancel != nil {
			t.cancel()
			t.cancel = nil
			cancelled = true
		}
		t.lastEnd = end
		t.streak = 1
		t.window = 0
		t.prefetchedUntil = 0
		return Decision{Sequential: false, Cancelled: cancelled}
	}

	t.streak++
	t.lastEnd = end

	if t.streak < t.pol.ConfirmReads {
		return Decision{Sequential: true}
	}

	// Confirmed sequential access: grow adaptive window up to MaxWindow.
	if t.window == 0 {
		t.window = t.pol.InitialWindow
	} else {
		t.window = min(t.window*2, t.pol.MaxWindow)
	}

	from := max(end, t.prefetchedUntil)
	targetEnd := end + uint64(t.window)
	if targetEnd <= from {
		return Decision{Sequential: true, WindowBytes: t.window}
	}

	budget := min(int64(targetEnd-from), t.pol.MaxWindow)
	t.prefetchedUntil = from + uint64(budget)

	return Decision{
		Sequential:  true,
		Trigger:     true,
		FromOffset:  from,
		BudgetBytes: budget,
		MaxChunks:   t.pol.MaxChunks,
		WindowBytes: t.window,
	}
}

// MarkPrefetched advances the high-water mark to the actual end offset covered
// by scheduled chunks, preventing duplicate scheduling of chunks already queued.
func (t *Tracker) MarkPrefetched(endOffset uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if endOffset > t.prefetchedUntil {
		t.prefetchedUntil = endOffset
	}
}

// Start launches a cancellable background prefetch function bound to parent.
// If the tracker is closed or parent is already done, fn is not started and
// Start returns false.
func (t *Tracker) Start(parent context.Context, fn func(ctx context.Context)) bool {
	if parent == nil || parent.Err() != nil {
		return false
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return false
	}
	ctx, cancel := context.WithCancel(parent)
	prev := t.cancel
	t.cancel = func() {
		if prev != nil {
			prev()
		}
		cancel()
	}
	t.wg.Add(1)
	t.mu.Unlock()

	go func() {
		defer t.wg.Done()
		defer cancel()
		fn(ctx)
	}()
	return true
}

// Cancel cancels any in-flight prefetch waves without closing the tracker.
func (t *Tracker) Cancel() {
	t.mu.Lock()
	cancel := t.cancel
	t.cancel = nil
	t.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// Close cancels any in-flight prefetch waves and waits for all background
// goroutines to exit. Safe to call multiple times.
func (t *Tracker) Close() {
	t.mu.Lock()
	t.closed = true
	cancel := t.cancel
	t.cancel = nil
	t.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	t.wg.Wait()
}

// Stats holds lock-free read-ahead and coalescing counters.
type Stats struct {
	RangeGETs         atomic.Int64
	CoalescedRanges   atomic.Int64
	ChunksFetched     atomic.Int64
	BytesFetched      atomic.Int64
	BytesUsed         atomic.Int64
	PrefetchWaves     atomic.Int64
	PrefetchChunks    atomic.Int64
	PrefetchCancelled atomic.Int64
}

// StatsSnapshot is a point-in-time copy of Stats.
type StatsSnapshot struct {
	RangeGETs         int64
	CoalescedRanges   int64
	ChunksFetched     int64
	BytesFetched      int64
	BytesUsed         int64
	PrefetchWaves     int64
	PrefetchChunks    int64
	PrefetchCancelled int64
}

// Snapshot returns a consistent-enough atomic snapshot of the counters.
func (s *Stats) Snapshot() StatsSnapshot {
	return StatsSnapshot{
		RangeGETs:         s.RangeGETs.Load(),
		CoalescedRanges:   s.CoalescedRanges.Load(),
		ChunksFetched:     s.ChunksFetched.Load(),
		BytesFetched:      s.BytesFetched.Load(),
		BytesUsed:         s.BytesUsed.Load(),
		PrefetchWaves:     s.PrefetchWaves.Load(),
		PrefetchChunks:    s.PrefetchChunks.Load(),
		PrefetchCancelled: s.PrefetchCancelled.Load(),
	}
}

// Amplification returns BytesFetched / BytesUsed (1.0 if BytesUsed == 0).
func (s StatsSnapshot) Amplification() float64 {
	if s.BytesUsed <= 0 {
		return 1.0
	}
	return float64(s.BytesFetched) / float64(s.BytesUsed)
}
