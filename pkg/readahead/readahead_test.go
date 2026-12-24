package readahead

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPlanRangesContiguousSamePack(t *testing.T) {
	spans := []ChunkSpan{
		{Index: 2, PackKey: "pack/aa/1", Offset: 2000, Length: 1000},
		{Index: 0, PackKey: "pack/aa/1", Offset: 0, Length: 1000},
		{Index: 1, PackKey: "pack/aa/1", Offset: 1000, Length: 1000},
	}
	got := PlanRanges(spans, DefaultCoalescePolicy())
	if len(got) != 1 {
		t.Fatalf("got %d ranges, want 1", len(got))
	}
	r := got[0]
	if r.Offset != 0 || r.Length != 3000 || r.UsefulBytes != 3000 {
		t.Fatalf("range = %+v, want Offset=0 Length=3000 UsefulBytes=3000", r)
	}
	if r.Amplification() != 1.0 {
		t.Fatalf("amplification = %v, want 1.0", r.Amplification())
	}
	if len(r.Chunks) != 3 {
		t.Fatalf("chunks = %d, want 3", len(r.Chunks))
	}
}

func TestPlanRangesGapAndAmplificationGate(t *testing.T) {
	pol := CoalescePolicy{
		MaxGapBytes:      64 << 10,
		MaxSpanBytes:     4 << 20,
		MaxAmplification: 1.25,
		MaxChunksPerSpan: 16,
	}

	// Two 200 KiB chunks separated by a 40 KiB gap:
	// span = 440 KiB, useful = 400 KiB, ratio = 1.10 <= 1.25 -> MUST coalesce.
	coalescable := []ChunkSpan{
		{Index: 0, PackKey: "pack/aa/1", Offset: 0, Length: 200 << 10},
		{Index: 1, PackKey: "pack/aa/1", Offset: 240 << 10, Length: 200 << 10},
	}
	got := PlanRanges(coalescable, pol)
	if len(got) != 1 {
		t.Fatalf("expected coalescing for 1.10x amp, got %d ranges", len(got))
	}
	if got[0].Length != 440<<10 || got[0].UsefulBytes != 400<<10 {
		t.Fatalf("unexpected range: %+v", got[0])
	}

	// Two 32 KiB chunks separated by a 40 KiB gap:
	// gap <= 64 KiB, BUT span = 104 KiB, useful = 64 KiB, ratio = 1.625 > 1.25 -> MUST NOT coalesce.
	highAmp := []ChunkSpan{
		{Index: 0, PackKey: "pack/aa/1", Offset: 0, Length: 32 << 10},
		{Index: 1, PackKey: "pack/aa/1", Offset: 72 << 10, Length: 32 << 10},
	}
	got = PlanRanges(highAmp, pol)
	if len(got) != 2 {
		t.Fatalf("expected 2 separate ranges when amp=1.625 > 1.25, got %d", len(got))
	}

	// Gap > MaxGapBytes -> MUST NOT coalesce even if amp <= 1.25.
	largeGap := []ChunkSpan{
		{Index: 0, PackKey: "pack/aa/1", Offset: 0, Length: 1 << 20},
		{Index: 1, PackKey: "pack/aa/1", Offset: (1 << 20) + (128 << 10), Length: 1 << 20},
	}
	got = PlanRanges(largeGap, pol)
	if len(got) != 2 {
		t.Fatalf("expected 2 separate ranges when gap=128KiB > 64KiB, got %d", len(got))
	}
}

func TestPlanRangesMaxSpanAndMultiPack(t *testing.T) {
	pol := CoalescePolicy{
		MaxGapBytes:      0,
		MaxSpanBytes:     2 << 20,
		MaxAmplification: 1.0,
		MaxChunksPerSpan: 16,
	}
	spans := []ChunkSpan{
		{Index: 0, PackKey: "pack/aa/1", Offset: 0, Length: 1 << 20},
		{Index: 1, PackKey: "pack/aa/1", Offset: 1 << 20, Length: 1 << 20},
		{Index: 2, PackKey: "pack/aa/1", Offset: 2 << 20, Length: 1 << 20},
		{Index: 3, PackKey: "pack/bb/2", Offset: 0, Length: 1 << 20},
	}
	got := PlanRanges(spans, pol)
	if len(got) != 3 {
		t.Fatalf("got %d ranges, want 3 (2MiB + 1MiB in pack 1, 1MiB in pack 2)", len(got))
	}
	if got[0].Length != 2<<20 || got[1].Length != 1<<20 || got[2].PackKey != "pack/bb/2" {
		t.Fatalf("unexpected ranges: %+v", got)
	}
}

func TestTrackerAdaptiveSequentialAndReset(t *testing.T) {
	tr := NewTracker(Policy{
		ConfirmReads:    2,
		InitialWindow:   1 << 20,
		MaxWindow:       4 << 20,
		MaxChunks:       8,
		SequentialSlack: 4 << 10,
	})
	defer tr.Close()

	// 1st read: unconfirmed, no trigger.
	d1 := tr.Observe(0, 512<<10)
	if d1.Trigger {
		t.Fatalf("first read should not trigger prefetch: %+v", d1)
	}

	// 2nd contiguous read: confirms sequential access, triggers 1 MiB window.
	d2 := tr.Observe(512<<10, 512<<10)
	if !d2.Sequential || !d2.Trigger || d2.WindowBytes != 1<<20 || d2.FromOffset != 1<<20 {
		t.Fatalf("second sequential read unexpected decision: %+v", d2)
	}

	// 3rd contiguous read: adaptive window doubles to 2 MiB.
	d3 := tr.Observe(1<<20, 512<<10)
	if !d3.Sequential || !d3.Trigger || d3.WindowBytes != 2<<20 {
		t.Fatalf("third sequential read unexpected decision: %+v", d3)
	}

	// 4th contiguous read: adaptive window doubles to 4 MiB (cap).
	d4 := tr.Observe(1536<<10, 512<<10)
	if !d4.Sequential || d4.WindowBytes != 4<<20 {
		t.Fatalf("fourth sequential read unexpected decision: %+v", d4)
	}

	// 5th contiguous read: window stays capped at MaxWindow (4 MiB).
	d5 := tr.Observe(2<<20, 512<<10)
	if !d5.Sequential || d5.WindowBytes != 4<<20 {
		t.Fatalf("fifth sequential read should stay capped at 4 MiB: %+v", d5)
	}

	// Random backward seek resets streak & window.
	dSeek := tr.Observe(128<<10, 64<<10)
	if dSeek.Sequential || dSeek.Trigger {
		t.Fatalf("backward seek should reset sequential streak: %+v", dSeek)
	}

	// Next sequential read after reset confirms again at InitialWindow (1 MiB).
	dAfter := tr.Observe(192<<10, 64<<10)
	if !dAfter.Sequential || !dAfter.Trigger || dAfter.WindowBytes != 1<<20 {
		t.Fatalf("expected restart at InitialWindow 1 MiB: %+v", dAfter)
	}
}

func TestTrackerCancellationOnSeekAndClose(t *testing.T) {
	tr := NewTracker(DefaultPolicy())
	tr.Observe(0, 64<<10)
	d := tr.Observe(64<<10, 64<<10)
	if !d.Trigger {
		t.Fatalf("expected trigger")
	}

	started := make(chan struct{})
	cancelled := make(chan struct{})
	ok := tr.Start(context.Background(), func(ctx context.Context) {
		close(started)
		<-ctx.Done()
		close(cancelled)
	})
	if !ok {
		t.Fatal("Start returned false")
	}
	<-started

	// Random seek must cancel in-flight prefetch immediately.
	dSeek := tr.Observe(10<<20, 64<<10)
	if !dSeek.Cancelled {
		t.Fatalf("expected Cancelled=true on random seek")
	}
	select {
	case <-cancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight prefetch was not cancelled on random seek")
	}

	// Close must cancel any new prefetch and wait for goroutines to exit.
	var exited atomic.Bool
	started2 := make(chan struct{})
	tr.Start(context.Background(), func(ctx context.Context) {
		close(started2)
		<-ctx.Done()
		exited.Store(true)
	})
	<-started2
	tr.Close()
	if !exited.Load() {
		t.Fatal("Close returned before background goroutine exited")
	}
}

func TestTrackerConcurrentRace(t *testing.T) {
	tr := NewTracker(DefaultPolicy())
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				off := uint64(i * 64 << 10)
				d := tr.Observe(off, 64<<10)
				if d.Trigger {
					tr.Start(context.Background(), func(ctx context.Context) {
						select {
						case <-ctx.Done():
						case <-time.After(time.Millisecond):
						}
					})
				}
			}
		}(g)
	}
	wg.Wait()
	tr.Close()
}
