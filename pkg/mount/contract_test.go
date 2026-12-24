package mount

import (
	"testing"
	"time"

	"hanzo.ai/vfs"
)

func TestAckLevelDurabilityContract(t *testing.T) {
	if AckBuffered.SurvivesDaemonCrash() || AckBuffered.SurvivesNodeCrash() {
		t.Fatal("AckBuffered must NEVER be treated as durable across daemon or node crashes")
	}
	if !AckJournaled.SurvivesDaemonCrash() || AckJournaled.SurvivesNodeCrash() {
		t.Fatal("AckJournaled must survive daemon crash only, not node loss")
	}
	if !AckPublished.SurvivesDaemonCrash() || !AckPublished.SurvivesNodeCrash() {
		t.Fatal("AckPublished must survive both daemon crash and node loss")
	}
	if AckBuffered.String() != "buffered" || AckJournaled.String() != "journaled" || AckPublished.String() != "published" {
		t.Fatalf("unexpected AckLevel strings: %q %q %q", AckBuffered, AckJournaled, AckPublished)
	}
}

func TestWritebackConfigDefaultsAndValidation(t *testing.T) {
	cfg := (WritebackConfig{}).WithDefaults()
	if cfg.MaxWrite != DefaultMaxWrite {
		t.Fatalf("default MaxWrite = %d, want %d", cfg.MaxWrite, DefaultMaxWrite)
	}
	if cfg.DirtyWindow != DefaultDirtyWindow {
		t.Fatalf("default DirtyWindow = %d, want %d", cfg.DirtyWindow, DefaultDirtyWindow)
	}
	if cfg.PublishBound != DefaultPublishBound {
		t.Fatalf("default PublishBound = %v, want %v", cfg.PublishBound, DefaultPublishBound)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config failed Validate: %v", err)
	}

	bad := []WritebackConfig{
		{MaxWrite: 1024, PublishBound: time.Second},
		{MaxWrite: 2 << 20, PublishBound: time.Second},
		{MaxWrite: 5000, PublishBound: time.Second},
		{MaxWrite: DefaultMaxWrite, BackpressureTimeout: -time.Millisecond, PublishBound: time.Second},
		{MaxWrite: DefaultMaxWrite, PublishBound: 0},
	}
	for i, c := range bad {
		if err := c.Validate(); err == nil {
			t.Errorf("case %d (%+v): Validate = nil, want error", i, c)
		}
	}
}

func TestWritebackStatsSnapshot(t *testing.T) {
	var st WritebackStats
	st.recordWrite(4096)
	st.recordWrite(1 << 20)
	st.recordWrite(65536)
	st.recordFsync(250 * time.Microsecond)
	st.syncFSOps.Add(2)
	st.closeFlushOps.Add(3)
	st.dirtyThrottleEvents.Add(1)
	st.dirtyRejectEvents.Add(1)
	st.lifecycleBarriers.Add(4)

	snap := st.Snapshot()
	if snap.KernelWriteOps != 3 || snap.KernelWriteBytes != 4096+(1<<20)+65536 {
		t.Fatalf("unexpected write totals: %+v", snap)
	}
	if snap.MaxObservedWriteSize != 1<<20 {
		t.Fatalf("MaxObservedWriteSize = %d, want %d", snap.MaxObservedWriteSize, 1<<20)
	}
	if snap.FsyncOps != 1 || snap.FsyncNanos != uint64((250*time.Microsecond).Nanoseconds()) {
		t.Fatalf("unexpected fsync stats: %+v", snap)
	}
	if snap.SyncFSOps != 2 || snap.CloseFlushOps != 3 || snap.LifecycleBarriers != 4 {
		t.Fatalf("unexpected barrier/close stats: %+v", snap)
	}
}

func TestEvaluateContract(t *testing.T) {
	bound := 5 * time.Second

	// Journaled locally, within 5 s publication bound.
	c1 := EvaluateContract(vfs.State{Visible: 10, Durable: 10, Published: 6, Backlog: 4096, Age: 2 * time.Second}, bound)
	if c1.HighestAck != AckJournaled || !c1.WithinPublishBound || c1.UnpublishedSeqs != 4 {
		t.Fatalf("unexpected c1: %+v", c1)
	}

	// Published cleanly to S3.
	c2 := EvaluateContract(vfs.State{Visible: 10, Durable: 10, Published: 10, Backlog: 0, Age: 0}, bound)
	if c2.HighestAck != AckPublished || !c2.WithinPublishBound || c2.UnpublishedSeqs != 0 {
		t.Fatalf("unexpected c2: %+v", c2)
	}

	// Degraded publisher (S3 failing) breaches publish bound.
	c3 := EvaluateContract(vfs.State{Visible: 12, Durable: 12, Published: 10, Backlog: 1 << 20, Age: 6 * time.Second, Degraded: true}, bound)
	if c3.WithinPublishBound || !c3.Degraded || c3.HighestAck != AckJournaled {
		t.Fatalf("unexpected c3: %+v", c3)
	}
}
