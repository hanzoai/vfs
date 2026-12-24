package mount

import (
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"hanzo.ai/vfs"
)

const (
	// DefaultMaxWrite is the 1 MiB FUSE max_write negotiated with the Linux kernel
	// via FUSE_MAX_PAGES (256 x 4 KiB pages) so writeback flushes coalesce into
	// large sequential daemon writes instead of 128 KiB fragments.
	DefaultMaxWrite uint32 = 1 << 20

	// MinMaxWrite is the smallest valid FUSE max_write (one 4 KiB page).
	MinMaxWrite uint32 = 4 << 10

	// MaxAllowedWrite is the Linux kernel FUSE_MAX_MAX_PAGES ceiling (1 MiB).
	MaxAllowedWrite uint32 = 1 << 20

	// DefaultDirtyWindow bounds the unpublished journal backlog accepted from
	// kernel writeback before daemon-side backpressure engages under S3 failure.
	DefaultDirtyWindow int64 = 32 << 20

	// DefaultDirtyAgeLimit bounds how old the oldest unpublished journal entry
	// may become while S3 publication is degraded before new writes are throttled.
	DefaultDirtyAgeLimit = 10 * time.Second

	// DefaultBackpressureTimeout is the maximum time a daemon WRITE waits for
	// publication to drain when DirtyWindow is saturated under S3 failure.
	DefaultBackpressureTimeout = 250 * time.Millisecond

	// DefaultPublishBound is the target S3 publication SLA measured from journal
	// entry (fsync / syncfs), never from buffered write(2) acknowledgement.
	DefaultPublishBound = 5 * time.Second
)

// AckLevel classifies the exact durability boundary of an acknowledged write
// under Linux FUSE writeback caching (HIP-1342).
type AckLevel uint8

const (
	// AckBuffered means the kernel page cache acknowledged write(2) to the caller
	// before the FUSE daemon received FUSE_WRITE. Buffered writes are NEVER
	// durable: a daemon SIGKILL or node crash before writeback + journal sync
	// loses them, and the 5 s S3 publication bound does NOT start here.
	AckBuffered AckLevel = iota

	// AckJournaled means the kernel flushed dirty pages to the daemon and the
	// daemon sealed, appended, and fdatasync'd the change to the node-local VFS
	// journal (reached via fsync(2) or syncfs(2)). Survives daemon SIGKILL and
	// remount on the same node; the 5 s S3 publication bound starts here.
	AckJournaled

	// AckPublished means a sealed generation carrying the change was committed to
	// the object store Head (reached via the 5 s publisher, Volume.Flush, or a
	// Suspend / PrepareDetach / Stop syncfs+Flush barrier). Survives node loss.
	AckPublished
)

// String returns the canonical name of the acknowledgement level.
func (a AckLevel) String() string {
	switch a {
	case AckBuffered:
		return "buffered"
	case AckJournaled:
		return "journaled"
	case AckPublished:
		return "published"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(a))
	}
}

// SurvivesDaemonCrash reports whether writes at this acknowledgement level
// survive an immediate SIGKILL of the FUSE daemon followed by a remount on the
// same node. Buffered writes NEVER return true.
func (a AckLevel) SurvivesDaemonCrash() bool {
	return a == AckJournaled || a == AckPublished
}

// SurvivesNodeCrash reports whether writes at this acknowledgement level survive
// total loss of the node (including its local journal disk).
func (a AckLevel) SurvivesNodeCrash() bool {
	return a == AckPublished
}

// WritebackConfig configures a Linux FUSE writeback mount and its dirty-window
// admission bounds. Zero-valued fields receive defaults via WithDefaults.
type WritebackConfig struct {
	// MaxWrite is the negotiated FUSE max_write size in bytes (default 1 MiB).
	MaxWrite uint32

	// DisableWriteback disables Linux kernel FUSE_WRITEBACK_CACHE when true.
	// By default (false), kernel writeback caching is enabled.
	DisableWriteback bool

	// DirtyWindow bounds unpublished journal backlog bytes before daemon-side
	// backpressure engages. A negative value disables the daemon-side window
	// check (leaving only the Volume's JournalCapacity bound).
	DirtyWindow int64

	// DirtyAgeLimit bounds the oldest unpublished journal entry age while the
	// publisher is degraded (S3 failing). Zero uses DefaultDirtyAgeLimit; a
	// negative value disables the age gate.
	DirtyAgeLimit time.Duration

	// BackpressureTimeout bounds how long WriteFile waits for publication drain
	// when DirtyWindow is saturated before returning ENOSPC/EIO.
	BackpressureTimeout time.Duration

	// PublishBound is the target S3 publication bound measured from journal entry.
	PublishBound time.Duration

	// OnWrite, when non-nil, is invoked synchronously on every FUSE_WRITE with
	// the byte length received from the kernel.
	OnWrite func(size int)
}

// WithDefaults returns a copy of cfg with zero-valued fields populated.
func (cfg WritebackConfig) WithDefaults() WritebackConfig {
	if cfg.MaxWrite == 0 {
		cfg.MaxWrite = DefaultMaxWrite
	}
	if cfg.DirtyWindow == 0 {
		cfg.DirtyWindow = DefaultDirtyWindow
	}
	if cfg.DirtyAgeLimit == 0 {
		cfg.DirtyAgeLimit = DefaultDirtyAgeLimit
	}
	if cfg.BackpressureTimeout == 0 {
		cfg.BackpressureTimeout = DefaultBackpressureTimeout
	}
	if cfg.PublishBound == 0 {
		cfg.PublishBound = DefaultPublishBound
	}
	return cfg
}

// Validate checks that cfg satisfies FUSE protocol and contract bounds.
func (cfg WritebackConfig) Validate() error {
	if cfg.MaxWrite < MinMaxWrite || cfg.MaxWrite > MaxAllowedWrite {
		return fmt.Errorf("mount: MaxWrite %d out of range [%d, %d]", cfg.MaxWrite, MinMaxWrite, MaxAllowedWrite)
	}
	if cfg.MaxWrite%MinMaxWrite != 0 {
		return fmt.Errorf("mount: MaxWrite %d must be a multiple of 4096", cfg.MaxWrite)
	}
	if cfg.BackpressureTimeout < 0 {
		return errors.New("mount: BackpressureTimeout must be non-negative")
	}
	if cfg.PublishBound <= 0 {
		return errors.New("mount: PublishBound must be positive")
	}
	return nil
}

// WritebackStats records live, lock-free telemetry for a writeback mount.
type WritebackStats struct {
	kernelWriteOps       atomic.Uint64
	kernelWriteBytes     atomic.Uint64
	maxObservedWriteSize atomic.Uint64
	fsyncOps             atomic.Uint64
	fsyncNanos           atomic.Uint64
	syncFSOps            atomic.Uint64
	closeFlushOps        atomic.Uint64
	dirtyThrottleEvents  atomic.Uint64
	dirtyRejectEvents    atomic.Uint64
	lifecycleBarriers    atomic.Uint64
}

// WritebackSnapshot is a point-in-time copy of WritebackStats.
type WritebackSnapshot struct {
	KernelWriteOps       uint64 `json:"kernel_write_ops"`
	KernelWriteBytes     uint64 `json:"kernel_write_bytes"`
	MaxObservedWriteSize uint64 `json:"max_observed_write_size"`
	FsyncOps             uint64 `json:"fsync_ops"`
	FsyncNanos           uint64 `json:"fsync_nanos"`
	SyncFSOps            uint64 `json:"syncfs_ops"`
	CloseFlushOps        uint64 `json:"close_flush_ops"`
	DirtyThrottleEvents  uint64 `json:"dirty_throttle_events"`
	DirtyRejectEvents    uint64 `json:"dirty_reject_events"`
	LifecycleBarriers    uint64 `json:"lifecycle_barriers"`
}

func (s *WritebackStats) recordWrite(n int) {
	s.kernelWriteOps.Add(1)
	s.kernelWriteBytes.Add(uint64(n))
	u := uint64(n)
	for {
		cur := s.maxObservedWriteSize.Load()
		if u <= cur {
			return
		}
		if s.maxObservedWriteSize.CompareAndSwap(cur, u) {
			return
		}
	}
}

func (s *WritebackStats) recordFsync(d time.Duration) {
	s.fsyncOps.Add(1)
	s.fsyncNanos.Add(uint64(d.Nanoseconds()))
}

// Snapshot returns a consistent field-by-field copy of s.
func (s *WritebackStats) Snapshot() WritebackSnapshot {
	return WritebackSnapshot{
		KernelWriteOps:       s.kernelWriteOps.Load(),
		KernelWriteBytes:     s.kernelWriteBytes.Load(),
		MaxObservedWriteSize: s.maxObservedWriteSize.Load(),
		FsyncOps:             s.fsyncOps.Load(),
		FsyncNanos:           s.fsyncNanos.Load(),
		SyncFSOps:            s.syncFSOps.Load(),
		CloseFlushOps:        s.closeFlushOps.Load(),
		DirtyThrottleEvents:  s.dirtyThrottleEvents.Load(),
		DirtyRejectEvents:    s.dirtyRejectEvents.Load(),
		LifecycleBarriers:    s.lifecycleBarriers.Load(),
	}
}

// ContractStatus summarizes a Volume's durability and publication state under
// the write acknowledgement contract.
type ContractStatus struct {
	Visible            uint64        `json:"visible"`
	Durable            uint64        `json:"durable"`
	Published          uint64        `json:"published"`
	UnpublishedSeqs    uint64        `json:"unpublished_seqs"`
	BacklogBytes       int64         `json:"backlog_bytes"`
	OldestJournalAge   time.Duration `json:"oldest_journal_age"`
	Degraded           bool          `json:"degraded"`
	WithinPublishBound bool          `json:"within_publish_bound"`
	HighestAck         AckLevel      `json:"highest_ack"`
}

// EvaluateContract evaluates a Volume's journal watermarks against publishBound.
// Buffered writes still sitting in the kernel page cache are invisible to the
// daemon and therefore never advance Visible, Durable, or Published.
func EvaluateContract(st vfs.State, publishBound time.Duration) ContractStatus {
	var unpub uint64
	if st.Visible > st.Published {
		unpub = st.Visible - st.Published
	}
	highest := AckBuffered
	switch {
	case st.Published > 0 && st.Published >= st.Visible:
		highest = AckPublished
	case st.Durable > 0 && st.Durable >= st.Visible:
		highest = AckJournaled
	}
	within := !st.Degraded && (publishBound <= 0 || st.Age <= publishBound)
	return ContractStatus{
		Visible:            st.Visible,
		Durable:            st.Durable,
		Published:          st.Published,
		UnpublishedSeqs:    unpub,
		BacklogBytes:       st.Backlog,
		OldestJournalAge:   st.Age,
		Degraded:           st.Degraded,
		WithinPublishBound: within,
		HighestAck:         highest,
	}
}
