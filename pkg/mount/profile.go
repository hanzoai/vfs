package mount

import (
	"fmt"
	"strings"
	"time"
)

// Profile tunes kernel/guest FUSE caching and Volume cache sizing for a
// workload class.
type Profile string

const (
	// ProfileDefault keeps balanced defaults (standard page cache, 1s TTLs,
	// parallel directory ops, 256 MiB Volume cache slab).
	ProfileDefault Profile = "default"

	// ProfileDirect is tuned for databases (sql, kv, datastore): forces
	// FOPEN_DIRECT_IO so database engines never double-buffer in both guest/host
	// page caches, disables kernel writeback caching, and sets zero entry/attr
	// cache TTLs.
	ProfileDirect Profile = "direct"

	// ProfileWriteback is tuned for git, builds, and compiles: enables kernel
	// FUSE writeback caching (FUSE_WRITEBACK_CACHE) and parallel directory
	// operations (FUSE_PARALLEL_DIROPS) with longer metadata TTLs and larger
	// Volume cache slabs.
	ProfileWriteback Profile = "writeback"
)

// ProfileSettings holds the resolved FUSE and Volume cache parameters for a
// workload Profile.
type ProfileSettings struct {
	Profile             Profile
	DirectIO            bool
	WritebackCache      bool
	ParallelDirops      bool
	KeepCache           bool
	AsyncRead           bool
	EntryTTL            time.Duration
	AttrTTL             time.Duration
	CacheBytes          int64
	DirtyBytes          int64
	MaxBackground       uint16
	CongestionThreshold uint16
}

// Options configures MountWithOptions and ServeWithOptions.
type Options struct {
	Profile Profile
	// OnReady, when non-nil, is invoked once the FUSE mount or Unix socket
	// listener is bound and accepting requests.
	OnReady func()
}

// ParseProfile parses a workload profile name ("", "default", "direct",
// "writeback"), returning an error for unknown names.
func ParseProfile(s string) (Profile, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", string(ProfileDefault):
		return ProfileDefault, nil
	case string(ProfileDirect):
		return ProfileDirect, nil
	case string(ProfileWriteback):
		return ProfileWriteback, nil
	default:
		return "", fmt.Errorf("mount: unknown profile %q (want default, direct, or writeback)", s)
	}
}

// Settings returns the resolved caching and concurrency parameters for p.
// An empty Profile resolves to ProfileDefault.
func (p Profile) Settings() ProfileSettings {
	switch p {
	case ProfileDirect:
		return ProfileSettings{
			Profile:             ProfileDirect,
			DirectIO:            true,
			WritebackCache:      false,
			ParallelDirops:      false,
			KeepCache:           false,
			AsyncRead:           true,
			EntryTTL:            0,
			AttrTTL:             0,
			CacheBytes:          128 << 20,
			DirtyBytes:          256 << 20,
			MaxBackground:       32,
			CongestionThreshold: 24,
		}
	case ProfileWriteback:
		return ProfileSettings{
			Profile:             ProfileWriteback,
			DirectIO:            false,
			WritebackCache:      true,
			ParallelDirops:      true,
			KeepCache:           true,
			AsyncRead:           true,
			EntryTTL:            5 * time.Second,
			AttrTTL:             5 * time.Second,
			CacheBytes:          512 << 20,
			DirtyBytes:          2 << 30,
			MaxBackground:       128,
			CongestionThreshold: 96,
		}
	default:
		return ProfileSettings{
			Profile:             ProfileDefault,
			DirectIO:            false,
			WritebackCache:      false,
			ParallelDirops:      true,
			KeepCache:           false,
			AsyncRead:           true,
			EntryTTL:            time.Second,
			AttrTTL:             time.Second,
			CacheBytes:          256 << 20,
			DirtyBytes:          1 << 30,
			MaxBackground:       64,
			CongestionThreshold: 48,
		}
	}
}

func (o Options) resolve() (ProfileSettings, error) {
	p, err := ParseProfile(string(o.Profile))
	if err != nil {
		return ProfileSettings{}, err
	}
	return p.Settings(), nil
}
