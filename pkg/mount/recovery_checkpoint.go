package mount

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"hanzo.ai/vfs"
)

// ErrStaleGeneration is returned when a daemon worker holding a superseded
// generation epoch attempts a mutating or acknowledged operation after the
// supervisor has bumped the generation.
var ErrStaleGeneration = errors.New("mount: stale daemon generation fenced")

// ErrInvalidScope is returned when tenant/volume/mount identifiers contain
// empty values, path separators, or traversal sequences.
var ErrInvalidScope = errors.New("mount: invalid recovery scope")

// RecoveryScope isolates a mount's durable recovery checkpoint and orphan
// shadow files to one (TenantID, VolumeID, MountID) tuple.
type RecoveryScope struct {
	TenantID string `json:"tenant_id"`
	VolumeID string `json:"volume_id"`
	MountID  string `json:"mount_id"`
}

// Validate rejects empty fields, path separators, NUL bytes, and traversal components.
func (s RecoveryScope) Validate() error {
	for _, field := range []struct {
		name string
		val  string
	}{
		{"tenant_id", s.TenantID},
		{"volume_id", s.VolumeID},
		{"mount_id", s.MountID},
	} {
		if field.val == "" || field.val == "." || field.val == ".." {
			return fmt.Errorf("%w: %s is empty or dot-segment", ErrInvalidScope, field.name)
		}
		if strings.ContainsAny(field.val, "/\\\x00") || strings.Contains(field.val, "..") {
			return fmt.Errorf("%w: %s contains disallowed characters", ErrInvalidScope, field.name)
		}
	}
	return nil
}

// SanitizeReplayFlags strips one-shot creation and destructive truncation flags
// (O_TRUNC, O_CREAT, O_EXCL) before replaying an open handle during crash recovery.
// Replaying O_TRUNC after a daemon crash would silently wipe already-flushed data.
func SanitizeReplayFlags(flags uint32) uint32 {
	const stripMask = uint32(syscall.O_TRUNC | syscall.O_CREAT | syscall.O_EXCL)
	return flags &^ stripMask
}

// HandleRecord is the durable checkpoint entry for one open FUSE file handle.
type HandleRecord struct {
	HandleID    uint64      `json:"handle_id"`
	InodeID     vfs.InodeID `json:"inode_id"`
	Flags       uint32      `json:"flags"`
	Unlinked    bool        `json:"unlinked"`
	ShadowFile  string      `json:"shadow_file,omitempty"`
	LastSyncSeq uint64      `json:"last_sync_seq"`
	OpenedAt    time.Time   `json:"opened_at"`
}

// RequestStatus tracks the lifecycle of a mutating FUSE request for idempotence.
type RequestStatus string

const (
	RequestInFlight  RequestStatus = "in_flight"
	RequestCommitted RequestStatus = "committed"
)

// RequestRecord records an in-flight or recently committed FUSE mutation so that
// a restarted daemon replays the cached result instead of double-applying it.
type RequestRecord struct {
	ReqID       uint64        `json:"req_id"`
	Op          string        `json:"op"`
	InodeID     vfs.InodeID   `json:"inode_id"`
	Offset      int64         `json:"offset"`
	Length      int           `json:"length"`
	ResultInode vfs.InodeID   `json:"result_inode,omitempty"`
	ResultSize  int           `json:"result_size,omitempty"`
	Status      RequestStatus `json:"status"`
	Generation  uint64        `json:"generation"`
	UpdatedAt   time.Time     `json:"updated_at"`
}

// RecoveryCheckpoint is the atomic, fsynced on-disk state for a recoverable mount.
type RecoveryCheckpoint struct {
	Version     int                   `json:"version"`
	Scope       RecoveryScope         `json:"scope"`
	Generation  uint64                `json:"generation"`
	NextHandle  uint64                `json:"next_handle"`
	Handles     []HandleRecord        `json:"handles"`
	Requests    []RequestRecord       `json:"requests"`
	AckedFsyncs map[vfs.InodeID]uint64 `json:"acked_fsyncs"`
	UpdatedAt   time.Time             `json:"updated_at"`
}

// CheckpointStore persists RecoveryCheckpoint and unlinked-open orphan shadows
// under an isolated per-tenant directory with atomic rename + fsync durability.
type CheckpointStore struct {
	dir       string
	orphanDir string
	scope     RecoveryScope
}

// OpenCheckpointStore initializes a tenant-scoped checkpoint directory under rootDir.
func OpenCheckpointStore(rootDir string, scope RecoveryScope) (*CheckpointStore, error) {
	if rootDir == "" {
		return nil, errors.New("mount: checkpoint root directory required")
	}
	if err := scope.Validate(); err != nil {
		return nil, err
	}
	base := filepath.Clean(rootDir)
	dir := filepath.Join(base, scope.TenantID, scope.VolumeID, scope.MountID)
	orphanDir := filepath.Join(dir, "orphans")
	if err := os.MkdirAll(orphanDir, 0o700); err != nil {
		return nil, fmt.Errorf("mount: create checkpoint dir: %w", err)
	}
	return &CheckpointStore{
		dir:       dir,
		orphanDir: orphanDir,
		scope:     scope,
	}, nil
}

// Dir returns the isolated checkpoint directory for this scope.
func (s *CheckpointStore) Dir() string { return s.dir }

// Scope returns the store's validated tenant/volume/mount scope.
func (s *CheckpointStore) Scope() RecoveryScope { return s.scope }

func (s *CheckpointStore) checkpointPath() string {
	return filepath.Join(s.dir, "checkpoint.json")
}

// Load reads the persisted checkpoint, or returns an empty initial checkpoint if none exists.
func (s *CheckpointStore) Load() (*RecoveryCheckpoint, error) {
	raw, err := os.ReadFile(s.checkpointPath())
	if errors.Is(err, fs.ErrNotExist) {
		return &RecoveryCheckpoint{
			Version:     1,
			Scope:       s.scope,
			Generation:  0,
			NextHandle:  1,
			AckedFsyncs: make(map[vfs.InodeID]uint64),
		}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("mount: read checkpoint: %w", err)
	}
	var cp RecoveryCheckpoint
	if err := json.Unmarshal(raw, &cp); err != nil {
		return nil, fmt.Errorf("mount: decode checkpoint: %w", err)
	}
	if cp.Scope != s.scope {
		return nil, fmt.Errorf("%w: checkpoint scope %+v does not match store scope %+v", ErrInvalidScope, cp.Scope, s.scope)
	}
	if cp.AckedFsyncs == nil {
		cp.AckedFsyncs = make(map[vfs.InodeID]uint64)
	}
	if cp.NextHandle == 0 {
		cp.NextHandle = 1
	}
	return &cp, nil
}

// Save atomically persists cp using temp-file write -> fsync -> rename -> dir fsync.
func (s *CheckpointStore) Save(cp *RecoveryCheckpoint) error {
	if cp == nil {
		return errors.New("mount: nil checkpoint")
	}
	cp.Version = 1
	cp.Scope = s.scope
	cp.UpdatedAt = time.Now().UTC()

	data, err := json.Marshal(cp)
	if err != nil {
		return fmt.Errorf("mount: encode checkpoint: %w", err)
	}
	tmp := filepath.Join(s.dir, fmt.Sprintf("checkpoint.tmp.%d", time.Now().UnixNano()))
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("mount: create checkpoint temp: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("mount: write checkpoint temp: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("mount: sync checkpoint temp: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("mount: close checkpoint temp: %w", err)
	}
	if err := os.Rename(tmp, s.checkpointPath()); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("mount: rename checkpoint: %w", err)
	}
	return syncDir(s.dir)
}

// ShadowPath returns the scoped shadow file path for an unlinked-open inode.
func (s *CheckpointStore) ShadowPath(ino vfs.InodeID) string {
	return filepath.Join(s.orphanDir, fmt.Sprintf("ino-%d.bin", uint64(ino)))
}

// WriteOrphanShadow durably writes the bytes of an unlinked-open inode so it
// survives a daemon process crash until the last open handle releases it.
func (s *CheckpointStore) WriteOrphanShadow(ino vfs.InodeID, data []byte) (string, error) {
	dst := s.ShadowPath(ino)
	tmp := fmt.Sprintf("%s.tmp.%d", dst, time.Now().UnixNano())
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return "", fmt.Errorf("mount: create orphan shadow: %w", err)
	}
	if len(data) > 0 {
		if _, err := f.Write(data); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return "", fmt.Errorf("mount: write orphan shadow: %w", err)
		}
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return "", fmt.Errorf("mount: sync orphan shadow: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return "", fmt.Errorf("mount: close orphan shadow: %w", err)
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return "", fmt.Errorf("mount: rename orphan shadow: %w", err)
	}
	if err := syncDir(s.orphanDir); err != nil {
		return "", err
	}
	return filepath.Base(dst), nil
}

// ReadOrphanShadow reads the persisted bytes of an unlinked-open inode.
func (s *CheckpointStore) ReadOrphanShadow(ino vfs.InodeID) ([]byte, error) {
	return os.ReadFile(s.ShadowPath(ino))
}

// RemoveOrphanShadow deletes an unlinked-open inode's shadow after final Release.
func (s *CheckpointStore) RemoveOrphanShadow(ino vfs.InodeID) error {
	err := os.Remove(s.ShadowPath(ino))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return syncDir(s.orphanDir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	_ = d.Close()
	return err
}
