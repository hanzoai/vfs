package mount

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"sync"
	"sync/atomic"
	"time"

	"hanzo.ai/vfs"
)

const maxIdempotenceEntries = 4096

// RestoredHandle represents an active handle recovered after a daemon restart.
// Linked files are backed by a live *vfs.File (reopened with SanitizeReplayFlags
// so O_TRUNC is never replayed). Unlinked-open files are backed by an OrphanHandle
// whose bytes are durably shadowed until the last handle closes.
type RestoredHandle struct {
	Record HandleRecord
	File   *vfs.File
	Orphan *OrphanHandle
}

// OrphanHandle serves POSIX read/write/stat semantics for a file that was
// unlinked while open and survived a FUSE daemon crash via its durable shadow.
type OrphanHandle struct {
	ino   vfs.InodeID
	store *CheckpointStore

	mu   sync.RWMutex
	data []byte
}

// Inode returns the unlinked inode ID.
func (o *OrphanHandle) Inode() vfs.InodeID { return o.ino }

// Size returns the current byte length of the unlinked-open handle.
func (o *OrphanHandle) Size() uint64 {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return uint64(len(o.data))
}

// ReadAt reads len(p) bytes starting at off from the orphan handle.
func (o *OrphanHandle) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fs.ErrInvalid
	}
	o.mu.RLock()
	defer o.mu.RUnlock()
	if off >= int64(len(o.data)) {
		return 0, io.EOF
	}
	n := copy(p, o.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// WriteAt writes p at off and durably persists the updated shadow.
func (o *OrphanHandle) WriteAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fs.ErrInvalid
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	end := int(off) + len(p)
	if end > len(o.data) {
		grown := make([]byte, end)
		copy(grown, o.data)
		o.data = grown
	}
	copy(o.data[off:], p)
	if o.store != nil {
		if _, err := o.store.WriteOrphanShadow(o.ino, o.data); err != nil {
			return 0, err
		}
	}
	return len(p), nil
}

// RecoveryStats summarizes recovery work performed on daemon restart.
type RecoveryStats struct {
	Generation         uint64
	RestoredLinked     int
	RestoredUnlinked   int
	MissingInodes      int
	ReplayedRequests   int
	AckedFsyncInodes   int
	RestoreDuration    time.Duration
}

// RecoveryController coordinates Ananke-style transparent FUSE daemon recovery:
//   - monotonic generation fencing (stale daemon workers get ErrStaleGeneration)
//   - durable open-handle tracking (linked + unlinked-open orphan shadows)
//   - safe handle replay (SanitizeReplayFlags strips O_TRUNC|O_CREAT|O_EXCL)
//   - bounded in-flight request idempotence cache
//   - locally acknowledged fsync tracking
type RecoveryController struct {
	store *CheckpointStore

	gen atomic.Uint64

	mu         sync.Mutex
	nextHandle uint64
	handles    map[uint64]HandleRecord
	byInode    map[vfs.InodeID]map[uint64]struct{}
	orphans    map[vfs.InodeID]*OrphanHandle
	requests   map[uint64]RequestRecord
	reqOrder   []uint64
	ackedFsync map[vfs.InodeID]uint64
	syncDisk   bool
}

// RecoveryOption configures optional RecoveryController behavior.
type RecoveryOption func(*RecoveryController)

// WithSyncCheckpoint controls whether every state transition fsyncs the checkpoint
// immediately (default true for crash safety; benchmarks can measure both).
func WithSyncCheckpoint(enabled bool) RecoveryOption {
	return func(rc *RecoveryController) { rc.syncDisk = enabled }
}

// NewRecoveryController loads or initializes a RecoveryController backed by store.
func NewRecoveryController(store *CheckpointStore, opts ...RecoveryOption) (*RecoveryController, error) {
	if store == nil {
		return nil, errors.New("mount: checkpoint store required")
	}
	cp, err := store.Load()
	if err != nil {
		return nil, err
	}
	rc := &RecoveryController{
		store:      store,
		nextHandle: cp.NextHandle,
		handles:    make(map[uint64]HandleRecord, len(cp.Handles)),
		byInode:    make(map[vfs.InodeID]map[uint64]struct{}),
		orphans:    make(map[vfs.InodeID]*OrphanHandle),
		requests:   make(map[uint64]RequestRecord, len(cp.Requests)),
		reqOrder:   make([]uint64, 0, len(cp.Requests)),
		ackedFsync: make(map[vfs.InodeID]uint64, len(cp.AckedFsyncs)),
		syncDisk:   true,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(rc)
		}
	}
	rc.gen.Store(cp.Generation)
	for _, h := range cp.Handles {
		rc.handles[h.HandleID] = h
		rc.indexHandleLocked(h.InodeID, h.HandleID)
	}
	for _, r := range cp.Requests {
		rc.requests[r.ReqID] = r
		rc.reqOrder = append(rc.reqOrder, r.ReqID)
	}
	for ino, cnt := range cp.AckedFsyncs {
		rc.ackedFsync[ino] = cnt
	}
	return rc, nil
}

// Generation returns the active daemon generation epoch.
func (rc *RecoveryController) Generation() uint64 { return rc.gen.Load() }

// AdvanceGeneration monotonically increments and persists the daemon generation,
// immediately fencing any stale worker still holding an older generation.
func (rc *RecoveryController) AdvanceGeneration() (uint64, error) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	next := rc.gen.Load() + 1
	rc.gen.Store(next)
	if err := rc.persistLocked(); err != nil {
		return 0, err
	}
	return next, nil
}

// CheckGeneration verifies that workerGen matches the active generation.
// Stale workers receive ErrStaleGeneration (mapped to syscall.ESTALE).
func (rc *RecoveryController) CheckGeneration(workerGen uint64) error {
	if workerGen == 0 || workerGen != rc.gen.Load() {
		return fmt.Errorf("%w: worker=%d active=%d", ErrStaleGeneration, workerGen, rc.gen.Load())
	}
	return nil
}

// TrackOpen registers a newly opened FUSE file handle and persists it.
// Flags are sanitized on record so replay never executes O_TRUNC/O_CREAT/O_EXCL.
func (rc *RecoveryController) TrackOpen(workerGen uint64, ino vfs.InodeID, flags uint32) (uint64, error) {
	if err := rc.CheckGeneration(workerGen); err != nil {
		return 0, err
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if err := rc.CheckGeneration(workerGen); err != nil {
		return 0, err
	}
	id := rc.nextHandle
	rc.nextHandle++
	rec := HandleRecord{
		HandleID: id,
		InodeID:  ino,
		Flags:    SanitizeReplayFlags(flags),
		OpenedAt: time.Now().UTC(),
	}
	rc.handles[id] = rec
	rc.indexHandleLocked(ino, id)
	if err := rc.persistLocked(); err != nil {
		return 0, err
	}
	return id, nil
}

// TrackRelease removes a closed handle. If it was the last open handle to an
// unlinked-open inode, its durable orphan shadow is removed.
func (rc *RecoveryController) TrackRelease(workerGen uint64, handleID uint64) error {
	if err := rc.CheckGeneration(workerGen); err != nil {
		return err
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rec, ok := rc.handles[handleID]
	if !ok {
		return nil
	}
	delete(rc.handles, handleID)
	if set := rc.byInode[rec.InodeID]; set != nil {
		delete(set, handleID)
		if len(set) == 0 {
			delete(rc.byInode, rec.InodeID)
			if rec.Unlinked {
				delete(rc.orphans, rec.InodeID)
				_ = rc.store.RemoveOrphanShadow(rec.InodeID)
			}
		}
	}
	return rc.persistLocked()
}

// TrackUnlink marks any currently open handles for ino as unlinked-open and
// persists a durable orphan shadow of snapshotBytes so they survive a crash.
func (rc *RecoveryController) TrackUnlink(workerGen uint64, ino vfs.InodeID, snapshotBytes []byte) error {
	if err := rc.CheckGeneration(workerGen); err != nil {
		return err
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	set := rc.byInode[ino]
	if len(set) == 0 {
		return nil
	}
	shadowName, err := rc.store.WriteOrphanShadow(ino, snapshotBytes)
	if err != nil {
		return err
	}
	buf := make([]byte, len(snapshotBytes))
	copy(buf, snapshotBytes)
	rc.orphans[ino] = &OrphanHandle{ino: ino, store: rc.store, data: buf}
	for hid := range set {
		rec := rc.handles[hid]
		rec.Unlinked = true
		rec.ShadowFile = shadowName
		rc.handles[hid] = rec
	}
	return rc.persistLocked()
}

// Orphan returns the active OrphanHandle for ino if it is currently unlinked-open.
func (rc *RecoveryController) Orphan(ino vfs.InodeID) *OrphanHandle {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.orphans[ino]
}

// TrackFsync records a locally acknowledged fsync for ino after vol.SyncInode succeeds.
func (rc *RecoveryController) TrackFsync(workerGen uint64, ino vfs.InodeID) error {
	if err := rc.CheckGeneration(workerGen); err != nil {
		return err
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.ackedFsync[ino]++
	if set := rc.byInode[ino]; set != nil {
		seq := rc.ackedFsync[ino]
		for hid := range set {
			rec := rc.handles[hid]
			rec.LastSyncSeq = seq
			rc.handles[hid] = rec
		}
	}
	return rc.persistLocked()
}

// AckedFsyncs returns a copy of the acknowledged fsync counts per inode.
func (rc *RecoveryController) AckedFsyncs() map[vfs.InodeID]uint64 {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	out := make(map[vfs.InodeID]uint64, len(rc.ackedFsync))
	for k, v := range rc.ackedFsync {
		out[k] = v
	}
	return out
}

// BeginRequest checks the idempotence log for reqID. If reqID was already
// committed prior to a crash, it returns (existing, true, nil) so the caller
// returns the cached reply without double-applying the mutation.
func (rc *RecoveryController) BeginRequest(workerGen, reqID uint64, op string, ino vfs.InodeID, off int64, length int) (RequestRecord, bool, error) {
	if err := rc.CheckGeneration(workerGen); err != nil {
		return RequestRecord{}, false, err
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if prev, ok := rc.requests[reqID]; ok && prev.Status == RequestCommitted {
		return prev, true, nil
	}
	rec := RequestRecord{
		ReqID:      reqID,
		Op:         op,
		InodeID:    ino,
		Offset:     off,
		Length:     length,
		Status:     RequestInFlight,
		Generation: workerGen,
		UpdatedAt:  time.Now().UTC(),
	}
	rc.putRequestLocked(rec)
	if err := rc.persistLocked(); err != nil {
		return RequestRecord{}, false, err
	}
	return rec, false, nil
}

// CompleteRequest marks reqID as committed with its result metadata.
func (rc *RecoveryController) CompleteRequest(workerGen, reqID uint64, resInode vfs.InodeID, resSize int) error {
	if err := rc.CheckGeneration(workerGen); err != nil {
		return err
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rec, ok := rc.requests[reqID]
	if !ok {
		rec = RequestRecord{ReqID: reqID, Generation: workerGen}
	}
	rec.ResultInode = resInode
	rec.ResultSize = resSize
	rec.Status = RequestCommitted
	rec.Generation = workerGen
	rec.UpdatedAt = time.Now().UTC()
	rc.putRequestLocked(rec)
	return rc.persistLocked()
}

// RestoreHandles replays all checkpointed open handles onto a recovered *vfs.Volume.
// Linked handles are reopened with SanitizeReplayFlags (never O_TRUNC). Unlinked-open
// handles are restored from their durable orphan shadows without mutating the namespace.
func (rc *RecoveryController) RestoreHandles(ctx context.Context, vol *vfs.Volume) (map[uint64]*RestoredHandle, RecoveryStats, error) {
	start := time.Now()
	if vol == nil {
		return nil, RecoveryStats{}, errors.New("mount: Volume required for handle restore")
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()

	restored := make(map[uint64]*RestoredHandle, len(rc.handles))
	stats := RecoveryStats{
		Generation:       rc.gen.Load(),
		ReplayedRequests: len(rc.requests),
		AckedFsyncInodes: len(rc.ackedFsync),
	}

	for hid, rec := range rc.handles {
		rec.Flags = SanitizeReplayFlags(rec.Flags)
		rc.handles[hid] = rec

		if rec.Unlinked {
			orph := rc.orphans[rec.InodeID]
			if orph == nil {
				data, err := rc.store.ReadOrphanShadow(rec.InodeID)
				if err != nil {
					stats.MissingInodes++
					continue
				}
				orph = &OrphanHandle{ino: rec.InodeID, store: rc.store, data: data}
				rc.orphans[rec.InodeID] = orph
			}
			restored[hid] = &RestoredHandle{Record: rec, Orphan: orph}
			stats.RestoredUnlinked++
			continue
		}

		// Linked handle: reopen directly by inode ID WITHOUT O_TRUNC/O_CREAT/O_EXCL.
		f, err := vol.Open(ctx, rec.InodeID)
		if errors.Is(err, fs.ErrNotExist) {
			stats.MissingInodes++
			continue
		}
		if err != nil {
			return nil, stats, fmt.Errorf("mount: restore handle %d (inode %d): %w", hid, rec.InodeID, err)
		}
		restored[hid] = &RestoredHandle{Record: rec, File: f}
		stats.RestoredLinked++
	}
	stats.RestoreDuration = time.Since(start)
	return restored, stats, nil
}

// ActiveHandleCount returns the number of currently tracked open handles.
func (rc *RecoveryController) ActiveHandleCount() int {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return len(rc.handles)
}

func (rc *RecoveryController) indexHandleLocked(ino vfs.InodeID, hid uint64) {
	set := rc.byInode[ino]
	if set == nil {
		set = make(map[uint64]struct{})
		rc.byInode[ino] = set
	}
	set[hid] = struct{}{}
}

func (rc *RecoveryController) putRequestLocked(rec RequestRecord) {
	if _, exists := rc.requests[rec.ReqID]; !exists {
		rc.reqOrder = append(rc.reqOrder, rec.ReqID)
	}
	rc.requests[rec.ReqID] = rec
	for len(rc.reqOrder) > maxIdempotenceEntries {
		oldest := rc.reqOrder[0]
		rc.reqOrder = rc.reqOrder[1:]
		delete(rc.requests, oldest)
	}
}

func (rc *RecoveryController) persistLocked() error {
	if !rc.syncDisk {
		return nil
	}
	handles := make([]HandleRecord, 0, len(rc.handles))
	for _, h := range rc.handles {
		handles = append(handles, h)
	}
	reqs := make([]RequestRecord, 0, len(rc.reqOrder))
	for _, id := range rc.reqOrder {
		if r, ok := rc.requests[id]; ok {
			reqs = append(reqs, r)
		}
	}
	cp := &RecoveryCheckpoint{
		Version:     1,
		Scope:       rc.store.Scope(),
		Generation:  rc.gen.Load(),
		NextHandle:  rc.nextHandle,
		Handles:     handles,
		Requests:    reqs,
		AckedFsyncs: rc.ackedFsync,
	}
	return rc.store.Save(cp)
}
