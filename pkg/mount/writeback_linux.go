//go:build fuse && linux

package mount

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"sync"
	"syscall"
	"time"

	jfuse "github.com/jacobsa/fuse"
	"github.com/jacobsa/fuse/fuseops"
	"github.com/jacobsa/fuse/fuseutil"

	"hanzo.ai/vfs"
)

// WritebackMount is a live Linux FUSE mount configured with kernel writeback
// caching, 1 MiB max_write (via FUSE_MAX_PAGES), bounded dirty-window
// backpressure, and explicit syncfs + Volume.Flush lifecycle barriers for
// suspend, detach, and clean shutdown.
type WritebackMount struct {
	vol        *vfs.Volume
	mountpoint string
	cfg        WritebackConfig
	srv        *wbServer
	mfs        *jfuse.MountedFileSystem
	joined     chan error

	stopOnce sync.Once
	stopErr  error
}

// StartWriteback mounts vol at mountpoint with Linux kernel writeback caching
// and 1 MiB max_write, returning a handle that supports explicit Suspend,
// PrepareDetach, SyncAndPublish, and Stop lifecycle barriers.
func StartWriteback(ctx context.Context, vol *vfs.Volume, mountpoint string, cfg WritebackConfig) (*WritebackMount, error) {
	if vol == nil {
		return nil, errors.New("mount: Volume required")
	}
	if mountpoint == "" {
		return nil, errors.New("mount: mountpoint required")
	}
	cfg = cfg.WithDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	srv := newWBServer(vol, cfg)
	mcfg := &jfuse.MountConfig{
		OpContext:                 context.WithoutCancel(ctx),
		FSName:                    "vfs",
		Subtype:                   "hanzovfs",
		ReadOnly:                  false,
		DisableWritebackCaching:   cfg.DisableWriteback,
		EnableNoOpenSupport:       false,
		EnableNoOpendirSupport:    false,
		DisableDefaultPermissions: false,
	}
	mfs, err := jfuse.Mount(mountpoint, fuseutil.NewFileSystemServer(srv), mcfg)
	if err != nil {
		return nil, fmt.Errorf("fuse.Mount %q: %w", mountpoint, err)
	}

	wm := &WritebackMount{
		vol:        vol,
		mountpoint: mountpoint,
		cfg:        cfg,
		srv:        srv,
		mfs:        mfs,
		joined:     make(chan error, 1),
	}
	go func() { wm.joined <- mfs.Join(context.Background()) }()
	return wm, nil
}

// MountWriteback mounts vol at mountpoint with writeback caching and 1 MiB
// max_write and serves until ctx is cancelled or the kernel unmounts it. On
// cancellation it forces a kernel syncfs followed by Volume.Flush before
// unmounting (or detaching if holders remain).
func MountWriteback(ctx context.Context, vol *vfs.Volume, mountpoint string, cfg WritebackConfig) error {
	wm, err := StartWriteback(ctx, vol, mountpoint, cfg)
	if err != nil {
		return err
	}
	select {
	case serveErr := <-wm.joined:
		return finish(vol, serveErr)
	case <-ctx.Done():
		return wm.Stop(context.Background())
	}
}

// Stats returns a point-in-time snapshot of writeback telemetry.
func (m *WritebackMount) Stats() WritebackSnapshot {
	return m.srv.stats.Snapshot()
}

// ContractStatus evaluates the underlying Volume's durability and publication
// watermarks against the configured PublishBound.
func (m *WritebackMount) ContractStatus() ContractStatus {
	return EvaluateContract(m.vol.State(), m.cfg.PublishBound)
}

// SyncAndPublish forces the Linux kernel to flush every dirty writeback page
// on this mount to the daemon (via syncfs(2), which also triggers FUSE_SYNCFS
// -> Volume.Sync), and then publishes the sealed generation to the object store
// via Volume.Flush.
func (m *WritebackMount) drainKernelWriteback(ctx context.Context) error {
	runSyncfs := func() error {
		if err := syncfs(m.mountpoint); err != nil {
			if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EIO) {
				if ferr := m.vol.Flush(ctx); ferr != nil {
					return fmt.Errorf("mount: recovery publish %q: %w", m.mountpoint, ferr)
				}
				if rerr := syncfs(m.mountpoint); rerr != nil {
					return fmt.Errorf("mount: syncfs retry %q: %w", m.mountpoint, rerr)
				}
				return nil
			}
			return fmt.Errorf("mount: syncfs %q: %w", m.mountpoint, err)
		}
		return nil
	}

	// Under Linux FUSE_WRITEBACK_CACHE, fuse_writepages_fill() copies dirty
	// pages into bounce buffers and calls end_page_writeback() before the
	// daemon finishes WriteFile. Run syncfs(2), let the /dev/fuse reader pick
	// up queued background FUSE_WRITEs, wait for in-flight WriteFile handlers,
	// and verify quiescence before publishing.
	for attempt := 0; attempt < 4; attempt++ {
		before := m.srv.stats.kernelWriteOps.Load()
		if err := runSyncfs(); err != nil {
			return err
		}
		m.srv.inFlightWrites.Wait()
		if m.srv.stats.kernelWriteOps.Load() == before {
			// Give the /dev/fuse reader one short scheduling slice on the first
			// pass in case the kernel just enqueued background FUSE_WRITEs.
			if attempt == 0 {
				time.Sleep(15 * time.Millisecond)
				m.srv.inFlightWrites.Wait()
				if m.srv.stats.kernelWriteOps.Load() != before {
					continue
				}
			}
			break
		}
	}
	return nil
}

func (m *WritebackMount) SyncAndPublish(ctx context.Context) error {
	if err := m.drainKernelWriteback(ctx); err != nil {
		return err
	}
	if err := m.vol.Flush(ctx); err != nil {
		return fmt.Errorf("mount: publish %q: %w", m.mountpoint, err)
	}
	m.srv.stats.lifecycleBarriers.Add(1)
	return nil
}

// Suspend executes the pre-suspend durability barrier: kernel syncfs followed
// by final S3 publication, ensuring no buffered writeback pages or unpublished
// journal entries remain before the sandbox is suspended.
func (m *WritebackMount) Suspend(ctx context.Context) error {
	return m.SyncAndPublish(ctx)
}

// PrepareDetach executes the pre-detach durability barrier: kernel syncfs
// followed by final S3 publication before the mount is detached or migrated.
func (m *WritebackMount) PrepareDetach(ctx context.Context) error {
	return m.SyncAndPublish(ctx)
}

// Stop runs the end-of-mount barrier (syncfs + Volume.Flush), unmounts (or
// lazy-detaches after busyGrace), waits for Serve to exit, and finishes.
func (m *WritebackMount) Stop(_ context.Context) error {
	m.stopOnce.Do(func() {
		serveErr, _ := stop(m.vol, m.mountpoint, jfuse.Unmount, detach, m.joined)
		m.srv.stats.lifecycleBarriers.Add(1)
		m.stopErr = finish(m.vol, serveErr)
	})
	return m.stopErr
}

// Wait blocks until the kernel unmounts the filesystem and Serve returns.
func (m *WritebackMount) Wait() error {
	return finish(m.vol, <-m.joined)
}

// wbServer implements fuseutil.FileSystem on Linux with writeback caching,
// 1 MiB max_write, FUSE_SYNCFS, and bounded dirty-window admission control.
type wbServer struct {
	fuseutil.NotImplementedFileSystem
	vol   *vfs.Volume
	cfg   WritebackConfig
	stats WritebackStats

	inFlightWrites sync.WaitGroup

	mu      sync.Mutex
	next    fuseops.HandleID
	handles map[fuseops.HandleID]*vfs.File
}

func newWBServer(vol *vfs.Volume, cfg WritebackConfig) *wbServer {
	return &wbServer{
		vol:     vol,
		cfg:     cfg,
		next:    1,
		handles: map[fuseops.HandleID]*vfs.File{},
	}
}

func wbAttrs(in vfs.Inode) fuseops.InodeAttributes {
	uid, gid := uint32(os.Getuid()), uint32(os.Getgid())
	if in.Owned {
		uid, gid = in.UID, in.GID
	}
	return fuseops.InodeAttributes{
		Size: in.Size, Nlink: in.Nlink, Mode: os.FileMode(in.Mode),
		Atime: in.Atime, Mtime: in.Mtime, Ctime: in.Ctime, Crtime: in.Ctime,
		Uid: uid, Gid: gid,
	}
}

func wbCreator(c fuseops.OpContext) vfs.Option {
	return vfs.Owner(c.Uid, uint32(os.Getgid()))
}

func wbEntry(in vfs.Inode) fuseops.ChildInodeEntry {
	exp := time.Now().Add(time.Second)
	return fuseops.ChildInodeEntry{
		Child:                fuseops.InodeID(in.ID),
		Attributes:           wbAttrs(in),
		AttributesExpiration: exp,
		EntryExpiration:      exp,
	}
}

func (s *wbServer) LookUpInode(ctx context.Context, op *fuseops.LookUpInodeOp) error {
	ctx, done := patient(ctx)
	defer done()
	in, err := s.vol.Lookup(ctx, vfs.InodeID(op.Parent), op.Name)
	if err != nil {
		return errno(err)
	}
	op.Entry = wbEntry(in)
	return nil
}

func (s *wbServer) GetInodeAttributes(ctx context.Context, op *fuseops.GetInodeAttributesOp) error {
	ctx, done := patient(ctx)
	defer done()
	in, err := s.vol.Stat(ctx, vfs.InodeID(op.Inode))
	if err != nil {
		return errno(err)
	}
	op.Attributes = wbAttrs(in)
	op.AttributesExpiration = time.Now().Add(time.Second)
	return nil
}

// SetInodeAttributes updates mode, owner, timestamps, and size. Handling mtime
// and size updates cleanly is mandatory under Linux FUSE_WRITEBACK_CACHE, since
// the kernel flushes cached mtime/size on close(2) via fuse_flush_times.
func (s *wbServer) SetInodeAttributes(ctx context.Context, op *fuseops.SetInodeAttributesOp) error {
	ctx = context.WithoutCancel(ctx)
	c := vfs.Change{Size: op.Size, Atime: op.Atime, Mtime: op.Mtime}
	if op.Mode != nil {
		m := fs.FileMode(*op.Mode)
		c.Mode = &m
	}
	if op.Uid != nil || op.Gid != nil {
		cur, err := s.vol.Stat(ctx, vfs.InodeID(op.Inode))
		if err != nil {
			return errno(err)
		}
		uid, gid := cur.UID, cur.GID
		if !cur.Owned {
			uid, gid = uint32(os.Getuid()), uint32(os.Getgid())
		}
		if op.Uid != nil {
			uid = *op.Uid
		}
		if op.Gid != nil {
			gid = *op.Gid
		}
		c.UID, c.GID = &uid, &gid
	}
	in, err := s.vol.SetAttr(ctx, vfs.InodeID(op.Inode), c)
	if err != nil {
		return errno(err)
	}
	op.Attributes = wbAttrs(in)
	op.AttributesExpiration = time.Now().Add(time.Second)
	return nil
}

func (s *wbServer) MkDir(ctx context.Context, op *fuseops.MkDirOp) error {
	ctx = context.WithoutCancel(ctx)
	in, err := s.vol.Mkdir(ctx, vfs.InodeID(op.Parent), op.Name, op.Mode, wbCreator(op.OpContext))
	if err != nil {
		return errno(err)
	}
	op.Entry = wbEntry(in)
	return nil
}

func (s *wbServer) MkNode(ctx context.Context, op *fuseops.MkNodeOp) error {
	ctx = context.WithoutCancel(ctx)
	in, err := s.vol.Mknod(ctx, vfs.InodeID(op.Parent), op.Name, op.Mode, wbCreator(op.OpContext))
	if err != nil {
		return errno(err)
	}
	op.Entry = wbEntry(in)
	return nil
}

func (s *wbServer) CreateFile(ctx context.Context, op *fuseops.CreateFileOp) error {
	ctx = context.WithoutCancel(ctx)
	in, err := s.vol.Create(ctx, vfs.InodeID(op.Parent), op.Name, op.Mode, wbCreator(op.OpContext))
	if err != nil {
		return errno(err)
	}
	f, err := s.vol.Open(ctx, in.ID)
	if err != nil {
		return errno(err)
	}
	op.Entry = wbEntry(in)
	op.Handle = s.add(f)
	return nil
}

func (s *wbServer) Rename(ctx context.Context, op *fuseops.RenameOp) error {
	ctx = context.WithoutCancel(ctx)
	return errno(s.vol.Rename(ctx, vfs.InodeID(op.OldParent), op.OldName, vfs.InodeID(op.NewParent), op.NewName, 0))
}

func (s *wbServer) CreateLink(ctx context.Context, op *fuseops.CreateLinkOp) error {
	ctx = context.WithoutCancel(ctx)
	in, err := s.vol.Link(ctx, vfs.InodeID(op.Target), vfs.InodeID(op.Parent), op.Name)
	if err != nil {
		return errno(err)
	}
	op.Entry = wbEntry(in)
	return nil
}

func (s *wbServer) CreateSymlink(ctx context.Context, op *fuseops.CreateSymlinkOp) error {
	ctx = context.WithoutCancel(ctx)
	in, err := s.vol.Symlink(ctx, vfs.InodeID(op.Parent), op.Name, op.Target, wbCreator(op.OpContext))
	if err != nil {
		return errno(err)
	}
	op.Entry = wbEntry(in)
	return nil
}

func (s *wbServer) ReadSymlink(ctx context.Context, op *fuseops.ReadSymlinkOp) error {
	ctx = context.WithoutCancel(ctx)
	target, err := s.vol.Readlink(ctx, vfs.InodeID(op.Inode))
	op.Target = target
	return errno(err)
}

func (s *wbServer) Unlink(ctx context.Context, op *fuseops.UnlinkOp) error {
	ctx = context.WithoutCancel(ctx)
	return errno(s.vol.Remove(ctx, vfs.InodeID(op.Parent), op.Name))
}

func (s *wbServer) RmDir(ctx context.Context, op *fuseops.RmDirOp) error {
	ctx = context.WithoutCancel(ctx)
	return errno(s.vol.Remove(ctx, vfs.InodeID(op.Parent), op.Name))
}

func (s *wbServer) OpenDir(_ context.Context, op *fuseops.OpenDirOp) error {
	op.Handle = s.add(nil)
	return nil
}

func (s *wbServer) ReadDir(ctx context.Context, op *fuseops.ReadDirOp) error {
	ctx, done := patient(ctx)
	defer done()
	ents, err := s.vol.ReadDir(ctx, vfs.InodeID(op.Inode))
	if err != nil {
		return errno(err)
	}
	for i, e := range ents {
		if i < int(op.Offset) {
			continue
		}
		typ := fuseutil.DT_File
		switch {
		case e.Mode.IsDir():
			typ = fuseutil.DT_Directory
		case e.Mode&fs.ModeSymlink != 0:
			typ = fuseutil.DT_Link
		case e.Mode&fs.ModeNamedPipe != 0:
			typ = fuseutil.DT_FIFO
		case e.Mode&fs.ModeSocket != 0:
			typ = fuseutil.DT_Socket
		}
		n := fuseutil.WriteDirent(op.Dst[op.BytesRead:], fuseutil.Dirent{
			Offset: fuseops.DirOffset(i + 1),
			Inode:  fuseops.InodeID(e.ID),
			Name:   e.Name,
			Type:   typ,
		})
		if n == 0 {
			break
		}
		op.BytesRead += n
	}
	return nil
}

func (s *wbServer) ReleaseDirHandle(_ context.Context, op *fuseops.ReleaseDirHandleOp) error {
	s.drop(op.Handle)
	return nil
}

func (s *wbServer) OpenFile(ctx context.Context, op *fuseops.OpenFileOp) error {
	ctx = context.WithoutCancel(ctx)
	f, err := s.vol.Open(ctx, vfs.InodeID(op.Inode))
	if err != nil {
		return errno(err)
	}
	op.Handle = s.add(f)
	op.KeepPageCache = !s.cfg.DisableWriteback
	return nil
}

func (s *wbServer) ReadFile(ctx context.Context, op *fuseops.ReadFileOp) error {
	ctx = context.WithoutCancel(ctx)
	f := s.file(op.Handle)
	if f == nil {
		return syscall.EBADF
	}
	n, err := f.ReadAt(ctx, op.Dst, op.Offset)
	op.BytesRead = n
	if err != nil && !errors.Is(err, io.EOF) {
		return errno(err)
	}
	return nil
}

// enforceDirtyWindow bounds unpublished dirty exposure when S3 publication is
// stalled or degraded so kernel writeback cannot accumulate unboundedly.
func (s *wbServer) enforceDirtyWindow(incoming int64) error {
	if s.cfg.DirtyWindow <= 0 && s.cfg.DirtyAgeLimit <= 0 {
		return nil
	}
	over := func(st vfs.State) bool {
		if st.Err != nil {
			return true
		}
		if s.cfg.DirtyWindow > 0 && st.Backlog+incoming > s.cfg.DirtyWindow {
			return true
		}
		if s.cfg.DirtyAgeLimit > 0 && st.Degraded && st.Age >= s.cfg.DirtyAgeLimit {
			return true
		}
		return false
	}

	st := s.vol.State()
	if !over(st) {
		return nil
	}
	if st.Err != nil {
		s.stats.dirtyRejectEvents.Add(1)
		return syscall.EIO
	}

	s.stats.dirtyThrottleEvents.Add(1)
	deadline := time.Now().Add(s.cfg.BackpressureTimeout)
	for time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
		st = s.vol.State()
		if !over(st) {
			return nil
		}
		if st.Err != nil {
			s.stats.dirtyRejectEvents.Add(1)
			return syscall.EIO
		}
	}
	s.stats.dirtyRejectEvents.Add(1)
	return syscall.ENOSPC
}

func (s *wbServer) WriteFile(ctx context.Context, op *fuseops.WriteFileOp) error {
	s.inFlightWrites.Add(1)
	defer s.inFlightWrites.Done()
	ctx = context.WithoutCancel(ctx)
	f := s.file(op.Handle)
	if f == nil {
		return syscall.EBADF
	}
	if err := s.enforceDirtyWindow(int64(len(op.Data))); err != nil {
		return err
	}
	s.stats.recordWrite(len(op.Data))
	if s.cfg.OnWrite != nil {
		s.cfg.OnWrite(len(op.Data))
	}
	_, err := f.WriteAt(ctx, op.Data, op.Offset)
	return errno(err)
}

// SyncFile makes the inode's journal entries durable on the node's local disk
// without making any synchronous S3 request.
func (s *wbServer) SyncFile(ctx context.Context, op *fuseops.SyncFileOp) error {
	start := time.Now()
	err := s.vol.SyncInode(context.WithoutCancel(ctx), vfs.InodeID(op.Inode))
	s.stats.recordFsync(time.Since(start))
	return errno(err)
}

// SyncFS handles Linux FUSE_SYNCFS (invoked by syncfs(2) after the kernel has
// flushed every dirty writeback page on this mount to WriteFile). Syncing the
// journal here makes syncfs(2) an atomic node-durability barrier for the entire
// mount.
func (s *wbServer) SyncFS(ctx context.Context, _ *fuseops.SyncFSOp) error {
	s.stats.syncFSOps.Add(1)
	return errno(s.vol.Sync(context.WithoutCancel(ctx)))
}

// FlushFile is invoked on close(2) after the kernel flushes writeback pages.
// It makes zero synchronous S3 requests: close(2) is not fsync(2) or Flush.
func (s *wbServer) FlushFile(_ context.Context, _ *fuseops.FlushFileOp) error {
	s.stats.closeFlushOps.Add(1)
	return nil
}

func (s *wbServer) ReleaseFileHandle(_ context.Context, op *fuseops.ReleaseFileHandleOp) error {
	if f := s.file(op.Handle); f != nil {
		_ = f.Close()
	}
	s.drop(op.Handle)
	return nil
}

func (s *wbServer) Fallocate(ctx context.Context, op *fuseops.FallocateOp) error {
	ctx = context.WithoutCancel(ctx)
	f := s.file(op.Handle)
	if f == nil {
		return syscall.EBADF
	}
	const (
		fallocKeepSize  = 0x01
		fallocPunchHole = 0x02
		fallocZeroRange = 0x10
	)
	keep := op.Mode&fallocKeepSize != 0
	punch := op.Mode&fallocPunchHole != 0
	zero := op.Mode&fallocZeroRange != 0
	if op.Mode&^uint32(fallocKeepSize|fallocPunchHole|fallocZeroRange) != 0 || punch && zero || punch && !keep {
		return syscall.EOPNOTSUPP
	}
	if op.Offset+op.Length < op.Offset || op.Offset+op.Length > vfs.MaxSize {
		return syscall.EFBIG
	}
	if punch || zero {
		if err := f.Punch(ctx, op.Offset, op.Length); err != nil {
			return errno(err)
		}
	}
	if end := op.Offset + op.Length; !keep && !punch {
		in, err := f.Stat(ctx)
		if err != nil {
			return errno(err)
		}
		if end > in.Size {
			return errno(f.Truncate(ctx, end))
		}
	}
	return nil
}

func (s *wbServer) StatFS(_ context.Context, op *fuseops.StatFSOp) error {
	u := statfs(s.vol.Usage())
	op.BlockSize, op.IoSize = blockSize, blockSize
	op.Blocks, op.BlocksFree, op.BlocksAvailable = u.blocks, u.free, u.free
	op.Inodes, op.InodesFree = u.files, u.ffree
	return nil
}

func (s *wbServer) add(f *vfs.File) fuseops.HandleID {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := s.next
	s.next++
	s.handles[id] = f
	return id
}

func (s *wbServer) file(id fuseops.HandleID) *vfs.File {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.handles[id]
}

func (s *wbServer) drop(id fuseops.HandleID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.handles, id)
}
