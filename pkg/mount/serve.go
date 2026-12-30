//go:build linux || darwin

package mount

// Serve answers FUSE requests that arrive on a Unix socket instead of /dev/fuse: the
// client is a VM's virtio-fs device (hanzoai/vm, `--mount vfs+unix:<socket>:<guest path>`),
// which hands the guest kernel's requests over as they came off its queue. No kernel
// mount, no FUSE library and no virtiofsd are involved: this file is the protocol.
//
// Framing (SOCK_STREAM): a frame is one FUSE message exactly as the kernel ABI lays it out
// (include/uapi/linux/fuse.h), in the host's byte order. A request is fuse_in_header and
// its arguments; a reply is fuse_out_header and its body. The first four bytes of either
// header are the length of the whole message, so they are the frame's length too. The
// client writes requests and the server writes replies, matched by `unique`, in any
// order. FORGET, BATCH_FORGET and INTERRUPT are not answered.
//
// FUSE node ids are Volume inode numbers (the root is 1 in both), so there is no table of
// nodes and FORGET has nothing to do. What the server does not implement is answered
// ENOSYS, which the kernel remembers and answers itself from then on: extended
// attributes (EOPNOTSUPP to the caller), lseek (SEEK_DATA/SEEK_HOLE fall back), locks
// (the guest kernel's own, per mount), ioctl, poll, copy_file_range (copied through
// read and write), tmpfile and readdirplus (never negotiated: readdir and lookup).
// SYNCFS (the guest's sync(2) and syncfs(2)) publishes the Volume to its store; FSYNC
// makes a file durable in this node's journal, as on the kernel mount.

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"sync"
	"syscall"
	"time"

	"hanzo.ai/vfs"
)

// FUSE opcodes this server reads.
const (
	opLookup      = 1
	opForget      = 2
	opGetattr     = 3
	opSetattr     = 4
	opReadlink    = 5
	opSymlink     = 6
	opMknod       = 8
	opMkdir       = 9
	opUnlink      = 10
	opRmdir       = 11
	opRename      = 12
	opLink        = 13
	opOpen        = 14
	opRead        = 15
	opWrite       = 16
	opStatfs      = 17
	opRelease     = 18
	opFsync       = 20
	opFlush       = 25
	opInit        = 26
	opOpendir     = 27
	opReaddir     = 28
	opReleasedir  = 29
	opFsyncdir    = 30
	opCreate      = 35
	opInterrupt   = 36
	opDestroy     = 38
	opBatchForget = 42
	opFallocate   = 43
	opRename2     = 45
	opSyncfs      = 50
)

const (
	protoMajor = 7
	protoMinor = 31 // the structs below are this revision's

	inHeaderLen  = 40
	outHeaderLen = 16

	// maxWrite is the largest WRITE the server takes; the guest clamps it to what its
	// queue holds (max_pages).
	maxWrite = 1 << 20
	maxPages = maxWrite / 4096
	maxFrame = maxWrite + 4096 // a WRITE's header and arguments, with room to spare

	// The INIT flags the server asks for, of those the kernel offers.
	initAsyncRead      = 1 << 0
	initBigWrites      = 1 << 5
	initAsyncDIO       = 1 << 15
	initWritebackCache = 1 << 16
	initParallelDirops = 1 << 18
	initMaxPages       = 1 << 22
	initWant           = initAsyncRead | initBigWrites | initAsyncDIO | initParallelDirops | initMaxPages

	// OPEN/CREATE response flags (include/uapi/linux/fuse.h).
	fopenDirectIO  = 1 << 0
	fopenKeepCache = 1 << 1

	// SETATTR's valid bits.
	fattrMode     = 1 << 0
	fattrUID      = 1 << 1
	fattrGID      = 1 << 2
	fattrSize     = 1 << 3
	fattrAtime    = 1 << 4
	fattrMtime    = 1 << 5
	fattrAtimeNow = 1 << 7
	fattrMtimeNow = 1 << 8
)

var ne = binary.NativeEndian

// Serve listens on the Unix socket at path, made readable and writable by this user
// only, and answers every client that connects until ctx is cancelled. Then it closes
// the clients' connections and publishes what they wrote (finish). The caller owns vol
// and closes it. A socket left at path by an earlier server is replaced.
func Serve(ctx context.Context, vol *vfs.Volume, path string) error {
	return ServeWithOptions(ctx, vol, path, Options{})
}

// ServeWithOptions is like Serve, applying workload cache profile settings and
// optional readiness notification from opts.
func ServeWithOptions(ctx context.Context, vol *vfs.Volume, path string, opts Options) error {
	if vol == nil {
		return errors.New("serve: Volume required")
	}
	settings, err := opts.resolve()
	if err != nil {
		return err
	}
	if fi, err := os.Lstat(path); err == nil && fi.Mode()&fs.ModeSocket != 0 {
		_ = os.Remove(path)
	}
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return fmt.Errorf("serve: %w", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		ln.Close()
		return fmt.Errorf("serve: %w", err)
	}
	if opts.OnReady != nil {
		opts.OnReady()
	}
	// The clients' work runs on a context of its own: the end of ctx closes their
	// connections, and what they asked for before is finished and answered.
	base, end := context.WithCancel(context.WithoutCancel(ctx))
	defer end()
	var (
		mu    sync.Mutex
		conns = map[*net.UnixConn]bool{}
		wg    sync.WaitGroup
	)
	stop := context.AfterFunc(ctx, func() {
		ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for c := range conns {
			c.Close()
		}
	})
	defer stop()
	var acceptErr error
	for {
		c, err := ln.AcceptUnix()
		if err != nil {
			if ctx.Err() == nil {
				acceptErr = fmt.Errorf("serve: %w", err)
			}
			break
		}
		mu.Lock()
		conns[c] = true
		mu.Unlock()
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := newClient(base, vol, settings).serve(c); err != nil {
				fmt.Fprintf(os.Stderr, "vfs serve: %v\n", err)
			}
			c.Close()
			mu.Lock()
			delete(conns, c)
			mu.Unlock()
		}()
	}
	wg.Wait()
	return finish(vol, acceptErr)
}

// client is one connection: its open files and directories, and the writer its replies
// share.
type client struct {
	vol      *vfs.Volume
	base     context.Context
	settings ProfileSettings

	mu    sync.Mutex
	files map[uint64]*vfs.File
	dirs  map[uint64][]dirent // a directory's listing, taken when it is read from the start
	next  uint64

	wmu sync.Mutex
	w   io.Writer
}

type dirent struct {
	ino  uint64
	name string
	typ  uint32
}

func newClient(base context.Context, vol *vfs.Volume, settings ProfileSettings) *client {
	return &client{vol: vol, base: base, settings: settings, files: map[uint64]*vfs.File{}, dirs: map[uint64][]dirent{}}
}

// serve reads requests until the connection ends, answers each on its own goroutine,
// and closes what the client left open once every answer is written.
func (c *client) serve(rw io.ReadWriter) error {
	c.w = rw
	r := bufio.NewReaderSize(rw, 1<<16)
	var wg sync.WaitGroup
	defer func() {
		wg.Wait()
		c.mu.Lock()
		defer c.mu.Unlock()
		for id, f := range c.files {
			_ = f.Close()
			delete(c.files, id)
		}
	}()
	for {
		msg, err := readFrame(r)
		if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
			return nil
		}
		if err != nil {
			return err
		}
		h := header(msg)
		switch h.opcode {
		case opForget, opBatchForget, opInterrupt:
			continue
		case opInit: // answered before anything after it is read
			body, err := c.init(msg[inHeaderLen:])
			c.reply(h.unique, body, err)
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			body, err := c.handle(h, msg[inHeaderLen:])
			c.reply(h.unique, body, err)
		}()
	}
}

// readFrame reads one request: its header's length, then the rest of it.
func readFrame(r io.Reader) ([]byte, error) {
	var l [4]byte
	if _, err := io.ReadFull(r, l[:]); err != nil {
		return nil, err
	}
	n := ne.Uint32(l[:])
	if n < inHeaderLen || n > maxFrame {
		return nil, fmt.Errorf("serve: a request of %d bytes", n)
	}
	msg := make([]byte, n)
	copy(msg, l[:])
	if _, err := io.ReadFull(r, msg[4:]); err != nil {
		return nil, fmt.Errorf("serve: a request cut short: %w", err)
	}
	return msg, nil
}

type inHeader struct {
	opcode   uint32
	unique   uint64
	node     uint64
	uid, gid uint32
}

func header(m []byte) inHeader {
	return inHeader{
		opcode: ne.Uint32(m[4:]),
		unique: ne.Uint64(m[8:]),
		node:   ne.Uint64(m[16:]),
		uid:    ne.Uint32(m[24:]),
		gid:    ne.Uint32(m[28:]),
	}
}

// reply writes the answer to request unique: the body, or the errno err maps to.
func (c *client) reply(unique uint64, body []byte, err error) {
	var code int32
	if err != nil {
		e, ok := errno(err).(syscall.Errno)
		if !ok {
			e = syscall.EIO
		}
		code, body = -int32(e), nil
	}
	out := make([]byte, outHeaderLen, outHeaderLen+len(body))
	ne.PutUint32(out[0:], uint32(outHeaderLen+len(body)))
	ne.PutUint32(out[4:], uint32(code))
	ne.PutUint64(out[8:], unique)
	out = append(out, body...)
	c.wmu.Lock()
	defer c.wmu.Unlock()
	_, _ = c.w.Write(out) // a client that is gone hears nothing; its reader ends the loop
}

// args reads a request's fixed arguments and the names after them.
type args struct {
	b   []byte
	bad bool
}

func (a *args) u32() uint32 {
	if len(a.b) < 4 {
		a.bad = true
		return 0
	}
	v := ne.Uint32(a.b)
	a.b = a.b[4:]
	return v
}

func (a *args) u64() uint64 {
	if len(a.b) < 8 {
		a.bad = true
		return 0
	}
	v := ne.Uint64(a.b)
	a.b = a.b[8:]
	return v
}

func (a *args) skip(n int) {
	if len(a.b) < n {
		a.bad = true
		return
	}
	a.b = a.b[n:]
}

// name reads a NUL-terminated string.
func (a *args) name() string {
	for i, c := range a.b {
		if c == 0 {
			s := string(a.b[:i])
			a.b = a.b[i+1:]
			return s
		}
	}
	a.bad = true
	return ""
}

func (c *client) initFlags() uint32 {
	var want uint32 = initBigWrites | initAsyncDIO | initMaxPages
	if c.settings.AsyncRead {
		want |= initAsyncRead
	}
	if c.settings.WritebackCache {
		want |= initWritebackCache
	}
	if c.settings.ParallelDirops {
		want |= initParallelDirops
	}
	return want
}

func (c *client) openFlags() uint32 {
	var flags uint32
	if c.settings.DirectIO {
		flags |= fopenDirectIO
	} else if c.settings.KeepCache {
		flags |= fopenKeepCache
	}
	return flags
}

func (c *client) init(b []byte) ([]byte, error) {
	a := args{b: b}
	major, minor, readahead, flags := a.u32(), a.u32(), a.u32(), a.u32()
	if a.bad || major != protoMajor || minor < 12 {
		return nil, syscall.EPROTO
	}
	out := make([]byte, 0, 64)
	out = ne.AppendUint32(out, protoMajor)
	out = ne.AppendUint32(out, min(minor, protoMinor))
	out = ne.AppendUint32(out, readahead)
	out = ne.AppendUint32(out, flags&c.initFlags())
	out = ne.AppendUint16(out, c.settings.MaxBackground)
	out = ne.AppendUint16(out, c.settings.CongestionThreshold)
	out = ne.AppendUint32(out, maxWrite)
	out = ne.AppendUint32(out, 1) // time_gran: nanoseconds
	out = ne.AppendUint16(out, maxPages)
	return append(out, make([]byte, 64-len(out))...), nil
}

// handle answers one request other than INIT.
func (c *client) handle(h inHeader, b []byte) ([]byte, error) {
	ctx, vol, ino := c.base, c.vol, vfs.InodeID(h.node)
	a := &args{b: b}
	who := vfs.Owner(h.uid, h.gid)
	switch h.opcode {
	case opLookup:
		name := a.name()
		if a.bad {
			return nil, syscall.EINVAL
		}
		return c.named(vol.Lookup(ctx, ino, name))
	case opGetattr:
		in, err := vol.Stat(ctx, ino)
		if err != nil {
			return nil, err
		}
		return c.attrOut(in), nil
	case opSetattr:
		return c.setattr(ctx, ino, a)
	case opReadlink:
		target, err := vol.Readlink(ctx, ino)
		return []byte(target), err
	case opSymlink:
		name, target := a.name(), a.name()
		if a.bad {
			return nil, syscall.EINVAL
		}
		return c.named(vol.Symlink(ctx, ino, name, target, who))
	case opMknod:
		mode := a.u32()
		a.skip(12) // rdev, umask, padding
		name := a.name()
		if a.bad {
			return nil, syscall.EINVAL
		}
		return c.named(vol.Mknod(ctx, ino, name, fileMode(mode), who))
	case opMkdir:
		mode := a.u32()
		a.skip(4) // umask: the kernel has applied it
		name := a.name()
		if a.bad {
			return nil, syscall.EINVAL
		}
		return c.named(vol.Mkdir(ctx, ino, name, fileMode(mode)&(fs.ModePerm|fs.ModeSetgid|fs.ModeSticky), who))
	case opUnlink, opRmdir:
		name := a.name()
		if a.bad {
			return nil, syscall.EINVAL
		}
		return nil, vol.Remove(ctx, ino, name)
	case opRename, opRename2:
		newDir := a.u64()
		var flags uint32
		if h.opcode == opRename2 {
			flags = a.u32()
			a.skip(4)
		}
		oldName, newName := a.name(), a.name()
		if a.bad {
			return nil, syscall.EINVAL
		}
		return nil, vol.Rename(ctx, ino, oldName, vfs.InodeID(newDir), newName, vfs.RenameFlags(flags))
	case opLink:
		old := a.u64()
		name := a.name()
		if a.bad {
			return nil, syscall.EINVAL
		}
		return c.named(vol.Link(ctx, vfs.InodeID(old), ino, name))
	case opOpen:
		flags := a.u32()
		if a.bad {
			return nil, syscall.EINVAL
		}
		if vol.Stats().Round == 0 && flags&uint32(os.O_WRONLY|os.O_RDWR|os.O_APPEND|os.O_TRUNC) != 0 {
			return nil, syscall.EROFS
		}
		if flags&uint32(os.O_TRUNC) != 0 {
			if err := vol.Truncate(ctx, ino, 0); err != nil {
				return nil, err
			}
		}
		f, err := vol.Open(ctx, ino)
		if err != nil {
			return nil, err
		}
		return openOut(c.add(f), c.openFlags()), nil
	case opCreate:
		flags, mode := a.u32(), a.u32()
		a.skip(8) // umask, open_flags
		name := a.name()
		if a.bad {
			return nil, syscall.EINVAL
		}
		in, f, err := create(ctx, vol, ino, name, fileMode(mode), flags, who)
		if err != nil {
			return nil, err
		}
		return append(c.entryOut(in), openOut(c.add(f), c.openFlags())...), nil
	case opRead:
		fh, off, size := a.u64(), a.u64(), a.u32()
		f := c.file(fh)
		if a.bad || f == nil {
			return nil, syscall.EBADF
		}
		buf := make([]byte, min(size, maxWrite))
		n, err := f.ReadAt(ctx, buf, int64(off))
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		return buf[:n], nil
	case opWrite:
		fh, off, size := a.u64(), a.u64(), a.u32()
		a.skip(4 + 8 + 4 + 4) // write_flags, lock_owner, flags, padding
		f := c.file(fh)
		if a.bad || f == nil || int(size) > len(a.b) {
			return nil, syscall.EBADF
		}
		n, err := f.WriteAt(ctx, a.b[:size], int64(off))
		if err != nil {
			return nil, err
		}
		return ne.AppendUint32(ne.AppendUint32(nil, uint32(n)), 0), nil
	case opStatfs:
		u := statfs(vol.Usage())
		out := make([]byte, 0, 80)
		for _, v := range []uint64{u.blocks, u.free, u.free, u.files, u.ffree} {
			out = ne.AppendUint64(out, v)
		}
		out = ne.AppendUint32(out, blockSize)
		out = ne.AppendUint32(out, u.namelen)
		out = ne.AppendUint32(out, blockSize)
		return append(out, make([]byte, 80-len(out))...), nil
	case opRelease:
		fh := a.u64()
		c.mu.Lock()
		f := c.files[fh]
		delete(c.files, fh)
		c.mu.Unlock()
		if f == nil {
			return nil, syscall.EBADF
		}
		return nil, f.Close()
	case opFsync, opFsyncdir:
		return nil, vol.SyncInode(ctx, ino)
	case opSyncfs:
		if vol.Stats().Round == 0 {
			return nil, nil // opened to read: nothing to publish
		}
		return nil, vol.Flush(ctx)
	case opFlush, opDestroy:
		return nil, nil
	case opOpendir:
		c.mu.Lock()
		defer c.mu.Unlock()
		c.next++
		c.dirs[c.next] = nil
		return openOut(c.next, 0), nil
	case opReaddir:
		return c.readdir(ctx, ino, a)
	case opReleasedir:
		fh := a.u64()
		c.mu.Lock()
		delete(c.dirs, fh)
		c.mu.Unlock()
		return nil, nil
	case opFallocate:
		fh, off, length, mode := a.u64(), a.u64(), a.u64(), a.u32()
		f := c.file(fh)
		if a.bad || f == nil {
			return nil, syscall.EBADF
		}
		return nil, fallocate(ctx, f, off, length, mode)
	}
	return nil, unsupported
}

// setattr changes the mode, the owner, the times and the size. UTIME_NOW is the
// Volume's clock; UTIME_OMIT leaves a time as it is (the kernel does not send it).
func (c *client) setattr(ctx context.Context, ino vfs.InodeID, a *args) ([]byte, error) {
	v := a.u32()
	a.skip(4 + 8) // padding, fh
	size := a.u64()
	a.skip(8) // lock_owner
	atime, mtime := a.u64(), a.u64()
	a.skip(8) // ctime
	atimens, mtimens := a.u32(), a.u32()
	a.skip(4) // ctimensec
	mode := a.u32()
	a.skip(4)
	uid, gid := a.u32(), a.u32()
	if a.bad {
		return nil, syscall.EINVAL
	}
	var ch vfs.Change
	if v&fattrMode != 0 {
		m := fileMode(mode)
		ch.Mode = &m
	}
	if v&(fattrUID|fattrGID) != 0 {
		// An owner is a pair; the half the request leaves out is the inode's.
		cur, err := c.vol.Stat(ctx, ino)
		if err != nil {
			return nil, err
		}
		u, g := owner(cur)
		if v&fattrUID != 0 {
			u = uid
		}
		if v&fattrGID != 0 {
			g = gid
		}
		ch.UID, ch.GID = &u, &g
	}
	if v&fattrSize != 0 {
		ch.Size = &size
	}
	now := c.vol.Now()
	switch {
	case v&fattrAtimeNow != 0:
		ch.Atime = &now
	case v&fattrAtime != 0:
		t := time.Unix(int64(atime), int64(atimens))
		ch.Atime = &t
	}
	switch {
	case v&fattrMtimeNow != 0:
		ch.Mtime = &now
	case v&fattrMtime != 0:
		t := time.Unix(int64(mtime), int64(mtimens))
		ch.Mtime = &t
	}
	in, err := c.vol.SetAttr(ctx, ino, ch)
	if err != nil {
		return nil, err
	}
	return c.attrOut(in), nil
}

// readdir answers from the listing taken when the directory was read from offset 0: an
// entry's offset is the index of the one after it.
func (c *client) readdir(ctx context.Context, ino vfs.InodeID, a *args) ([]byte, error) {
	fh, off := a.u64(), a.u64()
	size := a.u32()
	if a.bad {
		return nil, syscall.EINVAL
	}
	c.mu.Lock()
	ents, ok := c.dirs[fh]
	c.mu.Unlock()
	if !ok {
		return nil, syscall.EBADF
	}
	if off == 0 || ents == nil {
		list, err := c.vol.ReadDir(ctx, ino)
		if err != nil {
			return nil, err
		}
		up, err := c.vol.Parent(ctx, ino)
		if err != nil {
			return nil, err
		}
		// A listing starts with "." and "..": POSIX requires them, and the kernel does
		// not make them up for a file system.
		ents = make([]dirent, 0, len(list)+2)
		ents = append(ents, dirent{uint64(ino), ".", syscall.S_IFDIR >> 12}, dirent{uint64(up), "..", syscall.S_IFDIR >> 12})
		for _, e := range list {
			ents = append(ents, dirent{uint64(e.ID), e.Name, unixMode(e.Mode) >> 12})
		}
		c.mu.Lock()
		if _, open := c.dirs[fh]; open {
			c.dirs[fh] = ents
		}
		c.mu.Unlock()
	}
	var out []byte
	for i := off; i < uint64(len(ents)); i++ {
		e := ents[i]
		rec := (24 + len(e.name) + 7) &^ 7
		if len(out)+rec > int(size) {
			break
		}
		out = ne.AppendUint64(out, e.ino)
		out = ne.AppendUint64(out, i+1)
		out = ne.AppendUint32(out, uint32(len(e.name)))
		out = ne.AppendUint32(out, e.typ)
		out = append(out, e.name...)
		out = append(out, make([]byte, rec-24-len(e.name))...)
	}
	return out, nil
}

func (c *client) add(f *vfs.File) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.next++
	c.files[c.next] = f
	return c.next
}

func (c *client) file(fh uint64) *vfs.File {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.files[fh]
}

// named is fuse_entry_out for an inode, or the error.
func (c *client) named(in vfs.Inode, err error) ([]byte, error) {
	if err != nil {
		return nil, err
	}
	return c.entryOut(in), nil
}

func ttlSplit(d time.Duration) (sec uint64, nsec uint32) {
	if d <= 0 {
		return 0, 0
	}
	return uint64(d / time.Second), uint32(d % time.Second)
}

func (c *client) entryOut(in vfs.Inode) []byte {
	es, ens := ttlSplit(c.settings.EntryTTL)
	as, ans := ttlSplit(c.settings.AttrTTL)
	out := make([]byte, 0, 128)
	out = ne.AppendUint64(out, uint64(in.ID))
	out = ne.AppendUint64(out, 0) // generation: an inode number is not reused
	out = ne.AppendUint64(out, es)
	out = ne.AppendUint64(out, as)
	out = ne.AppendUint32(out, ens)
	out = ne.AppendUint32(out, ans)
	return appendAttr(out, in)
}

func (c *client) attrOut(in vfs.Inode) []byte {
	as, ans := ttlSplit(c.settings.AttrTTL)
	out := make([]byte, 0, 104)
	out = ne.AppendUint64(out, as)
	out = ne.AppendUint32(out, ans)
	out = ne.AppendUint32(out, 0)
	return appendAttr(out, in)
}

func openOut(fh uint64, flags uint32) []byte {
	out := make([]byte, 0, 16)
	out = ne.AppendUint64(out, fh)
	out = ne.AppendUint32(out, flags)
	return ne.AppendUint32(out, 0) // padding
}

// appendAttr appends fuse_attr.
func appendAttr(out []byte, in vfs.Inode) []byte {
	uid, gid := owner(in)
	times := []time.Time{in.Atime, in.Mtime, in.Ctime}
	out = ne.AppendUint64(out, uint64(in.ID))
	out = ne.AppendUint64(out, in.Size)
	out = ne.AppendUint64(out, (in.Size+511)/512)
	for _, t := range times {
		out = ne.AppendUint64(out, uint64(t.Unix()))
	}
	for _, t := range times {
		out = ne.AppendUint32(out, uint32(t.Nanosecond()))
	}
	for _, v := range []uint32{unixMode(in.Mode), in.Nlink, uid, gid, 0, blockSize, 0} { // rdev, blksize, flags
		out = ne.AppendUint32(out, v)
	}
	return out
}

// unixMode is st_mode for a Go file mode.
func unixMode(m fs.FileMode) uint32 {
	u := uint32(m.Perm())
	if m&fs.ModeSetuid != 0 {
		u |= syscall.S_ISUID
	}
	if m&fs.ModeSetgid != 0 {
		u |= syscall.S_ISGID
	}
	if m&fs.ModeSticky != 0 {
		u |= syscall.S_ISVTX
	}
	switch {
	case m.IsDir():
		return u | syscall.S_IFDIR
	case m&fs.ModeSymlink != 0:
		return u | syscall.S_IFLNK
	case m&fs.ModeNamedPipe != 0:
		return u | syscall.S_IFIFO
	case m&fs.ModeSocket != 0:
		return u | syscall.S_IFSOCK
	case m&fs.ModeCharDevice != 0:
		return u | syscall.S_IFCHR
	case m&fs.ModeDevice != 0:
		return u | syscall.S_IFBLK
	}
	return u | syscall.S_IFREG
}

// fileMode is the Go file mode for st_mode.
func fileMode(u uint32) fs.FileMode {
	m := fs.FileMode(u & 0o777)
	if u&syscall.S_ISUID != 0 {
		m |= fs.ModeSetuid
	}
	if u&syscall.S_ISGID != 0 {
		m |= fs.ModeSetgid
	}
	if u&syscall.S_ISVTX != 0 {
		m |= fs.ModeSticky
	}
	switch u & syscall.S_IFMT {
	case syscall.S_IFDIR:
		m |= fs.ModeDir
	case syscall.S_IFLNK:
		m |= fs.ModeSymlink
	case syscall.S_IFIFO:
		m |= fs.ModeNamedPipe
	case syscall.S_IFSOCK:
		m |= fs.ModeSocket
	case syscall.S_IFCHR:
		m |= fs.ModeDevice | fs.ModeCharDevice
	case syscall.S_IFBLK:
		m |= fs.ModeDevice
	}
	return m
}
