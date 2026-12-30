//go:build linux || darwin

package mount

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"hanzo.ai/vfs"
)

func TestParseProfileAndSettings(t *testing.T) {
	cases := []struct {
		in             string
		want           Profile
		directIO       bool
		writeback      bool
		parallelDirops bool
		keepCache      bool
		entryTTL       time.Duration
		cacheBytes     int64
	}{
		{"", ProfileDefault, false, false, true, false, time.Second, 256 << 20},
		{"default", ProfileDefault, false, false, true, false, time.Second, 256 << 20},
		{"direct", ProfileDirect, true, false, false, false, 0, 128 << 20},
		{"DIRECT", ProfileDirect, true, false, false, false, 0, 128 << 20},
		{"writeback", ProfileWriteback, false, true, true, true, 5 * time.Second, 512 << 20},
		{" Writeback ", ProfileWriteback, false, true, true, true, 5 * time.Second, 512 << 20},
	}
	for _, tc := range cases {
		p, err := ParseProfile(tc.in)
		if err != nil {
			t.Fatalf("ParseProfile(%q): %v", tc.in, err)
		}
		if p != tc.want {
			t.Fatalf("ParseProfile(%q) = %q, want %q", tc.in, p, tc.want)
		}
		s := p.Settings()
		if s.DirectIO != tc.directIO || s.WritebackCache != tc.writeback ||
			s.ParallelDirops != tc.parallelDirops || s.KeepCache != tc.keepCache ||
			s.EntryTTL != tc.entryTTL || s.CacheBytes != tc.cacheBytes {
			t.Fatalf("profile %q settings = %+v, mismatch", tc.in, s)
		}
	}

	if _, err := ParseProfile("turbo"); err == nil {
		t.Fatal("expected unknown profile to fail")
	}
	v, _ := volume(t, 1)
	if err := ServeWithOptions(context.Background(), v, filepath.Join(t.TempDir(), "bad.sock"), Options{Profile: "bogus"}); err == nil {
		t.Fatal("expected ServeWithOptions to reject invalid profile")
	}
}

func serveWithProfile(t *testing.T, v *vfs.Volume, profile Profile) (p *peer, stop func() error) {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "v.sock")
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	var readyCount atomic.Int32
	done := make(chan error, 1)
	go func() {
		done <- ServeWithOptions(ctx, v, sock, Options{
			Profile: profile,
			OnReady: func() {
				if readyCount.Add(1) == 1 {
					close(ready)
				}
			},
		})
	}()
	select {
	case <-ready:
	case err := <-done:
		t.Fatalf("ServeWithOptions exited before ready: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("ServeWithOptions did not invoke OnReady")
	}
	c, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	p = &peer{t: t, c: c}
	return p, func() error {
		_ = c.Close()
		cancel()
		select {
		case err := <-done:
			return err
		case <-time.After(10 * time.Second):
			t.Fatal("ServeWithOptions did not end")
			return nil
		}
	}
}

func TestServeProfilesWireFlags(t *testing.T) {
	t.Run("direct", func(t *testing.T) {
		v, _ := volume(t, 1)
		p, stop := serveWithProfile(t, v, ProfileDirect)
		defer func() {
			if err := stop(); err != nil {
				t.Fatal(err)
			}
		}()

		out := p.ok(opInit, 0, u32s(7, 38, 128<<10, 0xffffffff))
		flags := ne.Uint32(out[12:])
		if flags&initWritebackCache != 0 {
			t.Fatalf("direct profile must not negotiate FUSE_WRITEBACK_CACHE, flags=%#x", flags)
		}
		if flags&initParallelDirops != 0 {
			t.Fatalf("direct profile must not negotiate FUSE_PARALLEL_DIROPS, flags=%#x", flags)
		}
		if got := ne.Uint16(out[16:]); got != ProfileDirect.Settings().MaxBackground {
			t.Fatalf("max_background = %d, want %d", got, ProfileDirect.Settings().MaxBackground)
		}

		// Create must return zero entry/attr TTL and FOPEN_DIRECT_IO.
		cout := p.ok(opCreate, 1, u32s(uint32(os.O_RDWR|os.O_CREATE), syscall.S_IFREG|0o644, 0, 0), cstr("db.wal"))
		if entryValid := ne.Uint64(cout[16:]); entryValid != 0 {
			t.Fatalf("direct entry_valid = %d, want 0", entryValid)
		}
		if attrValid := ne.Uint64(cout[24:]); attrValid != 0 {
			t.Fatalf("direct attr_valid = %d, want 0", attrValid)
		}
		openFlags := ne.Uint32(cout[128+8:])
		if openFlags&fopenDirectIO == 0 {
			t.Fatalf("direct create open_flags = %#x, want FOPEN_DIRECT_IO", openFlags)
		}
		if openFlags&fopenKeepCache != 0 {
			t.Fatalf("direct create open_flags = %#x, must not set FOPEN_KEEP_CACHE", openFlags)
		}
		ino := ne.Uint64(cout[0:])
		fh := ne.Uint64(cout[128:])
		p.ok(opRelease, ino, u64s(fh), u32s(0, 0), u64s(0))

		// Re-open must also enforce FOPEN_DIRECT_IO.
		oout := p.ok(opOpen, ino, u32s(uint32(os.O_RDWR), 0))
		if f := ne.Uint32(oout[8:]); f&fopenDirectIO == 0 {
			t.Fatalf("direct open flags = %#x, want FOPEN_DIRECT_IO", f)
		}
		p.ok(opRelease, ino, u64s(ne.Uint64(oout[0:])), u32s(0, 0), u64s(0))
	})

	t.Run("writeback", func(t *testing.T) {
		v, _ := volume(t, 1)
		p, stop := serveWithProfile(t, v, ProfileWriteback)
		defer func() {
			if err := stop(); err != nil {
				t.Fatal(err)
			}
		}()

		out := p.ok(opInit, 0, u32s(7, 38, 128<<10, 0xffffffff))
		flags := ne.Uint32(out[12:])
		if flags&initWritebackCache == 0 {
			t.Fatalf("writeback profile must negotiate FUSE_WRITEBACK_CACHE, flags=%#x", flags)
		}
		if flags&initParallelDirops == 0 {
			t.Fatalf("writeback profile must negotiate FUSE_PARALLEL_DIROPS, flags=%#x", flags)
		}
		if got := ne.Uint16(out[16:]); got != ProfileWriteback.Settings().MaxBackground {
			t.Fatalf("max_background = %d, want %d", got, ProfileWriteback.Settings().MaxBackground)
		}

		// Create must return 5s TTL and FOPEN_KEEP_CACHE without FOPEN_DIRECT_IO.
		cout := p.ok(opCreate, 1, u32s(uint32(os.O_RDWR|os.O_CREATE), syscall.S_IFREG|0o644, 0, 0), cstr("pack.idx"))
		if entryValid := ne.Uint64(cout[16:]); entryValid != 5 {
			t.Fatalf("writeback entry_valid = %d, want 5", entryValid)
		}
		if attrValid := ne.Uint64(cout[24:]); attrValid != 5 {
			t.Fatalf("writeback attr_valid = %d, want 5", attrValid)
		}
		openFlags := ne.Uint32(cout[128+8:])
		if openFlags&fopenKeepCache == 0 {
			t.Fatalf("writeback create open_flags = %#x, want FOPEN_KEEP_CACHE", openFlags)
		}
		if openFlags&fopenDirectIO != 0 {
			t.Fatalf("writeback create open_flags = %#x, must not set FOPEN_DIRECT_IO", openFlags)
		}
		ino := ne.Uint64(cout[0:])
		fh := ne.Uint64(cout[128:])
		p.ok(opRelease, ino, u64s(fh), u32s(0, 0), u64s(0))
	})
}
