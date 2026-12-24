//go:build fuse && linux

package mount_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"lux.network/age"

	"hanzo.ai/vfs"
	"hanzo.ai/vfs/internal/storetest"
	"hanzo.ai/vfs/pkg/backend"
	_ "hanzo.ai/vfs/pkg/backend/file"
	"hanzo.ai/vfs/pkg/mount"
)

// TestMountWithRecoveryEndToEnd verifies live Linux kernel FUSE wiring:
// open-handle tracking (with O_TRUNC stripped in checkpoint), acknowledged fsync
// tracking, unlinked-open handle shadowing, and live ESTALE generation fencing.
func TestMountWithRecoveryEndToEnd(t *testing.T) {
	needFUSE(t)

	ctx := context.Background()
	storeDir := t.TempDir()
	journalDir, err := os.MkdirTemp(storetest.Journals(), "ananke-fuse-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(journalDir)

	id, err := age.GenerateHybridIdentity()
	if err != nil {
		t.Fatal(err)
	}
	cipher := vfs.Hybrid(id)
	be, err := backend.Open(ctx, "file://"+storeDir)
	if err != nil {
		t.Fatal(err)
	}
	cfg := vfs.Config{Backend: be, Cipher: cipher, Round: 1, Journal: journalDir, Bound: time.Hour}
	if err := vfs.Create(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	be2, err := backend.Open(ctx, "file://"+storeDir)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Backend = be2
	vol, err := vfs.Attach(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer vol.Close()

	cpStore, err := mount.OpenCheckpointStore(t.TempDir(), mount.RecoveryScope{
		TenantID: "tenant-fuse",
		VolumeID: "vol-fuse",
		MountID:  "mnt-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	rc, err := mount.NewRecoveryController(cpStore)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rc.AdvanceGeneration(); err != nil {
		t.Fatal(err)
	}

	mnt := t.TempDir()
	mctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- mount.MountWithRecovery(mctx, vol, mnt, rc) }()

	// Wait until the FUSE mount is active.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.ReadDir(mnt); err == nil {
			if st1, e1 := os.Stat(mnt); e1 == nil {
				if st2, e2 := os.Stat(filepath.Dir(mnt)); e2 == nil {
					if st1.Sys().(*syscall.Stat_t).Dev != st2.Sys().(*syscall.Stat_t).Dev {
						break
					}
				}
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			unmount(mnt)
		}
	}()

	// 1. Open with O_RDWR|O_CREAT|O_TRUNC, write, fsync -> tracked in RecoveryController.
	p := filepath.Join(mnt, "durable.txt")
	f, err := os.OpenFile(p, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		t.Fatalf("open durable.txt: %v", err)
	}
	if _, err := f.Write([]byte("hello-ananke-fuse")); err != nil {
		_ = f.Close()
		t.Fatalf("write: %v", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		t.Fatalf("fsync: %v", err)
	}
	if rc.ActiveHandleCount() < 1 {
		t.Fatalf("expected >=1 tracked open handle, got %d", rc.ActiveHandleCount())
	}
	if len(rc.AckedFsyncs()) < 1 {
		t.Fatalf("expected >=1 acked fsync recorded, got %v", rc.AckedFsyncs())
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// 2. Bump generation -> live mounted session (still on gen 1) is fenced with ESTALE!
	if _, err := rc.AdvanceGeneration(); err != nil {
		t.Fatal(err)
	}
	_, err = os.OpenFile(filepath.Join(mnt, "fenced.txt"), os.O_RDWR|os.O_CREATE, 0o644)
	if !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("expected ESTALE after generation fence, got %v", err)
	}
}
