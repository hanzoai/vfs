package mount

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"lux.network/age"

	"hanzo.ai/vfs"
	"hanzo.ai/vfs/internal/storetest"
	"hanzo.ai/vfs/pkg/backend"
	_ "hanzo.ai/vfs/pkg/backend/file"
)

func testCipher(t testing.TB) vfs.Cipher {
	t.Helper()
	id, err := age.GenerateHybridIdentity()
	if err != nil {
		t.Fatal(err)
	}
	return vfs.Hybrid(id)
}

func newTestVolume(t testing.TB, storeDir, journalDir string, cipher vfs.Cipher, round uint64, create bool) *vfs.Volume {
	t.Helper()
	ctx := context.Background()
	be, err := backend.Open(ctx, "file://"+storeDir)
	if err != nil {
		t.Fatal(err)
	}
	cfg := vfs.Config{
		Backend: be,
		Cipher:  cipher,
		Round:   round,
		Journal: journalDir,
		Bound:   time.Hour, // keep writes unpublished in journal to exercise crash replay
	}
	if create {
		if err := vfs.Create(ctx, cfg); err != nil {
			t.Fatal(err)
		}
		be, err = backend.Open(ctx, "file://"+storeDir)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Backend = be
	}
	vol, err := vfs.Attach(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return vol
}

func testScope(tenant, vol, mountID string) RecoveryScope {
	return RecoveryScope{TenantID: tenant, VolumeID: vol, MountID: mountID}
}

func TestSanitizeReplayFlagsStripsTruncCreatExcl(t *testing.T) {
	in := uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL | syscall.O_TRUNC | syscall.O_APPEND)
	got := SanitizeReplayFlags(in)
	if got&uint32(syscall.O_TRUNC) != 0 {
		t.Fatalf("O_TRUNC was not stripped: %#x", got)
	}
	if got&uint32(syscall.O_CREAT) != 0 {
		t.Fatalf("O_CREAT was not stripped: %#x", got)
	}
	if got&uint32(syscall.O_EXCL) != 0 {
		t.Fatalf("O_EXCL was not stripped: %#x", got)
	}
	if got&uint32(syscall.O_RDWR) == 0 || got&uint32(syscall.O_APPEND) == 0 {
		t.Fatalf("expected O_RDWR and O_APPEND to be preserved, got %#x", got)
	}
}

func TestRestoreHandlesNeverReplaysOTrunc(t *testing.T) {
	ctx := context.Background()
	storeDir := t.TempDir()
	journalDir, err := os.MkdirTemp(storetest.Journals(), "ananke-otrunc-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(journalDir)
	stateRoot := t.TempDir()
	cipher := testCipher(t)

	vol1 := newTestVolume(t, storeDir, journalDir, cipher, 1, true)
	store, err := OpenCheckpointStore(stateRoot, testScope("tenant-a", "vol-1", "mnt-1"))
	if err != nil {
		t.Fatal(err)
	}
	rc1, err := NewRecoveryController(store)
	if err != nil {
		t.Fatal(err)
	}
	gen1, err := rc1.AdvanceGeneration()
	if err != nil {
		t.Fatal(err)
	}

	// Create file and track open with O_RDWR|O_CREAT|O_TRUNC.
	in, err := vol1.Create(ctx, vfs.RootInode, "ledger.dat", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	f1, err := vol1.Open(ctx, in.ID)
	if err != nil {
		t.Fatal(err)
	}
	hid, err := rc1.TrackOpen(gen1, in.ID, uint32(syscall.O_RDWR|syscall.O_CREAT|syscall.O_TRUNC))
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("flushed-durable-ledger-bytes-must-survive-restart")
	if _, err := f1.WriteAt(ctx, payload, 0); err != nil {
		t.Fatal(err)
	}
	if err := vol1.SyncInode(ctx, in.ID); err != nil {
		t.Fatal(err)
	}
	if err := rc1.TrackFsync(gen1, in.ID); err != nil {
		t.Fatal(err)
	}
	// Simulate abrupt daemon crash (Close without Flush).
	_ = f1.Close()
	_ = vol1.Close()

	// Restart daemon: bump generation, reopen volume from durable journal, restore handles.
	rc2, err := NewRecoveryController(store)
	if err != nil {
		t.Fatal(err)
	}
	gen2, err := rc2.AdvanceGeneration()
	if err != nil {
		t.Fatal(err)
	}
	if gen2 != gen1+1 {
		t.Fatalf("expected gen %d, got %d", gen1+1, gen2)
	}
	vol2 := newTestVolume(t, storeDir, journalDir, cipher, 2, false)
	defer vol2.Close()

	restored, stats, err := rc2.RestoreHandles(ctx, vol2)
	if err != nil {
		t.Fatal(err)
	}
	if stats.RestoredLinked != 1 || stats.MissingInodes != 0 {
		t.Fatalf("unexpected restore stats: %+v", stats)
	}
	rh := restored[hid]
	if rh == nil || rh.File == nil {
		t.Fatalf("handle %d not restored", hid)
	}
	defer rh.File.Close()
	if rh.Record.Flags&uint32(syscall.O_TRUNC) != 0 {
		t.Fatalf("restored handle still has O_TRUNC set: %#x", rh.Record.Flags)
	}
	got := make([]byte, len(payload))
	n, err := rh.File.ReadAt(ctx, got, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if !bytes.Equal(got[:n], payload) {
		t.Fatalf("flushed data corrupted/truncated on restore: got %q want %q", got[:n], payload)
	}
}

func TestCrashRecoveryZeroLostFsyncs(t *testing.T) {
	ctx := context.Background()
	storeDir := t.TempDir()
	journalDir, err := os.MkdirTemp(storetest.Journals(), "ananke-fsync-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(journalDir)
	stateRoot := t.TempDir()
	cipher := testCipher(t)

	vol1 := newTestVolume(t, storeDir, journalDir, cipher, 1, true)
	store, err := OpenCheckpointStore(stateRoot, testScope("tenant-b", "vol-fsync", "mnt-1"))
	if err != nil {
		t.Fatal(err)
	}
	rc1, err := NewRecoveryController(store)
	if err != nil {
		t.Fatal(err)
	}
	gen1, err := rc1.AdvanceGeneration()
	if err != nil {
		t.Fatal(err)
	}

	const numFiles = 16
	expected := make(map[uint64][]byte, numFiles)
	for i := range numFiles {
		name := fmt.Sprintf("rec-%02d.bin", i)
		in, err := vol1.Create(ctx, vfs.RootInode, name, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		f, err := vol1.Open(ctx, in.ID)
		if err != nil {
			t.Fatal(err)
		}
		hid, err := rc1.TrackOpen(gen1, in.ID, uint32(syscall.O_RDWR|syscall.O_TRUNC))
		if err != nil {
			t.Fatal(err)
		}
		data := bytes.Repeat([]byte{byte('a' + i)}, 4096)
		if _, err := f.WriteAt(ctx, data, 0); err != nil {
			t.Fatal(err)
		}
		if err := vol1.SyncInode(ctx, in.ID); err != nil {
			t.Fatal(err)
		}
		if err := rc1.TrackFsync(gen1, in.ID); err != nil {
			t.Fatal(err)
		}
		expected[hid] = data
		_ = f.Close()
	}
	// Crash without Flush to object store.
	_ = vol1.Close()

	// Recover on new generation.
	rc2, err := NewRecoveryController(store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rc2.AdvanceGeneration(); err != nil {
		t.Fatal(err)
	}
	vol2 := newTestVolume(t, storeDir, journalDir, cipher, 2, false)
	defer vol2.Close()

	restored, stats, err := rc2.RestoreHandles(ctx, vol2)
	if err != nil {
		t.Fatal(err)
	}
	if stats.RestoredLinked != numFiles || stats.AckedFsyncInodes != numFiles {
		t.Fatalf("expected %d restored handles and acked fsyncs, got %+v", numFiles, stats)
	}
	lost := 0
	for hid, want := range expected {
		rh := restored[hid]
		if rh == nil || rh.File == nil {
			lost++
			continue
		}
		got := make([]byte, len(want))
		n, err := rh.File.ReadAt(ctx, got, 0)
		_ = rh.File.Close()
		if (err != nil && !errors.Is(err, io.EOF)) || !bytes.Equal(got[:n], want) {
			lost++
		}
	}
	if lost != 0 {
		t.Fatalf("lost %d locally acknowledged fsyncs across crash recovery", lost)
	}
}

func TestUnlinkedOpenHandleRecovery(t *testing.T) {
	ctx := context.Background()
	storeDir := t.TempDir()
	journalDir, err := os.MkdirTemp(storetest.Journals(), "ananke-unlink-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(journalDir)
	stateRoot := t.TempDir()
	cipher := testCipher(t)

	vol1 := newTestVolume(t, storeDir, journalDir, cipher, 1, true)
	store, err := OpenCheckpointStore(stateRoot, testScope("tenant-c", "vol-u", "mnt-1"))
	if err != nil {
		t.Fatal(err)
	}
	rc1, err := NewRecoveryController(store)
	if err != nil {
		t.Fatal(err)
	}
	gen1, err := rc1.AdvanceGeneration()
	if err != nil {
		t.Fatal(err)
	}

	in, err := vol1.Create(ctx, vfs.RootInode, "scratch.tmp", 0o600)
	if err != nil {
		t.Fatal(err)
	}
	f, err := vol1.Open(ctx, in.ID)
	if err != nil {
		t.Fatal(err)
	}
	hid, err := rc1.TrackOpen(gen1, in.ID, uint32(syscall.O_RDWR))
	if err != nil {
		t.Fatal(err)
	}
	initial := []byte("unlinked-but-still-open-payload")
	if _, err := f.WriteAt(ctx, initial, 0); err != nil {
		t.Fatal(err)
	}
	if err := vol1.SyncInode(ctx, in.ID); err != nil {
		t.Fatal(err)
	}
	// Unlink while handle remains open.
	if err := vol1.Remove(ctx, vfs.RootInode, "scratch.tmp"); err != nil {
		t.Fatal(err)
	}
	if err := rc1.TrackUnlink(gen1, in.ID, initial); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	_ = vol1.Close()

	// Restart daemon and restore handles.
	rc2, err := NewRecoveryController(store)
	if err != nil {
		t.Fatal(err)
	}
	gen2, err := rc2.AdvanceGeneration()
	if err != nil {
		t.Fatal(err)
	}
	vol2 := newTestVolume(t, storeDir, journalDir, cipher, 2, false)
	defer vol2.Close()

	// Namespace must NOT contain the unlinked entry.
	if _, err := vol2.Lookup(ctx, vfs.RootInode, "scratch.tmp"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected unlinked file to stay absent from namespace, got err=%v", err)
	}

	restored, stats, err := rc2.RestoreHandles(ctx, vol2)
	if err != nil {
		t.Fatal(err)
	}
	if stats.RestoredUnlinked != 1 {
		t.Fatalf("expected 1 unlinked handle restored, got %+v", stats)
	}
	rh := restored[hid]
	if rh == nil || rh.Orphan == nil {
		t.Fatalf("expected orphan handle for hid %d", hid)
	}
	buf := make([]byte, len(initial))
	n, err := rh.Orphan.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if !bytes.Equal(buf[:n], initial) {
		t.Fatalf("orphan read mismatch: got %q want %q", buf[:n], initial)
	}
	// Write additional bytes to recovered unlinked handle and release it.
	extra := []byte("-post-crash")
	if _, err := rh.Orphan.WriteAt(extra, int64(len(initial))); err != nil {
		t.Fatal(err)
	}
	if rh.Orphan.Size() != uint64(len(initial)+len(extra)) {
		t.Fatalf("unexpected orphan size: %d", rh.Orphan.Size())
	}
	if err := rc2.TrackRelease(gen2, hid); err != nil {
		t.Fatal(err)
	}
	// Durable orphan shadow must be cleaned up after final release.
	if _, err := os.Stat(store.ShadowPath(in.ID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected orphan shadow removed on release, stat err=%v", err)
	}
}

func TestInFlightRequestIdempotence(t *testing.T) {
	store, err := OpenCheckpointStore(t.TempDir(), testScope("tenant-d", "vol-idem", "mnt-1"))
	if err != nil {
		t.Fatal(err)
	}
	rc1, err := NewRecoveryController(store)
	if err != nil {
		t.Fatal(err)
	}
	gen1, err := rc1.AdvanceGeneration()
	if err != nil {
		t.Fatal(err)
	}
	const reqID uint64 = 9001
	if _, hit, err := rc1.BeginRequest(gen1, reqID, "write", 42, 0, 128); err != nil || hit {
		t.Fatalf("expected fresh request, hit=%v err=%v", hit, err)
	}
	if err := rc1.CompleteRequest(gen1, reqID, 42, 128); err != nil {
		t.Fatal(err)
	}

	// Simulate crash before FUSE reply was written to /dev/fuse; kernel replays reqID.
	rc2, err := NewRecoveryController(store)
	if err != nil {
		t.Fatal(err)
	}
	gen2, err := rc2.AdvanceGeneration()
	if err != nil {
		t.Fatal(err)
	}
	prev, hit, err := rc2.BeginRequest(gen2, reqID, "write", 42, 0, 128)
	if err != nil {
		t.Fatal(err)
	}
	if !hit || prev.ResultSize != 128 || prev.ResultInode != 42 {
		t.Fatalf("expected idempotent cache hit with size=128 inode=42, got hit=%v prev=%+v", hit, prev)
	}
}

func TestStaleGenerationFencing(t *testing.T) {
	store, err := OpenCheckpointStore(t.TempDir(), testScope("tenant-e", "vol-fence", "mnt-1"))
	if err != nil {
		t.Fatal(err)
	}
	rc, err := NewRecoveryController(store)
	if err != nil {
		t.Fatal(err)
	}
	gen1, err := rc.AdvanceGeneration()
	if err != nil {
		t.Fatal(err)
	}
	gen2, err := rc.AdvanceGeneration()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rc.TrackOpen(gen1, 7, uint32(syscall.O_RDWR)); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("expected ErrStaleGeneration for gen1 TrackOpen, got %v", err)
	}
	if err := rc.TrackFsync(gen1, 7); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("expected ErrStaleGeneration for gen1 TrackFsync, got %v", err)
	}
	if _, _, err := rc.BeginRequest(gen1, 1, "write", 7, 0, 4); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("expected ErrStaleGeneration for gen1 BeginRequest, got %v", err)
	}
	if _, err := rc.TrackOpen(gen2, 7, uint32(syscall.O_RDWR)); err != nil {
		t.Fatalf("expected active gen2 to succeed, got %v", err)
	}
}

func TestMultiTenantIsolationAndPathTraversal(t *testing.T) {
	root := t.TempDir()
	for _, bad := range []RecoveryScope{
		{TenantID: "../escape", VolumeID: "v1", MountID: "m1"},
		{TenantID: "t1", VolumeID: "a/b", MountID: "m1"},
		{TenantID: "t1", VolumeID: "v1", MountID: ""},
		{TenantID: "t1", VolumeID: "..", MountID: "m1"},
	} {
		if _, err := OpenCheckpointStore(root, bad); !errors.Is(err, ErrInvalidScope) {
			t.Fatalf("expected ErrInvalidScope for %+v, got %v", bad, err)
		}
	}

	sA, err := OpenCheckpointStore(root, testScope("tenant-alpha", "vol-1", "m1"))
	if err != nil {
		t.Fatal(err)
	}
	sB, err := OpenCheckpointStore(root, testScope("tenant-beta", "vol-1", "m1"))
	if err != nil {
		t.Fatal(err)
	}
	rcA, _ := NewRecoveryController(sA)
	rcB, _ := NewRecoveryController(sB)
	genA, _ := rcA.AdvanceGeneration()
	_, _ = rcB.AdvanceGeneration()
	if _, err := rcA.TrackOpen(genA, 99, uint32(syscall.O_RDWR)); err != nil {
		t.Fatal(err)
	}
	if rcB.ActiveHandleCount() != 0 {
		t.Fatalf("tenant B saw tenant A handles: %d", rcB.ActiveHandleCount())
	}
}

func TestRecoveryConcurrencyRace(t *testing.T) {
	store, err := OpenCheckpointStore(t.TempDir(), testScope("tenant-race", "vol-race", "m1"))
	if err != nil {
		t.Fatal(err)
	}
	rc, err := NewRecoveryController(store, WithSyncCheckpoint(false))
	if err != nil {
		t.Fatal(err)
	}
	gen, err := rc.AdvanceGeneration()
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 50 {
				ino := vfs.InodeID(worker*100 + i + 2)
				hid, err := rc.TrackOpen(gen, ino, uint32(syscall.O_RDWR|syscall.O_TRUNC))
				if err != nil {
					t.Errorf("TrackOpen: %v", err)
					return
				}
				reqID := uint64(worker*1000 + i + 1)
				_, _, _ = rc.BeginRequest(gen, reqID, "write", ino, 0, 64)
				_ = rc.CompleteRequest(gen, reqID, ino, 64)
				_ = rc.TrackFsync(gen, ino)
				_ = rc.TrackRelease(gen, hid)
			}
		}(g)
	}
	wg.Wait()
	if rc.ActiveHandleCount() != 0 {
		t.Fatalf("expected 0 active handles after concurrent release, got %d", rc.ActiveHandleCount())
	}
}

// TestRealSubprocessSIGKILLAndFDHandoff exercises real OS process SIGKILL +
// SCM_RIGHTS file descriptor handoff from Supervisor to two successive worker
// subprocesses, proving the transport FD stays live across daemon SIGKILL.
func TestRealSubprocessSIGKILLAndFDHandoff(t *testing.T) {
	if os.Getenv("ANANKE_TEST_WORKER") == "1" {
		runHandoffWorkerHelper(t)
		return
	}

	// Create a real kernel socketpair simulating the kernel<->daemon transport FD.
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	kernelEnd := os.NewFile(uintptr(fds[0]), "kernel-end")
	defer kernelEnd.Close()

	store, err := OpenCheckpointStore(t.TempDir(), testScope("tenant-sigkill", "vol-sk", "mnt-1"))
	if err != nil {
		t.Fatal(err)
	}
	rc, err := NewRecoveryController(store)
	if err != nil {
		t.Fatal(err)
	}
	sup, err := NewSupervisor(fds[1], filepath.Join(t.TempDir(), "mnt"), rc)
	if err != nil {
		t.Fatal(err)
	}
	defer sup.Close()

	sockPath := filepath.Join(t.TempDir(), "handoff.sock")
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: sockPath, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	startWorker := func() *exec.Cmd {
		cmd := exec.Command(os.Args[0], "-test.run=^TestRealSubprocessSIGKILLAndFDHandoff$")
		cmd.Env = append(os.Environ(), "ANANKE_TEST_WORKER=1", "ANANKE_HANDOFF_SOCK="+sockPath)
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		conn, err := ln.AcceptUnix()
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if _, err := sup.HandoffNextGeneration(conn); err != nil {
			t.Fatal(err)
		}
		return cmd
	}

	// Generation 1 worker receives FD via SCM_RIGHTS and responds to ping.
	w1 := startWorker()
	if _, err := kernelEnd.Write([]byte("ping-1\n")); err != nil {
		t.Fatal(err)
	}
	reply1 := make([]byte, 64)
	_ = kernelEnd.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, err := kernelEnd.Read(reply1)
	if err != nil {
		t.Fatalf("gen1 read failed: %v", err)
	}
	if string(reply1[:n]) != "gen=1:ping-1\n" {
		t.Fatalf("unexpected gen1 reply: %q", reply1[:n])
	}

	// Hard SIGKILL the generation 1 worker!
	if err := syscall.Kill(w1.Process.Pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	_ = w1.Wait()

	// Supervisor still holds primaryFD -> spawn generation 2 worker and hand off FD.
	w2 := startWorker()
	defer func() {
		_ = syscall.Kill(w2.Process.Pid, syscall.SIGKILL)
		_ = w2.Wait()
	}()
	if _, err := kernelEnd.Write([]byte("ping-2\n")); err != nil {
		t.Fatalf("kernel write after SIGKILL failed: %v", err)
	}
	reply2 := make([]byte, 64)
	_ = kernelEnd.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, err = kernelEnd.Read(reply2)
	if err != nil {
		t.Fatalf("gen2 read after SIGKILL failed: %v", err)
	}
	if string(reply2[:n]) != "gen=2:ping-2\n" {
		t.Fatalf("unexpected gen2 reply: %q", reply2[:n])
	}
	if sup.Restarts() != 1 || rc.Generation() != 2 {
		t.Fatalf("expected restarts=1 gen=2, got restarts=%d gen=%d", sup.Restarts(), rc.Generation())
	}
}

func runHandoffWorkerHelper(t *testing.T) {
	sockPath := os.Getenv("ANANKE_HANDOFF_SOCK")
	conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: sockPath, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	fd, meta, err := RecvFD(conn)
	_ = conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	f := os.NewFile(uintptr(fd), "inherited-fuse-fd")
	defer f.Close()
	buf := make([]byte, 128)
	for {
		n, err := f.Read(buf)
		if err != nil {
			return
		}
		resp := fmt.Sprintf("gen=%d:%s", meta.Generation, string(buf[:n]))
		if _, err := f.Write([]byte(resp)); err != nil {
			return
		}
	}
}
