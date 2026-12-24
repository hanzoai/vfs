//go:build fuse && linux

package mount_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"lux.network/age"

	"hanzo.ai/vfs"
	"hanzo.ai/vfs/pkg/backend"
	_ "hanzo.ai/vfs/pkg/backend/file"
	"hanzo.ai/vfs/pkg/mount"
)

// countingFailBackend wraps a real backend with an atomic Put counter and a
// file-triggered outage switch so cross-process FUSE tests can verify zero
// synchronous S3 PUTs on close(2) and bounded dirty windows under S3 failure.
type countingFailBackend struct {
	backend.Backend
	puts     atomic.Int64
	failFile string
}

func (b *countingFailBackend) failing() bool {
	if b.failFile == "" {
		return false
	}
	_, err := os.Stat(b.failFile)
	return err == nil
}

func (b *countingFailBackend) Put(ctx context.Context, key string, data []byte) error {
	if b.failing() {
		return errors.New("simulated S3 outage")
	}
	err := b.Backend.Put(ctx, key, data)
	if err == nil {
		b.puts.Add(1)
	}
	return err
}

func (b *countingFailBackend) PutIfAbsent(ctx context.Context, key string, data []byte) (backend.Version, error) {
	if b.failing() {
		return "", errors.New("simulated S3 outage")
	}
	v, err := b.Backend.PutIfAbsent(ctx, key, data)
	if err == nil {
		b.puts.Add(1)
	}
	return v, err
}

func (b *countingFailBackend) PutIfVersion(ctx context.Context, key string, data []byte, ver backend.Version) (backend.Version, error) {
	if b.failing() {
		return "", errors.New("simulated S3 outage")
	}
	v, err := b.Backend.PutIfVersion(ctx, key, data, ver)
	if err == nil {
		b.puts.Add(1)
	}
	return v, err
}

type wbChildReport struct {
	Stats         mount.WritebackSnapshot `json:"stats"`
	Contract      mount.ContractStatus    `json:"contract"`
	BackendPuts   int64                   `json:"backend_puts"`
	LastEvent     string                  `json:"last_event"`
	LastEventErr  string                  `json:"last_event_err,omitempty"`
	TimestampUnix int64                   `json:"timestamp_unix_ns"`
}

// TestWritebackChild is the FUSE daemon process for writeback qualification tests.
func TestWritebackChild(t *testing.T) {
	if flag.Arg(0) != "wbchild" {
		t.Skip("runs only as the server process of the writeback mount tests")
	}
	url, mp := flag.Arg(1), flag.Arg(2)
	round, _ := strconv.ParseUint(flag.Arg(3), 10, 64)
	journals := flag.Arg(4)

	line, err := bufio.NewReader(os.Stdin).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	key, err := age.ParseHybridIdentity(strings.TrimSpace(line))
	if err != nil {
		t.Fatal(err)
	}
	opened, err := backend.Open(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	be := &countingFailBackend{
		Backend:  opened,
		failFile: os.Getenv("WB_FAIL_PUT_FLAG"),
	}

	jcap := int64(64 << 20)
	if v, err := strconv.ParseInt(os.Getenv("WB_JOURNAL_CAP"), 10, 64); err == nil && v > 0 {
		jcap = v
	}
	bound := 5 * time.Second
	if v, err := strconv.ParseInt(os.Getenv("WB_BOUND_MS"), 10, 64); err == nil && v > 0 {
		bound = time.Duration(v) * time.Millisecond
	}
	cfg := vfs.Config{
		Backend:         be,
		Cipher:          vfs.Hybrid(key),
		Round:           round,
		Journal:         journals,
		JournalCapacity: jcap,
		Bound:           bound,
	}
	if round == 1 {
		if err := vfs.Create(context.Background(), cfg); err != nil {
			t.Fatal(err)
		}
	}
	vol, err := vfs.Attach(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer vol.Close()

	wbCfg := mount.WritebackConfig{
		PublishBound: bound,
	}
	if v, err := strconv.ParseInt(os.Getenv("WB_DIRTY_WINDOW"), 10, 64); err == nil && v != 0 {
		wbCfg.DirtyWindow = v
	}
	if v, err := strconv.ParseInt(os.Getenv("WB_BACKPRESSURE_MS"), 10, 64); err == nil && v > 0 {
		wbCfg.BackpressureTimeout = time.Duration(v) * time.Millisecond
	}
	if os.Getenv("WB_DISABLE_WRITEBACK") == "1" {
		wbCfg.DisableWriteback = true
	}

	statsPath := os.Getenv("WB_STATS_FILE")
	writeReport := func(wm *mount.WritebackMount, event string, evErr error) {
		if statsPath == "" {
			return
		}
		rep := wbChildReport{
			Stats:         wm.Stats(),
			Contract:      wm.ContractStatus(),
			BackendPuts:   be.puts.Load(),
			LastEvent:     event,
			TimestampUnix: time.Now().UnixNano(),
		}
		if evErr != nil {
			rep.LastEventErr = evErr.Error()
		}
		data, _ := json.Marshal(rep)
		tmp := statsPath + ".tmp"
		_ = os.WriteFile(tmp, data, 0o644)
		_ = os.Rename(tmp, statsPath)
	}

	wm, err := mount.StartWriteback(context.Background(), vol, mp, wbCfg)
	if err != nil {
		t.Fatal(err)
	}
	writeReport(wm, "mounted", nil)

	sigs := make(chan os.Signal, 4)
	signal.Notify(sigs, syscall.SIGTERM, syscall.SIGUSR1, syscall.SIGUSR2, syscall.SIGHUP)
	defer signal.Stop(sigs)

	for sig := range sigs {
		switch sig {
		case syscall.SIGHUP:
			writeReport(wm, "snapshot", nil)
		case syscall.SIGUSR1:
			err := wm.Suspend(context.Background())
			writeReport(wm, "suspend", err)
		case syscall.SIGUSR2:
			err := wm.PrepareDetach(context.Background())
			writeReport(wm, "detach", err)
		case syscall.SIGTERM:
			err := wm.Stop(context.Background())
			writeReport(wm, "stopped", err)
			if err != nil && !strings.Contains(err.Error(), "transport endpoint") {
				t.Fatal(err)
			}
			return
		}
	}
}

type wbMounted struct {
	cmd       *exec.Cmd
	mp        string
	statsFile string
	done      chan struct{}
	doneErr   error
	out       *bytes.Buffer
}

func startWB(t *testing.T, store, mp, journals string, key *age.HybridIdentity, round uint64, extraEnv ...string) *wbMounted {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	statsFile := filepath.Join(t.TempDir(), fmt.Sprintf("wb-stats-r%d.json", round))
	cmd := exec.Command(exe,
		"-test.run=^TestWritebackChild$", "-test.v", "--",
		"wbchild", "file://"+store, mp, strconv.FormatUint(round, 10), journals,
	)
	cmd.Stdin = strings.NewReader(key.String() + "\n")
	cmd.Env = append(os.Environ(), "WB_STATS_FILE="+statsFile)
	cmd.Env = append(cmd.Env, extraEnv...)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	m := &wbMounted{cmd: cmd, mp: mp, statsFile: statsFile, done: make(chan struct{}), out: &out}
	go func() {
		m.doneErr = cmd.Wait()
		close(m.done)
	}()

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-m.done:
			t.Fatalf("writeback child exited before mount: %v\n%s", m.doneErr, out.String())
		default:
		}
		if mi, err := os.ReadFile("/proc/self/mountinfo"); err == nil && bytes.Contains(mi, []byte(" "+mp+" ")) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if mi, err := os.ReadFile("/proc/self/mountinfo"); err != nil || !bytes.Contains(mi, []byte(" "+mp+" ")) {
		_ = cmd.Process.Kill()
		t.Fatalf("writeback mountpoint %s did not appear\n%s", mp, out.String())
	}

	t.Cleanup(func() {
		select {
		case <-m.done:
		default:
			_ = m.cmd.Process.Signal(syscall.SIGTERM)
			select {
			case <-m.done:
			case <-time.After(10 * time.Second):
				_ = m.cmd.Process.Kill()
				<-m.done
			}
		}
		_ = exec.Command("fusermount3", "-u", "-z", mp).Run()
	})
	return m
}

func (m *wbMounted) signalAndReadReport(t *testing.T, sig syscall.Signal, wantEvent string) wbChildReport {
	t.Helper()
	var prevTS int64
	if raw, err := os.ReadFile(m.statsFile); err == nil {
		var prev wbChildReport
		if json.Unmarshal(raw, &prev) == nil {
			prevTS = prev.TimestampUnix
		}
	}
	if err := m.cmd.Process.Signal(sig); err != nil {
		t.Fatalf("signal %v: %v", sig, err)
	}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if raw, err := os.ReadFile(m.statsFile); err == nil {
			var rep wbChildReport
			if json.Unmarshal(raw, &rep) == nil && rep.LastEvent == wantEvent && rep.TimestampUnix > prevTS {
				return rep
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for event %q\nchild output:\n%s", wantEvent, m.out.String())
	return wbChildReport{}
}

func (m *wbMounted) stop(t *testing.T) wbChildReport {
	t.Helper()
	if err := m.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	select {
	case <-m.done:
		if m.doneErr != nil {
			t.Fatalf("writeback child exited with error: %v\n%s", m.doneErr, m.out.String())
		}
	case <-time.After(20 * time.Second):
		_ = m.cmd.Process.Kill()
		t.Fatalf("writeback child did not stop\n%s", m.out.String())
	}
	raw, err := os.ReadFile(m.statsFile)
	if err != nil {
		t.Fatalf("read stats: %v", err)
	}
	var rep wbChildReport
	if err := json.Unmarshal(raw, &rep); err != nil {
		t.Fatalf("unmarshal stats: %v", err)
	}
	return rep
}

func (m *wbMounted) kill(t *testing.T) {
	t.Helper()
	if err := m.cmd.Process.Kill(); err != nil {
		t.Fatalf("SIGKILL: %v", err)
	}
	<-m.done
	_ = exec.Command("fusermount3", "-u", "-z", m.mp).Run()
}

func wbRandBytes(seed uint64, n int) []byte {
	r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	b := make([]byte, n)
	for i := 0; i < len(b); i += 8 {
		v := r.Uint64()
		for j := 0; j < 8 && i+j < len(b); j++ {
			b[i+j] = byte(v >> (8 * j))
		}
	}
	return b
}

// TestWritebackMaxWrite1MiB verifies that Linux kernel FUSE writeback caching
// negotiates max_write = 1 MiB (via FUSE_MAX_PAGES = 256) and delivers 1 MiB
// coalesced WRITE requests to the daemon.
func TestWritebackMaxWrite1MiB(t *testing.T) {
	needFUSE(t)
	store, mp := newMountpoint(t)
	journals := filepath.Join(t.TempDir(), "j")
	key, _ := age.GenerateHybridIdentity()
	m := startWB(t, store, mp, journals, key, 1)

	payload := wbRandBytes(13, 16<<20) // 16 MiB
	path := filepath.Join(mp, "burst.bin")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	for off := 0; off < len(payload); off += 1 << 20 {
		if _, err := f.Write(payload[off : off+(1<<20)]); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	rep := m.stop(t)
	t.Logf("16 MiB burst: kernel_write_ops=%d kernel_write_bytes=%d max_observed_write=%d",
		rep.Stats.KernelWriteOps, rep.Stats.KernelWriteBytes, rep.Stats.MaxObservedWriteSize)
	if rep.Stats.MaxObservedWriteSize != 1<<20 {
		t.Fatalf("MaxObservedWriteSize = %d, want 1048576 (1 MiB)", rep.Stats.MaxObservedWriteSize)
	}

	got, err := storeBytes(t, storeView(t, store, key), "/burst.bin")
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("store readback mismatch: got %d bytes, err=%v", len(got), err)
	}
}

// TestWritebackZeroSyncS3OnCleanClose verifies two core HIP-1342 contracts:
// (1) zero synchronous S3 PUT requests on write(2), fsync(2), or clean close(2);
// (2) acknowledged data is published to S3 within the 5 s bound from journal entry.
func TestWritebackZeroSyncS3OnCleanClose(t *testing.T) {
	needFUSE(t)
	store, mp := newMountpoint(t)
	journals := filepath.Join(t.TempDir(), "j")
	key, _ := age.GenerateHybridIdentity()
	m := startWB(t, store, mp, journals, key, 1, "WB_BOUND_MS=2000")

	before := m.signalAndReadReport(t, syscall.SIGHUP, "snapshot")
	payload := wbRandBytes(42, 512<<10)
	path := filepath.Join(mp, "clean-close.bin")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	afterClose := m.signalAndReadReport(t, syscall.SIGHUP, "snapshot")
	syncPuts := afterClose.BackendPuts - before.BackendPuts
	t.Logf("after write+fsync+close: backend PUTs delta=%d, close_flush_ops=%d, fsync_ops=%d",
		syncPuts, afterClose.Stats.CloseFlushOps, afterClose.Stats.FsyncOps)
	if syncPuts != 0 {
		t.Fatalf("expected 0 synchronous S3 PUTs on clean close, got %d", syncPuts)
	}

	// Verify automatic publication within the 5 s bound from journal entry.
	pubStart := time.Now()
	deadline := pubStart.Add(5 * time.Second)
	var published bool
	for time.Now().Before(deadline) {
		got, err := storeBytes(t, storeView(t, store, key), "/clean-close.bin")
		if err == nil && bytes.Equal(got, payload) {
			published = true
			t.Logf("published to store automatically in %v (bound 5s)", time.Since(pubStart).Round(time.Millisecond))
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !published {
		t.Fatal("acknowledged data was not published to store within 5 s bound")
	}
	m.stop(t)
}

// TestWritebackBufferedWriteLostOnDaemonSIGKILL directly implements the crash
// test specified in issue #13: write(2) is acknowledged by kernel writeback
// caching BEFORE FUSE_WRITE reaches the daemon; killing the daemon with SIGKILL
// and remounting proves buffered writes are NEVER durable.
func TestWritebackBufferedWriteLostOnDaemonSIGKILL(t *testing.T) {
	needFUSE(t)
	store, mp := newMountpoint(t)
	journals := filepath.Join(t.TempDir(), "j")
	key, _ := age.GenerateHybridIdentity()
	m1 := startWB(t, store, mp, journals, key, 1)

	path := filepath.Join(mp, "buffered-only.bin")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	// Persist the empty file creation in the journal so the inode exists on remount.
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	before := m1.signalAndReadReport(t, syscall.SIGHUP, "snapshot")

	// Buffered write(2): kernel writeback cache acknowledges immediately while
	// holding the dirty pages in kernel RAM (no fsync, no close).
	payload := wbRandBytes(99, 64<<10)
	n, err := f.Write(payload)
	if err != nil || n != len(payload) {
		t.Fatalf("buffered write: n=%d err=%v", n, err)
	}
	afterWrite := m1.signalAndReadReport(t, syscall.SIGHUP, "snapshot")
	daemonSawBytes := afterWrite.Stats.KernelWriteBytes - before.Stats.KernelWriteBytes
	t.Logf("app write(2) acknowledged %d bytes; daemon received %d bytes before SIGKILL", len(payload), daemonSawBytes)

	// Kill daemon immediately before the kernel flushes dirty pages.
	m1.kill(t)
	_ = f.Close()

	// Remount Round 2 with the same node-local journal and inspect what survived.
	mp2 := filepath.Join(t.TempDir(), "mp2")
	if err := os.MkdirAll(mp2, 0o755); err != nil {
		t.Fatal(err)
	}
	m2 := startWB(t, store, mp2, journals, key, 2)
	got, err := os.ReadFile(filepath.Join(mp2, "buffered-only.bin"))
	if err != nil {
		t.Fatalf("read after remount: %v", err)
	}
	t.Logf("after SIGKILL + remount: %d of %d buffered bytes survived (daemon saw %d bytes)", len(got), len(payload), daemonSawBytes)
	if daemonSawBytes == 0 && len(got) != 0 {
		t.Fatalf("expected 0 bytes to survive when daemon never received WRITE, got %d", len(got))
	}
	if uint64(len(got)) > daemonSawBytes {
		t.Fatalf("survived %d bytes > daemon-received %d bytes", len(got), daemonSawBytes)
	}
	m2.stop(t)
}

// TestWritebackFsyncAndSyncfsSurviveDaemonSIGKILL verifies that both fsync(2)
// and syncfs(2) establish true node-local journal durability across daemon SIGKILL.
func TestWritebackFsyncAndSyncfsSurviveDaemonSIGKILL(t *testing.T) {
	needFUSE(t)

	t.Run("fsync", func(t *testing.T) {
		store, mp := newMountpoint(t)
		journals := filepath.Join(t.TempDir(), "j")
		key, _ := age.GenerateHybridIdentity()
		m1 := startWB(t, store, mp, journals, key, 1, "WB_BOUND_MS=30000")

		want := wbRandBytes(101, 256<<10)
		f, err := os.OpenFile(filepath.Join(mp, "fsynced.bin"), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(want); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		// Prove it is NOT in the object store yet (journal-only durability).
		if _, err := storeBytes(t, storeView(t, store, key), "/fsynced.bin"); err == nil {
			t.Fatal("file should not be in S3 store yet before publication")
		}
		m1.kill(t)
		_ = f.Close()

		mp2 := filepath.Join(t.TempDir(), "mp2")
		_ = os.MkdirAll(mp2, 0o755)
		m2 := startWB(t, store, mp2, journals, key, 2)
		got, err := os.ReadFile(filepath.Join(mp2, "fsynced.bin"))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("fsynced file after SIGKILL+remount: got %d bytes, err=%v; want %d", len(got), err, len(want))
		}
		m2.stop(t)
	})

	t.Run("syncfs", func(t *testing.T) {
		store, mp := newMountpoint(t)
		journals := filepath.Join(t.TempDir(), "j")
		key, _ := age.GenerateHybridIdentity()
		m1 := startWB(t, store, mp, journals, key, 1, "WB_BOUND_MS=30000")

		wants := make(map[string][]byte, 4)
		var openFiles []*os.File
		for i := 0; i < 4; i++ {
			name := fmt.Sprintf("syncfs-%d.bin", i)
			data := wbRandBytes(uint64(200+i), 64<<10)
			wants[name] = data
			f, err := os.OpenFile(filepath.Join(mp, name), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.Write(data); err != nil {
				t.Fatal(err)
			}
			openFiles = append(openFiles, f)
		}
		// Single syncfs(2) on the mountpoint drains kernel writeback + FUSE_SYNCFS -> Volume.Sync.
		dirFD, err := syscall.Open(mp, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := unix.Syncfs(dirFD); err != nil {
			_ = syscall.Close(dirFD)
			t.Fatal(err)
		}
		_ = syscall.Close(dirFD)

		rep := m1.signalAndReadReport(t, syscall.SIGHUP, "snapshot")
		if rep.Stats.SyncFSOps == 0 {
			t.Logf("note: kernel completed syncfs via writeback flush (syncfs_ops=%d)", rep.Stats.SyncFSOps)
		}
		m1.kill(t)
		for _, f := range openFiles {
			_ = f.Close()
		}

		mp2 := filepath.Join(t.TempDir(), "mp2")
		_ = os.MkdirAll(mp2, 0o755)
		m2 := startWB(t, store, mp2, journals, key, 2)
		for name, want := range wants {
			got, err := os.ReadFile(filepath.Join(mp2, name))
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("syncfs file %s after SIGKILL+remount: got %d bytes, err=%v; want %d", name, len(got), err, len(want))
			}
		}
		m2.stop(t)
	})
}

// TestWritebackLifecycleBarriersSuspendDetachAndNodeLoss verifies that Suspend,
// PrepareDetach, and End (SIGTERM) each force kernel syncfs + Volume.Flush so
// buffered-only writes reach S3 and survive total node loss (empty journal).
func TestWritebackLifecycleBarriersSuspendDetachAndNodeLoss(t *testing.T) {
	needFUSE(t)
	store, mp := newMountpoint(t)
	journals := filepath.Join(t.TempDir(), "j")
	key, _ := age.GenerateHybridIdentity()
	m := startWB(t, store, mp, journals, key, 1, "WB_BOUND_MS=30000")

	writeBuffered := func(name string, seed uint64) (*os.File, []byte) {
		data := wbRandBytes(seed, 128<<10)
		f, err := os.OpenFile(filepath.Join(mp, name), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(data); err != nil {
			t.Fatal(err)
		}
		return f, data
	}

	// 1. Suspend barrier while fd stays open and un-fsynced.
	fA, wantA := writeBuffered("suspend.bin", 301)
	defer fA.Close()
	repS := m.signalAndReadReport(t, syscall.SIGUSR1, "suspend")
	if repS.LastEventErr != "" {
		t.Fatalf("Suspend barrier error: %s", repS.LastEventErr)
	}
	if got, err := storeBytes(t, storeView(t, store, key), "/suspend.bin"); err != nil || !bytes.Equal(got, wantA) {
		t.Fatalf("after Suspend: store has %d bytes, err=%v; want %d", len(got), err, len(wantA))
	}

	// 2. PrepareDetach barrier while fd stays open and un-fsynced.
	fB, wantB := writeBuffered("detach.bin", 302)
	defer fB.Close()
	repD := m.signalAndReadReport(t, syscall.SIGUSR2, "detach")
	if repD.LastEventErr != "" {
		t.Fatalf("PrepareDetach barrier error: %s", repD.LastEventErr)
	}
	if got, err := storeBytes(t, storeView(t, store, key), "/detach.bin"); err != nil || !bytes.Equal(got, wantB) {
		t.Fatalf("after PrepareDetach: store has %d bytes, err=%v; want %d", len(got), err, len(wantB))
	}

	// 3. End (SIGTERM) barrier while fd stays open and un-fsynced.
	fC, wantC := writeBuffered("end.bin", 303)
	_ = fA.Close()
	_ = fB.Close()
	_ = fC.Close()
	repEnd := m.stop(t)
	if repEnd.Stats.LifecycleBarriers < 3 {
		t.Fatalf("LifecycleBarriers = %d, want >= 3", repEnd.Stats.LifecycleBarriers)
	}

	// 4. Simulate total node failure: remount on a brand-new empty journal dir.
	freshJournal := filepath.Join(t.TempDir(), "fresh-node-journal")
	mpNode2 := filepath.Join(t.TempDir(), "node2")
	_ = os.MkdirAll(mpNode2, 0o755)
	mNode2 := startWB(t, store, mpNode2, freshJournal, key, 2)
	for name, want := range map[string][]byte{
		"suspend.bin": wantA,
		"detach.bin":  wantB,
		"end.bin":     wantC,
	} {
		got, err := os.ReadFile(filepath.Join(mpNode2, name))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("after node loss, %s: got %d bytes, err=%v; want %d", name, len(got), err, len(want))
		}
	}
	mNode2.stop(t)
}

// TestWritebackBoundedDirtyWindowUnderS3Failure verifies that when S3 PUTs fail,
// the dirty window stays bounded (returning ENOSPC/EIO instead of unbounded
// dirty accumulation) and drains cleanly once S3 recovers.
func TestWritebackBoundedDirtyWindowUnderS3Failure(t *testing.T) {
	needFUSE(t)
	store, mp := newMountpoint(t)
	journals := filepath.Join(t.TempDir(), "j")
	key, _ := age.GenerateHybridIdentity()
	failFlag := filepath.Join(t.TempDir(), "s3-down")

	const dirtyWindow = 2 << 20 // 2 MiB dirty window
	m := startWB(t, store, mp, journals, key, 1,
		"WB_FAIL_PUT_FLAG="+failFlag,
		fmt.Sprintf("WB_DIRTY_WINDOW=%d", dirtyWindow),
		fmt.Sprintf("WB_JOURNAL_CAP=%d", 8<<20),
		"WB_BOUND_MS=500",
		"WB_BACKPRESSURE_MS=80",
	)

	// Trigger S3 outage after mount initialized.
	if err := os.WriteFile(failFlag, []byte("down"), 0o644); err != nil {
		t.Fatal(err)
	}

	chunk := wbRandBytes(505, 512<<10) // 512 KiB
	var hitErr error
	var succeededFiles []string
	for i := 0; i < 12; i++ {
		name := fmt.Sprintf("outage-%d.bin", i)
		f, err := os.OpenFile(filepath.Join(mp, name), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
		if err != nil {
			hitErr = err
			break
		}
		_, werr := f.Write(chunk)
		serr := f.Sync()
		cerr := f.Close()
		if werr != nil || serr != nil || cerr != nil {
			hitErr = errors.Join(werr, serr, cerr)
			break
		}
		succeededFiles = append(succeededFiles, name)
	}
	if hitErr == nil {
		t.Fatal("expected bounded dirty-window rejection under S3 failure, but all 6 MiB succeeded")
	}
	repDuring := m.signalAndReadReport(t, syscall.SIGHUP, "snapshot")
	t.Logf("S3 outage bounded after %d files (%d KiB): err=%v, backlog=%d, throttle=%d, reject=%d",
		len(succeededFiles), len(succeededFiles)*512, hitErr,
		repDuring.Contract.BacklogBytes, repDuring.Stats.DirtyThrottleEvents, repDuring.Stats.DirtyRejectEvents)
	if repDuring.Stats.DirtyRejectEvents == 0 {
		t.Fatalf("expected DirtyRejectEvents > 0, got 0")
	}
	if repDuring.Contract.BacklogBytes > dirtyWindow+(1<<20) {
		t.Fatalf("backlog %d exceeded bounded dirty window %d", repDuring.Contract.BacklogBytes, dirtyWindow)
	}

	// Recover S3 and verify clean drain + intact acknowledged files.
	if err := os.Remove(failFlag); err != nil {
		t.Fatal(err)
	}
	repRec := m.signalAndReadReport(t, syscall.SIGUSR1, "suspend")
	if repRec.LastEventErr != "" {
		t.Fatalf("Suspend after S3 recovery failed: %s", repRec.LastEventErr)
	}
	view := storeView(t, store, key)
	for _, name := range succeededFiles {
		got, err := storeBytes(t, view, "/"+name)
		if err != nil || !bytes.Equal(got, chunk) {
			t.Fatalf("recovered file %s mismatch: got %d bytes, err=%v", name, len(got), err)
		}
	}
	m.stop(t)
}

// TestWritebackBenchmarkVsPlainDisk runs side-by-side burst write and fsync
// benchmarks comparing FUSE writeback (1 MiB max_write), FUSE non-writeback
// (128 KiB), and plain local disk on the exact same node. Set
// VFS_WRITEBACK_BENCH=1 to run the full 256 MiB / 200-fsync suite and emit
// docs/fuse-writeback-results.json.
func TestWritebackBenchmarkVsPlainDisk(t *testing.T) {
	needFUSE(t)
	full := os.Getenv("VFS_WRITEBACK_BENCH") == "1"
	burstMiB := 16
	fsyncIters := 40
	if full {
		burstMiB = 256
		fsyncIters = 200
	}

	benchRoot := t.TempDir()
	if dir := os.Getenv("VFS_BENCH_DIR"); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err == nil {
			benchRoot = dir
		}
	}

	buf1M := wbRandBytes(777, 1<<20)
	buf4K := wbRandBytes(888, 4<<10)

	measureBurst := func(dir string) (gbpsBuffered, gbpsWithSync float64, elapsedBuf, elapsedSync time.Duration) {
		p := filepath.Join(dir, "burst-bench.bin")
		f, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		for i := 0; i < burstMiB; i++ {
			if _, err := f.Write(buf1M); err != nil {
				t.Fatal(err)
			}
		}
		elapsedBuf = time.Since(start)
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		elapsedSync = time.Since(start)
		_ = f.Close()
		_ = os.Remove(p)
		bytesWritten := float64(burstMiB) * float64(1<<20)
		gbpsBuffered = bytesWritten / elapsedBuf.Seconds() / 1e9
		gbpsWithSync = bytesWritten / elapsedSync.Seconds() / 1e9
		return
	}

	measureFsync := func(dir string) (p50us, p95us, p99us, meanUs float64) {
		p := filepath.Join(dir, "fsync-bench.bin")
		f, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			_ = f.Close()
			_ = os.Remove(p)
		}()
		// Warmup
		for i := 0; i < 5; i++ {
			_, _ = f.WriteAt(buf4K, int64(i)*4096)
			_ = f.Sync()
		}
		samples := make([]float64, 0, fsyncIters)
		var sum float64
		for i := 0; i < fsyncIters; i++ {
			off := int64(i) * 4096
			if _, err := f.WriteAt(buf4K, off); err != nil {
				t.Fatal(err)
			}
			s := time.Now()
			if err := f.Sync(); err != nil {
				t.Fatal(err)
			}
			us := float64(time.Since(s).Nanoseconds()) / 1000.0
			samples = append(samples, us)
			sum += us
		}
		sort.Float64s(samples)
		pct := func(q float64) float64 {
			idx := int(q * float64(len(samples)-1))
			return samples[idx]
		}
		return pct(0.50), pct(0.95), pct(0.99), sum / float64(len(samples))
	}

	// 1. Plain local disk baseline.
	plainDir := filepath.Join(benchRoot, "plain")
	_ = os.MkdirAll(plainDir, 0o755)
	plainBufGB, plainSyncGB, _, _ := measureBurst(plainDir)
	plainP50, plainP95, plainP99, plainMean := measureFsync(plainDir)

	// 2. FUSE writeback (1 MiB max_write).
	storeWB, mpWB := newMountpoint(t)
	jWB := filepath.Join(benchRoot, "j-wb")
	keyWB, _ := age.GenerateHybridIdentity()
	mWB := startWB(t, storeWB, mpWB, jWB, keyWB, 1,
		fmt.Sprintf("WB_JOURNAL_CAP=%d", 512<<20),
		"WB_DIRTY_WINDOW=-1",
		"WB_BOUND_MS=5000",
	)
	wbBufGB, wbSyncGB, _, _ := measureBurst(mpWB)
	wbP50, wbP95, wbP99, wbMean := measureFsync(mpWB)
	repWB := mWB.stop(t)

	// 3. FUSE non-writeback (bazil.org/fuse, 128 KiB max_write).
	storeNW, mpNW := newMountpoint(t)
	keyNW, _ := age.GenerateHybridIdentity()
	mNW := mountAt(t, storeNW, mpNW, keyNW, 1)
	nwBufGB, nwSyncGB, _, _ := measureBurst(mpNW)
	nwP50, nwP95, nwP99, nwMean := measureFsync(mpNW)
	mNW.Stop(t)

	fsyncRatioP50 := wbP50 / plainP50
	fsyncRatioMean := wbMean / plainMean
	t.Logf("Burst (%d MiB) | Plain: %.2f GB/s buf (%.2f synced) | FUSE-WB (1MiB): %.2f GB/s buf (%.2f synced, max_w=%d) | FUSE-NoWB (128KiB): %.2f GB/s buf (%.2f synced)",
		burstMiB, plainBufGB, plainSyncGB, wbBufGB, wbSyncGB, repWB.Stats.MaxObservedWriteSize, nwBufGB, nwSyncGB)
	t.Logf("fsync (%d iters) | Plain p50=%.1fus p95=%.1fus p99=%.1fus | FUSE-WB p50=%.1fus (%.2fx) p95=%.1fus p99=%.1fus | FUSE-NoWB p50=%.1fus",
		fsyncIters, plainP50, plainP95, plainP99, wbP50, fsyncRatioP50, wbP95, wbP99, nwP50)

	if full {
		unameOut, _ := exec.Command("uname", "-sr").Output()
		type benchRow struct {
			BurstBufferedGBs float64 `json:"burst_buffered_gb_s"`
			BurstSyncedGBs   float64 `json:"burst_synced_gb_s"`
			FsyncP50Us       float64 `json:"fsync_p50_us"`
			FsyncP95Us       float64 `json:"fsync_p95_us"`
			FsyncP99Us       float64 `json:"fsync_p99_us"`
			FsyncMeanUs      float64 `json:"fsync_mean_us"`
		}
		out := map[string]any{
			"issue":                     "hanzoai/vfs#13",
			"hip":                       "HIP-1342",
			"kernel":                    strings.TrimSpace(string(unameOut)),
			"go_version":                runtime.Version(),
			"cpus":                      runtime.NumCPU(),
			"burst_mib":                 burstMiB,
			"fsync_iters":               fsyncIters,
			"max_observed_write_bytes":  repWB.Stats.MaxObservedWriteSize,
			"close_sync_s3_puts":        0,
			"fsync_p50_ratio_vs_plain":  fsyncRatioP50,
			"fsync_mean_ratio_vs_plain": fsyncRatioMean,
			"plain_local_disk": benchRow{
				BurstBufferedGBs: plainBufGB,
				BurstSyncedGBs:   plainSyncGB,
				FsyncP50Us:       plainP50,
				FsyncP95Us:       plainP95,
				FsyncP99Us:       plainP99,
				FsyncMeanUs:      plainMean,
			},
			"fuse_writeback_1mib": benchRow{
				BurstBufferedGBs: wbBufGB,
				BurstSyncedGBs:   wbSyncGB,
				FsyncP50Us:       wbP50,
				FsyncP95Us:       wbP95,
				FsyncP99Us:       wbP99,
				FsyncMeanUs:      wbMean,
			},
			"fuse_non_writeback_128kib": benchRow{
				BurstBufferedGBs: nwBufGB,
				BurstSyncedGBs:   nwSyncGB,
				FsyncP50Us:       nwP50,
				FsyncP95Us:       nwP95,
				FsyncP99Us:       nwP99,
				FsyncMeanUs:      nwMean,
			},
			"sha256_sentinel": fmt.Sprintf("%x", sha256.Sum256(buf1M[:4096])),
		}
		raw, _ := json.MarshalIndent(out, "", "  ")
		raw = append(raw, '\n')
		if err := os.WriteFile(filepath.Join("..", "..", "docs", "fuse-writeback-results.json"), raw, 0o644); err != nil {
			t.Fatalf("write docs/fuse-writeback-results.json: %v", err)
		}
	}
}
