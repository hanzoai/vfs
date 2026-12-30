package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hanzo.ai/vfs/pkg/mount"
)

func TestParseVolumeFlag(t *testing.T) {
	cases := []struct {
		spec        string
		wantName    string
		wantPath    string
		wantBackend string
		wantProfile string
	}{
		{
			spec:        "sql=/run/hanzo/sql.sock:zap+pq://s3-ha.zt:18901/hanzo-vfs/sql?ca=/etc/hanzo/pki/ca.crt&cert=/etc/hanzo/pki/client.crt&key=/etc/hanzo/pki/client.key:direct",
			wantName:    "sql",
			wantPath:    "/run/hanzo/sql.sock",
			wantBackend: "zap+pq://s3-ha.zt:18901/hanzo-vfs/sql?ca=/etc/hanzo/pki/ca.crt&cert=/etc/hanzo/pki/client.crt&key=/etc/hanzo/pki/client.key",
			wantProfile: "direct",
		},
		{
			spec:        "git=/var/lib/hanzo/git:s3+zap://s3-ha.zt:18901/hanzo-vfs/git?ca=/etc/hanzo/pki/ca.crt:writeback",
			wantName:    "git",
			wantPath:    "/var/lib/hanzo/git",
			wantBackend: "s3+zap://s3-ha.zt:18901/hanzo-vfs/git?ca=/etc/hanzo/pki/ca.crt",
			wantProfile: "writeback",
		},
		{
			spec:        "base=/run/hanzo/base.sock:file:///tmp/base-store",
			wantName:    "base",
			wantPath:    "/run/hanzo/base.sock",
			wantBackend: "file:///tmp/base-store",
			wantProfile: "",
		},
		{
			spec:        "kv=/run/hanzo/kv.sock:zap+pq://s3-ha.zt:18901/hanzo-vfs/kv",
			wantName:    "kv",
			wantPath:    "/run/hanzo/kv.sock",
			wantBackend: "zap+pq://s3-ha.zt:18901/hanzo-vfs/kv",
			wantProfile: "",
		},
	}

	for _, tc := range cases {
		vc, err := parseVolumeFlag(tc.spec)
		if err != nil {
			t.Fatalf("parseVolumeFlag(%q): %v", tc.spec, err)
		}
		if vc.Name != tc.wantName || vc.Path != tc.wantPath || vc.Backend != tc.wantBackend || vc.Profile != tc.wantProfile {
			t.Fatalf("parseVolumeFlag(%q) = %+v, want name=%q path=%q backend=%q profile=%q",
				tc.spec, vc, tc.wantName, tc.wantPath, tc.wantBackend, tc.wantProfile)
		}
	}

	badSpecs := []string{
		"noequals",
		"=path:file:///a",
		"sql=nocolon",
		"sql=/run/sql.sock:nobackendscheme",
		"sql=/run/sql.sock:file:///tmp/store:invalidprofile",
	}
	for _, spec := range badSpecs {
		if _, err := parseVolumeFlag(spec); err == nil {
			t.Fatalf("expected parseVolumeFlag(%q) to fail", spec)
		}
	}
}

func TestResolveServePlanConfigAndQuasarEpoch(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "volumes.json")
	cfgJSON := ServeConfig{
		Epoch:      77,
		JournalDir: filepath.Join(dir, "journals"),
		ReadyFile:  filepath.Join(dir, "vfs.ready"),
		Volumes: []VolumeConfig{
			{
				Name:    "sql",
				Path:    filepath.Join(dir, "sql.sock"),
				Backend: "file://" + filepath.Join(dir, "sql-be"),
				Profile: "direct",
			},
			{
				Name:    "git",
				Path:    filepath.Join(dir, "git.sock"),
				Backend: "file://" + filepath.Join(dir, "git-be"),
				Profile: "writeback",
				Epoch:   99,
			},
			{
				Name:     "ro",
				Path:     filepath.Join(dir, "ro.sock"),
				Backend:  "file://" + filepath.Join(dir, "ro-be"),
				ReadOnly: true,
			},
		},
	}
	raw, err := json.Marshal(cfgJSON)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, vols, topRound, err := resolveServePlan(serveSupervisorFlags{
		configPath: cfgPath,
		journalCap: 64 << 20,
	})
	if err != nil {
		t.Fatalf("resolveServePlan: %v", err)
	}
	if topRound != 77 {
		t.Fatalf("topRound = %d, want 77", topRound)
	}
	if cfg.ReadyFile != filepath.Join(dir, "vfs.ready") {
		t.Fatalf("ReadyFile = %q", cfg.ReadyFile)
	}
	if len(vols) != 3 {
		t.Fatalf("len(vols) = %d, want 3", len(vols))
	}

	// sql inherits epoch 77 and direct profile cache slab (128 MiB).
	if vols[0].profile != mount.ProfileDirect || vols[0].round != 77 || vols[0].mode != "socket" || vols[0].cacheBytes != mount.ProfileDirect.Settings().CacheBytes {
		t.Fatalf("sql resolved = %+v", vols[0])
	}
	// git overrides epoch 99 and writeback profile cache slab (512 MiB).
	if vols[1].profile != mount.ProfileWriteback || vols[1].round != 99 || vols[1].cacheBytes != mount.ProfileWriteback.Settings().CacheBytes {
		t.Fatalf("git resolved = %+v", vols[1])
	}
	// ro stays read-only (round 0) with no journal path.
	if vols[2].round != 0 || vols[2].journal != "" {
		t.Fatalf("ro resolved = %+v", vols[2])
	}

	// Conflicting --round and --epoch must fail.
	if _, _, _, err := resolveServePlan(serveSupervisorFlags{
		configPath: cfgPath,
		round:      10,
		epoch:      20,
	}); err == nil {
		t.Fatal("expected conflicting --round and --epoch to fail")
	}

	// Duplicate volume name via --volume must fail.
	if _, _, _, err := resolveServePlan(serveSupervisorFlags{
		configPath: cfgPath,
		volumes:    []string{"sql=/tmp/other.sock:file:///tmp/other:direct"},
	}); err == nil {
		t.Fatal("expected duplicate volume name to fail")
	}
}

func TestMountProfileFlagValidation(t *testing.T) {
	dir := t.TempDir()
	be := "--backend=file://" + filepath.Join(dir, "store")
	key, err := vfsRun(t, "", "keygen")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := vfsRun(t, key, "init", be); err != nil {
		t.Fatal(err)
	}
	if _, err := vfsRun(t, key, "mount", be, "--round=1", "--profile=invalid", filepath.Join(dir, "mnt")); err == nil || !strings.Contains(err.Error(), "unknown profile") {
		t.Fatalf("expected unknown profile error, got %v", err)
	}
}

// fuseInitCall sends a minimal FUSE INIT request over a Unix socket and returns
// the negotiated INIT flags (uint32 at payload offset 12).
func fuseInitCall(t *testing.T, sock string) uint32 {
	t.Helper()
	c, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatalf("dial %s: %v", sock, err)
	}
	defer c.Close()

	ne := binary.NativeEndian
	req := make([]byte, 40+16)
	ne.PutUint32(req[0:], uint32(len(req)))
	ne.PutUint32(req[4:], 26) // FUSE_INIT
	ne.PutUint64(req[8:], 1)  // unique
	ne.PutUint32(req[40:], 7) // major
	ne.PutUint32(req[44:], 38)
	ne.PutUint32(req[48:], 128<<10)
	ne.PutUint32(req[52:], 0xffffffff)
	if _, err := c.Write(req); err != nil {
		t.Fatal(err)
	}
	var hdr [16]byte
	if _, err := io.ReadFull(c, hdr[:]); err != nil {
		t.Fatal(err)
	}
	if errno := int32(ne.Uint32(hdr[4:])); errno != 0 {
		t.Fatalf("FUSE_INIT errno = %d", errno)
	}
	body := make([]byte, ne.Uint32(hdr[0:])-16)
	if _, err := io.ReadFull(c, body); err != nil {
		t.Fatal(err)
	}
	return ne.Uint32(body[12:])
}

func TestServeMultiVolumeSupervisorLifecycle(t *testing.T) {
	dir := t.TempDir()
	key, err := vfsRun(t, "", "keygen")
	if err != nil {
		t.Fatal(err)
	}

	sqlStore := filepath.Join(dir, "sql-store")
	gitStore := filepath.Join(dir, "git-store")
	sqlSock := filepath.Join(dir, "sql.sock")
	gitSock := filepath.Join(dir, "git.sock")
	readyFile := filepath.Join(dir, "run", "vfs.ready")

	// Reserve a free loopback port for --health-addr.
	probeLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	healthAddr := probeLn.Addr().String()
	_ = probeLn.Close()

	cfgPath := filepath.Join(dir, "volumes.json")
	cfg := ServeConfig{
		Epoch:      42,
		JournalDir: filepath.Join(dir, "journals"),
		ReadyFile:  readyFile,
		HealthAddr: healthAddr,
		Volumes: []VolumeConfig{
			{
				Name:       "sql",
				Path:       sqlSock,
				Backend:    "file://" + sqlStore,
				Profile:    "direct",
				AutoCreate: true,
			},
			{
				Name:       "git",
				Path:       gitSock,
				Backend:    "file://" + gitStore,
				Profile:    "writeback",
				AutoCreate: true,
			},
		},
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var out bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, []string{"serve", "--config=" + cfgPath}, strings.NewReader(key), &out)
	}()

	// Wait for ready file to appear.
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("vfs serve exited early: %v (output=%q)", err, out.String())
		default:
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("ready file %s never appeared (output=%q)", readyFile, out.String())
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Verify ready file JSON snapshot.
	readyBytes, err := os.ReadFile(readyFile)
	if err != nil {
		t.Fatal(err)
	}
	var snap readySnapshot
	if err := json.Unmarshal(readyBytes, &snap); err != nil {
		t.Fatalf("parse ready file: %v", err)
	}
	if !snap.Ready || snap.Round != 42 || len(snap.Volumes) != 2 {
		t.Fatalf("unexpected ready snapshot: %+v", snap)
	}

	// Verify HTTP /readyz and /healthz return 200 OK with both volumes.
	resp, err := http.Get("http://" + healthAddr + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /readyz status = %d, want 200", resp.StatusCode)
	}
	var httpSnap readySnapshot
	if err := json.NewDecoder(resp.Body).Decode(&httpSnap); err != nil {
		t.Fatal(err)
	}
	if !httpSnap.Ready || len(httpSnap.Volumes) != 2 {
		t.Fatalf("unexpected /readyz payload: %+v", httpSnap)
	}

	// Verify FUSE profile negotiation on both live sockets:
	// sql (direct) must NOT advertise FUSE_WRITEBACK_CACHE (1<<16);
	// git (writeback) MUST advertise FUSE_WRITEBACK_CACHE (1<<16) and FUSE_PARALLEL_DIROPS (1<<18).
	const fuseWritebackCache = 1 << 16
	const fuseParallelDirops = 1 << 18
	sqlFlags := fuseInitCall(t, sqlSock)
	if sqlFlags&fuseWritebackCache != 0 {
		t.Fatalf("sql (direct) negotiated FUSE_WRITEBACK_CACHE: %#x", sqlFlags)
	}
	gitFlags := fuseInitCall(t, gitSock)
	if gitFlags&fuseWritebackCache == 0 || gitFlags&fuseParallelDirops == 0 {
		t.Fatalf("git (writeback) missing expected flags: %#x", gitFlags)
	}

	// Graceful SIGTERM/context cancel: supervisor must flush, exit cleanly, and remove ready file.
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("vfs serve shutdown error: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("vfs serve did not shut down cleanly")
	}
	if _, err := os.Stat(readyFile); !os.IsNotExist(err) {
		t.Fatalf("ready file %s was not removed on shutdown: %v", readyFile, err)
	}

	// Both stores must be cleanly readable after shutdown (Quasar round 42 committed).
	for _, store := range []string{sqlStore, gitStore} {
		st, err := vfsRun(t, key, "stats", "--backend=file://"+store)
		if err != nil || !strings.Contains(st, "backend:") {
			t.Fatalf("stats on %s after shutdown: %q, %v", store, st, err)
		}
	}
}

func TestServeVolumeFlagCLI(t *testing.T) {
	dir := t.TempDir()
	key, err := vfsRun(t, "", "keygen")
	if err != nil {
		t.Fatal(err)
	}
	bePath := filepath.Join(dir, "kv-store")
	if _, err := vfsRun(t, key, "init", "--backend=file://"+bePath); err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, "kv.sock")
	readyFile := filepath.Join(dir, "kv.ready")

	ctx, cancel := context.WithCancel(context.Background())
	var out bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, []string{
			"serve",
			"--volume", "kv=" + sock + ":file://" + bePath + ":direct",
			"--journal", filepath.Join(dir, "j"),
			"--epoch=7",
			"--ready-file=" + readyFile,
		}, strings.NewReader(key), &out)
	}()

	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("vfs serve --volume exited early: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("ready file never appeared")
		}
		time.Sleep(20 * time.Millisecond)
	}

	if flags := fuseInitCall(t, sock); flags&(1<<16) != 0 {
		t.Fatalf("kv direct profile negotiated writeback: %#x", flags)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("vfs serve --volume shutdown: %v", err)
	}
}
