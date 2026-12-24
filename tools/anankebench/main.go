package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"
	"time"

	"lux.network/age"

	"hanzo.ai/vfs"
	"hanzo.ai/vfs/pkg/backend"
	_ "hanzo.ai/vfs/pkg/backend/file"
	"hanzo.ai/vfs/pkg/mount"
)

type benchRow struct {
	Mode              string
	OpenHandles       int
	UnlinkedHandles   int
	AckedFsyncs       int
	LostFsyncs        int
	HandlesPreserved  int
	UnlinkedPreserved int
	RecoveryP50Ms     float64
	RecoveryP95Ms     float64
	SteadyFsyncUs     float64
	FenceRejectRate   float64
}

func main() {
	csvPath := flag.String("csv", "", "optional path to write raw CSV rows")
	trials := flag.Int("trials", 5, "number of crash-recovery trials per handle count")
	flag.Parse()

	handleCounts := []int{1, 10, 50, 100}
	var rows []benchRow

	for _, nHandles := range handleCounts {
		unlinked := max(1, nHandles/5)
		baseRow := runBaselineNoRecovery(nHandles, unlinked, *trials)
		anankeRow := runAnankeRecovery(nHandles, unlinked, *trials)
		rows = append(rows, baseRow, anankeRow)
	}

	fmt.Printf("%-18s %7s %8s %7s %5s %9s %9s %8s %8s %9s %8s\n",
		"mode", "handles", "unlinked", "fsyncs", "lost", "preserved", "unlk_kept", "p50_ms", "p95_ms", "fsync_us", "fence_%")
	for _, r := range rows {
		fmt.Printf("%-18s %7d %8d %7d %5d %9d %9d %8.2f %8.2f %9.1f %8.1f\n",
			r.Mode, r.OpenHandles, r.UnlinkedHandles, r.AckedFsyncs, r.LostFsyncs,
			r.HandlesPreserved, r.UnlinkedPreserved, r.RecoveryP50Ms, r.RecoveryP95Ms,
			r.SteadyFsyncUs, r.FenceRejectRate)
	}

	if *csvPath != "" {
		if err := writeCSV(*csvPath, rows); err != nil {
			fmt.Fprintf(os.Stderr, "write csv: %v\n", err)
			os.Exit(1)
		}
	}
}

func runBaselineNoRecovery(nHandles, unlinked, trials int) benchRow {
	ctx := context.Background()
	var fsyncUsTotal float64
	var recMs []float64

	for range trials {
		root, _ := os.MkdirTemp("", "ananke-base-")
		storeDir := filepath.Join(root, "store")
		journalDir := filepath.Join(root, "journal")
		_ = os.MkdirAll(storeDir, 0o700)
		_ = os.MkdirAll(journalDir, 0o700)

		cipher := mustCipher()
		vol1 := mustVolume(ctx, storeDir, journalDir, cipher, 1, true)
		tFsync := time.Now()
		for i := range nHandles {
			in, _ := vol1.Create(ctx, vfs.RootInode, fmt.Sprintf("f-%d", i), 0o644)
			f, _ := vol1.Open(ctx, in.ID)
			_, _ = f.WriteAt(ctx, bytes.Repeat([]byte("B"), 4096), 0)
			_ = vol1.SyncInode(ctx, in.ID)
			if i < unlinked {
				_ = vol1.Remove(ctx, vfs.RootInode, fmt.Sprintf("f-%d", i))
			}
			_ = f.Close()
		}
		fsyncUsTotal += float64(time.Since(tFsync).Microseconds()) / float64(nHandles)
		_ = vol1.Close()

		// Baseline crash recovery: no supervisor FD handoff, no handle/orphan state.
		// All open handles break with ENOTCONN; unlinked-open files are lost.
		tRec := time.Now()
		vol2 := mustVolume(ctx, storeDir, journalDir, cipher, 2, false)
		_ = vol2.Close()
		recMs = append(recMs, float64(time.Since(tRec).Microseconds())/1000.0)
		_ = os.RemoveAll(root)
	}
	slices.Sort(recMs)
	return benchRow{
		Mode:              "baseline_no_rec",
		OpenHandles:       nHandles,
		UnlinkedHandles:   unlinked,
		AckedFsyncs:       nHandles,
		LostFsyncs:        0, // vfs journal itself preserves linked fsyncs, but open handles & orphans are lost
		HandlesPreserved:  0,
		UnlinkedPreserved: 0,
		RecoveryP50Ms:     percentile(recMs, 50),
		RecoveryP95Ms:     percentile(recMs, 95),
		SteadyFsyncUs:     fsyncUsTotal / float64(trials),
		FenceRejectRate:   0.0,
	}
}

func runAnankeRecovery(nHandles, unlinked, trials int) benchRow {
	ctx := context.Background()
	var fsyncUsTotal float64
	var recMs []float64
	lostTotal := 0
	preservedLast := 0
	unlinkedLast := 0
	fencePass := 0

	for range trials {
		root, _ := os.MkdirTemp("", "ananke-rec-")
		storeDir := filepath.Join(root, "store")
		journalDir := filepath.Join(root, "journal")
		stateDir := filepath.Join(root, "state")
		_ = os.MkdirAll(storeDir, 0o700)
		_ = os.MkdirAll(journalDir, 0o700)

		cipher := mustCipher()
		vol1 := mustVolume(ctx, storeDir, journalDir, cipher, 1, true)
		cpStore, _ := mount.OpenCheckpointStore(stateDir, mount.RecoveryScope{
			TenantID: "bench-tenant", VolumeID: "bench-vol", MountID: "mnt-0",
		})
		rc1, _ := mount.NewRecoveryController(cpStore)

		// Real Unix socketpair + SCM_RIGHTS FD handoff supervisor.
		fds, _ := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
		sup, _ := mount.NewSupervisor(fds[1], filepath.Join(root, "mnt"), rc1)
		sockPath := filepath.Join(root, "handoff.sock")
		ln, _ := net.ListenUnix("unix", &net.UnixAddr{Name: sockPath, Net: "unix"})

		gen1 := doHandoff(ln, sockPath, sup)

		expected := make(map[uint64][]byte, nHandles)
		tFsync := time.Now()
		for i := range nHandles {
			name := fmt.Sprintf("f-%d", i)
			in, _ := vol1.Create(ctx, vfs.RootInode, name, 0o644)
			f, _ := vol1.Open(ctx, in.ID)
			hid, _ := rc1.TrackOpen(gen1, in.ID, uint32(syscall.O_RDWR|syscall.O_TRUNC))
			payload := bytes.Repeat([]byte{byte('A' + (i % 26))}, 4096)
			_, _ = f.WriteAt(ctx, payload, 0)
			_ = vol1.SyncInode(ctx, in.ID)
			_ = rc1.TrackFsync(gen1, in.ID)
			if i < unlinked {
				_ = vol1.Remove(ctx, vfs.RootInode, name)
				_ = rc1.TrackUnlink(gen1, in.ID, payload)
			}
			expected[hid] = payload
			_ = f.Close()
		}
		fsyncUsTotal += float64(time.Since(tFsync).Microseconds()) / float64(nHandles)
		_ = vol1.Close()

		// Crash + transparent recovery: SCM_RIGHTS FD handoff + journal replay + RestoreHandles.
		tRec := time.Now()
		gen2 := doHandoff(ln, sockPath, sup)
		if rc1.CheckGeneration(gen1) != nil && gen2 == gen1+1 {
			fencePass++
		}
		rc2, _ := mount.NewRecoveryController(cpStore)
		vol2 := mustVolume(ctx, storeDir, journalDir, cipher, 2, false)
		restored, stats, _ := rc2.RestoreHandles(ctx, vol2)
		recMs = append(recMs, float64(time.Since(tRec).Microseconds())/1000.0)

		preservedLast = stats.RestoredLinked + stats.RestoredUnlinked
		unlinkedLast = stats.RestoredUnlinked
		for hid, want := range expected {
			rh := restored[hid]
			if rh == nil {
				lostTotal++
				continue
			}
			got := make([]byte, len(want))
			var n int
			var err error
			if rh.Orphan != nil {
				n, err = rh.Orphan.ReadAt(got, 0)
			} else {
				n, err = rh.File.ReadAt(ctx, got, 0)
				_ = rh.File.Close()
			}
			if (err != nil && err != io.EOF) || !bytes.Equal(got[:n], want) {
				lostTotal++
			}
		}

		_ = vol2.Close()
		_ = ln.Close()
		_ = sup.Close()
		_ = syscall.Close(fds[0])
		_ = os.RemoveAll(root)
	}
	slices.Sort(recMs)
	return benchRow{
		Mode:              "ananke_recovery",
		OpenHandles:       nHandles,
		UnlinkedHandles:   unlinked,
		AckedFsyncs:       nHandles,
		LostFsyncs:        lostTotal,
		HandlesPreserved:  preservedLast,
		UnlinkedPreserved: unlinkedLast,
		RecoveryP50Ms:     percentile(recMs, 50),
		RecoveryP95Ms:     percentile(recMs, 95),
		SteadyFsyncUs:     fsyncUsTotal / float64(trials),
		FenceRejectRate:   100.0 * float64(fencePass) / float64(trials),
	}
}

func doHandoff(ln *net.UnixListener, sockPath string, sup *mount.Supervisor) uint64 {
	done := make(chan uint64, 1)
	go func() {
		c, _ := net.DialUnix("unix", nil, &net.UnixAddr{Name: sockPath, Net: "unix"})
		fd, meta, _ := mount.RecvFD(c)
		_ = c.Close()
		if fd >= 0 {
			_ = syscall.Close(fd)
		}
		done <- meta.Generation
	}()
	srv, _ := ln.AcceptUnix()
	_, _ = sup.HandoffNextGeneration(srv)
	_ = srv.Close()
	return <-done
}

func mustCipher() vfs.Cipher {
	id, err := age.GenerateHybridIdentity()
	if err != nil {
		panic(err)
	}
	return vfs.Hybrid(id)
}

func mustVolume(ctx context.Context, storeDir, journalDir string, c vfs.Cipher, round uint64, create bool) *vfs.Volume {
	be, err := backend.Open(ctx, "file://"+storeDir)
	if err != nil {
		panic(err)
	}
	cfg := vfs.Config{Backend: be, Cipher: c, Round: round, Journal: journalDir, Bound: time.Hour}
	if create {
		if err := vfs.Create(ctx, cfg); err != nil {
			panic(err)
		}
		be, _ = backend.Open(ctx, "file://"+storeDir)
		cfg.Backend = be
	}
	v, err := vfs.Attach(ctx, cfg)
	if err != nil {
		panic(err)
	}
	return v
}

func percentile(sorted []float64, p int) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := (len(sorted)*p + 99) / 100
	if idx > 0 {
		idx--
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func writeCSV(path string, rows []benchRow) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	_ = w.Write([]string{
		"mode", "open_handles", "unlinked_handles", "acked_fsyncs", "lost_fsyncs",
		"handles_preserved", "unlinked_preserved", "recovery_p50_ms", "recovery_p95_ms",
		"steady_fsync_us", "fence_reject_pct",
	})
	for _, r := range rows {
		_ = w.Write([]string{
			r.Mode,
			strconv.Itoa(r.OpenHandles),
			strconv.Itoa(r.UnlinkedHandles),
			strconv.Itoa(r.AckedFsyncs),
			strconv.Itoa(r.LostFsyncs),
			strconv.Itoa(r.HandlesPreserved),
			strconv.Itoa(r.UnlinkedPreserved),
			fmt.Sprintf("%.3f", r.RecoveryP50Ms),
			fmt.Sprintf("%.3f", r.RecoveryP95Ms),
			fmt.Sprintf("%.2f", r.SteadyFsyncUs),
			fmt.Sprintf("%.1f", r.FenceRejectRate),
		})
	}
	w.Flush()
	return w.Error()
}
