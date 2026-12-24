// Copyright 2025 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package cetofs

import (
	"bytes"
	"context"
		"encoding/csv"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"lux.network/age"

	"hanzo.ai/vfs"
	"hanzo.ai/vfs/pkg/backend"
	_ "hanzo.ai/vfs/pkg/backend/file"
)

// Mode identifies one measurement configuration in the CETOFS audit.
type Mode string

const (
	ModePlainNVMe   Mode = "plain-nvme"
	ModeVFSBaseline Mode = "vfs-baseline"
	ModeVFSCETOFS   Mode = "vfs-cetofs"
)

// WorkloadRow holds measured boundary request counts and latencies for one
// (workload, mode) pair.
type WorkloadRow struct {
	Workload string
	Mode     Mode
	AppOps   int64
	Elapsed  time.Duration

	Boundary BoundarySnapshot
	Store    StoreSnapshot
}

// BoundaryPerAppOp returns FUSE/VFS -> Volume requests per application operation.
func (r WorkloadRow) BoundaryPerAppOp() float64 {
	if r.AppOps == 0 {
		return 0
	}
	return float64(r.Boundary.TotalOps()) / float64(r.AppOps)
}

// StorePerAppOp returns Volume -> Store requests per application operation.
func (r WorkloadRow) StorePerAppOp() float64 {
	if r.AppOps == 0 {
		return 0
	}
	return float64(r.Store.TotalOps()) / float64(r.AppOps)
}

// BenchConfig tunes workload sizes so unit tests can run fast while the CLI
// runs the full 5,000-file checkout and multi-chunk suites.
type BenchConfig struct {
	CheckoutDirs        int
	CheckoutFilesPerDir int
	NPMModules          int
	GoPackages          int
	LargeAssetBytes     int
}

// DefaultBenchConfig matches issue #44 (5,000-file checkout + multi-chunk assets).
func DefaultBenchConfig() BenchConfig {
	return BenchConfig{
		CheckoutDirs:        50,
		CheckoutFilesPerDir: 100, // 50 * 100 = 5,000 files
		NPMModules:          120,
		GoPackages:          24,
		LargeAssetBytes:     3 << 20, // 3 MiB (~5-6 FastCDC chunks per asset)
	}
}

func deterministicPayload(size int, seed byte) []byte {
	buf := make([]byte, size)
	x := uint32(seed)*2654435761 + 17
	for i := 0; i < size; i++ {
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		buf[i] = byte(x)
	}
	return buf
}

// RunAllWorkloads executes all four issue #44 workloads across plain-nvme,
// vfs-baseline, and vfs-cetofs in a fresh temporary directory.
func RunAllWorkloads(ctx context.Context, cfg BenchConfig) ([]WorkloadRow, error) {
	workloads := []string{"npm-ci", "checkout-5000", "git-status", "go-build"}
	modes := []Mode{ModePlainNVMe, ModeVFSBaseline, ModeVFSCETOFS}
	var rows []WorkloadRow
	for _, w := range workloads {
		for _, m := range modes {
			row, err := RunWorkload(ctx, w, m, cfg)
			if err != nil {
				return nil, fmt.Errorf("%s (%s): %w", w, m, err)
			}
			rows = append(rows, row)
		}
	}
	return rows, nil
}

// RunWorkload executes a single workload in the requested mode.
func RunWorkload(ctx context.Context, workload string, mode Mode, cfg BenchConfig) (WorkloadRow, error) {
	if mode == ModePlainNVMe {
		return runPlainNVMe(workload, cfg)
	}
	return runVFSWorkload(ctx, workload, mode, cfg)
}

func newCipher() (vfs.Cipher, error) {
	id, err := age.GenerateHybridIdentity()
	if err != nil {
		return nil, err
	}
	return vfs.Hybrid(id), nil
}

type vfsHarness struct {
	rootDir  string
	storeDir string
	jrnDir   string
	cipher   vfs.Cipher
	cetofs   bool
	be       *StoreTracer
	vol      *vfs.Volume
	bt       *BoundaryTracer
}

func newVFSHarness(ctx context.Context, cetofs bool) (*vfsHarness, error) {
	dir, err := os.MkdirTemp("", "cetofs-vfs-*")
	if err != nil {
		return nil, err
	}
	storeDir := filepath.Join(dir, "store")
	jrnDir := filepath.Join(dir, "journal")
	if err := os.MkdirAll(storeDir, 0o755); err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	if err := os.MkdirAll(jrnDir, 0o755); err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	c, err := newCipher()
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	h := &vfsHarness{
		rootDir:  dir,
		storeDir: storeDir,
		jrnDir:   jrnDir,
		cipher:   c,
		cetofs:   cetofs,
		bt:       NewBoundaryTracer(),
	}
	rawInit, err := backend.Open(ctx, "file://"+storeDir)
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	if err := vfs.Create(ctx, vfs.Config{Backend: rawInit, Cipher: c}); err != nil {
		_ = rawInit.Close()
		_ = os.RemoveAll(dir)
		return nil, err
	}
	_ = rawInit.Close()
	if err := h.attach(ctx, 1); err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	return h, nil
}

func (h *vfsHarness) attach(ctx context.Context, round uint64) error {
	rawBe, err := backend.Open(ctx, "file://"+h.storeDir)
	if err != nil {
		return err
	}
	h.be = NewStoreTracer(rawBe)
	cfg := vfs.Config{
		Backend: h.be,
		Cipher:  h.cipher,
		Round:   round,
		Journal: h.jrnDir,
	}
	vol, err := vfs.Attach(ctx, cfg)
	if err != nil {
		_ = h.be.Close()
		return err
	}
	if h.cetofs {
		vol.SetCoalesceReads(true, DefaultCoalesceGap)
	}
	h.vol = vol
	return nil
}

func (h *vfsHarness) reopenCold(ctx context.Context) error {
	if err := h.vol.Flush(ctx); err != nil {
		return err
	}
	if err := h.vol.Close(); err != nil {
		return err
	}
	rawBe, err := backend.Open(ctx, "file://"+h.storeDir)
	if err != nil {
		return err
	}
	h.be = NewStoreTracer(rawBe)
	cfg := vfs.Config{
		Backend: h.be,
		Cipher:  h.cipher,
	}
	vol, err := vfs.Open(ctx, cfg)
	if err != nil {
		_ = h.be.Close()
		return err
	}
	if h.cetofs {
		vol.SetCoalesceReads(true, DefaultCoalesceGap)
	}
	h.vol = vol
	return nil
}

func (h *vfsHarness) cleanup() {
	if h.vol != nil {
		h.vol.SetCoalesceReads(false, 0)
		_ = h.vol.Close()
	}
	_ = os.RemoveAll(h.rootDir)
}

func (h *vfsHarness) mkdir(ctx context.Context, parent vfs.InodeID, name string) (vfs.Inode, error) {
	t0 := time.Now()
	in, err := h.vol.Mkdir(ctx, parent, name, 0o755)
	h.bt.Record("mkdir", time.Since(t0))
	return in, err
}

func (h *vfsHarness) writeFile(ctx context.Context, parent vfs.InodeID, name string, data []byte) (vfs.Inode, error) {
	t0 := time.Now()
	in, err := h.vol.Create(ctx, parent, name, 0o644)
	h.bt.Record("create", time.Since(t0))
	if err != nil {
		return vfs.Inode{}, err
	}
	f, err := h.vol.Open(ctx, in.ID)
	if err != nil {
		return vfs.Inode{}, err
	}
	defer func() { _ = f.Close() }()
	t1 := time.Now()
	_, err = f.WriteAt(ctx, data, 0)
	h.bt.Record("write", time.Since(t1))
	return in, err
}

// lookupAndAttr mirrors the FUSE boundary: legacy NodeStringLookuper issues
// Volume.Lookup followed by a redundant Volume.Stat, whereas NodeRequestLookuper
// populates LookupResponse.Attr from Volume.Lookup directly (0 follow-up Stat).
func (h *vfsHarness) lookupAndAttr(ctx context.Context, dir vfs.InodeID, name string) (vfs.Inode, error) {
	t0 := time.Now()
	in, err := h.vol.Lookup(ctx, dir, name)
	h.bt.Record("lookup", time.Since(t0))
	if err != nil {
		return vfs.Inode{}, err
	}
	if !h.cetofs {
		t1 := time.Now()
		in, err = h.vol.Stat(ctx, in.ID)
		h.bt.Record("stat", time.Since(t1))
	}
	return in, err
}

func (h *vfsHarness) readAll(ctx context.Context, ino vfs.InodeID, size uint64) ([]byte, error) {
	t0 := time.Now()
	f, err := h.vol.Open(ctx, ino)
	h.bt.Record("open", time.Since(t0))
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	buf := make([]byte, size)
	t1 := time.Now()
	n, err := f.ReadAt(ctx, buf, 0)
	h.bt.Record("read", time.Since(t1))
	if err != nil && err != io.EOF {
		return nil, err
	}
	return buf[:n], nil
}

func runVFSWorkload(ctx context.Context, workload string, mode Mode, cfg BenchConfig) (WorkloadRow, error) {
	h, err := newVFSHarness(ctx, mode == ModeVFSCETOFS)
	if err != nil {
		return WorkloadRow{}, err
	}
	defer h.cleanup()

	var appOps int64
	start := time.Now()

	switch workload {
	case "npm-ci":
		nm, err := h.mkdir(ctx, vfs.RootInode, "node_modules")
		if err != nil {
			return WorkloadRow{}, err
		}
		bundle := deterministicPayload(cfg.LargeAssetBytes, 11)
		for i := 0; i < cfg.NPMModules; i++ {
			pkgDir, err := h.mkdir(ctx, nm.ID, fmt.Sprintf("pkg-%03d", i))
			if err != nil {
				return WorkloadRow{}, err
			}
			pj := []byte(fmt.Sprintf("{\"name\":\"pkg-%03d\",\"version\":\"1.0.0\",\"main\":\"index.js\"}", i))
			if _, err := h.writeFile(ctx, pkgDir.ID, "package.json", pj); err != nil {
				return WorkloadRow{}, err
			}
			src := []byte(fmt.Sprintf("module.exports = { id: %d, hash: %q };\n", i, strings.Repeat("a", 256)))
			if _, err := h.writeFile(ctx, pkgDir.ID, "index.js", src); err != nil {
				return WorkloadRow{}, err
			}
			appOps += 3
		}
		if _, err := h.writeFile(ctx, nm.ID, "vendor-bundle.js", bundle); err != nil {
			return WorkloadRow{}, err
		}
		tFlush := time.Now()
		if err := h.reopenCold(ctx); err != nil {
			return WorkloadRow{}, err
		}
		h.bt.Record("flush", time.Since(tFlush))
		nmIn, err := h.lookupAndAttr(ctx, vfs.RootInode, "node_modules")
		if err != nil {
			return WorkloadRow{}, err
		}
		for i := 0; i < cfg.NPMModules; i++ {
			pd, err := h.lookupAndAttr(ctx, nmIn.ID, fmt.Sprintf("pkg-%03d", i))
			if err != nil {
				return WorkloadRow{}, err
			}
			if _, err := h.lookupAndAttr(ctx, pd.ID, "package.json"); err != nil {
				return WorkloadRow{}, err
			}
			appOps += 2
		}
		vb, err := h.lookupAndAttr(ctx, nmIn.ID, "vendor-bundle.js")
		if err != nil {
			return WorkloadRow{}, err
		}
		got, err := h.readAll(ctx, vb.ID, vb.Size)
		if err != nil {
			return WorkloadRow{}, err
		}
		if !bytes.Equal(got, bundle) {
			return WorkloadRow{}, fmt.Errorf("npm-ci bundle mismatch")
		}
		appOps += 2

	case "checkout-5000":
		srcDir, err := h.mkdir(ctx, vfs.RootInode, "src")
		if err != nil {
			return WorkloadRow{}, err
		}
		asset := deterministicPayload(cfg.LargeAssetBytes, 23)
		for d := 0; d < cfg.CheckoutDirs; d++ {
			sub, err := h.mkdir(ctx, srcDir.ID, fmt.Sprintf("pkg%02d", d))
			if err != nil {
				return WorkloadRow{}, err
			}
			for f := 0; f < cfg.CheckoutFilesPerDir; f++ {
				content := []byte(fmt.Sprintf("package pkg%02d\nconst File%03d = %d\n", d, f, d*1000+f))
				if _, err := h.writeFile(ctx, sub.ID, fmt.Sprintf("file%03d.go", f), content); err != nil {
					return WorkloadRow{}, err
				}
				appOps++
			}
		}
		if _, err := h.writeFile(ctx, srcDir.ID, "fixture.bin", asset); err != nil {
			return WorkloadRow{}, err
		}
		tFlush := time.Now()
		if err := h.reopenCold(ctx); err != nil {
			return WorkloadRow{}, err
		}
		h.bt.Record("flush", time.Since(tFlush))
		sIn, err := h.lookupAndAttr(ctx, vfs.RootInode, "src")
		if err != nil {
			return WorkloadRow{}, err
		}
		fx, err := h.lookupAndAttr(ctx, sIn.ID, "fixture.bin")
		if err != nil {
			return WorkloadRow{}, err
		}
		got, err := h.readAll(ctx, fx.ID, fx.Size)
		if err != nil {
			return WorkloadRow{}, err
		}
		if !bytes.Equal(got, asset) {
			return WorkloadRow{}, fmt.Errorf("checkout-5000 fixture mismatch")
		}
		appOps += 3

	case "git-status":
		srcDir, err := h.mkdir(ctx, vfs.RootInode, "src")
		if err != nil {
			return WorkloadRow{}, err
		}
		for d := 0; d < cfg.CheckoutDirs; d++ {
			sub, err := h.mkdir(ctx, srcDir.ID, fmt.Sprintf("pkg%02d", d))
			if err != nil {
				return WorkloadRow{}, err
			}
			for f := 0; f < cfg.CheckoutFilesPerDir; f++ {
				if _, err := h.writeFile(ctx, sub.ID, fmt.Sprintf("file%03d.go", f), []byte("package p\n")); err != nil {
					return WorkloadRow{}, err
				}
			}
		}
		if err := h.reopenCold(ctx); err != nil {
			return WorkloadRow{}, err
		}
		h.bt.Reset()
		h.be.Reset()
		start = time.Now()

		sIn, err := h.lookupAndAttr(ctx, vfs.RootInode, "src")
		if err != nil {
			return WorkloadRow{}, err
		}
		tRD := time.Now()
		dirs, err := h.vol.ReadDir(ctx, sIn.ID)
		h.bt.Record("readdir", time.Since(tRD))
		if err != nil {
			return WorkloadRow{}, err
		}
		appOps++
		for _, de := range dirs {
			dIn, err := h.lookupAndAttr(ctx, sIn.ID, de.Name)
			if err != nil {
				return WorkloadRow{}, err
			}
			tRD2 := time.Now()
			ents, err := h.vol.ReadDir(ctx, dIn.ID)
			h.bt.Record("readdir", time.Since(tRD2))
			if err != nil {
				return WorkloadRow{}, err
			}
			appOps += 2
			for _, fe := range ents {
				if _, err := h.lookupAndAttr(ctx, dIn.ID, fe.Name); err != nil {
					return WorkloadRow{}, err
				}
				appOps++
			}
		}

	case "go-build":
		cacheDir, err := h.mkdir(ctx, vfs.RootInode, "gocache")
		if err != nil {
			return WorkloadRow{}, err
		}
		archive := deterministicPayload(cfg.LargeAssetBytes, 37)
		for p := 0; p < cfg.GoPackages; p++ {
			if _, err := h.writeFile(ctx, cacheDir.ID, fmt.Sprintf("pkg%02d.go", p), []byte(fmt.Sprintf("package p%02d\n", p))); err != nil {
				return WorkloadRow{}, err
			}
		}
		for a := 0; a < 3; a++ {
			if _, err := h.writeFile(ctx, cacheDir.ID, fmt.Sprintf("dep%d.a", a), archive); err != nil {
				return WorkloadRow{}, err
			}
		}
		if err := h.reopenCold(ctx); err != nil {
			return WorkloadRow{}, err
		}
		h.bt.Reset()
		h.be.Reset()
		start = time.Now()

		cIn, err := h.lookupAndAttr(ctx, vfs.RootInode, "gocache")
		if err != nil {
			return WorkloadRow{}, err
		}
		for p := 0; p < cfg.GoPackages; p++ {
			fi, err := h.lookupAndAttr(ctx, cIn.ID, fmt.Sprintf("pkg%02d.go", p))
			if err != nil {
				return WorkloadRow{}, err
			}
			if _, err := h.readAll(ctx, fi.ID, fi.Size); err != nil {
				return WorkloadRow{}, err
			}
			appOps += 2
		}
		for a := 0; a < 3; a++ {
			fi, err := h.lookupAndAttr(ctx, cIn.ID, fmt.Sprintf("dep%d.a", a))
			if err != nil {
				return WorkloadRow{}, err
			}
			got, err := h.readAll(ctx, fi.ID, fi.Size)
			if err != nil {
				return WorkloadRow{}, err
			}
			if !bytes.Equal(got, archive) {
				return WorkloadRow{}, fmt.Errorf("go-build archive %d mismatch", a)
			}
			appOps += 2
		}

	default:
		return WorkloadRow{}, fmt.Errorf("unknown workload %q", workload)
	}

	return WorkloadRow{
		Workload: workload,
		Mode:     mode,
		AppOps:   appOps,
		Elapsed:  time.Since(start),
		Boundary: h.bt.Snapshot(),
		Store:    h.be.Snapshot(),
	}, nil
}

func runPlainNVMe(workload string, cfg BenchConfig) (WorkloadRow, error) {
	dir, err := os.MkdirTemp("", "cetofs-nvme-*")
	if err != nil {
		return WorkloadRow{}, err
	}
	defer func() { _ = os.RemoveAll(dir) }()

	bt := NewBoundaryTracer()
	var appOps int64
	start := time.Now()

	switch workload {
	case "npm-ci":
		nm := filepath.Join(dir, "node_modules")
		_ = os.MkdirAll(nm, 0o755)
		bundle := deterministicPayload(cfg.LargeAssetBytes, 11)
		for i := 0; i < cfg.NPMModules; i++ {
			pd := filepath.Join(nm, fmt.Sprintf("pkg-%03d", i))
			t0 := time.Now()
			_ = os.MkdirAll(pd, 0o755)
			bt.Record("mkdir", time.Since(t0))
			t1 := time.Now()
			_ = os.WriteFile(filepath.Join(pd, "package.json"), []byte("{\"name\":\"pkg\"}"), 0o644)
			bt.Record("write", time.Since(t1))
			t2 := time.Now()
			_ = os.WriteFile(filepath.Join(pd, "index.js"), []byte("module.exports={};\n"), 0o644)
			bt.Record("write", time.Since(t2))
			appOps += 3
		}
		_ = os.WriteFile(filepath.Join(nm, "vendor-bundle.js"), bundle, 0o644)
		for i := 0; i < cfg.NPMModules; i++ {
			t0 := time.Now()
			_, _ = os.Stat(filepath.Join(nm, fmt.Sprintf("pkg-%03d", i), "package.json"))
			bt.Record("stat", time.Since(t0))
			appOps += 2
		}
		tR := time.Now()
		_, _ = os.ReadFile(filepath.Join(nm, "vendor-bundle.js"))
		bt.Record("read", time.Since(tR))
		appOps += 2

	case "checkout-5000":
		src := filepath.Join(dir, "src")
		_ = os.MkdirAll(src, 0o755)
		asset := deterministicPayload(cfg.LargeAssetBytes, 23)
		for d := 0; d < cfg.CheckoutDirs; d++ {
			sub := filepath.Join(src, fmt.Sprintf("pkg%02d", d))
			_ = os.MkdirAll(sub, 0o755)
			for f := 0; f < cfg.CheckoutFilesPerDir; f++ {
				t0 := time.Now()
				_ = os.WriteFile(filepath.Join(sub, fmt.Sprintf("file%03d.go", f)), []byte("package p\n"), 0o644)
				bt.Record("write", time.Since(t0))
				appOps++
			}
		}
		_ = os.WriteFile(filepath.Join(src, "fixture.bin"), asset, 0o644)
		tR := time.Now()
		_, _ = os.ReadFile(filepath.Join(src, "fixture.bin"))
		bt.Record("read", time.Since(tR))
		appOps += 3

	case "git-status":
		src := filepath.Join(dir, "src")
		for d := 0; d < cfg.CheckoutDirs; d++ {
			sub := filepath.Join(src, fmt.Sprintf("pkg%02d", d))
			_ = os.MkdirAll(sub, 0o755)
			for f := 0; f < cfg.CheckoutFilesPerDir; f++ {
				_ = os.WriteFile(filepath.Join(sub, fmt.Sprintf("file%03d.go", f)), []byte("package p\n"), 0o644)
			}
		}
		bt.Reset()
		start = time.Now()
		dirs, _ := os.ReadDir(src)
		appOps++
		for _, de := range dirs {
			sub := filepath.Join(src, de.Name())
			tRD := time.Now()
			ents, _ := os.ReadDir(sub)
			bt.Record("readdir", time.Since(tRD))
			appOps += 2
			for _, fe := range ents {
				tS := time.Now()
				_, _ = os.Stat(filepath.Join(sub, fe.Name()))
				bt.Record("stat", time.Since(tS))
				appOps++
			}
		}

	case "go-build":
		cache := filepath.Join(dir, "gocache")
		_ = os.MkdirAll(cache, 0o755)
		archive := deterministicPayload(cfg.LargeAssetBytes, 37)
		for p := 0; p < cfg.GoPackages; p++ {
			_ = os.WriteFile(filepath.Join(cache, fmt.Sprintf("pkg%02d.go", p)), []byte("package p\n"), 0o644)
		}
		for a := 0; a < 3; a++ {
			_ = os.WriteFile(filepath.Join(cache, fmt.Sprintf("dep%d.a", a)), archive, 0o644)
		}
		bt.Reset()
		start = time.Now()
		for p := 0; p < cfg.GoPackages; p++ {
			tR := time.Now()
			_, _ = os.ReadFile(filepath.Join(cache, fmt.Sprintf("pkg%02d.go", p)))
			bt.Record("read", time.Since(tR))
			appOps += 2
		}
		for a := 0; a < 3; a++ {
			tR := time.Now()
			_, _ = os.ReadFile(filepath.Join(cache, fmt.Sprintf("dep%d.a", a)))
			bt.Record("read", time.Since(tR))
			appOps += 2
		}
	}

	return WorkloadRow{
		Workload: workload,
		Mode:     ModePlainNVMe,
		AppOps:   appOps,
		Elapsed:  time.Since(start),
		Boundary: bt.Snapshot(),
	}, nil
}

// WriteCSV serializes rows to RFC 4180 CSV.
func WriteCSV(w io.Writer, rows []WorkloadRow) error {
	cw := csv.NewWriter(w)
	header := []string{
		"workload", "mode", "app_ops", "elapsed_ms",
		"boundary_total", "boundary_per_op", "boundary_lookup", "boundary_stat",
		"boundary_p50_us", "boundary_p95_us", "boundary_p99_us",
		"store_total", "store_per_op", "store_get", "store_getrange",
		"store_put", "store_put_if_absent", "store_put_if_version",
		"store_get_before_cond_put", "store_coalesceable_range",
		"store_bytes_read", "store_bytes_written",
		"store_p50_us", "store_p95_us", "store_p99_us",
	}
	if err := cw.Write(header); err != nil {
		return err
	}
	for _, r := range rows {
		rec := []string{
			r.Workload, string(r.Mode),
			strconv.FormatInt(r.AppOps, 10),
			fmt.Sprintf("%.2f", float64(r.Elapsed.Microseconds())/1000.0),
			strconv.FormatInt(r.Boundary.TotalOps(), 10),
			fmt.Sprintf("%.4f", r.BoundaryPerAppOp()),
			strconv.FormatInt(r.Boundary.Lookup, 10),
			strconv.FormatInt(r.Boundary.Stat, 10),
			fmt.Sprintf("%.2f", r.Boundary.Latency.P50),
			fmt.Sprintf("%.2f", r.Boundary.Latency.P95),
			fmt.Sprintf("%.2f", r.Boundary.Latency.P99),
			strconv.FormatInt(r.Store.TotalOps(), 10),
			fmt.Sprintf("%.4f", r.StorePerAppOp()),
			strconv.FormatInt(r.Store.Get, 10),
			strconv.FormatInt(r.Store.GetRange, 10),
			strconv.FormatInt(r.Store.Put, 10),
			strconv.FormatInt(r.Store.PutIfAbsent, 10),
			strconv.FormatInt(r.Store.PutIfVersion, 10),
			strconv.FormatInt(r.Store.GetBeforeCondPut, 10),
			strconv.FormatInt(r.Store.CoalesceableRange, 10),
			strconv.FormatInt(r.Store.BytesRead, 10),
			strconv.FormatInt(r.Store.BytesWritten, 10),
			fmt.Sprintf("%.2f", r.Store.Latency.P50),
			fmt.Sprintf("%.2f", r.Store.Latency.P95),
			fmt.Sprintf("%.2f", r.Store.Latency.P99),
		}
		if err := cw.Write(rec); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}
