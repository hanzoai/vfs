// Copyright 2025 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package cetofs

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"lux.network/age"

	"hanzo.ai/vfs"
	"hanzo.ai/vfs/pkg/backend"
	_ "hanzo.ai/vfs/pkg/backend/file"
)

func mustCipher(t *testing.T, _ byte) vfs.Cipher {
	t.Helper()
	id, err := age.GenerateHybridIdentity()
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	return vfs.Hybrid(id)
}

func initStore(t *testing.T, ctx context.Context, dir string, c vfs.Cipher) {
	t.Helper()
	be, err := backend.Open(ctx, "file://"+dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := vfs.Create(ctx, vfs.Config{Backend: be, Cipher: c}); err != nil {
		_ = be.Close()
		t.Fatal(err)
	}
	_ = be.Close()
}

func createAndWrite(t *testing.T, ctx context.Context, vol *vfs.Volume, name string, mode fs.FileMode, data []byte) vfs.Inode {
	t.Helper()
	in, err := vol.Create(ctx, vfs.RootInode, name, mode)
	if err != nil {
		t.Fatal(err)
	}
	f, err := vol.Open(ctx, in.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(ctx, data, 0); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()
	return in
}

func TestCoalescedReadsReduceGetRangeOnRealVolume(t *testing.T) {
	ctx := context.Background()
	storeDir := t.TempDir()
	jrnDir := t.TempDir()
	c := mustCipher(t, 0x42)

	payload := deterministicPayload(3<<20, 7)

	initStore(t, ctx, storeDir, c)
	beW, err := backend.Open(ctx, "file://"+storeDir)
	if err != nil {
		t.Fatal(err)
	}
	volW, err := vfs.Attach(ctx, vfs.Config{Backend: beW, Cipher: c, Round: 1, Journal: jrnDir})
	if err != nil {
		t.Fatal(err)
	}
	in := createAndWrite(t, ctx, volW, "big.bin", 0o644, payload)
	if err := volW.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	_ = volW.Close()

	readCold := func(coalesce bool) ([]byte, StoreSnapshot) {
		raw, err := backend.Open(ctx, "file://"+storeDir)
		if err != nil {
			t.Fatal(err)
		}
		tr := NewStoreTracer(raw)
		vol, err := vfs.Open(ctx, vfs.Config{
			Backend: tr,
			Cipher:  c,
		})
		if err != nil {
			t.Fatal(err)
		}
		vol.SetCoalesceReads(coalesce, DefaultCoalesceGap)
		defer func() { vol.SetCoalesceReads(false, 0); _ = vol.Close() }()
		fh, err := vol.Open(ctx, in.ID)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = fh.Close() }()
		got := make([]byte, len(payload))
		n, err := fh.ReadAt(ctx, got, 0)
		if err != nil && err != io.EOF {
			t.Fatal(err)
		}
		return got[:n], tr.Snapshot()
	}

	gotBase, snapBase := readCold(false)
	gotOpt, snapOpt := readCold(true)

	if !bytes.Equal(gotBase, payload) || !bytes.Equal(gotOpt, payload) {
		t.Fatalf("read payload mismatch")
	}
	if snapBase.GetRange <= 1 {
		t.Fatalf("expected multi-chunk baseline GetRange > 1, got %d", snapBase.GetRange)
	}
	if snapOpt.GetRange >= snapBase.GetRange {
		t.Fatalf("expected coalesced GetRange (%d) < baseline (%d)", snapOpt.GetRange, snapBase.GetRange)
	}
	if snapOpt.CoalesceableRange != 0 {
		t.Fatalf("expected 0 remaining coalesceable ranges, got %d", snapOpt.CoalesceableRange)
	}
	t.Logf("GetRange: baseline=%d (coalesceable=%d) -> cetofs=%d",
		snapBase.GetRange, snapBase.CoalesceableRange, snapOpt.GetRange)
}

type conflictOnceBackend struct {
	backend.Backend
	failOnce atomic.Bool
}

func (c *conflictOnceBackend) PutIfVersion(ctx context.Context, key string, data []byte, v backend.Version) (backend.Version, error) {
	if key == "head" && c.failOnce.CompareAndSwap(true, false) {
		return "", backend.ErrConflict
	}
	return c.Backend.PutIfVersion(ctx, key, data, v)
}

func TestFencedHeadCASAndStaleRoundRejection(t *testing.T) {
	ctx := context.Background()
	storeDir := t.TempDir()
	jrn1 := t.TempDir()
	jrn2 := t.TempDir()
	c := mustCipher(t, 0x55)

	initStore(t, ctx, storeDir, c)
	raw1, err := backend.Open(ctx, "file://"+storeDir)
	if err != nil {
		t.Fatal(err)
	}
	cf := &conflictOnceBackend{Backend: raw1}
	tr1 := NewStoreTracer(cf)

	v1, err := vfs.Attach(ctx, vfs.Config{Backend: tr1, Cipher: c, Round: 1, Journal: jrn1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v1.Close() }()

	tr1.Reset()
	createAndWrite(t, ctx, v1, "a.txt", 0o644, []byte("one"))
	if err := v1.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if s := tr1.Snapshot(); s.GetBeforeCondPut != 0 || s.PutIfVersion == 0 {
		t.Fatalf("steady-state commit expected PutIfVersion>0 and GetBeforeCondPut==0, got %+v", s)
	}

	cf.failOnce.Store(true)
	createAndWrite(t, ctx, v1, "b.txt", 0o644, []byte("two"))
	if err := v1.Flush(ctx); err != nil {
		t.Fatalf("expected recovery after transient ErrConflict, got %v", err)
	}

	raw2, err := backend.Open(ctx, "file://"+storeDir)
	if err != nil {
		t.Fatal(err)
	}
	v2, err := vfs.Attach(ctx, vfs.Config{Backend: raw2, Cipher: c, Round: 2, Journal: jrn2})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v2.Close() }()

	if inS, err := v1.Create(ctx, vfs.RootInode, "stale.txt", 0o644); err == nil {
		if fS, err := v1.Open(ctx, inS.ID); err == nil {
			_, _ = fS.WriteAt(ctx, []byte("should-fail"), 0)
			_ = fS.Close()
		}
	}
	if err := v1.Flush(ctx); !errors.Is(err, vfs.ErrStaleRound) {
		t.Fatalf("deposed writer Flush expected ErrStaleRound, got %v", err)
	}
	if _, err := v2.Lookup(ctx, vfs.RootInode, "stale.txt"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("expected stale.txt absent on round-2 owner, got %v", err)
	}
}

func TestStaleLookupAndAttrInvalidation(t *testing.T) {
	ctx := context.Background()
	c := mustCipher(t, 0x19)
	sdir := t.TempDir()
	initStore(t, ctx, sdir, c)
	raw, err := backend.Open(ctx, "file://"+sdir)
	if err != nil {
		t.Fatal(err)
	}
	vol, err := vfs.Attach(ctx, vfs.Config{
		Backend:       raw,
		Cipher:        c,
		Round:         1,
		Journal: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	vol.SetCoalesceReads(true, DefaultCoalesceGap)
	defer func() { vol.SetCoalesceReads(false, 0); _ = vol.Close() }()

	in := createAndWrite(t, ctx, vol, "doc.txt", 0o644, []byte("hello world"))

	got, err := vol.Lookup(ctx, vfs.RootInode, "doc.txt")
	if err != nil || got.Size != 11 {
		t.Fatalf("lookup after write: size=%d err=%v", got.Size, err)
	}
	if err := vol.Truncate(ctx, in.ID, 5); err != nil {
		t.Fatal(err)
	}
	got, err = vol.Stat(ctx, in.ID)
	if err != nil || got.Size != 5 {
		t.Fatalf("stat after truncate: size=%d err=%v", got.Size, err)
	}
	if err := vol.Rename(ctx, vfs.RootInode, "doc.txt", vfs.RootInode, "doc2.txt", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := vol.Lookup(ctx, vfs.RootInode, "doc.txt"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("old name still visible after rename: %v", err)
	}
	if _, err := vol.Lookup(ctx, vfs.RootInode, "doc2.txt"); err != nil {
		t.Fatalf("new name missing after rename: %v", err)
	}
	if err := vol.Remove(ctx, vfs.RootInode, "doc2.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := vol.Lookup(ctx, vfs.RootInode, "doc2.txt"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("removed name still visible: %v", err)
	}
}

func TestCrossTenantIsolationUnderCoalescedReads(t *testing.T) {
	ctx := context.Background()
	dirA, dirB := t.TempDir(), t.TempDir()
	cA, cB := mustCipher(t, 0xAA), mustCipher(t, 0xBB)
	dataA := deterministicPayload(2<<20, 1)
	dataB := deterministicPayload(2<<20, 2)

	writeTenant := func(dir string, c vfs.Cipher, data []byte) vfs.InodeID {
		initStore(t, ctx, dir, c)
		be, err := backend.Open(ctx, "file://"+dir)
		if err != nil {
			t.Fatal(err)
		}
		v, err := vfs.Attach(ctx, vfs.Config{Backend: be, Cipher: c, Round: 1, Journal: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		in := createAndWrite(t, ctx, v, "secret.bin", 0o600, data)
		if err := v.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		_ = v.Close()
		return in.ID
	}

	inoA := writeTenant(dirA, cA, dataA)
	_ = writeTenant(dirB, cB, dataB)

	findPack := func(root string) string {
		var found string
		_ = filepath.WalkDir(filepath.Join(root, "pack"), func(p string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() && found == "" {
				found = p
			}
			return nil
		})
		if found == "" {
			t.Fatalf("no pack file under %s", root)
		}
		return found
	}
	packA := findPack(dirA)
	packB := findPack(dirB)
	bytesB, err := os.ReadFile(packB)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(packA, bytesB, 0o644); err != nil {
		t.Fatal(err)
	}

	rawA, err := backend.Open(ctx, "file://"+dirA)
	if err != nil {
		t.Fatal(err)
	}
	vA, err := vfs.Open(ctx, vfs.Config{
		Backend: rawA,
		Cipher:  cA,
	})
	if err != nil {
		t.Fatal(err)
	}
	vA.SetCoalesceReads(true, DefaultCoalesceGap)
	defer func() { vA.SetCoalesceReads(false, 0); _ = vA.Close() }()

	fh, err := vA.Open(ctx, inoA)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fh.Close() }()

	buf := make([]byte, len(dataA))
	if _, err := fh.ReadAt(ctx, buf, 0); err == nil {
		t.Fatalf("expected AEAD / integrity error on cross-tenant pack substitution, got nil")
	}
}

func TestCoalescedReadsConcurrentAndSparse(t *testing.T) {
	ctx := context.Background()
	storeDir := t.TempDir()
	c := mustCipher(t, 0x77)
	part1 := deterministicPayload(2<<20, 5)
	part2 := deterministicPayload(1<<20, 9)
	const holeOff = 4 << 20

	initStore(t, ctx, storeDir, c)
	beW, err := backend.Open(ctx, "file://"+storeDir)
	if err != nil {
		t.Fatal(err)
	}
	vW, err := vfs.Attach(ctx, vfs.Config{Backend: beW, Cipher: c, Round: 1, Journal: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	in, err := vW.Create(ctx, vfs.RootInode, "sparse.bin", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	f, err := vW.Open(ctx, in.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(ctx, part1, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(ctx, part2, holeOff); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if err := vW.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	_ = vW.Close()

	beR, err := backend.Open(ctx, "file://"+storeDir)
	if err != nil {
		t.Fatal(err)
	}
	vR, err := vfs.Open(ctx, vfs.Config{
		Backend: beR,
		Cipher:  c,
	})
	if err != nil {
		t.Fatal(err)
	}
	vR.SetCoalesceReads(true, DefaultCoalesceGap)
	defer func() { vR.SetCoalesceReads(false, 0); _ = vR.Close() }()

	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fh, err := vR.Open(ctx, in.ID)
			if err != nil {
				t.Errorf("open: %v", err)
				return
			}
			defer func() { _ = fh.Close() }()
			got := make([]byte, holeOff+len(part2))
			n, err := fh.ReadAt(ctx, got, 0)
			if err != nil && err != io.EOF {
				t.Errorf("read: %v", err)
				return
			}
			if n != len(got) {
				t.Errorf("short read %d != %d", n, len(got))
				return
			}
			if !bytes.Equal(got[:len(part1)], part1) {
				t.Errorf("part1 mismatch")
			}
			for _, b := range got[len(part1):holeOff] {
				if b != 0 {
					t.Errorf("expected zero hole")
					return
				}
			}
			if !bytes.Equal(got[holeOff:], part2) {
				t.Errorf("part2 mismatch")
			}
		}()
	}
	wg.Wait()
}

func TestRunAllWorkloadsSmoke(t *testing.T) {
	cfg := BenchConfig{
		CheckoutDirs:        5,
		CheckoutFilesPerDir: 10,
		NPMModules:          8,
		GoPackages:          4,
		LargeAssetBytes:     2 << 20,
	}
	rows, err := RunAllWorkloads(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 12 {
		t.Fatalf("expected 12 rows (4 workloads x 3 modes), got %d", len(rows))
	}
	var csvBuf bytes.Buffer
	if err := WriteCSV(&csvBuf, rows); err != nil {
		t.Fatal(err)
	}
	if csvBuf.Len() == 0 {
		t.Fatalf("empty CSV output")
	}
}
