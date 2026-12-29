// Copyright 2025 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package vfs_test

import (
	"bytes"
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"lux.network/age"

	"hanzo.ai/vfs"
	"hanzo.ai/vfs/pkg/backend"
	_ "hanzo.ai/vfs/pkg/backend/file"
)

type rangeCountBackend struct {
	backend.Backend
	getRanges atomic.Int64
}

func (b *rangeCountBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	b.getRanges.Add(1)
	return b.Backend.GetRange(ctx, key, off, n)
}

func TestCoalescedReadsReduceGetRange(t *testing.T) {
	ctx := context.Background()
	storeDir := t.TempDir()
	id, err := age.GenerateHybridIdentity()
	if err != nil {
		t.Fatal(err)
	}
	c := vfs.Hybrid(id)

	beInit, err := backend.Open(ctx, "file://"+storeDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := vfs.Create(ctx, vfs.Config{Backend: beInit, Cipher: c}); err != nil {
		_ = beInit.Close()
		t.Fatal(err)
	}
	_ = beInit.Close()

	payload := make([]byte, 3<<20)
	var state uint64 = 0x9e3779b97f4a7c15
	for i := range payload {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		payload[i] = byte(state)
	}

	beW, err := backend.Open(ctx, "file://"+storeDir)
	if err != nil {
		t.Fatal(err)
	}
	volW, err := vfs.Attach(ctx, vfs.Config{Backend: beW, Cipher: c, Round: 1, Journal: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	in, err := volW.Create(ctx, vfs.RootInode, "big.bin", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	fw, err := volW.Open(ctx, in.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fw.WriteAt(ctx, payload, 0); err != nil {
		_ = fw.Close()
		t.Fatal(err)
	}
	_ = fw.Close()
	if err := volW.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	_ = volW.Close()

	readCold := func(coalesce bool) ([]byte, int64) {
		raw, err := backend.Open(ctx, "file://"+storeDir)
		if err != nil {
			t.Fatal(err)
		}
		cb := &rangeCountBackend{Backend: raw}
		vol, err := vfs.Open(ctx, vfs.Config{Backend: cb, Cipher: c})
		if err != nil {
			t.Fatal(err)
		}
		vol.SetCoalesceReads(coalesce, 64<<10)
		defer func() {
			vol.SetCoalesceReads(false, 0)
			_ = vol.Close()
		}()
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
		return got[:n], cb.getRanges.Load()
	}

	gotBase, baseRanges := readCold(false)
	gotOpt, optRanges := readCold(true)

	if !bytes.Equal(gotBase, payload) || !bytes.Equal(gotOpt, payload) {
		t.Fatalf("read payload mismatch")
	}
	if baseRanges <= 1 {
		t.Fatalf("expected multi-chunk baseline GetRange > 1, got %d", baseRanges)
	}
	if optRanges >= baseRanges {
		t.Fatalf("expected coalesced GetRange (%d) < baseline (%d)", optRanges, baseRanges)
	}
	t.Logf("GetRange: baseline=%d -> coalesced=%d", baseRanges, optRanges)

	// Concurrent reads with coalescing enabled under -race.
	raw, err := backend.Open(ctx, "file://"+storeDir)
	if err != nil {
		t.Fatal(err)
	}
	vol, err := vfs.Open(ctx, vfs.Config{Backend: raw, Cipher: c})
	if err != nil {
		t.Fatal(err)
	}
	vol.SetCoalesceReads(true, 64<<10)
	defer func() {
		vol.SetCoalesceReads(false, 0)
		_ = vol.Close()
	}()
	fh, err := vol.Open(ctx, in.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fh.Close() }()
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			buf := make([]byte, len(payload))
			n, err := fh.ReadAt(ctx, buf, 0)
			if err != nil && err != io.EOF {
				t.Errorf("goroutine %d ReadAt: %v", idx, err)
				return
			}
			if !bytes.Equal(buf[:n], payload) {
				t.Errorf("goroutine %d payload mismatch", idx)
			}
		}(g)
	}
	wg.Wait()
}
