//go:build fuse && linux

// Copyright 2025 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package mount

import (
	"context"
	"testing"
	"time"

	"bazil.org/fuse"
	"lux.network/age"

	"hanzo.ai/vfs"
	"hanzo.ai/vfs/pkg/backend"
	_ "hanzo.ai/vfs/pkg/backend/file"
)

// TestLookupPopulatesAttr verifies that node.Lookup implements
// NodeRequestLookuper and fills resp.Attr, EntryValid, and Attr.Valid from the
// single Volume.Lookup call without requiring a follow-up Volume.Stat (HIP-1345).
func TestLookupPopulatesAttr(t *testing.T) {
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

	be, err := backend.Open(ctx, "file://"+storeDir)
	if err != nil {
		t.Fatal(err)
	}
	vol, err := vfs.Attach(ctx, vfs.Config{Backend: be, Cipher: c, Round: 1, Journal: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = vol.Close() }()

	in, err := vol.Create(ctx, vfs.RootInode, "hello.txt", 0o640)
	if err != nil {
		t.Fatal(err)
	}
	f, err := vol.Open(ctx, in.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(ctx, []byte("cetofs"), 0); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	sess := newSession(ctx, vol)
	sess.entryValid = time.Second
	sess.attrValid = time.Second
	rootNode := sess.node(vfs.RootInode)

	var resp fuse.LookupResponse
	child, err := rootNode.Lookup(ctx, &fuse.LookupRequest{Name: "hello.txt"}, &resp)
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if child == nil {
		t.Fatalf("expected non-nil child node")
	}
	if resp.Attr.Inode != uint64(in.ID) {
		t.Fatalf("Attr.Inode=%d want %d", resp.Attr.Inode, in.ID)
	}
	if resp.Attr.Size != 6 {
		t.Fatalf("Attr.Size=%d want 6", resp.Attr.Size)
	}
	if resp.EntryValid != time.Second || resp.Attr.Valid != time.Second {
		t.Fatalf("timeouts EntryValid=%v Attr.Valid=%v want 1s", resp.EntryValid, resp.Attr.Valid)
	}
}
