// Copyright 2025 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package replica

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestSQLiteDBClosedReturnsErrClosed(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "test.db")
	sdb, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	snap, err := sdb.Snapshot(ctx)
	if err != nil {
		t.Fatalf("initial Snapshot: %v", err)
	}
	if err := sdb.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if _, err := sdb.Snapshot(ctx); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Snapshot after Close: got err=%v, want os.ErrClosed", err)
	}
	if err := sdb.Restore(ctx, snap); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Restore after Close: got err=%v, want os.ErrClosed", err)
	}
}

func TestSQLiteDBSnapshotQuotedPath(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "alice's-org")
	dbPath := filepath.Join(dir, "state.db")

	sdb, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer sdb.Close()

	if _, err := sdb.DB().ExecContext(ctx, `CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT); INSERT INTO kv VALUES ('a', '1')`); err != nil {
		t.Fatalf("seed table: %v", err)
	}

	snap, err := sdb.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot on quoted path: %v", err)
	}
	if len(snap) == 0 {
		t.Fatalf("Snapshot returned empty bytes")
	}

	fileSnap, err := SnapshotFile(ctx, dbPath)
	if err != nil {
		t.Fatalf("SnapshotFile on quoted path: %v", err)
	}
	if len(fileSnap) == 0 {
		t.Fatalf("SnapshotFile returned empty bytes")
	}
}

func TestSQLiteDBConcurrentSnapshotAndRestore(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "concurrent.db")
	sdb, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer sdb.Close()

	if _, err := sdb.DB().ExecContext(ctx, `CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT); INSERT INTO kv VALUES ('k', 'v1')`); err != nil {
		t.Fatalf("seed table: %v", err)
	}
	snap, err := sdb.Snapshot(ctx)
	if err != nil {
		t.Fatalf("seed Snapshot: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 64)

	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				if _, err := sdb.Snapshot(ctx); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 5 {
			if err := sdb.Restore(ctx, snap); err != nil {
				errCh <- err
				return
			}
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Snapshot/Restore failed: %v", err)
	}
}
