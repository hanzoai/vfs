package vfs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/luxfi/age"

	"github.com/hanzoai/vfs/internal/storetest"
	"github.com/hanzoai/vfs/journal"
)

// A claim can land and be superseded before its Attach has started its journal: the next
// owner, on this node, replays the journal of the Round it took the Volume from, and holds that
// directory while it does. The claimant that was fenced while it started is told so, with
// ErrStaleRound, as a claimant that lost the race outright is, and not that a journal it never
// had is in use (TestRacingClaims hit this about once in twenty runs).
func TestAClaimFencedWhileItStartsIsStale(t *testing.T) {
	ctx := context.Background()
	k, err := age.GenerateHybridIdentity()
	if err != nil {
		t.Fatal(err)
	}
	c := Hybrid(k)
	mem := storetest.NewMem()
	dir := t.TempDir()
	conf := func(be *storetest.Hook, r uint64) Config {
		cfg := Config{Backend: mem, Cipher: c, Round: r, Journal: filepath.Join(dir, "journal"), JournalCapacity: 16 << 20, Disk: storetest.Disk}
		if be != nil {
			cfg.Backend = be
		}
		return cfg
	}
	if err := Create(ctx, conf(nil, 0)); err != nil {
		t.Fatal(err)
	}

	var next *Volume
	var held *journal.Journal
	once := false
	hook := &storetest.Hook{Backend: mem, After: func(op, key string) error {
		if op != "putver" || key != headKey || once {
			return nil
		}
		once = true // the claim at Round 13 has landed; its Attach has not started its journal
		w, err := Attach(ctx, conf(nil, 14))
		if err != nil {
			t.Errorf("the next owner: %v", err)
			return nil
		}
		next = w
		name := w.journalOf(13)
		if err := os.MkdirAll(name.at.dir, 0o700); err != nil {
			t.Error(err)
			return nil
		}
		opt, err := w.journalOptions(name.at.dir, name.lineage, w.head.Journal)
		if err != nil {
			t.Error(err)
			return nil
		}
		if held, err = journal.Open(name.at.dir, opt); err != nil { // as its replay of Round 13 does
			t.Error(err)
		}
		return nil
	}}
	_, err = Attach(ctx, conf(hook, 13))
	if held != nil {
		held.Close()
	}
	if next != nil {
		defer next.Close()
	}
	if !once || next == nil || held == nil {
		t.Fatal("the race was not set up")
	}
	if !errors.Is(err, ErrStaleRound) || !errors.Is(err, journal.ErrLocked) {
		t.Fatalf("a claim fenced while it started: %v, want ErrStaleRound and journal.ErrLocked", err)
	}

	// Negative case: a locked journal directory with NO superseding claim stays journal.ErrLocked.
	name15 := next.journalOf(15)
	if err := os.MkdirAll(name15.at.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	opt15, err := next.journalOptions(name15.at.dir, name15.lineage, next.head.Journal)
	if err != nil {
		t.Fatal(err)
	}
	held15, err := journal.Open(name15.at.dir, opt15)
	if err != nil {
		t.Fatal(err)
	}
	defer held15.Close()
	_, err = Attach(ctx, conf(nil, 15))
	if !errors.Is(err, journal.ErrLocked) || errors.Is(err, ErrStaleRound) {
		t.Fatalf("an unfenced locked journal: %v, want journal.ErrLocked without ErrStaleRound", err)
	}
}
