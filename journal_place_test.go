package vfs_test

import (
	"errors"
	"io/fs"
	"testing"
	"time"

	"github.com/hanzoai/vfs"
	"github.com/hanzoai/vfs/internal/storetest"
)

// A copy of a Volume keeps the Volume's id: every shard and chunk is sealed to it. Two places
// holding one Volume on one node must not share a journal, or the Round one place recorded
// finds the journal the other left, replays its unpublished changes into the wrong place and
// takes the journal away from the Volume that acknowledged them.
//
// Here the original's journal of Round 2 holds a change acknowledged and not published; the
// copy, resealed at Round 2, is then attached at Round 3. The copy must not see the change,
// and the original must still replay it.
func TestACopyDoesNotReplayTheOriginalsJournal(t *testing.T) {
	mem, c, v, _ := pair(t, nil, func(c *vfs.Config) { c.Bound = time.Hour })
	flush(t, v)
	dst := storetest.NewMem()
	resealCopy(t, mem, dst, nil)
	if err := vfs.Reseal(ctx, cfg(dst, c, 2), mem.String()); err != nil {
		t.Fatal(err)
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}

	o, err := vfs.Attach(ctx, cfg(mem, c, 2))
	if err != nil {
		t.Fatal(err)
	}
	secret := content(9, 40_000)
	write(t, o, vfs.RootInode, "secret", secret)
	if err := o.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := o.Close(); err != nil { // acknowledged, in the journal of Round 2, not published
		t.Fatal(err)
	}

	cp, err := vfs.Attach(ctx, cfg(dst, c, 3))
	if err != nil {
		t.Fatal(err)
	}
	if rec := cp.Recovery(); rec.Replayed != 0 {
		t.Fatalf("the copy replayed %d changes it never made", rec.Replayed)
	}
	if _, err := cp.Lookup(ctx, vfs.RootInode, "secret"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the copy holds the original's unpublished file: %v", err)
	}
	if err := cp.Close(); err != nil {
		t.Fatal(err)
	}

	back, err := vfs.Attach(ctx, cfg(mem, c, 3))
	if err != nil {
		t.Fatal(err)
	}
	defer back.Close()
	if rec := back.Recovery(); rec.Lost || rec.Replayed == 0 {
		t.Fatalf("the original lost what it acknowledged: %+v", rec)
	}
	mustEqual(t, "secret", readAll(t, back, mustLookup(t, back, "secret").ID), secret)
}
