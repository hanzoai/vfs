package vfs_test

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hanzo.ai/vfs"
	"hanzo.ai/vfs/internal/storetest"
	"hanzo.ai/vfs/journal"
	"hanzo.ai/vfs/pkg/backend"
)

func listAllKeys(t testing.TB, be backend.Backend) map[string]bool {
	t.Helper()
	objs, errCh := be.List(ctx, "")
	keys := map[string]bool{}
	for o := range objs {
		keys[o.Key] = true
	}
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
	return keys
}

func newMemWithClock(t testing.TB, start time.Time) (*storetest.Mem, vfs.Cipher, *vfs.Volume, func(time.Duration)) {
	t.Helper()
	be := storetest.NewMem()
	var mu sync.Mutex
	now := start
	be.SetClock(func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	})
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}
	c := vfs.Hybrid(newKey(t))
	if err := vfs.Create(ctx, cfg(be, c, 0)); err != nil {
		t.Fatal(err)
	}
	v, err := vfs.Attach(ctx, cfg(be, c, 1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { v.Close() })
	return be, c, v, advance
}

func TestCollectReclaimsUnreachableShardsAndPacks(t *testing.T) {
	be, c, v, advance := newMemWithClock(t, time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC))

	// Commit 1: write two chunked files and flush.
	dataA := content(1, 200<<10)
	dataB := content(2, 200<<10)
	write(t, v, vfs.RootInode, "a.bin", dataA)
	inB := write(t, v, vfs.RootInode, "b.bin", dataB)
	flush(t, v)

	// Simulate an orphan pack uploaded by an interrupted/aborted generation.
	orphanPack := "pack/12/12" + strings.Repeat("a", 30)
	if err := be.Put(ctx, orphanPack, bytes.Repeat([]byte("x"), 8192)); err != nil {
		t.Fatal(err)
	}

	// Commit 2: remove a.bin and flush so Commit 1's root shard becomes unreachable.
	if err := v.Remove(ctx, vfs.RootInode, "a.bin"); err != nil {
		t.Fatal(err)
	}
	flush(t, v)
	beforeCount := be.Count()

	// Within grace period: nothing must be deleted.
	advance(30 * time.Second)
	repYoung, err := v.Collect(ctx, vfs.CollectOptions{Grace: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if repYoung.ReclaimedShards != 0 || repYoung.ReclaimedPacks != 0 {
		t.Fatalf("reclaimed within grace: %+v", repYoung)
	}
	if repYoung.SkippedYoung == 0 {
		t.Fatalf("expected SkippedYoung > 0, got %+v", repYoung)
	}
	if be.Count() != beforeCount {
		t.Fatalf("object count changed within grace: %d -> %d", beforeCount, be.Count())
	}

	// Past grace + 1s store clock granularity: DryRun reports without deleting.
	advance(2 * time.Minute)
	repDry, err := v.Collect(ctx, vfs.CollectOptions{Grace: time.Minute, DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	if !repDry.DryRun || repDry.ReclaimedShards == 0 || repDry.ReclaimedPacks != 1 || repDry.ReclaimedBytes == 0 {
		t.Fatalf("dry-run expected reclaimable shards and 1 orphan pack, got %+v", repDry)
	}
	if be.Count() != beforeCount {
		t.Fatalf("dry-run deleted objects: %d -> %d", beforeCount, be.Count())
	}

	// Real sweep deletes unreachable shards and orphan pack, leaving live data intact.
	rep, err := vfs.Collect(ctx, cfg(be, c, 0), vfs.CollectOptions{Grace: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if rep.ReclaimedShards != repDry.ReclaimedShards || rep.ReclaimedPacks != repDry.ReclaimedPacks {
		t.Fatalf("real sweep (%d shards, %d packs) != dry-run (%d, %d)",
			rep.ReclaimedShards, rep.ReclaimedPacks, repDry.ReclaimedShards, repDry.ReclaimedPacks)
	}
	if be.Count() >= beforeCount {
		t.Fatalf("expected object count to drop: before=%d after=%d", beforeCount, be.Count())
	}
	if listAllKeys(t, be)[orphanPack] {
		t.Fatalf("orphan pack %q was not reclaimed", orphanPack)
	}

	// Live data and tree integrity must be 100% intact.
	mustEqual(t, "b.bin", readAll(t, v, inB.ID), dataB)
	vr, err := v.Verify(ctx, vfs.VerifyOptions{})
	if err != nil {
		t.Fatalf("Verify after Collect failed: %v (%+v)", err, vr)
	}

	// Negative grace is rejected.
	if _, err := v.Collect(ctx, vfs.CollectOptions{Grace: -time.Second}); !errors.Is(err, fs.ErrInvalid) {
		t.Fatalf("negative grace error = %v, want fs.ErrInvalid", err)
	}
}

func TestCollectStoreClockGranularity(t *testing.T) {
	be, _, v, advance := newMemWithClock(t, time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC))

	write(t, v, vfs.RootInode, "tmp.bin", content(10, 128<<10))
	flush(t, v)
	orphanPack := "pack/34/34" + strings.Repeat("b", 30)
	if err := be.Put(ctx, orphanPack, []byte("uncommitted-pack")); err != nil {
		t.Fatal(err)
	}
	if err := v.Remove(ctx, vfs.RootInode, "tmp.bin"); err != nil {
		t.Fatal(err)
	}
	flush(t, v)

	grace := 10 * time.Second
	// At grace + 500ms (still within grace + 1s S3 truncation margin): must NOT delete.
	advance(grace + 500*time.Millisecond)
	rep1, err := v.Collect(ctx, vfs.CollectOptions{Grace: grace})
	if err != nil {
		t.Fatal(err)
	}
	if rep1.ReclaimedShards != 0 || rep1.ReclaimedPacks != 0 {
		t.Fatalf("deleted within 1s store clock granularity margin: %+v", rep1)
	}

	// Advance 501ms more -> grace + 1s + 1ms: strictly past cutoff, MUST delete.
	advance(501 * time.Millisecond)
	rep2, err := v.Collect(ctx, vfs.CollectOptions{Grace: grace})
	if err != nil {
		t.Fatal(err)
	}
	if rep2.ReclaimedShards == 0 || rep2.ReclaimedPacks != 1 {
		t.Fatalf("expected reclamation past grace+1s, got %+v", rep2)
	}
}

func TestCollectPreservesRetainedSnapshots(t *testing.T) {
	be, c, v, advance := newMemWithClock(t, time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC))

	// Commit 1: snapshot target. Collect Commit 0's empty root shard first so
	// snapKeys is the exact set of objects reachable from snapHead.
	snapData := content(21, 160<<10)
	write(t, v, vfs.RootInode, "snap.bin", snapData)
	flush(t, v)
	advance(2 * time.Minute)
	if _, err := vfs.Collect(ctx, cfg(be, c, 0), vfs.CollectOptions{Grace: time.Minute}); err != nil {
		t.Fatal(err)
	}
	snapHead := v.Head()
	snapKeys := listAllKeys(t, be)

	// Commit 2: remove snap.bin and add ephemeral.bin.
	if err := v.Remove(ctx, vfs.RootInode, "snap.bin"); err != nil {
		t.Fatal(err)
	}
	write(t, v, vfs.RootInode, "ephemeral.bin", content(22, 160<<10))
	flush(t, v)

	// Commit 3: remove ephemeral.bin and write live.bin, making Commit 2's shards
	// unreachable from both Commit 3 and snapHead.
	if err := v.Remove(ctx, vfs.RootInode, "ephemeral.bin"); err != nil {
		t.Fatal(err)
	}
	write(t, v, vfs.RootInode, "live.bin", content(23, 160<<10))
	flush(t, v)

	advance(5 * time.Minute)

	// Collect while retaining snapHead: unreachable Commit 2 shards must be reclaimed,
	// while EVERY shard and pack from snapHead must remain in the store.
	rep, err := vfs.Collect(ctx, cfg(be, c, 0), vfs.CollectOptions{
		Grace:    time.Minute,
		Retained: []vfs.Head{snapHead},
	})
	if err != nil {
		t.Fatal(err)
	}
	if rep.ReclaimedShards == 0 {
		t.Fatalf("expected unreachable non-snapshot shards to be reclaimed, got %+v", rep)
	}
	afterKeys := listAllKeys(t, be)
	for k := range snapKeys {
		if !afterKeys[k] {
			t.Fatalf("retained snapshot object %q was deleted!", k)
		}
	}

	// Once the snapshot is released, its superseded shards are reclaimed.
	rep2, err := vfs.Collect(ctx, cfg(be, c, 0), vfs.CollectOptions{Grace: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if rep2.ReclaimedShards == 0 {
		t.Fatalf("expected released snapshot shards to be reclaimed, got %+v", rep2)
	}
	if _, err := v.Verify(ctx, vfs.VerifyOptions{}); err != nil {
		t.Fatalf("Verify failed: %v", err)
	}
}

func TestCollectLeavesUnknownAndExtUntouched(t *testing.T) {
	be, _, v, advance := newMemWithClock(t, time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC))

	if err := v.PutExt(ctx, "myext", []byte("k1"), []byte("ext-payload")); err != nil {
		t.Fatal(err)
	}
	extKey, err := v.ExtKey("myext", []byte("k1"))
	if err != nil {
		t.Fatal(err)
	}

	// Plant unknown and malformed keys under meta/, pack/, and top-level (SPEC 3.1).
	unknownKeys := []string{
		"meta/00/not-a-valid-shard-hash",
		"meta/aa/" + strings.Repeat("b", 64), // prefix mismatch
		"pack/00/short",
		"other/custom-object",
	}
	for _, k := range unknownKeys {
		if err := be.Put(ctx, k, []byte("keep-me")); err != nil {
			t.Fatal(err)
		}
	}

	advance(5 * time.Minute)
	rep, err := v.Collect(ctx, vfs.CollectOptions{Grace: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(unknownKeys)
	if !slices.Equal(rep.Unknown, unknownKeys) {
		t.Fatalf("Unknown = %v, want %v", rep.Unknown, unknownKeys)
	}

	// All unknown keys and the valid ext object must still exist untouched.
	keys := listAllKeys(t, be)
	if !keys[extKey] {
		t.Fatalf("valid extension object %q was deleted", extKey)
	}
	for _, k := range unknownKeys {
		if !keys[k] {
			t.Fatalf("unknown key %q was deleted", k)
		}
	}
	gotExt, err := v.GetExt(ctx, "myext", []byte("k1"))
	if err != nil || string(gotExt) != "ext-payload" {
		t.Fatalf("GetExt = %q, %v", gotExt, err)
	}
}

func TestCollectDeposedWriterOrphansAndTakeover(t *testing.T) {
	be, c, v1, advance := newMemWithClock(t, time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC))

	write(t, v1, vfs.RootInode, "old.bin", content(31, 180<<10))
	flush(t, v1)

	// Simulate orphan pack & shard left by a deposed writer before takeover.
	orphanPack := "pack/ab/ab" + strings.Repeat("c", 30)
	orphanShard := "meta/cd/cd" + strings.Repeat("e", 62)
	if err := be.Put(ctx, orphanPack, []byte("deposed-pack-bytes")); err != nil {
		t.Fatal(err)
	}
	if err := be.Put(ctx, orphanShard, []byte("deposed-shard-bytes")); err != nil {
		t.Fatal(err)
	}

	// Writer 2 takes over at round 2, replaces old.bin with new.bin.
	v2, err := vfs.Attach(ctx, cfg(be, c, 2))
	if err != nil {
		t.Fatal(err)
	}
	defer v2.Close()

	if err := v2.Remove(ctx, vfs.RootInode, "old.bin"); err != nil {
		t.Fatal(err)
	}
	newData := content(32, 180<<10)
	inNew := write(t, v2, vfs.RootInode, "new.bin", newData)
	flush(t, v2)

	// Advance clock past grace and collect.
	advance(5 * time.Minute)
	rep, err := v2.Collect(ctx, vfs.CollectOptions{Grace: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if rep.ReclaimedPacks != 1 || rep.ReclaimedShards < 2 {
		t.Fatalf("expected deposed orphan pack + old/orphan shards reclaimed, got %+v", rep)
	}
	keys := listAllKeys(t, be)
	if keys[orphanPack] || keys[orphanShard] {
		t.Fatalf("orphan objects still present after Collect")
	}

	mustEqual(t, "new.bin", readAll(t, v2, inNew.ID), newData)
	if _, err := v2.Verify(ctx, vfs.VerifyOptions{}); err != nil {
		t.Fatalf("Verify after takeover+GC failed: %v", err)
	}
}

func TestCollectConcurrentWritesAndTriggerCollect(t *testing.T) {
	_, _, v, advance := newMemWithClock(t, time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC))

	const numFiles = 12
	var (
		expected   = make([][]byte, numFiles)
		inodes     = make([]vfs.InodeID, numFiles)
		stop       atomic.Bool
		wg         sync.WaitGroup
		gcRuns     atomic.Int64
		gcErrMu    sync.Mutex
		gcFirstErr error
	)

	// Create initial files.
	for i := range numFiles {
		expected[i] = content(uint64(100+i), 80<<10)
		inodes[i] = write(t, v, vfs.RootInode, fmt.Sprintf("f-%02d.bin", i), expected[i]).ID
	}
	flush(t, v)

	// Background async GC loop using TriggerCollect while writers mutate & flush.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			ch1 := v.TriggerCollect(ctx, vfs.CollectOptions{Grace: 10 * time.Second})
			ch2 := v.TriggerCollect(ctx, vfs.CollectOptions{Grace: 10 * time.Second})
			r2 := <-ch2
			if r2.Err != nil && !errors.Is(r2.Err, vfs.ErrCollectInProgress) {
				gcErrMu.Lock()
				if gcFirstErr == nil {
					gcFirstErr = r2.Err
				}
				gcErrMu.Unlock()
			}
			r1 := <-ch1
			if r1.Err != nil {
				gcErrMu.Lock()
				if gcFirstErr == nil {
					gcFirstErr = r1.Err
				}
				gcErrMu.Unlock()
				return
			}
			gcRuns.Add(1)
			time.Sleep(2 * time.Millisecond)
		}
	}()

	// Concurrent writer overwriting files and flushing while store clock advances.
	for round := range 8 {
		for i := range numFiles {
			data := content(uint64(1000+round*100+i), 80<<10)
			f, err := v.Open(ctx, inodes[i])
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteAt(ctx, data, 0); err != nil {
				f.Close()
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			expected[i] = data
		}
		flush(t, v)
		advance(30 * time.Second)
	}

	stop.Store(true)
	wg.Wait()
	if gcFirstErr != nil {
		t.Fatalf("concurrent TriggerCollect error: %v", gcFirstErr)
	}
	if gcRuns.Load() == 0 {
		t.Fatalf("expected at least 1 concurrent GC run")
	}

	// Final GC pass and full verification of every live file.
	advance(time.Minute)
	if _, err := v.Collect(ctx, vfs.CollectOptions{Grace: 10 * time.Second}); err != nil {
		t.Fatal(err)
	}
	for i := range numFiles {
		mustEqual(t, fmt.Sprintf("f-%02d.bin", i), readAll(t, v, inodes[i]), expected[i])
	}
	if _, err := v.Verify(ctx, vfs.VerifyOptions{}); err != nil {
		t.Fatalf("Verify after concurrent writes + GC failed: %v", err)
	}
}

func TestJournalReclaimAccounting(t *testing.T) {
	dir := t.TempDir()
	disk, err := storetest.Disk(dir)
	if err != nil {
		t.Fatal(err)
	}
	j, err := journal.Open(dir, journal.Options{
		Lineage:   []byte("test-lineage"),
		Segment:   64 << 10,
		Capacity:  1 << 20,
		Disk:      disk,
		Published: 0,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	// Append enough records to span at least 3 segments.
	payload := bytes.Repeat([]byte("j"), 16<<10)
	var lastSeq uint64
	for range 12 {
		seq, err := j.Append(ctx, payload)
		if err != nil {
			t.Fatal(err)
		}
		lastSeq = seq
	}
	if err := j.Sync(ctx, lastSeq); err != nil {
		t.Fatal(err)
	}

	// Publish only the first 8 records; leave 9..12 unpublished.
	if err := j.Publish(8); err != nil {
		t.Fatal(err)
	}
	segsAvail, bytesAvail := j.Reclaimable()
	if segsAvail == 0 || bytesAvail == 0 {
		t.Fatalf("expected reclaimable segments > 0, got segs=%d bytes=%d", segsAvail, bytesAvail)
	}
	if err := j.Reclaim(); err != nil {
		t.Fatal(err)
	}
	st := j.Stats()
	if st.ReclaimedSegments == 0 || st.ReclaimedBytes == 0 {
		t.Fatalf("expected ReclaimedSegments/Bytes > 0, got %+v", st)
	}

	// Unpublished records 9..12 must still replay intact.
	var replayed []uint64
	if err := j.Replay(func(r journal.Record) error {
		replayed = append(replayed, r.Seq)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	want := []uint64{9, 10, 11, 12}
	if !slices.Equal(replayed, want) {
		t.Fatalf("replayed = %v, want %v", replayed, want)
	}
}

func TestCollectGCP99Interference(t *testing.T) {
	be, _, v, advance := newMemWithClock(t, time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC))

	// Seed 200 unreachable orphan objects to give the collector real sweep work.
	for i := range 200 {
		k := fmt.Sprintf("pack/%02x/%02x%030x", i%256, i%256, i+1)
		if err := be.Put(ctx, k, bytes.Repeat([]byte{byte(i)}, 4096)); err != nil {
			t.Fatal(err)
		}
	}
	advance(10 * time.Minute)

	in := write(t, v, vfs.RootInode, "lat.bin", content(50, 64<<10))
	flush(t, v)

	measureWrites := func(n int) time.Duration {
		f, err := v.Open(ctx, in.ID)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		buf := content(51, 4096)
		durs := make([]time.Duration, n)
		for i := range n {
			start := time.Now()
			if _, err := f.WriteAt(ctx, buf, int64((i%16)*4096)); err != nil {
				t.Fatal(err)
			}
			durs[i] = time.Since(start)
		}
		sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
		return durs[int(float64(n)*0.99)]
	}

	baselineP99 := measureWrites(200)

	// Run online Collect concurrently with another 200 writes.
	gcCh := v.TriggerCollect(ctx, vfs.CollectOptions{Grace: time.Minute, Concurrency: 4})
	underGCP99 := measureWrites(200)
	res := <-gcCh
	if res.Err != nil {
		t.Fatalf("Collect during latency test failed: %v", res.Err)
	}
	if res.Report.ReclaimedPacks < 200 {
		t.Fatalf("expected 200 orphan packs reclaimed, got %d", res.Report.ReclaimedPacks)
	}
	t.Logf("write p99: baseline=%v under_gc=%v (reclaimed %d packs)", baselineP99, underGCP99, res.Report.ReclaimedPacks)
	// Writes must never stall waiting on GC (keep under-GC p99 well under 50ms).
	if underGCP99 > 50*time.Millisecond {
		t.Fatalf("GC caused excessive write p99 latency: baseline=%v under_gc=%v", baselineP99, underGCP99)
	}
}
