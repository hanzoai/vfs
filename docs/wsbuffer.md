# WSBuffer — partial-write absorption for the journal's foreground writes

What a scrap buffer between the journal and its segment files does to the pages the media
writes, measured on this tree. Refs #58 (HIP-1344, Wave 1 #7).

The journal hands the file layer one `WriteAt` per batch, and a batch is written wherever the
previous one ended. Under concurrency a sync round carries several short batches, each at an
offset the writer did not choose, so a media that writes whole 4 KiB pages must round both ends
of every one of them out to the page: the bytes the journal writes are its logical bytes, the
bytes the media writes are those rounded out twice per batch. Handing the media one run instead
of several pieces removes the boundaries between them. That is what `pkg/wsbuffer` does, and
what it counts.

## 1. Paper and license audit

- **Primary research**: Yekang Zhan, Tianze Wang, Zheng Peng, Haichuan Hu, Jiahao Wu, Xiangrui
  Yang, Qiang Cao (Huazhong University of Science and Technology), Hong Jiang (University of
  Texas at Arlington), Jie Yao (Huazhong University of Science and Technology).
  *Rearchitecting Buffered I/O in the Era of High-Bandwidth SSDs.* 24th USENIX Conference on
  File and Storage Technologies (FAST '26), Santa Clara, CA, February 2026, pp. 579–595,
  ISBN 978-1-939133-53-3.
  <https://www.usenix.org/conference/fast26/presentation/zhan>
- **Design, as the paper describes it**: a *scrap buffer* holds the small and unaligned parts of
  a write in memory; the large and aligned parts go straight to the device; dirty data is
  flushed in two stages, opportunistically, so the flush that a sync needs has little left to do.
- **What is implemented here**: the first two. A `journal.Disk` that holds a write until the
  next one continues it, overwrites it, or a sync, a read, a writeback hint or a full window
  ends the grace period. The third is implemented in the form the journal's own contract allows
  (§4.5): the writeback hint takes the window out of the writer's path instead of waiting for
  the media, which is what keeps a sync through this layer from costing more than a sync without
  it.
- **License**: this is a clean-room implementation from the published description. No artifact,
  patch or source of the paper's implementation was fetched, read or copied; the package is
  Apache-2.0 like the rest of this tree, and it carries no code under another license.
- **Patents**: not searched. Nothing here is claimed as novel; the mechanism is the paper's.

## 2. Matched baselines

The baseline is `journal` `main` on the same tree, the same Go runtime, the same disk and the
same second: `tools/wsbufferbench` runs both modes alternately, and each mode differs from the
other in one option (`wsbuffer.Options{Run}`). The mode called `through` is the journal writing
straight to `journal.Files`; it passes through the same counters, so the counters themselves are
not the difference.

`journal/bench` is the tree's own baseline and stays the authority for the absolute numbers
against plain and grouped files. It is `main_linux.go`, so on this machine (darwin/arm64) it does
not build:

    go build ./journal/bench/
    # package github.com/hanzoai/vfs/journal/bench: build constraints exclude all Go files

Absolute throughput against plain files is therefore **NO_MEDIDO** here. The ratio this document
publishes is journal-with-layer over journal-without-layer, which needs no second binary.

## 3. Falsifiable hypothesis and failure modes

- **H1 — the layer removes pages.** For one workload, `Stats.Pages < Stats.RefPages`.
  *Refuted if* the layer writes as many pages as the journal asked for, which is what it must do
  when every write is already page aligned and no two are contiguous.
- **H2 — the amplification is `1 + P/E[batch]`.** With pages of `P` bytes and a mean batch of
  `E[batch]` bytes, each batch wastes on average one page at its ends. *Refuted if* the measured
  ratio of a mode without the layer departs from that bound by more than the spread between
  repetitions. It holds: §4.1's `through` rows report 1.257 and 1.251 at 469–531 calls for
  8,450,556 B (mean batch 15–18 KiB, bound 1.23–1.26).
- **H3 — the layer costs nothing on the fast path.** *Refuted by the pull request's head, and
  re-established by §4.5 only in its mechanical part:* on the media §4.3 was taken on, one sync
  per record made the buffered mode 76% slower (3.99 → 7.03 ms), because the flush happened on
  the sync path. With the drain the hint no longer writes on the caller (§4.5), which is the
  property the journal's contract asks of it; the end-to-end difference on this host is inside
  the noise of the instrument. The hypothesis stands for the hint, not for the window alone: a
  `Sync` still owes the media the bytes that arrived since the last hint.
- **Failure modes the layer must not have** (each has a test in §5): a byte written to the journal
  and never reaching the file; a byte reaching the file twice or out of order; a reader of a
  segment seeing less than the journal said it wrote; a sync returning before the window is on
  the file.

## 4. Measurements

Machine: arm64, 8 CPUs, macOS, Go 1.27.4, load average 6.35 at the start of the run — a shared
machine, so the absolute throughput and the latency of one row are not portable; the ratio
between the two modes of the same row is what the table is for. Raw rows: `docs/wsbuffer.csv`.
Each writer appends one record and waits for it durable; `every` is the records a writer appends
between its `Sync` calls, that is, how many batches a sync round carries.

Reproduce with

    go run ./tools/wsbufferbench -dir /var/tmp/wsbuffer -writers 8 -ops 256 -every 1 -rep 2 -header

### 4.1 Pages the media writes

8 writers, 4 KiB records, 2,048 records, 8,450,296 B of payload = 2,063 pages.

| every | mode | pages (run 1 / 2) | ratio | pages, journal `main` | removed vs `main` |
|---|---|---|---|---|---|
| 1 | through | 2,594 / 2,582 | 1.257 / 1.251 | — | — |
| 1 | window | 2,521 / 2,518 | 1.222 / 1.220 | 2,594 / 2,582 | **2.8%** |
| 8 | through | 2,175 / 2,173 | 1.054 / 1.053 | — | — |
| 8 | window | 2,130 / 2,130 | 1.032 / 1.032 | 2,175 / 2,173 | **2.1%** |
| 32 | through | 2,137 / 2,117 | 1.036 / 1.026 | — | — |
| 32 | window | 2,092 / 2,090 | 1.014 / 1.013 | 2,137 / 2,117 | **2.1% / 1.3%** |
| 8 (256 KiB window) | through | 2,181 / 2,190 | 1.057 / 1.062 | — | — |
| 8 (256 KiB window) | window | 2,128 / 2,128 | 1.031 / 1.031 | 2,181 / 2,190 | **2.4%–2.8%** |

The `every=32` row is the one where the two repetitions disagree most (2,092 against 2,137
in the first, 2,090 against 2,117 in the second): it is published as a pair rather than
collapsed, because a single figure there would hide a factor of 1.6 between the runs.

The window's own counterfactual is larger than `main`'s at `every=1` (2,888 pages asked for
against 2,594): the layer changes the timing of the writer, so the journal's group commit forms
smaller batches and asks for more calls (826 against 531). Both comparisons are published
because they answer different questions — 12.7% of the calls *its own run* made, 2.8% of the
pages *`main`* wrote.

### 4.2 What the layer does when a round is long

The regime the layer is for is the one where a sync round carries many batches. In
`TestScrapJournalHoldsTheSameVolume` (`wsbuffer_journal_test.go`) a Volume writes seven files,
the journal puts 13 to 38 calls into one round, and a second Volume replays them through the
layer. Five repetitions of that test (`-count=5`) on a machine at load ~50, in the order they ran:

| run | through: calls, pages, ratio | window: journal asked | window: 2 calls on the media |
|---|---|---|---|
| 1 | 39 calls, 123 pages, 1.454 | 17 calls, 101 pages | **86 pages, ratio 1.017** |
| 2 | 8 calls, 92 pages, 1.088 | 8 calls, 92 pages | **86, 1.017** |
| 3 | 18 calls, 102 pages, 1.206 | 25 calls, 109 pages | **86, 1.017** |
| 4 | 51 calls, 135 pages, 1.596 | 28 calls, 112 pages | **86, 1.017** |
| 5 | 38 calls, 122 pages, 1.442 | 11 calls, 95 pages | **86, 1.017** |

All ten runs wrote 346,467 B: the stream is the same, byte for byte, and both modes replay the
same 119 changes. What moves is the baseline — the journal's batching depends on scheduling, so
its own page count ranged over 92 to 135 in this set and over 97 to 122 in an earlier one — and
what the layer does not move is the result: 86 pages in five of five, 1.017 every time, and 2
calls on the media instead of 8 to 51. The workload's own bytes are 7 × 48,152 B, which is 84
pages if every file is written contiguously; the layer ends two pages off that floor where the
straight path ends 8 to 51 off it. The reduction is less a percentage of a fixed baseline than
the removal of the baseline's variance, and the spread between two sets of five is part of the
same fact: a single run of this test is not a number.

### 4.3 CPU and latency

Per record, from `cpu_us` over 2,048 records (µs of process CPU, one row's own measure):

| every | mode | CPU/record | p50 of a sync | records/s |
|---|---|---|---|---|
| 1 | through | 25.3 / 28.7 | 3.99 ms / 4.00 ms | 1,820 / 1,699 |
| 1 | window | 24.7 / 27.7 | 7.03 ms / 7.00 ms | 1,176 / 1,205 |
| 8 | through | 9.6 / 8.8 | 4.02 ms / 6.06 ms | 9,595 / 8,399 |
| 8 | window | 10.7 / 8.9 | 7.95 ms / 7.96 ms | 7,912 / 7,497 |
| 32 | through | 9.9 / 12.1 | 16.59 ms / 17.38 ms | 16,265 / 12,155 |
| 32 | window | 12.0 / 13.7 | 12.55 ms / 11.89 ms | 14,338 / 14,431 |

No CPU cost is visible at `every=1`. At `every=32` the buffered mode is 13–21% dearer in CPU, the
p50 of a sync is lower in both repetitions (12.6 / 11.9 ms against 16.6 / 17.4 ms) and the counted
throughput is mixed (14,338 / 14,431 against 16,265 / 12,155 records/s): at that rate the fsync of
a round no longer waits behind a chain of small writes, and what is left is noise from a shared
machine.

Those rows are the layer before the hint drain of §4.5: the window is flushed on the caller's
path, which is the 4.0 → 7.0 ms step at `every=1`.

### 4.4 The same workload through the other layer

#93 ships a layer at the same place in the stack — a `journal.Disk` — so the workload of §4.2 can
be driven through both. Two passthrough counters bracket each configuration (one directly under
the journal, one directly over the media), so "what the journal asked" and "what the files would
get" are counted the same way whatever sits between; the unwrapped row is the control and its two
counters agree. Five repetitions each, media side:

| configuration | calls on the media | pages | ratio | 5 of 5? |
|---|---|---|---|---|
| through | 6, 6, 16, 13, 7 | 90, 90, 100, 97, 91 | 1.064–1.182 | no |
| #93 as shipped (16 KiB capacity) | 7, 21, 19, 16, 6 | 91, 95, 94, 94, 90 | 1.064–1.123 | no |
| #93, capacity 1 MiB | 2 × 5 | 86 × 5 | 1.017 | yes |
| #93, capacity 1 MiB, `AlwaysCopy` | 2 × 5 | 86 × 5 | 1.017 | yes |
| this layer, 1 MiB window | 2 × 5 | 86 × 5 | 1.017 | yes |

All 25 runs wrote 346,467 B, replayed 119 changes into 7 paths and ended on the same snapshot. At
equal capacity the two layers are indistinguishable: the 1.017 is a property of holding a window
and emitting aligned runs, not of either codebase, and two independent implementations reaching
it is the strongest evidence the study has that the mechanism is real. The bypass path makes no
difference here because the writes are unaligned at both ends by construction, so nothing
qualifies for it.

At its shipped default of 16 KiB the other layer does not move this workload — 90 to 95 pages
against a baseline of 90 to 100, inside the baseline's own spread — which follows from the batch
geometry: 512 to 5,108 B at offsets nobody chose cannot be aligned by a buffer that small. This
row is the reason the window's size is part of the claim and not a tuning detail.

#117 is not measurable this way: its tree is a self-contained WAL rather than a `journal.Disk`, so
this workload cannot drive it without adopting its write path. No number is claimed for it.

### 4.5 The hint drain: the window leaves on the hint, not on the sync

§6.3 and §7.2 named the defect and the cure — the flush sat on the sync path because `Writeback`
waited for the media instead of hinting. This branch takes the window out of the writer's path on
the hint and hands it to a drainer goroutine, so `Writeback` costs the writer no media write and
the next `Sync` hands over a barrier instead of doing the media write itself.

**What is established mechanically.** On the pull request's head, `Writeback` writes the held
window to the media on the caller's goroutine; with the drain it queues the window and returns.
`TestScrapWritebackDoesNotWaitForTheMedia` asserts exactly that — `Writeback` returns while a
media that takes nothing has taken nothing, and `Sync` is the call that then waits — and it fails
on the head with *"Writeback waited for a media that takes nothing: it is not a hint"*. That is
the property the journal's contract asks for (`disk.go:41-45`: "without waiting and without any
guarantee"), and it holds however fast the media is.

**What the wall clock says.** Two binaries from the same tree, one at the head and one with the
drain, run alternately in the same session so a busy machine moves both halves together. The
estimator is the pair inside one repetition — window p50 over through p50 — because the raw
medians drift by tens of percent between repetitions, as §4.3's `every=32` column already shows.
A pair is one invocation of each binary back to back:

| configuration | pairs | window / through, head | with the drain | pairs improved | control drift |
|---|---|---|---|---|---|
| `every=1`, 1,600 records | 9 | 1.071 | 0.954 | 6 | +2.7% |
| `every=1`, 2,048 records (§4.3's flags) | 18 | 1.201 | 1.086 | 11 | +7.7% |
| `every=32`, 1,600 records | 5 | 0.805 | 0.709 | — | +33% |

Both `every=1` datasets move the median ratio down by 0.12–0.16 and 17 of their 27 pairs improve,
while the `through` control — code that did not change — reads slower in the second half both
times, so the host was drifting against the drain and the improvement is not drift. The per-pair
scatter is nevertheless larger than the effect (individual pairs run from −0.76 to +0.66), so this
instrument **bounds** the gain rather than proving a target: on this host the drain is worth
roughly a tenth of the layer's sync cost, not the whole of it.

That is why the 4.0 → 7.0 ms step of §4.3 is not claimed as recovered. The same binary and the
same flags measure the head at 1.071 and 1.201 here, against the 1.76 the table publishes: the
step is a property of the media §4.3 was taken on, not of the code. The prediction that follows is
falsifiable and cheap — the slower the media, the larger the gap the drain removes, and on a media
that takes nothing the gap is unbounded, which is the case the test above drives.

Write amplification did not pay for it. Window pages 1,884 → 1,864 at 1,600 records and
2,418 → 2,395 at 2,048, with fewer media calls (274 → 253 and 355 → 333): the windows the drainer
takes out are the ones that were already coalesced, and the `ref_ratio` against the same workload
without the layer moves 1.169 → 1.156 and 1.172 → 1.161.

What the hint buys is bounded by where the hints are: `journal` asks the system to write out once
per MiB (`journal.go:194`), so at `every=1` roughly one hint arrives per 256 records. The drain
moves the *hint-time* flush off the writer's path, not every flush — a `Sync` still owes the media
the bytes that arrived since the last hint, which is why the ratio stays above 1.

## 5. Evidence and safety

- **Byte identity**: the counters prove it per row. `Stats.Bytes == Stats.RefBytes` in all 16 rows
  of `docs/wsbuffer.csv`; a lost, doubled or reordered byte would break that identity. The unit
  test `TestScrapWritesTheSameBytes` compares two directories byte for byte, written through the
  layer and written straight.
- **Concurrency**: `TestScrapConcurrent` writes 8 × 64 records from 8 goroutines through one
  layer and compares the result byte for byte; the package passes `go test -race`.
- **Replay**: a Volume that closes with unpublished changes leaves them in its journal, and the
  Volume that takes over reads them back through the same wrapped `File`. `ReadAt` writes the
  window first, so a replay cannot read short.
  `TestScrapJournalHoldsTheSameVolume` proves the tree, the journal watermarks and the inode
  count are identical with and without the layer, and that the changes really were replayed.
- **Clean close**: `TestScrapJournalAfterACleanClose` proves nothing is replayed twice when the
  journal ended with everything published.
- **Durability**: `Sync` flushes the window before it returns, so a record the journal calls
  durable is on the file. `Close` does the same, and `Disk.Close` flushes every file it handed
  out, including one the journal left open.
- **A crash after a sync loses nothing**: `TestScrapJournalSurvivesACrash` writes the workload
  through the layer in a second process, syncs it, and lets that process be killed with `SIGKILL`
  before any `Close`; this process then attaches to the journal the dead one left, over the same
  store, and replays **119 of 119 changes into 7 paths**, ending on the snapshot a run that
  publishes and closes normally produces. The receipt is falsifiable in one edit: remove the flush
  from the layer's `Sync` and the same test recovers nothing.
- **Bounded memory, measured from outside**: `TestScrapHoldsAtMostTwoWindows` puts a `journal.Disk`
  under the layer that swallows every write and records only what reached it, so what the journal
  handed over minus what the media saw is what the layer is holding. The bound is **two windows per
  `File`**, not one: a write of exactly `Run` bytes is captured rather than sent through, and the
  write that continues it is added before the flush is decided. On a 64-byte window the witness
  sequence attains 128 B (2·Run) and the no-window control peaks at the largest single write, so
  the measurement separates buffering from not buffering. At the default 1 MiB window that is at
  most 2 MiB transiently per open segment, and at most one window on return from a write. The
  drain of §4.5 keeps at most `maxOutstanding` windows queued before a writer is made to wait, and
  `TestScrapWritebackDoesNotWaitForTheMedia` proves the bound is not paid for with a stuck writer.
- **The hint is a hint**: `TestScrapWritebackIsAHint` calls `Writeback` on a window that is empty
  and then on one that is held, and requires that the next `Sync` and `ReadAt` still see every
  byte — a hint over an empty window must not wedge the next flush. `TestScrapWritebackDoesNotWaitForTheMedia`
  drives a media that takes nothing and requires `Writeback` to return anyway; it fails on the
  pull request's head, which is the defect §4.5 fixes.
- **Deadlock**: the drainer answers barriers on its own `done` channel and never takes `f.mu`
  while holding `qmu`, and `stop` is idempotent, so `Close` from either side drains the queue
  exactly once. `go test -race` over `./pkg/wsbuffer/` and `./journal/` is green, and the
  end-to-end bench is the instrument that found the two deadlocks the unit tests could not reach
  (§4.5): no test in `pkg/wsbuffer` called `Writeback` before this branch.
- **Multi-tenant isolation**: the layer holds no state across segments or Volumes — one `Disk` per
  journal directory (`Config.Disk` is called per directory), one window per `File`, keyed by the
  offset the journal passes in.
- **The CI selectors were run here, with one red that is not this change.** `go build` / `go vet`
  over the tree CI builds, the `GOOS=darwin` cross build, `gofmt -l` empty, the `unit` selector,
  `go test -race -short ./pkg/...` and `go test -race -short -run '^TestScrap' .` are green.
  `TestRacingClaims` failed once in the full `unit` run with `journal: directory is in use by
  another journal`; it flakes **1 of 8** runs when selected alone
  (`go test -short -count=1 -run '^TestRacingClaims$' .`), and it does not go through this layer —
  it calls the stock `cfg`, which leaves `Config.Disk` unset. Declared, not attributed.

## 6. Limits and negative regimes

1. **The page the journal's mark lives in cannot be merged.** Marks are 20 B at offsets 40 and 60
   of a segment's first page, while data is being written at the segment's end. A mark ends any
   open window and pays a page of its own in both modes; nothing in this layer can change that.
2. **A window boundary is a page boundary.** The default window is 1 MiB, the span after which
   the journal itself asks the system to start writing out, so the window ends where the journal
   is already splitting the stream. Each boundary costs one page per MiB, which is the 1.01–1.03
   floor the `every=32` rows sit at rather than the 1.00 an oracle would reach.
3. **The flush used to be on the sync path, and that cost latency.** Before §4.5, `Sync` had to
   flush the window itself before it could fsync, so at one sync per record the p50 of a sync went
   from ~4.0 ms to ~7.0 ms and the throughput dropped by a third (§4.3). The bytes written were
   fewer; the wait for the first one was longer. §4.5 takes the window out on the journal's own
   `Writeback` hint, so the hint no longer writes on the caller. Whether that recovers the step is
   a property of the media — the same binary and flags measure 1.054 here where the table
   publishes 1.76 (§4.5) — so §4.3 is quoted as measured, not as a general claim.
4. **A smaller window does not buy the latency back** (2.4% of pages removed at 256 KiB against
   2.1% at 1 MiB, with the same p50): the window usually does not fill between two syncs at this
   rate, so the flush lands on the sync path whatever the window is. This is still the limit after
   §4.5 — the drain removes the *hint-time* flush from the writer's path, not the flush a `Sync`
   owes for bytes that are still only in memory.
5. **Throughput against plain files is not measured here** (§2).
6. **A crash before the sync loses the window.** The window is memory: a process that dies with
   bytes in it loses them as it loses any write it had not started, and a replay then finds the
   journal up to the last sync. That is the contract the journal's own writeback hint already
   has; the crash test measures only the side a node is allowed to rely on, which is that after
   `Sync` returns the recovery is exact.
7. **These are counts of pages, not of device writes.** The kernel, the filesystem and the SSD
   each coalesce and split on their own; what this instrument measures is what the journal asks
   the file layer for, which is the part this tree decides.

## 7. Recommendation

1. **Ship the counters, not the coalescing, by default.** `wsbuffer.Options{Run: -1}` is a
   pass-through that counts: it changes nothing about what reaches the files and gives the
   journal a write-amplification number in every run. That is worth having in `journal`'s own
   tests and in `journal/bench`, independently of this experiment.
2. **The window leaves on the hint, not on a journal change.** §4.5 does in the layer what this
   section used to ask of `journal`: `Writeback` no longer waits for the media, so the window is
   handed to the drainer before the next `Sync` arrives and the sync only owes the media the bytes
   that arrived since the last hint. What remains a `journal` change is the hint *cadence*: one
   hint per MiB means the drain fires 256 records apart at `every=1`, so a denser hint would move
   more of the flush out of the writer's path. It is not needed for the property §4.5 establishes,
   and it is not in this branch.
3. **Do not adopt a window above 1 MiB.** The journal's own hint ends at 1 MiB; a larger window
   would be flushed by the hint anyway and would only make the sync-path flush bigger.

## 8. Reproduction

    go test -count=1 ./pkg/wsbuffer/                 # the layer, alone
    go test -count=1 -run TestScrapJournal -v .      # through a Volume, including replay
    go test -count=1 -count=5 -run TestScrapJournalHoldsTheSameVolume -v .   # the five runs
    go test -count=1 -run TestScrapJournalSurvivesACrash -v .   # a killed process, replayed
    go test -count=1 -run TestScrapHoldsAtMostTwoWindows -v ./pkg/wsbuffer/   # the memory bound
    # §4.4 is a measurement tree, not this branch: check out #93, copy pkg/wsbuffer/scrap.go
    # into it, and run the harness posted on the pull request.
    go run ./tools/wsbufferbench -dir /var/tmp/wsbuffer -writers 8 -ops 256 -every 1 -rep 2 -header

`docs/wsbuffer.csv` is four such invocations (`-every 1`, `-every 8`, `-every 32`, and `-every 8
-window 262144`), each with `-rep 2`, concatenated under one header.

Columns: `run` repetition; `mode` through (journal `main`) or window; `window` bytes the layer
holds (`-1` = write through); `records` appends; `ref_calls`/`ref_bytes`/`ref_pages` what the
journal asked the files for; `calls`/`bytes`/`pages` what reached them; `absorbed` writes merged
into a window and `flushed` windows written; `ref_ratio`/`ratio` pages × 4096 / bytes for each
column pair; `ops_s` records per second; `p50_us`/`p99_us` of the calls that waited for
durability; `cpu_us` process CPU for the whole run.
