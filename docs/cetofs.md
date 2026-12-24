# Redundant-Request Audit Across Host, FUSE, VFS, and Store (CETOFS)

Refs #44. Tracked by HIP-1345. Instrumentation and workload harness live in
`pkg/cetofs` (`trace.go`, `workloads.go`, `cetofs_test.go`), canonical
eliminations live directly in root `package vfs` (`file.go`, `coalesce.go`) and `pkg/mount` (`fuse_unix.go`), the reproducible CLI runner is
`tools/cetofsbench`, and raw measurements are in `docs/cetofs.csv`.

## 1. Primary Reference, Summary, and Clean-Room License Audit

* **Primary paper:** CETOFS (USENIX FAST '26) — method reference for auditing
  redundant work and boundary crossings between a host filesystem front-end and
  remote storage. Because CETOFS targets disaggregated NVMe-over-RDMA rather
  than an object store, its hardware numbers do not transfer to `hanzoai/vfs`;
  its methodology does: instrument every boundary per application operation,
  classify repeated requests, and eliminate only redundancy that protects no
  safety guarantee.
* **License & dependency audit:** All code in `pkg/cetofs`, `tools/cetofsbench`,
  `file.go`, `coalesce.go`, and `pkg/mount/fuse_unix.go` is an
  independent clean-room Apache-2.0 Go implementation using only the Go standard
  library and existing `hanzoai/vfs` modules. `go.mod` and `go.sum` are
  unchanged.

## 2. Canonical Architecture & Matched Baselines

All measurements run against the canonical `hanzoai/vfs` stack (`mount -> vfs.Volume -> backend.Backend`, zero parallel filesystem, zero wire-format changes, zero changes to `pkg/fence` CAS authority):

* **`plain-nvme`**: local filesystem directory on the host NVMe/disk running the
  identical four workloads beside every VFS number.
* **`vfs-baseline`**: canonical `*vfs.Volume` over `file://` backend wrapped by
  `cetofs.StoreTracer` with `SetCoalesceReads(false, 0)` and legacy
  `NodeStringLookuper` FUSE boundary (`Volume.Lookup` followed by a second
  `Volume.Stat`).
* **`vfs-cetofs`**: identical `*vfs.Volume` and store with
  `SetCoalesceReads(true, 64 KiB)` and
  `NodeRequestLookuper` (`Lookup` populates `fuse.LookupResponse.Attr` and
  single-writer `EntryValid`/`AttrValid` directly).

Reproduce locally:

```bash
go test -race -v ./pkg/cetofs/...
go test -tags fuse -v -run 'TestLookupPopulatesAttr|TestPolicy|TestInterrupt' ./pkg/mount
go run ./tools/cetofsbench -csv docs/cetofs.csv
```

## 3. Falsifiable Hypothesis & Expected Failure Modes

* **Hypothesis:** Instrumenting `FUSE -> Volume` and `Volume -> Store` across
  `npm-ci`, `checkout-5000`, `git-status`, and `go-build` will expose two
  high-leverage redundancies: (a) duplicate `Volume.Stat` calls after every
  FUSE `Lookup`, and (b) uncoalesced per-chunk `backend.GetRange` calls on
  multi-chunk files whose chunks reside in the same immutable 16 MiB pack.
  Eliminating both will reduce FUSE->VFS metadata calls by up to ~50% on
  lookup-heavy scans and reduce cold multi-chunk `GetRange` RPCs by >75%
  without weakening CAS, fenced-Head, or AEAD integrity.
* **Observed systems nuance (parallel worker permutation):** `Volume` seals
  FastCDC chunks concurrently across `Config.Workers` goroutines, so chunks of
  one sequential file land in the same pack in worker-completion order rather
  than file-offset order. Naive file-offset coalescing missed 5 of 6 contiguous
  frames; sorting uncached `locatedChunk` entries by `(packID, off)` before
  grouping runs collapsed 6 `GetRange` calls to 1.
* **Expected failure modes:**
  * Over-aggressive `CoalesceMaxGap` on fragmented packs could amplify bytes
    fetched; capped at `256 KiB` (`DefaultCoalesceGap = 64 KiB`) and total
    span capped at `maxCoalescedSpan = 4 MiB`.
  * Excessive FUSE `EntryValid`/`AttrValid` would only be unsafe under
    multi-writer mounts; `hanzoai/vfs` is strictly single-writer fenced by
    `Round`, and mutations through the mount update kernel state immediately.

## 4. Removed Redundancies & Guarantee Statements

| Removed / Audited Request | Boundary | Guarantee Previously Protected | Why Safe to Remove / Keep |
|---|---|---|---|
| Follow-up `Volume.Stat` after every FUSE `Lookup` | FUSE -> Volume (`pkg/mount/fuse_unix.go`) | **None.** `Volume.Lookup` already returns the authoritative `vfs.Inode` under `v.mu.RLock()`. | Upgrading `node` from `NodeStringLookuper` to `NodeRequestLookuper` populates `resp.Attr` directly from `vol.Lookup`. |
| Unset FUSE `EntryValid` / `Attr.Valid` timeouts | Kernel -> FUSE (`pkg/mount/fuse_unix.go`) | Multi-writer external mutation visibility (not applicable to single-writer fenced `Volume`). | `MountWithOptions` defaults to 1s `EntryValid`/`AttrValid`; local mutations invalidate kernel state immediately and external writers cannot mutate without fencing `Round`. |
| Separate per-chunk `backend.GetRange` for adjacent frames in the same pack | Volume -> Store (`file.go`, `coalesce.go`) | **None.** Integrity is per-chunk AEAD (`chunkAAD(v.id, id)`) + BLAKE3 (`sumChunk(plain) == id`), not per-RPC. | `fetchCoalesced` sorts uncached chunks by `(pack, off)`, merges runs within `CoalesceMaxGap` (<= 4 MiB span) into one `GetRange`, and still independently unseals and BLAKE3-verifies every frame. |
| `Get("head")` before conditional `PutIfVersion("head")` | Volume -> Store (`pkg/fence/fence.go`) | Fenced-Head round monotonicity. | **Already eliminated in steady state** by `fence.Store.known(key, round)` (`Get->CondPut = 0`). Kept intact; falls back to `Get` + round check on `ErrConflict` (`TestFencedHeadCASAndStaleRoundRejection`). |
| Duplicate concurrent shard `Get("meta/...")` | Volume -> Store (`shard.go`) | **None.** Shards are immutable content-addressed BLAKE3 objects. | **Already deduplicated** by `shards.cache` LRU + `shards.read` singleflight. |

## 5. Correctness, Concurrency, CAS, and Multi-Tenant Evidence

All tests pass under `go test -race`:

* `TestCoalescedReadsReduceGetRangeOnRealVolume`: confirms byte-for-byte
  identical reads on a cold 3 MiB multi-chunk file while collapsing store
  `GetRange` calls from **6 -> 1 (-83.3%)**.
* `TestFencedHeadCASAndStaleRoundRejection`: confirms steady-state commits
  issue **0** `Get`-before-`PutIfVersion`, transient `backend.ErrConflict`
  recovers cleanly via `Get` + CAS without data loss, and a round-2 takeover
  fences the round-1 writer with `vfs.ErrStaleRound`.
* `TestStaleLookupAndAttrInvalidation`: confirms write, truncate, rename, and
  remove immediately update `Lookup` and `Stat` with zero stale entries.
* `TestCrossTenantIsolationUnderCoalescedReads`: substitutes a real pack file
  from Tenant B into Tenant A's prefix and confirms `fetchCoalesced` rejects it
  via AEAD `chunkAAD` binding (zero cross-tenant decryption or leakage).
* `TestCoalescedReadsConcurrentAndSparse`: 6 concurrent readers over a sparse
  file with a 2 MiB zero hole pass cleanly under `-race`.
* `TestLookupPopulatesAttr` (`-tags fuse`): confirms `node.Lookup` populates
  `resp.Attr`, `EntryValid`, and `Attr.Valid` in one call.

## 6. Before/After Measurements (Authoring Host, Plain NVMe Beside Every Number)

Measured via `go run ./tools/cetofsbench -csv docs/cetofs.csv` (full dataset in
`docs/cetofs.csv`; authoring host figures, not Hanzo S3 production claims):

| Workload | Mode | AppOps | Elapsed (ms) | FUSE->VFS Ops | Ops/AppOp | VFS->Store Ops | Store/AppOp | GetRange | Get->CondPut | Boundary p95 (us) | Store p95 (us) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `npm-ci` | `plain-nvme` | 602 | 16.20 | 481 | 0.799 | 0 | 0.000 | 0 | 0 | 22.60 | 0.00 |
| `npm-ci` | `vfs-baseline` | 602 | 118.30 | 1090 | 1.811 | 11 | 0.018 | 7 | 0 | 5.26 | 400.73 |
| `npm-ci` | `vfs-cetofs` | 602 | 89.75 | 848 | 1.409 | 3 | 0.005 | 1 | 0 | 7.24 | 97.46 |
| `checkout-5000` | `plain-nvme` | 5003 | 81.31 | 5001 | 1.000 | 0 | 0.000 | 0 | 0 | 18.79 | 0.00 |
| `checkout-5000` | `vfs-baseline` | 5003 | 123.43 | 10060 | 2.011 | 10 | 0.002 | 5 | 0 | 8.19 | 303.75 |
| `checkout-5000` | `vfs-cetofs` | 5003 | 127.42 | 10058 | 2.010 | 6 | 0.001 | 1 | 0 | 7.79 | 243.59 |
| `git-status` | `plain-nvme` | 5101 | 9.84 | 5050 | 0.990 | 0 | 0.000 | 0 | 0 | 2.12 | 0.00 |
| `git-status` | `vfs-baseline` | 5101 | 9.48 | 10153 | 1.990 | 8 | 0.002 | 0 | 0 | 0.70 | 105.56 |
| `git-status` | `vfs-cetofs` | 5101 | 7.82 | 5102 | 1.000 | 9 | 0.002 | 0 | 0 | 1.00 | 99.82 |
| `go-build` | `plain-nvme` | 54 | 5.07 | 27 | 0.500 | 0 | 0.000 | 0 | 0 | 1606.38 | 0.00 |
| `go-build` | `vfs-baseline` | 54 | 20.82 | 110 | 2.037 | 7 | 0.130 | 6 | 0 | 6.64 | 420.36 |
| `go-build` | `vfs-cetofs` | 54 | 11.74 | 82 | 1.519 | 2 | 0.037 | 1 | 0 | 5.71 | 22.40 |

### HIP-1345 Status Update

* **Recommendation:** Qualify and enable `NodeRequestLookuper` in `pkg/mount`
  and `Volume.SetCoalesceReads` in `package vfs` as low-risk, format-compatible
  canonical improvements; keep `pkg/fence` steady-state cached-version CAS
  unchanged.
* **Limitations:** Measurements above use the local `file://` backend on the
  authoring host; remote S3 RTT will amplify the `GetRange` savings (6->1 RPCs
  saves 5 full S3 RTTs per cold multi-chunk read). Visor sentry->gofer->host
  tracing remains an external sandbox measurement when running inside
  `hanzoai/visor`.
