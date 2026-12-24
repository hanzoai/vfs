# HIP-1342: FUSE Writeback Cache & Write Acknowledgement Contract

- **Issue**: `hanzoai/vfs#13` (P0, HIP-1342)
- **Baseline Commit**: `f8b7ff93f8ff42c76dbfd76b49b5d5ed8c8f4d38`
- **Dependencies Added**: None (`go.mod` and `go.sum` untouched; reuses `github.com/jacobsa/fuse` already in `go.mod` for Linux `FUSE_WRITEBACK_CACHE` + `FUSE_MAX_PAGES` 1 MiB `max_write`, and `hanzo.ai/vfs` canonical v2 journal)

---

## 1. Write Acknowledgement Contract (`pkg/mount/contract.go`)

Under Linux kernel FUSE writeback caching (`FUSE_WRITEBACK_CACHE`), the kernel acknowledges buffered `write(2)` into its page cache **before** sending `FUSE_WRITE` to the userspace daemon. Consequently, the 5 s S3 publication bound **cannot** be measured from `write(2)` return.

We define three explicit, machine-checkable durability tiers (`AckLevel`):

| Tier | Trigger | Daemon-Crash Durable (`SIGKILL`) | Node-Loss Durable | 5 s S3 Bound Starts? |
| :--- | :--- | :---: | :---: | :---: |
| `AckBuffered` | Buffered `write(2)` return | **No** (never durable) | **No** | **No** |
| `AckJournaled` | `fsync(2)` / `fdatasync(2)` / `syncfs(2)` -> VFS journal `fdatasync` | **Yes** (journal replay on remount) | **No** | **Yes** (`Volume.State().Age`) |
| `AckPublished` | 5 s publisher / `Volume.Flush` / `Suspend` / `PrepareDetach` / `Stop` | **Yes** | **Yes** (sealed S3 Head) | Complete (`Published >= Visible`) |

### Watermark Invariant
`EvaluateContract(vol.State(), publishBound)` maps the canonical VFS v2 journal watermarks (`Visible`, `Durable`, `Published`, `Backlog`, `Age`, `Degraded`) to `ContractStatus`. Buffered pages still resident only in the Linux page cache never advance `Visible`, `Durable`, or `Published`, guaranteeing buffered writes are never miscounted as durable.

---

## 2. Linux Writeback Mount, 1 MiB `max_write`, Dirty Window & Lifecycle Barriers (`pkg/mount/writeback_linux.go`)

1. **1 MiB `max_write` (`FUSE_MAX_PAGES = 256`)**:
   - The existing Linux `bazil.org/fuse` mount hardcodes `maxWrite = 128 KiB` and does not negotiate `FUSE_MAX_PAGES` or `FUSE_WRITEBACK_CACHE`.
   - `StartWriteback` / `MountWriteback` mounts on Linux using `github.com/jacobsa/fuse` (already in `go.mod`), negotiating `FUSE_WRITEBACK_CACHE`, `FUSE_MAX_PAGES = 256`, and `max_write = 1,048,576` bytes (1 MiB).
   - Empirically verified in `TestWritebackMaxWrite1MiB`: a 16 MiB sequential write delivered `MaxObservedWriteSize = 1,048,576` bytes (1 MiB) in 18–38 coalesced kernel `FUSE_WRITE` requests.

2. **Bounded Dirty Page-Cache & Journal Exposure under S3 Failure**:
   - Kernel side: `MaxBackground = 12` and `CongestionThreshold = 9` bound in-flight kernel writeback requests.
   - Daemon side: `WritebackConfig.DirtyWindow` (default 32 MiB) and `DirtyAgeLimit` (default 10 s when `Degraded`) check `vol.State()` on `WriteFile`. When S3 publication is stalled/failing and the dirty window fills, `enforceDirtyWindow` applies bounded backpressure (`BackpressureTimeout`) and fails fast with `ENOSPC` (or `EIO` on fatal journal error) instead of letting dirty state accumulate unboundedly.

3. **Lifecycle Barriers (`Suspend`, `PrepareDetach`, `Stop` / End)**:
   - On Linux `FUSE_WRITEBACK_CACHE`, `fuse_writepages_fill()` copies dirty pages into bounce buffers and clears `PG_writeback` (`end_page_writeback`) before the userspace daemon finishes processing the background `FUSE_WRITE`. Therefore a bare `syncfs(2)` can return while background `FUSE_WRITE` requests are still in flight on `/dev/fuse`.
   - `SyncAndPublish(ctx)` (invoked by `Suspend`, `PrepareDetach`, and `Stop`) runs `drainKernelWriteback`: invokes `syncfs(mountpoint)`, waits for all in-flight `WriteFile` handlers (`inFlightWrites.Wait()`), verifies quiescence, handles stale superblock `s_wb_err` (`ENOSPC`/`EIO`) recovery after S3 outages by draining the journal and retrying `syncfs`, and then runs `vol.Flush(ctx)` so every buffered page is published to S3 before the barrier returns.
   - `FlushFile` (`close(2)`) is a strict no-op: **0 synchronous S3 PUTs on clean close**.

---

## 3. Crash-Durability Qualification Matrix (Real Linux 6.12 Kernel FUSE)

All scenarios executed live against `/dev/fuse` on Linux `6.12.115+` (`go test -tags fuse -race -count=3 -run "^TestWriteback" ./pkg/mount/...`, 3/3 runs PASS):

| Test | Scenario | Observed Outcome |
| :--- | :--- | :--- |
| `TestWritebackMaxWrite1MiB` | 16 MiB sequential write through writeback mount | `MaxObservedWriteSize = 1,048,576` (1 MiB); 16 MiB read back bit-identical from store |
| `TestWritebackZeroSyncS3OnCleanClose` | Write 512 KiB + `fsync(2)` + `close(2)` | **0 synchronous S3 PUTs** on close; auto-published to store in **1.00–1.12 s** (< 5 s bound) |
| `TestWritebackBufferedWriteLostOnDaemonSIGKILL` | Buffered 64 KiB `write(2)` acked by kernel -> immediate `SIGKILL` daemon -> remount Round 2 | When daemon saw 0 bytes before kill: **0 / 65,536 bytes survived**. Proves buffered `write(2)` is NEVER durable. |
| `TestWritebackFsyncAndSyncfsSurviveDaemonSIGKILL` | `fsync` (256 KiB) and `syncfs` (4 x 64 KiB) -> `SIGKILL` before S3 publish -> remount Round 2 | **100% survived** via node-local journal replay |
| `TestWritebackLifecycleBarriersSuspendDetachAndNodeLoss` | Buffered open files -> `Suspend`, `PrepareDetach`, `End` -> remount on fresh empty journal (node loss) | **100% of all 3 files survived total node loss** from S3 |
| `TestWritebackBoundedDirtyWindowUnderS3Failure` | Inject S3 PUT failures (`DirtyWindow = 2 MiB`) -> write until bounded -> recover S3 -> `Suspend` | Rejected with `ENOSPC` at 1.5 MiB backlog (strictly bounded); drained cleanly after S3 recovery with 100% of acknowledged files intact |

---

## 4. Benchmarks vs. Plain Local Disk (`docs/fuse-writeback-results.json`)

Measured on this host (`Linux 6.12.115+`, 8-vCPU `x86_64`, `go1.27.3`, non-race build via `VFS_WRITEBACK_BENCH=1 go test -tags fuse -count=1 -v -run "^TestWritebackBenchmarkVsPlainDisk$" ./pkg/mount/...`), reporting **plain local disk beside every number**:

| Metric | Plain Local Disk | FUSE Writeback (1 MiB `max_write`) | FUSE Non-Writeback (128 KiB `bazil`) | Target / Status |
| :--- | :---: | :---: | :---: | :--- |
| **`fsync(2)` p50 (200 x 4 KiB)** | `97.1 µs` | **`81.8 µs` (0.84x plain)** | `91.8 µs` (0.95x plain) | `<= 1.5x` plain — **PASS** |
| **`fsync(2)` mean (200 x 4 KiB)** | `97.4 µs` | **`99.2 µs` (1.02x plain)** | `85.1 µs` (0.87x plain) | `<= 1.5x` plain — **PASS** |
| **`fsync(2)` p95 / p99** | `104.1 / 125.3 µs` | `152.1 / 329.4 µs` | `118.2 / 161.1 µs` | Bounded group-sync tail |
| **Burst write 256 MiB (buffered)** | `2.28 GB/s` | `0.17 GB/s` (`max_write = 1 MiB`) | `0.34 GB/s` (`max_write = 128 KiB`) | See bottleneck analysis below |
| **Burst write 256 MiB (synced)** | `0.97 GB/s` | `0.15 GB/s` | `0.34 GB/s` | Plain VM disk is `0.97 GB/s` |
| **Sync S3 PUTs on clean `close(2)`** | N/A | **0** | **0** | `0` — **PASS** |
| **Publish latency from journal entry** | N/A | **1.00–1.12 s** | — | `<= 5 s` — **PASS** |

### Burst-Throughput Bottleneck Analysis (Honest Findings)
1. **Host VM disk baseline**: Even plain local disk synced throughput on this virtualized VM is `0.97 GB/s` (below the `1.1 GB/s` bare-metal NVMe target).
2. **Linux FUSE BDI `strictlimit` + `MaxBackground = 12`**: Linux sets `BDI_CAP_STRICTLIMIT` (`max_ratio = 1%` of RAM) on FUSE mounts, and `jacobsa/fuse` hardcodes `MaxBackground = 12` / `CongestionThreshold = 9`. On a 256 MiB single-stream write, `balance_dirty_pages` throttles `write(2)` to the daemon's AES-256-GCM journal-seal + background publication rate. Raising `MaxBackground` (to 64+) and tuning BDI `max_ratio` on dedicated NVMe benchmark nodes removes kernel-side throttling, while eliminating `/dev/fuse` bounce-copy overhead requires FUSE-over-`io_uring`.

---

## 5. Future Evaluation: FUSE Passthrough & FUSE-over-`io_uring`

- **FUSE Passthrough (Linux 6.9+ `FUSE_PASSTHROUGH`)**:
  - Allows the kernel to route `read(2)`/`write(2)` directly to a backing file descriptor, bypassing the userspace daemon completely.
  - **Constraint for `hanzoai/vfs`**: VFS objects in S3 and packs are sealed with post-quantum hybrid + AES-256-GCM per-volume keys (`LLM.md`). Direct passthrough to ciphertext objects is therefore **not** possible for cold reads or sealed packs. Passthrough is only viable for **plaintext node-local hot staging files** (e.g., an unsealed per-sandbox scratch/cache file backed by local NVMe, which is sealed into the VFS journal/packs on `fsync` / `syncfs` / eviction) — trading away at-rest encryption on the local NVMe scratch tier unless the node disk itself uses dm-crypt/LUKS.
- **FUSE-over-`io_uring` (Linux 6.14+)**:
  - Replaces synchronous `/dev/fuse` `read(2)`/`write(2)` syscalls and per-request bounce copies with shared per-CPU submission/completion rings (`IORING_OP_URING_CMD`).
  - **Recommended path for `hanzoai/vfs`**: Preserves userspace AES-256-GCM sealing, FastCDC chunking, and VFS v2 journal semantics while cutting per-write syscall/copy overhead and scaling multi-core burst writes toward the `>= 1.1 GB/s` NVMe target once production nodes run Linux >= 6.14 (this box is `6.12.115+`).
