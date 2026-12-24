# Transparent FUSE Daemon Recovery (Ananke · HIP-1344 Bounty #8)

Tracked in `hanzoai/vfs#65` under [HIP-1344: Agent-Optimized Storage and Recovery](https://hips.hanzo.ai/docs/hip-1344-agent-optimized-storage-and-recovery/).

## 1. Paper & License Audit

* **Primary paper**: Jing Liu et al., *Ananke: Transparent Crash Recovery for FUSE File Systems*, USENIX FAST '25 (<https://www.usenix.org/conference/fast25/presentation/liu-jing>).
* **Design summary**: Ananke decouples the lifetime of the kernel FUSE mount (`/dev/fuse` file descriptor) from the userspace FUSE daemon process. A lightweight supervisor holds the primary `/dev/fuse` descriptor and passes a duplicated descriptor via `SCM_RIGHTS` to a worker daemon. When the worker crashes (process-only crash such as `SIGKILL` or panic), the kernel mount does not tear down with `ENOTCONN`; the supervisor bumps a monotonic generation epoch, spawns a replacement worker, hands off the live descriptor, replays durable journal state, restores open file handles (including unlinked-open files), and deduplicates in-flight requests.
* **License & patent audit**: This PR is a **clean-room Go implementation** written strictly against Go's standard library and existing `hanzo.ai/vfs` dependencies (Apache-2.0 / MIT / BSD). Zero code is copied from the FAST '25 research artifact, no copyleft dependencies are added, and no known patent encumbrances restrict `SCM_RIGHTS` descriptor passing or epoch-fenced handle checkpointing.

## 2. Matched Baselines

Both configurations run against the identical `vfs.Volume` (format-v2, age hybrid encryption, durable on-disk journal, `file://` backend, `Bound: 1h` so writes remain unpublished in the journal across crash):

1. **`baseline_no_rec` (stock `pkg/mount`)**: Standard FUSE daemon without supervisor FD retention or handle checkpointing. A daemon `SIGKILL` drops the `/dev/fuse` session, breaking all open descriptors (`ENOTCONN`) and losing in-memory unlinked-open orphan files; recovery requires tearing down and remounting the Volume.
2. **`ananke_recovery` (`pkg/mount` opt-in `MountWithRecovery` + `Supervisor` + `RecoveryController`)**: Supervisor retains the primary FD across `SIGKILL`, bumps the persisted generation epoch (fencing stale workers with `ESTALE`), hands off a duplicated FD via Unix `SCM_RIGHTS`, replays the durable `vfs` journal, and calls `RestoreHandles` with `SanitizeReplayFlags` (`O_TRUNC|O_CREAT|O_EXCL` stripped) plus durable orphan shadows for unlinked-open handles.

## 3. Falsifiable Hypothesis & Honest Boundaries

* **Hypothesis**:
  * **H1 (Zero lost fsyncs)**: Locally acknowledged `fsync` (`SyncInode`) writes suffer **0 data loss** after daemon process crash and recovery.
  * **H2 (Open-handle & unlinked-open preservation)**: **100%** of linked open handles and unlinked-open handles are restored across daemon restart without replaying `O_TRUNC` (never wiping flushed data).
  * **H3 (Stale-generation fencing)**: **100%** of mutating/ack calls from a superseded daemon generation are rejected with `ErrStaleGeneration` (`syscall.ESTALE`).
  * **H4 (Bounded overhead & latency)**: Crash-to-recovery latency stays under **250 ms p95** for up to 100 open handles, with measurable steady-state checkpoint cost honestly reported.
* **Expected failure modes & honest boundaries**:
  * **Process-only crashes**: Covers FUSE daemon `SIGKILL` / panic while the host kernel and supervisor remain alive. Host kernel panics or supervisor crashes still require full sandbox recovery via `vfs` journal replay.
  * **Synchronous checkpoint overhead**: With `WithSyncCheckpoint(true)`, every open/fsync/unlink executes an atomic temp-file + `fsync` + rename checkpoint write. On this host, that raises steady-state per-op `fsync` latency from `~52–111 µs` (baseline) to `~846–1,751 µs` — an honest trade-off that a future production v2 integration should amortize by folding handle checkpoints into the existing `vfs` group-synced journal.
  * **Opt-in wiring (kept out of default prod path)**: `mount.Mount(...)` remains untouched with zero overhead. Recovery is strictly opt-in via `mount.MountWithRecovery(...)`. Note also that `bazil.org/fuse` owns its own `/dev/fuse` framing loop, so full live-kernel `/dev/fuse` FD adoption without `FUSE_INIT` renegotiation requires a raw-FD `fuse.Conn` constructor in a follow-up visor integration PR; today `Supervisor` + `SCM_RIGHTS` is verified end-to-end across real subprocess `SIGKILL` over a Unix stream transport FD, and `MountWithRecovery` is verified end-to-end on a live Linux kernel FUSE mount.

## 4. Minimal Canonical Integration (`pkg/mount`)

* `pkg/mount/recovery_checkpoint.go`: Tenant-scoped `CheckpointStore` (`(TenantID, VolumeID, MountID)` with traversal rejection and `0700`/`0600` permissions), atomic `fsync`+rename checkpointing, durable unlinked-open orphan shadows, and `SanitizeReplayFlags` (strips `O_TRUNC|O_CREAT|O_EXCL`).
* `pkg/mount/recovery_session.go`: `RecoveryController` (monotonic generation fencing, open-handle tracking, `RestoreHandles`, `OrphanHandle`, bounded 4,096-entry in-flight request idempotence cache, acknowledged `fsync` accounting).
* `pkg/mount/handoff_unix.go`: Real POSIX `SCM_RIGHTS` `SendFD`/`RecvFD` and `Supervisor` managing primary FD retention and generation handoffs across worker crashes.
* `pkg/mount/fuse_unix.go` & `pkg/mount/errno.go`: Minimal opt-in wiring via `MountWithRecovery`, hooking `Create`, `Open`, `Remove`, `Fsync`, `Read`, `Write`, `Release`, and mapping `ErrStaleGeneration` to `syscall.ESTALE`.

## 5. Evidence & Safety

All tests run on Linux amd64 with Go race detector (`-race`) and live Linux kernel FUSE (`-tags fuse`):

* `TestSanitizeReplayFlagsStripsTruncCreatExcl` — verifies `O_TRUNC|O_CREAT|O_EXCL` stripped while `O_RDWR|O_APPEND` preserved.
* `TestRestoreHandlesNeverReplaysOTrunc` — verifies flushed data on an `O_TRUNC` handle survives crash + `RestoreHandles` intact.
* `TestCrashRecoveryZeroLostFsyncs` — 16 files written + `SyncInode` without store `Flush`, abrupt close + journal replay + `RestoreHandles`, 0 lost fsyncs.
* `TestUnlinkedOpenHandleRecovery` — open -> write -> fsync -> unlink -> crash -> recover -> read/write orphan -> release -> shadow purged, namespace clean.
* `TestInFlightRequestIdempotence` — committed request replayed after crash returns cached result without double-applying.
* `TestStaleGenerationFencing` — superseded generation rejected with `ErrStaleGeneration`.
* `TestMultiTenantIsolationAndPathTraversal` — separate tenant/volume scopes isolated; traversal IDs rejected with `ErrInvalidScope`.
* `TestRecoveryConcurrencyRace` — 8 goroutines × 50 lifecycles clean under `-race`.
* `TestRealSubprocessSIGKILLAndFDHandoff` — real child process `SIGKILL` + `SCM_RIGHTS` FD handoff across generations 1 → 2.
* `TestMountWithRecoveryEndToEnd` (`-tags fuse`) — live Linux kernel FUSE mount exercising `MountWithRecovery`, handle/fsync tracking, and live `ESTALE` fencing.

## 6. Raw Measurements & HIP-1344 Status

Raw rows are stored in [`docs/ananke.csv`](ananke.csv) (measured on the authoring Linux amd64 host, 5 trials per handle count — authoring-host figures, not Hanzo production hardware expectations):

| Mode | Handles | Unlinked | Acked Fsyncs | Lost Fsyncs | Handles Preserved | Unlinked Kept | Recovery p50 (ms) | Recovery p95 (ms) | Steady Fsync (µs) | Fence Reject (%) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `baseline_no_rec` | 1 | 1 | 1 | 0 | 0 | 0 | 216.16 | 246.78 | 900.2 | 0.0% |
| `ananke_recovery` | 1 | 1 | 1 | 0 | 1 | 1 | 168.67 | 172.74 | 1969.2 | 100.0% |
| `baseline_no_rec` | 10 | 2 | 10 | 0 | 0 | 0 | 248.67 | 272.15 | 111.3 | 0.0% |
| `ananke_recovery` | 10 | 2 | 10 | 0 | 10 | 2 | 172.54 | 198.15 | 846.5 | 100.0% |
| `baseline_no_rec` | 50 | 10 | 50 | 0 | 0 | 0 | 253.54 | 277.22 | 65.4 | 0.0% |
| `ananke_recovery` | 50 | 10 | 50 | 0 | 50 | 10 | 176.15 | 185.41 | 1750.9 | 100.0% |
| `baseline_no_rec` | 100 | 20 | 100 | 0 | 0 | 0 | 235.73 | 283.27 | 52.2 | 0.0% |
| `ananke_recovery` | 100 | 20 | 100 | 0 | 100 | 20 | 180.16 | 191.51 | 1329.7 | 100.0% |

### Reproducing

```sh
go test -v -race ./pkg/mount/...
go test -tags fuse -v -run "TestMountWithRecoveryEndToEnd|TestErrno|TestCreate" ./pkg/mount/...
go run ./tools/anankebench -trials 5 -csv docs/ananke.csv
```

### HIP-1344 Status Update

* **Bounty #8 (Ananke)**: Research + opt-in `pkg/mount` implementation, live-FUSE integration test, real subprocess `SIGKILL` + `SCM_RIGHTS` FD handoff test, and reproducible matched-baseline harness complete. Next milestone before enabling by default in production visor mounts: fold handle checkpoints into the group-synced `vfs` journal to eliminate per-op checkpoint `fsync` overhead and add raw-`/dev/fuse` FD adoption without `FUSE_INIT` renegotiation.
