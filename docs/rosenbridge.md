# RosenBridge — conditional lower-copy IO across the virtualization boundary

Clean-room research study, static boundary audit at `main` (`f68731f`), and reproducible Python 3.11
simulation harness for #66 (HIP-1344, Research Bounty #9).

No existing Go files, `go.mod`, or `go.sum` are modified. Canonical stack boundaries remain intact
(`vfs -> hanzoai/s3 -> visor`, with Cloud owning lifecycle and billing, Enso routing models, Zen
generating outputs, and Kai returning structured non-generative decisions).

> **Important measurement caveat:** All wall-clock numbers in §4 come from a host-local Python 3.11
> loopback TCP stream (`AF_INET` `127.0.0.1`) and memory-copy simulation on Windows 11. They are
> **NOT** Linux KVM/QEMU/gVisor `virtio-ndp`, `uBPF`, or `hanzoai/visor` `lisafs` hardware figures,
> and must not be treated as Hanzo production expectations until reproduced on a Linux runner.

---

## 1. Paper and license audit

- **Primary research**: Shi Qiu (Xiamen University), Li Wang (KylinSoft), Jianqin Yan, Ruofan Xiong,
  Leping Yang, Xin Yao, Renhai Chen, Gong Zhang, Dongsheng Li, Jiwu Shu, and Yiming Zhang.
  *RosenBridge: A Framework for Enabling Express I/O Paths Across the Virtualization Boundary.*
  24th USENIX Conference on File and Storage Technologies (FAST '26), Santa Clara, CA,
  February 24–26, 2026.
  <https://www.usenix.org/conference/fast26/presentation/qiu>
- **Design, as published**: RosenBridge introduces a paravirtualized `virtio-ndp` device pairing a
  guest-kernel frontend (extending `virtio-blk` semantics with BPF offload) with a host-userspace
  `uBPF` sandbox connected to the host asynchronous I/O stack. Guest-to-host address translation
  helpers enforce strict memory access bounds, and multi-path throttling preserves fairness across
  co-located guest VMs.
- **Reported FAST '26 numbers**: Belong strictly to the original authors' Linux/QEMU hardware
  environment and are not repeated here as expectations for `hanzoai/vfs` or `hanzoai/visor`.
- **License and clean-room audit**: `tools/rosenbridge_study/` is an independent clean-room
  Apache-2.0 study written strictly from the published paper description using the Python standard
  library only. No external paper artifact, QEMU patch, or `uBPF` source code was fetched,
  vendored, or copied.
- **Patents**: Not searched. Nothing here is claimed as novel; the mechanism is adapted from the
  published RosenBridge description solely for research evaluation.

---

## 2. Matched baselines (static audit of `hanzoai/vfs` at `f68731f`)

This tree exposes two FUSE fronts over `*vfs.Volume`:

1. **Socket virtio-fs front (`pkg/mount/serve.go`, added at `9f879f0`)** — FUSE v7.31
   (`inHeaderLen = 40`, `outHeaderLen = 16`, `maxWrite = 1 MiB`, `maxPages = 256`,
   `maxFrame = maxWrite + 4096`, `valid = 1s`, `max_background = 64`, `congestion_threshold = 48`):
   - **Request path (`serve.go:210, 248-263`)**: wraps `rw` in `bufio.NewReaderSize(rw, 1<<16)`
     (64 KiB), reads a 4-byte length prefix via `io.ReadFull`, allocates `msg := make([]byte, n)`,
     copies the prefix into `msg`, and reads `n-4` bytes via a second `io.ReadFull`. For `opWrite`
     (`serve.go:487`), `a.b[:size]` is passed directly to `f.WriteAt`.
   - **Reply path (`serve.go:292-299, 468-479`)**: `opRead` allocates
     `buf := make([]byte, min(size, maxWrite))` (line 474), copies bytes via `f.ReadAt` (copy 1),
     and then `reply` allocates `out := make([]byte, outHeaderLen, outHeaderLen+len(body))` and
     appends `body` (copy 2 + second heap allocation up to 1 MiB + 16 B) before calling
     `c.w.Write(out)` under the single connection mutex `c.wmu` (lines 192, 297).
   - **Head-of-line blocking**: because `c.wmu` serializes every reply frame on one `SOCK_STREAM`
     socket, a 1 MiB `opRead` reply holds the writer while small `opLookup`/`opGetattr` replies
     queue behind it.
2. **Kernel `/dev/fuse` front (`pkg/mount/fuse_unix.go:445-464`)**: `Read` allocates
   `buf := make([]byte, req.Size)` and assigns `resp.Data = buf[:n]` so `bazil.org/fuse` avoids
   `serve.go`'s extra `header + body` concatenation copy.
3. **Cold chunk path (`pack.go:193-220`)**: `fetchChunk` calls `v.be.GetRange(ctx, packKey(w.pack),
   int64(w.off), int64(w.n))`, runs `unseal` (hybrid X25519 + ML-KEM-768 age decryption), and
   verifies `sumChunk(plain) == id` (BLAKE3) before inserting `plain` into `v.chunks`.
4. **Static confirmation of `tools/vfsbench/main.go` short-input EOF handling**: at `f68731f`, both
   `benchVFSSequentialRead` (`tools/vfsbench/main.go:348-360`) and `benchFSBenchmark`
   (`tools/vfsbench/main.go:587-600`) break silently on `err != nil && n == 0` with `Error: ""`
   when a fixture file is shorter than `cfg.TotalSize`. Because Go is not installed on this Windows
   authoring host, `tools/vfsbench/main.go` was **not** modified here; the completeness check is
   modeled in `tools/rosenbridge_study/sandbox.py` (`check_vfsbench_read_completeness`).

### What is `NO_MEDIDO` (unproven on this host)

| Surface | Status | Why |
|---|---|---|
| Go `go test ./...` / `tools/vfsbench` | `NO_MEDIDO` | Go toolchain absent on authoring host |
| Linux `virtio-ndp` / QEMU / KVM / `uBPF` JIT | `NO_MEDIDO` | Windows host, no KVM or Linux kernel mount |
| `hanzoai/visor` `lisafs` FD-passing vs gofer copy share | `NO_MEDIDO` | Separate repo / requires Linux sandbox runner |
| Live S3 RTT + hybrid X25519/ML-KEM-768 `unseal` latency | `NO_MEDIDO` | Modeled as 25 ms/chunk + SHA-256 proxy in `bench.py` |

---

## 3. Falsifiable hypotheses and failure modes

- **H1 — `serve.go`'s redundant reply copy is removable without touching the virtualization
  boundary.** Replacing `opRead` + `reply` staging/concatenation with vectored header+slice writes
  (`net.Buffers` / `writev`) cuts modeled userspace payload copies from `2 × size` to `0` and
  eliminates `2` heap allocations per read. *Refuted if* vectored output produces mismatched bytes
  or fails to reduce copy/allocation counters.
- **H2 — Single-mutex FIFO reply serialization (`c.wmu`) causes head-of-line blocking.** Under
  mixed `8 × 1 MiB` bulk reads and `32 × 4 KiB` metadata ops, a per-tenant deficit round-robin
  reply queue (`FairReplyQueue`, 64 KiB quantum) cuts metadata `p99` tail latency. *Refuted if*
  FIFO `p99 <= DRR p99`.
- **H3 — Sandboxed NDP offload is conditional, NOT universally beneficial.** A RosenBridge-style
  filter reduces boundary bytes only when hot-cache transport dominates AND selectivity is low
  (`should_enable_ndp`). It **loses** (negative result) when cold S3/unseal dominates or when 100%
  of bytes must cross the boundary verbatim. *Refuted if* NDP reduces bytes at 100% selectivity or
  improves wall-clock on cold S3 paths.
- **Security / isolation failure modes** (each tested in `test_rosenbridge.py`):
  cross-tenant buffer access, stale `Round` fence bypass, negative/overflow/OOB range descriptors
  (checked against `file.go`'s `MaxSize = 1 << 62`), unbounded CPU loops (gas exhaustion), and
  mutation of host chunk cache slices.

---

## 4. Measurements

Host: Windows 11, CPython 3.11 (`D:\3D-AI\Python311\python.exe`), `AF_INET` loopback TCP
(`127.0.0.1`, `TCP_NODELAY`). Raw rows: `docs/rosenbridge.csv`.

Reproduce with:

```sh
python -m unittest discover -s tools/rosenbridge_study -p "test_*.py" -v
python -m tools.rosenbridge_study.bench --csv docs/rosenbridge.csv
```

| Profile | Mode | Ops | Wall / p99 (ms) | Userspace copies | Bytes copied | Heap allocs | Boundary TX (B) | `enable_ndp` |
|---|---|---:|---:|---:|---:|---:|---:|---|
| `hot_seq_1m_loopback` | `baseline` | 32 | 54.838 | 64 | 67,108,864 | 64 | 33,554,944 | `False` |
| `hot_seq_1m_loopback` | `vectored` | 32 | 44.020 | **0** | **0** | **0** | 33,554,944 | `False` |
| `hot_rand_4k_loopback` | `baseline` | 128 | 6.576 | 256 | 1,048,576 | 256 | 526,336 | `False` |
| `hot_rand_4k_loopback` | `vectored` | 128 | 16.842 | **0** | **0** | **0** | 526,336 | `False` |
| `selective_scan_5pct_1m` | `baseline_encode` | 32 | 17.585 | 64 | 67,108,864 | 64 | 33,554,944 | `True` |
| `selective_scan_5pct_1m` | `vectored_encode` | 32 | 0.035 | 0 | 0 | 0 | 33,554,944 | `True` |
| `selective_scan_5pct_1m` | `ndp_ring_filter` | 32 | 18.790 | 0 | 0 | 0 | **1,679,872** | `True` |
| `negative_full_copy_100pct_1m` | `vectored_encode` | 32 | 0.022 | 0 | 0 | 0 | 33,554,944 | `False` |
| `negative_full_copy_100pct_1m` | `ndp_ring_filter` | 32 | 53.925 | 0 | 0 | 0 | 33,554,944 | `False` |
| `negative_cold_s3_1m` | `baseline_encode` | 8 | 8.128 | 16 | 16,777,216 | 16 | 8,388,736 | `False` |
| `negative_cold_s3_1m` | `vectored_encode` | 8 | 4.273 | 0 | 0 | 0 | 8,388,736 | `False` |
| `hol_mixed_8x1m_32x4k_model` | `fifo_c_wmu` | 32 | 6.802 | 0 | 0 | 0 | 8,519,680 | `False` |
| `hol_mixed_8x1m_32x4k_model` | `drr_64k` | 32 | **0.930** | 0 | 0 | 0 | 8,519,680 | `False` |

### Key findings (including negative results)

1. **H1 supported (1 MiB sequential loopback):** eliminating the two userspace copies reduced
   modeled payload copies from `64 MiB` to `0`, heap allocations from `64` to `0`, and wall time
   from `54.838 ms` to `44.020 ms` (**-19.7%**). On tiny `4 KiB` frames (`hot_rand_4k_loopback`),
   copy count dropped `256 -> 0`, but single-shot wall-clock time swung with Windows loopback
   scheduler jitter (`6.490 ms` vs `16.529 ms` in an earlier run; `16.842 ms` vs `6.576 ms` in the
   recorded CSV) — confirming that 4 KiB latency on a TCP stream is dominated by syscalls/scheduling
   rather than 4 KiB `memcpy`.
2. **H2 supported (HOL queue model, 10 Gbps nominal wire rate):** `FairReplyQueue` (64 KiB DRR
   quantum) lowered modeled metadata reply `p50` from `6,753.32 us` to `881.29 us` and `p99` from
   `6,802.47 us` to `930.44 us` (**-86.3% / 7.3x**).
3. **H3 supported (selective win vs two negative controls):**
   - At **5% selectivity**, `ndp_ring_filter` cut boundary TX bytes from `33,554,944` to `1,679,872`
     (**-95.0% / 19.97x**). However, the interpreted Python scan took `18.790 ms` (vs `0.035 ms`
     zero-copy encode without wire send), showing why real RosenBridge relies on compiled/JITed
     `uBPF` rather than an interpreted host loop.
   - At **100% selectivity (negative result)**, `ndp_ring_filter` burned `53.925 ms` with **0%**
     byte reduction; `should_enable_ndp` correctly returns `False`.
   - Under **modeled cold S3 RTT (25 ms/chunk = 200 ms total, negative result)**, local encode +
     SHA-256 proxy work was only `8.128 ms` (`3.9%` of total) vs `4.273 ms` (`2.1%` of total);
     `should_enable_ndp` correctly returns `False`.

---

## 5. Evidence, isolation, and safety tests

All 13 unit tests in `tools/rosenbridge_study/test_rosenbridge.py` pass (`python -m unittest
discover -s tools/rosenbridge_study -p "test_*.py" -v`):

- `test_header_sizes_match_serve_go`: exact 40 B `in_header` / 16 B `out_header` little-endian
  layout parity with `pkg/mount/serve.go`.
- `test_rejects_oversized_frame`: enforces `maxFrame = maxWrite + 4096`.
- `test_copy_counts_baseline_vs_vectored`: verifies 2 copies / 2 allocs vs 0 / 0 with byte equality.
- `test_loopback_byte_equality`: real loopback TCP equality across `baseline` and `vectored`.
- `test_selective_filter_matches_expected_and_preserves_source`: 5/100 records matched, 95/100
  boundary bytes avoided, source cache buffer unchanged.
- `test_cross_tenant_denied`, `test_stale_round_denied`, `test_oob_and_overflow_denied`,
  `test_gas_budget_exhaustion`: enforces tenant isolation, `Round` fencing, `MaxSize = 1 << 62`
  overflow/alignment bounds, and instruction budget caps.
- `test_fair_queue_prevents_bulk_starvation`: verifies 4 KiB metadata reply preempts 1 MiB bulk
  backlog.
- `test_conditional_gating_negative_and_positive_cases`: verifies `should_enable_ndp` rejects cold
  backend, high-selectivity, and low-transport-share regimes.
- `test_vfsbench_short_fixture_detection`: verifies premature-EOF detection for 1 MiB vs 2 MiB span.
- `test_run_benchmarks_and_csv_output`: verifies end-to-end CSV schema and profile coverage.

---

## 6. HIP-1344 status update and conditional recommendation

**HIP-1344 #9 (RosenBridge) status:** Research-to-PR study complete; **gofer/transport replacement
is NOT recommended yet** until Linux runner profiling proves gofer/socket transfer exceeds 30% of
real task runtime.

Recommended staged sequence:

1. **Keep the canonical `vfs -> hanzoai/s3 -> visor` gofer architecture intact** and do not deploy
   a `virtio-ndp` + `uBPF` device before measuring real `hanzoai/visor` `lisafs` FD-passing hit
   rates on Linux.
2. **Low-risk win inside `pkg/mount/serve.go`:** replace `reply`'s `out := make(...) +
   append(out, body...)` with `net.Buffers` (`writev`) and consider pooling `opRead` staging
   buffers plus a fair/priority reply scheduler to remove `c.wmu` head-of-line blocking (no guest
   kernel or hypervisor changes required).
3. **Pre-profile fix in `tools/vfsbench/main.go:348-360, 587-600`:** fail explicitly on short
   fixtures / premature EOF before collecting host-vs-guest baseline numbers on a Linux runner.
4. **Conditional gate for a future `uBPF` / NDP prototype:** proceed only on workloads passing
   `should_enable_ndp` (hot cache, transport share `>= 30%`, selectivity `<= 50%`, cold backend
   RTT `<= 2 ms`).
