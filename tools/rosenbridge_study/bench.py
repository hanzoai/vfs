"""Reproducible benchmark runner writing docs/rosenbridge.csv for hanzoai/vfs#66."""

from __future__ import annotations

import argparse
import csv
import hashlib
from pathlib import Path
import time

from .protocol import (
    CopyCounters,
    encode_out_frame_baseline,
    encode_out_frame_vectored,
    run_loopback_exchange,
)
from .sandbox import (
    FairReplyQueue,
    NdpFilter,
    QueuedReply,
    SandboxPolicy,
    TenantBuffer,
    execute_ndp_filter,
    make_tagged_records,
    should_enable_ndp,
)


def _percentile(samples: list[float], q: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    idx = min(len(ordered) - 1, int(q * (len(ordered) - 1)))
    return ordered[idx]


def _simulate_hol_queue(bulk_count: int = 8, small_count: int = 32, link_gbps: float = 10.0) -> dict[str, dict[str, float]]:
    """Compare FIFO reply lock (serve.go c.wmu) vs FairReplyQueue on mixed 1 MiB + 4 KiB traffic."""
    bytes_per_us = (link_gbps * 1e9 / 8.0) / 1e6  # 1,250 B/us at 10 Gbps
    events: list[QueuedReply] = []
    # Bulk tenant enqueues 8 x 1 MiB replies first, then interactive tenant sends 32 x 4 KiB stats.
    for i in range(bulk_count):
        events.append(QueuedReply(tenant_id="bulk", unique=i + 1, nbytes=1 << 20, enqueued_at_us=0.0))
    for i in range(small_count):
        events.append(QueuedReply(tenant_id="meta", unique=1000 + i, nbytes=4096, enqueued_at_us=10.0))

    # FIFO (mirrors single serialized c.wmu in pkg/mount/serve.go:192,297).
    t = 0.0
    fifo_meta: list[float] = []
    for ev in events:
        t += ev.nbytes / bytes_per_us
        if ev.tenant_id == "meta":
            fifo_meta.append(max(0.0, t - ev.enqueued_at_us))

    # FairReplyQueue (per-tenant DRR quantum = 64 KiB).
    fq = FairReplyQueue(quantum_bytes=64 << 10)
    for ev in events:
        fq.enqueue(ev)
    t = 0.0
    drr_meta: list[float] = []
    while True:
        ev = fq.pop_next()
        if ev is None:
            break
        t += ev.nbytes / bytes_per_us
        if ev.tenant_id == "meta":
            drr_meta.append(max(0.0, t - ev.enqueued_at_us))

    return {
        "fifo_c_wmu": {
            "p50_us": round(_percentile(fifo_meta, 0.50), 2),
            "p99_us": round(_percentile(fifo_meta, 0.99), 2),
            "max_us": round(max(fifo_meta), 2),
        },
        "drr_64k": {
            "p50_us": round(_percentile(drr_meta, 0.50), 2),
            "p99_us": round(_percentile(drr_meta, 0.99), 2),
            "max_us": round(max(drr_meta), 2),
        },
    }


def run_benchmarks() -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    one_mib = make_tagged_records(count=4096, record_size=256, match_every=20)  # 1 MiB, 5% HIT!
    one_mib_full = make_tagged_records(count=4096, record_size=256, match_every=1)  # 1 MiB, 100% HIT!
    hdr_scratch = bytearray(16)
    policy = SandboxPolicy(max_gas=100_000, max_record_size=256, max_output_bytes=1 << 20, max_range_bytes=1 << 20)

    # 1. Hot sequential 1 MiB loopback exchange (32 ops)
    seq_reqs = [(i + 1, 0, 1 << 20) for i in range(32)]
    for mode in ("baseline", "vectored"):
        t0 = time.perf_counter()
        res, c = run_loopback_exchange(one_mib, seq_reqs, mode=mode)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        assert len(res) == 32 and res[0] == one_mib
        rows.append({
            "profile": "hot_seq_1m_loopback",
            "mode": mode,
            "ops": len(seq_reqs),
            "elapsed_ms": round(elapsed_ms, 3),
            "userspace_copies": c.userspace_copies,
            "bytes_copied": c.userspace_bytes_copied,
            "heap_allocs": c.heap_allocations,
            "boundary_bytes_tx": c.boundary_bytes_tx,
            "enable_ndp": False,
            "note": "real AF_INET loopback TCP (host-local simulation, not KVM/gVisor)",
        })

    # 2. Hot random 4 KiB loopback exchange (128 ops)
    rand_reqs = [(i + 1, ((i * 7919) % 256) * 4096, 4096) for i in range(128)]
    for mode in ("baseline", "vectored"):
        t0 = time.perf_counter()
        res, c = run_loopback_exchange(one_mib, rand_reqs, mode=mode)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        assert len(res) == 128
        rows.append({
            "profile": "hot_rand_4k_loopback",
            "mode": mode,
            "ops": len(rand_reqs),
            "elapsed_ms": round(elapsed_ms, 3),
            "userspace_copies": c.userspace_copies,
            "bytes_copied": c.userspace_bytes_copied,
            "heap_allocs": c.heap_allocations,
            "boundary_bytes_tx": c.boundary_bytes_tx,
            "enable_ndp": False,
            "note": "real AF_INET loopback TCP (4 KiB random cache hits)",
        })

    # 3. Selective scan (5% match rate over 1 MiB, 32 ops) — NDP sweet spot
    buf_5 = TenantBuffer(tenant_id="tenant-a", round_id=7, data=memoryview(one_mib))
    flt_5 = NdpFilter(
        tenant_id="tenant-a", expected_round=7, offset=0, length=len(one_mib),
        record_size=256, tag_offset=0, match_bytes=b"HIT!", gas_per_record=4,
    )
    for mode in ("baseline_encode", "vectored_encode", "ndp_ring_filter"):
        c = CopyCounters()
        t0 = time.perf_counter()
        tx_bytes = 0
        if mode == "baseline_encode":
            for i in range(32):
                out = encode_out_frame_baseline(i + 1, one_mib, 0, len(one_mib), counters=c)
                tx_bytes += len(out)
        elif mode == "vectored_encode":
            for i in range(32):
                hv, pv = encode_out_frame_vectored(i + 1, one_mib, 0, len(one_mib), hdr_scratch, counters=c)
                tx_bytes += len(hv) + len(pv)
        else:
            for i in range(32):
                out_ndp = execute_ndp_filter(buf_5, flt_5, policy)
                hv, pv = encode_out_frame_vectored(i + 1, out_ndp.output_bytes, 0, len(out_ndp.output_bytes), hdr_scratch, counters=c)
                tx_bytes += len(hv) + len(pv)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        en, reason = should_enable_ndp(
            transport_share=0.70,
            selectivity_ratio=0.05 if mode == "ndp_ring_filter" else 0.05,
            cold_backend_ms=0.0,
        )
        rows.append({
            "profile": "selective_scan_5pct_1m",
            "mode": mode,
            "ops": 32,
            "elapsed_ms": round(elapsed_ms, 3),
            "userspace_copies": c.userspace_copies,
            "bytes_copied": c.userspace_bytes_copied,
            "heap_allocs": c.heap_allocations,
            "boundary_bytes_tx": tx_bytes,
            "enable_ndp": en,
            "note": reason if mode == "ndp_ring_filter" else "full 1 MiB payload crosses boundary",
        })

    # 4. Negative control: 100% match rate (zero selectivity) — NDP adds pure CPU overhead
    buf_full = TenantBuffer(tenant_id="tenant-a", round_id=7, data=memoryview(one_mib_full))
    flt_full = NdpFilter(
        tenant_id="tenant-a", expected_round=7, offset=0, length=len(one_mib_full),
        record_size=256, tag_offset=0, match_bytes=b"HIT!", gas_per_record=4,
    )
    for mode in ("vectored_encode", "ndp_ring_filter"):
        c = CopyCounters()
        t0 = time.perf_counter()
        tx_bytes = 0
        if mode == "vectored_encode":
            for i in range(32):
                hv, pv = encode_out_frame_vectored(i + 1, one_mib_full, 0, len(one_mib_full), hdr_scratch, counters=c)
                tx_bytes += len(hv) + len(pv)
        else:
            for i in range(32):
                out_ndp = execute_ndp_filter(buf_full, flt_full, policy)
                hv, pv = encode_out_frame_vectored(i + 1, out_ndp.output_bytes, 0, len(out_ndp.output_bytes), hdr_scratch, counters=c)
                tx_bytes += len(hv) + len(pv)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        en, reason = should_enable_ndp(transport_share=0.70, selectivity_ratio=1.0, cold_backend_ms=0.0)
        rows.append({
            "profile": "negative_full_copy_100pct_1m",
            "mode": mode,
            "ops": 32,
            "elapsed_ms": round(elapsed_ms, 3),
            "userspace_copies": c.userspace_copies,
            "bytes_copied": c.userspace_bytes_copied,
            "heap_allocs": c.heap_allocations,
            "boundary_bytes_tx": tx_bytes,
            "enable_ndp": en,
            "note": reason,
        })

    # 5. Negative control: cold encrypted chunk fetch (S3 RTT modeled as 25 ms + local SHA-256 digest check)
    # Note: models SHA-256 digest work locally; real PQ age hybrid X25519+ML-KEM-768 + BLAKE3 is Go-only (NO_MEDIDO).
    for mode in ("baseline_encode", "vectored_encode"):
        c = CopyCounters()
        t0 = time.perf_counter()
        digest_sink = 0
        for i in range(8):
            digest_sink ^= hashlib.sha256(one_mib).digest()[0]
            if mode == "baseline_encode":
                encode_out_frame_baseline(i + 1, one_mib, 0, len(one_mib), counters=c)
            else:
                encode_out_frame_vectored(i + 1, one_mib, 0, len(one_mib), hdr_scratch, counters=c)
        cpu_ms = (time.perf_counter() - t0) * 1000.0
        modeled_s3_ms = 25.0 * 8
        share = cpu_ms / (cpu_ms + modeled_s3_ms)
        en, reason = should_enable_ndp(transport_share=share, selectivity_ratio=0.05, cold_backend_ms=25.0)
        rows.append({
            "profile": "negative_cold_s3_1m",
            "mode": mode,
            "ops": 8,
            "elapsed_ms": round(cpu_ms, 3),
            "userspace_copies": c.userspace_copies,
            "bytes_copied": c.userspace_bytes_copied,
            "heap_allocs": c.heap_allocations,
            "boundary_bytes_tx": c.boundary_bytes_tx,
            "enable_ndp": en,
            "note": f"sha256_proxy_sink={digest_sink}; modeled_s3=25ms/chunk -> {reason}",
        })

    # 6. Head-of-line blocking model: 8 x 1 MiB bulk + 32 x 4 KiB metadata at 10 Gbps nominal wire rate
    hol = _simulate_hol_queue(bulk_count=8, small_count=32, link_gbps=10.0)
    for label, stats in hol.items():
        rows.append({
            "profile": "hol_mixed_8x1m_32x4k_model",
            "mode": label,
            "ops": 32,
            "elapsed_ms": round(stats["p99_us"] / 1000.0, 3),
            "userspace_copies": 0,
            "bytes_copied": 0,
            "heap_allocs": 0,
            "boundary_bytes_tx": 8 * (1 << 20) + 32 * 4096,
            "enable_ndp": False,
            "note": f"meta p50={stats['p50_us']}us p99={stats['p99_us']}us max={stats['max_us']}us",
        })

    return rows


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run RosenBridge clean-room benchmark (hanzoai/vfs#66)")
    parser.add_argument("--csv", default="", help="Optional output CSV path")
    args = parser.parse_args(argv)

    rows = run_benchmarks()
    fieldnames = [
        "profile",
        "mode",
        "ops",
        "elapsed_ms",
        "userspace_copies",
        "bytes_copied",
        "heap_allocs",
        "boundary_bytes_tx",
        "enable_ndp",
        "note",
    ]
    if args.csv:
        out_path = Path(args.csv)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        with out_path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)

    print(f"{'profile':<28} {'mode':<16} {'ops':>4} {'ms':>8} {'copies':>6} {'tx_bytes':>11} {'ndp':>5}")
    print("-" * 86)
    for r in rows:
        print(
            f"{str(r['profile']):<28} {str(r['mode']):<16} {int(r['ops']):>4} "
            f"{float(r['elapsed_ms']):>8.3f} {int(r['userspace_copies']):>6} "
            f"{int(r['boundary_bytes_tx']):>11} {str(r['enable_ndp']):>5}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
