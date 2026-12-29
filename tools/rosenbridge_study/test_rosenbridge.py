"""Unit tests for the RosenBridge clean-room study harness (hanzoai/vfs#66)."""

from __future__ import annotations

import csv
from pathlib import Path
import tempfile
import unittest

from tools.rosenbridge_study.bench import main as bench_main, run_benchmarks
from tools.rosenbridge_study.protocol import (
    FUSE_IN_HEADER_LEN,
    FUSE_MAX_FRAME,
    FUSE_OP_READ,
    FUSE_OUT_HEADER_LEN,
    CopyCounters,
    decode_in_header,
    decode_out_header,
    encode_in_frame,
    encode_out_frame_baseline,
    encode_out_frame_vectored,
    encode_read_body,
    run_loopback_exchange,
)
from tools.rosenbridge_study.sandbox import (
    BudgetExceededError,
    FairReplyQueue,
    IsolationError,
    NdpFilter,
    QueuedReply,
    SandboxPolicy,
    TenantBuffer,
    check_vfsbench_read_completeness,
    execute_ndp_filter,
    make_tagged_records,
    should_enable_ndp,
)


class ProtocolFramingTests(unittest.TestCase):
    def test_header_sizes_match_serve_go(self) -> None:
        raw = encode_in_frame(FUSE_OP_READ, unique=42, node=7, body=encode_read_body(1, 512, 4096), uid=1001, gid=1002)
        self.assertEqual(len(raw), FUSE_IN_HEADER_LEN + 24)
        hdr = decode_in_header(raw)
        self.assertEqual(hdr.opcode, FUSE_OP_READ)
        self.assertEqual(hdr.unique, 42)
        self.assertEqual(hdr.node, 7)
        self.assertEqual(hdr.uid, 1001)
        self.assertEqual(hdr.gid, 1002)

    def test_rejects_oversized_frame(self) -> None:
        with self.assertRaises(ValueError):
            encode_in_frame(FUSE_OP_READ, 1, 1, b"x" * FUSE_MAX_FRAME)

    def test_copy_counts_baseline_vs_vectored(self) -> None:
        chunk = bytes(range(256)) * 256  # 64 KiB
        c_base = CopyCounters()
        out_base = encode_out_frame_baseline(9, chunk, 0, len(chunk), counters=c_base)
        self.assertEqual(c_base.userspace_copies, 2)
        self.assertEqual(c_base.userspace_bytes_copied, len(chunk) * 2)
        self.assertEqual(c_base.heap_allocations, 2)

        scratch = bytearray(FUSE_OUT_HEADER_LEN)
        c_vec = CopyCounters()
        hv, pv = encode_out_frame_vectored(9, chunk, 0, len(chunk), scratch, counters=c_vec)
        self.assertEqual(c_vec.userspace_copies, 0)
        self.assertEqual(c_vec.userspace_bytes_copied, 0)
        self.assertEqual(c_vec.heap_allocations, 0)
        self.assertEqual(bytes(hv) + bytes(pv), out_base)
        resp_len, resp_err, resp_unique = decode_out_header(bytes(hv))
        self.assertEqual(resp_len, FUSE_OUT_HEADER_LEN + len(chunk))
        self.assertEqual(resp_err, 0)
        self.assertEqual(resp_unique, 9)

    def test_loopback_byte_equality(self) -> None:
        chunk = make_tagged_records(count=512, record_size=256, match_every=10)
        reqs = [(1, 0, 4096), (2, 8192, 16384), (3, 0, len(chunk))]
        base_out, base_c = run_loopback_exchange(chunk, reqs, mode="baseline")
        vec_out, vec_c = run_loopback_exchange(chunk, reqs, mode="vectored")
        self.assertEqual(base_out, vec_out)
        self.assertEqual(base_out[2], chunk)
        self.assertGreater(base_c.userspace_bytes_copied, 0)
        self.assertEqual(vec_c.userspace_bytes_copied, 0)
        self.assertEqual(base_c.boundary_bytes_tx, vec_c.boundary_bytes_tx)


class SandboxIsolationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.raw = make_tagged_records(count=100, record_size=256, match_every=20)
        self.buf = TenantBuffer(tenant_id="tenant-a", round_id=3, data=memoryview(self.raw))
        self.policy = SandboxPolicy(max_gas=10_000, max_record_size=256, max_output_bytes=65_536, max_range_bytes=65_536)

    def test_selective_filter_matches_expected_and_preserves_source(self) -> None:
        before = bytes(self.raw)
        flt = NdpFilter(
            tenant_id="tenant-a", expected_round=3, offset=0, length=len(self.raw),
            record_size=256, tag_offset=0, match_bytes=b"HIT!", gas_per_record=4,
        )
        res = execute_ndp_filter(self.buf, flt, self.policy)
        self.assertEqual(res.matched_records, 5)
        self.assertEqual(res.records_scanned, 100)
        self.assertEqual(len(res.output_bytes), 5 * 256)
        self.assertEqual(res.boundary_bytes_saved, 95 * 256)
        self.assertEqual(bytes(self.buf.data), before)

    def test_cross_tenant_denied(self) -> None:
        flt = NdpFilter(
            tenant_id="tenant-b", expected_round=3, offset=0, length=256,
            record_size=256, tag_offset=0, match_bytes=b"HIT!",
        )
        with self.assertRaises(IsolationError):
            execute_ndp_filter(self.buf, flt, self.policy)

    def test_stale_round_denied(self) -> None:
        flt = NdpFilter(
            tenant_id="tenant-a", expected_round=2, offset=0, length=256,
            record_size=256, tag_offset=0, match_bytes=b"HIT!",
        )
        with self.assertRaises(IsolationError):
            execute_ndp_filter(self.buf, flt, self.policy)

    def test_oob_and_overflow_denied(self) -> None:
        for off, length in [(-256, 256), (len(self.raw), 256), (1 << 62, 256), (0, 200)]:
            flt = NdpFilter(
                tenant_id="tenant-a", expected_round=3, offset=off, length=length,
                record_size=256, tag_offset=0, match_bytes=b"HIT!",
            )
            with self.assertRaises(IsolationError):
                execute_ndp_filter(self.buf, flt, self.policy)

    def test_gas_budget_exhaustion(self) -> None:
        tight = SandboxPolicy(max_gas=100, max_record_size=256, max_output_bytes=65_536, max_range_bytes=65_536)
        flt = NdpFilter(
            tenant_id="tenant-a", expected_round=3, offset=0, length=len(self.raw),
            record_size=256, tag_offset=0, match_bytes=b"HIT!", gas_per_record=16,
        )
        with self.assertRaises(BudgetExceededError):
            execute_ndp_filter(self.buf, flt, tight)


class FairnessAndGatingTests(unittest.TestCase):
    def test_fair_queue_prevents_bulk_starvation(self) -> None:
        fq = FairReplyQueue(quantum_bytes=64 << 10)
        for i in range(4):
            fq.enqueue(QueuedReply("bulk", i, 1 << 20, 0.0))
        fq.enqueue(QueuedReply("meta", 99, 4096, 0.0))
        first = fq.pop_next()
        self.assertIsNotNone(first)
        assert first is not None
        self.assertEqual(first.tenant_id, "meta")

    def test_conditional_gating_negative_and_positive_cases(self) -> None:
        en_cold, _ = should_enable_ndp(transport_share=0.01, selectivity_ratio=0.05, cold_backend_ms=25.0)
        self.assertFalse(en_cold)
        en_full, _ = should_enable_ndp(transport_share=0.70, selectivity_ratio=1.0, cold_backend_ms=0.0)
        self.assertFalse(en_full)
        en_low_share, _ = should_enable_ndp(transport_share=0.10, selectivity_ratio=0.05, cold_backend_ms=0.0)
        self.assertFalse(en_low_share)
        en_yes, _ = should_enable_ndp(transport_share=0.70, selectivity_ratio=0.05, cold_backend_ms=0.0)
        self.assertTrue(en_yes)

    def test_vfsbench_short_fixture_detection(self) -> None:
        ok_short, reason_short = check_vfsbench_read_completeness(1 << 20, 2 << 20, 1 << 20)
        self.assertFalse(ok_short)
        self.assertIn("short_input_eof", reason_short)
        ok_full, reason_full = check_vfsbench_read_completeness(2 << 20, 2 << 20, 2 << 20)
        self.assertTrue(ok_full)
        self.assertEqual(reason_full, "ok")


class BenchmarkCliTests(unittest.TestCase):
    def test_run_benchmarks_and_csv_output(self) -> None:
        rows = run_benchmarks()
        self.assertGreaterEqual(len(rows), 10)
        profiles = {r["profile"] for r in rows}
        self.assertIn("hot_seq_1m_loopback", profiles)
        self.assertIn("selective_scan_5pct_1m", profiles)
        self.assertIn("negative_full_copy_100pct_1m", profiles)
        self.assertIn("negative_cold_s3_1m", profiles)
        self.assertIn("hol_mixed_8x1m_32x4k_model", profiles)

        with tempfile.TemporaryDirectory() as td:
            csv_path = Path(td) / "out.csv"
            rc = bench_main(["--csv", str(csv_path)])
            self.assertEqual(rc, 0)
            with csv_path.open("r", encoding="utf-8") as fh:
                parsed = list(csv.DictReader(fh))
            self.assertEqual(len(parsed), len(rows))


if __name__ == "__main__":
    unittest.main()
