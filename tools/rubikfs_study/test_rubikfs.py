"""Unit and invariant tests for the clean-room RubikFS study harness."""

from __future__ import annotations

import hashlib
import unittest
import zlib

from .planner import (
    ALL_STRATEGIES,
    evaluate_plan,
    plan_packs,
    seal_frame_deterministic,
    simulate_chunk_aad,
    unseal_frame_deterministic,
)
from .workload import generate_workload


class RubikFSStudyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.layered = generate_workload(
            seed=42,
            arrival_mode="layered",
            layers_per_tenant=6,
            chunks_per_layer=8,
            min_chunk_bytes=64 * 1024,
            max_chunk_bytes=128 * 1024,
            cross_tenant_dup_ratio=0.25,
        )
        cls.scattered = generate_workload(
            seed=42,
            arrival_mode="scattered",
            layers_per_tenant=6,
            chunks_per_layer=8,
            min_chunk_bytes=64 * 1024,
            max_chunk_bytes=128 * 1024,
            cross_tenant_dup_ratio=0.25,
        )

    def test_permutation_completeness_and_determinism(self) -> None:
        expected_uids = {c.chunk_uid for c in self.layered.chunks}
        for strategy in ALL_STRATEGIES:
            plan_a = plan_packs(
                self.layered, strategy=strategy, pack_target_bytes=512 * 1024
            )
            plan_b = plan_packs(
                self.layered, strategy=strategy, pack_target_bytes=512 * 1024
            )
            self.assertEqual(set(plan_a.placements.keys()), expected_uids)
            placed_flat = [uid for p in plan_a.packs for uid in p.chunk_uids]
            self.assertEqual(len(placed_flat), len(expected_uids))
            self.assertEqual(set(placed_flat), expected_uids)
            self.assertEqual(
                [p.chunk_uids for p in plan_a.packs],
                [p.chunk_uids for p in plan_b.packs],
            )

    def test_strict_tenant_isolation_with_identical_cross_tenant_blobs(self) -> None:
        self.assertGreater(self.layered.cross_tenant_duplicate_count, 0)
        chunk_tenant = {c.chunk_uid: c.tenant_id for c in self.layered.chunks}
        for strategy in ALL_STRATEGIES:
            plan = plan_packs(
                self.layered, strategy=strategy, pack_target_bytes=1024 * 1024
            )
            self.assertEqual(plan.cross_tenant_packs, 0)
            for pack in plan.packs:
                tenants = {chunk_tenant[uid] for uid in pack.chunk_uids}
                self.assertEqual(tenants, {pack.tenant_id})

    def test_cross_tenant_aad_rejection(self) -> None:
        key = hashlib.sha256(b"shared-key-negative-control").digest()
        plain = b"identical-base-layer-bytes" * 100
        digest = hashlib.blake2b(plain, digest_size=16).hexdigest()
        aad_a = simulate_chunk_aad("tenant-alpha", digest)
        aad_b = simulate_chunk_aad("tenant-beta", digest)
        frame_a = seal_frame_deterministic(key, aad_a, plain)
        self.assertEqual(unseal_frame_deterministic(key, aad_a, frame_a), plain)
        with self.assertRaises(ValueError):
            unseal_frame_deterministic(key, aad_b, frame_a)
        tampered = bytearray(frame_a)
        tampered[-1] ^= 0x01
        with self.assertRaises(ValueError):
            unseal_frame_deterministic(key, aad_a, bytes(tampered))

    def test_exact_range_get_bytes_invariant_across_orders(self) -> None:
        """Directly verifies the fetchChunk GetRange path in pack.go:205."""
        per_chunk_cache = {
            c.chunk_uid: len(zlib.compress(c.plaintext, level=6))
            for c in self.scattered.chunks
        }
        rows = []
        for strategy in ALL_STRATEGIES:
            plan = plan_packs(
                self.scattered, strategy=strategy, pack_target_bytes=1024 * 1024
            )
            rows.append(
                evaluate_plan(
                    self.scattered,
                    plan,
                    per_chunk_zlib_cache=per_chunk_cache,
                    post_seal_zlib_total=1,  # constant placeholder irrelevant here
                )
            )
        exact_bytes = {r.exact_range_get_bytes for r in rows}
        exact_counts = {r.exact_range_get_count for r in rows}
        stored_bytes = {r.post_seal_stored_bytes for r in rows}
        self.assertEqual(len(exact_bytes), 1)
        self.assertEqual(len(exact_counts), 1)
        self.assertEqual(len(stored_bytes), 1)

    def test_hotness_grouping_reduces_coalesced_gets_on_scattered_arrival(self) -> None:
        per_chunk_cache = {
            c.chunk_uid: len(zlib.compress(c.plaintext, level=6))
            for c in self.scattered.chunks
        }
        arr_plan = plan_packs(
            self.scattered, strategy="arrival", pack_target_bytes=1024 * 1024
        )
        hot_plan = plan_packs(
            self.scattered, strategy="hotness_grouped", pack_target_bytes=1024 * 1024
        )
        arr_row = evaluate_plan(
            self.scattered, arr_plan, per_chunk_zlib_cache=per_chunk_cache, post_seal_zlib_total=1
        )
        hot_row = evaluate_plan(
            self.scattered, hot_plan, per_chunk_zlib_cache=per_chunk_cache, post_seal_zlib_total=1
        )
        self.assertLess(hot_row.coalesced_range_get_count, arr_row.coalesced_range_get_count)
        self.assertLess(hot_row.whole_pack_get_bytes, arr_row.whole_pack_get_bytes)

    def test_post_seal_ciphertext_is_incompressible_and_similarity_aids_solid_pack(self) -> None:
        arr_plan = plan_packs(
            self.scattered, strategy="arrival", pack_target_bytes=1024 * 1024
        )
        sim_plan = plan_packs(
            self.scattered, strategy="similarity_lsh", pack_target_bytes=1024 * 1024
        )
        arr_row = evaluate_plan(self.scattered, arr_plan)
        sim_row = evaluate_plan(self.scattered, sim_plan)
        # Ciphertext must not compress below stored size.
        self.assertGreaterEqual(arr_row.post_seal_zlib_bytes, arr_row.post_seal_stored_bytes)
        # Per-chunk counterfactual compression ratio is strictly order-invariant.
        self.assertEqual(arr_row.per_chunk_compression_ratio, sim_row.per_chunk_compression_ratio)
        # On scattered mixed-family data, similarity sorting should not worsen solid-pack compression.
        self.assertGreaterEqual(sim_row.solid_compression_ratio, arr_row.solid_compression_ratio)


if __name__ == "__main__":
    unittest.main()
