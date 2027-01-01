"""Clean-room RubikFS pack planner and hanzoai/vfs read-path simulator.

Models three distinct regimes side-by-side:
1. Actual current `hanzoai/vfs` `main` path (`pack.go`):
   - Per-chunk authenticated sealing (simulated AEAD ciphertext + keyID header).
   - Uncompressed immutable packs laid end to end up to `pack_target`.
   - `fetchChunk` issues exact byte-range `GetRange(packKey, off, n)` requests.
2. Whole-pack fetch & coalesced range-GET baselines:
   - Whole-pack fetch (matching the assumption used by prior PR #104).
   - Zero-gap contiguous range coalescing (merging adjacent requested frames).
3. Counterfactual pre-seal compression (NOT built on `main`, per `LLM.md:364`):
   - Per-chunk pre-seal `zlib` (order-invariant, compatible with `GetRange`).
   - Solid-pack pre-seal `zlib` (order-sensitive compression ratio, requires
     fetching and decompressing the entire compressed pack on any chunk read).

Tenant isolation is enforced as a hard barrier BEFORE any clustering or packing:
packs and compression windows never mix chunks from different tenants.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
import hashlib
import hmac
import struct
import time
from typing import Callable, Literal
import zlib

from .workload import Chunk, Workload

Strategy = Literal[
    "arrival",
    "size_sorted",
    "similarity_lsh",
    "hotness_grouped",
    "hybrid_rubik",
]

ALL_STRATEGIES: tuple[Strategy, ...] = (
    "arrival",
    "size_sorted",
    "similarity_lsh",
    "hotness_grouped",
    "hybrid_rubik",
)

# Simulated sealed frame overhead: 1-byte keyID length + 8-byte keyID +
# 32-byte sealing context (bindLen) + 16-byte AEAD tag (comparable to compact framing).
FRAME_KEY_ID = b"k2026v01"
FRAME_OVERHEAD_BYTES = 1 + len(FRAME_KEY_ID) + 32 + 16

# 64-bit hash masks for compact MinHash-style byte-shingle sketch.
_NUM_SKETCH_HASHES = 32
_PRIME_MASK = (1 << 61) - 1
_HASH_COEFFS: tuple[tuple[int, int], ...] = tuple(
    (
        ((i + 1) * 0x9E3779B185EBCA87) % (_PRIME_MASK - 1) + 1,
        ((i + 17) * 0xC2B2AE3D27D4EB4F) % _PRIME_MASK,
    )
    for i in range(_NUM_SKETCH_HASHES)
)


@dataclass(frozen=True)
class ChunkPlacement:
    """Physical location of a sealed chunk frame inside an immutable pack."""

    chunk_uid: str
    tenant_id: str
    pack_id: str
    offset: int
    length: int
    plaintext_size: int


@dataclass(frozen=True)
class Pack:
    """Immutable pack containing chunks from strictly one tenant."""

    pack_id: str
    tenant_id: str
    chunk_uids: tuple[str, ...]
    sealed_bytes: int
    plaintext_bytes: int
    solid_compressed_bytes: int


@dataclass(frozen=True)
class PackPlan:
    """Complete packing layout produced for a workload under one strategy."""

    strategy: Strategy
    pack_target_bytes: int
    packs: list[Pack]
    placements: dict[str, ChunkPlacement]
    cross_tenant_packs: int
    plan_ms: float


@dataclass(frozen=True)
class EvaluationRow:
    """One reproducible measurement row written to docs/rubikfs.csv."""

    workload: str
    arrival_mode: str
    seed: int
    pack_target_bytes: int
    strategy: str
    chunks_total: int
    tenants_total: int
    cross_tenant_dups: int
    packs_total: int
    cross_tenant_packs: int
    plaintext_total_bytes: int
    boot_plaintext_bytes: int
    post_seal_stored_bytes: int
    post_seal_zlib_bytes: int
    pre_seal_per_chunk_zlib_bytes: int
    pre_seal_solid_pack_zlib_bytes: int
    exact_range_get_count: int
    exact_range_get_bytes: int
    coalesced_range_get_count: int
    coalesced_range_get_bytes: int
    whole_pack_get_count: int
    whole_pack_get_bytes: int
    solid_pack_read_count: int
    solid_pack_read_bytes: int
    whole_pack_read_amp: float
    solid_pack_read_amp: float
    solid_compression_ratio: float
    per_chunk_compression_ratio: float
    plan_ms: float


def simulate_chunk_aad(volume_id: str, content_hash_hex: str) -> bytes:
    """Simulate hanzoai/vfs `chunkAAD(v.id, id)` 32-byte sealing context."""
    h = hashlib.blake2b(digest_size=32)
    h.update(b"hanzoai/vfs chunk aad\x00")
    h.update(struct.pack("<I", len(volume_id)))
    h.update(volume_id.encode("utf-8"))
    h.update(struct.pack("<I", len(content_hash_hex)))
    h.update(content_hash_hex.encode("ascii"))
    return h.digest()


def seal_frame_deterministic(key: bytes, aad: bytes, plaintext: bytes) -> bytes:
    """Deterministic authenticated stream cipher stand-in for testing only.

    Produces pseudorandom ciphertext bound to `aad` (NOT for production crypto)
    so post-seal incompressibility and cross-tenant AAD rejection are empirically
    exercised rather than assumed.
    """
    header = bytes([len(FRAME_KEY_ID)]) + FRAME_KEY_ID + aad
    ks = hashlib.shake_256(key + aad).digest(len(plaintext))
    ct = bytes(a ^ b for a, b in zip(plaintext, ks))
    tag = hmac.new(key, aad + ct, hashlib.sha256).digest()[:16]
    return header + ct + tag


def unseal_frame_deterministic(key: bytes, expected_aad: bytes, frame: bytes) -> bytes:
    """Reverse `seal_frame_deterministic` and reject mismatched AAD or tampering."""
    key_id_len = frame[0]
    aad_start = 1 + key_id_len
    aad_end = aad_start + 32
    tag_start = len(frame) - 16
    if tag_start < aad_end:
        raise ValueError("truncated sealed frame")
    aad = frame[aad_start:aad_end]
    if not hmac.compare_digest(aad, expected_aad):
        raise ValueError("sealed for another volume, kind, or chunk")
    ct = frame[aad_end:tag_start]
    tag = frame[tag_start:]
    expected_tag = hmac.new(key, aad + ct, hashlib.sha256).digest()[:16]
    if not hmac.compare_digest(tag, expected_tag):
        raise ValueError("authentication tag mismatch")
    ks = hashlib.shake_256(key + aad).digest(len(ct))
    return bytes(a ^ b for a, b in zip(ct, ks))


def _minhash_signature(data: bytes, sample_step: int = 128) -> tuple[int, ...]:
    """Compute a compact MinHash sketch over sampled 16-byte shingles."""
    if len(data) < 16:
        shingles = [int.from_bytes(data.ljust(16, b"\x00"), "little") % _PRIME_MASK]
    else:
        # Sample evenly across the chunk so sketching stays O(chunk_size / step).
        shingles = [
            int.from_bytes(hashlib.blake2b(data[i : i + 16], digest_size=8).digest(), "little")
            % _PRIME_MASK
            for i in range(0, len(data) - 15, sample_step)
        ]
    sig: list[int] = []
    for a, b in _HASH_COEFFS:
        min_val = _PRIME_MASK
        for s in shingles:
            val = (a * s + b) % _PRIME_MASK
            if val < min_val:
                min_val = val
        sig.append(min_val)
    return tuple(sig)


def _sig_similarity(sig_a: tuple[int, ...], sig_b: tuple[int, ...]) -> int:
    """Count matching MinHash positions (proportional to Jaccard similarity)."""
    return sum(1 for x, y in zip(sig_a, sig_b) if x == y)


def _order_by_similarity(chunks: list[Chunk]) -> list[Chunk]:
    """Greedy nearest-neighbor traversal over MinHash sketches within one partition."""
    if len(chunks) <= 2:
        return list(chunks)

    sigs = {c.chunk_uid: _minhash_signature(c.plaintext) for c in chunks}
    # Deterministic seed order: start from smallest arrival_idx and greedily chain
    # the most similar unvisited neighbor using banded LSH candidates first.
    remaining = {c.chunk_uid: c for c in chunks}
    ordered: list[Chunk] = []

    bands_per_chunk: dict[str, tuple[tuple[int, int, int, int], ...]] = {}
    band_index: dict[tuple[int, tuple[int, int, int, int]], set[str]] = defaultdict(set)
    for uid, sig in sigs.items():
        b_list = []
        for b_idx in range(0, len(sig), 4):
            band = (sig[b_idx], sig[b_idx + 1], sig[b_idx + 2], sig[b_idx + 3])
            b_list.append(band)
            band_index[(b_idx, band)].add(uid)
        bands_per_chunk[uid] = tuple(b_list)

    def _pop_next(current_uid: str | None) -> Chunk:
        if current_uid is None:
            first = min(remaining.values(), key=lambda c: c.arrival_idx)
            del remaining[first.chunk_uid]
            return first

        cur_sig = sigs[current_uid]
        candidates: set[str] = set()
        for b_idx, band in enumerate(bands_per_chunk[current_uid]):
            candidates.update(band_index[(b_idx, band)])
        candidates.intersection_update(remaining.keys())
        pool = candidates if candidates else set(remaining.keys())
        best_uid = max(
            pool,
            key=lambda u: (_sig_similarity(cur_sig, sigs[u]), -remaining[u].arrival_idx),
        )
        return remaining.pop(best_uid)

    cur_uid: str | None = None
    while remaining:
        nxt = _pop_next(cur_uid)
        ordered.append(nxt)
        cur_uid = nxt.chunk_uid
    return ordered


def _order_tenant_chunks(tenant_chunks: list[Chunk], strategy: Strategy) -> list[Chunk]:
    """Order chunks strictly within a single tenant partition."""
    if strategy == "arrival":
        return sorted(tenant_chunks, key=lambda c: c.arrival_idx)
    if strategy == "size_sorted":
        return sorted(tenant_chunks, key=lambda c: (c.size, c.arrival_idx))
    if strategy == "similarity_lsh":
        return _order_by_similarity(sorted(tenant_chunks, key=lambda c: c.arrival_idx))
    if strategy == "hotness_grouped":
        return sorted(tenant_chunks, key=lambda c: (c.hot_tier, c.arrival_idx))
    if strategy == "hybrid_rubik":
        out: list[Chunk] = []
        tiers = sorted({c.hot_tier for c in tenant_chunks})
        for tier in tiers:
            tier_chunks = sorted(
                (c for c in tenant_chunks if c.hot_tier == tier),
                key=lambda c: c.arrival_idx,
            )
            out.extend(_order_by_similarity(tier_chunks))
        return out
    raise ValueError(f"unknown strategy: {strategy}")


def plan_packs(
    workload: Workload,
    *,
    strategy: Strategy,
    pack_target_bytes: int,
    zlib_level: int = 6,
) -> PackPlan:
    """Group chunks into single-tenant packs under the requested ordering strategy.

    Enforces a hard tenant barrier: chunks are partitioned by `tenant_id` before
    any ordering or compression window is formed.
    """
    t0 = time.perf_counter()
    by_tenant: dict[str, list[Chunk]] = defaultdict(list)
    for ch in workload.chunks:
        by_tenant[ch.tenant_id].append(ch)

    packs: list[Pack] = []
    placements: dict[str, ChunkPlacement] = {}
    cross_tenant_packs = 0

    for tenant_id in sorted(by_tenant.keys()):
        ordered = _order_tenant_chunks(by_tenant[tenant_id], strategy)
        cur_chunks: list[Chunk] = []
        cur_sealed_size = 0
        pack_seq = 0

        def _flush_pack() -> None:
            nonlocal cur_chunks, cur_sealed_size, pack_seq, cross_tenant_packs
            if not cur_chunks:
                return
            tenants_in_pack = {c.tenant_id for c in cur_chunks}
            if len(tenants_in_pack) > 1:
                cross_tenant_packs += 1
            pack_id = f"{tenant_id}/pack-{pack_seq:04d}"
            pack_seq += 1

            offset = 0
            plain_buf = bytearray()
            for ch in cur_chunks:
                frame_len = ch.size + FRAME_OVERHEAD_BYTES
                placements[ch.chunk_uid] = ChunkPlacement(
                    chunk_uid=ch.chunk_uid,
                    tenant_id=ch.tenant_id,
                    pack_id=pack_id,
                    offset=offset,
                    length=frame_len,
                    plaintext_size=ch.size,
                )
                offset += frame_len
                plain_buf.extend(ch.plaintext)

            solid_comp_len = len(zlib.compress(bytes(plain_buf), level=zlib_level))
            packs.append(
                Pack(
                    pack_id=pack_id,
                    tenant_id=tenant_id,
                    chunk_uids=tuple(c.chunk_uid for c in cur_chunks),
                    sealed_bytes=offset,
                    plaintext_bytes=len(plain_buf),
                    solid_compressed_bytes=solid_comp_len,
                )
            )
            cur_chunks = []
            cur_sealed_size = 0

        for ch in ordered:
            frame_len = ch.size + FRAME_OVERHEAD_BYTES
            if cur_chunks and cur_sealed_size + frame_len > pack_target_bytes:
                _flush_pack()
            cur_chunks.append(ch)
            cur_sealed_size += frame_len
        _flush_pack()

    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    return PackPlan(
        strategy=strategy,
        pack_target_bytes=pack_target_bytes,
        packs=packs,
        placements=placements,
        cross_tenant_packs=cross_tenant_packs,
        plan_ms=elapsed_ms,
    )


def _coalesce_ranges(intervals: list[tuple[int, int]], max_gap: int = 0) -> list[tuple[int, int]]:
    """Merge contiguous (or <= max_gap separated) [start, end) byte intervals."""
    if not intervals:
        return []
    ordered = sorted(intervals)
    merged: list[tuple[int, int]] = [ordered[0]]
    for start, end in ordered[1:]:
        prev_start, prev_end = merged[-1]
        if start <= prev_end + max_gap:
            merged[-1] = (prev_start, max(prev_end, end))
        else:
            merged.append((start, end))
    return merged


def evaluate_plan(
    workload: Workload,
    plan: PackPlan,
    *,
    per_chunk_zlib_cache: dict[str, int] | None = None,
    post_seal_zlib_total: int | None = None,
    zlib_level: int = 6,
) -> EvaluationRow:
    """Measure wire-path GETs, read amplification, and counterfactual compression."""
    chunk_map = {c.chunk_uid: c for c in workload.chunks}
    pack_map = {p.pack_id: p for p in plan.packs}

    if per_chunk_zlib_cache is None:
        per_chunk_zlib_cache = {
            c.chunk_uid: len(zlib.compress(c.plaintext, level=zlib_level))
            for c in workload.chunks
        }

    # Empirically test post-seal compressibility on deterministic stand-in ciphertext
    # when not precomputed by the benchmark driver (identical across pack orders).
    if post_seal_zlib_total is None:
        post_seal_zlib_total = 0
        tenant_keys: dict[str, bytes] = {}
        for ch in workload.chunks:
            key = tenant_keys.setdefault(
                ch.tenant_id, hashlib.sha256(ch.tenant_id.encode("utf-8")).digest()
            )
            aad = simulate_chunk_aad(ch.tenant_id, ch.content_hash)
            frame = seal_frame_deterministic(key, aad, ch.plaintext)
            post_seal_zlib_total += len(zlib.compress(frame, level=zlib_level))

    plaintext_total = sum(c.size for c in workload.chunks)
    post_seal_stored = sum(p.sealed_bytes for p in plan.packs)
    pre_chunk_zlib = sum(per_chunk_zlib_cache.values())
    pre_solid_zlib = sum(p.solid_compressed_bytes for p in plan.packs)

    boot_plaintext = sum(chunk_map[uid].size for uid in workload.boot_read_uids)

    # Regime 1: exact per-chunk GetRange (`fetchChunk` in pack.go:205).
    exact_get_count = len(workload.boot_read_uids)
    exact_get_bytes = sum(plan.placements[uid].length for uid in workload.boot_read_uids)

    # Regime 2: contiguous range coalescing (gap = 0) and whole-pack fetch (#104 model).
    ranges_by_pack: dict[str, list[tuple[int, int]]] = defaultdict(list)
    for uid in workload.boot_read_uids:
        pl = plan.placements[uid]
        ranges_by_pack[pl.pack_id].append((pl.offset, pl.offset + pl.length))

    coalesced_get_count = 0
    coalesced_get_bytes = 0
    whole_pack_get_count = len(ranges_by_pack)
    whole_pack_get_bytes = 0
    solid_read_bytes = 0

    for pack_id, intervals in ranges_by_pack.items():
        merged = _coalesce_ranges(intervals, max_gap=0)
        coalesced_get_count += len(merged)
        coalesced_get_bytes += sum(end - start for start, end in merged)
        p = pack_map[pack_id]
        whole_pack_get_bytes += p.sealed_bytes
        solid_read_bytes += p.solid_compressed_bytes

    whole_amp = whole_pack_get_bytes / boot_plaintext if boot_plaintext else 0.0
    solid_amp = solid_read_bytes / boot_plaintext if boot_plaintext else 0.0
    solid_ratio = plaintext_total / pre_solid_zlib if pre_solid_zlib else 0.0
    chunk_ratio = plaintext_total / pre_chunk_zlib if pre_chunk_zlib else 0.0

    return EvaluationRow(
        workload=workload.name,
        arrival_mode=workload.arrival_mode,
        seed=workload.seed,
        pack_target_bytes=plan.pack_target_bytes,
        strategy=plan.strategy,
        chunks_total=len(workload.chunks),
        tenants_total=len({c.tenant_id for c in workload.chunks}),
        cross_tenant_dups=workload.cross_tenant_duplicate_count,
        packs_total=len(plan.packs),
        cross_tenant_packs=plan.cross_tenant_packs,
        plaintext_total_bytes=plaintext_total,
        boot_plaintext_bytes=boot_plaintext,
        post_seal_stored_bytes=post_seal_stored,
        post_seal_zlib_bytes=post_seal_zlib_total,
        pre_seal_per_chunk_zlib_bytes=pre_chunk_zlib,
        pre_seal_solid_pack_zlib_bytes=pre_solid_zlib,
        exact_range_get_count=exact_get_count,
        exact_range_get_bytes=exact_get_bytes,
        coalesced_range_get_count=coalesced_get_count,
        coalesced_range_get_bytes=coalesced_get_bytes,
        whole_pack_get_count=whole_pack_get_count,
        whole_pack_get_bytes=whole_pack_get_bytes,
        solid_pack_read_count=whole_pack_get_count,
        solid_pack_read_bytes=solid_read_bytes,
        whole_pack_read_amp=round(whole_amp, 4),
        solid_pack_read_amp=round(solid_amp, 4),
        solid_compression_ratio=round(solid_ratio, 4),
        per_chunk_compression_ratio=round(chunk_ratio, 4),
        plan_ms=round(plan.plan_ms, 2),
    )


def run_sweep(
    *,
    seed: int = 20261229,
    pack_targets: tuple[int, ...] = (256 * 1024, 1024 * 1024, 4 * 1024 * 1024, 16 * 1024 * 1024),
    zlib_level: int = 6,
    on_progress: Callable[[str], None] | None = None,
) -> list[EvaluationRow]:
    """Run the full matched sweep over arrival modes, pack targets, and strategies."""
    from .workload import generate_workload

    rows: list[EvaluationRow] = []
    for arrival_mode in ("layered", "scattered"):
        workload = generate_workload(seed=seed, arrival_mode=arrival_mode)
        per_chunk_cache = {
            c.chunk_uid: len(zlib.compress(c.plaintext, level=zlib_level))
            for c in workload.chunks
        }
        # Compute empirical post-seal ciphertext zlib size once per workload.
        tenant_keys: dict[str, bytes] = {}
        post_seal_zlib_total = 0
        for ch in workload.chunks:
            key = tenant_keys.setdefault(
                ch.tenant_id, hashlib.sha256(ch.tenant_id.encode("utf-8")).digest()
            )
            aad = simulate_chunk_aad(ch.tenant_id, ch.content_hash)
            frame = seal_frame_deterministic(key, aad, ch.plaintext)
            post_seal_zlib_total += len(zlib.compress(frame, level=zlib_level))

        for target in pack_targets:
            for strategy in ALL_STRATEGIES:
                plan = plan_packs(
                    workload,
                    strategy=strategy,
                    pack_target_bytes=target,
                    zlib_level=zlib_level,
                )
                row = evaluate_plan(
                    workload,
                    plan,
                    per_chunk_zlib_cache=per_chunk_cache,
                    post_seal_zlib_total=post_seal_zlib_total,
                    zlib_level=zlib_level,
                )
                rows.append(row)
                if on_progress:
                    on_progress(
                        f"{arrival_mode} target={target // 1024}KiB strategy={strategy} "
                        f"exact={row.exact_range_get_bytes} coalesced_gets={row.coalesced_range_get_count} "
                        f"whole_amp={row.whole_pack_read_amp} solid_ratio={row.solid_compression_ratio}"
                    )
    return rows
