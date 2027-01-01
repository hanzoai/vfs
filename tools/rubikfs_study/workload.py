"""Deterministic synthetic base-image workload generator for the RubikFS study.

Generates multi-tenant immutable base-image chunks with realistic byte-level
content similarity across six content families, plus an explicit cross-tenant
duplicate subset so tenant-isolation barriers are exercised directly.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import random
from typing import Literal

ArrivalMode = Literal["layered", "scattered"]

# Content families representing common sandbox base-image files.
CONTENT_FAMILIES = (
    "python_pkg",
    "js_bundle",
    "json_manifest",
    "docs_header",
    "elf_table",
    "high_entropy",
)

# Shared boilerplate templates so chunks within the same family share genuine
# n-gram similarity while still carrying unique per-chunk payloads.
_FAMILY_TEMPLATES: dict[str, tuple[bytes, ...]] = {
    "python_pkg": (
        (
            b'"""Standard runtime utility module for container image bootstrap."""\n'
            b"from __future__ import annotations\n"
            b"from dataclasses import dataclass\n"
            b"from typing import Any, Callable, Iterable, Mapping, Optional\n"
            b"import collections, functools, itertools, json, os, pathlib, sys\n\n"
            b"@dataclass(frozen=True)\n"
            b"class ServiceConfig:\n"
            b"    host: str = '127.0.0.1'\n"
            b"    port: int = 8080\n"
            b"    timeout_ms: int = 5000\n"
            b"    max_retries: int = 3\n"
            b"    enable_metrics: bool = True\n\n"
            b"def validate_payload(record: Mapping[str, Any], required: Iterable[str]) -> bool:\n"
            b"    for field in required:\n"
            b"        if field not in record or record[field] is None:\n"
            b"            return False\n"
            b"    return True\n\n"
        ),
        (
            b"def normalize_headers(headers: Mapping[str, str]) -> dict[str, str]:\n"
            b"    return {k.strip().lower(): v.strip() for k, v in headers.items() if k}\n\n"
            b"def chunk_sequence(items: list[Any], size: int) -> list[list[Any]]:\n"
            b"    if size <= 0:\n"
            b"        raise ValueError('chunk size must be positive')\n"
            b"    return [items[i : i + size] for i in range(0, len(items), size)]\n\n"
        ),
    ),
    "js_bundle": (
        (
            b"export const createStore = (initialState, reducer) => {\n"
            b"  let state = initialState;\n"
            b"  const listeners = new Set();\n"
            b"  return {\n"
            b"    getState: () => state,\n"
            b"    dispatch: (action) => {\n"
            b"      state = reducer(state, action);\n"
            b"      for (const fn of listeners) fn(state);\n"
            b"    },\n"
            b"    subscribe: (fn) => { listeners.add(fn); return () => listeners.delete(fn); },\n"
            b"  };\n"
            b"};\n"
            b"export function formatBytes(value) {\n"
            b"  const units = ['B', 'KiB', 'MiB', 'GiB'];\n"
            b"  let n = value; let idx = 0;\n"
            b"  while (n >= 1024 && idx < units.length - 1) { n /= 1024; idx += 1; }\n"
            b"  return `${n.toFixed(1)} ${units[idx]}`;\n"
            b"}\n"
        ),
        (
            b"export const retryAsync = async (fn, attempts = 3, delayMs = 25) => {\n"
            b"  let lastErr;\n"
            b"  for (let i = 0; i < attempts; i += 1) {\n"
            b"    try { return await fn(); } catch (err) { lastErr = err; }\n"
            b"    await new Promise((r) => setTimeout(r, delayMs * (i + 1)));\n"
            b"  }\n"
            b"  throw lastErr;\n"
            b"};\n"
        ),
    ),
    "json_manifest": (
        (
            b'{"schema":"https://example.invalid/manifest/v2","license":"Apache-2.0",'
            b'"dependencies":{"core":"1.14.2","http":"2.8.0","crypto":"3.4.1",'
            b'"codec":"1.9.5","metrics":"0.12.7","logging":"2.1.4"},'
            b'"engines":{"node":">=20","python":">=3.11"},"files":["dist/","lib/"]}\n'
        ),
        (
            b'{"entry":{"kind":"artifact","platform":"linux-amd64","verified":true,'
            b'"permissions":"0644","compression":"none","integrity":"sha256:placeholder"}}\n'
        ),
    ),
    "docs_header": (
        (
            b"/* Licensed under the Apache License, Version 2.0 (the 'License');\n"
            b" * you may not use this file except in compliance with the License.\n"
            b" * Unless required by applicable law or agreed to in writing, software\n"
            b" * distributed under the License is distributed on an 'AS IS' BASIS,\n"
            b" * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.\n"
            b" * See the License for the specific language governing permissions and\n"
            b" * limitations under the License. */\n"
            b"#ifndef RUNTIME_INTERFACE_H\n#define RUNTIME_INTERFACE_H\n"
            b"#include <stdint.h>\n#include <stddef.h>\n"
            b"int runtime_init(const char *config_path, uint32_t flags);\n"
            b"int runtime_read(uint64_t handle, void *buf, size_t len, uint64_t off);\n"
            b"#endif\n"
        ),
        (
            b"## Usage Notes\n"
            b"Configure the immutable base layer before mounting the writable overlay.\n"
            b"Verify chunk digests after every read from remote object storage.\n"
            b"Do not mix tenant volume identifiers across shared pack objects.\n\n"
        ),
    ),
    "elf_table": (
        (
            b"\x7fELF\x02\x01\x01\x00" + b"\x00" * 8
            + b"\x03\x00\x3e\x00\x01\x00\x00\x00"
            + b"\x00\x10\x00\x00\x00\x00\x00\x00"
            + b"\x40\x00\x00\x00\x00\x00\x00\x00"
            + b"\x00\x00\x00\x00\x00\x00\x00\x00"
            + b"\x48\x89\xe5\x48\x83\xec\x20\x48\x89\x7d\xf8\x48\x89\x75\xf0" * 8
            + b"\x0f\x1f\x44\x00\x00" * 16
        ),
        (
            b".text\x00.rodata\x00.data\x00.bss\x00.symtab\x00.strtab\x00.rela.plt\x00"
            + b"\x00\x00\x00\x00\x08\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00" * 6
        ),
    ),
}


@dataclass(frozen=True)
class Chunk:
    """One immutable content chunk belonging to a single tenant volume."""

    chunk_uid: str
    tenant_id: str
    layer_id: int
    family: str
    hot_tier: int  # 0 = boot-critical hot, 1 = warm runtime, 2 = cold archive
    arrival_idx: int
    plaintext: bytes
    content_hash: str

    @property
    def size(self) -> int:
        return len(self.plaintext)


@dataclass(frozen=True)
class Workload:
    """Complete multi-tenant base-image chunk set and deterministic boot trace."""

    name: str
    seed: int
    arrival_mode: ArrivalMode
    chunks: list[Chunk]
    boot_read_uids: list[str]
    cross_tenant_duplicate_count: int


def _derive_bytes(rng: random.Random, length: int) -> bytes:
    """Fast deterministic pseudo-random bytes."""
    return rng.randbytes(length)


def _synthesize_chunk_bytes(
    family: str,
    target_size: int,
    rng: random.Random,
    variant_id: int,
) -> bytes:
    """Build realistic chunk content with controlled intra-family similarity."""
    if family == "high_entropy":
        return _derive_bytes(rng, target_size)

    templates = _FAMILY_TEMPLATES[family]
    out = bytearray()
    block_idx = 0
    while len(out) < target_size:
        tmpl = templates[(block_idx + rng.randrange(len(templates))) % len(templates)]
        out.extend(tmpl)
        # Mix deterministic variation so chunks are genuinely distinct, not copies.
        if family == "elf_table":
            # Sparse instruction/table variance typical of compiled binaries.
            noise_len = min(192, max(32, len(tmpl) // 2))
            out.extend(_derive_bytes(rng, noise_len))
        else:
            tag = (
                f"/* v={variant_id} b={block_idx} r={rng.getrandbits(32):08x} "
                f"sym=mod_{variant_id % 17}_{block_idx % 29} */\n"
            ).encode("ascii")
            out.extend(tag)
            # Small random payload section to cap compressibility realistically.
            if block_idx % 3 == 0:
                out.extend(f"const token_{block_idx} = '{rng.getrandbits(64):016x}';\n".encode("ascii"))
        block_idx += 1
    return bytes(out[:target_size])


def generate_workload(
    *,
    seed: int = 20261229,
    arrival_mode: ArrivalMode = "layered",
    tenants: tuple[str, ...] = ("tenant-alpha", "tenant-beta"),
    layers_per_tenant: int = 8,
    chunks_per_layer: int = 12,
    min_chunk_bytes: int = 64 * 1024,
    max_chunk_bytes: int = 256 * 1024,
    cross_tenant_dup_ratio: float = 0.20,
    boot_hot_ratio: float = 0.25,
) -> Workload:
    """Create a deterministic multi-tenant immutable base-image workload.

    Chunk sizes stay >= 64 KiB (matching `chunk.go`'s `minChunk`) while keeping
    the default corpus compact (~30 MiB) so full zlib solid-pack sweeps finish in
    seconds on standard developer hardware.
    """
    rng = random.Random(seed)
    chunks: list[Chunk] = []
    boot_read_uids: list[str] = []
    cross_tenant_dups = 0
    alpha_pool: list[bytes] = []

    for t_idx, tenant_id in enumerate(tenants):
        tenant_chunks: list[Chunk] = []
        for layer_id in range(layers_per_tenant):
            # Hot tier 0: early boot layers (0, 1); tier 1: mid layers; tier 2: archive.
            if layer_id < max(1, layers_per_tenant // 4):
                layer_hot_tier = 0
            elif layer_id < max(2, (layers_per_tenant * 5) // 8):
                layer_hot_tier = 1
            else:
                layer_hot_tier = 2

            for c_idx in range(chunks_per_layer):
                size = rng.randrange(min_chunk_bytes, max_chunk_bytes + 1, 4096)
                family = CONTENT_FAMILIES[(layer_id + c_idx) % len(CONTENT_FAMILIES)]
                is_cross_dup = (
                    t_idx > 0
                    and bool(alpha_pool)
                    and rng.random() < cross_tenant_dup_ratio
                )
                if is_cross_dup:
                    payload = alpha_pool[rng.randrange(len(alpha_pool))]
                    cross_tenant_dups += 1
                else:
                    payload = _synthesize_chunk_bytes(
                        family=family,
                        target_size=size,
                        rng=rng,
                        variant_id=t_idx * 10_000 + layer_id * 100 + c_idx,
                    )
                    if t_idx == 0:
                        alpha_pool.append(payload)

                content_hash = hashlib.blake2b(payload, digest_size=16).hexdigest()
                # Slightly mix some hot chunks into later layers to mirror real boot traces.
                hot_tier = layer_hot_tier
                if layer_hot_tier != 0 and rng.random() < 0.08:
                    hot_tier = 0
                elif layer_hot_tier == 0 and rng.random() < 0.15:
                    hot_tier = 1

                chunk_uid = f"{tenant_id}:L{layer_id:02d}:C{c_idx:02d}"
                tenant_chunks.append(
                    Chunk(
                        chunk_uid=chunk_uid,
                        tenant_id=tenant_id,
                        layer_id=layer_id,
                        family=family,
                        hot_tier=hot_tier,
                        arrival_idx=0,  # filled after ordering
                        plaintext=payload,
                        content_hash=content_hash,
                    )
                )

        if arrival_mode == "scattered":
            # Simulates rebuilt base layers or parallel Config.Workers completion order.
            rng.shuffle(tenant_chunks)

        # Assign arrival index and deterministic cold-boot working set per tenant.
        for idx, ch in enumerate(tenant_chunks):
            stamped = Chunk(
                chunk_uid=ch.chunk_uid,
                tenant_id=ch.tenant_id,
                layer_id=ch.layer_id,
                family=ch.family,
                hot_tier=ch.hot_tier,
                arrival_idx=idx,
                plaintext=ch.plaintext,
                content_hash=ch.content_hash,
            )
            chunks.append(stamped)

        # Boot trace reads mostly hot-tier-0 chunks, plus a small fraction of warm chunks.
        hot_candidates = [c.chunk_uid for c in tenant_chunks if c.hot_tier == 0]
        warm_candidates = [c.chunk_uid for c in tenant_chunks if c.hot_tier == 1]
        desired = max(1, int(len(tenant_chunks) * boot_hot_ratio))
        chosen = hot_candidates[:desired]
        if len(chosen) < desired and warm_candidates:
            need = desired - len(chosen)
            chosen.extend(warm_candidates[:need])
        boot_read_uids.extend(chosen)

    return Workload(
        name=f"base_image_{arrival_mode}",
        seed=seed,
        arrival_mode=arrival_mode,
        chunks=chunks,
        boot_read_uids=boot_read_uids,
        cross_tenant_duplicate_count=cross_tenant_dups,
    )
