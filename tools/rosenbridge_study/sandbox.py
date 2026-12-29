"""Clean-room isolation sandbox, bounded NDP filter, fairness queue, and gating helpers."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import struct


class IsolationError(PermissionError):
    """Raised on any cross-tenant, out-of-bounds, or integer-overflow descriptor access."""


class BudgetExceededError(RuntimeError):
    """Raised when a sandboxed NDP program exceeds its instruction/gas budget."""


MAX_LOGICAL_FILE_SIZE = 1 << 62  # matches file.go MaxSize


@dataclass(frozen=True)
class SandboxPolicy:
    """Bounds enforced before any guest-supplied filter touches host-side VFS cache bytes."""

    max_gas: int = 4096
    max_record_size: int = 4096
    max_output_bytes: int = 1 << 20  # 1 MiB, matches serve.go maxWrite
    max_range_bytes: int = 1 << 20


@dataclass(frozen=True)
class TenantBuffer:
    """Read-only host memory descriptor pinned to one tenant ID and Round generation."""

    tenant_id: str
    round_id: int
    data: memoryview

    def __post_init__(self) -> None:
        if not self.tenant_id:
            raise ValueError("tenant_id required")
        if self.round_id <= 0:
            raise ValueError("round_id must be positive (fenced)")
        if not self.data.readonly:
            object.__setattr__(self, "data", memoryview(bytes(self.data)))


@dataclass(frozen=True)
class NdpFilter:
    """Fixed-record byte-range predicate inspired by RosenBridge's safe uBPF offload.

    Scans fixed-size records inside ``[offset, offset + length)`` and emits only records
    matching ``tag_offset .. tag_offset + len(match_bytes) == match_bytes``.
    """

    tenant_id: str
    expected_round: int
    offset: int
    length: int
    record_size: int
    tag_offset: int
    match_bytes: bytes
    gas_per_record: int = 16


@dataclass
class NdpResult:
    matched_records: int
    output_bytes: bytes
    gas_used: int
    records_scanned: int
    boundary_bytes_saved: int


def execute_ndp_filter(
    buf: TenantBuffer,
    flt: NdpFilter,
    policy: SandboxPolicy | None = None,
) -> NdpResult:
    """Execute a bounded read-only NDP filter with strict tenant/bounds/gas verification."""
    pol = policy or SandboxPolicy()

    if flt.tenant_id != buf.tenant_id:
        raise IsolationError(f"cross-tenant access denied: {flt.tenant_id!r} != {buf.tenant_id!r}")
    if flt.expected_round != buf.round_id:
        raise IsolationError(f"stale round denied: {flt.expected_round} != {buf.round_id}")
    if flt.offset < 0 or flt.length < 0:
        raise IsolationError("negative offset or length denied")
    if flt.offset > MAX_LOGICAL_FILE_SIZE or flt.length > MAX_LOGICAL_FILE_SIZE:
        raise IsolationError("offset or length exceeds MaxSize")
    end = flt.offset + flt.length
    if end < flt.offset or end > MAX_LOGICAL_FILE_SIZE:
        raise IsolationError("offset+length overflow denied")
    if flt.length > pol.max_range_bytes:
        raise IsolationError(f"range length {flt.length} exceeds policy cap {pol.max_range_bytes}")
    if end > len(buf.data):
        raise IsolationError(f"out-of-bounds range [{flt.offset}, {end}) for buffer len {len(buf.data)}")
    if flt.record_size <= 0 or flt.record_size > pol.max_record_size:
        raise IsolationError(f"invalid record_size {flt.record_size}")
    if flt.tag_offset < 0 or flt.tag_offset + len(flt.match_bytes) > flt.record_size:
        raise IsolationError("predicate slice outside record bounds")
    if flt.length % flt.record_size != 0:
        raise IsolationError("range length must align to record_size")

    gas_used = 0
    matched = 0
    scanned = 0
    out = bytearray()
    view = buf.data
    match_len = len(flt.match_bytes)
    tag_end = flt.tag_offset + match_len
    target = flt.match_bytes

    for pos in range(flt.offset, end, flt.record_size):
        gas_used += flt.gas_per_record
        if gas_used > pol.max_gas:
            raise BudgetExceededError(f"NDP gas budget exceeded: {gas_used} > {pol.max_gas}")
        scanned += 1
        if view[pos + flt.tag_offset : pos + tag_end] == target:
            if len(out) + flt.record_size > pol.max_output_bytes:
                raise IsolationError("output cap exceeded")
            out.extend(view[pos : pos + flt.record_size])
            matched += 1

    saved = max(0, flt.length - len(out))
    return NdpResult(
        matched_records=matched,
        output_bytes=bytes(out),
        gas_used=gas_used,
        records_scanned=scanned,
        boundary_bytes_saved=saved,
    )


def make_tagged_records(count: int, record_size: int = 256, match_every: int = 20) -> bytes:
    """Build deterministic fixed-size records where 1/match_every carry the target tag."""
    if record_size < 16:
        raise ValueError("record_size must be >= 16")
    raw = bytearray(count * record_size)
    for i in range(count):
        base = i * record_size
        tag = b"HIT!" if (match_every > 0 and i % match_every == 0) else b"MISS"
        raw[base : base + 4] = tag
        struct.pack_into("<I", raw, base + 4, i)
        fill = (i * 31 + 17) & 0xFF
        for j in range(8, record_size):
            raw[base + j] = (fill + j) & 0xFF
    return bytes(raw)


@dataclass
class QueuedReply:
    tenant_id: str
    unique: int
    nbytes: int
    enqueued_at_us: float


@dataclass
class FairReplyQueue:
    """Weighted per-tenant fair reply queue preventing bulk 1 MiB HOL blocking.

    Models replacing ``serve.go:192`` single FIFO ``c.wmu`` lock with bounded per-tenant
    deficit round-robin scheduling (default quantum 64 KiB).
    """

    quantum_bytes: int = 64 << 10
    _queues: dict[str, deque[QueuedReply]] = field(default_factory=dict)
    _deficit: dict[str, int] = field(default_factory=dict)
    _order: deque[str] = field(default_factory=deque)

    def enqueue(self, item: QueuedReply) -> None:
        if item.tenant_id not in self._queues:
            self._queues[item.tenant_id] = deque()
            self._deficit[item.tenant_id] = 0
            self._order.append(item.tenant_id)
        self._queues[item.tenant_id].append(item)

    def pop_next(self) -> QueuedReply | None:
        if not self._order:
            return None
        attempts = len(self._order) * 32
        while self._order and attempts > 0:
            attempts -= 1
            tid = self._order[0]
            q = self._queues[tid]
            if not q:
                self._order.popleft()
                del self._queues[tid]
                del self._deficit[tid]
                continue
            head = q[0]
            # Always allow single small control/metadata frame immediately with quantum credit.
            if self._deficit[tid] < head.nbytes:
                self._deficit[tid] += self.quantum_bytes
            if head.nbytes <= self._deficit[tid]:
                self._deficit[tid] -= head.nbytes
                q.popleft()
                self._order.rotate(-1)
                return head
            self._order.rotate(-1)
        # Fallback if a single reply exceeds 32 quanta.
        if not self._order:
            return None
        tid = self._order[0]
        item = self._queues[tid].popleft()
        self._deficit[tid] = 0
        self._order.rotate(-1)
        return item


def should_enable_ndp(
    transport_share: float,
    selectivity_ratio: float,
    cold_backend_ms: float = 0.0,
    min_transport_share: float = 0.30,
    max_selectivity: float = 0.50,
    max_cold_backend_ms: float = 2.0,
) -> tuple[bool, str]:
    """Conditional gating rule from hanzoai/vfs#66 / HIP-1344.

    Returns ``(False, reason)`` when gofer/socket boundary cost is not the primary
    bottleneck (e.g., cold S3 + PQ unseal dominates) or when selectivity is too high
    (nearly all bytes must cross the boundary anyway).
    """
    if cold_backend_ms > max_cold_backend_ms:
        return False, f"cold backend latency ({cold_backend_ms:.2f} ms) dominates boundary copy"
    if transport_share < min_transport_share:
        return False, f"transport share ({transport_share:.1%}) below gating threshold ({min_transport_share:.0%})"
    if selectivity_ratio > max_selectivity:
        return False, f"selectivity ({selectivity_ratio:.1%}) too high for NDP filter benefit"
    return True, "hot-cache boundary copy dominates and selectivity justifies NDP offload"


def check_vfsbench_read_completeness(
    file_size_bytes: int,
    configured_span_bytes: int,
    bytes_read_on_pass: int,
) -> tuple[bool, str]:
    """Detect the silent premature-EOF condition observed in tools/vfsbench/main.go:348-360,587-600.

    Returns ``(ok, diagnostic)``. A short fixture whose size is less than ``configured_span_bytes``
    causes both ``benchVFSSequentialRead`` and ``benchFSBenchmark`` to stop after EOF with an
    empty Error field unless validated explicitly.
    """
    if file_size_bytes < configured_span_bytes:
        return (
            False,
            f"short_input_eof: fixture={file_size_bytes} < requested_span={configured_span_bytes}",
        )
    if bytes_read_on_pass < configured_span_bytes:
        return (
            False,
            f"incomplete_read: bytes_read={bytes_read_on_pass} < requested_span={configured_span_bytes}",
        )
    return True, "ok"
