"""Clean-room research harness for RosenBridge-style virtualization-boundary IO (hanzoai/vfs#66).

Models the exact FUSE v7.31 framing in ``pkg/mount/serve.go`` and evaluates:
1. ``baseline_serve``: mirrors ``serve.go`` buffer allocation, payload copy, header+body concat,
   and serialized reply mutex (``c.wmu``).
2. ``vectored_reply``: eliminates the ``out = header + body`` copy (modeling ``net.Buffers`` /
   ``writev``) and separates urgent small replies from bulk 1 MiB frames.
3. ``ndp_ring_filter``: bounded, gas-metered, tenant-isolated read-only filter inspired by
   RosenBridge's host-userspace uBPF near-data processing concept.

This package uses the Python standard library only and modifies no Go sources. All latency
numbers collected here are host-local loopback stream simulations, not Linux KVM/QEMU/gVisor
``virtio-ndp`` or ``uBPF`` hardware measurements.
"""

from .protocol import (
    FUSE_IN_HEADER_LEN,
    FUSE_MAX_FRAME,
    FUSE_MAX_WRITE,
    FUSE_OP_GETATTR,
    FUSE_OP_LOOKUP,
    FUSE_OP_READ,
    FUSE_OP_WRITE,
    FUSE_OUT_HEADER_LEN,
    CopyCounters,
    FrameHeader,
    decode_in_header,
    decode_out_header,
    encode_in_frame,
    encode_out_frame_baseline,
    encode_out_frame_vectored,
    run_loopback_exchange,
)
from .sandbox import (
    BudgetExceededError,
    FairReplyQueue,
    IsolationError,
    NdpFilter,
    SandboxPolicy,
    TenantBuffer,
    check_vfsbench_read_completeness,
    execute_ndp_filter,
    should_enable_ndp,
)

__all__ = [
    "BudgetExceededError",
    "CopyCounters",
    "FUSE_IN_HEADER_LEN",
    "FUSE_MAX_FRAME",
    "FUSE_MAX_WRITE",
    "FUSE_OP_GETATTR",
    "FUSE_OP_LOOKUP",
    "FUSE_OP_READ",
    "FUSE_OP_WRITE",
    "FUSE_OUT_HEADER_LEN",
    "FrameHeader",
    "IsolationError",
    "NdpFilter",
    "SandboxPolicy",
    "TenantBuffer",
    "check_vfsbench_read_completeness",
    "decode_in_header",
    "decode_out_header",
    "encode_in_frame",
    "encode_out_frame_baseline",
    "encode_out_frame_vectored",
    "execute_ndp_filter",
    "run_loopback_exchange",
    "should_enable_ndp",
]
