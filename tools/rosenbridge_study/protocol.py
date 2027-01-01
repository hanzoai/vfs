"""Exact FUSE v7.31 socket framing parity with pkg/mount/serve.go plus copy accounting."""

from __future__ import annotations

from dataclasses import dataclass
import socket
import struct
import threading

# Constants matched directly to pkg/mount/serve.go (commit f68731f).
FUSE_OP_LOOKUP = 1
FUSE_OP_GETATTR = 3
FUSE_OP_READ = 15
FUSE_OP_WRITE = 16

FUSE_IN_HEADER_LEN = 40   # serve.go:82
FUSE_OUT_HEADER_LEN = 16  # serve.go:83
FUSE_MAX_WRITE = 1 << 20  # serve.go:87 (1 MiB)
FUSE_MAX_FRAME = FUSE_MAX_WRITE + 4096  # serve.go:89

# Little-endian wire formats matching binary.NativeEndian on x86_64/arm64 hosts:
#   fuse_in_header:  len(u32), opcode(u32), unique(u64), nodeid(u64), uid(u32), gid(u32), pid(u32), pad(u32)
#   fuse_out_header: len(u32), error(i32), unique(u64)
_IN_HEADER_STRUCT = struct.Struct("<IIQQIIII")
_OUT_HEADER_STRUCT = struct.Struct("<IiQ")
_READ_ARGS_STRUCT = struct.Struct("<QQII")  # fh, offset, size, read_flags


@dataclass(frozen=True)
class FrameHeader:
    length: int
    opcode: int
    unique: int
    node: int
    uid: int
    gid: int
    pid: int = 0


@dataclass
class CopyCounters:
    """Tracks userspace copies, allocations, syscalls, and boundary bytes for one exchange."""

    userspace_copies: int = 0
    userspace_bytes_copied: int = 0
    heap_allocations: int = 0
    socket_read_calls: int = 0
    socket_write_calls: int = 0
    boundary_bytes_tx: int = 0


def encode_in_frame(
    opcode: int,
    unique: int,
    node: int,
    body: bytes = b"",
    uid: int = 1000,
    gid: int = 1000,
    pid: int = 1,
) -> bytes:
    """Encode one FUSE request frame matching pkg/mount/serve.go."""
    total_len = FUSE_IN_HEADER_LEN + len(body)
    if total_len < FUSE_IN_HEADER_LEN or total_len > FUSE_MAX_FRAME:
        raise ValueError(f"invalid FUSE request frame length: {total_len}")
    header = _IN_HEADER_STRUCT.pack(total_len, opcode, unique, node, uid, gid, pid, 0)
    return header + body


def encode_read_body(fh: int, offset: int, size: int) -> bytes:
    return _READ_ARGS_STRUCT.pack(fh, offset, size, 0)


def decode_in_header(raw: bytes) -> FrameHeader:
    if len(raw) < FUSE_IN_HEADER_LEN:
        raise ValueError(f"short FUSE in_header: {len(raw)} < {FUSE_IN_HEADER_LEN}")
    length, opcode, unique, node, uid, gid, pid, _pad = _IN_HEADER_STRUCT.unpack_from(raw, 0)
    if length < FUSE_IN_HEADER_LEN or length > FUSE_MAX_FRAME:
        raise ValueError(f"out-of-range FUSE frame length: {length}")
    return FrameHeader(length=length, opcode=opcode, unique=unique, node=node, uid=uid, gid=gid, pid=pid)


def decode_out_header(raw: bytes) -> tuple[int, int, int]:
    if len(raw) < FUSE_OUT_HEADER_LEN:
        raise ValueError(f"short FUSE out_header: {len(raw)} < {FUSE_OUT_HEADER_LEN}")
    return _OUT_HEADER_STRUCT.unpack_from(raw, 0)


def encode_out_frame_baseline(
    unique: int,
    source_chunk: bytes | memoryview,
    offset: int,
    size: int,
    err_code: int = 0,
    counters: CopyCounters | None = None,
) -> bytes:
    """Mirror pkg/mount/serve.go opRead (lines 474-479) + reply (lines 292-299).

    Performs two userspace payload copies and two heap allocations:
    1. Allocate ``buf`` and copy slice from settled chunk cache (``ReadAt``).
    2. Allocate ``out`` and copy ``header + buf`` before single ``Write``.
    """
    if err_code != 0:
        header = _OUT_HEADER_STRUCT.pack(FUSE_OUT_HEADER_LEN, -abs(err_code), unique)
        if counters is not None:
            counters.heap_allocations += 1
            counters.socket_write_calls += 1
            counters.boundary_bytes_tx += len(header)
        return header

    view = memoryview(source_chunk)[offset : offset + size]
    # Copy 1: simulate buf := make([]byte, min(size, maxWrite)); f.ReadAt(ctx, buf, off)
    read_buf = bytes(view)
    header = _OUT_HEADER_STRUCT.pack(FUSE_OUT_HEADER_LEN + len(read_buf), 0, unique)
    # Copy 2: simulate out := make([]byte, 16, 16+len(body)); out = append(out, body...)
    out = header + read_buf
    if counters is not None:
        counters.userspace_copies += 2
        counters.userspace_bytes_copied += len(read_buf) * 2
        counters.heap_allocations += 2
        counters.socket_write_calls += 1
        counters.boundary_bytes_tx += len(out)
    return out


def encode_out_frame_vectored(
    unique: int,
    source_chunk: bytes | memoryview,
    offset: int,
    size: int,
    header_scratch: bytearray,
    err_code: int = 0,
    counters: CopyCounters | None = None,
) -> tuple[memoryview, memoryview]:
    """Model vectored writev / net.Buffers reply directly from cached slice view.

    Eliminates both the ``opRead`` staging buffer copy and the ``reply`` concat copy.
    Header is packed into a caller-reused 16-byte scratch buffer.
    """
    if err_code != 0:
        _OUT_HEADER_STRUCT.pack_into(header_scratch, 0, FUSE_OUT_HEADER_LEN, -abs(err_code), unique)
        empty = memoryview(b"")
        if counters is not None:
            counters.socket_write_calls += 1
            counters.boundary_bytes_tx += FUSE_OUT_HEADER_LEN
        return memoryview(header_scratch)[:FUSE_OUT_HEADER_LEN], empty

    payload_view = memoryview(source_chunk)[offset : offset + size]
    _OUT_HEADER_STRUCT.pack_into(header_scratch, 0, FUSE_OUT_HEADER_LEN + len(payload_view), 0, unique)
    if counters is not None:
        # Zero userspace payload copies; header written into reused scratch slot.
        counters.userspace_copies += 0
        counters.userspace_bytes_copied += 0
        counters.heap_allocations += 0
        counters.socket_write_calls += 1  # single logical writev / net.Buffers write
        counters.boundary_bytes_tx += FUSE_OUT_HEADER_LEN + len(payload_view)
    return memoryview(header_scratch)[:FUSE_OUT_HEADER_LEN], payload_view


def _recv_exact(sock: socket.socket, n: int, counters: CopyCounters | None = None) -> bytes:
    buf = bytearray(n)
    view = memoryview(buf)
    got = 0
    while got < n:
        chunk = sock.recv_into(view[got:], n - got)
        if counters is not None:
            counters.socket_read_calls += 1
        if chunk == 0:
            raise EOFError("loopback socket closed before frame completed")
        got += chunk
    return bytes(buf)


def run_loopback_exchange(
    payload_chunk: bytes,
    requests: list[tuple[int, int, int]],
    mode: str = "baseline",
) -> tuple[list[bytes], CopyCounters]:
    """Run real AF_INET loopback TCP request/reply exchanges for a list of (unique, off, size).

    Args:
        payload_chunk: Backing read-only plaintext chunk simulating ``v.chunks`` cache hit.
        requests: List of ``(unique_id, offset, length)`` reads.
        mode: ``"baseline"`` (mirrors ``serve.go``) or ``"vectored"`` (models ``writev``).
    """
    if mode not in {"baseline", "vectored"}:
        raise ValueError(f"unsupported mode: {mode}")

    srv_counters = CopyCounters()
    received: list[bytes] = []
    srv_err: list[BaseException] = []

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    host, port = listener.getsockname()

    def server() -> None:
        try:
            conn, _addr = listener.accept()
            with conn:
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                hdr_scratch = bytearray(FUSE_OUT_HEADER_LEN)
                for _ in range(len(requests)):
                    len_prefix = _recv_exact(conn, 4, srv_counters)
                    frame_len = struct.unpack("<I", len_prefix)[0]
                    rest = _recv_exact(conn, frame_len - 4, srv_counters)
                    hdr = decode_in_header(len_prefix + rest)
                    _fh, off, size, _flags = _READ_ARGS_STRUCT.unpack_from(rest, FUSE_IN_HEADER_LEN - 4)
                    if hdr.opcode != FUSE_OP_READ or off + size > len(payload_chunk):
                        out = encode_out_frame_baseline(hdr.unique, b"", 0, 0, err_code=22, counters=srv_counters)
                        conn.sendall(out)
                        continue
                    if mode == "baseline":
                        out = encode_out_frame_baseline(hdr.unique, payload_chunk, off, size, counters=srv_counters)
                        conn.sendall(out)
                    else:
                        hv, pv = encode_out_frame_vectored(
                            hdr.unique, payload_chunk, off, size, hdr_scratch, counters=srv_counters
                        )
                        # Python stdlib has no cross-platform TCP sendmsg with multiple iovecs on
                        # Windows; send both memoryviews directly without concatenating in userspace.
                        conn.sendall(hv)
                        if pv:
                            conn.sendall(pv)
        except BaseException as exc:  # pragma: no cover - surfaced to caller thread
            srv_err.append(exc)
        finally:
            listener.close()

    thread = threading.Thread(target=server, daemon=True)
    thread.start()

    client = socket.create_connection((host, port), timeout=10.0)
    try:
        client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        for unique, off, size in requests:
            frame = encode_in_frame(FUSE_OP_READ, unique, 2, encode_read_body(1, off, size))
            client.sendall(frame)
            raw_hdr = _recv_exact(client, FUSE_OUT_HEADER_LEN)
            resp_len, resp_err, resp_unique = decode_out_header(raw_hdr)
            if resp_unique != unique or resp_err != 0:
                raise RuntimeError(f"unexpected FUSE reply unique={resp_unique} err={resp_err}")
            body = _recv_exact(client, resp_len - FUSE_OUT_HEADER_LEN)
            received.append(body)
    finally:
        client.close()
        thread.join(timeout=10.0)

    if srv_err:
        raise srv_err[0]
    return received, srv_counters
