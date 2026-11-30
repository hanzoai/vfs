# VFS: Durability Semantics & Benchmarks

This page describes the durability guarantees of VFS, how crash recovery is verified, and how to run the performance benchmarks.

## Durability Semantics

VFS is a filesystem on an object store with a post-quantum seal. The key durability property:

> **A call returns only after the committed state is durable in the store.**

### What is durable when a call returns

| Call | Durable when it returns |
|------|-------------------------|
| `File.WriteAt`, `Truncate`, `Create`, `Mkdir`, `Remove` | Nothing. Held in memory and lost if the process dies. Past `Config.Dirty` bytes the data is chunked and uploaded, still unreferenced, still not durable. |
| `File.Close` | Nothing. It releases the handle; it is not a flush. |
| `Volume.Flush` | **Everything written before the call, committed.** It returns only after the Head advanced in the store. |
| Fsync on the mount (`FSYNC`) | The same as `Flush`: a full commit. There is no cheaper durable point. |
| Close on the mount (`FLUSH`, every `close(2)`) | The same as `Flush`: a full commit. An interrupted close waits for the commit and returns its result. |
| Release on the mount | Nothing. |
| End of a mount | One `Flush`, then the mount returns. |
| `Volume.Close` | Nothing. It releases the backend and does not flush: the detach sequence is `Flush`, then `Close`. |
| `Attach` (takeover) | Every commit the previous owner saw acknowledged is in the new owner's tree, and no commit by an older Round lands afterwards. |

### Node vs Remote Durability

- **Node (local file backend on tmpfs/ext4)**: The file backend uses atomic rename (`temp + rename`) but is NOT durable against power loss. The durability measurements in `PRODUCTION-READINESS.md` use a tmpfs backend, so the reported numbers are the engine's costs (chunking, hashing, sealing, shard and Head writes), not a disk's fsync.
- **Remote (S3 / Hanzo S3 server)**: Durability depends on the S3 provider's guarantees. The VFS engine provides exactly-once conditional writes (CAS on the Head object) so a crash at any point leaves the last committed tree whole.

### Crash Recovery Guarantees

| Concern | Status | Evidence |
|---------|--------|----------|
| Crash at any point leaves the last committed tree, whole | ✅ pass | Kill matrix: `TestSigkill` (6 points), `TestFailureAtEveryWrite`, `TestKillOverRealServer` |
| A deposed writer cannot commit; takeover loses no acknowledged commit | ✅ pass | Fence tests on every backend |
| Exactly one of N writers on one Head version wins | ✅ pass | Conformance suite on every backend |
| Conditional writes are never silently unconditional | ✅ pass | `TestRealServerMultipartIsConditional`, `TestLargeConditional` |
| Backend outage surfaces, loses nothing | ✅ pass | `TestFailureAtEveryWrite`: error from store = error from `Flush`, changes stay in memory |

## Crash-Recovery Harness

The crash-recovery harness (`tools/crashrecovery`) validates the durability guarantee by:
1. Writing files with sequence numbers
2. Calling `Flush` (fsync-equivalent) for each write
3. Injecting a crash (SIGKILL or optional VM-reset hook script)
4. Reopening the volume and verifying **0 acknowledged writes are lost**

### Running the Harness

```bash
# Quick CI run (20 trials)
go run ./tools/crashrecovery -trials 20 -csv crash.csv

# Full validation (1,000 trials)
go run ./tools/crashrecovery -trials 1000 -csv crash.csv

# With VM reset hook (for real VM crash testing)
go run ./tools/crashrecovery -trials 1000 -vm-reset ./scripts/vm-reset.sh
```

### Options

| Flag | Description | Default |
|------|-------------|---------|
| `-trials` | Number of crash trials (1-10000) | 20 |
| `-vm-reset` | Path to VM reset hook script | (none - simulates crash in-process) |
| `-csv` | Write CSV results to file | (none) |
| `-json` | Write JSON results to file | (none) |
| `-backend` | Backend URL (file:// or s3://) | `file:///tmp/vfs-crashrecovery` |
| `-seed` | Random seed for reproducibility | Current time |
| `-verbose` | Verbose output | false |

### Example Output

```
=== Crash Recovery Harness Summary ===
Trials:              20
Writes attempted:    100
Writes acknowledged: 100
Writes not acked:    0
Duration:            4.2s

PASS: All acknowledged writes survived
```

### VM Reset Hook

The `-vm-reset` flag accepts a script that performs a real VM reset (e.g., `virsh reset <domain>`, QEMU monitor `system_reset`, or cloud provider API). The default `scripts/vm-reset.sh` is a no-op for single-process testing.

```bash
#!/bin/bash
# Example VM reset hook for QEMU
echo "system_reset" | socat - UNIX-CONNECT:/tmp/qemu-monitor.sock
```

## Performance Benchmark Suite

The benchmark tool (`tools/vfsbench`) measures throughput and p50/p99 latency for:
- **Sequential read/write** (1 MiB blocks)
- **Random read/write** (4 KiB blocks)

Against three backends on the same host:
1. **VFS** (file backend or S3)
2. **ext4** (local filesystem)
3. **overlayfs** (if mount capabilities available)

### Running the Benchmarks

```bash
# Quick run (10s each)
go run ./tools/vfsbench -duration 10s -size 1G -csv vfsbench.csv -json vfsbench.json

# Full run (30s each, 1 GiB)
go run ./tools/vfsbench -duration 30s -size 1G -csv vfsbench.csv

# With S3 backend
go run ./tools/vfsbench -backend s3://bucket/prefix?endpoint=host:port -duration 30s

# Skip ext4
go run ./tools/vfsbench -ext4=false -duration 30s
```

### Options

| Flag | Description | Default |
|------|-------------|---------|
| `-duration` | Benchmark duration per test | 30s |
| `-size` | Total data size in bytes | 1G |
| `-backend` | VFS backend URL | `file:///tmp/vfsbench` |
| `-csv` | Write CSV results | (none) |
| `-json` | Write JSON results | (none) |
| `-seed` | Random seed | Current time |
| `-verbose` | Verbose output | false |
| `-ext4` | Run ext4 benchmark | true |
| `-overlayfs` | Run overlayfs benchmark | false |

### Example Output

```
=== VFS Benchmark Suite ===
Duration: 30s, Size: 1073741824 bytes
VFS Backend: file:///tmp/vfsbench
Host: linux/amd64 (8 CPUs)

--- Running VFS benchmark ---
  vfs seq_write: 143.21 MB/s, p50=7.23ms p99=23.45ms max=46.12ms (4500 ops, 4500 MB)
  vfs seq_read:  2850.12 MB/s, p50=0.35ms p99=1.21ms max=5.67ms (89000 ops, 89000 MB)
  vfs rand_write: 87.45 MB/s, p50=0.89ms p99=3.45ms max=12.34ms (22000 ops, 88 MB)
  vfs rand_read:  1200.33 MB/s, p50=0.41ms p99=2.12ms max=8.90ms (30000 ops, 120 MB)

--- Running ext4 benchmark ---
  ext4 seq_write: 3200.00 MB/s, p50=0.21ms p99=0.89ms max=3.45ms (100000 ops, 100000 MB)
  ext4 seq_read:  4100.00 MB/s, p50=0.18ms p99=0.67ms max=2.34ms (128000 ops, 128000 MB)

=== Summary ===
Backend      Operation    MB/s    p50(ms)    p99(ms)    max(ms)      Ops
--------------------------------------------------------------------------------
vfs          seq_write   143.21     7.23      23.45      46.12       4500
vfs          seq_read   2850.12     0.35       1.21       5.67      89000
vfs          rand_write   87.45     0.89       3.45      12.34      22000
vfs          rand_read  1200.33     0.41       2.12       8.90      30000
ext4         seq_write  3200.00     0.21       0.89       3.45     100000
ext4         seq_read   4100.00     0.18       0.67       2.34     128000
```

### Output Formats

**CSV** (`-csv`): Machine-readable results for CI artifact upload
```csv
backend,operation,duration_ms,total_bytes,throughput_mb_s,ops_count,p50_latency_ms,p99_latency_ms,max_latency_ms,error
vfs,seq_write,30000,4718592000,143.21,4500,7.23,23.45,46.12,
vfs,seq_read,30000,93925440000,2850.12,89000,0.35,1.21,5.67,
...
```

**JSON** (`-json`): Full structured results including per-operation details.

## Running in CI

Both harnesses are designed to run in CI with small trial counts for fast feedback:

```yaml
# .github/workflows/vfs-bench.yml
jobs:
  crash-recovery:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - run: go run ./tools/crashrecovery -trials 20 -csv crash.csv
      - uses: actions/upload-artifact@v4
        with:
          name: crash-recovery
          path: crash.csv

  vfs-bench:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - run: go run ./tools/vfsbench -duration 10s -csv vfsbench.csv -json vfsbench.json
      - uses: actions/upload-artifact@v4
        with:
          name: vfs-bench
          path: |
            vfsbench.csv
            vfsbench.json
```

## Related Documentation

- [`SPECIFICATION.md`](./SPECIFICATION.md) — On-disk layout and protocols
- [`PRODUCTION-READINESS.md`](./PRODUCTION-READINESS.md) — Detailed measurements and test evidence
- [`HIP-1342-hare-tenant-scheduling.md`](./HIP-1342-hare-tenant-scheduling.md) — Hare scheduling
- [`docs.hanzo.ai/docs/vfs`](https://docs.hanzo.ai/docs/vfs) — Published docs (when available)
