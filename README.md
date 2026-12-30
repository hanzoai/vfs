<p align="center"><img src=".github/hero.svg" alt="vfs" width="880"></p>

# Hanzo VFS

[![Open in Hanzo](https://hanzo.app/badges/open-in-hanzo.svg)](https://hanzo.app/dev/open?repo=github.com/hanzoai/vfs&ref=main&action=open) [![Edit with Hanzo](https://hanzo.app/badges/edit-with-hanzo.svg)](https://hanzo.app/dev/open?repo=github.com/hanzoai/vfs&ref=main&action=edit) [![Deploy with Hanzo](https://hanzo.app/badges/deploy-with-hanzo.svg)](https://hanzo.app/dev/open?repo=github.com/hanzoai/vfs&ref=main&action=deploy)

**[Website](https://hanzo.ai/vfs)** · **[Documentation](https://docs.hanzo.ai/docs/vfs)** · **[Hanzo Platform](https://platform.hanzo.ai)**

A filesystem on an object store, sealed with a post-quantum key. A **Volume** is a
prefix of a bucket (or a directory): the engine behind a Hanzo Disk.

[![Status](https://img.shields.io/badge/status-beta-blue)]()
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)]()

- **Content-defined chunks** of 64 KiB to 4 MiB (FastCDC), blake3-identified, each sealed on its own and packed into ~16 MiB objects. A small edit rewrites the chunks it touches; equal chunks are stored once.
- **Sharded metadata**: inodes, directory entries and chunk references are records in one Merkle tree of immutable shards. A commit writes the shards that changed and nothing else, and it scales to a million inodes. Files up to 16 KiB live inside the metadata.
- **One commit**: a single conditional PUT of a small `head` object. A crash at any point leaves the last committed tree, whole.
- **Fenced**: `Attach` claims the Volume at a monotone Round; a commit from an older Round is refused, and a takeover carries forward the last landed commit.
- **Sealed**: every object goes through a `Cipher`. The default is `luxfi/age` with a hybrid X25519 + ML-KEM-768 key. The engine never reads a key from a file or the environment, and seals each object to its Volume and place, so one copied in from elsewhere does not open.
- **Sparse**: a hole stores nothing. Truncating a file to a petabyte and writing a few bytes into it costs a few objects.

## Pure-PQ ZAP & `.zt` Fabric

Hanzo VFS connects directly to Hanzo S3 and microVM guests over zero-copy binary ZAP and dark `.zt` service identities:

- **Pure-PQ ZAP object backend (`zap+pq://` / `zap://`)**: `pkg/backend/zap` speaks native `HanzoS3Object` binary ZAP RPC directly to Hanzo S3 (`s3.zt:18901`) with zero HTTP framing overhead, defaulting to Pure-PQ mTLS 1.3 (`MLKEM1024` + `ML-DSA-65`) verified against the native Hanzo Root CA (`/etc/hanzo/pki/ca.crt`).
- **Local VM & FUSE sockets (`zap+unix://`, `vfs+unix:`, `zap+vsock://`)**: `vfs serve` serves the FUSE wire protocol directly over a host Unix domain socket (`--mount vfs+unix:/run/vol.sock:/mnt/v:rw`) for `hanzo-vm` virtio-fs guests with zero kernel FUSE mount, while control and microVM guest planes ride `zap+unix://` and `zap+vsock://`.
- **`.zt` internal service identity (`vfs.zt`, `s3.zt`)**: Volumes resolve and authenticate object backends over dark `.zt` service names inside the Hanzo ZT mesh, pairing transport-layer mTLS with monotone round fencing and post-quantum ciphertext sealing at rest.

## Quick start

```bash
make build
./bin/vfs keygen > /tmp/vol.key                       # the Volume key (keep it in a secret store)
B=file:///tmp/vol                                      # or zap://bucket/prefix?endpoint=s3.zt:18901
./bin/vfs init  --backend $B   < /tmp/vol.key
echo hello > /tmp/in.txt
./bin/vfs put   --backend $B --round 1 /tmp/in.txt /docs/hello.txt < /tmp/vol.key
./bin/vfs get   --backend $B /docs/hello.txt           < /tmp/vol.key
./bin/vfs ls    --backend $B /docs                     < /tmp/vol.key

make build-fuse && ./bin/vfs mount --backend $B --round 2 /mnt/vol < /tmp/vol.key
./bin/vfs serve --backend $B --round 3 /run/vol.sock < /tmp/vol.key    # FUSE on a socket, for hanzo-vm --mount vfs+unix:/run/vol.sock:/mnt/v:rw
```

The key is read from standard input, one identity per line (the first seals new
objects, the others are retired keys that still open old ones). It is never an
argument, a file path or an environment variable. `--round` is the Round to claim
the Volume at; it must exceed the last one used.

## Library

```go
c := vfs.Hybrid(key)                                        // a key you hold
_ = vfs.Create(ctx, vfs.Config{Backend: be, Cipher: c})
v, _ := vfs.Attach(ctx, vfs.Config{Backend: be, Cipher: c, Round: 7})
f, _ := v.Create(ctx, vfs.RootInode, "a.txt", 0o644)
h, _ := v.Open(ctx, f.ID)
h.WriteAt(ctx, []byte("hello"), 0)
v.Flush(ctx)                                                // durable: head advanced in the store
```

`Flush` returns only after the Head naming everything written has advanced in the
store. `Fsync` is `Flush`.

Backing a Volume up, and restoring it, is one command: `vfs copy --backend $WORKSPACE --to $BACKUP < /tmp/vol.key` makes a whole Volume at `$BACKUP` from the committed Head (a writer at `$WORKSPACE` goes on writing), and `vfs copy --backend $BACKUP --to $NEW < /tmp/vol.key` restores it. Every object is verified before it is copied and again at the destination before the Head is written, last; only ciphertext moves and no key is written; an interrupted copy leaves no Volume and is finished by running it again; a place that holds a Volume is refused.

Moving a Volume to another bucket or directory is a copy of its objects and `vfs.Reseal` of its Head: `vfs reseal --backend $NEW --round N [--from $OLD] < /tmp/vol.key`. It can be repeated at a higher round, and `--from` can be left out.

See [`docs/SPECIFICATION.md`](./docs/SPECIFICATION.md) for the on-disk layout and protocols as a third party could implement them, [`LLM.md`](./LLM.md) for the commit and fence protocols, and what
is not built yet, and [`docs/PRODUCTION-READINESS.md`](./docs/PRODUCTION-READINESS.md)
for the measurements.

Companion to [hanzoai/replicate](https://github.com/hanzoai/replicate) (SQLite WAL
to S3). Implements HIP-0107 through `replica/`.

## Testing

`vfs` test doubles (`internal/storetest`) use POSIX process/resource syscalls (`Setsid`, `Getrusage`), so run tests on Linux (or WSL2 on Windows) or macOS:

```bash
go test -race -short -count=1 ./pkg/... ./internal/blake3 ./internal/bufpool ./internal/storetest
go test -v -race -count=1 -run TestParaSync .
```

## Documentation & Platform

- **Product**: [hanzo.ai/vfs](https://hanzo.ai/vfs)
- **Docs**: [docs.hanzo.ai/docs/vfs](https://docs.hanzo.ai/docs/vfs)
- **Console**: [platform.hanzo.ai](https://platform.hanzo.ai)

## License

Apache 2.0. See [LICENSE](LICENSE).

---

Hanzo AI, Inc. · San Francisco, CA · https://hanzo.ai
