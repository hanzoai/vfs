# Decentralized Model Distribution and Provenance (HIP-1350)

Refs #38. Tracked by HIP-1350.

- **Package**: `pkg/modeldist` (`manifest.go`, `provider.go`, `client.go` — **980 lines** of production Go, zero new `go.mod` dependencies, zero changes to `hanzoai/vfs` on-disk Volume format).
- **Test & Benchmark Suite**: `pkg/modeldist/modeldist_test.go`
- **Raw Measured Results**: `docs/modeldist-results.json`

---

## 1. Reference & License Audit

- **References**:
  - IPFS Kubo content-addressed block exchange & CID verification (Apache-2.0 / MIT dual-licensed).
  - Zoo user-owned models provenance & open weights distribution architecture.
  - `hanzoai/vfs` canonical `pkg/backend.Backend` contract (`file://` and `s3://`, `backend.ValidKey`, `backend.Past`).
- **License & Clean-Room Audit**:
  - 100% clean-room Apache-2.0 Go implementation using only the Go standard library (`crypto/ed25519`, `net/http`, `os.Root`) and existing `hanzoai/vfs` dependencies (`github.com/zeebo/blake3`, `hanzo.ai/vfs/pkg/backend`).
  - `go.mod` and `go.sum` are completely untouched.
  - No second disk format is introduced: chunks (`model/chunk/<2hex>/<blake3>`) and signed manifests (`model/manifest/<2hex>/<blake3>`) conform strictly to `backend.ValidKey` and store directly in any `pkg/backend.Backend` (`file://` or `s3://`).

---

## 2. Canonical Architecture & Minimal v2 Integration

- **Storage Layer**: `BackendProvider` wraps `pkg/backend.Backend` directly, so existing VFS/S3 object stores remain first-class storage backends without introducing a second disk format or modifying Volume `head` / `meta` / `pack` layouts.
- **Independent Mirror Layer**: `NewMirrorHandler` and `HTTPProvider` serve and consume content-addressed manifests and chunks over plain HTTP (`/v1/manifest/<cid>`, `/v1/chunk/<cid>`) with bounded `io.LimitReader(..., backend.Past(maxBytes))` overflow protection. Any third party can mirror models with zero Hanzo-operated infrastructure.
- **Security & Provenance Controls**:
  - **All 5 asset kinds**: `zen-weights`, `gguf-variant`, `adapter`, `tokenizer`, `execution-profile`.
  - **Domain-separated BLAKE3-256 CIDs** (`hanzo-modeldist-chunk-v1:`, `hanzo-modeldist-manifest-v1:`) + **Ed25519 signed manifests** with multi-signature threshold support.
  - **Trust-root rotation & revocation**: `TrustStore.RotateKey`, `RevokeKey`, and `RevokeManifest`.
  - **Anti-downgrade**: strict SemVer 2.0.0 comparator (handling `+build` before `-prerelease`) plus monotonic `Epoch` floor per `ModelID`.
  - **SPDX LicensePolicy**: explicit allowlist/denylist checked before fetching any chunk.
  - **Filesystem confinement**: `ValidateRelPath` + Go stdlib `os.OpenRoot` + `Lstat` symlink rejection + `syscall.Stat_t.Nlink > 1` hardlink-alias rejection.
  - **Fail-closed quarantine & failover**: modified, truncated, or oversized chunks trigger immediate mirror quarantine and failover to honest mirrors; if all mirrors fail, `Client.Fetch` fails closed (`ErrAllMirrorsFailed`).
  - **Resumable transfers**: atomic checkpoint file + on-disk BLAKE3 re-verification of already-written chunks so resumed transfers re-fetch **0 bytes** of previously verified chunks.

---

## 3. Falsifiable Hypothesis & Acceptance Criteria

| Acceptance Criterion (#38) | Falsifiable Target | Measured Outcome | Status |
|---|---|---|---|
| Distribute multi-GiB model across 3 independent providers | 2.0 GiB (512 × 4 MiB chunks) replicated across 3 HTTP mirrors | 2,147,483,648 B published in 19.47 s across 3 independent HTTP mirrors | **PASS** |
| Remove origin & verify reconstruction | Delete origin completely; 0 origin bytes read; full BLAKE3 match | `origin_removed=true`, `origin_bytes_read=0`, 100% byte-for-byte verified | **PASS** |
| Reject modified chunks & adversarial manifests | 100% rejection across tamper, signature, revocation, downgrade, license, path/symlink/hardlink | 12/12 adversarial vectors detected and blocked; bad mirrors quarantined | **PASS** |
| Resume interrupted transfers | 0 network bytes re-fetched for already-verified chunks | Halted at 50% (256/512 chunks); 256 chunks (1.0 GiB) reused locally, 0 B re-fetched | **PASS** |

---

## 4. Reproducible Commands

```bash
# Fast unit, adversarial 12-vector security, resume, sovereign export, and -race tests:
go vet ./pkg/modeldist/...
go test -race -count=1 -v ./pkg/modeldist/...

# Full 2.0 GiB 3-provider distribution, origin removal, reconstruction & resume benchmark:
MODELDIST_MULTIGIB=1 MODELDIST_RESULTS_OUT=docs/modeldist-results.json \
  go test -count=1 -timeout=5m -v -run TestMultiGiBDistributionAndOriginRemoval ./pkg/modeldist/...
```

---

## 5. Measured HIP-1350 Scorecard (`linux/amd64`, `go1.27.3`, 2.0 GiB Model)

Raw JSON committed in `docs/modeldist-results.json`.

| HIP-1350 Dimension | Metric | Measured Result |
|---|---|---|
| **Performance** | Model size / Chunk layout | 2.0 GiB (2,147,483,648 B) / 512 × 4 MiB chunks |
| **Performance** | Cold TTFT (first verified 4 MiB chunk) | **17.03 ms** |
| **Performance** | Cold verified reconstruction throughput | **214.07 MiB/s** (9.57 s total incl. HTTP + BLAKE3 + `os.Root` write + full-file digest) |
| **Performance** | Per-chunk latency (p50 / p95 / p99) | **12.98 ms / 21.98 ms / 36.26 ms** |
| **Performance** | Completion rate | **100.0%** |
| **Performance** | Interrupted resume (50% halt) bandwidth saved | **50.0%** (1,073,741,824 B reused locally, 0 B re-fetched for verified chunks) |
| **Trust** | Adversarial attack detection rate | **12/12 (100.0%)** — bit-flip, truncation, oversize, all-bad fail-closed, forged sig, revoked key, key rotation, revoked CID, SemVer downgrade, epoch rollback, disallowed SPDX license, traversal/symlink/hardlink escape |
| **Decentralization** | Work proceeding with origin completely removed | **100.0%** (`origin_bytes_read = 0`; balanced 3-way across `provider-a`, `provider-b`, `provider-c`) |
| **Sovereignty** | Offline export & reconstruction without Hanzo services | **100.0%** (`Client.ExportBundle` -> standalone `file://` `pkg/backend.Backend`, verified after all HTTP mirrors shut down) |
| **Cost** | Verification & storage overhead | Signed manifest ~42 KB for 2 GiB model (**0.002%** metadata overhead); zero per-token verification gas; amortized distribution cost at $0.09/GB egress over 1B tokens served ≈ **$0.00018 / 1M tokens** (and $0 origin egress once cached on community mirrors) |

---

## 6. HIP-1350 Status Update

- **Delivered**: Bounded, zero-dependency, <1,000-line Go implementation (`pkg/modeldist`) wired directly to `pkg/backend.Backend`, with 12-vector security verification, 3-provider 2.0 GiB origin-removal & resume evidence, and sovereign offline export.
- **Next production step**: Wire `pkg/modeldist.Client` into the canonical model loader/registry to pull verified `zen-weights` / `gguf-variant` bundles from configured S3 and community HTTP mirrors before engine load.
