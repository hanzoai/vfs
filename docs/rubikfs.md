# Similarity-Clustered Immutable Images (RubikFS Study)

Refs #61. Tracked by HIP-1344. This is a clean-room, stdlib-only Python
simulation study and read-path audit at `hanzoai/vfs` `main`
(`f68731f5db4f3ae2bb2dccea5624f05e80ba2f03`). All harness code and unit tests
live in `tools/rubikfs_study/`, raw measured rows live in `docs/rubikfs.csv`,
and zero existing Go files, `go.mod`, or `go.sum` are modified.

> **Honest boundary:** All numbers below are deterministic simulation outputs
> collected on a single Windows host with Python 3.11 (`zlib` level 6 and a
> deterministic authenticated stream-cipher stand-in). No live `hanzoai/s3`
> bucket, `hanzoai/visor` microVM boot, or Go `storetest` S3 server latency is
> measured here, and no production format or wire-protocol change is proposed.
> Figures from the RubikFS paper belong strictly to the authors' environment and
> are not treated as Hanzo expectations.

## 1. Paper & license audit (Contract 1/6)

* **Primary paper:** Hao Huang, Yifeng Zhang, Yanqi Pan, Wen Xia, Xiangyu Zou,
  Darong Yang, Jubin Zhong, and Hua Liao, *"RubikFS: Towards Condensed and
  Efficient Read-Only File System via Sort-Enhanced Compression"*, 24th USENIX
  Conference on File and Storage Technologies (FAST '26),
  https://www.usenix.org/conference/fast26/presentation/huang.
* **Design summary:** Read-only compressed image filesystems split data into
  fixed blocks and compress blocks independently, suffering from a "data
  mixture" problem that lowers compression ratio and increases unnecessary reads.
  RubikFS sorts and clusters similar chunks via a similarity graph and subgraph
  partitioning (Similarity Sorter) while grouping chunks by access hotness
  (Hotness Grouper) to limit read amplification. Reported authors' figures
  (up to 42.60% better compression ratio and 70.70% fewer unnecessary reads on
  their read-only compressed filesystem workloads) are not reproduced here.
* **License & patent notes:** This PR contains only an independent, clean-room
  Apache-2.0 Python 3.11 stdlib simulation written from first principles
  (`tools/rubikfs_study/`). Zero third-party libraries or upstream RubikFS code
  are copied or vendored. This audit is engineering metadata only, not legal or
  patent advice.

## 2. How `hanzoai/vfs` `main` actually packs and fetches chunks (Contract 2/6)

Inspecting `hanzoai/vfs` at `f68731f5db4f3ae2bb2dccea5624f05e80ba2f03` yields
four constraints that govern any RubikFS-style optimization:

1. **No compression exists today (`LLM.md:364`):** Every chunk is sealed
   independently via `Cipher` (`cipher.go:89-109`) with a 32-byte per-chunk
   sealing context (`chunkAAD(v.id, id)`) before appending to an open pack
   (`pack.go:45-57`). Ciphertext is incompressible.
2. **Exact byte-range reads on the wire (`pack.go:193-221`):** `fetchChunk`
   calls `v.be.GetRange(ctx, packKey(w.pack), int64(w.off), int64(w.n))`
   (`pack.go:205`) — it fetches only the single requested sealed chunk frame,
   **not** the whole pack.
3. **Configurable pack granularity and 3-stream routing (`pack.go:20, 79-119`):**
   Default `packTarget` is `16 MiB`; `Config.PackTargetBytes` caps below
   `16 MiB`, and `packer.addClassified` already routes frames across three open
   pack streams (`streams [3]pack`) when `Config.PackClassifier != nil`.
4. **Hard tenant isolation (`LLM.md:35`, `chunk.go:37-42`, `cipher.go:89-120`):**
   Each Volume draws its own FastCDC gear table from `Head.Seed`, never shares
   chunks across Volumes, and rejects any frame whose `chunkAAD(v.id, id)` does
   not match.

### Matched baselines modeled

`tools/rubikfs_study/workload.py` generates a deterministic two-tenant base
image (`seed = 20261229`, 192 chunks, 8 layers/tenant, 6 content families:
`python_pkg`, `js_bundle`, `json_manifest`, `docs_header`, `elf_table`,
`high_entropy`, chunk sizes 64 KiB–256 KiB aligned to 4 KiB). It inserts
byte-for-byte cross-tenant duplicate chunks (`19` in `layered`, `22` in
`scattered`) to verify tenant barriers directly.

`tools/rubikfs_study/planner.py` compares five strategies strictly within each
tenant partition across four pack targets (`256 KiB`, `1 MiB`, `4 MiB`,
`16 MiB`) and two arrival histories (`layered` build order vs `scattered`
order mimicking rebuilt layers or parallel `Config.Workers` completion in
`LLM.md:110-111`):

| Strategy | Description |
| --- | --- |
| `arrival` | FIFO baseline matching `packer.add` |
| `size_sorted` | Ascending chunk size baseline |
| `similarity_lsh` | MinHash LSH greedy neighbor chaining over sampled 16-byte shingles |
| `hotness_grouped` | Access-tier ordering (`hot_tier` 0 → 1 → 2) preserving arrival order within tier |
| `hybrid_rubik` | Hotness tier partition first, then MinHash LSH similarity ordering within each tier |

## 3. Falsifiable hypotheses & expected failure modes (Contract 3/6)

1. **H1 (`GetRange` invariance):** Under `pack.go:205` exact `GetRange(off, n)`,
   chunk reordering produces **0 bytes difference** on the wire across all five
   strategies.
2. **H2 (Coalesced GETs & whole-pack amplification):** Grouping hot chunks
   together (`hotness_grouped`, `hybrid_rubik`) reduces contiguous coalesced
   range GETs (`gap = 0`) and reduces whole-pack amplification; pure
   `similarity_lsh` without hotness grouping worsens both.
3. **H3 (Compression boundary):** Post-seal `zlib` yields ratio `< 1.0`
   (expansion); per-chunk pre-seal `zlib` is strictly order-invariant;
   solid-pack pre-seal `zlib` improves under `similarity_lsh` / `hybrid_rubik`
   but introduces full-pack decompression/fetch amplification.
4. **H4 (Tenant isolation):** Partitioning strictly by `tenant_id` before any
   MinHash graph or compression window yields `0` cross-tenant packs even when
   20%+ of blobs are identical across tenants.
5. **Expected failure modes:** Small `zlib` sliding window (32 KiB) limits
   cross-chunk similarity gain across 64–256 KiB chunks; pack target size
   dominates whole-pack amplification far more than ordering at `16 MiB`.

## 4. Measured results (Contract 4/6 & 6/6)

Full 40-row dataset: [`docs/rubikfs.csv`](rubikfs.csv) (seed `20261229`).
`boot_plaintext_bytes`: `8,183,808 B` (`layered`), `8,110,080 B` (`scattered`).
`exact_range_get_count`: `48` on every row. `cross_tenant_packs`: **`0`** on
every row.

### A. Wire-path invariance vs coalesced range GETs vs whole-pack assumption

| Arrival | Pack target | Strategy | Exact `GetRange` bytes | Coalesced GETs (`gap=0`) | Whole-pack GETs | Whole-pack amp |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| `layered` | 256 KiB | `arrival` | 8,186,544 | 42 | 42 | 1.0669× |
| `layered` | 256 KiB | `similarity_lsh` | 8,186,544 | 45 | 45 | 1.1280× |
| `layered` | 256 KiB | `hotness_grouped` | 8,186,544 | 40 | 40 | 1.0349× |
| `layered` | 1 MiB | `arrival` | 8,186,544 | 18 | 15 | 1.6858× |
| `layered` | 1 MiB | `similarity_lsh` | 8,186,544 | 38 | 26 | **3.0862×** |
| `layered` | 1 MiB | `hotness_grouped` | 8,186,544 | **9** | **9** | **1.0609×** |
| `layered` | 1 MiB | `hybrid_rubik` | 8,186,544 | 13 | 10 | 1.1580× |
| `layered` | 16 MiB | `arrival` | 8,186,544 | 13 | 2 | 3.8782× |
| `layered` | 16 MiB | `similarity_lsh` | 8,186,544 | 34 | 2 | 3.8782× |
| `layered` | 16 MiB | `hotness_grouped` | 8,186,544 | **2** | 2 | 3.8782× |
| `layered` | 16 MiB | `hybrid_rubik` | 8,186,544 | 6 | 2 | 3.8782× |
| `scattered` | 1 MiB | `arrival` | 8,112,816 | 35 | 24 | 2.8257× |
| `scattered` | 1 MiB | `similarity_lsh` | 8,112,816 | 39 | 29 | **3.3466×** |
| `scattered` | 1 MiB | `hotness_grouped` | 8,112,816 | **9** | **9** | **1.0640×** |
| `scattered` | 1 MiB | `hybrid_rubik` | 8,112,816 | 11 | 10 | 1.1777× |
| `scattered` | 16 MiB | `arrival` | 8,112,816 | 33 | 2 | 3.9352× |
| `scattered` | 16 MiB | `similarity_lsh` | 8,112,816 | 35 | 2 | 3.9352× |
| `scattered` | 16 MiB | `hotness_grouped` | 8,112,816 | **2** | 2 | 3.9352× |
| `scattered` | 16 MiB | `hybrid_rubik` | 8,112,816 | 7 | 2 | 3.9352× |

Key finding answering the Dec 25 question on #61: **on current `main`
(`pack.go:205`), pack reordering changes `0` wire bytes under exact
`GetRange(off, n)`.** Reordering only saves wire bytes under a whole-pack fetch
model (which explains why prior PR #104 reported `+50.6%` overhead under
similarity sorting) or saves **request count** when a reader coalesces adjacent
ranges (`18 → 9` at `1 MiB` layered, `35 → 9` at `1 MiB` scattered, and
`33 → 2` at `16 MiB` scattered under `hotness_grouped`).

### B. Compression regimes (declared negative & counterfactual)

| Arrival | Pack target | Strategy | Post-seal stored (B) | Post-seal `zlib` (B) | Per-chunk pre-seal ratio | Solid-pack pre-seal ratio | Solid-pack boot read (B) | Solid-pack amp |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `layered` | 1 MiB | `arrival` | 31,738,560 | 31,749,779 | 4.1137× | 4.0804× | 3,514,542 | 0.4295× |
| `layered` | 1 MiB | `similarity_lsh` | 31,738,560 | 31,749,779 | 4.1137× | **4.1539×** | 4,468,605 | 0.5460× |
| `layered` | 1 MiB | `hotness_grouped` | 31,738,560 | 31,749,779 | 4.1137× | 4.0786× | **1,837,871** | **0.2246×** |
| `layered` | 1 MiB | `hybrid_rubik` | 31,738,560 | 31,749,779 | 4.1137× | 4.1371× | 2,021,119 | 0.2470× |
| `layered` | 16 MiB | `similarity_lsh` | 31,738,560 | 31,749,779 | 4.1137× | **4.1611×** | 7,624,823 | 0.9317× |
| `scattered` | 16 MiB | `arrival` | 31,914,688 | 31,925,938 | 4.0298× | 3.9939× | 7,988,092 | 0.9850× |
| `scattered` | 16 MiB | `similarity_lsh` | 31,914,688 | 31,925,938 | 4.0298× | **4.0690×** | 7,840,690 | 0.9668× |

Declared negative results:

1. **Post-seal ciphertext does not compress** (`+11,219 B` expansion in
   `layered`, `+11,250 B` expansion in `scattered`). Any compression in
   `hanzoai/vfs` must run **before** `Cipher.Seal`, honoring Rule 1 (`LLM.md:368`).
2. **Per-chunk pre-seal `zlib` beats `arrival` solid-pack `zlib`** (`4.1137×` vs
   `4.0804×` at `1 MiB` layered; `4.0298×` vs `3.9939×` at `16 MiB` scattered)
   because heterogeneous adjacent chunks pollute `zlib`'s 32 KiB window, while
   per-chunk compression keeps exact `GetRange` compatibility.
3. **`similarity_lsh` alone raises solid-pack ratio only `+1.8%` to `+2.2%`**
   over `arrival` (`4.0804× → 4.1539×` at `1 MiB` layered; `3.9939× → 4.0690×`
   at `16 MiB` scattered) while costing `~5×` more planning time (~2.5 s vs
   ~0.5 s) and worsening whole-pack read amplification (`1.6858× → 3.0862×`).
4. **Pack target and hotness grouping beat similarity sorting on boot latency
   metrics:** `hybrid_rubik` keeps most of `similarity_lsh`'s compression edge
   (`4.1371×` vs `4.1539×` at `1 MiB` layered) while slashing coalesced GETs
   (`38 → 13`), whole-pack amp (`3.0862× → 1.1580×`), and solid-pack boot read
   bytes (`4.47 MiB → 2.02 MiB`).

## 5. Evidence, tenant safety & HIP-1344 recommendation (Contract 5/6 & 6/6)

Unit tests in `tools/rubikfs_study/test_rubikfs.py` verify:

* Permutation completeness and identical determinism across repeated runs for
  all five strategies.
* Zero cross-tenant packs across 19–22 identical cross-tenant duplicate chunks.
* Cross-tenant `chunkAAD` mismatch rejection and single-bit tamper rejection in
  the deterministic sealing stand-in.
* Exact `GetRange` wire-byte and count invariance across all five strategies.
* Coalesced range-GET and whole-pack byte reduction by `hotness_grouped` on
  `scattered` arrival.
* Post-seal ciphertext incompressibility, order-invariance of per-chunk
  pre-seal `zlib`, and non-regression of solid-pack `zlib` under
  `similarity_lsh`.

**HIP-1344 status recommendation:** Keep `hanzoai/vfs`'s exact `GetRange`
layout and `pack.go` wire format unchanged. Do **not** land similarity sorting
alone on `main`. If future HIP-1344 work adds compression above `Cipher.Seal`,
benchmark **per-chunk pre-seal compression** (e.g., zstd/lz4 in Go) and
**hotness-grouped pack routing** via the existing `Config.PackClassifier`
(`pack.go:96-119`) + coalesced `GetRange` prefetching first — they deliver the
largest request-count and read-amplification gains with zero tenant-isolation
risk.

### Limitations not measured here

* `zlib` level 6 uses a 32 KiB window; larger-window codecs (`zstd --long`,
  `lzma`) may show larger gains for `similarity_lsh` across 64–512 KiB chunks.
* Real container image corpora (Docker/OCI tar layers) and live `hanzoai/s3`
  TTFB/throughput under concurrent `visor` sandbox boots are not tested here.
* Go `pack.go` integration, `go test -race`, and `storetest` S3 replay were not
  run in this environment (Python 3.11 Windows host without a Go toolchain).

## 6. Reproducing

```sh
python -m unittest tools.rubikfs_study.test_rubikfs -v
python -m tools.rubikfs_study.bench --csv docs/rubikfs.csv
```
