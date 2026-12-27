# Architecture & Performance

`s3tl` has no config file and no tuning knobs. This document explains how the
engine partitions key spaces, paces requests, parses XML, and writes Parquet v2.

## 1. Key-Space Partitioning & Runtime Splitting

Parallelism comes from running independent `ListObjectsV2` (or
`ListObjectVersions`) continuation chains over disjoint key ranges `(start, end]`.
The listing starts immediately at `start = ""` while startup discovery runs
concurrently and hands cuts to running and queued segments as they arrive.

1. **Structural discovery (`src/auto_hints.rs`)**:
   - Bounded BFS of `delimiter=/` probes (up to 3 levels broad, up to 8 levels
     on narrow chains with single-child fast-forward, 64 probes/level, up to 8
     pages at the root).
   - **Exact leaf-prefix scoping**: when the depth-0 root probe is untruncated
     with zero root keys and all top-level prefixes fit in the concurrency
     target (e.g. 1,000 prefixes on WAN), child segments scope directly to
     `prefix = boundary` with `start_after = None` and the parent stops
     exclusively before `cuts[0]`. Each leaf finishes with `IsTruncated=false`
     at **zero boundary overshoot** while preserving 0-byte directory markers.
   - Truncated tails are bisected concurrently with flat leaf directories; wide
     numeric/hex top-level prefix series (`>= 500` CommonPrefixes on Page 1
     matching `RunScale`, e.g. `0000/`..`ffff/`, tolerating up to 4 root marker
     objects such as `_SUCCESS`) stop root pagination at Page 1 and fan out
     across the entire key space in 1–2 RTTs via `RunScale` (including
     fractional tail refinement when the span fits within one page multiple).
2. **Flat key-space partitioning (`src/flat_cut.rs`, `src/auto_hints.rs`)**:
   - **Zero-RTT Integer-Page Synthetic Scale Cuts**: a single sizing RTT probes
     ~1.3× geometric multiples of page-1's key span (up to ~1B keys) for single
     flat runs (multi-directory buckets use the leaner 14-probe grid). When the
     run is proven contiguous and linear, integer-page-aligned synthetic cuts
     over `(0, reached]` are emitted immediately at RTT 2 with zero extra
     probes (eliminating fractional-page overshoot), followed by a bounded
     tail-refinement RTT over `(reached, next)` (scaled to `min(52, span - 1)`
     probes and skipped when no tail budget remains) and whole-page-aligned
     CPU midpoint fill up to the latency-sized target (up to 1,023 segments).
     When sizing encounters a second disjoint key family past the dense run,
     remaining cut budget is automatically partitioned across the post-scope
     tail as well.
   - Non-linear or gapped runs fall back cleanly to wave bisection (512
     in-flight probes, incremental per-wave emission, evenly spread frontier
     sampling, bounded B1/B2 gap recovery, structural-separator-aware
     `midpoint` / `discover_high_key` across `/`, `-`, `_`, `.`, `:`, `=`,
     and single-page tail-volume probing for cross-window short tails).
   - Wide non-scale prefix buckets (`> 8,000` prefixes such as multi-year
     hourly Hive partitions) rebalance head vs tail budgets with cost-aware
     delimiter continuation (up to 2 cheap delimiter pages before bounded
     tail bisection). On truncated `>= 1,000`-directory roots where exact leaf
     scoping is unavailable, bounded open-interval segments use density-aware
     dual-gear `max-keys` (smaller Gear-1 on Page 1, shifting to full
     `max-keys=1000` on Page 2+ with 1,000-key cumulative gating) to cap XML
     read amplification on sparse directories without slowing dense hot
     directories.
3. **Runtime work-stealing & splitting (`src/tasks_s3/split.rs`, `reactor.rs`)**:
   - Triggered immediately on segment completion, discovery completion, and
     event-driven `SplitWake` threshold crossing (plus periodic fallback).
     Uses latency-adaptive split thresholds (2 pages on WAN `>= 50 ms`, 4 pages
     on LAN; 1 page for split children) with atomic `last_runtime_split_page`
     progress watermarking.
   - Segments whose range ends inside a flat run emit zero-RTT local cuts
     synchronously from their latest page sample before spawning probes; in
     healthy endgame tails (`deep_tail`), bounded zero-RTT same-directory
     midpoint halving splits slow tail ranges without blocking on probes.
   - Structural splits race ancestor directory rungs concurrently via
     `FuturesUnordered` for immediate early return (with bounded per-split
     delimiter fanout).
   - Single-page listings and `--delimiter` listings run as a single chain.

## 2. Range-Aligned Diff (`src/tasks_s3/`, `src/data_map/`)

- **Single-Primary Flat Diff Discovery**: both sides run root probes
  concurrently; when both are flat with overlapping key spans, flat
  partitioning runs **once** on the faster non-empty side sized to
  `max(left_target, right_target)`, halving probes, eliminating cross-side
  slivers, and finishing in 2 LAN RTTs on asymmetric LAN-vs-WAN diffs.
- Each key range is listed on both sides simultaneously and merged on its own
  (`merge_range`) using vectorized contiguous `memcmp` fast paths (for both
  `--compare etag` and `--compare size`), inline XML `PAGE_HINT_SORTED`
  validation (O(1) chain order check), and sound ultrametric page/64-row-block
  LCP prefix skipping with zero-prefix sub-block backoff in unaligned merges
  (`#[inline(never)] merge_unaligned_page`), with a 1-row boundary lookahead so
  cross-batch duplicate keys deterministically keep the latest entry.
- Both left-heavy and right-heavy ranges split dynamically at runtime (including
  asymmetric right-side splitting when the right twin strongly outpaces left,
  and right-heavy discovery cut delegation after left finishes); when ahead
  ranges block or `SegmentOrder` signals byte/slot pressure (`is_pressured()`),
  split budget concentrates strictly within reachable `merge_head` ranges
  (giving bilateral head-of-line precedence to either blocked side with bounded
  spawn headroom and page-1 `SplitWake` signaling) to break serialization stalls.
- Only differing rows enter `SegmentOrder` (`DIFF_RANGE_SIDE_CAP = 1`,
  `DIFF_OUTPUT_BUDGET = 512` slots, `DIFF_OUTPUT_BUDGET_BYTES = 128 MiB`,
  deadlock-free bounded head reserve of `32` pages / `32 MiB`, 1,024-row
  batches with write-side coalescing capped at 2 MiB key bytes) with bounded
  parallel Parquet writers (`available_parallelism().clamp(2, 16)`).
- `--compare checksum` issues `HeadObject` checksum checks only on same-size
  ETag mismatches, bounded in auto mode to `AUTO_CEILING / 2` (`512`)
  concurrent pairs (keeping total global concurrent `HEAD` requests across both
  sides `<= 1,024`; explicit `-c` overrides, clamped `1..=4096`) with
  independent hedging and refusal verification.

## 3. Direct S3 Transport, Congestion Window & Hedging

- **Direct HTTP/2 + HTTP/1.1 engine (`src/s3/`)**: built directly on `hyper`,
  `h2`, `rustls`, `aws-lc-rs`, and `socket2` with a native zero-SDK AWS
  credential & region chain (`src/s3/credentials/`, supporting env, `~/.aws`
  profiles, `credential_process`, STS `AssumeRole` / `AssumeRoleWithWebIdentity`,
  ECS/EKS container roles with strict SSRF host validation, EC2 IMDSv2, and AWS
  SSO with OIDC refresh; link-local IMDS/ECS/EKS proxy bypass and IMDS-free
  local region resolution), RFC 8305 Happy Eyeballs (and bad-VIP
  quarantine), multi-VIP RAII single-flight DNS reservoir (10 s refresh, up to
  64 accumulated VIPs with 120 s expiry, single-IP backoff 10 s → 30 s → 60 s,
  and least-loaded VIP selection preserving dual-stack interleaving), seamless
  connection rotation across multi-VIP endpoints (passive jittered H1 rotation
  and make-before-break background H2 rotation; strictly zero churn on single-IP
  endpoints), 64 KiB H1 socket buffers, TCP keep-alive, lock-free `ArcSwap` H2
  pool (up to 32 connections, up to 8 parallel dials) with balanced load
  distribution, typed `h2::Error`/`io::Error` `GOAWAY` & `REFUSED_STREAM`
  recovery, hardware-accelerated `aws-lc-rs` SigV4 and multipart payload
  SHA-256, single-flight STS credential refresh, and full `HTTP_PROXY` /
  `HTTPS_PROXY` / `ALL_PROXY` / `NO_PROXY` support (IPv6-safe).
- **Streaming SWAR XML parser (`src/s3/xml.rs`)**: single-pass 8-byte SWAR leaf
  scanner with inline fast paths for both `ListObjectsV2` (setting
  `PAGE_HINT_SORTED` inline while keys are L1-hot) and `ListObjectVersions`,
  per-second RFC 3339 timestamp cache, zero-alloc metadata skipping in
  summary-only mode, strict root-element validation, and streaming keep-alive
  parsing for `CompleteMultipartUpload`.
- **Adaptive request window (`src/window.rs`)**: one per side. Without `-c`,
  starts at 100 and auto-sizes from full-page `List` latency (`1,200`
  pages/core/s × RTT, up to `1,024`, unaffected by lightweight `max-keys=1`
  probe latencies), waking the reactor immediately on limit growth. Shrinks to
  70% on 429/503/`SlowDown` or timeout (at most once per RTT) and recovers
  concavely via CUBIC/AIMD.
- **Tail-latency hedging (`src/hedge.rs`)**: re-sends outlier requests past
  `max(4×p50, 2×p90, 100ms)` (up to 2 hedges, suppressed during throttling)
  with independent budgets for pages, probes, and `HeadObject` checks.

## 4. Native Parquet v2 & Turbo NDJSON (`src/parquet_v2.rs`, `src/parquet_thrift.rs`, `src/data_map/`)

- **Zero Arrow and zero Parquet crate runtime dependencies**: `s3tl` encodes
  Parquet v2 pages, native Page Indexes (`ColumnIndex` + `OffsetIndex`), and
  Thrift Compact Protocol headers/footers directly from SoA `ObjectPage` /
  `DiffColumnBatch` buffers using `zstd` (level 1, thread-local reusable
  `ZSTD_CCtx` + reusable compression scratch buffer per worker, skipping Zstd
  on tiny `<= 64 B` dictionary chunks) and streams split `prefix + body` chunks
  zero-copy (eliminating multi-MiB `memcpy` and `mmap`/`munmap` churn):
  - `DELTA_BYTE_ARRAY` with runtime-dispatched AVX2/NEON/SWAR `common_prefix_len`
    (zero extra `memcmp` calls per row on sorted buckets), fast native `u32`
    bit-packing (`pack_32_u32`), 16,384-row `DataPageV2` pages with exact
    `ColumnIndex`/`OffsetIndex`, and streaming multi-slice Zstd compression for `key`
  - `DELTA_BINARY_PACKED` with 16,384-row Page Index pages for `size` /
    `last_modified` (O(n/128) fast path for all-zero/constant runs)
  - Direct `RLE_DICTIONARY` with all-column `Statistics` for `storage_class` and `status`
  - **Adaptive `etag_md5`**: uses a 512-slot stack hash table + lazy index
    allocation for `RLE_DICTIONARY` when low-cardinality and switches
    automatically to zero-copy raw uncompressed `PLAIN` streamed via
    `ChunkBody::Many` + `writev` for high-entropy random MD5 hashes (avoiding
    both futile Zstd compression CPU and the ~1.6 MiB/Row-Group concat copy)
  - O(1) all-null chunk short-circuit for sparse optional columns (`etag_parts`,
    `etag_other`, `version_id`)
  - Verified `RowGroup.sorting_columns` (`key ASC`) emitted on both `list` and
    `diff` Row Groups whenever keys are verified non-decreasing during
    `DELTA_BYTE_ARRAY` encoding (and honestly omitted for unsorted Row Groups
    such as S3 Express directory buckets), enabling zero-sort merge and
    page-level predicate pushdown in DuckDB, Polars, Spark, and DataFusion
- **Runtime SIMD & static `musl` CPU parity (`src/utils.rs`)**: hot byte-slice
  primitives (`common_prefix_len`, `bytes_cmp_fast`, `json_needs_escape`, and
  `encode_md5_hex_32`) dispatch at runtime to AVX2/SSSE3 on `x86_64` and NEON
  on `aarch64` with u64 SWAR fallback, eliminating static `musl` libc scalar
  `memcmp` bottlenecks while keeping full portability across all CPUs.
- **Multi-core scaling**: Parquet encodes row groups concurrently across
  `available_parallelism().clamp(2, 16)` bounded in-flight workers
  (`MAX_ROW_GROUPS_IN_FLIGHT = 16`, exact `approx_heap_bytes()` 256 MiB
  in-flight input cap, 8 MiB thread-local compression scratch retention cap,
  32 MiB pending key-byte flush cap, 48 MiB allocated-capacity flush cap) with
  `IOV_MAX`-chunked single-hop vectored file writes and cooperative `Drop`
  cancellation; NDJSON (`-o -` and file output) parallelizes formatting across
  cores with 4 MiB upfront-reserved buffer pooling, bounded 4,000-row chunk
  coalescing, and a dedicated direct `BlockingWriteSink` writer thread.
- **Memory & Heavy-Hitter Tracking**: uses `mimalloc` globally alongside
  bounded `ObjectPage` recycle pools (`cap = 64`, all column capacities guarded),
  a 64 MiB shared diff side-channel byte budget with an unconditional merge-head
  green lane, a 256-slot L1-resident open-addressed hash table + 1-slot MRU
  cache + indexed binary min-heap for `PrefixStats` (`src/core/prefix_stats.rs`,
  zero per-row heap allocation), immutable ledger part rotation every 2M rows
  (`S3TL_WAL_PART_ROWS`), and S3 output part rotation every 10M rows
  (`S3TL_S3_PART_ROWS`).
