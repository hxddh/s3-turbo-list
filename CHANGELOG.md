# Changelog

All notable changes to `s3tl` are documented in this file.
Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [3.1.0] - 2026-12-07

Zero-dependency Parquet Thrift writer, unified `S3Transport` HTTP adapter for `aws-config`, major peak-RSS and WAN/Parquet performance gains, and comprehensive correctness hardening across Parquet v2, WAL crash recovery, runtime splitting, H2 pooling, and CLI/signal handling.

### Architecture & Performance
- **Zero Runtime `parquet` & `aws-smithy-http-client` Dependencies (`src/parquet_thrift.rs`, `src/parquet_v2.rs`, `src/s3/client.rs`, `Cargo.toml`)**:
  - Replaced `parquet::format` runtime types with a dedicated zero-dependency Thrift Compact Protocol writer & footer row-count reader (`src/parquet_thrift.rs`), dropping `parquet` to `[dev-dependencies]` only.
  - Bridged `aws-config` through our own `S3TransportHttpClient` adapter (`default-features = false`), eliminating `aws-smithy-http-client`, `hyper-rustls`, and `tower` from the runtime binary and trimming `tokio`, `chrono`, and `clap` feature sets (release binary `14.08 MiB → 13.27 MiB`, `-5.7%`).
  - Zero-copy streaming `ParallelRowGroups` (`MAX_ROW_GROUPS_IN_FLIGHT = 6`), zero-copy uncompressed Parquet pages, exact-sized buffers, and reusable thread-local Zstd scratch boosted Parquet encoding throughput by `+31%` (`4.21M/s → 5.50M/s` on 1M rows) while cutting peak RSS across all workloads (`-37%` on WAN 5M list, `-42%` on WAN 2M diff, `-47%` on WAN wide-1k).
- **Integer-Page Synthetic Cuts & Bounded H1/NDJSON Memory (`src/flat_cut.rs`, `src/auto_hints.rs`, `src/s3/pool.rs`, `src/data_map.rs`)**:
  - Tightened `SIZE_DENSE_POINTS` to ~1.3× geometric spacing and aligned synthetic flat cuts (including CPU midpoint fill) to whole page multiples, eliminating fractional-page overshoot (`-9.2%` wall and `-195` requests on WAN 5M flat list; `-10.8%` on asymmetric diff; `-7.1%` on WAN 2M diff).
  - Bounded H1 socket buffers (`max_buf_size(64 KiB)`), per-host single-flight DNS lookups, inline `H2Conn` `in_flight` + `draining` tracking with multi-exclusion retry, bounded NDJSON in-flight semaphore + lazy buffer allocation, and `DIFF_OUTPUT_BUDGET = 512` / parallel diff Parquet writers (`clamp(2, 6)`).

### Fixed
- **Parquet v2 Correctness (`src/parquet_v2.rs`, `src/core.rs`)**:
  - Fixed `RleU8Encoder::flush_literals_exact` so mid-stream literal runs are not zero-padded before an RLE repeat run.
  - Fixed `PAGE_HINT_NON_STANDARD_SC` so all built-in non-`STANDARD` AWS storage classes (`GLACIER`, `DEEP_ARCHIVE`, `STANDARD_IA`, etc.) are encoded faithfully instead of hitting the all-`STANDARD` fast path.
  - Fixed `encode_keys_column` `max_key` column statistics to track the true maximum key across non-monotonic rows.
- **WAL, Runtime Splitting & Diff Partitioning (`src/checkpoint.rs`, `src/tasks_s3/`, `src/startup.rs`)**:
  - Fixed `ListWalTracker::link_children` to use the actual cut key (not the directory prefix) when splitting an already-scoped leaf segment, and propagated `end_exclusive` across split parents and children.
  - Gated `exact_leaf_prefixes` on unbounded parents (`old_end.is_none()`, `split_count == 0`) and scoped runtime split probes/high-key tracking to `control.scoped_prefix()`.
  - Fixed single-primary flat diff discovery to verify both sides are untruncated or have overlapping key spans before sharing cuts, deduplicated early-emitted boundaries, omitted redundant `start-after` when sending a `continuation-token`, and respected active concurrency caps in diff spawning.
  - Made WAL mutex recovery poison-safe, guarded WAL overwrite against foreign files, removed 0-byte WAL files on rollback, and prevented unpublishing already-committed local datasets if WAL cleanup fails after commit.
- **S3 Transport, Auth, Output & CLI Hardening (`src/s3/`, `src/s3_output.rs`, `src/redact.rs`, `src/app/`)**:
  - Fixed `wait_quit` lost-wakeup race in `S3Output`, bounded abort cleanup with a deadline, and capped in-memory small-upload buffering at `128 MiB` (promoting excess parts to streaming multipart).
  - Added unconditional cooldown protection on speculative `HeadObject` 400/403 credential refresh to prevent STS storms on ACL-denied objects, trimmed `session_token` and SigV4 header values, and improved `CompleteMultipartUpload` HTTP-200 `<Error>` status classification.
  - Fixed `redact_url` for default-port HTTPS passwords containing `/` and token-only userinfo while preserving `s3://` email keys.
  - Fixed `check --dry-run` to stay strictly offline (`status: planned`), preserved `source` and `check` skeleton on early errors, reported effective `path_style` (including dotted buckets over HTTPS), rejected `diff --resume` against finished `list` datasets, hardened signal handler registration/force-exit boundaries, and fixed `detect_command` / `output_is_stdout` option-value parsing.
  - Fixed `record_page_key_bytes` EWMA feedback loop in `src/s3/xml.rs`, `examples/checkpoint-resume.sh` (`timeout --preserve-status`), and `scripts/check-release-env.sh`.

## [3.0.0] - 2026-12-07

Clean-slate major release with direct native Parquet v2 encoding (zero Arrow runtime dependencies), single-file CRC32-framed crash-recovery WAL, quantum-leap WAN/diff scheduling, and streamlined documentation.

### Architecture & Performance
- **Zero-Arrow Native Parquet v2 Encoder (`src/parquet_v2.rs`, `src/utils.rs`, `Cargo.toml`)**:
  - Removed all `arrow-*` runtime dependencies (kept as `dev-dependencies` for roundtrip verification only), slashing binary size, compile time, and heap overhead.
  - Added direct SoA-to-Parquet-v2 encoding with thread-local reusable `ZSTD_CCtx`, word-wise `DELTA_BYTE_ARRAY`, O(n/128) zero `DELTA_BINARY_PACKED`, direct `RLE_DICTIONARY` for `storage_class`/`status`, O(1) all-null chunk short-circuiting, and adaptive `etag_md5` encoding (`RLE_DICTIONARY` when low-cardinality, uncompressed `PLAIN` when high-entropy random MD5).
- **Multi-Core Turbo NDJSON & Vectorized Diff (`src/data_map.rs`, `src/segment_order.rs`)**:
  - Added multi-core parallel NDJSON serialization with a dedicated blocking stdout writer thread (`BlockingStdout`).
  - Vectorized contiguous `memcmp` diff fast paths, switched `SegmentOrder` to budget-gated unbounded channels with O(1) near-segment cache, and tightened `DIFF_RANGE_SIDE_CAP = 1` / `DIFF_OUTPUT_BUDGET = 256` (8,192-row batches ≈ 2M rows cap) for lower RSS and 8× fewer lock operations.
- **Quantum-Leap WAN & Diff Scheduling (`src/flat_cut.rs`, `src/auto_hints.rs`, `src/startup.rs`, `src/window.rs`, `src/tasks_s3/`)**:
  - **Zero-RTT Synthetic Scale Cuts**: emits synthetic interior cuts over proven contiguous linear flat runs immediately at RTT 2 in zero extra probes, followed by a single 52-probe tail-refinement RTT and CPU midpoint fill up to `AUTO_CEILING` (`1,024`).
  - **Exact Leaf-Prefix Scoping**: depth-0 untruncated prefix roots with zero root keys scope child segments directly to `prefix = boundary` with `start_after = None` and exclusive parent end, eliminating boundary overshoot (halving HTTP requests on wide prefix buckets) while preserving 0-byte directory markers across pause/resume.
  - **Single-Primary Flat Diff Discovery**: runs flat partitioning once on the faster non-empty side sized to `max(left_target, right_target)`, halving diff startup probes and accelerating asymmetric LAN-vs-WAN diffs.
  - **RTT-1 Window Opening & Adaptive Splitting**: quiet probes count toward `open_auto` (`3,000` pages/core/s), single-slot AIMD growth wakes all waiting pages, independent probe hedge budget, latency-adaptive split threshold (2 pages on WAN `>= 50 ms`), synchronous inline local cuts, and `FuturesUnordered` early-return ancestor rung probing.
- **Single-File CRC32 Crash-Recovery WAL (`src/checkpoint.rs`)**:
  - Replaced dual `_checkpoint.json` + `_manifest.jsonl` files with a single CRC32-framed binary WAL (`DIR/_checkpoint.wal`, magic `S3TLWAL3`, schema `s3tl.wal/3`) with raw-byte torn-UTF-8/corrupt-tail recovery and O(1) persistent-handle appends.
- **Direct S3 Transport & Streaming XML (`src/s3/`)**:
  - Parallelized H1/H2 pool initialization, added parallel H2 dial with backoff, GOAWAY fallthrough, single end-to-end request deadline, Happy Eyeballs bad-VIP quarantine, `Connection: close` / HTTP/1.0 keepalive hygiene, strict multi-root XML rejection, fused SWAR inline XML leaf fast path, summary-only zero-alloc metadata skipping, and adaptive key buffer EMA.

### Fixed
- Unified `ErrorKind` (deleted legacy `ERROR_*` constants) and mapped HTTP 503 to `SlowDown` / `net.throttled`.
- Added additive `versions` and `compare` fields to `_result.json` so `--resume` on completed datasets validates options accurately without false replays; reset `output.rows = 0` on rollback/discard.
- Delegated discovery cuts to the right twin in `apply_cuts_now_into` when a diff range's left side finishes early (right-heavy diffs), tracked right-side runtime probe budget independently, and used `max(left, right)` unthrottled concurrency for asymmetric diffs.
- Fixed `versions_probe_page` to honor `start_after` and early-emit Page-1 boundaries on multi-page roots.
- Fixed hex/alnum `!lettered` midpoint calculation in `flat_cut::midpoint()` and overflow-safe `mul_div_u128` in `cut_flat_run`.
- Fixed `scripts/check-release-env.sh` stale check and removed obsolete historical `docs/validation-results/` notes.

## [2.2.0] - 2026-12-06
- Direct column-by-column Parquet encoding, lock-free `ArcSwap` H2 pool and `EXTRA_STORAGE_CLASSES`, single-RTT dense flat sizing, deep-chain fast-forward, and `-o s3://` late-interrupt rollback hardening.

## [2.1.1] - 2026-12-06
- HTTP/1.1 `Content-Length: 0`, HTTP/2 `TokioTimer`, IPv6 HTTPS proxy TLS, multipart `POST` `ExpiredToken` refresh, streaming keep-alive `CompleteMultipartUpload` XML parser, and strict CLI endpoint/region validation.

## [2.1.0] - 2026-12-06
- Mid-run incremental WAL commits, zero-`unsafe` Parquet encoding, prefixed UUID hex splitting, RFC 8305 Happy Eyeballs, and `s3tl check` capability probes.

## [2.0.0] - 2026-12-06
- Direct HTTP/2 + HTTP/1.1 S3 transport (`hyper` + `rustls`), streaming XML parser, SoA `ObjectPage`, and structured `etag_md5`/`etag_parts`/`etag_other` Parquet schema (`s3tl.list/2`, `s3tl.diff/2`).
