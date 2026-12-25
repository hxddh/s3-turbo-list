# Changelog

All notable changes to `s3tl` are documented in this file.
Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [5.0.2] - 2026-12-25

Deep reliability and cross-directory `diff` performance release — fixes ambiguous S3 `_checkpoint` self-`412` part deletion (P0) and RFC 9110 weak ETag CAS handling, eliminates multi-directory small-file `diff` `75x` XML overshoot and disjoint-keyspace cross-side empty scans, enforces strict unsigned `u64` `<Size>` parsing and fast-fail classification for deterministic corrupt XML (`endpoint.malformed_response`), supports lossless `> 243` custom `StorageClass` values in Parquet, preserves `--path-style` in `resume_command`, and slashes pure-CJK/non-ASCII flat-bucket startup probes — with zero new CLI flags and zero new dependencies.

### Fixed (P0 / P1 / P2 / P3)
- **Ambiguous S3 `_checkpoint` Self-`412` Recovery & Weak ETag Guard (`src/s3_output.rs`, `src/data_map/`, `src/app/run.rs`, `src/s3_output_tests.rs`, `tests/s3_mock_integration.rs`)**:
  - Distinguished confirmed `PutCheckpointError::NotPersisted` (safe to roll back uncommitted part) from `PutCheckpointError::Indeterminate` (forbidding blind deletion of potentially referenced parts). When an ambiguous `PUT _checkpoint` failure (`500`/timeout/reset) is followed by a self-`412` on retry, `S3Output::put_checkpoint` now fetches `_checkpoint` via `GET`, verifies byte-exact match, refreshes `checkpoint_cas` to the current ETag, and succeeds without deleting the committed Parquet part.
  - Filtered RFC 9110 weak ETags (`W/` / `w/`) and empty ETags in `checkpoint_cas_from_etag` to `CheckpointCas::Unconditional` instead of sending non-matching strong `If-Match` preconditions.
- **Strict Unsigned `u64` `<Size>` Parsing & Deterministic Corrupt XML Fast-Fail (`src/s3/xml.rs`, `src/s3/client.rs`, `src/error.rs`, `src/app/result.rs`, `src/tasks_s3/transport_error.rs`, `docs/agent-usage.md`)**:
  - Upgraded XML `<Size>` parsing in both `ListObjectsV2` and `ListObjectVersions` to strict unsigned `u64` (`0..=u64::MAX`, supporting values above `i64::MAX` while rejecting negative, signed `+`, empty, non-digit, or overflowing values).
  - Added non-retryable `ErrorKind::MalformedResponse` (`endpoint.malformed_response`, exit code `3`, `retryable: false`) so deterministic corrupt XML payloads (illegal XML 1.0 char refs like `&#0;`/`&#xd800;`, invalid `<Size>`, invalid `<LastModified>`, unknown entities, invalid UTF-8) fail fast with zero backoff retries while genuine truncated/EOF responses remain retryable `XmlParse`.
- **Lossless `> 243` Custom `StorageClass` Encoding (`src/core/page.rs`, `src/s3/xml.rs`, `src/parquet_v2.rs`)**: Added a lazy `SparseStringArena` (`storage_class_other`, zero overhead when absent) on `ObjectPage` preserving exact custom storage-class strings beyond the `243`-code byte table across XML parsing, page splitting/compaction/appending, NDJSON output, and Parquet encoding (falling back cleanly from `RLE_DICTIONARY` to `PLAIN` `BYTE_ARRAY` with exact min/max/null statistics when a Row Group exceeds 256 distinct classes).
- **`resume_command` `--path-style` Preservation (`src/app/job.rs`, `src/app/job_tests.rs`)**: Preserved explicit `--path-style` (and non-auto-inferred path-style custom endpoints) in `Job::resume_command_string()`, verified with full `clap` round-trip parsing for both `list` and `diff`.
- **Tiny-Bucket Probe Overhead Warning Threshold (`src/app/result.rs`)**: Added `MIN_PROBE_WARNING_THRESHOLD = 10` (`probes > 10 && probes > requests`) to suppress false-positive probe-overhead warnings on tiny 1–2 page buckets.

### Performance
- **Multi-Directory Small-File `diff` Exact Prefix Scoping & Disjoint Keyspace Short-Circuiting (`src/startup.rs`, `src/auto_hints.rs`, `src/tasks_s3/split.rs`, `reactor.rs`, `chain.rs`)**:
  - Extended exact depth-0 leaf-prefix scoping (`scoped_prefix`) to `diff` mode using the complete deduplicated prefix union across both sides (scaling explicit `-c` `exact_leaf_limit` to `2 * structural_target`, synchronizing `end_exclusive` on both `left` and `twin`, preserving `scoped_prefix` on right-side runtime splits, and recording strict `prev_dir_resume_cursor` bounds in `DiffProgress` so `--resume` preserves 0-byte directory markers). Reduces 200-dir × 10-file `diff` XML objects from `~264k–303k` to `~6k` (`>44x` reduction, `~3x–18x` faster at 50 ms RTT).
  - Added `DiffSideBounds` / `SideBoundState` tracking S3-proven `empty`, `first_key`, `eof_after`, and coalesced empty interior gaps `(after, next_key)` per side from startup discovery, probes, and listing pagination — short-circuiting disjoint or empty cross-side `diff` ranges with `0` HTTP requests.
- **Unicode / CJK Flat-Bucket Partitioning (`src/flat_cut.rs`)**: Added surrogate-free dense Unicode scalar interpolation (`char_to_dense` / `dense_to_char`), widened non-ASCII geometric high-key climbing (`4^1..4^8`), and added single-scalar Unicode `RunScale` support, cutting 50,000-key pure-CJK flat-bucket startup probes to `<= 50` with zero probe-overhead warnings.

## [5.0.1] - 2026-12-24

Production hardening release — fixes `DataPageV2` all-null `DELTA_BINARY_PACKED` page encoding and definition-level buffer reset, closes all lock-free `-o s3://` concurrent `--resume` / `Ambiguous` / failed-checkpoint transaction hazards, enforces strict POSIX shell escaping for `resume_command` and exact format-specific `output.schema`, eliminates probe over-counting and multi-prefix/flat-bucket probe amplification, fixes the `hive_52560_6yr_hourly` skew jitter race, and closes the static `musl` vs `gnu` CPU gap with AVX2/NEON hot-path parity — with zero new CLI flags and zero new dependencies.

### Fixed (P0 / P1 / P2)
- **`DataPageV2` Mixed All-Null `DELTA_BINARY_PACKED` & Def-Level Reset (`src/parquet_v2.rs`, `src/parquet_v2_tests.rs`)**: Fixed `DeltaI64Encoder` and `PagedDeltaI64Writer::flush_page` to always emit a valid 5-byte `DELTA_BINARY_PACKED` header on 0-value all-null 16,384-row pages (fixing PyArrow/Polars `InitHeader EOF`), write exact non-null value counts on partially-null pages, and clear `self.def` after constant-def-level fast paths so stale definition levels never leak into subsequent mixed pages; verified across 35k–52k-row `list`, `list --versions`, and `diff` datasets with Arrow `PageIndexPolicy::Required`.
- **Lock-Free `-o s3://` Concurrent `--resume`, `Ambiguous` Ownership & Orphan Cleanup (`src/s3/client.rs`, `src/s3_output.rs`, `src/checkpoint.rs`, `src/data_map/`, `src/app/run.rs`)**:
  - Isolated newly written parts of each `--resume` attempt under a fresh per-attempt `run_tag` while keeping historically committed part names intact in `_checkpoint`, ensuring concurrent `--resume` losers roll back only their own `part-<attempt_tag>-*` objects without ever overwriting or deleting historical or winning parts.
  - Upgraded S3 `_checkpoint` writes to optimistic CAS (`If-None-Match: *` on creation, `If-Match: <etag>` on updates, graceful `501` fallback, immediate abort on `412`/`409`).
  - Replaced `PutResultError::Ambiguous` blind `HEAD` checks with `GET _manifest.json` `run_tag` ownership verification and removed all `DELETE _manifest.json` paths on ambiguous writes.
  - Added immediate compensating `DeleteObject` + `WalCommitter::unrecord_s3_chunk` cleanup whenever `put_checkpoint` fails after `commit_single_part`, preventing orphan parts from deadlocking empty S3 prefixes.
- **Strict POSIX `resume_command` Escaping (`src/app/job.rs`)**: Replaced ad-hoc space-quoting in `Job::resume_command_string()` with deterministic POSIX `sh` single-quote escaping (`shell_escape_posix`), preventing `$VAR`, `$(...)`, backtick, and quote injection on prefixes/paths containing metacharacters.
- **Exact Format-Dispatched `output.schema` (`src/app/job.rs`, `src/app/result.rs`)**: Emitted `output.schema = null` for `format == "none"`, exact NDJSON field descriptors (`key`, `size`, `last_modified` as `rfc3339_utc`, `etag`, `storage_class`, plus version fields) for `format == "ndjson"` (`-o -`), and Parquet column schemas for `format == "parquet"` (`-o DIR` / `-o s3://`).
- **Docs & Contract Alignment (`CHANGELOG.md`, `docs/agent-usage.md`, `src/app/cli.rs`, `src/app/mod.rs`)**: Corrected top-level `resume_state` / `resume_command` JSON paths (`jq -r '.resume_command // empty'`) and updated remaining internal `s3tl.result/1` / `_result.json` comments.

### Performance & Determinism
- **1:1 `stats.probes` Accounting & Probe Amplification Fix (`src/window.rs`, `src/flat_cut.rs`, `src/auto_hints.rs`, `src/startup.rs`)**: Credited `stats.probes` in `Window::release` only for actually executed probes (zero inflation from cancelled permits), replaced 14/34-point eager grids with 5-point `SIZE_POINTS` and a bracketed 2-tier `size_run_pages_dense` (with parallel `(4096, 6144)` tail prefetch preserving 2-RTT startup on 5M-key buckets and `<= 6` probes on 3-page flat buckets), tightened `depth0_early_stop = 16.min(target_boundaries)`, and deduplicated mirrored `diff` discovery runs/tails so 80k 16-prefix `list` and `diff` stay `<= 0.35x` probes/requests.
- **Deterministic Truncated-Root Partitioning (`src/auto_hints.rs`)**: Guarded `head_progress` `small_tree_cap` with `!root_page_truncated && tails.is_empty()`, eliminating the `hive_52560_6yr_hourly` skew jitter race (`20/20` consecutive passes under 1-thread and 2-thread execution).
- **Static `musl` SIMD Parity (`src/utils.rs`, `src/data_map/diff.rs`, `src/s3/xml.rs`)**: Added runtime-dispatched AVX2/NEON/SWAR `bytes_eq_fast` (128B unrolled) and typed slice equality for aligned diff page comparisons (replacing `musl`'s byte-by-byte `libc::memcmp`) and AVX2/NEON `scan_xml_leaf_ascii` for XML leaf scanning; verified `zstd-sys` already ships `DYNAMIC_BMI2=1` in static `musl` builds.

## [5.0.0] - 2026-12-24

Generational zero-baggage architecture upgrade — zero new CLI parameters, zero new runtime crates, `< 10 MB` static `musl` binaries. Introduces an immutable CRC32-framed chunk ledger (`_checkpoint`, `s3tl.ledger/5`) with Run-Tag isolated part files (`part-<run_tag>-NNNNN.parquet`), atomic `_manifest.json` publishing (`s3tl.result/2`), and 100% idempotent `--resume` across both local `-o DIR` and `-o s3://`, eliminates all module dependency cycles (Tarjan SCC gate), slashes WAN probe amplification by up to `21x`, adds native Parquet v2 Page Indexes (`ColumnIndex` + `OffsetIndex`, `s3tl.*/3`), accelerates static `musl` with runtime-dispatched AVX2/SSSE3/NEON SIMD, and ships a 500+-seed Deterministic Simulation Testing (DST) suite.

### Breaking Format & Contract Changes (CLI Flags 100% Unchanged)
- **Result Contract `s3tl.result/2` & `_manifest.json` (`src/app/result.rs`, `src/app/run.rs`, `src/app/job.rs`)**: Upgraded the machine-readable JSON contract to `s3tl.result/2` and renamed the dataset publish marker from `_result.json` to `_manifest.json`. Added top-level `resume_state` (`fresh` | `resumed` | `already_completed`), top-level `resume_command`, `output.glob`, `output.schema` (including on `--dry-run`), per-file `output.files[].min_key` / `max_key`, structured `error.{stage, retry_after_ms, recovery_action}`, and `probes > requests` warnings on successful runs.
- **Immutable Chunk Ledger `_checkpoint` & Run-Tag Isolated Parts (`src/checkpoint.rs`, `src/s3_output.rs`, `src/app/run.rs`, `src/data_map/`)**: Replaced legacy WAL v1–v4 and dual shadow counters with CRC32-framed `S3TLLDG5` (`s3tl.ledger/5`) `CommittedChunk` records and pure-fold (`fold_chunks`) projection. Parts are named `part-<run_tag>-NNNNN.parquet` (staging `._part-<run_tag>-NNNNN.parquet.tmp`), isolating concurrent writers so 412 conflict losers roll back only their own `part-<run_tag>-*` objects.
- **Parquet Schema `s3tl.*/3` (`src/parquet_v2.rs`, `src/parquet_thrift.rs`, `src/config.rs`)**: Upgraded Parquet metadata schema markers to `s3tl.list/3`, `s3tl.list-versions/3`, and `s3tl.diff/3` with `created_by = "s3tl version 5.0.0"`, native `ColumnIndex` + `OffsetIndex` (16,384-row pages on `key`, `size`, `last_modified`), and all-column `Statistics`.

### Added & Improved
- **Local & S3 100% Idempotent `--resume` + Fail-Closed S3 Preflight (`src/app/run.rs`, `src/s3_output.rs`, `src/s3/client.rs`, `src/checkpoint.rs`)**: Unlocked crash-safe `--resume` for `-o s3://` datasets alongside local `-o DIR`. Passing `--resume` now succeeds idempotently on empty targets (`fresh`), in-progress checkpoints (`resumed`), and already-completed matching manifests (`already_completed`, zero source scans), while failing fast on parameter mismatch (`usage.checkpoint_mismatch`). S3 preflight is strictly Fail-Closed (falling back to `HEAD _manifest.json` + `HEAD _checkpoint` on List `403`, never silently bypassing unreadable prefixes).
- **WAN Probe Amplification Breakthrough (`src/auto_hints.rs`, `src/flat_cut.rs`, `src/tasks_s3/split.rs`, `reactor.rs`)**: Stopped Depth-0 BFS cleanly at `>= 16` untruncated folders, suppressed redundant 1-boundary early emits while checking live `head_progress` prior to emission, tuned `SIZE_DENSE_POINTS`, and replaced the binary runtime probe toggle with an in-flight-aware `network_probe_budget` — slashing 80k 16-prefix WAN probes from `1.99x` (`193`) to `0.32x` (`26`) and 3k multi-level date-tree requests from `150` to `7` (`21.4x` fewer requests, `-55%` wall time).
- **Runtime AVX2/SSSE3/NEON SIMD & Zero-`memcmp` Parquet Key Encoding (`src/utils.rs`, `src/parquet_v2.rs`, `src/data_map/ndjson.rs`, `src/data_map/diff.rs`, `src/s3/xml.rs`)**: Added runtime-dispatched AVX2/SSSE3 (`x86_64`) and NEON (`aarch64`) primitives for `common_prefix_len`, `bytes_cmp_fast`, `json_needs_escape`, and `encode_md5_hex_32`, and eliminated 5 redundant `memcmp` calls per row in `encode_keys_column`, closing the static `musl` vs `gnu` CPU gap while accelerating both targets.
- **Strictly Acyclic Architecture, Pool Hardening, Redaction & DST (`src/core/`, `src/tasks_s3/context.rs`, `src/redact.rs`, `tests/`)**: Eliminated all 4 circular module SCCs (enforced by a Tarjan SCC unit test), hardened `ObjectPage::recycle()` across all column capacities, expanded `redact.rs` across all 6 AWS access-key prefixes (`AKIA`/`ASIA`/`AIDA`/`AROA`/`ABIA`/`ACCA`) and JSON secret/token fields, and added a 500+-seed Deterministic Simulation Testing (DST) suite verifying chunked XML, transient errors, `SIGKILL` + `--resume` (local & S3), 0-byte directory markers, and non-ASCII boundaries against a `BTreeMap` oracle.
- **TTY Progress & 1 Hz `--trace` Heartbeat (`src/app/run.rs`, `src/trace.rs`, `src/window.rs`)**: Added a single-line `\r` TTY stderr progress display (strictly 0 bytes on non-TTY pipes/CI) and 1 Hz `progress` JSONL heartbeat events in `--trace`.
- **CI & Release Gate Hardening (`.github/workflows/ci.yml`, `release-tag.yml`, `release-assets.yml`)**: Hardened `release-tag.yml` to verify that every individual job in the latest completed push `CI` run succeeded, pinned `dtolnay/rust-toolchain` SHAs consistently, and added `--features bench-internals` clippy and test checks to `release-assets.yml`.

## [4.2.1] - 2026-12-22

Zero-regression hardening release — eliminates sparse-page Parquet RSS amplification, adds adaptive density gating and 0-byte directory-marker deduplication to S3 Express directory-tree listing, recovers `ndjson` throughput, fixes Express resume stats/taint accounting, and hardens multi-cloud endpoint, S3 output concurrency, and credential/error-redaction compatibility with zero new CLI parameters and zero new runtime dependencies.

### Performance & Memory Governance
- **Sparse-Page Parquet Compaction & Bounded `ObjectPage` Pool (`src/core/page.rs`, `src/parquet_output.rs`, `src/s3/xml.rs`, `src/data_map/mod.rs`)**: Added non-blocking bounded `ObjectPage` recycle pools (`cap = 64`, `key_data <= 256 KiB`) for XML list parsers, same-segment monotonic sparse-page coalescing, `ObjectPage::compact_copy()` for cross-segment sparse pages (preserving sorted `RowGroup.sorting_columns` while returning 133 KiB XML buffers immediately to the pool), and a 48 MiB allocated-capacity flush guard (`MAX_PENDING_ALLOC_BYTES`), reducing 50,000 single-object-page Parquet peak RSS from GiB-scale to `< 80 MiB` with zero regression on full-page workloads.
- **S3 Express Adaptive Density Gating (`src/tasks_s3/reactor.rs`, `chain.rs`, `src/checkpoint.rs`, `src/data_map/mod.rs`)**: Added a 1-RTT pre-emission density gate on fresh S3 Express `DirectoryTree` runs that concurrently samples up to 6 spread subdirectories (+ 1 speculative flat page 1 on wide roots): sparse single-file directory forests (e.g. `5,000 dirs x 1 obj`) discard un-emitted probe pages (zero duplicates, zero loss) and switch seamlessly to flat continuation-token streaming (`<= 25` requests), while dense multi-directory trees reuse all fetched probe pages with zero wasted requests and zero extra RTTs.
- **Recovered `ndjson` Throughput (`src/data_map/ndjson.rs`)**: Added a same-second millisecond hit check (`ms.wrapping_sub(sec_ms) < 1000`) and restored the unsigned `u64` division/modulo fast path for non-negative timestamps (`#[cold]` signed Euclidean fallback only for pre-1970 timestamps), recovering the `v4.2.0` `ndjson` throughput regression.
- **Small Multi-Level Date Tree Discovery Pruning (`src/core/state.rs`, `src/auto_hints.rs`, `src/startup.rs`, `src/app/run.rs`)**: Fed live Segment-0 `(pages, cursor)` progress back to concurrent startup discovery to prune already-swept subtrees and stop BFS early on small multi-level date trees, alongside branching-factor-aware probe caps at `depth >= 2` and a tighter Depth-0 pure-dir early stop.

### Correctness & Crash Recovery
- **S3 Express Directory-Marker Dedup & Prefix Monotonicity (`src/tasks_s3/chain.rs`, `reactor.rs`)**: Enforced unique parent/child ownership of 0-byte directory placeholder keys (`sub/`), strict prefix-extension checks (`cp.starts_with(req_prefix) && cp.len() > req_prefix.len()`), and a bounded job-wide `express_seen_dirs` set to prevent duplicate emissions and non-child traversal cycles.
- **Express Tainted Open-Part Rollback & Cumulative `--resume` `top_prefixes` (`src/data_map/mod.rs`, `src/checkpoint.rs`, `src/app/run.rs`, `src/core/state.rs`, `src/data_map/prefix_stats.rs`)**: Separated committed vs open-part stats/prefix sketches so discarded tainted Express open parts never inflate `stats.objects` or `top_prefixes`, fixed `WalCommitter::take_final_express_remaining` on resumed runs with zero newly committed parts, and persisted backward-compatible `prefix_stats` sketches in WAL commits so `--resume` reports cumulative `top_prefixes`.
- **S3 Output Concurrency Guard & Honest Rollback Reporting (`src/s3/client.rs`, `src/s3_output.rs`, `src/app/run.rs`)**: Re-checked prefix emptiness before committing `-o s3://` parts, uploaded `_result.json` with conditional `If-None-Match: *` (with automatic HTTP 501 fallback) without overwriting or deleting a winning writer's `_result.json` on 412 conflict, and surfaced any rollback `DeleteObject` failures honestly in `error.message` and `result.warnings`.
- **Sparse Diff Part Compaction & Fresh-Dir `.tmp` Self-Heal (`src/data_map/diff.rs`, `src/app/job.rs`, `src/app/run.rs`)**: Kept zero-file WAL progress commits every 100k equal keys on sparse diffs while avoiding unnecessary Parquet part fragmentation for tiny open diff buffers, and safely self-healed orphan `.*.tmp` / unlocked `._s3tl.lock` files on fresh `-o DIR` starts under the exclusive directory lock without affecting `--dry-run` or committed datasets.

### Multi-Cloud & Ecosystem Compatibility
- **Parquet Footer Version (`src/parquet_thrift.rs`)**: Populated Parquet `FileMetaData.created_by` with `s3tl version <CARGO_PKG_VERSION>` instead of a bare tool name.
- **Vendor-Aware `HeadBucket` Path-Style Guard (`src/s3/client.rs`, `src/app/job.rs`, `src/app/run.rs`)**: Recognized Cloudflare R2 (`cf-ray` / `cloudflare`), Backblaze B2 (`x-bz-*`), MinIO (`x-minio-*`), Ceph RGW (`x-rgw-*`), and other S3 vendor headers on `HeadBucket` responses so genuine vendor 404s never trigger path-style fallback, and restricted non-S3 Ingress fallback to confirmed S3 path-style `2xx`/`403`/`301`/`307` responses.
- **Go Zero-Time `LastModified` Normalization (`src/core/props.rs`, `src/s3/xml.rs`)**: Normalized Go/MinIO/R2/Garage sentinel `0001-01-01T00:00:00Z` timestamps to `LAST_MODIFIED_NULL` (`NULL` in Parquet/NDJSON) while preserving genuine pre-1970 and `1970-01-01` timestamps.
- **Credentials, Sovereign EU & Error-Body Redaction (`src/s3/credentials/`, `src/s3/endpoint.rs`, `src/redact.rs`, `src/s3/client.rs`, `src/trace.rs`)**: Drained `credential_process` `stderr` to EOF after retaining a 4 KiB redacted diagnostic excerpt (eliminating `EPIPE` on chatty providers while keeping `stderr` piped), added explicit `mfa_serial` and `login_session` diagnostics, routed AWS European Sovereign Cloud (`eusc-*`) regions to `.amazonaws.eu` across S3/Express/STS/SSO, honored `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS` / `ignore_configured_endpoint_urls` (while preserving explicit CLI `--endpoint-url`), redacted credentials/tokens in reflected error bodies and `--trace` before 512 B truncation, and refreshed patch versions in `Cargo.lock`.

## [4.2.0] - 2026-12-22

Five-pillar architecture, portability, performance, and multi-cloud compatibility release — zero new CLI parameters, zero new runtime crates, static `musl` Linux binaries with zero `GLIBC` dependency (`< 10 MB`), concurrent S3 Express directory-tree listing with crash-safe `--resume`, faster WAN cold-start ramp, acyclic module layout, and deadlock-free global diff side-channel byte backpressure.

### Engineering & Portability
- **Static `musl` Linux Release Binaries (`.github/workflows/release-assets.yml`, `scripts/verify-release-assets.sh`)**: Switched official Linux `x86_64` and `aarch64` release artifacts to statically linked `musl` targets (retaining `mimalloc` as the global allocator), eliminating `GLIBC_2.38`/`2.39` incompatibility on Amazon Linux 2023, RHEL/Rocky 9, Ubuntu 22.04, and Debian 12; added hard ELF static-linking (`0` `NEEDED` dynamic libs) and `< 10,000,000 B` size gates.
- **CI & Release Workflow Hardening (`.github/workflows/ci.yml`, `release-tag.yml`, `release-assets.yml`)**: Added minimal top-level `permissions: contents: read` and pinned `dtolnay/rust-toolchain` commit SHA in `ci.yml`, enforced target-commit `CI` success verification on `release-tag.yml` `workflow_dispatch`, added a `concurrency:` group to `release-assets.yml`, and removed the duplicate `linux-aarch64.sha256` upload.

### S3 Express One Zone (`--<azid>--x-s3`)
- **Concurrent Directory-Tree Listing & Crash-Safe `--resume` (`src/tasks_s3/chain.rs`, `reactor.rs`, `src/checkpoint.rs`, `src/data_map/mod.rs`, `src/app/run.rs`)**: Replaced fixed single-segment listing with concurrent `prefix + delimiter="/"` directory-tree traversal (`Partitioning::DirectoryTree`) that fans out across disjoint subdirectories without `start-after` or ordering assumptions, achieving `>= 12x` faster listing on multi-directory WAN buckets while retiring directories atomically in `_checkpoint.wal` for exact zero-duplicate, zero-loss `--resume`. Single-chain fallback runs (`--no-auto-hints` or custom `--delimiter`) no longer write dead-end WAL checkpoints.

### Performance & Memory Governance
- **WAN Cold-Start Ramp & Probe Discipline (`src/auto_hints.rs`, `src/window.rs`, `src/tasks_s3/split.rs`, `chain.rs`)**: Stopped depth-0 structural discovery immediately with `exact_leaf_prefixes = true` when an untruncated root page already saturates concurrency (`>= (target_boundaries / 2).max(16)` pure top-level directories), lowered Segment 0's split watermark to 2 pages on Page 1 once `>= 50 ms` WAN latency is measured, enabled page-1 `deep_tail` splitting with direct `RunScale` reuse on flat leaf samples (skipping a redundant delimiter probe RTT), and prevented `Kind::Probe` fast-path acquisition from barging ahead of waiting `Kind::List` pages.
- **Bounded Reactor Channels & Deadlock-Free `SideByteBudget` (`src/core/state.rs`, `src/segment_order.rs`, `src/tasks_s3/`, `src/data_map/diff.rs`)**: Replaced reactor `unbounded_channel` usage with bounded `EarlyBoundaries` (`cap = 64`) and congestion-aware `SplitQueue`, and added a 64 MiB shared diff side-channel byte budget with an unconditional `merge_head` green lane and RAII `RangeSideGuard` cleanup. (A candidate user-space `ObjectPage` pool was empirically benchmarked and dropped after 5-round alternating A/B runs showed `mimalloc`'s thread-local slabs outperformed cross-thread pooling with lower RSS.)

### Multi-Cloud & Enterprise Compatibility
- **Reverse-Proxy / Ingress Auto Path-Style Fallback (`src/s3/client.rs`, `src/app/run.rs`)**: Extended one-shot custom-domain path-style fallback to detect non-S3 Ingress/NGINX HTTP `400`/`404`/`421`/`502`/`503` responses (absent `<Code>` and S3 request-ID headers), switching only when Path-Style yields a confirmed S3 protocol response and never masking genuine S3 `NoSuchBucket`/`AccessDenied` errors.
- **Lossless Pre-1970 Timestamps (`src/core/props.rs`, `src/s3/xml.rs`, `src/parquet_v2.rs`, `src/data_map/ndjson.rs`)**: Replaced `0` with `LAST_MODIFIED_NULL = i64::MIN` so pre-1970 negative timestamps and `1970-01-01T00:00:00Z` round-trip losslessly in Parquet v2 and NDJSON.
- **Dual-Stack, Profile Addressing, SSO FIPS, `NO_PROXY` CIDR & HTTP 200 `<Error>` XML (`src/s3/`)**: Added `AWS_USE_DUALSTACK_ENDPOINT` / profile `use_dualstack_endpoint` (with China FIPS / ISO / S3 Express guards), `[profile]` nested `s3 = addressing_style = path`, SSO FIPS (`oidc-fips.*` / `portal.sso-fips.*`) + `registration_expires_at` + fallback registration cache + global `AWS_ENDPOINT_URL` fallback, `NO_PROXY` IPv4/IPv6 CIDR matching with optional `:port`, `EAI_AGAIN` transient DNS classification, and HTTP 200 `<Error>` XML parsing in `ListObjectsV2` / `ListObjectVersions`.

### Architecture & Hygiene
- **Acyclic Module Layout & Panic Lock Ordering (`src/parquet_output.rs`, `src/parquet_thrift.rs`, `src/core/state.rs`, `src/app/job.rs`, `src/app/mod.rs`)**: Extracted `parquet_output.rs`, moved `Layout` to `parquet_thrift.rs` and `ResumeRange`/`ResumeProgress` to `core/state.rs`, replaced stringly-typed partitioning with `Partitioning` enum, made `resolve_request_url` fallible (`Result`), deduplicated endpoint-env and `RunScale::even_cuts` helpers, and fixed `install_panic_hook` `stderr` lock ordering.

## [4.1.1] - 2026-12-22

Correctness, crash-recovery, and AWS credential/endpoint compatibility bugfix release addressing all verified `v4.1.0` P0/P1 audit findings with zero CLI surface changes, zero new runtime crates, and zero hot-path performance regression.

### Fixed (P0)
- **Multi-Byte UTF-8 Key Slice Panic (`src/flat_cut.rs`)**: Replaced `&str` byte-index slicing in `RunScale::has_coarse_varying_suffix` with `as_bytes()[token_end..]` comparison so multi-byte UTF-8 keys adjacent to ASCII digits (e.g., `19-...` followed by `2日-...`) never panic on non-char boundaries.
- **`list -o -` Panic Hook Deadlock (`src/app/mod.rs`, `src/data_map/ndjson.rs`)**: Stopped holding `std::io::StdoutLock` across `rx.blocking_recv()` in the NDJSON stdout writer (`PerBatchStdout` locks per batch only) and skipped `stdout().flush()` in `install_panic_hook` when `stdout_is_data` is true, preventing unkillable `SIGTERM`-resistant deadlocks if another task panics during streaming.
- **Disk-Full (`ExitCode::Output`) WAL Preservation (`src/app/run.rs`)**: When a local `-o DIR` run fails mid-run with an output error (e.g., `ENOSPC`) after already committing durable parts to `_checkpoint.wal`, `finalize_local` now removes unfinished `.tmp` files and preserves the CRC32-verified WAL and committed parts for `--resume` instead of rolling back and deleting hours of progress.
- **AWS INI Section Inline Comments & Explicit `AWS_PROFILE` Precedence (`src/s3/credentials/ini.rs`, `src/s3/credentials/mod.rs`)**:
  - Parsed inline `#` / `;` comments after `]` in AWS config/credentials section headers and reset the active section on malformed `[` headers so keys never bleed into `[default]` or a preceding profile.
  - Restored standard AWS CLI / `aws-config` precedence so an explicitly configured `AWS_PROFILE` takes precedence over ambient EKS `AWS_WEB_IDENTITY_TOKEN_FILE` + `AWS_ROLE_ARN` environment variables, and fails fast with `auth.credentials_error` if the requested profile does not exist instead of silently falling back to container/IMDS roles.

### Fixed & Hardened (P1)
- **Long-Running Credential Acquisition Timeout (`src/s3/credentials/mod.rs`, `src/app/check.rs`, `src/app/run.rs`)**: Pre-warmed initial credentials once before listing/checking with a dedicated `max(operation_timeout_secs, 65s)` deadline (canceled immediately on `SIGINT`/`SIGTERM`), preventing MFA or browser-based `credential_process` providers exceeding 10 s from being aborted mid-login or causing multi-minute S3 retry loops.
- **Sparse & Zero-Diff `SIGKILL` WAL Checkpointing (`src/data_map/diff.rs`, `src/checkpoint.rs`)**: Forwarded equal-key progress markers through `emit_ranges` on local `-o DIR` runs and added periodic synced WAL commits (`WalCommitter::commit_diff_progress_with_totals` for zero-diff stretches; small-part flush + WAL commit when diff rows are buffered) so sparse and zero-diff runs survive hard `SIGKILL` and `--resume` with exact counts.
- **Profile `endpoint_url` & `[services]` Support (`src/s3/credentials/ini.rs`, `src/app/job.rs`, `src/app/check.rs`)**: Honored profile `endpoint_url` and `[services <name>]` `s3 = endpoint_url = ...` entries in `~/.aws/config` (after explicit flags and `AWS_ENDPOINT_URL_S3` / `AWS_ENDPOINT_URL`) so MinIO/R2/custom-endpoint profiles never route to real AWS S3.
- **Loopback Proxy Bypass for Container Credentials (`src/s3/pool/proxy.rs`, `src/s3/pool/mod.rs`, `src/s3/credentials/container.rs`)**: Bypassed `HTTP_PROXY` / `HTTPS_PROXY` on loopback (`localhost`, `127.0.0.0/8`, `::1`) and link-local hosts for local container/IMDS credential fetches so `AWS_CONTAINER_AUTHORIZATION_TOKEN` is never forwarded to an HTTP proxy.
- **AWS FIPS Endpoint Support (`src/s3/credentials/ini.rs`, `src/s3/endpoint.rs`, `src/s3/credentials/sts.rs`)**: Honored `AWS_USE_FIPS_ENDPOINT` and profile `use_fips_endpoint` across S3 (`s3-fips.<region>.<suffix>`) and STS (`sts-fips.<region>.<suffix>`), rejecting invalid boolean values and unsupported FIPS + S3 Express directory bucket combinations upfront.
- **S3 Express Directory Bucket Retry Safety (`src/tasks_s3/chain.rs`)**: Preserved the current `continuation-token` across transient retries on S3 Express directory buckets without ever sending `start-after` (unsupported on real AWS S3 Express and unsafe on unordered directory buckets).

### Documentation
- Clarified `-o s3://` multi-object visibility (`prefix/_result.json` with `ok: true` is the authoritative completion marker), disk-full WAL preservation, double-signal immediate exit 130 (no JSON), AWS profile/FIPS/proxy resolution rules, and internal `S3TL_*` test environment overrides across `README.md`, `docs/agent-usage.md`, `docs/providers.md`, and `docs/development.md`.

## [4.1.0] - 2026-12-20

Product completeness, enterprise private-cloud & multi-cloud compatibility, Unix pipe responsiveness, and Parquet ecosystem zero-sort interoperability — adding only `--no-sign-request` while keeping every other capability automatic and zero-flag.

### Added & Improved
- **Public / Anonymous Buckets (`--no-sign-request`)**: Added `--no-sign-request` (global flag covering `list`, `diff`, and `check`) to skip credential-chain evaluation and send unsigned HTTP/HTTPS requests without `Authorization` or session-token headers; `check --no-sign-request` reports `credentials: {"found": null, "skipped": "no_sign_request"}`, and combining `--no-sign-request` with `-o s3://` fails fast with a clear `usage.invalid_argument` error.
- **Enterprise Root CA Bundles (`AWS_CA_BUNDLE` & Profile `ca_bundle`)**: Honored `AWS_CA_BUNDLE` -> active AWS profile `ca_bundle` -> system root certificates across both S3 data-plane and native STS/SSO credential HTTPS requests (zero new crates; uses `rustls-pki-types` PEM parsing). Explicitly configured missing, unreadable, or invalid CA bundles fail fast with `endpoint.tls_error` instead of silently falling back to system roots.
- **Smart Path-Style Fallback for Custom Domain Endpoints**: When a custom non-IP `--endpoint-url` is used without `--path-style` and initial virtual-hosted probing hits an unambiguous virtual-subdomain failure (`DnsNotFound` or TLS `NotValidForName` / `UnrecognisedName`), `s3tl` verifies path-style once against the base host and locks the session to path-style on success (never triggered on HTTP `403`/`404`/`5xx`, timeouts, or untrusted-CA errors, and keeping `--dry-run` strictly deterministic).
- **AWS S3 Express One Zone Directory Buckets (`--<azid>--x-s3`)**: Automatic regional AZ endpoint resolution (`{bucket}.s3express-{az_id}.{region}.{dns_suffix}`, reflected in `--dry-run`), native single-flight cached `CreateSession` (`GET /?session`, `service = "s3express"`, `ReadOnly` for source listing/check and `ReadWrite` only for `-o s3://` directory-bucket output, `x-amz-s3session-token` signing and automatic expiry refresh), safe single-chain unordered listing without `start-after` splitting, honest `sorting_columns` omission on unsorted Parquet Row Groups, and upfront `endpoint.unsupported` guards for unsupported `diff` and `--versions`.
- **Verified `RowGroup.sorting_columns` for `list` Parquet Output (`src/parquet_v2.rs`, `src/parquet_thrift.rs`)**: Tracked non-decreasing key order at zero hot-path cost inside `encode_keys_column` and emitted `RowGroup.sorting_columns = [key ASC]` on sorted `list`, `list --versions`, and `diff` Row Groups (while honestly omitting it on unsorted Row Groups such as S3 Express directory buckets), enabling zero-sort merges and prefix pruning in DuckDB, Polars, Spark, and DataFusion.
- **Unix Pipe `BrokenPipe` Fast-Stop (`src/data_map/ndjson.rs`)**: Flushed the first two stdout NDJSON frames immediately without 4,096-row coalescing and wired immediate `GlobalState::quit()` cancellation directly from `BlockingWriteSink` on write errors so `s3tl list ... -o - | head -n 1` cancels remaining S3 listing pages immediately while preserving steady-state NDJSON throughput.

### Fixed & Hardened
- **SSO OIDC Overflow & China Partition Routing (`src/s3/credentials/sso.rs`, `sts.rs`, `src/s3/endpoint.rs`)**: Guarded SSO OIDC `expires_in` arithmetic with `checked_add` (preventing overflow aborts under `panic = "abort"`) and shared `aws_dns_suffix` across S3, STS, and SSO OIDC/Portal endpoints (including `cn-*` `.amazonaws.com.cn` and ISO partitions).
- **Concurrent Dual-Thread Panic Hook Flush Protection (`src/app/mod.rs`)**: Serialized `PANIC_EMITTED` under `PANIC_CONTEXT`, explicitly flushed stdout/stderr before `std::process::exit`, and parked secondary concurrent panicking threads so `panic = "abort"` cannot raise `SIGABRT` and truncate the primary thread's `internal.panic` JSON output.
- **`bench_local` Test Target & CI Gate (`examples/bench_local.rs`, `.github/workflows/ci.yml`)**: Fixed `examples/bench_local.rs` unit test to current columnar `ObjectPage` APIs and 4-argument generators, updated usage docs for `--features bench-internals`, added `--features bench-internals` check/test steps to CI, and refreshed `MISSING_CREDENTIALS_MESSAGE` to remove stale SDK phrasing.

## [4.0.0] - 2026-12-18

Pure zero-SDK, zero-Arrow, zero-external-time-crate architecture metamorphosis (`linux-x86_64` stripped Release binary reduced `-37.3%` from `13.89 MB` to `8.71 MB`; runtime dependency tree cut `-49.7%` from `173` to `87` crates), narrow `src/lib.rs` v4.0 facade with compiler-enforced zero dead code (`0` warnings, `0` `#[allow(dead_code)]`, `0` inline tests in production files), native full AWS credential & region chain, Release `panic = "abort"` with contract-preserving `internal.panic` JSON hook, high-cohesion decomposition of large control-plane functions, and closure of all 3 residual `v3.3.9` edge cases.

### Breaking API Change (Library Crate Only; CLI & Data Contracts 100% Compatible)
- **Narrow `src/lib.rs` v4.0 Facade**: Internal engine modules are now crate-private so `rustc` enforces strict dead-code hygiene across the entire codebase. External library callers use the curated high-level facade (`run_cli`, `OutputConfig`, `CompareMode`, `TraceEvent`, `TraceWriter`, `redact_url`, etc.). CLI flags, exit codes, error codes, `s3tl.result/1` JSON, Parquet `s3tl.*/2` Schema, `s3tl.checkpoint/2` WAL, and `_manifest.jsonl` remain 100% compatible with `3.x`.

### Zero-SDK Native Credentials, Zero-Dep Time & Binary Footprint
- **Native Zero-SDK AWS Credential & Region Chain (`src/s3/credentials/`)**: Replaced `aws-config`, `aws-credential-types`, `aws-smithy-*`, `aws-sdk-s3`, and `aws-sigv4` with a modular native chain built directly over `S3Transport`, `SigV4Signer` (`sign_for_service("sts")`), `s3/xml.rs`, `serde_json`, and `aws-lc-rs`:
  - Full standard resolution order: explicit overrides -> environment variables (`AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_SESSION_TOKEN`) -> Web Identity (`AWS_WEB_IDENTITY_TOKEN_FILE` + `AWS_ROLE_ARN`, re-read on every refresh for K8s IRSA token rotation) -> `~/.aws/config` & `~/.aws/credentials` INI profiles (static keys, `role_arn` + `source_profile`/`credential_source`/`web_identity_token_file` with depth/cycle detection, `credential_process` with timeout & stderr URI redaction, AWS SSO `[sso-session]` / legacy SSO cache with `aws-lc-rs` SHA-1 and SSO-OIDC `refresh_token` refresh) -> ECS / EKS Pod Identity container credentials (with strict SSRF host validation) -> EC2 IMDSv2 (honoring `AWS_EC2_METADATA_DISABLED` with fast 1 s timeouts and automatic 401 token refresh).
  - Preserves the lock-free `ArcSwapOption` hot path, proactive pre-expiry background refresh, 4 dedicated cooldown timers, and true single-flight wave sharing.
- **Zero-Dep UTC / RFC 3339 Utilities (`src/time_util.rs`)**: Replaced `chrono` and `env_logger`'s `humantime` (`jiff`/`jiff-core`) with Howard Hinnant Gregorian calendar math (`days_from_civil` / `civil_from_days`), RFC 3339 parsing/formatting (including pre-1970, timezone offsets, and leap second `:60`), and SigV4 timestamps.
- **Release `panic = "abort"` + Contract Panic Hook (`Cargo.toml`, `src/app/mod.rs`)**: Enabled `panic = "abort"` in `[profile.release]` (cutting `.eh_frame` by `-50.6%`) while upgrading `install_panic_hook` to emit the contract `internal.panic` `s3tl.result/1` JSON document (to stdout, or stderr under `-o -`) and exit cleanly with code `1`.

### Security & Bug Fixes
- **No-Port Credential-Shift Redaction (`src/redact.rs`, `src/s3/endpoint.rs`, `src/redact_tests.rs`)**: Fixed `query_or_fragment_has_credential_shift` to distinguish `#fragment`, `/`-nested tokens, Base64 `=`/`==` padding, and single-label/no-port hosts (`@localhost`, `@s3.amazonaws.com`), and expanded Oracle 3 to test portless shifted-authority vectors.
- **Unified `CutCollector` Budget Cap & Live Streaming (`src/auto_hints.rs`)**: Enforced `max_cuts` hard cap inside `CutCollector` and routed `discover_flat_boundaries_from_frontier_erased` and `partition_wide_prefix_tail_erased` `post_cuts` through `CutCollector` so every branch emits monotonically and never exceeds budget.

### Architecture & Code Hygiene
- **Zero Dead Code & 100% Physical Test Separation**: Removed v2 AoS types (`ObjectKey`, `ObjectProps`, `ObjectExtra`), legacy non-range diff wrappers, legacy async file NDJSON writer, and unused helpers (`0` `dead_code` warnings, `0` `#[allow(dead_code)]`, `0` inline test lines in production files, `0` non-stub `#[cfg(test)]` hooks in production files).
- **Consolidated Foundations & Decomposed Control Plane**: Unified Hex/IPv6/Host-Port/quantile-cut helpers, renamed `sdk_error.rs` -> `transport_error.rs`, and decomposed large control-plane & pipeline functions (`ReactorState`, `ListStreamState`, `partition_flat_runs_erased`, `diff_boundaries_pair_inner`, `check::run`, `run_ndjson_pipeline_with_pool`, `data_map_task_diff_streaming_with_wal`) while keeping hot data-plane loops (`XmlSink`, `parquet_v2`, `diff`, `ndjson`) strictly static and zero-regression.

## [3.3.9] - 2026-12-18

Full closure of 4 verified `v3.3.8` edge cases, zero-copy high-entropy MD5 streaming & `diff-random` LCP backoff, control-plane RPC de-monomorphization & `pool/conn.rs` modularization, byte-bounded `SegmentOrder` backpressure, lock-free HTTP status tracking, and physical test isolation.

### Security & Bug Fixes
- **Multi-Delimiter Query/Fragment Credential-Shift Redaction (`src/redact.rs`, `tests/cli_integration.rs`)**:
  - Updated `query_or_fragment_has_credential_shift` to inspect every segment split by `['&', '/', '#', '?']` (catching both `@host:port` and bare-hostname `@host.tld` shifted authorities across multi-delimiter queries and fragments such as `http://alice:80/Secret?p2/p3@127.0.0.1:9000` and `https://alice:443/Secret?k=v#z/w@s3.example.com`) while preserving legitimate `key=email` query parameters and `@`-bearing gateway paths.
- **Unified `CutCollector` Streaming & Small-Tail Budget Reclaim (`src/auto_hints.rs`)**:
  - Introduced `CutCollector` as the single source of truth for cut deduplication and live streaming emission, pre-computed `potential_main_budget` before parallel `refine_fut` / `tail_page_fut` execution, recomputed `tail_added_budget` after `<= 1`-page tail budget reclaim, and coalesced Round-2 tail + extra cuts into a single sorted live emission (eliminating 76% missed streaming emissions while preserving 1-RTT WAN startup).
- **2-VIP HTTP/2 Make-Before-Break Balance (`src/s3/pool/mod.rs`)**:
  - Excluded retiring connections (`c.retiring`) from `OriginPool::h2_vip_loads()` and armed `H2RotateGuard` before `tokio::spawn` (with full-struct move) so dual-active 2-VIP HTTP/2 gateways stay balanced across make-before-break rotation.
- **Blocking `merge_head` Page-1 `SplitWake` Alignment (`src/tasks_s3/split.rs`, `src/tasks_s3/reactor.rs`)**:
  - Added `blocking_head` tracking to `SplitWake` so a blocking `merge_head` segment wakes the reactor immediately on page 1 instead of waiting up to `80 ms` for the periodic poll timer.

### Performance & Memory Bounds
- **Data-Plane Refinements (`src/data_map/diff.rs`, `src/parquet_v2.rs`, `examples/bench_local.rs`)**:
  - Added adaptive zero-prefix sub-block LCP backoff (`zero_streak >= 2`) in `merge_unaligned_page`, recovering `diff-random` overhead with zero impact on deep-prefix unaligned diffs.
  - Streamed uncompressed high-entropy plain `etag_md5` page slices zero-copy via `ChunkBody::Many` + `writev` (eliminating ~1.6 MiB/Row-Group intermediate copy) and lowered `MAX_LOCAL_COMPRESS_SCRATCH_CAP` from 32 MiB to 8 MiB.
  - Generated synthetic `bench_local` inputs directly in columnar `ObjectPage`s, eliminating artificial AoS harness memory inflation.
- **Byte-Bounded Global Backpressure (`src/segment_order.rs`, `src/core/page.rs`, `src/core/diff_batch.rs`, `src/utils.rs`, `src/tasks_s3/reactor.rs`, `src/app/run.rs`)**:
  - Bounded `SegmentOrder`'s deadlock-free head reserve (`HEAD_RESERVE_PAGES = 32`, `HEAD_RESERVE_BYTES = 32 MiB`), added `DIFF_OUTPUT_BUDGET_BYTES = 128 MiB` byte accounting (`approx_heap_bytes()`), gated ahead-segment spawning on `ranges.is_pressured()`, and enforced exact `approx_heap_bytes()` admission in `ParallelRowGroups`.

### Architecture & Code Hygiene
- **Control-Plane De-Monomorphization & Modularization (`src/flat_cut.rs`, `src/auto_hints.rs`, `src/s3_output.rs`, `src/s3/pool/`, `src/tasks_s3/chain.rs`, `src/startup.rs`, `src/tasks_s3/split.rs`)**:
  - De-monomorphized RPC-boundary async helpers (`flat_cut` via `KeyProbe<'_>`, `auto_hints` partitioners, `s3_output::retry_call_unit`, and `TlsUnderlay` in `s3/pool`) while keeping all per-row data-plane kernels (`XmlSink`, `parquet_v2`, `diff`, `ndjson`) strictly static and zero-overhead.
  - Extracted wire framing/handshake helpers into `src/s3/pool/conn.rs`, deduplicated `fetch_hedged_page` / `deliver_shaped_batch` in `src/tasks_s3/chain.rs`, replaced `split.rs::local_short_normal` with self-expiring `defer_normal_at_page`, consolidated `spread`/`cap_boundaries`, collapsed `startup::bisect_tails`, converged `sdk_error.rs` and `checksum.rs` onto `S3Error::classify`, deduplicated SWAR `common_prefix_len` and `put_uleb128`/`put_zigzag_i64`, and added `BucketEndpoint::validate_custom_endpoint`.
  - Replaced `HttpStatusCodeTracker`'s `Mutex<HashMap>` with a lock-free `Box<[AtomicUsize; 500]>` hot table and physically isolated 16 large inline test suites (>12,300 lines) into dedicated `*_tests.rs` / `tests.rs` sibling modules.

## [3.3.8] - 2026-12-17

Single-source-of-truth custom endpoint validation & fail-closed URI redaction, structural-separator & ultra-wide Hive partitioning with bilateral diff head-of-line scheduling, multi-VIP DNS reservoir & seamless H1/H2 rotation (zero single-IP churn), inline `PAGE_HINT_SORTED`, sound block-LCP unaligned diff, and `+49%` direct blocking-writer file NDJSON.

### Security & Single-Source-of-Truth Endpoint Validation
- **Unified Custom Endpoint Validation & Fail-Closed URI Redaction (`src/redact.rs`, `src/s3/endpoint.rs`, `src/app/job.rs`, `src/app/check.rs`)**:
  - Unified `redact_uri_strict` directly onto `redact_url` and shared `parse_valid_http_authority` + `has_credential_shifted_path` across both endpoint validation (`BucketEndpoint::resolve_custom`, `resolve_request_url`, `needs_path_style`) and display redaction.
  - Explicitly rejected malformed endpoints with empty/non-numeric ports or credential-shifted `@host[:port]` segments in paths/queries (e.g. `http://alice:/pass@host:9000`, `http://alice:p/pass@host:9000`, `http://alice:80/pass@host:9000`) while preserving valid IPv6 and path-prefixed custom endpoints.

### Fixed & Improved
- **Partitioning, Tail Skew & Bilateral Diff Scheduling (`src/flat_cut.rs`, `src/auto_hints.rs`, `src/startup.rs`, `src/tasks_s3/split.rs`, `src/tasks_s3/reactor.rs`)**:
  - Generalized `midpoint`, `two_segment_radix_fraction`, `discover_high_key`, and bounded Stage B1/B2 gap recovery across structural separators (`/`, `-`, `_`, `.`, `:`, `=`), added `RunScale::has_coarse_varying_suffix`, and replaced left-biased `truncate`/`take` in flat bisection with even `spread`/`cap_boundaries` sampling so non-`/` flat buckets fan out evenly and 52,560-prefix multi-year Hive buckets drop from `29.61×` skew (`420` reqs) to `3.7–4.4×` (`278–285` reqs).
  - Added 1-page tail-volume probing (`probe_tail_run`) for cross-window short tails (`2025-*` + 1-page `2026-*`), eliminating blind-bisection storms (`29` probes) and tail slivers (`<= 3` tail cuts).
  - Fixed bilateral `diff` head-of-line scheduling (`head_right_first`, `reach` filtering under `hol_only`, asymmetric right-side splitting while left is outpaced, and event-driven `SplitWake` signaling on split-threshold crossings).
- **Multi-VIP DNS Reservoir & Seamless Connection Rotation (`src/s3/pool/dns.rs`, `src/s3/pool/mod.rs`)**:
  - Upgraded the DNS cache to a bounded multi-VIP reservoir (10 s refresh, up to 64 merged VIPs, 120 s expiry, single-IP backoff `10 s -> 30 s -> 60 s`, failed non-latest VIP eviction, least-loaded VIP selection preserving dual-stack interleaving).
  - Added passive jittered H1 connection rotation and make-before-break background H2 connection rotation across multi-VIP endpoints, automatically disabled with strictly zero connection churn on single-IP / loopback endpoints.
- **CPU & I/O Data-Plane Breakthroughs (`src/s3/xml.rs`, `src/tasks_s3/chain.rs`, `src/data_map/diff.rs`, `src/data_map/ndjson.rs`)**:
  - Tracked strict ascending key order inline in `ListV2Sink` (setting `PAGE_HINT_SORTED` while keys are L1-hot) and added an O(1) fast path in `order_violation`.
  - Added sound ultrametric page/64-row-block LCP prefix skipping in unaligned `diff` merges inside `#[inline(never)] merge_unaligned_page` (delivering `11.12 M/s` on 100 B deep-prefix unaligned diffs with zero regression on aligned `diff` / `diff-heavy`).
  - Generalized `BlockingWriteSink` (`data_map_task_list_blocking_writer`) for file-backed NDJSON output, boosting 1M-object file NDJSON throughput by `+49.0%` (`3.90 M/s -> 5.81 M/s`) with identical byte output and flat peak RSS.

### Testing & Benchmarks
- Expanded `examples/bench_local.rs` with `parquet-high-entropy`, `ndjson-async`, `diff-unaligned`, `diff-random`, `xml-v2`, `xml-v2-summary`, and Linux `VmHWM` peak RSS reporting.
- Added `oracle_partition_skew_non_slash_and_bilateral_diff_bounds` in `tests/s3_mock_integration.rs` (asserting both probe amplification and max-segment-skew bounds plus bilateral diff non-starvation), `hive_52560_tail_bisection_balanced_and_bounded`, credential-shift redaction property/CLI tests, multi-VIP & single-IP zero-churn pool tests, and Topic 4 inline-sorted/LCP/blocking-writer unit tests.

## [3.3.7] - 2026-12-16

Architectural convergence across three core subsystems: cost-aware partitioning & monotonic streaming residual handoff with atomic split progress watermarks, zero-overhead private `DiffRowSink` encapsulation (`+29.9%` sparse diff throughput, `2 MiB` long-key cap enforced), whitelist structural URI redaction with fail-closed malformed rejection, and dual-dimensional work-amplification & slow-tail Oracles.

### Fixed
- **Partitioning Cost Inversion, Monotonic Residual Handoff & Atomic Split Watermark (`src/startup.rs`, `src/auto_hints.rs`, `src/flat_cut.rs`, `src/tasks_s3/split.rs`)**:
  - Eliminated the >1,700-probe blind-bisection storm on >8,000-prefix non-scale data-lake buckets (e.g. 8,760-prefix hourly Hive) via `TailRun::seen_prefixes` cost-aware delimiter continuation (up to 2 cheap delimiter pages) + proportional blind-tail budget, colliding-parent single-probe fanout damping, explicit `max_probes` capping in `discover_flat_boundaries_from_frontier_emitting`, bounded 2-step halving in `find_flat_cuts`, and shared-`/` directory subtree clamping in `midpoint`.
  - Refactored `partition_flat_runs_emitting_with_bound` into a monotonic two-phase handoff with deduplicated streaming `emit_unique`, evaluating first-scope sufficiency against `main_budget` and running `post_scope_key` bisection at most once while preserving zero-stall WAN streaming emission.
  - Upgraded `hex_shape` / `pair_hex_case` so 36-byte `8-4-4-4-12` UUIDv7 buckets whose Page-1 endpoints happen to be all digits still resolve base-16 hex radix instead of collapsing to decimal.
  - Added atomic `last_runtime_split_page` progress watermarking to `SegmentControl` (updated under `shaping` alongside `end_before` on both left and right runtime splits and enforced in `is_split_candidate_for`), preventing Zeno repeat empty-halving storms in `deep_tail` or under `head_blocking` while awaiting a slow in-flight page.
- **Zero-Overhead `DiffRowSink` Private Encapsulation & Whitelist URI Redaction (`src/data_map/diff.rs`, `src/redact.rs`)**:
  - Encapsulated `DiffRowSink` inside a private submodule (`mod sink`) with register-only page-boundary amortized `row_budget_for_page`, enforcing the `2 MiB` key-byte cap across every merge loop (including identical-key SoA and general `(true, true)` paths) with zero per-row overhead on short keys.
  - Replaced partial heuristic stripping in `redact_url` with strict whitelist structural reconstruction for valid `http(s)://` and `s3://` URIs and fail-closed rejection (`<scheme>://<redacted>` or `<redacted>`) for unsupported schemes, missing `://`, single-slash `scheme:/`, backslashes, and embedded-`://` malformed inputs.

### Testing
- Added dual-dimensional work-amplification & slow-tail Oracles (`oracle_work_amplification_and_monotonic_cuts_across_topologies`, `oracle_slow_tail_in_flight_page_prevents_repeat_empty_halving`) in `tests/s3_mock_integration.rs`, long-key `2 MiB` byte-cap tests in `src/data_map/diff.rs`, all-digit UUIDv7 / cross-window short-tail / slow-tail unit tests, and expanded Oracle 3 & CLI tests for malformed schemeless / single-slash / backslash credential redaction.

## [3.3.6] - 2026-12-14

Data-lake partitioning, WAN slow-tail & diff head-of-line scheduling, exact streaming XML byte accounting, `s3://` credential redaction, zero-allocation L1 `PrefixStats`, bounded 16-core Parquet scaling, and high-cohesion module decoupling (`src/core/`, `src/data_map/`, `src/s3/pool/`) with expanded deterministic Oracles 1–3.

### Fixed
- **Data-Lake Partitioning & WAN Tail/Diff Scheduling (`src/flat_cut.rs`, `src/auto_hints.rs`, `src/tasks_s3/split.rs`, `src/tasks_s3/reactor.rs`)**:
  - Preserved full startup cut budgets when flat run sizing detects `post_scope_key` past a representable space ceiling (such as RFC 9562 UUIDv7 65.5s windows), extended coarse `size_run_pages` to probe `past_ceiling_key()` in parallel, added format-agnostic two-segment radix interpolation across shared structural separators (`-`, `/`, `_`, `:`), and capped single-segment `radix_fraction` against separator overshoot (reducing UUIDv7 probes >10×).
  - Added format-agnostic sample-resolution validation (`RunScale::has_sample_resolution`) to `RunScale::from_samples` so multi-level date/partition prefixes (e.g. `dt=YYYY-MM-DD/`, `dt=YYYY-MM-DD-HH/`) reject coarse single-token integer fits and fall back cleanly to exact pagination without bisection storms or severe skew.
  - Decoupled normal vs `deep_tail` empty-`local_cuts` backoff, added bounded zero-RTT same-directory midpoint halving in healthy endgame tails, and concentrated diff runtime split budget (with bounded `hol_max_spawned` headroom) on blocking `merge_head` segments.
- **Exact Control-Plane XML Accounting & `s3://` Credential Redaction (`src/s3/xml.rs`, `src/redact.rs`, `src/app/cli.rs`, `src/s3/endpoint.rs`)**:
  - Moved `CompleteMultipartStreamParser` 256 KiB payload accounting inside `XmlState` via compile-time monomorphized `XmlSink::MAX_XML_BYTES`, making arbitrary-length depth-0 keepalive whitespace (even across split BOM/XML-decl/comments) 100% chunk-split invariant while closing leading-space bypasses.
  - Added `is_valid_s3_bucket` and `RedactedUri<'a>` display wrapper, gated `redact_url`'s `s3://` passthrough on bucket validity so malformed `s3://user:pass@host` fails closed, and redacted all `S3Url::parse` CLI error echoes (including presigned query tokens).

### Performance & Architecture
- **Data-Plane Throughput & Bounded Memory (`src/data_map/`, `src/parquet_v2.rs`, `src/utils.rs`, `src/s3_output.rs`, `src/s3/xml.rs`)**:
  - Replaced `PrefixStats`'s `HashMap<String, u16>` with a 2 KiB L1-resident open-addressed hash table, 1-slot MRU cache, backward-shift deletion, and in-place `String` reuse (1.45× faster on 1M-prefix eviction storms, 1.92× faster on clustered prefixes).
  - Scaled parallel Parquet row-group encoding to `available_parallelism().clamp(2, 16)` with byte-bounded caps (`MAX_IN_FLIGHT_INPUT_BYTES = 256 MiB`, `MAX_PENDING_KEY_BYTES = 32 MiB`, `DIFF_SINK_MAX_KEY_BYTES = 2 MiB`), `IOV_MAX`-safe chunked `DirectLocalFileWriter` vectored writes, runtime summary-page guards on Parquet writers, and single-pass SWAR XML leaf validation.
- **High-Cohesion Module Decoupling (`src/data_map/`, `src/core/`, `src/s3/pool/`)**:
  - Split `src/data_map.rs`, `src/core.rs`, and `src/s3/pool.rs` into focused submodules (`prefix_stats`, `ndjson`, `diff`; `page`, `diff_batch`, `props`, `state`; `dns`, `proxy`) with 100% preserved `lib.rs` public re-exports.

### Testing
- Expanded all three deterministic property/differential Oracle suites:
  - **Oracle 1**: >256 KiB depth-0 keepalive whitespace with split BOM/XML-decl/comments + leading-space limit bypass & exact `MAX`/`MAX+1` checks.
  - **Oracle 2**: `auto-hints` + runtime `split` (UUIDv7 & Hive `dt=2025-MM-DD/`) and `list --versions` multi-stage interrupt + `--resume` equivalence.
  - **Oracle 3**: `s3://` credentials, `S3Url::parse` errors, and presigned query token redaction assertions.

## [3.3.5] - 2026-12-14

Structural hardening, single-source-of-truth convergence, and automated property/differential oracle release: closes 13 verified edge cases across columnar `ObjectPage` invariants, O(N) bounded streaming XML parsing, RFC 3986 URI redaction, AWS link-local proxy routing, offline profile region alignment, H2 cold/hot send recovery, single-flight credential refreshes, `-o -` stderr result error propagation, `/dev/null` trace handling, full-page wide-prefix character-family inference, and serialized CI-gated releases with MSRV checks.

### Fixed
- **Columnar Summary Invariants & Bounded O(N) Streaming XML (`src/core.rs`, `src/s3/xml.rs`)**:
  - Enforced runtime layout guards on `ObjectPage` summary vs full-column mutators and `append`, added `ObjectPage::clear()` preserving `PAGE_HINT_SUMMARY` (along with emptied `append` and empty `split_off`), and zeroed `etag_md5`/`etag_parts` whenever `has_md5` is false.
  - Eliminated O(N²) cross-chunk rescanning of unclosed XML constructs (`<!--`, `<![CDATA[`, `<?`, start/end tags) via `PendingConstruct` incremental progress cursors, bounded `carry`/`text_buf`/`depth` and `CompleteMultipartUpload` non-whitespace XML payload (256 KiB; arbitrary keepalive whitespace still supported), replaced the 32 B `&` lookback window with `text_unescaped_prefix` so arbitrarily long zero-padded numeric character entities after CDATA are chunk-split invariant, and zeroed `etag_md5` / reset `is_latest` in `ListVersionsSink::on_empty`.
- **Single-Source-of-Truth URI Redaction, Proxy Exemption & Offline Region Resolution (`src/redact.rs`, `src/s3/endpoint.rs`, `src/s3/pool.rs`, `src/s3/client.rs`, `src/app/check.rs`, `src/app/job.rs`, `src/app/run.rs`)**:
  - Removed fragile heuristic branches in `redact_url`; unified on strict RFC 3986 `redact_uri_strict` + `is_valid_http_authority` + `http::Uri` with fail-closed `<scheme>://<redacted>` for rejected endpoints containing post-authority `@`.
  - Unified `proxy_for_origin`, `send_uri`, and `proxy_display_for_url` on a single `resolve_proxy_intercept` decision function so AWS link-local metadata endpoints (`169.254.0.0/16`, `fd00:ec2::254`, `fd00:ec2::23`) bypass proxies consistently in both `s3tl check` and runtime transport.
  - Aligned offline `AWS_CONFIG_FILE` profile / env region resolution across `check --dry-run`, `list --dry-run`, and `diff --dry-run` via `resolve_local_region_blocking()` without bypassing live AWS S3 `HeadBucket` auto-region discovery.
- **Transport H2 Recovery & Credential Single-Flight (`src/s3/pool.rs`, `src/s3/credentials.rs`)**:
  - Converged hot, cold-start, and `dial_and_send` HTTP/2 sends onto `send_h2_with_recovery` with strict attempt (`H2_MAX_ATTEMPTS = 3`) and cold-recovery (`H2_MAX_COLD_RECOVERIES = 1`) caps so `StaleRetry::PreSend` (`REFUSED_STREAM`) and idempotent `PostSend` (`GOAWAY`) recover cleanly on cold bursts too.
  - Replaced `CredentialsCache`'s mutex-serialized refresh loop with single-flight wave sharing (`watch` channel + cancellation-safe leader guard) so 64–256 concurrent workers hitting `ExpiredToken` during transient provider outages share one provider call instead of storming STS/IMDS serially.
- **CLI Result Stream, `/dev/null` Trace Exemption & Full-Page Character-Family Inference (`src/app/mod.rs`, `src/app/job.rs`, `src/flat_cut.rs`, `src/auto_hints.rs`, `src/startup.rs`)**:
  - Propagated write/flush errors on the required `s3tl.result/1` stderr line in `-o -` mode as exit 5 (`output.write_failed`) while keeping human stderr diagnostics best-effort.
  - Exempted the exact `/dev/null` character device in `is_stdout_trace_target` while still rejecting stdout aliases/symlinks, files, pipes, and terminals.
  - Scanned all Page-1 `CommonPrefixes` in `wide_prefix_scale_sample` via `RunScale::from_samples` so hex/base36 buckets whose endpoints are all digits (e.g. `0000/`..`0200/`) infer the full character family on Page 1.
- **CI & Release Gate Serialization (`.github/workflows/release-tag.yml`, `.github/workflows/release-assets.yml`, `.github/workflows/ci.yml`)**:
  - Serialized `release-tag.yml` behind main `CI` completion via `workflow_run` (with `ci.yml` check gating on the `schedule` backstop), and added dynamic `Cargo.toml` `rust-version` MSRV validation in `release-assets.yml` and `ci.yml`.

### Testing
- Added three deterministic, zero-wall-clock-sleep property/differential Oracle suites (scalable via `S3TL_ORACLE_SEEDS`):
  - **Oracle 1** (`s3::xml::tests::oracle1_streaming_xml_chunk_split_invariance_and_bounded_work`): streaming XML chunk-split invariance (1 B, mid-entity, 33+ B, CDATA, long numeric entities, duplicate `<ETag>`/`<ETag/>`, keepalive whitespace) and O(N) bounded-work/memory checks.
  - **Oracle 2** (`oracle2_interrupt_resume_equivalence_across_list_and_diff_modes` in `tests/s3_mock_integration.rs`): end-to-end multi-stage interrupt/part-rotation + `--resume` equivalence across `list` and `diff` (`size`, `etag`, `checksum`; `all_equal`, `sparse`, `dense`).
  - **Oracle 3** (`redact::tests::oracle3_uri_redaction_property_matrix` & `s3::pool::tests::oracle3_proxy_exemption_and_routing_consistency`): URI redaction non-leakage/non-corruption and `check` vs `S3Transport` proxy routing consistency.

## [3.3.4] - 2026-12-13

Pure convergence & structural stabilization release: consolidates error classification, local dataset commit/rollback projection, `ObjectPage` layout invariants, single-atomic checksum refusal tracking, and `DenseProbeOutcome` typing across the engine; fixes 18 verified correctness/scheduling bugs; and adds deterministic fault-injection, differential oracle, and zero-test-module suites.

### Fixed
- **Canonical Error Classification, Auth, Region & Redaction (`src/s3/client.rs`, `src/s3/credentials.rs`, `src/compat_probe.rs`, `src/app/check.rs`, `src/s3_output.rs`, `src/redact.rs`, `src/core.rs`, `src/tasks_s3/sdk_error.rs`)**:
  - Consolidated S3 error classification into a single exhaustive `S3Error::classify(endpoint_answered)` and `S3Error::is_safe_pre_send_retry(endpoint_answered)` source of truth, eliminating classification drift across `client.rs`, `compat_probe.rs`, `check.rs`, and `s3_output.rs`.
  - Fixed `S3Output::is_empty()` misclassifying `Transport`/`XmlParse` as exit 5 (`output.write_failed`) and burning 10 retries on unreachable `Connect` before first answer; added `RetryPolicy { cancel_on_quit, abort }`, `OutputCallError::Interrupted { attempted }`, and `CommitOutcome::AbortedBySibling` so sibling aborts never mask root-cause errors or schedule spurious `DeleteObject` calls.
  - Preserved `expiry_cooldown_until_ms` across soft `CredentialsCache::refresh()` calls returning identical credentials, matched `map_xml_parse_error` with `contains` so `complete_multipart_upload` prefixes still classify non-S3 responses as `UnsupportedResponse`, unified `check --dry-run` offline region resolution via `resolve_local_region()`, fixed mixed-error `CompatProbeReport::failures_are_setup_errors()` and trace `retryable`/`fatal` flags, and mapped `AuthorizationQueryParametersError` in `diagnostic_for`.
  - Fixed v3.3.3 `redact_url` regressions on valid multi-`@` query/path URLs and single-label hosts with `@`/`/` passwords, and switched remaining validated-endpoint call sites in `src/core.rs` and `src/tasks_s3/sdk_error.rs` to `redact_uri_strict`.
- **Typed Local Commit State Machine, `RollbackOutcome` & RAII `DirLock` (`src/checkpoint.rs`, `src/app/run.rs`)**:
  - Added RAII `Drop` and Windows non-delete-sharing (`FILE_SHARE_READ | FILE_SHARE_WRITE`) to `DirLock`, closing the handle before unlinking on non-Unix platforms.
  - Replaced boolean `WalCommitter::rollback()` with typed `RollbackOutcome::{Reverted, PreservedWal, Inconsistent}` and refactored `src/app/run.rs` into a single `finalize_local` state machine + pure `project_result()` over `LocalCommitOps`, guaranteeing `Inconsistent` or corrupt-WAL rollbacks never emit false `--resume` hints or stale `refused_heads` warnings.
- **ObjectPage Layout Invariants, Single-Atomic Checksum Counter & NDJSON Panic Propagation (`src/core.rs`, `src/tasks_s3/chain.rs`, `src/data_map.rs`, `src/checksum.rs`)**:
  - Added `ObjectPage::is_summary()` and `debug_assert_invariants()`, fixed `ObjectPage::copy_row_from` across all four `(summary, full)` combinations, made `shape_page` and `merge_by_key` preserve summary layouts, guarded NDJSON `SLOW_HINTS` and `render_text_row_at` against summary pages, and propagated NDJSON dispatcher panics as output errors instead of marking `list_output_complete()`.
  - Consolidated `refused` and `bucket_refused` in `src/checksum.rs` into a single atomic counter with monotonic `BUCKET_REFUSED_BIT` and `refused_head_count()`.
- **Partitioning, Scheduling & Auto-Window Calibration (`src/flat_cut.rs`, `src/auto_hints.rs`, `src/segment_order.rs`, `src/window.rs`, `src/tasks_s3/reactor.rs`, `src/tasks_s3/split.rs`)**:
  - Replaced `Option<Option<String>>` in `size_run_pages_dense` with typed `DenseProbeOutcome`, probed `past_ceiling_key()` in parallel when hitting `hit_space_ceiling`, and gated `proven_miss_key` strictly on genuine `Empty` with `post_scope_key.is_none()`.
  - Consumed `post_scope_key` in the non-contiguous `scale_round` fallback, sorted cuts before `all.last()`, restricted `partition_wide_prefix_tail_emitting`'s short-series bypass to `1..4` and started tail synthesis at `from_spans = 1.0`, and capped `all_exact_leaf` expansion on explicit small `-c` runs.
  - Fixed `SegmentOrder::acquire` equal-key waiter tie-breaking (`(k.as_str(), *w) >= (key, id)`), restored 2-sample full-page cold-TLS filtering in `Window::record_page`, isolated discovery probes from runtime split probe budgets on `Discovered::Done` with a 64-probe small-`-c` floor, and fixed server-capped page-span sizing in `local_cuts_with_min_span` / `cut_flat_run`.

### Testing
- Added a deterministic `FaultyCommitOps` fault-injection matrix in `src/app/run.rs`, direct unit tests for `src/s3_output.rs` and `src/parquet_thrift.rs`, 40-seed Parquet v2 differential oracle tests (`List`, `ListVersions`, `Diff`), 36-seed `BTreeMap` `merge_diff_streams` differential oracle tests, randomized `ObjectPage` mutation invariant tests, 500+ case `redact_url` property tests, `auto_hints` distribution matrix tests, and `SegmentOrder` equal-key concurrency tests.

## [3.3.3] - 2026-12-13

Patch release addressing 30 deep-audit findings across credential cooldown & error classification, Unix `DirLock` inode safety & WAL/rollback consistency, S3 output multipart commit/creation safety, full-page auto-window sizing & asymmetric diff throttling, multi-family flat & wide-prefix partitioning, `CompareMode::Size` SIMD diff fast path, Parquet v2/NDJSON throughput, and `s3tl check` / tooling polish.

### Performance
- **Full-Page Auto-Window Sizing & Reactor Wakeups (`src/window.rs`)**: Prevented lightweight `max-keys=1` `Kind::Probe` responses from diluting or prematurely locking `open_auto` latency sizing (sizing now waits for full-page `Kind::List` latency), and notified `limit_grew` waiters immediately when `maybe_open_head_ceiling` widens the window.
- **Eliminated 2× Stragglers & Expanded Wide-Prefix / Multi-Family Flat Partitioning (`src/auto_hints.rs`, `src/flat_cut.rs`)**:
  - Fixed off-by-one cut-budget checks in `partition_flat_runs_emitting_with_bound` and `partition_wide_prefix_tail_emitting` that could leave a 2×-sized penultimate straggler segment.
  - Tolerated up to 4 root marker objects (e.g. `_SUCCESS`, `README.md`) on Page 1 of wide hex/numeric prefix buckets (`wide_scale_page1` / `wide_scale_root`) so they keep the 1–2 RTT `RunScale` fast path, added `refine_contiguous_tail_fractional` for `next - reached == 1` wide-prefix spans, and captured `DenseRunSizing::post_scope_key` so multi-family flat buckets (e.g. `2025-*` + `2026-*`) partition their second key family automatically.
- **SIMD `--compare size` Fast Path, Linear `filter_mask`, NDJSON & Parquet v2 (`src/data_map.rs`, `src/core.rs`, `src/parquet_v2.rs`, `src/s3_output.rs`)**:
  - Added the identical-key SoA fast path for `CompareMode::Size` in `merge_diff_streams` and pinned `abort_fut` once per `VerifyingBatch`.
  - Replaced O(N log M) binary searches with O(N + M) linear cursors in `DiffColumnBatch::filter_mask` and omitted dead checksum mask allocations.
  - Raised the NDJSON buffer pool cap to 4 MiB with upfront buffer reservation, bounded dispatcher chunk coalescing to `NDJSON_DISPATCH_ROWS`, skipped Zstd compression on tiny `<= 64 B` Parquet dictionary + values chunks (emitting `CompressionCodec::Uncompressed`), and implemented `S3PartWriter::write_chunks` to eliminate 14–24 `BoxFuture` allocations per row group.

### Fixed
- **Credentials, Transport, TLS & URL Redaction (`src/s3/credentials.rs`, `src/s3/client.rs`, `src/s3/pool.rs`, `src/redact.rs`)**:
  - Separated `expired_cred_cooldown_until_ms` from soft pre-expiry `cooldown_until_ms` so locally expired cached credentials are never returned during soft cooldown; propagated `CredsError::Transient` on explicit `ExpiredToken` refreshes as retryable `S3Error::CredentialsTransient` without arming `expiry_cooldown_until_ms`.
  - Required non-alphanumeric / non-hyphen word boundaries for HTTP status code matching in `CredentialsCache` so 12-digit AWS account IDs in ARNs (e.g. `arn:aws:iam::500123456789:...`) no longer misclassify permanent `AccessDenied` errors as transient.
  - Routed `create_multipart_upload` and `complete_multipart_upload` XML parse errors through `map_xml_parse_error` (failing fast on non-S3 HTTP 200 HTML/XML), classified `rustls::Error::PeerIncompatible` and `InvalidCertRevocationList` as non-retryable `TransportError::TlsConfig`, and hardened `redact_url` against multi-`@` passwords with `/`/`?`/`#`, token-only `?`/`#` userinfo, and bare dotted-user numeric passwords.
- **Diff Scheduling, Split Starvation, Core Hints & Checksum Race (`src/tasks_s3/reactor.rs`, `src/tasks_s3/split.rs`, `src/window.rs`, `src/core.rs`, `src/checksum.rs`)**:
  - Fixed asymmetric WAN-vs-LAN diff pacing (`diff_combined_limit`): when only one side is backing off, cap by that throttled side's window rather than collapsing to `min(left, right)` (which pinned WAN runs to healthy LAN `100`).
  - Marked `unsplittable = true` when a diff split probe finds `cursor >= end`, preventing finished sides from starving later ranges of runtime splits, and fixed `open_auto_with_trace` ceiling clamping for `ceiling < AUTO_START`.
  - Masked `PAGE_HINT_SUMMARY` in `ObjectPage::has_fast_md5()`, initialized `page_hints` on `ObjectPage::append` into an empty page, preserved `CFLAG_MASK` bits in `ObjectProps::set_version`, and added a monotonic `bucket_refused: AtomicBool` in `src/checksum.rs` to eliminate the race with concurrent `refused` increments.
- **DirLock Inode Safety, WAL/Rollback Consistency, S3 Output & Parquet Bounds (`src/checkpoint.rs`, `src/s3_output.rs`, `src/parquet_v2.rs`, `src/app/job.rs`, `src/app/run.rs`)**:
  - Verified `(dev, ino)` identity across `DirLock::acquire` and `DirLock::release_and_remove` on Unix to prevent `flock` + `unlink` races, probed `acquire_dir_lock` before `check_fresh_dir` on fresh `-o DIR` when `._s3tl.lock` exists (returning `usage.output_locked` instead of `usage.output_not_empty`), propagated `remove_unaccounted_parts` I/O errors on `--resume`, and checked post-unlink `sync_dir` in `WalCommitter::rollback`.
  - Fixed fresh-run `Checkpoint::remove` failure rollback when `Checkpoint::load` fails (unlinking stale `_result.json` and reporting non-resumable guidance instead of claiming `--resume`), filtered `output.files` against `surviving.parts` with per-run `output.rows`, included `surviving_wal` in `emit_diff`, gated/retracted `refused_heads` warnings on discarded/access-denied runs, and synced `_result.json` on `RemovedSyncFailed`.
  - Stopped `S3Output` `commit_abort` from cancelling in-flight `CompleteMultipartUpload` / `PutObject` requests mid-flight, restricted `start_multipart` retries to errors proving no upload ID was created, handled empty slices in `zstd_compress_slices_into`, and validated `i32` Parquet page bounds before compression in `encode_keys_column` and `finalize_column_chunk`.
- **Diagnostics, Trace & Tooling (`src/compat_probe.rs`, `src/trace.rs`, `scripts/build-release.sh`, `scripts/mock-s3.py`, `.github/workflows/release-tag.yml`, `docs/`)**:
  - Used `redact_uri_strict` in `CompatProbeReport::endpoint_url` and `S3CompatEvent::new`, added explicit S3 error code mappings (`RequestTimeout`, `ServiceUnavailable`, `InternalError`, `AllAccessDisabled`, `InvalidArgument`, etc.) in `diagnostic_for`, and prioritized canonical S3 error code classification in `failures_are_setup_errors` (so HTTP 400 `RequestTimeout` is retryable).
  - Guarded cross-compiled binary execution in `scripts/build-release.sh`, fixed `--delimiter /` + `max-keys=1` pagination looping in `scripts/mock-s3.py`, added a `concurrency` group to `.github/workflows/release-tag.yml`, and updated `docs/agent-usage.md` and `docs/tuning.md`.

## [3.3.2] - 2026-12-13

Patch release addressing 34 deep-audit findings across exclusive output-directory locking, WAL/rollback durability & result reconciliation, `SegmentOrder` starvation prevention, streaming Zstd Parquet v2 encoding & vectored writes, same-prefix SIMD diff merging, asymmetric diff backoff/skewed-tail handling, H2 load balancing & setup-error fast-fail, and `s3tl check` diagnostic parity.

### Performance
- **Streaming Multi-Slice Zstd & Vectored Parquet Output (`src/parquet_v2.rs`, `src/utils.rs`, `src/s3_output.rs`)**: Streamed `encode_keys_column` slices (`[pfx_lens, sfx_lens, suffixes]`) directly into Zstd without a 3–6 MiB concatenation copy, pre-sized dictionary compression scratch and `etag_md5` `present_slices`, batched each row group's column chunks into a single `write_chunks` vectored write (`write_vectored`), dropped the no-op `file.flush()` blocking task on local close, and pre-sized `S3PartWriter` buffers to `part_bytes`.
- **Same-Prefix SIMD Diff Fast Path & Batch Coalescing (`src/data_map.rs`, `src/core.rs`, `src/utils.rs`, `src/tasks_s3/reactor.rs`)**: Enabled the whole-page contiguous `memcmp` & `fast_md5` diff fast paths whenever `left_prefix == right_prefix` (including non-empty identical prefixes), computed exact `kept_key_bytes` in `DiffColumnBatch::filter_mask` (eliminating 64×–1000× over-allocation), coalesced `< 1,024`-row batches in `AsyncParquetOutput::write_diff_batch`, and replaced dual channels + `tokio::sync::Mutex` in the NDJSON pipeline with a single bounded buffer pool.
- **Faster Flat/Wide Discovery, Skewed Diff Tails & Setup Fast-Fail (`src/flat_cut.rs`, `src/auto_hints.rs`, `src/startup.rs`, `src/s3/xml.rs`, `src/s3/pool.rs`, `src/s3/client.rs`, `src/hedge.rs`)**:
  - Added single-probe (`max-keys=1`) secondary tail detection in `diff_boundaries_pair_inner` using `DenseRunSizing::proven_miss_key` (catching skewed secondary tails on ≥1M primaries while saving two 1,000-key pages on equal buckets), enabled `wide_prefix_scale_sample` for single-prefix drill-downs at any depth, and propagated `root_start_after` into `depth >= 1` probes.
  - Added an inline SWAR fast path for `<ChecksumAlgorithm>` and accepted literal-quoted `<ETag>"..."</ETag>` in `src/s3/xml.rs`.
  - Generalized `pick_h2_balanced_excluding` when an H2 connection hits `H2_MAX_STREAMS_PER_CONN`, guarded speculative cross-region `HeadBucket` against same-region 400s, and short-circuited `hedge::send_page` immediately on setup errors (`S3Error::is_setup_error()`).

### Fixed
- **Exclusive Output Locking & WAL/Resume Consistency (`src/checkpoint.rs`, `src/app/job.rs`, `src/app/run.rs`, `src/app/mod.rs`)**:
  - Added non-blocking OS advisory directory locking (`DIR/._s3tl.lock`, `DirLock`) acquired before fresh-dir writes and before `--resume` checkpoint/temp cleanup, rejecting concurrent runs on the same `-o DIR` with exit 2 (`usage.output_locked`) and releasing/unlinking after `_result.json` is written.
  - Fixed WAL-to-part durability in `WalCommitter`: opened temp files with write access before `sync_all()`, preserved renamed parts when WAL append/sync is uncertain, and unlinked parts if post-rename `sync_dir` fails before WAL write; cleaned stale `_result.json` in `remove_unaccounted_parts`.
  - Reconciled `result.output`, `result.resume`, `result.stats`, and `result.diff` from the surviving WAL whenever `commit_parts`, `Checkpoint::save`, `write_result_file`, or `Checkpoint::remove` fails or rollback cannot complete; emitted `result.diff` on resumed zero-new-diff runs and suppressed contradictory `refused_heads` warnings when `diff.unverified == 0`.
  - Used `redact_uri_strict` consistently in `SideSpec::describe`, `finished_dataset`, `CheckpointIdentity::differences`, and `s3tl check` so `@` inside an endpoint base path never collides across hosts.
- **Scheduler, Window, Transport, Auth, Checksum & Diagnostics (`src/segment_order.rs`, `src/window.rs`, `src/tasks_s3/reactor.rs`, `src/s3/credentials.rs`, `src/s3/pool.rs`, `src/redact.rs`, `src/checksum.rs`, `src/s3_output.rs`, `src/parquet_v2.rs`, `src/compat_probe.rs`, `src/app/check.rs`)**:
  - Fixed `SegmentOrder::wake_lowest` starvation when a far waiter with a lower key sat ahead of eligible near waiters at `pages ∈ [budget / 2, budget)`.
  - Preserved `Window::w_max` across post-pushback `record_page`/`open_for_heads`, added lock-free `Window::is_backing_off()` to gate asymmetric diff pacing, required empty `pending_children`/`held`/`hints` on reactor completion, and replaced wall-clock `epoch_secs()` heartbeats with monotonic `Instant`.
  - Trimmed leading whitespace before raw-password redaction in `redact_url`, walked `ConnectorError::is_io() | is_timeout()` and avoided arming cooldown on failed expired-credential refreshes in `CredentialsCache`, and fixed `no_proxy_matches` for uppercase `HTTPS://` and `domain:port` suffixes.
  - Confirmed `BlockingStdout` / `NdjsonSink` stats strictly after `write_all` (omitting `top_prefixes` on `finish()` failure), wired explicit `-c` to `DiffOptions::verify_concurrency`, passed `RangeOut::fallback_key` for `equal_only` batches, aligned `checksum.rs` `Kind::Probe` & HTTP status tracking, cancelled sibling `S3Output::commit` retries immediately on first failure, and fixed `Encoding::Rle` / `Uncompressed` metadata in `parquet_v2.rs`.
  - Validated page-2 truncation token presence/progress in `compat_probe`, aligned `diagnostic_for`/`failures_are_setup_errors`/`classify_probe_test` for bare HTTP `408`/`503`/`505` and `MethodNotAllowed`, and fixed env-var typos and sleep-based flake in `tests/s3_mock_integration.rs`.

## [3.3.1] - 2026-12-13

Patch release fixing 25 deep-review findings across checksum-diff resume correctness, Parquet v2 ZSTD memory safety (zero `unsafe`), wide hex-prefix full-budget partitioning and post-alphabet tail discovery, ambient region isolation, credential error source-chain propagation, WAL rollback/totals consistency, and time-bounded throttle recovery.

### Performance
- **Wide Hex/Numeric Prefix Full-Budget Partitioning (`src/auto_hints.rs`, `src/startup.rs`, `src/flat_cut.rs`)**: Added dedicated `partition_wide_prefix_tail_emitting` so wide top-level prefix series (e.g. 65K or 3K hex prefixes) use the full segment budget with fractional span steps instead of being capped at 16/1 cuts by `MIN_SEGMENT_PAGES`, while probing past the scale alphabet ceiling (`RunScale::past_ceiling_key`) in the same parallel RTT to catch post-alphabet tails like `zzz/`, and restricting `scale_sample` to depth 0.
- **Time-Bounded `Window::is_throttled()` (`src/window.rs`)**: Replaced the permanent decrease latch with the adaptive quiet recovery window (`pushed_back_recently_fast(Kind::List)`), preventing asymmetric LAN-vs-WAN diffs from staying permanently pinned to the slow side's window after a transient slowdown.
- **Zero-Probe Guards, Prompt S3 Quit & Sparse Column Pre-Sizing (`src/flat_cut.rs`, `src/tasks_s3/split.rs`, `src/data_map.rs`, `src/parquet_v2.rs`, `src/startup.rs`)**: Short-circuited `discover_high_key` and split probes when `cursor >= end`, skipped encoding buffered pages on `list -o s3://` quit, pre-sized `values` in `encode_sparse_string_column`, and tagged right-primary diff bounds with `!use_right` so `absorb_filtered` never self-filters them.

### Fixed
- **Correctness, Memory Safety & WAL/Resume Durability (`src/data_map.rs`, `src/parquet_v2.rs`, `src/checkpoint.rs`, `src/app/run.rs`, `src/app/job.rs`)**:
  - Called `DiffProgress::finished_batch()` when `diff --compare checksum` settles an entire batch to `verified_equal` (`n == 0`), preventing `resume_after()` lag and duplicate rows on `--resume`.
  - Eliminated undefined behavior in `zstd_compress_into` by compressing directly into `Vec<u8>` via `zstd`'s safe `WriteBuf` implementation (removing all `unsafe` from `src/parquet_v2.rs`).
  - Carried exact `equal_count` lockstep with `DiffProgress::resume_snapshot()` across batches, progress markers, and range transitions, and included buffered `prefix_run.bytes` on mid-run diff WAL rotations so resumed `diff.equal` and `bytes` stay exact.
  - Fixed `list -o DIR --delimiter` mid-run WAL rotations counting folders as `objects` (`folders: 0`), and aligned broken-pipe NDJSON stdout metrics strictly to chunks written.
  - Preserved WAL-referenced part files if `WalCommitter::rollback()` fails to remove/truncate `_checkpoint.wal`, and cleaned up orphaned `._checkpoint.wal.tmp` and `._result.json.tmp` temp files.
  - Kept 2nd-signal force-exit armed during S3 network commits (disarming only during local atomic commits and the 15 s-bounded `abort_all()` cleanup).
- **Auth, Transport, Regions, XML, Checksum & CLI (`src/s3/client.rs`, `src/s3/credentials.rs`, `src/s3/pool.rs`, `src/tasks_s3/sdk_error.rs`, `src/tasks_s3/chain.rs`, `src/checksum.rs`, `src/compat_probe.rs`, `src/app/check.rs`, `src/app/job.rs`)**:
  - Isolated `S3Shared::default_region` to ambient local env/profile config and restricted `aws_config` CLI region hints to AWS-only sides so one side's `--region` (e.g. R2 `auto` or BOS `bj`) never poisons another side or STS endpoints.
  - Walked the full `std::error::Error::source()` chain in `CredentialsCache::refresh` and `refresh_after_rejection` so wrapped `ProviderError`s preserve root causes and transient 5xx/timeout/throttle classification.
  - Tracked per-side `window.mark_answered()` so an unreachable diff side fails fast as `endpoint.unreachable` (exit 3) even after the other side answers.
  - Rejected out-of-alphabet bytes in `RunScale::spans_to`, classified self-closing unexpected XML roots (`<ListBucketResult/>` on `--versions`) as `endpoint.unsupported` (exit 3), mapped malformed local credential/request headers to non-retryable `Credentials`/`InvalidRequest` (exit 3), bypassed HTTP proxy for IPv6 EKS Pod Identity (`fd00:ec2::23`), updated `CompatProbeReport::failures_are_setup_errors`, used `tokio::try_join!` + quit checks in `checksum.rs`, paired `s3tl check` error code/message/recommendation from the same failed test, used `redact_uri_strict` for diff target identity, and rejected empty `--trace ""`.

## [3.3.0] - 2026-12-12

Security, reliability, WAL/S3-output durability, and startup/CPU performance release: IMDS-free local region resolution, O(log K) min-heap `PrefixStats`, wide hex-prefix Page-1 `RunScale` fast path, leaner small-bucket probing, typed HTTP/2 error handling, multi-part S3 output rotation, cumulative `--resume` totals, and 25+ audited bug fixes.

### Performance
- **Zero IMDS Region Startup Stall (`src/s3/client.rs`, `src/core.rs`, `src/app/`)**: Resolved local regions from `--region`, non-blank `AWS_REGION`/`AWS_DEFAULT_REGION`, and `~/.aws/config` before loading `aws-config` with an explicit `Region`, eliminating unconditional ~3–6s IMDS region probes on non-EC2 hosts while keeping AWS `HeadBucket` auto-region discovery intact.
- **O(log K) Min-Heap `PrefixStats` (`src/data_map.rs`)**: Replaced the O(256) linear eviction scan with a 256-slot indexed binary min-heap, eliminating CPU hotspots on buckets with millions of sparse leaf directories.
- **Wide Hex/Numeric Prefix Fast Startup (`src/auto_hints.rs`, `src/flat_cut.rs`, `src/startup.rs`)**: Short-circuited root pagination at Page 1 when `>= 500` CommonPrefixes match a `RunScale` (such as `0000/`..`ffff/`) and handed them to O(1)-RTT `partition_flat_runs_emitting`, added hex alphabet boundary probes to `discover_high_key` (resolving hex characters in 1 RTT/position), raised `FLAT_BISECT_MAX_IN_FLIGHT` from `64` to `512`, and emitted bisection waves incrementally.
- **Leaner Small-Bucket & Multi-Dir Probing (`src/auto_hints.rs`, `src/flat_cut.rs`)**: Restricted dense 43-point sizing to single flat runs (`runs.len() == 1`), skipped `refine_contiguous_tail` when tail budget is 0 or the gap is `<= 2` pages, and capped tail refinement probes at `min(52, span_pages - 1)`.

### Fixed
- **Security & CLI Contract (`src/core.rs`, `src/redact.rs`, `src/tasks_s3/sdk_error.rs`, `src/app/`, `src/trace.rs`, `src/error.rs`)**:
  - Redacted endpoint URL userinfo in `S3TaskContext::new` and connect error messages (`cannot connect to ...`) so passwords never appear in errors, result JSON, stderr, logs, or traces.
  - Added strict RFC 3986 authority-scoped `redact_uri_strict` for checkpoint/resume endpoint identity so endpoints with `@` in base paths never collide with distinct hosts.
  - Replaced panicking `println!`/`eprintln!` in CLI result emission and `StderrTraceWriter` with fallible writes exiting cleanly with code `5` (`output.write_failed`) on `/dev/full` or broken pipes.
  - Hardened `--trace` stdout conflict checks with lexical normalization, `/proc/<pid>/fd/1` inspection, symlink canonicalization, and Unix `(st_dev, st_ino)` comparison against fd 1.
  - Classified TLS certificate/alert handshake errors as non-retryable `endpoint.tls_error` (exit 3) and unexpected XML roots (e.g. `?versions` returning `<ListBucketResult>`) as non-retryable `endpoint.unsupported` (exit 3).
  - Separated credential provider configuration failures (`auth.credentials_error`, exit 3) from transient mid-run credential refresh timeouts/5xx (`net.error`, retryable) and logged mid-run refresh errors.
  - Fixed blank/whitespace `AWS_REGION` from shadowing `AWS_DEFAULT_REGION` / `~/.aws/config`, mapped `InvalidBucketName` in `compat_probe::diagnostic_for`, reported `pagination: "skipped"` in `s3tl check` when exact 3 objects never exercise page 2 (and `"error"` / `compat.pagination_broken` when `max-keys=3` is ignored), and aligned `list` / `list --versions` stuck pagination to `compat.pagination_broken` (exit 3).
- **WAL, Cumulative Stats, Diff Resume & S3 Output (`src/checkpoint.rs`, `src/data_map.rs`, `src/app/run.rs`, `src/s3_output.rs`)**:
  - Tracked cumulative `WalTotals` across WAL commits and `--resume` runs so final `stats.{objects,folders,bytes}` and `diff.*` reflect the complete dataset (while `output.rows` stays per-run).
  - Reversed WAL rollback order to truncate/remove and sync `_checkpoint.wal` *before* deleting part files, verified all WAL-referenced parts exist in `Checkpoint::load`, and made initial WAL creation atomic via `._checkpoint.wal.tmp` + `sync_all` + `rename` + `sync_dir`.
  - Added periodic equal-key progress markers (`EQUAL_PROGRESS_INTERVAL = 4_096`) in range-aligned diff so interrupted sparse/zero-diff `-o DIR` runs persist resumable checkpoints.
  - Disarmed 2nd-Ctrl-C immediate `process::exit` during S3 output commit/abort cleanup, added multi-part S3 output rotation (`DEFAULT_S3_ROTATE_ROWS = 10_000_000`, `S3TL_S3_PART_ROWS`) to avoid the 10,000-part per-object cap, and drained active `UploadPart` tasks before issuing `AbortMultipartUpload` (plus signaling `quit()` before discarding failed diff parts).
- **Parsing, Signing, Partitioning & Maintainability (`src/core.rs`, `src/data_map.rs`, `src/s3/xml.rs`, `src/s3/endpoint.rs`, `src/s3/pool.rs`, `src/auto_hints.rs`, `.github/workflows/release-assets.yml`)**:
  - Rejected leading zeros in multipart ETags (`"-01"` != `"-1"`) and consistently kept part counts `> u16::MAX` raw in `etag_other`.
  - Added 1-row boundary lookahead in `DiffSideStream` so duplicate keys spanning batch boundaries deterministically keep the latest entry.
  - Rejected leading `+` in XML character references (`&#+65;`, `&#x+41;`), normalized custom endpoint base paths for SigV4 (`:`, `+`, `@`, `%xx`), and documented the pre-1970 `last_modified` `NULL` sentinel.
  - Replaced `Debug`-string matching in `send_on_h2`/`send_on_h1` with direct typed `h2::Error` / `std::io::Error` downcasts (fixing the dead `is_io` branch), aligned `extra_need` synthetic cuts to whole pages (`align_extra_cut_pages`), added Rosetta 2 `arch -x86_64` smoke tests to `release-assets.yml`, and expanded unit/integration test coverage for `pick_h2_balanced`, `parquet_v2.rs`, and all fixed edge cases.

## [3.2.0] - 2026-12-07

Transport & auth reliability hardening, CLI UX restoration (`clap` suggestions/color + `-v` millisecond timestamps), hardware-accelerated `aws-lc-rs` crypto consolidation, Parquet v2 & H2/WAN scheduling refinements, and comprehensive edge-case bug fixes across S3, diff, WAL, CLI, and release automation.

### Architecture, UX & Performance
- **Hardware-Accelerated Crypto & UX Restoration (`Cargo.toml`, `src/s3/sigv4.rs`, `src/s3/credentials.rs`)**:
  - Consolidated SigV4 HMAC-SHA256 and payload SHA-256 onto the already-linked `aws-lc-rs` crate (hardware SHA-NI / ARMv8 Crypto, removing duplicate `hmac`/`sha2` crates), borrowed `&DailySigningKey` directly through `ArcSwap` guards, and moved `tokio`'s `fs` feature to `[dev-dependencies]`.
  - Restored `clap` default UX features (`suggestions` + `color`) and `env_logger`'s `humantime` feature so `-v`/`-vv` logs once again emit ISO millisecond timestamps.
- **Hardened `S3TransportHttpClient` & H2 Fan-Out (`src/s3/pool.rs`, `src/s3/client.rs`, `src/s3/xml.rs`)**:
  - Preserved unified `S3TransportHttpClient` (consistent proxy + native TLS roots across `aws-config` and data plane) while bypassing HTTP proxies for AWS link-local metadata endpoints (`169.254.0.0/16` and `fd00:ec2::254`), normalizing `Host`/authority headers, and setting `DEFAULT_AUTH_READ_TIMEOUT = 30s` and `V_USER_AGENT = "s3tl/<CARGO_PKG_VERSION>"`.
  - Added lock-free H2 scale-failure backoff (`AtomicU64`), snapshotted `NO_PROXY`, balanced H2 startup fan-out (`H2_MAX_STREAMS_PER_CONN = 100`, `h2_conn_ready`, `pick_h2_balanced`), and inline leaf fast paths for `Key`/`VersionId`/`IsLatest` in `ListVersionsSink`.
- **Faster Parquet v2 Encoding & Responsive Reactor (`src/parquet_v2.rs`, `src/window.rs`, `src/tasks_s3/reactor.rs`)**:
  - Packed compressed column chunks directly from thread-local `LOCAL_COMPRESS_SCRATCH` (32 MiB cap, freeing `values_raw` before allocating the output chunk) while keeping uncompressed chunks zero-copy (`Bytes::from(values_raw)`), replaced `HashMap` in `Md5DictBuilder` with a 512-slot stack open-addressed table + lazy `indices`, and eliminated stack zeroing in `pack_32_u32`/`pack_32_values` (`+18%` Parquet encode throughput on 1M rows in interleaved `bench_local`, `-2%` to `-16 MiB` lower RSS across WAN/LAN workloads).
  - Added `Window::limit_grew` notification so `flat_reactor_task` wakes immediately when auto-concurrency grows instead of waiting for the 80 ms timer, and cooperative cancellation (`AtomicBool` + `Drop` abort) in `ParallelRowGroups`.

### Fixed
- **S3 Transport, `S3Output` & URL Redaction (`src/s3/pool.rs`, `src/s3/client.rs`, `src/s3_output.rs`, `src/redact.rs`)**:
  - Detected HTTP/2 `GOAWAY`, `REFUSED_STREAM`, `Reset`, and I/O errors cleanly in `send_on_h2`/`send_on_h1`, formatted underlying `hyper::Error::source()` details, added RAII `ColdFlightGuard` in `DnsCache::resolve` so cancelled lookups never wedge single-flight waiters, and computed `header_budget = connect + read` with `.never_connected()` on connect failures.
  - Fixed `S3Output` abort-on-quit stalls and `UploadPart`/`AbortMultipartUpload` races (deferred quit abort with bounded timeout + 404/NoSuchUpload warning suppression, `commit_failed` short-circuit, quit check in `complete()`, precomputed `sha256` on small uploads, `upload_timeout.max(timeout)`, and `spawn_blocking` local discard).
  - Fixed `redact_url` for passwords containing `?`, `:` or `/` before `@host` while preserving path-style email keys.
- **Parquet, Thrift, Core & Data Pipeline (`src/parquet_thrift.rs`, `src/core.rs`, `src/data_map.rs`)**:
  - Rejected overflowing Thrift Compact varints (`shift == 63 && b > 1`) and handled UUID field type `13` when skipping unknown fields.
  - Guarded `SparseStringArena::append` post-extend `u32` bounds, cleared `PAGE_HINT_SORTED` on mutating pushes/commits, marked summary folder rows with `PAGE_HINT_NULL_ETAG`, and early-returned empty `DiffColumnBatch::filter_mask`.
  - Fixed `data_map_task_diff_streaming` to discard corrupt parts on failure, gate `all_parts`/`rows_written` on `output_ok`, surface non-abort local write errors during quit, pinned/enabled `aborted_signal` before checking `is_quit()`, clamped `open_list_parquet` to `2..=6`, and reused zero-alloc `evict_scratch` in `PrefixStats`.
- **Partitioning, Startup & Diff Skew (`src/auto_hints.rs`, `src/startup.rs`, `src/tasks_s3/chain.rs`)**:
  - Anchored contiguous flat-run tail synthesis at `last_hit_pos` and distributed `extra_need` across true interval spans (supporting `extra_need > main_end`).
  - Absorbed final `Done` bounds through `early_state` for consistent cross-side sliver suppression, emitted primary final bounds immediately before running the 1-RTT skewed-secondary tail probe (`probe_tail_run`), and removed a spurious `&& !ended` guard from `CommonPrefixes` collection in `chain.rs`.
- **Error Classification, CLI, `check`, WAL & Observability (`src/error.rs`, `src/app/`, `src/trace.rs`, `src/stats.rs`)**:
  - Added `ErrorKind::BadRequest` (`endpoint.bad_request`, exit `3`, non-retryable) for HTTP `400` / `InvalidArgument` / `BadRequest` / `MalformedXML`, mapped HTTP `405` / `NotSupported` / `MethodNotAllowed` to `NotImplemented`, and mapped `InvalidBucketName` to `NoSuchBucket`.
  - Fixed `s3tl check` to prioritize failing `ListObjectsV2*` over `HeadBucket`, classify retryable errors precisely (`net.throttled` / `net.timeout` / `net.unavailable` / `net.error`), honor `operation_timeout_secs` during credential resolution, and preserve environment/dry-run metadata on early errors.
  - Added short-flag cluster parsing (`-vo -`, `-vo-`, `-vvo -`, `-vc 8`) in `detect_command` / `output_is_stdout`, added quit checks across region/credentials/trace startup, closed the WAL handle before `Checkpoint::save` and pruned unaccounted parts on fresh-run checkpoint removal failure, ignored space/tab-only `AWS_REGION` while still rejecting control characters, logged trace flush errors, and made `HttpStatusCodeTracker` poison-safe.
- **CI, Release Scripts & Docs (`.github/workflows/`, `scripts/`, `docs/`)**:
  - Added workflow `concurrency`, `timeout-minutes`, `Swatinem/rust-cache@v2`, `--locked` release builds, `macos-x86_64` cross-compilation on `macos-15` (verified with `lipo -info`), BSD-portable `scripts/check-release-env.sh`, normalized `macos-*` naming in `scripts/build-release.sh`, and aligned `docs/agent-usage.md` / `docs/tuning.md`.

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
