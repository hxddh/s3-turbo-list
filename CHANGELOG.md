# Changelog

All notable changes to s3tl (formerly s3-turbo-list) are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [2.2.0] - 2026-12-06

### Fixed
- **`-o s3://` late-interrupt safety & output error attribution (`src/core.rs`, `src/data_map.rs`, `src/app/run.rs`)**:
  - Tracked `GlobalState::list_output_complete` so `listing_finished()` is only true when the output pipeline actually finished cleanly without discarding an interrupted S3 part; late Ctrl-C during `list -o s3://` now cleanly aborts and rolls back with exit code 130 instead of falsely committing a truncated dataset with exit code 0.
  - Guarded `inc_output_error()` against quit-cancelled S3 writes and mapped interrupted `open_s3_output` failures to `Failure::interrupted` (exit 130 instead of exit 5).
  - Discarded partial/failed Parquet outputs via `sink.discard()` when `Parquet::close()` errors in `list_output_worker`.
- **Startup discovery, WAL, & diff correctness (`src/tasks_s3/reactor.rs`, `src/checkpoint.rs`, `src/startup.rs`, `src/tasks_s3/split.rs`)**:
  - Extended `hand_over` to split queued `pending_children` (shrinking `child.end` and emitting sub-children in descending order onto `split_tx` after draining `split_rx`) and updated `ListWalTracker::link_children` to shrink parent `end` in `pending_children` when not yet started, preventing lost cuts and duplicate ranges under low `-c`.
  - Anchored `diff --resume` flat fallback on `start_after` when `root_first_key` is absent.
  - Enabled `WakeOn::quit = true` unconditionally and guarded `split_check.tick()` `try_steal_work` with `!ctx.is_quit()` so an idle reactor wakes immediately on Ctrl-C without launching post-quit split probes.
  - Fixed `local_cuts` returning `None` (falling back to probe) instead of `TooShort` when synthetic candidates are empty, and scaled `cut_flat_run` spans by `run.keys / ctx.max_keys`.
- **Direct S3 transport, STS auth, proxy & `s3tl check` reliability (`src/s3/client.rs`, `src/s3/pool.rs`, `src/compat_probe.rs`, `src/app/check.rs`, `src/checksum.rs`, `src/s3/xml.rs`)**:
  - Enabled 1× `refresh_after_expiry` on bodyless `HEAD` HTTP 400/403 responses when STS `session_token` is present.
  - Added `NO_PROXY` / `no_proxy` bypass handling for wildcard `*` and bracketed/canonical IPv6 literals (`[::1]`, `[::1]:port`, `0:0:0:0:0:0:0:1`) in `S3Transport`.
  - Tracked `timed_out` across RFC 8305 Happy Eyeballs `connect_tcp` so connect deadline timeouts return retryable `ConnectTimeout` instead of masking behind an earlier IPv6 `ENETUNREACH`.
  - Restricted `diff --compare checksum` `BUCKET_REFUSALS` (`auth.access_denied` abort) to HTTP 401/403 so SSE-C HTTP 400 objects never false-abort a checksum diff.
  - Classified bodyless HTTP 400 as a setup error in `compat_probe` and prioritized probe failures carrying a parsed `s3_error_code` over bodyless `HeadBucket` for `s3tl check` diagnostics.
  - Pruned closed H2 connections when all P2C candidates are excluded/closed in `OriginPool::pick_h2_excluding`, cleared stale ETag on self-closing `<ETag/>` in `ListVersionsSink`, and retired completed diff range entries in `DiffProgress`.
- **Congestion window & hedging (`src/window.rs`, `src/hedge.rs`, `src/probe.rs`, `src/sdk_error.rs`)**:
  - Decayed `w_max` during multi-step throttle drain bursts so concave CUBIC recovery does not spike back to a stale pre-collapse ceiling.
  - Marked `Window::has_answered()` on answered/service probes so startup probes count as endpoint reachability.
  - Clamped full-window hedge backoff to `RECHECK.min(delay)` instead of overshooting by a full `delay`.

### Performance & Architecture
- **Parquet & Storage Pipeline (`src/utils.rs`, `src/core.rs`, `src/data_map.rs`)**:
  - Replaced intermediate `RecordBatch` assembly with direct column-by-column `encode_list_row_group` / `encode_diff_row_group` encoding, freeing `key` buffers first, moving `create_column_writers` onto the `spawn_blocking` thread, reusing a cached null `StringArray` (`OnceLock`), and using `DiffColumnBatch::hints` bitmasks to skip null-bitmap scans.
  - Tuned Parquet writer properties (`data_page_row_count_limit = row_group_size`, `write_batch_size = 8192`) and tight linear flush buffer reservation (`len + len/8`), shrinking Parquet output size by **32%–60%** across flat, wide, deep, and heavy-diff datasets with lower RSS.
  - Switched `EXTRA_STORAGE_CLASSES` to lock-free `ArcSwap`, eliminated per-eviction heap allocations in `PrefixStats::add_run`, persisted `PrefixRunFolder` across list modes, reused WAL cursor scratch buffers, and dynamically scaled worker-0 Parquet in-flight row groups (`cores.clamp(2, 8)` → `2` when governor adds workers).
- **Diff Pipeline & Turbo NDJSON (`src/data_map.rs`, `src/core.rs`)**:
  - Added `DiffRowSink::for_compare` with lazy `reserve_rows(256)` and conditional checksum tracking, hoisted `strip == (0, 0)` and `ObjectPage::has_fast_md5()` outside the inner merge loop, pinned `abort_fut` once with non-blocking `try_next` draining, and passed `DiffColumnBatch` zero-copy into `RangeOut::send` (+25–40% `bench_local diff` throughput).
  - Upgraded NDJSON serialization with per-second RFC 3339 prefix caching, direct `HEX_PAIRS` MD5 formatting, pre-quoted `KNOWN_STORAGE_CLASS_JSON`, SWAR 8-byte JSON string scanning, and 512 KiB `try_recv()` batch coalescing (+15–20% `bench_local ndjson` throughput).
- **Streaming XML & Direct HTTP/2 + SigV4 Hot Path (`src/s3/xml.rs`, `src/s3/sigv4.rs`, `src/s3/endpoint.rs`, `src/s3/pool.rs`, `src/s3/client.rs`)**:
  - Fused XML leaf scanning into a single-pass SWAR scanner, added a per-second timestamp cache + 24-byte canonical fast path, decoded `<Key>` directly into `ObjectPage::key_buf_mut()`, and deferred `memchr(b'&')` on clean ETags.
  - Switched `OriginPool::h2_conns` to lock-free `ArcSwap`, pre-parsed `Scheme`/`Authority` on `BucketEndpoint`, built `PathAndQuery` + canonical query in a single allocation (`build_path_and_query`), cached per-second `x-amz-date` `HeaderValue`s, formatted `StringToSign` on the stack, and passed borrowed stack header slices directly to H1/H2 senders (eliminating `HeaderMap` clones, H2 `HOST` insert/remove, and H2 URI re-parsing).
- **WAN Startup Discovery & Runtime Splitting (`src/window.rs`, `src/flat_cut.rs`, `src/auto_hints.rs`, `src/tasks_s3/split.rs`, `src/tasks_s3/reactor.rs`)**:
  - Lowered `AUTO_SAMPLES` from `3` to `2` (taking `min` of the first two quiet pages to reject cold-handshake spikes and open WAN auto-concurrency 1 RTT earlier).
  - Added single-RTT ~1.5× dense flat sizing (`size_run_pages_dense`) covering up to ~1B keys in one RTT and replaced Round-2 full grid re-probing with exact interval-midpoint refinement, cutting `flat-5m` startup probes by **~49%** (`1,059 → 545`) and eliminating beat-frequency slivers.
  - Added `SplitRange::from_discovery` so startup discovery segments wait `SPLIT_MIN_PAGES = 4` before runtime split probing (cutting `wide-1k` probes from `2,449 → 1` and wall time by **26%**, and `deep-chain` probes from `584 → 10`), while runtime-split children keep `SPLIT_CHILD_MIN_PAGES = 1` and `SPLIT_MAX_CUTS = 64`.
  - Added single-child deep-chain fast-forward in `discover_with_paged_probe` (**1.82×** faster on 7-level narrow prefix chains), pruned impossible ancestor rungs and probed remaining rungs concurrently in `probe_split_candidate`, and made diff `pending_children` selection O(1) via descending-start ordering.

## [2.1.1] - 2026-12-06

### Fixed
- **HTTP/1.1 `Content-Length: 0`, HTTP/2 timer panic & HTTPS/IPv6/407 proxy hardening (`src/s3/pool.rs`)**:
  - Always set `Content-Length: 0` on empty `POST` and `PUT` requests (`CreateMultipartUpload` and 0-byte `PutObject`), preventing `HTTP 411 Length Required` (`MissingContentLength`) on AWS S3, Ceph RGW, and nginx over HTTP/1.1.
  - Wired `TokioTimer::new()` into `hyper::client::conn::http2::Builder` (`handshake_h2`) so HTTP/2 connections with keep-alive timers never panic (`"You must supply a timer."`).
  - Added a dedicated HTTP/1.1 ALPN TLS config (`tls_h1`) for `https://` proxies, stripped IPv6 brackets (`[::1]` → `::1`) in `parse_proxy_target` / `handshake_tls_with`, and mapped plain HTTP proxy `407 Proxy Authentication Required` to `ProxyConfig` (exit 3).
  - Hardened pool recovery: shared `DnsEntry` refresh state across rotations so `note_failure` never wedges DNS refreshes, demoted timed-out Happy Eyeballs VIPs, allowed pre-send dead pooled connection retries for `POST`, excluded failed H2 connections on `REFUSED_STREAM` retries, and extended single-flight cold dial locking to empty-H2 reconnects.
- **`-o s3://` normal-completion self-abort, commit rollback atomicity & error attribution (`src/data_map.rs`, `src/s3_output.rs`, `src/app/run.rs`, `src/segment_order.rs`)**:
  - Removed erroneous `quit()` calls on normal completion in `data_map.rs` (including summary-only) and introduced `S3Output::enter_commit()` so normal exit (and late interrupts after listing finishes) never abort `S3Output::commit()` or `put_result()` with exit code 5 (`committing ... interrupted`).
  - Preserved `g_state.quit()` on `diff` output write failures and cleared `SegmentOrder`'s orphaned receivers in `close()` so write failures terminate upstream listing promptly without deadlocking.
  - Prevented quit-cancelled `S3PartWriter` errors in `list_output_worker` from incrementing `output_errors` (preserving exit 130 / source setup/retryable exit codes); cleaned up orphaned `.tmp` parts on mid-run WAL rotation failure and skipped `close()` on failed/aborted writers.
  - Tracked `ever_ambiguous` across all retry attempts in `S3Output::retry_call_inner` so rollback always deletes an object whose earlier attempt timed out or lost its connection even if the final attempt failed with `503`/`500`/`403`/`Connect`.
- **Intermittent `diff` out-of-order (`endpoint.inconsistent_listing`), checksum abort corruption & WAL/split races (`src/tasks_s3/split.rs`, `src/tasks_s3/reactor.rs`, `src/tasks_s3/chain.rs`, `src/data_map.rs`, `src/checkpoint.rs`)**:
  - Routed discovery handover cuts through the single FIFO `split_tx` channel under `shaping()` (`apply_cuts_now_into`) so discovery cuts never leapfrog earlier runtime splits and invert `SegmentOrder::insert_after`; made `accept_split_now_into` / `accept_right_split_now_into` update `record_too_short()` atomically under `shaping()`.
  - Checked `writer_aborted()` immediately after `started.settle()` in `diff --compare checksum` so failed or interrupted `HeadObject` batches are never written as false `changed` rows or checkpointed past.
  - Deferred `wal.finish_list_segment` on the reactor abort path until after `probes.shutdown()` and `split_rx` drain (preventing split-child loss on concurrent WAL flushes) and skipped `SegmentOrder::insert_after` on diff abort (preventing debug `parent already sealed` panics).
  - Staged `ListWalTracker` updates on a clone in `WalCommitter::publish_list_part_and_commit` so failed renames or WAL appends never mutate live tracker state; rolled back `_manifest.jsonl` on `Checkpoint::save` failure and unconditionally truncated WAL in `WalCommitter::rollback`.
  - Required strictly monotonic forward `VersionsCursor` movement for retry-budget refunds in `flat_list_run_to_complete` so backward marker resets do not loop indefinitely.
- **WAN `diff` & `wide` prefix performance, RSS, and Parquet size regressions (`src/tasks_s3/split.rs`, `src/startup.rs`, `src/auto_hints.rs`, `src/flat_cut.rs`, `src/window.rs`, `src/config.rs`, `src/utils.rs`)**:
  - Restored `DIFF_RANGES_AHEAD = 1024` and clamped `try_steal_work` to `DIFF_RANGES_AHEAD` in diff mode, removing the 200 ms WAN diff throughput cap and split storms.
  - Restored bounded startup discovery targets (`512` structural / `511` flat), sequential early-return ancestor rung probing, and removed premature RTT-2 sizing-key early emits.
  - Restored `row_group_size = 100_000`, encoded Parquet row groups column-by-column (freeing each `ZSTD_CCtx` before opening the next column to slash concurrent RSS), restored ZSTD compression on `etag_md5`/`left_etag_md5`/`right_etag_md5`, removed `EnabledStatistics::Page` sparse-diff footer bloat, and prioritized parked `page_waiters` in `Window::notify_available`.
- **Endpoint, region, URL redaction & `s3tl check` hardening (`src/s3/endpoint.rs`, `src/app/job.rs`, `src/app/run.rs`, `src/app/check.rs`, `src/compat_probe.rs`, `src/redact.rs`, `src/s3/client.rs`)**:
  - Returned trimmed endpoints from `resolve_endpoint`, fixed `needs_path_style` to trim and split authority on `['/', '?', '#']`, validated `--region` / `AWS_REGION` / `AWS_DEFAULT_REGION` and full `BucketEndpoint::resolve` during planning (consistent exit code 2 in `--dry-run`, `list`, `diff`, and `check` — never `internal.panic`), sanitized `x-amz-bucket-region` and `default_region`, and distinguished `CredsError::Provider` / timeouts from `MissingCredentials` in `s3tl check`.
  - Fixed `redact_url` edge cases for raw passwords containing `/` or `?`+`/` and preserved query URLs containing `@`+`/`.
  - Tightened `compat_probe` pagination verification to reject empty `<NextContinuationToken/>` and endpoints that ignore `continuation-token`, and separated `S3Error::Connect` (`endpoint_unreachable`) from transient `S3Error::Transport` (`transport_failure`).
- **Multipart `POST` `ExpiredToken` refresh, streaming keep-alive XML & strict XML parsing (`src/s3/client.rs`, `src/s3/credentials.rs`, `src/s3/xml.rs`, `src/error.rs`)**:
  - Allowed 1× single-flight credential refresh & re-sign on HTTP 400/403 `ExpiredToken` / `ExpiredTokenException` / `InvalidToken` / `TokenRefreshRequired` for all signed requests including `POST` (`CreateMultipartUpload` / `CompleteMultipartUpload`), while keeping transport retries idempotent-only (except pre-send dead pooled sockets).
  - Streamed HTTP 200 `CompleteMultipartUpload` responses directly through `CompleteMultipartStreamParser` to tolerate arbitrary keep-alive whitespace both before AND after `<?xml ...?>` in O(1) memory, and mapped permanent embedded HTTP 200 `<Error>` codes (`NoSuchUpload`, `InvalidPart`, `EntityTooSmall`, `MalformedXML`) to HTTP 400 instead of retryable 500.
  - Isolated `CredentialsCache::refresh_after_expiry` cooldown from soft background refresh cooldown and guarded `bg_refreshing` with a `Drop` guard.
  - Enforced `depth == 1` root-element checks in `on_empty` for `ListV2Sink`, `ListVersionsSink`, and `UploadIdSink`, and rejected non-whitespace text outside the XML root element (`depth == 0`).
- **Public Parquet compression helpers & macOS CI WAL test stability (`src/utils.rs`, `tests/s3_mock_integration.rs`)**:
  - Aligned `SUPPORTED_COMPRESSION`, `is_supported_compression`, `compression_setting_error`, and `parse_compression` strictly with the compiled codecs (`"uncompressed"`, `"zstd"`) so disabled codecs never reach `parquet` and panic.
  - Raised mock tail-gate timeout from 4 s to 30 s in the two SIGKILL incremental WAL integration tests (still released immediately once mid-run WAL commit is observed).

## [2.1.0] - 2026-12-06

### Fixed
- **Zero-`unsafe` Parquet dictionary encoding & `ObjectPage::append` hints (`src/core.rs`, `src/utils.rs`)**:
  - `ObjectPage::append` now merges `other.page_hints` (and clears `other.page_hints`) plus `zero_md5_rows`, fixing silent corruption in `list --versions -o DIR` where custom storage classes (e.g. `COLDLINE`) and `<DeleteMarker>` NULL columns (`storage_class`, `etag_md5`, `last_modified`) could be corrupted into `""`, all-zero MD5, or epoch `1970-01-01T00:00:00Z`.
  - Removed all `unsafe { DictionaryArray::new_unchecked(...) }` calls in favor of safe checked construction.
- **All-zero 32-hex MD5 ETag sentinel collision (`src/core.rs`, `src/s3/xml.rs`, `src/utils.rs`)**:
  - Tracked valid all-zero single-part MD5 ETags (`"00000000000000000000000000000000"`) via a zero-overhead `SparseRowSet` (`zero_md5_rows`) so they are preserved as non-null 16-byte `[0; 16]` in `etag_md5` instead of colliding with the absent-MD5 sentinel.
- **CompleteMultipartUpload HTTP-200 XML error detection (`src/s3/xml.rs`, `src/s3/client.rs`, `src/s3_output.rs`)**:
  - Replaced literal `b"<Error>"` substring matching with full streaming XML validation (`parse_complete_multipart_xml`), accurately catching namespaced (`<Error xmlns="...">`), prefixed (`<s3:Error>`), truncated, or whitespace-only HTTP 200 assembly responses.
  - Hardened `S3Output` commit/abort: uses 60s `upload_timeout` for `CompleteMultipartUpload`, enforces the 10,000-part limit, drains in-flight part uploads before aborting, cleans up ambiguous commits (`Timeout`/`Transport`/`XmlParse`/`NoSuchUpload` after retry), and bounds `abort_all` to 10s on interrupt.
- **Space-Saving `PrefixStats` heavy-hitter starvation (`src/data_map.rs`)**:
  - Removed the `objects >= min_agg.objects` admission gate that permanently starved large prefixes arriving after 256 small prefixes accumulated `> 1,000` objects; implemented exact Space-Saving admission (`est_objects`) and Cafaro-Tempesta parallel sketch merging.
- **Crash-safe `Checkpoint`, `ManifestWal` & true mid-run incremental WAL commits (`src/checkpoint.rs`, `src/tasks_s3/reactor.rs`, `src/data_map.rs`, `src/app/job.rs`, `src/app/run.rs`)**:
  - Added `WalCommitter` and `ListWalTracker` for genuine mid-run incremental Parquet part rotation and `sync_data()` WAL commits (`_manifest.jsonl`) on long `list -o DIR` and `diff -o DIR` runs (rotating every 2,000,000 rows by default, configurable via `S3TL_WAL_PART_ROWS`), so a hard `SIGKILL` or OOM preserves already-committed parts and `--resume` recovers exact gap-free, duplicate-free remaining ranges.
  - Added monotonic `seq` numbers, propagated WAL write errors instead of silently ignoring them, truncated torn trailing WAL lines before appending, and resolved WAL-vs-JSON precedence so a newer `_manifest.jsonl` commit beats a stale `_checkpoint.json` (never deleting already-committed parts) and a missing/corrupt/0-byte `_checkpoint.json` falls back cleanly to `_manifest.jsonl`.
  - Cleaned up leftover `_checkpoint.json.tmp` in both `remove_unaccounted_parts` and `Checkpoint::remove`.
  - Bumped `CHECKPOINT_SCHEMA` to `s3tl.checkpoint/2` so v2 runs refuse resuming incompatible v1 5-column directories, while keeping idempotent `--resume` compatible with finished v1 `--versions` (`s3tl.list-versions/1`) datasets.
- **Custom endpoint DNS label validation (`src/s3/endpoint.rs`, `src/app/job.rs`)**:
  - `is_virtual_host_compatible_custom` now rejects buckets starting or ending with `'-'` (e.g. `-bad`, `bad-`), falling back cleanly to path-style instead of triggering `rustls` `InvalidDnsNameError`.
  - Validated `--endpoint-url` eagerly via `BucketEndpoint::resolve` returning exit 2 (`usage.invalid_endpoint`) with redacted credentials instead of panicking later; hardened `redact_url` for raw passwords containing `/` or `numeric?a=b@host:port/path`.
- **Prefixed UUID hex detection in `flat_cut::hex_shaped` (`src/flat_cut.rs`)**:
  - Detected exact `8-4-4-4-12` UUID substrings bounded by non-alphanumeric delimiters so date or hex prefixes (`2026-12-06-{uuid}`, `db-{uuid}`, `ca-{uuid}`, `DB-{uuid}`) are never absorbed into UUID length or case checks, preserving full `0..=f` hex splitting even when the first page's leading group is all digits.
- **Direct S3 HTTP/2, HTTP/1.1, DNS, Proxy, Auth & XML hardening (`src/s3/`)**:
  - Fixed HTTP/2 `h2_connecting` dial race (single-flight cold dial + RAII guard + per-origin protocol memory + closed-H2 pruning + idempotent-only retries); removed `.adaptive_window(true)` so 4 MiB / 32 MiB HTTP/2 flow-control windows take effect.
  - Added RFC 8305 Happy Eyeballs staggered parallel TCP connect (250 ms fallback) and OS TCP keep-alive (`30s` idle / `10s` interval via `socket2`) to detect half-open WAN connections promptly.
  - Added single-flight `CredentialsCache::refresh_after_expiry` (with 15 s static-credential cooldown) and transparent 1× re-sign & retry on idempotent requests returning `ExpiredToken` / `InvalidToken` / `TokenRefreshRequired`.
  - Replaced H1 idle pool `Vec` with TTL-evicting `VecDeque`; added single-flight DNS with 15 s refresh backoff and IPv4/IPv6 interleaving; added `https://` proxy TLS support, explicit `ProxyConfig` errors, and exact-byte `CONNECT` header parsing (no TLS over-read).
  - Enforced strict XML closing-tag matching, fixed `]]>` CDATA validation and mid-page `<EncodingType>` double-decoding, spilled `> u16::MAX` multipart ETags verbatim to `etag_other`, and eliminated redundant UTF-8 validation.
- **Diff splitting, `SegmentOrder`, `Window`, WAN startup scaling & `s3tl check` (`src/tasks_s3/`, `src/segment_order.rs`, `src/window.rs`, `src/startup.rs`, `src/auto_hints.rs`, `src/flat_cut.rs`, `src/compat_probe.rs`, `src/app/check.rs`)**:
  - Enabled left-heavy `diff` splitting after the right side finishes, backed off `next_probe_page` when proposed cuts are discarded (preventing 20 ms probe storms), parallelized ancestor split rungs, and fixed `LateBoundaries::merged` dropping same-side Round-2 refinements.
  - Eliminated `SegmentOrder` wake-lowest thrashing for ineligible far waiters, aligned `DIFF_RANGES_AHEAD` with `NEAR_SEGMENTS` (256), and respected `right_window` in `try_steal_work`.
  - Upgraded `Window` to dual-queue `Notify` (`page_freed`/`probe_freed`), dual-epoch rolling `LatencyHist` (preventing P90 tail collapse), monotonic `fetch_max` occupancy tracking, unit-weighted `answered` growth, and uncapped concave post-throttle recovery.
  - Improved WAN startup partitioning: scaled discovery targets dynamically with `window.latency_target()` (ceilings raised to 2048 structural / 1023 flat), emitted real sizing-probe keys immediately after RTT 2, extended narrow deep prefix chains up to depth 8, computed Round-2 scale extent from farthest hit position, and added 500 ms straggler grace cutoff on large BFS waves.
  - Hardened `s3tl check`: fails with `compat.pagination_broken` (exit 3) when `IsTruncated=true` omits `NextContinuationToken` or any `ListObjectsV2` probe fails, classifies codeless HTTP 301/307/308/404/501 setup errors accurately, validates `--trace` on `--dry-run`, handles `SIGINT`/`SIGTERM` cleanly via `tokio::signal`, and adds additive `probe.capabilities.{start_after, versions}` checks in the same 2 RTTs.

### Changed
- **Zero-copy Parquet streaming, memory hygiene & hot-path tuning (`src/core.rs`, `src/utils.rs`, `src/config.rs`, `src/data_map.rs`, `src/trace.rs`, `src/s3_output.rs`, `src/s3/`, `src/error.rs`)**:
  - Eliminated row-group `ObjectPage` concatenation (streaming per-page `RecordBatch`es directly into `ArrowColumnWriter` sorted by first key), raised default row group size to 256,000 rows, disabled compression on random `etag_md5` columns, enabled page-level statistics and `SortingColumn` metadata for `diff`, dropped redundant `DiffColumnBatch::side_mask`, and hoisted a tight synchronous merge loop inside `merge_diff_streams`.
  - Switched `CredentialsCache` to `ArcSwapOption` with stale-while-revalidate refresh and redacted `Debug`; cached pre-initialized `HmacSha256` in `SigV4Signer`; added compile-time sorted canonical query fast path; offloaded `>= 256 KiB` SHA-256 hashing to `spawn_blocking`.
  - Collapsed `GlobalState`'s 17 `Arc` fields into a single `Arc<RunState>`, propagated typed `ErrorKind` end-to-end (removing dead v1 SDK error helpers), eliminated `Box::leak` in `EXTRA_STORAGE_CLASSES` via `Arc<str>` + `Cow<'static, str>`, moved `jitter_u64` to thread-local PRNG, moved `JsonlTraceWriter` disk writes off Tokio workers onto a dedicated flushed writer thread, and wired run quit cancellation into `S3Output` so `Ctrl-C` aborts in-flight `-o s3://` uploads promptly while still running bounded cleanup.
- **Leaner release binary (`Cargo.toml`, `src/mon.rs`, `src/app/run.rs`)**:
  - Trimmed unused Parquet codecs (`brotli`, `flate2`, `lz4_flex`, `snap`), `env_logger/humantime`, `ctrlc` (replaced with `tokio::signal`), and production `hex`; enabled full LTO for release builds while preserving the full `aws-config` credential chain; silenced idle 100 ms `mon_task` wakeups at default verbosity.
- **Documentation (`README.md`, `docs/agent-usage.md`)**:
  - Synchronized Parquet v2 column schemas (`s3tl.list/2`, `s3tl.list-versions/2`, `s3tl.diff/2`), `s3tl.checkpoint/2`, `_manifest.jsonl`, `compat.pagination_broken`, and `probe.capabilities`.

## [2.0.0] - 2026-12-06

### Changed
- **Direct S3 protocol stack (`src/s3/`)**: removed `aws-sdk-s3` from production
  dependencies (kept only in `[dev-dependencies]` for differential parity tests)
  while retaining `aws-config` for the full AWS credential chain. Added
  cached SigV4 `SigningKey` + `ArcSwap` credentials, a shared rustls + ALPN
  HTTP/2 and HTTP/1.1 multi-shard connection pool with cached multi-IP DNS
  rotation, and a single-pass streaming XML parser (SWAR 8-byte ASCII fast
  path, zero-copy inline leaf extraction, XML 1.1 control-ref and leap-second
  parity). Release binary size reduced by ~10.7%.
- **Full-SoA columnar data model & Parquet v2 (`src/core.rs`, `src/utils.rs`,
  `src/data_map.rs`)**: replaced AoS `ObjectProps` arrays with Arrow-native
  columnar `ObjectPage` and `DiffColumnBatch`, zero-builder `PARQUET_2_0`
  (`DELTA_BYTE_ARRAY`/`DELTA_BINARY_PACKED` + `zstd(1)`), bounded Space-Saving
  `PrefixStats`, `DirectLocalFileWriter`, single-RTT `PutObject` fast path for
  small S3 parts, segment-affinity Parquet writer routing, zero-copy
  `emit_ranges`, and multi-core `AsyncParquetOutput` for `diff` (2.0× faster
  `diff-heavy`, 15%–42% smaller Parquet files).
- **Lock-free adaptive window & faster partitioning (`src/window.rs`,
  `src/flat_cut.rs`, `src/auto_hints.rs`, `src/tasks_s3/`)**: rewrote `Window`
  with lock-free atomic CAS permits, stack-allocated O(1) log-linear
  `LatencyHist`, CUBIC-inspired recovery, and censored-latency tracking for
  hedged requests; added lock-free xorshift64* retry/throttle jitter;
  consolidated `SegmentControl`'s 5 cold mutexes and added `apply_cuts_now` so
  startup boundaries are never dropped by an in-flight runtime probe; tightened
  flat-run sizing from 4× to 2× steps (cutting startup probes by 30%–40% and
  eliminating the second scale round); streamed `refine_flat_leaves` cuts early
  and deduplicated shifted interleaved flat boundaries in
  `LateBoundaries::merged`; added event-driven work stealing.
- **Concurrent `s3tl check` (`src/compat_probe.rs`)**: executes `HeadBucket`,
  `ListObjectsV2 (max-keys=1)`, `ListObjectsV2 with delimiter`, and pagination
  page 1 concurrently via `tokio::join!` (5 RTTs → 2 RTTs, ~2.4× faster).
- **Zero run globals & exhaustive error typing (`src/window.rs`, `src/probe.rs`,
  `src/core.rs`, `src/error.rs`, `src/app/`)**: eliminated process-global
  `probe::TRACE`, `window::OPENED`, and the `TaskRendezvous` startup barrier;
  introduced exhaustive `#[repr(u8)] ErrorKind` replacing wildcard `u8` errno
  matching.

### Added
- **Crash-safe append-only WAL (`src/checkpoint.rs`, `_manifest.jsonl`)**:
  durable newline-delimited WAL backing `_checkpoint.json` with torn-line
  tolerance and automatic orphan `.tmp` cleanup so `--resume` recovers cleanly
  even after `SIGKILL` or OOM. See
  `docs/validation-results/v2-clean-slate-rewrite-20261206.md`.

## [1.14.0] - 2026-12-06

### Changed
- **Shared SDK HTTP client & multi-shard HTTP/2 pooling** (`src/http_client.rs`):
  all S3 clients in a run (region discovery, startup probes, listing, diff,
  checksum HEADs, and `S3Output`) now share one `SharedHttpClient` with a
  30s round-robin multi-IP DNS cache (`CachedDnsResolver`) and adaptive
  multi-shard pooling (`ShardedConnector`, 1–16 shards with single-flight
  per-shard warmup to avoid cold-shard TLS handshake storms while unlocking
  parallel TCP/HTTP/2 streams beyond single-connection `MAX_CONCURRENT_STREAMS`).
- **Columnar key-arena `ObjectPage` (pragmatic SoA)** (`src/core.rs`,
  `src/list_page.rs`, `src/tasks_s3/chain.rs`, `src/data_map.rs`,
  `src/utils.rs`): replaces `Vec<(ObjectKey, ObjectProps)>` across the listing
  and diff pipeline with one contiguous UTF-8 key arena + `u32` offsets paired
  with `Vec<ObjectProps>`, cutting per-page heap allocations from ~1,001 to 3,
  vectorizing whole-page `encoding-type=url` fast-path checks, and enabling
  zero-allocation equal-key comparison in `DiffSideStream`.
- **Parquet, XML, NDJSON, and scheduler hot paths**:
  - Parquet disables dictionary encoding globally except on low-cardinality
    `storage_class` and `status`, pre-allocates full row groups, and encodes
    all layouts (`List`, `ListVersions`, `Diff`) via `ParallelRowGroups` on
    `spawn_blocking` (reducing 1M-row Parquet size by 38%–50%).
  - `list` without `-o` uses `FastContentsInterceptor::summary` to skip
    parsing unused metadata fields; `probe::versions_page` uses
    `FastContentsInterceptor::versions`; `list_page` adds a page-local
    `YYYY-MM-DD` date cache and speculative tag matching.
  - `data_map` fuses `PrefixStats` accounting into parallel `list_output_worker`
    tasks; NDJSON uses a 256 KiB buffer, `DatePrefixCache`, and branchless
    string escaping.
  - `hedge::send_page` uses a zero-heap-allocation stack-pinned fast path;
    Depth-0 startup discovery streams page-1 `CommonPrefixes` immediately;
    `refine_flat_leaves` and `bisect_tails` run concurrently; `SegmentOrder`
    uses `foldhash` and O(1)-first budget checks.
- **Diff & checksum performance**:
  - `diff` now supports right-side runtime splitting when the left side has
    finished while the right side still has a long tail.
  - `list_page` captures `<ChecksumAlgorithm>` bits in `ObjectProps::vflags`
    (zero extra memory) so `diff --compare checksum` skips `HeadObject` pairs
    with disjoint known algorithms, and `checksum::settle` continues past a
    mismatched `COMPOSITE` checksum to check remaining `FULL_OBJECT` ones.
- **Benchmarks**: `examples/bench_local.rs` now uses `MiMalloc`, 8 MiB
  `BufWriter`, `ObjectPage`, and a production `RangeOrder` `diff-heavy`
  scenario (50% changed across 8 ranges). See
  `docs/validation-results/shared-http-soa-and-reliability-20261205.md`.

### Fixed
- **Hedged probe race (`ParsedPageSlot`)**: `auto_hints` and runtime split
  probes now allocate an isolated `ParsedPageSlot` per attempt via
  `probe::send_with`, preventing a hedged attempt from clearing the winning
  attempt's parsed rows.
- **`S3Output` resilience**: added retry/backoff (`new_with_retry`), scaled
  upload timeouts, a global 16-slot upload semaphore (256 MiB cap), parallel
  `commit`/`abort_all`/`unpublish`, and orphan cleanup on uncertain
  `CompleteMultipartUpload`.
- **Reliability & edge-case fixes**: overflow-safe `mul_div_u128` in
  `RunScale::at_fraction`; `redact_url` handling of raw passwords containing
  `?`/`#`; bare HTTP 503 throttling classification and timeout classification
  in `probe`/`chain`; multi-page root `last_key` preservation in `auto_hints`;
  `Window::acquire` lost-wakeup race and AIMD `+1` wake-up stampede;
  `SegmentControl` `Acquire`/`Release` memory ordering; `compat_probe`
  per-request timeout and pre-write pagination trace annotation; `diff --resume`
  starting startup discovery after the checkpoint key; `Checkpoint::remove`
  rollback syncing `result.output.files`; `list -o -` panic output routing to
  stderr.

## [1.13.0] - 2026-12-05

### Added
- `diff --resume`: a `diff -o DIR` that is interrupted, or fails on the
  network or its setup (exit 4 or 3) after comparing something, commits
  the rows it wrote and saves a checkpoint holding the key it compared up
  to (every key before it was listed on both sides and, if it differs,
  written). The same command with `--resume` compares the rest into the
  next part: the parts in index order hold every differing key once, in key
  order. A diff checkpoint also records the target (bucket, prefix,
  endpoint) and `--compare`; resuming with another is
  `usage.checkpoint_mismatch`. The result's `resume` is now set for a diff
  into a local directory. A stopped diff's `diff` counts cover the rows it
  wrote (`equal` is 0).

### Changed
- `diff` lists range by range: each key range is listed on both sides at
  once, cut on both sides at the same key (where either side has
  structure, and at runtime), and compared as soon as both halves arrive.
  Only the differing rows wait for the writer in key order, within an
  output budget of about 2M rows. Output (one key-ordered part per run) is
  unchanged. On the local mock (medians, 1.12 to 1.13): 5M keys at 200 ms
  6.5 s to 4.8 s; at 30 ms 5.0 s to 3.2 s and peak memory 793 MB to
  320 MB; with `-o` 6.0 s to 3.3 s (799 MB to 318 MB); 1M keys at 200 ms
  2.8 s to 2.3 s. A rate-limited right side, a slow tail and 1M keys under
  20 directories are within noise, with 30-50% less memory.
- Known trade-off: where nearly every key differs, the diff is bound by its
  one writer, and ranges waiting for it hold about four pages a side. 5M
  differing keys with `-o`: at 30 ms 6.1 s to 5.5 s (1.1 GB to 1.3 GB); at
  200 ms 6.6 s to 7.0 s, peaking at 1.8 GB instead of 1.1 GB (bounded by the
  ranges running, not by the bucket).
- Both sides of a diff size startup discovery like a list run (the window
  the first pages' latency opens), not the default 99 cuts.
- New error codes: `endpoint.unsupported` (HTTP 501/505, `NotImplemented`,
  e.g. `--versions` on an endpoint without ListObjectVersions), exit 3, was
  `net.error` (exit 4, retryable); `config.clock_skew`
  (`RequestTimeTooSkewed`), exit 3, was `auth.access_denied`.
- The emptiness check of an `-o s3://` output classifies its error like a
  listing: a missing output bucket is `config.no_such_bucket`, refused
  credentials `auth.*`, a timeout `net.timeout` (all were
  `output.write_failed`).

### Fixed
- A runtime split probe could shrink a segment's range and send its
  children only after the segment had finished and been joined: the
  reactor completed the listing and the keys past the cut were missing
  from a successful run (a diff reported them as differences). The
  children are now queued before the segment can finish.
- `_result.json` of a finished local dataset is written before the
  checkpoint is removed; a run that cannot write it takes its parts back.
  The checkpoint lists the parts it accounts for, and a resume removes a
  part outside it (renamed into place by a run killed before it saved its
  checkpoint) instead of listing its keys twice. The checkpoint stores its
  endpoint redacted (credentials in the URL were written to the dataset);
  older checkpoints still resume.
- A chain whose continuation tokens cycle over empty pages fails the run
  instead of paging forever.
- `--versions`: a failed request inside a key with many versions resumes
  inside that key (key and version markers kept), so a hot key survives
  intermittent errors instead of restarting it and failing.
- `check --trace /dev/stdout` is refused with `usage.invalid_trace`, as for
  `list` and `diff`; a command line the parser rejects with `-o -` writes
  its result to the last line of stderr, keeping stdout rows only.

Validated on the local mock only (no real endpoint). See
`docs/validation-results/range-aligned-diff-20261205.md`.

## [1.12.0] - 2026-12-05

### Changed
- `diff -o`: the diff part's row groups are encoded up to four at once (one
  per core) and appended in key order, instead of by one encoder. The part,
  its order and the commit contract are unchanged. 5M differing rows on the
  local mock: 3.7 s to 3.1 s at 0 ms, 5.8 s to 4.8 s at 30 ms; peak memory
  about 180 MB higher.
- Startup sizes a flat run up to 16,384 pages in its first probe round, so
  a run of 4-16M keys no longer pays a second round trip to learn it ends
  before that (one more probe per run). A 5M-key diff at 200 ms: 6.3 s to
  5.9 s.
- A second startup cut round probes a quarter more candidates than cuts
  instead of twice as many: it already knows the run's extent.
- Parquet output no longer writes min/max statistics for the ETag and
  version id columns: random hashes give a reader nothing to prune by.
  About 3% less CPU (5M keys at 0 ms with `-o`: 1.46 s to 1.39 s). Key
  statistics stay.
- List output writers that stay busy now double each 250 ms instead of
  growing by one: 32 cores filled in 1.25 s instead of 7.75 s. (Neutral on
  the four-core test host.)

### Fixed
- Without `-c`, a host whose window opens past 1,024 slots' worth of
  latency (six cores at 200 ms) asked startup for 1,023 cuts. A probe round
  returns at most about 512, so the round was voided and startup fell back
  to bisection: 26 round trips for 5M keys, the last cut at 80% of the
  run. The round is now judged by what it can return: 3 round trips, past
  99%. 5M keys at 300 ms on four cores (the same case): 4.86 s to 4.21 s.
- The hex reading of UUID-like keys (1.11) looked at the keys' whole text:
  decimal keys after hex-looking text (`ca-0000000123`, `feed-...`) were
  read as hex, and UUIDs after other text (`event-{uuid}`) were not. It now
  reads the token where the keys differ: hex when that group has a letter
  or the token is laid out as a UUID. `part-00000-c000`-style names stay
  decimal.

See `docs/validation-results/startup-hex-and-diff-output-20261205.md`.

## [1.11.0] - 2026-12-04

### Changed
- Without `-c`, a flat listing's startup cuts follow the window its first
  pages' latency opens (up to 1,023 cuts) instead of the default 99: at
  200 ms the window held about 800 requests while startup gave 99
  segments, and runtime splitting took seconds to fill it. On the local
  mock: 1M keys at 200 ms 2.44 s to 1.77 s, at 30 ms 0.62 s to 0.53 s,
  with jitter 1.79 s to 1.40 s; 5M keys and diff within noise (diff sides
  keep 99, bounded by their page budget). About 6% more requests at 5M.
- Startup sizes flat runs with up to 512 probes in flight (256 did), so a
  512-candidate round takes one round trip, and hands a run's first-round
  cuts to the listing before a second round starts.

### Fixed
- Startup cut a run into more than 256 pieces only up to the first 4,096
  pages' worth of its estimated reach, leaving the rest (18% of a 5M-key
  run) to one segment: the second round's reach assumed two candidates a
  cut where a round is capped at 512. It now uses the real candidate count,
  and keeps a second round only when it covers what the first did.
- Startup read UUID and other hex keys over the letters the first and last
  keys happened to use (`0-9a-c`, say), so cuts stopped short of keys
  starting `d`-`f`: across seeds the last startup cut landed between 60%
  and 99% of a 20M or 100M UUID bucket, the rest one segment. Hex-shaped
  keys are now read over the whole hex alphabet; the last cut lands past
  99%. 20M UUID keys at 200 ms: 11.9-16.7 s to 9.4-9.6 s, with 304-350
  probes instead of 594-1,876.
- `diff`: a failed local write waited for the merge to finish reading a
  slow or stalled side before the run failed, and a stopping run (Ctrl-C,
  SIGTERM) waited for a write in progress, also with
  `--compare checksum`. Both now stop at once.
- The request window woke one waiter per release even when the latency
  cap had just risen by hundreds of slots, and none when a waiter took a
  slot with more still free; the rest waited for the 50 ms recheck. (No
  run measured faster: hardening.)

See `docs/validation-results/boundaries-and-startup-sizing-20261204.md`.

## [1.10.0] - 2026-12-04

### Changed
- A high-latency diff keeps far more requests in flight: the 256 segments a
  side starts ahead of the merge now share its whole page budget (64 did),
  and a segment too short to cut no longer holds a runtime-split place
  every round. A 5M-key diff at 200 ms takes about 7 s instead of 11 on the
  local mock (1M keys: 2.9 s to 2.5 s); peak memory rises to 800-900 MB,
  within the documented 2,048 pages a side.
- Startup sizes flat runs longer than 16,384 pages in one more probe round
  (up to about a million pages): for a 100M-key bucket it cut only the
  first 16M keys and left the rest as one segment for runtime splitting.
  100M flat keys at 200 ms: 35-38 s to about 29 s, 5% fewer requests.
- `list --versions` reads quoted ETags in place, as ListObjectsV2 rows do.

### Fixed
- `diff --compare checksum`: a failed write, or a run stopping, left
  verifications already started running (their HeadObject requests too),
  and a verification stage waiting for a slot went on starting the rest of
  its batch (up to 8,192 HEADs) before the run could end. They are now
  cancelled, and nothing more starts.
- Without `-c`, the first HeadObject opens its side's request window even
  when pages fill it, and wakes the requests waiting for a slot at once
  (they took the new slots one 50 ms recheck at a time).
- A diff segment whose batch could not be delivered (a run already
  stopping) kept its page of the budget counted.

See `docs/validation-results/boundaries-and-diff-concurrency-20261204.md`.

## [1.9.0] - 2026-12-04

### Changed
- `diff --compare checksum` verifies pairs 2.3-5.5x faster on the local
  mock (100k pairs: 26 s to 9.6 s at 20 ms, 29 s to 13 s at 100 ms, 57 s to
  10 s with 0.5% of HEADs 2 s late):
  - each pair is verified as a task of its own, so a HeadObject's client
    work runs on every core (1.8 ran every verification on one task);
  - verifications start in key order up to 8 batches ahead of the batch
    being written, instead of one batch of 8,192 rows at a time: a slow pair
    holds back the writing of its batch, not the pairs after it;
  - without `-c`, a side's first HeadObject opens its request window to the
    automatic ceiling (1,024); the cap sized from page latency held HEADs to
    about 100 a side. The window still shrinks when the endpoint pushes back;
  - slow HeadObject requests are hedged like listing pages, by HEAD
    latencies and within a budget of their own; `stats.hedged` counts them.
  Peak memory rises by about 50-100 MB at 100k pairs.
- A diff side's finished segments no longer take a place among the 64
  segments that share the whole page budget, nor among the 256 a side starts
  ahead of the merge: short segments that finished kept the next ones from
  starting. A 5M-key diff at 200 ms takes about 13 s instead of 17 s, with
  the same requests and memory.

- `list --versions` parses ListObjectVersions pages with the fast path
  ListObjectsV2 pages use (one pass over the response bytes, per-page
  fallback to the SDK): 1M keys of 5 versions each list in 1.4 s instead of
  6.2 s on the local mock, at a fifth of the client CPU. Rows are identical.
- A listing's statistics fold compares prefix lengths before their bytes:
  about 14% less client CPU on a flat 5M-key listing at 0 ms.

### Fixed
- A diff segment whose task was dropped while waiting for a page stayed
  queued as the lowest waiter: pages given back went to it. Only an aborted
  task could do this (never seen in a run).

See `docs/validation-results/checksum-cores-and-finished-segments-20261204.md`
and `docs/validation-results/versions-parser-and-startup-20261204.md`.

## [1.8.0] - 2026-11-30

### Changed
- A diff side lists ahead of the merge within one page budget instead of
  fixed buffers: at most 2,048 pages a side requested and not yet merged
  (the segment the merge reads aside). A segment takes a page before each
  request and the merge gives it back as it reads the rows. Pages go where
  the merge reads next — its own segment never waits, the 64 segments after
  it share the whole budget, the rest half of it, lowest key first — and a
  side starts segments within 256 of the merge. The per-side cap of 64
  segments listing at once is gone (the request window and `-c` bound the
  requests). Before, each segment buffered up to 8 pages and a side started
  segments within 128 of the merge: segments far ahead filled their buffers
  and held that reach while the ones the merge needed next waited (a 5M-key
  diff at 200 ms buffered 2,400 pages a side with 18-64 requests in flight).
  That diff now takes about 14 s instead of 36 s, with less memory; see
  `docs/validation-results/diff-page-budget-20261130.md`.
- `-v` logs how long the merge waited for each side's listing.

### Fixed
- A diff side stopped splitting at runtime while any split child waited
  beyond the merge's reach: the segment the merge read, never cut, then
  listed one page per round trip. Only children that may start now hold
  splits back.

## [1.7.1] - 2026-11-29

### Fixed
- `diff --compare checksum` with credentials that list a bucket but read no
  object (no `s3:GetObject`) exited 0 with every pair unverified, though the
  docs said it fails. A side whose HeadObject is refused for 32 objects and
  allowed for none now fails the run with `auth.access_denied`; objects
  refused among readable ones still leave their pairs unverified, counted in
  a warning.
- The one-key listing that checks a refused HeadObject cleared the refusal
  when it was itself throttled, failed or timed out, and kept that answer
  for 2 s: expired credentials could pass with exit 0. It is now retried
  like a HEAD and fails the run if it never settles; only a definite answer
  is kept. Concurrent refusals share the check in flight instead of each
  sending one.
- HeadObject requests were counted in `stats.requests` and fed the listing's
  page latency (request timeout, hedge delay, automatic cap) and hedge
  budget. They still take a slot of the side's window (`-c`, throttling),
  but count in the new `stats.head_requests` and set none of those.
- A hedged page that used its hedge dropped the other request's answer: a
  throttle there was not counted in `stats.throttled` or traced. Such
  answers are now recorded like any request's; when every request fails,
  the most decisive error (a setup error over a transient one) is the
  page's, not the earliest.
- A later hedge of a request checked only a 1 s quiet period after the
  endpoint pushed back, where the first hedge waits 20 median latencies.
  Both now keep the same one.
- Partitioning probes recognized four throttle codes only: a 429, a bare
  503 or another throttle code (`Throttling`, `SlowDownException`,
  `TooManyRequestsException`, `BandwidthLimitExceeded`) read as an answer
  (widening the window), was not retried or counted, and was traced with
  status 0. Pages, probes and HeadObject now share one rule
  (`error::is_throttle_response`); probe trace events carry the real HTTP
  status, and throttled probes count in `stats.throttled`. The added codes
  also classify listing errors as `net.throttled`.

### Added
- `stats.head_requests`.

## [1.7.0] - 2026-11-29

### Performance
- **Slow requests are hedged.** A listing page or partitioning probe still
  unanswered past the side's hedge delay (the larger of four median and two
  90th-percentile recent page latencies, at least 100 ms) is sent once more,
  and the first answer is used; at most two hedges a request. Only outliers
  are hedged (the delay rises when every page slows), nothing while the
  endpoint pushes back, only into a free window slot, and within 4 + 5% of
  the side's requests. A few pages an endpoint serves seconds late no longer
  set the length of the run. Local mock, 1% of requests 6 s late: 1M keys
  7.88 s → 1.43 s, 1M in 20 directories 8.32 s → 1.40 s, a diff of 1M
  8.05 s → 2.02 s; 0.1% late over 5M keys 9.29 s → 3.80 s. Other scenarios
  unchanged within noise; hedges outside slow tails are 0-1.4% of requests,
  and none while an endpoint throttles.
- `diff --compare checksum`: HeadObject takes a slot of its side's request
  window instead of a fixed 32 a side, so it runs at the window's
  concurrency (raised by latency without `-c`). 20,000 changed pairs:
  13.9 s → 5.5 s at 20 ms, 64.6 s → 6.5 s at 100 ms.

### Fixed
- `diff --compare checksum` ignored `-c` (32 HeadObject requests a side
  whatever it said), and a throttled HEAD did not slow the side.
- `diff --compare checksum` failed the whole diff when one object refused
  HeadObject (1.6.1), and passed silently over credentials that expired
  mid-run. A bare 400/403 is now checked with a one-key listing of the side:
  credentials that can no longer list fail the run with the listing's error
  code (e.g. `auth.expired_token`); otherwise the object alone was refused,
  its pair stays unverified, and a warning counts such objects.
- `list --versions`: runtime split probes sized ranges in keys against a
  page counted in versions, leaving segments of many-version keys uncut; a
  version marker handed out twice for one key (markers alternating) looped
  forever and now fails the attempt like a repeated token.

### Added
- `stats.hedged`, and `"hedged": true` on the trace event of a hedged page.

Tried and dropped: skipping refinement probes while an endpoint throttles
halved a rate-limited tree's requests but not its time (too few segments
without them). Details in
`docs/validation-results/hedged-requests-and-checksum-window-20261129.md`.

## [1.6.1] - 2026-11-28

### Fixed
- A `--resume` that failed again before listing anything (exit 3 or 4)
  reported `resume.checkpoint: null` and no `--resume` hint, though the
  checkpoint it started from was still in the directory: a caller following
  the recipe started over and hit `usage.output_not_empty`. The result now
  names the checkpoint left, with its ranges and the hint.
- A `--delimiter` listing that failed after listing only folder rows
  discarded them; it now keeps them with a checkpoint, as objects are kept.
- `--resume` replayed a finished dataset of another listing: a
  `--delimiter` listing for a recursive resume (or the reverse). It now
  replays only the same listing (bucket, prefix, endpoint, delimiter,
  `--versions`) and otherwise fails with `usage.no_checkpoint` naming what
  differs. The result's `source` gains `delimiter` (list runs) for this; a
  1.6.0 result is replayed only when it proves a recursive listing (not
  resumed, no folder rows).
- `--resume --dry-run` of a finished dataset returned the stored result
  instead of a plan; a dry run now always plans (`plan.already_complete`).
- `list --versions`: a truncated ListObjectVersions page that repeated (or
  moved back) its markers was requested forever, re-holding its versions;
  it now fails the attempt like a repeated ListObjectsV2 token, so the retry
  budget decides.
- `list --versions` partitioning probes read ListObjectVersions: a
  namespace of deleted keys (only delete markers left), empty to
  ListObjectsV2, listed as one segment. Its segments report split parents,
  feed runtime cuts from their pages, and emit
  `ListObjectVersionsSegmentSummary` trace events.
- A diff's right-side startup discovery used the left side's addressing
  style (e.g. path-style for a virtual-hosted right endpoint).
- `diff --compare checksum`: HeadObject was tried once and any error,
  throttling included, left the pair `unverified` (counted `changed`). It is
  now retried with backoff and counted in `stats.throttled` /
  `stats.timeouts`; a refusal of the setup (e.g. no `s3:GetObject`) or a
  HeadObject that keeps failing fails the run with its error. An object gone
  since it was listed stays `unverified`.
- A diff side with nothing running and segments waiting for the merge
  spun its event loop until the merge moved; it now waits for it.

## [1.6.0] - 2026-11-19

### Performance
- **A large diff no longer degrades to one page per round trip.** A
  segment whose buffer is full hands the rest of its range to a child and
  ends; segments waiting for the merge free their concurrency slot; a side
  starts segments within 128 of the merge (1,024 pages buffered, as before)
  and cuts the lowest first. 5M keys per side: 57 s → 6.4 s at 30 ms,
  391 s → 35 s at 200 ms; 1M at 200 ms: 7.5 s → 4.3 s.
- **The default concurrency follows the endpoint's latency.** Without `-c`,
  a side starts at 100 and raises its cap to what keeps the client busy at
  the latency of its first quiet pages (1,000 pages a second a core times
  the latency, up to 1,024). 5M keys at 200 ms: 11.3 s → 3.3 s; at 30 ms and
  below it stays near 100-130. `-c` still sets a fixed cap.
- **Runtime cuts of a flat run are read off the segment's own pages**, with
  no probe and no round trip, when its range ends inside the run.

### Changed
- `endpoint.unreachable` (exit 3): a refused connection or a host that does
  not resolve before the endpoint ever answered fails at once (it retried
  for three minutes as `net.error`). Error messages carry the innermost
  cause, not the SDK's Debug dump, and every `net.*` and `usage.*` error has
  a hint.
- A `list -o DIR` run that fails on the network or its setup (exit 4 or 3)
  after listing something keeps its parts and a checkpoint, like an
  interrupt; rerun with `--resume`. (A failed run used to leave nothing.)
- `--resume` of a dataset that already finished reports its `_result.json`
  and exits 0 (was `usage.no_checkpoint`).
- Checkpoint endpoints compare without case, default port or trailing
  slash; a mismatch names both values.
- `check` fails without credentials (`auth.missing_credentials`) and when
  every ListObjectsV2 test fails; its result fills `source`.
- `--trace` is checked before the run and in `--dry-run`; stdout is refused
  (`usage.invalid_trace`). Probe trace events omit placeholder fields.
- A diff side runs up to 64 segments at once (was 32). A diff whose right
  side is rate-limited now lists that side as a listing would (2.0 s for the
  benchmark's, was 1.5 s, when 32 happened to sit just under its limit).

### Fixed
- A split probe answering while a run quit could leave a child range out
  of the checkpoint; a probe answering after its segment finished could add
  an empty child (in a diff, after a segment the merge had passed).
- With `--max-keys`, the "one page holds the rest" rule used the probe's
  page size and left segments unsplit.

## [1.5.0] - 2026-11-18

### Changed
- **One request window per side.** A diff's two sides no longer share one
  window: an endpoint that throttles slows only its own side (a diff whose
  right side is rate-limited went from 2.6 s to 1.55 s on the local mock).
  `-c` caps each side's window.
- **Startup partitioning reaches the listing round by round.** The root
  probe's CommonPrefixes become segments a round trip in, instead of after
  the flat runs under them are sized and cut.
- **Fewer partitioning probes.** Startup cuts take two candidates per cut
  (was four), with a second round over the run's measured extent only when
  the first falls short; a throttled probe is retried after 100 ms (was
  500 ms). A rate-limited endpoint (1,000 requests/s) is listed in about
  1.5 s (was 2.0-2.1 s) at the default and at `-c 256`; one that queues
  instead of throttling, in 1.4-1.9 s (was 1.6-2.2 s).
- **Runtime splits stay inside the run they cut.** A flat run (a directory,
  or a flat namespace) is cut along its keys' number scoped to its
  directory, each child at least two pages; split probes cut a directory
  across the whole listing's key space before, and mostly found nothing in
  range. A range one page holds is no longer cut. Every flat run also gets
  a startup cut. 1M keys in 20 directories at `-c 16`: 2.9 s → 2.6 s; with
  1% of pages taking 6 s, 20 directories: 10.8 s → 8.3 s.
- A diff side starts waiting split children lowest-key first, so the merge
  never waits on a segment queued behind ones far ahead of it.
- The window does not read latency as a queue: tried, it shrank on jitter,
  on the client's own CPU and at the end of runs, and made those slower
  (`docs/validation-results/capacity-sizing-20261118.md`).
- For a diff, `stats.avg_concurrency` and `stats.peak_concurrency` add the
  two sides' windows (each side's peak is at most `-c`). No field was
  added, renamed or removed.

No scenario of the local benchmark is slower (three within ±1%).

## [1.4.0] - 2026-11-17

### Changed
- **One adaptive request window** paces every listing page and every
  partitioning probe. It opens at `-c` (its cap); a throttle (`SlowDown`,
  429, 503) or a timed-out request shrinks it to 70%, at most once per round
  trip, and answers grow it back by one per window. It replaces the
  throughput-sampling fan-out governor and the separate probe limit. A
  rate-limited endpoint is listed just under its ceiling instead of above
  it: on a mock limited to 1,000 requests/s, a default run went from 7.6 s
  to 2.1 s (5.0x at `-c 256`) with a fifth fewer requests.
- The page timeout is ten typical latencies, at least 10 s (was a fixed
  5 s), at most 60 s. A throttled page is retried after 100 ms, doubling
  (was 2 s).
- A probe gives up after four typical latencies (at least 1 s), and a
  failed probe is a missing answer instead of a failed round; runtime
  splitting waits for startup discovery at most 2 s; cuts take effect when
  found, so a segment waiting on a slow page hands over the rest of its
  range at once. With 1% of pages taking 6 s, runs went from 20-23 s to
  8-9 s.
- Startup cuts give a sized flat run at least 4 pages per segment, and
  runtime split probes stay within about one per 8 listed pages: a 100k-key
  listing sends 39% fewer requests.

### Added
- `stats.requests`, `stats.probes`, `stats.segments`,
  `stats.avg_concurrency` and `stats.peak_concurrency` in the result.
- Probes appear in `--trace` as `Probe` events.

## [1.3.1] - 2026-11-17

### Changed
- Dependencies updated to their latest releases within the declared ranges
  (and Rust 1.94.1): AWS SDK for Rust (aws-sdk-s3 1.150 → 1.159,
  aws-config 1.12 → 1.13.2, aws-smithy-runtime 1.15 → 1.16.4, aws-sigv4
  1.6.0 → 1.6.5), hyper 1.12, rustls 0.23.46, aws-lc-rs 1.19 / aws-lc-sys
  0.47, tokio 1.54.1, parquet/arrow 60.1, zstd 1.5.7 bindings 2.1.3, and
  134 crates in all. No declared range changed. Performance on the local
  mock is unchanged (within ±3%).

## [1.3.0] - 2026-11-17

### Performance
- The listing starts at once instead of after startup partitioning: one
  segment lists from the start of the range while discovery runs, and the
  boundaries split it when they arrive (list and both diff sides). A
  listing that finishes first no longer waits for discovery.
- Flat runs (a flat namespace, or a flat directory under a few prefixes)
  are cut in two rounds read off the keys' numeric scale — one sizing round
  and one round of probes at evenly spread positions — instead of several
  rounds of high-key search and bisection (still the fallback).
- A flat namespace starts with one segment per worker up to 256 (was 64).
- mimalloc is the global allocator: client CPU per page fell 20-28%.

Local Go mock, 30 ms per request, `-c 100`, median of five: 1M keys
1.23-1.35x, 100k keys 1.28x, 5M flat 1.19x, diff of 1M 1.31x; CPU-bound
(0 ms, `-c 64`, 5M keys) 1.37x.

## [1.2.0] - 2026-11-17

### Performance
- Startup discovery covers the whole key space: the root probe follows up
  to 8 pages of CommonPrefixes, and the rest of any listing still truncated
  is bisected instead of becoming one segment. With 5,000 top-level
  directories a listing went from 11.6 s to 5.4 s (local mock, 100 ms per
  request, `-c 32`; 3.1x at `-c 100`).
- A flat namespace is bisected into one segment per worker; the extra
  segment used to start late and list alone at the end (7.2 s → 4.9 s).
- Large flat directories under a few prefixes share the structural budget,
  so each is cut into several segments.
- Runtime splitting cuts a segment into as many pieces as there are idle
  workers (up to 16 per probe), and split children are candidates after
  one page.
- `diff` runs each side at its full concurrency (32 segments): the merge
  lookahead used to stop a side at 16, and a held side did not split
  (diff of two 1M-key buckets: 70.4 s → 12.9 s).

### Fixed
- The fan-out governor could keep a cap lowered by one noisy window for the
  rest of the run when the remaining segments were few and steady; it now
  tries more concurrency after three saturated, flat windows.

## [1.1.0] - 2026-11-14

### Added
- `list --versions`: every version and delete marker (ListObjectVersions),
  partitioned and split like any listing, newest version first within a
  key. Parquet schema `s3tl.list-versions/1` adds `version_id`,
  `is_latest` and `is_delete_marker`; NDJSON rows gain the same keys.
  Checkpoints record `versions`, so a resume cannot mix the two kinds of
  listing.
- `-o s3://bucket/prefix/`: write the Parquet dataset (list or diff) to S3.
  Parts stream into multipart uploads (no local disk); the commit completes
  them all or none and writes `_result.json` last; a failed or interrupted
  run aborts them. The prefix must be empty; not resumable.
- `diff --compare etag|size|checksum`. `checksum` settles same-size pairs
  whose ETags differ by the stored checksums (HeadObject, checksum mode),
  so multipart re-uploads and SSE-KMS copies of the same bytes compare
  equal. The result's `diff` gains `verified_equal` and `unverified`; the
  plan gains `compare` and `versions`.

### Changed
- ETags in another vendor's format (not hex MD5) are kept verbatim instead
  of becoming null, and `diff` compares them as text.
- The release-tag workflow's schedule backstop runs once a day.

### Fixed
- When a finished listing's checkpoint could not be removed, its parts were
  left committed next to a checkpoint that would list them again on
  `--resume`; the parts are now taken back and the run fails with
  `output.write_failed`.
- Startup and split probes send `encoding-type=url` too, so keys XML cannot
  carry no longer break partitioning.
- Cancellation is awaited instead of polled, so an interrupt stops idle
  segment chains at once.

## [1.0.0] - 2026-11-14

1.0 is a redesign for speed, a small surface and automation. It is not
compatible with 0.x command lines, outputs or checkpoints. The binary is now
`s3tl`.

### Changed (breaking)
- **Command line.** Three commands: `s3tl list S3_URL`, `s3tl diff S3_URL
  S3_URL`, `s3tl check [S3_URL]`, with `s3://bucket[/prefix]` URLs. Options:
  `-o DIR|-`, `--delimiter`, `--resume`, `--endpoint-url`,
  `--target-endpoint-url`, `--path-style`, `--region`, `-c`, `--dry-run`,
  `--trace`, `-v`. Removed: `--bucket/--prefix/--target-bucket/--target-region`,
  `--output-dir/--output-parquet-file/--output-format/--compression`,
  `--filter`, `--hints-file`, `--start-after`, `--log`, `--run-manifest`,
  `--agent`, `--provider` presets, `--addressing-style`, `--config` and the
  config file, `doctor`, `compat-probe` (now `check`), `manifest-summary`,
  `guide`, `completions`, `man`, TSV output and the `.ks` KeySpace file.
- **One result document.** stdout always carries one JSON result
  (`s3tl.result/1`) with stable error codes (`auth.expired_token`, …), a
  `retryable` flag and a hint; with `-o -` it is the last line of stderr.
  Exit codes: 0, 1 internal, 2 usage, 3 setup, 4 retryable, 5 output, 130
  interrupted. A panic still produces a result.
- **Dataset output.** `-o DIR` writes `part-NNNNN.parquet` and
  `_result.json`; parts are written as hidden temp files, fsynced and renamed
  on commit. A failed run leaves the directory as it was; `DIR` must be empty
  unless resuming.
- **Resume into the same dataset.** `--resume` reads `DIR/_checkpoint.json`
  (JSON, `s3tl.checkpoint/1`) and appends parts, so the directory ends up
  holding the complete listing. Only `-o DIR` list runs checkpoint (a
  statistics-only run's checkpoint can no longer be resumed into Parquet).
- **Schemas v2.** List: `key, size, last_modified (timestamp ms UTC), etag
  (nullable), storage_class`. Diff writes only differing keys: `key, status
  (left_only|right_only|changed), left_*/right_* size, last_modified, etag`,
  with keys relative to each side's prefix (so different prefixes can be
  compared). NDJSON rows carry the list columns.
- **Endpoint and region resolution.** `AWS_ENDPOINT_URL_S3` /
  `AWS_ENDPOINT_URL` are resolved by s3tl and recorded in results, traces and
  checkpoints (the SDK used to apply them silently). On AWS the bucket's
  region is detected from one HeadBucket; path-style is automatic for IP and
  localhost endpoints.

### Performance
- `diff` splits each side's segments at runtime, like `list`: a side whose
  startup partition is too coarse no longer serializes the diff (one static
  segment per side: 4.80 s → 3.30 s on the local mock).
- Diff writes only differing keys (1M keys, 1% changed: 6.2M keys/s merged).
- Partitioning probes share one limit (three per `-c` slot) and retry a
  throttled probe once instead of dropping it.

### Fixed
- Keys with characters XML cannot carry (U+0001…U+001F) made every page
  that held them fail: requests now send `encoding-type=url`.
- An endpoint returning keys out of order or repeated is detected
  (`endpoint.inconsistent_listing`) instead of silently duplicating or
  dropping keys; a token on an `IsTruncated=false` page no longer pages
  forever.
- Expired or invalid tokens, unknown access keys, and code-less 401/403/404
  responses are setup errors (exit 3), not retryable network errors.
- Endpoint credentials (`user:pass@`, query strings) are redacted
  everywhere they are shown.
- An interrupt no longer hides an output or listing failure.
- Negative `<Size>` values clamp to 0 instead of wrapping.

### Internal
- New modules: `segment_order` (diff order under splits), `probe` (bounded
  probes), `redact`; `app/` rewritten (`cli`, `job`, `run`, `check`,
  `result`). Removed: `agent`, `hints`, `profiles`, `filter_expr`,
  `local_tools`. CI checks the MSRV and builds with `--locked`.

## [0.39.0] - 2026-09-30

This release removes what 0.38 deprecated, makes the `--agent` / JSON
contract consistent across every output, turns three setup failures that
read as network errors into immediate exit-3 setup errors, fixes a 0.38
regression in `--delimiter` listings, and stops startup discovery from
overshooting on wide trees (a 20×1000-folder bucket diffed in 30 s; now
0.7 s). The release binary is 14% smaller.

### Performance
- **Startup discovery keeps at most its boundary target.** A probed level
  adds every CommonPrefix it finds, so a wide tree (20 prefixes of 1,000
  subdirectories) produced 20,000 boundaries — 20,000 segments, each costing
  at least one page request. The discovered set is now thinned to the target
  (two per worker), evenly spaced; any subset of real boundaries is still a
  valid partition. Local 200k-key mock at 20 ms per request: list
  6.61 s → 0.33 s, diff 30.1 s → 0.72 s.
- **Flat runs share the boundary budget by size.** When discovery finds too
  few boundaries, the flat directories it probed were each given an equal
  share of the remaining budget, so a directory holding 90% of the keys got
  one twentieth of the cuts. Each run is now sized with one concurrent round
  of seven `max-keys=1` probes extrapolated from the page discovery already
  fetched, and the budget follows the sizes (never more cuts than a run has
  pages; boundaries stay real keys, strictly increasing, inside their run).
  Files listed next to subdirectories (`obj-…` beside `logs/`) are now
  bisected the same way, under the text they share, instead of listing as
  one serial segment. 90% of 200k keys in one of 20 directories: list
  1.55 s → 0.58 s, diff 3.39 s → 0.87 s; 90% of the keys as root files
  beside ten folders: list 2.02 s → 0.63 s, diff 4.63 s → 0.98 s.
- **Startup probes parse pages with the fast Contents parser and reuse what
  they fetched.** Discovery's delimiter pages go through the same parser as
  listing pages (the SDK deserializer cost ~100 ms of CPU for a level of
  twenty 1,000-key pages before the first object was listed); flat bisection
  anchors on the first key of discovery's page instead of probing for it.
- **Runtime split probes reuse their pages.** When no delimiter rung has a
  CommonPrefix inside the segment's range but the rung pages together hold
  every remaining key (the tail of a leaf directory), the split is the median
  of those keys, with no further flat-cut probes.

### Removed
- The spellings deprecated in 0.38. Each is now a usage error (exit 2) that
  names the replacement:
  - Options other than `--config`, `--provider`, `--endpoint-url` and
    `--addressing-style` written before the command name are no longer
    moved behind it: `s3-turbo-list --output-dir out list …` fails with
    "option '--output-dir' must follow the command name `list`".
    `s3-turbo-list --agent list …` still prints the run-failure JSON.
  - `--endpoint` (use `--endpoint-url`), `doctor --agent` and
    `manifest-summary --agent` (use `--json`), and the no-ops
    `doctor --simple` and `doctor --fix-suggestions`.
  - The config keys `s3.profile` and `s3.force_path_style` are unknown keys
    (exit 2), with a message naming `s3.provider` /
    `s3.addressing_style = "path"`; the list of valid keys no longer shows
    them.
- JSON fields: `inputs.profile` and `inputs.continuation_token` (plans and
  manifests), `resolved_config.s3.profile_known` / `profile_warnings`, and
  the trace field `profile`. Read `provider`, `provider_known` and
  `provider_warnings`.
- Deprecation warnings: with nothing left to deprecate, no `warning:
  deprecated …` lines, no deprecations in plan / manifest / compat-probe
  `warnings`, and no `deprecated` doctor check. `config_source.warnings`
  stays, always empty. Checkpoints written by 0.37 (identity field
  `profile`) still load and resume.
- A usage error that names a spelling removed in 0.38 (`--summary-only`,
  `--plan-json`, `init-config`, `--profile`, `--debug-s3`,
  `--continuation-token`, `--output-ks-file`, `--output-log-file`) adds a
  note with its replacement.

### Deprecated (removed in 0.40)
- `metrics.summary_only` in the run manifest, and `summary_only` (and the
  `Summary only:` line) in `manifest-summary`: use
  `inputs.output_format == "summary"`. `manifest-summary` now derives its
  `summary_only` from the output format and falls back to
  `metrics.summary_only` only for a manifest without one;
  `examples/read_manifest.py` does the same.

### Changed
- JSON results are consistent (additive; nothing renamed): the compat-probe
  report has `schema_version`, `tool_version`, `status` (`success` /
  `failed`), `exit_code`, and an always-present `warnings` (the run's
  warnings, which `--agent` keeps off stderr); `manifest-summary --json`
  has `schema_version` and `outputs.report_file`; dry-run plans have `cwd`.
- `hints.warnings` in plans is empty unless an explicit `--hints-file` has
  problems. The description of how a source partitions the run
  (`startup_discovery`, `single_chain`, …) moved to a new `hints.note`; for
  a diff left as one segment per side it names the option that did it, and
  the plan warning says "diff lists each side as a single ListObjectsV2
  chain" instead of "list is planned as …".
- compat-probe trace events record the probe's `prefix` (they had `""`)
  and `provider`.
- `--endpoint-url` help reads "S3-compatible endpoint URL (default: the
  provider's, or AWS S3)", with value name `URL`.
- `manifest-summary`, `guide`, `completions` and `man --help` no longer
  list the Endpoint options (still accepted and ignored there).
- INSTALL.md says the man page covers the top-level command only and
  points to `<command> --help` for each command's options.

### Fixed
- **`--delimiter` with `--start-after` inside a folder dropped the folder's
  row** (regression in 0.38). With `--start-after a/b/c`, the endpoint
  returns `a/` (the keys after the start key roll up into it); the 0.38 fix
  for repeated folder rows dropped every CommonPrefix sorting at or before
  the start key. Only the prefix equal to a restart cursor comes back again,
  so only that one is dropped.
- **Missing credentials were retried as a network error for minutes and
  exited 4.** The SDK reports an empty credential chain as a dispatch
  failure; it is now a setup error (`MissingCredentials`, exit 3, no retry)
  with a one-line message, and `compat-probe` reports it as
  `credentials_missing` (exit 3).
- `compat-probe` without a region exited 5 ("output error"); it exits 3.
- The endpoint's `user:password@` appeared in trace events and the
  `compat-probe` report; both redact it now, as plans and manifests did.
- Ctrl-C after everything was listed and written reported "interrupted …
  partial" (exit 7) with `--start-after`, with another job's checkpoint in
  place, and in diff after the merge completed; it reports success in every
  mode.
- Ctrl-C during a diff waited out a segment's retry backoff (up to 30 s);
  diff stops its in-flight segments at once, and every retry backoff races
  the quit signal.
- `list --output-format ndjson|tsv --agent --dry-run` printed plan
  `status: ok` and exited 0 while the real run exits 2; the plan is
  `blocked` and the dry run exits 2 with the run line.
- A config or validation error of a `list` / `diff` / `compat-probe` run
  (unknown provider, bad config value, …) printed its reason twice (the
  message, then the run line), under `--agent` too; it is printed once, in
  the run line, unless it spans several lines.
- compat-probe's exit on an `incompatible` endpoint used its own line;
  it is the documented run line, `s3-turbo-list: run failed (exit N):
  compat-probe found the endpoint incompatible: …`.
- Docs: the trace field table says listing events always carry
  `"delimiter"` (`""` for the recursive default) and that probes are not
  traced; providers.md documents the compat-probe report's `warnings` and
  new fields and `-o` with `--agent`; agent-usage.md documents the
  `manifest-summary --json` output and the compat-probe report under
  `--agent`.

### Internal
- `run()` (1233 lines) is split into setup (`app/run.rs`), the listing
  (`app/listing.rs`) and the exit (`app/finish.rs`); startup partitioning
  moved into the library (`startup.rs`); `tasks_s3` and `agent` are split
  into modules. Log lines of moved code name the new module paths
  (`s3_turbo_list::startup`, `…::tasks_s3::chain`, …); a `RUST_LOG` filter
  on the old module paths no longer matches them.
- Tests run every spawned binary with an isolated `HOME` and without
  inherited AWS profile, endpoint and proxy variables: a
  `~/.s3-turbo-list.toml` on the developer's machine failed 8 tests.

### Build
- **Leaner dependency features.** `aws-sdk-s3` no longer enables the legacy
  `rustls` feature (a second hyper 0.14 / rustls 0.21 HTTP stack next to the
  default one); the default HTTPS client, `rt-tokio`, `sigv4a` and `http-1x`
  are kept. `tokio` enables only the features used (`rt-multi-thread`,
  `macros`, `sync`, `time`, `fs`, `io-util`, `io-std`) instead of `full`,
  and `env_logger` drops its `regex` filter feature (`RUST_LOG` directives
  still work; a `/regex` message filter is matched as a plain substring).
  Unique crates in the normal dependency tree: 359 → 329; release binary
  (x86_64 Linux): 23.4 MB → 20.1 MB. Proxy (`HTTP(S)_PROXY` / `NO_PROXY`)
  and TLS behave as before: they come from the default HTTPS client, which
  is unchanged.

## [0.38.0] - 2026-09-29

This release removes the spellings 0.37 deprecated, puts a warning on the
remaining old ones (removed in 0.39), makes `--agent` output and the JSON
contract consistent, and fixes three wrong-result edge cases (a finished
checkpoint, repeated folder rows after a retry, and Ctrl-C after the
listing finished). Buckets with one large flat directory under a single
prefix now list and diff in parallel from the start.

### Performance
- **Large flat directories under a single prefix are partitioned at
  startup.** A bucket laid out as `data/part-…` listed without
  `--prefix data/` had one discovered boundary (`data/`), so bisection never
  ran: list waited for runtime splitting and each diff side listed as one
  serial segment. When discovery finds fewer boundaries than one per worker,
  probed prefixes whose page was truncated and held no `CommonPrefixes` are
  now bisected concurrently and their boundaries (real keys) merged with the
  structural ones. On a local 200k-key mock at 20 ms per request: diff
  4.47 s → 0.74 s, list 1.36 s → 0.49 s — the same as with `--prefix data/`.
- **Flat bisection cuts each range several ways per round-trip.** Each wave
  probes up to seven evenly spaced candidates per range at once instead of
  one midpoint, so 64 boundaries take two waves instead of seven levels; the
  final wave hands out exactly the boundaries still missing, so the
  boundary count and invariants (real keys, strictly increasing, inside
  their range) are unchanged. Startup of a flat 200k-key listing at 20 ms per
  request: ~340 ms → ~250 ms; list 0.55 s → 0.46 s, diff 0.82 s → 0.75 s
  (hex keys: list 0.66 s → 0.55 s, diff 1.10 s → 0.80 s, segment max/mean
  2.24 → 1.08).
- **One pass over each page before parsing.** The fast Contents parser's
  pre-check finds forbidden controls, non-ASCII bytes and `]` in one
  vectorized pass; UTF-8 validation and the `]]>` search run only on pages
  that need them (−25% on that step, ~1% of list CPU).

Output is unchanged: Parquet rows and `.ks` files identical to v0.37.0 in
every benchmark. See
`docs/validation-results/startup-partitioning-and-page-scan-20260929.md`.

### Removed
- The spellings deprecated in 0.37: `--profile` (use `--provider`),
  `--summary-only` (`--output-format summary`), `--plan-json`
  (`--dry-run > file`), `--debug-s3` (`--trace-compat -`),
  `--continuation-token` (`--resume` or `--start-after`), and
  `--output-ks-file` / `--output-log-file` (the KeySpace file is always
  `<parquet stem>.ks`, the `--log` file `<name>.log`), including the hidden
  `doctor` copies of the last two. Each is now a usage error (exit 2).
- The `init-config` stub: it is an unknown subcommand (exit 2).
- Plan and `doctor --json` fields `resolved_config.s3.{profile,
  force_path_style, debug_s3}`, and plan/manifest fields
  `checkpoint.{completed_segments, total_segments}`.
- The trace writers' fan-out and no-op variants: the trace target is a
  JSONL file or stderr (`trace_writer_for_target`).

### Deprecated (removed in 0.39)
These warned nowhere in 0.37. Each now prints `warning: deprecated …` on
stderr (not under `--agent`) and is listed in the plan / manifest
`warnings`, in `config_source.warnings` (config keys), or as a `deprecated`
`doctor` check.
- Options other than `--config`, `--provider`, `--endpoint-url` and
  `--addressing-style` written before the command name
  (`s3-turbo-list --output-dir out list …`): write them after it.
- Config keys `s3.profile` (use `s3.provider`) and `s3.force_path_style`
  (use `s3.addressing_style = "path"`).
- `--endpoint` (use `--endpoint-url`), `doctor --agent` and
  `manifest-summary --agent` (use `--json`), and the no-ops
  `doctor --simple` and `doctor --fix-suggestions`.
- JSON fields renamed to "provider": `inputs.profile` (use
  `inputs.provider`), `resolved_config.s3.profile_known` /
  `profile_warnings` (use `provider_known` / `provider_warnings`), the trace
  field `profile` (use `provider`). `inputs.continuation_token` stays for
  one release, always null.

### Changed
- **`--agent` keeps stderr quiet**, as documented: the stderr log is off
  unless `RUST_LOG` is set (a `--log` file keeps its level), deprecation
  warnings go to the JSON only, and a pre-run failure prints just the run
  line. `compat-probe --agent` no longer traces to stderr by default.
- **Plan `warnings` is empty in the normal case.** Dropped: the always-on
  diff "--hints-file/--resume unsupported" note, the compat-probe "will
  contact the endpoint" note, the tsv/ndjson and summary "writes no files"
  notes (kept only when output path options are given and ignored), and the
  `--delimiter ''` note unless the option was written out.
- The provider is "provider" throughout: `inputs.provider`,
  `resolved_config.s3.provider_known` / `provider_warnings`, the trace
  field `provider`, and the checkpoint identity field `provider`
  (checkpoints written by 0.37 with `profile` still load and resume). The
  name is normalized to the preset's lowercase spelling, so `--provider BOS`
  and a later `--provider bos --resume` are the same run. Messages that said
  "profile" say "provider", and an unknown provider from the config file is
  reported as `s3.provider in <file>`, not as `--provider`.
- Every non-zero `list`/`diff`/`compat-probe` exit prints the run line, dry
  runs included: `s3-turbo-list: run blocked (exit N): …` after a blocked
  plan, `run failed` for a pre-plan error; the reason is no longer printed
  twice. A blocked dry run under `--agent` prints only the plan.
- `doctor --json` early exits (usage error, unreadable hints file, unknown
  provider, config error) include `cwd`, and `config_source` /
  `resolved_config` once the config is read.
- compat-probe plans report `hints.source: not_applicable` and list the
  `-o` report as `outputs.report_file`, which is checked (and flagged in
  `file_conflicts`) like any other output before a request.
- `guide <provider>` says `status: validated` or `status: documented
  preset`, as the docs do.
- `doctor` without a provider says requests go to AWS S3 instead of "no
  explicit endpoint URL required by the provider preset".
- The trace docs no longer claim every S3 call is traced: startup
  discovery, bisection and split probes are not.

### Fixed
- **Resuming from a finished checkpoint wrote an empty output and reported
  success.** 0.36 saved a checkpoint with no ranges left when Ctrl-C came
  after the listing had finished; `--resume` from it listed nothing and
  exited 0. Such a checkpoint is now discarded with a warning and the run
  starts over.
- **`--delimiter` runs repeated a folder row after a retry or a resume.** A
  request chain restarted at a CommonPrefix sends `start-after=<prefix>`,
  and the server returns that prefix again (the keys under it sort after
  it); it was emitted twice. CommonPrefixes at or before the chain's start
  are dropped.
- Ctrl-C after the last range was listed exited 7 with "interrupted … Any
  outputs written are partial" although the outputs were complete; it now
  reports success.
- Every Hive-style boundary (`dt=2026-01-01/`) logged a "looks like a TOML
  assignment" warning on every run; the check is gone (hints files are
  validated when loaded).
- Ctrl-C during diff startup discovery still sent each side's first
  listing request, delaying the exit by up to its timeout.
- Clustered short options before the command name (`-lc 5 list …`) failed
  with "unrecognized subcommand '5'".
- Usage-error JSON was routed on raw argv strings: `list --bucket doctor
  --json` printed doctor JSON, and `--agent` anywhere (even after
  `manifest-summary`) printed the run-failure JSON. The command is found
  the way option hoisting finds it; only `list`/`diff`/`compat-probe` print
  the run-failure JSON and only `doctor` the doctor JSON.
- A dry run with an unreadable or invalid `--hints-file` printed
  `status: ok` and `hints.valid: null` while exiting 2; the plan is
  `blocked` with `hints.valid: false`.
- compat-probe without an endpoint now names what to pass: the regional
  `--endpoint-url https://s3.<region>.amazonaws.com` for AWS (or no
  preset), `--region` for a region-derived preset.
- A config file with both `s3.provider` and `s3.profile` failed with
  serde's "duplicate field"; it now says to remove `s3.profile`.
- `completions` advertised hidden options (deprecated spellings and
  debugging knobs).
- `diff --help` said `--start-after` cannot be combined with `--hints-file`
  or `--resume`, which diff does not take.
- A dry-run plan reported a checkpoint with no ranges left as `valid` (a
  zero-range resume) while the run discards it and lists everything;
  `checkpoint.valid` is false for any checkpoint the run would discard.
- `compat-probe -o dir/that/does/not/exist/report.json` contacted the
  endpoint and failed only at the final write: the report's missing parent
  directories are created like every other output's. The output check also
  runs before any directory is created, so a blocked path is reported as
  "cannot be created" for every output.
- `compat-probe --agent` with a deprecated spelling (`--endpoint`) dropped
  the warning entirely; the report carries it in `warnings`.
- Listing trace events record the continuation token each request sent
  (`continuation_token`); they carried only the removed CLI seed token, so
  the field was always absent.

### Build
- Dependencies: `aws-smithy-async`, `aws-smithy-runtime`, `dashmap`,
  `dirs-next` and `tokio-test` are gone and `arrow` is a dev-dependency
  (292 → 270 crates in the release build).

## [0.37.0] - 2026-09-29

This release simplifies the command line: options belong to the commands
that take them, several flags and one subcommand are gone or hidden, and
two sources of state in the working directory (the hints cache and
resume-only checkpoints) are gone. Old spellings keep working for one
release, with a deprecation warning, unless noted.

### Performance
- **List CPU −23% to −36%, wall −18% to −26%** on a local 1M-object
  benchmark (Parquet, TSV, NDJSON), output identical: runtime split probes
  parse their pages with the fast Contents parser (they were ~16% of list
  CPU on the SDK's slow path), and the parser itself is 2.1x faster
  (table-driven ETag hex, one `memchr2` per value, no copy when nothing
  needs unescaping, ASCII fast paths).
- **Diff lists ahead of the merge, within a bound.** A segment behind the
  merge stalled after 4 batches, so a side with a few large segments listed
  about one page per round trip; the per-segment window is now 32 batches,
  and a side starts at most 16 segments ahead of the one being merged.
  With 20 ms latency: 3.75 s → 0.67 s. Buffered memory no longer grows with
  the segment count: a 3M-object diff peaks at 100 MB instead of 390 MB.
- **Flat-namespace cuts land in the middle of the key range.** Startup
  bisection and runtime flat splitting derived cut candidates by bumping one
  character of the range's start key at a few depths. For keys with a long
  constant suffix (`obj-000000123.snappy.parquet`) every bump fell inside the
  suffix, so each cut landed on the key right after the start: a 200k-key
  bucket was "partitioned" at `obj-000000001` … `obj-000000063` plus one
  segment holding everything else, and runtime split proposals landed about a
  page ahead of the cursor and were always rejected. Candidates now come from
  the first position where the range's start and its upper end (the next
  boundary, or an estimated highest key found with concurrent probe rounds for
  the open-ended last range) differ, reading a digit run there as a number and
  other characters over the alphabet the keys use, truncated right after that
  position. Boundaries are still real observed keys with unchanged semantics,
  and output is unchanged. On a local 200k-key mock at 20 ms per request:
  list 8.7 s → 0.6 s, diff 8.7 s → 0.8 s, with runtime splitting alone
  4.5 s → 1.3 s (15 splits instead of 0). See
  `docs/validation-results/flat-cut-midpoint-bisection-20260929.md`.

### Changed
- **Options belong to their commands.** Only `--config`, `--provider`,
  `--endpoint-url` and `--addressing-style` are global. Each command's
  `--help` lists only what it takes, in groups (Source, Output, Run,
  Automation, Endpoint), and a misplaced option is a usage error (exit 2).
  Options written before the command name — the old documented spelling,
  `s3-turbo-list --output-dir out list …` — are still accepted.
- **`--profile` is now `--provider`** (config key `provider`); the old
  spelling is a hidden alias that warns. Dry-run plans and `doctor --json`
  report `resolved_config.s3.provider`, and the plan no longer explains
  AWS_PROFILE vs `--profile`.
- **Interrupted list runs always save a checkpoint**; `--resume` only
  reads it. A run had to be started with `--resume` to be resumable. With
  `--output-dir` the checkpoint is written there.
- **No hints cache in the working directory.** Startup discovery runs on
  every run instead of reading and writing
  `<region>_<bucket>[_<hash>]_hints.toml`. `--hints-file` still pins
  boundaries.
- **Output names**: the KeySpace file follows the Parquet path
  (`<name>.ks` beside `--output-parquet-file`); `--log` writes
  `<name>.log` beside the outputs; auto-named outputs are reserved
  atomically, so concurrent runs never share names.
- `list --output-format summary` replaces `--summary-only`.
- `--trace-compat -` traces to stderr, replacing `--debug-s3`.
- `--prefix` defaults to the whole bucket (`""`); `/` still means the same.
- `compat-probe` takes the global endpoint options (its own `--endpoint`
  is a hidden alias), `--region` is optional, and it no longer sends a
  duplicate request or the `encoding-type=url` probe the list engine never
  uses.
- `doctor` has one compact human format (`--simple` and
  `--fix-suggestions` are hidden no-ops) and no longer warns about the
  normal "no config file" and "AWS_PROFILE unset" states.
- `guide` prints the overview and the six provider pages; the recipes are
  gone.
- A provider preset with a default region applies it when `--region` is
  omitted: `bos` (bj; its endpoint derives from it, and requests used to be
  signed for the ambient `AWS_REGION` instead) and `r2` (auto; the run used
  to fail with "no AWS region resolved"). `oss` and `b2` still need
  `--region`.
- An explicit `--addressing-style` (including `auto`) wins over the
  provider preset.

### Deprecated (hidden; removed in the next release)
- `--profile` (use `--provider`), `--summary-only`
  (`--output-format summary`), `--plan-json` (`--dry-run > file`),
  `--debug-s3` (`--trace-compat -`), `--continuation-token` (`--resume` or
  `--start-after`), `--output-ks-file` and `--output-log-file` (derived
  from the outputs), the config key `force_path_style` (`addressing_style
  = "path"`). `-T/--threads`, `--max-keys`, `--no-auto-hints` and
  `--compression-level` are hidden from `--help` but stay supported.
- Plan and `doctor --json` fields `resolved_config.s3.{profile,
  force_path_style, debug_s3}`, and plan/manifest fields
  `checkpoint.{completed_segments, total_segments}` (always null now).

### Removed
- `init-config` (a stub names the replacement: the config example in
  `docs/providers.md`).
- The hidden `benchmark-local` command: it is
  `cargo run --release --example bench_local` now.
- Config keys that were per-run state: `s3.start_after` (it silently
  truncated every run), `s3.debug_s3`, `s3.trace_compat`,
  `output.parquet_file`, `output.ks_file`, `output.log_file`. They are
  rejected as unknown keys (exit 2).
- Checkpoints written before 0.36 (segment indices) are discarded with a
  warning; the run starts over.

### Fixed
- **Keys could be lost around a runtime split.** A child range sent just
  before its parent segment finished — or around Ctrl-C — was never picked
  up: its keys were neither listed nor recorded in the checkpoint, and the
  run (and a later `--resume`) reported success. 8 of 100 randomized
  interrupted runs lost keys; 0 of 100 now.
- Ctrl-C after the listing finished saved a checkpoint with nothing left,
  and the next `--resume` wrote an empty output that reported success.
- An in-flight split probe held the output open, delaying the end of the
  run and Ctrl-C by up to its request timeouts.
- An unreadable `--hints-file` or an unopenable `--trace-compat` file
  exited with nothing on stderr and no `--agent` JSON.
- An output the run cannot create is detected before any request (it
  surfaced after the whole listing), and a manifest write failure after a
  completed listing reports the outputs as complete and still prints the
  manifest under `--agent`.
- The dry run and `doctor` judge writability with `access(2)`: root (CI,
  containers) writes read-only-mode files, and `doctor` no longer calls a
  missing parent directory, which the run creates, an error — or an output
  path that is a directory fine.
- `doctor --json` prints JSON for usage and validation errors.
- The endpoint URL's `user:password@` is redacted in `resolved_config`,
  and a continuation token in `inputs`.
- compat-probe plans no longer report its report file as a Parquet output.

## [0.36.0] - 2026-09-29

### Performance
- **ListObjectsV2 pages are parsed directly.** About 80% of listing CPU was
  the AWS SDK deserializing each page's `<Contents>` (plus a second pass it
  makes to check for an error document). The listing path now parses the
  Contents elements itself in one forward pass and hands the SDK the page
  without them; signing, errors, pagination tokens and CommonPrefixes stay
  with the SDK. Anything unusual in a page (CDATA, comments, namespaces,
  unknown entities, values the SDK would reject, …) falls back to the SDK
  for that page. Output is byte-identical. On a local 1M-object benchmark:
  CPU 9.1 s → 3.1 s, wall 2.9 s → 1.1 s. See
  `docs/validation-results/listobjectsv2-fast-contents-parser-20260929.md`.

### Changed
- **Resume lists exactly the unwritten key ranges.** Checkpoints record the
  ranges not yet written — each unfinished segment, including runtime-split
  ones, cut at its last key whose rows reached the output — and `--resume`
  lists those ranges and nothing else. An interrupted run's output and its
  resumed run's output now hold every key exactly once; before, partly listed
  and split segments were listed again from their start and the combined
  output carried duplicates. `checkpoint.resumed_segments_skipped` counts the
  ranges earlier runs listed, and the dry-run plan reports
  `checkpoint.remaining_ranges`. Checkpoints written by older versions are
  still honoured.
- **Auto-generated output names include a hash of `--prefix`**, and a name
  already taken gets a `_N` suffix: parallel runs over different prefixes
  started in the same second wrote the same file and both reported success.
- **`diff` without `--target-region` lists the target in `--region`**
  instead of the ambient `AWS_REGION`, and the plan shows it.
- **`--delimiter` with `--hints-file` is rejected** (exit 2): folder rows are
  not bounded by a segment's range, so hint boundaries dropped or repeated
  them.
- **`--log` writes its file into `--output-dir`** when one is given, and the
  plan and manifest report it (it was written to the working directory and
  reported nowhere).
- `--summary-only` and `manifest-summary` label `--delimiter` counts as rows
  (objects and folders).

### Fixed
- **A truncated page without a usable continuation token no longer ends a
  segment as complete.** The SDK paginator stopped quietly when an endpoint
  sent `IsTruncated=true` with no token, or repeated the token it was sent, and
  the run exited 0 with part of the listing. Such a page now retries from the
  last key seen; an endpoint that never advances exhausts the retry budget
  and fails the run.
- **Malformed ETags are "not available"** instead of a partly decoded digest
  that two different values could share (diff called them equal); a bad
  multipart part count no longer reads as a single-part ETag.
- LastModified before 1970 (Go-based stores' zero time) clamps to 0 instead of
  wrapping to ~1.8e19, which made every `last_modified` filter keep all rows.
- `--filter` no longer drops `--delimiter` folder rows.
- A diff side's `AccessDenied` or retry exhaustion exits 3 / 4 with the S3
  reason, not 5 "an output write failed"; real diff write and KS failures
  state their reason.
- Ctrl-C / SIGTERM during startup discovery stops the run at once (it waited
  out every probe round) without caching half-discovered boundaries.
- A codeless 408 or 5xx (other than 501/505) is retried instead of ending the
  run on first sight — e.g. a CDN's 520-524 in front of R2 or MinIO.
- Hints caches are sorted and deduplicated on every path, and an empty TOML
  boundary is an error; either used to overlap segments and list keys twice.
- The resumed-run "output covers only the rest of the key space" warning is
  printed on stderr (it only reached the manifest), and is computed after the
  checkpoint is verified — a discarded checkpoint no longer claims a resume.
- A checkpoint of another job that shares the file name (same bucket, region
  and prefix; another endpoint, filter or page size) is never removed or
  overwritten; a failed checkpoint write is reported, and the interrupted exit
  line says whether a checkpoint was saved.
- The dry run predicts outputs the run cannot create (`blocked`, exit 5) and
  warns about files it would overwrite; a `--prefix` starting with `/` gets a
  warning.
- Run commands that stop before listing print the standard
  `s3-turbo-list: run failed (exit N): …` line and, under `--agent`, a JSON
  result; `doctor --json` reports an unreadable `--hints-file` as JSON.
- `manifest-summary --check` falls back to the current and manifest
  directories when the run directory moved, and a missing Parquet artifact
  fails the schema check instead of reading "not applicable".
- `init-config`'s example command uses a real region for bos, r2, b2 and oss;
  stdout rows are counted only once written.

## [0.35.1] - 2026-09-29

### Internal
- The crate uses Rust edition 2024. `cargo fix --edition` needed no source
  changes; nested `if let` blocks became let-chains, and code is formatted with
  the 2024 rustfmt style. No behaviour change.
- `docs/tuning.md` names the SDK call to check on future SDK upgrades: when S3
  moves to the SDK's schema-based deserializer, the extra per-page XML pass
  disappears with no change here.

## [0.35.0] - 2026-09-29

### Changed
- **Dependencies upgraded.** The AWS SDK moves to `aws-sdk-s3` 1.150 /
  `aws-config` 1.12 with the matching smithy runtime; its HTTP client now sets
  `TCP_NODELAY` by default. Also `arrow` / `parquet` 54 → 60, `toml` 0.8 → 1,
  `sha2` 0.10 → 0.11, `clap_mangen` 0.2 → 0.3, `tokio` 1.53, and the
  semver-compatible updates of every other crate. Output files, checksums and
  checkpoint names are unchanged, and the release binary is about 8% smaller.
  On the local benchmark, Parquet throughput is unchanged to slightly higher.
- **Minimum supported Rust is 1.94.1** (`rust-version`), which the new AWS SDK
  crates require.

### Added
- **Runs name the HTTP proxy they use, and `doctor` checks it** (`proxy`
  check). Runs have always honoured `HTTPS_PROXY` / `HTTP_PROXY` / `ALL_PROXY` /
  `NO_PROXY` through the SDK's HTTP client. Each run now logs, before its first
  request, the proxy for each side's endpoint as the SDK resolves it (bucket,
  region and addressing style; both sides of a diff). `doctor` answers for an
  explicit path-style endpoint and reports `skipped` when the host depends on
  the bucket. Both use the SDK's own endpoint resolver and proxy matcher, so a
  local endpoint unexpectedly routed through a proxy is visible up front.
  Credentials in the proxy URL are never printed. README documents the
  behaviour.

## [0.34.0] - 2026-09-29

### Changed
- **A missing `--config` file is an error** (exit 2). An explicitly named
  config that did not exist was silently ignored, so the run fell back to
  plain AWS defaults. `doctor --json` now prints a JSON report for every config
  error, and `init-config --json` / `manifest-summary --json` print JSON
  errors.
- **Unknown `--profile` names are rejected** (exit 2), in listing runs and in
  `init-config`. The bos/b2/oss templates comment out the region-derived
  endpoint, and `init-config` refuses `--dry-run`.
- **`--delimiter` list runs emit CommonPrefixes as rows** (Key = the prefix,
  Size and LastModified 0, empty ETag), in key order with the objects, for
  Parquet, TSV and NDJSON. They used to be dropped, so a bucket whose top level
  held only folders listed as empty with exit 0. Folder rows count in
  `streamed_rows` but not in KS counts or `bytes_total`.
- **The KS `prefix` column is the key's directory including its trailing
  `/`** (`logs/` for `logs/a.gz`), and `""` for root-level keys. The old form
  dropped the slash, which conflated root keys with keys under `//`.
- **Checkpoints are written only when a run ends.** Mid-run saves recorded a
  segment as complete before its rows were durable, so a crash could leave a
  checkpoint that made `--resume` skip rows that were never written. A failed
  run keeps the previous checkpoint. Saves are atomic (temp file + rename), a
  prefixed run gets its own checkpoint file, and the identity includes the
  endpoint URL.
- **Outputs cannot overwrite each other.** Two outputs resolving to the same
  file (Parquet and its `.partN` names, KS, log, trace, run manifest, plan
  JSON) exit 2. Stale `.partN` files an earlier, wider run left at the output
  path are removed, and the plan and manifest say so. Missing parent
  directories of explicit output paths are created.
- **`--dry-run` exits like the run would.** With no resolvable region and
  IMDS disabled (`AWS_EC2_METADATA_DISABLED=true`) the plan is `blocked` and
  exits 3; otherwise it warns. An unloadable `--hints-file` exits 2. The
  `diff` hints plan names its one-segment modes.
- **`compat-probe`** exits 3 without an endpoint, honours `--prefix`, rejects
  listing and output flags it would ignore (exit 2), and writes its "report
  written" note to stderr.
- **Run manifest** records `cwd`. `manifest-summary --check` resolves relative
  artifact paths against it, fails a Parquet artifact recorded without
  metadata, and checks the artifacts' row total against
  `metrics.parquet_rows`. The first output error is recorded in the manifest
  warnings and the stderr failure reason. `outputs.hints_file` reports a hints
  cache this run wrote.

### Fixed
- **`diff` could succeed with a partial result** when a side's last segment
  failed as its stream ended; the merge now re-checks the abort flag after
  both streams finish. Diff KS counts and `bytes_total` count written rows
  only, like `list`.
- A broken TOML hints file is an error instead of being read as plain
  boundaries.
- `doctor` compiles `--filter`, and its `config_file` check reflects the config
  that was actually loaded.
- The KS `line_count` counts CSV records; `benchmark-local` output sizes
  include part files; trace retryable/fatal flags match the retry
  classification.

### Performance
- Runs exit as soon as their tasks finish instead of on the monitor's next
  poll tick (about 100ms saved on small runs).
- TSV/NDJSON rows are rendered without `fmt` or per-row struct serialization
  (the bytes are unchanged). Parquet list runs keep one KS prefix map in the
  coordinator instead of one per writer, and prefix maps use a faster hasher.
  On the local 2M-object / 200k-prefix benchmark: Parquet +46% objects/s and
  −27% peak RSS, NDJSON +18%.

## [0.33.0] - 2026-09-27

### Changed
- **Preflight predicts the run.** `doctor` reports an endpoint problem that
  stops every real run (a profile requiring an explicit endpoint URL, or an
  endpoint still containing template placeholders) as an `error` and exits 3;
  it used to warn and exit 0. A `--dry-run` with such a problem prints its plan
  with `status: "blocked"` and exits 3. `doctor --fix-suggestions` now prints
  the endpoint fix, and no longer suggests `export AWS_PROFILE=default` when
  credentials are already in the environment.
- **Unknown config keys are rejected** (exit 2, naming the expected keys). A
  typo such as `max_concurency` used to be ignored, leaving the default in
  effect with no sign anything was wrong.
- **`compat-probe` exits non-zero when the endpoint is `incompatible`**: 3 when
  every failure is a setup error (access, bucket, signature, redirect), else 4.
  `partial` still exits 0. It also resolves its endpoint and addressing style
  like a listing run — including `s3.endpoint_url` / `addressing_style` from
  the config file and profile — and honours `--trace-compat` and `--debug-s3`.
- **The dry-run hints plan says how the run will partition.** A run with no
  cached hints reports `hints.source: "startup_discovery"` (it was
  `single_segment_fallback`, which the run never was), and the "single
  ListObjectsV2 chain" warning is limited to runs that really are one chain:
  `--start-after` / `--continuation-token` (`single_chain`) and `--delimiter`
  (`delimiter_single_segment`).

### Fixed
- **`diff` with a region-templated profile (bos, b2, oss) listed the target
  side against the source region's endpoint.** The preset was applied once,
  from `--region`; with a different `--target-region` the target now uses its
  own region's endpoint (named in the dry-run plan). An explicit endpoint still
  applies to both sides.
- **One failed split probe no longer stops a segment from ever splitting.** A
  probe that timed out or was throttled was treated as "no boundary in this
  range", so a long-tail segment that hit one transient error listed serially
  to the end. A failed probe now retries after the segment advances, and only
  three consecutive failures retire it.

## [0.32.0] - 2026-09-27

### Performance
- Parquet writes no longer build a dictionary for the near-unique `Key` and
  `ETag` columns (it always overflowed and fell back to plain encoding after
  hashing every value). On the local 2M-object benchmark: ~5-10% more
  objects/s for gzip and zstd, and zstd files ~15% smaller.

### Changed
- **Permanent auth and bucket errors exit 3, not 4.** `AccessDenied`,
  `NoSuchBucket`, `SignatureDoesNotMatch`, `AuthorizationHeaderMalformed` and
  `PermanentRedirect` are setup problems that re-running cannot fix; exit 4
  ("network/retry exhaustion") told agents to retry them.
- **A failed run says why.** Every non-zero exit prints one line on stderr
  (status, exit code, reason, "outputs are partial"); a failed listing records
  its first fatal error — S3 code, HTTP status, message — in the manifest's
  `warnings`. Previously a failed run could end with empty stdout and stderr.
- **SIGTERM is handled like Ctrl-C** (exit 7, manifest and checkpoint written).
  It used to kill the process outright (exit 143, no manifest, an empty
  Parquet file), which is what `timeout(1)` and agent harnesses send.
- **No region fails fast with exit 3.** A run with no `--region`, no
  `AWS_REGION` and no profile region spent its whole retry budget (about
  three minutes) on a client error and then exited 4.
- Rejected up front with exit 2: `--plan-json` without `--dry-run` (it used to
  run a real scan and never write the plan), `--max-keys` below 1, and a
  `--compression-level` outside the codec's range (it used to write gzip while
  every report said e.g. zstd).

### Fixed
- **A resumed run could checkpoint a split segment and lose its tail.** Split
  children took fresh indices from the count of segments *remaining*, which on
  a resume collides with the original index of a segment still running. The
  child's control replaced its namesake's, the split parent then completed
  looking unsplit and was checkpointed, and the next `--resume` skipped the
  child's range. Children now take indices above every original segment's.
- **A `--continuation-token` run no longer restarts at the top of the prefix
  when its first page fails.** The retry dropped the token before any key had
  been listed, so it re-emitted every key the token had skipped.
- **Gateway 5xx and codeless 429 responses are retried.** Errors were
  classified by S3 error code only, so a 502/503/504 from a proxy (HTML or
  empty body) or a vendor-named throttle was `Unknown` and fatal. A missing or
  unrecognised code now falls back on the HTTP status; 429 counts as
  throttled.
- **A throttle always backs off**, including right after an attempt that made
  progress, which previously retried with no pause.
- `--trace-compat` events marked `SlowDown`, `InternalError` and
  `ServiceUnavailable` as fatal and non-retryable.
- `--delimiter` runs no longer split segments at runtime; CommonPrefixes are
  not range-bounded, so a split parent re-listed its child's prefixes.
- A TOML `--hints-file` is sorted and de-duplicated like a plain one; an
  unsorted hand-edited file produced overlapping segments and duplicate rows.
- **An interrupt no longer races the final checkpoint.** On Ctrl-C the output
  task drained the listing channel but left it open while finalize ran, so a
  segment finishing in that window sent its last batch into a channel no one
  would read, reported itself complete, and was checkpointed; `--resume` then
  skipped it. The channel is now closed before the final drain, so a late
  batch fails its send and its segment stays unfinished.
- **Diff Parquet output is in key order**, as documented. Rows were buffered
  per DiffFlag and flushed flag by flag, so e.g. the `+` rows of a mostly-equal
  diff landed in a clump after `=` rows with larger keys, and the Key column's
  statistics could not prune.
- **Filters with ordinary nesting compile.** The depth limit counted every
  grammar rule, so `(((SOURCE.size > 1)))` was rejected as too deep. It now
  counts parentheses and prefix operators (limit 32).
- **Filters are type-checked statically.** Validation evaluated the filter
  once against zeroed properties: `100 / SOURCE.size > 1` was rejected (a
  division by zero in the probe), while `SOURCE.size > 0 && SOURCE.size`
  was accepted (short-circuit) and then evaluated to nothing for every real
  object, silently keeping all of them.
- A stdout listing whose reader goes away (`| head`) records the rows it
  streamed in the manifest instead of zero, and says the reader closed the
  pipe instead of reporting a bare write error.

## [0.31.0] - 2026-08-14

### Fixed
- **A throttled run says it was throttled.** `operation_timeout_secs` served as
  three budgets at once — the SDK's per-attempt timeout, the SDK's whole-call
  budget including its own retries and backoff, and the app's per-page
  watchdog. With all three equal, the SDK's retry sequence was always cut off
  before it could return the `ServiceError` it held, so a bucket rate-limiting
  the run surfaced as a stream timeout. The throttle counters increment where
  that error is handled, so `metrics.throttled_responses` and
  `metrics.http_error_statuses` — added in 0.30.0 for exactly this question —
  reported zero and empty under the shipped defaults, sending an operator
  after a hanging endpoint while the endpoint was saying "slow down". The SDK
  now makes one attempt per call and the segment loop owns retries, so the
  real error reaches the code that classifies and counts it.
- **`SlowDown` no longer fails a run outright.** Retryability was decided by
  `errno < ERROR_NO_BUCKET`, and `SlowDown`, `TooManyRequests`,
  `InternalError` and `ServiceUnavailable` sit above that line — so the four
  conditions S3 defines as temporary were classified with "bucket does not
  exist". A listing large enough to be throttled could be killed by the
  endpoint's own back-pressure signal. Retryability is now an explicit set.
- **Retries pause between consecutive failures.** The segment loop re-issued
  immediately, which is the wrong answer to `SlowDown` in particular: the
  endpoint has just asked for less load and an undelayed retry answers with
  more. The pause starts at `initial_backoff_secs`, doubles per consecutive
  failure and caps at 30s; an attempt that advances the segment refunds the
  budget and resets the pause, so a healthy listing that hiccups once does not
  inherit a long delay.
- **A completed run no longer leaves a resume point behind.** Runtime-split
  segments deliberately record no checkpoint progress, so a run that listed
  its whole key space still ended by saving a checkpoint claiming only some of
  its segments were done — and nothing ever removed that file. The next
  ordinary `--resume` invocation read it, skipped those segments, and wrote an
  output covering only the remainder: exit 0, `status: success`, no warning,
  and `manifest-summary --check` passing, because the manifest honestly
  described its own short artifact. No interruption was needed to reach this.
  A nightly job that always passes `--resume` was correct on its first run and
  quietly short on every run after it — reproducibly, since each later run
  skipped the same segments. A run that completes its key space now removes
  the checkpoint, because there is nothing left to resume.
- **A resumed run says that its output is partial.** The artifacts of a resume
  cover only the segments that run listed; the rest are in the output of the
  run that was interrupted. Nothing stated this — not the manifest, not a
  warning, not the docs — so pointing both runs at one `--output-parquet-file`
  silently discarded the first run's rows. The run now warns on stderr and
  records the count in the manifest under
  `checkpoint.resumed_segments_skipped`. Note what this does not do: it does
  not merge the two outputs or refuse to overwrite. Combining them is still
  the caller's job; it is no longer a silent one.
- `checkpoint.identity_fields` in the run manifest lists `filter`, which
  joined the checkpoint identity in 0.30.0 while this advertised list did not.

### Changed
- **A sustained throttle now takes about three minutes to give up, where it
  took about fifty seconds.** Consecutive retries back off instead of
  re-issuing immediately, so a run spends longer being told to slow down
  before it fails. That is the point — a transient throttle that used to kill
  a run now rides through — but it is a visible change for anything that times
  a failing run or bounds how long one may take. `s3.max_attempts` and
  `s3.initial_backoff_secs` control it.

## [0.30.0] - 2026-08-06

### Fixed
- **`--filter` now reaches every diff row, not just the paired ones.** The
  merge consulted the filter only for keys present on both sides; the `+`/`-`
  rows for one-sided keys were pushed straight to the writer. A diff filtered
  to `SOURCE.size > 1GB` still emitted every left-only and right-only object
  whatever its size — and since differences between two buckets tend to
  concentrate in exactly those one-sided keys, the filter was missing the bulk
  of the output while appearing to work. The `ignored` counter hid it: it only
  ever counted rejected pairs, so the number of excluded rows looked right.
  One-sided rows now bind the side that exists to `SOURCE`. A predicate naming
  `TARGET` cannot be evaluated for them and keeps the row, so
  `SOURCE.size != TARGET.size` still reports every one-sided difference rather
  than silently discarding the strongest kind of difference there is.
- **`--resume` no longer accepts a checkpoint written under a different
  `--filter`.** Checkpoint identity already guarded every other input that
  decides what reaches the output — prefix, delimiter, max_keys, profile,
  addressing style, mode — but not the filter. Resuming with the expression
  changed spliced rows written under the old predicate together with rows
  written under the new one, in one file that reads as a single coherent
  listing. The filter joins the identity block; a mismatch discards the
  checkpoint and starts fresh, as the other fields already did. Checkpoints
  written before this release carry no filter, so resuming one *under* a
  filter is caught, while resuming a filtered pre-upgrade checkpoint without
  one is not — that gap closes with the first checkpoint this version writes.

### Added
- **The run manifest reports endpoint pushback.** `metrics.throttled_responses`
  counts `SlowDown` / `TooManyRequests` / `ThrottlingException`, and
  `metrics.http_error_statuses` carries the error-status histogram behind it.
  The counts existed but only reached the heartbeat log, which needs `--log`
  and is not machine-readable, so a run that spent most of its wall clock
  being throttled and retried was indistinguishable in the manifest from a
  clean one. The count keys on the S3 error code rather than the HTTP status,
  because 503 also carries plain `ServiceUnavailable`. This matters more since
  0.29.0 made the retry budget per-consecutive-failure: a run held up by
  throttling is now likelier to finish, and finishing quietly is exactly the
  case that needs a number attached.
- `inputs.filter` in the run manifest records the `--filter` expression a run
  applied. Two runs over one bucket under different filters produce different
  artifacts; their manifests used to be identical.

## [0.29.0] - 2026-08-05

### Fixed
- **A segment task that dies no longer disappears quietly.** The reactor
  logged the `JoinError` and carried on, so the key range that segment owned
  was simply absent from the output while the run reported `status: success`
  with `fatal_errors: 0` — and `manifest-summary --check` passed, because the
  row counts it compares were both short by the same amount. A four-segment
  listing of eight objects returned six. In diff mode the hole was worse than
  missing rows: the merge saw the lost side's keys as absent and reported
  every one as a one-sided difference, so two identical buckets came out as a
  full-bucket delta — and when both sides lost a segment, as "no differences".
  Only a cancellation raised while the run is already quitting is treated as
  benign now; anything else fails the run.
- **A malformed ETag costs its object an ETag, not its segment.** The hex span
  was carved out with `&x[1..33]`, which panics when byte 1 lands inside a
  multi-byte character. An S3-compatible endpoint returning a 34-byte
  non-ASCII ETag took down the segment that was listing it — which, before the
  fix above, meant that range vanished from a run that still exited 0. The
  value is now indexed as bytes and an unparseable ETag falls back to
  "unavailable", which diff already reports as a difference rather than
  silently calling two objects equal.
- **`s3.max_attempts` bounds consecutive failures, not a segment's lifetime.**
  The counter was never reset, so it was a budget for *total* transient
  failures: a listing that hiccuped and recovered ten times died at the tenth
  however much ground it had covered in between. The odds of finishing fell
  the longer a run went — backwards for a tool built for large buckets. An
  attempt that advances the resume point now refunds the budget. The refund is
  keyed on the resume point rather than a page count so it stays monotonic: a
  segment that cannot advance still exhausts its retries instead of spinning
  forever.

### Changed
- **Runs that used to report success while dropping a segment now fail.** This
  is the intended effect of the first fix above, but it is a visible change
  for any pipeline that was consuming short output without noticing. A failed
  run exits non-zero and records the failure in the run manifest; `--resume`
  picks up from the last checkpoint, which never recorded the lost segment as
  complete.

## [0.28.0] - 2026-08-04

### Fixed
- **The KeySpace file is now valid CSV for every key.** Object keys may
  contain `"`, `,` and newlines — all legal S3 bytes, all of which reach the
  KS prefix column — and the writer interpolated them bare. Three objects
  whose keys held a quote and a newline produced four lines, one of them
  unparseable, while the run exited 0 and the README called the file a
  two-column CSV. Fields are now quoted per RFC 4180 with embedded quotes
  doubled. (The stdout TSV path has escaped for some time; only KS was
  missed.)
- **Zero-valued runtime knobs are rejected instead of misbehaving.**
  `--concurrency 0` listed nothing and still exited 0 — the reactor's fill
  loop never ran, so an agent reading the manifest saw an empty bucket.
  `--threads 0` and `channel.capacity = 0` panicked with exit 101, outside
  the documented exit codes. These, plus `s3.operation_timeout_secs` and
  `s3.connect_timeout_secs`, now fail validation with exit 2 and name the
  offending value.
- **An unsupported `--compression` value is rejected rather than silently
  swapped.** An unknown codec fell back to gzip — not the documented zstd
  default — while the dry-run plan still echoed the value the user typed, so
  the plan and the run disagreed about the output format.
- **A misspelled `--profile` or a malformed `--endpoint-url` now warns.** An
  unknown profile applies no preset at all (no endpoint template, no
  addressing default) and the run proceeded as if none had been requested;
  an endpoint without a scheme and host was accepted and failed only when the
  first request dispatched. Both now surface in the dry-run plan and run
  manifest warnings.

### Performance
- **The run's prefix accounting no longer copies and fully sorts every
  prefix.** `top_prefixes` cloned every key and sorted the whole set to take
  32, and the KS write cloned them again, sorted again, and allocated a
  string per row. On a bucket with a million distinct prefixes (2M objects,
  measured in isolation) that was 0.98s and 1.17s; borrowing the keys,
  selecting the top-k rather than sorting, and encoding into a reused buffer
  brings them to 0.50s and 0.61s. End to end on the local list-output
  benchmark at that shape the run went from ~5.0-6.2s to ~2.9-3.6s across
  samples, though that figure also carries the synthetic producer's own cost
  at a million distinct prefixes, so the isolated numbers above are the ones
  attributable to the tool. Buckets with few prefixes are unaffected.

### Documentation
- `docs/agent-usage.md` no longer promises `hints` "estimate summary
  metadata"; that came from the sampled-scan feature removed some releases
  ago. The plan's `status` field is now listed.
- `docs/compat-probe.md` uses a test name the probe actually emits, and spells
  out that `compatible` covers only the tests that ran — a bucket with fewer
  than three objects skips the pagination check, so `compatible` there says
  nothing about continuation-token behavior.
- `guide large-bucket` no longer pins `-c 8`, which capped a large bucket at a
  twelfth of the default concurrency and contradicted the tuning guide.

## [0.27.0] - 2026-08-04

### Performance
- **The listing task no longer sleeps a second before returning.** Once every
  segment task had joined it waited a fixed second and only then returned —
  which is what drops the last channel sender, so the data map, already parked
  with an empty queue, waited that second before it could finalize the output.
  The wait synchronised nothing: a segment task that has joined has completed
  its sends, and a closed channel still yields everything buffered before
  `recv` reports the close (now pinned by a test). Measured on a 3000-key mock
  listing: ~1.72s to ~0.73s end to end.

## [0.26.0] - 2026-08-04

### Performance
- **A run no longer holds the process open for a heartbeat after it
  finishes.** The monitor slept a full `DEFAULT_TASK_HEARTBEAT_INTERVAL_SECS`
  (5s) between checks and only tested the run's exit conditions at the top of
  its loop, so every run paid a fixed tail of up to 5 seconds regardless of
  size — three orders of magnitude more than the work itself on the
  small-bucket path v0.24.0 had just reduced to two requests. The monitor now
  polls at 100ms and still prints its heartbeat on the same 5s cadence: a
  two-request listing went from ~5.1s to ~1.1s end to end, and the mock test
  suite from ~51s to ~14s.

### Internal
- **The local S3 mock now serves connections concurrently.** It handled every
  connection on a single accept loop, so a parallel listing was served
  strictly serially: no test could distinguish a run that fans out from one
  that does not (only request counts and query shapes were observable), and
  handler-side latency could not model a slow endpoint or a hot key range.
  Connections are now served on their own threads, `max_in_flight()` reports
  the peak concurrency actually served, and a panic inside a handler — an
  assertion, typically — is re-raised on the test thread instead of reaching
  the client as a reset socket. New tests assert that a partitioned list run
  and both diff sides genuinely overlap requests.

## [0.25.0] - 2026-08-04

### Fixed
- **A `diff` whose side failed mid-listing wrote a complete-looking diff.** A
  side that fails fatally (or a Ctrl-C) closes its channels, which the merge
  cannot distinguish from that side having ended: every remaining key of the
  other side was classified one-sided, so the run left behind a structurally
  valid Parquet asserting that the unread bucket does not contain them. Only
  the non-zero exit code said otherwise. The merge now stops as soon as the
  run is aborting, and the partial output file — which parses, and that is
  exactly what makes it dangerous — is removed rather than left behind.
- **`manifest-summary --check` gave every Parquet artifact the same check
  names.** Since v0.24.0 a pooled list run records one `parquet` artifact per
  writer, so `artifact_sha256:parquet` and its siblings appeared once per
  part: the overall verdict and exit code were right, but a report keyed by
  check name could not tell which file failed, and the `parquet_schema_check`
  summary field reported whichever artifact came first. Checks after the
  first of a kind are now suffixed (`artifact_sha256:parquet#1`), the first
  keeps its existing name, and the summary field reports the worst status
  across all of them.

### Changed
- **A conventional hints cache older than 30 days now logs a warning on
  load.** Boundaries are cut points in a bucket that keeps changing — flat
  namespace boundaries are literal object keys — so an old cache still
  partitions correctly but increasingly unevenly, and nothing else would ever
  say so. The cache is still used; deleting it re-derives boundaries at
  startup.
- Removed the unused async `HttpStatusCodeTracker::inc` wrapper; callers use
  the lock-free `inc_sync` directly.

## [0.24.0] - 2026-08-03

### Fixed
- **`--resume` verified only the number of key-space segments, not which
  segments they were.** Completed segments are recorded by index, so a
  checkpoint carried over to a *different* boundary set of the same size
  marked ranges complete that were never listed — the run exited 0 with
  those keys silently missing. The size check was weakest exactly where it
  mattered most after v0.23.0: flat-namespace bisection always produces
  exactly `target` boundaries and every boundary is a real observed key, so
  two runs against a bucket that took writes in between agree on the count
  and disagree on every boundary. The checkpoint identity now carries a
  fingerprint of the boundary set its indices refer to; a checkpoint that
  does not match it (including one written without a fingerprint) is
  discarded and the run starts fresh.
- **The conventional hints cache ignored the listing prefix.** The cache was
  keyed on bucket and region alone and the `prefix` it records was never
  checked on load, so a cache generated under one prefix was reused for
  another: every boundary sorts outside the other prefix's range, leaving
  one segment holding all the keys while the rest issue empty requests.
  v0.23.0 made the collision far more likely — flat namespaces now write a
  cache too, and their boundaries are concrete object keys. Prefixed runs
  now use their own cache file (`<region>_<bucket>_<prefix-hash>_hints.toml`),
  whole-bucket runs keep the historical path, and a cache whose recorded
  prefix does not match is ignored with a warning.
- **Hierarchical (`--delimiter`) runs no longer load the conventional hints
  cache.** Startup discovery and the diff resolver already skipped hints for
  these runs; the list-mode cache load did not. Because a page's
  CommonPrefixes are not range-filtered, every cached segment re-listed the
  same prefix set: N× the requests and an N×-inflated CommonPrefix count,
  with no parallelism gained.
- **The run manifest recorded only the first Parquet output file.** A pooled
  list run scales to several writers, each streaming its own `.partN` file.
  An agent reading `outputs.parquet` processed a fraction of the listing,
  `manifest-check --verify-artifacts` reported a green `artifacts_checked: 1`
  while the rest went unverified, and the recorded artifact's own
  `parquet.row_count` (base file) contradicted `metrics.parquet_rows` (all
  parts) inside the same manifest. Every part is now an artifact, and the
  `Wrote:` summary lists them too. The part set comes from the run's own
  writer count, not from what is on disk: an explicit output path reused
  after a wider run still has that run's higher-numbered parts beside it, and
  reporting those would let verification pass over objects from an earlier
  listing.
- **An unwritable `--trace-compat` or `--output-log-file` path panicked**
  (exit 101, not one of the documented stable exit codes) instead of
  reporting the failure and exiting `OutputWrite` (5).
- **An unknown `--addressing-style` value was silently ignored**, leaving the
  run on whatever the config resolved to while looking like the flag had
  applied. It is now rejected with the accepted values.

### Performance
- **Startup no longer bisects a listing that fits in one page.** v0.23.0
  bisected any flat namespace regardless of size, and each cut costs up to
  four single-key probes: a 200-key flat bucket — one page, one request —
  paid 52 requests (37 bisection probes, one structural probe, 14 segment
  listings) and cached boundaries that pinned that shape for later runs.
  Structural discovery now reports whether its page was truncated; an
  untruncated page with no CommonPrefixes means there is nothing to
  partition, so the run lists as a single segment and caches nothing (the
  same bucket is back to 2 requests). A failed probe is never read as
  "single page", and neither is an untruncated probe page when `--max-keys`
  is smaller than the keys it returned — the probe uses the provider's
  default page size, so the run would paginate over those same keys and does
  want segments. List mode also targets one boundary per worker instead of a
  floor of eight, since runtime splitting still covers mid-run skew; `diff`
  keeps the floor because it has no runtime splitting.

### Robustness
- **Startup discovery probes now run under the `operation_timeout_secs`
  watchdog** that runtime split probes already used. They run before a single
  object is listed, so a stalled endpoint could hang the run there with no
  bound — with far more probes in flight since v0.23.0.
- **Failed discovery probes log one line** (error code, message, status)
  instead of the `{:?}` dump of the whole SDK error, response headers and raw
  body included, once per failed probe.

## [0.23.0] - 2026-07-03

### Performance
- **Flat namespaces now pre-partition at startup in list mode.** When
  structural discovery finds no CommonPrefixes, the run previously started
  as a single segment and relied on runtime splitting to ramp up (at least
  `SPLIT_MIN_PAGES` page round-trips per fan-out generation). Startup now
  bisects the flat key range with single-key probes — the same partitioner
  diff sides have used since v0.12.0, made wave-parallel in v0.22.0 — so the
  first run starts at full concurrency. The boundaries land in the
  conventional hints cache, so later runs (including `--resume`) reload
  identical segments. Runtime splitting is unchanged and still covers
  mid-run skew.
- **The run manifest no longer re-reads every output when nobody asked for
  it.** Artifact summaries (full-file SHA256, Parquet footer metadata, line
  counts — `line_count` reads the whole file into memory) were computed at
  the end of every run, even without `--agent`/`--run-manifest`, where the
  only consumer was the human `Wrote:` path summary. On a multi-GB listing
  that was minutes of tail latency plus a KS-sized memory spike, all
  discarded. Summaries are now computed only when a manifest is actually
  emitted.

- **Parquet output writes chunk-level statistics instead of per-page.**
  Readers of these listings scan whole files, so per-page min/max on the
  near-unique Key/ETag strings cost encode CPU and header bytes without
  buying pruning; chunk-level statistics keep coarse row-group pruning
  intact. Interleaved A/B on the pooled list-output benchmark (6M objects,
  4 cores): throughput at the edge of run-to-run noise (median ~4.19M →
  ~4.30M objects/sec, +2.6%, ahead in 3 of 4 rounds) with the Parquet
  output consistently ~4% smaller in every round.

### Fixed
- **A segment that crossed its boundary no longer accepts a runtime split.**
  A split proposal racing the segment's final page could be accepted after
  the boundary was already reached: the child covered a range S3 ordering
  guarantees is empty (a wasted request), and `was_split` withheld the
  fully-completed segment's checkpoint record, forcing `--resume` to re-list
  it.

## [0.22.0] - 2026-07-02

### Performance
- **Diff startup discovery now probes in parallel.** Flat-namespace bisection
  (`discover_flat_boundaries`) walked its ranges strictly serially — one
  network round-trip per candidate probe, ~100+ serial RTTs for a 64-boundary
  target — and the two diff sides then resolved one after the other. Each
  bisection level now probes all of its (disjoint) ranges concurrently, and
  the left/right sides resolve concurrently (`tokio::join!`), reducing diff
  startup from up to tens of seconds on high-latency endpoints to a few
  level-latencies. The degenerate self-diff case (same bucket and region)
  stays sequential so both sides do not race writing the same hints-cache
  file.

- **Diff merge and Parquet encode now run as a pipeline.** The merge loop
  classified keys and encoded+compressed Parquet row groups inline in one
  task, so the two CPU costs serialized. The merge now runs as its own task
  feeding flushed row batches to the Parquet writer over a small bounded
  channel (the pipeline depth), overlapping classification/ingest with
  encode+compress. `run_diff_merge`'s signature and semantics are unchanged
  (all rows are written before it returns). Interleaved A/B of
  `benchmark-local --benchmark diff-output` (3M objects, mixed shape,
  4 cores): ~1.8M → ~2.8M objects/sec (+60%, up to 2× on quiet runs). Also
  removed the ordering guard's per-object `last_key` String allocation by
  reusing one cursor buffer. The merge checks for a stopped writer every
  iteration, so a Parquet write failure (disk full, permissions) aborts the
  merge — and the upstream S3 listing — immediately instead of at the next
  flushed batch (or never, when a diff filter ignores the remaining pairs).
  From PR review.

- **Prefix accounting folds runs of equal prefixes.** Listing batches arrive
  in S3 key order, so consecutive objects overwhelmingly share a prefix; the
  KS prefix accounting on the list ingest paths (Parquet workers, stdout
  TSV/NDJSON, summary-only) previously paid one HashMap hash+lookup per
  object. A small run folder now coalesces each run into one map update,
  replacing the per-object lookup with a string compare against a reused
  buffer. Interleaved A/B on the TSV list-output benchmark (8M objects,
  4 cores): run-heavy input (`--prefixes 1`) ~3.6M → ~4.0M objects/sec
  (+12%); the artificial zero-run worst case (`--prefixes 128`, adjacent
  prefixes never repeat) stays within run-to-run noise.

### Fixed
- **Filtered runs reported different KS counts and metrics per output
  format.** The Parquet list path recorded prefix/byte accounting for every
  received object (pre-filter) while the stdout TSV/NDJSON and summary-only
  paths counted only objects that passed `--filter`, so the same filtered
  scan produced a KS file that disagreed with the Parquet artifact beside it
  and manifest `bytes_total`/`unique_prefixes`/`top_prefixes` that changed
  with the output format. All list paths now count post-filter: the KS file
  describes the output artifact. (Diff KS is a separate engine and keeps its
  documented legacy semantics — every merged key counts, including
  filter-ignored pairs.)
- **A fatal segment error tore down the run through the wrong lifecycle
  signal.** A non-retryable segment failure cleared its side's
  run-lifecycle bit while sibling segments were still listing; the data map
  read that as "all list tasks done", finalized early, and the siblings then
  died on "channel closed" errors — burning retry requests and inflating
  `fatal_errors` past the one real failure. The fatal path now fails the run
  fast via the global quit signal, and shutdown-induced errors (aborted
  siblings, closing channels) are no longer counted or retried as segment
  failures.
- **The retry cursor now advances over CommonPrefixes-only pages.** In
  delimiter mode a page can contain only `CommonPrefixes` (no `Contents`);
  the resume cursor previously advanced only on real keys, so a transient
  connection failure after such pages retried from many pages back — and if
  the failure was persistent at the same spot, the retry made no progress at
  all and exhausted its budget. The cursor now also advances over the last
  CommonPrefix, which is safe: a prefix sorts before every key it covers,
  and those keys are rolled up into the prefix entry, never emitted as rows.
- **`--start-after` combined with cached hints duplicated output rows.** With a
  conventional hints cache present (written automatically by startup discovery
  on any previous run of the bucket), every hint segment overrode its start
  with the CLI `--start-after` key, so segments listed overlapping ranges: keys
  were written to the output multiple times and the same range was re-listed
  once per segment (request amplification up to the segment count).
  `--start-after` is now consistently single-chain, matching the
  `--continuation-token` guards from v0.1.16: the cached-hints load is skipped
  (logged), and the explicit conflicts `--hints-file` + `--start-after` and
  `--resume` + `--start-after` are rejected at CLI validation before any S3
  request. From a performance-focused code review, confirmed by a local-mock
  reproduction.
- **Periodic checkpoint saves never ran during a healthy listing run.** The
  every-30s save was evaluated only when `JoinSet::join_next` returned — i.e.
  when one of the few long-lived tasks (list/data_map/mon) finished — and its
  `all_list_tasks_is_running` condition is false by then, so the "periodic"
  save was unreachable in steady state and a crash (OOM, kill, power loss)
  lost all `--resume` progress. The wait loop now runs a real 30-second ticker
  (`tokio::select!` over `join_next` and the tick), saving under the same
  conditions as before.
- **An interrupt could drop received batches that the checkpoint recorded as
  completed.** On Ctrl-C the data-map quit path finalized immediately, dropping
  batches still buffered in the channel; segments whose batches were dropped
  could already be recorded as completed by the final checkpoint save, so a
  later `--resume` skipped them forever — a silent hole in the combined output.
  All three list data-map paths (Parquet streaming, stdout TSV/NDJSON,
  summary-only) now drain already-buffered batches before finalizing on quit,
  exactly like the normal completion path always did.

## [0.21.0] - 2026-06-17

### Changed
- **BOS is now treated as a fully S3 ListObjectsV2-compatible endpoint.** Baidu
  BOS has fixed its historical service-side incompatibility (it restarted the
  listing from `start_after` when a `continuation-token` was also present,
  ignoring the token). With the service-side bug resolved, all BOS-specific
  defenses are removed:
  - Startup structural discovery no longer excludes the `bos` profile, so a
    first-run BOS scan lists in parallel like every other endpoint.
  - The diff-side hints resolver no longer excludes the `bos` profile, so
    hinted multi-segment diff runs on BOS as it does on AWS S3 and MinIO.
  - Removed the `warn_bos_hinted_segments` warning and its call sites, and the
    "non-authoritative"/"no pagination workaround" wording from the `bos`
    endpoint-profile metadata, the `guide bos` quickstart, and the `init`
    config warnings.
  Runtime splitting was never profile-gated in code (it keys only on
  diff-mode / `--start-after` / `--continuation-token`); the documentation now
  matches that. No new flags, no pagination workaround, and no change to the
  hot listing path.

### Documentation
- Added `docs/validation-results/bos-listobjectsv2-compatibility-resolved-20260617.md`
  recording BOS's fix, and added "superseded" pointers to the pre-fix
  2026-05-14 BOS notes (retained unchanged as historical evidence).
- Updated `AGENTS.md`, `README.md`, `docs/endpoint-profiles.md`,
  `docs/agent-usage.md`, `examples/README.md`, and `examples/bos-basic-list.sh`
  to state BOS is fully ListObjectsV2 compatible.

## [0.20.0] - 2026-06-15

### Fixed
- **Root-segment retry could silently drop keys sorting before `/`.** On a
  retryable error on a segment's first page (before any key was emitted), the
  resume key fell back to the literal `"/"`. For the root segment (whose lower
  bound is empty) this skipped real keys that sort before `/` (e.g. keys
  starting with `!`, `#`, `-`, `.`). The resume key now stays empty in that
  case, so the retry lists from the segment's true start. (Non-root segments
  were unaffected — they already resume from their real start.) From an
  architecture review.

### Changed
- **Runtime split-probe requests now have a timeout.** The delimiter and
  flat-cut probes that drive runtime segment splitting issued ListObjectsV2
  without the per-operation `timeout` the main page loop uses, so a wedged probe
  could pin a segment's split state and leak a probe-budget slot indefinitely.
  Probes now use the same `operation_timeout_secs` watchdog.
- **A cancelled task no longer inflates the run manifest's `fatal_errors`.**
  Tasks cancelled during shutdown (e.g. a clean Ctrl-C aborting in-flight work)
  were counted as fatal errors, leaving `metrics.fatal_errors > 0` on a clean
  interrupt and tripping `manifest-summary --check`. Only genuine task panics
  are now counted.

### Internal
- Removed a dead `if/else` whose branches were identical (output filename), and
  skipped the per-tick whole-map page scan in the fan-out governor when no
  sample window has elapsed. No behavior change.

### Documentation
- Added a `## License` section to `README.md` (Apache-2.0, linking `LICENSE`/`NOTICE`).
- Replaced the stale "Supported versions" table in `SECURITY.md` (it listed
  `0.1.x`) with a churn-free "latest release is supported" statement.
- `CONTRIBUTING.md`: fixed the `YOUR_ORG` clone placeholder (→ `hxddh`), the
  `master` → `main` default branch, a broken `../README.md` link, and the stale
  "clippy not yet enforced in CI" note (it is enforced); added an inbound-license
  (Apache-2.0) statement; relabeled `cargo check` as a type check.
- Trimmed version-archaeology from `docs/benchmarking.md` (per-old-release
  benchmark pointers) and `docs/local-s3-mock.md`.
- **Removed 13 superseded, orphaned dev micro-benchmark / code-review notes from
  `docs/validation-results/`** (v0.1.x–v0.2.x dated artifacts that nothing
  referenced). Kept the six endpoint/provider-validation reports (AWS/MinIO/BOS
  baselines, the validation summary, and the BOS pagination note), which retain
  reference value. Removed files remain in git history.

## [0.18.0] - 2026-06-15

### Changed
- **Relicensed from MIT to Apache-2.0.** Future versions are distributed under
  the Apache License 2.0, which adds an explicit patent grant and
  patent-retaliation clause, an explicit no-trademark-grant (protecting the
  project name), and clearer contribution terms — while remaining permissive,
  OSI-approved, and commercial-friendly (no adoption cost versus MIT). The
  `LICENSE` file is the verbatim Apache-2.0 text and a `NOTICE` file carries the
  copyright. This change is not retroactive: all previously published releases
  (v0.5–v0.17) remain available under the MIT license they shipped with.
- **The S3 client now identifies itself in the User-Agent.** Requests previously
  carried only the default AWS SDK UA (`aws-sdk-rust/… os/… lang/rust/…`), so the
  tool was indistinguishable from any generic SDK app in provider logs. The
  client now sets an app name, adding `app/s3-turbo-list` to the UA — useful when
  validating against many S3-compatible providers and for identifying the tool's
  traffic. No other request behavior changes.
- **Corrected the declared MSRV.** `rust-version` was `1.75`, but the AWS SDK
  dependency already requires Rust `1.91.1`, so the project could not actually
  build on `1.75`. Updated `rust-version` to `1.91.1` to match reality. Release
  binaries are built with current stable (1.96.0 at v0.17.0), well above this.

## [0.17.0] - 2026-06-15

### Performance
- **Optimized the release build profile.** Release binaries shipped from a plain
  `cargo build --release` with no `[profile.release]`, so they were unstripped,
  un-LTO'd, and built with the default 16 codegen units. Added a profile that
  strips symbols, enables thin cross-crate LTO, and uses a single codegen unit.
  Measured result: the linux-x86_64 binary drops **38.97 MB → 25.78 MB (−34%)**,
  a smaller download and install for every user. Throughput is unchanged — an
  interleaved A/B of the synthetic list-output benchmark on the same host showed
  the optimized build neutral-to-marginally-ahead, well within run-to-run noise
  (no regression). `panic` is left at the default (unwind) so Ctrl-C handling and
  tests are unaffected; the full test suite passes under `--release`. The CI
  per-platform release build takes a few minutes longer (LTO link time), a
  one-time cost per release.

## [0.16.0] - 2026-06-15

### Removed
- **Deleted a cluster of dead `pub` helpers** that lingered behind misleading
  `#[allow(dead_code)]` "Phase 5" annotations with zero callers (verified by
  `cargo build` + the full test suite + `clippy -D warnings`): the no-op
  `ObjectFilter::compile` stub (which still referenced the Rhai engine removed
  back in v0.3.0), `CheckpointJournal::new`, `FlatRuntimeError::errno` and
  `FlatRuntimeError::with_http_status_code_tracker`,
  `KeySpaceHints::completed_indices`, `ObjectKey::as_bytes`, and three unused
  constants (`KB`, `GB`, `OBJECT_PROPS_FLAG_S3_DIR_BUCKET`). Also dropped stale
  `#[allow(dead_code)]` attributes from helpers that are in fact live
  (`AsyncParquetOutput::total_rows`, `KeySpaceHints::is_empty`, `core::MB`).
  Internal only — no CLI, output-format, or on-disk change.

### Documentation
- `examples/README.md`: the `diff-basic.sh` file-index row now lists the `.ks`
  companion output (diff writes a keyspace file too, not just the Parquet).
- `docs/trace-reference.md`: documented the `first_key` / `last_key` page fields
  that the tracer emits but the table omitted.

## [0.15.0] - 2026-06-15

### Performance
- **Per-object ETag parse uses a byte index instead of a char walk.** The
  multipart-ETag check did `etag.chars().nth(33)`, which decodes UTF-8 from the
  start of the string on every multipart object; ETags are ASCII, so this is now
  a direct `as_bytes().get(33)` lookup. Trivial but on the per-object hot path
  (multipart-heavy buckets).

### Removed
- **Trimmed the hints-file detection field lists.** `TOML_FIELDS` /
  `TOML_ASSIGNMENT_FIELDS` (used only to detect the TOML cache format and reject
  leaked TOML in plain files) still enumerated ~13 fields removed across
  v0.8–v0.14 (`sampled_*`, `segment_estimates`, `total_objects`, `scan_mode`,
  …), plus a dead `[[segment_estimates]]` table-header special-case. Reduced to
  the fields the current format writes. On-disk-safe: every cache the tool has
  ever written carries a `boundaries = [` array, which detection short-circuits
  on, so older caches still load (serde already ignores unknown keys).
- **Removed two dead `#[allow(dead_code)]` functions** with no callers:
  `AsyncParquetOutput::flush_row_group` and `GlobalState::data_map_task_is_running`.

### Documentation
- Corrected the remaining stale "authoritative single-segment diff" claims that
  contradicted the parallel-per-side behavior fixed elsewhere in v0.12.0/v0.14.0:
  `docs/endpoint-profiles.md`, the `diff-safe` guide summary, and two source
  comments. Renamed the now-misleading `diff_single_segment_hints_plan` →
  `diff_per_side_hints_plan`.
- Removed the stale `total_objects` / `scan_mode` fields from
  `examples/hints-file-toml.sh` (the example was missed by the v0.14.0
  `docs/tuning.md` fix).
- Fixed a broken README anchor in `INSTALL.md` (`#output-modes` → `#output`) and
  repointed the BOS-limitation reference in `examples/README.md` to
  `docs/endpoint-profiles.md` (the README "Known limitations" section no longer
  carries it).

## [0.14.0] - 2026-06-14

### Performance
- **Bounded the Parquet writer pool's aggregate output buffer.** Each writer
  used a fixed 100 MB `BufWriter`; with the v0.13.0 adaptive pool scaling to
  `min(cores, 32)` writers, a many-core host could allocate up to ~3.2 GB of
  output buffers. Per-writer buffer is now 8 MB, so the pool's aggregate stays
  ~256 MB at full fan-out — making the multi-writer path safely usable on
  many-core but modest-memory machines without ballooning resident memory. The
  `AsyncArrowWriter` already buffers and flushes whole row groups, so this outer
  buffer only coalesces large sequential writes; shrinking it does not affect
  throughput (local A/B on the synthetic list-output benchmark: 8 MB and 100 MB
  were within run-to-run noise — the page cache absorbs the writes and the
  fast-store path is CPU-bound on encode+compress).

### Removed
- **Dropped vestigial fields from the hints cache.** `HintsCache` still wrote
  `total_objects` (always `0`) and `scan_mode`/`estimate_mode` (always the same
  `"structural"`), survivors of the v0.12.0 slimming that nothing read for
  behavior. They are gone from the written file and from the `doctor
  --hints-file` report (JSON and human output). On-disk-safe: older cache files
  that still contain these keys (or the long-removed sampled-scan fields) parse
  fine — the extra keys are ignored.

### Documentation
- Fixed the hints TOML example in `docs/tuning.md` to match what startup
  discovery actually writes (no more stale `total_objects = 50000` /
  `scan_mode = "full"`), and noted that legacy fields are accepted-and-ignored.
- Rewrote the stale `diff` paragraph in `docs/agent-usage.md`: diff partitions
  and lists each side in parallel (dry-run reports
  `hints.source = "diff_per_side_automatic"`) and streams a bounded ordered
  merge — replacing the contradictory "single-segment comparison" and
  "comparison map in memory" wording that conflicted with the README.

### Tests
- Added a self-diff integration test asserting that diffing two identical sides
  classifies every row as equal (`DiffFlag = 0`) with no dropped or mis-flagged
  keys.

## [0.13.0] - 2026-06-14

### Performance
- **Parquet list output now parallelizes adaptively.** A single writer encoding
  and compressing Parquet caps throughput well below what a non-rate-limited
  store can feed on a many-core machine (local benchmark: ~2.2M obj/s Parquet vs
  ~4.8M obj/s for cheap text output on the same input — the writer is the
  bottleneck). The data-map task is now a coordinator over a pool of writer
  tasks: each writer reports its CPU-busy time, and while the writers are busy
  ≥85% of the time (they, not the input, are the limit) the coordinator adds a
  writer — up to the machine's core count — each streaming its own part-file
  (`<name>.partN.parquet`). On a rate-limited store the writers idle and the
  pool stays at one writer, so output is a single file exactly as before (no
  flag, no config). Local benchmark on 4 cores with a no-limit feed: Parquet
  throughput 2.22M → 4.50M obj/s (2.0×). Part-files read transparently as a
  directory in pandas/duckdb/pyarrow; the `.ks` counts and run metrics are
  merged across writers. Streaming TSV/NDJSON and `diff` output stay
  single-writer by nature.

## [0.12.0] - 2026-06-14

### Performance
- **`diff` now fans out a flat diff side.** Diff cannot use list mode's runtime
  splitting (its ordered merge needs a fixed, key-ordered segment set up front),
  so a side that is a flat namespace previously listed as one serial segment —
  the largest remaining diff performance gap. When structural discovery finds no
  `CommonPrefixes`, diff now bisects the key range with single-key probes up
  front (reusing the same flat-cut logic runtime splitting uses) to produce a
  static, key-ordered partition of real observed keys, so the side lists in
  parallel. The merge is unchanged and validates each segment's ordering at
  runtime. No new flags or config.

### Removed
- **Slimmed the hints cache format.** After the auto-hints/discover-prefixes/
  hints-merge/sampled-scan removals, `HintsCache` carried 10 fields that nothing
  populated. Removed them along with the dead `SegmentEstimate` struct and the
  estimate-summary machinery (~170 lines). `doctor --hints-file --json` no
  longer emits the dead fields. On-disk-safe: old cache files with the removed
  keys still parse (the fields are simply ignored).

### Documentation
- Reworded README known-limitation #1 (flat diff sides now partition).
- Fixed the stale `recipes` command name printed by `guide <unknown-topic>`
  (now `guide index`) and the lingering "auto-hints" wording across CLI help,
  log lines, and comments (the command was removed; these are startup
  discovery).
- Trimmed redundancy across the user-facing docs: removed the duplicated
  first-run and agent-preflight blocks from `INSTALL.md`, merged the two
  overlapping trace sections in `docs/agent-usage.md`, and dropped
  version-archaeology and a stale `0.2.x` stability note from `docs/tuning.md`
  and `docs/compat-probe.md`.

## [0.11.0] - 2026-06-14

### Removed
- **Removed the hidden `--force-path-style` global flag.** It was deprecated in
  v0.9.0 in favor of `--addressing-style path`, which sets the same behavior.
  The internal addressing machinery and the `s3.force_path_style` config field
  are unchanged.
- **Removed `doctor --local-only`.** `doctor` never contacts S3 (that is
  `compat-probe`'s job), so the flag only toggled a check label. `doctor` is now
  unconditionally a local preflight; its `network` check always reports
  `skipped`, and the redundant `local_only` field is gone from the JSON report.

### Documentation
- **Rewrote `README.md`** for concision and accuracy: current command forms
  throughout (no removed subcommands or flags), a refreshed third-party OSS
  benchmark figure, the throughput-aware fan-out behavior, and the
  `AWS_PROFILE` vs `--profile` distinction stated once.
- Fixed stale command references in `INSTALL.md` (`recipes` → `guide`,
  `doctor --local-only` → `doctor`) and across `docs/` and `examples/`.
- Renamed `examples/hints-validate.sh` → `examples/validate-hints.sh` (the
  `hints-validate` command was folded into `doctor --hints-file` in v0.10.0).

## [0.10.0] - 2026-06-14

### Performance
- **Runtime split fan-out is now throughput-aware.** v0.9.0 made fan-out fast
  and multi-candidate, which is the right move when added concurrency keeps
  buying throughput — but a single bucket has a request-rate ceiling, and on
  QPS-limited providers fast fan-out drove high-`--concurrency` runs past the
  saturating point into oversubscription, raising per-request latency.
  Third-party OSS testing showed `-c 24`/`-c 64` regressing 8–16% while `-c 8`
  was unchanged. The reactor now samples run-wide page throughput and caps
  fan-out at the highest concurrency still raising it, reopening the ceiling
  whenever throughput climbs again. Long-tail refill and genuinely high-QPS
  buckets are unaffected; only oversubscription is trimmed. `--concurrency`
  becomes an upper bound rather than a target, matching the documented
  single-bucket request-rate ceiling. No new flags or config.

### Removed
- **Removed the `trace-summary` subcommand.** Its purpose was offline segment
  re-balancing, which runtime splitting now handles automatically. The
  `--trace-compat` flag still writes the raw JSONL (documented in
  `docs/trace-reference.md`) for manual inspection.
- **Removed the `profiles` subcommand, folding it into `guide`.** `guide
  <provider>` (aws/minio/r2/b2/oss/bos) now prints the quickstart plus that
  provider's endpoint-compatibility facts in one place. The underlying profile
  presets (applied by `--profile` and `init-config`) are unchanged.
- **Removed the `hints-validate` subcommand, folding it into `doctor`.** Run
  `doctor --hints-file <file>` to validate a hints file; the report appears in
  both human and `--json` doctor output. `hints::inspect_hints_file` and
  `--hints-file` for listing are unchanged.

## [0.9.0] - 2026-06-13

### Performance
- **Runtime split fan-out is now event-driven and multi-candidate.** The
  reactor previously probed at most one segment per one-second tick, so
  cold-start parallelism on flat/unstructured namespaces — where startup
  discovery finds no `CommonPrefixes` and runtime splitting is the only fan-out
  mechanism — ramped at roughly one segment per second, leaving the run far
  under the provider's request-rate ceiling. It now probes the busiest
  candidates at a 200ms cadence up to the idle-slot budget (counting in-flight
  probes so total outstanding probes never exceed idle capacity), reaching full
  concurrency in a few page round-trips instead. Structured buckets are
  unchanged (startup discovery still seeds them).

### Removed
- **Removed the `hints-merge` subcommand.** With auto-hints and
  discover-prefixes gone, nothing produces multiple hints files to merge.
  `hints-validate` and `--hints-file` are unchanged.
- **Removed `config-inspect`, folding it into `doctor`.** `doctor` already
  covered the environment view; its report now also carries `resolved_config`
  and `config_source` in both JSON and human output. Use
  `doctor --local-only --json` for local inspection.

### Changed
- **Consolidated `recipes`, `cheatsheet`, and `quickstart` into one `guide`
  command.** A bare `guide` prints the overview, a provider name
  (aws/minio/r2/bos) prints that quickstart, and any other topic is a recipe
  name (`index` lists them).
- **Hid `--force-path-style` in favor of `--addressing-style path`.** The flag
  remains honored for compatibility but no longer appears in `--help`; the
  documented canonical form is `--addressing-style path`.

## [0.8.0] - 2026-06-13

### Removed
- **Removed the `auto-hints` and `discover-prefixes` subcommands** (deprecated
  in 0.7.0). Startup structural discovery and runtime splitting partition
  buckets automatically with zero flags, so the separate sequential-scan
  commands no longer earned their surface area. Their config section
  `[auto_hints]` (`sample_threshold`, `max_prefix_depth`, `max_prefix_entries`)
  is gone as well. Existing hints caches, `--hints-file`, `hints-validate`,
  and `hints-merge` keep working unchanged.

### Changed
- **Reduced the default retry backoff** `s3.initial_backoff_secs` from `30` to
  `1`. A single throttle (HTTP 503 `SlowDown`) previously added 30+ seconds of
  wall-clock to a run; the SDK still grows the delay exponentially across
  `max_attempts`, so transient throttling recovers quickly without a
  tail-latency spike.

### Documentation
- Documented the single-bucket `ListObjectsV2` request-rate ceiling in
  `docs/tuning.md`: once enough segments saturate the provider's per-bucket
  request rate, additional `--concurrency`/`--threads` cannot raise throughput.
  Added tuning guidance and corrected stale auto-hints references across the
  README, tuning, and agent-usage docs.

## [0.7.0] - 2026-06-13

### Changed
- **Diff lists both sides in parallel.** Each side partitions
  automatically (cached hints or startup discovery, the same sources as
  list mode) and lists its segments concurrently; the merge consumes each
  side's segment outputs in key order, so the ordered merge-join engine —
  including its loud-failure ordering guard — is unchanged. Memory stays
  bounded by the per-segment prefetch windows (4 batches each, at most 32
  segments in flight per side). Diff on a 1M-object bucket previously paid
  full sequential listing time per side. `--hints-file`/`--resume` remain
  rejected for diff; the dry-run hints plan `source` for diff is now
  `diff_per_side_automatic`.
- Deprecated `auto-hints` and `discover-prefixes`: startup discovery and
  runtime splitting cover both commands' use cases, and auto-hints' full
  sequential scan is often slower than simply running the listing. Both
  warn on invocation and will be removed in a future release;
  `--hints-file`, `hints-validate`, and `hints-merge` stay.


## [0.6.1] - 2026-06-12

Replaces v0.6.0, whose release pipeline was halted by a timing-flaky CI
test (the tag exists but no assets were ever published). No functional
difference from the intended 0.6.0; the flat-split integration test now
uses a wide enough window for slow CI runners.

### Added
- Flat-range runtime splitting: ranges without CommonPrefix structure can
  now split too. Candidate cuts are derived from the segment's cursor — a
  real key inside the live region — by bumping one character at several
  tail depths; each candidate costs one max_keys=1 request and the first
  real key returned inside the range becomes the cut. Third-party OSS
  benchmarks showed structureless prefixes capping real parallelism at the
  bucket's top-level prefix count (2.3x with 80% of concurrency idle);
  flat and skewed buckets alike now fan out until concurrency is used.
- Region-derived profile endpoints: `--profile oss/bos/b2` now template
  the endpoint from `--region` (`{region}.aliyuncs.com`,
  `s3.{region}.bcebos.com`, `s3.{region}.backblazeb2.com`), removing
  `--endpoint-url` from everyday commands for these providers. This also
  fixes `bos` previously hard-coding the `bj` endpoint for every region.
  Explicit endpoint values always win; the generic no-profile path is
  unchanged.

### Changed
- `runtime.worker_threads` defaults to the machine's CPU count instead of
  a hard-coded 10; benchmarks showed oversubscribing a 2-vCPU host
  degrades throughput.
- `compat-probe` reads the global `--endpoint-url` flag, fixing the flag
  inconsistency third-party testers reported; the subcommand-local
  `--endpoint` remains as an override and is now optional.
- Documentation refreshed: defaults-first tuning guidance, region-derived
  profile examples, benchmark scenario descriptions aligned with the
  streaming merge engine.

## [0.5.0] - 2026-06-12

### Changed
- **Recursive listing is now the default** (`--delimiter ''`). The S3
  ListObjectsV2 API itself defaults to no delimiter, the performance path
  (startup discovery, runtime splitting, parallel segments) only engages on
  recursive runs, and every documented example carried the boilerplate
  override. Hierarchical listing remains available via `--delimiter '/'`.
  Checkpoints recorded with the old default no longer match the new
  identity and are discarded with a warning, never mis-resumed.
- **Diff streams as an ordered merge-join.** Each side is an authoritative
  single segment, so its keys arrive in S3 lexicographic order; merging the
  two ordered streams classifies every key on the fly and streams rows
  straight to Parquet. Memory is bounded by channel buffers instead of the
  combined object count (2M-object diff: 375 MB → 63 MB peak RSS, flat as
  buckets grow), and local diff benchmarks run +65% (diff-map) to +148%
  (diff-output) faster. Classification semantics, DiffFlag values, equal-row
  output, and KS counts are unchanged. A side returning keys out of
  lexicographic order now fails the run loudly instead of producing a wrong
  diff. `benchmark-local --benchmark diff-map` now measures the merge plus
  row encoding against a null writer (its `parquet_rows` metric is no
  longer zero).

### Removed
- `hints-rebalance` (deprecated in 0.4.0): runtime long-tail splitting
  covers its use case. Also removes its five tuning flags, the example
  script, and docs references.
- The dead `auto_hints.min_segment_size` TOML knob (never read by any
  algorithm) and its config-inspect/plan JSON field.
- The legacy in-memory diff machinery (PrefixMap/ObjectMap and the match
  state machine), ~500 lines net.
- `docs/endpoint-validation-plan.md` moved into `docs/validation-results/`
  as a dated historical document.

## [0.4.0] - 2026-06-12

### Added
- Runtime long-tail segment splitting: when a list run has idle concurrency
  and one segment proves to be a long tail, a delimiter probe over the
  cursor's ancestor directories finds a real CommonPrefix boundary and the
  segment splits cooperatively — the right half becomes a new parallel
  child segment, recursively.  Skewed buckets no longer serialize behind
  their largest prefix.  Splitting never applies to diff,
  `--start-after`, `--continuation-token`, or `bos`-profile runs, and
  ranges without prefix structure keep running unsplit.  Split segments
  conservatively do not record checkpoint progress.

### Changed
- Removed the last per-object allocation from the list ingest hot path by
  moving SDK-owned key Strings into batches instead of copying them.
- Deprecated `hints-rebalance`: runtime splitting covers its use case
  without a manual trace-analysis loop.  The command still works but warns,
  and will be removed in a future release.
- Slimmed INSTALL.md to installation, credentials, and provider setup;
  output/hints/checkpoint details now live in the README and
  `docs/tuning.md` (also fixes stale compression and diff notes).
  Tightened AGENTS.md and removed machine-specific paths.
- Removed the ineffective `release-dispatch.yml` workflow.

### Fixed
- `--dry-run` now validates `--filter` expressions, failing with exit
  code 2 at plan time instead of only at run time.

## [0.3.0] - 2026-06-11

### Added
- Startup structural discovery: flat (`--delimiter ''`) list runs without
  hints now probe the bucket's CommonPrefix structure at startup (a bounded
  BFS of single-page delimiter probes) and list the discovered segments in
  parallel.  First runs no longer require a prior `auto-hints` invocation.
  Discovered boundaries are persisted to the conventional hints cache so
  subsequent runs — including `--resume` — reload identical segments.
  Disabled automatically for `--no-auto-hints`, explicit `--hints-file`,
  `--start-after`, `--continuation-token`, diff mode, and the `bos` profile
  (documented provider-side pagination incompatibility).

### Changed
- Replaced the Rhai-based `--filter` engine with a direct expression
  parser/evaluator.  The accepted grammar, validation errors, and exit-code
  behavior are unchanged; per-object evaluation no longer pays interpreter
  dispatch or per-call scope allocations, and dropping the dependency makes
  the binary smaller and builds faster.
- Removed per-object allocations from the list ingest hot path: resume keys
  are tracked once per page, diff-mode batches are grouped by contiguous
  prefix runs without an intermediate HashMap, and key decoding reuses the
  key's allocation.
- Relaxed atomic memory ordering on informational counters (error/timeout
  tallies, data metrics, HTTP status tracker).
- Hid the developer-only `benchmark-local` subcommand from `--help` output;
  it remains available and unchanged for benchmarking scripts.
- Slimmed README to the product surface; moved the trace schema to
  `docs/trace-reference.md` and segmented-listing/hints details to
  `docs/tuning.md`.  Documented the frozen CLI surface in CONTRIBUTING.

### Fixed
- Resume journals whose segment count no longer matches the current hints
  are discarded with a warning instead of silently skipping the wrong
  segments.

## [0.2.20] - 2026-06-11

### Changed
- Treat `--delimiter ""` as recursive ListObjectsV2 listing by omitting the
  delimiter request parameter, improving compatibility with S3-compatible
  providers that reject `delimiter=`.
- Added dry-run guidance when a list run falls back to a single ListObjectsV2
  chain, making the hints-based high-throughput path easier to identify.
- Documented third-party OSS hints benchmarks and the recommended
  `auto-hints` plus moderate-concurrency list workflow for large buckets.

## [0.2.19] - 2026-06-11

### Changed
- Improved default list-mode Parquet throughput by using larger row groups and
  the faster default `zstd(1)` compression level.
- Reduced list-mode Parquet writer overhead by accumulating rows into
  row-group-sized Arrow batches before writing.
- Avoided disabled S3 trace event construction on the list path unless
  compatibility tracing or S3 debug logging is enabled.

## [0.2.18] - 2026-06-11

### Changed
- Reduced list-mode Parquet ETag rendering overhead by formatting ETags into a
  fixed stack buffer before appending them to Arrow string builders.

## [0.2.17] - 2026-06-07

### Changed
- Reduced list-mode output filtering overhead by using a lightweight list-only
  inclusion check instead of the diff-oriented final status state machine.

## [0.2.16] - 2026-06-06

### Changed
- Reduced list-mode Parquet ingestion overhead by folding prefix/byte
  accounting into the writer selection pass.
- Removed the Parquet writer's per-batch key-length pre-scan, keeping list
  output on a single main batch traversal.

## [0.2.15] - 2026-06-06

### Changed
- Reduced list-mode Parquet output overhead by building Arrow arrays directly
  from incoming batches and avoiding the intermediate filtered row vector.
- Reused an ETag rendering buffer in the Parquet writer, avoiding per-row ETag
  string allocation on the list output hot path.

## [0.2.14] - 2026-06-06

### Changed
- Benchmark wrapper scripts now use the release build script when the default
  release binary is missing, so `BUILD_MODE` workarounds are consistent with
  release builds.
- Benchmark wrappers now fail clearly when an explicit `BIN` points to a
  non-executable path instead of silently building another binary.
- Documented benchmark `BUILD_MODE` and `BIN` usage, and added benchmark smoke
  commands to the release-check recipe.

## [0.2.13] - 2026-06-06

### Changed
- Reduced release-version maintenance by replacing versioned install/build
  examples with template-based asset names.
- Release asset workflow now requires an explicit tag and checks it against
  `Cargo.toml` before building.
- Release preflight checks now flag stale hard-coded release asset versions
  instead of requiring docs and agent notes to repeat the current version.

## [0.2.12] - 2026-06-05

### Changed
- Inlined the remaining diff lifecycle log messages and removed the placeholder
  `diff` library module plus its trivial integration test.
- Replaced the long README roadmap table with a compact current-direction note.

## [0.2.11] - 2026-06-05

### Changed
- Clarified that `diff` is authoritative single-segment by design and removed
  roadmap language that implied future hinted multi-segment diff support.
- Release asset finalization now generates and uploads the linux-aarch64
  single-file checksum expected by the published release verifier.

## [0.2.10] - 2026-06-05

### Added
- Added `benchmark-local --diff-shape mixed|all-equal|all-changed` for local
  diff-output benchmarks, keeping the benchmark-only shape selection separate
  from real S3 diff execution.

## [0.2.9] - 2026-05-31

### Added
- Added `benchmark-local --benchmark diff-output` to measure local diff
  data-map construction plus Parquet/KeySpace output with mixed synthetic
  equal, plus, minus, and changed objects without cloud requests.
- Added large mixed diff output regression coverage for DiffFlag distribution,
  Parquet row counts, and sorted KeySpace counts.

### Changed
- Reduced diff dump-stage allocation by classifying per-prefix objects directly
  from the object map instead of first cloning a full object snapshot.

## [0.2.8] - 2026-05-31

### Added
- Added `benchmark-local --benchmark diff-map` to measure local diff data-map
  construction throughput with synthetic left/right inputs and no cloud
  requests.

### Changed
- Replaced the single-consumer diff data-map's `DashMap` storage with
  `HashMap`-backed maps guarded by local mutexes, reducing per-insert overhead
  without changing diff output semantics.

## [0.2.7] - 2026-05-31

### Added
- Added `benchmark-local --producers` and producer send-wait reporting to help
  measure local data-map channel backpressure without contacting S3 endpoints.

### Changed
- Reduced list output hot-path prefix accounting overhead by borrowing object
  prefixes, avoiding discarded object-name allocations, and using hash-based
  prefix aggregation while preserving sorted KeySpace output.

## [0.2.6] - 2026-05-26

### Added
- Added stable `compat-probe` diagnostic codes and next-step recommendations
  for common S3 service errors, HTTP status classes, transport failures,
  timeouts, invalid responses, and pagination metadata inconsistencies.
- Added reproducibility metadata to `scripts/benchmark-output-formats.sh`
  reports, including git commit, dirty state, platform, Rust host, build
  profile, binary path, compression settings, timestamp, and command template.

### Fixed
- Strengthened stdout row-format regression coverage for empty TSV/NDJSON
  list results so empty buckets do not emit blank rows.

## [0.2.5] - 2026-05-26

### Added
- Added `scripts/benchmark-output-formats.sh` to run repeated local
  `benchmark-local` comparisons across Parquet, TSV, and NDJSON output formats
  and write JSON plus Markdown median summaries.
- Added macOS test coverage back to CI and release source validation after the
  v0.2.4 release workflow split.

### Changed
- `manifest-summary --check` now explicitly reports that Parquet row/schema
  checks are not applicable for stdout row formats while artifact size/hash
  checks still apply when artifacts are recorded.
- Benchmarking documentation now covers the combined output-format benchmark
  script.

### Fixed
- Strengthened TSV/NDJSON stdout regression coverage for row preservation,
  TSV control-character escaping, and NDJSON line parseability.

## [0.2.4] - 2026-05-26

### Added
- Added `scripts/verify-release-assets.sh` to verify a published GitHub
  release's asset set, combined `SHA256SUMS`, and current-platform binary
  locally without contacting S3 endpoints.
- Added a minimal `compat-probe` JSON report example covering success and
  modeled service-error diagnostics.

### Changed
- Split the release asset workflow into a single Linux source-validation job
  and platform-specific release build jobs to avoid repeating the full test
  suite on every asset platform.
- Expanded release documentation with workflow step inspection and dereferenced
  annotated tag verification.
- Documented the v0.2.3 stdout formatter benchmark gains in the benchmarking
  guide.

### Fixed
- Strengthened compat-probe integration coverage for the stable diagnostic
  fields `http_status`, `s3_error_code`, `error_kind`, `request_id`, and
  `request_id_2`.

## [0.2.3] - 2026-05-25

### Added
- Added a documented `compat-probe` JSON report contract, including stable
  guidance for structured diagnostics fields.
- `compat-probe` reports now include `error_kind` and the secondary S3 request
  ID (`request_id_2`) when available from SDK service errors.
- Added a v0.2.3 local stdout formatter benchmark note comparing TSV/NDJSON
  output against the published v0.2.2 binary.

### Changed
- Reduced list TSV/NDJSON stdout hot-path write overhead by rendering each
  received batch into a reusable byte buffer before a single async write.
- Release documentation now reflects the actual tag, linux-aarch64 upload,
  cross-platform asset workflow, and post-release verification process.
- The release environment checker now notes whether the repo pins a Rust
  toolchain and documents that GitHub release workflows use current stable.

## [0.2.2] - 2026-05-25

### Fixed
- `compat-probe` now fails before network setup with provider setup exit code
  `3` when its explicit `--endpoint` still contains template placeholders.
- `compat-probe` reports structured HTTP status, S3 error code, and request ID
  metadata for modeled S3 service errors when the SDK exposes them.
- `compat-probe --output` write failures now return the output-write exit code
  instead of panicking.

## [0.2.1] - 2026-05-25

### Added
- `benchmark-local` can now measure `parquet`, `tsv`, and `ndjson` output
  formats with synthetic local data, including streamed row throughput and
  text output byte metrics for stdout row formats.
- Release environment checks now validate more version metadata, including the
  package version recorded in `Cargo.lock` and documented release asset names.

### Changed
- The local benchmark wrapper accepts `OUTPUT_FORMAT` for repeatable stdout
  formatter benchmark runs without contacting S3.

### Fixed
- Added redaction regression coverage for endpoint alias arguments and dangling
  sensitive flags in agent-facing command diagnostics.
- Added compat-probe overall-status regression coverage after the module split.

## [0.2.0] - 2026-05-25

### Added
- Dry-run plans and run manifests now redact sensitive command argument values
  such as endpoint URLs and continuation tokens while preserving the command
  shape for agent diagnostics.

### Changed
- Moved compat-probe implementation out of `main.rs` into a dedicated library
  module without changing CLI behavior.
- Reduced per-row allocation in list TSV/NDJSON stdout output paths.

## [0.1.29] - 2026-05-25

### Added
- Run manifests now include `config_source`, matching dry-run plans and
  config inspection reports.
- `config_source` now carries warnings, including when an explicit `--config`
  path was not found.

### Changed
- Real cloud-facing commands now fail before network setup with exit code `3`
  for deterministic provider setup errors such as endpoint profiles that
  require an explicit endpoint URL or endpoint URLs that still contain template
  placeholders.
- Config source classification now uses explicit search-path kinds instead of
  relying on a fallback branch for home config files.

## [0.1.28] - 2026-05-24

### Added
- `config-inspect --json` and `--agent --dry-run` reports now include
  `config_source`, showing the explicit config path, loaded config path,
  searched paths, source kind, and CLI config overrides.

### Changed
- Human `config-inspect` output now shows the loaded config file path, or `-`
  when the command is using built-in defaults only.

## [0.1.27] - 2026-05-24

### Changed
- Changed the default Parquet output compression from `gzip(6)` to `zstd(3)`
  based on the v0.1.26 local compression benchmark.
- Updated starter configs and documentation to show the new `zstd(3)` default
  and the explicit `--compression gzip --compression-level 6` fallback for
  traditional gzip output.

## [0.1.26] - 2026-05-24

### Added
- Added `scripts/benchmark-compression.sh` to compare `gzip(6)`, `zstd(3)`,
  `zstd(6)`, `lz4`, and `snappy` with local synthetic data only.
- `benchmark-local` now reports per-object byte counts, local output MiB/sec
  rates, and the retained artifact directory when `--keep-artifacts` is used.

### Changed
- Expanded benchmarking documentation with a repeatable compression matrix while
  keeping the default Parquet compression at `gzip(6)`.

## [0.1.25] - 2026-05-24

### Added
- Added global `--compression` and `--compression-level` flags for one-off
  Parquet output codec selection without editing TOML.
- `benchmark-local` reports the resolved Parquet compression codec and level,
  and `scripts/benchmark-local.sh` accepts `COMPRESSION` and
  `COMPRESSION_LEVEL` environment overrides.

### Changed
- Documented compression selection for local analytics workflows while keeping
  the default Parquet compression at `gzip(6)`.

## [0.1.24] - 2026-05-24

### Changed
- Checkpoint progress now records only segments that finished successfully.
- Final checkpoint saves are skipped when a run has fatal listing errors or
  output-write errors, avoiding completed checkpoints for unreliable artifacts.

### Fixed
- Failed segments can no longer be marked complete simply because their task
  joined.
- Output failures during resume-enabled runs no longer create a checkpoint that
  would cause a later resume to skip the scan.

## [0.1.23] - 2026-05-23

### Changed
- Plain-text hints now allow object keys that contain `=` or bracketed names
  when they do not look like the tool's TOML hints schema.
- Runtime initialization failures now exit with the stable internal-error code
  instead of panicking.

### Fixed
- Fixed false TOML-syntax rejections for common partition-style hints such as
  `dt=2026-05-23/part=0/`.
- Fixed false TOML parsing for plain hints containing bracketed object keys such
  as `[backups]`.
- Unexpected object state in the output path is now logged and ignored instead
  of aborting the process with a Rust panic exit code.
- Removed an obsolete checkpoint helper whose segment-boundary semantics did
  not match the production resume path.

## [0.1.22] - 2026-05-22

### Changed
- S3 client setup now loads the AWS SDK config once in the async startup path
  and reuses it for source/target clients instead of blocking inside
  `S3TaskContext::new`.
- Checkpoint saves now merge existing and newly completed segment indices and
  write them in deterministic sorted order.

### Fixed
- Resume checkpoints no longer drop already completed segment indices when a
  resumed run completes additional segments.
- Added local mock regressions for continuation-token/start-after rejection,
  missing `KeyCount` resume-on-error cursor advancement, and multi-segment
  boundary-key inclusion.

## [0.1.21] - 2026-05-22

### Added
- `manifest-summary --check --json` now includes a stable `check` summary with
  pass/fail counts, artifact counts, and row/schema/exit-code status values.
- `recipes release-check` for local-only pre-release verification commands.
- CI now runs clippy.

### Changed
- Cheatsheet, release documentation, and PR guidance now include the local
  release-check and clippy verification paths.

## [0.1.20] - 2026-05-21

### Added
- Resource and syntax guardrails for `--filter` expressions: bounded expression
  length, AST size, operation count, expression depth, and literal/container
  sizes.

### Changed
- Object filters now accept only simple property comparisons and boolean/operator
  combinations over `SOURCE` and `TARGET`, rejecting function calls, method
  calls, indexing, arrays, maps, strings, and statements before any listing run.
- README and agent documentation now describe supported `--filter` expressions
  and rejection behavior.
- `recipes filter` now provides local filter examples and the supported syntax
  boundary.

## [0.1.19] - 2026-05-21

### Added
- Guardrails for `diff --resume`, which is deferred until paired diff/resume
  coordination is implemented.

### Changed
- Parquet output errors are now treated as output failures instead of warnings.
- Default checkpoint and conventional hints cache paths now sanitize bucket and
  region path components.
- Resume cursor advancement now uses the last processed object key instead of
  relying on provider `KeyCount`.

### Fixed
- `auto-hints` now applies `max_prefix_depth` to generated boundaries instead of
  accepting deeper prefixes unconditionally.
- Local hints merge/rebalance outputs no longer write local-tool names into the
  `scan_mode` field.

## [0.1.18] - 2026-05-20

### Added
- Dry-run and run-manifest warnings now state that `diff` uses authoritative
  single-segment mode until paired-segment diff coordination is implemented.
- Dry-run plans report `hints.source = "disabled_for_diff_single_segment"` for
  `diff` so agents can tell that conventional hints caches are intentionally
  ignored.
- `recipes diff-safe` for the recommended local preflight and manifest-check
  workflow around bucket diffing.

### Changed
- `diff` now ignores conventional auto-hints caches by default and stays on the
  single-segment authoritative path.

### Fixed
- `diff --hints-file` is now rejected before any S3 request instead of allowing
  an unsupported hinted multi-segment diff path.

## [0.1.17] - 2026-05-20

### Added
- Local endpoint-profile guardrails for profiles that require an explicit
  endpoint URL and for starter config endpoints that still contain template
  placeholders.
- `doctor` endpoint URL checks for missing provider-specific endpoints and
  unedited placeholder endpoint values.
- `manifest-summary --check` artifact integrity checks for recorded file size,
  SHA256, and Parquet row/schema metadata when those fields are present in the
  run manifest.

### Changed
- `init-config --profile r2` and `init-config --profile b2` now use the same
  path-style addressing defaults as the endpoint profile registry.

## [0.1.16] - 2026-05-20

### Added
- `manifest-summary --check` for local-only run validation with stable exit
  codes for CI and agents.
- Manifest summary check details for run status, exit code, fatal/output error
  counters, Parquet row consistency, and local recorded artifact path existence.
- `recipes verify` for concise manifest validation workflows.

### Changed
- `manifest-summary` now treats Parquet row equality as not applicable for
  `summary-only`, `tsv`, and `ndjson` runs instead of reporting a misleading
  mismatch.
- Documentation now includes a compact output-mode and validation guide.

### Fixed
- `--continuation-token` is now wired into single-chain `list` requests and
  guarded against confusing combinations with hints, checkpoint resume, diff,
  or `--start-after`.

## [0.1.15] - 2026-05-20

### Added
- `list --output-format parquet|tsv|ndjson`, with `parquet` remaining the
  default artifact-writing mode and TSV/NDJSON streaming rows to stdout.
- Local-only `manifest-summary` for turning run manifest JSON into human or
  machine-readable summaries without contacting S3.
- `recipes pipe` for shell, jq, and agent-friendly list workflows.

### Changed
- Dry-run plans and run manifests now record the selected list output format.
- TSV/NDJSON list runs skip Parquet and KeySpace artifact paths while retaining
  aggregate manifest metrics.
- Release asset workflow now uses Node 24-native GitHub Actions versions for
  checkout, upload-artifact, and download-artifact.

## [0.1.14] - 2026-05-20

### Added
- `--summary-only` for `list` runs that scan S3 and report aggregate metrics
  without writing Parquet or KeySpace outputs.
- Manifest metrics for `bytes_total`, `top_prefixes`, and `summary_only`.
- `recipes summary` for concise object-count and byte-count workflows.

### Changed
- List metrics now include aggregate byte and top-prefix summaries for agent
  manifests.
- `examples/read_manifest.py` now prints summary-only metrics and top prefixes.
- Documentation now distinguishes default Parquet output, summary-only scans,
  and dry-run planning.

## [0.1.13] - 2026-05-19

### Added
- Runtime and dry-run warnings when an endpoint compatibility `--profile` such
  as `bos`, `minio`, `r2`, `b2`, or `oss` may be confused with an AWS
  credentials profile.
- `doctor` hint when `AWS_PROFILE` is set to a name that also matches an
  endpoint compatibility preset.

### Changed
- `list --help`, README, INSTALL, recipes, quickstart, and cheatsheet now make
  the recursive full-bucket `--delimiter ''` path more visible while preserving
  the existing default delimiter behavior.
- Run manifests now include the same guardrail warnings exposed in dry-run
  plans, giving agents a consistent preflight and post-run signal.

## [0.1.12] - 2026-05-19

### Added
- Local `init-config` command for writing starter TOML configs without touching
  AWS credentials, shell configuration, or global files.
- Local `recipes`, `quickstart`, and `cheatsheet` commands for concise beginner
  and copy-paste workflows.
- Global `--output-dir` shortcut for `list` and `diff` Parquet/KeySpace output
  paths, with real runs creating the requested directory.
- `doctor --simple` and `doctor --fix-suggestions` for compact local
  diagnostics and next-step commands.
- `--overwrite` for local generated config/hints outputs.

### Changed
- Successful human-mode runs now print a compact `Wrote:` summary with generated
  output paths.
- `doctor` now reports local config file presence, `AWS_PROFILE`, and endpoint
  compatibility profile status.

## [0.1.11] - 2026-05-19

### Added
- Local `hints-merge` command for combining TOML and plain hints files into a
  sorted, deduplicated TOML hints cache without contacting S3.
- Local `trace-summary` command for summarizing `--trace-compat` JSONL files
  into human text, markdown, or JSON for agents and CI.
- Conservative local `hints-rebalance` command that uses trace segment
  summaries and per-page key samples to propose or write next-run hints for
  long-tail segments.
- Agent-friendly `--output-format json`, `--machine-readable`, and
  `--emit-manifest` surfaces for the new local hints tooling commands.
- Optional per-page `first_key` and `last_key` trace fields when S3 tracing is
  enabled, giving offline rebalance tooling real observed key cut points.

### Changed
- Local hints/trace tooling is handled before config loading and before runtime
  setup, keeping these commands no-cloud and independent of S3 credentials.
- Documentation now describes trace-driven hints workflows for agents and
  large-bucket tuning.

## [0.1.10] - 2026-05-18

### Added
- `discover-prefixes` command to page through ListObjectsV2 `CommonPrefixes`
  and write prefix hints locally, without relying on external cloud CLIs.
- Auto-hints metadata for prefix-scoped scans, max-keys, prefix map bounds, and
  bounded prefix-count mode.
- Auto-hints heartbeat logging during long scans.
- Trace `ListObjectsV2SegmentSummary` events with per-segment pages, object
  count, CommonPrefixes count, elapsed time, boundaries, and completion reason.
- Local mock coverage for boundary-key correctness, `--no-auto-hints`,
  prefix/max-keys auto-hints, paginated CommonPrefixes discovery, and segment
  summary traces.

### Changed
- `auto-hints` now honors global `--prefix` and `--max-keys` for its sequential
  object scan and uses the resolved S3 retry/timeout configuration.
- `--no-auto-hints` now skips conventional hints-cache loading when no explicit
  `--hints-file` is provided, forcing single-segment fallback.
- Documentation now explains segmented listing parallelism, hints boundary
  caveats, prefix-scoped sampled estimates, compression choices, and endpoint
  profile maturity.

### Fixed
- Hinted listing no longer drops an object whose key is exactly equal to a
  segment boundary.  Segment ranges now include the right boundary because the
  adjacent segment starts strictly after that same key.

## [0.1.9] - 2026-05-17

### Added
- Local S3 protocol mock integration harness covering ListObjectsV2 pagination,
  continuation tokens, `start-after`, `prefix`, `delimiter`, `max-keys`, XML
  error responses, SDK retry of transient list failures, `compat-probe`, and
  checkpoint/resume segment identity without contacting real cloud endpoints.
- Documentation for the local mock harness scope, safety boundaries, and
  maintenance expectations.

### Changed
- Resume now preserves original key-space segment starts when filtering out
  completed checkpoint segments, preventing resumed hinted runs from reusing a
  synthetic single segment that starts at the beginning of the bucket.
- Release asset workflow opts into GitHub Actions Node.js 24 execution ahead of
  the Node.js 20 runner migration.

## [0.1.8] - 2026-05-17

### Added
- Local synthetic `benchmark-local` command for list-mode streaming output throughput reports without contacting S3.
- `scripts/benchmark-local.sh` wrapper and benchmarking documentation with machine-readable JSON output.
- Local-only endpoint profile inspection via `profiles list` and `profiles show`, covering `aws`, `minio`, `bos`, `r2`, `b2`, and `oss`.
- Shell completion generation via `completions <shell>` and man page generation via `man`.
- Agent/config summaries now include whether the selected endpoint profile is known and its documented warnings.

### Changed
- Endpoint profile defaults are now backed by a shared registry instead of hard-coded `bos`/`minio` branches.
- README roadmap now marks benchmark harness, CLI help polish, and optional endpoint compatibility profiles as delivered.

## [0.1.7] - 2026-05-17

### Added
- Run manifests now include artifact summaries for Parquet, KS, hints, trace, and log outputs, including size, SHA256, line counts, and Parquet metadata.
- Dry-run plans now summarize local hints files and checkpoint compatibility without contacting S3.
- Dry-run file conflict entries now report output parent directory existence and writability.
- Synthetic list-mode streaming integration coverage for 20k local objects across multiple prefixes and batches.
- Agent examples for local dry-run planning, guarded manifest-producing runs, and manifest inspection.

### Changed
- Agent documentation now describes artifact summaries and the expanded dry-run plan fields.
- Data-map integration tests now share a local correctness helper for Parquet schema, row count, list-mode DiffFlag, and KS totals.

## [0.1.6] - 2026-05-17

### Added
- Agent-friendly machine-readable CLI surfaces: `--agent`, `--dry-run`, `--plan-json`, and `--run-manifest`.
- Local-only `config-inspect --json` and `doctor --local-only --json` commands for automation preflight checks without contacting S3.
- Stable exit-code classes for config, output, network/fatal, interrupted, and internal-error outcomes.
- Run manifest and dry-run plan JSON schemas with resolved config, inputs, planned outputs, checkpoint metadata, and runtime metrics.
- Agent usage documentation covering no-cloud planning, local doctor checks, manifests, and retry interpretation.

### Changed
- Data-map final metrics are now recorded into shared runtime state so agent manifests can report Parquet rows, KS entries, batches, objects, and prefix counts.
- Fatal list-task failures now increment a tracked runtime error counter for machine-readable final status.

## [0.1.5] - 2026-05-17

### Added
- Tuning reference documentation for core default values and TOML-only advanced knobs.
- Release workflow assertions for the complete four-platform asset set and SHA256SUMS entries.
- Integration coverage for `hints-validate --json` estimate metadata.
- Integration coverage for list-mode streaming KS ordering and Parquet compression configuration.

### Changed
- Documentation now describes checkpoint identity fields consistently across README and INSTALL.
- Diff-mode documentation now states that Equal rows are always emitted in current releases.
- Validation status wording no longer hard-codes a stale test count.

## [0.1.4] - 2026-05-16

### Added
- List mode now streams received object batches directly to Parquet while maintaining lightweight KS prefix counts, reducing memory pressure on large buckets.
- Auto-hints TOML caches now include per-segment object estimates with sampled/full metadata.
- `hints-validate` now reports estimate summaries, including sampled status, count, min/max/sum, and preview estimates.
- Local integration coverage for list-mode streaming output and `DiffFlag = 0` semantics.

### Changed
- Diff mode continues to use the existing `PrefixMap` matching path; only list mode uses streaming output.
- CLI integration tests now execute Cargo's prebuilt test binary instead of repeatedly shelling out through `cargo run`.
- Release asset workflow now creates the GitHub Release when missing before uploading assets, while still requiring the externally built linux-aarch64 asset.
- Documentation refreshed for v0.1.4 streaming readiness and release hardening.

## [0.1.3] - 2026-05-16

### Added
- `hints-validate` command for local TOML/plain-text hints inspection without making cloud requests.
- Auto-hints bounded sampling via `--sample-limit` and `--max-pages`, with sampled-scan metadata written to TOML caches.
- Runtime data-map metrics for received batches, received objects, prefix/object counts, throughput, Parquet rows, KS entries, and write elapsed time.
- Example scripts for sampled auto-hints and hints validation.

### Changed
- Data-map ingestion now groups each received batch by prefix before calling `bulk_insert`, reducing hot-path per-object allocation and lookup overhead.
- Auto-hints output now reports scan mode, scanned objects/pages, unique prefixes, boundary count, and preview boundaries.
- Documentation refreshed for v0.1.3 large-run readiness work.

## [0.1.2] - 2026-05-16

### Added
- Release consistency checks for versioned docs, changelog entries, release workflow defaults, and stale agent release guidance.
- BOS guardrail warnings when `profile = "bos"` is combined with hinted multi-segment listing or auto-hints generation.
- Compat-probe pagination verification now follows the first continuation token and records pagination metadata in the JSON report.

### Changed
- Release asset workflow now derives asset names from the input tag instead of hard-coding versioned filenames.
- Compat-probe now uses configured S3 retry and timeout settings.
- Parquet writer now honors output `row_group_size`, `compression`, and `compression_level` config values.
- Documentation refreshed for the v0.1.2 release and current BOS virtual-hosted-first guidance.

## [0.1.1] - 2026-05-16

### Added
- Publication readiness: README with usage and compatibility guidance.
- Publication readiness: runnable example scripts under `examples/`.
- Publication readiness: `.gitignore`, `LICENSE` (MIT), `CONTRIBUTING.md`, `SECURITY.md`.
- Publication readiness: GitHub CI workflow, PR template, issue templates.
- Publication readiness: `docs/release-checklist.md`.

### Changed
- BOS documentation updated to recommend virtual-hosted addressing (per BOS official guidance).
- `--profile bos` now defaults to virtual-hosted addressing instead of path-style.
- `--endpoint-url` no longer implicitly forces path-style addressing; use `--addressing-style path` or `--force-path-style` when path-style is required.

### Fixed
- ListObjectsV2 per-page watchdog now honors `operation_timeout_secs` instead of a hard-coded 5 seconds.
- ListObjectsV2 stream timeouts are retried within the configured `max_attempts` budget instead of being treated as immediately fatal.

## [0.1.0] — 2026-05-14

### Added
- High-performance concurrent S3-compatible bucket listing via ListObjectsV2.
- Multi-threaded / key-space segmented listing with auto-discovered or user-supplied hints.
- Parquet output (gzip-compressed) with Key, Size, LastModified, ETag, DiffFlag columns.
- KS keyspace output (CSV with per-prefix object counts).
- Structured trace JSONL output (S3CompatEvent — 28 fields per API call).
- Bi-directional diff mode with DiffFlag annotations (Equal, Left-only, Right-only, Asterisk).
- Checkpoint / resume with identity verification (bucket, region, prefix, delimiter, max-keys, addressing, profile, mode).
- Compat-probe for S3-compatible endpoint validation (6 test categories).
- Endpoint validation workflows for MinIO, AWS S3, and BOS (Baidu Object Storage).

### Fixed
- TOML hints parser: safe deserialisation with boundary validation (prevents TOML syntax from leaking into S3 `start-after` values).

### Documentation
- Validation results: MinIO Part A, AWS S3 baseline, BOS S3-compatible.
- BOS ListObjectsV2 pagination compatibility note (start_after + continuation_token interaction).

### Known Limitations
- BOS hinted multi-segment authoritative scans should wait for a BOS-side ListObjectsV2 compatibility fix, or use single-segment fallback.
- Hinted multi-segment diff paired coordination is deferred.
- Release build on Ubuntu 20.04 arm64 may require `aws-lc-sys` workaround (documented in `BUILD.md`).
