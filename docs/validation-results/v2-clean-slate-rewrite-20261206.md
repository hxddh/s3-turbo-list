# v2 Clean-Slate Architecture Rewrite — Validation & A/B Benchmarks (2026-12-06)

Branch: `v2-rewrite` (branched from `main` / `v1.14.0`, commit `c2d3783`).  
Host: 2-core Intel Xeon 2.30 GHz Linux VM (`x86_64`), local `127.0.0.1` mocks and `bench_local` only (no real cloud endpoints contacted).

## Architectural Changes

1. **Phase 1 — Full-SoA Columnar Data Model & Zero-Builder Parquet v2** (`265a04f`):
   - Replaced AoS `ObjectProps` arrays with full-SoA Arrow-native `ObjectPage` and `DiffColumnBatch` (contiguous key/offset buffers, 16-byte MD5 arena, `u16` part counts, `u8` storage-class codes, `u8` row flags, lazy `SparseStringArena` for rare non-MD5 ETags and `--versions`).
   - Built Arrow `RecordBatch` columns directly from SoA buffers (`PARQUET_2_0` + `DELTA_BYTE_ARRAY` / `DELTA_BINARY_PACKED` + `zstd(1)`), eliminating per-row builders and unnecessary copies.
   - Replaced unbounded `PrefixStats` hash maps with bounded Space-Saving sketches (`O(1)` bounded RAM).
   - Added `DirectLocalFileWriter` and single-RTT `PutObject` fast path for small S3 Parquet parts.

2. **Phase 2 — Direct S3 Protocol Stack (Zero `aws-sdk-s3` in Production)** (`982f671`):
   - Removed `aws-sdk-s3` from `[dependencies]` (retained only in `[dev-dependencies]` for differential parity tests). Kept `aws-config` / `aws-credential-types` for the full production AWS credential chain.
   - Implemented `src/s3/` (`credentials.rs`, `endpoint.rs`, `sigv4.rs`, `pool.rs`, `xml.rs`, `client.rs`): lock-free cached `SigningKey` + pre-cached credentials via `ArcSwap`, shared rustls + ALPN HTTP/2 & HTTP/1.1 multi-shard pool with cached multi-IP DNS rotation, and a single-pass streaming XML parser (SWAR 8-byte ASCII fast path, zero-copy inline leaf extraction, XML 1.1 control-ref and leap-second parity verified against 1,200 randomized SDK pages and 2,000 timestamps).

3. **Phase 3 — Lock-Free Adaptive Window, 2× Flat Sizing & Sliver-Free Diff Merge** (`ec3d0f9`):
   - Rewrote `Window` to lock-free atomic CAS acquisition, stack-allocated O(1) 225-bucket log-linear `LatencyHist` (zero heap allocs), CUBIC-inspired concave recovery, and censored-latency tracking for requests beaten by hedges.
   - Added lock-free xorshift64* retry jitter (`equal jitter` for transient errors, upward floor-preserving jitter for throttles).
   - Consolidated `SegmentControl`'s 5 cold mutexes into one `Mutex<SegmentInner>` and added `apply_cuts_now` so startup `hand_over` boundaries are never dropped by an in-flight runtime split probe.
   - Tightened flat-run sizing (`SIZE_POINTS` / `SIZE_FAR_POINTS`) from 4× to 2× geometric steps so `scale_cuts` resolves in a single scale round (1 fewer RTT, 30%–45% fewer probes), streamed `refine_flat_leaves` cuts early, and added event-driven work stealing in `flat_reactor_task`.
   - Deduplicated shifted interleaved flat boundaries in `LateBoundaries::merged` (`filter_non_redundant_boundaries`), eliminating tiny sliver segments on near-identical `diff` runs.
   - Added segment-affinity Parquet writer routing (`segment_id % k`), zero-copy `emit_ranges`, and multi-core `AsyncParquetOutput` parallelism for `diff`.

4. **Phase 4 — Production Reliability, Zero Run Globals, Exhaustive Errors & Concurrent `check`**:
   - Parallelized `compat_probe` (`HeadBucket`, `max-keys=1`, `delimiter`, and pagination page 1 via `tokio::join!`), cutting `s3tl check` from 5 RTTs to 2 RTTs.
   - Eliminated process-global run state (`probe::TRACE`, `window::OPENED`) and the `TaskRendezvous` `tokio::sync::Barrier` startup deadlock vector; each run owns its `Vec<Arc<Window>>` with per-window probe tracing.
   - Replaced non-exhaustive `u8` errno dispatch with an exhaustive `#[repr(u8)] pub enum ErrorKind` (compiler-verified, no wildcard fallthroughs).
   - Added crash-safe append-only `ManifestWal` (`_manifest.jsonl`) with torn-trailing-line tolerance and orphan `.tmp` cleanup so `Checkpoint::load` recovers cleanly even after `SIGKILL`/OOM.

## Measured A/B Benchmarks (`v2.0` vs `v1.14.0` baseline)

### Binary Size
| Artifact | `v1.14.0` | `v2.0` | Change |
|---|---:|---:|---:|
| `target/release/s3tl` | 22.68 MiB | 20.26 MiB | **-10.7%** |

### Local Output & Merge Pipeline (`examples/bench_local`, 1,000,000 rows, `batch=1000`, median of 3 runs)
| Scenario | `v1.14.0` Elapsed | `v2.0` Elapsed | Speedup | `v1.14.0` Output | `v2.0` Output | Size |
|---|---:|---:|---:|---:|---:|---:|
| `diff-heavy` (50% changed) | 0.775s (1.29M/s) | **0.388s (2.58M/s)** | **2.00×** | 1,835,569 B | 1,768,288 B | 1.04× smaller |
| `diff` (1% changed) | 0.143s (6.98M/s) | **0.128s (7.79M/s)** | **1.12×** | 96,919 B | **68,109 B** | **1.42× smaller** |
| `parquet` (`list` 1M rows) | 0.697s (1.43M/s) | **0.667s (1.50M/s)** | **1.05×** | 2,876,883 B | **2,462,528 B** | **1.17× smaller** |
| `ndjson` (`list` 1M rows) | 0.424s (2.36M/s) | **0.413s (2.42M/s)** | **1.03×** | 170.0 MB | 170.0 MB | 1.00× |

### End-to-End `s3tl check` (50 ms RTT, best of 3)
| Case | `v1.14.0` Wall | `v2.0` Wall | Speedup |
|---|---:|---:|---:|
| `check` (50 ms RTT) | 0.379s | **0.159s** | **2.38×** |

### End-to-End `list` & `diff` (Local `scripts/mock-s3.py`, `-c 32`, best of 2)
> Note: `scripts/mock-s3.py` is a single-process Python `ThreadingMixIn` HTTP server whose GIL serializes MD5 ETag + XML generation, bounding wall-clock speedups under high concurrency; client CPU, RSS, request/probe counts, and Parquet output size reflect client efficiency directly.

| Case | Ver | Wall | Client CPU | Peak RSS | Reqs | Probes | Parquet |
|---|---|---:|---:|---:|---:|---:|---:|
| `list-summary-200k-0ms` | v1.14.0 | 1.515s | 0.334s | 80.3 MiB | 238 | 71 | — |
| `list-summary-200k-0ms` | **v2.0** | **1.301s (1.16×)** | **0.287s (1.16×)** | **67.1 MiB (1.20×↓)** | 239 | 85 | — |
| `list-parquet-200k-0ms` | v1.14.0 | 1.356s | 0.433s | 126.5 MiB | 241 | 71 | 3,673 KiB |
| `list-parquet-200k-0ms` | **v2.0** | **1.334s** | **0.399s (1.09×)** | **95.1 MiB (1.33×↓)** | 238 | 84 | **3,165 KiB (1.16×↓)** |
| `diff-parquet-200k-0ms` | v1.14.0 | 2.697s | 0.762s | 102.8 MiB | 475 | 163 | 11.6 KiB |
| `diff-parquet-200k-0ms` | **v2.0** | 2.754s | **0.702s (1.09×)** | **87.5 MiB (1.17×↓)** | 472 | 233 | 11.7 KiB |
| `list-flat-100k-30ms` | v1.14.0 | 1.036s | 0.341s | 120.6 MiB | 124 | 111 | 1,820 KiB |
| `list-flat-100k-30ms` | **v2.0** | **0.938s (1.10×)** | **0.233s (1.46×)** | **102.7 MiB (1.17×↓)** | **118** | **78 (-30%)** | **1,584 KiB (1.15×↓)** |
| `list-skew-100k-30ms` | v1.14.0 | 2.047s | 0.305s | 107.7 MiB | 133 | 139 | 1,813 KiB |
| `list-skew-100k-30ms` | **v2.0** | **1.806s (1.13×)** | **0.259s (1.18×)** | **101.1 MiB** | **120** | **133** | **1,583 KiB (1.15×↓)** |
| `diff-flat-100k-30ms` | v1.14.0 | 1.819s | 0.655s | 109.2 MiB | 273 | 238 | 6.9 KiB |
| `diff-flat-100k-30ms` | **v2.0** | **1.561s (1.17×)** | **0.375s (1.75×)** | **73.7 MiB (1.48×↓)** | **250** | **150 (-37%)** | 7.4 KiB |
| `diff-skew-100k-30ms` | v1.14.0 | 3.483s | 0.679s | 100.8 MiB | 242 | 327 | 7.0 KiB |
| `diff-skew-100k-30ms` | **v2.0** | **3.136s (1.11×)** | **0.499s (1.36×)** | **81.3 MiB (1.24×↓)** | 251 | **211 (-35%)** | 7.6 KiB |

## Verification

- `cargo fmt --check`: pass
- `cargo clippy --all-targets -- -D warnings`: pass
- `cargo test`: 243 lib + 116 `s3_mock_integration` + 6 `trace_integration` + 1 `bench_local` = **366/366 pass**
- Differential parity tests: 600 randomized `ListObjectsV2` pages + 600 randomized `ListObjectVersions` pages + 2,000 timestamps + SigV4 parity against `aws-sdk-s3` / `aws-sigv4` all pass.
