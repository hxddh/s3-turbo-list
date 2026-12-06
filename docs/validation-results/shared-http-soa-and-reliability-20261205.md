# Shared HTTP Client, Pragmatic SoA (`ObjectPage`), and Reliability Validation (2026-12-05)

## Scope

Measured A/B comparison of `s3tl v1.13.0` (`50964b4`) against the optimization
stack ending at `64d4dab` (staying strictly inside `aws-sdk-s3` with no CLI,
result-contract, Parquet-schema, or checkpoint-format breaking changes):

1. `5b88ef9` — P0 reliability fixes (`ParsedPageSlot` per-attempt isolation,
   `S3Output` retry/semaphore/parallel commit & abort, `RunScale::at_fraction`
   `u128` overflow, `redact_url` raw `?`/`#` password handling, bare HTTP 503
   throttling) and calibrated `examples/bench_local.rs` baseline (`MiMalloc`,
   8 MiB `BufWriter`, production `RangeOrder` `diff-heavy`).
2. `95fdb99` — Shared SDK `SharedHttpClient` (`CachedDnsResolver` +
   `ShardedConnector`), selective Parquet dictionaries + full row-group
   preallocation + 16 in-flight row groups, parallel worker `PrefixStats`,
   NDJSON hot-path tuning, XML `DateCache` & speculative tags, `<ChecksumAlgorithm>`
   pre-filter, `Window` lost-wakeup/stampede fixes, and diff right-side runtime
   splitting.
3. `68ee3b0` — Zero-heap-allocation `hedge::send_page` fast path, Depth-0
   page-1 streaming fan-out, parallel `refine_flat_leaves` + `bisect_tails`,
   `SegmentOrder` `foldhash` + O(1)-first budget check, and `compat_probe`
   trace-field fix.
4. `64e1299` — `compat_probe` per-request timeout, `diff --resume` startup
   discovery after checkpoint `start_after`, `Checkpoint::remove` rollback sync,
   `list -o -` panic stderr routing, `ParallelRowGroups` for all Parquet
   layouts, and `FastContentsInterceptor::summary` projection pushdown.
5. `4616fd9` — Single-flight per-shard warmup (`COLD -> WARMING -> WARM`) in
   `ShardedConnector` after HTTPS/HTTP/2 benchmarking exposed a cold-shard TLS
   handshake storm (237 parallel handshakes on burst).
6. `64d4dab` — Columnar key-arena `ObjectPage` (pragmatic SoA) replacing
   `Vec<(ObjectKey, ObjectProps)>` across the pipeline, reducing per-page heap
   allocations from ~1,001 to 3 and enabling zero-allocation equal-key diff
   comparison.

## Environment

- Machine: 2 vCPU x86_64 Linux VM
- Build: `cargo build --release` (with repository LTO profile)
- Local S3 endpoint: in-process Go 1.24.3 mock on `127.0.0.1` supporting
  HTTP/1.1 and HTTPS + HTTP/2 (`MaxConcurrentStreams=32`, local CA + leaf cert
  via `SSL_CERT_FILE`, configurable per-request RTT). No real cloud endpoints
  were contacted.
- Verification: `cargo fmt --check`, `cargo check --all-targets`,
  `cargo clippy --all-targets -- -D warnings`, and full `cargo test`
  (420 passed, 0 failed).

## Results

### 1. Local CPU / Output Pipeline (`examples/bench_local`, 1M objects, Release)

Medians of 5 runs on `64d4dab` vs calibrated Step 1 baseline (`5b88ef9`) and
Step 2 (`95fdb99`):

| Scenario (1M objects) | Baseline (`5b88ef9`) | Step 2 (`95fdb99`) | Final SoA (`64d4dab`) | Speedup (med / min) | Output Size |
|---|---:|---:|---:|---:|---:|
| `diff` (1% changed) | `0.240s` (`4.17M/s`) | `0.240s` (`4.17M/s`) | **`0.137s`** (`7.31M/s`, min `0.135s`) | **1.75× / 1.78×** | `122.8 KB → 96.9 KB` (**-21.1%**) |
| `ndjson` | `0.410s` (`2.44M/s`) | `0.396s` (`2.53M/s`) | **`0.321s`** (`3.12M/s`, min `0.296s`) | **1.28× / 1.39×** | `170.0 MB` (identical) |
| `diff-heavy` (50% changed, 8 ranges) | `0.656s` (`1.52M/s`) | `0.625s` (`1.60M/s`) | **`0.546s`** (`1.83M/s`, min `0.507s`) | **1.20× / 1.29×** | `3.70 MB → 1.84 MB` (**-50.4%**) |
| `parquet` | `0.662s` (`1.51M/s`) | `0.564s` (`1.77M/s`) | **`0.624s`** (min `0.499s` / `2.00M/s`) | **1.06× / 1.33×** | `4.74 MB → 2.82 MB` (**-40.6%**) |

### 2. End-to-End `s3tl` Binary A/B (`v1.13.0` `50964b4` vs `64d4dab`)

Alternating Base/Opt runs (3-run median unless noted; WAN 150ms single run):

| Scenario | `v1.13.0` (`50964b4`) | Optimized (`64d4dab`) | Speedup | Key Notes |
|---|---:|---:|---:|---|
| `diff --compare checksum` (5k same-size, disjoint `<ChecksumAlgorithm>`, 5ms RTT, `-c 32`) | `1.918s` | **`0.076s`** (`4616fd9`: `0.060s`) | **25.2×–32.9×** | `head_requests`: `10,000 → 0` |
| Asymmetric right-heavy `diff -o DIR` (100 vs 60.1k keys, 15ms RTT, `-c 32`, `--no-auto-hints`) | `1.140s` | **`0.563s`** (min `0.426s`) | **2.02×–2.68×** | `segments`: `1 → 15–18`; scales linearly with right tail |
| WAN HTTPS + HTTP/2 `list -o DIR` (500k obj, H2 `max_streams=32`, 150ms RTT, `-c 256`) | `4.053s` | **`2.656s`** (`4616fd9`) | **1.53×** | TCP/H2 connections `3 → 14` |
| Steady-state HTTPS + HTTP/2 `list -o DIR` (500k obj, H2 `max_streams=32`, 50ms RTT, `-c 256`) | `1.756s` | **`1.504s`** | **1.17×** | 2-vCPU mock shares CPU with client TLS + Parquet |
| Burst HTTPS + HTTP/2 `list -o DIR` (200k obj, H2 `max_streams=32`, 20ms RTT, `-c 256`) | `0.962s` | **`0.935s`** | **1.03×** | Before `4616fd9` single-flight warmup: `2.559s` (`0.37×`, 237 conns) |
| Local HTTP/1.1 `list -o DIR` (200k obj, 0ms RTT, `-c 64`) | `0.423s` | **`0.387s`** | **1.09×** | Go mock XML generation shares the same 2 vCPUs |
| Local HTTP/1.1 `list` stats-only (200k obj, no `-o`, 0ms RTT, `-c 64`) | `0.342s` | **`0.325s`** | **1.05×–1.14×** | `FastContentsInterceptor::summary` skips unused metadata |

## Key Takeaway from HTTPS/HTTP/2 Benchmarking

The initial `ShardedConnector` implementation fanned out a 200-request burst
immediately across cold shards, causing Hyper to launch **237 concurrent TLS
handshakes** on 2 vCPUs and regressing S3a from `0.941s` to `2.559s` (`0.37×`).
Adding a lock-free `COLD -> WARMING -> WARM` single-flight warmup guard per
shard (`4616fd9`) cut connection count to **11–14** and turned the burst into a
net win while unlocking **1.53×** on 150ms WAN HTTPS/HTTP/2.
