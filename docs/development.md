# Development

Build, test, and benchmark locally without contacting real cloud endpoints.

```bash
cargo fmt --check
cargo check
cargo clippy --all-targets -- -D warnings
cargo test
```

## Module Layout

| Path | Responsibility |
|---|---|
| `src/app/` | CLI (`cli.rs`), validation (`job.rs`), execution (`run.rs`), `check`, result contract (`result.rs`). |
| `src/s3/` | Direct HTTP/2 + HTTP/1.1 transport (`pool/`, `client.rs`), SigV4 (`sigv4.rs`), endpoint (`endpoint.rs`), native zero-SDK credential chain (`credentials/`), streaming SWAR XML parser (`xml.rs`). |
| `src/core/` | Columnar `ObjectPage` & `DiffColumnBatch` buffers, run state, and metadata helpers. |
| `src/tasks_s3/` | Listing & range-aligned diff reactor (`reactor.rs`), continuation chains (`chain.rs`), adaptive splitting (`split.rs`), error mapping (`transport_error.rs`). |
| `src/startup.rs`, `auto_hints.rs`, `flat_cut.rs` | Startup structural discovery, synthetic flat scale cuts, and wave bisection. |
| `src/window.rs`, `hedge.rs`, `probe.rs` | Per-side adaptive congestion window and tail-latency hedging. |
| `src/parquet_v2.rs`, `time_util.rs`, `utils.rs` | Direct native Parquet v2 encoder with Page Indexes (zero Arrow runtime deps), runtime AVX2/NEON SIMD helpers, and zero-dep UTC/RFC 3339 calendar utilities. |
| `src/data_map/`, `segment_order.rs`, `s3_output.rs` | Parquet/NDJSON pipelines, vectorized diff merge, S3 Run-Tag multipart output with atomic `_manifest.json`. |
| `src/checkpoint.rs` | Immutable CRC32-framed chunk ledger (`_checkpoint`, `s3tl.ledger/5`) for local and S3 `--resume`. |

## Test Suites

- `cargo test --lib`: unit tests (in dedicated sibling `*_tests.rs` / `tests.rs`
  modules: streaming XML ground-truth & chunk-invariance tests, native
  credential provider offline tests, Parquet v2 Arrow roundtrip tests, WAL
  crash-recovery tests, window/splitting tests).
- `tests/cli_integration.rs`: CLI validation, `--dry-run`, and result contract
  (no network).
- `tests/s3_mock_integration.rs`: end-to-end binary tests against an in-process
  mock S3 server on `127.0.0.1` (pagination, partitioning, splits, retries,
  `SIGKILL` WAL resume, `-o s3://`, diff, `check`, traces, work-amplification
  & skew Oracles).
- `tests/trace_integration.rs`: JSONL trace event roundtrip and writer tests.

## Local Benchmarks

**Output & diff pipeline (no S3)**:

```bash
cargo run --release --features bench-internals --example bench_local -- parquet 1000000
cargo run --release --features bench-internals --example bench_local -- ndjson 1000000
cargo run --release --features bench-internals --example bench_local -- diff 1000000
cargo run --release --features bench-internals --example bench_local -- diff-heavy 1000000
```

**End-to-end against local mock S3**:

```bash
python3 scripts/mock-s3.py 19000 20 skew:skew:200000 skew-mod:skew:200000 tree:tree:50000 &
export AWS_ACCESS_KEY_ID=x AWS_SECRET_ACCESS_KEY=y AWS_EC2_METADATA_DISABLED=true
s3tl list s3://skew -o /tmp/out --endpoint-url http://127.0.0.1:19000 | jq .stats
s3tl diff s3://skew s3://skew-mod --endpoint-url http://127.0.0.1:19000 | jq .diff
```

## Test Environment Overrides

The integration test suite uses these internal environment overrides for
deterministic local runs (not part of the public CLI surface):

| Variable | Default | Purpose |
|---|---|---|
| `S3TL_MAX_ATTEMPTS` | `10` | Per-request retry attempts (clamped `1..=20`). |
| `S3TL_BACKOFF_SECS` | `1` | Initial retry backoff base in seconds (clamped `0..=60`). |
| `S3TL_TIMEOUT_SECS` | `5` (op `10`) | Per-request read/operation timeout in seconds (clamped `1..=300`). |
| `S3TL_UPLOAD_PART_BYTES` | `16 MiB` | Multipart part size for `-o s3://` (clamped `5 MiB..=64 MiB`). |
| `S3TL_WAL_PART_ROWS` | `10,000,000` | Rows per rotated Parquet part and WAL commit interval on `-o DIR`. |
