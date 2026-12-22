# s3tl

High-performance S3-compatible bucket listing and diffing to Parquet, with one
machine-readable JSON result per run.

```bash
s3tl list s3://my-bucket/logs/ -o out/             # Parquet dataset in out/
s3tl list s3://my-bucket/ -o - | jq .key           # NDJSON rows on stdout
s3tl list s3://my-bucket/                          # counts and bytes only
s3tl list s3://my-bucket/ -o s3://reports/inv/     # Parquet dataset written to S3
s3tl list s3://my-bucket/ --versions -o v/         # every version and delete marker
s3tl diff s3://src/data/ s3://dst/data/ -o d/      # differing keys to Parquet
s3tl diff s3://src/ s3://dst/ --compare checksum   # settle ETag mismatches by checksum
s3tl check s3://my-bucket/                         # inspect setup and probe endpoint
```

`s3tl` discovers prefix structure, partitions flat key spaces, and splits
skewed ranges at runtime over a direct HTTP/2 + HTTP/1.1 S3 engine with a
native Parquet v2 encoder — no config file and no manual hints required.

## Install

Download a release binary and `SHA256SUMS` from
[GitHub Releases](https://github.com/hxddh/s3-turbo-list/releases)
([INSTALL.md](INSTALL.md)), or build from source with `cargo build --release`.

Credentials, region, CA bundles, and endpoints follow the standard AWS chain
(`AWS_PROFILE`, `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`, SSO, web
identity, instance/container roles, `AWS_CA_BUNDLE` / profile `ca_bundle`,
`AWS_ENDPOINT_URL_S3`). On AWS S3, the bucket's region and S3 Express One Zone
directory buckets (`--<azid>--x-s3`) are detected automatically; pass
`--no-sign-request` for public buckets.

## Commands

| Command | Description |
|---|---|
| `s3tl list S3_URL` | List objects under `s3://bucket[/prefix]`. |
| `s3tl diff S3_URL S3_URL` | Compare two prefixes key by key (default: size + ETag). |
| `s3tl check [S3_URL]` | Show resolved credentials, region, endpoint, and proxy; with a URL, probe the endpoint. |

### Options

| Option | Meaning |
|---|---|
| `-o DIR` | Write a Parquet dataset to `DIR` (must be absent or empty unless `--resume`). |
| `-o s3://bucket/prefix/` | Stream a Parquet dataset directly to S3 (prefix must be empty; `_result.json` marks completion). |
| `-o -` | `list` only: stream NDJSON rows to stdout (result JSON goes to stderr). |
| *(no `-o`)* | Statistics only (`objects`, `bytes`, `top_prefixes`, or `diff` counts). |
| `--delimiter /` | `list`: single-level listing with folder rows. |
| `--versions` | `list`: all object versions and delete markers (`ListObjectVersions`). |
| `--compare etag\|size\|checksum` | `diff`: comparison mode (default `etag`). |
| `--resume` | Continue an interrupted or crashed local `-o DIR` run from `_checkpoint.wal`. |
| `--endpoint-url URL` | Custom S3-compatible endpoint (MinIO, R2, B2, OSS, BOS, …). |
| `--target-endpoint-url URL` | `diff`: right-side endpoint for cross-provider diffs. |
| `--path-style` | Force path-style addressing (automatic for IP / `localhost` endpoints and custom domains without wildcard DNS/TLS). |
| `--no-sign-request` | Send unsigned requests without loading AWS credentials (for public buckets). |
| `--region REGION` | Override signing region. |
| `-c N` | Max concurrent requests per side. Without `-c`, auto-scales from 100 up to 1,024 by RTT and backs off on throttling. |
| `--dry-run` | Print the execution plan without contacting S3. |
| `--trace FILE` | Write per-request JSONL diagnostics (`-` for stderr). |
| `-v`, `-vv` | Human progress/debug logs on stderr. |

## Result Contract

Every invocation emits one JSON document (`s3tl.result/1`) on stdout (or the
last line of stderr for `list -o -`). Full schema and error codes:
[docs/agent-usage.md](docs/agent-usage.md).

| Exit | Meaning | Error codes |
|---:|---|---|
| 0 | Success (`ok: true`) | — |
| 1 | Internal bug | `internal.*` |
| 2 | Invalid CLI / input | `usage.*` |
| 3 | Credentials, bucket, region, or endpoint error | `auth.*`, `config.*`, `endpoint.*`, `compat.*` |
| 4 | Retryable network / throttle / 5xx failure | `net.*` |
| 5 | Output write or commit failure | `output.*` |
| 130 | Interrupted (`SIGINT` / `SIGTERM`); resumable for `-o DIR` | `interrupted` |

## Output Formats

`-o DIR` writes atomic Parquet parts (`part-NNNNN.parquet`) and `_result.json`:

```python
import duckdb
duckdb.sql("SELECT count(*), sum(size) FROM 'out/part-*.parquet'")
```

- **`list` (`s3tl.list/2`)**: `key` (string), `size` (uint64), `last_modified`
  (timestamp ms UTC; pre-1970 timestamps are preserved losslessly as signed
  milliseconds, and absent timestamps are `NULL`),
  `etag_md5` (fixed_size_binary(16)), `etag_parts` (uint16), `etag_other`
  (string), `storage_class` (string, dictionary-encoded in Parquet).
  `--delimiter` adds folder rows (`size = 0`, metadata null).
- **`list --versions` (`s3tl.list-versions/2`)**: adds `version_id` (string),
  `is_latest` (bool), `is_delete_marker` (bool), ordered newest-first per key.
- **`diff` (`s3tl.diff/2`)**: writes differing keys only, relative to each
  side's prefix, in key order across parts: `key`, `status`
  (`left_only` / `right_only` / `changed`), plus `left_*` and `right_*`
  (`size`, `last_modified`, `etag_md5`, `etag_parts`, `etag_other`). Equal keys
  are counted in `diff.equal`.
- **Parquet v2 engine compatibility**: files use standard Parquet v2 data pages
  (`DELTA_BYTE_ARRAY`, `DELTA_BINARY_PACKED`, `RLE_DICTIONARY`, `PLAIN` + Zstd),
  readable directly by DuckDB, Polars, Apache Arrow / PyArrow, Apache Spark,
  Trino, ClickHouse, and DataFusion (legacy Parquet v1-only readers such as old
  Hive/Impala releases are not supported).
- **NDJSON (`list -o -`)**: `{"key","size","last_modified","etag","storage_class"}`
  (plus `version_id`, `is_latest`, `is_delete_marker` with `--versions`).
- **S3 output (`-o s3://bucket/prefix/`)**: streams 16 MiB multipart parts
  directly to S3, rotating across `part-NNNNN.parquet` every 10M rows to stay
  well below S3's 10,000-part limit; parts are finalized on full success before
  uploading `_result.json` as the completion marker (S3 has no cross-object
  transactions, so readers should treat `_result.json` with `ok: true` as
  authoritative), and any error/interrupt aborts and cleans up (not resumable).

## Interrupt and Resume

Local `-o DIR` runs (`list` and `diff`) rotate Parquet parts incrementally and
append CRC32-framed commits to `DIR/_checkpoint.wal`. On `Ctrl-C`, `SIGTERM`,
hard `SIGKILL`, or mid-run network/setup/output failure (including disk full),
already-committed parts and `_checkpoint.wal` are preserved — rerun the same
command with `--resume` (a second `SIGINT`/`SIGTERM` exits immediately with
code 130 without emitting JSON):

```bash
s3tl list s3://my-bucket/ -o out/            # stopped: exit 130
s3tl list s3://my-bucket/ -o out/ --resume   # completes missing ranges
```

`_checkpoint.wal` is removed when the run succeeds, and `_result.json` reports
cumulative `stats.{objects,folders,bytes}` and `diff.*` counts across all
resumed runs. Resuming a completed dataset with matching parameters replays
`_result.json` (exit 0).

## Docs

- [docs/agent-usage.md](docs/agent-usage.md) — JSON result schema, error codes, WAL & trace contract
- [docs/tuning.md](docs/tuning.md) — Partitioning, splitting, congestion window, and Parquet v2 architecture
- [docs/providers.md](docs/providers.md) — AWS S3, MinIO, R2, B2, OSS, BOS, proxy, and `s3tl check`
- [docs/development.md](docs/development.md) — Building, testing, and benchmarking locally
- [docs/releasing.md](docs/releasing.md) — Release packaging and verification

## License

Apache-2.0 — see [LICENSE](LICENSE) and [NOTICE](NOTICE).
