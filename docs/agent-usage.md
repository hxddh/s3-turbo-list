# The s3tl Contract

Machine-readable specification for scripts, CI jobs, and agents.

## Streams

- **stdout** carries one JSON result document (`s3tl.result/1`) for every
  invocation (success, failure, usage error, `--dry-run`, `check`).
- With `list -o -`, stdout carries NDJSON rows (unordered) and the result JSON
  is the **last line of stderr** (compact JSON). The first frames flush early
  so closing the pipe (e.g. `| head -n 1`) cancels pending S3 requests
  immediately and stops the run with exit 5 (`output.write_failed`).
- All other stderr output is human diagnostics (`-v` / `-vv`, failure summary).
- `s3tl` never prompts. `--help` and `--version` print text and exit 0.

## Exit Codes

| Exit | Class | Error codes | Action |
|---:|---|---|---|
| 0 | success | — | — |
| 1 | internal | `internal.error`, `internal.panic` | Bug; report it. |
| 2 | usage | `usage.*` | Fix CLI arguments or output path. |
| 3 | setup | `auth.*`, `config.*`, `endpoint.*`, `compat.*` | Fix credentials, bucket, region, or endpoint. |
| 4 | retryable | `net.*` | Retry later (`--resume` when `resume.checkpoint` is set). |
| 5 | output | `output.*` | Fix destination (disk space, permissions, closed pipe); rerun with `--resume` when `resume.checkpoint` is set. |
| 130 | interrupted | `interrupted` | For `-o DIR`, rerun with `--resume`. A second `SIGINT`/`SIGTERM` exits immediately with code 130 without emitting JSON. |

`error.retryable` is `true` only for exit codes 4 and 130.

## Result Document (`s3tl.result/1`)

All top-level keys are always present (`null` when not applicable):

| Key | Type | Notes |
|---|---|---|
| `schema` | string | `"s3tl.result/1"` |
| `version` | string | `s3tl` version |
| `command` | string | `list`, `diff`, `check`, or `unknown` |
| `ok` | bool | `exit_code == 0` |
| `status` | string | `success`, `failed`, `interrupted`, or `planned` |
| `exit_code` | int | See exit code table |
| `error` | object \| null | `{code, message, retryable, hint}` |
| `source`, `target` | object \| null | `{url, bucket, prefix, region, endpoint_url, path_style, delimiter}` (`endpoint_url` redacted; `null` = AWS S3) |
| `versions` | bool \| null | `list`: whether `--versions` was enabled (`null` for `diff` / `check`) |
| `compare` | string \| null | `diff`: comparison mode (`etag`, `size`, `checksum`; `null` for `list` / `check`) |
| `output` | object \| null | `{format, path, files: [{path, rows, bytes}], rows}` (`rows` = rows written in this run; `0` if rolled back) |
| `stats` | object \| null | `{objects, folders, bytes, elapsed_secs, throttled, timeouts, top_prefixes, requests, probes, hedged, head_requests, segments, avg_concurrency, peak_concurrency}` (`objects`, `folders`, `bytes` are cumulative across `--resume` runs; timing/request metrics are per-run) |
| `diff` | object \| null | `{left_only, right_only, changed, equal, verified_equal, unverified}` (cumulative across `--resume` runs) |
| `resume` | object \| null | `{resumed, checkpoint, remaining_ranges}` |
| `plan` | object \| null | `--dry-run` only: `{partitioning, partitioning_reason, concurrency, compare, versions, no_sign_request, request_url, max_keys, resume_ranges, first_part, already_complete, region}` |
| `check` | object \| null | `check` only: `{credentials, region, endpoint_url, path_style, request_url, proxy, probe}` |
| `warnings` | string[] | Non-fatal warnings |

`check.probe` (when a URL is passed) contains `{endpoint_url, region, bucket,
addressing_style, overall_status: compatible|partial|incompatible, tests,
capabilities: {start_after, versions}}`. `check --dry-run` is strictly offline
(`status: planned`): it skips AWS credential-chain network calls and S3 probes.
With `--no-sign-request`, `check.credentials` reports `{"found": null, "skipped": "no_sign_request"}`.

## Error Codes

| Code | Exit | Meaning |
|---|---:|---|
| `usage.invalid_argument` | 2 | Unparsable CLI arguments. |
| `usage.invalid_url` | 2 | Invalid `s3://bucket[/prefix]` URL. |
| `usage.invalid_endpoint` | 2 | Invalid `http(s)://` endpoint URL. |
| `usage.invalid_region` | 2 | Invalid or malformed region name. |
| `usage.invalid_output` | 2 | Disallowed `-o` value (e.g. `diff -o -`). |
| `usage.output_not_a_directory` | 2 | `-o` path exists and is a file. |
| `usage.output_not_empty` | 2 | `-o DIR` is non-empty or `-o s3://` prefix has objects. |
| `usage.output_locked` | 2 | `-o DIR` is actively locked by another running `s3tl` process (`._s3tl.lock`). |
| `usage.resume_needs_output` | 2 | `--resume` requires a local `-o DIR`. |
| `usage.no_checkpoint` | 2 | No resumable WAL and no matching completed dataset. |
| `usage.checkpoint_mismatch` | 2 | Checkpoint belongs to a different source/target/options. |
| `usage.checkpoint_unreadable` | 2 | Corrupt or non-WAL `_checkpoint.wal`, or missing referenced part file. |
| `usage.invalid_trace` | 2 | `--trace` is empty or conflicts with stdout result stream (including aliases/symlinks; `/dev/null` is allowed when stdout is also `/dev/null`). |
| `auth.missing_credentials` | 3 | No credentials found in AWS chain. |
| `auth.credentials_error` | 3 | Credential provider failed (SSO/process/profile/IMDS configuration error). |
| `auth.expired_token` | 3 | Session token expired or invalid. |
| `auth.invalid_access_key` | 3 | Access key ID rejected. |
| `auth.access_denied` | 3 | Missing `s3:ListBucket` (or `s3:GetObject` in checksum diff). |
| `auth.signature_mismatch` | 3 | Secret key, region, or addressing mismatch. |
| `config.wrong_region` | 3 | Bucket belongs to another region. |
| `config.missing_region` | 3 | Region could not be resolved. |
| `config.no_such_bucket` | 3 | Bucket does not exist or bucket name is invalid (`NoSuchBucket` / `InvalidBucketName`). |
| `config.clock_skew` | 3 | System clock outside S3 skew window. |
| `endpoint.inconsistent_listing` | 3 | Keys returned out of order or duplicated. |
| `endpoint.tls_error` | 3 | TLS certificate verification or handshake configuration failure (non-retryable). |
| `endpoint.unsupported` | 3 | Operation not supported (HTTP 405/501/505 / `NotImplemented` / `NotSupported` / unexpected XML root). |
| `endpoint.bad_request` | 3 | Endpoint rejected request parameters (HTTP 400 / `InvalidArgument` / `BadRequest`). |
| `endpoint.unreachable` | 3 | DNS, proxy, or TCP connect failure before any response. |
| `compat.pagination_broken` | 3 | `IsTruncated=true` with missing, repeating, or ignored pagination tokens/markers. |
| `net.throttled` | 4 | Rate-limited past retry budget (429/503/`SlowDown`). |
| `net.timeout` | 4 | Requests timed out past retry budget. |
| `net.unavailable` | 4 | Repeated 5xx server errors. |
| `net.error` | 4 | Other transient transport, service, or credential-refresh failure. |
| `output.write_failed` | 5 | Local file, result JSON (`stdout` or `-o -` `stderr`)/pipe write, or S3 multipart upload failed. |
| `internal.error`, `internal.panic` | 1 | Unexpected internal failure. |
| `interrupted` | 130 | Stopped by `SIGINT` / `SIGTERM`. |

## Dataset Directory & Crash-Recovery WAL

Local `-o DIR` datasets contain:

| File | Description |
|---|---|
| `part-NNNNN.parquet` | Committed Parquet v2 parts (atomic rename from `.part-NNNNN.parquet.tmp`). |
| `_result.json` | Copy of the result JSON written on commit. |
| `_checkpoint.wal` | Single-file CRC32-framed binary WAL (`s3tl.wal/3`, magic `S3TLWAL3`), created atomically and deleted on completion. |
| `._s3tl.lock` | Advisory exclusive lockfile held while a run writes to `DIR` and removed on exit. |

- Long runs rotate parts incrementally and append synced WAL commits (with
  cumulative totals and `top_prefixes` sketches), so `SIGKILL`, OOM, or mid-run
  output errors (such as disk full / `ENOSPC`) preserve durable committed parts
  and `_checkpoint.wal` for `--resume`. Sparse-diff and zero-diff runs also
  flush periodic synced WAL progress commits as equal keys advance (without
  fragmenting tiny open diff buffers into tiny part files) so hard `SIGKILL`
  keeps resumable checkpoints.
- Recovery validates every frame's CRC32 from raw bytes, verifies all
  referenced parts exist on disk, stops cleanly before any torn or corrupt tail,
  and deletes unaccounted parts and `.tmp` files. A fresh `-o DIR` run also
  self-heals leftover orphan `.*.tmp` files and unlocked `._s3tl.lock` files
  (after acquiring the lock), while still rejecting any committed parts or WAL
  unless `--resume` is passed.
- **A dataset is complete when `_result.json` has `ok: true` and
  `_checkpoint.wal` is absent.**
- Resuming an already-complete dataset with matching parameters replays
  `_result.json` (exit 0).
- Parquet file key-value metadata records `s3tl.schema` = `s3tl.list/2`,
  `s3tl.list-versions/2`, or `s3tl.diff/2` and `created_by` =
  `s3tl version <version>`. Pre-1970 `last_modified` timestamps and
  `1970-01-01T00:00:00Z` are preserved losslessly as signed milliseconds;
  absent timestamps and Go zero-time sentinels (`0001-01-01T00:00:00Z`) are
  written as `NULL`.

## S3 Output (`-o s3://bucket/prefix/`)

Streams 16 MiB multipart parts directly to S3 with no local disk spooling,
rotating to a new `part-NNNNN.parquet` object every 10M rows so large datasets
never hit S3's 10,000-part per-object limit. On full success, `s3tl` re-checks
that the target prefix is still empty, finalizes the multipart part objects,
and uploads `prefix/_result.json` (`ok: true`) last using conditional
`If-None-Match: *` (with automatic HTTP 501 fallback on endpoints that do not
support conditional PUT) so concurrent writers never silently overwrite a
winning run's `_result.json`. Because S3 has no cross-object transactions,
parts become visible as they complete; **downstream consumers should treat
`prefix/_result.json` with `ok: true` as the authoritative dataset completion
marker.** Any error or interrupt drains in-flight part uploads, aborts
unfinished multipart uploads, and best-effort deletes already-completed parts
(surfacing any failed rollback deletes honestly in `error.message` and
`warnings`). Not resumable.

## Recipes

```bash
# Retry or resume based on exit class
out=$(s3tl list s3://b/p/ -o run/); code=$?
case $code in
  0) jq -r '.output.files[].path' <<<"$out" ;;
  4|130)
    if jq -e '.resume.checkpoint' <<<"$out" >/dev/null; then
      s3tl list s3://b/p/ -o run/ --resume
    else
      sleep 60; s3tl list s3://b/p/ -o run/
    fi ;;
  *) jq -r '.error.code, .error.hint' <<<"$out"; exit $code ;;
esac

# Check if two prefixes are identical
s3tl diff s3://a/p/ s3://b/p/ \
  | jq -e '.ok and .diff.left_only + .diff.right_only + .diff.changed == 0'
```

## Trace Events (`--trace`)

JSONL, one event per request (`ListObjectsV2`, `ListObjectVersions`,
`HeadBucket`, `Probe`, plus `ListObjectsV2SegmentSummary` /
`ListObjectVersionsSegmentSummary` per segment) with fields: `timestamp`,
`operation`, `endpoint_url` (redacted), `region`, `addressing_style`, `bucket`,
`prefix`, `delimiter`, `start_after`, `max_keys`, `continuation_token`,
`http_status`, `s3_error_code`, `s3_error_message`, `request_id`,
`request_id_2`, `retry_attempt`, `latency_ms`, `retryable`, `fatal`,
`is_truncated`, `next_continuation_token`, `key_count`, `contents_count`,
`common_prefixes_count`, `first_key`, `last_key`, `hedged`, and segment summary
fields (`segment_index`, `segment_pages`, `segment_objects`,
`segment_common_prefixes`, `ended_by`, `end_before`).
