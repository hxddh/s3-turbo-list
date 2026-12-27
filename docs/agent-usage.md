# The s3tl Contract (`v5.0`)

Machine-readable specification for scripts, CI jobs, and agents.

## Streams

- **stdout** carries one JSON result document (`s3tl.result/2`) for every
  invocation (success, failure, usage error, `--dry-run`, `check`).
- With `list -o -`, stdout carries NDJSON rows (unordered) and the result JSON
  is the **last line of stderr** (compact JSON). The first frames flush early
  so closing the pipe (e.g. `| head -n 1`) cancels pending S3 requests
  immediately and stops the run with exit 5 (`output.write_failed`).
- On interactive TTY stderr (when not `-o -` and not `--trace -`), `s3tl`
  renders a single-line in-place `\r` progress bar (rate, requests, concurrency)
  and clears it cleanly before exit. When stderr is not a TTY (pipes/CI/agents),
  **0 bytes of ANSI or progress noise are emitted**.
- `s3tl` never prompts. `--help` and `--version` print text and exit 0.

## Exit Codes

| Exit | Class | Error codes | Action |
|---:|---|---|---|
| 0 | success | — | — |
| 1 | internal | `internal.error`, `internal.panic` | Bug; report it. |
| 2 | usage | `usage.*` | Fix CLI arguments or output path. |
| 3 | setup | `auth.*`, `config.*`, `endpoint.*`, `compat.*` | Fix credentials, bucket, region, or endpoint. |
| 4 | retryable | `net.*` | Retry later (`--resume` when `resume.checkpoint` is set). |
| 5 | output | `output.*` | Fix destination (disk space, permissions, conflict, closed pipe); rerun with `--resume` when `resume.checkpoint` is set. |
| 130 | interrupted | `interrupted` | For `-o DIR` or `-o s3://`, rerun with `--resume`. A second `SIGINT`/`SIGTERM` exits immediately with code 130 without emitting JSON. |

`error.retryable` is `true` only for exit codes 4 and 130.

## Result Document (`s3tl.result/2`)

All top-level keys are always present (`null` when not applicable):

| Key | Type | Notes |
|---|---|---|
| `schema` | string | `"s3tl.result/2"` |
| `version` | string | `s3tl` version |
| `command` | string | `list`, `diff`, `check`, or `unknown` |
| `ok` | bool | `exit_code == 0` |
| `status` | string | `success`, `failed`, `interrupted`, or `planned` |
| `exit_code` | int | See exit code table |
| `error` | object \| null | `{code, message, retryable, hint, stage, retry_after_ms, recovery_action}` |
| `source`, `target` | object \| null | `{url, bucket, prefix, region, endpoint_url, path_style, delimiter}` (`endpoint_url` redacted; `null` = AWS S3) |
| `versions` | bool \| null | `list`: whether `--versions` was enabled (`null` for `diff` / `check`) |
| `compare` | string \| null | `diff`: comparison mode (`etag`, `size`, `checksum`; `null` for `list` / `check`) |
| `resume_state` | string \| null | Top-level resume lifecycle state: `"fresh"`, `"resumed"`, `"already_completed"`, or `null` |
| `resume_command` | string \| null | Top-level POSIX-shell-escaped command with `--resume` when a resumable checkpoint exists |
| `output` | object \| null | `{format, path, glob, schema, files: [{path, rows, bytes, min_key, max_key}], rows}` (`schema` matches actual format: Parquet columns for `parquet`, NDJSON fields for `ndjson`, `null` for `none`; also populated on `--dry-run`) |
| `stats` | object \| null | `{objects, folders, bytes, elapsed_secs, throttled, timeouts, top_prefixes, requests, probes, hedged, head_requests, segments, avg_concurrency, peak_concurrency}` (dataset counts pure-folded from committed ledger; timing/request metrics per-run) |
| `diff` | object \| null | `{left_only, right_only, changed, equal, verified_equal, unverified}` (pure-folded from committed ledger) |
| `resume` | object \| null | `{resumed, checkpoint, remaining_ranges}` |
| `plan` | object \| null | `--dry-run` only: `{partitioning, partitioning_reason, concurrency, compare, versions, no_sign_request, request_url, max_keys, resume_ranges, first_part, already_complete, region}` |
| `check` | object \| null | `check` only: `{credentials, region, endpoint_url, path_style, request_url, proxy, probe}` |
| `warnings` | string[] | Non-fatal warnings (including probe overhead warnings when `probes > requests` and high XML read-amplification warnings) |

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
| `usage.output_not_empty` | 2 | `-o DIR` is non-empty or `-o s3://` prefix already has objects. |
| `usage.output_locked` | 2 | `-o DIR` is actively locked by another running `s3tl` process (`._s3tl.lock`). |
| `usage.resume_needs_output` | 2 | `--resume` requires `-o DIR` or `-o s3://...`. |
| `usage.checkpoint_mismatch` | 2 | `_checkpoint` or `_manifest.json` belongs to a different source/target/options. |
| `usage.checkpoint_unreadable` | 2 | Corrupt or non-ledger `_checkpoint`, or missing referenced part file. |
| `usage.invalid_trace` | 2 | `--trace` is empty or conflicts with stdout result stream (including aliases/symlinks). |
| `auth.missing_credentials` | 3 | No credentials found in AWS chain. |
| `auth.credentials_error` | 3 | Credential provider failed (SSO/process/profile/IMDS configuration error). |
| `auth.expired_token` | 3 | Session token expired or invalid. |
| `auth.invalid_access_key` | 3 | Access key ID rejected. |
| `auth.access_denied` | 3 | Missing `s3:ListBucket` (or `s3:GetObject` in checksum diff). |
| `auth.signature_mismatch` | 3 | Secret key, region, or addressing mismatch. |
| `config.wrong_region` | 3 | Bucket belongs to another region (`PermanentRedirect` / `TemporaryRedirect` / HTTP 301/307; surfaces `x-amz-bucket-region` in `error.hint` when present). |
| `config.missing_region` | 3 | Region could not be resolved. |
| `config.no_such_bucket` | 3 | Bucket does not exist or bucket name is invalid (`NoSuchBucket` / `InvalidBucketName`). |
| `config.clock_skew` | 3 | System clock outside S3 skew window. |
| `endpoint.inconsistent_listing` | 3 | Keys returned out of order/duplicated, or `check` detected `delimiter=/` returning `0` objects and `0` common prefixes on a non-empty prefix (`delimiter_broken`). |
| `endpoint.tls_error` | 3 | TLS certificate verification or handshake configuration failure (non-retryable). |
| `endpoint.unsupported` | 3 | Operation not supported (HTTP 405/501/505 / `NotImplemented` / `NotSupported` / unexpected XML root). |
| `endpoint.bad_request` | 3 | Endpoint rejected request parameters (HTTP 400 / `InvalidArgument` / `BadRequest`). |
| `endpoint.malformed_response` | 3 | Endpoint returned syntactically or semantically corrupt XML (e.g. illegal char ref, negative/overflow `<Size>`, invalid `<LastModified>`), failing fast without retries. |
| `endpoint.unreachable` | 3 | DNS, proxy, or TCP connect failure before any response. |
| `compat.pagination_broken` | 3 | `IsTruncated=true` with missing/repeating/ignored pagination tokens or markers, or `check` detected `max-keys=1` returning `> 1` objects (`max_keys_ignored`). |
| `compat.start_after_broken` | 3 | `check` detected that the endpoint ignores, misorders, or silently truncates `start-after` (`overall_status: "partial"`, `capabilities.start_after.status: "broken"`); empty and single-object prefixes report `"skipped"`. |
| `net.throttled` | 4 | Rate-limited past retry budget (429/503/`SlowDown`). |
| `net.timeout` | 4 | Requests timed out past retry budget. |
| `net.unavailable` | 4 | Repeated 5xx server errors. |
| `net.error` | 4 | Other transient transport, service, or credential-refresh failure. |
| `output.conflict` | 5 | Concurrent writer published `_manifest.json` first (`412 PreconditionFailed`); loser's isolated parts rolled back cleanly. |
| `output.write_failed` | 5 | Local file, result JSON (`stdout` or `-o -` `stderr`)/pipe write (closing `-o -` exits cleanly without `ERROR` log spam), or S3 multipart upload failed. |
| `internal.error`, `internal.panic` | 1 | Unexpected internal failure. |
| `interrupted` | 130 | Stopped by `SIGINT` / `SIGTERM`. |

## Immutable Chunk Ledger & Dataset Layout

Both local `-o DIR` and S3 `-o s3://bucket/prefix/` datasets use the same
lakehouse-clean file naming (all control/temp files start with `_` or `._`):

| File / Object | Description |
|---|---|
| `part-<run_tag>-NNNNN.parquet` | Run-Tag isolated committed Parquet v2 parts (local atomic rename from `._part-<run_tag>-NNNNN.parquet.tmp`). |
| `_manifest.json` | Authoritative atomic publish fence (`s3tl.result/2` + `run_tag` + identity). |
| `_checkpoint` | Immutable CRC32-framed chunk ledger (`s3tl.ledger/5`, magic `S3TLLDG5`), deleted upon publishing `_manifest.json`. |
| `._s3tl.lock` | Local advisory exclusive lockfile held while a run writes to `DIR` and removed on exit. |

- **Single source of truth**: every committed part (or zero-row equal-diff
  progress commit) appends one CRC32-sealed `CommittedChunk` record (`rows`,
  `file_bytes`, `objects`, `folders`, `data_bytes`, `min_key`, `max_key`,
  `diff`, `prefix_sketch`). Uncommitted buffers are pure in-memory drafts;
  final `stats`, `diff`, `top_prefixes`, and `output.files` are derived solely
  by pure-folding the committed ledger.
- **100% idempotent `--resume` (local & S3)**:
  - Empty target / orphan temps only → starts fresh (`resume_state: "fresh"`).
  - Matching `_checkpoint` → resumes remaining ranges (`resume_state: "resumed"`). Local runs keep the directory's `run_tag` under `._s3tl.lock`; S3 runs isolate newly written parts under a fresh per-attempt `run_tag` while preserving historically committed part names in `_checkpoint`.
  - Matching `_manifest.json` → zero source scans, replays manifest immediately (`resume_state: "already_completed"`, exit 0).
  - Mismatched parameters → fails fast (`usage.checkpoint_mismatch`, exit 2).
- **Fail-Closed S3 preflight, optimistic CAS & Run-Tag isolation**: `-o s3://`
  verifies prefix emptiness fail-closed (if `ListObjectsV2` returns `403`, falls
  back to `HEAD _manifest.json` + `HEAD _checkpoint`; if still unreadable,
  refuses). Multipart parts tag `CreateMultipartUpload` with
  `x-amz-meta-s3tl-run-id`, reject empty `UploadPart` ETags fail-closed, and
  verify both exact `Content-Length` and identity (`run_id` or precomputed S3
  multipart ETag) on ambiguous `CompleteMultipartUpload` responses before
  certifying a part. `_checkpoint` updates use optimistic CAS
  (`If-None-Match: *` on creation, `If-Match: <etag>` on updates, with HTTP 501
  fallback), and `_manifest.json` publishes with conditional `If-None-Match: *`
  (ambiguous transport drops verify manifest ownership via `GET _manifest.json`
  and never delete an unverified manifest). On `412` conflict, the losing run
  deletes **only** its own newly created `part-<attempt_tag>-*` objects — zero
  damage to historical checkpoint parts or the winning run.
- **Parquet `s3tl.*/3` metadata**: `s3tl.schema` = `s3tl.list/3`,
  `s3tl.list-versions/3`, or `s3tl.diff/3`; `created_by` =
  `s3tl version <version>`; native `ColumnIndex` + `OffsetIndex` (16,384-row
  pages on `key`, `size`, `last_modified`), all-column `Statistics`, and
  verified `sorting_columns` (`key ASC`).

## Recipes

```bash
# Idempotent pipeline step (safe on first run, retry, or replay — local or S3)
out=$(s3tl list s3://b/p/ -o run/ --resume); code=$?
case $code in
  0) jq -r '.output.files[].path' <<<"$out" ;;
  4|130)
    cmd=$(jq -r '.resume_command // empty' <<<"$out")
    echo "retryable ($code): $cmd" >&2 ;;
  *) jq -r '.error.code, .error.stage, .error.recovery_action' <<<"$out"; exit $code ;;
esac

# Check if two prefixes are identical
s3tl diff s3://a/p/ s3://b/p/ \
  | jq -e '.ok and .diff.left_only + .diff.right_only + .diff.changed == 0'
```

## Trace Events (`--trace`)

JSONL, one event per request (`ListObjectsV2`, `ListObjectVersions`,
`HeadBucket`, `Probe`, `ListObjectsV2SegmentSummary` /
`ListObjectVersionsSegmentSummary`), plus a 1 Hz `progress` heartbeat event
(`operation: "progress"`, `elapsed_ms`, `objects`, `bytes`, `requests`,
`probes`, `in_flight`, `window_limit`). Every secret/token in URLs, headers,
and reflected error bodies is redacted before output.
