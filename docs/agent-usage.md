# The s3tl contract

Everything an automated caller (a script, CI job or AI agent) can rely on.
Within major version 1, fields and error codes are only ever added; a field
is never renamed, retyped or removed, and an exit code never changes
meaning.

## Streams

- **stdout** carries exactly one JSON document, the *result*, for every
  invocation: success, failure, usage error, dry run, `check`.
- With `list -o -`, stdout carries NDJSON rows instead, and the result is the
  **last line of stderr** (compact JSON) — also for a command line that
  does not parse (since 1.13). Rows are in no particular order. A
  reader that closes the pipe early (`| head`) stops the run with exit 5
  (`output.write_failed`).
- Everything else on stderr is for humans: a one-line summary of a failure
  (`s3tl: failed (exit 3): auth.expired_token: … (hint: …)`), and with `-v`
  progress logs. Do not parse it.
- `s3tl` never prompts.
- `--help` and `--version` print text and exit 0 (no result document).

## Exit codes

| Exit | Class | Error codes | What to do |
|---|---|---|---|
| 0 | success | | |
| 1 | internal | `internal.error`, `internal.panic` | A bug; report it. |
| 2 | usage | `usage.*` | Fix the command line; rerunning unchanged fails again. |
| 3 | setup | `auth.*`, `config.*`, `endpoint.*` | Fix credentials, bucket, region or endpoint. |
| 4 | retryable | `net.*` | Retry later (with `--resume` when `resume.checkpoint` is set). |
| 5 | output | `output.*` | Fix the output location (space, permissions, closed pipe). |
| 130 | interrupted | `interrupted` | `-o DIR`: rerun with `--resume` when `resume.checkpoint` is set (an `-o s3://` run: rerun). |

`error.retryable` is `true` exactly for exit 4 and 130.

**Continuing a run.** Whenever `resume.checkpoint` is a path, the same
command plus `--resume` continues where the run stopped: after an interrupt,
and (since 1.6) after a `list -o DIR` that failed with exit 3 or 4 once it had
listed something (objects, or folder rows of a `--delimiter` listing). Since
1.13 a `diff -o DIR` does the same once it compared something: its
checkpoint holds the key it compared up to, and `--resume` compares the keys
after it into the next part (the parts in index order stay in key order). A
`--resume` that fails again before listing anything keeps the checkpoint it
started from, and `resume.checkpoint` names it (since 1.6.1). `--resume` of
a dataset that already finished reports that dataset's `_result.json` again
and exits 0, so retrying a resume is safe — when it finished as the same
listing: bucket, prefix, endpoint, `--delimiter` and `--versions`; a diff:
both sides' bucket, prefix and endpoint (else `usage.no_checkpoint`, naming
what differs). A result written before 1.6.1
does not record the delimiter: it is replayed only for a recursive resume of
a dataset that was not resumed and holds no folder rows.

## The result (`s3tl.result/1`)

Every key below is always present; `null` means "does not apply".

| Key | Type | |
|---|---|---|
| `schema` | string | `"s3tl.result/1"` |
| `version` | string | the s3tl version |
| `command` | string | `list`, `diff`, `check` (`unknown` for an unparsable command line) |
| `ok` | bool | `exit_code == 0` |
| `status` | string | `success`, `failed`, `interrupted`, or `planned` (a `--dry-run`) |
| `exit_code` | int | see above |
| `error` | object \| null | `{code, message, retryable, hint}`; `hint` may be null |
| `source` | object \| null | the listed side (left side of a diff) |
| `target` | object \| null | the right side of a diff |
| `output` | object \| null | what was written |
| `stats` | object \| null | what was listed |
| `diff` | object \| null | diff counts |
| `resume` | object \| null | checkpoint state (`-o DIR`; a diff since 1.13) |
| `plan` | object \| null | `--dry-run` only |
| `check` | object \| null | `check` only |
| `warnings` | string[] | non-fatal issues |

`source` / `target`:

| Key | |
|---|---|
| `url` | `s3://bucket/prefix` |
| `bucket`, `prefix` | |
| `region` | the signing region used (`null` in a plan when it is detected at run time) |
| `endpoint_url` | the endpoint, credentials and query removed; `null` means AWS S3 |
| `path_style` | path-style addressing |
| `delimiter` | `list`: its `--delimiter` (`""` for a recursive listing); `null` for `diff` and `check` (since 1.6.1) |

`output`:

| Key | |
|---|---|
| `format` | `parquet`, `ndjson` or `none` |
| `path` | the dataset directory, `s3://bucket/prefix/`, `-`, or `null` |
| `files` | committed parts of the dataset, including earlier resumed runs': `[{path, rows, bytes}]` (`s3://` URLs for an S3 output) |
| `rows` | rows this run wrote |

`stats`:

| Key | |
|---|---|
| `objects` | objects listed (a diff: distinct keys compared; `--versions`: versions and delete markers) |
| `folders` | folder rows of a `--delimiter` listing |
| `bytes` | total object size (a diff: of the differing keys) |
| `elapsed_secs` | wall time |
| `throttled` | requests the endpoint rejected for rate: HTTP 429 or 503, or a throttle code (`SlowDown`, `Throttling`, `RequestLimitExceeded`, …) — listing pages, probes (since 1.7.1) and HeadObject alike, a hedged request's included |
| `timeouts` | requests that timed out and were retried |
| `top_prefixes` | the 10 directories (key prefix up to the last `/`) with the most objects: `[{prefix, objects, bytes}]` |
| `requests` | listing requests sent (pages, retries and hedges included; not HeadObject, since 1.7.1) |
| `probes` | partitioning probes sent (startup discovery and runtime splits) |
| `hedged` | requests sent again because the first was slow (pages, counted in `requests`, and probes, counted in `probes`; since 1.7; HeadObject requests of `--compare checksum`, counted in `head_requests`, since 1.9) |
| `head_requests` | `diff --compare checksum`: HeadObject requests, and the one-key listings that check a refused one (since 1.7.1; 1.7.0 counted them in `requests`) |
| `segments` | segments listed (startup partitions and split children) |
| `avg_concurrency` | request slots in use on average over the run (a listing page or a `--compare checksum` HeadObject takes a slot, a probe a third; a diff adds its sides') |
| `peak_concurrency` | most request slots in use at once (at most `-c`; a diff adds its two sides' peaks) |

`diff`: `{left_only, right_only, changed, equal, verified_equal,
unverified}` — key counts. `verified_equal` (included in `equal`) and
`unverified` (included in `changed`) are the same-size pairs with different
ETags that `--compare checksum` proved equal or could not settle; both are 0
in the other modes. With `--compare checksum`, a refused HeadObject (a bare
400/403) is checked with one `max-keys=1` listing of the side, shared by
refusals that meet it in flight: credentials that can no longer list fail
the run with that listing's error code (e.g. `auth.expired_token`); a check
that stays throttled or failing fails it as `net.*`; a side whose HeadObject
was refused for 32 objects and allowed for none fails it with
`auth.access_denied` (no `s3:GetObject`). Otherwise the object alone is
refused: its pair stays unverified, and a `warnings` entry counts such
objects.

`resume`: `{resumed, checkpoint, remaining_ranges}` — `resumed` is true when
this run continued a checkpoint; `checkpoint` is the path of the checkpoint
left for `--resume` (null when the listing is complete). After a resume,
`stats` describe the last run; the dataset's rows are the sum of
`output.files[].rows`. A diff that stopped part-way counts in `diff` the
differing keys it wrote (`equal` is 0); a resumed diff counts the keys it
compared.

`plan` (dry run): `partitioning` (`startup_discovery`, `single_segment`,
`checkpoint`), `partitioning_reason`, `concurrency` (what each side starts
with: `-c`, or 100; without `-c` a side raises it, up to 1,024, when the
endpoint's latency calls for it, and `stats.peak_concurrency` shows what it
reached), `compare` (`etag`,
`size`, `checksum`; null for `list`), `versions` (bool; null for `diff`),
`max_keys`,
`resume_ranges`, `first_part`, `already_complete` (`--resume` of a dataset
that already finished: the run would report its `_result.json` again and
list nothing), `region` (how the region will be chosen). `--dry-run` always
plans (exit 0, `status: planned`), whatever the directory holds.

`check`: `credentials` (`{found, expires_at}` or `{found: false, error}`),
`region`, `endpoint_url`, `path_style`, `request_url` (the URL a listing
request goes to), `proxy` (the proxy it goes through, or null), and `probe`
(with an S3 URL): `{endpoint_url, region, bucket, addressing_style,
overall_status: compatible|partial|incompatible, tests: [...], capabilities:
{start_after, versions}}`. `capabilities.start_after` (`supported`, `broken`,
`unsupported`, or `skipped`) checks whether `ListObjectsV2` with `start-after`
returns keys strictly after the cursor; `capabilities.versions` (`supported` or
`unsupported`) checks whether `ListObjectVersions` works for `--versions`
without failing `check` when credentials only allow `s3:ListBucket`.
`check` fails (exit 3 or 4) when no credentials are found, when the probe is
`incompatible`, or when any `ListObjectsV2` test fails (even if HeadBucket
answered); `source` describes the URL it checked.

## Error codes

| Code | Exit | Meaning |
|---|---|---|
| `usage.invalid_argument` | 2 | The command line does not parse. |
| `usage.invalid_url` | 2 | Not `s3://bucket[/prefix]`. |
| `usage.invalid_endpoint` | 2 | The endpoint is not an `http(s)://` URL. |
| `usage.invalid_output` | 2 | `-o` value not allowed here (e.g. `diff -o -`). |
| `usage.output_not_a_directory` | 2 | `-o` names an existing file. |
| `usage.output_not_empty` | 2 | `-o DIR` is not empty (the hint says whether it holds a resumable run), or `-o s3://…` already holds objects. |
| `usage.resume_needs_output` | 2 | `--resume` without a local `-o DIR` (an S3 output is not resumable). |
| `usage.no_checkpoint` | 2 | `--resume` into a directory without a checkpoint that did not finish either (a finished one is reported, exit 0), or that finished as another listing (bucket, prefix, endpoint, delimiter or `--versions`; the message names what differs). |
| `usage.checkpoint_mismatch` | 2 | The checkpoint belongs to another run (bucket, prefix, endpoint or options; a diff's target and `--compare`); the message names both values. Endpoints compare without case, default port or trailing slash. |
| `usage.invalid_trace` | 2 | `--trace` names stdout, which carries the result (`check` too, since 1.13). |
| `usage.checkpoint_unreadable` | 2 | The checkpoint cannot be read. |
| `auth.missing_credentials` | 3 | No credentials in the SDK chain. |
| `auth.expired_token` | 3 | Expired or invalid session token. |
| `auth.invalid_access_key` | 3 | The access key does not exist on this endpoint. |
| `auth.access_denied` | 3 | Not allowed to list the bucket. |
| `auth.signature_mismatch` | 3 | Wrong secret key, region or addressing style. |
| `config.wrong_region` | 3 | The bucket is in another region. |
| `config.missing_region` | 3 | No region could be resolved. |
| `config.no_such_bucket` | 3 | The bucket does not exist on this endpoint (also an `-o s3://` output bucket, since 1.13). |
| `config.clock_skew` | 3 | The endpoint refused the request time (`RequestTimeTooSkewed`): fix the clock (since 1.13; was `auth.access_denied`). |
| `endpoint.inconsistent_listing` | 3 | The endpoint returned keys out of order or repeated them. |
| `endpoint.unsupported` | 3 | The endpoint does not implement the request (HTTP 501/505, `NotImplemented`; e.g. `--versions` without ListObjectVersions) (since 1.13; was `net.error`, exit 4). |
| `endpoint.unreachable` | 3 | The connection was refused or the host did not resolve before the endpoint ever answered (wrong `--endpoint-url`, DNS or proxy). Reported at once. |
| `compat.pagination_broken` | 3 | `s3tl check` detected an endpoint that returned `IsTruncated=true` without a `NextContinuationToken` (since 2.1). |
| `net.throttled` | 4 | Rate limited until the retry budget ran out. |
| `net.timeout` | 4 | Requests kept timing out. |
| `net.unavailable` | 4 | The endpoint kept failing (5xx). |
| `net.error` | 4 | Other transport or unclassified service errors. |
| `output.write_failed` | 5 | Writing the dataset (a file or an S3 upload), stdout or the result file failed. (Since 1.13 the emptiness check of an `-o s3://` output reports a missing bucket, refused credentials or a timeout with the listing codes.) |
| `internal.error`, `internal.panic` | 1 | A bug. |
| `interrupted` | 130 | SIGINT / SIGTERM. |

## Dataset directory

`-o DIR` must be absent or empty, except with `--resume`. After the run:

| File | |
|---|---|
| `part-NNNNN.parquet` | committed parts (zero-padded index) |
| `_result.json` | the result document |
| `_checkpoint.json` | present only when a stopped run can be resumed (`s3tl.checkpoint/2`; v1 checkpoints `s3tl.checkpoint/1` are rejected to avoid mixing v1/v2 Parquet columns) |
| `_manifest.jsonl` | append-only crash-recovery WAL (`s3tl.wal/2`) recording mid-run rotated part commits and final checkpoints; removed when the run finishes |
| `.part-NNNNN.parquet.tmp` | parts being written; never read these |

Long local runs also rotate closed Parquet parts incrementally during execution
and durably append each commit to `_manifest.jsonl`, so even a hard `SIGKILL`
or OOM keeps already-committed parts for `--resume`. A run that is interrupted,
or that fails on the network or on its setup (exit 3 or 4) after listing
something (a diff: comparing something), commits what it wrote and leaves
`_checkpoint.json` + `_manifest.jsonl` for `--resume`. On resume, `s3tl`
compares `_checkpoint.json` and `_manifest.jsonl` and recovers whichever commit
is newer (and falls back to `_manifest.jsonl` if `_checkpoint.json` was missing
or damaged), then removes any unaccounted parts and orphaned `.tmp` files. Endpoints are stored redacted. Any other failed run
removes its temporary parts and leaves the directory as it was (and removes it
if it created it and it is empty). **The dataset is complete exactly when
`_result.json` says `ok: true` and neither `_checkpoint.json` nor
`_manifest.jsonl` is present.** List rows are in no particular order (segments
are written as they finish); a diff dataset is in key order, across its parts
in index order. The Parquet schemas are in the [README](../README.md#output);
each file's key-value metadata has `s3tl.schema` = `s3tl.list/2`,
`s3tl.list-versions/2` or `s3tl.diff/2`.

## S3 output (`-o s3://bucket/prefix/`)

The prefix must hold no objects. Parts are multipart uploads while the run
writes them and become objects only at commit: a successful run completes
them all (all or nothing) and then writes `prefix/_result.json`, so a reader
that waits for `_result.json` never sees a partial dataset. A failed or
interrupted run aborts its uploads and writes nothing. There is no
checkpoint and no `--resume`.

## Recipes

```bash
# Branch on the class, not the message.
out=$(s3tl list s3://b/p/ -o run/); code=$?
case $code in
  0) jq -r '.output.files[].path' <<<"$out" ;;
  4|130)                                                 # retryable, or interrupted
    if jq -e '.resume.checkpoint' <<<"$out" >/dev/null; then
      s3tl list s3://b/p/ -o run/ --resume              # continue where it stopped
    else
      sleep 60; s3tl list s3://b/p/ -o run/             # nothing was kept: start over
    fi ;;
  *) jq -r '.error.code, .error.hint' <<<"$out"; exit $code ;;
esac

# Are two prefixes identical?
s3tl diff s3://a/p/ s3://b/p/ | jq -e '.ok and .diff.left_only + .diff.right_only + .diff.changed == 0'

# Plan without touching S3.
s3tl list s3://b/p/ -o run/ --dry-run | jq .plan
```

## Trace events (`--trace`)

One JSON object per line, per listing request: `timestamp`, `operation`
(`ListObjectsV2`, or `ListObjectVersions` with `--versions`; `Probe` for a
partitioning probe, which names no request: it omits `endpoint_url`,
`bucket` and `addressing_style`, has an empty `prefix`, and reports its
outcome in `latency_ms`, `http_status` and `s3_error_code`), `endpoint_url` (redacted),
`region`, `addressing_style`, `bucket`, `prefix`, `delimiter` (always
present; `""` for a recursive listing), `start_after`, `max_keys`,
`continuation_token`, `http_status`, `s3_error_code`, `s3_error_message`,
`request_id`, `request_id_2`, `retry_attempt`, `latency_ms`, `retryable`,
`fatal`, `is_truncated`, `next_continuation_token`, `key_count`,
`contents_count`, `common_prefixes_count`, `first_key`, `last_key`,
`hedged` (`true` when the page was sent again for being slow; since 1.7),
and a
`ListObjectsV2SegmentSummary` event per segment (`segment_index`,
`end_before`, `segment_pages`, `segment_objects`, `ended_by`;
`ListObjectVersionsSegmentSummary` with `--versions`, whose
`segment_objects` counts versions and delete markers). Optional
fields are omitted when empty. Fields are only ever added.
