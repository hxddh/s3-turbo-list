# s3tl 1.9 (unreleased): client CPU, versions parsing, startup at high latency (2026-12-04)

Second half of the round recorded in
`checksum-cores-and-finished-segments-20261204.md`, which left client CPU,
`--versions` and startup unmeasured: the mock itself was the bottleneck and
served no ListObjectVersions. Everything ran on 127.0.0.1 (4 vCPU shared by
s3tl and the mock, `AWS_EC2_METADATA_DISABLED=true`); no cloud endpoint was
contacted.

## The mock first

The Go mock now renders pages with buffer appends from a pool instead of
`fmt`/`encoding/xml`, and serves ListObjectVersions (`-versions N`: N
versions a key, newest first, ids `v0000...`, `key-marker` /
`version-id-marker` paging). Listing 5M flat keys at 0 ms, the mock went
from 9.1 to 1.6 CPU-s; the client is now the larger consumer, so client CPU
can be profiled (`perf`, line tables).

## Changes

1. **Statistics fold** (`PrefixRunFolder::add`): the serial statistics task
   compared the prefix bytes of every key with the current run's before
   anything cheaper. It now checks the run is open and the lengths match
   first. 5M flat keys at 0 ms: 2.94 → 2.53 CPU-s, 1.09 → 0.96 s.
2. **ListObjectVersions fast path** (`src/list_page.rs`,
   `tasks_s3/chain.rs`): the ListObjectsV2 fast parser became generic over
   its row type. For a 200 `ListVersionsResult`, `<Version>` and
   `<DeleteMarker>` rows are built from the response bytes in one pass (ETag,
   storage class, `IsLatest`, the marker flag exactly as the SDK path sets
   them) and the SDK parses the document without them, for the paging
   fields. A duplicate field, a missing key, an `IsLatest` other than
   `true`/`false`, or anything outside the strict subset falls back to the
   SDK for that page.

| 1M keys x 5 versions, 0 ms | before | after |
|---|---:|---:|
| Wall | 6.2 s | 1.44 s |
| Client CPU | 22 CPU-s | 4.3 CPU-s |

Sorted output identical between the two builds. No CLI option, result field,
error code, exit code, schema or checkpoint changed.

## Measured, not changed

- **Output path (`-o`).** Writing Parquet adds about 0.3 µs a row, mostly
  zstd; dictionaries are already off on the near-unique columns. Not
  changed.
- **Diff at 0 ms.** 5M keys a side: 2.44 s, 6.9 CPU-s, dominated by page
  parsing (both sides) which already takes the fast path. No cheap win left.
- **Startup at 200 ms, 1M flat keys** (2.43 s run, from `--trace`):
  - 0-0.6 s: the first segment lists alone (one page in flight) while
    discovery runs its three round trips: the root page, one round of
    sizing probes (7), one round of cut probes (100-200);
  - 0.7 s: the 99 boundaries become cuts, about 100 pages in flight;
  - 1.0 s: about 384 in flight (the cap sized from page latency);
  - 1.7-2.4 s: the last segment's tail, one page a round trip.

  The three round trips are the minimum for real-key boundaries: the cut
  probes need the run's size, and the size needs the root page. Saving one
  would mean cutting at interpolated keys, which `docs/tuning.md` rules out
  (every boundary is a real key the endpoint returned). The cut probes of one
  round return together, so handing them over one by one gains nothing. The
  tail variants of the first note (local tail cuts, one-page children) did
  not win. Not changed.

## Tried and dropped

Nothing new beyond the first note's table: the output and startup items
above were measured and analysed, not prototyped.

## Tests

- `versions_differential_against_sdk_deserializer`: 800 generated version
  pages (431 on the fast path, 39 falling back, 330 errors, 5,357 rows) give
  the SDK path's rows exactly; a mutated parser fails it.
- The ListObjectsV2 differential test runs unchanged over the generic parser.

## Not covered

- Real endpoints, and version pages from providers other than the mock's
  shape (they fall back per page if outside the subset).
