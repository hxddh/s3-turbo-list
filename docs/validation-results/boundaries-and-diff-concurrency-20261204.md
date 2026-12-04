# s3tl after 1.9.0: boundary fixes, diff concurrency, very large flat buckets (2026-12-04)

Two parts: check and close the concurrency and state-machine edges 1.9.0
introduced, then look for the next large speed-ups, keeping only what won in
alternating runs. Everything ran on 127.0.0.1 against the Go mock of the
earlier notes (1,000 keys a page, 4 vCPU shared by s3tl and the mocks,
`AWS_EC2_METADATA_DISABLED=true`). No cloud endpoint was contacted. Peak
memory is the process's maximum RSS. "Base" is the build just before each
change.

## Part 1: edges checked against the source

| Item | Finding | Outcome |
|---|---|---|
| Checksum: verification tasks after a failed write or a stop | Real. Dropping a batch left its spawned verifications (and their HEADs) running. After a failed local write the run was not quitting, and a verification stage waiting for a slot went on starting the rest of its batch (up to 8,192 HEADs) before it saw the writer gone; the merge waited for it. A stopping run's writer also waited for the batch it was settling. The merge consumed at most about one batch more (the stage's next send fails), not "a lot". | Fixed: unsettled verifications are cancelled with their batch; the stage stops on writer exit or abort, also while waiting for a slot; the writer stops waiting on abort. |
| Window: the first HEAD checked before opening | Real, small: with pages filling the window, the first HEAD waited for a slot (once a side, at most about one page latency). | Fixed: it opens the window first. |
| Window: opening woke no one | Real: waiters took the new slots one release or one 50 ms recheck at a time. | Fixed: opening wakes every waiter. |
| Window: pages share the opened ceiling | By design (1.9): diff pages stay bound by the page budget, and throttling shrinks the window. No harm measured. | Not changed. |
| `Inner::within` step cap | Degrades a place to "far", never deadlocks. Instrumented over the six diff scenarios: the cap was never reached. | Not changed. |
| `page.sent()` before the send | Real but only while a run is already stopping (send failed or cancelled): the page stayed counted. The budget is a count, so marking after delivery is order-safe. | Fixed (hardening). |
| Versions probes on the fast parser | Probes are hundreds of requests against thousands to millions of pages. | Not changed (no measurable share). |
| `parse_version` ETag | Real: version rows unescaped `&quot;...&quot;` ETags that ListObjectsV2 rows read in place. | Shared fast path. 1M keys x 5 versions: 2.28-2.34 s to 2.12-2.21 s, CPU within noise. |

Tests: `test_checksum_verification_stops_when_the_writer_fails` and
`test_checksum_verification_stops_when_the_run_aborts` (paused clock; both
hang on 1.9.0 until their timeout),
`a_first_head_opens_a_full_window_and_wakes_its_waiters` (with the wake-up
removed the waiters wait the 50 ms recheck; with the old order the first
HEAD finds no slot).

## Part 2: speed-ups

### Flat buckets past 16M keys

Startup sized a flat run by probing up to 4,096 page spans past its first
key, so a longer run was taken to end at 16,384 pages. Startup boundaries
(99 cuts, 30 ms mock):

| Keys | Last boundary, base | Last boundary, new |
|---|---|---|
| 1M | 99.2% of the keys | same |
| 5M | 99.4% | same |
| 20M | 81% | 99.3% |
| 100M | 16% (16.2M) | 99.0% |

With base, a 100M-key listing started as 99 segments over the first 16M
keys and one over the other 84M, left to runtime splitting (10,927
segments in the end). A run that reaches the last near point is now probed
at 16,384-1,048,576 pages in a second round; shorter runs send no extra
probe.

| 100M flat keys | Base | New |
|---|---|---|
| 200 ms, s | 34.6, 34.7, 35.1, 36.7, 37.2, 37.7 | 28.8, 28.8, 29.1 |
| 200 ms, requests | 105.8k-106.4k | 101.2k-101.5k |
| 200 ms, peak memory | 439-621 MB | 572-579 MB |
| 30 ms, s | 27.0, 27.8, 30.2 | 23.8, 25.5, 26.8 |

A first version probed all eleven points in one round: the same gain, but
every sized run paid four probes, +3-11% requests in the 20-directory
scenarios. With two rounds those scenarios send the same requests as base.
A 1B-key mock did not fit the box's memory; not measured.

### High-latency diff: pages in flight

A 5M-key diff at 200 ms took 9.4-11.7 s on base (5M listing: about 3.5 s).
The trace showed each side at about 400 pages in flight in the first
second, then 64-110 for the rest of the run; the merge waited 10.4 s of 11.5
for one side. Instrumenting the page budget: 1,050-1,150 of 2,048 pages
taken, 160-190 started segments (ranked 65-256 from the merge) waiting, the
64 near segments almost never waiting. Past half the budget only the
merge's own segment and the 64 after it got pages; a segment lists one page
a round trip, so about 100 pages stayed in flight while half the budget
went unused.

| Variant (5M diff, 200 ms) | Time | Peak memory |
|---|---|---|
| Base (64 share all, the rest half) | 9.4-11.7 s | 640-760 MB |
| Every segment shares all, lowest key first | 6.7-7.0 s (7 runs), 9.1-11.2 s (3 runs) | 856-913 MB; 1.08-1.11 GB in the slow runs |
| The rest share 3/4 | 7.2-7.4 s, 8.9-9.4 s | 770-915 MB |
| 128 share all | 8.9-9.9 s | 723-774 MB |
| **256 share all** (the segments a side starts ahead) | **6.9-7.8 s (10 runs)** | 803-913 MB |

The slow mode of "every segment" is the startup burst: one side reached 564
pages in flight, filled the budget with pages far ahead of the merge, and
fell to 27-37 in flight. Keeping half the budget off segments past the
start reach avoids it. Kept: 256.

A split probe that found a segment's remaining range too short to cut left
it a candidate; lowest in key order, a diff side picked it again every
50 ms round while its range only shrank. It now waits for a few more pages,
as after a failed probe.

Diff scenarios, medians of three, base and new alternating (seconds;
requests):

| Scenario | Base | 256 near | + too-short fix |
|---|---:|---:|---:|
| 30 ms, diff 1M 20 dirs | 1.00 | 0.97 | 0.92 |
| diff, right side limited | 2.04 | 1.97 | 1.98 |
| 200 ms, diff 1M flat | 3.03 | 2.93 | 2.49 |
| 30 ms, diff 5M flat | 3.89 | 3.51 | 3.52 |
| 200 ms, diff 5M flat | 11.64 | 7.88 | 6.86 |
| slow tail, diff 1M flat | 1.24 | 1.32 | 1.24 |

The last two columns were measured against their own base runs (8.43 s for
200 ms 5M before the too-short fix). Requests: within 3%, +4% (12.5k) for
the 5M diff at 200 ms. Peak memory, 5M diff: 800-910 MB at 200 ms,
790-820 MB at 30 ms (base 605-680 MB), within the documented 2,048 pages a
side and below 1.7.1 (920 MB). Listing scenarios: within noise (200 ms
5M flat: medians 3.71 s base, 3.62 s new over five alternations).

### Client CPU

A 5M diff at 0 ms with output (3.1 s, 8.9 CPU-s): page parsing about 25%
(already the fast path), kernel page zeroing 7% (memory growth), the
allocator about 6%, decoding ETags 2%, timestamps 3%; Parquet output not in
the top 30. No single cheap target. Bypassing the SDK for HEAD signing was
not attempted: it would re-implement credential refresh, retries and error
classification, against the brief's own safety requirement.

### Incremental diff from a local dataset (design)

Sorting each list row group by key before writing is cheap: a stable sort
of row groups that interleave sorted 1,000-key pages costs 13-24 ns a row
(5M rows: 0.06-0.12 CPU-s, 3-5% of a 0 ms listing). But a reader merging
the row groups needs one buffered column chunk per run, and runs grow with
the bucket: 1B keys at 100k rows a group is 10,000 runs, tens of GB of
compressed chunks, not "small fixed memory". A workable design needs larger
sorted runs (each part file sorted, at the writer's memory cost) or a
multi-level merge, plus a local-dataset side for `diff` (a CLI change) and
an order guarantee in `s3tl.list/1` (a contract addition). Not done.

## Tried and dropped

| Variant | Result | Why dropped |
|---|---|---|
| Probes cost a page's share of the window (3 units, not 1) | limited 20 dirs: requests -10%, -4% time; 200 ms 1M flat +9%, 200 ms diff 1M +6% | slower where discovery needs concurrency; a 1,000 req/s mock limit is not a real endpoint's |
| Every diff segment shares the whole budget | see above: bimodal, 1.1 GB in slow runs | 256 near is as fast without the slow mode |
| The rest of a diff side share 3/4 of the budget | bimodal (7.2-9.4 s) | same |
| 128 near segments | 8.9-9.9 s | slower than 256 |
| All eleven sizing points in one round | +3-11% requests in directory scenarios | two rounds: same gain, no extra requests |

Under a 1,000 req/s mock limit with 20 directories, 857 of 1,797 probes
were throttled (most in one burst at 0.25-0.5 s): that remains, and is
the next thing to look at if a real endpoint shows it.

## Not covered

- Real endpoints; buckets past 100M keys.
- The diff gap is smaller, not gone: a 5M diff at 200 ms is about 7 s, the
  listing about 3.6 s.
