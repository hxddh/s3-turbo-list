# s3tl 1.11.0: boundary fixes, hex keys, latency-sized startup (2026-12-04)

Two parts: check four edges left after 1.10.0, then look for the next
large speed-ups in list and diff, keeping only what won in alternating
runs. Everything ran on 127.0.0.1 against the Go mock of the earlier notes
(1,000 keys a page, 4 vCPU shared by s3tl and the mocks,
`AWS_EC2_METADATA_DISABLED=true`); the mock gained a `-uuid` mode (seeded
UUIDv4 keys). No cloud endpoint was contacted. "Base" is the build just
before each change; peak memory is the process's maximum RSS.

## Part 1: edges

| Item | Finding | Outcome |
|---|---|---|
| P1. Diff: a failed write waits for the merge | Real. After the writer failed, `join!` still waited for the merge task, which went on reading both sides; with one side slow or stalled the run hung until that side answered. | The merge task is aborted once the write has failed; the failed merge's part is discarded without being closed first. |
| P2. Interrupt during a slow write | Real, with and without `--compare checksum`: the writer's wait for input and the write itself were not raced against the abort signal (only the verifying path checked it), and the checksum stage could start a batch after its writer had gone. | The input wait, the write and the stage's send all stop on abort; a batch started after the writer closed or the run stopped is dropped. The first version of this fix let the writer see the stage's input end before the abort poll and return success with nothing verified (the 1.9 test `test_checksum_verification_stops_when_the_run_aborts` caught it in 4 runs of 5); input that ends on a stopping run is now an abort (30/30 runs). |
| P3. Window wake-up symmetry | Real, small: a release that raised the latency cap by hundreds of slots woke one waiter, and a waiter taking a slot with more free woke none; the rest waited for the 50 ms recheck. | Fixed (`notify_waiters` when the cap grows, chained `notify_one` on acquire). No scenario measured faster: hardening. |
| P4. UUID / hex alphabet | Real. The alphanumeric run's alphabet was inferred from the letters the first and last keys used: `0…`/`c…` UUIDs gave `0-9a-c`, so positions past `c` were never proposed and the last cut stopped short. | Hex-shaped keys (hex digits and `-`, one letter case, in both first and last key) are read over the whole hex alphabet; a letters-only alphabet ending at `f` rounds up to hex. |

P4, startup cuts on UUID buckets (unit test over the probe model, seeds
1-12):

| Keys | Last cut, base | Last cut, new | Widest segment, new |
|---|---|---|---|
| 20M | 59.8-99.4% of the keys | 99.0-99.4% | 1.0% |
| 100M | 59.8-99.4% | 99.0-99.4% | 1.0% |

20M UUID keys at 200 ms, three seeds: base 11.9-16.7 s with 594-1,876
probes, new 9.4-9.6 s with 304-350. At 30 ms within noise.

Tests: `test_a_failed_write_does_not_wait_for_a_slow_side` and
`test_a_stopping_run_does_not_wait_for_a_stalled_write` (paused clock, with
and without verification; all four hang on 1.10.0 until their timeout),
`a_window_opened_by_page_latency_wakes_every_waiter`,
`a_released_page_wakes_as_many_probes_as_fit`,
`test_hex_keys_are_read_in_the_whole_hex_alphabet`,
`uuid_buckets_are_cut_across_the_whole_key_space`.

## Part 2: speed-ups

### Startup cuts sized by latency (kept)

Without `-c`, the window's cap rises with page latency (about 800 at
200 ms on four cores), but a flat namespace got 99 startup cuts, and
runtime splitting took seconds to fill the rest. Startup now takes the cap
the first pages' latency gives (`Window::latency_target`, none once the
endpoint has pushed back) as the flat target, up to 1,023 cuts. Diff sides
keep 99: their page budget bounds them, and a larger target measured no
gain.

Doing so exposed a bug from 1.10: the second cut round estimated the run's
reach assuming two candidates a cut, but a round is capped at 512, so with
more than 256 cuts the run was cut only up to about 4,096 pages and the
last 18% of a 5M run was one segment (5M at 200 ms regressed to 6.45 s).
The round now uses the real candidate count, is kept only if it covers
what the first did (up to its second-last cut), and the sizing semaphore
went from 256 to 512 so a 512-candidate round is one round trip. The first
round's cuts are handed to the listing before the second round starts.
Test: `many_cuts_of_a_large_run_cover_all_of_it` (5M and 20M with 511 cuts,
5M with 99: last cut past 99% of the run).

Alternating runs, base vs new (medians):

| Scenario | Base | New |
|---|---|---|
| 1M flat, 200 ms | 2.44 s | 1.77 s |
| 1M flat, 30 ms | 0.62 s | 0.53 s |
| 1M flat, jitter | 1.79 s | 1.40 s |
| 100k flat | 0.32 s | 0.29 s |
| 5M flat, 200 ms | 3.5-3.9 s | 3.5-3.9 s (requests 6.1k to 6.5k) |
| directories, diff, limited, 0 ms `-c 64`, slow tail | — | within noise |

### Diff at 200 ms (A): measured, not closed

A trace of the 5M diff at 200 ms: about 1 s at startup with one page in
flight a side, then a steady 255-270 pages a side, then a 1.5 s tail. The
steady state is the 256 near segments' share of the 2,048-page budget.
Every attempt to raise it is in *Tried and dropped*: more pages in flight
came with a bimodal collapse or 0.4-0.7 GB more memory, never a stable
gain. The gap to listing (about 7 s against 3.6 s) remains.

### Open tail (L1): measured, not a bottleneck

After the reach fix, the pages of a 5M listing's last second are spread
over the whole key space (an ordinary drain), not one open segment.

### Client CPU (L2): already in place

URL decoding already skips a key with one `memchr2` pass for `%`/`+`, and
the prefix is one `rfind('/')`; a per-page flag or `memrchr` would save
less than noise. Not changed.

### Output (L3)

0 ms, 5M keys: Parquet output 1.79 s against about 1.0 s without output;
NDJSON to `/dev/null` 1.07-1.36 s (base) and 1.19-1.52 s (new, same code
path; within noise) against 0.97-1.17 s without output. Four initial
writers instead of one: neutral. DELTA_BYTE_ARRAY on the key column:
time neutral, 51.4 to 44.6 MB (-13%), not adopted (see below).

### Probes under a request-rate limit (L4)

Unthrottled, 20 directories: 580 probes for 1,000 pages, about 460 at
startup (sizing 20 runs, about two candidates a cut) and about 70 in ten
rounds of runtime re-sizing. Under a 1,000 req/s mock limit, about half the
probes are throttled (747-1,033 of 1,528-1,955). Not retrying a throttled
probe cut time 7% in that scenario but made a diff with one limited side
14% slower: dropped. The burst remains; nothing real has shown it.

### Connection pools and range-partitioned parts (L5): measured only

An interrupted 20M listing at 200 ms (SIGINT after 4 s, 6,786,375 keys
listed) left a 64 KB `_checkpoint.json` with 802 remaining ranges; resuming
listed the other 13,213,625 keys in 5.9 s, exactly 20,000,000 in all. The
checkpoint stays small with many segments. Range-partitioned part files
would need an ordered write (segments finish out of key order), the
same buffering cost the 1.10 note found for sorted row groups: not done.
Multiple connection pools: the client's CPU, not its connections, bounds
the 0 ms runs; not tried.

## Tried and dropped

| Variant | Result | Why dropped |
|---|---|---|
| Diff: 512 segments ahead of the merge | 5M 6.49 vs 6.75 s (noise), 1M +4%, RSS +230 MB | no gain |
| Diff: 512 ahead, 512 sharing the whole budget | 7.29 s; in-flight collapsed to 38-85 in some runs | slower, bimodal |
| Diff: a segment may hold pages while it and those before it stay under the budget, 1,024 ahead | 6.43 vs 7.10 s, bimodal 5.75-7.24 s, RSS 860 MB to 1.55 GB | unstable, memory |
| The same at half the budget | 7.74 vs 6.87 s, RSS 1.23 GB | slower |
| Four pages a segment minimum lowered to two | no gain, up to 57% more requests, slower at 30 ms | no gain |
| No throttle retry for probes | limited 20 dirs -7% time, -22% requests; diff with a limited side +14% | slower where it matters |
| Four initial list writers | neutral | no gain |
| DELTA_BYTE_ARRAY for `key` | time neutral, file -13% | readers that do not support the encoding could not read the dataset; within `s3tl.list/1` the encoding is not promised, but compatibility outweighs 13% |

## Not covered

- Real endpoints; buckets past 100M keys.
- The diff gap at high latency (about 7 s against 3.6 s for 5M keys at
  200 ms).
- Latency-sized startup for directory runs and `bisect_tails` (only the
  flat namespace takes the latency target).
