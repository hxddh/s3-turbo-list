# s3tl 1.9 (unreleased): checksum verification on every core, finished segments make way (2026-12-04)

This round looked for structural, multi-fold speed-ups in four areas (high
latency diff and very large flat listings; `--compare checksum`; parsing and
CPU; cold start and incremental diff), keeping only what won in alternating
runs. Everything ran on 127.0.0.1 against the Go mock of the earlier notes
(1,000 keys a page, a HEAD answered with a CRC32 checksum, 4 vCPU shared by
s3tl and the mock). No cloud endpoint was contacted
(`AWS_EC2_METADATA_DISABLED=true`). Peak memory is the process's maximum RSS.

## What the measurements showed first

- **The mock, not s3tl, sets the 0-30 ms floor.** Listing 5M keys at 0 ms
  took 8.7 CPU-s in the mock and 3.8 in s3tl. s3tl spends about 0.76 µs of
  CPU a key (parsing 58%, the statistics task 17%). CPU work on the client
  needs a mock that serves pre-rendered pages before it can be measured.
- **Checksum verification ran on one core.** 100k pairs at 20 ms took 26 s.
  `-c 1024` gave only 22 s, and the mock saw at most 261 HEADs at once (about
  90 on average). Each HEAD costs the client about 150 µs of CPU (perf: 45%
  in the SDK's orchestration, then allocation and task wake-ups), and the
  writer polled every verification future of a batch on its own task. Then
  the window: without `-c` its cap is sized from page latency (about 100 at
  20 ms), and HEADs inherited it. Then the batch barrier: a batch of 8,192
  rows waited for its slowest HEAD, unhedged (0.5% of HEADs 2 s late: 57 s).
- **A high-latency diff lost places to finished segments.** At 200 ms, 17-49
  of the 64 segments sharing the whole page budget, and many of the 256 a
  side may start, had finished: they only held pages for the merge, while 47
  to 184 split children waited to start.

## Changes

1. **Each pair is verified as a task of its own** (`data_map.rs`,
   `VerifyingBatch`), holding one of 1,024 slots. A verification stage starts
   them in key order, up to 8 batches ahead of the writer, which settles and
   writes batches in key order. Without a verifier the writer reads the merge
   directly, as before (no buffering ahead: a failed write stops the merge's
   input at once).
2. **Without `-c`, a side's first HeadObject opens its window to the
   automatic ceiling** (1,024). Pushback still shrinks it, and with `-c` it
   is unchanged.
3. **Slow HeadObject requests are hedged** through the same path as pages
   (`crate::hedge`), by the side's recent HEAD latencies and within a budget
   of 4 + 5% of its HEADs. `stats.hedged` counts them. The window now keeps
   the hedge percentiles as samples come in (a sort every 8 samples) instead
   of sorting 64 samples under its lock for every request.
4. **Finished segments take no place near the merge** (`segment_order.rs`):
   the 64 that share the whole budget and the 256 a side starts count only
   segments still listing, walking at most 16 segments a place. A segment
   that finishes wakes the lowest waiter, and a waiter whose task is dropped
   leaves the queue.

No CLI option, error code, exit code, schema or checkpoint changed.
`stats.hedged` now also counts hedged HEADs (documented).

## Results

Medians of three runs, 1.8.0 and the new build alternating; seconds.

`diff --compare checksum`, 100k pairs, every pair the same size with
different ETags (200k HEADs):

| Scenario | 1.8.0 | new | Speed-up | Peak memory 1.8.0 / new |
|---|---:|---:|---:|---|
| 20 ms | 25.76 | 9.58 | 2.7x | 179-199 / 240-283 MB |
| 100 ms | 29.35 | 12.93 | 2.3x | 199-223 / 289-316 MB |
| 20 ms, 0.5% of HEADs 2 s late | 56.52 | 10.19 | 5.5x | 179-199 / 248-332 MB |

Client CPU fell from 31-38 to 25-32 CPU-s a run (fewer tasks spinning on
the window). About 960 HEADs were hedged in the slow-tail runs, 0-5
otherwise. At 20 ms the run is now bound by the box's CPU (s3tl about
2.6 cores, the two mocks the rest).

Diff (no checksum):

| Scenario | 1.8.0 | new | Requests 1.8.0 / new |
|---|---:|---:|---|
| 200 ms, diff 5M flat | 16.66 | 12.81 | 11627 / 11702 |
| 30 ms, diff 5M flat | 7.56 | 7.14 | 11710 / 11745 |
| 200 ms, diff 1M flat | 4.00 | 4.11 | 3064 / 3058 |

Peak memory at 200 ms, diff 5M: 769 MB (1.8.0), 743 MB (new). The 1M diff
is within noise: a second alternation measured 4.08 s before the
finished-segment change and 3.69 s after it.

No regression in the listing scenarios that read the cached hedge
percentiles (jitter and slow tails, 1M-5M keys, one diff): all within ±6%
of 1.8.0, with the same requests.

## Tried and dropped

| Variant | Result | Why dropped |
|---|---|---|
| Spawned verification, batch barrier kept, page-sized cap | 29 s → 23 s | superseded: the cap (about 100) then bound it |
| Fixed `-c` sweep for HEADs (128-1024) | 1,024 best at 5, 20 and 100 ms | not a change by itself: led to change 2 |
| HEAD hedging, percentiles sorted per request | slow tail -8%, no tail +9% (9.8 → 10.7 s) | the sort under the window's lock cost more CPU than hedging saved; kept with cached percentiles |
| A larger near zone and reach (128/512, and more) on top of change 4 | 11.2 s at 928 MB; larger worse (to 18.9 s) | more memory, no better than change 4 alone |
| The open-ended tail cut locally toward the shared high-key estimate | within noise everywhere (5M at 200 ms: -8%, 1M: +3%) | no measured win |
| Split children of one page instead of two | 1M at 200 ms: +27% requests, 2.56 → 2.75 s; diff 1M at 200 ms: 3.47 → 4.22 s | slower |

## Not changed, and why

- **Skipping HEADs by the listing's `ChecksumAlgorithm`.** Only skipping
  pairs whose sides declare different algorithms is exact everywhere, and
  that pairing is rare. Skipping pairs where the field is absent is exact on
  AWS only: other S3 implementations omit it and still return a checksum on
  HEAD. That would need provider-specific behavior. Not done; changes 1-3
  removed most of the cost anyway.
- **Versions parsing (`--versions`) and output writers.** The mock serves no
  ListObjectVersions, and every benchmark ran without `-o`. Measuring them
  needs a mock that serves pre-rendered pages, including version pages.
- **Startup fan-out** (3 round trips and about 100 segments before full
  concurrency; about 0.6 s at 200 ms) and the serial tail of the last
  segment (about 0.4 s at 200 ms, 1M keys). The two tail variants above did
  not win; startup was not attempted this round.
- **Incremental diff from a local `s3tl.list/1` dataset** (design
  conclusion): it needs a new kind of diff side, a local dataset path, which
  grows the CLI and needs its own case. It must also settle how stale a
  snapshot may be (the result would have to say when it was listed). And a
  list dataset is not in key order: `docs/agent-usage.md` documents its rows
  as in no particular order (segments are written as they finish). A local
  side would first have to sort the dataset (external sort, memory-bound for
  large buckets), or the list format would need an order guarantee, a
  contract change of its own.

## Tests

- `a_late_verification_does_not_hold_back_the_next_ones` (paused clock): a
  pair answered after 60 s holds one of two slots while four more are
  verified.
- `without_c_head_requests_open_the_window_to_the_ceiling`,
  `a_window_pushed_back_before_its_first_head_stays_shrunk`,
  `heads_and_pages_hedge_by_their_own_latencies_and_budgets`.
- `local_mock_checksum_compare_hedges_a_stalled_head`: one HEAD stalls 6 s;
  the run ends in under 4 s with every pair verified. It fails with HEAD
  hedging turned off.
- `finished_segments_take_no_place_in_reach`,
  `a_waiter_dropped_while_waiting_leaves_the_queue`.
- `test_merge_stops_consuming_input_after_writer_failure` caught a first
  version that buffered 8 batches ahead without a verifier too.

## Not covered

- Real endpoints. Per-HEAD client CPU on a real endpoint adds TLS.
- A store that queues HEADs instead of throttling them sees up to 1,024 a
  side without `-c`. The window shrinks only on throttling or timeouts, as
  for pages.
