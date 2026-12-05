# s3tl 1.12.0: startup sizing and hex edges, parallel diff encoding (2026-12-05)

Two parts: check the startup edges 1.11.0 left (wide shares on many-core
hosts, sizing of 4-16M-key runs, the hex reading, directory listings), then
look for speed-ups in the 200 ms diff, the CPU and Parquet path, and diff
output, keeping only what won in alternating runs. Everything ran on
127.0.0.1 against the Go mock of the earlier notes (1,000 keys a page, 4
vCPU shared by s3tl and the mocks, `AWS_EC2_METADATA_DISABLED=true`); the
mock's `-salt` varies every ETag (a diff where every key changed). No cloud
endpoint was contacted. "Base" is the build just before each change.
Medians of alternating runs; peak memory is the process's maximum RSS.

The test host has four cores. A window opened to 1,024 slots, which takes
six cores at 200 ms, was reproduced here at 300 ms (4 cores x 1,000 pages a
core-second x 0.3 s).

## Part 1: startup edges

| Item | Finding | Outcome |
|---|---|---|
| Wide share falls back to bisection | Real (1.11). A scale round probes at most 512 candidates, so it returns at most about 512 cuts; a share of 1,023 was judged by `cuts * 2 >= share` and the round discarded. Probe model, 5M keys, budget 1,023, 200 ms a probe: 26 round trips, 2,104 probes, last cut at 80% of the run. | Judged by what a round can return: 3 round trips, 1,032 probes, last cut at 99.8%. 20M: 4 round trips, 1,034 probes. |
| 4-16M-key runs pay a second sizing round | Real. Sizing stopped at 4,096 pages; a run past it probed 16,384+ in a second round only to learn it ends before 16,384. | 16,384 joins the first round (one more concurrent probe per run). |
| Hex reading polluted by shared text | Real (1.11), both ways. `ca-` + 5M decimal keys: 63 cuts of 99 (read as hex, the candidates overshot the run). `event-{uuid}`, seed 3: one segment held 40.2% of the keys (letters past `f` in the prefix hid the hex). | The token where the keys first differ decides: hex when its `-`-free group holds a letter or the token is laid out as a UUID (8-4-4-4-12). |
| Directory listings ignore the latency window | Real: only the flat namespace takes the latency target. | Tried, dropped (below): no faster, more requests. |
| A directory's last segment cannot cut locally | Real but by design: a segment ending at the next directory (`dir_01/`) does not know where its run ends, so cuts placed from the scale alone would be guesses; probes measure the extent. 1.11 measured runtime re-sizing for 20 directories at about 70 probes over 10 rounds against 1,000 pages, overlapped with listing. | Not changed. |

While fixing the hex reading, its first version read Spark-style
`part-000000000-c000` names as hex (the `c000` after the number); an
existing test caught it before release, and the group/UUID rule replaced
it.

End to end, base vs new (alternating, 3-5 runs):

| Scenario | Base | New |
|---|---|---|
| 300 ms, 5M flat (window 1,024) | 4.86-4.90 s | 4.21-4.29 s, requests unchanged |
| 200 ms, 5M flat | 3.43 s | 3.35 s |
| 200 ms, diff 5M flat | 6.30 s | 5.93 s |
| 200 ms, 10M; 300 ms, 20M; 200 ms, 1M; 30 ms, 5M | — | within noise |
| 30 ms 20 dirs; limited 20 dirs; jitter; 30 ms diff 20 dirs | — | within noise (5 runs for limited and jitter) |

Tests: `a_window_wide_budget_is_cut_in_scale_rounds` (paused clock: round
trips, probes and coverage for 5M and 20M at budget 1,023, and one sizing
round for 5M at 99), `uuid_keys_after_a_prefix_are_cut_across_the_whole_key_space`,
`decimal_keys_after_a_hex_looking_prefix_stay_decimal`, and new cases in
`test_hex_keys_are_read_in_the_whole_hex_alphabet`. The first three fail on
1.11.0.

## Part 2: speed-ups

### Diff output: row groups encoded in parallel (kept)

A 0 ms, 5M-key diff where every ETag changed spent 1.5 s of 3.9 s writing
its one part through one encoder. Row groups are now encoded on blocking
threads (parquet's column writers), up to four at once and at most one per
core, and appended in order to the same part, so the file, its key order
and the commit contract are unchanged.

| Scenario | Base | New |
|---|---|---|
| 0 ms, diff 5M changed, `-o` | 3.70-3.86 s, 904-911 MB | 3.13-3.29 s, 1,081-1,103 MB |
| 30 ms, diff 5M changed, `-o` | 5.83 s, 899 MB | 4.84 s, 1,066 MB |
| 0 ms, diff 5M changed, no output | 2.64 s | 2.48 s (not touched; noise) |

Test: `test_diff_row_groups_encoded_in_parallel_stay_in_key_order` (50,000
rows in 50 row groups, read back row by row).

CI on macOS then failed the 1.8 test
`test_merge_stops_consuming_input_after_writer_failure` (locally 6 runs of
20, 9 of 10 on one core): the file writer's bytes stayed in its buffer, so
an output that cannot be written failed only after a row group had encoded,
while the merge read on (248 of 400 input batches). The header now goes out
with the first rows and every hand-off flushes the buffer: 40 of 40 runs
pass.

Rotating diff output over several parts was considered first: a part's
encoder only runs beside the next one if it holds the whole part's rows
(hundreds of MB at useful part sizes), or the parts become a row group
each (dozens of small files). Encoding row groups of one part needs only
the row groups in flight.

### ETag and version id statistics off (kept)

`EnabledStatistics::Chunk` compared every ETag (and version id) for
min/max, which prunes nothing on random hashes. 0 ms, 5M keys, `-o`, 12
alternating runs: 1.46 s to 1.39 s, 3.87 to 3.74 CPU-s. Key statistics
stay; reading is unaffected.

### List writers double (kept, neutral here)

Busy writers grew by one each 250 ms (7.75 s to reach 32). They now double,
still only while busy and up to the core count. On four cores this reaches
four writers one window earlier: 0 ms 5M `-o` 1.42 to 1.37 s, 30 ms 2.00 to
2.01 s, within noise. The gain is on 16-32 cores, which this host cannot
show.

### 200 ms diff (A): measured, not closed

The task brief traced the gap to buffered pages holding the 2,048-page
budget. Since in-flight pages become buffered pages, separating the two
counts cannot lower memory below their sum; what can help is the shape of
the segments near the merge. Three shapes, 200 ms, diff 5M, base vs
variant:

| Variant | Base | Variant |
|---|---|---|
| Segment channel 64 to 8 pages (earlier hand-off) | 5.83 s | 5.90 s |
| Diff startup segments 64 to 256 | 6.08 s | 6.20 s, +8% requests |
| Both | 5.87 s | 6.25 s, +9% requests |

With the three shapes 1.11 dropped, the budget itself is what binds;
raising it is outside this round's memory bound. Not changed.

### Client CPU (B1): profiled, not changed

0 ms, 5M keys, `-c 64`, `perf` (cpu-clock): page parsing (`parse_list_page`,
`leaf_text`, timestamps, ETags) is the largest share; mimalloc's allocate
and free paths together about 12.5% of samples, for every allocation, not
only keys. A page-level key arena would rework `ObjectKey` across the
engine for perhaps 5-8% of CPU at 0 ms. Not done.

### Checksum HEAD fast path (C3): profiled, not done

`diff --compare checksum`, 100k pairs at 5 ms: the SDK's request path
(orchestrator, SigV4 signing, serialization) about 10% of samples (call
graphs without frame pointers, so approximate). A hand-written HEAD with
its own signing would save part of that at a real correctness cost
(credential providers, signing edge cases). Not done.

## Tried and dropped

| Variant | Result | Why dropped |
|---|---|---|
| Up to 1,023 cuts a run (candidates two per cut, no 512 cap) | 300 ms 5M 4.65 s, +34% requests; 200 ms 5M 3.56 s, +23%; 200 ms 10M 4.38-4.56 s vs 4.86 (-6%); 300 ms 20M no change, +10% | requests; the bug fix alone was faster at 5M (4.21 s) |
| 511-cut cap with doubled first-round candidates | 300 ms 5M 4.58 s, +12% requests; 200 ms 5M +8% requests; 10M no gain | more requests than the minimal fix, no faster |
| Second round sized by the found extent (a cut per 10 pages) | 10M 5.04 vs 4.88 s | no gain |
| Latency-sized cuts for directory listings | 200 ms 5M 4 dirs 3.64 to 3.90 s, +27% requests; 20 dirs +8% requests; 1M 20 dirs no change | slower, more requests |
| Diff: 8-page segment channels; 256 startup segments; both | see above | no gain |

## Not covered

- Hosts with more than four cores (the 1,024 window was reproduced by
  latency; writer doubling and four diff encoders show their full effect
  only with more cores).
- Real endpoints; buckets past 100M keys.
- The 200 ms diff gap (5M keys: about 5.9 s against 3.4 s for a listing).
