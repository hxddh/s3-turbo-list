# s3tl 1.8: a diff side lists within a page budget (2026-11-30)

1.7 left one gap on the product's main line: a high-latency diff ran several
times slower than a listing of the same keys (5M keys at 200 ms: 35 s, the
listing 5 s). This note records what was measured, the design that replaced
the 1.7 limits, and what was tried along the way.

Everything ran on 127.0.0.1 against the Go ListObjectsV2 mock of the 1.7.0
note (1,000 keys a page, 4 vCPU shared with s3tl). No cloud endpoint was
contacted. Peak memory is the process's maximum RSS.

## Findings (1.7.1)

Instrumented on a 5M-key diff at 200 ms (both sides differ on every key):

| Measure | 1.7.1 |
|---|---|
| Pages buffered a side | grew to 2,384 (documented bound: 1,024) |
| Segments waiting for the merge | grew to 285 a side |
| Requests in flight a side | 64 at first, then 51, 37, 28, 18 |
| Time the merge waited | 13.6 s (right) and 19.8 s (left) of a 34 s run |

The 1.7 limits — at most 64 segments listing a side, segments started within
128 of the merge, 8 pages buffered a segment — counted segments, not pages.
Started segments far ahead filled their buffers and then held the reach; cut
ranges were children that the reach no longer admitted, so the segments the
merge needed next waited while in-flight requests decayed. The bound on
buffered pages did not hold either: it counted only segments not yet started.

A second defect made it worse: runtime splitting ran only while no split
child waited to start, and children past the reach waited for good. The
segment the merge read, never cut, then listed one page per round trip.

## Change

One page budget a side (`src/segment_order.rs`): at most 2,048 pages
requested and not yet merged, the segment the merge reads aside. A segment
takes a page before each request; the merge gives it back as it reads the
rows. Pages go where the merge reads next:

- the segment the merge reads never waits (it is what the merge waits on);
- the 64 segments after it share the whole budget;
- the rest share half of it, lowest key first;
- a side starts segments within 256 of the merge.

The per-side cap of 64 segments listing at once is gone (the request window
and `-c` bound requests); a segment's buffer is 64 pages. Children past the
reach no longer hold runtime splits back. No CLI option, result field, error
code or schema changed; `-v` logs how long the merge waited for each side.

Developing it (5M-key diff at 200 ms, single runs unless stated):

| Variant | Time | Peak memory | What happened |
|---|---:|---:|---|
| 1.7.1 | 34-36 s | 920 MB | see above |
| Budget 512, any segment | 56.8 s | 564 MB | discovery's ~480 segments took a page each; 1-5 in flight |
| Budget only within 256 segments of the merge | 12.7-34 s | 550-770 MB | stalls when the budget filled: children cut off the merge's own segment found no page |
| + the 64 segments after the merge share the whole budget | 13-22 s, any setting | 580-850 MB | no stall |
| + that share capped at the budget (bounded memory) | 11-13 s | 690-720 MB | prototype |
| No reach (segments anywhere take far pages) | 15-18 s | 840-880 MB | kept |
| Reach at start instead of per page; splits held back by unstartable children | 69.6 s (3 runs) | 735 MB | the second defect above |
| Shipped | 13-15 s | 800 MB | |

## Benchmark (1.7.1 vs 1.8.0)

Median of three runs, the two binaries alternating per scenario; seconds.
Requests are those the mock received. Listing scenarios use no diff code;
they were measured with the build before the split fix, which only diff
sides reach.

| Scenario | 1.7.1 s | 1.8.0 s | Speed-up | 1.7.1 requests | 1.8.0 requests |
|---|---:|---:|---:|---:|---:|
| limited 1000 req/s, 1M flat | 1.52 | 1.50 | 1.01x | 1426 | 1439 |
| limited, 1M 20 dirs | 2.34 | 2.16 | 1.08x | 2910 | 2696 |
| limited, 1M flat, -c 256 | 1.48 | 1.41 | 1.05x | 1674 | 1667 |
| saturated (32), 1M flat | 1.45 | 1.47 | 0.99x | 1302 | 1296 |
| saturated, 1M 20 dirs | 1.76 | 1.80 | 0.98x | 1634 | 1672 |
| jitter 30-200 ms, 1M flat | 2.01 | 1.91 | 1.05x | 1514 | 1529 |
| jitter, 1M 20 dirs | 1.93 | 1.83 | 1.05x | 1800 | 1809 |
| 30 ms, 100k flat | 0.36 | 0.35 | 1.03x | 261 | 261 |
| 30 ms, 1M flat | 0.95 | 0.93 | 1.02x | 1312 | 1335 |
| 30 ms, 1M 20 dirs | 0.97 | 1.00 | 0.97x | 1546 | 1739 |
| 30 ms, 1M 20 dirs, -c 16 | 2.67 | 2.75 | 0.97x | 1316 | 1305 |
| 30 ms, 5M flat | 3.34 | 3.43 | 0.97x | 5581 | 5583 |
| 30 ms, 5M 5000 dirs | 4.60 | 4.62 | 1.00x | 6267 | 6374 |
| 200 ms, 1M flat | 2.59 | 2.54 | 1.02x | 1488 | 1483 |
| 200 ms, 5M flat | 5.00 | 5.07 | 0.99x | 6119 | 6145 |
| 0 ms, 5M flat, -c 64 | 2.84 | 2.88 | 0.99x | 5343 | 5349 |
| slow tail 1%x6s, 1M flat | 1.28 | 1.26 | 1.02x | 1346 | 1330 |
| slow tail, 1M 20 dirs | 1.44 | 1.28 | 1.12x | 1715 | 1602 |
| slow tail, 1M flat, -c 32 | 1.80 | 1.75 | 1.03x | 1106 | 1107 |
| slow tail 0.1%x6s, 5M flat | 3.48 | 3.64 | 0.96x | 5602 | 5593 |
| 30 ms, diff 1M 20 dirs | 1.73 | 1.69 | 1.02x | 2914 | 3055 |
| diff, right side limited | 2.23 | 1.94 | 1.15x | 3440 | 3442 |
| 200 ms, diff 1M flat | 4.48 | 3.92 | 1.14x | 2385 | 3052 |
| 30 ms, diff 5M flat | 8.87 | 7.40 | 1.20x | 10944 | 11698 |
| **200 ms, diff 5M flat** | 36.38 | 13.52 | **2.69x** | 11041 | 11826 |
| slow tail, diff 1M flat | 1.81 | 1.81 | 1.00x | 2415 | 2533 |

Listing rows are within run-to-run noise (single runs spread 10-20%). Diffs
send 1-28% more requests (more runtime splits) and more hedges (40-150 a run
against 0-30): with more requests in flight on a CPU-bound client, measured
latency includes the client's own scheduling; hedges stay within their
budget.

Peak memory, 5M keys a side, every key differing (single runs):

| Diff | 1.7.1 | 1.8.0 |
|---|---|---|
| 200 ms | 36.8 s, 916 MB | 14.6 s, 801 MB |
| 30 ms | 8.8 s, 933 MB | 6.8 s, 553 MB |
| `--compare checksum`, 3M keys, 20 ms, `-c 16`, interrupted at 60 s | 749 MB | 710 MB |

In the checksum row the merge is bound by HeadObject requests (about 43
pages merged a side in 60 s): each side listed about 2,140 pages and stopped,
the budget plus the merge's own segment.

## Tests

- `segment_order`: far segments share half the budget, the 64 after the
  merge the whole of it, the merge's own segment never waits; a page given
  back goes to the lowest key waiting; a page that brought no rows is given
  back; the segment the merge moves to stops waiting; closing the order
  releases every waiter (paused clock).
- `test_merge_under_a_tight_page_budget_does_not_deadlock`: the real merge
  over 136 segments a side, highest first, with a 4-page budget, on a
  single-threaded runtime. With the "merge's own segment never waits" rule
  removed it hangs (fails at its 30 s timeout).
- `children_past_the_merges_reach_do_not_hold_splits_back`.

## Not covered

- Real endpoints.
- The budget is fixed in pages (about 2M keys a side). Pages of very long
  keys take more memory each; sizing it from measured throughput and latency
  was not needed in these scenarios (one value served 30 ms and 200 ms).
