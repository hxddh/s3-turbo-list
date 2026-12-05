# s3tl 1.13.0: range-aligned diff and diff resume (2026-12-05)

**Validated on the local mock only.** Everything ran on 127.0.0.1 against
the Go mock of the earlier notes (1,000 keys a page, `-salt` varies every
ETag, `-limit` caps a side's request rate) and the Rust protocol mock of
`tests/s3_mock_integration.rs`, with `AWS_EC2_METADATA_DISABLED=true`. No
cloud endpoint was contacted; behaviour against real providers is not
re-validated by this note. Medians of alternating runs (three each); peak
memory is the process's maximum RSS. The host has four vCPU shared by s3tl
and the mocks.

## What changed

Until 1.12 a diff listed each side in key order on its own (a page budget a
side, segments linked in key order) and merged the two streams. The merge
waited on whichever side was behind where it read, and each side's budget
filled with pages the merge reached last.

1.13 lists range by range. A range of the key space is listed on both
sides at once — the left side's segment and a twin on the right at the same
relative keys — and merged on its own (`data_map::merge_range`). Cuts apply
to both halves under both halves' locks (`SegmentControl::with_twin`): from
startup discovery on both sides (merged, the right side's boundaries
translated), and at runtime from the left side's probes. Only the differing
rows are put back in key order (`segment_order`, now generic over its batch
type) on their way to the one writer, within an output budget of 2,048
batches of 1,024 rows. The 1.7-1.12 per-side path (page budgets, a waiting
segment handing off the rest of its range) is removed.

`diff -o DIR` gained `--resume`: the emitter marks each batch it sends with
the last key it accounts for (its last row, or the start of the range it
moved to), the writer counts the batches it finished, and a run that stops
(interrupt, or exit 3/4) commits its part and checkpoints that key. A range
that stopped short (the run is stopping) ends what the writer accounts for:
the reactor seals every range when it stops, so ranges carry an explicit
completion record. The checkpoint gains `identity.target` and
`identity.compare` (absent for a list).

## Results, session 1 (before the last tuning)

| Scenario (diff) | 1.12 | 1.13 (r6) |
|---|---|---|
| 200 ms, 5M flat | 5.87 s, 835 MB | 3.87 s, 830 MB |
| 30 ms, 5M flat | 4.25 s, 784 MB | 2.91 s, 326 MB |
| right side limited to 1,000 req/s | 2.05 s, 399 MB | 1.81 s, 184 MB |
| slow tail (1% slow pages) | 1.08 s | 1.03 s |
| 30 ms, 1M under 20 dirs | 0.79 s, 2,881 req | 0.84 s, 3,177 req |
| 200 ms, 1M flat | 2.27 s | 2.50 s (1.8 s after probe change) |

Two parallel lists of the same sides (the floor): 3.83 s at 200 ms (diff
4.02 s in that run), 2.35 s at 30 ms (diff 2.94 s).

## Results, session 2 (final build, a different and slower host)

| Scenario (diff) | 1.12 | 1.13.0 |
|---|---|---|
| 200 ms, 5M flat | 6.54 s, 889 MB | 4.83 s, 968 MB |
| 30 ms, 5M flat | 4.96 s, 793 MB | 3.20 s, 320 MB |
| 30 ms, 5M flat, `-o` | 5.99 s, 799 MB | 3.31 s, 318 MB |
| 200 ms, 1M flat | 2.76 s | 2.29 s |
| 30 ms, 5M all changed, `-o` | 6.12 s, 1.1 GB | 5.48 s, 1.3 GB |
| 200 ms, 5M all changed, `-o` | 6.60 s, 1.1 GB | 7.00 s, 1.8 GB |
| right side limited | 2.00 s, 399 MB | 1.88-2.12 s, 191 MB |
| 30 ms, 1M under 20 dirs | 0.89-1.68 s | 0.95-1.54 s, -35% memory |
| slow tail | 1.2-1.6 s | 1.3-1.7 s, -33% memory |

The last three are within this host's noise (1.12's own runs spread 50%;
r6 and the final build ran 0.97/1.00 s and 1.96/1.88 s side by side).

**Known trade-off.** Where nearly every key differs the diff is bound by its
one writer; ranges waiting for the output budget hold about four pages a
side, so memory grows with the ranges running (not with the bucket). At
200 ms on this host it was also 6% slower than 1.12: the extra listing CPU
(17 vs 15 CPU-s) competes with the writer on four cores shared with the
mocks. Session 1 measured the same case at 5.0-5.2 s against 6.4 s.

## Tried and dropped

| Variant | Outcome |
|---|---|
| 64 startup segments, ranges within 256 of the writer | 200 ms speed capped by the reach. |
| Per-range row sinks flushed only at the end | Memory unbounded on all-changed diffs. |
| A few batches of channel per range | Budget stranded in blocked ranges: all-changed 5M at 30 ms took 49 s instead of 3.9 s. |
| 128-batch output budget | Capped active ranges: all-changed at 200 ms took 18 s. |
| Budget reserved when a range starts a batch; an admission gate; half-size startup; busiest-first probes (as list mode) | Each slower or no better. |
| Probe cuts: idle/16 per check | Too few; idle/4 kept (200 ms 1M 2.5 s to 1.8 s). |
| Flush buffered rows whenever the emitter waits (for resume progress) | 9% more CPU and ~170 MB on all-changed `-o`; now only when the writer has nothing queued (back to parity). |

## Resume checks (Rust protocol mock)

- Interrupt (SIGTERM) part-way through a 6,000-key diff of two differently
  prefixed sides, then `--resume`: the parts in index order equal a
  one-run diff's rows, key for key; a resume with another target is
  `usage.checkpoint_mismatch`; a retried resume of the finished diff
  replays it.
- The right side's permission revoked part-way (403): the run fails with
  `auth.access_denied` (exit 3), keeps its part and checkpoint; `--resume`
  after the permission returns completes the same dataset.
- A diff interrupted before comparing anything leaves no directory; a side
  failing from the start leaves no output (unchanged).
