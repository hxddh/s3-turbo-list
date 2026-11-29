# s3tl 1.7.x: checksum refusals, HEAD accounting, one throttle rule (2026-11-29)

An external audit of 1.7.0 raised four candidate issues. Each was checked
against the source before any change; all were verified on 127.0.0.1 (the
protocol mock of `tests/s3_mock_integration.rs`, and paused-clock unit
tests). No cloud endpoint was contacted. Every new mock test below fails on
the v1.7.0 sources (`6cc7fba`) except the one marked as a guard.

| Candidate | Verdict | Regression tests |
|---|---|---|
| P1-New-1 (1) Missing `s3:GetObject` exits 0 while README says it fails | Confirmed; fixed differently from the audit's suggestion (below) | `local_mock_checksum_compare_fails_when_no_object_can_be_read`; guard: `local_mock_checksum_compare_keeps_going_past_objects_refused_on_their_own` (passes on 1.7.0 too: per-object refusals stay tolerated) |
| P1-New-1 (2) An unsettled refusal check is cached as "credentials fine" | Confirmed, fixed | `local_mock_checksum_refusal_check_that_says_nothing_fails_instead_of_clearing` |
| P1-New-1 (3) Concurrent refusals each send a check | Confirmed, fixed (single flight) | `local_mock_checksum_refusal_checks_in_flight_are_shared` (20 refusals: 1 check) |
| P2-New-1 HEADs in `stats.requests`, page latency and hedge budget | Confirmed, fixed (`Kind::Head`); scheduling-fairness part rejected | unit `head_requests_share_the_cap_but_not_the_page_statistics`; `local_mock_checksum_heads_are_counted_apart_from_listing_requests` |
| P2-New-2 (1) A hedge's unused answers dropped; earliest error kept | Confirmed, fixed | units `an_answer_the_page_does_not_use_is_handed_back`, `when_every_request_fails_the_most_decisive_error_is_the_answer`; `local_mock_a_hedged_page_counts_and_traces_the_request_it_did_not_use` |
| P2-New-2 (2) A later hedge checks a shorter quiet period | Confirmed, fixed | unit `a_later_hedge_keeps_the_same_quiet_period_as_the_first` |
| P2-New-3 Probes miss 429 / bare 503 / other throttle codes | Confirmed, fixed (one shared rule) | unit `throttles_are_read_alike_for_every_request_kind`; `local_mock_probes_read_a_bare_429_as_throttling` |

## Decisions

- **No `GetObject(Range: bytes=0-0)` probe.** It would read the real error
  code, but a role without `s3:GetObject` and one object denied by its ACL
  both answer `403 AccessDenied`: the code does not tell a bucket refusal
  from an object refusal. What does is the side's own evidence: one allowed
  HEAD proves reads are granted. A side refused for `BUCKET_REFUSALS` (32)
  objects and allowed for none fails the run with `auth.access_denied`.
  Fewer than 32 candidate pairs all refused still end in `unverified` plus a
  warning (documented): there is not enough evidence then.
- **Scheduling fairness between HEADs and listing pages: not changed.**
  Verification runs in the writer stage, on the merge's critical path; the
  segments it competes with are ahead of the merge and already bounded
  (`DIFF_SIDE_AHEAD_SEGMENTS`). Prioritizing either would add a second queue
  for no measured gain (1.7.0 benchmark: 20,000 checksum pairs at 100 ms in
  6.5 s with no listing stall).
- The added throttle codes also classify listing errors (`net.throttled`
  instead of an unknown error); listing classification is otherwise
  unchanged, and the hot path gains no request or CPU work (one slice lookup
  on error responses only).
