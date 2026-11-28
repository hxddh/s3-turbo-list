# s3tl 1.6.x: audit fixes, local mock verification (2026-11-28)

Every check below ran on 127.0.0.1 against the in-process protocol mock of
`tests/s3_mock_integration.rs` (the mock doubles as the HTTP forward proxy
where a named endpoint is needed). No cloud endpoint was contacted. Each new
test was also run against the v1.6.0 sources (`0d79ce6`) to confirm it
reproduces the defect.

| Candidate | Verdict | Regression test | On v1.6.0 |
|---|---|---|---|
| Failed `--resume` reported `resume.checkpoint: null` | fixed | `local_mock_failed_resume_reports_the_checkpoint_it_leaves` | fails |
| Folder-only `--delimiter` progress discarded on exit 3/4 | fixed | `local_mock_delimiter_listing_of_only_folders_keeps_its_progress` | fails |
| Replay of a finished dataset ignored the delimiter; `--dry-run` replayed | fixed | `local_mock_resume_replays_only_a_finished_dataset_of_the_same_listing` | fails |
| ListObjectVersions markers that do not advance | fixed | `local_mock_versions_page_repeating_its_markers_fails_instead_of_looping`, unit `version_markers_must_advance_past_the_ones_sent` | never ends (killed at 10 min) |
| `--versions` probes blind to deleted keys | fixed | `local_mock_versions_of_a_deleted_namespace_are_partitioned` | fails (1 segment) |
| Right-side discovery used the left side's addressing | fixed | `local_mock_diff_right_side_discovery_uses_its_own_addressing` | fails |
| Right side inherits the left endpoint (no way to say "AWS") | rejected: put AWS on the left | — | — |
| Reactor `join_next` on an empty set | fixed | unit `an_idle_reactor_waits_for_the_merge_instead_of_spinning` | — |
| HeadObject (`--compare checksum`) not retried, errors folded | fixed | `local_mock_checksum_compare_retries_throttled_heads`, `local_mock_checksum_compare_fails_when_heads_are_refused_or_keep_failing` | fail |

Notes:

- A HEAD response has no body, so a throttled HeadObject reaches the client
  as a bare 503; `--compare checksum` counts and paces it as throttling.
- The ListObjectsV2 hot path is unchanged: the versions-aware probes branch
  on `--versions` only, and the reactor change only alters which `select!`
  arms are armed when no segment is running.
