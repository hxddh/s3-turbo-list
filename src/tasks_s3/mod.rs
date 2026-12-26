//! Listing tasks: the list-mode reactor and the range-aligned diff, both
//! built on one ListObjectsV2 continuation chain per key-range segment.
//!
//! - `reactor`: the concurrency controller of a list run or a diff
//!   (segments or ranges, runtime splits, resume ranges).
//! - `split`: adaptive long-tail splitting (segment control, split probes,
//!   the fan-out governor).
//! - `chain`: one segment run to completion, with retry.
//! - `transport_error`: S3 transport error classification and trace events.

pub(crate) mod chain;
mod context;
mod reactor;
mod split;
mod transport_error;

pub use context::{
    S3TaskContext, TaskContextParams, build_s3_client, build_s3_client_with_session_mode,
};
pub(crate) use reactor::filter_non_redundant_boundaries;
pub use reactor::{
    DIFF_OUTPUT_BUDGET, DIFF_OUTPUT_BUDGET_BYTES, DiffRight, DiffSideBounds, DiscoveryBatch,
    EarlyBoundaries, LateBoundaries, SideBoundState, diff_ranges_task, flat_list_main_task,
};
pub use split::KeyMap;
pub(crate) use split::prev_dir_resume_cursor;

/// What a segment task's `JoinError` means for the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinFailure {
    /// The run is already shutting down and aborted this task on purpose.
    ShutdownCancel,
    /// The task died on its own — its key range is missing from the output.
    LostSegment,
}

/// Classify a segment task's join failure.
///
/// Only a cancellation raised *while the run is already quitting* is benign:
/// that is `abort_all` reaping siblings after some other failure. Anything
/// else means a segment stopped early, and the keys it owned are simply absent
/// from the output — indistinguishable downstream from a range that was empty.
/// Treating that as non-fatal is what let a panicking segment produce a short
/// Parquet under `status: success` with `fatal_errors: 0`.
pub(crate) fn classify_join_failure(is_cancelled: bool, run_is_quitting: bool) -> JoinFailure {
    if is_cancelled && run_is_quitting {
        JoinFailure::ShutdownCancel
    } else {
        JoinFailure::LostSegment
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod join_failure_tests;
