//! High-performance S3-compatible bucket listing and diffing engine.
//!
//! In `4.0`, all internal engine modules remain crate-private so `rustc`
//! enforces strict dead-code hygiene across the entire codebase. External
//! callers and the `s3tl` binary consume the narrow high-level facade below.

#![allow(
    clippy::collapsible_if,
    clippy::derivable_impls,
    clippy::field_reassign_with_default,
    clippy::needless_range_loop,
    clippy::new_without_default,
    clippy::result_large_err,
    clippy::should_implement_trait,
    clippy::type_complexity
)]

mod app;
mod auto_hints;
mod checkpoint;
mod checksum;
mod compat_probe;
mod config;
mod core;
mod data_map;
mod error;
mod flat_cut;
mod hedge;
mod mon;
mod parquet_output;
mod parquet_thrift;
mod parquet_v2;
mod probe;
mod redact;
mod s3;
mod s3_output;
mod segment_order;
mod startup;
mod stats;
mod tasks_s3;
mod time_util;
mod trace;
mod utils;
mod window;

// ── High-level v4.0 public facade ──────────────────────────

/// Run the `s3tl` command-line interface and return the process exit code.
pub fn cli_main() -> i32 {
    app::main()
}

pub use checkpoint::{
    Checkpoint, CheckpointIdentity, CommittedChunk, DIR_LOCK_FILE, DirLock, ResumeRange,
};
pub use config::OutputConfig;
pub use error::ErrorKind;
pub use redact::{RedactedUri, is_valid_s3_bucket, redact_url};
pub use trace::{JsonlTraceWriter, S3CompatEvent, S3TraceWriter, trace_writer_for_target};

/// Internal benchmark hooks (disabled by default; used only by `examples/bench_local.rs`).
#[cfg(feature = "bench-internals")]
#[doc(hidden)]
pub mod __bench {
    pub use crate::config::OutputConfig;
    pub use crate::core::{
        CompareMode, DataMapContext, GlobalState, ObjectPage, S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE,
        storage_class_code,
    };
    pub use crate::data_map::{
        DiffOptions, DiffRanges, DiffStreamOutput, DiffTally, MergeRangeSpec, RangeOrder, RangeOut,
        data_map_task_diff_streaming_with_wal, data_map_task_list_blocking_writer_with,
        data_map_task_list_streaming_with_wal, merge_range,
    };
    pub use crate::s3::xml::ListV2StreamParser;
    pub use crate::s3_output::PartSink;
    pub use crate::tasks_s3::DIFF_OUTPUT_BUDGET;
}

#[cfg(test)]
#[path = "dst_tests.rs"]
mod dst_tests;
