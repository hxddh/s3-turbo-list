// Library crate for s3-turbo-list.
// Integration tests in tests/ import from here.
// The binary in src/main.rs also uses this crate via `use s3tl::...`.

#![allow(
    clippy::collapsible_if,
    clippy::derivable_impls,
    clippy::field_reassign_with_default,
    clippy::needless_range_loop,
    clippy::new_without_default,
    clippy::result_large_err,
    clippy::should_implement_trait,
    clippy::too_many_arguments,
    clippy::type_complexity
)]

// Public to integration tests (types needed to exercise pipelines):
pub mod auto_hints;
pub mod checkpoint;
pub mod checksum;
pub mod compat_probe;
pub mod config;
pub mod core; // ObjectKey, ObjectProps, MatchResult, KeySpaceHints, GlobalState, DataMapContext, MonContext, S3TaskContext
pub mod data_map; // streaming list output + diff merge-join
pub mod error; // FlatRuntimeError, error code constants
mod flat_cut; // flat key-range cut search (startup bisection + runtime splits)
mod hedge; // hedged listing requests (pages and probes)
pub mod mon;
mod parquet_thrift; // minimal zero-dependency Parquet Thrift Compact Protocol writer/reader
mod parquet_v2; // direct native Parquet v2 columnar encoder (zero Arrow/parquet runtime dep)
pub mod probe; // bounded, retried partitioning probes
pub mod redact; // redact_url
pub mod s3; // direct hyper/h2/rustls/SigV4/streaming-XML S3 transport
pub mod s3_output; // Parquet part output (local dir or S3 prefix)
pub mod segment_order; // a diff side's segment order under runtime splits
pub mod startup; // startup partitioning probes (drives auto_hints)
pub mod stats;
pub mod tasks_s3;
pub mod trace; // S3CompatEvent, S3TraceWriter, JsonlTraceWriter, trace_writer_for_target
pub mod utils; // AsyncParquetOutput
pub mod window; // the run's adaptive request window
