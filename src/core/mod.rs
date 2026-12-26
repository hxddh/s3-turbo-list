// ── Constants ──────────────────────────────────────────────

pub(crate) const DEFAULT_TASK_HEARTBEAT_INTERVAL_SECS: u64 = 5;

const DIR_FLAG_LEFT: u8 = 0b1000_0000;
const DIR_FLAG_RIGHT: u8 = 0b0100_0000;
pub(crate) const OBJECT_PROPS_FLAG_DIFF_MODE: u8 = 0b0010_0000;

pub const S3_TASK_CONTEXT_DIR_LEFT: u8 = DIR_FLAG_LEFT;
pub const S3_TASK_CONTEXT_DIR_RIGHT: u8 = DIR_FLAG_RIGHT;
pub const S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE: u8 = DIR_FLAG_LEFT;
pub const S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE: u8 = DIR_FLAG_LEFT | OBJECT_PROPS_FLAG_DIFF_MODE;
pub const S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE: u8 = DIR_FLAG_RIGHT | OBJECT_PROPS_FLAG_DIFF_MODE;

// ── RunMode ────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
pub enum RunMode {
    List,
    BiDir,
}

/// Directory prefix of a key as S3 writes a CommonPrefix: everything up to and
/// including the last `/`, or `""` for a top-level key. Uses SIMD reverse scan.
#[inline]
pub fn key_prefix(key: &str) -> &str {
    memchr::memrchr(b'/', key.as_bytes()).map_or("", |pos| &key[..=pos])
}

mod diff_batch;
mod page;
pub(crate) mod prefix_stats;
mod props;
mod state;

pub(crate) use diff_batch::{
    DIFF_HINT_LEFT_ABSENT, DIFF_HINT_LEFT_NULL_ETAG, DIFF_HINT_LEFT_ZERO_LM,
    DIFF_HINT_RIGHT_ABSENT, DIFF_HINT_RIGHT_NULL_ETAG, DIFF_HINT_RIGHT_ZERO_LM,
};
pub use diff_batch::{
    DIFF_STATUS_CHANGED, DIFF_STATUS_LEFT_ONLY, DIFF_STATUS_RIGHT_ONLY, DiffColumnBatch,
};
pub use page::{ObjectPage, SparseStringArena};
pub(crate) use page::{
    PAGE_HINT_EXTRA_SC, PAGE_HINT_NON_STANDARD_SC, PAGE_HINT_NULL_ETAG, PAGE_HINT_SEG_FINAL,
    PAGE_HINT_SORTED, PAGE_HINT_SUMMARY, PAGE_HINT_ZERO_LM, PAGE_HINT_ZERO_SC,
    ROW_FLAG_COMMON_PREFIX, ROW_FLAG_DELETE_MARKER, ROW_FLAG_LATEST,
};
pub(crate) use prefix_stats::{PrefixRunFolder, PrefixStats};
pub use props::storage_class_code;
pub(crate) use props::{
    KNOWN_STORAGE_CLASS_JSON, KNOWN_STORAGE_CLASSES, LAST_MODIFIED_NULL, OTHER_STORAGE_CLASS,
    checksum_algorithm_bit, extra_storage_classes_snapshot, normalize_last_modified, parse_etag,
    parse_etag_inner,
};
pub use state::{
    CompareMode, DataMapContext, DataSummary, DiffCounts, GlobalState, KeyInterval, KeySpaceHints,
    KeySpacePair, LiveUpperBound, MonContext, OutputPart, PrefixMetric, ResumeProgress,
    ResumeRange, RunMetricsSnapshot, UpperBound,
};
pub(crate) use state::{HeadProgress, PrefixSketchEntry, RangeSideTracker, SideByteBudget};

// ── Tests ──────────────────────────────────────────────────

#[cfg(test)]
mod tests;
