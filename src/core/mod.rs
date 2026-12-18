use serde::{Deserialize, Serialize};

// ── Constants ──────────────────────────────────────────────

pub(crate) const DEFAULT_TASK_HEARTBEAT_INTERVAL_SECS: u64 = 5;

// ── ObjectProps: bit-flag state machine ────────────────────

pub(super) const OBJECT_PROPS_FLAG_S3_GP_BUCKET: u8 = 0b1;
pub(super) const OBJECT_PROPS_FLAG_DIR_LEFT: u8 = 0b1000_0000;
pub(super) const OBJECT_PROPS_FLAG_DIR_RIGHT: u8 = 0b0100_0000;
#[cfg(test)]
pub(super) const OBJECT_PROPS_FLAG_DIR_BOTH: u8 = 0b1100_0000;
pub(crate) const OBJECT_PROPS_FLAG_DIFF_MODE: u8 = 0b0010_0000;
/// A `--delimiter` run's CommonPrefix, emitted as a row: not an object.
pub(super) const OBJECT_PROPS_FLAG_COMMON_PREFIX: u8 = 0b0000_0010;
/// Valid single-part all-zero 32-hex MD5 ETag (`00000000000000000000000000000000`),
/// distinguishing it from the `([0; 16], 0)` absent-ETag representation.
pub(super) const OBJECT_PROPS_FLAG_ZERO_MD5: u8 = 0b0000_0100;

pub(super) const OBJECT_PROPS_STATUS_OPEN: u8 = 0xFF;
#[cfg(test)]
pub(super) const OBJECT_PROPS_STATUS_FILTER_OUT: u8 = 4;

pub const S3_TASK_CONTEXT_DIR_LEFT: u8 = OBJECT_PROPS_FLAG_DIR_LEFT;
pub const S3_TASK_CONTEXT_DIR_RIGHT: u8 = OBJECT_PROPS_FLAG_DIR_RIGHT;
pub const S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE: u8 = OBJECT_PROPS_FLAG_DIR_LEFT;
pub const S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE: u8 =
    OBJECT_PROPS_FLAG_DIR_LEFT | OBJECT_PROPS_FLAG_DIFF_MODE;
pub const S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE: u8 =
    OBJECT_PROPS_FLAG_DIR_RIGHT | OBJECT_PROPS_FLAG_DIFF_MODE;

// ── RunMode ────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
pub enum RunMode {
    List,
    BiDir,
}

// ── MatchResult ────────────────────────────────────────────

#[derive(Debug, Copy, Clone, PartialEq)]
pub enum MatchResult {
    Equal = 0,
    Plus = 1,
    Minus = 2,
    Astrisk = 3,
    Dup = 4,
    Ignore = 5,
}

// ── ObjectKey ──────────────────────────────────────────────

pub type ObjectName = String;
pub type ObjectPrefix = String;

#[derive(Debug, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectKey(String);

impl ObjectKey {
    /// Decode `prefix/name` → `(prefix, name)`. Top-level objects use `"/"` as prefix.
    pub fn decode(&self) -> (ObjectPrefix, ObjectName) {
        self.0
            .rsplit_once('/')
            .map_or(("/".to_owned(), self.0.to_owned()), |(p, n)| {
                (p.to_owned(), n.to_owned())
            })
    }

    /// Consuming variant of [`decode`](Self::decode): reuses this key's
    /// allocation for the prefix, so only the name is newly allocated.
    #[cfg(test)]
    pub fn into_decoded(self) -> (ObjectPrefix, ObjectName) {
        match self.0.rfind('/') {
            Some(pos) => {
                let mut prefix = self.0;
                let name = prefix.split_off(pos + 1);
                prefix.truncate(pos);
                (prefix, name)
            }
            None => ("/".to_owned(), self.0),
        }
    }

    /// The key's directory prefix as S3 writes a CommonPrefix: everything up
    /// to and including the last `/`, or `""` for a top-level key.  This is
    /// the KS file's prefix column.  (It used to drop the trailing `/` and
    /// use `"/"` for the root, which made the root indistinguishable from the
    /// directory of `//x`, and `/x` land under `""`.)
    pub fn prefix(&self) -> &str {
        key_prefix(self.0.as_str())
    }

    pub fn encode(prefix: &ObjectPrefix, name: &ObjectName) -> Self {
        if prefix == "/" {
            return Self(name.to_string());
        }
        Self(format!("{}/{}", prefix, name))
    }

    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl From<&str> for ObjectKey {
    fn from(item: &str) -> Self {
        Self(item.to_string())
    }
}

impl From<String> for ObjectKey {
    fn from(item: String) -> Self {
        Self(item)
    }
}

impl std::fmt::Display for ObjectKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Directory prefix of a key as S3 writes a CommonPrefix: everything up to and
/// including the last `/`, or `""` for a top-level key. Uses SIMD reverse scan.
#[inline]
pub fn key_prefix(key: &str) -> &str {
    memchr::memrchr(b'/', key.as_bytes()).map_or("", |pos| &key[..=pos])
}

mod diff_batch;
mod page;
mod props;
mod state;

pub(crate) use diff_batch::{
    DIFF_HINT_LEFT_ABSENT, DIFF_HINT_LEFT_NULL_ETAG, DIFF_HINT_LEFT_ZERO_LM,
    DIFF_HINT_RIGHT_ABSENT, DIFF_HINT_RIGHT_NULL_ETAG, DIFF_HINT_RIGHT_ZERO_LM,
};
pub use diff_batch::{
    DIFF_STATUS_CHANGED, DIFF_STATUS_LEFT_ONLY, DIFF_STATUS_RIGHT_ONLY, DiffColumnBatch,
};
pub use page::{ObjectPage, ObjectPageIter, SparseStringArena};
pub(crate) use page::{
    PAGE_HINT_EXTRA_SC, PAGE_HINT_NON_STANDARD_SC, PAGE_HINT_NULL_ETAG, PAGE_HINT_SORTED,
    PAGE_HINT_SUMMARY, PAGE_HINT_ZERO_LM, PAGE_HINT_ZERO_SC, ROW_FLAG_COMMON_PREFIX,
    ROW_FLAG_DELETE_MARKER, ROW_FLAG_LATEST,
};
pub(crate) use props::{
    KNOWN_STORAGE_CLASS_JSON, KNOWN_STORAGE_CLASSES, OTHER_STORAGE_CLASS, checksum_algorithm_bit,
    epoch_millis_u64, extra_storage_classes_snapshot, parse_etag, parse_etag_inner,
};
pub use props::{ObjectExtra, ObjectProps, storage_class_code, storage_class_name};
pub use state::{
    CompareMode, DataMapContext, DataSummary, DiffCounts, GlobalState, HttpStatusMetric,
    KeySpaceHints, KeySpacePair, MonContext, OutputPart, PrefixMetric, RunMetricsSnapshot,
    S3TaskContext, TaskContextParams, build_s3_client,
};

// ── Tests ──────────────────────────────────────────────────

#[cfg(test)]
mod tests;
