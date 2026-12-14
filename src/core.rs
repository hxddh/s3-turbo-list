use crate::config::S3Config;
use crate::stats::HttpStatusCodeTracker;
use crate::trace::S3TraceWriter;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::mpsc;

// ── Constants ──────────────────────────────────────────────

pub(crate) const DEFAULT_TASK_HEARTBEAT_INTERVAL_SECS: u64 = 5;

// ── ObjectProps: bit-flag state machine ────────────────────

const OBJECT_PROPS_FLAG_S3_GP_BUCKET: u8 = 0b1;
const OBJECT_PROPS_FLAG_DIR_LEFT: u8 = 0b1000_0000;
const OBJECT_PROPS_FLAG_DIR_RIGHT: u8 = 0b0100_0000;
#[cfg(test)]
const OBJECT_PROPS_FLAG_DIR_BOTH: u8 = 0b1100_0000;
pub(crate) const OBJECT_PROPS_FLAG_DIFF_MODE: u8 = 0b0010_0000;
/// A `--delimiter` run's CommonPrefix, emitted as a row: not an object.
const OBJECT_PROPS_FLAG_COMMON_PREFIX: u8 = 0b0000_0010;
/// Valid single-part all-zero 32-hex MD5 ETag (`00000000000000000000000000000000`),
/// distinguishing it from the `([0; 16], 0)` absent-ETag representation.
const OBJECT_PROPS_FLAG_ZERO_MD5: u8 = 0b0000_0100;

const OBJECT_PROPS_STATUS_OPEN: u8 = 0xFF;
#[cfg(test)]
const OBJECT_PROPS_STATUS_FILTER_OUT: u8 = 4;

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

// ── SparseStringArena ──────────────────────────────────────

/// Sparse per-row UTF-8 string arena: stores strings only for rows that carry
/// one, ordered by ascending `row_idx`. Held inside `Option<SparseStringArena>`
/// so standard S3 listings pay 0 bytes and 0 heap allocations.
#[derive(Debug, Clone, Default)]
pub struct SparseStringArena {
    pub(crate) data: Vec<u8>,
    /// Sorted by `row_idx` ascending: `(row_idx, byte_start, byte_end)`.
    pub(crate) entries: Vec<(u32, u32, u32)>,
}

impl SparseStringArena {
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[inline]
    pub fn push(&mut self, row_idx: usize, val: &str) {
        let start = u32::try_from(self.data.len()).expect("sparse arena fits u32");
        self.data.extend_from_slice(val.as_bytes());
        let end = u32::try_from(self.data.len()).expect("sparse arena fits u32");
        self.entries.push((row_idx as u32, start, end));
    }

    #[inline]
    pub fn get(&self, row_idx: usize) -> Option<&str> {
        let pos = self
            .entries
            .binary_search_by_key(&(row_idx as u32), |&(r, _, _)| r)
            .ok()?;
        let (_, s, e) = self.entries[pos];
        // SAFETY: only valid UTF-8 `&str` slices are ever pushed into `data`.
        Some(unsafe { std::str::from_utf8_unchecked(&self.data[s as usize..e as usize]) })
    }

    #[inline]
    pub fn slice(&self, start: u32, end: u32) -> &str {
        // SAFETY: only valid UTF-8 `&str` slices are ever pushed into `data`.
        unsafe { std::str::from_utf8_unchecked(&self.data[start as usize..end as usize]) }
    }

    pub fn truncate(&mut self, new_len: usize) {
        let keep = self
            .entries
            .partition_point(|&(r, _, _)| (r as usize) < new_len);
        self.entries.truncate(keep);
        let bytes = self.entries.last().map_or(0, |&(_, _, e)| e as usize);
        self.data.truncate(bytes);
    }

    pub fn append(&mut self, other: &SparseStringArena, row_offset: usize) {
        if other.entries.is_empty() {
            return;
        }
        let byte_base = u32::try_from(self.data.len()).expect("sparse arena fits u32");
        self.data.extend_from_slice(&other.data);
        let _ = u32::try_from(self.data.len()).expect("sparse arena fits u32");
        self.entries.reserve(other.entries.len());
        let row_offset = row_offset as u32;
        for &(r, s, e) in &other.entries {
            self.entries
                .push((r + row_offset, byte_base + s, byte_base + e));
        }
    }

    pub fn split_off(&mut self, at: usize) -> Option<SparseStringArena> {
        let split = self.entries.partition_point(|&(r, _, _)| (r as usize) < at);
        if split == self.entries.len() {
            return None;
        }
        let tail_entries_raw = self.entries.split_off(split);
        let byte_split = self.entries.last().map_or(0, |&(_, _, e)| e as usize);
        let tail_data = self.data.split_off(byte_split);
        let byte_base = byte_split as u32;
        let at_u32 = at as u32;
        let tail_entries = tail_entries_raw
            .into_iter()
            .map(|(r, s, e)| (r - at_u32, s - byte_base, e - byte_base))
            .collect();
        Some(SparseStringArena {
            data: tail_data,
            entries: tail_entries,
        })
    }
}

/// Sparse sorted set of row indices for ultra-rare per-row flags (e.g. a valid
/// single-part all-zero MD5 ETag `00000000000000000000000000000000`) with zero
/// heap allocation on ordinary pages.
#[derive(Debug, Default, Clone)]
pub(crate) struct SparseRowSet {
    rows: Vec<u32>,
}

impl SparseRowSet {
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    #[inline]
    pub fn push(&mut self, row: usize) {
        self.rows
            .push(u32::try_from(row).expect("page row index fits u32"));
    }

    #[inline]
    pub fn contains(&self, row: usize) -> bool {
        u32::try_from(row)
            .ok()
            .is_some_and(|r| self.rows.binary_search(&r).is_ok())
    }

    pub fn truncate(&mut self, new_len: usize) {
        let cut = self.rows.partition_point(|&r| (r as usize) < new_len);
        self.rows.truncate(cut);
    }

    pub fn append(&mut self, other: &SparseRowSet, row_offset: usize) {
        let row_base = u32::try_from(row_offset).expect("row offset fits u32");
        self.rows.reserve(other.rows.len());
        for &r in &other.rows {
            self.rows.push(row_base + r);
        }
    }

    pub fn split_off(&mut self, at: usize) -> Option<SparseRowSet> {
        let split = self.rows.partition_point(|&r| (r as usize) < at);
        if split == self.rows.len() {
            return None;
        }
        let at_u32 = at as u32;
        let tail = self
            .rows
            .split_off(split)
            .into_iter()
            .map(|r| r - at_u32)
            .collect();
        Some(SparseRowSet { rows: tail })
    }
}

// ── Row flag bits for columnar ObjectPage ──────────────────

/// `ObjectPage::row_flags`: CommonPrefix ("folder") row from `--delimiter`.
pub(crate) const ROW_FLAG_COMMON_PREFIX: u8 = 0b0000_0001;
/// `ObjectPage::row_flags`: newest version of its key (`--versions`).
pub(crate) const ROW_FLAG_LATEST: u8 = 0b0000_0010;
/// `ObjectPage::row_flags`: delete marker (`--versions`).
pub(crate) const ROW_FLAG_DELETE_MARKER: u8 = 0b0000_0100;
/// `ObjectPage::row_flags` upper 5 bits: `<ChecksumAlgorithm>` bitmask.
pub(crate) const ROW_FLAG_CHECKSUM_MASK: u8 = 0b1111_1000;

// ── ObjectPage (full-SoA Arrow-native columnar page) ───────

/// Conservative page-level null/dictionary hint bits (monotonically OR'd on push).
/// A cleared bit guarantees the entire page needs no null bitmap or extra
/// dictionary table for that column, avoiding multi-MiB scans during Arrow assembly.
pub(crate) const PAGE_HINT_ZERO_LM: u8 = 0b0001;
pub(crate) const PAGE_HINT_NULL_ETAG: u8 = 0b0010;
pub(crate) const PAGE_HINT_ZERO_SC: u8 = 0b0100;
/// Set whenever any row has a storage class other than null (`0`) or `STANDARD` (`1`),
/// including built-in AWS classes `2..=11` (`GLACIER`, `STANDARD_IA`, `DEEP_ARCHIVE`, etc.).
pub(crate) const PAGE_HINT_NON_STANDARD_SC: u8 = 0b1000;
/// Page only carries `(key, size, row_flags)` (summary-only / probe mode);
/// `last_modified`, `etag_md5`, `etag_parts`, and `storage_class` are left unallocated.
pub(crate) const PAGE_HINT_SUMMARY: u8 = 0b0001_0000;
/// Keys within this page have already been verified strictly ascending (`key(i) > key(i-1)`).
pub(crate) const PAGE_HINT_SORTED: u8 = 0b0010_0000;
/// Set when any row has an extra/custom storage class (`> KNOWN_STORAGE_CLASSES.len()`).
pub(crate) const PAGE_HINT_EXTRA_SC: u8 = 0b0100_0000;

#[inline]
fn row_page_hints(last_modified: i64, has_md5: bool, storage_class: u8, row_flags: u8) -> u8 {
    let mut h = 0u8;
    if last_modified <= 0 {
        h |= PAGE_HINT_ZERO_LM;
    }
    if (row_flags & ROW_FLAG_COMMON_PREFIX != 0) || !has_md5 {
        h |= PAGE_HINT_NULL_ETAG;
    }
    if storage_class == 0 {
        h |= PAGE_HINT_ZERO_SC;
    } else if storage_class != 1 {
        h |= PAGE_HINT_NON_STANDARD_SC;
        if storage_class > KNOWN_STORAGE_CLASSES.len() as u8 {
            h |= PAGE_HINT_EXTRA_SC;
        }
    }
    h
}

/// Full-SoA columnar page of S3 objects in Arrow-native buffer layout:
/// keys (`key_data` + `i32` `key_offsets`), `sizes`, `last_modified`,
/// contiguous 16-byte `etag_md5`, `u16` `etag_parts`, `u8` `storage_class`,
/// `u8` `row_flags`, plus lazily-allocated sparse arenas for non-MD5 ETags
/// (`etag_other`) and `--versions` (`version_id`). Zero per-row heap
/// allocations even for versioned or SSE-KMS/R2/GCS listings.
#[derive(Debug, Clone)]
pub struct ObjectPage {
    pub(crate) key_data: Vec<u8>,
    /// Length is always `len() + 1`, starting with `0` (Arrow `OffsetBuffer<i32>` layout).
    pub(crate) key_offsets: Vec<i32>,
    pub(crate) sizes: Vec<u64>,
    /// Milliseconds since Unix epoch (`0` = absent / null).
    pub(crate) last_modified: Vec<i64>,
    /// Contiguous `16 * len()` bytes (`[0; 16]` = absent or non-MD5, unless row is in `zero_md5_rows`).
    pub(crate) etag_md5: Vec<u8>,
    /// Multipart part count (`0` = single-part or absent; `1..=u16::MAX` = multipart).
    pub(crate) etag_parts: Vec<u16>,
    /// Interned `storage_class_code` (`0` = null).
    pub(crate) storage_class: Vec<u8>,
    /// `ROW_FLAG_*` per row.
    pub(crate) row_flags: Vec<u8>,
    /// Non-MD5 vendor ETags (allocated only when present).
    pub(crate) etag_other: Option<SparseStringArena>,
    /// Version IDs for `--versions` (allocated only when present).
    pub(crate) version_id: Option<SparseStringArena>,
    /// Row indices whose single-part MD5 ETag is genuinely all-zero (`0000...0000`).
    pub(crate) zero_md5_rows: Option<SparseRowSet>,
    /// True when rows came from `ListObjectVersions` (`--versions`).
    pub(crate) versioned: bool,
    /// Conservative superset of `PAGE_HINT_*` bits for rows in this page.
    pub(crate) page_hints: u8,
    /// Listing segment ID that produced this page (for key-coherent Parquet writer affinity).
    pub segment_id: u32,
}

impl Default for ObjectPage {
    fn default() -> Self {
        Self::new()
    }
}

impl ObjectPage {
    pub fn new() -> Self {
        Self {
            key_data: Vec::new(),
            key_offsets: vec![0],
            sizes: Vec::new(),
            last_modified: Vec::new(),
            etag_md5: Vec::new(),
            etag_parts: Vec::new(),
            storage_class: Vec::new(),
            row_flags: Vec::new(),
            etag_other: None,
            version_id: None,
            zero_md5_rows: None,
            versioned: false,
            page_hints: 0,
            segment_id: 0,
        }
    }

    pub fn with_capacity(rows: usize, key_bytes: usize) -> Self {
        let mut key_offsets = Vec::with_capacity(rows.saturating_add(1));
        key_offsets.push(0);
        Self {
            key_data: Vec::with_capacity(key_bytes),
            key_offsets,
            sizes: Vec::with_capacity(rows),
            last_modified: Vec::with_capacity(rows),
            etag_md5: Vec::with_capacity(rows.saturating_mul(16)),
            etag_parts: Vec::with_capacity(rows),
            storage_class: Vec::with_capacity(rows),
            row_flags: Vec::with_capacity(rows),
            etag_other: None,
            version_id: None,
            zero_md5_rows: None,
            versioned: false,
            page_hints: 0,
            segment_id: 0,
        }
    }

    /// Lightweight `ObjectPage` for `summary_only` / probe listings: allocates only
    /// `(key_data, key_offsets, sizes, row_flags)`, leaving the 27 bytes/row metadata
    /// columns (`last_modified`, `etag_md5`, `etag_parts`, `storage_class`) unallocated.
    pub fn with_summary_capacity(rows: usize, key_bytes: usize) -> Self {
        let mut key_offsets = Vec::with_capacity(rows.saturating_add(1));
        key_offsets.push(0);
        Self {
            key_data: Vec::with_capacity(key_bytes),
            key_offsets,
            sizes: Vec::with_capacity(rows),
            last_modified: Vec::new(),
            etag_md5: Vec::new(),
            etag_parts: Vec::new(),
            storage_class: Vec::new(),
            row_flags: Vec::with_capacity(rows),
            etag_other: None,
            version_id: None,
            zero_md5_rows: None,
            versioned: false,
            page_hints: PAGE_HINT_SUMMARY,
            segment_id: 0,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.sizes.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.sizes.is_empty()
    }

    #[inline]
    pub fn key(&self, idx: usize) -> &str {
        let start = self.key_offsets[idx] as usize;
        let end = self.key_offsets[idx + 1] as usize;
        // SAFETY: only valid UTF-8 slices are ever pushed into `key_data`.
        unsafe { std::str::from_utf8_unchecked(&self.key_data[start..end]) }
    }

    #[inline]
    pub fn size(&self, idx: usize) -> u64 {
        self.sizes[idx]
    }

    #[inline]
    pub fn last_modified_millis(&self, idx: usize) -> i64 {
        self.last_modified[idx]
    }

    #[inline]
    pub fn etag_md5_at(&self, idx: usize) -> &[u8; 16] {
        let start = idx * 16;
        self.etag_md5[start..start + 16]
            .try_into()
            .expect("etag_md5 has 16 bytes per row")
    }

    #[inline]
    pub fn etag_parts_at(&self, idx: usize) -> u16 {
        self.etag_parts[idx]
    }

    #[inline]
    pub fn storage_class_at(&self, idx: usize) -> u8 {
        self.storage_class[idx]
    }

    #[inline]
    pub fn storage_class_name_at(&self, idx: usize) -> Option<std::borrow::Cow<'static, str>> {
        storage_class_name(self.storage_class[idx])
    }

    #[inline]
    pub fn row_flags_at(&self, idx: usize) -> u8 {
        self.row_flags[idx]
    }

    #[inline]
    pub fn is_common_prefix_at(&self, idx: usize) -> bool {
        self.row_flags[idx] & ROW_FLAG_COMMON_PREFIX != 0
    }

    #[inline]
    pub fn is_latest_at(&self, idx: usize) -> bool {
        self.row_flags[idx] & ROW_FLAG_LATEST != 0
    }

    #[inline]
    pub fn is_delete_marker_at(&self, idx: usize) -> bool {
        self.row_flags[idx] & ROW_FLAG_DELETE_MARKER != 0
    }

    #[inline]
    pub fn checksum_alg_mask_at(&self, idx: usize) -> u8 {
        self.row_flags[idx] & ROW_FLAG_CHECKSUM_MASK
    }

    #[inline]
    pub fn etag_other_at(&self, idx: usize) -> Option<&str> {
        self.etag_other.as_ref()?.get(idx)
    }

    #[inline]
    pub fn version_id_at(&self, idx: usize) -> Option<&str> {
        self.version_id.as_ref()?.get(idx)
    }

    #[inline]
    pub(crate) fn is_zero_md5_at(&self, idx: usize) -> bool {
        self.zero_md5_rows
            .as_ref()
            .is_some_and(|rows| rows.contains(idx))
    }

    #[inline]
    pub(crate) fn has_etag_md5_at(&self, idx: usize) -> bool {
        !self.is_common_prefix_at(idx)
            && (self.etag_parts[idx] != 0
                || u128::from_ne_bytes(*self.etag_md5_at(idx)) != 0
                || self.is_zero_md5_at(idx))
    }

    #[inline]
    pub fn is_etag_not_avail_at(&self, idx: usize) -> bool {
        !self.has_etag_md5_at(idx) && self.etag_other_at(idx).is_none()
    }

    /// Format the ETag of row `idx` as text (used for NDJSON and tests).
    #[inline]
    pub fn etag_text_at<'a>(&'a self, idx: usize, buf: &'a mut [u8; 43]) -> Option<&'a str> {
        if self.is_common_prefix_at(idx) {
            return None;
        }
        if let Some(other) = self.etag_other_at(idx) {
            return Some(other);
        }
        if !self.has_etag_md5_at(idx) {
            return None;
        }
        let md5 = self.etag_md5_at(idx);
        let parts = self.etag_parts[idx];
        Some(format_md5_etag(md5, parts as u32, buf))
    }

    /// Reconstruct an `ObjectProps` snapshot for row `idx` (tests / cold paths).
    pub fn props_at(&self, idx: usize) -> ObjectProps {
        let rf = self.row_flags[idx];
        let mut flags = if self.versioned {
            0
        } else {
            OBJECT_PROPS_FLAG_S3_GP_BUCKET
        };
        if rf & ROW_FLAG_COMMON_PREFIX != 0 {
            flags |= OBJECT_PROPS_FLAG_COMMON_PREFIX;
        }
        if self.is_zero_md5_at(idx) {
            flags |= OBJECT_PROPS_FLAG_ZERO_MD5;
        }
        let mut vflags = rf & ROW_FLAG_CHECKSUM_MASK;
        if self.versioned {
            vflags |= VFLAG_VERSIONED;
        }
        if rf & ROW_FLAG_LATEST != 0 {
            vflags |= VFLAG_LATEST;
        }
        if rf & ROW_FLAG_DELETE_MARKER != 0 {
            vflags |= VFLAG_DELETE_MARKER;
        }
        let etag_other = self.etag_other_at(idx).map(str::to_string);
        let version_id = self.version_id_at(idx).map(str::to_string);
        if version_id.is_some() || rf & (ROW_FLAG_LATEST | ROW_FLAG_DELETE_MARKER) != 0 {
            vflags |= VFLAG_VERSIONED;
        }
        let extra = if etag_other.is_some() || version_id.is_some() {
            Some(Box::new(ObjectExtra {
                etag_other,
                version_id,
            }))
        } else {
            None
        };
        let etag_md5 = if self.etag_md5.len() >= (idx + 1) * 16 {
            *self.etag_md5_at(idx)
        } else {
            [0u8; 16]
        };
        ObjectProps {
            flags,
            status: OBJECT_PROPS_STATUS_OPEN,
            storage_class: self.storage_class.get(idx).copied().unwrap_or(0),
            vflags,
            etag_parts: self.etag_parts.get(idx).copied().unwrap_or(0) as u32,
            last_modified: self.last_modified.get(idx).copied().unwrap_or(0).max(0) as u64,
            size: self.sizes[idx],
            etag_md5,
            extra,
        }
    }

    #[inline]
    pub fn key_data(&self) -> &[u8] {
        &self.key_data
    }

    #[inline]
    pub fn key_offsets(&self) -> &[i32] {
        &self.key_offsets
    }

    #[inline]
    pub fn sizes(&self) -> &[u64] {
        &self.sizes
    }

    #[inline]
    pub fn last_modified_slice(&self) -> &[i64] {
        &self.last_modified
    }

    #[inline]
    pub fn etag_md5_bytes(&self) -> &[u8] {
        &self.etag_md5
    }

    #[inline]
    pub fn etag_parts_slice(&self) -> &[u16] {
        &self.etag_parts
    }

    #[inline]
    pub fn storage_class_slice(&self) -> &[u8] {
        &self.storage_class
    }

    #[inline]
    pub fn row_flags_slice(&self) -> &[u8] {
        &self.row_flags
    }

    #[inline]
    pub fn first_key(&self) -> Option<&str> {
        (!self.is_empty()).then(|| self.key(0))
    }

    #[inline]
    pub fn last_key(&self) -> Option<&str> {
        let n = self.len();
        (n > 0).then(|| self.key(n - 1))
    }

    /// Zero-allocation push directly into columnar buffers.
    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub fn push_columns(
        &mut self,
        key: &str,
        size: u64,
        last_modified: i64,
        etag_md5: [u8; 16],
        etag_parts: u16,
        storage_class: u8,
        row_flags: u8,
        etag_other: Option<&str>,
        version_id: Option<&str>,
    ) {
        let has_md5 = (row_flags & ROW_FLAG_COMMON_PREFIX == 0)
            && (etag_parts != 0 || u128::from_ne_bytes(etag_md5) != 0);
        self.push_columns_with_md5(
            key,
            size,
            last_modified,
            etag_md5,
            etag_parts,
            has_md5,
            storage_class,
            row_flags,
            etag_other,
            version_id,
        );
    }

    /// Zero-allocation push directly into columnar buffers with explicit `has_md5`
    /// flag so valid all-zero single-part MD5 ETags (`0000...0000`) never collide
    /// with absent ETags.
    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub(crate) fn push_columns_with_md5(
        &mut self,
        key: &str,
        size: u64,
        last_modified: i64,
        etag_md5: [u8; 16],
        etag_parts: u16,
        has_md5: bool,
        storage_class: u8,
        row_flags: u8,
        etag_other: Option<&str>,
        version_id: Option<&str>,
    ) {
        assert!(
            !self.is_summary(),
            "cannot push full row into summary ObjectPage"
        );
        let (etag_md5, etag_parts) = if has_md5 {
            (etag_md5, etag_parts)
        } else {
            ([0u8; 16], 0)
        };
        let idx = self.sizes.len();
        let lm = last_modified.max(0);
        self.key_data.extend_from_slice(key.as_bytes());
        self.key_offsets
            .push(i32::try_from(self.key_data.len()).expect("page key arena fits i32"));
        self.sizes.push(size);
        self.last_modified.push(lm);
        self.etag_md5.extend_from_slice(&etag_md5);
        self.etag_parts.push(etag_parts);
        self.storage_class.push(storage_class);
        self.row_flags.push(row_flags);
        if has_md5 && etag_parts == 0 && u128::from_ne_bytes(etag_md5) == 0 {
            self.zero_md5_rows
                .get_or_insert_with(SparseRowSet::default)
                .push(idx);
        }
        self.page_hints = (self.page_hints | row_page_hints(lm, has_md5, storage_class, row_flags))
            & !PAGE_HINT_SORTED;
        if let Some(other) = etag_other {
            self.etag_other
                .get_or_insert_with(SparseStringArena::default)
                .push(idx, other);
        }
        if let Some(vid) = version_id {
            self.version_id
                .get_or_insert_with(SparseStringArena::default)
                .push(idx, vid);
        }
    }

    /// Push a CommonPrefix ("folder") row.
    #[inline]
    pub fn push_common_prefix(&mut self, prefix: &str) {
        if self.page_hints & PAGE_HINT_SUMMARY != 0 {
            self.key_data.extend_from_slice(prefix.as_bytes());
            self.key_offsets
                .push(i32::try_from(self.key_data.len()).expect("page key arena fits i32"));
            self.sizes.push(0);
            self.row_flags.push(ROW_FLAG_COMMON_PREFIX);
            self.page_hints = (self.page_hints | PAGE_HINT_NULL_ETAG) & !PAGE_HINT_SORTED;
            return;
        }
        self.push_columns_with_md5(
            prefix,
            0,
            0,
            [0; 16],
            0,
            false,
            0,
            ROW_FLAG_COMMON_PREFIX,
            None,
            None,
        );
    }

    #[inline]
    pub fn push(&mut self, key: &str, props: ObjectProps) {
        let mut rf = props.checksum_alg_mask();
        if props.is_common_prefix() {
            rf |= ROW_FLAG_COMMON_PREFIX;
        }
        if props.is_latest() {
            rf |= ROW_FLAG_LATEST;
        }
        if props.is_delete_marker() {
            rf |= ROW_FLAG_DELETE_MARKER;
        }
        let mut md5 = props.etag_md5;
        let mut parts_u16 = 0u16;
        let mut overflow_etag: Option<String> = None;
        let mut has_md5 = !props.is_common_prefix()
            && (props.etag_parts != 0
                || u128::from_ne_bytes(md5) != 0
                || (props.flags & OBJECT_PROPS_FLAG_ZERO_MD5 != 0));
        if let Ok(p) = u16::try_from(props.etag_parts) {
            parts_u16 = p;
        } else {
            let mut buf = [0u8; 43];
            overflow_etag = Some(format_md5_etag(&md5, props.etag_parts, &mut buf).to_string());
            md5 = [0; 16];
            has_md5 = false;
        }
        let etag_other = overflow_etag.as_deref().or_else(|| props.etag_other());
        let version_id = props.version_id();
        if props.is_versioned() {
            self.versioned = true;
        }
        self.push_columns_with_md5(
            key,
            props.size,
            props.last_modified as i64,
            md5,
            parts_u16,
            has_md5,
            props.storage_class,
            rf,
            etag_other,
            version_id,
        );
    }

    /// Expose the raw UTF-8 key arena for zero-allocation direct writing during
    /// XML parsing; caller MUST follow with [`commit_columns`](Self::commit_columns),
    /// [`commit_summary_row`](Self::commit_summary_row), or truncate `key_data`.
    #[inline]
    pub(crate) fn key_buf_mut(&mut self) -> &mut Vec<u8> {
        &mut self.key_data
    }

    #[inline]
    pub(crate) fn commit_summary_row(&mut self, size: u64) {
        assert!(
            self.is_summary(),
            "cannot commit summary row into full ObjectPage"
        );
        self.key_offsets
            .push(i32::try_from(self.key_data.len()).expect("page key arena fits i32"));
        self.sizes.push(size);
        self.row_flags.push(0);
        self.page_hints &= !PAGE_HINT_SORTED;
    }

    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub(crate) fn commit_columns(
        &mut self,
        size: u64,
        last_modified: i64,
        etag_md5: [u8; 16],
        etag_parts: u16,
        has_md5: bool,
        storage_class: u8,
        row_flags: u8,
        etag_other: Option<&str>,
        version_id: Option<&str>,
    ) {
        assert!(
            !self.is_summary(),
            "cannot commit full columns into summary ObjectPage"
        );
        let (etag_md5, etag_parts) = if has_md5 {
            (etag_md5, etag_parts)
        } else {
            ([0u8; 16], 0)
        };
        let idx = self.sizes.len();
        let lm = last_modified.max(0);
        self.key_offsets
            .push(i32::try_from(self.key_data.len()).expect("page key arena fits i32"));
        self.sizes.push(size);
        self.last_modified.push(lm);
        self.etag_md5.extend_from_slice(&etag_md5);
        self.etag_parts.push(etag_parts);
        self.storage_class.push(storage_class);
        self.row_flags.push(row_flags);
        if has_md5 && etag_parts == 0 && u128::from_ne_bytes(etag_md5) == 0 {
            self.zero_md5_rows
                .get_or_insert_with(SparseRowSet::default)
                .push(idx);
        }
        self.page_hints = (self.page_hints | row_page_hints(lm, has_md5, storage_class, row_flags))
            & !PAGE_HINT_SORTED;
        if let Some(other) = etag_other {
            self.etag_other
                .get_or_insert_with(SparseStringArena::default)
                .push(idx, other);
        }
        if let Some(vid) = version_id {
            self.version_id
                .get_or_insert_with(SparseStringArena::default)
                .push(idx, vid);
        }
    }

    /// Whether this page uses the lightweight summary layout (keys, sizes, and
    /// row_flags only; metadata columns remain empty).
    #[inline]
    pub fn is_summary(&self) -> bool {
        (self.page_hints & PAGE_HINT_SUMMARY) != 0
    }

    /// Verify internal SoA column-length and hint invariants in debug/test builds.
    #[cfg(debug_assertions)]
    pub fn debug_assert_invariants(&self) {
        let n = self.sizes.len();
        debug_assert_eq!(self.key_offsets.len(), n + 1);
        debug_assert_eq!(self.row_flags.len(), n);
        debug_assert_eq!(
            *self.key_offsets.last().unwrap() as usize,
            self.key_data.len()
        );
        if self.is_summary() {
            debug_assert!(self.last_modified.is_empty());
            debug_assert!(self.etag_md5.is_empty());
            debug_assert!(self.etag_parts.is_empty());
            debug_assert!(self.storage_class.is_empty());
            debug_assert!(self.etag_other.is_none());
            debug_assert!(self.version_id.is_none());
            debug_assert!(self.zero_md5_rows.is_none());
        } else {
            debug_assert_eq!(self.last_modified.len(), n);
            debug_assert_eq!(self.etag_md5.len(), n * 16);
            debug_assert_eq!(self.etag_parts.len(), n);
            debug_assert_eq!(self.storage_class.len(), n);
        }
    }

    /// Copy row `idx` from `src` without materializing `ObjectProps`.
    /// Preserves both summary and full `ObjectPage` layout invariants across
    /// all four `(self.is_summary(), src.is_summary())` combinations.
    #[inline]
    pub fn copy_row_from(&mut self, src: &ObjectPage, idx: usize) {
        self.versioned |= src.versioned;
        if self.is_summary() {
            let rf = src.row_flags[idx];
            self.key_data.extend_from_slice(src.key(idx).as_bytes());
            self.key_offsets
                .push(i32::try_from(self.key_data.len()).expect("page key arena fits i32"));
            self.sizes.push(src.sizes[idx]);
            self.row_flags.push(rf);
            if rf & ROW_FLAG_COMMON_PREFIX != 0 {
                self.page_hints |= PAGE_HINT_NULL_ETAG;
            }
            self.page_hints &= !PAGE_HINT_SORTED;
            return;
        }
        if src.is_summary() {
            self.push_columns_with_md5(
                src.key(idx),
                src.sizes[idx],
                0,
                [0; 16],
                0,
                false,
                0,
                src.row_flags[idx],
                None,
                None,
            );
            return;
        }
        self.push_columns_with_md5(
            src.key(idx),
            src.sizes[idx],
            src.last_modified[idx],
            *src.etag_md5_at(idx),
            src.etag_parts[idx],
            src.has_etag_md5_at(idx),
            src.storage_class[idx],
            src.row_flags[idx],
            src.etag_other_at(idx),
            src.version_id_at(idx),
        );
    }

    /// Whether every row in this page has a direct MD5 ETag (no null/folder
    /// rows and no sparse `etag_other` entries), allowing `merge_diff_streams`
    /// to hoist per-row metadata checks out of the inner comparison loop.
    #[inline]
    pub fn has_fast_md5(&self) -> bool {
        (self.page_hints & (PAGE_HINT_NULL_ETAG | PAGE_HINT_SUMMARY)) == 0
            && self.etag_other.is_none()
    }

    /// Compare two rows across two pages under `mode` with zero heap allocations.
    /// Returns `true` when equal.
    #[inline]
    pub fn pair_is_equal(
        mode: CompareMode,
        left: &ObjectPage,
        li: usize,
        right: &ObjectPage,
        ri: usize,
    ) -> bool {
        if left.sizes[li] != right.sizes[ri] {
            return false;
        }
        if mode == CompareMode::Size {
            return true;
        }
        match (left.etag_other_at(li), right.etag_other_at(ri)) {
            (None, None) => {
                if !left.has_etag_md5_at(li) || !right.has_etag_md5_at(ri) {
                    return false;
                }
                left.etag_md5_at(li) == right.etag_md5_at(ri)
                    && left.etag_parts[li] == right.etag_parts[ri]
            }
            (Some(a), Some(b)) => a == b,
            _ => false,
        }
    }

    pub fn truncate(&mut self, new_len: usize) {
        if new_len >= self.sizes.len() {
            return;
        }
        self.sizes.truncate(new_len);
        self.last_modified.truncate(new_len);
        self.etag_md5.truncate(new_len * 16);
        self.etag_parts.truncate(new_len);
        self.storage_class.truncate(new_len);
        self.row_flags.truncate(new_len);
        self.key_offsets.truncate(new_len + 1);
        let bytes = self.key_offsets[new_len] as usize;
        self.key_data.truncate(bytes);
        if let Some(arena) = &mut self.etag_other {
            arena.truncate(new_len);
            if arena.is_empty() {
                self.etag_other = None;
            }
        }
        if let Some(arena) = &mut self.version_id {
            arena.truncate(new_len);
            if arena.is_empty() {
                self.version_id = None;
            }
        }
        if let Some(rows) = &mut self.zero_md5_rows {
            rows.truncate(new_len);
            if rows.is_empty() {
                self.zero_md5_rows = None;
            }
        }
    }

    /// Empty all rows while preserving this page's summary/full layout identity
    /// (`PAGE_HINT_SUMMARY`) so recycled pages keep their SoA allocation contract.
    pub fn clear(&mut self) {
        self.key_data.clear();
        self.key_offsets.truncate(1);
        self.sizes.clear();
        self.last_modified.clear();
        self.etag_md5.clear();
        self.etag_parts.clear();
        self.storage_class.clear();
        self.row_flags.clear();
        self.etag_other = None;
        self.version_id = None;
        self.zero_md5_rows = None;
        self.versioned = false;
        self.page_hints &= PAGE_HINT_SUMMARY;
    }

    pub fn append(&mut self, other: &mut ObjectPage) {
        if other.is_empty() {
            return;
        }
        let was_empty = self.is_empty();
        assert!(
            was_empty || ((self.page_hints ^ other.page_hints) & PAGE_HINT_SUMMARY == 0),
            "cannot append summary ObjectPage to full ObjectPage"
        );
        let sorted_preserved = if was_empty {
            (other.page_hints & PAGE_HINT_SORTED) != 0
        } else {
            (self.page_hints & PAGE_HINT_SORTED) != 0
                && (other.page_hints & PAGE_HINT_SORTED) != 0
                && self
                    .last_key()
                    .zip(other.first_key())
                    .is_some_and(|(a, b)| a < b)
        };
        self.versioned |= other.versioned;
        self.page_hints = if was_empty {
            other.page_hints & !PAGE_HINT_SORTED
        } else {
            (self.page_hints | other.page_hints) & !PAGE_HINT_SORTED
        };
        if sorted_preserved {
            self.page_hints |= PAGE_HINT_SORTED;
        }
        let row_offset = self.sizes.len();
        let base = i32::try_from(self.key_data.len()).expect("page key arena fits i32");
        self.key_data.extend_from_slice(&other.key_data);
        let _ = i32::try_from(self.key_data.len()).expect("page key arena fits i32");
        self.key_offsets.reserve(other.sizes.len());
        for &off in &other.key_offsets[1..] {
            self.key_offsets.push(base + off);
        }
        self.sizes.extend_from_slice(&other.sizes);
        self.last_modified.extend_from_slice(&other.last_modified);
        self.etag_md5.extend_from_slice(&other.etag_md5);
        self.etag_parts.extend_from_slice(&other.etag_parts);
        self.storage_class.extend_from_slice(&other.storage_class);
        self.row_flags.extend_from_slice(&other.row_flags);
        if let Some(src) = other.etag_other.take() {
            self.etag_other
                .get_or_insert_with(SparseStringArena::default)
                .append(&src, row_offset);
        }
        if let Some(src) = other.version_id.take() {
            self.version_id
                .get_or_insert_with(SparseStringArena::default)
                .append(&src, row_offset);
        }
        if let Some(src) = other.zero_md5_rows.take() {
            self.zero_md5_rows
                .get_or_insert_with(SparseRowSet::default)
                .append(&src, row_offset);
        }
        other.clear();
    }

    pub fn split_off(&mut self, at: usize) -> ObjectPage {
        if at >= self.sizes.len() {
            let mut empty = if self.is_summary() {
                ObjectPage::with_summary_capacity(0, 0)
            } else {
                ObjectPage::new()
            };
            empty.versioned = self.versioned;
            empty.segment_id = self.segment_id;
            return empty;
        }
        let tail_sizes = self.sizes.split_off(at);
        let tail_lm = if self.last_modified.len() > at {
            self.last_modified.split_off(at)
        } else {
            Vec::new()
        };
        let tail_md5 = if self.etag_md5.len() > at * 16 {
            self.etag_md5.split_off(at * 16)
        } else {
            Vec::new()
        };
        let tail_parts = if self.etag_parts.len() > at {
            self.etag_parts.split_off(at)
        } else {
            Vec::new()
        };
        let tail_sc = if self.storage_class.len() > at {
            self.storage_class.split_off(at)
        } else {
            Vec::new()
        };
        let tail_rf = self.row_flags.split_off(at);
        let byte_split = self.key_offsets[at] as usize;
        let tail_data = self.key_data.split_off(byte_split);
        let base = byte_split as i32;
        let mut tail_offsets = Vec::with_capacity(tail_sizes.len() + 1);
        tail_offsets.push(0);
        for &off in &self.key_offsets[at + 1..] {
            tail_offsets.push(off - base);
        }
        self.key_offsets.truncate(at + 1);
        let tail_etag_other = self.etag_other.as_mut().and_then(|a| a.split_off(at));
        if self
            .etag_other
            .as_ref()
            .is_some_and(SparseStringArena::is_empty)
        {
            self.etag_other = None;
        }
        let tail_version_id = self.version_id.as_mut().and_then(|a| a.split_off(at));
        if self
            .version_id
            .as_ref()
            .is_some_and(SparseStringArena::is_empty)
        {
            self.version_id = None;
        }
        let tail_zero_md5 = self.zero_md5_rows.as_mut().and_then(|r| r.split_off(at));
        if self
            .zero_md5_rows
            .as_ref()
            .is_some_and(SparseRowSet::is_empty)
        {
            self.zero_md5_rows = None;
        }
        ObjectPage {
            key_data: tail_data,
            key_offsets: tail_offsets,
            sizes: tail_sizes,
            last_modified: tail_lm,
            etag_md5: tail_md5,
            etag_parts: tail_parts,
            storage_class: tail_sc,
            row_flags: tail_rf,
            etag_other: tail_etag_other,
            version_id: tail_version_id,
            zero_md5_rows: tail_zero_md5,
            versioned: self.versioned,
            page_hints: self.page_hints,
            segment_id: self.segment_id,
        }
    }

    /// Keep only rows where `keep(i)` is true.
    pub fn retain_indices(&mut self, mut keep: impl FnMut(usize) -> bool) {
        let n = self.len();
        let is_summary = (self.page_hints & PAGE_HINT_SUMMARY) != 0;
        let mut out = if is_summary {
            ObjectPage::with_summary_capacity(n, self.key_data.len())
        } else {
            ObjectPage::with_capacity(n, self.key_data.len())
        };
        out.versioned = self.versioned;
        out.segment_id = self.segment_id;
        for i in 0..n {
            if keep(i) {
                out.copy_row_from(self, i);
            }
        }
        if (self.page_hints & PAGE_HINT_SORTED) != 0 {
            out.page_hints |= PAGE_HINT_SORTED;
        }
        *self = out;
    }

    /// Reorder rows by an index permutation `order` (used by `--versions` sorting).
    pub fn reorder_by(&self, order: &[usize]) -> ObjectPage {
        let is_summary = (self.page_hints & PAGE_HINT_SUMMARY) != 0;
        let mut out = if is_summary {
            ObjectPage::with_summary_capacity(order.len(), self.key_data.len())
        } else {
            ObjectPage::with_capacity(order.len(), self.key_data.len())
        };
        out.versioned = self.versioned;
        out.segment_id = self.segment_id;
        for &i in order {
            out.copy_row_from(self, i);
        }
        out
    }

    /// Decode `encoding-type=url` keys in-place across the whole page. Fast
    /// paths pages with no `%` or `+` in one vectorized `memchr2` scan over
    /// the contiguous key arena.
    pub fn url_decode_in_place(&mut self) {
        if memchr::memchr2(b'%', b'+', &self.key_data).is_none() {
            return;
        }
        let n = self.len();
        let mut new_data = Vec::with_capacity(self.key_data.len());
        let mut new_offsets = Vec::with_capacity(n + 1);
        new_offsets.push(0i32);
        for i in 0..n {
            let k = self.key(i);
            match crate::s3::url_decode_key(k) {
                Some(decoded) => new_data.extend_from_slice(decoded.as_bytes()),
                None => new_data.extend_from_slice(k.as_bytes()),
            }
            new_offsets.push(i32::try_from(new_data.len()).expect("page key arena fits i32"));
        }
        self.key_data = new_data;
        self.key_offsets = new_offsets;
        // URL decoding can change lexicographical order (e.g. "a!b" < "a%20b" vs "a!b" > "a b").
        self.page_hints &= !PAGE_HINT_SORTED;
    }

    #[inline]
    pub fn iter(&self) -> ObjectPageIter<'_> {
        ObjectPageIter {
            page: self,
            front: 0,
            back: self.len(),
        }
    }
}

pub struct ObjectPageIter<'a> {
    page: &'a ObjectPage,
    front: usize,
    back: usize,
}

impl<'a> Iterator for ObjectPageIter<'a> {
    type Item = (&'a str, ObjectProps);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        let idx = self.front;
        self.front += 1;
        Some((self.page.key(idx), self.page.props_at(idx)))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let rem = self.back - self.front;
        (rem, Some(rem))
    }
}

impl ExactSizeIterator for ObjectPageIter<'_> {}

impl DoubleEndedIterator for ObjectPageIter<'_> {
    #[inline]
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        self.back -= 1;
        let idx = self.back;
        Some((self.page.key(idx), self.page.props_at(idx)))
    }
}

impl From<Vec<(ObjectKey, ObjectProps)>> for ObjectPage {
    fn from(pairs: Vec<(ObjectKey, ObjectProps)>) -> Self {
        let key_bytes: usize = pairs.iter().map(|(k, _)| k.as_str().len()).sum();
        let mut page = ObjectPage::with_capacity(pairs.len(), key_bytes);
        for (k, p) in pairs {
            page.push(k.as_str(), p);
        }
        page
    }
}

impl FromIterator<(ObjectKey, ObjectProps)> for ObjectPage {
    fn from_iter<T: IntoIterator<Item = (ObjectKey, ObjectProps)>>(iter: T) -> Self {
        let iter = iter.into_iter();
        let (lower, _) = iter.size_hint();
        let mut page = ObjectPage::with_capacity(lower, lower.saturating_mul(32));
        for (k, p) in iter {
            page.push(k.as_str(), p);
        }
        page
    }
}

// ── DiffColumnBatch (zero-allocation SoA diff rows) ────────

/// Status code inside `DiffColumnBatch::status` (maps 1:1 to Parquet `status`
/// dictionary `["left_only", "right_only", "changed"]`).
pub const DIFF_STATUS_LEFT_ONLY: u8 = 0;
pub const DIFF_STATUS_RIGHT_ONLY: u8 = 1;
pub const DIFF_STATUS_CHANGED: u8 = 2;

/// Page-level nullability hints on `DiffColumnBatch` so Parquet encoding skips
/// allocating & scanning 6 `BooleanBufferBuilder`s + 32 MB/1M-row MD5 scans
/// whenever a side has no absent rows, zero timestamps, or null ETags.
pub(crate) const DIFF_HINT_LEFT_ABSENT: u8 = 1 << 0;
pub(crate) const DIFF_HINT_RIGHT_ABSENT: u8 = 1 << 1;
pub(crate) const DIFF_HINT_LEFT_ZERO_LM: u8 = 1 << 2;
pub(crate) const DIFF_HINT_RIGHT_ZERO_LM: u8 = 1 << 3;
pub(crate) const DIFF_HINT_LEFT_NULL_ETAG: u8 = 1 << 4;
pub(crate) const DIFF_HINT_RIGHT_NULL_ETAG: u8 = 1 << 5;

/// Full-SoA columnar batch of differing rows in Arrow-native buffer layout.
/// Replaces `Vec<DiffRow>` (144B AoS + 1–3 heap allocs per row) with contiguous
/// column buffers (0 heap allocations per differing row).
#[derive(Debug, Clone)]
pub struct DiffColumnBatch {
    pub(crate) key_data: Vec<u8>,
    pub(crate) key_offsets: Vec<i32>,
    /// `DIFF_STATUS_LEFT_ONLY` (0), `DIFF_STATUS_RIGHT_ONLY` (1), `DIFF_STATUS_CHANGED` (2).
    pub(crate) status: Vec<u8>,
    pub(crate) left_size: Vec<u64>,
    pub(crate) left_last_modified: Vec<i64>,
    pub(crate) left_etag_md5: Vec<u8>,
    pub(crate) left_etag_parts: Vec<u16>,
    pub(crate) left_etag_other: Option<SparseStringArena>,
    pub(crate) left_zero_md5_rows: Option<SparseRowSet>,
    pub(crate) left_checksum_mask: Vec<u8>,
    pub(crate) right_size: Vec<u64>,
    pub(crate) right_last_modified: Vec<i64>,
    pub(crate) right_etag_md5: Vec<u8>,
    pub(crate) right_etag_parts: Vec<u16>,
    pub(crate) right_etag_other: Option<SparseStringArena>,
    pub(crate) right_zero_md5_rows: Option<SparseRowSet>,
    pub(crate) right_checksum_mask: Vec<u8>,
    pub(crate) hints: u8,
    pub(crate) track_checksum: bool,
    /// Optional relative key checkpoint emitted on empty batches when a range
    /// scans many equal keys without differing rows, so `diff -o DIR` still
    /// saves resume progress if interrupted.
    pub(crate) progress_key: Option<String>,
    /// Number of equal keys covered up to this batch's last key (or up to
    /// `progress_key` on an empty marker batch, or trailing equal keys at the
    /// end of a completed range).
    pub(crate) equal_count: usize,
}

impl Default for DiffColumnBatch {
    fn default() -> Self {
        Self::new()
    }
}

impl DiffColumnBatch {
    pub fn new() -> Self {
        Self::new_for(true)
    }

    pub fn progress_marker(rel_key: String) -> Self {
        Self::progress_marker_with_equal(rel_key, 0)
    }

    pub fn progress_marker_with_equal(rel_key: String, equal_count: usize) -> Self {
        let mut b = Self::new_for(false);
        b.progress_key = Some(rel_key);
        b.equal_count = equal_count;
        b
    }

    pub fn equal_only(equal_count: usize) -> Self {
        let mut b = Self::new_for(false);
        b.equal_count = equal_count;
        b
    }

    pub fn new_for(track_checksum: bool) -> Self {
        Self {
            key_data: Vec::new(),
            key_offsets: vec![0],
            status: Vec::new(),
            left_size: Vec::new(),
            left_last_modified: Vec::new(),
            left_etag_md5: Vec::new(),
            left_etag_parts: Vec::new(),
            left_etag_other: None,
            left_zero_md5_rows: None,
            left_checksum_mask: Vec::new(),
            right_size: Vec::new(),
            right_last_modified: Vec::new(),
            right_etag_md5: Vec::new(),
            right_etag_parts: Vec::new(),
            right_etag_other: None,
            right_zero_md5_rows: None,
            right_checksum_mask: Vec::new(),
            hints: 0,
            track_checksum,
            progress_key: None,
            equal_count: 0,
        }
    }

    pub fn with_capacity(rows: usize, key_bytes: usize) -> Self {
        Self::with_capacity_for(rows, key_bytes, true)
    }

    pub fn with_capacity_for(rows: usize, key_bytes: usize, track_checksum: bool) -> Self {
        let mut key_offsets = Vec::with_capacity(rows.saturating_add(1));
        key_offsets.push(0);
        let mask_cap = if track_checksum { rows } else { 0 };
        Self {
            key_data: Vec::with_capacity(key_bytes),
            key_offsets,
            status: Vec::with_capacity(rows),
            left_size: Vec::with_capacity(rows),
            left_last_modified: Vec::with_capacity(rows),
            left_etag_md5: Vec::with_capacity(rows.saturating_mul(16)),
            left_etag_parts: Vec::with_capacity(rows),
            left_etag_other: None,
            left_zero_md5_rows: None,
            left_checksum_mask: Vec::with_capacity(mask_cap),
            right_size: Vec::with_capacity(rows),
            right_last_modified: Vec::with_capacity(rows),
            right_etag_md5: Vec::with_capacity(rows.saturating_mul(16)),
            right_etag_parts: Vec::with_capacity(rows),
            right_etag_other: None,
            right_zero_md5_rows: None,
            right_checksum_mask: Vec::with_capacity(mask_cap),
            hints: 0,
            track_checksum,
            progress_key: None,
            equal_count: 0,
        }
    }

    /// Pre-size all dense column Vecs on the first differing row so ranges
    /// with diffs avoid 9+ geometric reallocations while 0-diff ranges stay 0 B.
    #[inline]
    pub(crate) fn reserve_rows(&mut self, rows: usize, key_bytes: usize) {
        self.key_data.reserve(key_bytes);
        self.key_offsets.reserve(rows);
        self.status.reserve(rows);
        self.left_size.reserve(rows);
        self.left_last_modified.reserve(rows);
        self.left_etag_md5.reserve(rows.saturating_mul(16));
        self.left_etag_parts.reserve(rows);
        self.right_size.reserve(rows);
        self.right_last_modified.reserve(rows);
        self.right_etag_md5.reserve(rows.saturating_mul(16));
        self.right_etag_parts.reserve(rows);
        if self.track_checksum {
            self.left_checksum_mask.reserve(rows);
            self.right_checksum_mask.reserve(rows);
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.status.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.status.is_empty()
    }

    #[inline]
    pub fn key(&self, idx: usize) -> &str {
        let start = self.key_offsets[idx] as usize;
        let end = self.key_offsets[idx + 1] as usize;
        // SAFETY: only valid UTF-8 `&str` slices are ever pushed into `key_data`.
        unsafe { std::str::from_utf8_unchecked(&self.key_data[start..end]) }
    }

    #[inline]
    pub fn first_key(&self) -> Option<&str> {
        (!self.is_empty()).then(|| self.key(0))
    }

    #[inline]
    pub fn last_key(&self) -> Option<&str> {
        let n = self.len();
        (n > 0).then(|| self.key(n - 1))
    }

    #[inline]
    pub fn status_at(&self, idx: usize) -> u8 {
        self.status[idx]
    }

    #[inline]
    pub fn row_size_at(&self, idx: usize) -> u64 {
        if self.status[idx] != DIFF_STATUS_RIGHT_ONLY {
            self.left_size[idx]
        } else {
            self.right_size[idx]
        }
    }

    /// Whether row `idx` is eligible for `HeadObject` checksum verification
    /// (`changed`, equal sizes, and compatible `<ChecksumAlgorithm>` masks).
    #[inline]
    pub fn is_checksum_candidate(&self, idx: usize) -> bool {
        if self.status[idx] != DIFF_STATUS_CHANGED || self.left_size[idx] != self.right_size[idx] {
            return false;
        }
        if !self.track_checksum || self.left_checksum_mask.is_empty() {
            return true;
        }
        let l = self.left_checksum_mask[idx];
        let r = self.right_checksum_mask[idx];
        l == 0 || r == 0 || (l & r) != 0
    }

    #[inline]
    pub fn push_left_only(&mut self, left: &ObjectPage, li: usize, rel_key: &str) {
        let idx = self.status.len();
        self.key_data.extend_from_slice(rel_key.as_bytes());
        self.key_offsets
            .push(i32::try_from(self.key_data.len()).expect("diff key arena fits i32"));
        self.status.push(DIFF_STATUS_LEFT_ONLY);
        let lm = left.last_modified[li];
        self.left_size.push(left.sizes[li]);
        self.left_last_modified.push(lm);
        self.left_etag_md5.extend_from_slice(left.etag_md5_at(li));
        self.left_etag_parts.push(left.etag_parts[li]);
        if let Some(other) = left.etag_other_at(li) {
            self.left_etag_other
                .get_or_insert_with(SparseStringArena::default)
                .push(idx, other);
        }
        if left.is_zero_md5_at(li) {
            self.left_zero_md5_rows
                .get_or_insert_with(SparseRowSet::default)
                .push(idx);
        }
        self.hints |= DIFF_HINT_RIGHT_ABSENT;
        if left.page_hints & PAGE_HINT_ZERO_LM != 0 && lm == 0 {
            self.hints |= DIFF_HINT_LEFT_ZERO_LM;
        }
        if left.page_hints & PAGE_HINT_NULL_ETAG != 0 {
            self.hints |= DIFF_HINT_LEFT_NULL_ETAG;
        }
        if self.track_checksum {
            self.left_checksum_mask.push(left.checksum_alg_mask_at(li));
            self.right_checksum_mask.push(0);
        }
        self.right_size.push(0);
        self.right_last_modified.push(0);
        self.right_etag_md5.extend_from_slice(&[0u8; 16]);
        self.right_etag_parts.push(0);
    }

    #[inline]
    pub fn push_right_only(&mut self, right: &ObjectPage, ri: usize, rel_key: &str) {
        let idx = self.status.len();
        self.key_data.extend_from_slice(rel_key.as_bytes());
        self.key_offsets
            .push(i32::try_from(self.key_data.len()).expect("diff key arena fits i32"));
        self.status.push(DIFF_STATUS_RIGHT_ONLY);
        self.left_size.push(0);
        self.left_last_modified.push(0);
        self.left_etag_md5.extend_from_slice(&[0u8; 16]);
        self.left_etag_parts.push(0);
        let lm = right.last_modified[ri];
        self.right_size.push(right.sizes[ri]);
        self.right_last_modified.push(lm);
        self.right_etag_md5.extend_from_slice(right.etag_md5_at(ri));
        self.right_etag_parts.push(right.etag_parts[ri]);
        if let Some(other) = right.etag_other_at(ri) {
            self.right_etag_other
                .get_or_insert_with(SparseStringArena::default)
                .push(idx, other);
        }
        if right.is_zero_md5_at(ri) {
            self.right_zero_md5_rows
                .get_or_insert_with(SparseRowSet::default)
                .push(idx);
        }
        self.hints |= DIFF_HINT_LEFT_ABSENT;
        if right.page_hints & PAGE_HINT_ZERO_LM != 0 && lm == 0 {
            self.hints |= DIFF_HINT_RIGHT_ZERO_LM;
        }
        if right.page_hints & PAGE_HINT_NULL_ETAG != 0 {
            self.hints |= DIFF_HINT_RIGHT_NULL_ETAG;
        }
        if self.track_checksum {
            self.left_checksum_mask.push(0);
            self.right_checksum_mask
                .push(right.checksum_alg_mask_at(ri));
        }
    }

    #[inline]
    pub fn push_changed(
        &mut self,
        left: &ObjectPage,
        li: usize,
        right: &ObjectPage,
        ri: usize,
        rel_key: &str,
    ) {
        let idx = self.status.len();
        self.key_data.extend_from_slice(rel_key.as_bytes());
        self.key_offsets
            .push(i32::try_from(self.key_data.len()).expect("diff key arena fits i32"));
        self.status.push(DIFF_STATUS_CHANGED);
        let llm = left.last_modified[li];
        self.left_size.push(left.sizes[li]);
        self.left_last_modified.push(llm);
        self.left_etag_md5.extend_from_slice(left.etag_md5_at(li));
        self.left_etag_parts.push(left.etag_parts[li]);
        if let Some(other) = left.etag_other_at(li) {
            self.left_etag_other
                .get_or_insert_with(SparseStringArena::default)
                .push(idx, other);
        }
        if left.is_zero_md5_at(li) {
            self.left_zero_md5_rows
                .get_or_insert_with(SparseRowSet::default)
                .push(idx);
        }
        if left.page_hints & PAGE_HINT_ZERO_LM != 0 && llm == 0 {
            self.hints |= DIFF_HINT_LEFT_ZERO_LM;
        }
        if left.page_hints & PAGE_HINT_NULL_ETAG != 0 {
            self.hints |= DIFF_HINT_LEFT_NULL_ETAG;
        }
        let rlm = right.last_modified[ri];
        self.right_size.push(right.sizes[ri]);
        self.right_last_modified.push(rlm);
        self.right_etag_md5.extend_from_slice(right.etag_md5_at(ri));
        self.right_etag_parts.push(right.etag_parts[ri]);
        if let Some(other) = right.etag_other_at(ri) {
            self.right_etag_other
                .get_or_insert_with(SparseStringArena::default)
                .push(idx, other);
        }
        if right.is_zero_md5_at(ri) {
            self.right_zero_md5_rows
                .get_or_insert_with(SparseRowSet::default)
                .push(idx);
        }
        if right.page_hints & PAGE_HINT_ZERO_LM != 0 && rlm == 0 {
            self.hints |= DIFF_HINT_RIGHT_ZERO_LM;
        }
        if right.page_hints & PAGE_HINT_NULL_ETAG != 0 {
            self.hints |= DIFF_HINT_RIGHT_NULL_ETAG;
        }
        if self.track_checksum {
            self.left_checksum_mask.push(left.checksum_alg_mask_at(li));
            self.right_checksum_mask
                .push(right.checksum_alg_mask_at(ri));
        }
    }

    pub fn append(&mut self, other: &DiffColumnBatch) {
        if other.is_empty() {
            return;
        }
        let row_offset = self.status.len();
        let base = i32::try_from(self.key_data.len()).expect("diff key arena fits i32");
        self.key_data.extend_from_slice(&other.key_data);
        let _ = i32::try_from(self.key_data.len()).expect("diff key arena fits i32");
        self.key_offsets.reserve(other.status.len());
        for &off in &other.key_offsets[1..] {
            self.key_offsets.push(base + off);
        }
        self.status.extend_from_slice(&other.status);
        self.left_size.extend_from_slice(&other.left_size);
        self.left_last_modified
            .extend_from_slice(&other.left_last_modified);
        self.left_etag_md5.extend_from_slice(&other.left_etag_md5);
        self.left_etag_parts
            .extend_from_slice(&other.left_etag_parts);
        if let Some(src) = &other.left_etag_other {
            self.left_etag_other
                .get_or_insert_with(SparseStringArena::default)
                .append(src, row_offset);
        }
        if let Some(src) = &other.left_zero_md5_rows {
            self.left_zero_md5_rows
                .get_or_insert_with(SparseRowSet::default)
                .append(src, row_offset);
        }
        self.right_size.extend_from_slice(&other.right_size);
        self.right_last_modified
            .extend_from_slice(&other.right_last_modified);
        self.right_etag_md5.extend_from_slice(&other.right_etag_md5);
        self.right_etag_parts
            .extend_from_slice(&other.right_etag_parts);
        if let Some(src) = &other.right_etag_other {
            self.right_etag_other
                .get_or_insert_with(SparseStringArena::default)
                .append(src, row_offset);
        }
        if let Some(src) = &other.right_zero_md5_rows {
            self.right_zero_md5_rows
                .get_or_insert_with(SparseRowSet::default)
                .append(src, row_offset);
        }
        if self.track_checksum {
            if other.track_checksum {
                self.left_checksum_mask
                    .extend_from_slice(&other.left_checksum_mask);
                self.right_checksum_mask
                    .extend_from_slice(&other.right_checksum_mask);
            } else {
                self.left_checksum_mask
                    .resize(self.left_checksum_mask.len() + other.status.len(), 0);
                self.right_checksum_mask
                    .resize(self.right_checksum_mask.len() + other.status.len(), 0);
            }
        }
        self.hints |= other.hints;
    }

    /// Return a compacted batch retaining only rows where `keep[i]` is true.
    pub fn filter_mask(&self, keep: &[bool]) -> DiffColumnBatch {
        let mut kept = 0usize;
        let mut kept_key_bytes = 0usize;
        for (i, &b) in keep.iter().enumerate() {
            if b {
                kept += 1;
                kept_key_bytes += (self.key_offsets[i + 1] - self.key_offsets[i]) as usize;
            }
        }
        if kept == 0 {
            return DiffColumnBatch::new_for(false);
        }
        // `filter_mask` only runs post-verification right before Parquet
        // encoding, so checksum masks are no longer needed.
        let mut out = DiffColumnBatch::with_capacity_for(kept, kept_key_bytes, false);
        out.hints = self.hints;
        let mut l_other_pos = 0usize;
        let mut r_other_pos = 0usize;
        let mut l_zero_pos = 0usize;
        let mut r_zero_pos = 0usize;
        #[inline]
        fn next_sparse_str<'a>(
            arena: Option<&'a SparseStringArena>,
            pos: &mut usize,
            row: usize,
        ) -> Option<&'a str> {
            let arena = arena?;
            let entries = &arena.entries;
            let row_u32 = row as u32;
            while *pos < entries.len() && entries[*pos].0 < row_u32 {
                *pos += 1;
            }
            if *pos < entries.len() && entries[*pos].0 == row_u32 {
                let (_, s, e) = entries[*pos];
                *pos += 1;
                Some(arena.slice(s, e))
            } else {
                None
            }
        }
        #[inline]
        fn next_sparse_flag(set: Option<&SparseRowSet>, pos: &mut usize, row: usize) -> bool {
            let Some(set) = set else {
                return false;
            };
            let rows = &set.rows;
            let row_u32 = row as u32;
            while *pos < rows.len() && rows[*pos] < row_u32 {
                *pos += 1;
            }
            if *pos < rows.len() && rows[*pos] == row_u32 {
                *pos += 1;
                true
            } else {
                false
            }
        }
        for (i, &k) in keep.iter().enumerate() {
            if !k {
                continue;
            }
            let dst_idx = out.status.len();
            let s = self.key_offsets[i] as usize;
            let e = self.key_offsets[i + 1] as usize;
            out.key_data.extend_from_slice(&self.key_data[s..e]);
            out.key_offsets
                .push(i32::try_from(out.key_data.len()).expect("diff key arena fits i32"));
            out.status.push(self.status[i]);
            out.left_size.push(self.left_size[i]);
            out.left_last_modified.push(self.left_last_modified[i]);
            out.left_etag_md5
                .extend_from_slice(&self.left_etag_md5[i * 16..(i + 1) * 16]);
            out.left_etag_parts.push(self.left_etag_parts[i]);
            if let Some(other) = next_sparse_str(self.left_etag_other.as_ref(), &mut l_other_pos, i)
            {
                out.left_etag_other
                    .get_or_insert_with(SparseStringArena::default)
                    .push(dst_idx, other);
            }
            if next_sparse_flag(self.left_zero_md5_rows.as_ref(), &mut l_zero_pos, i) {
                out.left_zero_md5_rows
                    .get_or_insert_with(SparseRowSet::default)
                    .push(dst_idx);
            }
            out.right_size.push(self.right_size[i]);
            out.right_last_modified.push(self.right_last_modified[i]);
            out.right_etag_md5
                .extend_from_slice(&self.right_etag_md5[i * 16..(i + 1) * 16]);
            out.right_etag_parts.push(self.right_etag_parts[i]);
            if let Some(other) =
                next_sparse_str(self.right_etag_other.as_ref(), &mut r_other_pos, i)
            {
                out.right_etag_other
                    .get_or_insert_with(SparseStringArena::default)
                    .push(dst_idx, other);
            }
            if next_sparse_flag(self.right_zero_md5_rows.as_ref(), &mut r_zero_pos, i) {
                out.right_zero_md5_rows
                    .get_or_insert_with(SparseRowSet::default)
                    .push(dst_idx);
            }
        }
        out
    }

    pub fn split_off(&mut self, at: usize) -> DiffColumnBatch {
        if at >= self.status.len() {
            return DiffColumnBatch::new_for(self.track_checksum);
        }
        let tail_status = self.status.split_off(at);
        let tail_ls = self.left_size.split_off(at);
        let tail_llm = self.left_last_modified.split_off(at);
        let tail_lmd5 = self.left_etag_md5.split_off(at * 16);
        let tail_lp = self.left_etag_parts.split_off(at);
        let tail_lo = self.left_etag_other.as_mut().and_then(|a| a.split_off(at));
        if self
            .left_etag_other
            .as_ref()
            .is_some_and(SparseStringArena::is_empty)
        {
            self.left_etag_other = None;
        }
        let tail_lz = self
            .left_zero_md5_rows
            .as_mut()
            .and_then(|r| r.split_off(at));
        if self
            .left_zero_md5_rows
            .as_ref()
            .is_some_and(SparseRowSet::is_empty)
        {
            self.left_zero_md5_rows = None;
        }
        let tail_lc = if self.track_checksum {
            self.left_checksum_mask.split_off(at)
        } else {
            Vec::new()
        };

        let tail_rs = self.right_size.split_off(at);
        let tail_rlm = self.right_last_modified.split_off(at);
        let tail_rmd5 = self.right_etag_md5.split_off(at * 16);
        let tail_rp = self.right_etag_parts.split_off(at);
        let tail_ro = self.right_etag_other.as_mut().and_then(|a| a.split_off(at));
        if self
            .right_etag_other
            .as_ref()
            .is_some_and(SparseStringArena::is_empty)
        {
            self.right_etag_other = None;
        }
        let tail_rz = self
            .right_zero_md5_rows
            .as_mut()
            .and_then(|r| r.split_off(at));
        if self
            .right_zero_md5_rows
            .as_ref()
            .is_some_and(SparseRowSet::is_empty)
        {
            self.right_zero_md5_rows = None;
        }
        let tail_rc = if self.track_checksum {
            self.right_checksum_mask.split_off(at)
        } else {
            Vec::new()
        };

        let byte_split = self.key_offsets[at] as usize;
        let tail_data = self.key_data.split_off(byte_split);
        let base = byte_split as i32;
        let mut tail_offsets = Vec::with_capacity(tail_status.len() + 1);
        tail_offsets.push(0);
        for &off in &self.key_offsets[at + 1..] {
            tail_offsets.push(off - base);
        }
        self.key_offsets.truncate(at + 1);

        DiffColumnBatch {
            key_data: tail_data,
            key_offsets: tail_offsets,
            status: tail_status,
            left_size: tail_ls,
            left_last_modified: tail_llm,
            left_etag_md5: tail_lmd5,
            left_etag_parts: tail_lp,
            left_etag_other: tail_lo,
            left_zero_md5_rows: tail_lz,
            left_checksum_mask: tail_lc,
            right_size: tail_rs,
            right_last_modified: tail_rlm,
            right_etag_md5: tail_rmd5,
            right_etag_parts: tail_rp,
            right_etag_other: tail_ro,
            right_zero_md5_rows: tail_rz,
            right_checksum_mask: tail_rc,
            hints: self.hints,
            track_checksum: self.track_checksum,
            progress_key: None,
            equal_count: 0,
        }
    }
}

// ── ObjectProps ────────────────────────────────────────────

/// Compact object metadata.  Layout is carefully aligned for cache-line behaviour.
#[repr(align(8))]
#[derive(Default, Debug, Clone, Serialize, Deserialize)]
pub struct ObjectProps {
    #[serde(skip)]
    pub(crate) flags: u8,
    #[serde(skip)]
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) status: u8,
    /// `storage_class_code` of the object's StorageClass (0: none).
    #[serde(skip)]
    pub(crate) storage_class: u8,
    /// `VFLAG_*`: version flags of a `--versions` row.
    #[serde(skip)]
    pub(crate) vflags: u8,
    #[serde(skip)]
    pub(crate) etag_parts: u32,
    /// LastModified in milliseconds since the epoch (0: unknown).
    pub last_modified: u64,
    pub size: u64,
    #[serde(skip)]
    pub(crate) etag_md5: [u8; 16],
    /// The rare per-object strings (a non-MD5 ETag, a version ID) behind
    /// one thin pointer: `None` in the common case, so the hot path never
    /// allocates and the struct stays 48 bytes.
    #[serde(skip)]
    pub(crate) extra: Option<Box<ObjectExtra>>,
}

/// The rare per-object strings of an `ObjectProps`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ObjectExtra {
    /// An ETag that is not `<md5>[-<parts>]` (another vendor's format),
    /// verbatim without its quotes.
    pub etag_other: Option<String>,
    /// The version of a `--versions` row (`null` for an unversioned bucket's
    /// objects, which S3 reports as version `null`).
    pub version_id: Option<String>,
}

/// `ObjectProps::vflags`: the newest version of its key.
const VFLAG_LATEST: u8 = 0b0000_0001;
/// `ObjectProps::vflags`: a delete marker, not an object.
const VFLAG_DELETE_MARKER: u8 = 0b0000_0010;
/// The row came from ListObjectVersions (`list --versions`).
const VFLAG_VERSIONED: u8 = 0b0000_0100;
/// `ObjectProps::vflags` upper 5 bits: `<ChecksumAlgorithm>` values reported
/// by `ListObjectsV2` (0 means none reported or an unknown algorithm was
/// present, so pre-filtering stays conservative).
const CFLAG_MASK: u8 = 0b1111_1000;
const CFLAG_CRC32: u8 = 1 << 3;
const CFLAG_CRC32C: u8 = 1 << 4;
const CFLAG_SHA1: u8 = 1 << 5;
const CFLAG_SHA256: u8 = 1 << 6;
const CFLAG_CRC64NVME: u8 = 1 << 7;

/// Bit in `ObjectProps::vflags` for an S3 `<ChecksumAlgorithm>` name, or `0`
/// when unknown.
pub(crate) fn checksum_algorithm_bit(name: &str) -> u8 {
    match name {
        "CRC32" => CFLAG_CRC32,
        "CRC32C" => CFLAG_CRC32C,
        "SHA1" => CFLAG_SHA1,
        "SHA256" => CFLAG_SHA256,
        "CRC64NVME" => CFLAG_CRC64NVME,
        _ => 0,
    }
}

impl ObjectProps {
    /// Create a new ObjectProps with OPEN status and the given direction flags.
    /// For use in tests and when constructing objects programmatically.
    pub fn new_open(dir: u8, size: u64, etag: [u8; 16]) -> Self {
        Self {
            flags: dir,
            status: OBJECT_PROPS_STATUS_OPEN,
            storage_class: 0,
            vflags: 0,
            etag_parts: 0,
            last_modified: 0,
            size,
            etag_md5: etag,
            extra: None,
        }
    }

    pub fn set_dir(&mut self, dir: u8) {
        self.flags |= dir;
    }

    /// Row for a CommonPrefix (a "folder") in a `--delimiter` listing: size
    /// and LastModified 0, no ETag. Counted as a row, not as an object.
    pub fn new_common_prefix(dir: u8) -> Self {
        let mut props = Self::new_open(dir, 0, [0; 16]);
        props.flags |= OBJECT_PROPS_FLAG_COMMON_PREFIX;
        props
    }
    pub fn is_common_prefix(&self) -> bool {
        self.flags & OBJECT_PROPS_FLAG_COMMON_PREFIX != 0
    }
    pub fn is_diff_mode(&self) -> bool {
        (self.flags & OBJECT_PROPS_FLAG_DIFF_MODE) == OBJECT_PROPS_FLAG_DIFF_MODE
    }
    pub fn size(&self) -> u64 {
        self.size
    }
    /// LastModified in milliseconds since the epoch (0: unknown).
    pub fn last_modified_millis(&self) -> u64 {
        self.last_modified
    }

    pub fn set_last_modified_millis(&mut self, ms: u64) {
        self.last_modified = ms;
    }

    /// The object's StorageClass, when the endpoint sent one.
    pub fn storage_class_name(&self) -> Option<std::borrow::Cow<'static, str>> {
        storage_class_name(self.storage_class)
    }

    pub fn set_storage_class(&mut self, name: &str) {
        self.storage_class = storage_class_code(name);
    }

    /// Bitmask of known `<ChecksumAlgorithm>` values reported in ListObjectsV2
    /// (`0` if none were reported or an unknown algorithm was seen).
    #[inline]
    pub(crate) fn checksum_alg_mask(&self) -> u8 {
        self.vflags & CFLAG_MASK
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn set_checksum_alg_mask(&mut self, mask: u8) {
        self.vflags = (self.vflags & !CFLAG_MASK) | (mask & CFLAG_MASK);
    }

    pub fn is_etag_not_avail(&self) -> bool {
        u128::from_ne_bytes(self.etag_md5) == 0
            && self.etag_parts == 0
            && (self.flags & OBJECT_PROPS_FLAG_ZERO_MD5 == 0)
            && self.etag_other().is_none()
    }

    /// Set the ETag from its text as the endpoint sent it.
    pub fn set_etag(&mut self, text: &str) {
        let parsed = parse_etag(text);
        self.etag_md5 = parsed.md5;
        self.etag_parts = parsed.parts;
        if parsed.has_md5 && parsed.parts == 0 && u128::from_ne_bytes(parsed.md5) == 0 {
            self.flags |= OBJECT_PROPS_FLAG_ZERO_MD5;
        } else {
            self.flags &= !OBJECT_PROPS_FLAG_ZERO_MD5;
        }
        self.set_etag_other(parsed.other);
    }

    /// A non-MD5 ETag, verbatim.
    pub fn etag_other(&self) -> Option<&str> {
        self.extra.as_ref()?.etag_other.as_deref()
    }

    pub(crate) fn set_etag_other(&mut self, value: Option<String>) {
        self.update_extra(|extra| extra.etag_other = value);
    }

    /// The version ID of a `--versions` row.
    pub fn version_id(&self) -> Option<&str> {
        self.extra.as_ref()?.version_id.as_deref()
    }

    /// Mark the row as one version of its key.
    pub fn set_version(&mut self, id: Option<String>, latest: bool, delete_marker: bool) {
        self.vflags = (self.vflags & CFLAG_MASK)
            | VFLAG_VERSIONED
            | (if latest { VFLAG_LATEST } else { 0 })
            | (if delete_marker {
                VFLAG_DELETE_MARKER
            } else {
                0
            });
        self.update_extra(|extra| extra.version_id = id);
    }

    /// Whether the row is one version of a `list --versions` listing.
    pub fn is_versioned(&self) -> bool {
        self.vflags & VFLAG_VERSIONED != 0
    }

    pub fn is_latest(&self) -> bool {
        self.vflags & VFLAG_LATEST != 0
    }

    pub fn is_delete_marker(&self) -> bool {
        self.vflags & VFLAG_DELETE_MARKER != 0
    }

    /// Change the extra strings, allocating only when one is set and
    /// freeing the box when none is left.
    fn update_extra(&mut self, change: impl FnOnce(&mut ObjectExtra)) {
        let mut extra = self.extra.take().map(|b| *b).unwrap_or_default();
        change(&mut extra);
        if extra != ObjectExtra::default() {
            self.extra = Some(Box::new(extra));
        }
    }

    /// The ETag as written to outputs: hex MD5 (`-N` for multipart), another
    /// vendor's format verbatim, or `None` (unavailable, or a folder row).
    #[cfg(test)]
    pub(crate) fn etag_text<'a>(&'a self, buf: &'a mut [u8; 43]) -> Option<&'a str> {
        if self.is_common_prefix() {
            return None;
        }
        if let Some(other) = self.etag_other() {
            return Some(other);
        }
        if self.is_etag_not_avail() {
            return None;
        }
        Some(self.write_etag_to_buffer(buf))
    }

    pub fn etag(&self) -> ([u8; 16], u32) {
        (self.etag_md5, self.etag_parts)
    }

    #[cfg(test)]
    pub fn etag_string(&self) -> String {
        let mut buf = [0u8; 43];
        format_md5_etag(&self.etag_md5, self.etag_parts, &mut buf).to_string()
    }

    #[cfg(test)]
    pub(crate) fn write_etag_to_buffer<'a>(&self, buf: &'a mut [u8; 43]) -> &'a str {
        if self.is_common_prefix() {
            return "";
        }
        format_md5_etag(&self.etag_md5, self.etag_parts, buf)
    }

    #[cfg(test)]
    pub(crate) fn include_in_list_output(&self) -> bool {
        if self.is_diff_mode() {
            return false;
        }
        if self.status != OBJECT_PROPS_STATUS_OPEN {
            return false;
        }

        let dir = self.flags & OBJECT_PROPS_FLAG_DIR_BOTH;
        dir == OBJECT_PROPS_FLAG_DIR_LEFT || dir == OBJECT_PROPS_FLAG_DIR_RIGHT
    }

    /// Streaming-diff classification of a key present on both sides: a
    /// size mismatch, an unavailable ETag on either side, or an ETag
    /// mismatch is `Astrisk` (changed); everything else is `Equal`.
    /// [`ObjectProps::classify_pair`] under a compare mode: `Size` ignores
    /// ETags; `Etag` and `Checksum` classify by size and ETag (checksum
    /// verification happens later, on the changed pairs).
    pub fn classify_pair_with(
        mode: CompareMode,
        left: &ObjectProps,
        right: &ObjectProps,
    ) -> MatchResult {
        match mode {
            CompareMode::Size if left.size == right.size => MatchResult::Equal,
            CompareMode::Size => MatchResult::Astrisk,
            CompareMode::Etag | CompareMode::Checksum => Self::classify_pair(left, right),
        }
    }

    pub fn classify_pair(left: &ObjectProps, right: &ObjectProps) -> MatchResult {
        let same_etag = match (left.etag_other(), right.etag_other()) {
            (None, None) => {
                !left.is_etag_not_avail()
                    && !right.is_etag_not_avail()
                    && left.etag() == right.etag()
            }
            // Another vendor's format: equal only verbatim.
            (Some(a), Some(b)) => a == b,
            _ => false,
        };
        if left.size != right.size || !same_etag {
            return MatchResult::Astrisk;
        }
        MatchResult::Equal
    }
}

/// Format a 16-byte MD5 digest plus optional multipart part count (`-N`) into
/// `buf` as lowercase ASCII hex without heap allocation.
#[inline]
pub(crate) fn format_md5_etag<'a>(
    md5: &[u8; 16],
    etag_parts: u32,
    buf: &'a mut [u8; 43],
) -> &'a str {
    const HEX_PAIRS: [[u8; 2]; 256] = {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut table = [[0u8; 2]; 256];
        let mut i = 0;
        while i < 256 {
            table[i] = [HEX[i >> 4], HEX[i & 0x0f]];
            i += 1;
        }
        table
    };

    let mut pos = 0usize;
    for &byte in md5 {
        let pair = HEX_PAIRS[byte as usize];
        buf[pos] = pair[0];
        buf[pos + 1] = pair[1];
        pos += 2;
    }

    if etag_parts != 0 {
        buf[pos] = b'-';
        pos += 1;

        let mut parts = etag_parts;
        let mut digits = [0u8; 10];
        let mut digit_count = 0usize;
        while parts >= 10 {
            digits[digit_count] = b'0' + (parts % 10) as u8;
            parts /= 10;
            digit_count += 1;
        }
        digits[digit_count] = b'0' + parts as u8;
        digit_count += 1;

        for digit in digits[..digit_count].iter().rev() {
            buf[pos] = *digit;
            pos += 1;
        }
    }

    // SAFETY: every byte written above is ASCII hex (`0-9a-f`), `-`, or ASCII digit (`0-9`).
    unsafe { std::str::from_utf8_unchecked(&buf[..pos]) }
}

/// Milliseconds since the epoch as stored in `last_modified`. Timestamps
/// before 1970 (Go-based stores send the zero time `0001-01-01T00:00:00Z`)
/// clamp to 0 ("unknown") instead of wrapping around.
pub(crate) fn epoch_millis_u64(ms: i64) -> u64 {
    ms.max(0) as u64
}

// ── Storage classes ────────────────────────────────────────

/// StorageClass values S3 defines; their code is index + 1.
pub(crate) const KNOWN_STORAGE_CLASSES: [&str; 11] = [
    "STANDARD",
    "REDUCED_REDUNDANCY",
    "GLACIER",
    "STANDARD_IA",
    "ONEZONE_IA",
    "INTELLIGENT_TIERING",
    "DEEP_ARCHIVE",
    "OUTPOSTS",
    "GLACIER_IR",
    "SNOW",
    "EXPRESS_ONEZONE",
];

/// Pre-quoted JSON byte literals indexed by 1-byte `storage_class` code (`0` = `null`).
pub(crate) const KNOWN_STORAGE_CLASS_JSON: [&[u8]; 12] = [
    b"null",
    b"\"STANDARD\"",
    b"\"REDUCED_REDUNDANCY\"",
    b"\"GLACIER\"",
    b"\"STANDARD_IA\"",
    b"\"ONEZONE_IA\"",
    b"\"INTELLIGENT_TIERING\"",
    b"\"DEEP_ARCHIVE\"",
    b"\"OUTPOSTS\"",
    b"\"GLACIER_IR\"",
    b"\"SNOW\"",
    b"\"EXPRESS_ONEZONE\"",
];

/// Code for every class beyond the interning limit.
pub(crate) const OTHER_STORAGE_CLASS: u8 = u8::MAX;

/// Vendor storage classes seen in this process (codes after the known ones),
/// published via lock-free `ArcSwap` so hot-path reads take zero locks.
static EXTRA_STORAGE_CLASSES: std::sync::OnceLock<arc_swap::ArcSwap<Vec<Arc<str>>>> =
    std::sync::OnceLock::new();
static EXTRA_STORAGE_CLASSES_WRITE: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[inline]
fn extra_storage_classes_slot() -> &'static arc_swap::ArcSwap<Vec<Arc<str>>> {
    EXTRA_STORAGE_CLASSES.get_or_init(|| arc_swap::ArcSwap::from_pointee(Vec::new()))
}

/// Snapshot of extra vendor storage classes (codes starting at `KNOWN_STORAGE_CLASSES.len() + 1`).
pub(crate) fn extra_storage_classes_snapshot() -> Arc<Vec<Arc<str>>> {
    extra_storage_classes_slot().load_full()
}

/// The one-byte code of a StorageClass name (0: none).
#[inline]
pub fn storage_class_code(name: &str) -> u8 {
    match name {
        "" => 0,
        "STANDARD" => 1,
        "REDUCED_REDUNDANCY" => 2,
        "GLACIER" => 3,
        "STANDARD_IA" => 4,
        "ONEZONE_IA" => 5,
        "INTELLIGENT_TIERING" => 6,
        "DEEP_ARCHIVE" => 7,
        "OUTPOSTS" => 8,
        "GLACIER_IR" => 9,
        "SNOW" => 10,
        "EXPRESS_ONEZONE" => 11,
        _ => storage_class_code_extra(name),
    }
}

#[cold]
fn storage_class_code_extra(name: &str) -> u8 {
    let base = KNOWN_STORAGE_CLASSES.len() + 1;
    let slot = extra_storage_classes_slot();
    {
        let cur = slot.load();
        if let Some(i) = cur.iter().position(|k| k.as_ref() == name) {
            return (base + i) as u8;
        }
    }
    let _write_guard = EXTRA_STORAGE_CLASSES_WRITE
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let cur = slot.load();
    if let Some(i) = cur.iter().position(|k| k.as_ref() == name) {
        return (base + i) as u8;
    }
    if base + cur.len() >= OTHER_STORAGE_CLASS as usize {
        return OTHER_STORAGE_CLASS;
    }
    let mut next = (**cur).clone();
    next.push(Arc::<str>::from(name));
    let code = (base + next.len() - 1) as u8;
    slot.store(Arc::new(next));
    code
}

/// The StorageClass name of a code (`None` for 0). Zero-allocation `Cow::Borrowed`
/// for all 11 standard AWS storage classes and `"OTHER"`.
pub fn storage_class_name(code: u8) -> Option<std::borrow::Cow<'static, str>> {
    match code {
        0 => None,
        OTHER_STORAGE_CLASS => Some(std::borrow::Cow::Borrowed("OTHER")),
        c if (c as usize) <= KNOWN_STORAGE_CLASSES.len() => Some(std::borrow::Cow::Borrowed(
            KNOWN_STORAGE_CLASSES[c as usize - 1],
        )),
        c => extra_storage_classes_slot()
            .load()
            .get(c as usize - KNOWN_STORAGE_CLASSES.len() - 1)
            .map(|s| std::borrow::Cow::Owned(s.to_string())),
    }
}

/// Parsed S3 ETag separating valid MD5 digests (including an all-zero 32-hex
/// digest `00000000000000000000000000000000`) from absent or non-MD5 ETags.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct ParsedEtag {
    pub md5: [u8; 16],
    pub parts: u32,
    pub has_md5: bool,
    pub other: Option<String>,
}

/// Parse an ETag as an endpoint sends it. Surrounding quotes are optional.
/// `<32 hex>` or `<32 hex>-<parts>` decodes into MD5 bytes and a part count;
/// anything else non-empty is kept verbatim (another vendor's format, which
/// diff compares as text); empty is "not available". Decoding goes through a
/// scratch buffer: decoding in place left a partial digest that two
/// different malformed ETags could share — and diff then called them equal.
pub(crate) fn parse_etag(text: &str) -> ParsedEtag {
    let inner = text
        .strip_prefix('"')
        .and_then(|t| t.strip_suffix('"'))
        .unwrap_or(text);
    if let Some((md5, parts)) = parse_etag_inner(inner.as_bytes()) {
        return ParsedEtag {
            md5,
            parts,
            has_md5: true,
            other: None,
        };
    }
    ParsedEtag {
        md5: [0u8; 16],
        parts: 0,
        has_md5: false,
        other: (!inner.is_empty()).then(|| inner.to_string()),
    }
}

/// The MD5 reading of an unquoted ETag: `<32 hex>` or `<32 hex>-<parts>`
/// (with canonical decimal `1 <= parts <= u16::MAX`, no leading zeros), else `None`.
pub(crate) fn parse_etag_inner(inner: &[u8]) -> Option<([u8; 16], u32)> {
    let mut md5 = [0u8; 16];
    if inner.len() == 32 {
        if decode_hex16(inner, &mut md5) {
            return Some((md5, 0));
        }
    } else if inner.len() >= 34 && inner[32] == b'-' {
        let part_bytes = &inner[33..];
        // Reject leading zeros (so `"-01"` is never treated equal to `"-1"` or
        // silently rewritten) and require `u16` range so XML and `ObjectPage::push`
        // agree identically on huge non-standard part counts (`etag_other`).
        let parts = (!part_bytes.is_empty()
            && part_bytes[0] != b'0'
            && part_bytes.iter().all(u8::is_ascii_digit))
        .then(|| std::str::from_utf8(part_bytes).ok())
        .flatten()
        .and_then(|p| p.parse::<u16>().ok())
        .map(u32::from);
        if let Some(parts) = parts
            && decode_hex16(&inner[..32], &mut md5)
        {
            return Some((md5, parts));
        }
    }
    None
}

/// Hex digit value, or 0xFF for anything `hex::decode_to_slice` rejects
/// (it accepts `0-9`, `a-f` and `A-F`).
const HEX_VALUE: [u8; 256] = {
    let mut t = [0xFFu8; 256];
    let mut i = 0;
    while i < 10 {
        t[b'0' as usize + i] = i as u8;
        i += 1;
    }
    let mut i = 0;
    while i < 6 {
        t[b'a' as usize + i] = 10 + i as u8;
        t[b'A' as usize + i] = 10 + i as u8;
        i += 1;
    }
    t
};

/// Decode 32 hex digits into `out`; `false` (with `out` unspecified) on any
/// non-hex byte. Table-driven and branch-free per digit: the `hex` crate's
/// per-character match was ~20% of the fast list parser's time on random
/// (unpredictable digit/letter) MD5s.
#[inline]
fn decode_hex16(hex: &[u8], out: &mut [u8; 16]) -> bool {
    let Ok(hex) = <&[u8; 32]>::try_from(hex) else {
        return false;
    };
    let mut bad = 0u8;
    for (i, byte) in out.iter_mut().enumerate() {
        let hi = HEX_VALUE[hex[2 * i] as usize];
        let lo = HEX_VALUE[hex[2 * i + 1] as usize];
        bad |= hi | lo;
        *byte = (hi << 4) | (lo & 0x0F);
    }
    bad & 0xF0 == 0
}

#[cfg(test)]
impl From<&aws_sdk_s3::types::Object> for ObjectProps {
    fn from(item: &aws_sdk_s3::types::Object) -> Self {
        // The value is whatever the endpoint sent: `parse_etag` only ever
        // slices it as bytes, so a multi-byte character cannot panic it.
        let parsed = item.e_tag().map_or_else(ParsedEtag::default, parse_etag);
        let extra = parsed.other.map(|etag_other| {
            Box::new(ObjectExtra {
                etag_other: Some(etag_other),
                version_id: None,
            })
        });
        let mut checksum_mask = 0u8;
        for alg in item.checksum_algorithm() {
            let bit = checksum_algorithm_bit(alg.as_str());
            if bit == 0 {
                checksum_mask = 0;
                break;
            }
            checksum_mask |= bit;
        }
        let mut flags = OBJECT_PROPS_FLAG_S3_GP_BUCKET;
        if parsed.has_md5 && parsed.parts == 0 && u128::from_ne_bytes(parsed.md5) == 0 {
            flags |= OBJECT_PROPS_FLAG_ZERO_MD5;
        }
        Self {
            flags,
            status: OBJECT_PROPS_STATUS_OPEN,
            storage_class: item
                .storage_class()
                .map_or(0, |c| storage_class_code(c.as_str())),
            vflags: checksum_mask,
            etag_parts: parsed.parts,
            last_modified: item
                .last_modified()
                .and_then(|x| x.to_millis().ok())
                .map_or(0, epoch_millis_u64),
            size: item.size().map_or(0, |x| x.max(0) as u64),
            etag_md5: parsed.md5,
            extra,
        }
    }
}

// ── GlobalState ────────────────────────────────────────────

const TASK_STATUS_BIT_LEFT: usize = 0x1;
const TASK_STATUS_BIT_RIGHT: usize = 0x2;
const TASK_STATUS_BIT_DATA_MAP: usize = 0x4;
const TASK_STATUS_BIT_MON: usize = 0x8;

struct RunState {
    state: AtomicUsize,
    quit: Arc<AtomicBool>,
    tracker: Arc<HttpStatusCodeTracker>,
    task_next_stream_timeout_count: AtomicUsize,
    /// Segments the run listed (startup partitions and split children).
    segments_started: AtomicUsize,
    s3_client_timeout_count: AtomicUsize,
    s3_client_generic_error_count: AtomicUsize,
    /// Responses the endpoint rejected for rate — `SlowDown`,
    /// `TooManyRequests`, `ThrottlingException`.
    throttled_count: AtomicUsize,
    fatal_error_count: AtomicUsize,
    /// The first listing error that ended the run: typed `ErrorKind` + one-line summary.
    first_fatal_error: Mutex<Option<(crate::error::ErrorKind, String)>>,
    /// The first output failure's description, for the manifest and stderr.
    first_output_error: Mutex<Option<String>>,
    /// Signalled whenever a task completes or the run quits.
    state_notify: tokio::sync::Notify,
    /// Woken (all waiters) when the run is asked to stop.
    quit_notify: Arc<tokio::sync::Notify>,
    output_error_count: AtomicUsize,
    /// What the data map wrote, published when it finalizes.
    data: Mutex<DataSummary>,
    /// A diff merge consumed both sides to the end and wrote its outputs.
    diff_merge_complete: AtomicBool,
    /// A list run flushed and closed all output parts without discarding any.
    list_output_complete: AtomicBool,
    /// An endpoint has answered a listing request (with any status).
    answered: AtomicBool,
}

#[derive(Clone)]
pub struct GlobalState {
    inner: Arc<RunState>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct PrefixMetric {
    pub prefix: String,
    pub objects: usize,
    pub bytes: u64,
}

/// One entry of the error-response status histogram.  Only error responses
/// reach the tracker, so an empty histogram means the run saw none.
#[derive(Debug, Clone, Default, Serialize)]
pub struct HttpStatusMetric {
    pub status: u16,
    pub count: usize,
}

/// One Parquet part file a run wrote (as a temp file; the app commits it).
#[derive(Debug, Clone, Default, Serialize)]
pub struct OutputPart {
    pub index: usize,
    pub rows: usize,
}

/// Classification counts of a diff.
#[derive(Debug, Clone, Default, Serialize)]
pub struct DiffCounts {
    pub left_only: usize,
    pub right_only: usize,
    pub changed: usize,
    pub equal: usize,
    /// `--compare checksum`: pairs whose ETags differed but whose stored
    /// checksums proved them equal (included in `equal`).
    pub verified_equal: usize,
    /// `--compare checksum`: changed pairs the checksums could not settle
    /// (no comparable checksum, or the HeadObject failed).
    pub unverified: usize,
}

/// How a diff decides that a key present on both sides changed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CompareMode {
    /// Size and ETag (the default).
    #[default]
    Etag,
    /// Size only.
    Size,
    /// Size and ETag, then the stored checksums for pairs whose sizes match
    /// but whose ETags differ (multipart or SSE copies of the same bytes).
    Checksum,
}

/// What the data map saw and wrote.
#[derive(Debug, Clone, Default)]
pub struct DataSummary {
    /// Object rows (folder rows excluded).
    pub objects: usize,
    /// CommonPrefix ("folder") rows of a `--delimiter` listing.
    pub folders: usize,
    /// Sum of object sizes.
    pub bytes: u64,
    /// Rows written to the output (Parquet or NDJSON).
    pub rows_written: usize,
    pub top_prefixes: Vec<PrefixMetric>,
    /// Parquet parts written, in index order.
    pub parts: Vec<OutputPart>,
    pub diff: Option<DiffCounts>,
}

#[derive(Debug, Clone, Default)]
pub struct RunMetricsSnapshot {
    pub fatal_errors: usize,
    pub output_errors: usize,
    pub stream_timeouts: usize,
    pub s3_client_timeouts: usize,
    pub s3_client_generic_errors: usize,
    /// Rate-limited responses, and the error-status histogram they came from.
    /// A run that spent most of its wall clock being throttled and retried
    /// used to be indistinguishable in the manifest from a clean one — the
    /// numbers existed but only ever reached the heartbeat log, which needs
    /// `--log` and is not machine-readable.
    pub throttled_responses: usize,
    pub http_error_statuses: Vec<HttpStatusMetric>,
    pub data: DataSummary,
}

impl GlobalState {
    pub fn new(quit: Arc<AtomicBool>) -> Self {
        Self {
            inner: Arc::new(RunState {
                state: AtomicUsize::new(0),
                quit,
                tracker: Arc::new(HttpStatusCodeTracker::new()),
                task_next_stream_timeout_count: AtomicUsize::new(0),
                segments_started: AtomicUsize::new(0),
                s3_client_timeout_count: AtomicUsize::new(0),
                s3_client_generic_error_count: AtomicUsize::new(0),
                throttled_count: AtomicUsize::new(0),
                fatal_error_count: AtomicUsize::new(0),
                first_fatal_error: Mutex::new(None),
                first_output_error: Mutex::new(None),
                state_notify: tokio::sync::Notify::new(),
                quit_notify: Arc::new(tokio::sync::Notify::new()),
                output_error_count: AtomicUsize::new(0),
                data: Mutex::new(DataSummary::default()),
                diff_merge_complete: AtomicBool::new(false),
                list_output_complete: AtomicBool::new(false),
                answered: AtomicBool::new(false),
            }),
        }
    }

    /// Shared quit flag handle (e.g. for `S3Output` to abort in-flight uploads on Ctrl-C).
    pub fn quit_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.inner.quit)
    }

    /// Shared quit notification woken when `quit()` is called.
    pub fn quit_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.inner.quit_notify)
    }

    /// Wait until any task state changes (completion or quit).
    pub async fn state_changed(&self) {
        self.inner.state_notify.notified().await;
    }

    pub fn inc_segments_started(&self) {
        self.inner.segments_started.fetch_add(1, Ordering::Relaxed);
    }
    pub fn segments_started(&self) -> usize {
        self.inner.segments_started.load(Ordering::Relaxed)
    }
    pub fn inc_task_next_stream_timeout(&self) {
        self.inner
            .task_next_stream_timeout_count
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn read_task_next_stream_timeout(&self) -> usize {
        self.inner
            .task_next_stream_timeout_count
            .load(Ordering::Relaxed)
    }
    pub fn inc_s3_client_timeout(&self) {
        self.inner
            .s3_client_timeout_count
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn read_s3_client_timeout(&self) -> usize {
        self.inner.s3_client_timeout_count.load(Ordering::Relaxed)
    }
    pub fn inc_s3_client_generic_error(&self) {
        self.inner
            .s3_client_generic_error_count
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn read_s3_client_generic_error(&self) -> usize {
        self.inner
            .s3_client_generic_error_count
            .load(Ordering::Relaxed)
    }
    pub fn inc_throttled(&self) {
        self.inner.throttled_count.fetch_add(1, Ordering::Relaxed);
    }
    pub fn read_throttled(&self) -> usize {
        self.inner.throttled_count.load(Ordering::Relaxed)
    }
    /// An endpoint answered a request.
    pub fn mark_answered(&self) {
        self.inner.answered.store(true, Ordering::Relaxed);
    }

    /// Whether an endpoint has answered a request yet.
    pub fn has_answered(&self) -> bool {
        self.inner.answered.load(Ordering::Relaxed)
    }

    pub fn inc_fatal_error(&self) {
        self.inner.fatal_error_count.fetch_add(1, Ordering::Relaxed);
    }
    /// Count a fatal listing error with a typed [`crate::error::ErrorKind`]
    /// and keep the first one's description.
    pub fn record_fatal_kind(&self, kind: crate::error::ErrorKind, summary: String) {
        self.inc_fatal_error();
        let mut first = self.inner.first_fatal_error.lock().unwrap();
        if first.is_none() {
            *first = Some((kind, summary));
        }
    }
    /// Log an output failure and keep the first one's description. Does not
    /// count it: callers already decide when a failure is an output error.
    pub fn note_output_error(&self, message: String) {
        log::error!("{}", message);
        let mut first = self.inner.first_output_error.lock().unwrap();
        if first.is_none() {
            *first = Some(message);
        }
    }
    pub fn first_output_error(&self) -> Option<String> {
        self.inner.first_output_error.lock().unwrap().clone()
    }
    pub fn first_fatal_error_kind(&self) -> Option<(crate::error::ErrorKind, String)> {
        self.inner.first_fatal_error.lock().unwrap().clone()
    }
    pub fn read_fatal_error(&self) -> usize {
        self.inner.fatal_error_count.load(Ordering::Relaxed)
    }
    pub fn inc_output_error(&self) {
        self.inner
            .output_error_count
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn read_output_error(&self) -> usize {
        self.inner.output_error_count.load(Ordering::Relaxed)
    }
    /// Publish what the data map saw and wrote.
    pub fn record_data(&self, summary: DataSummary) {
        *self.inner.data.lock().unwrap() = summary;
    }
    pub fn metrics_snapshot(&self) -> RunMetricsSnapshot {
        RunMetricsSnapshot {
            fatal_errors: self.read_fatal_error(),
            output_errors: self.read_output_error(),
            stream_timeouts: self.read_task_next_stream_timeout(),
            throttled_responses: self.read_throttled(),
            http_error_statuses: self
                .inner
                .tracker
                .snapshot()
                .into_iter()
                .map(|(status, count)| HttpStatusMetric { status, count })
                .collect(),
            s3_client_timeouts: self.read_s3_client_timeout(),
            s3_client_generic_errors: self.read_s3_client_generic_error(),
            data: self.inner.data.lock().unwrap().clone(),
        }
    }
    pub fn get_tracker(&self) -> Arc<HttpStatusCodeTracker> {
        Arc::clone(&self.inner.tracker)
    }

    fn start(&self, mask: usize) {
        self.inner.state.fetch_or(mask, Ordering::SeqCst);
    }
    fn complete(&self, mask: usize) {
        self.inner.state.fetch_and(!mask, Ordering::SeqCst);
        self.inner.state_notify.notify_one();
    }
    pub fn is_running(&self, mask: usize) -> bool {
        self.inner.state.load(Ordering::SeqCst) & mask != 0
    }
    /// Ask every task to stop. Safe to call from any thread, including a
    /// signal handler.
    pub fn quit(&self) {
        self.inner.quit.store(true, Ordering::SeqCst);
        self.inner.state_notify.notify_one();
        self.inner.quit_notify.notify_waiters();
    }

    /// Resolves once the run has been asked to stop: an await, not a poll.
    pub async fn quit_signalled(&self) {
        loop {
            let notified = self.inner.quit_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_quit() {
                return;
            }
            notified.await;
        }
    }
    pub fn is_quit(&self) -> bool {
        self.inner.quit.load(Ordering::SeqCst)
    }
    pub fn set_diff_merge_complete(&self) {
        self.inner.diff_merge_complete.store(true, Ordering::SeqCst);
    }
    pub fn diff_merge_complete(&self) -> bool {
        self.inner.diff_merge_complete.load(Ordering::SeqCst)
    }
    pub fn set_list_output_complete(&self) {
        self.inner
            .list_output_complete
            .store(true, Ordering::SeqCst);
    }
    pub fn list_output_complete(&self) -> bool {
        self.inner.list_output_complete.load(Ordering::SeqCst)
    }

    pub fn list_task_start(&self, dir: u8) {
        match dir {
            S3_TASK_CONTEXT_DIR_LEFT | S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE => {
                self.start(TASK_STATUS_BIT_LEFT)
            }
            S3_TASK_CONTEXT_DIR_RIGHT | S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE => {
                self.start(TASK_STATUS_BIT_RIGHT)
            }
            _ => log::error!("list_task_start: unknown dir {}", dir),
        }
    }
    pub fn list_task_complete(&self, dir: u8) {
        match dir {
            S3_TASK_CONTEXT_DIR_LEFT | S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE => {
                self.complete(TASK_STATUS_BIT_LEFT)
            }
            S3_TASK_CONTEXT_DIR_RIGHT | S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE => {
                self.complete(TASK_STATUS_BIT_RIGHT)
            }
            _ => log::error!("list_task_complete: unknown dir {}", dir),
        }
    }
    pub fn list_task_is_running(&self, dir: u8) -> bool {
        match dir {
            S3_TASK_CONTEXT_DIR_LEFT | S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE => {
                self.is_running(TASK_STATUS_BIT_LEFT)
            }
            S3_TASK_CONTEXT_DIR_RIGHT | S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE => {
                self.is_running(TASK_STATUS_BIT_RIGHT)
            }
            _ => false,
        }
    }
    pub fn all_list_tasks_is_running(&self) -> bool {
        self.is_running(TASK_STATUS_BIT_LEFT | TASK_STATUS_BIT_RIGHT)
    }
    pub fn data_map_task_start(&self) {
        self.start(TASK_STATUS_BIT_DATA_MAP);
    }
    pub fn data_map_task_complete(&self) {
        self.complete(TASK_STATUS_BIT_DATA_MAP);
    }
    pub fn mon_task_start(&self) {
        self.start(TASK_STATUS_BIT_MON);
    }
    pub fn mon_task_complete(&self) {
        self.complete(TASK_STATUS_BIT_MON);
    }
}

/// Build a direct S3 client from shared run state plus per-side overrides.
pub fn build_s3_client(
    shared: &crate::s3::S3Shared,
    bucket: &str,
    region: Option<&str>,
    endpoint: Option<&str>,
    force_path_style: bool,
) -> crate::s3::S3Client {
    crate::s3::S3Client::new(shared, bucket, region, endpoint, force_path_style)
        .expect("validated bucket and endpoint")
}

// ── S3TaskContext ──────────────────────────────────────────

#[derive(Clone)]
pub struct S3TaskContext {
    pub s3_bucket_name: String,
    pub s3_client: crate::s3::S3Client,
    pub data_map_channel: mpsc::Sender<ObjectPage>,
    pub dir: u8,
    pub g_state: GlobalState,
    // Trace / S3-compat observability
    pub trace_writer: Option<Arc<dyn S3TraceWriter>>,
    pub endpoint_url: String,
    pub region: Option<String>,
    pub addressing_style: String,
    pub delimiter: Option<String>,
    pub max_keys: Option<i32>,
    /// List every version (ListObjectVersions) instead of current objects.
    pub versions: bool,
    /// Stats-only listing (`list` without `-o`): skip parsing metadata fields
    /// unused by summary metrics.
    pub summary_only: bool,
    pub max_attempts: u32,
    /// Seed for the pause between consecutive retries of one segment.
    pub initial_backoff_secs: u64,
    pub operation_timeout_secs: u64,
    /// Filled by the list reactor as it exits: the key ranges left unwritten,
    /// for the checkpoint a graceful interrupt saves.
    pub resume_progress: Arc<Mutex<Option<crate::checkpoint::ResumeProgress>>>,
    /// This side's request window: every page and probe takes a slot.
    pub window: Arc<crate::window::Window>,
}

/// What `S3TaskContext::new` builds a list side's context from.
pub struct TaskContextParams<'a> {
    pub bucket: &'a str,
    pub region: Option<&'a str>,
    pub endpoint: Option<&'a str>,
    pub force_path_style: bool,
    pub shared: &'a crate::s3::S3Shared,
    pub s3_config: &'a S3Config,
    pub data_map_channel: mpsc::Sender<ObjectPage>,
    pub dir: u8,
    pub g_state: GlobalState,
    pub trace_writer: Option<Arc<dyn S3TraceWriter>>,
    pub addressing_style: &'a str,
    pub delimiter: Option<&'a str>,
    pub max_keys: Option<i32>,
    pub versions: bool,
    pub window: Arc<crate::window::Window>,
}

impl S3TaskContext {
    pub async fn load_s3_shared(s3_config: &S3Config) -> crate::s3::S3Shared {
        Self::load_s3_shared_with_region(s3_config, None).await
    }

    pub async fn load_s3_shared_with_region(
        s3_config: &S3Config,
        region_hint: Option<&str>,
    ) -> crate::s3::S3Shared {
        crate::s3::S3Shared::from_env_with_region(
            std::time::Duration::from_secs(s3_config.connect_timeout_secs),
            region_hint,
        )
        .await
    }

    pub fn new(p: TaskContextParams<'_>) -> Self {
        let s3_client =
            build_s3_client(p.shared, p.bucket, p.region, p.endpoint, p.force_path_style);

        Self {
            s3_bucket_name: p.bucket.to_string(),
            s3_client,
            data_map_channel: p.data_map_channel,
            dir: p.dir,
            g_state: p.g_state,
            trace_writer: p.trace_writer,
            endpoint_url: crate::redact::redact_uri_strict(
                p.endpoint.unwrap_or("https://s3.amazonaws.com"),
            ),
            region: p.region.map(str::to_string),
            addressing_style: p.addressing_style.to_string(),
            delimiter: p.delimiter.map(str::to_string),
            max_keys: p.max_keys,
            versions: p.versions,
            summary_only: false,
            max_attempts: p.s3_config.max_attempts.max(1),
            initial_backoff_secs: p.s3_config.initial_backoff_secs,
            operation_timeout_secs: p.s3_config.operation_timeout_secs.max(1),
            resume_progress: Arc::new(Mutex::new(None)),
            window: p.window,
        }
    }

    pub fn get_tracker(&self) -> Arc<HttpStatusCodeTracker> {
        self.g_state.get_tracker()
    }
    pub fn start(&self) {
        self.g_state.list_task_start(self.dir);
    }
    pub fn complete(&self) {
        self.g_state.list_task_complete(self.dir);
    }
    pub fn is_running(&self) -> bool {
        self.g_state.list_task_is_running(self.dir)
    }
    pub fn is_quit(&self) -> bool {
        self.g_state.is_quit()
    }
}

// ── DataMapContext ─────────────────────────────────────────

pub struct DataMapContext {
    pub data_map_channel: mpsc::Receiver<ObjectPage>,
    pub g_state: GlobalState,
}

impl DataMapContext {
    pub fn new(data_map_channel: mpsc::Receiver<ObjectPage>, g_state: GlobalState) -> Self {
        Self {
            data_map_channel,
            g_state,
        }
    }
    pub fn start(&self) {
        self.g_state.data_map_task_start();
    }
    pub fn complete(&self) {
        self.g_state.data_map_task_complete();
    }
    pub fn quit(&self) {
        self.g_state.quit();
    }
    pub fn is_quit(&self) -> bool {
        self.g_state.is_quit()
    }
    pub fn all_list_tasks_is_running(&self) -> bool {
        self.g_state.all_list_tasks_is_running()
    }
}

// ── MonContext ─────────────────────────────────────────────

pub struct MonContext {
    pub g_state: GlobalState,
}

impl MonContext {
    pub fn new(g_state: GlobalState) -> Self {
        Self { g_state }
    }
    pub fn get_tracker(&self) -> Arc<HttpStatusCodeTracker> {
        self.g_state.get_tracker()
    }
    pub fn start(&self) {
        self.g_state.mon_task_start();
    }
    pub fn complete(&self) {
        self.g_state.mon_task_complete();
    }
    pub fn is_quit(&self) -> bool {
        self.g_state.is_quit()
    }
}

// ── KeySpace hints ─────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct KeySpacePair {
    pub index: usize,
    pub start: String,
    pub end: Option<String>,
    /// Optional exact leaf prefix scope (when set, the segment queries S3 with
    /// `prefix = p` so S3 stops with `IsTruncated = false` at zero overshoot).
    pub prefix: Option<String>,
    /// `true` when `end` is exclusive (`k < end`), used when the following
    /// segment is an exact leaf-prefix segment starting inclusively at `end`.
    pub end_exclusive: bool,
}

impl KeySpacePair {
    pub fn new(index: usize, start: String, end: String) -> Self {
        let e = if end.is_empty() { None } else { Some(end) };
        Self {
            index,
            start,
            end: e,
            prefix: None,
            end_exclusive: false,
        }
    }
}

pub struct KeySpaceHints {
    inner: VecDeque<KeySpacePair>,
    inflight: HashMap<usize, KeySpacePair>,
    done: Vec<KeySpacePair>,
}

impl KeySpaceHints {
    pub fn new_from(hints: &[String]) -> Self {
        let v = Self::pairs_from_boundaries(hints);
        Self {
            inner: v,
            inflight: HashMap::new(),
            done: Vec::new(),
        }
    }

    /// Segments for exactly the given ranges — a resume from a checkpoint
    /// that recorded the unwritten key space.
    pub fn from_ranges(ranges: &[crate::checkpoint::ResumeRange]) -> Self {
        let inner = ranges
            .iter()
            .enumerate()
            .map(|(index, range)| KeySpacePair {
                index,
                start: range.start_after.clone(),
                end: range.end.clone().filter(|end| !end.is_empty()),
                prefix: range.prefix.clone().filter(|p| !p.is_empty()),
                end_exclusive: range.end_exclusive,
            })
            .collect();
        Self {
            inner,
            inflight: HashMap::new(),
            done: Vec::new(),
        }
    }

    fn pairs_from_boundaries(hints: &[String]) -> VecDeque<KeySpacePair> {
        let mut v = VecDeque::new();
        if hints.is_empty() {
            // No hints → single segment covering everything.
            v.push_back(KeySpacePair::new(0, String::new(), String::new()));
            return v;
        }

        let mut start = String::new();
        for (i, key) in hints.iter().enumerate() {
            v.push_back(KeySpacePair::new(i, start.clone(), key.clone()));
            start = key.clone();
        }
        v.push_back(KeySpacePair::new(hints.len(), start, String::new()));
        v
    }

    pub fn next(&mut self) -> Option<KeySpacePair> {
        if let Some(pair) = self.inner.pop_front() {
            self.inflight.insert(pair.index, pair.clone());
            return Some(pair);
        }
        None
    }

    pub fn finish(&mut self, index: usize) {
        if let Some(pair) = self.inflight.remove(&index) {
            self.done.push(pair);
            return;
        }
        log::warn!("KeySpaceHints::finish: index {} not in inflight", index);
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub fn done_count(&self) -> usize {
        self.done.len()
    }
    pub fn total_count(&self) -> usize {
        self.done.len() + self.inflight.len() + self.inner.len()
    }

    /// One past the highest segment index this set holds.  After a resume the
    /// set holds only the unfinished segments, which keep their original
    /// indices, so `total_count()` can be *below* an index still in flight —
    /// anything minting fresh indices (runtime-split children) must start here.
    pub fn index_end(&self) -> usize {
        self.inner
            .iter()
            .map(|p| p.index)
            .chain(self.inflight.keys().copied())
            .chain(self.done.iter().map(|p| p.index))
            .max()
            .map_or(0, |max| max + 1)
    }

    /// Iterate over all not-yet-started hint ranges in queue order.
    pub fn iter_remaining(&self) -> impl Iterator<Item = &KeySpacePair> {
        self.inner.iter()
    }
}

// ── Tests ──────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_classes_roundtrip_including_vendor_names() {
        assert_eq!(storage_class_code(""), 0);
        assert_eq!(storage_class_name(0), None);
        for name in ["STANDARD", "GLACIER_IR", "EXPRESS_ONEZONE"] {
            assert_eq!(
                storage_class_name(storage_class_code(name)).as_deref(),
                Some(name)
            );
        }
        let vendor = storage_class_code("ARCHIVE_COLD_X");
        assert!(vendor as usize > KNOWN_STORAGE_CLASSES.len());
        assert_eq!(storage_class_code("ARCHIVE_COLD_X"), vendor);
        assert_eq!(
            storage_class_name(vendor).as_deref(),
            Some("ARCHIVE_COLD_X")
        );
    }

    #[test]
    fn object_conversion_keeps_millis_and_storage_class() {
        let object = aws_sdk_s3::types::Object::builder()
            .key("k")
            .last_modified(aws_sdk_s3::primitives::DateTime::from_millis(
                1_767_225_600_123,
            ))
            .storage_class(aws_sdk_s3::types::ObjectStorageClass::StandardIa)
            .build();
        let props = ObjectProps::from(&object);
        assert_eq!(props.last_modified_millis(), 1_767_225_600_123);
        assert_eq!(props.storage_class_name().as_deref(), Some("STANDARD_IA"));
    }

    #[test]
    fn decode_hex16_matches_the_hex_crate_for_every_byte_at_every_position() {
        let base = *b"0123456789abcdefABCDEF0123456789";
        for pos in 0..32 {
            for byte in 0..=255u8 {
                let mut input = base;
                input[pos] = byte;
                let mut ours = [0u8; 16];
                let mut theirs = [0u8; 16];
                let ok = decode_hex16(&input, &mut ours);
                let expected = hex::decode_to_slice(input, &mut theirs).is_ok();
                assert_eq!(ok, expected, "pos {pos} byte {byte:#x}");
                if ok {
                    assert_eq!(ours, theirs, "pos {pos} byte {byte:#x}");
                }
            }
        }
        assert!(!decode_hex16(b"0123", &mut [0u8; 16]));
    }

    #[test]
    fn test_object_key_top_level() {
        let key = ObjectKey::from("test.jpg");
        let (prefix, name) = key.decode();
        assert_eq!(prefix, "/");
        assert_eq!(key.prefix(), "");
        assert_eq!(name, "test.jpg");
        let rebuilt = ObjectKey::encode(&prefix, &name);
        assert_eq!(rebuilt.as_str(), "test.jpg");
    }

    #[test]
    fn test_object_key_nested() {
        let key = ObjectKey::from("a/b/c/test.jpg");
        let (prefix, name) = key.decode();
        assert_eq!(prefix, "a/b/c");
        assert_eq!(key.prefix(), "a/b/c/");
        assert_eq!(name, "test.jpg");
        let rebuilt = ObjectKey::encode(&prefix, &name);
        assert_eq!(rebuilt.as_str(), "a/b/c/test.jpg");
    }

    #[test]
    fn test_object_key_prefix_is_unambiguous() {
        let prefixes: Vec<String> = ["x", "/x", "//x", "a/x", "a//x"]
            .iter()
            .map(|raw| ObjectKey::from(*raw).prefix().to_string())
            .collect();
        assert_eq!(prefixes, vec!["", "/", "//", "a/", "a//"]);
    }

    #[test]
    fn test_object_key_into_decoded_matches_decode() {
        for raw in ["test.jpg", "a/b/c/test.jpg", "dir/", "a//b", "/leading"] {
            let key = ObjectKey::from(raw);
            assert_eq!(key.decode(), ObjectKey::from(raw).into_decoded(), "{raw}");
        }
    }

    #[test]
    fn test_key_space_hints_empty() {
        let hints = KeySpaceHints::new_from(&[]);
        assert_eq!(hints.total_count(), 1);
    }

    #[test]
    fn test_key_space_hints_with_boundaries() {
        let boundaries = vec!["b/".to_string(), "d/".to_string()];
        let mut hints = KeySpaceHints::new_from(&boundaries);
        assert_eq!(hints.total_count(), 3); // ""→b/, b/→d/, d/→""
        assert_eq!(hints.index_end(), 3);

        let p0 = hints.next().unwrap();
        assert_eq!(p0.start, "");
        assert_eq!(p0.end.as_deref(), Some("b/"));

        let p1 = hints.next().unwrap();
        assert_eq!(p1.start, "b/");
        assert_eq!(p1.end.as_deref(), Some("d/"));

        let p2 = hints.next().unwrap();
        assert_eq!(p2.start, "d/");
        assert_eq!(p2.end, None);

        assert!(hints.next().is_none());
    }

    #[test]
    fn test_key_space_hints_start_after_clean() {
        // Verify that generated start_after values are the exact boundary
        // strings — no leading whitespace, no quotes, no trailing commas.
        let boundaries = vec![
            "alpha/".to_string(),
            "beta/file-05.txt".to_string(),
            "logs/file with spaces.log".to_string(),
            "logs/file+plus.log".to_string(),
            "中文/Unicode".to_string(),
        ];
        let mut hints = KeySpaceHints::new_from(&boundaries);

        // Segment 0: "" → "alpha/"
        let p0 = hints.next().unwrap();
        assert_eq!(p0.start, "");
        assert_eq!(p0.end.as_deref(), Some("alpha/"));

        // Segment 1: "alpha/" → "beta/file-05.txt"
        let p1 = hints.next().unwrap();
        assert_eq!(p1.start, "alpha/");
        assert_eq!(p1.end.as_deref(), Some("beta/file-05.txt"));

        // Segment 2: "beta/file-05.txt" → "logs/file with spaces.log"
        let p2 = hints.next().unwrap();
        assert_eq!(p2.start, "beta/file-05.txt");
        assert_eq!(p2.end.as_deref(), Some("logs/file with spaces.log"));

        // Segment 3: "logs/file with spaces.log" → "logs/file+plus.log"
        let p3 = hints.next().unwrap();
        assert_eq!(p3.start, "logs/file with spaces.log");
        assert_eq!(p3.end.as_deref(), Some("logs/file+plus.log"));

        // Segment 4: "logs/file+plus.log" → "中文/Unicode"
        let p4 = hints.next().unwrap();
        assert_eq!(p4.start, "logs/file+plus.log");
        assert_eq!(p4.end.as_deref(), Some("中文/Unicode"));

        // Segment 5: "中文/Unicode" → (none)
        let p5 = hints.next().unwrap();
        assert_eq!(p5.start, "中文/Unicode");
        assert_eq!(p5.end, None);

        assert!(hints.next().is_none());
    }

    #[test]
    fn test_key_space_hints_with_special_chars_preserved() {
        // Verify spaces, +, /, %, Chinese/Unicode are preserved.
        let boundaries = vec![
            "a b/key.log".to_string(),
            "a+b/key.log".to_string(),
            "a%b/key.log".to_string(),
            "中文/key.log".to_string(),
        ];
        let mut hints = KeySpaceHints::new_from(&boundaries);

        let p = hints.next().unwrap();
        assert_eq!(p.start, "");
        assert_eq!(p.end.as_deref(), Some("a b/key.log"));

        let p = hints.next().unwrap();
        assert_eq!(p.start, "a b/key.log");
        assert_eq!(p.end.as_deref(), Some("a+b/key.log"));

        let p = hints.next().unwrap();
        assert_eq!(p.start, "a+b/key.log");
        assert_eq!(p.end.as_deref(), Some("a%b/key.log"));

        let p = hints.next().unwrap();
        assert_eq!(p.start, "a%b/key.log");
        assert_eq!(p.end.as_deref(), Some("中文/key.log"));
    }

    #[test]
    fn test_classify_pair_equal() {
        let left = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE, 100, [0xab; 16]);
        let right = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE, 100, [0xab; 16]);
        assert_eq!(
            ObjectProps::classify_pair(&left, &right),
            MatchResult::Equal
        );
    }

    #[test]
    fn test_classify_pair_size_diff_is_astrisk() {
        let left = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE, 100, [0xab; 16]);
        let right = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE, 200, [0xab; 16]);
        assert_eq!(
            ObjectProps::classify_pair(&left, &right),
            MatchResult::Astrisk
        );
    }

    #[test]
    fn test_classify_pair_etag_not_avail_is_astrisk() {
        // Unavailable (all-zero) ETag on either side cannot verify equality.
        let avail = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE, 100, [0xab; 16]);
        let missing = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE, 100, [0; 16]);
        assert!(missing.is_etag_not_avail());
        assert_eq!(
            ObjectProps::classify_pair(&avail, &missing),
            MatchResult::Astrisk
        );
        assert_eq!(
            ObjectProps::classify_pair(&missing, &missing),
            MatchResult::Astrisk
        );
    }

    #[test]
    fn test_metrics_snapshot_reports_throttling() {
        let g = GlobalState::new(Arc::new(AtomicBool::new(false)));
        assert_eq!(g.metrics_snapshot().throttled_responses, 0);
        assert!(g.metrics_snapshot().http_error_statuses.is_empty());

        g.inc_throttled();
        g.inc_throttled();
        g.get_tracker().inc_sync(503);
        g.get_tracker().inc_sync(503);
        g.get_tracker().inc_sync(500);

        let snap = g.metrics_snapshot();
        assert_eq!(snap.throttled_responses, 2);
        assert_eq!(
            snap.http_error_statuses
                .iter()
                .map(|m| (m.status, m.count))
                .collect::<Vec<_>>(),
            vec![(500, 1), (503, 2)],
            "the histogram is the raw evidence behind the throttle count"
        );
    }

    #[test]
    fn test_classify_pair_etag_mismatch_is_astrisk() {
        let left = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE, 100, [0xab; 16]);
        let right = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE, 100, [0x42; 16]);
        assert_eq!(
            ObjectProps::classify_pair(&left, &right),
            MatchResult::Astrisk
        );
    }

    #[test]
    fn test_object_props_list_output_includes_open_list_object() {
        let props = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, 100, [1u8; 16]);
        assert!(props.include_in_list_output());
    }

    #[test]
    fn test_object_props_list_output_excludes_filter_out_status() {
        let mut props = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, 100, [1u8; 16]);
        props.status = OBJECT_PROPS_STATUS_FILTER_OUT;
        assert!(!props.include_in_list_output());
    }

    #[test]
    fn test_object_props_list_output_excludes_invalid_direction_state() {
        let mut props = ObjectProps::default();
        props.status = OBJECT_PROPS_STATUS_OPEN;
        assert!(!props.include_in_list_output());

        props.set_dir(S3_TASK_CONTEXT_DIR_LEFT | S3_TASK_CONTEXT_DIR_RIGHT);
        assert!(!props.include_in_list_output());
    }

    #[test]
    fn test_object_props_list_output_excludes_diff_mode() {
        let props = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE, 100, [1u8; 16]);
        assert!(!props.include_in_list_output());
    }

    /// Build the SDK object the listing path actually converts from, so these
    /// exercise the real `From` impl rather than a re-implementation of it.
    fn object_with_etag(etag: &str) -> aws_sdk_s3::types::Object {
        aws_sdk_s3::types::Object::builder()
            .key("k")
            .size(1)
            .e_tag(etag)
            .build()
    }

    #[test]
    fn test_malformed_etags_are_unavailable_not_partially_decoded() {
        // Different malformed values used to decode to the same partial
        // digest ("ab" then zeros) and compare equal in diff.
        // They are kept verbatim instead, and differ.
        let z = ObjectProps::from(&object_with_etag(&format!("\"ab{}\"", "Z".repeat(30))));
        let y = ObjectProps::from(&object_with_etag(&format!("\"ab{}\"", "Y".repeat(30))));
        assert_eq!(z.etag_md5, [0; 16]);
        assert_eq!(
            z.etag_other(),
            Some(format!("ab{}", "Z".repeat(30)).as_str())
        );
        assert_eq!(ObjectProps::classify_pair(&z, &y), MatchResult::Astrisk);
        // A bad part count is not a single-part ETag of the same digest.
        let digest = "d41d8cd98f00b204e9800998ecf8427e";
        let bad_parts = ObjectProps::from(&object_with_etag(&format!("\"{}-x1\"", digest)));
        assert_eq!(bad_parts.etag_md5, [0; 16]);
        assert_eq!(
            bad_parts.etag_other(),
            Some(format!("{}-x1", digest).as_str())
        );
    }

    #[test]
    fn test_pre_epoch_last_modified_clamps_to_zero() {
        let object = aws_sdk_s3::types::Object::builder()
            .key("k")
            .last_modified(aws_sdk_s3::primitives::DateTime::from_secs(-62_135_596_800))
            .build();
        assert_eq!(ObjectProps::from(&object).last_modified_millis(), 0);
    }

    #[test]
    fn test_etag_parses_single_part() {
        let props = ObjectProps::from(&object_with_etag("\"d41d8cd98f00b204e9800998ecf8427e\""));
        assert_eq!(props.etag_string(), "d41d8cd98f00b204e9800998ecf8427e");
        assert!(!props.is_etag_not_avail());
    }

    #[test]
    fn test_etag_parses_multipart() {
        let props = ObjectProps::from(&object_with_etag("\"d41d8cd98f00b204e9800998ecf8427e-37\""));
        assert_eq!(props.etag_string(), "d41d8cd98f00b204e9800998ecf8427e-37");
        assert_eq!(props.etag_parts, 37);
    }

    #[test]
    fn test_etag_parses_max_realistic_part_count() {
        // S3 caps multipart uploads at 10000 parts.
        let props = ObjectProps::from(&object_with_etag(
            "\"d41d8cd98f00b204e9800998ecf8427e-10000\"",
        ));
        assert_eq!(props.etag_parts, 10_000);
    }

    #[test]
    fn test_non_ascii_etag_does_not_panic() {
        // Regression: `&x[1..33]` panicked when byte 1 landed inside a
        // multi-byte character, and the panicking segment task used to be
        // swallowed by the reactor — one malformed ETag from an S3-compatible
        // endpoint silently dropped that segment's whole key range from the
        // output. The value must simply fail to parse.
        let etag = format!("\u{65e5}{}", "a".repeat(31)); // 34 bytes, byte 1 is mid-char
        assert_eq!(etag.len(), 34);
        let props = ObjectProps::from(&object_with_etag(&etag));
        assert_eq!(props.etag_other(), Some(etag.as_str()));
    }

    #[test]
    fn test_non_ascii_multipart_shaped_etag_does_not_panic() {
        // Same hazard on the multipart branch: byte 33 is a valid `-`, so the
        // length check passes, but the hex span and the part-count span are
        // both cut on byte indices.
        let etag = format!("\u{65e5}{}-\u{65e5}7\"", "a".repeat(30));
        assert_eq!(etag.as_bytes()[33], b'-');
        let props = ObjectProps::from(&object_with_etag(&etag));
        assert_eq!(props.etag_md5, [0; 16]);
        assert!(props.etag_other().is_some());
    }

    #[test]
    fn object_props_stays_compact() {
        // The listing moves millions of these through channels.
        assert_eq!(std::mem::size_of::<ObjectProps>(), 48);
    }

    #[test]
    fn test_etag_forms() {
        let digest = "d41d8cd98f00b204e9800998ecf8427e";
        // Quotes are optional: an unquoted MD5 is the same ETag.
        let quoted = ObjectProps::from(&object_with_etag(&format!("\"{}\"", digest)));
        let unquoted = ObjectProps::from(&object_with_etag(digest));
        assert_eq!(unquoted.etag(), quoted.etag());
        assert!(unquoted.etag_other().is_none());
        // Empty is unavailable, which diff reports as a difference.
        assert!(ObjectProps::from(&object_with_etag("\"\"")).is_etag_not_avail());
        assert!(ObjectProps::from(&object_with_etag("")).is_etag_not_avail());
        // Anything else is another vendor's format, kept verbatim.
        for (etag, kept) in [
            (
                "\"zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz\"",
                "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
            ),
            (
                "\"d41d8cd98f00b204e9800998ecf8427e-\"",
                "d41d8cd98f00b204e9800998ecf8427e-",
            ),
            ("W/\"abc\"", "W/\"abc\""),
        ] {
            let props = ObjectProps::from(&object_with_etag(etag));
            assert_eq!(props.etag_other(), Some(kept), "{etag:?}");
            assert!(!props.is_etag_not_avail());
            let mut buf = [0u8; 43];
            assert_eq!(props.etag_text(&mut buf), Some(kept));
        }
    }

    #[test]
    fn test_verbatim_etags_compare_as_text() {
        let dir_l = S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE;
        let dir_r = S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE;
        let with = |dir: u8, etag: &str| {
            let mut p = ObjectProps::new_open(dir, 5, [0; 16]);
            p.set_etag(etag);
            p
        };
        assert_eq!(
            ObjectProps::classify_pair(&with(dir_l, "\"v1-abc\""), &with(dir_r, "\"v1-abc\"")),
            MatchResult::Equal
        );
        assert_eq!(
            ObjectProps::classify_pair(&with(dir_l, "\"v1-abc\""), &with(dir_r, "\"v1-abd\"")),
            MatchResult::Astrisk
        );
        // Verbatim against MD5 never compares equal.
        let md5 = format!("\"{}\"", "ab".repeat(16));
        assert_eq!(
            ObjectProps::classify_pair(&with(dir_l, "\"v1-abc\""), &with(dir_r, &md5)),
            MatchResult::Astrisk
        );
    }

    #[test]
    fn test_object_props_fast_etag_matches_plain_etag_string() {
        let props = ObjectProps::new_open(
            S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE,
            100,
            [
                0x00, 0x01, 0x02, 0x03, 0x0a, 0x0b, 0x0c, 0x0d, 0x10, 0x11, 0x12, 0x13, 0xfa, 0xfb,
                0xfc, 0xff,
            ],
        );
        let mut buf = [0u8; 43];
        assert_eq!(props.write_etag_to_buffer(&mut buf), props.etag_string());
    }

    #[test]
    fn test_object_props_fast_etag_matches_multipart_etag_string() {
        let mut props =
            ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, 100, [0xabu8; 16]);
        props.etag_parts = 12_345;
        let mut buf = [0u8; 43];
        assert_eq!(props.write_etag_to_buffer(&mut buf), props.etag_string());
    }

    #[test]
    fn test_object_props_fast_etag_matches_max_parts_etag_string() {
        let mut props =
            ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, 100, [0xffu8; 16]);
        props.etag_parts = u32::MAX;
        let mut buf = [0u8; 43];
        assert_eq!(props.write_etag_to_buffer(&mut buf), props.etag_string());
    }

    #[test]
    fn test_object_props_fast_etag_matches_zero_etag_string() {
        let props = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, 100, [0u8; 16]);
        let mut buf = [0u8; 43];
        assert_eq!(props.write_etag_to_buffer(&mut buf), props.etag_string());
    }

    #[test]
    fn test_object_page_arena_operations_and_url_decode() {
        let mut page = ObjectPage::with_capacity(4, 32);
        let mk = |sz: u64| ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, sz, [0; 16]);
        page.push("a/1", mk(10));
        page.push("a/2+b", mk(20));
        page.push("b/%E4%B8%AD", mk(30));
        page.push("c/4", mk(40));
        assert_eq!(page.len(), 4);
        assert_eq!(page.first_key(), Some("a/1"));
        assert_eq!(page.last_key(), Some("c/4"));

        // split_off + append round-trip
        let mut tail = page.split_off(2);
        assert_eq!(page.len(), 2);
        assert_eq!(tail.len(), 2);
        assert_eq!(tail.key(0), "b/%E4%B8%AD");
        assert_eq!(tail.key(1), "c/4");
        page.append(&mut tail);
        assert!(tail.is_empty());
        assert_eq!(page.len(), 4);

        // url_decode_in_place decodes encoded keys and preserves plain keys
        page.url_decode_in_place();
        let keys: Vec<&str> = page.iter().map(|(k, _)| k).collect();
        assert_eq!(keys, ["a/1", "a/2 b", "b/中", "c/4"]);
        let sizes: Vec<u64> = page.iter().map(|(_, p)| p.size()).collect();
        assert_eq!(sizes, [10, 20, 30, 40]);

        // retain_indices + truncate
        page.retain_indices(|i| i != 1);
        assert_eq!(
            page.iter().map(|(k, _)| k).collect::<Vec<_>>(),
            ["a/1", "b/中", "c/4"]
        );
        page.truncate(2);
        assert_eq!(
            page.iter().map(|(k, _)| k).collect::<Vec<_>>(),
            ["a/1", "b/中"]
        );
        assert_eq!(key_prefix("a/b/c.txt"), "a/b/");
        assert_eq!(key_prefix("plain.txt"), "");
    }

    #[test]
    fn test_parse_etag_rejects_leading_zero_and_caps_structured_part_count() {
        let md5 = "d41d8cd98f00b204e9800998ecf8427e";
        // `-1` parses as structured multipart ETag, while `-01` and `-0` stay raw in etag_other
        // so `-01` and `-1` are never treated as equal.
        let p1 = parse_etag(&format!("\"{md5}-1\""));
        assert!(p1.has_md5);
        assert_eq!(p1.parts, 1);
        assert!(p1.other.is_none());

        let p01 = parse_etag(&format!("\"{md5}-01\""));
        assert!(!p01.has_md5);
        assert_eq!(p01.parts, 0);
        assert_eq!(p01.other.as_deref(), Some(format!("{md5}-01").as_str()));

        let p0 = parse_etag(&format!("\"{md5}-0\""));
        assert!(!p0.has_md5);
        assert_eq!(p0.parts, 0);
        assert_eq!(p0.other.as_deref(), Some(format!("{md5}-0").as_str()));

        // Part counts > u16::MAX stay raw consistently (both in parse_etag and ObjectPage::push).
        let pmax = parse_etag(&format!("\"{md5}-65535\""));
        assert!(pmax.has_md5);
        assert_eq!(pmax.parts, 65535);
        assert!(pmax.other.is_none());

        let pover = parse_etag(&format!("\"{md5}-65536\""));
        assert!(!pover.has_md5);
        assert_eq!(pover.parts, 0);
        assert_eq!(
            pover.other.as_deref(),
            Some(format!("{md5}-65536").as_str())
        );

        // Verify ObjectPage diff equality treats `-01` and `-1` as distinct.
        let mut left = ObjectPage::new();
        let mut lp = ObjectProps::new_open(0, 10, [0; 16]);
        lp.set_etag(&format!("\"{md5}-01\""));
        left.push("k", lp);

        let mut right = ObjectPage::new();
        let mut rp = ObjectProps::new_open(0, 10, [0; 16]);
        rp.set_etag(&format!("\"{md5}-1\""));
        right.push("k", rp);

        assert!(!ObjectPage::pair_is_equal(
            CompareMode::Etag,
            &left,
            0,
            &right,
            0
        ));
    }

    #[test]
    fn diff_column_batch_filter_mask_allocates_exact_kept_key_bytes() {
        let mut page = ObjectPage::with_capacity(1024, 1024 * 64);
        let mut batch = DiffColumnBatch::with_capacity(1024, 1024 * 64);
        for i in 0..1024usize {
            let key = format!("prefix/segment/{i:06}/object-payload-name-padding-0123456789");
            let mut p = ObjectProps::new_open(0, 100, [i as u8; 16]);
            p.set_last_modified_millis(1_700_000_000_000);
            page.push(&key, p);
            batch.push_left_only(&page, i, &key);
        }
        let mut mask = vec![false; 1024];
        mask[512] = true;
        let kept_key = batch.key(512).to_string();
        let filtered = batch.filter_mask(&mask);
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered.key(0), kept_key);
        assert_eq!(
            filtered.key_data.capacity(),
            kept_key.len(),
            "filter_mask must size key_data to exact kept bytes, not full pre-filter size"
        );
    }

    #[test]
    fn summary_page_hints_set_version_cflags_and_sparse_filter_mask() {
        // 1) Summary page must not advertise fast MD5; appending a real page onto an empty
        //    summary page must adopt the real page's page_hints.
        let mut summary = ObjectPage::with_summary_capacity(4, 64);
        assert!(!summary.has_fast_md5());
        let mut real = ObjectPage::new();
        let mut p = ObjectProps::new_open(0, 42, [7u8; 16]);
        p.set_etag("\"0123456789abcdef0123456789abcdef\"");
        real.push("k1", p);
        assert!(real.has_fast_md5());
        summary.append(&mut real);
        assert!(
            summary.has_fast_md5(),
            "appending into empty summary page must initialize page_hints from source"
        );

        // 2) ObjectProps::set_version must preserve CFLAG_MASK bits (checksum algorithm flags).
        let mut vp = ObjectProps::new_open(0, 0, [0u8; 16]);
        vp.set_checksum_alg_mask(CFLAG_MASK);
        let cflags_before = vp.checksum_alg_mask();
        assert_eq!(cflags_before, CFLAG_MASK);
        vp.set_version(Some("v1".into()), true, false);
        assert_eq!(
            vp.checksum_alg_mask(),
            cflags_before,
            "set_version must preserve CFLAG_MASK bits"
        );
        assert!(vp.is_latest());
        assert!(!vp.is_delete_marker());

        // 3) DiffColumnBatch::filter_mask must linearly preserve sparse etag_other & zero_md5_rows.
        let mut left = ObjectPage::new();
        let mut right = ObjectPage::new();
        let mut batch = DiffColumnBatch::new_for(true);
        for i in 0..8usize {
            let key = format!("k{i}");
            let mut lp = ObjectProps::new_open(0, 10, [0; 16]);
            let mut rp = ObjectProps::new_open(0, 10, [0; 16]);
            match i {
                1 | 5 => {
                    lp.set_etag("\"00000000000000000000000000000000\"");
                    rp.set_etag(&format!("\"custom-r-{i}\""));
                }
                2 | 6 => {
                    lp.set_etag(&format!("\"custom-l-{i}\""));
                    rp.set_etag("\"00000000000000000000000000000000\"");
                }
                _ => {
                    lp.set_etag("\"11111111111111111111111111111111\"");
                    rp.set_etag("\"22222222222222222222222222222222\"");
                }
            }
            left.push(&key, lp);
            right.push(&key, rp);
            batch.push_changed(&left, i, &right, i, &key);
        }
        let mask = [false, true, false, false, false, true, true, false];
        let filtered = batch.filter_mask(&mask);
        assert_eq!(filtered.len(), 3);
        assert_eq!(filtered.key(0), "k1");
        assert_eq!(filtered.key(1), "k5");
        assert_eq!(filtered.key(2), "k6");
        let l_zero = filtered.left_zero_md5_rows.as_ref().unwrap();
        assert!(l_zero.contains(0));
        assert!(l_zero.contains(1));
        assert!(!l_zero.contains(2));
        let r_other = filtered.right_etag_other.as_ref().unwrap();
        assert_eq!(r_other.get(0), Some("custom-r-1"));
        assert_eq!(r_other.get(1), Some("custom-r-5"));
        let l_other = filtered.left_etag_other.as_ref().unwrap();
        assert_eq!(l_other.get(2), Some("custom-l-6"));
        let r_zero = filtered.right_zero_md5_rows.as_ref().unwrap();
        assert!(r_zero.contains(2));
        assert!(!filtered.track_checksum);
    }

    #[test]
    fn object_page_copy_row_from_preserves_invariants_across_all_summary_full_combinations() {
        let mut full_src = ObjectPage::new();
        let mut p1 = ObjectProps::new_open(0, 100, [0x11; 16]);
        p1.set_last_modified_millis(1_700_000_000_000);
        p1.set_etag("\"11111111111111111111111111111111-3\"");
        p1.set_storage_class("GLACIER");
        full_src.push("a/obj", p1);
        full_src.push_common_prefix("a/dir/");
        full_src.debug_assert_invariants();

        let mut summary_src = ObjectPage::with_summary_capacity(4, 32);
        summary_src.key_buf_mut().extend_from_slice(b"b/obj");
        summary_src.commit_summary_row(200);
        summary_src.push_common_prefix("b/dir/");
        summary_src.debug_assert_invariants();

        // 1) summary <- summary & summary <- full
        let mut dst_summary = ObjectPage::with_summary_capacity(4, 64);
        dst_summary.copy_row_from(&summary_src, 0);
        dst_summary.copy_row_from(&summary_src, 1);
        dst_summary.copy_row_from(&full_src, 0);
        dst_summary.copy_row_from(&full_src, 1);
        dst_summary.debug_assert_invariants();
        assert!(dst_summary.is_summary());
        assert!(!dst_summary.has_fast_md5());
        assert_eq!(dst_summary.len(), 4);
        assert_eq!(dst_summary.key(0), "b/obj");
        assert_eq!(dst_summary.size(0), 200);
        assert!(dst_summary.is_common_prefix_at(1));
        assert_eq!(dst_summary.key(2), "a/obj");
        assert_eq!(dst_summary.size(2), 100);
        assert!(dst_summary.is_common_prefix_at(3));

        // 2) full <- summary & full <- full (previously corrupted full column lengths!)
        let mut dst_full = ObjectPage::with_capacity(4, 64);
        dst_full.copy_row_from(&summary_src, 0);
        dst_full.copy_row_from(&full_src, 0);
        dst_full.copy_row_from(&summary_src, 1);
        dst_full.copy_row_from(&full_src, 1);
        dst_full.debug_assert_invariants();
        assert!(!dst_full.is_summary());
        assert!(!dst_full.has_fast_md5(), "copied summary row has null ETag");
        assert_eq!(dst_full.len(), 4);
        assert_eq!(dst_full.key(1), "a/obj");
        assert_eq!(dst_full.etag_parts_at(1), 3);
        assert_eq!(
            dst_full.storage_class_name_at(1).as_deref(),
            Some("GLACIER")
        );
        assert!(dst_full.is_common_prefix_at(2));
    }

    #[test]
    fn object_page_seeded_mutation_sequence_preserves_invariants_and_cells() {
        let mut seed: u64 = 0x5eed_cafe_1234_5678;
        let mut next_u64 = || -> u64 {
            seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = seed;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        };

        for round in 0..32u64 {
            let mut page = ObjectPage::new();
            let mut model: Vec<(String, u64, bool)> = Vec::new();
            let count = (next_u64() % 40 + 1) as usize;
            for i in 0..count {
                let kind = next_u64() % 5;
                let key = if kind == 4 {
                    format!("r{round}/k%20{i:03}")
                } else {
                    format!("r{round}/k{i:03}")
                };
                if kind == 0 {
                    let pfx = format!("{key}/");
                    page.push_common_prefix(&pfx);
                    model.push((pfx, 0, true));
                } else {
                    let size = next_u64() % 1_000_000;
                    let mut props = ObjectProps::new_open(0, size, [0; 16]);
                    match kind {
                        1 => props.set_etag("\"00000000000000000000000000000000\""),
                        2 => props.set_etag("\"0123456789abcdef0123456789abcdef-12\""),
                        3 => props.set_etag("\"custom-opaque-etag\""),
                        _ => {}
                    }
                    if next_u64() % 2 == 0 {
                        props.set_last_modified_millis(1_700_000_000_000 + i as u64);
                    }
                    if next_u64() % 3 == 0 {
                        props.set_storage_class("CUSTOM_TIER_X");
                    }
                    page.push(&key, props);
                    model.push((key, size, false));
                }
            }
            page.debug_assert_invariants();

            // split_off + append round-trip
            let mid = page.len() / 2;
            let mut tail = page.split_off(mid);
            page.debug_assert_invariants();
            tail.debug_assert_invariants();
            page.append(&mut tail);
            page.debug_assert_invariants();

            // retain_indices (keep even indices)
            page.retain_indices(|i| i % 2 == 0);
            model = model
                .into_iter()
                .enumerate()
                .filter(|(i, _)| i % 2 == 0)
                .map(|(_, v)| v)
                .collect();
            page.debug_assert_invariants();

            // reorder_by (reverse)
            let order: Vec<usize> = (0..page.len()).rev().collect();
            page = page.reorder_by(&order);
            model.reverse();
            page.debug_assert_invariants();

            // url_decode_in_place
            page.url_decode_in_place();
            for (k, _, _) in &mut model {
                if let Some(dec) = crate::s3::url_decode_key(k) {
                    *k = dec;
                }
            }
            page.debug_assert_invariants();

            assert_eq!(page.len(), model.len());
            for (i, (k, sz, is_cp)) in model.iter().enumerate() {
                assert_eq!(page.key(i), k.as_str());
                assert_eq!(page.size(i), *sz);
                assert_eq!(page.is_common_prefix_at(i), *is_cp);
            }

            // truncate to half
            let keep = page.len() / 2;
            page.truncate(keep);
            page.debug_assert_invariants();
            assert_eq!(page.len(), keep);
        }
    }

    #[test]
    fn summary_page_clear_append_and_empty_split_off_preserve_layout_and_zero_absent_md5() {
        // 1) clear() and empty split_off() preserve PAGE_HINT_SUMMARY.
        let mut s1 = ObjectPage::with_summary_capacity(4, 32);
        s1.key_buf_mut().extend_from_slice(b"a");
        s1.commit_summary_row(10);
        let empty_tail = s1.split_off(1);
        assert!(empty_tail.is_summary());
        assert!(empty_tail.is_empty());

        let mut s2 = ObjectPage::with_summary_capacity(4, 32);
        s2.key_buf_mut().extend_from_slice(b"b");
        s2.commit_summary_row(20);
        s1.append(&mut s2);
        assert_eq!(s1.len(), 2);
        assert!(s1.is_summary());
        assert!(s2.is_summary(), "emptied source must keep summary identity");
        s2.key_buf_mut().extend_from_slice(b"c");
        s2.commit_summary_row(30);
        s2.debug_assert_invariants();
        s2.clear();
        assert!(s2.is_summary());
        assert!(s2.is_empty());

        // 2) Defense-in-depth: !has_md5 zeroes any stale non-zero etag_md5/etag_parts.
        let mut full = ObjectPage::with_capacity(2, 16);
        full.push_columns_with_md5("k1", 5, 100, [0xAA; 16], 3, false, 0, 0, None, None);
        assert!(!full.has_etag_md5_at(0));
        assert_eq!(full.etag_md5_at(0), &[0u8; 16]);
        assert_eq!(full.etag_parts_at(0), 0);
        let mut etag_buf = [0u8; 43];
        assert_eq!(full.etag_text_at(0, &mut etag_buf), None);
        full.key_buf_mut().extend_from_slice(b"k2");
        full.commit_columns(6, 200, [0xBB; 16], 7, false, 0, 0, None, None);
        assert!(!full.has_etag_md5_at(1));
        assert_eq!(full.etag_md5_at(1), &[0u8; 16]);
        assert_eq!(full.etag_parts_at(1), 0);
        full.debug_assert_invariants();
    }

    #[test]
    #[should_panic(expected = "cannot push full row into summary ObjectPage")]
    fn pushing_full_row_into_summary_page_panics() {
        let mut s = ObjectPage::with_summary_capacity(2, 16);
        let props = ObjectProps::new_open(0, 10, [1; 16]);
        s.push("k", props);
    }

    #[test]
    #[should_panic(expected = "cannot commit summary row into full ObjectPage")]
    fn committing_summary_row_into_full_page_panics() {
        let mut full = ObjectPage::with_capacity(2, 16);
        full.key_buf_mut().extend_from_slice(b"k");
        full.commit_summary_row(10);
    }

    #[test]
    #[should_panic(expected = "cannot append summary ObjectPage to full ObjectPage")]
    fn appending_mismatched_non_empty_pages_panics() {
        let mut full = ObjectPage::with_capacity(2, 16);
        full.push("a", ObjectProps::new_open(0, 10, [1; 16]));
        let mut summary = ObjectPage::with_summary_capacity(2, 16);
        summary.key_buf_mut().extend_from_slice(b"b");
        summary.commit_summary_row(20);
        full.append(&mut summary);
    }
}
