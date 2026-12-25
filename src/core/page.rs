//! Columnar `ObjectPage` (full-SoA layout) and sparse string/row arenas.

use super::props::{KNOWN_STORAGE_CLASSES, LAST_MODIFIED_NULL, storage_class_name};
use super::state::CompareMode;
use std::sync::Mutex;

/// Maximum resident full-column `ObjectPage` instances held in the recycle pool
/// (~7.2 MiB upper bound at 112 KiB/page).
const PAGE_POOL_MAX_FULL: usize = 64;
/// Maximum resident summary-only `ObjectPage` instances held in the recycle pool.
const PAGE_POOL_MAX_SUMMARY: usize = 64;
/// Maximum `key_data.capacity()` eligible for pooling; oversized pages drop directly.
const PAGE_POOL_MAX_KEY_CAP: usize = 256 * 1024;
/// Maximum row capacity eligible for pooling.
const PAGE_POOL_MAX_ROWS_CAP: usize = 2048;

static FULL_PAGE_POOL: Mutex<Vec<ObjectPage>> = Mutex::new(Vec::new());
static SUMMARY_PAGE_POOL: Mutex<Vec<ObjectPage>> = Mutex::new(Vec::new());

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
    pub fn approx_bytes(&self) -> usize {
        self.data.len() + self.entries.len() * std::mem::size_of::<(u32, u32, u32)>()
    }

    #[inline]
    pub fn approx_allocated_bytes(&self) -> usize {
        self.data.capacity() + self.entries.capacity() * std::mem::size_of::<(u32, u32, u32)>()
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
    pub(super) rows: Vec<u32>,
}

impl SparseRowSet {
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    #[inline]
    pub fn approx_allocated_bytes(&self) -> usize {
        self.rows.capacity() * std::mem::size_of::<u32>()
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
/// Marks the final page emitted by an unordered S3 Express directory segment
/// so `ListStreamState` and `WalCommitter` can retire directories atomically.
pub(crate) const PAGE_HINT_SEG_FINAL: u8 = 0b1000_0000;

#[inline]
fn row_page_hints(last_modified: i64, has_md5: bool, storage_class: u8, row_flags: u8) -> u8 {
    let mut h = 0u8;
    if last_modified == LAST_MODIFIED_NULL {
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
    /// Signed milliseconds since Unix epoch (`LAST_MODIFIED_NULL` = absent / null).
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
    /// Overflow custom storage class names when the 1-byte global interning table
    /// (>243 custom classes) saturates (`storage_class[i] == OTHER_STORAGE_CLASS`).
    pub(crate) storage_class_other: Option<SparseStringArena>,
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
            storage_class_other: None,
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
            storage_class_other: None,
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
            storage_class_other: None,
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
    pub fn key_bytes_len(&self) -> usize {
        self.key_data.len()
    }

    /// Deterministic payload byte footprint across all allocated column buffers
    /// and sparse arenas.
    #[inline]
    pub fn approx_heap_bytes(&self) -> usize {
        self.key_data.len()
            + self.key_offsets.len() * 4
            + self.sizes.len() * 8
            + self.last_modified.len() * 8
            + self.etag_md5.len()
            + self.etag_parts.len() * 2
            + self.storage_class.len()
            + self.row_flags.len()
            + self.etag_other.as_ref().map_or(0, |a| a.approx_bytes())
            + self
                .storage_class_other
                .as_ref()
                .map_or(0, |a| a.approx_bytes())
            + self.version_id.as_ref().map_or(0, |a| a.approx_bytes())
    }

    /// Approximate allocated heap capacity across all column buffers and sparse
    /// arenas. Used by Parquet buffering backpressure so sparse pre-allocated
    /// pages never under-report real RSS footprint.
    #[inline]
    pub fn approx_allocated_bytes(&self) -> usize {
        self.key_data.capacity()
            + self.key_offsets.capacity() * 4
            + self.sizes.capacity() * 8
            + self.last_modified.capacity() * 8
            + self.etag_md5.capacity()
            + self.etag_parts.capacity() * 2
            + self.storage_class.capacity()
            + self.row_flags.capacity()
            + self
                .etag_other
                .as_ref()
                .map_or(0, |a| a.data.capacity() + a.entries.capacity() * 12)
            + self
                .storage_class_other
                .as_ref()
                .map_or(0, |a| a.data.capacity() + a.entries.capacity() * 12)
            + self
                .version_id
                .as_ref()
                .map_or(0, |a| a.data.capacity() + a.entries.capacity() * 12)
    }

    /// Acquire a full-column `ObjectPage` from the bounded recycle pool (never
    /// blocking on lock contention), falling back to a fresh allocation.
    pub fn acquire_pooled(rows: usize, key_bytes: usize) -> Self {
        if let Ok(mut pool) = FULL_PAGE_POOL.try_lock()
            && let Some(mut page) = pool.pop()
        {
            drop(pool);
            page.reserve_full(rows, key_bytes);
            return page;
        }
        Self::with_capacity(rows, key_bytes)
    }

    /// Acquire a summary-only `ObjectPage` from the bounded recycle pool (never
    /// blocking on lock contention), falling back to a fresh allocation.
    pub fn acquire_summary_pooled(rows: usize, key_bytes: usize) -> Self {
        if let Ok(mut pool) = SUMMARY_PAGE_POOL.try_lock()
            && let Some(mut page) = pool.pop()
        {
            drop(pool);
            page.reserve_summary(rows, key_bytes);
            return page;
        }
        Self::with_summary_capacity(rows, key_bytes)
    }

    /// Clone all rows into a tightly-sized `ObjectPage` so an over-allocated
    /// sparse page (e.g. a 1-row page in a 133 KiB pre-allocated XML buffer)
    /// can be stored compactly while returning the large buffer to the pool.
    pub fn compact_copy(&self) -> Self {
        let mut out = if self.is_summary() {
            Self::with_summary_capacity(self.len(), self.key_data.len())
        } else {
            Self::with_capacity(self.len(), self.key_data.len())
        };
        out.key_data.extend_from_slice(&self.key_data);
        out.key_offsets.clear();
        out.key_offsets.extend_from_slice(&self.key_offsets);
        out.sizes.extend_from_slice(&self.sizes);
        out.last_modified.extend_from_slice(&self.last_modified);
        out.etag_md5.extend_from_slice(&self.etag_md5);
        out.etag_parts.extend_from_slice(&self.etag_parts);
        out.storage_class.extend_from_slice(&self.storage_class);
        out.row_flags.extend_from_slice(&self.row_flags);
        out.etag_other = self.etag_other.clone();
        out.storage_class_other = self.storage_class_other.clone();
        out.version_id = self.version_id.clone();
        out.zero_md5_rows = self.zero_md5_rows.clone();
        out.versioned = self.versioned;
        out.page_hints = self.page_hints;
        out.segment_id = self.segment_id;
        out
    }

    /// Return a consumed `ObjectPage` to the bounded recycle pool if every
    /// column vector's capacity is within standard bounds; oversized or tiny
    /// pages are dropped immediately to keep RSS strictly bounded.
    pub fn recycle(mut self) {
        let rows_cap = self.sizes.capacity();
        let max_rows = PAGE_POOL_MAX_ROWS_CAP;
        if !(64..=max_rows).contains(&rows_cap)
            || self.key_data.capacity() > PAGE_POOL_MAX_KEY_CAP
            || self.key_offsets.capacity() > max_rows + 1
            || self.last_modified.capacity() > max_rows
            || self.etag_md5.capacity() > max_rows * 16
            || self.etag_parts.capacity() > max_rows
            || self.storage_class.capacity() > max_rows
            || self.row_flags.capacity() > max_rows
            || self
                .etag_other
                .as_ref()
                .is_some_and(|a| a.approx_allocated_bytes() > 64 * 1024)
            || self
                .storage_class_other
                .as_ref()
                .is_some_and(|a| a.approx_allocated_bytes() > 64 * 1024)
            || self
                .version_id
                .as_ref()
                .is_some_and(|a| a.approx_allocated_bytes() > 64 * 1024)
            || self
                .zero_md5_rows
                .as_ref()
                .is_some_and(|s| s.approx_allocated_bytes() > 16 * 1024)
        {
            return;
        }
        let is_summary = self.is_summary();
        self.clear();
        let (pool_ref, max_len) = if is_summary {
            (&SUMMARY_PAGE_POOL, PAGE_POOL_MAX_SUMMARY)
        } else {
            (&FULL_PAGE_POOL, PAGE_POOL_MAX_FULL)
        };
        if let Ok(mut pool) = pool_ref.try_lock()
            && pool.len() < max_len
        {
            pool.push(self);
        }
    }

    fn reserve_full(&mut self, rows: usize, key_bytes: usize) {
        if self.key_data.capacity() < key_bytes {
            self.key_data.reserve(key_bytes);
        }
        if self.key_offsets.capacity() < rows.saturating_add(1) {
            self.key_offsets.reserve(rows);
        }
        if self.sizes.capacity() < rows {
            self.sizes.reserve(rows);
        }
        if self.last_modified.capacity() < rows {
            self.last_modified.reserve(rows);
        }
        let md5_cap = rows.saturating_mul(16);
        if self.etag_md5.capacity() < md5_cap {
            self.etag_md5.reserve(md5_cap);
        }
        if self.etag_parts.capacity() < rows {
            self.etag_parts.reserve(rows);
        }
        if self.storage_class.capacity() < rows {
            self.storage_class.reserve(rows);
        }
        if self.row_flags.capacity() < rows {
            self.row_flags.reserve(rows);
        }
    }

    fn reserve_summary(&mut self, rows: usize, key_bytes: usize) {
        if self.key_data.capacity() < key_bytes {
            self.key_data.reserve(key_bytes);
        }
        if self.key_offsets.capacity() < rows.saturating_add(1) {
            self.key_offsets.reserve(rows);
        }
        if self.sizes.capacity() < rows {
            self.sizes.reserve(rows);
        }
        if self.row_flags.capacity() < rows {
            self.row_flags.reserve(rows);
        }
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
    pub fn storage_class_name_at(&self, idx: usize) -> Option<std::borrow::Cow<'_, str>> {
        let code = self.storage_class[idx];
        if code == super::props::OTHER_STORAGE_CLASS
            && let Some(other) = self.storage_class_other_at(idx)
        {
            return Some(std::borrow::Cow::Borrowed(other));
        }
        storage_class_name(code)
    }

    #[inline]
    pub fn storage_class_other_at(&self, idx: usize) -> Option<&str> {
        self.storage_class_other.as_ref()?.get(idx)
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
    pub fn key_data(&self) -> &[u8] {
        &self.key_data
    }

    #[inline]
    pub fn storage_class_slice(&self) -> &[u8] {
        &self.storage_class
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

    /// Zero-allocation push directly into columnar buffers with explicit `has_md5`
    /// flag so valid all-zero single-part MD5 ETags (`0000...0000`) never collide
    /// with absent ETags.
    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub fn push_columns_with_md5(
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
        self.key_data.extend_from_slice(key.as_bytes());
        self.key_offsets
            .push(i32::try_from(self.key_data.len()).expect("page key arena fits i32"));
        self.sizes.push(size);
        self.last_modified.push(last_modified);
        self.etag_md5.extend_from_slice(&etag_md5);
        self.etag_parts.push(etag_parts);
        self.storage_class.push(storage_class);
        self.row_flags.push(row_flags);
        if has_md5 && etag_parts == 0 && u128::from_ne_bytes(etag_md5) == 0 {
            self.zero_md5_rows
                .get_or_insert_with(SparseRowSet::default)
                .push(idx);
        }
        self.page_hints = (self.page_hints
            | row_page_hints(last_modified, has_md5, storage_class, row_flags))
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
            LAST_MODIFIED_NULL,
            [0; 16],
            0,
            false,
            0,
            ROW_FLAG_COMMON_PREFIX,
            None,
            None,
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
        storage_class_other: Option<&str>,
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
        self.key_offsets
            .push(i32::try_from(self.key_data.len()).expect("page key arena fits i32"));
        self.sizes.push(size);
        self.last_modified.push(last_modified);
        self.etag_md5.extend_from_slice(&etag_md5);
        self.etag_parts.push(etag_parts);
        self.storage_class.push(storage_class);
        self.row_flags.push(row_flags);
        if has_md5 && etag_parts == 0 && u128::from_ne_bytes(etag_md5) == 0 {
            self.zero_md5_rows
                .get_or_insert_with(SparseRowSet::default)
                .push(idx);
        }
        self.page_hints = (self.page_hints
            | row_page_hints(last_modified, has_md5, storage_class, row_flags))
            & !PAGE_HINT_SORTED;
        if let Some(other) = etag_other {
            self.etag_other
                .get_or_insert_with(SparseStringArena::default)
                .push(idx, other);
        }
        if let Some(sc_other) = storage_class_other {
            self.storage_class_other
                .get_or_insert_with(SparseStringArena::default)
                .push(idx, sc_other);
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
            debug_assert!(self.storage_class_other.is_none());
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
                LAST_MODIFIED_NULL,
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
        let dst_idx = self.sizes.len();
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
        if let Some(sc_other) = src.storage_class_other_at(idx) {
            self.storage_class_other
                .get_or_insert_with(SparseStringArena::default)
                .push(dst_idx, sc_other);
        }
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
        if let Some(arena) = &mut self.storage_class_other {
            arena.truncate(new_len);
            if arena.is_empty() {
                self.storage_class_other = None;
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
        self.storage_class_other = None;
        self.version_id = None;
        self.zero_md5_rows = None;
        self.versioned = false;
        self.page_hints &= PAGE_HINT_SUMMARY;
        self.segment_id = 0;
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
        if let Some(src) = other.storage_class_other.take() {
            self.storage_class_other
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
        let tail_sc_other = self
            .storage_class_other
            .as_mut()
            .and_then(|a| a.split_off(at));
        if self
            .storage_class_other
            .as_ref()
            .is_some_and(SparseStringArena::is_empty)
        {
            self.storage_class_other = None;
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
            storage_class_other: tail_sc_other,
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
}
