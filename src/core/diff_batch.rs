//! Zero-allocation columnar `DiffColumnBatch` for streaming diff output.

use super::page::{
    ObjectPage, PAGE_HINT_NULL_ETAG, PAGE_HINT_ZERO_LM, SparseRowSet, SparseStringArena,
};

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

    /// Deterministic payload byte footprint across all column buffers and
    /// sparse arenas (uses `.len()` so acquire/release byte accounting matches
    /// identically across channel hops).
    #[inline]
    pub fn approx_heap_bytes(&self) -> usize {
        self.key_data.len()
            + self.key_offsets.len() * 4
            + self.status.len()
            + (self.left_size.len() + self.right_size.len()) * 8
            + (self.left_last_modified.len() + self.right_last_modified.len()) * 8
            + self.left_etag_md5.len()
            + self.right_etag_md5.len()
            + (self.left_etag_parts.len() + self.right_etag_parts.len()) * 2
            + self.left_checksum_mask.len()
            + self.right_checksum_mask.len()
            + self
                .left_etag_other
                .as_ref()
                .map_or(0, |a| a.approx_bytes())
            + self
                .right_etag_other
                .as_ref()
                .map_or(0, |a| a.approx_bytes())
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
    pub fn key_bytes_len(&self) -> usize {
        self.key_data.len()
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
