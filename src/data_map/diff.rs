//! Streaming merge-join diff and range-aligned parallel diff pipeline.

use log::info;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::TOP_PREFIXES;
use crate::config::OutputConfig;
use crate::core::{
    self, DIFF_STATUS_CHANGED, DIFF_STATUS_LEFT_ONLY, DIFF_STATUS_RIGHT_ONLY, DiffColumnBatch,
    ObjectPage,
};
use crate::core::{PrefixRunFolder, PrefixStats};
use crate::s3_output::PartSink;
use crate::segment_order::SegmentOrder;

/// Cap accumulated key bytes in `DiffRowSink` at 2 MiB per batch so normal
/// keys flush on `flush_rows` while worst-case 1 KiB keys stay RSS-bounded.
const DIFF_SINK_MAX_KEY_BYTES: usize = 2 * 1024 * 1024;

// ── Streaming diff (merge-join) ────────────────────────────

pub(super) struct DiffSideStream {
    rx: tokio::sync::mpsc::Receiver<ObjectPage>,
    buf: ObjectPage,
    buf_bytes: usize,
    cursor: usize,
    /// Next already-validated batch peeked when `cursor` reaches the final row
    /// of `buf`, ensuring cross-batch duplicate keys consistently keep the
    /// latest entry without holding extra pages during normal iteration.
    staged: Option<(ObjectPage, usize)>,
    closed: bool,
    last_key: Option<String>,
    name: &'static str,
    pub(super) received_objects: usize,
    side_budget: Option<core::RangeSideTracker>,
}

impl DiffSideStream {
    /// One side of one diff range: direct channel without `SegmentOrder` overhead.
    pub(super) fn of_range(
        rx: tokio::sync::mpsc::Receiver<ObjectPage>,
        name: &'static str,
        side_budget: Option<core::RangeSideTracker>,
    ) -> Self {
        Self {
            rx,
            buf: ObjectPage::new(),
            buf_bytes: 0,
            cursor: 0,
            staged: None,
            closed: false,
            last_key: None,
            name,
            received_objects: 0,
            side_budget,
        }
    }

    #[inline]
    fn release_budget(&self, bytes: usize) {
        if let Some(tracker) = &self.side_budget {
            tracker.release(bytes);
        }
    }

    #[inline]
    fn has_buffered(&self) -> bool {
        self.cursor < self.buf.len()
    }

    /// Number of rows in `self.buf` whose keys are guaranteed not to be
    /// superseded by the first row of the next batch.
    #[inline]
    fn safe_len(&self) -> usize {
        if self.closed || self.staged.is_some() {
            self.buf.len()
        } else {
            self.buf.len().saturating_sub(1)
        }
    }

    /// Receive the next batch from this range's channel.
    async fn recv_next(&mut self) -> Option<ObjectPage> {
        match self.rx.try_recv() {
            Ok(batch) => Some(batch),
            Err(_) => self.rx.recv().await,
        }
    }

    /// Receive and validate/deduplicate the next non-empty batch against
    /// `self.last_key`. Returns `(batch, approx_bytes, replaced_previous_tail)`
    /// where `replaced_previous_tail == true` means `batch.key(0)` repeated the
    /// previous batch's final key (so the caller should drop that older final
    /// row and keep the newer one in `batch`).
    async fn recv_validated_batch(&mut self) -> Result<Option<(ObjectPage, usize, bool)>, String> {
        loop {
            let Some(mut batch) = self.recv_next().await else {
                self.closed = true;
                return Ok(None);
            };
            let approx_bytes = if self.side_budget.is_some() {
                batch.approx_heap_bytes()
            } else {
                0
            };
            self.received_objects += batch.len();
            if batch.is_empty() {
                self.release_budget(approx_bytes);
                continue;
            }
            let boundary_ok = self
                .last_key
                .as_deref()
                .is_none_or(|prev| batch.key(0) > prev);
            let strictly_ascending = boundary_ok
                && (batch.page_hints & core::PAGE_HINT_SORTED != 0
                    || (1..batch.len()).all(|i| batch.key(i) > batch.key(i - 1)));
            if strictly_ascending {
                let tail = batch.last_key().expect("non-empty batch");
                match self.last_key.as_mut() {
                    Some(prev) => {
                        prev.clear();
                        prev.push_str(tail);
                    }
                    None => self.last_key = Some(tail.to_string()),
                }
                return Ok(Some((batch, approx_bytes, false)));
            }
            let n = batch.len();
            let mut keep = vec![true; n];
            let mut last_kept: Option<usize> = None;
            let mut replaced_prev_tail = false;
            for i in 0..n {
                let key = batch.key(i);
                match self.last_key.as_mut() {
                    Some(prev) if key < prev.as_str() => {
                        let msg = format!(
                            "{} listing returned keys {} ('{}' after '{}')",
                            self.name, DIFF_ORDER_VIOLATION, key, prev
                        );
                        self.release_budget(approx_bytes);
                        return Err(msg);
                    }
                    Some(prev) if key == prev.as_str() => {
                        log::warn!(
                            "{} listing repeated key '{}'; keeping the latest entry",
                            self.name,
                            key
                        );
                        if let Some(prev_idx) = last_kept {
                            keep[prev_idx] = false;
                            last_kept = Some(i);
                        } else {
                            // Cross-batch duplicate: keep the newer entry in this batch
                            // and tell the caller to discard the older tail of `self.buf`.
                            replaced_prev_tail = true;
                            last_kept = Some(i);
                        }
                        continue;
                    }
                    Some(prev) => {
                        prev.clear();
                        prev.push_str(key);
                        last_kept = Some(i);
                    }
                    None => {
                        self.last_key = Some(key.to_string());
                        last_kept = Some(i);
                    }
                }
            }
            batch.retain_indices(|i| keep[i]);
            if batch.is_empty() {
                self.release_budget(approx_bytes);
                continue;
            }
            return Ok(Some((batch, approx_bytes, replaced_prev_tail)));
        }
    }

    /// Fill the buffer until `self.cursor < self.safe_len()` (at least one
    /// verified row ready) or the side is exhausted. Enforces ascending key
    /// order and keeps the latest entry for same-key duplicates both within
    /// and across batch boundaries.
    async fn ensure_filled(&mut self) -> Result<bool, String> {
        loop {
            if self.cursor < self.safe_len() {
                return Ok(true);
            }
            if !self.has_buffered() {
                if let Some((next, next_bytes)) = self.staged.take() {
                    self.buf = next;
                    let old_bytes = std::mem::replace(&mut self.buf_bytes, next_bytes);
                    self.release_budget(old_bytes);
                    self.cursor = 0;
                    continue;
                }
                if self.closed {
                    if self.buf_bytes > 0 {
                        self.buf = ObjectPage::new();
                        let old_bytes = std::mem::take(&mut self.buf_bytes);
                        self.release_budget(old_bytes);
                    }
                    return Ok(false);
                }
                match self.recv_validated_batch().await? {
                    Some((batch, batch_bytes, _)) => {
                        self.buf = batch;
                        let old_bytes = std::mem::replace(&mut self.buf_bytes, batch_bytes);
                        self.release_budget(old_bytes);
                        self.cursor = 0;
                        continue;
                    }
                    None => {
                        if self.buf_bytes > 0 {
                            self.buf = ObjectPage::new();
                            let old_bytes = std::mem::take(&mut self.buf_bytes);
                            self.release_budget(old_bytes);
                        }
                        return Ok(false);
                    }
                }
            }
            // Positioned on the single last row of `self.buf` with `staged == None`
            // and `!self.closed`: peek the next batch to see if it repeats this key.
            debug_assert_eq!(self.cursor + 1, self.buf.len());
            match self.recv_validated_batch().await? {
                Some((next, next_bytes, true)) => {
                    // The next batch starts with the exact same key as `buf`'s
                    // last row: drop the stale last row and keep the newer one.
                    self.buf = next;
                    let old_bytes = std::mem::replace(&mut self.buf_bytes, next_bytes);
                    self.release_budget(old_bytes);
                    self.cursor = 0;
                }
                Some((next, next_bytes, false)) => {
                    self.staged = Some((next, next_bytes));
                    return Ok(true);
                }
                None => return Ok(true),
            }
        }
    }
}

impl Drop for DiffSideStream {
    fn drop(&mut self) {
        let b1 = std::mem::take(&mut self.buf_bytes);
        let b2 = self.staged.take().map_or(0, |(_, bytes)| bytes);
        self.release_budget(b1.saturating_add(b2));
    }
}

/// Private module enforcing compile-time encapsulation of `DiffRowSink`'s
/// columnar buffer, row flush threshold, and trailing-equal counter so merge
/// loops can never bypass `DIFF_SINK_MAX_KEY_BYTES`.
mod sink {
    use super::{DIFF_RANGE_FLUSH_ROWS, DIFF_SINK_MAX_KEY_BYTES, DiffTally, RowOut};
    use crate::core::{self, DiffColumnBatch, ObjectPage};

    /// Buffered streaming row sink: differing rows accumulate in a columnar
    /// `DiffColumnBatch` in merge (key) order and flush as columnar batches.
    pub(in crate::data_map) struct DiffRowSink {
        buf: DiffColumnBatch,
        pub(in crate::data_map) tally: DiffTally,
        /// Rows a flushed batch holds.
        flush_rows: usize,
        /// Equal keys counted after the last differing row pushed into `buf` (or
        /// after the last emitted batch/progress marker). Folded into
        /// `buf.equal_count` on the next differing row, or emitted on a progress
        /// marker / end-of-range marker.
        trailing_equal: usize,
    }

    impl DiffRowSink {
        pub(in crate::data_map) fn for_range(compare: core::CompareMode) -> Self {
            Self::with_flush_rows(compare, DIFF_RANGE_FLUSH_ROWS)
        }

        fn with_flush_rows(compare: core::CompareMode, flush_rows: usize) -> Self {
            Self {
                buf: DiffColumnBatch::new_for(compare == core::CompareMode::Checksum),
                tally: DiffTally::default(),
                flush_rows,
                trailing_equal: 0,
            }
        }

        #[inline(always)]
        fn ensure_reserved(&mut self) {
            if self.buf.is_empty() && self.buf.status.capacity() == 0 {
                let init = self.flush_rows.min(256);
                self.buf.reserve_rows(init, init * 48);
            }
        }

        /// Fold equal keys strictly before a newly pushed differing row into
        /// `buf` so committing `buf` (and advancing `resume_after` to
        /// `buf.last_key()`) accounts for them in lockstep.
        #[inline(always)]
        fn claim_equal_for_diff(&mut self) {
            if self.trailing_equal > 0 {
                self.buf.equal_count += self.trailing_equal;
                self.trailing_equal = 0;
            }
        }

        /// Prepare the sink once before a contiguous one-sided drain loop so
        /// the inner loop touches only the columnar arena.
        #[inline(always)]
        pub(super) fn prepare_diff_drain(&mut self) {
            self.ensure_reserved();
            self.claim_equal_for_diff();
        }

        /// Amortized page-boundary row budget for a tight merge loop:
        /// - Short-key fast path (99.9% of workloads): when adding the entire
        ///   incoming page's key bytes stays below `DIFF_SINK_MAX_KEY_BYTES`,
        ///   returns the full remaining row headroom so the inner loop checks
        ///   only a single register counter with zero per-row byte overhead.
        /// - Long-key path: caps the chunk stride conservatively so `buf`
        ///   flushes cleanly at `~DIFF_SINK_MAX_KEY_BYTES` (`2 MiB`) instead of
        ///   accumulating `8 MiB` before `flush_rows`.
        #[inline(always)]
        pub(super) fn row_budget_for_page(&self, page_rows: usize, page_key_bytes: usize) -> usize {
            let rem_rows = self.flush_rows.saturating_sub(self.buf.len());
            if rem_rows == 0 {
                return 0;
            }
            let cur_bytes = self.buf.key_bytes_len();
            if cur_bytes.saturating_add(page_key_bytes) < DIFF_SINK_MAX_KEY_BYTES {
                return rem_rows;
            }
            let rem_bytes = DIFF_SINK_MAX_KEY_BYTES.saturating_sub(cur_bytes);
            if rem_bytes == 0 {
                return 0;
            }
            let avg_key = (page_key_bytes / page_rows.max(1)).max(1);
            (rem_bytes / avg_key).clamp(1, 256).min(rem_rows)
        }

        /// Push a left-only row inside a pre-prepared one-sided drain loop.
        #[inline(always)]
        pub(super) fn push_left_only_prepared(&mut self, page: &ObjectPage, idx: usize, rel: &str) {
            self.tally.plus += 1;
            self.buf.push_left_only(page, idx, rel);
        }

        /// Push a right-only row inside a pre-prepared one-sided drain loop.
        #[inline(always)]
        pub(super) fn push_right_only_prepared(
            &mut self,
            page: &ObjectPage,
            idx: usize,
            rel: &str,
        ) {
            self.tally.minus += 1;
            self.buf.push_right_only(page, idx, rel);
        }

        /// Push a left-only row from a two-sided merge loop.
        #[inline(always)]
        pub(super) fn push_left_only(&mut self, page: &ObjectPage, idx: usize, rel: &str) {
            self.ensure_reserved();
            self.claim_equal_for_diff();
            self.tally.plus += 1;
            self.buf.push_left_only(page, idx, rel);
        }

        /// Push a right-only row from a two-sided merge loop.
        #[inline(always)]
        pub(super) fn push_right_only(&mut self, page: &ObjectPage, idx: usize, rel: &str) {
            self.ensure_reserved();
            self.claim_equal_for_diff();
            self.tally.minus += 1;
            self.buf.push_right_only(page, idx, rel);
        }

        /// Push a changed (`*`) row from a two-sided merge loop.
        #[inline(always)]
        pub(super) fn push_changed(
            &mut self,
            left: &ObjectPage,
            li: usize,
            right: &ObjectPage,
            ri: usize,
            rel: &str,
        ) {
            self.ensure_reserved();
            self.claim_equal_for_diff();
            self.tally.astrisk += 1;
            self.buf.push_changed(left, li, right, ri, rel);
        }

        /// Count an equal key; it is never written.
        #[inline(always)]
        pub(super) fn push_equal(&mut self) {
            self.tally.equal += 1;
            self.trailing_equal += 1;
        }

        /// Count `n` consecutive equal keys; they are never written.
        #[inline(always)]
        pub(super) fn push_equal_n(&mut self, n: usize) {
            self.tally.equal += n;
            self.trailing_equal += n;
        }

        #[inline(always)]
        pub(super) fn has_trailing_equal(&self) -> bool {
            self.trailing_equal > 0
        }

        #[inline(always)]
        pub(super) fn should_flush(&self) -> bool {
            self.buf.len() >= self.flush_rows || self.buf.key_bytes_len() >= DIFF_SINK_MAX_KEY_BYTES
        }

        /// Flush buffered diff rows when either the row or key-byte ceiling is
        /// reached; returns `Ok(true)` iff a batch was emitted.
        #[inline]
        pub(super) async fn maybe_flush(
            &mut self,
            writer_tx: &mut impl RowOut,
        ) -> Result<bool, String> {
            if self.should_flush() {
                let track_checksum = self.buf.track_checksum;
                // Swap in a 0-byte empty batch before awaiting `writer_tx.send`:
                // parked diff ranges waiting on `DIFF_OUTPUT_BUDGET` hold zero
                // pre-allocated buffer memory until they actually resume pushing.
                let batch =
                    std::mem::replace(&mut self.buf, DiffColumnBatch::new_for(track_checksum));
                writer_tx.send(batch).await?;
                return Ok(true);
            }
            Ok(false)
        }

        /// Flush any pending diff rows, then emit a checkpoint progress marker
        /// carrying any trailing equal count past the last flushed diff row.
        pub(super) async fn flush_progress(
            &mut self,
            writer_tx: &mut impl RowOut,
            last_equal_rel: String,
        ) -> Result<(), String> {
            self.flush_all(writer_tx).await?;
            if self.trailing_equal > 0 {
                let eq = std::mem::take(&mut self.trailing_equal);
                writer_tx
                    .send(DiffColumnBatch::progress_marker_with_equal(
                        last_equal_rel,
                        eq,
                    ))
                    .await?;
            }
            Ok(())
        }

        /// Flush all remaining rows for a range, followed by an equal-only
        /// sentinel if equal keys trailed the final differing row.
        pub(super) async fn finish_range(
            &mut self,
            writer_tx: &mut impl RowOut,
        ) -> Result<(), String> {
            self.flush_all(writer_tx).await?;
            if self.trailing_equal > 0 {
                let eq = std::mem::take(&mut self.trailing_equal);
                writer_tx.send(DiffColumnBatch::equal_only(eq)).await?;
            }
            Ok(())
        }

        pub(in crate::data_map) async fn flush_all(
            &mut self,
            writer_tx: &mut impl RowOut,
        ) -> Result<(), String> {
            if !self.buf.is_empty() {
                let track_checksum = self.buf.track_checksum;
                let batch =
                    std::mem::replace(&mut self.buf, DiffColumnBatch::new_for(track_checksum));
                writer_tx.send(batch).await?;
            }
            Ok(())
        }
    }
}

pub(super) use sink::DiffRowSink;

/// What a merge classified (and received), summed over a diff's ranges.
#[derive(Debug, Default, Clone, Copy)]
pub struct DiffTally {
    pub plus: usize,
    pub minus: usize,
    pub astrisk: usize,
    pub equal: usize,
    pub received_objects: usize,
}

impl DiffTally {
    pub fn add(&mut self, other: &DiffTally) {
        self.plus += other.plus;
        self.minus += other.minus;
        self.astrisk += other.astrisk;
        self.equal += other.equal;
        self.received_objects += other.received_objects;
    }
}

/// Where a merge hands its flushed row batches, in key order.
pub(super) trait RowOut: Send {
    fn send(
        &mut self,
        batch: DiffWriteBatch,
    ) -> impl std::future::Future<Output = Result<(), String>> + Send;
    /// The consumer is gone (the writer stopped on an error).
    fn is_closed(&self) -> bool;
}

impl RowOut for tokio::sync::mpsc::Sender<DiffWriteBatch> {
    async fn send(&mut self, batch: DiffWriteBatch) -> Result<(), String> {
        send_to_writer(self, batch).await
    }

    fn is_closed(&self) -> bool {
        tokio::sync::mpsc::Sender::is_closed(self)
    }
}

/// Rows a diff range's batch holds before flushing to SegmentOrder.
const DIFF_RANGE_FLUSH_ROWS: usize = 1024;

/// Marks a merge error caused by a side's keys arriving out of order.
pub(crate) const DIFF_ORDER_VIOLATION: &str = "out of order";

/// Batches queued between the merge task and the Parquet writer loop.
pub(super) const DIFF_WRITE_PIPELINE_CAP: usize = 4;

/// A flushed columnar diff batch on its way to the Parquet writer loop.
type DiffWriteBatch = DiffColumnBatch;

/// Hand a flushed batch to the Parquet writer loop.
async fn send_to_writer(
    writer_tx: &tokio::sync::mpsc::Sender<DiffWriteBatch>,
    batch: DiffWriteBatch,
) -> Result<(), String> {
    writer_tx
        .send(batch)
        .await
        .map_err(|_| "diff Parquet writer stopped (write error)".to_string())
}

/// `key` without its side's listing prefix (every listed key starts with it).
#[inline]
fn relative(key: &str, strip: usize) -> &str {
    key.get(strip..).unwrap_or(key)
}

const LCP_SKIP_MIN_BYTES: usize = 8;
const LCP_SUBBLOCK_ROWS: usize = 64;

use crate::utils::common_prefix_len;

/// Sound ultrametric common-prefix lower bound over two strictly ascending key
/// slices `L[li..l_end)` and `R[ri..r_end)` (with optional per-side prefix
/// strip). Every key in both slices is guaranteed to have length >= `p` and
/// identical leading `p` bytes in its stripped representation, so comparing
/// `&lk.as_bytes()[p..]` vs `&rk.as_bytes()[p..]` is 100% equivalent to
/// `lk.cmp(rk)`.
#[inline]
#[allow(clippy::too_many_arguments)]
fn bracket_lcp_stripped(
    left: &ObjectPage,
    li: usize,
    l_end: usize,
    strip_l: usize,
    right: &ObjectPage,
    ri: usize,
    r_end: usize,
    strip_r: usize,
) -> usize {
    if li >= l_end || ri >= r_end {
        return 0;
    }
    let raw_l0 = left.key(li);
    let raw_l1 = left.key(l_end - 1);
    let raw_r0 = right.key(ri);
    let raw_r1 = right.key(r_end - 1);
    if strip_l > 0
        && (raw_l0.len() < strip_l
            || raw_l1.len() < strip_l
            || raw_l0.as_bytes()[..strip_l] != raw_l1.as_bytes()[..strip_l]
            || !raw_l0.is_char_boundary(strip_l))
    {
        return 0;
    }
    if strip_r > 0
        && (raw_r0.len() < strip_r
            || raw_r1.len() < strip_r
            || raw_r0.as_bytes()[..strip_r] != raw_r1.as_bytes()[..strip_r]
            || !raw_r0.is_char_boundary(strip_r))
    {
        return 0;
    }
    let l0 = if strip_l == 0 {
        raw_l0.as_bytes()
    } else {
        &raw_l0.as_bytes()[strip_l..]
    };
    let l1 = if strip_l == 0 {
        raw_l1.as_bytes()
    } else {
        &raw_l1.as_bytes()[strip_l..]
    };
    let r0 = if strip_r == 0 {
        raw_r0.as_bytes()
    } else {
        &raw_r0.as_bytes()[strip_r..]
    };
    let r1 = if strip_r == 0 {
        raw_r1.as_bytes()
    } else {
        &raw_r1.as_bytes()[strip_r..]
    };
    let pl = common_prefix_len(l0, l1);
    if pl < LCP_SKIP_MIN_BYTES {
        return 0;
    }
    let pr = common_prefix_len(r0, r1);
    let bound = pl.min(pr);
    if bound < LCP_SKIP_MIN_BYTES {
        return 0;
    }
    let p = common_prefix_len(&l0[..bound], &r0[..bound]);
    if p >= LCP_SKIP_MIN_BYTES { p } else { 0 }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn merge_same_prefix_fast_md5_slice<const USE_LCP: bool>(
    left: &ObjectPage,
    right: &ObjectPage,
    li: &mut usize,
    ri: &mut usize,
    l_end: usize,
    r_end: usize,
    strip: (usize, usize),
    no_strip: bool,
    lcp: usize,
    sink: &mut DiffRowSink,
    budget: &mut usize,
    iter_equal: &mut usize,
    iter_last_eq_idx: &mut Option<usize>,
) {
    while *li < l_end && *ri < r_end && *budget > 0 {
        let lk = left.key(*li);
        let rk = right.key(*ri);
        let ord = if USE_LCP {
            crate::utils::bytes_cmp_fast(&lk.as_bytes()[lcp..], &rk.as_bytes()[lcp..])
        } else {
            crate::utils::bytes_cmp_fast(lk.as_bytes(), rk.as_bytes())
        };
        match ord {
            std::cmp::Ordering::Less => {
                let rel = if no_strip { lk } else { relative(lk, strip.0) };
                sink.push_left_only(left, *li, rel);
                *budget -= 1;
                *li += 1;
            }
            std::cmp::Ordering::Greater => {
                let rel = if no_strip { rk } else { relative(rk, strip.1) };
                sink.push_right_only(right, *ri, rel);
                *budget -= 1;
                *ri += 1;
            }
            std::cmp::Ordering::Equal => {
                if left.sizes[*li] == right.sizes[*ri]
                    && left.etag_parts[*li] == right.etag_parts[*ri]
                    && left.etag_md5_at(*li) == right.etag_md5_at(*ri)
                {
                    sink.push_equal();
                    *iter_equal += 1;
                    *iter_last_eq_idx = Some(*li);
                } else {
                    let rel = if no_strip { lk } else { relative(lk, strip.0) };
                    sink.push_changed(left, *li, right, *ri, rel);
                    *budget -= 1;
                }
                *li += 1;
                *ri += 1;
            }
        }
    }
}

/// Synchronous unaligned two-way merge for one page slice, extracted out of
/// `async fn merge_diff_streams` so the aligned `memcmp` fast path keeps a
/// compact state machine and L1 instruction cache footprint.
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn merge_unaligned_page(
    left: &ObjectPage,
    right: &ObjectPage,
    li: &mut usize,
    ri: &mut usize,
    l_len: usize,
    r_len: usize,
    strip: (usize, usize),
    same_prefix: bool,
    no_strip: bool,
    fast_md5: bool,
    compare: core::CompareMode,
    sink: &mut DiffRowSink,
    budget: &mut usize,
) -> (usize, Option<usize>) {
    let mut iter_equal = 0usize;
    let mut iter_last_eq_idx: Option<usize> = None;
    if same_prefix && fast_md5 {
        let page_lcp = bracket_lcp_stripped(left, *li, l_len, 0, right, *ri, r_len, 0);
        if page_lcp > 0 {
            merge_same_prefix_fast_md5_slice::<true>(
                left,
                right,
                li,
                ri,
                l_len,
                r_len,
                strip,
                no_strip,
                page_lcp,
                sink,
                budget,
                &mut iter_equal,
                &mut iter_last_eq_idx,
            );
        } else if (l_len - *li) > LCP_SUBBLOCK_ROWS && (r_len - *ri) > LCP_SUBBLOCK_ROWS {
            let mut zero_streak = 0u8;
            while *li < l_len && *ri < r_len && *budget > 0 {
                let l_end = (*li + LCP_SUBBLOCK_ROWS).min(l_len);
                let r_end = (*ri + LCP_SUBBLOCK_ROWS).min(r_len);
                let blk_lcp = bracket_lcp_stripped(left, *li, l_end, 0, right, *ri, r_end, 0);
                if blk_lcp > 0 {
                    zero_streak = 0;
                    merge_same_prefix_fast_md5_slice::<true>(
                        left,
                        right,
                        li,
                        ri,
                        l_end,
                        r_end,
                        strip,
                        no_strip,
                        blk_lcp,
                        sink,
                        budget,
                        &mut iter_equal,
                        &mut iter_last_eq_idx,
                    );
                } else {
                    zero_streak += 1;
                    if zero_streak >= 2 {
                        merge_same_prefix_fast_md5_slice::<false>(
                            left,
                            right,
                            li,
                            ri,
                            l_len,
                            r_len,
                            strip,
                            no_strip,
                            0,
                            sink,
                            budget,
                            &mut iter_equal,
                            &mut iter_last_eq_idx,
                        );
                        break;
                    }
                    merge_same_prefix_fast_md5_slice::<false>(
                        left,
                        right,
                        li,
                        ri,
                        l_end,
                        r_end,
                        strip,
                        no_strip,
                        0,
                        sink,
                        budget,
                        &mut iter_equal,
                        &mut iter_last_eq_idx,
                    );
                }
            }
        } else {
            merge_same_prefix_fast_md5_slice::<false>(
                left,
                right,
                li,
                ri,
                l_len,
                r_len,
                strip,
                no_strip,
                0,
                sink,
                budget,
                &mut iter_equal,
                &mut iter_last_eq_idx,
            );
        }
    } else {
        let page_lcp = bracket_lcp_stripped(left, *li, l_len, strip.0, right, *ri, r_len, strip.1);
        while *li < l_len && *ri < r_len && *budget > 0 {
            let lk = if no_strip {
                left.key(*li)
            } else {
                relative(left.key(*li), strip.0)
            };
            let rk = if no_strip {
                right.key(*ri)
            } else {
                relative(right.key(*ri), strip.1)
            };
            let ord = if page_lcp > 0 {
                crate::utils::bytes_cmp_fast(&lk.as_bytes()[page_lcp..], &rk.as_bytes()[page_lcp..])
            } else {
                crate::utils::bytes_cmp_fast(lk.as_bytes(), rk.as_bytes())
            };
            match ord {
                std::cmp::Ordering::Less => {
                    sink.push_left_only(left, *li, lk);
                    *budget -= 1;
                    *li += 1;
                }
                std::cmp::Ordering::Greater => {
                    sink.push_right_only(right, *ri, rk);
                    *budget -= 1;
                    *ri += 1;
                }
                std::cmp::Ordering::Equal => {
                    let equal = if fast_md5 {
                        left.sizes[*li] == right.sizes[*ri]
                            && left.etag_parts[*li] == right.etag_parts[*ri]
                            && left.etag_md5_at(*li) == right.etag_md5_at(*ri)
                    } else {
                        ObjectPage::pair_is_equal(compare, left, *li, right, *ri)
                    };
                    if equal {
                        sink.push_equal();
                        iter_equal += 1;
                        iter_last_eq_idx = Some(*li);
                    } else {
                        sink.push_changed(left, *li, right, *ri, lk);
                        *budget -= 1;
                    }
                    *li += 1;
                    *ri += 1;
                }
            }
        }
    }
    (iter_equal, iter_last_eq_idx)
}

/// Merge the two ordered diff streams into the columnar sink, handing flushed
/// batches to the Parquet writer loop with zero per-row heap allocations.
#[allow(clippy::too_many_arguments)]
pub(super) async fn merge_diff_streams(
    left: &mut DiffSideStream,
    right: &mut DiffSideStream,
    strip: (usize, usize),
    same_prefix: bool,
    compare: core::CompareMode,
    writer_tx: &mut impl RowOut,
    sink: &mut DiffRowSink,
    aborted: &(dyn Fn() -> bool + Send + Sync),
) -> Result<(), String> {
    const EQUAL_PROGRESS_INTERVAL: usize = 4_096;
    let no_strip = strip == (0, 0);
    let mut equal_since_progress = 0usize;
    let mut last_equal_rel: Option<String> = None;
    loop {
        if aborted() {
            return Err(
                "run aborted before both sides finished listing; a partial diff would \
                 classify unread keys as one-sided"
                    .to_string(),
            );
        }
        if writer_tx.is_closed() {
            return Err("diff Parquet writer stopped (write error)".to_string());
        }
        let has_left = left.ensure_filled().await?;
        let has_right = right.ensure_filled().await?;

        match (has_left, has_right) {
            (false, false) => break,
            (true, false) => {
                let mut li = left.cursor;
                let l_len = left.safe_len();
                let budget = sink.row_budget_for_page(l_len - li, left.buf.key_bytes_len());
                let end = li + (l_len - li).min(budget);
                if li < end {
                    sink.prepare_diff_drain();
                }
                while li < end {
                    let rel = if no_strip {
                        left.buf.key(li)
                    } else {
                        relative(left.buf.key(li), strip.0)
                    };
                    sink.push_left_only_prepared(&left.buf, li, rel);
                    li += 1;
                }
                left.cursor = li;
                if sink.maybe_flush(writer_tx).await? && !sink.has_trailing_equal() {
                    equal_since_progress = 0;
                    last_equal_rel = None;
                }
            }
            (false, true) => {
                let mut ri = right.cursor;
                let r_len = right.safe_len();
                let budget = sink.row_budget_for_page(r_len - ri, right.buf.key_bytes_len());
                let end = ri + (r_len - ri).min(budget);
                if ri < end {
                    sink.prepare_diff_drain();
                }
                while ri < end {
                    let rel = if no_strip {
                        right.buf.key(ri)
                    } else {
                        relative(right.buf.key(ri), strip.1)
                    };
                    sink.push_right_only_prepared(&right.buf, ri, rel);
                    ri += 1;
                }
                right.cursor = ri;
                if sink.maybe_flush(writer_tx).await? && !sink.has_trailing_equal() {
                    equal_since_progress = 0;
                    last_equal_rel = None;
                }
            }
            (true, true) => {
                let mut li = left.cursor;
                let mut ri = right.cursor;
                let l_len = left.safe_len();
                let r_len = right.safe_len();
                let fast_md5 = compare != core::CompareMode::Size
                    && left.buf.has_fast_md5()
                    && right.buf.has_fast_md5();

                // Vectorized SIMD `memcmp` fast path when both aligned pages share
                // identical prefixes (including `"" == ""` and `data/ == data/`)
                // and carry identical key arenas: skips 100% of per-row key compares!
                if same_prefix
                    && li == 0
                    && ri == 0
                    && l_len > 0
                    && l_len == r_len
                    && left.buf.len() == right.buf.len()
                    && crate::utils::bytes_eq_fast(&left.buf.key_data, &right.buf.key_data)
                    && crate::utils::i32_slice_eq_fast(
                        &left.buf.key_offsets,
                        &right.buf.key_offsets,
                    )
                {
                    if compare == core::CompareMode::Size
                        && crate::utils::u64_slice_eq_fast(
                            &left.buf.sizes[..l_len],
                            &right.buf.sizes[..l_len],
                        )
                    {
                        sink.push_equal_n(l_len);
                        equal_since_progress += l_len;
                        let tail_k = if no_strip {
                            left.buf.key(l_len - 1)
                        } else {
                            relative(left.buf.key(l_len - 1), strip.0)
                        };
                        left.cursor = l_len;
                        right.cursor = r_len;
                        if equal_since_progress >= EQUAL_PROGRESS_INTERVAL {
                            sink.flush_progress(writer_tx, tail_k.to_string()).await?;
                            equal_since_progress = 0;
                            last_equal_rel = None;
                        } else {
                            match last_equal_rel.as_mut() {
                                Some(buf) => {
                                    buf.clear();
                                    buf.push_str(tail_k);
                                }
                                None => last_equal_rel = Some(tail_k.to_string()),
                            }
                        }
                        continue;
                    }
                    if fast_md5
                        && crate::utils::u64_slice_eq_fast(
                            &left.buf.sizes[..l_len],
                            &right.buf.sizes[..l_len],
                        )
                        && crate::utils::u16_slice_eq_fast(
                            &left.buf.etag_parts[..l_len],
                            &right.buf.etag_parts[..l_len],
                        )
                        && crate::utils::bytes_eq_fast(
                            &left.buf.etag_md5[..l_len * 16],
                            &right.buf.etag_md5[..l_len * 16],
                        )
                    {
                        sink.push_equal_n(l_len);
                        equal_since_progress += l_len;
                        let tail_k = if no_strip {
                            left.buf.key(l_len - 1)
                        } else {
                            relative(left.buf.key(l_len - 1), strip.0)
                        };
                        left.cursor = l_len;
                        right.cursor = r_len;
                        if equal_since_progress >= EQUAL_PROGRESS_INTERVAL {
                            sink.flush_progress(writer_tx, tail_k.to_string()).await?;
                            equal_since_progress = 0;
                            last_equal_rel = None;
                        } else {
                            match last_equal_rel.as_mut() {
                                Some(buf) => {
                                    buf.clear();
                                    buf.push_str(tail_k);
                                }
                                None => last_equal_rel = Some(tail_k.to_string()),
                            }
                        }
                        continue;
                    }
                    // Identical keys, some differing metadata: tight SoA scan touching
                    // key strings ONLY on differing rows.
                    if compare == core::CompareMode::Size || fast_md5 {
                        let ls = &left.buf.sizes;
                        let rs = &right.buf.sizes;
                        let lp = &left.buf.etag_parts;
                        let rp = &right.buf.etag_parts;
                        let size_only = compare == core::CompareMode::Size;
                        let mut budget =
                            sink.row_budget_for_page(l_len - li, left.buf.key_bytes_len());
                        let mut iter_equal = 0usize;
                        let mut iter_last_eq_idx: Option<usize> = None;
                        if budget > 0 {
                            while li < l_len {
                                let same = if size_only {
                                    ls[li] == rs[li]
                                } else {
                                    ls[li] == rs[li]
                                        && lp[li] == rp[li]
                                        && left.buf.etag_md5_at(li) == right.buf.etag_md5_at(li)
                                };
                                if same {
                                    sink.push_equal();
                                    iter_equal += 1;
                                    iter_last_eq_idx = Some(li);
                                } else {
                                    let k = if no_strip {
                                        left.buf.key(li)
                                    } else {
                                        relative(left.buf.key(li), strip.0)
                                    };
                                    sink.push_changed(&left.buf, li, &right.buf, li, k);
                                    budget -= 1;
                                    if budget == 0 {
                                        li += 1;
                                        break;
                                    }
                                }
                                li += 1;
                            }
                        }
                        left.cursor = li;
                        right.cursor = li;
                        equal_since_progress += iter_equal;
                        if let Some(idx) = iter_last_eq_idx {
                            let k = if no_strip {
                                left.buf.key(idx)
                            } else {
                                relative(left.buf.key(idx), strip.0)
                            };
                            match last_equal_rel.as_mut() {
                                Some(buf) => {
                                    buf.clear();
                                    buf.push_str(k);
                                }
                                None => last_equal_rel = Some(k.to_string()),
                            }
                        }
                        if sink.maybe_flush(writer_tx).await? && !sink.has_trailing_equal() {
                            equal_since_progress = 0;
                            last_equal_rel = None;
                        }
                        if equal_since_progress >= EQUAL_PROGRESS_INTERVAL {
                            if let Some(k) = last_equal_rel.take() {
                                sink.flush_progress(writer_tx, k).await?;
                            } else {
                                sink.flush_all(writer_tx).await?;
                            }
                            equal_since_progress = 0;
                        }
                        continue;
                    }
                }

                let mut budget = sink.row_budget_for_page(
                    (l_len - li).max(r_len - ri),
                    left.buf.key_bytes_len().max(right.buf.key_bytes_len()),
                );
                let (iter_equal, iter_last_eq_idx) = merge_unaligned_page(
                    &left.buf,
                    &right.buf,
                    &mut li,
                    &mut ri,
                    l_len,
                    r_len,
                    strip,
                    same_prefix,
                    no_strip,
                    fast_md5,
                    compare,
                    sink,
                    &mut budget,
                );
                left.cursor = li;
                right.cursor = ri;
                equal_since_progress += iter_equal;
                if let Some(idx) = iter_last_eq_idx {
                    let k = if no_strip {
                        left.buf.key(idx)
                    } else {
                        relative(left.buf.key(idx), strip.0)
                    };
                    match last_equal_rel.as_mut() {
                        Some(buf) => {
                            buf.clear();
                            buf.push_str(k);
                        }
                        None => last_equal_rel = Some(k.to_string()),
                    }
                }
                if sink.maybe_flush(writer_tx).await? && !sink.has_trailing_equal() {
                    equal_since_progress = 0;
                    last_equal_rel = None;
                }
                if equal_since_progress >= EQUAL_PROGRESS_INTERVAL {
                    if let Some(k) = last_equal_rel.take() {
                        sink.flush_progress(writer_tx, k).await?;
                    } else {
                        sink.flush_all(writer_tx).await?;
                    }
                    equal_since_progress = 0;
                }
            }
        }
    }
    if aborted() {
        return Err(
            "run aborted while the last segment of a side was listing; a partial diff \
             would classify unread keys as one-sided"
                .to_string(),
        );
    }
    Ok(())
}

/// Outcome of one diff merge run. Counter fields are public for callers
/// (benchmarks, reports); prefix stats stay internal and feed the KS file.
#[derive(Debug)]
pub struct DiffMergeOutcome {
    pub rows: usize,
    pub plus: usize,
    pub minus: usize,
    pub astrisk: usize,
    pub equal: usize,
    /// Changed pairs proven equal by their checksums (counted in `equal`).
    pub verified_equal: usize,
    /// Changed pairs the checksums could not settle.
    pub unverified: usize,
    pub received_objects: usize,
    pub bytes_total: u64,
    pub(super) prefix_stats: PrefixStats,
    /// Unrotated final open Parquet part's exact delta metadata (`min_key`/`max_key`,
    /// delta `diff`, `data_bytes`, `prefix_sketch`).
    pub(super) open_part: core::OutputPart,
}

/// Settles a changed pair by its stored checksums, given the key relative
/// to both prefixes: `Some(true)` equal, `Some(false)` different, `None`
/// inconclusive.
pub type ChecksumVerifier =
    Arc<dyn Fn(String) -> futures_util::future::BoxFuture<'static, Option<bool>> + Send + Sync>;

/// Post-merge diff verification options.
#[derive(Clone, Default)]
pub struct DiffOptions {
    /// Required for `CompareMode::Checksum`.
    pub verifier: Option<ChecksumVerifier>,
    /// Maximum concurrent checksum verification tasks (`0` uses default `AUTO_CEILING`).
    pub verify_concurrency: usize,
}

/// Most checksum verifications in flight (a pair holds one HeadObject a
/// side): each HeadObject also takes a slot of its side's request window,
/// which is what bounds requests (`-c`, the endpoint's pushback); this
/// bounds the tasks kept waiting for one.
const CHECKSUM_VERIFY_CONCURRENCY: usize = crate::window::AUTO_CEILING;

/// Batches whose verifications may run ahead of the batch being written: a
/// pair the endpoint answers late holds back the writing of its batch, not
/// the verification of the pairs after it.
const CHECKSUM_VERIFY_AHEAD_BATCHES: usize = 8;

/// The writer stage's error when the run stopped it.
const DIFF_ABORTED: &str = "diff aborted";

/// Where the writer stage takes its batches from.
enum WriterSource {
    /// The merge (no checksum verification).
    Direct(tokio::sync::mpsc::Receiver<DiffWriteBatch>),
    /// The verification stage.
    Verified(tokio::sync::mpsc::Receiver<VerifyingBatch>),
}

impl WriterSource {
    #[inline]
    fn try_next(&mut self) -> Result<VerifyingBatch, tokio::sync::mpsc::error::TryRecvError> {
        match self {
            WriterSource::Direct(rx) => rx.try_recv().map(VerifyingBatch::unverified),
            WriterSource::Verified(rx) => rx.try_recv(),
        }
    }

    async fn next(&mut self) -> Option<VerifyingBatch> {
        match self {
            WriterSource::Direct(rx) => rx.recv().await.map(VerifyingBatch::unverified),
            WriterSource::Verified(rx) => rx.recv().await,
        }
    }
}

/// Fallback poll interval for callers without a `Notify` signal (unit tests).
const ABORT_POLL: Duration = Duration::from_millis(50);

/// Resolves as soon as `aborted()` turns true — instantaneously via `notify`
/// on production runs, or polled every `ABORT_POLL` when `notify` is `None`.
async fn aborted_signal(
    aborted: &(dyn Fn() -> bool + Send + Sync),
    notify: Option<&Arc<tokio::sync::Notify>>,
) {
    if let Some(n) = notify {
        loop {
            let fut = n.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            if aborted() {
                return;
            }
            fut.await;
            if aborted() {
                return;
            }
        }
    } else {
        while !aborted() {
            tokio::time::sleep(ABORT_POLL).await;
        }
    }
}

/// A pair's verification task, cancelled when dropped unsettled.
struct Verification(tokio::task::JoinHandle<Option<bool>>);

impl Drop for Verification {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A batch on its way to the writer, its checksum verifications started.
struct VerifyingBatch {
    batch: DiffWriteBatch,
    /// The candidates' rows and their verifications (`None`: not started or skipped).
    verdicts: Vec<(usize, Option<Verification>)>,
}

impl VerifyingBatch {
    fn unverified(batch: DiffWriteBatch) -> Self {
        Self {
            batch,
            verdicts: Vec::new(),
        }
    }

    async fn start(
        batch: DiffWriteBatch,
        verifier: &ChecksumVerifier,
        slots: &Arc<tokio::sync::Semaphore>,
        aborted: &(dyn Fn() -> bool + Send + Sync),
        notify: Option<&Arc<tokio::sync::Notify>>,
        stop: impl Future<Output = ()>,
    ) -> Self {
        let mut verdicts = Vec::new();
        let stop = stop;
        tokio::pin!(stop);
        let abort_fut = aborted_signal(aborted, notify);
        tokio::pin!(abort_fut);
        let mut stopped = false;
        for i in 0..batch.len() {
            if batch.status_at(i) != DIFF_STATUS_CHANGED
                || batch.left_size[i] != batch.right_size[i]
            {
                continue;
            }
            if !batch.is_checksum_candidate(i) {
                verdicts.push((i, None));
                continue;
            }
            if stopped || aborted() {
                verdicts.push((i, None));
                continue;
            }
            let slot = tokio::select! {
                slot = Arc::clone(slots).acquire_owned() => {
                    slot.expect("verification slots are never closed")
                }
                _ = &mut stop => {
                    stopped = true;
                    verdicts.push((i, None));
                    continue;
                }
                _ = &mut abort_fut => {
                    stopped = true;
                    verdicts.push((i, None));
                    continue;
                }
            };
            let verification = verifier(batch.key(i).to_string());
            let task = tokio::spawn(async move {
                let verdict = verification.await;
                drop(slot);
                verdict
            });
            verdicts.push((i, Some(Verification(task))));
        }
        Self { batch, verdicts }
    }

    async fn settle(self) -> (DiffWriteBatch, usize, usize) {
        if self.verdicts.is_empty() {
            return (self.batch, 0, 0);
        }
        let mut keep = vec![true; self.batch.len()];
        let (mut proven, mut unverified) = (0, 0);
        for (i, task) in self.verdicts {
            let verdict = match task {
                Some(mut task) => (&mut task.0).await.ok().flatten(),
                None => None,
            };
            match verdict {
                Some(true) => {
                    keep[i] = false;
                    proven += 1;
                }
                Some(false) => {}
                None => unverified += 1,
            }
        }
        let kept = if proven == 0 {
            self.batch
        } else {
            self.batch.filter_mask(&keep)
        };
        (kept, proven, unverified)
    }
}

fn open_diff_parquet(
    writer: crate::s3_output::PartWriter,
    output_config: &OutputConfig,
) -> crate::parquet_output::AsyncParquetOutput<crate::s3_output::PartWriter> {
    crate::parquet_output::AsyncParquetOutput::with_settings(
        writer,
        crate::parquet_output::Layout::Diff,
        output_config.row_group_size,
        &output_config.compression,
        output_config.compression_level,
    )
}

/// Maximum equal-key stride between durable WAL checkpoints on sparse/zero-diff
/// local `-o DIR` runs (clamped down to `rotate_rows` when `S3TL_WAL_PART_ROWS`
/// is smaller, e.g. in crash-recovery tests).
const SPARSE_DIFF_WAL_EQUAL_STEP: usize = 100_000;

pub(super) struct DiffWalRotator<'a> {
    writer: &'a mut Option<crate::parquet_output::AsyncParquetOutput<crate::s3_output::PartWriter>>,
    wal: Option<Arc<crate::checkpoint::WalCommitter>>,
    rotate_rows: usize,
    sink: PartSink,
    output_config: OutputConfig,
    current_part: &'a mut usize,
    committed_parts: &'a mut Vec<core::OutputPart>,
    last_wal_after: String,
    last_wal_equal: usize,
}

pub(super) enum DiffParquetOut<'a, W: crate::parquet_output::AsyncByteSink> {
    None,
    Borrowed(&'a mut crate::parquet_output::AsyncParquetOutput<W>),
    Rotating(DiffWalRotator<'a>),
}

impl<W: crate::parquet_output::AsyncByteSink> DiffParquetOut<'_, W> {
    fn is_some(&self) -> bool {
        match self {
            Self::None => false,
            Self::Borrowed(_) => true,
            Self::Rotating(r) => r.writer.is_some(),
        }
    }

    #[inline]
    fn needs_rotate(&self) -> bool {
        let Self::Rotating(r) = self else {
            return false;
        };
        r.writer
            .as_ref()
            .is_some_and(|p| p.total_rows() >= r.rotate_rows)
    }

    #[inline]
    fn needs_sparse_wal_checkpoint(&self, covered_equal: usize) -> bool {
        let Self::Rotating(r) = self else {
            return false;
        };
        if r.wal.is_none() {
            return false;
        }
        let delta_equal = covered_equal.saturating_sub(r.last_wal_equal);
        let equal_step = r.rotate_rows.clamp(1, SPARSE_DIFF_WAL_EQUAL_STEP);
        let Some(writer) = r.writer.as_ref() else {
            return false;
        };
        let open_rows = writer.total_rows();
        if open_rows == 0 {
            // Pure equal stretch: cheap WAL-only progress frame (0 Parquet files).
            return delta_equal >= equal_step;
        }
        // Decouple equal-key cursor advancement from creating tiny fragmented
        // Parquet parts: rotate an under-full part only once it holds a compact
        // batch (>= 10,000 rows or >= 4 MiB key bytes) after an equal stride,
        // or once total scanned keys since the last WAL commit reach `rotate_rows`.
        let compact_part =
            open_rows >= r.rotate_rows.min(10_000) || writer.total_key_bytes() >= 4 * 1024 * 1024;
        (compact_part && delta_equal >= equal_step)
            || open_rows.saturating_add(delta_equal) >= r.rotate_rows
    }

    async fn write_diff_batch(&mut self, batch: DiffColumnBatch) -> Result<(), String> {
        match self {
            Self::None => Ok(()),
            Self::Borrowed(p) => p.write_diff_batch(batch).await,
            Self::Rotating(r) => match r.writer.as_mut() {
                Some(p) => p.write_diff_batch(batch).await,
                None => Ok(()),
            },
        }
    }

    async fn maybe_rotate(
        &mut self,
        after: &str,
        covered_equal: usize,
        mut chunk: crate::checkpoint::CommittedChunk,
        force_sparse: bool,
    ) -> Result<bool, String> {
        let Self::Rotating(r) = self else {
            return Ok(false);
        };
        let Some(rows) = r.writer.as_ref().map(|p| p.total_rows()) else {
            return Ok(false);
        };
        if !force_sparse && rows < r.rotate_rows {
            return Ok(false);
        }
        if r.wal.is_some() && after <= r.last_wal_after.as_str() {
            return Ok(false);
        }
        if rows == 0 {
            if let Some(wal) = &r.wal {
                chunk.part_name.clear();
                chunk.rows = 0;
                chunk.file_bytes = 0;
                if let Some(s3_out) = r.sink.s3() {
                    let cp = wal.record_s3_diff_chunk(chunk, after);
                    let recorded_cid = cp.chunks.last().map(|c| c.chunk_id);
                    if let Err(e) = s3_out.put_checkpoint(&cp).await {
                        if matches!(e, crate::s3_output::PutCheckpointError::NotPersisted(_))
                            && let Some(cid) = recorded_cid
                        {
                            wal.unrecord_s3_chunk(cid);
                        }
                        return Err(e.into_message());
                    }
                } else {
                    let wal = Arc::clone(wal);
                    let after_owned = after.to_string();
                    tokio::task::spawn_blocking(move || {
                        wal.commit_diff_progress(chunk, &after_owned)
                    })
                    .await
                    .map_err(|e| format!("ledger commit task failed: {}", e))??;
                }
                r.last_wal_after.clear();
                r.last_wal_after.push_str(after);
                r.last_wal_equal = covered_equal;
                return Ok(true);
            }
            return Ok(false);
        }
        let finished_part = *r.current_part;
        let closing = r.writer.take().expect("open diff parquet writer");
        closing.close().await?;
        chunk.part_index = finished_part;
        chunk.rows = rows;
        let part_meta = core::OutputPart {
            index: finished_part,
            rows,
            objects: chunk.objects,
            folders: 0,
            data_bytes: chunk.data_bytes,
            min_key: chunk.min_key.clone(),
            max_key: chunk.max_key.clone(),
            diff: chunk.diff,
            prefix_sketch: chunk.prefix_sketch.clone(),
        };
        let next_part = if let Some(wal) = &r.wal {
            if let Some(s3_out) = r.sink.s3() {
                let (part_name, file_bytes) = s3_out.commit_single_part(finished_part).await?;
                chunk.part_name = part_name.clone();
                chunk.file_bytes = file_bytes;
                let cp = wal.record_s3_diff_chunk(chunk, after);
                let recorded_cid = cp.chunks.last().map(|c| c.chunk_id);
                match s3_out.put_checkpoint(&cp).await {
                    Ok(()) => {}
                    Err(crate::s3_output::PutCheckpointError::NotPersisted(e)) => {
                        if let Some(cid) = recorded_cid {
                            wal.unrecord_s3_chunk(cid);
                        }
                        let unpub = s3_out.unpublish_part_names(&[part_name]).await;
                        return if let Some(w) = unpub.warning_message(&s3_out.root_url()) {
                            Err(format!("{e}; {w}"))
                        } else {
                            Err(e)
                        };
                    }
                    Err(crate::s3_output::PutCheckpointError::Indeterminate(e)) => {
                        return Err(e);
                    }
                }
            } else {
                let wal = Arc::clone(wal);
                let after_owned = after.to_string();
                tokio::task::spawn_blocking(move || {
                    wal.publish_diff_part_and_commit(chunk, &after_owned)
                })
                .await
                .map_err(|e| format!("ledger commit task failed: {}", e))??;
            }
            r.last_wal_after.clear();
            r.last_wal_after.push_str(after);
            r.last_wal_equal = covered_equal;
            r.wal.as_ref().unwrap().alloc_part_index()
        } else {
            finished_part + 1
        };
        r.committed_parts.push(part_meta);
        *r.current_part = next_part;
        let writer = r.sink.open(next_part).await?;
        *r.writer = Some(open_diff_parquet(writer, &r.output_config));
        Ok(true)
    }
}

fn build_diff_chunk(
    part_written: &DiffTally,
    delta_equal: usize,
    part_verified_equal: usize,
    part_unverified: usize,
    part_prefix_stats: &PrefixStats,
    min_key: Option<String>,
    max_key: Option<String>,
) -> crate::checkpoint::CommittedChunk {
    crate::checkpoint::CommittedChunk {
        chunk_id: 0,
        part_index: 0,
        part_name: String::new(),
        rows: 0,
        file_bytes: 0,
        objects: part_written.plus + part_written.minus + part_written.astrisk + delta_equal,
        folders: 0,
        data_bytes: part_prefix_stats.total_bytes,
        min_key,
        max_key,
        diff: core::DiffCounts {
            left_only: part_written.plus,
            right_only: part_written.minus,
            changed: part_written.astrisk,
            equal: delta_equal,
            verified_equal: part_verified_equal,
            unverified: part_unverified,
        },
        prefix_sketch: part_prefix_stats.snapshot(),
        crc32: 0,
    }
}

/// The stages after the merge: checksum verification (`--compare
/// checksum`), statistics and Parquet writes, in the order `producer` sent
/// its batches to `writer_rx`; `producer` answers with what was classified.
pub(super) async fn run_diff_pipeline<W: crate::parquet_output::AsyncByteSink>(
    writer_rx: tokio::sync::mpsc::Receiver<DiffWriteBatch>,
    merge_task: tokio::task::JoinHandle<Result<DiffTally, String>>,
    mut parquet: DiffParquetOut<'_, W>,
    options: DiffOptions,
    aborted: Arc<dyn Fn() -> bool + Send + Sync>,
    quit_notify: Option<Arc<tokio::sync::Notify>>,
    progress: Option<Arc<DiffProgress>>,
) -> Result<DiffMergeOutcome, String> {
    let writer_aborted = Arc::clone(&aborted);
    let writer_notify = quit_notify.clone();
    let keeps_writes = progress.is_some();

    let (verify_tx, verify_rx) =
        tokio::sync::mpsc::channel::<VerifyingBatch>(CHECKSUM_VERIFY_AHEAD_BATCHES);
    let (mut source, issuer_rx) = match options.verifier.clone() {
        Some(verifier) => (
            WriterSource::Verified(verify_rx),
            Some((writer_rx, verifier)),
        ),
        None => (WriterSource::Direct(writer_rx), None),
    };
    let issuer_aborted = Arc::clone(&writer_aborted);
    let issuer_notify = quit_notify;
    let verify_limit = if options.verify_concurrency == 0 {
        CHECKSUM_VERIFY_CONCURRENCY
    } else {
        options.verify_concurrency.clamp(16, 4096)
    };
    let issuer = async move {
        let Some((mut writer_rx, verifier)) = issuer_rx else {
            return;
        };
        let slots = Arc::new(tokio::sync::Semaphore::new(verify_limit));
        let abort_fut = aborted_signal(&*issuer_aborted, issuer_notify.as_ref());
        tokio::pin!(abort_fut);
        loop {
            let batch = tokio::select! {
                batch = writer_rx.recv() => batch,
                _ = verify_tx.closed() => None,
                _ = &mut abort_fut => None,
            };
            let Some(batch) = batch else {
                break;
            };
            let started = VerifyingBatch::start(
                batch,
                &verifier,
                &slots,
                &*issuer_aborted,
                issuer_notify.as_ref(),
                verify_tx.closed(),
            )
            .await;
            if verify_tx.is_closed() || issuer_aborted() {
                break;
            }
            let sent = tokio::select! {
                sent = verify_tx.send(started) => sent.is_ok(),
                _ = &mut abort_fut => false,
            };
            if !sent {
                break;
            }
        }
    };

    let mut write_error: Option<String> = None;
    let mut committed_prefix_stats = PrefixStats::default();
    let mut part_prefix_stats = PrefixStats::default();
    let mut prefix_run = PrefixRunFolder::default();
    let (mut rows, mut verified_equal, mut unverified) = (0usize, 0usize, 0usize);
    let mut written = DiffTally::default();
    // Per-part delta tracking (reset on each durable rotation so every
    // CommittedChunk carries ONLY its own immutable slice).
    let mut part_written = DiffTally::default();
    let mut part_verified_equal = 0usize;
    let mut part_unverified = 0usize;
    let mut committed_equal_base = 0usize;
    let mut part_min_key: Option<String> = None;
    let mut part_max_key: Option<String> = None;
    let verifying = options.verifier.is_some();
    let writer = async {
        let abort_fut = aborted_signal(&*writer_aborted, writer_notify.as_ref());
        tokio::pin!(abort_fut);
        loop {
            if writer_aborted() {
                write_error = Some(DIFF_ABORTED.to_string());
                break;
            }
            let next = match source.try_next() {
                Ok(b) => Some(b),
                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => None,
                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {
                    tokio::select! {
                        next = source.next() => next,
                        _ = &mut abort_fut => {
                            write_error = Some(DIFF_ABORTED.to_string());
                            break;
                        }
                    }
                }
            };
            let Some(started) = next else {
                if writer_aborted() {
                    write_error = Some(DIFF_ABORTED.to_string());
                }
                break;
            };
            if writer_aborted() {
                write_error = Some(DIFF_ABORTED.to_string());
                break;
            }
            let settled = if !verifying {
                Some(started.settle().await)
            } else {
                tokio::select! {
                    settled = started.settle() => Some(settled),
                    _ = &mut abort_fut => None,
                }
            };
            let Some((batch, proven, unsettled)) = settled else {
                write_error = Some(DIFF_ABORTED.to_string());
                break;
            };
            if writer_aborted() {
                write_error = Some(DIFF_ABORTED.to_string());
                break;
            }
            verified_equal += proven;
            unverified += unsettled;
            part_verified_equal += proven;
            part_unverified += unsettled;
            let n = batch.len();
            if n == 0 {
                if let Some(progress) = &progress {
                    progress.finished_batch();
                    let (after, covered_equal) = progress.resume_snapshot();
                    if parquet.needs_sparse_wal_checkpoint(covered_equal) {
                        prefix_run.flush(&mut part_prefix_stats);
                        let delta_equal = covered_equal
                            .saturating_sub(committed_equal_base)
                            .saturating_add(part_verified_equal);
                        let chunk = build_diff_chunk(
                            &part_written,
                            delta_equal,
                            part_verified_equal,
                            part_unverified,
                            &part_prefix_stats,
                            part_min_key.clone(),
                            part_max_key.clone(),
                        );
                        match parquet
                            .maybe_rotate(&after, covered_equal, chunk, true)
                            .await
                        {
                            Ok(true) => {
                                committed_prefix_stats
                                    .merge(std::mem::take(&mut part_prefix_stats));
                                part_written = DiffTally::default();
                                part_verified_equal = 0;
                                part_unverified = 0;
                                committed_equal_base = covered_equal;
                                part_min_key = None;
                                part_max_key = None;
                            }
                            Ok(false) => {}
                            Err(e) => {
                                write_error = Some(e);
                                break;
                            }
                        }
                    }
                }
                continue;
            }
            if part_min_key.is_none() {
                part_min_key = Some(batch.key(0).to_string());
            }
            part_max_key = Some(batch.key(n - 1).to_string());
            for i in 0..n {
                let size = batch.row_size_at(i);
                prefix_run.add(&mut part_prefix_stats, core::key_prefix(batch.key(i)), size);
                match batch.status_at(i) {
                    DIFF_STATUS_LEFT_ONLY => {
                        written.plus += 1;
                        part_written.plus += 1;
                    }
                    DIFF_STATUS_RIGHT_ONLY => {
                        written.minus += 1;
                        part_written.minus += 1;
                    }
                    _ => {
                        written.astrisk += 1;
                        part_written.astrisk += 1;
                    }
                }
            }
            rows += n;
            if !parquet.is_some() {
                if let Some(progress) = &progress {
                    progress.finished_batch();
                }
                continue;
            }
            let result = if keeps_writes {
                parquet.write_diff_batch(batch).await
            } else {
                tokio::select! {
                    written = parquet.write_diff_batch(batch) => written,
                    _ = &mut abort_fut => Err(DIFF_ABORTED.to_string()),
                }
            };
            if let Err(e) = result {
                write_error = Some(e);
                break;
            }
            if let Some(progress) = &progress {
                progress.finished_batch();
            }
            let (after, covered_equal) = progress
                .as_ref()
                .map(|p| p.resume_snapshot())
                .unwrap_or_default();
            let needs_rotate = parquet.needs_rotate();
            let needs_sparse = !needs_rotate && parquet.needs_sparse_wal_checkpoint(covered_equal);
            if needs_rotate || needs_sparse {
                prefix_run.flush(&mut part_prefix_stats);
                let delta_equal = covered_equal
                    .saturating_sub(committed_equal_base)
                    .saturating_add(part_verified_equal);
                let chunk = build_diff_chunk(
                    &part_written,
                    delta_equal,
                    part_verified_equal,
                    part_unverified,
                    &part_prefix_stats,
                    part_min_key.clone(),
                    part_max_key.clone(),
                );
                match parquet
                    .maybe_rotate(&after, covered_equal, chunk, needs_sparse)
                    .await
                {
                    Ok(true) => {
                        committed_prefix_stats.merge(std::mem::take(&mut part_prefix_stats));
                        part_written = DiffTally::default();
                        part_verified_equal = 0;
                        part_unverified = 0;
                        committed_equal_base = covered_equal;
                        part_min_key = None;
                        part_max_key = None;
                    }
                    Ok(false) => {}
                    Err(e) => {
                        write_error = Some(e);
                        break;
                    }
                }
            }
        }
        drop(source);
    };
    tokio::join!(issuer, writer);
    prefix_run.flush(&mut part_prefix_stats);

    if let Some(e) = write_error {
        if let Some(progress) = progress.as_ref().filter(|_| e == DIFF_ABORTED) {
            let (_, covered_equal) = progress.resume_snapshot();
            let delta_equal = covered_equal
                .saturating_sub(committed_equal_base)
                .saturating_add(part_verified_equal);
            let open_part = core::OutputPart {
                index: 0,
                rows: part_written.plus + part_written.minus + part_written.astrisk,
                objects: part_written.plus
                    + part_written.minus
                    + part_written.astrisk
                    + delta_equal,
                folders: 0,
                data_bytes: part_prefix_stats.total_bytes,
                min_key: part_min_key.take(),
                max_key: part_max_key.take(),
                diff: core::DiffCounts {
                    left_only: part_written.plus,
                    right_only: part_written.minus,
                    changed: part_written.astrisk,
                    equal: delta_equal,
                    verified_equal: part_verified_equal,
                    unverified: part_unverified,
                },
                prefix_sketch: part_prefix_stats.snapshot(),
            };
            committed_prefix_stats.merge(part_prefix_stats);
            let bytes_total = committed_prefix_stats.total_bytes;
            *progress.partial.lock().unwrap() = Some(DiffMergeOutcome {
                rows,
                plus: written.plus,
                minus: written.minus,
                astrisk: written.astrisk,
                equal: covered_equal + verified_equal,
                verified_equal,
                unverified,
                received_objects: 0,
                bytes_total,
                prefix_stats: committed_prefix_stats,
                open_part,
            });
        }
        merge_task.abort();
        let _ = merge_task.await;
        return Err(e);
    }
    let merged = merge_task
        .await
        .map_err(|e| format!("diff merge task failed: {}", e))?;
    let tally = merged?;
    let total_equal = tally.equal + verified_equal;
    let delta_equal = total_equal
        .saturating_sub(committed_equal_base)
        .saturating_sub(verified_equal.saturating_sub(part_verified_equal));
    let open_part = core::OutputPart {
        index: 0,
        rows: part_written.plus + part_written.minus + part_written.astrisk,
        objects: part_written.plus + part_written.minus + part_written.astrisk + delta_equal,
        folders: 0,
        data_bytes: part_prefix_stats.total_bytes,
        min_key: part_min_key,
        max_key: part_max_key,
        diff: core::DiffCounts {
            left_only: part_written.plus,
            right_only: part_written.minus,
            changed: part_written.astrisk,
            equal: delta_equal,
            verified_equal: part_verified_equal,
            unverified: part_unverified,
        },
        prefix_sketch: part_prefix_stats.snapshot(),
    };
    committed_prefix_stats.merge(part_prefix_stats);
    let bytes_total = committed_prefix_stats.total_bytes;
    Ok(DiffMergeOutcome {
        rows,
        plus: tally.plus,
        minus: tally.minus,
        astrisk: tally.astrisk - verified_equal,
        equal: total_equal,
        verified_equal,
        unverified,
        received_objects: tally.received_objects,
        bytes_total,
        prefix_stats: committed_prefix_stats,
        open_part,
    })
}

fn diff_data_summary(
    outcome: &DiffMergeOutcome,
    rows_written: usize,
    parts: Vec<core::OutputPart>,
) -> core::DataSummary {
    core::DataSummary {
        objects: outcome.plus + outcome.minus + outcome.astrisk + outcome.equal,
        folders: 0,
        bytes: outcome.bytes_total,
        rows_written,
        top_prefixes: outcome.prefix_stats.top_prefixes(TOP_PREFIXES),
        parts,
        diff: Some(core::DiffCounts {
            left_only: outcome.plus,
            right_only: outcome.minus,
            changed: outcome.astrisk,
            equal: outcome.equal,
            verified_equal: outcome.verified_equal,
            unverified: outcome.unverified,
        }),
    }
}

#[allow(clippy::too_many_arguments)]
async fn finalize_stopped_diff(
    g_state: &core::GlobalState,
    sink: &Option<PartSink>,
    parquet: Option<crate::parquet_output::AsyncParquetOutput<crate::s3_output::PartWriter>>,
    current_part: usize,
    mut committed_parts: Vec<core::OutputPart>,
    committed_rows: usize,
    mut partial: DiffMergeOutcome,
    after: String,
    resume: Option<Arc<std::sync::Mutex<Option<crate::checkpoint::ResumeProgress>>>>,
) {
    let rows = parquet.as_ref().map_or(0, |p| p.total_rows());
    let closed = match parquet {
        Some(parquet) if rows > 0 => parquet.close().await.map(|_| true),
        _ => Ok(false),
    };
    match closed {
        Err(e) => {
            g_state.note_output_error(format!("diff output: {}", e));
            g_state.inc_output_error();
            g_state.quit();
            if let Some(sink) = sink {
                sink.discard(current_part).await;
            }
        }
        Ok(kept) => {
            if !kept && let Some(sink) = sink {
                sink.discard(current_part).await;
            }
            if kept {
                let mut part_meta = std::mem::take(&mut partial.open_part);
                part_meta.index = current_part;
                part_meta.rows = rows;
                committed_parts.push(part_meta);
            } else if partial.open_part.objects > 0 {
                // Zero-row equal-only tail delta: preserve via zero-row OutputPart
                // so the finalizer can persist a zero-row progress chunk in `_checkpoint`.
                let mut part_meta = std::mem::take(&mut partial.open_part);
                part_meta.index = current_part;
                part_meta.rows = 0;
                committed_parts.push(part_meta);
            }
            g_state.record_data(diff_data_summary(
                &partial,
                committed_rows + if kept { rows } else { 0 },
                committed_parts,
            ));
            if let Some(slot) = resume {
                *slot.lock().unwrap() = Some(crate::checkpoint::ResumeProgress {
                    remaining: vec![crate::checkpoint::ResumeRange {
                        start_after: after,
                        end: None,
                        prefix: None,
                        end_exclusive: false,
                    }],
                });
            }
        }
    }
    g_state.data_map_task_complete();
    g_state.quit();
}

/// The diff data map: merge both sides and write the differing keys to
/// Parquet parts of `sink` (uncommitted until the run commits them), or only
/// count them when `sink` is `None`. Rotates and commits immutable ledger
/// chunks mid-run via `wal` on both local `-o DIR` and S3 `-o s3://` runs.
#[allow(clippy::too_many_arguments)]
pub async fn data_map_task_diff_streaming_with_wal(
    g_state: core::GlobalState,
    ranges: DiffRanges,
    sink: Option<PartSink>,
    output_config: OutputConfig,
    options: DiffOptions,
    part: usize,
    resume: Option<Arc<std::sync::Mutex<Option<crate::checkpoint::ResumeProgress>>>>,
    wal: Option<Arc<crate::checkpoint::WalCommitter>>,
) {
    g_state.data_map_task_start();
    info!("Data Map Task — diff streaming started");

    let mut current_part = wal.as_ref().map_or(part, |w| w.alloc_part_index());
    let mut committed_parts: Vec<core::OutputPart> = Vec::new();
    let mut parquet = match &sink {
        None => None,
        Some(sink) => match sink.open(current_part).await {
            Ok(writer) => Some(open_diff_parquet(writer, &output_config)),
            Err(e) => {
                g_state.note_output_error(e);
                g_state.inc_output_error();
                g_state.data_map_task_complete();
                g_state.quit();
                return;
            }
        },
    };

    let started_at = Instant::now();
    let mut output_ok = true;
    let is_s3_sink = matches!(sink, Some(PartSink::S3(_)));
    let abort_state = g_state.clone();
    let quit_notify = g_state.quit_notify();
    let aborted_arc: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(move || abort_state.is_quit());
    let progress = ranges.progress.clone().filter(|_| resume.is_some());
    let (writer_tx, writer_rx) =
        tokio::sync::mpsc::channel::<DiffWriteBatch>(DIFF_WRITE_PIPELINE_CAP);
    let emitter = tokio::spawn(emit_ranges(ranges, writer_tx, Arc::clone(&aborted_arc)));
    let out = if let (Some(wal_ref), Some(sink_ref), Some(prog_ref)) = (&wal, &sink, &progress) {
        DiffParquetOut::<crate::s3_output::PartWriter>::Rotating(DiffWalRotator {
            writer: &mut parquet,
            wal: Some(Arc::clone(wal_ref)),
            rotate_rows: wal_ref.rotate_rows(),
            sink: sink_ref.clone(),
            output_config: output_config.clone(),
            current_part: &mut current_part,
            committed_parts: &mut committed_parts,
            last_wal_after: prog_ref.started_after.clone(),
            last_wal_equal: 0,
        })
    } else if is_s3_sink && let Some(sink_ref) = &sink {
        DiffParquetOut::<crate::s3_output::PartWriter>::Rotating(DiffWalRotator {
            writer: &mut parquet,
            wal: None,
            rotate_rows: crate::s3_output::s3_part_rows_from_env(),
            sink: sink_ref.clone(),
            output_config: output_config.clone(),
            current_part: &mut current_part,
            committed_parts: &mut committed_parts,
            last_wal_after: String::new(),
            last_wal_equal: 0,
        })
    } else {
        match parquet.as_mut() {
            Some(p) => DiffParquetOut::Borrowed(p),
            None => DiffParquetOut::None,
        }
    };
    let merged = run_diff_pipeline(
        writer_rx,
        emitter,
        out,
        options,
        aborted_arc,
        Some(quit_notify),
        progress.clone(),
    )
    .await;

    let mut stopped = None;
    let outcome = match merged {
        Ok(outcome) => Some(outcome),
        Err(e) => {
            log::debug!("Diff merge failed: {}", e);
            if e.contains(DIFF_ORDER_VIOLATION) {
                g_state.record_fatal_kind(crate::error::ErrorKind::InconsistentListing, e);
                g_state.quit();
            } else if !g_state.is_quit() || (e != DIFF_ABORTED && !(is_s3_sink && wal.is_none())) {
                g_state.note_output_error(format!("diff merge failed: {}", e));
                output_ok = false;
            } else if let Some(progress) = &progress {
                stopped = progress.partial.lock().unwrap().take().map(|mut partial| {
                    let (after, covered_equal) = progress.resume_snapshot();
                    partial.equal = covered_equal + partial.verified_equal;
                    (partial, after)
                });
            }
            None
        }
    };
    if let Some((partial, after)) = stopped.take() {
        let start = progress
            .as_ref()
            .map(|p| p.started_after.clone())
            .unwrap_or_default();
        if partial.rows > 0 || after > start {
            stopped = Some((partial, after));
        }
    }
    let committed_rows: usize = committed_parts.iter().map(|p| p.rows).sum();
    if let Some((partial, after)) = stopped {
        finalize_stopped_diff(
            &g_state,
            &sink,
            parquet.take(),
            current_part,
            committed_parts,
            committed_rows,
            partial,
            after,
            resume,
        )
        .await;
        return;
    }

    let open_rows = parquet.as_ref().map_or(0, |p| p.total_rows());
    let parquet = parquet.filter(|_| outcome.is_some());
    if let Some(parquet) = parquet
        && let Err(e) = parquet.close().await
    {
        g_state.note_output_error(format!("diff output: {}", e));
        output_ok = false;
    }
    if !output_ok {
        g_state.inc_output_error();
        g_state.quit();
    } else if outcome.is_some() {
        g_state.set_diff_merge_complete();
    }
    if (outcome.is_none() || !output_ok)
        && let Some(sink) = &sink
    {
        sink.discard(current_part).await;
    }

    if let Some(mut outcome) = outcome {
        let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
        let mut all_parts = committed_parts;
        if sink.is_some() && output_ok {
            let mut part_meta = std::mem::take(&mut outcome.open_part);
            part_meta.index = current_part;
            part_meta.rows = open_rows;
            all_parts.push(part_meta);
        }
        g_state.record_data(diff_data_summary(
            &outcome,
            committed_rows + if output_ok { open_rows } else { 0 },
            all_parts,
        ));
        info!(
            "Data Map Task — diff streaming complete: +{} -{} *{} ={}, received objects {}, elapsed {:.3}s, {:.0} objects/sec",
            outcome.plus,
            outcome.minus,
            outcome.astrisk,
            outcome.equal,
            outcome.received_objects,
            elapsed,
            outcome.received_objects as f64 / elapsed,
        );
    }

    g_state.data_map_task_complete();
}

// ── Range-aligned diff ─────────────────────────────────────
//
// A diff lists both sides range by range: each range of the key space is
// listed on both sides at once (cut on both sides at the same key, see
// `SegmentControl::with_twin`) and merged on its own (`merge_range`), so a
// range is classified as soon as both of its halves arrive, whatever the
// other ranges are doing. Only the differing rows are put back in key order
// (`emit_ranges`), on their way to the one writer: the listing itself is not
// held to the key order, and what waits for it is the differing rows of
// ranges that finished ahead of the one being written, within an output
// budget.

/// Diff-row batches of a diff's ranges, linked in key order as the ranges
/// split (see `segment_order`).
pub type RangeOrder = SegmentOrder<DiffWriteBatch>;

/// What a range-aligned diff's writer reads: the ranges' rows in key order,
/// where it reached (published for the listing's reach), and what the
/// ranges classified (each adds its count when it finishes).
pub struct DiffRanges {
    pub order: Arc<RangeOrder>,
    pub head: Option<tokio::sync::watch::Sender<usize>>,
    pub tally: Arc<std::sync::Mutex<DiffTally>>,
    /// How far the written rows account for the key space (a diff into a
    /// local dataset, which an interrupted run commits for `--resume`).
    pub progress: Option<Arc<DiffProgress>>,
}

/// How far a range-aligned diff's written rows account for the key space:
/// every key up to `resume_after` was compared on both sides and its row,
/// if it differs, written. The emitter marks each batch it sends with the
/// last key it accounts for (a batch's last row, or the start of the range
/// it moved to: everything before a range's start belongs to the ranges
/// already read); the writer counts the batches it finished. Batches cut
/// short by a stopping run are not counted, so a resume from there lists
/// their keys again and writes each differing key once.
pub struct DiffProgress {
    left_prefix: String,
    /// The left key the run started after (`""`: the first key).
    started_after: String,
    /// Where each range starts, as a left key (start-after).
    starts: std::sync::Mutex<HashMap<usize, String>>,
    /// Ranges merged to their end. A stopping run seals the ranges it
    /// stopped, too: the writer must not count those as read.
    completed: std::sync::Mutex<std::collections::HashSet<usize>>,
    marks: std::sync::Mutex<ProgressMarks>,
    /// What the writer wrote, kept when the run stops part-way.
    partial: std::sync::Mutex<Option<DiffMergeOutcome>>,
}

#[derive(Default)]
struct ProgressMarks {
    /// Batches the emitter sent, and the writer finished.
    sent: usize,
    done: usize,
    /// `(n, key, equal_delta)`: every key up to `key` (relative to the left
    /// prefix) and `equal_delta` equal keys are accounted for once `n` batches
    /// are finished.
    pending: std::collections::VecDeque<(usize, Option<String>, usize)>,
    /// `None`: nothing yet (a relative `""` is the key equal to the prefix).
    covered: Option<String>,
    /// Equal keys strictly accounted for up to `covered`.
    covered_equal: usize,
}

impl ProgressMarks {
    fn push(&mut self, n: usize, key: Option<String>, equal_delta: usize) {
        if n <= self.done {
            self.apply(key, equal_delta);
        } else {
            self.pending.push_back((n, key, equal_delta));
        }
    }

    fn apply(&mut self, key: Option<String>, equal_delta: usize) {
        if let Some(key) = key
            && self.covered.as_ref().is_none_or(|c| key > *c)
        {
            self.covered = Some(key);
        }
        self.covered_equal += equal_delta;
    }
}

impl DiffProgress {
    /// Progress of a diff of `left_prefix` that starts after the left key
    /// `start` (`""`: from the first key).
    pub fn new(left_prefix: &str, start: &str) -> Self {
        let covered =
            (!start.is_empty()).then(|| start.strip_prefix(left_prefix).unwrap_or("").to_string());
        Self {
            left_prefix: left_prefix.to_string(),
            started_after: start.to_string(),
            starts: std::sync::Mutex::new(HashMap::new()),
            completed: std::sync::Mutex::new(std::collections::HashSet::new()),
            marks: std::sync::Mutex::new(ProgressMarks {
                covered,
                ..ProgressMarks::default()
            }),
            partial: std::sync::Mutex::new(None),
        }
    }

    /// Range `id` starts after the left key `start`.
    pub fn record_start(&self, id: usize, start: &str) {
        self.starts.lock().unwrap().insert(id, start.to_string());
    }

    /// Range `id` was merged to its end.
    pub fn completed(&self, id: usize) {
        self.completed.lock().unwrap().insert(id);
    }

    fn is_completed(&self, id: usize) -> bool {
        self.completed.lock().unwrap().contains(&id)
    }

    /// Release per-range tracking state once the emitter has moved past `id`.
    fn retire(&self, id: usize) {
        self.completed.lock().unwrap().remove(&id);
        self.starts.lock().unwrap().remove(&id);
    }

    /// Where range `id` starts, relative to the left prefix (`None`: at
    /// the first key).
    fn range_start(&self, id: usize) -> Option<String> {
        let starts = self.starts.lock().unwrap();
        let start = starts.get(&id).filter(|s| !s.is_empty())?;
        Some(
            start
                .strip_prefix(self.left_prefix.as_str())
                .unwrap_or("")
                .to_string(),
        )
    }

    /// The emitter moved to a range starting at `key`; `buffered`: rows of
    /// earlier ranges wait in its next batch. Credits `equal_count` equal keys
    /// covered up to `key`.
    fn moved_to_with_equal(&self, key: String, buffered: bool, equal_count: usize) {
        let mut marks = self.marks.lock().unwrap();
        let n = marks.sent + usize::from(buffered);
        marks.push(n, Some(key), equal_count);
    }

    /// The emitter is sending a batch whose last row is `key`, carrying
    /// `equal_count` equal keys strictly before `key`.
    fn sending(&self, key: Option<String>, equal_count: usize) {
        let mut marks = self.marks.lock().unwrap();
        marks.sent += 1;
        if key.is_some() || equal_count > 0 {
            let n = marks.sent;
            marks.push(n, key, equal_count);
        }
    }

    /// The writer finished a batch (wrote what remained of it).
    fn finished_batch(&self) {
        let mut marks = self.marks.lock().unwrap();
        marks.done += 1;
        while marks
            .pending
            .front()
            .is_some_and(|(n, _, _)| *n <= marks.done)
        {
            let (_, key, equal_delta) = marks.pending.pop_front().unwrap();
            marks.apply(key, equal_delta);
        }
    }

    /// The left key a resume continues after and the exact equal count covered
    /// up to that key, read atomically from the same `ProgressMarks` snapshot.
    pub fn resume_snapshot(&self) -> (String, usize) {
        let marks = self.marks.lock().unwrap();
        let after = match &marks.covered {
            Some(covered) => format!("{}{}", self.left_prefix, covered),
            None => String::new(),
        };
        (after, marks.covered_equal)
    }
}

/// Where one range's merge sends its rows: its channel in the ranges' key
/// order, after taking a batch of the output budget (the range being written
/// never waits for one). `waiting` is told while it waits.
pub struct RangeOut {
    order: Arc<RangeOrder>,
    id: usize,
    tx: tokio::sync::mpsc::UnboundedSender<DiffWriteBatch>,
    waiting: Arc<dyn Fn(bool) + Send + Sync>,
    /// Fallback key hint (range start or last seen key) used when an
    /// `equal_only` batch carries no key so far ranges never jump ahead of
    /// near ranges in `SegmentOrder::waiters` with `key_hint == ""`.
    fallback_key: String,
}

impl RangeOut {
    pub fn new(
        order: Arc<RangeOrder>,
        id: usize,
        tx: tokio::sync::mpsc::UnboundedSender<DiffWriteBatch>,
        waiting: Arc<dyn Fn(bool) + Send + Sync>,
    ) -> Self {
        Self {
            order,
            id,
            tx,
            waiting,
            fallback_key: String::new(),
        }
    }

    pub fn with_fallback_key(mut self, key: String) -> Self {
        self.fallback_key = key;
        self
    }
}

impl RowOut for RangeOut {
    async fn send(&mut self, batch: DiffWriteBatch) -> Result<(), String> {
        let waiting = Arc::clone(&self.waiting);
        let key_hint = match batch.first_key().or(batch.progress_key.as_deref()) {
            Some(k) if !k.is_empty() => {
                self.fallback_key.clear();
                self.fallback_key.push_str(k);
                k
            }
            _ => self.fallback_key.as_str(),
        };
        let batch_bytes = batch.approx_heap_bytes();
        let permit = self
            .order
            .acquire_with_bytes(self.id, key_hint, batch_bytes, move |w| waiting(w))
            .await;
        self.tx
            .send(batch)
            .map_err(|_| "diff output stopped".to_string())?;
        // The writer gives it back as it reads the batch.
        permit.sent();
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }
}

/// Merge one range of a diff: `left` and `right` are its two halves, each
/// in key order; differing rows go to `out` in key order. `failed` is told
/// a failure before the halves' receivers are dropped.
#[allow(clippy::too_many_arguments)]
pub async fn merge_range(
    left: tokio::sync::mpsc::Receiver<ObjectPage>,
    right: tokio::sync::mpsc::Receiver<ObjectPage>,
    strip: (usize, usize),
    same_prefix: bool,
    compare: core::CompareMode,
    out: &mut RangeOut,
    side_budget: Option<core::RangeSideTracker>,
    aborted: &(dyn Fn() -> bool + Send + Sync),
    failed: &(dyn Fn(&str) + Send + Sync),
) -> Result<DiffTally, String> {
    let mut left = DiffSideStream::of_range(left, "left", side_budget.clone());
    let mut right = DiffSideStream::of_range(right, "right", side_budget);
    let mut sink = DiffRowSink::for_range(compare);
    let merged = match merge_diff_streams(
        &mut left,
        &mut right,
        strip,
        same_prefix,
        compare,
        out,
        &mut sink,
        aborted,
    )
    .await
    {
        Ok(()) => sink.finish_range(out).await,
        Err(e) => Err(e),
    };
    if let Err(e) = &merged {
        failed(e);
    }
    merged?;
    let mut tally = sink.tally;
    tally.received_objects = left.received_objects + right.received_objects;
    Ok(tally)
}

/// Read the ranges' rows in key order into `writer_tx`.
async fn emit_ranges(
    ranges: DiffRanges,
    mut writer_tx: tokio::sync::mpsc::Sender<DiffWriteBatch>,
    aborted: Arc<dyn Fn() -> bool + Send + Sync>,
) -> Result<DiffTally, String> {
    let DiffRanges {
        order,
        head,
        tally,
        progress,
    } = ranges;
    let progress = progress.as_deref();
    async fn send(
        tx: &mut tokio::sync::mpsc::Sender<DiffWriteBatch>,
        progress: Option<&DiffProgress>,
        batch: DiffWriteBatch,
    ) -> Result<(), String> {
        if let Some(progress) = progress {
            let key = batch
                .last_key()
                .map(str::to_string)
                .or_else(|| batch.progress_key.clone());
            progress.sending(key, batch.equal_count);
        }
        RowOut::send(tx, batch).await
    }
    struct Close<'a>(&'a RangeOrder);
    impl Drop for Close<'_> {
        fn drop(&mut self) {
            self.0.close();
        }
    }
    let _close = Close(&order);
    let mut current = order.first();
    let mut rx = current.and_then(|id| order.take_receiver(id));
    let mut last: Option<String> = None;
    let mut range_trailing_equal = 0usize;
    while let Some(id) = current {
        if aborted() {
            if let (Some(rx), Some(progress)) = (rx.as_mut(), progress) {
                while let Ok(batch) = rx.try_recv() {
                    order.release_bytes(batch.approx_heap_bytes());
                    if !batch.is_empty() {
                        break;
                    }
                    if let Some(key) = batch.progress_key {
                        progress.moved_to_with_equal(key, false, batch.equal_count);
                    }
                }
            }
            return Err("run aborted before every range of the diff was merged".to_string());
        }
        if writer_tx.is_closed() {
            return Err("diff Parquet writer stopped (write error)".to_string());
        }
        let batch = match rx.as_mut() {
            Some(rx) => match rx.try_recv() {
                Ok(batch) => Some(batch),
                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => None,
                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => rx.recv().await,
            },
            None => None,
        };
        let Some(batch) = batch else {
            if progress.is_some_and(|p| !p.is_completed(id)) {
                return Err("a range of the diff stopped before its end".to_string());
            }
            if let Some(progress) = progress {
                progress.retire(id);
            }
            current = order.successor(id).await;
            rx = current.and_then(|next| order.take_receiver(next));
            if let (Some(head), Some(next)) = (&head, current) {
                head.send_replace(next);
            }
            let trailing = std::mem::take(&mut range_trailing_equal);
            if let (Some(progress), Some(next)) = (progress, current)
                && let Some(start) = progress.range_start(next)
            {
                if trailing > 0 {
                    send(
                        &mut writer_tx,
                        Some(progress),
                        DiffColumnBatch::progress_marker_with_equal(start, trailing),
                    )
                    .await?;
                } else {
                    progress.moved_to_with_equal(start, false, 0);
                }
            }
            continue;
        };
        order.release_bytes(batch.approx_heap_bytes());
        if let (Some(prev), Some(first)) = (&last, batch.first_key())
            && first <= prev.as_str()
        {
            return Err(format!(
                "diff ranges returned keys {} ('{}' after '{}')",
                DIFF_ORDER_VIOLATION, first, prev
            ));
        }
        if let Some(tail) = batch.last_key() {
            match last.as_mut() {
                Some(prev) => {
                    prev.clear();
                    prev.push_str(tail);
                }
                None => last = Some(tail.to_string()),
            }
        }
        // Zero-copy forward: `AsyncParquetOutput` already coalesces batches up to
        // `row_group_size` without copying, so re-chunking here only wasted CPU/RAM.
        if !batch.is_empty() {
            send(&mut writer_tx, progress, batch).await?;
        } else if batch.progress_key.is_some() {
            if let Some(progress) = progress {
                send(&mut writer_tx, Some(progress), batch).await?;
            }
        } else if batch.equal_count > 0 {
            range_trailing_equal += batch.equal_count;
        }
    }
    if aborted() {
        return Err("run aborted before every range of the diff was merged".to_string());
    }
    Ok(*tally.lock().unwrap())
}

#[cfg(test)]
#[path = "diff_tests.rs"]
mod tests;
