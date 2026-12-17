//! Streaming merge-join diff and range-aligned parallel diff pipeline.

use log::info;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::TOP_PREFIXES;
use super::prefix_stats::{PrefixRunFolder, PrefixStats};
use crate::config::OutputConfig;
#[cfg(test)]
use crate::core::ObjectProps;
use crate::core::{
    self, DIFF_STATUS_CHANGED, DIFF_STATUS_LEFT_ONLY, DIFF_STATUS_RIGHT_ONLY, DiffColumnBatch,
    ObjectPage,
};
use crate::s3_output::PartSink;
use crate::segment_order::SegmentOrder;

/// Cap accumulated key bytes in `DiffRowSink` at 2 MiB per batch so normal
/// keys flush on `flush_rows` while worst-case 1 KiB keys stay RSS-bounded.
const DIFF_SINK_MAX_KEY_BYTES: usize = 2 * 1024 * 1024;

// ── Streaming diff (merge-join) ────────────────────────────

/// One side of a `DiffStreamSides` merge: either a live `SegmentOrder` or a
/// fixed sequence of receivers (used by tests and benchmarks).
pub enum DiffSideSource {
    Order(Arc<SegmentOrder>),
    Receivers(std::collections::VecDeque<tokio::sync::mpsc::Receiver<ObjectPage>>),
}

impl From<Arc<SegmentOrder>> for DiffSideSource {
    fn from(order: Arc<SegmentOrder>) -> Self {
        Self::Order(order)
    }
}

/// The two diff sides: each side's segments in key order (see
/// `segment_order`), read one after another as one ascending stream.
pub struct DiffStreamSides {
    pub left: DiffSideSource,
    pub right: DiffSideSource,
    /// Each side's listing prefix: keys are compared, and written, relative
    /// to it, so `s3://a/x/` diffs against `s3://b/y/` key by key.
    pub left_prefix: String,
    pub right_prefix: String,
}

impl DiffStreamSides {
    /// Sides over fixed receivers, in order (tests, benchmarks).
    pub fn from_receivers(
        left: Vec<tokio::sync::mpsc::Receiver<ObjectPage>>,
        right: Vec<tokio::sync::mpsc::Receiver<ObjectPage>>,
    ) -> Self {
        Self {
            left: DiffSideSource::Receivers(left.into()),
            right: DiffSideSource::Receivers(right.into()),
            left_prefix: String::new(),
            right_prefix: String::new(),
        }
    }
}

enum SideRx {
    Order {
        order: Arc<SegmentOrder>,
        current: Option<usize>,
        rx: Option<tokio::sync::mpsc::UnboundedReceiver<ObjectPage>>,
    },
    Receivers {
        queue: std::collections::VecDeque<tokio::sync::mpsc::Receiver<ObjectPage>>,
        rx: Option<tokio::sync::mpsc::Receiver<ObjectPage>>,
    },
    Range(tokio::sync::mpsc::Receiver<ObjectPage>),
}

pub(super) struct DiffSideStream {
    source: SideRx,
    buf: ObjectPage,
    cursor: usize,
    /// Next already-validated batch peeked when `cursor` reaches the final row
    /// of `buf`, ensuring cross-batch duplicate keys consistently keep the
    /// latest entry without holding extra pages during normal iteration.
    staged: Option<ObjectPage>,
    closed: bool,
    last_key: Option<String>,
    name: &'static str,
    received_batches: usize,
    received_objects: usize,
    /// Time the merge spent waiting for this side's listing.
    waited: std::time::Duration,
    /// One range of a diff (`merge_range`): no wait report per range.
    quiet: bool,
}

impl Drop for DiffSideStream {
    fn drop(&mut self) {
        if let SideRx::Order { order, .. } = &self.source {
            order.close();
        }
        if self.quiet {
            return;
        }
        log::info!(
            "Diff merge: waited {:.1}s for the {} listing ({} batches)",
            self.waited.as_secs_f64(),
            self.name,
            self.received_batches
        );
    }
}

impl DiffSideStream {
    pub(super) fn new(side: DiffSideSource, name: &'static str) -> Self {
        let source = match side {
            DiffSideSource::Order(order) => {
                let current = order.first();
                let rx = current.and_then(|id| order.take_receiver(id));
                SideRx::Order { order, current, rx }
            }
            DiffSideSource::Receivers(mut queue) => {
                let rx = queue.pop_front();
                SideRx::Receivers { queue, rx }
            }
        };
        Self {
            source,
            buf: ObjectPage::new(),
            cursor: 0,
            staged: None,
            closed: false,
            last_key: None,
            name,
            received_batches: 0,
            received_objects: 0,
            waited: std::time::Duration::ZERO,
            quiet: false,
        }
    }

    /// One side of one diff range: direct channel without `SegmentOrder` overhead.
    fn of_range(rx: tokio::sync::mpsc::Receiver<ObjectPage>, name: &'static str) -> Self {
        Self {
            source: SideRx::Range(rx),
            buf: ObjectPage::new(),
            cursor: 0,
            staged: None,
            closed: false,
            last_key: None,
            name,
            received_batches: 0,
            received_objects: 0,
            waited: std::time::Duration::ZERO,
            quiet: true,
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

    /// Receive the next batch, moving to the next segment in key order as
    /// each segment's channel closes.
    async fn recv_next(&mut self) -> Option<ObjectPage> {
        match &mut self.source {
            SideRx::Range(rx) => match rx.try_recv() {
                Ok(batch) => Some(batch),
                Err(_) => rx.recv().await,
            },
            SideRx::Receivers { queue, rx } => loop {
                if let Some(cur) = rx.as_mut() {
                    let batch = match cur.try_recv() {
                        Ok(batch) => Some(batch),
                        Err(_) => {
                            let started = std::time::Instant::now();
                            let batch = cur.recv().await;
                            self.waited += started.elapsed();
                            batch
                        }
                    };
                    if let Some(batch) = batch {
                        return Some(batch);
                    }
                }
                *rx = queue.pop_front();
                rx.as_ref()?;
            },
            SideRx::Order { order, current, rx } => loop {
                let id = (*current)?;
                if let Some(cur) = rx.as_mut() {
                    let batch = match cur.try_recv() {
                        Ok(batch) => Some(batch),
                        Err(_) => {
                            let started = std::time::Instant::now();
                            let batch = cur.recv().await;
                            self.waited += started.elapsed();
                            batch
                        }
                    };
                    if let Some(batch) = batch {
                        order.release();
                        return Some(batch);
                    }
                }
                let started = std::time::Instant::now();
                *current = order.successor(id).await;
                self.waited += started.elapsed();
                *rx = current.and_then(|next| order.take_receiver(next));
            },
        }
    }

    /// Receive and validate/deduplicate the next non-empty batch against
    /// `self.last_key`. Returns `(batch, replaced_previous_tail)` where
    /// `replaced_previous_tail == true` means `batch.key(0)` repeated the
    /// previous batch's final key (so the caller should drop that older final
    /// row and keep the newer one in `batch`).
    async fn recv_validated_batch(&mut self) -> Result<Option<(ObjectPage, bool)>, String> {
        loop {
            let Some(mut batch) = self.recv_next().await else {
                self.closed = true;
                return Ok(None);
            };
            self.received_batches += 1;
            self.received_objects += batch.len();
            if batch.is_empty() {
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
                return Ok(Some((batch, false)));
            }
            let n = batch.len();
            let mut keep = vec![true; n];
            let mut last_kept: Option<usize> = None;
            let mut replaced_prev_tail = false;
            for i in 0..n {
                let key = batch.key(i);
                match self.last_key.as_mut() {
                    Some(prev) if key < prev.as_str() => {
                        return Err(format!(
                            "{} listing returned keys {} ('{}' after '{}')",
                            self.name, DIFF_ORDER_VIOLATION, key, prev
                        ));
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
                continue;
            }
            return Ok(Some((batch, replaced_prev_tail)));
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
                if let Some(next) = self.staged.take() {
                    self.buf = next;
                    self.cursor = 0;
                    continue;
                }
                if self.closed {
                    return Ok(false);
                }
                match self.recv_validated_batch().await? {
                    Some((batch, _)) => {
                        self.buf = batch;
                        self.cursor = 0;
                        continue;
                    }
                    None => return Ok(false),
                }
            }
            // Positioned on the single last row of `self.buf` with `staged == None`
            // and `!self.closed`: peek the next batch to see if it repeats this key.
            debug_assert_eq!(self.cursor + 1, self.buf.len());
            match self.recv_validated_batch().await? {
                Some((next, true)) => {
                    // The next batch starts with the exact same key as `buf`'s
                    // last row: drop the stale last row and keep the newer one.
                    self.buf = next;
                    self.cursor = 0;
                }
                Some((next, false)) => {
                    self.staged = Some(next);
                    return Ok(true);
                }
                None => return Ok(true),
            }
        }
    }
}

/// Private module enforcing compile-time encapsulation of `DiffRowSink`'s
/// columnar buffer, row flush threshold, and trailing-equal counter so merge
/// loops can never bypass `DIFF_SINK_MAX_KEY_BYTES`.
mod sink {
    use super::{
        DIFF_RANGE_FLUSH_ROWS, DIFF_SINK_FLUSH_ROWS, DIFF_SINK_MAX_KEY_BYTES, DiffTally, RowOut,
    };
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
        pub(in crate::data_map) fn for_compare(compare: core::CompareMode) -> Self {
            Self::with_flush_rows(compare, DIFF_SINK_FLUSH_ROWS)
        }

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
    pub received_batches: usize,
    pub received_objects: usize,
}

impl DiffTally {
    pub fn add(&mut self, other: &DiffTally) {
        self.plus += other.plus;
        self.minus += other.minus;
        self.astrisk += other.astrisk;
        self.equal += other.equal;
        self.received_batches += other.received_batches;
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

const DIFF_SINK_FLUSH_ROWS: usize = 8192;

/// Rows a diff range's batch holds before flushing to SegmentOrder.
const DIFF_RANGE_FLUSH_ROWS: usize = 1024;

/// Marks a merge error caused by a side's keys arriving out of order.
pub(crate) const DIFF_ORDER_VIOLATION: &str = "out of order";

/// Batches queued between the merge task and the Parquet writer loop.
const DIFF_WRITE_PIPELINE_CAP: usize = 4;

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

#[inline]
fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    let n = a.len().min(b.len());
    let mut i = 0;
    while i + 8 <= n {
        let wa = u64::from_ne_bytes(a[i..i + 8].try_into().unwrap());
        let wb = u64::from_ne_bytes(b[i..i + 8].try_into().unwrap());
        let diff = wa ^ wb;
        if diff != 0 {
            #[cfg(target_endian = "little")]
            let tz = (diff.trailing_zeros() / 8) as usize;
            #[cfg(target_endian = "big")]
            let tz = (diff.leading_zeros() / 8) as usize;
            return i + tz;
        }
        i += 8;
    }
    while i < n && a[i] == b[i] {
        i += 1;
    }
    i
}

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
            lk.as_bytes()[lcp..].cmp(&rk.as_bytes()[lcp..])
        } else {
            lk.cmp(rk)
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
            while *li < l_len && *ri < r_len && *budget > 0 {
                let l_end = (*li + LCP_SUBBLOCK_ROWS).min(l_len);
                let r_end = (*ri + LCP_SUBBLOCK_ROWS).min(r_len);
                let blk_lcp = bracket_lcp_stripped(left, *li, l_end, 0, right, *ri, r_end, 0);
                if blk_lcp > 0 {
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
                lk.as_bytes()[page_lcp..].cmp(&rk.as_bytes()[page_lcp..])
            } else {
                lk.cmp(rk)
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
                    && left.buf.key_data == right.buf.key_data
                    && left.buf.key_offsets == right.buf.key_offsets
                {
                    if compare == core::CompareMode::Size
                        && left.buf.sizes[..l_len] == right.buf.sizes[..l_len]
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
                        && left.buf.sizes[..l_len] == right.buf.sizes[..l_len]
                        && left.buf.etag_parts[..l_len] == right.buf.etag_parts[..l_len]
                        && left.buf.etag_md5[..l_len * 16] == right.buf.etag_md5[..l_len * 16]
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
    pub received_batches: usize,
    pub received_objects: usize,
    pub bytes_total: u64,
    prefix_stats: PrefixStats,
}

impl DiffMergeOutcome {
    pub fn unique_prefixes(&self) -> usize {
        self.prefix_stats.len()
    }
}

/// Merge two ordered diff streams into the Parquet writer (`None`: count
/// only) and return the classification counters. Only differing keys are
/// written. The caller owns the writer's lifecycle (close).
///
/// The merge runs as its own task while this task drives the Parquet writes,
/// so classification/ingest overlaps encode+compress instead of serializing
/// with it in one loop; the bounded channel between them is the pipeline
/// depth. The `&mut parquet` contract is unchanged — all rows are written
/// before this returns.
pub async fn run_diff_merge<W: crate::utils::AsyncByteSink>(
    sides: DiffStreamSides,
    parquet: Option<&mut crate::utils::AsyncParquetOutput<W>>,
    aborted: impl Fn() -> bool + Send + Sync + 'static,
) -> Result<DiffMergeOutcome, String> {
    run_diff_merge_with(sides, parquet, DiffOptions::default(), aborted).await
}

/// Settles a changed pair by its stored checksums, given the key relative
/// to both prefixes: `Some(true)` equal, `Some(false)` different, `None`
/// inconclusive.
pub type ChecksumVerifier =
    Arc<dyn Fn(String) -> futures_util::future::BoxFuture<'static, Option<bool>> + Send + Sync>;

/// How the diff compares keys present on both sides.
#[derive(Clone, Default)]
pub struct DiffOptions {
    pub compare: core::CompareMode,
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

/// [`run_diff_merge`] with compare options set.
pub async fn run_diff_merge_with<W: crate::utils::AsyncByteSink>(
    sides: DiffStreamSides,
    parquet: Option<&mut crate::utils::AsyncParquetOutput<W>>,
    options: DiffOptions,
    aborted: impl Fn() -> bool + Send + Sync + 'static,
) -> Result<DiffMergeOutcome, String> {
    let (mut writer_tx, writer_rx) =
        tokio::sync::mpsc::channel::<DiffWriteBatch>(DIFF_WRITE_PIPELINE_CAP);

    let strip = (sides.left_prefix.len(), sides.right_prefix.len());
    let same_prefix = sides.left_prefix == sides.right_prefix;
    let compare = options.compare;
    let aborted: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(aborted);
    let merge_aborted = Arc::clone(&aborted);
    let merge_task = tokio::spawn(async move {
        let mut left = DiffSideStream::new(sides.left, "left");
        let mut right = DiffSideStream::new(sides.right, "right");
        let mut sink = DiffRowSink::for_compare(compare);

        merge_diff_streams(
            &mut left,
            &mut right,
            strip,
            same_prefix,
            compare,
            &mut writer_tx,
            &mut sink,
            &*merge_aborted,
        )
        .await?;
        sink.flush_all(&mut writer_tx).await?;
        let mut tally = sink.tally;
        tally.received_batches = left.received_batches + right.received_batches;
        tally.received_objects = left.received_objects + right.received_objects;
        Ok::<_, String>(tally)
    });
    run_diff_pipeline(
        writer_rx,
        merge_task,
        match parquet {
            Some(p) => DiffParquetOut::Borrowed(p),
            None => DiffParquetOut::None,
        },
        options,
        aborted,
        None,
        None,
    )
    .await
}

fn open_diff_parquet(
    writer: crate::s3_output::PartWriter,
    output_config: &OutputConfig,
) -> crate::utils::AsyncParquetOutput<crate::s3_output::PartWriter> {
    crate::utils::AsyncParquetOutput::with_settings(
        writer,
        crate::utils::Layout::Diff,
        output_config.row_group_size,
        &output_config.compression,
        output_config.compression_level,
    )
}

struct DiffWalRotator<'a> {
    writer: &'a mut Option<crate::utils::AsyncParquetOutput<crate::s3_output::PartWriter>>,
    wal: Option<Arc<crate::checkpoint::WalCommitter>>,
    rotate_rows: usize,
    sink: PartSink,
    output_config: OutputConfig,
    current_part: &'a mut usize,
    committed_parts: &'a mut Vec<core::OutputPart>,
    last_wal_after: String,
}

enum DiffParquetOut<'a, W: crate::utils::AsyncByteSink> {
    None,
    Borrowed(&'a mut crate::utils::AsyncParquetOutput<W>),
    Rotating(DiffWalRotator<'a>),
}

impl<W: crate::utils::AsyncByteSink> DiffParquetOut<'_, W> {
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
        run_totals: crate::checkpoint::WalTotals,
    ) -> Result<(), String> {
        let Self::Rotating(r) = self else {
            return Ok(());
        };
        let Some(rows) = r.writer.as_ref().map(|p| p.total_rows()) else {
            return Ok(());
        };
        if rows < r.rotate_rows {
            return Ok(());
        }
        if r.wal.is_some() && after <= r.last_wal_after.as_str() {
            return Ok(());
        }
        let finished_part = *r.current_part;
        let closing = r.writer.take().expect("open diff parquet writer");
        closing.close().await?;
        let next_part = if let Some(wal) = &r.wal {
            let wal = Arc::clone(wal);
            let after_owned = after.to_string();
            tokio::task::spawn_blocking(move || {
                wal.publish_diff_part_and_commit_with_totals(
                    finished_part,
                    &after_owned,
                    run_totals,
                )
            })
            .await
            .map_err(|e| format!("WAL commit task failed: {}", e))??;
            r.last_wal_after.clear();
            r.last_wal_after.push_str(after);
            r.wal.as_ref().unwrap().alloc_part_index()
        } else {
            finished_part + 1
        };
        r.committed_parts.push(core::OutputPart {
            index: finished_part,
            rows,
        });
        *r.current_part = next_part;
        let writer = r.sink.open(next_part).await?;
        *r.writer = Some(open_diff_parquet(writer, &r.output_config));
        Ok(())
    }
}

/// The stages after the merge: checksum verification (`--compare
/// checksum`), statistics and Parquet writes, in the order `producer` sent
/// its batches to `writer_rx`; `producer` answers with what was classified.
async fn run_diff_pipeline<W: crate::utils::AsyncByteSink>(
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
    let mut prefix_stats = PrefixStats::default();
    let mut prefix_run = PrefixRunFolder::default();
    let (mut rows, mut verified_equal, mut unverified) = (0usize, 0usize, 0usize);
    let mut written = DiffTally::default();
    let verifying = options.verifier.is_some();
    let writer = async {
        // Pin a single `aborted_signal` across the whole writer loop.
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
            // `started.settle()` can return in microseconds when a HeadObject
            // task hits a fatal error or sees `quit_signalled()` — beating the
            // 50 ms `aborted_signal` timer. Never write unverified aborted
            // pairs as `changed` or advance `DiffProgress::resume_after()` past them!
            if writer_aborted() {
                write_error = Some(DIFF_ABORTED.to_string());
                break;
            }
            verified_equal += proven;
            unverified += unsettled;
            let n = batch.len();
            if n == 0 {
                if let Some(progress) = &progress {
                    progress.finished_batch();
                }
                continue;
            }
            for i in 0..n {
                let size = batch.row_size_at(i);
                prefix_run.add(&mut prefix_stats, core::key_prefix(batch.key(i)), size);
                match batch.status_at(i) {
                    DIFF_STATUS_LEFT_ONLY => written.plus += 1,
                    DIFF_STATUS_RIGHT_ONLY => written.minus += 1,
                    _ => written.astrisk += 1,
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
            if parquet.needs_rotate() {
                let (after, covered_equal) = progress
                    .as_ref()
                    .map(|p| p.resume_snapshot())
                    .unwrap_or_default();
                let equal = covered_equal + verified_equal;
                let run_totals = crate::checkpoint::WalTotals {
                    objects: written.plus + written.minus + written.astrisk + equal,
                    folders: 0,
                    bytes: prefix_stats.total_bytes.saturating_add(prefix_run.bytes),
                    left_only: written.plus,
                    right_only: written.minus,
                    changed: written.astrisk,
                    equal,
                    verified_equal,
                    unverified,
                };
                if let Err(e) = parquet.maybe_rotate(&after, run_totals).await {
                    write_error = Some(e);
                    break;
                }
            }
        }
        drop(source);
    };
    tokio::join!(issuer, writer);
    prefix_run.flush(&mut prefix_stats);

    if let Some(e) = write_error {
        if let Some(progress) = progress.as_ref().filter(|_| e == DIFF_ABORTED) {
            let bytes_total = prefix_stats.total_bytes;
            *progress.partial.lock().unwrap() = Some(DiffMergeOutcome {
                rows,
                plus: written.plus,
                minus: written.minus,
                astrisk: written.astrisk,
                equal: 0,
                verified_equal,
                unverified,
                received_batches: 0,
                received_objects: 0,
                bytes_total,
                prefix_stats: std::mem::take(&mut prefix_stats),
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
    let bytes_total = prefix_stats.total_bytes;
    Ok(DiffMergeOutcome {
        rows,
        plus: tally.plus,
        minus: tally.minus,
        astrisk: tally.astrisk - verified_equal,
        equal: tally.equal + verified_equal,
        verified_equal,
        unverified,
        received_batches: tally.received_batches,
        received_objects: tally.received_objects,
        bytes_total,
        prefix_stats,
    })
}

/// The diff data map: merge both sides and write the differing keys to
/// Parquet part `part` of `sink` (uncommitted until the run commits it), or
/// only count them when `sink` is `None`.
///
/// With `resume` (a range-aligned diff into a local dataset), a run that
/// stops part-way — interrupted, or a side failed — keeps the part up to
/// the last batch it finished and publishes where a `--resume` continues.
pub async fn data_map_task_diff_streaming(
    g_state: core::GlobalState,
    ranges: DiffRanges,
    sink: Option<PartSink>,
    output_config: OutputConfig,
    options: DiffOptions,
    part: usize,
    resume: Option<Arc<std::sync::Mutex<Option<crate::checkpoint::ResumeProgress>>>>,
) {
    data_map_task_diff_streaming_with_wal(
        g_state,
        ranges,
        sink,
        output_config,
        options,
        part,
        resume,
        None,
    )
    .await
}

/// Like [`data_map_task_diff_streaming`], optionally rotating and durably
/// WAL-committing closed parts mid-run via `wal` on local `-o DIR` runs.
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
    let aborted = move || abort_state.is_quit();
    let progress = ranges.progress.clone().filter(|_| resume.is_some());
    let merged = if let (Some(wal_ref), Some(sink_ref), Some(prog_ref)) = (&wal, &sink, &progress) {
        let (writer_tx, writer_rx) =
            tokio::sync::mpsc::channel::<DiffWriteBatch>(DIFF_WRITE_PIPELINE_CAP);
        let aborted_arc: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(aborted);
        let emitter = tokio::spawn(emit_ranges(ranges, writer_tx, Arc::clone(&aborted_arc)));
        let rotator = DiffWalRotator {
            writer: &mut parquet,
            wal: Some(Arc::clone(wal_ref)),
            rotate_rows: wal_ref.rotate_rows(),
            sink: sink_ref.clone(),
            output_config: output_config.clone(),
            current_part: &mut current_part,
            committed_parts: &mut committed_parts,
            last_wal_after: prog_ref.started_after.clone(),
        };
        run_diff_pipeline(
            writer_rx,
            emitter,
            DiffParquetOut::<crate::s3_output::PartWriter>::Rotating(rotator),
            options,
            aborted_arc,
            Some(quit_notify),
            Some(Arc::clone(prog_ref)),
        )
        .await
    } else if is_s3_sink && let Some(sink_ref) = &sink {
        let (writer_tx, writer_rx) =
            tokio::sync::mpsc::channel::<DiffWriteBatch>(DIFF_WRITE_PIPELINE_CAP);
        let aborted_arc: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(aborted);
        let progress_clone = progress.clone();
        let emitter = tokio::spawn(emit_ranges(ranges, writer_tx, Arc::clone(&aborted_arc)));
        let rotator = DiffWalRotator {
            writer: &mut parquet,
            wal: None,
            rotate_rows: crate::s3_output::s3_part_rows_from_env(),
            sink: sink_ref.clone(),
            output_config: output_config.clone(),
            current_part: &mut current_part,
            committed_parts: &mut committed_parts,
            last_wal_after: String::new(),
        };
        run_diff_pipeline(
            writer_rx,
            emitter,
            DiffParquetOut::<crate::s3_output::PartWriter>::Rotating(rotator),
            options,
            aborted_arc,
            Some(quit_notify),
            progress_clone,
        )
        .await
    } else {
        let (writer_tx, writer_rx) =
            tokio::sync::mpsc::channel::<DiffWriteBatch>(DIFF_WRITE_PIPELINE_CAP);
        let aborted_arc: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(aborted);
        let progress_clone = progress.clone();
        let emitter = tokio::spawn(emit_ranges(ranges, writer_tx, Arc::clone(&aborted_arc)));
        run_diff_pipeline(
            writer_rx,
            emitter,
            match parquet.as_mut() {
                Some(p) => DiffParquetOut::Borrowed(p),
                None => DiffParquetOut::None,
            },
            options,
            aborted_arc,
            Some(quit_notify),
            progress_clone,
        )
        .await
    };
    let mut stopped = None;
    let outcome = match merged {
        Ok(outcome) => Some(outcome),
        Err(e) => {
            log::debug!("Diff merge failed: {}", e);
            // A merge stopped because the run is quitting (a side failed
            // or the run was interrupted) is explained by that error. An
            // ordering violation is the endpoint breaking the listing
            // contract; anything else (a write or WAL error) is an output failure.
            if e.contains(DIFF_ORDER_VIOLATION) {
                g_state.record_fatal_kind(crate::error::ErrorKind::InconsistentListing, e);
                g_state.quit();
            } else if !g_state.is_quit() || (e != DIFF_ABORTED && !is_s3_sink) {
                g_state.note_output_error(format!("diff merge failed: {}", e));
                output_ok = false;
            } else if let Some(progress) = &progress {
                // Stopped by the run: what it wrote stands.
                stopped = progress.partial.lock().unwrap().take().map(|mut partial| {
                    let (after, covered_equal) = progress.resume_snapshot();
                    partial.equal = covered_equal + partial.verified_equal;
                    (partial, after)
                });
            }
            None
        }
    };
    // A stopped run that wrote nothing and got no further than where it
    // started keeps nothing.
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
        let rows = parquet.as_ref().map_or(0, |p| p.total_rows());
        let closed = match parquet.take() {
            Some(parquet) if rows > 0 => parquet.close().await.map(|_| true),
            _ => Ok(false),
        };
        match closed {
            Err(e) => {
                g_state.note_output_error(format!("diff output: {}", e));
                g_state.inc_output_error();
                g_state.quit();
                if let Some(sink) = &sink {
                    sink.discard(current_part).await;
                }
            }
            Ok(kept) => {
                if !kept && let Some(sink) = &sink {
                    sink.discard(current_part).await;
                }
                let mut all_parts = committed_parts;
                if kept {
                    all_parts.push(core::OutputPart {
                        index: current_part,
                        rows,
                    });
                }
                g_state.record_data(core::DataSummary {
                    objects: partial.plus + partial.minus + partial.astrisk + partial.equal,
                    folders: 0,
                    bytes: partial.bytes_total,
                    rows_written: committed_rows + if kept { rows } else { 0 },
                    top_prefixes: partial.prefix_stats.top_prefixes(TOP_PREFIXES),
                    parts: all_parts,
                    diff: Some(core::DiffCounts {
                        left_only: partial.plus,
                        right_only: partial.minus,
                        changed: partial.astrisk,
                        equal: partial.equal,
                        verified_equal: partial.verified_equal,
                        unverified: partial.unverified,
                    }),
                });
                if let Some(slot) = &resume {
                    *slot.lock().unwrap() = Some(crate::checkpoint::ResumeProgress {
                        remaining: vec![crate::checkpoint::ResumeRange {
                            start_after: after,
                            end: None,
                            prefix: None,
                            end_exclusive: false,
                        }],
                        ranges_with_progress: 1,
                    });
                }
            }
        }
        g_state.data_map_task_complete();
        g_state.quit();
        return;
    }

    let open_rows = parquet.as_ref().map_or(0, |p| p.total_rows());
    // A failed merge's part is discarded below: closing it first would only
    // wait on its last writes (a stalled upload included).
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
        // A partial merge describes part of one side against an unfinished
        // other side; it parses, which is what makes it dangerous. Likewise a
        // failed final close leaves a corrupt/incomplete temp file.
        sink.discard(current_part).await;
    }

    if let Some(outcome) = outcome {
        let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
        let mut all_parts = committed_parts;
        if sink.is_some() && output_ok {
            all_parts.push(core::OutputPart {
                index: current_part,
                rows: open_rows,
            });
        }
        g_state.record_data(core::DataSummary {
            objects: outcome.plus + outcome.minus + outcome.astrisk + outcome.equal,
            folders: 0,
            bytes: outcome.bytes_total,
            rows_written: committed_rows + if output_ok { open_rows } else { 0 },
            top_prefixes: outcome.prefix_stats.top_prefixes(TOP_PREFIXES),
            parts: all_parts,
            diff: Some(core::DiffCounts {
                left_only: outcome.plus,
                right_only: outcome.minus,
                changed: outcome.astrisk,
                equal: outcome.equal,
                verified_equal: outcome.verified_equal,
                unverified: outcome.unverified,
            }),
        });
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
    /// earlier ranges wait in its next batch.
    #[cfg_attr(not(test), allow(dead_code))]
    fn moved_to(&self, key: String, buffered: bool) {
        self.moved_to_with_equal(key, buffered, 0);
    }

    /// Like [`Self::moved_to`], also crediting `equal_count` equal keys covered
    /// up to `key`.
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

    /// The left key a resume continues after: every key up to it is
    /// accounted for (`""`: none).
    pub fn resume_after(&self) -> String {
        self.resume_snapshot().0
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
        let permit = self
            .order
            .acquire(self.id, key_hint, move |w| waiting(w))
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
    aborted: &(dyn Fn() -> bool + Send + Sync),
    failed: &(dyn Fn(&str) + Send + Sync),
) -> Result<DiffTally, String> {
    let mut left = DiffSideStream::of_range(left, "left");
    let mut right = DiffSideStream::of_range(right, "right");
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
    tally.received_batches = left.received_batches + right.received_batches;
    tally.received_objects = left.received_objects + right.received_objects;
    Ok(tally)
}

/// Read the ranges' rows in key order into `writer_tx`, regrouped into
/// batches of `DIFF_SINK_FLUSH_ROWS`.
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
            progress.sending(batch.last_key().map(str::to_string), batch.equal_count);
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
                    order.release();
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
                progress.moved_to_with_equal(start, false, trailing);
            }
            continue;
        };
        order.release();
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
        } else if let Some(key) = batch.progress_key {
            if let Some(progress) = progress {
                progress.moved_to_with_equal(key, false, batch.equal_count);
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

/// [`run_diff_merge_with`] over a range-aligned diff's ranges.
pub async fn run_diff_ranges<W: crate::utils::AsyncByteSink>(
    ranges: DiffRanges,
    parquet: Option<&mut crate::utils::AsyncParquetOutput<W>>,
    options: DiffOptions,
    aborted: impl Fn() -> bool + Send + Sync + 'static,
) -> Result<DiffMergeOutcome, String> {
    let (writer_tx, writer_rx) =
        tokio::sync::mpsc::channel::<DiffWriteBatch>(DIFF_WRITE_PIPELINE_CAP);
    let aborted: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(aborted);
    let progress = ranges.progress.clone();
    let emitter = tokio::spawn(emit_ranges(ranges, writer_tx, Arc::clone(&aborted)));
    run_diff_pipeline(
        writer_rx,
        emitter,
        match parquet {
            Some(p) => DiffParquetOut::Borrowed(p),
            None => DiffParquetOut::None,
        },
        options,
        aborted,
        None,
        progress,
    )
    .await
}

#[cfg(test)]
mod progress_tests {
    use super::*;

    #[test]
    fn progress_counts_only_what_the_writer_finished() {
        let p = DiffProgress::new("p/", "");
        assert_eq!(p.resume_after(), "", "nothing yet");
        p.record_start(1, "p/m");
        p.moved_to(p.range_start(1).unwrap(), false);
        assert_eq!(p.resume_after(), "p/m");
        p.sending(Some("q".to_string()), 10);
        p.record_start(2, "p/t");
        p.moved_to(p.range_start(2).unwrap(), true);
        assert_eq!(
            p.resume_snapshot(),
            ("p/m".to_string(), 0),
            "not written yet"
        );
        p.finished_batch();
        assert_eq!(p.resume_snapshot(), ("p/q".to_string(), 10));
        p.sending(Some("u".to_string()), 5);
        p.finished_batch();
        assert_eq!(p.resume_snapshot(), ("p/u".to_string(), 15));
    }

    #[test]
    fn progress_of_a_resume_starts_at_its_checkpoint() {
        let p = DiffProgress::new("p/", "p/k");
        assert_eq!(p.resume_after(), "p/k");
        let q = DiffProgress::new("p/", "");
        q.sending(Some(String::new()), 0);
        q.finished_batch();
        assert_eq!(q.resume_after(), "p/");
    }

    #[test]
    fn progress_ignores_the_order_of_send_and_finish() {
        let p = DiffProgress::new("", "");
        p.finished_batch();
        p.sending(Some("b".to_string()), 3);
        assert_eq!(p.resume_snapshot(), ("b".to_string(), 3));
    }
}

#[cfg(test)]
mod verify_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn changed_batch(keys: &[&str]) -> DiffWriteBatch {
        let mut lp = ObjectPage::new();
        let mut rp = ObjectPage::new();
        let mut batch = DiffColumnBatch::new();
        for (i, &k) in keys.iter().enumerate() {
            lp.push(k, ObjectProps::new_open(0, 7, [1; 16]));
            rp.push(k, ObjectProps::new_open(0, 7, [2; 16]));
            batch.push_changed(&lp, i, &rp, i, k);
        }
        batch
    }

    fn counting_verifier(calls: Arc<AtomicUsize>) -> ChecksumVerifier {
        Arc::new(move |_key: String| {
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Some(true) })
        })
    }

    async fn verify(
        batch: DiffWriteBatch,
        verifier: &ChecksumVerifier,
        aborted: &(dyn Fn() -> bool + Send + Sync),
    ) -> (DiffWriteBatch, usize, usize) {
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        VerifyingBatch::start(
            batch,
            verifier,
            &slots,
            aborted,
            None,
            std::future::pending(),
        )
        .await
        .settle()
        .await
    }

    #[tokio::test]
    async fn verify_batch_proves_equal_pairs() {
        let calls = Arc::new(AtomicUsize::new(0));
        let verifier = counting_verifier(Arc::clone(&calls));
        let (kept, proven, unverified) =
            verify(changed_batch(&["a", "b"]), &verifier, &|| false).await;
        assert!(kept.is_empty());
        assert_eq!((proven, unverified), (2, 0));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_late_verification_does_not_hold_back_the_next_ones() {
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        let verifier: ChecksumVerifier = Arc::new(move |key: String| {
            counted.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                if key == "a" {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
                Some(true)
            })
        });
        let slots = Arc::new(tokio::sync::Semaphore::new(2));
        let keys = ["a", "b", "c", "d", "e"];
        let started = tokio::time::timeout(
            Duration::from_secs(1),
            VerifyingBatch::start(
                changed_batch(&keys),
                &verifier,
                &slots,
                &|| false,
                None,
                std::future::pending(),
            ),
        )
        .await
        .expect("the late pair holds one slot, not the batch");
        assert_eq!(calls.load(Ordering::SeqCst), keys.len());
        let (kept, proven, unverified) = started.settle().await;
        assert!(kept.is_empty());
        assert_eq!((proven, unverified), (keys.len(), 0));
    }

    #[tokio::test]
    async fn verify_batch_starts_nothing_once_aborted() {
        let calls = Arc::new(AtomicUsize::new(0));
        let verifier = counting_verifier(Arc::clone(&calls));
        let (kept, proven, _) = verify(changed_batch(&["a", "b"]), &verifier, &|| true).await;
        assert_eq!(kept.len(), 2);
        assert_eq!(proven, 0);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn verify_batch_skips_disjoint_checksum_algorithms() {
        let mut lp = ObjectPage::new();
        let mut rp = ObjectPage::new();
        let mut batch = DiffColumnBatch::new();
        let specs = [
            ("disjoint", "CRC32", "SHA256"),
            ("shared", "SHA256", "SHA256"),
            ("omitted", "CRC64NVME", ""),
        ];
        for (i, (key, l_alg, r_alg)) in specs.iter().enumerate() {
            let mut left = ObjectProps::new_open(0, 7, [1; 16]);
            left.set_checksum_alg_mask(crate::core::checksum_algorithm_bit(l_alg));
            let mut right = ObjectProps::new_open(0, 7, [2; 16]);
            right.set_checksum_alg_mask(crate::core::checksum_algorithm_bit(r_alg));
            lp.push(key, left);
            rp.push(key, right);
            batch.push_changed(&lp, i, &rp, i, key);
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let verifier = counting_verifier(Arc::clone(&calls));
        let (kept, proven, unverified) = verify(batch, &verifier, &|| false).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!((proven, unverified), (2, 1));
        assert_eq!(kept.len(), 1);
        assert_eq!(kept.key(0), "disjoint");
    }

    #[tokio::test]
    async fn merge_diff_streams_enforces_2mib_key_byte_cap_on_long_keys() {
        // Test both (a) identical-key metadata diff (SoA fast path) and
        // (b) general interleaved merge with 1 KiB keys (6,000 differing rows =
        // ~6 MiB < 8,192 rows). Without amortized key-byte enforcement, all 6,000
        // rows would sit in a single ~6 MiB batch instead of flushing at ~2 MiB.
        for identical_keys in [true, false] {
            let (ltx, lrx) = tokio::sync::mpsc::channel::<ObjectPage>(16);
            let (rtx, rrx) = tokio::sync::mpsc::channel::<ObjectPage>(16);
            let pad = "x".repeat(1000);
            let total_rows = 6_000usize;
            for chunk in 0..6usize {
                let mut lp = ObjectPage::with_capacity(1000, 1000 * 1024);
                let mut rp = ObjectPage::with_capacity(1000, 1000 * 1024);
                for j in 0..1000usize {
                    let idx = chunk * 1000 + j;
                    let k = format!("{pad}/{idx:08}");
                    lp.push(&k, ObjectProps::new_open(0, 10, [1u8; 16]));
                    if identical_keys {
                        rp.push(&k, ObjectProps::new_open(0, 20, [2u8; 16]));
                    } else {
                        let rk = format!("{pad}/{idx:08}-r");
                        rp.push(&rk, ObjectProps::new_open(0, 20, [2u8; 16]));
                    }
                }
                ltx.send(lp).await.unwrap();
                rtx.send(rp).await.unwrap();
            }
            drop(ltx);
            drop(rtx);

            let mut left = DiffSideStream::of_range(lrx, "left");
            let mut right = DiffSideStream::of_range(rrx, "right");
            let mut sink = DiffRowSink::for_compare(crate::core::CompareMode::Etag);
            let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<DiffWriteBatch>(64);
            let mut out_tx_mut = out_tx;

            merge_diff_streams(
                &mut left,
                &mut right,
                (0, 0),
                true,
                crate::core::CompareMode::Etag,
                &mut out_tx_mut,
                &mut sink,
                &|| false,
            )
            .await
            .unwrap();
            sink.flush_all(&mut out_tx_mut).await.unwrap();
            drop(out_tx_mut);

            let mut batches = Vec::new();
            while let Some(b) = out_rx.recv().await {
                batches.push(b);
            }
            assert!(
                batches.len() >= 3,
                "identical_keys={identical_keys}: expected >= 3 flushed batches for >= 6 MiB of 1 KiB keys, got {}",
                batches.len()
            );
            let max_batch_bytes = batches
                .iter()
                .map(DiffColumnBatch::key_bytes_len)
                .max()
                .unwrap();
            // Amortized check flushes cleanly right around DIFF_SINK_MAX_KEY_BYTES (2 MiB),
            // never accumulating anywhere near 8 MiB.
            assert!(
                max_batch_bytes <= DIFF_SINK_MAX_KEY_BYTES + 256 * 1024,
                "identical_keys={identical_keys}: max batch key bytes {max_batch_bytes} exceeded bound"
            );
            let emitted_rows: usize = batches.iter().map(DiffColumnBatch::len).sum();
            let expected_rows = if identical_keys {
                total_rows
            } else {
                total_rows * 2
            };
            assert_eq!(emitted_rows, expected_rows);
        }
    }

    #[test]
    fn bracket_lcp_stripped_handles_deep_prefixes_utf8_and_strip_guards() {
        let mut left = ObjectPage::with_capacity(4, 256);
        let mut right = ObjectPage::with_capacity(4, 256);
        let base = "warehouse/prod/events/dt=2026-12-16/hr=00/中文前缀/";
        for i in 0..4 {
            left.push(
                &format!("src/{base}part-{i:04}.parquet"),
                ObjectProps::new_open(0, 100, [0u8; 16]),
            );
            right.push(
                &format!("dst_bk/{base}part-{i:04}.parquet"),
                ObjectProps::new_open(0, 100, [0u8; 16]),
            );
        }
        let lcp = bracket_lcp_stripped(&left, 0, 4, 4, &right, 0, 4, 7);
        assert_eq!(
            lcp,
            base.len() + "part-000".len(),
            "LCP must span full shared ASCII + multi-byte UTF-8 prefix"
        );
        // If strip length is larger than a key (fallback edge case), guard returns 0 safely.
        assert_eq!(bracket_lcp_stripped(&left, 0, 4, 999, &right, 0, 4, 7), 0);
        // Short random keys with no shared prefix return 0.
        let mut r1 = ObjectPage::with_capacity(2, 16);
        let mut r2 = ObjectPage::with_capacity(2, 16);
        r1.push("aaa", ObjectProps::default());
        r1.push("zzz", ObjectProps::default());
        r2.push("bbb", ObjectProps::default());
        r2.push("yyy", ObjectProps::default());
        assert_eq!(bracket_lcp_stripped(&r1, 0, 2, 0, &r2, 0, 2, 0), 0);
    }

    #[tokio::test]
    async fn unaligned_deep_prefix_and_utf8_diff_matches_naive_oracle() {
        // Test both same_prefix=true (page LCP + 64-row subblock LCP across boundary)
        // and same_prefix=false (cross-prefix stripped LCP with multi-byte UTF-8).
        for same_prefix in [true, false] {
            let (l_pfx, r_pfx) = if same_prefix {
                ("data/".to_string(), "data/".to_string())
            } else {
                ("src_a/".to_string(), "dst_bucket_b/".to_string())
            };
            let mut left_items: Vec<(String, u64)> = Vec::new();
            let mut right_items: Vec<(String, u64)> = Vec::new();
            let deep_a = "warehouse/analytics/prod/region=us-east-1/dt=2026-12-16/hr=00/日志/";
            let deep_b = "warehouse/analytics/prod/region=us-east-1/dt=2026-12-17/hr=01/数据/";
            // Insert 1 extra key on right at index 0 to break page alignment permanently.
            right_items.push((format!("{deep_a}0000-extra-inserted"), 7));
            for i in 0..300usize {
                let dir = if i < 150 { deep_a } else { deep_b };
                let rel = format!("{dir}part-{i:06}.parquet");
                if i % 37 == 5 {
                    left_items.push((rel, 100 + i as u64));
                } else if i % 41 == 9 {
                    right_items.push((rel, 200 + i as u64));
                } else if i % 53 == 11 {
                    left_items.push((rel.clone(), 100 + i as u64));
                    right_items.push((rel, 999 + i as u64));
                } else {
                    left_items.push((rel.clone(), 100 + i as u64));
                    right_items.push((rel, 100 + i as u64));
                }
            }
            left_items.sort_by(|a, b| a.0.cmp(&b.0));
            right_items.sort_by(|a, b| a.0.cmp(&b.0));

            let build_pages = |items: &[(String, u64)], pfx: &str| -> Vec<ObjectPage> {
                items
                    .chunks(100)
                    .map(|ch| {
                        let mut p = ObjectPage::with_capacity(ch.len(), ch.len() * 96);
                        for (rel, sz) in ch {
                            let mut md5 = [0u8; 16];
                            md5[..8].copy_from_slice(&sz.to_le_bytes());
                            p.push(&format!("{pfx}{rel}"), ObjectProps::new_open(0, *sz, md5));
                        }
                        p.page_hints |= crate::core::PAGE_HINT_SORTED;
                        p
                    })
                    .collect()
            };

            let (ltx, lrx) = tokio::sync::mpsc::channel(16);
            let (rtx, rrx) = tokio::sync::mpsc::channel(16);
            for p in build_pages(&left_items, &l_pfx) {
                ltx.send(p).await.unwrap();
            }
            drop(ltx);
            for p in build_pages(&right_items, &r_pfx) {
                rtx.send(p).await.unwrap();
            }
            drop(rtx);

            let mut left = DiffSideStream::of_range(lrx, "left");
            let mut right = DiffSideStream::of_range(rrx, "right");
            let mut sink = DiffRowSink::for_compare(crate::core::CompareMode::Etag);
            let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<DiffWriteBatch>(64);
            let mut out_tx_mut = out_tx;

            merge_diff_streams(
                &mut left,
                &mut right,
                (l_pfx.len(), r_pfx.len()),
                same_prefix,
                crate::core::CompareMode::Etag,
                &mut out_tx_mut,
                &mut sink,
                &|| false,
            )
            .await
            .unwrap();
            sink.flush_all(&mut out_tx_mut).await.unwrap();
            drop(out_tx_mut);

            let mut got: Vec<(String, u8)> = Vec::new();
            while let Some(b) = out_rx.recv().await {
                for i in 0..b.len() {
                    got.push((b.key(i).to_string(), b.status[i]));
                }
            }

            // Naive reference oracle.
            let mut expected: Vec<(String, u8)> = Vec::new();
            let (mut i, mut j) = (0, 0);
            while i < left_items.len() && j < right_items.len() {
                match left_items[i].0.cmp(&right_items[j].0) {
                    std::cmp::Ordering::Less => {
                        expected.push((left_items[i].0.clone(), 0));
                        i += 1;
                    }
                    std::cmp::Ordering::Greater => {
                        expected.push((right_items[j].0.clone(), 1));
                        j += 1;
                    }
                    std::cmp::Ordering::Equal => {
                        if left_items[i].1 != right_items[j].1 {
                            expected.push((left_items[i].0.clone(), 2));
                        }
                        i += 1;
                        j += 1;
                    }
                }
            }
            while i < left_items.len() {
                expected.push((left_items[i].0.clone(), 0));
                i += 1;
            }
            while j < right_items.len() {
                expected.push((right_items[j].0.clone(), 1));
                j += 1;
            }

            assert_eq!(got, expected, "same_prefix={same_prefix} LCP diff mismatch");
        }
    }
}
