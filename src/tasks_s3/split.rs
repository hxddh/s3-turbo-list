//! Adaptive long-tail splitting of list-mode segments.

use crate::auto_hints::FlatRun;
use crate::core::S3TaskContext;
use crate::s3::ListObjectsV2Request;
use log::{debug, info};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

// ── Adaptive long-tail splitting ───────────────────────────
//
// When the reactor has idle concurrency and a running segment has paged
// long enough to prove it is a long tail, a single delimiter probe on the
// segment's remaining range finds a real CommonPrefix boundary.  The
// segment task itself accepts the split at a page boundary (comparing the
// proposed cut against its authoritative cursor), shrinks its own
// end_before, and hands the right half back to the reactor as a child
// segment.  Anything uncertain — no structure, stale cut, probe error —
// results in no split.

/// Pages a segment must have processed before it is a split candidate.
const SPLIT_MIN_PAGES: u32 = 4;
/// Pages a split child must list before it is a candidate itself: it was
/// cut from a range known to be large, so one page (which gives it a cursor)
/// is enough.  Waiting `SPLIT_MIN_PAGES` made fan-out double only every
/// half-second or so, and a straggler finished before it could be split.
const SPLIT_CHILD_MIN_PAGES: u32 = 1;
/// Least a runtime-split child of a flat run gets, in pages: a range of a
/// page or so is finished by its own next page as soon as by children.
const SPLIT_CHILD_MIN_SPAN_PAGES: f64 = 2.0;
/// Most cuts one split probe proposes (children one segment adds at once).
const SPLIT_MAX_CUTS: usize = 64;
/// Reactor split-probe fallback cadence (event-driven stealing also triggers
/// immediately on segment completion and startup-discovery completion).
pub(super) const SPLIT_CHECK_INTERVAL_MS: u64 = 80;
/// Maximum ancestor-directory probe rungs per split attempt.
const SPLIT_PROBE_MAX_RUNGS: usize = 4;
/// Consecutive failed split probes (errors or timeouts, not "no boundary")
/// before a segment stops being probed.  A throttled or briefly unreachable
/// endpoint says nothing about the range's structure, so one failure must not
/// retire the segment; repeated failures stop the probes adding to the load.
const SPLIT_PROBE_MAX_FAILURES: u32 = 3;
/// Right half of a split, sent from the segment task to the reactor.
#[derive(Debug, Clone)]
pub(super) struct SplitRange {
    pub(super) start: String,
    pub(super) end: Option<String>,
    /// Optional exact leaf prefix scope: when set, the segment queries S3 with
    /// `prefix = p` (and `start_after = None` when `start` is empty) so S3
    /// finishes with `IsTruncated = false` at zero boundary overshoot.
    pub(super) scoped_prefix: Option<String>,
    /// Whether `end` is exclusive (`k < end`), inherited by the highest child
    /// when a parent preceding an exact leaf-prefix segment is split.
    pub(super) end_exclusive: bool,
    /// The segment this range was split off (its keys follow the parent's).
    pub(super) parent: usize,
    /// `true` when emitted from startup discovery (`hand_over`) rather than a
    /// runtime split of a proven long-tail segment.
    pub(super) from_discovery: bool,
}

pub(super) type SplitSender = tokio::sync::mpsc::UnboundedSender<SplitRange>;

/// The same relative key on the two sides of a diff: each side lists under
/// its own prefix, and a range of the diff is the same keys after either.
#[derive(Debug, Clone, Default)]
pub struct KeyMap {
    left: String,
    right: String,
}

impl KeyMap {
    pub fn new(left_prefix: &str, right_prefix: &str) -> Self {
        Self {
            left: left_prefix.to_string(),
            right: right_prefix.to_string(),
        }
    }

    fn swap(from: &str, to: &str, key: &str) -> String {
        if key.is_empty() {
            return String::new();
        }
        let rel = key.strip_prefix(from).unwrap_or(key);
        let mut out = String::with_capacity(to.len() + rel.len());
        out.push_str(to);
        out.push_str(rel);
        out
    }

    /// A left key (or the empty start) as the right side's key.
    pub fn to_right(&self, left_key: &str) -> String {
        Self::swap(&self.left, &self.right, left_key)
    }

    /// Whether `key` lies under the right side's prefix.
    pub(crate) fn holds_right(&self, key: &str) -> bool {
        key.len() > self.right.len() && key.starts_with(&self.right)
    }

    /// A right key (or the empty start) as the left side's key.
    pub(crate) fn to_left(&self, right_key: &str) -> String {
        Self::swap(&self.right, &self.left, right_key)
    }
}

/// The right side of a diff range, cut with the left (see `with_twin`).
struct Twin {
    control: Arc<SegmentControl>,
    keys: KeyMap,
}

/// Cold per-segment state protected by a single lock (replaces 5 separate
/// mutexes per segment and makes snapshot / split decisions atomic).
///
/// Lock order across twin diff controls is strictly:
/// `self.shaping -> twin.shaping -> self.inner -> twin.inner`.
struct SegmentInner {
    /// Last fully processed key; written by the segment task once per page.
    /// Starts at the segment's start, so a cut can never land before it.
    cursor: String,
    /// Upper boundary of the segment; shrunk on split.
    end_before: Option<String>,
    /// `true` when `end_before` is exclusive (`k < end_before`), used when the
    /// following child is an exact leaf-prefix segment starting inclusively at
    /// `prefix = end_before` with `start_after = None`.
    end_exclusive: bool,
    /// Last key whose page reached the output channel (`None`: nothing yet).
    /// Unlike `cursor` — recorded before the send, for split decisions — it
    /// only ever covers rows the data map will write, so an interrupted run
    /// can checkpoint "resume after this key" without losing a page.
    sent: Option<String>,
    /// The first and last key of the segment's latest page, and how many it
    /// held: where the keys run, read off for cuts without a probe.
    sample: Option<(String, String, usize)>,
}

/// Shared state between the reactor and one running segment.
pub(super) struct SegmentControl {
    /// Held by the segment task while it reads its end, trims a page to it
    /// and advances its cursor, and by anyone accepting a cut from outside
    /// the task (`accept_split_now_into` / `apply_cuts_now_into`): a cut
    /// accepted in between would leave the page trimmed at the old end, its
    /// rows past the cut listed again by the child.
    shaping: Mutex<()>,
    inner: Mutex<SegmentInner>,
    /// Optional exact leaf prefix scope inherited by any runtime-split child.
    scoped_prefix: Option<String>,
    pub(super) pages: AtomicU32,
    /// A probe or pending decision is in flight.
    splitting: AtomicBool,
    /// Child slots that in-flight probe may fill (its cut budget); counts
    /// against the idle budget while `splitting` is set.
    reserved: AtomicU32,
    /// No structural boundary exists in the remaining range; do not re-probe.
    unsplittable: AtomicBool,
    /// Page count the segment must reach before its next probe.  Pushed ahead
    /// after a failed probe, so retries back off with the segment's progress.
    next_probe_page: AtomicU32,
    /// Page count at which a runtime split last shrank this segment's range.
    /// Updated atomically under `shaping` alongside `end_before`, guaranteeing
    /// that neither `deep_tail` 0-RTT synthetic halving nor `head_blocking`
    /// ticks can re-split the same frozen cursor before real page progress.
    last_runtime_split_page: AtomicU32,
    /// `true` when a zero-RTT `local_cuts` check returned empty at the normal
    /// `SPLIT_CHILD_MIN_SPAN_PAGES` threshold (2 pages/child), so entering
    /// `deep_tail` (1 page/child) can immediately re-evaluate on the same page.
    local_short_normal: AtomicBool,
    /// Consecutive probes that failed (as opposed to finding no boundary).
    probe_failures: AtomicU32,
    /// Waiting for room in its output: a list segment whose channel is
    /// full, or a diff range waiting for the output budget. It sends no
    /// requests meanwhile, so it takes no concurrency slot.
    waiting: AtomicBool,
    /// The segment listed its range to the end: no cut is accepted any
    /// more (a probe answering after that would add an empty child, and in
    /// a diff link it after a parent the merge already moved past).
    finished: AtomicBool,
    /// A diff range: the right side's control, cut with this one.
    twin: Option<Twin>,
    /// Waiting for room in the output channel marks the segment waiting.
    /// Not for a diff range's left side: its channel is full while the
    /// right side catches up, which lists on.
    waits_on_channel: bool,
    /// Optional event-driven reactor wake signal fired when a page crosses the
    /// split watermark while idle capacity exists (eliminates waiting for the
    /// periodic 80 ms/20 ms split-check timer).
    split_wake: Option<SplitWake>,
}

/// Event-driven wake handle shared between the reactor and in-flight segments.
#[derive(Clone, Default)]
pub(super) struct SplitWake {
    has_idle: Arc<AtomicBool>,
    notify: Arc<tokio::sync::Notify>,
}

impl SplitWake {
    #[inline]
    pub(super) fn set_idle(&self, idle: bool) {
        self.has_idle.store(idle, Ordering::Relaxed);
    }

    pub(super) fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }

    #[inline]
    fn maybe_notify_on_page(&self, control: &SegmentControl, new_pages: u32) {
        if self.has_idle.load(Ordering::Relaxed)
            && !control.finished.load(Ordering::Relaxed)
            && !control.splitting.load(Ordering::Relaxed)
            && !control.unsplittable.load(Ordering::Relaxed)
            && new_pages >= control.next_probe_page.load(Ordering::Relaxed)
            && new_pages > control.last_runtime_split_page.load(Ordering::Relaxed)
        {
            self.notify.notify_one();
        }
    }

    #[inline]
    fn notify_waiting(&self) {
        self.notify.notify_one();
    }
}

impl SegmentControl {
    #[cfg(test)]
    pub(super) fn new(end: Option<String>) -> Self {
        Self::with_min_pages(end, SPLIT_MIN_PAGES)
    }

    /// Latency-adaptive minimum pages before a segment becomes a split
    /// candidate: 4 on LAN (`< 50 ms`) to avoid probing short ranges, 2 on WAN
    /// (`>= 50 ms`) to cut straggler reaction latency in half.
    pub(super) fn new_with_latency(end: Option<String>, latency_ms: Option<f64>) -> Self {
        let min_pages = if latency_ms.is_some_and(|ms| ms >= 50.0) {
            2
        } else {
            SPLIT_MIN_PAGES
        };
        Self::with_min_pages(end, min_pages)
    }

    /// Attach an exact leaf prefix scope (inherited by runtime-split children).
    pub(super) fn with_scoped_prefix(mut self, prefix: Option<String>) -> Self {
        self.scoped_prefix = prefix;
        self
    }

    /// Attach the reactor's event-driven split wake signal.
    pub(super) fn with_split_wake(mut self, wake: SplitWake) -> Self {
        self.split_wake = Some(wake);
        self
    }

    /// Mark the initial `end_before` boundary as exclusive (`k < end_before`),
    /// used when resuming a segment whose successor is an exact leaf-prefix child.
    pub(super) fn with_end_exclusive(self, end_exclusive: bool) -> Self {
        if end_exclusive {
            self.inner.lock().unwrap().end_exclusive = true;
        }
        self
    }

    /// Exact leaf prefix scope, if any.
    pub(super) fn scoped_prefix(&self) -> Option<&str> {
        self.scoped_prefix.as_deref()
    }

    /// The control of a segment whose range starts after `start`: its cursor
    /// starts there.
    pub(super) fn starting_at(self, start: &str) -> Self {
        start.clone_into(&mut self.inner.lock().unwrap().cursor);
        self
    }

    /// The segment task's page-shaping section (see `shaping`).
    pub(super) fn shaping(&self) -> std::sync::MutexGuard<'_, ()> {
        self.shaping.lock().unwrap()
    }

    /// Accept runtime split cuts for segment `index` directly under `shaping`:
    /// children are sent onto `split_tx` BEFORE releasing `shaping` so every
    /// split of a parent enters the single FIFO channel in strict descending
    /// order of `start` (matching `SegmentOrder::insert_after`'s LIFO invariant).
    /// Atomically records `last_runtime_split_page` and advances `next_probe_page`
    /// past the current page when cuts are accepted so the frozen cursor is never
    /// re-split before making real page progress; when no proposed cut falls inside
    /// the remaining range, advances `next_probe_page` via `record_too_short`
    /// atomically BEFORE releasing `splitting`.
    pub(super) fn accept_split_now_into(
        &self,
        index: usize,
        proposed: Vec<String>,
        split_tx: &SplitSender,
    ) -> usize {
        let _shaping = self.shaping();
        let twin = self.twin.as_ref();
        let _twin_shaping = twin.map(|t| t.control.shaping());
        if self.finished.load(Ordering::Acquire) {
            self.splitting.store(false, Ordering::Release);
            return 0;
        }
        let children = self.apply_cuts_locked(proposed, false);
        let accepted = children.len();
        if accepted == 0 {
            self.record_too_short();
            return 0;
        }
        let cur_pages = self.pages.load(Ordering::Acquire);
        self.last_runtime_split_page
            .store(cur_pages, Ordering::Release);
        self.next_probe_page
            .fetch_max(cur_pages.saturating_add(1), Ordering::Release);
        self.local_short_normal.store(false, Ordering::Relaxed);
        self.splitting.store(false, Ordering::Release);
        for mut child in children {
            child.parent = index;
            info!(
                "Segment {} accepted runtime split at '{}'",
                index, child.start
            );
            let _ = split_tx.send(child);
        }
        accepted
    }

    /// The control of a runtime-split child (see `SPLIT_CHILD_MIN_PAGES`).
    pub(super) fn new_child(end: Option<String>) -> Self {
        Self::with_min_pages(end, SPLIT_CHILD_MIN_PAGES)
    }

    fn with_min_pages(end: Option<String>, min_pages: u32) -> Self {
        Self {
            shaping: Mutex::new(()),
            inner: Mutex::new(SegmentInner {
                cursor: String::new(),
                end_before: end,
                end_exclusive: false,
                sent: None,
                sample: None,
            }),
            scoped_prefix: None,
            pages: AtomicU32::new(0),
            splitting: AtomicBool::new(false),
            reserved: AtomicU32::new(0),
            unsplittable: AtomicBool::new(false),
            next_probe_page: AtomicU32::new(min_pages),
            last_runtime_split_page: AtomicU32::new(0),
            local_short_normal: AtomicBool::new(false),
            probe_failures: AtomicU32::new(0),
            waiting: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            twin: None,
            waits_on_channel: true,
            split_wake: None,
        }
    }

    /// The left side of a diff range whose right side lists under `twin`:
    /// every cut ends both sides at the same key (`keys`), and only past
    /// what either has listed, so the two halves of a range stay the same
    /// keys and each child range is listed whole on both sides.
    pub(super) fn with_twin(mut self, twin: Arc<SegmentControl>, keys: KeyMap) -> Self {
        self.twin = Some(Twin {
            control: twin,
            keys,
        });
        self.waits_on_channel = false;
        self
    }

    /// Whether waiting for room in the output channel marks it waiting.
    pub(super) fn waits_on_channel(&self) -> bool {
        self.waits_on_channel
    }

    /// The segment listed its range to the end (taken under `shaping`, so a
    /// cut accepted from outside lands before or not at all).
    pub(super) fn mark_finished(&self) {
        let _shaping = self.shaping();
        self.finished.store(true, Ordering::Release);
    }

    /// Keep the segment's latest page (two keys or more) as its sample.
    pub(super) fn record_sample(&self, rows: &crate::core::ObjectPage) {
        if let (Some(first), Some(last), true) =
            (rows.first_key(), rows.last_key(), rows.len() >= 2)
        {
            self.inner.lock().unwrap().sample =
                Some((first.to_string(), last.to_string(), rows.len()));
        }
    }

    /// Mark the segment as waiting for its output channel (or done waiting).
    pub(super) fn set_waiting(&self, waiting: bool) {
        let prev = self.waiting.swap(waiting, Ordering::Relaxed);
        if waiting
            && !prev
            && let Some(wake) = &self.split_wake
        {
            wake.notify_waiting();
        }
    }

    /// Whether the segment is waiting for its output channel.
    pub(super) fn is_waiting(&self) -> bool {
        self.waiting.load(Ordering::Relaxed)
    }

    /// Last key whose page reached the output channel (for resume checkpoints).
    pub(super) fn sent_cursor(&self) -> Option<String> {
        self.inner.lock().unwrap().sent.clone()
    }

    /// Latest page sample (first key, last key, key count).
    fn latest_sample(&self) -> Option<(String, String, usize)> {
        self.inner.lock().unwrap().sample.clone()
    }

    /// Every key up to `cursor` in this segment has been handed to the data
    /// map (or filtered out): a resume may start after it.
    pub(super) fn record_sent(&self, cursor: &str) {
        let mut inner = self.inner.lock().unwrap();
        match inner.sent.as_mut() {
            Some(sent) => {
                sent.clear();
                sent.push_str(cursor);
            }
            None => inner.sent = Some(cursor.to_string()),
        }
    }

    /// A probe errored or timed out.  Retry later rather than retiring the
    /// segment — until failures repeat, which is a reason to stop probing.
    fn record_probe_failure(&self) {
        self.local_short_normal.store(false, Ordering::Relaxed);
        let failures = self.probe_failures.fetch_add(1, Ordering::Relaxed) + 1;
        if failures >= SPLIT_PROBE_MAX_FAILURES {
            self.unsplittable.store(true, Ordering::Release);
        } else {
            let pages = self.pages.load(Ordering::Relaxed);
            self.next_probe_page
                .store(pages.saturating_add(SPLIT_MIN_PAGES), Ordering::Release);
        }
        self.splitting.store(false, Ordering::Release);
    }

    /// The remaining range is too short to cut: look again only after
    /// `SPLIT_MIN_PAGES` more pages.
    fn record_too_short(&self) {
        self.local_short_normal.store(false, Ordering::Relaxed);
        let pages = self.pages.load(Ordering::Relaxed);
        self.next_probe_page
            .store(pages.saturating_add(SPLIT_MIN_PAGES), Ordering::Release);
        self.splitting.store(false, Ordering::Release);
    }

    /// Zero-RTT `local_cuts` returned empty: at normal `min_span = 2.0`, only
    /// defer by 1 page and mark `local_short_normal` so `deep_tail` (`1.0`)
    /// can split immediately on the same page; in `deep_tail`, defer normally
    /// so we never spin on a <2-page tail.
    fn record_local_too_short(&self, deep_tail: bool) {
        if deep_tail {
            self.record_too_short();
        } else {
            let pages = self.pages.load(Ordering::Relaxed);
            self.local_short_normal.store(true, Ordering::Release);
            self.next_probe_page
                .store(pages.saturating_add(1), Ordering::Release);
            self.splitting.store(false, Ordering::Release);
        }
    }

    pub(super) fn current_end(&self) -> Option<String> {
        self.inner.lock().unwrap().end_before.clone()
    }

    /// Current `(end_before, end_exclusive)` pair for page shaping.
    pub(super) fn current_end_spec(&self) -> (Option<String>, bool) {
        let inner = self.inner.lock().unwrap();
        (inner.end_before.clone(), inner.end_exclusive)
    }

    pub(super) fn record_page(&self, cursor: &str) {
        let mut inner = self.inner.lock().unwrap();
        let advanced = cursor > inner.cursor.as_str();
        inner.cursor.clear();
        inner.cursor.push_str(cursor);
        drop(inner);
        self.local_short_normal.store(false, Ordering::Relaxed);
        let new_pages = self.pages.fetch_add(1, Ordering::Release) + 1;
        if advanced && let Some(wake) = &self.split_wake {
            wake.maybe_notify_on_page(self, new_pages);
        }
    }

    /// Where the remaining range starts, and its end. A diff range's
    /// remaining range starts past what either side has listed: cuts
    /// behind the other side's cursor would be refused.
    fn snapshot(&self) -> (String, Option<String>) {
        let inner = self.inner.lock().unwrap();
        let mut cursor = inner.cursor.clone();
        let end = inner.end_before.clone();
        drop(inner);
        if let Some(t) = &self.twin {
            let other = t.keys.to_left(&t.control.inner.lock().unwrap().cursor);
            if other > cursor {
                cursor = other;
            }
        }
        (cursor, end)
    }

    /// Lightweight cursor-only read for diff target ordering (avoids cloning `end_before`).
    fn cursor_key(&self) -> String {
        let mut cursor = self.inner.lock().unwrap().cursor.clone();
        if let Some(t) = &self.twin {
            let other = t.keys.to_left(&t.control.inner.lock().unwrap().cursor);
            if other > cursor {
                cursor = other;
            }
        }
        cursor
    }

    /// Snapshot for right-side splitting of a diff range whose left side has
    /// already finished: returns `(right_floor, right_end)` where `right_floor`
    /// is strictly past both the right cursor and the left side's final cursor.
    fn right_snapshot(&self) -> Option<(String, Option<String>)> {
        let twin = self.twin.as_ref()?;
        let left_done = self.inner.lock().unwrap().cursor.clone();
        let right_inner = twin.control.inner.lock().unwrap();
        let mut cursor = right_inner.cursor.clone();
        let right_end = right_inner.end_before.clone();
        drop(right_inner);
        if !left_done.is_empty() {
            let left_as_right = twin.keys.to_right(&left_done);
            if left_as_right > cursor {
                cursor = left_as_right;
            }
        }
        Some((cursor, right_end))
    }

    #[cfg(test)]
    fn is_split_candidate(&self) -> bool {
        self.is_split_candidate_for(false, false)
    }

    pub(super) fn is_split_candidate_for(&self, deep_tail: bool, is_head_blocking: bool) -> bool {
        if self.finished.load(Ordering::Acquire)
            || self.splitting.load(Ordering::Acquire)
            || self.unsplittable.load(Ordering::Acquire)
            || self.is_waiting()
        {
            return false;
        }
        let pages = self.pages.load(Ordering::Acquire);
        if pages <= self.last_runtime_split_page.load(Ordering::Acquire) {
            return false;
        }
        let next = self.next_probe_page.load(Ordering::Acquire);
        if pages >= next {
            return true;
        }
        if pages >= 1 && deep_tail && self.local_short_normal.load(Ordering::Acquire) {
            return true;
        }
        if pages >= 1
            && is_head_blocking
            && next <= SPLIT_MIN_PAGES
            && self.probe_failures.load(Ordering::Relaxed) == 0
        {
            return true;
        }
        false
    }

    #[cfg(test)]
    fn is_right_split_candidate(&self) -> bool {
        self.is_right_split_candidate_for(false, false)
    }

    /// Whether this diff range's right side (`twin`) has a long tail eligible
    /// for runtime splitting while the left side is finished, unsplittable, or
    /// strongly outpaced by the right side (`is_head_blocking` or right has at
    /// least `max(2 * left_pages, 2 * SPLIT_MIN_PAGES)` pages while left is
    /// not itself eligible/splitting).
    pub(super) fn is_right_split_candidate_for(
        &self,
        deep_tail: bool,
        is_head_blocking: bool,
    ) -> bool {
        if self.is_waiting() {
            return false;
        }
        let Some(twin) = self.twin.as_ref() else {
            return false;
        };
        if !twin
            .control
            .is_split_candidate_for(deep_tail, is_head_blocking)
        {
            return false;
        }
        if self.finished.load(Ordering::Acquire) || self.unsplittable.load(Ordering::Acquire) {
            return true;
        }
        if self.splitting.load(Ordering::Acquire) || self.is_split_candidate_for(deep_tail, false) {
            return false;
        }
        let left_pages = self.pages.load(Ordering::Acquire);
        let right_pages = twin.control.pages.load(Ordering::Acquire);
        (is_head_blocking && right_pages > left_pages)
            || right_pages >= left_pages.saturating_mul(2).max(SPLIT_MIN_PAGES * 2)
    }

    /// Apply external cuts (from startup discovery) directly under `shaping`
    /// and push every created child onto `split_tx` BEFORE releasing `shaping`
    /// so discovery hand-overs share the exact same FIFO ordering guarantee as
    /// runtime splits (never inverting `SegmentOrder::insert_after`).
    ///
    /// When `self` (the left side of a diff range) has already finished while
    /// its right side (`twin`) is still listing a long tail, delegates the
    /// mapped cuts to `accept_right_split_now_into` so right-heavy diffs still
    /// parallelize on discovery cuts.
    pub(super) fn apply_cuts_now_into(
        &self,
        parent: usize,
        cuts: &[String],
        exact_leaf_prefixes: bool,
        split_tx: &SplitSender,
    ) -> usize {
        if cuts.is_empty() {
            return 0;
        }
        if self.finished.load(Ordering::Acquire) {
            if let Some(twin) = self.twin.as_ref()
                && !twin.control.finished.load(Ordering::Acquire)
            {
                let cuts_right: Vec<String> = cuts.iter().map(|c| twin.keys.to_right(c)).collect();
                return self.accept_right_split_now_into(parent, cuts_right, true, split_tx);
            }
            return 0;
        }
        let _shaping = self.shaping();
        let twin = self.twin.as_ref();
        let _twin_shaping = twin.map(|t| t.control.shaping());
        if self.finished.load(Ordering::Acquire) {
            drop(_twin_shaping);
            drop(_shaping);
            if let Some(twin) = twin
                && !twin.control.finished.load(Ordering::Acquire)
            {
                let cuts_right: Vec<String> = cuts.iter().map(|c| twin.keys.to_right(c)).collect();
                return self.accept_right_split_now_into(parent, cuts_right, true, split_tx);
            }
            return 0;
        }
        let use_leaf_scope = exact_leaf_prefixes && twin.is_none() && self.scoped_prefix.is_none();
        let children = self.apply_cuts_locked(cuts.iter().cloned(), use_leaf_scope);
        let count = children.len();
        for mut child in children {
            child.parent = parent;
            child.from_discovery = true;
            let _ = split_tx.send(child);
        }
        count
    }

    #[cfg(test)]
    pub(super) fn apply_cuts_now(&self, cuts: &[String]) -> Vec<SplitRange> {
        if cuts.is_empty() || self.finished.load(Ordering::Acquire) {
            return Vec::new();
        }
        let _shaping = self.shaping();
        let twin = self.twin.as_ref();
        let _twin_shaping = twin.map(|t| t.control.shaping());
        if self.finished.load(Ordering::Acquire) {
            return Vec::new();
        }
        self.apply_cuts_locked(cuts.iter().cloned(), false)
    }

    /// Shared core of `accept_split_now_into` and `apply_cuts_now_into`. Caller
    /// must hold `self.shaping` (and `twin.control.shaping` if `self.twin.is_some()`).
    fn apply_cuts_locked(
        &self,
        proposed: impl IntoIterator<Item = String>,
        exact_leaf_prefixes: bool,
    ) -> Vec<SplitRange> {
        let twin = self.twin.as_ref();
        let mut inner = self.inner.lock().unwrap();
        let mut twin_inner = twin.map(|t| t.control.inner.lock().unwrap());
        let twin_cursor = twin
            .zip(twin_inner.as_ref())
            .map(|(t, ti)| t.keys.to_left(&ti.cursor));
        let mut cuts: Vec<String> = proposed
            .into_iter()
            .filter(|c| {
                c.as_str() > inner.cursor.as_str()
                    && twin_cursor.as_deref().is_none_or(|t| c.as_str() > t)
                    && inner.end_before.as_deref().is_none_or(|e| c.as_str() < e)
            })
            .collect();
        cuts.sort();
        cuts.dedup();
        let Some(first) = cuts.first().cloned() else {
            return Vec::new();
        };
        if let (Some(t), Some(ti)) = (twin, twin_inner.as_mut()) {
            ti.end_before = Some(t.keys.to_right(&first));
        }
        let old_end = inner.end_before.replace(first);
        let old_end_exclusive = inner.end_exclusive;
        if exact_leaf_prefixes && old_end.is_none() {
            // Exact leaf prefixes: parent stops strictly BEFORE `cuts[0]` so
            // even a 0-byte directory marker equal to `cuts[i]` is owned by
            // child `i` (`prefix = cuts[i], start_after = None`), and each
            // child finishes with `IsTruncated = false` at zero overshoot.
            inner.end_exclusive = true;
            let mut children = Vec::with_capacity(cuts.len());
            for prefix in cuts {
                children.push(SplitRange {
                    start: String::new(),
                    end: None,
                    scoped_prefix: Some(prefix),
                    end_exclusive: false,
                    parent: 0,
                    from_discovery: true,
                });
            }
            children.reverse();
            return children;
        }
        inner.end_exclusive = false;
        let last_idx = cuts.len() - 1;
        let mut children = Vec::with_capacity(cuts.len());
        for (i, start) in cuts.iter().enumerate() {
            children.push(SplitRange {
                start: start.clone(),
                end: cuts.get(i + 1).cloned().or_else(|| old_end.clone()),
                scoped_prefix: self.scoped_prefix.clone(),
                end_exclusive: i == last_idx && old_end_exclusive,
                parent: 0, // set by caller
                from_discovery: false,
            });
        }
        children.reverse();
        children
    }

    /// Accept right-side cuts (`cuts_right`, in right key space) for a diff
    /// range whose left side has already finished while its right side is
    /// still listing. Takes locks in the same `left -> right` order as
    /// `accept_split_now_into`, rejects any cut at or before the left side's
    /// final cursor (so every left key stays matched in parent `index`),
    /// shrinks the right side's `end_before`, and queues the mapped child
    /// ranges on `split_tx` before releasing `twin.control.shaping()`.
    pub(super) fn accept_right_split_now_into(
        &self,
        index: usize,
        proposed_right: Vec<String>,
        from_discovery: bool,
        split_tx: &SplitSender,
    ) -> usize {
        let Some(twin) = self.twin.as_ref() else {
            return 0;
        };
        let _left_shaping = self.shaping();
        let _right_shaping = twin.control.shaping();
        if twin.control.finished.load(Ordering::Acquire) {
            if !from_discovery {
                twin.control.splitting.store(false, Ordering::Release);
            }
            return 0;
        }
        let mut left_inner = self.inner.lock().unwrap();
        let mut right_inner = twin.control.inner.lock().unwrap();
        let left_cursor = left_inner.cursor.as_str();
        let left_end = left_inner.end_before.as_deref();
        let right_cursor = right_inner.cursor.as_str();
        let right_end = right_inner.end_before.as_deref();
        let mut cuts_right: Vec<String> = proposed_right
            .into_iter()
            .filter(|c| {
                let c_left = twin.keys.to_left(c);
                c.as_str() > right_cursor
                    && right_end.is_none_or(|e| c.as_str() < e)
                    && c_left.as_str() > left_cursor
                    && left_end.is_none_or(|e| c_left.as_str() < e)
            })
            .collect();
        cuts_right.sort();
        cuts_right.dedup();
        let Some(first_right) = cuts_right.first().cloned() else {
            drop(right_inner);
            drop(left_inner);
            if !from_discovery {
                twin.control.record_too_short();
            }
            return 0;
        };
        if !from_discovery {
            let cur_pages = twin.control.pages.load(Ordering::Acquire);
            twin.control
                .last_runtime_split_page
                .store(cur_pages, Ordering::Release);
            twin.control
                .next_probe_page
                .fetch_max(cur_pages.saturating_add(1), Ordering::Release);
            twin.control
                .local_short_normal
                .store(false, Ordering::Relaxed);
            twin.control.splitting.store(false, Ordering::Release);
        }
        let first_left = twin.keys.to_left(&first_right);
        right_inner.end_before = Some(first_right);
        right_inner.end_exclusive = false;
        let old_left_end = left_inner.end_before.replace(first_left);
        let old_left_exclusive = std::mem::replace(&mut left_inner.end_exclusive, false);
        drop(right_inner);
        drop(left_inner);
        let cuts_left: Vec<String> = cuts_right.iter().map(|c| twin.keys.to_left(c)).collect();
        let mut children = Vec::with_capacity(cuts_left.len());
        let last_idx = cuts_left.len() - 1;
        for (i, start) in cuts_left.iter().enumerate() {
            children.push(SplitRange {
                start: start.clone(),
                end: cuts_left
                    .get(i + 1)
                    .cloned()
                    .or_else(|| old_left_end.clone()),
                scoped_prefix: None,
                end_exclusive: i == last_idx && old_left_exclusive,
                parent: index,
                from_discovery,
            });
        }
        children.reverse();
        let accepted = children.len();
        for child in children {
            info!(
                "Segment {} accepted right-side {} split at '{}'",
                index,
                if from_discovery {
                    "discovery"
                } else {
                    "runtime"
                },
                child.start
            );
            let _ = split_tx.send(child);
        }
        accepted
    }
}

/// Ancestor directories of `cursor`, deepest first, ending at the listing
/// prefix: `big/a/0005` → `["big/a/", "big/", <listing_prefix>]`.
fn ancestor_dirs(cursor: &str, listing_prefix: &str) -> Vec<String> {
    let mut dirs = Vec::new();
    let mut idx = cursor.len();
    while let Some(pos) = cursor[..idx].rfind('/') {
        let dir = &cursor[..pos + 1];
        if dir.len() <= listing_prefix.len() {
            break;
        }
        dirs.push(dir.to_string());
        idx = pos;
    }
    if dirs.last().map(String::as_str) != Some(listing_prefix) {
        dirs.push(listing_prefix.to_string());
    }
    dirs
}

/// What a split probe learned about a segment's remaining range.
enum SplitProbe {
    /// Real boundaries strictly inside the range, ascending (at least one).
    Cut(Vec<String>),
    /// The probes completed and found no boundary to cut at.
    NoBoundary,
    /// A probe request errored or timed out: nothing was learned.
    Failed,
    /// The range is too short to cut now; asked again later at no cost
    /// (no back-off: a segment waiting for the merge lists no pages, and
    /// backing off by pages left it uncut until the merge reached it).
    TooShort,
}

/// One delimiter probe per ancestor rung; returns up to `k` CommonPrefixes
/// strictly inside `(cursor, end)`, evenly spread. When no rung has one and
/// the rung pages together hold every remaining key of the range, cuts at
/// their quantiles; otherwise falls back to flat-range cuts spread over the
/// remaining keys.
async fn probe_split_candidate(
    ctx: &S3TaskContext,
    listing_prefix: &str,
    cursor: &str,
    end: Option<&str>,
    flat_high: &FlatHigh,
    k: usize,
    deep_tail: bool,
) -> SplitProbe {
    let all_dirs = ancestor_dirs(cursor, listing_prefix);
    // Prune ancestor rungs strictly above the first directory that encloses
    // `end`: every key in `(cursor, end)` must start with that directory, so
    // higher ancestors can never contain an in-range CommonPrefix or key.
    let mut dirs: Vec<String> = Vec::with_capacity(all_dirs.len().min(SPLIT_PROBE_MAX_RUNGS));
    let mut enclosed = false;
    for dir in all_dirs {
        let stops_here = end.is_some_and(|e| e.starts_with(dir.as_str()));
        dirs.push(dir);
        if stops_here {
            enclosed = true;
            break;
        }
        if dirs.len() >= SPLIT_PROBE_MAX_RUNGS {
            break;
        }
    }
    // When the ladder reaches the listing prefix or an `end`-enclosing
    // ancestor, every key left in the range is either under a CommonPrefix
    // some rung returns or a file directly in a rung (a `<Contents>` of its
    // page). So when no rung has a CommonPrefix inside the range and no rung
    // page is truncated, the rung pages' in-range keys are all of them — no
    // flat-cut probes needed.
    let mut complete = enclosed || dirs.last().map(String::as_str) == Some(listing_prefix);
    let mut known: Vec<String> = Vec::new();
    // Listing rows per key seen on the rung pages (1 but under `--versions`).
    let mut rows_per_key: f64 = 1.0;
    // The deepest rung's page, when it is a full page of keys inside the
    // range with more to follow: a sample of the flat run the range lists.
    let mut leaf: Option<FlatRun> = None;

    // Probe all valid rungs concurrently via `FuturesUnordered`: if Rung 0
    // returns in-range `CommonPrefixes`, return immediately without waiting
    // for slower ancestor rungs; if Rung 0 errors, still keep valid higher
    // rungs instead of discarding them.
    let mut rung_results: Vec<Option<Result<RungPage, String>>> =
        (0..dirs.len()).map(|_| None).collect();
    if dirs.len() == 1 {
        rung_results[0] = Some(rung_page(ctx, dirs[0].as_str(), cursor).await);
    } else if dirs.len() > 1 {
        let mut in_flight: futures_util::stream::FuturesUnordered<_> = dirs
            .iter()
            .enumerate()
            .map(|(i, dir)| {
                let dir = dir.as_str();
                async move { (i, rung_page(ctx, dir, cursor).await) }
            })
            .collect();
        while let Some((idx, res)) = futures_util::StreamExt::next(&mut in_flight).await {
            if idx == 0
                && let Ok(ref page) = res
            {
                let mut candidates: Vec<String> = page
                    .prefixes
                    .iter()
                    .filter(|c| c.as_str() > cursor && end.is_none_or(|e| c.as_str() < e))
                    .cloned()
                    .collect();
                if !candidates.is_empty() {
                    candidates.sort();
                    candidates.dedup();
                    return SplitProbe::Cut(spread_picks(candidates, k.min(16)));
                }
            }
            rung_results[idx] = Some(res);
        }
    }

    let mut any_error = false;
    for (rung, (dir, rung_res)) in dirs.into_iter().zip(rung_results).enumerate() {
        let rung_page = match rung_res.expect("all rungs polled") {
            Ok(page) => page,
            Err(e) => {
                debug!("Split probe failed for prefix '{}': {}", dir, e);
                any_error = true;
                complete = false;
                continue;
            }
        };
        let mut candidates: Vec<String> = rung_page
            .prefixes
            .into_iter()
            .filter(|c| c.as_str() > cursor && end.is_none_or(|e| c.as_str() < e))
            .collect();
        if !candidates.is_empty() {
            candidates.sort();
            candidates.dedup();
            return SplitProbe::Cut(spread_picks(candidates, k.min(16)));
        }
        let rows = rung_page.rows;
        let truncated = rung_page.truncated;
        // Rows are keys, and a listing page counts versions under
        // `--versions`: a page holds this many keys.
        rows_per_key = rows_per_key.max(rung_page.rows_per_key);
        let page_keys = |page: usize| keys_per_page(page, rows_per_key);
        let in_range = |k: &String| k.as_str() > cursor && end.is_none_or(|e| k.as_str() < e);
        // The deepest rung's page reaches past the segment's end: it holds
        // every key left in the range (no CommonPrefix of it is inside), so
        // the segment's own next page finishes the range.
        let page = ctx.max_keys.filter(|m| *m > 0).map_or(1000, |m| m as usize);
        if rung == 0
            && let Some(e) = end
            && rows.iter().any(|k| k.as_str() >= e)
            && rows.iter().filter(|k| in_range(k)).count() <= page_keys(page)
        {
            return SplitProbe::NoBoundary;
        }
        if rung == 0 && truncated && rows.len() >= 2 && rows.iter().all(in_range) {
            leaf = Some(FlatRun {
                prefix: dir.clone(),
                first_key: rows[0].clone(),
                last_key: rows[rows.len() - 1].clone(),
                // In the listing's units (versions under `--versions`).
                keys: (rows.len() as f64 * rows_per_key) as usize,
            });
        }
        if complete {
            if !truncated {
                known.extend(rows.into_iter().filter(in_range));
            } else {
                complete = false;
            }
        }
    }
    if any_error && leaf.is_none() {
        return SplitProbe::Failed;
    }
    if complete {
        // Every remaining key is in hand. When one page holds them, the
        // segment's next page finishes the range: cutting it would only add
        // requests (a child per sliver). Otherwise each child gets at least
        // a page. With fewer than two keys in hand, take the flat cut as
        // before rather than retire the segment on the rung pages' word.
        let page = ctx.max_keys.filter(|m| *m > 0).map_or(1000, |m| m as usize);
        let page = keys_per_page(page, rows_per_key);
        if known.len() >= 2 && known.len() <= page {
            return SplitProbe::NoBoundary;
        }
        let k = k.min(known.len() / page).max(1);
        let cuts = quantile_cuts(known, k);
        if !cuts.is_empty() {
            return SplitProbe::Cut(cuts);
        }
    }

    if let Some(run) = leaf {
        return cut_flat_run(ctx, run, cursor, end, k, deep_tail).await;
    }
    probe_flat_cut(ctx, listing_prefix, cursor, end, flat_high, k).await
}

/// Keys a listing page of `page` rows holds, at `rows_per_key` rows a key
/// (versions and delete markers under `--versions`; 1 otherwise).
fn keys_per_page(page: usize, rows_per_key: f64) -> usize {
    ((page as f64 / rows_per_key.max(1.0)) as usize).max(1)
}

/// One rung of a split probe: a delimiter page of `dir` after `cursor`.
struct RungPage {
    prefixes: Vec<String>,
    rows: Vec<String>,
    truncated: bool,
    /// Listing rows per key on the page: versions and delete markers per
    /// key under `--versions` (a listing page counts those), else 1.
    rows_per_key: f64,
}

async fn rung_page(ctx: &S3TaskContext, dir: &str, cursor: &str) -> Result<RungPage, String> {
    if ctx.versions {
        // `list --versions`: its keys include those with only a delete
        // marker left, which ListObjectsV2 does not see.
        let page = crate::probe::versions_page(
            &ctx.window,
            ctx.operation_timeout_secs,
            &ctx.s3_client,
            &ctx.s3_bucket_name,
            crate::probe::VersionsQuery {
                prefix: dir,
                delimiter: Some("/"),
                key_marker: Some(cursor),
                version_marker: None,
                max_keys: None,
            },
        )
        .await?;
        return Ok(RungPage {
            prefixes: page.prefixes,
            rows_per_key: if page.keys.is_empty() {
                1.0
            } else {
                page.rows as f64 / page.keys.len() as f64
            },
            rows: page.keys,
            truncated: page.truncated,
        });
    }
    let response = crate::probe::send(&ctx.window, ctx.operation_timeout_secs, || {
        let req = ListObjectsV2Request {
            prefix: dir,
            start_after: Some(cursor),
            continuation_token: None,
            delimiter: Some("/"),
            max_keys: None,
            summary_only: true,
            want_trace_headers: false,
        };
        async move { ctx.s3_client.list_objects_v2(&req).await }
    })
    .await?;
    let page = response.page;
    let rows: Vec<String> = (0..page.objects.len())
        .map(|i| page.objects.key(i).to_string())
        .collect();
    Ok(RungPage {
        prefixes: page.common_prefixes,
        rows,
        truncated: page.is_truncated,
        rows_per_key: 1.0,
    })
}

/// Cut the rest of a flat run the segment lists, from a page of it (`run`,
/// the keys right after the cursor), the way startup cuts flat runs: along
/// the keys' number, scoped to the run's directory.
async fn cut_flat_run(
    ctx: &S3TaskContext,
    run: FlatRun,
    cursor: &str,
    end: Option<&str>,
    k: usize,
    deep_tail: bool,
) -> SplitProbe {
    let in_range = |c: &str| c > cursor && end.is_none_or(|e| c < e);
    let probe =
        |prefix: String, start_after: Option<String>| first_key_after(ctx, prefix, start_after);
    let scale = crate::flat_cut::RunScale::new(&run.first_key, &run.last_key, &run.prefix);
    let bounded = scale
        .as_ref()
        .zip(end)
        .and_then(|(scale, end)| scale.spans_to(end).map(|spans| (scale, spans)));
    let min_span = if deep_tail {
        1.0
    } else {
        SPLIT_CHILD_MIN_SPAN_PAGES
    };
    let cuts: Vec<String> = match bounded {
        Some((scale, spans)) if spans.is_finite() && spans > 0.0 => {
            // When `--max-keys` is omitted, a truncated rung page's key count
            // IS the server's actual page size (`spans` is already in pages);
            // when `--max-keys` is explicit, scale rung spans into listing pages.
            let effective_page = ctx
                .max_keys
                .filter(|m| *m > 0)
                .map_or(run.keys.max(1), |m| m as usize) as f64;
            let pages = spans * run.keys as f64 / effective_page;
            let children = (pages / min_span).floor() as usize;
            if children < 2 {
                return SplitProbe::TooShort;
            }
            let k = k.min(children - 1);
            // Overflow-safe positions in thousandths of a page span, evenly over the range.
            let span = (spans * 1000.0).min(u128::MAX as f64) as u128;
            let candidates: Vec<String> = (1..=k as u128)
                .filter_map(|j| {
                    let pos = crate::flat_cut::mul_div_u128(span, j, k as u128 + 1)?;
                    scale.at_fraction(pos, 1000)
                })
                .collect();
            let found = futures_util::future::join_all(
                candidates
                    .into_iter()
                    .map(|c| probe(run.prefix.clone(), Some(c))),
            )
            .await;
            found
                .into_iter()
                .filter_map(|key| key.ok().flatten())
                .collect()
        }
        _ => {
            let bounded_probe = |prefix: String, start_after: Option<String>| {
                let fut = probe(prefix, start_after);
                async move {
                    let res = fut.await?;
                    Ok(res.filter(|k| end.is_none_or(|e| k.as_str() < e)))
                }
            };
            crate::auto_hints::partition_flat_runs(std::slice::from_ref(&run), k, bounded_probe)
                .await
        }
    };
    let mut cuts: Vec<String> = cuts.into_iter().filter(|c| in_range(c)).collect();
    cuts.sort();
    cuts.dedup();
    if cuts.is_empty() {
        SplitProbe::Failed
    } else {
        SplitProbe::Cut(cuts)
    }
}

/// Cuts of a segment's remaining range `(cursor, end)` read off its own
/// latest page (`sample`: first key, last key, keys), with no request: the
/// page's keys give the run's number scale (as startup sizes flat runs), the
/// range is measured along it, and the cuts are evenly spread positions on
/// it, each child at least `SPLIT_CHILD_MIN_SPAN_PAGES` pages. A cut need
/// not be a key: segments are contiguous ranges, so any cut keeps the
/// listing exact, and one that lands in a gap costs its child one empty
/// request — what a probe validating it would have cost, without the round
/// trip. `None` when the keys have no number to read or the range ends past
/// the run (the probes decide then); empty when the range is too short to
/// cut now.
#[cfg(test)]
fn local_cuts(
    sample: &(String, String, usize),
    listing_prefix: &str,
    cursor: &str,
    end: &str,
    k: usize,
    page: usize,
) -> Option<Vec<String>> {
    local_cuts_with_min_span(
        sample,
        listing_prefix,
        cursor,
        end,
        k,
        page,
        SPLIT_CHILD_MIN_SPAN_PAGES,
    )
}

fn local_cuts_with_min_span(
    sample: &(String, String, usize),
    listing_prefix: &str,
    cursor: &str,
    end: &str,
    k: usize,
    _page: usize,
    min_span_pages: f64,
) -> Option<Vec<String>> {
    let (first, last, _keys) = sample;
    let scale = crate::flat_cut::RunScale::new(first, last, listing_prefix)?;
    if !end.starts_with(&scale.scope) {
        return None;
    }
    let (from, to) = (scale.spans_to(cursor)?, scale.spans_to(end)?);
    if to <= from {
        return None;
    }
    // `sample` comes directly from one full listing page of this segment, so
    // `1.0` span on `scale` IS one listing page of this endpoint (even when
    // the provider caps page sizes below 1,000 keys).
    let pages = to - from;
    let children = (pages / min_span_pages.max(1.0)).floor() as usize;
    if children < 2 {
        return Some(Vec::new());
    }
    let k = k.min(children - 1);
    let mut cuts: Vec<String> = (1..=k)
        .filter_map(|j| {
            let at = from + (to - from) * j as f64 / (k + 1) as f64;
            scale.at_fraction((at * 1000.0) as u128, 1000)
        })
        .filter(|c| c.as_str() > cursor && c.as_str() < end)
        .collect();
    cuts.sort();
    cuts.dedup();
    if cuts.is_empty() {
        return None;
    }
    Some(cuts)
}

/// The first key under `prefix` after `start_after`: one `max-keys=1` probe.
async fn first_key_after(
    ctx: &S3TaskContext,
    prefix: String,
    start_after: Option<String>,
) -> Result<Option<String>, String> {
    crate::probe::first_key(
        &ctx.window,
        ctx.operation_timeout_secs,
        &ctx.s3_client,
        &ctx.s3_bucket_name,
        &prefix,
        start_after.as_deref(),
        ctx.versions,
    )
    .await
}

/// `k` of `sorted` (distinct, ascending), evenly spread; the middle one for
/// `k == 1`; all of them when they fit.
fn spread_picks(sorted: Vec<String>, k: usize) -> Vec<String> {
    let n = sorted.len();
    let k = k.max(1);
    if n <= k {
        return sorted;
    }
    if k == 1 {
        return vec![sorted[n / 2].clone()];
    }
    (1..=k).map(|j| sorted[j * n / (k + 1)].clone()).collect()
}

/// Up to `k` cuts at the quantiles of a range's remaining keys, all of them
/// in hand: every piece keeps at least one key (the lower median for `k ==
/// 1`).  Empty below two keys.
fn quantile_cuts(mut keys: Vec<String>, k: usize) -> Vec<String> {
    keys.sort_unstable();
    keys.dedup();
    let n = keys.len();
    if n < 2 {
        return Vec::new();
    }
    let k = k.max(1);
    let mut idx: Vec<usize> = (1..=k).map(|j| j * (n - 1) / (k + 1)).collect();
    idx.dedup();
    idx.into_iter().map(|i| keys[i].clone()).collect()
}

/// The median of a range's remaining keys, all of them in hand (the lower
/// median, so both halves keep at least one key); `None` below two keys.
#[cfg(test)]
fn median_cut(keys: Vec<String>) -> Option<String> {
    quantile_cuts(keys, 1).into_iter().next()
}

/// Near-maximal real key of the listing, shared by a run's split probes: an
/// open-ended segment (the last one) needs an upper end to cut toward, and
/// estimating it costs several probe rounds, so the estimate is kept.
pub(super) type FlatHigh = Arc<Mutex<Option<String>>>;

/// Flat-range split: no CommonPrefix structure exists, so cut near the middle
/// of the segment's remaining keys with max_keys=1 probes (see `flat_cut`):
/// a candidate between the cursor and the segment's upper end — its end
/// bound, or the listing's estimated high key when it is open-ended — whose
/// probe returns the real key that becomes the cut. The boundary is always an
/// observed key, never a synthetic guess, and children are themselves
/// splittable, so fan-out continues recursively.
async fn probe_flat_cut(
    ctx: &S3TaskContext,
    listing_prefix: &str,
    cursor: &str,
    end: Option<&str>,
    flat_high: &FlatHigh,
    k: usize,
) -> SplitProbe {
    let probe = |candidate: String| async move {
        first_key_after(ctx, listing_prefix.to_string(), Some(candidate.clone()))
            .await
            .map_err(|e| format!("probe at '{}' failed: {}", candidate, e))
    };
    let known_high = flat_high.lock().unwrap().clone();
    match crate::flat_cut::find_flat_cuts(
        listing_prefix,
        cursor,
        end,
        known_high.as_deref(),
        k.max(1),
        true,
        &probe,
    )
    .await
    {
        Ok((cuts, high)) => {
            if let Some(high) = high {
                let mut shared = flat_high.lock().unwrap();
                if shared.as_ref().is_none_or(|k| high > *k) {
                    *shared = Some(high);
                }
            }
            if cuts.is_empty() {
                SplitProbe::NoBoundary
            } else {
                SplitProbe::Cut(cuts)
            }
        }
        Err(e) => {
            debug!("Flat cut {}", e);
            SplitProbe::Failed
        }
    }
}

/// Choose which in-flight segments to probe for a split this tick.  Returns
/// segment indices busiest-first (most pages = most remaining range), bounded
/// so that total outstanding probes never exceed the idle slots: probes
/// already in flight (segments marked `splitting`, including ones with a
/// proposal pending acceptance) count against the budget.  This fills all
/// idle slots in a single pass while keeping probe-request cost bounded on
/// rate-limited providers.
/// Idle slots not yet promised to an in-flight probe: each probe holds the
/// child slots it may fill (its cut budget, at least one).
fn unreserved_slots(controls: &HashMap<usize, Arc<SegmentControl>>, idle_capacity: usize) -> usize {
    let reserved: usize = controls
        .values()
        .map(|c| {
            let mut r = 0usize;
            if c.splitting.load(Ordering::Acquire) {
                r += c.reserved.load(Ordering::Relaxed).max(1) as usize;
            }
            if let Some(t) = &c.twin
                && t.control.splitting.load(Ordering::Acquire)
            {
                r += t.control.reserved.load(Ordering::Relaxed).max(1) as usize;
            }
            r
        })
        .sum();
    idle_capacity.saturating_sub(reserved)
}

/// Cuts a diff range's probe aims at: the idle slots are shared between a
/// quarter as many ranges.
const RANGE_PROBE_CUTS: usize = 4;

/// Policy flags controlling runtime split target selection and zero-RTT cuts.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct SplitProbePolicy {
    pub(super) in_key_order: bool,
    pub(super) deep_tail: bool,
    pub(super) allow_network_probes: bool,
    /// Current `merge_head` segment index blocking `SegmentOrder` in diff mode.
    pub(super) priority_head: Option<usize>,
    /// `true` in diff mode when ahead segments are already parked waiting on
    /// `priority_head` (e.g. `DIFF_OUTPUT_BUDGET` saturated), so split budget
    /// should concentrate directly on `priority_head`.
    pub(super) head_blocking: bool,
}

fn same_parent_dir(a: &str, b: &str) -> bool {
    a.rfind('/').map(|i| &a[..=i]) == b.rfind('/').map(|i| &b[..=i])
}

/// The segments to probe for cuts. A listing probes the busiest. A diff
/// (`in_key_order`) probes its ranges lowest in key order, about
/// `RANGE_PROBE_CUTS` cuts each: the writer reads the ranges' rows in key
/// order, so the range it reads is cut first. When `head_blocking` is true
/// and `priority_head` is eligible, concentrates the full budget onto
/// `priority_head` alone so it clears `DIFF_OUTPUT_BUDGET` immediately.
#[cfg(test)]
fn select_split_targets(
    controls: &HashMap<usize, Arc<SegmentControl>>,
    idle_capacity: usize,
    in_key_order: bool,
) -> Vec<usize> {
    let budget = unreserved_slots(controls, idle_capacity);
    select_split_targets_with_budget(
        controls,
        budget,
        SplitProbePolicy {
            in_key_order,
            ..Default::default()
        },
        |_| true,
    )
}

fn select_split_targets_with_budget(
    controls: &HashMap<usize, Arc<SegmentControl>>,
    budget: usize,
    policy: SplitProbePolicy,
    eligible: impl Fn(usize) -> bool,
) -> Vec<usize> {
    if budget == 0 {
        return Vec::new();
    }
    if policy.in_key_order
        && policy.head_blocking
        && let Some(head) = policy.priority_head
        && eligible(head)
        && controls
            .get(&head)
            .is_some_and(|c| c.is_split_candidate_for(policy.deep_tail, true))
    {
        return vec![head];
    }
    let candidates = controls.iter().filter(|(idx, c)| {
        if !eligible(**idx) {
            return false;
        }
        let is_head_blocking = policy.head_blocking && policy.priority_head == Some(**idx);
        c.is_split_candidate_for(policy.deep_tail, is_head_blocking)
    });
    if policy.in_key_order {
        let mut lowest: Vec<(usize, String)> = candidates
            .map(|(index, c)| (*index, c.cursor_key()))
            .collect();
        lowest.sort_by(|a, b| {
            let a_head = policy.priority_head == Some(a.0);
            let b_head = policy.priority_head == Some(b.0);
            b_head
                .cmp(&a_head)
                .then_with(|| a.1.cmp(&b.1))
                .then_with(|| a.0.cmp(&b.0))
        });
        return lowest
            .into_iter()
            .take(budget.div_ceil(RANGE_PROBE_CUTS))
            .map(|(index, _)| index)
            .collect();
    }
    let mut busiest: Vec<(usize, u32)> = candidates
        .map(|(index, c)| (*index, c.pages.load(Ordering::Relaxed)))
        .collect();
    // Busiest first; index breaks ties for deterministic selection. When many
    // slots are idle (> 8), concentrate cuts on the busiest quarter of targets
    // so long tails fan out deeply instead of probing small 4-page segments.
    busiest.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    let max_targets = if budget > 8 {
        budget.div_ceil(RANGE_PROBE_CUTS).max(8)
    } else {
        budget
    };
    busiest
        .into_iter()
        .take(max_targets)
        .map(|(index, _)| index)
        .collect()
}

/// Probe splittable in-flight segments in the background (see
/// `select_split_targets_with_budget`), up to the idle-slot budget. Each probe
/// applies its cut under `shaping` and emits children directly onto `split_tx`.
#[allow(clippy::too_many_arguments)]
pub(super) fn maybe_start_split_probes(
    ctx: &S3TaskContext,
    start_prefix: &str,
    controls: &HashMap<usize, Arc<SegmentControl>>,
    idle_capacity: usize,
    policy: SplitProbePolicy,
    eligible: impl Fn(usize) -> bool,
    flat_high: &FlatHigh,
    split_tx: &SplitSender,
    probes: &mut tokio::task::JoinSet<()>,
) {
    let free = unreserved_slots(controls, idle_capacity);
    let targets = select_split_targets_with_budget(controls, free, policy, eligible);
    if targets.is_empty() {
        return;
    }
    // Idle slots are shared between the probed segments: one straggler alone
    // with 64 idle slots is cut into up to 65 pieces in one probe, instead of
    // doubling once per probe and page.
    let share = (free / targets.len().max(1)).clamp(1, SPLIT_MAX_CUTS);
    let min_span_pages = if policy.deep_tail {
        1.0
    } else {
        SPLIT_CHILD_MIN_SPAN_PAGES
    };
    let page = ctx.max_keys.filter(|m| *m > 0).map_or(1000, |m| m as usize);
    for index in targets {
        let control = Arc::clone(&controls[&index]);
        let (cursor, end) = control.snapshot();
        if end.as_deref().is_some_and(|e| cursor.as_str() >= e) {
            control.unsplittable.store(true, Ordering::Release);
            continue;
        }
        if cursor.is_empty() {
            continue;
        }
        let scoped = control.scoped_prefix();
        let seg_prefix = scoped.unwrap_or(start_prefix);
        // Breakthrough 5: evaluate zero-RTT `local_cuts` synchronously inline
        // before paying a tokio task spawn or waiting a reactor loop tick.
        // Zero-probe cuts run even when the network probe budget is spent.
        if let Some(sample) = control.latest_sample()
            && let Some(end_ref) = end.as_deref()
            && let Some(cuts) = local_cuts_with_min_span(
                &sample,
                seg_prefix,
                &cursor,
                end_ref,
                share,
                page,
                min_span_pages,
            )
        {
            if cuts.is_empty() {
                control.record_local_too_short(policy.deep_tail);
            } else if !ctx.is_quit() {
                control.probe_failures.store(0, Ordering::Relaxed);
                control.accept_split_now_into(index, cuts, split_tx);
            }
            continue;
        }
        // Endgame bounded halving: when most concurrency slots are idle and a
        // proven multi-page segment has an explicit upper bound in the same
        // directory (e.g. non-numeric keys or cross-scope UUIDv7 boundaries),
        // halve synthetically in 0 RTT without spending a network probe.
        if policy.deep_tail
            && control.pages.load(Ordering::Acquire) >= 2
            && let Some(end_ref) = end.as_deref()
            && same_parent_dir(&cursor, end_ref)
            && let Some(mid) = crate::flat_cut::flat_cut_candidate(&cursor, seg_prefix, end_ref)
        {
            if !ctx.is_quit() {
                control.probe_failures.store(0, Ordering::Relaxed);
                control.accept_split_now_into(index, vec![mid], split_tx);
            }
            continue;
        }
        if !policy.allow_network_probes {
            continue;
        }
        control.reserved.store(share as u32, Ordering::Relaxed);
        control.splitting.store(true, Ordering::Release);
        let probe_ctx = ctx.clone();
        let listing_prefix = seg_prefix.to_string();
        // A leaf-scoped segment must NOT share the bucket-wide `flat_high`,
        // which points outside `seg_prefix` and would poison flat-cut probes.
        let flat_high = if scoped.is_some() {
            Arc::new(Mutex::new(None))
        } else {
            Arc::clone(flat_high)
        };
        let split_tx = split_tx.clone();
        let deep_tail = policy.deep_tail;
        probes.spawn(async move {
            let found = probe_split_candidate(
                &probe_ctx,
                &listing_prefix,
                &cursor,
                end.as_deref(),
                &flat_high,
                share,
                deep_tail,
            )
            .await;
            match found {
                SplitProbe::Cut(_) if probe_ctx.is_quit() => {
                    // The run is stopping: its resume ranges are being taken.
                    control.splitting.store(false, Ordering::Release);
                }
                SplitProbe::Cut(cuts) => {
                    debug!(
                        "Split probe for segment {}: proposing {} cut(s) from '{}'",
                        index,
                        cuts.len(),
                        cuts[0]
                    );
                    control.probe_failures.store(0, Ordering::Relaxed);
                    // Accepted at once under `shaping` and queued onto `split_tx`
                    // before releasing `shaping` (or backing off `next_probe_page`
                    // atomically before releasing `splitting` if no cut fits).
                    control.accept_split_now_into(index, cuts, &split_tx);
                }
                SplitProbe::Failed => {
                    debug!(
                        "Split probe for segment {} failed; will retry after more pages",
                        index
                    );
                    control.record_probe_failure();
                }
                SplitProbe::TooShort => {
                    // Its range only shrinks as it lists: not a candidate
                    // again until it has listed more (it was picked first
                    // every round, lowest in key order, holding a probe
                    // place the segments after it needed).
                    control.record_too_short();
                }
                SplitProbe::NoBoundary => {
                    debug!(
                        "Split probe for segment {}: no structural boundary in remaining range",
                        index
                    );
                    control.unsplittable.store(true, Ordering::Release);
                    control.splitting.store(false, Ordering::Release);
                }
            }
        });
    }
}

/// Probe right-heavy diff ranges whose left side has already finished while
/// the right side (`twin`) is still listing a long tail. Prevents a range with
/// 0–1k left keys and millions of right keys from serializing at 1 page/RTT.
#[allow(clippy::too_many_arguments)]
pub(super) fn maybe_start_right_split_probes(
    right_ctx: &S3TaskContext,
    right_prefix: &str,
    controls: &HashMap<usize, Arc<SegmentControl>>,
    idle_capacity: usize,
    policy: SplitProbePolicy,
    eligible: impl Fn(usize) -> bool,
    right_flat_high: &FlatHigh,
    split_tx: &SplitSender,
    probes: &mut tokio::task::JoinSet<()>,
) {
    let free = unreserved_slots(controls, idle_capacity);
    if free == 0 {
        return;
    }
    let targets: Vec<usize> = if policy.head_blocking
        && let Some(head) = policy.priority_head
        && eligible(head)
        && controls
            .get(&head)
            .is_some_and(|c| c.is_right_split_candidate_for(policy.deep_tail, true))
    {
        vec![head]
    } else {
        let mut lowest: Vec<(usize, String)> = controls
            .iter()
            .filter(|(idx, c)| {
                if !eligible(**idx) {
                    return false;
                }
                let is_head_blocking = policy.head_blocking && policy.priority_head == Some(**idx);
                c.is_right_split_candidate_for(policy.deep_tail, is_head_blocking)
            })
            .filter_map(|(index, c)| Some((*index, c.right_snapshot()?.0)))
            .collect();
        if lowest.is_empty() {
            return;
        }
        lowest.sort_by(|a, b| {
            let a_head = policy.priority_head == Some(a.0);
            let b_head = policy.priority_head == Some(b.0);
            b_head
                .cmp(&a_head)
                .then_with(|| a.1.cmp(&b.1))
                .then_with(|| a.0.cmp(&b.0))
        });
        lowest
            .into_iter()
            .take(free.div_ceil(RANGE_PROBE_CUTS))
            .map(|(index, _)| index)
            .collect()
    };
    let share = (free / targets.len().max(1)).clamp(1, SPLIT_MAX_CUTS);
    let min_span_pages = if policy.deep_tail {
        1.0
    } else {
        SPLIT_CHILD_MIN_SPAN_PAGES
    };
    let page = right_ctx
        .max_keys
        .filter(|m| *m > 0)
        .map_or(1000, |m| m as usize);
    for index in targets {
        let control = Arc::clone(&controls[&index]);
        let Some(twin) = control.twin.as_ref() else {
            continue;
        };
        let twin_control = Arc::clone(&twin.control);
        let Some((cursor, end)) = control.right_snapshot() else {
            continue;
        };
        if end.as_deref().is_some_and(|e| cursor.as_str() >= e) {
            twin_control.unsplittable.store(true, Ordering::Release);
            continue;
        }
        if cursor.is_empty() {
            continue;
        }
        if let Some(sample) = twin_control.latest_sample()
            && let Some(end_ref) = end.as_deref()
            && let Some(cuts_right) = local_cuts_with_min_span(
                &sample,
                right_prefix,
                &cursor,
                end_ref,
                share,
                page,
                min_span_pages,
            )
        {
            if cuts_right.is_empty() {
                twin_control.record_local_too_short(policy.deep_tail);
            } else if !right_ctx.is_quit() {
                twin_control.probe_failures.store(0, Ordering::Relaxed);
                control.accept_right_split_now_into(index, cuts_right, false, split_tx);
            }
            continue;
        }
        if policy.deep_tail
            && twin_control.pages.load(Ordering::Acquire) >= 2
            && let Some(end_ref) = end.as_deref()
            && same_parent_dir(&cursor, end_ref)
            && let Some(mid) = crate::flat_cut::flat_cut_candidate(&cursor, right_prefix, end_ref)
        {
            if !right_ctx.is_quit() {
                twin_control.probe_failures.store(0, Ordering::Relaxed);
                control.accept_right_split_now_into(index, vec![mid], false, split_tx);
            }
            continue;
        }
        if !policy.allow_network_probes {
            continue;
        }
        twin_control.reserved.store(share as u32, Ordering::Relaxed);
        twin_control.splitting.store(true, Ordering::Release);
        let probe_ctx = right_ctx.clone();
        let listing_prefix = right_prefix.to_string();
        let flat_high = Arc::clone(right_flat_high);
        let split_tx = split_tx.clone();
        let deep_tail = policy.deep_tail;
        probes.spawn(async move {
            let found = probe_split_candidate(
                &probe_ctx,
                &listing_prefix,
                &cursor,
                end.as_deref(),
                &flat_high,
                share,
                deep_tail,
            )
            .await;
            match found {
                SplitProbe::Cut(_) if probe_ctx.is_quit() => {
                    twin_control.splitting.store(false, Ordering::Release);
                }
                SplitProbe::Cut(cuts_right) => {
                    debug!(
                        "Right-side split probe for segment {}: proposing {} cut(s) from '{}'",
                        index,
                        cuts_right.len(),
                        cuts_right[0]
                    );
                    twin_control.probe_failures.store(0, Ordering::Relaxed);
                    control.accept_right_split_now_into(index, cuts_right, false, &split_tx);
                }
                SplitProbe::Failed => {
                    twin_control.record_probe_failure();
                }
                SplitProbe::TooShort => {
                    twin_control.record_too_short();
                }
                SplitProbe::NoBoundary => {
                    twin_control.unsplittable.store(true, Ordering::Release);
                    twin_control.splitting.store(false, Ordering::Release);
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_segment_too_short_to_cut_waits_for_more_pages() {
        // Lowest in key order, it was picked again every round while its
        // range only shrank, holding a probe place the segments after it
        // needed.
        let control = SegmentControl::new_child(Some("k9".to_string())).starting_at("k0");
        for i in 0..SPLIT_MIN_PAGES {
            control.record_page(&format!("k1-{i}"));
        }
        assert!(control.is_split_candidate());
        control.splitting.store(true, Ordering::Relaxed);
        control.record_too_short();
        assert!(!control.is_split_candidate());
        for i in 0..SPLIT_MIN_PAGES {
            control.record_page(&format!("k2-{i}"));
        }
        assert!(control.is_split_candidate());
    }

    #[test]
    fn test_a_finished_segment_accepts_no_cut() {
        let control = SegmentControl::new_child(Some("b/x/".to_string())).starting_at("a/1");
        control.record_page("a/9");
        control.mark_finished();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        // A probe answering late proposes a cut still above the cursor.
        assert_eq!(
            control.accept_split_now_into(0, vec!["b/".to_string()], &tx),
            0
        );
        assert!(rx.try_recv().is_err());
        assert_eq!(control.current_end().as_deref(), Some("b/x/"));
    }

    #[test]
    fn test_apply_cuts_now_succeeds_during_inflight_runtime_probe() {
        // Simulate a runtime split probe currently in flight (`splitting = true`).
        let control = SegmentControl::new(Some("z/".to_string())).starting_at("a/0");
        control.record_page("a/1");
        control.splitting.store(true, Ordering::Release);

        // Startup hand_over applies cuts directly without being blocked.
        let children = control.apply_cuts_now(&["b/".to_string(), "m/".to_string()]);
        assert_eq!(children.len(), 2);
        assert_eq!(control.current_end().as_deref(), Some("b/"));
        assert!(control.splitting.load(Ordering::Acquire));

        // When the in-flight runtime probe later finishes with a stale cut past
        // the newly shrunk end ("b/"), accept_split_now_into cleanly discards it.
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        assert_eq!(
            control.accept_split_now_into(0, vec!["f/".to_string()], &tx),
            0
        );
        assert!(rx.try_recv().is_err());
        assert!(!control.splitting.load(Ordering::Acquire));
        assert_eq!(control.current_end().as_deref(), Some("b/"));
    }

    #[test]
    fn test_local_cuts_read_the_range_off_the_latest_page() {
        // A page of 1000 keys spans obj-000001000..obj-000001999; the range
        // (obj-000001999, obj-000011000) holds about nine pages.
        let sample = (
            "obj-000001000".to_string(),
            "obj-000001999".to_string(),
            1000,
        );
        let cuts = local_cuts(&sample, "", "obj-000001999", "obj-000011000", 15, 1000).unwrap();
        // At least two pages a child: four cuts, evenly spread, inside.
        assert_eq!(cuts.len(), 3, "{cuts:?}");
        assert!(cuts.windows(2).all(|w| w[0] < w[1]));
        assert!(
            cuts.iter()
                .all(|c| c.as_str() > "obj-000001999" && c.as_str() < "obj-000011000")
        );
        // Too short to cut now: empty, not a failure.
        let short = local_cuts(&sample, "", "obj-000001999", "obj-000004000", 15, 1000).unwrap();
        assert!(short.is_empty());
        // The end past the run (outside its scope): the probes decide.
        assert!(local_cuts(&sample, "", "obj-000001999", "zzz", 15, 1000).is_none());
    }

    #[test]
    fn test_multi_way_split_yields_contiguous_children_last_first() {
        let control = SegmentControl::new(Some("z".to_string()));
        control.record_page("b");
        control.splitting.store(true, Ordering::Relaxed);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        // Unordered, with one cut behind the cursor and one past the end.
        let accepted = control.accept_split_now_into(
            0,
            vec!["m".into(), "a".into(), "f".into(), "zz".into(), "f".into()],
            &tx,
        );
        assert_eq!(accepted, 2);
        let mut ranges: Vec<(String, Option<String>)> = Vec::new();
        while let Ok(c) = rx.try_recv() {
            ranges.push((c.start, c.end));
        }
        assert_eq!(
            ranges,
            vec![
                ("m".to_string(), Some("z".to_string())),
                ("f".to_string(), Some("m".to_string())),
            ]
        );
        assert_eq!(control.current_end().as_deref(), Some("f"));
        assert!(!control.splitting.load(Ordering::Relaxed));
    }

    #[test]
    fn test_in_flight_probes_hold_their_whole_cut_budget() {
        let mut controls = HashMap::new();
        let busy = control_with_pages(10);
        busy.reserved.store(6, Ordering::Relaxed);
        busy.splitting.store(true, Ordering::Relaxed);
        controls.insert(0, busy);
        controls.insert(1, control_with_pages(10));
        // Six of eight idle slots belong to segment 0's probe.
        assert_eq!(unreserved_slots(&controls, 8), 2);
        assert_eq!(select_split_targets(&controls, 8, false), vec![1]);
        assert!(select_split_targets(&controls, 6, false).is_empty());
        // A finished probe's reservation no longer counts.
        controls[&0].splitting.store(false, Ordering::Relaxed);
        assert_eq!(unreserved_slots(&controls, 8), 8);
    }

    #[test]
    fn test_cuts_before_a_segment_start_are_dropped_before_its_first_page() {
        // A child (m, z] that has not listed a page yet: startup cuts below
        // its start would re-list its parent's range.
        let control = SegmentControl::new_child(Some("z".into())).starting_at("m");
        control.splitting.store(true, Ordering::Relaxed);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let accepted =
            control.accept_split_now_into(0, vec!["b".into(), "f".into(), "p".into()], &tx);
        assert_eq!(accepted, 1);
        let starts: Vec<String> = std::iter::from_fn(|| rx.try_recv().ok())
            .map(|c| c.start)
            .collect();
        assert_eq!(starts, ["p"]);
        assert_eq!(control.current_end().as_deref(), Some("p"));
    }

    #[test]
    fn test_outside_cuts_wait_for_the_page_being_shaped() {
        let control = Arc::new(SegmentControl::new(Some("z".into())).starting_at("a"));
        control.splitting.store(true, Ordering::Relaxed);
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let shaping = control.shaping();
        let accepter = {
            let control = Arc::clone(&control);
            std::thread::spawn(move || control.accept_split_now_into(0, vec!["m".into()], &tx))
        };
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!accepter.is_finished(), "the cut waits for the page");
        // The page is trimmed at the end it read, and the cursor moves on.
        assert_eq!(control.current_end().as_deref(), Some("z"));
        control.record_page("c");
        drop(shaping);
        assert_eq!(accepter.join().unwrap(), 1);
        assert_eq!(control.current_end().as_deref(), Some("m"));
    }

    #[test]
    fn test_a_probe_split_is_queued_before_its_segment_can_finish() {
        // A probe accepts a cut while the segment finishes on its own page.
        // Whichever wins the shaping section, once `mark_finished` returns
        // every child the probe accepted is already queued: the reactor,
        // which completes when segments have joined and no child is queued,
        // can never complete without it.
        for _ in 0..20_000 {
            let control = Arc::new(SegmentControl::new(Some("z".into())).starting_at("a"));
            control.splitting.store(true, Ordering::Relaxed);
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let probe = {
                let control = Arc::clone(&control);
                std::thread::spawn(move || control.accept_split_now_into(0, vec!["m".into()], &tx))
            };
            control.mark_finished();
            let queued = std::iter::from_fn(|| rx.try_recv().ok()).count();
            let accepted = probe.join().unwrap();
            assert!(
                queued == accepted,
                "accepted {} queued {}",
                accepted,
                queued
            );
        }
    }

    #[test]
    fn test_discovery_apply_cuts_and_runtime_split_preserve_segment_order() {
        // Reproduces the v2.1.0 intermittent `diff` out-of-order bug:
        // A runtime split accepts a higher cut (`"m"`) into `split_tx` and then
        // startup discovery hands over lower cuts (`"d"`, `"h"`). Because both
        // enqueue onto the single FIFO `split_tx` while holding `shaping()`,
        // draining `split_tx` and calling `SegmentOrder::insert_after(parent, child)`
        // MUST yield strictly ascending key order with zero inversions!
        let parent = Arc::new(SegmentControl::new(Some("z".into())).starting_at("a"));
        parent.record_page("b");
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

        // Runtime split fires first on [a, z) -> cuts at "m", shrinking parent to [a, m).
        parent.splitting.store(true, Ordering::Relaxed);
        let accepted = parent.accept_split_now_into(0, vec!["m".into()], &tx);
        assert_eq!(accepted, 1);

        // Discovery handover arrives next on the same parent (now [a, m)) with ["d", "h"].
        let cuts = parent.apply_cuts_now_into(0, &["d".into(), "h".into()], false, &tx);
        assert_eq!(cuts, 2);

        // Drain FIFO and link into SegmentOrder just like `reactor.rs`.
        let mut order: Vec<(usize, String, Option<String>)> =
            vec![(0, "a".into(), parent.current_end())];
        let mut next_id = 1usize;
        while let Ok(sr) = rx.try_recv() {
            let id = next_id;
            next_id += 1;
            let parent_pos = order
                .iter()
                .position(|(sid, _, _)| *sid == sr.parent)
                .unwrap();
            // `SegmentOrder::insert_after(parent, child)` inserts immediately after `parent`.
            order.insert(parent_pos + 1, (id, sr.start, sr.end));
        }
        // Final linked order must be strictly ascending: [a,d), [d,h), [h,m), [m,z).
        let starts: Vec<&str> = order.iter().map(|(_, s, _)| s.as_str()).collect();
        assert_eq!(starts, vec!["a", "d", "h", "m"]);
    }

    #[test]
    fn test_split_children_are_candidates_after_one_page() {
        let child = SegmentControl::new_child(None);
        assert!(!child.is_split_candidate());
        child.record_page("k");
        assert!(child.is_split_candidate());
        let original = SegmentControl::new(None);
        original.record_page("k");
        assert!(!original.is_split_candidate());
    }

    #[test]
    fn test_versions_pages_are_sized_in_keys() {
        // `--versions --max-keys 100` over keys of 10 versions each: a page
        // holds 10 keys, so 90 keys left are 9 pages (worth cutting), not
        // "one page".
        assert_eq!(keys_per_page(100, 10.0), 10);
        assert_eq!(keys_per_page(1000, 1.0), 1000);
        assert_eq!(keys_per_page(5, 50.0), 1, "at least one key a page");
        assert_eq!(keys_per_page(1000, 0.0), 1000, "no rows is no scaling");
    }

    #[test]
    fn test_quantile_cuts_and_spread_picks() {
        let keys = |n: usize| (0..n).map(|i| format!("k{i:02}")).collect::<Vec<_>>();
        // Every piece keeps a key: no cut is the last key.
        assert_eq!(quantile_cuts(keys(10), 3), vec!["k02", "k04", "k06"]);
        assert_eq!(quantile_cuts(keys(3), 5), vec!["k00", "k01"]);
        assert!(quantile_cuts(keys(1), 4).is_empty());
        assert_eq!(spread_picks(keys(9), 1), vec!["k04"]);
        assert_eq!(spread_picks(keys(9), 2), vec!["k03", "k06"]);
        assert_eq!(spread_picks(keys(2), 5), keys(2));
    }

    #[test]
    fn test_median_cut_splits_known_keys_in_half() {
        let keys = |v: &[&str]| v.iter().map(|k| k.to_string()).collect::<Vec<_>>();
        let cut = |v: &[&str]| median_cut(keys(v));
        assert_eq!(cut(&[]), None);
        assert_eq!(cut(&["a/1"]), None);
        assert_eq!(cut(&["a/1", "a/1"]), None);
        // The lower median: the parent keeps "a/1", the child gets "a/2".
        assert_eq!(cut(&["a/2", "a/1"]), Some("a/1".into()));
        assert_eq!(cut(&["a/3", "a/1", "b", "a/2"]), Some("a/2".into()));
        assert_eq!(
            cut(&["a/5", "a/1", "a/4", "a/2", "a/3"]),
            Some("a/3".into())
        );
    }

    #[test]
    fn test_ancestor_dirs_ladder() {
        assert_eq!(ancestor_dirs("big/a/0005", ""), vec!["big/a/", "big/", ""]);
        assert_eq!(ancestor_dirs("logs/a/b", "logs/"), vec!["logs/a/", "logs/"]);
        assert_eq!(ancestor_dirs("toplevel", ""), vec![""]);
        assert_eq!(ancestor_dirs("a/b", "a/"), vec!["a/"]);
    }

    #[test]
    fn test_failed_split_probe_backs_off_instead_of_retiring() {
        let control = SegmentControl::new(None);
        for _ in 0..SPLIT_MIN_PAGES {
            control.record_page("k");
        }
        assert!(control.is_split_candidate());

        // A transient probe failure defers the next probe; it does not mark
        // the segment unsplittable.
        control.splitting.store(true, Ordering::Relaxed);
        control.record_probe_failure();
        assert!(!control.unsplittable.load(Ordering::Relaxed));
        assert!(!control.splitting.load(Ordering::Relaxed));
        assert!(!control.is_split_candidate(), "must wait for more pages");
        for _ in 0..SPLIT_MIN_PAGES {
            control.record_page("k");
        }
        assert!(control.is_split_candidate());

        // Repeated failures do retire it.
        for _ in 1..SPLIT_PROBE_MAX_FAILURES {
            control.record_probe_failure();
        }
        assert!(control.unsplittable.load(Ordering::Relaxed));
        assert!(!control.is_split_candidate());
    }

    #[test]
    fn test_segment_control_accepts_valid_split() {
        let control = SegmentControl::new(Some("small/".to_string()));
        control.record_page("big/a/05");
        control.splitting.store(true, Ordering::Relaxed);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

        assert_eq!(
            control.accept_split_now_into(0, vec!["big/b/".to_string()], &tx),
            1
        );
        let child = rx.try_recv().expect("split accepted");
        assert_eq!(child.start, "big/b/");
        assert_eq!(child.end.as_deref(), Some("small/"));
        assert_eq!(control.current_end().as_deref(), Some("big/b/"));
        assert!(!control.splitting.load(Ordering::Relaxed));
    }

    #[test]
    fn test_segment_control_rejects_stale_split() {
        // The cursor has already passed the proposed cut.
        let control = SegmentControl::new(None);
        control.record_page("big/c/99");
        control.splitting.store(true, Ordering::Relaxed);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

        assert_eq!(
            control.accept_split_now_into(0, vec!["big/b/".to_string()], &tx),
            0
        );
        assert!(rx.try_recv().is_err());
        assert_eq!(control.current_end(), None);
        assert!(!control.splitting.load(Ordering::Relaxed));
    }

    #[test]
    fn test_segment_control_rejects_out_of_range_split() {
        // The proposed cut is at or beyond the current end boundary.
        let control = SegmentControl::new(Some("d/".to_string()));
        control.record_page("a/1");
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        assert_eq!(
            control.accept_split_now_into(0, vec!["d/".to_string()], &tx),
            0
        );
        assert!(rx.try_recv().is_err());

        // Unbounded segment accepts any cut ahead of the cursor.
        let control = SegmentControl::new(None);
        control.record_page("a/1");
        assert_eq!(
            control.accept_split_now_into(0, vec!["z/".to_string()], &tx),
            1
        );
        assert!(rx.try_recv().is_ok());
    }

    #[test]
    fn test_segment_control_split_candidate_gating() {
        let control = SegmentControl::new(None);
        assert!(!control.is_split_candidate(), "needs pages");
        for i in 0..SPLIT_MIN_PAGES {
            control.record_page(&format!("k/{}", i));
        }
        assert!(control.is_split_candidate());
        control.unsplittable.store(true, Ordering::Relaxed);
        assert!(!control.is_split_candidate(), "unsplittable is sticky");
    }

    fn control_with_pages(pages: u32) -> Arc<SegmentControl> {
        let control = SegmentControl::new(None);
        for i in 0..pages {
            control.record_page(&format!("k{}", i));
        }
        Arc::new(control)
    }

    #[test]
    fn test_select_split_targets_busiest_first_and_budget_bounded() {
        let mut controls: HashMap<usize, Arc<SegmentControl>> = HashMap::new();
        controls.insert(0, control_with_pages(10)); // busiest
        controls.insert(1, control_with_pages(6));
        controls.insert(2, control_with_pages(SPLIT_MIN_PAGES));
        controls.insert(3, control_with_pages(SPLIT_MIN_PAGES - 1)); // below threshold

        // Two idle slots, nothing in flight: the two busiest candidates,
        // busiest first. The sub-threshold segment is never selected.
        assert_eq!(select_split_targets(&controls, 2, false), vec![0, 1]);
        // Ample idle capacity: every eligible candidate, still ordered.
        assert_eq!(select_split_targets(&controls, 10, false), vec![0, 1, 2]);
        // No idle capacity: no probes.
        assert!(select_split_targets(&controls, 0, false).is_empty());
    }

    #[test]
    fn test_select_split_targets_counts_in_flight_against_budget() {
        let mut controls: HashMap<usize, Arc<SegmentControl>> = HashMap::new();
        controls.insert(0, control_with_pages(10));
        controls.insert(1, control_with_pages(8));
        // Segment 0 is already probing: excluded as a candidate and it spends
        // one unit of the idle budget so total outstanding probes stay bounded.
        controls[&0].splitting.store(true, Ordering::Relaxed);

        assert_eq!(select_split_targets(&controls, 2, false), vec![1]);
        assert!(select_split_targets(&controls, 1, false).is_empty());
    }

    #[test]
    fn test_right_side_diff_split_respects_left_final_cursor() {
        let keys = KeyMap::new("left/", "right/");
        let right =
            Arc::new(SegmentControl::new(Some("right/z".to_string())).starting_at("right/"));
        for i in 0..SPLIT_MIN_PAGES {
            right.record_page(&format!("right/a{:04}", i));
        }
        let left = Arc::new(
            SegmentControl::new(Some("left/z".to_string()))
                .starting_at("left/")
                .with_twin(Arc::clone(&right), keys),
        );
        left.record_page("left/m0000");
        // While left is still running, right-side splitting is not eligible.
        assert!(!left.is_right_split_candidate());

        left.mark_finished();
        assert!(left.is_right_split_candidate());
        // Snapshot floor clamps past left's final cursor (`right/m0000`).
        assert_eq!(
            left.right_snapshot(),
            Some(("right/m0000".to_string(), Some("right/z".to_string())))
        );

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        // Cuts at or below left's final cursor (`right/c0000`, `right/m0000`)
        // must be rejected so left keys stay matched in the parent range.
        let accepted = left.accept_right_split_now_into(
            7,
            vec![
                "right/c0000".to_string(),
                "right/m0000".to_string(),
                "right/p0000".to_string(),
                "right/t0000".to_string(),
            ],
            false,
            &tx,
        );
        assert_eq!(accepted, 2);
        assert_eq!(right.current_end().as_deref(), Some("right/p0000"));
        assert_eq!(left.current_end().as_deref(), Some("left/p0000"));
        // Children arrive last-first, mapped into left key space.
        let c1 = rx.try_recv().unwrap();
        let c2 = rx.try_recv().unwrap();
        assert!(rx.try_recv().is_err());
        assert_eq!(
            (c1.parent, c1.start.as_str(), c1.end.as_deref()),
            (7, "left/t0000", Some("left/z"))
        );
        assert_eq!(
            (c2.parent, c2.start.as_str(), c2.end.as_deref()),
            (7, "left/p0000", Some("left/t0000"))
        );
    }

    #[test]
    fn test_right_heavy_discovery_cuts_delegate_after_left_finishes() {
        let keys = KeyMap::new("left/", "right/");
        let right =
            Arc::new(SegmentControl::new(Some("right/z".to_string())).starting_at("right/"));
        right.record_page("right/a0001");
        let left = Arc::new(
            SegmentControl::new(Some("left/z".to_string()))
                .starting_at("left/")
                .with_twin(Arc::clone(&right), keys),
        );
        left.record_page("left/c0000");
        left.mark_finished();

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        // Discovery hands over cuts in left key space after left already finished:
        // must delegate to right twin instead of dropping the cuts.
        let accepted = left.apply_cuts_now_into(
            3,
            &[
                "left/b0000".to_string(),
                "left/m0000".to_string(),
                "left/t0000".to_string(),
            ],
            false,
            &tx,
        );
        assert_eq!(accepted, 2);
        assert_eq!(right.current_end().as_deref(), Some("right/m0000"));
        assert_eq!(left.current_end().as_deref(), Some("left/m0000"));
        let c1 = rx.try_recv().unwrap();
        let c2 = rx.try_recv().unwrap();
        assert!(rx.try_recv().is_err());
        assert!(c1.from_discovery && c2.from_discovery);
        assert_eq!(
            (c1.parent, c1.start.as_str(), c1.end.as_deref()),
            (3, "left/t0000", Some("left/z"))
        );
        assert_eq!(
            (c2.parent, c2.start.as_str(), c2.end.as_deref()),
            (3, "left/m0000", Some("left/t0000"))
        );
    }

    #[test]
    fn test_exact_leaf_prefix_scoping_sets_exclusive_end_and_scoped_children() {
        let parent = SegmentControl::new(None).starting_at("");
        parent.record_page("p000/obj-001");
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let accepted = parent.apply_cuts_now_into(
            0,
            &[
                "p000/".to_string(),
                "p001/".to_string(),
                "p002/".to_string(),
            ],
            true,
            &tx,
        );
        assert_eq!(accepted, 2);
        assert_eq!(parent.current_end_spec(), (Some("p001/".to_string()), true));
        let c1 = rx.try_recv().unwrap();
        let c2 = rx.try_recv().unwrap();
        assert!(rx.try_recv().is_err());
        assert_eq!(
            (
                c1.start.as_str(),
                c1.end.as_deref(),
                c1.scoped_prefix.as_deref()
            ),
            ("", None, Some("p002/"))
        );
        assert_eq!(
            (
                c2.start.as_str(),
                c2.end.as_deref(),
                c2.scoped_prefix.as_deref()
            ),
            ("", None, Some("p001/"))
        );
    }

    #[test]
    fn test_left_side_diff_split_succeeds_after_right_side_finishes() {
        let keys = KeyMap::new("left/", "right/");
        let right =
            Arc::new(SegmentControl::new(Some("right/z".to_string())).starting_at("right/"));
        right.record_page("right/c0000");
        right.mark_finished();

        let left = Arc::new(
            SegmentControl::new(Some("left/z".to_string()))
                .starting_at("left/")
                .with_twin(Arc::clone(&right), keys),
        );
        for i in 0..SPLIT_MIN_PAGES {
            left.record_page(&format!("left/a{:04}", i));
        }
        assert!(left.is_split_candidate());

        // Cuts at or below right's final cursor (`left/b0000`, `left/c0000`)
        // are rejected; cuts strictly past it (`left/m0000`, `left/t0000`) are
        // accepted even though `right` already finished.
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let accepted = left.accept_split_now_into(
            0,
            vec![
                "left/b0000".to_string(),
                "left/c0000".to_string(),
                "left/m0000".to_string(),
                "left/t0000".to_string(),
            ],
            &tx,
        );
        assert_eq!(accepted, 2);
        let children: Vec<SplitRange> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        assert_eq!(left.current_end().as_deref(), Some("left/m0000"));
        assert_eq!(children[0].start, "left/t0000");
        assert_eq!(children[0].end.as_deref(), Some("left/z"));
        assert_eq!(children[1].start, "left/m0000");
        assert_eq!(children[1].end.as_deref(), Some("left/t0000"));

        // `apply_cuts_now` also works on a left-heavy range after right finishes.
        let startup_children = left.apply_cuts_now(&["left/g0000".to_string()]);
        assert_eq!(startup_children.len(), 1);
        assert_eq!(left.current_end().as_deref(), Some("left/g0000"));
        assert_eq!(startup_children[0].start, "left/g0000");
        assert_eq!(startup_children[0].end.as_deref(), Some("left/m0000"));
    }

    #[test]
    fn test_local_short_normal_unlocks_immediately_in_deep_tail_without_spinning() {
        let control = SegmentControl::new(Some("obj-000004500".to_string())).starting_at("obj-0");
        for i in 0..SPLIT_MIN_PAGES {
            control.record_page(&format!("obj-000001{:03}", i));
        }
        assert!(control.is_split_candidate_for(false, false));

        // At normal min_span = 2.0, empty local_cuts defers normal ticks by 1
        // page while keeping deep_tail (min_span = 1.0) immediately eligible.
        control.record_local_too_short(false);
        assert!(!control.is_split_candidate_for(false, false));
        assert!(control.is_split_candidate_for(true, false));

        // Once deep_tail itself finds the tail too short (< 2 pages), it backs
        // off normally so deep_tail never spins on the same page.
        control.record_local_too_short(true);
        assert!(!control.is_split_candidate_for(true, false));
        assert!(!control.is_split_candidate_for(false, false));
    }

    #[test]
    fn test_diff_head_blocking_concentrates_split_budget_on_merge_head_at_page_one() {
        let mut controls: HashMap<usize, Arc<SegmentControl>> = HashMap::new();
        // Segment 0 is merge_head with only 1 page so far (< SPLIT_MIN_PAGES = 4).
        let head = Arc::new(SegmentControl::new(Some("k5000".to_string())).starting_at("k0000"));
        head.record_page("k0100");
        controls.insert(0, head);

        // Segments 1 and 2 are ahead and already eligible on normal page counts.
        let seg1 = Arc::new(SegmentControl::new(Some("k8000".to_string())).starting_at("k5000"));
        for i in 0..SPLIT_MIN_PAGES {
            seg1.record_page(&format!("k510{i}"));
        }
        controls.insert(1, seg1);

        let seg2 = Arc::new(SegmentControl::new(Some("k9999".to_string())).starting_at("k8000"));
        for i in 0..SPLIT_MIN_PAGES {
            seg2.record_page(&format!("k810{i}"));
        }
        controls.insert(2, seg2);

        // Without head_blocking, seg 0 is below SPLIT_MIN_PAGES so segs 1 & 2 are picked.
        let normal = select_split_targets_with_budget(
            &controls,
            16,
            SplitProbePolicy {
                in_key_order: true,
                deep_tail: false,
                allow_network_probes: true,
                priority_head: Some(0),
                head_blocking: false,
            },
            |_| true,
        );
        assert_eq!(normal, vec![1, 2]);

        // With head_blocking (ahead ranges parked on DIFF_OUTPUT_BUDGET), budget
        // concentrates exclusively on merge_head (0) even at pages == 1.
        let concentrated = select_split_targets_with_budget(
            &controls,
            16,
            SplitProbePolicy {
                in_key_order: true,
                deep_tail: false,
                allow_network_probes: true,
                priority_head: Some(0),
                head_blocking: true,
            },
            |_| true,
        );
        assert_eq!(concentrated, vec![0]);

        // After TooShort backoff on head (next_probe_page > SPLIT_MIN_PAGES),
        // head_blocking must respect backoff instead of spinning on head.
        controls[&0].record_too_short();
        let backed_off = select_split_targets_with_budget(
            &controls,
            16,
            SplitProbePolicy {
                in_key_order: true,
                deep_tail: false,
                allow_network_probes: true,
                priority_head: Some(0),
                head_blocking: true,
            },
            |_| true,
        );
        assert_eq!(backed_off, vec![1, 2]);

        // Under `hol_only` reachability filter (e.g. only seg 0 and seg 1 are
        // `within_reach`), unreachable far seg 2 MUST NOT be selected.
        let reachable_only = select_split_targets_with_budget(
            &controls,
            16,
            SplitProbePolicy {
                in_key_order: true,
                deep_tail: false,
                allow_network_probes: true,
                priority_head: Some(0),
                head_blocking: true,
            },
            |idx| idx <= 1,
        );
        assert_eq!(reachable_only, vec![1]);
    }

    #[test]
    fn test_asymmetric_right_split_without_left_finished() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let right = Arc::new(SegmentControl::new(Some("r/z".to_string())).starting_at("r/a000"));
        for i in 0..SPLIT_MIN_PAGES {
            right.record_page(&format!("r/a{i:03}"));
        }
        let left = SegmentControl::new(Some("l/z".to_string()))
            .with_twin(Arc::clone(&right), KeyMap::new("l/", "r/"))
            .starting_at("l/a000");
        // Left has only 1 page (not finished, not left-split eligible), while
        // right has accumulated SPLIT_MIN_PAGES pages: under head_blocking,
        // right is immediately eligible; without head_blocking, right waits
        // until true asymmetry (`2 * SPLIT_MIN_PAGES`) so symmetric diffs don't
        // prematurely right-split.
        left.record_page("l/a001");
        assert!(!left.is_split_candidate_for(false, false));
        assert!(left.is_right_split_candidate_for(false, true));
        assert!(!left.is_right_split_candidate_for(false, false));
        for i in SPLIT_MIN_PAGES..(SPLIT_MIN_PAGES * 2) {
            right.record_page(&format!("r/a{i:03}"));
        }
        assert!(left.is_right_split_candidate_for(false, false));

        // Accepting a right-side split succeeds while `!left.finished` and
        // shrinks BOTH sides' `end_before` atomically.
        let accepted = left.accept_right_split_now_into(0, vec!["r/m000".to_string()], false, &tx);
        assert_eq!(accepted, 1);
        assert_eq!(left.current_end().as_deref(), Some("l/m000"));
        assert_eq!(right.current_end().as_deref(), Some("r/m000"));
        let child = rx.try_recv().expect("expected split child");
        assert_eq!(child.start, "l/m000");
        assert_eq!(child.end.as_deref(), Some("l/z"));
    }

    #[test]
    fn test_runtime_split_blocks_repeat_halving_until_page_progress() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        // Segment has completed SPLIT_MIN_PAGES pages and is now stalled waiting
        // on a slow in-flight page response (cursor & pages stay frozen).
        let control =
            Arc::new(SegmentControl::new(Some("dir/zzzz".to_string())).starting_at("dir/aaaa"));
        for i in 0..SPLIT_MIN_PAGES {
            control.record_page(&format!("dir/b00{i}"));
        }
        assert!(control.is_split_candidate_for(true, false));
        assert!(control.is_split_candidate_for(true, true));

        // First 0-RTT synthetic halving succeeds and shrinks end_before.
        let mid = crate::flat_cut::flat_cut_candidate("dir/b003", "", "dir/zzzz").unwrap();
        assert_eq!(control.accept_split_now_into(0, vec![mid.clone()], &tx), 1);
        let child = rx.try_recv().unwrap();
        assert_eq!(child.start, mid);
        assert_eq!(control.current_end().as_deref(), Some(mid.as_str()));

        // While the slow page is still in flight (pages unchanged), neither
        // deep_tail ticks nor head_blocking priority may select this segment again.
        assert!(!control.is_split_candidate_for(true, false));
        assert!(!control.is_split_candidate_for(true, true));
        assert!(!control.is_split_candidate_for(false, true));

        // Same invariant holds for a right-heavy diff tail whose left side finished.
        let right =
            Arc::new(SegmentControl::new(Some("r/dir/zzzz".to_string())).starting_at("r/dir/aaaa"));
        for i in 0..SPLIT_MIN_PAGES {
            right.record_page(&format!("r/dir/b00{i}"));
        }
        let left = Arc::new(
            SegmentControl::new(Some("l/dir/zzzz".to_string()))
                .starting_at("l/dir/aaaa")
                .with_twin(Arc::clone(&right), KeyMap::new("l/", "r/")),
        );
        left.record_page("l/dir/b001");
        left.mark_finished();
        assert!(left.is_right_split_candidate_for(true, true));
        let r_mid = crate::flat_cut::flat_cut_candidate("r/dir/b003", "r/", "r/dir/zzzz").unwrap();
        assert_eq!(
            left.accept_right_split_now_into(1, vec![r_mid], false, &tx),
            1
        );
        assert!(!left.is_right_split_candidate_for(true, false));
        assert!(!left.is_right_split_candidate_for(true, true));

        // Once real page progress arrives, both segments unlock immediately.
        control.record_page("dir/c000");
        assert!(control.is_split_candidate_for(true, false));
        right.record_page("r/dir/c000");
        assert!(left.is_right_split_candidate_for(true, false));
    }
}
