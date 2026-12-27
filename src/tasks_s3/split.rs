//! Adaptive long-tail splitting of list-mode segments.

use super::S3TaskContext;
use crate::auto_hints::FlatRun;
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
    pub(super) range: crate::core::KeyInterval,
    /// Exclusive start-after cursor recorded in `DiffProgress` when `start_after`
    /// is empty for an exact-leaf diff child (`prev_dir_resume_cursor(prev_dir)`),
    /// ensuring `--resume` never skips a 0-byte directory marker `key == P_i`.
    pub(super) resume_start: Option<String>,
    /// The segment this range was split off (its keys follow the parent's).
    pub(super) parent: usize,
    /// `true` when emitted from startup discovery (`hand_over`) rather than a
    /// runtime split of a proven long-tail segment.
    pub(super) from_discovery: bool,
    /// Optional Gear-1 `max-keys` cap for Page 1 of bounded open-interval
    /// discovery segments on sparse wide-directory roots (Page 2+ reverts to 1000).
    pub(super) first_page_max_keys: Option<i32>,
}

impl SplitRange {
    /// Key used to keep diff `pending_children` ordered in key order.
    pub(super) fn order_key(&self) -> &str {
        self.range.order_key()
    }

    /// Exclusive start-after cursor recorded in `DiffProgress` for this range.
    pub(super) fn progress_start(&self) -> &str {
        self.resume_start
            .as_deref()
            .unwrap_or(&self.range.start_after)
    }

    pub(super) fn express_dir(parent: usize, prefix: String) -> Self {
        Self {
            range: crate::core::KeyInterval::scoped_prefix(prefix),
            resume_start: None,
            parent,
            from_discovery: false,
            first_page_max_keys: None,
        }
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct CutHandover {
    pub(super) exact_leaf_prefixes: bool,
    pub(super) first_page_max_keys: Option<i32>,
}

struct SplitChildrenSpec<'a> {
    first_pred: Option<&'a str>,
    old_end: Option<String>,
    old_end_exclusive: bool,
    scoped_prefix: Option<&'a str>,
    use_leaf_scope: bool,
    parent: usize,
    from_discovery: bool,
    first_page_max_keys: Option<i32>,
}

/// Build child `SplitRange`s in descending start order so each LIFO
/// `SegmentOrder::insert_after(parent, child)` leaves the chain in exact key order.
fn build_split_children(cuts: &[String], spec: SplitChildrenSpec<'_>) -> Vec<SplitRange> {
    let mut children = Vec::with_capacity(cuts.len());
    if spec.use_leaf_scope {
        for (i, prefix) in cuts.iter().enumerate() {
            let pred = if i == 0 {
                spec.first_pred
            } else {
                Some(cuts[i - 1].as_str())
            };
            children.push(SplitRange {
                range: crate::core::KeyInterval::exact_leaf(prefix.clone()),
                resume_start: pred.and_then(exact_pred_resume_cursor),
                parent: spec.parent,
                from_discovery: true,
                first_page_max_keys: None,
            });
        }
    } else {
        let last_idx = cuts.len() - 1;
        for (i, start) in cuts.iter().enumerate() {
            let end = cuts.get(i + 1).cloned().or_else(|| spec.old_end.clone());
            let gear1 = (spec.from_discovery && end.is_some() && spec.scoped_prefix.is_none())
                .then_some(spec.first_page_max_keys)
                .flatten();
            children.push(SplitRange {
                range: crate::core::KeyInterval::new(
                    start.clone(),
                    end,
                    spec.scoped_prefix.map(str::to_string),
                    i == last_idx && spec.old_end_exclusive,
                ),
                resume_start: None,
                parent: spec.parent,
                from_discovery: spec.from_discovery,
                first_page_max_keys: gear1,
            });
        }
    }
    children.reverse();
    children
}

/// Strict upper bound for all keys under a `/`-terminated directory prefix `dir`
/// that lies strictly before any lexicographically greater non-nested sibling
/// directory prefix: replaces trailing `'/'` (`0x2F`) with `'0'` (`0x30`).
pub(crate) fn prev_dir_resume_cursor(dir: &str) -> Option<String> {
    let stem = dir.strip_suffix('/')?;
    let mut out = String::with_capacity(dir.len());
    out.push_str(stem);
    out.push('0');
    Some(out)
}

/// Exclusive `DiffProgress` resume cursor immediately following an exact-leaf
/// predecessor `pred` (either a `/`-terminated directory prefix or an exact
/// direct-file key).
fn exact_pred_resume_cursor(pred: &str) -> Option<String> {
    if pred.ends_with('/') {
        prev_dir_resume_cursor(pred)
    } else if !pred.is_empty() {
        Some(pred.to_string())
    } else {
        None
    }
}

/// Soft queue watermark above which new speculative runtime split probes pause
/// until the reactor drains pending split children. Actual `send` stays
/// synchronous and lossless so cuts accepted under `SegmentControl::shaping`
/// can never deadlock or drop keys.
pub(super) const SPLIT_QUEUE_SOFT_CAP: usize = 1024;

struct SplitQueueInner {
    queue: std::sync::Mutex<std::collections::VecDeque<SplitRange>>,
    notify: tokio::sync::Notify,
    senders: std::sync::atomic::AtomicUsize,
    soft_cap: usize,
}

pub(super) struct SplitSender {
    shared: Arc<SplitQueueInner>,
}

impl Clone for SplitSender {
    fn clone(&self) -> Self {
        self.shared.senders.fetch_add(1, Ordering::Relaxed);
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl Drop for SplitSender {
    fn drop(&mut self) {
        if self.shared.senders.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.shared.notify.notify_waiters();
        }
    }
}

impl SplitSender {
    pub(super) fn send(&self, range: SplitRange) -> Result<(), SplitRange> {
        self.shared.queue.lock().unwrap().push_back(range);
        self.shared.notify.notify_one();
        Ok(())
    }

    pub(super) fn is_congested(&self) -> bool {
        self.shared.queue.lock().unwrap().len() >= self.shared.soft_cap
    }
}

pub(super) struct SplitReceiver {
    shared: Arc<SplitQueueInner>,
}

impl SplitReceiver {
    pub(super) fn try_recv(&mut self) -> Result<SplitRange, ()> {
        self.shared.queue.lock().unwrap().pop_front().ok_or(())
    }

    pub(super) async fn recv(&mut self) -> Option<SplitRange> {
        loop {
            let notified = self.shared.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut q = self.shared.queue.lock().unwrap();
                if let Some(item) = q.pop_front() {
                    return Some(item);
                }
                if self.shared.senders.load(Ordering::Acquire) == 0 {
                    return None;
                }
            }
            notified.await;
        }
    }
}

pub(super) fn split_channel(soft_cap: usize) -> (SplitSender, SplitReceiver) {
    let shared = Arc::new(SplitQueueInner {
        queue: std::sync::Mutex::new(std::collections::VecDeque::new()),
        notify: tokio::sync::Notify::new(),
        senders: std::sync::atomic::AtomicUsize::new(1),
        soft_cap: soft_cap.max(1),
    });
    (
        SplitSender {
            shared: Arc::clone(&shared),
        },
        SplitReceiver { shared },
    )
}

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
    /// Page count at which a zero-RTT `local_cuts` check returned empty at the
    /// normal `SPLIT_CHILD_MIN_SPAN_PAGES` threshold (2 pages/child), allowing
    /// `deep_tail` (1 page/child) to re-evaluate on that exact page while
    /// expiring automatically as soon as `pages` advances (`0` = inactive).
    defer_normal_at_page: AtomicU32,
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
    /// Range index assigned by the reactor (`NO_BLOCKING_HEAD` if detached),
    /// used by `SplitWake` to allow page-1 waking exclusively for the blocking
    /// `merge_head` without triggering wakeup storms on non-head segments.
    segment_index: usize,
    /// Optional live upper bound shared with this side's `DiffSideStream`,
    /// enabling safe range cuts below an ahead side's cursor without duplicate
    /// emissions (fixes `[P2-DISJOINT-SEG0-UNBOUNDED]`).
    live_bound: Option<Arc<crate::core::LiveUpperBound>>,
    /// Optional Gear-1 `max-keys` cap for Page 1 of bounded open-interval segments.
    first_page_max_keys: Option<i32>,
}

const NO_BLOCKING_HEAD: usize = usize::MAX;

/// Event-driven wake handle shared between the reactor and in-flight segments.
#[derive(Clone)]
pub(super) struct SplitWake {
    has_idle: Arc<AtomicBool>,
    blocking_head: Arc<std::sync::atomic::AtomicUsize>,
    notify: Arc<tokio::sync::Notify>,
}

impl Default for SplitWake {
    fn default() -> Self {
        Self {
            has_idle: Arc::new(AtomicBool::new(false)),
            blocking_head: Arc::new(std::sync::atomic::AtomicUsize::new(NO_BLOCKING_HEAD)),
            notify: Arc::new(tokio::sync::Notify::new()),
        }
    }
}

impl SplitWake {
    #[inline]
    pub(super) fn set_state(&self, idle: bool, blocking_head: Option<usize>) {
        self.blocking_head
            .store(blocking_head.unwrap_or(NO_BLOCKING_HEAD), Ordering::Relaxed);
        self.has_idle.store(idle, Ordering::Relaxed);
    }

    pub(super) fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }

    #[inline]
    fn maybe_notify_on_page(&self, control: &SegmentControl, new_pages: u32) {
        if !self.has_idle.load(Ordering::Relaxed)
            || control.finished.load(Ordering::Relaxed)
            || control.splitting.load(Ordering::Relaxed)
            || control.unsplittable.load(Ordering::Relaxed)
            || control.is_waiting()
            || new_pages <= control.last_runtime_split_page.load(Ordering::Relaxed)
        {
            return;
        }
        let next = control.next_probe_page.load(Ordering::Relaxed);
        let normal_ready = new_pages >= next;
        let head_blocking_ready = new_pages >= 1
            && next <= SPLIT_MIN_PAGES
            && control.probe_failures.load(Ordering::Relaxed) == 0
            && self.blocking_head.load(Ordering::Relaxed) == control.segment_index;
        if normal_ready || head_blocking_ready {
            self.notify.notify_one();
        }
    }

    #[inline]
    fn notify_waiting(&self) {
        self.notify.notify_one();
    }
}

impl SegmentControl {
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

    /// Lower the initial LAN watermark (`SPLIT_MIN_PAGES = 4`) to the WAN
    /// watermark (`2`) once the first page measures `>= 50 ms` RTT (segments
    /// spawned at `t = 0` start before any latency sample exists).
    pub(super) fn adapt_wan_min_pages(&self, latency_ms: Option<f64>) {
        if latency_ms.is_some_and(|ms| ms >= 50.0) {
            let _ = self.next_probe_page.compare_exchange(
                SPLIT_MIN_PAGES,
                2,
                Ordering::AcqRel,
                Ordering::Relaxed,
            );
        }
    }

    /// Attach an exact leaf prefix scope (inherited by runtime-split children).
    pub(super) fn with_scoped_prefix(mut self, prefix: Option<String>) -> Self {
        self.scoped_prefix = prefix;
        self
    }

    /// Attach the reactor's event-driven split wake signal and range index.
    pub(super) fn with_split_wake(mut self, wake: SplitWake, segment_index: usize) -> Self {
        self.split_wake = Some(wake);
        self.segment_index = segment_index;
        self
    }

    /// Attach a shared live upper bound for safe below-cursor diff trimming.
    pub(super) fn with_live_bound(mut self, bound: Arc<crate::core::LiveUpperBound>) -> Self {
        self.live_bound = Some(bound);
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

    pub(super) fn with_first_page_max_keys(mut self, max_keys: Option<i32>) -> Self {
        self.first_page_max_keys = max_keys;
        self
    }

    pub(super) fn first_page_max_keys(&self) -> Option<i32> {
        self.first_page_max_keys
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
        let children = self.apply_cuts_locked(proposed, CutHandover::default(), index, false);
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
        self.splitting.store(false, Ordering::Release);
        for child in children {
            info!(
                "Segment {} accepted runtime split at '{}'",
                index, child.range.start_after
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
            defer_normal_at_page: AtomicU32::new(0),
            probe_failures: AtomicU32::new(0),
            waiting: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            twin: None,
            waits_on_channel: true,
            split_wake: None,
            segment_index: NO_BLOCKING_HEAD,
            live_bound: None,
            first_page_max_keys: None,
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

    pub(super) fn is_splitting(&self) -> bool {
        self.splitting.load(Ordering::Acquire)
    }

    pub(super) fn is_right_splitting(&self) -> bool {
        self.twin
            .as_ref()
            .is_some_and(|t| t.control.splitting.load(Ordering::Acquire))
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
        self.defer_normal_at_page.store(0, Ordering::Relaxed);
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
        self.defer_normal_at_page.store(0, Ordering::Relaxed);
        let pages = self.pages.load(Ordering::Relaxed);
        self.next_probe_page
            .store(pages.saturating_add(SPLIT_MIN_PAGES), Ordering::Release);
        self.splitting.store(false, Ordering::Release);
    }

    /// Zero-RTT `local_cuts` returned empty: at normal `min_span = 2.0`, only
    /// defer by 1 page and record `defer_normal_at_page = pages` so `deep_tail`
    /// (`1.0`) can split immediately on that same page; in `deep_tail`, defer
    /// normally so we never spin on a <2-page tail.
    fn record_local_too_short(&self, deep_tail: bool) {
        if deep_tail {
            self.record_too_short();
        } else {
            let pages = self.pages.load(Ordering::Relaxed);
            self.defer_normal_at_page.store(pages, Ordering::Release);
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
        let new_pages = self.pages.fetch_add(1, Ordering::Release) + 1;
        if advanced && let Some(wake) = &self.split_wake {
            wake.maybe_notify_on_page(self, new_pages);
        }
    }

    /// Update the seen-key cursor without counting the page toward runtime
    /// splitting or waking the split scheduler (used on final pages and
    /// broken-pagination recovery so neither triggers spurious split probes).
    pub(super) fn advance_cursor_only(&self, cursor: &str) {
        let mut inner = self.inner.lock().unwrap();
        inner.cursor.clear();
        inner.cursor.push_str(cursor);
    }

    fn clamp_cursor_with_twin(&self, cursor: &mut String) -> bool {
        if let Some(t) = &self.twin
            && t.control.live_bound.is_none()
        {
            let other = t.keys.to_left(&t.control.inner.lock().unwrap().cursor);
            if other > *cursor {
                *cursor = other;
                return true;
            }
        }
        false
    }

    /// Where the remaining range starts, its end, and whether `cursor` was
    /// clamped ahead by the peer side. When the twin holds a `live_bound`, cuts
    /// may safely land below the ahead twin's cursor (which `DiffSideStream`
    /// trims cleanly), so `cursor` stays at `self`'s own cursor.
    fn snapshot(&self) -> (String, Option<String>, bool) {
        let inner = self.inner.lock().unwrap();
        let (mut cursor, end) = (inner.cursor.clone(), inner.end_before.clone());
        drop(inner);
        let clamped = self.clamp_cursor_with_twin(&mut cursor);
        (cursor, end, clamped)
    }

    /// Lightweight cursor-only read for diff target ordering (avoids cloning `end_before`).
    fn cursor_key(&self) -> String {
        let mut cursor = self.inner.lock().unwrap().cursor.clone();
        self.clamp_cursor_with_twin(&mut cursor);
        cursor
    }

    /// Snapshot for right-side splitting of a diff range: returns
    /// `(right_floor, right_end, clamped_by_left)`.
    fn right_snapshot(&self) -> Option<(String, Option<String>, bool)> {
        let twin = self.twin.as_ref()?;
        let left_done = self.inner.lock().unwrap().cursor.clone();
        let right_inner = twin.control.inner.lock().unwrap();
        let mut cursor = right_inner.cursor.clone();
        let right_end = right_inner.end_before.clone();
        drop(right_inner);
        let mut clamped = false;
        if self.live_bound.is_none() && !left_done.is_empty() {
            let left_as_right = twin.keys.to_right(&left_done);
            if left_as_right > cursor {
                cursor = left_as_right;
                clamped = true;
            }
        }
        Some((cursor, right_end, clamped))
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
        if pages >= 1 && deep_tail && self.defer_normal_at_page.load(Ordering::Acquire) == pages {
            return true;
        }
        if pages >= 1
            && (is_head_blocking
                || (deep_tail && self.last_runtime_split_page.load(Ordering::Acquire) == 0))
            && next <= SPLIT_MIN_PAGES
            && self.probe_failures.load(Ordering::Relaxed) == 0
        {
            return true;
        }
        false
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
        let left_pages = self.pages.load(Ordering::Acquire);
        let right_pages = twin.control.pages.load(Ordering::Acquire);
        if self.finished.load(Ordering::Acquire) {
            return is_head_blocking || left_pages == 0 || right_pages > left_pages;
        }
        if self.unsplittable.load(Ordering::Acquire) {
            return is_head_blocking
                || left_pages == 0
                || right_pages >= left_pages.saturating_mul(2).max(SPLIT_MIN_PAGES * 2);
        }
        if self.splitting.load(Ordering::Acquire) || self.is_split_candidate_for(deep_tail, false) {
            return false;
        }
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
    /// mapped cuts to `accept_right_split_with_scope` so right-heavy diffs still
    /// parallelize on discovery cuts.
    pub(super) fn apply_cuts_now_into(
        &self,
        parent: usize,
        cuts: &[String],
        handover: CutHandover,
        split_tx: &SplitSender,
    ) -> usize {
        if cuts.is_empty() {
            return 0;
        }
        let handover = CutHandover {
            exact_leaf_prefixes: handover.exact_leaf_prefixes && self.scoped_prefix.is_none(),
            first_page_max_keys: handover.first_page_max_keys,
        };
        let mut forward_right = self.finished.load(Ordering::Acquire);
        if !forward_right {
            let _shaping = self.shaping();
            let twin = self.twin.as_ref();
            let _twin_shaping = twin.map(|t| t.control.shaping());
            if self.finished.load(Ordering::Acquire) {
                forward_right = true;
            } else {
                let children = self.apply_cuts_locked(cuts.iter().cloned(), handover, parent, true);
                let count = children.len();
                for child in children {
                    let _ = split_tx.send(child);
                }
                return count;
            }
        }
        if forward_right
            && let Some(twin) = self.twin.as_ref()
            && !twin.control.finished.load(Ordering::Acquire)
        {
            let cuts_right: Vec<String> = cuts.iter().map(|c| twin.keys.to_right(c)).collect();
            return self
                .accept_right_split_with_scope(parent, cuts_right, true, handover, split_tx);
        }
        0
    }

    /// Shared core of `accept_split_now_into` and `apply_cuts_now_into`. Caller
    /// must hold `self.shaping` (and `twin.control.shaping` if `self.twin.is_some()`).
    fn apply_cuts_locked(
        &self,
        proposed: impl IntoIterator<Item = String>,
        handover: CutHandover,
        parent: usize,
        from_discovery: bool,
    ) -> Vec<SplitRange> {
        let twin = self.twin.as_ref();
        let mut inner = self.inner.lock().unwrap();
        let mut twin_inner = twin.map(|t| t.control.inner.lock().unwrap());
        let twin_live_trim = twin.is_some_and(|t| t.control.live_bound.is_some());
        let twin_cursor = if twin_live_trim {
            None
        } else {
            twin.zip(twin_inner.as_ref())
                .map(|(t, ti)| t.keys.to_left(&ti.cursor))
        };
        let mut all_proposed: Vec<String> = proposed.into_iter().collect();
        all_proposed.sort();
        all_proposed.dedup();
        let cuts: Vec<String> = all_proposed
            .iter()
            .filter(|c| {
                c.as_str() > inner.cursor.as_str()
                    && twin_cursor.as_deref().is_none_or(|t| c.as_str() > t)
                    && inner.end_before.as_deref().is_none_or(|e| c.as_str() < e)
            })
            .cloned()
            .collect();
        let Some(first) = cuts.first().cloned() else {
            return Vec::new();
        };
        let first_pred = all_proposed
            .iter()
            .rfind(|p| p.as_str() < first.as_str())
            .cloned();
        let old_end = inner.end_before.replace(first.clone());
        let use_leaf_scope = handover.exact_leaf_prefixes && old_end.is_none();
        let old_end_exclusive = std::mem::replace(&mut inner.end_exclusive, use_leaf_scope);
        if let (Some(t), Some(ti)) = (twin, twin_inner.as_mut()) {
            let first_right = t.keys.to_right(&first);
            let upper = crate::core::UpperBound::from_parts(Some(&first_right), use_leaf_scope);
            if !ti.cursor.is_empty()
                && !upper.accepts(&ti.cursor)
                && let Some(bound) = t.control.live_bound.as_ref()
            {
                bound.arm(first_right.clone(), use_leaf_scope);
            }
            ti.end_before = Some(first_right);
            ti.end_exclusive = use_leaf_scope;
        }
        drop(twin_inner);
        drop(inner);
        build_split_children(
            &cuts,
            SplitChildrenSpec {
                first_pred: first_pred.as_deref(),
                old_end,
                old_end_exclusive,
                scoped_prefix: self.scoped_prefix.as_deref(),
                use_leaf_scope,
                parent,
                from_discovery,
                first_page_max_keys: handover.first_page_max_keys,
            },
        )
    }

    /// Accept right-side cuts (`cuts_right`, in right key space) for a diff
    /// range whose right side (`twin`) is still listing. Takes locks in the
    /// same `left -> right` order as `accept_split_now_into`, shrinks both
    /// sides' `end_before`, arms `self.live_bound` if cutting below `left_cursor`,
    /// and queues mapped children on `split_tx` before releasing `shaping`.
    pub(super) fn accept_right_split_now_into(
        &self,
        index: usize,
        proposed_right: Vec<String>,
        from_discovery: bool,
        split_tx: &SplitSender,
    ) -> usize {
        self.accept_right_split_with_scope(
            index,
            proposed_right,
            from_discovery,
            CutHandover::default(),
            split_tx,
        )
    }

    fn accept_right_split_with_scope(
        &self,
        index: usize,
        mut proposed_right: Vec<String>,
        from_discovery: bool,
        handover: CutHandover,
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
        let left_live_trim = self.live_bound.is_some();
        let left_cursor = left_inner.cursor.as_str();
        let left_end = left_inner.end_before.as_deref();
        let right_cursor = right_inner.cursor.as_str();
        let right_end = right_inner.end_before.as_deref();
        proposed_right.sort();
        proposed_right.dedup();
        let cuts_right: Vec<String> = proposed_right
            .iter()
            .filter(|c| {
                let c_left = twin.keys.to_left(c);
                c.as_str() > right_cursor
                    && right_end.is_none_or(|e| c.as_str() < e)
                    && (left_live_trim || c_left.as_str() > left_cursor)
                    && left_end.is_none_or(|e| c_left.as_str() < e)
            })
            .cloned()
            .collect();
        let Some(first_right) = cuts_right.first().cloned() else {
            drop(right_inner);
            drop(left_inner);
            if !from_discovery {
                twin.control.record_too_short();
            }
            return 0;
        };
        let first_pred_left = proposed_right
            .iter()
            .rfind(|p| p.as_str() < first_right.as_str())
            .map(|p| twin.keys.to_left(p));
        if !from_discovery {
            let cur_pages = twin.control.pages.load(Ordering::Acquire);
            twin.control
                .last_runtime_split_page
                .store(cur_pages, Ordering::Release);
            twin.control
                .next_probe_page
                .fetch_max(cur_pages.saturating_add(1), Ordering::Release);
            twin.control.splitting.store(false, Ordering::Release);
        }
        let first_left = twin.keys.to_left(&first_right);
        let old_left_end = left_inner.end_before.replace(first_left.clone());
        let use_leaf_scope = handover.exact_leaf_prefixes
            && from_discovery
            && old_left_end.is_none()
            && self.scoped_prefix.is_none();
        let left_upper = crate::core::UpperBound::from_parts(Some(&first_left), use_leaf_scope);
        if !left_inner.cursor.is_empty()
            && !left_upper.accepts(&left_inner.cursor)
            && let Some(bound) = self.live_bound.as_ref()
        {
            bound.arm(first_left, use_leaf_scope);
        }
        right_inner.end_before = Some(first_right);
        right_inner.end_exclusive = use_leaf_scope;
        let old_left_exclusive = std::mem::replace(&mut left_inner.end_exclusive, use_leaf_scope);
        drop(right_inner);
        drop(left_inner);
        let cuts_left: Vec<String> = cuts_right.iter().map(|c| twin.keys.to_left(c)).collect();
        let children = build_split_children(
            &cuts_left,
            SplitChildrenSpec {
                first_pred: first_pred_left.as_deref(),
                old_end: old_left_end,
                old_end_exclusive: old_left_exclusive,
                scoped_prefix: self.scoped_prefix.as_deref(),
                use_leaf_scope,
                parent: index,
                from_discovery,
                first_page_max_keys: handover.first_page_max_keys,
            },
        );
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
                child.order_key()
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

    let extract_prefix_cuts = |prefixes: &[String]| -> Option<Vec<String>> {
        let mut candidates: Vec<String> = prefixes
            .iter()
            .filter(|c| c.as_str() > cursor && end.is_none_or(|e| c.as_str() < e))
            .cloned()
            .collect();
        if candidates.is_empty() {
            return None;
        }
        candidates.sort();
        candidates.dedup();
        Some(crate::auto_hints::cap_boundaries(
            candidates,
            k.clamp(1, 16),
        ))
    };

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
                && let Some(cuts) = extract_prefix_cuts(&page.prefixes)
            {
                return SplitProbe::Cut(cuts);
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
        if let Some(cuts) = extract_prefix_cuts(&rung_page.prefixes) {
            return SplitProbe::Cut(cuts);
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
            let candidates = scale.even_cuts(0.0, spans, k);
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
            let Some(scale) = scale.as_ref() else {
                return SplitProbe::Failed;
            };
            let bounded_probe = |start_after: String| {
                let fut = probe(run.prefix.clone(), Some(start_after));
                async move {
                    let res = fut.await?;
                    Ok(res.filter(|k| end.is_none_or(|e| k.as_str() < e)))
                }
            };
            let Ok(Some(sizing)) = crate::flat_cut::size_run_pages(
                &run.first_key,
                &run.last_key,
                &run.prefix,
                &bounded_probe,
            )
            .await
            else {
                return SplitProbe::Failed;
            };
            let mut out = Vec::new();
            if sizing.reached >= 2 {
                let max_children = ((sizing.reached as f64) / min_span).floor() as usize;
                let want = k.min(max_children.saturating_sub(1).max(1));
                out.extend(scale.even_cuts(0.0, sizing.reached as f64, want));
            }
            if let Some(post) = sizing.post_scope_key {
                out.push(post);
            }
            if out.is_empty() {
                return SplitProbe::TooShort;
            }
            out
        }
    };
    let mut cuts: Vec<String> = cuts.into_iter().filter(|c| in_range(c)).collect();
    cuts.sort();
    cuts.dedup();
    if cuts.is_empty() {
        SplitProbe::TooShort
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
    let mut cuts: Vec<String> = scale
        .even_cuts(from, to, k)
        .into_iter()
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
    pub(super) network_probe_budget: usize,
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

/// Which side of a segment is being probed for runtime splits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SplitSide {
    Left,
    Right,
}

/// Shared environment passed to [`maybe_start_split_probes_for`].
pub(super) struct SplitProbeEnv<'a> {
    pub(super) ctx: &'a S3TaskContext,
    pub(super) prefix: &'a str,
    pub(super) controls: &'a HashMap<usize, Arc<SegmentControl>>,
    pub(super) idle_capacity: usize,
    pub(super) policy: SplitProbePolicy,
    pub(super) flat_high: &'a FlatHigh,
    pub(super) split_tx: &'a SplitSender,
}

fn flat_leaf_run_from_sample(
    sample: Option<(String, String, usize)>,
    listing_prefix: &str,
) -> Option<FlatRun> {
    let (first, last, keys) = sample?;
    if keys < 2 || !first.starts_with(listing_prefix) || !last.starts_with(listing_prefix) {
        return None;
    }
    let leaf_dir = first.rfind('/').map_or(listing_prefix, |i| &first[..=i]);
    if !leaf_dir.starts_with(listing_prefix)
        || last.rfind('/').map_or("", |i| &last[..=i]) != leaf_dir
    {
        return None;
    }
    crate::flat_cut::RunScale::new(&first, &last, leaf_dir)?;
    Some(FlatRun {
        prefix: leaf_dir.to_string(),
        first_key: first,
        last_key: last,
        keys,
    })
}

fn select_side_split_targets(
    side: SplitSide,
    controls: &HashMap<usize, Arc<SegmentControl>>,
    budget: usize,
    policy: SplitProbePolicy,
    eligible: impl Fn(usize) -> bool,
) -> Vec<usize> {
    if budget == 0 {
        return Vec::new();
    }
    let is_cand = |c: &SegmentControl, head_blocking: bool| match side {
        SplitSide::Left => c.is_split_candidate_for(policy.deep_tail, head_blocking),
        SplitSide::Right => c.is_right_split_candidate_for(policy.deep_tail, head_blocking),
    };
    if (side == SplitSide::Right || policy.in_key_order)
        && policy.head_blocking
        && let Some(head) = policy.priority_head
        && eligible(head)
        && controls.get(&head).is_some_and(|c| is_cand(c, true))
    {
        return vec![head];
    }
    let candidates = controls.iter().filter(|(idx, c)| {
        if !eligible(**idx) {
            return false;
        }
        let is_head_blocking = policy.head_blocking && policy.priority_head == Some(**idx);
        is_cand(c, is_head_blocking)
    });
    if side == SplitSide::Right || policy.in_key_order {
        let mut lowest: Vec<(usize, String)> = candidates
            .filter_map(|(index, c)| {
                let key = match side {
                    SplitSide::Left => c.cursor_key(),
                    SplitSide::Right => c.right_snapshot()?.0,
                };
                Some((*index, key))
            })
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

/// Probe splittable in-flight segments on `side` (`Left` for list or diff-left,
/// `Right` for diff-right tails), up to the idle-slot budget. Each probe
/// applies its cut under `shaping` and emits children directly onto `split_tx`.
pub(super) fn maybe_start_split_probes_for(
    side: SplitSide,
    env: &SplitProbeEnv<'_>,
    eligible: impl Fn(usize) -> bool,
    probes: &mut tokio::task::JoinSet<()>,
) {
    if env.split_tx.is_congested() {
        return;
    }
    let free = unreserved_slots(env.controls, env.idle_capacity);
    let targets = select_side_split_targets(side, env.controls, free, env.policy, eligible);
    if targets.is_empty() {
        return;
    }
    let share = (free / targets.len().max(1)).clamp(1, SPLIT_MAX_CUTS);
    let min_span_pages = if env.policy.deep_tail {
        1.0
    } else {
        SPLIT_CHILD_MIN_SPAN_PAGES
    };
    let page = env
        .ctx
        .max_keys
        .filter(|m| *m > 0)
        .map_or(1000, |m| m as usize);
    let mut rem_net_probes = env.policy.network_probe_budget;
    let mut spawned_net_probes = 0usize;
    let max_net_spawns = match side {
        SplitSide::Right if env.policy.head_blocking => 4,
        SplitSide::Right => 2,
        SplitSide::Left if env.policy.in_key_order => 4,
        SplitSide::Left => 2,
    };
    for index in targets {
        let control = Arc::clone(&env.controls[&index]);
        let (side_ctrl, (cursor, end, clamped)) = match side {
            SplitSide::Left => (Arc::clone(&control), control.snapshot()),
            SplitSide::Right => {
                let Some(twin) = control.twin.as_ref() else {
                    continue;
                };
                let Some(snap) = control.right_snapshot() else {
                    continue;
                };
                (Arc::clone(&twin.control), snap)
            }
        };
        if end.as_deref().is_some_and(|e| cursor.as_str() >= e) {
            side_ctrl.unsplittable.store(true, Ordering::Release);
            continue;
        }
        if cursor.is_empty() {
            continue;
        }
        let scoped = side_ctrl.scoped_prefix();
        let seg_prefix = scoped.unwrap_or(env.prefix);
        let apply_cuts = |cuts: Vec<String>, tx: &SplitSender| match side {
            SplitSide::Left => control.accept_split_now_into(index, cuts, tx),
            SplitSide::Right => control.accept_right_split_now_into(index, cuts, false, tx),
        };
        // Zero-RTT `local_cuts` synchronously inline before paying a task spawn.
        if let Some(sample) = side_ctrl.latest_sample()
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
                side_ctrl.record_local_too_short(env.policy.deep_tail);
            } else if !env.ctx.is_quit() {
                side_ctrl.probe_failures.store(0, Ordering::Relaxed);
                apply_cuts(cuts, env.split_tx);
            }
            continue;
        }
        // Endgame bounded halving in 0 RTT (never halve a cursor clamped by a
        // frozen peer side, preventing empty sliver storms on disjoint diffs).
        if env.policy.deep_tail
            && !clamped
            && side_ctrl.pages.load(Ordering::Acquire) >= 2
            && let Some(end_ref) = end.as_deref()
            && same_parent_dir(&cursor, end_ref)
            && let Some(mid) = crate::flat_cut::flat_cut_candidate(&cursor, seg_prefix, end_ref)
        {
            if !env.ctx.is_quit() {
                side_ctrl.probe_failures.store(0, Ordering::Relaxed);
                apply_cuts(vec![mid], env.split_tx);
            }
            continue;
        }
        if rem_net_probes < 10 || spawned_net_probes >= max_net_spawns {
            continue;
        }
        rem_net_probes = rem_net_probes.saturating_sub(12);
        spawned_net_probes += 1;
        side_ctrl.reserved.store(share as u32, Ordering::Relaxed);
        side_ctrl.splitting.store(true, Ordering::Release);
        let probe_ctx = env.ctx.clone();
        let listing_prefix = seg_prefix.to_string();
        let flat_high = if scoped.is_some() {
            Arc::new(Mutex::new(None))
        } else {
            Arc::clone(env.flat_high)
        };
        let split_tx = env.split_tx.clone();
        let deep_tail = env.policy.deep_tail;
        let flat_leaf_run = flat_leaf_run_from_sample(side_ctrl.latest_sample(), &listing_prefix);
        probes.spawn(async move {
            let found = if let Some(run) = flat_leaf_run {
                cut_flat_run(&probe_ctx, run, &cursor, end.as_deref(), share, deep_tail).await
            } else {
                probe_split_candidate(
                    &probe_ctx,
                    &listing_prefix,
                    &cursor,
                    end.as_deref(),
                    &flat_high,
                    share,
                    deep_tail,
                )
                .await
            };
            match found {
                SplitProbe::Cut(_) if probe_ctx.is_quit() => {
                    side_ctrl.splitting.store(false, Ordering::Release);
                }
                SplitProbe::Cut(cuts) => {
                    debug!(
                        "{:?}-side split probe for segment {}: proposing {} cut(s) from '{}'",
                        side,
                        index,
                        cuts.len(),
                        cuts[0]
                    );
                    side_ctrl.probe_failures.store(0, Ordering::Relaxed);
                    match side {
                        SplitSide::Left => {
                            control.accept_split_now_into(index, cuts, &split_tx);
                        }
                        SplitSide::Right => {
                            control.accept_right_split_now_into(index, cuts, false, &split_tx);
                        }
                    }
                }
                SplitProbe::Failed => {
                    debug!(
                        "{:?}-side split probe for segment {} failed; will retry after more pages",
                        side, index
                    );
                    side_ctrl.record_probe_failure();
                }
                SplitProbe::TooShort => {
                    side_ctrl.record_too_short();
                }
                SplitProbe::NoBoundary => {
                    debug!(
                        "{:?}-side split probe for segment {}: no structural boundary in remaining range",
                        side, index
                    );
                    side_ctrl.unsplittable.store(true, Ordering::Release);
                    side_ctrl.splitting.store(false, Ordering::Release);
                }
            }
        });
    }
}

#[cfg(test)]
#[path = "split_tests.rs"]
mod tests;
