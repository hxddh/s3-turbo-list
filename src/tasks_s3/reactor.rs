//! The reactor: runs a listing's segments under the concurrency limit, fans
//! out with runtime splits, and (list mode) records the resume ranges on
//! exit. A diff runs the same reactor over ranges: each lists both sides
//! and merges them, its differing rows linked into a `RangeOrder` so the
//! writer reads them in key order.

use super::S3TaskContext;
use super::chain::{
    ExpressSeed, SegmentRunSpec, deliver_express_probe_batch, fetch_express_probe_page,
    flat_list_run_to_complete,
};
use super::split::{
    FlatHigh, KeyMap, SPLIT_CHECK_INTERVAL_MS, SPLIT_QUEUE_SOFT_CAP, SegmentControl, SplitProbeEnv,
    SplitProbePolicy, SplitRange, SplitReceiver, SplitSender, SplitSide, SplitWake,
    maybe_start_split_probes_for, prev_dir_resume_cursor, split_channel,
};
use super::{JoinFailure, classify_join_failure};
use crate::core;
use crate::core::KeySpaceHints;
use crate::segment_order::SealOnDrop;
use log::{error, info};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq)]
struct SegmentOutcome {
    index: usize,
    completed: bool,
    /// An original hint segment (counted in the heartbeat's done/remaining),
    /// not a runtime-split child.
    from_hints: bool,
    /// Exact number of batches sent to `data_map_channel` by this segment.
    pages_sent: usize,
    /// Disjoint child subdirectories discovered in S3 Express directory-tree mode.
    subdirs: Vec<String>,
}

// ── Public entry point ─────────────────────────────────────

/// Final result of startup discovery handed to the reactor.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiscoveryBatch {
    pub boundaries: Vec<String>,
    /// `true` when `boundaries` are complete, non-nested depth-0 leaf prefixes
    /// with zero root keys so list-mode children can scope `prefix = boundary`
    /// with zero boundary overshoot.
    pub exact_leaf_prefixes: bool,
}

impl DiscoveryBatch {
    pub fn boundaries(boundaries: Vec<String>) -> Self {
        Self {
            boundaries,
            exact_leaf_prefixes: false,
        }
    }
}

/// Number of buffered early discovery rounds before intermediate waves drop
/// (safe because `LateBoundaries::done` always carries the complete final set).
const EARLY_BOUNDARIES_CAP: usize = 64;

/// Shared byte budget capping buffered diff side-channel pages across ranges.
const DIFF_SIDE_BYTE_BUDGET: usize = 64 * 1024 * 1024;

/// Startup boundaries still being discovered while the listing runs. Each
/// round of discovery hands what it found so far to `early` (the root
/// probe's CommonPrefixes arrive a round trip in, long before the flat runs
/// under them are cut); `done` resolves to all of them. Every batch becomes
/// cuts of the running segments as it arrives.
pub struct LateBoundaries {
    early: tokio::sync::mpsc::Receiver<Vec<String>>,
    done: std::pin::Pin<Box<dyn std::future::Future<Output = DiscoveryBatch> + Send>>,
}

/// Bounded early-boundary channel handed to startup discovery (`LateBoundaries`).
/// Intermediate early waves drop cleanly if the channel is full because `done`
/// always delivers the complete boundary set.
#[derive(Clone)]
pub struct EarlyBoundaries(tokio::sync::mpsc::Sender<Vec<String>>);

impl EarlyBoundaries {
    pub fn send(&self, bounds: Vec<String>) -> Result<(), Vec<String>> {
        match self.0.try_send(bounds) {
            Ok(()) => Ok(()),
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => Ok(()),
            Err(tokio::sync::mpsc::error::TrySendError::Closed(v)) => Err(v),
        }
    }
}

/// What a running discovery produced next.
enum Discovered {
    /// A round's boundaries so far.
    Round(Vec<String>),
    /// Every boundary: the discovery is over.
    Done(DiscoveryBatch),
}

impl LateBoundaries {
    /// The next round's boundaries, or all of them once discovery is done.
    async fn next(&mut self) -> Discovered {
        if !self.early.is_closed() || !self.early.is_empty() {
            tokio::select! {
                biased;
                Some(bounds) = self.early.recv() => return Discovered::Round(bounds),
                batch = &mut self.done => return Discovered::Done(batch),
            }
        }
        Discovered::Done((&mut self.done).await)
    }

    /// A discovery that sends its batches to the sender it is given and
    /// resolves to every boundary.
    pub fn new<F, Fut>(discovery: F) -> Self
    where
        F: FnOnce(EarlyBoundaries) -> Fut,
        Fut: std::future::Future<Output = DiscoveryBatch> + Send + 'static,
    {
        let (tx, early) = tokio::sync::mpsc::channel(EARLY_BOUNDARIES_CAP);
        Self {
            early,
            done: Box::pin(discovery(EarlyBoundaries(tx))),
        }
    }
}

enum ReactorMode {
    List {
        wal: Option<Arc<crate::checkpoint::WalCommitter>>,
    },
    Diff {
        pairs: Box<Pairs>,
        ranges: Arc<crate::data_map::RangeOrder>,
        merge_head: Option<tokio::sync::watch::Receiver<usize>>,
    },
}

pub async fn flat_list_main_task(
    ctx: &S3TaskContext,
    start_prefix: &str,
    flat_concurrency: usize,
    hints: KeySpaceHints,
    late: Option<LateBoundaries>,
    wal: Option<Arc<crate::checkpoint::WalCommitter>>,
) {
    flat_reactor_task(
        ctx,
        start_prefix,
        flat_concurrency,
        hints,
        late,
        ReactorMode::List { wal },
    )
    .await
}

/// Channel capacity (pages) of each half of a diff range: the side ahead
/// waits for the other once this many of its pages are unmerged, keeping
/// per-range page buffers minimal across high-concurrency diffs.
pub const DIFF_RANGE_SIDE_CAP: usize = 1;

/// Batches of differing rows (1,024 rows each) a range-aligned diff holds
/// for the writer ahead of the range it writes: a range ahead of it takes a
/// batch of this budget before it sends one, and the writer gives it back
/// as it reads the batch. On a diff where most keys are equal it is never
/// reached; where every key differs, `512 * 1,024` bounds the rows held
/// ahead of the writer at ~524K (~65 MiB) while keeping the Parquet encoder fed.
pub const DIFF_OUTPUT_BUDGET: usize = 512;

/// Global byte budget for differing rows buffered ahead of the merge head in
/// `SegmentOrder` (in addition to `DIFF_OUTPUT_BUDGET` batch cap), preventing
/// long-key diffs from accumulating gigabytes ahead of a stalled writer.
pub const DIFF_OUTPUT_BUDGET_BYTES: usize = 128 * 1024 * 1024;

/// How many ranges still listing, from the one the writer reads, a
/// range-aligned diff runs: matches `window::AUTO_CEILING` (1,024) so equal
/// and sparse diffs saturate high-RTT endpoints without being capped at 256.
const DIFF_RANGES_AHEAD: usize = crate::window::AUTO_CEILING;

/// Monotonically-narrowed key-space bounds proven for one side of a diff.
/// Every recorded bound is an invariant guaranteed by S3's lexicographical
/// `ListObjectsV2` contract (never populated on unordered S3 Express buckets).
#[derive(Default)]
pub struct SideBoundState {
    inner: Mutex<SideBoundInner>,
}

const MAX_SIDE_BOUND_GAPS: usize = 64;

#[derive(Default)]
struct SideBoundInner {
    /// Proven that this side's prefix contains 0 objects.
    empty: bool,
    /// Proven lower bound: every object key on this side is `>= first_key`.
    first_key: Option<String>,
    /// Proven upper bound: no object key on this side is strictly `> eof_after`.
    eof_after: Option<String>,
    /// Proven empty open intervals `(after, first_after)` where S3 returned
    /// `first_after` as the very first key strictly `> after`, proving zero
    /// keys exist in `(after, first_after)`.
    gaps: Vec<(String, String)>,
}

impl SideBoundState {
    pub fn note_empty(&self) {
        self.inner.lock().unwrap().empty = true;
    }

    pub fn note_first_key(&self, key: &str) {
        let mut inner = self.inner.lock().unwrap();
        if inner.first_key.as_deref().is_none_or(|cur| key < cur) {
            inner.first_key = Some(key.to_string());
        }
    }

    pub fn note_eof_after(&self, key: &str) {
        let mut inner = self.inner.lock().unwrap();
        if inner.eof_after.as_deref().is_none_or(|cur| key < cur) {
            inner.eof_after = Some(key.to_string());
        }
    }

    /// Record that S3 proved zero keys exist strictly between `after` and `next_key`.
    pub fn note_empty_gap(&self, after: &str, next_key: &str) {
        if next_key <= after {
            return;
        }
        if after.is_empty() {
            self.note_first_key(next_key);
            return;
        }
        let mut inner = self.inner.lock().unwrap();
        let mut new_lo = after.to_string();
        let mut new_hi = next_key.to_string();
        let mut i = 0usize;
        while i < inner.gaps.len() {
            let (lo, hi) = &inner.gaps[i];
            if new_lo.as_str() >= lo.as_str() && new_hi.as_str() <= hi.as_str() {
                return;
            }
            // Merge ONLY open intervals with a strict intersection; adjacent
            // intervals `(a, b)` and `(b, c)` are separated by real key `b`.
            if new_lo.as_str() < hi.as_str() && new_hi.as_str() > lo.as_str() {
                if lo.as_str() < new_lo.as_str() {
                    new_lo = lo.clone();
                }
                if hi.as_str() > new_hi.as_str() {
                    new_hi = hi.clone();
                }
                inner.gaps.swap_remove(i);
            } else {
                i += 1;
            }
        }
        if inner.gaps.len() < MAX_SIDE_BOUND_GAPS {
            inner.gaps.push((new_lo, new_hi));
        }
    }

    /// Returns `true` when proven key-space bounds guarantee that listing
    /// `range` will yield 0 objects.
    pub fn interval_is_empty(&self, range: &core::KeyInterval) -> bool {
        let inner = self.inner.lock().unwrap();
        if inner.empty {
            return true;
        }
        let start = range.start_after.as_str();
        let scoped_prefix = range.prefix.as_deref();
        let upper = range.upper_bound();
        let scoped_upper = scoped_prefix.and_then(prev_dir_resume_cursor);
        let below_key =
            |fk: &str| !upper.accepts(fk) || scoped_upper.as_deref().is_some_and(|u| u <= fk);
        if let Some(fk) = inner.first_key.as_deref()
            && below_key(fk)
        {
            return true;
        }
        if let Some(eof) = inner.eof_after.as_deref() {
            if !start.is_empty() && start >= eof {
                return true;
            }
            if scoped_prefix.is_some_and(|p| p > eof) {
                return true;
            }
        }
        for (lo, hi) in &inner.gaps {
            let above_lo = (!start.is_empty() && start >= lo.as_str())
                || scoped_prefix.is_some_and(|p| p > lo.as_str());
            if above_lo && below_key(hi.as_str()) {
                return true;
            }
        }
        false
    }
}

/// Shared proven key-space bounds for the left and right sides of a diff run.
#[derive(Default)]
pub struct DiffSideBounds {
    pub left: Arc<SideBoundState>,
    pub right: Arc<SideBoundState>,
}

/// The right side of a range-aligned diff (`diff_ranges_task`).
pub struct DiffRight {
    /// The right side's context: its client, window and bucket.
    pub ctx: S3TaskContext,
    pub prefix: String,
    pub compare: core::CompareMode,
    pub ranges: crate::data_map::DiffRanges,
    pub side_bounds: Arc<DiffSideBounds>,
}

/// What a range task needs besides the left side's context.
struct Pairs {
    right: S3TaskContext,
    right_prefix: String,
    keys: KeyMap,
    strip: (usize, usize),
    compare: core::CompareMode,
    tally: Arc<Mutex<crate::data_map::DiffTally>>,
    /// Where each range starts, for a resume (`DiffProgress`).
    progress: Option<Arc<crate::data_map::DiffProgress>>,
    /// Shared byte budget capping buffered pages across concurrent diff sides.
    side_budget: Arc<core::SideByteBudget>,
    /// Shared proven key-space bounds enabling zero-RPC short-circuiting on
    /// disjoint or asymmetric ranges.
    side_bounds: Arc<DiffSideBounds>,
}

/// List a diff range by range: each range of the key space is listed on
/// both sides at once into its own merge (`data_map::merge_range`), and cut
/// on both sides at the same key, at startup (either side's structure) and
/// at runtime (split probes of the left or right side). The ranges' differing
/// rows go to `right.ranges.order`, linked in key order. Any range failure
/// fails the run. The diff starts after the left key `start` (`""`: the first
/// key; a resume's checkpoint).
pub async fn diff_ranges_task(
    ctx: &S3TaskContext,
    left_prefix: &str,
    start: &str,
    concurrency: usize,
    right: DiffRight,
    merge_head: Option<tokio::sync::watch::Receiver<usize>>,
    late: Option<LateBoundaries>,
) {
    let side_budget = Arc::new(core::SideByteBudget::new(DIFF_SIDE_BYTE_BUDGET));
    let order = right.ranges.order;
    order.attach_side_budget(Arc::clone(&side_budget));
    let pairs = Pairs {
        keys: KeyMap::new(left_prefix, &right.prefix),
        strip: (left_prefix.len(), right.prefix.len()),
        right: right.ctx,
        right_prefix: right.prefix,
        compare: right.compare,
        tally: right.ranges.tally,
        progress: right.ranges.progress,
        side_budget,
        side_bounds: right.side_bounds,
    };
    pairs.right.start();
    flat_reactor_task(
        ctx,
        left_prefix,
        concurrency.max(1),
        core::KeySpaceHints::from_ranges(&[core::KeyInterval::open_after(start)]),
        late,
        ReactorMode::Diff {
            pairs: Box::new(pairs),
            ranges: order,
            merge_head,
        },
    )
    .await
}

/// Longest runtime splitting waits for startup discovery's boundaries.
const DISCOVERY_SPLIT_GATE: Duration = Duration::from_secs(1);

// ── Reactor: controls concurrency via JoinSet ──────────────

fn diff_combined_limit(left: &crate::window::Window, right: &crate::window::Window) -> usize {
    let l_lim = left.limit();
    let r_lim = right.limit();
    let left_bo = left.is_throttled() || left.is_backing_off();
    let right_bo = right.is_throttled() || right.is_backing_off();
    match (left_bo, right_bo) {
        (true, true) => l_lim.min(r_lim),
        (true, false) => l_lim,
        (false, true) => r_lim,
        (false, false) => l_lim.max(r_lim),
    }
}

const EXPRESS_SEEN_DIRS_CAP: usize = 500_000;
const EXPRESS_SAMPLE_DIRS: usize = 6;
const EXPRESS_SPARSE_AVG_OBJS_THRESHOLD: usize = 32;
const EXPRESS_SPARSE_MIN_SUBDIRS: usize = 32;

fn spread_indices(len: usize, max_count: usize) -> Vec<usize> {
    if len == 0 || max_count == 0 {
        return Vec::new();
    }
    if len <= max_count {
        return (0..len).collect();
    }
    (0..max_count).map(|k| k * len / max_count).collect()
}

struct ReactorState<'a> {
    ctx: &'a S3TaskContext,
    start_prefix: &'a str,
    flat_concurrency: usize,
    pairs: Option<Arc<Pairs>>,
    ranges: Option<Arc<crate::data_map::RangeOrder>>,
    wal: Option<Arc<crate::checkpoint::WalCommitter>>,
    /// Active S3 Express directory-tree mode (may adaptively fall back to
    /// `false` during the pre-emission density gate on sparse directory forests).
    express_dir_tree_active: bool,
    /// Job-wide bounded dedup set of scheduled S3 Express directory prefixes.
    express_seen_dirs: HashSet<String>,
    /// Pre-fetched page-1 continuation seeds populated by the Express density gate.
    express_seeds: HashMap<usize, ExpressSeed>,
    allow_split: bool,
    in_key_order: bool,
    max_spawned: usize,
    hol_max_spawned: usize,
    discovery_gate: tokio::time::Instant,
    hints: KeySpaceHints,
    held: Option<core::KeySpacePair>,
    split_tx: SplitSender,
    set: tokio::task::JoinSet<SegmentOutcome>,
    controls: HashMap<usize, Arc<SegmentControl>>,
    starts: HashMap<usize, String>,
    unfinished: HashMap<usize, Arc<SegmentControl>>,
    pending_children: Vec<(usize, SplitRange)>,
    next_child_index: usize,
    split_count: usize,
    flat_high: FlatHigh,
    right_flat_high: FlatHigh,
    probes_at_start: Option<u64>,
    right_probes_at_start: Option<u64>,
    probes: tokio::task::JoinSet<()>,
    remaining_held: Vec<core::KeySpacePair>,
    split_wake: SplitWake,
    last_heartbeat: tokio::time::Instant,
}

impl<'a> ReactorState<'a> {
    fn record_express_dir(&mut self, dir: &str) -> bool {
        if self.express_seen_dirs.contains(dir) {
            return false;
        }
        if self.express_seen_dirs.len() < EXPRESS_SEEN_DIRS_CAP {
            self.express_seen_dirs.insert(dir.to_string());
        }
        true
    }

    fn register_express_subdirs(
        &mut self,
        parent_index: usize,
        subdirs: Vec<String>,
        pages_sent: usize,
    ) {
        let mut wal_children = Vec::with_capacity(subdirs.len());
        for child_prefix in subdirs {
            if !self.record_express_dir(&child_prefix) {
                continue;
            }
            let child_idx = self.next_child_index;
            self.next_child_index += 1;
            if self.wal.is_some() {
                wal_children.push((child_idx, child_prefix.clone()));
            }
            self.pending_children.push((
                child_idx,
                SplitRange::express_dir(parent_index, child_prefix),
            ));
        }
        if let Some(wal) = &self.wal {
            wal.register_express_subdirs_and_finish(parent_index, &wal_children, pages_sent);
        }
    }

    /// Pre-emission adaptive density gate for fresh S3 Express `DirectoryTree`
    /// runs. Fetches root page 1 (`delimiter="/"`), and when many subdirs are
    /// present, concurrently samples up to 6 spread subdirs (plus 1 speculative
    /// flat page 1 when `root_truncated || subdirs >= 32`) in a single RTT
    /// BEFORE emitting any rows or writing WAL:
    /// - Sparse directory forest (e.g. 5,000 dirs × 1 obj): discards probe
    ///   pages (0 dupes, 0 loss), switches to flat `delimiter=""` listing, and
    ///   reuses speculative flat page 1 immediately.
    /// - Dense directory tree (e.g. 40 dirs × 2,500 objs): reuses root page 1
    ///   and (when root finished in 1 page) all 6 sampled subdir page 1s with
    ///   zero wasted requests and zero extra RTTs.
    async fn run_express_density_gate(&mut self) {
        let root_page = tokio::select! {
            biased;
            _ = self.ctx.g_state.quit_signalled() => return,
            res = fetch_express_probe_page(self.ctx, self.start_prefix, Some("/")) => match res {
                Ok(p) => p,
                Err(()) => return,
            },
        };
        if self.ctx.is_quit() {
            root_page.batch.recycle();
            return;
        }

        // Fast path A/B: single-page root whose subdir count fits within the
        // concurrency window (clamped to 8..=64) needs no RTT-2 density
        // sampling — fanning out <= 64 subdirs takes 1 RTT even if sparse, and
        // saves a full RTT on typical 10–64 partition directory trees.
        let fast_fanout_cap = self.flat_concurrency.clamp(8, 64);
        if !root_page.truncated && root_page.subdirs.len() <= fast_fanout_cap {
            let Some(root) = self.hints.next() else {
                root_page.batch.recycle();
                return;
            };
            if let Some(wal) = &self.wal {
                wal.start_list_segment(
                    root.index,
                    true,
                    core::KeyInterval::new(String::new(), None, root.range.prefix.clone(), false),
                );
            }
            self.ctx.g_state.inc_segments_started();
            let sent = match deliver_express_probe_batch(
                self.ctx,
                root.index,
                root_page.batch,
                true,
            )
            .await
            {
                Ok(sent) => sent,
                Err(()) => {
                    self.ctx.g_state.quit();
                    return;
                }
            };
            self.register_express_subdirs(root.index, root_page.subdirs, usize::from(sent));
            self.hints.finish(root.index);
            return;
        }

        // Fast path C: truncated root with 0 subdirectories (flat multi-page
        // root directory). Reuse page 1 directly and continue from `next_token`
        // without issuing any extra RTT-2 probes.
        if root_page.subdirs.is_empty() {
            let root_idx = self.hints.iter_remaining().next().map_or(0, |p| p.index);
            match deliver_express_probe_batch(self.ctx, root_idx, root_page.batch, false).await {
                Ok(sent) => {
                    self.express_seeds.insert(
                        root_idx,
                        ExpressSeed {
                            token: root_page.next_token,
                            pages_sent: usize::from(sent),
                            subdirs: Vec::new(),
                        },
                    );
                }
                Err(()) => {
                    self.ctx.g_state.quit();
                }
            }
            return;
        }

        // RTT 2: concurrently sample up to 6 spread subdirs (+ speculative flat
        // page 1 when the root looks wide enough to possibly be a sparse forest).
        let sample_positions = spread_indices(root_page.subdirs.len(), EXPRESS_SAMPLE_DIRS);
        let sample_prefixes: Vec<String> = sample_positions
            .iter()
            .map(|&pos| root_page.subdirs[pos].clone())
            .collect();
        let do_spec_flat =
            root_page.truncated || root_page.subdirs.len() >= EXPRESS_SPARSE_MIN_SUBDIRS;
        let ctx = self.ctx;
        let start_prefix = self.start_prefix;

        let sample_futs = futures_util::future::join_all(
            sample_prefixes
                .iter()
                .map(|dir| async { fetch_express_probe_page(ctx, dir, Some("/")).await }),
        );
        let flat_fut = async {
            if do_spec_flat {
                Some(fetch_express_probe_page(ctx, start_prefix, None).await)
            } else {
                None
            }
        };
        let (sample_results, spec_flat_res) = tokio::select! {
            biased;
            _ = self.ctx.g_state.quit_signalled() => {
                root_page.batch.recycle();
                return;
            }
            both = async { tokio::join!(sample_futs, flat_fut) } => both,
        };
        if self.ctx.is_quit() {
            root_page.batch.recycle();
            for p in sample_results.into_iter().flatten() {
                p.batch.recycle();
            }
            if let Some(Ok(p)) = spec_flat_res {
                p.batch.recycle();
            }
            return;
        }

        let mut samples = Vec::with_capacity(sample_positions.len());
        let mut probe_failed = false;
        for (pos, res) in sample_positions.into_iter().zip(sample_results) {
            match res {
                Ok(page) => samples.push((pos, page)),
                Err(()) => probe_failed = true,
            }
        }
        if probe_failed || samples.is_empty() {
            root_page.batch.recycle();
            for (_, p) in samples {
                p.batch.recycle();
            }
            if let Some(Ok(p)) = spec_flat_res {
                p.batch.recycle();
            }
            return;
        }

        // Case 1: speculative flat page 1 already captured the entire bucket.
        if spec_flat_res
            .as_ref()
            .is_some_and(|r| r.as_ref().is_ok_and(|p| !p.truncated))
        {
            let Some(Ok(flat_p1)) = spec_flat_res else {
                unreachable!()
            };
            root_page.batch.recycle();
            for (_, p) in samples {
                p.batch.recycle();
            }
            self.express_dir_tree_active = false;
            if let Some(wal) = &self.wal {
                wal.disable_for_flat_express();
            }
            let Some(root) = self.hints.next() else {
                flat_p1.batch.recycle();
                return;
            };
            self.ctx.g_state.inc_segments_started();
            if deliver_express_probe_batch(self.ctx, root.index, flat_p1.batch, false)
                .await
                .is_err()
            {
                self.ctx.g_state.quit();
                return;
            }
            self.hints.finish(root.index);
            info!(
                "S3 Express adaptive gate: entire listing fit in 1 flat page; completed without directory fanout"
            );
        } else {
            let any_truncated = samples.iter().any(|(_, p)| p.truncated);
            let total_sample_subdirs: usize = samples.iter().map(|(_, p)| p.subdirs.len()).sum();
            let total_sample_objs: usize = samples.iter().map(|(_, p)| p.batch.len()).sum();
            let sparse_forest = !any_truncated
                && total_sample_subdirs == 0
                && total_sample_objs
                    < samples
                        .len()
                        .saturating_mul(EXPRESS_SPARSE_AVG_OBJS_THRESHOLD)
                && (root_page.truncated || root_page.subdirs.len() >= EXPRESS_SPARSE_MIN_SUBDIRS);

            if sparse_forest {
                let avg_objs = total_sample_objs as f64 / samples.len() as f64;
                info!(
                    "S3 Express adaptive gate: sparse directory forest detected (sample avg {:.1} objs/dir, {} root subdirs{}); switching to flat listing",
                    avg_objs,
                    root_page.subdirs.len(),
                    if root_page.truncated { "+" } else { "" }
                );
                root_page.batch.recycle();
                for (_, p) in samples {
                    p.batch.recycle();
                }
                self.express_dir_tree_active = false;
                if let Some(wal) = &self.wal {
                    wal.disable_for_flat_express();
                }
                if let Some(Ok(flat_p1)) = spec_flat_res {
                    let root_idx = self.hints.iter_remaining().next().map_or(0, |p| p.index);
                    match deliver_express_probe_batch(self.ctx, root_idx, flat_p1.batch, false)
                        .await
                    {
                        Ok(sent) => {
                            if flat_p1.truncated && flat_p1.next_token.is_some() {
                                self.express_seeds.insert(
                                    root_idx,
                                    ExpressSeed {
                                        token: flat_p1.next_token,
                                        pages_sent: usize::from(sent),
                                        subdirs: Vec::new(),
                                    },
                                );
                            } else if let Some(root) = self.hints.next() {
                                self.ctx.g_state.inc_segments_started();
                                self.hints.finish(root.index);
                            }
                        }
                        Err(()) => {
                            self.ctx.g_state.quit();
                        }
                    }
                }
                return;
            }

            // Case 3: dense or hierarchical directory tree — keep DirectoryTree!
            if let Some(Ok(p)) = spec_flat_res {
                p.batch.recycle();
            }

            if !root_page.truncated {
                // Root already finished in RTT 1: register all root subdirs and
                // reuse all 6 sampled subdir page 1s with zero wasted requests.
                let Some(root) = self.hints.next() else {
                    root_page.batch.recycle();
                    for (_, p) in samples {
                        p.batch.recycle();
                    }
                    return;
                };
                if let Some(wal) = &self.wal {
                    wal.start_list_segment(
                        root.index,
                        true,
                        core::KeyInterval::new(
                            String::new(),
                            None,
                            root.range.prefix.clone(),
                            false,
                        ),
                    );
                }
                self.ctx.g_state.inc_segments_started();
                let root_sent =
                    match deliver_express_probe_batch(self.ctx, root.index, root_page.batch, true)
                        .await
                    {
                        Ok(sent) => sent,
                        Err(()) => {
                            for (_, p) in samples {
                                p.batch.recycle();
                            }
                            self.ctx.g_state.quit();
                            return;
                        }
                    };
                let mut sample_map: HashMap<usize, super::chain::ExpressProbePage> =
                    samples.into_iter().collect();
                let mut wal_children = Vec::with_capacity(root_page.subdirs.len());
                let mut ready_samples = Vec::with_capacity(sample_map.len());
                for (pos, child_prefix) in root_page.subdirs.into_iter().enumerate() {
                    if !self.record_express_dir(&child_prefix) {
                        if let Some(p) = sample_map.remove(&pos) {
                            p.batch.recycle();
                        }
                        continue;
                    }
                    let child_idx = self.next_child_index;
                    self.next_child_index += 1;
                    if self.wal.is_some() {
                        wal_children.push((child_idx, child_prefix.clone()));
                    }
                    if let Some(sample_page) = sample_map.remove(&pos) {
                        ready_samples.push((child_idx, child_prefix, sample_page));
                    } else {
                        self.pending_children
                            .push((child_idx, SplitRange::express_dir(root.index, child_prefix)));
                    }
                }
                if let Some(wal) = &self.wal {
                    wal.register_express_subdirs_and_finish(
                        root.index,
                        &wal_children,
                        usize::from(root_sent),
                    );
                }
                self.hints.finish(root.index);

                for (child_idx, child_prefix, sample_page) in ready_samples {
                    if !sample_page.truncated {
                        if let Some(wal) = &self.wal {
                            wal.start_list_segment(
                                child_idx,
                                false,
                                core::KeyInterval::scoped_prefix(child_prefix.clone()),
                            );
                        }
                        self.ctx.g_state.inc_segments_started();
                        let sent = match deliver_express_probe_batch(
                            self.ctx,
                            child_idx,
                            sample_page.batch,
                            true,
                        )
                        .await
                        {
                            Ok(sent) => sent,
                            Err(()) => {
                                self.ctx.g_state.quit();
                                return;
                            }
                        };
                        self.register_express_subdirs(
                            child_idx,
                            sample_page.subdirs,
                            usize::from(sent),
                        );
                    } else {
                        let sent = match deliver_express_probe_batch(
                            self.ctx,
                            child_idx,
                            sample_page.batch,
                            false,
                        )
                        .await
                        {
                            Ok(sent) => sent,
                            Err(()) => {
                                self.ctx.g_state.quit();
                                return;
                            }
                        };
                        self.express_seeds.insert(
                            child_idx,
                            ExpressSeed {
                                token: sample_page.next_token,
                                pages_sent: usize::from(sent),
                                subdirs: sample_page.subdirs,
                            },
                        );
                        self.pending_children
                            .push((child_idx, SplitRange::express_dir(root.index, child_prefix)));
                    }
                }
            } else {
                // Root is truncated (thousands of dense subdirs): discard sample
                // pages so WAL never registers children before root finishes, and
                // seed root segment 0 with page 1's continuation token.
                for (_, p) in samples {
                    p.batch.recycle();
                }
                let root_idx = self.hints.iter_remaining().next().map_or(0, |p| p.index);
                match deliver_express_probe_batch(self.ctx, root_idx, root_page.batch, false).await
                {
                    Ok(sent) => {
                        self.express_seeds.insert(
                            root_idx,
                            ExpressSeed {
                                token: root_page.next_token,
                                pages_sent: usize::from(sent),
                                subdirs: root_page.subdirs,
                            },
                        );
                    }
                    Err(()) => {
                        self.ctx.g_state.quit();
                    }
                }
            }
        }
    }

    fn linked(&self) -> Linked<'_> {
        Linked::of(
            self.ranges.as_ref(),
            self.pairs.as_ref().and_then(|p| p.progress.as_deref()),
        )
    }

    fn busy(&self) -> usize {
        let set_len = self.set.len();
        if self.in_key_order {
            set_len
                - self
                    .controls
                    .values()
                    .filter(|c| c.is_waiting())
                    .count()
                    .min(set_len)
        } else {
            set_len
        }
    }

    fn admit(&self, index: usize) -> bool {
        self.linked().within_reach(index, DIFF_RANGES_AHEAD)
    }

    fn spawn_cap(&self) -> usize {
        match self.pairs.as_ref() {
            Some(p) => diff_combined_limit(&self.ctx.window, &p.right.window)
                .min(self.flat_concurrency)
                .clamp(1, DIFF_RANGES_AHEAD),
            None => self.ctx.window.limit().min(self.flat_concurrency).max(1),
        }
    }

    fn link_children_batch(&mut self, ranges: Vec<SplitRange>) {
        if ranges.is_empty() {
            return;
        }
        let mut wal_batch = if self.wal.is_some() {
            Vec::with_capacity(ranges.len())
        } else {
            Vec::new()
        };
        let linked = Linked::of(
            self.ranges.as_ref(),
            self.pairs.as_ref().and_then(|p| p.progress.as_deref()),
        );
        for range in ranges {
            let index = self.next_child_index;
            self.next_child_index += 1;
            linked.insert_after(range.parent, index, range.progress_start());
            if self.wal.is_some() {
                wal_batch.push((index, range.parent, range.range.clone()));
            }
            self.pending_children.push((index, range));
        }
        if self.in_key_order && self.pending_children.len() > 1 {
            // Keep lowest-key child at the back for O(1) `next_child` pop
            // and O(1) reach check in diff mode.
            self.pending_children
                .sort_unstable_by(|a, b| b.1.order_key().cmp(a.1.order_key()).then(b.0.cmp(&a.0)));
        }
        if let Some(wal) = &self.wal {
            wal.link_list_children(&wal_batch);
        }
    }

    fn drain_split_rx(&mut self, split_rx: &mut SplitReceiver) -> bool {
        let mut drained = Vec::new();
        while let Ok(range) = split_rx.try_recv() {
            self.split_count += 1;
            drained.push(range);
        }
        if drained.is_empty() {
            return false;
        }
        self.link_children_batch(drained);
        true
    }

    fn spawn_pending_segments(&mut self, spawn_cap: usize) {
        while self.busy() < spawn_cap
            && self.set.len() < self.hol_max_spawned
            && !self.ctx.is_quit()
        {
            let hol_only = self.set.len() >= self.max_spawned
                || self.ranges.as_ref().is_some_and(|r| r.is_pressured());
            let linked = Linked::of(
                self.ranges.as_ref(),
                self.pairs.as_ref().and_then(|p| p.progress.as_deref()),
            );
            let child_admit = |idx: usize| {
                if hol_only {
                    linked.within_reach(idx, spawn_cap)
                } else {
                    linked.within_reach(idx, DIFF_RANGES_AHEAD)
                }
            };
            let (index, interval, progress_start, from_hints, from_discovery) =
                if let Some((index, child)) =
                    next_child(&mut self.pending_children, self.in_key_order, child_admit)
                {
                    let progress_start = child.progress_start().to_string();
                    (
                        index,
                        child.range,
                        progress_start,
                        false,
                        child.from_discovery,
                    )
                } else if !hol_only
                    && let Some(pair) = self.held.take().or_else(|| self.hints.next())
                {
                    if !self.admit(pair.index) {
                        self.held = Some(pair);
                        break;
                    }
                    let progress_start = pair.range.start_after.clone();
                    (pair.index, pair.range, progress_start, true, false)
                } else {
                    break;
                };

            let task_ctx = self.ctx.clone();
            let latency_ms = self.ctx.window.latency_ms();
            let mut range = None;
            let mut control = if from_hints || from_discovery {
                SegmentControl::new_with_latency(interval.end.clone(), latency_ms)
            } else {
                SegmentControl::new_child(interval.end.clone())
            }
            .with_scoped_prefix(interval.prefix.clone())
            .with_split_wake(self.split_wake.clone(), index)
            .with_end_exclusive(interval.end_exclusive)
            .starting_at(&interval.start_after);
            if let (Some(pairs), Some(ranges)) = (&self.pairs, &self.ranges) {
                if let Some(progress) = &pairs.progress {
                    progress.record_start(index, &progress_start);
                }
                let Some(out) = ranges.take_sender(index) else {
                    error!("diff range {} has no channel", index);
                    self.ctx.g_state.inc_fatal_error();
                    self.ctx.g_state.quit();
                    break;
                };
                let left_bound = Arc::new(core::LiveUpperBound::default());
                let right_bound = Arc::new(core::LiveUpperBound::default());
                let right_start = pairs.keys.to_right(&interval.start_after);
                let right_scoped_prefix =
                    interval.prefix.as_deref().map(|p| pairs.keys.to_right(p));
                let right_latency_ms = pairs.right.window.latency_ms();
                let twin_end = interval.end.as_deref().map(|e| pairs.keys.to_right(e));
                let twin = Arc::new(
                    if from_hints || from_discovery {
                        SegmentControl::new_with_latency(twin_end, right_latency_ms)
                    } else {
                        SegmentControl::new_child(twin_end)
                    }
                    .with_scoped_prefix(right_scoped_prefix)
                    .with_split_wake(self.split_wake.clone(), index)
                    .with_live_bound(Arc::clone(&right_bound))
                    .with_end_exclusive(interval.end_exclusive)
                    .starting_at(&right_start),
                );
                control = control
                    .with_live_bound(Arc::clone(&left_bound))
                    .with_twin(Arc::clone(&twin), pairs.keys.clone());
                range = Some((out, twin, right_start, left_bound, right_bound));
            }
            let control = Arc::new(control);
            self.controls.insert(index, Arc::clone(&control));
            self.starts.insert(index, interval.start_after.clone());
            if let Some(wal) = &self.wal {
                wal.start_list_segment(index, from_hints, interval.clone());
            }
            self.ctx.g_state.inc_segments_started();
            let start_prefix = self.start_prefix.to_string();
            let start = interval.start_after;

            if let (
                Some((out, twin, right_start, left_bound, right_bound)),
                Some(pairs),
                Some(ranges),
            ) = (range, &self.pairs, &self.ranges)
            {
                self.set.spawn(run_range(
                    task_ctx,
                    Arc::clone(pairs),
                    Arc::clone(ranges),
                    RangeTask {
                        index,
                        from_hints,
                        start,
                        right_start,
                        left_prefix: start_prefix,
                        control,
                        twin,
                        left_bound,
                        right_bound,
                        out,
                    },
                ));
                continue;
            }

            let express_dir_tree = self.express_dir_tree_active;
            let express_seed = self.express_seeds.remove(&index);
            self.set.spawn(async move {
                let res = flat_list_run_to_complete(SegmentRunSpec {
                    ctx: &task_ctx,
                    segment_index: index,
                    prefix: &start_prefix,
                    start: &start,
                    control: &control,
                    express_dir_tree,
                    express_seed,
                    side_bounds: None,
                })
                .await;
                SegmentOutcome {
                    index,
                    completed: res.completed,
                    from_hints,
                    pages_sent: res.pages_sent,
                    subdirs: res.subdirs,
                }
            });
        }
    }

    fn try_steal_work(&mut self, late_active: bool, head_id: Option<usize>) {
        // In a diff, an asymmetric pair (e.g. LAN vs WAN) needs the slower
        // side's latency-sized concurrency when neither side is throttled;
        // if either side throttles or is still recovering below its cap,
        // both respect the throttled floor.
        let window = &self.ctx.window;
        let cap = match self.pairs.as_ref() {
            Some(p) => diff_combined_limit(window, &p.right.window)
                .min(self.flat_concurrency)
                .min(DIFF_RANGES_AHEAD),
            None => window.limit().min(self.flat_concurrency),
        };
        let discovering = late_active && tokio::time::Instant::now() < self.discovery_gate;
        if !discovering && self.probes_at_start.is_none() {
            self.probes_at_start = Some(window.stats().probes);
            if let Some(p) = self.pairs.as_ref() {
                self.right_probes_at_start = Some(p.right.window.stats().probes);
            }
        }
        let set_len = self.set.len();
        let active = self.busy();
        let waiting_count = if self.in_key_order {
            self.controls.values().filter(|c| c.is_waiting()).count()
        } else {
            0
        };
        let head_blocking = self.in_key_order && waiting_count > 0;
        let in_flight_left = self.controls.values().filter(|c| c.is_splitting()).count();
        let in_flight_right = self
            .controls
            .values()
            .filter(|c| c.is_right_splitting())
            .count();
        let compute_budget =
            |start: Option<u64>, stats: &crate::window::WindowStats, inflight: usize| -> usize {
                let Some(start) = start else {
                    return 0;
                };
                let total_cap = 10 + (stats.list_requests * 20) / 100;
                let runtime_cap = (cap as u64 / 2).clamp(10, 32) + stats.list_requests / 5;
                let rem_total = total_cap.saturating_sub(stats.probes);
                let rem_runtime = runtime_cap.saturating_sub(stats.probes.saturating_sub(start));
                let budget = (rem_total.min(rem_runtime) as usize)
                    .saturating_sub(inflight.saturating_mul(12));
                // In diff mode, never starve a blocking `merge_head` of a split probe
                // when no split probe is currently in flight on that side, while
                // keeping a hard ratio ceiling so balanced multi-prefix diffs cannot
                // repeatedly bypass `total_cap` on every short segment.
                let hol_ceiling = 8 + (stats.list_requests * 25) / 100;
                if head_blocking && inflight == 0 && stats.probes < hol_ceiling {
                    budget.max(12)
                } else {
                    budget
                }
            };
        let left_probe_budget =
            compute_budget(self.probes_at_start, &window.stats(), in_flight_left);
        let right_probe_budget = self.pairs.as_ref().map_or(0, |p| {
            compute_budget(
                self.right_probes_at_start,
                &p.right.window.stats(),
                in_flight_right,
            )
        });
        let effective_max_spawned = if head_blocking {
            self.hol_max_spawned
        } else {
            self.max_spawned
        };
        let hol_only = set_len >= self.max_spawned;
        let linked = Linked::of(
            self.ranges.as_ref(),
            self.pairs.as_ref().and_then(|p| p.progress.as_deref()),
        );
        let has_ready_child = if self.in_key_order {
            self.pending_children.last().is_some_and(|(index, _)| {
                if hol_only {
                    linked.within_reach(*index, cap)
                } else {
                    linked.within_reach(*index, DIFF_RANGES_AHEAD)
                }
            })
        } else {
            !self.pending_children.is_empty()
        };
        let can_steal_hol_at_cap = hol_only && head_blocking;
        if !(self.allow_split
            && !discovering
            && active < cap
            && set_len < effective_max_spawned
            && !has_ready_child
            && (self.held.is_some() || self.hints.is_empty() || can_steal_hol_at_cap))
        {
            return;
        }
        let idle = (cap - active).min(effective_max_spawned - set_len);
        let healthy = !window.is_throttled()
            && !window.is_backing_off()
            && self
                .pairs
                .as_ref()
                .is_none_or(|p| !p.right.window.is_throttled() && !p.right.window.is_backing_off());
        let deep_tail = healthy && active <= 32 && active.saturating_mul(8) < cap;
        let reach = |idx: usize| !hol_only || linked.within_reach(idx, cap);
        // Bilateral head-of-line precedence: when `merge_head` is blocking and
        // its right side is split-eligible while its left side is not (e.g.
        // left finished or short/blocked), split the head's right side FIRST so
        // distant left ranges cannot exhaust `free` slots and starve the head.
        let head_right_first = head_blocking
            && self.pairs.is_some()
            && head_id.is_some_and(|h| {
                reach(h)
                    && self.controls.get(&h).is_some_and(|c| {
                        !c.is_split_candidate_for(deep_tail, true)
                            && c.is_right_split_candidate_for(deep_tail, true)
                    })
            });
        let left_env = SplitProbeEnv {
            ctx: self.ctx,
            prefix: self.start_prefix,
            controls: &self.controls,
            idle_capacity: idle,
            policy: SplitProbePolicy {
                in_key_order: self.in_key_order,
                deep_tail,
                network_probe_budget: left_probe_budget,
                priority_head: head_id,
                head_blocking,
            },
            flat_high: &self.flat_high,
            split_tx: &self.split_tx,
        };
        let right_env = self.pairs.as_ref().map(|pairs| SplitProbeEnv {
            ctx: &pairs.right,
            prefix: &pairs.right_prefix,
            controls: &self.controls,
            idle_capacity: idle,
            policy: SplitProbePolicy {
                in_key_order: true,
                deep_tail,
                network_probe_budget: right_probe_budget,
                priority_head: head_id,
                head_blocking,
            },
            flat_high: &self.right_flat_high,
            split_tx: &self.split_tx,
        });
        if head_right_first && let Some(ref env) = right_env {
            maybe_start_split_probes_for(SplitSide::Right, env, reach, &mut self.probes);
        }
        maybe_start_split_probes_for(SplitSide::Left, &left_env, reach, &mut self.probes);
        if !head_right_first && let Some(ref env) = right_env {
            maybe_start_split_probes_for(SplitSide::Right, env, reach, &mut self.probes);
        }
    }

    fn handle_segment_join(
        &mut self,
        joined: Option<Result<SegmentOutcome, tokio::task::JoinError>>,
        split_rx: &mut SplitReceiver,
        late_active: bool,
        head_id: Option<usize>,
    ) {
        match joined {
            Some(Ok(outcome)) => {
                // Drain any split children emitted by the finishing segment
                // BEFORE marking it finished in `wal` or sealing `linked`,
                // so the child ranges are registered atomically first.
                self.drain_split_rx(split_rx);

                let control = self.controls.remove(&outcome.index);
                if !outcome.completed {
                    if let Some(control) = control {
                        self.unfinished.insert(outcome.index, control);
                    }
                } else {
                    self.starts.remove(&outcome.index);
                    if self.express_dir_tree_active {
                        self.register_express_subdirs(
                            outcome.index,
                            outcome.subdirs,
                            outcome.pages_sent,
                        );
                    } else if let Some(wal) = &self.wal
                        && !wal.is_non_resumable()
                    {
                        let sent = control.as_deref().and_then(SegmentControl::sent_cursor);
                        wal.finish_list_segment(outcome.index, sent);
                    }
                }
                if outcome.completed && outcome.from_hints {
                    self.hints.finish(outcome.index);
                }
                if self.in_key_order {
                    self.linked().seal(outcome.index);
                }
                // Event-driven work stealing: a slot just freed up, so steal from
                // the busiest active segment immediately without waiting for the timer.
                if outcome.completed && !self.ctx.is_quit() {
                    self.try_steal_work(late_active, head_id);
                }
            }
            Some(Err(e)) => match classify_join_failure(e.is_cancelled(), self.ctx.is_quit()) {
                JoinFailure::ShutdownCancel => {
                    info!("Segment task cancelled during shutdown");
                }
                JoinFailure::LostSegment => {
                    error!(
                        "Flat List S3 Task — {} — segment task failed to join, its key range is missing from the output: {:?}",
                        self.ctx.s3_bucket_name, e
                    );
                    self.ctx.g_state.inc_fatal_error();
                    self.ctx.g_state.quit();
                }
            },
            None => {}
        }
    }

    fn handle_discovery_event(
        &mut self,
        event: Discovered,
        split_rx: &mut SplitReceiver,
        head_id: Option<usize>,
    ) -> bool {
        let mut finished_discovery = false;
        let (bounds, exact_leaf_prefixes) = match event {
            Discovered::Round(bounds) => (bounds, false),
            Discovered::Done(batch) => {
                finished_discovery = true;
                // Re-snapshot probe counters after discovery finishes so
                // startup discovery probes (especially on >1 s WAN runs)
                // never drain the runtime split probe budget.
                self.probes_at_start = Some(self.ctx.window.stats().probes);
                if let Some(p) = self.pairs.as_ref() {
                    self.right_probes_at_start = Some(p.right.window.stats().probes);
                }
                (
                    batch.boundaries,
                    batch.exact_leaf_prefixes && self.split_count == 0,
                )
            }
        };
        // First drain any already-queued runtime splits into `pending_children`
        // so discovery boundaries can cut both running segments and queued
        // children in a single FIFO order.
        self.drain_split_rx(split_rx);
        let exact_leaf_prefixes = exact_leaf_prefixes && self.split_count == 0;
        // Send discovery cuts into the single FIFO `split_tx` channel under each
        // segment's `shaping` lock, then drain `split_rx` so discovery cuts
        // NEVER leapfrog earlier runtime splits in `SegmentOrder` or WAL.
        hand_over(
            &bounds,
            exact_leaf_prefixes,
            &self.controls,
            &mut self.pending_children,
            self.allow_split,
            &self.split_tx,
        );
        self.drain_split_rx(split_rx);
        if finished_discovery && !self.ctx.is_quit() {
            self.try_steal_work(false, head_id);
        }
        finished_discovery
    }

    fn handle_split_batch(&mut self, first: SplitRange, split_rx: &mut SplitReceiver) {
        let mut batch = vec![first];
        while let Ok(more) = split_rx.try_recv() {
            batch.push(more);
        }
        for r in &batch {
            self.split_count += 1;
            info!(
                "Segment split: new child segment from '{}' to '{}'",
                r.order_key(),
                r.range.end.as_deref().unwrap_or("<end>"),
            );
        }
        self.link_children_batch(batch);
    }

    async fn abort_and_finalize(mut self, completed_normally: bool, split_rx: &mut SplitReceiver) {
        if !completed_normally && self.ctx.is_quit() {
            self.set.abort_all();
            let mut finished_on_abort: Vec<(usize, Option<String>)> = Vec::new();
            let mut express_finished_on_abort: Vec<(usize, usize, Vec<String>)> = Vec::new();
            while let Some(joined) = self.set.join_next().await {
                if let Ok(outcome) = joined
                    && outcome.completed
                {
                    let control = self.controls.remove(&outcome.index);
                    self.starts.remove(&outcome.index);
                    if self.express_dir_tree_active {
                        express_finished_on_abort.push((
                            outcome.index,
                            outcome.pages_sent,
                            outcome.subdirs,
                        ));
                    } else if self.wal.as_ref().is_some_and(|w| !w.is_non_resumable()) {
                        let sent = control.as_deref().and_then(SegmentControl::sent_cursor);
                        finished_on_abort.push((outcome.index, sent));
                    }
                }
            }
            self.probes.shutdown().await;
            let mut abort_children = Vec::new();
            while let Ok(range) = split_rx.try_recv() {
                abort_children.push(range);
            }
            if !self.in_key_order {
                self.link_children_batch(abort_children);
            }
            if self.express_dir_tree_active {
                for (parent_index, pages_sent, subdirs) in express_finished_on_abort {
                    self.register_express_subdirs(parent_index, subdirs, pages_sent);
                }
            } else if let Some(wal) = &self.wal
                && !wal.is_non_resumable()
            {
                for (index, sent) in finished_on_abort {
                    wal.finish_list_segment(index, sent);
                }
            }
            if let Some(pair) = self.held.take() {
                self.remaining_held.push(pair);
            }
            info!("Flat List S3 Task — {} — aborted", self.ctx.s3_bucket_name);
        }

        self.probes.abort_all();
        self.controls.extend(self.unfinished);
        let mut unstarted: Vec<SplitRange> =
            self.pending_children.into_iter().map(|(_, r)| r).collect();
        unstarted.extend(self.remaining_held.into_iter().map(|pair| SplitRange {
            range: pair.range,
            resume_start: None,
            parent: pair.index,
            from_discovery: false,
        }));
        let non_resumable_express =
            self.ctx.s3_client.is_s3_express() && !self.express_dir_tree_active;
        if non_resumable_express && !completed_normally {
            *self.ctx.resume_progress.lock().unwrap() = None;
        } else {
            *self.ctx.resume_progress.lock().unwrap() = Some(resume_progress(
                &self.controls,
                &self.starts,
                unstarted,
                &mut self.hints,
            ));
        }
        info!("Flat List S3 Task — {} — quit", self.ctx.s3_bucket_name);
    }
}

async fn flat_reactor_task(
    ctx: &S3TaskContext,
    start_prefix: &str,
    flat_concurrency: usize,
    hints: KeySpaceHints,
    mut late: Option<LateBoundaries>,
    mode: ReactorMode,
) {
    let (pairs, ranges, mut merge_head, wal) = match mode {
        ReactorMode::List { wal } => (None, None, None, wal),
        ReactorMode::Diff {
            pairs,
            ranges,
            merge_head,
        } => (Some(Arc::new(*pairs)), Some(ranges), merge_head, None),
    };
    // However the reactor ends, a merge waiting on this side is released.
    // Startup discovery still running (`late`) is dropped with the reactor:
    // a listing that finishes first does not wait for it.
    let ranges_for_seal = ranges.clone();
    let _seal_ranges = ranges_for_seal.as_deref().map(SealOnDrop);
    ctx.start();

    if let Some(wal) = &wal {
        wal.init_list_hints(hints.iter_remaining().map(|p| (p.index, p.range.clone())));
    }

    info!("Flat List S3 Task — {} — started", ctx.s3_bucket_name);
    tokio::task::yield_now().await;

    let in_key_order = ranges.is_some();
    let max_spawned = if in_key_order {
        flat_concurrency
            .saturating_mul(2)
            .clamp(1, DIFF_RANGES_AHEAD)
    } else {
        flat_concurrency.max(1)
    };
    let hol_max_spawned = if in_key_order {
        max_spawned
            .saturating_add(flat_concurrency)
            .min(DIFF_RANGES_AHEAD.saturating_mul(2))
    } else {
        max_spawned
    };
    let (split_tx, mut split_rx) = split_channel(SPLIT_QUEUE_SOFT_CAP);
    let next_child_index = hints.index_end();
    let mut express_seen_dirs = HashSet::new();
    if ctx.express_dir_tree {
        for p in hints.iter_remaining() {
            express_seen_dirs.insert(
                p.range
                    .prefix
                    .as_deref()
                    .unwrap_or(start_prefix)
                    .to_string(),
            );
        }
    }
    let mut state = ReactorState {
        ctx,
        start_prefix,
        flat_concurrency,
        pairs,
        ranges,
        wal,
        express_dir_tree_active: ctx.express_dir_tree,
        express_seen_dirs,
        express_seeds: HashMap::new(),
        // A --delimiter run is never split: a page's CommonPrefixes are not
        // range-bounded, so a split parent would keep paging past its cut.
        allow_split: ctx.delimiter.as_deref().unwrap_or("").is_empty()
            && !ctx.s3_client.is_s3_express(),
        in_key_order,
        max_spawned,
        hol_max_spawned,
        discovery_gate: tokio::time::Instant::now() + DISCOVERY_SPLIT_GATE,
        hints,
        held: None,
        split_tx,
        set: tokio::task::JoinSet::new(),
        controls: HashMap::new(),
        starts: HashMap::new(),
        unfinished: HashMap::new(),
        pending_children: Vec::new(),
        next_child_index,
        split_count: 0,
        flat_high: Arc::new(Mutex::new(None)),
        right_flat_high: Arc::new(Mutex::new(None)),
        probes_at_start: None,
        right_probes_at_start: None,
        probes: tokio::task::JoinSet::new(),
        remaining_held: Vec::new(),
        split_wake: SplitWake::default(),
        last_heartbeat: tokio::time::Instant::now(),
    };

    let single_root_hint = {
        let mut it = state.hints.iter_remaining();
        match (it.next(), it.next()) {
            (Some(p), None) => {
                p.range.start_after.is_empty()
                    && p.range.end.is_none()
                    && p.range.prefix.as_deref().unwrap_or("") == start_prefix
            }
            _ => false,
        }
    };
    if state.express_dir_tree_active
        && !state.in_key_order
        && single_root_hint
        && state.wal.as_ref().is_none_or(|w| !w.has_prior_parts())
        && !ctx.is_quit()
    {
        state.run_express_density_gate().await;
    }

    let check_every = if in_key_order {
        SPLIT_CHECK_INTERVAL_MS / 4
    } else {
        SPLIT_CHECK_INTERVAL_MS
    };
    let mut split_check = tokio::time::interval(Duration::from_millis(check_every));
    split_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let window = &ctx.window;

    let mut completed_normally = false;
    loop {
        let spawn_cap = state.spawn_cap();
        state.spawn_pending_segments(spawn_cap);
        while state.probes.try_join_next().is_some() {}

        // Drain children queued before `join_next` could race ahead.
        if state.drain_split_rx(&mut split_rx) && !ctx.is_quit() {
            continue;
        }
        if ctx.is_quit() {
            break;
        }
        if state.set.is_empty()
            && state.pending_children.is_empty()
            && state.held.is_none()
            && state.hints.is_empty()
        {
            completed_normally = true;
            ctx.complete();
            if let Some(pairs) = &state.pairs {
                pairs.right.complete();
            }
            info!("Flat List S3 Task — {} — completed", ctx.s3_bucket_name);
            break;
        }

        let has_queued =
            !state.pending_children.is_empty() || !state.hints.is_empty() || state.held.is_some();
        if has_queued
            && !ctx.is_quit()
            && state.set.len() < state.hol_max_spawned
            && state.spawn_cap() > spawn_cap
        {
            continue;
        }

        let wake = WakeOn::new(
            state.set.len(),
            state.held.is_some(),
            state.pending_children.len(),
        );
        let active_now = state.busy();
        let idle_for_wake = state.allow_split
            && late.is_none()
            && active_now < spawn_cap
            && state.set.len() < state.hol_max_spawned
            && (state.held.is_some()
                || state.hints.is_empty()
                || (state.set.len() >= state.max_spawned && active_now < state.set.len()));
        let blocking_head = if idle_for_wake && state.in_key_order && active_now < state.set.len() {
            merge_head.as_ref().map(|h| *h.borrow())
        } else {
            None
        };
        state.split_wake.set_state(idle_for_wake, blocking_head);

        let has_pairs = state.pairs.is_some();
        let split_wake = state.split_wake.clone();
        tokio::select! {
            _ = window.limit_grew(), if has_queued && !ctx.is_quit() => {},
            _ = async {
                match state.pairs.as_ref() {
                    Some(p) => p.right.window.limit_grew().await,
                    None => std::future::pending().await,
                }
            }, if has_queued && has_pairs && !ctx.is_quit() => {},
            joined = state.set.join_next(), if wake.join => {
                let head_id = merge_head.as_ref().map(|h| *h.borrow());
                state.handle_segment_join(joined, &mut split_rx, late.is_some(), head_id);
            },
            child = split_rx.recv() => {
                if let Some(range) = child {
                    state.handle_split_batch(range, &mut split_rx);
                }
            },
            changed = async {
                match merge_head.as_mut() {
                    Some(head) => head.changed().await,
                    None => std::future::pending().await,
                }
            }, if wake.merge || (state.allow_split && late.is_none() && merge_head.is_some()) => {
                if changed.is_err() {
                    merge_head = None;
                } else if !ctx.is_quit() && state.allow_split && late.is_none() {
                    let head_id = merge_head.as_ref().map(|h| *h.borrow());
                    state.try_steal_work(false, head_id);
                }
            },
            _ = split_wake.notified(), if state.allow_split && late.is_none() => {
                if !ctx.is_quit() {
                    let head_id = merge_head.as_ref().map(|h| *h.borrow());
                    state.try_steal_work(false, head_id);
                }
            },
            event = async {
                match late.as_mut() {
                    Some(discovery) => discovery.next().await,
                    None => std::future::pending().await,
                }
            }, if late.is_some() => {
                let head_id = merge_head.as_ref().map(|h| *h.borrow());
                if state.handle_discovery_event(event, &mut split_rx, head_id) {
                    late = None;
                }
            },
            _ = ctx.g_state.quit_signalled(), if wake.quit => {}
            _ = split_check.tick() => {
                if state.last_heartbeat.elapsed().as_secs() >= core::DEFAULT_TASK_HEARTBEAT_INTERVAL_SECS {
                    info!(
                        "Flat List S3 Task — {} — heartbeat, {} segments in-flight, {} done, {} remaining, {} runtime splits",
                        ctx.s3_bucket_name,
                        state.set.len(),
                        state.hints.done_count(),
                        state.hints.len(),
                        state.split_count,
                    );
                    state.last_heartbeat = tokio::time::Instant::now();
                }
                if !ctx.is_quit() {
                    let head_id = merge_head.as_ref().map(|h| *h.borrow());
                    state.try_steal_work(late.is_some(), head_id);
                }
            },
        }

        if ctx.is_quit() {
            break;
        }
    }

    state
        .abort_and_finalize(completed_normally, &mut split_rx)
        .await;
}

/// The key order a range-aligned diff links its ranges in (none in list
/// mode).
/// Each range's start is recorded as it is linked, for a resume.
struct Linked<'a>(
    Option<&'a crate::data_map::RangeOrder>,
    Option<&'a crate::data_map::DiffProgress>,
);

impl<'a> Linked<'a> {
    fn of(
        ranges: Option<&'a Arc<crate::data_map::RangeOrder>>,
        progress: Option<&'a crate::data_map::DiffProgress>,
    ) -> Self {
        Linked(ranges.map(|o| o.as_ref()), progress)
    }

    fn insert_after(&self, parent: usize, child: usize, start: &str) {
        if let Some(progress) = self.1 {
            progress.record_start(child, start);
        }
        if let Some(order) = self.0 {
            order.insert_after(parent, child);
        }
    }

    fn seal(&self, index: usize) {
        if let Some(order) = self.0 {
            order.seal(index);
        }
    }

    fn within_reach(&self, index: usize, n: usize) -> bool {
        self.0.is_none_or(|order| order.within_reach(index, n))
    }
}

/// One range of a range-aligned diff, as the reactor starts it.
struct RangeTask {
    index: usize,
    from_hints: bool,
    /// Where the range starts, as a left key and as a right key.
    start: String,
    right_start: String,
    left_prefix: String,
    /// The left side's control (the reactor's), cut with `twin`.
    control: Arc<SegmentControl>,
    twin: Arc<SegmentControl>,
    left_bound: Arc<core::LiveUpperBound>,
    right_bound: Arc<core::LiveUpperBound>,
    /// The range's channel in the writer's key order.
    out: tokio::sync::mpsc::UnboundedSender<crate::core::DiffColumnBatch>,
}

/// List one diff range on both sides and merge it. Each side's chain owns
/// its context, so its half of the range reads as ended (its sender
/// dropped) as soon as it finishes. A merge that fails stops the run before
/// its halves' channels close, so their chains stop on the quit instead of
/// retrying a closed channel.
async fn run_range(
    mut left_ctx: S3TaskContext,
    pairs: Arc<Pairs>,
    ranges: Arc<crate::data_map::RangeOrder>,
    task: RangeTask,
) -> SegmentOutcome {
    let RangeTask {
        index,
        from_hints,
        start,
        right_start,
        left_prefix,
        control,
        twin,
        left_bound,
        right_bound,
        out,
    } = task;
    let (side_tracker, _side_guard) = pairs.side_budget.tracker(index);
    let (left_tx, left_rx) = tokio::sync::mpsc::channel(DIFF_RANGE_SIDE_CAP);
    let (right_tx, right_rx) = tokio::sync::mpsc::channel(DIFF_RANGE_SIDE_CAP);
    left_ctx.data_map_channel = left_tx;
    left_ctx.side_budget = Some(side_tracker.clone());
    let mut right_ctx = pairs.right.clone();
    right_ctx.data_map_channel = right_tx;
    right_ctx.side_budget = Some(side_tracker.clone());
    let g_state = left_ctx.g_state.clone();
    let waiting = {
        let control = Arc::clone(&control);
        Arc::new(move |w: bool| control.set_waiting(w)) as Arc<dyn Fn(bool) + Send + Sync>
    };
    let fallback_src = if !start.is_empty() {
        start.as_str()
    } else {
        control.scoped_prefix().unwrap_or("")
    };
    let fallback_key = fallback_src
        .get(pairs.strip.0..)
        .unwrap_or(fallback_src)
        .to_string();
    let mut out =
        crate::data_map::RangeOut::new(ranges, index, out, waiting).with_fallback_key(fallback_key);
    let same_prefix = left_prefix == pairs.right_prefix;
    let left = async {
        let ctx = left_ctx;
        let (end, end_excl) = control.current_end_spec();
        let interval = core::KeyInterval::new(
            start.clone(),
            end,
            control.scoped_prefix().map(str::to_string),
            end_excl,
        );
        if !ctx.s3_client.is_s3_express() && pairs.side_bounds.left.interval_is_empty(&interval) {
            control.mark_finished();
            return true;
        }
        flat_list_run_to_complete(SegmentRunSpec {
            ctx: &ctx,
            segment_index: index,
            prefix: &left_prefix,
            start: &start,
            control: &control,
            express_dir_tree: false,
            express_seed: None,
            side_bounds: Some(pairs.side_bounds.left.as_ref()),
        })
        .await
        .completed
    };
    let right = async {
        let ctx = right_ctx;
        let (end, end_excl) = twin.current_end_spec();
        let interval = core::KeyInterval::new(
            right_start.clone(),
            end,
            twin.scoped_prefix().map(str::to_string),
            end_excl,
        );
        if !ctx.s3_client.is_s3_express() && pairs.side_bounds.right.interval_is_empty(&interval) {
            twin.mark_finished();
            return true;
        }
        flat_list_run_to_complete(SegmentRunSpec {
            ctx: &ctx,
            segment_index: index,
            prefix: &pairs.right_prefix,
            start: &right_start,
            control: &twin,
            express_dir_tree: false,
            express_seed: None,
            side_bounds: Some(pairs.side_bounds.right.as_ref()),
        })
        .await
        .completed
    };
    let aborted = {
        let g_state = g_state.clone();
        move || g_state.is_quit()
    };
    let failed = {
        let g_state = g_state.clone();
        move |e: &str| {
            if g_state.is_quit() {
                return;
            }
            if e.contains(crate::data_map::DIFF_ORDER_VIOLATION) {
                g_state
                    .record_fatal_kind(crate::error::ErrorKind::InconsistentListing, e.to_string());
            } else {
                g_state.inc_fatal_error();
            }
            g_state.quit();
        }
    };
    let merge = crate::data_map::merge_range(
        left_rx,
        right_rx,
        crate::data_map::MergeRangeSpec {
            strip: pairs.strip,
            same_prefix,
            compare: pairs.compare,
            side_budget: Some(side_tracker),
            left_bound: Some(left_bound),
            right_bound: Some(right_bound),
        },
        &mut out,
        &aborted,
        &failed,
    );
    let (left_done, right_done, merged) = tokio::join!(left, right, merge);
    let completed = match merged {
        Ok(tally) if left_done && right_done => {
            pairs.tally.lock().unwrap().add(&tally);
            // Recorded while `out` is still open: the writer moves past the
            // range only once it sees the channel closed.
            if let Some(progress) = &pairs.progress {
                progress.completed(index);
            }
            true
        }
        _ => false,
    };
    drop(out);
    SegmentOutcome {
        index,
        completed,
        from_hints,
        pages_sent: 0,
        subdirs: Vec::new(),
    }
}

/// Which events wake one turn of the reactor's `select!` (besides split
/// children, startup discovery and the tick, which always do).
#[derive(Debug, PartialEq, Eq)]
struct WakeOn {
    /// A segment task finishing: only while one runs. On an empty set
    /// `join_next` is ready at once with `None`, and the loop would spin.
    join: bool,
    /// The merge moving on: what lets a held static segment, or a split
    /// child past the merge's reach, start.
    merge: bool,
    /// The quit signal: with no segment running, nothing else reports it.
    quit: bool,
}

impl WakeOn {
    fn new(running: usize, held: bool, pending_children: usize) -> Self {
        Self {
            join: running > 0,
            merge: held || pending_children > 0,
            quit: true,
        }
    }
}

/// The waiting split child to start next. A diff merges each side in key
/// order, so it starts the lowest: `pending` is maintained sorted descending
/// by `start` in diff mode, so the lowest-start child sits at the back and is
/// checked/popped in O(1) time. A listing starts the latest split's first
/// child (the straggler just cut).
fn next_child(
    pending: &mut Vec<(usize, SplitRange)>,
    in_key_order: bool,
    admit: impl Fn(usize) -> bool,
) -> Option<(usize, SplitRange)> {
    if !in_key_order {
        return pending.pop();
    }
    let last = pending.last()?;
    admit(last.0).then(|| pending.pop().expect("non-empty pending_children"))
}

/// Startup boundaries become cuts of whatever is running (at first the one
/// segment started at the beginning of the range; later batches cut the
/// segments earlier batches made) AND any queued `pending_children` (such as
/// tail segments waiting behind `-c N`). Accepted at once, as runtime cuts
/// are: a segment waiting on a slow first page hands the rest of its range
/// over now (its page in flight is trimmed at its new end). A boundary
/// already cut, or outside every running or pending segment, changes nothing.
fn hand_over(
    bounds: &[String],
    exact_leaf_prefixes: bool,
    controls: &HashMap<usize, Arc<SegmentControl>>,
    pending_children: &mut [(usize, SplitRange)],
    allow_split: bool,
    split_tx: &SplitSender,
) {
    let mut cut_running = 0usize;
    let mut cut_pending = 0usize;
    if allow_split && !bounds.is_empty() {
        let leaf_scope = exact_leaf_prefixes && controls.len() == 1 && pending_children.is_empty();
        for (index, control) in controls {
            if control.apply_cuts_now_into(*index, bounds, leaf_scope, split_tx) > 0 {
                cut_running += 1;
            }
        }
        for (child_id, child) in pending_children.iter_mut() {
            if child.range.prefix.is_some() {
                continue;
            }
            let mut cuts: Vec<String> = bounds
                .iter()
                .filter(|b| {
                    b.as_str() > child.range.start_after.as_str()
                        && child.range.upper_bound().strictly_above(b)
                })
                .cloned()
                .collect();
            if cuts.is_empty() {
                continue;
            }
            cuts.sort();
            cuts.dedup();
            let old_end = child.range.end.replace(cuts[0].clone());
            let old_end_exclusive = std::mem::replace(&mut child.range.end_exclusive, false);
            let last_idx = cuts.len() - 1;
            // Emit sub-children in descending start order so each
            // `linked.insert_after(child_id, new_id, &start)` leaves the
            // chain in exact key order, matching `apply_cuts_locked`.
            for i in (0..cuts.len()).rev() {
                let end = cuts.get(i + 1).cloned().or_else(|| old_end.clone());
                let _ = split_tx.send(SplitRange {
                    range: core::KeyInterval::new(
                        cuts[i].clone(),
                        end,
                        None,
                        i == last_idx && old_end_exclusive,
                    ),
                    resume_start: None,
                    parent: *child_id,
                    from_discovery: true,
                });
            }
            cut_pending += 1;
        }
    }
    info!(
        "Startup discovery: {} boundaries handed to {} running and {} pending segment(s)",
        bounds.len(),
        cut_running,
        cut_pending
    );
}

/// The key ranges an exiting reactor leaves unwritten: in-flight or
/// unfinished segments from their last sent key, split children not yet
/// started, and hint segments never started. Empty when the listing finished.
fn resume_progress(
    controls: &HashMap<usize, Arc<SegmentControl>>,
    starts: &HashMap<usize, String>,
    pending_children: Vec<SplitRange>,
    hints: &mut core::KeySpaceHints,
) -> crate::checkpoint::ResumeProgress {
    let mut remaining = Vec::new();
    let mut indices: Vec<usize> = controls.keys().copied().collect();
    indices.sort_unstable();
    for index in indices {
        let control = &controls[&index];
        let sent = control.sent_cursor();
        let start_after = sent.unwrap_or_else(|| starts.get(&index).cloned().unwrap_or_default());
        let (end, end_exclusive) = control.current_end_spec();
        let interval = core::KeyInterval::new(
            String::new(),
            end,
            control.scoped_prefix().map(str::to_string),
            end_exclusive,
        );
        if let Some(rem) = interval.advance_after(start_after) {
            remaining.push(rem);
        }
    }
    remaining.extend(pending_children.into_iter().map(|c| c.range));
    while let Some(pair) = hints.next() {
        remaining.push(pair.range);
    }
    remaining.sort_by(|a, b| a.order_key().cmp(b.order_key()));
    crate::checkpoint::ResumeProgress { remaining }
}

/// Parent directory prefix of a non-directory key (everything up to and
/// including the last `/`, or `""` at the bucket root).
fn parent_dir(key: &str) -> &str {
    match key.rfind('/') {
        Some(pos) => &key[..=pos],
        None => "",
    }
}

/// Given already-adopted sorted boundaries `base` and new sorted boundaries
/// `incoming` (e.g. from the second side of a diff), return the subset of
/// `incoming` worth adding:
/// - Exact duplicates of `base` are dropped.
/// - Structural `CommonPrefix` boundaries (ending with `/`) are always kept.
/// - Non-directory flat cuts are kept whenever `base` has fewer than 2 flat
///   cuts in the same directory, OR whenever `incoming` places `>= 2` cuts
///   inside a single `base` gap (meaning the second side is genuinely denser
///   or extends well beyond `base` there).
/// - A single shifted flat cut from `incoming` falling into a gap of a
///   directory that `base` already partitioned (`>= 2` flat cuts) is dropped,
///   preventing near-identical left/right flat cuts from creating 2x segments
///   with tiny sliver ranges.
pub(crate) fn filter_non_redundant_boundaries(base: &[String], incoming: &[String]) -> Vec<String> {
    if base.is_empty() {
        return incoming.to_vec();
    }
    // Count existing non-directory flat cuts per parent directory in `base`.
    let mut flat_counts: HashMap<&str, usize> = HashMap::new();
    for b in base {
        if !b.ends_with('/') {
            *flat_counts.entry(parent_dir(b)).or_insert(0) += 1;
        }
    }
    // Group non-directory, non-duplicate incoming keys by `(base_gap_index, dir)`.
    let mut gap_counts: HashMap<(usize, &str), usize> = HashMap::new();
    for k in incoming {
        if k.ends_with('/') || base.binary_search(k).is_ok() {
            continue;
        }
        let gap = base.partition_point(|b| b.as_str() < k.as_str());
        *gap_counts.entry((gap, parent_dir(k))).or_insert(0) += 1;
    }
    let mut out = Vec::new();
    for k in incoming {
        if base.binary_search(k).is_ok() {
            continue;
        }
        if k.ends_with('/') {
            out.push(k.clone());
            continue;
        }
        let dir = parent_dir(k);
        let base_in_dir = flat_counts.get(dir).copied().unwrap_or(0);
        if base_in_dir < 2 {
            out.push(k.clone());
            continue;
        }
        let gap = base.partition_point(|b| b.as_str() < k.as_str());
        let incoming_in_gap = gap_counts.get(&(gap, dir)).copied().unwrap_or(0);
        if incoming_in_gap >= 2 {
            out.push(k.clone());
        }
    }
    out
}

#[cfg(test)]
#[path = "reactor_tests.rs"]
mod tests;
