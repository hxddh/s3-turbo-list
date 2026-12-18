//! The reactor: runs a listing's segments under the concurrency limit, fans
//! out with runtime splits, and (list mode) records the resume ranges on
//! exit. A diff runs the same reactor over ranges: each lists both sides
//! and merges them, its differing rows linked into a `RangeOrder` so the
//! writer reads them in key order.

use super::chain::flat_list_run_to_complete;
use super::split::{
    FlatHigh, KeyMap, SPLIT_CHECK_INTERVAL_MS, SegmentControl, SplitProbePolicy, SplitRange,
    SplitSender, SplitWake, maybe_start_right_split_probes, maybe_start_split_probes,
};
use super::{JoinFailure, classify_join_failure};
use crate::core;
use crate::core::{KeySpaceHints, S3TaskContext};
use crate::segment_order::SealOnDrop;
use log::{error, info};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SegmentOutcome {
    index: usize,
    completed: bool,
    /// An original hint segment (counted in the heartbeat's done/remaining),
    /// not a runtime-split child.
    from_hints: bool,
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

/// Startup boundaries still being discovered while the listing runs. Each
/// round of discovery hands what it found so far to `early` (the root
/// probe's CommonPrefixes arrive a round trip in, long before the flat runs
/// under them are cut); `done` resolves to all of them. Every batch becomes
/// cuts of the running segments as it arrives.
pub struct LateBoundaries {
    early: tokio::sync::mpsc::UnboundedReceiver<Vec<String>>,
    done: std::pin::Pin<Box<dyn std::future::Future<Output = DiscoveryBatch> + Send>>,
}

/// Where a discovery hands its batches (see `LateBoundaries`).
pub type EarlyBoundaries = tokio::sync::mpsc::UnboundedSender<Vec<String>>;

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

    /// The boundaries of both sides of a diff as left keys: a diff range is
    /// cut wherever either side has structure (a prefix only one side holds
    /// is cut all the same), while redundant shifted flat cuts from the second
    /// side inside intervals already partitioned by the first are suppressed
    /// so near-identical flat runs do not split into tiny sliver segments.
    /// The right side's boundaries outside its prefix are dropped.
    #[cfg(test)]
    pub fn merged(mut left: LateBoundaries, mut right: LateBoundaries, keys: KeyMap) -> Self {
        Self::new(move |early| async move {
            let to_left = |bounds: Vec<String>| -> Vec<String> {
                let mut mapped: Vec<String> = bounds
                    .iter()
                    .filter(|k| keys.holds_right(k))
                    .map(|k| keys.to_left(k))
                    .collect();
                mapped.sort();
                mapped.dedup();
                mapped
            };
            let mut emitted: Vec<String> = Vec::new();
            let mut left_seen: Vec<String> = Vec::new();
            let mut right_seen: Vec<String> = Vec::new();
            let mut absorb = |from_left: bool, incoming: Vec<String>, send_early: bool| {
                let mut sorted = incoming;
                sorted.sort();
                sorted.dedup();
                // Suppress redundant shifted flat cuts ONLY against the *other*
                // side's boundaries — never against earlier discovery rounds of
                // the same side (which refine their own Round-1 gaps).
                let other_side = if from_left { &right_seen } else { &left_seen };
                let filtered = filter_non_redundant_boundaries(other_side, &sorted);
                let added: Vec<String> = filtered
                    .into_iter()
                    .filter(|k| emitted.binary_search(k).is_err())
                    .collect();
                if !added.is_empty() {
                    if send_early {
                        let _ = early.send(added.clone());
                    }
                    let own_side = if from_left {
                        &mut left_seen
                    } else {
                        &mut right_seen
                    };
                    own_side.extend(added.iter().cloned());
                    own_side.sort();
                    own_side.dedup();
                    emitted.extend(added);
                    emitted.sort();
                    emitted.dedup();
                }
            };
            let (mut left_done, mut right_done) = (false, false);
            while !left_done || !right_done {
                tokio::select! {
                    event = left.next(), if !left_done => match event {
                        Discovered::Round(bounds) => absorb(true, bounds, true),
                        Discovered::Done(batch) => {
                            absorb(true, batch.boundaries, !right_done);
                            left_done = true;
                        }
                    },
                    event = right.next(), if !right_done => match event {
                        Discovered::Round(bounds) => absorb(false, to_left(bounds), true),
                        Discovered::Done(batch) => {
                            absorb(false, to_left(batch.boundaries), !left_done);
                            right_done = true;
                        }
                    },
                }
            }
            DiscoveryBatch::boundaries(emitted)
        })
    }

    /// A discovery that sends its batches to the sender it is given and
    /// resolves to every boundary.
    pub fn new<F, Fut>(discovery: F) -> Self
    where
        F: FnOnce(EarlyBoundaries) -> Fut,
        Fut: std::future::Future<Output = DiscoveryBatch> + Send + 'static,
    {
        let (tx, early) = tokio::sync::mpsc::unbounded_channel();
        Self {
            early,
            done: Box::pin(discovery(tx)),
        }
    }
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
        None,
        late,
        None,
        wal,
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

/// The right side of a range-aligned diff (`diff_ranges_task`).
pub struct DiffRight {
    /// The right side's context: its client, window and bucket.
    pub ctx: S3TaskContext,
    pub prefix: String,
    pub compare: core::CompareMode,
    pub ranges: crate::data_map::DiffRanges,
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
    let pairs = Pairs {
        keys: KeyMap::new(left_prefix, &right.prefix),
        strip: (left_prefix.len(), right.prefix.len()),
        right: right.ctx,
        right_prefix: right.prefix,
        compare: right.compare,
        tally: right.ranges.tally,
        progress: right.ranges.progress,
    };
    pairs.right.start();
    let order = right.ranges.order;
    flat_reactor_task(
        ctx,
        left_prefix,
        concurrency.max(1),
        core::KeySpaceHints::from_ranges(&[crate::checkpoint::ResumeRange {
            start_after: start.to_string(),
            end: None,
            prefix: None,
            end_exclusive: false,
        }]),
        merge_head,
        late,
        Some((pairs, order)),
        None,
    )
    .await
}

/// Longest runtime splitting waits for startup discovery's boundaries.
const DISCOVERY_SPLIT_GATE: Duration = Duration::from_secs(1);

// ── Reactor: controls concurrency via JoinSet ──────────────

#[allow(clippy::too_many_arguments)]
async fn flat_reactor_task(
    ctx: &S3TaskContext,
    start_prefix: &str,
    flat_concurrency: usize,
    mut hints: KeySpaceHints,
    mut merge_head: Option<tokio::sync::watch::Receiver<usize>>,
    mut late: Option<LateBoundaries>,
    pairs: Option<(Pairs, Arc<crate::data_map::RangeOrder>)>,
    wal: Option<Arc<crate::checkpoint::WalCommitter>>,
) {
    let (pairs, ranges) = pairs.map_or((None, None), |(p, o)| (Some(Arc::new(p)), Some(o)));
    // However the reactor ends, a merge waiting on this side is released.
    // Startup discovery still running (`late`) is dropped with the reactor:
    // a listing that finishes first does not wait for it.
    let _seal_ranges = ranges.as_deref().map(SealOnDrop);
    // The reactor's segments are a range-aligned diff's ranges, linked in
    // the key order the writer reads their rows in.
    let linked = Linked::of(
        ranges.as_ref(),
        pairs.as_ref().and_then(|p| p.progress.as_deref()),
    );
    ctx.start();

    if let Some(wal) = &wal {
        wal.init_list_hints(hints.iter_remaining().map(|p| {
            (
                p.index,
                p.start.clone(),
                p.end.clone(),
                p.prefix.clone(),
                p.end_exclusive,
            )
        }));
    }

    info!("Flat List S3 Task — {} — started", ctx.s3_bucket_name);
    tokio::task::yield_now().await;

    // A --delimiter run is never split: a page's CommonPrefixes are not
    // range-bounded, so a split parent would keep paging past its cut,
    // re-listing the child's prefixes.
    let allow_split = ctx.delimiter.as_deref().unwrap_or("").is_empty();
    // A static segment held back until the merge catches up (diff).
    let mut held: Option<core::KeySpacePair> = None;

    let (split_tx, mut split_rx) = tokio::sync::mpsc::unbounded_channel::<SplitRange>();
    let mut set = tokio::task::JoinSet::new();
    let mut controls: HashMap<usize, Arc<SegmentControl>> = HashMap::new();
    // Where each in-flight segment started, for the resume ranges below.
    let mut starts: HashMap<usize, String> = HashMap::new();
    let mut unfinished: HashMap<usize, Arc<SegmentControl>> = HashMap::new();
    let mut completed_pieces = 0usize;
    // Split children not yet started, with the index each was given when it
    // was received (and, for a diff side, linked after its parent).
    let mut pending_children: Vec<(usize, SplitRange)> = Vec::new();
    // Children need indices no original segment uses: on a resume the set is
    // sparse, and a reused index would let a child's control replace its
    // namesake's in `controls` — then the split parent completes looking
    // unsplit and gets checkpointed while the child's range is still unlisted.
    let mut next_child_index = hints.index_end();
    let mut link_children_batch =
        |ranges: Vec<SplitRange>, pending: &mut Vec<(usize, SplitRange)>| {
            if ranges.is_empty() {
                return;
            }
            let mut wal_batch = if wal.is_some() {
                Vec::with_capacity(ranges.len())
            } else {
                Vec::new()
            };
            for range in ranges {
                let index = next_child_index;
                next_child_index += 1;
                linked.insert_after(range.parent, index, &range.start);
                if wal.is_some() {
                    wal_batch.push((
                        index,
                        range.parent,
                        range.start.clone(),
                        range.end.clone(),
                        range.scoped_prefix.clone(),
                        range.end_exclusive,
                    ));
                }
                pending.push((index, range));
            }
            if linked.is_some() && pending.len() > 1 {
                // Keep lowest-start child at the back for O(1) `next_child` pop
                // and O(1) reach check in diff mode.
                pending.sort_unstable_by(|a, b| b.1.start.cmp(&a.1.start).then(b.0.cmp(&a.0)));
            }
            if let Some(wal) = &wal {
                wal.link_list_children(&wal_batch);
            }
        };
    let mut split_count = 0usize;
    let flat_high: FlatHigh = Arc::new(Mutex::new(None));
    let right_flat_high: FlatHigh = Arc::new(Mutex::new(None));
    let window = &ctx.window;
    // Startup discovery is waited for (no runtime probes cut the same range
    // blind) at most this long; past it, runtime splitting starts anyway.
    let discovery_gate = tokio::time::Instant::now() + DISCOVERY_SPLIT_GATE;
    // Probe requests the window had seen when runtime splitting began: the
    // runtime probe budget counts from there (tracked per side for diffs).
    let mut probes_at_start: Option<u64> = None;
    let mut right_probes_at_start: Option<u64> = None;
    let mut last_heartbeat = tokio::time::Instant::now();
    // In-flight split probes. Each holds a context clone — and with it a
    // data-map sender — so a detached probe kept the output open, delaying
    // the end of the run (and Ctrl-C) by up to its request timeouts. They
    // are aborted when the reactor exits.
    let mut probes = tokio::task::JoinSet::new();
    let mut remaining_held: Vec<core::KeySpacePair> = Vec::new();
    // A diff checks four times as often: the range the writer waits on is
    // cut as soon as it is reached.
    let check_every = if linked.is_some() {
        SPLIT_CHECK_INTERVAL_MS / 4
    } else {
        SPLIT_CHECK_INTERVAL_MS
    };
    let mut split_check = tokio::time::interval(Duration::from_millis(check_every));
    split_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let split_wake = SplitWake::default();

    let in_key_order = linked.is_some();
    let busy = |set_len: usize, controls: &HashMap<usize, Arc<SegmentControl>>| {
        if in_key_order {
            set_len
                - controls
                    .values()
                    .filter(|c| c.is_waiting())
                    .count()
                    .min(set_len)
        } else {
            set_len
        }
    };
    let admit = |index: usize| linked.within_reach(index, DIFF_RANGES_AHEAD);

    // Cap total spawned diff range tasks to avoid bypassing an explicit `-c N`
    // while still giving waiting ranges modest headroom above active concurrency.
    let max_spawned = if in_key_order {
        flat_concurrency
            .saturating_mul(2)
            .clamp(1, DIFF_RANGES_AHEAD)
    } else {
        flat_concurrency.max(1)
    };
    // Bounded head-of-line headroom for diff mode: when ahead ranges park on
    // `DIFF_OUTPUT_BUDGET` and hit `max_spawned` while `busy < spawn_cap`, allow
    // splitting and spawning children strictly near `merge_head` so the blocking
    // head range never serializes at 1 page/RTT.
    let hol_max_spawned = if in_key_order {
        max_spawned
            .saturating_add(flat_concurrency)
            .min(DIFF_RANGES_AHEAD.saturating_mul(2))
    } else {
        max_spawned
    };

    let diff_combined_limit = |left: &crate::window::Window, right: &crate::window::Window| {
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
    };

    let mut completed_normally = false;
    loop {
        // Fill up to the active concurrency cap (bounded by both the adaptive
        // window limit and explicit `flat_concurrency`): split children first,
        // then hints. Nothing new starts once the run is asked to stop.
        let spawn_cap = match pairs.as_ref() {
            Some(p) => diff_combined_limit(window, &p.right.window)
                .min(flat_concurrency)
                .clamp(1, DIFF_RANGES_AHEAD),
            None => window.limit().min(flat_concurrency).max(1),
        };
        while busy(set.len(), &controls) < spawn_cap
            && set.len() < hol_max_spawned
            && !ctx.is_quit()
        {
            let hol_only =
                set.len() >= max_spawned || ranges.as_ref().is_some_and(|r| r.is_pressured());
            let child_admit = |idx: usize| {
                if hol_only {
                    linked.within_reach(idx, spawn_cap)
                } else {
                    admit(idx)
                }
            };
            let (index, start, end, scoped_prefix, end_exclusive, from_hints, from_discovery) =
                if let Some((index, child)) =
                    next_child(&mut pending_children, in_key_order, child_admit)
                {
                    (
                        index,
                        child.start,
                        child.end,
                        child.scoped_prefix,
                        child.end_exclusive,
                        false,
                        child.from_discovery,
                    )
                } else if !hol_only && let Some(pair) = held.take().or_else(|| hints.next()) {
                    if !admit(pair.index) {
                        held = Some(pair);
                        break;
                    }
                    (
                        pair.index,
                        pair.start,
                        pair.end,
                        pair.prefix,
                        pair.end_exclusive,
                        true,
                        false,
                    )
                } else {
                    break;
                };

            let task_ctx = ctx.clone();
            let latency_ms = ctx.window.latency_ms();
            let fresh = |end: Option<String>| {
                if from_hints || from_discovery {
                    SegmentControl::new_with_latency(end, latency_ms)
                } else {
                    SegmentControl::new_child(end)
                }
            };
            let mut range = None;
            let mut control = fresh(end.clone())
                .with_scoped_prefix(scoped_prefix.clone())
                .with_split_wake(split_wake.clone(), index)
                .with_end_exclusive(end_exclusive)
                .starting_at(&start);
            if let (Some(pairs), Some(ranges)) = (&pairs, &ranges) {
                if let Some(progress) = &pairs.progress {
                    progress.record_start(index, &start);
                }
                let Some(out) = ranges.take_sender(index) else {
                    error!("diff range {} has no channel", index);
                    ctx.g_state.inc_fatal_error();
                    ctx.g_state.quit();
                    break;
                };
                let right_start = pairs.keys.to_right(&start);
                let right_latency_ms = pairs.right.window.latency_ms();
                let twin_end = end.as_deref().map(|e| pairs.keys.to_right(e));
                let twin = Arc::new(
                    if from_hints || from_discovery {
                        SegmentControl::new_with_latency(twin_end, right_latency_ms)
                    } else {
                        SegmentControl::new_child(twin_end)
                    }
                    .with_split_wake(split_wake.clone(), index)
                    .starting_at(&right_start),
                );
                control = control.with_twin(Arc::clone(&twin), pairs.keys.clone());
                range = Some((out, twin, right_start));
            }
            let control = Arc::new(control);
            controls.insert(index, Arc::clone(&control));
            starts.insert(index, start.clone());
            if let Some(wal) = &wal {
                wal.start_list_segment(
                    index,
                    from_hints,
                    start.clone(),
                    end.clone(),
                    scoped_prefix,
                    end_exclusive,
                );
            }
            ctx.g_state.inc_segments_started();
            let start_prefix = start_prefix.to_string();

            if let (Some((out, twin, right_start)), Some(pairs), Some(ranges)) =
                (range, &pairs, &ranges)
            {
                set.spawn(run_range(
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
                        out,
                    },
                ));
                continue;
            }

            set.spawn(async move {
                let completed =
                    flat_list_run_to_complete(&task_ctx, index, &start_prefix, &start, &control)
                        .await;
                SegmentOutcome {
                    index,
                    completed,
                    from_hints,
                }
            });
        }

        while probes.try_join_next().is_some() {}

        // A segment that accepted a split sent its child range before it
        // finished; when `join_next` won the race below, that child is still
        // queued here. Leaving it there dropped its keys from the listing —
        // and from the resume ranges — while the run reported success.
        let mut drained_ranges = Vec::new();
        while let Ok(range) = split_rx.try_recv() {
            split_count += 1;
            drained_ranges.push(range);
        }
        let drained = !drained_ranges.is_empty();
        if drained {
            link_children_batch(drained_ranges, &mut pending_children);
            if !ctx.is_quit() {
                continue;
            }
        }

        if ctx.is_quit() {
            break;
        }

        if set.is_empty() && pending_children.is_empty() && held.is_none() && hints.is_empty() {
            completed_normally = true;
            ctx.complete();
            if let Some(pairs) = &pairs {
                pairs.right.complete();
            }
            info!("Flat List S3 Task — {} — completed", ctx.s3_bucket_name);
            break;
        }

        // Event-driven and timer-driven work stealing.
        let try_steal_work = |late_active: bool,
                              head_id: Option<usize>,
                              controls: &HashMap<usize, Arc<SegmentControl>>,
                              set_len: usize,
                              pending_children: &[(usize, SplitRange)],
                              held_present: bool,
                              hints_empty: bool,
                              probes_at_start: &mut Option<u64>,
                              right_probes_at_start: &mut Option<u64>,
                              probes: &mut tokio::task::JoinSet<()>| {
            // In a diff, an asymmetric pair (e.g. LAN vs WAN) needs the slower
            // side's latency-sized concurrency when neither side is throttled;
            // if either side throttles or is still recovering below its cap,
            // both respect the throttled floor.
            let cap = match pairs.as_ref() {
                Some(p) => diff_combined_limit(window, &p.right.window)
                    .min(flat_concurrency)
                    .min(DIFF_RANGES_AHEAD),
                None => window.limit().min(flat_concurrency),
            };
            let discovering = late_active && tokio::time::Instant::now() < discovery_gate;
            if !discovering && probes_at_start.is_none() {
                *probes_at_start = Some(window.stats().probes);
                if let Some(p) = pairs.as_ref() {
                    *right_probes_at_start = Some(p.right.window.stats().probes);
                }
            }
            let within_left_budget = probes_at_start.is_none_or(|start| {
                let stats = window.stats();
                stats.probes.saturating_sub(start)
                    <= (2 * cap as u64).max(64) + stats.list_requests / 8
            });
            let within_right_budget = pairs.as_ref().is_some_and(|p| {
                right_probes_at_start.is_none_or(|start| {
                    let stats = p.right.window.stats();
                    stats.probes.saturating_sub(start)
                        <= (2 * cap as u64).max(64) + stats.list_requests / 8
                })
            });
            let active = busy(set_len, controls);
            let waiting_count = if in_key_order {
                controls.values().filter(|c| c.is_waiting()).count()
            } else {
                0
            };
            let head_blocking = in_key_order && waiting_count > 0;
            let effective_max_spawned = if head_blocking {
                hol_max_spawned
            } else {
                max_spawned
            };
            let hol_only = set_len >= max_spawned;
            let has_ready_child = if in_key_order {
                pending_children.last().is_some_and(|(index, _)| {
                    if hol_only {
                        linked.within_reach(*index, cap)
                    } else {
                        admit(*index)
                    }
                })
            } else {
                !pending_children.is_empty()
            };
            let can_steal_hol_at_cap = hol_only && head_blocking;
            if allow_split
                && !discovering
                && active < cap
                && set_len < effective_max_spawned
                && !has_ready_child
                && (held_present || hints_empty || can_steal_hol_at_cap)
            {
                let idle = (cap - active).min(effective_max_spawned - set_len);
                let healthy = !window.is_throttled()
                    && !window.is_backing_off()
                    && pairs.as_ref().is_none_or(|p| {
                        !p.right.window.is_throttled() && !p.right.window.is_backing_off()
                    });
                let deep_tail = healthy && active <= 32 && active.saturating_mul(8) < cap;
                let reach = |idx: usize| !hol_only || linked.within_reach(idx, cap);
                // Bilateral head-of-line precedence: when `merge_head` is
                // blocking and its right side is split-eligible while its left
                // side is not (e.g. left finished or short/blocked), split the
                // head's right side FIRST so distant left ranges cannot exhaust
                // `free` slots and starve the blocking head.
                let head_right_first = head_blocking
                    && pairs.is_some()
                    && head_id.is_some_and(|h| {
                        reach(h)
                            && controls.get(&h).is_some_and(|c| {
                                !c.is_split_candidate_for(deep_tail, true)
                                    && c.is_right_split_candidate_for(deep_tail, true)
                            })
                    });
                let left_policy = SplitProbePolicy {
                    in_key_order,
                    deep_tail,
                    allow_network_probes: within_left_budget,
                    priority_head: head_id,
                    head_blocking,
                };
                if head_right_first && let Some(pairs) = pairs.as_ref() {
                    maybe_start_right_split_probes(
                        &pairs.right,
                        &pairs.right_prefix,
                        controls,
                        idle,
                        SplitProbePolicy {
                            in_key_order: true,
                            deep_tail,
                            allow_network_probes: within_right_budget,
                            priority_head: head_id,
                            head_blocking,
                        },
                        reach,
                        &right_flat_high,
                        &split_tx,
                        probes,
                    );
                }
                maybe_start_split_probes(
                    ctx,
                    start_prefix,
                    controls,
                    idle,
                    left_policy,
                    reach,
                    &flat_high,
                    &split_tx,
                    probes,
                );
                if !head_right_first && let Some(pairs) = pairs.as_ref() {
                    maybe_start_right_split_probes(
                        &pairs.right,
                        &pairs.right_prefix,
                        controls,
                        idle,
                        SplitProbePolicy {
                            in_key_order: true,
                            deep_tail,
                            allow_network_probes: within_right_budget,
                            priority_head: head_id,
                            head_blocking,
                        },
                        reach,
                        &right_flat_high,
                        &split_tx,
                        probes,
                    );
                }
            }
        };

        let has_queued = !pending_children.is_empty() || !hints.is_empty() || held.is_some();
        if has_queued && !ctx.is_quit() && set.len() < hol_max_spawned {
            let cur_cap = match pairs.as_ref() {
                Some(p) => diff_combined_limit(window, &p.right.window)
                    .min(flat_concurrency)
                    .clamp(1, DIFF_RANGES_AHEAD),
                None => window.limit().min(flat_concurrency).max(1),
            };
            if cur_cap > spawn_cap {
                continue;
            }
        }

        let wake = WakeOn::new(set.len(), held.is_some(), pending_children.len());
        let active_now = busy(set.len(), &controls);
        let idle_for_wake = allow_split
            && late.is_none()
            && active_now < spawn_cap
            && set.len() < hol_max_spawned
            && (held.is_some()
                || hints.is_empty()
                || (set.len() >= max_spawned && active_now < set.len()));
        let blocking_head = if idle_for_wake && in_key_order && active_now < set.len() {
            merge_head.as_ref().map(|h| *h.borrow())
        } else {
            None
        };
        split_wake.set_state(idle_for_wake, blocking_head);
        tokio::select! {
            _ = window.limit_grew(), if has_queued && !ctx.is_quit() => {},
            _ = async {
                match pairs.as_ref() {
                    Some(p) => p.right.window.limit_grew().await,
                    None => std::future::pending().await,
                }
            }, if has_queued && pairs.is_some() && !ctx.is_quit() => {},
            joined = set.join_next(), if wake.join => match joined {
                Some(Ok(outcome)) => {
                    // Drain any split children emitted by the finishing segment
                    // BEFORE marking it finished in `wal` or sealing `linked`,
                    // so the child ranges are registered atomically first.
                    let mut joined_children = Vec::new();
                    while let Ok(range) = split_rx.try_recv() {
                        split_count += 1;
                        joined_children.push(range);
                    }
                    link_children_batch(joined_children, &mut pending_children);

                    let control = controls.remove(&outcome.index);
                    if !outcome.completed {
                        if let Some(control) = control.clone() {
                            unfinished.insert(outcome.index, control);
                        }
                    } else {
                        completed_pieces += 1;
                        starts.remove(&outcome.index);
                        if let Some(wal) = &wal {
                            let sent = control.as_deref().and_then(SegmentControl::sent_cursor);
                            wal.finish_list_segment(outcome.index, sent);
                        }
                    }
                    if outcome.completed && outcome.from_hints {
                        hints.finish(outcome.index);
                    }
                    if linked.is_some() {
                        linked.seal(outcome.index);
                    }
                    // Event-driven work stealing: a slot just freed up, so steal from
                    // the busiest active segment immediately without waiting for the timer.
                    if outcome.completed && !ctx.is_quit() {
                        let head_id = merge_head.as_ref().map(|h| *h.borrow());
                        try_steal_work(
                            late.is_some(),
                            head_id,
                            &controls,
                            set.len(),
                            &pending_children,
                            held.is_some(),
                            hints.is_empty(),
                            &mut probes_at_start,
                            &mut right_probes_at_start,
                            &mut probes,
                        );
                    }
                }
                Some(Err(e)) => {
                    match classify_join_failure(e.is_cancelled(), ctx.is_quit()) {
                        JoinFailure::ShutdownCancel => {
                            info!("Segment task cancelled during shutdown");
                        }
                        JoinFailure::LostSegment => {
                            error!(
                                "Flat List S3 Task — {} — segment task failed to join, its key range is missing from the output: {:?}",
                                ctx.s3_bucket_name, e
                            );
                            ctx.g_state.inc_fatal_error();
                            ctx.g_state.quit();
                        }
                    }
                }
                None => {}
            },
            child = split_rx.recv() => {
                if let Some(range) = child {
                    let mut batch = vec![range];
                    while let Ok(more) = split_rx.try_recv() {
                        batch.push(more);
                    }
                    for r in &batch {
                        split_count += 1;
                        info!(
                            "Segment split: new child segment from '{}' to '{}'",
                            r.scoped_prefix.as_deref().unwrap_or(&r.start),
                            r.end.as_deref().unwrap_or("<end>"),
                        );
                    }
                    link_children_batch(batch, &mut pending_children);
                }
            },
            changed = async {
                match merge_head.as_mut() {
                    Some(head) => head.changed().await,
                    None => std::future::pending().await,
                }
            }, if wake.merge || (allow_split && late.is_none() && merge_head.is_some()) => {
                if changed.is_err() {
                    merge_head = None;
                } else if !ctx.is_quit() && allow_split && late.is_none() {
                    let head_id = merge_head.as_ref().map(|h| *h.borrow());
                    try_steal_work(
                        false,
                        head_id,
                        &controls,
                        set.len(),
                        &pending_children,
                        held.is_some(),
                        hints.is_empty(),
                        &mut probes_at_start,
                        &mut right_probes_at_start,
                        &mut probes,
                    );
                }
            },
            _ = split_wake.notified(), if allow_split && late.is_none() => {
                if !ctx.is_quit() {
                    let head_id = merge_head.as_ref().map(|h| *h.borrow());
                    try_steal_work(
                        false,
                        head_id,
                        &controls,
                        set.len(),
                        &pending_children,
                        held.is_some(),
                        hints.is_empty(),
                        &mut probes_at_start,
                        &mut right_probes_at_start,
                        &mut probes,
                    );
                }
            },
            event = async {
                match late.as_mut() {
                    Some(discovery) => discovery.next().await,
                    None => std::future::pending().await,
                }
            }, if late.is_some() => {
                let mut finished_discovery = false;
                let (bounds, exact_leaf_prefixes) = match event {
                    Discovered::Round(bounds) => (bounds, false),
                    Discovered::Done(batch) => {
                        late = None;
                        finished_discovery = true;
                        // Re-snapshot probe counters after discovery finishes so
                        // startup discovery probes (especially on >1 s WAN runs)
                        // never drain the runtime split probe budget.
                        probes_at_start = Some(window.stats().probes);
                        if let Some(p) = pairs.as_ref() {
                            right_probes_at_start = Some(p.right.window.stats().probes);
                        }
                        (
                            batch.boundaries,
                            batch.exact_leaf_prefixes && !in_key_order && split_count == 0,
                        )
                    }
                };
                // First drain any already-queued runtime splits into
                // `pending_children` so discovery boundaries can cut both
                // running segments and queued children in a single FIFO order.
                let mut pre_drained = Vec::new();
                while let Ok(range) = split_rx.try_recv() {
                    split_count += 1;
                    pre_drained.push(range);
                }
                link_children_batch(pre_drained, &mut pending_children);
                let exact_leaf_prefixes = exact_leaf_prefixes && split_count == 0;
                // Send discovery cuts into the single FIFO `split_tx` channel
                // under each segment's `shaping` lock, then drain `split_rx`
                // so discovery cuts NEVER leapfrog earlier runtime splits in
                // `SegmentOrder::insert_after` or `WalCommitter`.
                hand_over(
                    &bounds,
                    exact_leaf_prefixes,
                    &controls,
                    &mut pending_children,
                    allow_split,
                    &split_tx,
                );
                let mut drained = Vec::new();
                while let Ok(range) = split_rx.try_recv() {
                    split_count += 1;
                    drained.push(range);
                }
                link_children_batch(drained, &mut pending_children);
                // Discovery just finished: if slots are still idle, steal immediately.
                if finished_discovery && !ctx.is_quit() {
                    let head_id = merge_head.as_ref().map(|h| *h.borrow());
                    try_steal_work(
                        false,
                        head_id,
                        &controls,
                        set.len(),
                        &pending_children,
                        held.is_some(),
                        hints.is_empty(),
                        &mut probes_at_start,
                        &mut right_probes_at_start,
                        &mut probes,
                    );
                }
            },
            _ = ctx.g_state.quit_signalled(), if wake.quit => {}
            _ = split_check.tick() => {
                if last_heartbeat.elapsed().as_secs() >= core::DEFAULT_TASK_HEARTBEAT_INTERVAL_SECS {
                    info!(
                        "Flat List S3 Task — {} — heartbeat, {} segments in-flight, {} done, {} remaining, {} runtime splits",
                        ctx.s3_bucket_name,
                        set.len(),
                        hints.done_count(),
                        hints.len(),
                        split_count,
                    );
                    last_heartbeat = tokio::time::Instant::now();
                }
                if !ctx.is_quit() {
                    let head_id = merge_head.as_ref().map(|h| *h.borrow());
                    try_steal_work(
                        late.is_some(),
                        head_id,
                        &controls,
                        set.len(),
                        &pending_children,
                        held.is_some(),
                        hints.is_empty(),
                        &mut probes_at_start,
                        &mut right_probes_at_start,
                        &mut probes,
                    );
                }
            },
        }

        // Handle global quit.
        if ctx.is_quit() {
            break;
        }
    }

    if !completed_normally && ctx.is_quit() {
        set.abort_all();
        let mut finished_on_abort: Vec<(usize, Option<String>)> = Vec::new();
        while let Some(joined) = set.join_next().await {
            if let Ok(outcome) = joined
                && outcome.completed
            {
                let control = controls.remove(&outcome.index);
                starts.remove(&outcome.index);
                completed_pieces += 1;
                if wal.is_some() {
                    let sent = control.as_deref().and_then(SegmentControl::sent_cursor);
                    finished_on_abort.push((outcome.index, sent));
                }
            }
        }
        probes.shutdown().await;
        let mut abort_children = Vec::new();
        while let Ok(range) = split_rx.try_recv() {
            abort_children.push(range);
        }
        if !linked.is_some() {
            link_children_batch(abort_children, &mut pending_children);
        }
        if let Some(wal) = &wal {
            for (index, sent) in finished_on_abort {
                wal.finish_list_segment(index, sent);
            }
        }
        if let Some(pair) = held.take() {
            remaining_held.push(pair);
        }
        info!("Flat List S3 Task — {} — aborted", ctx.s3_bucket_name);
    }

    probes.abort_all();
    controls.extend(unfinished);
    let mut unstarted: Vec<SplitRange> = pending_children.into_iter().map(|(_, r)| r).collect();
    unstarted.extend(remaining_held.into_iter().map(|pair| SplitRange {
        start: pair.start,
        end: pair.end,
        scoped_prefix: pair.prefix,
        end_exclusive: pair.end_exclusive,
        parent: pair.index,
        from_discovery: false,
    }));
    *ctx.resume_progress.lock().unwrap() = Some(resume_progress(
        &controls,
        &starts,
        unstarted,
        &mut hints,
        completed_pieces,
    ));
    info!("Flat List S3 Task — {} — quit", ctx.s3_bucket_name);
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

    fn is_some(&self) -> bool {
        self.0.is_some()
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
        out,
    } = task;
    let (left_tx, left_rx) = tokio::sync::mpsc::channel(DIFF_RANGE_SIDE_CAP);
    let (right_tx, right_rx) = tokio::sync::mpsc::channel(DIFF_RANGE_SIDE_CAP);
    left_ctx.data_map_channel = left_tx;
    let mut right_ctx = pairs.right.clone();
    right_ctx.data_map_channel = right_tx;
    let g_state = left_ctx.g_state.clone();
    let waiting = {
        let control = Arc::clone(&control);
        Arc::new(move |w: bool| control.set_waiting(w)) as Arc<dyn Fn(bool) + Send + Sync>
    };
    let fallback_key = start.get(pairs.strip.0..).unwrap_or(&start).to_string();
    let mut out =
        crate::data_map::RangeOut::new(ranges, index, out, waiting).with_fallback_key(fallback_key);
    let same_prefix = left_prefix == pairs.right_prefix;
    let left = async {
        let ctx = left_ctx;
        flat_list_run_to_complete(&ctx, index, &left_prefix, &start, &control).await
    };
    let right = async {
        let ctx = right_ctx;
        flat_list_run_to_complete(&ctx, index, &pairs.right_prefix, &right_start, &twin).await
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
        pairs.strip,
        same_prefix,
        pairs.compare,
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

/// Whether a split child waits that may start now: it takes the idle slots
/// before any new split. A diff side's children past the merge's reach may
/// not start yet, and do not count.
#[cfg(test)]
fn children_to_start(pending: &[(usize, SplitRange)], admit: impl Fn(usize) -> bool) -> bool {
    pending.iter().any(|(index, _)| admit(*index))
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
            if child.scoped_prefix.is_some() {
                continue;
            }
            let mut cuts: Vec<String> = bounds
                .iter()
                .filter(|b| {
                    b.as_str() > child.start.as_str()
                        && child.end.as_deref().is_none_or(|e| b.as_str() < e)
                })
                .cloned()
                .collect();
            if cuts.is_empty() {
                continue;
            }
            cuts.sort();
            cuts.dedup();
            let old_end = child.end.replace(cuts[0].clone());
            let old_end_exclusive = child.end_exclusive;
            child.end_exclusive = false;
            let last_idx = cuts.len() - 1;
            // Emit sub-children in descending start order so each
            // `linked.insert_after(child_id, new_id, &start)` leaves the
            // chain in exact key order, matching `apply_cuts_locked`.
            for i in (0..cuts.len()).rev() {
                let end = if i + 1 < cuts.len() {
                    Some(cuts[i + 1].clone())
                } else {
                    old_end.clone()
                };
                let _ = split_tx.send(SplitRange {
                    start: cuts[i].clone(),
                    end,
                    scoped_prefix: None,
                    end_exclusive: i == last_idx && old_end_exclusive,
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
    completed_pieces: usize,
) -> crate::checkpoint::ResumeProgress {
    use crate::checkpoint::ResumeRange;
    let mut remaining = Vec::new();
    let mut ranges_with_progress = completed_pieces;
    let mut indices: Vec<usize> = controls.keys().copied().collect();
    indices.sort_unstable();
    for index in indices {
        let control = &controls[&index];
        let sent = control.sent_cursor();
        if sent.is_some() {
            ranges_with_progress += 1;
        }
        let start_after = sent.unwrap_or_else(|| starts.get(&index).cloned().unwrap_or_default());
        let (end, end_exclusive) = control.current_end_spec();
        // A segment whose last sent key reached its end has nothing left.
        if end
            .as_deref()
            .is_some_and(|end| start_after.as_str() >= end)
        {
            continue;
        }
        remaining.push(ResumeRange {
            start_after,
            end,
            prefix: control.scoped_prefix().map(str::to_string),
            end_exclusive,
        });
    }
    for child in pending_children {
        remaining.push(ResumeRange {
            start_after: child.start,
            end: child.end,
            prefix: child.scoped_prefix,
            end_exclusive: child.end_exclusive,
        });
    }
    while let Some(pair) = hints.next() {
        remaining.push(ResumeRange {
            start_after: pair.start,
            end: pair.end,
            prefix: pair.prefix,
            end_exclusive: pair.end_exclusive,
        });
    }
    remaining.sort_by(|a, b| {
        let ak = if a.start_after.is_empty() {
            a.prefix.as_deref().unwrap_or("")
        } else {
            a.start_after.as_str()
        };
        let bk = if b.start_after.is_empty() {
            b.prefix.as_deref().unwrap_or("")
        } else {
            b.start_after.as_str()
        };
        ak.cmp(bk)
    });
    crate::checkpoint::ResumeProgress {
        remaining,
        ranges_with_progress,
    }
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
mod tests {
    use super::{
        DiscoveryBatch, SplitRange, WakeOn, children_to_start, filter_non_redundant_boundaries,
    };

    #[test]
    fn filter_non_redundant_boundaries_drops_shifted_slivers_but_keeps_unique_density() {
        // Near-identical flat runs (e.g. flat vs flat-mod): right cuts shifted
        // by a few keys land 1-per-gap inside left's already-partitioned dir.
        let left: Vec<String> = (1..=10).map(|i| format!("obj-{:06}", i * 1000)).collect();
        let right_shifted: Vec<String> = (1..=10)
            .map(|i| format!("obj-{:06}", i * 1000 + 7))
            .collect();
        assert!(filter_non_redundant_boundaries(&left, &right_shifted).is_empty());

        // Right-only flat bucket (left empty): all right cuts kept.
        assert_eq!(
            filter_non_redundant_boundaries(&[], &right_shifted),
            right_shifted
        );

        // Right extends far beyond left's tail (>= 2 cuts in the trailing gap):
        // all trailing tail cuts are preserved.
        let right_long_tail: Vec<String> = (1..=15)
            .map(|i| format!("obj-{:06}", i * 1000 + 7))
            .collect();
        let added = filter_non_redundant_boundaries(&left, &right_long_tail);
        assert_eq!(
            added,
            (10..=15)
                .map(|i| format!("obj-{:06}", i * 1000 + 7))
                .collect::<Vec<_>>()
        );

        // Structural CommonPrefixes (ending in `/`) and right-heavy subdirs
        // where left had no flat cuts are always kept.
        let left_dirs = vec!["a/".to_string(), "b/".to_string()];
        let right_mixed = vec![
            "a/".to_string(),
            "b/001".to_string(),
            "b/002".to_string(),
            "c/".to_string(),
        ];
        assert_eq!(
            filter_non_redundant_boundaries(&left_dirs, &right_mixed),
            vec!["b/001".to_string(), "b/002".to_string(), "c/".to_string()]
        );
    }

    #[test]
    fn children_past_the_merges_reach_do_not_hold_splits_back() {
        let child = |index: usize| {
            (
                index,
                SplitRange {
                    parent: 0,
                    start: format!("k{index}"),
                    end: None,
                    scoped_prefix: None,
                    end_exclusive: false,
                    from_discovery: false,
                },
            )
        };
        let pending = vec![child(300), child(301)];
        // Out of reach: runtime splits go on (the merge's own segment must
        // still be cut).
        assert!(!children_to_start(&pending, |i| i < 256));
        // One may start: it takes the idle slots first.
        assert!(children_to_start(&[child(5), child(300)], |i| i < 256));
        assert!(!children_to_start(&[], |_| true));
        // A listing admits every child.
        assert!(children_to_start(&pending, |_| true));
    }

    #[test]
    fn an_idle_reactor_waits_for_the_merge_instead_of_spinning() {
        for (held, pending) in [(false, 3), (true, 0), (true, 2)] {
            assert_eq!(
                WakeOn::new(0, held, pending),
                WakeOn {
                    join: false,
                    merge: true,
                    quit: true,
                }
            );
        }
        assert_eq!(
            WakeOn::new(4, false, 0),
            WakeOn {
                join: true,
                merge: false,
                quit: true,
            }
        );
        assert!(WakeOn::new(1, false, 2).merge);
    }

    #[tokio::test]
    async fn late_boundaries_merged_keeps_same_side_round_two_and_drops_cross_side_slivers() {
        use super::{KeyMap, LateBoundaries};
        use std::sync::Arc;

        let allow_right = Arc::new(tokio::sync::Notify::new());
        let allow_left_r2 = Arc::new(tokio::sync::Notify::new());

        let l_wait = Arc::clone(&allow_left_r2);
        let left = LateBoundaries::new(move |early| async move {
            let r1: Vec<String> = (1..=4).map(|i| format!("l/obj-{:06}", i * 1000)).collect();
            let _ = early.send(r1.clone());
            l_wait.notified().await;
            // Round 2 adds 1 refinement midpoint inside each Round-1 gap.
            let mut all = r1;
            let r2: Vec<String> = (1..=3)
                .map(|i| format!("l/obj-{:06}", i * 1000 + 500))
                .collect();
            let _ = early.send(r2.clone());
            all.extend(r2);
            all.sort();
            DiscoveryBatch::boundaries(all)
        });
        let r_wait = Arc::clone(&allow_right);
        let r_notify = Arc::clone(&allow_left_r2);
        let right = LateBoundaries::new(move |_early| async move {
            r_wait.notified().await;
            let res = (1..=4)
                .map(|i| format!("r/obj-{:06}", i * 1000 + 7))
                .collect();
            r_notify.notify_one();
            DiscoveryBatch::boundaries(res)
        });
        let mut stream = LateBoundaries::merged(left, right, KeyMap::new("l/", "r/"));
        let final_bounds = loop {
            match stream.next().await {
                super::Discovered::Round(b) => {
                    if b.len() == 4 {
                        // Left Round 1 was absorbed; now let right emit its shifted slivers.
                        allow_right.notify_one();
                    }
                }
                super::Discovered::Done(batch) => break batch.boundaries,
            }
        };
        // All 7 left cuts (Round 1 + Round 2 refinements) must be preserved,
        // while shifted right-side slivers are dropped.
        assert_eq!(
            final_bounds,
            vec![
                "l/obj-001000",
                "l/obj-001500",
                "l/obj-002000",
                "l/obj-002500",
                "l/obj-003000",
                "l/obj-003500",
                "l/obj-004000",
            ]
        );
    }

    #[test]
    fn hand_over_splits_pending_children_in_descending_order() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let controls = std::collections::HashMap::new();
        let mut pending = vec![(
            7usize,
            SplitRange {
                start: "a/".to_string(),
                end: Some("z/".to_string()),
                scoped_prefix: None,
                end_exclusive: false,
                parent: 0,
                from_discovery: true,
            },
        )];
        let bounds = vec![
            "a/".to_string(),
            "c/".to_string(),
            "m/".to_string(),
            "z/".to_string(),
        ];
        super::hand_over(&bounds, false, &controls, &mut pending, true, &tx);
        // Existing pending child's end shrinks to the first interior cut.
        assert_eq!(pending[0].1.end.as_deref(), Some("c/"));
        let mut emitted = Vec::new();
        while let Ok(r) = rx.try_recv() {
            emitted.push(r);
        }
        // Emitted in descending start order so LIFO SegmentOrder::insert_after stays sorted.
        assert_eq!(emitted.len(), 2);
        assert_eq!(emitted[0].start, "m/");
        assert_eq!(emitted[0].end.as_deref(), Some("z/"));
        assert_eq!(emitted[0].parent, 7);
        assert!(emitted[0].from_discovery);
        assert_eq!(emitted[1].start, "c/");
        assert_eq!(emitted[1].end.as_deref(), Some("m/"));
        assert_eq!(emitted[1].parent, 7);
        assert!(emitted[1].from_discovery);
    }
}
