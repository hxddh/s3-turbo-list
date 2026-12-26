//! Startup partitioning of a listing: the S3 side of `auto_hints`.
//!
//! `auto_hints` decides where to probe and how to turn the answers into
//! key-space boundaries; this module issues the probes (one ListObjectsV2
//! page each) and races the whole discovery against Ctrl-C.

use crate::auto_hints;
use crate::config::EngineConfig;
use crate::core;
use crate::window::Window;
use log::info;
use std::sync::Arc;

/// Startup discovery's targets for a side with `slots` concurrent segments:
/// structural boundaries (about two segments per slot: CommonPrefixes come
/// with the probed pages, and uneven directories leave some short), and flat
/// boundaries (one segment per slot: one more would wait for a slot and then
/// list its whole range alone at the end; runtime splitting covers skew).
pub fn startup_targets(slots: usize) -> (usize, usize) {
    (
        slots
            .saturating_mul(2)
            .clamp(16, crate::window::AUTO_CEILING),
        slots
            .saturating_sub(1)
            .clamp(1, crate::window::AUTO_CEILING - 1),
    )
}

/// Resolves once the run has been asked to stop (Ctrl-C / SIGTERM set the
/// quit flag). Startup discovery races against it: its probe rounds run
/// before any segment task exists, so nothing else would notice the signal.
pub async fn quit_requested(g_state: &core::GlobalState) {
    g_state.quit_signalled().await
}

/// One side's parameters for paired diff startup discovery.
#[derive(Clone)]
pub struct DiffDiscoverySide {
    pub bucket: String,
    pub region: String,
    pub endpoint: Option<String>,
    pub force_path_style: bool,
    pub prefix: String,
    pub start_after: Option<String>,
    pub window: Arc<Window>,
}

/// Paired startup discovery for a range-aligned diff: runs structural root
/// discovery concurrently on both sides. When both sides are flat, runs flat
/// partitioning ONCE on the primary side (preferring the lower-latency non-empty
/// side, sized to the max of both sides' latency targets) — halving startup
/// probes, eliminating cross-side slivers, and finishing in 2 LAN RTTs on
/// asymmetric LAN-vs-WAN diffs. When either side has structure, refines both
/// sides concurrently and merges non-redundant boundaries into left key space.
#[allow(clippy::too_many_arguments)]
pub fn diff_boundaries_pair(
    left: DiffDiscoverySide,
    right: DiffDiscoverySide,
    keys: crate::tasks_s3::KeyMap,
    cfg: EngineConfig,
    no_auto_hints: bool,
    max_keys: Option<i32>,
    shared: crate::s3::S3Shared,
    g_state: core::GlobalState,
    side_bounds: Arc<crate::tasks_s3::DiffSideBounds>,
) -> crate::tasks_s3::LateBoundaries {
    if no_auto_hints {
        return crate::tasks_s3::LateBoundaries::new(|_| async {
            crate::tasks_s3::DiscoveryBatch::default()
        });
    }
    crate::tasks_s3::LateBoundaries::new(move |early| async move {
        let res = tokio::select! {
            batch = diff_boundaries_pair_inner(
                left,
                right,
                keys,
                &cfg,
                max_keys,
                &shared,
                &early,
                &side_bounds,
            ) => Some(batch),
            _ = quit_requested(&g_state) => None,
        };
        let batch = res.unwrap_or_default();
        info!(
            "Diff startup discovery: {} boundaries{}",
            batch.boundaries.len(),
            if batch.exact_leaf_prefixes {
                " (exact leaf prefixes)"
            } else {
                ""
            }
        );
        batch
    })
}

struct DiffBoundaryAccumulator<'a> {
    early: &'a crate::tasks_s3::EarlyBoundaries,
    keys: &'a crate::tasks_s3::KeyMap,
    left_sa: Option<&'a str>,
    state: std::sync::Mutex<(Vec<String>, Vec<String>, Vec<String>)>,
}

impl<'a> DiffBoundaryAccumulator<'a> {
    fn new(
        early: &'a crate::tasks_s3::EarlyBoundaries,
        keys: &'a crate::tasks_s3::KeyMap,
        left_sa: Option<&'a str>,
    ) -> Self {
        Self {
            early,
            keys,
            left_sa,
            state: std::sync::Mutex::new((Vec::new(), Vec::new(), Vec::new())),
        }
    }

    fn absorb(&self, from_left: bool, mut sorted: Vec<String>) -> Vec<String> {
        sorted.sort();
        sorted.dedup();
        if sorted.is_empty() {
            return Vec::new();
        }
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let filtered = {
            let other_side = if from_left { &st.1 } else { &st.0 };
            crate::tasks_s3::filter_non_redundant_boundaries(other_side, &sorted)
        };
        let added: Vec<String> = filtered
            .into_iter()
            .filter(|k| st.2.binary_search(k).is_err())
            .collect();
        if !added.is_empty() {
            if from_left {
                st.0.extend(added.iter().cloned());
                st.0.sort();
                st.0.dedup();
            } else {
                st.1.extend(added.iter().cloned());
                st.1.sort();
                st.1.dedup();
            }
            st.2.extend(added.iter().cloned());
            st.2.sort();
            st.2.dedup();
        }
        added
    }

    fn emit(&self, from_left: bool, sorted: Vec<String>) {
        let added = self.absorb(from_left, sorted);
        if !added.is_empty() {
            let _ = self.early.send(added);
        }
    }

    fn emit_left(&self, bounds: &[String]) {
        let filtered: Vec<String> = match self.left_sa {
            Some(sa) => bounds.iter().filter(|b| b.as_str() > sa).cloned().collect(),
            None => bounds.to_vec(),
        };
        self.emit(true, filtered);
    }

    fn emit_right(&self, bounds: &[String]) {
        let mapped: Vec<String> = bounds
            .iter()
            .filter(|k| self.keys.holds_right(k))
            .map(|k| self.keys.to_left(k))
            .filter(|k| self.left_sa.is_none_or(|sa| k.as_str() > sa))
            .collect();
        self.emit(false, mapped);
    }

    fn is_empty(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .2
            .is_empty()
    }

    fn into_boundaries(self) -> Vec<String> {
        self.state.into_inner().unwrap_or_else(|e| e.into_inner()).2
    }
}

#[allow(clippy::too_many_arguments)]
async fn probe_secondary_tail(
    use_right: bool,
    left: &DiffDiscoverySide,
    right: &DiffDiscoverySide,
    left_client: &crate::s3::S3Client,
    right_client: &crate::s3::S3Client,
    keys: &crate::tasks_s3::KeyMap,
    last_left: String,
    primary_miss_key: Option<String>,
    timeout_secs: u64,
    side_bounds: &crate::tasks_s3::DiffSideBounds,
) -> Option<auto_hints::FlatRun> {
    let last_right = keys.to_right(&last_left);
    if let Some(miss_left) = primary_miss_key {
        let (sec_client, sec_bucket, sec_window, sec_prefix, sec_miss, sec_last, sec_bounds) =
            if use_right {
                (
                    left_client,
                    &left.bucket,
                    &left.window,
                    &left.prefix,
                    miss_left,
                    last_left,
                    &side_bounds.left,
                )
            } else {
                (
                    right_client,
                    &right.bucket,
                    &right.window,
                    &right.prefix,
                    keys.to_right(&miss_left),
                    last_right,
                    &side_bounds.right,
                )
            };
        let sec_probe = single_key_probe(
            sec_client,
            sec_bucket,
            sec_window,
            sec_prefix.clone(),
            Some(sec_miss.clone()),
            timeout_secs,
            false,
        )
        .await;
        if matches!(sec_probe, Ok(None)) && !sec_client.is_s3_express() {
            sec_bounds.note_eof_after(&sec_miss);
        }
        let has_sec_past_primary = sec_probe.ok().flatten().is_some();
        if has_sec_past_primary {
            probe_tail_run(sec_client, sec_window, sec_prefix, &sec_last, timeout_secs).await
        } else {
            None
        }
    } else {
        let (left_tail, right_tail) = tokio::join!(
            probe_tail_run(
                left_client,
                &left.window,
                &left.prefix,
                &last_left,
                timeout_secs
            ),
            probe_tail_run(
                right_client,
                &right.window,
                &right.prefix,
                &last_right,
                timeout_secs
            ),
        );
        if use_right {
            right_tail.is_none().then_some(left_tail).flatten()
        } else {
            left_tail.is_none().then_some(right_tail).flatten()
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn discover_single_primary_flat_diff(
    use_right: bool,
    left_has_run: bool,
    right_has_run: bool,
    left: &DiffDiscoverySide,
    right: &DiffDiscoverySide,
    left_client: &crate::s3::S3Client,
    right_client: &crate::s3::S3Client,
    left_sa: Option<&str>,
    right_sa: Option<&str>,
    left_disc: auto_hints::StartupDiscovery,
    right_disc: auto_hints::StartupDiscovery,
    keys: &crate::tasks_s3::KeyMap,
    max_flat: usize,
    timeout_secs: u64,
    acc: &DiffBoundaryAccumulator<'_>,
    side_bounds: &crate::tasks_s3::DiffSideBounds,
) -> Vec<String> {
    let emit_left = |b: &[String]| acc.emit_left(b);
    let emit_right = |b: &[String]| acc.emit_right(b);
    let (mut bounds, primary_miss_key) = if use_right {
        let (right_bounds, right_miss) = finish_flat_discovery_with_bound(
            right_client,
            &right.bucket,
            &right.window,
            &right.prefix,
            right_sa,
            right_disc,
            max_flat,
            timeout_secs,
            false,
            &emit_right,
            Some(&side_bounds.right),
        )
        .await;
        let mapped = right_bounds
            .iter()
            .filter(|k| keys.holds_right(k))
            .map(|k| keys.to_left(k))
            .collect::<Vec<_>>();
        let mapped_miss = right_miss
            .filter(|k| keys.holds_right(k))
            .map(|k| keys.to_left(&k));
        (mapped, mapped_miss)
    } else {
        finish_flat_discovery_with_bound(
            left_client,
            &left.bucket,
            &left.window,
            &left.prefix,
            left_sa,
            left_disc,
            max_flat,
            timeout_secs,
            false,
            &emit_left,
            Some(&side_bounds.left),
        )
        .await
    };
    if let Some(sa) = left_sa {
        bounds.retain(|b| b.as_str() > sa);
    }
    bounds.sort();
    bounds.dedup();
    if !bounds.is_empty() {
        acc.emit(!use_right, bounds.clone());
    }
    if left_has_run
        && right_has_run
        && let Some(last_left) = bounds.last().cloned()
        && let Some(sec_run) = probe_secondary_tail(
            use_right,
            left,
            right,
            left_client,
            right_client,
            keys,
            last_left,
            primary_miss_key,
            timeout_secs,
            side_bounds,
        )
        .await
    {
        let tail_mapped: Vec<String> = if use_right {
            auto_hints::partition_flat_runs_emitting(
                &[sec_run],
                max_flat,
                |p, sa| {
                    single_key_probe_bounded(
                        left_client,
                        &left.bucket,
                        &left.window,
                        &left.prefix,
                        p,
                        sa,
                        timeout_secs,
                        false,
                        Some(&side_bounds.left),
                    )
                },
                &emit_left,
            )
            .await
        } else {
            auto_hints::partition_flat_runs_emitting(
                &[sec_run],
                max_flat,
                |p, sa| {
                    single_key_probe_bounded(
                        right_client,
                        &right.bucket,
                        &right.window,
                        &right.prefix,
                        p,
                        sa,
                        timeout_secs,
                        false,
                        Some(&side_bounds.right),
                    )
                },
                &emit_right,
            )
            .await
            .iter()
            .filter(|k| keys.holds_right(k))
            .map(|k| keys.to_left(k))
            .collect()
        };
        let added = crate::tasks_s3::filter_non_redundant_boundaries(&bounds, &tail_mapped);
        bounds.extend(added);
        if let Some(sa) = left_sa {
            bounds.retain(|b| b.as_str() > sa);
        }
        bounds.sort();
        bounds.dedup();
    }
    bounds
}

#[allow(clippy::too_many_arguments)]
async fn diff_boundaries_pair_inner(
    left: DiffDiscoverySide,
    right: DiffDiscoverySide,
    keys: crate::tasks_s3::KeyMap,
    cfg: &EngineConfig,
    max_keys: Option<i32>,
    shared: &crate::s3::S3Shared,
    early: &crate::tasks_s3::EarlyBoundaries,
    side_bounds: &crate::tasks_s3::DiffSideBounds,
) -> crate::tasks_s3::DiscoveryBatch {
    let timeout_secs = cfg.s3.operation_timeout_secs;
    let (structural_target, flat_target) = startup_targets(cfg.runtime.max_concurrency);
    let left_client = crate::tasks_s3::build_s3_client(
        shared,
        &left.bucket,
        Some(&left.region),
        left.endpoint.as_deref(),
        left.force_path_style,
    );
    let right_client = crate::tasks_s3::build_s3_client(
        shared,
        &right.bucket,
        Some(&right.region),
        right.endpoint.as_deref(),
        right.force_path_style,
    );
    let left_sa = left.start_after.as_deref().filter(|s| !s.is_empty());
    let right_sa = right.start_after.as_deref().filter(|s| !s.is_empty());

    let acc = DiffBoundaryAccumulator::new(early, &keys, left_sa);
    let emit_left = |b: &[String]| acc.emit_left(b);
    let emit_right = |b: &[String]| acc.emit_right(b);

    let (left_disc, right_disc) = tokio::join!(
        auto_hints::discover_startup_boundaries_sized(
            &left_client,
            &left.bucket,
            &left.prefix,
            left_sa,
            structural_target,
            true,
            timeout_secs,
            &left.window,
            &emit_left,
            false,
            None,
        ),
        auto_hints::discover_startup_boundaries_sized(
            &right_client,
            &right.bucket,
            &right.prefix,
            right_sa,
            structural_target,
            true,
            timeout_secs,
            &right.window,
            &emit_right,
            false,
            None,
        ),
    );

    let side_is_empty = |d: &auto_hints::StartupDiscovery| {
        !d.root_page_truncated && d.root_page_keys == 0 && d.boundaries.is_empty()
    };
    // Pre-seed per-side key-space bounds from non-empty flat root discovery
    // immediately so disjoint flat diffs (which bypass
    // `discover_single_primary_flat_diff`) short-circuit empty opposite-side
    // ranges on the very first wave. Never call `note_empty()` from an advisory
    // `delimiter="/"` probe: only positive keys observed on a flat root page
    // prove `first_key` (and `eof_after` when untruncated).
    let preseed_side = |client: &crate::s3::S3Client,
                        sa: Option<&str>,
                        disc: &auto_hints::StartupDiscovery,
                        bound: &crate::tasks_s3::SideBoundState| {
        if client.is_s3_express() || sa.is_some() {
            return;
        }
        if disc.boundaries.is_empty() && disc.root_page_keys > 0 {
            if let Some(fk) = disc.root_first_key.as_deref() {
                bound.note_first_key(fk);
            }
            if !disc.root_page_truncated
                && let Some(lk) = disc.root_last_key.as_deref()
            {
                bound.note_eof_after(lk);
            }
        }
    };
    preseed_side(&left_client, left_sa, &left_disc, &side_bounds.left);
    preseed_side(&right_client, right_sa, &right_disc, &side_bounds.right);

    // Exact leaf prefix union for multi-directory diffs (both depth-0 and
    // complete nested trees, with optional bounded root/ancestor direct files):
    // preserve the complete union WITHOUT `filter_non_redundant_boundaries` so
    // every leaf directory runs with exact `prefix = dir/` and every direct
    // file after `first_dir` runs as an exact 1-key segment with zero overshoot.
    let side_exact_covered = |d: &auto_hints::StartupDiscovery| {
        d.exact_leaf_prefixes
            || side_is_empty(d)
            || (!d.root_page_truncated
                && d.boundaries.is_empty()
                && d.root_page_keys <= auto_hints::MAX_EXACT_DIRECT_KEYS
                && d.exact_direct_keys.len() == d.root_page_keys)
    };
    if left_sa.is_none()
        && right_sa.is_none()
        && !left_client.is_s3_express()
        && !right_client.is_s3_express()
        && side_exact_covered(&left_disc)
        && side_exact_covered(&right_disc)
        && (left_disc.exact_leaf_prefixes || right_disc.exact_leaf_prefixes)
        && acc.is_empty()
        && right_disc.boundaries.iter().all(|k| keys.holds_right(k))
        && right_disc
            .exact_direct_keys
            .iter()
            .all(|k| keys.holds_right(k))
    {
        let mut dirs = Vec::with_capacity(left_disc.boundaries.len() + right_disc.boundaries.len());
        dirs.extend(left_disc.boundaries.iter().cloned());
        dirs.extend(right_disc.boundaries.iter().map(|k| keys.to_left(k)));
        let mut direct = Vec::with_capacity(
            left_disc.exact_direct_keys.len() + right_disc.exact_direct_keys.len(),
        );
        direct.extend(left_disc.exact_direct_keys.iter().cloned());
        direct.extend(right_disc.exact_direct_keys.iter().map(|k| keys.to_left(k)));
        if let Some(merged) = build_exact_leaf_cuts(dirs, direct, &left.prefix) {
            return crate::tasks_s3::DiscoveryBatch {
                boundaries: merged,
                exact_leaf_prefixes: true,
            };
        }
    }

    let eff_targets = |w: &Window| -> (usize, usize) {
        match w.latency_target() {
            Some(cap) => (
                structural_target.max(cap.saturating_mul(2).min(crate::window::AUTO_CEILING)),
                flat_target.max(cap.saturating_sub(1).min(crate::window::AUTO_CEILING - 1)),
            ),
            None => (structural_target, flat_target),
        }
    };
    let (l_struct, l_flat) = eff_targets(&left.window);
    let (r_struct, r_flat) = eff_targets(&right.window);
    let max_struct = l_struct.max(r_struct);
    let max_flat = l_flat.max(r_flat);

    if left_disc.boundaries.is_empty() && right_disc.boundaries.is_empty() {
        if left_disc.is_single_page_listing(max_keys) && right_disc.is_single_page_listing(max_keys)
        {
            info!("Diff startup discovery: single-page on both sides");
            return crate::tasks_s3::DiscoveryBatch::default();
        }
        let side_has_run = |d: &auto_hints::StartupDiscovery| {
            d.root_first_key.is_some()
                && d.root_last_key.is_some()
                && d.root_page_keys >= 2
                && (d.root_page_truncated
                    || max_keys.is_some_and(|m| m > 0 && d.root_page_keys > m as usize))
        };
        let left_has_run = side_has_run(&left_disc);
        let right_has_run = side_has_run(&right_disc);
        let disjoint_spans = if left_has_run
            && right_has_run
            && let (Some(lf), Some(ll), Some(rf), Some(rl)) = (
                left_disc.root_first_key.as_deref(),
                left_disc.root_last_key.as_deref(),
                right_disc.root_first_key.as_deref(),
                right_disc.root_last_key.as_deref(),
            ) {
            let rf_l = keys.to_left(rf);
            let rl_l = keys.to_left(rl);
            ll < rf_l.as_str() || rl_l.as_str() < lf
        } else {
            false
        };
        if !disjoint_spans {
            let use_right = match (left_has_run, right_has_run) {
                (false, true) => true,
                (true, false) => false,
                (true, true) => matches!(
                    (left.window.latency_ms(), right.window.latency_ms()),
                    (Some(l_ms), Some(r_ms)) if r_ms * 2.0 < l_ms
                ),
                (false, false) => {
                    left_disc.root_first_key.is_none() && right_disc.root_first_key.is_some()
                }
            };
            let bounds = discover_single_primary_flat_diff(
                use_right,
                left_has_run,
                right_has_run,
                &left,
                &right,
                &left_client,
                &right_client,
                left_sa,
                right_sa,
                left_disc,
                right_disc,
                &keys,
                max_flat,
                timeout_secs,
                &acc,
                side_bounds,
            )
            .await;
            return crate::tasks_s3::DiscoveryBatch::boundaries(bounds);
        }
    }

    // Deduplicate identical structured flat leaves & tails across left/right so
    // isomorphic multi-prefix diff buckets do not pay 2x+ redundant sizing/bisection
    // probes only to discard duplicate right-side cuts during merge.
    let mut right_disc = right_disc;
    if !left_disc.flat_runs.is_empty() && !right_disc.flat_runs.is_empty() {
        let left_run_prefixes: std::collections::HashSet<&str> = left_disc
            .flat_runs
            .iter()
            .map(|r| r.prefix.as_str())
            .collect();
        right_disc.flat_runs.retain(|r| {
            !keys.holds_right(&r.prefix)
                || !left_run_prefixes.contains(keys.to_left(&r.prefix).as_str())
        });
    }
    if !left_disc.tails.is_empty() && !right_disc.tails.is_empty() {
        let left_tail_prefixes: std::collections::HashSet<&str> =
            left_disc.tails.iter().map(|t| t.prefix.as_str()).collect();
        right_disc.tails.retain(|t| {
            !keys.holds_right(&t.prefix)
                || !left_tail_prefixes.contains(keys.to_left(&t.prefix).as_str())
        });
    }

    let (left_bounds_raw, right_bounds_raw) = tokio::join!(
        finish_side_discovery(
            &left_client,
            &left.bucket,
            &left.window,
            &left.prefix,
            left_sa,
            left_disc,
            max_keys,
            max_struct,
            max_flat,
            timeout_secs,
            false,
            &emit_left,
            Some(&side_bounds.left),
        ),
        finish_side_discovery(
            &right_client,
            &right.bucket,
            &right.window,
            &right.prefix,
            right_sa,
            right_disc,
            max_keys,
            max_struct,
            max_flat,
            timeout_secs,
            false,
            &emit_right,
            Some(&side_bounds.right),
        ),
    );
    let left_filtered: Vec<String> = match left_sa {
        Some(sa) => left_bounds_raw
            .into_iter()
            .filter(|b| b.as_str() > sa)
            .collect(),
        None => left_bounds_raw,
    };
    let right_mapped: Vec<String> = right_bounds_raw
        .iter()
        .filter(|k| keys.holds_right(k))
        .map(|k| keys.to_left(k))
        .filter(|k| left_sa.is_none_or(|sa| k.as_str() > sa))
        .collect();
    let _ = acc.absorb(true, left_filtered);
    let _ = acc.absorb(false, right_mapped);
    crate::tasks_s3::DiscoveryBatch::boundaries(acc.into_boundaries())
}

/// Probe one page past `start_after` to detect a multi-page secondary tail
/// without affecting single-primary fast paths on equal-sized buckets.
async fn probe_tail_run(
    client: &crate::s3::S3Client,
    window: &Window,
    prefix: &str,
    start_after: &str,
    timeout_secs: u64,
) -> Option<auto_hints::FlatRun> {
    let out = crate::probe::send(window, timeout_secs, || async {
        let req = crate::s3::ListObjectsV2Request {
            prefix,
            start_after: Some(start_after),
            max_keys: Some(1000),
            summary_only: true,
            ..Default::default()
        };
        client.list_objects_v2(&req).await
    })
    .await
    .ok()?;
    let page = out.page.objects;
    if !out.page.is_truncated || page.len() < 2 {
        return None;
    }
    Some(auto_hints::FlatRun {
        prefix: prefix.to_string(),
        first_key: page.first_key()?.to_string(),
        last_key: page.last_key()?.to_string(),
        keys: page.len(),
    })
}

/// Startup partitioning of one listing: structural discovery (up to
/// `structural_target` CommonPrefix boundaries), flat leaves bisected when
/// that finds too few, and single-key bisection of a flat namespace (up to
/// `flat_target` boundaries). Raced against Ctrl-C / SIGTERM so an interrupt
/// stops it at once: `None` then. With `versions` (`list --versions`) the
/// probes read ListObjectVersions, so keys with only a delete marker left
/// — which ListObjectsV2 does not see — are partitioned too.
#[allow(clippy::too_many_arguments)]
pub async fn startup_boundaries(
    client: &crate::s3::S3Client,
    bucket: &str,
    prefix: &str,
    cfg: &EngineConfig,
    max_keys: Option<i32>,
    g_state: &core::GlobalState,
    window: &Arc<Window>,
    early: Option<&crate::tasks_s3::EarlyBoundaries>,
    structural_target: usize,
    flat_target: usize,
    versions: bool,
    latency_sized: bool,
    head_progress: Option<&core::HeadProgress>,
) -> Option<crate::tasks_s3::DiscoveryBatch> {
    startup_boundaries_from(
        client,
        bucket,
        prefix,
        None,
        cfg,
        max_keys,
        g_state,
        window,
        early,
        structural_target,
        flat_target,
        versions,
        latency_sized,
        head_progress,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn startup_boundaries_from(
    client: &crate::s3::S3Client,
    bucket: &str,
    prefix: &str,
    start_after: Option<&str>,
    cfg: &EngineConfig,
    max_keys: Option<i32>,
    g_state: &core::GlobalState,
    window: &Arc<Window>,
    early: Option<&crate::tasks_s3::EarlyBoundaries>,
    structural_target: usize,
    flat_target: usize,
    versions: bool,
    latency_sized: bool,
    head_progress: Option<&core::HeadProgress>,
) -> Option<crate::tasks_s3::DiscoveryBatch> {
    let timeout_secs = cfg.s3.operation_timeout_secs;
    let start_after = start_after.filter(|s| !s.is_empty());
    let emit = |bounds: &[String]| {
        if let Some(tx) = early {
            let filtered: Vec<String> = match start_after {
                Some(sa) => bounds.iter().filter(|b| b.as_str() > sa).cloned().collect(),
                None => bounds.to_vec(),
            };
            if !filtered.is_empty() {
                let _ = tx.send(filtered);
            }
        }
    };
    tokio::select! {
        mut batch = async {
            let discovery = auto_hints::discover_startup_boundaries_sized(
                client,
                bucket,
                prefix,
                start_after,
                structural_target,
                latency_sized,
                timeout_secs,
                window,
                &emit,
                versions,
                head_progress,
            )
            .await;
            if discovery.exact_leaf_prefixes
                && start_after.is_none()
                && !client.is_s3_express()
                && let Some(cuts) = build_exact_leaf_cuts(
                    discovery.boundaries.clone(),
                    discovery.exact_direct_keys.clone(),
                    prefix,
                )
            {
                return crate::tasks_s3::DiscoveryBatch {
                    boundaries: cuts,
                    exact_leaf_prefixes: true,
                };
            }
            let (effective_structural, effective_flat) = match window.latency_target() {
                Some(cap) if latency_sized => (
                    structural_target
                        .max(cap.saturating_mul(2).min(crate::window::AUTO_CEILING)),
                    flat_target.max(
                        cap.saturating_sub(1)
                            .min(crate::window::AUTO_CEILING - 1),
                    ),
                ),
                _ => (structural_target, flat_target),
            };
            let boundaries = finish_side_discovery(
                client,
                bucket,
                window,
                prefix,
                start_after,
                discovery,
                max_keys,
                effective_structural,
                effective_flat,
                timeout_secs,
                versions,
                &emit,
                None,
            )
            .await;
            crate::tasks_s3::DiscoveryBatch {
                boundaries,
                exact_leaf_prefixes: false,
            }
        } => {
            if let Some(sa) = start_after {
                batch.boundaries.retain(|b| b.as_str() > sa);
            }
            Some(batch)
        }
        _ = quit_requested(g_state) => None,
    }
}

/// Build a validated, pairwise-disjoint exact-leaf cut list combining leaf
/// directory prefixes (`dirs`, each ending in `/`) and any direct root/ancestor
/// keys (`direct_keys`) sorting at or after `dirs[0]` (keys `< dirs[0]` are
/// already owned by Segment 0 via `end_before = Some(dirs[0]), end_exclusive = true`).
fn build_exact_leaf_cuts(
    mut dirs: Vec<String>,
    mut direct_keys: Vec<String>,
    root_prefix: &str,
) -> Option<Vec<String>> {
    dirs.sort();
    dirs.dedup();
    if dirs.is_empty()
        || !dirs
            .iter()
            .all(|b| b.ends_with('/') && b.starts_with(root_prefix) && b.len() > root_prefix.len())
        || !dirs.windows(2).all(|w| !w[1].starts_with(&w[0]))
    {
        return None;
    }
    let first_dir = dirs[0].clone();
    direct_keys.sort();
    direct_keys.dedup();
    let mut merged = Vec::with_capacity(dirs.len() + direct_keys.len());
    merged.extend(dirs.iter().cloned());
    for k in direct_keys {
        if !k.starts_with(root_prefix) || k.len() <= root_prefix.len() {
            return None;
        }
        // Any direct key already covered by an exact leaf directory (e.g. a
        // 0-byte directory marker `dir/` echoed in both Contents and
        // CommonPrefixes) is owned by that directory segment.
        let idx = dirs.partition_point(|d| d.as_str() <= k.as_str());
        if idx > 0 && k.starts_with(&dirs[idx - 1]) {
            continue;
        }
        if k.ends_with('/') {
            // Unexpected `/`-terminated key not in `dirs`; fall back conservatively.
            return None;
        }
        if k.as_str() >= first_dir.as_str() {
            merged.push(k);
        }
    }
    merged.sort();
    merged.dedup();
    if merged.len() < 2 || merged.len() > crate::window::AUTO_CEILING {
        return None;
    }
    // Every consecutive pair `(a, b)` must be non-nested and preserve a strict
    // exclusive DiffProgress resume boundary between `a` and `b`.
    let valid = merged.windows(2).all(|w| {
        if w[0].ends_with('/') {
            !w[1].starts_with(&w[0])
                && crate::tasks_s3::prev_dir_resume_cursor(&w[0])
                    .is_some_and(|c| c.as_str() < w[1].as_str())
        } else {
            w[0] < w[1]
        }
    });
    valid.then_some(merged)
}

#[allow(clippy::too_many_arguments)]
async fn finish_side_discovery(
    client: &crate::s3::S3Client,
    bucket: &str,
    window: &Arc<Window>,
    prefix: &str,
    start_after: Option<&str>,
    discovery: auto_hints::StartupDiscovery,
    max_keys: Option<i32>,
    effective_structural: usize,
    effective_flat: usize,
    timeout_secs: u64,
    versions: bool,
    emit: &(dyn Fn(&[String]) + Sync),
    side_bound: Option<&Arc<crate::tasks_s3::SideBoundState>>,
) -> Vec<String> {
    if !discovery.boundaries.is_empty() {
        let tails = discovery.tails.clone();
        let refine_target = effective_structural
            .max(effective_flat)
            .max(discovery.boundaries.len() + discovery.flat_runs.len());
        if tails.is_empty() {
            refine_flat_leaves(
                client,
                bucket,
                window,
                discovery,
                refine_target,
                timeout_secs,
                versions,
                emit,
            )
            .await
        } else {
            let (mut boundaries, tail_cuts) = tokio::join!(
                refine_flat_leaves(
                    client,
                    bucket,
                    window,
                    discovery,
                    refine_target,
                    timeout_secs,
                    versions,
                    emit,
                ),
                bisect_tails(
                    client,
                    bucket,
                    window,
                    Vec::new(),
                    &tails,
                    effective_flat,
                    timeout_secs,
                    versions,
                    emit,
                ),
            );
            if tail_cuts.len() >= 16 && boundaries.len() > 24 {
                let head_cap = (effective_flat / 3).clamp(8, 24);
                boundaries = auto_hints::cap_boundaries(boundaries, head_cap);
            }
            boundaries.extend(tail_cuts);
            boundaries.sort();
            boundaries.dedup();
            boundaries
        }
    } else if discovery.is_single_page_listing(max_keys) {
        info!("Startup discovery found a single-page listing — using single-segment listing");
        Vec::new()
    } else {
        info!("Startup discovery found no prefix structure — bisecting flat key space");
        finish_flat_discovery(
            client,
            bucket,
            window,
            prefix,
            start_after,
            discovery,
            effective_flat,
            timeout_secs,
            versions,
            emit,
            side_bound,
        )
        .await
    }
}

#[allow(clippy::too_many_arguments)]
async fn finish_flat_discovery(
    client: &crate::s3::S3Client,
    bucket: &str,
    window: &Arc<Window>,
    prefix: &str,
    start_after: Option<&str>,
    discovery: auto_hints::StartupDiscovery,
    flat_target: usize,
    timeout_secs: u64,
    versions: bool,
    emit: &(dyn Fn(&[String]) + Sync),
    side_bound: Option<&Arc<crate::tasks_s3::SideBoundState>>,
) -> Vec<String> {
    finish_flat_discovery_with_bound(
        client,
        bucket,
        window,
        prefix,
        start_after,
        discovery,
        flat_target,
        timeout_secs,
        versions,
        emit,
        side_bound,
    )
    .await
    .0
}

#[allow(clippy::too_many_arguments)]
async fn finish_flat_discovery_with_bound(
    client: &crate::s3::S3Client,
    bucket: &str,
    window: &Arc<Window>,
    prefix: &str,
    start_after: Option<&str>,
    discovery: auto_hints::StartupDiscovery,
    flat_target: usize,
    timeout_secs: u64,
    versions: bool,
    emit: &(dyn Fn(&[String]) + Sync),
    side_bound: Option<&Arc<crate::tasks_s3::SideBoundState>>,
) -> (Vec<String>, Option<String>) {
    match (discovery.root_first_key, discovery.root_last_key) {
        (Some(first_key), Some(last_key)) if discovery.root_page_keys >= 2 => {
            let run = auto_hints::FlatRun {
                prefix: prefix.to_string(),
                first_key,
                last_key,
                keys: discovery.root_page_keys,
            };
            let tail_probe = (!versions).then_some(move |p: String, sa: String| async move {
                probe_tail_run(client, window, &p, &sa, timeout_secs).await
            });
            auto_hints::partition_flat_runs_emitting_with_tail_probe(
                &[run],
                flat_target,
                |p, sa| {
                    single_key_probe_bounded(
                        client,
                        bucket,
                        window,
                        prefix,
                        p,
                        sa,
                        timeout_secs,
                        versions,
                        side_bound,
                    )
                },
                tail_probe,
                emit,
            )
            .await
        }
        (first, _) => (
            auto_hints::discover_flat_boundaries_emitting(
                prefix,
                flat_target,
                first.or_else(|| start_after.map(str::to_string)),
                |sa| {
                    single_key_probe_bounded(
                        client,
                        bucket,
                        window,
                        prefix,
                        prefix.to_string(),
                        sa,
                        timeout_secs,
                        versions,
                        side_bound,
                    )
                },
                emit,
            )
            .await,
            None,
        ),
    }
}

/// Structural discovery found CommonPrefixes, but fewer boundaries than one
/// per worker, and some of what it probed is a flat run of keys more than a
/// page long — a flat directory (`data/part-…` under a single `data/`), or
/// files next to subdirectories (`obj-…` beside `logs/`): those segments
/// would list serially (diff) or wait for runtime splitting (list).  Bisect
/// the runs with the flat partitioner, sharing the remaining budget by their
/// estimated sizes, and merge their boundaries — all real keys inside each
/// run — into the structural set.
#[allow(clippy::too_many_arguments)]
pub async fn refine_flat_leaves(
    client: &crate::s3::S3Client,
    bucket: &str,
    window: &Arc<Window>,
    discovery: auto_hints::StartupDiscovery,
    flat_target: usize,
    timeout_secs: u64,
    versions: bool,
    emit: &(dyn Fn(&[String]) + Sync),
) -> Vec<String> {
    let mut boundaries = discovery.boundaries;
    let runs = discovery.flat_runs;
    if runs.is_empty() || boundaries.len() >= flat_target {
        return boundaries;
    }
    info!(
        "Startup discovery found {} boundaries and {} flat run(s) — bisecting them",
        boundaries.len(),
        runs.len()
    );
    let budget = flat_target - boundaries.len();
    let tail_probe = (!versions).then_some(move |p: String, sa: String| async move {
        probe_tail_run(client, window, &p, &sa, timeout_secs).await
    });
    boundaries.extend(
        auto_hints::partition_flat_runs_emitting_with_tail_probe(
            &runs,
            budget,
            |prefix, start_after| {
                single_key_probe(
                    client,
                    bucket,
                    window,
                    prefix,
                    start_after,
                    timeout_secs,
                    versions,
                )
            },
            tail_probe,
            emit,
        )
        .await
        .0,
    );
    boundaries.sort();
    boundaries.dedup();
    boundaries
}

/// Most tail runs bisected at startup (spread over those found).
const MAX_TAIL_RUNS: usize = 16;

/// Partition the tails of truncated delimiter probes: the key space after
/// the last CommonPrefix a probe saw would otherwise be one segment however
/// large (a bucket with 100,000 top-level prefixes listed as 1,000 segments
/// and one segment for the other 99%).  Each tail is bisected like a flat
/// namespace, anchored on its last seen entry, with an even share of
/// `flat_target`; the tails run concurrently and emit cuts incrementally.
/// Wide numeric/hex prefix series (`TailRun::scale_sample`) reuse
/// `partition_flat_runs_emitting` to partition the whole range in 1-2 RTTs.
#[allow(clippy::too_many_arguments)]
pub async fn bisect_tails(
    client: &crate::s3::S3Client,
    bucket: &str,
    window: &Arc<Window>,
    mut boundaries: Vec<String>,
    tails: &[auto_hints::TailRun],
    flat_target: usize,
    timeout_secs: u64,
    versions: bool,
    emit: &(dyn Fn(&[String]) + Sync),
) -> Vec<String> {
    if tails.is_empty() {
        return boundaries;
    }
    let step = tails.len().div_ceil(MAX_TAIL_RUNS);
    let tails: Vec<&auto_hints::TailRun> = tails.iter().step_by(step).collect();
    let share = (flat_target / tails.len()).max(1);
    info!(
        "Startup discovery: {} truncated prefix listing(s) — bisecting their tails",
        tails.len()
    );
    let found = futures_util::future::join_all(tails.iter().map(|tail| async move {
        if let Some((first_key, last_key, keys)) = &tail.scale_sample {
            let owned_scale = tail
                .scale
                .clone()
                .or_else(|| crate::flat_cut::RunScale::new(first_key, last_key, &tail.prefix));
            if let Some(scale) = owned_scale {
                let cuts = auto_hints::partition_wide_prefix_tail_with_scale_emitting(
                    &tail.prefix,
                    first_key,
                    last_key,
                    *keys,
                    &scale,
                    share,
                    |start_after| {
                        single_key_probe(
                            client,
                            bucket,
                            window,
                            tail.prefix.clone(),
                            start_after,
                            timeout_secs,
                            versions,
                        )
                    },
                    emit,
                )
                .await;
                if !cuts.is_empty() {
                    return cuts;
                }
            }
        }
        // Cost-aware delimiter continuation for wide non-scale prefix tails
        // (e.g. 8,760-prefix hourly Hive buckets after 8 root pages = 8,000
        // prefixes): 1 delimiter page reads 1,000 prefixes for 1 HTTP request
        // vs ~50+ single-key blind probes. Up to 2 cheap delimiter pages finish
        // 8k..10k prefix buckets with ZERO blind probes; if STILL truncated
        // past 10,000 prefixes (e.g. 52,560+ multi-year hourly Hive prefixes),
        // grant full `share` to the bounded bisector so the remaining 80%+
        // tail is partitioned evenly without skew or probe storms.
        const TAIL_DELIM_MAX_PAGES: usize = 2;
        let mut after = tail.after.clone();
        let mut delim_cuts: Vec<String> = Vec::new();
        if !versions && tail.seen_prefixes >= 1000 {
            let mut extra_prefixes: Vec<String> = Vec::new();
            let mut token: Option<String> = None;
            let mut still_truncated = true;
            for _ in 0..TAIL_DELIM_MAX_PAGES {
                let start_after_ref = if token.is_none() {
                    Some(after.as_str())
                } else {
                    None
                };
                let token_ref = token.as_deref();
                let resp = crate::probe::send(window, timeout_secs, || {
                    let client = client.clone();
                    let req = crate::s3::ListObjectsV2Request {
                        prefix: &tail.prefix,
                        start_after: start_after_ref,
                        continuation_token: token_ref,
                        delimiter: Some("/"),
                        max_keys: None,
                        summary_only: true,
                        want_trace_headers: false,
                    };
                    async move { client.list_objects_v2(&req).await }
                })
                .await;
                let Ok(resp) = resp else {
                    break;
                };
                let page = resp.page;
                if page.common_prefixes.is_empty() {
                    break;
                }
                if let Some(last) = page.common_prefixes.last()
                    && last.as_str() > after.as_str()
                {
                    after = last.clone();
                }
                extra_prefixes.extend(page.common_prefixes);
                still_truncated = page.is_truncated && page.next_continuation_token.is_some();
                token = page.next_continuation_token;
                if !still_truncated {
                    break;
                }
            }
            if !extra_prefixes.is_empty() {
                let total_seen = tail.seen_prefixes + extra_prefixes.len();
                let want = if still_truncated {
                    (share / 16)
                        .clamp(2, 6)
                        .min(extra_prefixes.len())
                        .min(share)
                } else {
                    ((flat_target * extra_prefixes.len()) / total_seen.max(1))
                        .max(1)
                        .min(extra_prefixes.len())
                        .min(share)
                };
                delim_cuts = auto_hints::cap_boundaries(extra_prefixes, want);
                if !delim_cuts.is_empty() {
                    emit(&delim_cuts);
                }
                if !still_truncated {
                    return delim_cuts;
                }
            }
        }
        let blind_share = share;
        let mut cuts = auto_hints::discover_flat_boundaries_emitting(
            &tail.prefix,
            blind_share,
            Some(after),
            |start_after| {
                single_key_probe(
                    client,
                    bucket,
                    window,
                    tail.prefix.clone(),
                    start_after,
                    timeout_secs,
                    versions,
                )
            },
            emit,
        )
        .await;
        if !delim_cuts.is_empty() {
            cuts.extend(delim_cuts);
            cuts.sort();
            cuts.dedup();
        }
        cuts
    }))
    .await;
    boundaries.extend(found.into_iter().flatten());
    boundaries.sort();
    boundaries.dedup();
    boundaries
}

/// Single-key probe that also records a proven EOF bound on `side_bound` when
/// querying the side's root `prefix` (`p == side_prefix`) with `start_after = Some(sa)`
/// yields `Ok(None)`.
#[allow(clippy::too_many_arguments)]
fn single_key_probe_bounded(
    client: &crate::s3::S3Client,
    bucket: &str,
    window: &Arc<Window>,
    side_prefix: &str,
    prefix: String,
    start_after: Option<String>,
    timeout_secs: u64,
    versions: bool,
    side_bound: Option<&Arc<crate::tasks_s3::SideBoundState>>,
) -> impl std::future::Future<Output = Result<Option<String>, String>> + use<> {
    let client = client.clone();
    let bucket = bucket.to_string();
    let window = Arc::clone(window);
    let record_eof = (!versions && !client.is_s3_express() && prefix == side_prefix)
        .then(|| side_bound.cloned())
        .flatten();
    async move {
        let res = crate::probe::first_key(
            &window,
            timeout_secs,
            &client,
            &bucket,
            &prefix,
            start_after.as_deref(),
            versions,
        )
        .await;
        if let (Ok(None), Some(bounds)) = (&res, &record_eof) {
            match start_after.as_deref() {
                Some(sa) if !sa.is_empty() => bounds.note_eof_after(sa),
                _ => bounds.note_empty(),
            }
        }
        res
    }
}

/// The first key under `prefix` strictly after `start_after` (the first of
/// all when `None`): one `max-keys=1` probe (`probe::first_key`).
fn single_key_probe(
    client: &crate::s3::S3Client,
    bucket: &str,
    window: &Arc<Window>,
    prefix: String,
    start_after: Option<String>,
    timeout_secs: u64,
    versions: bool,
) -> impl std::future::Future<Output = Result<Option<String>, String>> + use<> {
    let client = client.clone();
    let bucket = bucket.to_string();
    let window = Arc::clone(window);
    async move {
        crate::probe::first_key(
            &window,
            timeout_secs,
            &client,
            &bucket,
            &prefix,
            start_after.as_deref(),
            versions,
        )
        .await
    }
}
