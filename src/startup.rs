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
) -> crate::tasks_s3::LateBoundaries {
    if no_auto_hints {
        return crate::tasks_s3::LateBoundaries::new(|_| async {
            crate::tasks_s3::DiscoveryBatch::default()
        });
    }
    crate::tasks_s3::LateBoundaries::new(move |early| async move {
        let res = tokio::select! {
            bounds = diff_boundaries_pair_inner(
                left,
                right,
                keys,
                &cfg,
                max_keys,
                &shared,
                &early,
            ) => Some(bounds),
            _ = quit_requested(&g_state) => None,
        };
        let boundaries = res.unwrap_or_default();
        info!("Diff startup discovery: {} boundaries", boundaries.len());
        crate::tasks_s3::DiscoveryBatch::boundaries(boundaries)
    })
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
) -> Vec<String> {
    let timeout_secs = cfg.s3.operation_timeout_secs;
    let (structural_target, flat_target) = startup_targets(cfg.runtime.max_concurrency);
    let left_client = core::build_s3_client(
        shared,
        &left.bucket,
        Some(&left.region),
        left.endpoint.as_deref(),
        left.force_path_style,
    );
    let right_client = core::build_s3_client(
        shared,
        &right.bucket,
        Some(&right.region),
        right.endpoint.as_deref(),
        right.force_path_style,
    );
    let left_sa = left.start_after.as_deref().filter(|s| !s.is_empty());
    let right_sa = right.start_after.as_deref().filter(|s| !s.is_empty());

    // Shared deduplication + cross-side sliver suppression for `early` rounds
    // and final `Done` return so structured/mixed diff discovery never emits
    // redundant shifted flat cuts.
    let early_state: std::sync::Mutex<(Vec<String>, Vec<String>, Vec<String>)> =
        std::sync::Mutex::new((Vec::new(), Vec::new(), Vec::new()));
    let absorb_filtered = |from_left: bool, mut sorted: Vec<String>| -> Vec<String> {
        sorted.sort();
        sorted.dedup();
        if sorted.is_empty() {
            return Vec::new();
        }
        let mut st = early_state.lock().unwrap_or_else(|e| e.into_inner());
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
    };
    let emit_filtered = |from_left: bool, sorted: Vec<String>| {
        let added = absorb_filtered(from_left, sorted);
        if !added.is_empty() {
            let _ = early.send(added);
        }
    };
    let emit_left = |bounds: &[String]| {
        let filtered: Vec<String> = match left_sa {
            Some(sa) => bounds.iter().filter(|b| b.as_str() > sa).cloned().collect(),
            None => bounds.to_vec(),
        };
        emit_filtered(true, filtered);
    };
    let emit_right = |bounds: &[String]| {
        let mapped: Vec<String> = bounds
            .iter()
            .filter(|k| keys.holds_right(k))
            .map(|k| keys.to_left(k))
            .filter(|k| left_sa.is_none_or(|sa| k.as_str() > sa))
            .collect();
        emit_filtered(false, mapped);
    };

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
        ),
    );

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

    // Single-Primary Flat Diff Discovery: when both sides are flat and have
    // overlapping key spans (or only one side is multi-page), partition ONCE
    // on the faster multi-page primary side sized to max(left, right), then
    // verify in 1 parallel RTT whether the secondary side extends significantly
    // beyond primary's final boundary (e.g. 100k vs 5M skewed-size diff).
    if left_disc.boundaries.is_empty() && right_disc.boundaries.is_empty() {
        if left_disc.is_single_page_listing(max_keys) && right_disc.is_single_page_listing(max_keys)
        {
            info!("Diff startup discovery: single-page on both sides");
            return Vec::new();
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
                (true, true) => match (left.window.latency_ms(), right.window.latency_ms()) {
                    // On asymmetric pairs (e.g. WAN left vs LAN right), probe the
                    // significantly faster side to cut discovery RTTs.
                    (Some(l_ms), Some(r_ms)) if r_ms * 2.0 < l_ms => true,
                    _ => false,
                },
                (false, false) => {
                    left_disc.root_first_key.is_none() && right_disc.root_first_key.is_some()
                }
            };
            let (mut bounds, primary_miss_key) = if use_right {
                let (right_bounds, right_miss) = finish_flat_discovery_with_bound(
                    &right_client,
                    &right.bucket,
                    &right.window,
                    &right.prefix,
                    right_sa,
                    right_disc,
                    max_flat,
                    timeout_secs,
                    false,
                    &emit_right,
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
                    &left_client,
                    &left.bucket,
                    &left.window,
                    &left.prefix,
                    left_sa,
                    left_disc,
                    max_flat,
                    timeout_secs,
                    false,
                    &emit_left,
                )
                .await
            };
            if let Some(sa) = left_sa {
                bounds.retain(|b| b.as_str() > sa);
            }
            bounds.sort();
            bounds.dedup();
            // Hand all primary cuts (including tail + midpoint fill) to the
            // reactor immediately so equal-sized diffs never wait an extra RTT
            // for the secondary tail check below. Tag them with the primary
            // side (`!use_right`) so `absorb_filtered` never self-filters
            // right-primary cuts against earlier `emit_right` rounds.
            if !bounds.is_empty() {
                emit_filtered(!use_right, bounds.clone());
            }

            // Check in 1 RTT whether the secondary side has a tail past the
            // primary's end. When dense sizing already proved an empty upper
            // bound (`primary_miss_key`) on the primary side, a single
            // `max-keys=1` probe on the secondary side detects skewed tails
            // even on >=1M-key primaries where `bounds.last()` sits ~2.8 pages
            // before the true end (while costing 1 tiny probe instead of two
            // 1,000-key pages on equal-sized buckets).
            if left_has_run
                && right_has_run
                && let Some(last_left) = bounds.last().cloned()
            {
                let last_right = keys.to_right(&last_left);
                let sec_tail = if let Some(miss_left) = primary_miss_key {
                    let (sec_client, sec_bucket, sec_window, sec_prefix, sec_miss, sec_last) =
                        if use_right {
                            (
                                &left_client,
                                &left.bucket,
                                &left.window,
                                &left.prefix,
                                miss_left,
                                last_left,
                            )
                        } else {
                            let miss_right = keys.to_right(&miss_left);
                            (
                                &right_client,
                                &right.bucket,
                                &right.window,
                                &right.prefix,
                                miss_right,
                                last_right,
                            )
                        };
                    let has_sec_past_primary = single_key_probe(
                        sec_client,
                        sec_bucket,
                        sec_window,
                        sec_prefix.clone(),
                        Some(sec_miss),
                        timeout_secs,
                        false,
                    )
                    .await
                    .ok()
                    .flatten()
                    .is_some();
                    if has_sec_past_primary {
                        probe_tail_run(sec_client, sec_window, sec_prefix, &sec_last, timeout_secs)
                            .await
                    } else {
                        None
                    }
                } else {
                    let (left_tail, right_tail) = tokio::join!(
                        probe_tail_run(
                            &left_client,
                            &left.window,
                            &left.prefix,
                            &last_left,
                            timeout_secs
                        ),
                        probe_tail_run(
                            &right_client,
                            &right.window,
                            &right.prefix,
                            &last_right,
                            timeout_secs,
                        ),
                    );
                    if use_right {
                        (right_tail.is_none()).then_some(left_tail).flatten()
                    } else {
                        (left_tail.is_none()).then_some(right_tail).flatten()
                    }
                };
                if let Some(sec_run) = sec_tail {
                    let tail_mapped: Vec<String> = if use_right {
                        auto_hints::partition_flat_runs_emitting(
                            &[sec_run],
                            max_flat,
                            |p, sa| {
                                single_key_probe(
                                    &left_client,
                                    &left.bucket,
                                    &left.window,
                                    p,
                                    sa,
                                    timeout_secs,
                                    false,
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
                                single_key_probe(
                                    &right_client,
                                    &right.bucket,
                                    &right.window,
                                    p,
                                    sa,
                                    timeout_secs,
                                    false,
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
                    let added =
                        crate::tasks_s3::filter_non_redundant_boundaries(&bounds, &tail_mapped);
                    bounds.extend(added);
                    if let Some(sa) = left_sa {
                        bounds.retain(|b| b.as_str() > sa);
                    }
                    bounds.sort();
                    bounds.dedup();
                }
            }
            return bounds;
        }
    }

    // At least one side has prefix structure: refine both sides concurrently
    // and absorb final results through `early_state` so cross-side sliver
    // suppression matches every earlier emitted round.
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
    let _ = absorb_filtered(true, left_filtered);
    let _ = absorb_filtered(false, right_mapped);
    early_state
        .into_inner()
        .unwrap_or_else(|e| e.into_inner())
        .2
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
            )
            .await;
            let exact_leaf_prefixes = discovery.exact_leaf_prefixes && start_after.is_none();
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
            )
            .await;
            crate::tasks_s3::DiscoveryBatch {
                boundaries,
                exact_leaf_prefixes,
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
                |p, sa| single_key_probe(client, bucket, window, p, sa, timeout_secs, versions),
                tail_probe,
                emit,
            )
            .await
        }
        (first, _) => (
            discover_flat_boundaries_via_client(
                client,
                bucket,
                window,
                prefix,
                flat_target,
                first.or_else(|| start_after.map(str::to_string)),
                timeout_secs,
                versions,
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
            let cuts = if let Some(scale) = &tail.scale {
                auto_hints::partition_wide_prefix_tail_with_scale_emitting(
                    &tail.prefix,
                    first_key,
                    last_key,
                    *keys,
                    scale,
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
                .await
            } else {
                auto_hints::partition_wide_prefix_tail_emitting(
                    &tail.prefix,
                    first_key,
                    last_key,
                    *keys,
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
                .await
            };
            if !cuts.is_empty() {
                return cuts;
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

/// Bisect a flat key range into boundaries via single-key ListObjectsV2
/// probes on the given client. Shared by list-mode startup discovery and the
/// per-side diff hints resolver.
#[allow(clippy::too_many_arguments)]
pub async fn discover_flat_boundaries_via_client(
    client: &crate::s3::S3Client,
    bucket: &str,
    window: &Arc<Window>,
    prefix: &str,
    target: usize,
    first_key: Option<String>,
    timeout_secs: u64,
    versions: bool,
    emit: &(dyn Fn(&[String]) + Sync),
) -> Vec<String> {
    auto_hints::discover_flat_boundaries_emitting(
        prefix,
        target,
        first_key,
        |start_after| {
            single_key_probe(
                client,
                bucket,
                window,
                prefix.to_string(),
                start_after,
                timeout_secs,
                versions,
            )
        },
        emit,
    )
    .await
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
