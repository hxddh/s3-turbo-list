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
        slots.saturating_mul(2).clamp(16, 512),
        slots.saturating_sub(1).clamp(1, 255),
    )
}

/// Resolves once the run has been asked to stop (Ctrl-C / SIGTERM set the
/// quit flag). Startup discovery races against it: its probe rounds run
/// before any segment task exists, so nothing else would notice the signal.
pub async fn quit_requested(g_state: &core::GlobalState) {
    g_state.quit_signalled().await
}

/// Key-space boundaries for one diff side from startup discovery, as in
/// list mode (diff takes no --hints-file). Empty means one segment.
///
/// `endpoint` and `force_path_style` are the side's own; `no_auto_hints`,
/// `delimiter` and `max_keys` are the run's `--no-auto-hints`,
/// `--delimiter` and `--max-keys`.
#[allow(clippy::too_many_arguments)]
pub async fn diff_side_boundaries(
    bucket: &str,
    region: Option<&str>,
    endpoint: Option<&str>,
    force_path_style: bool,
    prefix: &str,
    cfg: &EngineConfig,
    no_auto_hints: bool,
    delimiter: &str,
    max_keys: Option<i32>,
    shared: &crate::s3::S3Shared,
    g_state: &core::GlobalState,
    window: &Arc<Window>,
    early: &crate::tasks_s3::EarlyBoundaries,
) -> Vec<String> {
    diff_side_boundaries_from(
        bucket,
        region,
        endpoint,
        force_path_style,
        prefix,
        None,
        cfg,
        no_auto_hints,
        delimiter,
        max_keys,
        shared,
        g_state,
        window,
        early,
    )
    .await
}

/// Same as [`diff_side_boundaries`], starting discovery strictly after
/// `start_after` when resuming a diff from a checkpoint.
#[allow(clippy::too_many_arguments)]
pub async fn diff_side_boundaries_from(
    bucket: &str,
    region: Option<&str>,
    endpoint: Option<&str>,
    force_path_style: bool,
    prefix: &str,
    start_after: Option<&str>,
    cfg: &EngineConfig,
    no_auto_hints: bool,
    delimiter: &str,
    max_keys: Option<i32>,
    shared: &crate::s3::S3Shared,
    g_state: &core::GlobalState,
    window: &Arc<Window>,
    early: &crate::tasks_s3::EarlyBoundaries,
) -> Vec<String> {
    if no_auto_hints || !delimiter.is_empty() {
        return Vec::new();
    }

    // The side's own addressing: the run's config carries the left side's.
    let client = core::build_s3_client(shared, bucket, region, endpoint, force_path_style);
    // Sized as a listing is: a diff's ranges list and merge on their own,
    // so a side is cut as finely as it would be listed (the ranges are cut
    // at both sides' boundaries).
    let (structural, flat) = startup_targets(cfg.runtime.max_concurrency);
    startup_boundaries_from(
        &client,
        bucket,
        prefix,
        start_after,
        cfg,
        max_keys,
        g_state,
        window,
        Some(early),
        structural,
        flat,
        false,
        true,
    )
    .await
    .unwrap_or_default()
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
) -> Option<Vec<String>> {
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
) -> Option<Vec<String>> {
    let timeout_secs = cfg.s3.operation_timeout_secs;
    let start_after = start_after.filter(|s| !s.is_empty());
    // Each round's boundaries so far go to the listing at once (see
    // `LateBoundaries`); the full set is the return value.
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
        mut boundaries = async {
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
            let (effective_structural, effective_flat) = match window.latency_target() {
                Some(cap) if latency_sized => (
                    structural_target.max(cap.saturating_mul(2).min(512)),
                    flat_target.max(cap.saturating_sub(1).min(511)),
                ),
                _ => (structural_target, flat_target),
            };
            if !discovery.boundaries.is_empty() {
                let tails = discovery.tails.clone();
                // Flat runs share the structural budget (about two segments
                // per slot), not the flat one (one per slot): structure
                // already used part of that, and 20 equal directories with 11
                // cuts between them left nine 50-page segments listing
                // serially while the rest of the run sat idle. Every run gets
                // at least one cut for the same reason. (One segment per slot
                // was measured: a diff, which runs at most 32 segments a side,
                // took twice as long on its larger, later segments.)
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
                        &emit,
                    )
                    .await
                } else {
                    // Flat leaves and truncated tails probe disjoint key
                    // spaces: run them concurrently to cut startup RTTs.
                    let (mut boundaries, tail_cuts) = tokio::join!(
                        refine_flat_leaves(
                            client,
                            bucket,
                            window,
                            discovery,
                            refine_target,
                            timeout_secs,
                            versions,
                            &emit,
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
                        ),
                    );
                    boundaries.extend(tail_cuts);
                    boundaries.sort();
                    boundaries.dedup();
                    boundaries
                }
            } else if discovery.is_single_page_listing(max_keys) {
                // The probe's page was not truncated and held no
                // CommonPrefixes, and this run's page size returns those keys
                // in one request too: bisecting would cost more requests than
                // the listing.
                info!("Startup discovery found a single-page listing — using single-segment listing");
                Vec::new()
            } else {
                info!("Startup discovery found no prefix structure — bisecting flat key space");
                match (discovery.root_first_key, discovery.root_last_key) {
                    // The root page is a page of the flat run the whole
                    // listing is: size and cut it in two rounds.
                    (Some(first_key), Some(last_key)) if discovery.root_page_keys >= 2 => {
                        // Without `-c`, as many segments as the latency the
                        // root page and the sizing round showed calls for
                        // in flight: the window opens to that soon after,
                        // and segments listing a page a round trip are what
                        // fill it (at 200 ms, 99 segments of 10 pages each
                        // left it two-thirds empty until runtime splits).
                        let flat_target = match window.latency_target() {
                            Some(cap) if latency_sized => flat_target.max(cap.saturating_sub(1)),
                            _ => flat_target,
                        };
                        let run = auto_hints::FlatRun {
                            prefix: prefix.to_string(),
                            first_key,
                            last_key,
                            keys: discovery.root_page_keys,
                        };
                        auto_hints::partition_flat_runs_emitting(
                            &[run],
                            flat_target,
                            |p, start_after| {
                                single_key_probe(client, bucket, window, p, start_after, timeout_secs, versions)
                            },
                            emit,
                        )
                        .await
                    }
                    (first, _) => {
                        discover_flat_boundaries_via_client(
                            client,
                            bucket,
                            window,
                            prefix,
                            flat_target,
                            first.or_else(|| start_after.map(str::to_string)),
                            timeout_secs,
                            versions,
                        )
                        .await
                    }
                }
            }
        } => {
            if let Some(sa) = start_after {
                boundaries.retain(|b| b.as_str() > sa);
            }
            Some(boundaries)
        }
        _ = quit_requested(g_state) => None,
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
    boundaries.extend(
        auto_hints::partition_flat_runs_emitting(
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
            emit,
        )
        .await,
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
/// `flat_target`; the tails run concurrently.
pub async fn bisect_tails(
    client: &crate::s3::S3Client,
    bucket: &str,
    window: &Arc<Window>,
    mut boundaries: Vec<String>,
    tails: &[auto_hints::TailRun],
    flat_target: usize,
    timeout_secs: u64,
    versions: bool,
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
    let found = futures::future::join_all(tails.iter().map(|tail| {
        auto_hints::discover_flat_boundaries(
            &tail.prefix,
            share,
            Some(tail.after.clone()),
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
        )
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
pub async fn discover_flat_boundaries_via_client(
    client: &crate::s3::S3Client,
    bucket: &str,
    window: &Arc<Window>,
    prefix: &str,
    target: usize,
    first_key: Option<String>,
    timeout_secs: u64,
    versions: bool,
) -> Vec<String> {
    auto_hints::discover_flat_boundaries(prefix, target, first_key, |start_after| {
        single_key_probe(
            client,
            bucket,
            window,
            prefix.to_string(),
            start_after,
            timeout_secs,
            versions,
        )
    })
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
