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

/// Parameters for paired diff startup discovery.
pub struct DiffDiscoverySpec {
    pub left: DiffDiscoverySide,
    pub right: DiffDiscoverySide,
    pub keys: crate::tasks_s3::KeyMap,
    pub cfg: EngineConfig,
    pub no_auto_hints: bool,
    pub max_keys: Option<i32>,
    pub shared: crate::s3::S3Shared,
    pub g_state: core::GlobalState,
    pub side_bounds: Arc<crate::tasks_s3::DiffSideBounds>,
}

/// Parameters for single-side `list` startup discovery.
pub struct StartupListSpec<'a> {
    pub client: &'a crate::s3::S3Client,
    pub bucket: &'a str,
    pub prefix: &'a str,
    pub cfg: &'a EngineConfig,
    pub max_keys: Option<i32>,
    pub g_state: &'a core::GlobalState,
    pub window: &'a Arc<Window>,
    pub early: Option<&'a crate::tasks_s3::EarlyBoundaries>,
    pub structural_target: usize,
    pub flat_target: usize,
    pub versions: bool,
    pub latency_sized: bool,
    pub head_progress: Option<&'a core::HeadProgress>,
}

/// Per-side S3 probing context shared by `list` and `diff` discovery paths.
#[derive(Clone, Copy)]
struct ProbeSide<'a> {
    client: &'a crate::s3::S3Client,
    bucket: &'a str,
    window: &'a Arc<Window>,
    prefix: &'a str,
    start_after: Option<&'a str>,
    timeout_secs: u64,
    versions: bool,
    side_bound: Option<&'a Arc<crate::tasks_s3::SideBoundState>>,
}

impl<'a> ProbeSide<'a> {
    fn effective_targets(
        &self,
        base_structural: usize,
        base_flat: usize,
        latency_sized: bool,
    ) -> (usize, usize) {
        match self.window.latency_target() {
            Some(cap) if latency_sized => (
                base_structural.max(cap.saturating_mul(2).min(crate::window::AUTO_CEILING)),
                base_flat.max(cap.saturating_sub(1).min(crate::window::AUTO_CEILING - 1)),
            ),
            _ => (base_structural, base_flat),
        }
    }

    async fn discover_root(
        &self,
        target: usize,
        latency_sized: bool,
        emit: &(dyn Fn(&[String]) + Sync),
        head_progress: Option<&core::HeadProgress>,
    ) -> auto_hints::StartupDiscovery {
        auto_hints::discover_startup_boundaries_sized(
            auto_hints::DiscoveryRequest {
                client: self.client,
                bucket: self.bucket,
                prefix: self.prefix,
                start_after: self.start_after,
                target_boundaries: target,
                latency_sized,
                timeout_secs: self.timeout_secs,
                window: self.window,
                versions: self.versions,
                head_progress,
            },
            emit,
        )
        .await
    }

    /// Single-key probe under `prefix` strictly after `start_after`. When
    /// `record_eof` is true and querying the side's root prefix returns
    /// `Ok(None)`, records a proven EOF bound on `side_bound`.
    fn first_key(
        &self,
        prefix: String,
        start_after: Option<String>,
        record_eof: bool,
    ) -> impl std::future::Future<Output = Result<Option<String>, String>> + use<> {
        let client = self.client.clone();
        let bucket = self.bucket.to_string();
        let window = Arc::clone(self.window);
        let timeout_secs = self.timeout_secs;
        let versions = self.versions;
        let bound = (record_eof && !versions && !client.is_s3_express() && prefix == self.prefix)
            .then(|| self.side_bound.cloned())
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
            if let (Ok(None), Some(bounds)) = (&res, &bound) {
                match start_after.as_deref() {
                    Some(sa) if !sa.is_empty() => bounds.note_eof_after(sa),
                    _ => bounds.note_empty(),
                }
            }
            res
        }
    }

    /// Probe one page past `start_after` to detect a multi-page tail run.
    async fn probe_tail_run(&self, prefix: &str, start_after: &str) -> Option<auto_hints::FlatRun> {
        let out = crate::probe::send(self.window, self.timeout_secs, || async {
            let req = crate::s3::ListObjectsV2Request {
                prefix,
                start_after: Some(start_after),
                max_keys: Some(1000),
                summary_only: true,
                ..Default::default()
            };
            self.client.list_objects_v2(&req).await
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

    async fn finish_discovery(
        &self,
        discovery: auto_hints::StartupDiscovery,
        max_keys: Option<i32>,
        effective_structural: usize,
        effective_flat: usize,
        emit: &(dyn Fn(&[String]) + Sync),
    ) -> Vec<String> {
        if !discovery.boundaries.is_empty() {
            let tails = discovery.tails.clone();
            let refine_target = effective_structural
                .max(effective_flat)
                .max(discovery.boundaries.len() + discovery.flat_runs.len());
            if tails.is_empty() {
                self.refine_flat_leaves(discovery, refine_target, emit)
                    .await
            } else {
                let (mut boundaries, tail_cuts) = tokio::join!(
                    self.refine_flat_leaves(discovery, refine_target, emit),
                    self.bisect_tails(&tails, effective_flat, emit),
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
            self.finish_flat(discovery, effective_flat, emit).await.0
        }
    }

    async fn finish_flat(
        &self,
        discovery: auto_hints::StartupDiscovery,
        flat_target: usize,
        emit: &(dyn Fn(&[String]) + Sync),
    ) -> (Vec<String>, Option<String>) {
        match (discovery.root_first_key, discovery.root_last_key) {
            (Some(first_key), Some(last_key)) if discovery.root_page_keys >= 2 => {
                let run = auto_hints::FlatRun {
                    prefix: self.prefix.to_string(),
                    first_key,
                    last_key,
                    keys: discovery.root_page_keys,
                };
                let side = *self;
                let tail_probe =
                    (!self.versions).then_some(move |p: String, sa: String| async move {
                        side.probe_tail_run(&p, &sa).await
                    });
                auto_hints::partition_flat_runs_emitting_with_tail_probe(
                    &[run],
                    flat_target,
                    |p, sa| self.first_key(p, sa, true),
                    tail_probe,
                    emit,
                )
                .await
            }
            (first, _) => (
                auto_hints::discover_flat_boundaries_emitting(
                    self.prefix,
                    flat_target,
                    first.or_else(|| self.start_after.map(str::to_string)),
                    |sa| self.first_key(self.prefix.to_string(), sa, true),
                    emit,
                )
                .await,
                None,
            ),
        }
    }

    /// Bisect flat leaf runs found alongside CommonPrefix boundaries when
    /// structural discovery returned fewer boundaries than `flat_target`.
    async fn refine_flat_leaves(
        &self,
        discovery: auto_hints::StartupDiscovery,
        flat_target: usize,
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
        let side = *self;
        let tail_probe = (!self.versions).then_some(move |p: String, sa: String| async move {
            side.probe_tail_run(&p, &sa).await
        });
        boundaries.extend(
            auto_hints::partition_flat_runs_emitting_with_tail_probe(
                &runs,
                budget,
                |prefix, start_after| self.first_key(prefix, start_after, false),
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

    /// Partition the tails of truncated delimiter probes concurrently.
    async fn bisect_tails(
        &self,
        tails: &[auto_hints::TailRun],
        flat_target: usize,
        emit: &(dyn Fn(&[String]) + Sync),
    ) -> Vec<String> {
        if tails.is_empty() {
            return Vec::new();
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
                    let tail_run = auto_hints::FlatRun {
                        prefix: tail.prefix.clone(),
                        first_key: first_key.clone(),
                        last_key: last_key.clone(),
                        keys: *keys,
                    };
                    let cuts = auto_hints::partition_wide_prefix_tail_with_scale_emitting(
                        &tail_run,
                        &scale,
                        share,
                        |start_after| self.first_key(tail.prefix.clone(), start_after, false),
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
            // prefixes): up to 2 cheap delimiter pages finish 8k..10k prefix
            // buckets with zero blind probes; if still truncated past 10k,
            // grant full `share` to the bounded bisector.
            const TAIL_DELIM_MAX_PAGES: usize = 2;
            let mut after = tail.after.clone();
            let mut delim_cuts: Vec<String> = Vec::new();
            if !self.versions && tail.seen_prefixes >= 1000 {
                let mut extra_prefixes: Vec<String> = Vec::new();
                let mut token: Option<String> = None;
                let mut still_truncated = true;
                for _ in 0..TAIL_DELIM_MAX_PAGES {
                    let start_after_ref = token.is_none().then_some(after.as_str());
                    let token_ref = token.as_deref();
                    let resp = crate::probe::send(self.window, self.timeout_secs, || {
                        let client = self.client.clone();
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
            let mut cuts = auto_hints::discover_flat_boundaries_emitting(
                &tail.prefix,
                share,
                Some(after),
                |start_after| self.first_key(tail.prefix.clone(), start_after, false),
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
        let mut boundaries: Vec<String> = found.into_iter().flatten().collect();
        boundaries.sort();
        boundaries.dedup();
        boundaries
    }
}

/// Paired startup discovery for a range-aligned diff: runs structural root
/// discovery concurrently on both sides. When both sides are flat, runs flat
/// partitioning ONCE on the primary side (preferring the lower-latency non-empty
/// side, sized to the max of both sides' latency targets) — halving startup
/// probes, eliminating cross-side slivers, and finishing in 2 LAN RTTs on
/// asymmetric LAN-vs-WAN diffs. When either side has structure, refines both
/// sides concurrently and merges non-redundant boundaries into left key space.
pub fn diff_boundaries_pair(spec: DiffDiscoverySpec) -> crate::tasks_s3::LateBoundaries {
    if spec.no_auto_hints {
        return crate::tasks_s3::LateBoundaries::new(|_| async {
            crate::tasks_s3::DiscoveryBatch::default()
        });
    }
    crate::tasks_s3::LateBoundaries::new(move |early| async move {
        let g_state = spec.g_state.clone();
        let res = tokio::select! {
            batch = diff_boundaries_pair_inner(spec, &early) => Some(batch),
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
            let side = if from_left { &mut st.0 } else { &mut st.1 };
            side.extend(added.iter().cloned());
            side.sort();
            side.dedup();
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

struct DiffPairCtx<'a> {
    left: ProbeSide<'a>,
    right: ProbeSide<'a>,
    keys: &'a crate::tasks_s3::KeyMap,
    acc: &'a DiffBoundaryAccumulator<'a>,
}

impl<'a> DiffPairCtx<'a> {
    async fn probe_secondary_tail(
        &self,
        use_right: bool,
        last_left: String,
        primary_miss_key: Option<String>,
    ) -> Option<auto_hints::FlatRun> {
        let last_right = self.keys.to_right(&last_left);
        if let Some(miss_left) = primary_miss_key {
            let (sec, sec_miss, sec_last) = if use_right {
                (self.left, miss_left, last_left)
            } else {
                (self.right, self.keys.to_right(&miss_left), last_right)
            };
            let sec_probe = sec
                .first_key(sec.prefix.to_string(), Some(sec_miss), true)
                .await;
            if sec_probe.ok().flatten().is_some() {
                sec.probe_tail_run(sec.prefix, &sec_last).await
            } else {
                None
            }
        } else {
            let (left_tail, right_tail) = tokio::join!(
                self.left.probe_tail_run(self.left.prefix, &last_left),
                self.right.probe_tail_run(self.right.prefix, &last_right),
            );
            if use_right {
                right_tail.is_none().then_some(left_tail).flatten()
            } else {
                left_tail.is_none().then_some(right_tail).flatten()
            }
        }
    }

    async fn discover_single_primary_flat(
        &self,
        use_right: bool,
        both_have_runs: bool,
        primary_disc: auto_hints::StartupDiscovery,
        max_flat: usize,
    ) -> Vec<String> {
        let emit_left = |b: &[String]| self.acc.emit_left(b);
        let emit_right = |b: &[String]| self.acc.emit_right(b);
        let (mut bounds, primary_miss_key) = if use_right {
            let (right_bounds, right_miss) = self
                .right
                .finish_flat(primary_disc, max_flat, &emit_right)
                .await;
            let mapped = right_bounds
                .iter()
                .filter(|k| self.keys.holds_right(k))
                .map(|k| self.keys.to_left(k))
                .collect::<Vec<_>>();
            let mapped_miss = right_miss
                .filter(|k| self.keys.holds_right(k))
                .map(|k| self.keys.to_left(&k));
            (mapped, mapped_miss)
        } else {
            self.left
                .finish_flat(primary_disc, max_flat, &emit_left)
                .await
        };
        if let Some(sa) = self.left.start_after {
            bounds.retain(|b| b.as_str() > sa);
        }
        bounds.sort();
        bounds.dedup();
        if !bounds.is_empty() {
            self.acc.emit(!use_right, bounds.clone());
        }
        if both_have_runs
            && let Some(last_left) = bounds.last().cloned()
            && let Some(sec_run) = self
                .probe_secondary_tail(use_right, last_left, primary_miss_key)
                .await
        {
            let tail_mapped: Vec<String> = if use_right {
                auto_hints::partition_flat_runs_emitting(
                    &[sec_run],
                    max_flat,
                    |p, sa| self.left.first_key(p, sa, true),
                    &emit_left,
                )
                .await
            } else {
                auto_hints::partition_flat_runs_emitting(
                    &[sec_run],
                    max_flat,
                    |p, sa| self.right.first_key(p, sa, true),
                    &emit_right,
                )
                .await
                .iter()
                .filter(|k| self.keys.holds_right(k))
                .map(|k| self.keys.to_left(k))
                .collect()
            };
            let added = crate::tasks_s3::filter_non_redundant_boundaries(&bounds, &tail_mapped);
            bounds.extend(added);
            if let Some(sa) = self.left.start_after {
                bounds.retain(|b| b.as_str() > sa);
            }
            bounds.sort();
            bounds.dedup();
        }
        bounds
    }
}

async fn diff_boundaries_pair_inner(
    spec: DiffDiscoverySpec,
    early: &crate::tasks_s3::EarlyBoundaries,
) -> crate::tasks_s3::DiscoveryBatch {
    let DiffDiscoverySpec {
        left,
        right,
        keys,
        cfg,
        max_keys,
        shared,
        side_bounds,
        ..
    } = spec;
    let timeout_secs = cfg.s3.operation_timeout_secs;
    let (structural_target, flat_target) = startup_targets(cfg.runtime.max_concurrency);
    let left_client = crate::tasks_s3::build_s3_client(
        &shared,
        &left.bucket,
        Some(&left.region),
        left.endpoint.as_deref(),
        left.force_path_style,
    );
    let right_client = crate::tasks_s3::build_s3_client(
        &shared,
        &right.bucket,
        Some(&right.region),
        right.endpoint.as_deref(),
        right.force_path_style,
    );
    let left_sa = left.start_after.as_deref().filter(|s| !s.is_empty());
    let right_sa = right.start_after.as_deref().filter(|s| !s.is_empty());
    let left_side = ProbeSide {
        client: &left_client,
        bucket: &left.bucket,
        window: &left.window,
        prefix: &left.prefix,
        start_after: left_sa,
        timeout_secs,
        versions: false,
        side_bound: Some(&side_bounds.left),
    };
    let right_side = ProbeSide {
        client: &right_client,
        bucket: &right.bucket,
        window: &right.window,
        prefix: &right.prefix,
        start_after: right_sa,
        timeout_secs,
        versions: false,
        side_bound: Some(&side_bounds.right),
    };

    let acc = DiffBoundaryAccumulator::new(early, &keys, left_sa);
    let emit_left = |b: &[String]| acc.emit_left(b);
    let emit_right = |b: &[String]| acc.emit_right(b);

    let (left_disc, right_disc) = tokio::join!(
        left_side.discover_root(structural_target, true, &emit_left, None),
        right_side.discover_root(structural_target, true, &emit_right, None),
    );

    let side_is_empty = |d: &auto_hints::StartupDiscovery| {
        !d.root_page_truncated && d.root_page_keys == 0 && d.boundaries.is_empty()
    };
    // Pre-seed per-side key-space bounds from non-empty flat root discovery
    // immediately so disjoint flat diffs short-circuit empty opposite-side
    // ranges on the very first wave. Never call `note_empty()` from an advisory
    // `delimiter="/"` probe: only positive keys observed on a flat root page
    // prove `first_key` (and `eof_after` when untruncated).
    let preseed_side = |side: &ProbeSide<'_>, disc: &auto_hints::StartupDiscovery| {
        let Some(bound) = side.side_bound else {
            return;
        };
        if side.client.is_s3_express() || side.start_after.is_some() {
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
    preseed_side(&left_side, &left_disc);
    preseed_side(&right_side, &right_disc);

    // Exact leaf prefix union for multi-directory diffs (both depth-0 and
    // complete nested trees, with optional bounded root/ancestor direct files).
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

    let (l_struct, l_flat) = left_side.effective_targets(structural_target, flat_target, true);
    let (r_struct, r_flat) = right_side.effective_targets(structural_target, flat_target, true);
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
        let strict_sep = |lo: &str, hi: &str| -> String {
            // Pick a valid UTF-8 separator `lo <= sep < hi` as close to `hi` as
            // possible (trimming `hi`'s last scalar when still `>= lo`). Because
            // flat cuts are inclusive on the left `(.., sep]` and exclusive on
            // the right `(sep, ..]`, `sep < hi = upper_side.first_key` guarantees
            // `SideBoundState::interval_is_empty` proves every segment ending at
            // `<= sep` empty on `upper_side` with 0 cross-side requests.
            if let Some((last_idx, _)) = hi.char_indices().next_back() {
                let trimmed = &hi[..last_idx];
                if trimmed >= lo {
                    return trimmed.to_string();
                }
            }
            lo.to_string()
        };
        let disjoint_cut = if left_has_run
            && right_has_run
            && let (Some(lf), Some(ll), Some(rf), Some(rl)) = (
                left_disc.root_first_key.as_deref(),
                left_disc.root_last_key.as_deref(),
                right_disc.root_first_key.as_deref(),
                right_disc.root_last_key.as_deref(),
            ) {
            let rf_l = keys.to_left(rf);
            let rl_l = keys.to_left(rl);
            if ll < rf_l.as_str() {
                Some((false, strict_sep(ll, &rf_l)))
            } else if rl_l.as_str() < lf {
                Some((true, strict_sep(&rl_l, lf)))
            } else {
                None
            }
        } else {
            None
        };
        if let Some((from_left, cut)) = disjoint_cut {
            if !cut.is_empty() && left_sa.is_none_or(|sa| cut.as_str() > sa) {
                let batch = acc.absorb(from_left, vec![cut]);
                if !batch.is_empty() {
                    let _ = early.send(batch);
                }
            }
        } else {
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
            let pair = DiffPairCtx {
                left: left_side,
                right: right_side,
                keys: &keys,
                acc: &acc,
            };
            let primary_disc = if use_right { right_disc } else { left_disc };
            let bounds = pair
                .discover_single_primary_flat(
                    use_right,
                    left_has_run && right_has_run,
                    primary_disc,
                    max_flat,
                )
                .await;
            return crate::tasks_s3::DiscoveryBatch::boundaries(bounds);
        }
    }

    // Deduplicate identical structured flat leaves & tails across left/right.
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
        left_side.finish_discovery(left_disc, max_keys, max_struct, max_flat, &emit_left),
        right_side.finish_discovery(right_disc, max_keys, max_struct, max_flat, &emit_right),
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

/// Startup partitioning of one listing: structural discovery (up to
/// `structural_target` CommonPrefix boundaries), flat leaves bisected when
/// that finds too few, and single-key bisection of a flat namespace (up to
/// `flat_target` boundaries). Raced against Ctrl-C / SIGTERM so an interrupt
/// stops it at once: `None` then. With `versions` (`list --versions`) the
/// probes read ListObjectVersions, so keys with only a delete marker left
/// — which ListObjectsV2 does not see — are partitioned too.
pub async fn startup_boundaries(
    spec: StartupListSpec<'_>,
) -> Option<crate::tasks_s3::DiscoveryBatch> {
    let side = ProbeSide {
        client: spec.client,
        bucket: spec.bucket,
        window: spec.window,
        prefix: spec.prefix,
        start_after: None,
        timeout_secs: spec.cfg.s3.operation_timeout_secs,
        versions: spec.versions,
        side_bound: None,
    };
    let emit = |bounds: &[String]| {
        if let Some(tx) = spec.early
            && !bounds.is_empty()
        {
            let _ = tx.send(bounds.to_vec());
        }
    };
    tokio::select! {
        batch = async {
            let discovery = side
                .discover_root(spec.structural_target, spec.latency_sized, &emit, spec.head_progress)
                .await;
            if discovery.exact_leaf_prefixes
                && !spec.client.is_s3_express()
                && let Some(cuts) = build_exact_leaf_cuts(
                    discovery.boundaries.clone(),
                    discovery.exact_direct_keys.clone(),
                    spec.prefix,
                )
            {
                return crate::tasks_s3::DiscoveryBatch {
                    boundaries: cuts,
                    exact_leaf_prefixes: true,
                };
            }
            let (effective_structural, effective_flat) = side.effective_targets(
                spec.structural_target,
                spec.flat_target,
                spec.latency_sized,
            );
            let boundaries = side
                .finish_discovery(
                    discovery,
                    spec.max_keys,
                    effective_structural,
                    effective_flat,
                    &emit,
                )
                .await;
            crate::tasks_s3::DiscoveryBatch {
                boundaries,
                exact_leaf_prefixes: false,
            }
        } => Some(batch),
        _ = quit_requested(spec.g_state) => None,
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

/// Most tail runs bisected at startup (spread over those found).
const MAX_TAIL_RUNS: usize = 16;
