use std::collections::BTreeSet;

// ── Startup structural discovery ───────────────────────────
//
// First-run hints without any user action: a small BFS of delimiter
// probes (one ListObjectsV2 page each) discovers real CommonPrefix
// boundaries so the run starts with parallel segments instead of the
// single-segment fallback. Every run discovers afresh: nothing is cached,
// and a --resume run lists the ranges its checkpoint records instead.

/// Maximum BFS depth for broad startup discovery probes.
const STARTUP_DISCOVERY_MAX_DEPTH: usize = 3;
/// Maximum BFS depth when following a narrow deep prefix chain (e.g.
/// `env/region/table/year/month/day/`) where each level has few children.
const STARTUP_DISCOVERY_NARROW_MAX_DEPTH: usize = 8;
/// Frontier width at or below which a level counts as a narrow chain.
const STARTUP_DISCOVERY_NARROW_WIDTH: usize = 8;
/// Minimum probes in a BFS level before applying quorum straggler cutoff.
const STARTUP_QUORUM_MIN_LEVEL: usize = 16;
/// Extra grace time given to the final 5% stragglers once 95% of a large
/// BFS wave has answered and the target boundary count is already satisfied.
const STARTUP_QUORUM_GRACE: std::time::Duration = std::time::Duration::from_millis(500);
/// Maximum delimiter probes issued per BFS level.
const STARTUP_DISCOVERY_MAX_PROBES_PER_LEVEL: usize = 64;
/// Pages the root probe follows when its CommonPrefixes do not fit in one
/// page (more than ~1,000 top-level prefixes, or an endpoint with smaller
/// pages).  Pages are sequential, so this bounds the added startup latency;
/// whatever remains past them is bisected as a tail run (see `TailRun`).
const STARTUP_DISCOVERY_ROOT_MAX_PAGES: usize = 8;

/// Outcome of startup structural discovery.
pub struct StartupDiscovery {
    /// Sorted boundary list; empty means no structure was found (flat
    /// namespace) and the caller should partition or fall back to one segment.
    pub boundaries: Vec<String>,
    /// Whether the root probe's page was truncated.  An untruncated root page
    /// with no CommonPrefixes means the whole listing came back in that one
    /// page: there is nothing to partition, and probing for cut points would
    /// cost far more requests than the listing itself.
    pub root_page_truncated: bool,
    /// Keys the root probe's page returned.  The probe uses the provider's
    /// default page size, so a run with a smaller `--max-keys` paginates over
    /// the same keys and is *not* single-page — the caller compares this
    /// against its configured page size before taking that shortcut.
    pub root_page_keys: usize,
    /// Flat runs of keys more than a page long that CommonPrefix boundaries
    /// alone cannot split: flat directories below the root (`data/part-…`
    /// under a single top-level `data/`), and files listed next to
    /// subdirectories (`obj-…` beside `logs/`).  The caller bisects them
    /// when discovery found fewer boundaries than it wants.
    pub flat_runs: Vec<FlatRun>,
    /// First key of the root page when it held no CommonPrefixes (a flat
    /// namespace): flat bisection anchors on it instead of spending a
    /// `max-keys=1` round-trip to find it.
    pub root_first_key: Option<String>,
    /// Last key of that page, with `root_page_keys`: the page a flat
    /// namespace is sized and cut from.
    pub root_last_key: Option<String>,
    /// Probed prefixes whose CommonPrefix listing was cut short (still
    /// truncated after the pages followed): the key space after the last
    /// entry seen holds structure discovery never saw, and without these it
    /// would be one segment however large.
    pub tails: Vec<TailRun>,
    /// `true` when discovery proved a complete, untruncated cover of the key
    /// space by pairwise prefix-free leaf directories (`boundaries`) plus all
    /// direct keys at expanded ancestors (`exact_direct_keys`) without capping
    /// — allowing segments to scope `prefix = boundary` with zero boundary
    /// overshoot.
    pub exact_leaf_prefixes: bool,
    /// Direct non-prefix keys observed at the root or expanded ancestor levels
    /// when `exact_leaf_prefixes` is `true` (or on a small untruncated
    /// prefix-free root page), capped at `MAX_EXACT_DIRECT_KEYS` so exact leaf
    /// scoping never misses root/ancestor files like `_SUCCESS` or `README.md`.
    pub exact_direct_keys: Vec<String>,
}

/// Maximum number of direct root/ancestor keys captured for exact leaf-prefix
/// scoping before falling back to open-range listing.
pub(crate) const MAX_EXACT_DIRECT_KEYS: usize = 64;

/// The unseen rest of a truncated delimiter probe: every key under `prefix`
/// after `after` (the last CommonPrefix or key the probe returned).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TailRun {
    pub prefix: String,
    pub after: String,
    /// Number of CommonPrefixes already discovered under `prefix` before truncation.
    pub(crate) seen_prefixes: usize,
    /// When a full truncated prefix page (`>= 500` CommonPrefixes) follows a
    /// numeric/hex `RunScale`, retain `(first_prefix, last_prefix, count)` so
    /// tail partitioning can use O(1)-RTT `partition_flat_runs_emitting`
    /// instead of multi-RTT open-ended bisection.
    pub scale_sample: Option<(String, String, usize)>,
    /// Pre-resolved `RunScale` inferred across ALL Page-1 `CommonPrefixes`
    /// (unioning character families so hex/base36 pages whose endpoints happen
    /// to be all digits like `0000/`..`0200/` are not misclassified as decimal).
    pub(crate) scale: Option<crate::flat_cut::RunScale>,
}

/// Detect a full truncated page of numeric/hex CommonPrefixes (`>= 500`
/// entries whose Page-1 prefixes share a [`crate::flat_cut::RunScale`],
/// such as `0000/`..`03e7/` or `0000/`..`0200/` of a hex bucket).
fn wide_prefix_scale_sample(
    parent: &str,
    prefixes: &[String],
) -> Option<((String, String, usize), crate::flat_cut::RunScale)> {
    if prefixes.len() < 500 {
        return None;
    }
    let first = prefixes.first()?;
    let last = prefixes.last()?;
    let scale = crate::flat_cut::RunScale::from_samples(prefixes, parent)?;
    Some(((first.clone(), last.clone(), prefixes.len()), scale))
}

/// One page of a flat run of keys, as startup discovery saw it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlatRun {
    /// Prefix the run is bisected under: the flat directory itself, or, for
    /// files listed next to CommonPrefixes, the text those files share
    /// before their number (`obj-`), so bisection stays among the files
    /// instead of cutting across the subdirectories as well.
    pub prefix: String,
    /// First `<Contents>` key of the page.
    pub first_key: String,
    /// Last `<Contents>` key of the page.
    pub last_key: String,
    /// `<Contents>` the page held.
    pub keys: usize,
}

impl StartupDiscovery {
    /// Whether the run will list everything in a single request, so there is
    /// nothing worth partitioning.  Requires both that the probe's page held
    /// the whole listing and that the run's own page size (`--max-keys`, when
    /// set below the provider default) is large enough to return it in one
    /// page — otherwise the run paginates over those same keys and does want
    /// segments.
    pub fn is_single_page_listing(&self, max_keys: Option<i32>) -> bool {
        if self.root_page_truncated || !self.boundaries.is_empty() {
            return false;
        }
        match max_keys {
            Some(limit) => limit >= 0 && (limit as usize) >= self.root_page_keys,
            None => true,
        }
    }
}

/// Parameters for [`discover_startup_boundaries_sized`].
pub struct DiscoveryRequest<'a> {
    pub client: &'a crate::s3::S3Client,
    pub bucket: &'a str,
    pub prefix: &'a str,
    pub start_after: Option<&'a str>,
    pub target_boundaries: usize,
    pub latency_sized: bool,
    pub timeout_secs: u64,
    pub window: &'a std::sync::Arc<crate::window::Window>,
    pub versions: bool,
    pub head_progress: Option<&'a crate::core::HeadProgress>,
}

/// Discover key-space boundaries by probing real CommonPrefixes, scaling the
/// structural boundary cap dynamically with `window.latency_target()` when
/// `latency_sized` is true (auto-concurrency mode on high-latency WAN endpoints)
/// once Page 1 reveals the endpoint's real RTT.
pub async fn discover_startup_boundaries_sized(
    req: DiscoveryRequest<'_>,
    emit: &(dyn Fn(&[String]) + Sync),
) -> StartupDiscovery {
    let DiscoveryRequest {
        client,
        bucket,
        prefix,
        start_after,
        target_boundaries,
        latency_sized,
        timeout_secs,
        window,
        versions,
        head_progress,
    } = req;
    let root_start_after = start_after.filter(|s| !s.is_empty()).map(str::to_string);
    let target_window = std::sync::Arc::clone(window);
    let dynamic_target = move || -> usize {
        if latency_sized && let Some(cap) = target_window.latency_target() {
            return target_boundaries.max(cap.saturating_mul(2).min(crate::window::AUTO_CEILING));
        }
        target_boundaries
    };
    let early_target_window = std::sync::Arc::clone(window);
    let first_key_probe = {
        let client = client.clone();
        let window = std::sync::Arc::clone(window);
        let bucket = bucket.to_string();
        let root_start_after = root_start_after.clone();
        move |p: String| {
            let client = client.clone();
            let window = std::sync::Arc::clone(&window);
            let bucket = bucket.clone();
            let sa = root_start_after
                .as_ref()
                .filter(|sa| sa.starts_with(&p))
                .cloned();
            async move {
                crate::probe::first_key(
                    &window,
                    timeout_secs,
                    &client,
                    &bucket,
                    &p,
                    sa.as_deref(),
                    versions,
                )
                .await
            }
        }
    };
    discover_with_paged_probe(
        prefix,
        &dynamic_target,
        emit,
        |p, max_pages| {
            let client = client.clone();
            let window = std::sync::Arc::clone(window);
            let early_window = std::sync::Arc::clone(&early_target_window);
            let bucket = bucket.to_string();
            let page_start_after = root_start_after
                .as_ref()
                .filter(|sa| sa.starts_with(&p))
                .cloned();
            async move {
                let compute_early_cap = || {
                    if latency_sized {
                        early_window
                            .latency_target()
                            .map_or(target_boundaries, |c| {
                                target_boundaries
                                    .max(c.saturating_mul(2).min(crate::window::AUTO_CEILING))
                            })
                    } else {
                        target_boundaries
                    }
                };
                if versions {
                    return versions_probe_page(
                        &VersionsProbeEnv {
                            client: &client,
                            bucket: &bucket,
                            window: &window,
                            timeout_secs,
                        },
                        &p,
                        page_start_after.as_deref(),
                        max_pages,
                        &|first_page_prefixes| {
                            let mut early_bounds = first_page_prefixes.to_vec();
                            early_bounds.sort();
                            early_bounds.dedup();
                            emit(&cap_boundaries(early_bounds, compute_early_cap()));
                        },
                    )
                    .await;
                }
                let mut prefixes: Vec<String> = Vec::new();
                let mut total_keys = 0usize;
                let mut direct_keys: Vec<String> = Vec::new();
                let mut first: Option<String> = None;
                let mut last: Option<String> = None;
                let mut token: Option<String> = None;
                let mut pages = 0usize;
                loop {
                    let response = crate::probe::send(&window, timeout_secs, || {
                        let client = client.clone();
                        let req = crate::s3::ListObjectsV2Request {
                            prefix: &p,
                            start_after: if token.is_none() {
                                page_start_after.as_deref()
                            } else {
                                None
                            },
                            continuation_token: token.as_deref(),
                            delimiter: Some("/"),
                            max_keys: None,
                            summary_only: true,
                            want_trace_headers: false,
                        };
                        async move { client.list_objects_v2(&req).await }
                    })
                    .await?;
                    pages += 1;
                    let page = response.page;
                    let keys = page.objects.len();
                    let first_key = page.objects.first_key().map(str::to_string);
                    let last_key = page.objects.last_key().map(str::to_string);
                    total_keys += keys;
                    if total_keys <= MAX_EXACT_DIRECT_KEYS {
                        for i in 0..keys {
                            direct_keys.push(page.objects.key(i).to_string());
                        }
                    } else if !direct_keys.is_empty() {
                        direct_keys.clear();
                    }
                    if first.is_none() {
                        first = first_key;
                    }
                    if last_key.is_some() {
                        last = last_key;
                    }
                    let page_prefixes = page.common_prefixes;
                    let truncated = page.is_truncated;
                    let more = !page_prefixes.is_empty();
                    token = page.next_continuation_token;
                    let wide_scale_page1 = pages == 1
                        && truncated
                        && total_keys <= 4
                        && wide_prefix_scale_sample(&p, &page_prefixes).is_some();
                    let will_continue = truncated
                        && more
                        && pages < max_pages
                        && token.is_some()
                        && !wide_scale_page1;
                    if will_continue && pages == 1 {
                        let mut early_bounds = page_prefixes.clone();
                        early_bounds.sort();
                        early_bounds.dedup();
                        emit(&cap_boundaries(early_bounds, compute_early_cap().min(8)));
                    }
                    prefixes.extend(page_prefixes);
                    if will_continue {
                        continue;
                    }
                    if truncated {
                        direct_keys.clear();
                    }
                    break Ok(ProbePage {
                        prefixes,
                        truncated,
                        keys: total_keys,
                        first_key: first,
                        last_key: last,
                        direct_keys,
                    });
                }
            }
        },
        Some(&first_key_probe),
        head_progress,
    )
    .await
}

struct VersionsProbeEnv<'a> {
    client: &'a crate::s3::S3Client,
    bucket: &'a str,
    window: &'a crate::window::Window,
    timeout_secs: u64,
}

/// The structural probe of a `list --versions` run: the same pages over
/// ListObjectVersions, whose keys include those with only a delete marker
/// left (a namespace of deleted keys is empty to ListObjectsV2, and would
/// list as one segment). Keys are counted in versions, as its listing pages
/// are.
async fn versions_probe_page(
    env: &VersionsProbeEnv<'_>,
    prefix: &str,
    start_after: Option<&str>,
    max_pages: usize,
    early_emit: &(dyn Fn(&[String]) + Sync),
) -> Result<ProbePage, String> {
    let mut page = ProbePage {
        prefixes: Vec::new(),
        truncated: false,
        keys: 0,
        first_key: None,
        last_key: None,
        direct_keys: Vec::new(),
    };
    let (mut key_marker, mut version_marker): (Option<String>, Option<String>) = (
        start_after.filter(|s| !s.is_empty()).map(str::to_string),
        None,
    );
    for pages in 1.. {
        let got = crate::probe::versions_page(
            env.window,
            env.timeout_secs,
            env.client,
            env.bucket,
            crate::probe::VersionsQuery {
                prefix,
                delimiter: Some("/"),
                key_marker: key_marker.as_deref(),
                version_marker: version_marker.as_deref(),
                max_keys: None,
            },
        )
        .await?;
        page.keys += got.rows;
        if page.keys <= MAX_EXACT_DIRECT_KEYS {
            page.direct_keys.extend(got.keys.iter().cloned());
        } else if !page.direct_keys.is_empty() {
            page.direct_keys.clear();
        }
        if page.first_key.is_none() {
            page.first_key = got.keys.first().cloned();
        }
        if let Some(last) = got.keys.last() {
            page.last_key = Some(last.clone());
        }
        page.truncated = got.truncated;
        let more = !got.prefixes.is_empty();
        let advanced = got.next_key_marker.is_some()
            && (got.next_key_marker != key_marker || got.next_version_marker != version_marker);
        let wide_scale_page1 = pages == 1
            && got.truncated
            && page.keys <= 4
            && wide_prefix_scale_sample(prefix, &got.prefixes).is_some();
        let will_continue =
            got.truncated && more && pages < max_pages && advanced && !wide_scale_page1;
        if will_continue && pages == 1 {
            early_emit(&got.prefixes);
        }
        page.prefixes.extend(got.prefixes);
        if !will_continue {
            break;
        }
        key_marker = got.next_key_marker;
        version_marker = got.next_version_marker;
    }
    if page.truncated {
        page.direct_keys.clear();
    } else {
        page.direct_keys.sort();
        page.direct_keys.dedup();
    }
    Ok(page)
}

/// One structural probe's page: the CommonPrefixes it found and whether more
/// pages follow.
pub struct ProbePage {
    pub prefixes: Vec<String>,
    pub truncated: bool,
    pub keys: usize,
    /// First `<Contents>` key of the page, if any.
    pub first_key: Option<String>,
    /// Last `<Contents>` key of the page, if any.
    pub last_key: Option<String>,
    /// Direct non-prefix keys returned on an untruncated page when
    /// `keys <= MAX_EXACT_DIRECT_KEYS`.
    pub direct_keys: Vec<String>,
}

/// The flat run a probed page shows, if it is worth bisecting: the page was
/// truncated (more keys follow) and holds at least two keys to size the run
/// by.  A page without CommonPrefixes below the root is a flat directory.  A
/// page with them lists its own files among the subdirectories; those files
/// form a run only when they share text past the parent prefix (`obj-` in
/// `obj-000000123.snappy.parquet`), which is then what bisection stays under.
/// The root page of a flat namespace is not a run here: the caller bisects
/// the whole listing then.
fn flat_run(parent: &str, depth: usize, page: &ProbePage) -> Option<FlatRun> {
    if !page.truncated || page.keys < 2 {
        return None;
    }
    let (first_key, last_key) = (page.first_key.clone()?, page.last_key.clone()?);
    let prefix = if page.prefixes.is_empty() {
        if depth == 0 {
            return None;
        }
        parent.to_string()
    } else {
        let scope = crate::flat_cut::RunScale::new(&first_key, &last_key, parent)?.scope;
        if scope.len() <= parent.len() {
            return None;
        }
        scope
    };
    Some(FlatRun {
        prefix,
        first_key,
        last_key,
        keys: page.keys,
    })
}

/// BFS over CommonPrefixes with a page budget per probe: the root probe may
/// follow up to `STARTUP_DISCOVERY_ROOT_MAX_PAGES` pages, deeper probes one.
/// The boundaries found so far are handed to `emit` after each level, so the
/// listing can fan out a round trip in instead of after the whole discovery.
async fn discover_with_paged_probe<F, Fut, FK, FKFut>(
    prefix: &str,
    target_fn: &(dyn Fn() -> usize + Sync),
    emit: &(dyn Fn(&[String]) + Sync),
    probe: F,
    first_key_probe: Option<&FK>,
    head_progress: Option<&crate::core::HeadProgress>,
) -> StartupDiscovery
where
    F: Fn(String, usize) -> Fut,
    Fut: std::future::Future<Output = Result<ProbePage, String>>,
    FK: Fn(String) -> FKFut,
    FKFut: std::future::Future<Output = Result<Option<String>, String>>,
{
    let mut boundaries: BTreeSet<String> = BTreeSet::new();
    let mut expanded_ancestors: std::collections::HashSet<String> =
        std::collections::HashSet::new();
    let mut exact_direct_keys: BTreeSet<String> = BTreeSet::new();
    let mut tree_complete = true;
    let mut frontier: Vec<String> = vec![prefix.to_string()];
    let mut probed: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut fast_forwarded = false;
    let mut fast_forward_wave = false;
    // Assume more pages until the root probe says otherwise: a failed probe
    // must not be read as "this bucket is tiny".
    let mut root_page_truncated = true;
    let mut root_page_keys = 0usize;
    let mut flat_runs: Vec<FlatRun> = Vec::new();
    let mut root_first_key: Option<String> = None;
    let mut root_last_key: Option<String> = None;
    let mut tails: Vec<TailRun> = Vec::new();
    let mut emitted = 0usize;
    let mut prev_branching_factor: usize = 0;
    let mut small_tree_cap: Option<usize> = None;

    for depth in 0..STARTUP_DISCOVERY_NARROW_MAX_DEPTH {
        let was_fast_forward_wave = fast_forward_wave;
        fast_forward_wave = false;
        let target_boundaries = target_fn();
        if frontier.is_empty() || boundaries.len() >= target_boundaries {
            break;
        }
        if depth >= STARTUP_DISCOVERY_MAX_DEPTH && frontier.len() > STARTUP_DISCOVERY_NARROW_WIDTH {
            break;
        }
        // Live Segment-0 progress feedback: prune prefixes already swept past by
        // Segment 0, and stop deeper BFS early when Segment 0 has already covered
        // a large fraction of this level in a handful of pages (small date trees).
        if depth >= 1
            && let Some(hp) = head_progress
        {
            let (pages, cursor) = hp.snapshot();
            if pages >= 1 && !cursor.is_empty() {
                let before = frontier.len();
                frontier
                    .retain(|p| p.as_str() >= cursor.as_str() || cursor.starts_with(p.as_str()));
                let passed = before.saturating_sub(frontier.len());
                if passed > 0 {
                    tree_complete = false;
                }
                if frontier.is_empty() {
                    boundaries.retain(|b| b.as_str() > cursor.as_str());
                    small_tree_cap = Some(2);
                    break;
                }
                if passed >= 2 {
                    let est_rem = (pages as usize)
                        .saturating_mul(frontier.len())
                        .div_ceil(passed)
                        .max(1);
                    if est_rem <= 8 {
                        boundaries.retain(|b| b.as_str() > cursor.as_str());
                        small_tree_cap = Some(est_rem.max(2));
                        break;
                    }
                }
            }
        }
        let max_probes_this_level =
            if depth >= 2 && !was_fast_forward_wave && prev_branching_factor >= 4 {
                if tree_complete && !root_page_truncated && frontier.len() <= 16 {
                    // Complete small intermediate level (e.g. 10 months under a single
                    // year): probe all siblings in 1 RTT so exact leaf scoping covers
                    // 100% of the tree with zero boundary overshoot.
                    frontier.len()
                } else {
                    let need = target_boundaries.saturating_sub(boundaries.len());
                    need.div_ceil(prev_branching_factor)
                        .clamp(4, 16)
                        .min(STARTUP_DISCOVERY_MAX_PROBES_PER_LEVEL)
                }
            } else {
                STARTUP_DISCOVERY_MAX_PROBES_PER_LEVEL
            };
        // Probe a spread of the level, not its first prefixes: those all sit
        // at the start of the key space.
        let pre_spread_len = frontier.len();
        let level = spread(std::mem::take(&mut frontier), max_probes_this_level);
        if level.len() < pre_spread_len {
            tree_complete = false;
        }
        for p in &level {
            probed.insert(p.clone());
        }
        let pages = if depth == 0 {
            STARTUP_DISCOVERY_ROOT_MAX_PAGES
        } else {
            1
        };
        let level_len = level.len();
        let quorum_count = (level_len * 19).div_ceil(20); // 95%
        let mut results: Vec<Option<Result<ProbePage, String>>> =
            (0..level_len).map(|_| None).collect();
        let mut in_flight: futures_util::stream::FuturesUnordered<_> = level
            .iter()
            .enumerate()
            .map(|(i, p)| {
                let fut = probe(p.clone(), pages);
                async move { (i, fut.await) }
            })
            .collect();
        let mut answered = 0usize;
        let mut quorum_deadline: Option<tokio::time::Instant> = None;
        let mut level_prefixes_seen = 0usize;
        while answered < level_len {
            let next = match quorum_deadline {
                Some(dl) => {
                    match tokio::time::timeout_at(dl, futures_util::StreamExt::next(&mut in_flight))
                        .await
                    {
                        Ok(item) => item,
                        Err(_) => break, // Drop final slow stragglers after quorum grace.
                    }
                }
                None => futures_util::StreamExt::next(&mut in_flight).await,
            };
            let Some((idx, res)) = next else {
                break;
            };
            if let Ok(page) = &res {
                level_prefixes_seen += page.prefixes.len();
            }
            results[idx] = Some(res);
            answered += 1;
            if quorum_deadline.is_none()
                && level_len >= STARTUP_QUORUM_MIN_LEVEL
                && answered >= quorum_count
                && boundaries.len() + level_prefixes_seen >= target_fn()
            {
                quorum_deadline = Some(tokio::time::Instant::now() + STARTUP_QUORUM_GRACE);
            }
        }
        drop(in_flight);
        if answered < level_len {
            tree_complete = false;
        }
        for (parent, result) in level.iter().zip(results) {
            let Some(result) = result else {
                tree_complete = false;
                continue;
            };
            match result {
                Ok(page) => {
                    if depth == 0 {
                        root_page_truncated = page.truncated;
                        root_page_keys = page.keys;
                        // Without CommonPrefixes, the page starts with the
                        // listing's first key (a CommonPrefix could sort
                        // before it).
                        if page.prefixes.is_empty() {
                            root_first_key = page.first_key.clone();
                            root_last_key = page.last_key.clone();
                        }
                    }
                    flat_runs.extend(flat_run(parent, depth, &page));
                    // A truncated page with structure: what follows its last
                    // entry was never seen.
                    let mut wide_scale_root = false;
                    if page.truncated && !page.prefixes.is_empty() {
                        let (scale_sample, scale) = (level_len == 1 && page.keys <= 4)
                            .then(|| wide_prefix_scale_sample(parent, &page.prefixes))
                            .flatten()
                            .map_or((None, None), |(s, sc)| (Some(s), Some(sc)));
                        let last_prefix = page.prefixes.iter().max();
                        let after = match (last_prefix, page.last_key.as_ref()) {
                            (Some(p), Some(k)) => p.max(k).clone(),
                            (Some(p), None) => p.clone(),
                            (None, Some(k)) => k.clone(),
                            (None, None) => String::new(),
                        };
                        if !after.is_empty() {
                            if scale_sample.is_some() {
                                wide_scale_root = true;
                            }
                            tails.push(TailRun {
                                prefix: parent.clone(),
                                after,
                                seen_prefixes: page.prefixes.len(),
                                scale_sample,
                                scale,
                            });
                        }
                    }
                    if page.truncated || wide_scale_root {
                        tree_complete = false;
                    } else if depth == 0 || !page.prefixes.is_empty() {
                        // This node is being replaced by its child prefixes (or
                        // is the root); capture all direct keys here so exact
                        // leaf scoping never omits direct root/ancestor files.
                        if page.keys > MAX_EXACT_DIRECT_KEYS || page.direct_keys.len() != page.keys
                        {
                            tree_complete = false;
                        } else if tree_complete {
                            for k in &page.direct_keys {
                                exact_direct_keys.insert(k.clone());
                            }
                            if exact_direct_keys.len() > MAX_EXACT_DIRECT_KEYS {
                                tree_complete = false;
                            }
                            if depth > 0 && !page.prefixes.is_empty() {
                                expanded_ancestors.insert(parent.clone());
                            }
                        }
                    }
                    if wide_scale_root {
                        // Wide numeric/hex top-level prefix series (e.g.
                        // `0000/`..`ffff/`): emit a light spread of Page-1
                        // prefixes so listing starts immediately on the head
                        // while `bisect_tails` partitions the entire space via
                        // `RunScale` in 1-2 RTTs instead of hogging all
                        // boundary slots in the first 1.5% of the bucket.
                        for child in spread(page.prefixes, 16) {
                            boundaries.insert(child);
                        }
                    } else {
                        for child in &page.prefixes {
                            boundaries.insert(child.clone());
                        }
                        for child in page.prefixes {
                            if !probed.contains(&child) {
                                frontier.push(child);
                            }
                        }
                    }
                }
                Err(e) => {
                    tree_complete = false;
                    log::warn!(
                        "Startup discovery probe failed at depth {} for prefix '{}': {}",
                        depth,
                        parent,
                        e
                    );
                }
            }
        }
        if was_fast_forward_wave && boundaries.len() >= 16 {
            // An ancestor in the fast-forwarded chain branched into >= 16
            // directories; any flat_run found in the single speculatively-probed
            // leaf directory below it is just one leaf among many siblings.
            flat_runs.retain(|r| !boundaries.contains(&r.prefix));
        }
        // Single-child deep-chain fast-forward: after two consecutive
        // single-child levels (depth >= 1, avoiding any extra probe on simple
        // 1-folder buckets like `data/obj-*`), one `max-keys=1` probe reveals
        // the full nested directory path so all remaining ancestor levels can
        // be probed concurrently in a single RTT instead of walking 1 level/RTT.
        if !fast_forwarded
            && depth >= 1
            && level_len == 1
            && frontier.len() == 1
            && boundaries.len() <= 2
            && let Some(fk_probe) = first_key_probe
            && let Ok(Some(deep_key)) = fk_probe(frontier[0].clone()).await
        {
            let base = &frontier[0];
            let mut chain = Vec::new();
            if deep_key.starts_with(base.as_str()) {
                let mut pos = base.len();
                while let Some(rel) = deep_key[pos..].find('/') {
                    let dir_end = pos + rel + 1;
                    let dir = deep_key[..dir_end].to_string();
                    if !probed.contains(&dir) {
                        chain.push(dir);
                    }
                    pos = dir_end;
                    if chain.len() >= STARTUP_DISCOVERY_NARROW_MAX_DEPTH {
                        break;
                    }
                }
            }
            if !chain.is_empty() {
                fast_forwarded = true;
                fast_forward_wave = true;
                tree_complete = false;
                frontier.extend(chain);
            }
        }
        if let Some(bf) = level_prefixes_seen.checked_div(answered) {
            prev_branching_factor = bf;
        }
        let target_boundaries = target_fn();
        // Live Segment-0 progress feedback BEFORE emitting this wave's boundaries
        // or descending another depth: only when the root listing was NOT
        // truncated (so `frontier` covers the entire remaining tree, unlike
        // ultra-wide 52k-prefix Hive buckets where `tails` holds 85%+ of the
        // key space).
        if !root_page_truncated
            && tails.is_empty()
            && let Some(hp) = head_progress
        {
            let (pages, cursor) = hp.snapshot();
            if pages >= 1 && !cursor.is_empty() && frontier.len() >= 2 {
                let before = frontier.len();
                frontier
                    .retain(|p| p.as_str() >= cursor.as_str() || cursor.starts_with(p.as_str()));
                let passed = before.saturating_sub(frontier.len());
                if passed > 0 {
                    tree_complete = false;
                }
                if frontier.is_empty() {
                    boundaries.retain(|b| b.as_str() > cursor.as_str());
                    small_tree_cap = Some(2);
                    break;
                }
                if passed >= 2 {
                    let est_rem = (pages as usize)
                        .saturating_mul(frontier.len())
                        .div_ceil(passed)
                        .max(1);
                    if est_rem <= 8 {
                        boundaries.retain(|b| b.as_str() > cursor.as_str());
                        small_tree_cap = Some(est_rem.max(2));
                        break;
                    }
                }
            }
        }
        let leaf_count = boundaries.len().saturating_sub(expanded_ancestors.len());
        let depth0_early_stop = 16.min(target_boundaries);
        let done_here = frontier.is_empty()
            || leaf_count >= target_boundaries
            || (depth == 0
                && !root_page_truncated
                && tree_complete
                && root_page_keys <= MAX_EXACT_DIRECT_KEYS
                && leaf_count >= depth0_early_stop)
            || (depth + 1 >= STARTUP_DISCOVERY_MAX_DEPTH
                && frontier.len() > STARTUP_DISCOVERY_NARROW_WIDTH)
            || depth + 1 >= STARTUP_DISCOVERY_NARROW_MAX_DEPTH;
        if done_here && flat_runs.is_empty() && tails.is_empty() {
            break;
        }
        // Never emit a single boundary while still descending (e.g. `["y=2026/"]`):
        // 1 boundary gives zero parallelism while prematurely truncating Segment 0's
        // first page and starving `head_progress`. Also hold emitting a medium
        // complete intermediate frontier (4..=16 dirs, e.g. 10–12 months with
        // 1 RTT left) so the final leaf wave arrives with `split_count == 0` and
        // enables exact leaf scoping, without delaying 2–3 dir roots whose
        // directories may each contain large flat runs.
        let hold_for_exact_leaves = !done_here
            && tree_complete
            && !root_page_truncated
            && !fast_forwarded
            && flat_runs.is_empty()
            && tails.is_empty()
            && frontier.len() >= 4
            && frontier.len() <= 16
            && leaf_count < target_boundaries;
        if !hold_for_exact_leaves && boundaries.len() >= 2 && boundaries.len() > emitted {
            emitted = boundaries.len();
            let emit_cap = if root_page_truncated && !tails.is_empty() && boundaries.len() >= 1000 {
                (target_boundaries / 4).clamp(8, 24).min(target_boundaries)
            } else {
                target_boundaries
            };
            emit(&cap_boundaries(
                boundaries.iter().cloned().collect(),
                emit_cap,
            ));
        }
        if done_here {
            break;
        }
    }

    let final_target = target_fn();
    let exact_leaf_limit = if final_target >= crate::window::AUTO_START * 2 {
        crate::window::AUTO_CEILING
    } else {
        final_target
            .saturating_mul(2)
            .min(crate::window::AUTO_CEILING)
    };
    let leaf_boundaries: Vec<String> = if tree_complete && !expanded_ancestors.is_empty() {
        boundaries
            .iter()
            .filter(|b| !expanded_ancestors.contains(b.as_str()))
            .cloned()
            .collect()
    } else {
        boundaries.iter().cloned().collect()
    };
    let min_exact_leaves = 16.min(final_target).max(4);
    let all_exact_leaf = tree_complete
        && !fast_forwarded
        && small_tree_cap.is_none()
        && !root_page_truncated
        && exact_direct_keys.len() <= MAX_EXACT_DIRECT_KEYS
        && leaf_boundaries.len() >= min_exact_leaves
        && leaf_boundaries.len() <= exact_leaf_limit
        && flat_runs.is_empty()
        && tails.is_empty()
        && leaf_boundaries.iter().all(|b| b.ends_with('/'))
        && leaf_boundaries.windows(2).all(|w| !w[1].starts_with(&w[0]));
    let all_boundaries: Vec<String> = if all_exact_leaf {
        leaf_boundaries
    } else {
        boundaries.into_iter().collect()
    };
    let total_found = all_boundaries.len();
    // Keep all exact leaf prefixes when they fit within `exact_leaf_limit`
    // (e.g. a single untruncated root page of 1,000 leaf directories in auto
    // or high-concurrency mode): dropping a few to match a smaller structural
    // target would forfeit exact prefix scoping and add hundreds of overshoot
    // pages, while explicit small `-c` runs stay bounded by `final_target`.
    // When the root listing stayed truncated with a large tail, reserve budget
    // so the sampled head does not monopolize all segments at 10x+ density.
    let mut cap_limit = if all_exact_leaf {
        final_target.max(total_found)
    } else if root_page_truncated && !tails.is_empty() && total_found >= 1000 {
        final_target.min(64)
    } else {
        final_target
    };
    if let Some(cap) = small_tree_cap {
        cap_limit = cap_limit.min(cap);
    }
    let capped = cap_boundaries(all_boundaries, cap_limit);
    let exact_leaf_prefixes = all_exact_leaf && capped.len() == total_found;
    let exact_direct_keys = if tree_complete
        && !root_page_truncated
        && exact_direct_keys.len() <= MAX_EXACT_DIRECT_KEYS
        && (exact_leaf_prefixes || capped.is_empty())
    {
        exact_direct_keys.into_iter().collect()
    } else {
        Vec::new()
    };
    StartupDiscovery {
        boundaries: capped,
        root_page_truncated,
        root_page_keys,
        flat_runs,
        root_first_key,
        root_last_key,
        tails,
        exact_leaf_prefixes,
        exact_direct_keys,
    }
}

/// Up to `n` of `items`, evenly spread (all of them when they fit), in O(len).
fn spread<T>(items: Vec<T>, n: usize) -> Vec<T> {
    let len = items.len();
    if n == 0 {
        return Vec::new();
    }
    if len <= n {
        return items;
    }
    let mut out = Vec::with_capacity(n);
    let mut k = 0usize;
    let mut next_pick = 0usize;
    for (i, item) in items.into_iter().enumerate() {
        if i == next_pick {
            out.push(item);
            k += 1;
            if k == n {
                break;
            }
            next_pick = k * len / n;
        }
    }
    out
}

/// Type-erased single-key probe (`Option<String> -> Future<Result<Option<String>, String>>`)
/// used by `auto_hints` control-plane cores to avoid duplicating ~900 KB of
/// generic async state machines per call site.
type OptKeyProbeFut<'a> = futures_util::future::BoxFuture<'a, Result<Option<String>, String>>;
type OptKeyProbe<'a> = &'a (dyn Fn(Option<String>) -> OptKeyProbeFut<'a> + Send + Sync);
type PrefixKeyProbe<'a> = &'a (dyn Fn(String, Option<String>) -> OptKeyProbeFut<'a> + Send + Sync);
type TailPageProbe<'a> = &'a (
        dyn Fn(String, String) -> futures_util::future::BoxFuture<'a, Option<FlatRun>> + Send + Sync
    );
type CutEmit<'a> = &'a (dyn Fn(&[String]) + Send + Sync);

/// A BFS level adds every CommonPrefix it finds, so a wide tree overshoots
/// the target by orders of magnitude (64 prefixes x 1,000 subdirectories =
/// 64,000 segments).  Every segment costs at least one page request, and its
/// last page is mostly keys past its end, so keep `target` of them, evenly
/// spaced.  Any subset of real boundaries is still a valid partition.
pub(crate) fn cap_boundaries(boundaries: Vec<String>, target: usize) -> Vec<String> {
    let n = boundaries.len();
    if target == 0 || n <= target {
        return boundaries;
    }
    (1..=target)
        .map(|i| boundaries[i * n / (target + 1)].clone())
        .collect()
}

// ── Flat-namespace partitioning ────────────────────────────
//
// Structural discovery returns nothing for a flat namespace (no
// CommonPrefixes), which leaves a diff side listing as one serial segment —
// the biggest remaining diff performance gap, since diff cannot use list
// mode's runtime splitting (its ordered merge needs a fixed, key-ordered
// segment set up front). This bisects the key range with single-key probes
// before listing, producing exactly that: a sorted, contiguous,
// non-overlapping partition whose boundaries are all real observed keys
// (the same flat-cut search runtime splitting uses), so the merge consumes
// it in key order with no changes.

/// Probes in flight at once across a bisection wave.  Each range's cut is
/// usually a single probe, but an estimate of a range's high key fans out
/// several per round.
const FLAT_BISECT_MAX_IN_FLIGHT: usize = 512;
/// Probes in flight at once while sizing flat runs: the whole sizing is one
/// round of eight probes per run, and the runs number fewer than the flat
/// target (at most 64), so this lets twenty runs size in one round-trip
/// while still bounding the burst.
const FLAT_SIZING_MAX_IN_FLIGHT: usize = 512;
/// Fewest pages startup partitioning gives a segment of a sized flat run.
const MIN_SEGMENT_PAGES: usize = 4;
/// Cuts one range takes per wave (one probe each, concurrently).
const FLAT_CUTS_PER_RANGE: usize = 7;

/// Discover key-space boundaries for a flat namespace by recursively
/// bisecting the key range. `probe(start_after)` returns the first key
/// strictly after `start_after` within the listing prefix (or the first key
/// of all when `None`).  `first_key`, when the caller already saw the
/// range's first key (startup discovery's page of the same prefix), saves
/// that probe; it only anchors the first range, so any boundary found is
/// still a real key after it.  Returns up to `target_boundaries` sorted
/// boundaries; empty means an empty range or no cuttable structure (single
/// segment).
///
/// Discover flat boundaries and hand each wave's newly discovered
/// boundaries to `emit` as soon as the wave finishes so workers fan out
/// immediately instead of waiting for the final wave.
pub async fn discover_flat_boundaries_emitting<F, Fut, E>(
    prefix: &str,
    target_boundaries: usize,
    first_key: Option<String>,
    probe: F,
    emit: E,
) -> Vec<String>
where
    F: Fn(Option<String>) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<Option<String>, String>> + Send,
    E: Fn(&[String]) + Send + Sync,
{
    let probe_erased = |sa: Option<String>| -> OptKeyProbeFut<'_> { Box::pin(probe(sa)) };
    discover_flat_boundaries_emitting_erased(
        prefix,
        target_boundaries,
        first_key,
        &probe_erased,
        &emit,
    )
    .await
}

async fn discover_flat_boundaries_emitting_erased(
    prefix: &str,
    target_boundaries: usize,
    first_key: Option<String>,
    probe: OptKeyProbe<'_>,
    emit: CutEmit<'_>,
) -> Vec<String> {
    if target_boundaries == 0 {
        return Vec::new();
    }
    // Anchor on the first real key (discovery's page already returned it, when
    // the caller has it); an empty range yields no boundaries.
    let first = match first_key {
        Some(key) => key,
        None => match probe(None).await {
            Ok(Some(key)) => key,
            _ => return Vec::new(),
        },
    };
    discover_flat_boundaries_from_frontier_erased(
        prefix,
        target_boundaries,
        vec![(first, None)],
        probe,
        emit,
    )
    .await
}

/// True when `lo` and `hi` differ inside a non-hex decimal token immediately
/// followed by a shared structural separator (e.g. `dt=2021-02` vs `dt=2022-01`),
/// indicating a multi-segment boundary where calendar/radix gaps (e.g. months
/// `13..99`) may sit between valid sub-segments even under a colliding parent
/// wave. Dense hex/UUID segments have no invalid-digit gaps and skip fallback.
fn has_cross_segment_gap(lo: &str, hi: Option<&str>) -> bool {
    let Some(hi) = hi else {
        return false;
    };
    let d = lo
        .bytes()
        .zip(hi.bytes())
        .take_while(|(a, b)| a == b)
        .count();
    if crate::flat_cut::pair_hex_case(lo, hi, d).is_some() {
        return false;
    }
    let lo_rest = &lo.as_bytes()[d..];
    let hi_rest = &hi.as_bytes()[d..];
    let lo_digits = lo_rest.iter().take_while(|b| b.is_ascii_digit()).count();
    let hi_digits = hi_rest.iter().take_while(|b| b.is_ascii_digit()).count();
    if lo_digits == 0 || lo_digits != hi_digits {
        return false;
    }
    matches!(
        (lo_rest.get(lo_digits), hi_rest.get(hi_digits)),
        (Some(&a), Some(&b))
            if a == b && matches!(a, b'/' | b'-' | b'_' | b'.' | b':' | b'=')
    )
}

/// Wave-bisect an arbitrary set of disjoint residual `(start, end)` intervals,
/// streaming each wave's newly found boundaries to `emit` and enforcing an
/// explicit probe-spend budget so pathological collision/calendar gaps stop
/// early instead of amplifying into thousands of probes.
async fn discover_flat_boundaries_from_frontier_erased(
    prefix: &str,
    target_boundaries: usize,
    initial_frontier: Vec<(String, Option<String>)>,
    probe: OptKeyProbe<'_>,
    emit: CutEmit<'_>,
) -> Vec<String> {
    if target_boundaries == 0 || initial_frontier.is_empty() {
        return Vec::new();
    }
    let permits = tokio::sync::Semaphore::new(FLAT_BISECT_MAX_IN_FLIGHT);
    let probes_spent = std::sync::atomic::AtomicUsize::new(0);
    // Hard asymptotic cap on total single-key probes for this bisection call:
    // normal 64-cut flat runs spend ~80–120 probes, while unguarded calendar
    // gaps could otherwise burn >1,700 probes chasing empty sub-intervals.
    let max_probes = target_boundaries.saturating_mul(6).max(96);
    let probe = |start_after: Option<String>| {
        probes_spent.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let request = probe(start_after);
        let permits = &permits;
        async move {
            let _permit = permits.acquire().await.ok();
            request.await
        }
    };
    let cut_probe = |start_after: String| -> crate::flat_cut::KeyProbeFut<'_> {
        Box::pin(probe(Some(start_after)))
    };

    let collector = CutCollector::new(target_boundaries, emit);
    // Near-maximal real key of the namespace, once estimated.
    let mut known_high: Option<String> = None;
    // Ranges still to bisect: (start_key, end_boundary, collided_parent).
    // `collided_parent` is true when the parent wave requested `k >= 2` spread
    // probes and received fewer than `k` distinct keys (proving sparse gaps or
    // a tiny tail); children of a colliding parent probe once at their midpoint
    // without multi-probe fanout or bounded high-key fallback.
    let mut frontier: Vec<(String, Option<String>, bool)> = initial_frontier
        .into_iter()
        .map(|(s, e)| (s, e, false))
        .collect();
    while collector.remaining() > 0
        && !frontier.is_empty()
        && probes_spent.load(std::sync::atomic::Ordering::Relaxed) < max_probes
    {
        // Each successful cut adds one boundary, so when more ranges exist than
        // remaining budget, sample evenly across the frontier instead of
        // truncating (which would starve the rightmost tail of the key space).
        let remaining = collector.remaining();
        if frontier.len() > remaining {
            frontier = spread(frontier, remaining);
        }
        let n = frontier.len();
        // Spread the remaining budget over the ranges, up to
        // FLAT_CUTS_PER_RANGE each (a range splits into up to eight near-equal
        // parts per round-trip).  When the budget fits with at most one more
        // cut for some ranges, hand it out exactly so this wave reaches the
        // target; a range whose probes find fewer distinct keys than asked
        // (adjacent keys) leaves the rest to the next wave.
        let (even, extra) = (remaining / n, remaining % n);
        let asked_for: Vec<usize> = frontier
            .iter()
            .enumerate()
            .map(|(i, (_, end, collided_parent))| {
                if *collided_parent && end.is_some() {
                    1
                } else if remaining <= n * (FLAT_CUTS_PER_RANGE + 1) {
                    even + usize::from(i < extra)
                } else if n == 1 && remaining > FLAT_CUTS_PER_RANGE * (FLAT_CUTS_PER_RANGE + 1) {
                    remaining.min(15)
                } else {
                    FLAT_CUTS_PER_RANGE
                }
            })
            .collect();
        let cuts = futures_util::future::join_all(frontier.iter().enumerate().map(
            |(i, (start, end, collided_parent))| {
                let k = asked_for[i];
                // Bounded Stage B1/B2 fallback (<= 4 parallel geometric halvings,
                // never `discover_high_key`) runs for non-colliding ranges and
                // for cross-segment structural gaps (`YYYY-04..YYYY+1-01`),
                // while tiny colliding leaf tails skip fallback probes.
                let allow_fallback =
                    !*collided_parent || has_cross_segment_gap(start, end.as_deref());
                crate::flat_cut::find_flat_cuts_erased(
                    prefix,
                    start,
                    end.as_deref(),
                    known_high.as_deref(),
                    k,
                    allow_fallback,
                    &cut_probe,
                )
            },
        ))
        .await;
        let mut next: Vec<(String, Option<String>, bool)> = Vec::new();
        let mut wave_added: Vec<String> = Vec::new();
        for (((start, end, _), asked), found) in frontier.drain(..).zip(asked_for).zip(cuts) {
            let (found, high) = match found {
                Ok(found) => found,
                Err(e) => {
                    log::debug!("Flat bisection probe failed after '{}': {}", start, e);
                    continue;
                }
            };
            if let Some(high) = high {
                if known_high.as_ref().is_none_or(|k| high > *k) {
                    known_high = Some(high);
                }
            }
            let collided = asked >= 2 && found.len() < asked;
            let mut lo = start.clone();
            for cut in found {
                if cut > lo && end.as_ref().is_none_or(|e| cut < *e) {
                    wave_added.push(cut.clone());
                    next.push((lo, Some(cut.clone()), collided));
                    lo = cut;
                }
            }
            if lo != start {
                next.push((lo, end, collided));
            }
        }
        if wave_added.is_empty() {
            break;
        }
        if collector.push_and_emit(&wave_added) == 0 {
            break;
        }
        frontier = next;
    }
    collector.into_sorted_vec()
}

/// Single source of truth for partitioning cut deduplication, hard budget
/// capping, live streaming to the reactor, and the final sorted boundary list.
///
/// Any cut pushed into `CutCollector` is atomically deduplicated, capped to
/// `max_cuts` (downsampling evenly via [`cap_boundaries`] when a wave exceeds
/// remaining headroom), emitted to the reactor callback on first sight, and
/// retained for the final output so no fallback, final wave, or budget-reclaim
/// branch can ever drop live emissions or exceed the caller's cut budget.
struct CutCollector<'a> {
    seen: std::sync::Mutex<BTreeSet<String>>,
    max_cuts: usize,
    emit: CutEmit<'a>,
}

impl<'a> CutCollector<'a> {
    fn new(max_cuts: usize, emit: CutEmit<'a>) -> Self {
        Self {
            seen: std::sync::Mutex::new(BTreeSet::new()),
            max_cuts,
            emit,
        }
    }

    fn remaining(&self) -> usize {
        self.max_cuts
            .saturating_sub(self.seen.lock().unwrap().len())
    }

    fn push_and_emit(&self, cuts: &[String]) -> usize {
        if cuts.is_empty() {
            return 0;
        }
        let fresh = {
            let mut seen = self.seen.lock().unwrap();
            let remaining = self.max_cuts.saturating_sub(seen.len());
            if remaining == 0 {
                return 0;
            }
            let mut candidates: Vec<String> = cuts
                .iter()
                .filter(|c| !seen.contains(c.as_str()))
                .cloned()
                .collect();
            candidates.sort();
            candidates.dedup();
            if candidates.len() > remaining {
                candidates = spread(candidates, remaining);
            }
            for c in &candidates {
                seen.insert(c.clone());
            }
            candidates
        };
        if !fresh.is_empty() {
            (self.emit)(&fresh);
        }
        fresh.len()
    }

    fn push_one_and_emit(&self, cut: &str) -> bool {
        let inserted = {
            let mut seen = self.seen.lock().unwrap();
            seen.len() < self.max_cuts && seen.insert(cut.to_string())
        };
        if inserted {
            (self.emit)(&[cut.to_string()]);
        }
        inserted
    }

    fn into_sorted_vec(self) -> Vec<String> {
        self.seen.into_inner().unwrap().into_iter().collect()
    }
}

/// [`partition_flat_runs_emitting`], handing a run's first-round cuts to `emit` as
/// soon as a second round is to follow (startup gives them to the listing
/// a round trip earlier; the second round's cuts come with the result).
pub async fn partition_flat_runs_emitting<F, Fut, E>(
    runs: &[FlatRun],
    budget: usize,
    probe: F,
    emit: E,
) -> Vec<String>
where
    F: Fn(String, Option<String>) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<Option<String>, String>> + Send,
    E: Fn(&[String]) + Send + Sync,
{
    partition_flat_runs_emitting_with_bound(runs, budget, probe, emit)
        .await
        .0
}

/// [`partition_flat_runs_emitting`], also returning the single-run sizing's
/// earliest proven empty upper-bound key (`proven_miss_key`) when available.
pub async fn partition_flat_runs_emitting_with_bound<F, Fut, E>(
    runs: &[FlatRun],
    budget: usize,
    probe: F,
    emit: E,
) -> (Vec<String>, Option<String>)
where
    F: Fn(String, Option<String>) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<Option<String>, String>> + Send,
    E: Fn(&[String]) + Send + Sync,
{
    let no_tail_probe: Option<fn(String, String) -> std::future::Ready<Option<FlatRun>>> = None;
    partition_flat_runs_emitting_with_tail_probe(runs, budget, probe, no_tail_probe, emit).await
}

/// [`partition_flat_runs_emitting_with_bound`] with an optional 1-page tail
/// probe (`tail_probe(prefix, start_after) -> Option<FlatRun>`, returning
/// `None` when the post-scope tail fits within a single page). Overlapped
/// concurrently with Phase A tail refinement (zero extra serial RTTs) so tiny
/// cross-window tails (`<= 1` page) skip blind bisection and return their cut
/// budget to Phase A's 0-RTT CPU synthesis, while multi-page tails are sized
/// proportionally.
pub async fn partition_flat_runs_emitting_with_tail_probe<F, Fut, TP, TFut, E>(
    runs: &[FlatRun],
    budget: usize,
    probe: F,
    tail_probe: Option<TP>,
    emit: E,
) -> (Vec<String>, Option<String>)
where
    F: Fn(String, Option<String>) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<Option<String>, String>> + Send,
    TP: Fn(String, String) -> TFut + Send + Sync,
    TFut: std::future::Future<Output = Option<FlatRun>> + Send,
    E: Fn(&[String]) + Send + Sync,
{
    let probe_erased =
        |p: String, sa: Option<String>| -> OptKeyProbeFut<'_> { Box::pin(probe(p, sa)) };
    let tail_erased = tail_probe.as_ref().map(|tp| {
        move |p: String, sa: String| -> futures_util::future::BoxFuture<'_, Option<FlatRun>> {
            Box::pin(tp(p, sa))
        }
    });
    let tail_ref: Option<TailPageProbe<'_>> = tail_erased.as_ref().map(|f| f as TailPageProbe<'_>);
    partition_flat_runs_erased(runs, budget, &probe_erased, tail_ref, &emit).await
}

enum RunSpan {
    Dense(crate::flat_cut::DenseRunSizing),
    Coarse(crate::flat_cut::CoarseRunSizing),
}

impl RunSpan {
    fn bounds(&self) -> (u64, u64) {
        match self {
            Self::Dense(d) => (d.reached, d.next),
            Self::Coarse(c) => (c.reached, c.next),
        }
    }

    fn post_scope_key(&self) -> Option<&str> {
        match self {
            Self::Dense(d) => d.post_scope_key.as_deref(),
            Self::Coarse(c) => c.post_scope_key.as_deref(),
        }
    }
}

async fn size_flat_runs(
    runs: &[FlatRun],
    use_dense: bool,
    permits: &tokio::sync::Semaphore,
    probe: PrefixKeyProbe<'_>,
) -> (Vec<Option<RunSpan>>, Option<String>, Vec<Option<u64>>) {
    let spans: Vec<Option<RunSpan>> = futures_util::future::join_all(runs.iter().map(|run| {
        let prefix = run.prefix.clone();
        let scoped = move |start_after: String| -> crate::flat_cut::KeyProbeFut<'_> {
            let request = probe(prefix.clone(), Some(start_after));
            Box::pin(async move {
                let _permit = permits.acquire().await.ok();
                request.await
            })
        };
        async move {
            if use_dense {
                match crate::flat_cut::size_run_pages_dense(
                    &run.first_key,
                    &run.last_key,
                    &run.prefix,
                    &scoped,
                )
                .await
                {
                    Ok(Some(d)) => Some(RunSpan::Dense(d)),
                    Ok(None) => None,
                    Err(e) => {
                        log::debug!("Sizing flat run '{}' failed: {}", run.prefix, e);
                        None
                    }
                }
            } else {
                match crate::flat_cut::size_run_pages(
                    &run.first_key,
                    &run.last_key,
                    &run.prefix,
                    &scoped,
                )
                .await
                {
                    Ok(Some(c)) => Some(RunSpan::Coarse(c)),
                    Ok(None) => None,
                    Err(e) => {
                        log::debug!("Sizing flat run '{}' failed: {}", run.prefix, e);
                        None
                    }
                }
            }
        }
    }))
    .await;
    let proven_miss_key = if use_dense {
        spans.first().and_then(|s| match s {
            Some(RunSpan::Dense(d)) => d.proven_miss_key.clone(),
            _ => None,
        })
    } else {
        None
    };
    let sizes: Vec<Option<u64>> = runs
        .iter()
        .zip(&spans)
        .map(|(run, span)| {
            span.as_ref().and_then(|s| {
                // Out-of-scope follow-on keys or coarse varying suffixes mean
                // the first scope's page count does not upper-bound the run.
                if s.post_scope_key().is_some() {
                    return None;
                }
                if crate::flat_cut::RunScale::new(&run.first_key, &run.last_key, &run.prefix)
                    .is_some_and(|sc| sc.has_coarse_varying_suffix(&run.first_key, &run.last_key))
                {
                    return None;
                }
                let (reached, next) = s.bounds();
                Some((run.keys.max(1) as f64 * ((reached * next) as f64).sqrt()) as u64)
            })
        })
        .collect();
    (spans, proven_miss_key, sizes)
}

struct RunPartitionCtx<'a, 'b> {
    run: &'b FlatRun,
    tail_probe: Option<TailPageProbe<'a>>,
    probe: PrefixKeyProbe<'a>,
    scoped: crate::flat_cut::KeyProbe<'b>,
    collector: &'b CutCollector<'b>,
}

struct DenseCutState<'a> {
    share: usize,
    scope_pages_est: usize,
    scope_budget: &'a mut usize,
    post_share: &'a mut usize,
    post_scope_key: Option<&'a str>,
}

/// Phase A Path 1: Zero-RTT integer-page-aligned synthetic cuts for proven
/// contiguous numeric/hex/UUID runs, overlapping tail refinement with optional
/// post-scope tail probing in the same RTT.
async fn phase_a_synthetic_dense_cuts(
    ctx: &RunPartitionCtx<'_, '_>,
    dense: &crate::flat_cut::DenseRunSizing,
    last_hit: &str,
    st: DenseCutState<'_>,
) -> (Vec<String>, bool, Option<Option<FlatRun>>) {
    let run = ctx.run;
    let tail_probe = ctx.tail_probe;
    let scoped = ctx.scoped;
    let collector = ctx.collector;
    let DenseCutState {
        share,
        scope_pages_est,
        scope_budget,
        post_share,
        post_scope_key,
    } = st;
    let reached_f = dense.reached as f64;
    let next_f = dense.next as f64;
    let mut main_budget = (*scope_budget).max(1);
    let est_main_segs = ((main_budget as f64) * reached_f / next_f).floor().max(1.0);
    let mut main_step = (reached_f / est_main_segs).floor().max(1.0);
    let max_main_cuts = ((main_budget * 4) / 5)
        .max(1)
        .min(main_budget.saturating_sub(1).max(1));
    while (reached_f / main_step).ceil() as usize > max_main_cuts {
        main_step += 1.0;
    }
    let scale = crate::flat_cut::RunScale::new(&run.first_key, &run.last_key, &run.prefix);
    let last_hit_pos = scale
        .as_ref()
        .and_then(|s| s.spans_to(last_hit))
        .map_or(reached_f, |p| p.max(reached_f));
    let Some(mut main_cuts) = crate::flat_cut::synthesize_scale_cuts_step(
        &run.first_key,
        &run.last_key,
        &run.prefix,
        (0.0, reached_f),
        main_step,
        max_main_cuts.saturating_sub(1),
        Some(last_hit),
    ) else {
        return (Vec::new(), false, None);
    };
    if main_cuts.last().is_none_or(|c| c.as_str() < last_hit) {
        main_cuts.push(last_hit.to_string());
    }
    if !main_cuts.is_empty() {
        collector.push_and_emit(&main_cuts);
    }
    if let Some(post_first) = post_scope_key
        && *post_share > 0
        && main_cuts.last().is_none_or(|c| c.as_str() < post_first)
    {
        // Stream `post_first` immediately on RTT 2 so a worker starts listing
        // the follow-on window at once (Hard Constraint A: 0 extra startup RTTs).
        collector.push_one_and_emit(post_first);
    }
    let mut all = main_cuts;
    let potential_main_budget =
        if post_scope_key.is_some() && tail_probe.is_some() && *post_share > 1 {
            share
                .saturating_sub(1)
                .min(scope_pages_est.saturating_sub(1))
                .max(main_budget)
        } else {
            main_budget
        };
    let refine_fut = async {
        if let Some(ref prefetched) = dense.prefetched_tail {
            Some(prefetched.clone())
        } else if potential_main_budget > all.len() && dense.next.saturating_sub(dense.reached) > 2
        {
            crate::flat_cut::refine_contiguous_tail(
                &run.first_key,
                &run.last_key,
                &run.prefix,
                dense.reached,
                dense.next,
                scoped,
            )
            .await
        } else {
            None
        }
    };
    let tail_page_fut = async {
        if let (Some(tp), Some(post_first)) = (tail_probe, post_scope_key)
            && *post_share > 1
        {
            Some(tp(run.prefix.clone(), post_first.to_string()).await)
        } else {
            None
        }
    };
    let (tail, checked_tail) = tokio::join!(refine_fut, tail_page_fut);
    if matches!(checked_tail, Some(None)) {
        // Tail fits within <= 1 page: skip Phase B blind bisection and reclaim
        // freed budget into Phase A's 0-RTT CPU synthesis.
        *post_share = 0;
        main_budget = potential_main_budget;
        *scope_budget = potential_main_budget;
    }
    let tail_added_budget = main_budget.saturating_sub(all.len());
    let mut tail_used = 0usize;
    let mut round2: Vec<String> = Vec::new();
    if let Some((tail_pos, tail_key)) = tail
        && tail_key.as_str() > last_hit
        && tail_added_budget > 0
    {
        let tail_span = (tail_pos - last_hit_pos).max(0.0);
        let min_tail_step = (tail_span / (tail_added_budget as f64)).ceil().max(1.0);
        let tail_step = min_tail_step.max((main_step - 1.0).max(1.0));
        if let Some(mut tc) = crate::flat_cut::synthesize_scale_cuts_step(
            &run.first_key,
            &run.last_key,
            &run.prefix,
            (last_hit_pos, tail_pos),
            tail_step,
            tail_added_budget.saturating_sub(1),
            Some(tail_key.as_str()),
        ) {
            if tc.last().is_none_or(|c| c.as_str() < tail_key.as_str()) {
                tc.push(tail_key);
            }
            tc.sort();
            tc.dedup();
            if tc.len() > tail_added_budget {
                tc.truncate(tail_added_budget);
            }
            tail_used = tc.len();
            round2.extend(tc.iter().cloned());
            all.extend(tc);
        }
    }
    let extra_need = main_budget.saturating_sub(all.len());
    if extra_need > 0 && !all.is_empty() && main_step >= 2.0 {
        let extras = synthesize_extra_page_cuts(
            run,
            scale.as_ref(),
            &all,
            all.len().saturating_sub(tail_used).max(1),
            main_step,
            extra_need,
        );
        round2.extend(extras.iter().cloned());
        all.extend(extras);
    }
    if !round2.is_empty() {
        round2.sort();
        round2.dedup();
        collector.push_and_emit(&round2);
    }
    all.sort();
    all.dedup();
    let coarse_suffix = scale
        .as_ref()
        .is_some_and(|s| s.has_coarse_varying_suffix(&run.first_key, &run.last_key));
    let first_min_needed = if coarse_suffix {
        (main_budget.saturating_add(1) / 4).clamp(1, crate::flat_cut::MAX_SCALE_CANDIDATES - 1)
    } else {
        (main_budget.saturating_add(1) / 4)
            .max(1)
            .min(dense.reached as usize)
            .min(crate::flat_cut::MAX_SCALE_CANDIDATES - 1)
    };
    let done = all.len() >= first_min_needed;
    (all, done, checked_tail)
}

fn synthesize_extra_page_cuts(
    run: &FlatRun,
    scale: Option<&crate::flat_cut::RunScale>,
    all: &[String],
    main_end: usize,
    main_step: f64,
    extra_need: usize,
) -> Vec<String> {
    let mut extras = Vec::with_capacity(extra_need);
    let intervals_and_counts: Vec<(usize, usize)> = if extra_need <= main_end {
        (0..extra_need)
            .map(|j| (j * main_end / extra_need, 1))
            .collect()
    } else {
        let base = extra_need / main_end;
        let rem = extra_need % main_end;
        (0..main_end)
            .map(|idx| (idx, base + usize::from(idx < rem)))
            .collect()
    };
    for (idx, count) in intervals_and_counts {
        let lo = if idx == 0 {
            run.first_key.as_str()
        } else {
            all[idx - 1].as_str()
        };
        let hi = all[idx].as_str();
        if let Some(s) = scale {
            let lo_p = if idx == 0 {
                0.0
            } else {
                s.spans_to(lo).unwrap_or((idx as f64) * main_step)
            };
            let hi_p = s.spans_to(hi).unwrap_or(lo_p + main_step);
            let span_pages = (hi_p - lo_p).round().max(0.0) as usize;
            let mut prev = lo.to_string();
            for page_off in align_extra_cut_pages(span_pages, count) {
                let pos = lo_p + page_off as f64;
                let scaled = (pos * 1000.0).round() as u128;
                if let Some(c) = s
                    .at_fraction(scaled, 1000)
                    .filter(|c| c.as_str() > prev.as_str() && c.as_str() < hi)
                {
                    prev = c.clone();
                    extras.push(c);
                }
            }
        } else if let Some(mid) = crate::flat_cut::flat_cut_candidate(lo, &run.prefix, hi) {
            extras.push(mid);
        }
    }
    extras.sort();
    extras.dedup();
    if extras.len() > extra_need {
        extras.truncate(extra_need);
    }
    extras
}

/// Phase A Path 2: Probe-verified scale rounds with optional midpoint fill.
async fn phase_a_scale_probe_cuts(
    run: &FlatRun,
    span: &RunSpan,
    scope_budget: usize,
    scoped: crate::flat_cut::KeyProbe<'_>,
    collector: &CutCollector<'_>,
) -> (Vec<String>, bool) {
    let (reached, upto) = span.bounds();
    let scale_budget = scope_budget.max(1);
    let enough = scale_budget.min(crate::flat_cut::MAX_SCALE_CANDIDATES - 1);
    let first_round = crate::flat_cut::scale_candidates(scale_budget);
    let scale_round = |upto: u64, candidates: usize| {
        crate::flat_cut::scale_cuts_with_extent(
            &run.first_key,
            &run.last_key,
            &run.prefix,
            upto,
            scale_budget,
            candidates,
            scoped,
        )
    };
    let mut cuts = scale_round(upto, first_round).await;
    if let Ok(Some((found, farthest_pos))) = &cuts
        && !found.is_empty()
        && found.len() < scale_budget
    {
        let n = first_round as u64;
        let hit_span = (*farthest_pos).max(found.len()) as u64;
        let extent = (upto * (hit_span + 1)).div_ceil(n + 1).max(reached);
        let target_r2 = scale_budget.min(crate::flat_cut::MAX_SCALE_CANDIDATES);
        if found.len() * 2 >= target_r2 && found.len() < target_r2 {
            collector.push_and_emit(found);
            let need = target_r2 - found.len();
            let intervals = found.len();
            let mut mid_candidates: Vec<String> = Vec::with_capacity(need + 1);
            for j in 0..need {
                let idx = j * intervals / need;
                let lo = if idx == 0 {
                    run.first_key.as_str()
                } else {
                    found[idx - 1].as_str()
                };
                let hi = found[idx].as_str();
                if let Some(c) = crate::flat_cut::flat_cut_candidate(lo, &run.prefix, hi) {
                    mid_candidates.push(c);
                }
            }
            let scale = crate::flat_cut::RunScale::new(&run.first_key, &run.last_key, &run.prefix);
            if let Some(s) = scale.as_ref()
                && let Some(tail_hi) = s.at(extent)
                && let Some(last_cut) = found.last()
                && let Some(c) =
                    crate::flat_cut::flat_cut_candidate(last_cut, &run.prefix, &tail_hi)
            {
                mid_candidates.push(c);
            }
            mid_candidates.sort();
            mid_candidates.dedup();
            let extra =
                futures_util::future::join_all(mid_candidates.into_iter().map(scoped)).await;
            let scope_prefix = scale.map(|s| s.scope);
            let mut merged = found.clone();
            for key in extra {
                if let Some(k) = key.ok().flatten().filter(|k| {
                    k.as_str() > run.first_key.as_str()
                        && scope_prefix.as_deref().is_none_or(|sp| k.starts_with(sp))
                }) {
                    merged.push(k);
                }
            }
            merged.sort();
            merged.dedup();
            if merged.len() > found.len() {
                cuts = Ok(Some((merged, *farthest_pos)));
            }
        } else if extent < upto {
            collector.push_and_emit(found);
            if let Ok(Some((more, more_pos))) = scale_round(
                extent,
                crate::flat_cut::second_round_candidates(scale_budget),
            )
            .await
                && more.len() > found.len()
                && more.last() >= found.iter().nth_back(1)
            {
                let mut merged = found.clone();
                merged.extend(more);
                merged.sort();
                merged.dedup();
                cuts = Ok(Some((merged, more_pos)));
            }
        }
    }
    if let Ok(Some((mut found_cuts, _))) = cuts {
        found_cuts.sort();
        found_cuts.dedup();
        collector.push_and_emit(&found_cuts);
        let done = found_cuts.len() * 2 >= enough;
        return (found_cuts, done);
    }
    (Vec::new(), false)
}

/// Phase A Path 3: Monotonic residual-range bisection over uncovered gaps.
async fn phase_a_residual_bisection(
    ctx: &RunPartitionCtx<'_, '_>,
    span: Option<&RunSpan>,
    scope_budget: usize,
    post_scope_key: Option<&str>,
    phase_a_cuts: &mut Vec<String>,
) {
    let run = ctx.run;
    let remaining = scope_budget.saturating_sub(phase_a_cuts.len());
    if remaining == 0 {
        return;
    }
    phase_a_cuts.sort();
    phase_a_cuts.dedup();
    let coarse_suffix = crate::flat_cut::RunScale::new(&run.first_key, &run.last_key, &run.prefix)
        .is_some_and(|s| s.has_coarse_varying_suffix(&run.first_key, &run.last_key));
    let mut frontier: Vec<(String, Option<String>)> = Vec::new();
    let mut lo = if coarse_suffix {
        run.last_key.clone()
    } else {
        run.first_key.clone()
    };
    let upper_bound = post_scope_key.map(str::to_string).or_else(|| match span {
        Some(RunSpan::Dense(d)) => d.proven_miss_key.clone(),
        _ => None,
    });
    for c in phase_a_cuts.iter() {
        if c.as_str() > lo.as_str() && upper_bound.as_deref().is_none_or(|p| c.as_str() < p) {
            frontier.push((lo, Some(c.clone())));
            lo = c.clone();
        }
    }
    if upper_bound.as_deref().is_none_or(|p| lo.as_str() < p) {
        frontier.push((lo, upper_bound));
    }
    let run_probe = |start_after: Option<String>| -> OptKeyProbeFut<'_> {
        (ctx.probe)(run.prefix.clone(), start_after)
    };
    let emit_collected = |cuts: &[String]| {
        ctx.collector.push_and_emit(cuts);
    };
    let residual = discover_flat_boundaries_from_frontier_erased(
        &run.prefix,
        remaining,
        frontier,
        &run_probe,
        &emit_collected,
    )
    .await;
    ctx.collector.push_and_emit(&residual);
    phase_a_cuts.extend(residual);
}

/// Phase B: Post-scope tail sizing, scale cuts, or bounded bisection (at most once).
async fn phase_b_post_scope_tail(
    ctx: &RunPartitionCtx<'_, '_>,
    post_first: &str,
    post_share: usize,
    mut tail_page_outcome: Option<Option<FlatRun>>,
) {
    let run = ctx.run;
    ctx.collector.push_one_and_emit(post_first);
    if post_share <= 1 {
        return;
    }
    if tail_page_outcome.is_none()
        && let Some(tp) = ctx.tail_probe
    {
        tail_page_outcome = Some(tp(run.prefix.clone(), post_first.to_string()).await);
    }
    let mut post_done = false;
    let mut effective_post_budget = post_share.saturating_sub(1);
    match tail_page_outcome.as_ref() {
        Some(None) => {
            post_done = true;
        }
        Some(Some(tail_run)) => {
            if let Ok(Some(tail_span)) = crate::flat_cut::size_run_pages(
                &tail_run.first_key,
                &tail_run.last_key,
                &tail_run.prefix,
                ctx.scoped,
            )
            .await
                && tail_span.post_scope_key.is_none()
            {
                let tail_pages = ((tail_span.reached as f64) * (tail_span.next as f64))
                    .sqrt()
                    .ceil() as usize;
                let tail_cap = tail_pages.div_ceil(MIN_SEGMENT_PAGES).saturating_sub(1);
                effective_post_budget = effective_post_budget.min(tail_cap);
                if effective_post_budget == 0 {
                    post_done = true;
                } else if let Ok(Some((mut tc, _))) = crate::flat_cut::scale_cuts_with_extent(
                    &tail_run.first_key,
                    &tail_run.last_key,
                    &tail_run.prefix,
                    tail_span.next,
                    effective_post_budget,
                    crate::flat_cut::scale_candidates(effective_post_budget),
                    ctx.scoped,
                )
                .await
                    && !tc.is_empty()
                {
                    tc.sort();
                    tc.dedup();
                    if tc.len() > effective_post_budget {
                        tc = cap_boundaries(tc, effective_post_budget);
                    }
                    ctx.collector.push_and_emit(&tc);
                    post_done = true;
                }
            }
        }
        None => {}
    }
    if !post_done && effective_post_budget > 0 {
        let run_probe =
            |sa: Option<String>| -> OptKeyProbeFut<'_> { (ctx.probe)(run.prefix.clone(), sa) };
        let emit_collected = |cuts: &[String]| {
            ctx.collector.push_and_emit(cuts);
        };
        let post_cuts = discover_flat_boundaries_emitting_erased(
            &run.prefix,
            effective_post_budget,
            Some(post_first.to_string()),
            &run_probe,
            &emit_collected,
        )
        .await;
        ctx.collector.push_and_emit(&post_cuts);
    }
}

async fn partition_single_flat_run<'a>(
    run: &FlatRun,
    share: usize,
    span: Option<RunSpan>,
    permits: &tokio::sync::Semaphore,
    probe: PrefixKeyProbe<'a>,
    tail_probe: Option<TailPageProbe<'a>>,
    emit: CutEmit<'_>,
) -> Vec<String> {
    let prefix = run.prefix.clone();
    let scoped = move |start_after: String| -> crate::flat_cut::KeyProbeFut<'_> {
        let request = probe(prefix.clone(), Some(start_after));
        Box::pin(async move {
            let _permit = permits.acquire().await.ok();
            request.await
        })
    };
    let collector = CutCollector::new(share, emit);
    let ctx = RunPartitionCtx {
        run,
        tail_probe,
        probe,
        scoped: &scoped,
        collector: &collector,
    };
    let post_scope_key: Option<String> = span
        .as_ref()
        .and_then(RunSpan::post_scope_key)
        .map(str::to_string);
    let scope_pages_est = span.as_ref().map_or(0usize, |s| {
        let (reached, next) = s.bounds();
        ((reached as f64) * (next as f64)).sqrt().ceil() as usize
    });
    let (mut scope_budget, mut post_share) = if span.is_some() && post_scope_key.is_some() {
        let scope_max_cuts = scope_pages_est
            .div_ceil(MIN_SEGMENT_PAGES)
            .saturating_sub(1);
        let sb = scope_max_cuts.min(share / 2);
        (sb, share.saturating_sub(sb))
    } else {
        (share, 0)
    };
    let mut tail_page_outcome: Option<Option<FlatRun>> = None;
    let mut phase_a_cuts: Vec<String> = Vec::new();
    let mut first_done = scope_budget == 0;

    if !first_done
        && let Some(RunSpan::Dense(ref dense)) = span
        && dense.contiguous
        && let Some(ref last_hit) = dense.last_hit_key
    {
        let (cuts, done, checked) = phase_a_synthetic_dense_cuts(
            &ctx,
            dense,
            last_hit,
            DenseCutState {
                share,
                scope_pages_est,
                scope_budget: &mut scope_budget,
                post_share: &mut post_share,
                post_scope_key: post_scope_key.as_deref(),
            },
        )
        .await;
        phase_a_cuts = cuts;
        first_done = done;
        tail_page_outcome = checked;
    }

    if !first_done
        && scope_budget == 1
        && post_scope_key.is_none()
        && let Some(RunSpan::Dense(ref dense)) = span
        && let Some(ref hit) = dense.last_hit_key
    {
        collector.push_one_and_emit(hit);
        phase_a_cuts.push(hit.clone());
        first_done = true;
    }

    if !first_done
        && phase_a_cuts.is_empty()
        && let Some(ref s) = span
    {
        let (cuts, done) =
            phase_a_scale_probe_cuts(run, s, scope_budget, &scoped, &collector).await;
        phase_a_cuts = cuts;
        first_done = done;
    }

    if !first_done {
        phase_a_residual_bisection(
            &ctx,
            span.as_ref(),
            scope_budget,
            post_scope_key.as_deref(),
            &mut phase_a_cuts,
        )
        .await;
    }

    if let Some(post_first) = post_scope_key.as_deref()
        && post_share > 0
    {
        phase_a_cuts.sort();
        phase_a_cuts.dedup();
        if phase_a_cuts.last().is_none_or(|c| c.as_str() < post_first) {
            phase_b_post_scope_tail(&ctx, post_first, post_share, tail_page_outcome).await;
        }
    }

    collector.into_sorted_vec()
}

async fn partition_flat_runs_erased<'a>(
    runs: &[FlatRun],
    budget: usize,
    probe: PrefixKeyProbe<'a>,
    tail_probe: Option<TailPageProbe<'a>>,
    emit: CutEmit<'_>,
) -> (Vec<String>, Option<String>) {
    if budget == 0 || runs.is_empty() {
        return (Vec::new(), None);
    }
    let permits = tokio::sync::Semaphore::new(FLAT_SIZING_MAX_IN_FLIGHT);
    let use_dense = runs.len() == 1;
    let (spans, proven_miss_key, sizes) = size_flat_runs(runs, use_dense, &permits, probe).await;
    log::debug!(
        "Flat run size estimates: {}",
        runs.iter()
            .zip(&sizes)
            .map(|(run, size)| format!("{}={:?}", run.prefix, size))
            .collect::<Vec<_>>()
            .join(" ")
    );
    let pages: Vec<usize> = runs.iter().map(|run| run.keys).collect();
    let shares = share_budget(&sizes, &pages, budget);
    let found = futures_util::future::join_all(
        runs.iter()
            .zip(shares)
            .zip(spans)
            .filter(|((_, share), _)| *share > 0)
            .map(|((run, share), span)| {
                partition_single_flat_run(run, share, span, &permits, probe, tail_probe, emit)
            }),
    )
    .await;
    let mut boundaries: Vec<String> = found.into_iter().flatten().collect();
    boundaries.sort();
    boundaries.dedup();
    (boundaries, proven_miss_key)
}

pub(crate) async fn partition_wide_prefix_tail_with_scale_emitting<F, Fut, E>(
    tail_run: &FlatRun,
    scale: &crate::flat_cut::RunScale,
    budget: usize,
    probe: F,
    emit: E,
) -> Vec<String>
where
    F: Fn(Option<String>) -> Fut + Send + Sync,
    Fut: Future<Output = Result<Option<String>, String>> + Send,
    E: Fn(&[String]) + Send + Sync,
{
    let probe_erased = |sa: Option<String>| -> OptKeyProbeFut<'_> { Box::pin(probe(sa)) };
    partition_wide_prefix_tail_erased(tail_run, scale, budget, &probe_erased, &emit).await
}

async fn partition_wide_prefix_tail_erased(
    tail_run: &FlatRun,
    scale: &crate::flat_cut::RunScale,
    budget: usize,
    probe: OptKeyProbe<'_>,
    emit: CutEmit<'_>,
) -> Vec<String> {
    if budget == 0 {
        return Vec::new();
    }
    let prefix = tail_run.prefix.as_str();
    let first_prefix = tail_run.first_key.as_str();
    let last_prefix = tail_run.last_key.as_str();
    let page_prefixes = tail_run.keys;
    let scoped = |sa: String| -> crate::flat_cut::KeyProbeFut<'_> { probe(Some(sa)) };
    let dense =
        match crate::flat_cut::size_run_pages_dense_with_scale_erased(scale, first_prefix, &scoped)
            .await
        {
            Ok(Some(d)) => d,
            _ => return Vec::new(),
        };
    let last_hit = match dense.last_hit_key {
        Some(k) => k,
        None if dense.reached == 1 => last_prefix.to_string(),
        None => return Vec::new(),
    };
    // Accept both full-linearity (`dense.contiguous`, reached >= 4) and short
    // dense prefix series (1,001–4,000 prefixes, 1 <= reached < 4) whose last
    // hit lands linearly on the scale so `refine_contiguous_tail_fractional_with_scale`
    // can resolve spans inside `(1, 4)` page multiples without bypassing the
    // contiguity check on gapped runs with `reached >= 4`.
    let last_hit_pos = match scale.spans_to(&last_hit) {
        Some(pos)
            if dense.contiguous
                || ((1..4).contains(&dense.reached)
                    && pos >= (dense.reached as f64) * 0.85
                    && pos <= (dense.reached as f64) * 1.15 + 1.5) =>
        {
            pos.max(dense.reached as f64)
        }
        _ => return Vec::new(),
    };

    // Refine the upper edge of the scale AND check past the scale alphabet
    // ceiling in the SAME parallel RTT (0 extra RTT for post-alphabet check).
    let past_ceiling = scale.past_ceiling_key();
    let refine_fut = async {
        if dense.next > dense.reached {
            crate::flat_cut::refine_contiguous_tail_inner(
                scale,
                first_prefix,
                dense.reached,
                dense.next,
                true,
                &scoped,
            )
            .await
        } else {
            None
        }
    };
    let post_fut = async {
        match past_ceiling {
            Some(c) => scoped(c)
                .await
                .ok()
                .flatten()
                .filter(|k| k.starts_with(prefix)),
            None => None,
        }
    };
    let (tail, post_key) = tokio::join!(refine_fut, post_fut);

    let (end_pos, end_key) = match tail {
        Some((pos, key)) if key.as_str() > last_hit.as_str() => (pos.max(last_hit_pos), key),
        _ => (last_hit_pos, last_hit),
    };

    let post_share = if post_key.is_some() && budget >= 2 {
        (budget / 4).max(1).min(budget / 2)
    } else {
        0
    };
    let scale_share = budget.saturating_sub(post_share).max(1);
    let min_step = 1.0 / (page_prefixes.max(1) as f64);
    // Page 1 already produced boundaries covering `[0.0, 1.0]` (`first_prefix..=last_prefix`);
    // synthesize tail cuts strictly across `(1.0, end_pos]` so we never re-cut Page 1 into slivers.
    let tail_span = (end_pos - 1.0).max(0.0);
    let step = (tail_span / (scale_share as f64)).max(min_step);

    let mut cuts = crate::flat_cut::synthesize_scale_cuts_step_with_scale(
        scale,
        last_prefix,
        1.0,
        end_pos,
        step,
        scale_share.saturating_sub(1),
        Some(end_key.as_str()),
    );
    if end_key.as_str() > last_prefix && cuts.last().is_none_or(|c| c.as_str() < end_key.as_str()) {
        cuts.push(end_key);
    }
    // Defense-in-depth: if a wide tail spans many prefixes past Page 1 yet the
    // modeled scale produced very few distinct cuts (e.g. coarse integer token
    // passed directly), return empty so startup falls back to open bisection.
    let achievable = scale_share.min((tail_span * (page_prefixes.max(1) as f64)).floor() as usize);
    if post_key.is_none() && achievable >= 4 && cuts.len() < achievable / 4 {
        return Vec::new();
    }
    let collector = CutCollector::new(budget, emit);
    collector.push_and_emit(&cuts);

    if let Some(post_first) = post_key {
        collector.push_one_and_emit(&post_first);
        let post_budget = post_share.saturating_sub(1).min(collector.remaining());
        if post_budget > 0 {
            let emit_post = |batch: &[String]| {
                collector.push_and_emit(batch);
            };
            let _ = discover_flat_boundaries_emitting_erased(
                prefix,
                post_budget,
                Some(post_first),
                probe,
                &emit_post,
            )
            .await;
        }
    }

    collector.into_sorted_vec()
}

/// Whole-page offsets strictly inside `(0, span_pages)` for `count` extra cuts,
/// capped at `span_pages - 1` so an interval is never subdivided below 1 page.
fn align_extra_cut_pages(span_pages: usize, count: usize) -> Vec<usize> {
    if span_pages < 2 || count == 0 {
        return Vec::new();
    }
    let effective = count.min(span_pages - 1);
    let mut out = Vec::with_capacity(effective);
    for k in 1..=effective {
        let off = (span_pages * k) / (effective + 1);
        if off > 0 && off < span_pages && out.last().copied() != Some(off) {
            out.push(off);
        }
    }
    out
}

/// Split `budget` cuts between runs in proportion to their estimated sizes
/// (`None`: no estimate — the median of the others, or an even split when no
/// run has one), by largest remainder.  A run is never given more cuts than
/// it has pages (`page_keys` is the size of the page it was seen by): past
/// that its segments would be single requests anyway, so those cuts go to the
/// other runs, and when every run is capped the total stays below `budget`.
fn share_budget(sizes: &[Option<u64>], page_keys: &[usize], budget: usize) -> Vec<usize> {
    let n = sizes.len();
    let mut known: Vec<u64> = sizes.iter().flatten().copied().collect();
    known.sort_unstable();
    let fallback = known.get(known.len() / 2).copied().unwrap_or(1);
    let weight: Vec<u128> = sizes
        .iter()
        .map(|s| u128::from(s.unwrap_or(fallback).max(1)))
        .collect();
    let cap: Vec<usize> = sizes
        .iter()
        .zip(page_keys)
        .map(|(size, &page)| match size {
            // At least `MIN_SEGMENT_PAGES` per segment: a cut costs probes,
            // and a segment of a page or two spends a request on its end.
            Some(size) => usize::try_from(size.div_ceil((page.max(1) * MIN_SEGMENT_PAGES) as u64))
                .unwrap_or(usize::MAX)
                .max(1),
            None => budget,
        })
        .collect();
    let mut share = vec![0usize; n];
    let mut active: Vec<usize> = (0..n).collect();
    let mut left = budget;
    while !active.is_empty() && left > 0 {
        let total: u128 = active.iter().map(|&i| weight[i]).sum();
        let mut alloc: Vec<(usize, usize, u128)> = active
            .iter()
            .map(|&i| {
                let scaled = left as u128 * weight[i];
                (i, (scaled / total) as usize, scaled % total)
            })
            .collect();
        let mut spare = left - alloc.iter().map(|a| a.1).sum::<usize>();
        let mut by_remainder: Vec<usize> = (0..alloc.len()).collect();
        by_remainder.sort_by(|&a, &b| alloc[b].2.cmp(&alloc[a].2));
        for j in by_remainder {
            if spare == 0 {
                break;
            }
            alloc[j].1 += 1;
            spare -= 1;
        }
        let over: Vec<usize> = alloc
            .iter()
            .filter(|(i, s, _)| *s > cap[*i])
            .map(|a| a.0)
            .collect();
        if over.is_empty() {
            for (i, s, _) in alloc {
                share[i] = s;
            }
            break;
        }
        // Pin the runs past their cap and share what is left again.
        for i in over {
            share[i] = cap[i];
            left -= cap[i];
            active.retain(|&a| a != i);
        }
    }
    share
}

// ── Tests ──────────────────────────────────────────────────

#[cfg(test)]
#[path = "auto_hints_tests.rs"]
mod tests;
