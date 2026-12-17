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
    /// `true` when the root delimiter probe returned `keys == 0 && !truncated`
    /// and every returned CommonPrefix fit within `boundaries` without capping
    /// — proving every object in the listing lives inside one of these exact
    /// leaf prefixes so segments can scope `prefix = boundary` with zero
    /// boundary overshoot.
    pub exact_leaf_prefixes: bool,
}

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

/// Discover key-space boundaries by probing real CommonPrefixes, scaling the
/// structural boundary cap dynamically with `window.latency_target()` when
/// `latency_sized` is true (auto-concurrency mode on high-latency WAN endpoints)
/// once Page 1 reveals the endpoint's real RTT.
#[allow(clippy::too_many_arguments)]
pub async fn discover_startup_boundaries_sized(
    client: &crate::s3::S3Client,
    bucket: &str,
    prefix: &str,
    start_after: Option<&str>,
    target_boundaries: usize,
    latency_sized: bool,
    timeout_secs: u64,
    window: &std::sync::Arc<crate::window::Window>,
    emit: &(dyn Fn(&[String]) + Sync),
    versions: bool,
) -> StartupDiscovery {
    let root_prefix = prefix.to_string();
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
    let _ = root_prefix;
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
                        &client,
                        &bucket,
                        &window,
                        &p,
                        page_start_after.as_deref(),
                        max_pages,
                        timeout_secs,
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
                    break Ok(ProbePage {
                        prefixes,
                        truncated,
                        keys: total_keys,
                        first_key: first,
                        last_key: last,
                    });
                }
            }
        },
        Some(&first_key_probe),
    )
    .await
}

/// The structural probe of a `list --versions` run: the same pages over
/// ListObjectVersions, whose keys include those with only a delete marker
/// left (a namespace of deleted keys is empty to ListObjectsV2, and would
/// list as one segment). Keys are counted in versions, as its listing pages
/// are.
#[allow(clippy::too_many_arguments)]
async fn versions_probe_page(
    client: &crate::s3::S3Client,
    bucket: &str,
    window: &crate::window::Window,
    prefix: &str,
    start_after: Option<&str>,
    max_pages: usize,
    timeout_secs: u64,
    early_emit: &(dyn Fn(&[String]) + Sync),
) -> Result<ProbePage, String> {
    let mut page = ProbePage {
        prefixes: Vec::new(),
        truncated: false,
        keys: 0,
        first_key: None,
        last_key: None,
    };
    let (mut key_marker, mut version_marker): (Option<String>, Option<String>) = (
        start_after.filter(|s| !s.is_empty()).map(str::to_string),
        None,
    );
    for pages in 1.. {
        let got = crate::probe::versions_page(
            window,
            timeout_secs,
            client,
            bucket,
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

/// BFS over CommonPrefixes via an injected probe (one request per call).
/// Bounded by depth and per-level probe count, so a worst-case run issues
/// at most 1 + 2×STARTUP_DISCOVERY_MAX_PROBES_PER_LEVEL requests.
#[cfg(test)]
async fn discover_with_probe<F, Fut>(
    prefix: &str,
    target_boundaries: usize,
    probe: F,
) -> StartupDiscovery
where
    F: Fn(String) -> Fut,
    Fut: std::future::Future<Output = Result<ProbePage, String>>,
{
    let no_first_key = |_p: String| std::future::ready(Ok::<Option<String>, String>(None));
    discover_with_paged_probe(
        prefix,
        &move || target_boundaries,
        &|_| {},
        |p, _pages| probe(p),
        Some(&no_first_key),
    )
    .await
}

/// [`discover_with_probe`] with a page budget per probe: the root probe may
/// follow up to `STARTUP_DISCOVERY_ROOT_MAX_PAGES` pages, deeper probes one.
/// The boundaries found so far are handed to `emit` after each level, so the
/// listing can fan out a round trip in instead of after the whole discovery.
async fn discover_with_paged_probe<F, Fut, FK, FKFut>(
    prefix: &str,
    target_fn: &(dyn Fn() -> usize + Sync),
    emit: &(dyn Fn(&[String]) + Sync),
    probe: F,
    first_key_probe: Option<&FK>,
) -> StartupDiscovery
where
    F: Fn(String, usize) -> Fut,
    Fut: std::future::Future<Output = Result<ProbePage, String>>,
    FK: Fn(String) -> FKFut,
    FKFut: std::future::Future<Output = Result<Option<String>, String>>,
{
    let mut boundaries: BTreeSet<String> = BTreeSet::new();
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
        // Probe a spread of the level, not its first prefixes: those all sit
        // at the start of the key space.
        let level = spread(
            std::mem::take(&mut frontier),
            STARTUP_DISCOVERY_MAX_PROBES_PER_LEVEL,
        );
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
        for (parent, result) in level.iter().zip(results) {
            let Some(result) = result else {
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
                frontier.extend(chain);
            }
        }
        let target_boundaries = target_fn();
        let done_here = frontier.is_empty()
            || boundaries.len() >= target_boundaries
            || (depth == 0
                && !root_page_truncated
                && root_page_keys == 0
                && boundaries.len() >= 512)
            || (depth + 1 >= STARTUP_DISCOVERY_MAX_DEPTH
                && frontier.len() > STARTUP_DISCOVERY_NARROW_WIDTH)
            || depth + 1 >= STARTUP_DISCOVERY_NARROW_MAX_DEPTH;
        if done_here && flat_runs.is_empty() && tails.is_empty() {
            break;
        }
        if boundaries.len() > emitted {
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
    let total_found = boundaries.len();
    let all_boundaries: Vec<String> = boundaries.into_iter().collect();
    let exact_leaf_limit = if final_target >= crate::window::AUTO_START * 2 {
        crate::window::AUTO_CEILING
    } else {
        final_target
    };
    let all_exact_leaf = !root_page_truncated
        && root_page_keys == 0
        && !all_boundaries.is_empty()
        && all_boundaries.len() <= exact_leaf_limit
        && flat_runs.is_empty()
        && tails.is_empty()
        && all_boundaries.iter().all(|b| b.ends_with('/'))
        && all_boundaries.windows(2).all(|w| !w[1].starts_with(&w[0]));
    // Keep all exact leaf prefixes when they fit within `exact_leaf_limit`
    // (e.g. a single untruncated root page of 1,000 leaf directories in auto
    // or high-concurrency mode): dropping a few to match a smaller structural
    // target would forfeit exact prefix scoping and add hundreds of overshoot
    // pages, while explicit small `-c` runs stay bounded by `final_target`.
    // When the root listing stayed truncated with a large tail, reserve budget
    // so the sampled head does not monopolize all segments at 10x+ density.
    let cap_limit = if all_exact_leaf {
        final_target.max(total_found)
    } else if root_page_truncated && !tails.is_empty() && total_found >= 1000 {
        final_target.min(64)
    } else {
        final_target
    };
    let capped = cap_boundaries(all_boundaries, cap_limit);
    let exact_leaf_prefixes = all_exact_leaf && capped.len() == total_found;
    StartupDiscovery {
        boundaries: capped,
        root_page_truncated,
        root_page_keys,
        flat_runs,
        root_first_key,
        root_last_key,
        tails,
        exact_leaf_prefixes,
    }
}

/// Up to `n` of `items`, evenly spread (all of them when they fit).
fn spread<T>(mut items: Vec<T>, n: usize) -> Vec<T> {
    let len = items.len();
    if n == 0 {
        return Vec::new();
    }
    if len <= n {
        return items;
    }
    let picks: Vec<usize> = (0..n).map(|i| i * len / n).collect();
    let mut out = Vec::with_capacity(n);
    for (i, item) in items.drain(..).enumerate() {
        if picks.binary_search(&i).is_ok() {
            out.push(item);
        }
    }
    out
}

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
/// Each cut lands near the middle of its range's keys (see `flat_cut`): the
/// open-ended root range first estimates the namespace's high key, which
/// later open-ended ranges reuse, and every bounded range cuts at the
/// midpoint of its two real-key ends with a single probe.  Each bisection
/// level probes all of its ranges concurrently: the ranges are disjoint, so
/// their cuts are independent, and a wave costs about one round-trip.
pub async fn discover_flat_boundaries<F, Fut>(
    prefix: &str,
    target_boundaries: usize,
    first_key: Option<String>,
    probe: F,
) -> Vec<String>
where
    F: Fn(Option<String>) -> Fut,
    Fut: std::future::Future<Output = Result<Option<String>, String>>,
{
    discover_flat_boundaries_emitting(prefix, target_boundaries, first_key, probe, |_| {}).await
}

/// Like [`discover_flat_boundaries`], handing each wave's newly discovered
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
    F: Fn(Option<String>) -> Fut,
    Fut: std::future::Future<Output = Result<Option<String>, String>>,
    E: Fn(&[String]),
{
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
    discover_flat_boundaries_from_frontier_emitting(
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
async fn discover_flat_boundaries_from_frontier_emitting<F, Fut, E>(
    prefix: &str,
    target_boundaries: usize,
    initial_frontier: Vec<(String, Option<String>)>,
    probe: F,
    emit: E,
) -> Vec<String>
where
    F: Fn(Option<String>) -> Fut,
    Fut: std::future::Future<Output = Result<Option<String>, String>>,
    E: Fn(&[String]),
{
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
    let cut_probe = |start_after: String| probe(Some(start_after));

    let mut boundaries: BTreeSet<String> = BTreeSet::new();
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
    while boundaries.len() < target_boundaries
        && !frontier.is_empty()
        && probes_spent.load(std::sync::atomic::Ordering::Relaxed) < max_probes
    {
        // Each successful cut adds one boundary, so when more ranges exist than
        // remaining budget, sample evenly across the frontier instead of
        // truncating (which would starve the rightmost tail of the key space).
        let remaining = target_boundaries - boundaries.len();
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
                crate::flat_cut::find_flat_cuts(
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
                    if boundaries.insert(cut.clone()) {
                        wave_added.push(cut.clone());
                    }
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
        if boundaries.len() < target_boundaries && !next.is_empty() {
            wave_added.sort();
            wave_added.dedup();
            emit(&wave_added);
        }
        frontier = next;
    }
    cap_boundaries(boundaries.into_iter().collect(), target_boundaries)
}

/// Bisect the flat runs startup discovery found, sharing `budget` boundaries
/// between them by their estimated size: a run holding 90% of the keys gets
/// about 90% of the boundaries, not `1/runs` of them.  `probe(prefix,
/// start_after)` is `discover_flat_boundaries`' probe under `prefix`.
/// Sizing costs one concurrent probe round (see
/// `flat_cut::estimate_run_keys`), skipped for a single run.  Every boundary
/// is a real key inside its run, so the result — sorted, distinct, at most
/// `budget` long — merges with the structural boundaries as is.
pub async fn partition_flat_runs<F, Fut>(runs: &[FlatRun], budget: usize, probe: F) -> Vec<String>
where
    F: Fn(String, Option<String>) -> Fut,
    Fut: std::future::Future<Output = Result<Option<String>, String>>,
{
    partition_flat_runs_emitting(runs, budget, probe, |_| {}).await
}

/// [`partition_flat_runs`], handing a run's first-round cuts to `emit` as
/// soon as a second round is to follow (startup gives them to the listing
/// a round trip earlier; the second round's cuts come with the result).
pub async fn partition_flat_runs_emitting<F, Fut, E>(
    runs: &[FlatRun],
    budget: usize,
    probe: F,
    emit: E,
) -> Vec<String>
where
    F: Fn(String, Option<String>) -> Fut,
    Fut: std::future::Future<Output = Result<Option<String>, String>>,
    E: Fn(&[String]),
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
    F: Fn(String, Option<String>) -> Fut,
    Fut: std::future::Future<Output = Result<Option<String>, String>>,
    E: Fn(&[String]),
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
    F: Fn(String, Option<String>) -> Fut,
    Fut: std::future::Future<Output = Result<Option<String>, String>>,
    TP: Fn(String, String) -> TFut,
    TFut: std::future::Future<Output = Option<FlatRun>>,
    E: Fn(&[String]),
{
    if budget == 0 || runs.is_empty() {
        return (Vec::new(), None);
    }
    let permits = tokio::sync::Semaphore::new(FLAT_SIZING_MAX_IN_FLIGHT);
    let scoped = |run: &FlatRun| {
        let (probe, permits) = (&probe, &permits);
        let prefix = run.prefix.clone();
        move |start_after: String| {
            let request = probe(prefix.clone(), Some(start_after));
            async move {
                let _permit = permits.acquire().await.ok();
                request.await
            }
        }
    };
    // One concurrent round sizes every run: how far along its number it
    // reaches. A single flat run uses ~1.3x dense points (covering up to 1B
    // keys in one RTT) and proves contiguity/linearity so contiguous runs
    // synthesize cuts directly in CPU memory (0 scale-round probes). Multiple
    // flat directories use the 14-probe coarse grid instead so small multi-dir
    // buckets do not multiply dense + tail probe counts.
    let use_dense = runs.len() == 1;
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
    let spans: Vec<Option<RunSpan>> = futures_util::future::join_all(runs.iter().map(|run| {
        let probe = scoped(run);
        async move {
            if use_dense {
                match crate::flat_cut::size_run_pages_dense(
                    &run.first_key,
                    &run.last_key,
                    &run.prefix,
                    &probe,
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
                    &probe,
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
                // When an out-of-scope follow-on key was observed past this
                // scale's ceiling (e.g. hyphenated UUIDv7 advancing into its
                // next 65.5s window, or `2026-*` after `2025-*`), the first
                // scope's page count does not upper-bound the full run.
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
    let tail_probe_ref = tail_probe.as_ref();
    let found = futures_util::future::join_all(
        runs.iter()
            .zip(shares)
            .zip(spans)
            .filter(|((_, share), _)| *share > 0)
            .map(|((run, share), span)| {
                let (probe, emit) = (&probe, &emit);
                let scoped = scoped(run);
                async move {
                    // Deduplicated monotonic emitter: every streamed cut is
                    // forwarded to the reactor immediately (preserving 0-stall
                    // WAN streaming) and recorded so no fallback path can ever
                    // re-emit the same boundary.
                    let emitted_set = std::sync::Mutex::new(BTreeSet::<String>::new());
                    let emit_unique = |cuts: &[String]| {
                        let mut fresh = Vec::new();
                        {
                            let mut seen = emitted_set.lock().unwrap();
                            for c in cuts {
                                if seen.insert(c.clone()) {
                                    fresh.push(c.clone());
                                }
                            }
                        }
                        if !fresh.is_empty() {
                            fresh.sort();
                            emit(&fresh);
                        }
                    };

                    // When an out-of-scope follow-on key exists past the first
                    // scale's ceiling, cap the first scope's cut budget to what
                    // its own estimated page span warrants (preventing sliver
                    // storms in tiny first windows such as UUIDv7's initial
                    // 65.5s block) and route the rest to the follow-on space.
                    let post_scope_key: Option<String> = span
                        .as_ref()
                        .and_then(RunSpan::post_scope_key)
                        .map(str::to_string);
                    let scope_pages_est = span.as_ref().map_or(0usize, |s| {
                        let (reached, next) = s.bounds();
                        ((reached as f64) * (next as f64)).sqrt().ceil() as usize
                    });
                    let (mut scope_budget, mut post_share) =
                        if span.is_some() && post_scope_key.is_some() {
                            let scope_max_cuts = scope_pages_est
                                .div_ceil(MIN_SEGMENT_PAGES)
                                .saturating_sub(1);
                            let sb = scope_max_cuts.min(share / 2);
                            (sb, share.saturating_sub(sb))
                        } else {
                            (share, 0)
                        };
                    let mut tail_page_outcome: Option<Option<FlatRun>> = None;

                    // ── Phase A: First Scope (budget = scope_budget, upper = post_scope_key) ──
                    let mut cuts_acc: Vec<String> = Vec::new();
                    let mut first_done = scope_budget == 0;

                    // Path 1: Zero-RTT Integer-Page-Aligned Synthetic Scale Cuts
                    // for proven contiguous numeric/hex/UUID runs.
                    if !first_done
                        && let Some(RunSpan::Dense(ref dense)) = span
                        && dense.contiguous
                        && let Some(ref last_hit) = dense.last_hit_key
                    {
                        let reached_f = dense.reached as f64;
                        let next_f = dense.next as f64;
                        let mut main_budget = scope_budget.max(1);
                        let est_main_segs =
                            ((main_budget as f64) * reached_f / next_f).floor().max(1.0);
                        let mut main_step = (reached_f / est_main_segs).floor().max(1.0);
                        let max_main_cuts = ((main_budget * 4) / 5)
                            .max(1)
                            .min(main_budget.saturating_sub(1).max(1));
                        while (reached_f / main_step).ceil() as usize > max_main_cuts {
                            main_step += 1.0;
                        }
                        let scale = crate::flat_cut::RunScale::new(
                            &run.first_key,
                            &run.last_key,
                            &run.prefix,
                        );
                        let last_hit_pos = scale
                            .as_ref()
                            .and_then(|s| s.spans_to(last_hit))
                            .map_or(reached_f, |p| p.max(reached_f));
                        if let Some(mut main_cuts) = crate::flat_cut::synthesize_scale_cuts_step(
                            &run.first_key,
                            &run.last_key,
                            &run.prefix,
                            0.0,
                            reached_f,
                            main_step,
                            max_main_cuts.saturating_sub(1),
                            Some(last_hit.as_str()),
                        ) {
                            if main_cuts
                                .last()
                                .is_none_or(|c| c.as_str() < last_hit.as_str())
                            {
                                main_cuts.push(last_hit.clone());
                            }
                            if !main_cuts.is_empty() && share > 1 {
                                emit_unique(&main_cuts);
                            }
                            if let Some(ref post_first) = post_scope_key
                                && post_share > 0
                                && main_cuts
                                    .last()
                                    .is_none_or(|c| c.as_str() < post_first.as_str())
                            {
                                // Stream `post_first` immediately on RTT 2 so a
                                // worker starts listing the follow-on window at
                                // once (Hard Constraint A: 0 extra startup RTTs).
                                emit_unique(std::slice::from_ref(post_first));
                            }
                            let mut all = main_cuts;
                            let tail_added_budget = main_budget.saturating_sub(all.len());
                            let refine_fut = async {
                                if tail_added_budget > 0
                                    && dense.next.saturating_sub(dense.reached) > 2
                                {
                                    crate::flat_cut::refine_contiguous_tail(
                                        &run.first_key,
                                        &run.last_key,
                                        &run.prefix,
                                        dense.reached,
                                        dense.next,
                                        &scoped,
                                    )
                                    .await
                                } else {
                                    None
                                }
                            };
                            let tail_page_fut = async {
                                if let (Some(tp), Some(post_first)) =
                                    (tail_probe_ref, post_scope_key.as_ref())
                                    && post_share > 1
                                {
                                    Some(tp(run.prefix.clone(), post_first.clone()).await)
                                } else {
                                    None
                                }
                            };
                            let (tail, checked_tail) = tokio::join!(refine_fut, tail_page_fut);
                            tail_page_outcome = checked_tail;
                            if matches!(tail_page_outcome, Some(None)) {
                                // Tail fits within <= 1 page: skip Phase B
                                // blind bisection completely and reclaim freed
                                // budget into Phase A's 0-RTT CPU synthesis.
                                post_share = 0;
                                let reclaimed = share
                                    .saturating_sub(1)
                                    .min(scope_pages_est.saturating_sub(1))
                                    .max(main_budget);
                                main_budget = reclaimed;
                                scope_budget = reclaimed;
                            }
                            let mut tail_used = 0usize;
                            if let Some((tail_pos, tail_key)) = tail
                                && tail_key.as_str() > last_hit.as_str()
                                && tail_added_budget > 0
                            {
                                let tail_span = (tail_pos - last_hit_pos).max(0.0);
                                let min_tail_step =
                                    (tail_span / (tail_added_budget as f64)).ceil().max(1.0);
                                let sync_step = (main_step - 1.0).max(1.0);
                                let tail_step = min_tail_step.max(sync_step);
                                if let Some(mut tc) = crate::flat_cut::synthesize_scale_cuts_step(
                                    &run.first_key,
                                    &run.last_key,
                                    &run.prefix,
                                    last_hit_pos,
                                    tail_pos,
                                    tail_step,
                                    tail_added_budget.saturating_sub(1),
                                    Some(tail_key.as_str()),
                                ) {
                                    if tc.last().is_none_or(|c| c.as_str() < tail_key.as_str()) {
                                        tc.push(tail_key);
                                    }
                                    tail_used = tc.len();
                                    all.extend(tc);
                                }
                            }
                            let extra_need = main_budget.saturating_sub(all.len());
                            if extra_need > 0 && !all.is_empty() && main_step >= 2.0 {
                                let main_end = all.len().saturating_sub(tail_used).max(1);
                                let mut extras = Vec::with_capacity(extra_need);
                                let intervals_and_counts: Vec<(usize, usize)> =
                                    if extra_need <= main_end {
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
                                    if let Some(s) = scale.as_ref() {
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
                                            if let Some(c) =
                                                s.at_fraction(scaled, 1000).filter(|c| {
                                                    c.as_str() > prev.as_str() && c.as_str() < hi
                                                })
                                            {
                                                prev = c.clone();
                                                extras.push(c);
                                            }
                                        }
                                    } else if let Some(mid) =
                                        crate::flat_cut::flat_cut_candidate(lo, &run.prefix, hi)
                                    {
                                        extras.push(mid);
                                    }
                                }
                                all.extend(extras);
                            }
                            all.sort();
                            all.dedup();
                            if all.len() > main_budget {
                                all.truncate(main_budget);
                            }
                            // Judge first-scope sufficiency strictly against
                            // `main_budget` (not full `share + 1`) so a bounded
                            // first window with a short post-scope tail never
                            // falls through to re-probe the first scope.
                            // On coarse varying-suffix scales (e.g. day `01->02`
                            // with varying sub-tokens), do not clamp down to
                            // `dense.reached` because each step can hide a
                            // multi-page subtree.
                            let coarse_suffix = scale.as_ref().is_some_and(|s| {
                                s.has_coarse_varying_suffix(&run.first_key, &run.last_key)
                            });
                            let first_min_needed = if coarse_suffix {
                                (main_budget.saturating_add(1) / 4)
                                    .clamp(1, crate::flat_cut::MAX_SCALE_CANDIDATES - 1)
                            } else {
                                (main_budget.saturating_add(1) / 4)
                                    .max(1)
                                    .min(dense.reached as usize)
                                    .min(crate::flat_cut::MAX_SCALE_CANDIDATES - 1)
                            };
                            cuts_acc = all;
                            if cuts_acc.len() >= first_min_needed {
                                first_done = true;
                            }
                        }
                    }

                    // Path 2: Probe-verified scale rounds (only if Path 1 did
                    // not already emit synthetic cuts for this scope).
                    if !first_done
                        && cuts_acc.is_empty()
                        && let Some(ref s) = span
                    {
                        let (reached, upto) = s.bounds();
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
                                &scoped,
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
                                emit_unique(found);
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
                                    if let Some(c) =
                                        crate::flat_cut::flat_cut_candidate(lo, &run.prefix, hi)
                                    {
                                        mid_candidates.push(c);
                                    }
                                }
                                if let Some(scale) = crate::flat_cut::RunScale::new(
                                    &run.first_key,
                                    &run.last_key,
                                    &run.prefix,
                                ) && let Some(tail_hi) = scale.at(extent)
                                    && let Some(last_cut) = found.last()
                                    && let Some(c) = crate::flat_cut::flat_cut_candidate(
                                        last_cut,
                                        &run.prefix,
                                        &tail_hi,
                                    )
                                {
                                    mid_candidates.push(c);
                                }
                                mid_candidates.sort();
                                mid_candidates.dedup();
                                let extra = futures_util::future::join_all(
                                    mid_candidates.into_iter().map(&scoped),
                                )
                                .await;
                                let scope_prefix = crate::flat_cut::RunScale::new(
                                    &run.first_key,
                                    &run.last_key,
                                    &run.prefix,
                                )
                                .map(|s| s.scope);
                                let mut merged = found.clone();
                                for key in extra {
                                    if let Some(k) = key.ok().flatten().filter(|k| {
                                        k.as_str() > run.first_key.as_str()
                                            && scope_prefix
                                                .as_deref()
                                                .is_none_or(|sp| k.starts_with(sp))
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
                                emit_unique(found);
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
                            if found_cuts.len() * 2 >= enough {
                                cuts_acc = found_cuts;
                                first_done = true;
                            } else if !found_cuts.is_empty() {
                                // Keep any already-emitted/verified cuts so
                                // residual bisection refines only the gaps.
                                cuts_acc = found_cuts;
                            }
                        }
                    }

                    // Path 3: Monotonic residual-range bisection for Phase A.
                    // Never discards cuts already streamed to the reactor; seeds
                    // the wave frontier exclusively from uncovered sub-intervals.
                    if !first_done {
                        let remaining = scope_budget.saturating_sub(cuts_acc.len());
                        if remaining > 0 {
                            cuts_acc.sort();
                            cuts_acc.dedup();
                            let coarse_suffix = crate::flat_cut::RunScale::new(
                                &run.first_key,
                                &run.last_key,
                                &run.prefix,
                            )
                            .is_some_and(|s| {
                                s.has_coarse_varying_suffix(&run.first_key, &run.last_key)
                            });
                            let mut frontier: Vec<(String, Option<String>)> = Vec::new();
                            let mut lo = if coarse_suffix {
                                run.last_key.clone()
                            } else {
                                run.first_key.clone()
                            };
                            let upper_bound =
                                post_scope_key.clone().or_else(|| match span.as_ref() {
                                    Some(RunSpan::Dense(d)) => d.proven_miss_key.clone(),
                                    _ => None,
                                });
                            for c in &cuts_acc {
                                if c.as_str() > lo.as_str()
                                    && upper_bound.as_deref().is_none_or(|p| c.as_str() < p)
                                {
                                    frontier.push((lo, Some(c.clone())));
                                    lo = c.clone();
                                }
                            }
                            if upper_bound.as_deref().is_none_or(|p| lo.as_str() < p) {
                                frontier.push((lo, upper_bound));
                            }
                            let residual = discover_flat_boundaries_from_frontier_emitting(
                                &run.prefix,
                                remaining,
                                frontier,
                                |start_after| probe(run.prefix.clone(), start_after),
                                &emit_unique,
                            )
                            .await;
                            cuts_acc.extend(residual);
                        }
                    }

                    // ── Phase B: Post-Scope Tail (runs AT MOST ONCE) ──
                    if let Some(post_first) = post_scope_key.as_ref()
                        && post_share > 0
                    {
                        cuts_acc.sort();
                        cuts_acc.dedup();
                        if cuts_acc
                            .last()
                            .is_none_or(|c| c.as_str() < post_first.as_str())
                        {
                            emit_unique(std::slice::from_ref(post_first));
                            cuts_acc.push(post_first.clone());
                            if post_share > 1 {
                                if tail_page_outcome.is_none()
                                    && let Some(tp) = tail_probe_ref
                                {
                                    tail_page_outcome =
                                        Some(tp(run.prefix.clone(), post_first.clone()).await);
                                }
                                let mut post_done = false;
                                let mut effective_post_budget = post_share.saturating_sub(1);
                                match tail_page_outcome.as_ref() {
                                    Some(None) => {
                                        post_done = true;
                                    }
                                    Some(Some(tail_run)) => {
                                        if let Ok(Some(tail_span)) =
                                            crate::flat_cut::size_run_pages(
                                                &tail_run.first_key,
                                                &tail_run.last_key,
                                                &tail_run.prefix,
                                                &scoped,
                                            )
                                            .await
                                            && tail_span.post_scope_key.is_none()
                                        {
                                            let tail_pages = ((tail_span.reached as f64)
                                                * (tail_span.next as f64))
                                                .sqrt()
                                                .ceil()
                                                as usize;
                                            let tail_cap = tail_pages
                                                .div_ceil(MIN_SEGMENT_PAGES)
                                                .saturating_sub(1);
                                            effective_post_budget =
                                                effective_post_budget.min(tail_cap);
                                            if effective_post_budget == 0 {
                                                post_done = true;
                                            } else if let Ok(Some((mut tc, _))) =
                                                crate::flat_cut::scale_cuts_with_extent(
                                                    &tail_run.first_key,
                                                    &tail_run.last_key,
                                                    &tail_run.prefix,
                                                    tail_span.next,
                                                    effective_post_budget,
                                                    crate::flat_cut::scale_candidates(
                                                        effective_post_budget,
                                                    ),
                                                    &scoped,
                                                )
                                                .await
                                                && !tc.is_empty()
                                            {
                                                tc.sort();
                                                tc.dedup();
                                                if tc.len() > effective_post_budget {
                                                    tc = cap_boundaries(tc, effective_post_budget);
                                                }
                                                emit_unique(&tc);
                                                cuts_acc.extend(tc);
                                                post_done = true;
                                            }
                                        }
                                    }
                                    None => {}
                                }
                                if !post_done && effective_post_budget > 0 {
                                    let post_cuts = discover_flat_boundaries_emitting(
                                        &run.prefix,
                                        effective_post_budget,
                                        Some(post_first.clone()),
                                        |sa| probe(run.prefix.clone(), sa),
                                        &emit_unique,
                                    )
                                    .await;
                                    cuts_acc.extend(post_cuts);
                                }
                            }
                        }
                    }

                    // Ensure every cut streamed to the reactor is present in the
                    // returned sorted, deduplicated vector.
                    {
                        let seen = emitted_set.lock().unwrap();
                        cuts_acc.extend(seen.iter().cloned());
                    }
                    cuts_acc.sort();
                    cuts_acc.dedup();
                    cuts_acc
                }
            }),
    )
    .await;
    let mut boundaries: Vec<String> = found.into_iter().flatten().collect();
    boundaries.sort();
    boundaries.dedup();
    (boundaries, proven_miss_key)
}

/// Partition a wide top-level numeric/hex prefix series (e.g. `0000/`..`ffff/`,
/// where 1 span = ~1,000 CommonPrefixes rather than 1,000 objects) using the
/// full `budget` with fractional span steps and 1 parallel probe past the
/// scale alphabet ceiling to catch post-alphabet tails like `zzz/`.
///
/// Returns an empty `Vec` if the prefix series is not a linear `RunScale`
/// (caller falls back to open-ended `discover_flat_boundaries_emitting`).
pub async fn partition_wide_prefix_tail_emitting<F, Fut, E>(
    prefix: &str,
    first_prefix: &str,
    last_prefix: &str,
    page_prefixes: usize,
    budget: usize,
    probe: F,
    emit: E,
) -> Vec<String>
where
    F: Fn(Option<String>) -> Fut,
    Fut: Future<Output = Result<Option<String>, String>>,
    E: Fn(&[String]),
{
    let Some(scale) = crate::flat_cut::RunScale::new(first_prefix, last_prefix, prefix) else {
        return Vec::new();
    };
    partition_wide_prefix_tail_with_scale_emitting(
        prefix,
        first_prefix,
        last_prefix,
        page_prefixes,
        &scale,
        budget,
        probe,
        emit,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn partition_wide_prefix_tail_with_scale_emitting<F, Fut, E>(
    prefix: &str,
    first_prefix: &str,
    last_prefix: &str,
    page_prefixes: usize,
    scale: &crate::flat_cut::RunScale,
    budget: usize,
    probe: F,
    emit: E,
) -> Vec<String>
where
    F: Fn(Option<String>) -> Fut,
    Fut: Future<Output = Result<Option<String>, String>>,
    E: Fn(&[String]),
{
    if budget == 0 {
        return Vec::new();
    }
    let scoped = |sa: String| probe(Some(sa));
    let dense = match crate::flat_cut::size_run_pages_dense_with_scale(scale, first_prefix, &scoped)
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
            crate::flat_cut::refine_contiguous_tail_fractional_with_scale(
                scale,
                first_prefix,
                dense.reached,
                dense.next,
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
    if !cuts.is_empty() {
        emit(&cuts);
    }

    if let Some(post_first) = post_key {
        let mut post_added = false;
        if cuts.last().is_none_or(|c| c.as_str() < post_first.as_str()) {
            cuts.push(post_first.clone());
            post_added = true;
        }
        if post_added {
            emit(std::slice::from_ref(&post_first));
        }
        if post_share > 1 {
            let post_cuts = discover_flat_boundaries_emitting(
                prefix,
                post_share.saturating_sub(1),
                Some(post_first),
                &probe,
                &emit,
            )
            .await;
            cuts.extend(post_cuts);
        }
    }

    cuts.sort();
    cuts.dedup();
    cuts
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
mod tests {
    use super::*;

    fn fake_tree(data: &[(&str, &[&str])]) -> std::collections::HashMap<String, Vec<String>> {
        data.iter()
            .map(|(k, v)| (k.to_string(), v.iter().map(|s| s.to_string()).collect()))
            .collect()
    }

    async fn run_discovery(
        tree: std::collections::HashMap<String, Vec<String>>,
        prefix: &str,
        target: usize,
    ) -> Vec<String> {
        run_discovery_full(tree, prefix, target, true)
            .await
            .boundaries
    }

    async fn run_discovery_full(
        tree: std::collections::HashMap<String, Vec<String>>,
        prefix: &str,
        target: usize,
        truncated: bool,
    ) -> StartupDiscovery {
        discover_with_probe(prefix, target, |p| {
            let children = tree.get(&p).cloned().unwrap_or_default();
            // A prefix without children is a directory of keys: a page of
            // `part-00000` .. `part-00999`.
            let leaf = children.is_empty();
            async move {
                Ok(ProbePage {
                    prefixes: children,
                    truncated,
                    keys: if leaf { 1000 } else { 0 },
                    first_key: leaf.then(|| format!("{p}part-00000")),
                    last_key: leaf.then(|| format!("{p}part-00999")),
                })
            }
        })
        .await
    }

    #[tokio::test]
    async fn test_startup_discovery_flat_namespace_yields_no_boundaries() {
        let boundaries = run_discovery(fake_tree(&[]), "", 16).await;
        assert!(boundaries.is_empty());
    }

    #[tokio::test]
    async fn test_startup_discovery_reports_flat_leaves() {
        // `data/` holds only keys (no CommonPrefixes) and more than a page.
        let tree = fake_tree(&[("", &["data/"])]);
        let discovery = run_discovery_full(tree, "", 16, true).await;
        assert_eq!(discovery.boundaries, vec!["data/"]);
        assert_eq!(
            discovery.flat_runs,
            vec![FlatRun {
                prefix: "data/".into(),
                first_key: "data/part-00000".into(),
                last_key: "data/part-00999".into(),
                keys: 1000,
            }]
        );
        // An untruncated leaf page is small: nothing to bisect.
        let tree = fake_tree(&[("", &["data/"])]);
        let discovery = run_discovery_full(tree, "", 16, false).await;
        assert!(discovery.flat_runs.is_empty());
    }

    #[tokio::test]
    async fn test_startup_discovery_reports_files_next_to_folders() {
        // The root lists `a/`, `z/` and a page of `obj-…` files: those files
        // are a run under `obj-`, not under the root (which would cut across
        // the folders as well).
        let page = |prefixes: Vec<String>, first: &str, last: &str| ProbePage {
            prefixes,
            truncated: true,
            keys: 998,
            first_key: Some(first.to_string()),
            last_key: Some(last.to_string()),
        };
        let discovery = discover_with_probe("", 16, |p| {
            let result = match p.as_str() {
                "" => page(
                    vec!["a/".into(), "z/".into()],
                    "obj-000000000.snappy.parquet",
                    "obj-000000997.snappy.parquet",
                ),
                // Folder pages mix files with no shared run text: `x.txt`
                // and `y.txt` differ in their first character.
                _ => page(
                    vec![format!("{p}sub/")],
                    &format!("{p}x.txt"),
                    &format!("{p}y.txt"),
                ),
            };
            async move { Ok(result) }
        })
        .await;
        assert_eq!(
            discovery.flat_runs,
            vec![FlatRun {
                prefix: "obj-".into(),
                first_key: "obj-000000000.snappy.parquet".into(),
                last_key: "obj-000000997.snappy.parquet".into(),
                keys: 998,
            }]
        );
        assert_eq!(discovery.root_first_key, None);
    }

    #[tokio::test]
    async fn test_flat_boundaries_multiway_waves_stay_balanced() {
        let keys: Vec<String> = (0..20_000)
            .map(|i| format!("obj-{:09}.snappy.parquet", i))
            .collect();
        let boundaries = run_flat(keys.clone(), "", 64).await;
        assert_eq!(boundaries.len(), 64);
        let mut edges: Vec<usize> = vec![0];
        edges.extend(boundaries.iter().map(|b| keys.partition_point(|k| k <= b)));
        edges.push(keys.len());
        let max = edges.windows(2).map(|w| w[1] - w[0]).max().unwrap();
        let mean = keys.len() / (edges.len() - 1);
        assert!(max <= mean * 2, "max segment {} vs mean {}", max, mean);
    }

    #[tokio::test]
    async fn test_flat_boundaries_multiway_waves_reach_exact_target() {
        // Multi-way waves must not stop short: every target a range can hold
        // is reached exactly, with strictly ascending real keys.
        let digits: Vec<String> = (0..20_000).map(|i| format!("k{:06}", i)).collect();
        let hex: Vec<String> = {
            let mut v: Vec<String> = (0..20_000u64)
                .map(|i| format!("{:016x}.bin", i.wrapping_mul(0x9E37_79B9_7F4A_7C15)))
                .collect();
            v.sort();
            v
        };
        for keys in [&digits, &hex] {
            for target in [1, 2, 3, 7, 8, 9, 15, 16, 17, 31, 57, 63, 64, 100] {
                let boundaries = run_flat(keys.clone(), "", target).await;
                assert_eq!(boundaries.len(), target, "target {target}: {boundaries:?}");
                assert!(boundaries.windows(2).all(|w| w[0] < w[1]));
                assert!(boundaries.iter().all(|b| keys.binary_search(b).is_ok()));
                assert!(boundaries[0] > keys[0], "the first key cannot be a cut");
            }
        }
    }

    #[tokio::test]
    async fn test_startup_discovery_single_level() {
        let tree = fake_tree(&[("", &["a/", "b/", "c/"])]);
        let boundaries = run_discovery(tree, "", 16).await;
        assert_eq!(boundaries, vec!["a/", "b/", "c/"]);
    }

    // Simulate S3 `max_keys=1`: the first key strictly after `start_after`
    // (or the very first key when `None`) from a sorted key set.
    async fn run_flat(keys: Vec<String>, prefix: &str, target: usize) -> Vec<String> {
        discover_flat_boundaries(prefix, target, None, |start_after| {
            let keys = keys.clone();
            async move {
                let next = match start_after {
                    None => keys.first().cloned(),
                    Some(sa) => keys.iter().find(|k| k.as_str() > sa.as_str()).cloned(),
                };
                Ok(next)
            }
        })
        .await
    }

    #[tokio::test]
    async fn test_flat_boundaries_empty_range_yields_none() {
        assert!(run_flat(Vec::new(), "", 16).await.is_empty());
    }

    #[tokio::test]
    async fn test_flat_boundaries_single_key_is_uncuttable() {
        assert!(run_flat(vec!["only".to_string()], "", 16).await.is_empty());
    }

    #[tokio::test]
    async fn test_flat_boundaries_partition_is_valid() {
        let keys: Vec<String> = (0..200).map(|i| format!("key{:04}", i)).collect();
        let target = 8;
        let boundaries = run_flat(keys.clone(), "key", target).await;

        assert!(!boundaries.is_empty(), "a 200-key flat range should split");
        assert!(boundaries.len() <= target);
        // Every boundary is a real observed key, and they are strictly sorted
        // (a contiguous, non-overlapping partition the diff merge can consume).
        let mut prev: Option<&String> = None;
        for b in &boundaries {
            assert!(keys.contains(b), "boundary '{}' is not a real key", b);
            if let Some(p) = prev {
                assert!(b > p, "boundaries must be strictly ascending");
            }
            prev = Some(b);
        }
    }

    #[tokio::test]
    async fn test_flat_boundaries_balance_suffix_heavy_keys() {
        // Long constant suffixes after a numeric run used to make every cut
        // land on the key right after the range start (boundaries at
        // obj-000000001, obj-000000002, … and one giant tail segment).
        for shape in ["obj-{}.snappy.parquet", "data/part-{}-c000.snappy.parquet"] {
            let keys: Vec<String> = (0..50_000)
                .map(|i| shape.replace("{}", &format!("{:09}", i)))
                .collect();
            let target = 16;
            let boundaries = run_flat(keys.clone(), "", target).await;
            assert_eq!(boundaries.len(), target, "{shape}");
            // Segment sizes: (start, b0], (b0, b1], …, (b_last, end].
            let mut positions: Vec<usize> = boundaries
                .iter()
                .map(|b| keys.binary_search(b).expect("boundary is a real key"))
                .collect();
            positions.push(keys.len() - 1);
            let mut prev = 0usize;
            let largest = positions
                .iter()
                .map(|&p| {
                    let size = p - prev;
                    prev = p;
                    size
                })
                .max()
                .unwrap();
            let ideal = keys.len() / (target + 1);
            assert!(
                largest <= ideal * 5 / 2,
                "{shape}: largest segment {largest} keys, ideal {ideal}: {boundaries:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_flat_boundaries_probe_waves_run_concurrently() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let keys: Vec<String> = (0..200).map(|i| format!("key{:04}", i)).collect();
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_in_flight = Arc::new(AtomicUsize::new(0));

        let probe_in_flight = Arc::clone(&in_flight);
        let probe_max = Arc::clone(&max_in_flight);
        let boundaries = discover_flat_boundaries("key", 8, None, |start_after| {
            let keys = keys.clone();
            let in_flight = Arc::clone(&probe_in_flight);
            let max_in_flight = Arc::clone(&probe_max);
            async move {
                // Track overlap deterministically: yield_now parks this probe
                // once, so sibling probes of the same wave get polled while it
                // is "in flight" — no timing or sleeps involved.
                let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                max_in_flight.fetch_max(now, Ordering::SeqCst);
                tokio::task::yield_now().await;
                in_flight.fetch_sub(1, Ordering::SeqCst);
                let next = match start_after {
                    None => keys.first().cloned(),
                    Some(sa) => keys.iter().find(|k| k.as_str() > sa.as_str()).cloned(),
                };
                Ok(next)
            }
        })
        .await;

        assert!(!boundaries.is_empty());
        assert!(
            max_in_flight.load(Ordering::SeqCst) > 1,
            "bisection-wave probes must overlap, got max in-flight {}",
            max_in_flight.load(Ordering::SeqCst)
        );
    }

    #[tokio::test]
    async fn test_startup_discovery_recurses_until_target() {
        let tree = fake_tree(&[
            ("", &["a/", "b/"]),
            ("a/", &["a/x/", "a/y/"]),
            ("b/", &["b/z/"]),
        ]);
        let boundaries = run_discovery(tree, "", 16).await;
        assert_eq!(boundaries, vec!["a/", "a/x/", "a/y/", "b/", "b/z/"]);
    }

    #[tokio::test]
    async fn test_startup_discovery_stops_at_target() {
        let tree = fake_tree(&[
            ("", &["a/", "b/", "c/", "d/"]),
            ("a/", &["a/x/"]),
            ("b/", &["b/y/"]),
        ]);
        // Target satisfied by the first level — no recursion.
        let boundaries = run_discovery(tree, "", 4).await;
        assert_eq!(boundaries, vec!["a/", "b/", "c/", "d/"]);
    }

    #[tokio::test]
    async fn test_root_probe_gets_pages_and_truncated_probes_leave_tails() {
        // The root follows pages; a truncated page with prefixes is a tail
        // after its last entry; deeper probes get one page.
        let asked = std::sync::Mutex::new(Vec::new());
        let no_first_key = |_p: String| std::future::ready(Ok::<Option<String>, String>(None));
        let discovery = discover_with_paged_probe(
            "",
            &|| 4,
            &|_| {},
            |p: String, pages: usize| {
                asked.lock().unwrap().push((p.clone(), pages));
                async move {
                    Ok(ProbePage {
                        prefixes: if p.is_empty() {
                            vec!["a/".into(), "b/".into()]
                        } else {
                            Vec::new()
                        },
                        truncated: p.is_empty(),
                        keys: 0,
                        first_key: None,
                        last_key: None,
                    })
                }
            },
            Some(&no_first_key),
        )
        .await;
        let asked = asked.into_inner().unwrap();
        assert_eq!(asked[0], (String::new(), STARTUP_DISCOVERY_ROOT_MAX_PAGES));
        assert!(asked[1..].iter().all(|(_, pages)| *pages == 1));
        assert_eq!(
            discovery.tails,
            vec![TailRun {
                prefix: String::new(),
                after: "b/".into(),
                seen_prefixes: 2,
                scale_sample: None,
                scale: None,
            }]
        );
    }

    #[tokio::test]
    async fn test_untruncated_or_flat_pages_leave_no_tail() {
        let discovery = discover_with_probe("", 4, |_p| async move {
            Ok(ProbePage {
                prefixes: Vec::new(),
                truncated: true,
                keys: 1000,
                first_key: Some("k0".into()),
                last_key: Some("k9".into()),
            })
        })
        .await;
        assert!(
            discovery.tails.is_empty(),
            "a flat page is bisected instead"
        );
    }

    #[test]
    fn test_spread_picks_evenly() {
        let items: Vec<usize> = (0..10).collect();
        assert_eq!(spread(items.clone(), 5), vec![0, 2, 4, 6, 8]);
        assert_eq!(spread(items.clone(), 20), items);
        assert!(spread(items, 0).is_empty());
    }

    #[tokio::test]
    async fn test_startup_discovery_caps_an_overshooting_level() {
        // Four prefixes of 250 subdirectories each: the second level alone
        // brings 1,000 boundaries for a target of 16.
        let subdirs: Vec<Vec<String>> = ["a/", "b/", "c/", "d/"]
            .iter()
            .map(|p| (0..250).map(|i| format!("{p}{i:03}/")).collect())
            .collect();
        let mut tree = std::collections::HashMap::new();
        tree.insert(
            String::new(),
            vec!["a/".into(), "b/".into(), "c/".into(), "d/".into()],
        );
        for (p, children) in ["a/", "b/", "c/", "d/"].iter().zip(&subdirs) {
            tree.insert(p.to_string(), children.clone());
        }
        let all: Vec<String> = {
            let mut v: Vec<String> = tree.values().flatten().cloned().collect();
            v.sort();
            v
        };
        let boundaries = run_discovery(tree, "", 16).await;
        assert_eq!(boundaries.len(), 16);
        assert!(boundaries.windows(2).all(|w| w[0] < w[1]));
        assert!(boundaries.iter().all(|b| all.binary_search(b).is_ok()));
        // Evenly spaced over the discovered set: no gap much wider than n/16.
        let idx: Vec<usize> = boundaries
            .iter()
            .map(|b| all.binary_search(b).unwrap())
            .collect();
        let widest = idx.windows(2).map(|w| w[1] - w[0]).max().unwrap();
        assert!(widest <= all.len() / 16 + 1, "widest gap {widest}");
    }

    #[tokio::test]
    async fn test_startup_discovery_keeps_first_key_of_pages_without_prefixes() {
        let probe = |root_prefixes: Vec<String>| {
            move |p: String| {
                let root_prefixes = root_prefixes.clone();
                async move {
                    Ok(ProbePage {
                        prefixes: if p.is_empty() {
                            root_prefixes
                        } else {
                            Vec::new()
                        },
                        truncated: true,
                        keys: 1000,
                        first_key: Some(format!("{p}first")),
                        last_key: Some(format!("{p}last")),
                    })
                }
            }
        };
        let discovery = discover_with_probe("", 16, probe(vec!["data/".to_string()])).await;
        assert_eq!(discovery.flat_runs.len(), 1);
        assert_eq!(discovery.flat_runs[0].prefix, "data/");
        assert_eq!(discovery.flat_runs[0].first_key, "data/first");
        // The root page had a CommonPrefix, which could sort before its first
        // key: the root's first key is not kept.
        assert_eq!(discovery.root_first_key, None);
        // A flat namespace's root page starts with the listing's first key.
        let discovery = discover_with_probe("", 16, probe(Vec::new())).await;
        assert_eq!(discovery.root_first_key.as_deref(), Some("first"));
        assert!(discovery.flat_runs.is_empty());
    }

    #[tokio::test]
    async fn test_flat_boundaries_reuse_a_known_first_key() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let keys: Vec<String> = (0..5_000).map(|i| format!("obj-{i:06}")).collect();
        let anchor_probes = Arc::new(AtomicUsize::new(0));
        let run = |first: Option<String>| {
            let keys = keys.clone();
            let anchor_probes = Arc::clone(&anchor_probes);
            async move {
                discover_flat_boundaries("", 16, first, |start_after| {
                    let keys = keys.clone();
                    let anchor_probes = Arc::clone(&anchor_probes);
                    async move {
                        Ok(match start_after {
                            None => {
                                anchor_probes.fetch_add(1, Ordering::SeqCst);
                                keys.first().cloned()
                            }
                            Some(sa) => keys.iter().find(|k| k.as_str() > sa.as_str()).cloned(),
                        })
                    }
                })
                .await
            }
        };
        let probed = run(None).await;
        assert_eq!(anchor_probes.load(Ordering::SeqCst), 1);
        let reused = run(Some(keys[0].clone())).await;
        assert_eq!(anchor_probes.load(Ordering::SeqCst), 1, "no anchor probe");
        assert_eq!(probed, reused);
        assert_eq!(reused.len(), 16);
    }

    #[test]
    fn test_share_budget_follows_run_sizes() {
        let pages = [1000usize; 4];
        // One run holds almost everything: it takes almost every cut, and the
        // two-page runs are capped at two cuts' worth of their pages.
        let share = share_budget(
            &[Some(2000), Some(256_000), Some(2000), Some(2000)],
            &pages,
            43,
        );
        assert_eq!(share.iter().sum::<usize>(), 43);
        assert!(share[1] >= 37, "{share:?}");
        assert!(share.iter().enumerate().all(|(i, &s)| i == 1 || s <= 2));
        // No estimates: an even split, the first runs taking the remainder.
        assert_eq!(share_budget(&[None; 4], &pages, 10), vec![3, 3, 2, 2]);
        // A run without an estimate counts as the median of the others.
        let share = share_budget(&[Some(64_000), None, Some(64_000), Some(8_000)], &pages, 20);
        assert_eq!(share.iter().sum::<usize>(), 20);
        assert!(share[1] >= 6 && share[3] <= 1, "{share:?}");
        // Every run capped at one cut per `MIN_SEGMENT_PAGES` of its pages
        // (at least one): the total stays below the budget.
        assert_eq!(
            share_budget(&[Some(2000), Some(3000)], &pages[..2], 64),
            vec![1, 1]
        );
        assert_eq!(share_budget(&[Some(40_000)], &pages[..1], 64), vec![10]);
        assert_eq!(share_budget(&[Some(8000)], &pages[..1], 0), vec![0]);
    }

    /// `partition_flat_runs` over a sorted key set: `probe(prefix, sa)` is the
    /// first key under `prefix` after `sa`, as S3 `max-keys=1` returns it.
    async fn run_partition(keys: &[String], runs: &[FlatRun], budget: usize) -> Vec<String> {
        partition_flat_runs(runs, budget, |prefix, start_after| {
            let from = start_after.map_or(0, |sa| keys.partition_point(|k| *k <= sa));
            let next = keys[from..]
                .iter()
                .take_while(|k| k.as_str() >= prefix.as_str())
                .find(|k| k.starts_with(&prefix))
                .cloned();
            std::future::ready(Ok(next))
        })
        .await
    }

    fn page_of(keys: &[String], prefix: &str) -> FlatRun {
        let from = keys.partition_point(|k| k.as_str() < prefix);
        let page: Vec<&String> = keys[from..]
            .iter()
            .take_while(|k| k.starts_with(prefix))
            .take(1000)
            .collect();
        FlatRun {
            prefix: prefix.to_string(),
            first_key: page[0].clone(),
            last_key: page[page.len() - 1].clone(),
            keys: page.len(),
        }
    }

    #[tokio::test]
    async fn test_partition_flat_runs_puts_the_budget_where_the_keys_are() {
        // Twenty flat leaves, 90% of the keys in leaf 07.
        let mut keys: Vec<String> = (0..180_000)
            .map(|i| format!("data/leaf=07/part-{i:09}-c000.snappy.parquet"))
            .collect();
        for leaf in (0..20).filter(|&l| l != 7) {
            keys.extend(
                (0..1_050).map(|i| format!("data/leaf={leaf:02}/part-{i:09}-c000.snappy.parquet")),
            );
        }
        keys.sort();
        let runs: Vec<FlatRun> = (0..20)
            .map(|l| page_of(&keys, &format!("data/leaf={l:02}/")))
            .collect();
        let budget = 43;
        let boundaries = run_partition(&keys, &runs, budget).await;
        assert!(boundaries.len() <= budget);
        assert!(boundaries.windows(2).all(|w| w[0] < w[1]));
        assert!(boundaries.iter().all(|b| keys.binary_search(b).is_ok()));
        let big: Vec<&String> = boundaries
            .iter()
            .filter(|b| b.starts_with("data/leaf=07/"))
            .collect();
        // Nearly all its size allows: sized at ~128 pages, one cut per
        // `MIN_SEGMENT_PAGES` of them.
        assert!(big.len() >= 30, "big leaf got {} of {budget}", big.len());
        // Its segments stay near the ideal size (180k / (cuts + 1)).
        let lo = keys.partition_point(|k| k.as_str() < "data/leaf=07/");
        let mut edges = vec![lo];
        edges.extend(big.iter().map(|b| keys.partition_point(|k| k <= *b)));
        edges.push(lo + 180_000);
        let widest = edges.windows(2).map(|w| w[1] - w[0]).max().unwrap();
        assert!(
            widest <= 2 * 180_000 / (big.len() + 1),
            "widest segment {widest}"
        );
    }

    #[tokio::test]
    async fn test_partition_flat_runs_splits_files_next_to_folders() {
        // 90% of the keys are files at the root, next to ten small folders:
        // the run under `obj-` is cut inside the files only.
        let mut keys: Vec<String> = (0..90_000)
            .map(|i| format!("obj-{i:09}.snappy.parquet"))
            .collect();
        for d in ["a0", "a1", "a2", "z0", "z1"] {
            keys.extend((0..2_000).map(|i| format!("{d}/part-{i:06}")));
        }
        keys.sort();
        let run = FlatRun {
            prefix: "obj-".into(),
            ..page_of(&keys, "obj-")
        };
        let boundaries = run_partition(&keys, &[run], 16).await;
        assert_eq!(boundaries.len(), 16);
        assert!(boundaries.windows(2).all(|w| w[0] < w[1]));
        let first_obj = "obj-000000000.snappy.parquet";
        let last_obj = "obj-000089999.snappy.parquet";
        assert!(
            boundaries
                .iter()
                .all(|b| b.starts_with("obj-") && b.as_str() > first_obj && b.as_str() <= last_obj)
        );
        // Every partition lies inside `obj-*` and stays evenly balanced.
        let lo = keys.partition_point(|k| k.as_str() < first_obj);
        let hi = keys.partition_point(|k| k.as_str() <= last_obj);
        let mut edges = vec![lo];
        edges.extend(boundaries.iter().map(|b| keys.partition_point(|k| k <= b)));
        edges.push(hi);
        let widest = edges.windows(2).map(|w| w[1] - w[0]).max().unwrap();
        assert!(
            widest <= 2 * 90_000 / (boundaries.len() + 1),
            "widest obj-* segment {widest}"
        );
    }

    #[tokio::test]
    async fn test_startup_discovery_respects_listing_prefix() {
        let tree = fake_tree(&[("logs/", &["logs/2025/", "logs/2026/"])]);
        let boundaries = run_discovery(tree, "logs/", 16).await;
        assert_eq!(boundaries, vec!["logs/2025/", "logs/2026/"]);
    }

    #[tokio::test]
    async fn test_startup_discovery_probe_errors_are_non_fatal() {
        let discovery = discover_with_probe("", 16, |p| async move {
            if p.is_empty() {
                Ok(ProbePage {
                    prefixes: vec!["a/".to_string(), "b/".to_string()],
                    truncated: true,
                    keys: 0,
                    first_key: None,
                    last_key: None,
                })
            } else {
                Err("probe failed".to_string())
            }
        })
        .await;
        assert_eq!(discovery.boundaries, vec!["a/", "b/"]);
    }

    #[tokio::test]
    async fn test_untruncated_root_page_reports_single_page_listing() {
        // No CommonPrefixes and no next page: the whole listing fits in one
        // request, so the caller must not pay bisection probes to split it.
        let discovery = run_discovery_full(fake_tree(&[]), "", 16, false).await;
        assert!(discovery.boundaries.is_empty());
        assert!(!discovery.root_page_truncated);
    }

    #[tokio::test]
    async fn test_single_page_decision_honors_max_keys() {
        let discovery = StartupDiscovery {
            boundaries: Vec::new(),
            root_page_truncated: false,
            root_page_keys: 500,
            flat_runs: Vec::new(),
            root_first_key: None,
            root_last_key: None,
            tails: Vec::new(),
            exact_leaf_prefixes: false,
        };
        // The probe returned the whole listing in one page, and the run's page
        // size can too.
        assert!(discovery.is_single_page_listing(None));
        assert!(discovery.is_single_page_listing(Some(1000)));
        assert!(discovery.is_single_page_listing(Some(500)));
        // A smaller page size paginates over those same keys — 50 pages at
        // --max-keys 10 — so the run does want segments.
        assert!(!discovery.is_single_page_listing(Some(10)));
        assert!(!discovery.is_single_page_listing(Some(499)));
    }

    #[tokio::test]
    async fn test_single_page_decision_requires_untruncated_page() {
        let truncated = StartupDiscovery {
            boundaries: Vec::new(),
            root_page_truncated: true,
            root_page_keys: 1000,
            flat_runs: Vec::new(),
            root_first_key: None,
            root_last_key: None,
            tails: Vec::new(),
            exact_leaf_prefixes: false,
        };
        assert!(!truncated.is_single_page_listing(None));
        // Structure found: partitioned by boundaries, not by this shortcut.
        let structured = StartupDiscovery {
            boundaries: vec!["a/".to_string()],
            root_page_truncated: false,
            root_page_keys: 3,
            flat_runs: Vec::new(),
            root_first_key: None,
            root_last_key: None,
            tails: Vec::new(),
            exact_leaf_prefixes: false,
        };
        assert!(!structured.is_single_page_listing(None));
    }

    #[tokio::test]
    async fn test_failed_root_probe_does_not_claim_single_page() {
        // A failed probe must not be read as "this bucket is tiny".
        let discovery = discover_with_probe("", 16, |_p| async move {
            Err::<ProbePage, String>("probe failed".to_string())
        })
        .await;
        assert!(discovery.boundaries.is_empty());
        assert!(discovery.root_page_truncated);
    }

    /// The first key of `obj-000000000 .. obj-{n-1}` after `after`.
    fn decimal_after(n: u64, after: &str) -> Option<String> {
        decimal_after_in("obj-", n, after)
    }

    /// `decimal_after` for keys `{prefix}{:09}`.
    fn decimal_after_in(prefix: &str, n: u64, after: &str) -> Option<String> {
        if after < prefix {
            return (n > 0).then(|| format!("{prefix}{:09}", 0));
        }
        let digits: String = after
            .strip_prefix(prefix)?
            .chars()
            .take_while(char::is_ascii_digit)
            .collect();
        let v = match digits.len() {
            0 => 0,
            9.. => digits[..9].parse::<u64>().unwrap() + 1,
            _ => format!("{:0<9}", digits).parse::<u64>().unwrap(),
        };
        (v < n).then(|| format!("{prefix}{:09}", v))
    }

    #[tokio::test]
    async fn many_cuts_of_a_large_run_cover_all_of_it() {
        // More cuts than candidates per round leave room for (512): the
        // second round over the run's extent must still reach its end, and
        // the first round's cuts are handed over before it.
        for (n, budget) in [(5_000_000u64, 511usize), (20_000_000, 511), (5_000_000, 99)] {
            let run = FlatRun {
                prefix: String::new(),
                first_key: "obj-000000000".into(),
                last_key: "obj-000000999".into(),
                keys: 1000,
            };
            let emitted = std::sync::Mutex::new(Vec::new());
            let cuts = partition_flat_runs_emitting(
                &[run],
                budget,
                |_p, sa| std::future::ready(Ok(decimal_after(n, &sa.unwrap_or_default()))),
                |first: &[String]| emitted.lock().unwrap().push(first.len()),
            )
            .await;
            assert!(cuts.len() * 10 >= budget * 9, "{n}: {} cuts", cuts.len());
            let last: u64 = cuts.last().unwrap()[4..].parse().unwrap();
            assert!(
                last * 100 >= n * 99,
                "{n} keys, {budget} cuts: last at {last}"
            );
            let emitted = emitted.into_inner().unwrap();
            // Synthetic main cuts are handed over immediately after sizing
            // (0 scale-round probes) before the tail refinement round runs.
            assert_eq!(
                emitted.len(),
                1,
                "{n} ({budget}): synthetic main cuts should stream before tail refinement: {emitted:?}"
            );
            assert!(emitted[0] > 0 && emitted[0] < cuts.len());
        }
    }

    /// A key space of `n` UUID-shaped keys spread evenly over the 128 bits,
    /// each jittered within its step by `seed`: the shape of random UUIDv4
    /// keys, without holding them.
    struct UuidSpace {
        n: u128,
        step: u128,
        seed: u64,
        prefix: &'static str,
    }

    impl UuidSpace {
        fn new(n: u128, seed: u64) -> Self {
            Self {
                n,
                step: u128::MAX / n,
                seed,
                prefix: "",
            }
        }

        fn with_prefix(mut self, prefix: &'static str) -> Self {
            self.prefix = prefix;
            self
        }

        fn key(&self, i: u128) -> String {
            let mix = |x: u64| {
                let mut h = x ^ self.seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
                h = (h ^ (h >> 33)).wrapping_mul(0xFF51_AFD7_ED55_8CCD);
                h = (h ^ (h >> 33)).wrapping_mul(0xC4CE_B9FE_1A85_EC53);
                h ^ (h >> 33)
            };
            let jitter = (u128::from(mix(i as u64)) << 64) | u128::from(mix(!(i as u64)));
            let v = i * self.step + jitter % self.step;
            let hex = format!("{:032x}", v);
            format!(
                "{}{}-{}-{}-{}-{}",
                self.prefix,
                &hex[..8],
                &hex[8..12],
                &hex[12..16],
                &hex[16..20],
                &hex[20..]
            )
        }

        /// The first key after `after`.
        fn after(&self, after: &str) -> Option<String> {
            if after < self.prefix {
                return Some(self.key(0));
            }
            let hex: String = after
                .strip_prefix(self.prefix)?
                .chars()
                .filter(|c| *c != '-')
                .take(32)
                .map(|c| if c.is_ascii_hexdigit() { c } else { 'f' })
                .collect();
            let v = u128::from_str_radix(&format!("{:0<32}", hex), 16).unwrap_or(u128::MAX);
            let i = (v / self.step).saturating_sub(1);
            (i..self.n)
                .map(|i| self.key(i))
                .find(|k| k.as_str() > after)
        }

        /// Fraction of the keys at or before `key`.
        fn fraction(&self, key: &str) -> f64 {
            let hex: String = key
                .strip_prefix(self.prefix)
                .unwrap()
                .chars()
                .filter(|c| *c != '-')
                .collect();
            let v = u128::from_str_radix(&format!("{:0<32}", hex), 16).unwrap();
            v as f64 / u128::MAX as f64
        }
    }

    #[tokio::test]
    async fn uuid_buckets_are_cut_across_the_whole_key_space() {
        for n in [20_000_000u128, 100_000_000] {
            for seed in 1..=12u64 {
                let space = UuidSpace::new(n, seed);
                let run = FlatRun {
                    prefix: String::new(),
                    first_key: space.key(0),
                    last_key: space.key(999),
                    keys: 1000,
                };
                let cuts = partition_flat_runs(&[run], 99, |_prefix, start_after| {
                    std::future::ready(Ok(space.after(&start_after.unwrap_or_default())))
                })
                .await;
                assert!(
                    cuts.len() >= 90,
                    "{n} keys, seed {seed}: {} cuts",
                    cuts.len()
                );
                let mut points: Vec<f64> = cuts.iter().map(|c| space.fraction(c)).collect();
                points.push(1.0);
                let widest = points
                    .windows(2)
                    .map(|w| w[1] - w[0])
                    .fold(points[0], f64::max);
                assert!(
                    widest < 0.03,
                    "{n} keys, seed {seed}: a segment holds {:.1}% of the keys (last cut at {:.1}%)",
                    widest * 100.0,
                    points[points.len() - 2] * 100.0
                );
            }
        }
    }

    #[tokio::test]
    async fn uuid_keys_after_a_prefix_are_cut_across_the_whole_key_space() {
        // The prefix holds letters past `f`: the keys still read as hex.
        for prefix in ["event-", "user-", "order-"] {
            for seed in 1..=12u64 {
                let space = UuidSpace::new(20_000_000, seed).with_prefix(prefix);
                let run = FlatRun {
                    prefix: String::new(),
                    first_key: space.key(0),
                    last_key: space.key(999),
                    keys: 1000,
                };
                let cuts = partition_flat_runs(&[run], 99, |_prefix, start_after| {
                    std::future::ready(Ok(space.after(&start_after.unwrap_or_default())))
                })
                .await;
                assert!(
                    cuts.len() >= 90,
                    "{prefix}, seed {seed}: {} cuts",
                    cuts.len()
                );
                let mut points: Vec<f64> = cuts.iter().map(|c| space.fraction(c)).collect();
                points.push(1.0);
                let widest = points
                    .windows(2)
                    .map(|w| w[1] - w[0])
                    .fold(points[0], f64::max);
                assert!(
                    widest < 0.03,
                    "{prefix}, seed {seed}: a segment holds {:.1}% of the keys",
                    widest * 100.0
                );
            }
        }
    }

    #[tokio::test]
    async fn decimal_keys_after_a_hex_looking_prefix_stay_decimal() {
        // `ca-`, `db-`, `feed-`: hex letters before the number, which is
        // still decimal; read as hex, the cuts overshoot the run.
        for prefix in ["ca-", "db-", "feed-"] {
            for n in [1_000_000u64, 5_000_000] {
                let run = FlatRun {
                    prefix: String::new(),
                    first_key: format!("{prefix}000000000"),
                    last_key: format!("{prefix}000000999"),
                    keys: 1000,
                };
                let cuts = partition_flat_runs(&[run], 99, |_p, sa| {
                    std::future::ready(Ok(decimal_after_in(prefix, n, &sa.unwrap_or_default())))
                })
                .await;
                assert!(cuts.len() >= 90, "{prefix} {n}: {} cuts", cuts.len());
                let mut points: Vec<u64> = cuts
                    .iter()
                    .map(|c| c[prefix.len()..].parse().unwrap())
                    .collect();
                points.push(n);
                let widest = points
                    .windows(2)
                    .map(|w| w[1] - w[0])
                    .fold(points[0], u64::max);
                assert!(
                    widest * 100 < n * 3,
                    "{prefix} {n}: a segment holds {widest} keys (last cut at {})",
                    points[points.len() - 2]
                );
            }
        }
    }

    /// Cuts of `obj-{:09}` x `n` for `budget`, with every probe taking
    /// 200 ms of a paused clock: (cuts, probes, round trips).
    async fn timed_cuts(n: u64, budget: usize) -> (Vec<String>, usize, u128) {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let probes = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&probes);
        let run = FlatRun {
            prefix: String::new(),
            first_key: "obj-000000000".into(),
            last_key: "obj-000000999".into(),
            keys: 1000,
        };
        let began = tokio::time::Instant::now();
        let cuts = partition_flat_runs(&[run], budget, move |_p, sa| {
            counted.fetch_add(1, Ordering::Relaxed);
            let next = decimal_after(n, &sa.unwrap_or_default());
            async move {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                Ok(next)
            }
        })
        .await;
        let rtts = began.elapsed().as_millis() / 200;
        (cuts, probes.load(Ordering::Relaxed), rtts)
    }

    #[tokio::test(start_paused = true)]
    async fn a_window_wide_budget_is_cut_in_scale_rounds() {
        // A share of 1,023 cuts (a window opened to 1,024: six cores at
        // 200 ms) of runs of 5M and 20M keys: what a scale round returns
        // (about 512), in a sizing round and at most two cut rounds, past
        // 99% of the run, and no fallback to bisection (1.11: 26 round
        // trips, the last cut at 80%).
        for (n, most_rtts) in [(5_000_000u64, 3u128), (20_000_000, 4)] {
            let (cuts, probes, rtts) = timed_cuts(n, 1023).await;
            assert!(cuts.len() >= 500, "{n}: {} cuts", cuts.len());
            let last: u64 = cuts.last().unwrap()[4..].parse().unwrap();
            assert!(last * 100 >= n * 99, "{n}: last cut at {last}");
            assert!(rtts <= most_rtts, "{n}: {rtts} round trips");
            assert!(probes <= 512 + 512 + 24, "{n}: {probes} probes");
        }
        // A run of 4-16M keys is sized in one round and cut in one round (2 RTTs total).
        let (_, _, rtts) = timed_cuts(5_000_000, 99).await;
        assert!(rtts <= 2, "5M, 99 cuts: {rtts} round trips");
    }

    #[tokio::test]
    async fn test_startup_discovery_descends_narrow_deep_prefix_chain() {
        // A 5-level single-folder chain (depth > STARTUP_DISCOVERY_MAX_DEPTH = 3)
        // fanning out to 24 partitions at depth 6: narrow frontier (<= 8) must
        // keep descending so all 24 leaf prefixes are discovered at startup.
        let leaves: Vec<String> = (0..24)
            .map(|i| format!("org/team/env/year/month/part-{i:02}/"))
            .collect();
        let leaf_refs: Vec<&str> = leaves.iter().map(String::as_str).collect();
        let tree = fake_tree(&[
            ("", &["org/"]),
            ("org/", &["org/team/"]),
            ("org/team/", &["org/team/env/"]),
            ("org/team/env/", &["org/team/env/year/"]),
            ("org/team/env/year/", &["org/team/env/year/month/"]),
            ("org/team/env/year/month/", &leaf_refs),
        ]);
        let boundaries = run_discovery(tree, "", 24).await;
        assert_eq!(boundaries.len(), 24);
        let deep_parts = boundaries
            .iter()
            .filter(|b| b.starts_with("org/team/env/year/month/part-"))
            .count();
        assert!(
            deep_parts >= 18,
            "expected deep depth-6 leaf partitions to be discovered, got {deep_parts}: {boundaries:?}"
        );
    }

    #[tokio::test]
    async fn test_partition_flat_runs_streaming_emits_round_one_before_round_two() {
        // When a flat run requires two scale rounds (budget > 256), streaming
        // must hand over Round-1's ~256 cuts via `emit` before Round-2 runs.
        let n = 5_000_000u64;
        let run = FlatRun {
            prefix: String::new(),
            first_key: "obj-000000000".into(),
            last_key: "obj-000000999".into(),
            keys: 1000,
        };
        let batches = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Vec<String>>::new()));
        let sink = std::sync::Arc::clone(&batches);
        let cuts = partition_flat_runs_emitting(
            &[run],
            512,
            |_p, sa| std::future::ready(Ok(decimal_after(n, &sa.unwrap_or_default()))),
            move |batch| {
                if !batch.is_empty() {
                    sink.lock().unwrap().push(batch.to_vec());
                }
            },
        )
        .await;
        let recorded = batches.lock().unwrap();
        assert_eq!(
            recorded.len(),
            1,
            "expected one Round-1 handover batch before Round-2"
        );
        assert!(
            recorded[0].len() >= 200 && recorded[0].len() < cuts.len(),
            "first emitted batch should be Round-1 cuts (got {} vs total {})",
            recorded[0].len(),
            cuts.len()
        );
        assert!(
            recorded[0].windows(2).all(|w| w[0] < w[1]),
            "emitted Round-1 cuts must be strictly sorted"
        );
    }

    #[tokio::test]
    async fn test_deep_single_child_chain_fast_forwards_in_parallel_rtt() {
        let leaves: Vec<String> = (0..16).map(|i| format!("a/b/c/d/e/f/g/p{i:02}/")).collect();
        let leaf_refs: Vec<&str> = leaves.iter().map(String::as_str).collect();
        let tree = fake_tree(&[
            ("", &["a/"]),
            ("a/", &["a/b/"]),
            ("a/b/", &["a/b/c/"]),
            ("a/b/c/", &["a/b/c/d/"]),
            ("a/b/c/d/", &["a/b/c/d/e/"]),
            ("a/b/c/d/e/", &["a/b/c/d/e/f/"]),
            ("a/b/c/d/e/f/", &["a/b/c/d/e/f/g/"]),
            ("a/b/c/d/e/f/g/", &leaf_refs),
        ]);
        let fk_calls = std::sync::atomic::AtomicUsize::new(0);
        let fk_probe = |p: String| {
            fk_calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            std::future::ready(Ok::<Option<String>, String>(Some(format!(
                "{}c/d/e/f/g/p00/obj-0001",
                p
            ))))
        };
        let disc = discover_with_paged_probe(
            "",
            &|| 16,
            &|_| {},
            |p: String, _pages| {
                let prefixes = tree.get(&p).cloned().unwrap_or_default();
                async move {
                    Ok(ProbePage {
                        prefixes,
                        truncated: false,
                        keys: 0,
                        first_key: None,
                        last_key: None,
                    })
                }
            },
            Some(&fk_probe),
        )
        .await;
        assert_eq!(fk_calls.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(disc.boundaries.len(), 16);
        assert!(
            disc.boundaries
                .iter()
                .any(|b| b.starts_with("a/b/c/d/e/f/g/p"))
        );
    }

    #[test]
    fn test_align_extra_cut_pages_stays_whole_page_and_capped() {
        assert_eq!(align_extra_cut_pages(1, 1), Vec::<usize>::new());
        assert_eq!(align_extra_cut_pages(2, 1), vec![1]);
        assert_eq!(align_extra_cut_pages(2, 5), vec![1]);
        assert_eq!(align_extra_cut_pages(4, 1), vec![2]);
        assert_eq!(align_extra_cut_pages(4, 3), vec![1, 2, 3]);
        assert_eq!(align_extra_cut_pages(4, 10), vec![1, 2, 3]);
        let cuts = align_extra_cut_pages(10, 3);
        assert_eq!(cuts.len(), 3);
        assert!(cuts.windows(2).all(|w| w[0] < w[1]));
        assert!(cuts.iter().all(|c| (1..10).contains(c)));
    }

    #[tokio::test]
    async fn test_wide_hex_root_prefixes_produce_scale_sample_and_lean_page1() {
        let hex_prefixes: Vec<String> = (0..1000u32).map(|i| format!("{i:04x}/")).collect();
        let no_first_key = |_p: String| std::future::ready(Ok::<Option<String>, String>(None));
        let disc = discover_with_paged_probe(
            "",
            &|| 256,
            &|_| {},
            |p: String, _pages| {
                let prefixes = if p.is_empty() {
                    hex_prefixes.clone()
                } else {
                    Vec::new()
                };
                async move {
                    Ok(ProbePage {
                        prefixes,
                        truncated: p.is_empty(),
                        keys: 0,
                        first_key: None,
                        last_key: None,
                    })
                }
            },
            Some(&no_first_key),
        )
        .await;
        assert_eq!(disc.boundaries.len(), 16);
        assert_eq!(disc.tails.len(), 1);
        assert_eq!(
            disc.tails[0].scale_sample,
            Some(("0000/".to_string(), "03e7/".to_string(), 1000))
        );
    }

    #[tokio::test]
    async fn test_wide_prefix_tail_uses_full_budget_and_catches_post_alphabet_tail() {
        // Case 1: 65,536 hex prefixes (`0000/`..`ffff/`) + post-alphabet `zzz/` tail.
        let mut keys: Vec<String> = (0..65_536u32).map(|i| format!("{i:04x}/obj")).collect();
        for i in 0..500u32 {
            keys.push(format!("zzz/file-{i:04}"));
        }
        let keys_ref = &keys;
        let probe = |sa: Option<String>| async move {
            let found = match sa.as_deref() {
                Some(s) => {
                    let idx = keys_ref.partition_point(|k| k.as_str() <= s);
                    keys_ref.get(idx).cloned()
                }
                None => keys_ref.first().cloned(),
            };
            Ok::<Option<String>, String>(found)
        };
        let cuts =
            partition_wide_prefix_tail_emitting("", "0000/", "03e7/", 1000, 128, probe, |_| {})
                .await;
        assert!(
            cuts.len() >= 90,
            "65K hex bucket with budget=128 must not be capped at 16 cuts (got {})",
            cuts.len()
        );
        assert!(
            cuts.iter().any(|c| c.starts_with("zzz/")),
            "post-alphabet zzz/ tail must be discovered and partitioned: last={:?}",
            cuts.last()
        );

        // Case 2: 3,000 hex prefixes (`0000/`..`0bb7/`) with budget=64 (previously capped at 1 cut).
        let short_keys: Vec<String> = (0..3_000u32).map(|i| format!("{i:04x}/obj")).collect();
        let short_ref = &short_keys;
        let short_probe = |sa: Option<String>| async move {
            let found = match sa.as_deref() {
                Some(s) => {
                    let idx = short_ref.partition_point(|k| k.as_str() <= s);
                    short_ref.get(idx).cloned()
                }
                None => short_ref.first().cloned(),
            };
            Ok::<Option<String>, String>(found)
        };
        let short_cuts = partition_wide_prefix_tail_emitting(
            "",
            "0000/",
            "03e7/",
            1000,
            64,
            short_probe,
            |_| {},
        )
        .await;
        assert!(
            short_cuts.len() >= 48,
            "3K hex prefixes with budget=64 must use full budget instead of 1 cut (got {})",
            short_cuts.len()
        );

        // Case 3: 1,600 hex prefixes (fits within next - reached == 1, i.e. 1..2 page multiples)
        // must still refine fractionally instead of collapsing into a 1-cut tail.
        let frac_keys: Vec<String> = (0..1_600u32).map(|i| format!("{i:04x}/obj")).collect();
        let frac_ref = &frac_keys;
        let frac_probe = |sa: Option<String>| async move {
            let found = match sa.as_deref() {
                Some(s) => {
                    let idx = frac_ref.partition_point(|k| k.as_str() <= s);
                    frac_ref.get(idx).cloned()
                }
                None => frac_ref.first().cloned(),
            };
            Ok::<Option<String>, String>(found)
        };
        let frac_cuts =
            partition_wide_prefix_tail_emitting("", "0000/", "03e7/", 1000, 32, frac_probe, |_| {})
                .await;
        assert!(
            frac_cuts.len() >= 20,
            "1.6K hex prefixes with budget=32 must refine fractionally (got {})",
            frac_cuts.len()
        );
    }

    #[tokio::test]
    async fn test_wide_prefix_root_marker_and_multi_family_flat_post_scope() {
        // 1) Root with `_SUCCESS` marker + 1,000 hex CommonPrefixes must still hit wide_scale_root.
        let cps: Vec<String> = (0..1000u32).map(|i| format!("{i:04x}/")).collect();
        let no_first_key = |_p: String| std::future::ready(Ok::<Option<String>, String>(None));
        let disc = discover_with_paged_probe(
            "",
            &|| 256,
            &|_| {},
            |p: String, _pages| {
                let prefixes = if p.is_empty() {
                    cps.clone()
                } else {
                    Vec::new()
                };
                async move {
                    Ok(ProbePage {
                        prefixes,
                        truncated: p.is_empty(),
                        keys: usize::from(p.is_empty()),
                        first_key: p.is_empty().then(|| "_SUCCESS".into()),
                        last_key: p.is_empty().then(|| "_SUCCESS".into()),
                    })
                }
            },
            Some(&no_first_key),
        )
        .await;
        assert_eq!(disc.tails.len(), 1);
        assert_eq!(
            disc.tails[0].scale_sample,
            Some(("0000/".to_string(), "03e7/".to_string(), 1000))
        );

        // 2) Multi-family flat bucket (`2025-000000..2025-039999` + `2026-000000..2026-039999`):
        //    dense sizing on `2025-*` must capture `2026-*` as `post_scope_key` and partition it.
        let mut keys: Vec<String> = (0..40_000u32).map(|i| format!("2025-{i:06}")).collect();
        keys.extend((0..40_000u32).map(|i| format!("2026-{i:06}")));
        let keys_ref = &keys;
        let run = FlatRun {
            prefix: String::new(),
            keys: 1000,
            first_key: keys[0].clone(),
            last_key: keys[999].clone(),
        };
        let cuts = partition_flat_runs_emitting(
            &[run],
            32,
            |_pfx: String, sa: Option<String>| async move {
                let found = match sa.as_deref() {
                    Some(s) => {
                        let idx = keys_ref.partition_point(|k| k.as_str() <= s);
                        keys_ref.get(idx).cloned()
                    }
                    None => keys_ref.first().cloned(),
                };
                Ok::<Option<String>, String>(found)
            },
            |_| {},
        )
        .await;
        let c2025 = cuts.iter().filter(|c| c.starts_with("2025-")).count();
        let c2026 = cuts.iter().filter(|c| c.starts_with("2026-")).count();
        assert!(
            c2025 >= 4 && c2026 >= 4,
            "multi-family flat bucket must partition both 2025-* ({c2025}) and 2026-* ({c2026})"
        );
    }

    #[tokio::test]
    async fn test_v334_distribution_matrix_multi_family_gapped_wide_and_small_c() {
        // 1) Full-width 6-digit family (`2025-000000..2025-999999` sampled at 1K/page) + `2026-*`:
        //    dense sizing hits space ceiling AND probes `past_ceiling_key()` to catch `2026-*`
        //    without emitting a bogus `proven_miss_key`.
        let dense = crate::flat_cut::size_run_pages_dense(
            "2025-000000",
            "2025-000999",
            "",
            &|sa: String| async move {
                if sa.as_str() < "2025-999999" {
                    // Dense synthetic oracle for `2025-000000..=2025-999999`.
                    let next = if let Some(rest) = sa.strip_prefix("2025-")
                        && let Ok(n) = rest.parse::<u32>()
                        && n < 999_999
                    {
                        format!("2025-{:06}", n + 1)
                    } else {
                        "2026-000000".to_string()
                    };
                    Ok::<Option<String>, String>(Some(next))
                } else {
                    Ok(Some("2026-000000".to_string()))
                }
            },
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            dense.post_scope_key.as_deref(),
            Some("2026-000000"),
            "full-width family hitting space ceiling must detect post-ceiling family"
        );
        assert!(
            dense.proven_miss_key.is_none(),
            "proven_miss_key must stay None whenever an out-of-scope follow-on family exists"
        );

        // 2) Gapped Family 1 (`2025-000000..005999`, gap, `2025-040000..045999`) + Family 2 (`2026-*`):
        //    non-contiguous `scale_round` fallback must STILL partition `2026-*`.
        let mut gapped: Vec<String> = (0..6_000u32).map(|i| format!("2025-{i:06}")).collect();
        gapped.extend((40_000..46_000u32).map(|i| format!("2025-{i:06}")));
        gapped.extend((0..30_000u32).map(|i| format!("2026-{i:06}")));
        let gapped_ref = &gapped;
        let run = FlatRun {
            prefix: String::new(),
            keys: 1000,
            first_key: gapped[0].clone(),
            last_key: gapped[999].clone(),
        };
        let (cuts, miss) = partition_flat_runs_emitting_with_bound(
            &[run],
            24,
            |_p, sa| async move {
                let found = match sa.as_deref() {
                    Some(s) => {
                        let idx = gapped_ref.partition_point(|k| k.as_str() <= s);
                        gapped_ref.get(idx).cloned()
                    }
                    None => gapped_ref.first().cloned(),
                };
                Ok::<Option<String>, String>(found)
            },
            |_| {},
        )
        .await;
        assert!(
            miss.is_none(),
            "multi-family gapped bucket must not report proven_miss_key"
        );
        assert!(
            cuts.iter().any(|c| c.starts_with("2026-")),
            "gapped Family 1 fallback must still discover Family 2 (2026-*): {cuts:?}"
        );

        // 3) Wide-prefix tail must only emit cuts strictly after `last_prefix` (`03e7/`),
        //    never re-cutting Page 1's `[0000/..03e7/]` into slivers.
        let wide_keys: Vec<String> = (0..4_000u32).map(|i| format!("{i:04x}/obj")).collect();
        let wide_ref = &wide_keys;
        let wide_cuts = partition_wide_prefix_tail_emitting(
            "",
            "0000/",
            "03e7/",
            1000,
            32,
            |sa| async move {
                let found = match sa.as_deref() {
                    Some(s) => {
                        let idx = wide_ref.partition_point(|k| k.as_str() <= s);
                        wide_ref.get(idx).cloned()
                    }
                    None => wide_ref.first().cloned(),
                };
                Ok::<Option<String>, String>(found)
            },
            |_| {},
        )
        .await;
        assert!(wide_cuts.len() >= 24, "got {} cuts", wide_cuts.len());
        assert!(
            wide_cuts.iter().all(|c| c.as_str() > "03e7/"),
            "wide-prefix tail must not re-cut Page 1 [0000/..03e7/]: first={:?}",
            wide_cuts.first()
        );

        // 4) Gapped wide-prefix series with `reached >= 4` (`0000..03e7` + huge gap + `4000..4fff`)
        //    must NOT bypass `dense.contiguous` and synthesize empty-gap cuts.
        let mut gapped_wide: Vec<String> = (0..1_000u32).map(|i| format!("{i:04x}/obj")).collect();
        gapped_wide.extend((0x4000..0x5000u32).map(|i| format!("{i:04x}/obj")));
        let gw_ref = &gapped_wide;
        let gw_cuts = partition_wide_prefix_tail_emitting(
            "",
            "0000/",
            "03e7/",
            1000,
            32,
            |sa| async move {
                let found = match sa.as_deref() {
                    Some(s) => {
                        let idx = gw_ref.partition_point(|k| k.as_str() <= s);
                        gw_ref.get(idx).cloned()
                    }
                    None => gw_ref.first().cloned(),
                };
                Ok::<Option<String>, String>(found)
            },
            |_| {},
        )
        .await;
        assert!(
            gw_cuts.is_empty(),
            "gapped wide-prefix series with reached >= 4 must fall back to open bisection instead of synthesizing gap cuts"
        );

        // 5) 1,000 tiny leaf dirs with explicit small `-c 4` (`target = 16`) must NOT amplify to 1,000 segments.
        let dirs: Vec<String> = (0..1_000u32).map(|i| format!("d{i:04}/")).collect();
        let no_fk = |_p: String| std::future::ready(Ok::<Option<String>, String>(None));
        let small_c = discover_with_paged_probe(
            "",
            &|| 16,
            &|_| {},
            |p: String, _pages| {
                let prefixes = if p.is_empty() {
                    dirs.clone()
                } else {
                    Vec::new()
                };
                async move {
                    Ok(ProbePage {
                        prefixes,
                        truncated: false,
                        keys: 0,
                        first_key: None,
                        last_key: None,
                    })
                }
            },
            Some(&no_fk),
        )
        .await;
        assert_eq!(small_c.boundaries.len(), 16);
        assert!(
            !small_c.exact_leaf_prefixes,
            "small explicit -c must not force 1,000 exact-leaf segments"
        );
    }

    #[tokio::test]
    async fn wide_prefix_scale_sample_detects_hex_and_base36_from_full_page1_prefixes() {
        // 1) Page 1 has 513 hex prefixes `0000/`..`0200/`: endpoints are all digits,
        //    but middle entries contain `000a/`..`01ff/`. Full-page scan must infer hex!
        let hex_page1: Vec<String> = (0u32..=0x0200).map(|i| format!("{i:04x}/")).collect();
        assert_eq!(hex_page1.first().unwrap(), "0000/");
        assert_eq!(hex_page1.last().unwrap(), "0200/");
        let ((first, last, count), scale) = wide_prefix_scale_sample("", &hex_page1)
            .expect("0000/..0200/ hex page must resolve RunScale");
        assert_eq!(
            (first.as_str(), last.as_str(), count),
            ("0000/", "0200/", 513)
        );
        // Hex past_ceiling_key is past `ffff`, NOT decimal `9999`!
        let past = scale.past_ceiling_key().unwrap();
        assert!(
            past.as_str() > "ffff/",
            "expected hex ceiling past ffff/, got {past}"
        );

        // Verify partition_wide_prefix_tail_with_scale_emitting covers all of 0000/..ffff/!
        let cuts = partition_wide_prefix_tail_with_scale_emitting(
            "",
            &first,
            &last,
            count,
            &scale,
            32,
            |sa| async move {
                let Some(s) = sa else {
                    return Ok(Some("0000/obj".to_string()));
                };
                if s.as_str() >= "ffff/" {
                    return Ok(None);
                }
                let raw = s.trim_end_matches('/');
                let v = u32::from_str_radix(raw, 16)
                    .map(|n| n.saturating_add(1).min(0xffff))
                    .unwrap_or(0xffff);
                let cand = format!("{v:04x}/obj");
                Ok((cand.as_str() > s.as_str()).then_some(cand))
            },
            |_| {},
        )
        .await;
        assert!(
            cuts.iter().any(|c| c.as_str() >= "a000"),
            "hex tail partitioning must cover a000..ffff, got {cuts:?}"
        );

        // 2) Prefixed decimal `d0000/`..`d0999/`: literal stem `d` stays in scope, stays decimal.
        let dec_page1: Vec<String> = (0u32..1000).map(|i| format!("d{i:04}/")).collect();
        let (_, dec_scale) = wide_prefix_scale_sample("", &dec_page1).unwrap();
        assert_eq!(dec_scale.scope, "d");
        let dec_past = dec_scale.past_ceiling_key().unwrap();
        assert!(
            dec_past.as_str() > "d9999" && dec_past.as_str() < "da000",
            "d0000/..d0999/ must stay decimal with scope 'd', got ceiling {dec_past}"
        );

        // 3) Base36 page whose endpoints are hex-looking (`0000/`..`03e7/`) but middle has `000g/`..`000z/`.
        let mut b36_page1: Vec<String> = (0u32..999).map(|i| format!("{i:04x}/")).collect();
        b36_page1[10] = "000g/".to_string();
        b36_page1[11] = "000z/".to_string();
        b36_page1.push("03e7/".to_string());
        b36_page1.sort();
        let (_, b36_scale) = wide_prefix_scale_sample("", &b36_page1).unwrap();
        let b36_past = b36_scale.past_ceiling_key().unwrap();
        assert!(
            b36_past.as_str() > "zzzz",
            "base36 page must infer alphabet through 'z', got ceiling {b36_past}"
        );
    }

    #[tokio::test]
    async fn uuidv7_flat_run_preserves_budget_and_achieves_low_skew() {
        // 100,000 RFC 9562 UUIDv7 keys (~53 minutes at 32 ms/key); Page 1
        // (1,000 keys) sits entirely inside the first 65.536s window `0193c5a0-`.
        let keys: Vec<String> = (0..100_000usize)
            .map(|i| {
                let ts_ms: u64 = 0x0193_c5a0_0000 + (i as u64) * 32;
                let hi = (ts_ms >> 16) as u32;
                let lo = (ts_ms & 0xffff) as u16;
                format!("{hi:08x}-{lo:04x}-7000-8000-{i:012x}")
            })
            .collect();
        let keys = std::sync::Arc::new(keys);
        let probes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let run = FlatRun {
            prefix: String::new(),
            first_key: keys[0].clone(),
            last_key: keys[999].clone(),
            keys: 1000,
        };
        let k_ref = keys.clone();
        let p_ref = probes.clone();
        let cuts = partition_flat_runs(std::slice::from_ref(&run), 63, move |_pfx, sa| {
            let k_ref = k_ref.clone();
            let p_ref = p_ref.clone();
            async move {
                p_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let next = match sa {
                    None => k_ref.first().cloned(),
                    Some(after) => {
                        let idx = k_ref.partition_point(|k| k.as_str() <= after.as_str());
                        k_ref.get(idx).cloned()
                    }
                };
                Ok::<Option<String>, String>(next)
            }
        })
        .await;

        assert!(
            cuts.len() >= 55,
            "UUIDv7 must preserve full cut budget instead of collapsing to 1 segment, got {} cuts",
            cuts.len()
        );
        // Compute exact segment key counts and verify max/mean skew <= 2.5x.
        let mut prev_idx = 0usize;
        let mut seg_sizes = Vec::with_capacity(cuts.len() + 1);
        for cut in &cuts {
            let idx = keys.partition_point(|k| k.as_str() <= cut.as_str());
            seg_sizes.push(idx.saturating_sub(prev_idx));
            prev_idx = idx;
        }
        seg_sizes.push(keys.len().saturating_sub(prev_idx));
        let max_seg = *seg_sizes.iter().max().unwrap_or(&0);
        let mean_seg = keys.len() as f64 / seg_sizes.len() as f64;
        let skew = max_seg as f64 / mean_seg;
        assert!(
            skew <= 2.5,
            "UUIDv7 segment skew too high: max={max_seg}, mean={mean_seg:.1}, skew={skew:.2}x, probes={}",
            probes.load(std::sync::atomic::Ordering::Relaxed)
        );
        assert!(
            probes.load(std::sync::atomic::Ordering::Relaxed) <= 120,
            "UUIDv7 partitioning spent too many probes: {}",
            probes.load(std::sync::atomic::Ordering::Relaxed)
        );

        // Multi-run (Coarse sizing) UUIDv7 directory alongside a normal directory.
        let run_a = FlatRun {
            prefix: "events/".to_string(),
            first_key: format!("events/{}", keys[0]),
            last_key: format!("events/{}", keys[999]),
            keys: 1000,
        };
        let run_b = FlatRun {
            prefix: "static/".to_string(),
            first_key: "static/obj-000000".to_string(),
            last_key: "static/obj-000999".to_string(),
            keys: 1000,
        };
        let k_ref = keys.clone();
        let multi_cuts = partition_flat_runs(&[run_a, run_b], 32, move |pfx, sa| {
            let k_ref = k_ref.clone();
            async move {
                if pfx == "events/" {
                    let next = match sa {
                        None => k_ref.first().map(|k| format!("events/{k}")),
                        Some(after) => {
                            let rel = after.strip_prefix("events/").unwrap_or("");
                            let idx = k_ref.partition_point(|k| k.as_str() <= rel);
                            k_ref.get(idx).map(|k| format!("events/{k}"))
                        }
                    };
                    Ok::<Option<String>, String>(next)
                } else {
                    let after_n = sa
                        .as_deref()
                        .and_then(|s| s.strip_prefix("static/obj-"))
                        .and_then(|d| d.parse::<usize>().ok())
                        .map(|n| n + 1)
                        .unwrap_or(0);
                    Ok((after_n < 20_000).then(|| format!("static/obj-{after_n:06}")))
                }
            }
        })
        .await;
        let event_cuts = multi_cuts
            .iter()
            .filter(|c| c.starts_with("events/"))
            .count();
        assert!(
            event_cuts >= 10,
            "multi-run UUIDv7 directory must not starve under coarse sizing, got {event_cuts} cuts"
        );
    }

    #[tokio::test]
    async fn hive_daily_and_hourly_date_prefixes_avoid_coarse_scale_short_circuit() {
        // 1) Hive daily: 2,555 partitions `dt=2020-01-01/`..`dt=2026-12-31/`.
        let days_in_month = [31u32, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
        let mut daily = Vec::with_capacity(2555);
        for year in 2020u32..=2026 {
            for (m_idx, &days) in days_in_month.iter().enumerate() {
                for day in 1..=days {
                    daily.push(format!("dt={year:04}-{:02}-{day:02}/", m_idx + 1));
                }
            }
        }
        assert!(
            wide_prefix_scale_sample("", &daily[..1000]).is_none(),
            "Hive daily Page 1 must reject coarse year-only RunScale fit"
        );
        let daily_arc = std::sync::Arc::new(daily.clone());
        let no_first_key = |_p: String| std::future::ready(Ok::<Option<String>, String>(None));
        let daily_disc = discover_with_paged_probe(
            "",
            &|| 64,
            &|_| {},
            move |p, max_pages| {
                let daily_arc = daily_arc.clone();
                async move {
                    if !p.is_empty() {
                        return Ok::<ProbePage, String>(ProbePage {
                            prefixes: Vec::new(),
                            truncated: false,
                            keys: 0,
                            first_key: None,
                            last_key: None,
                        });
                    }
                    let mut collected = Vec::new();
                    let mut start_idx = 0usize;
                    let mut truncated = false;
                    for page_num in 1..=max_pages {
                        let end_idx = (start_idx + 1000).min(daily_arc.len());
                        let page_slice = &daily_arc[start_idx..end_idx];
                        truncated = end_idx < daily_arc.len();
                        let wide_scale_page1 = page_num == 1
                            && truncated
                            && wide_prefix_scale_sample("", page_slice).is_some();
                        collected.extend(page_slice.iter().cloned());
                        start_idx = end_idx;
                        if !truncated || wide_scale_page1 {
                            break;
                        }
                    }
                    Ok(ProbePage {
                        prefixes: collected,
                        truncated,
                        keys: 0,
                        first_key: None,
                        last_key: None,
                    })
                }
            },
            Some(&no_first_key),
        )
        .await;
        // Root pagination reads all 3 pages (2,555 <= 8*1,000) with zero tail run
        // and picks 64 evenly-spread real date prefixes across all 7 years.
        assert!(
            daily_disc.tails.is_empty(),
            "2,555 Hive daily prefixes must paginate completely instead of short-circuiting at Page 1"
        );
        assert_eq!(daily_disc.boundaries.len(), 64);
        assert!(
            daily_disc
                .boundaries
                .last()
                .is_some_and(|b| b.starts_with("dt=2026-")),
            "daily boundaries must reach 2026, got last {:?}",
            daily_disc.boundaries.last()
        );
        // Check segment skew across the 2,555 prefixes is near 1.0x.
        let mut prev = 0usize;
        let mut max_span = 0usize;
        for b in &daily_disc.boundaries {
            let idx = daily.partition_point(|k| k.as_str() < b.as_str());
            max_span = max_span.max(idx.saturating_sub(prev));
            prev = idx;
        }
        max_span = max_span.max(daily.len().saturating_sub(prev));
        let mean_span = daily.len() as f64 / (daily_disc.boundaries.len() + 1) as f64;
        assert!(
            (max_span as f64) / mean_span <= 1.25,
            "Hive daily boundary skew too high: max={max_span}, mean={mean_span:.1}"
        );

        // 2) Hive hourly: 8,760 partitions `dt=2025-01-01-00/`..`dt=2025-12-31-23/`.
        let mut hourly = Vec::with_capacity(8760);
        for (m_idx, &days) in days_in_month.iter().enumerate() {
            for day in 1..=days {
                for hour in 0u32..24 {
                    hourly.push(format!("dt=2025-{:02}-{day:02}-{hour:02}/", m_idx + 1));
                }
            }
        }
        assert!(
            wide_prefix_scale_sample("", &hourly[..1000]).is_none(),
            "Hive hourly Page 1 must reject coarse month-only RunScale fit"
        );
        let hourly_arc = std::sync::Arc::new(hourly.clone());
        let hourly_disc = discover_with_paged_probe(
            "",
            &|| 64,
            &|_| {},
            move |p, max_pages| {
                let hourly_arc = hourly_arc.clone();
                async move {
                    if !p.is_empty() {
                        return Ok::<ProbePage, String>(ProbePage {
                            prefixes: Vec::new(),
                            truncated: false,
                            keys: 0,
                            first_key: None,
                            last_key: None,
                        });
                    }
                    let mut collected = Vec::new();
                    let mut start_idx = 0usize;
                    let mut truncated = false;
                    for page_num in 1..=max_pages {
                        let end_idx = (start_idx + 1000).min(hourly_arc.len());
                        let page_slice = &hourly_arc[start_idx..end_idx];
                        truncated = end_idx < hourly_arc.len();
                        let wide_scale_page1 = page_num == 1
                            && truncated
                            && wide_prefix_scale_sample("", page_slice).is_some();
                        collected.extend(page_slice.iter().cloned());
                        start_idx = end_idx;
                        if !truncated || wide_scale_page1 {
                            break;
                        }
                    }
                    Ok(ProbePage {
                        prefixes: collected,
                        truncated,
                        keys: 0,
                        first_key: None,
                        last_key: None,
                    })
                }
            },
            Some(&no_first_key),
        )
        .await;
        // Paginates 8 root pages (8,000 of 8,760 prefixes, covering Jan..Nov!)
        // and leaves only a tiny 760-prefix Dec tail run without scale misfit.
        assert_eq!(hourly_disc.boundaries.len(), 64);
        assert!(
            hourly_disc
                .boundaries
                .last()
                .is_some_and(|b| b.as_str() >= "dt=2025-11-"),
            "hourly discovery must paginate past Page 1 (Jan-Feb) into Nov, got last {:?}",
            hourly_disc.boundaries.last()
        );
        assert_eq!(hourly_disc.tails.len(), 1);
        assert!(
            hourly_disc.tails[0].scale.is_none(),
            "Hive hourly tail run must not carry a mis-fitted coarse scale"
        );
    }

    #[tokio::test]
    async fn cross_window_short_tail_never_reprobes_or_reemits_duplicates() {
        // First UUIDv7 window spans ~20 pages (`0193c5a0-0000-...`..`0193c5a0-ffff-...`),
        // followed by a tiny 10-key post-window tail in `0193c5a1-`.
        // Previously, `min_needed` judged against full `share + 1 = 64` instead of
        // `scope_budget = 5`, causing Path 1 to fall through into Path 2 & Path 3,
        // re-probing 100+ times and re-emitting `post_first` duplicates.
        let mut keys: Vec<String> = (0..20_000usize)
            .map(|i| {
                let lo = ((i as u64) * 0x10000 / 20_000) as u16;
                format!("0193c5a0-{lo:04x}-7000-8000-{i:012x}")
            })
            .collect();
        for i in 0..10usize {
            keys.push(format!("0193c5a1-{i:04x}-7000-8000-{i:012x}"));
        }
        keys.sort();

        let run = FlatRun {
            prefix: String::new(),
            first_key: keys[0].clone(),
            last_key: keys[999].clone(),
            keys: 1000,
        };
        let probes = std::sync::atomic::AtomicUsize::new(0);
        let streamed = std::sync::Mutex::new(Vec::<String>::new());
        let cuts = partition_flat_runs_emitting(
            &[run],
            63,
            |_p: String, sa: Option<String>| {
                probes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let next = match sa {
                    None => keys.first().cloned(),
                    Some(after) => {
                        let idx = keys.partition_point(|k| k.as_str() <= after.as_str());
                        keys.get(idx).cloned()
                    }
                };
                std::future::ready(Ok::<Option<String>, String>(next))
            },
            |batch| {
                streamed.lock().unwrap().extend_from_slice(batch);
            },
        )
        .await;

        let streamed = streamed.into_inner().unwrap();
        let unique_streamed: std::collections::BTreeSet<&String> = streamed.iter().collect();
        assert_eq!(
            streamed.len(),
            unique_streamed.len(),
            "streamed cuts must never contain duplicates: {streamed:?}"
        );
        assert!(
            cuts.iter().any(|c| c.starts_with("0193c5a1-")),
            "post-window boundary must be preserved"
        );
        let total_probes = probes.load(std::sync::atomic::Ordering::Relaxed);
        assert!(
            total_probes <= 120,
            "cross-window short-tail burned {total_probes} probes (expected <= 120)"
        );
    }

    #[tokio::test]
    async fn all_digit_endpoint_uuidv7_flat_run_partitions_evenly() {
        // 36-byte UUIDv7 keys whose Page-1 first & last keys happen to contain
        // ONLY digits 0-9 while middle keys contain hex a-f.
        let mut keys: Vec<String> = Vec::with_capacity(40_000);
        for i in 0..40_000usize {
            let ts_ms: u64 = 0x0193_1234_0000 + (i as u64) * 32;
            let hi = (ts_ms >> 16) as u32;
            let lo = (ts_ms & 0xffff) as u16;
            // Make index 0 and index 999 strictly all-digit across all 36 bytes.
            if i == 0 {
                keys.push("01931234-0000-7000-8000-000000000000".to_string());
            } else if i == 999 {
                keys.push("01931234-7999-7000-8000-000000000999".to_string());
            } else {
                keys.push(format!("{hi:08x}-{lo:04x}-7000-8000-{i:012x}"));
            }
        }
        keys.sort();
        let run = FlatRun {
            prefix: String::new(),
            first_key: keys[0].clone(),
            last_key: keys[999].clone(),
            keys: 1000,
        };
        let probes = std::sync::atomic::AtomicUsize::new(0);
        let cuts = partition_flat_runs_emitting(
            &[run],
            63,
            |_p: String, sa: Option<String>| {
                probes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let next = match sa {
                    None => keys.first().cloned(),
                    Some(after) => {
                        let idx = keys.partition_point(|k| k.as_str() <= after.as_str());
                        keys.get(idx).cloned()
                    }
                };
                std::future::ready(Ok::<Option<String>, String>(next))
            },
            |_| {},
        )
        .await;
        assert!(
            cuts.len() >= 48,
            "all-digit-endpoint UUIDv7 must not collapse cut count, got {}",
            cuts.len()
        );
        let total_probes = probes.load(std::sync::atomic::Ordering::Relaxed);
        assert!(
            total_probes <= 120,
            "all-digit-endpoint UUIDv7 burned {total_probes} probes (expected <= 120)"
        );
    }

    #[tokio::test]
    async fn hive_52560_tail_bisection_balanced_and_bounded() {
        let days_in_month = [31u32, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
        let mut keys: Vec<String> = Vec::with_capacity(52_560);
        for year in 2020u32..2026 {
            for (m_idx, &days) in days_in_month.iter().enumerate() {
                for day in 1..=days {
                    for hour in 0u32..24 {
                        keys.push(format!(
                            "dt={year}-{:02}-{day:02}-{hour:02}/part-0",
                            m_idx + 1
                        ));
                    }
                }
            }
        }
        keys.sort();
        let tail_start = "dt=2021-02-15-06/".to_string();
        let tail_idx = keys.partition_point(|k| k.as_str() <= tail_start.as_str());
        let tail_total = keys.len() - tail_idx;
        let probes = std::sync::atomic::AtomicUsize::new(0);
        let cuts =
            discover_flat_boundaries("", 63, Some(tail_start.clone()), |sa: Option<String>| {
                probes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let next = match sa {
                    None => keys.first().cloned(),
                    Some(after) => {
                        let idx = keys.partition_point(|k| k.as_str() <= after.as_str());
                        keys.get(idx).cloned()
                    }
                };
                std::future::ready(Ok::<Option<String>, String>(next))
            })
            .await;
        let mut idxs = vec![tail_idx];
        for c in &cuts {
            idxs.push(keys.partition_point(|k| k.as_str() <= c.as_str()));
        }
        idxs.push(keys.len());
        let mut max_span = 0usize;
        let mut max_pair = (0usize, 0usize);
        for w in idxs.windows(2) {
            let span = w[1].saturating_sub(w[0]);
            if span > max_span {
                max_span = span;
                max_pair = (w[0], w[1]);
            }
        }
        let segs = cuts.len() + 1;
        let mean = tail_total as f64 / segs as f64;
        let skew = max_span as f64 / mean;
        let total_probes = probes.load(std::sync::atomic::Ordering::Relaxed);
        eprintln!(
            "[hive-52560-unit] cuts={} probes={} max_span={} ({} .. {}) mean={:.1} skew={:.2}x",
            cuts.len(),
            total_probes,
            max_span,
            keys[max_pair.0],
            keys[max_pair.1.saturating_sub(1)],
            mean,
            skew
        );
        assert_eq!(cuts.len(), 63, "should produce full 63 cuts");
        assert!(total_probes <= 220, "probes={total_probes} exceeded 220");
        assert!(
            skew <= 5.0,
            "skew={skew:.2}x (max_span={max_span}, cuts={}) exceeded 5.0x",
            cuts.len()
        );
    }
}
