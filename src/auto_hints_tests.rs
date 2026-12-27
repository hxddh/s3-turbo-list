use super::*;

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
        None,
    )
    .await
}

async fn partition_flat_runs<F, Fut>(runs: &[FlatRun], budget: usize, probe: F) -> Vec<String>
where
    F: Fn(String, Option<String>) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<Option<String>, String>> + Send,
{
    partition_flat_runs_emitting(runs, budget, probe, |_| {}).await
}

async fn discover_flat_boundaries<F, Fut>(
    prefix: &str,
    target_boundaries: usize,
    first_key: Option<String>,
    probe: F,
) -> Vec<String>
where
    F: Fn(Option<String>) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<Option<String>, String>> + Send,
{
    discover_flat_boundaries_emitting(prefix, target_boundaries, first_key, probe, |_| {}).await
}

async fn partition_wide_prefix_tail_emitting<F, Fut, E>(
    prefix: &str,
    first_prefix: &str,
    last_prefix: &str,
    page_prefixes: usize,
    budget: usize,
    probe: F,
    emit: E,
) -> Vec<String>
where
    F: Fn(Option<String>) -> Fut + Send + Sync,
    Fut: Future<Output = Result<Option<String>, String>> + Send,
    E: Fn(&[String]) + Send + Sync,
{
    let Some(scale) = crate::flat_cut::RunScale::new(first_prefix, last_prefix, prefix) else {
        return Vec::new();
    };
    let tail_run = FlatRun {
        prefix: prefix.to_string(),
        first_key: first_prefix.to_string(),
        last_key: last_prefix.to_string(),
        keys: page_prefixes,
    };
    partition_wide_prefix_tail_with_scale_emitting(&tail_run, &scale, budget, 1, probe, emit)
        .await
        .0
}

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
                direct_keys: Vec::new(),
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
        direct_keys: Vec::new(),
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
                    direct_keys: Vec::new(),
                })
            }
        },
        Some(&no_first_key),
        None,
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
            direct_keys: Vec::new(),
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
                    direct_keys: Vec::new(),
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
                direct_keys: Vec::new(),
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
        exact_direct_keys: Vec::new(),
        raw_root_prefixes: Vec::new(),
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
        exact_direct_keys: Vec::new(),
        raw_root_prefixes: Vec::new(),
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
        exact_direct_keys: Vec::new(),
        raw_root_prefixes: Vec::new(),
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
        // Synthetic main cuts stream first (Round 1, before tail refinement)
        // and the remaining tail/extra cuts follow in Round 2 via CutCollector.
        assert!(
            !emitted.is_empty() && emitted.len() <= 2,
            "{n} ({budget}): expected Round-1 (+ optional Round-2) streamed batches: {emitted:?}"
        );
        assert!(emitted[0] > 0 && emitted[0] < cuts.len());
        assert_eq!(
            emitted.iter().sum::<usize>(),
            cuts.len(),
            "{n} ({budget}): CutCollector must stream 100% of returned cuts: {emitted:?}"
        );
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
        2,
        "expected Round-1 main batch followed by Round-2 tail/extra batch"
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
    assert!(
        recorded[1].windows(2).all(|w| w[0] < w[1]),
        "emitted Round-2 cuts must be strictly sorted"
    );
    assert_eq!(
        recorded[0].len() + recorded[1].len(),
        cuts.len(),
        "CutCollector must stream every cut returned by partition_flat_runs_emitting"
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
                    direct_keys: Vec::new(),
                })
            }
        },
        Some(&fk_probe),
        None,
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
                    direct_keys: Vec::new(),
                })
            }
        },
        Some(&no_first_key),
        None,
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
        partition_wide_prefix_tail_emitting("", "0000/", "03e7/", 1000, 128, probe, |_| {}).await;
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
    let short_cuts =
        partition_wide_prefix_tail_emitting("", "0000/", "03e7/", 1000, 64, short_probe, |_| {})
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
                    direct_keys: Vec::new(),
                })
            }
        },
        Some(&no_first_key),
        None,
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
                    direct_keys: Vec::new(),
                })
            }
        },
        Some(&no_fk),
        None,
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
    let tail_run = FlatRun {
        prefix: String::new(),
        first_key: first.clone(),
        last_key: last.clone(),
        keys: count,
    };
    let (cuts, _) = partition_wide_prefix_tail_with_scale_emitting(
        &tail_run,
        &scale,
        32,
        1,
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
                        direct_keys: Vec::new(),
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
                    direct_keys: Vec::new(),
                })
            }
        },
        Some(&no_first_key),
        None,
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
                        direct_keys: Vec::new(),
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
                    direct_keys: Vec::new(),
                })
            }
        },
        Some(&no_first_key),
        None,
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
    let cuts = discover_flat_boundaries("", 63, Some(tail_start.clone()), |sa: Option<String>| {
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

#[tokio::test]
async fn small_cross_window_tail_reclaim_streams_all_cuts_and_refines_tail() {
    // 20 pages of `2025-*` followed by a 1-page `2026-*` tail (budget = 63).
    // When `tail_probe` proves the tail fits in <= 1 page, Phase A must
    // reclaim freed budget into tail refinement + extras AND stream 100% of
    // returned cuts through `emit` (regression for [P2-PART-6]).
    let mut keys: Vec<String> = Vec::with_capacity(21_000);
    for i in 0..20_000usize {
        keys.push(format!("2025-{i:08}"));
    }
    for i in 0..1_000usize {
        keys.push(format!("2026-{i:08}"));
    }
    let run = FlatRun {
        prefix: String::new(),
        first_key: keys[0].clone(),
        last_key: keys[999].clone(),
        keys: 1000,
    };
    let probes = std::sync::atomic::AtomicUsize::new(0);
    let emitted = std::sync::Mutex::new(Vec::<String>::new());
    let (cuts, _) = partition_flat_runs_emitting_with_tail_probe(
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
        Some(|_p: String, post_first: String| {
            let start = keys.partition_point(|k| k.as_str() <= post_first.as_str());
            let rem = keys.len().saturating_sub(start);
            // <= 1 page left -> None (fits in a single page).
            let out = if rem > 1000 {
                Some(FlatRun {
                    prefix: String::new(),
                    first_key: keys[start].clone(),
                    last_key: keys[start + 999].clone(),
                    keys: 1000,
                })
            } else {
                None
            };
            std::future::ready(out)
        }),
        |batch: &[String]| {
            emitted.lock().unwrap().extend(batch.iter().cloned());
        },
    )
    .await;
    let mut streamed = emitted.into_inner().unwrap();
    let raw_streamed_len = streamed.len();
    streamed.sort();
    streamed.dedup();
    assert_eq!(
        raw_streamed_len,
        streamed.len(),
        "live emit stream must never emit duplicate cuts"
    );
    assert_eq!(
        streamed, cuts,
        "100% of returned cuts must be streamed via live emit (no dropped reclaimed cuts)"
    );
    assert!(
        cuts.len() >= 18,
        "reclaimed Phase A budget should synthesize >= 18 cuts, got {}",
        cuts.len()
    );
    let total_probes = probes.load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        total_probes <= 45,
        "<=1-page tail must skip Phase B blind bisection, got {total_probes} probes"
    );
}

#[tokio::test]
async fn cut_collector_enforces_hard_cap_and_streams_final_wave_and_wide_post_cuts() {
    // [P3-PART-8]: CutCollector must never emit or return more than `max_cuts`.
    let streamed = std::sync::Mutex::new(Vec::<String>::new());
    let emit = |batch: &[String]| {
        streamed.lock().unwrap().extend(batch.iter().cloned());
    };
    let collector = CutCollector::new(5, &emit);
    let batch1: Vec<String> = (0..3).map(|i| format!("k{i:03}")).collect();
    let batch2: Vec<String> = (2..12).map(|i| format!("k{i:03}")).collect();
    collector.push_and_emit(&batch1);
    collector.push_and_emit(&batch2);
    assert!(!collector.push_one_and_emit("k999"));
    let final_cuts = collector.into_sorted_vec();
    let mut emitted = streamed.into_inner().unwrap();
    emitted.sort();
    assert_eq!(final_cuts.len(), 5);
    assert_eq!(emitted, final_cuts);

    // [P2-PART-7]: `discover_flat_boundaries_from_frontier` must stream its final
    // wave via `emit` even when `boundaries.len() == target_boundaries`.
    let keys: Vec<String> = (0..4_000).map(|i| format!("obj-{i:06}")).collect();
    let probe_keys = keys.clone();
    let probe = move |sa: Option<String>| {
        let found = match sa {
            Some(ref s) => {
                let idx = probe_keys.partition_point(|k| k.as_str() <= s.as_str());
                probe_keys.get(idx).cloned()
            }
            None => probe_keys.first().cloned(),
        };
        std::future::ready(Ok::<Option<String>, String>(found))
    };
    let frontier_emitted = std::sync::Mutex::new(Vec::<String>::new());
    let frontier_cuts = discover_flat_boundaries_emitting(
        "",
        15,
        Some(keys[0].clone()),
        &probe,
        |b: &[String]| frontier_emitted.lock().unwrap().extend(b.iter().cloned()),
    )
    .await;
    let mut f_streamed = frontier_emitted.into_inner().unwrap();
    let raw_len = f_streamed.len();
    f_streamed.sort();
    f_streamed.dedup();
    assert_eq!(raw_len, f_streamed.len(), "no duplicate live emissions");
    assert_eq!(
        f_streamed, frontier_cuts,
        "final wave of flat bisection must stream 100% of returned cuts"
    );
    assert!(frontier_cuts.len() <= 15);
}

#[tokio::test]
async fn non_slash_dash_flat_avoids_stage_b2_sliver_storm() {
    let words = [
        "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel", "india",
        "juliet", "kilo", "lima", "mike", "november", "oscar", "papa", "quebec", "romeo", "sierra",
        "tango",
    ];
    let mut keys = Vec::with_capacity(10_020);
    for i in 0..10 {
        keys.push(format!("dt=2025-12-01-item-{i:04}"));
    }
    for w in words {
        for i in 0..500 {
            keys.push(format!("dt=2025-12-02-{w}-{i:04}"));
        }
    }
    for i in 0..10 {
        keys.push(format!("dt=2025-12-03-item-{i:04}"));
    }
    keys.sort();

    let probes = std::sync::atomic::AtomicUsize::new(0);
    let probe_keys = keys.clone();
    let probe = |sa: Option<String>| {
        probes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let found = match sa {
            Some(ref s) => {
                let idx = probe_keys.partition_point(|k| k.as_str() <= s.as_str());
                probe_keys.get(idx).cloned()
            }
            None => probe_keys.first().cloned(),
        };
        std::future::ready(Ok::<Option<String>, String>(found))
    };

    let cuts =
        discover_flat_boundaries_emitting("", 63, Some(keys[0].clone()), &probe, |_| {}).await;
    let total_probes = probes.load(std::sync::atomic::Ordering::Relaxed);
    let tango_cuts = cuts.iter().filter(|c| c.contains("-tango-")).count();
    assert!(
        tango_cuts <= 8,
        "Stage B2 must not chop tango tail into 2-key slivers: tango_cuts={tango_cuts}, cuts={cuts:?}"
    );
    assert!(
        total_probes <= 390,
        "expected bounded probes, got {total_probes}"
    );
    let mut prev = 0usize;
    let mut max_span = 0usize;
    for c in &cuts {
        let idx = keys.partition_point(|k| k.as_str() <= c.as_str());
        max_span = max_span.max(idx.saturating_sub(prev));
        prev = idx;
    }
    max_span = max_span.max(keys.len().saturating_sub(prev));
    let segs = cuts.len() + 1;
    let skew = (max_span as f64) / (keys.len() as f64 / segs as f64);
    assert!(
        skew <= 4.0,
        "expected balanced skew <= 4.0x, got {skew:.2}x (max_span={max_span}, segs={segs}, probes={total_probes})"
    );
}

#[tokio::test]
async fn test_depth_zero_exact_leaf_stops_without_depth_one_probes() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let probes = AtomicUsize::new(0);
    let dirs: Vec<String> = (0..20).map(|d| format!("dir-{d:02}/")).collect();
    let no_fk = |_p: String| std::future::ready(Ok::<Option<String>, String>(None));
    let disc = discover_with_paged_probe(
        "",
        &|| 40, // structural_target for c = 20
        &|_| {},
        |p: String, _pages| {
            probes.fetch_add(1, Ordering::SeqCst);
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
                    direct_keys: Vec::new(),
                })
            }
        },
        Some(&no_fk),
        None,
    )
    .await;
    assert_eq!(
        probes.load(Ordering::SeqCst),
        1,
        "20 pure untruncated root dirs at c=20 must stop at depth 0 with 1 probe"
    );
    assert_eq!(disc.boundaries.len(), 20);
    assert!(disc.exact_leaf_prefixes);
    assert!(disc.flat_runs.is_empty());
}

#[tokio::test]
async fn head_progress_prunes_small_multilevel_date_tree_without_depth2_probe_storm() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    // 3-level date tree: 2024/ -> 12 months -> 25 days each (~3,000 objects total).
    // While depth 0..1 runs, Segment 0 has already swept 2 pages up to 2024/09/05/.
    // Live HeadProgress must prune months 01..08 and stop before launching 12
    // unnecessary Depth-2 probes.
    let hp = crate::core::HeadProgress::default();
    let probes = std::sync::Arc::new(AtomicUsize::new(0));
    let months: Vec<String> = (1..=12).map(|m| format!("2024/{m:02}/")).collect();
    let no_fk = |_p: String| std::future::ready(Ok::<Option<String>, String>(None));
    let disc = discover_with_paged_probe(
        "",
        &|| 128,
        &|_| {},
        |p: String, _pages| {
            let n = probes.fetch_add(1, Ordering::SeqCst);
            let prefixes = if p.is_empty() {
                hp.record(1, "2024/05/05/obj9");
                vec!["2024/".to_string()]
            } else if p == "2024/" {
                hp.record(2, "2024/09/05/obj9");
                months.clone()
            } else {
                // Depth 2: should NEVER be reached for this small tree!
                (1..=25).map(|d| format!("{p}{d:02}/")).collect()
            };
            let _ = n;
            async move {
                Ok(ProbePage {
                    prefixes,
                    truncated: false,
                    keys: 0,
                    first_key: None,
                    last_key: None,
                    direct_keys: Vec::new(),
                })
            }
        },
        Some(&no_fk),
        Some(&hp),
    )
    .await;
    assert_eq!(
        probes.load(Ordering::SeqCst),
        2,
        "small 3-level date tree must stop after depth 0+1 (2 probes) when Segment 0 already swept >60%"
    );
    assert!(
        disc.boundaries.len() <= 4,
        "small-tree cap must avoid over-partitioning remaining 1-2 pages: {:?}",
        disc.boundaries
    );
    assert!(
        disc.boundaries
            .iter()
            .all(|b| b.as_str() > "2024/09/05/obj9"),
        "returned boundaries must stay ahead of Segment 0 cursor: {:?}",
        disc.boundaries
    );
}
