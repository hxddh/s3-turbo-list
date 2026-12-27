use super::*;

trait SegmentControlTestExt {
    fn new(end: Option<String>) -> Self;
    fn is_split_candidate(&self) -> bool;
    fn is_right_split_candidate(&self) -> bool;
    fn apply_cuts_now(&self, cuts: &[String]) -> Vec<SplitRange>;
}

impl SegmentControlTestExt for SegmentControl {
    fn new(end: Option<String>) -> Self {
        SegmentControl::with_min_pages(end, SPLIT_MIN_PAGES)
    }

    fn is_split_candidate(&self) -> bool {
        self.is_split_candidate_for(false, false)
    }

    fn is_right_split_candidate(&self) -> bool {
        self.is_right_split_candidate_for(false, false)
    }

    fn apply_cuts_now(&self, cuts: &[String]) -> Vec<SplitRange> {
        if cuts.is_empty() || self.finished.load(Ordering::Acquire) {
            return Vec::new();
        }
        let _shaping = self.shaping();
        let twin = self.twin.as_ref();
        let _twin_shaping = twin.map(|t| t.control.shaping());
        if self.finished.load(Ordering::Acquire) {
            return Vec::new();
        }
        self.apply_cuts_locked(cuts.iter().cloned(), CutHandover::default(), 0, true)
    }
}

trait SplitRangeTestExt {
    fn start(&self) -> &str;
    fn end(&self) -> Option<&str>;
    fn scoped_prefix(&self) -> Option<&str>;
}

impl SplitRangeTestExt for SplitRange {
    fn start(&self) -> &str {
        &self.range.start_after
    }
    fn end(&self) -> Option<&str> {
        self.range.end.as_deref()
    }
    fn scoped_prefix(&self) -> Option<&str> {
        self.range.prefix.as_deref()
    }
}

fn local_cuts(
    sample: &(String, String, usize),
    listing_prefix: &str,
    cursor: &str,
    end: &str,
    k: usize,
    page: usize,
) -> Option<Vec<String>> {
    local_cuts_with_min_span(
        sample,
        listing_prefix,
        cursor,
        end,
        k,
        page,
        SPLIT_CHILD_MIN_SPAN_PAGES,
    )
}

fn median_cut(keys: Vec<String>) -> Option<String> {
    quantile_cuts(keys, 1).into_iter().next()
}

fn select_split_targets_with_budget(
    controls: &HashMap<usize, Arc<SegmentControl>>,
    budget: usize,
    policy: SplitProbePolicy,
    eligible: impl Fn(usize) -> bool,
) -> Vec<usize> {
    select_side_split_targets(SplitSide::Left, controls, budget, policy, eligible)
}

fn select_split_targets(
    controls: &HashMap<usize, Arc<SegmentControl>>,
    idle_capacity: usize,
    in_key_order: bool,
) -> Vec<usize> {
    let budget = unreserved_slots(controls, idle_capacity);
    select_split_targets_with_budget(
        controls,
        budget,
        SplitProbePolicy {
            in_key_order,
            ..Default::default()
        },
        |_| true,
    )
}

#[test]
fn test_a_segment_too_short_to_cut_waits_for_more_pages() {
    // Lowest in key order, it was picked again every round while its
    // range only shrank, holding a probe place the segments after it
    // needed.
    let control = SegmentControl::new_child(Some("k9".to_string())).starting_at("k0");
    for i in 0..SPLIT_MIN_PAGES {
        control.record_page(&format!("k1-{i}"));
    }
    assert!(control.is_split_candidate());
    control.splitting.store(true, Ordering::Relaxed);
    control.record_too_short();
    assert!(!control.is_split_candidate());
    for i in 0..SPLIT_MIN_PAGES {
        control.record_page(&format!("k2-{i}"));
    }
    assert!(control.is_split_candidate());
}

#[test]
fn test_a_finished_segment_accepts_no_cut() {
    let control = SegmentControl::new_child(Some("b/x/".to_string())).starting_at("a/1");
    control.record_page("a/9");
    control.mark_finished();
    let (tx, mut rx) = split_channel(SPLIT_QUEUE_SOFT_CAP);
    // A probe answering late proposes a cut still above the cursor.
    assert_eq!(
        control.accept_split_now_into(0, vec!["b/".to_string()], &tx),
        0
    );
    assert!(rx.try_recv().is_err());
    assert_eq!(control.current_end().as_deref(), Some("b/x/"));
}

#[test]
fn test_apply_cuts_now_succeeds_during_inflight_runtime_probe() {
    // Simulate a runtime split probe currently in flight (`splitting = true`).
    let control = SegmentControl::new(Some("z/".to_string())).starting_at("a/0");
    control.record_page("a/1");
    control.splitting.store(true, Ordering::Release);

    // Startup hand_over applies cuts directly without being blocked.
    let children = control.apply_cuts_now(&["b/".to_string(), "m/".to_string()]);
    assert_eq!(children.len(), 2);
    assert_eq!(control.current_end().as_deref(), Some("b/"));
    assert!(control.splitting.load(Ordering::Acquire));

    // When the in-flight runtime probe later finishes with a stale cut past
    // the newly shrunk end ("b/"), accept_split_now_into cleanly discards it.
    let (tx, mut rx) = split_channel(SPLIT_QUEUE_SOFT_CAP);
    assert_eq!(
        control.accept_split_now_into(0, vec!["f/".to_string()], &tx),
        0
    );
    assert!(rx.try_recv().is_err());
    assert!(!control.splitting.load(Ordering::Acquire));
    assert_eq!(control.current_end().as_deref(), Some("b/"));
}

#[test]
fn test_local_cuts_read_the_range_off_the_latest_page() {
    // A page of 1000 keys spans obj-000001000..obj-000001999; the range
    // (obj-000001999, obj-000011000) holds about nine pages.
    let sample = (
        "obj-000001000".to_string(),
        "obj-000001999".to_string(),
        1000,
    );
    let cuts = local_cuts(&sample, "", "obj-000001999", "obj-000011000", 15, 1000).unwrap();
    // At least two pages a child: four cuts, evenly spread, inside.
    assert_eq!(cuts.len(), 3, "{cuts:?}");
    assert!(cuts.windows(2).all(|w| w[0] < w[1]));
    assert!(
        cuts.iter()
            .all(|c| c.as_str() > "obj-000001999" && c.as_str() < "obj-000011000")
    );
    // Too short to cut now: empty, not a failure.
    let short = local_cuts(&sample, "", "obj-000001999", "obj-000004000", 15, 1000).unwrap();
    assert!(short.is_empty());
    // The end past the run (outside its scope): the probes decide.
    assert!(local_cuts(&sample, "", "obj-000001999", "zzz", 15, 1000).is_none());
}

#[test]
fn test_multi_way_split_yields_contiguous_children_last_first() {
    let control = SegmentControl::new(Some("z".to_string()));
    control.record_page("b");
    control.splitting.store(true, Ordering::Relaxed);
    let (tx, mut rx) = split_channel(SPLIT_QUEUE_SOFT_CAP);
    // Unordered, with one cut behind the cursor and one past the end.
    let accepted = control.accept_split_now_into(
        0,
        vec!["m".into(), "a".into(), "f".into(), "zz".into(), "f".into()],
        &tx,
    );
    assert_eq!(accepted, 2);
    let mut ranges: Vec<(String, Option<String>)> = Vec::new();
    while let Ok(c) = rx.try_recv() {
        ranges.push((c.start().to_string(), c.end().map(str::to_string)));
    }
    assert_eq!(
        ranges,
        vec![
            ("m".to_string(), Some("z".to_string())),
            ("f".to_string(), Some("m".to_string())),
        ]
    );
    assert_eq!(control.current_end().as_deref(), Some("f"));
    assert!(!control.splitting.load(Ordering::Relaxed));
}

#[test]
fn test_in_flight_probes_hold_their_whole_cut_budget() {
    let mut controls = HashMap::new();
    let busy = control_with_pages(10);
    busy.reserved.store(6, Ordering::Relaxed);
    busy.splitting.store(true, Ordering::Relaxed);
    controls.insert(0, busy);
    controls.insert(1, control_with_pages(10));
    // Six of eight idle slots belong to segment 0's probe.
    assert_eq!(unreserved_slots(&controls, 8), 2);
    assert_eq!(select_split_targets(&controls, 8, false), vec![1]);
    assert!(select_split_targets(&controls, 6, false).is_empty());
    // A finished probe's reservation no longer counts.
    controls[&0].splitting.store(false, Ordering::Relaxed);
    assert_eq!(unreserved_slots(&controls, 8), 8);
}

#[test]
fn test_cuts_before_a_segment_start_are_dropped_before_its_first_page() {
    // A child (m, z] that has not listed a page yet: startup cuts below
    // its start would re-list its parent's range.
    let control = SegmentControl::new_child(Some("z".into())).starting_at("m");
    control.splitting.store(true, Ordering::Relaxed);
    let (tx, mut rx) = split_channel(SPLIT_QUEUE_SOFT_CAP);
    let accepted = control.accept_split_now_into(0, vec!["b".into(), "f".into(), "p".into()], &tx);
    assert_eq!(accepted, 1);
    let starts: Vec<String> = std::iter::from_fn(|| rx.try_recv().ok())
        .map(|c| c.start().to_string())
        .collect();
    assert_eq!(starts, ["p"]);
    assert_eq!(control.current_end().as_deref(), Some("p"));
}

#[test]
fn test_outside_cuts_wait_for_the_page_being_shaped() {
    let control = Arc::new(SegmentControl::new(Some("z".into())).starting_at("a"));
    control.splitting.store(true, Ordering::Relaxed);
    let (tx, _rx) = split_channel(SPLIT_QUEUE_SOFT_CAP);
    let shaping = control.shaping();
    let accepter = {
        let control = Arc::clone(&control);
        std::thread::spawn(move || control.accept_split_now_into(0, vec!["m".into()], &tx))
    };
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert!(!accepter.is_finished(), "the cut waits for the page");
    // The page is trimmed at the end it read, and the cursor moves on.
    assert_eq!(control.current_end().as_deref(), Some("z"));
    control.record_page("c");
    drop(shaping);
    assert_eq!(accepter.join().unwrap(), 1);
    assert_eq!(control.current_end().as_deref(), Some("m"));
}

#[test]
fn test_a_probe_split_is_queued_before_its_segment_can_finish() {
    // A probe accepts a cut while the segment finishes on its own page.
    // Whichever wins the shaping section, once `mark_finished` returns
    // every child the probe accepted is already queued: the reactor,
    // which completes when segments have joined and no child is queued,
    // can never complete without it.
    for _ in 0..20_000 {
        let control = Arc::new(SegmentControl::new(Some("z".into())).starting_at("a"));
        control.splitting.store(true, Ordering::Relaxed);
        let (tx, mut rx) = split_channel(SPLIT_QUEUE_SOFT_CAP);
        let probe = {
            let control = Arc::clone(&control);
            std::thread::spawn(move || control.accept_split_now_into(0, vec!["m".into()], &tx))
        };
        control.mark_finished();
        let queued = std::iter::from_fn(|| rx.try_recv().ok()).count();
        let accepted = probe.join().unwrap();
        assert!(
            queued == accepted,
            "accepted {} queued {}",
            accepted,
            queued
        );
    }
}

#[test]
fn test_discovery_apply_cuts_and_runtime_split_preserve_segment_order() {
    // Reproduces the v2.1.0 intermittent `diff` out-of-order bug:
    // A runtime split accepts a higher cut (`"m"`) into `split_tx` and then
    // startup discovery hands over lower cuts (`"d"`, `"h"`). Because both
    // enqueue onto the single FIFO `split_tx` while holding `shaping()`,
    // draining `split_tx` and calling `SegmentOrder::insert_after(parent, child)`
    // MUST yield strictly ascending key order with zero inversions!
    let parent = Arc::new(SegmentControl::new(Some("z".into())).starting_at("a"));
    parent.record_page("b");
    let (tx, mut rx) = split_channel(SPLIT_QUEUE_SOFT_CAP);

    // Runtime split fires first on [a, z) -> cuts at "m", shrinking parent to [a, m).
    parent.splitting.store(true, Ordering::Relaxed);
    let accepted = parent.accept_split_now_into(0, vec!["m".into()], &tx);
    assert_eq!(accepted, 1);

    // Discovery handover arrives next on the same parent (now [a, m)) with ["d", "h"].
    let cuts =
        parent.apply_cuts_now_into(0, &["d".into(), "h".into()], CutHandover::default(), &tx);
    assert_eq!(cuts, 2);

    // Drain FIFO and link into SegmentOrder just like `reactor.rs`.
    let mut order: Vec<(usize, String, Option<String>)> =
        vec![(0, "a".into(), parent.current_end())];
    let mut next_id = 1usize;
    while let Ok(sr) = rx.try_recv() {
        let id = next_id;
        next_id += 1;
        let parent_pos = order
            .iter()
            .position(|(sid, _, _)| *sid == sr.parent)
            .unwrap();
        // `SegmentOrder::insert_after(parent, child)` inserts immediately after `parent`.
        order.insert(
            parent_pos + 1,
            (id, sr.start().to_string(), sr.end().map(str::to_string)),
        );
    }
    // Final linked order must be strictly ascending: [a,d), [d,h), [h,m), [m,z).
    let starts: Vec<&str> = order.iter().map(|(_, s, _)| s.as_str()).collect();
    assert_eq!(starts, vec!["a", "d", "h", "m"]);
}

#[test]
fn test_split_children_are_candidates_after_one_page() {
    let child = SegmentControl::new_child(None);
    assert!(!child.is_split_candidate());
    child.record_page("k");
    assert!(child.is_split_candidate());
    let original = SegmentControl::new(None);
    original.record_page("k");
    assert!(!original.is_split_candidate());
}

#[test]
fn test_versions_pages_are_sized_in_keys() {
    // `--versions --max-keys 100` over keys of 10 versions each: a page
    // holds 10 keys, so 90 keys left are 9 pages (worth cutting), not
    // "one page".
    assert_eq!(keys_per_page(100, 10.0), 10);
    assert_eq!(keys_per_page(1000, 1.0), 1000);
    assert_eq!(keys_per_page(5, 50.0), 1, "at least one key a page");
    assert_eq!(keys_per_page(1000, 0.0), 1000, "no rows is no scaling");
}

#[test]
fn test_quantile_cuts_and_spread_picks() {
    let keys = |n: usize| (0..n).map(|i| format!("k{i:02}")).collect::<Vec<_>>();
    // Every piece keeps a key: no cut is the last key.
    assert_eq!(quantile_cuts(keys(10), 3), vec!["k02", "k04", "k06"]);
    assert_eq!(quantile_cuts(keys(3), 5), vec!["k00", "k01"]);
    assert!(quantile_cuts(keys(1), 4).is_empty());
    assert_eq!(crate::auto_hints::cap_boundaries(keys(9), 1), vec!["k04"]);
    assert_eq!(
        crate::auto_hints::cap_boundaries(keys(9), 2),
        vec!["k03", "k06"]
    );
    assert_eq!(crate::auto_hints::cap_boundaries(keys(2), 5), keys(2));
}

#[test]
fn test_median_cut_splits_known_keys_in_half() {
    let keys = |v: &[&str]| v.iter().map(|k| k.to_string()).collect::<Vec<_>>();
    let cut = |v: &[&str]| median_cut(keys(v));
    assert_eq!(cut(&[]), None);
    assert_eq!(cut(&["a/1"]), None);
    assert_eq!(cut(&["a/1", "a/1"]), None);
    // The lower median: the parent keeps "a/1", the child gets "a/2".
    assert_eq!(cut(&["a/2", "a/1"]), Some("a/1".into()));
    assert_eq!(cut(&["a/3", "a/1", "b", "a/2"]), Some("a/2".into()));
    assert_eq!(
        cut(&["a/5", "a/1", "a/4", "a/2", "a/3"]),
        Some("a/3".into())
    );
}

#[test]
fn test_ancestor_dirs_ladder() {
    assert_eq!(ancestor_dirs("big/a/0005", ""), vec!["big/a/", "big/", ""]);
    assert_eq!(ancestor_dirs("logs/a/b", "logs/"), vec!["logs/a/", "logs/"]);
    assert_eq!(ancestor_dirs("toplevel", ""), vec![""]);
    assert_eq!(ancestor_dirs("a/b", "a/"), vec!["a/"]);
}

#[test]
fn test_failed_split_probe_backs_off_instead_of_retiring() {
    let control = SegmentControl::new(None);
    for _ in 0..SPLIT_MIN_PAGES {
        control.record_page("k");
    }
    assert!(control.is_split_candidate());

    // A transient probe failure defers the next probe; it does not mark
    // the segment unsplittable.
    control.splitting.store(true, Ordering::Relaxed);
    control.record_probe_failure();
    assert!(!control.unsplittable.load(Ordering::Relaxed));
    assert!(!control.splitting.load(Ordering::Relaxed));
    assert!(!control.is_split_candidate(), "must wait for more pages");
    for _ in 0..SPLIT_MIN_PAGES {
        control.record_page("k");
    }
    assert!(control.is_split_candidate());

    // Repeated failures do retire it.
    for _ in 1..SPLIT_PROBE_MAX_FAILURES {
        control.record_probe_failure();
    }
    assert!(control.unsplittable.load(Ordering::Relaxed));
    assert!(!control.is_split_candidate());
}

#[test]
fn test_segment_control_accepts_valid_split() {
    let control = SegmentControl::new(Some("small/".to_string()));
    control.record_page("big/a/05");
    control.splitting.store(true, Ordering::Relaxed);
    let (tx, mut rx) = split_channel(SPLIT_QUEUE_SOFT_CAP);

    assert_eq!(
        control.accept_split_now_into(0, vec!["big/b/".to_string()], &tx),
        1
    );
    let child = rx.try_recv().expect("split accepted");
    assert_eq!(child.start(), "big/b/");
    assert_eq!(child.end(), Some("small/"));
    assert_eq!(control.current_end().as_deref(), Some("big/b/"));
    assert!(!control.splitting.load(Ordering::Relaxed));
}

#[test]
fn test_segment_control_rejects_stale_split() {
    // The cursor has already passed the proposed cut.
    let control = SegmentControl::new(None);
    control.record_page("big/c/99");
    control.splitting.store(true, Ordering::Relaxed);
    let (tx, mut rx) = split_channel(SPLIT_QUEUE_SOFT_CAP);

    assert_eq!(
        control.accept_split_now_into(0, vec!["big/b/".to_string()], &tx),
        0
    );
    assert!(rx.try_recv().is_err());
    assert_eq!(control.current_end(), None);
    assert!(!control.splitting.load(Ordering::Relaxed));
}

#[test]
fn test_segment_control_rejects_out_of_range_split() {
    // The proposed cut is at or beyond the current end boundary.
    let control = SegmentControl::new(Some("d/".to_string()));
    control.record_page("a/1");
    let (tx, mut rx) = split_channel(SPLIT_QUEUE_SOFT_CAP);
    assert_eq!(
        control.accept_split_now_into(0, vec!["d/".to_string()], &tx),
        0
    );
    assert!(rx.try_recv().is_err());

    // Unbounded segment accepts any cut ahead of the cursor.
    let control = SegmentControl::new(None);
    control.record_page("a/1");
    assert_eq!(
        control.accept_split_now_into(0, vec!["z/".to_string()], &tx),
        1
    );
    assert!(rx.try_recv().is_ok());
}

#[test]
fn test_segment_control_split_candidate_gating() {
    let control = SegmentControl::new(None);
    assert!(!control.is_split_candidate(), "needs pages");
    for i in 0..SPLIT_MIN_PAGES {
        control.record_page(&format!("k/{}", i));
    }
    assert!(control.is_split_candidate());
    control.unsplittable.store(true, Ordering::Relaxed);
    assert!(!control.is_split_candidate(), "unsplittable is sticky");
}

fn control_with_pages(pages: u32) -> Arc<SegmentControl> {
    let control = SegmentControl::new(None);
    for i in 0..pages {
        control.record_page(&format!("k{}", i));
    }
    Arc::new(control)
}

#[test]
fn test_select_split_targets_busiest_first_and_budget_bounded() {
    let mut controls: HashMap<usize, Arc<SegmentControl>> = HashMap::new();
    controls.insert(0, control_with_pages(10)); // busiest
    controls.insert(1, control_with_pages(6));
    controls.insert(2, control_with_pages(SPLIT_MIN_PAGES));
    controls.insert(3, control_with_pages(SPLIT_MIN_PAGES - 1)); // below threshold

    // Two idle slots, nothing in flight: the two busiest candidates,
    // busiest first. The sub-threshold segment is never selected.
    assert_eq!(select_split_targets(&controls, 2, false), vec![0, 1]);
    // Ample idle capacity: every eligible candidate, still ordered.
    assert_eq!(select_split_targets(&controls, 10, false), vec![0, 1, 2]);
    // No idle capacity: no probes.
    assert!(select_split_targets(&controls, 0, false).is_empty());
}

#[test]
fn test_select_split_targets_counts_in_flight_against_budget() {
    let mut controls: HashMap<usize, Arc<SegmentControl>> = HashMap::new();
    controls.insert(0, control_with_pages(10));
    controls.insert(1, control_with_pages(8));
    // Segment 0 is already probing: excluded as a candidate and it spends
    // one unit of the idle budget so total outstanding probes stay bounded.
    controls[&0].splitting.store(true, Ordering::Relaxed);

    assert_eq!(select_split_targets(&controls, 2, false), vec![1]);
    assert!(select_split_targets(&controls, 1, false).is_empty());
}

#[test]
fn test_right_side_diff_split_respects_left_final_cursor() {
    let keys = KeyMap::new("left/", "right/");
    let right = Arc::new(SegmentControl::new(Some("right/z".to_string())).starting_at("right/"));
    for i in 0..SPLIT_MIN_PAGES {
        right.record_page(&format!("right/a{:04}", i));
    }
    let left = Arc::new(
        SegmentControl::new(Some("left/z".to_string()))
            .starting_at("left/")
            .with_twin(Arc::clone(&right), keys),
    );
    left.record_page("left/m0000");
    // While left is still running, right-side splitting is not eligible.
    assert!(!left.is_right_split_candidate());

    left.mark_finished();
    assert!(left.is_right_split_candidate());
    // Snapshot floor clamps past left's final cursor (`right/m0000`).
    assert_eq!(
        left.right_snapshot(),
        Some(("right/m0000".to_string(), Some("right/z".to_string()), true))
    );

    let (tx, mut rx) = split_channel(SPLIT_QUEUE_SOFT_CAP);
    // Cuts at or below left's final cursor (`right/c0000`, `right/m0000`)
    // must be rejected so left keys stay matched in the parent range.
    let accepted = left.accept_right_split_now_into(
        7,
        vec![
            "right/c0000".to_string(),
            "right/m0000".to_string(),
            "right/p0000".to_string(),
            "right/t0000".to_string(),
        ],
        false,
        &tx,
    );
    assert_eq!(accepted, 2);
    assert_eq!(right.current_end().as_deref(), Some("right/p0000"));
    assert_eq!(left.current_end().as_deref(), Some("left/p0000"));
    // Children arrive last-first, mapped into left key space.
    let c1 = rx.try_recv().unwrap();
    let c2 = rx.try_recv().unwrap();
    assert!(rx.try_recv().is_err());
    assert_eq!(
        (c1.parent, c1.start(), c1.end()),
        (7, "left/t0000", Some("left/z"))
    );
    assert_eq!(
        (c2.parent, c2.start(), c2.end()),
        (7, "left/p0000", Some("left/t0000"))
    );
}

#[test]
fn test_right_heavy_discovery_cuts_delegate_after_left_finishes() {
    let keys = KeyMap::new("left/", "right/");
    let right = Arc::new(SegmentControl::new(Some("right/z".to_string())).starting_at("right/"));
    right.record_page("right/a0001");
    let left = Arc::new(
        SegmentControl::new(Some("left/z".to_string()))
            .starting_at("left/")
            .with_twin(Arc::clone(&right), keys),
    );
    left.record_page("left/c0000");
    left.mark_finished();

    let (tx, mut rx) = split_channel(SPLIT_QUEUE_SOFT_CAP);
    // Discovery hands over cuts in left key space after left already finished:
    // must delegate to right twin instead of dropping the cuts.
    let accepted = left.apply_cuts_now_into(
        3,
        &[
            "left/b0000".to_string(),
            "left/m0000".to_string(),
            "left/t0000".to_string(),
        ],
        CutHandover::default(),
        &tx,
    );
    assert_eq!(accepted, 2);
    assert_eq!(right.current_end().as_deref(), Some("right/m0000"));
    assert_eq!(left.current_end().as_deref(), Some("left/m0000"));
    let c1 = rx.try_recv().unwrap();
    let c2 = rx.try_recv().unwrap();
    assert!(rx.try_recv().is_err());
    assert!(c1.from_discovery && c2.from_discovery);
    assert_eq!(
        (c1.parent, c1.start(), c1.end()),
        (3, "left/t0000", Some("left/z"))
    );
    assert_eq!(
        (c2.parent, c2.start(), c2.end()),
        (3, "left/m0000", Some("left/t0000"))
    );
}

#[test]
fn test_exact_leaf_prefix_scoping_sets_exclusive_end_and_scoped_children() {
    let parent = SegmentControl::new(None).starting_at("");
    parent.record_page("p000/obj-001");
    let (tx, mut rx) = split_channel(SPLIT_QUEUE_SOFT_CAP);
    let accepted = parent.apply_cuts_now_into(
        0,
        &[
            "p000/".to_string(),
            "p001/".to_string(),
            "p002/".to_string(),
        ],
        CutHandover {
            exact_leaf_prefixes: true,
            first_page_max_keys: None,
        },
        &tx,
    );
    assert_eq!(accepted, 2);
    assert_eq!(parent.current_end_spec(), (Some("p001/".to_string()), true));
    let c1 = rx.try_recv().unwrap();
    let c2 = rx.try_recv().unwrap();
    assert!(rx.try_recv().is_err());
    assert_eq!(
        (c1.start(), c1.end(), c1.scoped_prefix()),
        ("", None, Some("p002/"))
    );
    assert_eq!(
        (c2.start(), c2.end(), c2.scoped_prefix()),
        ("", None, Some("p001/"))
    );
}

#[test]
fn test_left_side_diff_split_succeeds_after_right_side_finishes() {
    let keys = KeyMap::new("left/", "right/");
    let right = Arc::new(SegmentControl::new(Some("right/z".to_string())).starting_at("right/"));
    right.record_page("right/c0000");
    right.mark_finished();

    let left = Arc::new(
        SegmentControl::new(Some("left/z".to_string()))
            .starting_at("left/")
            .with_twin(Arc::clone(&right), keys),
    );
    for i in 0..SPLIT_MIN_PAGES {
        left.record_page(&format!("left/a{:04}", i));
    }
    assert!(left.is_split_candidate());

    // Cuts at or below right's final cursor (`left/b0000`, `left/c0000`)
    // are rejected; cuts strictly past it (`left/m0000`, `left/t0000`) are
    // accepted even though `right` already finished.
    let (tx, mut rx) = split_channel(SPLIT_QUEUE_SOFT_CAP);
    let accepted = left.accept_split_now_into(
        0,
        vec![
            "left/b0000".to_string(),
            "left/c0000".to_string(),
            "left/m0000".to_string(),
            "left/t0000".to_string(),
        ],
        &tx,
    );
    assert_eq!(accepted, 2);
    let children: Vec<SplitRange> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
    assert_eq!(left.current_end().as_deref(), Some("left/m0000"));
    assert_eq!(children[0].start(), "left/t0000");
    assert_eq!(children[0].end(), Some("left/z"));
    assert_eq!(children[1].start(), "left/m0000");
    assert_eq!(children[1].end(), Some("left/t0000"));

    // `apply_cuts_now` also works on a left-heavy range after right finishes.
    let startup_children = left.apply_cuts_now(&["left/g0000".to_string()]);
    assert_eq!(startup_children.len(), 1);
    assert_eq!(left.current_end().as_deref(), Some("left/g0000"));
    assert_eq!(startup_children[0].start(), "left/g0000");
    assert_eq!(startup_children[0].end(), Some("left/m0000"));
}

#[test]
fn test_local_short_normal_unlocks_immediately_in_deep_tail_without_spinning() {
    let control = SegmentControl::new(Some("obj-000004500".to_string())).starting_at("obj-0");
    for i in 0..SPLIT_MIN_PAGES {
        control.record_page(&format!("obj-000001{:03}", i));
    }
    assert!(control.is_split_candidate_for(false, false));

    // At normal min_span = 2.0, empty local_cuts defers normal ticks by 1
    // page while keeping deep_tail (min_span = 1.0) immediately eligible.
    control.record_local_too_short(false);
    assert!(!control.is_split_candidate_for(false, false));
    assert!(control.is_split_candidate_for(true, false));

    // Once deep_tail itself finds the tail too short (< 2 pages), it backs
    // off normally so deep_tail never spins on the same page.
    control.record_local_too_short(true);
    assert!(!control.is_split_candidate_for(true, false));
    assert!(!control.is_split_candidate_for(false, false));
}

#[test]
fn test_diff_head_blocking_concentrates_split_budget_on_merge_head_at_page_one() {
    let mut controls: HashMap<usize, Arc<SegmentControl>> = HashMap::new();
    // Segment 0 is merge_head with only 1 page so far (< SPLIT_MIN_PAGES = 4).
    let head = Arc::new(SegmentControl::new(Some("k5000".to_string())).starting_at("k0000"));
    head.record_page("k0100");
    controls.insert(0, head);

    // Segments 1 and 2 are ahead and already eligible on normal page counts.
    let seg1 = Arc::new(SegmentControl::new(Some("k8000".to_string())).starting_at("k5000"));
    for i in 0..SPLIT_MIN_PAGES {
        seg1.record_page(&format!("k510{i}"));
    }
    controls.insert(1, seg1);

    let seg2 = Arc::new(SegmentControl::new(Some("k9999".to_string())).starting_at("k8000"));
    for i in 0..SPLIT_MIN_PAGES {
        seg2.record_page(&format!("k810{i}"));
    }
    controls.insert(2, seg2);

    // Without head_blocking, seg 0 is below SPLIT_MIN_PAGES so segs 1 & 2 are picked.
    let normal = select_split_targets_with_budget(
        &controls,
        16,
        SplitProbePolicy {
            in_key_order: true,
            deep_tail: false,
            network_probe_budget: 64,
            priority_head: Some(0),
            head_blocking: false,
        },
        |_| true,
    );
    assert_eq!(normal, vec![1, 2]);

    // With head_blocking (ahead ranges parked on DIFF_OUTPUT_BUDGET), budget
    // concentrates exclusively on merge_head (0) even at pages == 1.
    let concentrated = select_split_targets_with_budget(
        &controls,
        16,
        SplitProbePolicy {
            in_key_order: true,
            deep_tail: false,
            network_probe_budget: 64,
            priority_head: Some(0),
            head_blocking: true,
        },
        |_| true,
    );
    assert_eq!(concentrated, vec![0]);

    // After TooShort backoff on head (next_probe_page > SPLIT_MIN_PAGES),
    // head_blocking must respect backoff instead of spinning on head.
    controls[&0].record_too_short();
    let backed_off = select_split_targets_with_budget(
        &controls,
        16,
        SplitProbePolicy {
            in_key_order: true,
            deep_tail: false,
            network_probe_budget: 64,
            priority_head: Some(0),
            head_blocking: true,
        },
        |_| true,
    );
    assert_eq!(backed_off, vec![1, 2]);

    // Under `hol_only` reachability filter (e.g. only seg 0 and seg 1 are
    // `within_reach`), unreachable far seg 2 MUST NOT be selected.
    let reachable_only = select_split_targets_with_budget(
        &controls,
        16,
        SplitProbePolicy {
            in_key_order: true,
            deep_tail: false,
            network_probe_budget: 64,
            priority_head: Some(0),
            head_blocking: true,
        },
        |idx| idx <= 1,
    );
    assert_eq!(reachable_only, vec![1]);
}

#[test]
fn test_asymmetric_right_split_without_left_finished() {
    let (tx, mut rx) = split_channel(SPLIT_QUEUE_SOFT_CAP);
    let right = Arc::new(SegmentControl::new(Some("r/z".to_string())).starting_at("r/a000"));
    for i in 0..SPLIT_MIN_PAGES {
        right.record_page(&format!("r/a{i:03}"));
    }
    let left = SegmentControl::new(Some("l/z".to_string()))
        .with_twin(Arc::clone(&right), KeyMap::new("l/", "r/"))
        .starting_at("l/a000");
    // Left has only 1 page (not finished, not left-split eligible), while
    // right has accumulated SPLIT_MIN_PAGES pages: under head_blocking,
    // right is immediately eligible; without head_blocking, right waits
    // until true asymmetry (`2 * SPLIT_MIN_PAGES`) so symmetric diffs don't
    // prematurely right-split.
    left.record_page("l/a001");
    assert!(!left.is_split_candidate_for(false, false));
    assert!(left.is_right_split_candidate_for(false, true));
    assert!(!left.is_right_split_candidate_for(false, false));
    for i in SPLIT_MIN_PAGES..(SPLIT_MIN_PAGES * 2) {
        right.record_page(&format!("r/a{i:03}"));
    }
    assert!(left.is_right_split_candidate_for(false, false));

    // Accepting a right-side split succeeds while `!left.finished` and
    // shrinks BOTH sides' `end_before` atomically.
    let accepted = left.accept_right_split_now_into(0, vec!["r/m000".to_string()], false, &tx);
    assert_eq!(accepted, 1);
    assert_eq!(left.current_end().as_deref(), Some("l/m000"));
    assert_eq!(right.current_end().as_deref(), Some("r/m000"));
    let child = rx.try_recv().expect("expected split child");
    assert_eq!(child.start(), "l/m000");
    assert_eq!(child.end(), Some("l/z"));
}

#[test]
fn test_runtime_split_blocks_repeat_halving_until_page_progress() {
    let (tx, mut rx) = split_channel(SPLIT_QUEUE_SOFT_CAP);
    // Segment has completed SPLIT_MIN_PAGES pages and is now stalled waiting
    // on a slow in-flight page response (cursor & pages stay frozen).
    let control =
        Arc::new(SegmentControl::new(Some("dir/zzzz".to_string())).starting_at("dir/aaaa"));
    for i in 0..SPLIT_MIN_PAGES {
        control.record_page(&format!("dir/b00{i}"));
    }
    assert!(control.is_split_candidate_for(true, false));
    assert!(control.is_split_candidate_for(true, true));

    // First 0-RTT synthetic halving succeeds and shrinks end_before.
    let mid = crate::flat_cut::flat_cut_candidate("dir/b003", "", "dir/zzzz").unwrap();
    assert_eq!(control.accept_split_now_into(0, vec![mid.clone()], &tx), 1);
    let child = rx.try_recv().unwrap();
    assert_eq!(child.start(), mid);
    assert_eq!(control.current_end().as_deref(), Some(mid.as_str()));

    // While the slow page is still in flight (pages unchanged), neither
    // deep_tail ticks nor head_blocking priority may select this segment again.
    assert!(!control.is_split_candidate_for(true, false));
    assert!(!control.is_split_candidate_for(true, true));
    assert!(!control.is_split_candidate_for(false, true));

    // Same invariant holds for a right-heavy diff tail whose left side finished.
    let right =
        Arc::new(SegmentControl::new(Some("r/dir/zzzz".to_string())).starting_at("r/dir/aaaa"));
    for i in 0..SPLIT_MIN_PAGES {
        right.record_page(&format!("r/dir/b00{i}"));
    }
    let left = Arc::new(
        SegmentControl::new(Some("l/dir/zzzz".to_string()))
            .starting_at("l/dir/aaaa")
            .with_twin(Arc::clone(&right), KeyMap::new("l/", "r/")),
    );
    left.record_page("l/dir/b001");
    left.mark_finished();
    assert!(left.is_right_split_candidate_for(true, true));
    let r_mid = crate::flat_cut::flat_cut_candidate("r/dir/b003", "r/", "r/dir/zzzz").unwrap();
    assert_eq!(
        left.accept_right_split_now_into(1, vec![r_mid], false, &tx),
        1
    );
    assert!(!left.is_right_split_candidate_for(true, false));
    assert!(!left.is_right_split_candidate_for(true, true));

    // Once real page progress arrives, both segments unlock immediately.
    control.record_page("dir/c000");
    assert!(control.is_split_candidate_for(true, false));
    right.record_page("r/dir/c000");
    assert!(left.is_right_split_candidate_for(true, false));
}

#[tokio::test]
async fn test_split_wake_notifies_on_page_one_only_for_blocking_head() {
    let wake = SplitWake::default();
    let mut seg0 = SegmentControl::new(Some("z".to_string())).starting_at("a");
    seg0.segment_index = 0;
    let mut seg1 = SegmentControl::new(Some("z".to_string())).starting_at("a");
    seg1.segment_index = 1;

    // Mark segment 0 as the active blocking merge_head with idle workers:
    // page 1 on seg0 must wake immediately, while page 1 on seg1 must not.
    wake.set_state(true, Some(0));
    wake.maybe_notify_on_page(&seg1, 1);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(10), wake.notified())
            .await
            .is_err(),
        "non-blocking segment must not spuriously wake on page 1"
    );

    wake.maybe_notify_on_page(&seg0, 1);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), wake.notified())
            .await
            .is_ok(),
        "blocking merge_head must wake immediately on page 1"
    );

    // Once merge_head clears, page 1 on seg0 returns to normal threshold.
    wake.set_state(true, None);
    wake.maybe_notify_on_page(&seg0, 1);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(10), wake.notified())
            .await
            .is_err(),
        "cleared head must not wake on page 1 before next_probe_page"
    );
}

#[test]
fn test_diff_exact_leaf_prefix_scoping_syncs_twin_end_exclusive_and_resume_cursors() {
    let right = Arc::new(SegmentControl::new(None).starting_at(""));
    let left = SegmentControl::new(None)
        .starting_at("")
        .with_twin(Arc::clone(&right), KeyMap::new("l/", "r/"));
    let (tx, mut rx) = split_channel(SPLIT_QUEUE_SOFT_CAP);
    // Simulate parent having already paged through `l/d-1/` (`l/d-1/f9`), so
    // `l/d/` and `l/d0/` become exact-leaf children while `l/d-1/` stays in parent.
    left.record_page("l/d-1/f9");
    right.record_page("r/d-1/f9");

    let cuts = vec![
        "l/d-1/".to_string(),
        "l/d/".to_string(),
        "l/d0/".to_string(),
    ];
    assert_eq!(
        left.apply_cuts_now_into(
            0,
            &cuts,
            CutHandover {
                exact_leaf_prefixes: true,
                first_page_max_keys: None,
            },
            &tx,
        ),
        2
    );
    // Both left and twin must stop strictly BEFORE `l/d/` (`r/d/`).
    assert_eq!(left.current_end_spec(), (Some("l/d/".to_string()), true));
    assert_eq!(right.current_end_spec(), (Some("r/d/".to_string()), true));

    let mut children = Vec::new();
    while let Ok(c) = rx.try_recv() {
        children.push(c);
    }
    // Emitted descending so LIFO SegmentOrder::insert_after stays sorted.
    assert_eq!(children.len(), 2);
    assert_eq!(children[0].scoped_prefix(), Some("l/d0/"));
    assert_eq!(children[0].resume_start.as_deref(), Some("l/d0"));
    assert!("l/d/zzz" < children[0].progress_start() && children[0].progress_start() < "l/d0/");

    assert_eq!(children[1].scoped_prefix(), Some("l/d/"));
    assert_eq!(children[1].resume_start.as_deref(), Some("l/d-10"));
    assert!("l/d-1/zzz" < children[1].progress_start() && children[1].progress_start() < "l/d/");
}
