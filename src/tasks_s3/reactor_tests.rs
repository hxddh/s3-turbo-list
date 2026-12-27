use super::{
    Discovered, DiscoveryBatch, KeyMap, LateBoundaries, SplitRange, WakeOn,
    filter_non_redundant_boundaries,
};

fn children_to_start(pending: &[(usize, SplitRange)], admit: impl Fn(usize) -> bool) -> bool {
    pending.iter().any(|(index, _)| admit(*index))
}

trait LateBoundariesTestExt {
    fn merged(left: LateBoundaries, right: LateBoundaries, keys: KeyMap) -> Self;
}

impl LateBoundariesTestExt for LateBoundaries {
    fn merged(mut left: LateBoundaries, mut right: LateBoundaries, keys: KeyMap) -> Self {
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
}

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
                range: crate::core::KeyInterval::open_after(format!("k{index}")),
                resume_start: None,
                from_discovery: false,
                first_page_max_keys: None,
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
    let (tx, mut rx) =
        crate::tasks_s3::split::split_channel(crate::tasks_s3::split::SPLIT_QUEUE_SOFT_CAP);
    let controls = std::collections::HashMap::new();
    let mut pending = vec![(
        7usize,
        SplitRange {
            range: crate::core::KeyInterval::new(
                "a/".to_string(),
                Some("z/".to_string()),
                None,
                false,
            ),
            resume_start: None,
            parent: 0,
            from_discovery: true,
            first_page_max_keys: None,
        },
    )];
    let bounds = vec![
        "a/".to_string(),
        "c/".to_string(),
        "m/".to_string(),
        "z/".to_string(),
    ];
    super::hand_over(
        &bounds,
        super::CutHandover::default(),
        &controls,
        &mut pending,
        true,
        &tx,
    );
    // Existing pending child's end shrinks to the first interior cut.
    assert_eq!(pending[0].1.range.end.as_deref(), Some("c/"));
    let mut emitted = Vec::new();
    while let Ok(r) = rx.try_recv() {
        emitted.push(r);
    }
    // Emitted in descending start order so LIFO SegmentOrder::insert_after stays sorted.
    assert_eq!(emitted.len(), 2);
    assert_eq!(emitted[0].range.start_after, "m/");
    assert_eq!(emitted[0].range.end.as_deref(), Some("z/"));
    assert_eq!(emitted[0].parent, 7);
    assert!(emitted[0].from_discovery);
    assert_eq!(emitted[1].range.start_after, "c/");
    assert_eq!(emitted[1].range.end.as_deref(), Some("m/"));
    assert_eq!(emitted[1].parent, 7);
    assert!(emitted[1].from_discovery);
}

#[test]
fn side_bound_state_short_circuits_only_proven_empty_ranges() {
    let iv = |start: &str, prefix: Option<&str>, end: Option<&str>, end_exclusive: bool| {
        crate::core::KeyInterval {
            start_after: start.to_string(),
            end: end.map(str::to_string),
            prefix: prefix.map(str::to_string),
            end_exclusive,
        }
    };
    let bounds = super::SideBoundState::default();
    bounds.note_first_key("b_000000");
    bounds.note_eof_after("b_079999");

    // Ranges strictly below `first_key`: empty.
    assert!(bounds.interval_is_empty(&iv("a_000000", None, Some("a_099999"), false)));
    assert!(bounds.interval_is_empty(&iv("a_000000", None, Some("b_000000"), true)));
    // Inclusive end == first_key MUST NOT skip (key `b_000000` belongs to it).
    assert!(!bounds.interval_is_empty(&iv("a_000000", None, Some("b_000000"), false)));
    // Overlapping range MUST NOT skip.
    assert!(!bounds.interval_is_empty(&iv("b_000000", None, Some("b_010000"), false)));
    // Ranges starting at or past `eof_after`: empty.
    assert!(bounds.interval_is_empty(&iv("b_079999", None, None, false)));
    assert!(bounds.interval_is_empty(&iv("c_000000", None, Some("c_099999"), false)));

    // Scoped directory prefixes: `a/` ends strictly before `a0 < b_000000`.
    assert!(bounds.interval_is_empty(&iv("", Some("a/"), None, false)));
    // `b_079999` is `<= b_08/`, so `b_08/ > eof_after`: empty.
    assert!(bounds.interval_is_empty(&iv("", Some("b_08/"), None, false)));
    // Directory prefix equal to `eof_after` MUST NOT skip (0-byte marker).
    let dir_bounds = super::SideBoundState::default();
    dir_bounds.note_first_key("d005/");
    dir_bounds.note_eof_after("d005/");
    assert!(!dir_bounds.interval_is_empty(&iv("", Some("d005/"), None, false)));
    assert!(dir_bounds.interval_is_empty(&iv("", Some("d004/"), None, false)));
    assert!(dir_bounds.interval_is_empty(&iv("", Some("d006/"), None, false)));
}

#[test]
fn side_bound_state_adjacent_open_gaps_never_erase_boundary_key() {
    let iv = |start: &str, prefix: Option<&str>, end: Option<&str>, end_exclusive: bool| {
        crate::core::KeyInterval {
            start_after: start.to_string(),
            end: end.map(str::to_string),
            prefix: prefix.map(str::to_string),
            end_exclusive,
        }
    };
    // [P1-REACTOR-EMPTY-GAP-PUNCTURE] Forward insertion: `(a, b)` then `(b, c)`
    // must remain distinct open intervals so real boundary key `b` is never erased.
    let fwd = super::SideBoundState::default();
    fwd.note_empty_gap("a", "b");
    fwd.note_empty_gap("b", "c");
    assert!(
        !fwd.interval_is_empty(&iv("a5", None, Some("b"), false)),
        "forward adjacent gaps must not mark inclusive range containing 'b' empty"
    );
    assert!(
        fwd.interval_is_empty(&iv("a5", None, Some("b"), true)),
        "strictly inside (a, b) is still empty"
    );
    assert!(
        fwd.interval_is_empty(&iv("b", None, Some("b5"), false)),
        "strictly inside (b, c) is still empty"
    );

    // Reverse insertion: `(b, c)` then `(a, b)`.
    let rev = super::SideBoundState::default();
    rev.note_empty_gap("b", "c");
    rev.note_empty_gap("a", "b");
    assert!(
        !rev.interval_is_empty(&iv("a5", None, Some("b"), false)),
        "reverse adjacent gaps must not mark inclusive range containing 'b' empty"
    );

    // 0-byte directory marker boundary key `d005/`: `(d004/, d005/)` + `(d005/, d006/)`.
    let dir = super::SideBoundState::default();
    dir.note_empty_gap("d004/", "d005/");
    dir.note_empty_gap("d005/", "d006/");
    assert!(
        !dir.interval_is_empty(&iv("", Some("d005/"), None, false)),
        "adjacent gaps around 0-byte directory marker 'd005/' must not skip it"
    );

    // Strictly overlapping gaps `(a, c)` and `(b, d)` plus bridging `(c5, e)` DO merge.
    let overlap = super::SideBoundState::default();
    overlap.note_empty_gap("a", "c");
    overlap.note_empty_gap("d", "f");
    overlap.note_empty_gap("b", "e");
    assert!(
        overlap.interval_is_empty(&iv("a5", None, Some("e5"), false)),
        "strictly overlapping gaps must coalesce into (a, f)"
    );
    assert!(!overlap.interval_is_empty(&iv("a5", None, Some("f"), false)));
}
