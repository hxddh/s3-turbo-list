use super::*;
use crate::core::{ROW_FLAG_DELETE_MARKER, ROW_FLAG_LATEST};
use crate::s3::xml::url_decode_key;
use crate::window::{RETRY_BACKOFF_CAP, retry_backoff_cap};

fn rows(keys: &[&str]) -> ObjectPage {
    let mut page = ObjectPage::with_capacity(keys.len(), keys.iter().map(|k| k.len()).sum());
    for &k in keys {
        page.push_columns_with_md5(k, 0, 0, [0; 16], 0, false, 0, 0, None, None);
    }
    page
}

#[test]
fn version_markers_must_advance_past_the_ones_sent() {
    // A bare key marker: the next page starts at a later key.
    assert!(markers_advance("", None, "a", Some("a-2")).is_ok());
    assert!(markers_advance("a", None, "b", Some("b-1")).is_ok());
    // After a version marker: a later version of the same key, or a
    // later key.
    assert!(markers_advance("a", Some("a-2"), "a", Some("a-1")).is_ok());
    assert!(markers_advance("a", Some("a-2"), "b", None).is_ok());
    // Handed back unchanged: requested forever otherwise.
    assert_eq!(
        markers_advance("a", Some("a-2"), "a", Some("a-2")),
        Err("repeated the markers it was sent")
    );
    assert_eq!(
        markers_advance("a", None, "a", None),
        Err("repeated the markers it was sent")
    );
    // Backwards, or the key a bare marker already passed.
    assert_eq!(
        markers_advance("b", Some("b-1"), "a", Some("a-1")),
        Err("moved its markers backwards")
    );
    assert!(markers_advance("a", None, "a", Some("a-1")).is_err());
    assert!(markers_advance("a", Some("a-2"), "a", None).is_err());
    assert_eq!(
        markers_advance("a", Some("a-2"), "", None),
        Err("reported IsTruncated=true without a NextKeyMarker")
    );
}

#[test]
fn versions_order_newest_first_and_latest_wins_a_tie() {
    let mut page = ObjectPage::new();
    page.versioned = true;
    let mut raw_ms = Vec::new();
    let mut add = |key: &str, id: &str, ms: i64, latest: bool, marker: bool| {
        let mut rf = 0u8;
        if latest {
            rf |= ROW_FLAG_LATEST;
        }
        if marker {
            rf |= ROW_FLAG_DELETE_MARKER;
        }
        page.push_columns_with_md5(key, 0, 0, [0; 16], 0, false, 0, rf, None, Some(id));
        raw_ms.push(ms);
    };
    // As parsed: every version first, then every delete marker.
    add("a", "a-old", 100, false, false);
    add("b", "b-1", 50, false, false);
    add("a", "a-new", 200, false, false);
    add("a", "a-dm", 200, true, true);
    order_versions(&mut page, &raw_ms);
    let ids: Vec<_> = (0..page.len())
        .map(|i| page.version_id_at(i).unwrap())
        .collect();
    assert_eq!(ids, ["a-dm", "a-new", "a-old", "b-1"]);
}

fn keys(page: &ShapedPage) -> Vec<&str> {
    (0..page.batch.len()).map(|i| page.batch.key(i)).collect()
}

#[test]
fn shape_page_cuts_after_the_segment_end_inclusively() {
    let mut cursor = String::new();
    let page = shape_page(
        rows(&["a", "b", "c"]),
        vec![],
        &mut cursor,
        ShapePageSpec {
            start_after: "",
            upper: core::UpperBound::Inclusive("b"),
            emit_common_prefixes: false,
            allow_unordered: false,
        },
    )
    .unwrap();
    assert_eq!(
        keys(&page),
        ["a", "b"],
        "a key equal to the end belongs here"
    );
    assert!(page.ended);
    assert_eq!(cursor, "b");
}

#[test]
fn shape_page_cuts_exclusively_before_exact_leaf_prefix() {
    let mut cursor = String::new();
    let page = shape_page(
        rows(&["p000/", "p000/a", "p001/", "p001/a"]),
        vec![],
        &mut cursor,
        ShapePageSpec {
            start_after: "",
            upper: core::UpperBound::Exclusive("p001/"),
            emit_common_prefixes: false,
            allow_unordered: false,
        },
    )
    .unwrap();
    assert_eq!(
        keys(&page),
        ["p000/", "p000/a"],
        "0-byte marker equal to exclusive end belongs to the next scoped leaf child"
    );
    assert!(page.ended);
    assert_eq!(cursor, "p000/a");
}

#[test]
fn shape_page_rejects_keys_not_after_the_cursor() {
    let mut cursor = "b".to_string();
    assert!(
        shape_page(
            rows(&["b", "c"]),
            vec![],
            &mut cursor,
            ShapePageSpec {
                start_after: "",
                upper: core::UpperBound::Unbounded,
                emit_common_prefixes: false,
                allow_unordered: false,
            },
        )
        .is_err()
    );
    assert_eq!(cursor, "b", "a rejected page does not move the cursor");
}

#[test]
fn shape_page_allows_unordered_keys_for_s3_express_without_sorted_hint() {
    let mut cursor = "m/mid".to_string();
    let page = shape_page(
        rows(&["z/last", "a/first", "b/second"]),
        vec![],
        &mut cursor,
        ShapePageSpec {
            start_after: "",
            upper: core::UpperBound::Unbounded,
            emit_common_prefixes: false,
            allow_unordered: true,
        },
    )
    .unwrap();
    assert_eq!(keys(&page), ["z/last", "a/first", "b/second"]);
    assert_eq!(
        page.batch.page_hints & crate::core::PAGE_HINT_SORTED,
        0,
        "unordered S3 Express page must not claim PAGE_HINT_SORTED"
    );
}

#[test]
fn shape_page_merges_folders_and_skips_the_restart_prefix() {
    let mut cursor = "a/".to_string();
    let page = shape_page(
        rows(&["b.txt"]),
        vec!["a/".into(), "c/".into()],
        &mut cursor,
        ShapePageSpec {
            start_after: "a/",
            upper: core::UpperBound::Unbounded,
            emit_common_prefixes: true,
            allow_unordered: false,
        },
    )
    .unwrap();
    assert_eq!(keys(&page), ["b.txt", "c/"]);
    assert_eq!(page.objects, 1);
    assert_eq!(cursor, "c/");
}

#[test]
fn shape_page_advances_over_a_page_of_only_prefixes() {
    let mut cursor = String::new();
    let page = shape_page(
        ObjectPage::new(),
        vec!["x/".into(), "y/".into()],
        &mut cursor,
        ShapePageSpec {
            start_after: "",
            upper: core::UpperBound::Unbounded,
            emit_common_prefixes: false,
            allow_unordered: false,
        },
    )
    .unwrap();
    assert!(
        page.batch.is_empty(),
        "diff and recursive lists emit no folder rows"
    );
    assert_eq!(cursor, "y/");
}

#[test]
fn url_decode_key_follows_form_encoding() {
    assert_eq!(url_decode_key("plain/key.txt"), None);
    assert_eq!(url_decode_key("a+b").as_deref(), Some("a b"));
    assert_eq!(url_decode_key("a%2Bb").as_deref(), Some("a+b"));
    assert_eq!(url_decode_key("ctl%01x").as_deref(), Some("ctl\u{1}x"));
    assert_eq!(url_decode_key("%E4%B8%AD").as_deref(), Some("中"));
    assert_eq!(url_decode_key("100%").as_deref(), Some("100%"));
    assert_eq!(url_decode_key("%zz%4").as_deref(), Some("%zz%4"));
    assert_eq!(url_decode_key("%FF"), None, "not UTF-8: kept as sent");
}

#[test]
fn order_violation_checks_cursor_and_succession() {
    assert_eq!(order_violation(&rows(&["b", "c"]), "a"), None);
    assert_eq!(order_violation(&rows(&["a"]), ""), None);
    assert!(
        order_violation(&rows(&["a"]), "a").is_some(),
        "repeat of the cursor"
    );
    assert!(order_violation(&rows(&["c", "b"]), "a").is_some());
    assert!(order_violation(&rows(&["b", "b"]), "a").is_some());
}

#[test]
fn test_retry_backoff_grows_then_caps() {
    // Deterministic ceiling doubles then caps at RETRY_BACKOFF_CAP.
    assert_eq!(
        retry_backoff_cap(1, 0),
        Duration::ZERO,
        "no pause before the first attempt"
    );
    assert_eq!(retry_backoff_cap(1, 1), Duration::from_secs(2));
    assert_eq!(retry_backoff_cap(1, 2), Duration::from_secs(4));
    assert_eq!(retry_backoff_cap(1, 3), Duration::from_secs(8));
    assert_eq!(retry_backoff_cap(1, 20), RETRY_BACKOFF_CAP);
    assert!(retry_backoff_cap(60, 4) <= RETRY_BACKOFF_CAP);

    // Equal-jitter backoff stays strictly within [cap/2, cap] and spreads values.
    assert_eq!(retry_backoff(1, 0), Duration::ZERO);
    let mut seen = std::collections::HashSet::new();
    for _ in 0..32 {
        let d = retry_backoff(1, 2);
        assert!(
            d >= Duration::from_secs(2) && d <= Duration::from_secs(4),
            "out of equal-jitter bounds: {d:?}"
        );
        seen.insert(d);
    }
    assert!(seen.len() > 1, "backoff should jitter across calls");
    assert!(retry_backoff(60, 4) <= RETRY_BACKOFF_CAP);
}

#[test]
fn test_retry_backoff_honours_a_zero_seed() {
    // `initial_backoff_secs = 0` is how the test config asks for no pause;
    // it must stay exactly that rather than becoming a one-second floor.
    for attempt in 0..6 {
        assert_eq!(retry_backoff(0, attempt), Duration::ZERO);
    }
}

#[test]
fn filter_express_dir_page_dedups_zero_byte_dir_markers_and_rejects_non_child_cycles() {
    let mut page = ObjectPage::with_capacity(8, 128);
    page.push_columns_with_md5(
        "a/",
        0,
        1_700_000_000_000,
        [0; 16],
        0,
        false,
        1,
        0,
        None,
        None,
    );
    page.push_columns_with_md5(
        "a/direct.txt",
        10,
        1_700_000_000_000,
        [0; 16],
        0,
        false,
        1,
        0,
        None,
        None,
    );
    page.push_columns_with_md5(
        "a/sub/",
        0,
        1_700_000_000_000,
        [0; 16],
        0,
        false,
        1,
        0,
        None,
        None,
    );
    let mut subdirs = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let filtered = filter_express_dir_page(
        page,
        vec![
            "a/sub/".to_string(),
            "a/".to_string(),       // self echo -> ignore
            "b/".to_string(),       // sibling -> ignore (prevents cycle)
            "other/a/".to_string(), // non-child -> ignore
        ],
        "a/",
        &mut subdirs,
        &mut seen,
    )
    .unwrap();
    let kept: Vec<&str> = (0..filtered.len()).map(|i| filtered.key(i)).collect();
    assert_eq!(kept, vec!["a/", "a/direct.txt"]);
    assert_eq!(subdirs, vec!["a/sub/".to_string()]);

    // Off-prefix key must fail with an explicit error.
    let mut bad = ObjectPage::with_capacity(2, 32);
    bad.push_columns_with_md5(
        "z/escape.txt",
        1,
        1_700_000_000_000,
        [0; 16],
        0,
        false,
        1,
        0,
        None,
        None,
    );
    assert!(filter_express_dir_page(bad, Vec::new(), "a/", &mut subdirs, &mut seen).is_err());
}
