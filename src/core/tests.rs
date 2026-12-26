use super::props::{KNOWN_STORAGE_CLASSES, decode_hex16, storage_class_name};
use super::*;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

fn push_etag_row(page: &mut ObjectPage, key: &str, size: u64, etag: &str) {
    let p = parse_etag(etag);
    page.push_columns_with_md5(
        key,
        size,
        0,
        p.md5,
        p.parts as u16,
        p.has_md5,
        0,
        0,
        p.other.as_deref(),
        None,
    );
}

#[test]
fn storage_classes_roundtrip_including_vendor_names() {
    assert_eq!(storage_class_code(""), 0);
    assert_eq!(storage_class_name(0), None);
    for name in ["STANDARD", "GLACIER_IR", "EXPRESS_ONEZONE"] {
        assert_eq!(
            storage_class_name(storage_class_code(name)).as_deref(),
            Some(name)
        );
    }
    let vendor = storage_class_code("ARCHIVE_COLD_X");
    assert!(vendor as usize > KNOWN_STORAGE_CLASSES.len());
    assert_eq!(storage_class_code("ARCHIVE_COLD_X"), vendor);
    assert_eq!(
        storage_class_name(vendor).as_deref(),
        Some("ARCHIVE_COLD_X")
    );
}

#[test]
fn decode_hex16_matches_the_hex_crate_for_every_byte_at_every_position() {
    let base = *b"0123456789abcdefABCDEF0123456789";
    for pos in 0..32 {
        for byte in 0..=255u8 {
            let mut input = base;
            input[pos] = byte;
            let mut ours = [0u8; 16];
            let mut theirs = [0u8; 16];
            let ok = decode_hex16(&input, &mut ours);
            let expected = hex::decode_to_slice(input, &mut theirs).is_ok();
            assert_eq!(ok, expected, "pos {pos} byte {byte:#x}");
            if ok {
                assert_eq!(ours, theirs, "pos {pos} byte {byte:#x}");
            }
        }
    }
    assert!(!decode_hex16(b"0123", &mut [0u8; 16]));
}

#[test]
fn test_key_prefix_is_unambiguous() {
    let prefixes: Vec<&str> = ["x", "/x", "//x", "a/x", "a//x"]
        .iter()
        .map(|raw| key_prefix(raw))
        .collect();
    assert_eq!(prefixes, vec!["", "/", "//", "a/", "a//"]);
}

#[test]
fn test_key_space_hints_empty() {
    let mut hints = KeySpaceHints::new_from(&[]);
    assert_eq!(hints.index_end(), 1);
    let p0 = hints.next().unwrap();
    assert_eq!(p0.range.start_after, "");
    assert_eq!(p0.range.end, None);
    assert!(hints.next().is_none());
}

#[test]
fn test_key_space_hints_with_boundaries() {
    let boundaries = vec!["b/".to_string(), "d/".to_string()];
    let mut hints = KeySpaceHints::new_from(&boundaries);
    assert_eq!(hints.index_end(), 3); // ""→b/, b/→d/, d/→""

    let p0 = hints.next().unwrap();
    assert_eq!(p0.range.start_after, "");
    assert_eq!(p0.range.end.as_deref(), Some("b/"));

    let p1 = hints.next().unwrap();
    assert_eq!(p1.range.start_after, "b/");
    assert_eq!(p1.range.end.as_deref(), Some("d/"));

    let p2 = hints.next().unwrap();
    assert_eq!(p2.range.start_after, "d/");
    assert_eq!(p2.range.end, None);

    assert!(hints.next().is_none());
}

#[test]
fn test_key_space_hints_start_after_clean() {
    let boundaries = vec![
        "alpha/".to_string(),
        "beta/file-05.txt".to_string(),
        "logs/file with spaces.log".to_string(),
        "logs/file+plus.log".to_string(),
        "中文/Unicode".to_string(),
    ];
    let mut hints = KeySpaceHints::new_from(&boundaries);

    let p0 = hints.next().unwrap();
    assert_eq!(p0.range.start_after, "");
    assert_eq!(p0.range.end.as_deref(), Some("alpha/"));

    let p1 = hints.next().unwrap();
    assert_eq!(p1.range.start_after, "alpha/");
    assert_eq!(p1.range.end.as_deref(), Some("beta/file-05.txt"));

    let p2 = hints.next().unwrap();
    assert_eq!(p2.range.start_after, "beta/file-05.txt");
    assert_eq!(p2.range.end.as_deref(), Some("logs/file with spaces.log"));

    let p3 = hints.next().unwrap();
    assert_eq!(p3.range.start_after, "logs/file with spaces.log");
    assert_eq!(p3.range.end.as_deref(), Some("logs/file+plus.log"));

    let p4 = hints.next().unwrap();
    assert_eq!(p4.range.start_after, "logs/file+plus.log");
    assert_eq!(p4.range.end.as_deref(), Some("中文/Unicode"));

    let p5 = hints.next().unwrap();
    assert_eq!(p5.range.start_after, "中文/Unicode");
    assert_eq!(p5.range.end, None);

    assert!(hints.next().is_none());
}

#[test]
fn test_key_space_hints_with_special_chars_preserved() {
    let boundaries = vec![
        "a b/key.log".to_string(),
        "a+b/key.log".to_string(),
        "a%b/key.log".to_string(),
        "中文/key.log".to_string(),
    ];
    let mut hints = KeySpaceHints::new_from(&boundaries);

    let p = hints.next().unwrap();
    assert_eq!(p.range.start_after, "");
    assert_eq!(p.range.end.as_deref(), Some("a b/key.log"));

    let p = hints.next().unwrap();
    assert_eq!(p.range.start_after, "a b/key.log");
    assert_eq!(p.range.end.as_deref(), Some("a+b/key.log"));

    let p = hints.next().unwrap();
    assert_eq!(p.range.start_after, "a+b/key.log");
    assert_eq!(p.range.end.as_deref(), Some("a%b/key.log"));

    let p = hints.next().unwrap();
    assert_eq!(p.range.start_after, "a%b/key.log");
    assert_eq!(p.range.end.as_deref(), Some("中文/key.log"));
}

#[test]
fn test_pair_is_equal_semantics() {
    let mut left = ObjectPage::new();
    let mut right = ObjectPage::new();
    left.push_columns_with_md5("k", 100, 0, [0xab; 16], 0, true, 0, 0, None, None);
    right.push_columns_with_md5("k", 100, 0, [0xab; 16], 0, true, 0, 0, None, None);
    assert!(ObjectPage::pair_is_equal(
        CompareMode::Etag,
        &left,
        0,
        &right,
        0
    ));

    // Size differs
    right.sizes[0] = 200;
    assert!(!ObjectPage::pair_is_equal(
        CompareMode::Etag,
        &left,
        0,
        &right,
        0
    ));
    assert!(!ObjectPage::pair_is_equal(
        CompareMode::Size,
        &left,
        0,
        &right,
        0
    ));

    // ETag unavailable on either side -> not equal in Etag mode, equal in Size mode
    let mut missing = ObjectPage::new();
    missing.push_columns_with_md5("k", 100, 0, [0; 16], 0, false, 0, 0, None, None);
    assert!(!ObjectPage::pair_is_equal(
        CompareMode::Etag,
        &left,
        0,
        &missing,
        0
    ));
    assert!(!ObjectPage::pair_is_equal(
        CompareMode::Etag,
        &missing,
        0,
        &missing,
        0
    ));
    assert!(ObjectPage::pair_is_equal(
        CompareMode::Size,
        &left,
        0,
        &missing,
        0
    ));

    // ETag mismatch
    let mut diff_etag = ObjectPage::new();
    diff_etag.push_columns_with_md5("k", 100, 0, [0x42; 16], 0, true, 0, 0, None, None);
    assert!(!ObjectPage::pair_is_equal(
        CompareMode::Etag,
        &left,
        0,
        &diff_etag,
        0
    ));
}

#[test]
fn test_metrics_snapshot_reports_throttling() {
    let g = GlobalState::new(Arc::new(AtomicBool::new(false)));
    assert_eq!(g.metrics_snapshot().throttled_responses, 0);

    g.inc_throttled();
    g.inc_throttled();
    g.get_tracker().inc_sync(503);
    g.get_tracker().inc_sync(503);
    g.get_tracker().inc_sync(500);

    let snap = g.metrics_snapshot();
    assert_eq!(snap.throttled_responses, 2);
}

#[test]
fn test_parse_etag_malformed_non_ascii_and_verbatim_forms() {
    let digest = "d41d8cd98f00b204e9800998ecf8427e";
    let quoted = parse_etag(&format!("\"{digest}\""));
    let unquoted = parse_etag(digest);
    assert!(quoted.has_md5 && unquoted.has_md5);
    assert_eq!(quoted.md5, unquoted.md5);
    assert_eq!(quoted.parts, 0);
    assert!(quoted.other.is_none());

    let mp = parse_etag(&format!("\"{digest}-37\""));
    assert!(mp.has_md5);
    assert_eq!(mp.parts, 37);

    let mp_max = parse_etag(&format!("\"{digest}-10000\""));
    assert!(mp_max.has_md5);
    assert_eq!(mp_max.parts, 10_000);

    // Empty is unavailable.
    assert!(!parse_etag("\"\"").has_md5);
    assert!(parse_etag("\"\"").other.is_none());
    assert!(!parse_etag("").has_md5);

    // Non-ASCII ETag never panics on byte slicing.
    let etag1 = format!("\u{65e5}{}", "a".repeat(31));
    assert_eq!(etag1.len(), 34);
    let p1 = parse_etag(&etag1);
    assert!(!p1.has_md5);
    assert_eq!(p1.other.as_deref(), Some(etag1.as_str()));

    let etag2 = format!("\u{65e5}{}-\u{65e5}7\"", "a".repeat(30));
    assert_eq!(etag2.as_bytes()[33], b'-');
    let p2 = parse_etag(&etag2);
    assert!(!p2.has_md5);
    assert!(p2.other.is_some());

    // Malformed / vendor ETags stay verbatim and compare as text.
    for (etag, kept) in [
        (
            "\"zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz\"",
            "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
        ),
        (
            "\"d41d8cd98f00b204e9800998ecf8427e-\"",
            "d41d8cd98f00b204e9800998ecf8427e-",
        ),
        ("W/\"abc\"", "W/\"abc\""),
    ] {
        let p = parse_etag(etag);
        assert!(!p.has_md5);
        assert_eq!(p.other.as_deref(), Some(kept), "{etag:?}");
    }

    let mut l = ObjectPage::new();
    let mut r = ObjectPage::new();
    push_etag_row(&mut l, "k", 5, "\"v1-abc\"");
    push_etag_row(&mut r, "k", 5, "\"v1-abc\"");
    assert!(ObjectPage::pair_is_equal(CompareMode::Etag, &l, 0, &r, 0));

    let mut r2 = ObjectPage::new();
    push_etag_row(&mut r2, "k", 5, "\"v1-abd\"");
    assert!(!ObjectPage::pair_is_equal(CompareMode::Etag, &l, 0, &r2, 0));

    let mut r3 = ObjectPage::new();
    push_etag_row(&mut r3, "k", 5, &format!("\"{}\"", "ab".repeat(16)));
    assert!(!ObjectPage::pair_is_equal(CompareMode::Etag, &l, 0, &r3, 0));
}

#[test]
fn test_pre_epoch_last_modified_preserved_losslessly() {
    let mut page = ObjectPage::with_capacity(4, 32);
    page.push_columns_with_md5(
        "a",
        1,
        -62_135_596_800_000,
        [0; 16],
        0,
        false,
        0,
        0,
        None,
        None,
    );
    page.push_columns_with_md5("b", 1, -1, [0; 16], 0, false, 0, 0, None, None);
    page.push_columns_with_md5("c", 1, 0, [0; 16], 0, false, 0, 0, None, None);
    page.push_columns_with_md5(
        "d",
        1,
        LAST_MODIFIED_NULL,
        [0; 16],
        0,
        false,
        0,
        0,
        None,
        None,
    );
    assert_eq!(page.last_modified_millis(0), -62_135_596_800_000);
    assert_eq!(page.last_modified_millis(1), -1);
    assert_eq!(page.last_modified_millis(2), 0);
    assert_eq!(page.last_modified_millis(3), LAST_MODIFIED_NULL);
}

#[test]
fn test_object_page_arena_operations() {
    let mut page = ObjectPage::with_capacity(4, 32);
    for (k, sz) in [("a/1", 10), ("a/2", 20), ("b/中", 30), ("c/4", 40)] {
        page.push_columns_with_md5(k, sz, 0, [0; 16], 0, false, 0, 0, None, None);
    }
    assert_eq!(page.len(), 4);
    assert_eq!(page.first_key(), Some("a/1"));
    assert_eq!(page.last_key(), Some("c/4"));

    // split_off + append round-trip
    let mut tail = page.split_off(2);
    assert_eq!(page.len(), 2);
    assert_eq!(tail.len(), 2);
    assert_eq!(tail.key(0), "b/中");
    assert_eq!(tail.key(1), "c/4");
    page.append(&mut tail);
    assert!(tail.is_empty());
    assert_eq!(page.len(), 4);

    // retain_indices + truncate
    page.retain_indices(|i| i != 1);
    assert_eq!(
        (0..page.len()).map(|i| page.key(i)).collect::<Vec<_>>(),
        ["a/1", "b/中", "c/4"]
    );
    page.truncate(2);
    assert_eq!(
        (0..page.len()).map(|i| page.key(i)).collect::<Vec<_>>(),
        ["a/1", "b/中"]
    );
    assert_eq!(key_prefix("a/b/c.txt"), "a/b/");
    assert_eq!(key_prefix("plain.txt"), "");
}

#[test]
fn test_parse_etag_rejects_leading_zero_and_caps_structured_part_count() {
    let md5 = "d41d8cd98f00b204e9800998ecf8427e";
    let p1 = parse_etag(&format!("\"{md5}-1\""));
    assert!(p1.has_md5);
    assert_eq!(p1.parts, 1);
    assert!(p1.other.is_none());

    let p01 = parse_etag(&format!("\"{md5}-01\""));
    assert!(!p01.has_md5);
    assert_eq!(p01.parts, 0);
    assert_eq!(p01.other.as_deref(), Some(format!("{md5}-01").as_str()));

    let p0 = parse_etag(&format!("\"{md5}-0\""));
    assert!(!p0.has_md5);
    assert_eq!(p0.parts, 0);
    assert_eq!(p0.other.as_deref(), Some(format!("{md5}-0").as_str()));

    let pmax = parse_etag(&format!("\"{md5}-65535\""));
    assert!(pmax.has_md5);
    assert_eq!(pmax.parts, 65535);
    assert!(pmax.other.is_none());

    let pover = parse_etag(&format!("\"{md5}-65536\""));
    assert!(!pover.has_md5);
    assert_eq!(pover.parts, 0);
    assert_eq!(
        pover.other.as_deref(),
        Some(format!("{md5}-65536").as_str())
    );

    // Verify ObjectPage diff equality treats `-01` and `-1` as distinct.
    let mut left = ObjectPage::new();
    push_etag_row(&mut left, "k", 10, &format!("\"{md5}-01\""));
    let mut right = ObjectPage::new();
    push_etag_row(&mut right, "k", 10, &format!("\"{md5}-1\""));

    assert!(!ObjectPage::pair_is_equal(
        CompareMode::Etag,
        &left,
        0,
        &right,
        0
    ));
}

#[test]
fn diff_column_batch_filter_mask_allocates_exact_kept_key_bytes() {
    let mut page = ObjectPage::with_capacity(1024, 1024 * 64);
    let mut batch = DiffColumnBatch::with_capacity_for(1024, 1024 * 64, true);
    for i in 0..1024usize {
        let key = format!("prefix/segment/{i:06}/object-payload-name-padding-0123456789");
        page.push_columns_with_md5(
            &key,
            100,
            1_700_000_000_000,
            [i as u8; 16],
            0,
            true,
            0,
            0,
            None,
            None,
        );
        batch.push_left_only(&page, i, &key);
    }
    let mut mask = vec![false; 1024];
    mask[512] = true;
    let kept_key = batch.key(512).to_string();
    let filtered = batch.filter_mask(&mask);
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered.key(0), kept_key);
    assert_eq!(
        filtered.key_data.capacity(),
        kept_key.len(),
        "filter_mask must size key_data to exact kept bytes, not full pre-filter size"
    );
}

#[test]
fn summary_page_hints_and_sparse_filter_mask() {
    // 1) Summary page must not advertise fast MD5; appending a real page onto an empty
    //    summary page must adopt the real page's page_hints.
    let mut summary = ObjectPage::with_summary_capacity(4, 64);
    assert!(!summary.has_fast_md5());
    let mut real = ObjectPage::new();
    push_etag_row(&mut real, "k1", 42, "\"0123456789abcdef0123456789abcdef\"");
    assert!(real.has_fast_md5());
    summary.append(&mut real);
    assert!(
        summary.has_fast_md5(),
        "appending into empty summary page must initialize page_hints from source"
    );

    // 2) DiffColumnBatch::filter_mask must linearly preserve sparse etag_other & zero_md5_rows.
    let mut left = ObjectPage::new();
    let mut right = ObjectPage::new();
    let mut batch = DiffColumnBatch::new_for(true);
    for i in 0..8usize {
        let key = format!("k{i}");
        match i {
            1 | 5 => {
                push_etag_row(&mut left, &key, 10, "\"00000000000000000000000000000000\"");
                push_etag_row(&mut right, &key, 10, &format!("\"custom-r-{i}\""));
            }
            2 | 6 => {
                push_etag_row(&mut left, &key, 10, &format!("\"custom-l-{i}\""));
                push_etag_row(&mut right, &key, 10, "\"00000000000000000000000000000000\"");
            }
            _ => {
                push_etag_row(&mut left, &key, 10, "\"11111111111111111111111111111111\"");
                push_etag_row(&mut right, &key, 10, "\"22222222222222222222222222222222\"");
            }
        }
        batch.push_changed(&left, i, &right, i, &key);
    }
    let mask = [false, true, false, false, false, true, true, false];
    let filtered = batch.filter_mask(&mask);
    assert_eq!(filtered.len(), 3);
    assert_eq!(filtered.key(0), "k1");
    assert_eq!(filtered.key(1), "k5");
    assert_eq!(filtered.key(2), "k6");
    let l_zero = filtered.left_zero_md5_rows.as_ref().unwrap();
    assert!(l_zero.contains(0));
    assert!(l_zero.contains(1));
    assert!(!l_zero.contains(2));
    let r_other = filtered.right_etag_other.as_ref().unwrap();
    assert_eq!(r_other.get(0), Some("custom-r-1"));
    assert_eq!(r_other.get(1), Some("custom-r-5"));
    let l_other = filtered.left_etag_other.as_ref().unwrap();
    assert_eq!(l_other.get(2), Some("custom-l-6"));
    let r_zero = filtered.right_zero_md5_rows.as_ref().unwrap();
    assert!(r_zero.contains(2));
    assert!(!filtered.track_checksum);
}

#[test]
fn object_page_copy_row_from_preserves_invariants_across_all_summary_full_combinations() {
    let mut full_src = ObjectPage::new();
    full_src.push_columns_with_md5(
        "a/obj",
        100,
        1_700_000_000_000,
        [0x11; 16],
        3,
        true,
        storage_class_code("GLACIER"),
        0,
        None,
        None,
    );
    full_src.push_common_prefix("a/dir/");
    full_src.debug_assert_invariants();

    let mut summary_src = ObjectPage::with_summary_capacity(4, 32);
    summary_src.key_buf_mut().extend_from_slice(b"b/obj");
    summary_src.commit_summary_row(200);
    summary_src.push_common_prefix("b/dir/");
    summary_src.debug_assert_invariants();

    // 1) summary <- summary & summary <- full
    let mut dst_summary = ObjectPage::with_summary_capacity(4, 64);
    dst_summary.copy_row_from(&summary_src, 0);
    dst_summary.copy_row_from(&summary_src, 1);
    dst_summary.copy_row_from(&full_src, 0);
    dst_summary.copy_row_from(&full_src, 1);
    dst_summary.debug_assert_invariants();
    assert!(dst_summary.is_summary());
    assert!(!dst_summary.has_fast_md5());
    assert_eq!(dst_summary.len(), 4);
    assert_eq!(dst_summary.key(0), "b/obj");
    assert_eq!(dst_summary.size(0), 200);
    assert!(dst_summary.is_common_prefix_at(1));
    assert_eq!(dst_summary.key(2), "a/obj");
    assert_eq!(dst_summary.size(2), 100);
    assert!(dst_summary.is_common_prefix_at(3));

    // 2) full <- summary & full <- full
    let mut dst_full = ObjectPage::with_capacity(4, 64);
    dst_full.copy_row_from(&summary_src, 0);
    dst_full.copy_row_from(&full_src, 0);
    dst_full.copy_row_from(&summary_src, 1);
    dst_full.copy_row_from(&full_src, 1);
    dst_full.debug_assert_invariants();
    assert!(!dst_full.is_summary());
    assert!(!dst_full.has_fast_md5(), "copied summary row has null ETag");
    assert_eq!(dst_full.len(), 4);
    assert_eq!(dst_full.key(1), "a/obj");
    assert_eq!(dst_full.etag_parts_at(1), 3);
    assert_eq!(
        dst_full.storage_class_name_at(1).as_deref(),
        Some("GLACIER")
    );
    assert!(dst_full.is_common_prefix_at(2));
}

#[test]
fn object_page_seeded_mutation_sequence_preserves_invariants_and_cells() {
    let mut seed: u64 = 0x5eed_cafe_1234_5678;
    let mut next_u64 = || -> u64 {
        seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = seed;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };

    for round in 0..32u64 {
        let mut page = ObjectPage::new();
        let mut model: Vec<(String, u64, bool)> = Vec::new();
        let count = (next_u64() % 40 + 1) as usize;
        for i in 0..count {
            let kind = next_u64() % 5;
            let key = format!("r{round}/k{i:03}");
            if kind == 0 {
                let pfx = format!("{key}/");
                page.push_common_prefix(&pfx);
                model.push((pfx, 0, true));
            } else {
                let size = next_u64() % 1_000_000;
                let (md5, parts, has_md5, other) = match kind {
                    1 => ([0u8; 16], 0u16, true, None),
                    2 => ([0x12u8; 16], 12u16, true, None),
                    3 => ([0u8; 16], 0u16, false, Some("custom-opaque-etag")),
                    _ => ([0u8; 16], 0u16, false, None),
                };
                let lm = if next_u64() % 2 == 0 {
                    1_700_000_000_000 + i as i64
                } else {
                    0
                };
                let sc = if next_u64() % 3 == 0 {
                    storage_class_code("CUSTOM_TIER_X")
                } else {
                    0
                };
                page.push_columns_with_md5(&key, size, lm, md5, parts, has_md5, sc, 0, other, None);
                model.push((key, size, false));
            }
        }
        page.debug_assert_invariants();

        let mid = page.len() / 2;
        let mut tail = page.split_off(mid);
        page.debug_assert_invariants();
        tail.debug_assert_invariants();
        page.append(&mut tail);
        page.debug_assert_invariants();

        page.retain_indices(|i| i % 2 == 0);
        model = model
            .into_iter()
            .enumerate()
            .filter(|(i, _)| i % 2 == 0)
            .map(|(_, v)| v)
            .collect();
        page.debug_assert_invariants();

        let order: Vec<usize> = (0..page.len()).rev().collect();
        page = page.reorder_by(&order);
        model.reverse();
        page.debug_assert_invariants();

        assert_eq!(page.len(), model.len());
        for (i, (k, sz, is_cp)) in model.iter().enumerate() {
            assert_eq!(page.key(i), k.as_str());
            assert_eq!(page.size(i), *sz);
            assert_eq!(page.is_common_prefix_at(i), *is_cp);
        }

        let keep = page.len() / 2;
        page.truncate(keep);
        page.debug_assert_invariants();
        assert_eq!(page.len(), keep);
    }
}

#[test]
fn summary_page_clear_append_and_empty_split_off_preserve_layout_and_zero_absent_md5() {
    let mut s1 = ObjectPage::with_summary_capacity(4, 32);
    s1.key_buf_mut().extend_from_slice(b"a");
    s1.commit_summary_row(10);
    let empty_tail = s1.split_off(1);
    assert!(empty_tail.is_summary());
    assert!(empty_tail.is_empty());

    let mut s2 = ObjectPage::with_summary_capacity(4, 32);
    s2.key_buf_mut().extend_from_slice(b"b");
    s2.commit_summary_row(20);
    s1.append(&mut s2);
    assert_eq!(s1.len(), 2);
    assert!(s1.is_summary());
    assert!(s2.is_summary(), "emptied source must keep summary identity");
    s2.key_buf_mut().extend_from_slice(b"c");
    s2.commit_summary_row(30);
    s2.debug_assert_invariants();
    s2.clear();
    assert!(s2.is_summary());
    assert!(s2.is_empty());

    // Defense-in-depth: !has_md5 zeroes any stale non-zero etag_md5/etag_parts.
    let mut full = ObjectPage::with_capacity(2, 16);
    full.push_columns_with_md5("k1", 5, 100, [0xAA; 16], 3, false, 0, 0, None, None);
    assert!(!full.has_etag_md5_at(0));
    assert_eq!(full.etag_md5_at(0), &[0u8; 16]);
    assert_eq!(full.etag_parts_at(0), 0);
    full.key_buf_mut().extend_from_slice(b"k2");
    full.commit_columns(6, 200, [0xBB; 16], 7, false, 0, None, 0, None, None);
    assert!(!full.has_etag_md5_at(1));
    assert_eq!(full.etag_md5_at(1), &[0u8; 16]);
    assert_eq!(full.etag_parts_at(1), 0);
    full.debug_assert_invariants();
}

#[test]
#[should_panic(expected = "cannot push full row into summary ObjectPage")]
fn pushing_full_row_into_summary_page_panics() {
    let mut s = ObjectPage::with_summary_capacity(2, 16);
    s.push_columns_with_md5("k", 10, 0, [1; 16], 0, true, 0, 0, None, None);
}

#[test]
#[should_panic(expected = "cannot commit summary row into full ObjectPage")]
fn committing_summary_row_into_full_page_panics() {
    let mut full = ObjectPage::with_capacity(2, 16);
    full.key_buf_mut().extend_from_slice(b"k");
    full.commit_summary_row(10);
}

#[test]
#[should_panic(expected = "cannot append summary ObjectPage to full ObjectPage")]
fn appending_mismatched_non_empty_pages_panics() {
    let mut full = ObjectPage::with_capacity(2, 16);
    full.push_columns_with_md5("a", 10, 0, [1; 16], 0, true, 0, 0, None, None);
    let mut summary = ObjectPage::with_summary_capacity(2, 16);
    summary.key_buf_mut().extend_from_slice(b"b");
    summary.commit_summary_row(20);
    full.append(&mut summary);
}

#[tokio::test]
async fn side_byte_budget_bounds_non_head_and_grants_merge_head_green_lane() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let budget = Arc::new(SideByteBudget::new(1024));
    let quit = GlobalState::new(Arc::new(AtomicBool::new(false)));
    budget.set_head(0);

    let (t0, g0) = budget.tracker(0);
    let (t1, g1) = budget.tracker(1);
    let (t2, g2) = budget.tracker(2);

    // Non-head range 1 fills 100% of the budget.
    t1.acquire(1024, &quit, |_| {}).await;
    assert_eq!(budget.used_bytes.load(Ordering::Acquire), 1024);

    // Merge head (range 0) still passes immediately via the green lane (zero deadlock).
    t0.acquire(2048, &quit, |_| {}).await;
    assert_eq!(budget.used_bytes.load(Ordering::Acquire), 3072);

    // Non-head range 2 must wait while over budget, then unblock immediately when promoted to head.
    let waited = Arc::new(AtomicBool::new(false));
    let waited_c = Arc::clone(&waited);
    let quit_c = quit.clone();
    let t2_c = t2.clone();
    let waiter = tokio::spawn(async move {
        t2_c.acquire(512, &quit_c, |w| {
            if w {
                waited_c.store(true, Ordering::Release);
            }
        })
        .await;
    });
    tokio::task::yield_now().await;
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    assert!(
        waited.load(Ordering::Acquire),
        "non-head range must wait when budget is saturated"
    );
    assert!(!waiter.is_finished());

    // Promote range 2 to head -> wakes immediately even though used_bytes > max_bytes.
    budget.set_head(2);
    tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
        .await
        .expect("promoted merge_head must not deadlock")
        .unwrap();
    assert_eq!(budget.used_bytes.load(Ordering::Acquire), 3584);

    // Dropping RAII guards releases every remaining byte cleanly.
    drop(g0);
    drop(g1);
    drop(g2);
    assert_eq!(budget.used_bytes.load(Ordering::Acquire), 0);
}

#[test]
fn object_page_pool_recycles_standard_buffers_and_drops_oversized() {
    let mut page = ObjectPage::acquire_pooled(1000, 72_000);
    page.segment_id = 42;
    page.push_columns_with_md5(
        "dir/a.txt",
        123,
        1_700_000_000_000,
        [0x11; 16],
        0,
        true,
        1,
        0,
        None,
        None,
    );
    let compact = page.compact_copy();
    assert_eq!(compact.len(), 1);
    assert_eq!(compact.key(0), "dir/a.txt");
    assert_eq!(compact.segment_id, 42);
    assert!(
        compact.approx_allocated_bytes() < 4096,
        "compact_copy must shrink over-allocated sparse page, got {} bytes",
        compact.approx_allocated_bytes()
    );
    page.recycle();

    let reused = ObjectPage::acquire_pooled(1000, 72_000);
    assert!(reused.is_empty());
    assert_eq!(reused.segment_id, 0, "recycled page must reset segment_id");
    assert!(reused.approx_allocated_bytes() >= 72_000);
    reused.recycle();

    // Oversized pages (>256 KiB key capacity) must be dropped rather than pooled.
    let huge = ObjectPage::with_capacity(1000, 512 * 1024);
    huge.recycle();
    let fresh = ObjectPage::acquire_pooled(1000, 72_000);
    assert!(
        fresh.key_data.capacity() <= 256 * 1024,
        "oversized page must not enter recycle pool (got key cap {})",
        fresh.key_data.capacity()
    );
    fresh.recycle();
}

#[test]
fn go_zero_time_normalizes_to_last_modified_null_while_real_pre_epoch_preserved() {
    let go_zero = -62_135_596_800_000i64;
    assert_eq!(normalize_last_modified(go_zero), LAST_MODIFIED_NULL);
    assert_eq!(normalize_last_modified(0), 0);
    assert_eq!(normalize_last_modified(-1), -1);
    assert_eq!(
        normalize_last_modified(-2_208_988_800_000),
        -2_208_988_800_000
    );
    assert_eq!(
        normalize_last_modified(1_700_000_000_000),
        1_700_000_000_000
    );
}

#[test]
fn object_page_pool_drops_oversized_secondary_columns() {
    let mut page = ObjectPage::with_capacity(1000, 32_000);
    page.last_modified.reserve(8_192);
    page.recycle();
    let fresh = ObjectPage::acquire_pooled(1000, 32_000);
    assert!(
        fresh.last_modified.capacity() <= 2048,
        "page with oversized last_modified capacity must not enter pool (got {})",
        fresh.last_modified.capacity()
    );
    fresh.recycle();
}

#[test]
fn architecture_module_graph_is_strictly_acyclic() {
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::Path;

    fn collect_rs(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let p = entry.unwrap().path();
            if p.is_dir() {
                collect_rs(&p, out);
            } else if p.extension().and_then(|e| e.to_str()) == Some("rs") {
                let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
                if !name.ends_with("_tests.rs") && name != "tests.rs" {
                    out.push(p);
                }
            }
        }
    }

    let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    collect_rs(&src_dir, &mut files);

    let mut edges: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut nodes: BTreeSet<String> = BTreeSet::new();
    for path in files {
        let rel = path.strip_prefix(&src_dir).unwrap();
        let first = rel
            .components()
            .next()
            .unwrap()
            .as_os_str()
            .to_str()
            .unwrap();
        if first == "lib.rs" || first == "main.rs" {
            continue;
        }
        let module = first.strip_suffix(".rs").unwrap_or(first).to_string();
        nodes.insert(module.clone());
        let text = std::fs::read_to_string(&path).unwrap();
        let bytes = text.as_bytes();
        let mut i = 0;
        while let Some(pos) = text[i..].find("crate::") {
            let start = i + pos + "crate::".len();
            let mut end = start;
            while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') {
                end += 1;
            }
            if end > start {
                let target = &text[start..end];
                if target != module && target != "self" && target != "super" {
                    nodes.insert(target.to_string());
                    edges
                        .entry(module.clone())
                        .or_default()
                        .insert(target.to_string());
                }
            }
            i = end;
        }
    }

    // Tarjan SCC: fail if any strongly connected component has size > 1.
    struct Tarjan<'a> {
        edges: &'a BTreeMap<String, BTreeSet<String>>,
        index: usize,
        indices: BTreeMap<String, usize>,
        lowlink: BTreeMap<String, usize>,
        stack: Vec<String>,
        on_stack: BTreeSet<String>,
        cycles: Vec<Vec<String>>,
    }
    impl<'a> Tarjan<'a> {
        fn visit(&mut self, v: &str) {
            let idx = self.index;
            self.index += 1;
            self.indices.insert(v.to_string(), idx);
            self.lowlink.insert(v.to_string(), idx);
            self.stack.push(v.to_string());
            self.on_stack.insert(v.to_string());
            if let Some(neighbors) = self.edges.get(v) {
                for w in neighbors {
                    if !self.indices.contains_key(w) {
                        self.visit(w);
                        let lw = self.lowlink[w];
                        let lv = self.lowlink.get_mut(v).unwrap();
                        if lw < *lv {
                            *lv = lw;
                        }
                    } else if self.on_stack.contains(w) {
                        let iw = self.indices[w];
                        let lv = self.lowlink.get_mut(v).unwrap();
                        if iw < *lv {
                            *lv = iw;
                        }
                    }
                }
            }
            if self.lowlink[v] == self.indices[v] {
                let mut scc = Vec::new();
                while let Some(w) = self.stack.pop() {
                    self.on_stack.remove(&w);
                    let done = w == v;
                    scc.push(w);
                    if done {
                        break;
                    }
                }
                if scc.len() > 1 {
                    scc.sort();
                    self.cycles.push(scc);
                }
            }
        }
    }
    let mut tarjan = Tarjan {
        edges: &edges,
        index: 0,
        indices: BTreeMap::new(),
        lowlink: BTreeMap::new(),
        stack: Vec::new(),
        on_stack: BTreeSet::new(),
        cycles: Vec::new(),
    };
    for n in &nodes {
        if !tarjan.indices.contains_key(n) {
            tarjan.visit(n);
        }
    }
    assert!(
        tarjan.cycles.is_empty(),
        "production module graph must be strictly acyclic; found cycles: {:?}",
        tarjan.cycles
    );
}

#[test]
fn key_interval_upper_bound_and_live_bound_algebra_laws() {
    use super::{KeyInterval, LiveUpperBound, UpperBound};

    // UpperBound laws: Unbounded > Inclusive(k) > Exclusive(k).
    assert!(UpperBound::Unbounded.accepts("zzzz"));
    assert!(UpperBound::Unbounded.strictly_above("zzzz"));
    assert!(!UpperBound::Unbounded.is_exhausted_at("zzzz"));

    let inc = UpperBound::Inclusive("m");
    assert!(inc.accepts("a"));
    assert!(inc.accepts("m"));
    assert!(!inc.accepts("m0"));
    assert!(!inc.is_exhausted_at("l"));
    assert!(inc.is_exhausted_at("m"));
    assert!(inc.strictly_above("l"));
    assert!(!inc.strictly_above("m"));

    let exc = UpperBound::Exclusive("m");
    assert!(exc.accepts("l"));
    assert!(!exc.accepts("m"));
    assert!(!exc.is_exhausted_at("l"));
    assert!(exc.is_exhausted_at("m"));
    assert!(exc.strictly_above("l"));
    assert!(!exc.strictly_above("m"));

    // KeyInterval exact_leaf vs scoped_prefix vs advance_after vs narrow_upper.
    let dir_leaf = KeyInterval::exact_leaf("a/b/");
    assert_eq!(dir_leaf.prefix.as_deref(), Some("a/b/"));
    assert_eq!(dir_leaf.end, None);
    assert!(!dir_leaf.is_single_key_exact());
    assert_eq!(dir_leaf.order_key(), "a/b/");

    let file_leaf = KeyInterval::exact_leaf("root_file.txt");
    assert_eq!(file_leaf.prefix.as_deref(), Some("root_file.txt"));
    assert_eq!(file_leaf.end.as_deref(), Some("root_file.txt"));
    assert!(file_leaf.is_single_key_exact());
    assert!(file_leaf.advance_after("root_file.txt").is_none());

    let mut iv = KeyInterval::new("a".into(), Some("z".into()), None, false);
    assert!(iv.narrow_upper("m".into(), true));
    assert_eq!(iv.upper_bound(), UpperBound::Exclusive("m"));
    assert!(!iv.narrow_upper("n".into(), false));
    assert!(!iv.narrow_upper("m".into(), false));
    assert_eq!(
        iv.advance_after("f"),
        Some(KeyInterval::new("f".into(), Some("m".into()), None, true))
    );
    assert!(iv.advance_after("m").is_none());

    // LiveUpperBound monotone narrowing via arm/get.
    let live = LiveUpperBound::default();
    assert!(!live.is_armed());
    assert_eq!(live.get(), None);
    live.arm("m".into(), false);
    assert!(live.is_armed());
    assert_eq!(live.get(), Some(("m".into(), false)));
    // Widening attempt must be ignored.
    live.arm("z".into(), false);
    assert_eq!(live.get(), Some(("m".into(), false)));
    // Narrowing from Inclusive("m") to Exclusive("m") tightens strictly.
    live.arm("m".into(), true);
    assert_eq!(live.get(), Some(("m".into(), true)));
    // Tightening to an earlier key replaces the bound.
    live.arm("l".into(), false);
    assert_eq!(live.get(), Some(("l".into(), false)));
}
