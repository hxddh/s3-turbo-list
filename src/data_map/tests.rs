use super::diff::{DiffRowSink, DiffSideStream, RowOut, merge_diff_streams};
use super::ndjson::{
    DatePrefixCache, NdjsonSink, format_list_stdout_batch, push_rfc3339_millis_quoted_cached,
    render_text_row_at, run_ndjson_pipeline_with_pool,
};
use super::part_file_name;
use crate::core::prefix_stats::PREFIX_SKETCH_CAPACITY;

const AWKWARD_KEYS: &[&str] = &[
    "a/plain",
    "b/tab\there",
    "c/quote\"q",
    "d/back\\slash",
    "e/uni-中文-é",
    "f/nl\nx\rx",
    "h/ctl\u{1}x\u{7f}",
    "i/emoji-😀",
    "k/\u{2028}ls",
    "",
];

#[test]
fn text_rows_match_serde_renderings_byte_for_byte() {
    #[derive(serde::Serialize)]
    struct Row<'a> {
        key: &'a str,
        size: u64,
        last_modified: Option<String>,
        etag: Option<String>,
        storage_class: Option<&'a str>,
    }
    for key in AWKWARD_KEYS {
        for (size, ms, class) in [
            (0, crate::core::LAST_MODIFIED_NULL, ""),
            (1, -62_135_596_800_000i64, ""),
            (2, -1i64, "STANDARD"),
            (3, 0i64, "STANDARD"),
            (1, 1_767_225_600_123i64, "STANDARD"),
            (u64::MAX, 253_402_300_799_999i64, "GLACIER"),
        ] {
            let mut page = crate::core::ObjectPage::with_capacity(1, key.len());
            let sc = if class.is_empty() {
                0
            } else {
                crate::core::storage_class_code(class)
            };
            page.push_columns_with_md5(key, size, ms, [0xab; 16], 0, true, sc, 0, None, None);
            let mut ndjson = Vec::new();
            let mut date_cache = DatePrefixCache::default();
            render_text_row_at(&mut ndjson, &page, 0, &mut date_cache).unwrap();
            let format_ms = |v: i64| {
                let secs = v.div_euclid(1_000);
                let millis = v.rem_euclid(1_000) as u32;
                let days = secs.div_euclid(86_400);
                let sod = secs.rem_euclid(86_400) as u32;
                let (year, month, day) = crate::time_util::civil_from_days(days);
                format!(
                    "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{millis:03}Z",
                    sod / 3_600,
                    (sod % 3_600) / 60,
                    sod % 60
                )
            };
            let mut want_str = serde_json::to_string(&Row {
                key,
                size,
                last_modified: (ms != crate::core::LAST_MODIFIED_NULL).then(|| format_ms(ms)),
                etag: Some("ab".repeat(16)),
                storage_class: (!class.is_empty()).then_some(class),
            })
            .unwrap();
            // NDJSON escapes U+2028/U+2029 so line-splitting parsers (Python
            // splitlines(), JS/jq streams) never split a single record.
            want_str = want_str
                .replace('\u{2028}', "\\u2028")
                .replace('\u{2029}', "\\u2029");
            want_str.push('\n');
            assert_eq!(
                String::from_utf8_lossy(&ndjson),
                want_str,
                "ndjson row for {key:?}"
            );
        }
    }
}

#[test]
fn rfc3339_formatting_matches_calendar_roundtrip() {
    let mut cache = DatePrefixCache::default();
    // Explicit edge cases: year 0001, 1969-12-31T23:59:59.999Z, Unix epoch 0.
    for ms in [-62_135_596_800_000i64, -86_400_001, -1, 0, 1] {
        let mut out = Vec::new();
        push_rfc3339_millis_quoted_cached(&mut out, ms, &mut cache);
        let formatted = String::from_utf8(out).unwrap();
        let trimmed = formatted.trim_matches('"');
        assert_eq!(trimmed.len(), 24, "{trimmed}");
        assert_eq!(crate::time_util::parse_rfc3339_millis(trimmed).unwrap(), ms);
    }
    let mut ms: i64 = -2_208_988_800_000; // 1900-01-01T00:00:00Z through 2100-01-01
    while ms < 4_102_444_800_000 {
        let mut out = Vec::new();
        push_rfc3339_millis_quoted_cached(&mut out, ms, &mut cache);
        let formatted = String::from_utf8(out).unwrap();
        let trimmed = formatted.trim_matches('"');
        assert_eq!(trimmed.len(), 24, "{trimmed}");
        assert_eq!(crate::time_util::parse_rfc3339_millis(trimmed).unwrap(), ms);
        ms += 86_399_997; // walks every day boundary and leap year
    }
}

#[test]
fn part_names_are_zero_padded_and_temp_paths_hidden() {
    assert_eq!(part_file_name("a1b2c3d4", 0), "part-a1b2c3d4-00000.parquet");
    assert_eq!(
        part_file_name("a1b2c3d4", 123),
        "part-a1b2c3d4-00123.parquet"
    );
    assert_eq!(
        super::tmp_part_path(std::path::Path::new("out"), "a1b2c3d4", 7),
        std::path::Path::new("out/._part-a1b2c3d4-00007.parquet.tmp")
    );
}

#[test]
fn prefix_stats_sketch_caps_memory_and_keeps_heavy_hitters() {
    let mut stats = super::PrefixStats::default();
    let mut expected_objects = 0usize;
    let mut expected_bytes = 0u64;
    for h in 0..10usize {
        let p = format!("heavy-{h:02}/");
        let count = 500 + h * 100;
        let bytes = (count as u64) * 1024;
        stats.add_run(&p, count, bytes);
        expected_objects += count;
        expected_bytes += bytes;
    }
    for i in 0..10_000usize {
        let p = format!("uuid-{i:06}/");
        stats.add_run(&p, 1, 100);
        expected_objects += 1;
        expected_bytes += 100;
    }
    assert!(
        stats.len() <= PREFIX_SKETCH_CAPACITY,
        "entries {} exceeded cap {}",
        stats.len(),
        PREFIX_SKETCH_CAPACITY
    );
    assert_eq!(stats.total_objects, expected_objects);
    assert_eq!(stats.total_bytes, expected_bytes);
    let top = stats.top_prefixes(10);
    assert_eq!(top.len(), 10);
    for h in 0..10usize {
        let p = format!("heavy-{h:02}/");
        assert!(
            top.iter().any(|entry| entry.prefix == p),
            "heavy hitter {p} missing from top 10: {top:?}"
        );
    }
}

#[test]
fn prefix_stats_does_not_starve_late_giant_prefix_across_pages_or_merge() {
    let mut stats = super::PrefixStats::default();
    for i in 0..PREFIX_SKETCH_CAPACITY {
        let p = format!("a-small-{i:04}/");
        stats.add_run(&p, 1_000, 1_000);
        stats.add_run(&p, 1, 1);
    }
    for _ in 0..50 {
        stats.add_run("z-giant/", 1_000, 100_000);
    }
    let top = stats.top_prefixes(5);
    assert_eq!(
        top[0].prefix, "z-giant/",
        "giant late prefix must rank #1 instead of being starved: {top:?}"
    );
    assert_eq!(top[0].objects, 50_000);

    let mut w1 = super::PrefixStats::default();
    let mut w2 = super::PrefixStats::default();
    for i in 0..PREFIX_SKETCH_CAPACITY {
        let p = format!("w1-small-{i:04}/");
        w1.add_run(&p, 1_001, 1_001);
    }
    for _ in 0..30 {
        w2.add_run("z-merged-giant/", 1_000, 10_000);
    }
    w1.merge(w2);
    let merged_top = w1.top_prefixes(5);
    assert_eq!(
        merged_top[0].prefix, "z-merged-giant/",
        "merged giant prefix must rank #1: {merged_top:?}"
    );
    assert_eq!(merged_top[0].objects, 30_000);
}

#[tokio::test]
async fn all_verified_equal_batch_still_advances_diff_progress() {
    use crate::core::{CompareMode, GlobalState, ObjectPage};
    use std::sync::{Arc, atomic::AtomicBool};

    let order = Arc::new(crate::segment_order::SegmentOrder::new(1).with_page_budget(16));
    let progress = Arc::new(super::DiffProgress::new("", ""));
    let tally = Arc::new(std::sync::Mutex::new(super::DiffTally::default()));

    let tx = order.take_sender(0).unwrap();
    let mut out = super::RangeOut::new(Arc::clone(&order), 0, tx, Arc::new(|_| {}));

    let (l_tx, l_rx) = tokio::sync::mpsc::channel(4);
    let (r_tx, r_rx) = tokio::sync::mpsc::channel(4);
    let mut lp = ObjectPage::new();
    let mut rp = ObjectPage::new();
    for k in ["a0", "a1", "a2"] {
        lp.push_columns_with_md5(k, 10, 0, [1; 16], 0, true, 0, 0, None, None);
        rp.push_columns_with_md5(k, 10, 0, [1; 16], 0, true, 0, 0, None, None);
    }
    for k in ["b0", "b1"] {
        lp.push_columns_with_md5(k, 10, 0, [2; 16], 0, true, 0, 0, None, None);
        rp.push_columns_with_md5(k, 10, 0, [3; 16], 0, true, 0, 0, None, None);
    }
    l_tx.send(lp).await.unwrap();
    r_tx.send(rp).await.unwrap();
    drop(l_tx);
    drop(r_tx);

    let range_tally = super::merge_range(
        l_rx,
        r_rx,
        super::MergeRangeSpec {
            strip: (0, 0),
            same_prefix: true,
            compare: CompareMode::Checksum,
            side_budget: None,
            left_bound: None,
            right_bound: None,
        },
        &mut out,
        &|| false,
        &|_| {},
    )
    .await
    .unwrap();
    tally.lock().unwrap().add(&range_tally);
    progress.completed(0);
    drop(out);
    order.seal(0);

    let verifier: super::ChecksumVerifier = Arc::new(|_k| Box::pin(async { Some(true) }));
    let g_state = GlobalState::new(Arc::new(AtomicBool::new(false)));
    let resume_slot = Arc::new(std::sync::Mutex::new(None));
    let ranges = super::DiffRanges {
        order,
        head: None,
        tally,
        progress: Some(Arc::clone(&progress)),
    };
    super::data_map_task_diff_streaming_with_wal(
        g_state.clone(),
        ranges,
        super::DiffOptions {
            verifier: Some(verifier),
            verify_concurrency: 0,
        },
        super::DiffStreamOutput {
            sink: None,
            output_config: crate::config::OutputConfig::default(),
            first_part: 0,
            resume: Some(resume_slot),
            wal: None,
        },
    )
    .await;

    let diff = g_state.metrics_snapshot().data.diff.unwrap();
    assert_eq!(diff.verified_equal, 2);
    assert_eq!(diff.equal, 5);
    // Even though the entire changed batch settled to n == 0, `finished_batch()`
    // MUST have fired so `resume_snapshot()` advances to `"b1"` and `covered_equal` == 3.
    assert_eq!(progress.resume_snapshot(), ("b1".to_string(), 3));
}

#[tokio::test]
async fn ndjson_write_failure_counts_only_written_chunks() {
    use crate::core::{GlobalState, ObjectPage};
    use std::sync::{Arc, atomic::AtomicBool};

    struct FailAfterFirst(usize, super::ListStreamingStats);
    impl NdjsonSink for FailAfterFirst {
        async fn write_buf(
            &mut self,
            _buf: Vec<u8>,
            stats: super::ListStreamingStats,
        ) -> Result<(), ()> {
            self.0 += 1;
            if self.0 == 1 {
                self.1.add(&stats);
                Ok(())
            } else {
                Err(())
            }
        }
        async fn finish(
            &mut self,
        ) -> Result<super::ListStreamingStats, (String, super::ListStreamingStats)> {
            Ok(self.1)
        }
    }

    let g_state = GlobalState::new(Arc::new(AtomicBool::new(false)));
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    let mut p1 = ObjectPage::new();
    p1.push_columns_with_md5("a/obj1", 100, 0, [1; 16], 0, true, 0, 0, None, None);
    p1.push_common_prefix("a/dir/");
    let mut p2 = ObjectPage::new();
    for i in 0..5_000 {
        p2.push_columns_with_md5(
            &format!("b/k{i:05}"),
            10,
            0,
            [2; 16],
            0,
            true,
            0,
            0,
            None,
            None,
        );
    }
    let mut p3 = ObjectPage::new();
    for i in 0..5_000 {
        p3.push_columns_with_md5(
            &format!("c/k{i:05}"),
            10,
            0,
            [3; 16],
            0,
            true,
            0,
            0,
            None,
            None,
        );
    }
    tx.send(p1).await.unwrap();
    tx.send(p2).await.unwrap();
    tx.send(p3).await.unwrap();
    drop(tx);

    let ctx = super::DataMapContext::new(rx, g_state.clone());
    run_ndjson_pipeline_with_pool(ctx, false, |_, _, _, _| {
        FailAfterFirst(0, super::ListStreamingStats::default())
    })
    .await;

    let summary = g_state.metrics_snapshot().data;
    assert_eq!(
        summary.objects + summary.folders,
        summary.rows_written,
        "objects + folders must strictly match written rows on broken pipe"
    );
    assert!(
        summary.rows_written < 10_002,
        "failing after first chunk must not count un-written chunks"
    );
    assert!(
        summary.top_prefixes.is_empty(),
        "un-written worker prefix stats must not leak into broken-pipe summary"
    );
}

#[tokio::test]
async fn merge_diff_streams_size_mode_identical_keys_fast_path() {
    use crate::core::{CompareMode, ObjectPage};

    let mut left = ObjectPage::new();
    let mut right = ObjectPage::new();
    for i in 0..16usize {
        let key = format!("obj-{i:04}");
        let rsize = if i == 5 || i == 12 {
            999
        } else {
            100 + i as u64
        };
        left.push_columns_with_md5(
            &key,
            100 + i as u64,
            0,
            [0x11; 16],
            0,
            true,
            0,
            0,
            None,
            None,
        );
        right.push_columns_with_md5(&key, rsize, 0, [0x22; 16], 0, true, 0, 0, None, None);
    }

    let (l_tx, l_rx) = tokio::sync::mpsc::channel(4);
    let (r_tx, r_rx) = tokio::sync::mpsc::channel(4);
    l_tx.send(left).await.unwrap();
    r_tx.send(right).await.unwrap();
    drop(l_tx);
    drop(r_tx);

    struct Collect(Vec<String>);
    impl RowOut for Collect {
        async fn send(&mut self, batch: crate::core::DiffColumnBatch) -> Result<(), String> {
            for i in 0..batch.len() {
                self.0.push(batch.key(i).to_string());
            }
            Ok(())
        }
        fn is_closed(&self) -> bool {
            false
        }
    }
    let mut l_stream = DiffSideStream::of_range(l_rx, "left", None);
    let mut r_stream = DiffSideStream::of_range(r_rx, "right", None);
    let mut out = Collect(Vec::new());
    let mut sink = DiffRowSink::for_range(CompareMode::Size);
    let aborted = || false;
    merge_diff_streams(
        &mut l_stream,
        &mut r_stream,
        super::diff::DiffMergeConfig {
            strip: (0, 0),
            same_prefix: true,
            compare: CompareMode::Size,
        },
        &mut out,
        &mut sink,
        &aborted,
    )
    .await
    .unwrap();
    sink.flush_all(&mut out).await.unwrap();
    assert_eq!(sink.tally.equal, 14);
    assert_eq!(sink.tally.astrisk, 2);
    assert_eq!(sink.tally.plus, 0);
    assert_eq!(sink.tally.minus, 0);
    assert_eq!(out.0, vec!["obj-0005".to_string(), "obj-0012".to_string()]);
}

#[tokio::test]
async fn differential_oracle_merge_diff_streams_matches_btreemap_across_modes_and_splits() {
    use crate::core::{
        CompareMode, DIFF_STATUS_CHANGED, DIFF_STATUS_LEFT_ONLY, DIFF_STATUS_RIGHT_ONLY,
        ObjectPage, parse_etag,
    };
    use std::collections::{BTreeMap, BTreeSet};

    let splitmix = |s: &mut u64| -> u64 {
        *s = s.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = *s;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };

    let modes = [CompareMode::Etag, CompareMode::Size, CompareMode::Checksum];

    for seed_idx in 0..36u64 {
        let mut rng = 0xB7EE_0000_0000_0001u64 ^ seed_idx.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mode = modes[(seed_idx as usize) % modes.len()];
        let same_prefix = seed_idx % 2 == 0;
        let (lpfx, rpfx) = if same_prefix {
            ("src/", "src/")
        } else {
            ("left/", "right/")
        };

        let mut left_items: Vec<(String, u64, Option<String>)> = Vec::new();
        let mut right_items: Vec<(String, u64, Option<String>)> = Vec::new();
        let mut oracle_left: BTreeMap<String, (u64, Option<String>)> = BTreeMap::new();
        let mut oracle_right: BTreeMap<String, (u64, Option<String>)> = BTreeMap::new();

        let universe = (splitmix(&mut rng) % 80 + 5) as usize;
        for i in 0..universe {
            let rel = format!("k-{i:04}");
            let present = splitmix(&mut rng) % 4; // 0=left, 1=right, 2/3=both
            let sz_l = splitmix(&mut rng) % 500;
            let sz_r = if splitmix(&mut rng) % 2 == 0 {
                sz_l
            } else {
                splitmix(&mut rng) % 500
            };
            let mk_etag = |tag: u64| -> Option<String> {
                match tag % 5 {
                    0 => Some("\"00000000000000000000000000000000\"".to_string()),
                    1 => Some("\"11111111111111111111111111111111\"".to_string()),
                    2 => Some("\"11111111111111111111111111111111-3\"".to_string()),
                    3 => Some("\"custom-opaque\"".to_string()),
                    _ => None,
                }
            };
            let et_l = mk_etag(splitmix(&mut rng));
            let et_r = if splitmix(&mut rng) % 2 == 0 {
                et_l.clone()
            } else {
                mk_etag(splitmix(&mut rng))
            };

            if present != 1 {
                left_items.push((format!("{lpfx}{rel}"), sz_l, et_l.clone()));
                oracle_left.insert(rel.clone(), (sz_l, et_l.clone()));
            }
            if present != 0 {
                right_items.push((format!("{rpfx}{rel}"), sz_r, et_r.clone()));
                oracle_right.insert(rel.clone(), (sz_r, et_r.clone()));
            }
        }

        let mut oracle_rows: BTreeMap<String, u8> = BTreeMap::new();
        let mut oracle_equal = 0usize;
        let all_keys: BTreeSet<&String> = oracle_left.keys().chain(oracle_right.keys()).collect();
        for k in all_keys {
            match (oracle_left.get(k), oracle_right.get(k)) {
                (Some(_), None) => {
                    oracle_rows.insert(k.clone(), DIFF_STATUS_LEFT_ONLY);
                }
                (None, Some(_)) => {
                    oracle_rows.insert(k.clone(), DIFF_STATUS_RIGHT_ONLY);
                }
                (Some((sl, el)), Some((sr, er))) => {
                    let equal = match mode {
                        CompareMode::Size => sl == sr,
                        CompareMode::Etag | CompareMode::Checksum => {
                            sl == sr && el.is_some() && el == er
                        }
                    };
                    if equal {
                        oracle_equal += 1;
                    } else {
                        oracle_rows.insert(k.clone(), DIFF_STATUS_CHANGED);
                    }
                }
                (None, None) => unreachable!(),
            }
        }

        let push_item = |page: &mut ObjectPage, k: &str, sz: u64, etag: Option<&str>| {
            let p = etag.map(parse_etag).unwrap_or_default();
            page.push_columns_with_md5(
                k,
                sz,
                0,
                p.md5,
                p.parts as u16,
                p.has_md5,
                0,
                0,
                p.other.as_deref(),
                None,
            );
        };

        let send_pages = |items: Vec<(String, u64, Option<String>)>, rng: &mut u64| {
            let (tx, rx) = tokio::sync::mpsc::channel(64);
            let mut pos = 0usize;
            while pos < items.len() {
                if splitmix(rng) % 5 == 0 {
                    let _ = tx.try_send(ObjectPage::new());
                }
                let chunk = ((splitmix(rng) % 9) + 1) as usize;
                let end = (pos + chunk).min(items.len());
                let mut page = ObjectPage::with_capacity(end - pos, (end - pos) * 16);
                for (k, sz, etag) in &items[pos..end] {
                    push_item(&mut page, k, *sz, etag.as_deref());
                }
                let _ = tx.try_send(page);
                if end < items.len() && splitmix(rng) % 7 == 0 {
                    let mut dup = ObjectPage::new();
                    let (k, sz, etag) = &items[end - 1];
                    push_item(&mut dup, k, *sz, etag.as_deref());
                    let _ = tx.try_send(dup);
                }
                pos = end;
            }
            drop(tx);
            rx
        };

        let l_rx = send_pages(left_items, &mut rng);
        let r_rx = send_pages(right_items, &mut rng);

        struct CollectMap(BTreeMap<String, u8>);
        impl RowOut for CollectMap {
            async fn send(&mut self, batch: crate::core::DiffColumnBatch) -> Result<(), String> {
                for i in 0..batch.len() {
                    let prev = self.0.insert(batch.key(i).to_string(), batch.status_at(i));
                    assert!(
                        prev.is_none(),
                        "duplicate diff row for key {}",
                        batch.key(i)
                    );
                }
                Ok(())
            }
            fn is_closed(&self) -> bool {
                false
            }
        }

        let mut l_stream = DiffSideStream::of_range(l_rx, "left", None);
        let mut r_stream = DiffSideStream::of_range(r_rx, "right", None);
        let mut out = CollectMap(BTreeMap::new());
        let mut sink = DiffRowSink::for_range(mode);
        let aborted = || false;
        merge_diff_streams(
            &mut l_stream,
            &mut r_stream,
            super::diff::DiffMergeConfig {
                strip: (lpfx.len(), rpfx.len()),
                same_prefix,
                compare: mode,
            },
            &mut out,
            &mut sink,
            &aborted,
        )
        .await
        .unwrap();
        sink.flush_all(&mut out).await.unwrap();

        assert_eq!(
            out.0, oracle_rows,
            "seed={seed_idx} mode={mode:?} same_prefix={same_prefix} diff rows mismatch"
        );
        assert_eq!(
            sink.tally.equal, oracle_equal,
            "seed={seed_idx} mode={mode:?} equal count mismatch"
        );
    }
}

#[test]
fn format_page_ndjson_handles_summary_object_page_without_panicking() {
    let mut page = crate::core::ObjectPage::with_summary_capacity(2, 32);
    page.key_buf_mut().extend_from_slice(b"a/obj");
    page.commit_summary_row(42);
    page.push_common_prefix("a/sub/");

    let mut out = Vec::new();
    let mut stats = super::ListStreamingStats::default();
    let mut ps = super::PrefixStats::default();
    let mut folder = super::PrefixRunFolder::default();
    let mut dc = DatePrefixCache::default();
    assert!(format_list_stdout_batch(
        &mut ps,
        &mut folder,
        &mut stats,
        &mut out,
        &mut dc,
        page
    ));
    let text = String::from_utf8(out).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 2);
    let r0: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(r0["key"], "a/obj");
    assert_eq!(r0["size"], 42);
    assert!(r0["etag"].is_null());
    assert!(r0["storage_class"].is_null());
    let r1: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(r1["key"], "a/sub/");
    assert!(r1["etag"].is_null());
}
