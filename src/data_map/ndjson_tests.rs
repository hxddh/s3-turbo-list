use super::*;
use std::sync::atomic::AtomicBool;

#[tokio::test]
async fn blocking_writer_formats_rows_and_propagates_flush_errors() {
    let make_page = || {
        let mut page = ObjectPage::with_capacity(4, 128);
        for i in 0..4u64 {
            page.push_columns_with_md5(
                &format!("dir/file-{i}.txt"),
                10 + i,
                (1_700_000_000_000 + i * 1000) as i64,
                [0u8; 16],
                0,
                false,
                0,
                0,
                None,
                None,
            );
        }
        page
    };

    // 1) Blocking writer emits exact NDJSON lines matching `format_list_stdout_batch`.
    let shared = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
    struct SharedBuf(Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let g1 = core::GlobalState::new(Arc::new(AtomicBool::new(false)));
    let (tx1, rx1) = tokio::sync::mpsc::channel(4);
    let ctx1 = DataMapContext::new(rx1, g1.clone());
    g1.list_task_start(core::S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE);
    tx1.send(make_page()).await.unwrap();
    drop(tx1);
    g1.list_task_complete(core::S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE);
    let buf_handle = Arc::clone(&shared);
    data_map_task_list_blocking_writer_with(ctx1, "output", move || SharedBuf(buf_handle)).await;
    assert!(g1.list_output_complete());
    assert_eq!(g1.read_output_error(), 0);

    let mut expected = Vec::new();
    let mut prefix_stats = PrefixStats::default();
    let mut folder = PrefixRunFolder::default();
    let mut stats = ListStreamingStats::default();
    let mut date_cache = DatePrefixCache::default();
    assert!(format_list_stdout_batch(
        &mut prefix_stats,
        &mut folder,
        &mut stats,
        &mut expected,
        &mut date_cache,
        make_page(),
    ));
    assert_eq!(*shared.lock().unwrap(), expected);

    // 2) Flush failure records output error using "output" label (not "stdout").
    struct FailingFlush;
    impl std::io::Write for FailingFlush {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Err(std::io::Error::other("disk full on flush"))
        }
    }
    let g3 = core::GlobalState::new(Arc::new(AtomicBool::new(false)));
    let (tx3, rx3) = tokio::sync::mpsc::channel(4);
    let ctx3 = DataMapContext::new(rx3, g3.clone());
    g3.list_task_start(core::S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE);
    tx3.send(make_page()).await.unwrap();
    drop(tx3);
    g3.list_task_complete(core::S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE);
    data_map_task_list_blocking_writer_with(ctx3, "output", || FailingFlush).await;
    assert!(!g3.list_output_complete());
    assert_eq!(g3.read_output_error(), 1);
    let err = g3
        .first_output_error()
        .expect("output error must be recorded");
    assert!(
        err.contains("output flush failed") && !err.contains("stdout"),
        "unexpected error label: {err}"
    );
}

#[test]
fn ndjson_formats_negative_zero_and_positive_timestamps_and_nulls_go_zero_time() {
    let mut page = core::ObjectPage::with_capacity(6, 128);
    page.push_columns_with_md5("neg", 1, -1, [0; 16], 0, false, 1, 0, None, None);
    page.push_columns_with_md5("neg2", 1, -500, [0; 16], 0, false, 1, 0, None, None);
    page.push_columns_with_md5("epoch", 2, 0, [0; 16], 0, false, 1, 0, None, None);
    page.push_columns_with_md5(
        "pos1",
        3,
        1_700_000_000_123,
        [0; 16],
        0,
        false,
        1,
        0,
        None,
        None,
    );
    page.push_columns_with_md5(
        "pos2",
        4,
        1_700_000_000_987,
        [0; 16],
        0,
        false,
        1,
        0,
        None,
        None,
    );
    page.push_columns_with_md5(
        "null_ts",
        5,
        core::LAST_MODIFIED_NULL,
        [0; 16],
        0,
        false,
        1,
        0,
        None,
        None,
    );
    let mut buf = Vec::new();
    let mut cache = DatePrefixCache::default();
    let mut prefix_stats = PrefixStats::default();
    let mut folder = PrefixRunFolder::default();
    let mut stats = ListStreamingStats::default();
    assert!(format_list_stdout_batch(
        &mut prefix_stats,
        &mut folder,
        &mut stats,
        &mut buf,
        &mut cache,
        page,
    ));
    let text = String::from_utf8(buf).unwrap();
    let lines: Vec<serde_json::Value> = text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines[0]["last_modified"], "1969-12-31T23:59:59.999Z");
    assert_eq!(lines[1]["last_modified"], "1969-12-31T23:59:59.500Z");
    assert_eq!(lines[2]["last_modified"], "1970-01-01T00:00:00.000Z");
    assert_eq!(lines[3]["last_modified"], "2023-11-14T22:13:20.123Z");
    assert_eq!(lines[4]["last_modified"], "2023-11-14T22:13:20.987Z");
    assert!(lines[5]["last_modified"].is_null());
}
