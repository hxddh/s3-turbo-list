// Integration tests for the streaming diff merge:
// classification, ordering guard, and the diff Parquet's rows (differing
// keys only, with both sides' values).

use crate::core::{CompareMode, ObjectPage};
use crate::data_map::diff::{
    DIFF_WRITE_PIPELINE_CAP, DiffMergeOutcome, DiffOptions as ProdDiffOptions, DiffParquetOut,
    DiffRowSink, DiffSideStream, merge_diff_streams, run_diff_pipeline,
};
use crate::parquet_output::{AsyncByteSink, AsyncParquetOutput, Layout};
use std::sync::Arc;

type Batch = ObjectPage;

#[derive(Clone)]
struct TestObj {
    key: String,
    size: u64,
    etag: [u8; 16],
}

fn left_obj(key: &str, size: u64, etag: [u8; 16]) -> TestObj {
    TestObj {
        key: key.to_string(),
        size,
        etag,
    }
}

fn right_obj(key: &str, size: u64, etag: [u8; 16]) -> TestObj {
    TestObj {
        key: key.to_string(),
        size,
        etag,
    }
}

fn page_of(rows: Vec<TestObj>) -> Batch {
    let key_bytes: usize = rows.iter().map(|r| r.key.len()).sum();
    let mut page = ObjectPage::with_capacity(rows.len(), key_bytes);
    for r in rows {
        let has_md5 = r.etag != [0; 16];
        page.push_columns_with_md5(&r.key, r.size, 0, r.etag, 0, has_md5, 0, 0, None, None);
    }
    page
}

impl From<Vec<TestObj>> for ObjectPage {
    fn from(rows: Vec<TestObj>) -> Self {
        page_of(rows)
    }
}

impl FromIterator<TestObj> for ObjectPage {
    fn from_iter<T: IntoIterator<Item = TestObj>>(iter: T) -> Self {
        page_of(iter.into_iter().collect())
    }
}

trait IntoTestBatch {
    fn into_batch(self) -> Batch;
}

impl IntoTestBatch for Batch {
    fn into_batch(self) -> Batch {
        self
    }
}

impl IntoTestBatch for Vec<TestObj> {
    fn into_batch(self) -> Batch {
        page_of(self)
    }
}

fn default_parquet<W: AsyncByteSink>(writer: W, layout: Layout) -> AsyncParquetOutput<W> {
    let defaults = crate::config::OutputConfig::default();
    AsyncParquetOutput::with_settings(
        writer,
        layout,
        defaults.row_group_size,
        &defaults.compression,
        defaults.compression_level,
    )
}

enum TestSideSource {
    Receivers(Vec<tokio::sync::mpsc::Receiver<Batch>>),
    Order(Arc<crate::segment_order::SegmentOrder>),
}

impl From<Arc<crate::segment_order::SegmentOrder>> for TestSideSource {
    fn from(order: Arc<crate::segment_order::SegmentOrder>) -> Self {
        Self::Order(order)
    }
}

impl TestSideSource {
    fn into_single_rx(self) -> tokio::sync::mpsc::Receiver<Batch> {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        match self {
            Self::Receivers(rxs) => {
                tokio::spawn(async move {
                    for mut r in rxs {
                        while let Some(b) = r.recv().await {
                            if tx.send(b).await.is_err() {
                                return;
                            }
                        }
                    }
                });
            }
            Self::Order(order) => {
                tokio::spawn(async move {
                    let mut cur = order.first();
                    while let Some(id) = cur {
                        if let Some(mut r) = order.take_receiver(id) {
                            while let Some(b) = r.recv().await {
                                order.release_bytes(0);
                                if tx.send(b).await.is_err() {
                                    order.close();
                                    return;
                                }
                            }
                        }
                        cur = order.successor(id).await;
                    }
                    order.close();
                });
            }
        }
        rx
    }
}

struct DiffStreamSides {
    left: TestSideSource,
    right: TestSideSource,
    left_prefix: String,
    right_prefix: String,
}

impl DiffStreamSides {
    fn from_receivers(
        left: Vec<tokio::sync::mpsc::Receiver<Batch>>,
        right: Vec<tokio::sync::mpsc::Receiver<Batch>>,
    ) -> Self {
        Self {
            left: TestSideSource::Receivers(left),
            right: TestSideSource::Receivers(right),
            left_prefix: String::new(),
            right_prefix: String::new(),
        }
    }
}

#[derive(Clone, Default)]
struct DiffOptions {
    compare: CompareMode,
    verifier: Option<crate::data_map::ChecksumVerifier>,
    verify_concurrency: usize,
}

async fn run_diff_merge<W: AsyncByteSink>(
    sides: DiffStreamSides,
    parquet: Option<&mut AsyncParquetOutput<W>>,
    aborted: impl Fn() -> bool + Send + Sync + 'static,
) -> Result<DiffMergeOutcome, String> {
    run_diff_merge_with(sides, parquet, DiffOptions::default(), aborted).await
}

async fn run_diff_merge_with<W: AsyncByteSink>(
    sides: DiffStreamSides,
    parquet: Option<&mut AsyncParquetOutput<W>>,
    options: DiffOptions,
    aborted: impl Fn() -> bool + Send + Sync + 'static,
) -> Result<DiffMergeOutcome, String> {
    let (mut writer_tx, writer_rx) =
        tokio::sync::mpsc::channel::<crate::core::DiffColumnBatch>(DIFF_WRITE_PIPELINE_CAP);
    let strip = (sides.left_prefix.len(), sides.right_prefix.len());
    let same_prefix = sides.left_prefix == sides.right_prefix;
    let compare = options.compare;
    let aborted: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(aborted);
    let merge_aborted = Arc::clone(&aborted);
    let lrx = sides.left.into_single_rx();
    let rrx = sides.right.into_single_rx();
    let merge_task = tokio::spawn(async move {
        let mut left = DiffSideStream::of_range(lrx, "left", None);
        let mut right = DiffSideStream::of_range(rrx, "right", None);
        let mut sink = DiffRowSink::for_range(compare);
        merge_diff_streams(
            &mut left,
            &mut right,
            super::diff::DiffMergeConfig {
                strip,
                same_prefix,
                compare,
            },
            &mut writer_tx,
            &mut sink,
            &*merge_aborted,
        )
        .await?;
        sink.flush_all(&mut writer_tx).await?;
        let mut tally = sink.tally;
        tally.received_objects = left.received_objects + right.received_objects;
        Ok::<_, String>(tally)
    });
    run_diff_pipeline(
        writer_rx,
        merge_task,
        match parquet {
            Some(p) => DiffParquetOut::Borrowed(p),
            None => DiffParquetOut::None,
        },
        ProdDiffOptions {
            verifier: options.verifier,
            verify_concurrency: options.verify_concurrency,
        },
        aborted,
        None,
        None,
    )
    .await
}

/// Run the merge over in-memory batches; returns the outcome plus the
/// (key, status) rows read back from the Parquet bytes.
async fn merge<B: IntoTestBatch + Send + 'static>(
    left_batches: Vec<B>,
    right_batches: Vec<B>,
) -> Result<(DiffMergeOutcome, Vec<(String, String)>), String> {
    let (outcome, rows) = merge_full(left_batches, right_batches).await?;
    Ok((
        outcome,
        rows.into_iter().map(|r| (r.key, r.status)).collect(),
    ))
}

/// One diff output row as read back.
#[derive(Debug, PartialEq)]
struct Row {
    key: String,
    status: String,
    left_size: Option<u64>,
    right_size: Option<u64>,
    left_etag: Option<String>,
    right_etag: Option<String>,
}

async fn merge_full<B: IntoTestBatch + Send + 'static>(
    left_batches: Vec<B>,
    right_batches: Vec<B>,
) -> Result<(DiffMergeOutcome, Vec<Row>), String> {
    merge_full_grouped(left_batches, right_batches, None)
        .await
        .map(|(outcome, rows, _)| (outcome, rows))
}

/// `merge_full` with `row_group` rows a row group (the default when
/// `None`); also returns the file's row group count.
async fn merge_full_grouped<B: IntoTestBatch + Send + 'static>(
    left_batches: Vec<B>,
    right_batches: Vec<B>,
    row_group: Option<usize>,
) -> Result<(DiffMergeOutcome, Vec<Row>, usize), String> {
    let (ltx, lrx) = tokio::sync::mpsc::channel::<Batch>(8);
    let (rtx, rrx) = tokio::sync::mpsc::channel::<Batch>(8);
    tokio::spawn(async move {
        for batch in left_batches {
            if ltx.send(batch.into_batch()).await.is_err() {
                return;
            }
        }
    });
    tokio::spawn(async move {
        for batch in right_batches {
            if rtx.send(batch.into_batch()).await.is_err() {
                return;
            }
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let parquet_path = dir.path().join("diff.parquet");
    let file = tokio::fs::File::create(&parquet_path).await.unwrap();
    let writer = tokio::io::BufWriter::new(file);
    let mut parquet = match row_group {
        Some(rows) => AsyncParquetOutput::with_settings(writer, Layout::Diff, rows, "zstd", 1),
        None => default_parquet(writer, Layout::Diff),
    };
    let outcome = run_diff_merge(
        DiffStreamSides::from_receivers(vec![lrx], vec![rrx]),
        Some(&mut parquet),
        || false,
    )
    .await?;
    parquet.close().await.unwrap();

    let std_file = std::fs::File::open(&parquet_path).unwrap();
    let builder =
        parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(std_file).unwrap();
    let row_groups = builder.metadata().num_row_groups();
    let reader = builder.build().unwrap();
    use arrow::array::{Array, FixedSizeBinaryArray, StringArray, UInt16Array, UInt64Array};
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        let col = |name: &str| batch.column_by_name(name).unwrap().clone();
        let strings = |name: &str| {
            let c = col(name);
            let a = c.as_any().downcast_ref::<StringArray>().unwrap().clone();
            (0..a.len())
                .map(|i| (!a.is_null(i)).then(|| a.value(i).to_string()))
                .collect::<Vec<_>>()
        };
        let sizes = |name: &str| {
            let c = col(name);
            let a = c.as_any().downcast_ref::<UInt64Array>().unwrap().clone();
            (0..a.len())
                .map(|i| (!a.is_null(i)).then(|| a.value(i)))
                .collect::<Vec<_>>()
        };
        let etags = |prefix: &str| {
            let md5_c = col(&format!("{prefix}etag_md5"));
            let md5 = md5_c
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .unwrap();
            let parts_c = col(&format!("{prefix}etag_parts"));
            let parts = parts_c.as_any().downcast_ref::<UInt16Array>().unwrap();
            let other_c = col(&format!("{prefix}etag_other"));
            let other = other_c.as_any().downcast_ref::<StringArray>().unwrap();
            (0..batch.num_rows())
                .map(|i| {
                    if !other.is_null(i) {
                        Some(other.value(i).to_string())
                    } else if !md5.is_null(i) {
                        let hex_md5 = hex::encode(md5.value(i));
                        let p = if parts.is_null(i) { 0 } else { parts.value(i) };
                        if p > 0 {
                            Some(format!("{hex_md5}-{p}"))
                        } else {
                            Some(hex_md5)
                        }
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>()
        };
        let (keys, statuses) = (strings("key"), strings("status"));
        let (left_size, right_size) = (sizes("left_size"), sizes("right_size"));
        let (left_etag, right_etag) = (etags("left_"), etags("right_"));
        for i in 0..batch.num_rows() {
            rows.push(Row {
                key: keys[i].clone().unwrap(),
                status: statuses[i].clone().unwrap(),
                left_size: left_size[i],
                right_size: right_size[i],
                left_etag: left_etag[i].clone(),
                right_etag: right_etag[i].clone(),
            });
        }
    }
    // The file itself must be in merged key order (not re-sorted here): readers
    // merge-join it and prune on the Key column's statistics.
    assert!(
        rows.windows(2).all(|w| w[0].key <= w[1].key),
        "diff Parquet rows are not in key order: {:?}",
        rows
    );
    Ok((outcome, rows, row_groups))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_diff_row_groups_encoded_in_parallel_stay_in_key_order() {
    // 50,000 differing rows in row groups of 1,000: dozens encoded at once,
    // appended in key order, every value with its own row.
    let n = 50_000u64;
    let left: Vec<Batch> = (0..n)
        .collect::<Vec<_>>()
        .chunks(1000)
        .map(|c| {
            c.iter()
                .map(|&i| left_obj(&format!("k{i:06}"), i, [1; 16]))
                .collect()
        })
        .collect();
    let right: Vec<Batch> = (0..n)
        .filter(|i| i % 2 == 0)
        .collect::<Vec<_>>()
        .chunks(1000)
        .map(|c| {
            c.iter()
                .map(|&i| right_obj(&format!("k{i:06}"), i + 1, [2; 16]))
                .collect()
        })
        .collect();
    let (outcome, rows, row_groups) = merge_full_grouped(left, right, Some(1000)).await.unwrap();
    assert_eq!(outcome.rows, n as usize);
    assert_eq!(rows.len(), n as usize);
    assert_eq!(row_groups, 50);
    for (i, row) in rows.iter().enumerate() {
        let i = i as u64;
        assert_eq!(row.key, format!("k{i:06}"));
        assert_eq!(row.left_size, Some(i));
        if i.is_multiple_of(2) {
            assert_eq!(
                (row.status.as_str(), row.right_size),
                ("changed", Some(i + 1))
            );
        } else {
            assert_eq!((row.status.as_str(), row.right_size), ("left_only", None));
        }
    }
}

#[tokio::test]
async fn test_merge_classifies_all_diff_flags() {
    let left = vec![vec![
        left_obj("a/equal.txt", 100, [1; 16]),
        left_obj("a/left_only.txt", 100, [2; 16]),
        left_obj("b/changed_etag.txt", 100, [3; 16]),
        left_obj("b/changed_size.txt", 100, [4; 16]),
    ]];
    let right = vec![vec![
        right_obj("a/equal.txt", 100, [1; 16]),
        right_obj("b/changed_etag.txt", 100, [9; 16]),
        right_obj("b/changed_size.txt", 222, [4; 16]),
        right_obj("c/right_only.txt", 100, [5; 16]),
    ]];

    let (outcome, rows) = merge(left, right).await.unwrap();
    assert_eq!(outcome.equal, 1);
    assert_eq!(outcome.plus, 1);
    assert_eq!(outcome.minus, 1);
    assert_eq!(outcome.astrisk, 2);
    assert_eq!(outcome.rows, 4, "equal keys are counted, not written");
    assert_eq!(outcome.received_objects, 8);
    assert_eq!(outcome.prefix_stats.len(), 3);

    let s = |k: &str, f: &str| (k.to_string(), f.to_string());
    assert_eq!(
        rows,
        vec![
            s("a/left_only.txt", "left_only"),
            s("b/changed_etag.txt", "changed"),
            s("b/changed_size.txt", "changed"),
            s("c/right_only.txt", "right_only"),
        ]
    );
}

#[tokio::test]
async fn test_merge_unavailable_etag_is_astrisk() {
    // All-zero ETags cannot verify equality even when sizes match.
    let left = vec![vec![left_obj("k.txt", 100, [0; 16])]];
    let right = vec![vec![right_obj("k.txt", 100, [0; 16])]];
    let (outcome, rows) = merge(left, right).await.unwrap();
    assert_eq!(outcome.astrisk, 1);
    assert_eq!(rows, vec![("k.txt".to_string(), "changed".to_string())]);
}

#[tokio::test]
async fn test_merge_handles_uneven_batches_and_one_empty_side() {
    // Keys split across many small batches on one side, none on the other.
    let left = vec![
        vec![left_obj("a", 1, [1; 16])],
        vec![left_obj("b", 1, [1; 16]), left_obj("c", 1, [1; 16])],
        vec![left_obj("d", 1, [1; 16])],
    ];
    let (outcome, rows) = merge(left, vec![]).await.unwrap();
    assert_eq!(outcome.plus, 4);
    assert_eq!(outcome.rows, 4);
    assert!(rows.iter().all(|(_, status)| status == "left_only"));
}

#[tokio::test]
async fn test_merge_empty_both_sides() {
    let (outcome, rows) = merge::<Batch>(vec![], vec![]).await.unwrap();
    assert_eq!(outcome.rows, 0);
    assert!(rows.is_empty());
}

#[tokio::test]
async fn test_merge_rejects_out_of_order_side() {
    let left = vec![vec![
        left_obj("b.txt", 1, [1; 16]),
        left_obj("a.txt", 1, [1; 16]),
    ]];
    let err = merge(left, vec![]).await.unwrap_err();
    assert!(err.contains("out of order"), "{}", err);
}

#[tokio::test]
async fn test_merge_same_side_duplicate_keeps_latest() {
    let left = vec![vec![
        left_obj("dup.txt", 1, [1; 16]),
        left_obj("dup.txt", 2, [2; 16]),
    ]];
    let right = vec![vec![right_obj("dup.txt", 2, [2; 16])]];
    let (outcome, rows) = merge(left, right).await.unwrap();
    assert_eq!(outcome.equal, 1, "latest duplicate entry should win");
    assert!(rows.is_empty(), "equal keys are not written");
}

#[tokio::test]
async fn test_merge_cross_batch_duplicate_keeps_latest_deterministically() {
    // Same duplicate key split across a pagination batch boundary must behave
    // identically to an intra-batch duplicate: latest entry wins.
    let left = vec![
        vec![
            left_obj("a.txt", 10, [10; 16]),
            left_obj("dup.txt", 1, [1; 16]),
        ],
        vec![
            left_obj("dup.txt", 2, [2; 16]),
            left_obj("z.txt", 30, [30; 16]),
        ],
    ];
    let right = vec![vec![
        right_obj("a.txt", 10, [10; 16]),
        right_obj("dup.txt", 2, [2; 16]),
        right_obj("z.txt", 30, [30; 16]),
    ]];
    let (outcome, rows) = merge(left, right).await.unwrap();
    assert_eq!(
        outcome.equal, 3,
        "cross-batch duplicate must keep latest entry"
    );
    assert_eq!(outcome.astrisk, 0);
    assert!(rows.is_empty());

    // Also test triple duplicate spanning 3 single-row batches.
    let left_triple = vec![
        vec![left_obj("dup.txt", 1, [1; 16])],
        vec![left_obj("dup.txt", 2, [2; 16])],
        vec![left_obj("dup.txt", 3, [3; 16])],
    ];
    let right_triple = vec![vec![right_obj("dup.txt", 3, [3; 16])]];
    let (outcome2, rows2) = merge(left_triple, right_triple).await.unwrap();
    assert_eq!(outcome2.equal, 1);
    assert!(rows2.is_empty());
}

/// Guards the parallel-diff completion contract: the merge consumes each
/// side's per-segment receivers strictly in index order while producers fill
/// them concurrently under bounded backpressure. With many segments, small
/// channels, and more batches per segment than their capacity, higher-index
/// producers block on `send` while the merge is still draining lower-index
/// segments. Because segments are emitted and consumed in the same index
/// order, this never deadlocks — this test pins that invariant on a
/// single-threaded runtime (the strictest scheduler) with a hard timeout so a
/// regression fails loudly instead of hanging.
#[tokio::test]
async fn test_merge_many_parallel_segments_does_not_deadlock() {
    // Small, so that producers block.
    const CHANNEL_CAP: usize = 2;
    const SEGMENTS: usize = 40;
    const KEYS_PER_SEGMENT: usize = 12;
    const BATCH: usize = 2; // 6 batches/segment > channel cap, so senders block

    // Build one side as per-segment channels filled by concurrent producers.
    // Keys are globally ascending (zero-padded, ascending segment index), as
    // the merge's cross-segment ordering guard requires.
    fn build_side(is_left: bool) -> Vec<tokio::sync::mpsc::Receiver<Batch>> {
        let mut receivers = Vec::with_capacity(SEGMENTS);
        for seg in 0..SEGMENTS {
            let (tx, rx) = tokio::sync::mpsc::channel::<Batch>(CHANNEL_CAP);
            receivers.push(rx);
            tokio::spawn(async move {
                let mut batch = Batch::new();
                for k in 0..KEYS_PER_SEGMENT {
                    let key = format!("seg-{:03}/key-{:03}", seg, k);
                    let obj = if is_left {
                        left_obj(&key, 100, [7; 16])
                    } else {
                        right_obj(&key, 100, [7; 16])
                    };
                    batch.push_columns_with_md5(
                        &obj.key,
                        obj.size,
                        0,
                        obj.etag,
                        0,
                        obj.etag != [0; 16],
                        0,
                        0,
                        None,
                        None,
                    );
                    if batch.len() == BATCH && tx.send(std::mem::take(&mut batch)).await.is_err() {
                        return;
                    }
                }
                if !batch.is_empty() {
                    let _ = tx.send(batch).await;
                }
            });
        }
        receivers
    }

    let left = build_side(true);
    let right = build_side(false);

    let dir = tempfile::tempdir().unwrap();
    let parquet_path = dir.path().join("diff.parquet");
    let file = tokio::fs::File::create(&parquet_path).await.unwrap();
    let writer = tokio::io::BufWriter::new(file);
    let mut parquet = default_parquet(writer, Layout::Diff);

    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        run_diff_merge(
            DiffStreamSides::from_receivers(left, right),
            Some(&mut parquet),
            || false,
        ),
    )
    .await
    .expect("diff merge over many parallel segments must not hang")
    .expect("diff merge should succeed");
    parquet.close().await.unwrap();

    let total = SEGMENTS * KEYS_PER_SEGMENT;
    assert_eq!(outcome.rows, 0, "identical sides write no rows");
    assert_eq!(
        outcome.equal, total,
        "identical sides should classify every key equal"
    );
    assert_eq!(outcome.received_objects, total * 2);
    assert_eq!(
        outcome.prefix_stats.len(),
        0,
        "prefix stats cover differing keys"
    );
}

/// A side's page budget: every segment of both sides lists at once, far
/// more of them than the budget has pages, and each takes a page before
/// each batch as the listing does. The merge gives pages back as it reads
/// and never waits on a segment that cannot get one (the one it reads always
/// can), so the merge finishes, whatever order the producers run in.
#[tokio::test]
async fn test_merge_under_a_tight_page_budget_does_not_deadlock() {
    use crate::segment_order::{NEAR_SEGMENTS, SegmentOrder};
    use std::sync::Arc;

    const SEGMENTS: usize = NEAR_SEGMENTS * 2 + 8;
    const BATCHES: usize = 5;
    const BUDGET: usize = 4;

    fn build_side(is_left: bool) -> Arc<SegmentOrder> {
        let order = Arc::new(SegmentOrder::new(SEGMENTS).with_page_budget(BUDGET));
        // Highest first, so the segments the merge reads last ask first.
        for seg in (0..SEGMENTS).rev() {
            let tx = order.take_sender(seg).unwrap();
            let order = Arc::clone(&order);
            tokio::spawn(async move {
                for b in 0..BATCHES {
                    let key = format!("seg-{:03}/key-{:03}", seg, b);
                    order.acquire_with_bytes(seg, &key, 0, |_| {}).await.sent();
                    let obj = if is_left {
                        left_obj(&key, 100, [7; 16])
                    } else {
                        right_obj(&key, 100, [7; 16])
                    };
                    if tx.send(page_of(vec![obj])).is_err() {
                        return;
                    }
                }
                order.seal(seg);
            });
        }
        order
    }

    let sides = DiffStreamSides {
        left: build_side(true).into(),
        right: build_side(false).into(),
        left_prefix: String::new(),
        right_prefix: String::new(),
    };
    let dir = tempfile::tempdir().unwrap();
    let file = tokio::fs::File::create(dir.path().join("diff.parquet"))
        .await
        .unwrap();
    let mut parquet = default_parquet(tokio::io::BufWriter::new(file), Layout::Diff);
    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        run_diff_merge(sides, Some(&mut parquet), || false),
    )
    .await
    .expect("a diff merge under a page budget must not hang")
    .expect("diff merge should succeed");
    parquet.close().await.unwrap();
    assert_eq!(outcome.equal, SEGMENTS * BATCHES);
}

#[tokio::test]
async fn test_diff_rows_carry_both_sides() {
    let left = vec![vec![left_obj("a", 1, [1; 16]), left_obj("b", 5, [2; 16])]];
    let right = vec![vec![right_obj("b", 7, [3; 16]), right_obj("c", 9, [4; 16])]];
    let (_, rows) = merge_full(left, right).await.unwrap();
    let hex = |b: u8| Some(format!("{:02x}", b).repeat(16));
    assert_eq!(
        rows,
        vec![
            Row {
                key: "a".into(),
                status: "left_only".into(),
                left_size: Some(1),
                right_size: None,
                left_etag: hex(1),
                right_etag: None,
            },
            Row {
                key: "b".into(),
                status: "changed".into(),
                left_size: Some(5),
                right_size: Some(7),
                left_etag: hex(2),
                right_etag: hex(3),
            },
            Row {
                key: "c".into(),
                status: "right_only".into(),
                left_size: None,
                right_size: Some(9),
                left_etag: None,
                right_etag: hex(4),
            },
        ]
    );
}

#[tokio::test]
async fn test_merge_without_output_only_counts() {
    let (ltx, lrx) = tokio::sync::mpsc::channel::<Batch>(8);
    let (rtx, rrx) = tokio::sync::mpsc::channel::<Batch>(8);
    ltx.send(vec![left_obj("a", 1, [1; 16]), left_obj("b", 1, [1; 16])].into())
        .await
        .unwrap();
    rtx.send(vec![right_obj("b", 1, [1; 16])].into())
        .await
        .unwrap();
    drop((ltx, rtx));
    let outcome = run_diff_merge::<tokio::io::Sink>(
        DiffStreamSides::from_receivers(vec![lrx], vec![rrx]),
        None,
        || false,
    )
    .await
    .unwrap();
    assert_eq!((outcome.plus, outcome.equal, outcome.rows), (1, 1, 1));
}

// ── Quit-path drain (interrupt + --resume data-loss guard) ─────────────
//
// On Ctrl-C the streaming list data-map finalizes via its quit branch. Any
// batches already buffered in the channel at that moment can belong to
// segments the final checkpoint save records as completed — dropping them
// would make a later --resume skip those segments forever, silently losing
// objects from the combined output. The quit branch must drain the buffered
// batches before finalizing.
#[tokio::test]
async fn test_list_streaming_quit_drains_buffered_batches() {
    use crate::config::OutputConfig;
    use crate::core::{DataMapContext, GlobalState, S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE};
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    let quit = Arc::new(AtomicBool::new(false));
    // tasks_count = 1: only the data-map task participates in the barrier.
    let g_state = GlobalState::new(quit);
    // Keep the list task "running" so the data map takes the quit branch,
    // not the all-tasks-done branch (which already drains).
    g_state.list_task_start(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE);

    let (tx, rx) = tokio::sync::mpsc::channel(64);
    let mut expected: Vec<String> = Vec::new();
    for batch_index in 0..3 {
        let mut batch = Batch::with_capacity(4, 96);
        for k in 0..4 {
            let key = format!("p/batch-{}-key-{}", batch_index, k);
            expected.push(key.clone());
            batch.push_columns_with_md5(&key, 1, 0, [1; 16], 0, true, 0, 0, None, None);
        }
        tx.send(batch).await.unwrap();
    }
    // Quit is already set when the task starts: it processes the first
    // received batch, observes quit, and must drain the two still-buffered
    // batches before finalizing.
    g_state.quit();

    let dir = tempfile::tempdir().unwrap();
    let ctx = DataMapContext::new(rx, g_state.clone());
    crate::data_map::data_map_task_list_streaming_with_wal(
        ctx,
        crate::s3_output::PartSink::Dir {
            dir: dir.path().to_path_buf(),
            run_tag: "testtag1".to_string(),
        },
        0,
        OutputConfig::default(),
        None,
    )
    .await;
    drop(tx);
    let parquet_path = crate::data_map::tmp_part_path(dir.path(), "testtag1", 0);

    let std_file = std::fs::File::open(&parquet_path).unwrap();
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(std_file)
        .unwrap()
        .build()
        .unwrap();
    let mut keys = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            keys.push(column.value(i).to_string());
        }
    }
    keys.sort();
    expected.sort();
    assert_eq!(
        keys, expected,
        "buffered batches must be drained on quit, not dropped"
    );
}

// ── Writer failure aborts the merge promptly ────────────────────────────
//
// The pipelined merge only touches the writer channel when a flushed batch
// is sent (every DIFF_SINK_FLUSH_ROWS rows per flag). After a Parquet write
// error the writer loop drops its receiver; the merge must notice per
// iteration and stop consuming the side streams — not one full flush window
// later (or never, when a diff filter ignores every remaining pair).
#[tokio::test]
async fn test_merge_stops_consuming_input_after_writer_failure() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FailingWriter;
    impl crate::parquet_output::AsyncByteSink for FailingWriter {
        fn write(
            &mut self,
            _bs: bytes::Bytes,
        ) -> futures_util::future::BoxFuture<'_, Result<(), String>> {
            Box::pin(std::future::ready(
                Err("injected write failure".to_string()),
            ))
        }
        fn complete(&mut self) -> futures_util::future::BoxFuture<'_, Result<(), String>> {
            Box::pin(std::future::ready(
                Err("injected write failure".to_string()),
            ))
        }
    }

    const BATCHES: usize = 400;
    const ROWS_PER_BATCH: usize = 100;

    let (tx, rx) = tokio::sync::mpsc::channel::<Batch>(4);
    let sent = Arc::new(AtomicUsize::new(0));
    let producer_sent = Arc::clone(&sent);
    let producer = tokio::spawn(async move {
        for i in 0..BATCHES {
            let batch: Batch = (0..ROWS_PER_BATCH)
                .map(|k| left_obj(&format!("k{:06}", i * ROWS_PER_BATCH + k), 1, [1; 16]))
                .collect();
            if tx.send(batch).await.is_err() {
                return;
            }
            producer_sent.fetch_add(1, Ordering::SeqCst);
        }
    });

    // A row group smaller than the sink's flush size (8192) forces the
    // arrow writer to hit the failing sink on the first flushed batch
    // instead of buffering it in memory.
    let mut parquet =
        AsyncParquetOutput::with_settings(FailingWriter, Layout::Diff, 512, "uncompressed", 0);
    let err = run_diff_merge(
        DiffStreamSides::from_receivers(vec![rx], vec![]),
        Some(&mut parquet),
        || false,
    )
    .await
    .unwrap_err();
    assert!(err.contains("Parquet write error"), "{}", err);
    let _ = producer.await;

    // The first writer flush happens after 8192 buffered rows (~82 batches
    // of 100). Prompt abort stops input consumption right there; waiting
    // for the next flush to fail its send would consume ~82 more.
    let sent = sent.load(Ordering::SeqCst);
    assert!(
        sent < 140,
        "merge kept consuming after writer failure: {} of {} batches",
        sent,
        BATCHES
    );
}

// ── Aborted run ─────────────────────────────────────────────
//
// A side that dies mid-listing closes its channels, which looks exactly like
// that side having ended: the merge would classify every remaining key of the
// other side as one-sided, producing a structurally valid diff that asserts
// something never observed. The abort signal stops it instead.
#[tokio::test]
async fn test_merge_aborts_when_the_run_is_failing() {
    let (ltx, lrx) = tokio::sync::mpsc::channel(8);
    let (_rtx, rrx) = tokio::sync::mpsc::channel::<Batch>(8);
    // Left has keys; the right side's sender is dropped immediately, the way a
    // fatally failed side closes its channels.
    tokio::spawn(async move {
        let _ = ltx
            .send(
                vec![
                    left_obj("a.txt", 1, [0u8; 16]),
                    left_obj("b.txt", 1, [0u8; 16]),
                ]
                .into(),
            )
            .await;
    });

    let mut parquet = default_parquet(tokio::io::sink(), Layout::Diff);
    let err = run_diff_merge(
        DiffStreamSides::from_receivers(vec![lrx], vec![rrx]),
        Some(&mut parquet),
        || true,
    )
    .await
    .unwrap_err();
    assert!(err.contains("aborted"), "{}", err);
    parquet.close().await.unwrap();
}

#[tokio::test]
async fn test_merge_completes_when_not_aborted() {
    // Same shape, abort predicate false: the right side is genuinely empty, so
    // the left keys are legitimately left-only.
    let (ltx, lrx) = tokio::sync::mpsc::channel::<Batch>(8);
    let (rtx, rrx) = tokio::sync::mpsc::channel::<Batch>(8);
    drop(rtx);
    tokio::spawn(async move {
        let _ = ltx.send(vec![left_obj("a.txt", 1, [0u8; 16])].into()).await;
    });

    let mut parquet = default_parquet(tokio::io::sink(), Layout::Diff);
    let outcome = run_diff_merge(
        DiffStreamSides::from_receivers(vec![lrx], vec![rrx]),
        Some(&mut parquet),
        || false,
    )
    .await
    .unwrap();
    assert_eq!(outcome.plus, 1);
    parquet.close().await.unwrap();
}

// ── Channel close delivers before it reports ────────────────
//
// The listing task returns as soon as its segments have joined, which drops
// the last sender. That is only safe because a closed channel still yields
// everything already buffered before `recv` reports the close — otherwise
// returning promptly would race the data map and drop batches. This pins the
// property the listing shutdown path depends on.
#[tokio::test]
async fn test_dropping_the_sender_delivers_buffered_batches_first() {
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Batch>(64);
    for i in 0..32 {
        tx.send(vec![left_obj(&format!("key-{:03}", i), 1, [0u8; 16])].into())
            .await
            .unwrap();
    }
    // Every send has completed, exactly as it has when a segment task joins.
    drop(tx);

    let mut received = Vec::new();
    while let Some(batch) = rx.recv().await {
        received.extend((0..batch.len()).map(|i| batch.key(i).to_string()));
    }
    assert_eq!(
        received.len(),
        32,
        "buffered batches must survive the close"
    );
    assert_eq!(received.first().unwrap(), "key-000");
    assert_eq!(received.last().unwrap(), "key-031");
    assert!(rx.recv().await.is_none(), "close is reported once drained");
}

#[tokio::test]
async fn test_merge_fails_when_run_aborts_as_the_last_segment_ends() {
    // A side whose last segment fails sets quit and drops its sender, so the
    // stream simply ends. Exhausting both streams must not read as success
    // while the run is aborting.
    let (ltx, lrx) = tokio::sync::mpsc::channel::<Batch>(8);
    let (rtx, rrx) = tokio::sync::mpsc::channel::<Batch>(8);
    ltx.send(vec![left_obj("k1", 1, [1; 16])].into())
        .await
        .unwrap();
    drop(ltx);
    drop(rtx);

    let dir = tempfile::tempdir().unwrap();
    let file = tokio::fs::File::create(dir.path().join("d.parquet"))
        .await
        .unwrap();
    let mut parquet = default_parquet(tokio::io::BufWriter::new(file), Layout::Diff);
    let aborted = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = aborted.clone();
    // The abort lands after the loop's last top-of-iteration check (calls 0
    // and 1), exactly when the failing segment is the last one on its side.
    let seen = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let err = run_diff_merge(
        DiffStreamSides::from_receivers(vec![lrx], vec![rrx]),
        Some(&mut parquet),
        move || {
            let calls = seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if calls >= 2 {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            aborted.load(std::sync::atomic::Ordering::SeqCst)
        },
    )
    .await
    .unwrap_err();
    assert!(err.contains("aborted"), "{}", err);
}

#[tokio::test]
async fn test_compare_modes_size_and_checksum() {
    use crate::core::CompareMode;
    use std::sync::Arc;

    async fn run(options: DiffOptions) -> DiffMergeOutcome {
        let (ltx, lrx) = tokio::sync::mpsc::channel::<Batch>(8);
        let (rtx, rrx) = tokio::sync::mpsc::channel::<Batch>(8);
        ltx.send(
            vec![
                left_obj("a", 5, [1; 16]), // same size, ETag differs
                left_obj("b", 5, [2; 16]), // same size, ETag differs
                left_obj("c", 5, [3; 16]), // size differs
            ]
            .into(),
        )
        .await
        .unwrap();
        rtx.send(
            vec![
                right_obj("a", 5, [9; 16]),
                right_obj("b", 5, [8; 16]),
                right_obj("c", 6, [3; 16]),
            ]
            .into(),
        )
        .await
        .unwrap();
        drop((ltx, rtx));
        run_diff_merge_with::<tokio::io::Sink>(
            DiffStreamSides::from_receivers(vec![lrx], vec![rrx]),
            None,
            options,
            || false,
        )
        .await
        .unwrap()
    }

    let etag = run(DiffOptions::default()).await;
    assert_eq!((etag.astrisk, etag.equal), (3, 0));

    let size = run(DiffOptions {
        compare: CompareMode::Size,
        verifier: None,
        ..DiffOptions::default()
    })
    .await;
    assert_eq!((size.astrisk, size.equal), (1, 2), "only c's size differs");

    // The verifier proves "a" equal, cannot settle "b"; "c" (sizes differ)
    // is never asked about.
    let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
    let log = asked.clone();
    let checksum = run(DiffOptions {
        compare: CompareMode::Checksum,
        verifier: Some(Arc::new(move |key: String| {
            log.lock().unwrap().push(key.clone());
            Box::pin(async move { (key == "a").then_some(true) })
        })),
        ..DiffOptions::default()
    })
    .await;
    assert_eq!((checksum.astrisk, checksum.equal), (2, 1));
    assert_eq!((checksum.verified_equal, checksum.unverified), (1, 1));
    assert_eq!(checksum.rows, 2);
    let mut asked = asked.lock().unwrap().clone();
    asked.sort();
    assert_eq!(asked, vec!["a".to_string(), "b".to_string()]);
}

// ── Checksum verification stops with the writer or the run ──────────────
//
// Verifications run as tasks of their own, up to 1,024 at once. A writer
// that fails, or a run that is stopping, must stop starting them (even one
// already waiting for a slot) and cancel those still out, not leave
// HeadObject requests running or wait for them.

/// `pairs` same-size pairs whose ETags differ, fed to both sides.
fn checksum_pairs(
    pairs: usize,
) -> (
    tokio::sync::mpsc::Receiver<Batch>,
    tokio::sync::mpsc::Receiver<Batch>,
) {
    let (ltx, lrx) = tokio::sync::mpsc::channel(4);
    let (rtx, rrx) = tokio::sync::mpsc::channel(4);
    for (tx, left) in [(ltx, true), (rtx, false)] {
        tokio::spawn(async move {
            for chunk in (0..pairs).collect::<Vec<_>>().chunks(1000) {
                let batch: Batch = chunk
                    .iter()
                    .map(|i| {
                        let key = format!("k{:06}", i);
                        if left {
                            left_obj(&key, 5, [1; 16])
                        } else {
                            right_obj(&key, 5, [2; 16])
                        }
                    })
                    .collect();
                if tx.send(batch).await.is_err() {
                    return;
                }
            }
        });
    }
    (lrx, rrx)
}

/// A verifier whose first `answered` calls say "differs" at once and the
/// rest never answer; counts the calls and the verifications dropped.
fn hanging_verifier(
    answered: usize,
    calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    dropped: std::sync::Arc<std::sync::atomic::AtomicUsize>,
) -> crate::data_map::ChecksumVerifier {
    use std::sync::atomic::Ordering;
    struct Counted(std::sync::Arc<std::sync::atomic::AtomicUsize>);
    impl Drop for Counted {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    std::sync::Arc::new(move |_key: String| {
        let call = calls.fetch_add(1, Ordering::SeqCst);
        let guard = (call >= answered).then(|| Counted(dropped.clone()));
        Box::pin(async move {
            if guard.is_some() {
                std::future::pending::<()>().await;
            }
            drop(guard);
            Some(false)
        })
    })
}

#[tokio::test(start_paused = true)]
async fn test_checksum_verification_stops_when_the_writer_fails() {
    use crate::core::CompareMode;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FailingWriter;
    impl crate::parquet_output::AsyncByteSink for FailingWriter {
        fn write(
            &mut self,
            _bs: bytes::Bytes,
        ) -> futures_util::future::BoxFuture<'_, Result<(), String>> {
            Box::pin(std::future::ready(
                Err("injected write failure".to_string()),
            ))
        }
        fn complete(&mut self) -> futures_util::future::BoxFuture<'_, Result<(), String>> {
            Box::pin(std::future::ready(
                Err("injected write failure".to_string()),
            ))
        }
    }

    // The first batch (1,024 pairs, matching `DIFF_RANGE_FLUSH_ROWS`) is
    // verified at once and its write fails; the second batch's verifications
    // never answer, so its stage waits for a slot (1,024 out) when the writer
    // stops.
    let (calls, dropped) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (lrx, rrx) = checksum_pairs(40_000);
    let mut parquet =
        AsyncParquetOutput::with_settings(FailingWriter, Layout::Diff, 512, "uncompressed", 0);
    let err = tokio::time::timeout(
        std::time::Duration::from_secs(600),
        run_diff_merge_with(
            DiffStreamSides::from_receivers(vec![lrx], vec![rrx]),
            Some(&mut parquet),
            DiffOptions {
                compare: CompareMode::Checksum,
                verifier: Some(hanging_verifier(1024, calls.clone(), dropped.clone())),
                ..DiffOptions::default()
            },
            || false,
        ),
    )
    .await
    .expect("the merge waited for verifications the writer no longer needs")
    .unwrap_err();
    assert!(err.contains("Parquet write error"), "{}", err);
    // Let the cancelled tasks run their drops.
    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    let calls = calls.load(Ordering::SeqCst);
    assert!(
        calls <= 1024 + 1024,
        "verifications kept starting: {}",
        calls
    );
    assert_eq!(
        dropped.load(Ordering::SeqCst),
        calls - 1024,
        "verifications left running"
    );
}

#[tokio::test(start_paused = true)]
async fn test_checksum_verification_stops_when_the_run_aborts() {
    use crate::core::CompareMode;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    // No verification ever answers; the run is told to stop after 10 s.
    let (calls, dropped) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let quit = Arc::new(AtomicBool::new(false));
    let flag = quit.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        flag.store(true, Ordering::SeqCst);
    });
    let (lrx, rrx) = checksum_pairs(40_000);
    let err = tokio::time::timeout(
        std::time::Duration::from_secs(600),
        run_diff_merge_with::<tokio::io::Sink>(
            DiffStreamSides::from_receivers(vec![lrx], vec![rrx]),
            None,
            DiffOptions {
                compare: CompareMode::Checksum,
                verifier: Some(hanging_verifier(0, calls.clone(), dropped.clone())),
                ..DiffOptions::default()
            },
            move || quit.load(Ordering::SeqCst),
        ),
    )
    .await
    .expect("the merge waited for verifications of a stopping run")
    .unwrap_err();
    assert!(err.contains("aborted"), "{}", err);
    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    let calls = calls.load(Ordering::SeqCst);
    assert_eq!(calls, 1024, "every slot taken, none after the abort");
    assert_eq!(
        dropped.load(Ordering::SeqCst),
        calls,
        "verifications left running"
    );
}

// ── Prompt stop on a failed or stalled write ────────────────────────────
//
// A failed write discards the diff: the merge must not be awaited while it
// waits on a slow side (listing tasks keep retrying until the run quits,
// which happens only once the merge returns). A stopping run must not wait
// on a stalled write (an upload that hangs) either.

/// A writer whose writes fail (`Some(..)`) or never complete (`None`).
struct TestWriter(Option<&'static str>);
impl crate::parquet_output::AsyncByteSink for TestWriter {
    fn write(
        &mut self,
        _bs: bytes::Bytes,
    ) -> futures_util::future::BoxFuture<'_, Result<(), String>> {
        match self.0 {
            Some(e) => Box::pin(std::future::ready(Err(e.to_string()))),
            None => Box::pin(std::future::pending()),
        }
    }
    fn complete(&mut self) -> futures_util::future::BoxFuture<'_, Result<(), String>> {
        match self.0 {
            Some(e) => Box::pin(std::future::ready(Err(e.to_string()))),
            None => Box::pin(std::future::pending()),
        }
    }
}

/// `pairs` differing pairs on both sides, after which the left side stays
/// open and silent (a slow or retrying listing). The senders are returned
/// so they stay alive.
fn pairs_then_a_silent_side(
    pairs: usize,
) -> (
    tokio::sync::mpsc::Receiver<Batch>,
    tokio::sync::mpsc::Receiver<Batch>,
    tokio::task::JoinHandle<()>,
) {
    let (ltx, lrx) = tokio::sync::mpsc::channel(4);
    let (rtx, rrx) = tokio::sync::mpsc::channel(4);
    let feeder = tokio::spawn(async move {
        for chunk in (0..pairs).collect::<Vec<_>>().chunks(1000) {
            let make = |left: bool| -> Batch {
                chunk
                    .iter()
                    .map(|i| {
                        let key = format!("k{:06}", i);
                        if left {
                            left_obj(&key, 5, [1; 16])
                        } else {
                            right_obj(&key, 5, [2; 16])
                        }
                    })
                    .collect()
            };
            if ltx.send(make(true)).await.is_err() || rtx.send(make(false)).await.is_err() {
                return;
            }
        }
        // The right side ends; the left side never answers again.
        drop(rtx);
        std::future::pending::<()>().await;
        drop(ltx);
    });
    (lrx, rrx, feeder)
}

#[tokio::test(start_paused = true)]
async fn test_a_failed_write_does_not_wait_for_a_slow_side() {
    use crate::core::CompareMode;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    for verifying in [false, true] {
        let (lrx, rrx, feeder) = pairs_then_a_silent_side(20_000);
        let mut parquet = AsyncParquetOutput::with_settings(
            TestWriter(Some("injected write failure")),
            Layout::Diff,
            512,
            "uncompressed",
            0,
        );
        let options = if verifying {
            let counters = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
            DiffOptions {
                compare: CompareMode::Checksum,
                verifier: Some(hanging_verifier(usize::MAX, counters.0, counters.1)),
                ..DiffOptions::default()
            }
        } else {
            DiffOptions::default()
        };
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(600),
            run_diff_merge_with(
                DiffStreamSides::from_receivers(vec![lrx], vec![rrx]),
                Some(&mut parquet),
                options,
                || false,
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("verifying {verifying}: waited for a discarded merge"))
        .unwrap_err();
        assert!(err.contains("Parquet write error"), "{}", err);
        feeder.abort();
    }
}

#[tokio::test(start_paused = true)]
async fn test_a_stopping_run_does_not_wait_for_a_stalled_write() {
    use crate::core::CompareMode;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    for verifying in [false, true] {
        let (calls, dropped) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let quit = Arc::new(AtomicBool::new(false));
        let flag = quit.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
            flag.store(true, Ordering::SeqCst);
        });
        // Every verification answers at once; every write hangs.
        let (lrx, rrx) = checksum_pairs(40_000);
        let mut parquet = AsyncParquetOutput::with_settings(
            TestWriter(None),
            Layout::Diff,
            512,
            "uncompressed",
            0,
        );
        let options = if verifying {
            DiffOptions {
                compare: CompareMode::Checksum,
                verifier: Some(hanging_verifier(8192, calls.clone(), dropped.clone())),
                ..DiffOptions::default()
            }
        } else {
            DiffOptions::default()
        };
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(600),
            run_diff_merge_with(
                DiffStreamSides::from_receivers(vec![lrx], vec![rrx]),
                Some(&mut parquet),
                options,
                move || quit.load(Ordering::SeqCst),
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("verifying {verifying}: waited for a stalled write"))
        .unwrap_err();
        assert!(err.contains("aborted"), "{}", err);
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        let calls = calls.load(Ordering::SeqCst);
        assert_eq!(
            dropped.load(Ordering::SeqCst),
            calls.saturating_sub(8192),
            "verifying {verifying}: verifications left running"
        );
    }
}
