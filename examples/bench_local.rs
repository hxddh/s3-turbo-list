//! Output-pipeline & hot-path benchmark: synthetic objects through the
//! production data map (Parquet dataset or NDJSON), diff merge (aligned,
//! unaligned deep-prefix, random-key, parallel heavy), or streaming XML v2
//! parser, without contacting S3.
//!
//! ```text
//! cargo run --release --example bench_local -- [SCENARIO] [OBJECTS] [BATCH]
//! ```
//!
//! Scenarios:
//! - `parquet` (default): local dir Parquet v2 dataset (synthetic sequential MD5)
//! - `parquet-high-entropy`: local dir Parquet v2 dataset (high-entropy random 16B MD5)
//! - `ndjson`: local file NDJSON via `data_map_task_list_blocking_writer`
//! - `ndjson-async`: local file NDJSON via legacy `BufWriter<tokio::fs::File>`
//! - `diff`: aligned 1% changed diff merge to Parquet
//! - `diff-unaligned`: deep 100B Hive-path diff with 1 inserted key breaking page alignment
//! - `diff-random`: short random 16B hex-key unaligned diff (0-byte LCP worst case)
//! - `diff-heavy`: 8-range parallel 50%-changed diff merge to Parquet
//! - `xml-v2`: streaming `ListV2StreamParser` (full columns, 16 KiB TCP chunks)
//! - `xml-v2-summary`: streaming `ListV2StreamParser` (summary mode, 16 KiB TCP chunks)
//!
//! Prints one JSON line: scenario, objects, elapsed seconds, objects/sec,
//! output bytes, and `peak_rss_kib` (Linux `VmHWM`).

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use s3tl::config::OutputConfig;
use s3tl::core::{self, ObjectPage, ObjectProps};
use s3tl::data_map;
use s3tl::s3::xml::ListV2StreamParser;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

/// Matches `LOCAL_WRITER_BUF_BYTES` in `src/s3_output.rs`.
const WRITER_BUF_BYTES: usize = 8 * 1024 * 1024;

type Batch = ObjectPage;

#[inline]
fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

#[inline]
fn make_props(index: usize, dir: u8, variant: u8, high_entropy: bool) -> ObjectProps {
    let mut etag = if high_entropy {
        let mut out = [0u8; 16];
        let a = splitmix64((index as u64).wrapping_mul(2) ^ (variant as u64));
        let b = splitmix64((index as u64).wrapping_mul(2).wrapping_add(1) ^ (variant as u64));
        out[..8].copy_from_slice(&a.to_le_bytes());
        out[8..].copy_from_slice(&b.to_le_bytes());
        out
    } else {
        let mut out = [variant; 16];
        out[..8].copy_from_slice(&(index as u64).to_le_bytes());
        out
    };
    if high_entropy && variant != 0 {
        etag[0] ^= variant;
    }
    let mut props = ObjectProps::new_open(dir, 1024 + (index % 4096) as u64, etag);
    props.set_last_modified_millis(1_767_225_600_000 + index as u64);
    props.set_storage_class("STANDARD");
    props
}

fn batches(
    objects: usize,
    batch: usize,
    dir: u8,
    changed_every: usize,
    high_entropy: bool,
) -> Vec<Batch> {
    let batch = batch.max(1);
    let mut out = Vec::with_capacity(objects.div_ceil(batch));
    let mut page = ObjectPage::with_capacity(batch.min(objects), batch.min(objects) * 36);
    let mut key_buf = String::with_capacity(48);
    // `prefix-{p:04}/object-{i:012}.dat` with `p = i % 512` is strictly sorted
    // when iterating `p` in `0..512` and `i = p, p + 512, ... < objects`,
    // avoiding a 1M-String sort vector.
    for p in 0..512usize {
        let mut i = p;
        while i < objects {
            key_buf.clear();
            let _ = write!(&mut key_buf, "prefix-{p:04}/object-{i:012}.dat");
            let variant = u8::from(changed_every > 0 && i % changed_every == 0);
            page.push(&key_buf, make_props(i, dir, variant, high_entropy));
            if page.len() == batch {
                out.push(page);
                page = ObjectPage::with_capacity(batch, batch * 36);
            }
            i += 512;
        }
    }
    if !page.is_empty() {
        out.push(page);
    }
    out
}

/// Deep 100-byte Hive-path batches, optionally shifting alignment by inserting
/// 1 extra key at the very start of the right stream (so aligned page `memcmp`
/// misses on 100% of pages and tests LCP prefix skipping).
fn deep_hive_batches(
    objects: usize,
    batch: usize,
    dir: u8,
    changed_every: usize,
    insert_leading_key: bool,
) -> Vec<Batch> {
    let batch = batch.max(1);
    let total = objects + usize::from(insert_leading_key);
    let mut out = Vec::with_capacity(total.div_ceil(batch));
    let mut page = ObjectPage::with_capacity(batch.min(total), batch.min(total) * 112);
    let mut key_buf = String::with_capacity(128);
    let push_row = |key: &str, idx: usize, out: &mut Vec<Batch>, page: &mut ObjectPage| {
        let variant =
            u8::from(idx != usize::MAX && changed_every > 0 && idx.is_multiple_of(changed_every));
        let mut etag = [variant; 16];
        etag[..8].copy_from_slice(&(idx as u64).to_le_bytes());
        let mut props = ObjectProps::new_open(dir, 1024 + (idx.wrapping_rem(4096)) as u64, etag);
        props.set_last_modified_millis(1_767_225_600_000 + (idx as u64 & 0xffff));
        props.set_storage_class("STANDARD");
        page.push(key, props);
        if page.len() == batch {
            out.push(std::mem::replace(
                page,
                ObjectPage::with_capacity(batch, batch * 112),
            ));
        }
    };
    if insert_leading_key {
        push_row(
            "warehouse/analytics/prod/region=us-east-1/service=payments/dt=2026-12-01/hr=00/0000-extra-inserted.parquet",
            usize::MAX,
            &mut out,
            &mut page,
        );
    }
    let per_hour = (objects / 64).max(1);
    for i in 0..objects {
        let bucket = (i / per_hour).min(63);
        let day = 1 + (bucket / 24);
        let hr = bucket % 24;
        key_buf.clear();
        let _ = write!(
            &mut key_buf,
            "warehouse/analytics/prod/region=us-east-1/service=payments/dt=2026-12-{day:02}/hr={hr:02}/part-{i:010}.parquet"
        );
        push_row(&key_buf, i, &mut out, &mut page);
    }
    if !page.is_empty() {
        out.push(page);
    }
    out
}

/// Short 16-byte random hex-key batches (0-byte LCP across pages), shifted by
/// 1 leading key on the right side to benchmark worst-case unaligned diff.
fn random_hex_batches(
    objects: usize,
    batch: usize,
    dir: u8,
    changed_every: usize,
    insert_leading_key: bool,
) -> Vec<Batch> {
    let batch = batch.max(1);
    let mut vals: Vec<u64> = (0..objects).map(|i| splitmix64(i as u64 + 1)).collect();
    vals.sort_unstable();
    vals.dedup();
    let total = vals.len() + usize::from(insert_leading_key);
    let mut out = Vec::with_capacity(total.div_ceil(batch));
    let mut page = ObjectPage::with_capacity(batch.min(total), batch.min(total) * 16);
    let mut key_buf = String::with_capacity(16);
    let mut idx = 0usize;
    let push_row = |key: &str, idx: &mut usize, out: &mut Vec<Batch>, page: &mut ObjectPage| {
        let cur = *idx;
        *idx += 1;
        let variant = u8::from(changed_every > 0 && cur.is_multiple_of(changed_every));
        let mut etag = [variant; 16];
        etag[..8].copy_from_slice(&(cur as u64).to_le_bytes());
        let mut props = ObjectProps::new_open(dir, 1024, etag);
        props.set_last_modified_millis(1_767_225_600_000);
        props.set_storage_class("STANDARD");
        page.push(key, props);
        if page.len() == batch {
            out.push(std::mem::replace(
                page,
                ObjectPage::with_capacity(batch, batch * 16),
            ));
        }
    };
    if insert_leading_key {
        push_row("0000000000000000", &mut idx, &mut out, &mut page);
    }
    for v in vals {
        key_buf.clear();
        let _ = write!(&mut key_buf, "{v:016x}");
        push_row(&key_buf, &mut idx, &mut out, &mut page);
    }
    if !page.is_empty() {
        out.push(page);
    }
    out
}

/// Build one realistic `batch`-key ListObjectsV2 XML page (~260 KiB for 1,000 keys).
fn build_xml_v2_page(rows: usize) -> Vec<u8> {
    let mut xml = String::with_capacity(rows * 270 + 512);
    xml.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
    xml.push_str("<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">");
    xml.push_str("<Name>bench-bucket</Name><Prefix>warehouse/</Prefix><KeyCount>");
    xml.push_str(&rows.to_string());
    xml.push_str("</KeyCount><MaxKeys>");
    xml.push_str(&rows.to_string());
    xml.push_str("</MaxKeys><IsTruncated>true</IsTruncated><NextContinuationToken>tok-next-page</NextContinuationToken>");
    for i in 0..rows {
        let h1 = splitmix64(i as u64);
        let h2 = splitmix64(i as u64 + 1_000_000);
        xml.push_str("<Contents><Key>warehouse/analytics/prod/dt=2026-12-16/hr=00/part-");
        xml.push_str(&format!("{i:08}"));
        xml.push_str(
            ".parquet</Key><LastModified>2026-12-16T08:15:30.123Z</LastModified><ETag>&quot;",
        );
        xml.push_str(&format!("{h1:016x}{h2:016x}"));
        xml.push_str("&quot;</ETag><Size>");
        xml.push_str(&(4096 + (i % 65536)).to_string());
        xml.push_str("</Size><StorageClass>STANDARD</StorageClass></Contents>");
    }
    xml.push_str("</ListBucketResult>");
    xml.into_bytes()
}

fn dir_bytes(dir: &std::path::Path) -> u64 {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| e.metadata().ok())
        .map(|m| m.len())
        .sum()
}

fn peak_rss_kib() -> u64 {
    #[cfg(target_os = "linux")]
    {
        if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
            for line in status.lines() {
                if let Some(rest) = line.strip_prefix("VmHWM:")
                    && let Some(num) = rest.split_whitespace().next()
                    && let Ok(v) = num.parse::<u64>()
                {
                    return v;
                }
            }
        }
        0
    }
    #[cfg(not(target_os = "linux"))]
    {
        0
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let scenario = args
        .first()
        .map(String::as_str)
        .unwrap_or("parquet")
        .to_string();
    let objects: usize = args
        .get(1)
        .and_then(|v| v.parse().ok())
        .unwrap_or(1_000_000);
    let batch: usize = args.get(2).and_then(|v| v.parse().ok()).unwrap_or(1000);
    let out = tempfile::tempdir().expect("temp dir");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime");

    if scenario == "xml-v2" || scenario == "xml-v2-summary" {
        let summary = scenario == "xml-v2-summary";
        let page_xml = build_xml_v2_page(batch);
        let pages = objects.div_ceil(batch).max(1);
        let started = Instant::now();
        let mut parsed_rows = 0usize;
        let mut parsed_bytes = 0u64;
        for _ in 0..pages {
            let mut parser = ListV2StreamParser::new(summary, Some(batch as i32));
            for chunk in page_xml.chunks(16 * 1024) {
                parser.feed(chunk).unwrap();
            }
            let page = parser.finish().unwrap();
            parsed_rows += page.objects.len();
            parsed_bytes += page_xml.len() as u64;
        }
        let elapsed = started.elapsed().as_secs_f64();
        println!(
            "{}",
            serde_json::json!({
                "scenario": scenario,
                "objects": parsed_rows,
                "elapsed_secs": (elapsed * 1000.0).round() / 1000.0,
                "objects_per_sec": (parsed_rows as f64 / elapsed).round(),
                "output_bytes": parsed_bytes,
                "peak_rss_kib": peak_rss_kib(),
            })
        );
        return;
    }

    // Inputs are generated before the clock starts.
    let (input, left, right) = match scenario.as_str() {
        "parquet-high-entropy" => (
            batches(
                objects,
                batch,
                core::S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE,
                0,
                true,
            ),
            Vec::new(),
            Vec::new(),
        ),
        "diff" => (
            Vec::new(),
            batches(
                objects,
                batch,
                core::S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE,
                0,
                false,
            ),
            batches(
                objects,
                batch,
                core::S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE,
                100,
                false,
            ),
        ),
        "diff-unaligned" => (
            Vec::new(),
            deep_hive_batches(
                objects,
                batch,
                core::S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE,
                0,
                false,
            ),
            deep_hive_batches(
                objects,
                batch,
                core::S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE,
                100,
                true,
            ),
        ),
        "diff-random" => (
            Vec::new(),
            random_hex_batches(
                objects,
                batch,
                core::S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE,
                0,
                false,
            ),
            random_hex_batches(
                objects,
                batch,
                core::S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE,
                100,
                true,
            ),
        ),
        "diff-heavy" => (
            Vec::new(),
            batches(
                objects,
                batch,
                core::S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE,
                0,
                false,
            ),
            batches(
                objects,
                batch,
                core::S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE,
                2,
                false,
            ),
        ),
        _ => (
            batches(
                objects,
                batch,
                core::S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE,
                0,
                false,
            ),
            Vec::new(),
            Vec::new(),
        ),
    };
    let started = Instant::now();
    let bytes = rt.block_on(async {
        match scenario.as_str() {
            "parquet" | "parquet-high-entropy" | "ndjson" | "ndjson-async" => {
                let g_state = core::GlobalState::new(Arc::new(AtomicBool::new(false)));
                let (tx, rx) = tokio::sync::mpsc::channel::<Batch>(64);
                let ctx = core::DataMapContext::new(rx, g_state.clone());
                let path = out.path().to_path_buf();
                let mode = scenario.clone();
                let writer = tokio::spawn(async move {
                    if mode == "ndjson" {
                        let file = std::fs::File::create(path.join("rows.ndjson")).unwrap();
                        data_map::data_map_task_list_blocking_writer(ctx, file).await;
                    } else if mode == "ndjson-async" {
                        let file = tokio::fs::File::create(path.join("rows.ndjson"))
                            .await
                            .unwrap();
                        data_map::data_map_task_list_text_writer(
                            ctx,
                            tokio::io::BufWriter::with_capacity(WRITER_BUF_BYTES, file),
                        )
                        .await;
                    } else {
                        data_map::data_map_task_list_streaming(
                            ctx,
                            s3tl::s3_output::PartSink::Dir(path),
                            0,
                            OutputConfig::default(),
                        )
                        .await;
                    }
                });
                g_state.list_task_start(core::S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE);
                for b in input {
                    tx.send(b).await.unwrap();
                }
                drop(tx);
                g_state.list_task_complete(core::S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE);
                writer.await.unwrap();
                dir_bytes(out.path())
            }
            "diff" | "diff-unaligned" | "diff-random" => {
                let (ltx, lrx) = tokio::sync::mpsc::channel::<Batch>(32);
                let (rtx, rrx) = tokio::sync::mpsc::channel::<Batch>(32);
                tokio::spawn(async move {
                    for b in left {
                        ltx.send(b).await.unwrap();
                    }
                });
                tokio::spawn(async move {
                    for b in right {
                        rtx.send(b).await.unwrap();
                    }
                });
                let file = tokio::fs::File::create(out.path().join("diff.parquet"))
                    .await
                    .unwrap();
                let mut parquet = s3tl::utils::AsyncParquetOutput::new(
                    tokio::io::BufWriter::with_capacity(WRITER_BUF_BYTES, file),
                    s3tl::utils::Layout::Diff,
                );
                let outcome = data_map::run_diff_merge(
                    data_map::DiffStreamSides::from_receivers(vec![lrx], vec![rrx]),
                    Some(&mut parquet),
                    || false,
                )
                .await
                .unwrap();
                parquet.close().await.unwrap();
                if scenario == "diff" {
                    assert_eq!(outcome.astrisk, objects.div_ceil(100));
                } else if scenario == "diff-unaligned" {
                    assert_eq!(outcome.minus, 1);
                    assert_eq!(outcome.astrisk, objects.div_ceil(100));
                } else {
                    assert_eq!(outcome.minus, 1);
                }
                dir_bytes(out.path())
            }
            "diff-heavy" => {
                // Production range-aligned diff path across 8 parallel ranges with 50%
                // changed rows, exercising `RangeOrder`, `merge_range`, `run_diff_ranges`,
                // and `ParallelRowGroups` when changed rows exceed one row group.
                let n_ranges = left.len().clamp(1, 8);
                let order = Arc::new(
                    data_map::RangeOrder::new(n_ranges)
                        .with_page_budget(s3tl::tasks_s3::DIFF_OUTPUT_BUDGET),
                );
                let tally = Arc::new(std::sync::Mutex::new(data_map::DiffTally::default()));

                let chunk_size = left.len().div_ceil(n_ranges).max(1);
                let mut left_iter = left.into_iter();
                let mut right_iter = right.into_iter();
                let mut range_handles = Vec::with_capacity(n_ranges);
                for id in 0..n_ranges {
                    let l_chunk: Vec<Batch> = left_iter.by_ref().take(chunk_size).collect();
                    let r_chunk: Vec<Batch> = right_iter.by_ref().take(chunk_size).collect();
                    let tx = order.take_sender(id).unwrap();
                    let range_order = Arc::clone(&order);
                    let range_tally = Arc::clone(&tally);
                    range_handles.push(tokio::spawn(async move {
                        let (ltx, lrx) = tokio::sync::mpsc::channel::<Batch>(32);
                        let (rtx, rrx) = tokio::sync::mpsc::channel::<Batch>(32);
                        tokio::spawn(async move {
                            for b in l_chunk {
                                ltx.send(b).await.unwrap();
                            }
                        });
                        tokio::spawn(async move {
                            for b in r_chunk {
                                rtx.send(b).await.unwrap();
                            }
                        });
                        let mut out =
                            data_map::RangeOut::new(range_order, id, tx, Arc::new(|_| {}));
                        let t = data_map::merge_range(
                            lrx,
                            rrx,
                            (0, 0),
                            true,
                            core::CompareMode::Etag,
                            &mut out,
                            &|| false,
                            &|_| {},
                        )
                        .await
                        .unwrap();
                        range_tally.lock().unwrap().add(&t);
                    }));
                }
                order.seal_all();

                let file = tokio::fs::File::create(out.path().join("diff-heavy.parquet"))
                    .await
                    .unwrap();
                let mut parquet = s3tl::utils::AsyncParquetOutput::new(
                    tokio::io::BufWriter::with_capacity(WRITER_BUF_BYTES, file),
                    s3tl::utils::Layout::Diff,
                );
                let ranges = data_map::DiffRanges {
                    order,
                    head: None,
                    tally,
                    progress: None,
                };
                let outcome = data_map::run_diff_ranges(
                    ranges,
                    Some(&mut parquet),
                    data_map::DiffOptions::default(),
                    || false,
                )
                .await
                .unwrap();
                for h in range_handles {
                    h.await.unwrap();
                }
                parquet.close().await.unwrap();
                assert_eq!(outcome.astrisk, objects.div_ceil(2));
                dir_bytes(out.path())
            }
            other => panic!(
                "unknown scenario {other}: parquet, parquet-high-entropy, ndjson, ndjson-async, diff, diff-unaligned, diff-random, diff-heavy, xml-v2, or xml-v2-summary"
            ),
        }
    });
    let elapsed = started.elapsed().as_secs_f64();
    println!(
        "{}",
        serde_json::json!({
            "scenario": scenario,
            "objects": objects,
            "elapsed_secs": (elapsed * 1000.0).round() / 1000.0,
            "objects_per_sec": (objects as f64 / elapsed).round(),
            "output_bytes": bytes,
            "peak_rss_kib": peak_rss_kib(),
        })
    );
}

#[cfg(test)]
mod tests {
    #[test]
    fn synthetic_batches_are_sorted() {
        let all: Vec<String> = super::batches(5000, 700, 0, 0, false)
            .into_iter()
            .flat_map(|b| b.iter().map(|(k, _)| k.to_string()).collect::<Vec<_>>())
            .collect();
        assert!(all.windows(2).all(|w| w[0] < w[1]));

        let hive: Vec<String> = super::deep_hive_batches(5000, 700, 0, 0, true)
            .into_iter()
            .flat_map(|b| b.iter().map(|(k, _)| k.to_string()).collect::<Vec<_>>())
            .collect();
        assert!(hive.windows(2).all(|w| w[0] < w[1]));

        let rand: Vec<String> = super::random_hex_batches(5000, 700, 0, 0, true)
            .into_iter()
            .flat_map(|b| b.iter().map(|(k, _)| k.to_string()).collect::<Vec<_>>())
            .collect();
        assert!(rand.windows(2).all(|w| w[0] < w[1]));
    }
}
