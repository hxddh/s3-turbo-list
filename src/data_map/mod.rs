//! Streaming data-map pipelines for `list` (Parquet, summary, NDJSON) and `diff`.

mod diff;
mod ndjson;
mod prefix_stats;

pub(crate) use diff::DIFF_ORDER_VIOLATION;
pub use diff::{
    ChecksumVerifier, DiffMergeOutcome, DiffOptions, DiffProgress, DiffRanges, DiffSideSource,
    DiffStreamSides, DiffTally, RangeOrder, RangeOut, data_map_task_diff_streaming,
    data_map_task_diff_streaming_with_wal, merge_range, run_diff_merge, run_diff_merge_with,
    run_diff_ranges,
};
#[cfg(test)]
use diff::{DiffRowSink, DiffSideStream, RowOut, merge_diff_streams};
#[cfg(test)]
use ndjson::{
    DatePrefixCache, NdjsonSink, format_list_stdout_batch, push_rfc3339_millis_cached,
    run_ndjson_pipeline,
};
pub use ndjson::{
    data_map_task_list_blocking_writer, data_map_task_list_stdout, data_map_task_list_text_writer,
};
#[cfg(test)]
use prefix_stats::PREFIX_SKETCH_CAPACITY;

use log::info;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use self::ndjson::ingest_list_streaming_batch;
use self::prefix_stats::{PrefixRunFolder, PrefixStats};
use crate::config::OutputConfig;
use crate::core::{self, DataMapContext, ObjectPage};
use crate::s3_output::PartSink;

// ── Output direction flags ─────────────────────────────────

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct ListStreamingStats {
    pub(super) received_batches: usize,
    pub(super) received_objects: usize,
    pub(super) non_folder_objects: usize,
    pub(super) streamed_rows: usize,
    pub(super) bytes_total: u64,
}

impl ListStreamingStats {
    pub(super) fn add(&mut self, other: &Self) {
        self.received_batches += other.received_batches;
        self.received_objects += other.received_objects;
        self.non_folder_objects += other.non_folder_objects;
        self.streamed_rows += other.streamed_rows;
        self.bytes_total = self.bytes_total.saturating_add(other.bytes_total);
    }
}

/// Close the listing channel ahead of a final drain.
fn close_and_drain_start(rx: &mut tokio::sync::mpsc::Receiver<ObjectPage>) {
    rx.close();
}

/// File name of committed part `index` in an output directory.
pub fn part_file_name(index: usize) -> String {
    format!("part-{:05}.parquet", index)
}

/// Where part `index` is written before the run commits it: a hidden temp
/// file next to its final name, so a reader globbing `part-*.parquet` never
/// sees a half-written file.
pub fn tmp_part_path(dir: &Path, index: usize) -> PathBuf {
    dir.join(format!(".{}.tmp", part_file_name(index)))
}

fn open_list_parquet(
    writer: crate::s3_output::PartWriter,
    output_config: &OutputConfig,
) -> crate::utils::AsyncParquetOutput<crate::s3_output::PartWriter> {
    crate::utils::AsyncParquetOutput::with_settings(
        writer,
        if output_config.versions {
            crate::utils::Layout::ListVersions
        } else {
            crate::utils::Layout::List
        },
        output_config.row_group_size,
        &output_config.compression,
        output_config.compression_level,
    )
}

/// Stream a list run into Parquet parts `first_index..` of `sink`
/// (uncommitted until the run commits them).
pub async fn data_map_task_list_streaming(
    ctx: DataMapContext,
    sink: PartSink,
    first_index: usize,
    output_config: OutputConfig,
) {
    data_map_task_list_streaming_with_wal(ctx, sink, first_index, output_config, None).await
}

/// Stream a list run into sequential Parquet parts of `sink`, encoding row
/// groups across all CPU cores inside `AsyncParquetOutput` and optionally
/// rotating and durably WAL-committing closed parts mid-run via `wal`.
pub async fn data_map_task_list_streaming_with_wal(
    mut ctx: DataMapContext,
    sink: PartSink,
    first_index: usize,
    output_config: OutputConfig,
    wal: Option<Arc<crate::checkpoint::WalCommitter>>,
) {
    ctx.start();
    info!("Data Map Task — list streaming started");

    let started_at = Instant::now();
    let write_started_at = Instant::now();
    let mut last_heartbeat = Instant::now();
    let mut stats = ListStreamingStats::default();
    let mut prefix_stats = PrefixStats::default();
    let mut prefix_folder = PrefixRunFolder::default();
    let mut parts: Vec<core::OutputPart> = Vec::new();
    let mut total_parquet_rows: usize = 0;
    let mut output_ok = true;
    let is_s3_sink = matches!(sink, PartSink::S3(_));
    let s3_rotate_rows = crate::s3_output::s3_part_rows_from_env();

    let mut current_index = wal.as_ref().map_or(first_index, |w| w.alloc_part_index());
    let mut part_path = sink.describe(current_index);

    let mut parquet = match sink.open(current_index).await {
        Ok(w) => Some(open_list_parquet(w, &output_config)),
        Err(e) => {
            ctx.g_state.note_output_error(e);
            ctx.g_state.inc_output_error();
            ctx.g_state.record_data(list_summary(
                &prefix_stats,
                &stats,
                0,
                vec![core::OutputPart {
                    index: current_index,
                    rows: 0,
                }],
            ));
            ctx.complete();
            ctx.quit();
            return;
        }
    };
    let mut seg_max_keys: HashMap<u32, String> = HashMap::new();
    let mut seg_cursor_scratch = String::new();

    let process_batch = async |batch: ObjectPage,
                               parquet: &mut Option<
        crate::utils::AsyncParquetOutput<crate::s3_output::PartWriter>,
    >,
                               current_index: &mut usize,
                               part_path: &mut String,
                               parts: &mut Vec<core::OutputPart>,
                               total_parquet_rows: &mut usize,
                               prefix_stats: &mut PrefixStats,
                               prefix_folder: &mut PrefixRunFolder,
                               stats: &mut ListStreamingStats,
                               seg_max_keys: &mut HashMap<u32, String>,
                               seg_cursor_scratch: &mut String|
           -> bool {
        let seg_id_for_wal = if wal.is_some() {
            batch.last_key().map(|k| {
                seg_cursor_scratch.clear();
                seg_cursor_scratch.push_str(k);
                batch.segment_id
            })
        } else {
            None
        };
        let res = ingest_list_streaming_batch(
            parquet.as_mut().expect("open parquet writer"),
            prefix_stats,
            prefix_folder,
            stats,
            batch,
        )
        .await;
        if let Err(e) = res {
            // Never swallow local disk write errors during quit — only S3 upload
            // cancellation errors are expected when a run is interrupted.
            if !is_s3_sink || !ctx.g_state.is_quit() {
                ctx.g_state
                    .note_output_error(format!("{}: {}", part_path, e));
                ctx.g_state.inc_output_error();
            }
            return false;
        }
        if let (Some(wal_ref), Some(seg_id)) = (&wal, seg_id_for_wal) {
            match seg_max_keys.get_mut(&seg_id) {
                Some(existing) => {
                    if seg_cursor_scratch.as_str() > existing.as_str() {
                        existing.clear();
                        existing.push_str(seg_cursor_scratch);
                    }
                }
                None => {
                    seg_max_keys.insert(seg_id, seg_cursor_scratch.clone());
                }
            }
            let open_rows = parquet.as_ref().map_or(0, |p| p.total_rows());
            if open_rows >= wal_ref.rotate_rows() && !seg_max_keys.is_empty() {
                let closing = parquet.take().expect("open parquet writer");
                if let Err(e) = closing.close().await {
                    sink.discard(*current_index).await;
                    ctx.g_state
                        .note_output_error(format!("{}: {}", part_path, e));
                    ctx.g_state.inc_output_error();
                    return false;
                }
                let wal_clone = Arc::clone(wal_ref);
                let flushed_cursors = std::mem::take(seg_max_keys);
                let finished_idx = *current_index;
                let run_totals = crate::checkpoint::WalTotals {
                    objects: stats.non_folder_objects,
                    folders: stats.streamed_rows.saturating_sub(stats.non_folder_objects),
                    bytes: stats.bytes_total,
                    ..Default::default()
                };
                let commit_res = tokio::task::spawn_blocking(move || {
                    wal_clone.publish_list_part_and_commit_with_totals(
                        finished_idx,
                        &flushed_cursors,
                        run_totals,
                    )
                })
                .await
                .map_err(|e| format!("WAL commit task failed: {}", e))
                .and_then(|r| r);
                if let Err(e) = commit_res {
                    sink.discard(finished_idx).await;
                    ctx.g_state.note_output_error(e);
                    ctx.g_state.inc_output_error();
                    return false;
                }
                parts.push(core::OutputPart {
                    index: finished_idx,
                    rows: open_rows,
                });
                *total_parquet_rows += open_rows;

                *current_index = wal_ref.alloc_part_index();
                *part_path = sink.describe(*current_index);
                match sink.open(*current_index).await {
                    Ok(w) => {
                        *parquet = Some(open_list_parquet(w, &output_config));
                    }
                    Err(e) => {
                        ctx.g_state.note_output_error(e);
                        ctx.g_state.inc_output_error();
                        return false;
                    }
                }
            }
        } else if is_s3_sink {
            let open_rows = parquet.as_ref().map_or(0, |p| p.total_rows());
            if open_rows >= s3_rotate_rows {
                let closing = parquet.take().expect("open S3 parquet writer");
                if let Err(e) = closing.close().await {
                    if !ctx.g_state.is_quit() {
                        ctx.g_state
                            .note_output_error(format!("{}: {}", part_path, e));
                        ctx.g_state.inc_output_error();
                    }
                    ctx.g_state.quit();
                    sink.discard(*current_index).await;
                    return false;
                }
                parts.push(core::OutputPart {
                    index: *current_index,
                    rows: open_rows,
                });
                *total_parquet_rows += open_rows;
                *current_index += 1;
                *part_path = sink.describe(*current_index);
                match sink.open(*current_index).await {
                    Ok(w) => {
                        *parquet = Some(open_list_parquet(w, &output_config));
                    }
                    Err(e) => {
                        ctx.g_state.note_output_error(e);
                        ctx.g_state.inc_output_error();
                        return false;
                    }
                }
            }
        }
        true
    };

    loop {
        if is_s3_sink && ctx.is_quit() {
            close_and_drain_start(&mut ctx.data_map_channel);
            output_ok = false;
            info!(
                "Data Map Task — list streaming S3 output force quit, discarding buffered batches"
            );
            break;
        }
        match ctx.data_map_channel.recv().await {
            Some(batch) => {
                if is_s3_sink && ctx.is_quit() {
                    close_and_drain_start(&mut ctx.data_map_channel);
                    output_ok = false;
                    info!(
                        "Data Map Task — list streaming S3 output force quit, discarding buffered batches"
                    );
                    break;
                }
                if !process_batch(
                    batch,
                    &mut parquet,
                    &mut current_index,
                    &mut part_path,
                    &mut parts,
                    &mut total_parquet_rows,
                    &mut prefix_stats,
                    &mut prefix_folder,
                    &mut stats,
                    &mut seg_max_keys,
                    &mut seg_cursor_scratch,
                )
                .await
                {
                    output_ok = false;
                    ctx.quit();
                    break;
                }
            }
            None => {
                info!("Data Map Task — list streaming channel disconnected, finalizing output");
                break;
            }
        }

        if ctx.is_quit() || !ctx.all_list_tasks_is_running() {
            if is_s3_sink && ctx.is_quit() {
                close_and_drain_start(&mut ctx.data_map_channel);
                output_ok = false;
                info!(
                    "Data Map Task — list streaming S3 output force quit, discarding buffered batches"
                );
                break;
            }
            // Drain buffered batches before finalizing so an interrupt never
            // drops batches from segments recorded as completed.
            close_and_drain_start(&mut ctx.data_map_channel);
            while let Some(batch) = ctx.data_map_channel.recv().await {
                if is_s3_sink && ctx.is_quit() {
                    output_ok = false;
                    break;
                }
                if !process_batch(
                    batch,
                    &mut parquet,
                    &mut current_index,
                    &mut part_path,
                    &mut parts,
                    &mut total_parquet_rows,
                    &mut prefix_stats,
                    &mut prefix_folder,
                    &mut stats,
                    &mut seg_max_keys,
                    &mut seg_cursor_scratch,
                )
                .await
                {
                    output_ok = false;
                    break;
                }
            }
            info!(
                "Data Map Task — list streaming {}, finalizing output",
                if ctx.is_quit() {
                    "force quit"
                } else {
                    "all list tasks done"
                }
            );
            break;
        }

        if last_heartbeat.elapsed().as_secs() > core::DEFAULT_TASK_HEARTBEAT_INTERVAL_SECS {
            let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
            info!(
                "Data Map Task — list streaming received batches {}, received objects {}, {:.0} objects/sec",
                stats.received_batches,
                stats.received_objects,
                stats.received_objects as f64 / elapsed
            );
            last_heartbeat = Instant::now();
        }
    }

    prefix_folder.flush(&mut prefix_stats);

    if let Some(closing) = parquet.take() {
        let skip_s3_close_on_quit = is_s3_sink && ctx.g_state.is_quit();
        if output_ok && !skip_s3_close_on_quit {
            let final_rows = closing.total_rows();
            if let Err(e) = closing.close().await {
                sink.discard(current_index).await;
                output_ok = false;
                if !is_s3_sink || !ctx.g_state.is_quit() {
                    ctx.g_state
                        .note_output_error(format!("{}: {}", part_path, e));
                    ctx.g_state.inc_output_error();
                }
            } else {
                parts.push(core::OutputPart {
                    index: current_index,
                    rows: final_rows,
                });
                total_parquet_rows += final_rows;
            }
        } else {
            output_ok = false;
            drop(closing);
            sink.discard(current_index).await;
        }
    }

    if output_ok {
        ctx.g_state.set_list_output_complete();
    }

    let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
    let write_elapsed = write_started_at.elapsed().as_secs_f64();
    parts.sort_by_key(|part| part.index);
    ctx.g_state.record_data(list_summary(
        &prefix_stats,
        &stats,
        total_parquet_rows,
        parts,
    ));
    info!(
        "Data Map Task — list streaming complete: streamed rows {}, received batches {}, received objects {}, unique prefixes {}, elapsed {:.3}s, {:.0} objects/sec",
        stats.streamed_rows,
        stats.received_batches,
        stats.received_objects,
        prefix_stats.len(),
        elapsed,
        stats.received_objects as f64 / elapsed,
    );
    info!(
        "Data Map Task — list streaming output metrics: Parquet rows {}, write elapsed {:.3}s",
        total_parquet_rows, write_elapsed,
    );
    ctx.complete();
}

pub async fn data_map_task_list_summary_only(mut ctx: DataMapContext) {
    ctx.start();

    info!("Data Map Task — list summary-only started");

    let mut prefix_stats = PrefixStats::default();
    let started_at = Instant::now();
    let mut last_heartbeat = Instant::now();
    let mut stats = ListStreamingStats::default();

    let mut prefix_folder = PrefixRunFolder::default();

    loop {
        let recv_result = ctx.data_map_channel.recv().await;

        match recv_result {
            Some(batch) => {
                ingest_list_summary_batch(&mut prefix_stats, &mut prefix_folder, &mut stats, batch);
            }
            None => {
                prefix_folder.flush(&mut prefix_stats);
                info!("Data Map Task — list summary-only channel disconnected, finalizing");
                finalize_list_summary_only(&ctx.g_state, &prefix_stats, stats, started_at);
                ctx.complete();
                return;
            }
        }

        if ctx.is_quit() {
            // Count batches the channel already buffered so interrupt metrics
            // (and any checkpointed-completed segments) match received data.
            close_and_drain_start(&mut ctx.data_map_channel);
            while let Some(batch) = ctx.data_map_channel.recv().await {
                ingest_list_summary_batch(&mut prefix_stats, &mut prefix_folder, &mut stats, batch);
            }
            prefix_folder.flush(&mut prefix_stats);
            info!("Data Map Task — list summary-only force quit, finalizing");
            finalize_list_summary_only(&ctx.g_state, &prefix_stats, stats, started_at);
            ctx.complete();
            return;
        } else if !ctx.all_list_tasks_is_running() {
            close_and_drain_start(&mut ctx.data_map_channel);
            while let Some(batch) = ctx.data_map_channel.recv().await {
                ingest_list_summary_batch(&mut prefix_stats, &mut prefix_folder, &mut stats, batch);
            }
            prefix_folder.flush(&mut prefix_stats);
            info!("Data Map Task — list summary-only all list tasks done, finalizing");
            finalize_list_summary_only(&ctx.g_state, &prefix_stats, stats, started_at);
            ctx.complete();
            return;
        }

        if last_heartbeat.elapsed().as_secs() > core::DEFAULT_TASK_HEARTBEAT_INTERVAL_SECS {
            let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
            info!(
                "Data Map Task — list summary-only prefixes {}, received batches {}, received objects {}, streamed rows {}, bytes {}, {:.0} objects/sec",
                prefix_stats.len(),
                stats.received_batches,
                stats.received_objects,
                stats.streamed_rows,
                stats.bytes_total,
                stats.received_objects as f64 / elapsed
            );
            last_heartbeat = Instant::now();
        }
    }
}

fn ingest_list_summary_batch(
    prefix_stats: &mut PrefixStats,
    folder: &mut PrefixRunFolder,
    stats: &mut ListStreamingStats,
    batch: ObjectPage,
) {
    let n = batch.len();
    stats.received_batches += 1;
    stats.received_objects += n;

    let mut bytes = 0u64;
    let mut non_folders = 0usize;
    if batch.page_hints & core::PAGE_HINT_NULL_ETAG == 0 {
        non_folders = n;
        for i in 0..n {
            let size = batch.size(i);
            folder.add(prefix_stats, core::key_prefix(batch.key(i)), size);
            bytes = bytes.saturating_add(size);
        }
    } else {
        for i in 0..n {
            let size = batch.size(i);
            if !batch.is_common_prefix_at(i) {
                non_folders += 1;
                folder.add(prefix_stats, core::key_prefix(batch.key(i)), size);
            }
            bytes = bytes.saturating_add(size);
        }
    }
    stats.non_folder_objects += non_folders;
    stats.streamed_rows += n;
    stats.bytes_total = stats.bytes_total.saturating_add(bytes);
}

/// The data summary of a list run.
fn list_summary(
    prefix_stats: &PrefixStats,
    stats: &ListStreamingStats,
    rows_written: usize,
    parts: Vec<core::OutputPart>,
) -> core::DataSummary {
    let objects = stats.non_folder_objects;
    core::DataSummary {
        objects,
        folders: stats.streamed_rows.saturating_sub(objects),
        bytes: stats.bytes_total,
        rows_written,
        top_prefixes: prefix_stats.top_prefixes(TOP_PREFIXES),
        parts,
        diff: None,
    }
}

/// How many prefixes the result lists under `top_prefixes`.
pub(super) const TOP_PREFIXES: usize = 10;

fn record_list_stdout_metrics(
    g_state: &core::GlobalState,
    prefix_stats: &PrefixStats,
    stats: &ListStreamingStats,
) {
    g_state.record_data(list_summary(
        prefix_stats,
        stats,
        stats.streamed_rows,
        Vec::new(),
    ));
}

fn finalize_list_summary_only(
    g_state: &core::GlobalState,
    prefix_stats: &PrefixStats,
    stats: ListStreamingStats,
    started_at: Instant,
) {
    let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
    g_state.set_list_output_complete();
    g_state.record_data(list_summary(prefix_stats, &stats, 0, Vec::new()));
    info!(
        "Data Map Task — list summary-only complete: streamed rows {}, received batches {}, received objects {}, unique prefixes {}, bytes {}, elapsed {:.3}s, {:.0} objects/sec",
        stats.streamed_rows,
        stats.received_batches,
        stats.received_objects,
        prefix_stats.len(),
        stats.bytes_total,
        elapsed,
        stats.received_objects as f64 / elapsed,
    );
}

#[cfg(test)]
mod tests {
    use super::ndjson::render_text_row;
    use super::part_file_name;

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
        let dir = crate::core::S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE;
        for key in AWKWARD_KEYS {
            for (size, ms, class) in [
                (0, 0, ""),
                (1, 1_767_225_600_123, "STANDARD"),
                (u64::MAX, 253_402_300_799_999, "GLACIER"),
            ] {
                let mut props = crate::core::ObjectProps::new_open(dir, size, [0xab; 16]);
                props.set_last_modified_millis(ms);
                props.set_storage_class(class);
                let mut ndjson = Vec::new();
                let mut date_cache = super::DatePrefixCache::default();
                render_text_row(&mut ndjson, key, &props, &mut date_cache).unwrap();
                let mut want = serde_json::to_vec(&Row {
                    key,
                    size,
                    last_modified: (ms != 0).then(|| {
                        chrono::DateTime::from_timestamp_millis(ms as i64)
                            .unwrap()
                            .format("%Y-%m-%dT%H:%M:%S%.3fZ")
                            .to_string()
                    }),
                    etag: Some("ab".repeat(16)),
                    storage_class: (!class.is_empty()).then_some(class),
                })
                .unwrap();
                want.push(b'\n');
                assert_eq!(
                    String::from_utf8_lossy(&ndjson),
                    String::from_utf8_lossy(&want),
                    "ndjson row for {key:?}"
                );
            }
        }
    }

    #[test]
    fn rfc3339_formatting_matches_chrono_across_the_calendar() {
        let mut ms: u64 = 0;
        let mut cache = super::DatePrefixCache::default();
        while ms < 4_102_444_800_000 {
            let mut out = Vec::new();
            super::push_rfc3339_millis_cached(&mut out, ms, &mut cache);
            let want = chrono::DateTime::from_timestamp_millis(ms as i64)
                .unwrap()
                .format("%Y-%m-%dT%H:%M:%S%.3fZ")
                .to_string();
            assert_eq!(String::from_utf8(out).unwrap(), want);
            ms += 86_399_997; // walks every day boundary and leap year
        }
    }

    #[test]
    fn part_names_are_zero_padded_and_temp_paths_hidden() {
        assert_eq!(part_file_name(0), "part-00000.parquet");
        assert_eq!(part_file_name(123), "part-00123.parquet");
        assert_eq!(
            super::tmp_part_path(std::path::Path::new("out"), 7),
            std::path::Path::new("out/.part-00007.parquet.tmp")
        );
    }

    #[test]
    fn prefix_stats_sketch_caps_memory_and_keeps_heavy_hitters() {
        let mut stats = super::PrefixStats::default();
        // 10 heavy hitters interspersed with 10,000 one-off UUID prefixes.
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
            stats.len() <= super::PREFIX_SKETCH_CAPACITY,
            "entries {} exceeded cap {}",
            stats.len(),
            super::PREFIX_SKETCH_CAPACITY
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
        // Fill all 256 slots with small prefixes, each accumulating 1,001 objects
        // (two runs: 1,000 + 1) so every table entry exceeds a single 1,000-key page.
        for i in 0..super::PREFIX_SKETCH_CAPACITY {
            let p = format!("a-small-{i:04}/");
            stats.add_run(&p, 1_000, 1_000);
            stats.add_run(&p, 1, 1);
        }
        // Now a late giant prefix arrives in 50 pages of 1,000 objects each.
        for _ in 0..50 {
            stats.add_run("z-giant/", 1_000, 100_000);
        }
        let top = stats.top_prefixes(5);
        assert_eq!(
            top[0].prefix, "z-giant/",
            "giant late prefix must rank #1 instead of being starved: {top:?}"
        );
        assert_eq!(top[0].objects, 50_000);

        // Multi-worker Cafaro-Tempesta merge also preserves a late giant prefix
        // split across two workers.
        let mut w1 = super::PrefixStats::default();
        let mut w2 = super::PrefixStats::default();
        for i in 0..super::PREFIX_SKETCH_CAPACITY {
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
        use crate::core::{CompareMode, ObjectPage, ObjectProps};
        use std::sync::Arc;

        let order = Arc::new(crate::segment_order::SegmentOrder::new(1).with_page_budget(16));
        let progress = Arc::new(super::DiffProgress::new("", ""));
        let tally = Arc::new(std::sync::Mutex::new(super::DiffTally::default()));

        let tx = order.take_sender(0).unwrap();
        let mut out = super::RangeOut::new(Arc::clone(&order), 0, tx, Arc::new(|_| {}));

        let (l_tx, l_rx) = tokio::sync::mpsc::channel(4);
        let (r_tx, r_rx) = tokio::sync::mpsc::channel(4);
        // 3 equal keys, 2 changed keys (verified equal by checksum).
        let mut lp = ObjectPage::new();
        let mut rp = ObjectPage::new();
        for k in ["a0", "a1", "a2"] {
            lp.push(k, ObjectProps::new_open(0, 10, [1; 16]));
            rp.push(k, ObjectProps::new_open(0, 10, [1; 16]));
        }
        for k in ["b0", "b1"] {
            lp.push(k, ObjectProps::new_open(0, 10, [2; 16]));
            rp.push(k, ObjectProps::new_open(0, 10, [3; 16]));
        }
        l_tx.send(lp).await.unwrap();
        r_tx.send(rp).await.unwrap();
        drop(l_tx);
        drop(r_tx);

        let range_tally = super::merge_range(
            l_rx,
            r_rx,
            (0, 0),
            true,
            CompareMode::Checksum,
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
        let ranges = super::DiffRanges {
            order,
            head: None,
            tally,
            progress: Some(Arc::clone(&progress)),
        };
        let outcome = super::run_diff_ranges::<Vec<u8>>(
            ranges,
            None,
            super::DiffOptions {
                compare: CompareMode::Checksum,
                verifier: Some(verifier),
                verify_concurrency: 0,
            },
            || false,
        )
        .await
        .unwrap();

        assert_eq!(outcome.verified_equal, 2);
        assert_eq!(outcome.equal, 5);
        // Even though the entire changed batch settled to n == 0, `finished_batch()`
        // MUST have fired so `resume_after()` advances to `"b1"` and `covered_equal` == 3.
        assert_eq!(progress.resume_snapshot(), ("b1".to_string(), 3));
    }

    #[tokio::test]
    async fn ndjson_write_failure_counts_only_written_chunks() {
        use crate::core::{GlobalState, ObjectPage, ObjectProps};
        use std::sync::{Arc, atomic::AtomicBool};

        struct FailAfterFirst(usize, super::ListStreamingStats);
        impl super::NdjsonSink for FailAfterFirst {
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
            ) -> Result<super::ListStreamingStats, (String, super::ListStreamingStats)>
            {
                Ok(self.1)
            }
        }

        let g_state = GlobalState::new(Arc::new(AtomicBool::new(false)));
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        let mut p1 = ObjectPage::new();
        p1.push("a/obj1", ObjectProps::new_open(0, 100, [1; 16]));
        p1.push_common_prefix("a/dir/");
        let mut p2 = ObjectPage::new();
        for i in 0..5_000 {
            p2.push(&format!("b/k{i:05}"), ObjectProps::new_open(0, 10, [2; 16]));
        }
        let mut p3 = ObjectPage::new();
        for i in 0..5_000 {
            p3.push(&format!("c/k{i:05}"), ObjectProps::new_open(0, 10, [3; 16]));
        }
        tx.send(p1).await.unwrap();
        tx.send(p2).await.unwrap();
        tx.send(p3).await.unwrap();
        drop(tx);

        let ctx = super::DataMapContext::new(rx, g_state.clone());
        super::run_ndjson_pipeline(ctx, FailAfterFirst(0, super::ListStreamingStats::default()))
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
        use crate::core::{CompareMode, ObjectPage, ObjectProps};

        let mut left = ObjectPage::new();
        let mut right = ObjectPage::new();
        for i in 0..16usize {
            let key = format!("obj-{i:04}");
            // Different ETags everywhere, sizes match except at i == 5 and i == 12.
            let mut lp = ObjectProps::new_open(0, 100 + i as u64, [1; 16]);
            lp.set_etag("\"11111111111111111111111111111111\"");
            let rsize = if i == 5 || i == 12 {
                999
            } else {
                100 + i as u64
            };
            let mut rp = ObjectProps::new_open(0, rsize, [2; 16]);
            rp.set_etag("\"22222222222222222222222222222222\"");
            left.push(&key, lp);
            right.push(&key, rp);
        }

        let (l_tx, l_rx) = tokio::sync::mpsc::channel(4);
        let (r_tx, r_rx) = tokio::sync::mpsc::channel(4);
        l_tx.send(left).await.unwrap();
        r_tx.send(right).await.unwrap();
        drop(l_tx);
        drop(r_tx);

        struct Collect(Vec<String>);
        impl super::RowOut for Collect {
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
        let mut l_stream = super::DiffSideStream::new(
            super::DiffSideSource::Receivers(std::collections::VecDeque::from([l_rx])),
            "left",
        );
        let mut r_stream = super::DiffSideStream::new(
            super::DiffSideSource::Receivers(std::collections::VecDeque::from([r_rx])),
            "right",
        );
        let mut out = Collect(Vec::new());
        let mut sink = super::DiffRowSink::for_compare(CompareMode::Size);
        let aborted = || false;
        super::merge_diff_streams(
            &mut l_stream,
            &mut r_stream,
            (0, 0),
            true,
            CompareMode::Size,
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
            ObjectPage, ObjectProps,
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

            let mut left_items: Vec<(String, ObjectProps)> = Vec::new();
            let mut right_items: Vec<(String, ObjectProps)> = Vec::new();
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
                    let mut p = ObjectProps::new_open(0, sz_l, [0; 16]);
                    if let Some(ref e) = et_l {
                        p.set_etag(e);
                    }
                    left_items.push((format!("{lpfx}{rel}"), p));
                    oracle_left.insert(rel.clone(), (sz_l, et_l.clone()));
                }
                if present != 0 {
                    let mut p = ObjectProps::new_open(0, sz_r, [0; 16]);
                    if let Some(ref e) = et_r {
                        p.set_etag(e);
                    }
                    right_items.push((format!("{rpfx}{rel}"), p));
                    oracle_right.insert(rel.clone(), (sz_r, et_r.clone()));
                }
            }

            let mut oracle_rows: BTreeMap<String, u8> = BTreeMap::new();
            let mut oracle_equal = 0usize;
            let all_keys: BTreeSet<&String> =
                oracle_left.keys().chain(oracle_right.keys()).collect();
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

            let send_pages = |items: Vec<(String, ObjectProps)>, rng: &mut u64| {
                let (tx, rx) = tokio::sync::mpsc::channel(64);
                let mut pos = 0usize;
                while pos < items.len() {
                    if splitmix(rng) % 5 == 0 {
                        let _ = tx.try_send(ObjectPage::new());
                    }
                    let chunk = ((splitmix(rng) % 9) + 1) as usize;
                    let end = (pos + chunk).min(items.len());
                    let mut page = ObjectPage::with_capacity(end - pos, (end - pos) * 16);
                    for (k, p) in &items[pos..end] {
                        page.push(k, p.clone());
                    }
                    let _ = tx.try_send(page);
                    if end < items.len() && splitmix(rng) % 7 == 0 {
                        let mut dup = ObjectPage::new();
                        dup.push(&items[end - 1].0, items[end - 1].1.clone());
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
            impl super::RowOut for CollectMap {
                async fn send(
                    &mut self,
                    batch: crate::core::DiffColumnBatch,
                ) -> Result<(), String> {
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

            let mut l_stream = super::DiffSideStream::new(
                super::DiffSideSource::Receivers(std::collections::VecDeque::from([l_rx])),
                "left",
            );
            let mut r_stream = super::DiffSideStream::new(
                super::DiffSideSource::Receivers(std::collections::VecDeque::from([r_rx])),
                "right",
            );
            let mut out = CollectMap(BTreeMap::new());
            let mut sink = super::DiffRowSink::for_compare(mode);
            let aborted = || false;
            super::merge_diff_streams(
                &mut l_stream,
                &mut r_stream,
                (lpfx.len(), rpfx.len()),
                same_prefix,
                mode,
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
        let mut dc = super::DatePrefixCache::default();
        assert!(super::format_list_stdout_batch(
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
}
