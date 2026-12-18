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
mod tests;
