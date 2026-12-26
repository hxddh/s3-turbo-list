//! Streaming data-map pipelines for `list` (Parquet, summary, NDJSON) and `diff`.

mod diff;
mod ndjson;

pub(crate) use diff::DIFF_ORDER_VIOLATION;
pub use diff::{
    ChecksumVerifier, DiffOptions, DiffProgress, DiffRanges, DiffStreamOutput, DiffTally,
    MergeRangeSpec, RangeOrder, RangeOut, data_map_task_diff_streaming_with_wal, merge_range,
};
#[cfg(feature = "bench-internals")]
pub use ndjson::data_map_task_list_blocking_writer_with;
pub use ndjson::data_map_task_list_stdout;

use log::info;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use self::ndjson::ingest_list_streaming_batch;
pub use crate::checkpoint::{part_file_name, tmp_part_path};
use crate::config::OutputConfig;
use crate::core::{self, DataMapContext, ObjectPage, PrefixRunFolder, PrefixStats};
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

fn open_list_parquet(
    writer: crate::s3_output::PartWriter,
    output_config: &OutputConfig,
) -> crate::parquet_output::AsyncParquetOutput<crate::s3_output::PartWriter> {
    crate::parquet_output::AsyncParquetOutput::with_settings(
        writer,
        if output_config.versions {
            crate::parquet_output::Layout::ListVersions
        } else {
            crate::parquet_output::Layout::List
        },
        output_config.row_group_size,
        &output_config.compression,
        output_config.compression_level,
    )
}

const EXPRESS_DIR_BUFFER_MAX_PAGES: usize = 16;
const EXPRESS_DIR_BUFFER_MAX_BYTES: usize = 32 * 1024 * 1024;

#[inline]
fn update_key_bounds(min_k: &mut Option<String>, max_k: &mut Option<String>, batch: &ObjectPage) {
    if batch.is_empty() {
        return;
    }
    if batch.page_hints & core::PAGE_HINT_SORTED != 0 {
        if let Some(first) = batch.first_key() {
            if min_k.as_deref().is_none_or(|m| first < m) {
                *min_k = Some(first.to_string());
            }
        }
        if let Some(last) = batch.last_key() {
            if max_k.as_deref().is_none_or(|m| last > m) {
                *max_k = Some(last.to_string());
            }
        }
    } else {
        let mut lo = batch.key(0);
        let mut hi = lo;
        for i in 1..batch.len() {
            let k = batch.key(i);
            if k < lo {
                lo = k;
            }
            if k > hi {
                hi = k;
            }
        }
        if min_k.as_deref().is_none_or(|m| lo < m) {
            *min_k = Some(lo.to_string());
        }
        if max_k.as_deref().is_none_or(|m| hi > m) {
            *max_k = Some(hi.to_string());
        }
    }
}

/// Stream a list run into sequential Parquet parts of `sink`, encoding row
/// groups across all CPU cores inside `AsyncParquetOutput` and committing
/// immutable [`crate::checkpoint::CommittedChunk`] entries on part rotation.
struct ListStreamState {
    sink: PartSink,
    output_config: OutputConfig,
    wal: Option<Arc<crate::checkpoint::WalCommitter>>,
    is_s3_sink: bool,
    s3_rotate_rows: usize,
    parquet: Option<crate::parquet_output::AsyncParquetOutput<crate::s3_output::PartWriter>>,
    current_index: usize,
    part_path: String,
    parts: Vec<core::OutputPart>,
    total_parquet_rows: usize,
    /// Run-local totals across closed parts (used for logging & summary fallback).
    committed_stats: ListStreamingStats,
    committed_prefix_stats: PrefixStats,
    /// Ephemeral draft state for the currently open (uncommitted) part only.
    stats: ListStreamingStats,
    prefix_stats: PrefixStats,
    prefix_folder: PrefixRunFolder,
    part_min_key: Option<String>,
    part_max_key: Option<String>,
    seg_max_keys: HashMap<u32, String>,
    seg_pages: HashMap<u32, usize>,
    seg_cursor_scratch: String,
    express_dir_buffers: HashMap<u32, Vec<ObjectPage>>,
    express_buffered_bytes: usize,
    express_partial_segs: std::collections::HashSet<u32>,
}

impl ListStreamState {
    #[inline]
    fn is_express_wal(&self) -> bool {
        self.wal.as_ref().is_some_and(|w| w.is_express_dir_tree())
    }

    #[inline]
    fn wal_enabled(&self) -> bool {
        self.wal.as_ref().is_some_and(|w| !w.is_non_resumable())
    }

    /// Seal the open part's draft metrics into an [`core::OutputPart`] and fold
    /// them into run-local logging counters.
    fn take_open_part_meta(&mut self, index: usize, rows: usize) -> core::OutputPart {
        self.prefix_folder.flush(&mut self.prefix_stats);
        let part_stats = std::mem::take(&mut self.stats);
        let part_prefixes = std::mem::take(&mut self.prefix_stats);
        self.prefix_folder = PrefixRunFolder::default();
        let min_key = self.part_min_key.take();
        let max_key = self.part_max_key.take();
        let prefix_sketch = part_prefixes.snapshot();
        self.committed_stats.add(&part_stats);
        self.committed_prefix_stats.merge(part_prefixes);
        core::OutputPart {
            index,
            rows,
            objects: part_stats.non_folder_objects,
            folders: part_stats
                .streamed_rows
                .saturating_sub(part_stats.non_folder_objects),
            data_bytes: part_stats.bytes_total,
            min_key,
            max_key,
            diff: core::DiffCounts::default(),
            prefix_sketch,
        }
    }

    fn discard_open_stats(&mut self) {
        self.stats = ListStreamingStats::default();
        self.prefix_stats = PrefixStats::default();
        self.prefix_folder = PrefixRunFolder::default();
        self.part_min_key = None;
        self.part_max_key = None;
    }

    async fn rotate_wal_part(&mut self, g_state: &core::GlobalState) -> bool {
        let Some(wal_ref) = self.wal.as_ref().map(Arc::clone) else {
            return true;
        };
        if !self.express_partial_segs.is_empty() {
            return true;
        }
        let open_rows = self.parquet.as_ref().map_or(0, |p| p.total_rows());
        if open_rows < wal_ref.rotate_rows()
            || (self.seg_max_keys.is_empty() && self.seg_pages.is_empty())
        {
            return true;
        }
        let closing = self.parquet.take().expect("open parquet writer");
        if let Err(e) = closing.close().await {
            self.discard_open_stats();
            self.sink.discard(self.current_index).await;
            if !self.is_s3_sink || !g_state.is_quit() {
                g_state.note_output_error(format!("{}: {}", self.part_path, e));
                g_state.inc_output_error();
            }
            return false;
        }

        let finished_idx = self.current_index;
        let flushed_cursors = std::mem::take(&mut self.seg_max_keys);
        let flushed_pages = std::mem::take(&mut self.seg_pages);
        let part_meta = self.take_open_part_meta(finished_idx, open_rows);
        let mut chunk =
            crate::checkpoint::CommittedChunk::from_output_part(0, &part_meta, String::new(), 0);
        chunk.rows = part_meta.rows;

        let commit_res: Result<(), String> = if let Some(s3_out) = self.sink.s3() {
            match s3_out.commit_single_part(finished_idx).await {
                Ok((part_name, file_bytes)) => {
                    chunk.part_name = part_name.clone();
                    chunk.file_bytes = file_bytes;
                    let cp = wal_ref.record_s3_list_chunk(chunk, &flushed_cursors, &flushed_pages);
                    let recorded_cid = cp.chunks.last().map(|c| c.chunk_id);
                    match s3_out.put_checkpoint(&cp).await {
                        Ok(()) => Ok(()),
                        Err(crate::s3_output::PutCheckpointError::NotPersisted(e)) => {
                            if let Some(cid) = recorded_cid {
                                wal_ref.unrecord_s3_chunk(cid);
                            }
                            let unpub = s3_out.unpublish_part_names(&[part_name]).await;
                            if let Some(w) = unpub.warning_message(&s3_out.root_url()) {
                                Err(format!("{e}; {w}"))
                            } else {
                                Err(e)
                            }
                        }
                        Err(crate::s3_output::PutCheckpointError::Indeterminate(e)) => {
                            // Persistence is indeterminate: keep `part_name` intact so
                            // S3 `_checkpoint` cannot be left pointing at a deleted part.
                            Err(e)
                        }
                    }
                }
                Err(e) => Err(e),
            }
        } else {
            let wal_clone = Arc::clone(&wal_ref);
            tokio::task::spawn_blocking(move || {
                wal_clone.publish_list_part_and_commit(chunk, &flushed_cursors, &flushed_pages)
            })
            .await
            .map_err(|e| format!("ledger commit task failed: {}", e))
            .and_then(|r| r)
        };

        if let Err(e) = commit_res {
            self.sink.discard(finished_idx).await;
            g_state.note_output_error(e);
            g_state.inc_output_error();
            return false;
        }
        self.parts.push(part_meta);
        self.total_parquet_rows += open_rows;
        self.current_index = wal_ref.alloc_part_index();
        self.open_next_part(g_state).await
    }

    async fn rotate_s3_part(&mut self, g_state: &core::GlobalState) -> bool {
        let open_rows = self.parquet.as_ref().map_or(0, |p| p.total_rows());
        if open_rows < self.s3_rotate_rows {
            return true;
        }
        let closing = self.parquet.take().expect("open S3 parquet writer");
        if let Err(e) = closing.close().await {
            self.discard_open_stats();
            if !g_state.is_quit() {
                g_state.note_output_error(format!("{}: {}", self.part_path, e));
                g_state.inc_output_error();
            }
            g_state.quit();
            self.sink.discard(self.current_index).await;
            return false;
        }
        let part_meta = self.take_open_part_meta(self.current_index, open_rows);
        self.parts.push(part_meta);
        self.total_parquet_rows += open_rows;
        self.current_index += 1;
        self.open_next_part(g_state).await
    }

    async fn open_next_part(&mut self, g_state: &core::GlobalState) -> bool {
        self.part_path = self.sink.describe(self.current_index);
        match self.sink.open(self.current_index).await {
            Ok(w) => {
                self.parquet = Some(open_list_parquet(w, &self.output_config));
                true
            }
            Err(e) => {
                g_state.note_output_error(e);
                g_state.inc_output_error();
                false
            }
        }
    }

    async fn write_one_page(&mut self, batch: ObjectPage, g_state: &core::GlobalState) -> bool {
        if batch.is_empty() {
            return true;
        }
        update_key_bounds(&mut self.part_min_key, &mut self.part_max_key, &batch);
        let res = ingest_list_streaming_batch(
            self.parquet.as_mut().expect("open parquet writer"),
            &mut self.prefix_stats,
            &mut self.prefix_folder,
            &mut self.stats,
            batch,
        )
        .await;
        if let Err(e) = res {
            if !self.is_s3_sink || !g_state.is_quit() {
                g_state.note_output_error(format!("{}: {}", self.part_path, e));
                g_state.inc_output_error();
            }
            return false;
        }
        true
    }

    async fn process_batch(&mut self, batch: ObjectPage, g_state: &core::GlobalState) -> bool {
        if self.is_express_wal() {
            let seg_id = batch.segment_id;
            let is_final = (batch.page_hints & core::PAGE_HINT_SEG_FINAL) != 0;
            if is_final {
                let mut pages_written = 0usize;
                if let Some(buffered) = self.express_dir_buffers.remove(&seg_id) {
                    for p in buffered {
                        self.express_buffered_bytes = self
                            .express_buffered_bytes
                            .saturating_sub(p.approx_heap_bytes());
                        if !self.write_one_page(p, g_state).await {
                            return false;
                        }
                        pages_written += 1;
                    }
                }
                if !self.write_one_page(batch, g_state).await {
                    return false;
                }
                pages_written += 1;
                *self.seg_pages.entry(seg_id).or_insert(0) += pages_written;
                self.express_partial_segs.remove(&seg_id);
                return self.rotate_wal_part(g_state).await;
            }
            let batch_bytes = batch.approx_heap_bytes();
            let can_buffer = !self.express_partial_segs.contains(&seg_id)
                && self
                    .express_dir_buffers
                    .get(&seg_id)
                    .is_none_or(|v| v.len() < EXPRESS_DIR_BUFFER_MAX_PAGES)
                && self.express_buffered_bytes.saturating_add(batch_bytes)
                    <= EXPRESS_DIR_BUFFER_MAX_BYTES;
            if can_buffer {
                self.express_buffered_bytes += batch_bytes;
                self.express_dir_buffers
                    .entry(seg_id)
                    .or_default()
                    .push(batch);
                return true;
            }
            self.express_partial_segs.insert(seg_id);
            let mut pages_written = 0usize;
            if let Some(buffered) = self.express_dir_buffers.remove(&seg_id) {
                for p in buffered {
                    self.express_buffered_bytes = self
                        .express_buffered_bytes
                        .saturating_sub(p.approx_heap_bytes());
                    if !self.write_one_page(p, g_state).await {
                        return false;
                    }
                    pages_written += 1;
                }
            }
            if !self.write_one_page(batch, g_state).await {
                return false;
            }
            pages_written += 1;
            *self.seg_pages.entry(seg_id).or_insert(0) += pages_written;
            return true;
        }

        if batch.is_empty() {
            return true;
        }
        let seg_id_for_wal = if self.wal_enabled() {
            batch.last_key().map(|k| {
                self.seg_cursor_scratch.clear();
                self.seg_cursor_scratch.push_str(k);
                batch.segment_id
            })
        } else {
            None
        };
        if !self.write_one_page(batch, g_state).await {
            return false;
        }
        if let Some(seg_id) = seg_id_for_wal {
            match self.seg_max_keys.get_mut(&seg_id) {
                Some(existing) => {
                    if self.seg_cursor_scratch.as_str() > existing.as_str() {
                        existing.clear();
                        existing.push_str(&self.seg_cursor_scratch);
                    }
                }
                None => {
                    self.seg_max_keys
                        .insert(seg_id, self.seg_cursor_scratch.clone());
                }
            }
            return self.rotate_wal_part(g_state).await;
        }
        if self.is_s3_sink {
            return self.rotate_s3_part(g_state).await;
        }
        true
    }

    async fn finalize_open_part(&mut self, g_state: &core::GlobalState, output_ok: &mut bool) {
        let is_express_wal = self.is_express_wal();
        if is_express_wal {
            for (_, pages) in self.express_dir_buffers.drain() {
                for p in pages {
                    p.recycle();
                }
            }
            self.express_buffered_bytes = 0;
        }
        let Some(closing) = self.parquet.take() else {
            self.discard_open_stats();
            return;
        };
        // When an S3 run has a ledger (`wal_enabled()`), allow cleanly closing
        // the already-buffered rows on graceful quit so `--resume` can continue
        // from S3 `_checkpoint`; discard on output error or non-resumable quit.
        let skip_s3_close_on_quit = self.is_s3_sink && g_state.is_quit() && !self.wal_enabled();
        let express_tainted_on_stop = is_express_wal && !self.express_partial_segs.is_empty();
        if *output_ok && !skip_s3_close_on_quit && !express_tainted_on_stop {
            let final_rows = closing.total_rows();
            if let Err(e) = closing.close().await {
                self.discard_open_stats();
                self.sink.discard(self.current_index).await;
                *output_ok = false;
                if !self.is_s3_sink || !g_state.is_quit() {
                    g_state.note_output_error(format!("{}: {}", self.part_path, e));
                    g_state.inc_output_error();
                }
            } else {
                if is_express_wal && let Some(wal) = &self.wal {
                    wal.record_final_express_pages(&self.seg_pages);
                }
                let part_meta = self.take_open_part_meta(self.current_index, final_rows);
                self.parts.push(part_meta);
                self.total_parquet_rows += final_rows;
            }
        } else {
            if express_tainted_on_stop {
                if let Some(wal) = &self.wal {
                    wal.mark_final_express_part_tainted();
                }
            } else {
                *output_ok = false;
            }
            self.discard_open_stats();
            drop(closing);
            self.sink.discard(self.current_index).await;
        }
    }
}

/// Stream a list run into Parquet parts, rotating and committing immutable
/// ledger chunks mid-run via `wal` (local `-o DIR` or S3 `-o s3://`).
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
    let current_index = wal.as_ref().map_or(first_index, |w| w.alloc_part_index());
    let part_path = sink.describe(current_index);
    let parquet = match sink.open(current_index).await {
        Ok(w) => Some(open_list_parquet(w, &output_config)),
        Err(e) => {
            ctx.g_state.note_output_error(e);
            ctx.g_state.inc_output_error();
            ctx.g_state.record_data(list_summary(
                &PrefixStats::default(),
                &ListStreamingStats::default(),
                0,
                vec![core::OutputPart {
                    index: current_index,
                    ..Default::default()
                }],
            ));
            ctx.complete();
            ctx.quit();
            return;
        }
    };
    let is_s3_sink = matches!(sink, PartSink::S3(_));
    let mut state = ListStreamState {
        sink,
        output_config,
        wal,
        is_s3_sink,
        s3_rotate_rows: crate::s3_output::s3_part_rows_from_env(),
        parquet,
        current_index,
        part_path,
        parts: Vec::new(),
        total_parquet_rows: 0,
        committed_stats: ListStreamingStats::default(),
        committed_prefix_stats: PrefixStats::default(),
        stats: ListStreamingStats::default(),
        prefix_stats: PrefixStats::default(),
        prefix_folder: PrefixRunFolder::default(),
        part_min_key: None,
        part_max_key: None,
        seg_max_keys: HashMap::new(),
        seg_pages: HashMap::new(),
        seg_cursor_scratch: String::new(),
        express_dir_buffers: HashMap::new(),
        express_buffered_bytes: 0,
        express_partial_segs: std::collections::HashSet::new(),
    };
    let mut output_ok = true;

    loop {
        if is_s3_sink && ctx.is_quit() && !state.wal_enabled() {
            close_and_drain_start(&mut ctx.data_map_channel);
            output_ok = false;
            info!(
                "Data Map Task — list streaming S3 output force quit, discarding buffered batches"
            );
            break;
        }
        match ctx.data_map_channel.recv().await {
            Some(batch) => {
                if is_s3_sink && ctx.is_quit() && !state.wal_enabled() {
                    close_and_drain_start(&mut ctx.data_map_channel);
                    output_ok = false;
                    info!(
                        "Data Map Task — list streaming S3 output force quit, discarding buffered batches"
                    );
                    break;
                }
                if !state.process_batch(batch, &ctx.g_state).await {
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
            if is_s3_sink && ctx.is_quit() && !state.wal_enabled() {
                close_and_drain_start(&mut ctx.data_map_channel);
                output_ok = false;
                info!(
                    "Data Map Task — list streaming S3 output force quit, discarding buffered batches"
                );
                break;
            }
            close_and_drain_start(&mut ctx.data_map_channel);
            while let Some(batch) = ctx.data_map_channel.recv().await {
                if is_s3_sink && ctx.is_quit() && !state.wal_enabled() {
                    output_ok = false;
                    break;
                }
                if !state.process_batch(batch, &ctx.g_state).await {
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
            let rx_batches = state.committed_stats.received_batches + state.stats.received_batches;
            let rx_objects = state.committed_stats.received_objects + state.stats.received_objects;
            info!(
                "Data Map Task — list streaming received batches {}, received objects {}, {:.0} objects/sec",
                rx_batches,
                rx_objects,
                rx_objects as f64 / elapsed
            );
            last_heartbeat = Instant::now();
        }
    }

    state.finalize_open_part(&ctx.g_state, &mut output_ok).await;
    if output_ok {
        ctx.g_state.set_list_output_complete();
    }

    let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
    let write_elapsed = write_started_at.elapsed().as_secs_f64();
    state.parts.sort_by_key(|part| part.index);
    ctx.g_state.record_data(list_summary(
        &state.committed_prefix_stats,
        &state.committed_stats,
        state.total_parquet_rows,
        state.parts,
    ));
    info!(
        "Data Map Task — list streaming complete: streamed rows {}, received batches {}, received objects {}, unique prefixes {}, elapsed {:.3}s, {:.0} objects/sec",
        state.committed_stats.streamed_rows,
        state.committed_stats.received_batches,
        state.committed_stats.received_objects,
        state.committed_prefix_stats.len(),
        elapsed,
        state.committed_stats.received_objects as f64 / elapsed,
    );
    info!(
        "Data Map Task — list streaming output metrics: Parquet rows {}, write elapsed {:.3}s",
        state.total_parquet_rows, write_elapsed,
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
    batch.recycle();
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
mod pipeline_tests;
#[cfg(test)]
mod tests;
