use log::info;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;

use crate::config::OutputConfig;
#[cfg(test)]
use crate::core::ObjectProps;
use crate::core::{
    self, DIFF_STATUS_CHANGED, DIFF_STATUS_LEFT_ONLY, DIFF_STATUS_RIGHT_ONLY, DataMapContext,
    DiffColumnBatch, ObjectPage,
};
use crate::s3_output::PartSink;
use crate::segment_order::SegmentOrder;

// ── Output direction flags ─────────────────────────────────

#[derive(Debug, Clone, Copy, Default)]
struct ListStreamingStats {
    received_batches: usize,
    received_objects: usize,
    non_folder_objects: usize,
    streamed_rows: usize,
    bytes_total: u64,
}

impl ListStreamingStats {
    fn add(&mut self, other: &Self) {
        self.received_batches += other.received_batches;
        self.received_objects += other.received_objects;
        self.non_folder_objects += other.non_folder_objects;
        self.streamed_rows += other.streamed_rows;
        self.bytes_total = self.bytes_total.saturating_add(other.bytes_total);
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct PrefixAggregate {
    /// Space-Saving upper bound used for eviction & parallel merge ordering
    /// (true count <= `est_objects`, guaranteeing heavy hitters > N/k survive).
    est_objects: usize,
    /// Exact observed object count while tracked in the sketch.
    objects: usize,
    /// Exact observed byte total while tracked in the sketch.
    bytes: u64,
}

impl PrefixAggregate {
    #[inline]
    fn evict_key(self) -> (usize, usize, u64) {
        (self.est_objects, self.objects, self.bytes)
    }
}

/// Hard cap on tracked prefixes per worker (Space-Saving heavy-hitter sketch).
/// Exact for buckets with <= 256 unique prefixes; caps RAM at ~24 KiB/worker on
/// buckets with millions of unique directories (e.g. UUID/date-per-object).
const PREFIX_SKETCH_CAPACITY: usize = 256;

#[derive(Debug, Clone)]
struct PrefixSlot {
    prefix: String,
    agg: PrefixAggregate,
    heap_pos: u16,
}

/// Bounded heavy-hitter prefix tracker backed by a 256-slot indexed binary
/// min-heap (O(1) victim lookup, O(log 256) <= 8 comparisons on hit/evict)
/// plus exact total object & byte counters.
#[derive(Debug, Default)]
struct PrefixStats {
    slots: Vec<PrefixSlot>,
    /// Binary min-heap of slot indices ordered by `PrefixAggregate::evict_key()`.
    heap: Vec<u16>,
    /// Maps tracked prefix -> slot index in `slots`.
    index: HashMap<String, u16, foldhash::fast::RandomState>,
    total_objects: usize,
    total_bytes: u64,
}

impl PrefixStats {
    #[inline]
    fn len(&self) -> usize {
        self.slots.len()
    }

    #[inline]
    fn min_est(&self) -> usize {
        if self.slots.len() < PREFIX_SKETCH_CAPACITY {
            return 0;
        }
        self.heap
            .first()
            .map_or(0, |&slot_idx| self.slots[slot_idx as usize].agg.est_objects)
    }

    #[inline]
    fn sift_up(&mut self, mut pos: usize) {
        let slot_idx = self.heap[pos];
        let key = self.slots[slot_idx as usize].agg.evict_key();
        while pos > 0 {
            let parent = (pos - 1) >> 1;
            let parent_slot = self.heap[parent];
            if self.slots[parent_slot as usize].agg.evict_key() <= key {
                break;
            }
            self.heap[pos] = parent_slot;
            self.slots[parent_slot as usize].heap_pos = pos as u16;
            pos = parent;
        }
        self.heap[pos] = slot_idx;
        self.slots[slot_idx as usize].heap_pos = pos as u16;
    }

    #[inline]
    fn sift_down(&mut self, mut pos: usize) {
        let len = self.heap.len();
        let slot_idx = self.heap[pos];
        let key = self.slots[slot_idx as usize].agg.evict_key();
        loop {
            let left = (pos << 1) + 1;
            if left >= len {
                break;
            }
            let right = left + 1;
            let mut best = left;
            let mut best_slot = self.heap[left];
            let mut best_key = self.slots[best_slot as usize].agg.evict_key();
            if right < len {
                let right_slot = self.heap[right];
                let right_key = self.slots[right_slot as usize].agg.evict_key();
                if right_key < best_key {
                    best = right;
                    best_slot = right_slot;
                    best_key = right_key;
                }
            }
            if key <= best_key {
                break;
            }
            self.heap[pos] = best_slot;
            self.slots[best_slot as usize].heap_pos = pos as u16;
            pos = best;
        }
        self.heap[pos] = slot_idx;
        self.slots[slot_idx as usize].heap_pos = pos as u16;
    }

    #[inline]
    fn add_run(&mut self, prefix: &str, objects: usize, bytes: u64) {
        self.total_objects += objects;
        self.total_bytes = self.total_bytes.saturating_add(bytes);
        if let Some(&slot_idx) = self.index.get(prefix) {
            let slot = &mut self.slots[slot_idx as usize];
            slot.agg.est_objects = slot.agg.est_objects.saturating_add(objects);
            slot.agg.objects += objects;
            slot.agg.bytes = slot.agg.bytes.saturating_add(bytes);
            let hp = slot.heap_pos as usize;
            self.sift_down(hp);
            return;
        }
        if self.slots.len() < PREFIX_SKETCH_CAPACITY {
            let slot_idx = self.slots.len() as u16;
            let hp = self.heap.len();
            self.slots.push(PrefixSlot {
                prefix: prefix.to_owned(),
                agg: PrefixAggregate {
                    est_objects: objects,
                    objects,
                    bytes,
                },
                heap_pos: hp as u16,
            });
            self.heap.push(slot_idx);
            self.index.insert(prefix.to_owned(), slot_idx);
            self.sift_up(hp);
            return;
        }
        // Classic Space-Saving (Metwally et al.): O(1) victim lookup at heap[0],
        // reuse both String allocations in place, then O(log 256) sift_down.
        let victim_idx = self.heap[0];
        let victim = &mut self.slots[victim_idx as usize];
        let min_est = victim.agg.est_objects;
        let mut key_buf = match self.index.remove_entry(victim.prefix.as_str()) {
            Some((mut k, _)) => {
                k.clear();
                k.push_str(prefix);
                k
            }
            None => prefix.to_owned(),
        };
        key_buf.shrink_to(key_buf.len().max(64));
        victim.prefix.clear();
        victim.prefix.push_str(prefix);
        victim.prefix.shrink_to(victim.prefix.len().max(64));
        victim.agg = PrefixAggregate {
            est_objects: min_est.saturating_add(objects),
            objects,
            bytes,
        };
        self.index.insert(key_buf, victim_idx);
        self.sift_down(0);
    }

    fn rebuild_from_entries(
        &mut self,
        entries: impl IntoIterator<Item = (String, PrefixAggregate)>,
    ) {
        self.slots.clear();
        self.heap.clear();
        self.index.clear();
        for (prefix, agg) in entries {
            let slot_idx = self.slots.len() as u16;
            self.index.insert(prefix.clone(), slot_idx);
            self.slots.push(PrefixSlot {
                prefix,
                agg,
                heap_pos: slot_idx,
            });
            self.heap.push(slot_idx);
        }
        // Floyd bottom-up heapify in O(K).
        for pos in (0..self.heap.len() / 2).rev() {
            self.sift_down(pos);
        }
    }

    /// Parallel Space-Saving merge (Cafaro et al.): preserves the upper-bound
    /// heavy-hitter guarantee across independent worker sketches.
    fn merge(&mut self, other: PrefixStats) {
        self.total_objects += other.total_objects;
        self.total_bytes = self.total_bytes.saturating_add(other.total_bytes);
        if self.slots.is_empty() {
            self.slots = other.slots;
            self.heap = other.heap;
            self.index = other.index;
            return;
        }
        if other.slots.is_empty() {
            return;
        }
        let min_self = self.min_est();
        let min_other = other.min_est();

        // Keys only in `self` receive `min_other` as their conservative upper
        // bound from `other`; keys present in both sum both estimates and exact counts.
        let mut merged: HashMap<String, PrefixAggregate, foldhash::fast::RandomState> =
            HashMap::with_capacity_and_hasher(
                self.slots.len() + other.slots.len(),
                foldhash::fast::RandomState::default(),
            );
        for slot in self.slots.drain(..) {
            let mut agg = slot.agg;
            agg.est_objects = agg.est_objects.saturating_add(min_other);
            merged.insert(slot.prefix, agg);
        }
        for slot in other.slots {
            if let Some(entry) = merged.get_mut(&slot.prefix) {
                // Subtract the placeholder `min_other` before adding the exact `agg.est_objects`.
                entry.est_objects = entry
                    .est_objects
                    .saturating_sub(min_other)
                    .saturating_add(slot.agg.est_objects);
                entry.objects += slot.agg.objects;
                entry.bytes = entry.bytes.saturating_add(slot.agg.bytes);
            } else {
                merged.insert(
                    slot.prefix,
                    PrefixAggregate {
                        est_objects: slot.agg.est_objects.saturating_add(min_self),
                        objects: slot.agg.objects,
                        bytes: slot.agg.bytes,
                    },
                );
            }
        }
        if merged.len() > PREFIX_SKETCH_CAPACITY {
            let mut ranked: Vec<(String, PrefixAggregate)> = merged.into_iter().collect();
            let cmp = |a: &(String, PrefixAggregate), b: &(String, PrefixAggregate)| {
                b.1.est_objects
                    .cmp(&a.1.est_objects)
                    .then_with(|| b.1.objects.cmp(&a.1.objects))
                    .then_with(|| b.1.bytes.cmp(&a.1.bytes))
                    .then_with(|| a.0.cmp(&b.0))
            };
            ranked.select_nth_unstable_by(PREFIX_SKETCH_CAPACITY, cmp);
            ranked.truncate(PREFIX_SKETCH_CAPACITY);
            self.rebuild_from_entries(ranked);
        } else {
            self.rebuild_from_entries(merged);
        }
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
    let max_in_flight = std::thread::available_parallelism()
        .map_or(2, |n| n.get())
        .clamp(2, 6);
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
    .with_max_in_flight(max_in_flight)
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

const NDJSON_POOL_MAX_BUF_BYTES: usize = 4 * 1024 * 1024;
type NdjsonBufPool = Arc<std::sync::Mutex<Vec<Vec<u8>>>>;

fn recycle_ndjson_buf(pool: &NdjsonBufPool, mut buf: Vec<u8>, max_bufs: usize) {
    buf.clear();
    if buf.capacity() > NDJSON_POOL_MAX_BUF_BYTES {
        buf.shrink_to(STDOUT_COALESCE_BYTES + 128 * 1024);
    }
    if let Ok(mut guard) = pool.lock()
        && guard.len() < max_bufs
    {
        guard.push(buf);
    }
}

trait NdjsonSink {
    async fn write_buf(&mut self, buf: Vec<u8>, stats: ListStreamingStats) -> Result<(), ()>;
    async fn finish(&mut self) -> Result<ListStreamingStats, (String, ListStreamingStats)>;
}

/// Stream a list run as NDJSON rows on stdout via a dedicated blocking
/// `StdoutLock` thread (avoids `tokio::io::stdout()` double buffering).
pub async fn data_map_task_list_stdout(ctx: DataMapContext) {
    struct BlockingStdout {
        tx: Option<tokio::sync::mpsc::Sender<(Vec<u8>, ListStreamingStats)>>,
        handle: Option<tokio::task::JoinHandle<(ListStreamingStats, Result<(), std::io::Error>)>>,
        confirmed: ListStreamingStats,
    }
    impl BlockingStdout {
        fn new(pool: NdjsonBufPool, max_bufs: usize) -> Self {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<(Vec<u8>, ListStreamingStats)>(8);
            let handle = tokio::task::spawn_blocking(move || {
                use std::io::Write;
                let stdout = std::io::stdout();
                let mut lock = stdout.lock();
                let mut written = ListStreamingStats::default();
                while let Some((buf, stats)) = rx.blocking_recv() {
                    if !buf.is_empty()
                        && let Err(e) = lock.write_all(&buf)
                    {
                        recycle_ndjson_buf(&pool, buf, max_bufs);
                        return (written, Err(e));
                    }
                    written.add(&stats);
                    recycle_ndjson_buf(&pool, buf, max_bufs);
                }
                match lock.flush() {
                    Ok(()) => (written, Ok(())),
                    Err(e) => (written, Err(e)),
                }
            });
            Self {
                tx: Some(tx),
                handle: Some(handle),
                confirmed: ListStreamingStats::default(),
            }
        }
        async fn finish_handle(
            &mut self,
        ) -> Result<ListStreamingStats, (String, ListStreamingStats)> {
            self.tx.take();
            if let Some(h) = self.handle.take() {
                match h.await {
                    Ok((written, Ok(()))) => {
                        self.confirmed = written;
                        Ok(written)
                    }
                    Ok((written, Err(e))) => {
                        self.confirmed = written;
                        Err((e.to_string(), written))
                    }
                    Err(e) => Err((format!("stdout task failed: {e}"), self.confirmed)),
                }
            } else {
                Ok(self.confirmed)
            }
        }
    }
    impl NdjsonSink for BlockingStdout {
        async fn write_buf(&mut self, buf: Vec<u8>, stats: ListStreamingStats) -> Result<(), ()> {
            let Some(tx) = &self.tx else {
                log::error!("Stdout write error: stdout writer closed");
                return Err(());
            };
            if tx.send((buf, stats)).await.is_err() {
                let err = self.finish_handle().await;
                log::error!(
                    "Stdout write error: {}",
                    err.err()
                        .map(|(m, _)| m)
                        .unwrap_or_else(|| "stdout broken pipe".into())
                );
                return Err(());
            }
            Ok(())
        }
        async fn finish(&mut self) -> Result<ListStreamingStats, (String, ListStreamingStats)> {
            self.finish_handle().await
        }
    }

    run_ndjson_pipeline_with_pool(ctx, BlockingStdout::new).await;
}

/// Per-second `"YYYY-MM-DDTHH:MM:SS.` prefix cache (leading quote folded in)
/// for `push_rfc3339_millis_quoted_cached`: rows in a listing overwhelmingly
/// cluster in time, avoiding calendar math and division per row.
struct DatePrefixCache {
    day: i64,
    sec: u64,
    prefix: [u8; 21],
}

impl Default for DatePrefixCache {
    fn default() -> Self {
        Self {
            day: i64::MIN,
            sec: u64::MAX,
            prefix: *b"\"1970-01-01T00:00:00.",
        }
    }
}

const STDOUT_COALESCE_BYTES: usize = 512 * 1024;
const NDJSON_DISPATCH_ROWS: usize = 4096;

struct FormattedNdjsonChunk {
    seq: u64,
    buf: Vec<u8>,
    stats: ListStreamingStats,
}

#[cfg(test)]
async fn run_ndjson_pipeline<S: NdjsonSink>(ctx: DataMapContext, sink: S) {
    run_ndjson_pipeline_with_pool(ctx, move |_, _| sink).await;
}

/// Multi-core NDJSON formatting pipeline: `W` parallel workers format batches
/// into recycled 512 KiB buffers with thread-local `DatePrefixCache` and
/// `PrefixStats`, while `sink` writes formatted buffers sequentially in exact
/// arrival order.
async fn run_ndjson_pipeline_with_pool<S, F>(ctx: DataMapContext, make_sink: F)
where
    S: NdjsonSink,
    F: FnOnce(NdjsonBufPool, usize) -> S,
{
    ctx.start();
    info!("Data Map Task — list stdout started");

    let started_at = Instant::now();
    let workers = std::thread::available_parallelism()
        .map_or(1, |n| n.get())
        .clamp(1, 8);
    let pool_cap = workers * 2 + 4;
    let buf_pool: NdjsonBufPool = Arc::new(std::sync::Mutex::new(Vec::with_capacity(pool_cap)));
    let mut sink = make_sink(Arc::clone(&buf_pool), pool_cap);

    // Channel of formatted 512 KiB buffers ready for sequential I/O write,
    // paired with a lazy buffer recycling pool (buffers are allocated on
    // demand rather than pre-allocating 16+ MiB up front on small buckets).
    let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<FormattedNdjsonChunk>(workers * 2 + 2);
    // Bound total in-flight batches across workers + reorder map to prevent
    // unbounded reorder buffering if one worker stalls on a slow batch.
    let inflight_budget = Arc::new(tokio::sync::Semaphore::new(workers * 2));

    let mut worker_txs: Vec<tokio::sync::mpsc::Sender<(u64, Vec<ObjectPage>)>> =
        Vec::with_capacity(workers);
    let mut worker_handles: Vec<tokio::task::JoinHandle<Result<PrefixStats, String>>> =
        Vec::with_capacity(workers);

    for _ in 0..workers {
        let (w_tx, mut w_rx) = tokio::sync::mpsc::channel::<(u64, Vec<ObjectPage>)>(2);
        let out_tx_w = out_tx.clone();
        let pool_w = Arc::clone(&buf_pool);
        let handle = tokio::task::spawn_blocking(move || {
            let mut prefix_stats = PrefixStats::default();
            let mut prefix_folder = PrefixRunFolder::default();
            let mut date_cache = DatePrefixCache::default();
            let take_buf = || -> Vec<u8> {
                pool_w
                    .lock()
                    .ok()
                    .and_then(|mut g| g.pop())
                    .unwrap_or_else(|| Vec::with_capacity(STDOUT_COALESCE_BYTES + 128 * 1024))
            };
            while let Some((seq, pages)) = w_rx.blocking_recv() {
                let mut buf = take_buf();
                buf.clear();
                let est_bytes: usize = pages
                    .iter()
                    .map(|p| p.key_data.len().saturating_add(p.len().saturating_mul(176)))
                    .sum();
                buf.reserve(est_bytes.min(NDJSON_POOL_MAX_BUF_BYTES));
                let mut chunk_stats = ListStreamingStats::default();
                for page in pages {
                    if !format_list_stdout_batch(
                        &mut prefix_stats,
                        &mut prefix_folder,
                        &mut chunk_stats,
                        &mut buf,
                        &mut date_cache,
                        page,
                    ) {
                        return Err("NDJSON formatting failed on batch".to_string());
                    }
                }
                if out_tx_w
                    .blocking_send(FormattedNdjsonChunk {
                        seq,
                        buf,
                        stats: chunk_stats,
                    })
                    .is_err()
                {
                    break;
                }
            }
            prefix_folder.flush(&mut prefix_stats);
            Ok(prefix_stats)
        });
        worker_txs.push(w_tx);
        worker_handles.push(handle);
    }
    drop(out_tx);

    // Dispatcher task drains `ctx.data_map_channel` (including buffered pages on
    // quit), coalesces immediately-available pages up to `NDJSON_DISPATCH_ROWS`,
    // and feeds formatting workers round-robin with monotonic sequence numbers.
    let g_state = ctx.g_state.clone();
    let mut rx_in = ctx.data_map_channel;
    let disp_g = g_state.clone();
    let disp_budget = Arc::clone(&inflight_budget);
    let dispatcher = tokio::spawn(async move {
        async fn dispatch(
            worker_txs: &[tokio::sync::mpsc::Sender<(u64, Vec<ObjectPage>)>],
            budget: &tokio::sync::Semaphore,
            rr: &mut usize,
            seq: &mut u64,
            pages: Vec<ObjectPage>,
        ) -> bool {
            let Ok(permit) = budget.acquire().await else {
                return false;
            };
            let n = worker_txs.len();
            let s = *seq;
            *seq += 1;
            let sent = if n == 1 {
                worker_txs[0].send((s, pages)).await.is_ok()
            } else {
                let mut pending = Some((s, pages));
                let mut dispatched = false;
                for off in 0..n {
                    let idx = (*rr + off) % n;
                    let item = pending.take().expect("pending batch");
                    match worker_txs[idx].try_send(item) {
                        Ok(()) => {
                            *rr = (idx + 1) % n;
                            dispatched = true;
                            break;
                        }
                        Err(tokio::sync::mpsc::error::TrySendError::Full(back)) => {
                            pending = Some(back);
                        }
                        Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                            return false;
                        }
                    }
                }
                if dispatched {
                    true
                } else if let Some(item) = pending {
                    let idx = *rr % n;
                    *rr = (idx + 1) % n;
                    worker_txs[idx].send(item).await.is_ok()
                } else {
                    true
                }
            };
            if sent {
                // Released by the consumer once `seq` is written in order.
                permit.forget();
            }
            sent
        }

        let mut rr = 0usize;
        let mut seq = 0u64;
        let mut overflow: Option<ObjectPage> = None;

        loop {
            let first = match overflow.take() {
                Some(p) => Some(p),
                None => rx_in.recv().await,
            };
            match first {
                Some(first) => {
                    let mut rows = first.len();
                    let mut pages = vec![first];
                    while rows < NDJSON_DISPATCH_ROWS {
                        match rx_in.try_recv() {
                            Ok(next) => {
                                if rows > 0
                                    && rows.saturating_add(next.len()) > NDJSON_DISPATCH_ROWS
                                {
                                    overflow = Some(next);
                                    break;
                                }
                                rows += next.len();
                                pages.push(next);
                            }
                            Err(_) => break,
                        }
                    }
                    if !dispatch(&worker_txs, &disp_budget, &mut rr, &mut seq, pages).await {
                        break;
                    }
                }
                None => break,
            }
            if disp_g.is_quit() || !disp_g.all_list_tasks_is_running() {
                close_and_drain_start(&mut rx_in);
                loop {
                    let first = match overflow.take() {
                        Some(p) => Some(p),
                        None => rx_in.recv().await,
                    };
                    let Some(first) = first else { break };
                    let mut rows = first.len();
                    let mut pages = vec![first];
                    while rows < NDJSON_DISPATCH_ROWS {
                        match rx_in.try_recv() {
                            Ok(next) => {
                                if rows > 0
                                    && rows.saturating_add(next.len()) > NDJSON_DISPATCH_ROWS
                                {
                                    overflow = Some(next);
                                    break;
                                }
                                rows += next.len();
                                pages.push(next);
                            }
                            Err(_) => break,
                        }
                    }
                    if !dispatch(&worker_txs, &disp_budget, &mut rr, &mut seq, pages).await {
                        break;
                    }
                }
                break;
            }
        }
        drop(worker_txs);
        seq
    });

    let mut queued_stats = ListStreamingStats::default();
    let mut write_failed = false;
    let mut last_heartbeat = Instant::now();
    let mut next_seq = 0u64;
    let mut reorder: std::collections::BTreeMap<u64, FormattedNdjsonChunk> =
        std::collections::BTreeMap::new();

    'outer: while let Some(chunk) = out_rx.recv().await {
        reorder.insert(chunk.seq, chunk);
        while let Some(ready) = reorder.remove(&next_seq) {
            next_seq += 1;
            inflight_budget.add_permits(1);
            let chunk_stats = ready.stats;
            match sink.write_buf(ready.buf, chunk_stats).await {
                Ok(()) => {
                    queued_stats.add(&chunk_stats);
                }
                Err(()) => {
                    write_failed = true;
                    break 'outer;
                }
            }
            if last_heartbeat.elapsed().as_secs() > core::DEFAULT_TASK_HEARTBEAT_INTERVAL_SECS {
                let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
                info!(
                    "Data Map Task — list stdout received batches {}, received objects {}, streamed rows {}, bytes {}, {:.0} objects/sec",
                    queued_stats.received_batches,
                    queued_stats.received_objects,
                    queued_stats.streamed_rows,
                    queued_stats.bytes_total,
                    queued_stats.received_objects as f64 / elapsed
                );
                last_heartbeat = Instant::now();
            }
        }
    }

    // Close output channel & budget semaphore so dispatcher/workers unblock immediately.
    drop(out_rx);
    inflight_budget.close();
    if write_failed {
        g_state.quit();
    }
    let mut worker_error: Option<String> = None;
    let dispatched_seqs = match dispatcher.await {
        Ok(sent) => Some(sent),
        Err(e) => {
            worker_error = Some(format!("NDJSON dispatcher task failed: {e}"));
            None
        }
    };
    let mut merged_prefix_stats = PrefixStats::default();
    for h in worker_handles {
        match h.await {
            Ok(Ok(ps)) => merged_prefix_stats.merge(ps),
            Ok(Err(e)) => {
                if worker_error.is_none() {
                    worker_error = Some(e);
                }
            }
            Err(e) => {
                if worker_error.is_none() {
                    worker_error = Some(format!("NDJSON worker task failed: {e}"));
                }
            }
        }
    }
    if write_failed {
        // Ensure the sink writer finishes draining and exposes strictly confirmed
        // write counts (excluding any buffered chunks that never hit stdout).
        let confirmed = match sink.finish().await {
            Ok(s) | Err((_, s)) => s,
        };
        record_list_stdout_metrics(&g_state, &PrefixStats::default(), &confirmed);
        g_state.note_output_error(
            "writing rows to stdout failed (a closed pipe, e.g. `| head`, or a \
             full disk); the rows streamed before it are complete"
                .to_string(),
        );
        g_state.inc_output_error();
        g_state.data_map_task_complete();
        return;
    }
    if let Some(err) = worker_error {
        g_state.quit();
        let confirmed = match sink.finish().await {
            Ok(s) | Err((_, s)) => s,
        };
        record_list_stdout_metrics(&g_state, &PrefixStats::default(), &confirmed);
        g_state.note_output_error(err);
        g_state.inc_output_error();
        g_state.data_map_task_complete();
        return;
    }
    if !reorder.is_empty() || dispatched_seqs.is_some_and(|sent| next_seq != sent) {
        g_state.quit();
        let confirmed = match sink.finish().await {
            Ok(s) | Err((_, s)) => s,
        };
        record_list_stdout_metrics(&g_state, &PrefixStats::default(), &confirmed);
        g_state.note_output_error(format!(
            "NDJSON pipeline exited with missing or buffered chunks (written {next_seq}, dispatched {:?}, buffered {})",
            dispatched_seqs,
            reorder.len()
        ));
        g_state.inc_output_error();
        g_state.data_map_task_complete();
        return;
    }
    let total_stats = match sink.finish().await {
        Ok(confirmed) => {
            g_state.set_list_output_complete();
            record_list_stdout_metrics(&g_state, &merged_prefix_stats, &confirmed);
            confirmed
        }
        Err((e, confirmed)) => {
            g_state.note_output_error(format!("stdout flush failed: {}", e));
            g_state.inc_output_error();
            // Do not leak worker-formatted prefix stats when stdout failed mid-drain.
            record_list_stdout_metrics(&g_state, &PrefixStats::default(), &confirmed);
            confirmed
        }
    };
    let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
    info!(
        "Data Map Task — list stdout complete: streamed rows {}, received batches {}, received objects {}, unique prefixes {}, bytes {}, elapsed {:.3}s, {:.0} objects/sec",
        total_stats.streamed_rows,
        total_stats.received_batches,
        total_stats.received_objects,
        merged_prefix_stats.len(),
        total_stats.bytes_total,
        elapsed,
        total_stats.received_objects as f64 / elapsed,
    );
    g_state.data_map_task_complete();
}

/// Stream a list run as NDJSON rows into `writer`.
pub async fn data_map_task_list_text_writer<W>(ctx: DataMapContext, writer: W)
where
    W: tokio::io::AsyncWrite + Unpin + Send,
{
    struct AsyncWriteSink<W> {
        writer: W,
        pool: NdjsonBufPool,
        max_bufs: usize,
        written: ListStreamingStats,
    }
    impl<W: tokio::io::AsyncWrite + Unpin + Send> NdjsonSink for AsyncWriteSink<W> {
        async fn write_buf(&mut self, buf: Vec<u8>, stats: ListStreamingStats) -> Result<(), ()> {
            let ok = flush_stdout_buf(&mut self.writer, &buf).await;
            recycle_ndjson_buf(&self.pool, buf, self.max_bufs);
            if ok {
                self.written.add(&stats);
                Ok(())
            } else {
                Err(())
            }
        }
        async fn finish(&mut self) -> Result<ListStreamingStats, (String, ListStreamingStats)> {
            match self.writer.flush().await {
                Ok(()) => Ok(self.written),
                Err(e) => Err((e.to_string(), self.written)),
            }
        }
    }
    run_ndjson_pipeline_with_pool(ctx, move |pool, max_bufs| AsyncWriteSink {
        writer,
        pool,
        max_bufs,
        written: ListStreamingStats::default(),
    })
    .await;
}

async fn ingest_list_streaming_batch<W: crate::utils::AsyncByteSink>(
    parquet: &mut crate::utils::AsyncParquetOutput<W>,
    prefix_stats: &mut PrefixStats,
    folder: &mut PrefixRunFolder,
    stats: &mut ListStreamingStats,
    batch: ObjectPage,
) -> Result<(), String> {
    let n = batch.len();
    stats.received_batches += 1;
    stats.received_objects += n;

    let mut bytes = 0u64;
    let mut non_folders = 0usize;
    if batch.page_hints & core::PAGE_HINT_NULL_ETAG == 0 {
        non_folders = n;
        for i in 0..n {
            let size = batch.size(i);
            bytes = bytes.saturating_add(size);
            folder.add(prefix_stats, core::key_prefix(batch.key(i)), size);
        }
    } else {
        for i in 0..n {
            let size = batch.size(i);
            bytes = bytes.saturating_add(size);
            if !batch.is_common_prefix_at(i) {
                non_folders += 1;
                folder.add(prefix_stats, core::key_prefix(batch.key(i)), size);
            }
        }
    }
    let written = parquet.write_list_page(batch).await?;
    stats.non_folder_objects += non_folders;
    stats.bytes_total = stats.bytes_total.saturating_add(bytes);
    stats.streamed_rows += written;
    Ok(())
}

fn format_list_stdout_batch(
    prefix_stats: &mut PrefixStats,
    folder: &mut PrefixRunFolder,
    stats: &mut ListStreamingStats,
    out: &mut Vec<u8>,
    date_cache: &mut DatePrefixCache,
    batch: ObjectPage,
) -> bool {
    let n = batch.len();
    stats.received_batches += 1;
    stats.received_objects += n;

    let expected = batch
        .key_data
        .len()
        .saturating_add(n.saturating_mul(176))
        .min(NDJSON_POOL_MAX_BUF_BYTES);
    out.reserve(expected);
    let mut bytes = 0u64;

    // Hoist per-page metadata invariants out of the tight per-row loop (99.9% of buckets).
    const SLOW_HINTS: u8 = core::PAGE_HINT_NULL_ETAG
        | core::PAGE_HINT_ZERO_LM
        | core::PAGE_HINT_ZERO_SC
        | core::PAGE_HINT_EXTRA_SC
        | core::PAGE_HINT_SUMMARY;
    if !batch.versioned && (batch.page_hints & SLOW_HINTS) == 0 && batch.etag_other.is_none() {
        let mut ints = itoa::Buffer::new();
        let sizes = &batch.sizes;
        let lms = &batch.last_modified;
        let parts = &batch.etag_parts;
        let scs = batch.storage_class_slice();
        for i in 0..n {
            let key = batch.key(i);
            let size = sizes[i];
            folder.add(prefix_stats, core::key_prefix(key), size);
            bytes = bytes.saturating_add(size);

            out.extend_from_slice(b"{\"key\":");
            if let Err(e) = push_json_str(out, key) {
                log::error!("NDJSON serialization error for '{}': {}", key, e);
                return false;
            }
            out.extend_from_slice(b",\"size\":");
            out.extend_from_slice(ints.format(size).as_bytes());
            out.extend_from_slice(b",\"last_modified\":");
            push_rfc3339_millis_quoted_cached(out, lms[i] as u64, date_cache);
            out.extend_from_slice(b",\"etag\":");
            push_md5_etag_quoted(out, batch.etag_md5_at(i), parts[i] as u32, &mut ints);
            out.extend_from_slice(b",\"storage_class\":");
            out.extend_from_slice(core::KNOWN_STORAGE_CLASS_JSON[scs[i] as usize]);
            out.extend_from_slice(b"}\n");
        }
        stats.non_folder_objects += n;
        stats.streamed_rows += n;
        stats.bytes_total = stats.bytes_total.saturating_add(bytes);
        return true;
    }

    let no_folders = batch.page_hints & core::PAGE_HINT_NULL_ETAG == 0;
    let mut non_folders = 0usize;
    for i in 0..n {
        let key = batch.key(i);
        let size = batch.size(i);
        if no_folders || !batch.is_common_prefix_at(i) {
            non_folders += 1;
            folder.add(prefix_stats, core::key_prefix(key), size);
        }
        bytes = bytes.saturating_add(size);

        if let Err(e) = render_text_row_at(out, &batch, i, date_cache) {
            log::error!("NDJSON serialization error for '{}': {}", key, e);
            return false;
        }
    }

    stats.non_folder_objects += non_folders;
    stats.streamed_rows += n;
    stats.bytes_total = stats.bytes_total.saturating_add(bytes);
    true
}

async fn flush_stdout_buf<W: tokio::io::AsyncWrite + Unpin + Send>(
    writer: &mut W,
    out: &[u8],
) -> bool {
    if out.is_empty() {
        return true;
    }
    if let Err(e) = writer.write_all(out).await {
        if e.kind() == std::io::ErrorKind::BrokenPipe {
            log::error!(
                "Stdout closed by its reader (e.g. `| head`); stopping the listing. \
                 The output is partial and the run is reported as failed."
            );
        } else {
            log::error!("Stdout write error: {}", e);
        }
        return false;
    }
    true
}

/// SWAR 8-byte check: returns `true` iff any byte in `w` is `< 0x20`, `"` (`0x22`),
/// or `\` (`0x5C`). Valid multi-byte UTF-8 (`>= 0x80`) never triggers a false positive.
#[inline]
fn word_needs_json_escape(w: u64) -> bool {
    const LOW_ONES: u64 = 0x0101_0101_0101_0101;
    const HIGH_BITS: u64 = 0x8080_8080_8080_8080;
    let has_ctrl = (!w & w.wrapping_sub(0x2020_2020_2020_2020)) & HIGH_BITS;
    let xq = w ^ 0x2222_2222_2222_2222;
    let has_quote = xq.wrapping_sub(LOW_ONES) & !xq & HIGH_BITS;
    let xs = w ^ 0x5c5c_5c5c_5c5c_5c5c;
    let has_slash = xs.wrapping_sub(LOW_ONES) & !xs & HIGH_BITS;
    (has_ctrl | has_quote | has_slash) != 0
}

/// Write a JSON string literal: SWAR 8-byte fast path for strings without
/// control bytes, `"` or `\`, falling back to `serde_json::to_writer` only
/// when escaping is needed.
#[inline]
fn push_json_str(out: &mut Vec<u8>, s: &str) -> Result<(), serde_json::Error> {
    let bytes = s.as_bytes();
    let (chunks, remainder) = bytes.as_chunks::<8>();
    for &ch in chunks {
        if word_needs_json_escape(u64::from_ne_bytes(ch)) {
            return serde_json::to_writer(&mut *out, s);
        }
    }
    for &b in remainder {
        if b < 0x20 || b == b'"' || b == b'\\' {
            return serde_json::to_writer(&mut *out, s);
        }
    }
    out.push(b'"');
    out.extend_from_slice(bytes);
    out.push(b'"');
    Ok(())
}

static HEX_PAIRS: &[u8; 512] = b"\
000102030405060708090a0b0c0d0e0f\
101112131415161718191a1b1c1d1e1f\
202122232425262728292a2b2c2d2e2f\
303132333435363738393a3b3c3d3e3f\
404142434445464748494a4b4c4d4e4f\
505152535455565758595a5b5c5d5e5f\
606162636465666768696a6b6c6d6e6f\
707172737475767778797a7b7c7d7e7f\
808182838485868788898a8b8c8d8e8f\
909192939495969798999a9b9c9d9e9f\
a0a1a2a3a4a5a6a7a8a9aaabacadaeaf\
b0b1b2b3b4b5b6b7b8b9babbbcbdbebf\
c0c1c2c3c4c5c6c7c8c9cacbcccdcecf\
d0d1d2d3d4d5d6d7d8d9dadbdcdddedf\
e0e1e2e3e4e5e6e7e8e9eaebecedeeef\
f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff";

static TWO_DIGITS: &[u8; 200] = b"\
00010203040506070809\
10111213141516171819\
20212223242526272829\
30313233343536373839\
40414243444546474849\
50515253545556575859\
60616263646566676869\
70717273747576777879\
80818283848586878889\
90919293949596979899";

#[inline]
fn push_md5_etag_quoted(out: &mut Vec<u8>, md5: &[u8; 16], parts: u32, ints: &mut itoa::Buffer) {
    let mut hex = [0u8; 34];
    hex[0] = b'"';
    for (i, &b) in md5.iter().enumerate() {
        let p = (b as usize) * 2;
        hex[1 + i * 2] = HEX_PAIRS[p];
        hex[2 + i * 2] = HEX_PAIRS[p + 1];
    }
    if parts == 0 {
        hex[33] = b'"';
        out.extend_from_slice(&hex);
    } else {
        out.extend_from_slice(&hex[..33]);
        out.push(b'-');
        out.extend_from_slice(ints.format(parts).as_bytes());
        out.push(b'"');
    }
}

/// Render row `idx` of a columnar `ObjectPage` directly to NDJSON with zero
/// `ObjectProps` materialization, pre-quoted storage classes, and direct ETag
/// / timestamp writing into `out`.
#[inline]
fn render_text_row_at(
    out: &mut Vec<u8>,
    batch: &ObjectPage,
    idx: usize,
    date_cache: &mut DatePrefixCache,
) -> Result<(), serde_json::Error> {
    let key = batch.key(idx);
    out.reserve(key.len() + 192);
    let mut ints = itoa::Buffer::new();
    out.extend_from_slice(b"{\"key\":");
    push_json_str(out, key)?;
    out.extend_from_slice(b",\"size\":");
    out.extend_from_slice(ints.format(batch.size(idx)).as_bytes());
    out.extend_from_slice(b",\"last_modified\":");
    let lm = if batch.is_summary() {
        0
    } else {
        batch.last_modified_millis(idx).max(0) as u64
    };
    match lm {
        0 => out.extend_from_slice(b"null"),
        ms => push_rfc3339_millis_quoted_cached(out, ms, date_cache),
    }
    out.extend_from_slice(b",\"etag\":");
    if batch.is_summary() || batch.is_common_prefix_at(idx) {
        out.extend_from_slice(b"null");
    } else if batch.page_hints & core::PAGE_HINT_NULL_ETAG == 0 && batch.etag_other.is_none() {
        push_md5_etag_quoted(
            out,
            batch.etag_md5_at(idx),
            batch.etag_parts_at(idx) as u32,
            &mut ints,
        );
    } else if let Some(other) = batch.etag_other_at(idx) {
        push_json_str(out, other)?;
    } else {
        let md5 = batch.etag_md5_at(idx);
        let parts = batch.etag_parts_at(idx);
        if parts == 0 && u128::from_ne_bytes(*md5) == 0 && !batch.is_zero_md5_at(idx) {
            out.extend_from_slice(b"null");
        } else {
            push_md5_etag_quoted(out, md5, parts as u32, &mut ints);
        }
    }
    out.extend_from_slice(b",\"storage_class\":");
    let sc_code = batch.storage_class_slice().get(idx).copied().unwrap_or(0);
    if (sc_code as usize) < core::KNOWN_STORAGE_CLASS_JSON.len() {
        out.extend_from_slice(core::KNOWN_STORAGE_CLASS_JSON[sc_code as usize]);
    } else {
        match batch.storage_class_name_at(idx) {
            None => out.extend_from_slice(b"null"),
            Some(name) => push_json_str(out, &name)?,
        }
    }
    if batch.versioned {
        out.extend_from_slice(b",\"version_id\":");
        match batch.version_id_at(idx) {
            None => out.extend_from_slice(b"null"),
            Some(id) => push_json_str(out, id)?,
        }
        out.extend_from_slice(if batch.is_latest_at(idx) {
            b",\"is_latest\":true"
        } else {
            b",\"is_latest\":false"
        });
        out.extend_from_slice(if batch.is_delete_marker_at(idx) {
            b",\"is_delete_marker\":true"
        } else {
            b",\"is_delete_marker\":false"
        });
    }
    out.extend_from_slice(b"}\n");
    Ok(())
}

#[cfg(test)]
fn render_text_row(
    out: &mut Vec<u8>,
    key: &str,
    props: &ObjectProps,
    date_cache: &mut DatePrefixCache,
) -> Result<(), serde_json::Error> {
    let mut page = ObjectPage::with_capacity(1, key.len());
    page.push(key, props.clone());
    render_text_row_at(out, &page, 0, date_cache)
}

#[inline]
fn update_date_prefix_cache(secs: u64, cache: &mut DatePrefixCache) {
    let days = (secs / 86_400) as i64;
    let rem = (secs % 86_400) as usize;
    if days != cache.day {
        let z = days + 719_468;
        let era = z.div_euclid(146_097);
        let doe = z - era * 146_097;
        let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let day = (doy - (153 * mp + 2) / 5 + 1) as usize;
        let month = (if mp < 10 { mp + 3 } else { mp - 9 }) as usize;
        let year = (yoe + era * 400 + i64::from(month <= 2)).clamp(0, 9999) as usize;
        let hi = (year / 100) * 2;
        let lo = (year % 100) * 2;
        let mo = month * 2;
        let dy = day * 2;
        cache.prefix[1] = TWO_DIGITS[hi];
        cache.prefix[2] = TWO_DIGITS[hi + 1];
        cache.prefix[3] = TWO_DIGITS[lo];
        cache.prefix[4] = TWO_DIGITS[lo + 1];
        cache.prefix[5] = b'-';
        cache.prefix[6] = TWO_DIGITS[mo];
        cache.prefix[7] = TWO_DIGITS[mo + 1];
        cache.prefix[8] = b'-';
        cache.prefix[9] = TWO_DIGITS[dy];
        cache.prefix[10] = TWO_DIGITS[dy + 1];
        cache.prefix[11] = b'T';
        cache.day = days;
    }
    let h = (rem / 3600) * 2;
    let m = ((rem / 60) % 60) * 2;
    let s = (rem % 60) * 2;
    cache.prefix[12] = TWO_DIGITS[h];
    cache.prefix[13] = TWO_DIGITS[h + 1];
    cache.prefix[14] = b':';
    cache.prefix[15] = TWO_DIGITS[m];
    cache.prefix[16] = TWO_DIGITS[m + 1];
    cache.prefix[17] = b':';
    cache.prefix[18] = TWO_DIGITS[s];
    cache.prefix[19] = TWO_DIGITS[s + 1];
    cache.prefix[20] = b'.';
    cache.sec = secs;
}

/// `"YYYY-MM-DDTHH:MM:SS.mmmZ"` (quotes folded in) directly into `out`.
#[inline]
fn push_rfc3339_millis_quoted_cached(out: &mut Vec<u8>, ms: u64, cache: &mut DatePrefixCache) {
    let secs = ms / 1000;
    if secs != cache.sec {
        update_date_prefix_cache(secs, cache);
    }
    let frac = (ms % 1000) as usize;
    let lo2 = (frac % 100) * 2;
    out.extend_from_slice(&cache.prefix);
    out.extend_from_slice(&[
        b'0' + (frac / 100) as u8,
        TWO_DIGITS[lo2],
        TWO_DIGITS[lo2 + 1],
        b'Z',
        b'"',
    ]);
}

#[cfg(test)]
fn push_rfc3339_millis_cached(out: &mut Vec<u8>, ms: u64, cache: &mut DatePrefixCache) {
    let secs = ms / 1000;
    if secs != cache.sec {
        update_date_prefix_cache(secs, cache);
    }
    let frac = (ms % 1000) as usize;
    let lo2 = (frac % 100) * 2;
    out.extend_from_slice(&cache.prefix[1..]);
    out.extend_from_slice(&[
        b'0' + (frac / 100) as u8,
        TWO_DIGITS[lo2],
        TWO_DIGITS[lo2 + 1],
        b'Z',
    ]);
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

/// Prefix accounting that coalesces runs of equal prefixes. Listing batches
/// arrive in S3 key order, so consecutive objects overwhelmingly share a
/// prefix; folding a whole run into one sketch update replaces the per-object
/// hash lookup with a per-object string compare against a reused buffer.
/// Callers must `flush` after their batch loop.
#[derive(Default)]
struct PrefixRunFolder {
    prefix: String,
    objects: usize,
    bytes: u64,
}

impl PrefixRunFolder {
    fn add(&mut self, prefix_stats: &mut PrefixStats, prefix: &str, size: u64) {
        if self.objects > 0
            && self.prefix.len() == prefix.len()
            && (prefix.is_empty() || self.prefix == prefix)
        {
            self.objects += 1;
            self.bytes = self.bytes.saturating_add(size);
            return;
        }
        self.flush(prefix_stats);
        self.prefix.clear();
        self.prefix.push_str(prefix);
        self.objects = 1;
        self.bytes = size;
    }

    fn flush(&mut self, prefix_stats: &mut PrefixStats) {
        if self.objects == 0 {
            return;
        }
        prefix_stats.add_run(self.prefix.as_str(), self.objects, self.bytes);
        self.objects = 0;
        self.bytes = 0;
    }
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
        top_prefixes: top_prefixes(prefix_stats, TOP_PREFIXES),
        parts,
        diff: None,
    }
}

/// How many prefixes the result lists under `top_prefixes`.
const TOP_PREFIXES: usize = 10;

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

fn top_prefixes(prefix_stats: &PrefixStats, limit: usize) -> Vec<core::PrefixMetric> {
    let mut entries: Vec<(&str, usize, u64)> = prefix_stats
        .slots
        .iter()
        .map(|slot| (slot.prefix.as_str(), slot.agg.objects, slot.agg.bytes))
        .collect();
    let rank = |a: &(&str, usize, u64), b: &(&str, usize, u64)| {
        b.1.cmp(&a.1)
            .then_with(|| b.2.cmp(&a.2))
            .then_with(|| a.0.cmp(b.0))
    };
    let limit = limit.min(entries.len());
    if limit < entries.len() {
        entries.select_nth_unstable_by(limit, rank);
        entries.truncate(limit);
    }
    entries.sort_unstable_by(rank);
    entries
        .into_iter()
        .map(|(prefix, objects, bytes)| core::PrefixMetric {
            prefix: prefix.to_string(),
            objects,
            bytes,
        })
        .collect()
}

// ── Streaming diff (merge-join) ────────────────────────────

/// One side of a `DiffStreamSides` merge: either a live `SegmentOrder` or a
/// fixed sequence of receivers (used by tests and benchmarks).
pub enum DiffSideSource {
    Order(Arc<SegmentOrder>),
    Receivers(std::collections::VecDeque<tokio::sync::mpsc::Receiver<ObjectPage>>),
}

impl From<Arc<SegmentOrder>> for DiffSideSource {
    fn from(order: Arc<SegmentOrder>) -> Self {
        Self::Order(order)
    }
}

/// The two diff sides: each side's segments in key order (see
/// `segment_order`), read one after another as one ascending stream.
pub struct DiffStreamSides {
    pub left: DiffSideSource,
    pub right: DiffSideSource,
    /// Each side's listing prefix: keys are compared, and written, relative
    /// to it, so `s3://a/x/` diffs against `s3://b/y/` key by key.
    pub left_prefix: String,
    pub right_prefix: String,
}

impl DiffStreamSides {
    /// Sides over fixed receivers, in order (tests, benchmarks).
    pub fn from_receivers(
        left: Vec<tokio::sync::mpsc::Receiver<ObjectPage>>,
        right: Vec<tokio::sync::mpsc::Receiver<ObjectPage>>,
    ) -> Self {
        Self {
            left: DiffSideSource::Receivers(left.into()),
            right: DiffSideSource::Receivers(right.into()),
            left_prefix: String::new(),
            right_prefix: String::new(),
        }
    }
}

enum SideRx {
    Order {
        order: Arc<SegmentOrder>,
        current: Option<usize>,
        rx: Option<tokio::sync::mpsc::UnboundedReceiver<ObjectPage>>,
    },
    Receivers {
        queue: std::collections::VecDeque<tokio::sync::mpsc::Receiver<ObjectPage>>,
        rx: Option<tokio::sync::mpsc::Receiver<ObjectPage>>,
    },
    Range(tokio::sync::mpsc::Receiver<ObjectPage>),
}

struct DiffSideStream {
    source: SideRx,
    buf: ObjectPage,
    cursor: usize,
    /// Next already-validated batch peeked when `cursor` reaches the final row
    /// of `buf`, ensuring cross-batch duplicate keys consistently keep the
    /// latest entry without holding extra pages during normal iteration.
    staged: Option<ObjectPage>,
    closed: bool,
    last_key: Option<String>,
    name: &'static str,
    received_batches: usize,
    received_objects: usize,
    /// Time the merge spent waiting for this side's listing.
    waited: std::time::Duration,
    /// One range of a diff (`merge_range`): no wait report per range.
    quiet: bool,
}

impl Drop for DiffSideStream {
    fn drop(&mut self) {
        if let SideRx::Order { order, .. } = &self.source {
            order.close();
        }
        if self.quiet {
            return;
        }
        log::info!(
            "Diff merge: waited {:.1}s for the {} listing ({} batches)",
            self.waited.as_secs_f64(),
            self.name,
            self.received_batches
        );
    }
}

impl DiffSideStream {
    fn new(side: DiffSideSource, name: &'static str) -> Self {
        let source = match side {
            DiffSideSource::Order(order) => {
                let current = order.first();
                let rx = current.and_then(|id| order.take_receiver(id));
                SideRx::Order { order, current, rx }
            }
            DiffSideSource::Receivers(mut queue) => {
                let rx = queue.pop_front();
                SideRx::Receivers { queue, rx }
            }
        };
        Self {
            source,
            buf: ObjectPage::new(),
            cursor: 0,
            staged: None,
            closed: false,
            last_key: None,
            name,
            received_batches: 0,
            received_objects: 0,
            waited: std::time::Duration::ZERO,
            quiet: false,
        }
    }

    /// One side of one diff range: direct channel without `SegmentOrder` overhead.
    fn of_range(rx: tokio::sync::mpsc::Receiver<ObjectPage>, name: &'static str) -> Self {
        Self {
            source: SideRx::Range(rx),
            buf: ObjectPage::new(),
            cursor: 0,
            staged: None,
            closed: false,
            last_key: None,
            name,
            received_batches: 0,
            received_objects: 0,
            waited: std::time::Duration::ZERO,
            quiet: true,
        }
    }

    #[inline]
    fn has_buffered(&self) -> bool {
        self.cursor < self.buf.len()
    }

    /// Number of rows in `self.buf` whose keys are guaranteed not to be
    /// superseded by the first row of the next batch.
    #[inline]
    fn safe_len(&self) -> usize {
        if self.closed || self.staged.is_some() {
            self.buf.len()
        } else {
            self.buf.len().saturating_sub(1)
        }
    }

    /// Receive the next batch, moving to the next segment in key order as
    /// each segment's channel closes.
    async fn recv_next(&mut self) -> Option<ObjectPage> {
        match &mut self.source {
            SideRx::Range(rx) => match rx.try_recv() {
                Ok(batch) => Some(batch),
                Err(_) => rx.recv().await,
            },
            SideRx::Receivers { queue, rx } => loop {
                if let Some(cur) = rx.as_mut() {
                    let batch = match cur.try_recv() {
                        Ok(batch) => Some(batch),
                        Err(_) => {
                            let started = std::time::Instant::now();
                            let batch = cur.recv().await;
                            self.waited += started.elapsed();
                            batch
                        }
                    };
                    if let Some(batch) = batch {
                        return Some(batch);
                    }
                }
                *rx = queue.pop_front();
                rx.as_ref()?;
            },
            SideRx::Order { order, current, rx } => loop {
                let id = (*current)?;
                if let Some(cur) = rx.as_mut() {
                    let batch = match cur.try_recv() {
                        Ok(batch) => Some(batch),
                        Err(_) => {
                            let started = std::time::Instant::now();
                            let batch = cur.recv().await;
                            self.waited += started.elapsed();
                            batch
                        }
                    };
                    if let Some(batch) = batch {
                        order.release();
                        return Some(batch);
                    }
                }
                let started = std::time::Instant::now();
                *current = order.successor(id).await;
                self.waited += started.elapsed();
                *rx = current.and_then(|next| order.take_receiver(next));
            },
        }
    }

    /// Receive and validate/deduplicate the next non-empty batch against
    /// `self.last_key`. Returns `(batch, replaced_previous_tail)` where
    /// `replaced_previous_tail == true` means `batch.key(0)` repeated the
    /// previous batch's final key (so the caller should drop that older final
    /// row and keep the newer one in `batch`).
    async fn recv_validated_batch(&mut self) -> Result<Option<(ObjectPage, bool)>, String> {
        loop {
            let Some(mut batch) = self.recv_next().await else {
                self.closed = true;
                return Ok(None);
            };
            self.received_batches += 1;
            self.received_objects += batch.len();
            if batch.is_empty() {
                continue;
            }
            let boundary_ok = self
                .last_key
                .as_deref()
                .is_none_or(|prev| batch.key(0) > prev);
            let strictly_ascending = boundary_ok
                && (batch.page_hints & core::PAGE_HINT_SORTED != 0
                    || (1..batch.len()).all(|i| batch.key(i) > batch.key(i - 1)));
            if strictly_ascending {
                let tail = batch.last_key().expect("non-empty batch");
                match self.last_key.as_mut() {
                    Some(prev) => {
                        prev.clear();
                        prev.push_str(tail);
                    }
                    None => self.last_key = Some(tail.to_string()),
                }
                return Ok(Some((batch, false)));
            }
            let n = batch.len();
            let mut keep = vec![true; n];
            let mut last_kept: Option<usize> = None;
            let mut replaced_prev_tail = false;
            for i in 0..n {
                let key = batch.key(i);
                match self.last_key.as_mut() {
                    Some(prev) if key < prev.as_str() => {
                        return Err(format!(
                            "{} listing returned keys {} ('{}' after '{}')",
                            self.name, DIFF_ORDER_VIOLATION, key, prev
                        ));
                    }
                    Some(prev) if key == prev.as_str() => {
                        log::warn!(
                            "{} listing repeated key '{}'; keeping the latest entry",
                            self.name,
                            key
                        );
                        if let Some(prev_idx) = last_kept {
                            keep[prev_idx] = false;
                            last_kept = Some(i);
                        } else {
                            // Cross-batch duplicate: keep the newer entry in this batch
                            // and tell the caller to discard the older tail of `self.buf`.
                            replaced_prev_tail = true;
                            last_kept = Some(i);
                        }
                        continue;
                    }
                    Some(prev) => {
                        prev.clear();
                        prev.push_str(key);
                        last_kept = Some(i);
                    }
                    None => {
                        self.last_key = Some(key.to_string());
                        last_kept = Some(i);
                    }
                }
            }
            batch.retain_indices(|i| keep[i]);
            if batch.is_empty() {
                continue;
            }
            return Ok(Some((batch, replaced_prev_tail)));
        }
    }

    /// Fill the buffer until `self.cursor < self.safe_len()` (at least one
    /// verified row ready) or the side is exhausted. Enforces ascending key
    /// order and keeps the latest entry for same-key duplicates both within
    /// and across batch boundaries.
    async fn ensure_filled(&mut self) -> Result<bool, String> {
        loop {
            if self.cursor < self.safe_len() {
                return Ok(true);
            }
            if !self.has_buffered() {
                if let Some(next) = self.staged.take() {
                    self.buf = next;
                    self.cursor = 0;
                    continue;
                }
                if self.closed {
                    return Ok(false);
                }
                match self.recv_validated_batch().await? {
                    Some((batch, _)) => {
                        self.buf = batch;
                        self.cursor = 0;
                        continue;
                    }
                    None => return Ok(false),
                }
            }
            // Positioned on the single last row of `self.buf` with `staged == None`
            // and `!self.closed`: peek the next batch to see if it repeats this key.
            debug_assert_eq!(self.cursor + 1, self.buf.len());
            match self.recv_validated_batch().await? {
                Some((next, true)) => {
                    // The next batch starts with the exact same key as `buf`'s
                    // last row: drop the stale last row and keep the newer one.
                    self.buf = next;
                    self.cursor = 0;
                }
                Some((next, false)) => {
                    self.staged = Some(next);
                    return Ok(true);
                }
                None => return Ok(true),
            }
        }
    }
}

/// Buffered streaming row sink: differing rows accumulate in a columnar
/// `DiffColumnBatch` in merge (key) order and flush as columnar batches.
struct DiffRowSink {
    buf: DiffColumnBatch,
    tally: DiffTally,
    /// Rows a flushed batch holds.
    flush_rows: usize,
    /// Equal keys counted after the last differing row pushed into `buf` (or
    /// after the last emitted batch/progress marker). Folded into
    /// `buf.equal_count` on the next differing row, or emitted on a progress
    /// marker / end-of-range marker.
    trailing_equal: usize,
}

/// What a merge classified (and received), summed over a diff's ranges.
#[derive(Debug, Default, Clone, Copy)]
pub struct DiffTally {
    pub plus: usize,
    pub minus: usize,
    pub astrisk: usize,
    pub equal: usize,
    pub received_batches: usize,
    pub received_objects: usize,
}

impl DiffTally {
    pub fn add(&mut self, other: &DiffTally) {
        self.plus += other.plus;
        self.minus += other.minus;
        self.astrisk += other.astrisk;
        self.equal += other.equal;
        self.received_batches += other.received_batches;
        self.received_objects += other.received_objects;
    }
}

/// Where a merge hands its flushed row batches, in key order.
trait RowOut: Send {
    fn send(
        &mut self,
        batch: DiffWriteBatch,
    ) -> impl std::future::Future<Output = Result<(), String>> + Send;
    /// The consumer is gone (the writer stopped on an error).
    fn is_closed(&self) -> bool;
}

impl RowOut for tokio::sync::mpsc::Sender<DiffWriteBatch> {
    async fn send(&mut self, batch: DiffWriteBatch) -> Result<(), String> {
        send_to_writer(self, batch).await
    }

    fn is_closed(&self) -> bool {
        tokio::sync::mpsc::Sender::is_closed(self)
    }
}

const DIFF_SINK_FLUSH_ROWS: usize = 8192;

/// Rows a diff range's batch holds before flushing to SegmentOrder.
const DIFF_RANGE_FLUSH_ROWS: usize = 1024;

/// Marks a merge error caused by a side's keys arriving out of order.
pub(crate) const DIFF_ORDER_VIOLATION: &str = "out of order";

/// Batches queued between the merge task and the Parquet writer loop.
const DIFF_WRITE_PIPELINE_CAP: usize = 4;

/// A flushed columnar diff batch on its way to the Parquet writer loop.
type DiffWriteBatch = DiffColumnBatch;

impl DiffRowSink {
    fn for_compare(compare: core::CompareMode) -> Self {
        Self {
            buf: DiffColumnBatch::new_for(compare == core::CompareMode::Checksum),
            tally: DiffTally::default(),
            flush_rows: DIFF_SINK_FLUSH_ROWS,
            trailing_equal: 0,
        }
    }

    #[inline]
    fn ensure_reserved(&mut self) {
        if self.buf.is_empty() && self.buf.status.capacity() == 0 {
            let init = self.flush_rows.min(256);
            self.buf.reserve_rows(init, init * 48);
        }
    }

    /// Count an equal key; it is never written.
    #[inline]
    fn push_equal(&mut self) {
        self.tally.equal += 1;
        self.trailing_equal += 1;
    }

    /// Count `n` consecutive equal keys; they are never written.
    #[inline]
    fn push_equal_n(&mut self, n: usize) {
        self.tally.equal += n;
        self.trailing_equal += n;
    }

    /// Fold equal keys strictly before a newly pushed differing row into `buf`
    /// so committing `buf` (and advancing `resume_after` to `buf.last_key()`)
    /// accounts for them in lockstep.
    #[inline]
    fn claim_equal_for_diff(&mut self) {
        if self.trailing_equal > 0 {
            self.buf.equal_count += self.trailing_equal;
            self.trailing_equal = 0;
        }
    }

    #[inline]
    async fn maybe_flush(&mut self, writer_tx: &mut impl RowOut) -> Result<(), String> {
        if self.buf.len() >= self.flush_rows {
            let track_checksum = self.buf.track_checksum;
            // Swap in a 0-byte empty batch before awaiting `writer_tx.send`:
            // parked diff ranges waiting on `DIFF_OUTPUT_BUDGET` hold zero
            // pre-allocated buffer memory until they actually resume pushing.
            let batch = std::mem::replace(&mut self.buf, DiffColumnBatch::new_for(track_checksum));
            writer_tx.send(batch).await?;
        }
        Ok(())
    }

    async fn flush_all(&mut self, writer_tx: &mut impl RowOut) -> Result<(), String> {
        if !self.buf.is_empty() {
            let track_checksum = self.buf.track_checksum;
            let batch = std::mem::replace(&mut self.buf, DiffColumnBatch::new_for(track_checksum));
            writer_tx.send(batch).await?;
        }
        Ok(())
    }
}

/// Hand a flushed batch to the Parquet writer loop.
async fn send_to_writer(
    writer_tx: &tokio::sync::mpsc::Sender<DiffWriteBatch>,
    batch: DiffWriteBatch,
) -> Result<(), String> {
    writer_tx
        .send(batch)
        .await
        .map_err(|_| "diff Parquet writer stopped (write error)".to_string())
}

/// `key` without its side's listing prefix (every listed key starts with it).
#[inline]
fn relative(key: &str, strip: usize) -> &str {
    key.get(strip..).unwrap_or(key)
}

/// Merge the two ordered diff streams into the columnar sink, handing flushed
/// batches to the Parquet writer loop with zero per-row heap allocations.
#[allow(clippy::too_many_arguments)]
async fn merge_diff_streams(
    left: &mut DiffSideStream,
    right: &mut DiffSideStream,
    strip: (usize, usize),
    same_prefix: bool,
    compare: core::CompareMode,
    writer_tx: &mut impl RowOut,
    sink: &mut DiffRowSink,
    aborted: &(dyn Fn() -> bool + Send + Sync),
) -> Result<(), String> {
    const EQUAL_PROGRESS_INTERVAL: usize = 4_096;
    let no_strip = strip == (0, 0);
    let mut equal_since_progress = 0usize;
    let mut last_equal_rel: Option<String> = None;
    loop {
        if aborted() {
            return Err(
                "run aborted before both sides finished listing; a partial diff would \
                 classify unread keys as one-sided"
                    .to_string(),
            );
        }
        if writer_tx.is_closed() {
            return Err("diff Parquet writer stopped (write error)".to_string());
        }
        let has_left = left.ensure_filled().await?;
        let has_right = right.ensure_filled().await?;

        match (has_left, has_right) {
            (false, false) => break,
            (true, false) => {
                let mut li = left.cursor;
                let l_len = left.safe_len();
                if li < l_len {
                    sink.ensure_reserved();
                    sink.claim_equal_for_diff();
                }
                while li < l_len && sink.buf.len() < sink.flush_rows {
                    let rel = if no_strip {
                        left.buf.key(li)
                    } else {
                        relative(left.buf.key(li), strip.0)
                    };
                    sink.tally.plus += 1;
                    sink.buf.push_left_only(&left.buf, li, rel);
                    li += 1;
                }
                left.cursor = li;
                if sink.buf.len() >= sink.flush_rows {
                    equal_since_progress = 0;
                    last_equal_rel = None;
                }
                sink.maybe_flush(writer_tx).await?;
            }
            (false, true) => {
                let mut ri = right.cursor;
                let r_len = right.safe_len();
                if ri < r_len {
                    sink.ensure_reserved();
                    sink.claim_equal_for_diff();
                }
                while ri < r_len && sink.buf.len() < sink.flush_rows {
                    let rel = if no_strip {
                        right.buf.key(ri)
                    } else {
                        relative(right.buf.key(ri), strip.1)
                    };
                    sink.tally.minus += 1;
                    sink.buf.push_right_only(&right.buf, ri, rel);
                    ri += 1;
                }
                right.cursor = ri;
                if sink.buf.len() >= sink.flush_rows {
                    equal_since_progress = 0;
                    last_equal_rel = None;
                }
                sink.maybe_flush(writer_tx).await?;
            }
            (true, true) => {
                let mut li = left.cursor;
                let mut ri = right.cursor;
                let l_len = left.safe_len();
                let r_len = right.safe_len();
                let flush_at = sink.flush_rows;
                let fast_md5 = compare != core::CompareMode::Size
                    && left.buf.has_fast_md5()
                    && right.buf.has_fast_md5();

                // Vectorized SIMD `memcmp` fast path when both aligned pages share
                // identical prefixes (including `"" == ""` and `data/ == data/`)
                // and carry identical key arenas: skips 100% of per-row key compares!
                if same_prefix
                    && li == 0
                    && ri == 0
                    && l_len > 0
                    && l_len == r_len
                    && left.buf.len() == right.buf.len()
                    && left.buf.key_data == right.buf.key_data
                    && left.buf.key_offsets == right.buf.key_offsets
                {
                    if compare == core::CompareMode::Size
                        && left.buf.sizes[..l_len] == right.buf.sizes[..l_len]
                    {
                        sink.push_equal_n(l_len);
                        equal_since_progress += l_len;
                        let tail_k = if no_strip {
                            left.buf.key(l_len - 1)
                        } else {
                            relative(left.buf.key(l_len - 1), strip.0)
                        };
                        left.cursor = l_len;
                        right.cursor = r_len;
                        if equal_since_progress >= EQUAL_PROGRESS_INTERVAL {
                            if !sink.buf.is_empty() {
                                sink.flush_all(writer_tx).await?;
                            }
                            if sink.trailing_equal > 0 {
                                writer_tx
                                    .send(DiffColumnBatch::progress_marker_with_equal(
                                        tail_k.to_string(),
                                        std::mem::take(&mut sink.trailing_equal),
                                    ))
                                    .await?;
                            }
                            equal_since_progress = 0;
                            last_equal_rel = None;
                        } else {
                            match last_equal_rel.as_mut() {
                                Some(buf) => {
                                    buf.clear();
                                    buf.push_str(tail_k);
                                }
                                None => last_equal_rel = Some(tail_k.to_string()),
                            }
                        }
                        continue;
                    }
                    if fast_md5
                        && left.buf.sizes[..l_len] == right.buf.sizes[..l_len]
                        && left.buf.etag_parts[..l_len] == right.buf.etag_parts[..l_len]
                        && left.buf.etag_md5[..l_len * 16] == right.buf.etag_md5[..l_len * 16]
                    {
                        sink.push_equal_n(l_len);
                        equal_since_progress += l_len;
                        let tail_k = if no_strip {
                            left.buf.key(l_len - 1)
                        } else {
                            relative(left.buf.key(l_len - 1), strip.0)
                        };
                        left.cursor = l_len;
                        right.cursor = r_len;
                        if equal_since_progress >= EQUAL_PROGRESS_INTERVAL {
                            if !sink.buf.is_empty() {
                                sink.flush_all(writer_tx).await?;
                            }
                            if sink.trailing_equal > 0 {
                                writer_tx
                                    .send(DiffColumnBatch::progress_marker_with_equal(
                                        tail_k.to_string(),
                                        std::mem::take(&mut sink.trailing_equal),
                                    ))
                                    .await?;
                            }
                            equal_since_progress = 0;
                            last_equal_rel = None;
                        } else {
                            match last_equal_rel.as_mut() {
                                Some(buf) => {
                                    buf.clear();
                                    buf.push_str(tail_k);
                                }
                                None => last_equal_rel = Some(tail_k.to_string()),
                            }
                        }
                        continue;
                    }
                    // Identical keys, some differing metadata: tight SoA scan touching
                    // key strings ONLY on differing rows.
                    if compare == core::CompareMode::Size || fast_md5 {
                        let ls = &left.buf.sizes;
                        let rs = &right.buf.sizes;
                        let lp = &left.buf.etag_parts;
                        let rp = &right.buf.etag_parts;
                        let size_only = compare == core::CompareMode::Size;
                        let mut iter_equal = 0usize;
                        let mut iter_last_eq_idx: Option<usize> = None;
                        while li < l_len {
                            let same = if size_only {
                                ls[li] == rs[li]
                            } else {
                                ls[li] == rs[li]
                                    && lp[li] == rp[li]
                                    && left.buf.etag_md5_at(li) == right.buf.etag_md5_at(li)
                            };
                            if same {
                                sink.push_equal();
                                iter_equal += 1;
                                iter_last_eq_idx = Some(li);
                            } else {
                                sink.ensure_reserved();
                                sink.claim_equal_for_diff();
                                sink.tally.astrisk += 1;
                                let k = if no_strip {
                                    left.buf.key(li)
                                } else {
                                    relative(left.buf.key(li), strip.0)
                                };
                                sink.buf.push_changed(&left.buf, li, &right.buf, li, k);
                                if sink.buf.len() >= flush_at {
                                    li += 1;
                                    break;
                                }
                            }
                            li += 1;
                        }
                        left.cursor = li;
                        right.cursor = li;
                        equal_since_progress += iter_equal;
                        if let Some(idx) = iter_last_eq_idx {
                            let k = if no_strip {
                                left.buf.key(idx)
                            } else {
                                relative(left.buf.key(idx), strip.0)
                            };
                            match last_equal_rel.as_mut() {
                                Some(buf) => {
                                    buf.clear();
                                    buf.push_str(k);
                                }
                                None => last_equal_rel = Some(k.to_string()),
                            }
                        }
                        if sink.buf.len() >= flush_at {
                            equal_since_progress = 0;
                            last_equal_rel = None;
                            sink.maybe_flush(writer_tx).await?;
                        } else if equal_since_progress >= EQUAL_PROGRESS_INTERVAL {
                            if !sink.buf.is_empty() {
                                sink.flush_all(writer_tx).await?;
                            }
                            if sink.trailing_equal > 0
                                && let Some(k) = last_equal_rel.take()
                            {
                                writer_tx
                                    .send(DiffColumnBatch::progress_marker_with_equal(
                                        k,
                                        std::mem::take(&mut sink.trailing_equal),
                                    ))
                                    .await?;
                            }
                            equal_since_progress = 0;
                            last_equal_rel = None;
                        }
                        continue;
                    }
                }

                let mut iter_equal = 0usize;
                let mut iter_last_eq_idx: Option<usize> = None;
                if same_prefix && fast_md5 {
                    while li < l_len && ri < r_len && sink.buf.len() < flush_at {
                        let lk = left.buf.key(li);
                        let rk = right.buf.key(ri);
                        match lk.cmp(rk) {
                            std::cmp::Ordering::Less => {
                                sink.ensure_reserved();
                                sink.claim_equal_for_diff();
                                sink.tally.plus += 1;
                                let rel = if no_strip { lk } else { relative(lk, strip.0) };
                                sink.buf.push_left_only(&left.buf, li, rel);
                                li += 1;
                            }
                            std::cmp::Ordering::Greater => {
                                sink.ensure_reserved();
                                sink.claim_equal_for_diff();
                                sink.tally.minus += 1;
                                let rel = if no_strip { rk } else { relative(rk, strip.1) };
                                sink.buf.push_right_only(&right.buf, ri, rel);
                                ri += 1;
                            }
                            std::cmp::Ordering::Equal => {
                                if left.buf.sizes[li] == right.buf.sizes[ri]
                                    && left.buf.etag_parts[li] == right.buf.etag_parts[ri]
                                    && left.buf.etag_md5_at(li) == right.buf.etag_md5_at(ri)
                                {
                                    sink.push_equal();
                                    iter_equal += 1;
                                    iter_last_eq_idx = Some(li);
                                } else {
                                    sink.ensure_reserved();
                                    sink.claim_equal_for_diff();
                                    sink.tally.astrisk += 1;
                                    let rel = if no_strip { lk } else { relative(lk, strip.0) };
                                    sink.buf.push_changed(&left.buf, li, &right.buf, ri, rel);
                                }
                                li += 1;
                                ri += 1;
                            }
                        }
                    }
                } else {
                    while li < l_len && ri < r_len && sink.buf.len() < flush_at {
                        let lk = if no_strip {
                            left.buf.key(li)
                        } else {
                            relative(left.buf.key(li), strip.0)
                        };
                        let rk = if no_strip {
                            right.buf.key(ri)
                        } else {
                            relative(right.buf.key(ri), strip.1)
                        };
                        match lk.cmp(rk) {
                            std::cmp::Ordering::Less => {
                                sink.ensure_reserved();
                                sink.claim_equal_for_diff();
                                sink.tally.plus += 1;
                                sink.buf.push_left_only(&left.buf, li, lk);
                                li += 1;
                            }
                            std::cmp::Ordering::Greater => {
                                sink.ensure_reserved();
                                sink.claim_equal_for_diff();
                                sink.tally.minus += 1;
                                sink.buf.push_right_only(&right.buf, ri, rk);
                                ri += 1;
                            }
                            std::cmp::Ordering::Equal => {
                                let equal = if fast_md5 {
                                    left.buf.sizes[li] == right.buf.sizes[ri]
                                        && left.buf.etag_parts[li] == right.buf.etag_parts[ri]
                                        && left.buf.etag_md5_at(li) == right.buf.etag_md5_at(ri)
                                } else {
                                    ObjectPage::pair_is_equal(
                                        compare, &left.buf, li, &right.buf, ri,
                                    )
                                };
                                if equal {
                                    sink.push_equal();
                                    iter_equal += 1;
                                    iter_last_eq_idx = Some(li);
                                } else {
                                    sink.ensure_reserved();
                                    sink.claim_equal_for_diff();
                                    sink.tally.astrisk += 1;
                                    sink.buf.push_changed(&left.buf, li, &right.buf, ri, lk);
                                }
                                li += 1;
                                ri += 1;
                            }
                        }
                    }
                }
                left.cursor = li;
                right.cursor = ri;
                equal_since_progress += iter_equal;
                if let Some(idx) = iter_last_eq_idx {
                    let k = if no_strip {
                        left.buf.key(idx)
                    } else {
                        relative(left.buf.key(idx), strip.0)
                    };
                    match last_equal_rel.as_mut() {
                        Some(buf) => {
                            buf.clear();
                            buf.push_str(k);
                        }
                        None => last_equal_rel = Some(k.to_string()),
                    }
                }
                if sink.buf.len() >= flush_at {
                    equal_since_progress = 0;
                    last_equal_rel = None;
                    sink.maybe_flush(writer_tx).await?;
                } else if equal_since_progress >= EQUAL_PROGRESS_INTERVAL {
                    if !sink.buf.is_empty() {
                        sink.flush_all(writer_tx).await?;
                    }
                    if sink.trailing_equal > 0
                        && let Some(k) = last_equal_rel.take()
                    {
                        writer_tx
                            .send(DiffColumnBatch::progress_marker_with_equal(
                                k,
                                std::mem::take(&mut sink.trailing_equal),
                            ))
                            .await?;
                    }
                    equal_since_progress = 0;
                    last_equal_rel = None;
                }
            }
        }
    }
    if aborted() {
        return Err(
            "run aborted while the last segment of a side was listing; a partial diff \
             would classify unread keys as one-sided"
                .to_string(),
        );
    }
    Ok(())
}

/// Outcome of one diff merge run. Counter fields are public for callers
/// (benchmarks, reports); prefix stats stay internal and feed the KS file.
#[derive(Debug)]
pub struct DiffMergeOutcome {
    pub rows: usize,
    pub plus: usize,
    pub minus: usize,
    pub astrisk: usize,
    pub equal: usize,
    /// Changed pairs proven equal by their checksums (counted in `equal`).
    pub verified_equal: usize,
    /// Changed pairs the checksums could not settle.
    pub unverified: usize,
    pub received_batches: usize,
    pub received_objects: usize,
    pub bytes_total: u64,
    prefix_stats: PrefixStats,
}

impl DiffMergeOutcome {
    pub fn unique_prefixes(&self) -> usize {
        self.prefix_stats.len()
    }
}

/// Merge two ordered diff streams into the Parquet writer (`None`: count
/// only) and return the classification counters. Only differing keys are
/// written. The caller owns the writer's lifecycle (close).
///
/// The merge runs as its own task while this task drives the Parquet writes,
/// so classification/ingest overlaps encode+compress instead of serializing
/// with it in one loop; the bounded channel between them is the pipeline
/// depth. The `&mut parquet` contract is unchanged — all rows are written
/// before this returns.
pub async fn run_diff_merge<W: crate::utils::AsyncByteSink>(
    sides: DiffStreamSides,
    parquet: Option<&mut crate::utils::AsyncParquetOutput<W>>,
    aborted: impl Fn() -> bool + Send + Sync + 'static,
) -> Result<DiffMergeOutcome, String> {
    run_diff_merge_with(sides, parquet, DiffOptions::default(), aborted).await
}

/// Settles a changed pair by its stored checksums, given the key relative
/// to both prefixes: `Some(true)` equal, `Some(false)` different, `None`
/// inconclusive.
pub type ChecksumVerifier =
    Arc<dyn Fn(String) -> futures_util::future::BoxFuture<'static, Option<bool>> + Send + Sync>;

/// How the diff compares keys present on both sides.
#[derive(Clone, Default)]
pub struct DiffOptions {
    pub compare: core::CompareMode,
    /// Required for `CompareMode::Checksum`.
    pub verifier: Option<ChecksumVerifier>,
    /// Maximum concurrent checksum verification tasks (`0` uses default `AUTO_CEILING`).
    pub verify_concurrency: usize,
}

/// Most checksum verifications in flight (a pair holds one HeadObject a
/// side): each HeadObject also takes a slot of its side's request window,
/// which is what bounds requests (`-c`, the endpoint's pushback); this
/// bounds the tasks kept waiting for one.
const CHECKSUM_VERIFY_CONCURRENCY: usize = crate::window::AUTO_CEILING;

/// Batches whose verifications may run ahead of the batch being written: a
/// pair the endpoint answers late holds back the writing of its batch, not
/// the verification of the pairs after it.
const CHECKSUM_VERIFY_AHEAD_BATCHES: usize = 8;

/// The writer stage's error when the run stopped it.
const DIFF_ABORTED: &str = "diff aborted";

/// Where the writer stage takes its batches from.
enum WriterSource {
    /// The merge (no checksum verification).
    Direct(tokio::sync::mpsc::Receiver<DiffWriteBatch>),
    /// The verification stage.
    Verified(tokio::sync::mpsc::Receiver<VerifyingBatch>),
}

impl WriterSource {
    #[inline]
    fn try_next(&mut self) -> Result<VerifyingBatch, tokio::sync::mpsc::error::TryRecvError> {
        match self {
            WriterSource::Direct(rx) => rx.try_recv().map(VerifyingBatch::unverified),
            WriterSource::Verified(rx) => rx.try_recv(),
        }
    }

    async fn next(&mut self) -> Option<VerifyingBatch> {
        match self {
            WriterSource::Direct(rx) => rx.recv().await.map(VerifyingBatch::unverified),
            WriterSource::Verified(rx) => rx.recv().await,
        }
    }
}

/// Fallback poll interval for callers without a `Notify` signal (unit tests).
const ABORT_POLL: Duration = Duration::from_millis(50);

/// Resolves as soon as `aborted()` turns true — instantaneously via `notify`
/// on production runs, or polled every `ABORT_POLL` when `notify` is `None`.
async fn aborted_signal(
    aborted: &(dyn Fn() -> bool + Send + Sync),
    notify: Option<&Arc<tokio::sync::Notify>>,
) {
    if let Some(n) = notify {
        loop {
            let fut = n.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            if aborted() {
                return;
            }
            fut.await;
            if aborted() {
                return;
            }
        }
    } else {
        while !aborted() {
            tokio::time::sleep(ABORT_POLL).await;
        }
    }
}

/// A pair's verification task, cancelled when dropped unsettled.
struct Verification(tokio::task::JoinHandle<Option<bool>>);

impl Drop for Verification {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A batch on its way to the writer, its checksum verifications started.
struct VerifyingBatch {
    batch: DiffWriteBatch,
    /// The candidates' rows and their verifications (`None`: not started or skipped).
    verdicts: Vec<(usize, Option<Verification>)>,
}

impl VerifyingBatch {
    fn unverified(batch: DiffWriteBatch) -> Self {
        Self {
            batch,
            verdicts: Vec::new(),
        }
    }

    async fn start(
        batch: DiffWriteBatch,
        verifier: &ChecksumVerifier,
        slots: &Arc<tokio::sync::Semaphore>,
        aborted: &(dyn Fn() -> bool + Send + Sync),
        notify: Option<&Arc<tokio::sync::Notify>>,
        stop: impl Future<Output = ()>,
    ) -> Self {
        let mut verdicts = Vec::new();
        let stop = stop;
        tokio::pin!(stop);
        let abort_fut = aborted_signal(aborted, notify);
        tokio::pin!(abort_fut);
        let mut stopped = false;
        for i in 0..batch.len() {
            if batch.status_at(i) != DIFF_STATUS_CHANGED
                || batch.left_size[i] != batch.right_size[i]
            {
                continue;
            }
            if !batch.is_checksum_candidate(i) {
                verdicts.push((i, None));
                continue;
            }
            if stopped || aborted() {
                verdicts.push((i, None));
                continue;
            }
            let slot = tokio::select! {
                slot = Arc::clone(slots).acquire_owned() => {
                    slot.expect("verification slots are never closed")
                }
                _ = &mut stop => {
                    stopped = true;
                    verdicts.push((i, None));
                    continue;
                }
                _ = &mut abort_fut => {
                    stopped = true;
                    verdicts.push((i, None));
                    continue;
                }
            };
            let verification = verifier(batch.key(i).to_string());
            let task = tokio::spawn(async move {
                let verdict = verification.await;
                drop(slot);
                verdict
            });
            verdicts.push((i, Some(Verification(task))));
        }
        Self { batch, verdicts }
    }

    async fn settle(self) -> (DiffWriteBatch, usize, usize) {
        if self.verdicts.is_empty() {
            return (self.batch, 0, 0);
        }
        let mut keep = vec![true; self.batch.len()];
        let (mut proven, mut unverified) = (0, 0);
        for (i, task) in self.verdicts {
            let verdict = match task {
                Some(mut task) => (&mut task.0).await.ok().flatten(),
                None => None,
            };
            match verdict {
                Some(true) => {
                    keep[i] = false;
                    proven += 1;
                }
                Some(false) => {}
                None => unverified += 1,
            }
        }
        let kept = if proven == 0 {
            self.batch
        } else {
            self.batch.filter_mask(&keep)
        };
        (kept, proven, unverified)
    }
}

/// [`run_diff_merge`] with compare options set.
pub async fn run_diff_merge_with<W: crate::utils::AsyncByteSink>(
    sides: DiffStreamSides,
    parquet: Option<&mut crate::utils::AsyncParquetOutput<W>>,
    options: DiffOptions,
    aborted: impl Fn() -> bool + Send + Sync + 'static,
) -> Result<DiffMergeOutcome, String> {
    let (mut writer_tx, writer_rx) =
        tokio::sync::mpsc::channel::<DiffWriteBatch>(DIFF_WRITE_PIPELINE_CAP);

    let strip = (sides.left_prefix.len(), sides.right_prefix.len());
    let same_prefix = sides.left_prefix == sides.right_prefix;
    let compare = options.compare;
    let aborted: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(aborted);
    let merge_aborted = Arc::clone(&aborted);
    let merge_task = tokio::spawn(async move {
        let mut left = DiffSideStream::new(sides.left, "left");
        let mut right = DiffSideStream::new(sides.right, "right");
        let mut sink = DiffRowSink::for_compare(compare);

        merge_diff_streams(
            &mut left,
            &mut right,
            strip,
            same_prefix,
            compare,
            &mut writer_tx,
            &mut sink,
            &*merge_aborted,
        )
        .await?;
        sink.flush_all(&mut writer_tx).await?;
        let mut tally = sink.tally;
        tally.received_batches = left.received_batches + right.received_batches;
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
        options,
        aborted,
        None,
        None,
    )
    .await
}

fn open_diff_parquet(
    writer: crate::s3_output::PartWriter,
    output_config: &OutputConfig,
) -> crate::utils::AsyncParquetOutput<crate::s3_output::PartWriter> {
    crate::utils::AsyncParquetOutput::with_settings(
        writer,
        crate::utils::Layout::Diff,
        output_config.row_group_size,
        &output_config.compression,
        output_config.compression_level,
    )
    .with_max_in_flight(
        std::thread::available_parallelism()
            .map_or(2, |n| n.get())
            .clamp(2, 6),
    )
}

struct DiffWalRotator<'a> {
    writer: &'a mut Option<crate::utils::AsyncParquetOutput<crate::s3_output::PartWriter>>,
    wal: Option<Arc<crate::checkpoint::WalCommitter>>,
    rotate_rows: usize,
    sink: PartSink,
    output_config: OutputConfig,
    current_part: &'a mut usize,
    committed_parts: &'a mut Vec<core::OutputPart>,
    last_wal_after: String,
}

enum DiffParquetOut<'a, W: crate::utils::AsyncByteSink> {
    None,
    Borrowed(&'a mut crate::utils::AsyncParquetOutput<W>),
    Rotating(DiffWalRotator<'a>),
}

impl<W: crate::utils::AsyncByteSink> DiffParquetOut<'_, W> {
    fn is_some(&self) -> bool {
        match self {
            Self::None => false,
            Self::Borrowed(_) => true,
            Self::Rotating(r) => r.writer.is_some(),
        }
    }

    #[inline]
    fn needs_rotate(&self) -> bool {
        let Self::Rotating(r) = self else {
            return false;
        };
        r.writer
            .as_ref()
            .is_some_and(|p| p.total_rows() >= r.rotate_rows)
    }

    async fn write_diff_batch(&mut self, batch: DiffColumnBatch) -> Result<(), String> {
        match self {
            Self::None => Ok(()),
            Self::Borrowed(p) => p.write_diff_batch(batch).await,
            Self::Rotating(r) => match r.writer.as_mut() {
                Some(p) => p.write_diff_batch(batch).await,
                None => Ok(()),
            },
        }
    }

    async fn maybe_rotate(
        &mut self,
        after: &str,
        run_totals: crate::checkpoint::WalTotals,
    ) -> Result<(), String> {
        let Self::Rotating(r) = self else {
            return Ok(());
        };
        let Some(rows) = r.writer.as_ref().map(|p| p.total_rows()) else {
            return Ok(());
        };
        if rows < r.rotate_rows {
            return Ok(());
        }
        if r.wal.is_some() && after <= r.last_wal_after.as_str() {
            return Ok(());
        }
        let finished_part = *r.current_part;
        let closing = r.writer.take().expect("open diff parquet writer");
        closing.close().await?;
        let next_part = if let Some(wal) = &r.wal {
            let wal = Arc::clone(wal);
            let after_owned = after.to_string();
            tokio::task::spawn_blocking(move || {
                wal.publish_diff_part_and_commit_with_totals(
                    finished_part,
                    &after_owned,
                    run_totals,
                )
            })
            .await
            .map_err(|e| format!("WAL commit task failed: {}", e))??;
            r.last_wal_after.clear();
            r.last_wal_after.push_str(after);
            r.wal.as_ref().unwrap().alloc_part_index()
        } else {
            finished_part + 1
        };
        r.committed_parts.push(core::OutputPart {
            index: finished_part,
            rows,
        });
        *r.current_part = next_part;
        let writer = r.sink.open(next_part).await?;
        *r.writer = Some(open_diff_parquet(writer, &r.output_config));
        Ok(())
    }
}

/// The stages after the merge: checksum verification (`--compare
/// checksum`), statistics and Parquet writes, in the order `producer` sent
/// its batches to `writer_rx`; `producer` answers with what was classified.
async fn run_diff_pipeline<W: crate::utils::AsyncByteSink>(
    writer_rx: tokio::sync::mpsc::Receiver<DiffWriteBatch>,
    merge_task: tokio::task::JoinHandle<Result<DiffTally, String>>,
    mut parquet: DiffParquetOut<'_, W>,
    options: DiffOptions,
    aborted: Arc<dyn Fn() -> bool + Send + Sync>,
    quit_notify: Option<Arc<tokio::sync::Notify>>,
    progress: Option<Arc<DiffProgress>>,
) -> Result<DiffMergeOutcome, String> {
    let writer_aborted = Arc::clone(&aborted);
    let writer_notify = quit_notify.clone();
    let keeps_writes = progress.is_some();

    let (verify_tx, verify_rx) =
        tokio::sync::mpsc::channel::<VerifyingBatch>(CHECKSUM_VERIFY_AHEAD_BATCHES);
    let (mut source, issuer_rx) = match options.verifier.clone() {
        Some(verifier) => (
            WriterSource::Verified(verify_rx),
            Some((writer_rx, verifier)),
        ),
        None => (WriterSource::Direct(writer_rx), None),
    };
    let issuer_aborted = Arc::clone(&writer_aborted);
    let issuer_notify = quit_notify;
    let verify_limit = if options.verify_concurrency == 0 {
        CHECKSUM_VERIFY_CONCURRENCY
    } else {
        options.verify_concurrency.clamp(16, 4096)
    };
    let issuer = async move {
        let Some((mut writer_rx, verifier)) = issuer_rx else {
            return;
        };
        let slots = Arc::new(tokio::sync::Semaphore::new(verify_limit));
        let abort_fut = aborted_signal(&*issuer_aborted, issuer_notify.as_ref());
        tokio::pin!(abort_fut);
        loop {
            let batch = tokio::select! {
                batch = writer_rx.recv() => batch,
                _ = verify_tx.closed() => None,
                _ = &mut abort_fut => None,
            };
            let Some(batch) = batch else {
                break;
            };
            let started = VerifyingBatch::start(
                batch,
                &verifier,
                &slots,
                &*issuer_aborted,
                issuer_notify.as_ref(),
                verify_tx.closed(),
            )
            .await;
            if verify_tx.is_closed() || issuer_aborted() {
                break;
            }
            let sent = tokio::select! {
                sent = verify_tx.send(started) => sent.is_ok(),
                _ = &mut abort_fut => false,
            };
            if !sent {
                break;
            }
        }
    };

    let mut write_error: Option<String> = None;
    let mut prefix_stats = PrefixStats::default();
    let mut prefix_run = PrefixRunFolder::default();
    let (mut rows, mut verified_equal, mut unverified) = (0usize, 0usize, 0usize);
    let mut written = DiffTally::default();
    let verifying = options.verifier.is_some();
    let writer = async {
        // Pin a single `aborted_signal` across the whole writer loop.
        let abort_fut = aborted_signal(&*writer_aborted, writer_notify.as_ref());
        tokio::pin!(abort_fut);
        loop {
            if writer_aborted() {
                write_error = Some(DIFF_ABORTED.to_string());
                break;
            }
            let next = match source.try_next() {
                Ok(b) => Some(b),
                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => None,
                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {
                    tokio::select! {
                        next = source.next() => next,
                        _ = &mut abort_fut => {
                            write_error = Some(DIFF_ABORTED.to_string());
                            break;
                        }
                    }
                }
            };
            let Some(started) = next else {
                if writer_aborted() {
                    write_error = Some(DIFF_ABORTED.to_string());
                }
                break;
            };
            if writer_aborted() {
                write_error = Some(DIFF_ABORTED.to_string());
                break;
            }
            let settled = if !verifying {
                Some(started.settle().await)
            } else {
                tokio::select! {
                    settled = started.settle() => Some(settled),
                    _ = &mut abort_fut => None,
                }
            };
            let Some((batch, proven, unsettled)) = settled else {
                write_error = Some(DIFF_ABORTED.to_string());
                break;
            };
            // `started.settle()` can return in microseconds when a HeadObject
            // task hits a fatal error or sees `quit_signalled()` — beating the
            // 50 ms `aborted_signal` timer. Never write unverified aborted
            // pairs as `changed` or advance `DiffProgress::resume_after()` past them!
            if writer_aborted() {
                write_error = Some(DIFF_ABORTED.to_string());
                break;
            }
            verified_equal += proven;
            unverified += unsettled;
            let n = batch.len();
            if n == 0 {
                if let Some(progress) = &progress {
                    progress.finished_batch();
                }
                continue;
            }
            for i in 0..n {
                let size = batch.row_size_at(i);
                prefix_run.add(&mut prefix_stats, core::key_prefix(batch.key(i)), size);
                match batch.status_at(i) {
                    DIFF_STATUS_LEFT_ONLY => written.plus += 1,
                    DIFF_STATUS_RIGHT_ONLY => written.minus += 1,
                    _ => written.astrisk += 1,
                }
            }
            rows += n;
            if !parquet.is_some() {
                if let Some(progress) = &progress {
                    progress.finished_batch();
                }
                continue;
            }
            let result = if keeps_writes {
                parquet.write_diff_batch(batch).await
            } else {
                tokio::select! {
                    written = parquet.write_diff_batch(batch) => written,
                    _ = &mut abort_fut => Err(DIFF_ABORTED.to_string()),
                }
            };
            if let Err(e) = result {
                write_error = Some(e);
                break;
            }
            if let Some(progress) = &progress {
                progress.finished_batch();
            }
            if parquet.needs_rotate() {
                let (after, covered_equal) = progress
                    .as_ref()
                    .map(|p| p.resume_snapshot())
                    .unwrap_or_default();
                let equal = covered_equal + verified_equal;
                let run_totals = crate::checkpoint::WalTotals {
                    objects: written.plus + written.minus + written.astrisk + equal,
                    folders: 0,
                    bytes: prefix_stats.total_bytes.saturating_add(prefix_run.bytes),
                    left_only: written.plus,
                    right_only: written.minus,
                    changed: written.astrisk,
                    equal,
                    verified_equal,
                    unverified,
                };
                if let Err(e) = parquet.maybe_rotate(&after, run_totals).await {
                    write_error = Some(e);
                    break;
                }
            }
        }
        drop(source);
    };
    tokio::join!(issuer, writer);
    prefix_run.flush(&mut prefix_stats);

    if let Some(e) = write_error {
        if let Some(progress) = progress.as_ref().filter(|_| e == DIFF_ABORTED) {
            let bytes_total = prefix_stats.total_bytes;
            *progress.partial.lock().unwrap() = Some(DiffMergeOutcome {
                rows,
                plus: written.plus,
                minus: written.minus,
                astrisk: written.astrisk,
                equal: 0,
                verified_equal,
                unverified,
                received_batches: 0,
                received_objects: 0,
                bytes_total,
                prefix_stats: std::mem::take(&mut prefix_stats),
            });
        }
        merge_task.abort();
        let _ = merge_task.await;
        return Err(e);
    }
    let merged = merge_task
        .await
        .map_err(|e| format!("diff merge task failed: {}", e))?;
    let tally = merged?;
    let bytes_total = prefix_stats.total_bytes;
    Ok(DiffMergeOutcome {
        rows,
        plus: tally.plus,
        minus: tally.minus,
        astrisk: tally.astrisk - verified_equal,
        equal: tally.equal + verified_equal,
        verified_equal,
        unverified,
        received_batches: tally.received_batches,
        received_objects: tally.received_objects,
        bytes_total,
        prefix_stats,
    })
}

/// The diff data map: merge both sides and write the differing keys to
/// Parquet part `part` of `sink` (uncommitted until the run commits it), or
/// only count them when `sink` is `None`.
///
/// With `resume` (a range-aligned diff into a local dataset), a run that
/// stops part-way — interrupted, or a side failed — keeps the part up to
/// the last batch it finished and publishes where a `--resume` continues.
pub async fn data_map_task_diff_streaming(
    g_state: core::GlobalState,
    ranges: DiffRanges,
    sink: Option<PartSink>,
    output_config: OutputConfig,
    options: DiffOptions,
    part: usize,
    resume: Option<Arc<std::sync::Mutex<Option<crate::checkpoint::ResumeProgress>>>>,
) {
    data_map_task_diff_streaming_with_wal(
        g_state,
        ranges,
        sink,
        output_config,
        options,
        part,
        resume,
        None,
    )
    .await
}

/// Like [`data_map_task_diff_streaming`], optionally rotating and durably
/// WAL-committing closed parts mid-run via `wal` on local `-o DIR` runs.
#[allow(clippy::too_many_arguments)]
pub async fn data_map_task_diff_streaming_with_wal(
    g_state: core::GlobalState,
    ranges: DiffRanges,
    sink: Option<PartSink>,
    output_config: OutputConfig,
    options: DiffOptions,
    part: usize,
    resume: Option<Arc<std::sync::Mutex<Option<crate::checkpoint::ResumeProgress>>>>,
    wal: Option<Arc<crate::checkpoint::WalCommitter>>,
) {
    g_state.data_map_task_start();

    info!("Data Map Task — diff streaming started");

    let mut current_part = wal.as_ref().map_or(part, |w| w.alloc_part_index());
    let mut committed_parts: Vec<core::OutputPart> = Vec::new();
    let mut parquet = match &sink {
        None => None,
        Some(sink) => match sink.open(current_part).await {
            Ok(writer) => Some(open_diff_parquet(writer, &output_config)),
            Err(e) => {
                g_state.note_output_error(e);
                g_state.inc_output_error();
                g_state.data_map_task_complete();
                g_state.quit();
                return;
            }
        },
    };

    let started_at = Instant::now();
    let mut output_ok = true;
    let is_s3_sink = matches!(sink, Some(PartSink::S3(_)));
    let abort_state = g_state.clone();
    let quit_notify = g_state.quit_notify();
    let aborted = move || abort_state.is_quit();
    let progress = ranges.progress.clone().filter(|_| resume.is_some());
    let merged = if let (Some(wal_ref), Some(sink_ref), Some(prog_ref)) = (&wal, &sink, &progress) {
        let (writer_tx, writer_rx) =
            tokio::sync::mpsc::channel::<DiffWriteBatch>(DIFF_WRITE_PIPELINE_CAP);
        let aborted_arc: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(aborted);
        let emitter = tokio::spawn(emit_ranges(ranges, writer_tx, Arc::clone(&aborted_arc)));
        let rotator = DiffWalRotator {
            writer: &mut parquet,
            wal: Some(Arc::clone(wal_ref)),
            rotate_rows: wal_ref.rotate_rows(),
            sink: sink_ref.clone(),
            output_config: output_config.clone(),
            current_part: &mut current_part,
            committed_parts: &mut committed_parts,
            last_wal_after: prog_ref.started_after.clone(),
        };
        run_diff_pipeline(
            writer_rx,
            emitter,
            DiffParquetOut::<crate::s3_output::PartWriter>::Rotating(rotator),
            options,
            aborted_arc,
            Some(quit_notify),
            Some(Arc::clone(prog_ref)),
        )
        .await
    } else if is_s3_sink && let Some(sink_ref) = &sink {
        let (writer_tx, writer_rx) =
            tokio::sync::mpsc::channel::<DiffWriteBatch>(DIFF_WRITE_PIPELINE_CAP);
        let aborted_arc: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(aborted);
        let progress_clone = progress.clone();
        let emitter = tokio::spawn(emit_ranges(ranges, writer_tx, Arc::clone(&aborted_arc)));
        let rotator = DiffWalRotator {
            writer: &mut parquet,
            wal: None,
            rotate_rows: crate::s3_output::s3_part_rows_from_env(),
            sink: sink_ref.clone(),
            output_config: output_config.clone(),
            current_part: &mut current_part,
            committed_parts: &mut committed_parts,
            last_wal_after: String::new(),
        };
        run_diff_pipeline(
            writer_rx,
            emitter,
            DiffParquetOut::<crate::s3_output::PartWriter>::Rotating(rotator),
            options,
            aborted_arc,
            Some(quit_notify),
            progress_clone,
        )
        .await
    } else {
        let (writer_tx, writer_rx) =
            tokio::sync::mpsc::channel::<DiffWriteBatch>(DIFF_WRITE_PIPELINE_CAP);
        let aborted_arc: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(aborted);
        let progress_clone = progress.clone();
        let emitter = tokio::spawn(emit_ranges(ranges, writer_tx, Arc::clone(&aborted_arc)));
        run_diff_pipeline(
            writer_rx,
            emitter,
            match parquet.as_mut() {
                Some(p) => DiffParquetOut::Borrowed(p),
                None => DiffParquetOut::None,
            },
            options,
            aborted_arc,
            Some(quit_notify),
            progress_clone,
        )
        .await
    };
    let mut stopped = None;
    let outcome = match merged {
        Ok(outcome) => Some(outcome),
        Err(e) => {
            log::debug!("Diff merge failed: {}", e);
            // A merge stopped because the run is quitting (a side failed
            // or the run was interrupted) is explained by that error. An
            // ordering violation is the endpoint breaking the listing
            // contract; anything else (a write or WAL error) is an output failure.
            if e.contains(DIFF_ORDER_VIOLATION) {
                g_state.record_fatal_kind(crate::error::ErrorKind::InconsistentListing, e);
                g_state.quit();
            } else if !g_state.is_quit() || (e != DIFF_ABORTED && !is_s3_sink) {
                g_state.note_output_error(format!("diff merge failed: {}", e));
                output_ok = false;
            } else if let Some(progress) = &progress {
                // Stopped by the run: what it wrote stands.
                stopped = progress.partial.lock().unwrap().take().map(|mut partial| {
                    let (after, covered_equal) = progress.resume_snapshot();
                    partial.equal = covered_equal + partial.verified_equal;
                    (partial, after)
                });
            }
            None
        }
    };
    // A stopped run that wrote nothing and got no further than where it
    // started keeps nothing.
    if let Some((partial, after)) = stopped.take() {
        let start = progress
            .as_ref()
            .map(|p| p.started_after.clone())
            .unwrap_or_default();
        if partial.rows > 0 || after > start {
            stopped = Some((partial, after));
        }
    }
    let committed_rows: usize = committed_parts.iter().map(|p| p.rows).sum();
    if let Some((partial, after)) = stopped {
        let rows = parquet.as_ref().map_or(0, |p| p.total_rows());
        let closed = match parquet.take() {
            Some(parquet) if rows > 0 => parquet.close().await.map(|_| true),
            _ => Ok(false),
        };
        match closed {
            Err(e) => {
                g_state.note_output_error(format!("diff output: {}", e));
                g_state.inc_output_error();
                g_state.quit();
                if let Some(sink) = &sink {
                    sink.discard(current_part).await;
                }
            }
            Ok(kept) => {
                if !kept && let Some(sink) = &sink {
                    sink.discard(current_part).await;
                }
                let mut all_parts = committed_parts;
                if kept {
                    all_parts.push(core::OutputPart {
                        index: current_part,
                        rows,
                    });
                }
                g_state.record_data(core::DataSummary {
                    objects: partial.plus + partial.minus + partial.astrisk + partial.equal,
                    folders: 0,
                    bytes: partial.bytes_total,
                    rows_written: committed_rows + if kept { rows } else { 0 },
                    top_prefixes: top_prefixes(&partial.prefix_stats, TOP_PREFIXES),
                    parts: all_parts,
                    diff: Some(core::DiffCounts {
                        left_only: partial.plus,
                        right_only: partial.minus,
                        changed: partial.astrisk,
                        equal: partial.equal,
                        verified_equal: partial.verified_equal,
                        unverified: partial.unverified,
                    }),
                });
                if let Some(slot) = &resume {
                    *slot.lock().unwrap() = Some(crate::checkpoint::ResumeProgress {
                        remaining: vec![crate::checkpoint::ResumeRange {
                            start_after: after,
                            end: None,
                            prefix: None,
                            end_exclusive: false,
                        }],
                        ranges_with_progress: 1,
                    });
                }
            }
        }
        g_state.data_map_task_complete();
        g_state.quit();
        return;
    }

    let open_rows = parquet.as_ref().map_or(0, |p| p.total_rows());
    // A failed merge's part is discarded below: closing it first would only
    // wait on its last writes (a stalled upload included).
    let parquet = parquet.filter(|_| outcome.is_some());
    if let Some(parquet) = parquet
        && let Err(e) = parquet.close().await
    {
        g_state.note_output_error(format!("diff output: {}", e));
        output_ok = false;
    }
    if !output_ok {
        g_state.inc_output_error();
        g_state.quit();
    } else if outcome.is_some() {
        g_state.set_diff_merge_complete();
    }
    if (outcome.is_none() || !output_ok)
        && let Some(sink) = &sink
    {
        // A partial merge describes part of one side against an unfinished
        // other side; it parses, which is what makes it dangerous. Likewise a
        // failed final close leaves a corrupt/incomplete temp file.
        sink.discard(current_part).await;
    }

    if let Some(outcome) = outcome {
        let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
        let mut all_parts = committed_parts;
        if sink.is_some() && output_ok {
            all_parts.push(core::OutputPart {
                index: current_part,
                rows: open_rows,
            });
        }
        g_state.record_data(core::DataSummary {
            objects: outcome.plus + outcome.minus + outcome.astrisk + outcome.equal,
            folders: 0,
            bytes: outcome.bytes_total,
            rows_written: committed_rows + if output_ok { open_rows } else { 0 },
            top_prefixes: top_prefixes(&outcome.prefix_stats, TOP_PREFIXES),
            parts: all_parts,
            diff: Some(core::DiffCounts {
                left_only: outcome.plus,
                right_only: outcome.minus,
                changed: outcome.astrisk,
                equal: outcome.equal,
                verified_equal: outcome.verified_equal,
                unverified: outcome.unverified,
            }),
        });
        info!(
            "Data Map Task — diff streaming complete: +{} -{} *{} ={}, received objects {}, elapsed {:.3}s, {:.0} objects/sec",
            outcome.plus,
            outcome.minus,
            outcome.astrisk,
            outcome.equal,
            outcome.received_objects,
            elapsed,
            outcome.received_objects as f64 / elapsed,
        );
    }

    g_state.data_map_task_complete();
}

// ── Range-aligned diff ─────────────────────────────────────
//
// A diff lists both sides range by range: each range of the key space is
// listed on both sides at once (cut on both sides at the same key, see
// `SegmentControl::with_twin`) and merged on its own (`merge_range`), so a
// range is classified as soon as both of its halves arrive, whatever the
// other ranges are doing. Only the differing rows are put back in key order
// (`emit_ranges`), on their way to the one writer: the listing itself is not
// held to the key order, and what waits for it is the differing rows of
// ranges that finished ahead of the one being written, within an output
// budget.

/// Diff-row batches of a diff's ranges, linked in key order as the ranges
/// split (see `segment_order`).
pub type RangeOrder = SegmentOrder<DiffWriteBatch>;

/// What a range-aligned diff's writer reads: the ranges' rows in key order,
/// where it reached (published for the listing's reach), and what the
/// ranges classified (each adds its count when it finishes).
pub struct DiffRanges {
    pub order: Arc<RangeOrder>,
    pub head: Option<tokio::sync::watch::Sender<usize>>,
    pub tally: Arc<std::sync::Mutex<DiffTally>>,
    /// How far the written rows account for the key space (a diff into a
    /// local dataset, which an interrupted run commits for `--resume`).
    pub progress: Option<Arc<DiffProgress>>,
}

/// How far a range-aligned diff's written rows account for the key space:
/// every key up to `resume_after` was compared on both sides and its row,
/// if it differs, written. The emitter marks each batch it sends with the
/// last key it accounts for (a batch's last row, or the start of the range
/// it moved to: everything before a range's start belongs to the ranges
/// already read); the writer counts the batches it finished. Batches cut
/// short by a stopping run are not counted, so a resume from there lists
/// their keys again and writes each differing key once.
pub struct DiffProgress {
    left_prefix: String,
    /// The left key the run started after (`""`: the first key).
    started_after: String,
    /// Where each range starts, as a left key (start-after).
    starts: std::sync::Mutex<HashMap<usize, String>>,
    /// Ranges merged to their end. A stopping run seals the ranges it
    /// stopped, too: the writer must not count those as read.
    completed: std::sync::Mutex<std::collections::HashSet<usize>>,
    marks: std::sync::Mutex<ProgressMarks>,
    /// What the writer wrote, kept when the run stops part-way.
    partial: std::sync::Mutex<Option<DiffMergeOutcome>>,
}

#[derive(Default)]
struct ProgressMarks {
    /// Batches the emitter sent, and the writer finished.
    sent: usize,
    done: usize,
    /// `(n, key, equal_delta)`: every key up to `key` (relative to the left
    /// prefix) and `equal_delta` equal keys are accounted for once `n` batches
    /// are finished.
    pending: std::collections::VecDeque<(usize, Option<String>, usize)>,
    /// `None`: nothing yet (a relative `""` is the key equal to the prefix).
    covered: Option<String>,
    /// Equal keys strictly accounted for up to `covered`.
    covered_equal: usize,
}

impl ProgressMarks {
    fn push(&mut self, n: usize, key: Option<String>, equal_delta: usize) {
        if n <= self.done {
            self.apply(key, equal_delta);
        } else {
            self.pending.push_back((n, key, equal_delta));
        }
    }

    fn apply(&mut self, key: Option<String>, equal_delta: usize) {
        if let Some(key) = key
            && self.covered.as_ref().is_none_or(|c| key > *c)
        {
            self.covered = Some(key);
        }
        self.covered_equal += equal_delta;
    }
}

impl DiffProgress {
    /// Progress of a diff of `left_prefix` that starts after the left key
    /// `start` (`""`: from the first key).
    pub fn new(left_prefix: &str, start: &str) -> Self {
        let covered =
            (!start.is_empty()).then(|| start.strip_prefix(left_prefix).unwrap_or("").to_string());
        Self {
            left_prefix: left_prefix.to_string(),
            started_after: start.to_string(),
            starts: std::sync::Mutex::new(HashMap::new()),
            completed: std::sync::Mutex::new(std::collections::HashSet::new()),
            marks: std::sync::Mutex::new(ProgressMarks {
                covered,
                ..ProgressMarks::default()
            }),
            partial: std::sync::Mutex::new(None),
        }
    }

    /// Range `id` starts after the left key `start`.
    pub fn record_start(&self, id: usize, start: &str) {
        self.starts.lock().unwrap().insert(id, start.to_string());
    }

    /// Range `id` was merged to its end.
    pub fn completed(&self, id: usize) {
        self.completed.lock().unwrap().insert(id);
    }

    fn is_completed(&self, id: usize) -> bool {
        self.completed.lock().unwrap().contains(&id)
    }

    /// Release per-range tracking state once the emitter has moved past `id`.
    fn retire(&self, id: usize) {
        self.completed.lock().unwrap().remove(&id);
        self.starts.lock().unwrap().remove(&id);
    }

    /// Where range `id` starts, relative to the left prefix (`None`: at
    /// the first key).
    fn range_start(&self, id: usize) -> Option<String> {
        let starts = self.starts.lock().unwrap();
        let start = starts.get(&id).filter(|s| !s.is_empty())?;
        Some(
            start
                .strip_prefix(self.left_prefix.as_str())
                .unwrap_or("")
                .to_string(),
        )
    }

    /// The emitter moved to a range starting at `key`; `buffered`: rows of
    /// earlier ranges wait in its next batch.
    #[cfg_attr(not(test), allow(dead_code))]
    fn moved_to(&self, key: String, buffered: bool) {
        self.moved_to_with_equal(key, buffered, 0);
    }

    /// Like [`Self::moved_to`], also crediting `equal_count` equal keys covered
    /// up to `key`.
    fn moved_to_with_equal(&self, key: String, buffered: bool, equal_count: usize) {
        let mut marks = self.marks.lock().unwrap();
        let n = marks.sent + usize::from(buffered);
        marks.push(n, Some(key), equal_count);
    }

    /// The emitter is sending a batch whose last row is `key`, carrying
    /// `equal_count` equal keys strictly before `key`.
    fn sending(&self, key: Option<String>, equal_count: usize) {
        let mut marks = self.marks.lock().unwrap();
        marks.sent += 1;
        if key.is_some() || equal_count > 0 {
            let n = marks.sent;
            marks.push(n, key, equal_count);
        }
    }

    /// The writer finished a batch (wrote what remained of it).
    fn finished_batch(&self) {
        let mut marks = self.marks.lock().unwrap();
        marks.done += 1;
        while marks
            .pending
            .front()
            .is_some_and(|(n, _, _)| *n <= marks.done)
        {
            let (_, key, equal_delta) = marks.pending.pop_front().unwrap();
            marks.apply(key, equal_delta);
        }
    }

    /// The left key a resume continues after and the exact equal count covered
    /// up to that key, read atomically from the same `ProgressMarks` snapshot.
    pub fn resume_snapshot(&self) -> (String, usize) {
        let marks = self.marks.lock().unwrap();
        let after = match &marks.covered {
            Some(covered) => format!("{}{}", self.left_prefix, covered),
            None => String::new(),
        };
        (after, marks.covered_equal)
    }

    /// The left key a resume continues after: every key up to it is
    /// accounted for (`""`: none).
    pub fn resume_after(&self) -> String {
        self.resume_snapshot().0
    }
}

/// Where one range's merge sends its rows: its channel in the ranges' key
/// order, after taking a batch of the output budget (the range being written
/// never waits for one). `waiting` is told while it waits.
pub struct RangeOut {
    order: Arc<RangeOrder>,
    id: usize,
    tx: tokio::sync::mpsc::UnboundedSender<DiffWriteBatch>,
    waiting: Arc<dyn Fn(bool) + Send + Sync>,
    /// Fallback key hint (range start or last seen key) used when an
    /// `equal_only` batch carries no key so far ranges never jump ahead of
    /// near ranges in `SegmentOrder::waiters` with `key_hint == ""`.
    fallback_key: String,
}

impl RangeOut {
    pub fn new(
        order: Arc<RangeOrder>,
        id: usize,
        tx: tokio::sync::mpsc::UnboundedSender<DiffWriteBatch>,
        waiting: Arc<dyn Fn(bool) + Send + Sync>,
    ) -> Self {
        Self {
            order,
            id,
            tx,
            waiting,
            fallback_key: String::new(),
        }
    }

    pub fn with_fallback_key(mut self, key: String) -> Self {
        self.fallback_key = key;
        self
    }
}

impl RowOut for RangeOut {
    async fn send(&mut self, batch: DiffWriteBatch) -> Result<(), String> {
        let waiting = Arc::clone(&self.waiting);
        let key_hint = match batch.first_key().or(batch.progress_key.as_deref()) {
            Some(k) if !k.is_empty() => {
                self.fallback_key.clear();
                self.fallback_key.push_str(k);
                k
            }
            _ => self.fallback_key.as_str(),
        };
        let permit = self
            .order
            .acquire(self.id, key_hint, move |w| waiting(w))
            .await;
        self.tx
            .send(batch)
            .map_err(|_| "diff output stopped".to_string())?;
        // The writer gives it back as it reads the batch.
        permit.sent();
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }
}

/// Merge one range of a diff: `left` and `right` are its two halves, each
/// in key order; differing rows go to `out` in key order. `failed` is told
/// a failure before the halves' receivers are dropped.
#[allow(clippy::too_many_arguments)]
pub async fn merge_range(
    left: tokio::sync::mpsc::Receiver<ObjectPage>,
    right: tokio::sync::mpsc::Receiver<ObjectPage>,
    strip: (usize, usize),
    same_prefix: bool,
    compare: core::CompareMode,
    out: &mut RangeOut,
    aborted: &(dyn Fn() -> bool + Send + Sync),
    failed: &(dyn Fn(&str) + Send + Sync),
) -> Result<DiffTally, String> {
    let mut left = DiffSideStream::of_range(left, "left");
    let mut right = DiffSideStream::of_range(right, "right");
    let mut sink = DiffRowSink::for_compare(compare);
    sink.flush_rows = DIFF_RANGE_FLUSH_ROWS;
    let merged = match merge_diff_streams(
        &mut left,
        &mut right,
        strip,
        same_prefix,
        compare,
        out,
        &mut sink,
        aborted,
    )
    .await
    {
        Ok(()) => {
            let flushed = sink.flush_all(out).await;
            if flushed.is_ok() && sink.trailing_equal > 0 {
                out.send(DiffColumnBatch::equal_only(std::mem::take(
                    &mut sink.trailing_equal,
                )))
                .await
            } else {
                flushed
            }
        }
        Err(e) => Err(e),
    };
    if let Err(e) = &merged {
        failed(e);
    }
    merged?;
    let mut tally = sink.tally;
    tally.received_batches = left.received_batches + right.received_batches;
    tally.received_objects = left.received_objects + right.received_objects;
    Ok(tally)
}

/// Read the ranges' rows in key order into `writer_tx`, regrouped into
/// batches of `DIFF_SINK_FLUSH_ROWS`.
async fn emit_ranges(
    ranges: DiffRanges,
    mut writer_tx: tokio::sync::mpsc::Sender<DiffWriteBatch>,
    aborted: Arc<dyn Fn() -> bool + Send + Sync>,
) -> Result<DiffTally, String> {
    let DiffRanges {
        order,
        head,
        tally,
        progress,
    } = ranges;
    let progress = progress.as_deref();
    async fn send(
        tx: &mut tokio::sync::mpsc::Sender<DiffWriteBatch>,
        progress: Option<&DiffProgress>,
        batch: DiffWriteBatch,
    ) -> Result<(), String> {
        if let Some(progress) = progress {
            progress.sending(batch.last_key().map(str::to_string), batch.equal_count);
        }
        RowOut::send(tx, batch).await
    }
    struct Close<'a>(&'a RangeOrder);
    impl Drop for Close<'_> {
        fn drop(&mut self) {
            self.0.close();
        }
    }
    let _close = Close(&order);
    let mut current = order.first();
    let mut rx = current.and_then(|id| order.take_receiver(id));
    let mut last: Option<String> = None;
    let mut range_trailing_equal = 0usize;
    while let Some(id) = current {
        if aborted() {
            if let (Some(rx), Some(progress)) = (rx.as_mut(), progress) {
                while let Ok(batch) = rx.try_recv() {
                    order.release();
                    if !batch.is_empty() {
                        break;
                    }
                    if let Some(key) = batch.progress_key {
                        progress.moved_to_with_equal(key, false, batch.equal_count);
                    }
                }
            }
            return Err("run aborted before every range of the diff was merged".to_string());
        }
        if writer_tx.is_closed() {
            return Err("diff Parquet writer stopped (write error)".to_string());
        }
        let batch = match rx.as_mut() {
            Some(rx) => match rx.try_recv() {
                Ok(batch) => Some(batch),
                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => None,
                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => rx.recv().await,
            },
            None => None,
        };
        let Some(batch) = batch else {
            if progress.is_some_and(|p| !p.is_completed(id)) {
                return Err("a range of the diff stopped before its end".to_string());
            }
            if let Some(progress) = progress {
                progress.retire(id);
            }
            current = order.successor(id).await;
            rx = current.and_then(|next| order.take_receiver(next));
            if let (Some(head), Some(next)) = (&head, current) {
                head.send_replace(next);
            }
            let trailing = std::mem::take(&mut range_trailing_equal);
            if let (Some(progress), Some(next)) = (progress, current)
                && let Some(start) = progress.range_start(next)
            {
                progress.moved_to_with_equal(start, false, trailing);
            }
            continue;
        };
        order.release();
        if let (Some(prev), Some(first)) = (&last, batch.first_key())
            && first <= prev.as_str()
        {
            return Err(format!(
                "diff ranges returned keys {} ('{}' after '{}')",
                DIFF_ORDER_VIOLATION, first, prev
            ));
        }
        if let Some(tail) = batch.last_key() {
            match last.as_mut() {
                Some(prev) => {
                    prev.clear();
                    prev.push_str(tail);
                }
                None => last = Some(tail.to_string()),
            }
        }
        // Zero-copy forward: `AsyncParquetOutput` already coalesces batches up to
        // `row_group_size` without copying, so re-chunking here only wasted CPU/RAM.
        if !batch.is_empty() {
            send(&mut writer_tx, progress, batch).await?;
        } else if let Some(key) = batch.progress_key {
            if let Some(progress) = progress {
                progress.moved_to_with_equal(key, false, batch.equal_count);
            }
        } else if batch.equal_count > 0 {
            range_trailing_equal += batch.equal_count;
        }
    }
    if aborted() {
        return Err("run aborted before every range of the diff was merged".to_string());
    }
    Ok(*tally.lock().unwrap())
}

/// [`run_diff_merge_with`] over a range-aligned diff's ranges.
pub async fn run_diff_ranges<W: crate::utils::AsyncByteSink>(
    ranges: DiffRanges,
    parquet: Option<&mut crate::utils::AsyncParquetOutput<W>>,
    options: DiffOptions,
    aborted: impl Fn() -> bool + Send + Sync + 'static,
) -> Result<DiffMergeOutcome, String> {
    let (writer_tx, writer_rx) =
        tokio::sync::mpsc::channel::<DiffWriteBatch>(DIFF_WRITE_PIPELINE_CAP);
    let aborted: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(aborted);
    let progress = ranges.progress.clone();
    let emitter = tokio::spawn(emit_ranges(ranges, writer_tx, Arc::clone(&aborted)));
    run_diff_pipeline(
        writer_rx,
        emitter,
        match parquet {
            Some(p) => DiffParquetOut::Borrowed(p),
            None => DiffParquetOut::None,
        },
        options,
        aborted,
        None,
        progress,
    )
    .await
}

#[cfg(test)]
mod progress_tests {
    use super::*;

    #[test]
    fn progress_counts_only_what_the_writer_finished() {
        let p = DiffProgress::new("p/", "");
        assert_eq!(p.resume_after(), "", "nothing yet");
        p.record_start(1, "p/m");
        p.moved_to(p.range_start(1).unwrap(), false);
        assert_eq!(p.resume_after(), "p/m");
        p.sending(Some("q".to_string()), 10);
        p.record_start(2, "p/t");
        p.moved_to(p.range_start(2).unwrap(), true);
        assert_eq!(
            p.resume_snapshot(),
            ("p/m".to_string(), 0),
            "not written yet"
        );
        p.finished_batch();
        assert_eq!(p.resume_snapshot(), ("p/q".to_string(), 10));
        p.sending(Some("u".to_string()), 5);
        p.finished_batch();
        assert_eq!(p.resume_snapshot(), ("p/u".to_string(), 15));
    }

    #[test]
    fn progress_of_a_resume_starts_at_its_checkpoint() {
        let p = DiffProgress::new("p/", "p/k");
        assert_eq!(p.resume_after(), "p/k");
        let q = DiffProgress::new("p/", "");
        q.sending(Some(String::new()), 0);
        q.finished_batch();
        assert_eq!(q.resume_after(), "p/");
    }

    #[test]
    fn progress_ignores_the_order_of_send_and_finish() {
        let p = DiffProgress::new("", "");
        p.finished_batch();
        p.sending(Some("b".to_string()), 3);
        assert_eq!(p.resume_snapshot(), ("b".to_string(), 3));
    }
}

#[cfg(test)]
mod verify_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn changed_batch(keys: &[&str]) -> DiffWriteBatch {
        let mut lp = ObjectPage::new();
        let mut rp = ObjectPage::new();
        let mut batch = DiffColumnBatch::new();
        for (i, &k) in keys.iter().enumerate() {
            lp.push(k, ObjectProps::new_open(0, 7, [1; 16]));
            rp.push(k, ObjectProps::new_open(0, 7, [2; 16]));
            batch.push_changed(&lp, i, &rp, i, k);
        }
        batch
    }

    fn counting_verifier(calls: Arc<AtomicUsize>) -> ChecksumVerifier {
        Arc::new(move |_key: String| {
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Some(true) })
        })
    }

    async fn verify(
        batch: DiffWriteBatch,
        verifier: &ChecksumVerifier,
        aborted: &(dyn Fn() -> bool + Send + Sync),
    ) -> (DiffWriteBatch, usize, usize) {
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        VerifyingBatch::start(
            batch,
            verifier,
            &slots,
            aborted,
            None,
            std::future::pending(),
        )
        .await
        .settle()
        .await
    }

    #[tokio::test]
    async fn verify_batch_proves_equal_pairs() {
        let calls = Arc::new(AtomicUsize::new(0));
        let verifier = counting_verifier(Arc::clone(&calls));
        let (kept, proven, unverified) =
            verify(changed_batch(&["a", "b"]), &verifier, &|| false).await;
        assert!(kept.is_empty());
        assert_eq!((proven, unverified), (2, 0));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_late_verification_does_not_hold_back_the_next_ones() {
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        let verifier: ChecksumVerifier = Arc::new(move |key: String| {
            counted.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                if key == "a" {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
                Some(true)
            })
        });
        let slots = Arc::new(tokio::sync::Semaphore::new(2));
        let keys = ["a", "b", "c", "d", "e"];
        let started = tokio::time::timeout(
            Duration::from_secs(1),
            VerifyingBatch::start(
                changed_batch(&keys),
                &verifier,
                &slots,
                &|| false,
                None,
                std::future::pending(),
            ),
        )
        .await
        .expect("the late pair holds one slot, not the batch");
        assert_eq!(calls.load(Ordering::SeqCst), keys.len());
        let (kept, proven, unverified) = started.settle().await;
        assert!(kept.is_empty());
        assert_eq!((proven, unverified), (keys.len(), 0));
    }

    #[tokio::test]
    async fn verify_batch_starts_nothing_once_aborted() {
        let calls = Arc::new(AtomicUsize::new(0));
        let verifier = counting_verifier(Arc::clone(&calls));
        let (kept, proven, _) = verify(changed_batch(&["a", "b"]), &verifier, &|| true).await;
        assert_eq!(kept.len(), 2);
        assert_eq!(proven, 0);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn verify_batch_skips_disjoint_checksum_algorithms() {
        let mut lp = ObjectPage::new();
        let mut rp = ObjectPage::new();
        let mut batch = DiffColumnBatch::new();
        let specs = [
            ("disjoint", "CRC32", "SHA256"),
            ("shared", "SHA256", "SHA256"),
            ("omitted", "CRC64NVME", ""),
        ];
        for (i, (key, l_alg, r_alg)) in specs.iter().enumerate() {
            let mut left = ObjectProps::new_open(0, 7, [1; 16]);
            left.set_checksum_alg_mask(crate::core::checksum_algorithm_bit(l_alg));
            let mut right = ObjectProps::new_open(0, 7, [2; 16]);
            right.set_checksum_alg_mask(crate::core::checksum_algorithm_bit(r_alg));
            lp.push(key, left);
            rp.push(key, right);
            batch.push_changed(&lp, i, &rp, i, key);
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let verifier = counting_verifier(Arc::clone(&calls));
        let (kept, proven, unverified) = verify(batch, &verifier, &|| false).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!((proven, unverified), (2, 1));
        assert_eq!(kept.len(), 1);
        assert_eq!(kept.key(0), "disjoint");
    }
}

#[cfg(test)]
mod tests {
    use super::{part_file_name, render_text_row};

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
        let top = super::top_prefixes(&stats, 10);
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
        let top = super::top_prefixes(&stats, 5);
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
        let merged_top = super::top_prefixes(&w1, 5);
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
