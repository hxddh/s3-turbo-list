use log::info;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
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

#[derive(Debug, Clone, Copy)]
struct ListStreamingStats {
    received_batches: usize,
    received_objects: usize,
    streamed_rows: usize,
    bytes_total: u64,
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

/// Hard cap on tracked prefixes per worker (Space-Saving heavy-hitter sketch).
/// Exact for buckets with <= 256 unique prefixes; caps RAM at ~16 KiB/worker on
/// buckets with millions of unique directories (e.g. UUID/date-per-object).
const PREFIX_SKETCH_CAPACITY: usize = 256;

/// Bounded heavy-hitter prefix tracker plus exact total object & byte counters.
#[derive(Debug, Default)]
struct PrefixStats {
    entries: HashMap<String, PrefixAggregate, foldhash::fast::RandomState>,
    total_objects: usize,
    total_bytes: u64,
}

impl PrefixStats {
    #[inline]
    fn len(&self) -> usize {
        self.entries.len()
    }

    #[inline]
    fn min_est(&self) -> usize {
        if self.entries.len() < PREFIX_SKETCH_CAPACITY {
            return 0;
        }
        self.entries
            .values()
            .map(|a| a.est_objects)
            .min()
            .unwrap_or(0)
    }

    #[inline]
    fn add_run(&mut self, prefix: &str, objects: usize, bytes: u64) {
        self.total_objects += objects;
        self.total_bytes = self.total_bytes.saturating_add(bytes);
        if let Some(entry) = self.entries.get_mut(prefix) {
            entry.est_objects = entry.est_objects.saturating_add(objects);
            entry.objects += objects;
            entry.bytes = entry.bytes.saturating_add(bytes);
            return;
        }
        if self.entries.len() < PREFIX_SKETCH_CAPACITY {
            self.entries.insert(
                prefix.to_owned(),
                PrefixAggregate {
                    est_objects: objects,
                    objects,
                    bytes,
                },
            );
            return;
        }
        // Classic Space-Saving (Metwally et al.): unconditionally replace the
        // minimum-estimate slot with `min_est + objects`, reusing the evicted
        // key's heap buffer via `remove_entry`.
        let min_key_ptr: Option<(*const str, usize)> = self
            .entries
            .iter()
            .min_by_key(|(_, a)| (a.est_objects, a.objects, a.bytes))
            .map(|(k, a)| (k.as_str() as *const str, a.est_objects));
        if let Some((key_ptr, min_est)) = min_key_ptr {
            // SAFETY: `key_ptr` points to a key currently stored in `self.entries`;
            // we borrow it strictly for the lookup inside `remove_entry` before
            // the map mutates or drops the key.
            let removed = unsafe { self.entries.remove_entry(&*key_ptr) };
            if let Some((mut reused_key, _)) = removed {
                reused_key.clear();
                reused_key.push_str(prefix);
                self.entries.insert(
                    reused_key,
                    PrefixAggregate {
                        est_objects: min_est.saturating_add(objects),
                        objects,
                        bytes,
                    },
                );
            }
        }
    }

    /// Parallel Space-Saving merge (Cafaro et al.): preserves the upper-bound
    /// heavy-hitter guarantee across independent worker sketches.
    fn merge(&mut self, other: PrefixStats) {
        self.total_objects += other.total_objects;
        self.total_bytes = self.total_bytes.saturating_add(other.total_bytes);
        if self.entries.is_empty() {
            self.entries = other.entries;
            return;
        }
        if other.entries.is_empty() {
            return;
        }
        let min_self = self.min_est();
        let min_other = other.min_est();

        // Keys only in `self` receive `min_other` as their conservative upper
        // bound from `other`; keys present in both sum both estimates and exact counts.
        let mut merged: HashMap<String, PrefixAggregate, foldhash::fast::RandomState> =
            HashMap::with_capacity_and_hasher(
                self.entries.len() + other.entries.len(),
                foldhash::fast::RandomState::default(),
            );
        for (prefix, mut agg) in self.entries.drain() {
            agg.est_objects = agg.est_objects.saturating_add(min_other);
            merged.insert(prefix, agg);
        }
        for (prefix, agg) in other.entries {
            if let Some(entry) = merged.get_mut(&prefix) {
                // Subtract the placeholder `min_other` before adding the exact `agg.est_objects`.
                entry.est_objects = entry
                    .est_objects
                    .saturating_sub(min_other)
                    .saturating_add(agg.est_objects);
                entry.objects += agg.objects;
                entry.bytes = entry.bytes.saturating_add(agg.bytes);
            } else {
                merged.insert(
                    prefix,
                    PrefixAggregate {
                        est_objects: agg.est_objects.saturating_add(min_self),
                        objects: agg.objects,
                        bytes: agg.bytes,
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
            self.entries = ranked.into_iter().collect();
        } else {
            self.entries = merged;
        }
    }
}

/// Capacity for the coordinator→worker channels. A small bound matches the
/// incoming batch cadence; when it stays full the output governor reads that as
/// saturation and adds a writer.
const LIST_WORKER_CHANNEL_CAPACITY: usize = 64;

/// Parquet output workers the coordinator starts with; the governor grows this
/// on demand up to the worker cap.
const INITIAL_LIST_WORKERS: usize = 1;

/// Hard cap on output workers regardless of core count (bounds part-file count
/// and concurrent Parquet encoder memory on very large machines).
pub const MAX_LIST_OUTPUT_WORKERS: usize = 16;

/// Window over which the coordinator judges output saturation before adding a
/// writer. Short enough to ramp to full core utilization rapidly on fast
/// stores, long enough to ignore momentary bursts.
const OUTPUT_GROW_SAMPLE: Duration = Duration::from_millis(50);

/// Minimum batches observed in a window before a grow decision is trusted.
const OUTPUT_GROW_MIN_BATCHES: usize = 8;

/// Per-writer busy fraction above which the writers are the bottleneck (they
/// spent most of the window encoding+compressing rather than waiting for input),
/// so adding a writer should raise throughput. A channel-full signal is too
/// brittle here — the bounded prefetch buffer masks the bottleneck — so the
/// governor measures the writers' actual CPU-busy time directly.
const OUTPUT_GROW_BUSY_FRACTION: f64 = 0.85;

/// Upper bound on output writers: the machine's parallelism, hard-capped. More
/// writers than cores only thrash, since each does CPU-bound encode+compress.
fn list_output_worker_cap() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .clamp(INITIAL_LIST_WORKERS, MAX_LIST_OUTPUT_WORKERS)
}

/// Grow the writer pool when the writers were CPU-busy at least
/// `OUTPUT_GROW_BUSY_FRACTION` of the window (so they, not the input, are the
/// bottleneck) and we are still below the cap. On a rate-limited store the
/// writers idle waiting for input, busy fraction stays low, and the pool stays
/// at one writer.
fn output_should_grow(busy_fraction: f64, batches: usize, workers: usize, cap: usize) -> bool {
    workers < cap
        && batches >= OUTPUT_GROW_MIN_BATCHES
        && busy_fraction >= OUTPUT_GROW_BUSY_FRACTION
}

/// Writers a grow adds: as many as there are (doubling), up to the cap.
fn output_grow_by(workers: usize, cap: usize) -> usize {
    workers.max(1).min(cap.saturating_sub(workers))
}

/// Route one batch to a worker.
///
/// When `segment_worker` is `Some` (local `-o DIR` with mid-run WAL commits),
/// each `segment_id` is pinned to a single worker for its entire lifetime so
/// batches from that segment are written and durably committed strictly in
/// ascending key order; newly seen segments still balance across all active
/// (including newly grown) workers.
///
/// When `segment_worker` is `None` (`-o s3://` or tests without WAL), prefers
/// `segment_id % k` for locality and spills round-robin if that worker is full.
async fn route_batch(
    senders: &[tokio::sync::mpsc::Sender<ObjectPage>],
    rr: &mut usize,
    segment_worker: Option<&mut HashMap<u32, usize>>,
    mut batch: ObjectPage,
) -> Result<(), ()> {
    let k = senders.len();
    if let Some(map) = segment_worker {
        let target = if let Some(&w) = map.get(&batch.segment_id) {
            w
        } else {
            let mut chosen = *rr % k;
            for off in 0..k {
                let i = (*rr + off) % k;
                if senders[i].capacity() > 0 {
                    chosen = i;
                    break;
                }
            }
            *rr = (chosen + 1) % k;
            map.insert(batch.segment_id, chosen);
            chosen
        };
        return senders[target].send(batch).await.map_err(|_| ());
    }
    if k == 1 {
        return senders[0].send(batch).await.map_err(|_| ());
    }
    let preferred = (batch.segment_id as usize) % k;
    match senders[preferred].try_send(batch) {
        Ok(()) => return Ok(()),
        Err(tokio::sync::mpsc::error::TrySendError::Full(b)) => batch = b,
        Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => return Err(()),
    }
    for off in 0..k {
        let i = (*rr + off) % k;
        if i == preferred {
            continue;
        }
        match senders[i].try_send(batch) {
            Ok(()) => {
                *rr = (i + 1) % k;
                return Ok(());
            }
            Err(tokio::sync::mpsc::error::TrySendError::Full(b)) => batch = b,
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => return Err(()),
        }
    }
    senders[preferred].send(batch).await.map_err(|_| ())
}

/// Merge worker-local prefix aggregates into one summary sketch at finalize.
fn merge_prefix_stats(dst: &mut PrefixStats, src: PrefixStats) {
    dst.merge(src);
}

/// Close the listing channel ahead of a final drain.
fn close_and_drain_start(rx: &mut tokio::sync::mpsc::Receiver<ObjectPage>) {
    rx.close();
}

async fn drain_buffered_batches(
    rx: &mut tokio::sync::mpsc::Receiver<ObjectPage>,
    senders: &[tokio::sync::mpsc::Sender<ObjectPage>],
    rr: &mut usize,
    mut segment_worker: Option<&mut HashMap<u32, usize>>,
) -> bool {
    close_and_drain_start(rx);
    while let Some(batch) = rx.recv().await {
        if route_batch(senders, rr, segment_worker.as_deref_mut(), batch)
            .await
            .is_err()
        {
            return false;
        }
    }
    true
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

/// Result returned by a single Parquet output worker.
struct ListWorkerResult {
    parts: Vec<core::OutputPart>,
    stats: ListStreamingStats,
    prefix_stats: PrefixStats,
    parquet_rows: usize,
    output_ok: bool,
}

fn open_list_parquet(
    writer: crate::s3_output::PartWriter,
    worker_idx: usize,
    output_config: &OutputConfig,
    worker_0_in_flight: Option<Arc<AtomicUsize>>,
) -> crate::utils::AsyncParquetOutput<crate::s3_output::PartWriter> {
    let out = crate::utils::AsyncParquetOutput::with_settings(
        writer,
        if output_config.versions {
            crate::utils::Layout::ListVersions
        } else {
            crate::utils::Layout::List
        },
        output_config.row_group_size,
        &output_config.compression,
        output_config.compression_level,
    );
    if worker_idx == 0
        && let Some(shared) = worker_0_in_flight
    {
        out.with_shared_max_in_flight(shared)
    } else {
        out.with_max_in_flight(if worker_idx == 0 {
            std::thread::available_parallelism()
                .map_or(2, |n| n.get())
                .clamp(2, 8)
        } else {
            1
        })
    }
}

/// A single Parquet output worker: owns its current output file and
/// `AsyncParquetOutput`, ingests batches forwarded by the coordinator,
/// optionally rotates and durably WAL-commits closed parts mid-run, and on
/// channel close finalizes its remaining Parquet writer.
#[allow(clippy::too_many_arguments)]
async fn list_output_worker(
    mut rx: tokio::sync::mpsc::Receiver<ObjectPage>,
    worker_idx: usize,
    mut current_index: usize,
    sink: PartSink,
    output_config: OutputConfig,
    g_state: core::GlobalState,
    busy_nanos: Arc<AtomicU64>,
    wal: Option<Arc<crate::checkpoint::WalCommitter>>,
    worker_0_in_flight: Option<Arc<AtomicUsize>>,
) -> ListWorkerResult {
    let mut stats = ListStreamingStats {
        received_batches: 0,
        received_objects: 0,
        streamed_rows: 0,
        bytes_total: 0,
    };
    let mut prefix_stats = PrefixStats::default();
    let mut prefix_folder = PrefixRunFolder::default();
    let mut output_ok = true;
    let mut parts: Vec<core::OutputPart> = Vec::new();
    let mut total_parquet_rows: usize = 0;
    let mut part_path = sink.describe(current_index);

    let writer = match sink.open(current_index).await {
        Ok(w) => w,
        Err(e) => {
            g_state.note_output_error(e);
            g_state.inc_output_error();
            return ListWorkerResult {
                parts: vec![core::OutputPart {
                    index: current_index,
                    rows: 0,
                }],
                stats,
                prefix_stats,
                parquet_rows: 0,
                output_ok: false,
            };
        }
    };
    let mut parquet = Some(open_list_parquet(
        writer,
        worker_idx,
        &output_config,
        worker_0_in_flight.clone(),
    ));
    let mut seg_max_keys: HashMap<u32, String> = HashMap::new();
    let mut seg_cursor_scratch = String::new();

    while let Some(batch) = rx.recv().await {
        let seg_id_for_wal = if wal.is_some() {
            batch.last_key().map(|k| {
                seg_cursor_scratch.clear();
                seg_cursor_scratch.push_str(k);
                batch.segment_id
            })
        } else {
            None
        };
        // Time the encode+compress so the coordinator can see when writers are
        // the bottleneck and add another.
        let work_start = Instant::now();
        let result = ingest_list_streaming_batch(
            parquet.as_mut().expect("open parquet writer"),
            &mut prefix_stats,
            &mut prefix_folder,
            &mut stats,
            batch,
        )
        .await;
        busy_nanos.fetch_add(work_start.elapsed().as_nanos() as u64, Ordering::Relaxed);
        if let Err(e) = result {
            output_ok = false;
            if !g_state.is_quit() {
                g_state.note_output_error(format!("{}: {}", part_path, e));
                g_state.inc_output_error();
            }
            break;
        }
        if let (Some(wal_ref), Some(seg_id)) = (&wal, seg_id_for_wal) {
            match seg_max_keys.get_mut(&seg_id) {
                Some(existing) => {
                    if seg_cursor_scratch.as_str() > existing.as_str() {
                        existing.clear();
                        existing.push_str(&seg_cursor_scratch);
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
                    sink.discard(current_index).await;
                    g_state.note_output_error(format!("{}: {}", part_path, e));
                    output_ok = false;
                    g_state.inc_output_error();
                    break;
                }
                let wal_clone = Arc::clone(wal_ref);
                let flushed_cursors = std::mem::take(&mut seg_max_keys);
                let finished_idx = current_index;
                let commit_res = tokio::task::spawn_blocking(move || {
                    wal_clone.publish_list_part_and_commit(finished_idx, &flushed_cursors)
                })
                .await
                .map_err(|e| format!("WAL commit task failed: {}", e))
                .and_then(|r| r);
                if let Err(e) = commit_res {
                    sink.discard(finished_idx).await;
                    g_state.note_output_error(e);
                    output_ok = false;
                    g_state.inc_output_error();
                    break;
                }
                parts.push(core::OutputPart {
                    index: finished_idx,
                    rows: open_rows,
                });
                total_parquet_rows += open_rows;

                current_index = wal_ref.alloc_part_index();
                part_path = sink.describe(current_index);
                match sink.open(current_index).await {
                    Ok(w) => {
                        parquet = Some(open_list_parquet(
                            w,
                            worker_idx,
                            &output_config,
                            worker_0_in_flight.clone(),
                        ));
                    }
                    Err(e) => {
                        g_state.note_output_error(e);
                        output_ok = false;
                        g_state.inc_output_error();
                        break;
                    }
                }
            }
        }
    }

    prefix_folder.flush(&mut prefix_stats);

    if let Some(closing) = parquet.take() {
        let skip_s3_close_on_quit = matches!(sink, PartSink::S3(_)) && g_state.is_quit();
        if output_ok && !skip_s3_close_on_quit {
            let final_rows = closing.total_rows();
            if let Err(e) = closing.close().await {
                sink.discard(current_index).await;
                output_ok = false;
                if !g_state.is_quit() {
                    g_state.note_output_error(format!("{}: {}", part_path, e));
                    g_state.inc_output_error();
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

    ListWorkerResult {
        parts,
        stats,
        prefix_stats,
        parquet_rows: total_parquet_rows,
        output_ok,
    }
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

/// Like [`data_map_task_list_streaming`], optionally rotating and durably
/// WAL-committing parts mid-run via `wal` on local `-o DIR` runs.
pub async fn data_map_task_list_streaming_with_wal(
    mut ctx: DataMapContext,
    sink: PartSink,
    first_index: usize,
    output_config: OutputConfig,
    wal: Option<Arc<crate::checkpoint::WalCommitter>>,
) {
    ctx.start();

    info!("Data Map Task — list streaming started");

    // Start the worker pool; the output governor grows it on demand.
    let worker_cap = list_output_worker_cap();
    // Shared CPU-busy accumulator across all writers (encode+compress nanos).
    let busy_nanos = Arc::new(AtomicU64::new(0));
    // Worker 0 starts with up to 8 parallel ZSTD row-group encoders when
    // running solo, and scales down to 2 if the governor spawns additional
    // workers so aggregate memory stays tightly bounded.
    let worker_0_in_flight = Arc::new(AtomicUsize::new(
        std::thread::available_parallelism()
            .map_or(2, |n| n.get())
            .clamp(2, 8),
    ));
    let mut senders: Vec<tokio::sync::mpsc::Sender<ObjectPage>> = Vec::with_capacity(worker_cap);
    let mut handles: Vec<tokio::task::JoinHandle<ListWorkerResult>> =
        Vec::with_capacity(worker_cap);
    let mut next_plain_index = first_index;
    let mut alloc_part = |wal: &Option<Arc<crate::checkpoint::WalCommitter>>| -> usize {
        if let Some(w) = wal {
            w.alloc_part_index()
        } else {
            let idx = next_plain_index;
            next_plain_index += 1;
            idx
        }
    };
    for worker_idx in 0..INITIAL_LIST_WORKERS {
        let part_index = alloc_part(&wal);
        let (w_tx, w_rx) = tokio::sync::mpsc::channel(LIST_WORKER_CHANNEL_CAPACITY);
        let handle = tokio::spawn(list_output_worker(
            w_rx,
            worker_idx,
            part_index,
            sink.clone(),
            output_config.clone(),
            ctx.g_state.clone(),
            Arc::clone(&busy_nanos),
            wal.clone(),
            (worker_idx == 0).then(|| Arc::clone(&worker_0_in_flight)),
        ));
        senders.push(w_tx);
        handles.push(handle);
    }

    let started_at = Instant::now();
    let write_started_at = Instant::now();
    let mut last_ts = core::epoch_secs();
    // Coordinator-side counters for heartbeat logging only; authoritative stats
    // come from the merged worker results at finalize time.
    let mut routed_batches: usize = 0;
    let mut routed_objects: usize = 0;
    // Output governor state: round-robin cursor, per-window batch count, and the
    // writers' cumulative busy-nanos at the last evaluation.
    let mut rr: usize = 0;
    let mut segment_worker: Option<HashMap<u32, usize>> = wal.as_ref().map(|_| HashMap::new());
    let mut batch_window: usize = 0;
    let mut last_busy_nanos: u64 = 0;
    let mut last_grow_eval = Instant::now();

    loop {
        let recv_result = ctx.data_map_channel.recv().await;

        match recv_result {
            Some(batch) => {
                routed_batches += 1;
                routed_objects += batch.len();
                if route_batch(&senders, &mut rr, segment_worker.as_mut(), batch)
                    .await
                    .is_err()
                {
                    log::error!("Data Map Task — list streaming worker gone, finalizing output");
                    ctx.g_state.inc_output_error();
                    coordinator_finalize(
                        senders,
                        handles,
                        &ctx.g_state,
                        started_at,
                        write_started_at,
                    )
                    .await;
                    ctx.complete();
                    ctx.quit();
                    return;
                }
                batch_window += 1;

                // Output governor: if the writers were CPU-busy most of the
                // window (they, not the input, are the bottleneck) and we are
                // below the cap, add a writer with its own part-file.
                let now_i = Instant::now();
                let window = now_i.duration_since(last_grow_eval);
                if window >= OUTPUT_GROW_SAMPLE {
                    let busy_now = busy_nanos.load(Ordering::Relaxed);
                    let busy_delta = busy_now.saturating_sub(last_busy_nanos);
                    // Busy fraction = writer CPU time / (wall window × current writers).
                    let capacity_nanos = window.as_secs_f64() * senders.len() as f64 * 1e9;
                    let busy_fraction = busy_delta as f64 / capacity_nanos.max(1.0);
                    if output_should_grow(busy_fraction, batch_window, senders.len(), worker_cap) {
                        // Throttle worker 0's per-file encoder fan-out before adding
                        // extra workers so total in-flight row groups stays bounded.
                        worker_0_in_flight.store(2, Ordering::Relaxed);
                        // Double: writers busy now stay busy, and adding one
                        // a window at a time took 7.75 s to fill 32 cores.
                        for _ in 0..output_grow_by(senders.len(), worker_cap) {
                            let worker_idx = senders.len();
                            let part_index = alloc_part(&wal);
                            let (w_tx, w_rx) =
                                tokio::sync::mpsc::channel(LIST_WORKER_CHANNEL_CAPACITY);
                            handles.push(tokio::spawn(list_output_worker(
                                w_rx,
                                worker_idx,
                                part_index,
                                sink.clone(),
                                output_config.clone(),
                                ctx.g_state.clone(),
                                Arc::clone(&busy_nanos),
                                wal.clone(),
                                None,
                            )));
                            senders.push(w_tx);
                        }
                        info!(
                            "Data Map Task — output scaled to {} Parquet writers (writers {:.0}% busy)",
                            senders.len(),
                            busy_fraction * 100.0
                        );
                    }
                    batch_window = 0;
                    last_busy_nanos = busy_now;
                    last_grow_eval = now_i;
                }
            }
            None => {
                info!("Data Map Task — list streaming channel disconnected, finalizing output");
                coordinator_finalize(senders, handles, &ctx.g_state, started_at, write_started_at)
                    .await;
                ctx.complete();
                return;
            }
        }

        if ctx.is_quit() {
            // Drain buffered batches before finalizing; without this, an
            // interrupt drops in-channel batches from segments the final
            // checkpoint save records as completed, and a later --resume
            // skips those segments — a silent hole in the combined output.
            if !drain_buffered_batches(
                &mut ctx.data_map_channel,
                &senders,
                &mut rr,
                segment_worker.as_mut(),
            )
            .await
            {
                log::error!("Data Map Task — list streaming worker gone, finalizing output");
                ctx.g_state.inc_output_error();
            }
            info!("Data Map Task — list streaming force quit, finalizing output");
            coordinator_finalize(senders, handles, &ctx.g_state, started_at, write_started_at)
                .await;
            ctx.complete();
            return;
        } else if !ctx.all_list_tasks_is_running() {
            // Drained batches are forwarded straight to finalize; no further
            // pool growth on this path.
            if !drain_buffered_batches(
                &mut ctx.data_map_channel,
                &senders,
                &mut rr,
                segment_worker.as_mut(),
            )
            .await
            {
                log::error!("Data Map Task — list streaming worker gone, finalizing output");
                ctx.g_state.inc_output_error();
            }
            info!("Data Map Task — list streaming all list tasks done, finalizing output");
            coordinator_finalize(senders, handles, &ctx.g_state, started_at, write_started_at)
                .await;
            ctx.complete();
            return;
        }

        let now = core::epoch_secs();
        if now - last_ts > core::DEFAULT_TASK_HEARTBEAT_INTERVAL_SECS {
            let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
            info!(
                "Data Map Task — list streaming received batches {}, received objects {}, {:.0} objects/sec",
                routed_batches,
                routed_objects,
                routed_objects as f64 / elapsed
            );
            last_ts = now;
        }
    }
}

/// Drain the worker pool: drop all senders (so workers observe channel close and
/// finalize their own Parquet outputs), await all workers, merge their results
/// and record run metrics.
async fn coordinator_finalize(
    senders: Vec<tokio::sync::mpsc::Sender<ObjectPage>>,
    handles: Vec<tokio::task::JoinHandle<ListWorkerResult>>,
    g_state: &core::GlobalState,
    started_at: Instant,
    write_started_at: Instant,
) {
    // Drop senders so each worker's rx.recv() returns None and it finalizes.
    drop(senders);

    let mut merged_stats = ListStreamingStats {
        received_batches: 0,
        received_objects: 0,
        streamed_rows: 0,
        bytes_total: 0,
    };
    let mut merged_prefix_stats = PrefixStats::default();
    let mut parquet_rows: usize = 0;
    let mut output_ok = true;
    let mut worker_panicked = false;
    let mut parts: Vec<core::OutputPart> = Vec::with_capacity(handles.len());

    for handle in handles {
        match handle.await {
            Ok(result) => {
                parts.extend(result.parts);
                merged_stats.received_batches += result.stats.received_batches;
                merged_stats.received_objects += result.stats.received_objects;
                merged_stats.streamed_rows += result.stats.streamed_rows;
                merged_stats.bytes_total = merged_stats
                    .bytes_total
                    .saturating_add(result.stats.bytes_total);
                merge_prefix_stats(&mut merged_prefix_stats, result.prefix_stats);
                parquet_rows += result.parquet_rows;
                output_ok &= result.output_ok;
            }
            Err(e) => {
                log::error!("Data Map Task — list streaming worker join error: {}", e);
                output_ok = false;
                worker_panicked = true;
            }
        }
    }

    if worker_panicked || (!output_ok && !g_state.is_quit()) {
        g_state.inc_output_error();
    }
    if output_ok {
        g_state.set_list_output_complete();
    }

    let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
    let write_elapsed = write_started_at.elapsed().as_secs_f64();
    parts.sort_by_key(|part| part.index);
    g_state.record_data(list_summary(
        &merged_prefix_stats,
        &merged_stats,
        parquet_rows,
        parts,
    ));
    info!(
        "Data Map Task — list streaming complete: streamed rows {}, received batches {}, received objects {}, unique prefixes {}, elapsed {:.3}s, {:.0} objects/sec",
        merged_stats.streamed_rows,
        merged_stats.received_batches,
        merged_stats.received_objects,
        merged_prefix_stats.len(),
        elapsed,
        merged_stats.received_objects as f64 / elapsed,
    );
    info!(
        "Data Map Task — list streaming output metrics: Parquet rows {}, write elapsed {:.3}s",
        parquet_rows, write_elapsed,
    );
}

pub async fn data_map_task_list_summary_only(mut ctx: DataMapContext) {
    ctx.start();

    info!("Data Map Task — list summary-only started");

    let mut prefix_stats = PrefixStats::default();
    let started_at = Instant::now();
    let mut last_ts = core::epoch_secs();
    let mut stats = ListStreamingStats {
        received_batches: 0,
        received_objects: 0,
        streamed_rows: 0,
        bytes_total: 0,
    };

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

        let now = core::epoch_secs();
        if now - last_ts > core::DEFAULT_TASK_HEARTBEAT_INTERVAL_SECS {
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
            last_ts = now;
        }
    }
}

/// Stream a list run as NDJSON rows on stdout.
pub async fn data_map_task_list_stdout(ctx: DataMapContext) {
    let stdout = tokio::io::stdout();
    let writer = tokio::io::BufWriter::with_capacity(512 * 1024, stdout);
    data_map_task_list_text_writer(ctx, writer).await;
}

/// Per-second `YYYY-MM-DDTHH:MM:SS.` prefix cache for `push_rfc3339_millis_cached`:
/// rows in a listing overwhelmingly cluster in time, avoiding both calendar
/// math and hour/minute/second division per row.
struct DatePrefixCache {
    day: i64,
    sec: u64,
    prefix: [u8; 20],
}

impl Default for DatePrefixCache {
    fn default() -> Self {
        Self {
            day: i64::MIN,
            sec: u64::MAX,
            prefix: *b"1970-01-01T00:00:00.",
        }
    }
}

const STDOUT_COALESCE_BYTES: usize = 512 * 1024;

/// Stream a list run as NDJSON rows into `writer`.
pub async fn data_map_task_list_text_writer<W>(mut ctx: DataMapContext, mut writer: W)
where
    W: tokio::io::AsyncWrite + Unpin + Send,
{
    ctx.start();

    info!("Data Map Task — list stdout started");

    let mut prefix_stats = PrefixStats::default();
    let mut prefix_folder = PrefixRunFolder::default();
    let started_at = Instant::now();
    let mut last_ts = core::epoch_secs();
    let mut stats = ListStreamingStats {
        received_batches: 0,
        received_objects: 0,
        streamed_rows: 0,
        bytes_total: 0,
    };
    let mut out_buf = Vec::with_capacity(STDOUT_COALESCE_BYTES + 128 * 1024);
    let mut date_cache = DatePrefixCache::default();

    loop {
        let recv_result = ctx.data_map_channel.recv().await;

        match recv_result {
            Some(first_batch) => {
                out_buf.clear();
                let mut ok = format_list_stdout_batch(
                    &mut prefix_stats,
                    &mut prefix_folder,
                    &mut stats,
                    &mut out_buf,
                    &mut date_cache,
                    first_batch,
                );
                let mut disconnected = false;
                // Coalesce immediately available batches up to 512 KiB so
                // `writer.write_all` runs once per multi-page burst.
                while ok && out_buf.len() < STDOUT_COALESCE_BYTES && !ctx.is_quit() {
                    match ctx.data_map_channel.try_recv() {
                        Ok(next_batch) => {
                            ok = format_list_stdout_batch(
                                &mut prefix_stats,
                                &mut prefix_folder,
                                &mut stats,
                                &mut out_buf,
                                &mut date_cache,
                                next_batch,
                            );
                        }
                        Err(tokio::sync::mpsc::error::TryRecvError::Empty) => break,
                        Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                            disconnected = true;
                            break;
                        }
                    }
                }
                if ok && !flush_stdout_buf(&mut writer, &out_buf).await {
                    ok = false;
                }
                if !ok {
                    prefix_folder.flush(&mut prefix_stats);
                    // Record what was streamed before stopping: the manifest
                    // otherwise reported zero rows for a run that wrote
                    // millions before the reader went away (`| head`).
                    record_list_stdout_metrics(&ctx.g_state, &prefix_stats, &stats);
                    ctx.g_state.note_output_error(
                        "writing rows to stdout failed (a closed pipe, e.g. `| head`, or a \
                         full disk); the rows streamed before it are complete"
                            .to_string(),
                    );
                    ctx.g_state.inc_output_error();
                    ctx.complete();
                    ctx.quit();
                    return;
                }
                if disconnected {
                    prefix_folder.flush(&mut prefix_stats);
                    info!("Data Map Task — list stdout channel disconnected, finalizing");
                    finalize_list_stdout(
                        &ctx.g_state,
                        &mut writer,
                        &prefix_stats,
                        stats,
                        started_at,
                    )
                    .await;
                    ctx.complete();
                    return;
                }
            }
            None => {
                prefix_folder.flush(&mut prefix_stats);
                info!("Data Map Task — list stdout channel disconnected, finalizing");
                finalize_list_stdout(&ctx.g_state, &mut writer, &prefix_stats, stats, started_at)
                    .await;
                ctx.complete();
                return;
            }
        }

        if ctx.is_quit() {
            // Write out batches the channel already buffered: they were
            // received before the interrupt and dropping them would silently
            // truncate the streamed rows.
            close_and_drain_start(&mut ctx.data_map_channel);
            while let Some(batch) = ctx.data_map_channel.recv().await {
                out_buf.clear();
                if !format_list_stdout_batch(
                    &mut prefix_stats,
                    &mut prefix_folder,
                    &mut stats,
                    &mut out_buf,
                    &mut date_cache,
                    batch,
                ) || !flush_stdout_buf(&mut writer, &out_buf).await
                {
                    prefix_folder.flush(&mut prefix_stats);
                    record_list_stdout_metrics(&ctx.g_state, &prefix_stats, &stats);
                    ctx.g_state.note_output_error(
                        "writing rows to stdout failed (a closed pipe, e.g. `| head`, or a \
                         full disk); the rows streamed before it are complete"
                            .to_string(),
                    );
                    ctx.g_state.inc_output_error();
                    ctx.complete();
                    ctx.quit();
                    return;
                }
            }
            prefix_folder.flush(&mut prefix_stats);
            info!("Data Map Task — list stdout force quit, finalizing");
            finalize_list_stdout(&ctx.g_state, &mut writer, &prefix_stats, stats, started_at).await;
            ctx.complete();
            return;
        } else if !ctx.all_list_tasks_is_running() {
            close_and_drain_start(&mut ctx.data_map_channel);
            while let Some(batch) = ctx.data_map_channel.recv().await {
                out_buf.clear();
                if !format_list_stdout_batch(
                    &mut prefix_stats,
                    &mut prefix_folder,
                    &mut stats,
                    &mut out_buf,
                    &mut date_cache,
                    batch,
                ) || !flush_stdout_buf(&mut writer, &out_buf).await
                {
                    prefix_folder.flush(&mut prefix_stats);
                    record_list_stdout_metrics(&ctx.g_state, &prefix_stats, &stats);
                    ctx.g_state.note_output_error(
                        "writing rows to stdout failed (a closed pipe, e.g. `| head`, or a \
                         full disk); the rows streamed before it are complete"
                            .to_string(),
                    );
                    ctx.g_state.inc_output_error();
                    ctx.complete();
                    ctx.quit();
                    return;
                }
            }
            prefix_folder.flush(&mut prefix_stats);
            info!("Data Map Task — list stdout all list tasks done, finalizing");
            finalize_list_stdout(&ctx.g_state, &mut writer, &prefix_stats, stats, started_at).await;
            ctx.complete();
            return;
        }

        let now = core::epoch_secs();
        if now - last_ts > core::DEFAULT_TASK_HEARTBEAT_INTERVAL_SECS {
            let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
            info!(
                "Data Map Task — list stdout prefixes {}, received batches {}, received objects {}, streamed rows {}, bytes {}, {:.0} objects/sec",
                prefix_stats.len(),
                stats.received_batches,
                stats.received_objects,
                stats.streamed_rows,
                stats.bytes_total,
                stats.received_objects as f64 / elapsed
            );
            last_ts = now;
        }
    }
}

async fn ingest_list_streaming_batch<W: parquet::arrow::async_writer::AsyncFileWriter>(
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
    if batch.page_hints & core::PAGE_HINT_NULL_ETAG == 0 {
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
                folder.add(prefix_stats, core::key_prefix(batch.key(i)), size);
            }
        }
    }
    let written = parquet.write_list_page(batch).await?;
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

    let expected = n.saturating_mul(160).min(2 * 1024 * 1024);
    out.reserve(expected);
    let mut bytes = 0u64;
    let no_folders = batch.page_hints & core::PAGE_HINT_NULL_ETAG == 0;

    for i in 0..n {
        let key = batch.key(i);
        let size = batch.size(i);
        if no_folders || !batch.is_common_prefix_at(i) {
            folder.add(prefix_stats, core::key_prefix(key), size);
        }
        bytes = bytes.saturating_add(size);

        if let Err(e) = render_text_row_at(out, &batch, i, date_cache) {
            log::error!("NDJSON serialization error for '{}': {}", key, e);
            return false;
        }
    }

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
    out.push(b'"');
    let mut hex = [0u8; 32];
    for (i, &b) in md5.iter().enumerate() {
        let p = (b as usize) * 2;
        hex[i * 2] = HEX_PAIRS[p];
        hex[i * 2 + 1] = HEX_PAIRS[p + 1];
    }
    out.extend_from_slice(&hex);
    if parts != 0 {
        out.push(b'-');
        out.extend_from_slice(ints.format(parts).as_bytes());
    }
    out.push(b'"');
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
    match batch.last_modified_millis(idx).max(0) as u64 {
        0 => out.extend_from_slice(b"null"),
        ms => {
            out.push(b'"');
            push_rfc3339_millis_cached(out, ms, date_cache);
            out.push(b'"');
        }
    }
    out.extend_from_slice(b",\"etag\":");
    if batch.page_hints & core::PAGE_HINT_NULL_ETAG == 0 && batch.etag_other.is_none() {
        push_md5_etag_quoted(
            out,
            batch.etag_md5_at(idx),
            batch.etag_parts_at(idx) as u32,
            &mut ints,
        );
    } else if batch.is_common_prefix_at(idx) {
        out.extend_from_slice(b"null");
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
    let sc_code = batch.storage_class_slice()[idx];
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

/// `YYYY-MM-DDTHH:MM:SS.mmmZ` of epoch milliseconds (civil-from-days,
/// Howard Hinnant's algorithm), caching the 20-byte `YYYY-MM-DDTHH:MM:SS.`
/// prefix per UTC second and writing directly into `out`.
#[inline]
fn push_rfc3339_millis_cached(out: &mut Vec<u8>, ms: u64, cache: &mut DatePrefixCache) {
    let secs = ms / 1000;
    if secs != cache.sec {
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
            cache.prefix[0] = TWO_DIGITS[hi];
            cache.prefix[1] = TWO_DIGITS[hi + 1];
            cache.prefix[2] = TWO_DIGITS[lo];
            cache.prefix[3] = TWO_DIGITS[lo + 1];
            cache.prefix[4] = b'-';
            cache.prefix[5] = TWO_DIGITS[mo];
            cache.prefix[6] = TWO_DIGITS[mo + 1];
            cache.prefix[7] = b'-';
            cache.prefix[8] = TWO_DIGITS[dy];
            cache.prefix[9] = TWO_DIGITS[dy + 1];
            cache.prefix[10] = b'T';
            cache.day = days;
        }
        let h = (rem / 3600) * 2;
        let m = ((rem / 60) % 60) * 2;
        let s = (rem % 60) * 2;
        cache.prefix[11] = TWO_DIGITS[h];
        cache.prefix[12] = TWO_DIGITS[h + 1];
        cache.prefix[13] = b':';
        cache.prefix[14] = TWO_DIGITS[m];
        cache.prefix[15] = TWO_DIGITS[m + 1];
        cache.prefix[16] = b':';
        cache.prefix[17] = TWO_DIGITS[s];
        cache.prefix[18] = TWO_DIGITS[s + 1];
        cache.prefix[19] = b'.';
        cache.sec = secs;
    }
    let frac = (ms % 1000) as usize;
    let lo2 = (frac % 100) * 2;
    out.extend_from_slice(&cache.prefix);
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
    if batch.page_hints & core::PAGE_HINT_NULL_ETAG == 0 {
        for i in 0..n {
            let size = batch.size(i);
            folder.add(prefix_stats, core::key_prefix(batch.key(i)), size);
            bytes = bytes.saturating_add(size);
        }
    } else {
        for i in 0..n {
            let size = batch.size(i);
            if !batch.is_common_prefix_at(i) {
                folder.add(prefix_stats, core::key_prefix(batch.key(i)), size);
            }
            bytes = bytes.saturating_add(size);
        }
    }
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
    let objects = prefix_stats.total_objects;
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

async fn finalize_list_stdout<W: tokio::io::AsyncWrite + Unpin + Send>(
    g_state: &core::GlobalState,
    writer: &mut W,
    prefix_stats: &PrefixStats,
    stats: ListStreamingStats,
    started_at: Instant,
) {
    if let Err(e) = writer.flush().await {
        g_state.note_output_error(format!("stdout flush failed: {}", e));
        g_state.inc_output_error();
    } else {
        g_state.set_list_output_complete();
    }
    let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
    record_list_stdout_metrics(g_state, prefix_stats, &stats);
    info!(
        "Data Map Task — list stdout complete: streamed rows {}, received batches {}, received objects {}, unique prefixes {}, bytes {}, elapsed {:.3}s, {:.0} objects/sec",
        stats.streamed_rows,
        stats.received_batches,
        stats.received_objects,
        prefix_stats.len(),
        stats.bytes_total,
        elapsed,
        stats.received_objects as f64 / elapsed,
    );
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
        .entries
        .iter()
        .map(|(prefix, stats)| (prefix.as_str(), stats.objects, stats.bytes))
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
//
// Each side is listed as a fixed set of key-ordered segments, so its batches
// arrive in strict ascending key order.  Merging the two ordered streams
// classifies every key on the fly — left-only (Plus), right-only (Minus),
// or present on both sides (Equal/Astrisk via ObjectProps::classify_pair)
// — and streams rows straight to Parquet.  Memory is bounded by the
// channel buffers instead of the combined object count.

/// The two diff sides: each side's segments in key order (see
/// `segment_order`), read one after another as one ascending stream while the
/// segments themselves list in parallel, each into a small bounded channel
/// (the prefetch window).
pub struct DiffStreamSides {
    pub left: Arc<SegmentOrder>,
    pub right: Arc<SegmentOrder>,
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
            left: Arc::new(SegmentOrder::from_receivers(left)),
            right: Arc::new(SegmentOrder::from_receivers(right)),
            left_prefix: String::new(),
            right_prefix: String::new(),
        }
    }
}

/// Where the merge publishes the static segment it is reading on each side
/// (for a split child, the static segment it descends from): the listing
/// starts the segments that came within its reach as it moves.
pub struct DiffMergeHeads {
    pub left: tokio::sync::watch::Sender<usize>,
    pub right: tokio::sync::watch::Sender<usize>,
}

struct DiffSideStream {
    order: Option<Arc<SegmentOrder>>,
    /// The segment being read (`None`: the side is exhausted or direct-rx mode).
    current: Option<usize>,
    rx: Option<tokio::sync::mpsc::Receiver<ObjectPage>>,
    buf: ObjectPage,
    cursor: usize,
    closed: bool,
    last_key: Option<String>,
    name: &'static str,
    received_batches: usize,
    received_objects: usize,
    head: Option<tokio::sync::watch::Sender<usize>>,
    /// Time the merge spent waiting for this side's listing.
    waited: std::time::Duration,
    /// One range of a diff (`merge_range`): no wait report per range.
    quiet: bool,
}

impl Drop for DiffSideStream {
    fn drop(&mut self) {
        if let Some(order) = &self.order {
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
    fn new(
        order: Arc<SegmentOrder>,
        name: &'static str,
        head: Option<tokio::sync::watch::Sender<usize>>,
    ) -> Self {
        let current = order.first();
        let rx = current.and_then(|id| order.take_receiver(id));
        Self {
            order: Some(order),
            current,
            rx,
            buf: ObjectPage::new(),
            cursor: 0,
            closed: false,
            last_key: None,
            name,
            received_batches: 0,
            received_objects: 0,
            head,
            waited: std::time::Duration::ZERO,
            quiet: false,
        }
    }

    /// One side of one diff range: direct channel without `SegmentOrder` overhead.
    fn of_range(rx: tokio::sync::mpsc::Receiver<ObjectPage>, name: &'static str) -> Self {
        Self {
            order: None,
            current: None,
            rx: Some(rx),
            buf: ObjectPage::new(),
            cursor: 0,
            closed: false,
            last_key: None,
            name,
            received_batches: 0,
            received_objects: 0,
            head: None,
            waited: std::time::Duration::ZERO,
            quiet: true,
        }
    }

    #[inline]
    fn has_buffered(&self) -> bool {
        self.cursor < self.buf.len()
    }

    /// Receive the next batch, moving to the next segment in key order as
    /// each segment's channel closes.
    async fn recv_next(&mut self) -> Option<ObjectPage> {
        let Some(order) = self.order.as_ref() else {
            let rx = self.rx.as_mut()?;
            return match rx.try_recv() {
                Ok(batch) => Some(batch),
                Err(_) => rx.recv().await,
            };
        };
        loop {
            let id = self.current?;
            if let Some(rx) = self.rx.as_mut() {
                let batch = match rx.try_recv() {
                    Ok(batch) => Some(batch),
                    Err(_) => {
                        let started = std::time::Instant::now();
                        let batch = rx.recv().await;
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
            self.current = order.successor(id).await;
            self.waited += started.elapsed();
            self.rx = self.current.and_then(|next| order.take_receiver(next));
            if let (Some(head), Some(next)) = (&self.head, self.current) {
                head.send_replace(order.root(next));
            }
        }
    }

    /// Fill the buffer until it has an item or the side is exhausted.
    /// Enforces ascending key order (the merge's correctness contract,
    /// including across segment transitions) and keeps the latest entry for
    /// same-key duplicates.
    async fn ensure_filled(&mut self) -> Result<bool, String> {
        while !self.has_buffered() && !self.closed {
            match self.recv_next().await {
                Some(mut batch) => {
                    self.received_batches += 1;
                    self.received_objects += batch.len();
                    if batch.is_empty() {
                        continue;
                    }
                    let strictly_ascending = self
                        .last_key
                        .as_deref()
                        .is_none_or(|prev| batch.key(0) > prev)
                        && (1..batch.len()).all(|i| batch.key(i) > batch.key(i - 1));
                    if strictly_ascending {
                        let tail = batch.last_key().expect("non-empty batch");
                        match self.last_key.as_mut() {
                            Some(prev) => {
                                prev.clear();
                                prev.push_str(tail);
                            }
                            None => self.last_key = Some(tail.to_string()),
                        }
                        self.buf = batch;
                        self.cursor = 0;
                        continue;
                    }
                    let n = batch.len();
                    let mut keep = vec![true; n];
                    let mut last_kept: Option<usize> = None;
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
                                    keep[i] = false;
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
                    self.buf = batch;
                    self.cursor = 0;
                }
                None => self.closed = true,
            }
        }
        Ok(self.has_buffered())
    }
}

/// Buffered streaming row sink: differing rows accumulate in a columnar
/// `DiffColumnBatch` in merge (key) order and flush as Arrow-ready batches.
struct DiffRowSink {
    buf: DiffColumnBatch,
    tally: DiffTally,
    /// Rows a flushed batch holds.
    flush_rows: usize,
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

/// Rows a diff range's batch holds (the writer regroups them).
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
    }

    #[inline]
    async fn maybe_flush(&mut self, writer_tx: &mut impl RowOut) -> Result<(), String> {
        if self.buf.len() >= self.flush_rows {
            let next_cap = self.flush_rows;
            let key_cap = self.buf.key_data.len();
            let track_checksum = self.buf.track_checksum;
            let batch = std::mem::replace(
                &mut self.buf,
                DiffColumnBatch::with_capacity_for(next_cap, key_cap, track_checksum),
            );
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
async fn merge_diff_streams(
    left: &mut DiffSideStream,
    right: &mut DiffSideStream,
    strip: (usize, usize),
    compare: core::CompareMode,
    writer_tx: &mut impl RowOut,
    sink: &mut DiffRowSink,
    aborted: &(dyn Fn() -> bool + Send + Sync),
) -> Result<(), String> {
    let no_strip = strip == (0, 0);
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
                let l_len = left.buf.len();
                if li < l_len {
                    sink.ensure_reserved();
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
                sink.maybe_flush(writer_tx).await?;
            }
            (false, true) => {
                let mut ri = right.cursor;
                let r_len = right.buf.len();
                if ri < r_len {
                    sink.ensure_reserved();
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
                sink.maybe_flush(writer_tx).await?;
            }
            (true, true) => {
                let mut li = left.cursor;
                let mut ri = right.cursor;
                let l_len = left.buf.len();
                let r_len = right.buf.len();
                let flush_at = sink.flush_rows;
                let fast_md5 = compare != core::CompareMode::Size
                    && left.buf.has_fast_md5()
                    && right.buf.has_fast_md5();
                if no_strip && fast_md5 {
                    while li < l_len && ri < r_len && sink.buf.len() < flush_at {
                        let lk = left.buf.key(li);
                        let rk = right.buf.key(ri);
                        match lk.cmp(rk) {
                            std::cmp::Ordering::Less => {
                                sink.ensure_reserved();
                                sink.tally.plus += 1;
                                sink.buf.push_left_only(&left.buf, li, lk);
                                li += 1;
                            }
                            std::cmp::Ordering::Greater => {
                                sink.ensure_reserved();
                                sink.tally.minus += 1;
                                sink.buf.push_right_only(&right.buf, ri, rk);
                                ri += 1;
                            }
                            std::cmp::Ordering::Equal => {
                                if left.buf.sizes[li] == right.buf.sizes[ri]
                                    && left.buf.etag_parts[li] == right.buf.etag_parts[ri]
                                    && left.buf.etag_md5_at(li) == right.buf.etag_md5_at(ri)
                                {
                                    sink.push_equal();
                                } else {
                                    sink.ensure_reserved();
                                    sink.tally.astrisk += 1;
                                    sink.buf.push_changed(&left.buf, li, &right.buf, ri, lk);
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
                                sink.tally.plus += 1;
                                sink.buf.push_left_only(&left.buf, li, lk);
                                li += 1;
                            }
                            std::cmp::Ordering::Greater => {
                                sink.ensure_reserved();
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
                                } else {
                                    sink.ensure_reserved();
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
                sink.maybe_flush(writer_tx).await?;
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
pub async fn run_diff_merge<W: parquet::arrow::async_writer::AsyncFileWriter>(
    sides: DiffStreamSides,
    parquet: Option<&mut crate::utils::AsyncParquetOutput<W>>,
    aborted: impl Fn() -> bool + Send + Sync + 'static,
) -> Result<DiffMergeOutcome, String> {
    run_diff_merge_with(sides, None, parquet, DiffOptions::default(), aborted).await
}

/// Settles a changed pair by its stored checksums, given the key relative
/// to both prefixes: `Some(true)` equal, `Some(false)` different, `None`
/// inconclusive.
pub type ChecksumVerifier =
    Arc<dyn Fn(String) -> futures::future::BoxFuture<'static, Option<bool>> + Send + Sync>;

/// How the diff compares keys present on both sides.
#[derive(Clone, Default)]
pub struct DiffOptions {
    pub compare: core::CompareMode,
    /// Required for `CompareMode::Checksum`.
    pub verifier: Option<ChecksumVerifier>,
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

/// How often the verification stages look at the run's abort flag while
/// they wait (for a slot, or for a verification to answer).
const ABORT_POLL: Duration = Duration::from_millis(50);

/// Resolves once `aborted` turns true (polled every `ABORT_POLL`).
async fn aborted_signal(aborted: &(dyn Fn() -> bool + Send + Sync)) {
    while !aborted() {
        tokio::time::sleep(ABORT_POLL).await;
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
        stop: impl Future<Output = ()>,
    ) -> Self {
        let mut verdicts = Vec::new();
        let stop = stop;
        tokio::pin!(stop);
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
                _ = aborted_signal(aborted) => {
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

/// [`run_diff_merge`] with the merge's segment position published and the
/// compare mode set.
pub async fn run_diff_merge_with<W: parquet::arrow::async_writer::AsyncFileWriter>(
    sides: DiffStreamSides,
    heads: Option<DiffMergeHeads>,
    parquet: Option<&mut crate::utils::AsyncParquetOutput<W>>,
    options: DiffOptions,
    aborted: impl Fn() -> bool + Send + Sync + 'static,
) -> Result<DiffMergeOutcome, String> {
    let (left_head, right_head) = match heads {
        Some(heads) => (Some(heads.left), Some(heads.right)),
        None => (None, None),
    };
    let (mut writer_tx, writer_rx) =
        tokio::sync::mpsc::channel::<DiffWriteBatch>(DIFF_WRITE_PIPELINE_CAP);

    let strip = (sides.left_prefix.len(), sides.right_prefix.len());
    let compare = options.compare;
    let aborted: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(aborted);
    let merge_aborted = Arc::clone(&aborted);
    let merge_task = tokio::spawn(async move {
        let mut left = DiffSideStream::new(sides.left, "left", left_head);
        let mut right = DiffSideStream::new(sides.right, "right", right_head);
        let mut sink = DiffRowSink::for_compare(compare);

        merge_diff_streams(
            &mut left,
            &mut right,
            strip,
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
            .clamp(2, 8),
    )
}

struct DiffWalRotator<'a> {
    writer: &'a mut Option<crate::utils::AsyncParquetOutput<crate::s3_output::PartWriter>>,
    wal: Arc<crate::checkpoint::WalCommitter>,
    sink: PartSink,
    output_config: OutputConfig,
    current_part: &'a mut usize,
    committed_parts: &'a mut Vec<core::OutputPart>,
    last_wal_after: String,
}

enum DiffParquetOut<'a, W: parquet::arrow::async_writer::AsyncFileWriter> {
    None,
    Borrowed(&'a mut crate::utils::AsyncParquetOutput<W>),
    Rotating(DiffWalRotator<'a>),
}

impl<W: parquet::arrow::async_writer::AsyncFileWriter> DiffParquetOut<'_, W> {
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
            .is_some_and(|p| p.total_rows() >= r.wal.rotate_rows())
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

    async fn maybe_rotate(&mut self, after: &str) -> Result<(), String> {
        let Self::Rotating(r) = self else {
            return Ok(());
        };
        let Some(rows) = r.writer.as_ref().map(|p| p.total_rows()) else {
            return Ok(());
        };
        if rows < r.wal.rotate_rows() || after <= r.last_wal_after.as_str() {
            return Ok(());
        }
        let finished_part = *r.current_part;
        let closing = r.writer.take().expect("open diff parquet writer");
        closing.close().await?;
        let wal = Arc::clone(&r.wal);
        let after_owned = after.to_string();
        tokio::task::spawn_blocking(move || {
            wal.publish_diff_part_and_commit(finished_part, &after_owned)
        })
        .await
        .map_err(|e| format!("WAL commit task failed: {}", e))??;
        r.committed_parts.push(core::OutputPart {
            index: finished_part,
            rows,
        });
        r.last_wal_after.clear();
        r.last_wal_after.push_str(after);
        let next_part = r.wal.alloc_part_index();
        *r.current_part = next_part;
        let writer = r.sink.open(next_part).await?;
        *r.writer = Some(open_diff_parquet(writer, &r.output_config));
        Ok(())
    }
}

/// The stages after the merge: checksum verification (`--compare
/// checksum`), statistics and Parquet writes, in the order `producer` sent
/// its batches to `writer_rx`; `producer` answers with what was classified.
async fn run_diff_pipeline<W: parquet::arrow::async_writer::AsyncFileWriter>(
    writer_rx: tokio::sync::mpsc::Receiver<DiffWriteBatch>,
    merge_task: tokio::task::JoinHandle<Result<DiffTally, String>>,
    mut parquet: DiffParquetOut<'_, W>,
    options: DiffOptions,
    aborted: Arc<dyn Fn() -> bool + Send + Sync>,
    progress: Option<Arc<DiffProgress>>,
) -> Result<DiffMergeOutcome, String> {
    let writer_aborted = Arc::clone(&aborted);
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
    let issuer = async move {
        let Some((mut writer_rx, verifier)) = issuer_rx else {
            return;
        };
        let slots = Arc::new(tokio::sync::Semaphore::new(CHECKSUM_VERIFY_CONCURRENCY));
        let abort_fut = aborted_signal(&*issuer_aborted);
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
        // Pin a single `aborted_signal` timer across the whole writer loop
        // instead of allocating & registering 3 Tokio timers per batch.
        let abort_fut = aborted_signal(&*writer_aborted);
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
                if parquet.needs_rotate() {
                    let after = progress.resume_after();
                    if let Err(e) = parquet.maybe_rotate(&after).await {
                        write_error = Some(e);
                        break;
                    }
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
    input: DiffInput,
    sink: Option<PartSink>,
    output_config: OutputConfig,
    options: DiffOptions,
    part: usize,
    resume: Option<Arc<std::sync::Mutex<Option<crate::checkpoint::ResumeProgress>>>>,
) {
    data_map_task_diff_streaming_with_wal(
        g_state,
        input,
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
    input: DiffInput,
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
    let abort_state = g_state.clone();
    let aborted = move || abort_state.is_quit();
    let mut progress = None;
    let merged = match input {
        DiffInput::Sides { sides, heads } => {
            run_diff_merge_with(sides, heads, parquet.as_mut(), options, aborted).await
        }
        DiffInput::Ranges(ranges) => {
            progress = ranges.progress.clone().filter(|_| resume.is_some());
            if let (Some(wal_ref), Some(sink_ref), Some(prog_ref)) = (&wal, &sink, &progress) {
                let (writer_tx, writer_rx) =
                    tokio::sync::mpsc::channel::<DiffWriteBatch>(DIFF_WRITE_PIPELINE_CAP);
                let aborted_arc: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(aborted);
                let emitter =
                    tokio::spawn(emit_ranges(ranges, writer_tx, Arc::clone(&aborted_arc)));
                let rotator = DiffWalRotator {
                    writer: &mut parquet,
                    wal: Arc::clone(wal_ref),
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
                    Some(Arc::clone(prog_ref)),
                )
                .await
            } else {
                run_diff_ranges(ranges, parquet.as_mut(), options, aborted).await
            }
        }
    };
    let mut stopped = None;
    let outcome = match merged {
        Ok(outcome) => Some(outcome),
        Err(e) => {
            log::debug!("Diff merge failed: {}", e);
            // A merge stopped because the run is quitting (a side failed
            // or the run was interrupted) is explained by that error. An
            // ordering violation is the endpoint breaking the listing
            // contract; anything else (a write error) is an output failure.
            if e.contains(DIFF_ORDER_VIOLATION) {
                g_state.record_fatal_kind(crate::error::ErrorKind::InconsistentListing, e);
                g_state.quit();
            } else if !g_state.is_quit() {
                g_state.note_output_error(format!("diff merge failed: {}", e));
                output_ok = false;
            } else if let Some(progress) = &progress {
                // Stopped by the run: what it wrote stands.
                stopped = progress
                    .partial
                    .lock()
                    .unwrap()
                    .take()
                    .map(|partial| (partial, progress.resume_after()));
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
                    objects: partial.plus + partial.minus + partial.astrisk,
                    folders: 0,
                    bytes: partial.bytes_total,
                    rows_written: committed_rows + if kept { rows } else { 0 },
                    top_prefixes: top_prefixes(&partial.prefix_stats, TOP_PREFIXES),
                    parts: all_parts,
                    diff: Some(core::DiffCounts {
                        left_only: partial.plus,
                        right_only: partial.minus,
                        changed: partial.astrisk,
                        equal: 0,
                        verified_equal: partial.verified_equal,
                        unverified: partial.unverified,
                    }),
                });
                if let Some(slot) = &resume {
                    *slot.lock().unwrap() = Some(crate::checkpoint::ResumeProgress {
                        remaining: vec![crate::checkpoint::ResumeRange {
                            start_after: after,
                            end: None,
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
    } else if outcome.is_some() {
        g_state.set_diff_merge_complete();
    }
    if outcome.is_none()
        && let Some(sink) = &sink
    {
        // A partial merge describes part of one side against an unfinished
        // other side; it parses, which is what makes it dangerous.
        sink.discard(current_part).await;
    }

    if let Some(outcome) = outcome {
        let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
        let mut all_parts = committed_parts;
        if sink.is_some() {
            all_parts.push(core::OutputPart {
                index: current_part,
                rows: open_rows,
            });
        }
        g_state.record_data(core::DataSummary {
            objects: outcome.plus + outcome.minus + outcome.astrisk + outcome.equal,
            folders: 0,
            bytes: outcome.bytes_total,
            rows_written: committed_rows + open_rows,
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

    if !output_ok {
        g_state.quit();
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
    /// `(n, key)`: every key up to `key` (relative to the left prefix) is
    /// accounted for once `n` batches are finished.
    pending: std::collections::VecDeque<(usize, String)>,
    /// `None`: nothing yet (a relative `""` is the key equal to the prefix).
    covered: Option<String>,
}

impl ProgressMarks {
    fn push(&mut self, n: usize, key: String) {
        if n <= self.done {
            self.cover(key);
        } else {
            self.pending.push_back((n, key));
        }
    }

    fn cover(&mut self, key: String) {
        if self.covered.as_ref().is_none_or(|c| key > *c) {
            self.covered = Some(key);
        }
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
    fn moved_to(&self, key: String, buffered: bool) {
        let mut marks = self.marks.lock().unwrap();
        let n = marks.sent + usize::from(buffered);
        marks.push(n, key);
    }

    /// The emitter is sending a batch whose last row is `key`.
    fn sending(&self, key: Option<String>) {
        let mut marks = self.marks.lock().unwrap();
        marks.sent += 1;
        if let Some(key) = key {
            let n = marks.sent;
            marks.push(n, key);
        }
    }

    /// The writer finished a batch (wrote what remained of it).
    fn finished_batch(&self) {
        let mut marks = self.marks.lock().unwrap();
        marks.done += 1;
        while marks.pending.front().is_some_and(|(n, _)| *n <= marks.done) {
            let (_, key) = marks.pending.pop_front().unwrap();
            marks.cover(key);
        }
    }

    /// The left key a resume continues after: every key up to it is
    /// accounted for (`""`: none).
    pub fn resume_after(&self) -> String {
        match &self.marks.lock().unwrap().covered {
            Some(covered) => format!("{}{}", self.left_prefix, covered),
            None => String::new(),
        }
    }
}

/// The input of a diff's data map.
pub enum DiffInput {
    /// Each side as one key-ordered stream (tests, benchmarks).
    Sides {
        sides: DiffStreamSides,
        heads: Option<DiffMergeHeads>,
    },
    /// Ranges listed and merged on their own.
    Ranges(DiffRanges),
}

/// Where one range's merge sends its rows: its channel in the ranges' key
/// order, after taking a batch of the output budget (the range being written
/// never waits for one). `waiting` is told while it waits.
pub struct RangeOut {
    order: Arc<RangeOrder>,
    id: usize,
    tx: tokio::sync::mpsc::Sender<DiffWriteBatch>,
    waiting: Arc<dyn Fn(bool) + Send + Sync>,
}

impl RangeOut {
    pub fn new(
        order: Arc<RangeOrder>,
        id: usize,
        tx: tokio::sync::mpsc::Sender<DiffWriteBatch>,
        waiting: Arc<dyn Fn(bool) + Send + Sync>,
    ) -> Self {
        Self {
            order,
            id,
            tx,
            waiting,
        }
    }
}

impl RowOut for RangeOut {
    async fn send(&mut self, batch: DiffWriteBatch) -> Result<(), String> {
        let waiting = Arc::clone(&self.waiting);
        let permit = self
            .order
            .acquire(self.id, batch.first_key().unwrap_or(""), move |w| {
                waiting(w)
            })
            .await;
        self.tx
            .send(batch)
            .await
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
pub async fn merge_range(
    left: tokio::sync::mpsc::Receiver<ObjectPage>,
    right: tokio::sync::mpsc::Receiver<ObjectPage>,
    strip: (usize, usize),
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
        &mut left, &mut right, strip, compare, out, &mut sink, aborted,
    )
    .await
    {
        Ok(()) => sink.flush_all(out).await,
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
            progress.sending(batch.last_key().map(str::to_string));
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
    while let Some(id) = current {
        if aborted() {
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
                head.send_replace(order.root(next));
            }
            if let (Some(progress), Some(next)) = (progress, current)
                && let Some(start) = progress.range_start(next)
            {
                progress.moved_to(start, false);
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
        }
    }
    if aborted() {
        return Err("run aborted before every range of the diff was merged".to_string());
    }
    Ok(*tally.lock().unwrap())
}

/// [`run_diff_merge_with`] over a range-aligned diff's ranges.
pub async fn run_diff_ranges<W: parquet::arrow::async_writer::AsyncFileWriter>(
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
        p.sending(Some("q".to_string()));
        p.record_start(2, "p/t");
        p.moved_to(p.range_start(2).unwrap(), true);
        assert_eq!(p.resume_after(), "p/m", "not written yet");
        p.finished_batch();
        assert_eq!(p.resume_after(), "p/q");
        p.sending(Some("u".to_string()));
        p.finished_batch();
        assert_eq!(p.resume_after(), "p/u");
    }

    #[test]
    fn progress_of_a_resume_starts_at_its_checkpoint() {
        let p = DiffProgress::new("p/", "p/k");
        assert_eq!(p.resume_after(), "p/k");
        let q = DiffProgress::new("p/", "");
        q.sending(Some(String::new()));
        q.finished_batch();
        assert_eq!(q.resume_after(), "p/");
    }

    #[test]
    fn progress_ignores_the_order_of_send_and_finish() {
        let p = DiffProgress::new("", "");
        p.finished_batch();
        p.sending(Some("b".to_string()));
        assert_eq!(p.resume_after(), "b");
    }
}

#[cfg(test)]
mod verify_tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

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
        VerifyingBatch::start(batch, verifier, &slots, aborted, std::future::pending())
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
    use super::{
        OUTPUT_GROW_MIN_BATCHES, output_grow_by, output_should_grow, part_file_name,
        render_text_row,
    };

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
    fn output_governor_grows_only_when_writers_busy_and_below_cap() {
        let cap = 4;
        let batches = 100;
        // Writers CPU-busy above threshold, below cap -> grow.
        assert!(output_should_grow(0.95, batches, 1, cap));
        assert!(output_should_grow(0.85, batches, 3, cap));
        // At the cap: never grow, however busy.
        assert!(!output_should_grow(1.0, batches, cap, cap));
        // A grow doubles the writers, up to the cap.
        assert_eq!(output_grow_by(1, 32), 1);
        assert_eq!(output_grow_by(4, 32), 4);
        assert_eq!(output_grow_by(24, 32), 8);
        assert_eq!(output_grow_by(32, 32), 0);
        assert_eq!(output_grow_by(3, 4), 1);
        // Writers have idle time (input-bound, not writer-bound) -> hold.
        assert!(!output_should_grow(0.84, batches, 1, cap));
        assert!(!output_should_grow(0.1, batches, 1, cap));
        // Too few batches to judge -> hold even if fully busy.
        assert!(!output_should_grow(
            1.0,
            OUTPUT_GROW_MIN_BATCHES - 1,
            1,
            cap
        ));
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
}
