use log::info;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;

use crate::config::OutputConfig;
use crate::core::{self, DataMapContext, MatchResult, ObjectKey, ObjectPage, ObjectProps};
use crate::s3_output::PartSink;
use crate::segment_order::SegmentOrder;
use crate::utils::{DiffRow, DiffStatus};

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
    objects: usize,
    bytes: u64,
}

// foldhash: the map is keyed by per-object directory prefixes and hashed on
// every run of rows, so a fast non-DoS-resistant hasher is appropriate (keys
// come from our own listing, not from an adversarial client).
type PrefixStats = HashMap<String, PrefixAggregate, foldhash::fast::RandomState>;

/// Capacity for the coordinator→worker channels. A small bound matches the
/// incoming batch cadence; when it stays full the output governor reads that as
/// saturation and adds a writer.
const LIST_WORKER_CHANNEL_CAPACITY: usize = 64;

/// Parquet output workers the coordinator starts with; the governor grows this
/// on demand up to the worker cap.
const INITIAL_LIST_WORKERS: usize = 1;

/// Hard cap on output workers regardless of core count (bounds part-file count
/// on very large machines).
pub const MAX_LIST_OUTPUT_WORKERS: usize = 32;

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

/// Route one batch to a worker, round-robin. Prefers a worker with buffer space
/// (non-blocking `try_send`); if all are full, blocks on the round-robin target.
/// Returns `Err` only if a worker is gone.
async fn route_batch(
    senders: &[tokio::sync::mpsc::Sender<ObjectPage>],
    rr: &mut usize,
    mut batch: ObjectPage,
) -> Result<(), ()> {
    let k = senders.len();
    for off in 0..k {
        let i = (*rr + off) % k;
        match senders[i].try_send(batch) {
            Ok(()) => {
                *rr = (i + 1) % k;
                return Ok(());
            }
            Err(tokio::sync::mpsc::error::TrySendError::Full(b)) => batch = b,
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => return Err(()),
        }
    }
    let i = *rr % k;
    *rr = (i + 1) % k;
    senders[i].send(batch).await.map_err(|_| ())
}

/// Merge worker-local prefix aggregates into one summary map at finalize.
fn merge_prefix_stats(dst: &mut PrefixStats, src: PrefixStats) {
    if dst.is_empty() {
        *dst = src;
        return;
    }
    for (prefix, agg) in src {
        let entry = dst.entry(prefix).or_default();
        entry.objects += agg.objects;
        entry.bytes = entry.bytes.saturating_add(agg.bytes);
    }
}

/// Close the listing channel ahead of a final drain.  Draining with
/// `try_recv` left the receiver open while finalize ran (seconds, for Parquet),
/// so a segment finishing in that window could still *send* its last batch —
/// successfully, into a channel no one would read again — and then report
/// itself complete.  The final checkpoint recorded it and a later `--resume`
/// skipped it: a silent hole.  Once closed, a late send fails, the segment sees
/// the quit and reports itself incomplete, and `recv` still yields everything
/// already buffered before returning `None`.
fn close_and_drain_start(rx: &mut tokio::sync::mpsc::Receiver<ObjectPage>) {
    rx.close();
}

async fn drain_buffered_batches(
    rx: &mut tokio::sync::mpsc::Receiver<ObjectPage>,
    senders: &[tokio::sync::mpsc::Sender<ObjectPage>],
    rr: &mut usize,
) -> bool {
    close_and_drain_start(rx);
    while let Some(batch) = rx.recv().await {
        if route_batch(senders, rr, batch).await.is_err() {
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
    index: usize,
    stats: ListStreamingStats,
    prefix_stats: PrefixStats,
    parquet_rows: usize,
    output_ok: bool,
}

/// A single Parquet output worker: owns one output file and its
/// `AsyncParquetOutput`, ingests batches forwarded by the coordinator, and on
/// channel close finalizes (closes) its own Parquet writer.
async fn list_output_worker(
    mut rx: tokio::sync::mpsc::Receiver<ObjectPage>,
    index: usize,
    sink: PartSink,
    output_config: OutputConfig,
    g_state: core::GlobalState,
    busy_nanos: Arc<AtomicU64>,
) -> ListWorkerResult {
    let mut stats = ListStreamingStats {
        received_batches: 0,
        received_objects: 0,
        streamed_rows: 0,
        bytes_total: 0,
    };
    let mut prefix_stats = PrefixStats::default();
    let mut output_ok = true;
    let part_path = sink.describe(index);

    let writer = match sink.open(index).await {
        Ok(w) => w,
        Err(e) => {
            g_state.note_output_error(e);
            g_state.inc_output_error();
            return ListWorkerResult {
                index,
                stats,
                prefix_stats,
                parquet_rows: 0,
                output_ok: false,
            };
        }
    };
    let mut parquet = crate::utils::AsyncParquetOutput::with_settings(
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
    .with_max_in_flight(if index == 0 {
        std::thread::available_parallelism()
            .map_or(2, |n| n.get())
            .clamp(2, 4)
    } else {
        2
    });

    while let Some(batch) = rx.recv().await {
        // Time the encode+compress so the coordinator can see when writers are
        // the bottleneck and add another.
        let work_start = Instant::now();
        let result =
            ingest_list_streaming_batch(&mut parquet, &mut prefix_stats, &mut stats, batch).await;
        busy_nanos.fetch_add(work_start.elapsed().as_nanos() as u64, Ordering::Relaxed);
        if let Err(e) = result {
            g_state.note_output_error(format!("{}: {}", part_path, e));
            output_ok = false;
            g_state.inc_output_error();
            break;
        }
    }

    // Capture the row count before close() consumes the writer.
    let parquet_rows = parquet.total_rows();
    if let Err(e) = parquet.close().await {
        g_state.note_output_error(format!("{}: {}", part_path, e));
        output_ok = false;
        g_state.inc_output_error();
    }

    ListWorkerResult {
        index,
        stats,
        prefix_stats,
        parquet_rows,
        output_ok,
    }
}

/// Stream a list run into Parquet parts `first_index..` of `sink`
/// (uncommitted until the run commits them).
pub async fn data_map_task_list_streaming(
    mut ctx: DataMapContext,
    sink: PartSink,
    first_index: usize,
    output_config: OutputConfig,
) {
    ctx.start();
    ctx.g_state.wait_to_start().await;

    info!("Data Map Task — list streaming started");

    // Start the worker pool; the output governor grows it on demand.
    let worker_cap = list_output_worker_cap();
    // Shared CPU-busy accumulator across all writers (encode+compress nanos).
    let busy_nanos = Arc::new(AtomicU64::new(0));
    let mut senders: Vec<tokio::sync::mpsc::Sender<ObjectPage>> = Vec::with_capacity(worker_cap);
    let mut handles: Vec<tokio::task::JoinHandle<ListWorkerResult>> =
        Vec::with_capacity(worker_cap);
    for index in 0..INITIAL_LIST_WORKERS {
        let (w_tx, w_rx) = tokio::sync::mpsc::channel(LIST_WORKER_CHANNEL_CAPACITY);
        let handle = tokio::spawn(list_output_worker(
            w_rx,
            first_index + index,
            sink.clone(),
            output_config.clone(),
            ctx.g_state.clone(),
            Arc::clone(&busy_nanos),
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
    let mut batch_window: usize = 0;
    let mut last_busy_nanos: u64 = 0;
    let mut last_grow_eval = Instant::now();

    loop {
        let recv_result = ctx.data_map_channel.recv().await;

        match recv_result {
            Some(batch) => {
                routed_batches += 1;
                routed_objects += batch.len();
                if route_batch(&senders, &mut rr, batch).await.is_err() {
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
                        // Double: writers busy now stay busy, and adding one
                        // a window at a time took 7.75 s to fill 32 cores.
                        for _ in 0..output_grow_by(senders.len(), worker_cap) {
                            let index = senders.len();
                            let (w_tx, w_rx) =
                                tokio::sync::mpsc::channel(LIST_WORKER_CHANNEL_CAPACITY);
                            handles.push(tokio::spawn(list_output_worker(
                                w_rx,
                                first_index + index,
                                sink.clone(),
                                output_config.clone(),
                                ctx.g_state.clone(),
                                Arc::clone(&busy_nanos),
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
            if !drain_buffered_batches(&mut ctx.data_map_channel, &senders, &mut rr).await {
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
            if !drain_buffered_batches(&mut ctx.data_map_channel, &senders, &mut rr).await {
                log::error!("Data Map Task — list streaming worker gone, finalizing output");
                ctx.g_state.inc_output_error();
            }
            info!("Data Map Task — list streaming all list tasks done, finalizing output");
            coordinator_finalize(senders, handles, &ctx.g_state, started_at, write_started_at)
                .await;
            ctx.complete();
            ctx.quit();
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
    let mut parts: Vec<core::OutputPart> = Vec::with_capacity(handles.len());

    for handle in handles {
        match handle.await {
            Ok(result) => {
                parts.push(core::OutputPart {
                    index: result.index,
                    rows: result.parquet_rows,
                });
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
            }
        }
    }

    if !output_ok {
        g_state.inc_output_error();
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
    ctx.g_state.wait_to_start().await;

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

    loop {
        let recv_result = ctx.data_map_channel.recv().await;

        match recv_result {
            Some(batch) => {
                ingest_list_summary_batch(&mut prefix_stats, &mut stats, batch);
            }
            None => {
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
                ingest_list_summary_batch(&mut prefix_stats, &mut stats, batch);
            }
            info!("Data Map Task — list summary-only force quit, finalizing");
            finalize_list_summary_only(&ctx.g_state, &prefix_stats, stats, started_at);
            ctx.complete();
            return;
        } else if !ctx.all_list_tasks_is_running() {
            close_and_drain_start(&mut ctx.data_map_channel);
            while let Some(batch) = ctx.data_map_channel.recv().await {
                ingest_list_summary_batch(&mut prefix_stats, &mut stats, batch);
            }
            info!("Data Map Task — list summary-only all list tasks done, finalizing");
            finalize_list_summary_only(&ctx.g_state, &prefix_stats, stats, started_at);
            ctx.complete();
            ctx.quit();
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
    let writer = tokio::io::BufWriter::with_capacity(256 * 1024, stdout);
    data_map_task_list_text_writer(ctx, writer).await;
}

/// Single-slot `YYYY-MM-DDT` prefix cache for `push_rfc3339_millis`: most rows
/// in a listing share dates, skipping calendar arithmetic per row.
struct DatePrefixCache {
    day: i64,
    prefix: [u8; 11],
}

impl Default for DatePrefixCache {
    fn default() -> Self {
        Self {
            day: i64::MIN,
            prefix: *b"1970-01-01T",
        }
    }
}

/// Stream a list run as NDJSON rows into `writer`.
pub async fn data_map_task_list_text_writer<W>(mut ctx: DataMapContext, mut writer: W)
where
    W: tokio::io::AsyncWrite + Unpin + Send,
{
    ctx.start();
    ctx.g_state.wait_to_start().await;

    info!("Data Map Task — list stdout started");

    let mut prefix_stats = PrefixStats::default();
    let started_at = Instant::now();
    let mut last_ts = core::epoch_secs();
    let mut stats = ListStreamingStats {
        received_batches: 0,
        received_objects: 0,
        streamed_rows: 0,
        bytes_total: 0,
    };
    let mut out_buf = Vec::with_capacity(256 * 1024);
    let mut date_cache = DatePrefixCache::default();

    loop {
        let recv_result = ctx.data_map_channel.recv().await;

        match recv_result {
            Some(batch) => {
                if !ingest_list_stdout_batch(
                    &mut writer,
                    &mut prefix_stats,
                    &mut stats,
                    &mut out_buf,
                    &mut date_cache,
                    batch,
                )
                .await
                {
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
            }
            None => {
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
                if !ingest_list_stdout_batch(
                    &mut writer,
                    &mut prefix_stats,
                    &mut stats,
                    &mut out_buf,
                    &mut date_cache,
                    batch,
                )
                .await
                {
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
            }
            info!("Data Map Task — list stdout force quit, finalizing");
            finalize_list_stdout(&ctx.g_state, &mut writer, &prefix_stats, stats, started_at).await;
            ctx.complete();
            return;
        } else if !ctx.all_list_tasks_is_running() {
            close_and_drain_start(&mut ctx.data_map_channel);
            while let Some(batch) = ctx.data_map_channel.recv().await {
                if !ingest_list_stdout_batch(
                    &mut writer,
                    &mut prefix_stats,
                    &mut stats,
                    &mut out_buf,
                    &mut date_cache,
                    batch,
                )
                .await
                {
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
            }
            info!("Data Map Task — list stdout all list tasks done, finalizing");
            finalize_list_stdout(&ctx.g_state, &mut writer, &prefix_stats, stats, started_at).await;
            ctx.complete();
            ctx.quit();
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
    stats: &mut ListStreamingStats,
    batch: ObjectPage,
) -> Result<(), String> {
    stats.received_batches += 1;
    stats.received_objects += batch.len();

    // Byte and prefix accounting run in the same single pass as the Parquet
    // batch filter inside each worker, eliminating a second scan in the single
    // coordinator thread while keeping manifest metrics identical.
    let mut folder = PrefixRunFolder::default();
    let written = parquet
        .write_list_batch_filtered(batch, |key, props| {
            let include = props.include_in_list_output();
            if include {
                let size = props.size();
                stats.bytes_total = stats.bytes_total.saturating_add(size);
                if !props.is_common_prefix() {
                    folder.add(prefix_stats, core::key_prefix(key), size);
                }
            }
            include
        })
        .await?;
    folder.flush(prefix_stats);
    stats.streamed_rows += written;
    Ok(())
}

async fn ingest_list_stdout_batch<W: tokio::io::AsyncWrite + Unpin + Send>(
    writer: &mut W,
    prefix_stats: &mut PrefixStats,
    stats: &mut ListStreamingStats,
    out: &mut Vec<u8>,
    date_cache: &mut DatePrefixCache,
    batch: ObjectPage,
) -> bool {
    stats.received_batches += 1;
    stats.received_objects += batch.len();

    out.clear();
    let expected = batch.len().saturating_mul(160).min(2 * 1024 * 1024);
    if out.capacity() < expected {
        out.reserve(expected - out.len());
    }
    let mut folder = PrefixRunFolder::default();
    // Counted into `stats` only once the batch is written: a reader that
    // closed the pipe (`| head`) used to leave the manifest claiming the
    // rows of the batch that failed to write.
    let mut rows = 0usize;
    let mut bytes = 0u64;

    for (key, props) in batch.iter() {
        if !props.include_in_list_output() {
            continue;
        }

        if !props.is_common_prefix() {
            folder.add(prefix_stats, core::key_prefix(key), props.size());
        }
        rows += 1;
        bytes = bytes.saturating_add(props.size());

        if let Err(e) = render_text_row(out, key, props, date_cache) {
            log::error!("NDJSON serialization error for '{}': {}", key, e);
            return false;
        }
    }

    folder.flush(prefix_stats);
    if !out.is_empty() {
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
    }

    stats.streamed_rows += rows;
    stats.bytes_total = stats.bytes_total.saturating_add(bytes);
    true
}

/// Write a JSON string literal: fast-paths strings without control bytes, `"`
/// or `\` directly into `out`, falling back to `serde_json::to_writer` only
/// when escaping is needed.
#[inline]
fn push_json_str(out: &mut Vec<u8>, s: &str) -> Result<(), serde_json::Error> {
    let bytes = s.as_bytes();
    let mut needs_escape = false;
    for &b in bytes {
        needs_escape |= (b < 0x20) | (b == b'"') | (b == b'\\');
    }
    if !needs_escape {
        out.push(b'"');
        out.extend_from_slice(bytes);
        out.push(b'"');
        Ok(())
    } else {
        serde_json::to_writer(&mut *out, s)
    }
}

/// Render one NDJSON list row:
/// `{"key":..,"size":..,"last_modified":"…Z"|null,"etag":..|null,"storage_class":..|null}`
/// — the Parquet list schema's columns. Hand-rolled (no per-row struct
/// serialization) because it runs once per object on the stdout hot path.
fn render_text_row(
    out: &mut Vec<u8>,
    key: &str,
    props: &ObjectProps,
    date_cache: &mut DatePrefixCache,
) -> Result<(), serde_json::Error> {
    out.reserve(key.len() + 192);
    let mut ints = itoa::Buffer::new();
    out.extend_from_slice(b"{\"key\":");
    push_json_str(out, key)?;
    out.extend_from_slice(b",\"size\":");
    out.extend_from_slice(ints.format(props.size()).as_bytes());
    out.extend_from_slice(b",\"last_modified\":");
    match props.last_modified_millis() {
        0 => out.extend_from_slice(b"null"),
        ms => {
            out.push(b'"');
            push_rfc3339_millis_cached(out, ms, date_cache);
            out.push(b'"');
        }
    }
    out.extend_from_slice(b",\"etag\":");
    let mut buf = [0u8; 43];
    match props.etag_text(&mut buf) {
        None => out.extend_from_slice(b"null"),
        // Hex is plain ASCII; another vendor's ETag may need escaping.
        Some(etag) if props.etag_other().is_some() => push_json_str(out, etag)?,
        Some(etag) => {
            out.push(b'"');
            out.extend_from_slice(etag.as_bytes());
            out.push(b'"');
        }
    }
    out.extend_from_slice(b",\"storage_class\":");
    match props.storage_class_name() {
        None => out.extend_from_slice(b"null"),
        Some(name) => push_json_str(out, name)?,
    }
    if props.is_versioned() {
        out.extend_from_slice(b",\"version_id\":");
        match props.version_id() {
            None => out.extend_from_slice(b"null"),
            Some(id) => push_json_str(out, id)?,
        }
        out.extend_from_slice(if props.is_latest() {
            b",\"is_latest\":true"
        } else {
            b",\"is_latest\":false"
        });
        out.extend_from_slice(if props.is_delete_marker() {
            b",\"is_delete_marker\":true"
        } else {
            b",\"is_delete_marker\":false"
        });
    }
    out.extend_from_slice(b"}\n");
    Ok(())
}

/// `YYYY-MM-DDTHH:MM:SS.mmmZ` of epoch milliseconds (civil-from-days,
/// Howard Hinnant's algorithm), caching the 11-byte `YYYY-MM-DDT` prefix per
/// UTC day and writing the 24-byte timestamp in one slice copy.
#[inline]
fn push_rfc3339_millis_cached(out: &mut Vec<u8>, ms: u64, cache: &mut DatePrefixCache) {
    let secs = ms / 1000;
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    if days != cache.day {
        let z = days + 719_468;
        let era = z.div_euclid(146_097);
        let doe = z - era * 146_097;
        let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let day = (doy - (153 * mp + 2) / 5 + 1) as u64;
        let month = (if mp < 10 { mp + 3 } else { mp - 9 }) as u64;
        let year = (yoe + era * 400 + i64::from(month <= 2)).clamp(0, 9999) as u64;
        let hi = year / 100;
        let lo = year % 100;
        cache.prefix = [
            b'0' + (hi / 10) as u8,
            b'0' + (hi % 10) as u8,
            b'0' + (lo / 10) as u8,
            b'0' + (lo % 10) as u8,
            b'-',
            b'0' + (month / 10) as u8,
            b'0' + (month % 10) as u8,
            b'-',
            b'0' + (day / 10) as u8,
            b'0' + (day % 10) as u8,
            b'T',
        ];
        cache.day = days;
    }
    let h = rem / 3600;
    let m = (rem / 60) % 60;
    let s = rem % 60;
    let frac = ms % 1000;
    let mut ts = [0u8; 24];
    ts[..11].copy_from_slice(&cache.prefix);
    ts[11] = b'0' + (h / 10) as u8;
    ts[12] = b'0' + (h % 10) as u8;
    ts[13] = b':';
    ts[14] = b'0' + (m / 10) as u8;
    ts[15] = b'0' + (m % 10) as u8;
    ts[16] = b':';
    ts[17] = b'0' + (s / 10) as u8;
    ts[18] = b'0' + (s % 10) as u8;
    ts[19] = b'.';
    ts[20] = b'0' + (frac / 100) as u8;
    ts[21] = b'0' + ((frac / 10) % 10) as u8;
    ts[22] = b'0' + (frac % 10) as u8;
    ts[23] = b'Z';
    out.extend_from_slice(&ts);
}

fn ingest_list_summary_batch(
    prefix_stats: &mut PrefixStats,
    stats: &mut ListStreamingStats,
    batch: ObjectPage,
) {
    stats.received_batches += 1;
    stats.received_objects += batch.len();

    let mut folder = PrefixRunFolder::default();
    for (key, props) in batch.iter() {
        if props.include_in_list_output() {
            if !props.is_common_prefix() {
                folder.add(prefix_stats, core::key_prefix(key), props.size());
            }
            stats.streamed_rows += 1;
            stats.bytes_total = stats.bytes_total.saturating_add(props.size());
        }
    }
    folder.flush(prefix_stats);
}

/// Prefix accounting that coalesces runs of equal prefixes. Listing batches
/// arrive in S3 key order, so consecutive objects overwhelmingly share a
/// prefix; folding a whole run into one map update replaces the per-object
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
        // Lengths first: most runs are flat keys (an empty prefix), and a
        // byte compare is a call into memcmp for every object.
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
        let entry = match prefix_stats.get_mut(self.prefix.as_str()) {
            Some(entry) => entry,
            None => prefix_stats.entry(self.prefix.clone()).or_default(),
        };
        entry.objects += self.objects;
        entry.bytes = entry.bytes.saturating_add(self.bytes);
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
    let objects: usize = prefix_stats.values().map(|a| a.objects).sum();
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
    // Borrow and select rather than clone-and-sort: this runs once per run,
    // but a deep-hierarchy bucket has one entry per distinct prefix, and
    // cloning every key to fully sort them for the top 32 was the second
    // largest cost in the run's accounting layer.
    let mut entries: Vec<(&str, usize, u64)> = prefix_stats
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
    order: Arc<SegmentOrder>,
    /// The segment being read (`None`: the side is exhausted).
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
        // Segments waiting for a page no longer wait for this merge.
        self.order.close();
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
            order,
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

    /// One side of one diff range: the batches of `rx`, in order.
    fn of_range(rx: tokio::sync::mpsc::Receiver<ObjectPage>, name: &'static str) -> Self {
        let mut stream = Self::new(Arc::new(SegmentOrder::from_receivers(vec![rx])), name, None);
        stream.quiet = true;
        stream
    }

    #[inline]
    fn has_buffered(&self) -> bool {
        self.cursor < self.buf.len()
    }

    #[inline]
    fn peek_key(&self) -> &str {
        self.buf.key(self.cursor)
    }

    #[inline]
    fn peek_props(&self) -> &ObjectProps {
        self.buf.props(self.cursor)
    }

    #[inline]
    fn advance(&mut self) {
        self.cursor += 1;
    }

    /// Receive the next batch, moving to the next segment in key order as
    /// each segment's channel closes.
    async fn recv_next(&mut self) -> Option<ObjectPage> {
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
                    // Its page leaves the side's budget.
                    self.order.release();
                    return Some(batch);
                }
            }
            let started = std::time::Instant::now();
            self.current = self.order.successor(id).await;
            self.waited += started.elapsed();
            self.rx = self.current.and_then(|next| self.order.take_receiver(next));
            if let (Some(head), Some(next)) = (&self.head, self.current) {
                head.send_replace(self.order.root(next));
            }
        }
    }

    /// Fill the buffer until it has an item or the side is exhausted.
    /// Enforces ascending key order (the merge's correctness contract,
    /// including across segment transitions) and keeps the latest entry for
    /// same-key duplicates, matching the legacy map-based behavior.
    async fn ensure_filled(&mut self) -> Result<bool, String> {
        while !self.has_buffered() && !self.closed {
            match self.recv_next().await {
                Some(mut batch) => {
                    self.received_batches += 1;
                    self.received_objects += batch.len();
                    if batch.is_empty() {
                        continue;
                    }
                    // Fast path: strictly ascending page after `last_key` (no
                    // duplicates or order violations) — zero copying and only
                    // one `last_key` update per page.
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
                    // Slow path: check exact violation or deduplicate keeping
                    // the latest entry for any repeated key.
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
                                    // Predecessor already merged; drop dup.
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

/// Buffered streaming row sink: differing rows accumulate in merge (key)
/// order and flush as Parquet batches, so the file stays in key order.
struct DiffRowSink {
    buf: Vec<DiffRow>,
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

/// Rows a diff range's batch holds (the writer regroups them): a range
/// fills its batch before it takes a batch of the output budget, so this
/// bounds what each range holds outside the budget. With 8,192 a 5M-key
/// diff where every key differs held up to 1.8 GB at 30 ms; with 1,024,
/// 1.1 GB, and it was faster.
const DIFF_RANGE_FLUSH_ROWS: usize = 1024;

/// Marks a merge error caused by a side's keys arriving out of order.
pub(crate) const DIFF_ORDER_VIOLATION: &str = "out of order";

/// Batches queued between the merge task and the Parquet writer loop — the
/// pipeline depth that lets classification run ahead of encode+compress.
const DIFF_WRITE_PIPELINE_CAP: usize = 4;

/// A flushed row batch on its way to the Parquet writer loop.
type DiffWriteBatch = Vec<DiffRow>;

impl DiffRowSink {
    fn new() -> Self {
        Self {
            buf: Vec::new(),
            tally: DiffTally::default(),
            flush_rows: DIFF_SINK_FLUSH_ROWS,
        }
    }

    /// Count an equal key; it is never written.
    fn push_equal(&mut self) {
        self.tally.equal += 1;
    }

    /// Count a differing key and queue its row.
    async fn push(&mut self, writer_tx: &mut impl RowOut, row: DiffRow) -> Result<(), String> {
        match row.status {
            DiffStatus::LeftOnly => self.tally.plus += 1,
            DiffStatus::RightOnly => self.tally.minus += 1,
            DiffStatus::Changed => self.tally.astrisk += 1,
        }
        // Rows always go on to the writer stage, which verifies checksums
        // (`--compare checksum`), keeps the statistics and writes them.
        self.buf.push(row);
        if self.buf.len() >= self.flush_rows {
            let batch = std::mem::replace(&mut self.buf, Vec::with_capacity(self.flush_rows));
            writer_tx.send(batch).await?;
        }
        Ok(())
    }

    async fn flush_all(&mut self, writer_tx: &mut impl RowOut) -> Result<(), String> {
        if !self.buf.is_empty() {
            let batch = std::mem::take(&mut self.buf);
            writer_tx.send(batch).await?;
        }
        Ok(())
    }
}

/// Hand a flushed batch to the Parquet writer loop. A closed channel means
/// the writer stopped on a write error; that error is what the caller of
/// `run_diff_merge` reports, this message only unblocks the merge.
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
fn relative(key: &str, strip: usize) -> &str {
    key.get(strip..).unwrap_or(key)
}

/// Merge the two ordered diff streams into the sink, handing flushed row
/// batches to the Parquet writer loop. Returns Err on ordering violations
/// or when the writer stopped.
async fn merge_diff_streams(
    left: &mut DiffSideStream,
    right: &mut DiffSideStream,
    // Bytes of each side's listing prefix (keys are compared without it).
    strip: (usize, usize),
    compare: core::CompareMode,
    writer_tx: &mut impl RowOut,
    sink: &mut DiffRowSink,
    aborted: &(dyn Fn() -> bool + Send + Sync),
) -> Result<(), String> {
    loop {
        // A side that died mid-listing closes its channels, which is
        // indistinguishable here from that side having ended: the merge would
        // classify every remaining key of the *other* side as one-sided,
        // producing a structurally valid diff that asserts something never
        // observed. Stop instead — the caller discards the partial output.
        if aborted() {
            return Err(
                "run aborted before both sides finished listing; a partial diff would \
                 classify unread keys as one-sided"
                    .to_string(),
            );
        }
        // A dropped receiver means the writer stopped on a write error. Bail
        // out here, per iteration, instead of waiting for the next flushed
        // batch to fail its send: rows only reach the writer every
        // DIFF_SINK_FLUSH_ROWS, and a diff filter that ignores the remaining
        // pairs never sends at all — the merge would keep draining the S3
        // listing to exhaustion after the output had already failed.
        if writer_tx.is_closed() {
            return Err("diff Parquet writer stopped (write error)".to_string());
        }
        let has_left = left.ensure_filled().await?;
        let has_right = right.ensure_filled().await?;

        let order = match (has_left, has_right) {
            (false, false) => break,
            (true, false) => std::cmp::Ordering::Less,
            (false, true) => std::cmp::Ordering::Greater,
            (true, true) => {
                let lk = left.peek_key();
                let rk = right.peek_key();
                relative(lk, strip.0).cmp(relative(rk, strip.1))
            }
        };

        match order {
            std::cmp::Ordering::Less => {
                let key = ObjectKey::from(relative(left.peek_key(), strip.0));
                let props = left.peek_props().clone();
                left.advance();
                let row = DiffRow {
                    key,
                    status: DiffStatus::LeftOnly,
                    left: Some(props),
                    right: None,
                };
                sink.push(writer_tx, row).await?;
            }
            std::cmp::Ordering::Greater => {
                let key = ObjectKey::from(relative(right.peek_key(), strip.1));
                let props = right.peek_props().clone();
                right.advance();
                let row = DiffRow {
                    key,
                    status: DiffStatus::RightOnly,
                    left: None,
                    right: Some(props),
                };
                sink.push(writer_tx, row).await?;
            }
            std::cmp::Ordering::Equal => {
                match core::ObjectProps::classify_pair_with(
                    compare,
                    left.peek_props(),
                    right.peek_props(),
                ) {
                    MatchResult::Astrisk => {
                        let key = ObjectKey::from(relative(left.peek_key(), strip.0));
                        let left_props = left.peek_props().clone();
                        let right_props = right.peek_props().clone();
                        left.advance();
                        right.advance();
                        let row = DiffRow {
                            key,
                            status: DiffStatus::Changed,
                            left: Some(left_props),
                            right: Some(right_props),
                        };
                        sink.push(writer_tx, row).await?;
                    }
                    _ => {
                        left.advance();
                        right.advance();
                        sink.push_equal();
                    }
                }
            }
        }
    }
    // Both streams ended — but a side whose *last* segment failed also ends
    // its stream (the failing task drops its sender after setting quit), so
    // exhaustion is not proof of completion. Check once more, or the merge
    // reports success over a side it never finished reading.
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

/// Whether a row is a checksum candidate: a changed pair of equal size.
fn checksum_candidate(row: &DiffRow) -> bool {
    row.status == DiffStatus::Changed
        && matches!((&row.left, &row.right), (Some(l), Some(r)) if l.size() == r.size())
}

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

/// A pair's verification task, cancelled when dropped unsettled: a batch
/// the writer will not settle (a write failed, the run is stopping) takes
/// its HeadObject requests with it instead of leaving them running.
struct Verification(tokio::task::JoinHandle<Option<bool>>);

impl Drop for Verification {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A batch on its way to the writer, its checksum verifications started.
struct VerifyingBatch {
    batch: DiffWriteBatch,
    /// The candidates' rows and their verifications (`None`: not started,
    /// the run is quitting or the writer stopped).
    verdicts: Vec<(usize, Option<Verification>)>,
}

impl VerifyingBatch {
    fn unverified(batch: DiffWriteBatch) -> Self {
        Self {
            batch,
            verdicts: Vec::new(),
        }
    }

    /// Start the verification of every candidate of `batch`, in key order,
    /// each as its own task once it holds one of `slots`: a HeadObject's
    /// client-side work (signing, the SDK's orchestration) then runs on
    /// every core, not on the writer's. Once `aborted` turns true, or `stop`
    /// resolves (the writer stopped), no further verification starts, even
    /// one already waiting for a slot.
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
        for (i, row) in batch.iter().enumerate() {
            if !checksum_candidate(row) {
                continue;
            }
            if let (Some(l), Some(r)) = (&row.left, &row.right)
                && !l.checksum_algorithms_compatible(r)
            {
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
            let verification = verifier(row.key.as_str().to_string());
            let task = tokio::spawn(async move {
                let verdict = verification.await;
                drop(slot);
                verdict
            });
            verdicts.push((i, Some(Verification(task))));
        }
        Self { batch, verdicts }
    }

    /// Wait for the verifications; returns the rows not proven equal (in
    /// order), and the proven-equal and unverified counts.
    async fn settle(self) -> (DiffWriteBatch, usize, usize) {
        if self.verdicts.is_empty() {
            return (self.batch, 0, 0);
        }
        let mut equal = vec![false; self.batch.len()];
        let (mut proven, mut unverified) = (0, 0);
        for (i, task) in self.verdicts {
            let verdict = match task {
                Some(mut task) => (&mut task.0).await.ok().flatten(),
                None => None,
            };
            match verdict {
                Some(true) => {
                    equal[i] = true;
                    proven += 1;
                }
                Some(false) => {}
                None => unverified += 1,
            }
        }
        let kept = self
            .batch
            .into_iter()
            .zip(equal)
            .filter_map(|(row, eq)| (!eq).then_some(row))
            .collect();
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
        let mut sink = DiffRowSink::new();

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
    run_diff_pipeline(writer_rx, merge_task, parquet, options, aborted, None).await
}

/// The stages after the merge: checksum verification (`--compare
/// checksum`), statistics and Parquet writes, in the order `producer` sent
/// its batches to `writer_rx`; `producer` answers with what was classified.
async fn run_diff_pipeline<W: parquet::arrow::async_writer::AsyncFileWriter>(
    writer_rx: tokio::sync::mpsc::Receiver<DiffWriteBatch>,
    merge_task: tokio::task::JoinHandle<Result<DiffTally, String>>,
    mut parquet: Option<&mut crate::utils::AsyncParquetOutput<W>>,
    options: DiffOptions,
    aborted: Arc<dyn Fn() -> bool + Send + Sync>,
    progress: Option<Arc<DiffProgress>>,
) -> Result<DiffMergeOutcome, String> {
    let writer_aborted = Arc::clone(&aborted);
    // A diff with progress keeps what it wrote when it stops: a write in
    // progress is finished, not cancelled, so the part stays whole.
    let keeps_writes = progress.is_some();

    // Verification stage: starts each batch's checksum verifications in key
    // order, up to CHECKSUM_VERIFY_AHEAD_BATCHES ahead of the writer. It
    // drops `writer_rx` once the writer stops (its sends fail), which
    // unblocks the merge, whose sends then fail fast.
    // Without a verifier the writer reads the merge's batches directly (no
    // stage, no buffering ahead: a failed write stops the merge's input at
    // once).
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
        loop {
            // The merge may wait long on a slow side: a writer that stopped
            // or a run that is stopping ends this stage at once, not at the
            // merge's next batch.
            let batch = tokio::select! {
                batch = writer_rx.recv() => batch,
                _ = verify_tx.closed() => None,
                _ = aborted_signal(&*issuer_aborted) => None,
            };
            let Some(batch) = batch else {
                break;
            };
            // A writer that stops (a write failed) drops its receiver: no
            // further verification starts, even one waiting for a slot.
            let started = VerifyingBatch::start(
                batch,
                &verifier,
                &slots,
                &*issuer_aborted,
                verify_tx.closed(),
            )
            .await;
            // A batch cut short goes nowhere: dropping it cancels the
            // verifications it did start.
            if verify_tx.is_closed() || issuer_aborted() {
                break;
            }
            // The writer may be slow (a stalled upload): a stopping run
            // drops the batch, and its verifications, instead of waiting.
            let sent = tokio::select! {
                sent = verify_tx.send(started) => sent.is_ok(),
                _ = aborted_signal(&*issuer_aborted) => false,
            };
            if !sent {
                break;
            }
        }
    };

    // Writer stage: settles the verifications, keeps the statistics of the
    // rows that remain different, and writes them, in key order. Drains
    // until the verification stage ends, or a write fails.
    let mut write_error: Option<String> = None;
    let mut prefix_stats = PrefixStats::default();
    let mut prefix_run = PrefixRunFolder::default();
    let (mut rows, mut verified_equal, mut unverified) = (0usize, 0usize, 0usize);
    // The written rows by status, for a run that stops part-way.
    let mut written = DiffTally::default();
    let verifying = options.verifier.is_some();
    let writer = async {
        loop {
            // A quitting run fails anyway (its output is discarded): it
            // stops waiting for input, for verifications (the unsettled
            // ones are cancelled with the batch) and for writes, with or
            // without verification.
            let next = tokio::select! {
                next = source.next() => next,
                _ = aborted_signal(&*writer_aborted) => {
                    write_error = Some(DIFF_ABORTED.to_string());
                    break;
                }
            };
            // The verification stage also ends on an abort: input that
            // ends because the run is stopping is not a finished merge.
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
            let settled = tokio::select! {
                settled = started.settle() => Some(settled),
                _ = aborted_signal(&*writer_aborted), if verifying => None,
            };
            let Some((batch, proven, unsettled)) = settled else {
                write_error = Some(DIFF_ABORTED.to_string());
                break;
            };
            verified_equal += proven;
            unverified += unsettled;
            for row in &batch {
                let size = row
                    .left
                    .as_ref()
                    .or(row.right.as_ref())
                    .map_or(0, |p| p.size());
                prefix_run.add(&mut prefix_stats, row.key.prefix(), size);
                match row.status {
                    DiffStatus::LeftOnly => written.plus += 1,
                    DiffStatus::RightOnly => written.minus += 1,
                    DiffStatus::Changed => written.astrisk += 1,
                }
            }
            rows += batch.len();
            let Some(parquet) = parquet.as_deref_mut() else {
                continue;
            };
            let result = if keeps_writes {
                parquet.write_diff_rows(batch).await
            } else {
                tokio::select! {
                    written = parquet.write_diff_rows(batch) => written,
                    _ = aborted_signal(&*writer_aborted) => Err(DIFF_ABORTED.to_string()),
                }
            };
            if let Err(e) = result {
                write_error = Some(e);
                break;
            }
            if let Some(progress) = &progress {
                progress.finished_batch();
            }
        }
        drop(source);
    };
    tokio::join!(issuer, writer);
    prefix_run.flush(&mut prefix_stats);

    if let Some(e) = write_error {
        // Stopped by the run (not by a failed write): what was written
        // stands, up to the last batch finished.
        if let Some(progress) = progress.as_ref().filter(|_| e == DIFF_ABORTED) {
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
                bytes_total: prefix_stats
                    .values()
                    .map(|aggregate| aggregate.bytes)
                    .fold(0u64, u64::saturating_add),
                prefix_stats: std::mem::take(&mut prefix_stats),
            });
        }
        // The result is discarded: stop the merge now rather than wait for
        // it to notice (it may be waiting on a slow or retrying side), and
        // drop the sides' receivers with it. The write error is the root
        // cause; the merge error it would induce is secondary.
        merge_task.abort();
        let _ = merge_task.await;
        return Err(e);
    }
    let merged = merge_task
        .await
        .map_err(|e| format!("diff merge task failed: {}", e))?;
    let tally = merged?;
    let bytes_total = prefix_stats
        .values()
        .map(|aggregate| aggregate.bytes)
        .fold(0u64, u64::saturating_add);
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
    g_state.data_map_task_start();
    g_state.wait_to_start().await;

    info!("Data Map Task — diff streaming started");

    let mut parquet = match &sink {
        None => None,
        Some(sink) => match sink.open(part).await {
            Ok(writer) => Some(crate::utils::AsyncParquetOutput::with_settings(
                writer,
                crate::utils::Layout::Diff,
                output_config.row_group_size,
                &output_config.compression,
                output_config.compression_level,
            )),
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
            run_diff_ranges(ranges, parquet.as_mut(), options, aborted).await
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
                g_state.record_fatal_error(crate::error::ERROR_INCONSISTENT_LISTING, e);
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
                    sink.discard(part).await;
                }
            }
            Ok(kept) => {
                if !kept && let Some(sink) = &sink {
                    sink.discard(part).await;
                }
                g_state.record_data(core::DataSummary {
                    objects: partial.plus + partial.minus + partial.astrisk,
                    folders: 0,
                    bytes: partial.bytes_total,
                    rows_written: rows,
                    top_prefixes: top_prefixes(&partial.prefix_stats, TOP_PREFIXES),
                    parts: if kept {
                        vec![core::OutputPart { index: part, rows }]
                    } else {
                        Vec::new()
                    },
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

    let parquet_rows = parquet.as_ref().map_or(0, |p| p.total_rows());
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
        sink.discard(part).await;
    }

    if let Some(outcome) = outcome {
        let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
        g_state.record_data(core::DataSummary {
            objects: outcome.plus + outcome.minus + outcome.astrisk + outcome.equal,
            folders: 0,
            bytes: outcome.bytes_total,
            rows_written: parquet_rows,
            top_prefixes: top_prefixes(&outcome.prefix_stats, TOP_PREFIXES),
            parts: if sink.is_some() {
                vec![core::OutputPart {
                    index: part,
                    rows: parquet_rows,
                }]
            } else {
                Vec::new()
            },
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
    g_state.quit();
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
        let key = batch
            .first()
            .map_or_else(String::new, |row| row.key.as_str().to_string());
        let waiting = Arc::clone(&self.waiting);
        let permit = self.order.acquire(self.id, &key, move |w| waiting(w)).await;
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
    let mut sink = DiffRowSink::new();
    sink.flush_rows = DIFF_RANGE_FLUSH_ROWS;
    let merged = match merge_diff_streams(
        &mut left, &mut right, strip, compare, out, &mut sink, aborted,
    )
    .await
    {
        Ok(()) => sink.flush_all(out).await,
        Err(e) => Err(e),
    };
    // Told while the halves' channels are still open (see `failed`).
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
/// batches of `DIFF_SINK_FLUSH_ROWS` (a range with few differing rows sends
/// a short batch). Moving to a range gives its budget back and publishes
/// the static range it descends from (`head`). Answers with what every
/// range classified once all of them were read.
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
    // Send a batch, marked with the last key it accounts for.
    async fn send(
        tx: &mut tokio::sync::mpsc::Sender<DiffWriteBatch>,
        progress: Option<&DiffProgress>,
        batch: DiffWriteBatch,
    ) -> Result<(), String> {
        if let Some(progress) = progress {
            progress.sending(batch.last().map(|row| row.key.as_str().to_string()));
        }
        RowOut::send(tx, batch).await
    }
    // The listing no longer waits for this writer, however it ends.
    struct Close<'a>(&'a RangeOrder);
    impl Drop for Close<'_> {
        fn drop(&mut self) {
            self.0.close();
        }
    }
    let _close = Close(&order);
    let mut current = order.first();
    let mut rx = current.and_then(|id| order.take_receiver(id));
    let mut buf: DiffWriteBatch = Vec::new();
    let mut last: Option<String> = None;
    while let Some(id) = current {
        if aborted() {
            return Err("run aborted before every range of the diff was merged".to_string());
        }
        if writer_tx.is_closed() {
            return Err("diff Parquet writer stopped (write error)".to_string());
        }
        // With progress, what is buffered goes to the writer before the
        // emitter waits, if the writer has nothing queued: the writer then
        // accounts for the key space as far as the ranges were read (a diff
        // with few differing rows would otherwise hold them all to the end,
        // and a stopped run keep nothing). Batches stay full while ranges
        // keep up or the writer is behind (short batches cost a busy writer
        // about 9% more CPU where every key differs).
        let batch = match rx.as_mut() {
            Some(rx) => match rx.try_recv() {
                Ok(batch) => Some(batch),
                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => None,
                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {
                    let writer_idle = writer_tx.capacity() == writer_tx.max_capacity();
                    if progress.is_some() && !buf.is_empty() && writer_idle {
                        let held = std::mem::take(&mut buf);
                        send(&mut writer_tx, progress, held).await?;
                    }
                    rx.recv().await
                }
            },
            None => None,
        };
        let Some(batch) = batch else {
            // A range that stopped short (the run is stopping) ends what
            // the writer accounts for: the rows of every range after it
            // would leave its unlisted keys behind.
            if progress.is_some_and(|p| !p.is_completed(id)) {
                return Err("a range of the diff stopped before its end".to_string());
            }
            current = order.successor(id).await;
            rx = current.and_then(|next| order.take_receiver(next));
            if let (Some(head), Some(next)) = (&head, current) {
                head.send_replace(order.root(next));
            }
            if let (Some(progress), Some(next)) = (progress, current)
                && let Some(start) = progress.range_start(next)
            {
                progress.moved_to(start, !buf.is_empty());
            }
            continue;
        };
        order.release();
        if let (Some(prev), Some(first)) = (&last, batch.first())
            && first.key.as_str() <= prev.as_str()
        {
            return Err(format!(
                "diff ranges returned keys {} ('{}' after '{}')",
                DIFF_ORDER_VIOLATION, first.key, prev
            ));
        }
        if let Some(row) = batch.last() {
            last = Some(row.key.as_str().to_string());
        }
        if buf.is_empty() && batch.len() >= DIFF_SINK_FLUSH_ROWS {
            send(&mut writer_tx, progress, batch).await?;
            continue;
        }
        buf.extend(batch);
        if buf.len() >= DIFF_SINK_FLUSH_ROWS {
            let full = std::mem::replace(&mut buf, Vec::with_capacity(DIFF_SINK_FLUSH_ROWS));
            send(&mut writer_tx, progress, full).await?;
        }
    }
    if !buf.is_empty() {
        send(&mut writer_tx, progress, buf).await?;
    }
    // A listing that stopped seals every range: the end of the order is
    // then no proof that every range was merged.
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
    run_diff_pipeline(writer_rx, emitter, parquet, options, aborted, progress).await
}

#[cfg(test)]
mod progress_tests {
    use super::*;

    #[test]
    fn progress_counts_only_what_the_writer_finished() {
        let p = DiffProgress::new("p/", "");
        assert_eq!(p.resume_after(), "", "nothing yet");
        // The writer reads range 1 (starting after p/m) with nothing
        // buffered: everything before it is accounted for at once.
        p.record_start(1, "p/m");
        p.moved_to(p.range_start(1).unwrap(), false);
        assert_eq!(p.resume_after(), "p/m");
        // A batch ending at "q" is sent, then rows of range 1 wait in the
        // emitter's buffer as it moves to range 2 (after "t").
        p.sending(Some("q".to_string()));
        p.record_start(2, "p/t");
        p.moved_to(p.range_start(2).unwrap(), true);
        assert_eq!(p.resume_after(), "p/m", "not written yet");
        p.finished_batch();
        assert_eq!(p.resume_after(), "p/q");
        // The buffered rows go out in the next batch (ending past "t").
        p.sending(Some("u".to_string()));
        p.finished_batch();
        assert_eq!(p.resume_after(), "p/u");
    }

    #[test]
    fn progress_of_a_resume_starts_at_its_checkpoint() {
        let p = DiffProgress::new("p/", "p/k");
        assert_eq!(p.resume_after(), "p/k");
        // A row for the key equal to the prefix is a key like any other.
        let q = DiffProgress::new("p/", "");
        q.sending(Some(String::new()));
        q.finished_batch();
        assert_eq!(q.resume_after(), "p/");
    }

    #[test]
    fn progress_ignores_the_order_of_send_and_finish() {
        // The writer may finish a batch before the emitter records its mark.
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

    fn changed(key: &str) -> DiffRow {
        let props = ObjectProps::new_open(0, 7, [1; 16]);
        DiffRow {
            key: ObjectKey::from(key),
            status: DiffStatus::Changed,
            left: Some(props.clone()),
            right: Some(props),
        }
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
            verify(vec![changed("a"), changed("b")], &verifier, &|| false).await;
        assert!(kept.is_empty());
        assert_eq!((proven, unverified), (2, 0));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_late_verification_does_not_hold_back_the_next_ones() {
        // The first pair is answered after 60 s, the others at once: with
        // two slots, every later pair is verified while the first waits.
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
                keys.map(changed).to_vec(),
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
        let (kept, proven, _) = verify(vec![changed("a"), changed("b")], &verifier, &|| true).await;
        assert_eq!(kept.len(), 2);
        assert_eq!(proven, 0);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn verify_batch_skips_disjoint_checksum_algorithms() {
        let row_with = |key: &str, l_alg: &str, r_alg: &str| {
            let mut left = ObjectProps::new_open(0, 7, [1; 16]);
            left.set_checksum_alg_mask(crate::core::checksum_algorithm_bit(l_alg));
            let mut right = ObjectProps::new_open(0, 7, [2; 16]);
            right.set_checksum_alg_mask(crate::core::checksum_algorithm_bit(r_alg));
            DiffRow {
                key: ObjectKey::from(key),
                status: DiffStatus::Changed,
                left: Some(left),
                right: Some(right),
            }
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let verifier = counting_verifier(Arc::clone(&calls));
        let batch = vec![
            // Disjoint known algorithms: skipped without calling verifier.
            row_with("disjoint", "CRC32", "SHA256"),
            // Shared algorithm: verified normally.
            row_with("shared", "SHA256", "SHA256"),
            // One side unknown/omitted (mask 0): verified conservatively.
            row_with("omitted", "CRC64NVME", ""),
        ];
        let (kept, proven, unverified) = verify(batch, &verifier, &|| false).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!((proven, unverified), (2, 1));
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].key.as_str(), "disjoint");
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
}
