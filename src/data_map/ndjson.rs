//! Streaming NDJSON / text output writers for `s3tl list`.

use log::info;
use std::sync::Arc;
use std::time::Instant;
use tokio::io::AsyncWriteExt;

use super::prefix_stats::{PrefixRunFolder, PrefixStats};
use super::{ListStreamingStats, close_and_drain_start, record_list_stdout_metrics};
#[cfg(test)]
use crate::core::ObjectProps;
use crate::core::{self, DataMapContext, ObjectPage};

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

pub(super) trait NdjsonSink {
    fn label(&self) -> &'static str {
        "output"
    }
    async fn write_buf(&mut self, buf: Vec<u8>, stats: ListStreamingStats) -> Result<(), ()>;
    async fn finish(&mut self) -> Result<ListStreamingStats, (String, ListStreamingStats)>;
}

/// Dedicated single-thread blocking NDJSON sink with buffer-ring recycling.
/// Eliminates double-buffering (`tokio::io::BufWriter`) and per-chunk
/// `spawn_blocking` hand-offs for both stdout and local files.
struct BlockingWriteSink {
    label: &'static str,
    tx: Option<tokio::sync::mpsc::Sender<(Vec<u8>, ListStreamingStats)>>,
    handle: Option<tokio::task::JoinHandle<(ListStreamingStats, Result<(), std::io::Error>)>>,
    confirmed: ListStreamingStats,
}

impl BlockingWriteSink {
    fn spawn<W, F>(
        pool: NdjsonBufPool,
        max_bufs: usize,
        label: &'static str,
        make_writer: F,
    ) -> Self
    where
        W: std::io::Write,
        F: FnOnce() -> W + Send + 'static,
    {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<(Vec<u8>, ListStreamingStats)>(8);
        let handle = tokio::task::spawn_blocking(move || {
            let mut writer = make_writer();
            let mut written = ListStreamingStats::default();
            while let Some((buf, stats)) = rx.blocking_recv() {
                if !buf.is_empty()
                    && let Err(e) = writer.write_all(&buf)
                {
                    recycle_ndjson_buf(&pool, buf, max_bufs);
                    return (written, Err(e));
                }
                written.add(&stats);
                recycle_ndjson_buf(&pool, buf, max_bufs);
            }
            match writer.flush() {
                Ok(()) => (written, Ok(())),
                Err(e) => (written, Err(e)),
            }
        });
        Self {
            label,
            tx: Some(tx),
            handle: Some(handle),
            confirmed: ListStreamingStats::default(),
        }
    }

    async fn finish_handle(&mut self) -> Result<ListStreamingStats, (String, ListStreamingStats)> {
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
                Err(e) => Err((format!("{} task failed: {e}", self.label), self.confirmed)),
            }
        } else {
            Ok(self.confirmed)
        }
    }
}

impl NdjsonSink for BlockingWriteSink {
    fn label(&self) -> &'static str {
        self.label
    }

    async fn write_buf(&mut self, buf: Vec<u8>, stats: ListStreamingStats) -> Result<(), ()> {
        let Some(tx) = &self.tx else {
            log::error!("NDJSON {} write error: writer closed", self.label);
            return Err(());
        };
        if tx.send((buf, stats)).await.is_err() {
            let err = self.finish_handle().await;
            log::error!(
                "NDJSON {} write error: {}",
                self.label,
                err.err()
                    .map(|(m, _)| m)
                    .unwrap_or_else(|| format!("{} closed", self.label))
            );
            return Err(());
        }
        Ok(())
    }

    async fn finish(&mut self) -> Result<ListStreamingStats, (String, ListStreamingStats)> {
        self.finish_handle().await
    }
}

/// Stream a list run as NDJSON rows on stdout via a dedicated blocking
/// `StdoutLock` thread (avoids `tokio::io::stdout()` double buffering).
pub async fn data_map_task_list_stdout(ctx: DataMapContext) {
    run_ndjson_pipeline_with_pool(ctx, |pool, max_bufs| {
        BlockingWriteSink::spawn(pool, max_bufs, "stdout", || std::io::stdout().lock())
    })
    .await;
}

/// Stream a list run as NDJSON rows into any synchronous `std::io::Write`
/// (e.g. `std::fs::File`) via a dedicated blocking writer thread with
/// buffer-ring recycling, eliminating `BufWriter` user-space copies and
/// per-chunk `spawn_blocking` hand-offs.
pub async fn data_map_task_list_blocking_writer<W>(ctx: DataMapContext, writer: W)
where
    W: std::io::Write + Send + 'static,
{
    run_ndjson_pipeline_with_pool(ctx, move |pool, max_bufs| {
        BlockingWriteSink::spawn(pool, max_bufs, "output", move || writer)
    })
    .await;
}

/// Per-second `"YYYY-MM-DDTHH:MM:SS.` prefix cache (leading quote folded in)
/// for `push_rfc3339_millis_quoted_cached`: rows in a listing overwhelmingly
/// cluster in time, avoiding calendar math and division per row.
pub(super) struct DatePrefixCache {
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
pub(super) async fn run_ndjson_pipeline<S: NdjsonSink>(ctx: DataMapContext, sink: S) {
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
        // write counts (excluding any buffered chunks that never hit the sink).
        let label = sink.label();
        let confirmed = match sink.finish().await {
            Ok(s) | Err((_, s)) => s,
        };
        record_list_stdout_metrics(&g_state, &PrefixStats::default(), &confirmed);
        let msg = if label == "stdout" {
            "writing rows to stdout failed (a closed pipe, e.g. `| head`, or a \
             full disk); the rows streamed before it are complete"
                .to_string()
        } else {
            format!(
                "writing rows to {label} failed (a closed pipe or full disk); \
                 the rows streamed before it are complete"
            )
        };
        g_state.note_output_error(msg);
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
    let sink_label = sink.label();
    let total_stats = match sink.finish().await {
        Ok(confirmed) => {
            g_state.set_list_output_complete();
            record_list_stdout_metrics(&g_state, &merged_prefix_stats, &confirmed);
            confirmed
        }
        Err((e, confirmed)) => {
            g_state.note_output_error(format!("{sink_label} flush failed: {}", e));
            g_state.inc_output_error();
            // Do not leak worker-formatted prefix stats when output failed mid-drain.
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

pub(super) async fn ingest_list_streaming_batch<W: crate::utils::AsyncByteSink>(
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

pub(super) fn format_list_stdout_batch(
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
pub(super) fn render_text_row(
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
pub(super) fn push_rfc3339_millis_cached(out: &mut Vec<u8>, ms: u64, cache: &mut DatePrefixCache) {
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;

    #[tokio::test]
    async fn blocking_writer_matches_async_text_writer_and_propagates_flush_errors() {
        let make_page = || {
            let mut page = ObjectPage::with_capacity(4, 128);
            for i in 0..4u64 {
                let mut props = ObjectProps::new_open(0, 10 + i, [0u8; 16]);
                props.set_last_modified_millis(1_700_000_000_000 + i * 1000);
                page.push(&format!("dir/file-{i}.txt"), props);
            }
            page
        };

        // 1) Byte-for-byte parity with `data_map_task_list_text_writer`.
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
        data_map_task_list_blocking_writer(ctx1, SharedBuf(Arc::clone(&shared))).await;
        assert!(g1.list_output_complete());
        assert_eq!(g1.read_output_error(), 0);

        let mut async_out = Vec::<u8>::new();
        let g2 = core::GlobalState::new(Arc::new(AtomicBool::new(false)));
        let (tx2, rx2) = tokio::sync::mpsc::channel(4);
        let ctx2 = DataMapContext::new(rx2, g2.clone());
        g2.list_task_start(core::S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE);
        tx2.send(make_page()).await.unwrap();
        drop(tx2);
        g2.list_task_complete(core::S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE);
        data_map_task_list_text_writer(ctx2, &mut async_out).await;
        assert_eq!(*shared.lock().unwrap(), async_out);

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
        data_map_task_list_blocking_writer(ctx3, FailingFlush).await;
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
}
