//! Streaming NDJSON / text output writers for `s3tl list`.

use log::info;
use std::sync::Arc;
use std::time::Instant;

use super::{ListStreamingStats, close_and_drain_start, record_list_stdout_metrics};
use crate::core::{self, DataMapContext, ObjectPage};
use crate::core::{PrefixRunFolder, PrefixStats};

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
        probe_pipe_early: bool,
        g_state: core::GlobalState,
        sink_failed: Arc<std::sync::atomic::AtomicBool>,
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
            let mut non_empty_chunks = 0u64;
            while let Some((buf, stats)) = rx.blocking_recv() {
                if !buf.is_empty() {
                    let res = writer.write_all(&buf).and_then(|()| {
                        // On stdout streaming (`-o -`), flush the first two frames
                        // immediately so downstream pipes (e.g. `| head -n 1`)
                        // receive initial lines and surface `BrokenPipe` right away
                        // instead of buffering while S3 workers drain the bucket.
                        if probe_pipe_early && non_empty_chunks < 2 {
                            writer.flush()
                        } else {
                            Ok(())
                        }
                    });
                    if let Err(e) = res {
                        sink_failed.store(true, std::sync::atomic::Ordering::Release);
                        g_state.quit();
                        recycle_ndjson_buf(&pool, buf, max_bufs);
                        return (written, Err(e));
                    }
                    non_empty_chunks += 1;
                }
                written.add(&stats);
                recycle_ndjson_buf(&pool, buf, max_bufs);
            }
            match writer.flush() {
                Ok(()) => (written, Ok(())),
                Err(e) => {
                    sink_failed.store(true, std::sync::atomic::Ordering::Release);
                    g_state.quit();
                    (written, Err(e))
                }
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

/// Thin `std::io::Write` wrapper that acquires `StdoutLock` only for the
/// duration of each batched `write_all`/`flush` rather than holding the global
/// stdout mutex while parked in `blocking_recv()`.
struct PerBatchStdout;

impl std::io::Write for PerBatchStdout {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        std::io::stdout().lock().write(buf)
    }

    fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        std::io::stdout().lock().write_all(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        std::io::stdout().lock().flush()
    }
}

/// Stream a list run as NDJSON rows on stdout via a dedicated blocking
/// writer thread (avoids `tokio::io::stdout()` double buffering while never
/// holding the global stdout mutex across idle channel waits).
pub async fn data_map_task_list_stdout(ctx: DataMapContext) {
    data_map_task_list_blocking_writer_with(ctx, "stdout", || PerBatchStdout).await;
}

/// Stream a list run as NDJSON rows into any synchronous `std::io::Write`
/// constructed on the dedicated blocking writer thread with buffer-ring
/// recycling, eliminating `BufWriter` user-space copies and per-chunk
/// `spawn_blocking` hand-offs.
pub async fn data_map_task_list_blocking_writer_with<W, F>(
    ctx: DataMapContext,
    label: &'static str,
    make_writer: F,
) where
    W: std::io::Write,
    F: FnOnce() -> W + Send + 'static,
{
    let probe_pipe_early = label == "stdout";
    run_ndjson_pipeline_with_pool(
        ctx,
        probe_pipe_early,
        move |pool, max_bufs, g_state, sink_failed| {
            BlockingWriteSink::spawn(
                pool,
                max_bufs,
                label,
                probe_pipe_early,
                g_state,
                sink_failed,
                make_writer,
            )
        },
    )
    .await;
}

/// Per-second `"YYYY-MM-DDTHH:MM:SS.` prefix cache (leading quote folded in)
/// for `push_rfc3339_millis_quoted_cached`: rows in a listing overwhelmingly
/// cluster in time, avoiding calendar math and division per row.
pub(super) struct DatePrefixCache {
    day: i64,
    sec_ms: i64,
    prefix: [u8; 21],
}

impl Default for DatePrefixCache {
    fn default() -> Self {
        Self {
            day: i64::MIN,
            sec_ms: i64::MIN,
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

/// Multi-core NDJSON formatting pipeline: `W` parallel workers format batches
/// into recycled 512 KiB buffers with thread-local `DatePrefixCache` and
fn spawn_ndjson_workers(
    workers: usize,
    out_tx: tokio::sync::mpsc::Sender<FormattedNdjsonChunk>,
    buf_pool: &NdjsonBufPool,
) -> (
    Vec<tokio::sync::mpsc::Sender<(u64, Vec<ObjectPage>)>>,
    Vec<tokio::task::JoinHandle<Result<PrefixStats, String>>>,
) {
    let mut worker_txs = Vec::with_capacity(workers);
    let mut worker_handles = Vec::with_capacity(workers);
    for _ in 0..workers {
        let (w_tx, mut w_rx) = tokio::sync::mpsc::channel::<(u64, Vec<ObjectPage>)>(2);
        let out_tx_w = out_tx.clone();
        let pool_w = Arc::clone(buf_pool);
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
    (worker_txs, worker_handles)
}

async fn dispatch_ndjson_batch(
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

fn coalesce_ready_pages(
    first: ObjectPage,
    rx_in: &mut tokio::sync::mpsc::Receiver<ObjectPage>,
    overflow: &mut Option<ObjectPage>,
) -> Vec<ObjectPage> {
    let mut rows = first.len();
    let mut pages = vec![first];
    while rows < NDJSON_DISPATCH_ROWS {
        match rx_in.try_recv() {
            Ok(next) => {
                if rows > 0 && rows.saturating_add(next.len()) > NDJSON_DISPATCH_ROWS {
                    *overflow = Some(next);
                    break;
                }
                rows += next.len();
                pages.push(next);
            }
            Err(_) => break,
        }
    }
    pages
}

fn spawn_ndjson_dispatcher(
    mut rx_in: tokio::sync::mpsc::Receiver<ObjectPage>,
    worker_txs: Vec<tokio::sync::mpsc::Sender<(u64, Vec<ObjectPage>)>>,
    disp_g: core::GlobalState,
    disp_budget: Arc<tokio::sync::Semaphore>,
    probe_pipe_early: bool,
    sink_failed: Arc<std::sync::atomic::AtomicBool>,
) -> tokio::task::JoinHandle<u64> {
    tokio::spawn(async move {
        let mut rr = 0usize;
        let mut seq = 0u64;
        let mut overflow: Option<ObjectPage> = None;

        loop {
            if sink_failed.load(std::sync::atomic::Ordering::Acquire) {
                break;
            }
            let first = match overflow.take() {
                Some(p) => Some(p),
                None => rx_in.recv().await,
            };
            let Some(first) = first else { break };
            if sink_failed.load(std::sync::atomic::Ordering::Acquire) {
                break;
            }
            // On stdout streaming (`-o -`), dispatch the first two pages without
            // coalescing 4,096 rows so downstream pipes (`| head -n 1`) wake up
            // and report `BrokenPipe` on the very first page.
            let pages = if probe_pipe_early && seq < 2 {
                vec![first]
            } else {
                coalesce_ready_pages(first, &mut rx_in, &mut overflow)
            };
            if !dispatch_ndjson_batch(&worker_txs, &disp_budget, &mut rr, &mut seq, pages).await {
                break;
            }
            if sink_failed.load(std::sync::atomic::Ordering::Acquire) {
                break;
            }
            if disp_g.is_quit() || !disp_g.all_list_tasks_is_running() {
                close_and_drain_start(&mut rx_in);
                loop {
                    if sink_failed.load(std::sync::atomic::Ordering::Acquire) {
                        break;
                    }
                    let first = match overflow.take() {
                        Some(p) => Some(p),
                        None => rx_in.recv().await,
                    };
                    let Some(first) = first else { break };
                    let pages = coalesce_ready_pages(first, &mut rx_in, &mut overflow);
                    if !dispatch_ndjson_batch(&worker_txs, &disp_budget, &mut rr, &mut seq, pages)
                        .await
                    {
                        break;
                    }
                }
                break;
            }
        }
        drop(worker_txs);
        seq
    })
}

async fn abort_ndjson_sink<S: NdjsonSink>(g_state: &core::GlobalState, mut sink: S, msg: String) {
    let confirmed = match sink.finish().await {
        Ok(s) | Err((_, s)) => s,
    };
    record_list_stdout_metrics(g_state, &PrefixStats::default(), &confirmed);
    g_state.note_output_error(msg);
    g_state.inc_output_error();
    g_state.data_map_task_complete();
}

/// `PrefixStats`, while `sink` writes formatted buffers sequentially in exact
/// arrival order.
pub(super) async fn run_ndjson_pipeline_with_pool<S, F>(
    ctx: DataMapContext,
    probe_pipe_early: bool,
    make_sink: F,
) where
    S: NdjsonSink,
    F: FnOnce(NdjsonBufPool, usize, core::GlobalState, Arc<std::sync::atomic::AtomicBool>) -> S,
{
    ctx.start();
    info!("Data Map Task — list stdout started");

    let started_at = Instant::now();
    let workers = std::thread::available_parallelism()
        .map_or(1, |n| n.get())
        .clamp(1, 8);
    let pool_cap = workers * 2 + 4;
    let buf_pool: NdjsonBufPool = Arc::new(std::sync::Mutex::new(Vec::with_capacity(pool_cap)));
    let g_state = ctx.g_state.clone();
    let sink_failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut sink = make_sink(
        Arc::clone(&buf_pool),
        pool_cap,
        g_state.clone(),
        Arc::clone(&sink_failed),
    );

    let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<FormattedNdjsonChunk>(workers * 2 + 2);
    let inflight_budget = Arc::new(tokio::sync::Semaphore::new(workers * 2));
    let (worker_txs, worker_handles) = spawn_ndjson_workers(workers, out_tx, &buf_pool);
    let dispatcher = spawn_ndjson_dispatcher(
        ctx.data_map_channel,
        worker_txs,
        g_state.clone(),
        Arc::clone(&inflight_budget),
        probe_pipe_early,
        Arc::clone(&sink_failed),
    );

    let mut queued_stats = ListStreamingStats::default();
    let mut write_failed = false;
    let mut last_heartbeat = Instant::now();
    let mut next_seq = 0u64;
    let mut reorder: std::collections::BTreeMap<u64, FormattedNdjsonChunk> =
        std::collections::BTreeMap::new();

    'outer: while let Some(chunk) = out_rx.recv().await {
        if sink_failed.load(std::sync::atomic::Ordering::Acquire) {
            write_failed = true;
            break 'outer;
        }
        reorder.insert(chunk.seq, chunk);
        while let Some(ready) = reorder.remove(&next_seq) {
            next_seq += 1;
            inflight_budget.add_permits(1);
            let chunk_stats = ready.stats;
            match sink.write_buf(ready.buf, chunk_stats).await {
                Ok(()) => queued_stats.add(&chunk_stats),
                Err(()) => {
                    write_failed = true;
                    break 'outer;
                }
            }
            if sink_failed.load(std::sync::atomic::Ordering::Acquire) {
                write_failed = true;
                break 'outer;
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

    drop(out_rx);
    inflight_budget.close();
    if write_failed || sink_failed.load(std::sync::atomic::Ordering::Acquire) {
        write_failed = true;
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
        let label = sink.label();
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
        abort_ndjson_sink(&g_state, sink, msg).await;
        return;
    }
    if let Some(err) = worker_error {
        g_state.quit();
        abort_ndjson_sink(&g_state, sink, err).await;
        return;
    }
    if !reorder.is_empty() || dispatched_seqs.is_some_and(|sent| next_seq != sent) {
        g_state.quit();
        let msg = format!(
            "NDJSON pipeline exited with missing or buffered chunks (written {next_seq}, dispatched {:?}, buffered {})",
            dispatched_seqs,
            reorder.len()
        );
        abort_ndjson_sink(&g_state, sink, msg).await;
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

pub(super) async fn ingest_list_streaming_batch<W: crate::parquet_output::AsyncByteSink>(
    parquet: &mut crate::parquet_output::AsyncParquetOutput<W>,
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
            push_rfc3339_millis_quoted_cached(out, lms[i], date_cache);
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

/// Write a JSON string literal: SIMD/SWAR fast path for strings without
/// control bytes, `"`, `\`, or `0xE2`, falling back to a cold zero-allocation
/// escaper that also escapes `U+2028` / `U+2029` line terminators for NDJSON
/// consumers (e.g. Python `str.splitlines()`).
#[inline]
fn push_json_str(out: &mut Vec<u8>, s: &str) -> Result<(), serde_json::Error> {
    let bytes = s.as_bytes();
    if crate::utils::json_needs_escape(bytes) {
        push_json_str_escaped(out, bytes);
        return Ok(());
    }
    out.push(b'"');
    out.extend_from_slice(bytes);
    out.push(b'"');
    Ok(())
}

#[cold]
#[inline(never)]
fn push_json_str_escaped(out: &mut Vec<u8>, bytes: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push(b'"');
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        let esc: &[u8] = match b {
            b'"' => b"\\\"",
            b'\\' => b"\\\\",
            0x08 => b"\\b",
            0x0c => b"\\f",
            b'\n' => b"\\n",
            b'\r' => b"\\r",
            b'\t' => b"\\t",
            0x00..=0x1f => {
                if start < i {
                    out.extend_from_slice(&bytes[start..i]);
                }
                let buf = [
                    b'\\',
                    b'u',
                    b'0',
                    b'0',
                    HEX[(b >> 4) as usize],
                    HEX[(b & 0x0f) as usize],
                ];
                out.extend_from_slice(&buf);
                i += 1;
                start = i;
                continue;
            }
            0xe2 if i + 2 < bytes.len()
                && bytes[i + 1] == 0x80
                && matches!(bytes[i + 2], 0xa8 | 0xa9) =>
            {
                if start < i {
                    out.extend_from_slice(&bytes[start..i]);
                }
                out.extend_from_slice(if bytes[i + 2] == 0xa8 {
                    b"\\u2028"
                } else {
                    b"\\u2029"
                });
                i += 3;
                start = i;
                continue;
            }
            _ => {
                i += 1;
                continue;
            }
        };
        if start < i {
            out.extend_from_slice(&bytes[start..i]);
        }
        out.extend_from_slice(esc);
        i += 1;
        start = i;
    }
    if start < bytes.len() {
        out.extend_from_slice(&bytes[start..]);
    }
    out.push(b'"');
}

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
    let digest = crate::utils::encode_md5_hex_32(md5);
    let mut hex = [0u8; 34];
    hex[0] = b'"';
    hex[1..33].copy_from_slice(&digest);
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
pub(super) fn render_text_row_at(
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
        core::LAST_MODIFIED_NULL
    } else {
        batch.last_modified_millis(idx)
    };
    if lm == core::LAST_MODIFIED_NULL {
        out.extend_from_slice(b"null");
    } else {
        push_rfc3339_millis_quoted_cached(out, lm, date_cache);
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

#[cold]
#[inline(never)]
fn update_date_prefix_cache_day(days: i64, cache: &mut DatePrefixCache) {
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

#[inline]
fn write_hms_prefix(rem: usize, cache: &mut DatePrefixCache) {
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
}

#[inline]
fn update_date_prefix_cache_pos(secs: u64, cache: &mut DatePrefixCache) {
    let days = (secs / 86_400) as i64;
    let rem = (secs % 86_400) as usize;
    if days != cache.day {
        update_date_prefix_cache_day(days, cache);
    }
    write_hms_prefix(rem, cache);
    cache.sec_ms = (secs as i64).saturating_mul(1000);
}

#[cold]
#[inline(never)]
fn update_date_prefix_cache_neg(ms: i64, cache: &mut DatePrefixCache) -> usize {
    let secs = ms.div_euclid(1000);
    let frac = ms.rem_euclid(1000) as usize;
    let sec_ms = secs.saturating_mul(1000);
    if sec_ms != cache.sec_ms {
        let days = secs.div_euclid(86_400);
        let rem = secs.rem_euclid(86_400) as usize;
        if days != cache.day {
            update_date_prefix_cache_day(days, cache);
        }
        write_hms_prefix(rem, cache);
        cache.sec_ms = sec_ms;
    }
    frac
}

/// `"YYYY-MM-DDTHH:MM:SS.mmmZ"` (quotes folded in) directly into `out`.
#[inline]
pub(super) fn push_rfc3339_millis_quoted_cached(
    out: &mut Vec<u8>,
    ms: i64,
    cache: &mut DatePrefixCache,
) {
    let frac = if ms >= 0 {
        let delta = ms.wrapping_sub(cache.sec_ms) as u64;
        if delta < 1000 {
            delta as usize
        } else {
            let u = ms as u64;
            update_date_prefix_cache_pos(u / 1000, cache);
            (u % 1000) as usize
        }
    } else {
        update_date_prefix_cache_neg(ms, cache)
    };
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
#[path = "ndjson_tests.rs"]
mod tests;
