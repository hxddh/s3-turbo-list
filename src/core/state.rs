//! Run-level state (`GlobalState`), metrics snapshots, task contexts, and `KeySpaceHints`.

use super::page::ObjectPage;
use super::{
    S3_TASK_CONTEXT_DIR_LEFT, S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE, S3_TASK_CONTEXT_DIR_RIGHT,
    S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE,
};
use crate::config::S3Config;
use crate::stats::HttpStatusCodeTracker;
use crate::trace::S3TraceWriter;
use serde::Serialize;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

// ── GlobalState ────────────────────────────────────────────

const TASK_STATUS_BIT_LEFT: usize = 0x1;
const TASK_STATUS_BIT_RIGHT: usize = 0x2;
const TASK_STATUS_BIT_DATA_MAP: usize = 0x4;
const TASK_STATUS_BIT_MON: usize = 0x8;

struct RunState {
    state: AtomicUsize,
    quit: Arc<AtomicBool>,
    tracker: Arc<HttpStatusCodeTracker>,
    task_next_stream_timeout_count: AtomicUsize,
    /// Segments the run listed (startup partitions and split children).
    segments_started: AtomicUsize,
    s3_client_timeout_count: AtomicUsize,
    s3_client_generic_error_count: AtomicUsize,
    /// Responses the endpoint rejected for rate — `SlowDown`,
    /// `TooManyRequests`, `ThrottlingException`.
    throttled_count: AtomicUsize,
    fatal_error_count: AtomicUsize,
    /// The first listing error that ended the run: typed `ErrorKind` + one-line summary.
    first_fatal_error: Mutex<Option<(crate::error::ErrorKind, String)>>,
    /// The first output failure's description, for the manifest and stderr.
    first_output_error: Mutex<Option<String>>,
    /// Signalled whenever a task completes or the run quits.
    state_notify: tokio::sync::Notify,
    /// Woken (all waiters) when the run is asked to stop.
    quit_notify: Arc<tokio::sync::Notify>,
    output_error_count: AtomicUsize,
    /// What the data map wrote, published when it finalizes.
    data: Mutex<DataSummary>,
    /// A diff merge consumed both sides to the end and wrote its outputs.
    diff_merge_complete: AtomicBool,
    /// A list run flushed and closed all output parts without discarding any.
    list_output_complete: AtomicBool,
}

#[derive(Clone)]
pub struct GlobalState {
    inner: Arc<RunState>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct PrefixMetric {
    pub prefix: String,
    pub objects: usize,
    pub bytes: u64,
}

/// One Parquet part file a run wrote (as a temp file; the app commits it).
#[derive(Debug, Clone, Default, Serialize)]
pub struct OutputPart {
    pub index: usize,
    pub rows: usize,
}

/// Classification counts of a diff.
#[derive(Debug, Clone, Default, Serialize)]
pub struct DiffCounts {
    pub left_only: usize,
    pub right_only: usize,
    pub changed: usize,
    pub equal: usize,
    /// `--compare checksum`: pairs whose ETags differed but whose stored
    /// checksums proved them equal (included in `equal`).
    pub verified_equal: usize,
    /// `--compare checksum`: changed pairs the checksums could not settle
    /// (no comparable checksum, or the HeadObject failed).
    pub unverified: usize,
}

/// How a diff decides that a key present on both sides changed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CompareMode {
    /// Size and ETag (the default).
    #[default]
    Etag,
    /// Size only.
    Size,
    /// Size and ETag, then the stored checksums for pairs whose sizes match
    /// but whose ETags differ (multipart or SSE copies of the same bytes).
    Checksum,
}

/// Compact serializable Space-Saving heavy-hitter sketch entry persisted inside
/// `_checkpoint.wal` so `stats.top_prefixes` stays accurate across `--resume`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PrefixSketchEntry {
    pub prefix: String,
    pub est_objects: usize,
    pub objects: usize,
    pub bytes: u64,
}

/// What the data map saw and wrote.
#[derive(Debug, Clone, Default)]
pub struct DataSummary {
    /// Object rows (folder rows excluded).
    pub objects: usize,
    /// CommonPrefix ("folder") rows of a `--delimiter` listing.
    pub folders: usize,
    /// Sum of object sizes.
    pub bytes: u64,
    /// Rows written to the output (Parquet or NDJSON).
    pub rows_written: usize,
    pub top_prefixes: Vec<PrefixMetric>,
    /// Bounded heavy-hitter sketch snapshot for lossless `--resume` merging.
    pub prefix_sketch: Vec<PrefixSketchEntry>,
    /// Parquet parts written, in index order.
    pub parts: Vec<OutputPart>,
    pub diff: Option<DiffCounts>,
}

#[derive(Debug, Clone, Default)]
pub struct RunMetricsSnapshot {
    pub fatal_errors: usize,
    pub output_errors: usize,
    pub stream_timeouts: usize,
    pub s3_client_timeouts: usize,
    pub throttled_responses: usize,
    pub data: DataSummary,
}

impl GlobalState {
    pub fn new(quit: Arc<AtomicBool>) -> Self {
        Self {
            inner: Arc::new(RunState {
                state: AtomicUsize::new(0),
                quit,
                tracker: Arc::new(HttpStatusCodeTracker::new()),
                task_next_stream_timeout_count: AtomicUsize::new(0),
                segments_started: AtomicUsize::new(0),
                s3_client_timeout_count: AtomicUsize::new(0),
                s3_client_generic_error_count: AtomicUsize::new(0),
                throttled_count: AtomicUsize::new(0),
                fatal_error_count: AtomicUsize::new(0),
                first_fatal_error: Mutex::new(None),
                first_output_error: Mutex::new(None),
                state_notify: tokio::sync::Notify::new(),
                quit_notify: Arc::new(tokio::sync::Notify::new()),
                output_error_count: AtomicUsize::new(0),
                data: Mutex::new(DataSummary::default()),
                diff_merge_complete: AtomicBool::new(false),
                list_output_complete: AtomicBool::new(false),
            }),
        }
    }

    /// Shared quit flag handle (e.g. for `S3Output` to abort in-flight uploads on Ctrl-C).
    pub fn quit_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.inner.quit)
    }

    /// Shared quit notification woken when `quit()` is called.
    pub fn quit_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.inner.quit_notify)
    }

    /// Wait until any task state changes (completion or quit).
    pub async fn state_changed(&self) {
        self.inner.state_notify.notified().await;
    }

    pub fn inc_segments_started(&self) {
        self.inner.segments_started.fetch_add(1, Ordering::Relaxed);
    }
    pub fn segments_started(&self) -> usize {
        self.inner.segments_started.load(Ordering::Relaxed)
    }
    pub fn inc_task_next_stream_timeout(&self) {
        self.inner
            .task_next_stream_timeout_count
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn read_task_next_stream_timeout(&self) -> usize {
        self.inner
            .task_next_stream_timeout_count
            .load(Ordering::Relaxed)
    }
    pub fn inc_s3_client_timeout(&self) {
        self.inner
            .s3_client_timeout_count
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn read_s3_client_timeout(&self) -> usize {
        self.inner.s3_client_timeout_count.load(Ordering::Relaxed)
    }
    pub fn inc_s3_client_generic_error(&self) {
        self.inner
            .s3_client_generic_error_count
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn read_s3_client_generic_error(&self) -> usize {
        self.inner
            .s3_client_generic_error_count
            .load(Ordering::Relaxed)
    }
    pub fn inc_throttled(&self) {
        self.inner.throttled_count.fetch_add(1, Ordering::Relaxed);
    }
    pub fn read_throttled(&self) -> usize {
        self.inner.throttled_count.load(Ordering::Relaxed)
    }

    pub fn inc_fatal_error(&self) {
        self.inner.fatal_error_count.fetch_add(1, Ordering::Relaxed);
    }
    /// Count a fatal listing error with a typed [`crate::error::ErrorKind`]
    /// and keep the first one's description.
    pub fn record_fatal_kind(&self, kind: crate::error::ErrorKind, summary: String) {
        self.inc_fatal_error();
        let mut first = self.inner.first_fatal_error.lock().unwrap();
        if first.is_none() {
            *first = Some((kind, summary));
        }
    }
    /// Log an output failure and keep the first one's description. Does not
    /// count it: callers already decide when a failure is an output error.
    pub fn note_output_error(&self, message: String) {
        log::error!("{}", message);
        let mut first = self.inner.first_output_error.lock().unwrap();
        if first.is_none() {
            *first = Some(message);
        }
    }
    pub fn first_output_error(&self) -> Option<String> {
        self.inner.first_output_error.lock().unwrap().clone()
    }
    pub fn first_fatal_error_kind(&self) -> Option<(crate::error::ErrorKind, String)> {
        self.inner.first_fatal_error.lock().unwrap().clone()
    }
    pub fn read_fatal_error(&self) -> usize {
        self.inner.fatal_error_count.load(Ordering::Relaxed)
    }
    pub fn inc_output_error(&self) {
        self.inner
            .output_error_count
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn read_output_error(&self) -> usize {
        self.inner.output_error_count.load(Ordering::Relaxed)
    }
    /// Publish what the data map saw and wrote.
    pub fn record_data(&self, summary: DataSummary) {
        *self.inner.data.lock().unwrap() = summary;
    }
    pub fn metrics_snapshot(&self) -> RunMetricsSnapshot {
        RunMetricsSnapshot {
            fatal_errors: self.read_fatal_error(),
            output_errors: self.read_output_error(),
            stream_timeouts: self.read_task_next_stream_timeout(),
            throttled_responses: self.read_throttled(),
            s3_client_timeouts: self.read_s3_client_timeout(),
            data: self.inner.data.lock().unwrap().clone(),
        }
    }
    pub fn get_tracker(&self) -> Arc<HttpStatusCodeTracker> {
        Arc::clone(&self.inner.tracker)
    }

    fn start(&self, mask: usize) {
        self.inner.state.fetch_or(mask, Ordering::SeqCst);
    }
    fn complete(&self, mask: usize) {
        self.inner.state.fetch_and(!mask, Ordering::SeqCst);
        self.inner.state_notify.notify_one();
    }
    pub fn is_running(&self, mask: usize) -> bool {
        self.inner.state.load(Ordering::SeqCst) & mask != 0
    }
    /// Ask every task to stop. Safe to call from any thread, including a
    /// signal handler.
    pub fn quit(&self) {
        self.inner.quit.store(true, Ordering::SeqCst);
        self.inner.state_notify.notify_one();
        self.inner.quit_notify.notify_waiters();
    }

    /// Resolves once the run has been asked to stop: an await, not a poll.
    pub async fn quit_signalled(&self) {
        loop {
            let notified = self.inner.quit_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_quit() {
                return;
            }
            notified.await;
        }
    }
    pub fn is_quit(&self) -> bool {
        self.inner.quit.load(Ordering::SeqCst)
    }
    pub fn set_diff_merge_complete(&self) {
        self.inner.diff_merge_complete.store(true, Ordering::SeqCst);
    }
    pub fn diff_merge_complete(&self) -> bool {
        self.inner.diff_merge_complete.load(Ordering::SeqCst)
    }
    pub fn set_list_output_complete(&self) {
        self.inner
            .list_output_complete
            .store(true, Ordering::SeqCst);
    }
    pub fn list_output_complete(&self) -> bool {
        self.inner.list_output_complete.load(Ordering::SeqCst)
    }

    pub fn list_task_start(&self, dir: u8) {
        match dir {
            S3_TASK_CONTEXT_DIR_LEFT | S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE => {
                self.start(TASK_STATUS_BIT_LEFT)
            }
            S3_TASK_CONTEXT_DIR_RIGHT | S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE => {
                self.start(TASK_STATUS_BIT_RIGHT)
            }
            _ => log::error!("list_task_start: unknown dir {}", dir),
        }
    }
    pub fn list_task_complete(&self, dir: u8) {
        match dir {
            S3_TASK_CONTEXT_DIR_LEFT | S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE => {
                self.complete(TASK_STATUS_BIT_LEFT)
            }
            S3_TASK_CONTEXT_DIR_RIGHT | S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE => {
                self.complete(TASK_STATUS_BIT_RIGHT)
            }
            _ => log::error!("list_task_complete: unknown dir {}", dir),
        }
    }
    pub fn all_list_tasks_is_running(&self) -> bool {
        self.is_running(TASK_STATUS_BIT_LEFT | TASK_STATUS_BIT_RIGHT)
    }
    pub fn data_map_task_start(&self) {
        self.start(TASK_STATUS_BIT_DATA_MAP);
    }
    pub fn data_map_task_complete(&self) {
        self.complete(TASK_STATUS_BIT_DATA_MAP);
    }
    pub fn mon_task_start(&self) {
        self.start(TASK_STATUS_BIT_MON);
    }
    pub fn mon_task_complete(&self) {
        self.complete(TASK_STATUS_BIT_MON);
    }
}

/// Build a direct S3 client from shared run state plus per-side overrides.
pub fn build_s3_client(
    shared: &crate::s3::S3Shared,
    bucket: &str,
    region: Option<&str>,
    endpoint: Option<&str>,
    force_path_style: bool,
) -> crate::s3::S3Client {
    crate::s3::S3Client::new(shared, bucket, region, endpoint, force_path_style)
        .expect("validated bucket and endpoint")
}

/// Build a direct S3 client with an explicit S3 Express `CreateSession` permission mode.
pub fn build_s3_client_with_session_mode(
    shared: &crate::s3::S3Shared,
    bucket: &str,
    region: Option<&str>,
    endpoint: Option<&str>,
    force_path_style: bool,
    session_mode: crate::s3::ExpressSessionMode,
) -> crate::s3::S3Client {
    crate::s3::S3Client::new_with_session_mode(
        shared,
        bucket,
        region,
        endpoint,
        force_path_style,
        session_mode,
    )
    .expect("validated bucket and endpoint")
}

// ── S3TaskContext ──────────────────────────────────────────

/// Shared byte budget capping buffered diff side-channel pages across
/// concurrent ranges, with an unconditional green lane for the active
/// `merge_head` (`head_id`) so head-of-line deadlock is structurally impossible.
pub struct SideByteBudget {
    max_bytes: usize,
    pub(super) used_bytes: AtomicUsize,
    head_id: AtomicUsize,
    notify: tokio::sync::Notify,
}

impl SideByteBudget {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            used_bytes: AtomicUsize::new(0),
            head_id: AtomicUsize::new(usize::MAX),
            notify: tokio::sync::Notify::new(),
        }
    }

    /// Update the active `merge_head` range and wake any waiters promoted to head.
    pub fn set_head(&self, head: usize) {
        self.head_id.store(head, Ordering::Release);
        self.notify.notify_waiters();
    }

    pub fn tracker(self: &Arc<Self>, range_id: usize) -> (RangeSideTracker, RangeSideGuard) {
        let held_bytes = Arc::new(AtomicUsize::new(0));
        let tracker = RangeSideTracker {
            budget: Arc::clone(self),
            range_id,
            held_bytes: Arc::clone(&held_bytes),
        };
        let guard = RangeSideGuard {
            budget: Arc::clone(self),
            held_bytes,
        };
        (tracker, guard)
    }

    fn release_raw(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut cur = self.used_bytes.load(Ordering::Acquire);
        while let Err(actual) = self.used_bytes.compare_exchange_weak(
            cur,
            cur.saturating_sub(bytes),
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            cur = actual;
        }
        self.notify.notify_waiters();
    }
}

/// Per-range handle into [`SideByteBudget`] shared by the range's left/right
/// senders and `DiffSideStream` receivers.
#[derive(Clone)]
pub struct RangeSideTracker {
    budget: Arc<SideByteBudget>,
    range_id: usize,
    held_bytes: Arc<AtomicUsize>,
}

impl RangeSideTracker {
    fn try_claim(&self, bytes: usize, force: bool) -> bool {
        if force {
            self.budget.used_bytes.fetch_add(bytes, Ordering::AcqRel);
            self.held_bytes.fetch_add(bytes, Ordering::AcqRel);
            return true;
        }
        let mut cur = self.budget.used_bytes.load(Ordering::Acquire);
        loop {
            if cur.saturating_add(bytes) > self.budget.max_bytes {
                return false;
            }
            match self.budget.used_bytes.compare_exchange_weak(
                cur,
                cur + bytes,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.held_bytes.fetch_add(bytes, Ordering::AcqRel);
                    return true;
                }
                Err(actual) => cur = actual,
            }
        }
    }

    /// Reserve `bytes` in the shared diff side budget. If this range is the
    /// active `merge_head` (or the run is quitting), it passes immediately via
    /// the green lane.
    pub async fn acquire(&self, bytes: usize, quit: &GlobalState, mut on_wait: impl FnMut(bool)) {
        if bytes == 0 || self.budget.max_bytes == 0 {
            return;
        }
        let is_head_or_quit =
            || self.budget.head_id.load(Ordering::Acquire) == self.range_id || quit.is_quit();
        if self.try_claim(bytes, is_head_or_quit()) {
            return;
        }
        on_wait(true);
        loop {
            let notified = self.budget.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.try_claim(bytes, is_head_or_quit()) {
                on_wait(false);
                return;
            }
            tokio::select! {
                _ = notified => {}
                _ = quit.quit_signalled() => {}
            }
        }
    }

    /// Release `bytes` previously acquired for this range (clamped to remaining
    /// `held_bytes` so double-release or guard cleanup can never underflow).
    pub fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut cur = self.held_bytes.load(Ordering::Acquire);
        let actual = loop {
            let sub = cur.min(bytes);
            if sub == 0 {
                break 0;
            }
            match self.held_bytes.compare_exchange_weak(
                cur,
                cur - sub,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break sub,
                Err(next) => cur = next,
            }
        };
        self.budget.release_raw(actual);
    }
}

/// RAII cleanup guard held by a diff range task so any bytes still buffered in
/// side channels or `DiffSideStream` are released on normal exit, error, or abort.
pub struct RangeSideGuard {
    budget: Arc<SideByteBudget>,
    held_bytes: Arc<AtomicUsize>,
}

impl Drop for RangeSideGuard {
    fn drop(&mut self) {
        let rem = self.held_bytes.swap(0, Ordering::AcqRel);
        self.budget.release_raw(rem);
    }
}

/// Live progress of Segment 0's listing cursor, read by concurrent startup
/// discovery to prune already-swept subtrees and avoid over-probing small trees.
#[derive(Default)]
pub struct HeadProgress {
    pages: std::sync::atomic::AtomicU32,
    cursor: Mutex<String>,
}

impl HeadProgress {
    pub fn record(&self, pages: u32, cursor: &str) {
        if !cursor.is_empty() {
            let mut guard = self.cursor.lock().unwrap_or_else(|e| e.into_inner());
            if cursor > guard.as_str() {
                guard.clear();
                guard.push_str(cursor);
            }
        }
        self.pages.store(pages, Ordering::Release);
    }

    pub fn snapshot(&self) -> (u32, String) {
        let pages = self.pages.load(Ordering::Acquire);
        if pages == 0 {
            return (0, String::new());
        }
        let cursor = self
            .cursor
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        (pages, cursor)
    }
}

#[derive(Clone)]
pub struct S3TaskContext {
    pub s3_bucket_name: String,
    pub s3_client: crate::s3::S3Client,
    pub data_map_channel: mpsc::Sender<ObjectPage>,
    pub dir: u8,
    pub g_state: GlobalState,
    // Trace / S3-compat observability
    pub trace_writer: Option<Arc<dyn S3TraceWriter>>,
    pub endpoint_url: String,
    pub region: Option<String>,
    pub addressing_style: String,
    pub delimiter: Option<String>,
    pub max_keys: Option<i32>,
    /// List every version (ListObjectVersions) instead of current objects.
    pub versions: bool,
    /// Stats-only listing (`list` without `-o`): skip parsing metadata fields
    /// unused by summary metrics.
    pub summary_only: bool,
    pub max_attempts: u32,
    /// Seed for the pause between consecutive retries of one segment.
    pub initial_backoff_secs: u64,
    pub operation_timeout_secs: u64,
    /// Filled by the list reactor as it exits: the key ranges left unwritten,
    /// for the checkpoint a graceful interrupt saves.
    pub resume_progress: Arc<Mutex<Option<ResumeProgress>>>,
    /// This side's request window: every page and probe takes a slot.
    pub window: Arc<crate::window::Window>,
    /// True when listing an S3 Express directory bucket via concurrent
    /// `prefix + delimiter="/"` directory-tree traversal.
    pub express_dir_tree: bool,
    /// Optional shared diff side-channel byte budget tracker for this range.
    pub side_budget: Option<RangeSideTracker>,
    /// Optional live Segment-0 progress fed back to concurrent startup discovery.
    pub head_progress: Option<Arc<HeadProgress>>,
}

/// What `S3TaskContext::new` builds a list side's context from.
pub struct TaskContextParams<'a> {
    pub bucket: &'a str,
    pub region: Option<&'a str>,
    pub endpoint: Option<&'a str>,
    pub force_path_style: bool,
    pub shared: &'a crate::s3::S3Shared,
    pub s3_config: &'a S3Config,
    pub data_map_channel: mpsc::Sender<ObjectPage>,
    pub dir: u8,
    pub g_state: GlobalState,
    pub trace_writer: Option<Arc<dyn S3TraceWriter>>,
    pub addressing_style: &'a str,
    pub delimiter: Option<&'a str>,
    pub max_keys: Option<i32>,
    pub versions: bool,
    pub window: Arc<crate::window::Window>,
}

impl S3TaskContext {
    pub async fn try_load_s3_shared(
        s3_config: &S3Config,
        region_hint: Option<&str>,
        no_sign_request: bool,
    ) -> Result<crate::s3::S3Shared, String> {
        crate::s3::S3Shared::try_from_env_with_options(
            std::time::Duration::from_secs(s3_config.connect_timeout_secs),
            region_hint,
            no_sign_request,
        )
        .await
    }

    pub fn new(p: TaskContextParams<'_>) -> Self {
        let s3_client =
            build_s3_client(p.shared, p.bucket, p.region, p.endpoint, p.force_path_style);

        Self {
            s3_bucket_name: p.bucket.to_string(),
            s3_client,
            data_map_channel: p.data_map_channel,
            dir: p.dir,
            g_state: p.g_state,
            trace_writer: p.trace_writer,
            endpoint_url: crate::redact::redact_url(
                p.endpoint.unwrap_or("https://s3.amazonaws.com"),
            ),
            region: p.region.map(str::to_string),
            addressing_style: p.addressing_style.to_string(),
            delimiter: p.delimiter.map(str::to_string),
            max_keys: p.max_keys,
            versions: p.versions,
            summary_only: false,
            max_attempts: p.s3_config.max_attempts.max(1),
            initial_backoff_secs: p.s3_config.initial_backoff_secs,
            operation_timeout_secs: p.s3_config.operation_timeout_secs.max(1),
            resume_progress: Arc::new(Mutex::new(None)),
            window: p.window,
            express_dir_tree: false,
            side_budget: None,
            head_progress: None,
        }
    }

    pub fn get_tracker(&self) -> Arc<HttpStatusCodeTracker> {
        self.g_state.get_tracker()
    }
    pub fn start(&self) {
        self.g_state.list_task_start(self.dir);
    }
    pub fn complete(&self) {
        self.g_state.list_task_complete(self.dir);
    }
    pub fn is_quit(&self) -> bool {
        self.g_state.is_quit()
    }
}

// ── DataMapContext ─────────────────────────────────────────

pub struct DataMapContext {
    pub data_map_channel: mpsc::Receiver<ObjectPage>,
    pub g_state: GlobalState,
}

impl DataMapContext {
    pub fn new(data_map_channel: mpsc::Receiver<ObjectPage>, g_state: GlobalState) -> Self {
        Self {
            data_map_channel,
            g_state,
        }
    }
    pub fn start(&self) {
        self.g_state.data_map_task_start();
    }
    pub fn complete(&self) {
        self.g_state.data_map_task_complete();
    }
    pub fn quit(&self) {
        self.g_state.quit();
    }
    pub fn is_quit(&self) -> bool {
        self.g_state.is_quit()
    }
    pub fn all_list_tasks_is_running(&self) -> bool {
        self.g_state.all_list_tasks_is_running()
    }
}

// ── MonContext ─────────────────────────────────────────────

pub struct MonContext {
    pub g_state: GlobalState,
}

impl MonContext {
    pub fn new(g_state: GlobalState) -> Self {
        Self { g_state }
    }
    pub fn get_tracker(&self) -> Arc<HttpStatusCodeTracker> {
        self.g_state.get_tracker()
    }
    pub fn start(&self) {
        self.g_state.mon_task_start();
    }
    pub fn complete(&self) {
        self.g_state.mon_task_complete();
    }
    pub fn is_quit(&self) -> bool {
        self.g_state.is_quit()
    }
}

// ── KeySpace hints ─────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct KeySpacePair {
    pub index: usize,
    pub start: String,
    pub end: Option<String>,
    /// Optional exact leaf prefix scope (when set, the segment queries S3 with
    /// `prefix = p` so S3 stops with `IsTruncated = false` at zero overshoot).
    pub prefix: Option<String>,
    /// `true` when `end` is exclusive (`k < end`), used when the following
    /// segment is an exact leaf-prefix segment starting inclusively at `end`.
    pub end_exclusive: bool,
}

impl KeySpacePair {
    pub fn new(index: usize, start: String, end: String) -> Self {
        let e = if end.is_empty() { None } else { Some(end) };
        Self {
            index,
            start,
            end: e,
            prefix: None,
            end_exclusive: false,
        }
    }
}

pub struct KeySpaceHints {
    inner: VecDeque<KeySpacePair>,
    inflight: HashMap<usize, KeySpacePair>,
    done: Vec<KeySpacePair>,
}

/// A key range still to be listed: keys after `start_after` (exclusive, `""`
/// for the start of the listing prefix) up to and including `end` (`None`:
/// the end of the listing prefix). When `prefix` is set, the range is scoped
/// to that exact leaf prefix (starting inclusively at the prefix when
/// `start_after` is empty).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ResumeRange {
    pub start_after: String,
    #[serde(default)]
    pub end: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub end_exclusive: bool,
}

/// Unfinished key-space summary published by the reactor at exit.
#[derive(Debug, Clone, Default)]
pub struct ResumeProgress {
    pub remaining: Vec<ResumeRange>,
}

impl KeySpaceHints {
    pub fn new_from(hints: &[String]) -> Self {
        let v = Self::pairs_from_boundaries(hints);
        Self {
            inner: v,
            inflight: HashMap::new(),
            done: Vec::new(),
        }
    }

    /// Segments for exactly the given ranges — a resume from a checkpoint
    /// that recorded the unwritten key space.
    pub fn from_ranges(ranges: &[ResumeRange]) -> Self {
        let inner = ranges
            .iter()
            .enumerate()
            .map(|(index, range)| KeySpacePair {
                index,
                start: range.start_after.clone(),
                end: range.end.clone().filter(|end| !end.is_empty()),
                prefix: range.prefix.clone().filter(|p| !p.is_empty()),
                end_exclusive: range.end_exclusive,
            })
            .collect();
        Self {
            inner,
            inflight: HashMap::new(),
            done: Vec::new(),
        }
    }

    fn pairs_from_boundaries(hints: &[String]) -> VecDeque<KeySpacePair> {
        let mut v = VecDeque::new();
        if hints.is_empty() {
            // No hints → single segment covering everything.
            v.push_back(KeySpacePair::new(0, String::new(), String::new()));
            return v;
        }

        let mut start = String::new();
        for (i, key) in hints.iter().enumerate() {
            v.push_back(KeySpacePair::new(i, start.clone(), key.clone()));
            start = key.clone();
        }
        v.push_back(KeySpacePair::new(hints.len(), start, String::new()));
        v
    }

    pub fn next(&mut self) -> Option<KeySpacePair> {
        if let Some(pair) = self.inner.pop_front() {
            self.inflight.insert(pair.index, pair.clone());
            return Some(pair);
        }
        None
    }

    pub fn finish(&mut self, index: usize) {
        if let Some(pair) = self.inflight.remove(&index) {
            self.done.push(pair);
            return;
        }
        log::warn!("KeySpaceHints::finish: index {} not in inflight", index);
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub fn done_count(&self) -> usize {
        self.done.len()
    }

    /// One past the highest segment index this set holds.  After a resume the
    /// set holds only the unfinished segments, which keep their original
    /// indices, so `done + inflight + queued` can be *below* an index still in
    /// flight — anything minting fresh indices (runtime-split children) must
    /// start here.
    pub fn index_end(&self) -> usize {
        self.inner
            .iter()
            .map(|p| p.index)
            .chain(self.inflight.keys().copied())
            .chain(self.done.iter().map(|p| p.index))
            .max()
            .map_or(0, |max| max + 1)
    }

    /// Iterate over all not-yet-started hint ranges in queue order.
    pub fn iter_remaining(&self) -> impl Iterator<Item = &KeySpacePair> {
        self.inner.iter()
    }
}
