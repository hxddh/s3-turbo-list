//! Where Parquet parts go: a local dataset directory, or an S3 prefix
//! (`-o s3://bucket/prefix/`).
//!
//! An S3 part streams into a multipart upload while it is written, so the
//! run never holds more than a few upload parts per writer in memory and
//! needs no local disk. Nothing becomes visible until the run commits: the
//! commit completes every upload (and takes back what it completed if a
//! later one fails), a failed or interrupted run aborts them all.

use crate::core::OutputPart;
use crate::error::ErrorKind;
use crate::parquet_output::AsyncByteSink;
use crate::s3::{CompletedPart, ListObjectsV2Request, S3Client, S3Error};
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::sync::{Notify, Semaphore};
use tokio::task::JoinSet;

/// Upload parts in flight per writer.
const UPLOADS_IN_FLIGHT: usize = 8;
/// Maximum upload parts in flight across all writers of one `S3Output`
/// (16 × 16 MiB = 256 MiB max in-flight buffers, matching the local writer
/// pool budget instead of scaling to 32 × 4 × 16 MiB = 2+ GiB).
const MAX_TOTAL_UPLOADS_IN_FLIGHT: usize = 16;
/// Concurrent control-plane requests during `commit`, `abort_all` and `unpublish`.
const CONTROL_CONCURRENCY: usize = 16;
/// Upper bound on aborting incomplete multipart uploads during rollback/shutdown.
const ABORT_ALL_DEADLINE: Duration = Duration::from_secs(10);
/// Cap total RAM held across deferred 1-RTT `PutObject` small parts; parts
/// completed after this budget is full stream via multipart upload instead.
const MAX_SMALL_UPLOAD_BUFFER_BYTES: usize = 128 * 1024 * 1024;
/// Maximum `IoSlice` entries passed to a single `write_vectored` syscall
/// (stays well below macOS/POSIX `IOV_MAX` = 1024 and avoids large stack arrays).
const LOCAL_WRITE_MAX_IOV: usize = 64;

fn write_all_vectored(file: &mut std::fs::File, chunks: &[Bytes]) -> std::io::Result<()> {
    use std::io::{IoSlice, Write};
    let mut idx = 0usize;
    let mut off = 0usize;
    let mut slices: Vec<IoSlice<'_>> = Vec::with_capacity(chunks.len().min(LOCAL_WRITE_MAX_IOV));
    while idx < chunks.len() {
        slices.clear();
        if off < chunks[idx].len() {
            slices.push(IoSlice::new(&chunks[idx][off..]));
        }
        let mut scan = idx + 1;
        while scan < chunks.len() && slices.len() < LOCAL_WRITE_MAX_IOV {
            if !chunks[scan].is_empty() {
                slices.push(IoSlice::new(&chunks[scan]));
            }
            scan += 1;
        }
        if slices.is_empty() {
            idx += 1;
            off = 0;
            continue;
        }
        match file.write_vectored(&slices) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "failed to write whole row group",
                ));
            }
            Ok(mut n) => {
                while idx < chunks.len() && n > 0 {
                    let rem = chunks[idx].len() - off;
                    if n >= rem {
                        n -= rem;
                        idx += 1;
                        off = 0;
                    } else {
                        off += n;
                        n = 0;
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Direct local file writer: `ParallelRowGroups` already flushes whole
/// compressed row groups as `Bytes`, so writing directly with `IOV_MAX`-safe
/// `write_vectored` on `spawn_blocking` overlaps page-cache writes with Zstd
/// encoding and frees compressed `Bytes` immediately without extra buffering.
struct DirectLocalFileWriter {
    file: Option<std::fs::File>,
}

impl DirectLocalFileWriter {
    fn new(file: std::fs::File) -> Self {
        Self { file: Some(file) }
    }
}

impl AsyncByteSink for DirectLocalFileWriter {
    fn write(&mut self, bs: Bytes) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            use std::io::Write;
            if bs.is_empty() {
                return Ok(());
            }
            let mut file = self
                .file
                .take()
                .ok_or_else(|| "local file writer already closed".to_string())?;
            let (file, res) = tokio::task::spawn_blocking(move || {
                let res = file.write_all(&bs);
                (file, res)
            })
            .await
            .map_err(|e| format!("local file write task failed: {e}"))?;
            self.file = Some(file);
            res.map_err(|e| e.to_string())
        })
    }

    fn write_chunks(&mut self, chunks: Vec<Bytes>) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            if chunks.is_empty() {
                return Ok(());
            }
            let mut file = self
                .file
                .take()
                .ok_or_else(|| "local file writer already closed".to_string())?;
            let (file, res) = tokio::task::spawn_blocking(move || {
                let res = write_all_vectored(&mut file, &chunks);
                (file, res)
            })
            .await
            .map_err(|e| format!("local file write task failed: {e}"))?;
            self.file = Some(file);
            res.map_err(|e| e.to_string())
        })
    }

    fn complete(&mut self) -> BoxFuture<'_, Result<(), String>> {
        // `std::fs::File::flush()` is a no-op; dropping the handle closes the fd cleanly.
        self.file.take();
        Box::pin(std::future::ready(Ok(())))
    }
}

/// A part writer, local or S3.
pub type PartWriter = Box<dyn AsyncByteSink>;

/// The destination of a run's Parquet parts.
#[derive(Clone)]
pub enum PartSink {
    /// Hidden temp files in a dataset directory (`._part-<run_tag>-NNNNN.parquet.tmp`).
    Dir { dir: PathBuf, run_tag: String },
    /// Multipart uploads or single-shot PutObjects under an S3 prefix.
    S3(Arc<S3Output>),
}

impl PartSink {
    /// Start writing part `index`.
    pub async fn open(&self, index: usize) -> Result<PartWriter, String> {
        match self {
            PartSink::Dir { dir, run_tag } => {
                let path = crate::checkpoint::tmp_part_path(dir, run_tag, index);
                let p = path.clone();
                let file = tokio::task::spawn_blocking(move || std::fs::File::create(&p))
                    .await
                    .map_err(|e| format!("cannot create output file {}: {}", path.display(), e))?
                    .map_err(|e| format!("cannot create output file {}: {}", path.display(), e))?;
                Ok(Box::new(DirectLocalFileWriter::new(file)))
            }
            PartSink::S3(out) => Ok(Box::new(out.open(index))),
        }
    }

    /// Where part `index` is written, for messages.
    pub fn describe(&self, index: usize) -> String {
        match self {
            PartSink::Dir { dir, run_tag } => crate::checkpoint::tmp_part_path(dir, run_tag, index)
                .display()
                .to_string(),
            PartSink::S3(out) => out.url(&out.part_key(index)),
        }
    }

    /// Discard part `index` of a run that will not commit it.
    pub async fn discard(&self, index: usize) {
        match self {
            PartSink::Dir { dir, run_tag } => {
                let path = crate::checkpoint::tmp_part_path(dir, run_tag, index);
                let _ = tokio::task::spawn_blocking(move || std::fs::remove_file(path)).await;
            }
            PartSink::S3(out) => out.abort(index).await,
        }
    }

    pub fn s3(&self) -> Option<&Arc<S3Output>> {
        match self {
            PartSink::S3(out) => Some(out),
            PartSink::Dir { .. } => None,
        }
    }
}

/// One uncommitted part file: either a buffered small object committed via
/// 1-RTT `PutObject` or an active multipart upload committed via
/// `CompleteMultipartUpload`.
enum Upload {
    Small {
        key: String,
        body: Bytes,
        sha256: String,
    },
    Multipart {
        key: String,
        upload_id: String,
        parts: Vec<CompletedPart>,
        bytes: u64,
    },
}

impl Upload {
    fn key(&self) -> &str {
        match self {
            Upload::Small { key, .. } | Upload::Multipart { key, .. } => key,
        }
    }
}

/// A committed part object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedObject {
    pub url: String,
    pub rows: usize,
    pub bytes: u64,
}

/// Default rows per Parquet part object when writing to `-o s3://` so huge
/// datasets rotate cleanly across `part-00000.parquet`, `part-00001.parquet`, …
/// without ever hitting S3's 10,000-part single-object multipart limit.
pub const DEFAULT_S3_ROTATE_ROWS: usize = 10_000_000;

/// Read optional `S3TL_S3_PART_ROWS` override (primarily for tests), defaulting
/// to [`DEFAULT_S3_ROTATE_ROWS`].
pub fn s3_part_rows_from_env() -> usize {
    std::env::var("S3TL_S3_PART_ROWS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_S3_ROTATE_ROWS)
}

/// Outcome of rolling back committed S3 output objects via `DeleteObject`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UnpublishReport {
    pub attempted: usize,
    pub failed: Vec<String>,
    pub timed_out: bool,
    pub unconfirmed: usize,
}

impl UnpublishReport {
    pub fn is_clean(&self) -> bool {
        self.failed.is_empty() && !self.timed_out && self.unconfirmed == 0
    }

    pub fn remaining_count(&self) -> usize {
        self.failed.len().saturating_add(self.unconfirmed)
    }

    /// Format a clear, honest operator warning when rollback left objects behind.
    pub fn warning_message(&self, root_url: &str) -> Option<String> {
        if self.is_clean() {
            return None;
        }
        let rem = self.remaining_count();
        if self.timed_out {
            Some(format!(
                "S3 rollback timed out while removing {} object(s) under {} ({} confirmed failed, {} unconfirmed); clean up leftover objects before rerunning",
                self.attempted,
                root_url,
                self.failed.len(),
                self.unconfirmed,
            ))
        } else {
            Some(format!(
                "S3 rollback failed to remove {} of {} object(s) under {} ({}); check s3:DeleteObject permissions and clean up leftover objects before rerunning",
                rem,
                self.attempted,
                root_url,
                self.failed
                    .iter()
                    .take(3)
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", "),
            ))
        }
    }
}

/// Failure during S3 dataset part commit along with honest rollback status.
#[derive(Debug, Clone)]
pub struct S3CommitError {
    pub message: String,
    pub unpublish: UnpublishReport,
}

/// Typed failure writing `_manifest.json` with conditional `If-None-Match: *`.
#[derive(Debug, Clone)]
pub enum PutResultError {
    /// Another writer already created `_manifest.json` (`412`/`409` on a clean
    /// conditional PUT). Never mask via `HEAD` and never delete it.
    Conflict(String),
    /// Write failed after a timeout, transport drop, or retry where the server
    /// may have stored our `_manifest.json`.
    Ambiguous(String),
    /// Clean non-ambiguous rejection (e.g. `403 AccessDenied`, `400`).
    Failed(String),
}

/// Typed failure persisting `<prefix>_checkpoint` to S3.
#[derive(Debug, Clone)]
pub enum PutCheckpointError {
    /// Confirmed that this checkpoint write did NOT take effect (clean `412`/`409`
    /// concurrent conflict, `403`, or post-ambiguous `GET` proved S3 holds `404`
    /// or a checkpoint not referencing our newly committed part). Safe to delete
    /// newly committed uncommitted parts.
    NotPersisted(String),
    /// Ambiguous write failure where post-failure `GET _checkpoint` also failed,
    /// timed out, or revealed our part is already referenced by S3's checkpoint.
    /// Callers MUST NOT blindly delete newly committed part(s).
    Indeterminate(String),
}

impl PutCheckpointError {
    pub fn into_message(self) -> String {
        match self {
            Self::NotPersisted(m) | Self::Indeterminate(m) => m,
        }
    }
}

/// Optimistic CAS progression state for `<prefix>_checkpoint`.
#[derive(Debug, Clone, PartialEq, Eq)]
enum CheckpointCas {
    /// No `_checkpoint` existed when this process opened the prefix: first write
    /// uses `If-None-Match: *`.
    Absent,
    /// Known current `_checkpoint` strong ETag: next write uses `If-Match: <etag>`.
    Etag(String),
    /// Endpoint returned `501 NotImplemented`, omitted `ETag`, or returned a weak
    /// `W/"..."` ETag (RFC 9110 §8.8.3.2 forbids strong `If-Match` against weak
    /// validators): fall back to plain PUT.
    Unconditional,
}

/// Convert an HTTP `ETag` response header into a [`CheckpointCas`] state.
/// Weak ETags (`W/` or `w/`, per RFC 9110 §8.8.3.2) and empty values fall back
/// to [`CheckpointCas::Unconditional`] so `If-Match` never spuriously 412s.
fn checkpoint_cas_from_etag(etag: Option<String>) -> CheckpointCas {
    match etag.and_then(|raw| {
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.starts_with("W/") || trimmed.starts_with("w/") {
            None
        } else {
            Some(trimmed.to_string())
        }
    }) {
        Some(strong) => CheckpointCas::Etag(strong),
        None => CheckpointCas::Unconditional,
    }
}

fn output_call_was_ambiguous(err: &OutputCallError) -> bool {
    match err {
        OutputCallError::TimedOut | OutputCallError::Interrupted { attempted: true } => true,
        OutputCallError::Interrupted { attempted: false } => false,
        OutputCallError::S3 { ever_ambiguous, .. } => *ever_ambiguous,
    }
}

struct ActiveUploadGuard {
    count: Arc<AtomicUsize>,
    done: Arc<Notify>,
}

impl ActiveUploadGuard {
    fn acquire(out: &S3Output) -> Self {
        out.active_uploads.fetch_add(1, Ordering::AcqRel);
        Self {
            count: Arc::clone(&out.active_uploads),
            done: Arc::clone(&out.active_uploads_done),
        }
    }
}

impl Drop for ActiveUploadGuard {
    fn drop(&mut self) {
        if self.count.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.done.notify_waiters();
        }
    }
}

/// The S3 prefix a run writes its dataset to.
pub struct S3Output {
    client: S3Client,
    bucket: String,
    /// Ends in `/` unless empty.
    prefix: String,
    /// 8-hex-char attempt tag isolating THIS execution's new
    /// `part-<attempt_tag>-NNNNN.parquet` objects from concurrent writers and
    /// earlier resumed attempts targeting the same prefix.
    run_tag: std::sync::RwLock<String>,
    /// Optimistic CAS state for `<prefix>_checkpoint` updates.
    checkpoint_cas: Mutex<CheckpointCas>,
    timeout: Duration,
    /// Timeout for uploading one multipart body (scaled above the metadata
    /// request timeout because a 16 MiB upload takes longer than a small GET).
    upload_timeout: Duration,
    /// Retry attempts per S3 output request.
    max_attempts: u32,
    /// Backoff seed in seconds (0 in fast mock tests).
    initial_backoff_secs: u64,
    /// Size of each upload part but the last (S3 needs at least 5 MiB;
    /// `OutputConfig::upload_part_bytes`).
    part_bytes: usize,
    /// Global cap on concurrent UploadPart calls across all writers.
    upload_slots: Arc<Semaphore>,
    /// Optional run-level quit signal so Ctrl-C cancels in-flight uploads and
    /// retry sleeps immediately without polling timers.
    quit: OnceLock<(Arc<AtomicBool>, Arc<Notify>)>,
    /// Set once `finish()` decides to commit a completed run (`failure.is_none()`),
    /// so a late Ctrl-C after listing finished or normal shutdown never aborts commit.
    committing: AtomicBool,
    /// Set once any S3 HTTP response (`Ok` or `S3Error::Service`) is observed
    /// from the output endpoint so unreachable endpoints fail fast on attempt 1.
    endpoint_answered: AtomicBool,
    /// Uploads by part index: opened, then filled in when the part is done.
    uploads: Mutex<BTreeMap<usize, Upload>>,
    /// Total bytes currently buffered in `Upload::Small` entries awaiting commit.
    small_buffered_bytes: AtomicUsize,
    /// Live spawned `UploadPart` tasks across all part writers; awaited briefly
    /// before issuing `AbortMultipartUpload` so aborts do not race in-flight parts.
    active_uploads: Arc<AtomicUsize>,
    active_uploads_done: Arc<Notify>,
}

/// Retryability of a failed S3 output call: `(retryable, throttled)`.
fn output_error_retryable(err: &S3Error, endpoint_answered: bool) -> (bool, bool) {
    let kind = err.classify(endpoint_answered);
    let throttled = match err {
        S3Error::Service { status, code, .. } => {
            kind.is_throttle() || crate::error::is_throttle_response(code.as_deref(), Some(*status))
        }
        _ => kind.is_throttle(),
    };
    (kind.is_retryable(), throttled)
}

/// Explicit cancellation policy for retried S3 output calls.
#[derive(Clone, Copy)]
struct RetryPolicy<'a> {
    /// Whether the run-level `quit` signal may cancel an in-flight call or backoff sleep.
    cancel_on_quit: bool,
    /// Optional sibling-commit abort signal (checked before each attempt and during
    /// backoff sleeps, NEVER mid-flight on an already-transmitted commit request).
    abort: Option<&'a (AtomicBool, tokio::sync::Notify)>,
}

/// Whether an `S3Error` from `PutObject` or `CompleteMultipartUpload` leaves
/// the server-side commit state ambiguous (so rollback MUST unpublish).
fn commit_error_may_have_committed(err: &S3Error, retried: bool) -> bool {
    match err {
        S3Error::Timeout(_)
        | S3Error::Transport(_)
        | S3Error::XmlParse(_)
        | S3Error::MalformedResponse(_) => true,
        S3Error::Service { code, status, .. } => {
            // If an earlier attempt timed out or lost its response right after
            // S3 assembled the object, a retry returns 404 NoSuchUpload.
            retried && (code.as_deref() == Some("NoSuchUpload") || *status == 404)
        }
        S3Error::MissingCredentials(_)
        | S3Error::Credentials(_)
        | S3Error::CredentialsTransient(_)
        | S3Error::ProxyConfig(_)
        | S3Error::TlsHostnameMismatch(_)
        | S3Error::Tls(_)
        | S3Error::InvalidRequest(_)
        | S3Error::UnsupportedResponse(_)
        | S3Error::DnsNotFound(_)
        | S3Error::Connect(_) => false,
    }
}

/// Outcome of one retried S3 output call.
#[derive(Debug)]
enum OutputCallError {
    S3 {
        err: S3Error,
        attempts: u32,
        /// `true` if any attempt (not just the final one) had an ambiguous
        /// outcome (`TimedOut`, `Timeout`, `Transport`, `XmlParse`, or `5xx`),
        /// meaning S3 may have committed the object server-side.
        ever_ambiguous: bool,
    },
    TimedOut,
    Interrupted {
        /// `true` if at least one request attempt had been sent before abort.
        attempted: bool,
    },
}

impl S3Output {
    pub fn new_with_retry(
        client: S3Client,
        bucket: &str,
        prefix: &str,
        timeout_secs: u64,
        part_bytes: usize,
        max_attempts: u32,
        initial_backoff_secs: u64,
    ) -> Arc<Self> {
        let prefix = if prefix.is_empty() || prefix.ends_with('/') {
            prefix.to_string()
        } else {
            format!("{}/", prefix)
        };
        let timeout = Duration::from_secs(timeout_secs.max(1));
        let upload_timeout = timeout
            .saturating_mul(6)
            .min(Duration::from_secs(120))
            .max(timeout);
        Arc::new(Self {
            client,
            bucket: bucket.to_string(),
            prefix,
            run_tag: std::sync::RwLock::new(crate::checkpoint::generate_run_tag()),
            checkpoint_cas: Mutex::new(CheckpointCas::Absent),
            timeout,
            upload_timeout,
            max_attempts: max_attempts.max(1),
            initial_backoff_secs,
            part_bytes: part_bytes.max(1),
            upload_slots: Arc::new(Semaphore::new(MAX_TOTAL_UPLOADS_IN_FLIGHT)),
            quit: OnceLock::new(),
            committing: AtomicBool::new(false),
            endpoint_answered: AtomicBool::new(false),
            uploads: Mutex::new(BTreeMap::new()),
            small_buffered_bytes: AtomicUsize::new(0),
            active_uploads: Arc::new(AtomicUsize::new(0)),
            active_uploads_done: Arc::new(Notify::new()),
        })
    }

    /// Set this process's unique attempt tag for newly written parts.
    pub fn set_run_tag(&self, tag: String) {
        *self.run_tag.write().unwrap() = tag;
    }

    /// Seed the `_checkpoint` CAS ETag after loading an existing checkpoint on `--resume`.
    pub fn set_checkpoint_etag(&self, etag: Option<String>) {
        *self.checkpoint_cas.lock().unwrap() = checkpoint_cas_from_etag(etag);
    }

    #[inline]
    fn has_answered(&self) -> bool {
        self.endpoint_answered.load(Ordering::Acquire)
    }

    #[inline]
    fn mark_answered(&self) {
        self.endpoint_answered.store(true, Ordering::Release);
    }

    async fn wait_active_uploads_drained(&self) {
        const DRAIN_TIMEOUT: Duration = Duration::from_secs(3);
        let drain = async {
            loop {
                let notified = self.active_uploads_done.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.active_uploads.load(Ordering::Acquire) == 0 {
                    return;
                }
                notified.await;
            }
        };
        let _ = tokio::time::timeout(DRAIN_TIMEOUT, drain).await;
    }

    fn try_reserve_small_buffer(&self, bytes: usize) -> bool {
        if bytes == 0 {
            return true;
        }
        let mut cur = self.small_buffered_bytes.load(Ordering::Acquire);
        loop {
            let Some(next) = cur.checked_add(bytes) else {
                return false;
            };
            if next > MAX_SMALL_UPLOAD_BUFFER_BYTES {
                return false;
            }
            match self.small_buffered_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }

    fn release_small_buffer(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut cur = self.small_buffered_bytes.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(bytes);
            match self.small_buffered_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Attach the run's global quit flag + notifier so active uploads and retry
    /// sleeps wake immediately on `Ctrl-C` / fatal listing errors.
    pub fn set_quit_signal(&self, quit: Arc<AtomicBool>, notify: Arc<Notify>) {
        let _ = self.quit.set((quit, notify));
    }

    /// Enter the final commit phase after listing succeeded cleanly, disarming
    /// `quit` cancellation for `commit()` and `put_result()`.
    pub fn enter_commit(&self) {
        self.committing.store(true, Ordering::Release);
    }

    fn is_quit(&self) -> bool {
        !self.committing.load(Ordering::Acquire)
            && self
                .quit
                .get()
                .is_some_and(|(f, _)| f.load(Ordering::Acquire))
    }

    async fn wait_quit(&self) {
        if self.committing.load(Ordering::Acquire) {
            return std::future::pending().await;
        }
        let Some((flag, notify)) = self.quit.get() else {
            return std::future::pending().await;
        };
        loop {
            let notified = notify.notified();
            tokio::pin!(notified);
            // Register in the waiter queue BEFORE reading `committing`/`flag` so
            // a concurrent `notify_waiters()` can never slip between check & await.
            notified.as_mut().enable();
            if self.committing.load(Ordering::Acquire) {
                return std::future::pending().await;
            }
            if flag.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }

    async fn retry_call<T, F, Fut>(&self, timeout: Duration, make: F) -> Result<T, OutputCallError>
    where
        T: Send,
        F: FnMut() -> Fut + Send,
        Fut: std::future::Future<Output = Result<T, S3Error>> + Send,
    {
        self.retry_call_inner(
            timeout,
            RetryPolicy {
                cancel_on_quit: true,
                abort: None,
            },
            make,
        )
        .await
    }

    async fn retry_call_with_abort<T, F, Fut>(
        &self,
        timeout: Duration,
        abort: &(AtomicBool, tokio::sync::Notify),
        make: F,
    ) -> Result<T, OutputCallError>
    where
        T: Send,
        F: FnMut() -> Fut + Send,
        Fut: std::future::Future<Output = Result<T, S3Error>> + Send,
    {
        // Commit calls must NEVER cancel an already-transmitted PutObject /
        // CompleteMultipartUpload on quit; sibling `abort` is checked before
        // each attempt and during backoff sleeps only.
        self.retry_call_inner(
            timeout,
            RetryPolicy {
                cancel_on_quit: false,
                abort: Some(abort),
            },
            make,
        )
        .await
    }

    /// Non-cancellable retry loop used for rollback/cleanup calls (`abort_upload`,
    /// `delete`) that must still attempt cleanup after `quit` is set.
    async fn retry_cleanup_call<T, F, Fut>(
        &self,
        timeout: Duration,
        make: F,
    ) -> Result<T, OutputCallError>
    where
        T: Send,
        F: FnMut() -> Fut + Send,
        Fut: std::future::Future<Output = Result<T, S3Error>> + Send,
    {
        self.retry_call_inner(
            timeout,
            RetryPolicy {
                cancel_on_quit: false,
                abort: None,
            },
            make,
        )
        .await
    }

    async fn retry_call_inner<T, F, Fut>(
        &self,
        timeout: Duration,
        policy: RetryPolicy<'_>,
        mut make: F,
    ) -> Result<T, OutputCallError>
    where
        T: Send,
        F: FnMut() -> Fut + Send,
        Fut: std::future::Future<Output = Result<T, S3Error>> + Send,
    {
        let slot = std::sync::Mutex::new(None);
        let slot_ref = &slot;
        let mut erased = || -> BoxFuture<'_, Result<(), S3Error>> {
            let fut = make();
            Box::pin(async move {
                let val = fut.await?;
                *slot_ref.lock().unwrap() = Some(val);
                Ok(())
            })
        };
        self.retry_call_unit(timeout, policy, &mut erased).await?;
        Ok(slot
            .into_inner()
            .unwrap()
            .expect("retry_call_unit Ok implies value stored"))
    }

    /// Non-generic retry/timeout/abort state machine shared across all S3
    /// output RPCs (collapses 7 monomorphizations into one).
    async fn retry_call_unit<'a>(
        &self,
        timeout: Duration,
        policy: RetryPolicy<'a>,
        make: &mut (dyn FnMut() -> BoxFuture<'a, Result<(), S3Error>> + Send + 'a),
    ) -> Result<(), OutputCallError> {
        let mut attempt: u32 = 0;
        let mut ever_ambiguous = false;
        let is_aborted = || {
            (policy.cancel_on_quit && self.is_quit())
                || policy
                    .abort
                    .is_some_and(|(flag, _)| flag.load(Ordering::Acquire))
        };
        let wait_abort = async {
            if let Some((flag, notify)) = policy.abort {
                loop {
                    let notified = notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if flag.load(Ordering::Acquire) {
                        return;
                    }
                    notified.await;
                    if flag.load(Ordering::Acquire) {
                        return;
                    }
                }
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::pin!(wait_abort);
        loop {
            if is_aborted() {
                return Err(OutputCallError::Interrupted {
                    attempted: attempt > 0,
                });
            }
            attempt += 1;
            // Only upload calls (`cancel_on_quit == true`) cancel in-flight I/O
            // on quit. Commit calls (`cancel_on_quit == false`, `abort.is_some()`)
            // check `is_aborted()` before each attempt and during backoff sleeps
            // so an already-transmitted `CompleteMultipartUpload` / `PutObject`
            // finishes before rollback issues `DeleteObject`.
            let call_res = if policy.cancel_on_quit {
                tokio::select! {
                    biased;
                    _ = self.wait_quit() => return Err(OutputCallError::Interrupted { attempted: true }),
                    res = tokio::time::timeout(timeout, make()) => res,
                }
            } else {
                tokio::time::timeout(timeout, make()).await
            };
            let (retryable, throttled, err) = match call_res {
                Ok(Ok(())) => {
                    self.mark_answered();
                    return Ok(());
                }
                Ok(Err(e)) => {
                    if matches!(e, S3Error::Service { .. }) {
                        self.mark_answered();
                    }
                    if commit_error_may_have_committed(&e, attempt > 1)
                        || matches!(e, S3Error::Service { status, .. } if status >= 500 && status != 501)
                    {
                        ever_ambiguous = true;
                    }
                    let (r, t) = output_error_retryable(&e, self.has_answered());
                    (
                        r,
                        t,
                        OutputCallError::S3 {
                            err: e,
                            attempts: attempt,
                            ever_ambiguous,
                        },
                    )
                }
                Err(_) => {
                    ever_ambiguous = true;
                    (true, false, OutputCallError::TimedOut)
                }
            };
            if !retryable || attempt >= self.max_attempts {
                return Err(err);
            }
            if is_aborted() {
                return Err(OutputCallError::Interrupted { attempted: true });
            }
            let delay = if throttled {
                crate::window::throttle_backoff(self.initial_backoff_secs, attempt)
            } else {
                crate::window::retry_backoff(self.initial_backoff_secs, attempt)
            };
            if !delay.is_zero() {
                if policy.cancel_on_quit || policy.abort.is_some() {
                    tokio::select! {
                        biased;
                        _ = self.wait_quit(), if policy.cancel_on_quit => {
                            return Err(OutputCallError::Interrupted { attempted: true });
                        }
                        _ = &mut wait_abort, if policy.abort.is_some() => {
                            return Err(OutputCallError::Interrupted { attempted: true });
                        }
                        _ = tokio::time::sleep(delay) => {}
                    }
                } else {
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }

    /// `s3://bucket/prefix/` of the dataset.
    pub fn root_url(&self) -> String {
        format!("s3://{}/{}", self.bucket, self.prefix)
    }

    fn url(&self, key: &str) -> String {
        format!("s3://{}/{}", self.bucket, key)
    }

    pub fn part_name(&self, index: usize) -> String {
        let tag = self.run_tag.read().unwrap();
        crate::checkpoint::part_file_name(&tag, index)
    }

    pub fn part_key(&self, index: usize) -> String {
        format!("{}{}", self.prefix, self.part_name(index))
    }

    pub fn manifest_key(&self) -> String {
        format!("{}{}", self.prefix, crate::checkpoint::MANIFEST_FILE)
    }

    pub fn checkpoint_key(&self) -> String {
        format!("{}{}", self.prefix, crate::checkpoint::CHECKPOINT_FILE)
    }

    pub fn url_for_name(&self, name: &str) -> String {
        format!("s3://{}/{}{}", self.bucket, self.prefix, name)
    }

    /// List up to `max_keys` object keys under the output prefix.
    /// Fails closed on errors so callers distinguish `403 AccessDenied` from empty prefixes.
    pub async fn list_sample_keys(
        &self,
        max_keys: i32,
    ) -> Result<Vec<String>, (ErrorKind, String)> {
        let out = self
            .retry_call(self.timeout, || async {
                let req = ListObjectsV2Request {
                    prefix: &self.prefix,
                    max_keys: Some(max_keys),
                    ..Default::default()
                };
                self.client.list_objects_v2(&req).await
            })
            .await
            .map_err(|err| match err {
                OutputCallError::Interrupted { .. } => (
                    ErrorKind::Unknown,
                    format!("listing the output {} interrupted", self.root_url()),
                ),
                OutputCallError::TimedOut => (
                    ErrorKind::ClientConnectionTimeout,
                    format!("listing the output {} timed out", self.root_url()),
                ),
                OutputCallError::S3 { err, .. } => {
                    let message = format!("cannot list the output {}: {}", self.root_url(), err);
                    let kind = err.classify(self.has_answered());
                    (kind, message)
                }
            })?;
        let mut keys = Vec::with_capacity(out.page.objects.len());
        for i in 0..out.page.objects.len() {
            keys.push(out.page.objects.key(i).to_string());
        }
        Ok(keys)
    }

    /// Strict `HeadObject` existence check returning `Err` on non-404 failures (Fail-Closed).
    pub async fn head_control_object(&self, name: &str) -> Result<bool, (ErrorKind, String)> {
        let key = format!("{}{}", self.prefix, name);
        self.retry_call(self.timeout, || self.client.head_object_exists(&key))
            .await
            .map_err(|err| match err {
                OutputCallError::Interrupted { .. } => (
                    ErrorKind::Unknown,
                    format!("checking {} interrupted", self.url(&key)),
                ),
                OutputCallError::TimedOut => (
                    ErrorKind::ClientConnectionTimeout,
                    format!("checking {} timed out", self.url(&key)),
                ),
                OutputCallError::S3 { err, .. } => {
                    let kind = err.classify(self.has_answered());
                    (kind, format!("cannot check {}: {}", self.url(&key), err))
                }
            })
    }

    /// Fetch a small control object (`_manifest.json` or `_checkpoint`), returning `Ok(None)` on 404.
    pub async fn get_control_object(
        &self,
        name: &str,
        max_bytes: usize,
    ) -> Result<Option<Bytes>, (ErrorKind, String)> {
        Ok(self
            .get_control_object_with_etag(name, max_bytes)
            .await?
            .map(|(bytes, _)| bytes))
    }

    /// Fetch a small control object along with its response `ETag` header.
    pub async fn get_control_object_with_etag(
        &self,
        name: &str,
        max_bytes: usize,
    ) -> Result<Option<(Bytes, Option<String>)>, (ErrorKind, String)> {
        let key = format!("{}{}", self.prefix, name);
        self.retry_call(self.timeout, || {
            self.client.get_object_bytes_with_etag(&key, max_bytes)
        })
        .await
        .map_err(|err| match err {
            OutputCallError::Interrupted { .. } => (
                ErrorKind::Unknown,
                format!("reading {} interrupted", self.url(&key)),
            ),
            OutputCallError::TimedOut => (
                ErrorKind::ClientConnectionTimeout,
                format!("reading {} timed out", self.url(&key)),
            ),
            OutputCallError::S3 { err, .. } => {
                let kind = err.classify(self.has_answered());
                (kind, format!("cannot read {}: {}", self.url(&key), err))
            }
        })
    }

    /// Open a lazy writer for part `index`. Multipart upload is only initiated
    /// if the part reaches `part_bytes`; smaller parts commit in a single
    /// `PutObject` RTT during `commit()`.
    fn open(self: &Arc<Self>, index: usize) -> S3PartWriter {
        let key = self.part_key(index);
        S3PartWriter {
            out: Arc::clone(self),
            index,
            key,
            upload_id: None,
            buf: BytesMut::new(),
            next_part: 1,
            in_flight: JoinSet::new(),
            done: Vec::new(),
            bytes: 0,
        }
    }

    async fn start_multipart(&self, index: usize, key: &str) -> Result<String, String> {
        // `CreateMultipartUpload` is non-idempotent: only retry errors that
        // prove S3 did not create an upload ID (TCP connect, explicit 429/5xx
        // service rejections, or transient credential fetch failures) so
        // timeouts/disconnects never leak untracked multipart uploads.
        let mut attempt = 0u32;
        let upload_id = loop {
            if self.is_quit() {
                return Err(format!(
                    "starting the upload of {} interrupted",
                    self.url(key)
                ));
            }
            attempt += 1;
            let res = tokio::select! {
                biased;
                _ = self.wait_quit() => {
                    return Err(format!(
                        "starting the upload of {} interrupted",
                        self.url(key)
                    ));
                }
                r = tokio::time::timeout(
                    self.timeout,
                    self.client
                        .create_multipart_upload(key, "application/vnd.apache.parquet"),
                ) => r,
            };
            let (retryable, throttled, msg) = match res {
                Ok(Ok(id)) => {
                    self.mark_answered();
                    break id;
                }
                Ok(Err(e)) => {
                    if matches!(e, S3Error::Service { .. }) {
                        self.mark_answered();
                    }
                    let answered = self.has_answered();
                    let safe_to_retry = e.is_safe_pre_send_retry(answered);
                    let (r, t) = output_error_retryable(&e, answered);
                    (
                        r && safe_to_retry,
                        t,
                        format!("cannot upload {}: {}", self.url(key), e),
                    )
                }
                Err(_) => (
                    false,
                    false,
                    format!("starting the upload of {} timed out", self.url(key)),
                ),
            };
            if !retryable || attempt >= self.max_attempts || self.is_quit() {
                return Err(msg);
            }
            let delay = if throttled {
                crate::window::throttle_backoff(self.initial_backoff_secs, attempt)
            } else {
                crate::window::retry_backoff(self.initial_backoff_secs, attempt)
            };
            if !delay.is_zero() {
                tokio::select! {
                    biased;
                    _ = self.wait_quit() => {
                        return Err(format!(
                            "starting the upload of {} interrupted",
                            self.url(key)
                        ));
                    }
                    _ = tokio::time::sleep(delay) => {}
                }
            }
        };
        if let Some(Upload::Small { body, .. }) = self.uploads.lock().unwrap().insert(
            index,
            Upload::Multipart {
                key: key.to_string(),
                upload_id: upload_id.clone(),
                parts: Vec::new(),
                bytes: 0,
            },
        ) {
            self.release_small_buffer(body.len());
        }
        Ok(upload_id)
    }

    async fn abort(&self, index: usize) {
        if self.is_quit() {
            // Defer to `abort_all()` after all writer tasks join so individual
            // writers neither stall per-writer on a dead endpoint nor race
            // `AbortMultipartUpload` against sibling in-flight `UploadPart` calls.
            return;
        }
        self.wait_active_uploads_drained().await;
        let upload = self.uploads.lock().unwrap().remove(&index);
        if let Some(upload) = upload {
            if let Upload::Small { ref body, .. } = upload {
                self.release_small_buffer(body.len());
            }
            if tokio::time::timeout(ABORT_ALL_DEADLINE, self.abort_upload(&upload))
                .await
                .is_err()
            {
                log::warn!(
                    "aborting incomplete multipart upload {} timed out after {}s; \
                     a bucket lifecycle rule for incomplete multipart uploads removes it",
                    self.url(upload.key()),
                    ABORT_ALL_DEADLINE.as_secs()
                );
            }
        }
    }

    async fn abort_upload(&self, upload: &Upload) {
        let Upload::Multipart { key, upload_id, .. } = upload else {
            return;
        };
        let res = self
            .retry_cleanup_call(self.timeout, || {
                self.client.abort_multipart_upload(key, upload_id)
            })
            .await;
        match res {
            Ok(()) => {}
            Err(OutputCallError::S3 {
                err: S3Error::Service { status: 404, .. },
                ..
            }) => {}
            Err(OutputCallError::S3 {
                err: S3Error::Service { code, .. },
                ..
            }) if code.as_deref() == Some("NoSuchUpload") => {}
            Err(_) => {
                log::warn!(
                    "could not abort the upload of {}; a bucket lifecycle rule for \
                     incomplete multipart uploads removes it",
                    self.url(key)
                );
            }
        }
    }

    async fn abort_uploads(&self, uploads: Vec<Upload>) {
        if uploads.is_empty() {
            return;
        }
        let work = futures_util::stream::iter(uploads).for_each_concurrent(
            CONTROL_CONCURRENCY,
            |upload| async move {
                self.abort_upload(&upload).await;
            },
        );
        if tokio::time::timeout(ABORT_ALL_DEADLINE, work)
            .await
            .is_err()
        {
            log::warn!(
                "aborting incomplete multipart uploads timed out after {}s; \
                 a bucket lifecycle rule for incomplete multipart uploads removes any remainder",
                ABORT_ALL_DEADLINE.as_secs()
            );
        }
    }

    /// Abort every upload of a run that does not commit, concurrently, within
    /// a bounded deadline so Ctrl-C against a stalled endpoint exits promptly.
    pub async fn abort_all(&self) {
        self.wait_active_uploads_drained().await;
        let uploads: Vec<Upload> = std::mem::take(&mut *self.uploads.lock().unwrap())
            .into_values()
            .collect();
        self.small_buffered_bytes.store(0, Ordering::Release);
        self.abort_uploads(uploads).await;
    }

    async fn delete(&self, key: &str) -> Result<(), String> {
        let res = self
            .retry_cleanup_call(self.timeout, || self.client.delete_object(key))
            .await;
        match res {
            Ok(())
            | Err(OutputCallError::S3 {
                err: S3Error::Service { status: 404, .. },
                ..
            }) => Ok(()),
            Err(_) => {
                let url = self.url(key);
                log::warn!("could not remove {}", url);
                Err(url)
            }
        }
    }

    /// Remove committed objects again (a later commit step failed), concurrently,
    /// within a bounded deadline so rollback against an unreachable endpoint never hangs.
    pub async fn unpublish(&self, objects: &[CommittedObject]) -> UnpublishReport {
        const UNPUBLISH_DEADLINE: Duration = Duration::from_secs(15);
        if objects.is_empty() {
            return UnpublishReport::default();
        }
        let prefix = format!("s3://{}/", self.bucket);
        let keys: Vec<(String, String)> = objects
            .iter()
            .map(|o| {
                (
                    o.url.strip_prefix(&prefix).unwrap_or(&o.url).to_string(),
                    o.url.clone(),
                )
            })
            .collect();
        let attempted = keys.len();
        let failed = Arc::new(Mutex::new(Vec::<String>::new()));
        let succeeded = Arc::new(AtomicUsize::new(0));
        let work = futures_util::stream::iter(keys).for_each_concurrent(
            CONTROL_CONCURRENCY,
            |(key, url)| {
                let failed = Arc::clone(&failed);
                let succeeded = Arc::clone(&succeeded);
                async move {
                    match self.delete(&key).await {
                        Ok(()) => {
                            succeeded.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(_) => {
                            failed.lock().unwrap().push(url);
                        }
                    }
                }
            },
        );
        let timed_out = tokio::time::timeout(UNPUBLISH_DEADLINE, work)
            .await
            .is_err();
        if timed_out {
            log::warn!(
                "unpublishing {} rolled-back object(s) timed out after {}s",
                objects.len(),
                UNPUBLISH_DEADLINE.as_secs()
            );
        }
        let mut failed_urls = std::mem::take(&mut *failed.lock().unwrap());
        failed_urls.sort();
        failed_urls.dedup();
        let remaining_unattempted = attempted
            .saturating_sub(succeeded.load(Ordering::Relaxed))
            .saturating_sub(failed_urls.len());
        UnpublishReport {
            attempted,
            failed: failed_urls,
            timed_out,
            unconfirmed: remaining_unattempted,
        }
    }

    /// Commit `parts`, all or nothing, concurrently. Small parts use a single
    /// 1-RTT `PutObject`; multipart parts call `CompleteMultipartUpload`. Empty
    /// parts (and any orphaned uploads) are dropped/aborted unless the dataset
    /// would otherwise have no file.
    pub async fn commit(
        &self,
        parts: &[OutputPart],
    ) -> Result<Vec<CommittedObject>, S3CommitError> {
        let total: usize = parts.iter().map(|p| p.rows).sum();
        let mut uploads = std::mem::take(&mut *self.uploads.lock().unwrap());
        self.small_buffered_bytes.store(0, Ordering::Release);
        let mut to_complete: Vec<(usize, OutputPart, Upload)> = Vec::new();
        let mut to_abort: Vec<Upload> = Vec::new();
        let mut missing: Option<String> = None;

        for (i, part) in parts.iter().enumerate() {
            let Some(upload) = uploads.remove(&part.index) else {
                missing = Some(format!("part {} has no upload", part.index));
                break;
            };
            if part.rows == 0 && !(total == 0 && i == 0) {
                to_abort.push(upload);
            } else {
                to_complete.push((i, part.clone(), upload));
            }
        }
        to_abort.extend(uploads.into_values());

        if let Some(e) = missing {
            to_abort.extend(to_complete.into_iter().map(|(_, _, u)| u));
            self.abort_uploads(to_abort).await;
            return Err(S3CommitError {
                message: e,
                unpublish: UnpublishReport::default(),
            });
        }

        enum CommitOutcome {
            Ok(usize, CommittedObject),
            Skipped(Upload),
            AbortedBySibling {
                message: String,
                upload: Upload,
                maybe_committed: bool,
            },
            Err {
                message: String,
                upload: Upload,
                maybe_committed: bool,
            },
        }

        // Short-circuit queued and in-flight sibling commits as soon as any
        // part fails so we don't wait out retry backoffs or publish remaining
        // parts only to immediately delete them during rollback.
        let commit_abort = Arc::new((AtomicBool::new(false), tokio::sync::Notify::new()));
        let signal_commit_failed = |abort: &(AtomicBool, tokio::sync::Notify)| {
            abort.0.store(true, Ordering::Release);
            abort.1.notify_waiters();
        };
        let results: Vec<CommitOutcome> = futures_util::stream::iter(to_complete)
            .map(|(order, part, upload)| {
                let commit_abort = Arc::clone(&commit_abort);
                async move {
                    if commit_abort.0.load(Ordering::Acquire) {
                        return CommitOutcome::Skipped(upload);
                    }
                    let (key, bytes, res) = match &upload {
                        Upload::Small { key, body, sha256 } => (
                            key.clone(),
                            body.len() as u64,
                            self.retry_call_with_abort(self.upload_timeout, &commit_abort, || {
                                self.client.put_object_with_sha256(
                                    key,
                                    "application/vnd.apache.parquet",
                                    body.clone(),
                                    sha256,
                                )
                            })
                            .await,
                        ),
                        Upload::Multipart {
                            key,
                            upload_id,
                            parts: mp_parts,
                            bytes,
                        } => {
                            // Use upload_timeout (60s default) because server-side
                            // CompleteMultipartUpload assembly can take >10s on large parts.
                            let mut res = self
                                .retry_call_with_abort(self.upload_timeout, &commit_abort, || {
                                    self.client
                                        .complete_multipart_upload(key, upload_id, mp_parts)
                                })
                                .await;
                            if let Err(ref err) = res
                                && matches!(
                                    err,
                                    OutputCallError::TimedOut
                                        | OutputCallError::S3 {
                                            ever_ambiguous: true,
                                            ..
                                        }
                                )
                                && self.verify_multipart_landed(key, *bytes).await
                            {
                                res = Ok(());
                            }
                            (key.clone(), *bytes, res)
                        }
                    };
                    match res {
                        Ok(_) => CommitOutcome::Ok(
                            order,
                            CommittedObject {
                                url: self.url(&key),
                                rows: part.rows,
                                bytes,
                            },
                        ),
                        Err(OutputCallError::S3 {
                            err,
                            attempts,
                            ever_ambiguous,
                        }) => {
                            signal_commit_failed(&commit_abort);
                            CommitOutcome::Err {
                                message: format!("cannot commit {}: {}", self.url(&key), err),
                                upload,
                                maybe_committed: ever_ambiguous
                                    || commit_error_may_have_committed(&err, attempts > 1),
                            }
                        }
                        Err(OutputCallError::Interrupted { attempted }) => {
                            CommitOutcome::AbortedBySibling {
                                message: format!("committing {} interrupted", self.url(&key)),
                                upload,
                                maybe_committed: attempted,
                            }
                        }
                        Err(OutputCallError::TimedOut) => {
                            signal_commit_failed(&commit_abort);
                            CommitOutcome::Err {
                                message: format!("committing {} timed out", self.url(&key)),
                                upload,
                                maybe_committed: true,
                            }
                        }
                    }
                }
            })
            .buffer_unordered(CONTROL_CONCURRENCY)
            .collect()
            .await;

        let mut published: Vec<(usize, CommittedObject)> = Vec::new();
        let mut failed: Option<String> = None;
        let mut fallback_aborted: Option<String> = None;
        let mut maybe_keys: Vec<String> = Vec::new();
        for outcome in results {
            match outcome {
                CommitOutcome::Ok(order, obj) => published.push((order, obj)),
                CommitOutcome::Skipped(upload) => to_abort.push(upload),
                CommitOutcome::AbortedBySibling {
                    message,
                    upload,
                    maybe_committed,
                } => {
                    if fallback_aborted.is_none() {
                        fallback_aborted = Some(message);
                    }
                    if maybe_committed {
                        maybe_keys.push(upload.key().to_string());
                    }
                    to_abort.push(upload);
                }
                CommitOutcome::Err {
                    message,
                    upload,
                    maybe_committed,
                } => {
                    if failed.is_none() {
                        failed = Some(message);
                    }
                    if maybe_committed {
                        maybe_keys.push(upload.key().to_string());
                    }
                    to_abort.push(upload);
                }
            }
        }

        self.abort_uploads(to_abort).await;

        if let Some(e) = failed.or(fallback_aborted) {
            let mut rollback: Vec<CommittedObject> =
                published.into_iter().map(|(_, o)| o).collect();
            for key in maybe_keys {
                rollback.push(CommittedObject {
                    url: self.url(&key),
                    rows: 0,
                    bytes: 0,
                });
            }
            let unpublish = self.unpublish(&rollback).await;
            return Err(S3CommitError {
                message: e,
                unpublish,
            });
        }

        published.sort_by_key(|(order, _)| *order);
        Ok(published.into_iter().map(|(_, obj)| obj).collect())
    }

    /// Verify via `HeadObject` whether an ambiguous `CompleteMultipartUpload`
    /// actually merged and persisted the target part object on S3 (e.g. attempt 1
    /// persisted then returned 500/timeout/disconnect, followed by self-404
    /// `NoSuchUpload` on retry).
    async fn verify_multipart_landed(&self, key: &str, expected_bytes: u64) -> bool {
        match self
            .retry_cleanup_call(self.timeout, || self.client.head_object_meta(key))
            .await
        {
            Ok(Some(meta)) => {
                meta.content_length.is_some_and(|len| len == expected_bytes)
                    || (meta.content_length.is_none() && meta.etag.is_some())
            }
            _ => false,
        }
    }

    /// Commit a single closed part (`part-<run_tag>-NNNNN.parquet`) mid-run for
    /// S3 part rotation or crash-safe `--resume` checkpointing. Returns `(part_name, bytes)`.
    pub async fn commit_single_part(&self, index: usize) -> Result<(String, u64), String> {
        let upload = {
            let mut guard = self.uploads.lock().unwrap();
            let u = guard
                .remove(&index)
                .ok_or_else(|| format!("part {} has no staged upload", index))?;
            if let Upload::Small { ref body, .. } = u {
                self.release_small_buffer(body.len());
            }
            u
        };
        let part_name = self.part_name(index);
        match upload {
            Upload::Small { key, body, sha256 } => {
                let bytes = body.len() as u64;
                let res = self
                    .retry_cleanup_call(self.upload_timeout, || {
                        self.client.put_object_with_sha256(
                            &key,
                            "application/vnd.apache.parquet",
                            body.clone(),
                            &sha256,
                        )
                    })
                    .await;
                match res {
                    Ok(()) => Ok((part_name, bytes)),
                    Err(e) => Err(format!(
                        "cannot commit {}: {}",
                        self.url(&key),
                        format_output_call_err(e)
                    )),
                }
            }
            Upload::Multipart {
                key,
                upload_id,
                parts,
                bytes,
            } => {
                let res = self
                    .retry_cleanup_call(self.upload_timeout, || {
                        self.client
                            .complete_multipart_upload(&key, &upload_id, &parts)
                    })
                    .await;
                match res {
                    Ok(()) => Ok((part_name, bytes)),
                    Err(e)
                        if matches!(
                            e,
                            OutputCallError::TimedOut
                                | OutputCallError::S3 {
                                    ever_ambiguous: true,
                                    ..
                                }
                        ) && self.verify_multipart_landed(&key, bytes).await =>
                    {
                        Ok((part_name, bytes))
                    }
                    Err(e) => {
                        let _ = self
                            .abort_upload(&Upload::Multipart {
                                key: key.clone(),
                                upload_id,
                                parts,
                                bytes,
                            })
                            .await;
                        Err(format!(
                            "cannot commit {}: {}",
                            self.url(&key),
                            format_output_call_err(e)
                        ))
                    }
                }
            }
        }
    }

    /// Delete ONLY the specified part filenames (`part-<run_tag>-NNNNN.parquet`)
    /// owned by this run — never touching a concurrent winner's parts or `_manifest.json`.
    pub async fn unpublish_part_names(&self, names: &[String]) -> UnpublishReport {
        let objs: Vec<CommittedObject> = names
            .iter()
            .filter(|n| !n.is_empty())
            .map(|n| CommittedObject {
                url: self.url_for_name(n),
                rows: 0,
                bytes: 0,
            })
            .collect();
        self.unpublish(&objs).await
    }

    /// Verify S3's `_checkpoint` after an ambiguous write failure (e.g. attempt 1
    /// persisted then returned 500/timeout/disconnect, followed by self-412 on retry).
    async fn verify_ambiguous_checkpoint(
        &self,
        key: &str,
        expected: &Bytes,
        cp: &crate::checkpoint::Checkpoint,
        orig_err: OutputCallError,
    ) -> Result<(), PutCheckpointError> {
        let max_bytes = expected.len().max(16 * 1024 * 1024);
        let url = self.url(key);
        match self
            .retry_cleanup_call(self.timeout, || {
                self.client.get_object_bytes_with_etag(key, max_bytes)
            })
            .await
        {
            Ok(Some((remote_bytes, remote_etag))) if remote_bytes.as_ref() == expected.as_ref() => {
                *self.checkpoint_cas.lock().unwrap() = checkpoint_cas_from_etag(remote_etag);
                Ok(())
            }
            Ok(Some((remote_bytes, _))) => {
                // Even if another writer advanced `_checkpoint` right after our
                // ambiguous PUT landed, check whether the latest part we tried to
                // record is already referenced remotely before allowing deletion.
                let latest_part = cp
                    .chunks
                    .last()
                    .map(|c| c.part_name.as_str())
                    .filter(|s| !s.is_empty());
                if let Some(part_name) = latest_part
                    && let Ok(remote_cp) =
                        crate::checkpoint::Checkpoint::parse_bytes(&remote_bytes, &cp.identity)
                    && remote_cp.chunks.iter().any(|c| c.part_name == part_name)
                {
                    return Err(PutCheckpointError::Indeterminate(format!(
                        "concurrent checkpoint conflict writing {} ({}): remote checkpoint already references '{}'; keeping committed part intact",
                        url,
                        format_output_call_err(orig_err),
                        part_name,
                    )));
                }
                Err(PutCheckpointError::NotPersisted(format!(
                    "cannot write {}: {} (verified remote checkpoint holds different state)",
                    url,
                    format_output_call_err(orig_err)
                )))
            }
            Ok(None) => Err(PutCheckpointError::NotPersisted(format!(
                "cannot write {}: {} (verified remote checkpoint absent)",
                url,
                format_output_call_err(orig_err)
            ))),
            Err(get_err) => Err(PutCheckpointError::Indeterminate(format!(
                "cannot verify {} after ambiguous write ({}): GET failed ({}); keeping newly committed part(s) intact to avoid dangling checkpoint references",
                url,
                format_output_call_err(orig_err),
                format_output_call_err(get_err),
            ))),
        }
    }

    /// Persist CRC32-framed `_checkpoint` to the S3 output prefix with optimistic CAS:
    /// - First write on a fresh prefix uses `If-None-Match: *`.
    /// - Subsequent writes use `If-Match: <prev_etag>` when the endpoint returned a strong `ETag`.
    /// - `501 NotImplemented` gracefully falls back to plain `PUT`.
    /// - Clean `412`/`409` fails immediately without retrying so concurrent writers abort fast.
    /// - Any ambiguous failure (including self-`412` on retry after a 500/timeout/disconnect)
    ///   verifies persistence via `GET _checkpoint` before returning or allowing rollback.
    pub async fn put_checkpoint(
        &self,
        cp: &crate::checkpoint::Checkpoint,
    ) -> Result<(), PutCheckpointError> {
        let key = self.checkpoint_key();
        let bytes = Bytes::from(
            cp.serialize_bytes()
                .map_err(PutCheckpointError::NotPersisted)?,
        );
        let sha = S3Client::compute_payload_sha256(&bytes).await;
        let cas = self.checkpoint_cas.lock().unwrap().clone();
        let (if_match, if_none_match_star) = match &cas {
            CheckpointCas::Absent => (None, true),
            CheckpointCas::Etag(e) => (Some(e.as_str()), false),
            CheckpointCas::Unconditional => (None, false),
        };
        let res = self
            .retry_cleanup_call(self.timeout, || {
                self.client.put_object_conditional_with_sha256(
                    &key,
                    "application/octet-stream",
                    bytes.clone(),
                    &sha,
                    if_match,
                    if_none_match_star,
                )
            })
            .await;
        match res {
            Ok(new_etag) => {
                *self.checkpoint_cas.lock().unwrap() = checkpoint_cas_from_etag(new_etag);
                Ok(())
            }
            Err(OutputCallError::S3 {
                err: S3Error::Service { status: 501, .. },
                ever_ambiguous: false,
                ..
            }) if if_none_match_star || if_match.is_some() => {
                if if_none_match_star {
                    // Fail-Closed check aligned with `put_manifest`: verify
                    // `_checkpoint` is absent before falling back to plain PUT.
                    match self
                        .head_control_object(crate::checkpoint::CHECKPOINT_FILE)
                        .await
                    {
                        Ok(true) => {
                            return Err(PutCheckpointError::NotPersisted(format!(
                                "concurrent checkpoint conflict: {} already exists",
                                self.url(&key)
                            )));
                        }
                        Ok(false) => {}
                        Err((_, msg)) => {
                            return Err(PutCheckpointError::NotPersisted(format!(
                                "cannot verify absence of {} before 501 fallback: {}",
                                self.url(&key),
                                msg
                            )));
                        }
                    }
                }
                *self.checkpoint_cas.lock().unwrap() = CheckpointCas::Unconditional;
                match self
                    .retry_cleanup_call(self.timeout, || {
                        self.client.put_object_conditional_with_sha256(
                            &key,
                            "application/octet-stream",
                            bytes.clone(),
                            &sha,
                            None,
                            false,
                        )
                    })
                    .await
                {
                    Ok(_) => Ok(()),
                    Err(e) if output_call_was_ambiguous(&e) => {
                        self.verify_ambiguous_checkpoint(&key, &bytes, cp, e).await
                    }
                    Err(e) => Err(PutCheckpointError::NotPersisted(format!(
                        "cannot write {}: {}",
                        self.url(&key),
                        format_output_call_err(e)
                    ))),
                }
            }
            Err(OutputCallError::S3 {
                err:
                    S3Error::Service {
                        status: status @ (412 | 409),
                        ..
                    },
                ever_ambiguous: false,
                ..
            }) => Err(PutCheckpointError::NotPersisted(format!(
                "concurrent checkpoint conflict (HTTP {}) writing {}",
                status,
                self.url(&key)
            ))),
            Err(e) if output_call_was_ambiguous(&e) => {
                self.verify_ambiguous_checkpoint(&key, &bytes, cp, e).await
            }
            Err(e) => Err(PutCheckpointError::NotPersisted(format!(
                "cannot write {}: {}",
                self.url(&key),
                format_output_call_err(e)
            ))),
        }
    }

    /// Best-effort delete `<prefix>_checkpoint` after `_manifest.json` is published.
    pub async fn delete_checkpoint(&self) -> Result<(), String> {
        self.delete(&self.checkpoint_key()).await
    }

    /// Fetch `_manifest.json` bytes for post-`Ambiguous` ownership verification.
    /// Returns `Ok(Some(bytes))` if present, `Ok(None)` if confirmed 404, or
    /// `Err(msg)` if unreadable.
    pub async fn get_manifest_bytes(&self) -> Result<Option<Bytes>, String> {
        const MAX_MANIFEST_BYTES: usize = 16 * 1024 * 1024;
        let key = self.manifest_key();
        match tokio::time::timeout(
            self.timeout,
            self.client.get_object_bytes(&key, MAX_MANIFEST_BYTES),
        )
        .await
        {
            Ok(Ok(opt)) => Ok(opt),
            Ok(Err(e)) => Err(e.to_string()),
            Err(_) => Err(format!("reading {} timed out", self.url(&key))),
        }
    }

    /// Atomically publish `_manifest.json` using conditional `If-None-Match: *`.
    /// Returns `Ok(None)` on native conditional publish, `Ok(Some(warning))` on
    /// `501 NotImplemented` HEAD+PUT fallback, or `Err(PutResultError::Conflict)`
    /// when a concurrent writer already published `_manifest.json`.
    pub async fn put_manifest(&self, body: Vec<u8>) -> Result<Option<String>, PutResultError> {
        let key = self.manifest_key();
        let url = self.url(&key);
        let body = Bytes::from(body);
        let sha = S3Client::compute_payload_sha256(&body).await;
        let res = self
            .retry_call(self.timeout, || {
                self.client.put_object_if_none_match_with_sha256(
                    &key,
                    "application/json",
                    body.clone(),
                    &sha,
                )
            })
            .await;
        match res {
            Ok(()) => Ok(None),
            Err(OutputCallError::S3 {
                err: S3Error::Service { status: 501, .. },
                ever_ambiguous: false,
                ..
            }) => {
                // Legacy S3-compatible store without conditional PUT support:
                // verify `_manifest.json` is absent via Fail-Closed HEAD before falling back.
                match self
                    .head_control_object(crate::checkpoint::MANIFEST_FILE)
                    .await
                {
                    Ok(true) => {
                        return Err(PutResultError::Conflict(format!(
                            "concurrent write conflict: {} already exists",
                            url
                        )));
                    }
                    Ok(false) => {}
                    Err((_, msg)) => {
                        return Err(PutResultError::Failed(format!(
                            "cannot verify absence of {} before 501 fallback: {}",
                            url, msg
                        )));
                    }
                }
                self.retry_call(self.timeout, || {
                    self.client
                        .put_object_with_sha256(&key, "application/json", body.clone(), &sha)
                })
                .await
                .map(|()| {
                    Some(format!(
                        "endpoint does not support conditional PutObject (If-None-Match: *); {} published via HEAD+PUT fallback",
                        url
                    ))
                })
                .map_err(|e| classify_put_result_error(&url, e))
            }
            Err(OutputCallError::S3 {
                err: S3Error::Service {
                    status: 412 | 409, ..
                },
                ever_ambiguous: false,
                ..
            }) => Err(PutResultError::Conflict(format!(
                "concurrent write conflict: {} already exists",
                url
            ))),
            Err(e) => Err(classify_put_result_error(&url, e)),
        }
    }
}

fn format_output_call_err(err: OutputCallError) -> String {
    match err {
        OutputCallError::Interrupted { .. } => "interrupted".to_string(),
        OutputCallError::TimedOut => "timed out".to_string(),
        OutputCallError::S3 { err, .. } => err.to_string(),
    }
}

fn classify_put_result_error(url: &str, err: OutputCallError) -> PutResultError {
    match err {
        OutputCallError::Interrupted { attempted: true } => {
            PutResultError::Ambiguous(format!("writing {} interrupted", url))
        }
        OutputCallError::Interrupted { attempted: false } => {
            PutResultError::Failed(format!("writing {} interrupted", url))
        }
        OutputCallError::TimedOut => {
            PutResultError::Ambiguous(format!("writing {} timed out", url))
        }
        OutputCallError::S3 {
            err,
            ever_ambiguous,
            ..
        } => {
            let msg = format!("cannot write {}: {}", url, err);
            if ever_ambiguous {
                PutResultError::Ambiguous(msg)
            } else {
                PutResultError::Failed(msg)
            }
        }
    }
}

/// Streams one part file into either a 1-RTT `PutObject` (when `< part_bytes`)
/// or a lazy multipart upload.
pub struct S3PartWriter {
    out: Arc<S3Output>,
    index: usize,
    key: String,
    upload_id: Option<String>,
    buf: BytesMut,
    next_part: i32,
    in_flight: JoinSet<Result<CompletedPart, String>>,
    done: Vec<CompletedPart>,
    bytes: u64,
}

const MAX_S3_MULTIPART_PARTS: i32 = 10_000;

impl S3PartWriter {
    async fn ensure_multipart(&mut self) -> Result<String, String> {
        if let Some(id) = &self.upload_id {
            return Ok(id.clone());
        }
        let id = self.out.start_multipart(self.index, &self.key).await?;
        self.upload_id = Some(id.clone());
        Ok(id)
    }

    async fn upload(&mut self, body: Bytes) -> Result<(), String> {
        if self.out.is_quit() {
            self.in_flight.shutdown().await;
            return Err(format!("uploading {} interrupted", self.out.url(&self.key)));
        }
        if self.next_part > MAX_S3_MULTIPART_PARTS {
            self.in_flight.shutdown().await;
            return Err(format!(
                "uploading {} exceeded S3's {}-part multipart upload limit",
                self.out.url(&self.key),
                MAX_S3_MULTIPART_PARTS
            ));
        }
        let upload_id = self.ensure_multipart().await?;
        while self.in_flight.len() >= UPLOADS_IN_FLIGHT {
            if let Err(e) = self.join_one().await {
                // Cancel and wait for in-flight UploadPart tasks so they don't
                // race with AbortMultipartUpload on S3.
                self.in_flight.shutdown().await;
                return Err(e);
            }
        }
        let permit = tokio::select! {
            biased;
            _ = self.out.wait_quit() => {
                self.in_flight.shutdown().await;
                return Err(format!("uploading {} interrupted", self.out.url(&self.key)));
            }
            p = Arc::clone(&self.out.upload_slots).acquire_owned() => {
                p.map_err(|_| "upload slot semaphore closed".to_string())?
            }
        };
        let number = self.next_part;
        self.next_part += 1;
        self.bytes += body.len() as u64;
        let out = Arc::clone(&self.out);
        let key = self.key.clone();
        let active_guard = ActiveUploadGuard::acquire(&self.out);
        self.in_flight.spawn(async move {
            let _active = active_guard;
            let _permit = permit;
            let sha = S3Client::compute_payload_sha256(&body).await;
            let etag = out
                .retry_call(out.upload_timeout, || {
                    out.client
                        .upload_part_with_sha256(&key, &upload_id, number, body.clone(), &sha)
                })
                .await
                .map_err(|e| match e {
                    OutputCallError::Interrupted { .. } => {
                        format!("uploading part {} of {} interrupted", number, out.url(&key))
                    }
                    OutputCallError::TimedOut => {
                        format!("uploading part {} of {} timed out", number, out.url(&key))
                    }
                    OutputCallError::S3 { err, .. } => {
                        format!("cannot upload {}: {}", out.url(&key), err)
                    }
                })?;
            Ok(CompletedPart {
                part_number: number,
                etag,
            })
        });
        Ok(())
    }

    async fn join_one(&mut self) -> Result<(), String> {
        match self.in_flight.join_next().await {
            Some(Ok(part)) => {
                self.done.push(part?);
                Ok(())
            }
            Some(Err(e)) => Err(format!("upload task failed: {}", e)),
            None => Ok(()),
        }
    }
    async fn write_one(&mut self, mut bs: Bytes) -> Result<(), String> {
        let part_bytes = self.out.part_bytes;
        // Fast path: when buffer is empty, slice whole parts directly out of
        // `bs` with zero copy and zero slab pinning.
        while self.buf.is_empty() && bs.len() >= part_bytes {
            let body = bs.split_to(part_bytes);
            self.upload(body).await?;
        }
        while !bs.is_empty() {
            let need = part_bytes.saturating_sub(self.buf.len());
            if bs.len() >= need {
                if self.buf.capacity() < part_bytes {
                    let mut exact = BytesMut::with_capacity(part_bytes);
                    exact.extend_from_slice(&self.buf);
                    self.buf = exact;
                }
                self.buf.extend_from_slice(&bs.split_to(need));
                // Freeze an exact-sized owned buffer and start a fresh empty
                // `BytesMut` so the uploaded part never pins future chunks.
                let body = std::mem::take(&mut self.buf).freeze();
                self.upload(body).await?;
                while bs.len() >= part_bytes {
                    let body = bs.split_to(part_bytes);
                    self.upload(body).await?;
                }
            } else {
                if self.buf.capacity() < part_bytes
                    && (self.upload_id.is_some() || self.buf.len() + bs.len() >= part_bytes / 2)
                {
                    let mut exact = BytesMut::with_capacity(part_bytes);
                    exact.extend_from_slice(&self.buf);
                    self.buf = exact;
                }
                self.buf.extend_from_slice(&bs);
                break;
            }
        }
        Ok(())
    }
}

impl AsyncByteSink for S3PartWriter {
    fn write(&mut self, bs: Bytes) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move { self.write_one(bs).await })
    }

    fn write_chunks(&mut self, chunks: Vec<Bytes>) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            for bs in chunks {
                if !bs.is_empty() {
                    self.write_one(bs).await?;
                }
            }
            Ok(())
        })
    }

    fn complete(&mut self) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            if self.upload_id.is_none() {
                let body = std::mem::take(&mut self.buf).freeze();
                if self.out.try_reserve_small_buffer(body.len()) {
                    // Entire part fit below `part_bytes` and within the small-upload
                    // RAM cap: pure in-memory SHA-256 + staging (zero network I/O)
                    // so `finish_s3` can commit for completion or S3 `--resume`
                    // checkpointing, or discard via `abort_all()` on non-resumable error.
                    let sha256 = S3Client::compute_payload_sha256(&body).await;
                    self.bytes = body.len() as u64;
                    if let Some(Upload::Small { body: prev, .. }) =
                        self.out.uploads.lock().unwrap().insert(
                            self.index,
                            Upload::Small {
                                key: self.key.clone(),
                                body,
                                sha256,
                            },
                        )
                    {
                        self.out.release_small_buffer(prev.len());
                    }
                    return Ok(());
                }
                if self.out.is_quit() {
                    self.in_flight.shutdown().await;
                    return Err(format!("uploading {} interrupted", self.out.url(&self.key)));
                }
                // Small-upload RAM budget reached: stream this part through a
                // single-part multipart upload so RAM stays bounded while keeping
                // uncommitted visibility semantics identical.
                self.upload(body).await?;
            } else if self.out.is_quit() {
                self.in_flight.shutdown().await;
                return Err(format!("uploading {} interrupted", self.out.url(&self.key)));
            }
            if !self.buf.is_empty() {
                let body = std::mem::take(&mut self.buf).freeze();
                self.upload(body).await?;
            }
            while !self.in_flight.is_empty() {
                if let Err(e) = self.join_one().await {
                    self.in_flight.shutdown().await;
                    return Err(e);
                }
            }
            let mut parts = std::mem::take(&mut self.done);
            parts.sort_by_key(|p| p.part_number);
            if let Some(Upload::Multipart {
                parts: slot,
                bytes: total,
                ..
            }) = self.out.uploads.lock().unwrap().get_mut(&self.index)
            {
                *slot = parts;
                *total = self.bytes;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
#[path = "s3_output_tests.rs"]
mod tests;
