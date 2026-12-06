//! Where Parquet parts go: a local dataset directory, or an S3 prefix
//! (`-o s3://bucket/prefix/`).
//!
//! An S3 part streams into a multipart upload while it is written, so the
//! run never holds more than a few upload parts per writer in memory and
//! needs no local disk. Nothing becomes visible until the run commits: the
//! commit completes every upload (and takes back what it completed if a
//! later one fails), a failed or interrupted run aborts them all.

use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use futures::future::BoxFuture;
use parquet::arrow::async_writer::AsyncFileWriter;
use parquet::errors::ParquetError;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::core::OutputPart;

/// Upload parts in flight per writer.
const UPLOADS_IN_FLIGHT: usize = 4;
/// Maximum upload parts in flight across all writers of one `S3Output`
/// (16 × 16 MiB = 256 MiB max in-flight buffers, matching the local writer
/// pool budget instead of scaling to 32 × 4 × 16 MiB = 2+ GiB).
const MAX_TOTAL_UPLOADS_IN_FLIGHT: usize = 16;
/// Concurrent control-plane requests during `commit`, `abort_all` and `unpublish`.
const CONTROL_CONCURRENCY: usize = 16;
/// Direct local file writer: `ParallelRowGroups` already flushes whole
/// multi-MiB contiguous row groups as `Bytes`, so writing directly to
/// `std::fs::File` on a blocking thread eliminates an extra 8 MiB `BufWriter`
/// allocation and copy per worker.
struct DirectLocalFileWriter {
    file: Option<std::fs::File>,
}

impl DirectLocalFileWriter {
    fn new(file: std::fs::File) -> Self {
        Self { file: Some(file) }
    }
}

impl AsyncFileWriter for DirectLocalFileWriter {
    fn write(&mut self, bs: Bytes) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async move {
            use std::io::Write;
            let mut file = self
                .file
                .take()
                .ok_or_else(|| ParquetError::General("local file writer already closed".into()))?;
            let (file, res) = tokio::task::spawn_blocking(move || {
                let res = file.write_all(&bs);
                (file, res)
            })
            .await
            .map_err(|e| ParquetError::External(Box::new(e)))?;
            self.file = Some(file);
            res.map_err(|e| ParquetError::External(Box::new(e)))
        })
    }

    fn complete(&mut self) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async move {
            use std::io::Write;
            let Some(mut file) = self.file.take() else {
                return Ok(());
            };
            tokio::task::spawn_blocking(move || file.flush())
                .await
                .map_err(|e| ParquetError::External(Box::new(e)))?
                .map_err(|e| ParquetError::External(Box::new(e)))
        })
    }
}

/// A part writer, local or S3.
pub type PartWriter = Box<dyn AsyncFileWriter>;

/// The destination of a run's Parquet parts.
#[derive(Clone)]
pub enum PartSink {
    /// Hidden temp files in a dataset directory (see `tmp_part_path`).
    Dir(PathBuf),
    /// Multipart uploads or single-shot PutObjects under an S3 prefix.
    S3(Arc<S3Output>),
}

impl PartSink {
    /// Start writing part `index`.
    pub async fn open(&self, index: usize) -> Result<PartWriter, String> {
        match self {
            PartSink::Dir(dir) => {
                let path = crate::data_map::tmp_part_path(dir, index);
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
            PartSink::Dir(dir) => crate::data_map::tmp_part_path(dir, index)
                .display()
                .to_string(),
            PartSink::S3(out) => out.url(&out.part_key(index)),
        }
    }

    /// Discard part `index` of a run that will not commit it.
    pub async fn discard(&self, index: usize) {
        match self {
            PartSink::Dir(dir) => {
                let _ = tokio::fs::remove_file(crate::data_map::tmp_part_path(dir, index)).await;
            }
            PartSink::S3(out) => out.abort(index).await,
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

/// The S3 prefix a run writes its dataset to.
pub struct S3Output {
    client: aws_sdk_s3::Client,
    bucket: String,
    /// Ends in `/` unless empty.
    prefix: String,
    timeout: Duration,
    /// Timeout for uploading one multipart body (scaled above the metadata
    /// request timeout because a 16 MiB upload takes longer than a small GET).
    upload_timeout: Duration,
    /// Retry attempts per S3 output request (the SDK makes one attempt).
    max_attempts: u32,
    /// Backoff seed in seconds (0 in fast mock tests).
    initial_backoff_secs: u64,
    /// Size of each upload part but the last (S3 needs at least 5 MiB;
    /// `OutputConfig::upload_part_bytes`).
    part_bytes: usize,
    /// Global cap on concurrent UploadPart calls across all writers.
    upload_slots: Arc<Semaphore>,
    /// Uploads by part index: opened, then filled in when the part is done.
    uploads: Mutex<BTreeMap<usize, Upload>>,
}

fn sdk_message<E>(e: &aws_sdk_s3::error::SdkError<E>) -> String
where
    E: aws_sdk_s3::error::ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
{
    match e.as_service_error() {
        Some(service) => format!(
            "{}: {}",
            service.code().unwrap_or("error"),
            service.message().unwrap_or("")
        ),
        None => {
            let concise = crate::error::concise_sdk_error(e);
            let cause = crate::error::root_cause(e);
            if cause.is_empty() || concise.contains(&cause) {
                concise
            } else {
                format!("{}: {}", concise, cause)
            }
        }
    }
}

/// Retryability of a failed S3 output SDK call: `(retryable, throttled)`.
fn output_error_retryable<E>(err: &aws_sdk_s3::error::SdkError<E>) -> (bool, bool)
where
    E: aws_sdk_s3::error::ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
{
    use crate::error as e;
    use aws_sdk_s3::error::SdkError;
    match err {
        SdkError::ServiceError(service) => {
            let status = service.raw().status().as_u16();
            let code = service.err().code();
            let errno = e::service_error_errno(code, status);
            let throttled = e::is_throttle(errno) || e::is_throttle_response(code, Some(status));
            (e::is_retryable(errno), throttled)
        }
        SdkError::DispatchFailure(dispatch) => {
            if dispatch
                .as_connector_error()
                .is_some_and(|c| e::is_missing_credentials(c))
            {
                return (false, false);
            }
            (true, false)
        }
        SdkError::TimeoutError(_) | SdkError::ResponseError(_) => (true, false),
        _ => (false, false),
    }
}

/// Outcome of one retried S3 output call.
enum OutputCallError<E> {
    Sdk(Box<aws_sdk_s3::error::SdkError<E>>),
    TimedOut,
}

impl S3Output {
    pub fn new(
        client: aws_sdk_s3::Client,
        bucket: &str,
        prefix: &str,
        timeout_secs: u64,
        part_bytes: usize,
    ) -> Arc<Self> {
        let defaults = crate::config::S3Config::default();
        Self::new_with_retry(
            client,
            bucket,
            prefix,
            timeout_secs,
            part_bytes,
            defaults.max_attempts,
            defaults.initial_backoff_secs,
        )
    }

    pub fn new_with_retry(
        client: aws_sdk_s3::Client,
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
        // Scale body-upload timeout (60s at the default 10s operation timeout,
        // while still failing fast when tests lower `S3TL_TIMEOUT_SECS`).
        let upload_timeout = timeout.saturating_mul(6).min(Duration::from_secs(120));
        Arc::new(Self {
            client,
            bucket: bucket.to_string(),
            prefix,
            timeout,
            upload_timeout,
            max_attempts: max_attempts.max(1),
            initial_backoff_secs,
            part_bytes: part_bytes.max(1),
            upload_slots: Arc::new(Semaphore::new(MAX_TOTAL_UPLOADS_IN_FLIGHT)),
            uploads: Mutex::new(BTreeMap::new()),
        })
    }

    async fn retry_call<T, E, F, Fut>(
        &self,
        timeout: Duration,
        mut make: F,
    ) -> Result<T, OutputCallError<E>>
    where
        E: aws_sdk_s3::error::ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T, aws_sdk_s3::error::SdkError<E>>>,
    {
        let mut attempt: u32 = 0;
        loop {
            attempt += 1;
            let (retryable, throttled, err) = match tokio::time::timeout(timeout, make()).await {
                Ok(Ok(val)) => return Ok(val),
                Ok(Err(e)) => {
                    let (r, t) = output_error_retryable(&e);
                    (r, t, OutputCallError::Sdk(Box::new(e)))
                }
                Err(_) => (true, false, OutputCallError::TimedOut),
            };
            if !retryable || attempt >= self.max_attempts {
                return Err(err);
            }
            let delay = if throttled {
                crate::tasks_s3::throttle_backoff(self.initial_backoff_secs, attempt)
            } else {
                crate::tasks_s3::retry_backoff(self.initial_backoff_secs, attempt)
            };
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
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

    pub fn part_key(&self, index: usize) -> String {
        format!("{}{}", self.prefix, crate::data_map::part_file_name(index))
    }

    /// Whether the output prefix holds no objects. An error carries its
    /// class (`crate::error` errno: a missing bucket, refused or expired
    /// credentials, a timeout) so the run reports it like a listing would.
    pub async fn is_empty(&self) -> Result<bool, (u8, String)> {
        use crate::error as e;
        let out = self
            .retry_call(self.timeout, || {
                self.client
                    .list_objects_v2()
                    .bucket(&self.bucket)
                    .prefix(&self.prefix)
                    .max_keys(1)
                    .send()
            })
            .await
            .map_err(|err| match err {
                OutputCallError::TimedOut => (
                    e::ERROR_S3_CLIENT_CONNECTION_TIMEOUT,
                    format!("listing the output {} timed out", self.root_url()),
                ),
                OutputCallError::Sdk(err) => {
                    let message = format!(
                        "cannot list the output {}: {}",
                        self.root_url(),
                        sdk_message(&err)
                    );
                    let errno = if e::is_missing_credentials(&*err) {
                        e::ERROR_S3_MISSING_CREDENTIALS
                    } else if let Some(service) = err.as_service_error() {
                        use aws_sdk_s3::error::ProvideErrorMetadata;
                        let status = err.raw_response().map_or(0, |r| r.status().as_u16());
                        e::service_error_errno(service.code(), status)
                    } else {
                        e::ERROR_UNKNOWN
                    };
                    (errno, message)
                }
            })?;
        Ok(out.contents().is_empty())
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
        let out = self
            .retry_call(self.timeout, || {
                self.client
                    .create_multipart_upload()
                    .bucket(&self.bucket)
                    .key(key)
                    .content_type("application/vnd.apache.parquet")
                    .send()
            })
            .await
            .map_err(|e| match e {
                OutputCallError::TimedOut => {
                    format!("starting the upload of {} timed out", self.url(key))
                }
                OutputCallError::Sdk(e) => {
                    format!("cannot upload {}: {}", self.url(key), sdk_message(&e))
                }
            })?;
        let upload_id = out
            .upload_id()
            .ok_or_else(|| format!("no upload id for {}", self.url(key)))?
            .to_string();
        self.uploads.lock().unwrap().insert(
            index,
            Upload::Multipart {
                key: key.to_string(),
                upload_id: upload_id.clone(),
                parts: Vec::new(),
                bytes: 0,
            },
        );
        Ok(upload_id)
    }

    async fn abort(&self, index: usize) {
        let upload = self.uploads.lock().unwrap().remove(&index);
        if let Some(upload) = upload {
            self.abort_upload(&upload).await;
        }
    }

    async fn abort_upload(&self, upload: &Upload) {
        let Upload::Multipart { key, upload_id, .. } = upload else {
            return;
        };
        let res = self
            .retry_call(self.timeout, || {
                self.client
                    .abort_multipart_upload()
                    .bucket(&self.bucket)
                    .key(key)
                    .upload_id(upload_id)
                    .send()
            })
            .await;
        if res.is_err() {
            log::warn!(
                "could not abort the upload of {}; a bucket lifecycle rule for \
                 incomplete multipart uploads removes it",
                self.url(key)
            );
        }
    }

    /// Abort every upload of a run that does not commit, concurrently.
    pub async fn abort_all(&self) {
        let uploads: Vec<Upload> = std::mem::take(&mut *self.uploads.lock().unwrap())
            .into_values()
            .collect();
        futures::stream::iter(uploads)
            .for_each_concurrent(CONTROL_CONCURRENCY, |upload| async move {
                self.abort_upload(&upload).await;
            })
            .await;
    }

    async fn delete(&self, key: &str) {
        let res = self
            .retry_call(self.timeout, || {
                self.client
                    .delete_object()
                    .bucket(&self.bucket)
                    .key(key)
                    .send()
            })
            .await;
        if res.is_err() {
            log::warn!("could not remove {}", self.url(key));
        }
    }

    /// Remove committed objects again (a later commit step failed), concurrently.
    pub async fn unpublish(&self, objects: &[CommittedObject]) {
        let prefix = format!("s3://{}/", self.bucket);
        let keys: Vec<&str> = objects
            .iter()
            .map(|o| o.url.strip_prefix(&prefix).unwrap_or(&o.url))
            .collect();
        futures::stream::iter(keys)
            .for_each_concurrent(CONTROL_CONCURRENCY, |key| async move {
                self.delete(key).await;
            })
            .await;
    }

    /// Commit `parts`, all or nothing, concurrently. Small parts use a single
    /// 1-RTT `PutObject`; multipart parts call `CompleteMultipartUpload`. Empty
    /// parts (and any orphaned uploads) are dropped/aborted unless the dataset
    /// would otherwise have no file.
    pub async fn commit(&self, parts: &[OutputPart]) -> Result<Vec<CommittedObject>, String> {
        let total: usize = parts.iter().map(|p| p.rows).sum();
        let mut uploads = std::mem::take(&mut *self.uploads.lock().unwrap());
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
            futures::stream::iter(to_abort)
                .for_each_concurrent(CONTROL_CONCURRENCY, |u| async move {
                    self.abort_upload(&u).await;
                })
                .await;
            return Err(e);
        }

        enum CommitOutcome {
            Ok(usize, CommittedObject),
            Err {
                message: String,
                upload: Upload,
                maybe_committed: bool,
            },
        }

        let results: Vec<CommitOutcome> = futures::stream::iter(to_complete)
            .map(|(order, part, upload)| async move {
                match upload {
                    Upload::Small { key, body } => {
                        let bytes = body.len() as u64;
                        let res = self
                            .retry_call(self.upload_timeout, || {
                                self.client
                                    .put_object()
                                    .bucket(&self.bucket)
                                    .key(&key)
                                    .content_type("application/vnd.apache.parquet")
                                    .body(ByteStream::from(body.clone()))
                                    .send()
                            })
                            .await;
                        match res {
                            Ok(_) => CommitOutcome::Ok(
                                order,
                                CommittedObject {
                                    url: self.url(&key),
                                    rows: part.rows,
                                    bytes,
                                },
                            ),
                            Err(OutputCallError::Sdk(e)) => CommitOutcome::Err {
                                message: format!(
                                    "cannot commit {}: {}",
                                    self.url(&key),
                                    sdk_message(&e)
                                ),
                                upload: Upload::Small { key, body },
                                maybe_committed: false,
                            },
                            Err(OutputCallError::TimedOut) => CommitOutcome::Err {
                                message: format!("committing {} timed out", self.url(&key)),
                                upload: Upload::Small { key, body },
                                maybe_committed: true,
                            },
                        }
                    }
                    Upload::Multipart {
                        key,
                        upload_id,
                        parts: mp_parts,
                        bytes,
                    } => {
                        let res = self
                            .retry_call(self.timeout, || {
                                self.client
                                    .complete_multipart_upload()
                                    .bucket(&self.bucket)
                                    .key(&key)
                                    .upload_id(&upload_id)
                                    .multipart_upload(
                                        CompletedMultipartUpload::builder()
                                            .set_parts(Some(mp_parts.clone()))
                                            .build(),
                                    )
                                    .send()
                            })
                            .await;
                        match res {
                            Ok(_) => CommitOutcome::Ok(
                                order,
                                CommittedObject {
                                    url: self.url(&key),
                                    rows: part.rows,
                                    bytes,
                                },
                            ),
                            Err(OutputCallError::Sdk(e)) => CommitOutcome::Err {
                                message: format!(
                                    "cannot commit {}: {}",
                                    self.url(&key),
                                    sdk_message(&e)
                                ),
                                upload: Upload::Multipart {
                                    key,
                                    upload_id,
                                    parts: mp_parts,
                                    bytes,
                                },
                                maybe_committed: false,
                            },
                            Err(OutputCallError::TimedOut) => CommitOutcome::Err {
                                message: format!("committing {} timed out", self.url(&key)),
                                upload: Upload::Multipart {
                                    key,
                                    upload_id,
                                    parts: mp_parts,
                                    bytes,
                                },
                                maybe_committed: true,
                            },
                        }
                    }
                }
            })
            .buffer_unordered(CONTROL_CONCURRENCY)
            .collect()
            .await;

        let mut published: Vec<(usize, CommittedObject)> = Vec::new();
        let mut failed: Option<String> = None;
        let mut maybe_keys: Vec<String> = Vec::new();
        for outcome in results {
            match outcome {
                CommitOutcome::Ok(order, obj) => published.push((order, obj)),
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

        futures::stream::iter(to_abort)
            .for_each_concurrent(CONTROL_CONCURRENCY, |u| async move {
                self.abort_upload(&u).await;
            })
            .await;

        if let Some(e) = failed {
            let mut rollback: Vec<CommittedObject> =
                published.into_iter().map(|(_, o)| o).collect();
            for key in maybe_keys {
                rollback.push(CommittedObject {
                    url: self.url(&key),
                    rows: 0,
                    bytes: 0,
                });
            }
            self.unpublish(&rollback).await;
            return Err(e);
        }

        published.sort_by_key(|(order, _)| *order);
        Ok(published.into_iter().map(|(_, obj)| obj).collect())
    }

    fn result_key(&self) -> String {
        format!("{}_result.json", self.prefix)
    }

    /// Whether `_result.json` is stored (`None`: the store did not say).
    pub async fn result_exists(&self) -> Option<bool> {
        let request = self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(self.result_key())
            .send();
        match tokio::time::timeout(self.timeout, request).await {
            Ok(Ok(_)) => Some(true),
            Ok(Err(e)) if e.raw_response().map(|r| r.status().as_u16()) == Some(404) => Some(false),
            _ => None,
        }
    }

    /// Remove `_result.json` (best effort).
    pub async fn remove_result(&self) {
        self.delete(&self.result_key()).await;
    }

    /// Write `_result.json` (the last object of a committed dataset).
    pub async fn put_result(&self, body: Vec<u8>) -> Result<(), String> {
        let key = self.result_key();
        let body = Bytes::from(body);
        self.retry_call(self.timeout, || {
            self.client
                .put_object()
                .bucket(&self.bucket)
                .key(&key)
                .content_type("application/json")
                .body(ByteStream::from(body.clone()))
                .send()
        })
        .await
        .map_err(|e| match e {
            OutputCallError::TimedOut => format!("writing {} timed out", self.url(&key)),
            OutputCallError::Sdk(e) => {
                format!("cannot write {}: {}", self.url(&key), sdk_message(&e))
            }
        })?;
        Ok(())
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

fn external(message: String) -> ParquetError {
    ParquetError::External(message.into())
}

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
        let upload_id = self.ensure_multipart().await?;
        while self.in_flight.len() >= UPLOADS_IN_FLIGHT {
            self.join_one().await?;
        }
        let permit = Arc::clone(&self.out.upload_slots)
            .acquire_owned()
            .await
            .map_err(|_| "upload slot semaphore closed".to_string())?;
        let number = self.next_part;
        self.next_part += 1;
        self.bytes += body.len() as u64;
        let out = Arc::clone(&self.out);
        let key = self.key.clone();
        self.in_flight.spawn(async move {
            let _permit = permit;
            let res = out
                .retry_call(out.upload_timeout, || {
                    out.client
                        .upload_part()
                        .bucket(&out.bucket)
                        .key(&key)
                        .upload_id(&upload_id)
                        .part_number(number)
                        .body(ByteStream::from(body.clone()))
                        .send()
                })
                .await
                .map_err(|e| match e {
                    OutputCallError::TimedOut => {
                        format!("uploading part {} of {} timed out", number, out.url(&key))
                    }
                    OutputCallError::Sdk(e) => {
                        format!("cannot upload {}: {}", out.url(&key), sdk_message(&e))
                    }
                })?;
            Ok(CompletedPart::builder()
                .part_number(number)
                .set_e_tag(res.e_tag().map(str::to_string))
                .build())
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
}

impl AsyncFileWriter for S3PartWriter {
    fn write(&mut self, bs: Bytes) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async move {
            self.buf.extend_from_slice(&bs);
            let part_bytes = self.out.part_bytes;
            while self.buf.len() >= part_bytes {
                let body = self.buf.split_to(part_bytes).freeze();
                self.upload(body).await.map_err(external)?;
            }
            Ok(())
        })
    }

    fn complete(&mut self) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async move {
            if self.upload_id.is_none() {
                // Entire part fit below `part_bytes`: defer to 1-RTT PutObject in commit().
                let body = std::mem::take(&mut self.buf).freeze();
                self.bytes = body.len() as u64;
                self.out.uploads.lock().unwrap().insert(
                    self.index,
                    Upload::Small {
                        key: self.key.clone(),
                        body,
                    },
                );
                return Ok(());
            }
            if !self.buf.is_empty() {
                let body = std::mem::take(&mut self.buf).freeze();
                self.upload(body).await.map_err(external)?;
            }
            while !self.in_flight.is_empty() {
                self.join_one().await.map_err(external)?;
            }
            let mut parts = std::mem::take(&mut self.done);
            parts.sort_by_key(|p| p.part_number());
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
