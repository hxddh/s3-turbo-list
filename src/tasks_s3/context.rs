//! Listing task execution context and direct S3 client builders.
//!
//! Lives in `tasks_s3` (layer above both `core` and `s3`) so `core` stays a
//! pure data/state foundation with zero dependency on the `s3` transport stack.

use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

use crate::config::S3Config;
use crate::core::{GlobalState, HeadProgress, ObjectPage, RangeSideTracker, ResumeProgress};
use crate::stats::HttpStatusCodeTracker;
use crate::trace::S3TraceWriter;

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
