//! Executing a list or diff job: region resolution, startup partitioning,
//! the listing and data-map tasks, then committing the output and the
//! checkpoint.

use super::Outcome;
use super::job::{Job, Output, SideSpec};
use super::result::{
    ExitCode, Failure, FileInfo, OutputInfo, ResumeInfo, RunResult, Stats, Status,
};
use crate::checkpoint::{Checkpoint, ResumeProgress};
use crate::config::EngineConfig;
use crate::core::{self, RunMode};
use crate::s3_output::{PartSink, S3Output};
use crate::{data_map, mon, startup, tasks_s3, trace};
use log::info;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

type Batch = core::ObjectPage;
type ResumeSlot = Arc<Mutex<Option<ResumeProgress>>>;

/// The `--dry-run` result: the job as it would run.
pub fn plan(job: &Job, result: &mut RunResult) {
    result.status = Status::Planned;
    let local_region =
        if job.source.region.is_none() || job.target.as_ref().is_some_and(|t| t.region.is_none()) {
            crate::s3::resolve_local_region_blocking()
        } else {
            None
        };
    let source_region = job.source.region.as_deref().or(local_region.as_deref());
    result.source = Some(job.describe_source(source_region));
    result.target = job.target.as_ref().map(|t| {
        let target_region = t.region.as_deref().or(local_region.as_deref());
        t.describe(target_region)
    });
    result.versions = job.target.is_none().then_some(job.versions);
    result.compare = job
        .target
        .as_ref()
        .map(|_| format!("{:?}", job.compare).to_lowercase());
    result.output = Some(job.output_info());
    let partitioning = job.partitioning();
    let planned_request_url = crate::s3::resolve_request_url(
        Some(&job.source.url.bucket),
        source_region.unwrap_or("us-east-1"),
        job.source.endpoint.as_deref(),
        job.source.path_style,
    )
    .ok();
    result.plan = Some(serde_json::json!({
        "partitioning": partitioning.as_str(),
        "partitioning_reason": partitioning.reason(),
        "concurrency": job.concurrency,
        "compare": result.compare.clone(),
        "versions": result.versions,
        "no_sign_request": job.no_sign_request,
        "request_url": planned_request_url.as_deref().map(crate::redact::redact_url),
        "max_keys": job.max_keys,
        "resume_ranges": job.resume_from.as_ref().map(|c| c.remaining.len()),
        "first_part": job.first_part,
        // `--resume` of a finished dataset: the run would report its
        // `_manifest.json` again and list nothing.
        "already_complete": job.already_complete.is_some(),
        "region": if job.source.region.is_some() {
            "explicit"
        } else if job.source.endpoint.is_some() {
            "AWS_REGION, else us-east-1"
        } else {
            "detected from the bucket"
        },
    }));
    if matches!(job.output, Output::Dir(_) | Output::S3(_)) {
        result.resume_state = Some(if job.already_complete.is_some() {
            "already_completed"
        } else if job.resume_from.is_some() {
            "resumed"
        } else {
            "fresh"
        });
    }
    if let Some(cp) = &job.resume_from {
        result.resume = Some(ResumeInfo {
            resumed: true,
            checkpoint: job
                .output
                .dir()
                .map(|d| Checkpoint::path(d).display().to_string()),
            remaining_ranges: cp.remaining.len(),
        });
    }
}

/// Wait for SIGINT (Ctrl-C) or SIGTERM (on Unix).
pub(super) async fn wait_for_interrupt() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigint = signal(SignalKind::interrupt()).ok();
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = async {
                if let Some(ref mut s) = sigint {
                    s.recv().await;
                } else {
                    let _ = tokio::signal::ctrl_c().await;
                }
            } => {}
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Signal state shared between the signal task and the main run lifecycle.
struct InterruptState {
    interrupted: Arc<AtomicBool>,
    /// Cleared during short local atomic commit/WAL/result-write windows so a
    /// second Ctrl-C never leaves a half-committed dataset on disk.
    can_force_exit: Arc<AtomicBool>,
}

/// Register SIGINT/SIGTERM handlers synchronously inside `rt` BEFORE any work
/// starts, reusing the same OS signal streams across 1st and 2nd signals.
fn install_interrupt_handler(
    rt: &tokio::runtime::Runtime,
    g_state: &core::GlobalState,
) -> InterruptState {
    let interrupted = Arc::new(AtomicBool::new(false));
    let can_force_exit = Arc::new(AtomicBool::new(true));
    let (g, i, cfe) = (
        g_state.clone(),
        Arc::clone(&interrupted),
        Arc::clone(&can_force_exit),
    );
    rt.block_on(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            let mut sigint = signal(SignalKind::interrupt()).ok();
            let mut sigterm = signal(SignalKind::terminate()).ok();
            tokio::spawn(async move {
                let recv_once =
                    async |sigint: &mut Option<tokio::signal::unix::Signal>,
                           sigterm: &mut Option<tokio::signal::unix::Signal>| {
                        tokio::select! {
                            _ = async {
                                if let Some(s) = sigint.as_mut() {
                                    s.recv().await;
                                } else {
                                    let _ = tokio::signal::ctrl_c().await;
                                }
                            } => {}
                            _ = async {
                                if let Some(s) = sigterm.as_mut() {
                                    s.recv().await;
                                } else {
                                    std::future::pending::<()>().await;
                                }
                            } => {}
                        }
                    };
                recv_once(&mut sigint, &mut sigterm).await;
                i.store(true, Ordering::SeqCst);
                g.quit();
                loop {
                    recv_once(&mut sigint, &mut sigterm).await;
                    if cfe.load(Ordering::Acquire) {
                        std::process::exit(ExitCode::Interrupted.code());
                    }
                }
            });
        }
        #[cfg(not(unix))]
        {
            tokio::spawn(async move {
                let _ = tokio::signal::ctrl_c().await;
                i.store(true, Ordering::SeqCst);
                g.quit();
                loop {
                    let _ = tokio::signal::ctrl_c().await;
                    if cfe.load(Ordering::Acquire) {
                        std::process::exit(ExitCode::Interrupted.code());
                    }
                }
            });
        }
    });
    InterruptState {
        interrupted,
        can_force_exit,
    }
}

/// What the listing reports back for the commit step.
struct Listing {
    source_region: String,
    target_region: Option<String>,
    /// `--compare checksum`: objects whose HeadObject was refused while the
    /// credentials could still list (their pairs stay unverified).
    refused_heads: Option<Arc<std::sync::atomic::AtomicUsize>>,
    resume_slot: Option<ResumeSlot>,
    /// The S3 prefix of `-o s3://` (its uploads await commit or abort).
    s3_output: Option<Arc<S3Output>>,
    /// Incremental WAL committer for local `-o DIR` runs.
    wal: Option<Arc<crate::checkpoint::WalCommitter>>,
    /// This run's request windows (one for `list`, two for `diff`).
    windows: Vec<Arc<crate::window::Window>>,
    /// The run's runtime, for the S3 commit.
    rt: tokio::runtime::Handle,
}

enum RunListingOutcome {
    Listed(Listing),
    AlreadyCompleted(String),
}

/// Run `job` to the end (or the interrupt) and build its result.
pub fn execute(mut job: Job, mut result: RunResult) -> Outcome {
    let started = Instant::now();
    let stdout_is_data = matches!(job.output, Output::Stdout);
    result.source = Some(job.describe_source(job.source.region.as_deref()));
    result.target = job.target.as_ref().map(|t| t.describe(t.region.as_deref()));
    result.versions = job.target.is_none().then_some(job.versions);
    result.compare = job
        .target
        .as_ref()
        .map(|_| format!("{:?}", job.compare).to_lowercase());
    let fail = |mut job: Job, mut result: RunResult, mut failure: Failure| {
        if result.output.is_none() {
            let mut out = job.output_info();
            out.rows = 0;
            result.output = Some(out);
        }
        if let (Some(dir), Some(cp)) = (job.output.dir(), job.resume_from.as_ref()) {
            let cp_path = Checkpoint::path(dir);
            if cp_path.exists() {
                result.resume = Some(ResumeInfo {
                    resumed: true,
                    checkpoint: Some(cp_path.display().to_string()),
                    remaining_ranges: cp.remaining.len(),
                });
                result.resume_state = Some("resumed");
                result.resume_command = Some(job.resume_command_string());
                if !failure
                    .error
                    .hint
                    .as_deref()
                    .is_some_and(|h| h.contains("--resume"))
                {
                    let then = format!(
                        "rerun with --resume ({} key range(s) left)",
                        cp.remaining.len()
                    );
                    let hint = match failure.error.hint.take() {
                        Some(fix) => format!("{fix}; {then}"),
                        None => then,
                    };
                    failure = failure.hint(hint);
                }
            }
        }
        result.fail(failure);
        Outcome {
            result,
            stdout_is_data,
            result_dir: None,
            manifest_meta: None,
            stored: None,
            dir_lock: job.dir_lock.take(),
        }
    };

    let g_state = core::GlobalState::new(Arc::new(AtomicBool::new(false)));
    let mut cfg = EngineConfig::from_env();
    cfg.runtime.max_concurrency = job.concurrency;
    cfg.s3.force_path_style = job.source.path_style;
    cfg.s3.endpoint_url = job.source.endpoint.clone();

    if let Some(dir) = job.output.dir().map(Path::to_path_buf) {
        if let Err(e) = std::fs::create_dir_all(&dir) {
            return fail(
                job,
                result,
                Failure::output(format!(
                    "cannot create output directory '{}': {}",
                    dir.display(),
                    e
                )),
            );
        }
        if job.dir_lock.is_none() {
            let lock = match super::job::acquire_dir_lock(&dir) {
                Ok(lock) => lock,
                Err(f) => return fail(job, result, f),
            };
            match super::job::dir_has_non_lock_entries(&dir) {
                Ok(false) => {
                    super::job::remove_stale_temp_parts(&dir);
                    job.dir_lock = Some(lock);
                }
                Ok(true) => {
                    lock.release_and_remove();
                    let has_checkpoint = Checkpoint::path(&dir).exists();
                    let f = Failure::usage(
                        "usage.output_not_empty",
                        format!("output directory '{}' is not empty", dir.display()),
                    );
                    let f = if has_checkpoint {
                        f.hint("it holds an interrupted run: add --resume to continue it")
                    } else {
                        f.hint("write to a new directory, or delete this one")
                    };
                    return fail(job, result, f);
                }
                Err(e) => {
                    lock.release_and_remove();
                    return fail(
                        job,
                        result,
                        Failure::output(format!(
                            "cannot read output directory '{}': {}",
                            dir.display(),
                            e
                        )),
                    );
                }
            }
        }
    }

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(cfg.runtime.worker_threads)
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            cleanup_failed_output(&mut job, &[]);
            return fail(
                job,
                result,
                Failure::internal(format!("tokio runtime: {}", e)),
            );
        }
    };
    let signal_state = install_interrupt_handler(&rt, &g_state);
    let listing = match rt.block_on(run_listing(&mut job, &cfg, &g_state)) {
        Ok(RunListingOutcome::AlreadyCompleted(stored)) => {
            rt.shutdown_background();
            return Outcome {
                result,
                stdout_is_data,
                result_dir: None,
                manifest_meta: None,
                stored: Some(stored),
                dir_lock: job.dir_lock.take(),
            };
        }
        Ok(RunListingOutcome::Listed(listing)) => listing,
        Err(f) => {
            rt.shutdown_background();
            cleanup_failed_output(&mut job, &[]);
            return fail(job, result, f);
        }
    };
    result.source = Some(job.describe_source(Some(&listing.source_region)));
    if let (Some(t), Some(region)) = (&job.target, &listing.target_region) {
        result.target = Some(t.describe(Some(region)));
    }
    let outcome = finish(
        job,
        result,
        &g_state,
        &signal_state,
        listing,
        started,
        stdout_is_data,
    );
    rt.shutdown_background();
    outcome
}

/// The signing region of a side: `--region`; for a custom endpoint the default
/// region or us-east-1; on AWS the bucket's own region, read from the
/// `x-amz-bucket-region` header of one HeadBucket.
pub(super) async fn resolve_region(
    shared: &crate::s3::S3Shared,
    side: &SideSpec,
    timeout_secs: u64,
    g_state: Option<&core::GlobalState>,
) -> Result<String, Failure> {
    if g_state.is_some_and(core::GlobalState::is_quit) {
        return Err(Failure::interrupted("interrupted by a signal"));
    }
    if let Some(region) = &side.region {
        return Ok(region.clone());
    }
    let fallback = shared
        .default_region
        .clone()
        .unwrap_or_else(|| "us-east-1".to_string());
    if side.endpoint.is_some() {
        return Ok(fallback);
    }
    let client = crate::tasks_s3::build_s3_client(
        shared,
        &side.url.bucket,
        Some(&fallback),
        None,
        side.path_style,
    );
    let head_fut = tokio::time::timeout(
        std::time::Duration::from_secs(timeout_secs),
        client.head_bucket(),
    );
    let response = match g_state {
        Some(g) => tokio::select! {
            _ = g.quit_signalled() => return Err(Failure::interrupted("interrupted by a signal")),
            res = head_fut => match res {
                Ok(r) => r,
                Err(_) => return Ok(fallback),
            },
        },
        None => match head_fut.await {
            Ok(r) => r,
            Err(_) => return Ok(fallback),
        },
    };
    let sanitize_region = |raw: Option<&str>| -> Option<String> {
        let trimmed = raw?.trim();
        crate::s3::endpoint::validate_region(trimmed)
            .ok()
            .map(|()| trimmed.to_string())
    };
    match response {
        Ok(out) => Ok(sanitize_region(out.bucket_region.as_deref()).unwrap_or(fallback)),
        Err(err) => {
            if let Some(region) = sanitize_region(err.bucket_region()) {
                return Ok(region);
            }
            if err.is_missing_credentials() {
                return Err(Failure::from_error_kind(
                    crate::error::ErrorKind::MissingCredentials,
                    crate::error::MISSING_CREDENTIALS_MESSAGE,
                ));
            }
            if err.http_status() == Some(404) {
                return Err(Failure::from_error_kind(
                    crate::error::ErrorKind::NoSuchBucket,
                    format!("bucket '{}' does not exist", side.url.bucket),
                ));
            }
            // Anything else is reported precisely by the listing itself.
            Ok(fallback)
        }
    }
}

/// For a custom non-IP domain `--endpoint-url` where `--path-style` was NOT
/// explicitly forced, probe virtual-hosted once (`HeadBucket`). Only when that
/// probe hits an unambiguous virtual-subdomain failure (`DnsNotFound` or
/// `TlsHostnameMismatch` on `{bucket}.{host}`), verify path-style once against
/// the base `{host}`. If path-style reaches the S3 HTTP layer (2xx or S3
/// `Service` response), lock `side.path_style = true` for the session.
pub(super) async fn probe_custom_endpoint_path_style(
    shared: &crate::s3::S3Shared,
    side: &mut SideSpec,
    region: &str,
    timeout_secs: u64,
    g_state: Option<&core::GlobalState>,
) -> Result<bool, Failure> {
    if side.path_style || side.endpoint.is_none() {
        return Ok(side.path_style);
    }
    let Some(raw_ep) = side.endpoint.as_deref() else {
        return Ok(false);
    };
    let Ok(ep) = crate::s3::BucketEndpoint::resolve(&side.url.bucket, region, Some(raw_ep), false)
    else {
        return Ok(false);
    };
    if ep.path_style {
        // IP literals (127.0.0.1 / [::1]) and dotted bucket names already use path-style.
        return Ok(false);
    }
    let timeout = std::time::Duration::from_secs(timeout_secs.max(1));
    let vhost_client = crate::tasks_s3::build_s3_client(
        shared,
        &side.url.bucket,
        Some(region),
        Some(raw_ep),
        false,
    );
    let run_head = |client: crate::s3::S3Client| async move {
        let fut = tokio::time::timeout(timeout, client.head_bucket());
        match g_state {
            Some(g) => tokio::select! {
                _ = g.quit_signalled() => Err(Failure::interrupted("interrupted by a signal")),
                res = fut => Ok(res),
            },
            None => Ok(fut.await),
        }
    };
    match run_head(vhost_client).await? {
        Ok(Err(err)) if err.is_virtual_host_fallback_signal() => {
            let vhost_dns_or_tls = matches!(
                err,
                crate::s3::S3Error::DnsNotFound(_) | crate::s3::S3Error::TlsHostnameMismatch(_)
            );
            let path_client = crate::tasks_s3::build_s3_client(
                shared,
                &side.url.bucket,
                Some(region),
                Some(raw_ep),
                true,
            );
            match run_head(path_client).await? {
                Ok(Ok(_)) => {
                    info!(
                        "Custom endpoint '{}' virtual-hosted probe failed ({}); switching session to path-style addressing",
                        crate::redact::redact_url(raw_ep),
                        err
                    );
                    side.path_style = true;
                    Ok(true)
                }
                Ok(Err(path_err))
                    if (vhost_dns_or_tls
                        && matches!(path_err, crate::s3::S3Error::Service { .. }))
                        || (path_err.is_s3_protocol_response()
                            && matches!(
                                path_err,
                                crate::s3::S3Error::Service {
                                    status: 403 | 301 | 307,
                                    ..
                                }
                            )) =>
                {
                    info!(
                        "Custom endpoint '{}' virtual-hosted probe failed ({}); switching session to path-style addressing",
                        crate::redact::redact_url(raw_ep),
                        err
                    );
                    side.path_style = true;
                    Ok(true)
                }
                _ => Ok(false),
            }
        }
        _ => Ok(false),
    }
}

fn open_trace(job: &Job) -> Result<Option<Arc<dyn trace::S3TraceWriter>>, Failure> {
    trace::trace_writer_for_target(job.trace.as_deref())
        .map(|w| w.map(Arc::from))
        .map_err(Failure::output)
}

struct Contexts<'a> {
    job: &'a Job,
    cfg: &'a EngineConfig,
    shared: &'a crate::s3::S3Shared,
    trace: Option<Arc<dyn trace::S3TraceWriter>>,
    g_state: &'a core::GlobalState,
    /// Where Parquet parts go (`None`: no Parquet output).
    sink: Option<PartSink>,
    /// Incremental WAL committer for local `-o DIR` runs.
    wal: Option<Arc<crate::checkpoint::WalCommitter>>,
}

impl Contexts<'_> {
    fn side(
        &self,
        side: &SideSpec,
        region: &str,
        channel: tokio::sync::mpsc::Sender<Batch>,
        dir: u8,
        window: &Arc<crate::window::Window>,
    ) -> crate::tasks_s3::S3TaskContext {
        let mut ctx = crate::tasks_s3::S3TaskContext::new(crate::tasks_s3::TaskContextParams {
            bucket: &side.url.bucket,
            region: Some(region),
            endpoint: side.endpoint.as_deref(),
            force_path_style: side.path_style,
            shared: self.shared,
            s3_config: &self.cfg.s3,
            data_map_channel: channel,
            dir,
            g_state: self.g_state.clone(),
            trace_writer: self.trace.clone(),
            addressing_style: if side.path_style { "path" } else { "virtual" },
            delimiter: Some(&self.job.delimiter),
            max_keys: self.job.max_keys,
            versions: self.job.versions,
            window: Arc::clone(window),
        });
        ctx.summary_only = matches!(self.job.output, Output::None)
            && self.job.target.is_none()
            && self.job.delimiter.is_empty()
            && !self.job.versions;
        ctx
    }
}

async fn run_listing(
    job: &mut Job,
    cfg: &EngineConfig,
    g_state: &core::GlobalState,
) -> Result<RunListingOutcome, Failure> {
    let region_hint = [&job.source]
        .into_iter()
        .chain(job.target.iter())
        .find(|side| side.endpoint.is_none() && side.region.is_some())
        .and_then(|side| side.region.as_deref());
    let shared = tokio::select! {
        biased;
        _ = g_state.quit_signalled() => return Err(Failure::interrupted("interrupted by a signal")),
        res = crate::tasks_s3::S3TaskContext::try_load_s3_shared(&cfg.s3, region_hint, job.no_sign_request) => {
            res.map_err(|e| Failure::from_error_kind(crate::error::ErrorKind::TlsError, e))?
        }
    };
    if !job.no_sign_request {
        let cred_timeout = std::time::Duration::from_secs(
            cfg.s3
                .operation_timeout_secs
                .max(crate::s3::credentials::CREDENTIAL_RESOLVE_TIMEOUT_SECS),
        );
        let warmed = tokio::select! {
            biased;
            _ = g_state.quit_signalled() => return Err(Failure::interrupted("interrupted by a signal")),
            res = tokio::time::timeout(cred_timeout, shared.credentials.get()) => res,
        };
        match warmed {
            Ok(Ok(_)) => {}
            Ok(Err(crate::s3::credentials::CredsError::Missing(_))) => {
                return Err(Failure::from_error_kind(
                    crate::error::ErrorKind::MissingCredentials,
                    crate::error::MISSING_CREDENTIALS_MESSAGE,
                ));
            }
            Ok(Err(crate::s3::credentials::CredsError::Provider(m))) => {
                return Err(Failure::from_error_kind(
                    crate::error::ErrorKind::CredentialsProvider,
                    format!("credential provider failed: {m}"),
                ));
            }
            Ok(Err(crate::s3::credentials::CredsError::Transient(m))) => {
                return Err(Failure::from_error_kind(
                    crate::error::ErrorKind::CredentialsTransient,
                    format!("credential provider failed transiently: {m}"),
                ));
            }
            Err(_) => {
                return Err(Failure::from_error_kind(
                    crate::error::ErrorKind::ClientConnectionTimeout,
                    "timed out resolving credentials",
                ));
            }
        }
    }

    // Run Fail-Closed S3 output preflight BEFORE touching source/target so an
    // idempotent `--resume` against an already-completed S3 prefix executes
    // zero source requests!
    let s3_output = if matches!(job.output, Output::S3(_)) {
        let mut s3_spec = match &job.output {
            Output::S3(s) => s.clone(),
            _ => unreachable!(),
        };
        let preflight = open_s3_output(&shared, &mut s3_spec, job, cfg, g_state).await?;
        if let Output::S3(slot) = &mut job.output {
            *slot = s3_spec;
        }
        match preflight {
            S3Preflight::AlreadyCompleted(stored) => {
                return Ok(RunListingOutcome::AlreadyCompleted(stored));
            }
            S3Preflight::Fresh(out) => {
                out.set_run_tag(job.run_tag.clone());
                Some(out)
            }
            S3Preflight::Resumed(out, cp) => {
                let cp = *cp;
                // Keep a fresh, unique attempt tag for THIS execution's newly
                // written parts (`part-<attempt_tag>-NNNNN.parquet`) while
                // historical chunks in `cp` retain their original `part_name`.
                // Two concurrent `--resume` processes can never overwrite or
                // delete each other's (or historical) Parquet parts.
                while job.run_tag == cp.run_tag {
                    job.run_tag = crate::checkpoint::generate_run_tag();
                }
                job.first_part = cp.fold().next_part_index;
                out.set_run_tag(job.run_tag.clone());
                job.resume_from = Some(cp);
                Some(out)
            }
        }
    } else {
        None
    };

    let timeout = cfg.s3.operation_timeout_secs;
    let (source_region, target_region) = match &mut job.target {
        None => {
            let sr = resolve_region(&shared, &job.source, timeout, Some(g_state)).await?;
            probe_custom_endpoint_path_style(&shared, &mut job.source, &sr, timeout, Some(g_state))
                .await?;
            (sr, None)
        }
        Some(target) => {
            let (s, t) = tokio::join!(
                resolve_region(&shared, &job.source, timeout, Some(g_state)),
                resolve_region(&shared, target, timeout, Some(g_state))
            );
            let sr = s?;
            let tr = t?;
            let (ps, pt) = tokio::join!(
                probe_custom_endpoint_path_style(
                    &shared,
                    &mut job.source,
                    &sr,
                    timeout,
                    Some(g_state)
                ),
                probe_custom_endpoint_path_style(&shared, target, &tr, timeout, Some(g_state))
            );
            ps?;
            pt?;
            (sr, Some(tr))
        }
    };

    let sink = match &job.output {
        Output::Dir(dir) => Some(PartSink::Dir {
            dir: dir.clone(),
            run_tag: job.run_tag.clone(),
        }),
        Output::S3(_) => s3_output.clone().map(PartSink::S3),
        _ => None,
    };
    let is_express = crate::s3::parse_s3_express_az_id(&job.source.url.bucket).is_some();
    let express_dir_tree = job.uses_express_dir_tree();
    let initial_seq = job.resume_from.as_ref().map_or(0, |cp| cp.seq);
    let existing_chunks = job
        .resume_from
        .as_ref()
        .map_or_else(Vec::new, |cp| cp.chunks.clone());
    let wal = if is_express && !express_dir_tree {
        // Single-chain S3 Express listings cannot resume mid-stream (no `start-after`).
        None
    } else {
        match &job.output {
            Output::Dir(dir) => Some(Arc::new(
                crate::checkpoint::WalCommitter::new(
                    dir.clone(),
                    job.run_tag.clone(),
                    job.identity(),
                    job.first_part,
                    initial_seq,
                    existing_chunks,
                    crate::checkpoint::wal_part_rows_from_env(),
                )
                .with_express_dir_tree(express_dir_tree),
            )),
            Output::S3(_) => Some(Arc::new(
                crate::checkpoint::WalCommitter::new_s3(
                    job.run_tag.clone(),
                    job.identity(),
                    job.first_part,
                    initial_seq,
                    existing_chunks,
                    crate::s3_output::s3_part_rows_from_env(),
                )
                .with_express_dir_tree(express_dir_tree),
            )),
            _ => None,
        }
    };
    if g_state.is_quit() {
        return Err(Failure::interrupted("interrupted by a signal"));
    }
    let trace = open_trace(job)?;
    let contexts = Contexts {
        job,
        cfg,
        shared: &shared,
        trace: trace.clone(),
        g_state,
        sink,
        wal: wal.clone(),
    };
    info!(
        "s3tl v{}: {} {} (region {}), concurrency {}",
        env!("CARGO_PKG_VERSION"),
        if job.mode == RunMode::BiDir {
            "diff"
        } else {
            "list"
        },
        job.source.url.url(),
        source_region,
        job.concurrency
    );

    let mut set = tokio::task::JoinSet::new();
    let mut refused_heads = None;
    let (resume_slot, windows) = match (&job.target, &target_region) {
        (Some(target), Some(t_region)) => {
            let (refused, slot, windows) =
                spawn_diff(&mut set, &contexts, &source_region, target, t_region).await;
            refused_heads = refused;
            (slot, windows)
        }
        _ => {
            let (slot, windows) = spawn_list(&mut set, &contexts, &source_region).await;
            (Some(slot), windows)
        }
    };
    let mon_ctx = core::MonContext::new(g_state.clone());
    set.spawn(async move { mon::mon_task(mon_ctx).await });

    // Optional 1 Hz zero-noise progress reporter:
    // - TTY stderr (never when stdout is `-o -` or stderr is piped/redirected): single-line `\r` status cleared on exit.
    // - `--trace`: emits 1 compact `progress` JSONL heartbeat per second.
    let progress_stop = Arc::new(AtomicBool::new(false));
    let progress_handle = spawn_progress_reporter(
        g_state.clone(),
        windows.clone(),
        trace.clone(),
        !matches!(job.output, Output::Stdout),
        Arc::clone(&progress_stop),
    );

    join_all(&mut set, g_state).await;
    progress_stop.store(true, Ordering::Release);
    if let Some(h) = progress_handle {
        let _ = h.await;
    }

    Ok(RunListingOutcome::Listed(Listing {
        source_region,
        target_region,
        refused_heads,
        resume_slot,
        s3_output,
        wal,
        windows,
        rt: tokio::runtime::Handle::current(),
    }))
}

fn spawn_progress_reporter(
    g_state: core::GlobalState,
    windows: Vec<Arc<crate::window::Window>>,
    trace: Option<Arc<dyn trace::S3TraceWriter>>,
    allow_tty_stderr: bool,
    stop: Arc<AtomicBool>,
) -> Option<tokio::task::JoinHandle<()>> {
    use std::io::IsTerminal as _;
    let show_tty = allow_tty_stderr && std::io::stderr().is_terminal();
    if !show_tty && trace.is_none() {
        return None;
    }
    Some(tokio::spawn(async move {
        let started = Instant::now();
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        tick.tick().await; // skip immediate t=0 tick
        let mut printed_tty = false;
        while !stop.load(Ordering::Acquire) && !g_state.is_quit() {
            tokio::select! {
                biased;
                _ = g_state.quit_signalled() => break,
                _ = tick.tick() => {}
            }
            if stop.load(Ordering::Acquire) {
                break;
            }
            let elapsed = started.elapsed().as_secs_f64().max(0.001);
            let w = crate::window::aggregate_stats(&windows);
            let req_s = (w.list_requests + w.probes) as f64 / elapsed;
            if let Some(t) = &trace {
                t.record_progress(
                    (elapsed * 1000.0) as u64,
                    w.list_requests,
                    w.probes,
                    w.peak_concurrency,
                    g_state.segments_started(),
                );
            }
            if show_tty {
                use std::io::Write as _;
                let line = format!(
                    "\r\x1b[2Ks3tl: {:.1}s | reqs {} (probes {}) | {:.0} req/s | segs {}",
                    elapsed,
                    w.list_requests,
                    w.probes,
                    req_s,
                    g_state.segments_started()
                );
                let mut err = std::io::stderr().lock();
                let _ = err.write_all(line.as_bytes());
                let _ = err.flush();
                printed_tty = true;
            }
        }
        if printed_tty {
            use std::io::Write as _;
            let mut err = std::io::stderr().lock();
            let _ = err.write_all(b"\r\x1b[2K");
            let _ = err.flush();
        }
    }))
}

enum S3Preflight {
    Fresh(Arc<S3Output>),
    Resumed(Arc<S3Output>, Box<Checkpoint>),
    AlreadyCompleted(String),
}

/// Fail-Closed preflight for `-o s3://bucket/prefix/`:
/// - Without `--resume`: prefix must be empty (on `403` no-ListBucket, falls back
///   to Fail-Closed `HEAD _manifest.json` & `HEAD _checkpoint`; rejects any error).
/// - With `--resume`: 100% idempotent across empty/orphan-only (`Fresh`),
///   matching `_checkpoint` (`Resumed`), matching `_manifest.json` (`AlreadyCompleted`
///   with 0 source requests), and mismatched fingerprint (`usage.resume_mismatch`).
async fn open_s3_output(
    shared: &crate::s3::S3Shared,
    spec: &mut SideSpec,
    job: &Job,
    cfg: &EngineConfig,
    g_state: &core::GlobalState,
) -> Result<S3Preflight, Failure> {
    let timeout = cfg.s3.operation_timeout_secs;
    let region = resolve_region(shared, spec, timeout, Some(g_state)).await?;
    probe_custom_endpoint_path_style(shared, spec, &region, timeout, Some(g_state)).await?;
    let client = crate::tasks_s3::build_s3_client_with_session_mode(
        shared,
        &spec.url.bucket,
        Some(&region),
        spec.endpoint.as_deref(),
        spec.path_style,
        crate::s3::ExpressSessionMode::ReadWrite,
    );
    let out = S3Output::new_with_retry(
        client,
        &spec.url.bucket,
        &spec.url.prefix,
        timeout,
        cfg.output.upload_part_bytes,
        cfg.s3.max_attempts,
        cfg.s3.initial_backoff_secs,
    );
    out.set_quit_signal(g_state.quit_flag(), g_state.quit_notify());

    let map_err = |g_state: &core::GlobalState,
                   (kind, message): (crate::error::ErrorKind, String)| {
        if g_state.is_quit() {
            Failure::interrupted("interrupted by a signal")
        } else if kind != crate::error::ErrorKind::Unknown {
            Failure::from_error_kind(kind, message).stage("sink")
        } else {
            Failure::output(message)
        }
    };

    match out.list_sample_keys(16).await {
        Ok(keys) => {
            let prefix_len = if spec.url.prefix.is_empty() || spec.url.prefix.ends_with('/') {
                spec.url.prefix.len()
            } else {
                spec.url.prefix.len() + 1
            };
            let has_non_temp = keys.iter().any(|k| {
                let rel = k.get(prefix_len..).unwrap_or(k.as_str());
                !crate::checkpoint::is_temp_control_file(rel)
            });
            if !has_non_temp {
                return Ok(S3Preflight::Fresh(out));
            }
            if !job.resume_requested {
                let has_cp = keys.iter().any(|k| {
                    let rel = k.get(prefix_len..).unwrap_or(k.as_str());
                    rel == crate::checkpoint::CHECKPOINT_FILE
                });
                let f = Failure::usage(
                    "usage.output_not_empty",
                    format!("output '{}' is not empty", out.root_url()),
                );
                return Err(if has_cp {
                    f.hint("it holds an interrupted run: add --resume to continue it")
                } else {
                    f.hint("write to a new prefix, or delete the objects under this one")
                });
            }
            resolve_s3_resume(out, job, g_state).await
        }
        Err((crate::error::ErrorKind::AccessDenied, list_msg)) => {
            // Write-only / no-ListBucket output bucket: fall back to Fail-Closed
            // HEAD probes on `_manifest.json` and `_checkpoint`. If HEAD also
            // fails with AccessDenied, preserve the descriptive ListObjectsV2 error.
            let has_manifest = match out
                .head_control_object(crate::checkpoint::MANIFEST_FILE)
                .await
            {
                Ok(v) => v,
                Err((crate::error::ErrorKind::AccessDenied, _)) => {
                    return Err(map_err(
                        g_state,
                        (crate::error::ErrorKind::AccessDenied, list_msg),
                    ));
                }
                Err(e) => return Err(map_err(g_state, e)),
            };
            let has_cp = match out
                .head_control_object(crate::checkpoint::CHECKPOINT_FILE)
                .await
            {
                Ok(v) => v,
                Err((crate::error::ErrorKind::AccessDenied, _)) => {
                    return Err(map_err(
                        g_state,
                        (crate::error::ErrorKind::AccessDenied, list_msg),
                    ));
                }
                Err(e) => return Err(map_err(g_state, e)),
            };
            if !has_manifest && !has_cp {
                return Ok(S3Preflight::Fresh(out));
            }
            if !job.resume_requested {
                let f = Failure::usage(
                    "usage.output_not_empty",
                    format!(
                        "output '{}' already contains a dataset or checkpoint",
                        out.root_url()
                    ),
                );
                return Err(if has_cp {
                    f.hint("it holds an interrupted run: add --resume to continue it")
                } else {
                    f.hint("write to a new prefix, or add --resume to verify completion")
                });
            }
            resolve_s3_resume(out, job, g_state).await
        }
        Err(e) => Err(map_err(g_state, e)),
    }
}

async fn resolve_s3_resume(
    out: Arc<S3Output>,
    job: &Job,
    g_state: &core::GlobalState,
) -> Result<S3Preflight, Failure> {
    const MAX_CONTROL_BYTES: usize = 16 * 1024 * 1024;
    let map_err = |(kind, message): (crate::error::ErrorKind, String)| {
        if g_state.is_quit() {
            Failure::interrupted("interrupted by a signal")
        } else if kind != crate::error::ErrorKind::Unknown {
            Failure::from_error_kind(kind, message).stage("sink")
        } else {
            Failure::output(message)
        }
    };
    let identity = job.identity();

    // 1. Check `_checkpoint` first (interrupted or rotated in-progress run).
    if let Some((cp_bytes, cp_etag)) = out
        .get_control_object_with_etag(crate::checkpoint::CHECKPOINT_FILE, MAX_CONTROL_BYTES)
        .await
        .map_err(map_err)?
    {
        return match Checkpoint::parse_bytes(&cp_bytes, &identity) {
            Ok(cp) => {
                out.set_checkpoint_etag(cp_etag);
                Ok(S3Preflight::Resumed(out, Box::new(cp)))
            }
            Err(crate::checkpoint::CheckpointError::Mismatch(fields)) => Err(Failure::usage(
                "usage.checkpoint_mismatch",
                format!(
                    "'{}': checkpoint belongs to a different run (differs in {})",
                    out.root_url(),
                    fields.join("; ")
                ),
            )
            .hint("resume with the same S3 URL, endpoint and options as the interrupted run")),
            Err(e) => Err(Failure::usage(
                "usage.checkpoint_unreadable",
                format!("'{}': {}", out.root_url(), e),
            )
            .hint("the S3 checkpoint is damaged: write to a new prefix")),
        };
    }

    // 2. Check `_manifest.json` (completed dataset).
    if let Some(manifest_bytes) = out
        .get_control_object(crate::checkpoint::MANIFEST_FILE, MAX_CONTROL_BYTES)
        .await
        .map_err(map_err)?
    {
        let Ok(text) = std::str::from_utf8(&manifest_bytes) else {
            return Err(Failure::usage(
                "usage.checkpoint_unreadable",
                format!(
                    "'{}': {} is not valid UTF-8",
                    out.root_url(),
                    crate::checkpoint::MANIFEST_FILE
                ),
            ));
        };
        return match super::job::check_manifest_matches(text, &identity, job) {
            super::job::ManifestMatch::Same(stored) => Ok(S3Preflight::AlreadyCompleted(stored)),
            super::job::ManifestMatch::Other(differ) => Err(Failure::usage(
                "usage.checkpoint_mismatch",
                format!(
                    "'{}' holds a completed dataset of a different run ({})",
                    out.root_url(),
                    differ.join("; ")
                ),
            )
            .hint("use a new S3 prefix or pass matching source/options")),
            super::job::ManifestMatch::Missing => Err(Failure::usage(
                "usage.checkpoint_unreadable",
                format!(
                    "'{}' contains an unreadable or incomplete {}",
                    out.root_url(),
                    crate::checkpoint::MANIFEST_FILE
                ),
            )
            .hint("write to a new S3 prefix")),
        };
    }

    // 3. Neither `_checkpoint` nor `_manifest.json` exists, yet non-temp objects exist.
    Err(Failure::usage(
        "usage.output_not_empty",
        format!(
            "output '{}' is not empty and has no {} or {}",
            out.root_url(),
            crate::checkpoint::CHECKPOINT_FILE,
            crate::checkpoint::MANIFEST_FILE
        ),
    )
    .hint("write to a new S3 prefix or remove unrelated objects"))
}

/// The segments a list run starts with, and the startup discovery still to
/// come: a checkpoint's ranges when resuming; otherwise one segment over
/// the whole range that lists at once, while discovery runs alongside and
/// hands its boundaries to the reactor as cuts (`LateBoundaries`). Waiting
/// for discovery first cost 6 to 17 round trips before the first object —
/// about half the run for a bucket of a million keys.
fn list_partition(
    contexts: &Contexts<'_>,
    region: &str,
    window: &Arc<crate::window::Window>,
    head_progress: Option<Arc<core::HeadProgress>>,
) -> (core::KeySpaceHints, Option<tasks_s3::LateBoundaries>) {
    let job = contexts.job;
    if let Some(cp) = &job.resume_from {
        info!("Resuming: {} key range(s) left to list", cp.remaining.len());
        return (core::KeySpaceHints::from_ranges(&cp.remaining), None);
    }
    if job.partitioning() == super::job::Partitioning::DirectoryTree {
        return (
            core::KeySpaceHints::from_ranges(&[crate::checkpoint::ResumeRange {
                start_after: String::new(),
                end: None,
                prefix: Some(job.source.url.prefix.clone()),
                end_exclusive: false,
            }]),
            None,
        );
    }
    if job.partitioning() != super::job::Partitioning::StartupDiscovery {
        return (core::KeySpaceHints::new_from(&[]), None);
    }
    let client = crate::tasks_s3::build_s3_client(
        contexts.shared,
        &job.source.url.bucket,
        Some(region),
        job.source.endpoint.as_deref(),
        job.source.path_style,
    );
    let bucket = job.source.url.bucket.clone();
    let prefix = job.source.url.prefix.clone();
    let cfg = contexts.cfg.clone();
    let g_state = contexts.g_state.clone();
    let (max_keys, versions) = (job.max_keys, job.versions);
    let window = Arc::clone(window);
    let (structural, flat) = startup::startup_targets(job.concurrency);
    let discovery = tasks_s3::LateBoundaries::new(|early| async move {
        let batch = startup::startup_boundaries(
            &client,
            &bucket,
            &prefix,
            &cfg,
            max_keys,
            &g_state,
            &window,
            Some(&early),
            structural,
            flat,
            versions,
            true,
            head_progress.as_deref(),
        )
        .await
        .unwrap_or_default();
        info!(
            "Startup discovery: {} boundaries{}",
            batch.boundaries.len(),
            if batch.exact_leaf_prefixes {
                " (exact leaf prefixes)"
            } else {
                ""
            }
        );
        batch
    });
    (core::KeySpaceHints::new_from(&[]), Some(discovery))
}

/// A side's request window: capped at `-c`, or, without it, raised to the
/// endpoint's latency (`window::open_auto_with_trace`).
fn open_window(
    job: &Job,
    trace: Option<Arc<dyn trace::S3TraceWriter>>,
) -> Arc<crate::window::Window> {
    if job.auto_concurrency {
        crate::window::open_auto_with_trace(crate::window::AUTO_CEILING, trace)
    } else {
        crate::window::open_with_trace(job.concurrency, trace)
    }
}

/// Most segments a side runs at once: `-c`, or the automatic ceiling (the
/// window decides how many of them send requests).
fn concurrency_ceiling(job: &Job) -> usize {
    if job.auto_concurrency {
        crate::window::AUTO_CEILING
    } else {
        job.concurrency
    }
}

async fn spawn_list(
    set: &mut tokio::task::JoinSet<()>,
    contexts: &Contexts<'_>,
    region: &str,
) -> (ResumeSlot, Vec<Arc<crate::window::Window>>) {
    let job = contexts.job;
    let window = open_window(job, contexts.trace.clone());
    let head_progress = Arc::new(core::HeadProgress::default());
    let (hints, late) = list_partition(contexts, region, &window, Some(Arc::clone(&head_progress)));
    let (tx, rx) = tokio::sync::mpsc::channel::<Batch>(contexts.cfg.channel.capacity);
    let mut task_ctx = contexts.side(
        &job.source,
        region,
        tx,
        core::S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE,
        &window,
    );
    task_ctx.express_dir_tree = job.uses_express_dir_tree();
    task_ctx.head_progress = Some(head_progress);
    let resume_slot = task_ctx.resume_progress.clone();
    let prefix = job.source.url.prefix.clone();
    let concurrency = concurrency_ceiling(job);
    // Mark worker tasks active before spawning monitor so mon_task never
    // observes an empty running mask without needing a startup barrier.
    task_ctx.start();
    let data_ctx = core::DataMapContext::new(rx, contexts.g_state.clone());
    data_ctx.start();
    let wal_reactor = contexts.wal.clone();
    set.spawn(async move {
        tasks_s3::flat_list_main_task(&task_ctx, &prefix, concurrency, hints, late, wal_reactor)
            .await
    });

    match &job.output {
        Output::None => {
            set.spawn(async move { data_map::data_map_task_list_summary_only(data_ctx).await });
        }
        Output::Stdout => {
            set.spawn(async move { data_map::data_map_task_list_stdout(data_ctx).await });
        }
        Output::Dir(_) | Output::S3(_) => {
            let sink = contexts.sink.clone().expect("a Parquet output has a sink");
            let first = job.first_part;
            let mut output = contexts.cfg.output.clone();
            output.versions = job.versions;
            let wal_writer = contexts.wal.clone();
            set.spawn(async move {
                data_map::data_map_task_list_streaming_with_wal(
                    data_ctx, sink, first, output, wal_writer,
                )
                .await
            });
        }
    }
    (resume_slot, vec![window])
}

async fn spawn_diff(
    set: &mut tokio::task::JoinSet<()>,
    contexts: &Contexts<'_>,
    source_region: &str,
    target: &SideSpec,
    target_region: &str,
) -> (
    Option<Arc<std::sync::atomic::AtomicUsize>>,
    Option<ResumeSlot>,
    Vec<Arc<crate::window::Window>>,
) {
    let job = contexts.job;
    // A resume continues after its checkpoint's key (a diff checkpoint
    // holds one range, to the end).
    let start = job
        .resume_from
        .as_ref()
        .and_then(|cp| cp.remaining.first())
        .map(|range| range.start_after.clone())
        .unwrap_or_default();
    // Both local `-o DIR` and S3 `-o s3://` datasets track resume progress.
    let progress = matches!(job.output, Output::Dir(_) | Output::S3(_))
        .then(|| Arc::new(data_map::DiffProgress::new(&job.source.url.prefix, &start)));
    let resume_slot: Option<ResumeSlot> = progress.as_ref().map(|_| Arc::default());
    // Each side lists from its first key at once, as one segment; paired
    // startup discovery runs alongside and splits that segment as boundaries
    // arrive (single-primary flat discovery when both sides are flat, merged
    // structural discovery otherwise). Each side keeps its own request window.
    let left_window = open_window(job, contexts.trace.clone());
    let right_window = open_window(job, contexts.trace.clone());
    let (left_prefix, right_prefix) = (job.source.url.prefix.clone(), target.url.prefix.clone());
    let key_map = tasks_s3::KeyMap::new(&left_prefix, &right_prefix);
    let left_start = (!start.is_empty()).then(|| start.clone());
    let right_start = left_start.as_deref().map(|k| key_map.to_right(k));
    let side_bounds = Arc::new(tasks_s3::DiffSideBounds::default());
    let discovery = startup::diff_boundaries_pair(
        startup::DiffDiscoverySide {
            bucket: job.source.url.bucket.clone(),
            region: source_region.to_string(),
            endpoint: job.source.endpoint.clone(),
            force_path_style: job.source.path_style,
            prefix: left_prefix.clone(),
            start_after: left_start,
            window: Arc::clone(&left_window),
        },
        startup::DiffDiscoverySide {
            bucket: target.url.bucket.clone(),
            region: target_region.to_string(),
            endpoint: target.endpoint.clone(),
            force_path_style: target.path_style,
            prefix: right_prefix.clone(),
            start_after: right_start,
            window: Arc::clone(&right_window),
        },
        key_map,
        contexts.cfg.clone(),
        job.no_auto_hints,
        job.max_keys,
        contexts.shared.clone(),
        contexts.g_state.clone(),
        Arc::clone(&side_bounds),
    );
    let ranges = Arc::new(
        data_map::RangeOrder::new(1)
            .with_page_budget(tasks_s3::DIFF_OUTPUT_BUDGET)
            .with_byte_budget(tasks_s3::DIFF_OUTPUT_BUDGET_BYTES),
    );
    let tally = Arc::new(std::sync::Mutex::new(data_map::DiffTally::default()));
    // Each range task takes its own channels.
    let (placeholder, _) = tokio::sync::mpsc::channel(1);
    let left_ctx = contexts.side(
        &job.source,
        source_region,
        placeholder.clone(),
        core::S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE,
        &left_window,
    );
    let right_ctx = contexts.side(
        target,
        target_region,
        placeholder,
        core::S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE,
        &right_window,
    );
    let (head_tx, head_rx) = tokio::sync::watch::channel(0usize);
    let concurrency = concurrency_ceiling(job);
    let right = tasks_s3::DiffRight {
        ctx: right_ctx,
        prefix: right_prefix,
        compare: job.compare,
        ranges: data_map::DiffRanges {
            order: Arc::clone(&ranges),
            head: None,
            tally: Arc::clone(&tally),
            progress: progress.clone(),
        },
        side_bounds,
    };
    let g_state = contexts.g_state.clone();
    // Mark diff tasks active before spawning monitor (eliminates barrier).
    left_ctx.start();
    right.ctx.start();
    g_state.data_map_task_start();
    set.spawn(async move {
        tasks_s3::diff_ranges_task(
            &left_ctx,
            &left_prefix,
            &start,
            concurrency,
            right,
            Some(head_rx),
            Some(discovery),
        )
        .await
    });
    let ranges_input = data_map::DiffRanges {
        order: ranges,
        head: Some(head_tx),
        tally,
        progress,
    };
    let sink = contexts.sink.clone();
    let output = contexts.cfg.output.clone();
    let verifier = (job.compare == core::CompareMode::Checksum).then(|| {
        let side = |spec: &SideSpec, region: &str, window: &Arc<crate::window::Window>| {
            crate::checksum::Side {
                client: crate::tasks_s3::build_s3_client(
                    contexts.shared,
                    &spec.url.bucket,
                    Some(region),
                    spec.endpoint.as_deref(),
                    spec.path_style,
                ),
                bucket: spec.url.bucket.clone(),
                prefix: spec.url.prefix.clone(),
                window: Arc::clone(window),
            }
        };
        crate::checksum::verifier(
            side(&job.source, source_region, &left_window),
            side(target, target_region, &right_window),
            crate::checksum::Retry {
                max_attempts: contexts.cfg.s3.max_attempts,
                initial_backoff_secs: contexts.cfg.s3.initial_backoff_secs,
                timeout: std::time::Duration::from_secs(contexts.cfg.s3.operation_timeout_secs),
            },
            contexts.g_state.clone(),
        )
    });
    let (verifier, refused) = verifier.unzip();
    let options = data_map::DiffOptions {
        verifier,
        verify_concurrency: if job.auto_concurrency {
            0
        } else {
            job.concurrency
        },
    };
    let (part, slot) = (job.first_part, resume_slot.clone());
    let wal_diff = contexts.wal.clone();
    set.spawn(async move {
        data_map::data_map_task_diff_streaming_with_wal(
            g_state,
            ranges_input,
            sink,
            output,
            options,
            part,
            slot,
            wal_diff,
        )
        .await
    });
    (refused, resume_slot, vec![left_window, right_window])
}

/// Wait for every task. A panicking task is a fatal error (reported as an
/// internal error) and stops the run.
async fn join_all(set: &mut tokio::task::JoinSet<()>, g_state: &core::GlobalState) {
    while let Some(joined) = set.join_next().await {
        if let Err(e) = joined {
            if !e.is_cancelled() {
                log::error!("task panicked: {}", e);
                g_state.inc_fatal_error();
            }
            g_state.quit();
        }
    }
}

/// Make the temp parts of this run visible: fsync each, rename it to its
/// Run-Tag isolated final name `part-<run_tag>-NNNNN.parquet`, fsync the dir.
/// Returns `(published_paths, newly_committed_chunks)` where `newly_committed_chunks`
/// contains one sealed [`CommittedChunk`] per newly published part (plus any
/// zero-row equal-only diff progress chunk).
fn commit_parts_as_chunks(
    dir: &Path,
    run_tag: &str,
    parts: &[core::OutputPart],
    already_committed_indices: &std::collections::HashSet<usize>,
    allow_empty_part: bool,
    mut next_chunk_id: u64,
) -> Result<(Vec<PathBuf>, Vec<crate::checkpoint::CommittedChunk>), String> {
    let has_committed =
        !already_committed_indices.is_empty() || !super::job::committed_parts(dir).is_empty();
    let total: usize = parts.iter().map(|p| p.rows).sum();
    let mut published: Vec<PathBuf> = Vec::new();
    let mut newly_published: Vec<PathBuf> = Vec::new();
    let mut new_chunks: Vec<crate::checkpoint::CommittedChunk> = Vec::new();

    for (i, part) in parts.iter().enumerate() {
        if already_committed_indices.contains(&part.index) {
            let target = dir.join(data_map::part_file_name(run_tag, part.index));
            if target.exists() {
                published.push(target);
            }
            continue;
        }
        let tmp = data_map::tmp_part_path(dir, run_tag, part.index);
        let name = data_map::part_file_name(run_tag, part.index);
        let target = dir.join(&name);

        let keep_file =
            part.rows > 0 || (allow_empty_part && total == 0 && !has_committed && i == 0);
        if !keep_file {
            let _ = std::fs::remove_file(&tmp);
            // Zero-row equal-only diff progress delta: record a zero-row chunk so
            // `diff.equal` and `objects` fold losslessly across `--resume`.
            if part.objects > 0 || !part.diff.is_zero() {
                let cid = next_chunk_id;
                next_chunk_id = next_chunk_id.saturating_add(1);
                new_chunks.push(crate::checkpoint::CommittedChunk::from_output_part(
                    cid,
                    part,
                    String::new(),
                    0,
                ));
            }
            continue;
        }
        let file_bytes = match (|| -> std::io::Result<u64> {
            let file = std::fs::File::open(&tmp)?;
            file.sync_all()?;
            let len = file.metadata()?.len();
            drop(file);
            std::fs::rename(&tmp, &target)?;
            Ok(len)
        })() {
            Ok(len) => len,
            Err(e) => {
                unpublish(dir, &newly_published);
                return Err(format!("cannot commit {}: {}", tmp.display(), e));
            }
        };
        newly_published.push(target.clone());
        published.push(target);
        let cid = next_chunk_id;
        next_chunk_id = next_chunk_id.saturating_add(1);
        new_chunks.push(crate::checkpoint::CommittedChunk::from_output_part(
            cid, part, name, file_bytes,
        ));
    }
    if let Err(e) = crate::utils::sync_dir(dir) {
        unpublish(dir, &newly_published);
        return Err(format!("cannot sync {}: {}", dir.display(), e));
    }
    Ok((published, new_chunks))
}

fn unpublish(dir: &Path, published: &[PathBuf]) {
    for path in published {
        let _ = std::fs::remove_file(path);
    }
    let _ = crate::utils::sync_dir(dir);
}

fn remove_temp_parts(dir: &Path, run_tag: &str, parts: &[core::OutputPart]) {
    for part in parts {
        let _ = std::fs::remove_file(data_map::tmp_part_path(dir, run_tag, part.index));
    }
}

fn cleanup_failed_output(job: &mut Job, parts: &[core::OutputPart]) {
    let Some(dir) = job.output.dir().map(Path::to_path_buf) else {
        return;
    };
    remove_temp_parts(&dir, &job.run_tag, parts);
    if !Checkpoint::path(&dir).exists() {
        super::job::remove_stale_temp_parts(&dir);
    }
    if job.creates_dir {
        if let Some(lock) = job.dir_lock.take() {
            lock.release_and_remove();
        }
        let _ = std::fs::remove_dir(&dir);
    }
}

/// Convert folded ledger files into [`FileInfo`] paths rooted in `dir` or `s3_root`.
fn folded_files_for_local(dir: &Path, folded: &crate::checkpoint::FoldedLedger) -> Vec<FileInfo> {
    folded
        .files
        .iter()
        .map(|f| FileInfo {
            path: dir.join(&f.part_name).display().to_string(),
            rows: f.rows,
            bytes: f.file_bytes,
            min_key: f.min_key.clone(),
            max_key: f.max_key.clone(),
        })
        .collect()
}

fn folded_files_for_s3(out: &S3Output, folded: &crate::checkpoint::FoldedLedger) -> Vec<FileInfo> {
    folded
        .files
        .iter()
        .map(|f| FileInfo {
            path: out.url_for_name(&f.part_name),
            rows: f.rows,
            bytes: f.file_bytes,
            min_key: f.min_key.clone(),
            max_key: f.max_key.clone(),
        })
        .collect()
}

/// Abstract side-effect boundary for local `-o DIR` dataset commit and rollback
/// so [`finalize_local`] can be verified under deterministic fault injection.
trait LocalCommitOps {
    fn commit_parts(
        &mut self,
        dir: &Path,
        run_tag: &str,
        parts: &[core::OutputPart],
        already_committed: &std::collections::HashSet<usize>,
        allow_empty_part: bool,
        next_chunk_id: u64,
    ) -> Result<(Vec<PathBuf>, Vec<crate::checkpoint::CommittedChunk>), String>;
    fn unpublish(&mut self, dir: &Path, published: &[PathBuf]);
    fn rollback_wal(&mut self) -> crate::checkpoint::RollbackOutcome;
    fn close_wal_handle(&mut self);
    fn next_wal_seq(&self, fallback: u64) -> u64;
    fn load_checkpoint(
        &self,
        dir: &Path,
        identity: &crate::checkpoint::CheckpointIdentity,
    ) -> Option<Checkpoint>;
    fn save_checkpoint(
        &mut self,
        dir: &Path,
        run_tag: String,
        identity: crate::checkpoint::CheckpointIdentity,
        chunks: Vec<crate::checkpoint::CommittedChunk>,
        remaining: Vec<crate::checkpoint::ResumeRange>,
        seq: u64,
    ) -> Result<Checkpoint, String>;
    fn remove_checkpoint(
        &mut self,
        dir: &Path,
    ) -> Result<crate::checkpoint::WalRemoveOutcome, String>;
    fn write_manifest(
        &mut self,
        dir: &Path,
        result: &RunResult,
        run_tag: &str,
        identity: &crate::checkpoint::CheckpointIdentity,
    ) -> Result<(), String>;
    fn remove_manifest_file(&mut self, dir: &Path);
    fn remove_temp_parts(&mut self, dir: &Path, run_tag: &str, parts: &[core::OutputPart]);
    fn cleanup_empty_created_dir(&mut self, dir: &Path);
}

struct RealLocalCommitOps<'a> {
    wal: Option<&'a crate::checkpoint::WalCommitter>,
    creates_dir: bool,
    dir_lock: &'a mut Option<crate::checkpoint::DirLock>,
}

impl LocalCommitOps for RealLocalCommitOps<'_> {
    fn commit_parts(
        &mut self,
        dir: &Path,
        run_tag: &str,
        parts: &[core::OutputPart],
        already_committed: &std::collections::HashSet<usize>,
        allow_empty_part: bool,
        next_chunk_id: u64,
    ) -> Result<(Vec<PathBuf>, Vec<crate::checkpoint::CommittedChunk>), String> {
        commit_parts_as_chunks(
            dir,
            run_tag,
            parts,
            already_committed,
            allow_empty_part,
            next_chunk_id,
        )
    }

    fn unpublish(&mut self, dir: &Path, published: &[PathBuf]) {
        if !published.is_empty() {
            unpublish(dir, published);
        }
    }

    fn rollback_wal(&mut self) -> crate::checkpoint::RollbackOutcome {
        self.wal
            .map_or(crate::checkpoint::RollbackOutcome::Reverted, |w| {
                w.rollback()
            })
    }

    fn close_wal_handle(&mut self) {
        if let Some(wal) = self.wal {
            wal.close_wal_handle();
        }
    }

    fn next_wal_seq(&self, fallback: u64) -> u64 {
        self.wal.map_or(fallback, |w| w.next_seq())
    }

    fn load_checkpoint(
        &self,
        dir: &Path,
        identity: &crate::checkpoint::CheckpointIdentity,
    ) -> Option<Checkpoint> {
        Checkpoint::load(dir, identity).ok()
    }

    fn save_checkpoint(
        &mut self,
        dir: &Path,
        run_tag: String,
        identity: crate::checkpoint::CheckpointIdentity,
        chunks: Vec<crate::checkpoint::CommittedChunk>,
        remaining: Vec<crate::checkpoint::ResumeRange>,
        seq: u64,
    ) -> Result<Checkpoint, String> {
        let cp = Checkpoint::new(run_tag, identity, chunks, remaining).with_seq(seq);
        cp.save(dir)?;
        Ok(cp)
    }

    fn remove_checkpoint(
        &mut self,
        dir: &Path,
    ) -> Result<crate::checkpoint::WalRemoveOutcome, String> {
        Checkpoint::remove(dir)
    }

    fn write_manifest(
        &mut self,
        dir: &Path,
        result: &RunResult,
        run_tag: &str,
        identity: &crate::checkpoint::CheckpointIdentity,
    ) -> Result<(), String> {
        let meta = (run_tag.to_string(), identity.clone());
        super::write_result_file(dir, result, Some(&meta)).map_err(|e| e.to_string())
    }

    fn remove_manifest_file(&mut self, dir: &Path) {
        let _ = std::fs::remove_file(dir.join(super::RESULT_FILE));
    }

    fn remove_temp_parts(&mut self, dir: &Path, run_tag: &str, parts: &[core::OutputPart]) {
        if !parts.is_empty() {
            remove_temp_parts(dir, run_tag, parts);
        }
    }

    fn cleanup_empty_created_dir(&mut self, dir: &Path) {
        if self.creates_dir {
            if let Some(lock) = self.dir_lock.take() {
                lock.release_and_remove();
            }
            let _ = std::fs::remove_dir(dir);
        }
    }
}

#[derive(Debug)]
enum LocalRollback {
    Reverted(Option<Checkpoint>),
    Preserved(Checkpoint),
    Inconsistent,
}

fn rollback_local(
    ops: &mut impl LocalCommitOps,
    dir: &Path,
    run_tag: &str,
    identity: &crate::checkpoint::CheckpointIdentity,
    resumed: bool,
    published: &[PathBuf],
    temp_parts: &[core::OutputPart],
    premature_manifest_written: bool,
) -> LocalRollback {
    use crate::checkpoint::RollbackOutcome;
    if premature_manifest_written {
        ops.remove_manifest_file(dir);
    }
    match ops.rollback_wal() {
        RollbackOutcome::Reverted => {
            ops.unpublish(dir, published);
            ops.remove_temp_parts(dir, run_tag, temp_parts);
            if resumed {
                match ops.load_checkpoint(dir, identity) {
                    Some(prior) => LocalRollback::Reverted(Some(prior)),
                    None => LocalRollback::Inconsistent,
                }
            } else {
                ops.cleanup_empty_created_dir(dir);
                LocalRollback::Reverted(None)
            }
        }
        RollbackOutcome::PreservedWal => {
            ops.remove_temp_parts(dir, run_tag, temp_parts);
            if let Some(surviving) = ops.load_checkpoint(dir, identity) {
                let saved_names: std::collections::HashSet<String> =
                    surviving.committed_part_names().into_iter().collect();
                let extra: Vec<PathBuf> = published
                    .iter()
                    .filter(|p| {
                        p.file_name()
                            .and_then(|n| n.to_str())
                            .is_none_or(|name| !saved_names.contains(name))
                    })
                    .cloned()
                    .collect();
                ops.unpublish(dir, &extra);
                LocalRollback::Preserved(surviving)
            } else {
                LocalRollback::Inconsistent
            }
        }
        RollbackOutcome::Inconsistent => {
            ops.remove_temp_parts(dir, run_tag, temp_parts);
            LocalRollback::Inconsistent
        }
    }
}

#[derive(Debug)]
enum LocalCommitState {
    Resumable {
        checkpoint: Box<Checkpoint>,
        failure: Failure,
    },
    Discarded {
        prior_chunks: Vec<crate::checkpoint::CommittedChunk>,
        failure: Failure,
    },
}

struct RunProjectionInput<'a> {
    base_result: &'a RunResult,
    job_mode: RunMode,
    output_info: OutputInfo,
    dir: Option<&'a Path>,
    is_s3_output: bool,
    resumed: bool,
    resume_command: String,
    /// Summary data for non-Parquet runs (`-o -` / summary-only) or discarded fresh runs.
    plain_data: &'a core::DataSummary,
    prior_unverified: usize,
    elapsed_secs: f64,
    throttled: usize,
    timeouts: usize,
    window: &'a crate::window::WindowStats,
    segments_started: usize,
    refused_heads: usize,
}

enum DatasetProjection<'a> {
    /// Summary-only or `-o -` NDJSON (no chunk ledger).
    Plain {
        output_kept: bool,
        warnings: Vec<String>,
        failure: Option<Failure>,
    },
    /// Pure-folded from committed immutable chunks (both local `-o DIR` and S3 `-o s3://`).
    Ledger {
        chunks: &'a [crate::checkpoint::CommittedChunk],
        files: Vec<FileInfo>,
        checkpoint_left: Option<(String, usize)>,
        output_kept: bool,
        warnings: Vec<String>,
        failure: Option<Failure>,
    },
}

/// Single pure projection from final commit state into the `s3tl.result/2` [`RunResult`].
/// For Parquet runs (local or S3), every metric (`objects`, `folders`, `bytes`,
/// `diff`, `top_prefixes`, `output.files`, `output.rows`) comes exclusively from
/// `fold_chunks(chunks)`.
fn project_result(input: &RunProjectionInput<'_>, projection: DatasetProjection<'_>) -> RunResult {
    let mut result = input.base_result.clone();
    result.resume_state = if input.dir.is_some() || input.is_s3_output {
        Some(if input.resumed { "resumed" } else { "fresh" })
    } else {
        None
    };

    let (
        output_kept,
        output_files,
        output_rows,
        objects,
        folders,
        bytes,
        diff_counts,
        top_prefixes,
        checkpoint_left,
        emit_diff,
        extra_warnings,
        failure,
    ) = match projection {
        DatasetProjection::Plain {
            output_kept,
            warnings,
            failure,
        } => {
            let d = input.plain_data;
            let rows = if output_kept { d.rows_written } else { 0 };
            (
                output_kept,
                Vec::new(),
                rows,
                d.objects,
                d.folders,
                d.bytes,
                d.diff.unwrap_or_default(),
                d.top_prefixes.clone(),
                None,
                d.diff.is_some() || input.job_mode == RunMode::BiDir,
                warnings,
                failure,
            )
        }
        DatasetProjection::Ledger {
            chunks,
            files,
            checkpoint_left,
            output_kept,
            warnings,
            failure,
        } => {
            let folded = crate::checkpoint::fold_chunks(chunks);
            let rows = if output_kept { folded.total_rows } else { 0 };
            let top = if folded.top_prefixes.len() > 10 {
                folded.top_prefixes[..10].to_vec()
            } else {
                folded.top_prefixes
            };
            (
                output_kept,
                files,
                rows,
                folded.objects,
                folded.folders,
                folded.data_bytes,
                folded.diff,
                top,
                checkpoint_left,
                input.job_mode == RunMode::BiDir,
                warnings,
                failure,
            )
        }
    };

    let mut output = input.output_info.clone();
    output.files = output_files;
    output.rows = output_rows;
    result.output = Some(output);

    result.stats = Some(Stats {
        objects,
        folders,
        bytes,
        elapsed_secs: input.elapsed_secs,
        throttled: input.throttled,
        timeouts: input.timeouts,
        top_prefixes,
        requests: input.window.list_requests,
        probes: input.window.probes,
        hedged: input.window.hedged,
        head_requests: input.window.head_requests,
        segments: input.segments_started,
        avg_concurrency: (input.window.avg_concurrency * 10.0).round() / 10.0,
        peak_concurrency: input.window.peak_concurrency,
    });

    result.diff = emit_diff.then_some(diff_counts);
    result.warnings.extend(extra_warnings);

    if input.refused_heads > 0
        && output_kept
        && diff_counts.unverified > input.prior_unverified
        && failure
            .as_ref()
            .is_none_or(|f| f.error.code != "auth.access_denied")
    {
        result.warnings.push(format!(
            "--compare checksum: HeadObject was refused for {} object(s) whose bucket the \
             credentials can list (an object ACL, a policy on its prefix, SSE-C); \
             their pairs are counted in diff.unverified",
            input.refused_heads
        ));
    }

    if input.dir.is_some() || input.is_s3_output {
        result.resume = Some(match &checkpoint_left {
            Some((path, remaining)) => ResumeInfo {
                resumed: input.resumed,
                checkpoint: Some(path.clone()),
                remaining_ranges: *remaining,
            },
            None => ResumeInfo {
                resumed: input.resumed,
                checkpoint: None,
                remaining_ranges: 0,
            },
        });
    }
    if checkpoint_left.is_some() {
        result.resume_command = Some(input.resume_command.clone());
    }

    if let Some(mut f) = failure {
        if f.exit != ExitCode::Interrupted
            && let Some((_, remaining)) = &checkpoint_left
            && !f
                .error
                .hint
                .as_deref()
                .is_some_and(|h| h.contains("--resume"))
        {
            let then = format!(
                "then rerun the same command with --resume ({} key range(s) left)",
                remaining
            );
            let hint = match f.error.hint.take() {
                Some(fix) => format!("{}; {}", fix, then),
                None => then,
            };
            f = f.hint(hint);
        }
        if f.exit == ExitCode::Interrupted {
            f = match &checkpoint_left {
                Some((_, remaining)) => Failure::interrupted(format!(
                    "interrupted; {} key range(s) left: rerun with --resume",
                    remaining
                ))
                .recovery_action("resume")
                .hint("rerun the same command with --resume"),
                None if input.dir.is_some() => {
                    Failure::interrupted("interrupted; no checkpoint was saved")
                        .recovery_action("retry")
                }
                None if input.is_s3_output => {
                    Failure::interrupted("interrupted; nothing was committed to the S3 output")
                        .recovery_action("retry")
                        .hint("rerun the command")
                }
                None => Failure::interrupted("interrupted; the output is partial")
                    .recovery_action("retry"),
            };
        }
        result.fail(f);
    }

    result.check_probe_overhead_warning();
    result
}

fn state_from_rollback(
    rb: LocalRollback,
    prior_chunks: Vec<crate::checkpoint::CommittedChunk>,
    failure: Failure,
) -> LocalCommitState {
    match rb {
        LocalRollback::Reverted(Some(prior)) | LocalRollback::Preserved(prior) => {
            LocalCommitState::Resumable {
                checkpoint: Box::new(prior),
                failure,
            }
        }
        LocalRollback::Reverted(None) | LocalRollback::Inconsistent => {
            LocalCommitState::Discarded {
                prior_chunks,
                failure,
            }
        }
    }
}

struct LocalFinalizeContext<'a> {
    dir: &'a Path,
    run_tag: String,
    identity: crate::checkpoint::CheckpointIdentity,
    job_mode: RunMode,
    resumed: bool,
    prior_seq: Option<u64>,
    prior_chunks: Vec<crate::checkpoint::CommittedChunk>,
    committed_chunks_so_far: Vec<crate::checkpoint::CommittedChunk>,
    objects_plus_folders: usize,
    parts: &'a [core::OutputPart],
    progress: Option<ResumeProgress>,
}

fn preserve_surviving_wal_or_rollback(
    ops: &mut impl LocalCommitOps,
    ctx: &LocalFinalizeContext<'_>,
    failure: Failure,
) -> LocalCommitState {
    ops.close_wal_handle();
    ops.remove_temp_parts(ctx.dir, &ctx.run_tag, ctx.parts);
    if let Some(surviving) = ops.load_checkpoint(ctx.dir, &ctx.identity) {
        LocalCommitState::Resumable {
            checkpoint: Box::new(surviving),
            failure,
        }
    } else {
        let rb = rollback_local(
            ops,
            ctx.dir,
            &ctx.run_tag,
            &ctx.identity,
            ctx.resumed,
            &[],
            ctx.parts,
            false,
        );
        state_from_rollback(rb, ctx.prior_chunks.clone(), failure)
    }
}

fn finalize_local(
    ops: &mut impl LocalCommitOps,
    ctx: LocalFinalizeContext<'_>,
    proj_input: &RunProjectionInput<'_>,
    initial_failure: Option<Failure>,
) -> RunResult {
    let keep = match &initial_failure {
        None => true,
        Some(f) => {
            let stoppable = f.exit == ExitCode::Interrupted
                || matches!(f.exit, ExitCode::Retryable | ExitCode::Setup);
            match ctx.job_mode {
                RunMode::List => {
                    (f.exit == ExitCode::Interrupted || (stoppable && ctx.objects_plus_folders > 0))
                        && ctx.progress.is_some()
                }
                RunMode::BiDir => stoppable && ctx.progress.is_some(),
            }
        }
    };

    let already_committed: std::collections::HashSet<usize> = ctx
        .committed_chunks_so_far
        .iter()
        .filter(|c| !c.part_name.is_empty())
        .map(|c| c.part_index)
        .collect();
    let next_chunk_id = ctx
        .committed_chunks_so_far
        .iter()
        .map(|c| c.chunk_id.saturating_add(1))
        .max()
        .unwrap_or(1);

    let state = if !keep {
        let failure = initial_failure.expect("keep is always true when initial_failure is None");
        if failure.exit == ExitCode::Output {
            preserve_surviving_wal_or_rollback(ops, &ctx, failure)
        } else {
            let rb = rollback_local(
                ops,
                ctx.dir,
                &ctx.run_tag,
                &ctx.identity,
                ctx.resumed,
                &[],
                ctx.parts,
                false,
            );
            state_from_rollback(rb, ctx.prior_chunks.clone(), failure)
        }
    } else {
        match ops.commit_parts(
            ctx.dir,
            &ctx.run_tag,
            ctx.parts,
            &already_committed,
            initial_failure.is_none(),
            next_chunk_id,
        ) {
            Err(e) => preserve_surviving_wal_or_rollback(ops, &ctx, Failure::output(e)),
            Ok((published, new_chunks)) => {
                let mut all_chunks = ctx.committed_chunks_so_far.clone();
                all_chunks.extend(new_chunks);
                match initial_failure {
                    None => {
                        let folded = crate::checkpoint::fold_chunks(&all_chunks);
                        let committed_result = project_result(
                            proj_input,
                            DatasetProjection::Ledger {
                                chunks: &all_chunks,
                                files: folded_files_for_local(ctx.dir, &folded),
                                checkpoint_left: None,
                                output_kept: true,
                                warnings: Vec::new(),
                                failure: None,
                            },
                        );
                        match ops.write_manifest(
                            ctx.dir,
                            &committed_result,
                            &ctx.run_tag,
                            &ctx.identity,
                        ) {
                            Err(e) => {
                                let rb = rollback_local(
                                    ops,
                                    ctx.dir,
                                    &ctx.run_tag,
                                    &ctx.identity,
                                    ctx.resumed,
                                    &published,
                                    &[],
                                    false,
                                );
                                let failure = Failure::output(format!(
                                    "cannot write {}: {}",
                                    super::RESULT_FILE,
                                    e
                                ));
                                state_from_rollback(rb, ctx.prior_chunks.clone(), failure)
                            }
                            Ok(()) => {
                                ops.close_wal_handle();
                                match ops.remove_checkpoint(ctx.dir) {
                                    Ok(crate::checkpoint::WalRemoveOutcome::Removed) => {
                                        return committed_result;
                                    }
                                    Ok(crate::checkpoint::WalRemoveOutcome::RemovedSyncFailed(
                                        e,
                                    )) => {
                                        let warning = format!(
                                            "checkpoint removed but syncing output directory failed ({e})"
                                        );
                                        let warned_result = project_result(
                                            proj_input,
                                            DatasetProjection::Ledger {
                                                chunks: &all_chunks,
                                                files: folded_files_for_local(ctx.dir, &folded),
                                                checkpoint_left: None,
                                                output_kept: true,
                                                warnings: vec![warning],
                                                failure: None,
                                            },
                                        );
                                        let _ = ops.write_manifest(
                                            ctx.dir,
                                            &warned_result,
                                            &ctx.run_tag,
                                            &ctx.identity,
                                        );
                                        return warned_result;
                                    }
                                    Err(e) => {
                                        let rb = rollback_local(
                                            ops,
                                            ctx.dir,
                                            &ctx.run_tag,
                                            &ctx.identity,
                                            ctx.resumed,
                                            &published,
                                            &[],
                                            true,
                                        );
                                        let failure = Failure::output(format!(
                                            "the listing finished but its checkpoint could not be removed ({})",
                                            e
                                        ));
                                        state_from_rollback(rb, ctx.prior_chunks.clone(), failure)
                                    }
                                }
                            }
                        }
                    }
                    Some(run_failure) => {
                        let saved = match ctx.progress {
                            Some(progress) => {
                                let fallback_seq = ctx.prior_seq.map_or(1, |s| s.saturating_add(1));
                                let next_seq = ops.next_wal_seq(fallback_seq);
                                ops.close_wal_handle();
                                ops.save_checkpoint(
                                    ctx.dir,
                                    ctx.run_tag.clone(),
                                    ctx.identity.clone(),
                                    all_chunks,
                                    progress.remaining,
                                    next_seq,
                                )
                            }
                            None => Err("no resume progress was recorded".to_string()),
                        };
                        match saved {
                            Ok(cp) => LocalCommitState::Resumable {
                                checkpoint: Box::new(cp),
                                failure: run_failure,
                            },
                            Err(e) => {
                                let rb = rollback_local(
                                    ops,
                                    ctx.dir,
                                    &ctx.run_tag,
                                    &ctx.identity,
                                    ctx.resumed,
                                    &published,
                                    &[],
                                    false,
                                );
                                let failure = Failure::output(format!(
                                    "the run stopped, and the checkpoint could not be saved ({})",
                                    e
                                ));
                                state_from_rollback(rb, ctx.prior_chunks.clone(), failure)
                            }
                        }
                    }
                }
            }
        }
    };

    match state {
        LocalCommitState::Resumable {
            checkpoint,
            failure,
        } => {
            let folded = checkpoint.fold();
            let cp_left = Some((
                Checkpoint::path(ctx.dir).display().to_string(),
                checkpoint.remaining.len(),
            ));
            project_result(
                proj_input,
                DatasetProjection::Ledger {
                    chunks: &checkpoint.chunks,
                    files: folded_files_for_local(ctx.dir, &folded),
                    checkpoint_left: cp_left,
                    output_kept: true,
                    warnings: Vec::new(),
                    failure: Some(failure),
                },
            )
        }
        LocalCommitState::Discarded {
            prior_chunks,
            failure,
        } => {
            let folded = crate::checkpoint::fold_chunks(&prior_chunks);
            project_result(
                proj_input,
                DatasetProjection::Ledger {
                    chunks: &prior_chunks,
                    files: folded_files_for_local(ctx.dir, &folded),
                    checkpoint_left: None,
                    output_kept: false,
                    warnings: Vec::new(),
                    failure: Some(failure),
                },
            )
        }
    }
}

fn run_failure(
    g_state: &core::GlobalState,
    metrics: &core::RunMetricsSnapshot,
    interrupted: bool,
) -> Option<Failure> {
    if metrics.output_errors > 0 {
        let message = g_state
            .first_output_error()
            .unwrap_or_else(|| "an output write failed".to_string());
        return Some(Failure::output(message));
    }
    if metrics.fatal_errors > 0 {
        return Some(match g_state.first_fatal_error_kind() {
            Some((kind, summary)) => Failure::from_error_kind(kind, summary),
            None => Failure::internal("a task panicked; please report this as a bug"),
        });
    }
    interrupted.then(|| Failure::interrupted("interrupted by a signal"))
}

fn listing_finished(job: &Job, g_state: &core::GlobalState, listing: &Listing) -> bool {
    if job.mode == RunMode::BiDir {
        return g_state.diff_merge_complete();
    }
    g_state.list_output_complete()
        && listing.resume_slot.as_ref().is_some_and(|slot| {
            slot.lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .is_some_and(|p| p.remaining.is_empty())
        })
}

fn take_resume_progress(listing: &Listing) -> Option<ResumeProgress> {
    if listing
        .wal
        .as_ref()
        .is_some_and(|w| w.is_express_dir_tree())
    {
        listing
            .wal
            .as_ref()
            .and_then(|w| w.take_final_express_remaining())
            .map(|remaining| ResumeProgress { remaining })
    } else {
        listing
            .resume_slot
            .as_ref()
            .and_then(|slot| slot.lock().unwrap_or_else(|e| e.into_inner()).take())
    }
}

fn finish(
    mut job: Job,
    result: RunResult,
    g_state: &core::GlobalState,
    signal_state: &InterruptState,
    listing: Listing,
    started: Instant,
    stdout_is_data: bool,
) -> Outcome {
    let rt = listing.rt.clone();
    let metrics = g_state.metrics_snapshot();
    let data = &metrics.data;
    let interrupted = signal_state.interrupted.load(Ordering::SeqCst)
        && !listing_finished(&job, g_state, &listing);
    let initial_failure = run_failure(g_state, &metrics, interrupted);

    if matches!(job.output, Output::Dir(_)) {
        signal_state.can_force_exit.store(false, Ordering::Release);
    }

    let prior_chunks = job
        .resume_from
        .as_ref()
        .map_or_else(Vec::new, |cp| cp.chunks.clone());
    let prior_unverified = crate::checkpoint::fold_chunks(&prior_chunks)
        .diff
        .unverified;
    let committed_chunks_so_far = listing
        .wal
        .as_ref()
        .map_or_else(|| prior_chunks.clone(), |w| w.committed_chunks_snapshot());
    let window = crate::window::aggregate_stats(&listing.windows);
    let refused_heads = listing.refused_heads.as_ref().map_or(0, |n| {
        crate::checksum::refused_head_count(n.load(Ordering::Acquire))
    });

    let dir_buf = job.output.dir().map(Path::to_path_buf);
    let resume_command = job.resume_command_string();
    let identity = job.identity();
    let run_tag = job.run_tag.clone();

    let proj_input = RunProjectionInput {
        base_result: &result,
        job_mode: job.mode.clone(),
        output_info: job.output_info(),
        dir: dir_buf.as_deref(),
        is_s3_output: matches!(job.output, Output::S3(_)),
        resumed: job.resume_from.is_some(),
        resume_command,
        plain_data: data,
        prior_unverified,
        elapsed_secs: (started.elapsed().as_secs_f64() * 1000.0).round() / 1000.0,
        throttled: metrics.throttled_responses + window.probes_throttled as usize,
        timeouts: metrics.s3_client_timeouts + metrics.stream_timeouts,
        window: &window,
        segments_started: g_state.segments_started(),
        refused_heads,
    };

    let final_result = if let Some(dir) = dir_buf.as_deref() {
        let progress = take_resume_progress(&listing);
        let prior_seq = job.resume_from.as_ref().map(|cp| cp.seq);
        let creates_dir = job.creates_dir;
        let mut ops = RealLocalCommitOps {
            wal: listing.wal.as_deref(),
            creates_dir,
            dir_lock: &mut job.dir_lock,
        };
        finalize_local(
            &mut ops,
            LocalFinalizeContext {
                dir,
                run_tag: run_tag.clone(),
                identity: identity.clone(),
                job_mode: job.mode,
                resumed: job.resume_from.is_some(),
                prior_seq,
                prior_chunks,
                committed_chunks_so_far,
                objects_plus_folders: data.objects + data.folders,
                parts: &data.parts,
                progress,
            },
            &proj_input,
            initial_failure,
        )
    } else if let Some(out) = &listing.s3_output {
        finish_s3(
            &rt,
            out,
            &job,
            &listing,
            signal_state,
            &proj_input,
            data,
            prior_chunks,
            committed_chunks_so_far,
            initial_failure,
        )
    } else {
        project_result(
            &proj_input,
            DatasetProjection::Plain {
                output_kept: true,
                warnings: Vec::new(),
                failure: initial_failure,
            },
        )
    };

    Outcome {
        result: final_result,
        stdout_is_data,
        // Local `_manifest.json` is written atomically inside `finalize_local`
        // BEFORE removing `_checkpoint`; failed/resumable runs must not write
        // a misleading `_manifest.json`!
        result_dir: None,
        manifest_meta: None,
        stored: None,
        dir_lock: job.dir_lock.take(),
    }
}

#[allow(clippy::too_many_arguments)]
fn finish_s3(
    rt: &tokio::runtime::Handle,
    out: &Arc<S3Output>,
    job: &Job,
    listing: &Listing,
    signal_state: &InterruptState,
    proj_input: &RunProjectionInput<'_>,
    data: &core::DataSummary,
    prior_chunks: Vec<crate::checkpoint::CommittedChunk>,
    committed_chunks_so_far: Vec<crate::checkpoint::CommittedChunk>,
    initial_failure: Option<Failure>,
) -> RunResult {
    let already_committed: std::collections::HashSet<usize> = committed_chunks_so_far
        .iter()
        .filter(|c| !c.part_name.is_empty())
        .map(|c| c.part_index)
        .collect();
    let tail_parts: Vec<core::OutputPart> = data
        .parts
        .iter()
        .filter(|p| !already_committed.contains(&p.index))
        .cloned()
        .collect();
    let mut next_chunk_id = committed_chunks_so_far
        .iter()
        .map(|c| c.chunk_id.saturating_add(1))
        .max()
        .unwrap_or(1);

    let project_prior_failure =
        |checkpoint_left: Option<(String, usize)>, warnings: Vec<String>, failure: Failure| {
            let folded = crate::checkpoint::fold_chunks(&prior_chunks);
            project_result(
                proj_input,
                DatasetProjection::Ledger {
                    chunks: &prior_chunks,
                    files: folded_files_for_s3(out, &folded),
                    checkpoint_left,
                    output_kept: false,
                    warnings,
                    failure: Some(failure),
                },
            )
        };

    let Some(failure) = initial_failure else {
        out.enter_commit();
        // Commit any remaining unrotated tail parts (`part-<run_tag>-NNNNN.parquet`).
        let mut newly_committed_names: Vec<String> = Vec::new();
        let mut all_chunks = committed_chunks_so_far.clone();
        let total_rows_across_all: usize = all_chunks.iter().map(|c| c.rows).sum::<usize>()
            + tail_parts.iter().map(|p| p.rows).sum::<usize>();
        let has_existing_file = all_chunks.iter().any(|c| !c.part_name.is_empty());

        let parts_to_commit: Vec<core::OutputPart> = tail_parts
            .iter()
            .enumerate()
            .filter(|(i, p)| {
                p.rows > 0 || (total_rows_across_all == 0 && !has_existing_file && *i == 0)
            })
            .map(|(_, p)| p.clone())
            .collect();

        // Zero-row equal-only diff tail deltas still need a zero-row chunk so `diff.equal` folds!
        for p in &tail_parts {
            if p.rows == 0
                && !parts_to_commit.iter().any(|c| c.index == p.index)
                && (p.objects > 0 || !p.diff.is_zero())
            {
                let cid = next_chunk_id;
                next_chunk_id = next_chunk_id.saturating_add(1);
                all_chunks.push(crate::checkpoint::CommittedChunk::from_output_part(
                    cid,
                    p,
                    String::new(),
                    0,
                ));
            }
        }

        return match rt.block_on(out.commit(&parts_to_commit)) {
            Ok(objects) => {
                for (part, obj) in parts_to_commit.iter().zip(objects.iter()) {
                    let name = out.part_name(part.index);
                    newly_committed_names.push(name.clone());
                    let cid = next_chunk_id;
                    next_chunk_id = next_chunk_id.saturating_add(1);
                    all_chunks.push(crate::checkpoint::CommittedChunk::from_output_part(
                        cid, part, name, obj.bytes,
                    ));
                }

                let folded = crate::checkpoint::fold_chunks(&all_chunks);
                let mut committed = project_result(
                    proj_input,
                    DatasetProjection::Ledger {
                        chunks: &all_chunks,
                        files: folded_files_for_s3(out, &folded),
                        checkpoint_left: None,
                        output_kept: true,
                        warnings: Vec::new(),
                        failure: None,
                    },
                );

                // Single-point atomic publish fence: conditional `If-None-Match: *`
                // on `_manifest.json`.
                let manifest_body = format!(
                    "{}\n",
                    committed.to_manifest_json(job.run_tag.clone(), job.identity())
                )
                .into_bytes();

                // Collect ALL parts owned by THIS run (for surgical rollback on conflict/error).
                let mut own_this_run_parts = listing
                    .wal
                    .as_ref()
                    .map_or_else(Vec::new, |w| w.parts_committed_this_run());
                own_this_run_parts.extend(newly_committed_names);

                match rt.block_on(out.put_manifest(manifest_body)) {
                    Ok(maybe_501_warn) => {
                        if let Some(w) = maybe_501_warn {
                            committed.warnings.push(w);
                        }
                        if job.resume_from.is_some()
                            || listing
                                .wal
                                .as_ref()
                                .is_some_and(|w| !w.parts_committed_this_run().is_empty())
                        {
                            let _ = rt.block_on(out.delete_checkpoint());
                        }
                        committed
                    }
                    Err(crate::s3_output::PutResultError::Conflict(e)) => {
                        // Concurrent writer won `_manifest.json`!
                        // Roll back ONLY our own Run-Tag isolated `part-<run_tag>-*`
                        // objects — zero damage to the winning run's parts or manifest!
                        let unpub = rt.block_on(out.unpublish_part_names(&own_this_run_parts));
                        let mut warnings = Vec::new();
                        if let Some(w) = unpub.warning_message(&out.root_url()) {
                            warnings.push(w);
                        }
                        let failure = Failure::output_conflict(format!(
                            "{}; this run's isolated parts (run_tag={}) were cleaned up",
                            e, job.run_tag
                        ))
                        .hint(
                            "another concurrent run already published _manifest.json under this prefix",
                        );
                        project_prior_failure(None, warnings, failure)
                    }
                    Err(crate::s3_output::PutResultError::Ambiguous(e)) => {
                        // Never trust a bare HEAD and never call `remove_manifest()`:
                        // GET `_manifest.json` and verify exact ownership via `run_tag`
                        // (unique per process execution attempt).
                        match rt.block_on(out.get_manifest_bytes()) {
                            Ok(Some(bytes)) => {
                                let owner_matches =
                                    serde_json::from_slice::<serde_json::Value>(&bytes)
                                        .ok()
                                        .and_then(|v| {
                                            v.get("run_tag")
                                                .and_then(|t| t.as_str())
                                                .map(|t| t == job.run_tag)
                                        })
                                        .unwrap_or(false);
                                if owner_matches {
                                    let _ = rt.block_on(out.delete_checkpoint());
                                    committed
                                } else {
                                    // Another concurrent run published `_manifest.json`!
                                    // Roll back ONLY this process's isolated parts and never touch `_manifest.json`.
                                    let unpub =
                                        rt.block_on(out.unpublish_part_names(&own_this_run_parts));
                                    let mut warnings = Vec::new();
                                    if let Some(w) = unpub.warning_message(&out.root_url()) {
                                        warnings.push(w);
                                    }
                                    let failure = Failure::output_conflict(format!(
                                        "{}; another concurrent run already published _manifest.json and this run's isolated parts (run_tag={}) were cleaned up",
                                        e, job.run_tag
                                    ))
                                    .hint(
                                        "another concurrent run already published _manifest.json under this prefix",
                                    );
                                    project_prior_failure(None, warnings, failure)
                                }
                            }
                            Ok(None) => {
                                // Confirmed absent (404): our conditional PUT did not land.
                                // Clean up ONLY our isolated parts; never delete `_manifest.json`.
                                let unpub =
                                    rt.block_on(out.unpublish_part_names(&own_this_run_parts));
                                let mut warnings = Vec::new();
                                let rollback_note =
                                    if let Some(w) = unpub.warning_message(&out.root_url()) {
                                        warnings.push(w.clone());
                                        w
                                    } else {
                                        "this run's committed parts were rolled back".to_string()
                                    };
                                project_prior_failure(
                                    None,
                                    warnings,
                                    Failure::output(format!("{}; {}", e, rollback_note)),
                                )
                            }
                            Err(read_err) => {
                                // Manifest status remains indeterminate: never delete `_manifest.json`
                                // and do not destroy parts that a landed manifest could reference.
                                let warnings = vec![format!(
                                    "could not verify {} ownership after ambiguous publish ({}); left objects untouched",
                                    out.url_for_name(crate::checkpoint::MANIFEST_FILE),
                                    read_err
                                )];
                                project_prior_failure(
                                    None,
                                    warnings,
                                    Failure::output(format!(
                                        "{}; manifest verification failed: {}",
                                        e, read_err
                                    )),
                                )
                            }
                        }
                    }
                    Err(crate::s3_output::PutResultError::Failed(e)) => {
                        let unpub = rt.block_on(out.unpublish_part_names(&own_this_run_parts));
                        let mut warnings = Vec::new();
                        let rollback_note = if let Some(w) = unpub.warning_message(&out.root_url())
                        {
                            warnings.push(w.clone());
                            w
                        } else {
                            "this run's committed parts were rolled back".to_string()
                        };
                        project_prior_failure(
                            None,
                            warnings,
                            Failure::output(format!("{}; {}", e, rollback_note)),
                        )
                    }
                }
            }
            Err(commit_err) => {
                let mut warnings = Vec::new();
                if let Some(w) = commit_err.unpublish.warning_message(&out.root_url()) {
                    warnings.push(w);
                }
                project_prior_failure(None, warnings, Failure::output(commit_err.message))
            }
        };
    };
    let stoppable = failure.exit == ExitCode::Interrupted
        || matches!(failure.exit, ExitCode::Retryable | ExitCode::Setup);
    let progress = take_resume_progress(listing);
    let wal_active = listing.wal.as_ref().is_some_and(|w| !w.is_non_resumable());
    let has_progress = match job.mode {
        RunMode::List => {
            (failure.exit == ExitCode::Interrupted
                || (stoppable && data.objects + data.folders > 0))
                && progress.as_ref().is_some_and(|p| !p.remaining.is_empty())
        }
        RunMode::BiDir => stoppable && progress.as_ref().is_some_and(|p| !p.remaining.is_empty()),
    };

    if wal_active && stoppable && has_progress {
        let progress = progress.unwrap();
        signal_state.can_force_exit.store(false, Ordering::Release);
        out.enter_commit();
        let mut all_chunks = committed_chunks_so_far.clone();
        let mut newly_committed_tail: Vec<String> = Vec::new();
        let mut commit_ok = true;
        for p in &tail_parts {
            if p.rows > 0 {
                match rt.block_on(out.commit_single_part(p.index)) {
                    Ok((name, file_bytes)) => {
                        newly_committed_tail.push(name.clone());
                        let cid = next_chunk_id;
                        next_chunk_id = next_chunk_id.saturating_add(1);
                        all_chunks.push(crate::checkpoint::CommittedChunk::from_output_part(
                            cid, p, name, file_bytes,
                        ));
                    }
                    Err(_) => {
                        commit_ok = false;
                        break;
                    }
                }
            } else if p.objects > 0 || !p.diff.is_zero() {
                let cid = next_chunk_id;
                next_chunk_id = next_chunk_id.saturating_add(1);
                all_chunks.push(crate::checkpoint::CommittedChunk::from_output_part(
                    cid,
                    p,
                    String::new(),
                    0,
                ));
            }
        }
        rt.block_on(out.abort_all());
        let next_seq = listing.wal.as_ref().map_or(1, |w| w.next_seq());
        let cp = Checkpoint::new(
            job.run_tag.clone(),
            job.identity(),
            all_chunks.clone(),
            progress.remaining,
        )
        .with_seq(next_seq);
        let cp_res = if commit_ok {
            rt.block_on(out.put_checkpoint(&cp))
        } else {
            Err(crate::s3_output::PutCheckpointError::NotPersisted(
                "tail part commit failed".to_string(),
            ))
        };
        let cp_saved = cp_res.is_ok();
        let mut rollback_warnings = Vec::new();
        match cp_res {
            Ok(()) => {}
            Err(crate::s3_output::PutCheckpointError::NotPersisted(_)) => {
                if !newly_committed_tail.is_empty() {
                    let unpub = rt.block_on(out.unpublish_part_names(&newly_committed_tail));
                    if let Some(w) = unpub.warning_message(&out.root_url()) {
                        rollback_warnings.push(w);
                    }
                }
            }
            Err(crate::s3_output::PutCheckpointError::Indeterminate(msg)) => {
                rollback_warnings.push(msg);
            }
        }
        signal_state.can_force_exit.store(true, Ordering::Release);
        if cp_saved {
            let folded = cp.fold();
            return project_result(
                proj_input,
                DatasetProjection::Ledger {
                    chunks: &cp.chunks,
                    files: folded_files_for_s3(out, &folded),
                    checkpoint_left: Some((
                        out.url_for_name(crate::checkpoint::CHECKPOINT_FILE),
                        cp.remaining.len(),
                    )),
                    output_kept: true,
                    warnings: Vec::new(),
                    failure: Some(failure),
                },
            );
        }
        let surviving_cp = job.resume_from.as_ref().map(|cp| {
            (
                out.url_for_name(crate::checkpoint::CHECKPOINT_FILE),
                cp.remaining.len(),
            )
        });
        return project_prior_failure(surviving_cp, rollback_warnings, failure);
    }

    // No resumable checkpoint saved: abort remaining uploads cleanly.
    signal_state.can_force_exit.store(false, Ordering::Release);
    rt.block_on(out.abort_all());
    signal_state.can_force_exit.store(true, Ordering::Release);

    // If we already had a prior checkpoint or mid-run S3 checkpoint, keep it resumable!
    let surviving_cp = job.resume_from.as_ref().map(|cp| {
        (
            out.url_for_name(crate::checkpoint::CHECKPOINT_FILE),
            cp.remaining.len(),
        )
    });
    project_prior_failure(surviving_cp, Vec::new(), failure)
}

#[cfg(test)]
#[path = "run_tests.rs"]
mod tests;
