//! Executing a list or diff job: region resolution, startup partitioning,
//! the listing and data-map tasks, then committing the output and the
//! checkpoint.

use super::Outcome;
use super::job::{Job, Output, SideSpec};
use super::result::{
    ExitCode, Failure, FileInfo, OutputInfo, ResumeInfo, RunResult, Stats, Status,
};
use log::info;
use s3tl::checkpoint::{Checkpoint, ResumeProgress};
use s3tl::config::EngineConfig;
use s3tl::core::{self, RunMode};
use s3tl::s3_output::{CommittedObject, PartSink, S3Output};
use s3tl::{data_map, mon, startup, tasks_s3, trace};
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
            s3tl::s3::resolve_local_region_blocking()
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
    let (partitioning, reason) = job.partitioning();
    result.plan = Some(serde_json::json!({
        "partitioning": partitioning,
        "partitioning_reason": reason,
        "concurrency": job.concurrency,
        "compare": result.compare.clone(),
        "versions": result.versions,
        "max_keys": job.max_keys,
        "resume_ranges": job.resume_from.as_ref().map(|c| c.remaining.len()),
        "first_part": job.first_part,
        // `--resume` of a finished dataset: the run would report its
        // `_result.json` again and list nothing.
        "already_complete": job.already_complete.is_some(),
        "region": if job.source.region.is_some() {
            "explicit"
        } else if job.source.endpoint.is_some() {
            "AWS_REGION, else us-east-1"
        } else {
            "detected from the bucket"
        },
    }));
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
    wal: Option<Arc<s3tl::checkpoint::WalCommitter>>,
    /// This run's request windows (one for `list`, two for `diff`).
    windows: Vec<Arc<s3tl::window::Window>>,
    /// The run's runtime, for the S3 commit.
    rt: tokio::runtime::Handle,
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
                Ok(false) => job.dir_lock = Some(lock),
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
    let listing = match rt.block_on(run_listing(&job, &cfg, &g_state)) {
        Ok(listing) => listing,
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
    shared: &s3tl::s3::S3Shared,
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
    let client = core::build_s3_client(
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
        s3tl::s3::endpoint::validate_region(trimmed)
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
                    s3tl::error::ErrorKind::MissingCredentials,
                    s3tl::error::MISSING_CREDENTIALS_MESSAGE,
                ));
            }
            if err.http_status() == Some(404) {
                return Err(Failure::from_error_kind(
                    s3tl::error::ErrorKind::NoSuchBucket,
                    format!("bucket '{}' does not exist", side.url.bucket),
                ));
            }
            // Anything else is reported precisely by the listing itself.
            Ok(fallback)
        }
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
    shared: &'a s3tl::s3::S3Shared,
    trace: Option<Arc<dyn trace::S3TraceWriter>>,
    g_state: &'a core::GlobalState,
    /// Where Parquet parts go (`None`: no Parquet output).
    sink: Option<PartSink>,
    /// Incremental WAL committer for local `-o DIR` runs.
    wal: Option<Arc<s3tl::checkpoint::WalCommitter>>,
}

impl Contexts<'_> {
    fn side(
        &self,
        side: &SideSpec,
        region: &str,
        channel: tokio::sync::mpsc::Sender<Batch>,
        dir: u8,
        window: &Arc<s3tl::window::Window>,
    ) -> core::S3TaskContext {
        let mut ctx = core::S3TaskContext::new(core::TaskContextParams {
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
    job: &Job,
    cfg: &EngineConfig,
    g_state: &core::GlobalState,
) -> Result<Listing, Failure> {
    // Only pass an explicit `--region` from a side targeting AWS S3 (no custom
    // `--endpoint-url`) as an SDK STS/SSO fallback hint, so custom-provider
    // regions like R2 `auto` or BOS `bj` never poison AWS STS endpoints.
    let region_hint = [&job.source]
        .into_iter()
        .chain(job.target.iter())
        .find(|side| side.endpoint.is_none() && side.region.is_some())
        .and_then(|side| side.region.as_deref());
    let shared = tokio::select! {
        biased;
        _ = g_state.quit_signalled() => return Err(Failure::interrupted("interrupted by a signal")),
        shared = core::S3TaskContext::load_s3_shared_with_region(&cfg.s3, region_hint) => shared,
    };
    let timeout = cfg.s3.operation_timeout_secs;
    let (source_region, target_region) = match &job.target {
        None => (
            resolve_region(&shared, &job.source, timeout, Some(g_state)).await?,
            None,
        ),
        Some(target) => {
            let (s, t) = tokio::join!(
                resolve_region(&shared, &job.source, timeout, Some(g_state)),
                resolve_region(&shared, target, timeout, Some(g_state))
            );
            (s?, Some(t?))
        }
    };
    let s3_output = match &job.output {
        Output::S3(spec) => Some(open_s3_output(&shared, spec, cfg, g_state).await?),
        _ => None,
    };
    let sink = match &job.output {
        Output::Dir(dir) => Some(PartSink::Dir(dir.clone())),
        Output::S3(_) => s3_output.clone().map(PartSink::S3),
        _ => None,
    };
    let wal = match &job.output {
        Output::Dir(dir) => {
            let initial_seq = job.resume_from.as_ref().map_or(0, |cp| cp.seq);
            let existing_parts = job
                .resume_from
                .as_ref()
                .and_then(|cp| cp.parts.clone())
                .unwrap_or_else(|| {
                    super::job::committed_parts(dir)
                        .into_iter()
                        .filter_map(|f| {
                            Path::new(&f.path)
                                .file_name()
                                .and_then(|n| n.to_str())
                                .map(str::to_string)
                        })
                        .collect()
                });
            let base_totals = job
                .resume_from
                .as_ref()
                .map_or_else(s3tl::checkpoint::WalTotals::default, |cp| cp.totals);
            Some(Arc::new(
                s3tl::checkpoint::WalCommitter::new(
                    dir.clone(),
                    job.identity(),
                    job.first_part,
                    initial_seq,
                    existing_parts,
                    s3tl::checkpoint::wal_part_rows_from_env(),
                )
                .with_base_totals(base_totals),
            ))
        }
        _ => None,
    };
    if g_state.is_quit() {
        return Err(Failure::interrupted("interrupted by a signal"));
    }
    let trace = open_trace(job)?;
    let contexts = Contexts {
        job,
        cfg,
        shared: &shared,
        trace,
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
    join_all(&mut set, g_state).await;
    Ok(Listing {
        source_region,
        target_region,
        refused_heads,
        resume_slot,
        s3_output,
        wal,
        windows,
        rt: tokio::runtime::Handle::current(),
    })
}

/// The S3 prefix of `-o s3://`: it must hold no object yet, so a dataset is
/// never mixed into another one.
async fn open_s3_output(
    shared: &s3tl::s3::S3Shared,
    spec: &SideSpec,
    cfg: &EngineConfig,
    g_state: &core::GlobalState,
) -> Result<Arc<S3Output>, Failure> {
    let timeout = cfg.s3.operation_timeout_secs;
    let region = resolve_region(shared, spec, timeout, Some(g_state)).await?;
    let client = core::build_s3_client(
        shared,
        &spec.url.bucket,
        Some(&region),
        spec.endpoint.as_deref(),
        spec.path_style,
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
    match out.is_empty().await {
        Ok(true) => Ok(out),
        Ok(false) => Err(Failure::usage(
            "usage.output_not_empty",
            format!("output '{}' is not empty", out.root_url()),
        )
        .hint("write to a new prefix, or delete the objects under this one")),
        // The output bucket's setup (missing, refused, expired credentials)
        // and a timeout read as they would for a listing; an interrupt returns
        // exit 130; anything else is the output failing.
        Err(_) if g_state.is_quit() => Err(Failure::interrupted("interrupted by a signal")),
        Err((kind, message)) if kind != s3tl::error::ErrorKind::Unknown => {
            Err(Failure::from_error_kind(kind, message))
        }
        Err((_, message)) => Err(Failure::output(message)),
    }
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
    window: &Arc<s3tl::window::Window>,
) -> (core::KeySpaceHints, Option<tasks_s3::LateBoundaries>) {
    let job = contexts.job;
    if let Some(cp) = &job.resume_from {
        info!("Resuming: {} key range(s) left to list", cp.remaining.len());
        return (core::KeySpaceHints::from_ranges(&cp.remaining), None);
    }
    if job.partitioning().0 != "startup_discovery" {
        return (core::KeySpaceHints::new_from(&[]), None);
    }
    let client = core::build_s3_client(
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
) -> Arc<s3tl::window::Window> {
    if job.auto_concurrency {
        s3tl::window::open_auto_with_trace(s3tl::window::AUTO_CEILING, trace)
    } else {
        s3tl::window::open_with_trace(job.concurrency, trace)
    }
}

/// Most segments a side runs at once: `-c`, or the automatic ceiling (the
/// window decides how many of them send requests).
fn concurrency_ceiling(job: &Job) -> usize {
    if job.auto_concurrency {
        s3tl::window::AUTO_CEILING
    } else {
        job.concurrency
    }
}

async fn spawn_list(
    set: &mut tokio::task::JoinSet<()>,
    contexts: &Contexts<'_>,
    region: &str,
) -> (ResumeSlot, Vec<Arc<s3tl::window::Window>>) {
    let job = contexts.job;
    let window = open_window(job, contexts.trace.clone());
    let (hints, late) = list_partition(contexts, region, &window);
    let (tx, rx) = tokio::sync::mpsc::channel::<Batch>(contexts.cfg.channel.capacity);
    let task_ctx = contexts.side(
        &job.source,
        region,
        tx,
        core::S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE,
        &window,
    );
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
    Vec<Arc<s3tl::window::Window>>,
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
    // A diff into a local dataset that stops part-way keeps what it wrote,
    // for --resume.
    let progress = matches!(job.output, Output::Dir(_))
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
    );
    let ranges =
        Arc::new(data_map::RangeOrder::new(1).with_page_budget(tasks_s3::DIFF_OUTPUT_BUDGET));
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
        let side = |spec: &SideSpec, region: &str, window: &Arc<s3tl::window::Window>| {
            s3tl::checksum::Side {
                client: core::build_s3_client(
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
        s3tl::checksum::verifier(
            side(&job.source, source_region, &left_window),
            side(target, target_region, &right_window),
            s3tl::checksum::Retry {
                max_attempts: contexts.cfg.s3.max_attempts,
                initial_backoff_secs: contexts.cfg.s3.initial_backoff_secs,
                timeout: std::time::Duration::from_secs(contexts.cfg.s3.operation_timeout_secs),
            },
            contexts.g_state.clone(),
        )
    });
    let (verifier, refused) = verifier.unzip();
    let options = data_map::DiffOptions {
        compare: job.compare,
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
/// final name, fsync the directory. Empty parts are dropped, unless
/// `allow_empty_part` is true (a completed 0-object listing) and the dataset
/// would otherwise have no file at all (readers need one to see the schema).
/// Parts already published mid-run by `WalCommitter` are included as-is
/// without re-renaming.
fn commit_parts(
    dir: &Path,
    parts: &[core::OutputPart],
    allow_empty_part: bool,
) -> Result<Vec<PathBuf>, String> {
    let has_committed = !super::job::committed_parts(dir).is_empty();
    let total: usize = parts.iter().map(|p| p.rows).sum();
    let mut published: Vec<PathBuf> = Vec::new();
    let mut newly_published: Vec<PathBuf> = Vec::new();
    for (i, part) in parts.iter().enumerate() {
        let tmp = data_map::tmp_part_path(dir, part.index);
        let target = dir.join(data_map::part_file_name(part.index));
        if !tmp.exists() && target.exists() {
            published.push(target);
            continue;
        }
        let keep = part.rows > 0 || (allow_empty_part && total == 0 && !has_committed && i == 0);
        if !keep {
            let _ = std::fs::remove_file(&tmp);
            continue;
        }
        let commit = || -> std::io::Result<()> {
            std::fs::File::open(&tmp)?.sync_all()?;
            std::fs::rename(&tmp, &target)
        };
        if let Err(e) = commit() {
            // Only unpublish parts renamed in this call; mid-run WAL-committed
            // parts must stay on disk until `wal.rollback()` truncates WAL first.
            unpublish(dir, &newly_published);
            return Err(format!("cannot commit {}: {}", tmp.display(), e));
        }
        newly_published.push(target.clone());
        published.push(target);
    }
    if let Err(e) = s3tl::utils::sync_dir(dir) {
        unpublish(dir, &newly_published);
        return Err(format!("cannot sync {}: {}", dir.display(), e));
    }
    Ok(published)
}

/// Remove parts this run published, restoring the dataset it started from.
fn unpublish(dir: &Path, published: &[PathBuf]) {
    for path in published {
        let _ = std::fs::remove_file(path);
    }
    let _ = s3tl::utils::sync_dir(dir);
}

fn remove_temp_parts(dir: &Path, parts: &[core::OutputPart]) {
    for part in parts {
        let _ = std::fs::remove_file(data_map::tmp_part_path(dir, part.index));
    }
}

/// A failed run before listing leaves the directory as it was: any temp parts
/// are removed, and a directory this run created and left empty is removed too.
fn cleanup_failed_output(job: &mut Job, parts: &[core::OutputPart]) {
    let Some(dir) = job.output.dir().map(Path::to_path_buf) else {
        return;
    };
    remove_temp_parts(&dir, parts);
    if job.creates_dir {
        if let Some(lock) = job.dir_lock.take() {
            lock.release_and_remove();
        }
        let _ = std::fs::remove_dir(&dir);
    }
}

fn part_index_from_path(path: &str) -> Option<usize> {
    Path::new(path)
        .file_name()?
        .to_str()?
        .strip_prefix("part-")?
        .strip_suffix(".parquet")?
        .parse::<usize>()
        .ok()
}

fn filter_surviving_wal_files(
    files: Vec<FileInfo>,
    surviving: &Checkpoint,
    first_part: usize,
) -> (Vec<FileInfo>, usize) {
    let files: Vec<FileInfo> = if let Some(saved) = surviving.parts.as_deref() {
        let saved_names: std::collections::HashSet<&str> =
            saved.iter().map(String::as_str).collect();
        files
            .into_iter()
            .filter(|f| {
                Path::new(&f.path)
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|name| saved_names.contains(name))
            })
            .collect()
    } else {
        files
    };
    let rows = files
        .iter()
        .filter(|f| part_index_from_path(&f.path).is_some_and(|idx| idx >= first_part))
        .map(|f| f.rows)
        .sum();
    (files, rows)
}

/// Abstract side-effect boundary for local `-o DIR` dataset commit and rollback
/// so the state machine in [`finalize_local`] can be verified exhaustively under
/// deterministic fault injection in unit tests.
trait LocalCommitOps {
    fn commit_parts(
        &mut self,
        dir: &Path,
        parts: &[core::OutputPart],
        allow_empty_part: bool,
    ) -> Result<Vec<PathBuf>, String>;
    fn unpublish(&mut self, dir: &Path, published: &[PathBuf]);
    fn rollback_wal(&mut self) -> s3tl::checkpoint::RollbackOutcome;
    fn close_wal_handle(&mut self);
    fn next_wal_seq(&self, fallback: u64) -> u64;
    fn load_checkpoint(
        &self,
        dir: &Path,
        identity: &s3tl::checkpoint::CheckpointIdentity,
    ) -> Option<Checkpoint>;
    fn save_checkpoint(
        &mut self,
        dir: &Path,
        identity: s3tl::checkpoint::CheckpointIdentity,
        remaining: Vec<s3tl::checkpoint::ResumeRange>,
        seq: u64,
        totals: s3tl::checkpoint::WalTotals,
    ) -> Result<Checkpoint, String>;
    fn remove_checkpoint(
        &mut self,
        dir: &Path,
    ) -> Result<s3tl::checkpoint::WalRemoveOutcome, String>;
    fn write_result(&mut self, dir: &Path, result: &RunResult) -> Result<(), String>;
    fn remove_result_file(&mut self, dir: &Path);
    fn remove_temp_parts(&mut self, dir: &Path, parts: &[core::OutputPart]);
    fn cleanup_empty_created_dir(&mut self, dir: &Path);
    fn committed_files(&self, dir: &Path) -> Vec<FileInfo>;
}

struct RealLocalCommitOps<'a> {
    wal: Option<&'a s3tl::checkpoint::WalCommitter>,
    creates_dir: bool,
    dir_lock: &'a mut Option<s3tl::checkpoint::DirLock>,
}

impl LocalCommitOps for RealLocalCommitOps<'_> {
    fn commit_parts(
        &mut self,
        dir: &Path,
        parts: &[core::OutputPart],
        allow_empty_part: bool,
    ) -> Result<Vec<PathBuf>, String> {
        commit_parts(dir, parts, allow_empty_part)
    }

    fn unpublish(&mut self, dir: &Path, published: &[PathBuf]) {
        if !published.is_empty() {
            unpublish(dir, published);
        }
    }

    fn rollback_wal(&mut self) -> s3tl::checkpoint::RollbackOutcome {
        self.wal
            .map_or(s3tl::checkpoint::RollbackOutcome::Reverted, |w| {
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
        identity: &s3tl::checkpoint::CheckpointIdentity,
    ) -> Option<Checkpoint> {
        Checkpoint::load(dir, identity).ok()
    }

    fn save_checkpoint(
        &mut self,
        dir: &Path,
        identity: s3tl::checkpoint::CheckpointIdentity,
        remaining: Vec<s3tl::checkpoint::ResumeRange>,
        seq: u64,
        totals: s3tl::checkpoint::WalTotals,
    ) -> Result<Checkpoint, String> {
        let cp = Checkpoint::new(identity, remaining)
            .with_parts_of(dir)
            .with_seq(seq)
            .with_totals(totals);
        cp.save(dir)?;
        Ok(cp)
    }

    fn remove_checkpoint(
        &mut self,
        dir: &Path,
    ) -> Result<s3tl::checkpoint::WalRemoveOutcome, String> {
        Checkpoint::remove(dir)
    }

    fn write_result(&mut self, dir: &Path, result: &RunResult) -> Result<(), String> {
        super::write_result_file(dir, result).map_err(|e| e.to_string())
    }

    fn remove_result_file(&mut self, dir: &Path) {
        let _ = std::fs::remove_file(dir.join(super::RESULT_FILE));
    }

    fn remove_temp_parts(&mut self, dir: &Path, parts: &[core::OutputPart]) {
        if !parts.is_empty() {
            remove_temp_parts(dir, parts);
        }
    }

    fn cleanup_empty_created_dir(&mut self, dir: &Path) {
        if self.creates_dir {
            // Release and unlink `._s3tl.lock` before `remove_dir` so an empty
            // newly-created directory can actually be removed.
            if let Some(lock) = self.dir_lock.take() {
                lock.release_and_remove();
            }
            let _ = std::fs::remove_dir(dir); // only succeeds when empty
        }
    }

    fn committed_files(&self, dir: &Path) -> Vec<FileInfo> {
        super::job::committed_parts(dir)
    }
}

/// Verified outcome of rolling back a local `-o DIR` run.
#[derive(Debug)]
enum LocalRollback {
    /// WAL and this run's published parts were reverted cleanly.
    /// `Some(prior)` when resuming from an intact prior checkpoint; `None` on a fresh run.
    Reverted(Option<Checkpoint>),
    /// WAL could not be removed/truncated, but a valid checkpoint was loaded and all
    /// extra parts outside `checkpoint.parts` were removed.
    Preserved(Checkpoint),
    /// Rollback left no valid readable checkpoint on disk (e.g. dir-sync failure after
    /// WAL unlink, or corrupt/unreadable surviving WAL). Must NEVER claim resumability.
    Inconsistent,
}

fn rollback_local(
    ops: &mut impl LocalCommitOps,
    dir: &Path,
    identity: &s3tl::checkpoint::CheckpointIdentity,
    resumed: bool,
    published: &[PathBuf],
    temp_parts: &[core::OutputPart],
    premature_result_written: bool,
) -> LocalRollback {
    use s3tl::checkpoint::RollbackOutcome;
    match ops.rollback_wal() {
        RollbackOutcome::Reverted => {
            ops.unpublish(dir, published);
            ops.remove_temp_parts(dir, temp_parts);
            if resumed {
                match ops.load_checkpoint(dir, identity) {
                    Some(prior) => LocalRollback::Reverted(Some(prior)),
                    None => {
                        if premature_result_written {
                            ops.remove_result_file(dir);
                        }
                        LocalRollback::Inconsistent
                    }
                }
            } else {
                if premature_result_written {
                    ops.remove_result_file(dir);
                }
                ops.cleanup_empty_created_dir(dir);
                LocalRollback::Reverted(None)
            }
        }
        RollbackOutcome::PreservedWal => {
            ops.remove_temp_parts(dir, temp_parts);
            if let Some(surviving) = ops.load_checkpoint(dir, identity) {
                let saved_names: std::collections::HashSet<&str> = surviving
                    .parts
                    .as_deref()
                    .unwrap_or(&[])
                    .iter()
                    .map(String::as_str)
                    .collect();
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
                if premature_result_written {
                    ops.remove_result_file(dir);
                }
                LocalRollback::Inconsistent
            }
        }
        RollbackOutcome::Inconsistent => {
            ops.remove_temp_parts(dir, temp_parts);
            if premature_result_written {
                ops.remove_result_file(dir);
            }
            LocalRollback::Inconsistent
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResumableFilesSource {
    /// This run's final checkpoint was saved; all `rows_written` are kept.
    CurrentRun,
    /// A mid-run WAL survived failed rollback; files/rows/totals come from `checkpoint`.
    SurvivingWal,
    /// A resumed run was cleanly reverted to its prior checkpoint (`rows = 0`).
    RevertedToPrior,
}

#[derive(Debug)]
enum LocalCommitState {
    /// All parts committed, `_result.json` written, `_checkpoint.wal` removed.
    Committed { extra_warning: Option<String> },
    /// A valid, readable `_checkpoint.wal` backs the dataset on disk.
    Resumable {
        checkpoint: Box<Checkpoint>,
        files_source: ResumableFilesSource,
        write_result_on_emit: bool,
        failure: Failure,
    },
    /// No valid dataset or resumable checkpoint remains from this run.
    Discarded { failure: Failure },
}

struct RunProjectionInput<'a> {
    base_result: &'a RunResult,
    job_mode: RunMode,
    output_info: OutputInfo,
    dir: Option<&'a Path>,
    is_s3_output: bool,
    resumed: bool,
    prior_totals: s3tl::checkpoint::WalTotals,
    run_totals: s3tl::checkpoint::WalTotals,
    rows_written: usize,
    first_part: usize,
    has_diff_data: bool,
    elapsed_secs: f64,
    throttled: usize,
    timeouts: usize,
    top_prefixes: &'a [s3tl::core::PrefixMetric],
    window: &'a s3tl::window::WindowStats,
    segments_started: usize,
    refused_heads: usize,
}

enum DatasetProjection<'a> {
    Plain {
        output_kept: bool,
        s3_objects: Option<&'a [CommittedObject]>,
        failure: Option<Failure>,
    },
    Local {
        state: &'a LocalCommitState,
        files: Vec<FileInfo>,
    },
}

/// Single pure projection from final commit state into the emitted [`RunResult`].
/// Every cross-field invariant (`output.rows`, `output.files`, `stats`, `diff`,
/// `warnings` for refused `HeadObject`s, `resume.checkpoint`, and `--resume`
/// hints) is derived here once so rollback paths can never drift out of sync.
fn project_result(input: &RunProjectionInput<'_>, projection: DatasetProjection<'_>) -> RunResult {
    let mut result = input.base_result.clone();
    let cumulative_totals = input.prior_totals.saturating_add(input.run_totals);

    let (
        output_kept,
        output_files,
        output_rows,
        reported_totals,
        checkpoint_left,
        emit_diff_from_wal,
        extra_warning,
        failure,
    ) = match projection {
        DatasetProjection::Plain {
            output_kept,
            s3_objects,
            failure,
        } => {
            let files = if let Some(objects) = s3_objects {
                objects
                    .iter()
                    .map(|o| FileInfo {
                        path: o.url.clone(),
                        rows: o.rows,
                        bytes: o.bytes,
                    })
                    .collect()
            } else {
                input.output_info.files.clone()
            };
            let rows = if output_kept { input.rows_written } else { 0 };
            (
                output_kept,
                files,
                rows,
                cumulative_totals,
                None,
                false,
                None,
                failure,
            )
        }
        DatasetProjection::Local { state, files } => {
            let dir = input.dir.expect("local projection always has a directory");
            match state {
                LocalCommitState::Committed { extra_warning } => (
                    true,
                    files,
                    input.rows_written,
                    cumulative_totals,
                    None,
                    false,
                    extra_warning.clone(),
                    None,
                ),
                LocalCommitState::Resumable {
                    checkpoint,
                    files_source,
                    failure,
                    ..
                } => {
                    let cp_left = Some((
                        Checkpoint::path(dir).display().to_string(),
                        checkpoint.remaining.len(),
                    ));
                    match files_source {
                        ResumableFilesSource::CurrentRun => (
                            true,
                            files,
                            input.rows_written,
                            cumulative_totals,
                            cp_left,
                            false,
                            None,
                            Some(failure.clone()),
                        ),
                        ResumableFilesSource::SurvivingWal => {
                            let (filtered, rows) =
                                filter_surviving_wal_files(files, checkpoint, input.first_part);
                            (
                                true,
                                filtered,
                                rows,
                                checkpoint.totals,
                                cp_left,
                                true,
                                None,
                                Some(failure.clone()),
                            )
                        }
                        ResumableFilesSource::RevertedToPrior => (
                            false,
                            files,
                            0,
                            checkpoint.totals,
                            cp_left,
                            false,
                            None,
                            Some(failure.clone()),
                        ),
                    }
                }
                LocalCommitState::Discarded { failure } => {
                    let totals = if input.resumed {
                        input.prior_totals
                    } else {
                        cumulative_totals
                    };
                    (
                        false,
                        files,
                        0,
                        totals,
                        None,
                        false,
                        None,
                        Some(failure.clone()),
                    )
                }
            }
        }
    };

    let mut output = input.output_info.clone();
    output.files = output_files;
    output.rows = output_rows;
    result.output = Some(output);

    result.stats = Some(Stats {
        objects: reported_totals.objects,
        folders: reported_totals.folders,
        bytes: reported_totals.bytes,
        elapsed_secs: input.elapsed_secs,
        throttled: input.throttled,
        timeouts: input.timeouts,
        top_prefixes: input.top_prefixes.to_vec(),
        requests: input.window.list_requests,
        probes: input.window.probes,
        hedged: input.window.hedged,
        head_requests: input.window.head_requests,
        segments: input.segments_started,
        avg_concurrency: (input.window.avg_concurrency * 10.0).round() / 10.0,
        peak_concurrency: input.window.peak_concurrency,
    });

    let emit_diff = input.has_diff_data
        || (input.job_mode == RunMode::BiDir && (input.resumed || emit_diff_from_wal));
    result.diff = emit_diff.then_some(s3tl::core::DiffCounts {
        left_only: reported_totals.left_only,
        right_only: reported_totals.right_only,
        changed: reported_totals.changed,
        equal: reported_totals.equal,
        verified_equal: reported_totals.verified_equal,
        unverified: reported_totals.unverified,
    });

    if let Some(warning) = extra_warning {
        result.warnings.push(warning);
    }

    if input.refused_heads > 0
        && output_kept
        && reported_totals.unverified > input.prior_totals.unverified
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

    if input.dir.is_some() {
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
                .hint("rerun the same command with --resume"),
                None if input.dir.is_some() => {
                    Failure::interrupted("interrupted; no checkpoint was saved")
                }
                None if input.is_s3_output => {
                    Failure::interrupted("interrupted; nothing was written to the S3 output")
                        .hint("rerun the command (an S3 output is not resumable)")
                }
                None => Failure::interrupted("interrupted; the output is partial"),
            };
        }
        result.fail(f);
    }

    result
}

/// Convert a [`LocalRollback`] outcome + failure into a terminal [`LocalCommitState`].
fn state_from_rollback(
    rb: LocalRollback,
    failure: Failure,
    write_result_if_resumable: bool,
) -> LocalCommitState {
    match rb {
        LocalRollback::Reverted(Some(prior)) => LocalCommitState::Resumable {
            checkpoint: Box::new(prior),
            files_source: ResumableFilesSource::RevertedToPrior,
            write_result_on_emit: write_result_if_resumable,
            failure,
        },
        LocalRollback::Preserved(surviving) => LocalCommitState::Resumable {
            checkpoint: Box::new(surviving),
            files_source: ResumableFilesSource::SurvivingWal,
            write_result_on_emit: write_result_if_resumable,
            failure,
        },
        LocalRollback::Reverted(None) | LocalRollback::Inconsistent => {
            LocalCommitState::Discarded { failure }
        }
    }
}

struct LocalFinalizeContext<'a> {
    dir: &'a Path,
    identity: s3tl::checkpoint::CheckpointIdentity,
    job_mode: RunMode,
    resumed: bool,
    prior_seq: Option<u64>,
    cumulative_totals: s3tl::checkpoint::WalTotals,
    objects_plus_folders: usize,
    parts: &'a [core::OutputPart],
    progress: Option<ResumeProgress>,
}

/// Execute the local `-o DIR` commit / checkpoint / rollback state machine and
/// return `(final_result, write_result_on_emit)`.
fn finalize_local(
    ops: &mut impl LocalCommitOps,
    ctx: LocalFinalizeContext<'_>,
    proj_input: &RunProjectionInput<'_>,
    initial_failure: Option<Failure>,
) -> (RunResult, bool) {
    let keep = match &initial_failure {
        None => true,
        Some(f) => {
            let stoppable = f.exit == ExitCode::Interrupted
                || matches!(f.exit, ExitCode::Retryable | ExitCode::Setup);
            match ctx.job_mode {
                RunMode::List => {
                    f.exit == ExitCode::Interrupted || (stoppable && ctx.objects_plus_folders > 0)
                }
                RunMode::BiDir => stoppable && ctx.progress.is_some(),
            }
        }
    };

    let state = if !keep {
        let rb = rollback_local(
            ops,
            ctx.dir,
            &ctx.identity,
            ctx.resumed,
            &[],
            ctx.parts,
            false,
        );
        state_from_rollback(
            rb,
            initial_failure.expect("keep is always true when initial_failure is None"),
            true,
        )
    } else {
        match ops.commit_parts(ctx.dir, ctx.parts, initial_failure.is_none()) {
            Err(e) => {
                let rb = rollback_local(
                    ops,
                    ctx.dir,
                    &ctx.identity,
                    ctx.resumed,
                    &[],
                    ctx.parts,
                    false,
                );
                state_from_rollback(rb, Failure::output(e), true)
            }
            Ok(published) => match initial_failure {
                None => {
                    let committed_state = LocalCommitState::Committed {
                        extra_warning: None,
                    };
                    let committed_result = project_result(
                        proj_input,
                        DatasetProjection::Local {
                            state: &committed_state,
                            files: ops.committed_files(ctx.dir),
                        },
                    );
                    match ops.write_result(ctx.dir, &committed_result) {
                        Err(e) => {
                            let rb = rollback_local(
                                ops,
                                ctx.dir,
                                &ctx.identity,
                                ctx.resumed,
                                &published,
                                &[],
                                false,
                            );
                            let failure = match &rb {
                                LocalRollback::Reverted(Some(_)) => Failure::output(format!(
                                    "cannot write {}: {}; this run's parts were removed so the dataset stays as it was",
                                    super::RESULT_FILE,
                                    e
                                ))
                                .hint("fix the directory, then --resume continues from the checkpoint"),
                                LocalRollback::Reverted(None) => Failure::output(format!(
                                    "cannot write {}: {}; this run's parts were removed so the dataset stays as it was",
                                    super::RESULT_FILE,
                                    e
                                ))
                                .hint("fix the directory, then rerun"),
                                LocalRollback::Preserved(_) => Failure::output(format!(
                                    "cannot write {}: {}; the checkpoint could not be rolled back, so its parts were preserved",
                                    super::RESULT_FILE,
                                    e
                                ))
                                .hint("fix the directory, then --resume continues from the checkpoint"),
                                LocalRollback::Inconsistent => Failure::output(format!(
                                    "cannot write {}: {}; the checkpoint could not be rolled back and is unreadable",
                                    super::RESULT_FILE,
                                    e
                                ))
                                .hint("fix the directory, then list again into a new directory"),
                            };
                            state_from_rollback(rb, failure, false)
                        }
                        Ok(()) => {
                            ops.close_wal_handle();
                            match ops.remove_checkpoint(ctx.dir) {
                                Ok(s3tl::checkpoint::WalRemoveOutcome::Removed) => {
                                    return (committed_result, false);
                                }
                                Ok(s3tl::checkpoint::WalRemoveOutcome::RemovedSyncFailed(e)) => {
                                    let warning = format!(
                                        "checkpoint removed but syncing output directory failed ({e})"
                                    );
                                    let warned_state = LocalCommitState::Committed {
                                        extra_warning: Some(warning),
                                    };
                                    let warned_result = project_result(
                                        proj_input,
                                        DatasetProjection::Local {
                                            state: &warned_state,
                                            files: ops.committed_files(ctx.dir),
                                        },
                                    );
                                    let _ = ops.write_result(ctx.dir, &warned_result);
                                    return (warned_result, false);
                                }
                                Err(e) => {
                                    let rb = rollback_local(
                                        ops,
                                        ctx.dir,
                                        &ctx.identity,
                                        ctx.resumed,
                                        &published,
                                        &[],
                                        true,
                                    );
                                    let failure = match &rb {
                                        LocalRollback::Reverted(Some(_))
                                        | LocalRollback::Preserved(_) => Failure::output(format!(
                                            "the listing finished but its checkpoint could not be removed \
                                             ({}); the dataset was left in a resumable state",
                                            e
                                        ))
                                        .hint("--resume continues from the checkpoint"),
                                        LocalRollback::Reverted(None) => Failure::output(format!(
                                            "the listing finished but its checkpoint could not be \
                                             removed ({}); this run's parts were rolled back so the \
                                             dataset is not left inconsistent",
                                            e
                                        ))
                                        .hint("rerun into an empty directory"),
                                        LocalRollback::Inconsistent => Failure::output(format!(
                                            "the listing finished but its checkpoint could not be \
                                             removed ({}) and is unreadable; the dataset could not be \
                                             rolled back",
                                            e
                                        ))
                                        .hint("list again into a new directory"),
                                    };
                                    state_from_rollback(rb, failure, true)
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
                                ctx.identity.clone(),
                                progress.remaining,
                                next_seq,
                                ctx.cumulative_totals,
                            )
                        }
                        None => Err("no resume progress was recorded".to_string()),
                    };
                    match saved {
                        Ok(cp) => LocalCommitState::Resumable {
                            checkpoint: Box::new(cp),
                            files_source: ResumableFilesSource::CurrentRun,
                            write_result_on_emit: true,
                            failure: run_failure,
                        },
                        Err(e) => {
                            let rb = rollback_local(
                                ops,
                                ctx.dir,
                                &ctx.identity,
                                ctx.resumed,
                                &published,
                                &[],
                                false,
                            );
                            let failure = match &rb {
                                LocalRollback::Reverted(Some(_)) => Failure::output(format!(
                                    "the run stopped, and the checkpoint could not be saved ({}); \
                                     this run's parts were removed so the dataset stays consistent",
                                    e
                                ))
                                .hint("--resume continues from the previous checkpoint"),
                                LocalRollback::Reverted(None) => Failure::output(format!(
                                    "the run stopped, and the checkpoint could not be saved ({}); \
                                     this run's parts were removed so the dataset stays consistent",
                                    e
                                ))
                                .hint("rerun into an empty directory"),
                                LocalRollback::Preserved(_) => Failure::output(format!(
                                    "the run stopped, and the checkpoint could not be saved ({}); \
                                     the existing checkpoint could not be rolled back, so its parts were preserved",
                                    e
                                ))
                                .hint("--resume continues from the previous checkpoint"),
                                LocalRollback::Inconsistent => Failure::output(format!(
                                    "the run stopped, and the checkpoint could not be saved ({}); \
                                     the existing checkpoint could not be rolled back and is unreadable",
                                    e
                                ))
                                .hint("list again into a new directory"),
                            };
                            state_from_rollback(rb, failure, true)
                        }
                    }
                }
            },
        }
    };

    let write_result_on_emit = matches!(
        state,
        LocalCommitState::Resumable {
            write_result_on_emit: true,
            ..
        }
    );
    let result = project_result(
        proj_input,
        DatasetProjection::Local {
            state: &state,
            files: ops.committed_files(ctx.dir),
        },
    );
    (result, write_result_on_emit)
}

/// The run's failure, if any: an output error, then a listing error, then
/// the interrupt (a real failure must not read as a resumable interrupt).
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

/// Ctrl-C after everything was listed and written: the outputs are
/// complete, so the run reports success.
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

    // Disarm 2nd-signal immediate `process::exit` while performing local
    // atomic rename/WAL/`_result.json` commits so a rapid double Ctrl-C cannot
    // tear dataset atomicity. S3 network commits keep 2nd-signal force-exit
    // armed so a stalled remote endpoint cannot hang the process; only the
    // 15 s-bounded `abort_all()` cleanup temporarily disarms it below.
    if matches!(job.output, Output::Dir(_)) {
        signal_state.can_force_exit.store(false, Ordering::Release);
    }

    let prior_totals = job
        .resume_from
        .as_ref()
        .map_or_else(s3tl::checkpoint::WalTotals::default, |cp| cp.totals);
    let run_totals = s3tl::checkpoint::WalTotals {
        objects: data.objects,
        folders: data.folders,
        bytes: data.bytes,
        left_only: data.diff.as_ref().map_or(0, |d| d.left_only),
        right_only: data.diff.as_ref().map_or(0, |d| d.right_only),
        changed: data.diff.as_ref().map_or(0, |d| d.changed),
        equal: data.diff.as_ref().map_or(0, |d| d.equal),
        verified_equal: data.diff.as_ref().map_or(0, |d| d.verified_equal),
        unverified: data.diff.as_ref().map_or(0, |d| d.unverified),
    };
    let cumulative_totals = prior_totals.saturating_add(run_totals);
    let window = s3tl::window::aggregate_stats(&listing.windows);
    let refused_heads = listing.refused_heads.as_ref().map_or(0, |n| {
        s3tl::checksum::refused_head_count(n.load(Ordering::Acquire))
    });

    let dir_buf = job.output.dir().map(Path::to_path_buf);
    let proj_input = RunProjectionInput {
        base_result: &result,
        job_mode: job.mode.clone(),
        output_info: job.output_info(),
        dir: dir_buf.as_deref(),
        is_s3_output: matches!(job.output, Output::S3(_)),
        resumed: job.resume_from.is_some(),
        prior_totals,
        run_totals,
        rows_written: data.rows_written,
        first_part: job.first_part,
        has_diff_data: data.diff.is_some(),
        elapsed_secs: (started.elapsed().as_secs_f64() * 1000.0).round() / 1000.0,
        throttled: metrics.throttled_responses + window.probes_throttled as usize,
        timeouts: metrics.s3_client_timeouts + metrics.stream_timeouts,
        top_prefixes: &data.top_prefixes,
        window: &window,
        segments_started: g_state.segments_started(),
        refused_heads,
    };

    let (final_result, result_dir) = if let Some(dir) = dir_buf.as_deref() {
        let progress = listing
            .resume_slot
            .as_ref()
            .and_then(|slot| slot.lock().unwrap_or_else(|e| e.into_inner()).take());
        let identity = job.identity();
        let prior_seq = job.resume_from.as_ref().map(|cp| cp.seq);
        let creates_dir = job.creates_dir;
        let mut ops = RealLocalCommitOps {
            wal: listing.wal.as_deref(),
            creates_dir,
            dir_lock: &mut job.dir_lock,
        };
        let (final_result, write_on_emit) = finalize_local(
            &mut ops,
            LocalFinalizeContext {
                dir,
                identity,
                job_mode: job.mode,
                resumed: job.resume_from.is_some(),
                prior_seq,
                cumulative_totals,
                objects_plus_folders: data.objects + data.folders,
                parts: &data.parts,
                progress,
            },
            &proj_input,
            initial_failure,
        );
        (final_result, write_on_emit.then(|| dir.to_path_buf()))
    } else if let Some(out) = &listing.s3_output {
        if initial_failure.is_none() {
            out.enter_commit();
            match rt.block_on(out.commit(&data.parts)) {
                Ok(objects) => {
                    let committed = project_result(
                        &proj_input,
                        DatasetProjection::Plain {
                            output_kept: true,
                            s3_objects: Some(&objects),
                            failure: None,
                        },
                    );
                    // `_result.json` is the last object of a committed S3 dataset;
                    // without it the dataset is taken back.
                    let body = format!("{}\n", committed.to_json()).into_bytes();
                    let stored = match rt.block_on(out.put_result(body)) {
                        Ok(()) => Ok(()),
                        Err(e) => match rt.block_on(out.result_exists()) {
                            Some(true) => Ok(()),
                            _ => Err(e),
                        },
                    };
                    match stored {
                        Ok(()) => (committed, None),
                        Err(e) => {
                            rt.block_on(out.remove_result());
                            rt.block_on(out.unpublish(&objects));
                            let reverted = project_result(
                                &proj_input,
                                DatasetProjection::Plain {
                                    output_kept: false,
                                    s3_objects: None,
                                    failure: Some(Failure::output(format!(
                                        "{}; the committed parts were removed",
                                        e
                                    ))),
                                },
                            );
                            (reverted, None)
                        }
                    }
                }
                Err(e) => (
                    project_result(
                        &proj_input,
                        DatasetProjection::Plain {
                            output_kept: false,
                            s3_objects: None,
                            failure: Some(Failure::output(e)),
                        },
                    ),
                    None,
                ),
            }
        } else {
            // `abort_all()` is strictly bounded (15 s); temporarily disarm
            // 2nd-signal force-exit so rapid double Ctrl-C doesn't orphan
            // multipart uploads, then restore immediately.
            signal_state.can_force_exit.store(false, Ordering::Release);
            rt.block_on(out.abort_all());
            signal_state.can_force_exit.store(true, Ordering::Release);
            (
                project_result(
                    &proj_input,
                    DatasetProjection::Plain {
                        output_kept: false,
                        s3_objects: None,
                        failure: initial_failure,
                    },
                ),
                None,
            )
        }
    } else {
        (
            project_result(
                &proj_input,
                DatasetProjection::Plain {
                    output_kept: true,
                    s3_objects: None,
                    failure: initial_failure,
                },
            ),
            None,
        )
    };

    Outcome {
        result: final_result,
        stdout_is_data,
        result_dir,
        stored: None,
        dir_lock: job.dir_lock.take(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn part(index: usize, rows: usize) -> core::OutputPart {
        core::OutputPart { index, rows }
    }

    #[test]
    fn commit_publishes_all_parts_or_none() {
        let dir = tempfile::tempdir().unwrap();
        for i in [0, 1] {
            std::fs::write(data_map::tmp_part_path(dir.path(), i), b"x").unwrap();
        }
        // Part 2's temp file is missing: its commit fails after 0 and 1
        // were renamed, and both must be taken back.
        let err =
            commit_parts(dir.path(), &[part(0, 1), part(1, 1), part(2, 1)], true).unwrap_err();
        assert!(err.contains("cannot commit"), "{}", err);
        for i in [0, 1, 2] {
            assert!(!dir.path().join(data_map::part_file_name(i)).exists());
        }

        for i in [0, 1] {
            std::fs::write(data_map::tmp_part_path(dir.path(), i), b"x").unwrap();
        }
        let published = commit_parts(dir.path(), &[part(0, 1), part(1, 1)], true).unwrap();
        assert_eq!(published.len(), 2);
        assert!(published.iter().all(|p| p.exists()));
        unpublish(dir.path(), &published);
        assert!(published.iter().all(|p| !p.exists()));
    }

    #[test]
    fn empty_parts_are_dropped_unless_completed_dataset_would_be_empty() {
        let dir = tempfile::tempdir().unwrap();
        for i in [0, 1] {
            std::fs::write(data_map::tmp_part_path(dir.path(), i), b"x").unwrap();
        }
        let published = commit_parts(dir.path(), &[part(0, 0), part(1, 0)], true).unwrap();
        assert_eq!(
            published,
            vec![dir.path().join(data_map::part_file_name(0))]
        );
        assert!(!data_map::tmp_part_path(dir.path(), 1).exists());

        // Interrupted fresh run with 0 rows must NOT commit an empty part-00000.parquet.
        let dir2 = tempfile::tempdir().unwrap();
        std::fs::write(data_map::tmp_part_path(dir2.path(), 0), b"x").unwrap();
        let published2 = commit_parts(dir2.path(), &[part(0, 0)], false).unwrap();
        assert!(published2.is_empty());
        assert!(!dir2.path().join(data_map::part_file_name(0)).exists());
        assert!(!data_map::tmp_part_path(dir2.path(), 0).exists());
    }

    // ── Deterministic Fault-Injection Matrix for Local Dataset Commit State Machine ──

    struct FaultyCommitOps {
        commit_err: Option<String>,
        save_cp_err: Option<String>,
        write_result_err: Option<String>,
        remove_cp_outcome: Result<s3tl::checkpoint::WalRemoveOutcome, String>,
        rollback_outcome: s3tl::checkpoint::RollbackOutcome,
        surviving_cp: Option<Checkpoint>,
        prior_files: Vec<FileInfo>,
        new_files: Vec<FileInfo>,
        // Observable side effects
        published: Vec<PathBuf>,
        unpublished: Vec<PathBuf>,
        result_writes: usize,
        result_removed: bool,
        dir_cleaned: bool,
        temp_removed: bool,
        wal_closed: bool,
    }

    impl FaultyCommitOps {
        fn new(prior_files: Vec<FileInfo>, new_files: Vec<FileInfo>) -> Self {
            Self {
                commit_err: None,
                save_cp_err: None,
                write_result_err: None,
                remove_cp_outcome: Ok(s3tl::checkpoint::WalRemoveOutcome::Removed),
                rollback_outcome: s3tl::checkpoint::RollbackOutcome::Reverted,
                surviving_cp: None,
                prior_files,
                new_files,
                published: Vec::new(),
                unpublished: Vec::new(),
                result_writes: 0,
                result_removed: false,
                dir_cleaned: false,
                temp_removed: false,
                wal_closed: false,
            }
        }
    }

    impl LocalCommitOps for FaultyCommitOps {
        fn commit_parts(
            &mut self,
            dir: &Path,
            parts: &[core::OutputPart],
            _allow_empty_part: bool,
        ) -> Result<Vec<PathBuf>, String> {
            if let Some(e) = &self.commit_err {
                return Err(e.clone());
            }
            let paths: Vec<PathBuf> = parts
                .iter()
                .map(|p| dir.join(data_map::part_file_name(p.index)))
                .collect();
            self.published = paths.clone();
            Ok(paths)
        }

        fn unpublish(&mut self, _dir: &Path, published: &[PathBuf]) {
            self.unpublished.extend(published.iter().cloned());
        }

        fn rollback_wal(&mut self) -> s3tl::checkpoint::RollbackOutcome {
            self.rollback_outcome
        }

        fn close_wal_handle(&mut self) {
            self.wal_closed = true;
        }

        fn next_wal_seq(&self, fallback: u64) -> u64 {
            fallback
        }

        fn load_checkpoint(
            &self,
            _dir: &Path,
            _identity: &s3tl::checkpoint::CheckpointIdentity,
        ) -> Option<Checkpoint> {
            self.surviving_cp.clone()
        }

        fn save_checkpoint(
            &mut self,
            _dir: &Path,
            identity: s3tl::checkpoint::CheckpointIdentity,
            remaining: Vec<s3tl::checkpoint::ResumeRange>,
            seq: u64,
            totals: s3tl::checkpoint::WalTotals,
        ) -> Result<Checkpoint, String> {
            if let Some(e) = &self.save_cp_err {
                return Err(e.clone());
            }
            let mut names: Vec<String> = self
                .prior_files
                .iter()
                .chain(&self.new_files)
                .filter_map(|f| {
                    Path::new(&f.path)
                        .file_name()
                        .and_then(|n| n.to_str())
                        .map(str::to_string)
                })
                .collect();
            names.sort();
            let mut cp = Checkpoint::new(identity, remaining)
                .with_seq(seq)
                .with_totals(totals);
            cp.parts = Some(names);
            Ok(cp)
        }

        fn remove_checkpoint(
            &mut self,
            _dir: &Path,
        ) -> Result<s3tl::checkpoint::WalRemoveOutcome, String> {
            self.remove_cp_outcome.clone()
        }

        fn write_result(&mut self, _dir: &Path, _result: &RunResult) -> Result<(), String> {
            if let Some(e) = &self.write_result_err {
                return Err(e.clone());
            }
            self.result_writes += 1;
            Ok(())
        }

        fn remove_result_file(&mut self, _dir: &Path) {
            self.result_removed = true;
        }

        fn remove_temp_parts(&mut self, _dir: &Path, _parts: &[core::OutputPart]) {
            self.temp_removed = true;
        }

        fn cleanup_empty_created_dir(&mut self, _dir: &Path) {
            self.dir_cleaned = true;
        }

        fn committed_files(&self, _dir: &Path) -> Vec<FileInfo> {
            let unpub: std::collections::HashSet<&Path> =
                self.unpublished.iter().map(PathBuf::as_path).collect();
            self.prior_files
                .iter()
                .chain(if self.published.is_empty() {
                    &[][..]
                } else {
                    &self.new_files[..]
                })
                .filter(|f| !unpub.contains(Path::new(&f.path)))
                .cloned()
                .collect()
        }
    }

    fn test_identity() -> s3tl::checkpoint::CheckpointIdentity {
        s3tl::checkpoint::CheckpointIdentity {
            bucket: "b".into(),
            prefix: String::new(),
            endpoint_url: None,
            delimiter: String::new(),
            max_keys: None,
            versions: false,
            target: None,
            compare: None,
        }
    }

    fn make_cp(parts: &[&str], totals: s3tl::checkpoint::WalTotals, ranges: usize) -> Checkpoint {
        let mut cp = Checkpoint::new(
            test_identity(),
            (0..ranges)
                .map(|i| s3tl::checkpoint::ResumeRange {
                    start_after: format!("k{i}"),
                    end: None,
                    prefix: None,
                    end_exclusive: false,
                })
                .collect(),
        )
        .with_seq(2)
        .with_totals(totals);
        cp.parts = Some(parts.iter().map(|s| (*s).to_string()).collect());
        cp
    }

    fn assert_result_invariants(
        res: &RunResult,
        expect_resumable: bool,
        expect_refused_warn: bool,
    ) {
        assert_eq!(res.ok, res.error.is_none());
        let resume = res
            .resume
            .as_ref()
            .expect("local dir always has resume info");
        assert_eq!(
            resume.checkpoint.is_some(),
            expect_resumable,
            "checkpoint presence mismatch: {:?}",
            res
        );
        if expect_resumable {
            assert!(resume.remaining_ranges > 0);
            let hint = res
                .error
                .as_ref()
                .and_then(|e| e.hint.as_deref())
                .unwrap_or("");
            assert!(
                hint.contains("--resume"),
                "resumable failure must advertise --resume in hint: {hint:?}"
            );
        } else {
            assert_eq!(resume.remaining_ranges, 0);
            if let Some(hint) = res.error.as_ref().and_then(|e| e.hint.as_deref()) {
                assert!(
                    !hint.contains("--resume"),
                    "non-resumable failure must NEVER advertise --resume in hint: {hint:?}"
                );
            }
        }
        let has_refused_warn = res
            .warnings
            .iter()
            .any(|w| w.contains("HeadObject was refused"));
        assert_eq!(
            has_refused_warn, expect_refused_warn,
            "refused HeadObject warning mismatch: warnings={:?}, error={:?}",
            res.warnings, res.error
        );
    }

    #[test]
    fn fault_injection_matrix_enforces_local_commit_and_projection_invariants() {
        use s3tl::checkpoint::{RollbackOutcome, WalRemoveOutcome, WalTotals};

        let dir = Path::new("/tmp/s3tl-fault-matrix");
        let base_result = RunResult::new("diff");
        let window = s3tl::window::WindowStats::default();
        let prior_totals = WalTotals {
            objects: 100,
            bytes: 1000,
            equal: 90,
            unverified: 2,
            ..Default::default()
        };
        let run_totals = WalTotals {
            objects: 50,
            bytes: 500,
            equal: 40,
            changed: 5,
            unverified: 3,
            ..Default::default()
        };
        let mid_wal_totals = WalTotals {
            objects: 120,
            bytes: 1200,
            equal: 105,
            changed: 2,
            unverified: 4,
            ..Default::default()
        };
        let prior_file = FileInfo {
            path: dir.join("part-00000.parquet").display().to_string(),
            rows: 10,
            bytes: 100,
        };
        let new_file_1 = FileInfo {
            path: dir.join("part-00001.parquet").display().to_string(),
            rows: 5,
            bytes: 50,
        };
        let new_file_2 = FileInfo {
            path: dir.join("part-00002.parquet").display().to_string(),
            rows: 7,
            bytes: 70,
        };

        let run_case = |resumed: bool,
                        refused_heads: usize,
                        initial_failure: Option<Failure>,
                        ops: &mut FaultyCommitOps|
         -> (RunResult, bool) {
            let p_totals = if resumed {
                prior_totals
            } else {
                WalTotals::default()
            };
            let first_part = if resumed { 1 } else { 0 };
            let parts = if resumed {
                vec![part(1, 5), part(2, 7)]
            } else {
                vec![part(0, 5), part(1, 7)]
            };
            let proj = RunProjectionInput {
                base_result: &base_result,
                job_mode: RunMode::BiDir,
                output_info: OutputInfo {
                    format: "parquet",
                    path: Some(dir.display().to_string()),
                    files: Vec::new(),
                    rows: 0,
                },
                dir: Some(dir),
                is_s3_output: false,
                resumed,
                prior_totals: p_totals,
                run_totals,
                rows_written: 12,
                first_part,
                has_diff_data: true,
                elapsed_secs: 1.0,
                throttled: 0,
                timeouts: 0,
                top_prefixes: &[],
                window: &window,
                segments_started: 2,
                refused_heads,
            };
            let ctx = LocalFinalizeContext {
                dir,
                identity: test_identity(),
                job_mode: RunMode::BiDir,
                resumed,
                prior_seq: resumed.then_some(1),
                cumulative_totals: p_totals.saturating_add(run_totals),
                objects_plus_folders: 50,
                parts: &parts,
                progress: Some(ResumeProgress {
                    remaining: vec![s3tl::checkpoint::ResumeRange {
                        start_after: "m".into(),
                        end: None,
                        prefix: None,
                        end_exclusive: false,
                    }],
                    ranges_with_progress: 1,
                }),
            };
            finalize_local(ops, ctx, &proj, initial_failure)
        };

        // 1) Happy path (fresh & resumed), including RemovedSyncFailed warning sync.
        for resumed in [false, true] {
            let mut ops = FaultyCommitOps::new(
                if resumed {
                    vec![prior_file.clone()]
                } else {
                    vec![]
                },
                vec![new_file_1.clone(), new_file_2.clone()],
            );
            let (res, write_on_emit) = run_case(resumed, 3, None, &mut ops);
            assert!(res.ok);
            assert!(!write_on_emit);
            assert_eq!(ops.result_writes, 1);
            assert!(ops.wal_closed);
            assert_eq!(res.output.as_ref().unwrap().rows, 12);
            assert_result_invariants(&res, false, true);

            let mut sync_ops = FaultyCommitOps::new(
                if resumed {
                    vec![prior_file.clone()]
                } else {
                    vec![]
                },
                vec![new_file_1.clone(), new_file_2.clone()],
            );
            sync_ops.remove_cp_outcome = Ok(WalRemoveOutcome::RemovedSyncFailed("EIO".to_string()));
            let (res2, write_on_emit2) = run_case(resumed, 0, None, &mut sync_ops);
            assert!(res2.ok);
            assert!(!write_on_emit2);
            assert_eq!(
                sync_ops.result_writes, 2,
                "must rewrite _result.json with sync warning"
            );
            assert!(res2.warnings.iter().any(|w| w.contains("EIO")));
            assert_result_invariants(&res2, false, false);
        }

        // 2) write_result_file failure across all 4 rollback outcomes × {fresh, resumed}.
        for resumed in [false, true] {
            for (rb, has_cp, expect_resumable, expect_refused_warn) in [
                (RollbackOutcome::Reverted, resumed, resumed, false),
                (RollbackOutcome::PreservedWal, true, true, true),
                (RollbackOutcome::PreservedWal, false, false, false),
                (RollbackOutcome::Inconsistent, false, false, false),
            ] {
                let mut ops = FaultyCommitOps::new(
                    if resumed {
                        vec![prior_file.clone()]
                    } else {
                        vec![]
                    },
                    vec![new_file_1.clone(), new_file_2.clone()],
                );
                ops.write_result_err = Some("ENOSPC".into());
                ops.rollback_outcome = rb;
                if has_cp {
                    ops.surviving_cp = Some(if rb == RollbackOutcome::PreservedWal {
                        let kept_parts: &[&str] = if resumed {
                            &["part-00000.parquet", "part-00001.parquet"]
                        } else {
                            &["part-00000.parquet"]
                        };
                        make_cp(kept_parts, mid_wal_totals, 2)
                    } else {
                        make_cp(&["part-00000.parquet"], prior_totals, 1)
                    });
                }
                let (res, write_on_emit) = run_case(resumed, 3, None, &mut ops);
                assert!(!res.ok);
                assert!(
                    !write_on_emit,
                    "must not retry _result.json right after write failure"
                );
                assert_result_invariants(&res, expect_resumable, expect_refused_warn);
                if !expect_resumable {
                    assert_eq!(res.output.as_ref().unwrap().rows, 0);
                }
                if !resumed && rb == RollbackOutcome::Reverted {
                    assert!(
                        ops.dir_cleaned,
                        "fresh reverted run must clean empty created dir"
                    );
                }
                if rb == RollbackOutcome::PreservedWal && has_cp {
                    // The final part outside the surviving WAL must be unpublished.
                    let extra_part = if resumed {
                        "part-00002.parquet"
                    } else {
                        "part-00001.parquet"
                    };
                    assert!(
                        ops.unpublished.iter().any(|p| p.ends_with(extra_part)),
                        "expected {extra_part} to be unpublished, got {:?}",
                        ops.unpublished
                    );
                    assert_eq!(res.stats.as_ref().unwrap().objects, mid_wal_totals.objects);
                }
            }
        }

        // 3) Checkpoint::remove failure across all rollback outcomes × {fresh, resumed}.
        for resumed in [false, true] {
            for (rb, has_cp, expect_resumable, expect_result_removed) in [
                (RollbackOutcome::Reverted, resumed, resumed, !resumed),
                (RollbackOutcome::PreservedWal, true, true, false),
                (RollbackOutcome::PreservedWal, false, false, true),
                (RollbackOutcome::Inconsistent, false, false, true),
            ] {
                let mut ops = FaultyCommitOps::new(
                    if resumed {
                        vec![prior_file.clone()]
                    } else {
                        vec![]
                    },
                    vec![new_file_1.clone(), new_file_2.clone()],
                );
                ops.remove_cp_outcome = Err("EACCES".into());
                ops.rollback_outcome = rb;
                if has_cp {
                    ops.surviving_cp = Some(if rb == RollbackOutcome::PreservedWal {
                        make_cp(
                            &["part-00000.parquet", "part-00001.parquet"],
                            mid_wal_totals,
                            2,
                        )
                    } else {
                        make_cp(&["part-00000.parquet"], prior_totals, 1)
                    });
                }
                let expect_warn = rb == RollbackOutcome::PreservedWal && has_cp;
                let (res, write_on_emit) = run_case(resumed, 3, None, &mut ops);
                assert!(!res.ok);
                assert_eq!(write_on_emit, expect_resumable);
                assert_eq!(ops.result_removed, expect_result_removed);
                assert_result_invariants(&res, expect_resumable, expect_warn);
            }
        }

        // 4) Interrupted run with Checkpoint::save failure & access_denied suppression of refused_warning.
        {
            let mut ops = FaultyCommitOps::new(vec![], vec![new_file_1.clone()]);
            ops.save_cp_err = Some("EIO".into());
            ops.rollback_outcome = RollbackOutcome::Inconsistent;
            let (res, write_on_emit) =
                run_case(false, 4, Some(Failure::interrupted("ctrl-c")), &mut ops);
            assert!(!res.ok);
            assert!(!write_on_emit);
            assert_result_invariants(&res, false, false);
        }
        {
            let mut ops = FaultyCommitOps::new(vec![], vec![new_file_1]);
            let access_denied = Failure::from_error_kind(
                s3tl::error::ErrorKind::AccessDenied,
                "cannot HeadObject bucket",
            );
            let (res, _) = run_case(false, 5, Some(access_denied), &mut ops);
            assert!(!res.ok);
            assert_eq!(res.error.as_ref().unwrap().code, "auth.access_denied");
            // Even with refused_heads > 0 and checkpoint kept, auth.access_denied must suppress warning.
            assert_result_invariants(&res, true, false);
        }
    }
}
