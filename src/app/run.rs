//! Executing a list or diff job: region resolution, startup partitioning,
//! the listing and data-map tasks, then committing the output and the
//! checkpoint.

use super::Outcome;
use super::job::{Job, Output, SideSpec};
use super::result::{ExitCode, Failure, FileInfo, ResumeInfo, RunResult, Stats, Status};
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
    result.source = Some(job.describe_source(job.source.region.as_deref()));
    result.target = job.target.as_ref().map(|t| t.describe(t.region.as_deref()));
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

/// Roll back mid-run WAL commits and remove newly published parts. If WAL
/// rollback fails, preserve any parts referenced by the surviving checkpoint
/// so `--resume` never breaks with a missing part file. Returns `true` iff
/// the WAL was fully rolled back.
fn rollback_and_unpublish(
    dir: &Path,
    job: &Job,
    wal: Option<&s3tl::checkpoint::WalCommitter>,
    published: &[PathBuf],
) -> bool {
    let rolled_back = wal.is_none_or(|w| w.rollback());
    if rolled_back {
        unpublish(dir, published);
        return true;
    }
    if let Ok(surviving) = Checkpoint::load(dir, &job.identity()) {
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
        if !extra.is_empty() {
            unpublish(dir, &extra);
        }
    }
    false
}

fn remove_temp_parts(dir: &Path, parts: &[core::OutputPart]) {
    for part in parts {
        let _ = std::fs::remove_file(data_map::tmp_part_path(dir, part.index));
    }
}

/// A failed run leaves the dataset as it was before it: its temp parts are
/// removed, and a directory it created and left empty is removed too.
fn cleanup_failed_output(job: &mut Job, parts: &[core::OutputPart]) {
    let Some(dir) = job.output.dir().map(Path::to_path_buf) else {
        return;
    };
    remove_temp_parts(&dir, parts);
    if job.creates_dir {
        // Release and unlink `._s3tl.lock` before `remove_dir` so an empty
        // newly-created directory can actually be removed.
        if let Some(lock) = job.dir_lock.take() {
            lock.release_and_remove();
        }
        let _ = std::fs::remove_dir(&dir); // only succeeds when empty
    }
}

fn apply_wal_totals(result: &mut RunResult, totals: s3tl::checkpoint::WalTotals, emit_diff: bool) {
    if let Some(stats) = result.stats.as_mut() {
        stats.objects = totals.objects;
        stats.folders = totals.folders;
        stats.bytes = totals.bytes;
    }
    if emit_diff {
        result.diff = Some(s3tl::core::DiffCounts {
            left_only: totals.left_only,
            right_only: totals.right_only,
            changed: totals.changed,
            equal: totals.equal,
            verified_equal: totals.verified_equal,
            unverified: totals.unverified,
        });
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

fn reconcile_surviving_wal(dir: &Path, job: &Job, result: &mut RunResult, emit_diff: bool) -> bool {
    let Ok(surviving) = Checkpoint::load(dir, &job.identity()) else {
        return false;
    };
    if let Some(output) = result.output.as_mut() {
        let (files, rows) =
            filter_surviving_wal_files(job.output_info().files, &surviving, job.first_part);
        output.rows = rows;
        output.files = files;
    }
    apply_wal_totals(result, surviving.totals, emit_diff);
    result.resume = Some(ResumeInfo {
        resumed: job.resume_from.is_some(),
        checkpoint: Some(Checkpoint::path(dir).display().to_string()),
        remaining_ranges: surviving.remaining.len(),
    });
    true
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
    mut result: RunResult,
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
    let mut failure = run_failure(g_state, &metrics, interrupted);
    let mut result_dir = None;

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

    // Commit (or discard) the dataset and the checkpoint.
    let mut checkpoint_saved: Option<(String, usize)> = None;
    let mut surviving_wal: Option<Checkpoint> = None;
    let mut finished_parts: Option<Vec<PathBuf>> = None;
    let mut output_kept = true;
    if let Some(dir) = job.output.dir().map(Path::to_path_buf) {
        let keep = match &failure {
            None => true,
            Some(f) => {
                let stoppable = f.exit == ExitCode::Interrupted
                    || matches!(f.exit, ExitCode::Retryable | ExitCode::Setup);
                match job.mode {
                    RunMode::List => {
                        f.exit == ExitCode::Interrupted
                            || (stoppable && data.objects + data.folders > 0)
                    }
                    RunMode::BiDir => {
                        stoppable
                            && listing.resume_slot.as_ref().is_some_and(|slot| {
                                slot.lock().unwrap_or_else(|e| e.into_inner()).is_some()
                            })
                    }
                }
            }
        };
        if keep {
            match commit_parts(&dir, &data.parts, failure.is_none()) {
                Err(e) => {
                    failure = Some(Failure::output(e));
                    let rolled_back = listing.wal.as_ref().is_none_or(|wal| wal.rollback());
                    if rolled_back {
                        cleanup_failed_output(&mut job, &data.parts);
                        output_kept = false;
                        if job.resume_from.is_some() {
                            result_dir = Some(dir);
                        }
                    } else {
                        remove_temp_parts(&dir, &data.parts);
                        surviving_wal = Checkpoint::load(&dir, &job.identity()).ok();
                        output_kept = false;
                        result_dir = Some(dir);
                    }
                }
                Ok(published) => {
                    result_dir = Some(dir.clone());
                    if failure.is_none() {
                        finished_parts = Some(published);
                    } else {
                        let progress = listing
                            .resume_slot
                            .as_ref()
                            .and_then(|slot| slot.lock().unwrap_or_else(|e| e.into_inner()).take());
                        let saved = match progress {
                            Some(progress) => {
                                let remaining = progress.remaining.len();
                                let next_seq = listing.wal.as_ref().map_or_else(
                                    || {
                                        job.resume_from
                                            .as_ref()
                                            .map_or(1, |prev| prev.seq.saturating_add(1))
                                    },
                                    |w| w.next_seq(),
                                );
                                if let Some(wal) = &listing.wal {
                                    wal.close_wal_handle();
                                }
                                Checkpoint::new(job.identity(), progress.remaining)
                                    .with_parts_of(&dir)
                                    .with_seq(next_seq)
                                    .with_totals(cumulative_totals)
                                    .save(&dir)
                                    .map(|()| remaining)
                            }
                            None => Err("no resume progress was recorded".to_string()),
                        };
                        match saved {
                            Ok(remaining) => {
                                checkpoint_saved =
                                    Some((Checkpoint::path(&dir).display().to_string(), remaining))
                            }
                            Err(e) => {
                                let rolled_back = rollback_and_unpublish(
                                    &dir,
                                    &job,
                                    listing.wal.as_deref(),
                                    &published,
                                );
                                if !rolled_back {
                                    surviving_wal = Checkpoint::load(&dir, &job.identity()).ok();
                                }
                                output_kept = !rolled_back;
                                let resumable = job.resume_from.is_some() || !rolled_back;
                                if !resumable {
                                    result_dir = None;
                                    cleanup_failed_output(&mut job, &[]);
                                }
                                let f = Failure::output(format!(
                                    "the run stopped, and the checkpoint could not be saved ({}); {}",
                                    e,
                                    if rolled_back {
                                        "this run's parts were removed so the dataset stays consistent"
                                    } else {
                                        "the existing checkpoint could not be rolled back, so its parts were preserved"
                                    }
                                ));
                                failure = Some(if resumable {
                                    f.hint("--resume continues from the previous checkpoint")
                                } else {
                                    f.hint("rerun into an empty directory")
                                });
                            }
                        }
                    }
                }
            }
        } else {
            let rolled_back = listing.wal.as_ref().is_none_or(|wal| wal.rollback());
            if rolled_back {
                cleanup_failed_output(&mut job, &data.parts);
                output_kept = false;
                // A failed resume leaves the earlier runs' parts and checkpoint.
                if job.resume_from.is_some() {
                    result_dir = Some(dir);
                }
            } else {
                remove_temp_parts(&dir, &data.parts);
                surviving_wal = Checkpoint::load(&dir, &job.identity()).ok();
                output_kept = false;
                result_dir = Some(dir);
            }
        }
    }

    let checkpoint_left = checkpoint_saved.clone().or_else(|| {
        let dir = job.output.dir()?;
        failure.as_ref()?;
        let cp = surviving_wal.as_ref().or(job.resume_from.as_ref())?;
        let cp_path = Checkpoint::path(dir);
        cp_path
            .exists()
            .then(|| (cp_path.display().to_string(), cp.remaining.len()))
    });

    // An S3 dataset commits only a fully successful run.
    let mut s3_committed: Option<Vec<CommittedObject>> = None;
    if let Some(out) = &listing.s3_output {
        if failure.is_none() {
            out.enter_commit();
            match rt.block_on(out.commit(&data.parts)) {
                Ok(objects) => s3_committed = Some(objects),
                Err(e) => {
                    failure = Some(Failure::output(e));
                    output_kept = false;
                }
            }
        } else {
            // `abort_all()` is strictly bounded (15 s); temporarily disarm
            // 2nd-signal force-exit so rapid double Ctrl-C doesn't orphan
            // multipart uploads, then restore immediately.
            signal_state.can_force_exit.store(false, Ordering::Release);
            rt.block_on(out.abort_all());
            signal_state.can_force_exit.store(true, Ordering::Release);
            output_kept = false;
        }
    }

    let mut output = job.output_info();
    if let Some(surviving) = &surviving_wal {
        let (files, rows) = filter_surviving_wal_files(output.files, surviving, job.first_part);
        output.files = files;
        output.rows = rows;
    } else if output_kept {
        output.rows = data.rows_written;
    } else {
        output.rows = 0;
    }
    if let Some(objects) = &s3_committed {
        output.files = objects
            .iter()
            .map(|o| FileInfo {
                path: o.url.clone(),
                rows: o.rows,
                bytes: o.bytes,
            })
            .collect();
    }
    result.output = Some(output);
    let window = s3tl::window::aggregate_stats(&listing.windows);
    let reported_totals = if let Some(cp) = &surviving_wal {
        cp.totals
    } else if !output_kept && job.resume_from.is_some() {
        prior_totals
    } else {
        cumulative_totals
    };
    result.stats = Some(Stats {
        objects: reported_totals.objects,
        folders: reported_totals.folders,
        bytes: reported_totals.bytes,
        elapsed_secs: (started.elapsed().as_secs_f64() * 1000.0).round() / 1000.0,
        throttled: metrics.throttled_responses + window.probes_throttled as usize,
        timeouts: metrics.s3_client_timeouts + metrics.stream_timeouts,
        top_prefixes: data.top_prefixes.clone(),
        requests: window.list_requests,
        probes: window.probes,
        hedged: window.hedged,
        head_requests: window.head_requests,
        segments: g_state.segments_started(),
        avg_concurrency: (window.avg_concurrency * 10.0).round() / 10.0,
        peak_concurrency: window.peak_concurrency,
    });
    let emit_diff = data.diff.is_some()
        || (job.mode == RunMode::BiDir && (job.resume_from.is_some() || surviving_wal.is_some()));
    result.diff = emit_diff.then_some(s3tl::core::DiffCounts {
        left_only: reported_totals.left_only,
        right_only: reported_totals.right_only,
        changed: reported_totals.changed,
        equal: reported_totals.equal,
        verified_equal: reported_totals.verified_equal,
        unverified: reported_totals.unverified,
    });
    let refused = listing
        .refused_heads
        .as_ref()
        .map_or(0, |n| n.load(Ordering::Relaxed));
    let refused_warning = (refused > 0
        && output_kept
        && run_totals.unverified > 0
        && failure
            .as_ref()
            .is_none_or(|f| f.error.code != "auth.access_denied"))
    .then(|| {
        format!(
            "--compare checksum: HeadObject was refused for {} object(s) whose bucket the \
             credentials can list (an object ACL, a policy on its prefix, SSE-C); \
             their pairs are counted in diff.unverified",
            refused
        )
    });
    if let Some(ref w) = refused_warning {
        result.warnings.push(w.clone());
    }
    if job.output.dir().is_some() {
        let resumed = job.resume_from.is_some();
        result.resume = Some(match &checkpoint_left {
            Some((path, remaining)) => ResumeInfo {
                resumed,
                checkpoint: Some(path.clone()),
                remaining_ranges: *remaining,
            },
            None => ResumeInfo {
                resumed,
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
                None if job.output.dir().is_some() => {
                    Failure::interrupted("interrupted; no checkpoint was saved")
                }
                None if matches!(job.output, Output::S3(_)) => {
                    Failure::interrupted("interrupted; nothing was written to the S3 output")
                        .hint("rerun the command (an S3 output is not resumable)")
                }
                None => Failure::interrupted("interrupted; the output is partial"),
            };
        }
        result.fail(f);
    }
    if let (Some(published), Some(dir)) = (
        finished_parts.take(),
        job.output.dir().map(Path::to_path_buf),
    ) {
        match super::write_result_file(&dir, &result) {
            Err(e) => {
                let rolled_back =
                    rollback_and_unpublish(&dir, &job, listing.wal.as_deref(), &published);
                let had_resume = job.resume_from.is_some();
                if rolled_back {
                    if !had_resume {
                        cleanup_failed_output(&mut job, &[]);
                    }
                    if let Some(ref w) = refused_warning {
                        result.warnings.retain(|x| x != w);
                    }
                    if let Some(output) = result.output.as_mut() {
                        output
                            .files
                            .retain(|f| !published.iter().any(|p| p.ends_with(&f.path)));
                        output.rows = 0;
                    }
                    if let Some(cp) = job.resume_from.as_ref() {
                        apply_wal_totals(&mut result, cp.totals, emit_diff);
                        result.resume = Some(ResumeInfo {
                            resumed: true,
                            checkpoint: Some(Checkpoint::path(&dir).display().to_string()),
                            remaining_ranges: cp.remaining.len(),
                        });
                    }
                } else if !reconcile_surviving_wal(&dir, &job, &mut result, emit_diff)
                    && let Some(cp) = job.resume_from.as_ref()
                {
                    result.resume = Some(ResumeInfo {
                        resumed: true,
                        checkpoint: Some(Checkpoint::path(&dir).display().to_string()),
                        remaining_ranges: cp.remaining.len(),
                    });
                }
                result_dir = None;
                result.fail(
                    Failure::output(format!(
                        "cannot write {}: {}; {}",
                        super::RESULT_FILE,
                        e,
                        if rolled_back {
                            "this run's parts were removed so the dataset stays as it was"
                        } else {
                            "the checkpoint could not be rolled back, so its parts were preserved"
                        }
                    ))
                    .hint(if had_resume || !rolled_back {
                        "fix the directory, then --resume continues from the checkpoint"
                    } else {
                        "fix the directory, then rerun"
                    }),
                );
            }
            Ok(()) => {
                result_dir = None;
                // Close any open WAL file handle before removing `_checkpoint.wal`.
                if let Some(wal) = &listing.wal {
                    wal.close_wal_handle();
                }
                match Checkpoint::remove(&dir) {
                    Ok(s3tl::checkpoint::WalRemoveOutcome::Removed) => {}
                    Ok(s3tl::checkpoint::WalRemoveOutcome::RemovedSyncFailed(e)) => {
                        result.warnings.push(format!(
                            "checkpoint removed but syncing output directory failed ({e})"
                        ));
                        let _ = super::write_result_file(&dir, &result);
                    }
                    Err(e) => {
                        if let Some(cp) = job.resume_from.as_ref() {
                            let rolled_back = rollback_and_unpublish(
                                &dir,
                                &job,
                                listing.wal.as_deref(),
                                &published,
                            );
                            if rolled_back {
                                if let Some(ref w) = refused_warning {
                                    result.warnings.retain(|x| x != w);
                                }
                                if let Some(output) = result.output.as_mut() {
                                    output.files.retain(|f| {
                                        !published.iter().any(|p| p.ends_with(&f.path))
                                    });
                                    output.rows = 0;
                                }
                                apply_wal_totals(&mut result, cp.totals, emit_diff);
                                result.resume = Some(ResumeInfo {
                                    resumed: true,
                                    checkpoint: Some(Checkpoint::path(&dir).display().to_string()),
                                    remaining_ranges: cp.remaining.len(),
                                });
                            } else if !reconcile_surviving_wal(&dir, &job, &mut result, emit_diff) {
                                result.resume = Some(ResumeInfo {
                                    resumed: true,
                                    checkpoint: Some(Checkpoint::path(&dir).display().to_string()),
                                    remaining_ranges: cp.remaining.len(),
                                });
                            }
                            result.fail(
                                Failure::output(format!(
                                    "the listing finished but its checkpoint could not be removed \
                                     ({}); the dataset was left in a resumable state",
                                    e
                                ))
                                .hint("--resume continues from the checkpoint"),
                            );
                            result_dir = Some(dir);
                        } else if let Ok(surviving) = Checkpoint::load(&dir, &job.identity()) {
                            // Fresh run whose mid-run WAL could not be removed:
                            // preserve only WAL-committed parts so `--resume` stays valid
                            // without leaving unaccounted final parts on disk.
                            let saved_names: std::collections::HashSet<&str> = surviving
                                .parts
                                .as_deref()
                                .unwrap_or(&[])
                                .iter()
                                .map(String::as_str)
                                .collect();
                            let extra_published: Vec<PathBuf> = published
                                .iter()
                                .filter(|p| {
                                    p.file_name()
                                        .and_then(|n| n.to_str())
                                        .is_none_or(|name| !saved_names.contains(name))
                                })
                                .cloned()
                                .collect();
                            unpublish(&dir, &extra_published);
                            if let Some(output) = result.output.as_mut() {
                                output.files.retain(|f| {
                                    Path::new(&f.path)
                                        .file_name()
                                        .and_then(|n| n.to_str())
                                        .is_some_and(|name| saved_names.contains(name))
                                });
                                output.rows = output.files.iter().map(|f| f.rows).sum();
                            }
                            apply_wal_totals(&mut result, surviving.totals, emit_diff);
                            result.resume = Some(ResumeInfo {
                                resumed: false,
                                checkpoint: Some(Checkpoint::path(&dir).display().to_string()),
                                remaining_ranges: surviving.remaining.len(),
                            });
                            result.fail(
                                Failure::output(format!(
                                    "the listing finished but its checkpoint could not be removed \
                                     ({}); the dataset was left in a resumable state",
                                    e
                                ))
                                .hint("--resume continues from the checkpoint"),
                            );
                            result_dir = Some(dir);
                        } else {
                            let rolled_back = rollback_and_unpublish(
                                &dir,
                                &job,
                                listing.wal.as_deref(),
                                &published,
                            );
                            let _ = std::fs::remove_file(dir.join(super::RESULT_FILE));
                            if rolled_back {
                                cleanup_failed_output(&mut job, &[]);
                                if let Some(ref w) = refused_warning {
                                    result.warnings.retain(|x| x != w);
                                }
                                if let Some(output) = result.output.as_mut() {
                                    output.files.retain(|f| {
                                        !published.iter().any(|p| p.ends_with(&f.path))
                                    });
                                    output.rows = 0;
                                }
                                result.fail(
                                    Failure::output(format!(
                                        "the listing finished but its checkpoint could not be \
                                         removed ({}); this run's parts were rolled back so the \
                                         dataset is not left inconsistent",
                                        e
                                    ))
                                    .hint("rerun into an empty directory"),
                                );
                            } else {
                                result.fail(
                                    Failure::output(format!(
                                        "the listing finished but its checkpoint could not be \
                                         removed ({}) and is unreadable; the dataset could not be \
                                         rolled back",
                                        e
                                    ))
                                    .hint("list again into a new directory"),
                                );
                            }
                        }
                    }
                }
            }
        }
    }
    // `_result.json` is the last object of a committed S3 dataset; without
    // it the dataset is taken back.
    if let (Some(out), Some(objects)) = (&listing.s3_output, &s3_committed) {
        let body = format!("{}\n", result.to_json()).into_bytes();
        let stored = match rt.block_on(out.put_result(body)) {
            Ok(()) => Ok(()),
            Err(e) => match rt.block_on(out.result_exists()) {
                Some(true) => Ok(()),
                _ => Err(e),
            },
        };
        if let Err(e) = stored {
            rt.block_on(out.remove_result());
            rt.block_on(out.unpublish(objects));
            if let Some(ref w) = refused_warning {
                result.warnings.retain(|x| x != w);
            }
            if let Some(output) = result.output.as_mut() {
                output.files.clear();
                output.rows = 0;
            }
            result.fail(Failure::output(format!(
                "{}; the committed parts were removed",
                e
            )));
        }
    }
    Outcome {
        result,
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
}
