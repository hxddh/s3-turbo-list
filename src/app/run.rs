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
    result.output = Some(job.output_info());
    let (partitioning, reason) = job.partitioning();
    result.plan = Some(serde_json::json!({
        "partitioning": partitioning,
        "partitioning_reason": reason,
        "concurrency": job.concurrency,
        "compare": job.target.as_ref().map(|_| format!("{:?}", job.compare).to_lowercase()),
        "versions": job.target.is_none().then_some(job.versions),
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
            checkpoint: job.output.dir().map(|d| {
                let cp_path = Checkpoint::path(d);
                if cp_path.exists() {
                    cp_path.display().to_string()
                } else {
                    s3tl::checkpoint::ManifestWal::path(d).display().to_string()
                }
            }),
            remaining_ranges: cp.remaining.len(),
        });
    }
}

/// Wait for SIGINT (Ctrl-C) or SIGTERM (on Unix).
pub(super) async fn wait_for_interrupt() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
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

/// Ctrl-C / SIGTERM: stop the listing gracefully. Quitting through the
/// global state wakes every task waiting on it at once.
fn install_interrupt_handler(
    rt: &tokio::runtime::Runtime,
    g_state: &core::GlobalState,
) -> Arc<AtomicBool> {
    let interrupted = Arc::new(AtomicBool::new(false));
    let (g, i) = (g_state.clone(), interrupted.clone());
    rt.spawn(async move {
        wait_for_interrupt().await;
        i.store(true, Ordering::SeqCst);
        g.quit();
    });
    interrupted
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
pub fn execute(job: Job, mut result: RunResult) -> Outcome {
    let started = Instant::now();
    let stdout_is_data = matches!(job.output, Output::Stdout);
    result.source = Some(job.describe_source(job.source.region.as_deref()));
    result.target = job.target.as_ref().map(|t| t.describe(t.region.as_deref()));
    let fail = |mut result: RunResult, failure: Failure| {
        result.fail(failure);
        Outcome {
            result,
            stdout_is_data,
            result_dir: None,
            stored: None,
        }
    };

    let g_state = core::GlobalState::new(Arc::new(AtomicBool::new(false)));
    let mut cfg = EngineConfig::from_env();
    cfg.runtime.max_concurrency = job.concurrency;
    cfg.s3.force_path_style = job.source.path_style;
    cfg.s3.endpoint_url = job.source.endpoint.clone();

    if let Some(dir) = job.output.dir()
        && let Err(e) = std::fs::create_dir_all(dir)
    {
        return fail(
            result,
            Failure::output(format!(
                "cannot create output directory '{}': {}",
                dir.display(),
                e
            )),
        );
    }

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(cfg.runtime.worker_threads)
        .build()
    {
        Ok(rt) => rt,
        Err(e) => return fail(result, Failure::internal(format!("tokio runtime: {}", e))),
    };
    let interrupted = install_interrupt_handler(&rt, &g_state);
    let listing = match rt.block_on(run_listing(&job, &cfg, &g_state)) {
        Ok(listing) => listing,
        Err(f) => {
            rt.shutdown_background();
            cleanup_failed_output(&job, &[]);
            return fail(result, f);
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
        &interrupted,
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
) -> Result<String, Failure> {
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
    let response = match tokio::time::timeout(
        std::time::Duration::from_secs(timeout_secs),
        client.head_bucket(),
    )
    .await
    {
        Ok(response) => response,
        Err(_) => return Ok(fallback),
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
    let shared = core::S3TaskContext::load_s3_shared(&cfg.s3).await;
    let timeout = cfg.s3.operation_timeout_secs;
    let (source_region, target_region) = match &job.target {
        None => (resolve_region(&shared, &job.source, timeout).await?, None),
        Some(target) => {
            let (s, t) = tokio::join!(
                resolve_region(&shared, &job.source, timeout),
                resolve_region(&shared, target, timeout)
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
            Some(Arc::new(s3tl::checkpoint::WalCommitter::new(
                dir.clone(),
                job.identity(),
                job.first_part,
                initial_seq,
                existing_parts,
                s3tl::checkpoint::wal_part_rows_from_env(),
            )))
        }
        _ => None,
    };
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
    let region = resolve_region(shared, spec, timeout).await?;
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
    out.set_quit_flag(g_state.quit_flag());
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
        Err((errno, message)) if errno != s3tl::error::ERROR_UNKNOWN => {
            Err(Failure::from_errno(errno, message))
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
        let boundaries = startup::startup_boundaries(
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
        info!("Startup discovery: {} boundaries", boundaries.len());
        boundaries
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
        tasks_s3::flat_list_main_task_with_wal(
            &task_ctx,
            &prefix,
            concurrency,
            hints,
            late,
            wal_reactor,
        )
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
    // Each side lists from its first key at once, as one segment; its
    // startup discovery runs alongside and splits that segment when it
    // returns (the children are linked in key order, as runtime splits are).
    // Each side has its own request window: one endpoint throttling (a
    // diff may compare two providers) does not slow the other.
    let left_window = open_window(job, contexts.trace.clone());
    let right_window = open_window(job, contexts.trace.clone());
    let (left_prefix, right_prefix) = (job.source.url.prefix.clone(), target.url.prefix.clone());
    let key_map = tasks_s3::KeyMap::new(&left_prefix, &right_prefix);
    let left_start = (!start.is_empty()).then(|| start.clone());
    let right_start = left_start.as_deref().map(|k| key_map.to_right(k));
    let side_discovery = |side: &SideSpec,
                          region: &str,
                          name: &'static str,
                          window: &Arc<s3tl::window::Window>,
                          start_after: Option<String>| {
        let window = Arc::clone(window);
        let side = side.clone();
        let region = region.to_string();
        let cfg = contexts.cfg.clone();
        let shared = contexts.shared.clone();
        let g_state = contexts.g_state.clone();
        let (no_auto_hints, max_keys) = (job.no_auto_hints, job.max_keys);
        tasks_s3::LateBoundaries::new(|early| async move {
            let bounds = startup::diff_side_boundaries_from(
                &side.url.bucket,
                Some(&region),
                side.endpoint.as_deref(),
                side.path_style,
                &side.url.prefix,
                start_after.as_deref(),
                &cfg,
                no_auto_hints,
                "",
                max_keys,
                &shared,
                &g_state,
                &window,
                &early,
            )
            .await;
            info!("Diff segments: {} {}", name, bounds.len() + 1);
            bounds
        })
    };
    let left_discovery =
        side_discovery(&job.source, source_region, "left", &left_window, left_start);
    let right_discovery =
        side_discovery(target, target_region, "right", &right_window, right_start);
    // Ranges are cut wherever either side has structure.
    let discovery = tasks_s3::LateBoundaries::merged(left_discovery, right_discovery, key_map);
    // A range's channel holds as much as the budget (see DIFF_OUTPUT_BUDGET).
    let ranges = Arc::new(
        data_map::RangeOrder::new(1, tasks_s3::DIFF_OUTPUT_BUDGET)
            .with_page_budget(tasks_s3::DIFF_OUTPUT_BUDGET),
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
    let input = data_map::DiffInput::Ranges(data_map::DiffRanges {
        order: ranges,
        head: Some(head_tx),
        tally,
        progress,
    });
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
    };
    let (part, slot) = (job.first_part, resume_slot.clone());
    let wal_diff = contexts.wal.clone();
    set.spawn(async move {
        data_map::data_map_task_diff_streaming_with_wal(
            g_state, input, sink, output, options, part, slot, wal_diff,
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
/// final name, fsync the directory. Empty parts are dropped, unless the
/// dataset would otherwise have no file at all (readers need one to see the
/// schema). Parts already published mid-run by `WalCommitter` are included
/// as-is without re-renaming.
fn commit_parts(dir: &Path, parts: &[core::OutputPart]) -> Result<Vec<PathBuf>, String> {
    let has_committed = !super::job::committed_parts(dir).is_empty();
    let total: usize = parts.iter().map(|p| p.rows).sum();
    let mut published: Vec<PathBuf> = Vec::new();
    for (i, part) in parts.iter().enumerate() {
        let tmp = data_map::tmp_part_path(dir, part.index);
        let target = dir.join(data_map::part_file_name(part.index));
        if !tmp.exists() && target.exists() {
            published.push(target);
            continue;
        }
        let keep = part.rows > 0 || (total == 0 && !has_committed && i == 0);
        if !keep {
            let _ = std::fs::remove_file(&tmp);
            continue;
        }
        let commit = || -> std::io::Result<()> {
            std::fs::File::open(&tmp)?.sync_all()?;
            std::fs::rename(&tmp, &target)
        };
        if let Err(e) = commit() {
            // All or nothing: un-publish what this commit already renamed.
            unpublish(dir, &published);
            return Err(format!("cannot commit {}: {}", tmp.display(), e));
        }
        published.push(target);
    }
    if let Err(e) = s3tl::utils::sync_dir(dir) {
        unpublish(dir, &published);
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

/// A failed run leaves the dataset as it was before it: its temp parts are
/// removed, and a directory it created and left empty is removed too.
fn cleanup_failed_output(job: &Job, parts: &[core::OutputPart]) {
    let Some(dir) = job.output.dir() else {
        return;
    };
    for part in parts {
        let _ = std::fs::remove_file(data_map::tmp_part_path(dir, part.index));
    }
    if job.creates_dir {
        let _ = std::fs::remove_dir(dir); // only succeeds when empty
    }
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
                .unwrap()
                .as_ref()
                .is_some_and(|p| p.remaining.is_empty())
        })
}

fn finish(
    job: Job,
    mut result: RunResult,
    g_state: &core::GlobalState,
    interrupted: &AtomicBool,
    listing: Listing,
    started: Instant,
    stdout_is_data: bool,
) -> Outcome {
    let rt = listing.rt.clone();
    let metrics = g_state.metrics_snapshot();
    let data = &metrics.data;
    let interrupted =
        interrupted.load(Ordering::SeqCst) && !listing_finished(&job, g_state, &listing);
    let mut failure = run_failure(g_state, &metrics, interrupted);
    let mut result_dir = None;

    // Commit (or discard) the dataset and the checkpoint.
    let mut checkpoint_saved: Option<(String, usize)> = None;
    let mut finished_parts: Option<Vec<PathBuf>> = None;
    if let Some(dir) = job.output.dir() {
        // A list run that stops part-way keeps what it wrote and saves a
        // checkpoint, so `--resume` continues: interrupted, or failed on the
        // network or on its setup (an expired token, a revoked permission)
        // after listing something (objects, or the folder rows of a
        // `--delimiter` listing). A run that failed before listing
        // anything, or on its output, leaves the directory as it was.
        // A diff keeps its part when it got somewhere (`resume_slot` holds
        // where it stopped, see `data_map::DiffProgress`).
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
                            && listing
                                .resume_slot
                                .as_ref()
                                .is_some_and(|slot| slot.lock().unwrap().is_some())
                    }
                }
            }
        };
        if keep {
            match commit_parts(dir, &data.parts) {
                Err(e) => {
                    failure = Some(Failure::output(e));
                    if let Some(wal) = &listing.wal {
                        wal.rollback();
                    }
                    cleanup_failed_output(&job, &data.parts);
                    if job.resume_from.is_some() {
                        result_dir = Some(dir.to_path_buf());
                    }
                }
                Ok(published) => {
                    result_dir = Some(dir.to_path_buf());
                    if failure.is_none() {
                        // Finished below, once the result is complete: its
                        // `_result.json` is written before the checkpoint
                        // goes, and a run that cannot write it takes its
                        // parts back.
                        finished_parts = Some(published);
                    } else {
                        let progress = listing
                            .resume_slot
                            .as_ref()
                            .and_then(|slot| slot.lock().unwrap().take());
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
                                Checkpoint::new(job.identity(), progress.remaining)
                                    .with_parts_of(dir)
                                    .with_seq(next_seq)
                                    .save(dir)
                                    .map(|()| remaining)
                            }
                            None => Err("no resume progress was recorded".to_string()),
                        };
                        match saved {
                            Ok(remaining) => {
                                checkpoint_saved =
                                    Some((Checkpoint::path(dir).display().to_string(), remaining))
                            }
                            Err(e) => {
                                // The checkpoint did not advance: published parts
                                // would be listed again by the next --resume, so
                                // the dataset goes back to what that checkpoint
                                // describes.
                                unpublish(dir, &published);
                                if let Some(wal) = &listing.wal {
                                    wal.rollback();
                                }
                                let resumable = job.resume_from.is_some();
                                if !resumable {
                                    result_dir = None;
                                    cleanup_failed_output(&job, &[]);
                                }
                                let f = Failure::output(format!(
                                    "the run stopped, and the checkpoint could not be saved ({}); \
                                     this run's parts were removed so the dataset stays consistent",
                                    e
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
            if let Some(wal) = &listing.wal {
                wal.rollback();
            }
            cleanup_failed_output(&job, &data.parts);
            // A failed resume leaves the earlier runs' parts and checkpoint.
            if job.resume_from.is_some() {
                result_dir = Some(dir.to_path_buf());
            }
        }
    }

    // The checkpoint left in the directory for `--resume`: the one this run
    // saved, else — a failed resume that saved none — the one it started
    // from, which every path above leaves in place with the dataset it
    // describes. Reporting `null` for it made a caller following the
    // recipe drop `--resume` and hit `usage.output_not_empty`.
    let checkpoint_left = checkpoint_saved.clone().or_else(|| {
        let (dir, cp) = (job.output.dir()?, job.resume_from.as_ref()?);
        failure.as_ref()?;
        let cp_path = Checkpoint::path(dir);
        if cp_path.exists() {
            Some((cp_path.display().to_string(), cp.remaining.len()))
        } else {
            let wal_path = s3tl::checkpoint::ManifestWal::path(dir);
            wal_path
                .exists()
                .then(|| (wal_path.display().to_string(), cp.remaining.len()))
        }
    });

    // An S3 dataset commits only a fully successful run.
    let mut s3_committed: Option<Vec<CommittedObject>> = None;
    if let Some(out) = &listing.s3_output {
        if failure.is_none() {
            out.enter_commit();
            match rt.block_on(out.commit(&data.parts)) {
                Ok(objects) => s3_committed = Some(objects),
                Err(e) => failure = Some(Failure::output(e)),
            }
        } else {
            rt.block_on(out.abort_all());
        }
    }

    let mut output = job.output_info();
    output.rows = data.rows_written;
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
    result.stats = Some(Stats {
        objects: data.objects,
        folders: data.folders,
        bytes: data.bytes,
        elapsed_secs: (started.elapsed().as_secs_f64() * 1000.0).round() / 1000.0,
        // Pages and HEADs are counted by their callers; probes by the
        // windows they were sent through.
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
    result.diff = data.diff.clone();
    let refused = listing
        .refused_heads
        .as_ref()
        .map_or(0, |n| n.load(Ordering::Relaxed));
    if refused > 0 {
        result.warnings.push(format!(
            "--compare checksum: HeadObject was refused for {} object(s) whose bucket the \
             credentials can list (an object ACL, a policy on its prefix, SSE-C); \
             their pairs are counted in diff.unverified",
            refused
        ));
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
            // A failed run that kept its progress: fix the cause, then resume.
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
    // A local dataset that finished: `_result.json` first, then the
    // checkpoint goes. Written after the checkpoint was removed, a result
    // that could not be written left a complete dataset that neither read
    // as complete nor could be resumed.
    if let (Some(published), Some(dir)) = (finished_parts.take(), job.output.dir()) {
        let resumed = job.resume_from.as_ref();
        match super::write_result_file(dir, &result) {
            Err(e) => {
                unpublish(dir, &published);
                if let Some(wal) = &listing.wal {
                    wal.rollback();
                }
                if resumed.is_none() {
                    cleanup_failed_output(&job, &[]);
                }
                if let Some(output) = result.output.as_mut() {
                    output
                        .files
                        .retain(|f| !published.iter().any(|p| p.ends_with(&f.path)));
                }
                result_dir = None;
                result.fail(
                    Failure::output(format!(
                        "cannot write {}: {}; this run's parts were removed so the dataset \
                         stays as it was",
                        super::RESULT_FILE,
                        e
                    ))
                    .hint(if resumed.is_some() {
                        "fix the directory, then --resume continues from the checkpoint"
                    } else {
                        "fix the directory, then rerun"
                    }),
                );
            }
            Ok(()) => {
                result_dir = None;
                if let Err(e) = Checkpoint::remove(dir) {
                    // A checkpoint left behind would make a later --resume
                    // list its ranges again: take this run's parts back so
                    // the dataset still matches it, and say so in the result.
                    unpublish(dir, &published);
                    if let Some(wal) = &listing.wal {
                        wal.rollback();
                    }
                    if let Some(output) = result.output.as_mut() {
                        output
                            .files
                            .retain(|f| !published.iter().any(|p| p.ends_with(&f.path)));
                    }
                    if let Some(cp) = resumed {
                        result.resume = Some(ResumeInfo {
                            resumed: true,
                            checkpoint: Some(Checkpoint::path(dir).display().to_string()),
                            remaining_ranges: cp.remaining.len(),
                        });
                    }
                    result.fail(
                        Failure::output(format!(
                            "the listing finished but its checkpoint could not be removed \
                             ({}); this run's parts were removed so the dataset stays \
                             consistent",
                            e
                        ))
                        .hint("--resume continues from the checkpoint"),
                    );
                    result_dir = Some(dir.to_path_buf());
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
            // The write may have landed with its response lost: a stored
            // marker means the dataset is committed.
            Err(e) => match rt.block_on(out.result_exists()) {
                Some(true) => Ok(()),
                _ => Err(e),
            },
        };
        if let Err(e) = stored {
            // The marker goes first, so it never names deleted parts.
            rt.block_on(out.remove_result());
            rt.block_on(out.unpublish(objects));
            if let Some(output) = result.output.as_mut() {
                output.files.clear();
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
        let err = commit_parts(dir.path(), &[part(0, 1), part(1, 1), part(2, 1)]).unwrap_err();
        assert!(err.contains("cannot commit"), "{}", err);
        for i in [0, 1, 2] {
            assert!(!dir.path().join(data_map::part_file_name(i)).exists());
        }

        for i in [0, 1] {
            std::fs::write(data_map::tmp_part_path(dir.path(), i), b"x").unwrap();
        }
        let published = commit_parts(dir.path(), &[part(0, 1), part(1, 1)]).unwrap();
        assert_eq!(published.len(), 2);
        assert!(published.iter().all(|p| p.exists()));
        unpublish(dir.path(), &published);
        assert!(published.iter().all(|p| !p.exists()));
    }

    #[test]
    fn empty_parts_are_dropped_unless_the_dataset_would_be_empty() {
        let dir = tempfile::tempdir().unwrap();
        for i in [0, 1] {
            std::fs::write(data_map::tmp_part_path(dir.path(), i), b"x").unwrap();
        }
        let published = commit_parts(dir.path(), &[part(0, 0), part(1, 0)]).unwrap();
        assert_eq!(
            published,
            vec![dir.path().join(data_map::part_file_name(0))]
        );
        assert!(!data_map::tmp_part_path(dir.path(), 1).exists());
    }
}
