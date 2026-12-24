//! The `s3tl` binary: command line, the result contract, and the runs.
//!
//! Output discipline: stdout carries exactly one JSON result document —
//! except with `list -o -`, where stdout carries NDJSON rows and the result
//! is the last line on stderr. Everything else on stderr is for humans.

mod check;
mod cli;
mod job;
mod result;
mod run;

use clap::Parser;
use result::{ExitCode, Failure, RunResult};
use std::path::PathBuf;

/// What a command produced, ready to be emitted.
pub struct Outcome {
    pub result: RunResult,
    /// stdout carries data rows; the result goes to stderr.
    pub stdout_is_data: bool,
    /// The dataset directory that also receives `_manifest.json` (only if not already written in `run::finish`).
    pub result_dir: Option<PathBuf>,
    /// Optional `(run_tag, identity)` persisted inside `_manifest.json` when `result_dir` is written here.
    pub manifest_meta: Option<(String, crate::checkpoint::CheckpointIdentity)>,
    /// A finished dataset's own `_manifest.json`, reported with `resume_state: "already_completed"`.
    pub stored: Option<String>,
    /// Exclusive output directory lock released and removed once `_manifest.json`
    /// has been written.
    pub dir_lock: Option<crate::checkpoint::DirLock>,
}

impl Outcome {
    pub fn plain(result: RunResult) -> Self {
        Self {
            result,
            stdout_is_data: false,
            result_dir: None,
            manifest_meta: None,
            stored: None,
            dir_lock: None,
        }
    }
}

/// File name of the atomic manifest inside a dataset directory / S3 prefix.
const RESULT_FILE: &str = crate::checkpoint::MANIFEST_FILE;

pub fn main() -> i32 {
    install_panic_hook();
    let cli = match cli::Cli::try_parse() {
        Ok(cli) => cli,
        Err(err) => return usage_error(err),
    };
    init_logging(cli.global.verbose);
    let command = cli.cmd.name();
    let stdout_is_data = matches!(&cli.cmd, cli::Command::List { output: Some(o), .. } if o == "-");
    let _guard = arm_panic_context(command, stdout_is_data);
    let outcome = dispatch(&cli);
    drop(_guard);
    emit(outcome)
}

fn dispatch(cli: &cli::Cli) -> Outcome {
    if matches!(cli.cmd, cli::Command::Check { .. }) {
        return check::run(cli);
    }
    // `-o -` reserves stdout for rows: the result goes to stderr on every
    // path, including a job that fails before streaming anything.
    let stdout_is_data = matches!(&cli.cmd, cli::Command::List { output: Some(o), .. } if o == "-");
    let mut result = RunResult::new(cli.cmd.name());
    let job = match job::prepare(cli) {
        Ok(job) => job,
        Err(failure) => {
            result.fail(failure);
            return Outcome {
                stdout_is_data,
                ..Outcome::plain(result)
            };
        }
    };
    // A dry run plans, whatever the directory holds: even a finished
    // dataset `--resume` would report again (the plan says so).
    if cli.global.dry_run {
        run::plan(&job, &mut result);
        return Outcome {
            stdout_is_data,
            ..Outcome::plain(result)
        };
    }
    if let Some(stored) = job.already_complete.clone() {
        return Outcome {
            stdout_is_data,
            stored: Some(stored),
            ..Outcome::plain(result)
        };
    }
    run::execute(job, result)
}

/// A command line clap rejects: help and version print as usual (exit 0);
/// anything else is a usage error with a result document.
fn usage_error(err: clap::Error) -> i32 {
    use clap::error::ErrorKind;
    if matches!(
        err.kind(),
        ErrorKind::DisplayHelp | ErrorKind::DisplayVersion
    ) {
        let _ = err.print();
        return 0;
    }
    let rendered = err.render().to_string();
    let message = if err.kind() == ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand {
        "no command given: expected list, diff or check".to_string()
    } else {
        // The error and its details, without the usage block clap appends.
        rendered
            .lines()
            .map(str::trim)
            .take_while(|l| !l.starts_with("Usage:") && !l.starts_with("For more information"))
            .filter(|l| !l.is_empty())
            .collect::<Vec<_>>()
            .join(" ")
            .trim_start_matches("error: ")
            .to_string()
    };
    // The command, when the command line named one (skipping option values and
    // stopping at `--` so e.g. `--region list` is not misread as `s3tl list`).
    let args: Vec<String> = std::env::args().skip(1).collect();
    let command = detect_command(&args);
    let mut result = RunResult::new(command);
    result.fail(
        Failure::usage("usage.invalid_argument", message).hint("run `s3tl --help` for usage"),
    );
    write_stderr_raw(&rendered);
    if command == "list" && output_is_stdout(&args) {
        // `list -o -`: stdout carries rows only, the result is the last
        // line of stderr — also when the rest of the command line is wrong.
        let json = serde_json::to_string(&result).unwrap_or_else(|_| result.to_json());
        if write_stderr_line_checked(&json).is_err() {
            ExitCode::Output.code()
        } else {
            ExitCode::Usage.code()
        }
    } else if let Err(e) = write_stdout_line(&result.to_json()) {
        report_stdout_write_failure(&e, &mut result)
    } else {
        ExitCode::Usage.code()
    }
}

fn option_takes_value(arg: &str) -> bool {
    matches!(
        arg,
        "-o" | "--output"
            | "-c"
            | "--concurrency"
            | "--endpoint-url"
            | "--target-endpoint-url"
            | "--region"
            | "--delimiter"
            | "--max-keys"
            | "--compare"
            | "--trace"
    )
}

enum ShortCluster<'a> {
    FlagsOnly,
    OutputInline(&'a str),
    OutputNext,
    OtherValueNext,
    OtherValueInline,
}

fn parse_short_cluster(arg: &str) -> Option<ShortCluster<'_>> {
    let rest = arg.strip_prefix('-')?;
    if rest.is_empty() || rest.starts_with('-') {
        return None;
    }
    for (idx, ch) in rest.char_indices() {
        match ch {
            'v' => continue,
            'o' => {
                let tail = &rest[idx + ch.len_utf8()..];
                return Some(if tail.is_empty() {
                    ShortCluster::OutputNext
                } else {
                    ShortCluster::OutputInline(tail)
                });
            }
            'c' => {
                let tail = &rest[idx + ch.len_utf8()..];
                return Some(if tail.is_empty() {
                    ShortCluster::OtherValueNext
                } else {
                    ShortCluster::OtherValueInline
                });
            }
            _ => return Some(ShortCluster::FlagsOnly),
        }
    }
    Some(ShortCluster::FlagsOnly)
}

fn detect_command(args: &[String]) -> &'static str {
    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        if a == "--" {
            break;
        }
        if option_takes_value(a) {
            i += 2;
            continue;
        }
        if let Some(cluster) = parse_short_cluster(a) {
            match cluster {
                ShortCluster::OutputNext | ShortCluster::OtherValueNext => i += 2,
                ShortCluster::FlagsOnly
                | ShortCluster::OutputInline(_)
                | ShortCluster::OtherValueInline => i += 1,
            }
            continue;
        }
        if a.starts_with('-') {
            i += 1;
            continue;
        }
        return match a {
            "list" => "list",
            "diff" => "diff",
            "check" => "check",
            _ => "unknown",
        };
    }
    "unknown"
}

/// The command line asks for `-o -` (NDJSON on stdout), read without clap
/// (which rejected it). Skips other options' values and stops at `--`.
fn output_is_stdout(args: &[String]) -> bool {
    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        if a == "--" {
            break;
        }
        if a == "--output=-" {
            return true;
        }
        if a == "--output" {
            if args.get(i + 1).is_some_and(|v| v == "-") {
                return true;
            }
            i += 2;
            continue;
        }
        if let Some(cluster) = parse_short_cluster(a) {
            match cluster {
                ShortCluster::OutputInline("-") => return true,
                ShortCluster::OutputInline(_) | ShortCluster::OtherValueInline => {
                    i += 1;
                    continue;
                }
                ShortCluster::OutputNext => {
                    if args.get(i + 1).is_some_and(|v| v == "-") {
                        return true;
                    }
                    i += 2;
                    continue;
                }
                ShortCluster::OtherValueNext => {
                    i += 2;
                    continue;
                }
                ShortCluster::FlagsOnly => {
                    i += 1;
                    continue;
                }
            }
        }
        if option_takes_value(a) {
            i += 2;
            continue;
        }
        i += 1;
    }
    false
}

fn write_stdout_line(line: &str) -> std::io::Result<()> {
    use std::io::Write;
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{}", line)?;
    stdout.flush()
}

fn write_stderr_raw(text: &str) {
    use std::io::Write;
    let mut stderr = std::io::stderr().lock();
    let _ = write!(stderr, "{}", text);
}

fn write_stderr_line(line: &str) {
    use std::io::Write;
    let mut stderr = std::io::stderr().lock();
    let _ = writeln!(stderr, "{}", line);
}

/// Checked write + flush to stderr for the required `s3tl.result/2` JSON
/// document emitted in `-o -` mode (never swallows `ENOSPC` / `EPIPE`).
fn write_stderr_line_checked(line: &str) -> std::io::Result<()> {
    use std::io::Write;
    let mut stderr = std::io::stderr().lock();
    writeln!(stderr, "{}", line)?;
    stderr.flush()
}

/// Report a failed stdout write (e.g. `/dev/full` or broken pipe) on stderr
/// without panicking with exit code 101.
fn report_stdout_write_failure(err: &std::io::Error, result: &mut RunResult) -> i32 {
    if result.ok {
        result.fail(Failure::output(format!(
            "cannot write result to stdout: {}",
            err
        )));
    } else {
        result
            .warnings
            .push(format!("cannot write result to stdout: {}", err));
        result.exit_code = ExitCode::Output.code();
    }
    write_stderr_line(&format!(
        "s3tl: output_failed (exit {}): output.write_failed: cannot write result to stdout: {}",
        ExitCode::Output.code(),
        err
    ));
    write_stderr_line(&serde_json::to_string(result).unwrap_or_else(|_| result.to_json()));
    ExitCode::Output.code()
}

/// Normalize a stored `_manifest.json` for `--resume` replay on an already-completed
/// dataset: set `resume_state = "already_completed"`, clear internal manifest-only
/// fields (`run_tag`, `identity`), and return pretty JSON.
fn format_already_completed_manifest(stored: &str) -> String {
    match serde_json::from_str::<serde_json::Value>(stored) {
        Ok(mut v) => {
            if let Some(obj) = v.as_object_mut() {
                obj.insert(
                    "resume_state".to_string(),
                    serde_json::Value::String("already_completed".to_string()),
                );
                obj.remove("run_tag");
                obj.remove("identity");
            }
            serde_json::to_string_pretty(&v).unwrap_or_else(|_| stored.to_string())
        }
        Err(_) => stored.to_string(),
    }
}

/// Print the result, keep a copy in the dataset directory, and return the
/// exit code.
fn emit(mut outcome: Outcome) -> i32 {
    if let Some(stored) = &outcome.stored {
        if let Some(lock) = outcome.dir_lock.take() {
            lock.release_and_remove();
        }
        let rendered = format_already_completed_manifest(stored);
        write_stderr_line("s3tl: the dataset is already complete; its result follows");
        if outcome.stdout_is_data {
            let compact = serde_json::from_str::<serde_json::Value>(&rendered)
                .ok()
                .and_then(|v| serde_json::to_string(&v).ok())
                .unwrap_or(rendered);
            return match write_stderr_line_checked(&compact) {
                Ok(()) => 0,
                Err(_) => ExitCode::Output.code(),
            };
        }
        return match write_stdout_line(&rendered) {
            Ok(()) => 0,
            Err(e) => {
                let mut fallback = RunResult::new(outcome.result.command);
                report_stdout_write_failure(&e, &mut fallback)
            }
        };
    }
    outcome.result.check_probe_overhead_warning();
    if let Some(dir) = &outcome.result_dir
        && let Err(e) = write_result_file(dir, &outcome.result, outcome.manifest_meta.as_ref())
    {
        if outcome.result.ok {
            outcome.result.fail(Failure::output(format!(
                "cannot write {}: {}",
                RESULT_FILE, e
            )));
        } else {
            outcome
                .result
                .warnings
                .push(format!("cannot write {}: {}", RESULT_FILE, e));
        }
    }
    if let Some(lock) = outcome.dir_lock.take() {
        lock.release_and_remove();
    }
    if let Some(error) = &outcome.result.error {
        // One line for humans; agents read the JSON.
        write_stderr_line(&format!(
            "s3tl: {} (exit {}): {}: {}{}",
            serde_json::to_value(outcome.result.status)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_default(),
            outcome.result.exit_code,
            error.code,
            error.message,
            error
                .hint
                .as_deref()
                .map(|h| format!(" (hint: {})", h))
                .unwrap_or_default()
        ));
    }
    if outcome.stdout_is_data {
        let json =
            serde_json::to_string(&outcome.result).unwrap_or_else(|_| outcome.result.to_json());
        if write_stderr_line_checked(&json).is_err() {
            ExitCode::Output.code()
        } else {
            outcome.result.exit_code
        }
    } else if let Err(e) = write_stdout_line(&outcome.result.to_json()) {
        report_stdout_write_failure(&e, &mut outcome.result)
    } else {
        outcome.result.exit_code
    }
}

/// Atomically write `_manifest.json` into the dataset directory.
fn write_result_file(
    dir: &std::path::Path,
    result: &RunResult,
    manifest_meta: Option<&(String, crate::checkpoint::CheckpointIdentity)>,
) -> std::io::Result<()> {
    use std::io::Write;
    let payload = match manifest_meta {
        Some((tag, id)) => result.to_manifest_json(tag.clone(), id.clone()),
        None => result.to_json(),
    };
    let tmp = dir.join(format!(".{}.tmp", RESULT_FILE));
    let res = (|| -> std::io::Result<()> {
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(payload.as_bytes())?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        std::fs::rename(&tmp, dir.join(RESULT_FILE))?;
        crate::utils::sync_dir(dir)
    })();
    if res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    res
}

#[derive(Clone, Copy)]
struct PanicContext {
    command: &'static str,
    stdout_is_data: bool,
}

static PANIC_CONTEXT: std::sync::Mutex<Option<PanicContext>> = std::sync::Mutex::new(None);
static PANIC_EMITTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

struct PanicContextGuard;

impl Drop for PanicContextGuard {
    fn drop(&mut self) {
        if let Ok(mut slot) = PANIC_CONTEXT.lock() {
            *slot = None;
        }
    }
}

fn arm_panic_context(command: &'static str, stdout_is_data: bool) -> PanicContextGuard {
    if let Ok(mut slot) = PANIC_CONTEXT.lock() {
        *slot = Some(PanicContext {
            command,
            stdout_is_data,
        });
    }
    PanicContextGuard
}

fn build_panic_outcome(command: &'static str, stdout_is_data: bool, message: String) -> Outcome {
    let mut result = RunResult::new(command);
    result.fail(
        Failure::new(ExitCode::Internal, "internal.panic", message)
            .hint("this is a bug; please report it with the command line"),
    );
    Outcome {
        stdout_is_data,
        ..Outcome::plain(result)
    }
}

/// Install a panic hook compatible with `[profile.release] panic = "abort"`.
///
/// When [`arm_panic_context`] is active (CLI execution), emits the contract
/// `internal.panic` `s3tl.result/2` JSON document and exits cleanly with
/// `ExitCode::Internal` (1) instead of terminating with SIGABRT (134).
fn install_panic_hook() {
    let default = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let (ctx, another_emitting) = {
            let mut slot = PANIC_CONTEXT.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ctx) = slot.take()
                && !PANIC_EMITTED.swap(true, std::sync::atomic::Ordering::AcqRel)
            {
                (Some(ctx), false)
            } else {
                (
                    None,
                    PANIC_EMITTED.load(std::sync::atomic::Ordering::Acquire),
                )
            }
        };
        if another_emitting {
            // Under `[profile.release] panic = "abort"`, returning from the
            // panic hook immediately raises SIGABRT and would truncate the
            // contract JSON being written by the first panicking thread; also
            // skip `default(info)` so secondary panic output cannot interleave
            // with `-o -` contract JSON on stderr.
            loop {
                std::thread::park();
            }
        }
        default(info);
        if let Some(ctx) = ctx {
            use std::io::Write as _;
            let outcome = build_panic_outcome(ctx.command, ctx.stdout_is_data, info.to_string());
            let code = emit(outcome);
            // When `-o -` streams rows on stdout, `emit` wrote the contract
            // JSON to stderr; flushing stdout here risks deadlocking against
            // a live NDJSON writer holding stdout's lock.
            if !ctx.stdout_is_data {
                let _ = std::io::stdout().flush();
            }
            let _ = std::io::stderr().flush();
            std::process::exit(code);
        }
    }));
}

/// stderr diagnostics: warnings by default, `-v` info, `-vv` debug;
/// `RUST_LOG` overrides.
fn init_logging(verbose: u8) {
    let filter = std::env::var("RUST_LOG").unwrap_or_else(|_| {
        match verbose {
            0 => "warn",
            1 => "warn,s3tl=info",
            _ => "info,s3tl=debug",
        }
        .to_string()
    });
    env_logger::Builder::new()
        .parse_filters(&filter)
        .format(|buf, record| {
            use std::io::Write as _;
            writeln!(
                buf,
                "[{} {} {}] {}",
                crate::time_util::format_rfc3339_millis_now(),
                record.level(),
                record.target(),
                record.args()
            )
        })
        .target(env_logger::Target::Stderr)
        .init();
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod usage_tests;
