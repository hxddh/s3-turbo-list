//! Turning the command line into a validated job, without any network I/O.
//! Everything a dry run reports, and every usage error, comes from here.

use super::cli::{Cli, Command, S3Url};
use super::result::{Failure, FileInfo, OutputInfo, Side};
use s3tl::checkpoint::{Checkpoint, CheckpointError, CheckpointIdentity};
use s3tl::core::RunMode;
use std::path::{Path, PathBuf};

/// One side of a run: what to list and where.
#[derive(Debug, Clone)]
pub struct SideSpec {
    pub url: S3Url,
    /// Explicit endpoint (`None`: AWS S3).
    pub endpoint: Option<String>,
    pub path_style: bool,
    /// `--region`; otherwise resolved at run time.
    pub region: Option<String>,
}

impl SideSpec {
    pub fn describe(&self, region: Option<&str>) -> Side {
        Side {
            url: self.url.url(),
            bucket: self.url.bucket.clone(),
            prefix: self.url.prefix.clone(),
            region: region.map(str::to_string),
            endpoint_url: self
                .endpoint
                .as_deref()
                .map(s3tl::redact::redact_uri_strict),
            path_style: self.path_style,
            delimiter: None,
        }
    }
}

#[derive(Debug, Clone)]
pub enum Output {
    /// Statistics only.
    None,
    /// NDJSON rows on stdout.
    Stdout,
    /// A Parquet dataset directory.
    Dir(PathBuf),
    /// A Parquet dataset under an S3 prefix (`-o s3://bucket/prefix/`).
    S3(SideSpec),
}

impl Output {
    pub fn dir(&self) -> Option<&Path> {
        match self {
            Output::Dir(dir) => Some(dir),
            _ => None,
        }
    }
}

/// A validated list or diff run.
#[derive(Debug)]
pub struct Job {
    pub mode: RunMode,
    pub source: SideSpec,
    pub target: Option<SideSpec>,
    pub output: Output,
    /// `--delimiter` ("" for a recursive listing).
    pub delimiter: String,
    /// Concurrency the run starts with: `-c`, else `window::AUTO_START`.
    pub concurrency: usize,
    /// No `-c`: the request window raises its cap to the endpoint's latency
    /// (see `window::open_auto`).
    pub auto_concurrency: bool,
    pub max_keys: Option<i32>,
    pub no_auto_hints: bool,
    pub trace: Option<String>,
    /// The checkpoint a `--resume` continues.
    pub resume_from: Option<Checkpoint>,
    /// `--resume` into a dataset that already finished: its `_result.json`,
    /// reported again instead of listing (a retried resume is idempotent).
    pub already_complete: Option<String>,
    /// Index of the first part file this run writes.
    pub first_part: usize,
    /// Whether this run created the output directory (removed again when a
    /// failed run leaves it empty).
    pub creates_dir: bool,
    /// `diff --compare`.
    pub compare: s3tl::core::CompareMode,
    /// `list --versions`.
    pub versions: bool,
    /// Advisory exclusive lock on `DIR/._s3tl.lock` held for the lifetime of a
    /// local `-o DIR` run (released and removed after `_result.json` is written).
    pub dir_lock: Option<s3tl::checkpoint::DirLock>,
}

impl Job {
    pub fn identity(&self) -> CheckpointIdentity {
        let mut identity = identity_of(&self.source, &self.delimiter, self.max_keys, self.versions);
        if let Some(target) = &self.target {
            identity.target = Some(s3tl::checkpoint::CheckpointTarget {
                bucket: target.url.bucket.clone(),
                prefix: target.url.prefix.clone(),
                endpoint_url: target
                    .endpoint
                    .as_deref()
                    .map(s3tl::redact::redact_uri_strict),
            });
            identity.compare = Some(
                match self.compare {
                    s3tl::core::CompareMode::Etag => "etag",
                    s3tl::core::CompareMode::Size => "size",
                    s3tl::core::CompareMode::Checksum => "checksum",
                }
                .to_string(),
            );
        }
        identity
    }

    /// The result's `source`: the listed side, with the delimiter of a
    /// list run.
    pub fn describe_source(&self, region: Option<&str>) -> Side {
        let mut side = self.source.describe(region);
        if self.mode == RunMode::List {
            side.delimiter = Some(self.delimiter.clone());
        }
        side
    }

    /// Whether the run uses startup discovery, and why not if it does not.
    pub fn partitioning(&self) -> (&'static str, Option<&'static str>) {
        if self.resume_from.is_some() {
            ("checkpoint", None)
        } else if !self.delimiter.is_empty() {
            (
                "single_segment",
                Some("a --delimiter listing is one ListObjectsV2 chain"),
            )
        } else if self.no_auto_hints {
            ("single_segment", Some("--no-auto-hints"))
        } else {
            ("startup_discovery", None)
        }
    }

    /// The output section of the result as known before the run.
    pub fn output_info(&self) -> OutputInfo {
        match &self.output {
            Output::None => OutputInfo {
                format: "none",
                path: None,
                files: Vec::new(),
                rows: 0,
            },
            Output::Stdout => OutputInfo {
                format: "ndjson",
                path: Some("-".to_string()),
                files: Vec::new(),
                rows: 0,
            },
            Output::S3(spec) => OutputInfo {
                format: "parquet",
                path: Some(s3_output_url(&spec.url)),
                files: Vec::new(),
                rows: 0,
            },
            Output::Dir(dir) => OutputInfo {
                format: "parquet",
                path: Some(dir.display().to_string()),
                files: committed_parts(dir),
                rows: 0,
            },
        }
    }
}

fn identity_of(
    side: &SideSpec,
    delimiter: &str,
    max_keys: Option<i32>,
    versions: bool,
) -> CheckpointIdentity {
    CheckpointIdentity {
        bucket: side.url.bucket.clone(),
        prefix: side.url.prefix.clone(),
        // Authority-scoped redaction matching `http::Uri`: strips userinfo
        // without rewriting `@` inside a custom endpoint's base path.
        endpoint_url: side
            .endpoint
            .as_deref()
            .map(s3tl::redact::redact_uri_strict),
        delimiter: delimiter.to_string(),
        max_keys,
        versions,
        target: None,
        compare: None,
    }
}

/// `s3://bucket/prefix/` of an S3 output (the prefix is a folder).
pub fn s3_output_url(url: &S3Url) -> String {
    if url.prefix.is_empty() || url.prefix.ends_with('/') {
        url.url()
    } else {
        format!("{}/", url.url())
    }
}

/// The endpoint a side lists against: the explicit value, else the SDK's
/// standard environment variables (resolved here, so results, traces and
/// checkpoints name the endpoint actually used).
fn resolve_endpoint(explicit: Option<&str>) -> Result<Option<String>, Failure> {
    let env = |name: &str| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
    let raw = match explicit {
        Some(e) => Some(e.to_string()),
        None => env("AWS_ENDPOINT_URL_S3").or_else(|| env("AWS_ENDPOINT_URL")),
    };
    let Some(e) = raw else {
        return Ok(None);
    };
    let trimmed = e.trim();
    let has_http_scheme = trimmed
        .split_once("://")
        .is_some_and(|(s, _)| s.eq_ignore_ascii_case("http") || s.eq_ignore_ascii_case("https"));
    if !has_http_scheme {
        return Err(Failure::usage(
            "usage.invalid_endpoint",
            format!(
                "endpoint '{}' must start with http:// or https://",
                s3tl::redact::redact_url(trimmed)
            ),
        )
        .hint("e.g. --endpoint-url https://s3.example.com"));
    }
    if let Err(err) =
        s3tl::s3::BucketEndpoint::resolve("validate", "us-east-1", Some(trimmed), false)
    {
        return Err(Failure::usage(
            "usage.invalid_endpoint",
            format!(
                "invalid endpoint '{}': {}",
                s3tl::redact::redact_url(trimmed),
                err
            ),
        )
        .hint("e.g. --endpoint-url https://s3.example.com"));
    }
    Ok(Some(trimmed.to_string()))
}

/// Validate `--region` (if explicitly passed) and any `AWS_REGION` /
/// `AWS_DEFAULT_REGION` environment variable so malformed values fail with
/// exit code 2 in both `--dry-run` and real runs instead of panicking later.
/// Returns `(explicit_region, effective_region_for_validation)`.
fn resolve_and_validate_region(
    explicit: Option<&str>,
) -> Result<(Option<String>, String), Failure> {
    if let Some(region) = explicit {
        s3tl::s3::endpoint::validate_region(region).map_err(|err| {
            Failure::usage("usage.invalid_region", format!("invalid --region: {err}"))
                .hint("pass an ASCII region name such as us-east-1")
        })?;
        return Ok((Some(region.to_string()), region.to_string()));
    }
    for var in ["AWS_REGION", "AWS_DEFAULT_REGION"] {
        if let Ok(val) = std::env::var(var) {
            if val.bytes().all(|b| b == b' ' || b == b'\t') {
                continue;
            }
            let trimmed = val.trim_matches(|c| c == ' ' || c == '\t');
            s3tl::s3::endpoint::validate_region(trimmed).map_err(|err| {
                Failure::usage("usage.invalid_region", format!("invalid {var}: {err}"))
                    .hint("set AWS_REGION to a valid ASCII region name such as us-east-1")
            })?;
            return Ok((None, trimmed.to_string()));
        }
    }
    let eff = s3tl::s3::resolve_local_region_blocking().unwrap_or_else(|| "us-east-1".to_string());
    Ok((None, eff))
}

/// Path-style addressing is automatic for endpoints a virtual-hosted name
/// can never resolve against: IP literals and localhost.
fn needs_path_style(endpoint: Option<&str>) -> bool {
    let Some(endpoint) = endpoint.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    let authority = endpoint
        .split_once("://")
        .map_or(endpoint, |(_, rest)| rest)
        .split(['/', '?', '#'])
        .next()
        .unwrap_or("");
    let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    let host = if let Some(rest) = host.strip_prefix('[') {
        // [v6]:port
        rest.split(']').next().unwrap_or(rest)
    } else {
        host.rsplit_once(':').map_or(host, |(h, _)| h)
    };
    host.eq_ignore_ascii_case("localhost") || host.parse::<std::net::IpAddr>().is_ok()
}

fn validate_side_endpoint(
    bucket: &str,
    eff_region: &str,
    endpoint: Option<&str>,
    path_style: bool,
) -> Result<bool, Failure> {
    s3tl::s3::BucketEndpoint::resolve(bucket, eff_region, endpoint, path_style)
        .map(|resolved| resolved.path_style)
        .map_err(|err| {
            Failure::usage(
                "usage.invalid_endpoint",
                format!("invalid S3 target: {err}"),
            )
            .hint("check the bucket name, --region and --endpoint-url")
        })
}

fn side(url: &str, endpoint: Option<&str>, cli: &Cli) -> Result<SideSpec, Failure> {
    let url = S3Url::parse(url).map_err(|m| {
        Failure::usage("usage.invalid_url", m).hint("pass s3://BUCKET or s3://BUCKET/PREFIX/")
    })?;
    let endpoint = resolve_endpoint(endpoint)?;
    let (region, eff_region) = resolve_and_validate_region(cli.global.region.as_deref())?;
    let requested_path_style = cli.global.path_style || needs_path_style(endpoint.as_deref());
    let path_style = validate_side_endpoint(
        &url.bucket,
        &eff_region,
        endpoint.as_deref(),
        requested_path_style,
    )?;
    Ok(SideSpec {
        path_style,
        url,
        endpoint,
        region,
    })
}

/// The side `check` inspects (an empty bucket when it has no S3 URL).
pub fn side_for_check(url: Option<S3Url>, cli: &Cli) -> Result<SideSpec, Failure> {
    let endpoint = resolve_endpoint(cli.global.endpoint_url.as_deref())?;
    let (region, eff_region) = resolve_and_validate_region(cli.global.region.as_deref())?;
    let requested_path_style = cli.global.path_style || needs_path_style(endpoint.as_deref());
    let bucket_for_check = url.as_ref().map_or("validate", |u| u.bucket.as_str());
    let path_style = validate_side_endpoint(
        bucket_for_check,
        &eff_region,
        endpoint.as_deref(),
        requested_path_style,
    )?;
    Ok(SideSpec {
        url: url.unwrap_or(S3Url {
            bucket: String::new(),
            prefix: String::new(),
        }),
        path_style,
        endpoint,
        region,
    })
}

/// Committed part files of a dataset directory, in index order.
pub fn committed_parts(dir: &Path) -> Vec<FileInfo> {
    let mut parts: Vec<(usize, PathBuf)> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().into_string().ok()?;
            let index = name
                .strip_prefix("part-")?
                .strip_suffix(".parquet")?
                .parse::<usize>()
                .ok()?;
            Some((index, entry.path()))
        })
        .collect();
    parts.sort();
    parts
        .into_iter()
        .map(|(_, path)| FileInfo {
            rows: parquet_rows(&path),
            bytes: std::fs::metadata(&path).map_or(0, |m| m.len()),
            path: path.display().to_string(),
        })
        .collect()
}

/// Row count from a Parquet footer (0 when unreadable).
fn parquet_rows(path: &Path) -> usize {
    s3tl::utils::read_parquet_num_rows(path)
}

fn next_part_index(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            entry
                .file_name()
                .into_string()
                .ok()?
                .strip_prefix("part-")?
                .strip_suffix(".parquet")?
                .parse::<usize>()
                .ok()
        })
        .max()
        .map_or(0, |max| max + 1)
}

/// Remove temp part/WAL/result files a crashed run left behind (never committed).
fn remove_stale_temp_parts(dir: &Path) {
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        if let Ok(name) = entry.file_name().into_string()
            && ((name.starts_with(".part-") && name.ends_with(".tmp"))
                || name == "._checkpoint.wal.tmp"
                || name == "._result.json.tmp")
        {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

/// Acquire the exclusive advisory lock on `DIR/._s3tl.lock`.
pub(super) fn acquire_dir_lock(dir: &Path) -> Result<s3tl::checkpoint::DirLock, Failure> {
    s3tl::checkpoint::DirLock::acquire(dir).map_err(|e| match e {
        s3tl::checkpoint::DirLockError::Busy(_) => Failure::usage(
            "usage.output_locked",
            format!(
                "output directory '{}' is locked by another running s3tl process",
                dir.display()
            ),
        )
        .hint("wait for the other s3tl process to finish or choose a different -o directory"),
        s3tl::checkpoint::DirLockError::Io(io) => Failure::output(format!(
            "cannot lock output directory '{}': {}",
            dir.display(),
            io
        )),
    })
}

/// Whether `dir` contains any entry other than the advisory lockfile `._s3tl.lock`.
pub(super) fn dir_has_non_lock_entries(dir: &Path) -> std::io::Result<bool> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_name() != s3tl::checkpoint::DIR_LOCK_FILE {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Validate a fresh output directory: absent, or an empty directory (ignoring
/// any stale unlocked `._s3tl.lock`; an active run is caught by `acquire_dir_lock`).
fn check_fresh_dir(dir: &Path) -> Result<bool, Failure> {
    match dir_has_non_lock_entries(dir) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(_) if dir.is_file() => Err(Failure::usage(
            "usage.output_not_a_directory",
            format!("output '{}' exists and is not a directory", dir.display()),
        )
        .hint("pass a new directory (or '-' for NDJSON on stdout)")),
        Err(e) if e.kind() == std::io::ErrorKind::NotADirectory => Err(Failure::usage(
            "usage.output_not_a_directory",
            format!(
                "output '{}' cannot be created: a parent path is not a directory",
                dir.display()
            ),
        )
        .hint("pass a directory whose parents are directories")),
        Err(e) => Err(Failure::output(format!(
            "cannot read output directory '{}': {}",
            dir.display(),
            e
        ))),
        Ok(true) => {
            let has_checkpoint = Checkpoint::path(dir).exists();
            let failure = Failure::usage(
                "usage.output_not_empty",
                format!("output directory '{}' is not empty", dir.display()),
            );
            Err(if has_checkpoint {
                failure.hint("it holds an interrupted run: add --resume to continue it")
            } else {
                failure.hint("write to a new directory, or delete this one")
            })
        }
        Ok(false) => Ok(false),
    }
}

/// Normalize lexical path separators (`.` and `..` without touching the filesystem).
fn lexically_normalize(path: &Path) -> PathBuf {
    use std::path::Component;
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    out.push(comp.as_os_str());
                }
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

fn is_stdout_trace_target(path: &str) -> bool {
    let norm = lexically_normalize(Path::new(path));
    if let Some(s) = norm.to_str() {
        if matches!(
            s,
            "/dev/stdout" | "/dev/fd/1" | "/proc/self/fd/1" | "/proc/thread-self/fd/1"
        ) {
            return true;
        }
        let pid_fd1 = format!("/proc/{}/fd/1", std::process::id());
        if s == pid_fd1 {
            return true;
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};
        // Resolve symlinks to `/dev/stdout` / `/dev/fd/1` and detect when the
        // trace path points to the exact same open file/pipe/TTY as fd 1
        // (e.g. `/dev//stdout`, symlinks, or `s3tl ... --trace out.jsonl > out.jsonl`).
        if let Ok(canon) = std::fs::canonicalize(path)
            && let Some(s) = canon.to_str()
            && matches!(
                s,
                "/dev/stdout" | "/dev/fd/1" | "/proc/self/fd/1" | "/proc/thread-self/fd/1"
            )
        {
            return true;
        }
        let stdout_meta = std::fs::metadata("/dev/fd/1")
            .or_else(|_| std::fs::metadata("/proc/self/fd/1"))
            .or_else(|_| std::fs::metadata("/dev/stdout"));
        if let (Ok(sm), Ok(tm)) = (stdout_meta, std::fs::metadata(path))
            && sm.dev() == tm.dev()
            && sm.ino() == tm.ino()
        {
            // Explicitly exempt the real `/dev/null` character black-hole device
            // (`--trace /dev/null >/dev/null`), while still rejecting symlinks to
            // `/dev/stdout` (which canonicalize to `/dev/null` when fd 1 is `/dev/null`)
            // and all regular files, FIFOs, pipes, and TTYs.
            let is_exact_dev_null = norm == Path::new("/dev/null")
                && std::fs::symlink_metadata(path).is_ok_and(|lm| lm.file_type().is_char_device())
                && std::fs::canonicalize(path).is_ok_and(|c| c == Path::new("/dev/null"));
            if !is_exact_dev_null {
                return true;
            }
        }
    }
    false
}

/// A `--trace` path that cannot work, refused before anything runs (and in
/// `--dry-run`): stdout carries the result document, and a file needs an
/// existing directory.
pub(super) fn check_trace_path(path: &str) -> Result<(), Failure> {
    if path.trim().is_empty() {
        return Err(Failure::usage(
            "usage.invalid_trace",
            "--trace requires a non-empty file path or '-' for stderr",
        )
        .hint("use --trace - for stderr, or a file path"));
    }
    if path == "-" {
        return Ok(());
    }
    if is_stdout_trace_target(path) {
        return Err(Failure::usage(
            "usage.invalid_trace",
            "--trace cannot write to stdout, which carries the result document",
        )
        .hint("use --trace - for stderr, or a file path"));
    }
    let file = Path::new(path);
    let dir = file
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    if file.is_dir() || !dir.is_dir() {
        return Err(Failure::output(format!(
            "Failed to create trace file '{}': its directory does not exist or it is a directory",
            path
        ))
        .hint("pass a file path in an existing directory, or - for stderr"));
    }
    Ok(())
}

/// What `--resume` finds in a directory without a checkpoint.
enum Finished {
    /// No finished dataset (`_result.json` missing, unreadable, or not `ok: true`).
    No,
    /// A finished listing/diff of this run's source with matching options:
    /// its `_result.json`, reported again.
    Same(String),
    /// A finished dataset of something else: what differs.
    Other(Vec<String>),
}

/// Whether `dir` holds a finished (`ok: true`) dataset matching this run's
/// bucket, prefix, endpoint, delimiter, `--versions`, and `--compare`.
fn finished_dataset(dir: &Path, job: &Job) -> Finished {
    let Some(text) = std::fs::read_to_string(dir.join("_result.json")).ok() else {
        return Finished::No;
    };
    let Ok(value) = serde_json::from_str::<serde_json::Value>(&text) else {
        return Finished::No;
    };
    let command = if job.mode == RunMode::BiDir {
        "diff"
    } else {
        "list"
    };
    if value["ok"] != true {
        return Finished::No;
    }
    if value["command"] != command {
        return Finished::Other(vec![format!(
            "command: dataset {}, this run {:?}",
            value["command"], command
        )]);
    }
    let mut differ = Vec::new();
    let mut check = |field: &str, same: bool, was: String, now: String| {
        if !same {
            differ.push(format!("{}: dataset {}, this run {}", field, was, now));
        }
    };
    let show = |v: &serde_json::Value| v.to_string();
    let name = |e: &Option<String>| e.clone().unwrap_or_else(|| "AWS S3".to_string());
    let sides = [("", &value["source"], Some(&job.source))]
        .into_iter()
        .chain(
            (job.mode == RunMode::BiDir)
                .then(|| ("target ", &value["target"], job.target.as_ref())),
        );
    for (side_name, stored, spec) in sides {
        let Some(spec) = spec else { continue };
        check(
            &format!("{}bucket", side_name),
            stored["bucket"] == spec.url.bucket.as_str(),
            show(&stored["bucket"]),
            format!("{:?}", spec.url.bucket),
        );
        check(
            &format!("{}prefix", side_name),
            stored["prefix"] == spec.url.prefix.as_str(),
            show(&stored["prefix"]),
            format!("{:?}", spec.url.prefix),
        );
        let stored_endpoint = stored["endpoint_url"].as_str().map(str::to_string);
        let endpoint = spec
            .endpoint
            .as_deref()
            .map(s3tl::redact::redact_uri_strict);
        check(
            &format!("{}endpoint_url", side_name),
            s3tl::checkpoint::normalized_endpoint(&stored_endpoint)
                == s3tl::checkpoint::normalized_endpoint(&endpoint),
            name(&stored_endpoint),
            name(&endpoint),
        );
    }
    if job.mode == RunMode::BiDir {
        let current_compare = match job.compare {
            s3tl::core::CompareMode::Etag => "etag",
            s3tl::core::CompareMode::Size => "size",
            s3tl::core::CompareMode::Checksum => "checksum",
        };
        let stored_compare = value["compare"].as_str();
        check(
            "compare",
            stored_compare == Some(current_compare),
            stored_compare
                .map(|s| format!("{:?}", s))
                .unwrap_or_else(|| "not recorded".to_string()),
            format!("{:?}", current_compare),
        );
        return if differ.is_empty() {
            Finished::Same(text.trim_end().to_string())
        } else {
            Finished::Other(differ)
        };
    }
    let source = &value["source"];
    let stored_delim = source["delimiter"].as_str();
    check(
        "delimiter",
        stored_delim == Some(job.delimiter.as_str()),
        stored_delim
            .map(|s| format!("{:?}", s))
            .unwrap_or_else(|| "not recorded".to_string()),
        format!("{:?}", job.delimiter),
    );
    let stored_versions = value["versions"].as_bool();
    check(
        "versions",
        stored_versions == Some(job.versions),
        stored_versions
            .map(|v| v.to_string())
            .unwrap_or_else(|| "not recorded".to_string()),
        job.versions.to_string(),
    );
    if differ.is_empty() {
        Finished::Same(text.trim_end().to_string())
    } else {
        Finished::Other(differ)
    }
}

pub fn prepare(cli: &Cli) -> Result<Job, Failure> {
    let g = &cli.global;
    let mut compare_mode = s3tl::core::CompareMode::default();
    let mut list_versions = false;
    let (mode, source, target, output, delimiter, resume) = match &cli.cmd {
        Command::List {
            source,
            output,
            delimiter,
            resume,
            versions,
        } => {
            list_versions = *versions;
            (
                RunMode::List,
                side(source, g.endpoint_url.as_deref(), cli)?,
                None,
                output.as_deref(),
                delimiter.clone().unwrap_or_default(),
                *resume,
            )
        }
        Command::Diff {
            source,
            target,
            output,
            target_endpoint_url,
            compare,
            resume,
        } => {
            compare_mode = (*compare).into();
            if output.as_deref() == Some("-") {
                return Err(Failure::usage(
                    "usage.invalid_output",
                    "diff writes a Parquet dataset: -o takes a directory, not '-'",
                )
                .hint("pass a new directory or an s3:// URL"));
            }
            let target_endpoint = target_endpoint_url.as_deref().or(g.endpoint_url.as_deref());
            (
                RunMode::BiDir,
                side(source, g.endpoint_url.as_deref(), cli)?,
                Some(side(target, target_endpoint, cli)?),
                output.as_deref(),
                String::new(),
                *resume,
            )
        }
        Command::Check { .. } => unreachable!("check is not a listing job"),
    };

    let output = match output {
        None => Output::None,
        Some("-") => Output::Stdout,
        Some("") => {
            return Err(Failure::usage(
                "usage.invalid_output",
                "-o needs a directory, '-' or an s3:// URL",
            )
            .hint("e.g. -o ./listing, -o - (NDJSON) or -o s3://BUCKET/PREFIX/"));
        }
        Some(url) if url.starts_with("s3://") => {
            Output::S3(side(url, g.endpoint_url.as_deref(), cli)?)
        }
        Some(dir) => Output::Dir(PathBuf::from(dir)),
    };

    let mut job = Job {
        mode,
        source,
        target,
        output,
        delimiter,
        concurrency: g
            .concurrency
            .map_or(s3tl::window::AUTO_START, |c| c as usize),
        auto_concurrency: g.concurrency.is_none(),
        max_keys: g.max_keys,
        no_auto_hints: g.no_auto_hints,
        trace: g.trace.clone(),
        resume_from: None,
        already_complete: None,
        first_part: 0,
        creates_dir: false,
        compare: compare_mode,
        versions: list_versions,
        dir_lock: None,
    };
    if let Some(path) = &job.trace {
        check_trace_path(path)?;
    }

    if resume {
        let Some(dir) = job.output.dir().map(Path::to_path_buf) else {
            return Err(Failure::usage(
                "usage.resume_needs_output",
                "--resume continues a local Parquet dataset: pass -o with the interrupted \
                 run's directory (an S3 output is not resumable)",
            )
            .hint("add -o DIR, the directory of the run to continue"));
        };
        if !cli.global.dry_run
            && (dir.join(s3tl::checkpoint::DIR_LOCK_FILE).exists()
                || Checkpoint::path(&dir).exists())
        {
            job.dir_lock = Some(acquire_dir_lock(&dir)?);
        }
        // A dataset that finished (its result says so, and no checkpoint is
        // left) has nothing to resume: report its result again.
        if !Checkpoint::path(&dir).exists() {
            match finished_dataset(&dir, &job) {
                Finished::Same(stored) => {
                    if let Some(lock) = job.dir_lock.take() {
                        lock.release_and_remove();
                    }
                    job.already_complete = Some(stored);
                    return Ok(job);
                }
                Finished::Other(differ) => {
                    if let Some(lock) = job.dir_lock.take() {
                        lock.release_and_remove();
                    }
                    return Err(Failure::usage(
                        "usage.no_checkpoint",
                        format!(
                            "'{}' holds a finished listing of something else, not one to \
                             resume ({})",
                            dir.display(),
                            differ.join("; ")
                        ),
                    )
                    .hint("drop --resume and write to a new directory"));
                }
                Finished::No => {}
            }
        }
        let checkpoint = match Checkpoint::load(&dir, &job.identity()) {
            Ok(cp) => cp,
            Err(e) => {
                if let Some(lock) = job.dir_lock.take() {
                    lock.release_and_remove();
                }
                return Err(match e {
                    CheckpointError::Missing => Failure::usage(
                        "usage.no_checkpoint",
                        format!("'{}' has no checkpoint to resume", dir.display()),
                    )
                    .hint(
                        "the run there never wrote a checkpoint; drop --resume and use a new directory",
                    ),
                    CheckpointError::Mismatch(_) => Failure::usage(
                        "usage.checkpoint_mismatch",
                        format!("'{}': {}", dir.display(), e),
                    )
                    .hint(
                        "resume with the same S3 URL, endpoint and options as the interrupted run",
                    ),
                    CheckpointError::Unreadable(_) => Failure::usage(
                        "usage.checkpoint_unreadable",
                        format!("'{}': {}", dir.display(), e),
                    )
                    .hint("the checkpoint is damaged: list again into a new directory"),
                });
            }
        };
        if !cli.global.dry_run {
            remove_stale_temp_parts(&dir);
            if let Err(e) = checkpoint.remove_unaccounted_parts(&dir) {
                if let Some(lock) = job.dir_lock.take() {
                    lock.release_and_remove();
                }
                return Err(Failure::output(format!(
                    "cannot clean unaccounted output files in '{}': {}",
                    dir.display(),
                    e
                )));
            }
        }
        job.first_part = next_part_index(&dir);
        job.resume_from = Some(checkpoint);
    } else if let Some(dir) = job.output.dir().map(Path::to_path_buf) {
        let probed_lock =
            if !cli.global.dry_run && dir.join(s3tl::checkpoint::DIR_LOCK_FILE).exists() {
                Some(acquire_dir_lock(&dir)?)
            } else {
                None
            };
        match check_fresh_dir(&dir) {
            Ok(creates_dir) => {
                job.creates_dir = creates_dir;
                job.dir_lock = probed_lock;
            }
            Err(f) => {
                if let Some(lock) = probed_lock {
                    lock.release_and_remove();
                }
                return Err(f);
            }
        }
    }
    Ok(job)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_style_is_automatic_for_ip_and_localhost() {
        assert!(needs_path_style(Some("http://localhost:9000")));
        assert!(needs_path_style(Some(" http://127.0.0.1:9000/ ")));
        assert!(needs_path_style(Some("http://127.0.0.1?foo=bar")));
        assert!(needs_path_style(Some("http://localhost#frag")));
        assert!(needs_path_style(Some("http://user:pw@10.0.0.1")));
        assert!(needs_path_style(Some("http://[::1]:9000")));
        assert!(!needs_path_style(Some("https://s3.example.com")));
        assert!(!needs_path_style(Some("https://minio.internal:9000")));
        assert!(!needs_path_style(None));
    }

    #[test]
    fn endpoint_must_be_a_url_and_is_trimmed() {
        assert!(resolve_endpoint(Some("localhost:9000")).is_err());
        assert_eq!(
            resolve_endpoint(Some("  http://127.0.0.1:9000  "))
                .unwrap()
                .as_deref(),
            Some("http://127.0.0.1:9000")
        );
        assert!(resolve_endpoint(Some("http://127.0.0.1:9000\n/bad")).is_err());
    }

    #[test]
    fn region_validation_rejects_control_chars_and_whitespace() {
        assert!(resolve_and_validate_region(Some("us-east-1")).is_ok());
        assert!(resolve_and_validate_region(Some("us-east-1\n")).is_err());
        assert!(resolve_and_validate_region(Some(" us-east-1")).is_err());
        assert!(resolve_and_validate_region(Some("")).is_err());
    }

    #[test]
    fn fresh_dir_rules() {
        let dir = tempfile::tempdir().unwrap();
        assert!(check_fresh_dir(&dir.path().join("new")).unwrap());
        assert!(!check_fresh_dir(dir.path()).unwrap());
        std::fs::write(dir.path().join("x"), "").unwrap();
        let err = check_fresh_dir(dir.path()).unwrap_err();
        assert_eq!(err.error.code, "usage.output_not_empty");
        let err = check_fresh_dir(&dir.path().join("x")).unwrap_err();
        assert_eq!(err.error.code, "usage.output_not_a_directory");
    }

    #[test]
    fn part_indexes_continue_after_committed_parts() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(next_part_index(dir.path()), 0);
        std::fs::write(dir.path().join("part-00000.parquet"), "").unwrap();
        std::fs::write(dir.path().join("part-00003.parquet"), "").unwrap();
        std::fs::write(dir.path().join(".part-00009.parquet.tmp"), "").unwrap();
        std::fs::write(dir.path().join("._checkpoint.wal.tmp"), "").unwrap();
        std::fs::write(dir.path().join("._result.json.tmp"), "").unwrap();
        assert_eq!(next_part_index(dir.path()), 4);
        remove_stale_temp_parts(dir.path());
        assert!(!dir.path().join(".part-00009.parquet.tmp").exists());
        assert!(!dir.path().join("._checkpoint.wal.tmp").exists());
        assert!(!dir.path().join("._result.json.tmp").exists());
        assert_eq!(committed_parts(dir.path()).len(), 2);
    }

    #[test]
    fn check_trace_path_rejects_empty_and_whitespace() {
        for bad in ["", "   ", "\t"] {
            let err = check_trace_path(bad).unwrap_err();
            assert_eq!(err.error.code, "usage.invalid_trace");
        }
        assert!(check_trace_path("-").is_ok());
    }

    #[test]
    fn target_endpoint_identity_uses_strict_redaction() {
        assert_eq!(
            s3tl::redact::redact_uri_strict("http://user:secret@gw:9000/tenant@org.example/s3"),
            "http://<redacted>@gw:9000/tenant@org.example/s3"
        );
        assert_eq!(
            s3tl::redact::redact_uri_strict("http://gw:9000/tenant@org.example/s3"),
            "http://gw:9000/tenant@org.example/s3"
        );
    }
}
