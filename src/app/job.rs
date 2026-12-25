//! Turning the command line into a validated job, without any network I/O.
//! Everything a dry run reports, and every usage error, comes from here.

use super::cli::{Cli, Command, S3Url};
use super::result::{Failure, FileInfo, OutputInfo, Side};
use crate::checkpoint::{Checkpoint, CheckpointError, CheckpointIdentity};
use crate::core::RunMode;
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
            endpoint_url: self.endpoint.as_deref().map(crate::redact::redact_url),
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
    /// Unique 8-hex-char run tag (inherited from checkpoint when resuming).
    pub run_tag: String,
    /// Whether `--resume` was passed on the command line.
    pub resume_requested: bool,
    /// The checkpoint a `--resume` continues.
    pub resume_from: Option<Checkpoint>,
    /// `--resume` into a dataset that already finished: its `_manifest.json`,
    /// reported again instead of listing (a retried resume is idempotent).
    pub already_complete: Option<String>,
    /// Index of the first part file this run writes.
    pub first_part: usize,
    /// Whether this run created the output directory (removed again when a
    /// failed run leaves it empty).
    pub creates_dir: bool,
    /// `diff --compare`.
    pub compare: crate::core::CompareMode,
    /// `list --versions`.
    pub versions: bool,
    /// `--no-sign-request`: skip AWS credentials and send unsigned requests.
    pub no_sign_request: bool,
    /// Whether `--path-style` was explicitly passed on the CLI.
    pub path_style_explicit: bool,
    /// Advisory exclusive lock on `DIR/._s3tl.lock` held for the lifetime of a
    /// local `-o DIR` run (released and removed after `_manifest.json` is written).
    pub dir_lock: Option<crate::checkpoint::DirLock>,
}

impl Job {
    pub fn identity(&self) -> CheckpointIdentity {
        let mut identity = identity_of(&self.source, &self.delimiter, self.max_keys, self.versions);
        if let Some(target) = &self.target {
            identity.target = Some(crate::checkpoint::CheckpointTarget {
                bucket: target.url.bucket.clone(),
                prefix: target.url.prefix.clone(),
                endpoint_url: target.endpoint.as_deref().map(crate::redact::redact_url),
            });
            identity.compare = Some(
                match self.compare {
                    crate::core::CompareMode::Etag => "etag",
                    crate::core::CompareMode::Size => "size",
                    crate::core::CompareMode::Checksum => "checksum",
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

    /// Underlying non-resume partitioning strategy for this job.
    pub fn base_partitioning(&self) -> Partitioning {
        if !self.delimiter.is_empty() {
            Partitioning::SingleSegment("a --delimiter listing is one ListObjectsV2 chain")
        } else if self.no_auto_hints {
            Partitioning::SingleSegment("--no-auto-hints")
        } else if crate::s3::parse_s3_express_az_id(&self.source.url.bucket).is_some() {
            if self.source.url.prefix.is_empty() || self.source.url.prefix.ends_with('/') {
                Partitioning::DirectoryTree
            } else {
                Partitioning::SingleSegment(
                    "S3 Express directory buckets do not support start-after range splitting",
                )
            }
        } else {
            Partitioning::StartupDiscovery
        }
    }

    /// Strongly-typed startup partitioning mode for this job.
    pub fn partitioning(&self) -> Partitioning {
        if self.resume_from.is_some() {
            Partitioning::Checkpoint
        } else {
            self.base_partitioning()
        }
    }

    /// Whether this job uses S3 Express directory-tree listing (including when
    /// resumed from a checkpoint created by a `Partitioning::DirectoryTree` run).
    pub fn uses_express_dir_tree(&self) -> bool {
        self.mode == RunMode::List && self.base_partitioning() == Partitioning::DirectoryTree
    }

    /// Glob matching all committed Parquet part files for this output.
    pub fn output_glob(&self) -> Option<String> {
        match &self.output {
            Output::Dir(dir) => Some(dir.join("part-*.parquet").display().to_string()),
            Output::S3(spec) => Some(format!("{}part-*.parquet", s3_output_url(&spec.url))),
            Output::None | Output::Stdout => None,
        }
    }

    /// Self-describing output schema for this job's actual output format
    /// (`Some(parquet_schema)` for `-o DIR` / `-o s3://`, `Some(ndjson_schema)`
    /// for `-o -`, and `None` when `format == "none"`).
    pub fn output_schema(&self) -> Option<Vec<super::result::SchemaColumn>> {
        match self.output {
            Output::None => None,
            Output::Stdout => Some(super::result::output_schema_for_ndjson(self.versions)),
            Output::Dir(_) | Output::S3(_) => Some(super::result::output_schema_for(
                self.mode == RunMode::BiDir,
                self.versions,
            )),
        }
    }

    /// Construct a ready-to-run POSIX-shell-escaped command with `--resume` for this job.
    pub fn resume_command_string(&self) -> String {
        let mut parts = vec!["s3tl".to_string()];
        if self.mode == RunMode::BiDir {
            parts.push("diff".to_string());
            parts.push(self.source.url.url());
            if let Some(target) = &self.target {
                parts.push(target.url.url());
            }
            match self.compare {
                crate::core::CompareMode::Etag => {}
                crate::core::CompareMode::Size => {
                    parts.push("--compare".to_string());
                    parts.push("size".to_string());
                }
                crate::core::CompareMode::Checksum => {
                    parts.push("--compare".to_string());
                    parts.push("checksum".to_string());
                }
            }
            if let Some(target) = &self.target
                && target.endpoint != self.source.endpoint
                && let Some(ep) = &target.endpoint
            {
                parts.push("--target-endpoint-url".to_string());
                parts.push(crate::redact::redact_url(ep));
            }
        } else {
            parts.push("list".to_string());
            parts.push(self.source.url.url());
            if !self.delimiter.is_empty() {
                parts.push("--delimiter".to_string());
                parts.push(self.delimiter.clone());
            }
            if self.versions {
                parts.push("--versions".to_string());
            }
        }
        match &self.output {
            Output::Dir(dir) => {
                parts.push("-o".to_string());
                parts.push(dir.display().to_string());
            }
            Output::S3(spec) => {
                parts.push("-o".to_string());
                parts.push(s3_output_url(&spec.url));
            }
            Output::None | Output::Stdout => {}
        }
        if let Some(ep) = &self.source.endpoint {
            parts.push("--endpoint-url".to_string());
            parts.push(crate::redact::redact_url(ep));
        }
        let side_needs_explicit_path_style = |s: &SideSpec| {
            s.path_style && !needs_path_style(s.endpoint.as_deref()) && !s.url.bucket.contains('.')
        };
        if self.path_style_explicit
            || side_needs_explicit_path_style(&self.source)
            || self
                .target
                .as_ref()
                .is_some_and(side_needs_explicit_path_style)
        {
            parts.push("--path-style".to_string());
        }
        if let Some(region) = &self.source.region {
            parts.push("--region".to_string());
            parts.push(region.clone());
        }
        if let Some(mk) = self.max_keys {
            parts.push("--max-keys".to_string());
            parts.push(mk.to_string());
        }
        if self.no_sign_request {
            parts.push("--no-sign-request".to_string());
        }
        parts.push("--resume".to_string());
        parts
            .into_iter()
            .map(|p| shell_escape_posix(&p))
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// The output section of the result as known before the run.
    pub fn output_info(&self) -> OutputInfo {
        let schema = self.output_schema();
        match &self.output {
            Output::None => OutputInfo {
                format: "none",
                path: None,
                glob: None,
                files: Vec::new(),
                rows: 0,
                schema,
            },
            Output::Stdout => OutputInfo {
                format: "ndjson",
                path: Some("-".to_string()),
                glob: None,
                files: Vec::new(),
                rows: 0,
                schema,
            },
            Output::S3(spec) => OutputInfo {
                format: "parquet",
                path: Some(s3_output_url(&spec.url)),
                glob: self.output_glob(),
                files: Vec::new(),
                rows: 0,
                schema,
            },
            Output::Dir(dir) => OutputInfo {
                format: "parquet",
                path: Some(dir.display().to_string()),
                glob: self.output_glob(),
                files: committed_parts(dir),
                rows: 0,
                schema,
            },
        }
    }
}

/// Deterministic POSIX `sh` argument escaping: leaves non-empty arguments made
/// purely of safe ASCII characters `[A-Za-z0-9_./:@=-]` unquoted, and wraps all
/// other arguments (spaces, quotes, `$`, backticks, glob/shell metacharacters,
/// newlines, non-ASCII, or empty strings) in single quotes with `'` escaped as
/// `'\''`.
pub(crate) fn shell_escape_posix(arg: &str) -> String {
    if !arg.is_empty()
        && arg.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'/' | b':' | b'@' | b'=' | b'-')
        })
    {
        return arg.to_string();
    }
    let mut out = String::with_capacity(arg.len() + 2);
    out.push('\'');
    for ch in arg.chars() {
        if ch == '\'' {
            out.push_str("'\\''");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}

/// Strongly-typed startup partitioning strategy for a listing job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Partitioning {
    Checkpoint,
    SingleSegment(&'static str),
    DirectoryTree,
    StartupDiscovery,
}

impl Partitioning {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Checkpoint => "checkpoint",
            Self::SingleSegment(_) => "single_segment",
            Self::DirectoryTree => "directory_tree",
            Self::StartupDiscovery => "startup_discovery",
        }
    }

    pub fn reason(self) -> Option<&'static str> {
        match self {
            Self::SingleSegment(reason) => Some(reason),
            Self::Checkpoint | Self::DirectoryTree | Self::StartupDiscovery => None,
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
        endpoint_url: side.endpoint.as_deref().map(crate::redact::redact_url),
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

/// Default S3 endpoint URL from standard AWS environment variables and the
/// active AWS config profile (`AWS_ENDPOINT_URL_S3` -> `AWS_ENDPOINT_URL` ->
/// profile `endpoint_url` / `[services]` `s3.endpoint_url`), unless
/// `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS` / profile `ignore_configured_endpoint_urls`
/// is enabled.
pub(super) fn default_endpoint_url_from_env() -> Option<String> {
    if crate::s3::credentials::ini::resolve_ignore_configured_endpoint_urls().unwrap_or(false) {
        return None;
    }
    let env = |name: &str| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
    env("AWS_ENDPOINT_URL_S3")
        .or_else(|| env("AWS_ENDPOINT_URL"))
        .or_else(crate::s3::credentials::ini::resolve_profile_endpoint_url)
}

/// The endpoint a side lists against: the explicit value, else the standard
/// AWS environment/profile resolution chain (resolved here, so results, traces
/// and checkpoints name the endpoint actually used).
fn resolve_endpoint(explicit: Option<&str>) -> Result<Option<String>, Failure> {
    let raw = match explicit {
        Some(e) => Some(e.to_string()),
        None => {
            if crate::s3::credentials::ini::resolve_ignore_configured_endpoint_urls()
                .map_err(|e| Failure::usage("usage.invalid_endpoint", e))?
            {
                None
            } else {
                default_endpoint_url_from_env()
            }
        }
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
                crate::redact::redact_url(trimmed)
            ),
        )
        .hint("e.g. --endpoint-url https://s3.example.com"));
    }
    if let Err(err) = crate::s3::BucketEndpoint::validate_custom_endpoint(trimmed) {
        return Err(Failure::usage(
            "usage.invalid_endpoint",
            format!(
                "invalid endpoint '{}': {}",
                crate::redact::redact_url(trimmed),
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
        crate::s3::endpoint::validate_region(region).map_err(|err| {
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
            crate::s3::endpoint::validate_region(trimmed).map_err(|err| {
                Failure::usage("usage.invalid_region", format!("invalid {var}: {err}"))
                    .hint("set AWS_REGION to a valid ASCII region name such as us-east-1")
            })?;
            return Ok((None, trimmed.to_string()));
        }
    }
    let eff = crate::s3::resolve_local_region_blocking().unwrap_or_else(|| "us-east-1".to_string());
    Ok((None, eff))
}

/// Path-style addressing is automatic for endpoints a virtual-hosted name
/// can never resolve against: IP literals and localhost.
fn needs_path_style(endpoint: Option<&str>) -> bool {
    let Some(endpoint) = endpoint.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    let Ok(parsed) = crate::redact::parse_validated_http_uri(endpoint) else {
        return false;
    };
    parsed.is_ipv6
        || parsed.host.eq_ignore_ascii_case("localhost")
        || parsed.host.parse::<std::net::IpAddr>().is_ok()
}

fn validate_side_endpoint(
    bucket: &str,
    eff_region: &str,
    endpoint: Option<&str>,
    path_style: bool,
) -> Result<bool, Failure> {
    crate::s3::BucketEndpoint::resolve(bucket, eff_region, endpoint, path_style)
        .map(|resolved| resolved.path_style)
        .map_err(|err| {
            Failure::usage(
                "usage.invalid_endpoint",
                format!("invalid S3 target: {err}"),
            )
            .hint("check the bucket name, --region and --endpoint-url")
        })
}

fn profile_wants_path_style() -> bool {
    crate::s3::credentials::ini::resolve_profile_s3_addressing_style().as_deref() == Some("path")
}

fn side(url: &str, endpoint: Option<&str>, cli: &Cli) -> Result<SideSpec, Failure> {
    let url = S3Url::parse(url).map_err(|m| {
        Failure::usage("usage.invalid_url", m).hint("pass s3://BUCKET or s3://BUCKET/PREFIX/")
    })?;
    let endpoint = resolve_endpoint(endpoint)?;
    let (region, eff_region) = resolve_and_validate_region(cli.global.region.as_deref())?;
    let requested_path_style = cli.global.path_style
        || needs_path_style(endpoint.as_deref())
        || profile_wants_path_style();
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
    let requested_path_style = cli.global.path_style
        || needs_path_style(endpoint.as_deref())
        || profile_wants_path_style();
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
    let mut parts: Vec<(usize, String, PathBuf)> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().into_string().ok()?;
            let (_tag, index) = crate::checkpoint::parse_part_file_name(&name)?;
            Some((index, name, entry.path()))
        })
        .collect();
    parts.sort();
    parts
        .into_iter()
        .map(|(_, _, path)| FileInfo {
            rows: parquet_rows(&path),
            bytes: std::fs::metadata(&path).map_or(0, |m| m.len()),
            path: path.display().to_string(),
            min_key: None,
            max_key: None,
        })
        .collect()
}

/// Row count from a Parquet footer (0 when unreadable).
fn parquet_rows(path: &Path) -> usize {
    crate::parquet_output::read_parquet_num_rows(path)
}

/// Whether `name` is an uncommitted hidden temp file created by `s3tl`.
pub(crate) fn is_s3tl_temp_file(name: &str) -> bool {
    crate::checkpoint::is_temp_control_file(name)
}

/// Remove temp part/WAL/result files a crashed run left behind (never committed).
pub(super) fn remove_stale_temp_parts(dir: &Path) {
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        if let Ok(name) = entry.file_name().into_string()
            && is_s3tl_temp_file(&name)
        {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

/// Acquire the exclusive advisory lock on `DIR/._s3tl.lock`.
pub(super) fn acquire_dir_lock(dir: &Path) -> Result<crate::checkpoint::DirLock, Failure> {
    crate::checkpoint::DirLock::acquire(dir).map_err(|e| match e {
        crate::checkpoint::DirLockError::Busy(_) => Failure::usage(
            "usage.output_locked",
            format!(
                "output directory '{}' is locked by another running s3tl process",
                dir.display()
            ),
        )
        .hint("wait for the other s3tl process to finish or choose a different -o directory"),
        crate::checkpoint::DirLockError::Io(io) => Failure::output(format!(
            "cannot lock output directory '{}': {}",
            dir.display(),
            io
        )),
    })
}

/// Whether `dir` contains any committed/user entry (ignoring only the advisory
/// lockfile `._s3tl.lock` and uncommitted zero-progress hidden `.*.tmp` files).
pub(super) fn dir_has_non_lock_entries(dir: &Path) -> std::io::Result<bool> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if name == crate::checkpoint::DIR_LOCK_FILE {
            continue;
        }
        if name.to_str().is_some_and(is_s3tl_temp_file) {
            continue;
        }
        return Ok(true);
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

/// Outcome of matching a stored `_manifest.json` against the current job's fingerprint.
pub(super) enum ManifestMatch {
    /// Missing, unreadable, or not `ok: true`.
    Missing,
    /// Completed dataset with identical fingerprint (`resume_state = "already_completed"`).
    Same(String),
    /// Completed dataset belonging to a different run (lists differing fields).
    Other(Vec<String>),
}

/// Match raw `_manifest.json` text against `expected` (shared between local `-o DIR`
/// and S3 `-o s3://` idempotent `--resume` preflight).
pub(super) fn check_manifest_matches(
    text: &str,
    expected: &CheckpointIdentity,
    job: &Job,
) -> ManifestMatch {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(text) else {
        return ManifestMatch::Missing;
    };
    if value["ok"] != true {
        return ManifestMatch::Missing;
    }
    // Prefer exact lossless `CheckpointIdentity` embedded inside `_manifest.json`.
    if let Some(stored_id_val) = value.get("identity")
        && let Ok(stored_id) = serde_json::from_value::<CheckpointIdentity>(stored_id_val.clone())
    {
        let diff = stored_id.differences(expected);
        return if diff.is_empty() {
            ManifestMatch::Same(text.trim_end().to_string())
        } else {
            ManifestMatch::Other(
                diff.into_iter()
                    .map(|(f, v)| format!("{} ({})", f, v))
                    .collect(),
            )
        };
    }

    // Fallback: match against top-level `command`, `source`, `target`, `versions`, `compare`.
    let command = if job.mode == RunMode::BiDir {
        "diff"
    } else {
        "list"
    };
    if value["command"] != command {
        return ManifestMatch::Other(vec![format!(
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
        let stored_endpoint = stored["endpoint_url"]
            .as_str()
            .map(crate::redact::redact_url);
        let endpoint = spec.endpoint.as_deref().map(crate::redact::redact_url);
        check(
            &format!("{}endpoint_url", side_name),
            crate::checkpoint::normalized_endpoint(&stored_endpoint)
                == crate::checkpoint::normalized_endpoint(&endpoint),
            name(&stored_endpoint),
            name(&endpoint),
        );
    }
    if job.mode == RunMode::BiDir {
        let current_compare = match job.compare {
            crate::core::CompareMode::Etag => "etag",
            crate::core::CompareMode::Size => "size",
            crate::core::CompareMode::Checksum => "checksum",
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
            ManifestMatch::Same(text.trim_end().to_string())
        } else {
            ManifestMatch::Other(differ)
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
        ManifestMatch::Same(text.trim_end().to_string())
    } else {
        ManifestMatch::Other(differ)
    }
}

fn finished_dataset(dir: &Path, job: &Job) -> ManifestMatch {
    let Ok(text) = std::fs::read_to_string(dir.join(crate::checkpoint::MANIFEST_FILE)) else {
        return ManifestMatch::Missing;
    };
    check_manifest_matches(&text, &job.identity(), job)
}

pub fn prepare(cli: &Cli) -> Result<Job, Failure> {
    let g = &cli.global;
    let mut compare_mode = crate::core::CompareMode::default();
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

    if g.no_sign_request && matches!(output, Output::S3(_)) {
        return Err(Failure::usage(
            "usage.invalid_argument",
            "--no-sign-request cannot be combined with S3 output (-o s3://...)",
        )
        .hint("write to a local directory (-o DIR), stdout (-o -), or omit -o when using --no-sign-request"));
    }

    if list_versions && crate::s3::parse_s3_express_az_id(&source.url.bucket).is_some() {
        return Err(Failure::setup(
            "endpoint.unsupported",
            format!(
                "bucket '{}' is an S3 Express directory bucket, which does not support --versions (ListObjectVersions)",
                source.url.bucket
            ),
        )
        .hint("omit --versions when listing an S3 Express directory bucket"));
    }

    if mode == RunMode::BiDir {
        let express_bucket = [&source]
            .into_iter()
            .chain(target.iter())
            .find(|s| crate::s3::parse_s3_express_az_id(&s.url.bucket).is_some())
            .map(|s| s.url.bucket.as_str());
        if let Some(bucket) = express_bucket {
            return Err(Failure::setup(
                "endpoint.unsupported",
                format!(
                    "bucket '{}' is an S3 Express directory bucket, which returns keys in non-lexicographical order and cannot be streamed directly into `s3tl diff`",
                    bucket
                ),
            )
            .hint("run `s3tl list` to Parquet for each side and diff them in DuckDB or Polars"));
        }
    }

    let mut job = Job {
        mode,
        source,
        target,
        output,
        delimiter,
        concurrency: g
            .concurrency
            .map_or(crate::window::AUTO_START, |c| c as usize),
        auto_concurrency: g.concurrency.is_none(),
        max_keys: g.max_keys,
        no_auto_hints: g.no_auto_hints,
        trace: g.trace.clone(),
        run_tag: crate::checkpoint::generate_run_tag(),
        resume_requested: resume,
        resume_from: None,
        already_complete: None,
        first_part: 0,
        creates_dir: false,
        compare: compare_mode,
        versions: list_versions,
        no_sign_request: g.no_sign_request,
        path_style_explicit: g.path_style,
        dir_lock: None,
    };
    if let Some(path) = &job.trace {
        check_trace_path(path)?;
    }

    if resume {
        match &job.output {
            Output::None | Output::Stdout => {
                return Err(Failure::usage(
                    "usage.resume_needs_output",
                    "--resume requires a Parquet output destination (-o DIR or -o s3://BUCKET/PREFIX/)",
                )
                .hint("pass -o DIR or -o s3://BUCKET/PREFIX/"));
            }
            Output::S3(_) => {
                // Async Fail-Closed S3 `--resume` preflight runs inside `run::execute`.
                return Ok(job);
            }
            Output::Dir(dir) => {
                let dir = dir.clone();
                if dir.is_file() {
                    return Err(Failure::usage(
                        "usage.output_not_a_directory",
                        format!("output '{}' exists and is not a directory", dir.display()),
                    )
                    .hint("pass a directory path"));
                }
                if !cli.global.dry_run && dir.is_dir() {
                    job.dir_lock = Some(acquire_dir_lock(&dir)?);
                }

                // 1. Existing `_checkpoint` -> resume remaining spans inheriting `run_tag`.
                if Checkpoint::path(&dir).exists() {
                    let checkpoint = match Checkpoint::load(&dir, &job.identity()) {
                        Ok(cp) => cp,
                        Err(e) => {
                            if let Some(lock) = job.dir_lock.take() {
                                lock.release_and_remove();
                            }
                            return Err(match e {
                                CheckpointError::Mismatch(_) => Failure::usage(
                                    "usage.checkpoint_mismatch",
                                    format!("'{}': {}", dir.display(), e),
                                )
                                .hint("resume with the same S3 URL, endpoint and options as the interrupted run"),
                                CheckpointError::Unreadable(_) | CheckpointError::Missing => {
                                    Failure::usage(
                                        "usage.checkpoint_unreadable",
                                        format!("'{}': {}", dir.display(), e),
                                    )
                                    .hint("the checkpoint is damaged: write to a new directory")
                                }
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
                    job.run_tag = checkpoint.run_tag.clone();
                    job.first_part = checkpoint.fold().next_part_index;
                    job.resume_from = Some(checkpoint);
                    return Ok(job);
                }

                // 2. Existing `_manifest.json` -> idempotent `already_completed` or fingerprint mismatch.
                if dir.join(crate::checkpoint::MANIFEST_FILE).exists() {
                    match finished_dataset(&dir, &job) {
                        ManifestMatch::Same(stored) => {
                            if let Some(lock) = job.dir_lock.take() {
                                lock.release_and_remove();
                            }
                            job.already_complete = Some(stored);
                            return Ok(job);
                        }
                        ManifestMatch::Other(differ) => {
                            if let Some(lock) = job.dir_lock.take() {
                                lock.release_and_remove();
                            }
                            return Err(Failure::usage(
                                "usage.checkpoint_mismatch",
                                format!(
                                    "'{}' holds a completed dataset of a different run ({})",
                                    dir.display(),
                                    differ.join("; ")
                                ),
                            )
                            .hint("use a new output directory or pass matching source/options"));
                        }
                        ManifestMatch::Missing => {
                            if let Some(lock) = job.dir_lock.take() {
                                lock.release_and_remove();
                            }
                            return Err(Failure::usage(
                                "usage.checkpoint_unreadable",
                                format!(
                                    "'{}' contains an unreadable or incomplete {}",
                                    dir.display(),
                                    crate::checkpoint::MANIFEST_FILE
                                ),
                            )
                            .hint("write to a new output directory"));
                        }
                    }
                }

                // 3. Absent, empty, or orphan-temp-only -> 100% idempotent fresh start!
                match dir_has_non_lock_entries(&dir) {
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        job.creates_dir = true;
                        return Ok(job);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotADirectory => {
                        if let Some(lock) = job.dir_lock.take() {
                            lock.release_and_remove();
                        }
                        return Err(Failure::usage(
                            "usage.output_not_a_directory",
                            format!(
                                "output '{}' cannot be created: a parent path is not a directory",
                                dir.display()
                            ),
                        ));
                    }
                    Err(e) => {
                        if let Some(lock) = job.dir_lock.take() {
                            lock.release_and_remove();
                        }
                        return Err(Failure::output(format!(
                            "cannot read output directory '{}': {}",
                            dir.display(),
                            e
                        )));
                    }
                    Ok(false) => {
                        if !cli.global.dry_run {
                            remove_stale_temp_parts(&dir);
                        }
                        return Ok(job);
                    }
                    Ok(true) => {
                        if let Some(lock) = job.dir_lock.take() {
                            lock.release_and_remove();
                        }
                        return Err(Failure::usage(
                            "usage.output_not_empty",
                            format!(
                                "output directory '{}' is not empty and has no {} or {}",
                                dir.display(),
                                crate::checkpoint::CHECKPOINT_FILE,
                                crate::checkpoint::MANIFEST_FILE
                            ),
                        )
                        .hint("write to a new directory or remove unrelated files"));
                    }
                }
            }
        }
    } else if let Some(dir) = job.output.dir().map(Path::to_path_buf) {
        let has_existing_dir = dir.is_dir();
        let probed_lock = if !cli.global.dry_run
            && has_existing_dir
            && (dir.join(crate::checkpoint::DIR_LOCK_FILE).exists()
                || std::fs::read_dir(&dir)
                    .ok()
                    .into_iter()
                    .flatten()
                    .flatten()
                    .any(|e| e.file_name().to_str().is_some_and(is_s3tl_temp_file)))
        {
            Some(acquire_dir_lock(&dir)?)
        } else {
            None
        };
        match check_fresh_dir(&dir) {
            Ok(creates_dir) => {
                if !cli.global.dry_run && probed_lock.is_some() {
                    remove_stale_temp_parts(&dir);
                }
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
#[path = "job_tests.rs"]
mod tests;
