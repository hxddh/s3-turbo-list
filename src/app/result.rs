//! The result contract: one JSON document per invocation (`s3tl.result/2`),
//! shared with `_manifest.json`, exit codes, and structured error prescriptions.

use crate::checkpoint::CheckpointIdentity;
use crate::core::{DiffCounts, PrefixMetric};
use crate::error as e;
use serde::Serialize;

pub const RESULT_SCHEMA: &str = "s3tl.result/2";

/// Process exit codes; each is a class an automated caller can branch on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitCode {
    Success = 0,
    /// A bug: please report it.
    Internal = 1,
    /// The command line is wrong; rerunning it unchanged fails again.
    Usage = 2,
    /// Credentials, bucket, region or endpoint are wrong; fix the setup.
    Setup = 3,
    /// Network, throttling or a server fault; rerunning may succeed.
    Retryable = 4,
    /// Writing the output failed (disk full, closed pipe, permissions, conflict).
    Output = 5,
    /// Interrupted (Ctrl-C / SIGTERM); `--resume` continues the run.
    Interrupted = 130,
}

impl ExitCode {
    pub fn code(self) -> i32 {
        self as i32
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Success,
    Interrupted,
    Failed,
    /// A `--dry-run` plan.
    Planned,
}

/// Structured machine-actionable error description.
#[derive(Debug, Clone, Serialize)]
pub struct ErrorInfo {
    /// Stable, dotted identifier, e.g. `auth.expired_token`.
    pub code: &'static str,
    pub message: String,
    /// Whether rerunning the same command unchanged may succeed.
    pub retryable: bool,
    /// Execution phase where the failure happened: `auth`, `endpoint`, `source`, or `sink`.
    pub stage: &'static str,
    /// Suggested delay in milliseconds before retrying (`null` when not retryable).
    pub retry_after_ms: Option<u64>,
    /// Machine-readable next step: `retry`, `resume`, `fix_auth`, `fix_endpoint`,
    /// `fix_args`, `inspect_sink`, or `abort`.
    pub recovery_action: &'static str,
    /// Human-readable guidance, when there is something specific to say.
    pub hint: Option<String>,
}

fn default_error_stage(code: &str) -> &'static str {
    if code.starts_with("auth.") {
        "auth"
    } else if code.starts_with("output.")
        || code.starts_with("usage.output_")
        || matches!(
            code,
            "usage.no_checkpoint" | "usage.checkpoint_mismatch" | "usage.checkpoint_unreadable"
        )
    {
        "sink"
    } else if code.starts_with("endpoint.")
        || code.starts_with("compat.")
        || code.starts_with("config.")
        || code.starts_with("usage.")
    {
        "endpoint"
    } else {
        "source"
    }
}

fn default_recovery_action(exit: ExitCode, code: &str) -> &'static str {
    if code.starts_with("auth.") {
        "fix_auth"
    } else if code.starts_with("endpoint.")
        || code.starts_with("compat.")
        || code.starts_with("config.")
    {
        "fix_endpoint"
    } else if code.starts_with("output.")
        || matches!(
            code,
            "usage.output_not_empty"
                | "usage.output_locked"
                | "usage.checkpoint_unreadable"
                | "usage.checkpoint_mismatch"
        )
    {
        "inspect_sink"
    } else if code.starts_with("usage.") {
        "fix_args"
    } else if exit == ExitCode::Interrupted {
        "resume"
    } else if exit == ExitCode::Retryable {
        "retry"
    } else {
        "abort"
    }
}

fn default_retry_after_ms(exit: ExitCode, code: &str) -> Option<u64> {
    if code == "net.throttled" {
        Some(2_000)
    } else if exit == ExitCode::Retryable {
        Some(1_000)
    } else {
        None
    }
}

/// A failure together with its exit class.
#[derive(Debug, Clone)]
pub struct Failure {
    pub exit: ExitCode,
    pub error: ErrorInfo,
}

impl Failure {
    pub fn new(exit: ExitCode, code: &'static str, message: impl Into<String>) -> Self {
        let raw_message = message.into();
        let message = crate::redact::redact_sensitive_text(&raw_message);
        Self {
            exit,
            error: ErrorInfo {
                code,
                message,
                retryable: matches!(exit, ExitCode::Retryable | ExitCode::Interrupted),
                stage: default_error_stage(code),
                retry_after_ms: default_retry_after_ms(exit, code),
                recovery_action: default_recovery_action(exit, code),
                hint: None,
            },
        }
    }

    pub fn usage(code: &'static str, message: impl Into<String>) -> Self {
        Self::new(ExitCode::Usage, code, message)
    }

    pub fn setup(code: &'static str, message: impl Into<String>) -> Self {
        Self::new(ExitCode::Setup, code, message)
    }

    pub fn output(message: impl Into<String>) -> Self {
        Self::new(ExitCode::Output, "output.write_failed", message)
    }

    pub fn output_conflict(message: impl Into<String>) -> Self {
        Self::new(ExitCode::Output, "output.conflict", message)
            .stage("sink")
            .recovery_action("inspect_sink")
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ExitCode::Internal, "internal.error", message)
    }

    pub fn hint(mut self, hint: impl Into<String>) -> Self {
        self.error.hint = Some(hint.into());
        self
    }

    pub fn stage(mut self, stage: &'static str) -> Self {
        self.error.stage = stage;
        self
    }

    pub fn recovery_action(mut self, action: &'static str) -> Self {
        self.error.recovery_action = action;
        self
    }

    /// Exhaustive mapping from typed [`e::ErrorKind`] to exit code, stable
    /// JSON error code, stage, recovery action, and operator hint.
    pub fn from_error_kind(kind: e::ErrorKind, message: impl Into<String>) -> Self {
        use e::ErrorKind;
        let message = message.into();
        let detected_region = matches!(
            kind,
            ErrorKind::PermanentRedirect | ErrorKind::AuthHeaderMalformed
        )
        .then(|| extract_detected_bucket_region(&message))
        .flatten();
        let (exit, code, hint): (ExitCode, &'static str, Option<&str>) = match kind {
            ErrorKind::MissingCredentials => (
                ExitCode::Setup,
                "auth.missing_credentials",
                Some(
                    "configure AWS credentials: AWS_PROFILE, AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY, an instance role, or pass --no-sign-request for public buckets",
                ),
            ),
            ErrorKind::ExpiredToken => (
                ExitCode::Setup,
                "auth.expired_token",
                Some("refresh the session credentials (e.g. `aws sso login`)"),
            ),
            ErrorKind::InvalidAccessKey => (
                ExitCode::Setup,
                "auth.invalid_access_key",
                Some(
                    "the access key does not exist on this endpoint; check the credentials and --endpoint-url",
                ),
            ),
            ErrorKind::AccessDenied => (
                ExitCode::Setup,
                "auth.access_denied",
                Some(
                    "the credentials need s3:ListBucket on the bucket (and s3:GetObject for diff --compare checksum)",
                ),
            ),
            ErrorKind::CredentialsProvider => (
                ExitCode::Setup,
                "auth.credentials_error",
                Some(
                    "the credential provider failed; check AWS_PROFILE, SSO login, STS role, or credential_process",
                ),
            ),
            ErrorKind::SignatureDoesNotMatch => (
                ExitCode::Setup,
                "auth.signature_mismatch",
                Some("check the secret key, --region and --path-style"),
            ),
            ErrorKind::PermanentRedirect | ErrorKind::AuthHeaderMalformed => (
                ExitCode::Setup,
                "config.wrong_region",
                Some("omit --region to detect the bucket's region, or pass the right one"),
            ),
            ErrorKind::MissingRegion => (
                ExitCode::Setup,
                "config.missing_region",
                Some("pass --region or set AWS_REGION"),
            ),
            ErrorKind::NoSuchBucket => (
                ExitCode::Setup,
                "config.no_such_bucket",
                Some("check the bucket name and --endpoint-url"),
            ),
            ErrorKind::InconsistentListing => (
                ExitCode::Setup,
                "endpoint.inconsistent_listing",
                Some(
                    "the endpoint broke the ListObjectsV2 ordering contract; run `s3tl check` against it",
                ),
            ),
            ErrorKind::PaginationBroken => (
                ExitCode::Setup,
                "compat.pagination_broken",
                Some(
                    "the endpoint reported truncated pages without advancing pagination; run `s3tl check` against it",
                ),
            ),
            ErrorKind::EndpointUnreachable => (
                ExitCode::Setup,
                "endpoint.unreachable",
                Some(
                    "check --endpoint-url, DNS and any proxy (HTTPS_PROXY); `s3tl check s3://BUCKET` tests the connection",
                ),
            ),
            ErrorKind::TlsError => (
                ExitCode::Setup,
                "endpoint.tls_error",
                Some(
                    "TLS handshake or certificate verification failed; check --endpoint-url, AWS_CA_BUNDLE / profile ca_bundle, or system CA roots",
                ),
            ),
            ErrorKind::NotImplemented => (
                ExitCode::Setup,
                "endpoint.unsupported",
                Some(
                    "the endpoint does not implement this request (e.g. ListObjectVersions for --versions); `s3tl check` shows what it supports",
                ),
            ),
            ErrorKind::MalformedResponse => (
                ExitCode::Setup,
                "endpoint.malformed_response",
                Some(
                    "the endpoint returned malformed XML or invalid field values; run `s3tl check` against it",
                ),
            ),
            ErrorKind::BadRequest => (
                ExitCode::Setup,
                "endpoint.bad_request",
                Some(
                    "the endpoint rejected the request; check bucket name, credentials, --region, --path-style, --max-keys and --endpoint-url",
                ),
            ),
            ErrorKind::ClockSkew => (
                ExitCode::Setup,
                "config.clock_skew",
                Some("this machine's clock is too far from the endpoint's: synchronize it (NTP)"),
            ),
            ErrorKind::SlowDown | ErrorKind::TooManyRequests => (
                ExitCode::Retryable,
                "net.throttled",
                Some("the endpoint is rate limiting; retry later or lower -c"),
            ),
            ErrorKind::ClientConnectionTimeout | ErrorKind::StreamTimeout => (
                ExitCode::Retryable,
                "net.timeout",
                Some("retry later; `s3tl check s3://BUCKET` measures the endpoint"),
            ),
            ErrorKind::InternalError | ErrorKind::ServiceUnavailable => (
                ExitCode::Retryable,
                "net.unavailable",
                Some("the endpoint reported a server error; retry later"),
            ),
            ErrorKind::ClientGeneric | ErrorKind::CredentialsTransient | ErrorKind::Unknown => (
                ExitCode::Retryable,
                "net.error",
                Some("retry later; `s3tl check s3://BUCKET` diagnoses the connection"),
            ),
        };
        let failure = Self::new(exit, code, message);
        if let Some(region) = detected_region {
            failure.hint(format!(
                "bucket is in region '{region}'; pass --region {region}, or omit --region to auto-detect"
            ))
        } else {
            match hint {
                Some(h) => failure.hint(h),
                None => failure,
            }
        }
    }

    pub fn interrupted(message: impl Into<String>) -> Self {
        Self::new(ExitCode::Interrupted, "interrupted", message)
    }
}

fn extract_detected_bucket_region(message: &str) -> Option<String> {
    let rest = message.split("(bucket region: ").nth(1)?;
    let candidate = rest
        .split([';', ')'])
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    crate::s3::endpoint::validate_region(candidate)
        .ok()
        .map(|()| candidate.to_string())
}

/// One side of a list or diff.
#[derive(Debug, Clone, Serialize)]
pub struct Side {
    pub url: String,
    pub bucket: String,
    pub prefix: String,
    /// The signing region (`null` in a plan until detected).
    pub region: Option<String>,
    /// The endpoint, credentials redacted (`null`: AWS S3).
    pub endpoint_url: Option<String>,
    pub path_style: bool,
    /// `list`: its `--delimiter` (`""` for a recursive listing); `null` for `diff` and `check`.
    pub delimiter: Option<String>,
}

/// Self-describing output schema column descriptor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SchemaColumn {
    pub name: &'static str,
    #[serde(rename = "type")]
    pub col_type: &'static str,
    pub nullable: bool,
}

/// Return the self-describing column schema for a `list` / `list --versions` / `diff` dataset.
pub fn output_schema_for(is_diff: bool, versions: bool) -> Vec<SchemaColumn> {
    if is_diff {
        vec![
            SchemaColumn {
                name: "key",
                col_type: "string",
                nullable: false,
            },
            SchemaColumn {
                name: "status",
                col_type: "string",
                nullable: false,
            },
            SchemaColumn {
                name: "left_size",
                col_type: "uint64",
                nullable: true,
            },
            SchemaColumn {
                name: "left_last_modified",
                col_type: "timestamp_ms_utc",
                nullable: true,
            },
            SchemaColumn {
                name: "left_etag_md5",
                col_type: "fixed_binary(16)",
                nullable: true,
            },
            SchemaColumn {
                name: "left_etag_parts",
                col_type: "uint16",
                nullable: true,
            },
            SchemaColumn {
                name: "left_etag_other",
                col_type: "string",
                nullable: true,
            },
            SchemaColumn {
                name: "right_size",
                col_type: "uint64",
                nullable: true,
            },
            SchemaColumn {
                name: "right_last_modified",
                col_type: "timestamp_ms_utc",
                nullable: true,
            },
            SchemaColumn {
                name: "right_etag_md5",
                col_type: "fixed_binary(16)",
                nullable: true,
            },
            SchemaColumn {
                name: "right_etag_parts",
                col_type: "uint16",
                nullable: true,
            },
            SchemaColumn {
                name: "right_etag_other",
                col_type: "string",
                nullable: true,
            },
        ]
    } else if versions {
        vec![
            SchemaColumn {
                name: "key",
                col_type: "string",
                nullable: false,
            },
            SchemaColumn {
                name: "size",
                col_type: "uint64",
                nullable: false,
            },
            SchemaColumn {
                name: "last_modified",
                col_type: "timestamp_ms_utc",
                nullable: true,
            },
            SchemaColumn {
                name: "etag_md5",
                col_type: "fixed_binary(16)",
                nullable: true,
            },
            SchemaColumn {
                name: "etag_parts",
                col_type: "uint16",
                nullable: false,
            },
            SchemaColumn {
                name: "etag_other",
                col_type: "string",
                nullable: true,
            },
            SchemaColumn {
                name: "storage_class",
                col_type: "string",
                nullable: true,
            },
            SchemaColumn {
                name: "version_id",
                col_type: "string",
                nullable: true,
            },
            SchemaColumn {
                name: "is_latest",
                col_type: "boolean",
                nullable: false,
            },
            SchemaColumn {
                name: "is_delete_marker",
                col_type: "boolean",
                nullable: false,
            },
        ]
    } else {
        vec![
            SchemaColumn {
                name: "key",
                col_type: "string",
                nullable: false,
            },
            SchemaColumn {
                name: "size",
                col_type: "uint64",
                nullable: false,
            },
            SchemaColumn {
                name: "last_modified",
                col_type: "timestamp_ms_utc",
                nullable: true,
            },
            SchemaColumn {
                name: "etag_md5",
                col_type: "fixed_binary(16)",
                nullable: true,
            },
            SchemaColumn {
                name: "etag_parts",
                col_type: "uint16",
                nullable: false,
            },
            SchemaColumn {
                name: "etag_other",
                col_type: "string",
                nullable: true,
            },
            SchemaColumn {
                name: "storage_class",
                col_type: "string",
                nullable: true,
            },
        ]
    }
}

/// Return the self-describing JSON-line schema for streaming NDJSON (`-o -`) output.
/// Matches the exact keys emitted by `data_map::ndjson::render_text_row_at`.
pub fn output_schema_for_ndjson(versions: bool) -> Vec<SchemaColumn> {
    let mut cols = vec![
        SchemaColumn {
            name: "key",
            col_type: "string",
            nullable: false,
        },
        SchemaColumn {
            name: "size",
            col_type: "uint64",
            nullable: false,
        },
        SchemaColumn {
            name: "last_modified",
            col_type: "rfc3339_utc",
            nullable: true,
        },
        SchemaColumn {
            name: "etag",
            col_type: "string",
            nullable: true,
        },
        SchemaColumn {
            name: "storage_class",
            col_type: "string",
            nullable: true,
        },
    ];
    if versions {
        cols.push(SchemaColumn {
            name: "version_id",
            col_type: "string",
            nullable: true,
        });
        cols.push(SchemaColumn {
            name: "is_latest",
            col_type: "boolean",
            nullable: false,
        });
        cols.push(SchemaColumn {
            name: "is_delete_marker",
            col_type: "boolean",
            nullable: false,
        });
    }
    cols
}

#[derive(Debug, Clone, Serialize)]
pub struct FileInfo {
    pub path: String,
    pub rows: usize,
    pub bytes: u64,
    pub min_key: Option<String>,
    pub max_key: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct OutputInfo {
    /// `parquet`, `ndjson` or `none`.
    pub format: &'static str,
    /// The dataset directory / S3 prefix (`parquet`), `-` (`ndjson`), or `null`.
    pub path: Option<String>,
    /// Glob pattern matching all committed Parquet part files (`null` when not Parquet).
    pub glob: Option<String>,
    /// Committed part files of the dataset, including earlier resumed runs'.
    pub files: Vec<FileInfo>,
    /// Total rows committed across the dataset.
    pub rows: usize,
    /// Self-describing output schema (`null` when `format == "none"`).
    pub schema: Option<Vec<SchemaColumn>>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Stats {
    /// Objects listed (a diff: distinct keys compared).
    pub objects: usize,
    /// Folder rows of a `--delimiter` listing.
    pub folders: usize,
    /// Total size of the objects (a diff: of the differing keys).
    pub bytes: u64,
    pub elapsed_secs: f64,
    /// Requests the endpoint rejected for rate.
    pub throttled: usize,
    /// Requests that timed out (and were retried).
    pub timeouts: usize,
    pub top_prefixes: Vec<PrefixMetric>,
    /// Listing requests sent (pages, retries included).
    pub requests: u64,
    /// Partitioning probes sent (startup discovery and runtime splits).
    pub probes: u64,
    /// Hedged duplicate requests sent for slow responses.
    pub hedged: u64,
    /// `diff --compare checksum`: HeadObject and one-key verification requests.
    pub head_requests: u64,
    /// Segments listed: startup partitions and runtime split children.
    pub segments: usize,
    /// Time-weighted average active request slots.
    pub avg_concurrency: f64,
    /// Most request slots in use at once.
    pub peak_concurrency: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct ResumeInfo {
    /// This run continued an earlier checkpoint.
    pub resumed: bool,
    /// The checkpoint left for `--resume` (`null`: nothing left to resume).
    pub checkpoint: Option<String>,
    /// Key ranges the checkpoint leaves to list.
    pub remaining_ranges: usize,
}

/// The result document (`s3tl.result/2`), also written verbatim as `_manifest.json`.
#[derive(Debug, Clone, Serialize)]
pub struct RunResult {
    pub schema: &'static str,
    pub version: &'static str,
    pub command: &'static str,
    pub ok: bool,
    pub status: Status,
    pub exit_code: i32,
    pub error: Option<ErrorInfo>,
    pub source: Option<Side>,
    pub target: Option<Side>,
    /// `list`: whether `--versions` was enabled (`null` for `diff`/`check`).
    pub versions: Option<bool>,
    /// `diff`: the `--compare` mode (`etag`, `size`, or `checksum`; `null` for `list`/`check`).
    pub compare: Option<String>,
    /// Resume lifecycle state: `"fresh"`, `"resumed"`, `"already_completed"`, or `null`.
    pub resume_state: Option<&'static str>,
    /// Ready-to-run command with `--resume` when an interrupted/partial checkpoint exists.
    pub resume_command: Option<String>,
    pub output: Option<OutputInfo>,
    pub stats: Option<Stats>,
    pub diff: Option<DiffCounts>,
    pub resume: Option<ResumeInfo>,
    /// `--dry-run`: how the run would proceed.
    pub plan: Option<serde_json::Value>,
    /// `check`: its findings.
    pub check: Option<serde_json::Value>,
    pub warnings: Vec<String>,
    /// Internal manifest-only run identifier (`null`/omitted on stdout/stderr JSON).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_tag: Option<String>,
    /// Internal manifest-only exact fingerprint (`null`/omitted on stdout/stderr JSON).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity: Option<CheckpointIdentity>,
}

impl RunResult {
    pub fn new(command: &'static str) -> Self {
        Self {
            schema: RESULT_SCHEMA,
            version: env!("CARGO_PKG_VERSION"),
            command,
            ok: true,
            status: Status::Success,
            exit_code: ExitCode::Success.code(),
            error: None,
            source: None,
            target: None,
            versions: None,
            compare: None,
            resume_state: None,
            resume_command: None,
            output: None,
            stats: None,
            diff: None,
            resume: None,
            plan: None,
            check: None,
            warnings: Vec::new(),
            run_tag: None,
            identity: None,
        }
    }

    /// Mark the result failed with `failure`.
    pub fn fail(&mut self, failure: Failure) {
        self.ok = false;
        self.status = if failure.exit == ExitCode::Interrupted {
            Status::Interrupted
        } else {
            Status::Failed
        };
        self.exit_code = failure.exit.code();
        self.error = Some(failure.error);
    }

    /// Append a diagnostic warning when partitioning probes exceed data listing requests
    /// (gated by a minimum absolute threshold so tiny 1–3 page buckets with a handful of
    /// startup sizing probes do not emit false-positive warnings).
    pub fn check_probe_overhead_warning(&mut self) {
        const MIN_PROBE_WARNING_THRESHOLD: u64 = 10;
        if self.ok
            && let Some(ref st) = self.stats
            && st.requests > 0
            && st.probes > MIN_PROBE_WARNING_THRESHOLD
            && st.probes > st.requests
        {
            let msg = format!(
                "partitioning probes ({}) exceeded data listing requests ({})",
                st.probes, st.requests
            );
            if !self.warnings.iter().any(|w| w == &msg) {
                self.warnings.push(msg);
            }
        }
    }

    /// Build a manifest copy (`_manifest.json`) carrying exact `run_tag` & `identity`
    /// for 100% deterministic idempotent `--resume` (`already_completed` vs `mismatch`).
    pub fn to_manifest_json(&self, run_tag: String, identity: CheckpointIdentity) -> String {
        let mut copy = self.clone();
        copy.run_tag = Some(run_tag);
        copy.identity = Some(identity);
        copy.to_json()
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string_pretty(self).unwrap_or_else(|e| {
            format!(
                "{{\"schema\":\"{}\",\"ok\":false,\"exit_code\":1,\"error\":{{\"code\":\"internal.error\",\"message\":\"result serialization failed: {}\",\"retryable\":false,\"stage\":\"sink\",\"retry_after_ms\":null,\"recovery_action\":\"abort\",\"hint\":null}}}}",
                RESULT_SCHEMA, e
            )
        })
    }
}

#[cfg(test)]
#[path = "result_tests.rs"]
mod tests;
