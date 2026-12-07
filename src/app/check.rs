//! `s3tl check [S3_URL]`: what a run would use — credentials, region,
//! endpoint, proxy — and, given an S3 URL, a few probe requests against it.

use super::Outcome;
use super::cli::{Cli, Command, S3Url};
use super::result::{ExitCode, Failure, RunResult};
use s3tl::config::EngineConfig;
use s3tl::core;
use serde_json::json;

/// The URL a request for `bucket` goes to, as resolved by our S3 endpoint table.
fn request_url(
    bucket: Option<&str>,
    region: &str,
    endpoint: Option<&str>,
    path_style: bool,
) -> Option<String> {
    s3tl::s3::resolve_request_url(bucket, region, endpoint, path_style)
}

/// The proxy our direct HTTP client routes `url` through: built from
/// `HTTP(S)_PROXY` / `ALL_PROXY` / `NO_PROXY`. Only scheme, host and port are
/// returned, never credentials.
fn proxy_for(url: &str) -> Option<String> {
    s3tl::s3::S3Transport::proxy_display_for_url(url)
}

pub fn run(cli: &Cli) -> Outcome {
    let mut result = RunResult::new("check");
    let source = match &cli.cmd {
        Command::Check { source } => source.clone(),
        _ => unreachable!("check::run is called for check"),
    };
    let fail = |mut result: RunResult, failure: Failure| {
        result.fail(failure);
        Outcome::plain(result)
    };
    let url = match source.as_deref().map(S3Url::parse).transpose() {
        Ok(url) => url,
        Err(m) => {
            return fail(
                result,
                Failure::usage("usage.invalid_url", m)
                    .hint("pass s3://BUCKET or s3://BUCKET/PREFIX/"),
            );
        }
    };
    // Reuse the job rules for endpoint and path style.
    let side = match super::job::side_for_check(url.clone(), cli) {
        Ok(side) => side,
        Err(f) => return fail(result, f),
    };
    // Validate `--trace` before network I/O and even on `--dry-run`, matching
    // `list` and `diff`.
    if let Some(path) = cli.global.trace.as_deref()
        && let Err(failure) = super::job::check_trace_path(path)
    {
        return fail(result, failure);
    }

    let cfg = EngineConfig::from_env();
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => return fail(result, Failure::internal(format!("tokio runtime: {}", e))),
    };
    let dry_run = cli.global.dry_run;
    let report = rt.block_on(async {
        let check_fut = async {
            let shared = core::S3TaskContext::load_s3_shared(&cfg.s3).await;
            let (credentials, creds_failure) = match tokio::time::timeout(
                std::time::Duration::from_secs(5),
                shared.credentials.get(),
            )
            .await
            {
                Ok(Ok(creds)) => (
                    json!({
                        "found": true,
                        "expires_at": creds.expiry.map(|t| chrono::DateTime::<chrono::Utc>::from(t).to_rfc3339()),
                    }),
                    None,
                ),
                Ok(Err(s3tl::s3::credentials::CredsError::Missing(m))) => (
                    json!({"found": false, "error": m}),
                    Some(Failure::from_error_kind(
                        s3tl::error::ErrorKind::MissingCredentials,
                        s3tl::error::MISSING_CREDENTIALS_MESSAGE,
                    )),
                ),
                Ok(Err(s3tl::s3::credentials::CredsError::Provider(m))) => (
                    json!({"found": false, "error": m}),
                    Some(Failure::from_error_kind(
                        s3tl::error::ErrorKind::AccessDenied,
                        format!("credential provider failed: {m}"),
                    )),
                ),
                Err(_) => (
                    json!({"found": false, "error": "timed out resolving credentials"}),
                    Some(Failure::from_error_kind(
                        s3tl::error::ErrorKind::ClientConnectionTimeout,
                        "timed out resolving credentials",
                    )),
                ),
            };
            let found = credentials["found"].as_bool().unwrap_or(false);
            let region = match (&url, dry_run) {
                (Some(_), false) if found => {
                    super::run::resolve_region(&shared, &side, cfg.s3.operation_timeout_secs, None)
                        .await
                }
                _ => Ok(side.region.clone().unwrap_or_else(|| {
                    shared
                        .default_region
                        .clone()
                        .unwrap_or_else(|| "us-east-1".to_string())
                })),
            };
            let region = match region {
                Ok(r) => r,
                Err(f) => return Err((f, credentials)),
            };
            let bucket = url.as_ref().map(|u| u.bucket.as_str());
            let target_url = request_url(bucket, &region, side.endpoint.as_deref(), side.path_style);
            let proxy = target_url.as_deref().and_then(proxy_for);
            let mut report = json!({
                "credentials": credentials,
                "region": region,
                "endpoint_url": side.endpoint.as_deref().map(s3tl::redact::redact_url),
                "path_style": side.path_style,
                "request_url": target_url.as_deref().map(s3tl::redact::redact_url),
                "proxy": proxy,
                "probe": null,
            });
            let mut probe_failure = None;
            // Nothing lists without credentials: `check` fails then, with or
            // without a URL (it used to pass, and `check && list` then failed).
            if !found && !dry_run {
                probe_failure = creds_failure.or_else(|| {
                    Some(Failure::from_error_kind(
                        s3tl::error::ErrorKind::MissingCredentials,
                        s3tl::error::MISSING_CREDENTIALS_MESSAGE,
                    ))
                });
            }
            if let (Some(u), false, true) = (&url, dry_run, found) {
                let client = core::build_s3_client(
                    &shared,
                    &u.bucket,
                    Some(&region),
                    side.endpoint.as_deref(),
                    side.path_style,
                );
                let writer: Box<dyn s3tl::trace::S3TraceWriter> =
                    match s3tl::trace::trace_writer_for_target(cli.global.trace.as_deref()) {
                        Ok(Some(w)) => w,
                        Ok(None) => Box::new(NoTrace),
                        Err(e) => return Err((Failure::output(e), report["credentials"].clone())),
                    };
                let endpoint = side
                    .endpoint
                    .clone()
                    .or_else(|| target_url.clone())
                    .unwrap_or_default();
                let probe = s3tl::compat_probe::run_compat_probe_with_timeout(
                    &client,
                    &endpoint,
                    &region,
                    &u.bucket,
                    &u.prefix,
                    side.path_style,
                    writer.as_ref(),
                    std::time::Duration::from_secs(cfg.s3.operation_timeout_secs.max(1)),
                )
                .await;
                // s3tl requires working ListObjectsV2 (including delimiter and
                // pagination); any ListObjectsV2 test failing fails `check`
                // even when HeadBucket succeeded (`overall_status == "partial"`).
                let any_listing_failed = probe
                    .tests
                    .iter()
                    .filter(|t| t.test.starts_with("ListObjectsV2"))
                    .any(|t| t.status == "error");
                if probe.overall_status == "incompatible" || any_listing_failed {
                    let pagination_broken = probe.tests.iter().find(|t| {
                        t.status == "error"
                            && t.diagnostic_code.as_deref() == Some("pagination_token_missing")
                    });
                    let failed = pagination_broken
                        .or_else(|| {
                            probe.tests.iter().find(|t| {
                                t.status == "error"
                                    && t.s3_error_code.is_some()
                                    && t.error_message.is_some()
                            })
                        })
                        .or_else(|| {
                            probe
                                .tests
                                .iter()
                                .find(|t| t.status == "error" && t.error_message.is_some())
                        });
                    let message = failed
                        .and_then(|t| t.error_message.clone())
                        .unwrap_or_else(|| "every probe request failed".to_string());
                    let unreachable = probe
                        .tests
                        .iter()
                        .filter(|t| t.status == "error")
                        .all(|t| t.diagnostic_code.as_deref() == Some("endpoint_unreachable"));
                    let failure = if let Some(t) = pagination_broken {
                        Failure::setup(
                            "compat.pagination_broken",
                            t.error_message
                                .clone()
                                .unwrap_or_else(|| "endpoint pagination is broken".to_string()),
                        )
                    } else if unreachable {
                        Failure::from_error_kind(
                            s3tl::error::ErrorKind::EndpointUnreachable,
                            message,
                        )
                    } else if probe.failures_are_setup_errors() {
                        let kind = probe
                            .tests
                            .iter()
                            .filter(|t| t.status == "error")
                            .find_map(|t| {
                                t.s3_error_code.as_deref().map(|code| {
                                    s3tl::error::ErrorKind::from_service_response(
                                        Some(code),
                                        t.http_status.unwrap_or(0),
                                    )
                                })
                            })
                            .or_else(|| {
                                probe
                                    .tests
                                    .iter()
                                    .filter(|t| t.status == "error")
                                    .find_map(|t| match t.diagnostic_code.as_deref() {
                                        Some("credentials_missing") => {
                                            Some(s3tl::error::ErrorKind::MissingCredentials)
                                        }
                                        Some("proxy_config") => {
                                            Some(s3tl::error::ErrorKind::EndpointUnreachable)
                                        }
                                        _ => t.http_status.map(|status| {
                                            s3tl::error::ErrorKind::from_service_response(
                                                None, status,
                                            )
                                        }),
                                    })
                            })
                            .unwrap_or(s3tl::error::ErrorKind::AccessDenied);
                        let f = Failure::from_error_kind(kind, message.clone());
                        if f.exit == ExitCode::Setup {
                            f
                        } else {
                            Failure::setup("auth.access_denied", message)
                        }
                    } else {
                        Failure::new(ExitCode::Retryable, "net.error", message)
                    };
                    // The probe's own advice when the code has none.
                    let failure = match (
                        failure.error.hint.is_none(),
                        failed.and_then(|t| t.recommendation.clone()),
                    ) {
                        (true, Some(advice)) => failure.hint(advice),
                        _ => failure,
                    };
                    probe_failure = Some(failure);
                }
                report["probe"] = serde_json::to_value(&probe).unwrap_or_default();
            }
            Ok((report, probe_failure))
        };

        tokio::select! {
            res = check_fut => res,
            _ = super::run::wait_for_interrupt() => {
                Err((
                    Failure::new(ExitCode::Interrupted, "interrupted", "interrupted"),
                    json!({"found": false}),
                ))
            }
        }
    });
    match report {
        Ok((report, failure)) => {
            if url.is_some() {
                result.source = Some(side.describe(report["region"].as_str()));
            }
            result.check = Some(report);
            if dry_run {
                result.status = super::result::Status::Planned;
            }
            if let Some(f) = failure {
                result.fail(f);
            }
        }
        Err((failure, credentials)) => {
            result.check = Some(json!({"credentials": credentials}));
            result.fail(failure);
        }
    }
    Outcome::plain(result)
}

struct NoTrace;

impl s3tl::trace::S3TraceWriter for NoTrace {
    fn write_event(&self, _event: s3tl::trace::S3CompatEvent) {}
}
