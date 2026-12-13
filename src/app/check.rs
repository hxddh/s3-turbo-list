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
    let dry_run = cli.global.dry_run;
    let offline_dry_creds = || {
        let has_env_creds = std::env::var("AWS_ACCESS_KEY_ID")
            .ok()
            .is_some_and(|v| !v.trim().is_empty())
            && std::env::var("AWS_SECRET_ACCESS_KEY")
                .ok()
                .is_some_and(|v| !v.trim().is_empty());
        if has_env_creds {
            json!({"found": true, "source": "environment"})
        } else {
            json!({"found": null, "skipped": "dry_run"})
        }
    };
    let side = match super::job::side_for_check(url.clone(), cli) {
        Ok(side) => side,
        Err(f) => {
            let fallback_region = cli.global.region.clone().or_else(|| {
                std::env::var("AWS_REGION")
                    .ok()
                    .filter(|v| !v.trim().is_empty())
                    .or_else(|| {
                        std::env::var("AWS_DEFAULT_REGION")
                            .ok()
                            .filter(|v| !v.trim().is_empty())
                    })
                    .map(|v| v.trim().to_string())
            });
            let fallback_endpoint = cli
                .global
                .endpoint_url
                .clone()
                .or_else(|| {
                    std::env::var("AWS_ENDPOINT_URL_S3")
                        .ok()
                        .filter(|v| !v.trim().is_empty())
                        .or_else(|| {
                            std::env::var("AWS_ENDPOINT_URL")
                                .ok()
                                .filter(|v| !v.trim().is_empty())
                        })
                })
                .as_deref()
                .map(s3tl::redact::redact_url);
            if let Some(u) = url.as_ref() {
                result.source = Some(super::result::Side {
                    url: u.url(),
                    bucket: u.bucket.clone(),
                    prefix: u.prefix.clone(),
                    region: fallback_region.clone(),
                    endpoint_url: fallback_endpoint.clone(),
                    path_style: cli.global.path_style,
                    delimiter: None,
                });
            }
            let early_creds = if dry_run {
                offline_dry_creds()
            } else {
                json!({"found": false})
            };
            result.check = Some(json!({
                "credentials": early_creds,
                "region": fallback_region,
                "endpoint_url": fallback_endpoint,
                "path_style": cli.global.path_style,
                "request_url": null,
                "proxy": null,
                "probe": null,
            }));
            return fail(result, f);
        }
    };
    let env_region = || -> String {
        side.region.clone().unwrap_or_else(|| {
            std::env::var("AWS_REGION")
                .ok()
                .filter(|v| !v.trim().is_empty())
                .or_else(|| {
                    std::env::var("AWS_DEFAULT_REGION")
                        .ok()
                        .filter(|v| !v.trim().is_empty())
                })
                .map(|v| v.trim().to_string())
                .filter(|v| s3tl::s3::endpoint::validate_region(v).is_ok())
                .unwrap_or_else(|| "us-east-1".to_string())
        })
    };
    let build_report_skeleton = |credentials: serde_json::Value, region: &str| {
        let bucket = url.as_ref().map(|u| u.bucket.as_str());
        let target_url = request_url(bucket, region, side.endpoint.as_deref(), side.path_style);
        let proxy = target_url.as_deref().and_then(proxy_for);
        (
            target_url.clone(),
            json!({
                "credentials": credentials,
                "region": region,
                "endpoint_url": side.endpoint.as_deref().map(s3tl::redact::redact_url),
                "path_style": side.path_style,
                "request_url": target_url.as_deref().map(s3tl::redact::redact_url),
                "proxy": proxy,
                "probe": null,
            }),
        )
    };
    // Validate `--trace` before network I/O and even on `--dry-run`, matching
    // `list` and `diff`.
    if let Some(path) = cli.global.trace.as_deref()
        && let Err(failure) = super::job::check_trace_path(path)
    {
        let region = env_region();
        if url.is_some() {
            result.source = Some(side.describe(Some(&region)));
        }
        let early_creds = if dry_run {
            offline_dry_creds()
        } else {
            json!({"found": false})
        };
        let (_, report) = build_report_skeleton(early_creds, &region);
        result.check = Some(report);
        return fail(result, failure);
    }

    if dry_run {
        let region = env_region();
        // Strictly offline: inspect static env credentials without invoking the
        // AWS SDK provider chain (no IMDS / ECS / SSO / STS network I/O).
        let (_, report) = build_report_skeleton(offline_dry_creds(), &region);
        if url.is_some() {
            result.source = Some(side.describe(Some(&region)));
        }
        result.check = Some(report);
        result.status = super::result::Status::Planned;
        return Outcome::plain(result);
    }

    let cfg = EngineConfig::from_env();
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            let region = env_region();
            if url.is_some() {
                result.source = Some(side.describe(Some(&region)));
            }
            let (_, report) = build_report_skeleton(json!({"found": false}), &region);
            result.check = Some(report);
            return fail(result, Failure::internal(format!("tokio runtime: {}", e)));
        }
    };
    let last_creds = std::sync::Mutex::new(json!({"found": false}));
    let last_region = std::sync::Mutex::new(env_region());
    let report = rt.block_on(async {
        let check_fut = async {
            let sdk_region_hint = if side.endpoint.is_none() {
                side.region.as_deref()
            } else {
                None
            };
            let shared =
                core::S3TaskContext::load_s3_shared_with_region(&cfg.s3, sdk_region_hint).await;
            let (credentials, creds_failure) = match tokio::time::timeout(
                std::time::Duration::from_secs(cfg.s3.operation_timeout_secs.max(1)),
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
                Ok(Err(s3tl::s3::credentials::CredsError::Transient(m))) => (
                    json!({"found": false, "error": m}),
                    Some(Failure::from_error_kind(
                        s3tl::error::ErrorKind::CredentialsTransient,
                        format!("credential provider failed transiently: {m}"),
                    )),
                ),
                Ok(Err(s3tl::s3::credentials::CredsError::Provider(m))) => (
                    json!({"found": false, "error": m}),
                    Some(Failure::from_error_kind(
                        s3tl::error::ErrorKind::CredentialsProvider,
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
            *last_creds.lock().unwrap_or_else(|e| e.into_inner()) = credentials.clone();
            let fallback_region = side.region.clone().unwrap_or_else(|| {
                shared
                    .default_region
                    .clone()
                    .unwrap_or_else(|| "us-east-1".to_string())
            });
            *last_region.lock().unwrap_or_else(|e| e.into_inner()) = fallback_region.clone();
            let found = credentials["found"].as_bool().unwrap_or(false);
            let region = match &url {
                Some(_) if found => {
                    super::run::resolve_region(&shared, &side, cfg.s3.operation_timeout_secs, None)
                        .await
                }
                _ => Ok(fallback_region.clone()),
            };
            let region = match region {
                Ok(r) => {
                    *last_region.lock().unwrap_or_else(|e| e.into_inner()) = r.clone();
                    r
                }
                Err(f) => return Err(f),
            };
            let (target_url, mut report) = build_report_skeleton(credentials, &region);
            let mut probe_failure = None;
            // Nothing lists without credentials: `check` fails then, with or
            // without a URL (it used to pass, and `check && list` then failed).
            if !found {
                probe_failure = creds_failure.or_else(|| {
                    Some(Failure::from_error_kind(
                        s3tl::error::ErrorKind::MissingCredentials,
                        s3tl::error::MISSING_CREDENTIALS_MESSAGE,
                    ))
                });
            }
            if let (Some(u), true) = (&url, found) {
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
                        Err(e) => return Err(Failure::output(e)),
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
                let list_errors: Vec<&s3tl::compat_probe::ProbeTestResult> = probe
                    .tests
                    .iter()
                    .filter(|t| t.status == "error" && t.test.starts_with("ListObjectsV2"))
                    .collect();
                let any_listing_failed = !list_errors.is_empty();
                if probe.overall_status == "incompatible" || any_listing_failed {
                    // Prefer failing ListObjectsV2 tests over HeadBucket so a
                    // restricted-IAM HeadBucket 403 does not mask a real
                    // ListObjectsV2 429/503/timeout.
                    let primary_errors: Vec<&s3tl::compat_probe::ProbeTestResult> =
                        if any_listing_failed {
                            list_errors
                        } else {
                            probe.tests.iter().filter(|t| t.status == "error").collect()
                        };
                    let pagination_broken = primary_errors.iter().copied().find(|t| {
                        matches!(
                            t.diagnostic_code.as_deref(),
                            Some("pagination_token_missing" | "max_keys_ignored")
                        )
                    });
                    let failed = pagination_broken
                        .or_else(|| {
                            primary_errors
                                .iter()
                                .copied()
                                .find(|t| t.s3_error_code.is_some() && t.error_message.is_some())
                        })
                        .or_else(|| {
                            primary_errors
                                .iter()
                                .copied()
                                .find(|t| t.error_message.is_some())
                        });
                    let message = failed
                        .and_then(|t| t.error_message.clone())
                        .unwrap_or_else(|| "every probe request failed".to_string());
                    let unreachable = !primary_errors.is_empty()
                        && primary_errors
                            .iter()
                            .all(|t| t.diagnostic_code.as_deref() == Some("endpoint_unreachable"));
                    let classify_probe_test = |t: &s3tl::compat_probe::ProbeTestResult| {
                        use s3tl::error::ErrorKind;
                        if let Some(code) = t.s3_error_code.as_deref() {
                            let k = ErrorKind::from_service_response(
                                Some(code),
                                t.http_status.unwrap_or(0),
                            );
                            if k != ErrorKind::Unknown {
                                return Some(k);
                            }
                        }
                        match t.diagnostic_code.as_deref() {
                            Some("credentials_missing") => Some(ErrorKind::MissingCredentials),
                            Some("credentials_provider") => Some(ErrorKind::CredentialsProvider),
                            Some("credentials_transient") => Some(ErrorKind::CredentialsTransient),
                            Some("proxy_config" | "endpoint_unreachable") => {
                                Some(ErrorKind::EndpointUnreachable)
                            }
                            Some("tls_error") => Some(ErrorKind::TlsError),
                            Some("operation_not_supported") => Some(ErrorKind::NotImplemented),
                            Some("bad_request") => Some(ErrorKind::BadRequest),
                            Some("timeout") => Some(ErrorKind::ClientConnectionTimeout),
                            Some("throttled") => Some(ErrorKind::TooManyRequests),
                            Some("server_error") => Some(ErrorKind::InternalError),
                            _ => t
                                .http_status
                                .map(|s| ErrorKind::from_service_response(None, s))
                                .filter(|k| *k != ErrorKind::Unknown),
                        }
                    };
                    let primary_are_setup = !primary_errors.is_empty()
                        && primary_errors.iter().all(|t| {
                            matches!(
                                t.diagnostic_code.as_deref(),
                                Some(
                                    "credentials_missing"
                                        | "credentials_provider"
                                        | "proxy_config"
                                        | "tls_error"
                                )
                            ) || classify_probe_test(t)
                                .is_some_and(s3tl::error::ErrorKind::is_setup_error)
                        });
                    let (failure, chosen_test) = if let Some(t) = pagination_broken {
                        (
                            Failure::setup(
                                "compat.pagination_broken",
                                t.error_message
                                    .clone()
                                    .unwrap_or_else(|| "endpoint pagination is broken".to_string()),
                            ),
                            Some(t),
                        )
                    } else if unreachable {
                        (
                            Failure::from_error_kind(
                                s3tl::error::ErrorKind::EndpointUnreachable,
                                message,
                            ),
                            failed,
                        )
                    } else if primary_are_setup {
                        let picked = primary_errors
                            .iter()
                            .copied()
                            .find_map(|t| classify_probe_test(t).map(|k| (t, k)));
                        let (chosen, kind) = match picked {
                            Some((t, k)) => (Some(t), k),
                            None => (failed, s3tl::error::ErrorKind::AccessDenied),
                        };
                        let msg = chosen
                            .and_then(|t| t.error_message.clone())
                            .unwrap_or(message);
                        let f = Failure::from_error_kind(kind, msg.clone());
                        let f = if f.exit == ExitCode::Setup {
                            f
                        } else {
                            Failure::setup("auth.access_denied", msg)
                        };
                        (f, chosen)
                    } else {
                        let picked = primary_errors.iter().copied().find_map(|t| {
                            classify_probe_test(t)
                                .filter(|k| !k.is_setup_error())
                                .map(|k| (t, k))
                        });
                        let (chosen, kind) = match picked {
                            Some((t, k)) => (Some(t), k),
                            None => (failed, s3tl::error::ErrorKind::Unknown),
                        };
                        let msg = chosen
                            .and_then(|t| t.error_message.clone())
                            .unwrap_or(message);
                        (Failure::from_error_kind(kind, msg), chosen)
                    };
                    // The probe's own advice when the code has none.
                    let failure = match (
                        failure.error.hint.is_none(),
                        chosen_test.and_then(|t| t.recommendation.clone()),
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
                Err(Failure::new(ExitCode::Interrupted, "interrupted", "interrupted"))
            }
        }
    });
    match report {
        Ok((report, failure)) => {
            if url.is_some() {
                result.source = Some(side.describe(report["region"].as_str()));
            }
            result.check = Some(report);
            if let Some(f) = failure {
                result.fail(f);
            }
        }
        Err(failure) => {
            let creds = last_creds.lock().unwrap_or_else(|e| e.into_inner()).clone();
            let region = last_region
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if url.is_some() {
                result.source = Some(side.describe(Some(&region)));
            }
            let (_, report) = build_report_skeleton(creds, &region);
            result.check = Some(report);
            result.fail(failure);
        }
    }
    Outcome::plain(result)
}

struct NoTrace;

impl s3tl::trace::S3TraceWriter for NoTrace {
    fn write_event(&self, _event: s3tl::trace::S3CompatEvent) {}
}
