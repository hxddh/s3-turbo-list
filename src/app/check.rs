//! `s3tl check [S3_URL]`: what a run would use — credentials, region,
//! endpoint, proxy — and, given an S3 URL, a few probe requests against it.

use super::Outcome;
use super::cli::{Cli, Command, S3Url};
use super::result::{ExitCode, Failure, RunResult};
use crate::config::EngineConfig;
use serde_json::json;

/// The URL a request for `bucket` goes to, as resolved by our S3 endpoint table.
fn request_url(
    bucket: Option<&str>,
    region: &str,
    endpoint: Option<&str>,
    path_style: bool,
) -> Option<String> {
    crate::s3::resolve_request_url(bucket, region, endpoint, path_style).ok()
}

/// The proxy our direct HTTP client routes `url` through: built from
/// `HTTP(S)_PROXY` / `ALL_PROXY` / `NO_PROXY`. Only scheme, host and port are
/// returned, never credentials.
fn proxy_for(url: &str) -> Option<String> {
    crate::s3::S3Transport::proxy_display_for_url(url)
}

fn offline_dry_creds() -> serde_json::Value {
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
}

fn build_report_skeleton(
    url: Option<&S3Url>,
    side: &super::job::SideSpec,
    credentials: serde_json::Value,
    region: &str,
) -> (Option<String>, serde_json::Value) {
    let bucket = url.map(|u| u.bucket.as_str());
    let target_url = request_url(bucket, region, side.endpoint.as_deref(), side.path_style);
    let proxy = target_url.as_deref().and_then(proxy_for);
    (
        target_url.clone(),
        json!({
            "credentials": credentials,
            "region": region,
            "endpoint_url": side.endpoint.as_deref().map(crate::redact::redact_url),
            "path_style": side.path_style,
            "request_url": target_url.as_deref().map(crate::redact::redact_url),
            "proxy": proxy,
            "probe": null,
        }),
    )
}

fn fail_invalid_side(
    mut result: RunResult,
    url: Option<&S3Url>,
    cli: &Cli,
    failure: Failure,
) -> Outcome {
    let fallback_region = cli
        .global
        .region
        .clone()
        .or_else(crate::s3::resolve_local_region_blocking);
    let fallback_endpoint = cli
        .global
        .endpoint_url
        .clone()
        .or_else(super::job::default_endpoint_url_from_env)
        .as_deref()
        .map(crate::redact::redact_url);
    if let Some(u) = url {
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
    let early_creds = if cli.global.dry_run {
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
    result.fail(failure);
    Outcome::plain(result)
}

async fn resolve_check_credentials(
    shared: &crate::s3::S3Shared,
    timeout_secs: u64,
) -> (serde_json::Value, Option<Failure>) {
    match tokio::time::timeout(
        std::time::Duration::from_secs(timeout_secs.max(1)),
        shared.credentials.get(),
    )
    .await
    {
        Ok(Ok(creds)) => (
            json!({
                "found": true,
                "expires_at": creds.expiry.map(crate::time_util::format_rfc3339_utc),
            }),
            None,
        ),
        Ok(Err(crate::s3::credentials::CredsError::Missing(m))) => (
            json!({"found": false, "error": m}),
            Some(Failure::from_error_kind(
                crate::error::ErrorKind::MissingCredentials,
                crate::error::MISSING_CREDENTIALS_MESSAGE,
            )),
        ),
        Ok(Err(crate::s3::credentials::CredsError::Transient(m))) => (
            json!({"found": false, "error": m}),
            Some(Failure::from_error_kind(
                crate::error::ErrorKind::CredentialsTransient,
                format!("credential provider failed transiently: {m}"),
            )),
        ),
        Ok(Err(crate::s3::credentials::CredsError::Provider(m))) => (
            json!({"found": false, "error": m}),
            Some(Failure::from_error_kind(
                crate::error::ErrorKind::CredentialsProvider,
                format!("credential provider failed: {m}"),
            )),
        ),
        Err(_) => (
            json!({"found": false, "error": "timed out resolving credentials"}),
            Some(Failure::from_error_kind(
                crate::error::ErrorKind::ClientConnectionTimeout,
                "timed out resolving credentials",
            )),
        ),
    }
}

fn classify_probe_failure(probe: &crate::compat_probe::CompatProbeReport) -> Option<Failure> {
    let list_errors: Vec<&crate::compat_probe::ProbeTestResult> = probe
        .tests
        .iter()
        .filter(|t| t.status == "error" && t.test.starts_with("ListObjectsV2"))
        .collect();
    let any_listing_failed = !list_errors.is_empty();
    let start_after_broken = probe.capabilities.start_after.status == "broken";
    if probe.overall_status != "incompatible" && !any_listing_failed {
        if start_after_broken {
            let detail = probe
                .capabilities
                .start_after
                .detail
                .clone()
                .unwrap_or_else(|| "endpoint violated start-after ordering contract".to_string());
            return Some(
                Failure::setup("compat.start_after_broken", detail).hint(
                    "Endpoint ignored or misordered start-after; range-based parallel listing is unsafe on this endpoint",
                ),
            );
        }
        return None;
    }
    let primary_errors: Vec<&crate::compat_probe::ProbeTestResult> = if any_listing_failed {
        list_errors
    } else {
        probe.tests.iter().filter(|t| t.status == "error").collect()
    };
    let pagination_broken = primary_errors
        .iter()
        .copied()
        .find(|t| t.is_pagination_broken());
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
    let primary_are_setup =
        if primary_errors.len() == probe.tests.iter().filter(|t| t.status == "error").count() {
            probe.failures_are_setup_errors()
        } else {
            !primary_errors.is_empty()
                && primary_errors.iter().all(|t| {
                    t.is_pagination_broken()
                        || t.classified_error_kind()
                            .is_some_and(crate::error::ErrorKind::is_setup_error)
                })
        };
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
            Failure::from_error_kind(crate::error::ErrorKind::EndpointUnreachable, message),
            failed,
        )
    } else if primary_are_setup {
        let picked = primary_errors
            .iter()
            .copied()
            .find_map(|t| t.classified_error_kind().map(|k| (t, k)));
        let (chosen, kind) = match picked {
            Some((t, k)) => (Some(t), k),
            None => (failed, crate::error::ErrorKind::AccessDenied),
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
        let picked = primary_errors
            .iter()
            .copied()
            .find_map(|t| {
                t.classified_error_kind()
                    .filter(|k| !k.is_setup_error())
                    .map(|k| (t, k))
            })
            .or_else(|| {
                primary_errors
                    .iter()
                    .copied()
                    .find(|t| {
                        !t.classified_error_kind()
                            .is_some_and(crate::error::ErrorKind::is_setup_error)
                    })
                    .map(|t| (t, crate::error::ErrorKind::Unknown))
            });
        let (chosen, kind) = match picked {
            Some((t, k)) => (Some(t), k),
            None => (failed, crate::error::ErrorKind::Unknown),
        };
        let msg = chosen
            .and_then(|t| t.error_message.clone())
            .unwrap_or(message);
        (Failure::from_error_kind(kind, msg), chosen)
    };
    let failure = match (
        failure.error.hint.is_none(),
        chosen_test.and_then(|t| t.recommendation.clone()),
    ) {
        (true, Some(advice)) => failure.hint(advice),
        _ => failure,
    };
    Some(failure)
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
    let dry_run = cli.global.dry_run;
    let no_sign_request = cli.global.no_sign_request;
    let mut side = match super::job::side_for_check(url.clone(), cli) {
        Ok(side) => side,
        Err(f) => return fail_invalid_side(result, url.as_ref(), cli, f),
    };
    let env_region = || -> String {
        side.region.clone().unwrap_or_else(|| {
            crate::s3::resolve_local_region_blocking().unwrap_or_else(|| "us-east-1".to_string())
        })
    };
    let dry_creds_json = || {
        if no_sign_request {
            json!({"found": null, "skipped": "no_sign_request"})
        } else {
            offline_dry_creds()
        }
    };

    // Validate `--trace` before network I/O and even on `--dry-run`, matching `list` and `diff`.
    if let Some(path) = cli.global.trace.as_deref()
        && let Err(failure) = super::job::check_trace_path(path)
    {
        let region = env_region();
        if url.is_some() {
            result.source = Some(side.describe(Some(&region)));
        }
        let early_creds = if dry_run || no_sign_request {
            dry_creds_json()
        } else {
            json!({"found": false})
        };
        let (_, report) = build_report_skeleton(url.as_ref(), &side, early_creds, &region);
        result.check = Some(report);
        return fail(result, failure);
    }

    if dry_run {
        let region = env_region();
        let (_, report) = build_report_skeleton(url.as_ref(), &side, dry_creds_json(), &region);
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
            let (_, report) =
                build_report_skeleton(url.as_ref(), &side, json!({"found": false}), &region);
            result.check = Some(report);
            return fail(result, Failure::internal(format!("tokio runtime: {}", e)));
        }
    };
    let last_creds = std::sync::Mutex::new(if no_sign_request {
        json!({"found": null, "skipped": "no_sign_request"})
    } else {
        json!({"found": false})
    });
    let last_region = std::sync::Mutex::new(env_region());
    let report = rt.block_on(async {
        let check_fut = async {
            let sdk_region_hint = if side.endpoint.is_none() {
                side.region.as_deref()
            } else {
                None
            };
            let shared = crate::tasks_s3::S3TaskContext::try_load_s3_shared(
                &cfg.s3,
                sdk_region_hint,
                no_sign_request,
            )
            .await
            .map_err(|e| Failure::from_error_kind(crate::error::ErrorKind::TlsError, e))?;
            let (credentials, creds_failure, can_probe) = if no_sign_request {
                (
                    json!({"found": null, "skipped": "no_sign_request"}),
                    None,
                    true,
                )
            } else {
                let cred_timeout = cfg
                    .s3
                    .operation_timeout_secs
                    .max(crate::s3::credentials::CREDENTIAL_RESOLVE_TIMEOUT_SECS);
                let (c, f) = resolve_check_credentials(&shared, cred_timeout).await;
                let ok = c["found"].as_bool().unwrap_or(false);
                (c, f, ok)
            };
            *last_creds.lock().unwrap_or_else(|e| e.into_inner()) = credentials.clone();
            let fallback_region = side.region.clone().unwrap_or_else(|| {
                shared
                    .default_region
                    .clone()
                    .unwrap_or_else(|| "us-east-1".to_string())
            });
            *last_region.lock().unwrap_or_else(|e| e.into_inner()) = fallback_region.clone();
            let region = match &url {
                Some(_) if can_probe => {
                    super::run::resolve_region(&shared, &side, cfg.s3.operation_timeout_secs, None)
                        .await
                }
                _ => Ok(fallback_region.clone()),
            }?;
            *last_region.lock().unwrap_or_else(|e| e.into_inner()) = region.clone();
            if url.is_some() && can_probe {
                super::run::probe_custom_endpoint_path_style(
                    &shared,
                    &mut side,
                    &region,
                    cfg.s3.operation_timeout_secs,
                    None,
                )
                .await?;
            }
            let (target_url, mut report) =
                build_report_skeleton(url.as_ref(), &side, credentials, &region);
            let mut probe_failure = (!can_probe).then(|| {
                creds_failure.unwrap_or_else(|| {
                    Failure::from_error_kind(
                        crate::error::ErrorKind::MissingCredentials,
                        crate::error::MISSING_CREDENTIALS_MESSAGE,
                    )
                })
            });
            if let (Some(u), true) = (&url, can_probe) {
                let client = crate::tasks_s3::build_s3_client(
                    &shared,
                    &u.bucket,
                    Some(&region),
                    side.endpoint.as_deref(),
                    side.path_style,
                );
                let writer: Box<dyn crate::trace::S3TraceWriter> =
                    match crate::trace::trace_writer_for_target(cli.global.trace.as_deref()) {
                        Ok(Some(w)) => w,
                        Ok(None) => Box::new(NoTrace),
                        Err(e) => return Err(Failure::output(e)),
                    };
                let endpoint = side
                    .endpoint
                    .clone()
                    .or_else(|| target_url.clone())
                    .unwrap_or_default();
                let target = crate::compat_probe::ProbeTarget {
                    endpoint_url: &endpoint,
                    region: &region,
                    bucket: &u.bucket,
                    prefix: &u.prefix,
                    addressing_style: if side.path_style { "path" } else { "virtual" },
                    timeout: std::time::Duration::from_secs(cfg.s3.operation_timeout_secs.max(1)),
                };
                let probe = crate::compat_probe::run_compat_probe_with_timeout(
                    &client,
                    &target,
                    writer.as_ref(),
                )
                .await;
                probe_failure = classify_probe_failure(&probe);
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
            let (_, report) = build_report_skeleton(url.as_ref(), &side, creds, &region);
            result.check = Some(report);
            result.fail(failure);
        }
    }
    Outcome::plain(result)
}

struct NoTrace;

impl crate::trace::S3TraceWriter for NoTrace {
    fn write_event(&self, _event: crate::trace::S3CompatEvent) {}
}
