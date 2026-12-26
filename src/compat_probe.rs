use crate::s3::{
    HeadBucketResponse, ListObjectsV2Request, ListObjectsV2Response, ListVersionsRequest,
    ListVersionsResponse, S3Client, S3Error,
};
use crate::trace::{S3CompatEvent, S3TraceWriter};
use serde::Serialize;
use std::time::Instant;

#[derive(Debug, Serialize)]
pub struct CompatProbeReport {
    pub endpoint_url: String,
    pub region: String,
    pub bucket: String,
    pub addressing_style: String,
    pub tests: Vec<ProbeTestResult>,
    /// Additive capability signals (`start-after` ordering & `ListObjectVersions`)
    /// that inform operators and agents without breaking `overall_status` for
    /// read-only IAM policies that omit `s3:ListBucketVersions`.
    pub capabilities: ProbeCapabilities,
    /// `compatible`, `partial` or `incompatible`.
    pub overall_status: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ProbeCapabilities {
    /// Whether `ListObjectsV2` with `start-after=<first_key>` returned only
    /// keys strictly greater than `start-after` (required for range-based
    /// parallel listing).
    pub start_after: CapabilityCheck,
    /// Whether `ListObjectVersions` succeeded (required for `list --versions`).
    pub versions: CapabilityCheck,
}

#[derive(Debug, Clone, Serialize)]
pub struct CapabilityCheck {
    /// `supported`, `unsupported`, `broken`, or `skipped`.
    pub status: String,
    pub latency_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub s3_error_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

impl CompatProbeReport {
    /// Whether every failed test failed on a setup problem — the bucket, the
    /// credentials, or the endpoint/region — rather than on transport or the
    /// endpoint's behaviour.  Drives the exit code of an incompatible probe.
    pub fn failures_are_setup_errors(&self) -> bool {
        let mut errors = self.tests.iter().filter(|t| t.status == "error").peekable();
        errors.peek().is_some()
            && errors.all(|t| {
                t.is_pagination_broken()
                    || t.classified_error_kind()
                        .is_some_and(crate::error::ErrorKind::is_setup_error)
            })
    }

    fn overall_status_for(results: &[ProbeTestResult]) -> &'static str {
        let error_count = results.iter().filter(|r| r.status == "error").count();
        if error_count == 0 {
            "compatible"
        } else if error_count < results.len() {
            "partial"
        } else {
            "incompatible"
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ProbeTestResult {
    pub test: String,
    pub status: String,
    pub latency_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub s3_error_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub diagnostic_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recommendation: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id_2: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_truncated: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_count: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contents_count: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_continuation_token_present: Option<bool>,
    /// Canonical typed classification from [`crate::s3::S3Error::classify`],
    /// kept out of JSON so `check` never reverse-parses `diagnostic_code`.
    #[serde(skip)]
    pub classified_kind: Option<crate::error::ErrorKind>,
}

impl ProbeTestResult {
    /// Whether this test failed due to broken S3 pagination semantics.
    pub fn is_pagination_broken(&self) -> bool {
        matches!(
            self.diagnostic_code.as_deref(),
            Some("pagination_token_missing" | "max_keys_ignored")
        )
    }

    /// Canonical [`crate::error::ErrorKind`] for a failed probe test.
    pub fn classified_error_kind(&self) -> Option<crate::error::ErrorKind> {
        use crate::error::ErrorKind;
        if let Some(kind) = self.classified_kind {
            return Some(kind);
        }
        if self.s3_error_code.is_some() || self.http_status.is_some() {
            let k = ErrorKind::from_service_response(
                self.s3_error_code.as_deref(),
                self.http_status.unwrap_or(0),
            );
            if k != ErrorKind::Unknown {
                return Some(k);
            }
        }
        match self.diagnostic_code.as_deref() {
            Some("credentials_missing") => Some(ErrorKind::MissingCredentials),
            Some("credentials_provider") => Some(ErrorKind::CredentialsProvider),
            Some("credentials_transient") => Some(ErrorKind::CredentialsTransient),
            Some("proxy_config" | "endpoint_unreachable") => Some(ErrorKind::EndpointUnreachable),
            Some("tls_error") => Some(ErrorKind::TlsError),
            Some("operation_not_supported") => Some(ErrorKind::NotImplemented),
            Some("bad_request") => Some(ErrorKind::BadRequest),
            Some("timeout") => Some(ErrorKind::ClientConnectionTimeout),
            Some("throttled") => Some(ErrorKind::TooManyRequests),
            Some("server_error") => Some(ErrorKind::InternalError),
            Some("transport_failure" | "invalid_response") => Some(ErrorKind::ClientGeneric),
            _ => None,
        }
    }
}

/// What every probe request is sent to, as recorded in its trace event.
struct ProbeTarget<'a> {
    endpoint_url: &'a str,
    region: &'a str,
    bucket: &'a str,
    prefix: &'a str,
    addressing_style: &'a str,
    timeout: std::time::Duration,
}

/// Probe an endpoint with HeadBucket, one-key ListObjectsV2, delimiter listing,
/// two-page pagination, `start-after` ordering, and `ListObjectVersions`.
/// Every request is traced to `trace_writer`.
#[allow(clippy::too_many_arguments)]
pub async fn run_compat_probe_with_timeout(
    client: &S3Client,
    endpoint_url: &str,
    region: &str,
    bucket: &str,
    prefix: &str,
    path_style: bool,
    trace_writer: &dyn S3TraceWriter,
    timeout: std::time::Duration,
) -> CompatProbeReport {
    let addressing_style = if path_style { "path" } else { "virtual" };
    let target = ProbeTarget {
        endpoint_url,
        region,
        bucket,
        prefix,
        addressing_style,
        timeout,
    };

    // All five initial probes are independent: run them concurrently (1 RTT
    // instead of 5), then follow pagination page 2 and start-after ordering
    // concurrently in RTT 2 (2 RTTs total).
    let head_fut = timed_s3_call_annotated(
        || async { client.head_bucket().await },
        "HeadBucket",
        &target,
        trace_writer,
        None,
        annotate_head_event,
    );
    let max1_fut = timed_s3_call_annotated(
        || async {
            client
                .list_objects_v2(&ListObjectsV2Request {
                    prefix,
                    max_keys: Some(1),
                    want_trace_headers: true,
                    ..Default::default()
                })
                .await
        },
        "ListObjectsV2 (max-keys=1)",
        &target,
        trace_writer,
        None,
        annotate_list_event,
    );
    let delim_fut = timed_s3_call_annotated(
        || async {
            client
                .list_objects_v2(&ListObjectsV2Request {
                    prefix,
                    delimiter: Some("/"),
                    max_keys: Some(1),
                    want_trace_headers: true,
                    ..Default::default()
                })
                .await
        },
        "ListObjectsV2 with delimiter",
        &target,
        trace_writer,
        None,
        annotate_list_event,
    );
    let page1_fut = timed_s3_call_annotated(
        || async {
            client
                .list_objects_v2(&ListObjectsV2Request {
                    prefix,
                    max_keys: Some(3),
                    want_trace_headers: true,
                    ..Default::default()
                })
                .await
        },
        "ListObjectsV2 pagination check",
        &target,
        trace_writer,
        None,
        annotate_list_event,
    );
    let is_s3_express = client.is_s3_express();
    let versions_fut = async {
        if is_s3_express {
            None
        } else {
            Some(
                timed_s3_call_annotated(
                    || async {
                        client
                            .list_object_versions(&ListVersionsRequest {
                                prefix,
                                max_keys: Some(1),
                                want_trace_headers: true,
                                ..Default::default()
                            })
                            .await
                    },
                    "ListObjectVersions (max-keys=1)",
                    &target,
                    trace_writer,
                    None,
                    annotate_versions_event,
                )
                .await,
            )
        }
    };

    let (
        (head_res, head_evt),
        (max1_res, max1_evt),
        (delim_res, delim_evt),
        (p1_res, p1_evt),
        ver_opt,
    ) = tokio::join!(head_fut, max1_fut, delim_fut, page1_fut, versions_fut);

    let first_key = max1_res
        .as_ref()
        .ok()
        .and_then(|resp| resp.page.objects.first_key())
        .map(str::to_string);
    let max1_ok = max1_res.is_ok();

    let (pagination, start_after) = tokio::join!(
        pagination_probe_result(client, &target, trace_writer, p1_res, &p1_evt),
        async {
            if is_s3_express {
                CapabilityCheck {
                    status: "unsupported".to_string(),
                    latency_ms: 0,
                    http_status: None,
                    s3_error_code: None,
                    detail: Some(
                        "S3 Express directory buckets do not support start-after range splitting"
                            .to_string(),
                    ),
                }
            } else {
                start_after_capability(client, &target, trace_writer, max1_ok, first_key.as_deref())
                    .await
            }
        }
    );
    let versions = match ver_opt {
        Some((ver_res, ver_evt)) => versions_capability(ver_res, &ver_evt),
        None => CapabilityCheck {
            status: "unsupported".to_string(),
            latency_ms: 0,
            http_status: None,
            s3_error_code: None,
            detail: Some(
                "S3 Express directory buckets do not support ListObjectVersions".to_string(),
            ),
        },
    };

    let results = vec![
        probe_result_from("HeadBucket", head_res, head_evt),
        probe_result_from("ListObjectsV2 (max-keys=1)", max1_res, max1_evt),
        probe_result_from("ListObjectsV2 with delimiter", delim_res, delim_evt),
        pagination,
    ];

    let overall = CompatProbeReport::overall_status_for(&results);
    CompatProbeReport {
        endpoint_url: crate::redact::redact_url(endpoint_url),
        region: region.to_string(),
        bucket: bucket.to_string(),
        addressing_style: addressing_style.to_string(),
        tests: results,
        capabilities: ProbeCapabilities {
            start_after,
            versions,
        },
        overall_status: overall.to_string(),
    }
}

fn annotate_head_event(resp: &HeadBucketResponse, evt: &mut S3CompatEvent) {
    evt.http_status = resp.status;
    evt.request_id = resp.request_id.clone();
    evt.request_id_2 = resp.request_id_2.clone();
}

fn annotate_list_event(resp: &ListObjectsV2Response, evt: &mut S3CompatEvent) {
    let key_count = resp.page.key_count.unwrap_or(0);
    let is_truncated = resp.page.is_truncated;
    let content_count = resp.page.objects.len() as i32;
    let next_token = resp.page.next_continuation_token.clone();
    evt.http_status = resp.status;
    evt.request_id = resp.request_id.clone();
    evt.request_id_2 = resp.request_id_2.clone();
    evt.key_count = Some(key_count);
    evt.contents_count = Some(content_count);
    evt.is_truncated = is_truncated;
    evt.next_continuation_token = next_token.clone();
    evt.next_continuation_token_present = Some(next_token.is_some());
}

fn annotate_versions_event(resp: &ListVersionsResponse, evt: &mut S3CompatEvent) {
    let total = (resp.page.versions.len() + resp.page.markers.len()) as i32;
    evt.http_status = resp.status;
    evt.request_id = resp.request_id.clone();
    evt.request_id_2 = resp.request_id_2.clone();
    evt.contents_count = Some(total);
    evt.is_truncated = resp.page.is_truncated;
}

fn versions_capability(
    res: Result<ListVersionsResponse, ProbeCallError>,
    evt: &S3CompatEvent,
) -> CapabilityCheck {
    match res {
        Ok(_) => CapabilityCheck {
            status: "supported".to_string(),
            latency_ms: evt.latency_ms,
            http_status: http_status_option(evt.http_status).or(Some(200)),
            s3_error_code: None,
            detail: None,
        },
        Err(e) => CapabilityCheck {
            status: "unsupported".to_string(),
            latency_ms: evt.latency_ms,
            http_status: http_status_option(evt.http_status),
            s3_error_code: evt.s3_error_code.clone(),
            detail: Some(e.concise()),
        },
    }
}

async fn start_after_capability(
    client: &S3Client,
    target: &ProbeTarget<'_>,
    trace_writer: &dyn S3TraceWriter,
    max1_ok: bool,
    first_key: Option<&str>,
) -> CapabilityCheck {
    if !max1_ok {
        return CapabilityCheck {
            status: "skipped".to_string(),
            latency_ms: 0,
            http_status: None,
            s3_error_code: None,
            detail: Some("initial ListObjectsV2 failed".to_string()),
        };
    }
    let Some(first_key) = first_key else {
        return CapabilityCheck {
            status: "skipped".to_string(),
            latency_ms: 0,
            http_status: None,
            s3_error_code: None,
            detail: Some("empty prefix; no key available to test start-after".to_string()),
        };
    };

    let (res, evt) = timed_s3_call_annotated(
        || async {
            client
                .list_objects_v2(&ListObjectsV2Request {
                    prefix: target.prefix,
                    start_after: Some(first_key),
                    max_keys: Some(1),
                    want_trace_headers: true,
                    ..Default::default()
                })
                .await
        },
        "ListObjectsV2 start-after check",
        target,
        trace_writer,
        None,
        annotate_list_event,
    )
    .await;

    match res {
        Ok(resp) => {
            if let Some(bad) = (0..resp.page.objects.len())
                .map(|i| resp.page.objects.key(i))
                .find(|k| *k <= first_key)
            {
                CapabilityCheck {
                    status: "broken".to_string(),
                    latency_ms: evt.latency_ms,
                    http_status: http_status_option(evt.http_status).or(Some(200)),
                    s3_error_code: None,
                    detail: Some(format!(
                        "returned key '{}' <= start-after '{}'; endpoint ignored or misordered start-after",
                        bad, first_key
                    )),
                }
            } else {
                CapabilityCheck {
                    status: "supported".to_string(),
                    latency_ms: evt.latency_ms,
                    http_status: http_status_option(evt.http_status).or(Some(200)),
                    s3_error_code: None,
                    detail: None,
                }
            }
        }
        Err(e) => CapabilityCheck {
            status: "unsupported".to_string(),
            latency_ms: evt.latency_ms,
            http_status: http_status_option(evt.http_status),
            s3_error_code: evt.s3_error_code,
            detail: Some(e.concise()),
        },
    }
}

#[derive(Debug)]
enum ProbeCallError {
    S3(S3Error),
    Timeout(std::time::Duration),
}

impl ProbeCallError {
    fn apply_to_event(&self, event: &mut S3CompatEvent) {
        match self {
            Self::S3(S3Error::Service {
                status,
                code,
                message,
                request_id,
                request_id_2,
                ..
            }) => {
                event.http_status = *status;
                event.s3_error_code = code.clone();
                event.s3_error_message = message.clone();
                event.request_id = request_id.clone();
                event.request_id_2 = request_id_2.clone();
            }
            Self::S3(e) => {
                event.s3_error_message = Some(e.to_string());
            }
            Self::Timeout(_) => {
                event.s3_error_code = Some("Timeout".to_string());
                event.s3_error_message = Some(self.concise());
            }
        }
    }

    fn error_kind(&self) -> Option<&'static str> {
        match self {
            Self::S3(S3Error::Service { .. }) => Some("service"),
            Self::S3(S3Error::MissingCredentials(_)) => Some("credentials"),
            Self::S3(S3Error::Credentials(_)) => Some("credentials_provider"),
            Self::S3(S3Error::CredentialsTransient(_)) => Some("credentials_transient"),
            Self::S3(S3Error::ProxyConfig(_)) => Some("proxy_config"),
            Self::S3(S3Error::TlsHostnameMismatch(_)) | Self::S3(S3Error::Tls(_)) => {
                Some("tls_error")
            }
            Self::S3(S3Error::InvalidRequest(_)) => Some("invalid_request"),
            Self::S3(S3Error::UnsupportedResponse(_)) => Some("unsupported_response"),
            Self::S3(S3Error::MalformedResponse(_)) => Some("malformed_response"),
            Self::S3(S3Error::Timeout(_)) | Self::Timeout(_) => Some("timeout"),
            Self::S3(S3Error::DnsNotFound(_)) | Self::S3(S3Error::Connect(_)) => Some("connect"),
            Self::S3(S3Error::Transport(_)) => Some("dispatch"),
            Self::S3(S3Error::XmlParse(_)) => Some("response"),
        }
    }

    fn classified_kind(&self) -> crate::error::ErrorKind {
        match self {
            Self::S3(e) => e.classify(false),
            Self::Timeout(_) => crate::error::ErrorKind::ClientConnectionTimeout,
        }
    }

    fn sanitized_bucket_region(&self) -> Option<&str> {
        let Self::S3(e) = self else {
            return None;
        };
        let raw = e.bucket_region()?.trim();
        (!raw.is_empty() && crate::s3::endpoint::validate_region(raw).is_ok()).then_some(raw)
    }

    fn concise(&self) -> String {
        match self {
            Self::S3(e) => {
                let mut msg = e.to_string();
                if matches!(
                    self.classified_kind(),
                    crate::error::ErrorKind::PermanentRedirect
                        | crate::error::ErrorKind::AuthHeaderMalformed
                ) && let Some(region) = self.sanitized_bucket_region()
                    && !msg.contains(region)
                {
                    msg = format!("{msg} (bucket region: {region}; retry with --region {region})");
                }
                msg
            }
            Self::Timeout(dur) => format!("request timed out after {}s", dur.as_secs()),
        }
    }
}

async fn pagination_probe_result(
    client: &S3Client,
    target: &ProbeTarget<'_>,
    trace_writer: &dyn S3TraceWriter,
    res: Result<ListObjectsV2Response, ProbeCallError>,
    evt: &S3CompatEvent,
) -> ProbeTestResult {
    match &res {
        Ok(resp) => {
            let key_count = resp.page.key_count.unwrap_or(0);
            let is_truncated = resp.page.is_truncated;
            let content_count = resp.page.objects.len() as i32;
            let next_token = resp
                .page
                .next_continuation_token
                .clone()
                .filter(|t| !t.is_empty());
            if !is_truncated && content_count <= 3 {
                ProbeTestResult {
                    test: "ListObjectsV2 pagination check".to_string(),
                    status: "skipped".to_string(),
                    latency_ms: evt.latency_ms,
                    http_status: Some(200),
                    s3_error_code: None,
                    error_message: Some(format!(
                        "insufficient_objects: only {} objects; need > max_keys (3) to test pagination",
                        content_count
                    )),
                    error_kind: None,
                    diagnostic_code: None,
                    recommendation: None,
                    request_id: evt.request_id.clone(),
                    request_id_2: evt.request_id_2.clone(),
                    is_truncated: Some(is_truncated),
                    key_count: Some(key_count),
                    contents_count: Some(content_count),
                    next_continuation_token_present: Some(false),
                    classified_kind: None,
                }
            } else if is_truncated {
                pagination_second_page_result(
                    client,
                    target,
                    trace_writer,
                    evt,
                    key_count,
                    content_count,
                    &resp.page.objects,
                    next_token,
                )
                .await
            } else {
                // `!is_truncated && content_count > 3`: the endpoint ignored `max-keys=3`.
                ProbeTestResult {
                    test: "ListObjectsV2 pagination check".to_string(),
                    status: "error".to_string(),
                    latency_ms: evt.latency_ms,
                    http_status: Some(200),
                    s3_error_code: None,
                    error_message: Some(format!(
                        "Endpoint ignored max-keys=3 and returned {} objects with IsTruncated=false",
                        content_count
                    )),
                    error_kind: Some("pagination".to_string()),
                    diagnostic_code: Some("max_keys_ignored".to_string()),
                    recommendation: Some(
                        "Endpoint did not honor max-keys=3; verify S3 ListObjectsV2 pagination compatibility"
                            .to_string(),
                    ),
                    request_id: evt.request_id.clone(),
                    request_id_2: evt.request_id_2.clone(),
                    is_truncated: Some(false),
                    key_count: Some(key_count),
                    contents_count: Some(content_count),
                    next_continuation_token_present: Some(false),
                    classified_kind: None,
                }
            }
        }
        Err(_) => probe_result_from("ListObjectsV2 pagination check", res, evt.clone()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn pagination_second_page_result(
    client: &S3Client,
    target: &ProbeTarget<'_>,
    trace_writer: &dyn S3TraceWriter,
    evt: &S3CompatEvent,
    key_count: i32,
    content_count: i32,
    page1_objects: &crate::core::ObjectPage,
    next_token: Option<String>,
) -> ProbeTestResult {
    let is_truncated = evt.is_truncated;
    match next_token {
        Some(token) => {
            let (second_res, second_evt) = timed_s3_call_annotated(
                || {
                    let token_for_request = token.clone();
                    async move {
                        client
                            .list_objects_v2(&ListObjectsV2Request {
                                prefix: target.prefix,
                                continuation_token: Some(token_for_request.as_str()),
                                max_keys: Some(3),
                                want_trace_headers: true,
                                ..Default::default()
                            })
                            .await
                    }
                },
                "ListObjectsV2 pagination check (page 2)",
                target,
                trace_writer,
                Some(&token),
                annotate_list_event,
            )
            .await;

            match second_res {
                Ok(second_resp) => {
                    let second_key_count = second_resp.page.key_count.unwrap_or(0);
                    let second_content_count = second_resp.page.objects.len() as i32;
                    let second_token = second_resp
                        .page
                        .next_continuation_token
                        .as_deref()
                        .filter(|t| !t.is_empty());
                    if second_resp.page.is_truncated && second_token.is_none() {
                        return ProbeTestResult {
                            test: "ListObjectsV2 pagination check".to_string(),
                            status: "error".to_string(),
                            latency_ms: evt.latency_ms + second_evt.latency_ms,
                            http_status: Some(200),
                            s3_error_code: None,
                            error_message: Some(
                                "page 2 returned IsTruncated=true without NextContinuationToken"
                                    .to_string(),
                            ),
                            error_kind: Some("response".to_string()),
                            diagnostic_code: Some("pagination_token_missing".to_string()),
                            recommendation: Some(
                                "Endpoint truncated page 2 without returning NextContinuationToken; check S3 ListObjectsV2 pagination compatibility".to_string(),
                            ),
                            request_id: second_evt.request_id.clone(),
                            request_id_2: second_evt.request_id_2.clone(),
                            is_truncated: Some(true),
                            key_count: Some(key_count + second_key_count),
                            contents_count: Some(content_count + second_content_count),
                            next_continuation_token_present: Some(false),
                            classified_kind: None,
                        };
                    }
                    if second_resp.page.is_truncated && second_token == Some(token.as_str()) {
                        return ProbeTestResult {
                            test: "ListObjectsV2 pagination check".to_string(),
                            status: "error".to_string(),
                            latency_ms: evt.latency_ms + second_evt.latency_ms,
                            http_status: Some(200),
                            s3_error_code: None,
                            error_message: Some(
                                "page 2 returned the same NextContinuationToken as page 1: endpoint pagination is looping".to_string(),
                            ),
                            error_kind: Some("response".to_string()),
                            diagnostic_code: Some("pagination_token_missing".to_string()),
                            recommendation: Some(
                                "Endpoint repeated the same NextContinuationToken across pages; check S3 ListObjectsV2 pagination compatibility".to_string(),
                            ),
                            request_id: second_evt.request_id.clone(),
                            request_id_2: second_evt.request_id_2.clone(),
                            is_truncated: Some(true),
                            key_count: Some(key_count + second_key_count),
                            contents_count: Some(content_count + second_content_count),
                            next_continuation_token_present: Some(true),
                            classified_kind: None,
                        };
                    }
                    if client.is_s3_express() {
                        // S3 Express directory buckets do not guarantee lexicographical
                        // key ordering across pages; only reject verbatim repetition of
                        // page 1 (which indicates the continuation-token was ignored).
                        let repeated_page1 = !page1_objects.is_empty()
                            && page1_objects.len() == second_resp.page.objects.len()
                            && (0..page1_objects.len())
                                .all(|i| page1_objects.key(i) == second_resp.page.objects.key(i));
                        if repeated_page1 {
                            return ProbeTestResult {
                                test: "ListObjectsV2 pagination check".to_string(),
                                status: "error".to_string(),
                                latency_ms: evt.latency_ms + second_evt.latency_ms,
                                http_status: Some(200),
                                s3_error_code: None,
                                error_message: Some(
                                    "page 2 repeated page 1 verbatim: endpoint ignored continuation-token"
                                        .to_string(),
                                ),
                                error_kind: Some("response".to_string()),
                                diagnostic_code: Some("pagination_token_missing".to_string()),
                                recommendation: Some(
                                    "Endpoint ignored continuation-token and repeated keys from page 1; check S3 ListObjectsV2 pagination compatibility".to_string(),
                                ),
                                request_id: second_evt.request_id.clone(),
                                request_id_2: second_evt.request_id_2.clone(),
                                is_truncated: Some(is_truncated),
                                key_count: Some(key_count + second_key_count),
                                contents_count: Some(content_count + second_content_count),
                                next_continuation_token_present: Some(true),
                                classified_kind: None,
                            };
                        }
                    } else if let (Some(p1_last), Some(p2_first)) = (
                        page1_objects.last_key(),
                        second_resp.page.objects.first_key(),
                    ) && p2_first <= p1_last
                    {
                        return ProbeTestResult {
                            test: "ListObjectsV2 pagination check".to_string(),
                            status: "error".to_string(),
                            latency_ms: evt.latency_ms + second_evt.latency_ms,
                            http_status: Some(200),
                            s3_error_code: None,
                            error_message: Some(format!(
                                "page 2 did not advance past page 1 ('{}' <= '{}'): endpoint ignored continuation-token",
                                p2_first, p1_last
                            )),
                            error_kind: Some("response".to_string()),
                            diagnostic_code: Some("pagination_token_missing".to_string()),
                            recommendation: Some(
                                "Endpoint ignored continuation-token and repeated keys from page 1; check S3 ListObjectsV2 pagination compatibility".to_string(),
                            ),
                            request_id: second_evt.request_id.clone(),
                            request_id_2: second_evt.request_id_2.clone(),
                            is_truncated: Some(is_truncated),
                            key_count: Some(key_count + second_key_count),
                            contents_count: Some(content_count + second_content_count),
                            next_continuation_token_present: Some(true),
                            classified_kind: None,
                        };
                    }
                    ProbeTestResult {
                        test: "ListObjectsV2 pagination check".to_string(),
                        status: "ok".to_string(),
                        latency_ms: evt.latency_ms + second_evt.latency_ms,
                        http_status: Some(200),
                        s3_error_code: None,
                        error_message: Some(format!(
                            "page_1_keys={}, page_2_keys={}",
                            content_count, second_content_count
                        )),
                        error_kind: None,
                        diagnostic_code: None,
                        recommendation: None,
                        request_id: second_evt.request_id.clone(),
                        request_id_2: second_evt.request_id_2.clone(),
                        is_truncated: Some(is_truncated),
                        key_count: Some(key_count + second_key_count),
                        contents_count: Some(content_count + second_content_count),
                        next_continuation_token_present: Some(true),
                        classified_kind: None,
                    }
                }
                Err(e) => {
                    let http_status = http_status_option(second_evt.http_status);
                    let error_kind = e.error_kind();
                    let classified_kind = e.classified_kind();
                    let (diagnostic_code, recommendation) =
                        diagnostic_for(error_kind, http_status, second_evt.s3_error_code.as_deref());
                    ProbeTestResult {
                        test: "ListObjectsV2 pagination check".to_string(),
                        status: "error".to_string(),
                        latency_ms: evt.latency_ms + second_evt.latency_ms,
                        http_status,
                        s3_error_code: second_evt.s3_error_code,
                        error_message: Some(format!("page 2: {}", e.concise())),
                        error_kind: error_kind.map(str::to_string),
                        diagnostic_code: Some(diagnostic_code.to_string()),
                        recommendation: Some(recommendation.to_string()),
                        request_id: second_evt.request_id,
                        request_id_2: second_evt.request_id_2,
                        is_truncated: Some(is_truncated),
                        key_count: Some(key_count),
                        contents_count: Some(content_count),
                        next_continuation_token_present: Some(true),
                        classified_kind: Some(classified_kind),
                    }
                }
            }
        }
        None => ProbeTestResult {
            test: "ListObjectsV2 pagination check".to_string(),
            status: "error".to_string(),
            latency_ms: evt.latency_ms,
            http_status: Some(200),
            s3_error_code: None,
            error_message: Some(
                "is_truncated=true but next_continuation_token is absent".to_string(),
            ),
            error_kind: Some("pagination".to_string()),
            diagnostic_code: Some("pagination_token_missing".to_string()),
            recommendation: Some(
                "Endpoint returned is_truncated=true without a continuation token; pagination is not safe for full listings"
                    .to_string(),
            ),
            request_id: evt.request_id.clone(),
            request_id_2: evt.request_id_2.clone(),
            is_truncated: Some(is_truncated),
            key_count: Some(key_count),
            contents_count: Some(content_count),
            next_continuation_token_present: Some(false),
            classified_kind: None,
        },
    }
}

async fn timed_s3_call_annotated<F, Fut, T>(
    f: F,
    test_name: &str,
    target: &ProbeTarget<'_>,
    trace_writer: &dyn S3TraceWriter,
    continuation_token: Option<&str>,
    annotate: impl FnOnce(&T, &mut S3CompatEvent),
) -> (Result<T, ProbeCallError>, S3CompatEvent)
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<T, S3Error>>,
{
    let start = Instant::now();
    let result = match tokio::time::timeout(target.timeout, f()).await {
        Ok(Ok(resp)) => Ok(resp),
        Ok(Err(e)) => Err(ProbeCallError::S3(e)),
        Err(_) => Err(ProbeCallError::Timeout(target.timeout)),
    };
    let latency_ms = start.elapsed().as_millis() as u64;

    let mut event =
        S3CompatEvent::new(test_name, target.endpoint_url, target.bucket, target.prefix);
    event.region = Some(target.region.to_string());
    event.addressing_style = target.addressing_style.to_string();
    event.latency_ms = latency_ms;
    event.continuation_token = continuation_token.map(|token| token.to_string());

    match &result {
        Ok(resp) => {
            event.http_status = 200;
            annotate(resp, &mut event);
        }
        Err(e) => {
            let kind = e.classified_kind();
            event.http_status = 0;
            event.retryable = kind.is_retryable();
            event.fatal = !kind.is_retryable();
            e.apply_to_event(&mut event);
        }
    }

    trace_writer.write_event(event.clone());
    (result, event)
}

fn probe_result_from<T>(
    test_name: &str,
    result: Result<T, ProbeCallError>,
    event: S3CompatEvent,
) -> ProbeTestResult {
    match result {
        Ok(_) => ProbeTestResult {
            test: test_name.to_string(),
            status: "ok".to_string(),
            latency_ms: event.latency_ms,
            http_status: if event.http_status != 0 {
                Some(event.http_status)
            } else {
                Some(200)
            },
            s3_error_code: event.s3_error_code,
            error_message: event.s3_error_message,
            error_kind: None,
            diagnostic_code: None,
            recommendation: None,
            request_id: event.request_id,
            request_id_2: event.request_id_2,
            is_truncated: None,
            key_count: None,
            contents_count: None,
            next_continuation_token_present: None,
            classified_kind: None,
        },
        Err(e) => {
            let http_status = http_status_option(event.http_status);
            let error_kind = e.error_kind();
            let classified_kind = e.classified_kind();
            let (diagnostic_code, base_recommendation) =
                diagnostic_for(error_kind, http_status, event.s3_error_code.as_deref());
            let recommendation = if matches!(
                classified_kind,
                crate::error::ErrorKind::PermanentRedirect
                    | crate::error::ErrorKind::AuthHeaderMalformed
            ) && let Some(region) = e.sanitized_bucket_region()
            {
                format!(
                    "Bucket is in region '{region}'; retry with --region {region} (or omit --region to auto-detect)"
                )
            } else {
                base_recommendation.to_string()
            };
            ProbeTestResult {
                test: test_name.to_string(),
                status: "error".to_string(),
                latency_ms: event.latency_ms,
                http_status,
                s3_error_code: event.s3_error_code,
                error_message: Some(e.concise()),
                error_kind: error_kind.map(str::to_string),
                diagnostic_code: Some(diagnostic_code.to_string()),
                recommendation: Some(recommendation),
                request_id: event.request_id,
                request_id_2: event.request_id_2,
                is_truncated: None,
                key_count: None,
                contents_count: None,
                next_continuation_token_present: None,
                classified_kind: Some(classified_kind),
            }
        }
    }
}

fn http_status_option(status: u16) -> Option<u16> {
    if status != 0 { Some(status) } else { None }
}

fn diagnostic_for(
    error_kind: Option<&str>,
    http_status: Option<u16>,
    s3_error_code: Option<&str>,
) -> (&'static str, &'static str) {
    match s3_error_code {
        Some("SignatureDoesNotMatch") => {
            return (
                "signature_mismatch",
                "Check credentials, region, endpoint URL, clock skew, and addressing style",
            );
        }
        Some("ExpiredToken")
        | Some("ExpiredTokenException")
        | Some("InvalidToken")
        | Some("TokenRefreshRequired") => {
            return (
                "expired_token",
                "Session credentials expired or invalid; refresh credentials (e.g. `aws sso login`)",
            );
        }
        Some("RequestTimeTooSkewed") => {
            return (
                "clock_skew",
                "Local system clock is too far from the endpoint clock; synchronize with NTP",
            );
        }
        Some(code) if crate::error::THROTTLE_CODES.contains(&code) => {
            return (
                "throttled",
                "Endpoint rate-limited the probe request; retry later or reduce concurrency",
            );
        }
        Some("RequestTimeout") => {
            return (
                "timeout",
                "Endpoint timed out processing the probe request; retry or check endpoint health",
            );
        }
        Some("ServiceUnavailable") => {
            return (
                "server_error",
                "Endpoint is temporarily unavailable; retry later or check provider status",
            );
        }
        Some("InternalError") | Some("InternalFailure") => {
            return (
                "server_error",
                "Endpoint returned an internal server error; retry later or check provider status",
            );
        }
        Some("InvalidAccessKeyId")
        | Some("AccessDenied")
        | Some("AllAccessDisabled")
        | Some("AccountProblem") => {
            return ("access_denied", "Check credentials, bucket permissions");
        }
        Some("NoSuchBucket") | Some("InvalidBucketName") => {
            return (
                "bucket_not_found",
                "Check bucket name, account/project scope, region, and addressing style",
            );
        }
        Some("InvalidArgument")
        | Some("InvalidRequest")
        | Some("BadRequest")
        | Some("MalformedXML")
        | Some("AuthorizationQueryParametersError") => {
            return (
                "bad_request",
                "Check endpoint URL, region, bucket name, and addressing style",
            );
        }
        Some("NotImplemented") | Some("NotSupported") | Some("MethodNotAllowed") => {
            return (
                "operation_not_supported",
                "Endpoint does not implement this S3 operation or option; inspect which probe test failed before full listing",
            );
        }
        Some("PermanentRedirect")
        | Some("TemporaryRedirect")
        | Some("AuthorizationHeaderMalformed") => {
            return (
                "region_or_endpoint_mismatch",
                "Check region, endpoint URL, and provider-specific region requirements",
            );
        }
        _ => {}
    }

    match http_status {
        Some(301) | Some(307) | Some(308) => (
            "redirect",
            "Check endpoint URL, region, and whether the provider requires a different host",
        ),
        Some(400) => (
            "bad_request",
            "Check endpoint URL, region, bucket name, and addressing style",
        ),
        Some(401) | Some(403) => (
            "access_denied",
            "Check credentials (AWS_PROFILE / keys), permissions and bucket policy",
        ),
        Some(404) => (
            "not_found",
            "Check bucket name, endpoint URL, region, and addressing style",
        ),
        Some(405) | Some(501) | Some(505) => (
            "operation_not_supported",
            "Endpoint responded but does not support this S3 operation or option",
        ),
        Some(408) => (
            "timeout",
            "Endpoint timed out while handling the probe request (HTTP 408); retry or check endpoint health",
        ),
        Some(429) | Some(503) => (
            "throttled",
            "Endpoint rate-limited or temporarily refused load on the probe request (HTTP 429/503); retry later or reduce concurrency",
        ),
        Some(status) if status >= 500 => (
            "server_error",
            "Endpoint returned a server-side error; retry later or check provider status/logs",
        ),
        _ => match error_kind {
            Some("timeout") => (
                "timeout",
                "Check endpoint reachability and consider increasing connect or operation timeout settings",
            ),
            Some("credentials") => (
                "credentials_missing",
                "No AWS credentials were found: set AWS_PROFILE or AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY",
            ),
            Some("credentials_provider") => (
                "credentials_provider",
                "Credential provider failed to load or refresh credentials: check AWS_PROFILE, SSO login, STS role, or credential_process",
            ),
            Some("credentials_transient") => (
                "credentials_transient",
                "Credential provider failed transiently (timeout or temporary error); retry later",
            ),
            Some("proxy_config") => (
                "proxy_config",
                "Proxy configuration or authentication failed: check HTTP_PROXY / HTTPS_PROXY / ALL_PROXY / NO_PROXY",
            ),
            Some("tls_error") => (
                "tls_error",
                "TLS handshake or certificate verification failed: check --endpoint-url, AWS_CA_BUNDLE / profile ca_bundle, or system CA roots",
            ),
            Some("invalid_request") => (
                "bad_request",
                "Invalid HTTP request parameters; check --endpoint-url, bucket name, and headers",
            ),
            Some("unsupported_response") => (
                "operation_not_supported",
                "Endpoint returned an unexpected XML response type for this S3 operation",
            ),
            Some("connect") => (
                "endpoint_unreachable",
                "Check DNS, endpoint URL, port, and firewall/network reachability",
            ),
            Some("dispatch") => (
                "transport_failure",
                "Transient HTTP/TLS transport failure: retry or check DNS, TLS certificates, proxy stability, and endpoint health",
            ),
            Some("response") => (
                "invalid_response",
                "Endpoint responded with data the S3 client could not parse; check S3 compatibility and error body format",
            ),
            _ => (
                "unknown_error",
                "Inspect error_message and rerun with trace diagnostics if more detail is needed",
            ),
        },
    }
}

#[cfg(test)]
#[path = "compat_probe_tests.rs"]
mod tests;
