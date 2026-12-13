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
    let versions_fut = timed_s3_call_annotated(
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
    );

    let (
        (head_res, head_evt),
        (max1_res, max1_evt),
        (delim_res, delim_evt),
        (p1_res, p1_evt),
        (ver_res, ver_evt),
    ) = tokio::join!(head_fut, max1_fut, delim_fut, page1_fut, versions_fut);

    let first_key = max1_res
        .as_ref()
        .ok()
        .and_then(|resp| resp.page.objects.first_key())
        .map(str::to_string);
    let max1_ok = max1_res.is_ok();

    let (pagination, start_after) = tokio::join!(
        pagination_probe_result(client, &target, trace_writer, p1_res, &p1_evt),
        start_after_capability(client, &target, trace_writer, max1_ok, first_key.as_deref()),
    );
    let versions = versions_capability(ver_res, &ver_evt);

    let results = vec![
        probe_result_from("HeadBucket", head_res, head_evt),
        probe_result_from("ListObjectsV2 (max-keys=1)", max1_res, max1_evt),
        probe_result_from("ListObjectsV2 with delimiter", delim_res, delim_evt),
        pagination,
    ];

    let overall = CompatProbeReport::overall_status_for(&results);
    CompatProbeReport {
        endpoint_url: crate::redact::redact_uri_strict(endpoint_url),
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
            Self::S3(S3Error::Tls(_)) => Some("tls_error"),
            Self::S3(S3Error::InvalidRequest(_)) => Some("invalid_request"),
            Self::S3(S3Error::UnsupportedResponse(_)) => Some("unsupported_response"),
            Self::S3(S3Error::Timeout(_)) | Self::Timeout(_) => Some("timeout"),
            Self::S3(S3Error::Connect(_)) => Some("connect"),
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

    fn concise(&self) -> String {
        match self {
            Self::S3(e) => e.to_string(),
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
            let page1_last_key = resp.page.objects.last_key().map(str::to_string);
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
                    page1_last_key.as_deref(),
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
    page1_last_key: Option<&str>,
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
                    if let (Some(p1_last), Some(p2_first)) =
                        (page1_last_key, second_resp.page.objects.first_key())
                        && p2_first <= p1_last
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
            let (diagnostic_code, recommendation) =
                diagnostic_for(error_kind, http_status, event.s3_error_code.as_deref());
            ProbeTestResult {
                test: test_name.to_string(),
                status: "error".to_string(),
                latency_ms: event.latency_ms,
                http_status,
                s3_error_code: event.s3_error_code,
                error_message: Some(e.concise()),
                error_kind: error_kind.map(str::to_string),
                diagnostic_code: Some(diagnostic_code.to_string()),
                recommendation: Some(recommendation.to_string()),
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
        Some("PermanentRedirect") | Some("AuthorizationHeaderMalformed") => {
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
                "TLS handshake or certificate verification failed: check --endpoint-url, system CA roots, or SSL_CERT_FILE",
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
mod tests {
    use super::{CompatProbeReport, ProbeTestResult, diagnostic_for};

    fn result(status: &str) -> ProbeTestResult {
        ProbeTestResult {
            test: "probe".to_string(),
            status: status.to_string(),
            latency_ms: 1,
            http_status: None,
            s3_error_code: None,
            error_message: None,
            error_kind: None,
            diagnostic_code: None,
            recommendation: None,
            request_id: None,
            request_id_2: None,
            is_truncated: None,
            key_count: None,
            contents_count: None,
            next_continuation_token_present: None,
            classified_kind: None,
        }
    }

    #[test]
    fn overall_status_allows_skipped_probe_without_degrading() {
        let results = vec![result("ok"), result("skipped")];
        assert_eq!(
            CompatProbeReport::overall_status_for(&results),
            "compatible"
        );
    }

    #[test]
    fn overall_status_distinguishes_partial_and_incompatible() {
        let partial = vec![result("ok"), result("error")];
        let incompatible = vec![result("error"), result("error")];

        assert_eq!(CompatProbeReport::overall_status_for(&partial), "partial");
        assert_eq!(
            CompatProbeReport::overall_status_for(&incompatible),
            "incompatible"
        );
    }

    #[test]
    fn diagnostic_for_prefers_s3_error_code() {
        let (code, recommendation) =
            diagnostic_for(Some("service"), Some(403), Some("SignatureDoesNotMatch"));

        assert_eq!(code, "signature_mismatch");
        assert!(recommendation.contains("region"));
    }

    #[test]
    fn diagnostic_for_classifies_transport_failures_without_http_status() {
        let (code, recommendation) = diagnostic_for(Some("dispatch"), None, None);

        assert_eq!(code, "transport_failure");
        assert!(recommendation.contains("DNS"));
    }

    #[test]
    fn diagnostic_for_http_5xx_takes_precedence_over_response_kind() {
        let (code, recommendation) = diagnostic_for(Some("response"), Some(502), None);

        assert_eq!(code, "server_error");
        assert!(recommendation.contains("server-side"));
    }

    #[test]
    fn failures_are_setup_errors_recognizes_tls_unsupported_and_bad_request() {
        for diag in [
            "tls_error",
            "operation_not_supported",
            "bad_request",
            "endpoint_unreachable",
            "pagination_token_missing",
            "max_keys_ignored",
        ] {
            let mut r = result("error");
            r.diagnostic_code = Some(diag.to_string());
            let skipped = super::CapabilityCheck {
                status: "skipped".into(),
                latency_ms: 0,
                http_status: None,
                s3_error_code: None,
                detail: None,
            };
            let report = CompatProbeReport {
                endpoint_url: "https://example.invalid".into(),
                bucket: "b".into(),
                region: "us-east-1".into(),
                addressing_style: "path".into(),
                overall_status: "incompatible".into(),
                tests: vec![r],
                capabilities: super::ProbeCapabilities {
                    start_after: skipped.clone(),
                    versions: skipped,
                },
            };
            assert!(
                report.failures_are_setup_errors(),
                "expected {diag} to classify as setup error"
            );
        }
    }

    #[test]
    fn diagnostic_for_aligns_http_408_503_505_and_method_not_allowed() {
        assert_eq!(
            diagnostic_for(Some("service"), Some(405), Some("MethodNotAllowed")).0,
            "operation_not_supported"
        );
        assert_eq!(
            diagnostic_for(Some("service"), Some(505), None).0,
            "operation_not_supported"
        );
        assert_eq!(
            diagnostic_for(Some("service"), Some(503), None).0,
            "throttled"
        );
        assert_eq!(
            diagnostic_for(Some("service"), Some(408), None).0,
            "timeout"
        );
        assert_eq!(
            diagnostic_for(Some("service"), Some(400), Some("RequestTimeout")).0,
            "timeout"
        );
        assert_eq!(
            diagnostic_for(Some("service"), Some(500), Some("InternalError")).0,
            "server_error"
        );
        assert_eq!(
            diagnostic_for(Some("service"), Some(403), Some("AllAccessDisabled")).0,
            "access_denied"
        );

        let mut timeout_res = result("error");
        timeout_res.http_status = Some(400);
        timeout_res.s3_error_code = Some("RequestTimeout".into());
        timeout_res.diagnostic_code = Some("timeout".into());
        let skipped = super::CapabilityCheck {
            status: "skipped".into(),
            latency_ms: 0,
            http_status: None,
            s3_error_code: None,
            detail: None,
        };
        let report = CompatProbeReport {
            endpoint_url: "https://example.invalid".into(),
            bucket: "b".into(),
            region: "us-east-1".into(),
            addressing_style: "path".into(),
            overall_status: "incompatible".into(),
            tests: vec![timeout_res],
            capabilities: super::ProbeCapabilities {
                start_after: skipped.clone(),
                versions: skipped,
            },
        };
        assert!(
            !report.failures_are_setup_errors(),
            "HTTP 400 RequestTimeout is retryable, not a setup error"
        );
    }

    #[test]
    fn diagnostic_and_classification_cover_auth_query_params_and_mixed_failures() {
        use crate::error::ErrorKind;

        assert_eq!(
            diagnostic_for(
                Some("service"),
                Some(400),
                Some("AuthorizationQueryParametersError")
            )
            .0,
            "bad_request"
        );
        assert_eq!(
            diagnostic_for(
                Some("service"),
                Some(400),
                Some("AuthorizationHeaderMalformed")
            )
            .0,
            "region_or_endpoint_mismatch"
        );

        let skipped = super::CapabilityCheck {
            status: "skipped".into(),
            latency_ms: 0,
            http_status: None,
            s3_error_code: None,
            detail: None,
        };
        // A setup error paired with an Unknown / transient failure must NOT cause
        // `failures_are_setup_errors()` to report true (every failed test must be a setup error).
        let mut setup_err = result("error");
        setup_err.http_status = Some(403);
        setup_err.s3_error_code = Some("AccessDenied".into());
        setup_err.classified_kind = Some(ErrorKind::AccessDenied);

        let mut transient_err = result("error");
        transient_err.http_status = Some(503);
        transient_err.s3_error_code = Some("SlowDown".into());
        transient_err.classified_kind = Some(ErrorKind::SlowDown);

        let mixed = CompatProbeReport {
            endpoint_url: "https://example.invalid".into(),
            bucket: "b".into(),
            region: "us-east-1".into(),
            addressing_style: "path".into(),
            overall_status: "incompatible".into(),
            tests: vec![setup_err.clone(), transient_err],
            capabilities: super::ProbeCapabilities {
                start_after: skipped.clone(),
                versions: skipped.clone(),
            },
        };
        assert!(
            !mixed.failures_are_setup_errors(),
            "mixed setup + transient failure must not be classified as all-setup"
        );

        let only_setup = CompatProbeReport {
            endpoint_url: "https://example.invalid".into(),
            bucket: "b".into(),
            region: "us-east-1".into(),
            addressing_style: "path".into(),
            overall_status: "incompatible".into(),
            tests: vec![setup_err],
            capabilities: super::ProbeCapabilities {
                start_after: skipped.clone(),
                versions: skipped,
            },
        };
        assert!(only_setup.failures_are_setup_errors());
    }

    #[tokio::test]
    async fn timed_s3_call_sets_trace_retryable_and_fatal_accurately() {
        use super::{ProbeTarget, timed_s3_call_annotated};
        use crate::s3::S3Error;
        use crate::trace::{S3CompatEvent, S3TraceWriter};
        use std::sync::{Arc, Mutex};
        use std::time::Duration;

        struct Capture(Arc<Mutex<Vec<S3CompatEvent>>>);
        impl S3TraceWriter for Capture {
            fn write_event(&self, event: S3CompatEvent) {
                self.0.lock().unwrap().push(event);
            }
        }

        let events = Arc::new(Mutex::new(Vec::new()));
        let writer = Capture(Arc::clone(&events));
        let target = ProbeTarget {
            endpoint_url: "https://s3.example.com",
            bucket: "b",
            prefix: "",
            region: "us-east-1",
            addressing_style: "path",
            timeout: Duration::from_secs(5),
        };

        let (_, ev_throttle) = timed_s3_call_annotated(
            || async {
                Err::<(), S3Error>(S3Error::Service {
                    status: 503,
                    code: Some("SlowDown".into()),
                    message: Some("slow down".into()),
                    request_id: None,
                    request_id_2: None,
                    bucket_region: None,
                    body_excerpt: None,
                })
            },
            "t1",
            &target,
            &writer,
            None,
            |_, _| {},
        )
        .await;
        assert!(ev_throttle.retryable);
        assert!(!ev_throttle.fatal);

        let (_, ev_setup) = timed_s3_call_annotated(
            || async { Err::<(), S3Error>(S3Error::Tls("bad cert".into())) },
            "t2",
            &target,
            &writer,
            None,
            |_, _| {},
        )
        .await;
        assert!(!ev_setup.retryable);
        assert!(ev_setup.fatal);
        assert_eq!(events.lock().unwrap().len(), 2);
    }
}
