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

impl CapabilityCheck {
    fn simple(status: &str, detail: impl Into<String>) -> Self {
        Self {
            status: status.to_string(),
            latency_ms: 0,
            http_status: None,
            s3_error_code: None,
            detail: Some(detail.into()),
        }
    }

    fn from_event(status: &str, evt: &S3CompatEvent, ok_200: bool, detail: Option<String>) -> Self {
        let http_status = http_status_option(evt.http_status);
        Self {
            status: status.to_string(),
            latency_ms: evt.latency_ms,
            http_status: if ok_200 {
                http_status.or(Some(200))
            } else {
                http_status
            },
            s3_error_code: if ok_200 {
                None
            } else {
                evt.s3_error_code.clone()
            },
            detail,
        }
    }
}

impl CompatProbeReport {
    /// Whether every failed test failed on a setup problem — the bucket, the
    /// credentials, or the endpoint/region — rather than on transport or the
    /// endpoint's behaviour.  Drives the exit code of an incompatible probe.
    pub fn failures_are_setup_errors(&self) -> bool {
        let mut errors = self.tests.iter().filter(|t| t.status == "error").peekable();
        if errors.peek().is_none() {
            return self.capabilities.start_after.status == "broken";
        }
        errors.all(|t| {
            t.is_pagination_broken()
                || t.classified_error_kind()
                    .is_some_and(crate::error::ErrorKind::is_setup_error)
        })
    }

    fn overall_status_for(results: &[ProbeTestResult], start_after_broken: bool) -> &'static str {
        let error_count = results.iter().filter(|r| r.status == "error").count();
        if error_count == 0 && !start_after_broken {
            "compatible"
        } else if error_count < results.len() {
            "partial"
        } else {
            "incompatible"
        }
    }
}

#[derive(Debug, Clone, Default, Serialize)]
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
            Some("delimiter_broken") => Some(ErrorKind::InconsistentListing),
            Some("timeout") => Some(ErrorKind::ClientConnectionTimeout),
            Some("throttled") => Some(ErrorKind::TooManyRequests),
            Some("server_error") => Some(ErrorKind::InternalError),
            Some("transport_failure" | "invalid_response") => Some(ErrorKind::ClientGeneric),
            _ => None,
        }
    }
}

/// What every probe request is sent to, as recorded in its trace event.
pub(crate) struct ProbeTarget<'a> {
    pub endpoint_url: &'a str,
    pub region: &'a str,
    pub bucket: &'a str,
    pub prefix: &'a str,
    pub addressing_style: &'a str,
    pub timeout: std::time::Duration,
}

/// Probe an endpoint with HeadBucket, one-key ListObjectsV2, delimiter listing,
/// two-page pagination, `start-after` ordering, and `ListObjectVersions`.
/// Every request is traced to `trace_writer`.
pub async fn run_compat_probe_with_timeout(
    client: &S3Client,
    target: &ProbeTarget<'_>,
    trace_writer: &dyn S3TraceWriter,
) -> CompatProbeReport {
    let prefix = target.prefix;
    let list_call = |name: &'static str, delimiter: Option<&'static str>, max_keys: i32| {
        timed_s3_call_annotated(
            move || async move {
                client
                    .list_objects_v2(&ListObjectsV2Request {
                        prefix,
                        delimiter,
                        max_keys: Some(max_keys),
                        want_trace_headers: true,
                        ..Default::default()
                    })
                    .await
            },
            name,
            target,
            trace_writer,
            None,
            annotate_list_event,
        )
    };
    let head_fut = timed_s3_call_annotated(
        || async { client.head_bucket().await },
        "HeadBucket",
        target,
        trace_writer,
        None,
        annotate_head_event,
    );
    let max1_fut = list_call("ListObjectsV2 (max-keys=1)", None, 1);
    let delim_fut = list_call("ListObjectsV2 with delimiter", Some("/"), 1);
    let page1_fut = list_call("ListObjectsV2 pagination check", None, 3);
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
                    target,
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
    let prefix_non_empty = max1_res.as_ref().is_ok_and(|r| !r.page.objects.is_empty())
        || p1_res.as_ref().is_ok_and(|r| !r.page.objects.is_empty());
    let has_more_after_first = max1_res
        .as_ref()
        .is_ok_and(|r| r.page.is_truncated || r.page.objects.len() > 1)
        || p1_res
            .as_ref()
            .is_ok_and(|r| r.page.objects.len() > 1 || r.page.is_truncated);

    let (pagination, start_after) = tokio::join!(
        pagination_probe_result(client, target, trace_writer, p1_res, &p1_evt),
        async {
            if is_s3_express {
                CapabilityCheck::simple(
                    "unsupported",
                    "S3 Express directory buckets do not support start-after range splitting",
                )
            } else {
                start_after_capability(
                    client,
                    target,
                    trace_writer,
                    max1_ok,
                    first_key.as_deref(),
                    has_more_after_first,
                )
                .await
            }
        }
    );
    let versions = match ver_opt {
        Some((Ok(_), ver_evt)) => CapabilityCheck::from_event("supported", &ver_evt, true, None),
        Some((Err(e), ver_evt)) => {
            CapabilityCheck::from_event("unsupported", &ver_evt, false, Some(e.concise()))
        }
        None => CapabilityCheck::simple(
            "unsupported",
            "S3 Express directory buckets do not support ListObjectVersions",
        ),
    };

    let results = vec![
        probe_result_from("HeadBucket", head_res, head_evt),
        validate_max1_probe(max1_res, max1_evt),
        validate_delim_probe(delim_res, delim_evt, prefix_non_empty),
        pagination,
    ];

    let overall = CompatProbeReport::overall_status_for(&results, start_after.status == "broken");
    CompatProbeReport {
        endpoint_url: crate::redact::redact_url(target.endpoint_url),
        region: target.region.to_string(),
        bucket: target.bucket.to_string(),
        addressing_style: target.addressing_style.to_string(),
        tests: results,
        capabilities: ProbeCapabilities {
            start_after,
            versions,
        },
        overall_status: overall.to_string(),
    }
}

fn validate_max1_probe(
    res: Result<ListObjectsV2Response, ProbeCallError>,
    evt: S3CompatEvent,
) -> ProbeTestResult {
    if let Ok(ref resp) = res
        && resp.page.objects.len() > 1
    {
        return semantic_list_error(
            "ListObjectsV2 (max-keys=1)",
            evt.latency_ms,
            &evt,
            PageStats::from_resp(resp),
            SemanticErr {
                message: format!(
                    "Endpoint ignored max-keys=1 and returned {} objects",
                    resp.page.objects.len()
                ),
                error_kind: "pagination",
                diagnostic_code: "max_keys_ignored",
                recommendation: "Endpoint did not honor max-keys=1; verify S3 ListObjectsV2 pagination compatibility",
                classified_kind: None,
            },
        );
    }
    probe_result_from("ListObjectsV2 (max-keys=1)", res, evt)
}

fn validate_delim_probe(
    res: Result<ListObjectsV2Response, ProbeCallError>,
    evt: S3CompatEvent,
    prefix_non_empty: bool,
) -> ProbeTestResult {
    if let Ok(ref resp) = res
        && prefix_non_empty
        && resp.page.objects.is_empty()
        && resp.page.common_prefixes.is_empty()
    {
        return semantic_list_error(
            "ListObjectsV2 with delimiter",
            evt.latency_ms,
            &evt,
            PageStats::from_resp(resp),
            SemanticErr {
                message: "Endpoint returned 0 objects and 0 CommonPrefixes with delimiter='/' for a non-empty prefix"
                    .to_string(),
                error_kind: "response",
                diagnostic_code: "delimiter_broken",
                recommendation: "Endpoint returned an empty delimiter='/' listing for a non-empty prefix; verify S3 ListObjectsV2 delimiter compatibility",
                classified_kind: Some(crate::error::ErrorKind::InconsistentListing),
            },
        );
    }
    probe_result_from("ListObjectsV2 with delimiter", res, evt)
}

fn annotate_common(
    status: u16,
    req_id: &Option<String>,
    req_id_2: &Option<String>,
    evt: &mut S3CompatEvent,
) {
    evt.http_status = status;
    evt.request_id = req_id.clone();
    evt.request_id_2 = req_id_2.clone();
}

fn annotate_head_event(resp: &HeadBucketResponse, evt: &mut S3CompatEvent) {
    annotate_common(resp.status, &resp.request_id, &resp.request_id_2, evt);
}

fn annotate_list_event(resp: &ListObjectsV2Response, evt: &mut S3CompatEvent) {
    annotate_common(resp.status, &resp.request_id, &resp.request_id_2, evt);
    evt.key_count = Some(resp.page.key_count.unwrap_or(0));
    evt.contents_count = Some(resp.page.objects.len() as i32);
    evt.is_truncated = resp.page.is_truncated;
    evt.next_continuation_token = resp.page.next_continuation_token.clone();
    evt.next_continuation_token_present = Some(resp.page.next_continuation_token.is_some());
}

fn annotate_versions_event(resp: &ListVersionsResponse, evt: &mut S3CompatEvent) {
    annotate_common(resp.status, &resp.request_id, &resp.request_id_2, evt);
    evt.contents_count = Some((resp.page.versions.len() + resp.page.markers.len()) as i32);
    evt.is_truncated = resp.page.is_truncated;
}

async fn start_after_capability(
    client: &S3Client,
    target: &ProbeTarget<'_>,
    trace_writer: &dyn S3TraceWriter,
    max1_ok: bool,
    first_key: Option<&str>,
    has_more_after_first: bool,
) -> CapabilityCheck {
    if !max1_ok {
        return CapabilityCheck::simple("skipped", "initial ListObjectsV2 failed");
    }
    let Some(first_key) = first_key else {
        return CapabilityCheck::simple(
            "skipped",
            "empty prefix; no key available to test start-after",
        );
    };
    if !has_more_after_first {
        return CapabilityCheck::simple(
            "skipped",
            "single-object prefix; need > 1 key to test start-after",
        );
    }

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
                CapabilityCheck::from_event(
                    "broken",
                    &evt,
                    true,
                    Some(format!(
                        "returned key '{bad}' <= start-after '{first_key}'; endpoint ignored or misordered start-after"
                    )),
                )
            } else if resp.page.objects.is_empty() {
                CapabilityCheck::from_event(
                    "broken",
                    &evt,
                    true,
                    Some(format!(
                        "start-after '{first_key}' returned 0 objects despite additional keys existing after it; endpoint silently truncated start-after"
                    )),
                )
            } else {
                CapabilityCheck::from_event("supported", &evt, true, None)
            }
        }
        Err(e) => CapabilityCheck::from_event("unsupported", &evt, false, Some(e.concise())),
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

struct Page1Summary<'a> {
    evt: &'a S3CompatEvent,
    key_count: i32,
    content_count: i32,
    objects: &'a crate::core::ObjectPage,
    next_token: Option<String>,
}

#[derive(Clone, Copy)]
struct PageStats {
    truncated: bool,
    keys: i32,
    contents: i32,
    token_present: bool,
}

impl PageStats {
    fn from_resp(resp: &ListObjectsV2Response) -> Self {
        Self {
            truncated: resp.page.is_truncated,
            keys: resp.page.key_count.unwrap_or(0),
            contents: resp.page.objects.len() as i32,
            token_present: resp
                .page
                .next_continuation_token
                .as_deref()
                .is_some_and(|t| !t.is_empty()),
        }
    }
}

fn list_result(
    test: &str,
    status: &str,
    latency_ms: u64,
    evt: &S3CompatEvent,
    message: Option<String>,
    stats: PageStats,
) -> ProbeTestResult {
    ProbeTestResult {
        test: test.to_string(),
        status: status.to_string(),
        latency_ms,
        http_status: http_status_option(evt.http_status).or(Some(200)),
        error_message: message,
        request_id: evt.request_id.clone(),
        request_id_2: evt.request_id_2.clone(),
        is_truncated: Some(stats.truncated),
        key_count: Some(stats.keys),
        contents_count: Some(stats.contents),
        next_continuation_token_present: Some(stats.token_present),
        ..Default::default()
    }
}

struct SemanticErr<'a> {
    message: String,
    error_kind: &'a str,
    diagnostic_code: &'a str,
    recommendation: &'a str,
    classified_kind: Option<crate::error::ErrorKind>,
}

fn semantic_list_error(
    test: &str,
    latency_ms: u64,
    evt: &S3CompatEvent,
    stats: PageStats,
    err: SemanticErr<'_>,
) -> ProbeTestResult {
    ProbeTestResult {
        error_kind: Some(err.error_kind.to_string()),
        diagnostic_code: Some(err.diagnostic_code.to_string()),
        recommendation: Some(err.recommendation.to_string()),
        classified_kind: err.classified_kind,
        ..list_result(test, "error", latency_ms, evt, Some(err.message), stats)
    }
}

async fn pagination_probe_result(
    client: &S3Client,
    target: &ProbeTarget<'_>,
    trace_writer: &dyn S3TraceWriter,
    res: Result<ListObjectsV2Response, ProbeCallError>,
    evt: &S3CompatEvent,
) -> ProbeTestResult {
    const TEST: &str = "ListObjectsV2 pagination check";
    match &res {
        Ok(resp) => {
            let stats = PageStats::from_resp(resp);
            let next_token = resp
                .page
                .next_continuation_token
                .clone()
                .filter(|t| !t.is_empty());
            if !stats.truncated && stats.contents <= 3 {
                list_result(
                    TEST,
                    "skipped",
                    evt.latency_ms,
                    evt,
                    Some(format!(
                        "insufficient_objects: only {} objects; need > max_keys (3) to test pagination",
                        stats.contents
                    )),
                    PageStats {
                        token_present: false,
                        ..stats
                    },
                )
            } else if stats.truncated {
                let p1 = Page1Summary {
                    evt,
                    key_count: stats.keys,
                    content_count: stats.contents,
                    objects: &resp.page.objects,
                    next_token,
                };
                pagination_second_page_result(client, target, trace_writer, &p1).await
            } else {
                semantic_list_error(
                    TEST,
                    evt.latency_ms,
                    evt,
                    PageStats {
                        truncated: false,
                        token_present: false,
                        ..stats
                    },
                    SemanticErr {
                        message: format!(
                            "Endpoint ignored max-keys=3 and returned {} objects with IsTruncated=false",
                            stats.contents
                        ),
                        error_kind: "pagination",
                        diagnostic_code: "max_keys_ignored",
                        recommendation: "Endpoint did not honor max-keys=3; verify S3 ListObjectsV2 pagination compatibility",
                        classified_kind: None,
                    },
                )
            }
        }
        Err(_) => probe_result_from(TEST, res, evt.clone()),
    }
}

async fn pagination_second_page_result(
    client: &S3Client,
    target: &ProbeTarget<'_>,
    trace_writer: &dyn S3TraceWriter,
    p1: &Page1Summary<'_>,
) -> ProbeTestResult {
    const TEST: &str = "ListObjectsV2 pagination check";
    let evt = p1.evt;
    let is_truncated = evt.is_truncated;
    let Some(token) = p1.next_token.as_ref() else {
        return semantic_list_error(
            TEST,
            evt.latency_ms,
            evt,
            PageStats {
                truncated: is_truncated,
                keys: p1.key_count,
                contents: p1.content_count,
                token_present: false,
            },
            SemanticErr {
                message: "is_truncated=true but next_continuation_token is absent".to_string(),
                error_kind: "pagination",
                diagnostic_code: "pagination_token_missing",
                recommendation: "Endpoint returned is_truncated=true without a continuation token; pagination is not safe for full listings",
                classified_kind: None,
            },
        );
    };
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
        Some(token),
        annotate_list_event,
    )
    .await;

    let total_latency = evt.latency_ms + second_evt.latency_ms;
    match second_res {
        Ok(second_resp) => {
            let s2 = PageStats::from_resp(&second_resp);
            let total_keys = p1.key_count + s2.keys;
            let total_contents = p1.content_count + s2.contents;
            let second_token = second_resp
                .page
                .next_continuation_token
                .as_deref()
                .filter(|t| !t.is_empty());
            let page2_err =
                |msg: String, truncated: bool, token_present: bool, code: &str, rec: &str| {
                    semantic_list_error(
                        TEST,
                        total_latency,
                        &second_evt,
                        PageStats {
                            truncated,
                            keys: total_keys,
                            contents: total_contents,
                            token_present,
                        },
                        SemanticErr {
                            message: msg,
                            error_kind: "response",
                            diagnostic_code: code,
                            recommendation: rec,
                            classified_kind: None,
                        },
                    )
                };
            if s2.truncated && second_token.is_none() {
                return page2_err(
                    "page 2 returned IsTruncated=true without NextContinuationToken".to_string(),
                    true,
                    false,
                    "pagination_token_missing",
                    "Endpoint truncated page 2 without returning NextContinuationToken; check S3 ListObjectsV2 pagination compatibility",
                );
            }
            if s2.truncated && second_token == Some(token.as_str()) {
                return page2_err(
                    "page 2 returned the same NextContinuationToken as page 1: endpoint pagination is looping".to_string(),
                    true,
                    true,
                    "pagination_token_missing",
                    "Endpoint repeated the same NextContinuationToken across pages; check S3 ListObjectsV2 pagination compatibility",
                );
            }
            if s2.contents == 0 {
                if s2.truncated {
                    return page2_err(
                        "page 2 returned 0 objects with IsTruncated=true: endpoint pagination made no progress".to_string(),
                        true,
                        true,
                        "pagination_token_missing",
                        "Endpoint returned an empty truncated page 2; check S3 ListObjectsV2 pagination compatibility",
                    );
                }
                return list_result(
                    TEST,
                    "inconclusive",
                    total_latency,
                    &second_evt,
                    Some(format!(
                        "page_1_keys={}, page_2_keys=0: page 2 returned 0 objects; pagination advancement could not be verified",
                        p1.content_count
                    )),
                    PageStats {
                        truncated: is_truncated,
                        keys: total_keys,
                        contents: total_contents,
                        token_present: true,
                    },
                );
            }
            if !s2.truncated && s2.contents > 3 {
                return page2_err(
                    format!(
                        "page 2 ignored max-keys=3 and returned {} objects",
                        s2.contents
                    ),
                    false,
                    false,
                    "max_keys_ignored",
                    "Endpoint did not honor max-keys=3 on page 2; verify S3 ListObjectsV2 pagination compatibility",
                );
            }
            if client.is_s3_express() {
                let repeated_page1 = !p1.objects.is_empty()
                    && p1.objects.len() == second_resp.page.objects.len()
                    && (0..p1.objects.len())
                        .all(|i| p1.objects.key(i) == second_resp.page.objects.key(i));
                if repeated_page1 {
                    return page2_err(
                        "page 2 repeated page 1 verbatim: endpoint ignored continuation-token"
                            .to_string(),
                        is_truncated,
                        true,
                        "pagination_token_missing",
                        "Endpoint ignored continuation-token and repeated keys from page 1; check S3 ListObjectsV2 pagination compatibility",
                    );
                }
            } else if let (Some(p1_last), Some(p2_first)) =
                (p1.objects.last_key(), second_resp.page.objects.first_key())
                && p2_first <= p1_last
            {
                return page2_err(
                    format!(
                        "page 2 did not advance past page 1 ('{p2_first}' <= '{p1_last}'): endpoint ignored continuation-token"
                    ),
                    is_truncated,
                    true,
                    "pagination_token_missing",
                    "Endpoint ignored continuation-token and repeated keys from page 1; check S3 ListObjectsV2 pagination compatibility",
                );
            }
            list_result(
                TEST,
                "ok",
                total_latency,
                &second_evt,
                Some(format!(
                    "page_1_keys={}, page_2_keys={}",
                    p1.content_count, s2.contents
                )),
                PageStats {
                    truncated: is_truncated,
                    keys: total_keys,
                    contents: total_contents,
                    token_present: true,
                },
            )
        }
        Err(e) => {
            let mut out = probe_result_from::<()>(TEST, Err(e), second_evt);
            out.latency_ms = total_latency;
            if let Some(msg) = out.error_message.as_mut() {
                *msg = format!("page 2: {msg}");
            }
            out.is_truncated = Some(is_truncated);
            out.key_count = Some(p1.key_count);
            out.contents_count = Some(p1.content_count);
            out.next_continuation_token_present = Some(true);
            out
        }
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
            http_status: http_status_option(event.http_status).or(Some(200)),
            s3_error_code: event.s3_error_code,
            error_message: event.s3_error_message,
            request_id: event.request_id,
            request_id_2: event.request_id_2,
            ..Default::default()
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
                classified_kind: Some(classified_kind),
                ..Default::default()
            }
        }
    }
}

fn http_status_option(status: u16) -> Option<u16> {
    (status != 0).then_some(status)
}

fn diagnostic_for(
    error_kind: Option<&str>,
    http_status: Option<u16>,
    s3_error_code: Option<&str>,
) -> (&'static str, &'static str) {
    use crate::error::ErrorKind;
    if let Some(code) = s3_error_code {
        if code == "RequestTimeout" {
            return (
                "timeout",
                "Endpoint timed out processing the probe request; retry or check endpoint health",
            );
        }
        return match ErrorKind::from_service_response(Some(code), 0) {
            ErrorKind::SignatureDoesNotMatch => (
                "signature_mismatch",
                "Check credentials, region, endpoint URL, clock skew, and addressing style",
            ),
            ErrorKind::ExpiredToken => (
                "expired_token",
                "Session credentials expired or invalid; refresh credentials (e.g. `aws sso login`)",
            ),
            ErrorKind::ClockSkew => (
                "clock_skew",
                "Local system clock is too far from the endpoint clock; synchronize with NTP",
            ),
            ErrorKind::SlowDown | ErrorKind::TooManyRequests => (
                "throttled",
                "Endpoint rate-limited the probe request; retry later or reduce concurrency",
            ),
            ErrorKind::StreamTimeout | ErrorKind::ClientConnectionTimeout => (
                "timeout",
                "Endpoint timed out processing the probe request; retry or check endpoint health",
            ),
            ErrorKind::ServiceUnavailable | ErrorKind::InternalError => (
                "server_error",
                "Endpoint returned a server-side error; retry later or check provider status",
            ),
            ErrorKind::AccessDenied | ErrorKind::InvalidAccessKey => {
                ("access_denied", "Check credentials, bucket permissions")
            }
            ErrorKind::NoSuchBucket => (
                "bucket_not_found",
                "Check bucket name, account/project scope, region, and addressing style",
            ),
            ErrorKind::BadRequest => (
                "bad_request",
                "Check endpoint URL, region, bucket name, and addressing style",
            ),
            ErrorKind::NotImplemented => (
                "operation_not_supported",
                "Endpoint does not implement this S3 operation or option; inspect which probe test failed before full listing",
            ),
            ErrorKind::PermanentRedirect | ErrorKind::AuthHeaderMalformed => (
                "region_or_endpoint_mismatch",
                "Check region, endpoint URL, and provider-specific region requirements",
            ),
            _ => diagnostic_for_status_or_kind(error_kind, http_status),
        };
    }
    diagnostic_for_status_or_kind(error_kind, http_status)
}

fn diagnostic_for_status_or_kind(
    error_kind: Option<&str>,
    http_status: Option<u16>,
) -> (&'static str, &'static str) {
    match http_status {
        Some(301 | 307 | 308) => (
            "redirect",
            "Check endpoint URL, region, and whether the provider requires a different host",
        ),
        Some(400) => (
            "bad_request",
            "Check endpoint URL, region, bucket name, and addressing style",
        ),
        Some(401 | 403) => (
            "access_denied",
            "Check credentials (AWS_PROFILE / keys), permissions and bucket policy",
        ),
        Some(404) => (
            "not_found",
            "Check bucket name, endpoint URL, region, and addressing style",
        ),
        Some(405 | 501 | 505) => (
            "operation_not_supported",
            "Endpoint responded but does not support this S3 operation or option",
        ),
        Some(408) => (
            "timeout",
            "Endpoint timed out while handling the probe request (HTTP 408); retry or check endpoint health",
        ),
        Some(429 | 503) => (
            "throttled",
            "Endpoint rate-limited or temporarily refused load on the probe request (HTTP 429/503); retry later or reduce concurrency",
        ),
        Some(s) if s >= 500 => (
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
            Some("response" | "malformed_response") => (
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
