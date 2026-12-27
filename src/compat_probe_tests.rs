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
        CompatProbeReport::overall_status_for(&results, false),
        "compatible"
    );
    assert_eq!(
        CompatProbeReport::overall_status_for(&results, true),
        "partial"
    );
}

#[test]
fn overall_status_distinguishes_partial_and_incompatible() {
    let partial = vec![result("ok"), result("error")];
    let incompatible = vec![result("error"), result("error")];

    assert_eq!(
        CompatProbeReport::overall_status_for(&partial, false),
        "partial"
    );
    assert_eq!(
        CompatProbeReport::overall_status_for(&incompatible, false),
        "incompatible"
    );
    assert_eq!(
        CompatProbeReport::overall_status_for(&incompatible, true),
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
                has_s3_headers: true,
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

#[test]
fn overall_status_is_partial_when_start_after_is_broken() {
    let ok_tests = vec![
        ProbeTestResult {
            test: "HeadBucket".into(),
            status: "ok".into(),
            latency_ms: 1,
            http_status: Some(200),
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
        },
        ProbeTestResult {
            test: "ListObjectsV2 (max-keys=1)".into(),
            status: "ok".into(),
            latency_ms: 1,
            http_status: Some(200),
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
        },
    ];
    assert_eq!(
        CompatProbeReport::overall_status_for(&ok_tests, false),
        "compatible"
    );
    assert_eq!(
        CompatProbeReport::overall_status_for(&ok_tests, true),
        "partial"
    );
}

#[test]
fn max_keys_ignored_and_delimiter_broken_classify_as_setup_or_pagination_errors() {
    use crate::error::ErrorKind;

    let mut mk = result("error");
    mk.diagnostic_code = Some("max_keys_ignored".into());
    assert!(
        mk.is_pagination_broken(),
        "max_keys_ignored must be reported as pagination_broken"
    );

    let mut delim = result("error");
    delim.diagnostic_code = Some("delimiter_broken".into());
    assert_eq!(
        delim.classified_error_kind(),
        Some(ErrorKind::InconsistentListing),
        "delimiter_broken must classify as InconsistentListing (setup error, exit 3)"
    );
    assert!(delim.classified_error_kind().unwrap().is_setup_error());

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
        tests: vec![delim],
        capabilities: super::ProbeCapabilities {
            start_after: skipped.clone(),
            versions: skipped,
        },
    };
    assert!(report.failures_are_setup_errors());
}
