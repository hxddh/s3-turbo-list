use super::*;

#[test]
fn every_key_is_present() {
    let result = RunResult::new("list");
    let value: serde_json::Value = serde_json::from_str(&result.to_json()).unwrap();
    for key in [
        "schema",
        "version",
        "command",
        "ok",
        "status",
        "exit_code",
        "error",
        "source",
        "target",
        "versions",
        "compare",
        "output",
        "stats",
        "diff",
        "resume",
        "plan",
        "check",
        "warnings",
    ] {
        assert!(value.get(key).is_some(), "missing key {key}");
    }
    assert_eq!(value["schema"], RESULT_SCHEMA);
    assert_eq!(value["status"], "success");
}

#[test]
fn failures_carry_exit_class_and_retryability() {
    let mut result = RunResult::new("list");
    result.fail(Failure::from_error_kind(
        e::ErrorKind::ExpiredToken,
        "expired",
    ));
    assert_eq!(result.exit_code, 3);
    let error = result.error.as_ref().unwrap();
    assert_eq!(error.code, "auth.expired_token");
    assert!(!error.retryable);
    assert!(error.hint.is_some());

    let throttled = Failure::from_error_kind(e::ErrorKind::SlowDown, "slow");
    assert_eq!(throttled.exit, ExitCode::Retryable);
    assert!(throttled.error.retryable);

    let mut interrupted = RunResult::new("list");
    interrupted.fail(Failure::interrupted("stop"));
    assert_eq!(interrupted.status, Status::Interrupted);
    assert_eq!(interrupted.exit_code, 130);
    assert!(interrupted.error.unwrap().retryable);
}

#[test]
fn every_setup_error_kind_maps_to_exit_3() {
    for kind in [
        e::ErrorKind::MissingCredentials,
        e::ErrorKind::ExpiredToken,
        e::ErrorKind::InvalidAccessKey,
        e::ErrorKind::AccessDenied,
        e::ErrorKind::SignatureDoesNotMatch,
        e::ErrorKind::PermanentRedirect,
        e::ErrorKind::AuthHeaderMalformed,
        e::ErrorKind::MissingRegion,
        e::ErrorKind::NoSuchBucket,
        e::ErrorKind::InconsistentListing,
        e::ErrorKind::NotImplemented,
        e::ErrorKind::MalformedResponse,
        e::ErrorKind::BadRequest,
        e::ErrorKind::ClockSkew,
        e::ErrorKind::EndpointUnreachable,
    ] {
        assert!(kind.is_setup_error(), "kind {kind:?}");
        assert_eq!(Failure::from_error_kind(kind, "x").exit, ExitCode::Setup);
    }
}

#[test]
fn probe_overhead_warning_ignores_tiny_buckets_but_flags_large_probe_overhead() {
    let mut tiny = RunResult::new("list");
    tiny.stats = Some(Stats {
        objects: 2500,
        folders: 0,
        bytes: 1024,
        elapsed_secs: 0.2,
        throttled: 0,
        timeouts: 0,
        top_prefixes: Vec::new(),
        requests: 3,
        probes: 6,
        hedged: 0,
        head_requests: 0,
        segments: 1,
        avg_concurrency: 1.0,
        peak_concurrency: 1,
    });
    tiny.check_probe_overhead_warning();
    assert!(
        tiny.warnings.is_empty(),
        "tiny 3-page bucket with 6 probes must not emit warning: {:?}",
        tiny.warnings
    );

    let mut heavy = RunResult::new("list");
    heavy.stats = Some(Stats {
        objects: 5000,
        folders: 0,
        bytes: 2048,
        elapsed_secs: 0.5,
        throttled: 0,
        timeouts: 0,
        top_prefixes: Vec::new(),
        requests: 5,
        probes: 15,
        hedged: 0,
        head_requests: 0,
        segments: 1,
        avg_concurrency: 1.0,
        peak_concurrency: 1,
    });
    heavy.check_probe_overhead_warning();
    assert_eq!(heavy.warnings.len(), 1);
    assert!(heavy.warnings[0].contains("partitioning probes (15)"));
}
