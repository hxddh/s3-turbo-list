use super::*;

trait FlatRuntimeErrorTestExt {
    fn with_http_status_code(self, code: u16) -> Self;
    fn is_fatal(&self) -> bool;
}

impl FlatRuntimeErrorTestExt for FlatRuntimeError {
    fn with_http_status_code(mut self, code: u16) -> Self {
        self.http_status_code = code;
        self
    }
    fn is_fatal(&self) -> bool {
        !self.continue_on_error()
    }
}

#[test]
fn throttle_response_is_consistent_with_error_kind() {
    assert!(is_throttle_response(None, Some(429)));
    assert!(is_throttle_response(None, Some(503)));
    assert!(ErrorKind::from_service_response(None, 429).is_throttle());
    assert!(ErrorKind::from_service_response(None, 503).is_throttle());
    assert!(is_throttle_response(Some("SlowDown"), Some(200)));
    assert!(is_throttle_response(Some("RequestLimitExceeded"), None));
    assert!(!is_throttle_response(Some("InternalError"), Some(500)));
    assert!(!is_throttle_response(Some("AccessDenied"), Some(403)));
}

#[test]
fn service_response_falls_back_on_http_status() {
    assert_eq!(
        ErrorKind::from_service_response(Some("NoSuchBucket"), 503),
        ErrorKind::NoSuchBucket
    );
    assert_eq!(
        ErrorKind::from_service_response(None, 429),
        ErrorKind::TooManyRequests
    );
    assert_eq!(
        ErrorKind::from_service_response(None, 503),
        ErrorKind::SlowDown
    );
    assert_eq!(
        ErrorKind::from_service_response(None, 408),
        ErrorKind::ServiceUnavailable
    );
    for status in [408, 500, 502, 503, 504, 507, 520, 522, 524] {
        assert!(
            ErrorKind::from_service_response(None, status).is_retryable(),
            "HTTP {status} should retry"
        );
    }
    for status in [301, 307, 308, 400, 401, 403, 404, 405, 501, 505] {
        let k = ErrorKind::from_service_response(None, status);
        assert!(!k.is_retryable(), "HTTP {status} should not retry");
        assert!(k.is_setup_error(), "HTTP {status} should be a setup error");
    }
    assert_eq!(
        ErrorKind::from_service_response(None, 400),
        ErrorKind::BadRequest
    );
    assert_eq!(
        ErrorKind::from_service_response(None, 405),
        ErrorKind::NotImplemented
    );
    assert_eq!(
        ErrorKind::from_service_response(Some("InvalidBucketName"), 400),
        ErrorKind::NoSuchBucket
    );
    assert_eq!(
        ErrorKind::from_service_response(None, 418),
        ErrorKind::Unknown
    );
}

#[test]
fn flat_error_retryable_and_fatal() {
    let retry = FlatRuntimeError::new(ErrorKind::SlowDown, "slow".into(), "k/1".into());
    assert!(retry.continue_on_error());
    assert!(!retry.is_fatal());
    assert!(retry.is_throttle());

    let fatal = FlatRuntimeError::new(ErrorKind::NoSuchBucket, "missing".into(), "".into());
    assert!(!fatal.continue_on_error());
    assert!(fatal.is_fatal());

    let bare_503 = FlatRuntimeError::new(ErrorKind::ServiceUnavailable, "503".into(), "".into())
        .with_http_status_code(503);
    assert!(bare_503.is_throttle());
}

#[test]
fn temporary_redirect_maps_to_non_retryable_permanent_redirect() {
    let kind = ErrorKind::from_s3_code(Some("TemporaryRedirect"));
    assert_eq!(kind, ErrorKind::PermanentRedirect);
    assert!(!kind.is_retryable());
    assert!(kind.is_setup_error());
    assert_eq!(
        ErrorKind::from_service_response(Some("TemporaryRedirect"), 307),
        ErrorKind::PermanentRedirect
    );
}
