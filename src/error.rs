use crate::stats::HttpStatusCodeTracker;
use std::sync::Arc;

// ── Typed error classification ─────────────────────────────

/// Exhaustive classification of listing and protocol errors.
///
/// Replaces ad-hoc `u8` errno matching with compiler-checked exhaustive
/// dispatch while preserving the numeric `u8` representation and stable
/// `s3tl.result/1` JSON error codes.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorKind {
    StreamTimeout = 0x01,
    ClientGeneric = 0x02,
    ClientConnectionTimeout = 0x03,
    MissingRegion = 0x04,
    MissingCredentials = 0x05,
    NoSuchBucket = 0x10,
    AccessDenied = 0x11,
    PermanentRedirect = 0x12,
    SignatureDoesNotMatch = 0x13,
    AuthHeaderMalformed = 0x14,
    SlowDown = 0x15,
    TooManyRequests = 0x16,
    InternalError = 0x17,
    ServiceUnavailable = 0x18,
    ExpiredToken = 0x19,
    InvalidAccessKey = 0x1a,
    InconsistentListing = 0x1b,
    EndpointUnreachable = 0x1c,
    NotImplemented = 0x1d,
    ClockSkew = 0x1e,
    Unknown = 0xff,
}

impl ErrorKind {
    #[inline]
    pub const fn as_errno(self) -> u8 {
        self as u8
    }

    pub const fn from_errno(errno: u8) -> Self {
        match errno {
            0x01 => Self::StreamTimeout,
            0x02 => Self::ClientGeneric,
            0x03 => Self::ClientConnectionTimeout,
            0x04 => Self::MissingRegion,
            0x05 => Self::MissingCredentials,
            0x10 => Self::NoSuchBucket,
            0x11 => Self::AccessDenied,
            0x12 => Self::PermanentRedirect,
            0x13 => Self::SignatureDoesNotMatch,
            0x14 => Self::AuthHeaderMalformed,
            0x15 => Self::SlowDown,
            0x16 => Self::TooManyRequests,
            0x17 => Self::InternalError,
            0x18 => Self::ServiceUnavailable,
            0x19 => Self::ExpiredToken,
            0x1a => Self::InvalidAccessKey,
            0x1b => Self::InconsistentListing,
            0x1c => Self::EndpointUnreachable,
            0x1d => Self::NotImplemented,
            0x1e => Self::ClockSkew,
            _ => Self::Unknown,
        }
    }

    /// Whether a segment should retry after this error rather than fail the run.
    pub const fn is_retryable(self) -> bool {
        match self {
            Self::StreamTimeout
            | Self::ClientGeneric
            | Self::ClientConnectionTimeout
            | Self::SlowDown
            | Self::TooManyRequests
            | Self::InternalError
            | Self::ServiceUnavailable => true,
            Self::MissingRegion
            | Self::MissingCredentials
            | Self::NoSuchBucket
            | Self::AccessDenied
            | Self::PermanentRedirect
            | Self::SignatureDoesNotMatch
            | Self::AuthHeaderMalformed
            | Self::ExpiredToken
            | Self::InvalidAccessKey
            | Self::InconsistentListing
            | Self::EndpointUnreachable
            | Self::NotImplemented
            | Self::ClockSkew
            | Self::Unknown => false,
        }
    }

    /// Permanent errors that mean the run's setup is wrong rather than a
    /// transient network or endpoint fault.
    pub const fn is_setup_error(self) -> bool {
        match self {
            Self::MissingRegion
            | Self::MissingCredentials
            | Self::NoSuchBucket
            | Self::AccessDenied
            | Self::PermanentRedirect
            | Self::SignatureDoesNotMatch
            | Self::AuthHeaderMalformed
            | Self::ExpiredToken
            | Self::InvalidAccessKey
            | Self::InconsistentListing
            | Self::EndpointUnreachable
            | Self::NotImplemented
            | Self::ClockSkew => true,
            Self::StreamTimeout
            | Self::ClientGeneric
            | Self::ClientConnectionTimeout
            | Self::SlowDown
            | Self::TooManyRequests
            | Self::InternalError
            | Self::ServiceUnavailable
            | Self::Unknown => false,
        }
    }

    /// Whether this error is the endpoint refusing load (back-pressure).
    pub const fn is_throttle(self) -> bool {
        matches!(self, Self::SlowDown | Self::TooManyRequests)
    }

    /// Human-readable classification name for logging and trace events.
    pub const fn as_name(self) -> &'static str {
        match self {
            Self::StreamTimeout => "StreamTimeout",
            Self::ClientGeneric => "ClientGeneric",
            Self::ClientConnectionTimeout => "ClientConnectionTimeout",
            Self::MissingRegion => "MissingRegion",
            Self::MissingCredentials => "MissingCredentials",
            Self::NoSuchBucket => "NoSuchBucket",
            Self::AccessDenied => "AccessDenied",
            Self::PermanentRedirect => "PermanentRedirect",
            Self::SignatureDoesNotMatch => "SignatureDoesNotMatch",
            Self::AuthHeaderMalformed => "AuthorizationHeaderMalformed",
            Self::SlowDown => "SlowDown",
            Self::TooManyRequests => "TooManyRequests",
            Self::InternalError => "InternalError",
            Self::ServiceUnavailable => "ServiceUnavailable",
            Self::ExpiredToken => "ExpiredToken",
            Self::InvalidAccessKey => "InvalidAccessKeyId",
            Self::InconsistentListing => "InconsistentListing",
            Self::EndpointUnreachable => "EndpointUnreachable",
            Self::NotImplemented => "NotImplemented",
            Self::ClockSkew => "RequestTimeTooSkewed",
            Self::Unknown => "Unknown",
        }
    }
}

pub const ERROR_S3_NEXT_STREAM_TIMEOUT: u8 = ErrorKind::StreamTimeout.as_errno();
pub const ERROR_S3_CLIENT_GENERIC: u8 = ErrorKind::ClientGeneric.as_errno();
pub const ERROR_S3_CLIENT_CONNECTION_TIMEOUT: u8 = ErrorKind::ClientConnectionTimeout.as_errno();
pub const ERROR_S3_MISSING_REGION: u8 = ErrorKind::MissingRegion.as_errno();
pub const ERROR_S3_MISSING_CREDENTIALS: u8 = ErrorKind::MissingCredentials.as_errno();
pub const ERROR_NO_BUCKET: u8 = ErrorKind::NoSuchBucket.as_errno();
pub const ERROR_ACCESS_DENIED: u8 = ErrorKind::AccessDenied.as_errno();
pub const ERROR_PERMANENT_REDIRECT: u8 = ErrorKind::PermanentRedirect.as_errno();
pub const ERROR_SIGNATURE_DOES_NOT_MATCH: u8 = ErrorKind::SignatureDoesNotMatch.as_errno();
pub const ERROR_AUTH_HEADER_MALFORMED: u8 = ErrorKind::AuthHeaderMalformed.as_errno();
pub const ERROR_SLOW_DOWN: u8 = ErrorKind::SlowDown.as_errno();
pub const ERROR_TOO_MANY_REQUESTS: u8 = ErrorKind::TooManyRequests.as_errno();
pub const ERROR_INTERNAL_ERROR: u8 = ErrorKind::InternalError.as_errno();
pub const ERROR_SERVICE_UNAVAILABLE: u8 = ErrorKind::ServiceUnavailable.as_errno();
pub const ERROR_EXPIRED_TOKEN: u8 = ErrorKind::ExpiredToken.as_errno();
pub const ERROR_INVALID_ACCESS_KEY: u8 = ErrorKind::InvalidAccessKey.as_errno();
pub const ERROR_INCONSISTENT_LISTING: u8 = ErrorKind::InconsistentListing.as_errno();
pub const ERROR_ENDPOINT_UNREACHABLE: u8 = ErrorKind::EndpointUnreachable.as_errno();
pub const ERROR_NOT_IMPLEMENTED: u8 = ErrorKind::NotImplemented.as_errno();
pub const ERROR_CLOCK_SKEW: u8 = ErrorKind::ClockSkew.as_errno();
pub const ERROR_UNKNOWN: u8 = ErrorKind::Unknown.as_errno();

/// Whether a segment should retry after this error rather than fail the run.
pub fn is_retryable(errno: u8) -> bool {
    ErrorKind::from_errno(errno).is_retryable()
}

/// Permanent errors that mean the run's setup is wrong — the bucket, the
/// credentials, or the endpoint/region — rather than the network or the
/// endpoint's health. Retrying the whole run cannot fix these.
pub fn is_setup_error(errno: u8) -> bool {
    ErrorKind::from_errno(errno).is_setup_error()
}

/// Error codes S3 and S3-compatible endpoints (and the gateways in front of
/// them) answer a request rate they refuse with.
pub const THROTTLE_CODES: &[&str] = &[
    "SlowDown",
    "SlowDownException",
    "TooManyRequests",
    "TooManyRequestsException",
    "ThrottlingException",
    "Throttling",
    "RequestLimitExceeded",
    "BandwidthLimitExceeded",
];

/// Whether a response refuses load: HTTP 429 or 503 (with or without a
/// body: a HEAD response or a gateway has none), or a throttle code. The
/// one rule for every request kind — listing pages, partitioning probes and
/// HeadObject — for the request window's back-off and `stats.throttled`.
pub fn is_throttle_response(code: Option<&str>, http_status: Option<u16>) -> bool {
    matches!(http_status, Some(429 | 503)) || code.is_some_and(|c| THROTTLE_CODES.contains(&c))
}

/// Whether this error is the endpoint refusing load, as opposed to failing.
/// Retry pacing keys on this: back-pressure deserves a longer pause than a
/// one-off internal error.
pub fn is_throttle(errno: u8) -> bool {
    ErrorKind::from_errno(errno).is_throttle()
}

// ── S3 error formatting ────────────────────────────────────

/// One-line summary of an [`S3Error`](crate::s3::S3Error): S3 error code,
/// message, and HTTP status, keeping logs bounded during discovery/retries.
pub fn concise_s3_error(err: &crate::s3::S3Error) -> String {
    err.to_string()
}

/// The innermost cause of an error, one line: "Connection refused (os error
/// 111)", "dns error: failed to lookup address information: ...", instead of
/// the Debug dump of every layer.
pub fn root_cause(err: &(dyn std::error::Error + 'static)) -> String {
    let mut cause = err;
    while let Some(next) = cause.source() {
        cause = next;
    }
    cause.to_string()
}

// ── FlatRuntimeError ──────────────────────────────────────

/// Flat runtime error with errno classification, retryable-vs-fatal
/// distinction, HTTP status code, and S3-compatible error details.
#[derive(Debug, Clone)]
pub struct FlatRuntimeError {
    errno: u8,
    errmsg: String,
    next_start: String,
    http_status_code: u16,
    /// S3 error code from response body or headers (e.g. "NoSuchBucket").
    pub s3_error_code: Option<String>,
    /// x-amz-request-id from response headers (or vendor equivalent).
    pub request_id: Option<String>,
    /// First 512 bytes of the error response body, if available.
    pub raw_body_excerpt: Option<String>,
}

impl FlatRuntimeError {
    pub fn new(errno: u8, errmsg: String, next_start: String) -> Self {
        Self {
            errno,
            errmsg,
            next_start,
            http_status_code: 0,
            s3_error_code: None,
            request_id: None,
            raw_body_excerpt: None,
        }
    }

    /// The key to resume from on retry. An empty value means "resume from the
    /// start of the segment's range" — the request omits `start-after` and lists
    /// from the segment's lower bound. Substituting a sentinel like "/" here
    /// would force a non-empty `start-after` on the root segment and silently
    /// skip real keys that sort before it (e.g. keys starting with `!`/`#`/`-`).
    pub fn next_start(&self) -> &str {
        &self.next_start
    }

    pub fn errno(&self) -> u8 {
        self.errno
    }

    /// One line naming what failed, for the operator: the S3 error code (or
    /// the classified name when the endpoint sent none), HTTP status, message.
    pub fn summary(&self) -> String {
        let code = self
            .s3_error_code
            .clone()
            .unwrap_or_else(|| errno_to_name(self.errno).to_string());
        if self.http_status_code != 0 {
            format!("{} (HTTP {}): {}", code, self.http_status_code, self.errmsg)
        } else {
            format!("{}: {}", code, self.errmsg)
        }
    }

    pub fn next_start_owned(&self) -> String {
        self.next_start.clone()
    }

    /// Returns `true` if this error is transient and the operation should be retried.
    /// The caller owns the retry budget and must cap retry attempts.
    pub fn continue_on_error(&self) -> bool {
        is_retryable(self.errno)
    }

    /// Returns `true` when the endpoint asked for a lower request rate,
    /// matching [`is_throttle_response`] (HTTP 429/503 or throttle code) so
    /// retry pacing agrees with the request window and `stats.throttled`.
    pub fn is_throttle(&self) -> bool {
        is_throttle(self.errno)
            || is_throttle_response(
                self.s3_error_code.as_deref(),
                (self.http_status_code != 0).then_some(self.http_status_code),
            )
    }

    /// Attach an HTTP status code for diagnostics.
    #[cfg(test)]
    pub fn with_http_status_code(mut self, code: u16) -> Self {
        self.http_status_code = code;
        self
    }

    /// Attach full S3-compatible error details: HTTP status, S3 error code,
    /// request ID, raw body excerpt, and record the status code.
    pub fn with_s3_error_details(
        mut self,
        code: u16,
        s3_err_code: Option<String>,
        req_id: Option<String>,
        body_excerpt: Option<String>,
        tracker: Arc<HttpStatusCodeTracker>,
    ) -> Self {
        if code != 0 {
            // Use blocking inc to avoid requiring a tokio runtime in
            // error-construction contexts.
            tracker.inc_sync(code);
        }
        self.http_status_code = code;
        self.s3_error_code = s3_err_code;
        self.request_id = req_id;
        self.raw_body_excerpt = body_excerpt;
        self
    }

    /// Returns `true` if this error is fatal (errno >= 0x10).
    #[cfg(test)]
    pub fn is_fatal(&self) -> bool {
        !self.continue_on_error()
    }
}

impl std::fmt::Display for FlatRuntimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "errno: {}, msg: {}, next_start: {}, http_status: {}",
            self.errno,
            self.errmsg,
            self.next_start(),
            self.http_status_code,
        )?;
        if let Some(ref code) = self.s3_error_code {
            write!(f, ", s3_error_code: {}", code)?;
        }
        if let Some(ref req_id) = self.request_id {
            write!(f, ", request_id: {}", req_id)?;
        }
        Ok(())
    }
}

impl std::error::Error for FlatRuntimeError {}

// ── Error code → name mapping ─────────────────────────────

/// What the run line says when no credential provider in the SDK's default
/// chain produced credentials. The SDK's own error is a multi-line dump of
/// every provider it tried.
pub const MISSING_CREDENTIALS_MESSAGE: &str = "no AWS credentials found: the SDK tried the \
     environment (AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY), AWS_PROFILE and the shared \
     config files, web identity, and container / instance metadata";

/// Whether a request failed before it was sent because the SDK's credential
/// chain produced no credentials. The SDK reports that as a dispatch failure
/// (a connector error), which reads like a network problem and was retried
/// for minutes; it is a setup error. Matched by the error type's name
/// anywhere in the source chain, as the region check matches its message.
pub fn is_missing_credentials(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(err);
    while let Some(e) = current {
        if format!("{:?}", e).starts_with("CredentialsNotLoaded") {
            return true;
        }
        current = e.source();
    }
    false
}

/// Return a human-readable S3 error classification for logging/trace.
pub fn errno_to_name(errno: u8) -> &'static str {
    ErrorKind::from_errno(errno).as_name()
}

/// Map an S3 error code string to the closest errno constant.
pub fn s3_error_code_to_errno(code: Option<&str>) -> u8 {
    match code {
        Some("NoSuchBucket") => ERROR_NO_BUCKET,
        Some("AccessDenied") | Some("AllAccessDisabled") | Some("AccountProblem") => {
            ERROR_ACCESS_DENIED
        }
        Some("ExpiredToken") | Some("InvalidToken") | Some("TokenRefreshRequired") => {
            ERROR_EXPIRED_TOKEN
        }
        Some("InvalidAccessKeyId") => ERROR_INVALID_ACCESS_KEY,
        Some("PermanentRedirect") => ERROR_PERMANENT_REDIRECT,
        Some("SignatureDoesNotMatch") => ERROR_SIGNATURE_DOES_NOT_MATCH,
        Some("AuthorizationHeaderMalformed") => ERROR_AUTH_HEADER_MALFORMED,
        Some("SlowDown") | Some("SlowDownException") => ERROR_SLOW_DOWN,
        Some(code) if THROTTLE_CODES.contains(&code) => ERROR_TOO_MANY_REQUESTS,
        Some("InternalError") | Some("InternalFailure") => ERROR_INTERNAL_ERROR,
        Some("ServiceUnavailable") | Some("RequestTimeout") => ERROR_SERVICE_UNAVAILABLE,
        Some("NotImplemented") => ERROR_NOT_IMPLEMENTED,
        Some("RequestTimeTooSkewed") => ERROR_CLOCK_SKEW,
        _ => ERROR_UNKNOWN,
    }
}

/// Classify a service error by its S3 error code, falling back on the HTTP
/// status when the code is missing or unrecognised.  A 502/503/504 from a
/// load balancer or proxy in front of the endpoint carries an HTML or empty
/// body — no S3 `Code` — and a vendor may name its throttle differently; by
/// code alone both classified as `ERROR_UNKNOWN`, which is fatal, so one such
/// response ended a run the status line said was temporary.
pub fn service_error_errno(code: Option<&str>, http_status: u16) -> u8 {
    match s3_error_code_to_errno(code) {
        ERROR_UNKNOWN => match http_status {
            429 => ERROR_TOO_MANY_REQUESTS,
            // 408 (request timeout) and 503 come from the endpoint or a proxy
            // in front of it and pass on retry.
            408 | 503 => ERROR_SERVICE_UNAVAILABLE,
            // 501/505 say the request itself is unsupported; retrying cannot
            // help (and it is the endpoint's setup, not a network fault).
            // Every other 5xx without an S3 code — 500/502/504, 507, and
            // the CDN range 520-524 in front of R2 or MinIO — is a
            // server-side failure worth retrying, not a reason to end the run
            // on first sight.
            501 | 505 => ERROR_NOT_IMPLEMENTED,
            500..=599 => ERROR_INTERNAL_ERROR,
            // A refusal without an S3 code (a HEAD response, a proxy) is
            // still a refusal: setup, not a network failure.
            301 | 307 | 308 => ERROR_PERMANENT_REDIRECT,
            401 | 403 => ERROR_ACCESS_DENIED,
            404 => ERROR_NO_BUCKET,
            _ => ERROR_UNKNOWN,
        },
        errno => errno,
    }
}

// ── Tests ──────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn throttles_are_read_alike_for_every_request_kind() {
        // Status alone: a HEAD or a gateway answers 429/503 without a body.
        assert!(is_throttle_response(None, Some(429)));
        assert!(is_throttle_response(None, Some(503)));
        // Codes alone, or with an unusual status.
        for code in THROTTLE_CODES {
            assert!(is_throttle_response(Some(code), Some(400)), "{code}");
            assert!(is_throttle(s3_error_code_to_errno(Some(code))), "{code}");
        }
        assert!(!is_throttle_response(Some("AccessDenied"), Some(403)));
        assert!(!is_throttle_response(None, Some(500)));
        assert!(!is_throttle_response(None, None));
    }

    #[test]
    fn test_service_error_errno_falls_back_on_http_status() {
        // Unsupported requests and a skewed clock are setup, not retried.
        for (code, status) in [(Some("NotImplemented"), 501), (None, 501), (None, 505)] {
            let errno = service_error_errno(code, status);
            assert_eq!(errno, ERROR_NOT_IMPLEMENTED);
            assert!(is_setup_error(errno) && !is_retryable(errno));
        }
        let skew = service_error_errno(Some("RequestTimeTooSkewed"), 403);
        assert_eq!(skew, ERROR_CLOCK_SKEW);
        assert!(is_setup_error(skew) && !is_retryable(skew));
        // A recognised S3 code wins over the status.
        assert_eq!(
            service_error_errno(Some("NoSuchBucket"), 503),
            ERROR_NO_BUCKET
        );
        // Codeless gateway errors and vendor throttles are transient.
        assert_eq!(service_error_errno(None, 503), ERROR_SERVICE_UNAVAILABLE);
        assert_eq!(service_error_errno(None, 502), ERROR_INTERNAL_ERROR);
        assert_eq!(
            service_error_errno(Some("Throttled"), 429),
            ERROR_TOO_MANY_REQUESTS
        );
        assert!(is_throttle(service_error_errno(None, 429)));
        for status in [408, 500, 502, 503, 504, 507, 520, 522, 524] {
            assert!(is_retryable(service_error_errno(None, status)), "{status}");
        }
        for status in [501, 505] {
            assert!(!is_retryable(service_error_errno(None, status)), "{status}");
        }
        // Anything else stays unknown and fatal.
        assert_eq!(service_error_errno(Some("Weird"), 400), ERROR_UNKNOWN);
        assert!(!is_retryable(service_error_errno(None, 403)));
    }

    #[test]
    fn test_flat_error_retryable() {
        // Generic low error codes (not stream timeout) should be retryable.
        let err = FlatRuntimeError::new(ERROR_S3_CLIENT_GENERIC, "generic".into(), "key-42".into());
        assert!(err.continue_on_error());
        assert!(err.continue_on_error());
        assert!(!err.is_fatal());
    }

    #[test]
    fn test_stream_timeout_is_retryable_with_external_budget() {
        // Stream timeouts are transient, but the caller must enforce max_attempts.
        let err = FlatRuntimeError::new(
            ERROR_S3_NEXT_STREAM_TIMEOUT,
            "timeout".into(),
            "key-42".into(),
        );
        assert!(
            err.continue_on_error(),
            "stream timeout should be retryable within the caller's retry budget"
        );
        assert!(err.continue_on_error());
        assert!(!err.is_fatal());
    }

    #[test]
    fn test_flat_error_fatal() {
        let err = FlatRuntimeError::new(ERROR_NO_BUCKET, "no bucket".into(), "".into());
        assert!(!err.continue_on_error());
        assert!(err.is_fatal());
    }

    #[test]
    fn test_flat_error_with_s3_details() {
        let tracker = Arc::new(HttpStatusCodeTracker::new());
        let err = FlatRuntimeError::new(ERROR_ACCESS_DENIED, "access denied".into(), "/".into())
            .with_s3_error_details(
                403,
                Some("AccessDenied".into()),
                Some("req-abc-123".into()),
                Some("<Error><Code>AccessDenied</Code></Error>".into()),
                tracker,
            );

        assert_eq!(err.http_status_code, 403);
        assert_eq!(err.s3_error_code.as_deref(), Some("AccessDenied"));
        assert_eq!(err.request_id.as_deref(), Some("req-abc-123"));
        assert!(err.raw_body_excerpt.is_some());
        assert!(err.is_fatal());
    }

    #[test]
    fn test_transient_server_conditions_are_retryable() {
        // These four are the endpoint asking for less load or reporting a
        // temporary fault. They sit above ERROR_NO_BUCKET numerically, and the
        // old `errno < ERROR_NO_BUCKET` test therefore treated a bucket saying
        // "slow down" like a bucket that does not exist.
        for errno in [
            ERROR_SLOW_DOWN,
            ERROR_TOO_MANY_REQUESTS,
            ERROR_INTERNAL_ERROR,
            ERROR_SERVICE_UNAVAILABLE,
        ] {
            assert!(
                is_retryable(errno),
                "{} must be retryable",
                errno_to_name(errno)
            );
        }
    }

    #[test]
    fn test_permanent_conditions_are_not_retryable() {
        for errno in [
            ERROR_NO_BUCKET,
            ERROR_ACCESS_DENIED,
            ERROR_PERMANENT_REDIRECT,
            ERROR_SIGNATURE_DOES_NOT_MATCH,
            ERROR_AUTH_HEADER_MALFORMED,
            ERROR_UNKNOWN,
        ] {
            assert!(
                !is_retryable(errno),
                "{} must not be retried",
                errno_to_name(errno)
            );
        }
    }

    #[test]
    fn test_client_transients_stay_retryable() {
        for errno in [
            ERROR_S3_NEXT_STREAM_TIMEOUT,
            ERROR_S3_CLIENT_GENERIC,
            ERROR_S3_CLIENT_CONNECTION_TIMEOUT,
        ] {
            assert!(is_retryable(errno));
        }
    }

    #[test]
    fn test_only_rate_signals_count_as_throttle() {
        assert!(is_throttle(ERROR_SLOW_DOWN));
        assert!(is_throttle(ERROR_TOO_MANY_REQUESTS));
        // Retryable, but not back-pressure: pacing treats them differently.
        assert!(!is_throttle(ERROR_INTERNAL_ERROR));
        assert!(!is_throttle(ERROR_SERVICE_UNAVAILABLE));
        assert!(!is_throttle(ERROR_S3_NEXT_STREAM_TIMEOUT));
    }

    #[test]
    fn test_errno_to_name() {
        assert_eq!(errno_to_name(ERROR_NO_BUCKET), "NoSuchBucket");
        assert_eq!(errno_to_name(ERROR_SLOW_DOWN), "SlowDown");
        assert_eq!(
            errno_to_name(ERROR_SERVICE_UNAVAILABLE),
            "ServiceUnavailable"
        );
        assert_eq!(errno_to_name(0xfe), "Unknown");
    }

    #[test]
    fn test_s3_error_code_to_errno() {
        assert_eq!(
            s3_error_code_to_errno(Some("NoSuchBucket")),
            ERROR_NO_BUCKET
        );
        assert_eq!(
            s3_error_code_to_errno(Some("AccessDenied")),
            ERROR_ACCESS_DENIED
        );
        assert_eq!(s3_error_code_to_errno(Some("SlowDown")), ERROR_SLOW_DOWN);
        assert_eq!(
            s3_error_code_to_errno(Some("ThrottlingException")),
            ERROR_TOO_MANY_REQUESTS
        );
        assert_eq!(
            s3_error_code_to_errno(Some("InternalError")),
            ERROR_INTERNAL_ERROR
        );
        assert_eq!(
            s3_error_code_to_errno(Some("ServiceUnavailable")),
            ERROR_SERVICE_UNAVAILABLE
        );
        assert_eq!(s3_error_code_to_errno(Some("WeirdError")), ERROR_UNKNOWN);
        assert_eq!(s3_error_code_to_errno(None), ERROR_UNKNOWN);
    }

    #[test]
    fn test_flat_error_empty_next_start_stays_empty() {
        // Empty must stay empty (resume from the segment start), not "/" — a
        // sentinel would skip keys sorting before it on the root segment.
        let err = FlatRuntimeError::new(ERROR_UNKNOWN, "msg".into(), "".into());
        assert_eq!(err.next_start(), "");
        assert_eq!(err.next_start_owned(), "");
    }

    #[test]
    fn test_flat_error_next_start_preserved() {
        let err = FlatRuntimeError::new(ERROR_UNKNOWN, "msg".into(), "prefix/obj".into());
        assert_eq!(err.next_start(), "prefix/obj");
    }

    #[test]
    fn test_flat_error_display() {
        let _err = FlatRuntimeError::new(
            ERROR_NO_BUCKET,
            "The bucket does not exist".into(),
            "/".into(),
        )
        .with_http_status_code(404);
        // s3_error_code defaults to None — make sure that it shows.
        let err = FlatRuntimeError {
            errno: ERROR_NO_BUCKET,
            errmsg: "The bucket does not exist".into(),
            next_start: "/".into(),
            http_status_code: 404,
            s3_error_code: Some("NoSuchBucket".into()),
            request_id: Some("rid-1".into()),
            raw_body_excerpt: None,
        };
        let display = format!("{}", err);
        assert!(display.contains("404"));
        assert!(display.contains("NoSuchBucket"));
        assert!(display.contains("rid-1"));
    }

    #[test]
    fn test_flat_error_bare_503_uses_throttle_backoff() {
        let bare_503 = FlatRuntimeError::new(
            ERROR_SERVICE_UNAVAILABLE,
            "Service Unavailable".into(),
            "".into(),
        )
        .with_http_status_code(503);
        assert!(bare_503.is_throttle());

        let bare_500 =
            FlatRuntimeError::new(ERROR_INTERNAL_ERROR, "Internal Error".into(), "".into())
                .with_http_status_code(500);
        assert!(!bare_500.is_throttle());
    }
}
