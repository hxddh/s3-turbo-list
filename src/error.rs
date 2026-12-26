use crate::stats::HttpStatusCodeTracker;
use std::sync::Arc;

// ── Typed error classification ─────────────────────────────

/// Exhaustive classification of listing and protocol errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorKind {
    StreamTimeout,
    ClientGeneric,
    ClientConnectionTimeout,
    MissingRegion,
    MissingCredentials,
    NoSuchBucket,
    AccessDenied,
    PermanentRedirect,
    SignatureDoesNotMatch,
    AuthHeaderMalformed,
    SlowDown,
    TooManyRequests,
    InternalError,
    ServiceUnavailable,
    ExpiredToken,
    InvalidAccessKey,
    InconsistentListing,
    PaginationBroken,
    EndpointUnreachable,
    TlsError,
    CredentialsProvider,
    CredentialsTransient,
    NotImplemented,
    MalformedResponse,
    BadRequest,
    ClockSkew,
    Unknown,
}

impl ErrorKind {
    /// Whether a segment should retry after this error rather than fail the run.
    pub const fn is_retryable(self) -> bool {
        match self {
            Self::StreamTimeout
            | Self::ClientGeneric
            | Self::ClientConnectionTimeout
            | Self::SlowDown
            | Self::TooManyRequests
            | Self::InternalError
            | Self::ServiceUnavailable
            | Self::CredentialsTransient => true,
            Self::MissingRegion
            | Self::MissingCredentials
            | Self::NoSuchBucket
            | Self::AccessDenied
            | Self::CredentialsProvider
            | Self::PermanentRedirect
            | Self::SignatureDoesNotMatch
            | Self::AuthHeaderMalformed
            | Self::ExpiredToken
            | Self::InvalidAccessKey
            | Self::InconsistentListing
            | Self::PaginationBroken
            | Self::EndpointUnreachable
            | Self::TlsError
            | Self::NotImplemented
            | Self::MalformedResponse
            | Self::BadRequest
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
            | Self::CredentialsProvider
            | Self::PermanentRedirect
            | Self::SignatureDoesNotMatch
            | Self::AuthHeaderMalformed
            | Self::ExpiredToken
            | Self::InvalidAccessKey
            | Self::InconsistentListing
            | Self::PaginationBroken
            | Self::EndpointUnreachable
            | Self::TlsError
            | Self::NotImplemented
            | Self::MalformedResponse
            | Self::BadRequest
            | Self::ClockSkew => true,
            Self::StreamTimeout
            | Self::ClientGeneric
            | Self::ClientConnectionTimeout
            | Self::SlowDown
            | Self::TooManyRequests
            | Self::InternalError
            | Self::ServiceUnavailable
            | Self::CredentialsTransient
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
            Self::CredentialsProvider => "CredentialsProviderError",
            Self::CredentialsTransient => "CredentialsRefreshTransient",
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
            Self::PaginationBroken => "PaginationBroken",
            Self::EndpointUnreachable => "EndpointUnreachable",
            Self::TlsError => "TlsError",
            Self::NotImplemented => "NotImplemented",
            Self::MalformedResponse => "MalformedResponse",
            Self::BadRequest => "BadRequest",
            Self::ClockSkew => "RequestTimeTooSkewed",
            Self::Unknown => "Unknown",
        }
    }

    /// Map an S3 error code string to the closest [`ErrorKind`].
    pub fn from_s3_code(code: Option<&str>) -> Self {
        match code {
            Some("NoSuchBucket") | Some("InvalidBucketName") => Self::NoSuchBucket,
            Some("AccessDenied") | Some("AllAccessDisabled") | Some("AccountProblem") => {
                Self::AccessDenied
            }
            Some("ExpiredToken")
            | Some("ExpiredTokenException")
            | Some("InvalidToken")
            | Some("TokenRefreshRequired") => Self::ExpiredToken,
            Some("InvalidAccessKeyId") => Self::InvalidAccessKey,
            Some("PermanentRedirect") | Some("TemporaryRedirect") => Self::PermanentRedirect,
            Some("SignatureDoesNotMatch") => Self::SignatureDoesNotMatch,
            Some("AuthorizationHeaderMalformed") => Self::AuthHeaderMalformed,
            Some("SlowDown") | Some("SlowDownException") => Self::SlowDown,
            Some(c) if THROTTLE_CODES.contains(&c) => Self::TooManyRequests,
            Some("InternalError") | Some("InternalFailure") => Self::InternalError,
            Some("ServiceUnavailable") | Some("RequestTimeout") => Self::ServiceUnavailable,
            Some("NotImplemented") | Some("NotSupported") | Some("MethodNotAllowed") => {
                Self::NotImplemented
            }
            Some("InvalidArgument")
            | Some("InvalidRequest")
            | Some("BadRequest")
            | Some("AuthorizationQueryParametersError")
            | Some("MalformedXML") => Self::BadRequest,
            Some("RequestTimeTooSkewed") => Self::ClockSkew,
            _ => Self::Unknown,
        }
    }

    /// Classify a service error by its S3 error code, falling back on HTTP
    /// status when the code is missing or unrecognised. Bare HTTP 429/503 map
    /// directly to throttle kinds, consistent with [`is_throttle_response`].
    pub fn from_service_response(code: Option<&str>, http_status: u16) -> Self {
        match Self::from_s3_code(code) {
            Self::Unknown => match http_status {
                429 => Self::TooManyRequests,
                503 => Self::SlowDown,
                408 => Self::ServiceUnavailable,
                405 | 501 | 505 => Self::NotImplemented,
                500..=599 => Self::InternalError,
                301 | 307 | 308 => Self::PermanentRedirect,
                400 => Self::BadRequest,
                401 | 403 => Self::AccessDenied,
                404 => Self::NoSuchBucket,
                _ => Self::Unknown,
            },
            kind => kind,
        }
    }
}

/// Error codes S3 and S3-compatible endpoints (and gateways) answer a refused rate with.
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

/// Whether a response refuses load: HTTP 429 or 503 (with or without a body),
/// or a throttle S3 error code.
pub fn is_throttle_response(code: Option<&str>, http_status: Option<u16>) -> bool {
    matches!(http_status, Some(429 | 503)) || code.is_some_and(|c| THROTTLE_CODES.contains(&c))
}

/// Message shown when no credential provider in the default AWS chain produced credentials.
pub const MISSING_CREDENTIALS_MESSAGE: &str = "no AWS credentials found: tried environment \
     (AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY), AWS_PROFILE and shared config files, \
     SSO, web identity, and container / instance metadata (pass --no-sign-request for public buckets)";

// ── FlatRuntimeError ──────────────────────────────────────

/// Listing runtime error with typed [`ErrorKind`], HTTP status, and S3 details.
#[derive(Debug, Clone)]
pub struct FlatRuntimeError {
    kind: ErrorKind,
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
    pub fn new(kind: ErrorKind, errmsg: String, next_start: String) -> Self {
        Self {
            kind,
            errmsg,
            next_start,
            http_status_code: 0,
            s3_error_code: None,
            request_id: None,
            raw_body_excerpt: None,
        }
    }

    pub fn next_start(&self) -> &str {
        &self.next_start
    }

    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// One line naming what failed: the S3 error code (or classified name),
    /// HTTP status, and message.
    pub fn summary(&self) -> String {
        let code = self
            .s3_error_code
            .clone()
            .unwrap_or_else(|| self.kind.as_name().to_string());
        if self.http_status_code != 0 {
            format!("{} (HTTP {}): {}", code, self.http_status_code, self.errmsg)
        } else {
            format!("{}: {}", code, self.errmsg)
        }
    }

    pub fn next_start_owned(&self) -> String {
        self.next_start.clone()
    }

    /// Whether this error is transient and the segment should retry.
    pub fn continue_on_error(&self) -> bool {
        self.kind.is_retryable()
    }

    /// Whether the endpoint asked for a lower request rate.
    pub fn is_throttle(&self) -> bool {
        self.kind.is_throttle()
            || is_throttle_response(
                self.s3_error_code.as_deref(),
                (self.http_status_code != 0).then_some(self.http_status_code),
            )
    }

    pub fn with_s3_error_details(
        mut self,
        code: u16,
        s3_err_code: Option<String>,
        req_id: Option<String>,
        body_excerpt: Option<String>,
        tracker: Arc<HttpStatusCodeTracker>,
    ) -> Self {
        if code != 0 {
            tracker.inc_sync(code);
        }
        self.http_status_code = code;
        self.s3_error_code = s3_err_code;
        self.request_id = req_id;
        self.raw_body_excerpt = body_excerpt;
        self
    }
}

impl std::fmt::Display for FlatRuntimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "kind: {}, msg: {}, next_start: {}, http_status: {}",
            self.kind.as_name(),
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

#[cfg(test)]
#[path = "error_tests.rs"]
mod tests;
