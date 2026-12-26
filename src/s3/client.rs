//! Direct typed S3 client over [`S3Transport`], [`CredentialsCache`],
//! [`SigV4Signer`], and streaming [`xml`](super::xml) parsers.

use crate::s3::credentials::{
    Credentials, CredentialsCache, CredentialsProvider, CredsError, CredsFuture,
};
use crate::s3::endpoint::BucketEndpoint;
use crate::s3::pool::{OriginPool, PooledBody, RawResponse, S3Transport, TransportError};
use crate::s3::sigv4::{EMPTY_PAYLOAD_SHA256, ExtraHeader, SigV4Signer, build_path_and_query};
use crate::s3::xml::{
    CompleteMultipartOutcome, CompleteMultipartStreamParser, ListV2Page, ListV2StreamParser,
    ListVersionsPage, ListVersionsStreamParser, parse_create_session_xml, parse_error_xml,
    parse_upload_id_xml,
};
use bytes::Bytes;
use http::header::{AUTHORIZATION, CONTENT_TYPE, HeaderName, HeaderValue, USER_AGENT};
use http::uri::PathAndQuery;
use http::{HeaderMap, Method};
use http_body_util::BodyExt;
use hyper_util::client::proxy::matcher::Intercept;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

const MAX_SMALL_BODY_BYTES: usize = 64 * 1024;
/// Stop draining error bodies once we've read past 256 KiB (prevents a broken
/// proxy returning a multi-MiB HTML error page from stalling until timeout).
const MAX_ERROR_DRAIN_BYTES: usize = 256 * 1024;
const ERROR_EXCERPT_BYTES: usize = 512;
const OFFLOAD_SHA256_MIN_BYTES: usize = 256 * 1024;

static H_AMZ_DATE: HeaderName = HeaderName::from_static("x-amz-date");
static H_AMZ_CONTENT_SHA256: HeaderName = HeaderName::from_static("x-amz-content-sha256");
static H_AMZ_SECURITY_TOKEN: HeaderName = HeaderName::from_static("x-amz-security-token");
static H_AMZ_S3SESSION_TOKEN: HeaderName = HeaderName::from_static("x-amz-s3session-token");
static H_AMZ_CREATE_SESSION_MODE: HeaderName = HeaderName::from_static("x-amz-create-session-mode");
static H_AMZ_CHECKSUM_MODE: HeaderName = HeaderName::from_static("x-amz-checksum-mode");
static V_USER_AGENT: HeaderValue =
    HeaderValue::from_static(concat!("s3tl/", env!("CARGO_PKG_VERSION")));
static V_CHECKSUM_ENABLED: HeaderValue = HeaderValue::from_static("ENABLED");
static V_EMPTY_SHA256: HeaderValue = HeaderValue::from_static(EMPTY_PAYLOAD_SHA256);

/// Shared runtime state across all `S3Client` instances of a run: one TLS
/// config, one DNS cache, one connection pool, and one credential cache.
#[derive(Clone, Debug)]
pub struct S3Shared {
    pub transport: S3Transport,
    pub credentials: Arc<CredentialsCache>,
    pub default_region: Option<String>,
    pub no_sign_request: bool,
}

/// Resolve the ambient signing region strictly from local sources
/// (non-blank `AWS_REGION` / `AWS_DEFAULT_REGION` and `~/.aws/config` profile)
/// without hitting the EC2 IMDS network endpoint.
pub fn resolve_local_region_blocking() -> Option<String> {
    crate::s3::credentials::resolve_local_region()
}

impl S3Shared {
    /// Load TLS root certificates (honoring `AWS_CA_BUNDLE` and active profile
    /// `ca_bundle`), AWS credentials (skipped when `no_sign_request` is true),
    /// and local default region. Fails fast if an explicitly configured CA
    /// bundle cannot be read or contains no valid PEM certificates.
    pub async fn try_from_env_with_options(
        connect_timeout: Duration,
        aws_region_hint: Option<&str>,
        no_sign_request: bool,
    ) -> Result<Self, String> {
        let transport = tokio::task::spawn_blocking(move || S3Transport::try_new(connect_timeout))
            .await
            .map_err(|e| format!("TLS initialization task failed: {e}"))??;
        let default_region = resolve_local_region_blocking();
        let credentials = if no_sign_request {
            Arc::new(CredentialsCache::new(None))
        } else {
            let sanitized_hint = aws_region_hint
                .map(str::trim)
                .filter(|r| !r.is_empty() && super::endpoint::validate_region(r).is_ok())
                .map(str::to_string);
            let sts_region = default_region
                .clone()
                .or(sanitized_hint)
                .unwrap_or_else(|| "us-east-1".to_string());
            let provider =
                crate::s3::credentials::default_credentials_provider(transport.clone(), sts_region);
            Arc::new(CredentialsCache::new(provider))
        };
        let mut shared = Self::from_parts(transport, credentials, default_region);
        shared.no_sign_request = no_sign_request;
        Ok(shared)
    }

    /// Construct shared S3 state from explicit transport, credentials, and default region.
    pub fn from_parts(
        transport: S3Transport,
        credentials: Arc<CredentialsCache>,
        default_region: Option<String>,
    ) -> Self {
        Self {
            transport,
            credentials,
            default_region,
            no_sign_request: false,
        }
    }
}

/// Typed error returned by every [`S3Client`] operation.
#[derive(Debug, Clone)]
pub enum S3Error {
    /// The endpoint returned a non-2xx HTTP status (or an embedded S3 `<Error>`).
    Service {
        status: u16,
        code: Option<String>,
        message: Option<String>,
        request_id: Option<String>,
        request_id_2: Option<String>,
        bucket_region: Option<String>,
        body_excerpt: Option<String>,
        has_s3_headers: bool,
    },
    /// No AWS credentials were found in any provider.
    MissingCredentials(String),
    /// A credential provider failed permanently (configuration or refusal).
    Credentials(String),
    /// A credential provider failed transiently (e.g. IMDS/STS timeout or 5xx).
    CredentialsTransient(String),
    /// Non-retryable proxy configuration or authentication failure (e.g. 407, socks5).
    ProxyConfig(String),
    /// Non-retryable TLS certificate hostname mismatch (`NotValidForName` / `UnrecognisedName`).
    TlsHostnameMismatch(String),
    /// Non-retryable TLS certificate, SNI, or handshake configuration failure.
    Tls(String),
    /// Non-retryable malformed HTTP request construction error.
    InvalidRequest(String),
    /// Endpoint returned an HTTP 200 XML body with an unexpected root element
    /// (e.g. `<ListBucketResult>` in response to `?versions`).
    UnsupportedResponse(String),
    /// Endpoint returned a complete HTTP 200 response with syntactically or
    /// semantically invalid XML (e.g. illegal char ref, negative `<Size>`, bad timestamp).
    MalformedResponse(String),
    /// Connect, DNS, TLS, or read timed out.
    Timeout(String),
    /// DNS hostname lookup failed (NXDOMAIN / unresolvable host).
    DnsNotFound(String),
    /// TCP connect failed (endpoint unreachable).
    Connect(String),
    /// Transient TLS, proxy, or HTTP stream transport error.
    Transport(String),
    /// Response XML was truncated or empty at EOF (retryable transport/proxy issue).
    XmlParse(String),
}

impl std::fmt::Display for S3Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            S3Error::Service {
                status,
                code,
                message,
                ..
            } => match (code.as_deref(), message.as_deref()) {
                (Some(c), Some(m)) if !m.is_empty() => write!(f, "{c}: {m} (HTTP {status})"),
                (Some(c), _) => write!(f, "{c} (HTTP {status})"),
                (None, Some(m)) if !m.is_empty() => write!(f, "{m} (HTTP {status})"),
                (None, _) => write!(f, "HTTP {status}"),
            },
            S3Error::MissingCredentials(m)
            | S3Error::Credentials(m)
            | S3Error::CredentialsTransient(m)
            | S3Error::ProxyConfig(m)
            | S3Error::TlsHostnameMismatch(m)
            | S3Error::Tls(m)
            | S3Error::InvalidRequest(m)
            | S3Error::UnsupportedResponse(m)
            | S3Error::MalformedResponse(m)
            | S3Error::Timeout(m)
            | S3Error::DnsNotFound(m)
            | S3Error::Connect(m)
            | S3Error::Transport(m)
            | S3Error::XmlParse(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for S3Error {}

impl S3Error {
    pub fn http_status(&self) -> Option<u16> {
        match self {
            S3Error::Service { status, .. } => Some(*status),
            _ => None,
        }
    }

    pub fn code(&self) -> Option<&str> {
        match self {
            S3Error::Service { code, .. } => code.as_deref(),
            _ => None,
        }
    }

    pub fn bucket_region(&self) -> Option<&str> {
        match self {
            S3Error::Service { bucket_region, .. } => bucket_region.as_deref(),
            _ => None,
        }
    }

    pub fn is_timeout(&self) -> bool {
        matches!(self, S3Error::Timeout(_))
    }

    pub fn is_missing_credentials(&self) -> bool {
        matches!(self, S3Error::MissingCredentials(_))
    }

    /// Whether a `Service` response carries a structured S3 error `<Code>` or
    /// recognized object-storage response header (`x-amz-*`, `cf-ray`,
    /// `x-bz-*`, `x-minio-*`, `x-rgw-*`, `x-oss-*`, `x-bce-*`, `x-obs-*`,
    /// `x-cos-*`, or known S3 `Server` header).
    pub fn is_s3_protocol_response(&self) -> bool {
        matches!(
            self,
            S3Error::Service {
                code,
                request_id,
                request_id_2,
                bucket_region,
                has_s3_headers,
                ..
            } if code.is_some()
                || request_id.is_some()
                || request_id_2.is_some()
                || bucket_region.is_some()
                || *has_s3_headers
        )
    }

    /// Whether this error is an unambiguous virtual-hosted subdomain failure
    /// (`{bucket}.{host}` NXDOMAIN, TLS certificate hostname mismatch, or a
    /// non-S3 reverse proxy / Ingress HTTP 400/404/421/502/503 rejection with
    /// no S3 error code or storage headers) where probing path-style once on
    /// the base custom endpoint is safe and justified.
    pub fn is_virtual_host_fallback_signal(&self) -> bool {
        match self {
            S3Error::DnsNotFound(_) | S3Error::TlsHostnameMismatch(_) => true,
            S3Error::Service {
                status: 400 | 404 | 421 | 502 | 503,
                ..
            } => !self.is_s3_protocol_response(),
            _ => false,
        }
    }

    /// Single canonical classification of an [`S3Error`] into [`crate::error::ErrorKind`].
    ///
    /// Exhaustive with no wildcard catch-all so adding an [`S3Error`] variant
    /// forces an explicit classification decision in one place.
    pub fn classify(&self, endpoint_answered: bool) -> crate::error::ErrorKind {
        use crate::error::ErrorKind;
        match self {
            S3Error::MissingCredentials(_) => ErrorKind::MissingCredentials,
            S3Error::Credentials(_) => ErrorKind::CredentialsProvider,
            S3Error::CredentialsTransient(_) => ErrorKind::CredentialsTransient,
            S3Error::ProxyConfig(_) => ErrorKind::EndpointUnreachable,
            S3Error::TlsHostnameMismatch(_) | S3Error::Tls(_) => ErrorKind::TlsError,
            S3Error::InvalidRequest(_) => ErrorKind::BadRequest,
            S3Error::UnsupportedResponse(_) => ErrorKind::NotImplemented,
            S3Error::MalformedResponse(_) => ErrorKind::MalformedResponse,
            S3Error::Service { status, code, .. } => {
                ErrorKind::from_service_response(code.as_deref(), *status)
            }
            S3Error::Timeout(_) => ErrorKind::ClientConnectionTimeout,
            S3Error::DnsNotFound(_) | S3Error::Connect(_) => {
                if endpoint_answered {
                    ErrorKind::ClientGeneric
                } else {
                    ErrorKind::EndpointUnreachable
                }
            }
            S3Error::Transport(_) | S3Error::XmlParse(_) => ErrorKind::ClientGeneric,
        }
    }

    /// Whether this error is a decisive non-retryable setup/configuration error
    /// (credentials, TLS, proxy config, invalid request, unsupported/malformed
    /// response, or non-retryable S3 4xx/501/505 service error).
    pub fn is_setup_error(&self) -> bool {
        self.classify(true).is_setup_error()
    }

    /// Whether a non-idempotent operation (e.g. `CreateMultipartUpload`) can
    /// safely retry this error because no server-side resource was created.
    pub fn is_safe_pre_send_retry(&self, endpoint_answered: bool) -> bool {
        match self {
            // `S3Error::Timeout` is only produced from `TransportError::ConnectTimeout`
            // (pre-connect, zero bytes transmitted).
            S3Error::Timeout(_) | S3Error::CredentialsTransient(_) => true,
            S3Error::DnsNotFound(_) | S3Error::Connect(_) => endpoint_answered,
            S3Error::Service { status, code, .. } => {
                crate::error::ErrorKind::from_service_response(code.as_deref(), *status)
                    .is_retryable()
            }
            S3Error::MissingCredentials(_)
            | S3Error::Credentials(_)
            | S3Error::ProxyConfig(_)
            | S3Error::TlsHostnameMismatch(_)
            | S3Error::Tls(_)
            | S3Error::InvalidRequest(_)
            | S3Error::UnsupportedResponse(_)
            | S3Error::MalformedResponse(_)
            | S3Error::Transport(_)
            | S3Error::XmlParse(_) => false,
        }
    }
}

/// Request parameters for `ListObjectsV2`.
#[derive(Debug, Default, Clone)]
pub struct ListObjectsV2Request<'a> {
    pub prefix: &'a str,
    pub start_after: Option<&'a str>,
    pub continuation_token: Option<&'a str>,
    pub delimiter: Option<&'a str>,
    pub max_keys: Option<i32>,
    pub summary_only: bool,
    pub want_trace_headers: bool,
}

/// Full response from `ListObjectsV2`, including HTTP trace metadata.
#[derive(Debug, Clone)]
pub struct ListObjectsV2Response {
    pub page: ListV2Page,
    pub status: u16,
    pub request_id: Option<String>,
    pub request_id_2: Option<String>,
}

/// Request parameters for `ListObjectVersions`.
#[derive(Debug, Default, Clone)]
pub struct ListVersionsRequest<'a> {
    pub prefix: &'a str,
    pub key_marker: Option<&'a str>,
    pub version_id_marker: Option<&'a str>,
    pub delimiter: Option<&'a str>,
    pub max_keys: Option<i32>,
    pub want_trace_headers: bool,
}

/// Full response from `ListObjectVersions`, including HTTP trace metadata.
#[derive(Debug, Clone)]
pub struct ListVersionsResponse {
    pub page: ListVersionsPage,
    pub status: u16,
    pub request_id: Option<String>,
    pub request_id_2: Option<String>,
}

/// Response from `HeadBucket`.
#[derive(Debug, Clone)]
pub struct HeadBucketResponse {
    pub status: u16,
    pub bucket_region: Option<String>,
    pub request_id: Option<String>,
    pub request_id_2: Option<String>,
}

/// Checksum headers extracted from `HeadObject` with `x-amz-checksum-mode: ENABLED`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct HeadChecksumsResponse {
    pub sha256: Option<String>,
    pub sha1: Option<String>,
    pub crc64nvme: Option<String>,
    pub crc32c: Option<String>,
    pub crc32: Option<String>,
    pub checksum_type: Option<String>,
}

/// Minimal object metadata returned by `HeadObject` for output commit verification.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct HeadObjectMeta {
    pub content_length: Option<u64>,
    pub etag: Option<String>,
}

/// One completed part for `CompleteMultipartUpload`.
#[derive(Debug, Clone)]
pub struct CompletedPart {
    pub part_number: i32,
    pub etag: String,
}

/// Session permission scope requested from S3 Express `CreateSession`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpressSessionMode {
    ReadOnly,
    ReadWrite,
}

impl ExpressSessionMode {
    const fn as_header_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "ReadOnly",
            Self::ReadWrite => "ReadWrite",
        }
    }
}

/// Native AWS S3 Express One Zone `CreateSession` (`GET /?session`) provider
/// backed by [`CredentialsCache`] for lock-free reads, single-flight refresh,
/// and proactive pre-expiry renewal.
struct S3ExpressSessionProvider {
    transport: S3Transport,
    pool: Arc<OriginPool>,
    proxy_intercept: Option<Intercept>,
    endpoint: BucketEndpoint,
    base_credentials: Arc<CredentialsCache>,
    mode: ExpressSessionMode,
    signer: SigV4Signer,
}

impl std::fmt::Debug for S3ExpressSessionProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3ExpressSessionProvider")
            .field("bucket", &self.endpoint.bucket)
            .field("mode", &self.mode)
            .finish()
    }
}

impl CredentialsProvider for S3ExpressSessionProvider {
    fn provide_credentials(&self) -> CredsFuture<'_> {
        Box::pin(async move {
            let canonical_uri = self.endpoint.bucket_path();
            let (path_and_query_str, query_start) =
                build_path_and_query(canonical_uri, &[("session", "")]);
            let path_and_query_bytes = Bytes::from(path_and_query_str);
            let path_and_query = PathAndQuery::from_maybe_shared(path_and_query_bytes.clone())
                .map_err(|e| {
                    CredsError::Provider(format!("invalid CreateSession path/query: {e}"))
                })?;
            let canonical_query = std::str::from_utf8(&path_and_query_bytes[query_start..])
                .expect("canonical query is valid ASCII");

            let mode_str = self.mode.as_header_str();
            let extra = [ExtraHeader {
                name: "x-amz-create-session-mode",
                value: mode_str,
            }];

            for attempt in 0..2 {
                let now = SystemTime::now();
                let base_creds = self.base_credentials.get_at(now).await?;
                let signed = self.signer.sign(
                    "GET",
                    canonical_uri,
                    canonical_query,
                    &self.endpoint.host_header,
                    &self.endpoint.region,
                    &base_creds,
                    EMPTY_PAYLOAD_SHA256,
                    &extra,
                    now,
                );

                let auth_val = HeaderValue::from_maybe_shared(Bytes::from(signed.authorization))
                    .map_err(|e| {
                        CredsError::Provider(format!(
                            "invalid Authorization header for S3 Express CreateSession: {e}"
                        ))
                    })?;
                let mut headers = Vec::with_capacity(6);
                headers.push((USER_AGENT, V_USER_AGENT.clone()));
                headers.push((H_AMZ_DATE.clone(), signed.amz_date_header));
                headers.push((H_AMZ_CONTENT_SHA256.clone(), V_EMPTY_SHA256.clone()));
                headers.push((
                    H_AMZ_CREATE_SESSION_MODE.clone(),
                    HeaderValue::from_static(mode_str),
                ));
                headers.push((AUTHORIZATION, auth_val));
                if let Some(tok_hdr) = &base_creds.session_token_header {
                    headers.push((H_AMZ_SECURITY_TOKEN.clone(), tok_hdr.clone()));
                } else if let Some(tok) = &base_creds.session_token {
                    let val = HeaderValue::from_str(tok).map_err(|e| {
                        CredsError::Provider(format!(
                            "invalid session token header for CreateSession: {e}"
                        ))
                    })?;
                    headers.push((H_AMZ_SECURITY_TOKEN.clone(), val));
                }

                let resp = self
                    .transport
                    .send_on_pool(
                        &self.pool,
                        self.proxy_intercept.as_ref(),
                        self.endpoint.scheme,
                        &self.endpoint.uri_scheme,
                        &self.endpoint.authority,
                        &self.endpoint.host,
                        self.endpoint.port,
                        &self.endpoint.host_header_value,
                        Method::GET,
                        &path_and_query,
                        &headers,
                        Bytes::new(),
                    )
                    .await
                    .map_err(|e| match e {
                        TransportError::ConnectTimeout(m)
                        | TransportError::DnsTransient(m)
                        | TransportError::Tls(m)
                        | TransportError::Proxy(m)
                        | TransportError::Http(m) => {
                            CredsError::Transient(format!("S3 Express CreateSession failed: {m}"))
                        }
                        TransportError::Connect(io_err) => CredsError::Transient(format!(
                            "S3 Express CreateSession connect failed: {io_err}"
                        )),
                        TransportError::DnsNotFound(m)
                        | TransportError::TlsHostnameMismatch(m)
                        | TransportError::TlsConfig(m)
                        | TransportError::ProxyConfig(m)
                        | TransportError::InvalidRequest(m) => {
                            CredsError::Provider(format!("S3 Express CreateSession failed: {m}"))
                        }
                    })?;

                let status = resp.status.as_u16();
                if !resp.status.is_success() {
                    let err = read_service_error(resp).await;
                    let is_expired = err.code().is_some_and(|code| {
                        crate::error::ErrorKind::from_s3_code(Some(code))
                            == crate::error::ErrorKind::ExpiredToken
                    });
                    if attempt == 0
                        && is_expired
                        && self
                            .base_credentials
                            .refresh_after_expiry(&base_creds)
                            .await
                            .unwrap_or(false)
                    {
                        continue;
                    }
                    let msg = format!("S3 Express CreateSession failed: {err}");
                    if status == 429 || status >= 500 {
                        return Err(CredsError::Transient(msg));
                    }
                    return Err(CredsError::Provider(msg));
                }

                let body = read_bounded_body(resp.body, MAX_SMALL_BODY_BYTES)
                    .await
                    .map_err(|e| {
                        CredsError::Transient(format!(
                            "S3 Express CreateSession body read failed: {e}"
                        ))
                    })?;
                let parsed = parse_create_session_xml(&body).map_err(|e| {
                    CredsError::Provider(format!("S3 Express CreateSession XML invalid: {e}"))
                })?;
                let akid = parsed
                    .access_key_id
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| {
                        CredsError::Provider(
                            "S3 Express CreateSession response missing AccessKeyId".to_string(),
                        )
                    })?;
                let secret = parsed
                    .secret_access_key
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        CredsError::Provider(
                            "S3 Express CreateSession response missing SecretAccessKey".to_string(),
                        )
                    })?;
                let session_token =
                    parsed
                        .session_token
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| {
                            CredsError::Provider(
                                "S3 Express CreateSession response missing SessionToken"
                                    .to_string(),
                            )
                        })?;
                let expiry = parsed
                    .expiration
                    .as_deref()
                    .and_then(|s| crate::time_util::parse_rfc3339_system_time(s.trim()).ok());
                return Ok(Credentials::new(akid, secret, Some(session_token), expiry));
            }
            unreachable!("CreateSession returns within 2 attempts")
        })
    }
}

/// Bucket-scoped direct S3 client. Cheaply `Clone` via `Arc`.
#[derive(Clone, Debug)]
pub struct S3Client {
    inner: Arc<S3ClientInner>,
}

struct S3ClientInner {
    endpoint: BucketEndpoint,
    shared: S3Shared,
    signer: SigV4Signer,
    express_session: Option<Arc<CredentialsCache>>,
    pool: Arc<OriginPool>,
    proxy_intercept: Option<Intercept>,
}

impl std::fmt::Debug for S3ClientInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3ClientInner")
            .field("endpoint", &self.endpoint)
            .field("pool", &self.pool)
            .field("has_proxy", &self.proxy_intercept.is_some())
            .field("is_s3_express", &self.endpoint.is_s3_express)
            .finish()
    }
}

impl S3Client {
    pub fn new(
        shared: &S3Shared,
        bucket: &str,
        region: Option<&str>,
        endpoint_url: Option<&str>,
        force_path_style: bool,
    ) -> Result<Self, String> {
        Self::new_with_session_mode(
            shared,
            bucket,
            region,
            endpoint_url,
            force_path_style,
            ExpressSessionMode::ReadOnly,
        )
    }

    pub fn new_with_session_mode(
        shared: &S3Shared,
        bucket: &str,
        region: Option<&str>,
        endpoint_url: Option<&str>,
        force_path_style: bool,
        express_mode: ExpressSessionMode,
    ) -> Result<Self, String> {
        let eff_region = region
            .filter(|r| !r.is_empty())
            .or(shared.default_region.as_deref())
            .unwrap_or("us-east-1");
        let endpoint = BucketEndpoint::resolve(bucket, eff_region, endpoint_url, force_path_style)?;
        let pool = shared
            .transport
            .origin_pool(endpoint.scheme, &endpoint.host, endpoint.port);
        let proxy_intercept = shared
            .transport
            .proxy_for_origin(endpoint.scheme, &endpoint.host_header);
        let (signer, express_session) = if endpoint.is_s3_express && !shared.no_sign_request {
            let provider = S3ExpressSessionProvider {
                transport: shared.transport.clone(),
                pool: Arc::clone(&pool),
                proxy_intercept: proxy_intercept.clone(),
                endpoint: endpoint.clone(),
                base_credentials: Arc::clone(&shared.credentials),
                mode: express_mode,
                signer: SigV4Signer::new_for_service("s3express", "x-amz-security-token"),
            };
            (
                SigV4Signer::new_s3_express(),
                Some(Arc::new(CredentialsCache::new(Some(Arc::new(provider))))),
            )
        } else {
            (SigV4Signer::new(), None)
        };
        Ok(Self {
            inner: Arc::new(S3ClientInner {
                endpoint,
                shared: shared.clone(),
                signer,
                express_session,
                pool,
                proxy_intercept,
            }),
        })
    }

    /// Whether this client targets an AWS S3 Express One Zone directory bucket.
    #[inline]
    pub fn is_s3_express(&self) -> bool {
        self.inner.endpoint.is_s3_express
    }

    /// Execute one `ListObjectsV2` request and stream-parse the response body
    /// directly into an [`ObjectPage`].
    pub async fn list_objects_v2(
        &self,
        req: &ListObjectsV2Request<'_>,
    ) -> Result<ListObjectsV2Response, S3Error> {
        let mut max_keys_buf = itoa::Buffer::new();
        // Kept in strict alphabetical order so `build_canonical_query` takes its
        // single-allocation zero-sort fast path.
        let mut params: [(&str, &str); 7] = [("", ""); 7];
        let mut plen = 0usize;
        if let Some(tok) = req.continuation_token.filter(|s| !s.is_empty()) {
            params[plen] = ("continuation-token", tok);
            plen += 1;
        }
        if let Some(delim) = req.delimiter.filter(|s| !s.is_empty()) {
            params[plen] = ("delimiter", delim);
            plen += 1;
        }
        params[plen] = ("encoding-type", "url");
        plen += 1;
        params[plen] = ("list-type", "2");
        plen += 1;
        if let Some(mk) = req.max_keys {
            params[plen] = ("max-keys", max_keys_buf.format(mk));
            plen += 1;
        }
        if !req.prefix.is_empty() {
            params[plen] = ("prefix", req.prefix);
            plen += 1;
        }
        if let Some(sa) = req.start_after.filter(|s| !s.is_empty()) {
            params[plen] = ("start-after", sa);
            plen += 1;
        }

        let resp = self
            .send_signed(
                Method::GET,
                self.inner.endpoint.bucket_path(),
                &params[..plen],
                &[],
                Bytes::new(),
                None,
            )
            .await?;

        let status = resp.status.as_u16();
        if !resp.status.is_success() {
            return Err(read_service_error(resp).await);
        }
        let resp_headers = resp.headers;
        let (request_id, request_id_2) = if req.want_trace_headers {
            (
                header_str(&resp_headers, "x-amz-request-id"),
                header_str(&resp_headers, "x-amz-id-2"),
            )
        } else {
            (None, None)
        };

        let mut parser = ListV2StreamParser::new(req.summary_only, req.max_keys);
        stream_into_parser(resp.body, |chunk| parser.feed(chunk)).await?;
        let page = parser.finish().map_err(map_xml_parse_error)?;
        if let Some(err) = page.embedded_error {
            return Err(embedded_xml_error_to_s3_error(err, &resp_headers));
        }
        Ok(ListObjectsV2Response {
            page,
            status,
            request_id,
            request_id_2,
        })
    }

    /// Execute one `ListObjectVersions` request and stream-parse the response
    /// directly into columnar `versions` and `markers` pages.
    pub async fn list_object_versions(
        &self,
        req: &ListVersionsRequest<'_>,
    ) -> Result<ListVersionsResponse, S3Error> {
        let mut max_keys_buf = itoa::Buffer::new();
        // Strict alphabetical order for zero-sort canonical query fast path.
        let mut params: [(&str, &str); 7] = [("", ""); 7];
        let mut plen = 0usize;
        if let Some(delim) = req.delimiter.filter(|s| !s.is_empty()) {
            params[plen] = ("delimiter", delim);
            plen += 1;
        }
        params[plen] = ("encoding-type", "url");
        plen += 1;
        if let Some(km) = req.key_marker.filter(|s| !s.is_empty()) {
            params[plen] = ("key-marker", km);
            plen += 1;
        }
        if let Some(mk) = req.max_keys {
            params[plen] = ("max-keys", max_keys_buf.format(mk));
            plen += 1;
        }
        if !req.prefix.is_empty() {
            params[plen] = ("prefix", req.prefix);
            plen += 1;
        }
        if let Some(vm) = req.version_id_marker.filter(|s| !s.is_empty()) {
            params[plen] = ("version-id-marker", vm);
            plen += 1;
        }
        params[plen] = ("versions", "");
        plen += 1;

        let resp = self
            .send_signed(
                Method::GET,
                self.inner.endpoint.bucket_path(),
                &params[..plen],
                &[],
                Bytes::new(),
                None,
            )
            .await?;

        let status = resp.status.as_u16();
        if !resp.status.is_success() {
            return Err(read_service_error(resp).await);
        }
        let resp_headers = resp.headers;
        let (request_id, request_id_2) = if req.want_trace_headers {
            (
                header_str(&resp_headers, "x-amz-request-id"),
                header_str(&resp_headers, "x-amz-id-2"),
            )
        } else {
            (None, None)
        };

        let mut parser = ListVersionsStreamParser::new(req.max_keys);
        stream_into_parser(resp.body, |chunk| parser.feed(chunk)).await?;
        let page = parser.finish().map_err(map_xml_parse_error)?;
        if let Some(err) = page.embedded_error {
            return Err(embedded_xml_error_to_s3_error(err, &resp_headers));
        }
        Ok(ListVersionsResponse {
            page,
            status,
            request_id,
            request_id_2,
        })
    }

    /// Execute `HeadBucket`. Preserves `x-amz-bucket-region` on both 2xx and
    /// 301/307/403 responses.
    pub async fn head_bucket(&self) -> Result<HeadBucketResponse, S3Error> {
        let resp = self
            .send_signed(
                Method::HEAD,
                self.inner.endpoint.bucket_path(),
                &[],
                &[],
                Bytes::new(),
                None,
            )
            .await?;
        let status = resp.status.as_u16();
        let bucket_region = header_str(&resp.headers, "x-amz-bucket-region");
        let request_id = header_str(&resp.headers, "x-amz-request-id");
        let request_id_2 = header_str(&resp.headers, "x-amz-id-2");
        if !resp.status.is_success() {
            return Err(read_service_error(resp).await);
        }
        drain_empty_body(resp.body).await;
        Ok(HeadBucketResponse {
            status,
            bucket_region,
            request_id,
            request_id_2,
        })
    }

    /// Execute `HeadObject` with `x-amz-checksum-mode: ENABLED` and extract
    /// only the 6 checksum headers.
    pub async fn head_object_checksums(&self, key: &str) -> Result<HeadChecksumsResponse, S3Error> {
        let path = self.inner.endpoint.object_path(key);
        let extra = [ExtraHeader {
            name: "x-amz-checksum-mode",
            value: "ENABLED",
        }];
        let resp = self
            .send_signed(Method::HEAD, &path, &[], &extra, Bytes::new(), None)
            .await?;
        if !resp.status.is_success() {
            return Err(read_service_error(resp).await);
        }
        let out = HeadChecksumsResponse {
            sha256: header_str(&resp.headers, "x-amz-checksum-sha256"),
            sha1: header_str(&resp.headers, "x-amz-checksum-sha1"),
            crc64nvme: header_str(&resp.headers, "x-amz-checksum-crc64nvme"),
            crc32c: header_str(&resp.headers, "x-amz-checksum-crc32c"),
            crc32: header_str(&resp.headers, "x-amz-checksum-crc32"),
            checksum_type: header_str(&resp.headers, "x-amz-checksum-type"),
        };
        drain_empty_body(resp.body).await;
        Ok(out)
    }

    /// Execute `HeadObject` to check existence (`Ok(true)` on 2xx, `Ok(false)` on 404).
    pub async fn head_object_exists(&self, key: &str) -> Result<bool, S3Error> {
        Ok(self.head_object_meta(key).await?.is_some())
    }

    /// Execute `HeadObject` and extract `Content-Length` / `ETag` (`Ok(None)` on 404).
    pub async fn head_object_meta(&self, key: &str) -> Result<Option<HeadObjectMeta>, S3Error> {
        let path = self.inner.endpoint.object_path(key);
        let resp = self
            .send_signed(Method::HEAD, &path, &[], &[], Bytes::new(), None)
            .await?;
        if resp.status.is_success() {
            let content_length = header_str(&resp.headers, "content-length")
                .and_then(|v| v.trim().parse::<u64>().ok());
            let etag = header_str(&resp.headers, "etag");
            drain_empty_body(resp.body).await;
            return Ok(Some(HeadObjectMeta {
                content_length,
                etag,
            }));
        }
        if resp.status.as_u16() == 404 {
            drain_empty_body(resp.body).await;
            return Ok(None);
        }
        Err(read_service_error(resp).await)
    }

    /// Execute `GetObject` for small control-plane artifacts (`_manifest.json`,
    /// `_checkpoint`), returning `Ok(None)` on 404 and enforcing `max_bytes`.
    pub async fn get_object_bytes(
        &self,
        key: &str,
        max_bytes: usize,
    ) -> Result<Option<Bytes>, S3Error> {
        Ok(self
            .get_object_bytes_with_etag(key, max_bytes)
            .await?
            .map(|(bytes, _)| bytes))
    }

    /// Execute `GetObject` for small control-plane artifacts returning both
    /// body bytes and the response `ETag` header (for optimistic CAS updates).
    pub async fn get_object_bytes_with_etag(
        &self,
        key: &str,
        max_bytes: usize,
    ) -> Result<Option<(Bytes, Option<String>)>, S3Error> {
        let path = self.inner.endpoint.object_path(key);
        let resp = self
            .send_signed(Method::GET, &path, &[], &[], Bytes::new(), None)
            .await?;
        if resp.status.as_u16() == 404 {
            drain_empty_body(resp.body).await;
            return Ok(None);
        }
        if !resp.status.is_success() {
            return Err(read_service_error(resp).await);
        }
        let etag = resp
            .headers
            .get(http::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        use http_body::Body as _;
        let mut body = resp.body;
        let mut out = Vec::new();
        while let Some(frame_res) = body.frame().await {
            let frame = frame_res.map_err(|e| S3Error::Transport(format_body_error(&e)))?;
            if let Some(chunk) = frame.data_ref() {
                if out.len().saturating_add(chunk.len()) > max_bytes {
                    return Err(S3Error::UnsupportedResponse(format!(
                        "control object '{}' exceeds {} byte limit",
                        key, max_bytes
                    )));
                }
                out.extend_from_slice(chunk);
            }
            if body.is_end_stream() {
                break;
            }
        }
        Ok(Some((Bytes::from(out), etag)))
    }

    /// Compute a body's SHA-256 hex digest once (offloading buffers >= 256 KiB
    /// to `spawn_blocking` so Tokio async workers never stall).
    pub async fn compute_payload_sha256(body: &Bytes) -> String {
        if body.is_empty() {
            return EMPTY_PAYLOAD_SHA256.to_string();
        }
        if body.len() >= OFFLOAD_SHA256_MIN_BYTES {
            let buf = body.clone();
            if let Ok(hash) =
                tokio::task::spawn_blocking(move || SigV4Signer::payload_sha256(&buf)).await
            {
                return hash;
            }
        }
        SigV4Signer::payload_sha256(body)
    }

    /// Execute `PutObject` with optional conditional headers (`If-None-Match: *`
    /// or `If-Match: <etag>`), returning the response `ETag` header when present.
    pub async fn put_object_conditional_with_sha256(
        &self,
        key: &str,
        content_type: &str,
        body: Bytes,
        payload_sha256: &str,
        if_match: Option<&str>,
        if_none_match_star: bool,
    ) -> Result<Option<String>, S3Error> {
        let path = self.inner.endpoint.object_path(key);
        let mut extra_buf = [
            ExtraHeader {
                name: "content-type",
                value: content_type,
            },
            ExtraHeader {
                name: "",
                value: "",
            },
        ];
        let extra_len = if if_none_match_star {
            extra_buf[1] = ExtraHeader {
                name: "if-none-match",
                value: "*",
            };
            2
        } else if let Some(etag) = if_match {
            extra_buf[1] = ExtraHeader {
                name: "if-match",
                value: etag,
            };
            2
        } else {
            1
        };
        let resp = self
            .send_signed(
                Method::PUT,
                &path,
                &[],
                &extra_buf[..extra_len],
                body,
                Some(payload_sha256),
            )
            .await?;
        if !resp.status.is_success() {
            return Err(read_service_error(resp).await);
        }
        let etag = resp
            .headers
            .get(http::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        drain_empty_body(resp.body).await;
        Ok(etag)
    }

    /// Execute single-shot `PutObject` with a precomputed `payload_sha256`
    /// (avoids re-hashing multi-MiB Parquet buffers across retries).
    pub async fn put_object_with_sha256(
        &self,
        key: &str,
        content_type: &str,
        body: Bytes,
        payload_sha256: &str,
    ) -> Result<(), S3Error> {
        self.put_object_conditional_with_sha256(
            key,
            content_type,
            body,
            payload_sha256,
            None,
            false,
        )
        .await
        .map(|_| ())
    }

    /// Execute conditional `PutObject` with `If-None-Match: *` so concurrent
    /// writers targeting the same S3 prefix cannot silently overwrite `_manifest.json`.
    pub async fn put_object_if_none_match_with_sha256(
        &self,
        key: &str,
        content_type: &str,
        body: Bytes,
        payload_sha256: &str,
    ) -> Result<(), S3Error> {
        self.put_object_conditional_with_sha256(key, content_type, body, payload_sha256, None, true)
            .await
            .map(|_| ())
    }

    /// Execute `CreateMultipartUpload` and return the `UploadId`.
    pub async fn create_multipart_upload(
        &self,
        key: &str,
        content_type: &str,
    ) -> Result<String, S3Error> {
        let path = self.inner.endpoint.object_path(key);
        let extra = [ExtraHeader {
            name: "content-type",
            value: content_type,
        }];
        let resp = self
            .send_signed(
                Method::POST,
                &path,
                &[("uploads", "")],
                &extra,
                Bytes::new(),
                None,
            )
            .await?;
        if !resp.status.is_success() {
            return Err(read_service_error(resp).await);
        }
        let bytes = read_bounded_body(resp.body, MAX_SMALL_BODY_BYTES).await?;
        parse_upload_id_xml(&bytes).map_err(map_xml_parse_error)
    }

    /// Execute `UploadPart` with a precomputed `payload_sha256`.
    pub async fn upload_part_with_sha256(
        &self,
        key: &str,
        upload_id: &str,
        part_number: i32,
        body: Bytes,
        payload_sha256: &str,
    ) -> Result<String, S3Error> {
        let path = self.inner.endpoint.object_path(key);
        let mut num_buf = itoa::Buffer::new();
        let params = [
            ("partNumber", num_buf.format(part_number)),
            ("uploadId", upload_id),
        ];
        let resp = self
            .send_signed(Method::PUT, &path, &params, &[], body, Some(payload_sha256))
            .await?;
        if !resp.status.is_success() {
            return Err(read_service_error(resp).await);
        }
        let etag = header_str(&resp.headers, "etag")
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                S3Error::Transport(format!(
                    "UploadPart {part_number} for '{key}' returned no ETag header"
                ))
            })?;
        drain_empty_body(resp.body).await;
        Ok(etag)
    }

    /// Execute `CompleteMultipartUpload`.
    pub async fn complete_multipart_upload(
        &self,
        key: &str,
        upload_id: &str,
        parts: &[CompletedPart],
    ) -> Result<(), S3Error> {
        let path = self.inner.endpoint.object_path(key);
        let mut xml = String::with_capacity(64 + parts.len() * 80);
        xml.push_str("<CompleteMultipartUpload>");
        for part in parts {
            let _ = write!(
                xml,
                "<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>",
                part.part_number,
                escape_xml_text(&part.etag)
            );
        }
        xml.push_str("</CompleteMultipartUpload>");
        let extra = [ExtraHeader {
            name: "content-type",
            value: "application/xml",
        }];
        let resp = self
            .send_signed(
                Method::POST,
                &path,
                &[("uploadId", upload_id)],
                &extra,
                Bytes::from(xml),
                None,
            )
            .await?;
        if !resp.status.is_success() {
            return Err(read_service_error(resp).await);
        }
        let resp_headers = resp.headers;
        // S3 returns HTTP 200 immediately, emits `<?xml ...?>`, streams
        // keep-alive whitespace (possibly >= 64 KiB on large multipart assemblies),
        // and then emits either `<CompleteMultipartUploadResult>` or an embedded
        // `<Error ...>`. Streaming directly into `CompleteMultipartStreamParser`
        // handles arbitrary keep-alive whitespace before AND after `<?xml ...?>`
        // in O(1) memory while still rejecting truncated/empty 200 bodies.
        let mut parser = CompleteMultipartStreamParser::new();
        let mut excerpt_buf = Vec::new();
        let mut in_prolog = false;
        let mut prev_byte = 0u8;
        stream_into_parser(resp.body, |chunk| {
            if excerpt_buf.len() < ERROR_EXCERPT_BYTES {
                for &b in chunk {
                    if !excerpt_buf.is_empty() {
                        excerpt_buf.push(b);
                        if excerpt_buf.len() >= ERROR_EXCERPT_BYTES {
                            break;
                        }
                        continue;
                    }
                    if in_prolog {
                        if prev_byte == b'?' && b == b'>' {
                            in_prolog = false;
                        }
                        prev_byte = b;
                        continue;
                    }
                    if b.is_ascii_whitespace() {
                        prev_byte = b;
                        continue;
                    }
                    if prev_byte == b'<' && b == b'?' {
                        in_prolog = true;
                        prev_byte = b;
                        continue;
                    }
                    if b == b'<' {
                        prev_byte = b;
                        continue;
                    }
                    if prev_byte == b'<' {
                        excerpt_buf.push(b'<');
                    }
                    excerpt_buf.push(b);
                    prev_byte = b;
                    if excerpt_buf.len() >= ERROR_EXCERPT_BYTES {
                        break;
                    }
                }
            }
            parser.feed(chunk)
        })
        .await?;
        match parser.finish() {
            Ok(CompleteMultipartOutcome::Ok) => Ok(()),
            Ok(CompleteMultipartOutcome::Error(err)) => {
                let request_id = header_str(&resp_headers, "x-amz-request-id");
                let request_id_2 = header_str(&resp_headers, "x-amz-id-2");
                let code = err.code.or_else(|| Some("InternalError".to_string()));
                let kind = crate::error::ErrorKind::from_s3_code(code.as_deref());
                let is_permanent_client_error = kind.is_setup_error()
                    || matches!(
                        code.as_deref(),
                        Some(
                            "InvalidPart"
                                | "InvalidPartOrder"
                                | "EntityTooSmall"
                                | "EntityTooLarge"
                                | "NoSuchUpload"
                                | "MalformedXML"
                                | "AccessDenied"
                                | "InvalidArgument"
                                | "InvalidDigest"
                                | "BadDigest"
                        )
                    );
                // S3's CompleteMultipartUpload HTTP-200 embedded errors are
                // predominantly server-side assembly failures; treat
                // unrecognized codes as retryable HTTP 500 rather than 400.
                let status = if is_permanent_client_error { 400 } else { 500 };
                Err(S3Error::Service {
                    status,
                    code,
                    message: err.message,
                    request_id: err.request_id.or(request_id),
                    request_id_2: err.host_id.or(request_id_2),
                    bucket_region: None,
                    body_excerpt: excerpt_of(&excerpt_buf),
                    has_s3_headers: true,
                })
            }
            Err(e) => Err(map_xml_parse_error(format!(
                "invalid CompleteMultipartUpload response: {e}"
            ))),
        }
    }

    /// Execute `AbortMultipartUpload`.
    pub async fn abort_multipart_upload(&self, key: &str, upload_id: &str) -> Result<(), S3Error> {
        let path = self.inner.endpoint.object_path(key);
        let resp = self
            .send_signed(
                Method::DELETE,
                &path,
                &[("uploadId", upload_id)],
                &[],
                Bytes::new(),
                None,
            )
            .await?;
        if !resp.status.is_success() {
            return Err(read_service_error(resp).await);
        }
        drain_empty_body(resp.body).await;
        Ok(())
    }

    /// Execute `DeleteObject`.
    pub async fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        let path = self.inner.endpoint.object_path(key);
        let resp = self
            .send_signed(Method::DELETE, &path, &[], &[], Bytes::new(), None)
            .await?;
        if !resp.status.is_success() {
            return Err(read_service_error(resp).await);
        }
        drain_empty_body(resp.body).await;
        Ok(())
    }

    async fn send_signed(
        &self,
        method: Method,
        canonical_uri: &str,
        query_params: &[(&str, &str)],
        extra_headers: &[ExtraHeader<'_>],
        body: Bytes,
        precomputed_sha: Option<&str>,
    ) -> Result<RawResponse, S3Error> {
        let (path_and_query_str, query_start) = build_path_and_query(canonical_uri, query_params);
        let path_and_query_bytes = Bytes::from(path_and_query_str);
        let path_and_query = PathAndQuery::from_maybe_shared(path_and_query_bytes.clone())
            .map_err(|e| S3Error::InvalidRequest(format!("invalid request path/query: {e}")))?;
        let canonical_query = std::str::from_utf8(&path_and_query_bytes[query_start..])
            .expect("canonical query is valid ASCII");

        let ep = &self.inner.endpoint;
        const EMPTY_HDR: (HeaderName, HeaderValue) =
            (HeaderName::from_static("x"), HeaderValue::from_static(""));

        if self.inner.shared.no_sign_request {
            let mut headers = [EMPTY_HDR; 10];
            let mut hlen = 0usize;
            headers[hlen] = (USER_AGENT, V_USER_AGENT.clone());
            hlen += 1;
            push_extra_headers(&mut headers, &mut hlen, extra_headers)?;
            return self
                .inner
                .shared
                .transport
                .send_on_pool(
                    &self.inner.pool,
                    self.inner.proxy_intercept.as_ref(),
                    ep.scheme,
                    &ep.uri_scheme,
                    &ep.authority,
                    &ep.host,
                    ep.port,
                    &ep.host_header_value,
                    method,
                    &path_and_query,
                    &headers[..hlen],
                    body,
                )
                .await
                .map_err(map_transport_error);
        }

        let computed_sha;
        let sha_ref = if let Some(sha) = precomputed_sha {
            sha
        } else if body.is_empty() {
            EMPTY_PAYLOAD_SHA256
        } else {
            computed_sha = Self::compute_payload_sha256(&body).await;
            &computed_sha
        };

        let (creds_cache, token_header_name) = match &self.inner.express_session {
            Some(cache) => (cache, &H_AMZ_S3SESSION_TOKEN),
            None => (&self.inner.shared.credentials, &H_AMZ_SECURITY_TOKEN),
        };

        for attempt in 0..2 {
            let now = SystemTime::now();
            let creds = creds_cache.get_at(now).await.map_err(|e| match e {
                CredsError::Missing(m) => S3Error::MissingCredentials(m),
                CredsError::Transient(m) => S3Error::CredentialsTransient(m),
                CredsError::Provider(m) => S3Error::Credentials(m),
            })?;

            let signed = self.inner.signer.sign(
                method.as_str(),
                canonical_uri,
                canonical_query,
                &ep.host_header,
                &ep.region,
                &creds,
                sha_ref,
                extra_headers,
                now,
            );

            let mut headers = [EMPTY_HDR; 10];
            let mut hlen = 0usize;
            headers[hlen] = (USER_AGENT, V_USER_AGENT.clone());
            hlen += 1;
            headers[hlen] = (H_AMZ_DATE.clone(), signed.amz_date_header);
            hlen += 1;
            headers[hlen] = (
                H_AMZ_CONTENT_SHA256.clone(),
                if body.is_empty() {
                    V_EMPTY_SHA256.clone()
                } else {
                    HeaderValue::from_str(sha_ref).expect("ASCII sha256")
                },
            );
            hlen += 1;
            headers[hlen] = (
                AUTHORIZATION,
                HeaderValue::from_maybe_shared(Bytes::from(signed.authorization)).map_err(|e| {
                    S3Error::Credentials(format!(
                        "invalid Authorization header (check AWS_ACCESS_KEY_ID for control characters): {e}"
                    ))
                })?,
            );
            hlen += 1;
            if let Some(tok_hdr) = &creds.session_token_header {
                headers[hlen] = (token_header_name.clone(), tok_hdr.clone());
                hlen += 1;
            } else if let Some(tok) = &creds.session_token {
                headers[hlen] = (
                    token_header_name.clone(),
                    HeaderValue::from_str(tok).map_err(|e| {
                        S3Error::Credentials(format!(
                            "invalid session token header (check AWS_SESSION_TOKEN for control characters): {e}"
                        ))
                    })?,
                );
                hlen += 1;
            }
            push_extra_headers(&mut headers, &mut hlen, extra_headers)?;

            let resp = self
                .inner
                .shared
                .transport
                .send_on_pool(
                    &self.inner.pool,
                    self.inner.proxy_intercept.as_ref(),
                    ep.scheme,
                    &ep.uri_scheme,
                    &ep.authority,
                    &ep.host,
                    ep.port,
                    &ep.host_header_value,
                    method.clone(),
                    &path_and_query,
                    &headers[..hlen],
                    body.clone(),
                )
                .await
                .map_err(map_transport_error)?;

            // HTTP 400/403 with ExpiredToken / InvalidToken / TokenRefreshRequired
            // means S3 rejected the request at SigV4 auth before executing any
            // state mutation, so refreshing credentials and re-signing once is
            // safe even for non-idempotent POST requests (e.g. CreateMultipartUpload
            // and CompleteMultipartUpload).
            if attempt == 0 && matches!(resp.status.as_u16(), 400 | 403) {
                let err = read_service_error(resp).await;
                let explicit_expired = err.code().is_some_and(|code| {
                    crate::error::ErrorKind::from_s3_code(Some(code))
                        == crate::error::ErrorKind::ExpiredToken
                });
                let speculative_head = !explicit_expired
                    && method == Method::HEAD
                    && err.code().is_none()
                    && creds.session_token.is_some()
                    && err
                        .bucket_region()
                        .is_none_or(|r| r.eq_ignore_ascii_case(&ep.region));
                let refreshed = if explicit_expired {
                    match creds_cache.refresh_after_expiry(&creds).await {
                        Ok(r) => r,
                        Err(CredsError::Transient(msg)) => {
                            return Err(S3Error::CredentialsTransient(msg));
                        }
                        Err(_) => false,
                    }
                } else if speculative_head {
                    creds_cache
                        .refresh_after_head_rejection(&creds)
                        .await
                        .unwrap_or(false)
                } else {
                    false
                };
                if refreshed {
                    continue;
                }
                return Err(err);
            }
            return Ok(resp);
        }
        unreachable!("send_signed returns within 2 attempts")
    }
}

fn push_extra_headers(
    headers: &mut [(HeaderName, HeaderValue); 10],
    hlen: &mut usize,
    extra_headers: &[ExtraHeader<'_>],
) -> Result<(), S3Error> {
    for eh in extra_headers {
        debug_assert!(*hlen < headers.len(), "too many request headers");
        let pair = match eh.name {
            "x-amz-checksum-mode" if eh.value == "ENABLED" => {
                (H_AMZ_CHECKSUM_MODE.clone(), V_CHECKSUM_ENABLED.clone())
            }
            "content-type" => (
                CONTENT_TYPE,
                HeaderValue::from_str(eh.value)
                    .map_err(|e| S3Error::InvalidRequest(format!("invalid Content-Type: {e}")))?,
            ),
            other => {
                let name = HeaderName::from_bytes(other.as_bytes()).map_err(|e| {
                    S3Error::InvalidRequest(format!("invalid header '{other}': {e}"))
                })?;
                let val = HeaderValue::from_str(eh.value)
                    .map_err(|e| S3Error::InvalidRequest(format!("invalid header value: {e}")))?;
                (name, val)
            }
        };
        headers[*hlen] = pair;
        *hlen += 1;
    }
    Ok(())
}

fn map_transport_error(err: TransportError) -> S3Error {
    match err {
        TransportError::ConnectTimeout(m) => S3Error::Timeout(m),
        TransportError::DnsNotFound(m) => S3Error::DnsNotFound(m),
        TransportError::DnsTransient(m) => S3Error::Transport(m),
        TransportError::Connect(e) => S3Error::Connect(e.to_string()),
        TransportError::ProxyConfig(m) => S3Error::ProxyConfig(m),
        TransportError::TlsHostnameMismatch(m) => S3Error::TlsHostnameMismatch(m),
        TransportError::TlsConfig(m) => S3Error::Tls(m),
        TransportError::InvalidRequest(m) => S3Error::InvalidRequest(m),
        TransportError::Tls(m) | TransportError::Proxy(m) | TransportError::Http(m) => {
            S3Error::Transport(m)
        }
    }
}

/// Convert an HTTP 200 `<Error>` XML payload returned by `ListObjectsV2` /
/// `ListObjectVersions` (some gateways/proxies emit HTTP 200 with an S3
/// `<Error>` body on late backend faults or throttles) into an `S3Error::Service`.
fn embedded_xml_error_to_s3_error(err: crate::s3::xml::S3ErrorXml, headers: &HeaderMap) -> S3Error {
    let request_id = vendor_request_id(headers);
    let request_id_2 = header_str(headers, "x-amz-id-2");
    let bucket_region = header_str(headers, "x-amz-bucket-region");
    let code = err.code.or_else(|| Some("InternalError".to_string()));
    let kind = crate::error::ErrorKind::from_s3_code(code.as_deref());
    let status = match kind {
        crate::error::ErrorKind::NoSuchBucket => 404,
        crate::error::ErrorKind::AccessDenied
        | crate::error::ErrorKind::ExpiredToken
        | crate::error::ErrorKind::SignatureDoesNotMatch
        | crate::error::ErrorKind::InvalidAccessKey => 403,
        crate::error::ErrorKind::PermanentRedirect => 301,
        crate::error::ErrorKind::BadRequest
        | crate::error::ErrorKind::AuthHeaderMalformed
        | crate::error::ErrorKind::ClockSkew => 400,
        crate::error::ErrorKind::NotImplemented => 501,
        crate::error::ErrorKind::TooManyRequests => 429,
        crate::error::ErrorKind::SlowDown | crate::error::ErrorKind::ServiceUnavailable => 503,
        _ if kind.is_setup_error() => 400,
        _ => 500,
    };
    S3Error::Service {
        status,
        code,
        message: err
            .message
            .map(|m| crate::redact::redact_sensitive_text(&m)),
        request_id: err.request_id.or(request_id),
        request_id_2: err.host_id.or(request_id_2),
        bucket_region,
        body_excerpt: None,
        has_s3_headers: true,
    }
}

fn is_truncated_xml_error(msg: &str) -> bool {
    msg.contains("truncated")
        || msg.contains("unclosed")
        || msg.contains("empty XML document")
        || msg.contains("missing result element")
        || msg.contains("missing CreateSessionResult")
}

fn map_xml_parse_error(msg: String) -> S3Error {
    if msg.contains("unexpected root element <") || msg.contains("unexpected empty root element <")
    {
        S3Error::UnsupportedResponse(msg)
    } else if is_truncated_xml_error(&msg) {
        S3Error::XmlParse(msg)
    } else {
        S3Error::MalformedResponse(msg)
    }
}

fn format_body_error(e: &hyper::Error) -> String {
    use std::error::Error as _;
    match e.source() {
        Some(src) => format!("body read error: {e}: {src}"),
        None => format!("body read error: {e}"),
    }
}

async fn stream_into_parser(
    mut body: PooledBody,
    mut feed: impl FnMut(&[u8]) -> Result<(), String>,
) -> Result<(), S3Error> {
    use http_body::Body as _;
    while let Some(frame_res) = body.frame().await {
        let frame = frame_res.map_err(|e| S3Error::Transport(format_body_error(&e)))?;
        if let Some(data) = frame.data_ref() {
            feed(data).map_err(map_xml_parse_error)?;
        }
        if body.is_end_stream() {
            break;
        }
    }
    Ok(())
}

async fn read_bounded_body(mut body: PooledBody, limit: usize) -> Result<Vec<u8>, S3Error> {
    use http_body::Body as _;
    let mut out = Vec::new();
    let mut drained = 0usize;
    while let Some(frame_res) = body.frame().await {
        let frame = frame_res.map_err(|e| S3Error::Transport(format_body_error(&e)))?;
        if let Some(data) = frame.data_ref() {
            let take = limit.saturating_sub(out.len()).min(data.len());
            if take > 0 {
                out.extend_from_slice(&data[..take]);
            }
            drained = drained.saturating_add(data.len());
            if drained >= MAX_ERROR_DRAIN_BYTES {
                // Drop oversized error/unexpected bodies instead of stalling until timeout.
                break;
            }
        }
        if body.is_end_stream() {
            break;
        }
    }
    Ok(out)
}

async fn drain_empty_body(mut body: PooledBody) {
    use http_body::Body as _;
    if body.is_end_stream() {
        return;
    }
    let mut drained = 0usize;
    while let Some(Ok(frame)) = body.frame().await {
        if let Some(data) = frame.data_ref() {
            drained = drained.saturating_add(data.len());
            if drained >= MAX_SMALL_BODY_BYTES {
                break;
            }
        }
        if body.is_end_stream() {
            break;
        }
    }
}

async fn read_service_error(resp: RawResponse) -> S3Error {
    let status = resp.status.as_u16();
    let req_id_hdr = vendor_request_id(&resp.headers);
    let req_id_2_hdr = header_str(&resp.headers, "x-amz-id-2");
    let bucket_region = header_str(&resp.headers, "x-amz-bucket-region");
    let has_s3_headers = headers_indicate_s3_storage(&resp.headers);
    let bytes = read_bounded_body(resp.body, MAX_SMALL_BODY_BYTES)
        .await
        .unwrap_or_default();
    let xml = if bytes.is_empty() {
        Default::default()
    } else {
        parse_error_xml(&bytes)
    };
    let body_excerpt = excerpt_of(&bytes);
    S3Error::Service {
        status,
        code: xml.code,
        message: xml
            .message
            .map(|m| crate::redact::redact_sensitive_text(&m)),
        request_id: xml.request_id.or(req_id_hdr),
        request_id_2: xml.host_id.or(req_id_2_hdr),
        bucket_region,
        body_excerpt,
        has_s3_headers,
    }
}

/// Whether HTTP response headers identify an S3 or S3-compatible object store
/// (AWS S3, Cloudflare R2, Backblaze B2, MinIO, Ceph RGW, Garage, SeaweedFS,
/// Alibaba OSS, Baidu BOS, Huawei OBS, Tencent COS). Prevents `HeadBucket`
/// virtual-hosted `404`/`400` responses (which carry no XML body) from falsely
/// triggering reverse-proxy Ingress path-style fallback.
fn headers_indicate_s3_storage(headers: &HeaderMap) -> bool {
    for (name, value) in headers {
        let n = name.as_str();
        if n == "cf-ray"
            || n.starts_with("x-amz-")
            || n.starts_with("x-oss-")
            || n.starts_with("x-bce-")
            || n.starts_with("x-obs-")
            || n.starts_with("x-cos-")
            || n.starts_with("x-minio-")
            || n.starts_with("x-rgw-")
            || n.starts_with("x-bz-")
        {
            return true;
        }
        if n == "server"
            && let Ok(v) = value.to_str()
        {
            let low = v.to_ascii_lowercase();
            if low.contains("amazons3")
                || low.contains("minio")
                || low.contains("cloudflare")
                || low.contains("ceph")
                || low.contains("radosgw")
                || low.contains("garage")
                || low.contains("seaweedfs")
                || low.contains("aliyunoss")
                || low.contains("bcebos")
                || low.contains("tencent-cos")
                || low.contains("backblaze")
                || low == "obs"
            {
                return true;
            }
        }
        if n == "content-type"
            && let Ok(v) = value.to_str()
            && v.to_ascii_lowercase().contains("xml")
        {
            return true;
        }
    }
    false
}

#[inline]
fn vendor_request_id(headers: &HeaderMap) -> Option<String> {
    for name in [
        "x-amz-request-id",
        "x-oss-request-id",
        "x-bce-request-id",
        "x-obs-request-id",
        "x-cos-request-id",
        "x-bz-request-id",
        "cf-ray",
    ] {
        if let Some(v) = header_str(headers, name) {
            return Some(v);
        }
    }
    None
}

#[inline]
fn header_str(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
}

fn excerpt_of(bytes: &[u8]) -> Option<String> {
    if bytes.is_empty() {
        return None;
    }
    // Redact over a bounded prefix larger than ERROR_EXCERPT_BYTES so a
    // reflected header/token straddling byte 512 is still redacted before cut.
    let scan_end = bytes.len().min(ERROR_EXCERPT_BYTES * 8);
    let raw = String::from_utf8_lossy(&bytes[..scan_end]);
    Some(crate::redact::redact_error_body(&raw, ERROR_EXCERPT_BYTES))
}

fn escape_xml_text(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(ch),
        }
    }
    out
}

#[cfg(test)]
#[path = "client_tests.rs"]
mod tests;
