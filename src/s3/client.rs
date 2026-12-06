//! Direct typed S3 client over [`S3Transport`], [`CredentialsCache`],
//! [`SigV4Signer`], and streaming [`xml`](super::xml) parsers.

use crate::s3::credentials::{CredentialsCache, CredsError};
use crate::s3::endpoint::BucketEndpoint;
use crate::s3::pool::{PooledBody, RawResponse, S3Transport, TransportError};
use crate::s3::sigv4::{EMPTY_PAYLOAD_SHA256, ExtraHeader, SigV4Signer, build_canonical_query};
use crate::s3::xml::{
    ListV2Page, ListV2StreamParser, ListVersionsPage, ListVersionsStreamParser, parse_error_xml,
    parse_upload_id_xml,
};
use bytes::Bytes;
use http::header::{AUTHORIZATION, CONTENT_TYPE, HOST, HeaderName, HeaderValue, USER_AGENT};
use http::{HeaderMap, Method};
use http_body_util::BodyExt;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

const MAX_SMALL_BODY_BYTES: usize = 64 * 1024;
const ERROR_EXCERPT_BYTES: usize = 512;

static H_AMZ_DATE: HeaderName = HeaderName::from_static("x-amz-date");
static H_AMZ_CONTENT_SHA256: HeaderName = HeaderName::from_static("x-amz-content-sha256");
static H_AMZ_SECURITY_TOKEN: HeaderName = HeaderName::from_static("x-amz-security-token");
static H_AMZ_CHECKSUM_MODE: HeaderName = HeaderName::from_static("x-amz-checksum-mode");
static V_USER_AGENT: HeaderValue = HeaderValue::from_static("s3tl/2.0");
static V_CHECKSUM_ENABLED: HeaderValue = HeaderValue::from_static("ENABLED");
static V_EMPTY_SHA256: HeaderValue = HeaderValue::from_static(EMPTY_PAYLOAD_SHA256);

/// Shared runtime state across all `S3Client` instances of a run: one TLS
/// config, one DNS cache, one connection pool, and one credential cache.
#[derive(Clone, Debug)]
pub struct S3Shared {
    pub transport: S3Transport,
    pub credentials: Arc<CredentialsCache>,
    pub default_region: Option<String>,
}

impl S3Shared {
    /// Load AWS credentials and default region from the standard `aws-config`
    /// provider chain (`env`, `~/.aws/credentials`, SSO, WebIdentity, ECS, IMDS)
    /// and construct the shared direct HTTP/1.1 + HTTP/2 transport.
    pub async fn from_env(connect_timeout: Duration) -> Self {
        let sdk = aws_config::from_env().load().await;
        let credentials = Arc::new(CredentialsCache::new(sdk.credentials_provider()));
        let default_region = sdk.region().map(|r| r.to_string());
        let transport = S3Transport::new(connect_timeout);
        Self {
            transport,
            credentials,
            default_region,
        }
    }

    /// Build a shared state with an explicit credential provider (tests).
    #[cfg(test)]
    pub fn with_credentials(
        credentials: Arc<CredentialsCache>,
        default_region: Option<String>,
        connect_timeout: Duration,
    ) -> Self {
        Self {
            transport: S3Transport::new(connect_timeout),
            credentials,
            default_region,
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
    },
    /// No AWS credentials were found in any provider.
    MissingCredentials(String),
    /// A credential provider failed to load/refresh credentials.
    Credentials(String),
    /// Connect, DNS, TLS, or read timed out.
    Timeout(String),
    /// TCP connect or DNS resolution failed (endpoint unreachable).
    Connect(String),
    /// TLS, proxy, or HTTP stream transport error.
    Transport(String),
    /// Response XML was malformed or truncated.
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
            | S3Error::Timeout(m)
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

    pub fn message(&self) -> Option<&str> {
        match self {
            S3Error::Service { message, .. } => message.as_deref(),
            _ => None,
        }
    }

    pub fn request_id(&self) -> Option<&str> {
        match self {
            S3Error::Service { request_id, .. } => request_id.as_deref(),
            _ => None,
        }
    }

    pub fn request_id_2(&self) -> Option<&str> {
        match self {
            S3Error::Service { request_id_2, .. } => request_id_2.as_deref(),
            _ => None,
        }
    }

    pub fn bucket_region(&self) -> Option<&str> {
        match self {
            S3Error::Service { bucket_region, .. } => bucket_region.as_deref(),
            _ => None,
        }
    }

    pub fn body_excerpt(&self) -> Option<&str> {
        match self {
            S3Error::Service { body_excerpt, .. } => body_excerpt.as_deref(),
            _ => None,
        }
    }

    pub fn is_timeout(&self) -> bool {
        matches!(self, S3Error::Timeout(_))
    }

    pub fn is_connect(&self) -> bool {
        matches!(self, S3Error::Connect(_))
    }

    pub fn is_missing_credentials(&self) -> bool {
        matches!(self, S3Error::MissingCredentials(_))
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

/// One completed part for `CompleteMultipartUpload`.
#[derive(Debug, Clone)]
pub struct CompletedPart {
    pub part_number: i32,
    pub etag: String,
}

/// Bucket-scoped direct S3 client. Cheaply `Clone` via `Arc`.
#[derive(Clone, Debug)]
pub struct S3Client {
    inner: Arc<S3ClientInner>,
}

#[derive(Debug)]
struct S3ClientInner {
    endpoint: BucketEndpoint,
    shared: S3Shared,
    signer: SigV4Signer,
}

impl S3Client {
    pub fn new(
        shared: &S3Shared,
        bucket: &str,
        region: Option<&str>,
        endpoint_url: Option<&str>,
        force_path_style: bool,
    ) -> Result<Self, String> {
        let eff_region = region
            .filter(|r| !r.is_empty())
            .or(shared.default_region.as_deref())
            .unwrap_or("us-east-1");
        let endpoint = BucketEndpoint::resolve(bucket, eff_region, endpoint_url, force_path_style)?;
        Ok(Self {
            inner: Arc::new(S3ClientInner {
                endpoint,
                shared: shared.clone(),
                signer: SigV4Signer::new(),
            }),
        })
    }

    pub fn endpoint(&self) -> &BucketEndpoint {
        &self.inner.endpoint
    }

    pub fn bucket(&self) -> &str {
        &self.inner.endpoint.bucket
    }

    pub fn region(&self) -> &str {
        &self.inner.endpoint.region
    }

    /// Execute one `ListObjectsV2` request and stream-parse the response body
    /// directly into an [`ObjectPage`].
    pub async fn list_objects_v2(
        &self,
        req: &ListObjectsV2Request<'_>,
    ) -> Result<ListObjectsV2Response, S3Error> {
        let mut max_keys_buf = itoa::Buffer::new();
        let mut params: Vec<(&str, &str)> = Vec::with_capacity(7);
        params.push(("encoding-type", "url"));
        params.push(("list-type", "2"));
        if !req.prefix.is_empty() {
            params.push(("prefix", req.prefix));
        }
        if let Some(sa) = req.start_after.filter(|s| !s.is_empty()) {
            params.push(("start-after", sa));
        }
        if let Some(tok) = req.continuation_token.filter(|s| !s.is_empty()) {
            params.push(("continuation-token", tok));
        }
        if let Some(delim) = req.delimiter.filter(|s| !s.is_empty()) {
            params.push(("delimiter", delim));
        }
        if let Some(mk) = req.max_keys {
            params.push(("max-keys", max_keys_buf.format(mk)));
        }

        let resp = self
            .send_signed(
                Method::GET,
                self.inner.endpoint.bucket_path(),
                &params,
                &[],
                Bytes::new(),
            )
            .await?;

        let status = resp.status.as_u16();
        let request_id = header_str(&resp.headers, "x-amz-request-id");
        let request_id_2 = header_str(&resp.headers, "x-amz-id-2");
        if !resp.status.is_success() {
            return Err(read_service_error(resp).await);
        }

        let mut parser = ListV2StreamParser::new(req.summary_only, req.max_keys);
        stream_into_parser(resp.body, |chunk| parser.feed(chunk)).await?;
        let page = parser.finish().map_err(S3Error::XmlParse)?;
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
        let mut params: Vec<(&str, &str)> = Vec::with_capacity(7);
        params.push(("encoding-type", "url"));
        params.push(("versions", ""));
        if !req.prefix.is_empty() {
            params.push(("prefix", req.prefix));
        }
        if let Some(km) = req.key_marker.filter(|s| !s.is_empty()) {
            params.push(("key-marker", km));
        }
        if let Some(vm) = req.version_id_marker.filter(|s| !s.is_empty()) {
            params.push(("version-id-marker", vm));
        }
        if let Some(delim) = req.delimiter.filter(|s| !s.is_empty()) {
            params.push(("delimiter", delim));
        }
        if let Some(mk) = req.max_keys {
            params.push(("max-keys", max_keys_buf.format(mk)));
        }

        let resp = self
            .send_signed(
                Method::GET,
                self.inner.endpoint.bucket_path(),
                &params,
                &[],
                Bytes::new(),
            )
            .await?;

        let status = resp.status.as_u16();
        let request_id = header_str(&resp.headers, "x-amz-request-id");
        let request_id_2 = header_str(&resp.headers, "x-amz-id-2");
        if !resp.status.is_success() {
            return Err(read_service_error(resp).await);
        }

        let mut parser = ListVersionsStreamParser::new(req.max_keys);
        stream_into_parser(resp.body, |chunk| parser.feed(chunk)).await?;
        let page = parser.finish().map_err(S3Error::XmlParse)?;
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
            .send_signed(Method::HEAD, &path, &[], &extra, Bytes::new())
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
        let path = self.inner.endpoint.object_path(key);
        let resp = self
            .send_signed(Method::HEAD, &path, &[], &[], Bytes::new())
            .await?;
        if resp.status.is_success() {
            drain_empty_body(resp.body).await;
            return Ok(true);
        }
        if resp.status.as_u16() == 404 {
            drain_empty_body(resp.body).await;
            return Ok(false);
        }
        Err(read_service_error(resp).await)
    }

    /// Execute single-shot `PutObject`.
    pub async fn put_object(
        &self,
        key: &str,
        content_type: &str,
        body: Bytes,
    ) -> Result<(), S3Error> {
        let path = self.inner.endpoint.object_path(key);
        let extra = [ExtraHeader {
            name: "content-type",
            value: content_type,
        }];
        let resp = self
            .send_signed(Method::PUT, &path, &[], &extra, body)
            .await?;
        if !resp.status.is_success() {
            return Err(read_service_error(resp).await);
        }
        drain_empty_body(resp.body).await;
        Ok(())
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
            )
            .await?;
        if !resp.status.is_success() {
            return Err(read_service_error(resp).await);
        }
        let bytes = read_bounded_body(resp.body, MAX_SMALL_BODY_BYTES).await?;
        parse_upload_id_xml(&bytes).map_err(S3Error::XmlParse)
    }

    /// Execute `UploadPart` and return the server's `ETag` header.
    pub async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: i32,
        body: Bytes,
    ) -> Result<String, S3Error> {
        let path = self.inner.endpoint.object_path(key);
        let mut num_buf = itoa::Buffer::new();
        let params = [
            ("partNumber", num_buf.format(part_number)),
            ("uploadId", upload_id),
        ];
        let resp = self
            .send_signed(Method::PUT, &path, &params, &[], body)
            .await?;
        if !resp.status.is_success() {
            return Err(read_service_error(resp).await);
        }
        let etag = header_str(&resp.headers, "etag").unwrap_or_default();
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
            )
            .await?;
        let status = resp.status.as_u16();
        let request_id = header_str(&resp.headers, "x-amz-request-id");
        let request_id_2 = header_str(&resp.headers, "x-amz-id-2");
        if !resp.status.is_success() {
            return Err(read_service_error(resp).await);
        }
        // S3 can return HTTP 200 with an embedded `<Error>` body if internal
        // assembly fails after headers were sent.
        let bytes = read_bounded_body(resp.body, MAX_SMALL_BODY_BYTES).await?;
        if memchr::memmem::find(&bytes, b"<Error>").is_some() {
            let err = parse_error_xml(&bytes);
            if err.code.is_some() {
                let excerpt = excerpt_of(&bytes);
                return Err(S3Error::Service {
                    status: 500,
                    code: err.code,
                    message: err.message,
                    request_id: err.request_id.or(request_id),
                    request_id_2: err.host_id.or(request_id_2),
                    bucket_region: None,
                    body_excerpt: excerpt,
                });
            }
        }
        let _ = status;
        Ok(())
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
            .send_signed(Method::DELETE, &path, &[], &[], Bytes::new())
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
    ) -> Result<RawResponse, S3Error> {
        let creds = self
            .inner
            .shared
            .credentials
            .get()
            .await
            .map_err(|e| match e {
                CredsError::Missing(m) => S3Error::MissingCredentials(m),
                CredsError::Provider(m) => S3Error::Credentials(m),
            })?;

        let canonical_query = build_canonical_query(query_params);
        let path_and_query = if canonical_query.is_empty() {
            canonical_uri.to_string()
        } else {
            format!("{canonical_uri}?{canonical_query}")
        };

        let ep = &self.inner.endpoint;
        let payload_sha = if body.is_empty() {
            None
        } else {
            Some(SigV4Signer::payload_sha256(&body))
        };
        let sha_ref = payload_sha.as_deref().unwrap_or(EMPTY_PAYLOAD_SHA256);

        let signed = self.inner.signer.sign(
            method.as_str(),
            canonical_uri,
            &canonical_query,
            &ep.host_header,
            &ep.region,
            &creds,
            sha_ref,
            extra_headers,
            SystemTime::now(),
        );

        let mut headers = HeaderMap::with_capacity(8);
        headers.insert(
            HOST,
            HeaderValue::from_str(&ep.host_header)
                .map_err(|e| S3Error::Transport(format!("invalid Host header: {e}")))?,
        );
        headers.insert(USER_AGENT, V_USER_AGENT.clone());
        headers.insert(
            H_AMZ_DATE.clone(),
            HeaderValue::from_str(&signed.amz_date).expect("ASCII amz date"),
        );
        headers.insert(
            H_AMZ_CONTENT_SHA256.clone(),
            if body.is_empty() {
                V_EMPTY_SHA256.clone()
            } else {
                HeaderValue::from_str(&signed.content_sha256).expect("ASCII sha256")
            },
        );
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&signed.authorization)
                .map_err(|e| S3Error::Transport(format!("invalid Authorization header: {e}")))?,
        );
        if let Some(tok) = &signed.security_token {
            headers.insert(
                H_AMZ_SECURITY_TOKEN.clone(),
                HeaderValue::from_str(tok).map_err(|e| {
                    S3Error::Transport(format!("invalid session token header: {e}"))
                })?,
            );
        }
        for eh in extra_headers {
            match eh.name {
                "x-amz-checksum-mode" if eh.value == "ENABLED" => {
                    headers.insert(H_AMZ_CHECKSUM_MODE.clone(), V_CHECKSUM_ENABLED.clone());
                }
                "content-type" => {
                    headers.insert(
                        CONTENT_TYPE,
                        HeaderValue::from_str(eh.value).map_err(|e| {
                            S3Error::Transport(format!("invalid Content-Type: {e}"))
                        })?,
                    );
                }
                other => {
                    let name = HeaderName::from_bytes(other.as_bytes()).map_err(|e| {
                        S3Error::Transport(format!("invalid header '{other}': {e}"))
                    })?;
                    let val = HeaderValue::from_str(eh.value)
                        .map_err(|e| S3Error::Transport(format!("invalid header value: {e}")))?;
                    headers.insert(name, val);
                }
            }
        }

        self.inner
            .shared
            .transport
            .send(
                ep.scheme,
                &ep.host,
                ep.port,
                &ep.host_header,
                method,
                &path_and_query,
                headers,
                body,
            )
            .await
            .map_err(map_transport_error)
    }
}

fn map_transport_error(err: TransportError) -> S3Error {
    match err {
        TransportError::ConnectTimeout(m) => S3Error::Timeout(m),
        TransportError::Connect(e) => S3Error::Connect(e.to_string()),
        TransportError::Tls(m) | TransportError::Proxy(m) | TransportError::Http(m) => {
            S3Error::Transport(m)
        }
    }
}

async fn stream_into_parser(
    mut body: PooledBody,
    mut feed: impl FnMut(&[u8]) -> Result<(), String>,
) -> Result<(), S3Error> {
    while let Some(frame_res) = body.frame().await {
        let frame = frame_res.map_err(|e| S3Error::Transport(format!("body read error: {e}")))?;
        if let Some(data) = frame.data_ref() {
            feed(data).map_err(S3Error::XmlParse)?;
        }
    }
    Ok(())
}

async fn read_bounded_body(mut body: PooledBody, limit: usize) -> Result<Vec<u8>, S3Error> {
    let mut out = Vec::new();
    while let Some(frame_res) = body.frame().await {
        let frame = frame_res.map_err(|e| S3Error::Transport(format!("body read error: {e}")))?;
        if let Some(data) = frame.data_ref() {
            let take = limit.saturating_sub(out.len()).min(data.len());
            if take > 0 {
                out.extend_from_slice(&data[..take]);
            }
        }
    }
    Ok(out)
}

async fn drain_empty_body(mut body: PooledBody) {
    while let Some(Ok(_)) = body.frame().await {}
}

async fn read_service_error(resp: RawResponse) -> S3Error {
    let status = resp.status.as_u16();
    let req_id_hdr = header_str(&resp.headers, "x-amz-request-id");
    let req_id_2_hdr = header_str(&resp.headers, "x-amz-id-2");
    let bucket_region = header_str(&resp.headers, "x-amz-bucket-region");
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
        message: xml.message,
        request_id: xml.request_id.or(req_id_hdr),
        request_id_2: xml.host_id.or(req_id_2_hdr),
        bucket_region,
        body_excerpt,
    }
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
    let end = bytes.len().min(ERROR_EXCERPT_BYTES);
    Some(String::from_utf8_lossy(&bytes[..end]).into_owned())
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
