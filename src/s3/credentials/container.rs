//! Container (ECS / EKS Pod Identity) and EC2 IMDSv2 credential providers.
//!
//! Enforces strict SSRF host validation for `AWS_CONTAINER_CREDENTIALS_FULL_URI`
//! and honors `AWS_EC2_METADATA_DISABLED` with fast 1s connect/read timeouts.

use super::{
    AuthHttpRequest, Credentials, CredentialsProvider, CredsError, CredsFuture,
    MAX_AUTH_RESPONSE_BYTES, fetch_auth_http, parse_json_credentials,
};
use crate::s3::pool::S3Transport;
use bytes::Bytes;
use http::header::{AUTHORIZATION, HeaderName, HeaderValue};
use http::{Method, Uri};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const CONTAINER_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const CONTAINER_READ_TIMEOUT: Duration = Duration::from_secs(5);
const IMDS_CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
const IMDS_READ_TIMEOUT: Duration = Duration::from_secs(1);
const IMDS_TOKEN_TTL_SECS: u64 = 21_600;
const IMDS_TOKEN_REFRESH_SECS: u64 = 18_000;
const MAX_AUTH_TOKEN_FILE_BYTES: usize = 64 * 1024;

static H_IMDS_TTL: HeaderName = HeaderName::from_static("x-aws-ec2-metadata-token-ttl-seconds");
static H_IMDS_TOKEN: HeaderName = HeaderName::from_static("x-aws-ec2-metadata-token");

/// ECS (`AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`) and EKS Pod Identity / custom
/// (`AWS_CONTAINER_CREDENTIALS_FULL_URI`) credential provider.
#[derive(Debug, Clone)]
pub struct ContainerCredentialsProvider {
    transport: S3Transport,
    uri: Uri,
    auth_token_env: Option<String>,
    auth_token_file: Option<PathBuf>,
}

impl ContainerCredentialsProvider {
    /// Build from standard container environment variables if configured.
    /// Returns `Ok(None)` when neither relative nor full URI is set.
    pub fn from_env(transport: S3Transport) -> Result<Option<Self>, CredsError> {
        let rel = non_empty_env("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI");
        let full = non_empty_env("AWS_CONTAINER_CREDENTIALS_FULL_URI");
        let auth_token_env = non_empty_env("AWS_CONTAINER_AUTHORIZATION_TOKEN");
        let auth_token_file =
            non_empty_env("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE").map(PathBuf::from);

        let raw_uri = if let Some(rel) = rel {
            if rel.contains("://") {
                return Err(CredsError::Provider(
                    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI must be a relative path".to_string(),
                ));
            }
            if rel.starts_with('/') {
                format!("http://169.254.170.2{rel}")
            } else {
                format!("http://169.254.170.2/{rel}")
            }
        } else if let Some(full) = full {
            full
        } else {
            return Ok(None);
        };

        Self::from_uri(transport, &raw_uri, auth_token_env, auth_token_file).map(Some)
    }

    pub fn from_uri(
        transport: S3Transport,
        raw_uri: &str,
        auth_token_env: Option<String>,
        auth_token_file: Option<PathBuf>,
    ) -> Result<Self, CredsError> {
        let uri = validate_container_uri(raw_uri)?;
        Ok(Self {
            transport,
            uri,
            auth_token_env,
            auth_token_file,
        })
    }

    fn resolve_auth_header(&self) -> Result<Option<(HeaderName, HeaderValue)>, CredsError> {
        let raw = if let Some(path) = &self.auth_token_file {
            let meta = std::fs::metadata(path).map_err(|e| {
                CredsError::Provider(format!(
                    "failed to read AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE: {e}"
                ))
            })?;
            if meta.len() as usize > MAX_AUTH_TOKEN_FILE_BYTES {
                return Err(CredsError::Provider(
                    "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE exceeds 64 KiB limit".to_string(),
                ));
            }
            let text = std::fs::read_to_string(path).map_err(|e| {
                CredsError::Provider(format!(
                    "failed to read AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE: {e}"
                ))
            })?;
            Some(text.trim().to_string())
        } else {
            self.auth_token_env.clone()
        };

        let Some(token) = raw.filter(|t| !t.is_empty()) else {
            return Ok(None);
        };
        if token.contains('\r') || token.contains('\n') {
            return Err(CredsError::Provider(
                "container authorization token contains invalid newline characters".to_string(),
            ));
        }
        let val = HeaderValue::from_str(&token).map_err(|_| {
            CredsError::Provider(
                "container authorization token is not a valid HTTP header".to_string(),
            )
        })?;
        Ok(Some((AUTHORIZATION, val)))
    }
}

impl CredentialsProvider for ContainerCredentialsProvider {
    fn provide_credentials(&self) -> CredsFuture<'_> {
        Box::pin(async move {
            let mut headers = Vec::new();
            if let Some(auth) = self.resolve_auth_header()? {
                headers.push(auth);
            }
            let (status, body) = fetch_auth_http(
                &self.transport,
                AuthHttpRequest {
                    method: Method::GET,
                    uri: self.uri.clone(),
                    headers: &headers,
                    body: Bytes::new(),
                    connect_timeout: CONTAINER_CONNECT_TIMEOUT,
                    read_timeout: CONTAINER_READ_TIMEOUT,
                    max_bytes: MAX_AUTH_RESPONSE_BYTES,
                    label: "container credentials",
                    bypass_local_proxy: true,
                },
            )
            .await?;

            if !(200..300).contains(&status) {
                let msg = format!("container credentials endpoint returned HTTP {status}");
                if status == 429 || status >= 500 {
                    return Err(CredsError::Transient(msg));
                }
                return Err(CredsError::Provider(msg));
            }
            parse_json_credentials(&body, "container credentials")
        })
    }
}

/// Validate `AWS_CONTAINER_CREDENTIALS_FULL_URI` against AWS SDK SSRF rules:
/// - `https://` is permitted for any valid host (without embedded userinfo).
/// - `http://` is permitted ONLY for loopback (`localhost`, `127.0.0.0/8`, `::1`),
///   ECS link-local (`169.254.170.2`), or EKS Pod Identity (`169.254.170.23`, `fd00:ec2::23`).
pub fn validate_container_uri(raw: &str) -> Result<Uri, CredsError> {
    let trimmed = raw.trim();
    let uri: Uri = trimmed.parse().map_err(|_| {
        CredsError::Provider("invalid AWS_CONTAINER_CREDENTIALS_FULL_URI".to_string())
    })?;
    let scheme = uri
        .scheme_str()
        .map(str::to_ascii_lowercase)
        .ok_or_else(|| {
            CredsError::Provider("AWS_CONTAINER_CREDENTIALS_FULL_URI missing scheme".to_string())
        })?;
    let authority = uri.authority().ok_or_else(|| {
        CredsError::Provider("AWS_CONTAINER_CREDENTIALS_FULL_URI missing host".to_string())
    })?;
    if authority.as_str().contains('@') {
        return Err(CredsError::Provider(
            "AWS_CONTAINER_CREDENTIALS_FULL_URI must not contain userinfo".to_string(),
        ));
    }
    let host = authority.host();
    let bare_host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    match scheme.as_str() {
        "https" => Ok(uri),
        "http" => {
            if is_allowed_http_container_host(bare_host) {
                Ok(uri)
            } else {
                Err(CredsError::Provider(format!(
                    "AWS_CONTAINER_CREDENTIALS_FULL_URI host '{bare_host}' is not allowed over plaintext http"
                )))
            }
        }
        _ => Err(CredsError::Provider(format!(
            "AWS_CONTAINER_CREDENTIALS_FULL_URI uses unsupported scheme '{scheme}'"
        ))),
    }
}

fn is_allowed_http_container_host(host: &str) -> bool {
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    let Ok(ip) = host.parse::<IpAddr>() else {
        return false;
    };
    match ip {
        IpAddr::V4(v4) => {
            v4.is_loopback()
                || v4 == Ipv4Addr::new(169, 254, 170, 2)
                || v4 == Ipv4Addr::new(169, 254, 170, 23)
        }
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6 == Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0023)
                || v6.to_ipv4_mapped().is_some_and(|v4| {
                    v4.is_loopback()
                        || v4 == Ipv4Addr::new(169, 254, 170, 2)
                        || v4 == Ipv4Addr::new(169, 254, 170, 23)
                })
        }
    }
}

/// EC2 Instance Metadata Service v2 (IMDSv2) credential provider.
#[derive(Debug)]
pub struct ImdsV2Provider {
    transport: S3Transport,
    endpoint: String,
    disabled: bool,
    /// When `false` (final fallback in default chain), initial connect/timeout/404
    /// returns `CredsError::Missing` so non-EC2 machines report missing creds cleanly.
    /// Once credentials have succeeded at least once, subsequent transport errors
    /// always return `CredsError::Transient` so mid-run refreshes retry.
    required: bool,
    ever_succeeded: AtomicBool,
    token_cache: Mutex<Option<(String, Instant)>>,
}

impl ImdsV2Provider {
    pub fn from_env(transport: S3Transport, required: bool) -> Self {
        Self::with_endpoint_and_disabled(
            transport,
            resolve_imds_endpoint(),
            is_imds_disabled(),
            required,
        )
    }

    pub fn with_endpoint_and_disabled(
        transport: S3Transport,
        endpoint: String,
        disabled: bool,
        required: bool,
    ) -> Self {
        Self {
            transport,
            endpoint: endpoint.trim_end_matches('/').to_string(),
            disabled,
            required,
            ever_succeeded: AtomicBool::new(false),
            token_cache: Mutex::new(None),
        }
    }

    fn map_unavailable(&self, err: CredsError) -> CredsError {
        if !self.required && !self.ever_succeeded.load(Ordering::Acquire) {
            CredsError::Missing(crate::error::MISSING_CREDENTIALS_MESSAGE.to_string())
        } else {
            err
        }
    }

    async fn get_token(&self, force_refresh: bool) -> Result<String, CredsError> {
        if !force_refresh
            && let Ok(guard) = self.token_cache.lock()
            && let Some((tok, fetched_at)) = guard.as_ref()
            && fetched_at.elapsed() < Duration::from_secs(IMDS_TOKEN_REFRESH_SECS)
        {
            return Ok(tok.clone());
        }

        let uri: Uri = format!("{}/latest/api/token", self.endpoint)
            .parse()
            .map_err(|_| CredsError::Provider("invalid IMDS endpoint URL".to_string()))?;
        let ttl_val = HeaderValue::from_str(&IMDS_TOKEN_TTL_SECS.to_string()).expect("ASCII ttl");
        let headers = [(H_IMDS_TTL.clone(), ttl_val)];
        let (status, body) = fetch_auth_http(
            &self.transport,
            AuthHttpRequest {
                method: Method::PUT,
                uri,
                headers: &headers,
                body: Bytes::new(),
                connect_timeout: IMDS_CONNECT_TIMEOUT,
                read_timeout: IMDS_READ_TIMEOUT,
                max_bytes: 4096,
                label: "IMDSv2 token",
                bypass_local_proxy: true,
            },
        )
        .await
        .map_err(|e| self.map_unavailable(e))?;

        if !(200..300).contains(&status) {
            let err = if status == 429 || status >= 500 {
                CredsError::Transient(format!("IMDSv2 token endpoint returned HTTP {status}"))
            } else {
                CredsError::Provider(format!("IMDSv2 token endpoint returned HTTP {status}"))
            };
            return Err(self.map_unavailable(err));
        }

        let token = String::from_utf8_lossy(&body).trim().to_string();
        if token.is_empty() {
            return Err(self.map_unavailable(CredsError::Provider(
                "IMDSv2 returned empty session token".to_string(),
            )));
        }
        if let Ok(mut guard) = self.token_cache.lock() {
            *guard = Some((token.clone(), Instant::now()));
        }
        Ok(token)
    }

    async fn fetch_role_creds(&self, token: &str) -> Result<Result<Credentials, u16>, CredsError> {
        let tok_hdr = HeaderValue::from_str(token)
            .map_err(|_| CredsError::Provider("invalid IMDSv2 token header".to_string()))?;
        let headers = [(H_IMDS_TOKEN.clone(), tok_hdr)];

        let list_uri: Uri = format!(
            "{}/latest/meta-data/iam/security-credentials/",
            self.endpoint
        )
        .parse()
        .map_err(|_| CredsError::Provider("invalid IMDS role URI".to_string()))?;
        let (status, body) = fetch_auth_http(
            &self.transport,
            AuthHttpRequest {
                method: Method::GET,
                uri: list_uri,
                headers: &headers,
                body: Bytes::new(),
                connect_timeout: IMDS_CONNECT_TIMEOUT,
                read_timeout: IMDS_READ_TIMEOUT,
                max_bytes: 64 * 1024,
                label: "IMDSv2 role list",
                bypass_local_proxy: true,
            },
        )
        .await
        .map_err(|e| self.map_unavailable(e))?;

        if status == 401 {
            return Ok(Err(401));
        }
        if status == 404 {
            return Err(self.map_unavailable(CredsError::Missing(
                "no IAM role attached to EC2 instance metadata".to_string(),
            )));
        }
        if !(200..300).contains(&status) {
            let err = if status == 429 || status >= 500 {
                CredsError::Transient(format!("IMDSv2 role list returned HTTP {status}"))
            } else {
                CredsError::Provider(format!("IMDSv2 role list returned HTTP {status}"))
            };
            return Err(self.map_unavailable(err));
        }

        let role = String::from_utf8_lossy(&body)
            .lines()
            .map(str::trim)
            .find(|l| !l.is_empty())
            .map(str::to_string)
            .ok_or_else(|| {
                self.map_unavailable(CredsError::Missing(
                    "IMDSv2 returned no IAM role name".to_string(),
                ))
            })?;

        let mut encoded_role = String::with_capacity(role.len());
        crate::s3::endpoint::encode_uri_component_into(&role, &mut encoded_role);
        let creds_uri: Uri = format!(
            "{}/latest/meta-data/iam/security-credentials/{encoded_role}",
            self.endpoint
        )
        .parse()
        .map_err(|_| CredsError::Provider("invalid IMDS role credentials URI".to_string()))?;

        let (status, body) = fetch_auth_http(
            &self.transport,
            AuthHttpRequest {
                method: Method::GET,
                uri: creds_uri,
                headers: &headers,
                body: Bytes::new(),
                connect_timeout: IMDS_CONNECT_TIMEOUT,
                read_timeout: IMDS_READ_TIMEOUT,
                max_bytes: MAX_AUTH_RESPONSE_BYTES,
                label: "IMDSv2 credentials",
                bypass_local_proxy: true,
            },
        )
        .await
        .map_err(|e| self.map_unavailable(e))?;

        if status == 401 {
            return Ok(Err(401));
        }
        if !(200..300).contains(&status) {
            let err = if status == 429 || status >= 500 {
                CredsError::Transient(format!("IMDSv2 credentials returned HTTP {status}"))
            } else {
                CredsError::Provider(format!("IMDSv2 credentials returned HTTP {status}"))
            };
            return Err(self.map_unavailable(err));
        }

        let creds = parse_json_credentials(&body, "IMDSv2")?;
        self.ever_succeeded.store(true, Ordering::Release);
        Ok(Ok(creds))
    }
}

impl CredentialsProvider for ImdsV2Provider {
    fn provide_credentials(&self) -> CredsFuture<'_> {
        Box::pin(async move {
            if self.disabled {
                return Err(CredsError::Missing(
                    crate::error::MISSING_CREDENTIALS_MESSAGE.to_string(),
                ));
            }
            let token = self.get_token(false).await?;
            match self.fetch_role_creds(&token).await? {
                Ok(creds) => Ok(creds),
                Err(401) => {
                    // Cached token expired; fetch fresh token and retry once.
                    let fresh_token = self.get_token(true).await?;
                    match self.fetch_role_creds(&fresh_token).await? {
                        Ok(creds) => Ok(creds),
                        Err(status) => Err(self.map_unavailable(CredsError::Provider(format!(
                            "IMDSv2 rejected refreshed token with HTTP {status}"
                        )))),
                    }
                }
                Err(status) => Err(self.map_unavailable(CredsError::Provider(format!(
                    "IMDSv2 returned HTTP {status}"
                )))),
            }
        })
    }
}

pub fn is_imds_disabled() -> bool {
    std::env::var("AWS_EC2_METADATA_DISABLED")
        .ok()
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"))
}

fn resolve_imds_endpoint() -> String {
    if let Some(ep) = non_empty_env("AWS_EC2_METADATA_SERVICE_ENDPOINT") {
        return ep.trim_end_matches('/').to_string();
    }
    if let Some(mode) = non_empty_env("AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE")
        && mode.eq_ignore_ascii_case("ipv6")
    {
        return "http://[fd00:ec2::254]".to_string();
    }
    "http://169.254.169.254".to_string()
}

fn non_empty_env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}
