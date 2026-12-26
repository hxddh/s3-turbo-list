//! AWS STS `AssumeRole` and `AssumeRoleWithWebIdentity` credential providers.
//!
//! Reuses the crate's existing [`S3Transport`], [`sign_for_service`] (SigV4 with
//! `service = "sts"`), and streaming XML parser — zero AWS SDK crates required.

use super::{
    AuthHttpRequest, Credentials, CredentialsProvider, CredsError, CredsFuture,
    MAX_AUTH_RESPONSE_BYTES, SharedCredentialsProvider, fetch_auth_http,
};
use crate::s3::endpoint::encode_uri_component_into;
use crate::s3::pool::S3Transport;
use crate::s3::sigv4::{ExtraHeader, SigV4Signer, SignCredentials, SignRequest, sign_for_service};
use bytes::Bytes;
use http::header::{AUTHORIZATION, CONTENT_TYPE, HeaderName, HeaderValue};
use http::{Method, Uri};
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

const STS_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const STS_READ_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_WEB_IDENTITY_TOKEN_BYTES: usize = 1024 * 1024;

static H_AMZ_DATE: HeaderName = HeaderName::from_static("x-amz-date");
static H_AMZ_SECURITY_TOKEN: HeaderName = HeaderName::from_static("x-amz-security-token");
static V_FORM_URLENCODED: HeaderValue =
    HeaderValue::from_static("application/x-www-form-urlencoded");

/// Parameters for STS `AssumeRole` (SigV4-signed with source credentials).
#[derive(Debug, Clone)]
pub struct AssumeRoleConfig {
    pub role_arn: String,
    pub role_session_name: String,
    pub external_id: Option<String>,
    pub duration_seconds: Option<u64>,
    pub region: String,
    pub endpoint_override: Option<String>,
}

/// STS `AssumeRole` provider wrapping an upstream source credential provider.
#[derive(Debug)]
pub struct AssumeRoleProvider {
    transport: S3Transport,
    source: SharedCredentialsProvider,
    config: AssumeRoleConfig,
}

impl AssumeRoleProvider {
    pub fn new(
        transport: S3Transport,
        source: SharedCredentialsProvider,
        config: AssumeRoleConfig,
    ) -> Self {
        Self {
            transport,
            source,
            config,
        }
    }
}

impl CredentialsProvider for AssumeRoleProvider {
    fn provide_credentials(&self) -> CredsFuture<'_> {
        Box::pin(async move {
            let src = self.source.provide_credentials().await?;
            let (uri, host_header, canonical_uri) = resolve_sts_endpoint(
                &self.config.region,
                self.config.endpoint_override.as_deref(),
            )?;

            let mut form = String::with_capacity(256);
            append_form_param(&mut form, "Action", "AssumeRole");
            append_form_param(&mut form, "Version", "2011-06-15");
            append_form_param(&mut form, "RoleArn", &self.config.role_arn);
            append_form_param(&mut form, "RoleSessionName", &self.config.role_session_name);
            if let Some(ext) = self.config.external_id.as_deref().filter(|s| !s.is_empty()) {
                append_form_param(&mut form, "ExternalId", ext);
            }
            if let Some(dur) = self.config.duration_seconds {
                append_form_param(&mut form, "DurationSeconds", &dur.to_string());
            }

            let body_bytes = Bytes::from(form);
            let payload_sha = SigV4Signer::payload_sha256(&body_bytes);
            let signed = sign_for_service(
                "sts",
                SignRequest {
                    method: "POST",
                    canonical_uri: &canonical_uri,
                    canonical_query: "",
                    host_header: &host_header,
                    region: &self.config.region,
                    payload_sha256: &payload_sha,
                    extra_headers: &[ExtraHeader {
                        name: "content-type",
                        value: "application/x-www-form-urlencoded",
                    }],
                },
                SignCredentials {
                    access_key_id: &src.access_key_id,
                    secret_access_key: &src.secret_access_key,
                    session_token: src.session_token.as_deref(),
                },
                SystemTime::now(),
            );

            let auth_val = HeaderValue::from_str(&signed.authorization).map_err(|_| {
                CredsError::Provider("invalid Authorization header for STS AssumeRole".to_string())
            })?;
            let mut headers = vec![
                (CONTENT_TYPE, V_FORM_URLENCODED.clone()),
                (H_AMZ_DATE.clone(), signed.amz_date_header),
                (AUTHORIZATION, auth_val),
            ];
            if let Some(tok) = src.session_token.as_deref().filter(|s| !s.is_empty()) {
                let tok_val = HeaderValue::from_str(tok).map_err(|_| {
                    CredsError::Provider(
                        "invalid session token header for STS AssumeRole".to_string(),
                    )
                })?;
                headers.push((H_AMZ_SECURITY_TOKEN.clone(), tok_val));
            }

            let (status, resp) = fetch_auth_http(
                &self.transport,
                AuthHttpRequest {
                    method: Method::POST,
                    uri,
                    headers: &headers,
                    body: body_bytes,
                    connect_timeout: STS_CONNECT_TIMEOUT,
                    read_timeout: STS_READ_TIMEOUT,
                    max_bytes: MAX_AUTH_RESPONSE_BYTES,
                    label: "STS AssumeRole",
                    bypass_local_proxy: false,
                },
            )
            .await?;

            parse_sts_response(status, &resp, "STS AssumeRole")
        })
    }
}

/// Parameters for STS `AssumeRoleWithWebIdentity` (e.g. Kubernetes IRSA).
#[derive(Debug, Clone)]
pub struct WebIdentityConfig {
    pub role_arn: String,
    pub role_session_name: String,
    pub token_file: PathBuf,
    pub duration_seconds: Option<u64>,
    pub region: String,
    pub endpoint_override: Option<String>,
}

/// STS `AssumeRoleWithWebIdentity` provider that re-reads `token_file` on every
/// refresh so Kubernetes projected ServiceAccount tokens rotate seamlessly.
#[derive(Debug)]
pub struct WebIdentityProvider {
    transport: S3Transport,
    config: WebIdentityConfig,
}

impl WebIdentityProvider {
    pub fn new(transport: S3Transport, config: WebIdentityConfig) -> Self {
        Self { transport, config }
    }
}

impl CredentialsProvider for WebIdentityProvider {
    fn provide_credentials(&self) -> CredsFuture<'_> {
        Box::pin(async move {
            let meta = std::fs::metadata(&self.config.token_file).map_err(|e| {
                CredsError::Provider(format!(
                    "failed to read web identity token file '{}': {e}",
                    self.config.token_file.display()
                ))
            })?;
            if meta.len() as usize > MAX_WEB_IDENTITY_TOKEN_BYTES {
                return Err(CredsError::Provider(
                    "web identity token file exceeds 1 MiB limit".to_string(),
                ));
            }
            let raw_token = std::fs::read_to_string(&self.config.token_file).map_err(|e| {
                CredsError::Provider(format!(
                    "failed to read web identity token file '{}': {e}",
                    self.config.token_file.display()
                ))
            })?;
            let token = raw_token.trim();
            if token.is_empty() {
                return Err(CredsError::Provider(
                    "web identity token file is empty".to_string(),
                ));
            }

            let (uri, _, _) = resolve_sts_endpoint(
                &self.config.region,
                self.config.endpoint_override.as_deref(),
            )?;

            let mut form = String::with_capacity(token.len() + 256);
            append_form_param(&mut form, "Action", "AssumeRoleWithWebIdentity");
            append_form_param(&mut form, "Version", "2011-06-15");
            append_form_param(&mut form, "RoleArn", &self.config.role_arn);
            append_form_param(&mut form, "RoleSessionName", &self.config.role_session_name);
            append_form_param(&mut form, "WebIdentityToken", token);
            if let Some(dur) = self.config.duration_seconds {
                append_form_param(&mut form, "DurationSeconds", &dur.to_string());
            }

            let headers = [(CONTENT_TYPE, V_FORM_URLENCODED.clone())];
            let (status, resp) = fetch_auth_http(
                &self.transport,
                AuthHttpRequest {
                    method: Method::POST,
                    uri,
                    headers: &headers,
                    body: Bytes::from(form),
                    connect_timeout: STS_CONNECT_TIMEOUT,
                    read_timeout: STS_READ_TIMEOUT,
                    max_bytes: MAX_AUTH_RESPONSE_BYTES,
                    label: "STS AssumeRoleWithWebIdentity",
                    bypass_local_proxy: false,
                },
            )
            .await?;

            parse_sts_response(status, &resp, "STS AssumeRoleWithWebIdentity")
        })
    }
}

fn append_form_param(out: &mut String, key: &str, value: &str) {
    if !out.is_empty() {
        out.push('&');
    }
    encode_uri_component_into(key, out);
    out.push('=');
    encode_uri_component_into(value, out);
}

fn resolve_sts_endpoint(
    region: &str,
    explicit_override: Option<&str>,
) -> Result<(Uri, String, String), CredsError> {
    let explicit = explicit_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let configured = if explicit.is_some()
        || super::ini::resolve_ignore_configured_endpoint_urls().map_err(CredsError::Provider)?
    {
        None
    } else {
        std::env::var("AWS_ENDPOINT_URL_STS")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .or_else(|| {
                std::env::var("AWS_ENDPOINT_URL")
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
            })
    };
    let raw = match explicit.or(configured) {
        Some(ep) => ep,
        None => {
            let use_fips = super::ini::resolve_use_fips_endpoint().map_err(CredsError::Provider)?;
            let eff_region = if region.trim().is_empty() {
                "us-east-1"
            } else {
                region.trim()
            };
            let suffix = crate::s3::endpoint::aws_dns_suffix(eff_region);
            let host_prefix = if use_fips { "sts-fips" } else { "sts" };
            format!("https://{host_prefix}.{eff_region}.{suffix}/")
        }
    };

    let uri: Uri = raw
        .parse()
        .map_err(|_| CredsError::Provider("invalid STS endpoint URL".to_string()))?;
    let scheme = uri
        .scheme_str()
        .ok_or_else(|| CredsError::Provider("STS endpoint URL missing scheme".to_string()))?;
    let authority = uri
        .authority()
        .ok_or_else(|| CredsError::Provider("STS endpoint URL missing host".to_string()))?;
    let default_port: u16 = if scheme.eq_ignore_ascii_case("https") {
        443
    } else {
        80
    };
    let host_header = match authority.port_u16() {
        Some(p) if p != default_port => format!("{}:{p}", authority.host()),
        _ => authority.host().to_string(),
    };
    let canonical_uri = if uri.path().is_empty() {
        "/".to_string()
    } else {
        uri.path().to_string()
    };
    Ok((uri, host_header, canonical_uri))
}

fn parse_sts_response(status: u16, body: &[u8], label: &str) -> Result<Credentials, CredsError> {
    if !(200..300).contains(&status) {
        let err_xml = crate::s3::xml::parse_sts_error_xml(body);
        let code = err_xml.code.as_deref().unwrap_or("");
        let msg = err_xml.message.as_deref().unwrap_or("");
        let detail = match (code.is_empty(), msg.is_empty()) {
            (false, false) => format!("{label} failed ({code}: {msg}, HTTP {status})"),
            (false, true) => format!("{label} failed ({code}, HTTP {status})"),
            (true, false) => format!("{label} failed ({msg}, HTTP {status})"),
            (true, true) => format!("{label} returned HTTP {status}"),
        };
        let is_transient = status == 429
            || status >= 500
            || matches!(
                code,
                "Throttling"
                    | "ThrottlingException"
                    | "RequestLimitExceeded"
                    | "ServiceUnavailable"
                    | "InternalFailure"
                    | "IDPCommunicationError"
            );
        return if is_transient {
            Err(CredsError::Transient(detail))
        } else {
            Err(CredsError::Provider(detail))
        };
    }

    let parsed = crate::s3::xml::parse_sts_credentials_xml(body)
        .map_err(|e| CredsError::Provider(format!("{label} returned malformed XML: {e}")))?;
    let access_key_id = parsed
        .access_key_id
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| CredsError::Provider(format!("{label} response missing AccessKeyId")))?;
    let secret_access_key = parsed
        .secret_access_key
        .filter(|s| !s.is_empty())
        .ok_or_else(|| CredsError::Provider(format!("{label} response missing SecretAccessKey")))?;
    let expiry = match parsed.expiration.as_deref() {
        Some(raw) if !raw.trim().is_empty() => Some(
            crate::time_util::parse_rfc3339_system_time(raw.trim()).map_err(|_| {
                CredsError::Provider(format!("{label} response contained invalid Expiration"))
            })?,
        ),
        _ => None,
    };

    Ok(Credentials::new(
        access_key_id,
        secret_access_key,
        parsed.session_token,
        expiry,
    ))
}
