//! AWS IAM Identity Center (SSO) credential provider with OIDC token refresh.
//!
//! Reads `~/.aws/sso/cache/<sha1>.json` (using `aws-lc-rs` SHA-1 directly with
//! zero extra crypto crates), refreshes expired tokens via SSO-OIDC `POST /token`
//! when `refreshToken` + `clientId` + `clientSecret` are present, and exchanges
//! the bearer token for temporary STS credentials via SSO Portal
//! `GET /federation/credentials`.

use super::{
    AuthHttpRequest, Credentials, CredentialsProvider, CredsError, CredsFuture,
    MAX_AUTH_RESPONSE_BYTES, fetch_auth_http, ini,
};
use crate::s3::endpoint::encode_uri_component_into;
use crate::s3::pool::S3Transport;
use aws_lc_rs::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest as sha1_digest};
use bytes::Bytes;
use http::header::{CONTENT_TYPE, HeaderName, HeaderValue};
use http::{Method, Uri};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const SSO_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const SSO_READ_TIMEOUT: Duration = Duration::from_secs(30);
const SSO_TOKEN_REFRESH_MARGIN: Duration = Duration::from_secs(60);

static H_SSO_BEARER: HeaderName = HeaderName::from_static("x-amz-sso_bearer_token");
static V_JSON: HeaderValue = HeaderValue::from_static("application/json");

#[derive(Debug, Clone)]
pub struct SsoConfig {
    /// Cache key string hashed with SHA-1 to locate `<sha1>.json`:
    /// `sso_session` name for `[sso-session]` profiles, or `sso_start_url` for legacy profiles.
    pub cache_key: String,
    /// Optional `sso_start_url` from `[sso-session]` or profile, used as a
    /// fallback key when locating OIDC client registration cache files.
    pub sso_start_url: Option<String>,
    pub sso_region: String,
    pub account_id: String,
    pub role_name: String,
    pub cache_dir: PathBuf,
    pub portal_endpoint_override: Option<String>,
    pub oidc_endpoint_override: Option<String>,
}

#[derive(Debug)]
pub struct SsoCredentialsProvider {
    transport: S3Transport,
    config: SsoConfig,
}

impl SsoCredentialsProvider {
    pub fn new(transport: S3Transport, config: SsoConfig) -> Self {
        Self { transport, config }
    }

    /// Resolve default SSO cache directory (`AWS_SSO_CACHE_DIR` or `~/.aws/sso/cache`).
    pub fn default_cache_dir() -> Option<PathBuf> {
        if let Ok(dir) = std::env::var("AWS_SSO_CACHE_DIR") {
            let trimmed = dir.trim();
            if !trimmed.is_empty() {
                return Some(PathBuf::from(trimmed));
            }
        }
        ini::home_dir().map(|h| h.join(".aws").join("sso").join("cache"))
    }

    fn cache_file_path(&self) -> PathBuf {
        let hash = sha1_hex_lower(self.config.cache_key.as_bytes());
        self.config.cache_dir.join(format!("{hash}.json"))
    }

    /// Look up fallback OIDC client registration (`clientId`, `clientSecret`,
    /// `registrationExpiresAt`) in `cache_dir` when the primary token cache
    /// entry omits embedded client credentials.
    fn find_fallback_registration(
        &self,
        entry_start_url: Option<&str>,
    ) -> Option<(String, String, Option<String>)> {
        let start_url = entry_start_url
            .filter(|s| !s.is_empty())
            .or(self.config.sso_start_url.as_deref());
        if let Some(url) = start_url
            && url != self.config.cache_key
        {
            let alt = self
                .config
                .cache_dir
                .join(format!("{}.json", sha1_hex_lower(url.as_bytes())));
            if let Some(reg) = read_registration_from_file(&alt) {
                return Some(reg);
            }
        }
        let read_dir = std::fs::read_dir(&self.config.cache_dir).ok()?;
        let mut fallback: Option<(String, String, Option<String>)> = None;
        for entry in read_dir.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("json") {
                continue;
            }
            let Ok(raw) = std::fs::read_to_string(&path) else {
                continue;
            };
            let Ok(reg) = serde_json::from_str::<SsoRegistrationFile>(&raw) else {
                continue;
            };
            let (Some(cid), Some(csec)) = (
                reg.client_id.filter(|s| !s.is_empty()),
                reg.client_secret.filter(|s| !s.is_empty()),
            ) else {
                continue;
            };
            if let (Some(want), Some(got)) = (start_url, reg.start_url.as_deref()) {
                if want == got {
                    return Some((cid, csec, reg.registration_expires_at));
                }
                continue;
            }
            if fallback.is_none() {
                fallback = Some((cid, csec, reg.registration_expires_at));
            }
        }
        fallback
    }
}

fn read_registration_from_file(path: &Path) -> Option<(String, String, Option<String>)> {
    let raw = std::fs::read_to_string(path).ok()?;
    let reg: SsoRegistrationFile = serde_json::from_str(&raw).ok()?;
    let cid = reg.client_id.filter(|s| !s.is_empty())?;
    let csec = reg.client_secret.filter(|s| !s.is_empty())?;
    Some((cid, csec, reg.registration_expires_at))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SsoRegistrationFile {
    #[serde(default)]
    start_url: Option<String>,
    #[serde(default)]
    client_id: Option<String>,
    #[serde(default)]
    client_secret: Option<String>,
    #[serde(default)]
    registration_expires_at: Option<String>,
}

/// Compute lowercase hex SHA-1 digest using the crate's existing `aws-lc-rs`.
pub fn sha1_hex_lower(input: &[u8]) -> String {
    let d = sha1_digest(&SHA1_FOR_LEGACY_USE_ONLY, input);
    crate::utils::encode_lower_hex(d.as_ref())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SsoCacheEntry {
    #[serde(default)]
    start_url: Option<String>,
    #[serde(default)]
    region: Option<String>,
    access_token: String,
    expires_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    client_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    client_secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    registration_expires_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    refresh_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OidcTokenResponse {
    access_token: String,
    expires_in: u64,
    #[serde(default)]
    refresh_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PortalCredentialsResponse {
    role_credentials: PortalRoleCredentials,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PortalRoleCredentials {
    access_key_id: String,
    secret_access_key: String,
    #[serde(default)]
    session_token: Option<String>,
    #[serde(default)]
    expiration: Option<i64>,
}

impl CredentialsProvider for SsoCredentialsProvider {
    fn provide_credentials(&self) -> CredsFuture<'_> {
        Box::pin(async move {
            let cache_path = self.cache_file_path();
            let raw = std::fs::read_to_string(&cache_path).map_err(|e| {
                CredsError::Provider(format!(
                    "SSO cached token not found at '{}': {e} (run `aws sso login`)",
                    cache_path.display()
                ))
            })?;
            let mut entry: SsoCacheEntry = serde_json::from_str(&raw).map_err(|_| {
                CredsError::Provider("SSO cache file contains invalid JSON".to_string())
            })?;

            let now = SystemTime::now();
            let token_expiry = crate::time_util::parse_rfc3339_system_time(entry.expires_at.trim())
                .map_err(|_| {
                    CredsError::Provider(
                        "SSO cache file has invalid expiresAt timestamp".to_string(),
                    )
                })?;

            let needs_refresh = token_expiry
                .checked_sub(SSO_TOKEN_REFRESH_MARGIN)
                .is_none_or(|refresh_at| now >= refresh_at);

            if needs_refresh {
                let refresh_tok = entry.refresh_token.clone().filter(|s| !s.is_empty());
                let client_reg = match (
                    entry.client_id.clone().filter(|s| !s.is_empty()),
                    entry.client_secret.clone().filter(|s| !s.is_empty()),
                ) {
                    (Some(cid), Some(csec)) => {
                        Some((cid, csec, entry.registration_expires_at.clone()))
                    }
                    _ => self.find_fallback_registration(entry.start_url.as_deref()),
                };

                if let (Some(refresh_tok), Some((client_id, client_secret, reg_exp))) =
                    (refresh_tok, client_reg)
                {
                    if let Some(reg_exp_str) =
                        reg_exp.as_deref().map(str::trim).filter(|s| !s.is_empty())
                    {
                        let reg_expiry = crate::time_util::parse_rfc3339_system_time(reg_exp_str)
                            .map_err(|_| {
                            CredsError::Provider(
                                "SSO cache file has invalid registrationExpiresAt timestamp"
                                    .to_string(),
                            )
                        })?;
                        if now >= reg_expiry {
                            return Err(CredsError::Provider(
                                "SSO client registration has expired (run `aws sso login`)"
                                    .to_string(),
                            ));
                        }
                    }
                    let refreshed = self
                        .refresh_oidc_token(&client_id, &client_secret, &refresh_tok)
                        .await?;
                    entry.access_token = refreshed.access_token;
                    if let Some(new_rt) = refreshed.refresh_token.filter(|s| !s.is_empty()) {
                        entry.refresh_token = Some(new_rt);
                    }
                    let new_exp = now
                        .checked_add(Duration::from_secs(refreshed.expires_in))
                        .ok_or_else(|| {
                            CredsError::Provider(format!(
                                "SSO OIDC token refresh returned out-of-range expiresIn ({})",
                                refreshed.expires_in
                            ))
                        })?;
                    entry.expires_at = crate::time_util::format_rfc3339_utc(new_exp);
                    if let Err(err) = write_cache_entry_atomic(&cache_path, &entry) {
                        log::warn!(
                            "failed to persist refreshed SSO cache '{}': {err}",
                            cache_path.display()
                        );
                    }
                } else if now >= token_expiry {
                    return Err(CredsError::Provider(
                        "SSO access token is expired and cannot be refreshed (run `aws sso login`)"
                            .to_string(),
                    ));
                }
            }

            self.fetch_portal_credentials(&entry.access_token).await
        })
    }
}

pub(crate) fn default_oidc_endpoint(sso_region: &str, use_fips: bool) -> String {
    let region = sso_region.trim();
    let suffix = crate::s3::endpoint::aws_dns_suffix(region);
    let host_prefix = if use_fips { "oidc-fips" } else { "oidc" };
    format!("https://{host_prefix}.{region}.{suffix}")
}

pub(crate) fn default_portal_endpoint(sso_region: &str, use_fips: bool) -> String {
    let region = sso_region.trim();
    let suffix = crate::s3::endpoint::aws_dns_suffix(region);
    let host_prefix = if use_fips {
        "portal.sso-fips"
    } else {
        "portal.sso"
    };
    format!("https://{host_prefix}.{region}.{suffix}")
}

impl SsoCredentialsProvider {
    async fn refresh_oidc_token(
        &self,
        client_id: &str,
        client_secret: &str,
        refresh_token: &str,
    ) -> Result<OidcTokenResponse, CredsError> {
        let explicit = self
            .config
            .oidc_endpoint_override
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let configured = if explicit.is_some()
            || ini::resolve_ignore_configured_endpoint_urls().map_err(CredsError::Provider)?
        {
            None
        } else {
            std::env::var("AWS_ENDPOINT_URL_SSO_OIDC")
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
        let base = match explicit.or(configured) {
            Some(ep) => ep,
            None => {
                let use_fips = ini::resolve_use_fips_endpoint().map_err(CredsError::Provider)?;
                default_oidc_endpoint(&self.config.sso_region, use_fips)
            }
        };

        let uri: Uri = format!("{}/token", base.trim_end_matches('/'))
            .parse()
            .map_err(|_| CredsError::Provider("invalid SSO OIDC endpoint URL".to_string()))?;

        let payload = serde_json::json!({
            "grantType": "refresh_token",
            "clientId": client_id,
            "clientSecret": client_secret,
            "refreshToken": refresh_token,
        });
        let body = Bytes::from(serde_json::to_vec(&payload).map_err(|e| {
            CredsError::Provider(format!("failed to encode SSO OIDC request: {e}"))
        })?);
        let headers = [(CONTENT_TYPE, V_JSON.clone())];

        let (status, resp) = fetch_auth_http(
            &self.transport,
            AuthHttpRequest {
                method: Method::POST,
                uri,
                headers: &headers,
                body,
                connect_timeout: SSO_CONNECT_TIMEOUT,
                read_timeout: SSO_READ_TIMEOUT,
                max_bytes: MAX_AUTH_RESPONSE_BYTES,
                label: "SSO OIDC token refresh",
                bypass_local_proxy: false,
            },
        )
        .await?;

        if !(200..300).contains(&status) {
            let msg = format!("SSO OIDC token refresh returned HTTP {status}");
            if status == 429 || status >= 500 {
                return Err(CredsError::Transient(msg));
            }
            return Err(CredsError::Provider(msg));
        }

        serde_json::from_slice(&resp).map_err(|_| {
            CredsError::Provider("SSO OIDC token refresh returned invalid JSON".to_string())
        })
    }

    async fn fetch_portal_credentials(
        &self,
        access_token: &str,
    ) -> Result<Credentials, CredsError> {
        let explicit = self
            .config
            .portal_endpoint_override
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let configured = if explicit.is_some()
            || ini::resolve_ignore_configured_endpoint_urls().map_err(CredsError::Provider)?
        {
            None
        } else {
            std::env::var("AWS_ENDPOINT_URL_SSO")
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
        let base = match explicit.or(configured) {
            Some(ep) => ep,
            None => {
                let use_fips = ini::resolve_use_fips_endpoint().map_err(CredsError::Provider)?;
                default_portal_endpoint(&self.config.sso_region, use_fips)
            }
        };

        let mut query = String::with_capacity(96);
        query.push_str("account_id=");
        encode_uri_component_into(&self.config.account_id, &mut query);
        query.push_str("&role_name=");
        encode_uri_component_into(&self.config.role_name, &mut query);

        let uri: Uri = format!(
            "{}/federation/credentials?{query}",
            base.trim_end_matches('/')
        )
        .parse()
        .map_err(|_| CredsError::Provider("invalid SSO Portal endpoint URL".to_string()))?;

        let bearer = HeaderValue::from_str(access_token).map_err(|_| {
            CredsError::Provider("SSO access token contains invalid HTTP header bytes".to_string())
        })?;
        let headers = [(H_SSO_BEARER.clone(), bearer)];

        let (status, resp) = fetch_auth_http(
            &self.transport,
            AuthHttpRequest {
                method: Method::GET,
                uri,
                headers: &headers,
                body: Bytes::new(),
                connect_timeout: SSO_CONNECT_TIMEOUT,
                read_timeout: SSO_READ_TIMEOUT,
                max_bytes: MAX_AUTH_RESPONSE_BYTES,
                label: "SSO Portal credentials",
                bypass_local_proxy: false,
            },
        )
        .await?;

        if !(200..300).contains(&status) {
            let msg = format!("SSO Portal getRoleCredentials returned HTTP {status}");
            if status == 429 || status >= 500 {
                return Err(CredsError::Transient(msg));
            }
            return Err(CredsError::Provider(msg));
        }

        let parsed: PortalCredentialsResponse = serde_json::from_slice(&resp).map_err(|_| {
            CredsError::Provider("SSO Portal returned invalid credentials JSON".to_string())
        })?;
        let rc = parsed.role_credentials;
        if rc.access_key_id.trim().is_empty() || rc.secret_access_key.is_empty() {
            return Err(CredsError::Provider(
                "SSO Portal returned empty credentials".to_string(),
            ));
        }
        let expiry = rc
            .expiration
            .and_then(|ms| u64::try_from(ms).ok())
            .and_then(|ms| UNIX_EPOCH.checked_add(Duration::from_millis(ms)));

        Ok(Credentials::new(
            rc.access_key_id,
            rc.secret_access_key,
            rc.session_token,
            expiry,
        ))
    }
}

fn write_cache_entry_atomic(path: &Path, entry: &SsoCacheEntry) -> std::io::Result<()> {
    use std::io::Write as _;
    use std::sync::atomic::{AtomicU64, Ordering};
    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    let json = serde_json::to_vec_pretty(entry).map_err(std::io::Error::other)?;
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(
        ".{}.tmp.{}.{}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("sso"),
        std::process::id(),
        seq
    ));
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
    }
    let write_res = (|| -> std::io::Result<()> {
        let mut f = opts.open(&tmp)?;
        f.write_all(&json)?;
        f.sync_all()?;
        drop(f);
        std::fs::rename(&tmp, path)
    })();
    if write_res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    write_res
}
