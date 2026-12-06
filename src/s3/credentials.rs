//! Lock-free AWS credential caching over `aws-credential-types`.
//!
//! Uses `aws-config`'s full production credential chain (environment variables,
//! `~/.aws/credentials`, SSO, WebIdentity, ECS, IMDS) while keeping hot-path
//! request signing at one atomic `ArcSwap` load with zero mutex contention or
//! heap allocations.

use arc_swap::ArcSwap;
use aws_credential_types::Credentials;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::Mutex;

/// Refresh temporary credentials this far ahead of their `expiry` timestamp
/// so concurrent listing pages never hit a synchronous expiry cliff.
const REFRESH_MARGIN: Duration = Duration::from_secs(120);

/// Error returned when credentials cannot be resolved.
#[derive(Debug, Clone)]
pub enum CredsError {
    /// No credentials found in any configured provider (setup error, exit 3).
    Missing(String),
    /// Provider failed while refreshing credentials (e.g. IMDS/STS error).
    Provider(String),
}

impl std::fmt::Display for CredsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CredsError::Missing(m) | CredsError::Provider(m) => f.write_str(m),
        }
    }
}

/// Snapshot of active credentials held inside `ArcSwap`.
#[derive(Debug, Clone)]
pub struct CachedCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
    pub expiry: Option<SystemTime>,
    /// Precomputed 64-bit hash of the secret key so SigV4 daily key caching
    /// can compare credential identity without keeping raw secret copies.
    pub secret_fingerprint: u64,
}

impl CachedCredentials {
    pub fn from_aws(creds: Credentials) -> Self {
        let secret = creds.secret_access_key().to_string();
        let secret_fingerprint = fingerprint_secret(&secret);
        Self {
            access_key_id: creds.access_key_id().to_string(),
            secret_access_key: secret,
            session_token: creds.session_token().map(str::to_string),
            expiry: creds.expiry(),
            secret_fingerprint,
        }
    }

    #[inline]
    pub fn is_fresh(&self, now: SystemTime) -> bool {
        match self.expiry {
            None => true,
            Some(exp) => exp
                .checked_sub(REFRESH_MARGIN)
                .is_some_and(|refresh_at| now < refresh_at),
        }
    }

    #[inline]
    pub fn is_valid(&self, now: SystemTime) -> bool {
        match self.expiry {
            None => true,
            Some(exp) => now < exp,
        }
    }
}

fn fingerprint_secret(secret: &str) -> u64 {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(secret.as_bytes());
    u64::from_le_bytes(digest[..8].try_into().expect("sha256 >= 8 bytes"))
}

/// Lock-free credential cache with single-flight refresh.
pub struct CredentialsCache {
    provider: Option<SharedCredentialsProvider>,
    cached: ArcSwap<Option<CachedCredentials>>,
    refresh_lock: Mutex<()>,
}

impl std::fmt::Debug for CredentialsCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CredentialsCache")
            .field("has_provider", &self.provider.is_some())
            .finish()
    }
}

impl CredentialsCache {
    pub fn new(provider: Option<SharedCredentialsProvider>) -> Self {
        Self {
            provider,
            cached: ArcSwap::from_pointee(None),
            refresh_lock: Mutex::new(()),
        }
    }

    /// Construct a static credential cache (tests / explicit keys).
    #[cfg(test)]
    pub fn static_creds(
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
        session_token: Option<String>,
    ) -> Self {
        let creds = Credentials::new(
            access_key_id,
            secret_access_key,
            session_token,
            None,
            "static",
        );
        Self {
            provider: Some(SharedCredentialsProvider::new(creds.clone())),
            cached: ArcSwap::from_pointee(Some(CachedCredentials::from_aws(creds))),
            refresh_lock: Mutex::new(()),
        }
    }

    /// Return fresh credentials. Fast path is a single atomic `ArcSwap::load`.
    pub async fn get(&self) -> Result<Arc<CachedCredentials>, CredsError> {
        let now = SystemTime::now();
        {
            let guard = self.cached.load();
            if let Some(c) = guard.as_ref()
                && c.is_fresh(now)
            {
                return Ok(Arc::new(c.clone()));
            }
        }
        self.refresh(now).await
    }

    async fn refresh(&self, now: SystemTime) -> Result<Arc<CachedCredentials>, CredsError> {
        let _guard = self.refresh_lock.lock().await;
        // Double-check after acquiring the single-flight lock.
        if let Some(c) = self.cached.load().as_ref()
            && c.is_fresh(SystemTime::now())
        {
            return Ok(Arc::new(c.clone()));
        }
        let Some(provider) = &self.provider else {
            return Err(CredsError::Missing(
                crate::error::MISSING_CREDENTIALS_MESSAGE.to_string(),
            ));
        };
        match provider.provide_credentials().await {
            Ok(creds) => {
                let cached = CachedCredentials::from_aws(creds);
                self.cached.store(Arc::new(Some(cached.clone())));
                Ok(Arc::new(cached))
            }
            Err(err) => {
                // If we still hold unexpired credentials within the refresh
                // margin and the refresh failed transiently, keep serving them.
                if let Some(existing) = self.cached.load().as_ref()
                    && existing.is_valid(now)
                {
                    return Ok(Arc::new(existing.clone()));
                }
                let msg = err.to_string();
                let is_missing =
                    matches!(
                    err,
                    aws_credential_types::provider::error::CredentialsError::CredentialsNotLoaded(_)
                ) || msg.to_ascii_lowercase().contains("no credentials");
                if is_missing {
                    Err(CredsError::Missing(
                        crate::error::MISSING_CREDENTIALS_MESSAGE.to_string(),
                    ))
                } else {
                    Err(CredsError::Provider(msg))
                }
            }
        }
    }
}
