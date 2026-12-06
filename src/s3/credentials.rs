//! Lock-free AWS credential caching over `aws-credential-types`.
//!
//! Uses `aws-config`'s full production credential chain (environment variables,
//! `~/.aws/credentials`, SSO, WebIdentity, ECS, IMDS) while keeping hot-path
//! request signing at one atomic `ArcSwap` load with zero mutex contention or
//! heap allocations.

use arc_swap::ArcSwapOption;
use aws_credential_types::Credentials;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use http::HeaderValue;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::Mutex;

/// Refresh temporary credentials this far ahead of their `expiry` timestamp
/// so concurrent listing pages never hit a synchronous expiry cliff.
const REFRESH_MARGIN: Duration = Duration::from_secs(120);

/// Cooldown after a failed refresh or a short-lived credential refresh (< REFRESH_MARGIN)
/// so workers never spin-loop on IMDS/STS inside the refresh window.
const REFRESH_COOLDOWN: Duration = Duration::from_secs(15);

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

/// Snapshot of active credentials held inside `ArcSwapOption`.
#[derive(Clone)]
pub struct CachedCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
    /// Pre-validated HTTP header value for `x-amz-security-token` (zero per-request alloc).
    pub session_token_header: Option<HeaderValue>,
    pub expiry: Option<SystemTime>,
    /// Precomputed 64-bit hash of the secret key so SigV4 daily key caching
    /// can compare credential identity without keeping raw secret copies.
    pub secret_fingerprint: u64,
}

impl std::fmt::Debug for CachedCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CachedCredentials")
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"<redacted>")
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "<redacted>"),
            )
            .field("expiry", &self.expiry)
            .finish()
    }
}

impl CachedCredentials {
    pub fn from_aws(creds: Credentials) -> Self {
        let secret = creds.secret_access_key().to_string();
        let secret_fingerprint = fingerprint_secret(&secret);
        let session_token = creds.session_token().map(str::to_string);
        let session_token_header = session_token
            .as_deref()
            .and_then(|t| HeaderValue::from_str(t).ok());
        Self {
            access_key_id: creds.access_key_id().to_string(),
            secret_access_key: secret,
            session_token,
            session_token_header,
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

/// Lock-free credential cache with zero-allocation fast path and single-flight
/// stale-while-revalidate refresh.
pub struct CredentialsCache {
    provider: Option<SharedCredentialsProvider>,
    cached: ArcSwapOption<CachedCredentials>,
    refresh_lock: Mutex<()>,
    bg_refreshing: AtomicBool,
    /// Monotonic millis since `epoch` until which soft background refreshes are suppressed.
    epoch: Instant,
    cooldown_until_ms: AtomicU64,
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
            cached: ArcSwapOption::empty(),
            refresh_lock: Mutex::new(()),
            bg_refreshing: AtomicBool::new(false),
            epoch: Instant::now(),
            cooldown_until_ms: AtomicU64::new(0),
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
            cached: ArcSwapOption::from_pointee(CachedCredentials::from_aws(creds)),
            refresh_lock: Mutex::new(()),
            bg_refreshing: AtomicBool::new(false),
            epoch: Instant::now(),
            cooldown_until_ms: AtomicU64::new(0),
        }
    }

    /// Drop cached credentials (e.g. after `ExpiredToken`) so the next call
    /// forces a synchronous provider refresh.
    pub fn invalidate(&self) {
        self.cached.store(None);
        self.cooldown_until_ms.store(0, Ordering::Release);
    }

    #[inline]
    fn now_ms(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64
    }

    #[inline]
    fn in_cooldown(&self) -> bool {
        self.now_ms() < self.cooldown_until_ms.load(Ordering::Acquire)
    }

    #[inline]
    fn arm_cooldown(&self) {
        let until = self
            .now_ms()
            .saturating_add(REFRESH_COOLDOWN.as_millis() as u64);
        self.cooldown_until_ms.store(until, Ordering::Release);
    }

    /// Return fresh credentials. Fast path is a single atomic `ArcSwapOption::load_full`
    /// (zero heap allocations, zero string clones).
    pub async fn get(self: &Arc<Self>) -> Result<Arc<CachedCredentials>, CredsError> {
        let now = SystemTime::now();
        if let Some(c) = self.cached.load_full() {
            if c.is_fresh(now) {
                return Ok(c);
            }
            // Stale-while-revalidate: credentials are inside the 120s refresh
            // margin but still valid. Serve immediately and trigger at most one
            // background refresh (respecting failure/short-TTL cooldown).
            if c.is_valid(now) {
                if !self.in_cooldown() && !self.bg_refreshing.swap(true, Ordering::AcqRel) {
                    let this = Arc::clone(self);
                    tokio::spawn(async move {
                        let _ = this.refresh().await;
                        this.bg_refreshing.store(false, Ordering::Release);
                    });
                }
                return Ok(c);
            }
        }
        self.refresh().await
    }

    async fn refresh(&self) -> Result<Arc<CachedCredentials>, CredsError> {
        let _guard = self.refresh_lock.lock().await;
        let now = SystemTime::now();
        // Double-check after acquiring the single-flight lock.
        if let Some(c) = self.cached.load_full() {
            if c.is_fresh(now) || (c.is_valid(now) && self.in_cooldown()) {
                return Ok(c);
            }
        }
        let Some(provider) = &self.provider else {
            return Err(CredsError::Missing(
                crate::error::MISSING_CREDENTIALS_MESSAGE.to_string(),
            ));
        };
        match provider.provide_credentials().await {
            Ok(creds) => {
                let cached = Arc::new(CachedCredentials::from_aws(creds));
                let after = SystemTime::now();
                if !cached.is_fresh(after) {
                    // Provider returned credentials already inside the 120s window
                    // (e.g. IMDS pre-rotation or short-lived process creds): arm cooldown
                    // so we don't spin-loop refreshing on every request.
                    self.arm_cooldown();
                } else {
                    self.cooldown_until_ms.store(0, Ordering::Release);
                }
                self.cached.store(Some(Arc::clone(&cached)));
                Ok(cached)
            }
            Err(err) => {
                self.arm_cooldown();
                // Check validity against a fresh post-await clock so expired
                // credentials are never served after a slow failed refresh.
                let after = SystemTime::now();
                if let Some(existing) = self.cached.load_full()
                    && existing.is_valid(after)
                {
                    return Ok(existing);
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
