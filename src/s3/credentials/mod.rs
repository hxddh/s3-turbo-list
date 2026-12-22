//! Native zero-SDK AWS credential resolution and lock-free caching.
//!
//! Resolves credentials through the complete standard AWS chain without any
//! `aws-config` or Smithy crates:
//! 1. Environment variables (`AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_SESSION_TOKEN`)
//! 2. Web Identity (`AWS_WEB_IDENTITY_TOKEN_FILE` + `AWS_ROLE_ARN`)
//! 3. Shared files (`~/.aws/credentials` & `~/.aws/config`, honoring `AWS_PROFILE`,
//!    static keys, `role_arn` + `source_profile`/`credential_source`/`web_identity_token_file`,
//!    `credential_process`, and AWS SSO `[sso-session]` / legacy SSO with OIDC refresh)
//! 4. Container credentials (ECS `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` & EKS Pod Identity
//!    `AWS_CONTAINER_CREDENTIALS_FULL_URI` with strict SSRF host validation)
//! 5. EC2 IMDSv2 (honoring `AWS_EC2_METADATA_DISABLED` with fast 1s timeouts)
//!
//! Hot-path S3 request signing remains a single lock-free `ArcSwapOption` load
//! with proactive pre-expiry background refresh and true single-flight wave sharing.

pub mod container;
pub mod ini;
pub mod process;
pub mod sso;
pub mod sts;

use crate::s3::pool::{PooledBody, S3Transport, TransportError};
use arc_swap::ArcSwapOption;
use bytes::Bytes;
use http::header::{HeaderName, HeaderValue};
use http::{Method, Uri};
use http_body_util::BodyExt;
use serde::Deserialize;
use std::collections::HashSet;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime};

/// Dedicated timeout budget for initial credential resolution (e.g. interactive
/// MFA / browser-login `credential_process`, whose own default timeout is 60s),
/// decoupled from the 10s per-page S3 request timeout.
pub const CREDENTIAL_RESOLVE_TIMEOUT_SECS: u64 = 65;

/// Refresh temporary credentials this far ahead of their `expiry` timestamp
/// so concurrent listing pages never hit a synchronous expiry cliff.
const REFRESH_MARGIN: Duration = Duration::from_secs(120);

/// Cooldown after a failed refresh or a short-lived credential refresh (< REFRESH_MARGIN)
/// so workers never spin-loop on IMDS/STS inside the refresh window.
const REFRESH_COOLDOWN: Duration = Duration::from_secs(15);

/// Upper bound on credential-provider HTTP response bodies (IMDS/ECS/STS/SSO).
pub(super) const MAX_AUTH_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

/// Maximum `source_profile` role-chaining depth before aborting.
const MAX_PROFILE_CHAIN_DEPTH: usize = 8;

/// Resolved AWS access credentials.
#[derive(Clone)]
pub struct Credentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
    pub expiry: Option<SystemTime>,
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials")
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

impl Credentials {
    pub fn new(
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
        session_token: Option<String>,
        expiry: Option<SystemTime>,
    ) -> Self {
        Self {
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            session_token,
            expiry,
        }
    }

    pub fn into_provider(self) -> SharedCredentialsProvider {
        Arc::new(StaticCredentialsProvider(self))
    }
}

/// Error returned when credentials cannot be resolved.
#[derive(Debug, Clone)]
pub enum CredsError {
    /// No credentials found in any configured provider (setup error, exit 3).
    Missing(String),
    /// Transient failure while refreshing credentials (e.g. IMDS/STS timeout or 5xx).
    Transient(String),
    /// Permanent provider/configuration failure (e.g. invalid profile or STS refusal).
    Provider(String),
}

impl std::fmt::Display for CredsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CredsError::Missing(m) | CredsError::Transient(m) | CredsError::Provider(m) => {
                f.write_str(m)
            }
        }
    }
}

impl std::error::Error for CredsError {}

/// Boxed future returned by [`CredentialsProvider`].
pub type CredsFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Credentials, CredsError>> + Send + 'a>>;

/// Native async credential provider interface.
pub trait CredentialsProvider: Send + Sync + std::fmt::Debug {
    fn provide_credentials(&self) -> CredsFuture<'_>;
}

/// Type-erased shared credential provider.
pub type SharedCredentialsProvider = Arc<dyn CredentialsProvider>;

/// Static in-memory credentials provider.
#[derive(Debug, Clone)]
pub struct StaticCredentialsProvider(pub Credentials);

impl CredentialsProvider for StaticCredentialsProvider {
    fn provide_credentials(&self) -> CredsFuture<'_> {
        let creds = self.0.clone();
        Box::pin(async move { Ok(creds) })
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
    pub fn from_credentials(creds: Credentials) -> Self {
        let secret = creds.secret_access_key;
        let secret_fingerprint = fingerprint_secret(&secret);
        let session_token = creds
            .session_token
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty());
        let session_token_header = session_token
            .as_deref()
            .and_then(|t| HeaderValue::from_str(t).ok());
        Self {
            access_key_id: creds.access_key_id,
            secret_access_key: secret,
            session_token,
            session_token_header,
            expiry: creds.expiry,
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
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, secret.as_bytes());
    u64::from_le_bytes(digest.as_ref()[..8].try_into().expect("sha256 >= 8 bytes"))
}

type FlightOutcome = Result<Arc<CachedCredentials>, CredsError>;

struct InFlightSlot {
    id: u64,
    rx: tokio::sync::watch::Receiver<Option<FlightOutcome>>,
}

#[derive(Default)]
struct FlightState {
    next_id: u64,
    in_flight: Option<InFlightSlot>,
}

/// Cancellation-safe guard for the elected single-flight refresh leader.
/// If the leader future is dropped/cancelled mid-refresh, `Drop` clears the
/// active slot and drops `tx` so queued waiters wake up and elect a new leader.
struct FlightLeaderGuard<'a> {
    cache: &'a CredentialsCache,
    id: u64,
    tx: Option<tokio::sync::watch::Sender<Option<FlightOutcome>>>,
}

impl FlightLeaderGuard<'_> {
    fn finish(mut self, outcome: FlightOutcome) {
        {
            let mut state = self
                .cache
                .flight_state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if state.in_flight.as_ref().is_some_and(|s| s.id == self.id) {
                state.in_flight = None;
            }
        }
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(outcome));
        }
    }
}

impl Drop for FlightLeaderGuard<'_> {
    fn drop(&mut self) {
        if self.tx.is_some() {
            let mut state = self
                .cache
                .flight_state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if state.in_flight.as_ref().is_some_and(|s| s.id == self.id) {
                state.in_flight = None;
            }
        }
    }
}

/// Lock-free credential cache with zero-allocation fast path and true
/// single-flight wave sharing for both proactive and post-expiry refreshes.
pub struct CredentialsCache {
    provider: Option<SharedCredentialsProvider>,
    cached: ArcSwapOption<CachedCredentials>,
    flight_state: std::sync::Mutex<FlightState>,
    bg_refreshing: AtomicBool,
    /// Monotonic millis since `epoch` until which soft background refreshes are suppressed.
    epoch: Instant,
    cooldown_until_ms: AtomicU64,
    /// Separate cooldown armed ONLY when the provider itself returns already-expired
    /// credentials, preventing tight refresh loops without ever returning expired
    /// creds during a normal pre-expiry cooldown.
    expired_cred_cooldown_until_ms: AtomicU64,
    /// Separate cooldown for explicit `refresh_after_expiry` calls so a failed
    /// soft background refresh never blocks a real `ExpiredToken` recovery.
    expiry_cooldown_until_ms: AtomicU64,
    /// Dedicated cooldown for speculative `HEAD` 400/403 refreshes (which carry
    /// no XML body to distinguish `ExpiredToken` from `AccessDenied`), armed
    /// unconditionally so ACL-denied `HeadObject` batches never trigger an STS storm.
    head_expiry_cooldown_until_ms: AtomicU64,
}

struct BgRefreshGuard(Arc<CredentialsCache>);

impl Drop for BgRefreshGuard {
    fn drop(&mut self) {
        self.0.bg_refreshing.store(false, Ordering::Release);
    }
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
            flight_state: std::sync::Mutex::new(FlightState::default()),
            bg_refreshing: AtomicBool::new(false),
            epoch: Instant::now(),
            cooldown_until_ms: AtomicU64::new(0),
            expired_cred_cooldown_until_ms: AtomicU64::new(0),
            expiry_cooldown_until_ms: AtomicU64::new(0),
            head_expiry_cooldown_until_ms: AtomicU64::new(0),
        }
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

    #[inline]
    fn in_expired_cred_cooldown(&self) -> bool {
        self.now_ms() < self.expired_cred_cooldown_until_ms.load(Ordering::Acquire)
    }

    #[inline]
    fn arm_expired_cred_cooldown(&self) {
        let until = self
            .now_ms()
            .saturating_add(REFRESH_COOLDOWN.as_millis() as u64);
        self.expired_cred_cooldown_until_ms
            .store(until, Ordering::Release);
    }

    #[inline]
    fn in_expiry_cooldown(&self) -> bool {
        self.now_ms() < self.expiry_cooldown_until_ms.load(Ordering::Acquire)
    }

    #[inline]
    fn arm_expiry_cooldown(&self) {
        let until = self
            .now_ms()
            .saturating_add(REFRESH_COOLDOWN.as_millis() as u64);
        self.expiry_cooldown_until_ms
            .store(until, Ordering::Release);
    }

    #[inline]
    fn in_head_expiry_cooldown(&self) -> bool {
        self.now_ms() < self.head_expiry_cooldown_until_ms.load(Ordering::Acquire)
    }

    #[inline]
    fn arm_head_expiry_cooldown(&self) {
        let until = self
            .now_ms()
            .saturating_add(REFRESH_COOLDOWN.as_millis() as u64);
        self.head_expiry_cooldown_until_ms
            .store(until, Ordering::Release);
    }

    /// Return fresh credentials at the current wall-clock time.
    pub async fn get(self: &Arc<Self>) -> Result<Arc<CachedCredentials>, CredsError> {
        self.get_at(SystemTime::now()).await
    }

    /// Return fresh credentials using a caller-supplied `now` timestamp (avoids
    /// a redundant `SystemTime::now()` syscall when the caller also signs).
    pub async fn get_at(
        self: &Arc<Self>,
        now: SystemTime,
    ) -> Result<Arc<CachedCredentials>, CredsError> {
        if let Some(c) = self.cached.load_full() {
            if c.is_fresh(now) {
                return Ok(c);
            }
            if c.is_valid(now) {
                if !self.in_cooldown() && !self.bg_refreshing.swap(true, Ordering::AcqRel) {
                    let guard = BgRefreshGuard(Arc::clone(self));
                    tokio::spawn(async move {
                        let _guard = guard;
                        let _ = _guard.0.refresh().await;
                    });
                }
                return Ok(c);
            }
            if self.in_expired_cred_cooldown() {
                return Ok(c);
            }
        }
        self.refresh().await
    }

    #[inline]
    fn same_creds(a: &CachedCredentials, b: &CachedCredentials) -> bool {
        a.access_key_id == b.access_key_id
            && a.secret_fingerprint == b.secret_fingerprint
            && a.session_token == b.session_token
    }

    fn apply_fresh_creds(&self, fresh: &Arc<CachedCredentials>) {
        let after = SystemTime::now();
        if !fresh.is_valid(after) {
            self.arm_expired_cred_cooldown();
            self.cooldown_until_ms.store(0, Ordering::Release);
        } else if !fresh.is_fresh(after) {
            self.arm_cooldown();
            self.expired_cred_cooldown_until_ms
                .store(0, Ordering::Release);
        } else {
            self.cooldown_until_ms.store(0, Ordering::Release);
            self.expired_cred_cooldown_until_ms
                .store(0, Ordering::Release);
        }
        let prev = self.cached.load_full();
        let changed = prev.as_ref().is_none_or(|p| !Self::same_creds(p, fresh));
        if changed {
            self.expiry_cooldown_until_ms.store(0, Ordering::Release);
        }
        self.cached.store(Some(Arc::clone(fresh)));
    }

    fn begin_leader_locked<'a>(&'a self, state: &mut FlightState) -> FlightLeaderGuard<'a> {
        state.next_id = state.next_id.wrapping_add(1);
        let id = state.next_id;
        let (tx, rx) = tokio::sync::watch::channel(None);
        state.in_flight = Some(InFlightSlot { id, rx });
        FlightLeaderGuard {
            cache: self,
            id,
            tx: Some(tx),
        }
    }

    async fn run_leader(
        &self,
        guard: FlightLeaderGuard<'_>,
        provider: &SharedCredentialsProvider,
        log_rejection: bool,
    ) -> FlightOutcome {
        let outcome = match provider.provide_credentials().await {
            Ok(creds) => {
                let fresh = Arc::new(CachedCredentials::from_credentials(creds));
                self.apply_fresh_creds(&fresh);
                Ok(fresh)
            }
            Err(err) => {
                if log_rejection {
                    log::warn!("credential refresh after rejection failed: {err}");
                }
                Err(err)
            }
        };
        guard.finish(outcome.clone());
        outcome
    }

    async fn await_flight(
        mut rx: tokio::sync::watch::Receiver<Option<FlightOutcome>>,
    ) -> Option<FlightOutcome> {
        rx.wait_for(|v| v.is_some())
            .await
            .ok()
            .and_then(|v| v.clone())
    }

    async fn refresh(&self) -> Result<Arc<CachedCredentials>, CredsError> {
        loop {
            enum Action<'a> {
                Cached(Arc<CachedCredentials>),
                Wait(tokio::sync::watch::Receiver<Option<FlightOutcome>>),
                Lead(FlightLeaderGuard<'a>, SharedCredentialsProvider),
                Missing,
            }
            let action = {
                let mut state = self.flight_state.lock().unwrap_or_else(|e| e.into_inner());
                let now = SystemTime::now();
                if let Some(c) = self.cached.load_full()
                    && (c.is_fresh(now)
                        || (c.is_valid(now) && self.in_cooldown())
                        || (!c.is_valid(now) && self.in_expired_cred_cooldown()))
                {
                    Action::Cached(c)
                } else if let Some(slot) = &state.in_flight {
                    Action::Wait(slot.rx.clone())
                } else if let Some(provider) = &self.provider {
                    let guard = self.begin_leader_locked(&mut state);
                    Action::Lead(guard, Arc::clone(provider))
                } else {
                    Action::Missing
                }
            };

            let outcome = match action {
                Action::Cached(c) => return Ok(c),
                Action::Missing => {
                    return Err(CredsError::Missing(
                        crate::error::MISSING_CREDENTIALS_MESSAGE.to_string(),
                    ));
                }
                Action::Lead(guard, provider) => self.run_leader(guard, &provider, false).await,
                Action::Wait(rx) => match Self::await_flight(rx).await {
                    Some(out) => out,
                    // Leader was cancelled before finishing; loop to re-check/elect a new leader.
                    None => continue,
                },
            };

            return match outcome {
                Ok(fresh) => Ok(fresh),
                Err(ce) => {
                    let after = SystemTime::now();
                    if let Some(existing) = self.cached.load_full()
                        && existing.is_valid(after)
                    {
                        self.arm_cooldown();
                        return Ok(existing);
                    }
                    self.cooldown_until_ms.store(0, Ordering::Release);
                    self.expired_cred_cooldown_until_ms
                        .store(0, Ordering::Release);
                    Err(ce)
                }
            };
        }
    }

    /// Force a single-flight credential refresh after the endpoint rejects a
    /// request with `ExpiredToken` / `InvalidToken` / `TokenRefreshRequired`.
    pub async fn refresh_after_expiry(
        &self,
        rejected: &CachedCredentials,
    ) -> Result<bool, CredsError> {
        self.refresh_after_rejection(rejected, false).await
    }

    /// Speculative single-flight refresh after a `HEAD` 400/403 (which has no
    /// error XML body). Armed with an unconditional cooldown so ACL-denied
    /// `HeadObject` streams cannot repeatedly invoke STS `AssumeRole`.
    pub async fn refresh_after_head_rejection(
        &self,
        rejected: &CachedCredentials,
    ) -> Result<bool, CredsError> {
        self.refresh_after_rejection(rejected, true).await
    }

    async fn refresh_after_rejection(
        &self,
        rejected: &CachedCredentials,
        speculative_head: bool,
    ) -> Result<bool, CredsError> {
        loop {
            enum Action<'a> {
                Done(bool),
                Wait(tokio::sync::watch::Receiver<Option<FlightOutcome>>),
                Lead(FlightLeaderGuard<'a>, SharedCredentialsProvider),
            }
            let action = {
                let mut state = self.flight_state.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(current) = self.cached.load_full()
                    && !Self::same_creds(&current, rejected)
                {
                    Action::Done(true)
                } else if let Some(slot) = &state.in_flight {
                    // Join the active wave so 64–256 concurrent workers hitting
                    // `ExpiredToken` during a transient STS/IMDS outage share one
                    // provider call instead of queuing serially.
                    Action::Wait(slot.rx.clone())
                } else if speculative_head {
                    if self.in_head_expiry_cooldown() {
                        Action::Done(false)
                    } else if let Some(provider) = &self.provider {
                        // Arm unconditionally before calling the provider so even a
                        // rotating STS provider is queried at most once per cooldown
                        // window when `HeadObject` fails due to object ACLs (HTTP 403).
                        self.arm_head_expiry_cooldown();
                        let guard = self.begin_leader_locked(&mut state);
                        Action::Lead(guard, Arc::clone(provider))
                    } else {
                        Action::Done(false)
                    }
                } else if self.in_expiry_cooldown() {
                    Action::Done(false)
                } else if let Some(provider) = &self.provider {
                    let guard = self.begin_leader_locked(&mut state);
                    Action::Lead(guard, Arc::clone(provider))
                } else {
                    Action::Done(false)
                }
            };

            let outcome = match action {
                Action::Done(refreshed) => return Ok(refreshed),
                Action::Lead(guard, provider) => self.run_leader(guard, &provider, true).await,
                Action::Wait(rx) => match Self::await_flight(rx).await {
                    Some(out) => out,
                    // Leader was cancelled before finishing; loop to re-check/elect a new leader.
                    None => continue,
                },
            };

            return match outcome {
                Ok(fresh) => {
                    if Self::same_creds(&fresh, rejected) {
                        if !speculative_head {
                            self.arm_expiry_cooldown();
                        }
                        Ok(false)
                    } else {
                        Ok(true)
                    }
                }
                Err(ce) => {
                    if !speculative_head {
                        if matches!(ce, CredsError::Transient(_)) {
                            // Do not arm `expiry_cooldown` or fatally abort with
                            // `ExpiredToken` on a transient STS/IMDS outage: let
                            // callers retry as `CredentialsTransient`.
                            return Err(ce);
                        }
                        self.arm_expiry_cooldown();
                    }
                    Ok(false)
                }
            };
        }
    }
}

// ── Standard AWS default credential chain & region resolution ──

/// Resolve the ambient signing region purely from local sources
/// (`AWS_REGION`, `AWS_DEFAULT_REGION`, and `~/.aws/config` / `~/.aws/credentials`)
/// with zero network I/O.
pub fn resolve_local_region() -> Option<String> {
    for var in ["AWS_REGION", "AWS_DEFAULT_REGION"] {
        if let Ok(val) = std::env::var(var) {
            if val.bytes().all(|b| b == b' ' || b == b'\t') {
                continue;
            }
            let trimmed = val.trim_matches(|c| c == ' ' || c == '\t');
            if super::endpoint::validate_region(trimmed).is_ok() {
                return Some(trimmed.to_string());
            }
        }
    }
    ini::resolve_profile_region().filter(|r| super::endpoint::validate_region(r).is_ok())
}

/// Build the default AWS credential provider chain for the current environment.
pub fn default_credentials_provider(
    transport: S3Transport,
    region: String,
) -> Option<SharedCredentialsProvider> {
    Some(Arc::new(DefaultChainProvider::new(transport, region)))
}

#[derive(Debug)]
struct DefaultChainProvider {
    transport: S3Transport,
    region: String,
    /// Persistent IMDSv2 provider so its token cache and `ever_succeeded` latch
    /// survive across mid-run refreshes.
    imds: Arc<container::ImdsV2Provider>,
}

impl DefaultChainProvider {
    fn new(transport: S3Transport, region: String) -> Self {
        let imds = Arc::new(container::ImdsV2Provider::from_env(
            transport.clone(),
            false,
        ));
        Self {
            transport,
            region,
            imds,
        }
    }

    fn resolve_active_provider(&self) -> Result<Option<SharedCredentialsProvider>, CredsError> {
        // 1. Environment variables.
        if let Some(env_provider) = env_credentials_provider()? {
            return Ok(Some(env_provider));
        }

        // 2. Shared AWS config / credentials files (~/.aws/config & ~/.aws/credentials).
        // Matches AWS CLI / `aws-config` precedence so an explicitly configured
        // profile (e.g. `AWS_PROFILE=other` inside an EKS pod) is never shadowed
        // by ambient IRSA `AWS_WEB_IDENTITY_TOKEN_FILE`, and a typo'd explicit
        // `AWS_PROFILE` fails fast instead of silently falling back to container
        // or EC2 instance roles.
        let files = ini::AwsIniFiles::load_default();
        let explicit_profile = ini::explicit_profile_name();
        let profile_name = explicit_profile.as_deref().unwrap_or("default");
        if explicit_profile.is_some() && files.profile(profile_name).is_none() {
            return Err(CredsError::Provider(format!(
                "AWS profile '{profile_name}' was not found in AWS config/credentials files"
            )));
        }
        if let Some(profile_provider) = build_profile_provider(
            &files,
            profile_name,
            &self.transport,
            &self.region,
            &mut HashSet::new(),
            0,
        )? {
            return Ok(Some(profile_provider));
        }

        // 3. Web Identity Token from environment (EKS IRSA / OIDC).
        if let Some(wi_provider) = env_web_identity_provider(&self.transport, &self.region)? {
            return Ok(Some(wi_provider));
        }

        // 4. Container credentials (ECS / EKS Pod Identity).
        if let Some(container_provider) =
            container::ContainerCredentialsProvider::from_env(self.transport.clone())?
        {
            return Ok(Some(Arc::new(container_provider)));
        }

        // 5. EC2 IMDSv2 (fast 1s timeout; immediately returns Missing when disabled).
        if !container::is_imds_disabled() {
            return Ok(Some(Arc::clone(&self.imds) as SharedCredentialsProvider));
        }

        Ok(None)
    }
}

impl CredentialsProvider for DefaultChainProvider {
    fn provide_credentials(&self) -> CredsFuture<'_> {
        Box::pin(async move {
            match self.resolve_active_provider()? {
                Some(provider) => provider.provide_credentials().await,
                None => Err(CredsError::Missing(
                    crate::error::MISSING_CREDENTIALS_MESSAGE.to_string(),
                )),
            }
        })
    }
}

fn non_empty_env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn env_credentials_provider() -> Result<Option<SharedCredentialsProvider>, CredsError> {
    let ak = non_empty_env("AWS_ACCESS_KEY_ID");
    let sk = std::env::var("AWS_SECRET_ACCESS_KEY")
        .ok()
        .filter(|v| !v.is_empty());
    let tok = non_empty_env("AWS_SESSION_TOKEN");
    match (ak, sk) {
        (Some(ak), Some(sk)) => Ok(Some(Credentials::new(ak, sk, tok, None).into_provider())),
        (Some(_), None) => Err(CredsError::Provider(
            "AWS_ACCESS_KEY_ID is set without AWS_SECRET_ACCESS_KEY".to_string(),
        )),
        (None, Some(_)) => Err(CredsError::Provider(
            "AWS_SECRET_ACCESS_KEY is set without AWS_ACCESS_KEY_ID".to_string(),
        )),
        (None, None) => Ok(None),
    }
}

fn env_web_identity_provider(
    transport: &S3Transport,
    region: &str,
) -> Result<Option<SharedCredentialsProvider>, CredsError> {
    let token_file = non_empty_env("AWS_WEB_IDENTITY_TOKEN_FILE");
    let role_arn = non_empty_env("AWS_ROLE_ARN");
    match (token_file, role_arn) {
        (Some(tf), Some(arn)) => {
            let session_name = non_empty_env("AWS_ROLE_SESSION_NAME")
                .unwrap_or_else(|| "s3tl-web-identity".to_string());
            Ok(Some(Arc::new(sts::WebIdentityProvider::new(
                transport.clone(),
                sts::WebIdentityConfig {
                    role_arn: arn,
                    role_session_name: session_name,
                    token_file: PathBuf::from(tf),
                    duration_seconds: None,
                    region: region.to_string(),
                    endpoint_override: None,
                },
            ))))
        }
        _ => Ok(None),
    }
}

/// Resolve a named profile from parsed `~/.aws/config` + `~/.aws/credentials`
/// with cycle detection and bounded `source_profile` depth.
pub fn build_profile_provider(
    files: &ini::AwsIniFiles,
    profile_name: &str,
    transport: &S3Transport,
    fallback_region: &str,
    visited: &mut HashSet<String>,
    depth: usize,
) -> Result<Option<SharedCredentialsProvider>, CredsError> {
    if depth > MAX_PROFILE_CHAIN_DEPTH {
        return Err(CredsError::Provider(format!(
            "profile role assumption chain exceeded maximum depth ({MAX_PROFILE_CHAIN_DEPTH})"
        )));
    }
    if !visited.insert(profile_name.to_string()) {
        return Err(CredsError::Provider(format!(
            "circular source_profile reference involving profile '{profile_name}'"
        )));
    }

    let Some(profile) = files.profile(profile_name) else {
        return Ok(None);
    };

    let eff_region = profile
        .get("region")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback_region)
        .to_string();

    // A. `role_arn` (AssumeRole or profile WebIdentity).
    if let Some(role_arn) = profile
        .get("role_arn")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        let session_name = profile
            .get("role_session_name")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .unwrap_or("s3tl-session")
            .to_string();
        let external_id = profile
            .get("external_id")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let duration_seconds = profile
            .get("duration_seconds")
            .and_then(|s| s.trim().parse::<u64>().ok());

        if let Some(tf) = profile
            .get("web_identity_token_file")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            return Ok(Some(Arc::new(sts::WebIdentityProvider::new(
                transport.clone(),
                sts::WebIdentityConfig {
                    role_arn: role_arn.to_string(),
                    role_session_name: session_name,
                    token_file: PathBuf::from(tf),
                    duration_seconds,
                    region: eff_region,
                    endpoint_override: None,
                },
            ))));
        }

        if profile
            .get("mfa_serial")
            .map(|s| s.trim())
            .is_some_and(|s| !s.is_empty())
        {
            return Err(CredsError::Provider(format!(
                "profile '{profile_name}' configures mfa_serial, but interactive MFA prompts are not supported; use credential_process (e.g. aws-vault or `aws configure export-credentials --format process`), AWS SSO, or exported temporary STS credentials"
            )));
        }

        let source_provider: SharedCredentialsProvider = if let Some(src_profile) = profile
            .get("source_profile")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            if src_profile == profile_name {
                // Self-referencing `source_profile` is only valid if static keys
                // live directly on the same profile (matches AWS CLI behavior).
                static_creds_from_profile(profile)?.ok_or_else(|| {
                    CredsError::Provider(format!(
                        "circular source_profile reference involving profile '{profile_name}'"
                    ))
                })?
            } else {
                build_profile_provider(
                    files,
                    src_profile,
                    transport,
                    &eff_region,
                    visited,
                    depth + 1,
                )?
                .ok_or_else(|| {
                    CredsError::Provider(format!(
                        "source_profile '{src_profile}' referenced by profile '{profile_name}' has no credentials"
                    ))
                })?
            }
        } else if let Some(cred_source) = profile
            .get("credential_source")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            match cred_source {
                "Environment" => env_credentials_provider()?.ok_or_else(|| {
                    CredsError::Provider(format!(
                        "profile '{profile_name}' requires credential_source=Environment, but AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY are not set"
                    ))
                })?,
                "Ec2InstanceMetadata" => {
                    Arc::new(container::ImdsV2Provider::from_env(transport.clone(), true))
                }
                "EcsContainer" => {
                    let cp = container::ContainerCredentialsProvider::from_env(transport.clone())?
                        .ok_or_else(|| {
                            CredsError::Provider(format!(
                                "profile '{profile_name}' requires credential_source=EcsContainer, but no container credentials URI is set"
                            ))
                        })?;
                    Arc::new(cp)
                }
                other => {
                    return Err(CredsError::Provider(format!(
                        "profile '{profile_name}' has unsupported credential_source '{other}'"
                    )));
                }
            }
        } else {
            return Err(CredsError::Provider(format!(
                "profile '{profile_name}' sets role_arn without source_profile, credential_source, or web_identity_token_file"
            )));
        };

        return Ok(Some(Arc::new(sts::AssumeRoleProvider::new(
            transport.clone(),
            source_provider,
            sts::AssumeRoleConfig {
                role_arn: role_arn.to_string(),
                role_session_name: session_name,
                external_id,
                duration_seconds,
                region: eff_region,
                endpoint_override: None,
            },
        ))));
    }

    // B. Static keys directly in profile (matches AWS SDK/CLI precedence: static keys override sso_*).
    if let Some(static_provider) = static_creds_from_profile(profile)? {
        return Ok(Some(static_provider));
    }

    // C. External `credential_process`.
    if let Some(cmd) = profile
        .get("credential_process")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        return Ok(Some(Arc::new(process::CredentialProcessProvider::new(
            cmd.to_string(),
        ))));
    }

    // D. AWS SSO (`sso_session` or legacy `sso_start_url`).
    if let Some(account_id) = profile
        .get("sso_account_id")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        && let Some(role_name) = profile
            .get("sso_role_name")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
    {
        let (cache_key, sso_region, sso_start_url) = if let Some(sess_name) = profile
            .get("sso_session")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            let sess = files.sso_session(sess_name).ok_or_else(|| {
                CredsError::Provider(format!(
                    "profile '{profile_name}' references missing [sso-session {sess_name}]"
                ))
            })?;
            let reg = sess
                .get("sso_region")
                .or_else(|| profile.get("sso_region"))
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    CredsError::Provider(format!("[sso-session {sess_name}] is missing sso_region"))
                })?;
            let start_url = sess
                .get("sso_start_url")
                .or_else(|| profile.get("sso_start_url"))
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            (sess_name.to_string(), reg.to_string(), start_url)
        } else if let Some(start_url) = profile
            .get("sso_start_url")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            let reg = profile
                .get("sso_region")
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    CredsError::Provider(format!(
                        "SSO profile '{profile_name}' is missing sso_region"
                    ))
                })?;
            (
                start_url.to_string(),
                reg.to_string(),
                Some(start_url.to_string()),
            )
        } else {
            return Err(CredsError::Provider(format!(
                "SSO profile '{profile_name}' requires sso_session or sso_start_url"
            )));
        };

        let cache_dir = sso::SsoCredentialsProvider::default_cache_dir().ok_or_else(|| {
            CredsError::Provider("cannot locate SSO cache directory (HOME is not set)".to_string())
        })?;

        return Ok(Some(Arc::new(sso::SsoCredentialsProvider::new(
            transport.clone(),
            sso::SsoConfig {
                cache_key,
                sso_start_url,
                sso_region,
                account_id: account_id.to_string(),
                role_name: role_name.to_string(),
                cache_dir,
                portal_endpoint_override: None,
                oidc_endpoint_override: None,
            },
        ))));
    }

    if profile
        .get("login_session")
        .map(|s| s.trim())
        .is_some_and(|s| !s.is_empty())
    {
        return Err(CredsError::Provider(format!(
            "profile '{profile_name}' uses AWS CLI login_session (`aws login`), which is not natively supported; configure `credential_process = aws configure export-credentials --profile {profile_name} --format process` or export temporary credentials via `eval \"$(aws configure export-credentials --profile {profile_name} --format env)\"`"
        )));
    }

    Ok(None)
}

fn static_creds_from_profile(
    profile: &ini::ProfileMap,
) -> Result<Option<SharedCredentialsProvider>, CredsError> {
    let ak = profile
        .get("aws_access_key_id")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty());
    let sk = profile
        .get("aws_secret_access_key")
        .filter(|s| !s.is_empty());
    let tok = profile
        .get("aws_session_token")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    match (ak, sk) {
        (Some(ak), Some(sk)) => Ok(Some(
            Credentials::new(ak.to_string(), sk.clone(), tok, None).into_provider(),
        )),
        (Some(_), None) | (None, Some(_)) => Err(CredsError::Provider(
            "AWS profile sets only one of aws_access_key_id / aws_secret_access_key".to_string(),
        )),
        (None, None) => Ok(None),
    }
}

// ── Shared bounded HTTP & JSON helpers for native credential providers ──

#[allow(clippy::too_many_arguments)]
pub(super) async fn fetch_auth_http(
    transport: &S3Transport,
    method: Method,
    uri: Uri,
    headers: &[(HeaderName, HeaderValue)],
    body: Bytes,
    connect_timeout: Duration,
    read_timeout: Duration,
    max_bytes: usize,
    label: &str,
) -> Result<(u16, Bytes), CredsError> {
    fetch_auth_http_inner(
        transport,
        method,
        uri,
        headers,
        body,
        connect_timeout,
        read_timeout,
        max_bytes,
        label,
        false,
    )
    .await
}

/// Like [`fetch_auth_http`], but bypasses `HTTP_PROXY`/`HTTPS_PROXY` for
/// loopback hosts (`localhost`, `127.0.0.0/8`, `::1`) as well as AWS link-local
/// hosts so local container/IMDS credential tokens never traverse a proxy.
#[allow(clippy::too_many_arguments)]
pub(super) async fn fetch_auth_http_local(
    transport: &S3Transport,
    method: Method,
    uri: Uri,
    headers: &[(HeaderName, HeaderValue)],
    body: Bytes,
    connect_timeout: Duration,
    read_timeout: Duration,
    max_bytes: usize,
    label: &str,
) -> Result<(u16, Bytes), CredsError> {
    fetch_auth_http_inner(
        transport,
        method,
        uri,
        headers,
        body,
        connect_timeout,
        read_timeout,
        max_bytes,
        label,
        true,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn fetch_auth_http_inner(
    transport: &S3Transport,
    method: Method,
    uri: Uri,
    headers: &[(HeaderName, HeaderValue)],
    body: Bytes,
    connect_timeout: Duration,
    read_timeout: Duration,
    max_bytes: usize,
    label: &str,
    bypass_local_proxy: bool,
) -> Result<(u16, Bytes), CredsError> {
    let scoped = transport.with_connect_timeout(connect_timeout);
    let header_budget = connect_timeout.saturating_add(read_timeout);
    let req_fut = async {
        if bypass_local_proxy {
            scoped
                .send_uri_bypass_local_proxy(method, uri, headers, body)
                .await
        } else {
            scoped.send_uri(method, uri, headers, body).await
        }
    };
    let raw = tokio::time::timeout(header_budget, req_fut)
        .await
        .map_err(|_| CredsError::Transient(format!("{label} request timed out")))?
        .map_err(|e| classify_transport_error(e, label))?;

    let resp_bytes = tokio::time::timeout(
        read_timeout,
        read_bounded_auth_body(raw.body, max_bytes, label),
    )
    .await
    .map_err(|_| CredsError::Transient(format!("{label} response body timed out")))??;

    Ok((raw.status.as_u16(), resp_bytes))
}

fn classify_transport_error(err: TransportError, label: &str) -> CredsError {
    match err {
        TransportError::InvalidRequest(m)
        | TransportError::ProxyConfig(m)
        | TransportError::TlsHostnameMismatch(m)
        | TransportError::TlsConfig(m) => CredsError::Provider(format!("{label}: {m}")),
        TransportError::Connect(e) => CredsError::Transient(format!("{label}: {e}")),
        TransportError::DnsNotFound(m)
        | TransportError::DnsTransient(m)
        | TransportError::ConnectTimeout(m)
        | TransportError::Tls(m)
        | TransportError::Proxy(m)
        | TransportError::Http(m) => CredsError::Transient(format!("{label}: {m}")),
    }
}

async fn read_bounded_auth_body(
    mut body: PooledBody,
    limit: usize,
    label: &str,
) -> Result<Bytes, CredsError> {
    use http_body::Body as _;
    let mut out = Vec::new();
    while let Some(frame_res) = body.frame().await {
        let frame = frame_res.map_err(|e| CredsError::Transient(format!("{label}: {e}")))?;
        if let Some(data) = frame.data_ref() {
            if out.len().saturating_add(data.len()) > limit {
                return Err(CredsError::Provider(format!(
                    "{label} response exceeded {limit} bytes"
                )));
            }
            out.extend_from_slice(data);
        }
        if body.is_end_stream() {
            break;
        }
    }
    Ok(Bytes::from(out))
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct JsonCredentialsPayload {
    access_key_id: String,
    secret_access_key: String,
    #[serde(default)]
    token: Option<String>,
    #[serde(default)]
    session_token: Option<String>,
    #[serde(default)]
    expiration: Option<String>,
}

pub(super) fn parse_json_credentials(body: &[u8], label: &str) -> Result<Credentials, CredsError> {
    let parsed: JsonCredentialsPayload = serde_json::from_slice(body)
        .map_err(|_| CredsError::Provider(format!("{label} returned invalid JSON")))?;
    if parsed.access_key_id.trim().is_empty() || parsed.secret_access_key.is_empty() {
        return Err(CredsError::Provider(format!(
            "{label} returned empty AccessKeyId or SecretAccessKey"
        )));
    }
    let session_token = parsed.token.or(parsed.session_token);
    let expiry = match parsed.expiration.as_deref() {
        Some(raw) if !raw.trim().is_empty() => Some(
            crate::time_util::parse_rfc3339_system_time(raw.trim()).map_err(|_| {
                CredsError::Provider(format!("{label} returned invalid Expiration timestamp"))
            })?,
        ),
        _ => None,
    };
    Ok(Credentials::new(
        parsed.access_key_id,
        parsed.secret_access_key,
        session_token,
        expiry,
    ))
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
