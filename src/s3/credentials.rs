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
        let session_token = creds
            .session_token()
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty());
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
                let fresh = Arc::new(CachedCredentials::from_aws(creds));
                self.apply_fresh_creds(&fresh);
                Ok(fresh)
            }
            Err(err) => {
                if log_rejection {
                    log::warn!(
                        "credential refresh after rejection failed: {}",
                        format_error_chain(&err)
                    );
                }
                Err(classify_provider_error(&err))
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
                    Action::Lead(guard, provider.clone())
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
                        Action::Lead(guard, provider.clone())
                    } else {
                        Action::Done(false)
                    }
                } else if self.in_expiry_cooldown() {
                    Action::Done(false)
                } else if let Some(provider) = &self.provider {
                    let guard = self.begin_leader_locked(&mut state);
                    Action::Lead(guard, provider.clone())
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

/// Match a 3-digit HTTP status code token only when bounded on both sides by
/// non-alphanumeric, non-hyphen characters so AWS 12-digit account IDs in ARNs
/// (e.g. `arn:aws:iam::500123456789:user/bob`), ports (`:5030`), or UUID
/// request IDs never false-positive as transient HTTP status errors.
fn contains_isolated_status_code(haystack: &str, code: &str) -> bool {
    let bytes = haystack.as_bytes();
    let mut offset = 0;
    while let Some(rel) = haystack[offset..].find(code) {
        let start = offset + rel;
        let end = start + code.len();
        let prev_ok =
            start == 0 || !(bytes[start - 1].is_ascii_alphanumeric() || bytes[start - 1] == b'-');
        let next_ok =
            end == bytes.len() || !(bytes[end].is_ascii_alphanumeric() || bytes[end] == b'-');
        if prev_ok && next_ok {
            return true;
        }
        offset = start + 1;
    }
    false
}

fn classify_provider_error(
    err: &aws_credential_types::provider::error::CredentialsError,
) -> CredsError {
    use aws_credential_types::provider::error::CredentialsError as AwsCredsErr;
    let msg = format_error_chain(err);
    let lower = msg.to_ascii_lowercase();
    let is_missing =
        matches!(err, AwsCredsErr::CredentialsNotLoaded(_)) || lower.contains("no credentials");
    if is_missing {
        CredsError::Missing(crate::error::MISSING_CREDENTIALS_MESSAGE.to_string())
    } else if matches!(err, AwsCredsErr::ProviderTimedOut(_))
        || has_transient_connector_error(err)
        || (matches!(err, AwsCredsErr::ProviderError(_))
            && (lower.contains("timed out")
                || lower.contains("timeout")
                || lower.contains("temporarily unavailable")
                || lower.contains("service unavailable")
                || lower.contains("throttl")
                || lower.contains("too many requests")
                || lower.contains("toomanyrequests")
                || lower.contains("slowdown")
                || lower.contains("internalfailure")
                || lower.contains("internalerror")
                || contains_isolated_status_code(&lower, "429")
                || contains_isolated_status_code(&lower, "504")
                || contains_isolated_status_code(&lower, "503")
                || contains_isolated_status_code(&lower, "502")
                || contains_isolated_status_code(&lower, "500")
                || lower.contains("connection reset")
                || lower.contains("connection closed")
                || lower.contains("unexpected eof")
                || lower.contains("broken pipe")))
    {
        CredsError::Transient(msg)
    } else {
        CredsError::Provider(msg)
    }
}

/// Format an error together with its full `Error::source()` chain so wrapped
/// SDK `ProviderError`s preserve their underlying cause (e.g. HTTP 503,
/// timeout, or STS/SSO error details).
fn format_error_chain(err: &(dyn std::error::Error + 'static)) -> String {
    let mut out = err.to_string();
    let mut source = err.source();
    while let Some(src) = source {
        let s = src.to_string();
        if !s.is_empty() && !out.contains(&s) {
            if !out.is_empty() {
                out.push_str(": ");
            }
            out.push_str(&s);
        }
        source = src.source();
    }
    out
}

/// Return true if any link in `err`'s `Error::source()` chain is a transient
/// `aws-smithy` `ConnectorError` (I/O or timeout), such as an STS/SSO/IMDS
/// transport drop or HTTP/2 reset wrapped in `CredentialsError::ProviderError`.
fn has_transient_connector_error(err: &(dyn std::error::Error + 'static)) -> bool {
    use aws_smithy_runtime_api::client::result::ConnectorError;
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = cur {
        if let Some(ce) = e.downcast_ref::<ConnectorError>()
            && (ce.is_io() || ce.is_timeout())
        {
            return true;
        }
        cur = e.source();
    }
    false
}

#[cfg(test)]
#[path = "credentials_tests.rs"]
mod tests;
