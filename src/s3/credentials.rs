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
mod tests {
    use super::*;
    use aws_credential_types::provider::{ProvideCredentials, future};
    use std::sync::atomic::AtomicUsize;

    #[derive(Debug)]
    struct CountingRotatingProvider {
        calls: Arc<AtomicUsize>,
        rotate: bool,
    }

    impl ProvideCredentials for CountingRotatingProvider {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            let calls = Arc::clone(&self.calls);
            let rotate = self.rotate;
            future::ProvideCredentials::new(async move {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                tokio::time::sleep(Duration::from_millis(15)).await;
                let suffix = if rotate { n } else { 1 };
                Ok(Credentials::new(
                    format!("AKIA{suffix:016}"),
                    format!("secret-{suffix}"),
                    Some(format!("token-{suffix}")),
                    None,
                    "test",
                ))
            })
        }
    }

    #[tokio::test]
    async fn refresh_after_expiry_is_single_flight_and_rotates_cached_token() {
        let calls = Arc::new(AtomicUsize::new(0));
        let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
            CountingRotatingProvider {
                calls: Arc::clone(&calls),
                rotate: true,
            },
        ))));
        let first = cache.get().await.unwrap();
        assert_eq!(first.session_token.as_deref(), Some("token-1"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Two concurrent ExpiredToken rejections must trigger only one provider refresh.
        let (r1, r2) = tokio::join!(
            cache.refresh_after_expiry(&first),
            cache.refresh_after_expiry(&first),
        );
        assert!(r1.unwrap());
        assert!(r2.unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        let updated = cache.get().await.unwrap();
        assert_eq!(updated.session_token.as_deref(), Some("token-2"));
    }

    #[tokio::test]
    async fn refresh_after_expiry_arms_cooldown_on_unchanged_static_credentials() {
        let calls = Arc::new(AtomicUsize::new(0));
        let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
            CountingRotatingProvider {
                calls: Arc::clone(&calls),
                rotate: false,
            },
        ))));
        let first = cache.get().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Provider returns identical credentials -> false + cooldown armed.
        assert!(!cache.refresh_after_expiry(&first).await.unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        // Subsequent rejection inside cooldown skips provider call entirely.
        assert!(!cache.refresh_after_expiry(&first).await.unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn soft_refresh_failure_cooldown_does_not_block_refresh_after_expiry() {
        #[derive(Debug)]
        struct SoftCooldownThenRotateProvider(Arc<AtomicUsize>);
        impl ProvideCredentials for SoftCooldownThenRotateProvider {
            fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
            where
                Self: 'a,
            {
                let calls = Arc::clone(&self.0);
                future::ProvideCredentials::new(async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    match n {
                        // Initial credential inside the 120s refresh margin: `refresh()`
                        // arms soft `cooldown_until_ms` so background refreshes don't spin.
                        1 => Ok(Credentials::new(
                            "TESTKEY0000000000001",
                            "secret-1",
                            Some("token-1".into()),
                            Some(SystemTime::now() + Duration::from_secs(30)),
                            "test",
                        )),
                        // Explicit `refresh_after_expiry` must ignore soft cooldown and rotate!
                        _ => Ok(Credentials::new(
                            "TESTKEY0000000000002",
                            "secret-2",
                            Some("token-2".into()),
                            Some(SystemTime::now() + Duration::from_secs(3600)),
                            "test",
                        )),
                    }
                })
            }
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
            SoftCooldownThenRotateProvider(Arc::clone(&calls)),
        ))));
        let c1 = cache.get().await.unwrap();
        assert_eq!(c1.session_token.as_deref(), Some("token-1"));
        assert!(
            cache.in_cooldown(),
            "short-TTL initial credential must arm soft cooldown"
        );
        assert!(
            !cache.in_expiry_cooldown(),
            "soft cooldown must not arm expiry cooldown"
        );
        // Real ExpiredToken must NOT be blocked by the soft cooldown.
        assert!(cache.refresh_after_expiry(&c1).await.unwrap());
        let c2 = cache.get().await.unwrap();
        assert_eq!(c2.session_token.as_deref(), Some("token-2"));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn refresh_after_head_rejection_rate_limits_rotating_provider() {
        let calls = Arc::new(AtomicUsize::new(0));
        let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
            CountingRotatingProvider {
                calls: Arc::clone(&calls),
                rotate: true,
            },
        ))));
        let c1 = cache.get().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // First speculative HEAD 403 refreshes once AND arms the head cooldown unconditionally.
        assert!(cache.refresh_after_head_rejection(&c1).await.unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let c2 = cache.get().await.unwrap();
        assert_eq!(c2.session_token.as_deref(), Some("token-2"));

        // Repeated HEAD 403s on ACL-denied objects must NOT storm STS while in head cooldown.
        assert!(!cache.refresh_after_head_rejection(&c2).await.unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn session_token_whitespace_is_trimmed() {
        let cache = Arc::new(CredentialsCache::static_creds(
            "TESTKEY0000000000001",
            "secret",
            Some("  tok-trimmed\r\n".into()),
        ));
        let creds = cache.get().await.unwrap();
        assert_eq!(creds.session_token.as_deref(), Some("tok-trimmed"));

        let blank_cache = Arc::new(CredentialsCache::static_creds(
            "TESTKEY0000000000001",
            "secret",
            Some("   \t\n ".into()),
        ));
        let blank_creds = blank_cache.get().await.unwrap();
        assert_eq!(blank_creds.session_token, None);
    }

    #[derive(Debug)]
    struct FailingProvider {
        cause: &'static str,
    }

    impl ProvideCredentials for FailingProvider {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            let cause = self.cause;
            future::ProvideCredentials::ready(Err(
                aws_credential_types::provider::error::CredentialsError::provider_error(
                    std::io::Error::other(cause),
                ),
            ))
        }
    }

    #[tokio::test]
    async fn provider_error_walks_source_chain_for_transient_and_permanent_causes() {
        let transient_cache = Arc::new(CredentialsCache::new(Some(
            SharedCredentialsProvider::new(FailingProvider {
                cause: "STS returned HTTP 503 Service Unavailable",
            }),
        )));
        let err = transient_cache.get().await.unwrap_err();
        assert!(
            matches!(err, CredsError::Transient(ref msg) if msg.contains("503")),
            "expected Transient preserving source chain, got {err:?}"
        );

        let perm_cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
            FailingProvider {
                cause: "AccessDeniedException: Not authorized to perform sts:AssumeRole",
            },
        ))));
        let err = perm_cache.get().await.unwrap_err();
        assert!(
            matches!(err, CredsError::Provider(ref msg) if msg.contains("AccessDeniedException")),
            "expected Provider preserving source chain, got {err:?}"
        );
    }

    #[derive(Debug)]
    struct ConnectorFailProvider;

    impl ProvideCredentials for ConnectorFailProvider {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            let err = aws_smithy_runtime_api::client::result::ConnectorError::io(Box::new(
                std::io::Error::new(std::io::ErrorKind::ConnectionReset, "peer reset"),
            ));
            future::ProvideCredentials::ready(Err(
                aws_credential_types::provider::error::CredentialsError::provider_error(err),
            ))
        }
    }

    #[tokio::test]
    async fn connector_io_error_is_transient_and_failed_expired_refresh_does_not_arm_cooldown() {
        let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
            ConnectorFailProvider,
        ))));
        let err = cache.get().await.unwrap_err();
        assert!(
            matches!(err, CredsError::Transient(_)),
            "ConnectorError::io must classify as CredsError::Transient, got {err:?}"
        );
        // No valid creds exist, so failed refresh must NOT leave a cooldown armed.
        assert_eq!(
            cache.cooldown_until_ms.load(Ordering::Acquire),
            0,
            "failed refresh without valid fallback creds must not arm cooldown"
        );
    }

    #[tokio::test]
    async fn soft_cooldown_never_returns_locally_expired_credentials() {
        #[derive(Debug)]
        struct ShortLivedThenFailProvider(Arc<AtomicUsize>);
        impl ProvideCredentials for ShortLivedThenFailProvider {
            fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
            where
                Self: 'a,
            {
                let n = self.0.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 1 {
                    // Valid for 80ms (inside 120s REFRESH_MARGIN -> arms soft cooldown on fetch).
                    let exp = SystemTime::now() + Duration::from_millis(80);
                    future::ProvideCredentials::ready(Ok(Credentials::new(
                        "TESTEXPSOFT000000001",
                        "secret-1",
                        Some("token-1".into()),
                        Some(exp),
                        "test",
                    )))
                } else {
                    future::ProvideCredentials::ready(Err(
                        aws_credential_types::provider::error::CredentialsError::provider_error(
                            "STS returned HTTP 503 Service Unavailable",
                        ),
                    ))
                }
            }
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
            ShortLivedThenFailProvider(Arc::clone(&calls)),
        ))));

        // Call 1 fetches short-lived creds (valid for 80ms) and arms 15s soft cooldown.
        let c1 = cache.get().await.unwrap();
        assert_eq!(c1.session_token.as_deref(), Some("token-1"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(cache.cooldown_until_ms.load(Ordering::Acquire) > 0);
        assert_eq!(
            cache.expired_cred_cooldown_until_ms.load(Ordering::Acquire),
            0
        );

        // Wait until real wall-clock passes expiry while 15s soft cooldown is STILL active.
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Must NOT return expired cached creds under soft cooldown; must refresh and
        // surface CredsError::Transient from provider call 2.
        let err = cache.get().await.unwrap_err();
        assert!(
            matches!(err, CredsError::Transient(_)),
            "expired creds must never be returned under soft cooldown; got {err:?}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn arn_account_id_digits_do_not_misclassify_provider_error_as_transient() {
        let arn_err_cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
            FailingProvider {
                cause: "User: arn:aws:iam::500123456789:user/bob is not authorized to perform sts:AssumeRole on resource arn:aws:iam::429987654321:role/read",
            },
        ))));
        let err = arn_err_cache.get().await.unwrap_err();
        assert!(
            matches!(err, CredsError::Provider(_)),
            "AWS account IDs containing 500/429 must not trigger transient classification: {err:?}"
        );

        let token_err_cache = Arc::new(CredentialsCache::new(Some(
            SharedCredentialsProvider::new(FailingProvider {
                cause: "SSO error code err-503-invalid-grant: token expired",
            }),
        )));
        let err2 = token_err_cache.get().await.unwrap_err();
        assert!(
            matches!(err2, CredsError::Provider(_)),
            "hyphenated identifier containing 503 must not trigger transient classification: {err2:?}"
        );
    }

    #[tokio::test]
    async fn refresh_after_expiry_propagates_transient_error_without_arming_expiry_cooldown() {
        #[derive(Debug)]
        struct OkThenTransientProvider(Arc<AtomicUsize>);
        impl ProvideCredentials for OkThenTransientProvider {
            fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
            where
                Self: 'a,
            {
                let n = self.0.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 1 {
                    future::ProvideCredentials::ready(Ok(Credentials::new(
                        "TESTTRANSIENT0000001",
                        "secret-1",
                        Some("token-1".into()),
                        None,
                        "test",
                    )))
                } else {
                    future::ProvideCredentials::ready(Err(
                        aws_credential_types::provider::error::CredentialsError::provider_error(
                            "STS returned HTTP 503 Service Unavailable",
                        ),
                    ))
                }
            }
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
            OkThenTransientProvider(Arc::clone(&calls)),
        ))));
        let first = cache.get().await.unwrap();
        let err = cache.refresh_after_expiry(&first).await.unwrap_err();
        assert!(
            matches!(err, CredsError::Transient(_)),
            "transient refresh failure on explicit ExpiredToken must propagate CredsError::Transient, got {err:?}"
        );
        assert_eq!(
            cache.expiry_cooldown_until_ms.load(Ordering::Acquire),
            0,
            "transient STS failure must not arm expiry_cooldown_until_ms"
        );
    }

    #[tokio::test]
    async fn soft_refresh_preserves_expiry_cooldown_when_credentials_unchanged() {
        #[derive(Debug)]
        struct StaticExpiringProvider(Arc<AtomicUsize>);
        impl ProvideCredentials for StaticExpiringProvider {
            fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
            where
                Self: 'a,
            {
                self.0.fetch_add(1, Ordering::SeqCst);
                // Expires in 20s (inside REFRESH_LEAD_SECS=60s so `get()` triggers soft refresh).
                let exp = std::time::SystemTime::now() + Duration::from_secs(20);
                future::ProvideCredentials::ready(Ok(Credentials::new(
                    "TESTSTATICCOOLDOWN01",
                    "secret-same",
                    Some("token-same".into()),
                    Some(exp),
                    "test",
                )))
            }
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
            StaticExpiringProvider(Arc::clone(&calls)),
        ))));
        let first = cache.get().await.unwrap();
        // Server rejects with ExpiredToken; provider returns identical credentials -> arms expiry cooldown.
        assert!(!cache.refresh_after_expiry(&first).await.unwrap());
        let armed = cache.expiry_cooldown_until_ms.load(Ordering::Acquire);
        assert!(
            armed > 0,
            "expiry cooldown must be armed after unchanged refresh"
        );

        // Trigger a subsequent soft `get()` refresh returning the SAME credentials:
        // expiry_cooldown_until_ms must NOT be cleared to 0!
        cache.cooldown_until_ms.store(0, Ordering::Release);
        let _ = cache.get().await.unwrap();
        assert_eq!(
            cache.expiry_cooldown_until_ms.load(Ordering::Acquire),
            armed,
            "soft refresh returning identical credentials must preserve expiry_cooldown_until_ms"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_after_expiry_transient_failure_deduplicates_concurrent_wave_and_recovers() {
        use aws_credential_types::provider::{error::CredentialsError, future};
        use std::sync::atomic::AtomicBool;

        #[derive(Debug)]
        struct WaveProvider {
            calls: Arc<AtomicUsize>,
            fail_transient: Arc<AtomicBool>,
        }
        impl ProvideCredentials for WaveProvider {
            fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
            where
                Self: 'a,
            {
                let calls = Arc::clone(&self.calls);
                let fail = self.fail_transient.load(Ordering::Acquire);
                future::ProvideCredentials::new(async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    if fail {
                        return Err(CredentialsError::provider_error(
                            "STS returned HTTP 503 ServiceUnavailable",
                        ));
                    }
                    Ok(Credentials::new(
                        format!("TESTWAVE{n:012}"),
                        format!("secret-{n}"),
                        Some(format!("tok-{n}")),
                        Some(SystemTime::now() + Duration::from_secs(3600)),
                        "test",
                    ))
                })
            }
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let fail_transient = Arc::new(AtomicBool::new(false));
        let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
            WaveProvider {
                calls: Arc::clone(&calls),
                fail_transient: Arc::clone(&fail_transient),
            },
        ))));

        // Seed initial valid credentials (call #1).
        let first = cache.get().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Now simulate STS 503 outage and 64 concurrent workers hitting ExpiredToken.
        fail_transient.store(true, Ordering::Release);
        let mut handles = Vec::with_capacity(64);
        for _ in 0..64 {
            let c = Arc::clone(&cache);
            let f = Arc::clone(&first);
            handles.push(tokio::spawn(
                async move { c.refresh_after_expiry(&f).await },
            ));
        }
        for h in handles {
            let res = h.await.unwrap();
            assert!(
                matches!(res, Err(CredsError::Transient(_))),
                "expected Transient, got {res:?}"
            );
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "all 64 concurrent ExpiredToken workers must collapse into 1 provider call"
        );
        assert_eq!(
            cache.expiry_cooldown_until_ms.load(Ordering::Acquire),
            0,
            "transient failure must not arm expiry cooldown"
        );

        // Immediate recovery succeeds on the very next call (call #3).
        fail_transient.store(false, Ordering::Release);
        assert!(cache.refresh_after_expiry(&first).await.unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_cold_start_and_cancelled_leader_hand_over_cleanly() {
        use aws_credential_types::provider::{error::CredentialsError, future};
        use std::sync::atomic::AtomicBool;
        use tokio::sync::Notify;

        // 1) 64 concurrent cold-start `get()` calls during 503 collapse into 1 call.
        #[derive(Debug)]
        struct ColdFailProvider(Arc<AtomicUsize>);
        impl ProvideCredentials for ColdFailProvider {
            fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
            where
                Self: 'a,
            {
                let calls = Arc::clone(&self.0);
                future::ProvideCredentials::new(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    Err(CredentialsError::provider_error("IMDS HTTP 503 timeout"))
                })
            }
        }
        let cold_calls = Arc::new(AtomicUsize::new(0));
        let cold_cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
            ColdFailProvider(Arc::clone(&cold_calls)),
        ))));
        let mut hs = Vec::with_capacity(64);
        for _ in 0..64 {
            let c = Arc::clone(&cold_cache);
            hs.push(tokio::spawn(async move { c.get().await }));
        }
        for h in hs {
            assert!(matches!(h.await.unwrap(), Err(CredsError::Transient(_))));
        }
        assert_eq!(cold_calls.load(Ordering::SeqCst), 1);

        // 2) Leader future cancelled mid-flight hands over cleanly to waiting worker.
        #[derive(Debug)]
        struct CancelProvider {
            calls: Arc<AtomicUsize>,
            entered: Arc<Notify>,
            gate: Arc<AtomicBool>,
        }
        impl ProvideCredentials for CancelProvider {
            fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
            where
                Self: 'a,
            {
                let calls = Arc::clone(&self.calls);
                let entered = Arc::clone(&self.entered);
                let gate = Arc::clone(&self.gate);
                future::ProvideCredentials::new(async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    entered.notify_waiters();
                    if n == 1 && !gate.load(Ordering::Acquire) {
                        std::future::pending::<()>().await;
                    }
                    Ok(Credentials::new(
                        format!("TESTHANDOVER{n:08}"),
                        "secret-ok",
                        Some("tok-ok".into()),
                        Some(SystemTime::now() + Duration::from_secs(3600)),
                        "test",
                    ))
                })
            }
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(Notify::new());
        let gate = Arc::new(AtomicBool::new(false));
        let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
            CancelProvider {
                calls: Arc::clone(&calls),
                entered: Arc::clone(&entered),
                gate: Arc::clone(&gate),
            },
        ))));

        let leader_cache = Arc::clone(&cache);
        let leader = tokio::spawn(async move { leader_cache.get().await });
        entered.notified().await;

        let waiter_cache = Arc::clone(&cache);
        let waiter = tokio::spawn(async move { waiter_cache.get().await });
        tokio::task::yield_now().await;

        // Abort leader mid-provide_credentials(); waiter must elect itself and succeed.
        leader.abort();
        let creds = waiter.await.unwrap().unwrap();
        assert_eq!(creds.access_key_id, "TESTHANDOVER00000002");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}
