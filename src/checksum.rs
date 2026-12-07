//! `diff --compare checksum`: settle a changed pair whose sizes match by the
//! checksums the store keeps for each object (HeadObject with checksum mode
//! on). Multipart uploads and SSE-KMS/SSE-C give the same bytes different
//! ETags; their stored checksums still agree.

use crate::core::GlobalState;
use crate::data_map::ChecksumVerifier;
use crate::s3::{HeadChecksumsResponse, ListObjectsV2Request, S3Client, S3Error};
use crate::window::{Kind, Outcome, Window};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// The checksums HeadObject reported for one object.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Checksums {
    /// `(algorithm, value)`, strongest first.
    pub values: Vec<(&'static str, String)>,
    /// `FULL_OBJECT` or `COMPOSITE` (`None`: the store did not say).
    pub kind: Option<String>,
}

impl Checksums {
    fn is_full_object(&self, value: &str) -> bool {
        // A composite (per-part) checksum ends in `-<parts>`.
        self.kind.as_deref() != Some("COMPOSITE") && !value.contains('-')
    }
}

/// Whether two objects' checksums prove them equal (`Some(true)`), prove
/// them different (`Some(false)`), or cannot tell (`None`: no algorithm in
/// common, or two composite checksums, which differ with the part size even
/// for the same bytes).
pub fn settle(left: &Checksums, right: &Checksums) -> Option<bool> {
    for (algorithm, value) in &left.values {
        let Some((_, other)) = right.values.iter().find(|(a, _)| a == algorithm) else {
            continue;
        };
        if value == other {
            return Some(true);
        }
        if left.is_full_object(value) && right.is_full_object(other) {
            return Some(false);
        }
        // Two composite checksums can differ simply because of part sizes;
        // keep checking any remaining shared algorithms (e.g. FULL_OBJECT).
        continue;
    }
    None
}

/// Why a HeadObject verification ends the run: the errno it is classified
/// by, and a summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadFailure {
    pub errno: u8,
    pub message: String,
}

/// What one HeadObject attempt's error means.
#[derive(Debug, Clone, PartialEq, Eq)]
enum HeadError {
    /// Throttling, a server fault, a timeout or a transport failure: retried
    /// with backoff like a listing page, and fatal (exit 4) once the attempts
    /// run out.
    Transient(u8, String),
    /// Credentials, permission, region: the setup is wrong for every object,
    /// so the run fails (exit 3) instead of reporting each pair unverified.
    Setup(u8, String),
    /// A bare 400 or 403: a HEAD response has no body to say whether the
    /// credentials (expired, revoked) or this one object (its ACL, a policy
    /// on its prefix, SSE-C) were refused. `Side::refusal` asks the side.
    Refused(u16),
    /// This object cannot be settled (gone since it was listed, or another
    /// error about it): the pair stays `unverified`.
    Inconclusive,
}

/// Classify a HeadObject error. A HEAD response has no body, so it is read
/// off its status (400/403: refused, see `Refused`; 404: the object is gone;
/// 503: throttled).
fn classify(err: &S3Error) -> HeadError {
    use crate::error::*;
    match err {
        S3Error::Service { status, code, .. } => {
            let status = *status;
            let code = code.as_deref();
            if status == 404 {
                return HeadError::Inconclusive;
            }
            // Bare 301/307/308 on HEAD is a wrong-region redirect, not inconclusive.
            if code.is_none() && matches!(status, 301 | 307 | 308) {
                return HeadError::Setup(
                    ERROR_PERMANENT_REDIRECT,
                    format!("wrong bucket region (HTTP {status})"),
                );
            }
            // Bare 400/401/403 on HEAD carries no error body (e.g. ExpiredToken
            // returns bare 400, AccessDenied returns bare 403): trigger the
            // one-key listing refusal check to distinguish credential/bucket
            // failures from per-object ACL/SSE-C refusals.
            if code.is_none() && matches!(status, 400 | 401 | 403) {
                return HeadError::Refused(status);
            }
            let errno = match (code, status) {
                (None, 503) => ERROR_SLOW_DOWN,
                (code, status) => service_error_errno(code, status),
            };
            let message = format!("{} (HTTP {})", code.unwrap_or("no error code"), status);
            if is_retryable(errno) {
                HeadError::Transient(errno, message)
            } else if is_setup_error(errno) {
                HeadError::Setup(errno, message)
            } else {
                HeadError::Inconclusive
            }
        }
        S3Error::MissingCredentials(_) => HeadError::Setup(
            ERROR_S3_MISSING_CREDENTIALS,
            MISSING_CREDENTIALS_MESSAGE.to_string(),
        ),
        S3Error::Credentials(m) => HeadError::Setup(ERROR_ACCESS_DENIED, m.clone()),
        S3Error::ProxyConfig(m) => HeadError::Setup(ERROR_ENDPOINT_UNREACHABLE, m.clone()),
        S3Error::Timeout(_) => HeadError::Transient(
            ERROR_S3_CLIENT_CONNECTION_TIMEOUT,
            "connection timed out".to_string(),
        ),
        S3Error::Connect(m) | S3Error::Transport(m) | S3Error::XmlParse(m) => {
            HeadError::Transient(ERROR_S3_CLIENT_GENERIC, m.clone())
        }
    }
}

/// What a request's answer tells the side's window.
fn window_outcome(error: Option<&HeadError>, latency: Duration) -> Outcome {
    match error {
        Some(HeadError::Transient(errno, _)) if crate::error::is_throttle(*errno) => {
            Outcome::Throttled
        }
        Some(HeadError::Transient(errno, _))
            if matches!(
                *errno,
                crate::error::ERROR_S3_CLIENT_CONNECTION_TIMEOUT
                    | crate::error::ERROR_S3_NEXT_STREAM_TIMEOUT
            ) =>
        {
            Outcome::TimedOut
        }
        _ => Outcome::Answered(latency),
    }
}

/// How HeadObject verifications retry: the listing's own policy.
#[derive(Debug, Clone)]
pub struct Retry {
    /// Attempts per object before a transient failure ends the run.
    pub max_attempts: u32,
    /// Seed of the backoff between attempts (`chain::retry_backoff`).
    pub initial_backoff_secs: u64,
    pub timeout: Duration,
}

/// How long a side's answer to "can these credentials still list?" stands
/// for later refusals.
const REFUSAL_CHECK_TTL: Duration = Duration::from_secs(2);

/// One diff side, for HeadObject requests.
#[derive(Clone)]
pub struct Side {
    pub client: S3Client,
    pub bucket: String,
    pub prefix: String,
    /// The side's request window: a HeadObject takes a slot, like a listing
    /// page, so `-c` bounds it and its throttling slows the side.
    pub window: Arc<Window>,
}

/// Objects of a side whose HeadObject was refused, none allowed, before
/// the side is taken for one whose credentials cannot read objects at all
/// (no `s3:GetObject`): a refusal of the bucket, not of a few objects (an
/// ACL, a policy on a prefix, SSE-C), which leave others readable. One
/// allowed HEAD proves reads are granted, and refusals stay per object.
const BUCKET_REFUSALS: usize = 32;

/// A side, with what its refusals have shown.
struct SideState {
    side: Side,
    /// When the credentials were last seen to list this side (`Ok`), or
    /// could not (the setup failure). Only a definite answer is kept: a
    /// throttled, failing or timed-out check says nothing. Held across a
    /// check, so refusals that meet it in flight wait for its answer instead
    /// of each sending their own (single flight).
    checked: tokio::sync::Mutex<Option<(Instant, Result<(), HeadFailure>)>>,
    /// Objects refused while the credentials could list the side.
    refused: AtomicUsize,
    /// A HeadObject of this side was allowed.
    allowed: std::sync::atomic::AtomicBool,
}

impl SideState {
    fn new(side: Side) -> Self {
        Self {
            side,
            checked: tokio::sync::Mutex::new(None),
            refused: AtomicUsize::new(0),
            allowed: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// A bare 400/403 on HeadObject: one ListObjectsV2 of the side's prefix
    /// (`max-keys=1`) tells whether the credentials can still list it (the
    /// refusal is about the object: `Ok`) or not (the listing's error, which
    /// has a body and a code: `Err`). A definite answer stands
    /// `REFUSAL_CHECK_TTL`; a check that is throttled, fails or times out is
    /// retried like a HeadObject, and fails the run once its attempts run out.
    async fn refusal(
        &self,
        status: u16,
        retry: &Retry,
        g_state: &GlobalState,
    ) -> Result<(), HeadFailure> {
        let mut checked = self.checked.lock().await;
        if let Some((at, answer)) = checked.as_ref()
            && at.elapsed() < REFUSAL_CHECK_TTL
        {
            return answer.clone();
        }
        let answer = self.check_listing(status, retry, g_state).await;
        match &answer {
            Ok(()) => *checked = Some((Instant::now(), Ok(()))),
            Err(Check::Setup(f)) => *checked = Some((Instant::now(), Err(f.clone()))),
            Err(Check::Unsettled(_)) => {}
        }
        answer.map_err(Check::into_failure)
    }

    /// The one-key listing of a refusal check, retried while it says
    /// nothing definite.
    async fn check_listing(
        &self,
        status: u16,
        retry: &Retry,
        g_state: &GlobalState,
    ) -> Result<(), Check> {
        let mut attempt: u32 = 0;
        loop {
            attempt += 1;
            let req = ListObjectsV2Request {
                prefix: &self.side.prefix,
                start_after: None,
                continuation_token: None,
                delimiter: None,
                max_keys: Some(1),
                summary_only: true,
            };
            let permit = self.side.window.acquire(Kind::Head).await;
            let sent = Instant::now();
            let (errno, message) =
                match tokio::time::timeout(retry.timeout, self.side.client.list_objects_v2(&req))
                    .await
                {
                    Ok(Ok(_)) => {
                        permit.finish(Outcome::Answered(sent.elapsed()));
                        g_state.mark_answered();
                        return Ok(());
                    }
                    Ok(Err(err)) if !matches!(err, S3Error::Service { .. }) => {
                        let (errno, cause) = match classify(&err) {
                            HeadError::Setup(errno, message) => {
                                permit.finish(Outcome::Answered(sent.elapsed()));
                                return Err(Check::Setup(HeadFailure { errno, message }));
                            }
                            HeadError::Transient(errno, cause) => (errno, cause),
                            _ => (crate::error::ERROR_S3_CLIENT_GENERIC, err.to_string()),
                        };
                        let timed_out = matches!(
                            errno,
                            crate::error::ERROR_S3_CLIENT_CONNECTION_TIMEOUT
                                | crate::error::ERROR_S3_NEXT_STREAM_TIMEOUT
                        );
                        if timed_out {
                            permit.finish(Outcome::TimedOut);
                            g_state.inc_s3_client_timeout();
                        } else {
                            permit.finish(Outcome::Answered(sent.elapsed()));
                        }
                        (
                            errno,
                            format!(
                                "HTTP {} on HeadObject; the listing that checks it failed: {}",
                                status, cause
                            ),
                        )
                    }
                    Ok(Err(err)) => {
                        let code = err.code().map(str::to_string);
                        let http = err.http_status().unwrap_or(0);
                        let errno = crate::error::service_error_errno(code.as_deref(), http);
                        let message = format!(
                            "HTTP {} on HeadObject; listing the bucket now fails with {} (HTTP {})",
                            status,
                            code.as_deref().unwrap_or("no error code"),
                            http
                        );
                        if crate::error::is_throttle_response(code.as_deref(), Some(http)) {
                            permit.finish(Outcome::Throttled);
                            g_state.inc_throttled();
                            (crate::error::ERROR_SLOW_DOWN, message)
                        } else {
                            permit.finish(Outcome::Answered(sent.elapsed()));
                            if crate::error::is_setup_error(errno) {
                                return Err(Check::Setup(HeadFailure { errno, message }));
                            }
                            (errno, message)
                        }
                    }
                    Err(_) => {
                        permit.finish(Outcome::TimedOut);
                        g_state.inc_s3_client_timeout();
                        (
                            crate::error::ERROR_S3_NEXT_STREAM_TIMEOUT,
                            format!(
                                "HTTP {} on HeadObject; the listing that checks it timed out",
                                status
                            ),
                        )
                    }
                };
            let retryable = crate::error::is_retryable(errno);
            if !retryable || attempt >= retry.max_attempts.max(1) || g_state.is_quit() {
                return Err(Check::Unsettled(HeadFailure {
                    errno,
                    message: format!("{} after {} attempt(s)", message, attempt),
                }));
            }
            let delay = if crate::error::is_throttle(errno) {
                crate::tasks_s3::throttle_backoff(retry.initial_backoff_secs, attempt)
            } else {
                crate::tasks_s3::retry_backoff(retry.initial_backoff_secs, attempt)
            };
            if !delay.is_zero() {
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {}
                    _ = g_state.quit_signalled() => {}
                }
            }
        }
    }
}

/// What a refusal check that did not clear the credentials found.
enum Check {
    /// The credentials cannot list the side: a setup failure, kept.
    Setup(HeadFailure),
    /// No definite answer (throttled, failing, timing out) after every
    /// attempt: the run fails with it, and nothing is kept.
    Unsettled(HeadFailure),
}

impl Check {
    fn into_failure(self) -> HeadFailure {
        match self {
            Check::Setup(f) | Check::Unsettled(f) => f,
        }
    }
}

/// The checksums of one object: `Ok(None)` when it cannot be settled, an
/// error when the run must stop. Each attempt holds a slot of the side's
/// window; throttled and timed-out attempts are counted in the run's
/// statistics, as listing pages are. A refused object is counted in
/// `refused`.
async fn head_checksums(
    state: &SideState,
    key: &str,
    retry: &Retry,
    g_state: &GlobalState,
    refused: &AtomicUsize,
) -> Result<Option<Checksums>, HeadFailure> {
    let side = &state.side;
    let mut attempt: u32 = 0;
    loop {
        attempt += 1;
        // A HEAD the endpoint holds long past its peers' latencies is sent
        // once more, like a listing page (`crate::hedge`): one slow answer
        // otherwise holds a verification slot and the writing of its batch.
        let make = || async move {
            let answer = match side.client.head_object_checksums(key).await {
                Ok(out) => Ok(checksums_of(out)),
                Err(err) => {
                    if matches!(err, S3Error::Service { .. }) {
                        g_state.mark_answered();
                    }
                    Err(classify(&err))
                }
            };
            (answer, ())
        };
        let sent = crate::hedge::send_page(
            &side.window,
            Kind::Head,
            retry.timeout,
            make,
            |answer, latency| match answer {
                Some(Ok(_)) => Outcome::Answered(latency),
                Some(Err(error)) => window_outcome(Some(error), latency),
                None => Outcome::TimedOut,
            },
            |answer| answer.is_ok(),
            |answer| match answer {
                Ok(_) => 0,
                Err(HeadError::Transient(..)) => 1,
                Err(HeadError::Refused(_) | HeadError::Inconclusive) => 2,
                Err(HeadError::Setup(..)) => 3,
            },
        )
        .await;
        // The other request's answer, when the endpoint served one the HEAD
        // did not use: counted like any attempt, as listing pages do.
        for discarded in sent.discarded {
            if let Err(HeadError::Transient(errno, _)) = discarded {
                count_transient(errno, g_state);
            }
        }
        let error = match sent.answer {
            Some((Ok(checksums), ())) => {
                g_state.mark_answered();
                state.allowed.store(true, Ordering::Relaxed);
                return Ok(Some(checksums));
            }
            Some((Err(error), ())) => error,
            None => HeadError::Transient(
                crate::error::ERROR_S3_NEXT_STREAM_TIMEOUT,
                "HeadObject timed out".to_string(),
            ),
        };
        let (errno, message) = match error {
            HeadError::Inconclusive => return Ok(None),
            HeadError::Setup(errno, message) => return Err(HeadFailure { errno, message }),
            HeadError::Refused(status) => {
                state.refusal(status, retry, g_state).await?;
                refused.fetch_add(1, Ordering::Relaxed);
                // HTTP 400 on HeadObject is typically SSE-C (per-object
                // customer-provided encryption), not missing s3:GetObject.
                if matches!(status, 401 | 403) {
                    let on_side = state.refused.fetch_add(1, Ordering::Relaxed) + 1;
                    if on_side >= BUCKET_REFUSALS && !state.allowed.load(Ordering::Relaxed) {
                        return Err(HeadFailure {
                            errno: crate::error::ERROR_ACCESS_DENIED,
                            message: format!(
                                "HTTP {} for {} objects and allowed for none, while the \
                                 credentials can list s3://{}/{}: they cannot read objects \
                                 there (s3:GetObject)",
                                status, on_side, side.bucket, side.prefix
                            ),
                        });
                    }
                }
                return Ok(None);
            }
            HeadError::Transient(errno, message) => (errno, message),
        };
        count_transient(errno, g_state);
        let throttled = crate::error::is_throttle(errno);
        if attempt >= retry.max_attempts.max(1) {
            return Err(HeadFailure {
                errno,
                message: format!("{} after {} attempt(s)", message, attempt),
            });
        }
        let delay = if throttled {
            crate::tasks_s3::throttle_backoff(retry.initial_backoff_secs, attempt)
        } else {
            crate::tasks_s3::retry_backoff(retry.initial_backoff_secs, attempt)
        };
        if !delay.is_zero() {
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = g_state.quit_signalled() => {}
            }
        }
        if g_state.is_quit() {
            // The run is stopping for another reason: no verdict.
            return Ok(None);
        }
    }
}

/// Counts a HEAD attempt that was throttled or timed out in the run's
/// statistics.
fn count_transient(errno: u8, g_state: &GlobalState) {
    if crate::error::is_throttle(errno) {
        g_state.inc_throttled();
    } else if matches!(
        errno,
        crate::error::ERROR_S3_CLIENT_CONNECTION_TIMEOUT
            | crate::error::ERROR_S3_NEXT_STREAM_TIMEOUT
    ) {
        g_state.inc_s3_client_timeout();
    }
}

fn checksums_of(out: HeadChecksumsResponse) -> Checksums {
    let mut values = Vec::new();
    for (algorithm, value) in [
        ("CRC64NVME", out.crc64nvme),
        ("SHA256", out.sha256),
        ("SHA1", out.sha1),
        ("CRC32C", out.crc32c),
        ("CRC32", out.crc32),
    ] {
        if let Some(value) = value.filter(|v| !v.is_empty()) {
            values.push((algorithm, value));
        }
    }
    Checksums {
        values,
        kind: out.checksum_type,
    }
}

/// A verifier that HEADs `prefix + key` on both sides and settles the pair,
/// and the count of objects whose HeadObject was refused while the
/// credentials could still list (left `unverified`; the run reports them).
/// A HeadObject that keeps failing transiently, or that the setup refuses
/// (credentials that can no longer list, a wrong region), fails the run
/// with its error instead of leaving every pair `unverified` — throttling
/// must not read as changed objects, nor a broken setup as a store without
/// checksums.
pub fn verifier(
    left: Side,
    right: Side,
    retry: Retry,
    g_state: GlobalState,
) -> (ChecksumVerifier, Arc<AtomicUsize>) {
    let retry = Arc::new(Retry {
        timeout: retry.timeout.max(Duration::from_secs(1)),
        ..retry
    });
    let state = |side| Arc::new(SideState::new(side));
    let (left, right) = (state(left), state(right));
    let refused = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&refused);
    let verify: ChecksumVerifier = Arc::new(move |key: String| {
        let (left, right) = (Arc::clone(&left), Arc::clone(&right));
        let (retry, g_state) = (Arc::clone(&retry), g_state.clone());
        let refused = Arc::clone(&counted);
        Box::pin(async move {
            let left_owned;
            let left_key = if left.side.prefix.is_empty() {
                key.as_str()
            } else {
                left_owned = format!("{}{}", left.side.prefix, key);
                left_owned.as_str()
            };
            let right_owned;
            let right_key = if right.side.prefix.is_empty() {
                key.as_str()
            } else {
                right_owned = format!("{}{}", right.side.prefix, key);
                right_owned.as_str()
            };
            let (l, r) = tokio::join!(
                head_checksums(&left, left_key, &retry, &g_state, &refused),
                head_checksums(&right, right_key, &retry, &g_state, &refused)
            );
            let fail = |side: &Side, key: &str, f: HeadFailure| {
                if !g_state.is_quit() {
                    g_state.record_fatal_error(
                        f.errno,
                        format!(
                            "HeadObject s3://{}/{} (--compare checksum): {}",
                            side.bucket, key, f.message
                        ),
                    );
                    g_state.quit();
                }
            };
            match (l, r) {
                (Err(f), _) => {
                    fail(&left.side, left_key, f);
                    None
                }
                (_, Err(f)) => {
                    fail(&right.side, right_key, f);
                    None
                }
                (Ok(l), Ok(r)) => settle(&l?, &r?),
            }
        })
    });
    (verify, refused)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sums(values: &[(&'static str, &str)], kind: Option<&str>) -> Checksums {
        Checksums {
            values: values.iter().map(|(a, v)| (*a, v.to_string())).collect(),
            kind: kind.map(str::to_string),
        }
    }

    #[test]
    fn equal_checksums_prove_equal() {
        let a = sums(&[("CRC64NVME", "AAA=")], Some("FULL_OBJECT"));
        assert_eq!(settle(&a, &a.clone()), Some(true));
    }

    #[test]
    fn different_full_object_checksums_prove_different() {
        let a = sums(&[("CRC32", "AAA=")], Some("FULL_OBJECT"));
        let b = sums(&[("CRC32", "BBB=")], None);
        assert_eq!(settle(&a, &b), Some(false));
    }

    #[test]
    fn composite_or_disjoint_checksums_cannot_tell() {
        let a = sums(&[("CRC32C", "AAA=-3")], Some("COMPOSITE"));
        let b = sums(&[("CRC32C", "BBB=-4")], Some("COMPOSITE"));
        assert_eq!(settle(&a, &b), None);
        let c = sums(&[("SHA256", "x")], None);
        let d = sums(&[("CRC32", "y")], None);
        assert_eq!(settle(&c, &d), None);
        assert_eq!(settle(&Checksums::default(), &Checksums::default()), None);
    }

    #[test]
    fn the_first_common_algorithm_decides() {
        let a = sums(&[("SHA256", "s"), ("CRC32", "c")], None);
        let b = sums(&[("CRC32", "c")], None);
        assert_eq!(settle(&a, &b), Some(true));
    }

    #[test]
    fn composite_mismatch_falls_through_to_next_shared_algorithm() {
        let a = sums(&[("SHA256", "AAA=-3"), ("CRC64NVME", "SAME==")], None);
        let b = sums(&[("SHA256", "BBB=-4"), ("CRC64NVME", "SAME==")], None);
        assert_eq!(settle(&a, &b), Some(true));

        let c = sums(&[("SHA256", "CCC=-4"), ("CRC64NVME", "DIFF==")], None);
        assert_eq!(settle(&a, &c), Some(false));
    }
}
