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

/// The checksums HeadObject reported for one object, stored inline in
/// strength order: `[CRC64NVME, SHA256, SHA1, CRC32C, CRC32]`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Checksums {
    /// Inline fixed slots in strength order (zero `Vec` allocation per object).
    pub values: [Option<String>; 5],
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
    for (l, r) in left.values.iter().zip(right.values.iter()) {
        let (Some(value), Some(other)) = (l.as_deref(), r.as_deref()) else {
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
    }
    None
}

/// Why a HeadObject verification ends the run: the classified [`ErrorKind`] and summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadFailure {
    pub kind: crate::error::ErrorKind,
    pub message: String,
}

/// What one HeadObject attempt's error means.
#[derive(Debug, Clone, PartialEq, Eq)]
enum HeadError {
    Transient(crate::error::ErrorKind, String),
    Setup(crate::error::ErrorKind, String),
    Refused(u16),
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
            if code.is_none() && matches!(status, 301 | 307 | 308) {
                return HeadError::Setup(
                    ErrorKind::PermanentRedirect,
                    format!("wrong bucket region (HTTP {status})"),
                );
            }
            if code.is_none() && matches!(status, 400 | 401 | 403) {
                return HeadError::Refused(status);
            }
            let kind = ErrorKind::from_service_response(code, status);
            let message = format!("{} (HTTP {})", code.unwrap_or("no error code"), status);
            if kind.is_retryable() {
                HeadError::Transient(kind, message)
            } else if kind.is_setup_error() {
                HeadError::Setup(kind, message)
            } else {
                HeadError::Inconclusive
            }
        }
        S3Error::MissingCredentials(_) => HeadError::Setup(
            ErrorKind::MissingCredentials,
            MISSING_CREDENTIALS_MESSAGE.to_string(),
        ),
        S3Error::Credentials(m) => HeadError::Setup(ErrorKind::CredentialsProvider, m.clone()),
        S3Error::CredentialsTransient(m) => {
            HeadError::Transient(ErrorKind::CredentialsTransient, m.clone())
        }
        S3Error::ProxyConfig(m) => HeadError::Setup(ErrorKind::EndpointUnreachable, m.clone()),
        S3Error::Tls(m) => HeadError::Setup(ErrorKind::TlsError, m.clone()),
        S3Error::InvalidRequest(m) => HeadError::Setup(ErrorKind::BadRequest, m.clone()),
        S3Error::UnsupportedResponse(m) => HeadError::Setup(ErrorKind::NotImplemented, m.clone()),
        S3Error::Timeout(_) => HeadError::Transient(
            ErrorKind::ClientConnectionTimeout,
            "connection timed out".to_string(),
        ),
        S3Error::Connect(m) | S3Error::Transport(m) | S3Error::XmlParse(m) => {
            HeadError::Transient(ErrorKind::ClientGeneric, m.clone())
        }
    }
}

/// What a request's answer tells the side's window.
fn window_outcome(error: Option<&HeadError>, latency: Duration) -> Outcome {
    use crate::error::ErrorKind;
    match error {
        Some(HeadError::Transient(kind, _)) if kind.is_throttle() => Outcome::Throttled,
        Some(HeadError::Transient(
            ErrorKind::ClientConnectionTimeout | ErrorKind::StreamTimeout,
            _,
        )) => Outcome::TimedOut,
        Some(HeadError::Transient(_, _)) => Outcome::Abandoned,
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

/// High bit set on the shared refused counter once a side triggers bucket-wide
/// refusal (`BUCKET_REFUSALS` refusals without a single allowed `HeadObject`).
/// Using a single atomic bitfield makes bucket-refusal latching monotonic and
/// race-free: once set, concurrent per-object refusals become no-ops and
/// [`refused_head_count`] always returns `0`.
pub const BUCKET_REFUSED_BIT: usize = 1usize << (usize::BITS - 1);

/// Extract the per-object refused `HeadObject` count from the shared atomic
/// returned by [`verifier`]. Returns `0` once bucket-wide refusal has tripped.
#[inline]
pub fn refused_head_count(raw: usize) -> usize {
    if raw & BUCKET_REFUSED_BIT != 0 {
        0
    } else {
        raw
    }
}

#[inline]
fn record_bucket_refused(counter: &AtomicUsize) {
    counter.fetch_or(BUCKET_REFUSED_BIT, Ordering::Release);
}

#[inline]
fn record_object_refused(counter: &AtomicUsize) {
    let mut cur = counter.load(Ordering::Acquire);
    while cur & BUCKET_REFUSED_BIT == 0 {
        let next = cur.saturating_add(1) & !BUCKET_REFUSED_BIT;
        match counter.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => break,
            Err(observed) => cur = observed,
        }
    }
}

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
            if g_state.is_quit() {
                return Err(Check::Unsettled(HeadFailure {
                    kind: crate::error::ErrorKind::Unknown,
                    message: "run stopped".to_string(),
                }));
            }
            attempt += 1;
            let req = ListObjectsV2Request {
                prefix: &self.side.prefix,
                start_after: None,
                continuation_token: None,
                delimiter: None,
                max_keys: Some(1),
                summary_only: true,
                want_trace_headers: false,
            };
            let permit = self.side.window.acquire(Kind::Probe).await;
            let sent = Instant::now();
            let (kind, message) =
                match tokio::time::timeout(retry.timeout, self.side.client.list_objects_v2(&req))
                    .await
                {
                    Ok(Ok(_)) => {
                        permit.finish(Outcome::Answered(sent.elapsed()));
                        g_state.mark_answered();
                        self.side.window.mark_answered();
                        return Ok(());
                    }
                    Ok(Err(err)) if !matches!(err, S3Error::Service { .. }) => {
                        let (kind, cause) = match classify(&err) {
                            HeadError::Setup(kind, message) => {
                                permit.finish(Outcome::Abandoned);
                                return Err(Check::Setup(HeadFailure { kind, message }));
                            }
                            HeadError::Transient(kind, cause) => (kind, cause),
                            _ => (crate::error::ErrorKind::ClientGeneric, err.to_string()),
                        };
                        let timed_out = matches!(
                            kind,
                            crate::error::ErrorKind::ClientConnectionTimeout
                                | crate::error::ErrorKind::StreamTimeout
                        );
                        if timed_out {
                            permit.finish(Outcome::TimedOut);
                            g_state.inc_s3_client_timeout();
                        } else {
                            permit.finish(Outcome::Abandoned);
                            if kind == crate::error::ErrorKind::ClientGeneric {
                                g_state.inc_s3_client_generic_error();
                            }
                        }
                        (
                            kind,
                            format!(
                                "HTTP {} on HeadObject; the listing that checks it failed: {}",
                                status, cause
                            ),
                        )
                    }
                    Ok(Err(err)) => {
                        let code = err.code().map(str::to_string);
                        let http = err.http_status().unwrap_or(0);
                        if http > 0 {
                            g_state.get_tracker().inc_sync(http);
                        }
                        let kind =
                            crate::error::ErrorKind::from_service_response(code.as_deref(), http);
                        let message = format!(
                            "HTTP {} on HeadObject; listing the bucket now fails with {} (HTTP {})",
                            status,
                            code.as_deref().unwrap_or("no error code"),
                            http
                        );
                        if kind.is_throttle()
                            || crate::error::is_throttle_response(code.as_deref(), Some(http))
                        {
                            permit.finish(Outcome::Throttled);
                            g_state.inc_throttled();
                            (crate::error::ErrorKind::SlowDown, message)
                        } else {
                            permit.finish(Outcome::Abandoned);
                            if kind.is_setup_error() {
                                return Err(Check::Setup(HeadFailure { kind, message }));
                            }
                            (kind, message)
                        }
                    }
                    Err(_) => {
                        permit.finish(Outcome::TimedOut);
                        g_state.inc_s3_client_timeout();
                        (
                            crate::error::ErrorKind::StreamTimeout,
                            format!(
                                "HTTP {} on HeadObject; the listing that checks it timed out",
                                status
                            ),
                        )
                    }
                };
            let retryable = kind.is_retryable();
            if !retryable || attempt >= retry.max_attempts.max(1) || g_state.is_quit() {
                return Err(Check::Unsettled(HeadFailure {
                    kind,
                    message: format!("{} after {} attempt(s)", message, attempt),
                }));
            }
            let delay = if kind.is_throttle() {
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
        if g_state.is_quit() {
            return Ok(None);
        }
        attempt += 1;
        // A HEAD the endpoint holds long past its peers' latencies is sent
        // once more, like a listing page (`crate::hedge`): one slow answer
        // otherwise holds a verification slot and the writing of its batch.
        let make = || async move {
            match side.client.head_object_checksums(key).await {
                Ok(out) => Ok(checksums_of(out)),
                Err(err) => {
                    if let S3Error::Service { status, .. } = &err {
                        if *status > 0 {
                            g_state.get_tracker().inc_sync(*status);
                        }
                        g_state.mark_answered();
                        side.window.mark_answered();
                    }
                    Err(classify(&err))
                }
            }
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
            if let Err(HeadError::Transient(kind, _)) = discarded {
                count_transient(kind, g_state);
            }
        }
        let error = match sent.answer {
            Some(Ok(checksums)) => {
                g_state.mark_answered();
                side.window.mark_answered();
                state.allowed.store(true, Ordering::Relaxed);
                return Ok(Some(checksums));
            }
            Some(Err(error)) => error,
            None => HeadError::Transient(
                crate::error::ErrorKind::StreamTimeout,
                "HeadObject timed out".to_string(),
            ),
        };
        let (kind, message) = match error {
            HeadError::Inconclusive => return Ok(None),
            HeadError::Setup(kind, message) => return Err(HeadFailure { kind, message }),
            HeadError::Refused(status) => {
                if g_state.is_quit() {
                    return Ok(None);
                }
                state.refusal(status, retry, g_state).await?;
                // HTTP 400 on HeadObject is typically SSE-C (per-object
                // customer-provided encryption), not missing s3:GetObject.
                if matches!(status, 401 | 403) {
                    let on_side = state.refused.fetch_add(1, Ordering::Relaxed) + 1;
                    if on_side >= BUCKET_REFUSALS && !state.allowed.load(Ordering::Relaxed) {
                        record_bucket_refused(refused);
                        return Err(HeadFailure {
                            kind: crate::error::ErrorKind::AccessDenied,
                            message: format!(
                                "HTTP {} for {} objects and allowed for none, while the \
                                 credentials can list s3://{}/{}: they cannot read objects \
                                 there (s3:GetObject)",
                                status, on_side, side.bucket, side.prefix
                            ),
                        });
                    }
                }
                record_object_refused(refused);
                return Ok(None);
            }
            HeadError::Transient(kind, message) => (kind, message),
        };
        count_transient(kind, g_state);
        if g_state.is_quit() {
            return Ok(None);
        }
        let throttled = kind.is_throttle();
        if attempt >= retry.max_attempts.max(1) {
            return Err(HeadFailure {
                kind,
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

/// Counts a HEAD attempt that was throttled, timed out, or hit a transport error
/// in the run's statistics.
fn count_transient(kind: crate::error::ErrorKind, g_state: &GlobalState) {
    if kind.is_throttle() {
        g_state.inc_throttled();
    } else if matches!(
        kind,
        crate::error::ErrorKind::ClientConnectionTimeout | crate::error::ErrorKind::StreamTimeout
    ) {
        g_state.inc_s3_client_timeout();
    } else if kind == crate::error::ErrorKind::ClientGeneric {
        g_state.inc_s3_client_generic_error();
    }
}

fn checksums_of(out: HeadChecksumsResponse) -> Checksums {
    let non_empty = |v: Option<String>| v.filter(|s| !s.is_empty());
    Checksums {
        values: [
            non_empty(out.crc64nvme),
            non_empty(out.sha256),
            non_empty(out.sha1),
            non_empty(out.crc32c),
            non_empty(out.crc32),
        ],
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
            if g_state.is_quit() {
                return None;
            }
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
            let left_fut = async {
                head_checksums(&left, left_key, &retry, &g_state, &refused)
                    .await
                    .map_err(|f| (true, f))
            };
            let right_fut = async {
                head_checksums(&right, right_key, &retry, &g_state, &refused)
                    .await
                    .map_err(|f| (false, f))
            };
            match tokio::try_join!(left_fut, right_fut) {
                Ok((l, r)) => settle(&l?, &r?),
                Err((is_left, f)) => {
                    let (side, k) = if is_left {
                        (&left.side, left_key)
                    } else {
                        (&right.side, right_key)
                    };
                    if !g_state.is_quit() {
                        g_state.record_fatal_kind(
                            f.kind,
                            format!(
                                "HeadObject s3://{}/{} (--compare checksum): {}",
                                side.bucket, k, f.message
                            ),
                        );
                        g_state.quit();
                    }
                    None
                }
            }
        })
    });
    (verify, refused)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sums(values: &[(&'static str, &str)], kind: Option<&str>) -> Checksums {
        let mut slots: [Option<String>; 5] = Default::default();
        for &(alg, val) in values {
            let idx = match alg {
                "CRC64NVME" => 0,
                "SHA256" => 1,
                "SHA1" => 2,
                "CRC32C" => 3,
                "CRC32" => 4,
                other => panic!("unknown test checksum algorithm: {other}"),
            };
            slots[idx] = Some(val.to_string());
        }
        Checksums {
            values: slots,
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
        assert_eq!(settle(&c, &a), Some(false));
    }

    #[test]
    fn bucket_refused_bit_is_monotonic_under_concurrent_increments() {
        let counter = Arc::new(AtomicUsize::new(0));
        record_object_refused(&counter);
        record_object_refused(&counter);
        assert_eq!(refused_head_count(counter.load(Ordering::Acquire)), 2);

        let handles: Vec<_> = (0..8)
            .map(|i| {
                let c = Arc::clone(&counter);
                std::thread::spawn(move || {
                    for step in 0..1000 {
                        if i == 3 && step == 50 {
                            record_bucket_refused(&c);
                        } else {
                            record_object_refused(&c);
                        }
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert_ne!(counter.load(Ordering::Acquire) & BUCKET_REFUSED_BIT, 0);
        assert_eq!(refused_head_count(counter.load(Ordering::Acquire)), 0);
        // Further per-object increments remain no-ops once the bit is latched.
        record_object_refused(&counter);
        assert_eq!(refused_head_count(counter.load(Ordering::Acquire)), 0);
    }
}
