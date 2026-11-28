//! `diff --compare checksum`: settle a changed pair whose sizes match by the
//! checksums the store keeps for each object (HeadObject with checksum mode
//! on). Multipart uploads and SSE-KMS/SSE-C give the same bytes different
//! ETags; their stored checksums still agree.

use crate::data_map::ChecksumVerifier;
use std::sync::Arc;
use std::time::Duration;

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
        return None;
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
    /// This object cannot be settled (gone since it was listed, or refused
    /// for its own reasons, e.g. SSE-C): the pair stays `unverified`.
    Inconclusive,
}

/// Classify a HeadObject error. A HEAD response has no body, so it is read
/// off its status (403: access denied; 404: the object is gone; 503:
/// throttled).
fn classify<E>(err: &aws_sdk_s3::error::SdkError<E>) -> HeadError
where
    E: aws_sdk_s3::error::ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
{
    use crate::error::*;
    use aws_sdk_s3::error::SdkError;
    match err {
        SdkError::ServiceError(service) => {
            let status = service.raw().status().as_u16();
            if status == 404 {
                return HeadError::Inconclusive;
            }
            // Without a body a throttled HEAD is a bare 503 (S3's `SlowDown`
            // status): counted and paced as throttling, as a listing page
            // naming `SlowDown` would be.
            let errno = match (service.err().code(), status) {
                (None, 503) => ERROR_SLOW_DOWN,
                (code, status) => service_error_errno(code, status),
            };
            let message = format!(
                "{} (HTTP {})",
                service.err().code().unwrap_or("no error code"),
                status
            );
            if is_retryable(errno) {
                HeadError::Transient(errno, message)
            } else if is_setup_error(errno) {
                HeadError::Setup(errno, message)
            } else {
                HeadError::Inconclusive
            }
        }
        SdkError::DispatchFailure(dispatch) => {
            if dispatch.is_timeout() {
                return HeadError::Transient(
                    ERROR_S3_CLIENT_CONNECTION_TIMEOUT,
                    "connection timed out".to_string(),
                );
            }
            match dispatch.as_connector_error() {
                Some(e) if is_missing_credentials(e) => HeadError::Setup(
                    ERROR_S3_MISSING_CREDENTIALS,
                    MISSING_CREDENTIALS_MESSAGE.to_string(),
                ),
                Some(e) => HeadError::Transient(ERROR_S3_CLIENT_GENERIC, root_cause(e)),
                None => HeadError::Transient(ERROR_S3_CLIENT_GENERIC, format!("{:?}", dispatch)),
            }
        }
        SdkError::TimeoutError(_) => HeadError::Transient(
            ERROR_S3_CLIENT_CONNECTION_TIMEOUT,
            "request timed out".to_string(),
        ),
        other => HeadError::Transient(ERROR_S3_CLIENT_GENERIC, root_cause(other)),
    }
}

/// How HeadObject verifications retry: the listing's own policy (the SDK
/// itself makes one attempt per request; see `core`).
#[derive(Debug, Clone)]
pub struct Retry {
    /// Attempts per object before a transient failure ends the run.
    pub max_attempts: u32,
    /// Seed of the backoff between attempts (`chain::retry_backoff`).
    pub initial_backoff_secs: u64,
    pub timeout: Duration,
}

/// The checksums of one object: `Ok(None)` when it cannot be settled, an
/// error when the run must stop. Throttled and timed-out attempts are
/// counted in the run's statistics, as listing pages are.
async fn head_checksums(
    client: &aws_sdk_s3::Client,
    bucket: &str,
    key: &str,
    retry: &Retry,
    g_state: &crate::core::GlobalState,
) -> Result<Option<Checksums>, HeadFailure> {
    let mut attempt: u32 = 0;
    loop {
        attempt += 1;
        let request = client
            .head_object()
            .bucket(bucket)
            .key(key)
            .checksum_mode(aws_sdk_s3::types::ChecksumMode::Enabled)
            .send();
        let error = match tokio::time::timeout(retry.timeout, request).await {
            Ok(Ok(out)) => {
                g_state.mark_answered();
                return Ok(Some(checksums_of(&out)));
            }
            Ok(Err(err)) => {
                if matches!(err, aws_sdk_s3::error::SdkError::ServiceError(_)) {
                    g_state.mark_answered();
                }
                classify(&err)
            }
            Err(_) => HeadError::Transient(
                crate::error::ERROR_S3_NEXT_STREAM_TIMEOUT,
                "HeadObject timed out".to_string(),
            ),
        };
        let (errno, message) = match error {
            HeadError::Inconclusive => return Ok(None),
            HeadError::Setup(errno, message) => return Err(HeadFailure { errno, message }),
            HeadError::Transient(errno, message) => (errno, message),
        };
        let throttled = crate::error::is_throttle(errno);
        if throttled {
            g_state.inc_throttled();
        } else if matches!(
            errno,
            crate::error::ERROR_S3_CLIENT_CONNECTION_TIMEOUT
                | crate::error::ERROR_S3_NEXT_STREAM_TIMEOUT
        ) {
            g_state.inc_s3_client_timeout();
        }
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

fn checksums_of(out: &aws_sdk_s3::operation::head_object::HeadObjectOutput) -> Checksums {
    let mut values = Vec::new();
    for (algorithm, value) in [
        ("CRC64NVME", out.checksum_crc64_nvme()),
        ("SHA256", out.checksum_sha256()),
        ("SHA1", out.checksum_sha1()),
        ("CRC32C", out.checksum_crc32_c()),
        ("CRC32", out.checksum_crc32()),
    ] {
        if let Some(value) = value.filter(|v| !v.is_empty()) {
            values.push((algorithm, value.to_string()));
        }
    }
    Checksums {
        values,
        kind: out.checksum_type().map(|t| t.as_str().to_string()),
    }
}

/// One diff side, for HeadObject requests.
#[derive(Clone)]
pub struct Side {
    pub client: aws_sdk_s3::Client,
    pub bucket: String,
    pub prefix: String,
}

/// A verifier that HEADs `prefix + key` on both sides and settles the pair.
/// A HeadObject that keeps failing transiently, or that the setup refuses
/// (e.g. no `s3:GetObject`), fails the run with its error instead of leaving
/// every pair `unverified` — throttling must not read as changed objects,
/// nor a missing permission as a store without checksums.
pub fn verifier(
    left: Side,
    right: Side,
    retry: Retry,
    g_state: crate::core::GlobalState,
) -> ChecksumVerifier {
    let retry = Arc::new(Retry {
        timeout: retry.timeout.max(Duration::from_secs(1)),
        ..retry
    });
    Arc::new(move |key: String| {
        let (left, right) = (left.clone(), right.clone());
        let (retry, g_state) = (Arc::clone(&retry), g_state.clone());
        Box::pin(async move {
            let left_key = format!("{}{}", left.prefix, key);
            let right_key = format!("{}{}", right.prefix, key);
            let (l, r) = tokio::join!(
                head_checksums(&left.client, &left.bucket, &left_key, &retry, &g_state),
                head_checksums(&right.client, &right.bucket, &right_key, &retry, &g_state)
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
                    fail(&left, &left_key, f);
                    None
                }
                (_, Err(f)) => {
                    fail(&right, &right_key, f);
                    None
                }
                (Ok(l), Ok(r)) => settle(&l?, &r?),
            }
        })
    })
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
}
