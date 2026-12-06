//! Partitioning probes (startup discovery, bisection, runtime split probes):
//! one bounded ListObjectsV2 request each (ListObjectVersions for `list
//! --versions`, whose keys include those with only a delete marker left).
//!
//! Probes take their slot from their side's request window (`crate::window`),
//! like listing pages, so they count against the same budget and feed the
//! same signals. A probe is optional work: it gives up after a few typical
//! latencies (`Window::probe_deadline`) instead of holding a whole round of
//! discovery back, and its caller goes on without it. A throttled probe is
//! retried once after a short pause; any other failure is returned (callers
//! treat a failed probe as "no cut here", which only costs parallelism,
//! never correctness).

use crate::s3::{ListObjectsV2Request, ListVersionsRequest, S3Client, S3Error};
use crate::window::{Kind, Outcome};
use std::future::Future;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// Pause before retrying a throttled probe: as short as a throttled page's
/// first retry, so a round of discovery does not stall on its throttled
/// probes (the window has already shrunk for them).
const THROTTLE_RETRY_DELAY: Duration = Duration::from_millis(100);

static TRACE: OnceLock<Arc<dyn crate::trace::S3TraceWriter>> = OnceLock::new();

/// Record probes in the run's trace (`--trace`) as `Probe` events.
pub fn set_trace(writer: Arc<dyn crate::trace::S3TraceWriter>) {
    let _ = TRACE.set(writer);
}

fn trace(latency: Duration, status: u16, error: Option<String>) {
    if let Some(writer) = TRACE.get() {
        let mut event = crate::trace::S3CompatEvent::new("Probe", "", "", "");
        event.addressing_style.clear();
        event.latency_ms = latency.as_millis() as u64;
        event.http_status = status;
        event.s3_error_code = error;
        writer.write_event(event);
    }
}

/// The HTTP status of a failed probe (0: no response, e.g. a transport error).
fn http_status(err: &S3Error) -> u16 {
    err.http_status().unwrap_or(0)
}

/// Whether the endpoint refused the probe for load: the rule listing pages
/// follow (`error::is_throttle_response`: 429, 503, a throttle code).
fn is_throttle(err: &S3Error) -> bool {
    crate::error::is_throttle_response(err.code(), err.http_status())
}

/// How decisive a failed probe is when every request of a hedged probe
/// failed (see `hedge::send_page`): a setup error first.
fn rank<T>(answer: &Result<T, S3Error>) -> u8 {
    match answer {
        Ok(_) => 0,
        Err(err) => {
            let errno = crate::error::service_error_errno(err.code(), http_status(err));
            if err.is_missing_credentials() || crate::error::is_setup_error(errno) {
                2
            } else {
                1
            }
        }
    }
}

/// Trace a probe's error answer.
fn trace_error(latency: Duration, err: &S3Error) {
    trace(latency, http_status(err), err.code().map(str::to_string));
}

/// Send one probe request (`make` builds and sends it) under the shared
/// limit, with a `timeout_secs` watchdog and one retry when throttled.
pub async fn send<T, F, Fut>(
    window: &crate::window::Window,
    timeout_secs: u64,
    mut make: F,
) -> Result<T, String>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, S3Error>>,
{
    let (value, ()) = send_with(window, timeout_secs, || {
        let request = make();
        async move { (request.await, ()) }
    })
    .await?;
    Ok(value)
}

/// Like [`send`], but each attempt (initial, hedge, or retry) carries its own
/// companion value `X` so concurrent hedged attempts stay isolated.
pub async fn send_with<T, X, F, Fut>(
    window: &crate::window::Window,
    timeout_secs: u64,
    mut make: F,
) -> Result<(T, X), String>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = (Result<T, S3Error>, X)>,
{
    let floor = Duration::from_secs(timeout_secs.max(1));
    for attempt in 0..2 {
        let deadline = window.probe_deadline(floor);
        let past_deadline = if deadline >= window.timeout(floor) {
            Outcome::TimedOut
        } else {
            Outcome::Abandoned
        };
        let sent = crate::hedge::send_page(
            window,
            Kind::Probe,
            deadline,
            &mut make,
            |answer, latency| match answer {
                None => past_deadline,
                Some(Err(err)) if is_throttle(err) => Outcome::Throttled,
                Some(Err(err)) if err.is_timeout() => Outcome::TimedOut,
                Some(_) => Outcome::Answered(latency),
            },
            Result::is_ok,
            rank,
        )
        .await;
        let latency = sent.latency;
        for err in sent.discarded.iter().filter_map(|a| a.as_ref().err()) {
            trace_error(latency, err);
        }
        match sent.answer {
            None => {
                trace(latency, 0, Some("ProbeDeadline".into()));
                return Err("probe gave up waiting".to_string());
            }
            Some((Ok(value), companion)) => {
                trace(latency, 200, None);
                return Ok((value, companion));
            }
            Some((Err(err), _)) if is_throttle(&err) => {
                trace_error(latency, &err);
                if attempt == 0 {
                    tokio::time::sleep(THROTTLE_RETRY_DELAY).await;
                    continue;
                }
                return Err(crate::error::concise_s3_error(&err));
            }
            Some((Err(err), _)) => {
                trace_error(latency, &err);
                return Err(crate::error::concise_s3_error(&err));
            }
        }
    }
    Err("probe throttled".to_string())
}

/// The first key under `prefix` strictly after `start_after` (the first of
/// all when `None`): one `max-keys=1` probe. With `versions` (a `list
/// --versions` run) it reads ListObjectVersions, whose keys include the ones
/// with no current version (deleted, only a delete marker left): those are
/// keys the run lists, and ListObjectsV2 does not see them.
pub async fn first_key(
    window: &crate::window::Window,
    timeout_secs: u64,
    client: &S3Client,
    _bucket: &str,
    prefix: &str,
    start_after: Option<&str>,
    versions: bool,
) -> Result<Option<String>, String> {
    if versions {
        let page = versions_page(
            window,
            timeout_secs,
            client,
            _bucket,
            VersionsQuery {
                prefix,
                delimiter: None,
                key_marker: start_after,
                version_marker: None,
                max_keys: Some(1),
            },
        )
        .await?;
        return Ok(page.keys.into_iter().next());
    }
    let response = send(window, timeout_secs, || {
        let req = ListObjectsV2Request {
            prefix,
            start_after,
            continuation_token: None,
            delimiter: None,
            max_keys: Some(1),
            summary_only: true,
        };
        async move { client.list_objects_v2(&req).await }
    })
    .await?;
    Ok(response.page.objects.first_key().map(str::to_string))
}

/// A ListObjectVersions probe request: keys under `prefix` after
/// `key_marker` (after `version_marker` within that key, when set).
pub struct VersionsQuery<'a> {
    pub prefix: &'a str,
    pub delimiter: Option<&'a str>,
    pub key_marker: Option<&'a str>,
    pub version_marker: Option<&'a str>,
    pub max_keys: Option<i32>,
}

/// One ListObjectVersions page as a partitioning probe reads it: the
/// counterpart, for `list --versions`, of the ListObjectsV2 page the probes
/// read otherwise.
#[derive(Debug, Default)]
pub struct VersionsPage {
    /// Distinct keys of its versions and delete markers, ascending.
    pub keys: Vec<String>,
    /// Versions and delete markers it held: what a `--versions` listing
    /// page counts, so page-size estimates stay in the listing's units.
    pub rows: usize,
    pub prefixes: Vec<String>,
    pub truncated: bool,
    pub next_key_marker: Option<String>,
    pub next_version_marker: Option<String>,
}

/// Send one ListObjectVersions probe (see [`send`]).
pub async fn versions_page(
    window: &crate::window::Window,
    timeout_secs: u64,
    client: &S3Client,
    _bucket: &str,
    query: VersionsQuery<'_>,
) -> Result<VersionsPage, String> {
    let response = send(window, timeout_secs, || {
        let req = ListVersionsRequest {
            prefix: query.prefix,
            key_marker: query.key_marker.filter(|m| !m.is_empty()),
            version_id_marker: query.version_marker,
            delimiter: query.delimiter,
            max_keys: query.max_keys,
        };
        async move { client.list_object_versions(&req).await }
    })
    .await?;
    let page = response.page;
    let mut keys = Vec::with_capacity(page.versions.len() + page.markers.len());
    for i in 0..page.versions.len() {
        keys.push(page.versions.key(i).to_string());
    }
    for i in 0..page.markers.len() {
        keys.push(page.markers.key(i).to_string());
    }
    let rows = keys.len();
    keys.sort_unstable();
    keys.dedup();
    Ok(VersionsPage {
        keys,
        rows,
        prefixes: page.common_prefixes,
        truncated: page.is_truncated,
        next_key_marker: page.next_key_marker,
        next_version_marker: page.next_version_id_marker,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test(start_paused = true)]
    async fn send_with_keeps_companion_state_isolated_per_hedged_attempt() {
        let window = crate::window::Window::new(8);
        for _ in 0..32 {
            let slot = window.acquire(Kind::List).await;
            slot.finish(Outcome::Answered(Duration::from_millis(30)));
        }

        let attempt = Arc::new(AtomicUsize::new(0));
        let (value, companion) = send_with::<usize, String, _, _>(&window, 5, || {
            let n = attempt.fetch_add(1, Ordering::SeqCst) + 1;
            async move {
                if n == 1 {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    (Ok(1usize), "attempt-1-slot".to_string())
                } else {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    (Ok(n), format!("attempt-{n}-slot"))
                }
            }
        })
        .await
        .expect("hedged probe succeeds");

        assert!(
            attempt.load(Ordering::SeqCst) >= 2,
            "expected hedge to fire"
        );
        assert_eq!(value, 2);
        assert_eq!(companion, "attempt-2-slot");
    }
}
