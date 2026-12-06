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

use crate::window::{Kind, Outcome};
use aws_sdk_s3::error::ProvideErrorMetadata;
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

type ProbeError<E> = aws_smithy_runtime_api::client::result::SdkError<
    E,
    aws_smithy_runtime_api::client::orchestrator::HttpResponse,
>;

/// The HTTP status of a failed probe (0: no response, e.g. a transport
/// error), as its trace event reports it.
fn http_status<E>(err: &ProbeError<E>) -> u16 {
    err.raw_response().map_or(0, |r| r.status().as_u16())
}

/// Whether the endpoint refused the probe for load: the rule listing pages
/// follow (`error::is_throttle_response`: 429, 503, a throttle code).
fn is_throttle<E: ProvideErrorMetadata>(err: &ProbeError<E>) -> bool {
    crate::error::is_throttle_response(err.code(), Some(http_status(err)).filter(|s| *s != 0))
}

/// How decisive a failed probe is when every request of a hedged probe
/// failed (see `hedge::send_page`): a setup error first.
fn rank<T, E: ProvideErrorMetadata>(answer: &Result<T, ProbeError<E>>) -> u8 {
    match answer {
        Ok(_) => 0,
        Err(err) => {
            let errno = crate::error::service_error_errno(err.code(), http_status(err));
            if crate::error::is_setup_error(errno) {
                2
            } else {
                1
            }
        }
    }
}

/// Trace a probe's error answer.
fn trace_error<E: ProvideErrorMetadata>(latency: Duration, err: &ProbeError<E>) {
    trace(latency, http_status(err), err.code().map(str::to_string));
}

/// Send one probe request (`make` builds and sends it) under the shared
/// limit, with a `timeout_secs` watchdog and one retry when throttled.
pub async fn send<T, E, F, Fut>(
    window: &crate::window::Window,
    timeout_secs: u64,
    mut make: F,
) -> Result<T, String>
where
    E: ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, ProbeError<E>>>,
{
    let (value, ()) = send_with(window, timeout_secs, || {
        let request = make();
        async move { (request.await, ()) }
    })
    .await?;
    Ok(value)
}

/// Like [`send`], but each attempt (initial, hedge, or retry) carries its own
/// companion value `X` (e.g. a fresh [`crate::list_page::ParsedPageSlot`]) so
/// concurrent hedged attempts never overwrite each other's parsed rows.
pub async fn send_with<T, X, E, F, Fut>(
    window: &crate::window::Window,
    timeout_secs: u64,
    mut make: F,
) -> Result<(T, X), String>
where
    E: ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = (Result<T, ProbeError<E>>, X)>,
{
    use aws_smithy_runtime_api::client::result::SdkError;
    let floor = Duration::from_secs(timeout_secs.max(1));
    for attempt in 0..2 {
        let deadline = window.probe_deadline(floor);
        // Past the probe deadline: a congestion signal only when it is the
        // full request timeout too.
        let past_deadline = if deadline >= window.timeout(floor) {
            Outcome::TimedOut
        } else {
            Outcome::Abandoned
        };
        // A slow probe is hedged like a page (`crate::hedge`): one probe
        // the endpoint serves seconds late otherwise holds a whole round of
        // startup discovery to its deadline, while the listing waits.
        let sent = crate::hedge::send_page(
            window,
            Kind::Probe,
            deadline,
            &mut make,
            |answer, latency| match answer {
                None => past_deadline,
                Some(Err(err)) if is_throttle(err) => Outcome::Throttled,
                Some(Err(SdkError::TimeoutError(_))) => Outcome::TimedOut,
                Some(Err(SdkError::DispatchFailure(d))) if d.is_timeout() => Outcome::TimedOut,
                Some(_) => Outcome::Answered(latency),
            },
            Result::is_ok,
            rank,
        )
        .await;
        let latency = sent.latency;
        // The other requests' answers are traced like any probe's.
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
                return Err(crate::error::concise_sdk_error(&err));
            }
            Some((Err(err), _)) => {
                trace_error(latency, &err);
                return Err(crate::error::concise_sdk_error(&err));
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
    client: &aws_sdk_s3::Client,
    bucket: &str,
    prefix: &str,
    start_after: Option<&str>,
    versions: bool,
) -> Result<Option<String>, String> {
    if versions {
        let page = versions_page(
            window,
            timeout_secs,
            client,
            bucket,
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
        let mut request = client
            .list_objects_v2()
            .encoding_type(aws_sdk_s3::types::EncodingType::Url)
            .bucket(bucket)
            .prefix(prefix)
            .max_keys(1);
        if let Some(after) = start_after {
            request = request.start_after(after);
        }
        request.send()
    })
    .await?;
    let url = response.encoding_type() == Some(&aws_sdk_s3::types::EncodingType::Url);
    Ok(response
        .contents()
        .first()
        .and_then(|o| o.key())
        .map(|k| crate::list_page::response_key(url, k)))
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
    client: &aws_sdk_s3::Client,
    bucket: &str,
    query: VersionsQuery<'_>,
) -> Result<VersionsPage, String> {
    let (response, slot) = send_with(window, timeout_secs, || {
        let slot = crate::list_page::ParsedVersionsSlot::default();
        let mut request = client
            .list_object_versions()
            .encoding_type(aws_sdk_s3::types::EncodingType::Url)
            .bucket(bucket)
            .prefix(query.prefix);
        if let Some(delimiter) = query.delimiter {
            request = request.delimiter(delimiter);
        }
        if let Some(marker) = query.key_marker.filter(|m| !m.is_empty()) {
            request = request.key_marker(marker);
        }
        if let Some(marker) = query.version_marker {
            request = request.version_id_marker(marker);
        }
        if let Some(max_keys) = query.max_keys {
            request = request.max_keys(max_keys);
        }
        let fut = request
            .customize()
            .interceptor(crate::list_page::FastContentsInterceptor::versions(
                slot.clone(),
            ))
            .send();
        async move { (fut.await, slot) }
    })
    .await?;
    let url = response.encoding_type() == Some(&aws_sdk_s3::types::EncodingType::Url);
    let decode = |k: &str| crate::list_page::response_key(url, k);
    let mut keys: Vec<String> = match slot.take() {
        Some(mut fast) => {
            if url {
                fast.versions.url_decode_in_place();
                fast.markers.url_decode_in_place();
            }
            let mut out = Vec::with_capacity(fast.versions.len() + fast.markers.len());
            for i in 0..fast.versions.len() {
                out.push(fast.versions.key(i).to_string());
            }
            for i in 0..fast.markers.len() {
                out.push(fast.markers.key(i).to_string());
            }
            out
        }
        None => response
            .versions()
            .iter()
            .filter_map(|v| v.key())
            .chain(response.delete_markers().iter().filter_map(|m| m.key()))
            .map(decode)
            .collect(),
    };
    let rows = keys.len();
    keys.sort_unstable();
    keys.dedup();
    Ok(VersionsPage {
        keys,
        rows,
        prefixes: response
            .common_prefixes()
            .iter()
            .filter_map(|cp| cp.prefix())
            .map(decode)
            .collect(),
        truncated: response.is_truncated() == Some(true),
        next_key_marker: response.next_key_marker().map(decode),
        next_version_marker: response.next_version_id_marker().map(str::to_string),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct TestErr;
    impl std::fmt::Display for TestErr {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("test error")
        }
    }
    impl std::error::Error for TestErr {}
    impl ProvideErrorMetadata for TestErr {
        fn meta(&self) -> &aws_smithy_types::error::ErrorMetadata {
            static META: OnceLock<aws_smithy_types::error::ErrorMetadata> = OnceLock::new();
            META.get_or_init(|| aws_smithy_types::error::ErrorMetadata::builder().build())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn send_with_keeps_companion_state_isolated_per_hedged_attempt() {
        let window = crate::window::Window::new(8);
        // Prime latency history so hedging activates (30ms baseline => 120ms hedge delay).
        for _ in 0..32 {
            let slot = window.acquire(Kind::List).await;
            slot.finish(Outcome::Answered(Duration::from_millis(30)));
        }

        let attempt = Arc::new(AtomicUsize::new(0));
        let (value, companion) = send_with::<usize, String, TestErr, _, _>(&window, 5, || {
            let n = attempt.fetch_add(1, Ordering::SeqCst) + 1;
            async move {
                if n == 1 {
                    // First attempt stalls long enough for a hedge to fire.
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    (Ok(1usize), "attempt-1-slot".to_string())
                } else {
                    // Hedged attempt finishes immediately with its own companion state.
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
