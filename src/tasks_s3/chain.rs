//! One segment's ListObjectsV2 continuation chain, run to completion with
//! retry.

use super::sdk_error::{TracedRequest, handle_sdk_error, write_trace};
use super::split::SegmentControl;
use crate::core;
use crate::core::{ObjectPage, S3TaskContext};
use crate::error::*;
use crate::s3::{ListObjectsV2Request, ListVersionsRequest, S3Error};
use crate::trace::S3CompatEvent;
use log::{debug, error, warn};
use std::time::Duration;
use tokio::time::Instant;

/// Largest exponent applied to `initial_backoff_secs` between consecutive
/// retries of one segment.
const RETRY_BACKOFF_MAX_SHIFT: u32 = 5;
/// Ceiling on a single inter-retry pause.
const RETRY_BACKOFF_CAP: Duration = Duration::from_secs(30);

// ── Run one segment to completion (with retry) ─────────────

pub(super) async fn flat_list_run_to_complete(
    ctx: &S3TaskContext,
    segment_index: usize,
    prefix: &str,
    start: &str,
    control: &SegmentControl,
) -> bool {
    let mut start_after = start.to_string();
    let mut retry_attempt: u32 = 0;
    // A version listing keeps its place inside a key across retries (see
    // `VersionsCursor`); `flat_list` resumes from `start_after` alone.
    let mut versions = VersionsCursor::at(start);
    loop {
        let position = ctx.versions.then(|| versions.position());
        let attempt = if ctx.versions {
            versions_list(
                ctx,
                segment_index,
                prefix,
                &start_after,
                &mut versions,
                control,
                retry_attempt,
            )
            .await
        } else {
            flat_list(
                ctx,
                segment_index,
                prefix,
                &start_after,
                control,
                retry_attempt,
            )
            .await
        };
        match attempt {
            Ok(()) => {
                control.mark_finished();
                return true;
            }
            Err(err) => {
                // Errors induced by shutdown (aborted siblings, the data-map
                // channel closing) are not segment failures: counting or
                // retrying them would inflate fatal_errors and burn S3
                // requests against a run that is already ending.
                if ctx.is_quit() {
                    return false;
                }
                // `max_attempts` bounds *consecutive* failures, not the
                // segment's lifetime. An attempt that listed part of its range
                // before failing leaves the segment strictly further along, so
                // it refunds the budget. Charging it instead made a run's
                // failure rate scale with its length rather than with how sick
                // the endpoint was: ten isolated hiccups, each retried
                // successfully, killed a listing that was advancing the whole
                // way — and long runs over big buckets accumulate ten of
                // anything. Keying the refund on the resume point (rather than
                // on a page count) keeps this monotonic: a refund is only ever
                // granted for ground the segment will not cover again, so a
                // segment that cannot advance still exhausts the budget instead
                // of retrying forever.
                // Paging through the versions of one key also advances: only a
                // strictly forward cursor move refunds the budget (a backward
                // reset to `(next_start, None)` after a broken/cycled version
                // marker must NOT count as forward progress).
                let versions_advanced = position.is_some_and(|(prev_key, prev_ver)| {
                    let (cur_key, cur_ver) = versions.position();
                    cur_key > prev_key
                        || (cur_key == prev_key && cur_ver.is_some() && cur_ver != prev_ver)
                });
                let advanced = err.next_start() != start_after || versions_advanced;
                let next_retry_attempt = if advanced {
                    0
                } else {
                    retry_attempt.saturating_add(1)
                };
                let can_retry =
                    err.continue_on_error() || err.kind() == ErrorKind::PaginationBroken;
                if can_retry && next_retry_attempt < ctx.max_attempts {
                    start_after = err.next_start_owned();
                    if versions.next_start != start_after {
                        versions = VersionsCursor::at(&start_after);
                    }
                    retry_attempt = next_retry_attempt;
                    // Space consecutive failures. Re-issuing immediately is
                    // the wrong answer to `SlowDown` in particular: the
                    // endpoint has just asked for less load, and an
                    // undelayed retry answers with more of it. An attempt
                    // that advanced resets the budget and starts the delay
                    // over, so a healthy listing that hiccups once does not
                    // inherit a long pause.
                    // A throttle always pauses, even right after progress:
                    // an endpoint that lets one page through and then says
                    // `SlowDown` would otherwise be re-hit at once, forever.
                    let backoff_step = if err.is_throttle() {
                        retry_attempt.max(1)
                    } else {
                        retry_attempt
                    };
                    let delay = if err.is_throttle() {
                        throttle_backoff(ctx.initial_backoff_secs, backoff_step)
                    } else {
                        retry_backoff(ctx.initial_backoff_secs, backoff_step)
                    };
                    debug!(
                        "Retrying from '{}' (attempt {}{}) after {:?}: {}",
                        start_after,
                        retry_attempt,
                        if advanced { ", budget refunded" } else { "" },
                        delay,
                        err
                    );
                    if !delay.is_zero() {
                        // Raced against Ctrl-C: the backoff reaches 30 s,
                        // and nothing else wakes a segment sleeping in it.
                        tokio::select! {
                            _ = tokio::time::sleep(delay) => {}
                            _ = quit_signalled(ctx) => {}
                        }
                        if ctx.is_quit() {
                            return false;
                        }
                    }
                    continue;
                }
                // Fatal error: fail the whole run fast via the global quit
                // signal. (Clearing this side's lifecycle bit here instead —
                // as this path once did — lied while sibling segments were
                // still running: the data map finalized early and the
                // siblings died on channel errors, inflating fatal_errors.)
                error!(
                    "Flat List S3 Task — {} — fatal after {} consecutive failed attempt(s) at '{}': {}",
                    ctx.s3_bucket_name,
                    retry_attempt.saturating_add(1),
                    start_after,
                    err
                );
                ctx.g_state.record_fatal_kind(
                    err.kind(),
                    format!("bucket '{}': {}", ctx.s3_bucket_name, err.summary()),
                );
                ctx.g_state.quit();
                return false;
            }
        }
    }
}

/// Resolves once the run has been asked to stop (Ctrl-C / SIGTERM).
pub(super) async fn quit_signalled(ctx: &S3TaskContext) {
    ctx.g_state.quit_signalled().await
}

/// Delay before the Nth consecutive retry of one segment: exponential from
/// `initial_backoff_secs`, capped so a long-lived segment never parks for
/// minutes. `attempt` is 1 for the first retry.
///
/// The cap matters more than the growth rate here. The budget counts
/// *consecutive* failures and is refunded whenever the segment advances, so a
/// segment only reaches the high attempts when it is making no progress at
/// all — at which point waiting longer neither helps it nor hurts a run that
/// is going to fail anyway, while unbounded growth would stall the reactor's
/// view of a segment that is still nominally alive.
/// Per-thread xorshift64* jitter source seeded from `RandomState` (zero
/// cross-core atomic contention, unique sequence per worker thread).
fn jitter_u64() -> u64 {
    use std::cell::Cell;
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};

    thread_local! {
        static RNG: Cell<u64> = Cell::new({
            let mut h = RandomState::new().build_hasher();
            h.write_u64(0x9E37_79B9_7F4A_7C15);
            let s = h.finish();
            if s == 0 { 0x9E37_79B9_7F4A_7C15 } else { s }
        });
    }
    RNG.with(|cell| {
        let mut x = cell.get();
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        cell.set(x);
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    })
}

/// Equal-jitter scaling of a backoff ceiling `cap`: uniform in `[cap / 2, cap]`.
/// Keeps a meaningful minimum pause while spreading concurrent segments across
/// the window so throttled retries never land in synchronized waves.
fn apply_equal_jitter(cap: Duration) -> Duration {
    let cap_ms = cap.as_millis() as u64;
    if cap_ms <= 1 {
        return cap;
    }
    let half = cap_ms / 2;
    let span = cap_ms - half + 1;
    Duration::from_millis(half + (jitter_u64() % span))
}

/// Deterministic exponential backoff ceiling before jitter.
pub(crate) fn retry_backoff_cap(initial_backoff_secs: u64, attempt: u32) -> Duration {
    if attempt == 0 || initial_backoff_secs == 0 {
        return Duration::ZERO;
    }
    let factor = 1u64 << attempt.min(RETRY_BACKOFF_MAX_SHIFT);
    Duration::from_secs(initial_backoff_secs.saturating_mul(factor)).min(RETRY_BACKOFF_CAP)
}

pub(crate) fn retry_backoff(initial_backoff_secs: u64, attempt: u32) -> Duration {
    apply_equal_jitter(retry_backoff_cap(initial_backoff_secs, attempt))
}

/// Pause before retrying a throttled page: 100 ms doubling floor with upward
/// jitter `[base, min(base * 1.5, RETRY_BACKOFF_CAP)]` so concurrent segments
/// desynchronize without ever retrying sooner than the back-pressure floor.
pub(crate) fn throttle_backoff(initial_backoff_secs: u64, attempt: u32) -> Duration {
    if attempt == 0 || initial_backoff_secs == 0 {
        return Duration::ZERO;
    }
    let factor = 1u64 << (attempt - 1).min(RETRY_BACKOFF_MAX_SHIFT);
    let base = Duration::from_millis(100u64.saturating_mul(factor))
        .min(retry_backoff_cap(initial_backoff_secs, attempt));
    let base_ms = base.as_millis() as u64;
    let extra = (base_ms / 2).max(1);
    let jittered = Duration::from_millis(base_ms.saturating_add(jitter_u64() % (extra + 1)));
    jittered.min(RETRY_BACKOFF_CAP)
}

// ── Single ListObjectsV2 continuation chain ────────────────

async fn flat_list(
    ctx: &S3TaskContext,
    segment_index: usize,
    prefix: &str,
    start_after: &str,
    control: &SegmentControl,
    retry_attempt: u32,
) -> Result<(), FlatRuntimeError> {
    let req_prefix = control.scoped_prefix().unwrap_or(prefix);
    let start_after_opt = (!start_after.is_empty()).then_some(start_after);
    let delimiter_opt = ctx
        .delimiter
        .as_deref()
        .filter(|delimiter| !delimiter.is_empty());

    debug!(
        "S3 request: bucket={}, prefix={}, start_after={}",
        ctx.s3_bucket_name, req_prefix, start_after
    );

    let mut page_token: Option<String> = None;
    let mut next_start = start_after.to_string();
    // The tokens followed since the chain last moved past a key: a token
    // handed back again over pages that list nothing is a cycle (A, B, A,
    // ... on empty pages), which would page forever.
    let mut cycle_start = next_start.clone();
    let mut cycle_tokens: std::collections::HashSet<String> = std::collections::HashSet::new();
    let emit_common_prefixes = ctx.dir & core::OBJECT_PROPS_FLAG_DIFF_MODE == 0
        && !ctx.delimiter.as_deref().unwrap_or("").is_empty();
    let mut is_ended;
    let mut page_count: u32 = 0;
    let mut object_count: usize = 0;
    let mut common_prefixes_count: usize = 0;
    let segment_start = Instant::now();

    let window = &ctx.window;
    loop {
        let timeout_dur = window.timeout(Duration::from_secs(ctx.operation_timeout_secs));
        let token_ref = page_token.as_deref();
        let sent = crate::hedge::send_page(
            window,
            crate::window::Kind::List,
            timeout_dur,
            || {
                let req = ListObjectsV2Request {
                    prefix: req_prefix,
                    start_after: if token_ref.is_none() {
                        start_after_opt
                    } else {
                        None
                    },
                    continuation_token: token_ref,
                    delimiter: delimiter_opt,
                    max_keys: ctx.max_keys,
                    summary_only: ctx.summary_only,
                    want_trace_headers: ctx.trace_writer.is_some(),
                };
                async move { ctx.s3_client.list_objects_v2(&req).await }
            },
            page_outcome,
            Result::is_ok,
            page_rank,
        )
        .await;
        let traced = TracedRequest {
            prefix: req_prefix,
            start_after,
            continuation_token: page_token.as_deref(),
            retry_attempt,
            latency_ms: sent.latency.as_millis() as u64,
            hedged: sent.hedged,
        };
        record_discarded(ctx, sent.discarded, &next_start, traced);
        let res = sent.answer;

        match res {
            None => {
                debug!("flat_list timeout at next_start: {}", next_start);
                ctx.g_state.inc_task_next_stream_timeout();

                write_trace(
                    ctx,
                    traced.failure(
                        ctx,
                        0,
                        Some("StreamTimeout".into()),
                        Some("ListObjectsV2 stream timeout".into()),
                        true,
                    ),
                );

                return Err(FlatRuntimeError::new(
                    ErrorKind::StreamTimeout,
                    "ListObjectsV2 stream timeout".into(),
                    next_start,
                ));
            }
            Some(Err(s3_err)) => {
                return handle_sdk_error(s3_err, &next_start, ctx, traced);
            }
            Some(Ok(response)) => {
                ctx.g_state.mark_answered();
                ctx.window.mark_answered();
                let page = response.page;
                let is_truncated = page.is_truncated;
                let is_truncated_reported = page.is_truncated_reported;
                let next_token = page.next_continuation_token;
                let key_count_opt = page.key_count;
                let cp_count = page.common_prefixes.len() as i32;
                common_prefixes_count =
                    common_prefixes_count.saturating_add(page.common_prefixes.len());

                write_trace(
                    ctx,
                    traced.event(ctx, response.status).map(|mut event| {
                        event.is_truncated = is_truncated;
                        event.next_continuation_token = next_token.clone();
                        event.next_continuation_token_present = Some(next_token.is_some());
                        event.key_count = key_count_opt;
                        event.contents_count = Some(page.objects.len() as i32);
                        event.common_prefixes_count = Some(cp_count);
                        event.first_key = page.objects.first_key().map(str::to_string);
                        event.last_key = page.objects.last_key().map(str::to_string);
                        event.request_id = response.request_id;
                        event
                    }),
                );

                let shaping = control.shaping();
                let (until, end_exclusive) = control.current_end_spec();
                let batch = page.objects;
                let prefixes = page.common_prefixes;
                let shaped = shape_page(
                    batch,
                    prefixes,
                    &mut next_start,
                    start_after,
                    until.as_deref(),
                    end_exclusive,
                    emit_common_prefixes,
                )
                .map_err(|violation| {
                    FlatRuntimeError::new(
                        ErrorKind::InconsistentListing,
                        format!(
                            "ListObjectsV2 returned keys out of order ({}); the endpoint \
                             breaks the S3 listing contract",
                            violation
                        ),
                        next_start.clone(),
                    )
                })?;
                let batch = shaped.batch;
                is_ended = shaped.ended;
                object_count = object_count.saturating_add(shaped.objects);
                control.record_page(&next_start);
                control.record_sample(&batch);
                drop(shaping);

                // Send batch to data_map via bounded channel.
                if !batch.is_empty() {
                    let mut batch = batch;
                    batch.segment_id = segment_index as u32;
                    if let Err(e) = send_batch(ctx, control, batch).await {
                        if !ctx.is_quit() {
                            error!("Failed to send data to data_map channel: {}", e);
                        }
                        return Err(FlatRuntimeError::new(
                            ErrorKind::ClientGeneric,
                            format!("Data map channel closed: {}", e),
                            next_start,
                        ));
                    }
                }
                if !next_start.is_empty() {
                    control.record_sent(&next_start);
                }

                page_count = page_count.saturating_add(1);

                if is_ended {
                    break;
                }

                // Next page, or the end of the listing.  A fresh, non-empty
                // token continues the chain unless the page said
                // IsTruncated=false (an endpoint that hands out a token on
                // every final page would otherwise page forever).  Without
                // one the listing ends — unless
                // the endpoint said there is more: IsTruncated=true with no
                // usable token, or the token it was just sent handed back
                // (not explicitly IsTruncated=false), is a truncated page that
                // cannot be followed.  That must not pass for completion: fail
                // the attempt at the last key seen, so the retry loop resumes
                // with start-after — refunding the budget while it advances,
                // failing the run if the endpoint is stuck.
                let next_token = next_token.filter(|token| !token.is_empty());
                if next_start != cycle_start {
                    cycle_start.clone_from(&next_start);
                    cycle_tokens.clear();
                }
                if let Some(token) = &page_token {
                    cycle_tokens.insert(token.clone());
                }
                let repeated = next_token
                    .as_ref()
                    .is_some_and(|token| cycle_tokens.contains(token));
                if !repeated && next_token.is_some() && is_truncated_reported != Some(false) {
                    page_token = next_token;
                    continue;
                }
                let unfollowable = if repeated {
                    is_truncated_reported != Some(false)
                } else {
                    is_truncated_reported == Some(true)
                };
                if unfollowable {
                    let reason = if repeated {
                        "handed back a continuation token it had already sent without \
                         listing anything since"
                    } else {
                        "reported IsTruncated=true without a NextContinuationToken"
                    };
                    warn!(
                        "Segment {}: ListObjectsV2 {}; resuming after '{}' with start-after",
                        segment_index, reason, next_start
                    );
                    return Err(FlatRuntimeError::new(
                        ErrorKind::PaginationBroken,
                        format!("truncated ListObjectsV2 page: endpoint {}", reason),
                        next_start,
                    ));
                }

                // Pagination complete — emit final trace event (the record
                // the paginator's end of stream used to produce).
                write_trace(
                    ctx,
                    TracedRequest {
                        latency_ms: 0,
                        hedged: false,
                        ..traced
                    }
                    .event(ctx, 200)
                    .map(|mut event| {
                        event.key_count = Some(0);
                        event.contents_count = Some(0);
                        event.common_prefixes_count = Some(0);
                        event
                    }),
                );
                break;
            }
        }
    }

    let ended_by = if is_ended { "boundary" } else { "pagination" };
    let final_end = control.current_end();
    emit_segment_summary(
        ctx,
        segment_index,
        req_prefix,
        start_after,
        final_end.as_deref(),
        retry_attempt,
        page_count,
        object_count,
        common_prefixes_count,
        segment_start.elapsed().as_millis() as u64,
        ended_by,
    );

    debug!(
        "Segment complete: start={}, end={:?}, pages={}",
        start_after, final_end, page_count
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn emit_segment_summary(
    ctx: &S3TaskContext,
    segment_index: usize,
    prefix: &str,
    start_after: &str,
    until: Option<&str>,
    retry_attempt: u32,
    page_count: u32,
    object_count: usize,
    common_prefixes_count: usize,
    elapsed_ms: u64,
    ended_by: &str,
) {
    let writer = match &ctx.trace_writer {
        Some(w) => w,
        None => return,
    };

    let mut event = S3CompatEvent::new(
        if ctx.versions {
            "ListObjectVersionsSegmentSummary"
        } else {
            "ListObjectsV2SegmentSummary"
        },
        &ctx.endpoint_url,
        &ctx.s3_bucket_name,
        prefix,
    );
    event.region = ctx.region.clone();
    event.addressing_style = ctx.addressing_style.clone();
    event.start_after = if start_after.is_empty() {
        None
    } else {
        Some(start_after.to_string())
    };
    event.end_before = until.map(str::to_string);
    event.delimiter = ctx.delimiter.clone();
    event.max_keys = ctx.max_keys;
    event.retry_attempt = retry_attempt;
    event.latency_ms = elapsed_ms;
    event.http_status = 200;
    event.segment_index = Some(segment_index);
    event.segment_pages = Some(page_count);
    event.segment_objects = Some(object_count);
    event.segment_common_prefixes = Some(common_prefixes_count);
    event.ended_by = Some(ended_by.to_string());

    writer.write_event(event);
}

/// Merge two key-ordered row lists into one key-ordered page.
fn merge_by_key(left: ObjectPage, right: ObjectPage) -> ObjectPage {
    let is_summary = left.is_summary() || right.is_summary();
    let mut merged = if is_summary {
        ObjectPage::with_summary_capacity(
            left.len() + right.len(),
            left.key_data().len() + right.key_data().len(),
        )
    } else {
        ObjectPage::with_capacity(
            left.len() + right.len(),
            left.key_data().len() + right.key_data().len(),
        )
    };
    let mut li = 0usize;
    let mut ri = 0usize;
    while li < left.len() && ri < right.len() {
        if left.key(li) <= right.key(ri) {
            merged.copy_row_from(&left, li);
            li += 1;
        } else {
            merged.copy_row_from(&right, ri);
            ri += 1;
        }
    }
    while li < left.len() {
        merged.copy_row_from(&left, li);
        li += 1;
    }
    while ri < right.len() {
        merged.copy_row_from(&right, ri);
        ri += 1;
    }
    #[cfg(debug_assertions)]
    merged.debug_assert_invariants();
    merged
}

/// What a page request's result tells the request window.
/// Hand a page's rows to the output channel. A segment that has to wait
/// for room (a diff segment ahead of the merge) is marked waiting meanwhile:
/// it sends no requests, so the reactor does not count it against the
/// concurrency it fans out to.
async fn send_batch(
    ctx: &S3TaskContext,
    control: &SegmentControl,
    batch: ObjectPage,
) -> Result<(), tokio::sync::mpsc::error::SendError<ObjectPage>> {
    let full = ctx.data_map_channel.capacity() == 0 && control.waits_on_channel();
    if full {
        control.set_waiting(true);
    }
    let sent = ctx.data_map_channel.send(batch).await;
    if full {
        control.set_waiting(false);
    }
    sent
}

/// How decisive a failed page is, when every request of a hedged page
/// failed: a setup error (credentials, permission, region) is the run's
/// answer over a transient one, which a retry may get past.
fn page_rank<T>(res: &Result<T, S3Error>) -> u8 {
    match res {
        Ok(_) => 0,
        Err(err) if err.is_setup_error() => 2,
        Err(_) => 1,
    }
}

/// The answers of a hedged page's other requests, which the endpoint served
/// and the page did not use: recorded like any failed page (throttle and
/// error counts, a `--trace` event marked hedged), but not acted on.
fn record_discarded<T>(
    ctx: &S3TaskContext,
    discarded: Vec<Result<T, S3Error>>,
    next_start: &str,
    traced: TracedRequest<'_>,
) {
    for err in discarded.into_iter().filter_map(Result::err) {
        let _ = handle_sdk_error(
            err,
            next_start,
            ctx,
            TracedRequest {
                hedged: true,
                ..traced
            },
        );
    }
}

fn page_outcome<T>(res: Option<&Result<T, S3Error>>, latency: Duration) -> crate::window::Outcome {
    use crate::window::Outcome;
    match res {
        None => Outcome::TimedOut,
        Some(Err(err)) => {
            if crate::error::is_throttle_response(err.code(), err.http_status()) {
                Outcome::Throttled
            } else if err.is_timeout() {
                Outcome::TimedOut
            } else {
                // Non-throttle errors (connect/transport/XML/5xx) must NOT
                // pollute latency EMA, open_auto, or AIMD growth.
                Outcome::Abandoned
            }
        }
        Some(Ok(_)) => Outcome::Answered(latency),
    }
}

// ── ListObjectVersions chain (`list --versions`) ───────────

/// Sort a page's versions and delete markers in place: by key ascending,
/// newest first within a key; on a timestamp tie the latest version (e.g. a
/// delete marker written in the same millisecond) goes first.
fn order_versions(page: &mut ObjectPage, raw_ms: &[i64]) {
    let n = page.len();
    if n <= 1 {
        return;
    }
    let already_ordered = (1..n).all(|i| {
        let prev = i - 1;
        page.key(prev)
            .cmp(page.key(i))
            .then(raw_ms[i].cmp(&raw_ms[prev]))
            .then(page.is_latest_at(i).cmp(&page.is_latest_at(prev)))
            != std::cmp::Ordering::Greater
    });
    if already_ordered {
        return;
    }
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_by(|&a, &b| {
        page.key(a)
            .cmp(page.key(b))
            .then(raw_ms[b].cmp(&raw_ms[a]))
            .then(page.is_latest_at(b).cmp(&page.is_latest_at(a)))
    });
    *page = page.reorder_by(&order);
}

/// One segment of a `--versions` listing: every version and delete marker
/// of the keys in `(start_after, end]`, newest version of a key first.
///
/// Pages follow `NextKeyMarker` / `NextVersionIdMarker`. A key's versions
/// can span pages, so the trailing key of a truncated page is held back
/// until the next page shows it ended: every batch sent ends on a key
/// boundary, and the resume cursor (the last key sent) never splits a key's
/// versions — a retry or `--resume` from it lists the next key whole.
///
/// The markers of a truncated page must move past the ones it was sent
/// (`markers_advance`): a page handing back its own markers, or earlier
/// ones, would otherwise be requested forever — re-holding (and growing)
/// the same versions each time. Such a page fails the attempt at the last
/// key sent, as `flat_list` does with a repeated token, so the retry budget
/// decides: refunded while the listing advances, exhausted if it is stuck.
/// Where a version listing stands, kept across the retries of a segment.
///
/// One key can hold more versions than a page, so a listing can spend many
/// pages inside it: the versions read so far wait in `held` (a key is sent
/// whole, never split across batches) and the markers point into the key.
/// A failed request leaves all of this consistent, so the retry resumes
/// from the markers; restarting at `next_start` instead re-read the key from
/// its first version, and a key with enough versions never finished under
/// intermittent errors. Memory stays O(versions of one key), as within one
/// attempt. Nothing here reaches a checkpoint: a resumed run re-lists the
/// held key from its start.
pub(super) struct VersionsCursor {
    /// The last key sent on.
    next_start: String,
    key_marker: String,
    version_marker: Option<String>,
    /// Versions of the key under the markers, not yet sent.
    held: ObjectPage,
    /// Version markers handed out for the key of `key_marker`.
    seen_versions: std::collections::HashSet<String>,
}

impl VersionsCursor {
    fn at(start_after: &str) -> Self {
        Self {
            next_start: start_after.to_string(),
            key_marker: start_after.to_string(),
            version_marker: None,
            held: ObjectPage::new(),
            seen_versions: std::collections::HashSet::new(),
        }
    }

    /// The request position: markers only move forward.
    fn position(&self) -> (String, Option<String>) {
        (self.key_marker.clone(), self.version_marker.clone())
    }
}

async fn versions_list(
    ctx: &S3TaskContext,
    segment_index: usize,
    prefix: &str,
    start_after: &str,
    cursor: &mut VersionsCursor,
    control: &SegmentControl,
    retry_attempt: u32,
) -> Result<(), FlatRuntimeError> {
    let req_prefix = control.scoped_prefix().unwrap_or(prefix);
    let VersionsCursor {
        next_start,
        key_marker,
        version_marker,
        held,
        seen_versions,
    } = cursor;
    let (mut page_count, mut row_count) = (0u32, 0usize);
    let segment_start = Instant::now();
    loop {
        let window = &ctx.window;
        let timeout_dur = window.timeout(Duration::from_secs(ctx.operation_timeout_secs));
        let key_marker_opt = (!key_marker.is_empty()).then_some(key_marker.as_str());
        let version_marker_opt = version_marker.as_deref();
        let sent = crate::hedge::send_page(
            window,
            crate::window::Kind::List,
            timeout_dur,
            || {
                let req = ListVersionsRequest {
                    prefix: req_prefix,
                    key_marker: key_marker_opt,
                    version_id_marker: version_marker_opt,
                    delimiter: None,
                    max_keys: ctx.max_keys,
                    want_trace_headers: ctx.trace_writer.is_some(),
                };
                async move { ctx.s3_client.list_object_versions(&req).await }
            },
            page_outcome,
            Result::is_ok,
            page_rank,
        )
        .await;
        let traced = TracedRequest {
            prefix: req_prefix,
            start_after,
            continuation_token: version_marker.as_deref(),
            retry_attempt,
            latency_ms: sent.latency.as_millis() as u64,
            hedged: sent.hedged,
        };
        record_discarded(ctx, sent.discarded, next_start, traced);
        let response = match sent.answer {
            None => {
                ctx.g_state.inc_task_next_stream_timeout();
                write_trace(
                    ctx,
                    traced.failure(
                        ctx,
                        0,
                        Some("StreamTimeout".into()),
                        Some("ListObjectVersions stream timeout".into()),
                        true,
                    ),
                );
                return Err(FlatRuntimeError::new(
                    ErrorKind::StreamTimeout,
                    "ListObjectVersions stream timeout".into(),
                    next_start.clone(),
                ));
            }
            Some(Err(s3_err)) => {
                return handle_sdk_error(s3_err, next_start, ctx, traced);
            }
            Some(Ok(resp)) => {
                ctx.g_state.mark_answered();
                ctx.window.mark_answered();
                resp
            }
        };
        let mut page = response.page;
        let truncated = page.is_truncated;
        let next_key_marker = page.next_key_marker.take();
        let next_version_id_marker = page.next_version_id_marker.take();

        let mut rows = page.versions;
        let mut raw_ms = page.versions_raw_ms;
        if !page.markers.is_empty() {
            rows.append(&mut page.markers);
            raw_ms.extend_from_slice(&page.markers_raw_ms);
        }
        order_versions(&mut rows, &raw_ms);
        write_trace(
            ctx,
            traced.event(ctx, response.status).map(|mut event| {
                event.is_truncated = truncated;
                event.next_continuation_token = next_version_id_marker.clone();
                event.next_continuation_token_present = Some(next_version_id_marker.is_some());
                event.contents_count = Some(rows.len() as i32);
                event.first_key = rows.first_key().map(str::to_string);
                event.last_key = rows.last_key().map(str::to_string);
                event.request_id = response.request_id;
                event
            }),
        );

        // Keys never go backwards, and a fresh key marker means keys after it.
        let floor = held.last_key().unwrap_or(next_start.as_str());
        let fresh = version_marker.is_none() && held.is_empty();
        if let Some(first) = rows.first_key()
            && (first < floor || (fresh && first == floor && !floor.is_empty()))
        {
            return Err(FlatRuntimeError::new(
                ErrorKind::InconsistentListing,
                format!(
                    "ListObjectVersions returned keys out of order ('{}' after '{}')",
                    first, floor
                ),
                next_start.clone(),
            ));
        }

        let mut batch = std::mem::take(held);
        batch.append(&mut rows);
        // See `flat_list`: end, trim and cursor under `shaping`.
        let shaping = control.shaping();
        let (until, end_exclusive) = control.current_end_spec();
        let mut ended = false;
        if let Some(end) = until.as_deref() {
            let cut = page_cut_at(&batch, end, end_exclusive);
            if cut < batch.len() {
                batch.truncate(cut);
                ended = true;
            }
        }
        if truncated
            && !ended
            && let Some(last) = batch.last_key()
        {
            let last = last.to_string();
            let split_at = (0..batch.len())
                .rposition(|i| batch.key(i) != last)
                .map_or(0, |i| i + 1);
            *held = batch.split_off(split_at);
        }
        // Splits may cut only past every key seen, held ones included.
        let seen = held
            .last_key()
            .or_else(|| batch.last_key())
            .map_or_else(|| next_start.clone(), str::to_string);
        if let Some(key) = batch.last_key() {
            *next_start = key.to_string();
        }
        control.record_page(&seen);
        control.record_sample(&batch);
        drop(shaping);
        row_count = row_count.saturating_add(batch.len());
        if !batch.is_empty() {
            let mut batch = batch;
            batch.segment_id = segment_index as u32;
            if let Err(e) = send_batch(ctx, control, batch).await {
                return Err(FlatRuntimeError::new(
                    ErrorKind::ClientGeneric,
                    format!("Data map channel closed: {}", e),
                    next_start.clone(),
                ));
            }
        }
        if !next_start.is_empty() {
            control.record_sent(next_start);
        }
        page_count = page_count.saturating_add(1);
        if ended || !truncated {
            let final_end = control.current_end();
            emit_segment_summary(
                ctx,
                segment_index,
                req_prefix,
                start_after,
                final_end.as_deref(),
                retry_attempt,
                page_count,
                row_count,
                0,
                segment_start.elapsed().as_millis() as u64,
                if ended { "boundary" } else { "pagination" },
            );
            return Ok(());
        }
        let next_key = next_key_marker.unwrap_or_default();
        let next_version = next_version_id_marker;
        // Version ids have no order: within one key, a marker handed out
        // twice is a cycle (two markers alternating would pass the
        // pairwise check forever).
        if next_key != *key_marker {
            seen_versions.clear();
        }
        let cycled = next_version
            .as_ref()
            .is_some_and(|v| !seen_versions.insert(v.clone()));
        let advance = markers_advance(
            key_marker,
            version_marker.as_deref(),
            &next_key,
            next_version.as_deref(),
        )
        .and(if cycled {
            Err("handed out a version marker of this key again")
        } else {
            Ok(())
        });
        if let Err(reason) = advance {
            warn!(
                "Segment {}: ListObjectVersions {}; resuming after '{}'",
                segment_index, reason, next_start
            );
            // This page's rows are sent and its held key re-read from its
            // start: replaying the old markers would send them twice.
            let restart = next_start.clone();
            *cursor = VersionsCursor::at(&restart);
            return Err(FlatRuntimeError::new(
                ErrorKind::PaginationBroken,
                format!("truncated ListObjectVersions page: endpoint {}", reason),
                restart,
            ));
        }
        *key_marker = next_key;
        *version_marker = next_version;
    }
}

/// Whether the markers of a truncated ListObjectVersions page move past
/// the ones its request sent: past the key a bare key marker names (its
/// versions are all behind it), or, after a version marker, past that
/// version within the same key or to a later key. The reason otherwise.
fn markers_advance(
    sent_key: &str,
    sent_version: Option<&str>,
    next_key: &str,
    next_version: Option<&str>,
) -> Result<(), &'static str> {
    if next_key.is_empty() {
        return Err("reported IsTruncated=true without a NextKeyMarker");
    }
    let advanced = match sent_version {
        _ if next_key > sent_key => true,
        Some(sent) => next_key == sent_key && next_version.is_some_and(|v| v != sent),
        None => false,
    };
    if advanced {
        Ok(())
    } else if next_key == sent_key && next_version == sent_version {
        Err("repeated the markers it was sent")
    } else {
        Err("moved its markers backwards")
    }
}

/// What one page contributes to its segment.
#[derive(Debug)]
struct ShapedPage {
    /// The rows to send: objects (and, for a `--delimiter` list, folder
    /// rows) in key order, cut at the segment's end.
    batch: ObjectPage,
    /// The page reached past the segment's end: the segment is complete.
    ended: bool,
    /// Objects among the rows (folder rows excluded).
    objects: usize,
}

/// First row index outside the segment's upper boundary (O(log N), zero alloc):
/// strictly greater than `end` when `end_exclusive == false` (standard
/// `(start, end]` range), or `>= end` when `end_exclusive == true` (preceding
/// an exact leaf-prefix child that starts inclusively at `end`).
#[inline]
fn page_cut_at(batch: &ObjectPage, end: &str, end_exclusive: bool) -> usize {
    let (mut lo, mut hi) = (0usize, batch.len());
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let keep = if end_exclusive {
            batch.key(mid) < end
        } else {
            batch.key(mid) <= end
        };
        if keep {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

/// Shape one page of a segment — no I/O, so every rule here is unit-tested
/// directly:
///
/// - keys must ascend, after `cursor` (the page's request position);
/// - segment ranges are `(start_after, until]` (or `(start_after, until)` when
///   `end_exclusive` is true): the first key past the boundary ends the segment;
/// - a `--delimiter` list emits each CommonPrefix as a folder row merged
///   into key order — except the one equal to `start_after`, which a chain
///   restarted at a CommonPrefix gets back and already emitted;
/// - `cursor` advances to the last row, and over trailing CommonPrefixes
///   (a page can hold only prefixes; a retry must not re-list them).
fn shape_page(
    mut batch: ObjectPage,
    prefixes: Vec<String>,
    cursor: &mut String,
    start_after: &str,
    until: Option<&str>,
    end_exclusive: bool,
    emit_common_prefixes: bool,
) -> Result<ShapedPage, String> {
    if let Some(violation) = order_violation(&batch, cursor) {
        return Err(violation);
    }
    batch.page_hints |= crate::core::PAGE_HINT_SORTED;
    let mut ended = false;
    if let Some(end) = until {
        let cut = page_cut_at(&batch, end, end_exclusive);
        if cut < batch.len() {
            debug!("Segment boundary reached at key: {}", batch.key(cut));
            batch.truncate(cut);
            ended = true;
        } else if !end_exclusive && !emit_common_prefixes && batch.last_key() == Some(end) {
            // Inclusive upper bound reached cleanly on the page's final key:
            // no subsequent key can fall within `(start_after, end]`.
            ended = true;
        }
    }
    let objects = batch.len();
    let last_prefix = prefixes.last().cloned();
    if emit_common_prefixes {
        let mut folders = if batch.is_summary() {
            ObjectPage::with_summary_capacity(prefixes.len(), prefixes.len() * 16)
        } else {
            ObjectPage::with_capacity(prefixes.len(), prefixes.len() * 16)
        };
        for cp in prefixes {
            let within = until.is_none_or(|end| {
                if end_exclusive {
                    cp.as_str() < end
                } else {
                    cp.as_str() <= end
                }
            });
            if cp.as_str() != start_after && within {
                folders.push_common_prefix(&cp);
            }
        }
        if !folders.is_empty() {
            batch = merge_by_key(std::mem::take(&mut batch), folders);
        }
    }
    if let Some(key) = batch.last_key() {
        cursor.clear();
        cursor.push_str(key);
    }
    // Safe: a prefix sorts before every key it covers, and its keys are
    // rolled up into it (never emitted), so nothing is skipped.
    if !ended
        && let Some(cp) = last_prefix
        && cp.as_str() > cursor.as_str()
    {
        *cursor = cp;
    }
    Ok(ShapedPage {
        batch,
        ended,
        objects,
    })
}

/// The first ordering violation of a page: a key not after the cursor the
/// page was requested from, or not after its predecessor.
fn order_violation(batch: &ObjectPage, cursor: &str) -> Option<String> {
    if batch.is_empty() {
        return None;
    }
    if batch.page_hints & crate::core::PAGE_HINT_SORTED != 0 {
        let first = batch.key(0);
        return (first <= cursor).then(|| format!("'{}' after '{}'", first, cursor));
    }
    let mut prev = cursor;
    for i in 0..batch.len() {
        let key = batch.key(i);
        if key <= prev {
            return Some(format!("'{}' after '{}'", key, prev));
        }
        prev = key;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{ObjectKey, ObjectProps};
    use crate::s3::url_decode_key;

    fn rows(keys: &[&str]) -> ObjectPage {
        keys.iter()
            .map(|k| (ObjectKey::from(*k), ObjectProps::default()))
            .collect()
    }

    #[test]
    fn version_markers_must_advance_past_the_ones_sent() {
        // A bare key marker: the next page starts at a later key.
        assert!(markers_advance("", None, "a", Some("a-2")).is_ok());
        assert!(markers_advance("a", None, "b", Some("b-1")).is_ok());
        // After a version marker: a later version of the same key, or a
        // later key.
        assert!(markers_advance("a", Some("a-2"), "a", Some("a-1")).is_ok());
        assert!(markers_advance("a", Some("a-2"), "b", None).is_ok());
        // Handed back unchanged: requested forever otherwise.
        assert_eq!(
            markers_advance("a", Some("a-2"), "a", Some("a-2")),
            Err("repeated the markers it was sent")
        );
        assert_eq!(
            markers_advance("a", None, "a", None),
            Err("repeated the markers it was sent")
        );
        // Backwards, or the key a bare marker already passed.
        assert_eq!(
            markers_advance("b", Some("b-1"), "a", Some("a-1")),
            Err("moved its markers backwards")
        );
        assert!(markers_advance("a", None, "a", Some("a-1")).is_err());
        assert!(markers_advance("a", Some("a-2"), "a", None).is_err());
        assert_eq!(
            markers_advance("a", Some("a-2"), "", None),
            Err("reported IsTruncated=true without a NextKeyMarker")
        );
    }

    #[test]
    fn versions_order_newest_first_and_latest_wins_a_tie() {
        let mut page = ObjectPage::new();
        let mut raw_ms = Vec::new();
        let mut add = |key: &str, id: &str, ms: i64, latest: bool, marker: bool| {
            let mut props = ObjectProps::default();
            props.set_version(Some(id.to_string()), latest, marker);
            page.push(key, props);
            raw_ms.push(ms);
        };
        // As parsed: every version first, then every delete marker.
        add("a", "a-old", 100, false, false);
        add("b", "b-1", 50, false, false);
        add("a", "a-new", 200, false, false);
        add("a", "a-dm", 200, true, true);
        order_versions(&mut page, &raw_ms);
        let ids: Vec<_> = (0..page.len())
            .map(|i| page.version_id_at(i).unwrap())
            .collect();
        assert_eq!(ids, ["a-dm", "a-new", "a-old", "b-1"]);
    }

    fn keys(page: &ShapedPage) -> Vec<&str> {
        page.batch.iter().map(|(k, _)| k).collect()
    }

    #[test]
    fn shape_page_cuts_after_the_segment_end_inclusively() {
        let mut cursor = String::new();
        let page = shape_page(
            rows(&["a", "b", "c"]),
            vec![],
            &mut cursor,
            "",
            Some("b"),
            false,
            false,
        )
        .unwrap();
        assert_eq!(
            keys(&page),
            ["a", "b"],
            "a key equal to the end belongs here"
        );
        assert!(page.ended);
        assert_eq!(cursor, "b");
    }

    #[test]
    fn shape_page_cuts_exclusively_before_exact_leaf_prefix() {
        let mut cursor = String::new();
        let page = shape_page(
            rows(&["p000/", "p000/a", "p001/", "p001/a"]),
            vec![],
            &mut cursor,
            "",
            Some("p001/"),
            true,
            false,
        )
        .unwrap();
        assert_eq!(
            keys(&page),
            ["p000/", "p000/a"],
            "0-byte marker equal to exclusive end belongs to the next scoped leaf child"
        );
        assert!(page.ended);
        assert_eq!(cursor, "p000/a");
    }

    #[test]
    fn shape_page_rejects_keys_not_after_the_cursor() {
        let mut cursor = "b".to_string();
        assert!(
            shape_page(
                rows(&["b", "c"]),
                vec![],
                &mut cursor,
                "",
                None,
                false,
                false
            )
            .is_err()
        );
        assert_eq!(cursor, "b", "a rejected page does not move the cursor");
    }

    #[test]
    fn shape_page_merges_folders_and_skips_the_restart_prefix() {
        let mut cursor = "a/".to_string();
        let page = shape_page(
            rows(&["b.txt"]),
            vec!["a/".into(), "c/".into()],
            &mut cursor,
            "a/",
            None,
            false,
            true,
        )
        .unwrap();
        assert_eq!(keys(&page), ["b.txt", "c/"]);
        assert_eq!(page.objects, 1);
        assert_eq!(cursor, "c/");
    }

    #[test]
    fn shape_page_advances_over_a_page_of_only_prefixes() {
        let mut cursor = String::new();
        let page = shape_page(
            ObjectPage::new(),
            vec!["x/".into(), "y/".into()],
            &mut cursor,
            "",
            None,
            false,
            false,
        )
        .unwrap();
        assert!(
            page.batch.is_empty(),
            "diff and recursive lists emit no folder rows"
        );
        assert_eq!(cursor, "y/");
    }

    #[test]
    fn url_decode_key_follows_form_encoding() {
        assert_eq!(url_decode_key("plain/key.txt"), None);
        assert_eq!(url_decode_key("a+b").as_deref(), Some("a b"));
        assert_eq!(url_decode_key("a%2Bb").as_deref(), Some("a+b"));
        assert_eq!(url_decode_key("ctl%01x").as_deref(), Some("ctl\u{1}x"));
        assert_eq!(url_decode_key("%E4%B8%AD").as_deref(), Some("中"));
        assert_eq!(url_decode_key("100%").as_deref(), Some("100%"));
        assert_eq!(url_decode_key("%zz%4").as_deref(), Some("%zz%4"));
        assert_eq!(url_decode_key("%FF"), None, "not UTF-8: kept as sent");
    }

    #[test]
    fn order_violation_checks_cursor_and_succession() {
        assert_eq!(order_violation(&rows(&["b", "c"]), "a"), None);
        assert_eq!(order_violation(&rows(&["a"]), ""), None);
        assert!(
            order_violation(&rows(&["a"]), "a").is_some(),
            "repeat of the cursor"
        );
        assert!(order_violation(&rows(&["c", "b"]), "a").is_some());
        assert!(order_violation(&rows(&["b", "b"]), "a").is_some());
    }

    #[test]
    fn test_retry_backoff_grows_then_caps() {
        // Deterministic ceiling doubles then caps at RETRY_BACKOFF_CAP.
        assert_eq!(
            retry_backoff_cap(1, 0),
            Duration::ZERO,
            "no pause before the first attempt"
        );
        assert_eq!(retry_backoff_cap(1, 1), Duration::from_secs(2));
        assert_eq!(retry_backoff_cap(1, 2), Duration::from_secs(4));
        assert_eq!(retry_backoff_cap(1, 3), Duration::from_secs(8));
        assert_eq!(retry_backoff_cap(1, 20), RETRY_BACKOFF_CAP);
        assert!(retry_backoff_cap(60, 4) <= RETRY_BACKOFF_CAP);

        // Equal-jitter backoff stays strictly within [cap/2, cap] and spreads values.
        assert_eq!(retry_backoff(1, 0), Duration::ZERO);
        let mut seen = std::collections::HashSet::new();
        for _ in 0..32 {
            let d = retry_backoff(1, 2);
            assert!(
                d >= Duration::from_secs(2) && d <= Duration::from_secs(4),
                "out of equal-jitter bounds: {d:?}"
            );
            seen.insert(d);
        }
        assert!(seen.len() > 1, "backoff should jitter across calls");
        assert!(retry_backoff(60, 4) <= RETRY_BACKOFF_CAP);
    }

    #[test]
    fn test_retry_backoff_honours_a_zero_seed() {
        // `initial_backoff_secs = 0` is how the test config asks for no pause;
        // it must stay exactly that rather than becoming a one-second floor.
        for attempt in 0..6 {
            assert_eq!(retry_backoff(0, attempt), Duration::ZERO);
        }
    }
}
