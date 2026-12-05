//! One segment's ListObjectsV2 continuation chain, run to completion with
//! retry.

use super::sdk_error::{TracedRequest, handle_sdk_error, write_trace};
use super::split::{SegmentControl, SplitSender};
use crate::core;
use crate::core::{ObjectKey, ObjectProps, S3TaskContext};
use crate::error::*;
use crate::list_page::{
    FastContentsInterceptor, ParsedPageSlot, ParsedVersionsSlot, url_decode_key,
};
use crate::trace::S3CompatEvent;
use log::{debug, error, info, warn};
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
    split_tx: Option<&SplitSender>,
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
                split_tx,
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
                split_tx,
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
                // Paging through the versions of one key also advances: the
                // cursor's markers only move forward, and the retry resumes
                // from them rather than from the start of the key.
                let advanced = err.next_start() != start_after
                    || position.is_some_and(|p| p != versions.position());
                let next_retry_attempt = if advanced {
                    0
                } else {
                    retry_attempt.saturating_add(1)
                };
                if err.continue_on_error() && next_retry_attempt < ctx.max_attempts {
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
                ctx.g_state.record_fatal_error(
                    err.errno(),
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
pub(crate) fn retry_backoff(initial_backoff_secs: u64, attempt: u32) -> Duration {
    if attempt == 0 || initial_backoff_secs == 0 {
        return Duration::ZERO;
    }
    let factor = 1u64 << attempt.min(RETRY_BACKOFF_MAX_SHIFT);
    Duration::from_secs(initial_backoff_secs.saturating_mul(factor)).min(RETRY_BACKOFF_CAP)
}

/// Pause before retrying a throttled page: 100 ms, doubling, never longer
/// than the plain retry schedule. The request window has already shrunk the
/// run's request rate (`crate::window`); this only spaces the segment's own
/// retries, and the two-second first step of the plain schedule left
/// throttled segments idle long after the endpoint had room again.
pub(crate) fn throttle_backoff(initial_backoff_secs: u64, attempt: u32) -> Duration {
    if attempt == 0 || initial_backoff_secs == 0 {
        return Duration::ZERO;
    }
    let factor = 1u64 << (attempt - 1).min(RETRY_BACKOFF_MAX_SHIFT);
    Duration::from_millis(100u64.saturating_mul(factor))
        .min(retry_backoff(initial_backoff_secs, attempt))
}

// ── Single ListObjectsV2 continuation chain ────────────────

async fn flat_list(
    ctx: &S3TaskContext,
    segment_index: usize,
    prefix: &str,
    start_after: &str,
    control: &SegmentControl,
    split_tx: Option<&SplitSender>,
    retry_attempt: u32,
) -> Result<(), FlatRuntimeError> {
    // `encoding-type=url`: keys come back percent-encoded, so a key holding
    // a character XML 1.0 cannot carry (U+0001..U+001F) still lists instead
    // of failing every page that contains it. Keys are decoded below
    // (`decode_url_keys`); an endpoint that ignores the parameter answers
    // without `<EncodingType>` and is read as-is.
    let mut request = ctx
        .s3_client
        .list_objects_v2()
        .bucket(&ctx.s3_bucket_name)
        .prefix(prefix)
        .encoding_type(aws_sdk_s3::types::EncodingType::Url);

    // Only set start_after when non-empty.
    if !start_after.is_empty() {
        request = request.start_after(start_after);
    }
    if let Some(delim) = ctx
        .delimiter
        .as_deref()
        .filter(|delimiter| !delimiter.is_empty())
    {
        request = request.delimiter(delim);
    }
    if let Some(mk) = ctx.max_keys {
        request = request.max_keys(mk);
    }

    debug!(
        "S3 request: bucket={}, prefix={}, start_after={}",
        ctx.s3_bucket_name, prefix, start_after
    );

    // Pages are requested one at a time rather than through the SDK
    // paginator, for two reasons.  The paginator ends the stream — which read
    // here as "segment complete" — whenever a page carries no
    // NextContinuationToken or repeats the one it was sent, even when the page
    // says IsTruncated=true; a non-compliant endpoint then ended the run with
    // exit 0 and silently short output.  And each request carries its own
    // `FastContentsInterceptor`, which parses the page's `<Contents>` directly
    // (see `list_page`) instead of through the SDK's per-object deserializer.
    // Later pages keep `start_after` alongside the token, as the paginator did.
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
        // A diff segment takes a page of its side's budget first (see
        // `segment_order`), waiting meanwhile like a segment whose buffer
        // is full.
        let page = match &ctx.diff_order {
            Some(order) => Some(
                order
                    .acquire(segment_index, &next_start, |w| control.set_waiting(w))
                    .await,
            ),
            None => None,
        };
        // One slot of the run's request window per request (see `window`);
        // a slow page is sent once more (`hedge`), with its own slot.
        let timeout_dur = window.timeout(Duration::from_secs(ctx.operation_timeout_secs));
        let mut page_request = request.clone();
        if let Some(token) = page_token.as_deref() {
            page_request = page_request.continuation_token(token);
        }
        let sent = crate::hedge::send_page(
            window,
            crate::window::Kind::List,
            timeout_dur,
            || {
                let slot = ParsedPageSlot::default();
                let send = page_request
                    .clone()
                    .customize()
                    .interceptor(FastContentsInterceptor::new(slot.clone()))
                    .send();
                async move { (send.await, slot) }
            },
            page_outcome,
            Result::is_ok,
            page_rank,
        )
        .await;
        let traced = TracedRequest {
            prefix,
            start_after,
            continuation_token: page_token.as_deref(),
            retry_attempt,
            latency_ms: sent.latency.as_millis() as u64,
            hedged: sent.hedged,
        };
        record_discarded(ctx, sent.discarded, &next_start, traced);
        let (res, parsed_slot) = match sent.answer {
            Some((res, slot)) => (Some(res), slot),
            None => (None, ParsedPageSlot::default()),
        };

        match res {
            None => {
                debug!("flat_list timeout at next_start: {}", next_start);
                ctx.g_state.inc_task_next_stream_timeout();

                // Emit trace event for timeout.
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
                    ERROR_S3_NEXT_STREAM_TIMEOUT,
                    "ListObjectsV2 stream timeout".into(),
                    next_start,
                ));
            }
            Some(Err(sdk_err)) => {
                return handle_sdk_error(sdk_err, &next_start, ctx, traced);
            }
            Some(Ok(response)) => {
                ctx.g_state.mark_answered();
                let mut objects = response;
                // Rows the fast path parsed; `None` means this page fell back
                // to the SDK's own `Contents`.
                let mut parsed = parsed_slot.take();
                let url_encoded =
                    objects.encoding_type() == Some(&aws_sdk_s3::types::EncodingType::Url);
                if url_encoded {
                    decode_page_keys(&mut objects, parsed.as_mut());
                }

                // Extract pagination metadata for trace.
                let is_truncated_reported = objects.is_truncated();
                let is_truncated = is_truncated_reported.unwrap_or(false);
                let next_token = objects.next_continuation_token().map(|t| t.to_string());
                let key_count_opt = objects.key_count();
                let cp_count = objects.common_prefixes().len() as i32;
                common_prefixes_count =
                    common_prefixes_count.saturating_add(objects.common_prefixes().len());

                // Emit trace event for this page.
                let emit_page = |contents_count: usize, first: Option<&str>, last: Option<&str>| {
                    write_trace(
                        ctx,
                        traced.event(ctx, 200).map(|mut event| {
                            event.is_truncated = is_truncated;
                            event.next_continuation_token = next_token.clone();
                            event.next_continuation_token_present = Some(next_token.is_some());
                            event.key_count = key_count_opt;
                            event.contents_count = Some(contents_count as i32);
                            event.common_prefixes_count = Some(cp_count);
                            event.first_key = first.map(str::to_string);
                            event.last_key = last.map(str::to_string);
                            event
                        }),
                    )
                };
                match &parsed {
                    Some(rows) => emit_page(
                        rows.len(),
                        rows.first().map(|(key, _)| key.as_str()),
                        rows.last().map(|(key, _)| key.as_str()),
                    ),
                    None => emit_page(
                        objects.contents().len(),
                        objects.contents().first().and_then(|o| o.key()),
                        objects.contents().last().and_then(|o| o.key()),
                    ),
                }

                // The segment boundary is re-read each page so a runtime
                // split (which shrinks end_before) takes effect immediately.
                // Reading it, trimming the page to it and advancing the
                // cursor happen under `shaping`, which a cut accepted from
                // outside the task waits for.
                let shaping = control.shaping();
                let until = control.current_end();

                // Either path moves each key's String into the batch; the
                // fast path's rows already are the batch.
                let batch: Vec<(ObjectKey, ObjectProps)> = match parsed {
                    Some(rows) => rows,
                    None => objects
                        .contents
                        .take()
                        .unwrap_or_default()
                        .into_iter()
                        .filter_map(|mut obj| {
                            let key = obj.key.take()?;
                            let props: ObjectProps = (&obj).into();
                            Some((ObjectKey::from(key), props))
                        })
                        .collect(),
                };

                let prefixes: Vec<String> = objects
                    .common_prefixes
                    .take()
                    .unwrap_or_default()
                    .into_iter()
                    .filter_map(|cp| cp.prefix)
                    .collect();
                let shaped = shape_page(
                    batch,
                    prefixes,
                    &mut next_start,
                    start_after,
                    until.as_deref(),
                    ctx.dir,
                    emit_common_prefixes,
                )
                .map_err(|violation| {
                    FlatRuntimeError::new(
                        ERROR_INCONSISTENT_LISTING,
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

                // A split proposal is decided here, at a page boundary,
                // against the authoritative cursor. A segment that already
                // crossed its boundary must not accept one: S3 order means
                // no keys remain in its range, so the child would be an
                // empty segment (a wasted request).
                if let (Some(tx), false) = (split_tx, is_ended || ctx.is_quit()) {
                    for mut child in control.try_accept_split() {
                        child.parent = segment_index;
                        info!(
                            "Segment {} accepted runtime split at '{}'",
                            segment_index, child.start
                        );
                        let _ = tx.send(child);
                    }
                }
                // A diff segment about to wait for the merge (its buffer
                // full) hands the rest of its range to a child and ends
                // here: the child lists on while this one waits.
                let mut handed_off = false;
                if let (Some(tx), false) = (split_tx, is_ended || ctx.is_quit())
                    && control.hands_off()
                    && !batch.is_empty()
                    && ctx.data_map_channel.capacity() == 0
                    && let Some(mut child) = control.hand_off_rest()
                {
                    child.parent = segment_index;
                    debug!(
                        "Segment {} waits for the merge; handed '{}' onwards to a child",
                        segment_index, child.start
                    );
                    handed_off = tx.send(child).is_ok();
                }
                drop(shaping);

                // Send batch to data_map via bounded channel. Its page of
                // the budget goes with it once it is in the channel (the
                // merge gives it back); a send that fails or is cancelled
                // gives the page back as the permit drops. (The budget is a
                // count: the merge may give it back before `sent` runs.)
                if !batch.is_empty() {
                    let delivered = send_batch(ctx, control, batch).await;
                    if delivered.is_ok()
                        && let Some(page) = page
                    {
                        page.sent();
                    }
                    if let Err(e) = delivered {
                        if !ctx.is_quit() {
                            error!("Failed to send data to data_map channel: {}", e);
                        }
                        return Err(FlatRuntimeError::new(
                            ERROR_S3_CLIENT_GENERIC,
                            format!("Data map channel closed: {}", e),
                            next_start,
                        ));
                    }
                }
                if !next_start.is_empty() {
                    control.record_sent(&next_start);
                }

                page_count = page_count.saturating_add(1);

                if is_ended || handed_off {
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
                        ERROR_S3_CLIENT_GENERIC,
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
        prefix,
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

/// Merge two key-ordered row lists into one key-ordered list.
fn merge_by_key(
    left: Vec<(ObjectKey, ObjectProps)>,
    right: Vec<(ObjectKey, ObjectProps)>,
) -> Vec<(ObjectKey, ObjectProps)> {
    let mut merged = Vec::with_capacity(left.len() + right.len());
    let mut left = left.into_iter().peekable();
    let mut right = right.into_iter().peekable();
    loop {
        let take_left = match (left.peek(), right.peek()) {
            (Some(l), Some(r)) => l.0.as_str() <= r.0.as_str(),
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => break,
        };
        let next = if take_left { left.next() } else { right.next() };
        merged.extend(next);
    }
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
    batch: Vec<(ObjectKey, ObjectProps)>,
) -> Result<(), tokio::sync::mpsc::error::SendError<Vec<(ObjectKey, ObjectProps)>>> {
    let full = ctx.data_map_channel.capacity() == 0;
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
fn page_rank<T, E>(res: &Result<T, aws_sdk_s3::error::SdkError<E>>) -> u8
where
    E: aws_sdk_s3::error::ProvideErrorMetadata,
{
    match res {
        Ok(_) => 0,
        Err(err) => {
            let code = aws_sdk_s3::error::ProvideErrorMetadata::code(err);
            let status = err.raw_response().map_or(0, |r| r.status().as_u16());
            match err {
                aws_sdk_s3::error::SdkError::ServiceError(_)
                    if is_setup_error(service_error_errno(code, status)) =>
                {
                    2
                }
                _ => 1,
            }
        }
    }
}

/// The answers of a hedged page's other requests, which the endpoint served
/// and the page did not use: recorded like any failed page (throttle and
/// error counts, a `--trace` event marked hedged), but not acted on.
fn record_discarded<T, E>(
    ctx: &S3TaskContext,
    discarded: Vec<Result<T, aws_sdk_s3::error::SdkError<E>>>,
    next_start: &str,
    traced: TracedRequest<'_>,
) where
    E: aws_sdk_s3::error::ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
{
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

fn page_outcome<T, E>(
    res: Option<&Result<T, aws_sdk_s3::error::SdkError<E>>>,
    latency: Duration,
) -> crate::window::Outcome
where
    E: aws_sdk_s3::error::ProvideErrorMetadata,
{
    use crate::window::Outcome;
    match res {
        None => Outcome::TimedOut,
        Some(Err(err)) => {
            let status = err.raw_response().map(|r| r.status().as_u16());
            let code = aws_sdk_s3::error::ProvideErrorMetadata::code(err);
            if crate::error::is_throttle_response(code, status) {
                Outcome::Throttled
            } else if matches!(err, aws_sdk_s3::error::SdkError::TimeoutError(_)) {
                Outcome::TimedOut
            } else {
                Outcome::Answered(latency)
            }
        }
        Some(Ok(_)) => Outcome::Answered(latency),
    }
}

// ── ListObjectVersions chain (`list --versions`) ───────────

/// Merge a page's versions and delete markers (two lists, each row with its
/// LastModified in ms): by key, newest first within a key; on a timestamp
/// tie the latest version (e.g. a delete marker written in the same
/// millisecond) goes first.
fn order_versions(rows: &mut [(ObjectKey, ObjectProps, i64)]) {
    rows.sort_by(|a, b| {
        a.0.as_str()
            .cmp(b.0.as_str())
            .then(b.2.cmp(&a.2))
            .then(b.1.is_latest().cmp(&a.1.is_latest()))
    });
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
    held: Vec<(ObjectKey, ObjectProps)>,
    /// Version markers handed out for the key of `key_marker`.
    seen_versions: std::collections::HashSet<String>,
}

impl VersionsCursor {
    fn at(start_after: &str) -> Self {
        Self {
            next_start: start_after.to_string(),
            key_marker: start_after.to_string(),
            version_marker: None,
            held: Vec::new(),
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
    split_tx: Option<&SplitSender>,
    retry_attempt: u32,
) -> Result<(), FlatRuntimeError> {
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
        let mut request = ctx
            .s3_client
            .list_object_versions()
            .bucket(&ctx.s3_bucket_name)
            .prefix(prefix)
            .encoding_type(aws_sdk_s3::types::EncodingType::Url);
        if !key_marker.is_empty() {
            request = request.key_marker(key_marker.as_str());
        }
        if let Some(v) = &version_marker {
            request = request.version_id_marker(v);
        }
        if let Some(mk) = ctx.max_keys {
            request = request.max_keys(mk);
        }
        let window = &ctx.window;
        let timeout_dur = window.timeout(Duration::from_secs(ctx.operation_timeout_secs));
        let sent = crate::hedge::send_page(
            window,
            crate::window::Kind::List,
            timeout_dur,
            || {
                // Each request parses its `<Version>` and `<DeleteMarker>`
                // elements itself (`list_page`), as pages do `<Contents>`.
                let slot = ParsedVersionsSlot::default();
                let send = request
                    .clone()
                    .customize()
                    .interceptor(FastContentsInterceptor::versions(slot.clone()))
                    .send();
                async move { (send.await, slot) }
            },
            page_outcome,
            Result::is_ok,
            page_rank,
        )
        .await;
        let traced = TracedRequest {
            prefix,
            start_after,
            continuation_token: version_marker.as_deref(),
            retry_attempt,
            latency_ms: sent.latency.as_millis() as u64,
            hedged: sent.hedged,
        };
        record_discarded(ctx, sent.discarded, next_start, traced);
        let (page, parsed) = match sent.answer {
            Some((res, slot)) => (Some(res), slot.take()),
            None => (None, None),
        };
        let page = match page {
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
                    ERROR_S3_NEXT_STREAM_TIMEOUT,
                    "ListObjectVersions stream timeout".into(),
                    next_start.clone(),
                ));
            }
            Some(Err(sdk_err)) => {
                return handle_sdk_error(sdk_err, next_start, ctx, traced);
            }
            Some(Ok(page)) => {
                ctx.g_state.mark_answered();
                page
            }
        };
        let url = page.encoding_type() == Some(&aws_sdk_s3::types::EncodingType::Url);
        let decode = |k: &str| crate::list_page::response_key(url, k);
        let truncated = page.is_truncated() == Some(true);

        let mut rows: Vec<(ObjectKey, ObjectProps, i64)> = Vec::new();
        if let Some(parsed) = parsed {
            // The same rows as below, read off the bytes: versions, then
            // delete markers.
            rows.reserve(parsed.versions.len() + parsed.markers.len());
            for (key, props, ms) in parsed.versions.into_iter().chain(parsed.markers) {
                rows.push((ObjectKey::from(decode(&key)), props, ms));
            }
        }
        for v in page.versions() {
            let Some(key) = v.key() else { continue };
            let mut props =
                ObjectProps::new_open(0, v.size().map_or(0, |s| s.max(0) as u64), [0; 16]);
            if let Some(etag) = v.e_tag() {
                props.set_etag(etag);
            }
            let ms = v
                .last_modified()
                .and_then(|t| t.to_millis().ok())
                .unwrap_or(0);
            props.set_last_modified_millis(core::epoch_millis_u64(ms));
            if let Some(class) = v.storage_class() {
                props.set_storage_class(class.as_str());
            }
            props.set_version(
                v.version_id().map(str::to_string),
                v.is_latest() == Some(true),
                false,
            );
            rows.push((ObjectKey::from(decode(key)), props, ms));
        }
        for m in page.delete_markers() {
            let Some(key) = m.key() else { continue };
            let mut props = ObjectProps::new_open(0, 0, [0; 16]);
            let ms = m
                .last_modified()
                .and_then(|t| t.to_millis().ok())
                .unwrap_or(0);
            props.set_last_modified_millis(core::epoch_millis_u64(ms));
            props.set_version(
                m.version_id().map(str::to_string),
                m.is_latest() == Some(true),
                true,
            );
            rows.push((ObjectKey::from(decode(key)), props, ms));
        }
        order_versions(&mut rows);
        let mut rows: Vec<(ObjectKey, ObjectProps)> =
            rows.into_iter().map(|(k, p, _)| (k, p)).collect();
        write_trace(
            ctx,
            traced.event(ctx, 200).map(|mut event| {
                event.is_truncated = truncated;
                event.next_continuation_token = page.next_version_id_marker().map(str::to_string);
                event.next_continuation_token_present =
                    Some(page.next_version_id_marker().is_some());
                event.contents_count = Some(rows.len() as i32);
                event.first_key = rows.first().map(|(k, _)| k.as_str().to_string());
                event.last_key = rows.last().map(|(k, _)| k.as_str().to_string());
                event
            }),
        );

        // Keys never go backwards, and a fresh key marker means keys after it.
        let floor = held.last().map_or(next_start.as_str(), |(k, _)| k.as_str());
        let fresh = version_marker.is_none() && held.is_empty();
        if let Some((first, _)) = rows.first()
            && (first.as_str() < floor || (fresh && first.as_str() == floor && !floor.is_empty()))
        {
            return Err(FlatRuntimeError::new(
                ERROR_INCONSISTENT_LISTING,
                format!(
                    "ListObjectVersions returned keys out of order ('{}' after '{}')",
                    first, floor
                ),
                next_start.clone(),
            ));
        }
        if rows.windows(2).any(|w| w[1].0.as_str() < w[0].0.as_str()) {
            return Err(FlatRuntimeError::new(
                ERROR_INCONSISTENT_LISTING,
                "ListObjectVersions returned keys out of order within a page".into(),
                next_start.clone(),
            ));
        }

        let mut batch = std::mem::take(held);
        batch.append(&mut rows);
        // See `flat_list`: end, trim and cursor under `shaping`.
        let shaping = control.shaping();
        let until = control.current_end();
        let mut ended = false;
        if let Some(end) = until.as_deref()
            && let Some(cut) = batch.iter().position(|(k, _)| end < k.as_str())
        {
            batch.truncate(cut);
            ended = true;
        }
        if truncated
            && !ended
            && let Some((last, _)) = batch.last()
        {
            let last = last.as_str().to_string();
            let split_at = batch
                .iter()
                .rposition(|(k, _)| k.as_str() != last)
                .map_or(0, |i| i + 1);
            *held = batch.split_off(split_at);
        }
        for (_, props) in batch.iter_mut() {
            props.set_dir(ctx.dir);
        }
        for (_, props) in held.iter_mut() {
            props.set_dir(ctx.dir);
        }
        // Splits may cut only past every key seen, held ones included.
        let seen = held
            .last()
            .or(batch.last())
            .map_or(next_start.clone(), |(k, _)| k.as_str().to_string());
        if let Some((key, _)) = batch.last() {
            *next_start = key.as_str().to_string();
        }
        control.record_page(&seen);
        control.record_sample(&batch);
        if let (Some(tx), false) = (split_tx, ended || ctx.is_quit()) {
            for mut child in control.try_accept_split() {
                child.parent = segment_index;
                info!(
                    "Segment {} accepted runtime split at '{}'",
                    segment_index, child.start
                );
                let _ = tx.send(child);
            }
        }
        drop(shaping);
        row_count = row_count.saturating_add(batch.len());
        if !batch.is_empty() {
            if let Err(e) = send_batch(ctx, control, batch).await {
                return Err(FlatRuntimeError::new(
                    ERROR_S3_CLIENT_GENERIC,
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
                prefix,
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
        let next_key = page.next_key_marker().map(decode).unwrap_or_default();
        let next_version = page.next_version_id_marker().map(str::to_string);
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
                ERROR_S3_CLIENT_GENERIC,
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
    batch: Vec<(ObjectKey, ObjectProps)>,
    /// The page reached past the segment's end: the segment is complete.
    ended: bool,
    /// Objects among the rows (folder rows excluded).
    objects: usize,
}

/// Shape one page of a segment — no I/O, so every rule here is unit-tested
/// directly:
///
/// - keys must ascend, after `cursor` (the page's request position);
/// - segment ranges are `(start_after, until]`: the first key past `until`
///   ends the segment (a key equal to it belongs here, not to the next);
/// - a `--delimiter` list emits each CommonPrefix as a folder row merged
///   into key order — except the one equal to `start_after`, which a chain
///   restarted at a CommonPrefix gets back and already emitted;
/// - `cursor` advances to the last row, and over trailing CommonPrefixes
///   (a page can hold only prefixes; a retry must not re-list them).
fn shape_page(
    mut batch: Vec<(ObjectKey, ObjectProps)>,
    prefixes: Vec<String>,
    cursor: &mut String,
    start_after: &str,
    until: Option<&str>,
    dir: u8,
    emit_common_prefixes: bool,
) -> Result<ShapedPage, String> {
    if let Some(violation) = order_violation(&batch, cursor) {
        return Err(violation);
    }
    let mut ended = false;
    if let Some(end) = until
        && let Some(cut) = batch.iter().position(|(key, _)| end < key.as_str())
    {
        debug!("Segment boundary reached at key: {}", batch[cut].0);
        batch.truncate(cut);
        ended = true;
    }
    for (_, props) in batch.iter_mut() {
        props.set_dir(dir);
    }
    let objects = batch.len();
    let last_prefix = prefixes.last().cloned();
    if emit_common_prefixes {
        let folders: Vec<(ObjectKey, ObjectProps)> = prefixes
            .into_iter()
            .filter(|cp| cp.as_str() != start_after)
            .filter(|cp| !ended && until.is_none_or(|end| cp.as_str() <= end))
            .map(|cp| (cp.into(), ObjectProps::new_common_prefix(dir)))
            .collect();
        if !folders.is_empty() {
            batch = merge_by_key(std::mem::take(&mut batch), folders);
        }
    }
    if let Some((key, _)) = batch.last() {
        cursor.clear();
        cursor.push_str(key.as_str());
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
fn order_violation(batch: &[(ObjectKey, ObjectProps)], cursor: &str) -> Option<String> {
    let mut prev = cursor;
    for (key, _) in batch {
        if key.as_str() <= prev {
            return Some(format!("'{}' after '{}'", key.as_str(), prev));
        }
        prev = key.as_str();
    }
    None
}

/// Decode the `encoding-type=url` fields the run reads: object keys (fast
/// path rows or SDK contents) and CommonPrefixes.
fn decode_page_keys(
    objects: &mut aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Output,
    parsed: Option<&mut Vec<(ObjectKey, ObjectProps)>>,
) {
    match parsed {
        Some(rows) => {
            for (key, _) in rows.iter_mut() {
                if let Some(decoded) = url_decode_key(key.as_str()) {
                    *key = ObjectKey::from(decoded);
                }
            }
        }
        None => {
            for object in objects.contents.iter_mut().flatten() {
                if let Some(decoded) = object.key.as_deref().and_then(url_decode_key) {
                    object.key = Some(decoded);
                }
            }
        }
    }
    for cp in objects.common_prefixes.iter_mut().flatten() {
        if let Some(decoded) = cp.prefix.as_deref().and_then(url_decode_key) {
            cp.prefix = Some(decoded);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(keys: &[&str]) -> Vec<(ObjectKey, ObjectProps)> {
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
        let row = |key: &str, id: &str, ms: i64, latest: bool, marker: bool| {
            let mut props = ObjectProps::default();
            props.set_version(Some(id.to_string()), latest, marker);
            (ObjectKey::from(key), props, ms)
        };
        // As parsed: every version first, then every delete marker.
        let mut rows = vec![
            row("a", "a-old", 100, false, false),
            row("b", "b-1", 50, false, false),
            row("a", "a-new", 200, false, false),
            row("a", "a-dm", 200, true, true),
        ];
        order_versions(&mut rows);
        let ids: Vec<_> = rows.iter().map(|r| r.1.version_id().unwrap()).collect();
        assert_eq!(ids, ["a-dm", "a-new", "a-old", "b-1"]);
    }

    fn keys(page: &ShapedPage) -> Vec<&str> {
        page.batch.iter().map(|(k, _)| k.as_str()).collect()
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
            0,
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
    fn shape_page_rejects_keys_not_after_the_cursor() {
        let mut cursor = "b".to_string();
        assert!(shape_page(rows(&["b", "c"]), vec![], &mut cursor, "", None, 0, false).is_err());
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
            0,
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
            vec![],
            vec!["x/".into(), "y/".into()],
            &mut cursor,
            "",
            None,
            0,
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
        let rows = |keys: &[&str]| -> Vec<(ObjectKey, ObjectProps)> {
            keys.iter()
                .map(|k| (ObjectKey::from(*k), ObjectProps::default()))
                .collect()
        };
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
        // First retry waits the configured seed, then doubles.
        assert_eq!(
            retry_backoff(1, 0),
            Duration::ZERO,
            "no pause before the first attempt"
        );
        assert_eq!(retry_backoff(1, 1), Duration::from_secs(2));
        assert_eq!(retry_backoff(1, 2), Duration::from_secs(4));
        assert_eq!(retry_backoff(1, 3), Duration::from_secs(8));
        // A segment that cannot advance must not park indefinitely.
        assert_eq!(retry_backoff(1, 20), RETRY_BACKOFF_CAP);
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
