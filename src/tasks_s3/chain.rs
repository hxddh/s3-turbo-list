//! One segment's ListObjectsV2 continuation chain, run to completion with
//! retry.

use super::S3TaskContext;
use super::split::SegmentControl;
use super::transport_error::{TracedRequest, handle_s3_error, write_trace};
use crate::core;
use crate::core::ObjectPage;
use crate::error::*;
use crate::s3::{ListObjectsV2Request, ListVersionsRequest, S3Error};
use crate::trace::S3CompatEvent;
use log::{debug, error, warn};
use std::time::Duration;
use tokio::time::Instant;

// ── Run one segment to completion (with retry) ─────────────

/// Outcome of running a single segment to completion (or failure/quit).
pub(super) struct SegmentRunResult {
    pub completed: bool,
    /// Exact number of batches delivered to `data_map_channel` for this segment
    /// (used by S3 Express directory-tree WAL to retire directories atomically).
    pub pages_sent: usize,
    /// Disjoint child directory prefixes discovered via `delimiter="/"` in
    /// S3 Express directory-tree mode (only populated when `completed == true`).
    pub subdirs: Vec<String>,
}

/// Pre-fetched page-1 continuation state handed from the S3 Express adaptive
/// density gate into a segment task so already-fetched pages are never re-listed.
#[derive(Debug, Clone)]
pub(super) struct ExpressSeed {
    pub token: Option<String>,
    pub pages_sent: usize,
    pub subdirs: Vec<String>,
}

/// Result of a single pre-emission S3 Express density probe page.
pub(super) struct ExpressProbePage {
    pub batch: ObjectPage,
    pub subdirs: Vec<String>,
    pub next_token: Option<String>,
    pub truncated: bool,
}

/// Parameters for running a single segment to completion.
pub(super) struct SegmentRunSpec<'a> {
    pub ctx: &'a S3TaskContext,
    pub segment_index: usize,
    pub prefix: &'a str,
    pub start: &'a str,
    pub control: &'a SegmentControl,
    pub express_dir_tree: bool,
    pub express_seed: Option<ExpressSeed>,
    pub side_bounds: Option<&'a super::reactor::SideBoundState>,
}

struct ExpressListState {
    token: Option<String>,
    pages_sent: usize,
    subdirs: Vec<String>,
    seen_subdirs: std::collections::HashSet<String>,
}

pub(super) async fn flat_list_run_to_complete(mut spec: SegmentRunSpec<'_>) -> SegmentRunResult {
    let ctx = spec.ctx;
    let mut start_after = spec.start.to_string();
    let mut retry_attempt: u32 = 0;
    // A version listing keeps its place inside a key across retries (see
    // `VersionsCursor`); `flat_list` resumes from `start_after` alone.
    let mut versions = VersionsCursor::at(spec.start);
    let is_s3_express = ctx.s3_client.is_s3_express();
    let mut express = match spec.express_seed.take() {
        Some(seed) => {
            let seen_subdirs = seed.subdirs.iter().cloned().collect();
            ExpressListState {
                token: seed.token,
                pages_sent: seed.pages_sent,
                subdirs: seed.subdirs,
                seen_subdirs,
            }
        }
        None => ExpressListState {
            token: None,
            pages_sent: 0,
            subdirs: Vec::new(),
            seen_subdirs: std::collections::HashSet::new(),
        },
    };
    loop {
        let position = ctx.versions.then(|| versions.position());
        let prev_express_token = is_s3_express.then(|| express.token.clone());
        let attempt = if ctx.versions {
            versions_list(
                ctx,
                spec.segment_index,
                spec.prefix,
                &start_after,
                &mut versions,
                spec.control,
                retry_attempt,
            )
            .await
        } else {
            flat_list(&spec, &start_after, retry_attempt, &mut express).await
        };
        match attempt {
            Ok(()) => {
                spec.control.mark_finished();
                return SegmentRunResult {
                    completed: true,
                    pages_sent: express.pages_sent,
                    subdirs: express.subdirs,
                };
            }
            Err(err) => {
                // Errors induced by shutdown (aborted siblings, the data-map
                // channel closing) are not segment failures: counting or
                // retrying them would inflate fatal_errors and burn S3
                // requests against a run that is already ending.
                if ctx.is_quit() {
                    return SegmentRunResult {
                        completed: false,
                        pages_sent: express.pages_sent,
                        subdirs: Vec::new(),
                    };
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
                let express_advanced = prev_express_token.is_some_and(|prev| prev != express.token);
                let advanced = if is_s3_express {
                    express_advanced
                } else {
                    err.next_start() != start_after || versions_advanced
                };
                let next_retry_attempt = if advanced {
                    0
                } else {
                    retry_attempt.saturating_add(1)
                };
                // S3 Express directory buckets do not support `start-after`:
                // retry transient errors in-place with the preserved
                // `continuation-token`, and never fall back to `start-after` on
                // `PaginationBroken`.
                let can_retry = if is_s3_express {
                    err.continue_on_error()
                } else {
                    err.continue_on_error() || err.kind() == ErrorKind::PaginationBroken
                };
                if can_retry && next_retry_attempt < ctx.max_attempts {
                    if !is_s3_express {
                        start_after = err.next_start_owned();
                        if versions.next_start != start_after {
                            versions = VersionsCursor::at(&start_after);
                        }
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
                            return SegmentRunResult {
                                completed: false,
                                pages_sent: express.pages_sent,
                                subdirs: Vec::new(),
                            };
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
                return SegmentRunResult {
                    completed: false,
                    pages_sent: express.pages_sent,
                    subdirs: Vec::new(),
                };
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
use crate::window::{retry_backoff, throttle_backoff};

/// Enforce S3 Express `delimiter="/"` ownership & strict prefix monotonicity:
/// - Keys not starting with `req_prefix` violate the listing contract.
/// - Keys strictly beneath `req_prefix` containing `'/'` (e.g. a 0-byte directory
///   marker `sub/` or any descendant) belong to their immediate child directory
///   prefix, never the parent: drop them from `batch` and register their immediate
///   child prefix in `subdirs` so the child emits them exactly once.
/// - `<CommonPrefixes>` must strictly extend `req_prefix` (`cp.starts_with(req_prefix)
///   && cp.len() > req_prefix.len()`); malformed sibling/ancestor prefixes are
///   logged and ignored so traversal cycles (`a/ -> b/ -> a/`) are impossible.
pub(crate) fn filter_express_dir_page(
    mut batch: ObjectPage,
    common_prefixes: Vec<String>,
    req_prefix: &str,
    subdirs: &mut Vec<String>,
    seen_subdirs: &mut std::collections::HashSet<String>,
) -> Result<ObjectPage, String> {
    for cp in common_prefixes {
        if cp.is_empty() || cp == req_prefix {
            continue;
        }
        if !cp.starts_with(req_prefix) || cp.len() <= req_prefix.len() {
            warn!(
                "S3 Express listing for prefix '{}' returned non-child CommonPrefix '{}'; ignoring to prevent traversal cycle",
                req_prefix, cp
            );
            continue;
        }
        if seen_subdirs.insert(cp.clone()) {
            subdirs.push(cp);
        }
    }

    let n = batch.len();
    let is_child_owned = |key: &str, seen: &std::collections::HashSet<String>| -> Option<String> {
        if key.len() <= req_prefix.len() {
            return None;
        }
        let tail = &key[req_prefix.len()..];
        let slash = tail.find('/')?;
        let child_prefix = &key[..req_prefix.len() + slash + 1];
        // Drop if the server listed this child directory in `<CommonPrefixes>`
        // OR if `key` itself is a 0-byte child directory marker (`.../`), so
        // the child directory task emits it once with zero duplicates. Leave
        // nested file keys untouched when `<CommonPrefixes>` is empty (e.g.
        // servers/mocks that ignore `delimiter="/"`).
        if seen.contains(child_prefix) || key.ends_with('/') {
            Some(child_prefix.to_string())
        } else {
            None
        }
    };

    let mut keep_flags: Option<Vec<bool>> = None;
    for i in 0..n {
        let key = batch.key(i);
        if !key.starts_with(req_prefix) {
            return Err(format!(
                "key '{}' does not start with requested prefix '{}'",
                key, req_prefix
            ));
        }
        if let Some(child_prefix) = is_child_owned(key, seen_subdirs) {
            let _ = keep_flags.get_or_insert_with(|| {
                let mut f = vec![false; n];
                f[..i].fill(true);
                f
            });
            if seen_subdirs.insert(child_prefix.clone()) {
                subdirs.push(child_prefix);
            }
        } else if let Some(flags) = keep_flags.as_mut() {
            flags[i] = true;
        }
    }
    if let Some(flags) = keep_flags {
        batch.retain_indices(|i| flags[i]);
    }
    Ok(batch)
}

fn emit_list_v2_trace(
    ctx: &S3TaskContext,
    traced: TracedRequest<'_>,
    status: u16,
    page: &crate::s3::xml::ListV2Page,
    next_token: &Option<String>,
    request_id: Option<String>,
) {
    write_trace(
        ctx,
        traced.event(ctx, status).map(|mut event| {
            event.is_truncated = page.is_truncated;
            event.next_continuation_token = next_token.clone();
            event.next_continuation_token_present = Some(next_token.is_some());
            event.key_count = page.key_count;
            event.contents_count = Some(page.objects.len() as i32);
            event.common_prefixes_count = Some(page.common_prefixes.len() as i32);
            event.first_key = page.objects.first_key().map(str::to_string);
            event.last_key = page.objects.last_key().map(str::to_string);
            event.request_id = request_id;
            event
        }),
    );
}

/// Fetch one un-emitted S3 Express page for the pre-emission adaptive density
/// gate (with `delimiter = Some("/")` for directory probes or `None` for the
/// speculative flat page-1 probe). Any transport/protocol error returns `Err(())`
/// so the caller falls back cleanly to the standard retryable reactor path.
pub(super) async fn fetch_express_probe_page(
    ctx: &S3TaskContext,
    req_prefix: &str,
    delimiter: Option<&str>,
) -> Result<ExpressProbePage, ()> {
    let (response, traced) = fetch_hedged_page(
        ctx,
        PageFetchMeta {
            req_prefix,
            start_after: "",
            continuation_token: None,
            retry_attempt: 0,
            next_start: "",
            op_name: "ListObjectsV2",
        },
        || {
            let req = ListObjectsV2Request {
                prefix: req_prefix,
                start_after: None,
                continuation_token: None,
                delimiter,
                max_keys: ctx.max_keys,
                summary_only: ctx.summary_only,
                want_trace_headers: ctx.trace_writer.is_some(),
            };
            async move { ctx.s3_client.list_objects_v2(&req).await }
        },
    )
    .await
    .map_err(|_| ())?;

    let mut page = response.page;
    let is_truncated_reported = page.is_truncated_reported;
    let next_token = page
        .next_continuation_token
        .take()
        .filter(|t| !t.is_empty());

    emit_list_v2_trace(
        ctx,
        traced,
        response.status,
        &page,
        &next_token,
        response.request_id,
    );

    if is_truncated_reported == Some(true) && next_token.is_none() {
        return Err(());
    }
    let truncated = next_token.is_some() && is_truncated_reported != Some(false);
    let mut subdirs = Vec::new();
    let mut seen_subdirs = std::collections::HashSet::new();
    let batch = if delimiter == Some("/") {
        filter_express_dir_page(
            page.objects,
            page.common_prefixes,
            req_prefix,
            &mut subdirs,
            &mut seen_subdirs,
        )
        .map_err(|_| ())?
    } else {
        page.objects
    };
    Ok(ExpressProbePage {
        batch,
        subdirs,
        next_token: truncated.then_some(next_token).flatten(),
        truncated,
    })
}

/// Deliver a pre-fetched S3 Express density probe page to `data_map_channel`.
/// Returns `Ok(true)` if a batch was sent (`pages_sent += 1`), `Ok(false)` if
/// the batch was empty and non-final, or `Err(())` if the channel closed.
pub(super) async fn deliver_express_probe_batch(
    ctx: &S3TaskContext,
    segment_index: usize,
    mut batch: ObjectPage,
    is_final: bool,
) -> Result<bool, ()> {
    if is_final && !batch.is_empty() {
        batch.page_hints |= core::PAGE_HINT_SEG_FINAL;
    }
    if batch.is_empty() && (batch.page_hints & core::PAGE_HINT_SEG_FINAL) == 0 {
        batch.recycle();
        return Ok(false);
    }
    batch.segment_id = segment_index as u32;
    ctx.data_map_channel.send(batch).await.map_err(|_| ())?;
    Ok(true)
}

// ── Single ListObjectsV2 continuation chain ────────────────

async fn flat_list(
    spec: &SegmentRunSpec<'_>,
    start_after: &str,
    retry_attempt: u32,
    express: &mut ExpressListState,
) -> Result<(), FlatRuntimeError> {
    let ctx = spec.ctx;
    let segment_index = spec.segment_index;
    let control = spec.control;
    let express_dir_tree = spec.express_dir_tree;
    let side_bounds = spec.side_bounds;
    let req_prefix = control.scoped_prefix().unwrap_or(spec.prefix);
    let is_s3_express = ctx.s3_client.is_s3_express();
    let start_after_opt = (!is_s3_express && !start_after.is_empty()).then_some(start_after);
    let delimiter_opt = if express_dir_tree {
        Some("/")
    } else {
        ctx.delimiter
            .as_deref()
            .filter(|delimiter| !delimiter.is_empty())
    };
    let can_record_bounds = side_bounds.is_some()
        && !is_s3_express
        && !ctx.versions
        && control.scoped_prefix().is_none()
        && delimiter_opt.is_none();

    debug!(
        "S3 request: bucket={}, prefix={}, start_after={}",
        ctx.s3_bucket_name, req_prefix, start_after
    );

    let mut page_token: Option<String> = if is_s3_express {
        express.token.clone()
    } else {
        None
    };
    let mut next_start = start_after.to_string();
    let mut cycle_start = next_start.clone();
    let mut cycle_tokens: std::collections::HashSet<String> = std::collections::HashSet::new();
    let emit_common_prefixes = !express_dir_tree
        && ctx.dir & core::OBJECT_PROPS_FLAG_DIFF_MODE == 0
        && !ctx.delimiter.as_deref().unwrap_or("").is_empty();
    let mut is_ended;
    let mut page_count: u32 = 0;
    let mut small_gear_keys: usize = 0;
    let mut seeded_start_after: Option<String> = None;
    let mut object_count: usize = 0;
    let mut common_prefixes_count: usize = 0;
    let segment_start = Instant::now();

    loop {
        let (cur_until, cur_excl) = control.current_end_spec();
        let cur_upper = core::UpperBound::from_parts(cur_until.as_deref(), cur_excl);
        if !next_start.is_empty() && cur_upper.is_exhausted_at(&next_start) {
            is_ended = true;
            break;
        }
        if can_record_bounds
            && let Some(bounds) = side_bounds
            && bounds.interval_is_empty(&core::KeyInterval::new(
                next_start.clone(),
                cur_until.clone(),
                None,
                cur_excl,
            ))
        {
            is_ended = true;
            break;
        }

        let token_ref = page_token.as_deref();
        let eff_start_after = if token_ref.is_none() {
            seeded_start_after.as_deref().or(start_after_opt)
        } else {
            None
        };
        let mut req_max_keys = ctx.max_keys;
        // [P3-2]: Reuse Segment 0's untrimmed Page 1 when an early disjoint cut
        // moved all keys of this side into a child starting strictly below `first_key`.
        let stashed = if can_record_bounds
            && segment_index > 0
            && page_count == 0
            && token_ref.is_none()
            && !start_after.is_empty()
            && let Some(bounds) = side_bounds
        {
            bounds.take_first_page_for(start_after, cur_upper).await
        } else {
            None
        };
        let seg0_page1_guard = (can_record_bounds
            && stashed.is_none()
            && segment_index == 0
            && page_count == 0
            && start_after.is_empty()
            && token_ref.is_none())
        .then(|| side_bounds.map(|b| b.begin_seg0_page1()))
        .flatten();
        let (
            page_objects,
            page_prefixes,
            is_truncated,
            is_truncated_reported,
            next_token,
            traced_opt,
            from_stashed,
        ) = if let Some((stashed_page, stashed_trunc)) = stashed {
            (
                stashed_page,
                Vec::new(),
                stashed_trunc,
                Some(stashed_trunc),
                None,
                None,
                true,
            )
        } else {
            req_max_keys = if !express_dir_tree
                && delimiter_opt.is_none()
                && start_after.is_empty()
                && token_ref.is_none()
                && control
                    .scoped_prefix()
                    .is_some_and(|p| !cur_excl && cur_until.as_deref() == Some(p))
            {
                Some(1)
            } else if token_ref.is_none()
                && page_count == 0
                && !express_dir_tree
                && delimiter_opt.is_none()
                && cur_until.is_some()
                && control.scoped_prefix().is_none()
                && let Some(gear1) = control.first_page_max_keys()
            {
                Some(
                    ctx.max_keys
                        .filter(|&m| m > 0)
                        .map_or(gear1, |m| m.min(gear1)),
                )
            } else {
                ctx.max_keys
            };
            let (response, traced) = fetch_hedged_page(
                ctx,
                PageFetchMeta {
                    req_prefix,
                    start_after: eff_start_after.unwrap_or(""),
                    continuation_token: token_ref,
                    retry_attempt,
                    next_start: &next_start,
                    op_name: "ListObjectsV2",
                },
                || {
                    let req = ListObjectsV2Request {
                        prefix: req_prefix,
                        start_after: eff_start_after,
                        continuation_token: token_ref,
                        delimiter: delimiter_opt,
                        max_keys: req_max_keys,
                        summary_only: ctx.summary_only,
                        want_trace_headers: ctx.trace_writer.is_some(),
                    };
                    async move { ctx.s3_client.list_objects_v2(&req).await }
                },
            )
            .await?;
            let page = response.page;
            common_prefixes_count =
                common_prefixes_count.saturating_add(page.common_prefixes.len());
            emit_list_v2_trace(
                ctx,
                traced,
                response.status,
                &page,
                &page.next_continuation_token,
                response.request_id,
            );
            (
                page.objects,
                page.common_prefixes,
                page.is_truncated,
                page.is_truncated_reported,
                page.next_continuation_token,
                Some(traced),
                false,
            )
        };

        let shaping = control.shaping();
        let (until, end_exclusive) = control.current_end_spec();
        let upper = core::UpperBound::from_parts(until.as_deref(), end_exclusive);
        let (mut batch, prefixes) = if express_dir_tree {
            let filtered = filter_express_dir_page(
                page_objects,
                page_prefixes,
                req_prefix,
                &mut express.subdirs,
                &mut express.seen_subdirs,
            )
            .map_err(|violation| {
                FlatRuntimeError::new(
                    ErrorKind::InconsistentListing,
                    format!(
                        "ListObjectsV2 returned invalid S3 Express entry ({}); the endpoint \
                         breaks the S3 listing contract",
                        violation
                    ),
                    next_start.clone(),
                )
            })?;
            (filtered, Vec::new())
        } else {
            (page_objects, page_prefixes)
        };
        if can_record_bounds
            && !from_stashed
            && page_token.is_none()
            && let (Some(bounds), Some(fk)) = (side_bounds, batch.first_key())
        {
            if start_after.is_empty() {
                bounds.note_first_key(fk);
            } else if !upper.accepts(fk) {
                bounds.note_empty_gap(start_after, fk);
            }
        }
        let mut stashed_entire_page = false;
        if can_record_bounds
            && !from_stashed
            && segment_index == 0
            && page_count == 0
            && start_after.is_empty()
            && page_token.is_none()
            && !batch.is_empty()
            && order_violation(&batch, "").is_none()
            && let Some(bounds) = side_bounds
        {
            batch.page_hints |= core::PAGE_HINT_SORTED;
            if upper.key().is_some() && batch.first_key().is_some_and(|fk| !upper.accepts(fk)) {
                bounds.stash_first_page(std::mem::take(&mut batch), is_truncated);
                stashed_entire_page = true;
            } else if upper.key().is_none() {
                bounds.stash_first_page(batch.clone(), is_truncated);
            }
        }
        drop(seg0_page1_guard);
        let allow_unordered = is_s3_express && until.is_none() && start_after.is_empty();
        let shaped = if stashed_entire_page {
            ShapedPage {
                batch: ObjectPage::new(),
                ended: true,
                objects: 0,
                discarded_oob: 0,
            }
        } else {
            shape_page(
                batch,
                prefixes,
                &mut next_start,
                ShapePageSpec {
                    start_after: eff_start_after.unwrap_or(""),
                    upper,
                    emit_common_prefixes,
                    allow_unordered,
                },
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
            })?
        };
        let mut batch = shaped.batch;
        is_ended = shaped.ended;
        object_count = object_count.saturating_add(shaped.objects);
        ctx.g_state
            .add_read_amp_counts(shaped.objects, shaped.discarded_oob);
        let next_tok_res = if is_ended || from_stashed {
            Ok(None)
        } else {
            advance_v2_token(
                segment_index,
                &page_token,
                next_token,
                is_truncated_reported,
                &next_start,
                &mut cycle_start,
                &mut cycle_tokens,
            )
        };
        let has_more = if from_stashed {
            is_truncated && !is_ended
        } else {
            matches!(next_tok_res, Ok(Some(_)))
        };
        if can_record_bounds
            && !from_stashed
            && !is_ended
            && matches!(next_tok_res, Ok(None))
            && let Some(bounds) = side_bounds
        {
            if next_start.is_empty() {
                bounds.note_empty();
            } else {
                bounds.note_eof_after(&next_start);
            }
        }
        if has_more {
            if page_count == 0 {
                control.adapt_wan_min_pages(ctx.window.latency_ms());
            }
            // Prevent Gear-1 sub-page-size fetches from inflating split page counts
            // until cumulative accepted keys reach a full page, without blocking
            // runtime splitting when an explicit small `--max-keys` was requested.
            let full_page = ctx.max_keys.filter(|&c| c > 0).unwrap_or(1000);
            let small_gear = !from_stashed && req_max_keys.is_some_and(|m| m > 0 && m < full_page);
            if small_gear {
                small_gear_keys = small_gear_keys.saturating_add(shaped.objects);
            }
            if !small_gear || small_gear_keys >= 1000 {
                if small_gear {
                    small_gear_keys = 0;
                }
                control.record_page(&next_start);
                control.record_sample(&batch);
            } else {
                control.advance_cursor_only(&next_start);
            }
        } else {
            control.advance_cursor_only(&next_start);
        }
        if segment_index == 0
            && let Some(hp) = &ctx.head_progress
        {
            hp.record(page_count.saturating_add(1), &next_start);
        }
        drop(shaping);
        let is_final_express_page = express_dir_tree && matches!(next_tok_res, Ok(None));
        if is_final_express_page && (!batch.is_empty() || express.pages_sent > 0) {
            batch.page_hints |= core::PAGE_HINT_SEG_FINAL;
        }
        let will_send = !batch.is_empty() || (batch.page_hints & core::PAGE_HINT_SEG_FINAL) != 0;
        deliver_shaped_batch(ctx, segment_index, control, batch, &next_start, true).await?;
        if will_send {
            express.pages_sent = express.pages_sent.saturating_add(1);
        }

        page_count = page_count.saturating_add(1);

        if is_ended {
            break;
        }
        if from_stashed {
            if is_truncated {
                seeded_start_after = Some(next_start.clone());
                continue;
            }
            break;
        }

        match next_tok_res? {
            Some(tok) => {
                if is_s3_express {
                    express.token = Some(tok.clone());
                }
                page_token = Some(tok);
                continue;
            }
            None => {
                // Pagination complete — emit final trace event.
                if let Some(traced) = traced_opt {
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
                }
                break;
            }
        }
    }

    let ended_by = if is_ended { "boundary" } else { "pagination" };
    let final_end = control.current_end();
    emit_segment_summary(
        ctx,
        SegmentSummary {
            segment_index,
            prefix: req_prefix,
            start_after,
            until: final_end.as_deref(),
            retry_attempt,
            page_count,
            object_count,
            common_prefixes_count,
            elapsed_ms: segment_start.elapsed().as_millis() as u64,
            ended_by,
        },
    );

    debug!(
        "Segment complete: start={}, end={:?}, pages={}",
        start_after, final_end, page_count
    );
    Ok(())
}

/// Validate and advance the `ListObjectsV2` continuation token, detecting
/// empty-page token cycles and `IsTruncated=true` pages without a usable token.
fn advance_v2_token(
    segment_index: usize,
    page_token: &Option<String>,
    next_token: Option<String>,
    is_truncated_reported: Option<bool>,
    next_start: &str,
    cycle_start: &mut String,
    cycle_tokens: &mut std::collections::HashSet<String>,
) -> Result<Option<String>, FlatRuntimeError> {
    let next_token = next_token.filter(|token| !token.is_empty());
    if next_start != cycle_start.as_str() {
        cycle_start.clear();
        cycle_start.push_str(next_start);
        cycle_tokens.clear();
    }
    if let Some(token) = page_token {
        cycle_tokens.insert(token.clone());
    }
    let repeated = next_token
        .as_ref()
        .is_some_and(|token| cycle_tokens.contains(token));
    if !repeated && next_token.is_some() && is_truncated_reported != Some(false) {
        return Ok(next_token);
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
            next_start.to_string(),
        ));
    }
    Ok(None)
}

struct PageFetchMeta<'a, 'b> {
    req_prefix: &'a str,
    start_after: &'a str,
    continuation_token: Option<&'a str>,
    retry_attempt: u32,
    next_start: &'b str,
    op_name: &'static str,
}

/// Shared hedged page fetch, discard accounting, timeout trace/error, and
/// SDK error classification used by both `flat_list` and `versions_list`.
async fn fetch_hedged_page<'a, 'b, T, F, Fut>(
    ctx: &S3TaskContext,
    meta: PageFetchMeta<'a, 'b>,
    send: F,
) -> Result<(T, TracedRequest<'a>), FlatRuntimeError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, S3Error>>,
{
    let window = &ctx.window;
    let timeout_dur = window.timeout(Duration::from_secs(ctx.operation_timeout_secs));
    let sent = crate::hedge::send_page(
        window,
        crate::window::Kind::List,
        timeout_dur,
        send,
        page_outcome,
        Result::is_ok,
        page_rank,
    )
    .await;
    let traced = TracedRequest {
        prefix: meta.req_prefix,
        start_after: meta.start_after,
        continuation_token: meta.continuation_token,
        retry_attempt: meta.retry_attempt,
        latency_ms: sent.latency.as_millis() as u64,
        hedged: sent.hedged,
    };
    record_discarded(ctx, sent.discarded, meta.next_start, traced);
    match sent.answer {
        None => {
            debug!(
                "{} timeout at next_start: {}",
                meta.op_name, meta.next_start
            );
            ctx.g_state.inc_task_next_stream_timeout();
            write_trace(
                ctx,
                traced.failure(
                    ctx,
                    0,
                    Some("StreamTimeout".into()),
                    Some(format!("{} stream timeout", meta.op_name)),
                    true,
                ),
            );
            Err(FlatRuntimeError::new(
                ErrorKind::StreamTimeout,
                format!("{} stream timeout", meta.op_name),
                meta.next_start.to_string(),
            ))
        }
        Some(Err(s3_err)) => {
            Err(handle_s3_error(s3_err, meta.next_start, ctx, traced).unwrap_err())
        }
        Some(Ok(response)) => {
            ctx.window.mark_answered();
            Ok((response, traced))
        }
    }
}

/// Shared shaped-batch delivery and `record_sent` accounting for `flat_list`
/// and `versions_list`.
async fn deliver_shaped_batch(
    ctx: &S3TaskContext,
    segment_index: usize,
    control: &SegmentControl,
    mut batch: ObjectPage,
    next_start: &str,
    log_send_error: bool,
) -> Result<(), FlatRuntimeError> {
    if !batch.is_empty() || (batch.page_hints & core::PAGE_HINT_SEG_FINAL) != 0 {
        batch.segment_id = segment_index as u32;
        if let Err(e) = send_batch(ctx, control, batch).await {
            if log_send_error && !ctx.is_quit() {
                error!("Failed to send data to data_map channel: {}", e);
            }
            return Err(FlatRuntimeError::new(
                ErrorKind::ClientGeneric,
                format!("Data map channel closed: {}", e),
                next_start.to_string(),
            ));
        }
    }
    if !next_start.is_empty() {
        control.record_sent(next_start);
    }
    Ok(())
}

struct SegmentSummary<'a> {
    segment_index: usize,
    prefix: &'a str,
    start_after: &'a str,
    until: Option<&'a str>,
    retry_attempt: u32,
    page_count: u32,
    object_count: usize,
    common_prefixes_count: usize,
    elapsed_ms: u64,
    ended_by: &'a str,
}

fn emit_segment_summary(ctx: &S3TaskContext, summary: SegmentSummary<'_>) {
    let Some(writer) = &ctx.trace_writer else {
        return;
    };

    let mut event = S3CompatEvent::new(
        if ctx.versions {
            "ListObjectVersionsSegmentSummary"
        } else {
            "ListObjectsV2SegmentSummary"
        },
        &ctx.endpoint_url,
        &ctx.s3_bucket_name,
        summary.prefix,
    );
    event.region = ctx.region.clone();
    event.addressing_style = ctx.addressing_style.clone();
    event.start_after = (!summary.start_after.is_empty()).then(|| summary.start_after.to_string());
    event.end_before = summary.until.map(str::to_string);
    event.delimiter = ctx.delimiter.clone();
    event.max_keys = ctx.max_keys;
    event.retry_attempt = summary.retry_attempt;
    event.latency_ms = summary.elapsed_ms;
    event.http_status = 200;
    event.segment_index = Some(summary.segment_index);
    event.segment_pages = Some(summary.page_count);
    event.segment_objects = Some(summary.object_count);
    event.segment_common_prefixes = Some(summary.common_prefixes_count);
    event.ended_by = Some(summary.ended_by.to_string());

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
    let budget_bytes = if let Some(tracker) = &ctx.side_budget {
        let bytes = batch.approx_heap_bytes();
        let waits = control.waits_on_channel();
        tracker
            .acquire(bytes, &ctx.g_state, |w| {
                if waits {
                    control.set_waiting(w);
                }
            })
            .await;
        bytes
    } else {
        0
    };
    let full = ctx.data_map_channel.capacity() == 0 && control.waits_on_channel();
    if full {
        control.set_waiting(true);
    }
    let sent = ctx.data_map_channel.send(batch).await;
    if full {
        control.set_waiting(false);
    }
    if sent.is_err()
        && let Some(tracker) = &ctx.side_budget
    {
        tracker.release(budget_bytes);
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
        let _ = handle_s3_error(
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
        let key_marker_opt = (!key_marker.is_empty()).then_some(key_marker.as_str());
        let version_marker_opt = version_marker.as_deref();
        let (response, traced) = fetch_hedged_page(
            ctx,
            PageFetchMeta {
                req_prefix,
                start_after,
                continuation_token: version_marker_opt,
                retry_attempt,
                next_start,
                op_name: "ListObjectVersions",
            },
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
        )
        .await?;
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
        let upper = core::UpperBound::from_parts(until.as_deref(), end_exclusive);
        let mut ended = false;
        if upper != core::UpperBound::Unbounded {
            let cut = page_cut_at(&batch, upper);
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
        let next_markers = if !ended && truncated {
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
            Some((next_key, next_version, advance))
        } else {
            None
        };
        if matches!(next_markers, Some((_, _, Ok(())))) {
            if page_count == 0 {
                control.adapt_wan_min_pages(ctx.window.latency_ms());
            }
            control.record_page(&seen);
            control.record_sample(&batch);
        } else {
            control.advance_cursor_only(&seen);
        }
        drop(shaping);
        row_count = row_count.saturating_add(batch.len());
        deliver_shaped_batch(ctx, segment_index, control, batch, next_start, false).await?;
        page_count = page_count.saturating_add(1);
        let Some((next_key, next_version, advance)) = next_markers else {
            let final_end = control.current_end();
            emit_segment_summary(
                ctx,
                SegmentSummary {
                    segment_index,
                    prefix: req_prefix,
                    start_after,
                    until: final_end.as_deref(),
                    retry_attempt,
                    page_count,
                    object_count: row_count,
                    common_prefixes_count: 0,
                    elapsed_ms: segment_start.elapsed().as_millis() as u64,
                    ended_by: if ended { "boundary" } else { "pagination" },
                },
            );
            return Ok(());
        };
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
    /// Object keys discarded past the segment's upper bound.
    discarded_oob: usize,
}

/// First row index outside the segment's upper boundary (O(log N), zero alloc).
#[inline]
fn page_cut_at(batch: &ObjectPage, upper: core::UpperBound<'_>) -> usize {
    let (mut lo, mut hi) = (0usize, batch.len());
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if upper.accepts(batch.key(mid)) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

struct ShapePageSpec<'a> {
    start_after: &'a str,
    upper: core::UpperBound<'a>,
    emit_common_prefixes: bool,
    allow_unordered: bool,
}

/// Shape one page of a segment — no I/O, so every rule here is unit-tested
/// directly:
///
/// - keys must ascend, after `cursor` (the page's request position);
/// - segment ranges are `(start_after, until]` (or `(start_after, until)` when
///   `upper` is exclusive): the first key past the boundary ends the segment;
/// - a `--delimiter` list emits each CommonPrefix as a folder row merged
///   into key order — except the one equal to `start_after`, which a chain
///   restarted at a CommonPrefix gets back and already emitted;
/// - `cursor` advances to the last row, and over trailing CommonPrefixes
///   (a page can hold only prefixes; a retry must not re-list them).
fn shape_page(
    mut batch: ObjectPage,
    prefixes: Vec<String>,
    cursor: &mut String,
    spec: ShapePageSpec<'_>,
) -> Result<ShapedPage, String> {
    if !spec.allow_unordered {
        if let Some(violation) = order_violation(&batch, cursor) {
            return Err(violation);
        }
        batch.page_hints |= crate::core::PAGE_HINT_SORTED;
    } else {
        batch.page_hints &= !crate::core::PAGE_HINT_SORTED;
    }
    let mut ended = false;
    let mut discarded_oob = 0usize;
    if let Some(end) = spec.upper.key() {
        let cut = page_cut_at(&batch, spec.upper);
        if cut < batch.len() {
            debug!("Segment boundary reached at key: {}", batch.key(cut));
            discarded_oob = batch.len() - cut;
            batch.truncate(cut);
            ended = true;
        } else if !spec.upper.is_exclusive()
            && !spec.emit_common_prefixes
            && batch.last_key() == Some(end)
        {
            // Inclusive upper bound reached cleanly on the page's final key:
            // no subsequent key can fall within `(start_after, end]`.
            ended = true;
        }
    }
    let objects = batch.len();
    let last_prefix = prefixes.last().cloned();
    if spec.emit_common_prefixes {
        let mut folders = if batch.is_summary() {
            ObjectPage::with_summary_capacity(prefixes.len(), prefixes.len() * 16)
        } else {
            ObjectPage::with_capacity(prefixes.len(), prefixes.len() * 16)
        };
        for cp in prefixes {
            if cp.as_str() != spec.start_after && spec.upper.accepts(&cp) {
                folders.push_common_prefix(&cp);
            }
        }
        if !folders.is_empty() {
            batch = merge_by_key(std::mem::take(&mut batch), folders);
        }
    }
    if !spec.allow_unordered {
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
    }
    Ok(ShapedPage {
        batch,
        ended,
        objects,
        discarded_oob,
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
#[path = "chain_tests.rs"]
mod tests;
