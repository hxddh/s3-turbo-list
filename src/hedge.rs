//! One listing request (a page or a partitioning probe), hedged: a request
//! still unanswered past the side's
//! hedge delay (`Window::hedge_delay`) is sent once more, and the first
//! successful answer is used; a hedge still unanswered one more delay later
//! is followed by another, at most `MAX_HEDGES` per page (with 1% of
//! requests slow and dozens of hedges a run, one hedge in four runs lands
//! on a slow request itself). ListObjectsV2 and ListObjectVersions are
//! reads: every request carries the same parameters, so any answer is the
//! page. Each request holds its own slot of the window and reports its own
//! outcome; those left behind are dropped (their slots freed, saying
//! nothing about the endpoint). A hedge only takes a free slot.

use crate::window::{Kind, Outcome, Permit, Window};
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

/// Most requests a page is hedged with.
const MAX_HEDGES: usize = 2;
/// How often a page sent before the hedge delay was known (the first pages
/// of a run, sent at once) or while hedging was paused asks again.
const RECHECK: Duration = Duration::from_millis(100);

/// When a page next considers a hedge.
#[derive(Clone, Copy)]
enum Next {
    /// Ask the window for the hedge delay again at this time.
    Check(Instant),
    /// Send a hedge at this time, the delay being this.
    Hedge(Instant, Duration),
    /// No more hedges for this page.
    Done,
}

/// A page request's answer.
pub(crate) struct Sent<A> {
    /// The response, or `None` when no request answered before the deadline.
    pub(crate) answer: Option<A>,
    /// From the first request's send to the answer used.
    pub(crate) latency: Duration,
    /// More than one request was sent.
    pub(crate) hedged: bool,
    /// The other answers (errors: a success is used): each is a request the
    /// endpoint answered, for the caller to count and trace like any other.
    pub(crate) discarded: Vec<A>,
}

/// One request of a page: the request, its slot (`None` once it answered),
/// and when it was sent.
struct Attempt<'w, Fut> {
    request: Pin<Box<Fut>>,
    permit: Option<Permit<'w>>,
    sent: Instant,
}

/// Send one page (`make` builds and sends a request), within `timeout` of
/// the first send, hedging it when it is slow.
pub(crate) async fn send_page<A, F, Fut>(
    window: &Window,
    kind: Kind,
    timeout: Duration,
    mut make: F,
    outcome: impl Fn(Option<&A>, Duration) -> Outcome,
    is_ok: impl Fn(&A) -> bool,
    rank: impl Fn(&A) -> u8,
) -> Sent<A>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = A>,
{
    let mut permit = window.acquire(kind).await;
    let started = Instant::now();
    let deadline = started + timeout;
    let schedule = |since: Instant| match window.hedge_delay(kind) {
        Some(delay) => Next::Hedge(since + delay, delay),
        None => Next::Check(Instant::now() + RECHECK),
    };
    let mut next = schedule(started);
    let first_fut = permit.track(make());
    tokio::pin!(first_fut);
    let mut first_permit = Some(permit);

    let first_until = match next {
        Next::Check(at) | Next::Hedge(at, _) => at.min(deadline),
        Next::Done => deadline,
    };
    let mut fallback: Option<A> = None;
    let mut discarded: Vec<A> = Vec::new();
    let mut hedges: [Option<Attempt<'_, crate::window::WireTracked<Fut>>>; MAX_HEDGES] =
        std::array::from_fn(|_| None);
    let mut sent_count: usize = 1;
    let mut latest_sent = started;

    match timeout_at(first_until, first_fut.as_mut()).await {
        Ok(out) => {
            if let Some(p) = first_permit.take() {
                p.finish(outcome(Some(&out), started.elapsed()));
            }
            return Sent {
                answer: Some(out),
                latency: started.elapsed(),
                hedged: false,
                discarded,
            };
        }
        Err(_) if Instant::now() >= deadline => {
            if let Some(p) = first_permit.take() {
                p.finish(outcome(None, started.elapsed()));
            }
            return Sent {
                answer: None,
                latency: started.elapsed(),
                hedged: false,
                discarded,
            };
        }
        Err(_) => {}
    }

    let mut trigger_hedge = true;
    loop {
        if trigger_hedge {
            trigger_hedge = false;
            let delay = match next {
                Next::Hedge(_, delay) => Some(delay),
                _ => match schedule(latest_sent) {
                    Next::Hedge(at, delay) if at <= Instant::now() => Some(delay),
                    later => {
                        next = later;
                        None
                    }
                },
            };
            if let Some(delay) = delay {
                let permit = window.claim_hedge(kind).then(|| window.try_acquire(kind));
                next = match permit {
                    Some(Some(mut permit)) => {
                        let now = Instant::now();
                        latest_sent = now;
                        let slot = sent_count - 1;
                        let request = Box::pin(permit.track(make()));
                        hedges[slot] = Some(Attempt {
                            request,
                            permit: Some(permit),
                            sent: now,
                        });
                        sent_count += 1;
                        if sent_count > MAX_HEDGES {
                            Next::Done
                        } else {
                            Next::Hedge(now + delay, delay)
                        }
                    }
                    Some(None) => {
                        window.unclaim_hedge(kind);
                        Next::Hedge(Instant::now() + RECHECK.min(delay), delay)
                    }
                    None => Next::Check(Instant::now() + RECHECK),
                };
            }
        }

        let any_live = first_permit.is_some()
            || hedges
                .iter()
                .any(|h| h.as_ref().is_some_and(|a| a.permit.is_some()));
        if !any_live {
            break;
        }

        let until = match next {
            Next::Check(at) | Next::Hedge(at, _) => at.min(deadline),
            Next::Done => deadline,
        };

        let poll_any = std::future::poll_fn(|cx| {
            if first_permit.is_some()
                && let std::task::Poll::Ready(out) = first_fut.as_mut().poll(cx)
            {
                return std::task::Poll::Ready((0usize, out));
            }
            for (idx, slot) in hedges.iter_mut().enumerate() {
                if let Some(attempt) = slot.as_mut()
                    && attempt.permit.is_some()
                    && let std::task::Poll::Ready(out) = attempt.request.as_mut().poll(cx)
                {
                    return std::task::Poll::Ready((idx + 1, out));
                }
            }
            std::task::Poll::Pending
        });

        match timeout_at(until, poll_any).await {
            Ok((which, out)) => {
                if which == 0 {
                    let permit = first_permit.take().expect("a live request holds its slot");
                    permit.finish(outcome(Some(&out), started.elapsed()));
                } else {
                    let attempt = hedges[which - 1].as_mut().expect("a live hedge exists");
                    let permit = attempt
                        .permit
                        .take()
                        .expect("a live request holds its slot");
                    permit.finish(outcome(Some(&out), attempt.sent.elapsed()));
                }
                if is_ok(&out) {
                    if which > 0 && first_permit.is_some() {
                        window.record_censored(kind, started.elapsed());
                    }
                    discarded.extend(fallback);
                    return Sent {
                        answer: Some(out),
                        latency: started.elapsed(),
                        hedged: sent_count > 1,
                        discarded,
                    };
                }
                let out_rank = rank(&out);
                fallback = match fallback {
                    Some(kept) if out_rank > rank(&kept) => {
                        discarded.push(kept);
                        Some(out)
                    }
                    Some(kept) => {
                        discarded.push(out);
                        Some(kept)
                    }
                    None => Some(out),
                };
                if out_rank >= 2 {
                    return Sent {
                        answer: fallback,
                        latency: started.elapsed(),
                        hedged: sent_count > 1,
                        discarded,
                    };
                }
            }
            Err(_) if Instant::now() >= deadline => {
                if let Some(permit) = first_permit.take() {
                    permit.finish(outcome(None, started.elapsed()));
                }
                for attempt in hedges.iter_mut().flatten() {
                    if let Some(permit) = attempt.permit.take() {
                        permit.finish(outcome(None, attempt.sent.elapsed()));
                    }
                }
                break;
            }
            Err(_) => {
                trigger_hedge = true;
            }
        }
    }
    Sent {
        answer: fallback,
        latency: started.elapsed(),
        hedged: sent_count > 1,
        discarded,
    }
}

#[cfg(test)]
#[path = "hedge_tests.rs"]
mod tests;
