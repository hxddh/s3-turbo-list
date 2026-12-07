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
pub(crate) struct Sent<A, X> {
    /// The response and its companion (e.g. the fast parser's slot); `None`
    /// when no request answered before the deadline.
    pub(crate) answer: Option<(A, X)>,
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
/// the first send, hedging it when it is slow. `outcome` reads what an
/// answer (`None`: no answer in time) tells the window; `is_ok` whether an
/// answer is the page (an error answer waits for the other requests);
/// `rank` how decisive an error is, when every request fails: the highest
/// is the answer (e.g. a setup error over a transient one), the earliest
/// on a tie.
pub(crate) async fn send_page<A, X, F, Fut>(
    window: &Window,
    kind: Kind,
    timeout: Duration,
    mut make: F,
    outcome: impl Fn(Option<&A>, Duration) -> Outcome,
    is_ok: impl Fn(&A) -> bool,
    rank: impl Fn(&A) -> u8,
) -> Sent<A, X>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = (A, X)>,
{
    let permit = window.acquire(kind).await;
    let started = Instant::now();
    let deadline = started + timeout;
    // When a hedge is due, read off the latest request's age: a page sent
    // before the delay was known is hedged as soon as it is.
    let schedule = |since: Instant| match window.hedge_delay(kind) {
        Some(delay) => Next::Hedge(since + delay, delay),
        None => Next::Check(Instant::now() + RECHECK),
    };
    let mut next = schedule(started);
    let first_fut = make();
    tokio::pin!(first_fut);
    let mut first_permit = Some(permit);

    // Zero-allocation fast path: 99% of requests succeed before the first
    // hedge/check timer fires, avoiding Box::pin, Vec, and select_all.
    let first_until = match next {
        Next::Check(at) | Next::Hedge(at, _) => at.min(deadline),
        Next::Done => deadline,
    };
    let mut fallback: Option<(A, X)> = None;
    let mut discarded: Vec<A> = Vec::new();
    let mut hedges: [Option<Attempt<'_, Fut>>; MAX_HEDGES] = std::array::from_fn(|_| None);
    let mut sent_count: usize = 1;
    let mut latest_sent = started;

    match timeout_at(first_until, first_fut.as_mut()).await {
        Ok(out) => {
            if let Some(p) = first_permit.take() {
                p.finish(outcome(Some(&out.0), started.elapsed()));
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
                    // Known now: due already, or later.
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
                    Some(Some(permit)) => {
                        let now = Instant::now();
                        latest_sent = now;
                        let slot = sent_count - 1;
                        hedges[slot] = Some(Attempt {
                            request: Box::pin(make()),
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
                        // No free slot right now: give the claim back and
                        // recheck shortly rather than waiting a full hedge delay.
                        window.unclaim_hedge(kind);
                        Next::Hedge(Instant::now() + RECHECK.min(delay), delay)
                    }
                    // The budget is spent for now, or the endpoint pushed
                    // back: ask again shortly (the budget grows with the
                    // side's requests).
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

        // Poll whichever of the 1..=3 live attempts is ready without allocating.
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
                    permit.finish(outcome(Some(&out.0), started.elapsed()));
                } else {
                    let attempt = hedges[which - 1].as_mut().expect("a live hedge exists");
                    let permit = attempt
                        .permit
                        .take()
                        .expect("a live request holds its slot");
                    permit.finish(outcome(Some(&out.0), attempt.sent.elapsed()));
                }
                if is_ok(&out.0) {
                    // Requests still out are dropped with their slots. Feed the
                    // stalled original request's elapsed time as a censored
                    // lower bound so sustained slowdowns raise P90 instead of
                    // causing survivor-bias hedge storms.
                    if which > 0 && first_permit.is_some() {
                        window.record_censored(kind, started.elapsed());
                    }
                    discarded.extend(fallback.map(|(a, _)| a));
                    return Sent {
                        answer: Some(out),
                        latency: started.elapsed(),
                        hedged: sent_count > 1,
                        discarded,
                    };
                }
                fallback = match fallback {
                    Some(kept) if rank(&out.0) > rank(&kept.0) => {
                        discarded.push(kept.0);
                        Some(out)
                    }
                    Some(kept) => {
                        discarded.push(out.0);
                        Some(kept)
                    }
                    None => Some(out),
                };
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
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A window whose recent pages took 30 ms (hedge delay: 120 ms).
    async fn warmed(max: usize) -> Window {
        let w = Window::new(max);
        for _ in 0..32 {
            w.acquire(Kind::List)
                .await
                .finish(Outcome::Answered(Duration::from_millis(30)));
        }
        w
    }

    fn outcome(a: Option<&Result<u32, ()>>, latency: Duration) -> Outcome {
        match a {
            None => Outcome::TimedOut,
            Some(_) => Outcome::Answered(latency),
        }
    }

    /// Requests that answer `Ok(n)` (the n-th sent) after `delays[n]`.
    fn requests(
        delays: &'static [u64],
        calls: Arc<AtomicUsize>,
    ) -> impl FnMut() -> std::pin::Pin<Box<dyn Future<Output = (Result<u32, ()>, ())> + Send>> {
        move || {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(delays[n])).await;
                (Ok(n as u32), ())
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_page_is_hedged_and_the_first_answer_wins() {
        let w = warmed(10).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let started = Instant::now();
        let sent = send_page(
            &w,
            Kind::List,
            Duration::from_secs(60),
            requests(&[6_000, 30], Arc::clone(&calls)),
            outcome,
            |a| a.is_ok(),
            |_| 0,
        )
        .await;
        assert!(sent.hedged);
        assert_eq!(sent.answer.unwrap().0, Ok(1), "the hedge answered first");
        assert!(started.elapsed() < Duration::from_millis(200));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(w.stats().hedged, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_hedge_is_followed_by_one_more() {
        let w = warmed(10).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let started = Instant::now();
        let sent = send_page(
            &w,
            Kind::List,
            Duration::from_secs(60),
            requests(&[6_000, 6_000, 30], Arc::clone(&calls)),
            outcome,
            |a| a.is_ok(),
            |_| 0,
        )
        .await;
        assert_eq!(sent.answer.unwrap().0, Ok(2), "the second hedge answered");
        assert!(started.elapsed() < Duration::from_millis(400));
        assert_eq!(calls.load(Ordering::SeqCst), 3, "at most two hedges");
        assert_eq!(w.stats().hedged, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_hedge_takes_only_a_free_slot() {
        // One slot, held by the page itself: no hedge can be sent.
        let w = warmed(1).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let sent = send_page(
            &w,
            Kind::List,
            Duration::from_secs(60),
            requests(&[1_000], Arc::clone(&calls)),
            outcome,
            |a| a.is_ok(),
            |_| 0,
        )
        .await;
        assert!(!sent.hedged);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(w.stats().hedged, 0, "an unsent hedge is given back");
    }

    #[tokio::test(start_paused = true)]
    async fn a_page_answering_in_time_is_not_hedged() {
        let w = warmed(10).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let sent = send_page(
            &w,
            Kind::List,
            Duration::from_secs(60),
            requests(&[90], Arc::clone(&calls)),
            outcome,
            |a| a.is_ok(),
            |_| 0,
        )
        .await;
        assert!(!sent.hedged);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(w.stats().hedged, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_is_hedged_before_latencies_are_known_or_after_a_throttle() {
        let cold = Window::new(10);
        let calls = Arc::new(AtomicUsize::new(0));
        let sent = send_page(
            &cold,
            Kind::List,
            Duration::from_secs(60),
            requests(&[6_000], Arc::clone(&calls)),
            outcome,
            |a| a.is_ok(),
            |_| 0,
        )
        .await;
        assert!(!sent.hedged, "no latency known while it was out");

        // A page sent before latencies were known is hedged once they are.
        let w = Window::new(10);
        let calls = Arc::new(AtomicUsize::new(0));
        let page = send_page(
            &w,
            Kind::List,
            Duration::from_secs(60),
            requests(&[6_000, 30], Arc::clone(&calls)),
            outcome,
            |a| a.is_ok(),
            |_| 0,
        );
        let warm = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            for _ in 0..32 {
                w.acquire(Kind::List)
                    .await
                    .finish(Outcome::Answered(Duration::from_millis(30)));
            }
        };
        let started = Instant::now();
        let (sent, ()) = tokio::join!(page, warm);
        assert!(sent.hedged);
        assert_eq!(sent.answer.unwrap().0, Ok(1));
        assert!(started.elapsed() < Duration::from_millis(400));

        let w = warmed(10).await;
        w.acquire(Kind::List).await.finish(Outcome::Throttled);
        assert_eq!(
            w.hedge_delay(Kind::List),
            None,
            "the endpoint is shedding load"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn hedges_stay_within_the_budget() {
        let w = warmed(10).await;
        // 32 pages answered: a budget of 4 + 5% of 32 = 5.
        let mut hedged = 0;
        for _ in 0..8 {
            let calls = Arc::new(AtomicUsize::new(0));
            let sent = send_page(
                &w,
                Kind::List,
                Duration::from_secs(60),
                requests(&[6_000, 30], calls),
                outcome,
                |a| a.is_ok(),
                |_| 0,
            )
            .await;
            hedged += sent.hedged as u64;
        }
        assert_eq!(hedged, w.stats().hedged);
        assert!(hedged <= 6, "{}", hedged);
        assert!(hedged >= 4, "{}", hedged);
    }

    #[tokio::test(start_paused = true)]
    async fn an_error_answer_waits_for_the_other_request() {
        let w = warmed(10).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&calls);
        // The first fails slowly-but-before the hedge; the hedge succeeds.
        let make = move || {
            let n = c.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                if n == 0 {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    (Err(()), ())
                } else {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    (Ok(7u32), ())
                }
            }) as std::pin::Pin<Box<dyn Future<Output = (Result<u32, ()>, ())> + Send>>
        };
        let sent = send_page(
            &w,
            Kind::List,
            Duration::from_secs(60),
            make,
            outcome,
            |a| a.is_ok(),
            |_| 0,
        )
        .await;
        assert!(sent.hedged);
        assert_eq!(sent.answer.unwrap().0, Ok(7));
    }

    /// Requests answering `script[n].1` after `script[n].0` ms.
    fn scripted<E: Copy + Send + Sync + 'static>(
        script: &'static [(u64, Result<u32, E>)],
        calls: Arc<AtomicUsize>,
    ) -> impl FnMut() -> std::pin::Pin<Box<dyn Future<Output = (Result<u32, E>, ())> + Send>> {
        move || {
            let (delay, answer) = script[calls.fetch_add(1, Ordering::SeqCst)];
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(delay)).await;
                (answer, ())
            })
        }
    }

    fn answered<E>(a: Option<&Result<u32, E>>, latency: Duration) -> Outcome {
        match a {
            None => Outcome::TimedOut,
            Some(_) => Outcome::Answered(latency),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_the_page_does_not_use_is_handed_back() {
        // 0 ms: the page; 120 ms: a hedge; 200 ms: the page is refused
        // (a throttle, say); 240 ms: a second hedge; 270 ms: the first hedge
        // succeeds. The refusal is an answer the endpoint gave: it comes
        // back for the caller to count and trace.
        let w = warmed(10).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let sent = send_page(
            &w,
            Kind::List,
            Duration::from_secs(60),
            scripted(
                &[(200, Err(())), (150, Ok(9)), (1_000, Ok(10))],
                Arc::clone(&calls),
            ),
            answered,
            |a| a.is_ok(),
            |_| 1,
        )
        .await;
        assert_eq!(sent.answer.unwrap().0, Ok(9));
        assert_eq!(sent.discarded, vec![Err(())]);
    }

    #[tokio::test(start_paused = true)]
    async fn when_every_request_fails_the_most_decisive_error_is_the_answer() {
        // 150 ms: the page fails transiently (rank 1); 220 ms: the hedge
        // fails on the setup (rank 2); the second hedge outlives the
        // deadline. The setup error is the answer, though it came second
        // (1.7.0 kept the first).
        let w = warmed(10).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let sent = send_page(
            &w,
            Kind::List,
            Duration::from_secs(1),
            scripted(
                &[(150, Err(1u8)), (100, Err(2u8)), (5_000, Ok(0))],
                Arc::clone(&calls),
            ),
            answered,
            |a| a.is_ok(),
            |a| match a {
                Err(rank) => *rank,
                Ok(_) => 0,
            },
        )
        .await;
        assert_eq!(sent.answer.unwrap().0, Err(2));
        assert_eq!(sent.discarded, vec![Err(1)]);
    }

    #[tokio::test(start_paused = true)]
    async fn no_answer_before_the_deadline_is_a_timeout() {
        let w = warmed(10).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let sent = send_page(
            &w,
            Kind::List,
            Duration::from_secs(1),
            requests(&[6_000, 6_000, 6_000], calls),
            outcome,
            |a| a.is_ok(),
            |_| 0,
        )
        .await;
        assert!(sent.hedged);
        assert!(sent.answer.is_none());
    }
}
