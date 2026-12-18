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
) -> impl FnMut() -> std::pin::Pin<Box<dyn Future<Output = Result<u32, ()>> + Send>> {
    move || {
        let n = calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(delays[n])).await;
            Ok(n as u32)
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
    assert_eq!(sent.answer.unwrap(), Ok(1), "the hedge answered first");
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
    assert_eq!(sent.answer.unwrap(), Ok(2), "the second hedge answered");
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
    assert_eq!(sent.answer.unwrap(), Ok(1));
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
                Err(())
            } else {
                tokio::time::sleep(Duration::from_millis(100)).await;
                Ok(7u32)
            }
        }) as std::pin::Pin<Box<dyn Future<Output = Result<u32, ()>> + Send>>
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
    assert_eq!(sent.answer.unwrap(), Ok(7));
}

/// Requests answering `script[n].1` after `script[n].0` ms.
fn scripted<E: Copy + Send + Sync + 'static>(
    script: &'static [(u64, Result<u32, E>)],
    calls: Arc<AtomicUsize>,
) -> impl FnMut() -> std::pin::Pin<Box<dyn Future<Output = Result<u32, E>> + Send>> {
    move || {
        let (delay, answer) = script[calls.fetch_add(1, Ordering::SeqCst)];
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(delay)).await;
            answer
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
    assert_eq!(sent.answer.unwrap(), Ok(9));
    assert_eq!(sent.discarded, vec![Err(())]);
}

#[tokio::test(start_paused = true)]
async fn when_every_request_fails_the_most_decisive_error_is_the_answer() {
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
    assert_eq!(sent.answer.unwrap(), Err(2));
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
