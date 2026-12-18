use super::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test(start_paused = true)]
async fn send_hedges_slow_probe_and_returns_fastest_answer() {
    let window = crate::window::Window::new(8);
    for _ in 0..32 {
        let slot = window.acquire(Kind::List).await;
        slot.finish(Outcome::Answered(Duration::from_millis(30)));
    }

    let attempt = Arc::new(AtomicUsize::new(0));
    let value = send::<usize, _, _>(&window, 5, || {
        let n = attempt.fetch_add(1, Ordering::SeqCst) + 1;
        async move {
            if n == 1 {
                tokio::time::sleep(Duration::from_secs(2)).await;
                Ok(1usize)
            } else {
                tokio::time::sleep(Duration::from_millis(5)).await;
                Ok(n)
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
}
