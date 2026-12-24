use super::*;

const HEDGE_SAMPLES: usize = 64;

fn open(max: usize) -> Arc<Window> {
    open_with_trace(max, None)
}

fn open_auto(ceiling: usize) -> Arc<Window> {
    open_auto_with_trace(ceiling, None)
}

#[tokio::test]
async fn head_requests_share_the_cap_but_not_the_page_statistics() {
    let w = Window::new(2);
    for _ in 0..32 {
        w.acquire(Kind::List)
            .await
            .finish(Outcome::Answered(Duration::from_millis(100)));
    }
    let delay = w.hedge_delay(Kind::List);
    let timeout = w.timeout(Duration::from_millis(1));
    // Fast, bodiless HEAD answers: no page latency, no page count.
    for _ in 0..200 {
        w.acquire(Kind::Head)
            .await
            .finish(Outcome::Answered(Duration::from_millis(2)));
    }
    let stats = w.stats();
    assert_eq!(stats.list_requests, 32);
    assert_eq!(stats.head_requests, 200);
    assert_eq!(
        w.hedge_delay(Kind::List),
        delay,
        "the hedge delay reads pages only"
    );
    assert_eq!(w.timeout(Duration::from_millis(1)), timeout);
    // A HEAD holds a whole slot of the cap...
    let held = [w.acquire(Kind::Head).await, w.acquire(Kind::List).await];
    assert!(w.try_acquire(Kind::Head).is_none(), "-c 2 is two requests");
    drop(held);
    // ...and a throttled HEAD shrinks the window.
    w.acquire(Kind::Head).await.finish(Outcome::Throttled);
    assert_eq!(w.limit(), 1);
}

#[tokio::test]
async fn a_later_hedge_keeps_the_same_quiet_period_as_the_first() {
    // Pages of 100 ms: the quiet period after a pushback is 20 medians,
    // 2 s. A throttle 1.5 s ago is inside it for both questions.
    let w = Window::new(10);
    for _ in 0..32 {
        w.acquire(Kind::List)
            .await
            .finish(Outcome::Answered(Duration::from_millis(100)));
    }
    let t1 = Instant::now() - Duration::from_millis(1500);
    w.state.lock().unwrap().last_decrease = Some(t1);
    w.sync_last_decrease(Some(t1));
    assert_eq!(w.hedge_delay(Kind::List), None);
    assert!(
        !w.claim_hedge(Kind::List),
        "1.7.0 checked only the 1 s floor here"
    );
    let t2 = Instant::now() - Duration::from_secs(3);
    w.state.lock().unwrap().last_decrease = Some(t2);
    w.sync_last_decrease(Some(t2));
    assert!(w.hedge_delay(Kind::List).is_some());
    assert!(w.claim_hedge(Kind::List));
}

#[tokio::test]
async fn throttles_shrink_the_window_once_per_round_trip() {
    let w = Window::new(100);
    assert_eq!(w.limit(), 100, "opens at -c");
    w.acquire(Kind::List)
        .await
        .finish(Outcome::Answered(Duration::from_millis(30)));
    for _ in 0..5 {
        w.acquire(Kind::List).await.finish(Outcome::Throttled);
    }
    assert_eq!(w.limit(), 70, "a burst of rejections counts once");
    tokio::time::sleep(Duration::from_millis(120)).await;
    w.acquire(Kind::List).await.finish(Outcome::TimedOut);
    assert_eq!(w.limit(), 49);
}

#[tokio::test]
async fn answers_grow_the_window_back_to_its_max() {
    let w = Window::new(4);
    w.acquire(Kind::List).await.finish(Outcome::Throttled);
    assert_eq!(w.limit(), 2);
    for _ in 0..40 {
        w.acquire(Kind::List)
            .await
            .finish(Outcome::Answered(Duration::from_millis(10)));
    }
    assert_eq!(w.limit(), 4, "never past -c");
}

#[tokio::test]
async fn requests_past_the_window_wait() {
    // Two slots: one page and three probes fill them.
    let w = std::sync::Arc::new(Window::new(2));
    let a = w.acquire(Kind::List).await;
    let probes = [
        w.acquire(Kind::Probe).await,
        w.acquire(Kind::Probe).await,
        w.acquire(Kind::Probe).await,
    ];
    let waiting = {
        let w = w.clone();
        tokio::spawn(async move {
            let p = w.acquire(Kind::List).await;
            p.finish(Outcome::Abandoned);
        })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!waiting.is_finished());
    a.finish(Outcome::Answered(Duration::from_millis(5)));
    tokio::time::timeout(Duration::from_secs(1), waiting)
        .await
        .unwrap()
        .unwrap();
    // Unfinished probe permits must not be counted until they complete.
    assert_eq!(w.stats().probes, 0);
    let [p1, p2, p3] = probes;
    p1.finish(Outcome::Answered(Duration::from_millis(5)));
    p2.finish(Outcome::Abandoned);
    drop(p3); // cancelled before dispatch -> must NOT increment `stats.probes`
    let stats = w.stats();
    assert_eq!(
        (stats.list_requests, stats.probes, stats.peak_concurrency),
        (2, 2, 2)
    );
}

#[test]
fn timeouts_follow_latency_within_bounds() {
    let w = Window::new(8);
    let floor = Duration::from_secs(10);
    assert_eq!(w.timeout(floor), floor);
    w.cached_latency_us.store(3_000_000, Ordering::Release);
    assert_eq!(w.timeout(floor), Duration::from_secs(30));
    w.cached_latency_us.store(30_000_000, Ordering::Release);
    assert_eq!(w.timeout(floor), MAX_TIMEOUT);
    w.cached_latency_us.store(30_000, Ordering::Release);
    assert_eq!(w.probe_deadline(floor), MIN_PROBE_DEADLINE);
}

#[test]
fn latency_hist_tracks_skewed_percentiles_in_constant_memory() {
    let mut h = LatencyHist::default();
    for _ in 0..90 {
        h.record(20.0);
    }
    for _ in 0..10 {
        h.record(400.0);
    }
    let (p50, p90) = h.percentiles().unwrap();
    assert!((p50 - 20.0).abs() <= 1.0, "p50={p50}");
    assert!((20.0..=450.0).contains(&p90), "p90={p90}");
}

#[tokio::test]
async fn each_side_has_its_own_window() {
    let (left, right) = (open(10), open(10));
    left.acquire(Kind::List).await.finish(Outcome::Throttled);
    assert_eq!(left.limit(), 7);
    assert_eq!(
        right.limit(),
        10,
        "a throttled side does not slow the other"
    );
    right
        .acquire(Kind::List)
        .await
        .finish(Outcome::Answered(Duration::from_millis(5)));
    let total = aggregate_stats(&[left, right]);
    assert_eq!(total.list_requests, 2);
    assert_eq!(total.final_limit, 17);
}

#[tokio::test]
async fn without_c_the_cap_rises_to_the_endpoint_latency() {
    let w = open_auto(AUTO_CEILING);
    assert_eq!(w.limit(), AUTO_START);
    // Quiet samples at 200 ms: enough in flight to keep every core busy
    // (`PAGES_PER_CORE_SECOND`), within the ceiling.
    for _ in 0..AUTO_SAMPLES {
        w.acquire(Kind::List)
            .await
            .finish(Outcome::Answered(Duration::from_millis(200)));
    }
    let cores = std::thread::available_parallelism().map_or(4, |n| n.get());
    let expected = ((cores as f64 * PAGES_PER_CORE_SECOND * 0.2).round() as usize)
        .clamp(AUTO_START, AUTO_CEILING);
    assert_eq!(w.limit(), expected);
    // Probes + 1 cold-TLS List page must NOT lock the cap early: a warm
    // 2nd List page at 5 ms must keep the LAN cap via min(200, 5) = 5 ms.
    let cold_tls = open_auto(AUTO_CEILING);
    cold_tls
        .acquire(Kind::Probe)
        .await
        .finish(Outcome::Answered(Duration::from_millis(200)));
    cold_tls
        .acquire(Kind::List)
        .await
        .finish(Outcome::Answered(Duration::from_millis(200)));
    assert_eq!(
        cold_tls.limit(),
        AUTO_START,
        "single List page after a probe must not lock the auto cap"
    );
    cold_tls
        .acquire(Kind::List)
        .await
        .finish(Outcome::Answered(Duration::from_millis(5)));
    assert_eq!(
        cold_tls.limit(),
        AUTO_START,
        "min of (cold 200ms, warm 5ms) must keep LAN cap"
    );
    // A fast endpoint keeps the start.
    let fast = open_auto(AUTO_CEILING);
    for _ in 0..AUTO_SAMPLES {
        fast.acquire(Kind::List)
            .await
            .finish(Outcome::Answered(Duration::from_millis(5)));
    }
    assert_eq!(fast.limit(), AUTO_START);
}

#[tokio::test]
async fn without_c_head_requests_open_the_window_to_the_ceiling() {
    let w = open_auto(AUTO_CEILING);
    for _ in 0..AUTO_SAMPLES {
        w.acquire(Kind::List)
            .await
            .finish(Outcome::Answered(Duration::from_millis(5)));
    }
    assert_eq!(w.limit(), AUTO_START);
    w.acquire(Kind::Head)
        .await
        .finish(Outcome::Answered(Duration::from_millis(5)));
    assert_eq!(w.limit(), AUTO_CEILING);
    // It still shrinks when the endpoint pushes back.
    w.acquire(Kind::Head).await.finish(Outcome::Throttled);
    assert!(w.limit() < AUTO_CEILING);
    // With `-c`, HEADs keep it.
    let capped = open(16);
    capped
        .acquire(Kind::Head)
        .await
        .finish(Outcome::Answered(Duration::from_millis(5)));
    assert_eq!(capped.limit(), 16);
}

#[tokio::test(start_paused = true)]
async fn a_first_head_opens_a_full_window_and_wakes_its_waiters() {
    let w = open_auto(AUTO_CEILING);
    for _ in 0..AUTO_SAMPLES {
        w.acquire(Kind::List)
            .await
            .finish(Outcome::Answered(Duration::from_millis(5)));
    }
    let held: Vec<_> = (0..AUTO_START)
        .map(|_| w.try_acquire(Kind::List).expect("a free slot"))
        .collect();
    assert!(w.try_acquire(Kind::List).is_none(), "pages fill the window");
    let started = tokio::time::Instant::now();
    // Pages wait for a slot; the first HEAD then opens the window. It
    // takes a slot at once, and wakes the pages, not after a recheck.
    let waiting = futures_util::future::join_all((0..50).map(|_| w.acquire(Kind::List)));
    let head = async {
        tokio::task::yield_now().await;
        w.try_acquire(Kind::Head)
            .expect("the first HEAD opens a full window")
    };
    let (pages, head) = tokio::join!(waiting, head);
    assert_eq!(started.elapsed(), Duration::ZERO, "waiters were not woken");
    assert_eq!(w.limit(), AUTO_CEILING);
    drop((held, pages, head));
}

#[tokio::test]
async fn without_c_the_latency_so_far_gives_a_target() {
    let w = open_auto(AUTO_CEILING);
    assert_eq!(w.latency_target(), None, "no answer yet");
    w.acquire(Kind::Probe)
        .await
        .finish(Outcome::Answered(Duration::from_secs(1)));
    let cores = std::thread::available_parallelism().map_or(4, |n| n.get());
    assert_eq!(
        w.latency_target(),
        Some(
            ((cores as f64 * PAGES_PER_CORE_SECOND).round() as usize)
                .clamp(AUTO_START, AUTO_CEILING)
        )
    );
    // A fast endpoint: never below the start.
    let fast = open_auto(AUTO_CEILING);
    fast.acquire(Kind::List)
        .await
        .finish(Outcome::Answered(Duration::from_millis(1)));
    assert_eq!(fast.latency_target(), Some(AUTO_START));
    // With -c, or once the endpoint pushed back: none.
    let fixed = open(64);
    fixed
        .acquire(Kind::List)
        .await
        .finish(Outcome::Answered(Duration::from_secs(1)));
    assert_eq!(fixed.latency_target(), None);
    w.acquire(Kind::List).await.finish(Outcome::Throttled);
    assert_eq!(w.latency_target(), None);
}

#[tokio::test(start_paused = true)]
async fn a_window_opened_by_page_latency_wakes_every_waiter() {
    let w = open_auto(AUTO_CEILING);
    let held: Vec<_> = (0..AUTO_START)
        .map(|_| w.try_acquire(Kind::List).expect("a free slot"))
        .collect();
    assert!(w.try_acquire(Kind::List).is_none(), "pages fill the window");
    let started = tokio::time::Instant::now();
    // Pages wait; the held pages answer at 1 s, which sets the cap (and
    // opens the window past the waiters, on any core count) once enough
    // have answered.
    let waiting = futures_util::future::join_all((0..200).map(|_| w.acquire(Kind::List)));
    let answer = async {
        tokio::task::yield_now().await;
        for permit in held {
            permit.finish(Outcome::Answered(Duration::from_secs(1)));
        }
    };
    let (pages, ()) = tokio::join!(waiting, answer);
    assert!(w.limit() >= AUTO_START + 200, "window {}", w.limit());
    assert_eq!(started.elapsed(), Duration::ZERO, "waiters were not woken");
    drop(pages);
}

#[tokio::test(start_paused = true)]
async fn a_released_page_wakes_as_many_probes_as_fit() {
    let w = Window::new(2);
    let pages: Vec<_> = (0..2)
        .map(|_| w.try_acquire(Kind::List).expect("a free slot"))
        .collect();
    let started = tokio::time::Instant::now();
    // Three probes wait; one page's release frees room for all three.
    let waiting = futures_util::future::join_all((0..3).map(|_| w.acquire(Kind::Probe)));
    let release = async {
        tokio::task::yield_now().await;
        let mut pages = pages;
        pages.pop().unwrap().finish(Outcome::Abandoned);
        pages
    };
    let (probes, pages) = tokio::join!(waiting, release);
    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "probes waited for a recheck"
    );
    drop((probes, pages));
}

#[tokio::test(start_paused = true)]
async fn aimd_single_slot_growth_wakes_both_waiting_pages_immediately() {
    let w = Window::new(4);
    w.acquire(Kind::List).await.finish(Outcome::Throttled);
    assert_eq!(w.limit(), 2);
    // Prime answered counter to 1 page away from +1 AIMD growth.
    w.acquire(Kind::List)
        .await
        .finish(Outcome::Answered(Duration::from_millis(5)));
    let held1 = w.try_acquire(Kind::List).expect("slot 1");
    let held2 = w.try_acquire(Kind::List).expect("slot 2");
    assert!(w.try_acquire(Kind::List).is_none());
    let started = tokio::time::Instant::now();
    let waiting = futures_util::future::join_all((0..2).map(|_| w.acquire(Kind::List)));
    let release = async {
        tokio::task::yield_now().await;
        // Finishing held2 releases 1 slot AND triggers +1 AIMD growth -> 2 free slots!
        held2.finish(Outcome::Answered(Duration::from_millis(5)));
    };
    let (acquired, ()) = tokio::join!(waiting, release);
    assert_eq!(w.limit(), 3);
    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "second waiter must wake immediately on +1 AIMD growth"
    );
    drop((held1, acquired));
}

#[tokio::test]
async fn probes_and_pages_have_independent_hedge_budgets() {
    let w = Window::new(8);
    for _ in 0..HEDGE_SAMPLES {
        w.acquire(Kind::List)
            .await
            .finish(Outcome::Answered(Duration::from_millis(50)));
    }
    // Exhaust probe hedge budget completely.
    while w.claim_hedge(Kind::Probe) {}
    assert!(!w.claim_hedge(Kind::Probe));
    // Listing page hedge budget must remain completely untouched.
    assert!(w.claim_hedge(Kind::List));
}

#[tokio::test]
async fn heads_and_pages_hedge_by_their_own_latencies_and_budgets() {
    let w = Window::new(8);
    for _ in 0..HEDGE_SAMPLES {
        w.acquire(Kind::List)
            .await
            .finish(Outcome::Answered(Duration::from_secs(2)));
    }
    assert_eq!(w.hedge_delay(Kind::Head), None, "no HEAD answered yet");
    for _ in 0..HEDGE_SAMPLES {
        w.acquire(Kind::Head)
            .await
            .finish(Outcome::Answered(Duration::from_millis(50)));
    }
    // HEADs at 50 ms: hedged past the floor, pages past four medians.
    assert_eq!(
        w.hedge_delay(Kind::Head),
        Some(MIN_HEDGE_DELAY.max(Duration::from_millis(200)))
    );
    assert_eq!(w.hedge_delay(Kind::List), Some(Duration::from_secs(8)));
    // Each kind spends its own budget.
    let head_budget = HEDGE_BASE + (HEDGE_SAMPLES as f64 * HEDGE_SHARE) as u64;
    for _ in 0..head_budget {
        assert!(w.claim_hedge(Kind::Head));
    }
    assert!(!w.claim_hedge(Kind::Head));
    assert!(w.claim_hedge(Kind::List));
    assert_eq!(w.stats().hedged, head_budget + 1);
}

#[tokio::test]
async fn a_window_pushed_back_before_its_first_head_stays_shrunk() {
    let w = open_auto(AUTO_CEILING);
    w.acquire(Kind::List).await.finish(Outcome::Throttled);
    let shrunk = w.limit();
    w.acquire(Kind::Head)
        .await
        .finish(Outcome::Answered(Duration::from_millis(5)));
    assert!(w.limit() <= shrunk + 1, "it grows back additively only");
}

#[tokio::test]
async fn drain_burst_decays_w_max_for_concave_recovery() {
    let w = Window::new(100);
    w.acquire(Kind::List)
        .await
        .finish(Outcome::Answered(Duration::from_millis(50)));
    // First decrease: limit 100 -> 70, w_max = 100.
    w.acquire(Kind::List).await.finish(Outcome::Throttled);
    let w_max_1 = w.state.lock().unwrap().w_max;
    assert!((w_max_1 - 100.0).abs() < 1e-6);
    // Second decrease within 3*round (drain burst, after 1*round=100ms cooldown):
    // limit 70 -> 49, w_max stays <= 100.
    tokio::time::sleep(Duration::from_millis(120)).await;
    w.acquire(Kind::List).await.finish(Outcome::Throttled);
    let limit_2 = w.state.lock().unwrap().limit;
    assert!(limit_2 < 50.0);
    // Third decrease inside burst: limit 49 -> 34.3, w_max decays to 49 / 0.7 = 70 (< 80).
    tokio::time::sleep(Duration::from_millis(120)).await;
    w.acquire(Kind::List).await.finish(Outcome::Throttled);
    let w_max_3 = w.state.lock().unwrap().w_max;
    assert!(
        w_max_3 < 80.0,
        "multi-step drain must decay w_max (got {w_max_3})"
    );
}

#[tokio::test]
async fn is_throttled_decays_after_quiet_recovery_window() {
    let w = Window::new(100);
    assert!(!w.is_throttled());
    w.acquire(Kind::List)
        .await
        .finish(Outcome::Answered(Duration::from_millis(5)));
    w.acquire(Kind::List).await.finish(Outcome::Throttled);
    assert!(
        w.is_throttled(),
        "must report throttled right after decrease"
    );

    // Age `last_decrease` well past the quiet window: `is_throttled()` must decay back to false.
    let past = w
        .started
        .checked_sub(Duration::from_secs(60))
        .unwrap_or(w.started);
    w.sync_last_decrease(Some(past));
    if w.started.elapsed() + Duration::from_secs(60) >= MIN_HEDGE_QUIET {
        // Manually set relative ns far in the past to guarantee deterministic test independent of uptime.
        w.last_decrease_rel_ns.store(
            -(MIN_HEDGE_QUIET.as_nanos() as i64) - 1_000_000_000,
            Ordering::Release,
        );
        assert!(
            !w.is_throttled(),
            "is_throttled() must decay after quiet recovery window instead of latching forever"
        );
    }
}

#[tokio::test]
async fn w_max_preserved_during_backoff_and_is_backing_off_tracks_limit() {
    let w = Window::new(100);
    assert!(!w.is_backing_off());
    w.acquire(Kind::List)
        .await
        .finish(Outcome::Answered(Duration::from_millis(20)));
    assert!(!w.is_backing_off());

    // Pushback shrinks limit 100 -> 70 (w_max = 100) and sets is_backing_off().
    w.acquire(Kind::List).await.finish(Outcome::Throttled);
    assert!(w.is_backing_off(), "limit < max must report is_backing_off");
    let w_max_after_pushback = w.state.lock().unwrap().w_max;
    assert!((w_max_after_pushback - 100.0).abs() < 1e-6);

    // Even if HeadObject opens ceiling on an auto window after pushback,
    // w_max must NOT jump to AUTO_CEILING while last_decrease is set.
    let auto = open_auto(AUTO_CEILING);
    auto.acquire(Kind::List)
        .await
        .finish(Outcome::Answered(Duration::from_millis(20)));
    auto.acquire(Kind::List).await.finish(Outcome::Throttled);
    let auto_w_max = auto.state.lock().unwrap().w_max;
    auto.acquire(Kind::Head)
        .await
        .finish(Outcome::Answered(Duration::from_millis(10)));
    assert_eq!(
        auto.state.lock().unwrap().w_max,
        auto_w_max,
        "open_for_heads must not inflate w_max after pushback"
    );
    assert!(auto.is_backing_off());
}

#[tokio::test]
async fn auto_window_sizes_from_full_page_list_latency_not_probe_latency() {
    let w = open_auto(AUTO_CEILING);
    // Multiple fast max-keys=1 probes must NOT prematurely lock auto_ceiling
    // at a low LAN cap.
    for _ in 0..4 {
        w.acquire(Kind::Probe)
            .await
            .finish(Outcome::Answered(Duration::from_millis(15)));
    }
    assert_eq!(
        w.limit(),
        AUTO_START,
        "probes alone must not close auto_ceiling"
    );
    assert!(
        w.state.lock().unwrap().auto_ceiling.is_some(),
        "auto_ceiling must remain open until a full-page List response arrives"
    );

    // First full-page List response alone keeps auto_ceiling open (filtering
    // cold TLS/TCP handshake outliers); the 2nd quiet List page locks the
    // window from the 200ms List latency (not diluted by 15ms probes).
    w.acquire(Kind::List)
        .await
        .finish(Outcome::Answered(Duration::from_millis(200)));
    assert!(
        w.state.lock().unwrap().auto_ceiling.is_some(),
        "auto_ceiling must wait for AUTO_SAMPLES=2 full-page List responses"
    );
    w.acquire(Kind::List)
        .await
        .finish(Outcome::Answered(Duration::from_millis(200)));
    assert_eq!(
        w.limit(),
        latency_cap(200.0).clamp(AUTO_START, AUTO_CEILING)
    );
    assert!(w.limit() > latency_cap(15.0).clamp(AUTO_START, AUTO_CEILING));
    assert!(w.state.lock().unwrap().auto_ceiling.is_none());
}

#[test]
fn open_auto_respects_ceiling_below_auto_start() {
    let w = open_auto(10);
    assert_eq!(w.limit(), 10);
    assert_eq!(w.state.lock().unwrap().max, 10);
}

#[test]
fn probe_try_acquire_yields_to_waiting_list_pages() {
    let w = Window::new(4);
    assert!(w.try_acquire(Kind::Probe).is_some());
    w.page_waiters
        .store(1, std::sync::atomic::Ordering::Release);
    assert!(
        w.try_acquire(Kind::Probe).is_none(),
        "probes must yield to waiting data pages"
    );
    assert!(
        w.try_acquire(Kind::List).is_some(),
        "waiting data pages must still acquire normally"
    );
    w.page_waiters
        .store(0, std::sync::atomic::Ordering::Release);
    assert!(w.try_acquire(Kind::Probe).is_some());
}
