use super::*;

trait SegmentOrderTestExt<T> {
    fn acquire<'a>(
        &'a self,
        id: usize,
        key: &'a str,
        waiting: impl Fn(bool) + 'a,
    ) -> impl std::future::Future<Output = PagePermit<'a, T>> + 'a
    where
        T: 'a;
    fn release(&self);
    fn pages(&self) -> usize;
    fn bytes(&self) -> usize;
}

impl<T> SegmentOrderTestExt<T> for SegmentOrder<T> {
    fn acquire<'a>(
        &'a self,
        id: usize,
        key: &'a str,
        waiting: impl Fn(bool) + 'a,
    ) -> impl std::future::Future<Output = PagePermit<'a, T>> + 'a
    where
        T: 'a,
    {
        self.acquire_with_bytes(id, key, 0, waiting)
    }
    fn release(&self) {
        self.release_bytes(0);
    }
    fn pages(&self) -> usize {
        self.inner.lock().unwrap().pages
    }
    fn bytes(&self) -> usize {
        self.inner.lock().unwrap().bytes
    }
}

async fn walk(order: &SegmentOrder) -> Vec<usize> {
    let mut out = Vec::new();
    let mut cur = order.first();
    while let Some(id) = cur {
        out.push(id);
        cur = order.successor(id).await;
    }
    out
}

#[tokio::test]
async fn children_go_right_after_their_parent() {
    let order = SegmentOrder::<Batch>::new(3);
    order.insert_after(0, 10); // 0 splits: (cut, end0] -> 10
    order.insert_after(0, 11); // 0 splits lower: 11 before 10
    order.insert_after(10, 12); // 10 splits: 12 after 10
    for id in [0, 1, 2, 10, 11, 12] {
        order.seal(id);
    }
    assert_eq!(walk(&order).await, vec![0, 11, 10, 12, 1, 2]);
}

#[tokio::test]
async fn successor_waits_for_the_seal() {
    let order = std::sync::Arc::new(SegmentOrder::<Batch>::new(2));
    let waiter = {
        let order = order.clone();
        tokio::spawn(async move { order.successor(0).await })
    };
    tokio::task::yield_now().await;
    order.insert_after(0, 5);
    order.seal(0);
    assert_eq!(waiter.await.unwrap(), Some(5));
}

#[tokio::test]
async fn seal_all_releases_waiters_and_closes_unstarted_channels() {
    let order = std::sync::Arc::new(SegmentOrder::<Batch>::new(2));
    let mut rx1 = order.take_receiver(1).unwrap();
    {
        let _guard = SealOnDrop(&order);
    }
    assert_eq!(order.successor(0).await, Some(1));
    assert!(
        rx1.recv().await.is_none(),
        "unstarted segment reads as closed"
    );
}

#[tokio::test]
async fn reach_counts_from_where_the_merge_reads() {
    let order = SegmentOrder::<Batch>::new(3);
    // 0 -> 5 -> 1 -> 2: a child cut from 0 comes right after it.
    order.insert_after(0, 5);
    assert!(order.within_reach(0, 1));
    assert!(order.within_reach(5, 2) && !order.within_reach(1, 2));
    // The merge moves on to 5: reach now counts from there.
    let _ = order.take_receiver(0);
    let _ = order.take_receiver(5);
    assert!(order.within_reach(2, 3));
    assert!(!order.within_reach(0, 3), "behind the merge");
}

#[tokio::test]
async fn finished_segments_take_no_place_in_reach() {
    let order = SegmentOrder::<Batch>::new(10);
    assert!(!order.within_reach(5, 3));
    // 1 to 4 finished (holding pages for the merge): 5 is the third
    // segment still listing.
    for id in 1..5 {
        order.seal(id);
    }
    assert!(order.within_reach(5, 3));
    assert!(!order.within_reach(7, 3));
    // The walk is bounded: past WITHIN_STEPS per place, nothing is near.
    let many = SegmentOrder::<Batch>::new(100);
    for id in 1..99 {
        many.seal(id);
    }
    assert!(many.within_reach(99, 7), "98 finished, within 7 x 16");
    assert!(!many.within_reach(99, 6), "past 6 x 16 steps");
}

#[tokio::test(start_paused = true)]
async fn a_waiter_dropped_while_waiting_leaves_the_queue() {
    let order = budgeted(200, 2);
    let far = NEAR_SEGMENTS + 10;
    assert!(take(&order, far, "m").await);
    // The lowest key waits, then its task is aborted.
    let low = {
        let order = Arc::clone(&order);
        tokio::spawn(async move { order.acquire(far + 1, "a", |_| {}).await.sent() })
    };
    tokio::task::yield_now().await;
    let high = {
        let order = Arc::clone(&order);
        tokio::spawn(async move { order.acquire(far + 2, "z", |_| {}).await.sent() })
    };
    tokio::task::yield_now().await;
    low.abort();
    let _ = low.await;
    order.release();
    tokio::time::timeout(std::time::Duration::from_secs(1), high)
        .await
        .expect("the page goes to the next waiter, not to the aborted one")
        .unwrap();
}

/// Segment `id` takes a page (and keeps it counted, as a sent batch),
/// unless that takes longer than a second of (paused) time.
async fn take(order: &Arc<SegmentOrder>, id: usize, key: &str) -> bool {
    let order = Arc::clone(order);
    let key = key.to_string();
    let task = tokio::spawn(async move { order.acquire(id, &key, |_| {}).await.sent() });
    tokio::time::timeout(std::time::Duration::from_secs(1), task)
        .await
        .is_ok()
}

fn budgeted(segments: usize, pages: usize) -> Arc<SegmentOrder> {
    Arc::new(SegmentOrder::<Batch>::new(segments).with_page_budget(pages))
}

#[tokio::test(start_paused = true)]
async fn segments_far_from_the_merge_share_half_the_budget() {
    let order = budgeted(200, 8);
    let far = NEAR_SEGMENTS + 10;
    for i in 0..4 {
        assert!(take(&order, far + i, &format!("k{}", far + i)).await);
    }
    assert!(
        !take(&order, far + 4, "k~").await,
        "half the budget is taken"
    );
    // The segments the merge reaches next still get pages.
    for i in 1..5 {
        assert!(take(&order, i, &format!("a{i}")).await);
    }
    assert_eq!(order.pages(), 8);
    assert!(!take(&order, 5, "a5").await, "the whole budget is taken");
    // The segment the merge reads never waits.
    assert!(take(&order, 0, "a0").await);
    assert_eq!(order.pages(), 9);
}

#[tokio::test(start_paused = true)]
async fn a_page_given_back_goes_to_the_lowest_key_waiting() {
    let order = budgeted(200, 2);
    let far = NEAR_SEGMENTS + 10;
    assert!(take(&order, far, "m").await);
    let waiter = |id: usize, key: &'static str| {
        let order = Arc::clone(&order);
        tokio::spawn(async move { order.acquire(id, key, |_| {}).await.sent() })
    };
    let high = waiter(far + 2, "z");
    tokio::task::yield_now().await;
    let low = waiter(far + 1, "n");
    tokio::task::yield_now().await;
    order.release();
    tokio::time::timeout(std::time::Duration::from_secs(1), low)
        .await
        .expect("the lower key gets the page")
        .unwrap();
    assert!(!high.is_finished(), "the higher key still waits");
    order.release();
    tokio::time::timeout(std::time::Duration::from_secs(1), high)
        .await
        .expect("then the next")
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_page_that_brought_no_rows_is_given_back_on_drop() {
    let order = budgeted(2, 4);
    {
        let _page = order.acquire(1, "a", |_| {}).await;
        assert_eq!(order.pages(), 1);
    }
    assert_eq!(order.pages(), 0);
    order.acquire(1, "a", |_| {}).await.sent();
    assert_eq!(
        order.pages(),
        1,
        "a sent page stays until the merge reads it"
    );
    order.release();
    assert_eq!(order.pages(), 0);
}

#[tokio::test(start_paused = true)]
async fn the_segment_the_merge_moves_to_stops_waiting() {
    let order = budgeted(3, 2);
    assert!(take(&order, 1, "b").await);
    assert!(take(&order, 2, "c").await);
    let waits = Arc::new(std::sync::Mutex::new(Vec::new()));
    let task = {
        let (order, waits) = (Arc::clone(&order), Arc::clone(&waits));
        tokio::spawn(async move {
            order
                .acquire(1, "b2", |w| waits.lock().unwrap().push(w))
                .await
                .sent()
        })
    };
    tokio::task::yield_now().await;
    assert!(!task.is_finished(), "at its budget");
    let _ = order.take_receiver(0);
    let _ = order.take_receiver(1);
    tokio::time::timeout(std::time::Duration::from_secs(1), task)
        .await
        .expect("the merge's own segment never waits")
        .unwrap();
    assert_eq!(*waits.lock().unwrap(), vec![true, false]);
}

#[tokio::test(start_paused = true)]
async fn a_closed_order_lets_every_waiting_segment_go() {
    let order = budgeted(200, 2);
    let far = NEAR_SEGMENTS + 10;
    assert!(take(&order, far, "m").await);
    let task = {
        let order = Arc::clone(&order);
        tokio::spawn(async move { order.acquire(far + 1, "n", |_| {}).await.sent() })
    };
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    order.close();
    tokio::time::timeout(std::time::Duration::from_secs(1), task)
        .await
        .expect("released")
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn an_order_without_a_budget_never_waits() {
    let order = Arc::new(SegmentOrder::<Batch>::new(200));
    for i in 0..100 {
        assert!(take(&order, 150, &format!("k{i:03}")).await);
    }
    assert_eq!(order.pages(), 0);
}

#[tokio::test(start_paused = true)]
async fn wake_lowest_does_not_starve_near_segment_behind_far_waiter() {
    // budget = 2 -> far half-budget = 1.
    // Fill 2 pages so both a far segment (key "a", id = NEAR_SEGMENTS + 5)
    // and a near segment (key "z", id = 1) must wait. Because the far
    // segment has a lexicographically lower key ("a" < "z"), it sits at
    // waiters.iter().next()! Releasing 1 page brings pages from 2 -> 1
    // (in [budget/2, budget)): the far waiter is ineligible, so wake_lowest
    // MUST scan past it and wake the near segment instead of starving it.
    let order = budgeted(NEAR_SEGMENTS + 10, 2);
    let far = NEAR_SEGMENTS + 5;
    assert!(take(&order, 1, "b1").await);
    assert!(take(&order, 2, "b2").await);
    assert_eq!(order.pages(), 2);

    let far_task = {
        let order = Arc::clone(&order);
        tokio::spawn(async move { order.acquire(far, "a", |_| {}).await.sent() })
    };
    let near_task = {
        let order = Arc::clone(&order);
        tokio::spawn(async move { order.acquire(1, "z", |_| {}).await.sent() })
    };
    tokio::task::yield_now().await;
    assert!(!far_task.is_finished());
    assert!(!near_task.is_finished());

    // Release 1 page -> pages drops to 1 (== budget / 2).
    order.release();
    tokio::time::timeout(std::time::Duration::from_secs(1), near_task)
        .await
        .expect("near segment must wake even when a far waiter has a lower key")
        .unwrap();
    assert!(
        !far_task.is_finished(),
        "far waiter must stay paused at half budget"
    );

    order.close();
    let _ = far_task.await;
}

#[tokio::test(start_paused = true)]
async fn equal_key_waiters_never_deadlock_on_acquire() {
    // budget = 4 -> half-budget = 2. Fill 2 pages so far segments wait.
    // Two far segments (`id_lo < id_hi`) wait on the EXACT same key `"same"`.
    // Releasing 1 page (pages -> 1 < budget/2) wakes `id_lo` (lowest in
    // BTreeMap `(key, id)` order); a third caller with `id < id_lo` and
    // key `"same"` must also compare `(key, id)` consistently, and `id_lo`
    // must acquire immediately without deadlocking against `id_hi`.
    let order = budgeted(NEAR_SEGMENTS + 20, 4);
    let id_lo = NEAR_SEGMENTS + 5;
    let id_hi = NEAR_SEGMENTS + 10;
    assert!(take(&order, 1, "a1").await);
    assert!(take(&order, 2, "a2").await);
    assert_eq!(order.pages(), 2);

    let t_hi = {
        let order = Arc::clone(&order);
        tokio::spawn(async move { order.acquire(id_hi, "same", |_| {}).await.sent() })
    };
    tokio::task::yield_now().await;
    let t_lo = {
        let order = Arc::clone(&order);
        tokio::spawn(async move { order.acquire(id_lo, "same", |_| {}).await.sent() })
    };
    tokio::task::yield_now().await;
    assert!(!t_hi.is_finished());
    assert!(!t_lo.is_finished());

    // Release 1 page: pages drops to 1 (< budget / 2 = 2), so `id_lo` must wake and succeed.
    order.release();
    tokio::time::timeout(std::time::Duration::from_secs(1), t_lo)
        .await
        .expect("lowest (key, id) waiter must acquire without deadlocking")
        .unwrap();

    // Release another page: `id_hi` must now acquire cleanly too.
    order.release();
    tokio::time::timeout(std::time::Duration::from_secs(1), t_hi)
        .await
        .expect("second equal-key waiter must acquire once budget frees")
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn head_segment_is_bounded_and_deadlock_free() {
    // Non-head fills 100% of `budget = 4`. Head segment 0 can still make
    // progress using its dedicated `HEAD_RESERVE_PAGES` (32) headroom so
    // it never deadlocks, and pauses once the reserve is full so a stalled
    // writer cannot cause unbounded OOM.
    let order = budgeted(4, 4);
    for i in 0..4 {
        assert!(take(&order, 1, &format!("b{i}")).await);
    }
    assert_eq!(order.pages(), 4);
    assert!(order.is_pressured());

    for i in 0..HEAD_RESERVE_PAGES {
        assert!(
            take(&order, 0, &format!("a{i:02}")).await,
            "head segment must get dedicated reserve page {i}"
        );
    }
    assert_eq!(order.pages(), 4 + HEAD_RESERVE_PAGES);

    // Next page on head MUST pause while writer is stalled.
    let blocked_head = {
        let order = Arc::clone(&order);
        tokio::spawn(async move { order.acquire(0, "a99", |_| {}).await.sent() })
    };
    tokio::task::yield_now().await;
    assert!(
        !blocked_head.is_finished(),
        "head segment must pause once HEAD_RESERVE_PAGES is exhausted"
    );

    // Writer drains one page from head -> head wakes immediately!
    order.release();
    tokio::time::timeout(std::time::Duration::from_secs(1), blocked_head)
        .await
        .expect("draining one page must immediately wake bounded head")
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn byte_budget_bounds_large_batches_and_signals_pressure() {
    let order = Arc::new(
        SegmentOrder::<Batch>::new(4)
            .with_page_budget(512)
            .with_byte_budget(4 * 1024 * 1024),
    );
    assert!(!order.is_pressured());

    // Push 2 MiB on near segment 1 -> reaches half byte_budget (pressure!).
    order
        .acquire_with_bytes(1, "b0", 2 * 1024 * 1024, |_| {})
        .await
        .sent();
    assert_eq!(order.bytes(), 2 * 1024 * 1024);
    assert!(order.is_pressured());

    // Push another 2 MiB -> hits full 4 MiB byte_budget; next non-head waits.
    order
        .acquire_with_bytes(1, "b1", 2 * 1024 * 1024, |_| {})
        .await
        .sent();
    let blocked_near = {
        let order = Arc::clone(&order);
        tokio::spawn(async move {
            order
                .acquire_with_bytes(2, "c0", 2 * 1024 * 1024, |_| {})
                .await
                .sent()
        })
    };
    tokio::task::yield_now().await;
    assert!(
        !blocked_near.is_finished(),
        "near segment must wait when byte_budget is saturated"
    );

    // Head segment 0 STILL progresses via HEAD_RESERVE_BYTES.
    order
        .acquire_with_bytes(0, "a0", 2 * 1024 * 1024, |_| {})
        .await
        .sent();

    // Releasing 4 MiB brings bytes down to 2 MiB (< 4 MiB) -> wakes near segment.
    order.release_bytes(2 * 1024 * 1024);
    order.release_bytes(2 * 1024 * 1024);
    tokio::time::timeout(std::time::Duration::from_secs(1), blocked_near)
        .await
        .expect("near segment must wake once byte_budget frees")
        .unwrap();
}
