//! The key order of a diff's ranges, as they split at runtime.
//!
//! A range-aligned diff lists each key range of both sides at once and
//! merges it locally; the writer reads the ranges' differing rows one
//! range after another. Ranges run concurrently, each into its own bounded
//! channel. A range that splits at runtime keeps `(start, cut]` and hands
//! `(cut, end]` to a new child, so the child's rows come right after the
//! parent's and before anything the parent was followed by. The order is
//! therefore a linked list: a new child is inserted directly after its
//! parent (a parent that splits twice puts the second, lower child before
//! the first).
//!
//! The writer may only move past a range once no more children can be
//! linked after it. The reactor seals a range when its task has joined and
//! every split it sent has been linked; `successor` waits for that.
//!
//! Batches sent and not yet read by the writer come out of one budget
//! (`with_page_budget`). A range takes a batch of it before each send
//! (`acquire`) and the writer gives it back as it reads the batch
//! (`release`). The budget goes where the writer reads next: the range it
//! reads never waits, the `NEAR_SEGMENTS` after it share the whole budget,
//! and the rest share half of it, lowest key first. (The order is generic
//! over its batch type; the 1.7-1.12 per-side diff read listing batches
//! through it.)

use crate::core::ObjectPage;
use foldhash::{HashMap, HashMapExt, HashSet, HashSetExt};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use tokio::sync::mpsc::{Receiver, Sender, channel};

pub type Batch = ObjectPage;

struct Inner<T> {
    first: Option<usize>,
    next: HashMap<usize, usize>,
    senders: HashMap<usize, Sender<T>>,
    receivers: HashMap<usize, Receiver<T>>,
    sealed: HashSet<usize>,
    /// The static segment each segment descends from (itself for static
    /// ones): the merge publishes it to gate how far the listing runs ahead.
    root: HashMap<usize, usize>,
    /// Everything is sealed (the listing ended or was aborted).
    all_sealed: bool,
    /// The segment the merge reached last (took the receiver of).
    reached: Option<usize>,
    /// Pages of the budget taken: requested, or buffered for the merge.
    pages: usize,
    /// Segments waiting for a page, by the key they list from.
    waiters: BTreeMap<(String, usize), Arc<Notify>>,
    waiting_keys: HashMap<usize, String>,
    /// The merge is gone: nothing waits for a page any more.
    closed: bool,
}

/// Segments right after the one the merge reads that share the whole page
/// budget; the segments past them share half of it. They are the ones the
/// merge reaches next, including the children cut off its own segment:
/// with one budget for all, segments further ahead had filled it and those
/// children listed a page at a time. As many as a diff side starts ahead of
/// the merge (256): with 64, a 5M-key diff at 200 ms kept about 100 pages in
/// flight a side once half the budget was taken (each segment lists one page
/// a round trip) and took 9.4-11.7 s; with 256, 6.9-7.8 s. Every segment
/// sharing the whole budget (no half for the rest) was as fast in most runs,
/// but in some a startup burst filled it with pages far ahead and requests
/// in flight fell to about 30 (9-11 s, 1.1 GB).
pub const NEAR_SEGMENTS: usize = 256;

/// How many segments, finished ones included, `Inner::within` walks for
/// each place: bounds the walk (done under the lock, for every page) when
/// finished segments pile up ahead of the merge.
const WITHIN_STEPS: usize = 16;

impl<T> Default for Inner<T> {
    fn default() -> Self {
        Self {
            first: None,
            next: HashMap::new(),
            senders: HashMap::new(),
            receivers: HashMap::new(),
            sealed: HashSet::new(),
            root: HashMap::new(),
            all_sealed: false,
            reached: None,
            pages: 0,
            waiters: BTreeMap::new(),
            waiting_keys: HashMap::new(),
            closed: false,
        }
    }
}

impl<T> Inner<T> {
    /// Whether `id` is among the first `n` segments still listing from
    /// where the merge reads. A finished (sealed) segment only holds pages
    /// for the merge: it takes no place, or short segments that finished
    /// would keep the next ones from starting and from their pages. At most
    /// `WITHIN_STEPS` times `n` segments are walked.
    fn within(&self, id: usize, n: usize) -> bool {
        let mut at = self.reached.or(self.first);
        let mut listing = 0;
        for _ in 0..n.saturating_mul(WITHIN_STEPS) {
            match at {
                Some(seg) if seg == id => return true,
                Some(seg) => {
                    if !self.sealed.contains(&seg) {
                        listing += 1;
                        if listing >= n {
                            return false;
                        }
                    }
                    at = self.next.get(&seg).copied();
                }
                None => return false,
            }
        }
        false
    }

    /// Whether segment `id` is currently eligible to receive a page permit
    /// under `budget`.
    fn can_grant_lowest(&self, id: usize, budget: usize) -> bool {
        budget == 0
            || self.closed
            || self.reached.or(self.first) == Some(id)
            || self.pages < budget / 2
            || (self.pages < budget && self.within(id, NEAR_SEGMENTS))
    }

    /// Wake the lowest waiting segment only if it is actually eligible to take
    /// a page right now. Avoids a live-wakeup mutex thrash storm when `pages`
    /// sits between `budget / 2` and `budget` and only far segments are queued.
    fn wake_lowest(&self, budget: usize) {
        if let Some(((_, id), n)) = self.waiters.iter().next()
            && self.can_grant_lowest(*id, budget)
        {
            n.notify_one();
        }
    }
}

/// A page of a side's budget, taken for one request. Given back when it is
/// dropped, unless its rows were sent to the merge (`sent`), which gives it
/// back when it reads them.
pub struct PagePermit<'a, T = Batch> {
    order: &'a SegmentOrder<T>,
    counted: bool,
}

/// A segment's place among the waiters, left when `acquire` ends or is
/// dropped while waiting (its task aborted): a waiter left behind would be
/// the lowest for good, and pages would go to nobody.
struct Waiting<'a, T> {
    order: &'a SegmentOrder<T>,
    key: String,
    id: usize,
    notify: Arc<Notify>,
    queued: bool,
}

impl<T> Waiting<'_, T> {
    fn leave(&mut self, inner: &mut Inner<T>) {
        if self.queued {
            inner
                .waiters
                .remove(&(std::mem::take(&mut self.key), self.id));
            inner.waiting_keys.remove(&self.id);
            self.queued = false;
        }
    }
}

impl<T> Drop for Waiting<'_, T> {
    fn drop(&mut self) {
        if self.queued {
            let mut inner = self.order.inner.lock().unwrap();
            self.leave(&mut inner);
            // It may have been woken for a page: pass it on.
            inner.wake_lowest(self.order.budget);
        }
    }
}

impl<T> PagePermit<'_, T> {
    /// The page's rows are in the segment's channel.
    pub fn sent(mut self) {
        self.counted = false;
    }
}

impl<T> Drop for PagePermit<'_, T> {
    fn drop(&mut self) {
        if self.counted {
            self.order.release();
        }
    }
}

/// One side's segment order and channels.
pub struct SegmentOrder<T = Batch> {
    inner: Mutex<Inner<T>>,
    changed: Notify,
    capacity: usize,
    /// Pages the side may have requested or buffered (0: no budget).
    budget: usize,
}

impl<T> SegmentOrder<T> {
    /// `segments` static segments `0..segments`, in order, each with a
    /// channel of `capacity` batches.
    pub fn new(segments: usize, capacity: usize) -> Self {
        let order = Self {
            inner: Mutex::new(Inner::default()),
            changed: Notify::new(),
            capacity: capacity.max(1),
            budget: 0,
        };
        {
            let mut inner = order.inner.lock().unwrap();
            inner.first = (segments > 0).then_some(0);
            for id in 0..segments {
                let (tx, rx) = channel(order.capacity);
                inner.senders.insert(id, tx);
                inner.receivers.insert(id, rx);
                inner.root.insert(id, id);
                if id + 1 < segments {
                    inner.next.insert(id, id + 1);
                }
            }
        }
        order
    }

    /// Bound the pages the side has requested or buffered to `pages` (the
    /// segment the merge reads aside, which never waits).
    pub fn with_page_budget(mut self, pages: usize) -> Self {
        self.budget = pages;
        self
    }

    /// A fixed order over existing receivers, all sealed (no splitting).
    pub fn from_receivers(receivers: Vec<Receiver<T>>) -> Self {
        let order = Self::new(0, 1);
        {
            let mut inner = order.inner.lock().unwrap();
            let n = receivers.len();
            inner.first = (n > 0).then_some(0);
            for (id, rx) in receivers.into_iter().enumerate() {
                inner.receivers.insert(id, rx);
                inner.root.insert(id, id);
                inner.sealed.insert(id);
                if id + 1 < n {
                    inner.next.insert(id, id + 1);
                }
            }
        }
        order
    }

    /// The sender a segment task writes to (once).
    pub fn take_sender(&self, id: usize) -> Option<Sender<T>> {
        self.inner.lock().unwrap().senders.remove(&id)
    }

    /// Link `child` (a range split off `parent`) right after `parent`.
    pub fn insert_after(&self, parent: usize, child: usize) {
        let (tx, rx) = channel(self.capacity);
        let mut inner = self.inner.lock().unwrap();
        debug_assert!(!inner.sealed.contains(&parent), "parent already sealed");
        if let Some(after) = inner.next.insert(parent, child) {
            inner.next.insert(child, after);
        }
        let root = inner.root.get(&parent).copied().unwrap_or(parent);
        inner.root.insert(child, root);
        inner.senders.insert(child, tx);
        inner.receivers.insert(child, rx);
    }

    /// No more children will be linked after `id`.
    pub fn seal(&self, id: usize) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.sealed.insert(id);
            // A finished segment frees its place near the merge.
            inner.wake_lowest(self.budget);
        }
        self.changed.notify_waiters();
    }

    /// The listing is over (finished, failed or aborted): release a merge
    /// waiting for a seal. Unstarted segments' senders are dropped, so their
    /// channels read as closed.
    pub fn seal_all(&self) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.all_sealed = true;
            inner.senders.clear();
        }
        self.changed.notify_waiters();
    }

    pub fn first(&self) -> Option<usize> {
        self.inner.lock().unwrap().first
    }

    pub fn root(&self, id: usize) -> usize {
        self.inner
            .lock()
            .unwrap()
            .root
            .get(&id)
            .copied()
            .unwrap_or(id)
    }

    /// Whether `id` is among the first `n` segments from where the merge
    /// reads (the segment it reached last, or the first). A diff side
    /// starts only those: the segments the merge reads next, whatever was
    /// cut or started before them, and never more than `n` ahead of it.
    pub fn within_reach(&self, id: usize, n: usize) -> bool {
        self.inner.lock().unwrap().within(id, n)
    }

    /// The receiver of `id` (once).
    pub fn take_receiver(&self, id: usize) -> Option<Receiver<T>> {
        let mut inner = self.inner.lock().unwrap();
        if let Some(prev) = inner.reached.replace(id)
            && prev != id
            && inner.next.get(&prev) == Some(&id)
        {
            // The writer has moved strictly past `prev` to its successor `id`:
            // prune `prev` so maps stay O(active segments) on large runs.
            inner.next.remove(&prev);
            inner.sealed.remove(&prev);
            inner.root.remove(&prev);
            inner.waiting_keys.remove(&prev);
        }
        // The merge moved: its new segment never waits, and segments may
        // have come near it.
        if let Some(key) = inner.waiting_keys.get(&id)
            && let Some(n) = inner.waiters.get(&(key.clone(), id))
        {
            n.notify_one();
        }
        inner.wake_lowest(self.budget);
        inner.receivers.remove(&id)
    }

    /// Take a page of the budget before segment `id` requests the page
    /// after `key`, waiting while the side is at its budget. `waiting` is
    /// told when the segment starts and stops waiting.
    pub async fn acquire(&self, id: usize, key: &str, waiting: impl Fn(bool)) -> PagePermit<'_, T> {
        let mut queued: Option<Waiting<'_, T>> = None;
        loop {
            let notify = {
                let mut inner = self.inner.lock().unwrap();
                if self.budget == 0 || inner.closed {
                    let was_queued = queued.as_mut().is_some_and(|q| {
                        q.leave(&mut inner);
                        true
                    });
                    drop(inner);
                    if was_queued {
                        waiting(false);
                    }
                    return PagePermit {
                        order: self,
                        counted: false,
                    };
                }
                let lowest = inner
                    .waiters
                    .keys()
                    .next()
                    .is_none_or(|(k, w)| *w == id || k.as_str() > key);
                // Check the O(1) conditions before walking the segment list
                // (`within` can visit up to NEAR_SEGMENTS * WITHIN_STEPS nodes).
                let grant = inner.reached.or(inner.first) == Some(id)
                    || (inner.pages < self.budget / 2 && lowest)
                    || (inner.pages < self.budget && inner.within(id, NEAR_SEGMENTS));
                if grant {
                    inner.pages += 1;
                    let was_queued = queued.as_mut().is_some_and(|q| {
                        q.leave(&mut inner);
                        true
                    });
                    // Room may be left for the next one.
                    if inner.pages < self.budget {
                        inner.wake_lowest(self.budget);
                    }
                    drop(inner);
                    if was_queued {
                        waiting(false);
                    }
                    return PagePermit {
                        order: self,
                        counted: true,
                    };
                }
                match &queued {
                    Some(q) => Arc::clone(&q.notify),
                    None => {
                        let n = Arc::new(Notify::new());
                        inner.waiters.insert((key.to_string(), id), Arc::clone(&n));
                        inner.waiting_keys.insert(id, key.to_string());
                        queued = Some(Waiting {
                            order: self,
                            key: key.to_string(),
                            id,
                            notify: Arc::clone(&n),
                            queued: true,
                        });
                        drop(inner);
                        waiting(true);
                        n
                    }
                }
            };
            notify.notified().await;
        }
    }

    /// A page leaves the budget: the merge read its rows, or the request
    /// brought none.
    pub fn release(&self) {
        if self.budget == 0 {
            return;
        }
        let mut inner = self.inner.lock().unwrap();
        inner.pages = inner.pages.saturating_sub(1);
        inner.wake_lowest(self.budget);
    }

    /// The merge is gone (finished or failed): pages are no longer limited
    /// and any unconsumed range channels are dropped so producers exit promptly.
    pub fn close(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.closed = true;
        inner.receivers.clear();
        for n in inner.waiters.values() {
            n.notify_one();
        }
    }

    /// Pages of the budget taken now.
    pub fn pages(&self) -> usize {
        self.inner.lock().unwrap().pages
    }

    /// The segment after `id`, once `id` is sealed.
    pub async fn successor(&self, id: usize) -> Option<usize> {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let inner = self.inner.lock().unwrap();
                if inner.all_sealed || inner.sealed.contains(&id) {
                    return inner.next.get(&id).copied();
                }
            }
            notified.await;
        }
    }
}

/// Seals everything when dropped, so a listing that ends any way (including
/// a panic) never leaves the merge waiting.
pub struct SealOnDrop<'a, T = Batch>(pub &'a SegmentOrder<T>);

impl<T> Drop for SealOnDrop<'_, T> {
    fn drop(&mut self) {
        self.0.seal_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let order = SegmentOrder::<Batch>::new(3, 4);
        order.insert_after(0, 10); // 0 splits: (cut, end0] -> 10
        order.insert_after(0, 11); // 0 splits lower: 11 before 10
        order.insert_after(10, 12); // 10 splits: 12 after 10
        for id in [0, 1, 2, 10, 11, 12] {
            order.seal(id);
        }
        assert_eq!(walk(&order).await, vec![0, 11, 10, 12, 1, 2]);
        assert_eq!(order.root(12), 0);
        assert_eq!(order.root(2), 2);
    }

    #[tokio::test]
    async fn successor_waits_for_the_seal() {
        let order = std::sync::Arc::new(SegmentOrder::<Batch>::new(2, 4));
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
        let order = std::sync::Arc::new(SegmentOrder::<Batch>::new(2, 4));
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
        let order = SegmentOrder::<Batch>::new(3, 4);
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
        let order = SegmentOrder::<Batch>::new(10, 4);
        assert!(!order.within_reach(5, 3));
        // 1 to 4 finished (holding pages for the merge): 5 is the third
        // segment still listing.
        for id in 1..5 {
            order.seal(id);
        }
        assert!(order.within_reach(5, 3));
        assert!(!order.within_reach(7, 3));
        // The walk is bounded: past WITHIN_STEPS per place, nothing is near.
        let many = SegmentOrder::<Batch>::new(100, 4);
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
        Arc::new(SegmentOrder::<Batch>::new(segments, 4).with_page_budget(pages))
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
        let order = Arc::new(SegmentOrder::<Batch>::new(200, 4));
        for i in 0..100 {
            assert!(take(&order, 150, &format!("k{i:03}")).await);
        }
        assert_eq!(order.pages(), 0);
    }
}
