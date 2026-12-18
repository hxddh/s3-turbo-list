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
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

pub type Batch = ObjectPage;

struct Inner<T> {
    first: Option<usize>,
    next: HashMap<usize, usize>,
    senders: HashMap<usize, UnboundedSender<T>>,
    receivers: HashMap<usize, UnboundedReceiver<T>>,
    sealed: HashSet<usize>,
    /// Everything is sealed (the listing ended or was aborted).
    all_sealed: bool,
    /// The segment the merge reached last (took the receiver of).
    reached: Option<usize>,
    /// Cached set of the first `NEAR_SEGMENTS` unsealed segments ahead of
    /// `reached`, rebuilt lazily when `reached`, `sealed`, or `next` changes.
    near_cache: HashSet<usize>,
    near_dirty: bool,
    /// Pages of the budget taken: requested, or buffered for the merge.
    pages: usize,
    /// Approximate payload bytes currently buffered or in-flight across segments.
    bytes: usize,
    /// Segments waiting for a page, by the key they list from.
    waiters: BTreeMap<(String, usize), Arc<Notify>>,
    waiting_keys: HashMap<usize, String>,
    /// The merge is gone: nothing waits for a page any more.
    closed: bool,
}

/// Segments right after the one the merge reads that share the whole page
/// budget; the segments past them share half of it. They are the ones the
/// merge reaches next, including the children cut off its own segment.
pub const NEAR_SEGMENTS: usize = 256;

/// Dedicated headroom reserved above `budget` for the active merge-head
/// segment (`reached.or(first)`): guarantees the head segment can ALWAYS make
/// progress even when non-head segments consume 100% of `budget` (zero
/// deadlock), while still halting the head segment if downstream Parquet/S3
/// stalls (zero unbounded OOM).
const HEAD_RESERVE_PAGES: usize = 32;
const HEAD_RESERVE_BYTES: usize = 32 * 1024 * 1024;

/// How many segments, finished ones included, `Inner::within` walks for
/// each place: bounds the walk when finished segments pile up ahead of the
/// merge.
const WITHIN_STEPS: usize = 16;

impl<T> Default for Inner<T> {
    fn default() -> Self {
        Self {
            first: None,
            next: HashMap::new(),
            senders: HashMap::new(),
            receivers: HashMap::new(),
            sealed: HashSet::new(),
            all_sealed: false,
            reached: None,
            near_cache: HashSet::new(),
            near_dirty: true,
            pages: 0,
            bytes: 0,
            waiters: BTreeMap::new(),
            waiting_keys: HashMap::new(),
            closed: false,
        }
    }
}

impl<T> Inner<T> {
    fn refresh_near_cache(&mut self) {
        if !self.near_dirty {
            return;
        }
        self.near_cache.clear();
        let mut at = self.reached.or(self.first);
        let mut listing = 0;
        for _ in 0..NEAR_SEGMENTS.saturating_mul(WITHIN_STEPS) {
            let Some(seg) = at else {
                break;
            };
            self.near_cache.insert(seg);
            if !self.sealed.contains(&seg) {
                listing += 1;
                if listing >= NEAR_SEGMENTS {
                    break;
                }
            }
            at = self.next.get(&seg).copied();
        }
        self.near_dirty = false;
    }

    /// O(1) membership test for the first `NEAR_SEGMENTS` unsealed segments.
    #[inline]
    fn is_near(&mut self, id: usize) -> bool {
        if self.near_dirty {
            self.refresh_near_cache();
        }
        self.near_cache.contains(&id)
    }

    /// Whether `id` is among the first `n` segments still listing from
    /// where the merge reads. A finished (sealed) segment only holds pages
    /// for the merge: it takes no place, or short segments that finished
    /// would keep the next ones from starting and from their pages. At most
    /// `WITHIN_STEPS` times `n` segments are walked.
    fn within(&mut self, id: usize, n: usize) -> bool {
        if n == NEAR_SEGMENTS {
            return self.is_near(id);
        }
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

    #[inline]
    fn under_far_limit(&self, budget: usize, byte_budget: usize) -> bool {
        (budget == 0 || self.pages < budget / 2)
            && (byte_budget == 0 || self.bytes < byte_budget / 2)
    }

    #[inline]
    fn under_near_limit(&self, budget: usize, byte_budget: usize) -> bool {
        (budget == 0 || self.pages < budget) && (byte_budget == 0 || self.bytes < byte_budget)
    }

    #[inline]
    fn under_head_limit(&self, budget: usize, byte_budget: usize) -> bool {
        (budget == 0 || self.pages < budget.saturating_add(HEAD_RESERVE_PAGES))
            && (byte_budget == 0 || self.bytes < byte_budget.saturating_add(HEAD_RESERVE_BYTES))
    }

    /// Whether segment `id` is currently eligible to receive a page permit
    /// under `(budget, byte_budget)`.
    fn can_grant_lowest(&mut self, id: usize, budget: usize, byte_budget: usize) -> bool {
        if (budget == 0 && byte_budget == 0) || self.closed {
            return true;
        }
        if self.reached.or(self.first) == Some(id) {
            return self.under_head_limit(budget, byte_budget);
        }
        self.under_far_limit(budget, byte_budget)
            || (self.under_near_limit(budget, byte_budget) && self.is_near(id))
    }

    /// Wake the lowest waiting segment eligible to take a page right now.
    /// When under the far limit (or unbounded/closed), the minimum waiter is
    /// always eligible; when between far and near limits, scan for the lowest
    /// eligible (`reached` / `is_near`) waiter so a far segment with a
    /// low/empty key hint can never starve near segments behind it.
    fn wake_lowest(&mut self, budget: usize, byte_budget: usize) {
        let eligible = if (budget == 0 && byte_budget == 0)
            || self.closed
            || self.under_far_limit(budget, byte_budget)
        {
            self.waiters
                .iter()
                .next()
                .map(|((_, id), n)| (*id, Arc::clone(n)))
        } else if self.under_near_limit(budget, byte_budget) {
            if self.near_dirty {
                self.refresh_near_cache();
            }
            let reached_or_first = self.reached.or(self.first);
            let mut first_near = None;
            let mut found = None;
            for ((_, id), n) in &self.waiters {
                if reached_or_first == Some(*id) {
                    found = Some((*id, Arc::clone(n)));
                    break;
                }
                if first_near.is_none() && self.near_cache.contains(id) {
                    first_near = Some((*id, Arc::clone(n)));
                }
            }
            found.or(first_near)
        } else if self.under_head_limit(budget, byte_budget) {
            self.reached.or(self.first).and_then(|target| {
                self.waiters
                    .iter()
                    .find(|((_, id), _)| *id == target)
                    .map(|((_, id), n)| (*id, Arc::clone(n)))
            })
        } else {
            None
        };
        if let Some((id, n)) = eligible
            && self.can_grant_lowest(id, budget, byte_budget)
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
    bytes: usize,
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
            inner.wake_lowest(self.order.budget, self.order.byte_budget);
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
            self.order.release_bytes(self.bytes);
        }
    }
}

/// One side's segment order and channels.
pub struct SegmentOrder<T = Batch> {
    inner: Mutex<Inner<T>>,
    changed: Notify,
    /// Pages the side may have requested or buffered (0: no page cap).
    budget: usize,
    /// Payload bytes the side may have buffered (0: no byte cap).
    byte_budget: usize,
}

impl<T> SegmentOrder<T> {
    /// `segments` static segments `0..segments`, in order.
    /// Per-segment channels are unbounded and strictly gated by the global
    /// `with_page_budget` / `with_byte_budget` limits (zero per-segment
    /// semaphore/ring overhead).
    pub fn new(segments: usize) -> Self {
        let order = Self {
            inner: Mutex::new(Inner::default()),
            changed: Notify::new(),
            budget: 0,
            byte_budget: 0,
        };
        {
            let mut inner = order.inner.lock().unwrap();
            inner.first = (segments > 0).then_some(0);
            for id in 0..segments {
                let (tx, rx) = unbounded_channel();
                inner.senders.insert(id, tx);
                inner.receivers.insert(id, rx);
                if id + 1 < segments {
                    inner.next.insert(id, id + 1);
                }
            }
            inner.near_dirty = true;
        }
        order
    }

    /// Bound the pages the side has requested or buffered to `pages` (plus a
    /// dedicated `HEAD_RESERVE_PAGES` headroom for the active merge head).
    pub fn with_page_budget(mut self, pages: usize) -> Self {
        self.budget = pages;
        self
    }

    /// Bound the buffered payload bytes across segments to `bytes` (plus a
    /// dedicated `HEAD_RESERVE_BYTES` headroom for the active merge head).
    pub fn with_byte_budget(mut self, bytes: usize) -> Self {
        self.byte_budget = bytes;
        self
    }

    /// The sender a segment task writes to (once).
    pub fn take_sender(&self, id: usize) -> Option<UnboundedSender<T>> {
        self.inner.lock().unwrap().senders.remove(&id)
    }

    /// Link `child` (a range split off `parent`) right after `parent`.
    pub fn insert_after(&self, parent: usize, child: usize) {
        let (tx, rx) = unbounded_channel();
        let mut inner = self.inner.lock().unwrap();
        debug_assert!(!inner.sealed.contains(&parent), "parent already sealed");
        if let Some(after) = inner.next.insert(parent, child) {
            inner.next.insert(child, after);
        }
        inner.senders.insert(child, tx);
        inner.receivers.insert(child, rx);
        inner.near_dirty = true;
    }

    /// No more children will be linked after `id`.
    pub fn seal(&self, id: usize) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.sealed.insert(id);
            inner.near_dirty = true;
            // A finished segment frees its place near the merge.
            inner.wake_lowest(self.budget, self.byte_budget);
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

    /// Whether `id` is among the first `n` segments from where the merge
    /// reads (the segment it reached last, or the first). A diff side
    /// starts only those: the segments the merge reads next, whatever was
    /// cut or started before them, and never more than `n` ahead of it.
    pub fn within_reach(&self, id: usize, n: usize) -> bool {
        self.inner.lock().unwrap().within(id, n)
    }

    /// True once buffered pages or payload bytes have reached half of the
    /// configured budget, signalling the reactor to pause admitting new
    /// far-ahead ranges and focus concurrency on unblocking the merge head.
    pub fn is_pressured(&self) -> bool {
        if self.budget == 0 && self.byte_budget == 0 {
            return false;
        }
        let inner = self.inner.lock().unwrap();
        (self.budget > 0 && inner.pages >= self.budget / 2)
            || (self.byte_budget > 0 && inner.bytes >= self.byte_budget / 2)
    }

    /// The receiver of `id` (once).
    pub fn take_receiver(&self, id: usize) -> Option<UnboundedReceiver<T>> {
        let mut inner = self.inner.lock().unwrap();
        if let Some(prev) = inner.reached.replace(id)
            && prev != id
            && inner.next.get(&prev) == Some(&id)
        {
            // The writer has moved strictly past `prev` to its successor `id`:
            // prune `prev` so maps stay O(active segments) on large runs.
            inner.next.remove(&prev);
            inner.sealed.remove(&prev);
            inner.waiting_keys.remove(&prev);
        }
        inner.near_dirty = true;
        // The merge moved: wake its new head segment if under head reserve,
        // and wake segments that may have come near it.
        if inner.under_head_limit(self.budget, self.byte_budget)
            && let Some(key) = inner.waiting_keys.get(&id)
            && let Some(n) = inner.waiters.get(&(key.clone(), id))
        {
            n.notify_one();
        }
        inner.wake_lowest(self.budget, self.byte_budget);
        inner.receivers.remove(&id)
    }

    /// Take a page of the budget before segment `id` requests the page
    /// after `key`, waiting while the side is at its budget. `waiting` is
    /// told when the segment starts and stops waiting.
    pub async fn acquire(&self, id: usize, key: &str, waiting: impl Fn(bool)) -> PagePermit<'_, T> {
        self.acquire_with_bytes(id, key, 0, waiting).await
    }

    /// Take a page + `bytes` payload footprint of the budget before segment
    /// `id` sends a batch after `key`.
    pub async fn acquire_with_bytes(
        &self,
        id: usize,
        key: &str,
        bytes: usize,
        waiting: impl Fn(bool),
    ) -> PagePermit<'_, T> {
        let mut queued: Option<Waiting<'_, T>> = None;
        loop {
            let notify = {
                let mut inner = self.inner.lock().unwrap();
                if (self.budget == 0 && self.byte_budget == 0) || inner.closed {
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
                        bytes: 0,
                    };
                }
                let lowest = inner
                    .waiters
                    .keys()
                    .next()
                    .is_none_or(|(k, w)| (k.as_str(), *w) >= (key, id));
                let is_head = inner.reached.or(inner.first) == Some(id);
                let grant = (is_head && inner.under_head_limit(self.budget, self.byte_budget))
                    || (inner.under_far_limit(self.budget, self.byte_budget) && lowest)
                    || (inner.under_near_limit(self.budget, self.byte_budget) && inner.is_near(id));
                if grant {
                    inner.pages += 1;
                    inner.bytes = inner.bytes.saturating_add(bytes);
                    let was_queued = queued.as_mut().is_some_and(|q| {
                        q.leave(&mut inner);
                        true
                    });
                    // Room may be left for the next one.
                    if inner.under_near_limit(self.budget, self.byte_budget) {
                        inner.wake_lowest(self.budget, self.byte_budget);
                    }
                    drop(inner);
                    if was_queued {
                        waiting(false);
                    }
                    return PagePermit {
                        order: self,
                        counted: true,
                        bytes,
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
        self.release_bytes(0);
    }

    /// A page + `bytes` payload leaves the budget.
    pub fn release_bytes(&self, bytes: usize) {
        if self.budget == 0 && self.byte_budget == 0 {
            return;
        }
        let mut inner = self.inner.lock().unwrap();
        inner.pages = inner.pages.saturating_sub(1);
        inner.bytes = inner.bytes.saturating_sub(bytes);
        inner.wake_lowest(self.budget, self.byte_budget);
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

    /// Approximate payload bytes currently buffered in the order.
    pub fn bytes(&self) -> usize {
        self.inner.lock().unwrap().bytes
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
#[path = "segment_order_tests.rs"]
mod tests;
