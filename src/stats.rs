use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

const HTTP_STATUS_BASE: u16 = 100;
const HTTP_STATUS_SLOTS: usize = 500; // 100..=599

/// Lock-free response counts per HTTP status code for all standard codes
/// (`100..=599`), with a cold overflow map for non-standard `u16` values.
pub struct HttpStatusCodeTracker {
    standard: Box<[AtomicUsize; HTTP_STATUS_SLOTS]>,
    other: Mutex<BTreeMap<u16, usize>>,
}

impl HttpStatusCodeTracker {
    pub fn new() -> Self {
        Self {
            standard: Box::new(std::array::from_fn(|_| AtomicUsize::new(0))),
            other: Mutex::new(BTreeMap::new()),
        }
    }

    #[inline]
    pub fn inc_sync(&self, code: u16) {
        if let Some(idx) = code.checked_sub(HTTP_STATUS_BASE).map(usize::from)
            && idx < HTTP_STATUS_SLOTS
        {
            self.standard[idx].fetch_add(1, Ordering::Relaxed);
            return;
        }
        *self
            .other
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(code)
            .or_insert(0) += 1;
    }

    pub fn snapshot(&self) -> Vec<(u16, usize)> {
        let mut out = Vec::new();
        let other = self.other.lock().unwrap_or_else(|e| e.into_inner());
        for (&code, &count) in other.iter() {
            if code < HTTP_STATUS_BASE && count > 0 {
                out.push((code, count));
            }
        }
        for (i, slot) in self.standard.iter().enumerate() {
            let count = slot.load(Ordering::Relaxed);
            if count > 0 {
                out.push((HTTP_STATUS_BASE + i as u16, count));
            }
        }
        for (&code, &count) in other.iter() {
            if code >= HTTP_STATUS_BASE + HTTP_STATUS_SLOTS as u16 && count > 0 {
                out.push((code, count));
            }
        }
        out
    }
}

impl std::fmt::Display for HttpStatusCodeTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let snap = self.snapshot();
        let stats: Vec<String> = snap
            .iter()
            .map(|(code, count)| format!("[{} => {}]", code, count))
            .collect();
        write!(f, "{}", stats.join(", "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier};

    #[tokio::test]
    async fn test_single_code_inc_and_snapshot() {
        let tracker = HttpStatusCodeTracker::new();
        tracker.inc_sync(200);
        tracker.inc_sync(200);
        tracker.inc_sync(404);

        let snap = tracker.snapshot();
        assert_eq!(snap, vec![(200, 2), (404, 1)]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_concurrent_inc_same_code_no_lost_updates() {
        let tracker = Arc::new(HttpStatusCodeTracker::new());
        let barrier = Arc::new(Barrier::new(4));
        let mut handles = Vec::new();

        for _ in 0..4 {
            let t = Arc::clone(&tracker);
            let b = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                b.wait(); // all tasks start together
                for _ in 0..250 {
                    t.inc_sync(500);
                }
            }));
        }

        for h in handles {
            h.await.unwrap();
        }

        let snap = tracker.snapshot();
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0], (500, 1000), "4 tasks x 250 increments = 1000");
    }
}
