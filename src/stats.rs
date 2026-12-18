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
#[path = "stats_tests.rs"]
mod tests;
