//! The request window: how many requests a side of a run keeps in flight
//! against its endpoint, adapted to how the endpoint answers.
//!
//! One window per listing side (a list run has one, a diff one per side, so
//! an endpoint that throttles never slows the other side), shared by every
//! listing page and every partitioning probe of that side. It is capped at
//! `-c` and follows additive-increase / multiplicative-decrease from `-c`:
//!
//! - a throttle (`SlowDown`, 429, ...) or a timed-out request shrinks it to
//!   70%, at most once per round trip, so one burst of rejections counts once;
//! - every `limit` requests answered without either grow it by one, up to
//!   `-c` again.
//!
//! On an endpoint that never pushes back, the window stays at `-c`: nothing
//! changes for it. On one with a request-rate ceiling it settles just under
//! that ceiling instead of queueing and retrying above it. Segments beyond
//! the window are cheap: they wait for a permit. Runtime splitting fills the
//! window, not `-c`. A listing page takes a whole slot and a probe a third:
//! probes are single-key or single-page requests sent in bursts at startup,
//! and the window holds three of them for every page.
//!
//! Latency alone does not move the window. An endpoint that queues instead
//! of throttling serves the same throughput whatever the queue (Little's
//! law); what such a queue cost was the probes partitioning sized to `-c`,
//! which partitioning no longer does. Reading latency as a queue was tried
//! and measured: latency also rises with jitter, with the client's own CPU
//! and at the end of a run, and shrinking for those made runs slower.
//!
//! The window also times requests: a page may take ten times the side's
//! typical latency (never less than the configured floor, never more than a
//! minute) before it counts as timed out, so a slow but healthy endpoint is
//! not retried into the ground.
//!
//! And it decides when a slow page is hedged (`hedge_delay`, `claim_hedge`):
//! a page still unanswered well past the side's recent page latencies (the
//! larger of four medians and two 90th percentiles, at least
//! `MIN_HEDGE_DELAY`) is sent once more, and the first answer wins. A few
//! pages an endpoint serves seconds late otherwise set the length of the
//! whole run. Only outliers are hedged: when every page slows down, the
//! percentiles rise with them. None is hedged while the endpoint pushes back
//! (a hedge is load it asked to shed), and hedges stay a small share of the
//! side's pages.

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// Share of a slot a probe takes, in thirds: a probe is a single-key or
/// single-page request, and startup partitioning sends many at once. A
/// listing page takes a whole slot.
const PROBE_UNITS: usize = 1;
const PAGE_UNITS: usize = 3;
/// Multiplicative decrease on a throttle or timeout.
const DECREASE: f64 = 0.7;
/// Longest a request may take before it counts as timed out.
const MAX_TIMEOUT: Duration = Duration::from_secs(60);
/// Request timeout in multiples of the typical latency.
const TIMEOUT_LATENCIES: f64 = 10.0;
/// A probe (optional work) gives up after this many typical latencies.
const PROBE_LATENCIES: f64 = 4.0;
/// Shortest probe deadline.
const MIN_PROBE_DEADLINE: Duration = Duration::from_secs(1);
/// How often a waiter re-checks without a wake-up (belt and braces).
const RECHECK: Duration = Duration::from_millis(50);
/// Without `-c`: the window starts here and its cap rises to keep the
/// client busy at the endpoint's latency (see `open_auto`), up to
/// `AUTO_CEILING`.
pub const AUTO_START: usize = 100;
pub const AUTO_CEILING: usize = 1024;
/// Listing pages a core decodes and writes per second end-to-end over HTTP,
/// XML parsing, and Parquet encoding, sizing auto-concurrency by Little's Law
/// (`cores * 1,200 * RTT`, up to `AUTO_CEILING = 1,024`) without over-allocating
/// sockets or boundary-overshoot segments on low-core hosts.
const PAGES_PER_CORE_SECOND: f64 = 1200.0;
/// A listing page sent with at most this many pages in flight is quiet:
/// its latency is the endpoint's, not a queue's (the listing starts as one
/// segment while discovery runs, so its first pages are quiet).
const QUIET_PAGES: usize = 4;
/// Quiet pages the automatic cap is read off (minimum of the first two, so a
/// cold TLS/TCP handshake on the first page does not skew the steady-state RTT
/// and the cap opens one RTT earlier on high-latency WAN endpoints).
const AUTO_SAMPLES: usize = 2;
/// Pages after which the cap is set from whatever pages there were.
const AUTO_FALLBACK_PAGES: usize = 32;
const HIST_DECAY_EVERY: u32 = 128;
/// Page latencies needed before any page is hedged.
const MIN_HEDGE_SAMPLES: u32 = 8;
/// Latencies recorded between two percentile cache publishes.
const PERCENTILE_EVERY: u32 = 8;
/// A page is hedged past this many median page latencies...
const HEDGE_MEDIANS: f64 = 4.0;
/// ...and this many 90th percentiles...
const HEDGE_P90S: f64 = 2.0;
/// ...and never sooner than this.
const MIN_HEDGE_DELAY: Duration = Duration::from_millis(100);
/// No hedge for this many median latencies after the window shrank (at
/// least `MIN_HEDGE_QUIET`): the endpoint is shedding load.
const HEDGE_QUIET_MEDIANS: f64 = 20.0;
const MIN_HEDGE_QUIET: Duration = Duration::from_secs(1);
/// Hedges a side may send: a base, plus this share of its requests (a
/// probe counting as a third).
const HEDGE_BASE: u64 = 4;
const HEDGE_SHARE: f64 = 0.05;

// ── O(1) Stack-Allocated Log-Linear Latency Histogram ──────
//
// 0..64 ms: exact 1 ms buckets (indices 0..64).
// 64..65536 ms: 10 power-of-two octaves × 16 linear sub-buckets (indices 64..224).
// >= 65536 ms: overflow bucket (index 224).
// Total: 225 × u32 = 900 bytes inline, zero heap allocations, O(1) record,
// O(1) quantile with <= 3.1% relative error and exact output for uniform latencies.

const HIST_LINEAR: usize = 64;
const HIST_SUB_BITS: u32 = 4; // 16 sub-buckets per octave
const HIST_SUB: usize = 1 << HIST_SUB_BITS;
const HIST_OCTAVES: usize = 10; // 2^6 (64ms) .. 2^16 (65536ms)
const HIST_BUCKETS: usize = HIST_LINEAR + HIST_OCTAVES * HIST_SUB + 1;

#[derive(Debug, Clone)]
struct LatencyHist {
    /// Current epoch buckets (up to `HIST_DECAY_EVERY` samples).
    curr: [u32; HIST_BUCKETS],
    /// Previous epoch buckets (retained whole until next epoch rotation).
    prev: [u32; HIST_BUCKETS],
    curr_total: u32,
    prev_total: u32,
    /// Exact value when all observed samples since start were identical
    /// (preserves exactness for synthetic/uniform endpoints).
    uniform_ms: Option<f64>,
    is_uniform: bool,
}

impl Default for LatencyHist {
    fn default() -> Self {
        Self {
            curr: [0u32; HIST_BUCKETS],
            prev: [0u32; HIST_BUCKETS],
            curr_total: 0,
            prev_total: 0,
            uniform_ms: None,
            is_uniform: true,
        }
    }
}

impl LatencyHist {
    #[inline]
    fn total(&self) -> u32 {
        self.curr_total.saturating_add(self.prev_total)
    }

    #[inline]
    fn bucket_of(ms: f64) -> usize {
        let v = ms.max(0.0).round() as u64;
        if v < HIST_LINEAR as u64 {
            return v as usize;
        }
        let exp = (63 - v.leading_zeros()) as usize; // >= 6
        let octave = exp - 6;
        if octave >= HIST_OCTAVES {
            return HIST_BUCKETS - 1;
        }
        let shift = exp - HIST_SUB_BITS as usize;
        let sub = ((v >> shift) as usize) & (HIST_SUB - 1);
        HIST_LINEAR + octave * HIST_SUB + sub
    }

    #[inline]
    fn bucket_mid_ms(idx: usize) -> f64 {
        if idx < HIST_LINEAR {
            return idx as f64;
        }
        if idx >= HIST_BUCKETS - 1 {
            return 65_536.0;
        }
        let rel = idx - HIST_LINEAR;
        let octave = rel / HIST_SUB;
        let sub = rel % HIST_SUB;
        let exp = octave + 6;
        let base = 1u64 << exp;
        let step = 1u64 << (exp - HIST_SUB_BITS as usize);
        (base + (sub as u64) * step + step / 2) as f64
    }

    #[inline]
    fn record(&mut self, ms: f64) {
        if self.is_uniform {
            match self.uniform_ms {
                None => self.uniform_ms = Some(ms),
                Some(u) if (u - ms).abs() > 1e-6 => {
                    self.is_uniform = false;
                    self.uniform_ms = None;
                }
                Some(_) => {}
            }
        }
        let idx = Self::bucket_of(ms);
        self.curr[idx] = self.curr[idx].saturating_add(1);
        self.curr_total = self.curr_total.saturating_add(1);
        if self.curr_total >= HIST_DECAY_EVERY {
            // Rotate epochs: previous epoch becomes exact last 128 samples,
            // preserving count-1 tail outliers with zero bit-shift loss.
            self.prev = self.curr;
            self.prev_total = self.curr_total;
            self.curr = [0u32; HIST_BUCKETS];
            self.curr_total = 0;
        }
    }

    fn percentiles(&self) -> Option<(f64, f64)> {
        let total = self.total();
        if total < MIN_HEDGE_SAMPLES {
            return None;
        }
        if let Some(u) = self.uniform_ms {
            return Some((u, u));
        }
        let t50 = ((total - 1) as f64 * 0.5).round() as u32 + 1;
        let t90 = ((total - 1) as f64 * 0.9).round() as u32 + 1;
        let mut acc = 0u32;
        let mut p50 = 0.0;
        let mut got50 = false;
        let mut p90 = 0.0;
        for i in 0..HIST_BUCKETS {
            let c = self.curr[i].saturating_add(self.prev[i]);
            if c == 0 {
                continue;
            }
            acc += c;
            if !got50 && acc >= t50 {
                p50 = Self::bucket_mid_ms(i);
                got50 = true;
            }
            if acc >= t90 {
                p90 = Self::bucket_mid_ms(i);
                break;
            }
        }
        Some((p50, p90))
    }
}

#[inline]
fn pack_percentiles(p50_ms: f64, p90_ms: f64) -> u64 {
    let a = (p50_ms.max(0.0) * 1000.0).min(u32::MAX as f64) as u32;
    let b = (p90_ms.max(0.0) * 1000.0).min(u32::MAX as f64) as u32;
    // Shift by +1 on p50_us so 0 remains the `None` sentinel even for 0ms latencies.
    ((u64::from(a.saturating_add(1))) << 32) | u64::from(b)
}

#[inline]
fn unpack_percentiles(packed: u64) -> Option<(f64, f64)> {
    if packed == 0 {
        return None;
    }
    let a = ((packed >> 32) as u32).saturating_sub(1);
    let b = packed as u32;
    Some((f64::from(a) / 1000.0, f64::from(b) / 1000.0))
}

const NO_DECREASE_SENTINEL: i64 = i64::MIN;

#[derive(Debug)]
struct State {
    max: usize,
    limit: f64,
    /// Previous sustainable window before the most recent decrease (for smooth
    /// CUBIC-like concave recovery back toward the knee).
    w_max: f64,
    /// Answers since the last change of `limit`.
    answered: usize,
    last_decrease: Option<Instant>,
    /// Smoothed latency of answered requests, ms (`None`: none yet).
    latency_ms: Option<f64>,
    /// Automatic cap still to set (no `-c`): up to this ceiling.
    auto_ceiling: Option<usize>,
    /// The automatic ceiling, for good (no `-c`).
    auto_max: Option<usize>,
    /// The automatic ceiling, until the side's first HeadObject opens the
    /// window to it (see `Kind::Head`).
    head_ceiling: Option<usize>,
    /// Latencies of quiet `Kind::List` pages, and of all `Kind::List` pages, until it is set, ms.
    quiet_ms: Vec<f64>,
    pages_ms: Vec<f64>,
    /// O(1) log-linear latency histograms for pages and HEADs.
    page_hist: LatencyHist,
    head_hist: LatencyHist,
    page_hist_updates: u32,
    head_hist_updates: u32,
    page_percentiles: Option<(f64, f64)>,
    head_percentiles: Option<(f64, f64)>,
}

impl State {
    fn new(max: usize) -> Self {
        let m = max.max(1);
        Self {
            max: m,
            limit: m as f64,
            w_max: m as f64,
            answered: 0,
            last_decrease: None,
            latency_ms: None,
            auto_ceiling: None,
            auto_max: None,
            head_ceiling: None,
            quiet_ms: Vec::new(),
            pages_ms: Vec::new(),
            page_hist: LatencyHist::default(),
            head_hist: LatencyHist::default(),
            page_hist_updates: 0,
            head_hist_updates: 0,
            page_percentiles: None,
            head_percentiles: None,
        }
    }

    /// An answered or censored page's latency, for the hedge delay.
    /// Returns updated `(p50, p90)` when the cache should be republished.
    fn record_recent(&mut self, kind: Kind, ms: f64) -> Option<(f64, f64)> {
        let (hist, updates, percentiles) = match kind {
            Kind::Head => (
                &mut self.head_hist,
                &mut self.head_hist_updates,
                &mut self.head_percentiles,
            ),
            Kind::List | Kind::Probe => (
                &mut self.page_hist,
                &mut self.page_hist_updates,
                &mut self.page_percentiles,
            ),
        };
        hist.record(ms);
        *updates = updates.wrapping_add(1);
        if hist.total() >= MIN_HEDGE_SAMPLES
            && (percentiles.is_none() || *updates % PERCENTILE_EVERY == 0)
        {
            *percentiles = hist.percentiles();
            return *percentiles;
        }
        None
    }

    /// A listing page's latency, while the automatic cap is still to set.
    fn record_page(&mut self, ms: f64, quiet: bool) {
        let Some(ceiling) = self.auto_ceiling else {
            return;
        };
        if quiet {
            self.quiet_ms.push(ms);
        }
        self.pages_ms.push(ms);
        let samples = if self.quiet_ms.len() >= AUTO_SAMPLES {
            std::mem::take(&mut self.quiet_ms)
        } else if self.pages_ms.len() >= AUTO_FALLBACK_PAGES {
            std::mem::take(&mut self.pages_ms)
        } else {
            return;
        };
        self.auto_ceiling = None;
        self.quiet_ms = Vec::new();
        self.pages_ms = Vec::new();
        let mut samples = samples;
        samples.sort_by(f64::total_cmp);
        let latency_ms = if samples.len() <= 2 {
            samples[0]
        } else {
            samples[samples.len() / 2]
        };
        let target = latency_cap(latency_ms).clamp(self.max, ceiling);
        if target > self.max {
            self.max = target;
            // Unless the endpoint already pushed back, open to it at once and
            // lift the concave recovery knee (`w_max`). Keeping `w_max` intact
            // after pushback prevents concave recovery from leaping 3x past a
            // throttled endpoint's ceiling on the first AIMD tick.
            if self.last_decrease.is_none() {
                self.w_max = self.w_max.max(target as f64);
                self.limit = target as f64;
            }
            log::info!(
                "Request window: {:.0} ms a page, concurrency up to {}",
                latency_ms,
                target
            );
        }
    }

    /// Without `-c`, the cap the latency seen so far calls for (what the
    /// first pages will set), never below the start; `None` with `-c`,
    /// before any answer, or once the endpoint pushed back.
    fn latency_target(&self) -> Option<usize> {
        let ceiling = self.auto_max?;
        if self.last_decrease.is_some() {
            return None;
        }
        Some(latency_cap(self.latency_ms?).clamp(self.max, ceiling))
    }

    /// Without `-c`, HeadObject requests may fill the automatic ceiling.
    fn open_for_heads(&mut self, ceiling: usize) {
        if ceiling <= self.max {
            return;
        }
        self.max = ceiling;
        self.auto_ceiling = None;
        if self.last_decrease.is_none() {
            self.w_max = self.w_max.max(ceiling as f64);
            self.limit = ceiling as f64;
        }
        log::info!(
            "Request window: HeadObject requests, concurrency up to {}",
            ceiling
        );
    }
}

/// Enough pages in flight to keep the client's cores busy at `latency_ms`
/// a page (Little's law).
fn latency_cap(latency_ms: f64) -> usize {
    let cores = std::thread::available_parallelism().map_or(4, |n| n.get()) as f64;
    (cores * PAGES_PER_CORE_SECOND * latency_ms / 1000.0).round() as usize
}

/// The window of one listing side (see `open`).
///
/// Hot-path slot acquisition (`try_acquire` / `acquire`), limit checks,
/// timeouts, and hedge delay reads are 100% lock-free atomics. The cold
/// `Mutex<State>` is only taken on request completion (`release`) or one-time
/// auto-cap adjustments.
#[derive(Debug)]
pub struct Window {
    /// Current slot units in flight (page/head = 3, probe = 1).
    units: AtomicUsize,
    /// Current window capacity in slot units (`floor(limit).max(1) * PAGE_UNITS`).
    cap_units: AtomicUsize,
    /// Current maximum window capacity in slot units (`state.max * PAGE_UNITS`).
    max_units: AtomicUsize,
    /// Total requests in flight.
    in_flight: AtomicUsize,
    /// Listing pages in flight (for `QUIET_PAGES` check).
    pages_in_flight: AtomicUsize,
    /// High-water mark of `units` in flight.
    peak_units: AtomicUsize,
    /// Fast guard so `try_acquire(Kind::Head)` only locks on the first HEAD in auto mode.
    has_head_ceiling: AtomicBool,
    /// Monotonic epoch of window creation.
    started: Instant,
    /// Last occupancy accounting timestamp (ns since `started`) and accumulated `units * ns`.
    last_tick_ns: AtomicU64,
    unit_ns_accum: AtomicU64,
    /// Lock-free request & hedge counters.
    list_requests: AtomicU64,
    probes: AtomicU64,
    head_requests: AtomicU64,
    hedged: AtomicU64,
    probe_hedged: AtomicU64,
    head_hedged: AtomicU64,
    probes_throttled: AtomicU64,
    /// Cached EMA latency in microseconds (`0` = none yet).
    cached_latency_us: AtomicU64,
    /// Cached packed `(p50_us+1 << 32) | p90_us` for pages and HEADs (`0` = none yet).
    cached_page_pcts: AtomicU64,
    cached_head_pcts: AtomicU64,
    /// Signed nanoseconds relative to `started` of last decrease (`NO_DECREASE_SENTINEL` = none).
    last_decrease_rel_ns: AtomicI64,
    /// Cold congestion/histogram state.
    state: Mutex<State>,
    /// Separate wakeup queues for full-slot (`List`/`Head`, 3 units) and
    /// probe (`Probe`, 1 unit) waiters so freeing 1 probe unit never wakes a
    /// 3-unit page waiter and starves waiting probes for `RECHECK` (50 ms).
    page_freed: Notify,
    probe_freed: Notify,
    /// Number of full-slot (`List`/`Head`) waiters currently parked on `page_freed`.
    page_waiters: AtomicUsize,
    /// Whether this side's endpoint has returned at least one HTTP response
    /// (including probes), distinguishing transient connect errors from an
    /// unreachable endpoint.
    answered: AtomicBool,
    /// Notified whenever the integer concurrency limit grows (e.g. `open_auto`
    /// RTT calibration or AIMD recovery) so the reactor spawns queued segments
    /// immediately instead of waiting on its 80 ms periodic timer.
    limit_grew: Notify,
    /// Per-run probe trace writer (replaces process-global `probe::TRACE`).
    trace: TraceSlot,
}

#[derive(Default)]
struct TraceSlot(Option<Arc<dyn crate::trace::S3TraceWriter>>);

impl std::fmt::Debug for TraceSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("TraceSlot").field(&self.0.is_some()).finish()
    }
}

/// What a request's answer tells the window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Answered (successfully or with an error that is not about load).
    Answered(Duration),
    /// Throttled by the endpoint.
    Throttled,
    /// No answer before the request's timeout.
    TimedOut,
    /// Given up by the caller (a probe past its deadline): says nothing.
    Abandoned,
}

/// What a request is: its share of the window, and what it tells it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    List,
    Probe,
    Head,
}

impl Kind {
    #[inline]
    fn units(self) -> usize {
        match self {
            Kind::List | Kind::Head => PAGE_UNITS,
            Kind::Probe => PROBE_UNITS,
        }
    }
}

/// Bit 63 marks that the attempt entered real S3 transport (`send_on_pool`);
/// bits 0..63 count actual wire transmissions (`try_send_request` minus pre-send retries).
const WIRE_TRACKED_BIT: u64 = 1u64 << 63;

std::thread_local! {
    static ACTIVE_WIRE_TRACKER: std::cell::RefCell<Option<Arc<AtomicU64>>> =
        const { std::cell::RefCell::new(None) };
}

/// Mark the active tracked attempt as having entered S3 transport so
/// pre-connect cancellations/failures record `0` wire requests.
#[inline]
pub(crate) fn mark_wire_tracked() {
    ACTIVE_WIRE_TRACKER.with(|cell| {
        if let Some(ref tracker) = *cell.borrow() {
            tracker.fetch_or(WIRE_TRACKED_BIT, Ordering::Relaxed);
        }
    });
}

/// Record one HTTP request entering wire transmission (`try_send_request`).
#[inline]
pub(crate) fn note_wire_send() {
    ACTIVE_WIRE_TRACKER.with(|cell| {
        if let Some(ref tracker) = *cell.borrow() {
            tracker.fetch_or(WIRE_TRACKED_BIT, Ordering::Relaxed);
            tracker.fetch_add(1, Ordering::Relaxed);
        }
    });
}

/// Undo a wire-send increment when `hyper` proves zero bytes were written
/// (`TrySendError::message().is_some()`, `StaleRetry::PreSend`).
#[inline]
pub(crate) fn undo_wire_send() {
    ACTIVE_WIRE_TRACKER.with(|cell| {
        if let Some(ref tracker) = *cell.borrow() {
            let mut cur = tracker.load(Ordering::Relaxed);
            loop {
                let sends = cur & !WIRE_TRACKED_BIT;
                if sends == 0 {
                    break;
                }
                let next = (cur & WIRE_TRACKED_BIT) | (sends - 1);
                match tracker.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
                {
                    Ok(_) => break,
                    Err(actual) => cur = actual,
                }
            }
        }
    });
}

/// Future wrapper that binds the active OS thread's wire-dispatch slot during
/// every `poll()` so multiplexed attempts (primary + hedges) each attribute
/// their exact socket writes independently.
pub struct WireTracked<F> {
    tracker: Arc<AtomicU64>,
    inner: F,
}

struct WireTrackerRestore(Option<Arc<AtomicU64>>);

impl Drop for WireTrackerRestore {
    fn drop(&mut self) {
        ACTIVE_WIRE_TRACKER.with(|cell| {
            *cell.borrow_mut() = self.0.take();
        });
    }
}

impl<F: std::future::Future> std::future::Future for WireTracked<F> {
    type Output = F::Output;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let prev =
            ACTIVE_WIRE_TRACKER.with(|cell| cell.borrow_mut().replace(Arc::clone(&self.tracker)));
        let _restore = WireTrackerRestore(prev);
        // SAFETY: `self.inner` is structurally pinned when `self` is pinned;
        // `self.tracker` is never moved.
        let inner = unsafe { self.map_unchecked_mut(|s| &mut s.inner) };
        inner.poll(cx)
    }
}

/// A slot in the window, held for the duration of one request.
#[must_use]
pub struct Permit<'a> {
    window: &'a Window,
    kind: Kind,
    quiet: bool,
    done: bool,
    wire_tracker: Option<Arc<AtomicU64>>,
}

impl Permit<'_> {
    /// Wrap an attempt future so wire transmissions inside `S3Transport` are
    /// counted 1:1 on this permit (zero counts for attempts cancelled before
    /// `try_send_request`, exact counts even if cancelled mid-flight).
    pub fn track<F: std::future::Future>(&mut self, fut: F) -> WireTracked<F> {
        let tracker = self
            .wire_tracker
            .get_or_insert_with(|| Arc::new(AtomicU64::new(0)));
        WireTracked {
            tracker: Arc::clone(tracker),
            inner: fut,
        }
    }

    /// Release the slot and report how the request went.
    pub fn finish(mut self, outcome: Outcome) {
        self.done = true;
        self.window.release(
            self.kind,
            self.quiet,
            self.wire_tracker.take(),
            Some(outcome),
        );
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.window
                .release(self.kind, self.quiet, self.wire_tracker.take(), None);
        }
    }
}

/// Snapshot of the window's statistics.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct WindowStats {
    pub list_requests: u64,
    pub probes: u64,
    pub hedged: u64,
    pub head_requests: u64,
    pub probes_throttled: u64,
    pub peak_concurrency: usize,
    pub avg_concurrency: f64,
    pub final_limit: usize,
}

impl Window {
    pub fn new(max: usize) -> Self {
        let m = max.max(1);
        Self {
            units: AtomicUsize::new(0),
            cap_units: AtomicUsize::new(m * PAGE_UNITS),
            max_units: AtomicUsize::new(m * PAGE_UNITS),
            in_flight: AtomicUsize::new(0),
            pages_in_flight: AtomicUsize::new(0),
            peak_units: AtomicUsize::new(0),
            has_head_ceiling: AtomicBool::new(false),
            started: Instant::now(),
            last_tick_ns: AtomicU64::new(0),
            unit_ns_accum: AtomicU64::new(0),
            list_requests: AtomicU64::new(0),
            probes: AtomicU64::new(0),
            head_requests: AtomicU64::new(0),
            hedged: AtomicU64::new(0),
            probe_hedged: AtomicU64::new(0),
            head_hedged: AtomicU64::new(0),
            probes_throttled: AtomicU64::new(0),
            cached_latency_us: AtomicU64::new(0),
            cached_page_pcts: AtomicU64::new(0),
            cached_head_pcts: AtomicU64::new(0),
            last_decrease_rel_ns: AtomicI64::new(NO_DECREASE_SENTINEL),
            state: Mutex::new(State::new(m)),
            page_freed: Notify::new(),
            probe_freed: Notify::new(),
            page_waiters: AtomicUsize::new(0),
            answered: AtomicBool::new(false),
            limit_grew: Notify::new(),
            trace: TraceSlot::default(),
        }
    }

    /// Record that this side's endpoint returned an HTTP response (including a probe).
    #[inline]
    pub fn mark_answered(&self) {
        if !self.answered.load(Ordering::Relaxed) {
            self.answered.store(true, Ordering::Relaxed);
        }
    }

    /// Whether this side's endpoint has returned at least one HTTP response.
    #[inline]
    pub fn has_answered(&self) -> bool {
        self.answered.load(Ordering::Relaxed)
    }

    /// Attach a per-run trace writer for `Probe` events on this window.
    pub fn with_trace(mut self, writer: Option<Arc<dyn crate::trace::S3TraceWriter>>) -> Self {
        self.trace = TraceSlot(writer);
        self
    }

    /// Record a `Probe` trace event on this window's trace writer, if any.
    pub(crate) fn trace_probe(&self, latency: Duration, status: u16, error: Option<String>) {
        if let Some(writer) = &self.trace.0 {
            let mut event = crate::trace::S3CompatEvent::new("Probe", "", "", "");
            event.addressing_style.clear();
            event.latency_ms = latency.as_millis() as u64;
            event.http_status = status;
            event.s3_error_code = error;
            writer.write_event(event);
        }
    }

    #[inline]
    fn now_ns(&self) -> u64 {
        self.started.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }

    /// Lock-free monotonic time-weighted occupancy accumulation (`units * dt_ns`).
    #[inline]
    fn tick_occupancy(&self, current_units: usize) {
        let now = self.now_ns();
        let prev = self.last_tick_ns.fetch_max(now, Ordering::Relaxed);
        if now > prev && current_units > 0 {
            let dt = now - prev;
            self.unit_ns_accum
                .fetch_add(dt.saturating_mul(current_units as u64), Ordering::Relaxed);
        }
    }

    #[inline]
    fn sync_cap_units(&self, limit: f64) -> usize {
        let cap = (limit.floor() as usize).max(1) * PAGE_UNITS;
        self.cap_units.store(cap, Ordering::Release);
        cap
    }

    #[inline]
    fn sync_last_decrease(&self, at: Option<Instant>) {
        let val = match at {
            None => NO_DECREASE_SENTINEL,
            Some(t) => {
                if t >= self.started {
                    t.duration_since(self.started)
                        .as_nanos()
                        .min(i64::MAX as u128) as i64
                } else {
                    -(self
                        .started
                        .duration_since(t)
                        .as_nanos()
                        .min((i64::MAX - 1) as u128) as i64)
                }
            }
        };
        self.last_decrease_rel_ns.store(val, Ordering::Release);
    }

    #[inline]
    fn recent_percentiles_fast(&self, kind: Kind) -> Option<(f64, f64)> {
        let packed = match kind {
            Kind::Head => self.cached_head_pcts.load(Ordering::Acquire),
            Kind::List | Kind::Probe => self.cached_page_pcts.load(Ordering::Acquire),
        };
        unpack_percentiles(packed)
    }

    #[inline]
    fn pushed_back_recently_fast(&self, kind: Kind) -> bool {
        let rel = self.last_decrease_rel_ns.load(Ordering::Acquire);
        if rel == NO_DECREASE_SENTINEL {
            return false;
        }
        let median = self
            .recent_percentiles_fast(kind)
            .map_or(0.0, |(median, _)| median);
        let quiet_ns = ((median * HEDGE_QUIET_MEDIANS * 1_000_000.0) as i128)
            .max(MIN_HEDGE_QUIET.as_nanos() as i128);
        let now_ns = self.started.elapsed().as_nanos() as i128;
        let elapsed_ns = now_ns - i128::from(rel);
        elapsed_ns < quiet_ns
    }

    #[inline]
    fn notify_available(&self) {
        let units = self.units.load(Ordering::Acquire);
        let cap = self.cap_units.load(Ordering::Acquire);
        let avail = cap.saturating_sub(units);
        if avail >= PAGE_UNITS && self.page_waiters.load(Ordering::Acquire) > 0 {
            self.page_freed.notify_one();
            if avail >= PAGE_UNITS + PROBE_UNITS {
                self.probe_freed.notify_one();
            }
        } else if avail >= PROBE_UNITS {
            self.probe_freed.notify_one();
        }
    }

    #[inline]
    fn notify_all_waiters(&self) {
        self.page_freed.notify_waiters();
        self.probe_freed.notify_waiters();
    }

    /// Wait for a slot.
    pub async fn acquire(&self, kind: Kind) -> Permit<'_> {
        // Fast path: try lock-free acquire before touching Notify.
        if let Some(permit) = self.try_acquire(kind) {
            return permit;
        }
        struct PageWaiterGuard<'a>(&'a AtomicUsize);
        impl Drop for PageWaiterGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Release);
            }
        }
        let _waiter_guard = if kind != Kind::Probe {
            self.page_waiters.fetch_add(1, Ordering::AcqRel);
            Some(PageWaiterGuard(&self.page_waiters))
        } else {
            None
        };
        let queue = match kind {
            Kind::Probe => &self.probe_freed,
            Kind::List | Kind::Head => &self.page_freed,
        };
        loop {
            let notified = queue.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(permit) = self.try_acquire(kind) {
                drop(_waiter_guard);
                self.notify_available();
                return permit;
            }
            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep(RECHECK) => {}
            }
        }
    }

    /// Lock-free fast-path slot acquisition (zero mutex on steady state).
    pub fn try_acquire(&self, kind: Kind) -> Option<Permit<'_>> {
        if kind == Kind::Probe && self.page_waiters.load(Ordering::Acquire) > 0 {
            return None;
        }
        if kind == Kind::Head && self.has_head_ceiling.load(Ordering::Acquire) {
            self.maybe_open_head_ceiling();
        }
        let cost = kind.units();
        let cap = self.cap_units.load(Ordering::Acquire);
        let mut cur = self.units.load(Ordering::Relaxed);
        loop {
            if cur + cost > cap {
                return None;
            }
            match self.units.compare_exchange_weak(
                cur,
                cur + cost,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        self.tick_occupancy(cur);
        let new_units = cur + cost;
        self.peak_units.fetch_max(new_units, Ordering::Relaxed);
        self.in_flight.fetch_add(1, Ordering::Relaxed);
        let quiet = if kind == Kind::List {
            let prev_pages = self.pages_in_flight.fetch_add(1, Ordering::Relaxed);
            prev_pages <= QUIET_PAGES
        } else {
            self.pages_in_flight.load(Ordering::Relaxed) <= QUIET_PAGES
        };
        Some(Permit {
            window: self,
            kind,
            quiet,
            done: false,
            wire_tracker: None,
        })
    }

    #[cold]
    fn maybe_open_head_ceiling(&self) {
        let mut s = self.state.lock().unwrap();
        if let Some(ceiling) = s.head_ceiling.take() {
            self.has_head_ceiling.store(false, Ordering::Release);
            let before = s.limit;
            s.open_for_heads(ceiling);
            self.max_units
                .store(s.max.max(1) * PAGE_UNITS, Ordering::Release);
            self.sync_cap_units(s.limit);
            if s.limit > before {
                drop(s);
                self.notify_all_waiters();
                self.limit_grew.notify_waiters();
            }
        } else {
            self.has_head_ceiling.store(false, Ordering::Release);
        }
    }

    /// Record a censored lower-bound latency from a slow attempt that was
    /// beaten by a hedge (prevents survivor bias under sustained slowdowns).
    pub fn record_censored(&self, kind: Kind, elapsed: Duration) {
        if kind == Kind::Probe {
            return;
        }
        let ms = elapsed.as_secs_f64() * 1000.0;
        let mut s = self.state.lock().unwrap();
        if let Some((p50, p90)) = s.record_recent(kind, ms) {
            let packed = pack_percentiles(p50, p90);
            match kind {
                Kind::Head => self.cached_head_pcts.store(packed, Ordering::Release),
                Kind::List | Kind::Probe => self.cached_page_pcts.store(packed, Ordering::Release),
            }
        }
    }

    fn release(
        &self,
        kind: Kind,
        quiet: bool,
        wire_tracker: Option<Arc<AtomicU64>>,
        outcome: Option<Outcome>,
    ) {
        let cost = kind.units();
        let prev_units = self.units.fetch_sub(cost, Ordering::AcqRel);
        self.tick_occupancy(prev_units);
        self.in_flight.fetch_sub(1, Ordering::Relaxed);
        if kind == Kind::List {
            self.pages_in_flight.fetch_sub(1, Ordering::Relaxed);
        }
        let raw = wire_tracker.map_or(0, |t| t.load(Ordering::Relaxed));
        let tracked = (raw & WIRE_TRACKED_BIT) != 0;
        let sends = raw & !WIRE_TRACKED_BIT;
        let count = if sends > 0 {
            sends
        } else if !tracked && outcome.is_some() {
            // Synthetic unit tests that resolve permits without hitting S3Transport.
            1
        } else {
            0
        };
        if count > 0 {
            match kind {
                Kind::List => {
                    self.list_requests.fetch_add(count, Ordering::Relaxed);
                }
                Kind::Probe => {
                    self.probes.fetch_add(count, Ordering::Relaxed);
                }
                Kind::Head => {
                    self.head_requests.fetch_add(count, Ordering::Relaxed);
                }
            }
        }
        if kind == Kind::Probe && outcome == Some(Outcome::Throttled) {
            self.probes_throttled.fetch_add(1, Ordering::Relaxed);
        }

        // Fast exit for abandoned/dropped permits with no congestion signal.
        let Some(outcome) = outcome else {
            self.notify_available();
            return;
        };
        if outcome == Outcome::Abandoned {
            self.notify_available();
            return;
        }

        let cap_grew = {
            let mut s = self.state.lock().unwrap();
            let before = s.limit;
            let before_cap = self.cap_units.load(Ordering::Relaxed);
            match outcome {
                Outcome::Answered(latency) => {
                    let ms = latency.as_secs_f64() * 1000.0;
                    if kind == Kind::List {
                        let prev_max = s.max;
                        s.record_page(ms, quiet);
                        if s.max != prev_max {
                            self.max_units
                                .store(s.max.max(1) * PAGE_UNITS, Ordering::Release);
                        }
                    }
                    if kind != Kind::Probe
                        && let Some((p50, p90)) = s.record_recent(kind, ms)
                    {
                        let packed = pack_percentiles(p50, p90);
                        match kind {
                            Kind::Head => self.cached_head_pcts.store(packed, Ordering::Release),
                            Kind::List | Kind::Probe => {
                                self.cached_page_pcts.store(packed, Ordering::Release);
                            }
                        }
                    }
                    if kind != Kind::Head {
                        let new_avg = match s.latency_ms {
                            Some(avg) => avg * 0.9 + ms * 0.1,
                            None => ms,
                        };
                        s.latency_ms = Some(new_avg);
                        let us = ((new_avg.max(0.0) * 1000.0).round() as u64).max(1);
                        self.cached_latency_us.store(us, Ordering::Release);
                    }
                    // Weight answers by slot units so 1/3-unit probes do not
                    // accelerate congestion-window growth 3x faster than pages.
                    s.answered += kind.units();
                    let threshold = (s.limit as usize).max(1) * PAGE_UNITS;
                    if s.answered >= threshold && s.limit < s.max as f64 {
                        // Concave recovery toward `w_max` when well below the
                        // previous sustainable knee, smoothly tapering to +1
                        // near `w_max`. Uncapped above 8 so wide windows (e.g.
                        // 1024) recover in a few RTTs instead of 25-50s.
                        let step = if s.limit < s.w_max * 0.9 {
                            ((s.w_max - s.limit) * 0.25).max(1.0)
                        } else {
                            1.0
                        };
                        s.limit = (s.limit + step).min(s.max as f64);
                        s.answered = 0;
                    }
                }
                Outcome::Throttled | Outcome::TimedOut => {
                    let round = Duration::from_secs_f64(
                        (s.latency_ms.unwrap_or(100.0) * 2.0 / 1000.0).max(0.1),
                    );
                    if s.last_decrease.is_none_or(|t| t.elapsed() >= round) {
                        // Preserve `w_max` across a brief 2-step drain burst,
                        // but decay it progressively on sustained multi-step
                        // drains so concave recovery does not spike back to a
                        // stale pre-collapse ceiling.
                        let in_drain_burst =
                            s.last_decrease.is_some_and(|t| t.elapsed() < round * 3);
                        if in_drain_burst {
                            s.w_max = s.w_max.min(s.limit / DECREASE);
                        } else {
                            s.w_max = s.limit;
                        }
                        s.limit = (s.limit * DECREASE).max(1.0);
                        let now = Instant::now();
                        s.last_decrease = Some(now);
                        self.sync_last_decrease(Some(now));
                        s.answered = 0;
                        log::info!(
                            "Request window: endpoint pushed back, window now {}",
                            s.limit as usize
                        );
                    }
                }
                Outcome::Abandoned => {}
            }
            if (s.limit - before).abs() > f64::EPSILON {
                let after_cap = self.sync_cap_units(s.limit);
                after_cap > before_cap
            } else {
                false
            }
        };

        // Any integer slot growth (+1.0 AIMD or auto-cap jump) frees both the
        // returning request's slot and the newly added slot(s): wake all waiters.
        if cap_grew {
            self.notify_all_waiters();
            self.limit_grew.notify_waiters();
        } else {
            self.notify_available();
        }
    }

    /// Resolves when the window's integer concurrency limit increases.
    pub fn limit_grew(&self) -> tokio::sync::futures::Notified<'_> {
        self.limit_grew.notified()
    }

    /// Without `-c`, how many requests the endpoint's latency so far calls
    /// for in flight (see `State::latency_target`); `None` with `-c`.
    pub fn latency_target(&self) -> Option<usize> {
        self.state.lock().unwrap().latency_target()
    }

    /// Current smoothed endpoint latency in milliseconds — lock-free.
    #[inline]
    pub fn latency_ms(&self) -> Option<f64> {
        let us = self.cached_latency_us.load(Ordering::Acquire);
        (us > 0).then_some(us as f64 / 1000.0)
    }

    /// Whether this side's endpoint recently pushed back (throttled or timed
    /// out) within its adaptive quiet recovery window — lock-free.
    #[inline]
    pub fn is_throttled(&self) -> bool {
        self.pushed_back_recently_fast(Kind::List)
    }

    /// Whether this side's window has pushed back and is still recovering below
    /// its maximum concurrency cap (`limit < max`) — lock-free.
    #[inline]
    pub fn is_backing_off(&self) -> bool {
        self.last_decrease_rel_ns.load(Ordering::Acquire) != NO_DECREASE_SENTINEL
            && self.cap_units.load(Ordering::Acquire) < self.max_units.load(Ordering::Acquire)
    }

    /// The window (requests the run may have in flight now) — lock-free.
    #[inline]
    pub fn limit(&self) -> usize {
        (self.cap_units.load(Ordering::Acquire) / PAGE_UNITS).max(1)
    }

    /// How long one request may take: ten typical latencies, at least
    /// `floor`, at most a minute — lock-free.
    #[inline]
    pub fn timeout(&self, floor: Duration) -> Duration {
        let us = self.cached_latency_us.load(Ordering::Acquire);
        let adaptive = if us == 0 {
            Duration::ZERO
        } else {
            Duration::from_secs_f64((us as f64 / 1_000_000.0) * TIMEOUT_LATENCIES)
        };
        adaptive.max(floor).min(MAX_TIMEOUT.max(floor))
    }

    /// How long a request may go unanswered before it is hedged — lock-free.
    #[inline]
    pub fn hedge_delay(&self, kind: Kind) -> Option<Duration> {
        let (median, p90) = self.recent_percentiles_fast(kind)?;
        if self.pushed_back_recently_fast(kind) {
            return None;
        }
        Some(
            Duration::from_secs_f64((median * HEDGE_MEDIANS).max(p90 * HEDGE_P90S) / 1000.0)
                .max(MIN_HEDGE_DELAY),
        )
    }

    /// Take one hedge from the side's budget — lock-free CAS.
    /// `List`, `Probe`, and `Head` each maintain independent budgets so a burst
    /// of probe hedges can never exhaust the listing page hedge budget.
    pub fn claim_hedge(&self, kind: Kind) -> bool {
        if self.pushed_back_recently_fast(kind) {
            return false;
        }
        let (requests, counter) = match kind {
            Kind::Head => (
                self.head_requests.load(Ordering::Relaxed) as f64,
                &self.head_hedged,
            ),
            Kind::List => (
                self.list_requests.load(Ordering::Relaxed) as f64,
                &self.hedged,
            ),
            Kind::Probe => (
                self.probes.load(Ordering::Relaxed) as f64,
                &self.probe_hedged,
            ),
        };
        let budget = HEDGE_BASE + (requests * HEDGE_SHARE) as u64;
        let mut cur = counter.load(Ordering::Relaxed);
        loop {
            if cur >= budget {
                return false;
            }
            match counter.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Relaxed) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Give back a hedge claimed but never sent — lock-free.
    pub fn unclaim_hedge(&self, kind: Kind) {
        let counter = match kind {
            Kind::Head => &self.head_hedged,
            Kind::List => &self.hedged,
            Kind::Probe => &self.probe_hedged,
        };
        let mut cur = counter.load(Ordering::Relaxed);
        while cur > 0 {
            match counter.compare_exchange_weak(cur, cur - 1, Ordering::AcqRel, Ordering::Relaxed) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    /// How long a probe waits for its answer before the caller goes on
    /// without it — lock-free.
    #[inline]
    pub fn probe_deadline(&self, floor: Duration) -> Duration {
        let timeout = self.timeout(floor);
        let us = self.cached_latency_us.load(Ordering::Acquire);
        if us == 0 {
            timeout
        } else {
            Duration::from_secs_f64((us as f64 / 1_000_000.0) * PROBE_LATENCIES)
                .max(MIN_PROBE_DEADLINE)
                .min(timeout)
        }
    }

    pub fn stats(&self) -> WindowStats {
        let cur_units = self.units.load(Ordering::Relaxed);
        self.tick_occupancy(cur_units);
        let elapsed_ns = self.started.elapsed().as_nanos() as f64;
        let unit_ns = self.unit_ns_accum.load(Ordering::Relaxed) as f64;
        WindowStats {
            list_requests: self.list_requests.load(Ordering::Relaxed),
            probes: self.probes.load(Ordering::Relaxed),
            hedged: self.hedged.load(Ordering::Relaxed)
                + self.probe_hedged.load(Ordering::Relaxed)
                + self.head_hedged.load(Ordering::Relaxed),
            head_requests: self.head_requests.load(Ordering::Relaxed),
            probes_throttled: self.probes_throttled.load(Ordering::Relaxed),
            peak_concurrency: self.peak_units.load(Ordering::Relaxed).div_ceil(PAGE_UNITS),
            avg_concurrency: if elapsed_ns > 0.0 {
                unit_ns / elapsed_ns / PAGE_UNITS as f64
            } else {
                0.0
            },
            final_limit: self.limit(),
        }
    }
}

/// A new window capped at `max` (`-c`), attaching an optional probe trace writer.
pub fn open_with_trace(
    max: usize,
    trace: Option<Arc<dyn crate::trace::S3TraceWriter>>,
) -> Arc<Window> {
    Arc::new(Window::new(max).with_trace(trace))
}

/// A window for a run without `-c`: it opens at `AUTO_START`, and once the
/// side's first quiet pages give the endpoint's latency, its cap rises to
/// what keeps the client's cores busy at that latency, up to `ceiling`.
pub fn open_auto_with_trace(
    ceiling: usize,
    trace: Option<Arc<dyn crate::trace::S3TraceWriter>>,
) -> Arc<Window> {
    let ceiling = ceiling.max(1);
    let window = Window::new(AUTO_START.min(ceiling)).with_trace(trace);
    {
        let mut s = window.state.lock().unwrap();
        s.auto_ceiling = Some(ceiling);
        s.auto_max = Some(ceiling);
        s.head_ceiling = Some(ceiling);
    }
    window.has_head_ceiling.store(true, Ordering::Release);
    Arc::new(window)
}

/// Aggregate statistics across a run's windows (one for `list`, two for `diff`).
pub fn aggregate_stats(windows: &[Arc<Window>]) -> WindowStats {
    let mut total = WindowStats::default();
    for w in windows {
        let s = w.stats();
        total.list_requests += s.list_requests;
        total.probes += s.probes;
        total.hedged += s.hedged;
        total.head_requests += s.head_requests;
        total.probes_throttled += s.probes_throttled;
        total.peak_concurrency += s.peak_concurrency;
        total.avg_concurrency += s.avg_concurrency;
        total.final_limit += s.final_limit;
    }
    total
}

// ── Jittered retry & throttle backoff ──────────────────────

const RETRY_BACKOFF_MAX_SHIFT: u32 = 5;
pub(crate) const RETRY_BACKOFF_CAP: Duration = Duration::from_secs(30);

fn backoff_jitter_u64() -> u64 {
    use std::cell::Cell;
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};

    thread_local! {
        static RNG: Cell<u64> = Cell::new({
            let mut h = RandomState::new().build_hasher();
            h.write_u64(0x9E37_79B9_7F4A_7C15);
            let s = h.finish();
            if s == 0 { 0x9E37_79B9_7F4A_7C15 } else { s }
        });
    }
    RNG.with(|cell| {
        let mut x = cell.get();
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        cell.set(x);
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    })
}

fn apply_equal_jitter(cap: Duration) -> Duration {
    let cap_ms = cap.as_millis() as u64;
    if cap_ms <= 1 {
        return cap;
    }
    let half = cap_ms / 2;
    let span = cap_ms - half + 1;
    Duration::from_millis(half + (backoff_jitter_u64() % span))
}

/// Deterministic exponential backoff ceiling before jitter.
pub(crate) fn retry_backoff_cap(initial_backoff_secs: u64, attempt: u32) -> Duration {
    if attempt == 0 || initial_backoff_secs == 0 {
        return Duration::ZERO;
    }
    let factor = 1u64 << attempt.min(RETRY_BACKOFF_MAX_SHIFT);
    Duration::from_secs(initial_backoff_secs.saturating_mul(factor)).min(RETRY_BACKOFF_CAP)
}

/// Equal-jittered retry backoff pause for transient errors.
pub(crate) fn retry_backoff(initial_backoff_secs: u64, attempt: u32) -> Duration {
    apply_equal_jitter(retry_backoff_cap(initial_backoff_secs, attempt))
}

/// Pause before retrying a throttled request: 100 ms doubling floor with upward
/// jitter `[base, min(base * 1.5, RETRY_BACKOFF_CAP)]`.
pub(crate) fn throttle_backoff(initial_backoff_secs: u64, attempt: u32) -> Duration {
    if attempt == 0 || initial_backoff_secs == 0 {
        return Duration::ZERO;
    }
    let factor = 1u64 << (attempt - 1).min(RETRY_BACKOFF_MAX_SHIFT);
    let base = Duration::from_millis(100u64.saturating_mul(factor))
        .min(retry_backoff_cap(initial_backoff_secs, attempt));
    let base_ms = base.as_millis() as u64;
    let extra = (base_ms / 2).max(1);
    let jittered =
        Duration::from_millis(base_ms.saturating_add(backoff_jitter_u64() % (extra + 1)));
    jittered.min(RETRY_BACKOFF_CAP)
}

#[cfg(test)]
#[path = "window_tests.rs"]
mod tests;
