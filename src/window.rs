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
/// Decay cadence for the O(1) latency histogram (effective rolling window ~128-256 samples).
#[cfg(test)]
const HEDGE_SAMPLES: usize = 64;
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
    /// Whether at least one quiet `Kind::Probe` answered while `auto_ceiling` is open,
    /// allowing `open_auto` to size on the first quiet `Kind::List` page (RTT 1)
    /// without letting fast `max-keys=1` probes close or under-size the window.
    quiet_probe_seen: bool,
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
            quiet_probe_seen: false,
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

    /// A quiet startup probe answered while the automatic cap is still open.
    fn record_quiet_probe(&mut self) {
        if self.auto_ceiling.is_some() {
            self.quiet_probe_seen = true;
        }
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
        let ready_quiet = self.quiet_ms.len() >= AUTO_SAMPLES
            || (self.quiet_probe_seen && !self.quiet_ms.is_empty());
        let samples = if ready_quiet {
            std::mem::take(&mut self.quiet_ms)
        } else if self.pages_ms.len() >= AUTO_FALLBACK_PAGES {
            std::mem::take(&mut self.pages_ms)
        } else {
            return;
        };
        self.auto_ceiling = None;
        self.quiet_ms = Vec::new();
        self.pages_ms = Vec::new();
        self.quiet_probe_seen = false;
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

/// A slot in the window, held for the duration of one request.
#[must_use]
pub struct Permit<'a> {
    window: &'a Window,
    kind: Kind,
    quiet: bool,
    done: bool,
}

impl Permit<'_> {
    /// Release the slot and report how the request went.
    pub fn finish(mut self, outcome: Outcome) {
        self.done = true;
        self.window.release(self.kind, self.quiet, Some(outcome));
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.window.release(self.kind, self.quiet, None);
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
        match kind {
            Kind::List => self.list_requests.fetch_add(1, Ordering::Relaxed),
            Kind::Probe => self.probes.fetch_add(1, Ordering::Relaxed),
            Kind::Head => self.head_requests.fetch_add(1, Ordering::Relaxed),
        };
        Some(Permit {
            window: self,
            kind,
            quiet,
            done: false,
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

    fn release(&self, kind: Kind, quiet: bool, outcome: Option<Outcome>) {
        let cost = kind.units();
        let prev_units = self.units.fetch_sub(cost, Ordering::AcqRel);
        self.tick_occupancy(prev_units);
        self.in_flight.fetch_sub(1, Ordering::Relaxed);
        if kind == Kind::List {
            self.pages_in_flight.fetch_sub(1, Ordering::Relaxed);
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
                    // A quiet startup `Probe` lets `open_auto` close on the
                    // first quiet `List` page (RTT 1) without letting tiny
                    // `max-keys=1` probes close or under-size the cap alone.
                    if kind == Kind::Probe && quiet {
                        s.record_quiet_probe();
                    } else if kind == Kind::List {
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
        (us > 0).then(|| us as f64 / 1000.0)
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

/// A new window capped at `max` (`-c`), for one listing side.
pub fn open(max: usize) -> Arc<Window> {
    Arc::new(Window::new(max))
}

/// Like [`open`], attaching a per-run probe trace writer.
pub fn open_with_trace(
    max: usize,
    trace: Option<Arc<dyn crate::trace::S3TraceWriter>>,
) -> Arc<Window> {
    Arc::new(Window::new(max).with_trace(trace))
}

/// A window for a run without `-c`: it opens at `AUTO_START`, and once the
/// side's first quiet pages give the endpoint's latency, its cap rises to
/// what keeps the client's cores busy at that latency, up to `ceiling`.
pub fn open_auto(ceiling: usize) -> Arc<Window> {
    open_auto_with_trace(ceiling, None)
}

/// Like [`open_auto`], attaching a per-run probe trace writer.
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

#[cfg(test)]
mod tests {
    use super::*;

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
        let _probes = [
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
        let stats = w.stats();
        assert_eq!(
            (stats.list_requests, stats.probes, stats.peak_concurrency),
            (2, 3, 2)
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
        // Quiet probe + quiet list page open the cap in a single RTT.
        let rtt1 = open_auto(AUTO_CEILING);
        rtt1.acquire(Kind::Probe)
            .await
            .finish(Outcome::Answered(Duration::from_millis(200)));
        rtt1.acquire(Kind::List)
            .await
            .finish(Outcome::Answered(Duration::from_millis(200)));
        assert_eq!(rtt1.limit(), expected);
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

        // First full-page List response at 200ms WAN latency sizes the window
        // from the 200ms List latency (not diluted by 15ms probes).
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
}
