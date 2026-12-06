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
//! and at the end of a run, and shrinking for those made runs slower
//! (`docs/validation-results/capacity-sizing-20261118.md`).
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
/// Listing pages a core decodes and writes per second, with room to spare
/// (measured: about 1,500 of 1,000 keys).
const PAGES_PER_CORE_SECOND: f64 = 1000.0;
/// A listing page sent with at most this many pages in flight is quiet:
/// its latency is the endpoint's, not a queue's (the listing starts as one
/// segment while discovery runs, so its first pages are quiet).
const QUIET_PAGES: usize = 4;
/// Quiet pages the automatic cap is read off (their median latency).
const AUTO_SAMPLES: usize = 3;
/// Pages after which the cap is set from whatever pages there were.
const AUTO_FALLBACK_PAGES: usize = 32;
/// Recent page latencies the hedge delay is read off.
const HEDGE_SAMPLES: usize = 64;
/// Page latencies needed before any page is hedged.
const MIN_HEDGE_SAMPLES: usize = 8;
/// Latencies recorded between two sorts of the recent ones.
const PERCENTILE_EVERY: usize = 8;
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

#[derive(Debug)]
struct State {
    max: usize,
    limit: f64,
    /// Slot units in flight (a page 3, a probe 1); the window holds
    /// `3 x limit`.
    units: usize,
    /// Requests in flight.
    in_flight: usize,
    /// Answers since the last change of `limit`.
    answered: usize,
    last_decrease: Option<Instant>,
    /// Smoothed latency of answered requests, ms (`None`: none yet).
    latency_ms: Option<f64>,
    /// Listing pages in flight.
    pages_in_flight: usize,
    /// Automatic cap still to set (no `-c`): up to this ceiling.
    auto_ceiling: Option<usize>,
    /// The automatic ceiling, for good (no `-c`).
    auto_max: Option<usize>,
    /// The automatic ceiling, until the side's first HeadObject opens the
    /// window to it (see `Kind::Head`).
    head_ceiling: Option<usize>,
    /// Latencies of quiet pages, and of all pages, until it is set, ms.
    quiet_ms: Vec<f64>,
    pages_ms: Vec<f64>,
    /// Latencies of the latest answered pages, ms (a ring of
    /// `HEDGE_SAMPLES`), and where the next one goes.
    recent_ms: Vec<f64>,
    recent_next: usize,
    /// The same for HeadObject answers, which hedge by their own latencies.
    recent_head_ms: Vec<f64>,
    recent_head_next: usize,
    /// Their median and 90th percentile, ms, kept as samples come in
    /// (pages', HEADs'): read for every request, sorted only every
    /// `PERCENTILE_EVERY` samples.
    page_percentiles: Option<(f64, f64)>,
    head_percentiles: Option<(f64, f64)>,
    // Statistics.
    peak: usize,
    started: Instant,
    last_change: Instant,
    in_flight_ms: f64,
    list_requests: u64,
    probes: u64,
    hedged: u64,
    head_hedged: u64,
    head_requests: u64,
    probes_throttled: u64,
}

impl State {
    fn new(max: usize) -> Self {
        let now = Instant::now();
        Self {
            max: max.max(1),
            limit: max.max(1) as f64,
            units: 0,
            in_flight: 0,
            answered: 0,
            last_decrease: None,
            latency_ms: None,
            pages_in_flight: 0,
            auto_ceiling: None,
            auto_max: None,
            head_ceiling: None,
            quiet_ms: Vec::new(),
            pages_ms: Vec::new(),
            recent_ms: Vec::with_capacity(HEDGE_SAMPLES),
            recent_next: 0,
            recent_head_ms: Vec::with_capacity(HEDGE_SAMPLES),
            recent_head_next: 0,
            page_percentiles: None,
            head_percentiles: None,
            peak: 0,
            started: now,
            last_change: now,
            in_flight_ms: 0.0,
            list_requests: 0,
            probes: 0,
            hedged: 0,
            head_hedged: 0,
            head_requests: 0,
            probes_throttled: 0,
        }
    }

    /// An answered page's latency, for the hedge delay.
    fn record_recent(&mut self, kind: Kind, ms: f64) {
        let (recent, next, percentiles) = match kind {
            Kind::Head => (
                &mut self.recent_head_ms,
                &mut self.recent_head_next,
                &mut self.head_percentiles,
            ),
            Kind::List | Kind::Probe => (
                &mut self.recent_ms,
                &mut self.recent_next,
                &mut self.page_percentiles,
            ),
        };
        if recent.len() < HEDGE_SAMPLES {
            recent.push(ms);
        } else {
            recent[*next] = ms;
        }
        *next = (*next + 1) % HEDGE_SAMPLES;
        if recent.len() >= MIN_HEDGE_SAMPLES
            && (percentiles.is_none() || *next % PERCENTILE_EVERY == 0)
        {
            let mut sorted = recent.clone();
            sorted.sort_by(f64::total_cmp);
            let at = |q: f64| sorted[((sorted.len() - 1) as f64 * q).round() as usize];
            *percentiles = Some((at(0.5), at(0.9)));
        }
    }

    /// Whether the window shrank lately: within 20 median page latencies,
    /// at least `MIN_HEDGE_QUIET`. No hedge is sent then — the first of a
    /// request (`hedge_delay`) or a later one (`claim_hedge`).
    fn pushed_back_recently(&self, kind: Kind) -> bool {
        let median = self
            .recent_percentiles(kind)
            .map_or(0.0, |(median, _)| median);
        let quiet =
            Duration::from_secs_f64(median * HEDGE_QUIET_MEDIANS / 1000.0).max(MIN_HEDGE_QUIET);
        self.last_decrease.is_some_and(|t| t.elapsed() < quiet)
    }

    /// The median and 90th percentile of the recent page latencies, ms.
    fn recent_percentiles(&self, kind: Kind) -> Option<(f64, f64)> {
        match kind {
            Kind::Head => self.head_percentiles,
            Kind::List | Kind::Probe => self.page_percentiles,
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
        let latency_ms = samples[samples.len() / 2];
        let target = latency_cap(latency_ms).clamp(self.max, ceiling);
        if target > self.max {
            self.max = target;
            // Unless the endpoint already pushed back, open to it at once.
            if self.last_decrease.is_none() {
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

    /// Without `-c`, HeadObject requests may fill the automatic ceiling: a
    /// bodiless answer costs the client a small share of a page's work, so
    /// the cap that keeps its cores busy with pages leaves them idle with
    /// HEADs. The window still shrinks when the endpoint pushes back.
    fn open_for_heads(&mut self, ceiling: usize) {
        if ceiling <= self.max {
            return;
        }
        self.max = ceiling;
        self.auto_ceiling = None;
        if self.last_decrease.is_none() {
            self.limit = ceiling as f64;
        }
        log::info!(
            "Request window: HeadObject requests, concurrency up to {}",
            ceiling
        );
    }

    /// Account the time spent at the current occupancy (in slot units).
    fn tick(&mut self) {
        let now = Instant::now();
        self.in_flight_ms +=
            self.units as f64 * now.duration_since(self.last_change).as_secs_f64() * 1000.0;
        self.last_change = now;
    }
}

/// Enough pages in flight to keep the client's cores busy at `latency_ms`
/// a page (Little's law).
fn latency_cap(latency_ms: f64) -> usize {
    let cores = std::thread::available_parallelism().map_or(4, |n| n.get()) as f64;
    (cores * PAGES_PER_CORE_SECOND * latency_ms / 1000.0).round() as usize
}

/// The window of one listing side (see `open`).
#[derive(Debug)]
pub struct Window {
    state: Mutex<State>,
    freed: Notify,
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
    /// A listing page: a slot; its latency is the side's page latency
    /// (request timeout, hedge delay, the automatic cap).
    List,
    /// A partitioning probe: a third of a slot.
    Probe,
    /// A `diff --compare checksum` HeadObject (or the one-key listing that
    /// checks a refused one): a slot, held to `-c` and shrinking the window
    /// when throttled or timed out, but no page: its latency (a bodiless
    /// answer) sets no page timeout or hedge delay, and it counts neither
    /// in `list_requests`. It is hedged by HEAD latencies, within a budget
    /// of its own. Without `-c`, a side's first one opens the window to the
    /// automatic ceiling.
    Head,
}

impl Kind {
    /// Slot units the request holds (a slot is `PAGE_UNITS`).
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
    /// A listing page sent with few pages in flight (see `QUIET_PAGES`).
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
    /// Requests sent again because the first went unanswered for long (see
    /// `hedge_delay`); counted in `list_requests`, `probes` or
    /// `head_requests` too.
    pub hedged: u64,
    /// `Kind::Head` requests (not in `list_requests`).
    pub head_requests: u64,
    /// Probes the endpoint throttled (pages and HEADs are counted by their
    /// callers, which classify the error).
    pub probes_throttled: u64,
    /// Most of the window in use at once, in slots (a page one, a probe a
    /// third): at most `-c` per side (a diff adds its sides' peaks).
    pub peak_concurrency: usize,
    /// Time-weighted mean of the window in use, in slots.
    pub avg_concurrency: f64,
    /// The window at the end of the run.
    pub final_limit: usize,
}

impl Window {
    pub fn new(max: usize) -> Self {
        Self {
            state: Mutex::new(State::new(max)),
            freed: Notify::new(),
        }
    }

    /// Wait for a slot.
    pub async fn acquire(&self, kind: Kind) -> Permit<'_> {
        loop {
            let notified = self.freed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(permit) = self.try_acquire(kind) {
                // One release can free room for several waiters (a page's
                // units fit three probes): pass the wake-up on while room
                // is left, rather than leave the rest to the next release
                // or the recheck.
                if self.has_room() {
                    self.freed.notify_one();
                }
                return permit;
            }
            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep(RECHECK) => {}
            }
        }
    }

    /// A slot now, if the window has one free (a hedge is never worth
    /// waiting for: a full window means the side is busy).
    pub fn try_acquire(&self, kind: Kind) -> Option<Permit<'_>> {
        let mut s = self.state.lock().unwrap();
        let cost = kind.units();
        // The first HEAD opens the window before it is counted: pages that
        // fill the window as it was do not hold it back.
        if kind == Kind::Head
            && let Some(ceiling) = s.head_ceiling.take()
        {
            let before = s.limit;
            s.open_for_heads(ceiling);
            if s.limit > before {
                // Every request waiting for a slot may now have one.
                self.freed.notify_waiters();
            }
        }
        let capacity = (s.limit.floor() as usize).max(1) * PAGE_UNITS;
        if s.units + cost > capacity {
            return None;
        }
        s.tick();
        let quiet = s.pages_in_flight <= QUIET_PAGES;
        s.units += cost;
        s.in_flight += 1;
        if kind == Kind::List {
            s.pages_in_flight += 1;
        }
        s.peak = s.peak.max(s.units);
        match kind {
            Kind::List => s.list_requests += 1,
            Kind::Probe => s.probes += 1,
            Kind::Head => s.head_requests += 1,
        }
        Some(Permit {
            window: self,
            kind,
            quiet,
            done: false,
        })
    }

    /// Whether the window has room for one more probe now.
    fn has_room(&self) -> bool {
        let s = self.state.lock().unwrap();
        s.units < (s.limit.floor() as usize).max(1) * PAGE_UNITS
    }

    fn release(&self, kind: Kind, quiet: bool, outcome: Option<Outcome>) {
        let grew = {
            let mut s = self.state.lock().unwrap();
            let before = s.limit;
            s.tick();
            s.units = s.units.saturating_sub(kind.units());
            s.in_flight = s.in_flight.saturating_sub(1);
            if kind == Kind::List {
                s.pages_in_flight = s.pages_in_flight.saturating_sub(1);
            }
            if kind == Kind::Probe && outcome == Some(Outcome::Throttled) {
                s.probes_throttled += 1;
            }
            match outcome {
                Some(Outcome::Answered(latency)) => {
                    let ms = latency.as_secs_f64() * 1000.0;
                    if kind == Kind::List {
                        s.record_page(ms, quiet);
                    }
                    if kind != Kind::Probe {
                        s.record_recent(kind, ms);
                    }
                    // A HEAD's latency is no listing request's.
                    if kind != Kind::Head {
                        s.latency_ms = Some(match s.latency_ms {
                            Some(avg) => avg * 0.9 + ms * 0.1,
                            None => ms,
                        });
                    }
                    s.answered += 1;
                    if s.answered >= (s.limit as usize).max(1) && s.limit < s.max as f64 {
                        s.limit = (s.limit + 1.0).min(s.max as f64);
                        s.answered = 0;
                    }
                }
                Some(Outcome::Throttled | Outcome::TimedOut) => {
                    // Once per round trip: the requests already in flight
                    // were sent under the old window, and their rejections
                    // are the same signal.
                    let round = Duration::from_secs_f64(
                        (s.latency_ms.unwrap_or(100.0) * 2.0 / 1000.0).max(0.1),
                    );
                    if s.last_decrease.is_none_or(|t| t.elapsed() >= round) {
                        s.limit = (s.limit * DECREASE).max(1.0);
                        s.last_decrease = Some(Instant::now());
                        s.answered = 0;
                        log::info!(
                            "Request window: endpoint pushed back, window now {}",
                            s.limit as usize
                        );
                    }
                }
                Some(Outcome::Abandoned) | None => {}
            }
            s.limit - before
        };
        if grew > 1.0 {
            // The window jumped open (cap set from page latency): wake every
            // waiter so all newly opened slots fill immediately.
            self.freed.notify_waiters();
        } else if grew > 0.0 {
            // AIMD +1 slot: wake one extra waiter (acquire relays if more room
            // remains) instead of stampeding all waiters onto the Mutex.
            self.freed.notify_one();
        }
        self.freed.notify_one();
    }

    /// Without `-c`, how many requests the endpoint's latency so far calls
    /// for in flight (see `State::latency_target`); `None` with `-c`.
    pub fn latency_target(&self) -> Option<usize> {
        self.state.lock().unwrap().latency_target()
    }

    /// The window (requests the run may have in flight now).
    pub fn limit(&self) -> usize {
        (self.state.lock().unwrap().limit.floor() as usize).max(1)
    }

    /// How long one request may take: ten typical latencies, at least
    /// `floor`, at most a minute.
    pub fn timeout(&self, floor: Duration) -> Duration {
        let latency = self.state.lock().unwrap().latency_ms;
        let adaptive = latency.map_or(Duration::ZERO, |ms| {
            Duration::from_secs_f64(ms * TIMEOUT_LATENCIES / 1000.0)
        });
        adaptive.max(floor).min(MAX_TIMEOUT.max(floor))
    }

    /// How long a request may go unanswered before it is hedged (sent once
    /// more): the larger of four median and two 90th-percentile recent
    /// latencies of its kind (pages and probes by pages', HeadObject by
    /// HEADs'), at least `MIN_HEDGE_DELAY`. `None` when none is hedged now:
    /// too few answered yet, or the endpoint pushed back recently.
    pub fn hedge_delay(&self, kind: Kind) -> Option<Duration> {
        let s = self.state.lock().unwrap();
        let (median, p90) = s.recent_percentiles(kind)?;
        if s.pushed_back_recently(kind) {
            return None;
        }
        Some(
            Duration::from_secs_f64((median * HEDGE_MEDIANS).max(p90 * HEDGE_P90S) / 1000.0)
                .max(MIN_HEDGE_DELAY),
        )
    }

    /// Take one hedge from the side's budget (a base plus a share of its
    /// pages; HeadObject requests have a budget of their own, from HEADs);
    /// `false` when it is spent, or the endpoint pushed back since
    /// `hedge_delay` was read.
    pub fn claim_hedge(&self, kind: Kind) -> bool {
        let mut s = self.state.lock().unwrap();
        let (requests, hedged) = match kind {
            Kind::Head => (s.head_requests as f64, s.head_hedged),
            // Probes count at their share of a slot.
            Kind::List | Kind::Probe => (
                s.list_requests as f64 + s.probes as f64 * PROBE_UNITS as f64 / PAGE_UNITS as f64,
                s.hedged,
            ),
        };
        let budget = HEDGE_BASE + (requests * HEDGE_SHARE) as u64;
        // The quiet period `hedge_delay` keeps (20 median latencies, at
        // least a second): a later hedge of the same request asks here only.
        if s.pushed_back_recently(kind) || hedged >= budget {
            return false;
        }
        match kind {
            Kind::Head => s.head_hedged += 1,
            Kind::List | Kind::Probe => s.hedged += 1,
        }
        true
    }

    /// Give back a hedge claimed but never sent (the first request answered
    /// while the hedge waited for a slot).
    pub fn unclaim_hedge(&self, kind: Kind) {
        let mut s = self.state.lock().unwrap();
        match kind {
            Kind::Head => s.head_hedged = s.head_hedged.saturating_sub(1),
            Kind::List | Kind::Probe => s.hedged = s.hedged.saturating_sub(1),
        }
    }

    /// How long a probe waits for its answer before the caller goes on
    /// without it: four typical latencies (at least a second), never past the
    /// request timeout. Before any latency is known, the request timeout.
    pub fn probe_deadline(&self, floor: Duration) -> Duration {
        let timeout = self.timeout(floor);
        match self.state.lock().unwrap().latency_ms {
            Some(ms) => Duration::from_secs_f64(ms * PROBE_LATENCIES / 1000.0)
                .max(MIN_PROBE_DEADLINE)
                .min(timeout),
            None => timeout,
        }
    }

    pub fn stats(&self) -> WindowStats {
        let mut s = self.state.lock().unwrap();
        s.tick();
        let elapsed_ms = s.started.elapsed().as_secs_f64() * 1000.0;
        WindowStats {
            list_requests: s.list_requests,
            probes: s.probes,
            hedged: s.hedged + s.head_hedged,
            head_requests: s.head_requests,
            probes_throttled: s.probes_throttled,
            peak_concurrency: s.peak.div_ceil(PAGE_UNITS),
            avg_concurrency: if elapsed_ms > 0.0 {
                s.in_flight_ms / elapsed_ms / PAGE_UNITS as f64
            } else {
                0.0
            },
            final_limit: (s.limit.floor() as usize).max(1),
        }
    }
}

static OPENED: Mutex<Vec<Arc<Window>>> = Mutex::new(Vec::new());

/// A new window capped at `max` (`-c`), for one listing side. Every window
/// opened in the process counts in `run_stats`.
pub fn open(max: usize) -> Arc<Window> {
    let window = Arc::new(Window::new(max));
    OPENED.lock().unwrap().push(Arc::clone(&window));
    window
}

/// A window for a run without `-c`: it opens at `AUTO_START`, and once the
/// side's first quiet pages give the endpoint's latency, its cap rises to
/// what keeps the client's cores busy at that latency, up to `ceiling`. A
/// 30 ms endpoint stays near the start; at 200 ms, 100 requests in flight
/// listed half as fast as 256.
pub fn open_auto(ceiling: usize) -> Arc<Window> {
    let window = Window::new(AUTO_START.min(ceiling));
    {
        let mut s = window.state.lock().unwrap();
        s.auto_ceiling = Some(ceiling.max(AUTO_START));
        s.auto_max = Some(ceiling.max(AUTO_START));
        s.head_ceiling = Some(ceiling.max(AUTO_START));
    }
    let window = Arc::new(window);
    OPENED.lock().unwrap().push(Arc::clone(&window));
    window
}

/// The run's statistics: every window's, added (a diff's two sides).
pub fn run_stats() -> WindowStats {
    let opened = OPENED.lock().unwrap();
    let mut total = WindowStats::default();
    for w in opened.iter() {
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
        w.state.lock().unwrap().last_decrease = Some(Instant::now() - Duration::from_millis(1500));
        assert_eq!(w.hedge_delay(Kind::List), None);
        assert!(
            !w.claim_hedge(Kind::List),
            "1.7.0 checked only the 1 s floor here"
        );
        w.state.lock().unwrap().last_decrease = Some(Instant::now() - Duration::from_secs(3));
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
        w.state.lock().unwrap().latency_ms = Some(3000.0);
        assert_eq!(w.timeout(floor), Duration::from_secs(30));
        w.state.lock().unwrap().latency_ms = Some(30_000.0);
        assert_eq!(w.timeout(floor), MAX_TIMEOUT);
        w.state.lock().unwrap().latency_ms = Some(30.0);
        assert_eq!(w.probe_deadline(floor), MIN_PROBE_DEADLINE);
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
        let total = run_stats();
        assert!(total.list_requests >= 2 && total.final_limit >= 17);
    }

    #[tokio::test]
    async fn without_c_the_cap_rises_to_the_endpoint_latency() {
        let w = open_auto(AUTO_CEILING);
        assert_eq!(w.limit(), AUTO_START);
        // Three quiet pages at 200 ms: enough in flight to keep every core
        // busy (1,000 pages a second each), within the ceiling.
        for _ in 0..AUTO_SAMPLES {
            w.acquire(Kind::List)
                .await
                .finish(Outcome::Answered(Duration::from_millis(200)));
        }
        let cores = std::thread::available_parallelism().map_or(4, |n| n.get());
        let expected = (cores * 200).clamp(AUTO_START, AUTO_CEILING);
        assert_eq!(w.limit(), expected);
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
        let waiting = futures::future::join_all((0..50).map(|_| w.acquire(Kind::List)));
        let head = async {
            tokio::task::yield_now().await;
            w.try_acquire(Kind::Head)
                .expect("the first HEAD opens a full window")
        };
        let (pages, head) = futures::join!(waiting, head);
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
            Some((cores * 1000).clamp(AUTO_START, AUTO_CEILING))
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
        let waiting = futures::future::join_all((0..200).map(|_| w.acquire(Kind::List)));
        let answer = async {
            tokio::task::yield_now().await;
            for permit in held {
                permit.finish(Outcome::Answered(Duration::from_secs(1)));
            }
        };
        let (pages, ()) = futures::join!(waiting, answer);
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
        let waiting = futures::future::join_all((0..3).map(|_| w.acquire(Kind::Probe)));
        let release = async {
            tokio::task::yield_now().await;
            let mut pages = pages;
            pages.pop().unwrap().finish(Outcome::Abandoned);
            pages
        };
        let (probes, pages) = futures::join!(waiting, release);
        assert_eq!(
            started.elapsed(),
            Duration::ZERO,
            "probes waited for a recheck"
        );
        drop((probes, pages));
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
}
