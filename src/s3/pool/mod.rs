//! Direct HTTP/1.1 + HTTP/2 connection pool over `hyper` + `tokio-rustls`.
//!
//! Designed specifically for high-throughput S3 listing and diffing:
//! - **Shared `rustls::ClientConfig`**: built once per run with native OS root
//!   certificates (`SSL_CERT_FILE`/`SSL_CERT_DIR` honored via `rustls-native-certs`),
//!   TLS 1.3 session resumption cache (`ClientSessionMemoryCache`), and ALPN
//!   `["h2", "http/1.1"]`.
//! - **Stale-while-revalidate `ArcSwap` multi-VIP DNS reservoir**: zero-alloc
//!   fast path for IP literals, single-flight cold resolution, 10s periodic
//!   refresh merging up to 64 VIPs (120s expiry, single-IP backoff up to 60s),
//!   least-loaded VIP selection, non-blocking background refresh with failure
//!   backoff, and Happy Eyeballs bounded connect deadlines.
//! - **Protocol-aware pooling**:
//!   - **HTTP/2**: true 4 MiB stream window + 32 MiB connection window, true
//!     Body-EOF in-flight tracking, thread-local P2C least-loaded routing,
//!     automatic closed-connection pruning, single-flight cold dial, smooth
//!     background scale-out up to 32 parallel TCP/H2 connections (up to 8
//!     parallel dials), and make-before-break multi-VIP connection rotation.
//!   - **HTTP/1.1**: per-origin `VecDeque` LIFO idle pool with front-side
//!     expired/closed eviction, `TCP_NODELAY`, 55s idle TTL (under 60s NAT
//!     timeouts), EOF-only return-to-pool, passive jittered multi-VIP rotation,
//!     and idempotent-only retry on stale keep-alive EOF.
//! - **Environment proxy support**: `HTTP_PROXY` / `HTTPS_PROXY` / `ALL_PROXY`
//!   / `NO_PROXY` via `hyper-util`'s env matcher, including HTTP & HTTPS proxies,
//!   exact-byte `CONNECT` tunneling, `Proxy-Authorization`, and explicit errors
//!   for unsupported schemes (`socks5://`).

use arc_swap::ArcSwap;
use bytes::Bytes;
use foldhash::HashMap;
use http::header::HeaderName;
use http::uri::{Authority, Parts as UriParts, PathAndQuery, Scheme};
use http::{HeaderMap, HeaderValue, Method, Request, StatusCode, Uri};
use http_body::{Body, Frame};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::client::conn::{http1, http2};
use hyper_util::client::proxy::matcher::{Intercept, Matcher as ProxyMatcher};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use rustls::client::ClientSessionMemoryCache;
use rustls_pki_types::ServerName;
use std::cell::Cell;
use std::collections::VecDeque;
use std::error::Error as StdError;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

const DNS_REFRESH_INTERVAL: Duration = Duration::from_secs(10);
const DNS_SINGLE_IP_MAX_REFRESH: Duration = Duration::from_secs(60);
const DNS_VIP_EXPIRE: Duration = Duration::from_secs(120);
const DNS_MAX_RESERVOIR_VIPS: usize = 64;
const DNS_MAX_DIAL_CANDIDATES: usize = 8;
const DNS_REFRESH_BACKOFF: Duration = Duration::from_secs(15);
const DNS_BAD_IP_QUARANTINE: Duration = Duration::from_secs(15);
/// Keep idle H1 sockets under common 60s cloud NAT / load-balancer idle timeouts.
const H1_IDLE_TTL: Duration = Duration::from_secs(55);
const H1_MAX_IDLE_PER_ORIGIN: usize = 1024;
/// Multi-VIP passive H1 rotation bounds (inactive when only a single VIP exists).
const H1_ROTATE_AGE_MIN: Duration = Duration::from_secs(45);
const H1_ROTATE_AGE_MAX: Duration = Duration::from_secs(90);
const H1_ROTATE_REQS_MIN: u32 = 500;
const H1_ROTATE_REQS_MAX: u32 = 1000;
const H2_MAX_CONNS_PER_ORIGIN: usize = 32;
const H2_TARGET_STREAMS_PER_CONN: usize = 6;
/// Soft per-connection stream cap during startup fan-out so burst requests
/// spread across newly dialed H2 connections instead of piling up behind
/// Connection #0's `SETTINGS_MAX_CONCURRENT_STREAMS`.
const H2_MAX_STREAMS_PER_CONN: usize = 100;
const H2_MAX_PARALLEL_DIALS: usize = 8;
/// Multi-VIP make-before-break H2 rotation bounds (inactive on single-VIP origins).
const H2_ROTATE_AGE_MIN: Duration = Duration::from_secs(60);
const H2_ROTATE_AGE_MAX: Duration = Duration::from_secs(120);
const H2_ROTATE_REQS_MIN: u64 = 2000;
const H2_ROTATE_REQS_MAX: u64 = 4000;
const H2_MAX_PARALLEL_ROTATIONS: usize = 2;
const H2_SCALE_FAILURE_BACKOFF: Duration = Duration::from_secs(5);
const H2_INITIAL_STREAM_WINDOW: u32 = 4 * 1024 * 1024;
const H2_INITIAL_CONN_WINDOW: u32 = 32 * 1024 * 1024;
const H2_MAX_FRAME_SIZE: u32 = 256 * 1024;
const H2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(20);
const H1_MAX_BUF_SIZE: usize = 64 * 1024;

const PROTO_UNKNOWN: u8 = 0;
const PROTO_H1_ONLY: u8 = 1;
const PROTO_H2: u8 = 2;

static P2C_THREAD_COUNTER: AtomicU64 = AtomicU64::new(1);

thread_local! {
    static LOCAL_P2C_RNG: Cell<u64> = Cell::new({
        let n = P2C_THREAD_COUNTER.fetch_add(1, Ordering::Relaxed);
        let mut x = n.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        x ^= x >> 30;
        x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x ^= x >> 27;
        x.max(1)
    });
}

#[inline]
fn next_p2c_seed() -> u64 {
    LOCAL_P2C_RNG.with(|c| {
        let mut x = c.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        c.set(x);
        x
    })
}

#[derive(Debug, Clone, Copy)]
struct RotationPolicy {
    h1_age_min: Duration,
    h1_age_max: Duration,
    h1_reqs_min: u32,
    h1_reqs_max: u32,
    h2_age_min: Duration,
    h2_age_max: Duration,
    h2_reqs_min: u64,
    h2_reqs_max: u64,
}

impl Default for RotationPolicy {
    fn default() -> Self {
        Self {
            h1_age_min: H1_ROTATE_AGE_MIN,
            h1_age_max: H1_ROTATE_AGE_MAX,
            h1_reqs_min: H1_ROTATE_REQS_MIN,
            h1_reqs_max: H1_ROTATE_REQS_MAX,
            h2_age_min: H2_ROTATE_AGE_MIN,
            h2_age_max: H2_ROTATE_AGE_MAX,
            h2_reqs_min: H2_ROTATE_REQS_MIN,
            h2_reqs_max: H2_ROTATE_REQS_MAX,
        }
    }
}

#[inline]
fn jitter_duration(min: Duration, max: Duration) -> Duration {
    if max <= min {
        return min;
    }
    let span_ms = max.saturating_sub(min).as_millis().min(u64::MAX as u128) as u64;
    if span_ms == 0 {
        return min;
    }
    let delta = next_p2c_seed() % (span_ms + 1);
    min + Duration::from_millis(delta)
}

#[inline]
fn jitter_u64(min: u64, max: u64) -> u64 {
    if max <= min {
        return min;
    }
    let span = max - min;
    min + (next_p2c_seed() % (span.saturating_add(1)))
}

#[inline]
fn is_idempotent(method: &Method) -> bool {
    matches!(
        *method,
        Method::GET | Method::HEAD | Method::PUT | Method::DELETE
    )
}

/// Format a `hyper::Error` together with its underlying source error (since
/// `hyper::Error::Display` prints only a generic description like `"http2 error"`).
fn format_hyper_error(e: &hyper::Error) -> String {
    match e.source() {
        Some(src) => format!("{e}: {src}"),
        None => e.to_string(),
    }
}

/// Transport-level error from the direct HTTP pool.
#[derive(Debug)]
pub enum TransportError {
    /// Non-retryable malformed URI / invalid HTTP header request construction error.
    InvalidRequest(String),
    ConnectTimeout(String),
    Connect(std::io::Error),
    /// Non-retryable TLS certificate verification, SNI, or protocol configuration error.
    TlsConfig(String),
    /// Transient TLS I/O closure error during handshake.
    Tls(String),
    /// Non-retryable proxy configuration or authentication error (e.g. 407, socks5).
    ProxyConfig(String),
    /// Transient proxy transport error.
    Proxy(String),
    Http(String),
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TransportError::InvalidRequest(m) => write!(f, "invalid HTTP request: {m}"),
            TransportError::ConnectTimeout(m) => f.write_str(m),
            TransportError::Connect(e) => write!(f, "connection error: {e}"),
            TransportError::TlsConfig(m) => write!(f, "TLS configuration/certificate error: {m}"),
            TransportError::Tls(m) => write!(f, "TLS error: {m}"),
            TransportError::ProxyConfig(m) => write!(f, "proxy error: {m}"),
            TransportError::Proxy(m) => write!(f, "proxy error: {m}"),
            TransportError::Http(m) => write!(f, "HTTP transport error: {m}"),
        }
    }
}

// ── Shared TLS configuration ───────────────────────────────

fn load_native_root_store() -> Arc<rustls::RootCertStore> {
    let mut roots = rustls::RootCertStore::empty();
    let cert_res = rustls_native_certs::load_native_certs();
    for cert in cert_res.certs {
        let _ = roots.add(cert);
    }
    if roots.is_empty() && !cert_res.errors.is_empty() {
        log::warn!(
            "Failed to load native root certificates: {:?}",
            cert_res.errors
        );
    }
    Arc::new(roots)
}

fn build_tls_config(
    roots: Arc<rustls::RootCertStore>,
    alpn_protocols: Vec<Vec<u8>>,
) -> Arc<rustls::ClientConfig> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("default TLS versions valid")
        .with_root_certificates(roots)
        .with_no_client_auth();
    cfg.alpn_protocols = alpn_protocols;
    cfg.resumption =
        rustls::client::Resumption::store(Arc::new(ClientSessionMemoryCache::new(1024)));
    Arc::new(cfg)
}

mod dns;
mod proxy;

use self::dns::DnsCache;
#[cfg(test)]
use self::dns::select_ips;
use self::proxy::{
    check_http_proxy_response, format_proxy_display, parse_proxy_target, perform_http_connect,
    read_env_no_proxy, resolve_proxy_intercept, strip_ipv6_brackets,
};
#[cfg(test)]
use self::proxy::{is_aws_link_local_host, no_proxy_matches};

// ── Per-origin HTTP/1.1 + HTTP/2 pool ──────────────────────

type OriginKey = (&'static str, String, u16);

struct H1Conn {
    sender: http1::SendRequest<Full<Bytes>>,
    last_used: Instant,
    created_at: Instant,
    requests_served: u32,
    max_age: Duration,
    max_requests: u32,
    #[allow(dead_code)]
    peer_ip: Option<IpAddr>,
}

impl H1Conn {
    #[inline]
    fn is_due_for_rotation(&self, now: Instant) -> bool {
        self.requests_served >= self.max_requests
            || now.duration_since(self.created_at) >= self.max_age
    }
}

struct H2Conn {
    sender: http2::SendRequest<Full<Bytes>>,
    in_flight: AtomicUsize,
    draining: AtomicBool,
    retiring: AtomicBool,
    created_at: Instant,
    requests_served: AtomicU64,
    max_age: Duration,
    max_requests: u64,
    peer_ip: Option<IpAddr>,
}

impl H2Conn {
    #[inline]
    fn is_unavailable(&self) -> bool {
        self.draining.load(Ordering::Acquire) || self.sender.is_closed()
    }

    #[inline]
    fn mark_draining(&self) {
        self.draining.store(true, Ordering::Release);
    }

    #[inline]
    fn is_due_for_rotation(&self, now: Instant) -> bool {
        !self.retiring.load(Ordering::Relaxed)
            && !self.is_unavailable()
            && (self.requests_served.load(Ordering::Relaxed) >= self.max_requests
                || now.duration_since(self.created_at) >= self.max_age)
    }
}

/// Decrements an HTTP/2 connection's in-flight stream counter when the
/// response body hits EOF or is dropped.
struct H2InFlightGuard {
    conn: Arc<H2Conn>,
    pool: Arc<OriginPool>,
}

impl Drop for H2InFlightGuard {
    #[inline]
    fn drop(&mut self) {
        let prev = self.conn.in_flight.fetch_sub(1, Ordering::AcqRel);
        if prev == H2_MAX_STREAMS_PER_CONN {
            self.pool.h2_conn_ready.notify_waiters();
        }
    }
}

/// RAII guard guaranteeing `h2_dialing` decrements even if a spawned scale-out task cancels/panics.
struct H2DialGuard {
    pool: Arc<OriginPool>,
}

impl Drop for H2DialGuard {
    fn drop(&mut self) {
        let prev = self.pool.h2_dialing.fetch_sub(1, Ordering::AcqRel);
        if prev == 1 {
            // Wake any fan-out waiters if the last in-flight dial finished or failed.
            self.pool.h2_conn_ready.notify_waiters();
        }
    }
}

/// RAII guard for make-before-break H2 multi-VIP rotation.
/// Ensures `h2_rotating` always decrements and clears `victim.retiring` if the
/// replacement dial fails or is canceled so the healthy victim stays active.
struct H2RotateGuard {
    pool: Arc<OriginPool>,
    victim: Arc<H2Conn>,
    replaced: bool,
}

impl Drop for H2RotateGuard {
    fn drop(&mut self) {
        if !self.replaced {
            self.victim.retiring.store(false, Ordering::Release);
        }
        self.pool.h2_rotating.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Response body wrapper that maintains true Body-EOF in-flight accounting
/// (for H2) and clean EOF-only connection return (for H1).
pub struct PooledBody {
    inner: Incoming,
    state: PooledBodyState,
}

enum PooledBodyState {
    H2 {
        _guard: H2InFlightGuard,
    },
    H1 {
        conn: Option<H1Conn>,
        pool: Arc<OriginPool>,
    },
}

impl PooledBody {
    #[inline]
    fn return_h1_if_clean(&mut self) {
        if let PooledBodyState::H1 { conn, pool } = &mut self.state
            && let Some(mut c) = conn.take()
            && !c.sender.is_closed()
        {
            c.last_used = Instant::now();
            pool.return_h1(c);
        }
    }
}

impl Body for PooledBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let res = Pin::new(&mut self.inner).poll_frame(cx);
        match &res {
            Poll::Ready(None) => {
                self.return_h1_if_clean();
            }
            Poll::Ready(Some(Ok(_))) if self.inner.is_end_stream() => {
                self.return_h1_if_clean();
            }
            Poll::Ready(Some(Err(_))) => {
                if let PooledBodyState::H1 { conn, .. } = &mut self.state {
                    conn.take();
                }
            }
            _ => {}
        }
        res
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

/// Response returned by [`S3Transport::send`] / [`S3Transport::send_on_pool`].
pub struct RawResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: PooledBody,
}

/// Per-origin connection pool shared across all requests to one `(scheme, host, port)`.
pub struct OriginPool {
    /// LIFO at back (warmest socket), evicts expired/closed sockets from front.
    h1_idle: Mutex<VecDeque<H1Conn>>,
    /// Lock-free H2 pool snapshot for zero-contention P2C selection on the hot path.
    h2_conns: ArcSwap<Vec<Arc<H2Conn>>>,
    h2_write_lock: Mutex<()>,
    h2_dialing: AtomicUsize,
    h2_rotating: AtomicUsize,
    /// Monotonic epoch for lock-free H2 scale-failure backoff timestamps.
    epoch: Instant,
    h2_scale_backoff_until_ms: AtomicU64,
    /// Signaled when a new H2 connection lands or an overloaded conn frees a stream.
    h2_conn_ready: tokio::sync::Notify,
    /// Single-flight lock for the very first HTTPS ALPN probe so 64 cold workers
    /// don't stampede 64 redundant TCP+TLS handshakes on an H2 origin.
    cold_dial_lock: tokio::sync::Mutex<()>,
    /// Negotiated protocol memory: `PROTO_UNKNOWN` | `PROTO_H1_ONLY` | `PROTO_H2`.
    protocol: AtomicU8,
    /// True when the origin host is an IP literal (`127.0.0.1`, `[::1]`, etc.):
    /// guarantees zero DNS refresh and zero connection rotation churn.
    is_ip_literal: bool,
    /// Latest count of healthy VIPs known in the DNS reservoir for this origin.
    /// Rotation is disabled whenever `<= 1` (single-VIP endpoints keep long-lived sockets).
    healthy_vips: AtomicUsize,
    /// Coarse request counter for periodic background DNS reservoir refresh.
    req_seq: AtomicU64,
    rotation: RotationPolicy,
}

impl std::fmt::Debug for OriginPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OriginPool")
            .field("protocol", &self.protocol.load(Ordering::Relaxed))
            .field("healthy_vips", &self.healthy_vips.load(Ordering::Relaxed))
            .finish()
    }
}

impl OriginPool {
    fn new_for_host(host: &str, rotation: RotationPolicy) -> Self {
        let is_ip_literal = strip_ipv6_brackets(host).parse::<IpAddr>().is_ok();
        Self {
            h1_idle: Mutex::new(VecDeque::new()),
            h2_conns: ArcSwap::from_pointee(Vec::new()),
            h2_write_lock: Mutex::new(()),
            h2_dialing: AtomicUsize::new(0),
            h2_rotating: AtomicUsize::new(0),
            epoch: Instant::now(),
            h2_scale_backoff_until_ms: AtomicU64::new(0),
            h2_conn_ready: tokio::sync::Notify::new(),
            cold_dial_lock: tokio::sync::Mutex::new(()),
            protocol: AtomicU8::new(PROTO_UNKNOWN),
            is_ip_literal,
            healthy_vips: AtomicUsize::new(1),
            req_seq: AtomicU64::new(0),
            rotation,
        }
    }

    #[cfg(test)]
    fn new() -> Self {
        Self::new_for_host("127.0.0.1", RotationPolicy::default())
    }

    #[inline]
    pub(super) fn is_ip_literal(&self) -> bool {
        self.is_ip_literal
    }

    #[inline]
    pub(super) fn set_healthy_vips(&self, count: usize) {
        self.healthy_vips.store(count.max(1), Ordering::Relaxed);
    }

    /// True only when this hostname resolves to multiple healthy VIPs.
    /// Single-IP endpoints and IP literals always return `false`, ensuring zero
    /// unnecessary disconnects or redials.
    #[inline]
    fn is_multi_vip(&self) -> bool {
        !self.is_ip_literal && self.healthy_vips.load(Ordering::Relaxed) > 1
    }

    #[inline]
    fn now_ms(&self) -> u64 {
        self.epoch.elapsed().as_millis().min(u64::MAX as u128) as u64
    }

    /// Snapshot current active H2 connections per VIP so scale-out and rotation
    /// dials prefer least-loaded VIPs across the reservoir.
    fn h2_vip_loads(&self) -> Vec<(IpAddr, usize)> {
        let guard = self.h2_conns.load();
        let mut counts: Vec<(IpAddr, usize)> = Vec::with_capacity(guard.len());
        for c in guard.iter() {
            if c.is_unavailable() {
                continue;
            }
            if let Some(ip) = c.peer_ip {
                if let Some(entry) = counts.iter_mut().find(|(k, _)| *k == ip) {
                    entry.1 += 1;
                } else {
                    counts.push((ip, 1));
                }
            }
        }
        counts
    }

    /// Claim one parallel H2 scale-out dial slot if below both `H2_MAX_PARALLEL_DIALS`
    /// and `H2_MAX_CONNS_PER_ORIGIN` (accounting for live + in-flight dials) and not in
    /// scale-failure backoff. 100% lock-free on the hot path.
    fn try_claim_h2_scale_slot(&self) -> bool {
        let mut cur = self.h2_dialing.load(Ordering::Relaxed);
        if cur >= H2_MAX_PARALLEL_DIALS {
            return false;
        }
        let until_ms = self.h2_scale_backoff_until_ms.load(Ordering::Acquire);
        if until_ms != 0 && self.now_ms() < until_ms {
            return false;
        }
        let live = self.h2_conns.load().len();
        if live >= H2_MAX_CONNS_PER_ORIGIN {
            return false;
        }
        let max_dials = H2_MAX_PARALLEL_DIALS.min(H2_MAX_CONNS_PER_ORIGIN - live);
        loop {
            if cur >= max_dials {
                return false;
            }
            match self.h2_dialing.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Claim one bounded make-before-break H2 rotation slot (not in backoff).
    fn try_claim_h2_rotate_slot(&self) -> bool {
        let until_ms = self.h2_scale_backoff_until_ms.load(Ordering::Acquire);
        if until_ms != 0 && self.now_ms() < until_ms {
            return false;
        }
        let mut cur = self.h2_rotating.load(Ordering::Relaxed);
        loop {
            if cur >= H2_MAX_PARALLEL_ROTATIONS {
                return false;
            }
            match self.h2_rotating.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }

    fn note_h2_scale_failure(&self) {
        let until = self
            .now_ms()
            .saturating_add(H2_SCALE_FAILURE_BACKOFF.as_millis() as u64);
        self.h2_scale_backoff_until_ms
            .store(until, Ordering::Release);
    }

    fn take_h1(&self) -> Option<H1Conn> {
        let now = Instant::now();
        let multi_vip = self.is_multi_vip();
        let mut deque = self.h1_idle.lock().unwrap_or_else(|e| e.into_inner());
        // Evict stale/closed entries sitting at the cold front so dead sockets
        // never clog the pool or waste FDs.
        while let Some(front) = deque.front() {
            if now.duration_since(front.last_used) > H1_IDLE_TTL
                || front.sender.is_closed()
                || (multi_vip && front.is_due_for_rotation(now))
            {
                deque.pop_front();
            } else {
                break;
            }
        }
        while let Some(conn) = deque.pop_back() {
            if now.duration_since(conn.last_used) <= H1_IDLE_TTL
                && !conn.sender.is_closed()
                && !(multi_vip && conn.is_due_for_rotation(now))
            {
                return Some(conn);
            }
        }
        None
    }

    fn return_h1(&self, conn: H1Conn) {
        if conn.sender.is_closed() {
            return;
        }
        let now = Instant::now();
        let multi_vip = self.is_multi_vip();
        if multi_vip && conn.is_due_for_rotation(now) {
            // Passive multi-VIP rotation: retire at response EOF so the next
            // request dials a freshly balanced VIP without stalling this reply.
            return;
        }
        let mut deque = self.h1_idle.lock().unwrap_or_else(|e| e.into_inner());
        // Evict expired/closed front entries before checking the cap so healthy
        // sockets are never dropped behind stale ones.
        while let Some(front) = deque.front() {
            if now.duration_since(front.last_used) > H1_IDLE_TTL
                || front.sender.is_closed()
                || (multi_vip && front.is_due_for_rotation(now))
            {
                deque.pop_front();
            } else {
                break;
            }
        }
        if deque.len() >= H1_MAX_IDLE_PER_ORIGIN {
            // Drop the oldest idle connection to retain the freshest one.
            deque.pop_front();
        }
        deque.push_back(conn);
    }

    /// Pick an active H2 connection using lock-free thread-local P2C least-loaded
    /// selection. Returns `(conn, should_spawn_more)`.
    fn pick_h2(&self) -> (Option<Arc<H2Conn>>, bool) {
        self.pick_h2_excluding(&[])
    }

    fn pick_h2_excluding(&self, excluded: &[&Arc<H2Conn>]) -> (Option<Arc<H2Conn>>, bool) {
        let is_excluded = |c: &Arc<H2Conn>| excluded.iter().any(|ex| Arc::ptr_eq(c, ex));
        let (pick, need_prune, should_scale) = {
            let guard = self.h2_conns.load();
            let n = guard.len();
            if n == 0 {
                return (None, false);
            }
            let (pick, saw_closed) = if n == 1 {
                let c = &guard[0];
                let closed = c.is_unavailable();
                if closed || is_excluded(c) {
                    drop(guard);
                    if closed {
                        self.prune_closed_h2();
                    }
                    return (None, false);
                }
                (Arc::clone(c), false)
            } else {
                let seed = next_p2c_seed();
                let a = (seed as usize) % n;
                let b = ((seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 32) as usize) % n;
                let b = if b == a { (a + 1) % n } else { b };
                let ca = &guard[a];
                let cb = &guard[b];
                let closed_a = ca.is_unavailable();
                let closed_b = cb.is_unavailable();
                let skip_a = closed_a || is_excluded(ca);
                let skip_b = closed_b || is_excluded(cb);
                if skip_a && !skip_b {
                    (Arc::clone(cb), closed_a)
                } else if skip_b && !skip_a {
                    (Arc::clone(ca), closed_b)
                } else if skip_a && skip_b {
                    match guard
                        .iter()
                        .find(|c| !c.is_unavailable() && !is_excluded(c))
                    {
                        Some(other) => (Arc::clone(other), closed_a || closed_b),
                        None => {
                            drop(guard);
                            if closed_a || closed_b {
                                self.prune_closed_h2();
                            }
                            return (None, false);
                        }
                    }
                } else if ca.in_flight.load(Ordering::Relaxed)
                    <= cb.in_flight.load(Ordering::Relaxed)
                {
                    (Arc::clone(ca), closed_a)
                } else {
                    (Arc::clone(cb), closed_b)
                }
            };
            let mut pick = pick;
            let mut load = pick.in_flight.load(Ordering::Relaxed);
            // Fast path is O(1) P2C; if the two-choice sample happened to land
            // on a saturated connection while `n > 2`, scan the small (<=32)
            // live slice so freshly scaled-out idle connections are picked
            // immediately instead of stalling or overloading a busy peer.
            if load >= H2_MAX_STREAMS_PER_CONN
                && n > 2
                && let Some((best, best_load)) = guard
                    .iter()
                    .filter(|c| !c.is_unavailable() && !is_excluded(c))
                    .map(|c| (c, c.in_flight.load(Ordering::Relaxed)))
                    .min_by_key(|&(_, l)| l)
                && best_load < load
            {
                pick = Arc::clone(best);
                load = best_load;
            }
            let live_est = if saw_closed { n.saturating_sub(1) } else { n };
            let should_scale =
                load >= H2_TARGET_STREAMS_PER_CONN && live_est < H2_MAX_CONNS_PER_ORIGIN;
            (pick, saw_closed, should_scale)
        };
        if need_prune {
            self.prune_closed_h2();
        }
        if pick.is_unavailable() || is_excluded(&pick) {
            let guard = self.h2_conns.load();
            if let Some(live) = guard
                .iter()
                .find(|c| !c.is_unavailable() && !is_excluded(c))
            {
                let live = Arc::clone(live);
                let load = live.in_flight.load(Ordering::Relaxed);
                let scale =
                    load >= H2_TARGET_STREAMS_PER_CONN && guard.len() < H2_MAX_CONNS_PER_ORIGIN;
                return (Some(live), scale);
            }
            return (None, false);
        }
        (Some(pick), should_scale)
    }

    fn add_h2(&self, conn: Arc<H2Conn>) {
        self.protocol.store(PROTO_H2, Ordering::Release);
        let _guard = self.h2_write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let old = self.h2_conns.load();
        let mut next: Vec<Arc<H2Conn>> = old
            .iter()
            .filter(|c| !c.is_unavailable())
            .cloned()
            .collect();
        if next.len() < H2_MAX_CONNS_PER_ORIGIN {
            next.push(conn);
        }
        self.h2_conns.store(Arc::new(next));
        drop(_guard);
        self.h2_conn_ready.notify_waiters();
    }

    /// Atomically replace `victim` with `fresh` (make-before-break) and mark
    /// `victim` draining so its remaining in-flight streams finish cleanly
    /// while new requests immediately route to `fresh`.
    fn replace_h2(&self, victim: &Arc<H2Conn>, fresh: Arc<H2Conn>) {
        self.protocol.store(PROTO_H2, Ordering::Release);
        let _guard = self.h2_write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let old = self.h2_conns.load();
        let mut next: Vec<Arc<H2Conn>> = Vec::with_capacity(old.len().max(1));
        for c in old.iter() {
            if Arc::ptr_eq(c, victim) || c.is_unavailable() {
                continue;
            }
            next.push(Arc::clone(c));
        }
        if next.len() < H2_MAX_CONNS_PER_ORIGIN {
            next.push(fresh);
        }
        victim.mark_draining();
        self.h2_conns.store(Arc::new(next));
        drop(_guard);
        self.h2_conn_ready.notify_waiters();
    }

    fn prune_closed_h2(&self) {
        let _guard = self.h2_write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let old = self.h2_conns.load();
        if !old.iter().any(|c| c.is_unavailable()) {
            return;
        }
        let next: Vec<Arc<H2Conn>> = old
            .iter()
            .filter(|c| !c.is_unavailable())
            .cloned()
            .collect();
        self.h2_conns.store(Arc::new(next));
    }
}

enum EstablishedConn {
    H1(H1Conn),
    H2(Arc<H2Conn>),
}

/// Whether a failed send on a pooled socket may be safely retried on a fresh
/// connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StaleRetry {
    /// Failed before any request bytes were written (`sender.ready().await`
    /// rejected a dead idle socket, or RFC 9113 §8.7 `REFUSED_STREAM`): safe
    /// to retry for ALL methods including POST.
    PreSend,
    /// Failed after sending (`GOAWAY`, reset, or stale H1 EOF/RST):
    /// safe to retry only for idempotent methods (`GET`/`HEAD`/`PUT`/`DELETE`).
    PostSend,
    /// Non-retryable error.
    None,
}

impl StaleRetry {
    #[inline]
    fn allowed(self, idempotent: bool) -> bool {
        match self {
            Self::PreSend => true,
            Self::PostSend => idempotent,
            Self::None => false,
        }
    }
}

/// Hard ceiling on HTTP/2 send attempts per request inside `send_h2_with_recovery`.
const H2_MAX_ATTEMPTS: usize = 3;
/// Hard ceiling on post-failure `cold_dial_lock` recovery passes per request.
const H2_MAX_COLD_RECOVERIES: usize = 1;

#[allow(clippy::large_enum_variant)]
enum H2Outcome {
    Response(RawResponse),
    /// Origin negotiated `http/1.1` (`PROTO_H1_ONLY`) inside `cold_dial_lock`.
    FallbackH1,
}

/// Shared HTTP/1.1 + HTTP/2 transport for an entire `s3tl` run.
#[derive(Clone)]
pub struct S3Transport {
    inner: Arc<S3TransportInner>,
    connect_timeout: Duration,
}

struct S3TransportInner {
    dns: DnsCache,
    roots: Arc<rustls::RootCertStore>,
    /// Origin TLS connector (ALPN `h2`, `http/1.1`).
    tls: TlsConnector,
    /// HTTPS proxy TLS connector (ALPN `http/1.1` only), built lazily on first HTTPS proxy use.
    tls_h1: OnceLock<TlsConnector>,
    proxy: ProxyMatcher,
    no_proxy_raw: String,
    pools: RwLock<HashMap<OriginKey, Arc<OriginPool>>>,
    rotation: RotationPolicy,
}

impl std::fmt::Debug for S3Transport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Transport")
            .field("connect_timeout", &self.connect_timeout)
            .finish()
    }
}

impl S3Transport {
    pub fn new(connect_timeout: Duration) -> Self {
        let roots = load_native_root_store();
        let tls_cfg = build_tls_config(
            Arc::clone(&roots),
            vec![b"h2".to_vec(), b"http/1.1".to_vec()],
        );
        Self {
            inner: Arc::new(S3TransportInner {
                dns: DnsCache::new(DNS_REFRESH_INTERVAL),
                roots,
                tls: TlsConnector::from(tls_cfg),
                tls_h1: OnceLock::new(),
                proxy: ProxyMatcher::from_env(),
                no_proxy_raw: read_env_no_proxy(),
                pools: RwLock::new(HashMap::default()),
                rotation: RotationPolicy::default(),
            }),
            connect_timeout,
        }
    }

    #[cfg(test)]
    fn new_for_test(
        connect_timeout: Duration,
        dns: DnsCache,
        rotation: RotationPolicy,
        roots: Arc<rustls::RootCertStore>,
    ) -> Self {
        let tls_cfg = build_tls_config(
            Arc::clone(&roots),
            vec![b"h2".to_vec(), b"http/1.1".to_vec()],
        );
        Self {
            inner: Arc::new(S3TransportInner {
                dns,
                roots,
                tls: TlsConnector::from(tls_cfg),
                tls_h1: OnceLock::new(),
                proxy: ProxyMatcher::builder().build(),
                no_proxy_raw: String::new(),
                pools: RwLock::new(HashMap::default()),
                rotation,
            }),
            connect_timeout,
        }
    }

    /// Return a lightweight handle sharing the same TLS config, DNS cache, and
    /// connection pools but enforcing `connect_timeout` on new dials.
    #[inline]
    pub fn with_connect_timeout(&self, connect_timeout: Duration) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            connect_timeout,
        }
    }

    /// Send an arbitrary HTTP/HTTPS request to `uri` through this transport's
    /// shared TLS, DNS, proxy, and connection pools (used by the `aws-config`
    /// credential HTTP adapter for IMDS/ECS/STS/SSO).
    pub async fn send_uri(
        &self,
        method: Method,
        uri: Uri,
        headers: &[(HeaderName, HeaderValue)],
        body: Bytes,
    ) -> Result<RawResponse, TransportError> {
        let scheme: &'static str = match uri.scheme_str() {
            Some(s) if s.eq_ignore_ascii_case("https") => "https",
            Some(s) if s.eq_ignore_ascii_case("http") => "http",
            Some(other) => {
                return Err(TransportError::InvalidRequest(format!(
                    "unsupported URI scheme '{other}'"
                )));
            }
            None => {
                return Err(TransportError::InvalidRequest("URI missing scheme".into()));
            }
        };
        let uri_scheme = if scheme == "https" {
            Scheme::HTTPS
        } else {
            Scheme::HTTP
        };
        if uri.authority().is_none() {
            return Err(TransportError::InvalidRequest(
                "URI missing authority".into(),
            ));
        }
        let raw_host = uri
            .host()
            .ok_or_else(|| TransportError::InvalidRequest("URI missing host".into()))?;
        let raw_host_lower = raw_host.to_ascii_lowercase();
        let host = strip_ipv6_brackets(&raw_host_lower);
        let default_port = if scheme == "https" { 443 } else { 80 };
        let port = uri.port_u16().unwrap_or(default_port);
        let default_host_header = if port == default_port {
            raw_host_lower.clone()
        } else {
            format!("{raw_host_lower}:{port}")
        };
        // Honor an explicit caller-supplied `Host` header for both H1 and H2
        // `:authority`; otherwise use the normalized `host[:non-default-port]`
        // (never raw `uri.authority()`, which could leak `userinfo@` or `:443`).
        let explicit_host = headers
            .iter()
            .rev()
            .find(|(k, _)| *k == http::header::HOST)
            .and_then(|(_, v)| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let effective_authority_str = explicit_host.unwrap_or(default_host_header.as_str());
        let authority: Authority = effective_authority_str.parse().map_err(|e| {
            TransportError::InvalidRequest(format!(
                "invalid authority '{effective_authority_str}': {e}"
            ))
        })?;
        let host_header_value = HeaderValue::from_str(effective_authority_str).map_err(|e| {
            TransportError::InvalidRequest(format!(
                "invalid Host header '{effective_authority_str}': {e}"
            ))
        })?;
        let path_and_query = uri
            .path_and_query()
            .cloned()
            .unwrap_or_else(|| PathAndQuery::from_static("/"));
        let pool = self.origin_pool(scheme, host, port);
        let proxy_intercept = self.proxy_for_origin(scheme, &default_host_header);
        self.send_on_pool(
            &pool,
            proxy_intercept.as_ref(),
            scheme,
            &uri_scheme,
            &authority,
            host,
            port,
            &host_header_value,
            method,
            &path_and_query,
            headers,
            body,
        )
        .await
    }

    #[inline]
    fn tls_h1(&self) -> &TlsConnector {
        self.inner.tls_h1.get_or_init(|| {
            let cfg = build_tls_config(Arc::clone(&self.inner.roots), vec![b"http/1.1".to_vec()]);
            TlsConnector::from(cfg)
        })
    }

    /// Return the proxy URL (`scheme://host[:port]`, no credentials) that this
    /// transport would route `url` through, for `s3tl check`.
    pub fn proxy_display_for_url(url: &str) -> Option<String> {
        let uri: Uri = url.parse().ok()?;
        let intercept =
            resolve_proxy_intercept(&ProxyMatcher::from_env(), &read_env_no_proxy(), &uri)?;
        format_proxy_display(&intercept)
    }

    /// Pre-resolve the proxy decision for an origin once per `S3Client`.
    pub fn proxy_for_origin(&self, scheme: &'static str, host_header: &str) -> Option<Intercept> {
        let probe_uri: Uri = format!("{scheme}://{host_header}/").parse().ok()?;
        resolve_proxy_intercept(&self.inner.proxy, &self.inner.no_proxy_raw, &probe_uri)
    }

    /// Fetch or create the per-origin pool once per `S3Client` (avoids per-request
    /// `RwLock` + `host.to_string()` allocation on the hot path).
    pub fn origin_pool(&self, scheme: &'static str, host: &str, port: u16) -> Arc<OriginPool> {
        {
            let guard = self.inner.pools.read().unwrap_or_else(|e| e.into_inner());
            if let Some(p) = guard.get(&(scheme, host.to_string(), port)) {
                return Arc::clone(p);
            }
        }
        let rotation = self.inner.rotation;
        let mut guard = self.inner.pools.write().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            guard
                .entry((scheme, host.to_string(), port))
                .or_insert_with(|| Arc::new(OriginPool::new_for_host(host, rotation))),
        )
    }

    fn maybe_spawn_h2_scale_out(
        &self,
        pool: &Arc<OriginPool>,
        host: &str,
        port: u16,
        proxy_intercept: Option<&Intercept>,
    ) {
        if !pool.try_claim_h2_scale_slot() {
            return;
        }
        let this = self.clone();
        let pool_bg = Arc::clone(pool);
        let host_bg = host.to_string();
        let proxy_bg = proxy_intercept.cloned();
        tokio::spawn(async move {
            let _guard = H2DialGuard {
                pool: Arc::clone(&pool_bg),
            };
            let vip_loads = pool_bg.h2_vip_loads();
            match this
                .connect_origin_for_pool(
                    "https",
                    &host_bg,
                    port,
                    proxy_bg.as_ref(),
                    &pool_bg,
                    &vip_loads,
                )
                .await
            {
                Ok(EstablishedConn::H2(conn)) => {
                    pool_bg.add_h2(conn);
                }
                Ok(EstablishedConn::H1(_)) => {}
                Err(_) => {
                    pool_bg.note_h2_scale_failure();
                }
            }
        });
    }

    /// Make-before-break H2 rotation for multi-VIP endpoints: dials a fresh
    /// H2 connection to a least-loaded VIP in the background, swaps it into
    /// `pool.h2_conns` atomically, and marks `victim` draining so in-flight
    /// streams finish cleanly with zero errors and zero pool-size dip.
    fn maybe_spawn_h2_rotation(
        &self,
        pool: &Arc<OriginPool>,
        victim: &Arc<H2Conn>,
        host: &str,
        port: u16,
    ) {
        if !pool.is_multi_vip() || !victim.is_due_for_rotation(Instant::now()) {
            return;
        }
        if !pool.try_claim_h2_rotate_slot() {
            return;
        }
        if victim
            .retiring
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            pool.h2_rotating.fetch_sub(1, Ordering::AcqRel);
            return;
        }
        let this = self.clone();
        let pool_bg = Arc::clone(pool);
        let victim_bg = Arc::clone(victim);
        let host_bg = host.to_string();
        tokio::spawn(async move {
            let mut guard = H2RotateGuard {
                pool: Arc::clone(&pool_bg),
                victim: Arc::clone(&victim_bg),
                replaced: false,
            };
            let vip_loads = pool_bg.h2_vip_loads();
            match this
                .connect_origin_for_pool("https", &host_bg, port, None, &pool_bg, &vip_loads)
                .await
            {
                Ok(EstablishedConn::H2(fresh)) => {
                    pool_bg.replace_h2(&victim_bg, fresh);
                    guard.replaced = true;
                }
                Ok(EstablishedConn::H1(_)) => {
                    // Unexpected ALPN downgrade during rotation: keep healthy H2 victim.
                    pool_bg.note_h2_scale_failure();
                }
                Err(_) => {
                    // Dial failed: backoff and keep healthy victim active.
                    pool_bg.note_h2_scale_failure();
                }
            }
        });
    }

    /// Pick an H2 connection, waiting briefly when an overloaded connection
    /// (`>= H2_MAX_STREAMS_PER_CONN`) has parallel scale-out dials in flight
    /// so burst fan-outs distribute across new connections instead of pinning
    /// hundreds of requests behind Connection #0's `MAX_CONCURRENT_STREAMS`.
    #[cfg(test)]
    async fn pick_h2_balanced(
        &self,
        pool: &Arc<OriginPool>,
        host: &str,
        port: u16,
        proxy_intercept: Option<&Intercept>,
    ) -> Option<Arc<H2Conn>> {
        self.pick_h2_balanced_excluding(pool, host, port, proxy_intercept, &[])
            .await
    }

    async fn pick_h2_balanced_excluding(
        &self,
        pool: &Arc<OriginPool>,
        host: &str,
        port: u16,
        proxy_intercept: Option<&Intercept>,
        excluded: &[&Arc<H2Conn>],
    ) -> Option<Arc<H2Conn>> {
        let mut waited = false;
        loop {
            let (maybe_h2, should_scale) = if excluded.is_empty() {
                pool.pick_h2()
            } else {
                pool.pick_h2_excluding(excluded)
            };
            if maybe_h2.is_some() && should_scale {
                self.maybe_spawn_h2_scale_out(pool, host, port, proxy_intercept);
            }
            let h2 = maybe_h2?;
            if h2.in_flight.load(Ordering::Relaxed) < H2_MAX_STREAMS_PER_CONN || waited {
                return Some(h2);
            }
            // Only wait when new H2 connections are actively dialing and the
            // pool still has room to grow; never stall if dialing is idle.
            if pool.h2_dialing.load(Ordering::Acquire) == 0
                || pool.h2_conns.load().len() >= H2_MAX_CONNS_PER_ORIGIN
            {
                return Some(h2);
            }
            let notified = pool.h2_conn_ready.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if pool.h2_dialing.load(Ordering::Acquire) == 0
                || h2.in_flight.load(Ordering::Relaxed) < H2_MAX_STREAMS_PER_CONN
            {
                return Some(h2);
            }
            let wait_cap = self.connect_timeout.min(Duration::from_secs(2));
            let _ = tokio::time::timeout(wait_cap, notified).await;
            waited = true;
        }
    }

    /// Send one signed HTTP request using pre-bound `pool` and `proxy_intercept`.
    #[allow(clippy::too_many_arguments)]
    pub async fn send_on_pool(
        &self,
        pool: &Arc<OriginPool>,
        proxy_intercept: Option<&Intercept>,
        scheme: &'static str,
        uri_scheme: &Scheme,
        authority: &Authority,
        host: &str,
        port: u16,
        host_header_value: &HeaderValue,
        method: Method,
        path_and_query: &PathAndQuery,
        headers: &[(HeaderName, HeaderValue)],
        body: Bytes,
    ) -> Result<RawResponse, TransportError> {
        // Plain HTTP through an HTTP/HTTPS proxy uses absolute-form request target
        // and pools connections keyed by the proxy authority.
        if scheme == "http"
            && let Some(intercept) = proxy_intercept
        {
            let abs_uri = build_abs_uri(uri_scheme, authority, path_and_query)?;
            return self
                .send_via_http_proxy(intercept, method, abs_uri, host_header_value, headers, body)
                .await;
        }

        // Coarsely trigger background multi-VIP DNS reservoir refresh on active
        // hostname traffic so long-lived keep-alive/H2 pools keep discovering
        // rotating cloud VIPs. Zero work for IP literals and proxied origins.
        if !pool.is_ip_literal()
            && proxy_intercept.is_none()
            && (pool.req_seq.fetch_add(1, Ordering::Relaxed) & 0x7f) == 0
        {
            self.inner.dns.maybe_refresh_and_sync(host, pool);
        }

        let can_retry_post_send = is_idempotent(&method);
        let proto = pool.protocol.load(Ordering::Acquire);

        // 1. Unified HTTPS HTTP/2 path (hot pool + single-flight cold dial + bounded
        //    StaleRetry recovery). Skips H1 idle mutex completely on H2 origins; only
        //    falls through to H1 if ALPN negotiates `http/1.1` (`PROTO_H1_ONLY`).
        if scheme == "https" && proto != PROTO_H1_ONLY {
            match Box::pin(self.send_h2_with_recovery(
                pool,
                proxy_intercept,
                scheme,
                uri_scheme,
                authority,
                host,
                port,
                host_header_value,
                method.clone(),
                path_and_query,
                headers,
                body.clone(),
                None,
                H2_MAX_ATTEMPTS,
            ))
            .await?
            {
                H2Outcome::Response(resp) => return Ok(resp),
                H2Outcome::FallbackH1 => {}
            }
        }

        // 2. Fast path: existing HTTP/1.1 idle connection (pre-send dead sockets
        // retry for all methods; post-send stale EOF/RST retries only for idempotent).
        if let Some(h1) = pool.take_h1() {
            let target_uri = build_origin_uri(path_and_query)?;
            match send_on_h1(
                h1,
                &method,
                &target_uri,
                host_header_value,
                None,
                headers,
                body.clone(),
                Arc::clone(pool),
            )
            .await
            {
                Ok(resp) => return Ok(resp),
                Err((_err, retry_kind)) if retry_kind.allowed(can_retry_post_send) => {
                    return Box::pin(self.dial_and_send(
                        pool,
                        proxy_intercept,
                        scheme,
                        uri_scheme,
                        authority,
                        host,
                        port,
                        host_header_value,
                        method,
                        path_and_query,
                        headers,
                        body,
                    ))
                    .await;
                }
                Err((err, _)) => return Err(err),
            }
        }

        // 3. Establish a fresh connection (HTTP, H1-only HTTPS, or FallbackH1).
        Box::pin(self.dial_and_send(
            pool,
            proxy_intercept,
            scheme,
            uri_scheme,
            authority,
            host,
            port,
            host_header_value,
            method,
            path_and_query,
            headers,
            body,
        ))
        .await
    }

    /// Bounded HTTP/2 send + connection-recovery loop shared by hot pool sends,
    /// cold-start first-dial/waiter paths, and `dial_and_send`'s H2 branch.
    ///
    /// Guarantees:
    /// - At most `max_attempts` (`<= H2_MAX_ATTEMPTS = 3`) sends per request.
    /// - At most `H2_MAX_COLD_RECOVERIES` (`1`) post-failure `cold_dial_lock`
    ///   recovery passes per request, preventing dial loops on broken endpoints.
    /// - Every unavailable H2 connection is pruned immediately on error.
    #[allow(clippy::too_many_arguments)]
    async fn send_h2_with_recovery(
        &self,
        pool: &Arc<OriginPool>,
        proxy_intercept: Option<&Intercept>,
        scheme: &'static str,
        uri_scheme: &Scheme,
        authority: &Authority,
        host: &str,
        port: u16,
        host_header_value: &HeaderValue,
        method: Method,
        path_and_query: &PathAndQuery,
        headers: &[(HeaderName, HeaderValue)],
        body: Bytes,
        initial_conn: Option<Arc<H2Conn>>,
        max_attempts: usize,
    ) -> Result<H2Outcome, TransportError> {
        let abs_uri = build_abs_uri(uri_scheme, authority, path_and_query)?;
        let can_retry_post_send = is_idempotent(&method);
        let mut attempts = 0usize;
        let mut cold_recoveries = 0usize;
        let mut next_conn = initial_conn;
        let mut excluded: [Option<Arc<H2Conn>>; H2_MAX_ATTEMPTS - 1] = [None, None];
        let mut excluded_len = 0usize;
        let mut last_err: Option<TransportError> = None;

        while attempts < max_attempts {
            let h2 = if let Some(c) = next_conn.take() {
                c
            } else {
                let excluded_slice: &[&Arc<H2Conn>] = match (&excluded[0], &excluded[1]) {
                    (Some(a), Some(b)) => &[a, b],
                    (Some(a), None) => &[a],
                    _ => &[],
                };
                if let Some(c) = self
                    .pick_h2_balanced_excluding(pool, host, port, proxy_intercept, excluded_slice)
                    .await
                {
                    c
                } else {
                    if attempts > 0 && cold_recoveries >= H2_MAX_COLD_RECOVERIES {
                        break;
                    }
                    let mut cold_guard = Some(pool.cold_dial_lock.lock().await);
                    if attempts > 0 {
                        cold_recoveries += 1;
                    }
                    let p_after = pool.protocol.load(Ordering::Acquire);
                    if p_after == PROTO_H1_ONLY {
                        cold_guard.take();
                        return Ok(H2Outcome::FallbackH1);
                    }
                    let picked = if p_after == PROTO_H2 {
                        let (maybe_h2, should_scale) = pool.pick_h2_excluding(excluded_slice);
                        if let Some(h2) = maybe_h2 {
                            cold_guard.take();
                            if should_scale {
                                self.maybe_spawn_h2_scale_out(pool, host, port, proxy_intercept);
                            }
                            let h2 = if h2.in_flight.load(Ordering::Relaxed)
                                >= H2_MAX_STREAMS_PER_CONN
                            {
                                self.pick_h2_balanced_excluding(
                                    pool,
                                    host,
                                    port,
                                    proxy_intercept,
                                    excluded_slice,
                                )
                                .await
                                .unwrap_or(h2)
                            } else {
                                h2
                            };
                            Some(h2)
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    match picked {
                        Some(h2) => h2,
                        None => {
                            let vip_loads = pool.h2_vip_loads();
                            match Box::pin(self.connect_origin_for_pool(
                                scheme,
                                host,
                                port,
                                proxy_intercept,
                                pool,
                                &vip_loads,
                            ))
                            .await?
                            {
                                EstablishedConn::H2(h2) => {
                                    pool.add_h2(Arc::clone(&h2));
                                    cold_guard.take();
                                    h2
                                }
                                EstablishedConn::H1(h1) => {
                                    pool.protocol.store(PROTO_H1_ONLY, Ordering::Release);
                                    cold_guard.take();
                                    let target_uri = build_origin_uri(path_and_query)?;
                                    let resp = send_on_h1(
                                        h1,
                                        &method,
                                        &target_uri,
                                        host_header_value,
                                        None,
                                        headers,
                                        body,
                                        Arc::clone(pool),
                                    )
                                    .await
                                    .map_err(|(e, _)| e)?;
                                    return Ok(H2Outcome::Response(resp));
                                }
                            }
                        }
                    }
                }
            };

            if proxy_intercept.is_none() && pool.is_multi_vip() {
                self.maybe_spawn_h2_rotation(pool, &h2, host, port);
            }

            attempts += 1;
            match send_on_h2(&h2, pool, &method, &abs_uri, headers, body.clone()).await {
                Ok(resp) => return Ok(H2Outcome::Response(resp)),
                Err((err, retry_kind)) => {
                    if h2.is_unavailable() {
                        pool.prune_closed_h2();
                    }
                    let retryable = retry_kind.allowed(can_retry_post_send)
                        || (can_retry_post_send && h2.is_unavailable());
                    if !retryable || attempts >= max_attempts {
                        return Err(err);
                    }
                    log::debug!(
                        "H2 stream/conn reset ({err}); retrying (attempt {attempts}/{max_attempts})"
                    );
                    if excluded_len < excluded.len() {
                        excluded[excluded_len] = Some(h2);
                        excluded_len += 1;
                    }
                    last_err = Some(err);
                }
            }
        }

        Err(last_err.expect("send_h2_with_recovery attempts at least once"))
    }

    #[allow(clippy::too_many_arguments)]
    async fn dial_and_send(
        &self,
        pool: &Arc<OriginPool>,
        proxy_intercept: Option<&Intercept>,
        scheme: &'static str,
        uri_scheme: &Scheme,
        authority: &Authority,
        host: &str,
        port: u16,
        host_header_value: &HeaderValue,
        method: Method,
        path_and_query: &PathAndQuery,
        headers: &[(HeaderName, HeaderValue)],
        body: Bytes,
    ) -> Result<RawResponse, TransportError> {
        let vip_loads = pool.h2_vip_loads();
        match self
            .connect_origin_for_pool(scheme, host, port, proxy_intercept, pool, &vip_loads)
            .await?
        {
            EstablishedConn::H2(h2) => {
                pool.add_h2(Arc::clone(&h2));
                match Box::pin(self.send_h2_with_recovery(
                    pool,
                    proxy_intercept,
                    scheme,
                    uri_scheme,
                    authority,
                    host,
                    port,
                    host_header_value,
                    method.clone(),
                    path_and_query,
                    headers,
                    body.clone(),
                    Some(h2),
                    2,
                ))
                .await?
                {
                    H2Outcome::Response(resp) => Ok(resp),
                    H2Outcome::FallbackH1 => {
                        match self
                            .connect_origin_for_pool(scheme, host, port, proxy_intercept, pool, &[])
                            .await?
                        {
                            EstablishedConn::H1(h1) => {
                                let target_uri = build_origin_uri(path_and_query)?;
                                send_on_h1(
                                    h1,
                                    &method,
                                    &target_uri,
                                    host_header_value,
                                    None,
                                    headers,
                                    body,
                                    Arc::clone(pool),
                                )
                                .await
                                .map_err(|(e, _)| e)
                            }
                            EstablishedConn::H2(h2_again) => {
                                pool.add_h2(Arc::clone(&h2_again));
                                let abs_uri = build_abs_uri(uri_scheme, authority, path_and_query)?;
                                send_on_h2(&h2_again, pool, &method, &abs_uri, headers, body)
                                    .await
                                    .map_err(|(e, _)| e)
                            }
                        }
                    }
                }
            }
            EstablishedConn::H1(h1) => {
                if scheme == "https" {
                    pool.protocol.store(PROTO_H1_ONLY, Ordering::Release);
                }
                let target_uri = build_origin_uri(path_and_query)?;
                send_on_h1(
                    h1,
                    &method,
                    &target_uri,
                    host_header_value,
                    None,
                    headers,
                    body,
                    Arc::clone(pool),
                )
                .await
                .map_err(|(e, _)| e)
            }
        }
    }

    async fn send_via_http_proxy(
        &self,
        intercept: &Intercept,
        method: Method,
        abs_uri: Uri,
        host_header_value: &HeaderValue,
        headers: &[(HeaderName, HeaderValue)],
        body: Bytes,
    ) -> Result<RawResponse, TransportError> {
        let (proxy_scheme, proxy_host, proxy_port) = parse_proxy_target(intercept)?;
        let proxy_auth = intercept
            .basic_auth()
            .map(|a| (http::header::PROXY_AUTHORIZATION, a.clone()));
        let pool = self.origin_pool(proxy_scheme, proxy_host, proxy_port);
        let can_retry_post_send = is_idempotent(&method);

        if let Some(h1) = pool.take_h1() {
            match send_on_h1(
                h1,
                &method,
                &abs_uri,
                host_header_value,
                proxy_auth.as_ref(),
                headers,
                body.clone(),
                Arc::clone(&pool),
            )
            .await
            {
                Ok(resp) => return check_http_proxy_response(resp),
                Err((_err, retry_kind)) if retry_kind.allowed(can_retry_post_send) => {}
                Err((err, _)) => return Err(err),
            }
        }

        let deadline = tokio::time::Instant::now() + self.connect_timeout;
        let (stream, peer_ip) = self
            .connect_tcp(proxy_host, proxy_port, deadline, Some(&pool), &[])
            .await?;
        let h1 = if proxy_scheme == "https" {
            let tls = self
                .handshake_tls_with(self.tls_h1(), proxy_host, proxy_port, stream, deadline)
                .await?;
            handshake_h1(tls, Some(peer_ip), pool.rotation).await?
        } else {
            handshake_h1(stream, Some(peer_ip), pool.rotation).await?
        };
        let resp = send_on_h1(
            h1,
            &method,
            &abs_uri,
            host_header_value,
            proxy_auth.as_ref(),
            headers,
            body,
            Arc::clone(&pool),
        )
        .await
        .map_err(|(e, _)| e)?;
        check_http_proxy_response(resp)
    }

    async fn connect_origin_for_pool(
        &self,
        scheme: &'static str,
        host: &str,
        port: u16,
        proxy: Option<&Intercept>,
        pool: &OriginPool,
        vip_loads: &[(IpAddr, usize)],
    ) -> Result<EstablishedConn, TransportError> {
        let deadline = tokio::time::Instant::now() + self.connect_timeout;
        if scheme == "https"
            && let Some(intercept) = proxy
        {
            let (proxy_scheme, proxy_host, proxy_port) = parse_proxy_target(intercept)?;
            let (tcp, _) = self
                .connect_tcp(proxy_host, proxy_port, deadline, None, &[])
                .await?;
            if proxy_scheme == "https" {
                let mut proxy_tls = self
                    .handshake_tls_with(self.tls_h1(), proxy_host, proxy_port, tcp, deadline)
                    .await?;
                perform_http_connect(&mut proxy_tls, intercept, host, port, deadline).await?;
                let inner_tls = self.handshake_tls(host, port, proxy_tls, deadline).await?;
                return finish_https_alpn(inner_tls, None, pool.rotation).await;
            }
            let mut tcp = tcp;
            perform_http_connect(&mut tcp, intercept, host, port, deadline).await?;
            let tls_stream = self.handshake_tls(host, port, tcp, deadline).await?;
            return finish_https_alpn(tls_stream, None, pool.rotation).await;
        }

        let (tcp, peer_ip) = self
            .connect_tcp(host, port, deadline, Some(pool), vip_loads)
            .await?;
        if scheme == "http" {
            return Ok(EstablishedConn::H1(
                handshake_h1(tcp, Some(peer_ip), pool.rotation).await?,
            ));
        }

        let tls_stream = self.handshake_tls(host, port, tcp, deadline).await?;
        finish_https_alpn(tls_stream, Some(peer_ip), pool.rotation).await
    }

    async fn handshake_tls<S>(
        &self,
        host: &str,
        port: u16,
        stream: S,
        deadline: tokio::time::Instant,
    ) -> Result<tokio_rustls::client::TlsStream<S>, TransportError>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        self.handshake_tls_with(&self.inner.tls, host, port, stream, deadline)
            .await
    }

    async fn handshake_tls_with<S>(
        &self,
        connector: &TlsConnector,
        host: &str,
        port: u16,
        stream: S,
        deadline: tokio::time::Instant,
    ) -> Result<tokio_rustls::client::TlsStream<S>, TransportError>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let bare_host = strip_ipv6_brackets(host);
        let server_name = ServerName::try_from(bare_host.to_string())
            .map_err(|_| TransportError::TlsConfig(format!("invalid TLS server name '{host}'")))?;
        tokio::time::timeout_at(deadline, connector.connect(server_name, stream))
            .await
            .map_err(|_| {
                TransportError::ConnectTimeout(format!("TLS handshake to {host}:{port} timed out"))
            })?
            .map_err(|e| classify_tls_handshake_error(&e))
    }

    async fn connect_tcp(
        &self,
        host: &str,
        port: u16,
        deadline: tokio::time::Instant,
        sync_pool: Option<&OriginPool>,
        vip_loads: &[(IpAddr, usize)],
    ) -> Result<(TcpStream, IpAddr), TransportError> {
        const HAPPY_EYEBALLS_STAGGER: Duration = Duration::from_millis(250);

        let (addrs, healthy) =
            tokio::time::timeout_at(deadline, self.inner.dns.resolve_balanced(host, vip_loads))
                .await
                .map_err(|_| {
                    TransportError::ConnectTimeout(format!("DNS lookup for {host} timed out"))
                })?
                .map_err(TransportError::Connect)?;

        if let Some(pool) = sync_pool {
            pool.set_healthy_vips(healthy);
        }

        if addrs.is_empty() {
            return Err(TransportError::ConnectTimeout(format!(
                "DNS lookup for {host} returned no addresses"
            )));
        }

        let note_fail = |ip: IpAddr| {
            if let Some(rem) = self.inner.dns.note_failure(host, ip)
                && let Some(pool) = sync_pool
            {
                pool.set_healthy_vips(rem);
            }
        };

        // Fast path for single IP (common on loopback / custom endpoints).
        if addrs.len() == 1 {
            let ip = addrs[0];
            let sock = SocketAddr::new(ip, port);
            return match tokio::time::timeout_at(deadline, TcpStream::connect(sock)).await {
                Ok(Ok(stream)) => {
                    configure_tcp_socket(&stream);
                    Ok((stream, ip))
                }
                Ok(Err(e)) => {
                    note_fail(ip);
                    Err(TransportError::Connect(e))
                }
                Err(_) => {
                    note_fail(ip);
                    Err(TransportError::ConnectTimeout(format!(
                        "TCP connect to {host}:{port} ({ip}) timed out"
                    )))
                }
            };
        }

        // RFC 8305 Happy Eyeballs: stagger parallel TCP dials by 250 ms across
        // interleaved IPv4/IPv6 VIPs so a blackholed address fails over in
        // 250 ms instead of burning the full connect timeout sequentially.
        let mut iter = addrs.into_iter();
        let mut pending_ips: Vec<IpAddr> = Vec::new();
        let mut in_flight: futures_util::stream::FuturesUnordered<
            std::pin::Pin<
                Box<dyn std::future::Future<Output = (IpAddr, std::io::Result<TcpStream>)> + Send>,
            >,
        > = futures_util::stream::FuturesUnordered::new();

        let push_next = |iter: &mut std::vec::IntoIter<IpAddr>,
                         pending_ips: &mut Vec<IpAddr>,
                         in_flight: &mut futures_util::stream::FuturesUnordered<
            std::pin::Pin<
                Box<dyn std::future::Future<Output = (IpAddr, std::io::Result<TcpStream>)> + Send>,
            >,
        >| {
            if let Some(ip) = iter.next() {
                pending_ips.push(ip);
                let sock = SocketAddr::new(ip, port);
                in_flight.push(Box::pin(
                    async move { (ip, TcpStream::connect(sock).await) },
                ));
                true
            } else {
                false
            }
        };

        push_next(&mut iter, &mut pending_ips, &mut in_flight);
        let mut next_stagger = tokio::time::Instant::now() + HAPPY_EYEBALLS_STAGGER;
        let mut last_err: Option<TransportError> = None;
        let mut timed_out = false;

        while !in_flight.is_empty() {
            let has_more = iter.len() > 0;
            let wait_until = if has_more {
                next_stagger.min(deadline)
            } else {
                deadline
            };
            match tokio::time::timeout_at(wait_until, futures_util::StreamExt::next(&mut in_flight))
                .await
            {
                Ok(Some((win_ip, Ok(stream)))) => {
                    configure_tcp_socket(&stream);
                    // Quarantine any earlier VIPs that were still hanging past stagger
                    // so subsequent dials skip blackholed VIPs immediately.
                    if let Some(win_pos) = pending_ips.iter().position(|&p| p == win_ip) {
                        for &slow_ip in &pending_ips[..win_pos] {
                            note_fail(slow_ip);
                        }
                    }
                    return Ok((stream, win_ip));
                }
                Ok(Some((ip, Err(e)))) => {
                    pending_ips.retain(|&p| p != ip);
                    note_fail(ip);
                    last_err = Some(TransportError::Connect(e));
                    // Immediate failover on fast refusal/RST without waiting for stagger.
                    if push_next(&mut iter, &mut pending_ips, &mut in_flight) {
                        next_stagger = tokio::time::Instant::now() + HAPPY_EYEBALLS_STAGGER;
                    }
                }
                Ok(None) => break,
                Err(_) => {
                    if tokio::time::Instant::now() >= deadline {
                        timed_out = true;
                        for hung_ip in pending_ips.drain(..) {
                            note_fail(hung_ip);
                        }
                        break;
                    }
                    if push_next(&mut iter, &mut pending_ips, &mut in_flight) {
                        next_stagger = tokio::time::Instant::now() + HAPPY_EYEBALLS_STAGGER;
                    }
                }
            }
        }
        if timed_out {
            return Err(TransportError::ConnectTimeout(format!(
                "TCP connect to {host}:{port} timed out"
            )));
        }
        Err(last_err.unwrap_or_else(|| {
            TransportError::ConnectTimeout(format!("TCP connect to {host}:{port} timed out"))
        }))
    }
}

/// Enable `TCP_NODELAY` and OS TCP keep-alive (30 s idle, 10 s interval) so
/// silent NAT / load-balancer idle drops are detected promptly.
fn configure_tcp_socket(stream: &TcpStream) {
    let _ = stream.set_nodelay(true);
    let sock_ref = socket2::SockRef::from(stream);
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(Duration::from_secs(30))
        .with_interval(Duration::from_secs(10));
    let _ = sock_ref.set_tcp_keepalive(&keepalive);
}

async fn finish_https_alpn<S>(
    tls_stream: tokio_rustls::client::TlsStream<S>,
    peer_ip: Option<IpAddr>,
    policy: RotationPolicy,
) -> Result<EstablishedConn, TransportError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let negotiated_h2 = tls_stream.get_ref().1.alpn_protocol() == Some(b"h2");
    if negotiated_h2 {
        Ok(EstablishedConn::H2(
            handshake_h2(tls_stream, peer_ip, policy).await?,
        ))
    } else {
        Ok(EstablishedConn::H1(
            handshake_h1(tls_stream, peer_ip, policy).await?,
        ))
    }
}

async fn handshake_h1<S>(
    stream: S,
    peer_ip: Option<IpAddr>,
    policy: RotationPolicy,
) -> Result<H1Conn, TransportError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut builder = http1::Builder::new();
    builder.max_buf_size(H1_MAX_BUF_SIZE);
    let (sender, conn) = builder
        .handshake(TokioIo::new(stream))
        .await
        .map_err(|e| TransportError::Http(format!("HTTP/1.1 handshake failed: {e}")))?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let now = Instant::now();
    Ok(H1Conn {
        sender,
        last_used: now,
        created_at: now,
        requests_served: 0,
        max_age: jitter_duration(policy.h1_age_min, policy.h1_age_max),
        max_requests: jitter_u64(policy.h1_reqs_min as u64, policy.h1_reqs_max as u64) as u32,
        peer_ip,
    })
}

async fn handshake_h2<S>(
    stream: S,
    peer_ip: Option<IpAddr>,
    policy: RotationPolicy,
) -> Result<Arc<H2Conn>, TransportError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut builder = http2::Builder::new(TokioExecutor::new());
    // Note: do NOT call `.adaptive_window(true)` here — in hyper 1.x that
    // overwrites both initial window sizes back down to 65,535 bytes!
    // `.timer(TokioTimer::new())` is REQUIRED whenever `keep_alive_interval`
    // is configured; without it, hyper panics with "You must supply a timer."
    builder
        .timer(TokioTimer::new())
        .initial_stream_window_size(H2_INITIAL_STREAM_WINDOW)
        .initial_connection_window_size(H2_INITIAL_CONN_WINDOW)
        .max_frame_size(Some(H2_MAX_FRAME_SIZE))
        .max_send_buf_size(2 * 1024 * 1024)
        .keep_alive_interval(Some(H2_KEEPALIVE_INTERVAL))
        .keep_alive_while_idle(true);
    let (sender, conn) = builder
        .handshake(TokioIo::new(stream))
        .await
        .map_err(|e| TransportError::Http(format!("HTTP/2 handshake failed: {e}")))?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(Arc::new(H2Conn {
        sender,
        in_flight: AtomicUsize::new(0),
        draining: AtomicBool::new(false),
        retiring: AtomicBool::new(false),
        created_at: Instant::now(),
        requests_served: AtomicU64::new(0),
        max_age: jitter_duration(policy.h2_age_min, policy.h2_age_max),
        max_requests: jitter_u64(policy.h2_reqs_min, policy.h2_reqs_max),
        peer_ip,
    }))
}

fn build_origin_uri(path_and_query: &PathAndQuery) -> Result<Uri, TransportError> {
    let mut parts = UriParts::default();
    parts.path_and_query = Some(path_and_query.clone());
    Uri::from_parts(parts)
        .map_err(|e| TransportError::Http(format!("invalid origin URI '{path_and_query}': {e}")))
}

#[inline]
fn build_abs_uri(
    scheme: &Scheme,
    authority: &Authority,
    path_and_query: &PathAndQuery,
) -> Result<Uri, TransportError> {
    let mut parts = UriParts::default();
    parts.scheme = Some(scheme.clone());
    parts.authority = Some(authority.clone());
    parts.path_and_query = Some(path_and_query.clone());
    Uri::from_parts(parts).map_err(|e| {
        TransportError::Http(format!(
            "invalid URI '{scheme}://{authority}{path_and_query}': {e}"
        ))
    })
}

fn build_http_request(
    method: &Method,
    uri: &Uri,
    host_header_for_h1: Option<&HeaderValue>,
    extra_header: Option<&(HeaderName, HeaderValue)>,
    headers: &[(HeaderName, HeaderValue)],
    body: Bytes,
) -> Result<Request<Full<Bytes>>, TransportError> {
    let is_h2 = host_header_for_h1.is_none();
    let needs_cl = !body.is_empty() || matches!(*method, Method::PUT | Method::POST);
    let body_len = body.len();
    let mut req = Request::builder()
        .method(method.clone())
        .uri(uri.clone())
        .body(Full::new(body))
        .map_err(|e| TransportError::Http(format!("failed to build HTTP request: {e}")))?;
    let map = req.headers_mut();
    map.reserve(
        headers.len()
            + usize::from(!is_h2)
            + usize::from(extra_header.is_some())
            + usize::from(needs_cl),
    );
    if let Some(host) = host_header_for_h1 {
        map.insert(http::header::HOST, host.clone());
    }
    let mut has_cl = false;
    for (name, value) in headers {
        if *name == http::header::HOST {
            if is_h2 {
                continue;
            }
            map.insert(name.clone(), value.clone());
            continue;
        }
        if *name == http::header::CONTENT_LENGTH {
            has_cl = true;
            map.insert(name.clone(), value.clone());
            continue;
        }
        map.append(name.clone(), value.clone());
    }
    if let Some((name, value)) = extra_header {
        if *name == http::header::CONTENT_LENGTH {
            has_cl = true;
        }
        map.insert(name.clone(), value.clone());
    }
    // Always send `Content-Length: 0` on empty PUT/POST requests (e.g.
    // `CreateMultipartUpload` and 0-byte `PutObject`): hyper's H1 client omits
    // `Content-Length` when `Full::new(Bytes::new()).is_end_stream() == true`,
    // which AWS S3, Ceph RGW, and nginx reject with HTTP 411 Length Required.
    if needs_cl && !has_cl {
        map.insert(http::header::CONTENT_LENGTH, HeaderValue::from(body_len));
    }
    Ok(req)
}

#[inline]
fn should_keep_h1_alive(version: http::Version, headers: &HeaderMap) -> bool {
    let mut saw_keep_alive = false;
    for val in headers.get_all(http::header::CONNECTION) {
        if let Ok(s) = val.to_str() {
            for token in s.split(',').map(str::trim) {
                if token.eq_ignore_ascii_case("close") {
                    return false;
                }
                if token.eq_ignore_ascii_case("keep-alive") {
                    saw_keep_alive = true;
                }
            }
        }
    }
    version != http::Version::HTTP_10 || saw_keep_alive
}

fn classify_tls_handshake_error(e: &std::io::Error) -> TransportError {
    use rustls::AlertDescription as Alert;
    let is_permanent = e
        .get_ref()
        .and_then(|src| src.downcast_ref::<rustls::Error>())
        .is_some_and(|re| match re {
            rustls::Error::InvalidCertificate(_)
            | rustls::Error::InvalidCertRevocationList(_)
            | rustls::Error::NoCertificatesPresented
            | rustls::Error::UnsupportedNameType
            | rustls::Error::InvalidMessage(_)
            | rustls::Error::InappropriateMessage { .. }
            | rustls::Error::InappropriateHandshakeMessage { .. }
            | rustls::Error::PeerIncompatible(_) => true,
            rustls::Error::AlertReceived(alert) => matches!(
                alert,
                Alert::BadCertificate
                    | Alert::UnsupportedCertificate
                    | Alert::CertificateRevoked
                    | Alert::CertificateExpired
                    | Alert::CertificateUnknown
                    | Alert::UnknownCA
                    | Alert::HandshakeFailure
                    | Alert::ProtocolVersion
                    | Alert::UnrecognisedName
                    | Alert::AccessDenied
                    | Alert::InsufficientSecurity
                    | Alert::CertificateRequired
            ),
            _ => false,
        });
    if is_permanent {
        TransportError::TlsConfig(e.to_string())
    } else {
        TransportError::Tls(e.to_string())
    }
}

async fn send_on_h2(
    h2: &Arc<H2Conn>,
    pool: &Arc<OriginPool>,
    method: &Method,
    abs_uri: &Uri,
    headers: &[(HeaderName, HeaderValue)],
    body: Bytes,
) -> Result<RawResponse, (TransportError, StaleRetry)> {
    // Increment BEFORE sending; RAII guard decrements ONLY on response body EOF/drop.
    h2.in_flight.fetch_add(1, Ordering::AcqRel);
    let guard = H2InFlightGuard {
        conn: Arc::clone(h2),
        pool: Arc::clone(pool),
    };

    let mut sender = h2.sender.clone();
    if let Err(e) = sender.ready().await {
        h2.mark_draining();
        return Err((
            TransportError::Http(format_hyper_error(&e)),
            StaleRetry::PreSend,
        ));
    }

    let req = build_http_request(method, abs_uri, None, None, headers, body)
        .map_err(|e| (e, StaleRetry::None))?;
    let resp = sender.try_send_request(req).await.map_err(|try_err| {
        let unsent = try_err.message().is_some();
        let e = try_err.into_error();
        let msg = format_hyper_error(&e);
        // Typed error inspection: `hyper` unwraps I/O errors directly into
        // `std::io::Error` in `source()`, and keeps protocol errors as `h2::Error`.
        let h2_err = e.source().and_then(|s| s.downcast_ref::<h2::Error>());
        let is_io = e
            .source()
            .and_then(|s| s.downcast_ref::<std::io::Error>())
            .is_some()
            || h2_err.is_some_and(h2::Error::is_io);
        let is_goaway = h2_err.is_some_and(h2::Error::is_go_away);
        let is_reset = h2_err.is_some_and(h2::Error::is_reset);
        let is_refused_stream =
            is_reset && h2_err.and_then(h2::Error::reason) == Some(h2::Reason::REFUSED_STREAM);
        if e.is_closed() || is_goaway || is_io {
            h2.mark_draining();
        }
        // RFC 9113 §8.7 guarantees REFUSED_STREAM means zero application
        // processing occurred on the server; `TrySendError::message().is_some()`
        // guarantees hyper returned the request without transmitting it. Both
        // are safe PreSend retries even for non-idempotent POST requests.
        let retry = if unsent || is_refused_stream {
            StaleRetry::PreSend
        } else if e.is_closed() || e.is_canceled() || is_goaway || is_reset || is_io {
            StaleRetry::PostSend
        } else {
            StaleRetry::None
        };
        (TransportError::Http(msg), retry)
    })?;
    let (parts, incoming) = resp.into_parts();
    h2.requests_served.fetch_add(1, Ordering::Relaxed);
    Ok(RawResponse {
        status: parts.status,
        headers: parts.headers,
        body: PooledBody {
            inner: incoming,
            state: PooledBodyState::H2 { _guard: guard },
        },
    })
}

#[allow(clippy::too_many_arguments)]
async fn send_on_h1(
    mut h1: H1Conn,
    method: &Method,
    uri: &Uri,
    host_header_value: &HeaderValue,
    extra_header: Option<&(HeaderName, HeaderValue)>,
    headers: &[(HeaderName, HeaderValue)],
    body: Bytes,
    pool: Arc<OriginPool>,
) -> Result<RawResponse, (TransportError, StaleRetry)> {
    if let Err(e) = h1.sender.ready().await {
        return Err((
            TransportError::Http(format_hyper_error(&e)),
            StaleRetry::PreSend,
        ));
    }
    let req = build_http_request(
        method,
        uri,
        Some(host_header_value),
        extra_header,
        headers,
        body,
    )
    .map_err(|e| (e, StaleRetry::None))?;
    match h1.sender.try_send_request(req).await {
        Ok(resp) => {
            h1.requests_served = h1.requests_served.saturating_add(1);
            let (parts, incoming) = resp.into_parts();
            let keep_alive = should_keep_h1_alive(parts.version, &parts.headers);
            let mut body = PooledBody {
                inner: incoming,
                state: PooledBodyState::H1 {
                    conn: keep_alive.then_some(h1),
                    pool,
                },
            };
            if body.inner.is_end_stream() {
                body.return_h1_if_clean();
            }
            Ok(RawResponse {
                status: parts.status,
                headers: parts.headers,
                body,
            })
        }
        Err(try_err) => {
            let unsent = try_err.message().is_some();
            let e = try_err.into_error();
            let is_io = e
                .source()
                .and_then(|s| s.downcast_ref::<std::io::Error>())
                .is_some();
            let retry = if unsent {
                StaleRetry::PreSend
            } else if e.is_incomplete_message() || e.is_closed() || e.is_canceled() || is_io {
                StaleRetry::PostSend
            } else {
                StaleRetry::None
            };
            Err((TransportError::Http(format_hyper_error(&e)), retry))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn strip_ipv6_brackets_normalizes_proxy_literal_for_rustls() {
        assert_eq!(strip_ipv6_brackets("[::1]"), "::1");
        assert_eq!(strip_ipv6_brackets("::1"), "::1");
        assert_eq!(
            strip_ipv6_brackets("proxy.example.com"),
            "proxy.example.com"
        );
        assert!(ServerName::try_from(strip_ipv6_brackets("[::1]").to_string()).is_ok());
    }

    #[test]
    fn dns_note_failure_preserves_shared_refreshing_flag() {
        let dns = DnsCache::new(Duration::from_secs(30));
        let ip1: IpAddr = "10.0.0.1".parse().unwrap();
        let ip2: IpAddr = "10.0.0.2".parse().unwrap();
        dns.store("example.test".into(), vec![ip1, ip2]);
        let before = Arc::clone(dns.entries.load().get("example.test").unwrap());
        before.refreshing.store(true, Ordering::Release);
        dns.note_failure("example.test", ip1);
        let after = Arc::clone(dns.entries.load().get("example.test").unwrap());
        assert_eq!(select_ips(&after, Instant::now()), vec![ip2, ip1]);
        before.refreshing.store(false, Ordering::Release);
        assert!(!after.refreshing.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn handshake_h2_with_keepalive_timer_completes_request_without_panicking() {
        let (client_io, mut server_io) = tokio::io::duplex(64 * 1024);

        let server = tokio::spawn(async move {
            let mut preface = [0u8; 24];
            server_io.read_exact(&mut preface).await.unwrap();
            assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");

            server_io
                .write_all(&[0, 0, 0, 0x04, 0x00, 0, 0, 0, 0])
                .await
                .unwrap();
            server_io.flush().await.unwrap();

            let mut hdr = [0u8; 9];
            loop {
                server_io.read_exact(&mut hdr).await.unwrap();
                let len = ((hdr[0] as usize) << 16) | ((hdr[1] as usize) << 8) | (hdr[2] as usize);
                let frame_type = hdr[3];
                let flags = hdr[4];
                let mut payload = vec![0u8; len];
                if len > 0 {
                    server_io.read_exact(&mut payload).await.unwrap();
                }
                if frame_type == 0x04 && (flags & 0x01) == 0 {
                    server_io
                        .write_all(&[0, 0, 0, 0x04, 0x01, 0, 0, 0, 0])
                        .await
                        .unwrap();
                    server_io.flush().await.unwrap();
                } else if frame_type == 0x01 {
                    server_io
                        .write_all(&[
                            0, 0, 1, 0x01, 0x04, 0, 0, 0, 1, 0x88, 0, 0, 2, 0x00, 0x01, 0, 0, 0, 1,
                            b'o', b'k',
                        ])
                        .await
                        .unwrap();
                    server_io.flush().await.unwrap();
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        });

        let pool = Arc::new(OriginPool::new());
        let h2 = handshake_h2(client_io, None, RotationPolicy::default())
            .await
            .expect("HTTP/2 handshake with TokioTimer must succeed");
        let uri: Uri = "https://example.test/ping".parse().unwrap();
        let resp = send_on_h2(&h2, &pool, &Method::GET, &uri, &[], Bytes::new())
            .await
            .expect("HTTP/2 GET must succeed");
        assert_eq!(resp.status, StatusCode::OK);
        let bytes = resp.body.collect().await.unwrap().to_bytes();
        assert_eq!(&bytes[..], b"ok");
        assert_eq!(h2.in_flight.load(Ordering::Acquire), 0);
        server.await.unwrap();
    }

    #[test]
    fn aws_link_local_metadata_ips_bypass_proxy() {
        assert!(is_aws_link_local_host("169.254.169.254"));
        assert!(is_aws_link_local_host("169.254.170.2"));
        assert!(is_aws_link_local_host("169.254.170.23"));
        assert!(is_aws_link_local_host("fd00:ec2::254"));
        assert!(!is_aws_link_local_host("s3.us-east-1.amazonaws.com"));
        assert!(!is_aws_link_local_host("127.0.0.1"));
        assert!(!is_aws_link_local_host("::1"));
    }

    #[tokio::test]
    async fn send_on_h2_detects_refused_stream_as_pre_send_and_goaway_as_draining_post_send() {
        let (client_io, mut server_io) = tokio::io::duplex(16 * 1024);
        let server = tokio::spawn(async move {
            let mut preface = [0u8; 24];
            server_io.read_exact(&mut preface).await.unwrap();
            server_io
                .write_all(&[0, 0, 0, 0x04, 0, 0, 0, 0, 0])
                .await
                .unwrap();
            server_io.flush().await.unwrap();
            let mut hdr = [0u8; 9];
            loop {
                server_io.read_exact(&mut hdr).await.unwrap();
                let len = ((hdr[0] as usize) << 16) | ((hdr[1] as usize) << 8) | (hdr[2] as usize);
                if len > 0 {
                    let mut payload = vec![0u8; len];
                    server_io.read_exact(&mut payload).await.unwrap();
                }
                if hdr[3] == 0x04 && (hdr[4] & 0x01) == 0 {
                    server_io
                        .write_all(&[0, 0, 0, 0x04, 0x01, 0, 0, 0, 0])
                        .await
                        .unwrap();
                    server_io.flush().await.unwrap();
                } else if hdr[3] == 0x01 {
                    // RST_STREAM (0x03) on stream 1 with REFUSED_STREAM (7).
                    server_io
                        .write_all(&[0, 0, 4, 0x03, 0, 0, 0, 0, 1, 0, 0, 0, 7])
                        .await
                        .unwrap();
                    server_io.flush().await.unwrap();
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        });
        let pool = Arc::new(OriginPool::new());
        let h2 = handshake_h2(client_io, None, RotationPolicy::default())
            .await
            .unwrap();
        let uri: Uri = "https://example.test/refused".parse().unwrap();
        let (err, retry) = send_on_h2(&h2, &pool, &Method::POST, &uri, &[], Bytes::new())
            .await
            .err()
            .expect("REFUSED_STREAM must error");
        assert_eq!(
            retry,
            StaleRetry::PreSend,
            "REFUSED_STREAM must be PreSend even for POST; err={err}"
        );
        assert!(
            err.to_string().contains("refused stream"),
            "error message should preserve underlying h2 reason: {err}"
        );
        server.await.unwrap();

        let (client_io2, mut server_io2) = tokio::io::duplex(16 * 1024);
        let server2 = tokio::spawn(async move {
            let mut preface = [0u8; 24];
            server_io2.read_exact(&mut preface).await.unwrap();
            server_io2
                .write_all(&[0, 0, 0, 0x04, 0, 0, 0, 0, 0])
                .await
                .unwrap();
            server_io2.flush().await.unwrap();
            let mut hdr = [0u8; 9];
            loop {
                server_io2.read_exact(&mut hdr).await.unwrap();
                let len = ((hdr[0] as usize) << 16) | ((hdr[1] as usize) << 8) | (hdr[2] as usize);
                if len > 0 {
                    let mut payload = vec![0u8; len];
                    server_io2.read_exact(&mut payload).await.unwrap();
                }
                if hdr[3] == 0x04 && (hdr[4] & 0x01) == 0 {
                    server_io2
                        .write_all(&[0, 0, 0, 0x04, 0x01, 0, 0, 0, 0])
                        .await
                        .unwrap();
                    server_io2.flush().await.unwrap();
                } else if hdr[3] == 0x01 {
                    // GOAWAY (0x07), stream 0, last_stream_id=0, NO_ERROR(0).
                    server_io2
                        .write_all(&[0, 0, 8, 0x07, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0])
                        .await
                        .unwrap();
                    server_io2.flush().await.unwrap();
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        });
        let h2_goaway = handshake_h2(client_io2, None, RotationPolicy::default())
            .await
            .unwrap();
        let (_err2, retry2) = send_on_h2(&h2_goaway, &pool, &Method::GET, &uri, &[], Bytes::new())
            .await
            .err()
            .expect("GOAWAY must fail stream 1");
        assert!(
            h2_goaway.is_unavailable(),
            "GOAWAY must mark H2 connection draining/unavailable"
        );
        assert_ne!(
            retry2,
            StaleRetry::None,
            "GOAWAY must allow retry on healthy/fresh connection"
        );
        server2.await.unwrap();
    }

    #[tokio::test]
    async fn dns_cold_flights_cleans_up_after_contended_lookup() {
        let dns = Arc::new(DnsCache::new(Duration::from_secs(30)));
        let (r1, r2) = tokio::join!(dns.resolve("localhost"), dns.resolve("localhost"));
        assert!(r1.is_ok());
        assert!(r2.is_ok());
        assert!(
            dns.cold_flights.lock().unwrap().is_empty(),
            "cold_flights must be empty after contended cold lookup"
        );
    }

    #[test]
    fn build_http_request_sets_content_length_zero_for_empty_post_and_put() {
        let uri: Uri = "http://s3.example.com/bucket/key?uploads=".parse().unwrap();
        let host = HeaderValue::from_static("s3.example.com");
        for method in [Method::POST, Method::PUT] {
            let req =
                build_http_request(&method, &uri, Some(&host), None, &[], Bytes::new()).unwrap();
            assert_eq!(
                req.headers()
                    .get(http::header::CONTENT_LENGTH)
                    .and_then(|v| v.to_str().ok()),
                Some("0"),
                "{method} with empty body must include Content-Length: 0"
            );
        }
        for method in [Method::GET, Method::HEAD, Method::DELETE] {
            let req =
                build_http_request(&method, &uri, Some(&host), None, &[], Bytes::new()).unwrap();
            assert!(
                req.headers().get(http::header::CONTENT_LENGTH).is_none(),
                "{method} with empty body should not add Content-Length"
            );
        }
    }

    #[test]
    fn no_proxy_matches_wildcard_and_ipv6_literals() {
        let v6_9000: Uri = "http://[::1]:9000/bucket".parse().unwrap();
        let v6_80: Uri = "http://[::1]/bucket".parse().unwrap();
        assert!(no_proxy_matches("*", &v6_9000));
        assert!(no_proxy_matches("[::1]", &v6_9000));
        assert!(no_proxy_matches("[::1]:9000", &v6_9000));
        assert!(!no_proxy_matches("[::1]:9001", &v6_9000));
        assert!(!no_proxy_matches("[::1]:notaport", &v6_9000));
        assert!(!no_proxy_matches("127.0.0.1:notaport", &v6_9000));
        assert!(no_proxy_matches("0:0:0:0:0:0:0:1", &v6_80));
        assert!(!no_proxy_matches("127.0.0.1", &v6_9000));
    }

    #[test]
    fn should_keep_h1_alive_respects_connection_close_and_http10() {
        let mut h = HeaderMap::new();
        assert!(should_keep_h1_alive(http::Version::HTTP_11, &h));
        assert!(!should_keep_h1_alive(http::Version::HTTP_10, &h));

        h.insert(
            http::header::CONNECTION,
            HeaderValue::from_static("Upgrade, Close"),
        );
        assert!(!should_keep_h1_alive(http::Version::HTTP_11, &h));

        h.insert(
            http::header::CONNECTION,
            HeaderValue::from_static("keep-alive"),
        );
        assert!(should_keep_h1_alive(http::Version::HTTP_10, &h));
    }

    #[tokio::test]
    async fn pick_h2_balanced_prefers_least_loaded_skips_closed_and_excluded() {
        let pool = Arc::new(OriginPool::new());
        // Empty pool returns None and does not request scale.
        let (picked, scale) = pool.pick_h2_excluding(&[]);
        assert!(picked.is_none());
        assert!(!scale);

        // Build 3 live loopback H2 connections via duplex streams.
        let mut servers = Vec::new();
        let mut conns = Vec::new();
        for _ in 0..3 {
            let (client_io, mut server_io) = tokio::io::duplex(16 * 1024);
            servers.push(tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let mut preface = [0u8; 24];
                if server_io.read_exact(&mut preface).await.is_err() {
                    return;
                }
                let _ = server_io.write_all(&[0, 0, 0, 0x04, 0, 0, 0, 0, 0]).await;
                let _ = server_io.flush().await;
                let mut buf = [0u8; 256];
                while let Ok(n) = server_io.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                }
            }));
            let c = handshake_h2(client_io, None, RotationPolicy::default())
                .await
                .unwrap();
            pool.add_h2(Arc::clone(&c));
            conns.push(c);
        }

        // Load conn 0 heavily (above H2_MAX_STREAMS_PER_CONN), conn 1 lightly, mark conn 2 draining.
        conns[0]
            .in_flight
            .store(H2_MAX_STREAMS_PER_CONN + 5, Ordering::Relaxed);
        conns[1].in_flight.store(1, Ordering::Relaxed);
        conns[2].mark_draining();

        // Excluding conn 0 must select live conn 1 and prune closed conn 2.
        let (picked, scale) = pool.pick_h2_excluding(&[&conns[0]]);
        let picked = picked.expect("must pick live non-excluded connection");
        assert!(Arc::ptr_eq(&picked, &conns[1]));
        assert!(!scale, "load=1 must not request scaling");

        // When only heavily loaded conn 0 remains live (conn 1 excluded), scale is requested.
        let (picked, scale) = pool.pick_h2_excluding(&[&conns[1]]);
        let picked = picked.expect("must pick live conn 0");
        assert!(Arc::ptr_eq(&picked, &conns[0]));
        assert!(
            scale,
            "load >= H2_TARGET_STREAMS_PER_CONN must request scaling"
        );

        // Exercise S3Transport::pick_h2_balanced: when all live connections are
        // saturated (`>= H2_MAX_STREAMS_PER_CONN`) and `h2_dialing > 0`, it waits
        // on `h2_conn_ready` and picks a freshly added idle connection.
        conns[1]
            .in_flight
            .store(H2_MAX_STREAMS_PER_CONN + 2, Ordering::Relaxed);
        // Saturate `h2_dialing` so `maybe_spawn_h2_scale_out` does not launch a
        // real TCP dial to `127.0.0.1:443` whose fast ECONNREFUSED would wake
        // `h2_conn_ready` before the simulated `fresh_conn` arrives.
        pool.h2_dialing
            .store(H2_MAX_PARALLEL_DIALS, Ordering::Release);
        let transport = S3Transport::new(Duration::from_secs(2));
        let (fresh_io, mut fresh_srv) = tokio::io::duplex(16 * 1024);
        servers.push(tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut preface = [0u8; 24];
            if fresh_srv.read_exact(&mut preface).await.is_err() {
                return;
            }
            let _ = fresh_srv.write_all(&[0, 0, 0, 0x04, 0, 0, 0, 0, 0]).await;
            let _ = fresh_srv.flush().await;
            let mut buf = [0u8; 256];
            while let Ok(n) = fresh_srv.read(&mut buf).await {
                if n == 0 {
                    break;
                }
            }
        }));
        let fresh_conn = handshake_h2(fresh_io, None, RotationPolicy::default())
            .await
            .unwrap();
        let pool_bg = Arc::clone(&pool);
        let fresh_bg = Arc::clone(&fresh_conn);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            pool_bg.add_h2(fresh_bg);
            pool_bg.h2_dialing.store(0, Ordering::Release);
        });
        let balanced = transport
            .pick_h2_balanced(&pool, "127.0.0.1", 443, None)
            .await
            .expect("pick_h2_balanced must return a connection");
        assert!(
            Arc::ptr_eq(&balanced, &fresh_conn),
            "pick_h2_balanced should switch to newly added idle H2 connection"
        );

        // Excluding all remaining live conns returns None.
        conns[1].mark_draining();
        fresh_conn.mark_draining();
        let (picked, _) = pool.pick_h2_excluding(&[&conns[0]]);
        assert!(picked.is_none());

        drop(balanced);
        drop(pool);
        drop(conns);
        drop(fresh_conn);
        for s in servers {
            let _ = s.await;
        }
    }

    #[test]
    fn classify_tls_handshake_error_separates_config_from_transient_io() {
        let cert_err = std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            rustls::Error::InvalidCertificate(rustls::CertificateError::UnknownIssuer),
        );
        assert!(matches!(
            classify_tls_handshake_error(&cert_err),
            TransportError::TlsConfig(_)
        ));

        let alert_err = std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            rustls::Error::AlertReceived(rustls::AlertDescription::HandshakeFailure),
        );
        assert!(matches!(
            classify_tls_handshake_error(&alert_err),
            TransportError::TlsConfig(_)
        ));

        let incompat_err = std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            rustls::Error::PeerIncompatible(rustls::PeerIncompatible::Tls12NotOffered),
        );
        assert!(matches!(
            classify_tls_handshake_error(&incompat_err),
            TransportError::TlsConfig(_)
        ));

        let eof_err = std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "eof");
        assert!(matches!(
            classify_tls_handshake_error(&eof_err),
            TransportError::Tls(_)
        ));
    }

    #[test]
    fn aws_link_local_includes_eks_pod_identity_ipv6() {
        assert!(is_aws_link_local_host("169.254.169.254"));
        assert!(is_aws_link_local_host("169.254.170.23"));
        assert!(is_aws_link_local_host("fd00:ec2::254"));
        assert!(is_aws_link_local_host("[fd00:ec2::254]"));
        assert!(is_aws_link_local_host("fd00:ec2::23"));
        assert!(is_aws_link_local_host("[fd00:ec2::23]"));
        assert!(!is_aws_link_local_host("fd00:ec2::99"));
        assert!(!is_aws_link_local_host("s3.amazonaws.com"));
    }

    #[test]
    fn no_proxy_matches_uppercase_https_and_domain_suffix_with_port() {
        let np = ".example.com:8443,corp.local:9000,10.0.0.1:8080";
        let u = |s: &str| s.parse::<Uri>().unwrap();
        assert!(no_proxy_matches(
            np,
            &u("HTTPS://s3.example.com:8443/bucket")
        ));
        assert!(no_proxy_matches(np, &u("https://example.com:8443/bucket")));
        assert!(!no_proxy_matches(np, &u("HTTPS://s3.example.com/bucket")));
        assert!(no_proxy_matches(
            np,
            &u("http://sub.corp.local:9000/bucket")
        ));
        assert!(!no_proxy_matches(
            np,
            &u("http://notcorp.local:9000/bucket")
        ));
        assert!(no_proxy_matches(np, &u("http://10.0.0.1:8080/bucket")));
        assert!(!no_proxy_matches(np, &u("http://10.0.0.1:8081/bucket")));
        assert!(!no_proxy_matches(np, &u("http://110.0.0.1:8080/bucket")));
    }

    /// Oracle 3 (part 2 — proxy exemption & routing consistency): verifies that
    /// `S3Transport::proxy_for_origin` / `send_uri` and `proxy_display_for_url`
    /// (`s3tl check`) produce 100% identical proxy decisions across randomized
    /// schemes, hosts (including AWS link-local IPv4/IPv6), ports, paths, and
    /// `HTTP_PROXY`/`HTTPS_PROXY`/`NO_PROXY` combinations.
    #[test]
    fn oracle3_proxy_exemption_and_routing_consistency() {
        fn splitmix64(state: &mut u64) -> u64 {
            *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = *state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }
        let rounds = std::env::var("S3TL_ORACLE_SEEDS")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|&n| n > 0)
            .unwrap_or(400);

        let configs: &[(&str, &str, &str)] = &[
            ("http://proxy.corp:8080", "http://sproxy.corp:8443", ""),
            (
                "http://proxy.corp:8080",
                "http://sproxy.corp:8443",
                "localhost,127.0.0.1,.internal.local:9000",
            ),
            (
                "http://user:pass@proxy.corp:3128",
                "http://user:pass@proxy.corp:3128",
                "*",
            ),
            ("", "http://only-https.corp:8443", ".amazonaws.com"),
        ];
        let schemes = ["http", "https"];
        let hosts = [
            "s3.amazonaws.com",
            "minio-gw",
            "gw.internal.local",
            "127.0.0.1",
            "169.254.169.254",
            "169.254.170.23",
            "169.254.42.7",
            "[::1]",
            "[fd00:ec2::254]",
            "[fd00:ec2::23]",
        ];
        let ports = ["", ":80", ":443", ":9000"];
        let paths = ["", "/bucket", "/tenant@org.example/s3"];

        let mut rng = 0x5052_4F58_5933_0001u64;
        for i in 0..rounds {
            let (hp, sp, np) = configs[(splitmix64(&mut rng) as usize) % configs.len()];
            let mut builder = ProxyMatcher::builder();
            if !hp.is_empty() {
                builder = builder.http(hp.to_string());
            }
            if !sp.is_empty() {
                builder = builder.https(sp.to_string());
            }
            let matcher = builder.build();

            let scheme = schemes[(splitmix64(&mut rng) as usize) % schemes.len()];
            let host = hosts[(splitmix64(&mut rng) as usize) % hosts.len()];
            let port = ports[(splitmix64(&mut rng) as usize) % ports.len()];
            let path = paths[(splitmix64(&mut rng) as usize) % paths.len()];

            let host_header = format!("{host}{port}");
            let full_url = format!("{scheme}://{host_header}{path}");
            let origin_uri: Uri = format!("{scheme}://{host_header}/").parse().unwrap();
            let check_uri: Uri = full_url.parse().unwrap();

            let origin_decision = resolve_proxy_intercept(&matcher, np, &origin_uri)
                .and_then(|ic| format_proxy_display(&ic));
            let check_decision = resolve_proxy_intercept(&matcher, np, &check_uri)
                .and_then(|ic| format_proxy_display(&ic));

            assert_eq!(
                origin_decision, check_decision,
                "round={i} proxy routing mismatch for {full_url} (no_proxy={np:?})"
            );
            if is_aws_link_local_host(host) {
                assert!(
                    origin_decision.is_none(),
                    "round={i} AWS link-local host {host} must ALWAYS bypass proxy, got {origin_decision:?}"
                );
            }
            if let Some(ref disp) = check_decision {
                assert!(
                    !disp.contains("pass") && !disp.contains('@'),
                    "round={i} proxy display leaked credentials: {disp}"
                );
            }
        }
    }

    #[tokio::test]
    async fn h2_recovery_handles_refused_stream_on_post_and_goaway_with_strict_cap() {
        async fn spawn_h2_duplex(mode: &'static str) -> (Arc<H2Conn>, tokio::task::JoinHandle<()>) {
            let (client_io, server_io) = tokio::io::duplex(32 * 1024);
            let server = tokio::spawn(async move {
                let mut h2_srv = h2::server::handshake(server_io).await.unwrap();
                match mode {
                    "refused" => {
                        while let Some(Ok((_req, mut respond))) = h2_srv.accept().await {
                            respond.send_reset(h2::Reason::REFUSED_STREAM);
                        }
                    }
                    "goaway" => {
                        if let Some(Ok((_req, mut respond))) = h2_srv.accept().await {
                            h2_srv.graceful_shutdown();
                            respond.send_reset(h2::Reason::CANCEL);
                            while h2_srv.accept().await.is_some() {}
                        }
                    }
                    "ok" => {
                        while let Some(Ok((_req, mut respond))) = h2_srv.accept().await {
                            let resp = http::Response::builder()
                                .status(StatusCode::OK)
                                .body(())
                                .unwrap();
                            let _ = respond.send_response(resp, true);
                        }
                    }
                    _ => unreachable!(),
                }
            });
            let (sender, conn) = http2::Builder::new(TokioExecutor::new())
                .handshake::<_, Full<Bytes>>(TokioIo::new(client_io))
                .await
                .unwrap();
            tokio::spawn(async move {
                let _ = conn.await;
            });
            (
                Arc::new(H2Conn {
                    sender,
                    in_flight: AtomicUsize::new(0),
                    draining: AtomicBool::new(false),
                    retiring: AtomicBool::new(false),
                    created_at: Instant::now(),
                    requests_served: AtomicU64::new(0),
                    max_age: H2_ROTATE_AGE_MAX,
                    max_requests: H2_ROTATE_REQS_MAX,
                    peer_ip: None,
                }),
                server,
            )
        }

        let transport = S3Transport::new(Duration::from_secs(2));
        let uri_scheme = Scheme::HTTPS;
        let authority = Authority::from_static("127.0.0.1:443");
        let host_hv = HeaderValue::from_static("127.0.0.1");
        let pq = PathAndQuery::from_static("/bucket/key?uploads=");

        // 1) Non-idempotent POST hitting REFUSED_STREAM (StaleRetry::PreSend) on initial_conn
        //    (simulating cold-start first-dial or dial_and_send) transparently recovers on conn1!
        {
            let pool = Arc::new(OriginPool::new());
            let (c_bad, _s0) = spawn_h2_duplex("refused").await;
            let (c_ok, _s1) = spawn_h2_duplex("ok").await;
            pool.add_h2(Arc::clone(&c_bad));
            pool.add_h2(Arc::clone(&c_ok));
            let outcome = transport
                .send_h2_with_recovery(
                    &pool,
                    None,
                    "https",
                    &uri_scheme,
                    &authority,
                    "127.0.0.1",
                    443,
                    &host_hv,
                    Method::POST,
                    &pq,
                    &[],
                    Bytes::new(),
                    Some(c_bad),
                    H2_MAX_ATTEMPTS,
                )
                .await
                .expect("POST with PreSend REFUSED_STREAM must recover on healthy H2 conn");
            assert!(matches!(outcome, H2Outcome::Response(r) if r.status == StatusCode::OK));
        }

        // 2) Idempotent GET hitting GOAWAY/reset on initial_conn prunes dead conn and recovers on conn1.
        {
            let pool = Arc::new(OriginPool::new());
            let (c_goaway, _s0) = spawn_h2_duplex("goaway").await;
            let (c_ok, _s1) = spawn_h2_duplex("ok").await;
            pool.add_h2(Arc::clone(&c_goaway));
            pool.add_h2(Arc::clone(&c_ok));
            let outcome = transport
                .send_h2_with_recovery(
                    &pool,
                    None,
                    "https",
                    &uri_scheme,
                    &authority,
                    "127.0.0.1",
                    443,
                    &host_hv,
                    Method::GET,
                    &pq,
                    &[],
                    Bytes::new(),
                    Some(Arc::clone(&c_goaway)),
                    H2_MAX_ATTEMPTS,
                )
                .await
                .expect("GET with PostSend GOAWAY must recover on healthy H2 conn");
            assert!(matches!(outcome, H2Outcome::Response(r) if r.status == StatusCode::OK));
            assert!(c_goaway.is_unavailable());
        }

        // 3) Broken endpoint where all 3 pooled H2 conns return REFUSED_STREAM terminates cleanly
        //    at H2_MAX_ATTEMPTS with zero infinite retry loop.
        {
            let pool = Arc::new(OriginPool::new());
            let (c0, _s0) = spawn_h2_duplex("refused").await;
            let (c1, _s1) = spawn_h2_duplex("refused").await;
            let (c2, _s2) = spawn_h2_duplex("refused").await;
            pool.add_h2(Arc::clone(&c0));
            pool.add_h2(Arc::clone(&c1));
            pool.add_h2(Arc::clone(&c2));
            let err = transport
                .send_h2_with_recovery(
                    &pool,
                    None,
                    "https",
                    &uri_scheme,
                    &authority,
                    "127.0.0.1",
                    443,
                    &host_hv,
                    Method::POST,
                    &pq,
                    &[],
                    Bytes::new(),
                    Some(c0),
                    H2_MAX_ATTEMPTS,
                )
                .await;
            assert!(err.is_err(), "exhausted H2_MAX_ATTEMPTS must return Err");
        }
    }

    #[test]
    fn dns_reservoir_merges_expires_evicts_failed_and_backs_off_single_ip() {
        let dns = DnsCache::new(Duration::from_secs(10));
        let t0 = Instant::now();
        let ip1: IpAddr = "10.0.0.1".parse().unwrap();
        let ip2: IpAddr = "10.0.0.2".parse().unwrap();
        let ip3: IpAddr = "10.0.0.3".parse().unwrap();
        let ip4: IpAddr = "10.0.0.4".parse().unwrap();

        // Round 1: [ip1, ip2]
        let (_, h1) = dns.store_at("s3.multi.test".into(), vec![ip1, ip2], t0, &[]);
        assert_eq!(h1, 2);

        // Round 2 (+15s): [ip2, ip3, ip4] merges with still-fresh ip1 -> 4 VIPs.
        let t1 = t0 + Duration::from_secs(15);
        let (_, h2) = dns.store_at("s3.multi.test".into(), vec![ip2, ip3, ip4], t1, &[]);
        assert_eq!(h2, 4);
        let entry = Arc::clone(dns.entries.load().get("s3.multi.test").unwrap());
        assert_eq!(entry.vips.len(), 4);

        // Failing ip1 (not in latest reply) evicts it immediately, leaving 3 VIPs.
        let rem = dns.note_failure("s3.multi.test", ip1);
        assert_eq!(rem, Some(3));
        let after_evict = Arc::clone(dns.entries.load().get("s3.multi.test").unwrap());
        assert!(!after_evict.vips.iter().any(|v| v.ip == ip1));
        assert_eq!(after_evict.vips.len(), 3);

        // Round 3 (+150s > DNS_VIP_EXPIRE): unseen ip2/ip3 expire, only ip4 remains.
        let t2 = t1 + Duration::from_secs(150);
        let (_, h3) = dns.store_at("s3.multi.test".into(), vec![ip4], t2, &[]);
        assert_eq!(h3, 1);

        // Single-IP host backs off refresh interval: 10s -> 30s -> 60s.
        let s0 = Instant::now();
        dns.store_at("minio.single.test".into(), vec![ip1], s0, &[]);
        let e0 = Arc::clone(dns.entries.load().get("minio.single.test").unwrap());
        assert_eq!(
            e0.next_refresh_at.duration_since(s0),
            Duration::from_secs(10)
        );
        assert_eq!(e0.unchanged_single_ip_streak, 0);

        let s1 = s0 + Duration::from_secs(10);
        dns.store_at("minio.single.test".into(), vec![ip1], s1, &[]);
        let e1 = Arc::clone(dns.entries.load().get("minio.single.test").unwrap());
        assert_eq!(
            e1.next_refresh_at.duration_since(s1),
            Duration::from_secs(30)
        );
        assert_eq!(e1.unchanged_single_ip_streak, 1);

        let s2 = s1 + Duration::from_secs(30);
        dns.store_at("minio.single.test".into(), vec![ip1], s2, &[]);
        let e2 = Arc::clone(dns.entries.load().get("minio.single.test").unwrap());
        assert_eq!(
            e2.next_refresh_at.duration_since(s2),
            Duration::from_secs(60)
        );
        assert_eq!(e2.unchanged_single_ip_streak, 2);
    }

    #[test]
    fn dns_select_ips_balanced_prefers_least_loaded_vips_and_preserves_dual_stack() {
        let dns = DnsCache::new(Duration::from_secs(10));
        let now = Instant::now();
        let mut addrs = Vec::new();
        for i in 1..=10u8 {
            addrs.push(IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, i)));
        }
        let v6: IpAddr = "2001:db8::1".parse().unwrap();
        addrs.push(v6);
        dns.store_at("dual.s3.test".into(), addrs, now, &[]);
        let entry = Arc::clone(dns.entries.load().get("dual.s3.test").unwrap());

        // Heavy load on the first 9 IPv4s; 10.0.0.10 and v6 have load 0 -> picked first!
        let loads: Vec<(IpAddr, usize)> = (1..=9u8)
            .map(|i| (IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, i)), 4))
            .collect();
        let picked = self::dns::select_ips_balanced(&entry, now, &loads);
        assert_eq!(picked.len(), DNS_MAX_DIAL_CANDIDATES);
        let ip10: IpAddr = "10.0.0.10".parse().unwrap();
        assert!(
            picked[..2].contains(&ip10) && picked[..2].contains(&v6),
            "zero-load VIPs must sort first: {picked:?}"
        );
        assert!(
            picked.iter().any(IpAddr::is_ipv4) && picked.iter().any(IpAddr::is_ipv6),
            "capped Happy Eyeballs window must preserve dual-stack representation"
        );
    }

    async fn spawn_counting_h1_server(
        bind_ip: IpAddr,
        port: u16,
    ) -> (
        u16,
        Arc<AtomicUsize>,
        Arc<AtomicUsize>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = tokio::net::TcpListener::bind(SocketAddr::new(bind_ip, port))
            .await
            .expect("bind loopback listener");
        let local_port = listener.local_addr().unwrap().port();
        let accepts = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(AtomicUsize::new(0));
        let accepts_bg = Arc::clone(&accepts);
        let requests_bg = Arc::clone(&requests);
        let handle = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                accepts_bg.fetch_add(1, Ordering::Relaxed);
                let reqs = Arc::clone(&requests_bg);
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    loop {
                        match stream.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => {
                                reqs.fetch_add(1, Ordering::Relaxed);
                                let resp = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok";
                                if stream.write_all(resp).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });
            }
        });
        (local_port, accepts, requests, handle)
    }

    /// Hard Constraint C: single-IP endpoints (both IP literal `127.0.0.1` and a
    /// hostname resolving to a single IP) must NEVER rotate or redial healthy
    /// keep-alive connections, even with aggressive multi-VIP rotation thresholds.
    #[tokio::test]
    async fn hard_constraint_c_single_ip_endpoint_has_zero_connection_churn() {
        let (port, accepts, requests, server) =
            spawn_counting_h1_server(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 0).await;
        let aggressive_policy = RotationPolicy {
            h1_age_min: Duration::from_millis(1),
            h1_age_max: Duration::from_millis(1),
            h1_reqs_min: 1,
            h1_reqs_max: 1,
            h2_age_min: Duration::from_millis(1),
            h2_age_max: Duration::from_millis(1),
            h2_reqs_min: 1,
            h2_reqs_max: 1,
        };
        let dns_calls = Arc::new(AtomicUsize::new(0));
        let dns_calls_bg = Arc::clone(&dns_calls);
        let dns = DnsCache::with_custom_lookup(
            Duration::from_millis(10),
            Duration::from_secs(60),
            Arc::new(move |_| {
                dns_calls_bg.fetch_add(1, Ordering::Relaxed);
                Ok(vec![IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)])
            }),
        );
        let transport = S3Transport::new_for_test(
            Duration::from_secs(2),
            dns,
            aggressive_policy,
            Arc::new(rustls::RootCertStore::empty()),
        );

        // 1) IP literal `127.0.0.1`: 20 sequential requests reuse 1 TCP socket, 0 DNS calls.
        let ip_uri: Uri = format!("http://127.0.0.1:{port}/ping").parse().unwrap();
        for _ in 0..20 {
            let resp = transport
                .send_uri(Method::GET, ip_uri.clone(), &[], Bytes::new())
                .await
                .expect("IP literal GET must succeed");
            assert_eq!(resp.status, StatusCode::OK);
            let body = resp.body.collect().await.unwrap().to_bytes();
            assert_eq!(&body[..], b"ok");
        }
        assert_eq!(
            accepts.load(Ordering::Relaxed),
            1,
            "IP literal must reuse single TCP socket with zero rotation churn"
        );
        assert_eq!(
            dns_calls.load(Ordering::Relaxed),
            0,
            "IP literal must make zero DNS lookups"
        );

        // 2) Single-IP hostname `single.minio.test`: 20 sequential requests reuse 1 TCP socket.
        let host_uri: Uri = format!("http://single.minio.test:{port}/ping")
            .parse()
            .unwrap();
        for _ in 0..20 {
            let resp = transport
                .send_uri(Method::GET, host_uri.clone(), &[], Bytes::new())
                .await
                .expect("single-IP hostname GET must succeed");
            assert_eq!(resp.status, StatusCode::OK);
            let body = resp.body.collect().await.unwrap().to_bytes();
            assert_eq!(&body[..], b"ok");
        }
        assert_eq!(
            accepts.load(Ordering::Relaxed),
            2,
            "single-IP hostname must open exactly 1 TCP socket and never rotate it"
        );
        assert_eq!(requests.load(Ordering::Relaxed), 40);
        server.abort();
    }

    /// Multi-VIP H1 test: with rotating DNS returning 3 loopback VIPs (`127.0.0.1`,
    /// `127.0.0.2`, `127.0.0.3` on the same port), passive rotation distributes
    /// traffic across all discovered VIPs with zero errors.
    #[tokio::test]
    async fn multi_vip_h1_passive_rotation_spreads_across_discovered_vips() {
        let ip1 = IpAddr::V4(std::net::Ipv4Addr::new(127, 0, 0, 1));
        let ip2 = IpAddr::V4(std::net::Ipv4Addr::new(127, 0, 0, 2));
        let ip3 = IpAddr::V4(std::net::Ipv4Addr::new(127, 0, 0, 3));

        // Bind ip1 on ephemeral port 0, then bind ip2 and ip3 on the same port
        // (Linux loopback supports the full 127.0.0.0/8 subnet; skip cleanly if
        // another platform only configures 127.0.0.1).
        let (port, acc1, req1, srv1) = spawn_counting_h1_server(ip1, 0).await;
        let Ok(l2) = tokio::net::TcpListener::bind(SocketAddr::new(ip2, port)).await else {
            srv1.abort();
            return;
        };
        let Ok(l3) = tokio::net::TcpListener::bind(SocketAddr::new(ip3, port)).await else {
            drop(l2);
            srv1.abort();
            return;
        };
        drop(l2);
        drop(l3);
        let (_, acc2, req2, srv2) = spawn_counting_h1_server(ip2, port).await;
        let (_, acc3, req3, srv3) = spawn_counting_h1_server(ip3, port).await;

        let dns_round = Arc::new(AtomicUsize::new(0));
        let dns_round_bg = Arc::clone(&dns_round);
        let dns = DnsCache::with_custom_lookup(
            Duration::from_millis(5),
            Duration::from_secs(60),
            Arc::new(move |_| {
                let r = dns_round_bg.fetch_add(1, Ordering::Relaxed);
                if r == 0 {
                    Ok(vec![ip1, ip2])
                } else {
                    Ok(vec![ip2, ip3])
                }
            }),
        );
        let policy = RotationPolicy {
            h1_age_min: Duration::from_secs(60),
            h1_age_max: Duration::from_secs(60),
            h1_reqs_min: 3,
            h1_reqs_max: 3,
            h2_age_min: Duration::from_secs(60),
            h2_age_max: Duration::from_secs(60),
            h2_reqs_min: 10,
            h2_reqs_max: 10,
        };
        let transport = S3Transport::new_for_test(
            Duration::from_secs(2),
            dns,
            policy,
            Arc::new(rustls::RootCertStore::empty()),
        );

        let uri: Uri = format!("http://s3.vip-pool.test:{port}/obj")
            .parse()
            .unwrap();
        for i in 0..30 {
            if i == 10 {
                // Allow the 5ms DNS refresh interval to elapse so round 2 merges ip3.
                tokio::time::sleep(Duration::from_millis(12)).await;
            }
            let resp = transport
                .send_uri(Method::GET, uri.clone(), &[], Bytes::new())
                .await
                .expect("multi-VIP H1 GET must succeed");
            assert_eq!(resp.status, StatusCode::OK);
            let body = resp.body.collect().await.unwrap().to_bytes();
            assert_eq!(&body[..], b"ok");
        }

        let r1 = req1.load(Ordering::Relaxed);
        let r2 = req2.load(Ordering::Relaxed);
        let r3 = req3.load(Ordering::Relaxed);
        assert_eq!(r1 + r2 + r3, 30);
        assert!(
            r1 > 0 && r2 > 0 && r3 > 0,
            "passive multi-VIP rotation must spread requests across all 3 VIPs (got r1={r1}, r2={r2}, r3={r3}; accepts={},{},{})",
            acc1.load(Ordering::Relaxed),
            acc2.load(Ordering::Relaxed),
            acc3.load(Ordering::Relaxed),
        );

        srv1.abort();
        srv2.abort();
        srv3.abort();
    }

    /// Make-before-break H2 rotation test: verifies `replace_h2` swaps `victim`
    /// with `fresh` atomically while an in-flight stream on `victim` completes
    /// cleanly with zero error, and that `H2RotateGuard` clears `victim.retiring`
    /// if a background rotation dial fails.
    #[tokio::test]
    async fn multi_vip_h2_make_before_break_replace_drains_cleanly_without_pool_dip() {
        let ip1: IpAddr = "10.0.0.1".parse().unwrap();
        let ip2: IpAddr = "10.0.0.2".parse().unwrap();
        let pool = Arc::new(OriginPool::new_for_host(
            "s3.h2-multi.test",
            RotationPolicy {
                h2_reqs_min: 2,
                h2_reqs_max: 2,
                ..RotationPolicy::default()
            },
        ));
        pool.set_healthy_vips(3);
        assert!(pool.is_multi_vip());

        let (c1_io, s1_io) = tokio::io::duplex(32 * 1024);
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let s1 = tokio::spawn(async move {
            let mut h2_srv = h2::server::handshake(s1_io).await.unwrap();
            if let Some(Ok((_req, mut respond))) = h2_srv.accept().await {
                let _ = release_rx.await;
                let resp = http::Response::builder()
                    .status(StatusCode::OK)
                    .body(())
                    .unwrap();
                let mut send = respond.send_response(resp, false).unwrap();
                send.send_data(Bytes::from_static(b"from-victim"), true)
                    .unwrap();
            }
            while h2_srv.accept().await.is_some() {}
        });
        let (c2_io, s2_io) = tokio::io::duplex(32 * 1024);
        let s2 = tokio::spawn(async move {
            let mut h2_srv = h2::server::handshake(s2_io).await.unwrap();
            while let Some(Ok((_req, mut respond))) = h2_srv.accept().await {
                let resp = http::Response::builder()
                    .status(StatusCode::OK)
                    .body(())
                    .unwrap();
                let mut send = respond.send_response(resp, false).unwrap();
                send.send_data(Bytes::from_static(b"from-fresh"), true)
                    .unwrap();
            }
        });

        let victim = handshake_h2(c1_io, Some(ip1), pool.rotation).await.unwrap();
        let fresh = handshake_h2(c2_io, Some(ip2), pool.rotation).await.unwrap();
        pool.add_h2(Arc::clone(&victim));
        assert_eq!(pool.h2_vip_loads(), vec![(ip1, 1)]);

        // Start an in-flight stream on `victim` before replacing it.
        let uri: Uri = "https://s3.h2-multi.test/k".parse().unwrap();
        let victim_fut = {
            let v = Arc::clone(&victim);
            let p = Arc::clone(&pool);
            let u = uri.clone();
            tokio::spawn(async move {
                let resp = send_on_h2(&v, &p, &Method::GET, &u, &[], Bytes::new())
                    .await
                    .expect("in-flight stream on victim must succeed");
                resp.body.collect().await.unwrap().to_bytes()
            })
        };
        tokio::task::yield_now().await;

        // Atomically replace victim -> fresh while stream is in flight.
        pool.replace_h2(&victim, Arc::clone(&fresh));
        assert!(victim.is_unavailable(), "victim must be marked draining");
        assert_eq!(
            pool.h2_conns.load().len(),
            1,
            "pool size must never dip during make-before-break replacement"
        );
        assert_eq!(pool.h2_vip_loads(), vec![(ip2, 1)]);

        // New requests immediately land on `fresh`.
        let (picked, _) = pool.pick_h2();
        let picked = picked.expect("fresh H2 conn must be immediately selectable");
        assert!(Arc::ptr_eq(&picked, &fresh));
        let fresh_resp = send_on_h2(&picked, &pool, &Method::GET, &uri, &[], Bytes::new())
            .await
            .unwrap();
        assert_eq!(
            &fresh_resp.body.collect().await.unwrap().to_bytes()[..],
            b"from-fresh"
        );

        // Release in-flight victim stream: completes with zero error!
        let _ = release_tx.send(());
        assert_eq!(&victim_fut.await.unwrap()[..], b"from-victim");

        // Verify H2RotateGuard restores `retiring=false` and `h2_rotating=0` on failure.
        assert!(pool.try_claim_h2_rotate_slot());
        fresh.retiring.store(true, Ordering::Release);
        {
            let _guard = H2RotateGuard {
                pool: Arc::clone(&pool),
                victim: Arc::clone(&fresh),
                replaced: false,
            };
        }
        assert!(!fresh.retiring.load(Ordering::Acquire));
        assert_eq!(pool.h2_rotating.load(Ordering::Acquire), 0);

        s1.abort();
        s2.abort();
    }
}
