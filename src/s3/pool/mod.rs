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
    /// DNS hostname resolution failed permanently (NXDOMAIN / no records).
    DnsNotFound(String),
    /// Transient DNS resolver failure (e.g. EAI_AGAIN / temporary resolver outage).
    DnsTransient(String),
    Connect(std::io::Error),
    /// Non-retryable TLS certificate hostname mismatch (`NotValidForName` / `UnrecognisedName`).
    TlsHostnameMismatch(String),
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
            TransportError::DnsNotFound(m) => write!(f, "DNS lookup failed: {m}"),
            TransportError::DnsTransient(m) => write!(f, "temporary DNS lookup failure: {m}"),
            TransportError::Connect(e) => write!(f, "connection error: {e}"),
            TransportError::TlsHostnameMismatch(m) => {
                write!(f, "TLS certificate hostname mismatch: {m}")
            }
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

/// Resolve custom CA bundle path in standard AWS priority order:
/// `AWS_CA_BUNDLE` env var -> active AWS profile `ca_bundle` -> system roots (`None`).
fn resolve_ca_bundle_path() -> Option<(String, &'static str)> {
    if let Ok(raw) = std::env::var("AWS_CA_BUNDLE") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return Some((trimmed.to_string(), "AWS_CA_BUNDLE"));
        }
    }
    crate::s3::credentials::ini::resolve_profile_ca_bundle()
        .map(|path| (path, "AWS profile ca_bundle"))
}

/// Load a PEM CA bundle file into a `rustls::RootCertStore`, failing fast if
/// the file cannot be read, contains invalid PEM, or yields zero valid certs.
pub(crate) fn load_pem_root_store(
    path: &str,
    source: &str,
) -> Result<Arc<rustls::RootCertStore>, String> {
    use rustls_pki_types::CertificateDer;
    use rustls_pki_types::pem::PemObject as _;

    let bytes =
        std::fs::read(path).map_err(|e| format!("failed to read {source} file '{path}': {e}"))?;
    let mut roots = rustls::RootCertStore::empty();
    let mut added = 0usize;
    let mut parse_err: Option<String> = None;
    for item in CertificateDer::pem_slice_iter(&bytes) {
        match item {
            Ok(cert) => {
                roots
                    .add(cert)
                    .map_err(|e| format!("invalid X.509 certificate in {source} '{path}': {e}"))?;
                added += 1;
            }
            Err(e) => {
                parse_err = Some(e.to_string());
                break;
            }
        }
    }
    if let Some(err) = parse_err {
        return Err(format!("failed to parse PEM in {source} '{path}': {err}"));
    }
    if added == 0 {
        return Err(format!(
            "{source} '{path}' contains no valid PEM certificates"
        ));
    }
    Ok(Arc::new(roots))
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

mod conn;
mod dns;
mod proxy;

use conn::*;

use self::dns::DnsCache;
use self::proxy::{
    check_http_proxy_response, format_proxy_display, parse_proxy_target, perform_http_connect,
    read_env_no_proxy, resolve_proxy_intercept, strip_ipv6_brackets,
};

// ── Per-origin HTTP/1.1 + HTTP/2 pool ──────────────────────

type OriginKey = (&'static str, String, u16);

struct H1Conn {
    sender: http1::SendRequest<Full<Bytes>>,
    last_used: Instant,
    created_at: Instant,
    requests_served: u32,
    max_age: Duration,
    max_requests: u32,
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

/// Pre-resolved pool and origin metadata for [`S3Transport::send_on_pool`].
#[derive(Clone, Copy)]
pub struct PoolTarget<'a> {
    pub pool: &'a Arc<OriginPool>,
    pub proxy_intercept: Option<&'a Intercept>,
    pub scheme: &'static str,
    pub uri_scheme: &'a Scheme,
    pub authority: &'a Authority,
    pub host: &'a str,
    pub port: u16,
    pub host_header_value: &'a HeaderValue,
}

/// Request payload and headers for [`S3Transport::send_on_pool`].
pub struct PoolRequest<'a> {
    pub method: Method,
    pub path_and_query: &'a PathAndQuery,
    pub headers: &'a [(HeaderName, HeaderValue)],
    pub body: Bytes,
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
            if c.is_unavailable() || c.retiring.load(Ordering::Acquire) {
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
        Self::with_components(
            connect_timeout,
            DnsCache::new(DNS_REFRESH_INTERVAL),
            RotationPolicy::default(),
            load_native_root_store(),
            ProxyMatcher::from_env(),
            read_env_no_proxy(),
        )
    }

    /// Construct a transport honoring `AWS_CA_BUNDLE` -> active AWS profile
    /// `ca_bundle` -> system root certificates, failing fast if an explicitly
    /// configured CA bundle cannot be read or contains no valid PEM certs.
    pub fn try_new(connect_timeout: Duration) -> Result<Self, String> {
        if let Some((path, source)) = resolve_ca_bundle_path() {
            let roots = load_pem_root_store(&path, source)?;
            Ok(Self::with_components(
                connect_timeout,
                DnsCache::new(DNS_REFRESH_INTERVAL),
                RotationPolicy::default(),
                roots,
                ProxyMatcher::from_env(),
                read_env_no_proxy(),
            ))
        } else {
            Ok(Self::new(connect_timeout))
        }
    }

    fn with_components(
        connect_timeout: Duration,
        dns: DnsCache,
        rotation: RotationPolicy,
        roots: Arc<rustls::RootCertStore>,
        proxy: ProxyMatcher,
        no_proxy_raw: String,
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
                proxy,
                no_proxy_raw,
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
    /// shared TLS, DNS, proxy, and connection pools (used by STS/SSO).
    pub async fn send_uri(
        &self,
        method: Method,
        uri: Uri,
        headers: &[(HeaderName, HeaderValue)],
        body: Bytes,
    ) -> Result<RawResponse, TransportError> {
        self.send_uri_inner(method, uri, headers, body, false).await
    }

    /// Like [`Self::send_uri`], but bypasses `HTTP_PROXY`/`HTTPS_PROXY` for
    /// loopback hosts (`localhost`, `127.0.0.0/8`, `::1`) in addition to AWS
    /// link-local addresses, preventing local container/IMDS credential requests
    /// from leaking `Authorization` tokens to an external proxy.
    pub async fn send_uri_bypass_local_proxy(
        &self,
        method: Method,
        uri: Uri,
        headers: &[(HeaderName, HeaderValue)],
        body: Bytes,
    ) -> Result<RawResponse, TransportError> {
        self.send_uri_inner(method, uri, headers, body, true).await
    }

    async fn send_uri_inner(
        &self,
        method: Method,
        uri: Uri,
        headers: &[(HeaderName, HeaderValue)],
        body: Bytes,
        bypass_loopback_proxy: bool,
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
        let proxy_intercept = if bypass_loopback_proxy && proxy::is_loopback_host(host) {
            None
        } else {
            self.proxy_for_origin(scheme, &default_host_header)
        };
        self.send_on_pool(
            PoolTarget {
                pool: &pool,
                proxy_intercept: proxy_intercept.as_ref(),
                scheme,
                uri_scheme: &uri_scheme,
                authority: &authority,
                host,
                port,
                host_header_value: &host_header_value,
            },
            PoolRequest {
                method,
                path_and_query: &path_and_query,
                headers,
                body,
            },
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
        // Construct the guard BEFORE spawning so even if the runtime drops the
        // future prior to first poll, `victim.retiring` and `h2_rotating` roll
        // back cleanly and `h2_vip_loads()` restores exact load immediately.
        let guard = H2RotateGuard {
            pool: Arc::clone(&pool_bg),
            victim: Arc::clone(&victim_bg),
            replaced: false,
        };
        tokio::spawn(async move {
            let mut guard = guard;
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

    /// Send one signed HTTP request using pre-bound [`PoolTarget`].
    pub async fn send_on_pool(
        &self,
        target: PoolTarget<'_>,
        req: PoolRequest<'_>,
    ) -> Result<RawResponse, TransportError> {
        crate::window::mark_wire_tracked();
        // Plain HTTP through an HTTP/HTTPS proxy uses absolute-form request target
        // and pools connections keyed by the proxy authority.
        if target.scheme == "http"
            && let Some(intercept) = target.proxy_intercept
        {
            let abs_uri = build_abs_uri(target.uri_scheme, target.authority, req.path_and_query)?;
            return self
                .send_via_http_proxy(
                    intercept,
                    req.method,
                    abs_uri,
                    target.host_header_value,
                    req.headers,
                    req.body,
                )
                .await;
        }

        // Coarsely trigger background multi-VIP DNS reservoir refresh on active
        // hostname traffic so long-lived keep-alive/H2 pools keep discovering
        // rotating cloud VIPs. Zero work for IP literals and proxied origins.
        if !target.pool.is_ip_literal()
            && target.proxy_intercept.is_none()
            && (target.pool.req_seq.fetch_add(1, Ordering::Relaxed) & 0x7f) == 0
        {
            self.inner
                .dns
                .maybe_refresh_and_sync(target.host, target.pool);
        }

        let can_retry_post_send = is_idempotent(&req.method);
        let proto = target.pool.protocol.load(Ordering::Acquire);

        // 1. Unified HTTPS HTTP/2 path (hot pool + single-flight cold dial + bounded
        //    StaleRetry recovery). Skips H1 idle mutex completely on H2 origins; only
        //    falls through to H1 if ALPN negotiates `http/1.1` (`PROTO_H1_ONLY`).
        if target.scheme == "https" && proto != PROTO_H1_ONLY {
            match Box::pin(self.send_h2_with_recovery(
                target,
                PoolRequest {
                    method: req.method.clone(),
                    path_and_query: req.path_and_query,
                    headers: req.headers,
                    body: req.body.clone(),
                },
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
        if let Some(h1) = target.pool.take_h1() {
            let target_uri = build_origin_uri(req.path_and_query)?;
            match send_on_h1(
                h1,
                H1Request {
                    method: &req.method,
                    uri: &target_uri,
                    host_header_value: target.host_header_value,
                    extra_header: None,
                    headers: req.headers,
                    body: req.body.clone(),
                },
                Arc::clone(target.pool),
            )
            .await
            {
                Ok(resp) => return Ok(resp),
                Err((_err, retry_kind)) if retry_kind.allowed(can_retry_post_send) => {
                    return Box::pin(self.dial_and_send(target, req)).await;
                }
                Err((err, _)) => return Err(err),
            }
        }

        // 3. Establish a fresh connection (HTTP, H1-only HTTPS, or FallbackH1).
        Box::pin(self.dial_and_send(target, req)).await
    }

    /// Bounded HTTP/2 send + connection-recovery loop shared by hot pool sends,
    /// cold-start first-dial/waiter paths, and `dial_and_send`'s H2 branch.
    ///
    /// Guarantees:
    /// - At most `max_attempts` (`<= H2_MAX_ATTEMPTS = 3`) sends per request.
    /// - At most `H2_MAX_COLD_RECOVERIES` (`1`) post-failure `cold_dial_lock`
    ///   recovery passes per request, preventing dial loops on broken endpoints.
    /// - Every unavailable H2 connection is pruned immediately on error.
    async fn send_h2_with_recovery(
        &self,
        target: PoolTarget<'_>,
        req: PoolRequest<'_>,
        initial_conn: Option<Arc<H2Conn>>,
        max_attempts: usize,
    ) -> Result<H2Outcome, TransportError> {
        let PoolTarget {
            pool,
            proxy_intercept,
            scheme,
            uri_scheme,
            authority,
            host,
            port,
            host_header_value,
        } = target;
        let PoolRequest {
            method,
            path_and_query,
            headers,
            body,
        } = req;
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
                                        H1Request {
                                            method: &method,
                                            uri: &target_uri,
                                            host_header_value,
                                            extra_header: None,
                                            headers,
                                            body,
                                        },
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

    async fn dial_and_send(
        &self,
        target: PoolTarget<'_>,
        req: PoolRequest<'_>,
    ) -> Result<RawResponse, TransportError> {
        let vip_loads = target.pool.h2_vip_loads();
        match self
            .connect_origin_for_pool(
                target.scheme,
                target.host,
                target.port,
                target.proxy_intercept,
                target.pool,
                &vip_loads,
            )
            .await?
        {
            EstablishedConn::H2(h2) => {
                target.pool.add_h2(Arc::clone(&h2));
                match Box::pin(self.send_h2_with_recovery(
                    target,
                    PoolRequest {
                        method: req.method.clone(),
                        path_and_query: req.path_and_query,
                        headers: req.headers,
                        body: req.body.clone(),
                    },
                    Some(h2),
                    2,
                ))
                .await?
                {
                    H2Outcome::Response(resp) => Ok(resp),
                    H2Outcome::FallbackH1 => {
                        match self
                            .connect_origin_for_pool(
                                target.scheme,
                                target.host,
                                target.port,
                                target.proxy_intercept,
                                target.pool,
                                &[],
                            )
                            .await?
                        {
                            EstablishedConn::H1(h1) => {
                                let target_uri = build_origin_uri(req.path_and_query)?;
                                send_on_h1(
                                    h1,
                                    H1Request {
                                        method: &req.method,
                                        uri: &target_uri,
                                        host_header_value: target.host_header_value,
                                        extra_header: None,
                                        headers: req.headers,
                                        body: req.body,
                                    },
                                    Arc::clone(target.pool),
                                )
                                .await
                                .map_err(|(e, _)| e)
                            }
                            EstablishedConn::H2(h2_again) => {
                                target.pool.add_h2(Arc::clone(&h2_again));
                                let abs_uri = build_abs_uri(
                                    target.uri_scheme,
                                    target.authority,
                                    req.path_and_query,
                                )?;
                                send_on_h2(
                                    &h2_again,
                                    target.pool,
                                    &req.method,
                                    &abs_uri,
                                    req.headers,
                                    req.body,
                                )
                                .await
                                .map_err(|(e, _)| e)
                            }
                        }
                    }
                }
            }
            EstablishedConn::H1(h1) => {
                if target.scheme == "https" {
                    target.pool.protocol.store(PROTO_H1_ONLY, Ordering::Release);
                }
                let target_uri = build_origin_uri(req.path_and_query)?;
                send_on_h1(
                    h1,
                    H1Request {
                        method: &req.method,
                        uri: &target_uri,
                        host_header_value: target.host_header_value,
                        extra_header: None,
                        headers: req.headers,
                        body: req.body,
                    },
                    Arc::clone(target.pool),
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
                H1Request {
                    method: &method,
                    uri: &abs_uri,
                    host_header_value,
                    extra_header: proxy_auth.as_ref(),
                    headers,
                    body: body.clone(),
                },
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
        let (stream, _) = self
            .connect_tcp(proxy_host, proxy_port, deadline, Some(&pool), &[])
            .await?;
        let h1 = if proxy_scheme == "https" {
            let tls = self
                .handshake_tls_with(self.tls_h1(), proxy_host, proxy_port, stream, deadline)
                .await?;
            handshake_h1(tls, pool.rotation).await?
        } else {
            handshake_h1(stream, pool.rotation).await?
        };
        let resp = send_on_h1(
            h1,
            H1Request {
                method: &method,
                uri: &abs_uri,
                host_header_value,
                extra_header: proxy_auth.as_ref(),
                headers,
                body,
            },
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
                let inner_tls = self
                    .handshake_tls(
                        host,
                        port,
                        TlsUnderlay::HttpsProxy(Box::new(proxy_tls)),
                        deadline,
                    )
                    .await?;
                return finish_https_alpn(inner_tls, None, pool.rotation).await;
            }
            let mut tcp = tcp;
            perform_http_connect(&mut tcp, intercept, host, port, deadline).await?;
            let tls_stream = self
                .handshake_tls(host, port, TlsUnderlay::Tcp(tcp), deadline)
                .await?;
            return finish_https_alpn(tls_stream, None, pool.rotation).await;
        }

        let (tcp, peer_ip) = self
            .connect_tcp(host, port, deadline, Some(pool), vip_loads)
            .await?;
        if scheme == "http" {
            return Ok(EstablishedConn::H1(handshake_h1(tcp, pool.rotation).await?));
        }

        let tls_stream = self
            .handshake_tls(host, port, TlsUnderlay::Tcp(tcp), deadline)
            .await?;
        finish_https_alpn(tls_stream, Some(peer_ip), pool.rotation).await
    }

    async fn handshake_tls(
        &self,
        host: &str,
        port: u16,
        stream: TlsUnderlay,
        deadline: tokio::time::Instant,
    ) -> Result<tokio_rustls::client::TlsStream<TlsUnderlay>, TransportError> {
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
                .map_err(|e| {
                    if is_permanent_dns_not_found(&e) {
                        TransportError::DnsNotFound(format!("{host}: {e}"))
                    } else {
                        TransportError::DnsTransient(format!("{host}: {e}"))
                    }
                })?;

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

/// Returns `true` only when a `std::io::Error` from `ToSocketAddrs` indicates
/// a permanent NXDOMAIN / no-record lookup failure (glibc `EAI_NONAME` /
/// `EAI_NODATA`, musl `"Name does not resolve"`, macOS/BSD `"nodename nor
/// servname"`, Windows `"No such host is known"`, or `ErrorKind::NotFound`).
/// Transient resolver errors (`EAI_AGAIN` / `"Temporary failure"` / `"Try again"`,
/// `EAI_SYSTEM` with `raw_os_error`, or join errors) return `false` so they
/// retry cleanly and never trigger false virtual-host path-style fallback.
pub(crate) fn is_permanent_dns_not_found(err: &std::io::Error) -> bool {
    if err.kind() == std::io::ErrorKind::NotFound {
        return true;
    }
    if err.raw_os_error().is_some() {
        return false;
    }
    let msg = err.to_string().to_ascii_lowercase();
    if msg.contains("temporary failure") || msg.contains("try again") {
        return false;
    }
    msg.contains("name or service not known")
        || msg.contains("no address associated with hostname")
        || msg.contains("nodename nor servname")
        || msg.contains("name does not resolve")
        || msg.contains("no such host is known")
        || msg.contains("host not found")
        || msg.contains("no addresses resolved")
}

#[cfg(test)]
mod tests;
