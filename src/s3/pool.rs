//! Direct HTTP/1.1 + HTTP/2 connection pool over `hyper` + `tokio-rustls`.
//!
//! Designed specifically for high-throughput S3 listing and diffing:
//! - **Shared `rustls::ClientConfig`**: built once per run with native OS root
//!   certificates (`SSL_CERT_FILE`/`SSL_CERT_DIR` honored via `rustls-native-certs`),
//!   TLS 1.3 session resumption cache (`ClientSessionMemoryCache`), and ALPN
//!   `["h2", "http/1.1"]`.
//! - **Stale-while-revalidate `ArcSwap` DNS cache**: zero-alloc fast path for IP
//!   literals, single-flight cold resolution, 30s TTL with multi-IP VIP rotation,
//!   non-blocking background refresh with failure backoff, and Happy Eyeballs
//!   bounded connect deadlines.
//! - **Protocol-aware pooling**:
//!   - **HTTP/2**: true 4 MiB stream window + 32 MiB connection window, true
//!     Body-EOF in-flight tracking, thread-local P2C least-loaded routing,
//!     automatic closed-connection pruning, single-flight cold dial, and smooth
//!     background scale-out up to 16 parallel TCP/H2 connections.
//!   - **HTTP/1.1**: per-origin `VecDeque` LIFO idle pool with front-side
//!     expired/closed eviction, `TCP_NODELAY`, 55s idle TTL (under 60s NAT
//!     timeouts), EOF-only return-to-pool, and idempotent-only retry on stale
//!     keep-alive EOF.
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
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

const DNS_TTL: Duration = Duration::from_secs(30);
const DNS_REFRESH_BACKOFF: Duration = Duration::from_secs(15);
/// Keep idle H1 sockets under common 60s cloud NAT / load-balancer idle timeouts.
const H1_IDLE_TTL: Duration = Duration::from_secs(55);
const H1_MAX_IDLE_PER_ORIGIN: usize = 256;
const H2_MAX_CONNS_PER_ORIGIN: usize = 16;
const H2_TARGET_STREAMS_PER_CONN: usize = 32;
const H2_INITIAL_STREAM_WINDOW: u32 = 4 * 1024 * 1024;
const H2_INITIAL_CONN_WINDOW: u32 = 32 * 1024 * 1024;
const H2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(20);

const PROTO_UNKNOWN: u8 = 0;
const PROTO_H1_ONLY: u8 = 1;
const PROTO_H2: u8 = 2;

thread_local! {
    static LOCAL_P2C_RNG: Cell<u64> = const { Cell::new(0x9e37_79b9_7f4a_7c15) };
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

#[inline]
fn is_idempotent(method: &Method) -> bool {
    matches!(
        *method,
        Method::GET | Method::HEAD | Method::PUT | Method::DELETE
    )
}

/// Transport-level error from the direct HTTP pool.
#[derive(Debug)]
pub enum TransportError {
    ConnectTimeout(String),
    Connect(std::io::Error),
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
            TransportError::ConnectTimeout(m) => f.write_str(m),
            TransportError::Connect(e) => write!(f, "connection error: {e}"),
            TransportError::Tls(m) => write!(f, "TLS error: {m}"),
            TransportError::ProxyConfig(m) => write!(f, "proxy error: {m}"),
            TransportError::Proxy(m) => write!(f, "proxy error: {m}"),
            TransportError::Http(m) => write!(f, "HTTP transport error: {m}"),
        }
    }
}

impl TransportError {
    pub fn is_timeout(&self) -> bool {
        matches!(self, TransportError::ConnectTimeout(_))
    }

    pub fn is_connect_io(&self) -> bool {
        matches!(self, TransportError::Connect(_))
    }
}

// ── Shared TLS configuration ───────────────────────────────

fn build_tls_config(alpn_protocols: Vec<Vec<u8>>) -> Arc<rustls::ClientConfig> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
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

// ── Stale-while-revalidate DNS cache ───────────────────────

#[derive(Debug)]
struct DnsEntry {
    addrs: Vec<IpAddr>,
    expires_at: Instant,
    cursor: AtomicUsize,
    /// Shared across `note_failure` rotations so an in-flight background
    /// refresh always clears the live entry's flag when it completes.
    refreshing: Arc<AtomicBool>,
    next_retry_at: Arc<Mutex<Option<Instant>>>,
}

#[derive(Clone)]
struct DnsCache {
    ttl: Duration,
    entries: Arc<ArcSwap<HashMap<String, Arc<DnsEntry>>>>,
    write_lock: Arc<Mutex<()>>,
    /// Single-flight cold lookup coordination so 64 cold workers don't spawn 64 `getaddrinfo` threads.
    cold_flight: Arc<tokio::sync::Mutex<()>>,
}

impl DnsCache {
    fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            entries: Arc::new(ArcSwap::from_pointee(HashMap::default())),
            write_lock: Arc::new(Mutex::new(())),
            cold_flight: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    async fn resolve(&self, host: &str) -> Result<Vec<IpAddr>, std::io::Error> {
        let trimmed = host
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(host);
        if let Ok(ip) = trimmed.parse::<IpAddr>() {
            return Ok(vec![ip]);
        }

        let now = Instant::now();
        if let Some(entry) = self.entries.load().get(host) {
            let addrs = rotate_ips(&entry.addrs, &entry.cursor);
            let retry_ok = entry
                .next_retry_at
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_none_or(|t| now >= t);
            if now >= entry.expires_at && retry_ok && !entry.refreshing.swap(true, Ordering::AcqRel)
            {
                let this = self.clone();
                let host_owned = host.to_string();
                let refreshing = Arc::clone(&entry.refreshing);
                let next_retry_at = Arc::clone(&entry.next_retry_at);
                tokio::spawn(async move {
                    match blocking_lookup(host_owned.clone()).await {
                        Ok(fresh) => {
                            this.store(host_owned, fresh);
                        }
                        Err(_) => {
                            *next_retry_at.lock().unwrap_or_else(|e| e.into_inner()) =
                                Some(Instant::now() + DNS_REFRESH_BACKOFF);
                        }
                    }
                    refreshing.store(false, Ordering::Release);
                });
            }
            return Ok(addrs);
        }

        // Single-flight cold lookup.
        let _flight = self.cold_flight.lock().await;
        if let Some(entry) = self.entries.load().get(host) {
            return Ok(rotate_ips(&entry.addrs, &entry.cursor));
        }
        let fresh = blocking_lookup(host.to_string()).await?;
        let rotated = self.store(host.to_string(), fresh);
        Ok(rotated)
    }

    fn store(&self, host: String, addrs: Vec<IpAddr>) -> Vec<IpAddr> {
        let interleaved = interleave_ip_families(addrs);
        let _guard = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let old = self.entries.load();
        let start = old
            .get(&host)
            .map_or(0, |e| e.cursor.load(Ordering::Relaxed));
        let entry = Arc::new(DnsEntry {
            addrs: interleaved,
            expires_at: Instant::now() + self.ttl,
            cursor: AtomicUsize::new(start),
            refreshing: Arc::new(AtomicBool::new(false)),
            next_retry_at: Arc::new(Mutex::new(None)),
        });
        let out = rotate_ips(&entry.addrs, &entry.cursor);
        let mut next = (**old).clone();
        next.insert(host, entry);
        self.entries.store(Arc::new(next));
        out
    }

    /// Move a failed IP to the back of the rotation so subsequent connects prefer healthy VIPs.
    fn note_failure(&self, host: &str, bad_ip: IpAddr) {
        let _guard = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let old = self.entries.load();
        let Some(entry) = old.get(host) else { return };
        if entry.addrs.len() <= 1 || entry.addrs.last() == Some(&bad_ip) {
            return;
        }
        let mut addrs = entry.addrs.clone();
        if let Some(pos) = addrs.iter().position(|&ip| ip == bad_ip) {
            addrs.remove(pos);
            addrs.push(bad_ip);
            let mut next = (**old).clone();
            next.insert(
                host.to_string(),
                Arc::new(DnsEntry {
                    addrs,
                    expires_at: entry.expires_at,
                    cursor: AtomicUsize::new(0),
                    refreshing: Arc::clone(&entry.refreshing),
                    next_retry_at: Arc::clone(&entry.next_retry_at),
                }),
            );
            self.entries.store(Arc::new(next));
        }
    }
}

/// Interleave IPv4 and IPv6 addresses (RFC 8305 style) so a blackholed address
/// family never blocks all attempts before trying the other family.
fn interleave_ip_families(addrs: Vec<IpAddr>) -> Vec<IpAddr> {
    let mut v4 = Vec::with_capacity(addrs.len());
    let mut v6 = Vec::with_capacity(addrs.len());
    for ip in addrs {
        if ip.is_ipv4() {
            v4.push(ip);
        } else {
            v6.push(ip);
        }
    }
    if v4.is_empty() {
        return v6;
    }
    if v6.is_empty() {
        return v4;
    }
    let mut out = Vec::with_capacity(v4.len() + v6.len());
    let mut i4 = v4.into_iter();
    let mut i6 = v6.into_iter();
    loop {
        let a = i4.next();
        let b = i6.next();
        if let Some(ip) = a {
            out.push(ip);
        }
        if let Some(ip) = b {
            out.push(ip);
        }
        if a.is_none() && b.is_none() {
            break;
        }
    }
    out
}

fn rotate_ips(addrs: &[IpAddr], cursor: &AtomicUsize) -> Vec<IpAddr> {
    let mut out = addrs.to_vec();
    if out.len() > 1 {
        let shift = cursor.fetch_add(1, Ordering::Relaxed) % out.len();
        out.rotate_left(shift);
    }
    out
}

async fn blocking_lookup(host: String) -> Result<Vec<IpAddr>, std::io::Error> {
    tokio::task::spawn_blocking(move || {
        let iter = (host.as_str(), 0u16).to_socket_addrs()?;
        let mut addrs = Vec::new();
        for addr in iter {
            let ip = addr.ip();
            if !addrs.contains(&ip) {
                addrs.push(ip);
            }
        }
        if addrs.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("no addresses resolved for {host}"),
            ));
        }
        Ok(addrs)
    })
    .await
    .map_err(|e| std::io::Error::other(format!("DNS task failed: {e}")))?
}

// ── Per-origin HTTP/1.1 + HTTP/2 pool ──────────────────────

type OriginKey = (&'static str, String, u16);

struct H1Conn {
    sender: http1::SendRequest<Full<Bytes>>,
    last_used: Instant,
}

struct H2Conn {
    sender: http2::SendRequest<Full<Bytes>>,
    in_flight: Arc<AtomicUsize>,
}

/// Decrements an HTTP/2 connection's in-flight stream counter when the
/// response body hits EOF or is dropped.
struct H2InFlightGuard {
    counter: Arc<AtomicUsize>,
}

impl Drop for H2InFlightGuard {
    #[inline]
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

/// RAII guard guaranteeing `h2_connecting` resets even if a spawned scale-out task cancels/panics.
struct ResetBoolGuard {
    flag: Arc<OriginPool>,
}

impl Drop for ResetBoolGuard {
    fn drop(&mut self) {
        self.flag.h2_connecting.store(false, Ordering::Release);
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
    h2_connecting: AtomicBool,
    /// Single-flight lock for the very first HTTPS ALPN probe so 64 cold workers
    /// don't stampede 64 redundant TCP+TLS handshakes on an H2 origin.
    cold_dial_lock: tokio::sync::Mutex<()>,
    /// Negotiated protocol memory: `PROTO_UNKNOWN` | `PROTO_H1_ONLY` | `PROTO_H2`.
    protocol: AtomicU8,
}

impl std::fmt::Debug for OriginPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OriginPool")
            .field("protocol", &self.protocol.load(Ordering::Relaxed))
            .finish()
    }
}

impl OriginPool {
    fn new() -> Self {
        Self {
            h1_idle: Mutex::new(VecDeque::new()),
            h2_conns: ArcSwap::from_pointee(Vec::new()),
            h2_write_lock: Mutex::new(()),
            h2_connecting: AtomicBool::new(false),
            cold_dial_lock: tokio::sync::Mutex::new(()),
            protocol: AtomicU8::new(PROTO_UNKNOWN),
        }
    }

    fn take_h1(&self) -> Option<H1Conn> {
        let now = Instant::now();
        let mut deque = self.h1_idle.lock().unwrap_or_else(|e| e.into_inner());
        // Evict stale/closed entries sitting at the cold front so dead sockets
        // never clog the pool or waste FDs.
        while let Some(front) = deque.front() {
            if now.duration_since(front.last_used) > H1_IDLE_TTL || front.sender.is_closed() {
                deque.pop_front();
            } else {
                break;
            }
        }
        while let Some(conn) = deque.pop_back() {
            if now.duration_since(conn.last_used) <= H1_IDLE_TTL && !conn.sender.is_closed() {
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
        let mut deque = self.h1_idle.lock().unwrap_or_else(|e| e.into_inner());
        // Evict expired/closed front entries before checking the cap so healthy
        // sockets are never dropped behind stale ones.
        while let Some(front) = deque.front() {
            if now.duration_since(front.last_used) > H1_IDLE_TTL || front.sender.is_closed() {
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
        self.pick_h2_excluding(None)
    }

    fn pick_h2_excluding(&self, exclude: Option<&Arc<H2Conn>>) -> (Option<Arc<H2Conn>>, bool) {
        let is_excluded = |c: &Arc<H2Conn>| exclude.is_some_and(|ex| Arc::ptr_eq(c, ex));
        let (pick, need_prune, should_scale) = {
            let guard = self.h2_conns.load();
            let n = guard.len();
            if n == 0 {
                return (None, false);
            }
            let (pick, saw_closed) = if n == 1 {
                let c = &guard[0];
                let closed = c.sender.is_closed();
                if is_excluded(c) {
                    drop(guard);
                    if closed {
                        self.prune_closed_h2();
                    }
                    return (None, false);
                }
                (Arc::clone(c), closed)
            } else {
                let seed = next_p2c_seed();
                let a = (seed as usize) % n;
                let b = ((seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 32) as usize) % n;
                let b = if b == a { (a + 1) % n } else { b };
                let ca = &guard[a];
                let cb = &guard[b];
                let closed_a = ca.sender.is_closed();
                let closed_b = cb.sender.is_closed();
                let skip_a = closed_a || is_excluded(ca);
                let skip_b = closed_b || is_excluded(cb);
                if skip_a && !skip_b {
                    (Arc::clone(cb), closed_a)
                } else if skip_b && !skip_a {
                    (Arc::clone(ca), closed_b)
                } else if skip_a && skip_b {
                    match guard
                        .iter()
                        .find(|c| !c.sender.is_closed() && !is_excluded(c))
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
            let live_est = if saw_closed { n.saturating_sub(1) } else { n };
            let load = pick.in_flight.load(Ordering::Relaxed);
            let should_scale =
                load >= H2_TARGET_STREAMS_PER_CONN && live_est < H2_MAX_CONNS_PER_ORIGIN;
            (pick, saw_closed, should_scale)
        };
        if need_prune {
            self.prune_closed_h2();
        }
        if pick.sender.is_closed() || is_excluded(&pick) {
            let guard = self.h2_conns.load();
            if let Some(live) = guard
                .iter()
                .find(|c| !c.sender.is_closed() && !is_excluded(c))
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
            .filter(|c| !c.sender.is_closed())
            .cloned()
            .collect();
        if next.len() < H2_MAX_CONNS_PER_ORIGIN {
            next.push(conn);
        }
        self.h2_conns.store(Arc::new(next));
    }

    fn prune_closed_h2(&self) {
        let _guard = self.h2_write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let old = self.h2_conns.load();
        if !old.iter().any(|c| c.sender.is_closed()) {
            return;
        }
        let next: Vec<Arc<H2Conn>> = old
            .iter()
            .filter(|c| !c.sender.is_closed())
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
    /// rejected a dead idle socket): safe to retry for ALL methods including POST.
    PreSend,
    /// Failed after sending (`REFUSED_STREAM`, `GOAWAY`, or stale H1 EOF):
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

/// Shared HTTP/1.1 + HTTP/2 transport for an entire `s3tl` run.
#[derive(Clone)]
pub struct S3Transport {
    inner: Arc<S3TransportInner>,
}

struct S3TransportInner {
    dns: DnsCache,
    /// Origin TLS connector (ALPN `h2`, `http/1.1`).
    tls: TlsConnector,
    /// HTTPS proxy TLS connector (ALPN `http/1.1` only, since proxy tunnels and
    /// absolute-URI forwarding speak HTTP/1.1).
    tls_h1: TlsConnector,
    proxy: ProxyMatcher,
    connect_timeout: Duration,
    pools: RwLock<HashMap<OriginKey, Arc<OriginPool>>>,
}

impl std::fmt::Debug for S3Transport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Transport")
            .field("connect_timeout", &self.inner.connect_timeout)
            .finish()
    }
}

impl S3Transport {
    pub fn new(connect_timeout: Duration) -> Self {
        let tls_cfg = build_tls_config(vec![b"h2".to_vec(), b"http/1.1".to_vec()]);
        let tls_h1_cfg = build_tls_config(vec![b"http/1.1".to_vec()]);
        Self {
            inner: Arc::new(S3TransportInner {
                dns: DnsCache::new(DNS_TTL),
                tls: TlsConnector::from(tls_cfg),
                tls_h1: TlsConnector::from(tls_h1_cfg),
                proxy: ProxyMatcher::from_env(),
                connect_timeout,
                pools: RwLock::new(HashMap::default()),
            }),
        }
    }

    /// Return the proxy URL (`scheme://host[:port]`, no credentials) that this
    /// transport would route `url` through, for `s3tl check`.
    pub fn proxy_display_for_url(url: &str) -> Option<String> {
        let uri: Uri = url.parse().ok()?;
        if env_no_proxy_bypass(&uri) {
            return None;
        }
        let intercept = ProxyMatcher::from_env().intercept(&uri)?;
        let proxy = intercept.uri();
        let host = proxy.host()?;
        let scheme = proxy.scheme_str().unwrap_or("http");
        Some(match proxy.port_u16() {
            Some(port) => format!("{scheme}://{host}:{port}"),
            None => format!("{scheme}://{host}"),
        })
    }

    /// Pre-resolve the proxy decision for an origin once per `S3Client`.
    pub fn proxy_for_origin(&self, scheme: &'static str, host_header: &str) -> Option<Intercept> {
        let probe_uri: Uri = format!("{scheme}://{host_header}/").parse().ok()?;
        if env_no_proxy_bypass(&probe_uri) {
            return None;
        }
        self.inner.proxy.intercept(&probe_uri)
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
        let mut guard = self.inner.pools.write().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            guard
                .entry((scheme, host.to_string(), port))
                .or_insert_with(|| Arc::new(OriginPool::new())),
        )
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

        let can_retry_post_send = is_idempotent(&method);
        let proto = pool.protocol.load(Ordering::Acquire);

        // 1. Fast path: existing HTTP/2 pool (skipped completely on HTTP and H1-only origins!).
        if scheme == "https" && proto != PROTO_H1_ONLY {
            let (maybe_h2, should_scale) = pool.pick_h2();
            // IMPORTANT: evaluate `maybe_h2.is_some()` BEFORE swapping `h2_connecting`
            // so a cold pool never wedges `h2_connecting = true` forever.
            if maybe_h2.is_some()
                && should_scale
                && !pool.h2_connecting.swap(true, Ordering::AcqRel)
            {
                let this = self.clone();
                let pool_bg = Arc::clone(pool);
                let host_bg = host.to_string();
                let proxy_bg = proxy_intercept.cloned();
                tokio::spawn(async move {
                    let _guard = ResetBoolGuard {
                        flag: Arc::clone(&pool_bg),
                    };
                    if let Ok(EstablishedConn::H2(conn)) = this
                        .connect_origin("https", &host_bg, port, proxy_bg.as_ref())
                        .await
                    {
                        pool_bg.add_h2(conn);
                    }
                });
            }
            if let Some(h2) = maybe_h2 {
                let abs_uri = build_abs_uri(uri_scheme, authority, path_and_query)?;
                match send_on_h2(&h2, &method, &abs_uri, headers, body.clone()).await {
                    Ok(resp) => return Ok(resp),
                    Err((e, retry_kind))
                        if retry_kind.allowed(can_retry_post_send)
                            || (can_retry_post_send && h2.sender.is_closed()) =>
                    {
                        if h2.sender.is_closed() {
                            pool.prune_closed_h2();
                        }
                        log::debug!("H2 stream/conn reset ({e}); retrying");
                        // Try a *different* healthy pooled H2 connection before dialing a new socket.
                        if let (Some(h2_alt), _) = pool.pick_h2_excluding(Some(&h2)) {
                            match send_on_h2(&h2_alt, &method, &abs_uri, headers, body).await {
                                Ok(resp) => return Ok(resp),
                                Err((err, _)) => return Err(err),
                            }
                        }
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
                    Err((e, _)) => return Err(e),
                }
            }
        }

        // 2. Fast path: existing HTTP/1.1 idle connection (pre-send dead sockets
        // retry for all methods; post-send stale EOF retries only for idempotent).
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

        // 3. Single-flight dial for unknown HTTPS origins OR empty H2 pools
        // (after server GOAWAY/restart) so N concurrent workers don't stampede
        // N simultaneous TLS+H2 handshakes.
        if scheme == "https" && pool.protocol.load(Ordering::Acquire) != PROTO_H1_ONLY {
            let _cold_guard = pool.cold_dial_lock.lock().await;
            let p_after = pool.protocol.load(Ordering::Acquire);
            if p_after == PROTO_H2
                && let (Some(h2), _) = pool.pick_h2()
            {
                drop(_cold_guard);
                let abs_uri = build_abs_uri(uri_scheme, authority, path_and_query)?;
                return send_on_h2(&h2, &method, &abs_uri, headers, body)
                    .await
                    .map_err(|(e, _)| e);
            }
            if p_after != PROTO_H1_ONLY {
                let conn =
                    Box::pin(self.connect_origin(scheme, host, port, proxy_intercept)).await?;
                match conn {
                    EstablishedConn::H2(h2) => {
                        pool.add_h2(Arc::clone(&h2));
                        drop(_cold_guard);
                        let abs_uri = build_abs_uri(uri_scheme, authority, path_and_query)?;
                        return send_on_h2(&h2, &method, &abs_uri, headers, body)
                            .await
                            .map_err(|(e, _)| e);
                    }
                    EstablishedConn::H1(h1) => {
                        pool.protocol.store(PROTO_H1_ONLY, Ordering::Release);
                        drop(_cold_guard);
                        let target_uri = build_origin_uri(path_and_query)?;
                        return send_on_h1(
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
                        .map_err(|(e, _)| e);
                    }
                }
            }
        }

        // 4. Establish a fresh connection.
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
        match self
            .connect_origin(scheme, host, port, proxy_intercept)
            .await?
        {
            EstablishedConn::H2(h2) => {
                pool.add_h2(Arc::clone(&h2));
                let abs_uri = build_abs_uri(uri_scheme, authority, path_and_query)?;
                send_on_h2(&h2, &method, &abs_uri, headers, body)
                    .await
                    .map_err(|(e, _)| e)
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

    /// Convenience entrypoint when the caller has not pre-bound an [`OriginPool`].
    #[allow(clippy::too_many_arguments)]
    pub async fn send(
        &self,
        scheme: &'static str,
        host: &str,
        port: u16,
        host_header: &str,
        method: Method,
        path_and_query: &str,
        headers: HeaderMap,
        body: Bytes,
    ) -> Result<RawResponse, TransportError> {
        let pool = self.origin_pool(scheme, host, port);
        let proxy_intercept = self.proxy_for_origin(scheme, host_header);
        let uri_scheme = if scheme == "https" {
            Scheme::HTTPS
        } else {
            Scheme::HTTP
        };
        let authority: Authority = host_header
            .parse()
            .map_err(|e| TransportError::Http(format!("invalid authority '{host_header}': {e}")))?;
        let host_header_value = HeaderValue::from_str(host_header).map_err(|e| {
            TransportError::Http(format!("invalid host header '{host_header}': {e}"))
        })?;
        let pq: PathAndQuery = path_and_query
            .parse()
            .map_err(|e| TransportError::Http(format!("invalid target '{path_and_query}': {e}")))?;
        let mut header_vec: Vec<(HeaderName, HeaderValue)> = Vec::with_capacity(headers.len());
        let mut last_name: Option<HeaderName> = None;
        for (name, value) in headers {
            let name = match name {
                Some(n) => {
                    last_name = Some(n.clone());
                    n
                }
                None => last_name.clone().expect("first header has name"),
            };
            if name != http::header::HOST {
                header_vec.push((name, value));
            }
        }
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
            &pq,
            &header_vec,
            body,
        )
        .await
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

        let stream = self.connect_tcp(proxy_host, proxy_port).await?;
        let h1 = if proxy_scheme == "https" {
            let tls = self
                .handshake_tls_with(&self.inner.tls_h1, proxy_host, proxy_port, stream)
                .await?;
            handshake_h1(tls).await?
        } else {
            handshake_h1(stream).await?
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

    async fn connect_origin(
        &self,
        scheme: &'static str,
        host: &str,
        port: u16,
        proxy: Option<&Intercept>,
    ) -> Result<EstablishedConn, TransportError> {
        if scheme == "https"
            && let Some(intercept) = proxy
        {
            let (proxy_scheme, proxy_host, proxy_port) = parse_proxy_target(intercept)?;
            let tcp = self.connect_tcp(proxy_host, proxy_port).await?;
            if proxy_scheme == "https" {
                let mut proxy_tls = self
                    .handshake_tls_with(&self.inner.tls_h1, proxy_host, proxy_port, tcp)
                    .await?;
                perform_http_connect(
                    &mut proxy_tls,
                    intercept,
                    host,
                    port,
                    self.inner.connect_timeout,
                )
                .await?;
                let inner_tls = self.handshake_tls(host, port, proxy_tls).await?;
                return finish_https_alpn(inner_tls).await;
            }
            let mut tcp = tcp;
            perform_http_connect(&mut tcp, intercept, host, port, self.inner.connect_timeout)
                .await?;
            let tls_stream = self.handshake_tls(host, port, tcp).await?;
            return finish_https_alpn(tls_stream).await;
        }

        let tcp = self.connect_tcp(host, port).await?;
        if scheme == "http" {
            return Ok(EstablishedConn::H1(handshake_h1(tcp).await?));
        }

        let tls_stream = self.handshake_tls(host, port, tcp).await?;
        finish_https_alpn(tls_stream).await
    }

    async fn handshake_tls<S>(
        &self,
        host: &str,
        port: u16,
        stream: S,
    ) -> Result<tokio_rustls::client::TlsStream<S>, TransportError>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        self.handshake_tls_with(&self.inner.tls, host, port, stream)
            .await
    }

    async fn handshake_tls_with<S>(
        &self,
        connector: &TlsConnector,
        host: &str,
        port: u16,
        stream: S,
    ) -> Result<tokio_rustls::client::TlsStream<S>, TransportError>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let bare_host = strip_ipv6_brackets(host);
        let server_name = ServerName::try_from(bare_host.to_string())
            .map_err(|_| TransportError::Tls(format!("invalid TLS server name '{host}'")))?;
        tokio::time::timeout(
            self.inner.connect_timeout,
            connector.connect(server_name, stream),
        )
        .await
        .map_err(|_| {
            TransportError::ConnectTimeout(format!("TLS handshake to {host}:{port} timed out"))
        })?
        .map_err(|e| TransportError::Tls(e.to_string()))
    }

    async fn connect_tcp(&self, host: &str, port: u16) -> Result<TcpStream, TransportError> {
        const HAPPY_EYEBALLS_STAGGER: Duration = Duration::from_millis(250);

        let total_budget = self.inner.connect_timeout;
        let deadline = tokio::time::Instant::now() + total_budget;

        let addrs = tokio::time::timeout(total_budget, self.inner.dns.resolve(host))
            .await
            .map_err(|_| {
                TransportError::ConnectTimeout(format!("DNS lookup for {host} timed out"))
            })?
            .map_err(TransportError::Connect)?;

        if addrs.is_empty() {
            return Err(TransportError::ConnectTimeout(format!(
                "DNS lookup for {host} returned no addresses"
            )));
        }

        // Fast path for single IP (common on loopback / custom endpoints).
        if addrs.len() == 1 {
            let ip = addrs[0];
            let sock = SocketAddr::new(ip, port);
            return match tokio::time::timeout_at(deadline, TcpStream::connect(sock)).await {
                Ok(Ok(stream)) => {
                    configure_tcp_socket(&stream);
                    Ok(stream)
                }
                Ok(Err(e)) => {
                    self.inner.dns.note_failure(host, ip);
                    Err(TransportError::Connect(e))
                }
                Err(_) => {
                    self.inner.dns.note_failure(host, ip);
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
        let mut in_flight: futures::stream::FuturesUnordered<
            std::pin::Pin<
                Box<dyn std::future::Future<Output = (IpAddr, std::io::Result<TcpStream>)> + Send>,
            >,
        > = futures::stream::FuturesUnordered::new();

        let push_next = |iter: &mut std::vec::IntoIter<IpAddr>,
                         pending_ips: &mut Vec<IpAddr>,
                         in_flight: &mut futures::stream::FuturesUnordered<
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
            match tokio::time::timeout_at(wait_until, futures::StreamExt::next(&mut in_flight))
                .await
            {
                Ok(Some((_ip, Ok(stream)))) => {
                    configure_tcp_socket(&stream);
                    return Ok(stream);
                }
                Ok(Some((ip, Err(e)))) => {
                    pending_ips.retain(|&p| p != ip);
                    self.inner.dns.note_failure(host, ip);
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
                            self.inner.dns.note_failure(host, hung_ip);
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

#[inline]
fn strip_ipv6_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host)
}

/// Extra `NO_PROXY` / `no_proxy` bypass checks for cases that `hyper-util`'s
/// `NoProxy` misses for IP-literal endpoints: wildcard `*` and bracketed IPv6
/// literals like `[::1]` or `[::1]:9000`.
fn env_no_proxy_bypass(uri: &Uri) -> bool {
    let raw = std::env::var("NO_PROXY")
        .or_else(|_| std::env::var("no_proxy"))
        .unwrap_or_default();
    no_proxy_matches(&raw, uri)
}

fn no_proxy_matches(raw: &str, uri: &Uri) -> bool {
    if raw.is_empty() {
        return false;
    }
    let Some(uri_host) = uri.host() else {
        return false;
    };
    let target_host = strip_ipv6_brackets(uri_host);
    let target_port = uri.port_u16().unwrap_or_else(|| {
        if uri.scheme_str() == Some("https") {
            443
        } else {
            80
        }
    });
    for entry in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if entry == "*" {
            return true;
        }
        // Split optional `:port`, handling bracketed IPv6 `[::1]:port` cleanly.
        let (entry_host, entry_port) = if let Some(rest) = entry.strip_prefix('[') {
            match rest.split_once(']') {
                Some((h, after)) => {
                    let p = after.strip_prefix(':').and_then(|s| s.parse::<u16>().ok());
                    (h, p)
                }
                None => continue,
            }
        } else if entry.matches(':').count() == 1 {
            match entry.split_once(':') {
                Some((h, p)) => (h, p.parse::<u16>().ok()),
                None => (entry, None),
            }
        } else {
            (entry, None)
        };
        if let Some(p) = entry_port
            && p != target_port
        {
            continue;
        }
        if entry_host.eq_ignore_ascii_case(target_host) {
            return true;
        }
        // Also compare canonical IpAddr equality (e.g. `0:0:0:0:0:0:0:1` vs `::1`).
        if let (Ok(a), Ok(b)) = (entry_host.parse::<IpAddr>(), target_host.parse::<IpAddr>())
            && a == b
        {
            return true;
        }
    }
    false
}

fn parse_proxy_target(intercept: &Intercept) -> Result<(&'static str, &str, u16), TransportError> {
    let proxy_uri = intercept.uri();
    let scheme = match proxy_uri.scheme_str() {
        None => "http",
        Some(s) if s.eq_ignore_ascii_case("http") => "http",
        Some(s) if s.eq_ignore_ascii_case("https") => "https",
        Some(other) => {
            return Err(TransportError::ProxyConfig(format!(
                "unsupported proxy scheme '{other}' (only http:// and https:// proxies are supported)"
            )));
        }
    };
    let host = proxy_uri
        .host()
        .map(strip_ipv6_brackets)
        .filter(|h| !h.is_empty())
        .ok_or_else(|| TransportError::ProxyConfig("proxy URI missing host".into()))?;
    let default_port = if scheme == "https" { 443 } else { 80 };
    let port = proxy_uri.port_u16().unwrap_or(default_port);
    Ok((scheme, host, port))
}

/// Issue an HTTP `CONNECT` tunnel handshake over `stream`, reading strictly up
/// to `\r\n\r\n` (never consuming subsequent TLS bytes from `stream`).
async fn perform_http_connect<S>(
    stream: &mut S,
    intercept: &Intercept,
    target_host: &str,
    target_port: u16,
    timeout: Duration,
) -> Result<(), TransportError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let authority = if target_host.contains(':') {
        format!("[{target_host}]:{target_port}")
    } else {
        format!("{target_host}:{target_port}")
    };
    let mut req = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
    if let Some(auth) = intercept.basic_auth()
        && let Ok(auth_str) = auth.to_str()
    {
        req.push_str("Proxy-Authorization: ");
        req.push_str(auth_str);
        req.push_str("\r\n");
    }
    req.push_str("\r\n");

    tokio::time::timeout(timeout, async {
        stream
            .write_all(req.as_bytes())
            .await
            .map_err(TransportError::Connect)?;
        stream.flush().await.map_err(TransportError::Connect)?;

        // Read 1 byte at a time so zero post-header TLS bytes are over-read.
        let mut resp = Vec::with_capacity(128);
        let mut byte = [0u8; 1];
        loop {
            let n = stream
                .read(&mut byte)
                .await
                .map_err(TransportError::Connect)?;
            if n == 0 {
                return Err(TransportError::Proxy(
                    "proxy closed connection during CONNECT".into(),
                ));
            }
            resp.push(byte[0]);
            if resp.len() >= 4 && &resp[resp.len() - 4..] == b"\r\n\r\n" {
                break;
            }
            if resp.len() > 16 * 1024 {
                return Err(TransportError::Proxy(
                    "proxy CONNECT response headers exceeded 16 KiB".into(),
                ));
            }
        }
        let status_line = resp.split(|&b| b == b'\n').next().unwrap_or_default();
        let status_str = String::from_utf8_lossy(status_line);
        let code = status_str
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(0);
        if !(200..300).contains(&code) {
            let msg = format!(
                "proxy CONNECT rejected with status {code}: {}",
                status_str.trim()
            );
            if matches!(code, 401 | 403 | 407) {
                return Err(TransportError::ProxyConfig(msg));
            }
            return Err(TransportError::Proxy(msg));
        }
        Ok(())
    })
    .await
    .map_err(|_| TransportError::ConnectTimeout("proxy CONNECT timed out".into()))?
}

async fn finish_https_alpn<S>(
    tls_stream: tokio_rustls::client::TlsStream<S>,
) -> Result<EstablishedConn, TransportError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let negotiated_h2 = tls_stream.get_ref().1.alpn_protocol() == Some(b"h2");
    if negotiated_h2 {
        Ok(EstablishedConn::H2(handshake_h2(tls_stream).await?))
    } else {
        Ok(EstablishedConn::H1(handshake_h1(tls_stream).await?))
    }
}

async fn handshake_h1<S>(stream: S) -> Result<H1Conn, TransportError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (sender, conn) = http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| TransportError::Http(format!("HTTP/1.1 handshake failed: {e}")))?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(H1Conn {
        sender,
        last_used: Instant::now(),
    })
}

async fn handshake_h2<S>(stream: S) -> Result<Arc<H2Conn>, TransportError>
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
        in_flight: Arc::new(AtomicUsize::new(0)),
    }))
}

fn check_http_proxy_response(resp: RawResponse) -> Result<RawResponse, TransportError> {
    if resp.status == http::StatusCode::PROXY_AUTHENTICATION_REQUIRED {
        return Err(TransportError::ProxyConfig(
            "HTTP proxy requires authentication (HTTP 407)".to_string(),
        ));
    }
    Ok(resp)
}

#[inline]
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
        if is_h2 && *name == http::header::HOST {
            continue;
        }
        if *name == http::header::CONTENT_LENGTH {
            has_cl = true;
        }
        map.insert(name.clone(), value.clone());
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

async fn send_on_h2(
    h2: &Arc<H2Conn>,
    method: &Method,
    abs_uri: &Uri,
    headers: &[(HeaderName, HeaderValue)],
    body: Bytes,
) -> Result<RawResponse, (TransportError, StaleRetry)> {
    // Increment BEFORE sending; RAII guard decrements ONLY on response body EOF/drop.
    h2.in_flight.fetch_add(1, Ordering::AcqRel);
    let guard = H2InFlightGuard {
        counter: Arc::clone(&h2.in_flight),
    };

    let mut sender = h2.sender.clone();
    if let Err(e) = sender.ready().await {
        return Err((TransportError::Http(e.to_string()), StaleRetry::PreSend));
    }

    let req = build_http_request(method, abs_uri, None, None, headers, body)
        .map_err(|e| (e, StaleRetry::None))?;
    let resp = sender.send_request(req).await.map_err(|e| {
        let msg = e.to_string();
        let retry = if e.is_closed()
            || e.is_canceled()
            || msg.contains("REFUSED_STREAM")
            || msg.contains("GOAWAY")
        {
            StaleRetry::PostSend
        } else {
            StaleRetry::None
        };
        (TransportError::Http(msg), retry)
    })?;
    let (parts, incoming) = resp.into_parts();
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
        return Err((TransportError::Http(e.to_string()), StaleRetry::PreSend));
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
    match h1.sender.send_request(req).await {
        Ok(resp) => {
            let (parts, incoming) = resp.into_parts();
            let mut body = PooledBody {
                inner: incoming,
                state: PooledBodyState::H1 {
                    conn: Some(h1),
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
        Err(e) => {
            let retry = if e.is_incomplete_message() || e.is_closed() || e.is_canceled() {
                StaleRetry::PostSend
            } else {
                StaleRetry::None
            };
            Err((TransportError::Http(e.to_string()), retry))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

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
        assert_eq!(after.addrs, vec![ip2, ip1]);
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

        let h2 = handshake_h2(client_io)
            .await
            .expect("HTTP/2 handshake with TokioTimer must succeed");
        let uri: Uri = "https://example.test/ping".parse().unwrap();
        let resp = send_on_h2(&h2, &Method::GET, &uri, &[], Bytes::new())
            .await
            .expect("HTTP/2 GET must succeed");
        assert_eq!(resp.status, StatusCode::OK);
        let bytes = resp.body.collect().await.unwrap().to_bytes();
        assert_eq!(&bytes[..], b"ok");
        assert_eq!(h2.in_flight.load(Ordering::Acquire), 0);
        server.await.unwrap();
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
        assert!(no_proxy_matches("0:0:0:0:0:0:0:1", &v6_80));
        assert!(!no_proxy_matches("127.0.0.1", &v6_9000));
    }
}
