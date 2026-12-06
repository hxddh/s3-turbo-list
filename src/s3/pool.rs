//! Direct HTTP/1.1 + HTTP/2 connection pool over `hyper` + `tokio-rustls`.
//!
//! Designed specifically for high-throughput S3 listing and diffing:
//! - **Shared `rustls::ClientConfig`**: built once per run with native OS root
//!   certificates (`SSL_CERT_FILE`/`SSL_CERT_DIR` honored via `rustls-native-certs`),
//!   TLS 1.3 session resumption cache (`ClientSessionMemoryCache`), and ALPN
//!   `["h2", "http/1.1"]`.
//! - **Stale-while-revalidate `ArcSwap` DNS cache**: zero-alloc fast path for IP
//!   literals, 30s TTL with round-robin multi-IP VIP rotation, non-blocking
//!   background refresh, and failed-IP deprioritization.
//! - **Protocol-aware pooling**:
//!   - **HTTP/2**: 4 MiB stream window + 32 MiB connection window + adaptive
//!     window, true Body-EOF in-flight tracking (never releases a slot until the
//!     entire response body drains), Power-of-Two-Choices (P2C) least-loaded
//!     routing, and smooth scale-out up to 16 parallel TCP/H2 connections.
//!   - **HTTP/1.1**: unified LIFO idle stack per origin with `TCP_NODELAY`,
//!     stale-connection pruning, EOF-only return-to-pool, and automatic single
//!     retry on stale keep-alive EOF before the server responds.
//! - **Environment proxy support**: `HTTP_PROXY` / `HTTPS_PROXY` / `ALL_PROXY`
//!   / `NO_PROXY` via `hyper-util`'s env matcher, including plain HTTP
//!   absolute-form forwarding, HTTPS `CONNECT` tunnels, and `Proxy-Authorization`.

use arc_swap::ArcSwap;
use bytes::Bytes;
use foldhash::HashMap;
use http::{HeaderMap, HeaderValue, Method, Request, StatusCode, Uri};
use http_body::{Body, Frame};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::client::conn::{http1, http2};
use hyper_util::client::proxy::matcher::{Intercept, Matcher as ProxyMatcher};
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls::client::ClientSessionMemoryCache;
use rustls_pki_types::ServerName;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

const DNS_TTL: Duration = Duration::from_secs(30);
const H1_IDLE_TTL: Duration = Duration::from_secs(90);
const H1_MAX_IDLE_PER_ORIGIN: usize = 256;
const H2_MAX_CONNS_PER_ORIGIN: usize = 16;
const H2_TARGET_STREAMS_PER_CONN: usize = 32;
const H2_INITIAL_STREAM_WINDOW: u32 = 4 * 1024 * 1024;
const H2_INITIAL_CONN_WINDOW: u32 = 32 * 1024 * 1024;
const H2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(20);

/// Transport-level error from the direct HTTP pool.
#[derive(Debug)]
pub enum TransportError {
    ConnectTimeout(String),
    Connect(std::io::Error),
    Tls(String),
    Proxy(String),
    Http(String),
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TransportError::ConnectTimeout(m) => f.write_str(m),
            TransportError::Connect(e) => write!(f, "connection error: {e}"),
            TransportError::Tls(m) => write!(f, "TLS error: {m}"),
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

fn build_tls_config() -> Arc<rustls::ClientConfig> {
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
    cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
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
    refreshing: AtomicBool,
}

#[derive(Clone)]
struct DnsCache {
    ttl: Duration,
    entries: Arc<ArcSwap<HashMap<String, Arc<DnsEntry>>>>,
    write_lock: Arc<Mutex<()>>,
}

impl DnsCache {
    fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            entries: Arc::new(ArcSwap::from_pointee(HashMap::default())),
            write_lock: Arc::new(Mutex::new(())),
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
        let map = self.entries.load();
        if let Some(entry) = map.get(host) {
            let addrs = rotate_ips(&entry.addrs, &entry.cursor);
            if now >= entry.expires_at && !entry.refreshing.swap(true, Ordering::AcqRel) {
                // Stale-while-revalidate: serve cached IPs immediately and refresh in background.
                let this = self.clone();
                let host_owned = host.to_string();
                let entry_ref = Arc::clone(entry);
                tokio::spawn(async move {
                    if let Ok(fresh) = blocking_lookup(host_owned.clone()).await {
                        this.store(host_owned, fresh);
                    }
                    entry_ref.refreshing.store(false, Ordering::Release);
                });
            }
            return Ok(addrs);
        }

        let fresh = blocking_lookup(host.to_string()).await?;
        let rotated = self.store(host.to_string(), fresh);
        Ok(rotated)
    }

    fn store(&self, host: String, addrs: Vec<IpAddr>) -> Vec<IpAddr> {
        let _guard = self.write_lock.lock().unwrap();
        let old = self.entries.load();
        let start = old
            .get(&host)
            .map_or(0, |e| e.cursor.load(Ordering::Relaxed));
        let entry = Arc::new(DnsEntry {
            addrs,
            expires_at: Instant::now() + self.ttl,
            cursor: AtomicUsize::new(start),
            refreshing: AtomicBool::new(false),
        });
        let out = rotate_ips(&entry.addrs, &entry.cursor);
        let mut next = (**old).clone();
        next.insert(host, entry);
        self.entries.store(Arc::new(next));
        out
    }

    /// Move a failed IP to the back of the rotation so subsequent connects prefer healthy VIPs.
    fn note_failure(&self, host: &str, bad_ip: IpAddr) {
        let _guard = self.write_lock.lock().unwrap();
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
                    refreshing: AtomicBool::new(false),
                }),
            );
            self.entries.store(Arc::new(next));
        }
    }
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
                // Clean body EOF: return H1 connection to idle pool.
                self.return_h1_if_clean();
            }
            Poll::Ready(Some(Ok(_))) if self.inner.is_end_stream() => {
                // Single-frame or empty body already at EOF.
                self.return_h1_if_clean();
            }
            Poll::Ready(Some(Err(_))) => {
                // Errored body: drop H1 connection without returning.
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

/// Response returned by [`S3Transport::send`].
pub struct RawResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: PooledBody,
}

struct OriginPool {
    h1_idle: Mutex<Vec<H1Conn>>,
    h2_conns: RwLock<Vec<Arc<H2Conn>>>,
    h2_connecting: AtomicBool,
    h2_rng: AtomicU64,
    /// Set once we observe ALPN `h2` on this origin so future requests prefer H2.
    prefers_h2: AtomicBool,
}

impl OriginPool {
    fn new() -> Self {
        Self {
            h1_idle: Mutex::new(Vec::new()),
            h2_conns: RwLock::new(Vec::new()),
            h2_connecting: AtomicBool::new(false),
            h2_rng: AtomicU64::new(0x9e37_79b9_7f4a_7c15),
            prefers_h2: AtomicBool::new(false),
        }
    }

    fn take_h1(&self) -> Option<H1Conn> {
        let now = Instant::now();
        let mut stack = self.h1_idle.lock().unwrap();
        while let Some(conn) = stack.pop() {
            if now.duration_since(conn.last_used) <= H1_IDLE_TTL && !conn.sender.is_closed() {
                return Some(conn);
            }
        }
        None
    }

    fn return_h1(&self, conn: H1Conn) {
        let mut stack = self.h1_idle.lock().unwrap();
        if stack.len() < H1_MAX_IDLE_PER_ORIGIN && !conn.sender.is_closed() {
            stack.push(conn);
        }
    }

    /// Pick an active H2 connection using Power-of-Two-Choices (P2C) least-loaded
    /// selection. Returns `(conn, should_spawn_more)`.
    fn pick_h2(&self) -> (Option<Arc<H2Conn>>, bool) {
        let guard = self.h2_conns.read().unwrap();
        let n = guard.len();
        if n == 0 {
            return (None, true);
        }
        let pick = if n == 1 {
            Arc::clone(&guard[0])
        } else {
            // Fast xorshift-like index pair for P2C without RNG locks.
            let seed = self.h2_rng.fetch_add(1, Ordering::Relaxed);
            let a = (seed as usize) % n;
            let b = ((seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 32) as usize) % n;
            let b = if b == a { (a + 1) % n } else { b };
            let ca = &guard[a];
            let cb = &guard[b];
            let closed_a = ca.sender.is_closed();
            let closed_b = cb.sender.is_closed();
            if closed_a && !closed_b {
                Arc::clone(cb)
            } else if (closed_b && !closed_a)
                || ca.in_flight.load(Ordering::Relaxed) <= cb.in_flight.load(Ordering::Relaxed)
            {
                Arc::clone(ca)
            } else {
                Arc::clone(cb)
            }
        };
        if pick.sender.is_closed() {
            drop(guard);
            self.prune_closed_h2();
            return (None, true);
        }
        let load = pick.in_flight.load(Ordering::Relaxed);
        let should_scale = load >= H2_TARGET_STREAMS_PER_CONN && n < H2_MAX_CONNS_PER_ORIGIN;
        (Some(pick), should_scale)
    }

    fn add_h2(&self, conn: Arc<H2Conn>) {
        self.prefers_h2.store(true, Ordering::Release);
        let mut guard = self.h2_conns.write().unwrap();
        guard.retain(|c| !c.sender.is_closed());
        if guard.len() < H2_MAX_CONNS_PER_ORIGIN {
            guard.push(conn);
        }
    }

    fn prune_closed_h2(&self) {
        let mut guard = self.h2_conns.write().unwrap();
        guard.retain(|c| !c.sender.is_closed());
    }
}

enum EstablishedConn {
    H1(H1Conn),
    H2(Arc<H2Conn>),
}

/// Shared HTTP/1.1 + HTTP/2 transport for an entire `s3tl` run.
#[derive(Clone)]
pub struct S3Transport {
    inner: Arc<S3TransportInner>,
}

struct S3TransportInner {
    dns: DnsCache,
    tls: TlsConnector,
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
        let tls_cfg = build_tls_config();
        Self {
            inner: Arc::new(S3TransportInner {
                dns: DnsCache::new(DNS_TTL),
                tls: TlsConnector::from(tls_cfg),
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
        let intercept = ProxyMatcher::from_env().intercept(&uri)?;
        let proxy = intercept.uri();
        let host = proxy.host()?;
        let scheme = proxy.scheme_str().unwrap_or("http");
        Some(match proxy.port_u16() {
            Some(port) => format!("{scheme}://{host}:{port}"),
            None => format!("{scheme}://{host}"),
        })
    }

    fn origin_pool(&self, scheme: &'static str, host: &str, port: u16) -> Arc<OriginPool> {
        {
            let guard = self.inner.pools.read().unwrap();
            if let Some(p) = guard.get(&(scheme, host.to_string(), port)) {
                return Arc::clone(p);
            }
        }
        let mut guard = self.inner.pools.write().unwrap();
        Arc::clone(
            guard
                .entry((scheme, host.to_string(), port))
                .or_insert_with(|| Arc::new(OriginPool::new())),
        )
    }

    /// Send one signed HTTP request to `(scheme, host, port)` with the given
    /// `path_and_query`, `headers`, and `body`.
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
        let abs_uri_str = format!("{scheme}://{host_header}{path_and_query}");
        let abs_uri: Uri = abs_uri_str
            .parse()
            .map_err(|e| TransportError::Http(format!("invalid URI '{abs_uri_str}': {e}")))?;
        let proxy_intercept = self.inner.proxy.intercept(&abs_uri);

        // Plain HTTP through an HTTP proxy uses absolute-form request target
        // and pools connections keyed by the proxy authority.
        if scheme == "http"
            && let Some(intercept) = proxy_intercept
        {
            return self
                .send_via_http_proxy(intercept, method, abs_uri, headers, body)
                .await;
        }

        let pool = self.origin_pool(scheme, host, port);
        let target_uri: Uri = path_and_query
            .parse()
            .map_err(|e| TransportError::Http(format!("invalid target '{path_and_query}': {e}")))?;

        // 1. Fast path: existing HTTP/2 pool.
        if scheme == "https" {
            let (maybe_h2, should_scale) = pool.pick_h2();
            if should_scale
                && !pool.h2_connecting.swap(true, Ordering::AcqRel)
                && maybe_h2.is_some()
            {
                // Smooth background scale-out: open one more H2 connection without stalling this request.
                let this = self.clone();
                let pool_bg = Arc::clone(&pool);
                let host_bg = host.to_string();
                let proxy_bg = proxy_intercept.clone();
                tokio::spawn(async move {
                    if let Ok(EstablishedConn::H2(conn)) = this
                        .connect_origin("https", &host_bg, port, proxy_bg.as_ref())
                        .await
                    {
                        pool_bg.add_h2(conn);
                    }
                    pool_bg.h2_connecting.store(false, Ordering::Release);
                });
            }
            if let Some(h2) = maybe_h2 {
                match send_on_h2(&h2, &method, &abs_uri, &headers, body.clone()).await {
                    Ok(resp) => return Ok(resp),
                    Err(e) if h2.sender.is_closed() => {
                        pool.prune_closed_h2();
                        log::debug!("H2 connection closed before send ({e}); reconnecting");
                    }
                    Err(e) => return Err(e),
                }
            }
        }

        // 2. Fast path: existing HTTP/1.1 idle connection (auto-retry once on stale keep-alive EOF).
        if let Some(h1) = pool.take_h1() {
            match send_on_h1(
                h1,
                &method,
                &target_uri,
                &headers,
                body.clone(),
                Arc::clone(&pool),
            )
            .await
            {
                Ok(resp) => return Ok(resp),
                Err((_err, stale)) if stale => {
                    // Server closed idle keep-alive socket before processing; dial a fresh one.
                }
                Err((err, _)) => return Err(err),
            }
        }

        // 3. Establish a fresh connection (TCP + optional CONNECT tunnel + optional TLS/ALPN).
        match self
            .connect_origin(scheme, host, port, proxy_intercept.as_ref())
            .await?
        {
            EstablishedConn::H2(h2) => {
                pool.add_h2(Arc::clone(&h2));
                send_on_h2(&h2, &method, &abs_uri, &headers, body).await
            }
            EstablishedConn::H1(h1) => {
                send_on_h1(h1, &method, &target_uri, &headers, body, Arc::clone(&pool))
                    .await
                    .map_err(|(e, _)| e)
            }
        }
    }

    async fn send_via_http_proxy(
        &self,
        intercept: Intercept,
        method: Method,
        abs_uri: Uri,
        mut headers: HeaderMap,
        body: Bytes,
    ) -> Result<RawResponse, TransportError> {
        let proxy_uri = intercept.uri();
        let proxy_host = proxy_uri
            .host()
            .ok_or_else(|| TransportError::Proxy("proxy URI missing host".into()))?;
        let proxy_port = proxy_uri.port_u16().unwrap_or(80);
        if let Some(auth) = intercept.basic_auth() {
            headers.insert(http::header::PROXY_AUTHORIZATION, auth.clone());
        }
        let pool = self.origin_pool("http", proxy_host, proxy_port);

        if let Some(h1) = pool.take_h1() {
            match send_on_h1(
                h1,
                &method,
                &abs_uri,
                &headers,
                body.clone(),
                Arc::clone(&pool),
            )
            .await
            {
                Ok(resp) => return Ok(resp),
                Err((_err, stale)) if stale => {}
                Err((err, _)) => return Err(err),
            }
        }

        let stream = self.connect_tcp(proxy_host, proxy_port).await?;
        let h1 = handshake_h1(stream).await?;
        send_on_h1(h1, &method, &abs_uri, &headers, body, Arc::clone(&pool))
            .await
            .map_err(|(e, _)| e)
    }

    async fn connect_origin(
        &self,
        scheme: &'static str,
        host: &str,
        port: u16,
        proxy: Option<&Intercept>,
    ) -> Result<EstablishedConn, TransportError> {
        let tcp = match proxy {
            Some(intercept) if scheme == "https" => {
                self.connect_https_tunnel(intercept, host, port).await?
            }
            _ => self.connect_tcp(host, port).await?,
        };

        if scheme == "http" {
            return Ok(EstablishedConn::H1(handshake_h1(tcp).await?));
        }

        // TLS handshake with ALPN negotiation (`h2` or `http/1.1`).
        let server_name = ServerName::try_from(host.to_string())
            .map_err(|_| TransportError::Tls(format!("invalid TLS server name '{host}'")))?;
        let tls_stream = tokio::time::timeout(
            self.inner.connect_timeout,
            self.inner.tls.connect(server_name, tcp),
        )
        .await
        .map_err(|_| {
            TransportError::ConnectTimeout(format!("TLS handshake to {host}:{port} timed out"))
        })?
        .map_err(|e| TransportError::Tls(e.to_string()))?;

        let negotiated_h2 = tls_stream.get_ref().1.alpn_protocol() == Some(b"h2");
        if negotiated_h2 {
            Ok(EstablishedConn::H2(handshake_h2(tls_stream).await?))
        } else {
            Ok(EstablishedConn::H1(handshake_h1(tls_stream).await?))
        }
    }

    async fn connect_tcp(&self, host: &str, port: u16) -> Result<TcpStream, TransportError> {
        let addrs = tokio::time::timeout(self.inner.connect_timeout, self.inner.dns.resolve(host))
            .await
            .map_err(|_| {
                TransportError::ConnectTimeout(format!("DNS lookup for {host} timed out"))
            })?
            .map_err(TransportError::Connect)?;

        let mut last_err = None;
        for ip in addrs {
            let sock = SocketAddr::new(ip, port);
            match tokio::time::timeout(self.inner.connect_timeout, TcpStream::connect(sock)).await {
                Ok(Ok(stream)) => {
                    let _ = stream.set_nodelay(true);
                    return Ok(stream);
                }
                Ok(Err(e)) => {
                    self.inner.dns.note_failure(host, ip);
                    last_err = Some(TransportError::Connect(e));
                }
                Err(_) => {
                    self.inner.dns.note_failure(host, ip);
                    last_err = Some(TransportError::ConnectTimeout(format!(
                        "TCP connect to {host}:{port} ({ip}) timed out"
                    )));
                }
            }
        }
        Err(last_err.unwrap_or_else(|| {
            TransportError::Connect(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("no addresses for {host}:{port}"),
            ))
        }))
    }

    async fn connect_https_tunnel(
        &self,
        intercept: &Intercept,
        target_host: &str,
        target_port: u16,
    ) -> Result<TcpStream, TransportError> {
        let proxy_uri = intercept.uri();
        let proxy_host = proxy_uri
            .host()
            .ok_or_else(|| TransportError::Proxy("proxy URI missing host".into()))?;
        let proxy_port = proxy_uri.port_u16().unwrap_or(80);
        let mut stream = self.connect_tcp(proxy_host, proxy_port).await?;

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

        tokio::time::timeout(self.inner.connect_timeout, async {
            stream
                .write_all(req.as_bytes())
                .await
                .map_err(TransportError::Connect)?;
            let mut resp = Vec::with_capacity(256);
            let mut buf = [0u8; 256];
            loop {
                let n = stream
                    .read(&mut buf)
                    .await
                    .map_err(TransportError::Connect)?;
                if n == 0 {
                    return Err(TransportError::Proxy(
                        "proxy closed connection during CONNECT".into(),
                    ));
                }
                resp.extend_from_slice(&buf[..n]);
                if resp.windows(4).any(|w| w == b"\r\n\r\n") {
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
                return Err(TransportError::Proxy(format!(
                    "proxy CONNECT rejected with status {code}: {}",
                    status_str.trim()
                )));
            }
            Ok(())
        })
        .await
        .map_err(|_| TransportError::ConnectTimeout("proxy CONNECT timed out".into()))??;

        Ok(stream)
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
    builder
        .initial_stream_window_size(H2_INITIAL_STREAM_WINDOW)
        .initial_connection_window_size(H2_INITIAL_CONN_WINDOW)
        .adaptive_window(true)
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

fn build_http_request(
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    strip_host_for_h2: bool,
) -> Result<Request<Full<Bytes>>, TransportError> {
    let mut builder = Request::builder().method(method.clone()).uri(uri.clone());
    if let Some(map) = builder.headers_mut() {
        for (k, v) in headers {
            if strip_host_for_h2 && k == http::header::HOST {
                continue;
            }
            map.append(k, v.clone());
        }
        if !body.is_empty() && !map.contains_key(http::header::CONTENT_LENGTH) {
            map.insert(http::header::CONTENT_LENGTH, HeaderValue::from(body.len()));
        }
    }
    builder
        .body(Full::new(body))
        .map_err(|e| TransportError::Http(format!("failed to build HTTP request: {e}")))
}

async fn send_on_h2(
    h2: &Arc<H2Conn>,
    method: &Method,
    abs_uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
) -> Result<RawResponse, TransportError> {
    // Increment BEFORE sending; RAII guard decrements ONLY on response body EOF/drop.
    h2.in_flight.fetch_add(1, Ordering::AcqRel);
    let guard = H2InFlightGuard {
        counter: Arc::clone(&h2.in_flight),
    };

    let mut sender = h2.sender.clone();
    sender
        .ready()
        .await
        .map_err(|e| TransportError::Http(e.to_string()))?;

    let req = build_http_request(method, abs_uri, headers, body, true)?;
    let resp = sender
        .send_request(req)
        .await
        .map_err(|e| TransportError::Http(e.to_string()))?;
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

async fn send_on_h1(
    mut h1: H1Conn,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    pool: Arc<OriginPool>,
) -> Result<RawResponse, (TransportError, bool)> {
    if let Err(e) = h1.sender.ready().await {
        return Err((TransportError::Http(e.to_string()), true));
    }
    let req = build_http_request(method, uri, headers, body, false).map_err(|e| (e, false))?;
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
            let stale = e.is_incomplete_message() || e.is_closed() || e.is_canceled();
            Err((TransportError::Http(e.to_string()), stale))
        }
    }
}
