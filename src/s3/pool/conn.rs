//! Wire-level connection handshakes (TCP tuning, TLS underlay, ALPN, H1/H2)
//! and HTTP/1.1 + HTTP/2 request framing/dispatch helpers.

use super::*;

/// Enable `TCP_NODELAY` and OS TCP keep-alive (30 s idle, 10 s interval) so
/// silent NAT / load-balancer idle drops are detected promptly.
pub(super) fn configure_tcp_socket(stream: &TcpStream) {
    let _ = stream.set_nodelay(true);
    let sock_ref = socket2::SockRef::from(stream);
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(Duration::from_secs(30))
        .with_interval(Duration::from_secs(10));
    let _ = sock_ref.set_tcp_keepalive(&keepalive);
}

/// Unified underlay stream beneath the target origin's TLS layer so
/// `handshake_tls`, `finish_https_alpn`, and `handshake_h2` monomorphize once
/// across direct TCP and HTTPS-over-HTTPS proxy tunnels (zero heap allocation
/// on the direct TCP fast path).
pub(super) enum TlsUnderlay {
    Tcp(TcpStream),
    HttpsProxy(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl AsyncRead for TlsUnderlay {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => std::pin::Pin::new(s).poll_read(cx, buf),
            Self::HttpsProxy(s) => std::pin::Pin::new(&mut **s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for TlsUnderlay {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(s) => std::pin::Pin::new(s).poll_write(cx, buf),
            Self::HttpsProxy(s) => std::pin::Pin::new(&mut **s).poll_write(cx, buf),
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => std::pin::Pin::new(s).poll_flush(cx),
            Self::HttpsProxy(s) => std::pin::Pin::new(&mut **s).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => std::pin::Pin::new(s).poll_shutdown(cx),
            Self::HttpsProxy(s) => std::pin::Pin::new(&mut **s).poll_shutdown(cx),
        }
    }
}

pub(super) async fn finish_https_alpn(
    tls_stream: tokio_rustls::client::TlsStream<TlsUnderlay>,
    peer_ip: Option<IpAddr>,
    policy: RotationPolicy,
) -> Result<EstablishedConn, TransportError> {
    let negotiated_h2 = tls_stream.get_ref().1.alpn_protocol() == Some(b"h2");
    if negotiated_h2 {
        Ok(EstablishedConn::H2(
            handshake_h2(tls_stream, peer_ip, policy).await?,
        ))
    } else {
        Ok(EstablishedConn::H1(handshake_h1(tls_stream, policy).await?))
    }
}

pub(super) async fn handshake_h1<S>(
    stream: S,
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
    })
}

pub(super) async fn handshake_h2<S>(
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

pub(super) fn build_origin_uri(path_and_query: &PathAndQuery) -> Result<Uri, TransportError> {
    let mut parts = UriParts::default();
    parts.path_and_query = Some(path_and_query.clone());
    Uri::from_parts(parts)
        .map_err(|e| TransportError::Http(format!("invalid origin URI '{path_and_query}': {e}")))
}

#[inline]
pub(super) fn build_abs_uri(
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

pub(super) fn build_http_request(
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
pub(super) fn should_keep_h1_alive(version: http::Version, headers: &HeaderMap) -> bool {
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

pub(super) fn classify_tls_handshake_error(e: &std::io::Error) -> TransportError {
    use rustls::AlertDescription as Alert;
    let rustls_err = e
        .get_ref()
        .and_then(|src| src.downcast_ref::<rustls::Error>());
    if let Some(re) = rustls_err {
        let is_hostname_mismatch = matches!(
            re,
            rustls::Error::InvalidCertificate(
                rustls::CertificateError::NotValidForName
                    | rustls::CertificateError::NotValidForNameContext { .. }
            ) | rustls::Error::AlertReceived(Alert::UnrecognisedName)
        );
        if is_hostname_mismatch {
            return TransportError::TlsHostnameMismatch(e.to_string());
        }
    }
    let is_permanent = rustls_err.is_some_and(|re| match re {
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

pub(super) async fn send_on_h2(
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
    crate::window::note_wire_send();
    let resp = sender.try_send_request(req).await.map_err(|try_err| {
        let unsent = try_err.message().is_some();
        if unsent {
            crate::window::undo_wire_send();
        }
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

pub(super) struct H1Request<'a> {
    pub method: &'a Method,
    pub uri: &'a Uri,
    pub host_header_value: &'a HeaderValue,
    pub extra_header: Option<&'a (HeaderName, HeaderValue)>,
    pub headers: &'a [(HeaderName, HeaderValue)],
    pub body: Bytes,
}

pub(super) async fn send_on_h1(
    mut h1: H1Conn,
    req: H1Request<'_>,
    pool: Arc<OriginPool>,
) -> Result<RawResponse, (TransportError, StaleRetry)> {
    if let Err(e) = h1.sender.ready().await {
        return Err((
            TransportError::Http(format_hyper_error(&e)),
            StaleRetry::PreSend,
        ));
    }
    let req = build_http_request(
        req.method,
        req.uri,
        Some(req.host_header_value),
        req.extra_header,
        req.headers,
        req.body,
    )
    .map_err(|e| (e, StaleRetry::None))?;
    crate::window::note_wire_send();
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
            if unsent {
                crate::window::undo_wire_send();
            }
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

pub(super) async fn send_h1_origin(
    h1: H1Conn,
    pool: &Arc<OriginPool>,
    host_header_value: &HeaderValue,
    method: &Method,
    path_and_query: &PathAndQuery,
    headers: &[(HeaderName, HeaderValue)],
    body: Bytes,
) -> Result<RawResponse, (TransportError, StaleRetry)> {
    let target_uri = build_origin_uri(path_and_query).map_err(|e| (e, StaleRetry::None))?;
    send_on_h1(
        h1,
        H1Request {
            method,
            uri: &target_uri,
            host_header_value,
            extra_header: None,
            headers,
            body,
        },
        Arc::clone(pool),
    )
    .await
}
