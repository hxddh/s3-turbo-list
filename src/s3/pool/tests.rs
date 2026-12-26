use super::dns::{DnsEntry, select_ips_balanced};
use super::proxy::{is_aws_link_local_host, no_proxy_matches};
use super::*;
use http_body_util::BodyExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn select_ips(entry: &DnsEntry, now: Instant) -> Vec<IpAddr> {
    select_ips_balanced(entry, now, &[])
}

trait DnsCacheTestExt {
    fn with_custom_lookup(
        refresh_interval: Duration,
        vip_expire: Duration,
        lookup: Arc<dyn Fn(&str) -> Result<Vec<IpAddr>, std::io::Error> + Send + Sync>,
    ) -> Self;
    fn resolve<'a>(
        &'a self,
        host: &'a str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Vec<IpAddr>, std::io::Error>> + Send + 'a>,
    >;
    fn store(&self, host: String, addrs: Vec<IpAddr>) -> Vec<IpAddr>;
}

impl DnsCacheTestExt for DnsCache {
    fn with_custom_lookup(
        refresh_interval: Duration,
        vip_expire: Duration,
        lookup: Arc<dyn Fn(&str) -> Result<Vec<IpAddr>, std::io::Error> + Send + Sync>,
    ) -> Self {
        DnsCache::with_lookup(
            refresh_interval,
            vip_expire,
            Arc::new(move |host| {
                let res = lookup(&host);
                Box::pin(async move { res })
            }),
        )
    }

    fn resolve<'a>(
        &'a self,
        host: &'a str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Vec<IpAddr>, std::io::Error>> + Send + 'a>,
    > {
        Box::pin(async move {
            self.resolve_balanced(host, &[])
                .await
                .map(|(addrs, _)| addrs)
        })
    }

    fn store(&self, host: String, addrs: Vec<IpAddr>) -> Vec<IpAddr> {
        self.store_balanced(host, addrs, &[]).0
    }
}

trait OriginPoolTestExt {
    fn new() -> Self;
}

impl OriginPoolTestExt for OriginPool {
    fn new() -> Self {
        OriginPool::new_for_host("127.0.0.1", RotationPolicy::default())
    }
}

trait S3TransportTestExt {
    fn new_for_test(
        connect_timeout: Duration,
        dns: DnsCache,
        rotation: RotationPolicy,
        roots: Arc<rustls::RootCertStore>,
    ) -> Self;
    fn pick_h2_balanced<'a>(
        &'a self,
        pool: &'a Arc<OriginPool>,
        host: &'a str,
        port: u16,
        proxy_intercept: Option<&'a Intercept>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<Arc<H2Conn>>> + Send + 'a>>;
}

impl S3TransportTestExt for S3Transport {
    fn new_for_test(
        connect_timeout: Duration,
        dns: DnsCache,
        rotation: RotationPolicy,
        roots: Arc<rustls::RootCertStore>,
    ) -> Self {
        S3Transport::with_components(
            connect_timeout,
            dns,
            rotation,
            roots,
            ProxyMatcher::builder().build(),
            String::new(),
        )
    }

    fn pick_h2_balanced<'a>(
        &'a self,
        pool: &'a Arc<OriginPool>,
        host: &'a str,
        port: u16,
        proxy_intercept: Option<&'a Intercept>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<Arc<H2Conn>>> + Send + 'a>> {
        Box::pin(self.pick_h2_balanced_excluding(pool, host, port, proxy_intercept, &[]))
    }
}

impl S3Transport {
    pub(crate) fn new_with_proxy_for_test(
        connect_timeout: Duration,
        http_proxy: &str,
        no_proxy: &str,
    ) -> Self {
        let proxy = ProxyMatcher::builder().http(http_proxy.to_string()).build();
        S3Transport::with_components(
            connect_timeout,
            DnsCache::new(DNS_REFRESH_INTERVAL),
            RotationPolicy::default(),
            load_native_root_store(),
            proxy,
            no_proxy.to_string(),
        )
    }
}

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
        let req = build_http_request(&method, &uri, Some(&host), None, &[], Bytes::new()).unwrap();
        assert_eq!(
            req.headers()
                .get(http::header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok()),
            Some("0"),
            "{method} with empty body must include Content-Length: 0"
        );
    }
    for method in [Method::GET, Method::HEAD, Method::DELETE] {
        let req = build_http_request(&method, &uri, Some(&host), None, &[], Bytes::new()).unwrap();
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

    let mismatch_err = std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        rustls::Error::InvalidCertificate(rustls::CertificateError::NotValidForName),
    );
    assert!(matches!(
        classify_tls_handshake_error(&mismatch_err),
        TransportError::TlsHostnameMismatch(_)
    ));

    let eof_err = std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "eof");
    assert!(matches!(
        classify_tls_handshake_error(&eof_err),
        TransportError::Tls(_)
    ));
}

#[test]
fn load_pem_root_store_fails_fast_on_missing_or_invalid_bundle() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing-ca.pem");
    let err = load_pem_root_store(missing.to_str().unwrap(), "AWS_CA_BUNDLE").unwrap_err();
    assert!(
        err.contains("failed to read AWS_CA_BUNDLE"),
        "unexpected missing-file error: {err}"
    );

    let empty = dir.path().join("empty-ca.pem");
    std::fs::write(&empty, b"# just a comment, no certs\n").unwrap();
    let err = load_pem_root_store(empty.to_str().unwrap(), "AWS_CA_BUNDLE").unwrap_err();
    assert!(
        err.contains("contains no valid PEM certificates"),
        "unexpected empty-bundle error: {err}"
    );

    let bad = dir.path().join("bad-ca.pem");
    std::fs::write(
        &bad,
        b"-----BEGIN CERTIFICATE-----\nnot-valid-base64!!!\n-----END CERTIFICATE-----\n",
    )
    .unwrap();
    let err = load_pem_root_store(bad.to_str().unwrap(), "AWS_CA_BUNDLE").unwrap_err();
    assert!(
        err.contains("failed to parse PEM") || err.contains("invalid X.509 certificate"),
        "unexpected bad-pem error: {err}"
    );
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

    let make_req = |method: Method| PoolRequest {
        method,
        path_and_query: &pq,
        headers: &[],
        body: Bytes::new(),
    };

    // 1) Non-idempotent POST hitting REFUSED_STREAM (StaleRetry::PreSend) on initial_conn
    //    (simulating cold-start first-dial or dial_and_send) transparently recovers on conn1!
    {
        let pool = Arc::new(OriginPool::new());
        let (c_bad, _s0) = spawn_h2_duplex("refused").await;
        let (c_ok, _s1) = spawn_h2_duplex("ok").await;
        pool.add_h2(Arc::clone(&c_bad));
        pool.add_h2(Arc::clone(&c_ok));
        let target = PoolTarget {
            pool: &pool,
            proxy_intercept: None,
            scheme: "https",
            uri_scheme: &uri_scheme,
            authority: &authority,
            host: "127.0.0.1",
            port: 443,
            host_header_value: &host_hv,
        };
        let outcome = transport
            .send_h2_with_recovery(target, make_req(Method::POST), Some(c_bad), H2_MAX_ATTEMPTS)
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
        let target = PoolTarget {
            pool: &pool,
            proxy_intercept: None,
            scheme: "https",
            uri_scheme: &uri_scheme,
            authority: &authority,
            host: "127.0.0.1",
            port: 443,
            host_header_value: &host_hv,
        };
        let outcome = transport
            .send_h2_with_recovery(
                target,
                make_req(Method::GET),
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
        let target = PoolTarget {
            pool: &pool,
            proxy_intercept: None,
            scheme: "https",
            uri_scheme: &uri_scheme,
            authority: &authority,
            host: "127.0.0.1",
            port: 443,
            host_header_value: &host_hv,
        };
        let err = transport
            .send_h2_with_recovery(target, make_req(Method::POST), Some(c0), H2_MAX_ATTEMPTS)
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

#[tokio::test]
async fn h2_two_vip_make_before_break_preserves_load_balance() {
    // [P3-POOL-2]: In a balanced 2-VIP `(VIP_A: 1, VIP_B: 1)` HTTP/2 pool,
    // marking VIP_A's connection `retiring = true` during make-before-break
    // rotation must exclude it from `h2_vip_loads()` so the replacement
    // dials VIP_A `(1, 1)` rather than collapsing onto VIP_B `(0, 2)`.
    let ip_a: IpAddr = "127.0.0.1".parse().unwrap();
    let ip_b: IpAddr = "127.0.0.2".parse().unwrap();
    let pool = Arc::new(OriginPool::new());

    let (c1_io, s1_io) = tokio::io::duplex(16 * 1024);
    let (c2_io, s2_io) = tokio::io::duplex(16 * 1024);
    let s1 = tokio::spawn(async move {
        let mut srv = h2::server::handshake(s1_io).await.unwrap();
        while srv.accept().await.is_some() {}
    });
    let s2 = tokio::spawn(async move {
        let mut srv = h2::server::handshake(s2_io).await.unwrap();
        while srv.accept().await.is_some() {}
    });

    let conn_a = handshake_h2(c1_io, Some(ip_a), pool.rotation)
        .await
        .unwrap();
    let conn_b = handshake_h2(c2_io, Some(ip_b), pool.rotation)
        .await
        .unwrap();
    pool.add_h2(Arc::clone(&conn_a));
    pool.add_h2(Arc::clone(&conn_b));
    assert_eq!(pool.h2_vip_loads(), vec![(ip_a, 1), (ip_b, 1)]);

    // Mark `conn_a` retiring under `H2RotateGuard`: load must drop to VIP_B only.
    assert!(pool.try_claim_h2_rotate_slot());
    conn_a.retiring.store(true, Ordering::Release);
    {
        let _guard = H2RotateGuard {
            pool: Arc::clone(&pool),
            victim: Arc::clone(&conn_a),
            replaced: false,
        };
        let loads = pool.h2_vip_loads();
        assert_eq!(
            loads,
            vec![(ip_b, 1)],
            "retiring VIP_A connection must be excluded from effective VIP loads"
        );
        // Least-loaded selection must pick `ip_a` (load 0) over `ip_b` (load 1).
        let addrs = vec![SocketAddr::new(ip_a, 443), SocketAddr::new(ip_b, 443)];
        let mut min_load = usize::MAX;
        let mut picked = None;
        for addr in &addrs {
            let load = loads
                .iter()
                .find(|(ip, _)| *ip == addr.ip())
                .map_or(0, |(_, n)| *n);
            if load < min_load {
                min_load = load;
                picked = Some(addr.ip());
            }
        }
        assert_eq!(picked, Some(ip_a), "replacement must target retiring VIP_A");
    }
    // When dial fails and `H2RotateGuard` drops without `replaced = true`,
    // `conn_a.retiring` clears and `(VIP_A: 1, VIP_B: 1)` load is restored.
    assert_eq!(pool.h2_vip_loads(), vec![(ip_a, 1), (ip_b, 1)]);

    s1.abort();
    s2.abort();
}

#[test]
fn no_proxy_supports_ipv4_and_ipv6_cidrs_and_ports() {
    let spec = "10.0.0.0/8, 192.168.1.0/24:9000, fd00:ec2::/32, [2001:db8::]/32:8443, .corp.local";
    let u = |s: &str| s.parse::<http::Uri>().unwrap();
    assert!(no_proxy_matches(spec, &u("https://10.25.3.4/")));
    assert!(!no_proxy_matches(spec, &u("https://11.0.0.1/")));
    assert!(no_proxy_matches(spec, &u("http://192.168.1.42:9000/")));
    assert!(!no_proxy_matches(spec, &u("http://192.168.1.42:9001/")));
    assert!(no_proxy_matches(spec, &u("http://[fd00:ec2::254]/")));
    assert!(no_proxy_matches(spec, &u("http://[fd00:ec2::23]:80/")));
    assert!(!no_proxy_matches(spec, &u("http://[fd00:ec3::1]/")));
    assert!(no_proxy_matches(spec, &u("https://[2001:db8::1]:8443/")));
    assert!(!no_proxy_matches(spec, &u("https://[2001:db8::1]/")));
    assert!(no_proxy_matches(spec, &u("http://s3.corp.local:9000/")));
    // Prefix length 0 matches any address of that family; invalid prefixes never match.
    assert!(no_proxy_matches("0.0.0.0/0", &u("https://1.2.3.4/")));
    assert!(!no_proxy_matches("0.0.0.0/0", &u("https://[::1]/")));
    assert!(!no_proxy_matches("10.0.0.0/33", &u("https://10.0.0.1/")));
}

#[test]
fn dns_error_classification_distinguishes_nxdomain_from_transient() {
    let err = |msg: &str| std::io::Error::other(msg);
    assert!(is_permanent_dns_not_found(&err(
        "failed to lookup address information: Name or service not known"
    )));
    assert!(is_permanent_dns_not_found(&err(
        "failed to lookup address information: Name does not resolve"
    )));
    assert!(is_permanent_dns_not_found(&err(
        "nodename nor servname provided, or not known"
    )));
    assert!(!is_permanent_dns_not_found(&err(
        "failed to lookup address information: Temporary failure in name resolution"
    )));
    assert!(!is_permanent_dns_not_found(&err(
        "failed to lookup address information: Try again"
    )));
    assert!(!is_permanent_dns_not_found(&err("connection timed out")));
}
