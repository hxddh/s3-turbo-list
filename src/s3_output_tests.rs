use super::*;
use crate::error::ErrorKind;
use std::sync::atomic::AtomicU32;

fn test_s3_output() -> Arc<S3Output> {
    let creds = Arc::new(crate::s3::credentials::CredentialsCache::new(None));
    let shared = crate::s3::S3Shared::from_parts(
        crate::s3::pool::S3Transport::new(Duration::from_secs(5)),
        creds,
        Some("us-east-1".into()),
    );
    let client = crate::tasks_s3::build_s3_client(
        &shared,
        "test-bucket",
        Some("us-east-1"),
        Some("http://127.0.0.1:9"),
        true,
    );
    S3Output::new_with_retry(client, "test-bucket", "out", 5, 5 * 1024 * 1024, 3, 0)
}

#[test]
fn canonical_classification_gates_output_retry_and_pre_send_multipart() {
    let connect = S3Error::Connect("connection refused".into());
    let timeout = S3Error::Timeout("connect timeout".into());
    let transport = S3Error::Transport("broken pipe".into());
    let xml_parse = S3Error::XmlParse("truncated xml".into());
    let tls = S3Error::Tls("invalid cert".into());
    let access_denied = S3Error::Service {
        status: 403,
        code: Some("AccessDenied".into()),
        message: Some("denied".into()),
        request_id: None,
        request_id_2: None,
        bucket_region: None,
        body_excerpt: None,
        has_s3_headers: true,
    };
    let req_timeout = S3Error::Service {
        status: 400,
        code: Some("RequestTimeout".into()),
        message: None,
        request_id: None,
        request_id_2: None,
        bucket_region: None,
        body_excerpt: None,
        has_s3_headers: true,
    };
    let r2_522 = S3Error::Service {
        status: 522,
        code: None,
        message: None,
        request_id: None,
        request_id_2: None,
        bucket_region: None,
        body_excerpt: None,
        has_s3_headers: false,
    };
    let internal_500 = S3Error::Service {
        status: 500,
        code: Some("InternalError".into()),
        message: None,
        request_id: None,
        request_id_2: None,
        bucket_region: None,
        body_excerpt: None,
        has_s3_headers: true,
    };

    // Before endpoint answers, Connect fails fast as EndpointUnreachable (not retried 10x).
    assert!(!output_error_retryable(&connect, false).0);
    assert_eq!(connect.classify(false), ErrorKind::EndpointUnreachable);
    // Once endpoint has answered, transient Connect/Transport/XmlParse retry.
    assert!(output_error_retryable(&connect, true).0);
    assert!(output_error_retryable(&transport, false).0);
    assert!(output_error_retryable(&xml_parse, false).0);
    assert_eq!(transport.classify(false), ErrorKind::ClientGeneric);
    assert_eq!(xml_parse.classify(false), ErrorKind::ClientGeneric);

    // Setup errors never retry regardless of answered state.
    assert!(!output_error_retryable(&tls, true).0);
    assert!(!output_error_retryable(&access_denied, true).0);
    assert!(output_error_retryable(&req_timeout, true).0);
    assert!(output_error_retryable(&r2_522, true).0);

    // start_multipart pre-send retry safety: pre-send network errors and explicit retryable
    // S3 service errors (RequestTimeout/522/500) retry; ambiguous Transport/XmlParse do NOT
    // (server may already have created an upload ID).
    assert!(connect.is_safe_pre_send_retry(true));
    assert!(!connect.is_safe_pre_send_retry(false));
    assert!(timeout.is_safe_pre_send_retry(false));
    assert!(req_timeout.is_safe_pre_send_retry(true));
    assert!(r2_522.is_safe_pre_send_retry(true));
    assert!(internal_500.is_safe_pre_send_retry(true));
    assert!(!transport.is_safe_pre_send_retry(true));
    assert!(!xml_parse.is_safe_pre_send_retry(true));
}

#[tokio::test]
async fn retry_policy_commit_ignores_quit_and_aborted_tracks_attempted() {
    let out = test_s3_output();
    let quit = Arc::new(AtomicBool::new(true));
    let quit_notify = Arc::new(Notify::new());
    out.set_quit_signal(Arc::clone(&quit), Arc::clone(&quit_notify));

    // Standard retry_call aborts immediately before sending when quit is set (`attempted: false`).
    let calls = AtomicU32::new(0);
    let err = out
        .retry_call(Duration::from_secs(1), || async {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok::<(), S3Error>(())
        })
        .await
        .unwrap_err();
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert!(matches!(
        err,
        OutputCallError::Interrupted { attempted: false }
    ));

    // Commit-phase retry ignores `quit` (only responds to sibling `abort`).
    let abort = (AtomicBool::new(false), Notify::new());
    let commit_policy = super::RetryPolicy {
        cancel_on_quit: false,
        abort: Some(&abort),
        pre_send_only: false,
    };
    let ok = out
        .retry_call_inner(Duration::from_secs(1), commit_policy, || async {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok::<u32, S3Error>(42)
        })
        .await;
    assert_eq!(ok.unwrap(), 42);
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    // When sibling `abort` is already armed, returns Interrupted { attempted: false } without sending.
    abort.0.store(true, Ordering::Release);
    let err2 = out
        .retry_call_inner(Duration::from_secs(1), commit_policy, || async {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok::<u32, S3Error>(99)
        })
        .await
        .unwrap_err();
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(matches!(
        err2,
        OutputCallError::Interrupted { attempted: false }
    ));

    // If a call fails transiently and sibling abort fires during backoff, `attempted` is true.
    abort.0.store(false, Ordering::Release);
    let err3 = out
        .retry_call_inner(Duration::from_secs(1), commit_policy, || {
            abort.0.store(true, Ordering::Release);
            abort.1.notify_waiters();
            async { Err::<u32, S3Error>(S3Error::Transport("reset".into())) }
        })
        .await
        .unwrap_err();
    assert!(matches!(
        err3,
        OutputCallError::Interrupted { attempted: true }
    ));
}

#[tokio::test]
async fn direct_local_file_writer_chunks_iov_and_flushes_exact_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("chunked_iov.bin");
    let file = std::fs::File::create(&path).unwrap();
    let mut writer = DirectLocalFileWriter::new(file);

    // Push >4 MiB across >64 slices (exercises LOCAL_WRITE_MAX_IOV = 64
    // chunked write_vectored) plus a small header and tail.
    let mut expected = Vec::new();
    let header = Bytes::from_static(b"PAR1");
    expected.extend_from_slice(&header);
    writer.write(header).await.unwrap();

    let mut chunks = Vec::new();
    for i in 0..90u8 {
        let chunk = vec![i.wrapping_mul(37).wrapping_add(1); 64 * 1024];
        expected.extend_from_slice(&chunk);
        chunks.push(Bytes::from(chunk));
    }
    writer.write_chunks(chunks).await.unwrap();

    let tail = Bytes::from_static(b"FOOTER-PAR1");
    expected.extend_from_slice(&tail);
    writer.write(tail).await.unwrap();
    writer.complete().await.unwrap();

    let got = std::fs::read(&path).unwrap();
    assert_eq!(got.len(), expected.len());
    assert_eq!(got, expected);
}

mod whitebox_s3_mock {
    use std::collections::HashMap;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    struct RecordedRequest {
        method: String,
        path: String,
        query: HashMap<String, String>,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    }

    impl RecordedRequest {
        fn header(&self, name: &str) -> Option<&str> {
            self.headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        }
    }

    struct MockResponse {
        status: u16,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
        drop_conn: bool,
    }

    impl MockResponse {
        fn ok_xml(xml: String) -> Self {
            Self {
                status: 200,
                headers: Vec::new(),
                body: xml.into_bytes(),
                drop_conn: false,
            }
        }
        fn empty_ok() -> Self {
            Self {
                status: 200,
                headers: Vec::new(),
                body: Vec::new(),
                drop_conn: false,
            }
        }
        fn error(status: u16, code: &str, msg: &str) -> Self {
            let xml = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{code}</Code><Message>{msg}</Message></Error>"
            );
            Self {
                status,
                headers: Vec::new(),
                body: xml.into_bytes(),
                drop_conn: false,
            }
        }
        fn drop_connection() -> Self {
            Self {
                status: 200,
                headers: Vec::new(),
                body: Vec::new(),
                drop_conn: true,
            }
        }
    }

    fn list_bucket_xml(
        prefix: &str,
        max_keys: usize,
        keys: &[&str],
        _cps: &[&str],
        truncated: bool,
        _next: Option<&str>,
    ) -> String {
        let mut s = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><Prefix>{prefix}</Prefix><MaxKeys>{max_keys}</MaxKeys><IsTruncated>{truncated}</IsTruncated>"
        );
        for k in keys {
            s.push_str(&format!("<Contents><Key>{k}</Key><Size>1</Size><ETag>\"00000000000000000000000000000001\"</ETag></Contents>"));
        }
        s.push_str("</ListBucketResult>");
        s
    }

    struct MockS3Server {
        endpoint: String,
        requests: Arc<Mutex<Vec<RecordedRequest>>>,
        stop: Arc<AtomicBool>,
    }

    impl Drop for MockS3Server {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::SeqCst);
        }
    }

    impl MockS3Server {
        fn endpoint(&self) -> String {
            self.endpoint.clone()
        }
        fn requests(&self) -> Vec<RecordedRequest> {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .map(|r| RecordedRequest {
                    method: r.method.clone(),
                    path: r.path.clone(),
                    query: r.query.clone(),
                    headers: r.headers.clone(),
                    body: r.body.clone(),
                })
                .collect()
        }
        fn start<F>(handler: F) -> Self
        where
            F: Fn(&RecordedRequest, usize) -> MockResponse + Send + Sync + 'static,
        {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            listener.set_nonblocking(true).unwrap();
            let requests = Arc::new(Mutex::new(Vec::new()));
            let stop = Arc::new(AtomicBool::new(false));
            let reqs_bg = Arc::clone(&requests);
            let stop_bg = Arc::clone(&stop);
            let handler = Arc::new(handler);
            let seq = Arc::new(AtomicUsize::new(0));
            std::thread::spawn(move || {
                while !stop_bg.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            let _ = stream.set_nonblocking(false);
                            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                            let reqs_c = Arc::clone(&reqs_bg);
                            let handler_c = Arc::clone(&handler);
                            let seq_c = Arc::clone(&seq);
                            std::thread::spawn(move || {
                                let mut buf = Vec::new();
                                let mut tmp = [0u8; 4096];
                                loop {
                                    match stream.read(&mut tmp) {
                                        Ok(0) | Err(_) => return,
                                        Ok(n) => {
                                            buf.extend_from_slice(&tmp[..n]);
                                            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                                                break;
                                            }
                                        }
                                    }
                                }
                                let header_end =
                                    buf.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
                                let head = String::from_utf8_lossy(&buf[..header_end]);
                                let mut lines = head.lines();
                                let req_line = lines.next().unwrap_or("");
                                let mut parts = req_line.split_whitespace();
                                let method = parts.next().unwrap_or("").to_string();
                                let target = parts.next().unwrap_or("/");
                                let (path_str, query_str) = match target.split_once('?') {
                                    Some((p, q)) => (p, Some(q)),
                                    None => (target, None),
                                };
                                let path = path_str.to_string();
                                let mut query = HashMap::new();
                                if let Some(q) = query_str {
                                    for kv in q.split('&') {
                                        if let Some((k, v)) = kv.split_once('=') {
                                            query.insert(k.to_string(), v.to_string());
                                        } else if !kv.is_empty() {
                                            query.insert(kv.to_string(), String::new());
                                        }
                                    }
                                }
                                let mut headers = Vec::new();
                                let mut content_len = 0usize;
                                for l in lines {
                                    if let Some((k, v)) = l.split_once(':') {
                                        let v = v.trim().to_string();
                                        if k.eq_ignore_ascii_case("content-length") {
                                            content_len = v.parse().unwrap_or(0);
                                        }
                                        headers.push((k.trim().to_string(), v));
                                    }
                                }
                                let mut body = buf[header_end..].to_vec();
                                while body.len() < content_len {
                                    match stream.read(&mut tmp) {
                                        Ok(0) | Err(_) => break,
                                        Ok(n) => body.extend_from_slice(&tmp[..n]),
                                    }
                                }
                                body.truncate(content_len);
                                let req = RecordedRequest {
                                    method,
                                    path,
                                    query,
                                    headers,
                                    body,
                                };
                                let s = seq_c.fetch_add(1, Ordering::SeqCst);
                                let resp = handler_c(&req, s);
                                reqs_c.lock().unwrap().push(req);
                                if resp.drop_conn {
                                    drop(stream);
                                    return;
                                }
                                let has_content_length = resp
                                    .headers
                                    .iter()
                                    .any(|(k, _)| k.eq_ignore_ascii_case("content-length"));
                                let mut hdr = if has_content_length {
                                    format!("HTTP/1.1 {} OK\r\nConnection: close\r\n", resp.status)
                                } else {
                                    format!(
                                        "HTTP/1.1 {} OK\r\nContent-Length: {}\r\nConnection: close\r\n",
                                        resp.status,
                                        resp.body.len()
                                    )
                                };
                                for (k, v) in &resp.headers {
                                    hdr.push_str(&format!("{k}: {v}\r\n"));
                                }
                                hdr.push_str("\r\n");
                                let _ = stream.write_all(hdr.as_bytes());
                                let _ = stream.write_all(&resp.body);
                                let _ = stream.flush();
                            });
                        }
                        Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(2));
                        }
                        Err(_) => break,
                    }
                }
            });
            Self {
                endpoint: format!("http://{addr}"),
                requests,
                stop,
            }
        }
    }

    #[test]
    fn local_mock_s3_output_quit_flag_cancels_stalled_upload_promptly() {
        let release = Arc::new(AtomicBool::new(false));
        let release_srv = Arc::clone(&release);
        let server = MockS3Server::start(move |request, _| {
            match request.method.as_str() {
            "POST" if request.query.contains_key("uploads") => MockResponse::ok_xml(
                r#"<?xml version="1.0" encoding="UTF-8"?>
    <InitiateMultipartUploadResult><Bucket>out</Bucket><Key>p/part-00000.parquet</Key><UploadId>up-1</UploadId></InitiateMultipartUploadResult>"#
                    .to_string(),
            ),
            "PUT" if request.query.contains_key("uploadId") => {
                // Stall until the test finishes so only quit_flag can unblock quickly.
                let deadline = std::time::Instant::now() + Duration::from_secs(10);
                while !release_srv.load(Ordering::Relaxed) && std::time::Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(20));
                }
                MockResponse::empty_ok()
            }
            "DELETE" => MockResponse::empty_ok(),
            _ => MockResponse::empty_ok(),
        }
        });

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let elapsed = rt.block_on(async {
            use crate::s3::credentials::Credentials;
            let creds = Arc::new(crate::s3::credentials::CredentialsCache::new(Some(
                Credentials::new("test-access-key", "test-secret-key", None, None).into_provider(),
            )));
            let shared = crate::s3::S3Shared {
                transport: crate::s3::S3Transport::new(Duration::from_secs(5)),
                credentials: creds,
                default_region: Some("us-east-1".to_string()),
                no_sign_request: false,
            };
            let client = crate::s3::S3Client::new(
                &shared,
                "out",
                Some("us-east-1"),
                Some(&server.endpoint()),
                true,
            )
            .unwrap();
            let out =
                crate::s3_output::S3Output::new_with_retry(client, "out", "p/", 10, 1024, 3, 1);
            let quit = Arc::new(AtomicBool::new(false));
            let notify = Arc::new(tokio::sync::Notify::new());
            out.set_quit_signal(Arc::clone(&quit), Arc::clone(&notify));

            use crate::parquet_output::AsyncByteSink;
            let sink = crate::s3_output::PartSink::S3(Arc::clone(&out));
            let mut writer = sink.open(0).await.unwrap();
            let quit_trigger = Arc::clone(&quit);
            let notify_trigger = Arc::clone(&notify);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(120)).await;
                quit_trigger.store(true, Ordering::Relaxed);
                notify_trigger.notify_waiters();
            });
            let started = std::time::Instant::now();
            // Write > part_bytes to trigger multipart upload + stalled UploadPart.
            let _ = writer.write(bytes::Bytes::from(vec![b'x'; 2048])).await;
            let res = writer.complete().await;
            assert!(res.is_err(), "expected interrupted upload error");
            let elapsed = started.elapsed();
            out.abort_all().await;
            elapsed
        });
        release.store(true, Ordering::Relaxed);
        assert!(
            elapsed < Duration::from_secs(3),
            "quit_flag should cancel stalled S3 upload promptly, took {:?}",
            elapsed
        );
    }

    #[test]
    fn local_mock_s3_client_transparently_refreshes_expired_token() {
        use crate::s3::credentials::{Credentials, CredentialsProvider, CredsFuture};

        #[derive(Debug)]
        struct TwoStepTokenProvider(Arc<AtomicUsize>);
        impl CredentialsProvider for TwoStepTokenProvider {
            fn provide_credentials(&self) -> CredsFuture<'_> {
                let calls = Arc::clone(&self.0);
                Box::pin(async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    let token = if n == 1 { "stale-token" } else { "fresh-token" };
                    Ok(Credentials::new(
                        "test-access-key",
                        "test-secret-key",
                        Some(token.to_string()),
                        None,
                    ))
                })
            }
        }

        let server = MockS3Server::start(|request, _| {
            let token = request
                .headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("x-amz-security-token"))
                .map(|(_, v)| v.as_str());
            if token == Some("fresh-token") {
                MockResponse::ok_xml(list_bucket_xml(
                    "",
                    1,
                    &["after-refresh.txt"],
                    &[],
                    false,
                    None,
                ))
            } else {
                MockResponse::error(400, "ExpiredToken", "The provided token has expired.")
            }
        });

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let provider_calls = Arc::new(AtomicUsize::new(0));
            let creds = Arc::new(crate::s3::credentials::CredentialsCache::new(Some(
                Arc::new(TwoStepTokenProvider(Arc::clone(&provider_calls))),
            )));
            let shared = crate::s3::S3Shared {
                transport: crate::s3::S3Transport::new(Duration::from_secs(5)),
                credentials: creds,
                default_region: Some("us-east-1".to_string()),
                no_sign_request: false,
            };
            let client = crate::s3::S3Client::new(
                &shared,
                "bkt",
                Some("us-east-1"),
                Some(&server.endpoint()),
                true,
            )
            .unwrap();
            let resp = client
                .list_objects_v2(&crate::s3::ListObjectsV2Request {
                    prefix: "",
                    max_keys: Some(1),
                    ..Default::default()
                })
                .await
                .expect("ExpiredToken must transparently refresh and succeed on 1x retry");
            assert_eq!(resp.page.objects.len(), 1);
            assert_eq!(resp.page.objects.first_key(), Some("after-refresh.txt"));
            assert_eq!(provider_calls.load(Ordering::SeqCst), 2);
            assert_eq!(server.requests().len(), 2);
        });
    }

    #[test]
    fn local_mock_post_multipart_refreshes_expired_token_and_tolerates_large_keepalive_ws() {
        use crate::s3::credentials::{Credentials, CredentialsProvider, CredsFuture};

        #[derive(Debug)]
        struct RotatingPostProvider(Arc<AtomicUsize>);
        impl CredentialsProvider for RotatingPostProvider {
            fn provide_credentials(&self) -> CredsFuture<'_> {
                let calls = Arc::clone(&self.0);
                Box::pin(async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    let token = match n {
                        1 => "tok-1",
                        2 => "tok-2",
                        _ => "tok-3",
                    };
                    Ok(Credentials::new(
                        "test-access-key",
                        "test-secret-key",
                        Some(token.to_string()),
                        None,
                    ))
                })
            }
        }

        let create_attempts = Arc::new(AtomicUsize::new(0));
        let complete_attempts = Arc::new(AtomicUsize::new(0));
        let create_srv = Arc::clone(&create_attempts);
        let complete_srv = Arc::clone(&complete_attempts);
        let server = MockS3Server::start(move |request, _| {
            let token = request
                .headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("x-amz-security-token"))
                .map(|(_, v)| v.as_str())
                .unwrap_or("");
            if request.method == "POST" && request.query.contains_key("uploads") {
                let content_len = request
                    .headers
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                    .map(|(_, v)| v.as_str());
                assert_eq!(
                    content_len,
                    Some("0"),
                    "HTTP/1.1 POST CreateMultipartUpload must send Content-Length: 0 (avoids AWS S3 HTTP 411)"
                );
                let n = create_srv.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 1 {
                    assert_eq!(token, "tok-1");
                    return MockResponse::error(400, "ExpiredToken", "token expired on create");
                }
                assert_eq!(token, "tok-2");
                return MockResponse::ok_xml(
                    "<InitiateMultipartUploadResult><UploadId>up-1</UploadId></InitiateMultipartUploadResult>"
                        .to_string(),
                );
            }
            if request.method == "POST" && request.query.contains_key("uploadId") {
                let n = complete_srv.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 1 {
                    assert_eq!(token, "tok-2");
                    return MockResponse::error(
                        403,
                        "ExpiredTokenException",
                        "token expired on complete",
                    );
                }
                assert_eq!(token, "tok-3");
                // AWS S3 emits `<?xml ...?>\n` FIRST and then streams >= 64 KiB of
                // periodic keep-alive spaces before `<CompleteMultipartUploadResult>`.
                let mut body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n".to_string();
                body.push_str(&" ".repeat(128 * 1024));
                body.push_str(
                    "<CompleteMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><ETag>\"ok-1\"</ETag></CompleteMultipartUploadResult>",
                );
                return MockResponse::ok_xml(body);
            }
            MockResponse::empty_ok()
        });

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let provider_calls = Arc::new(AtomicUsize::new(0));
            let creds = Arc::new(crate::s3::credentials::CredentialsCache::new(Some(Arc::new(
                RotatingPostProvider(Arc::clone(&provider_calls)),
            ))));
            let shared = crate::s3::S3Shared {
                transport: crate::s3::S3Transport::new(Duration::from_secs(5)),
                credentials: creds,
                default_region: Some("us-east-1".to_string()),
                no_sign_request: false,
            };
            let client = crate::s3::S3Client::new(
                &shared,
                "bkt",
                Some("us-east-1"),
                Some(&server.endpoint()),
                true,
            )
            .unwrap();

            let upload_id = client
                .create_multipart_upload("out/part-00000.parquet", "application/octet-stream", None)
                .await
                .expect("POST CreateMultipartUpload must refresh ExpiredToken and retry once");
            assert_eq!(upload_id, "up-1");

            client
                .complete_multipart_upload(
                    "out/part-00000.parquet",
                    &upload_id,
                    &[crate::s3::CompletedPart {
                        part_number: 1,
                        etag: "\"etag1\"".to_string(),
                    }],
                )
                .await
                .expect("POST CompleteMultipartUpload must refresh ExpiredToken and tolerate >=64 KiB keep-alive spaces");

            assert_eq!(create_attempts.load(Ordering::SeqCst), 2);
            assert_eq!(complete_attempts.load(Ordering::SeqCst), 2);
            assert_eq!(provider_calls.load(Ordering::SeqCst), 3);
        });
    }

    #[test]
    fn local_mock_s3_output_commit_rolls_back_after_ambiguous_attempt_followed_by_503() {
        let put_calls = Arc::new(AtomicUsize::new(0));
        let deleted = Arc::new(AtomicBool::new(false));
        let put_srv = Arc::clone(&put_calls);
        let del_srv = Arc::clone(&deleted);
        let server = MockS3Server::start(move |request, _| {
            if request.method == "PUT" {
                let n = put_srv.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 1 {
                    // Attempt 1 committed server-side then lost the connection (ambiguous).
                    return MockResponse::drop_connection();
                }
                // Attempt 2 fails with 503 SlowDown (non-ambiguous final error).
                return MockResponse::error(503, "SlowDown", "slow down");
            }
            if request.method == "DELETE" {
                del_srv.store(true, Ordering::SeqCst);
                return MockResponse::empty_ok();
            }
            MockResponse::empty_ok()
        });

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let creds = Arc::new(crate::s3::credentials::CredentialsCache::new(Some(
                crate::s3::credentials::Credentials::new("k", "s", None, None).into_provider(),
            )));
            let shared = crate::s3::S3Shared {
                transport: crate::s3::S3Transport::new(Duration::from_secs(5)),
                credentials: creds,
                default_region: Some("us-east-1".to_string()),
                no_sign_request: false,
            };
            let client = crate::s3::S3Client::new(
                &shared,
                "bkt",
                Some("us-east-1"),
                Some(&server.endpoint()),
                true,
            )
            .unwrap();
            let out = crate::s3_output::S3Output::new_with_retry(
                client,
                "bkt",
                "out/",
                5,
                1024 * 1024,
                2,
                0,
            );
            use crate::parquet_output::AsyncByteSink;
            let sink = crate::s3_output::PartSink::S3(Arc::clone(&out));
            let mut writer = sink.open(0).await.unwrap();
            writer
                .write(bytes::Bytes::from_static(b"parquet-bytes"))
                .await
                .unwrap();
            writer.complete().await.unwrap();

            let err = out
                .commit(&[crate::core::OutputPart {
                    index: 0,
                    rows: 1,
                    ..Default::default()
                }])
                .await
                .expect_err("commit should fail after attempt 1 drop + attempt 2 503");
            assert!(
                err.message.contains("cannot commit"),
                "unexpected error: {err:?}"
            );
            assert_eq!(put_calls.load(Ordering::SeqCst), 2);
            assert!(
                deleted.load(Ordering::SeqCst),
                "rollback MUST delete object when an earlier retry attempt had an ambiguous outcome"
            );
        });
    }

    #[test]
    fn checkpoint_cas_from_etag_filters_weak_and_empty_etags() {
        assert_eq!(
            super::checkpoint_cas_from_etag(Some("\"abc123\"".into())),
            super::CheckpointCas::Etag("\"abc123\"".into())
        );
        assert_eq!(
            super::checkpoint_cas_from_etag(Some("  \"abc123\"  ".into())),
            super::CheckpointCas::Etag("\"abc123\"".into())
        );
        assert_eq!(
            super::checkpoint_cas_from_etag(Some("W/\"weak-etag\"".into())),
            super::CheckpointCas::Unconditional
        );
        assert_eq!(
            super::checkpoint_cas_from_etag(Some("w/\"weak-lower\"".into())),
            super::CheckpointCas::Unconditional
        );
        assert_eq!(
            super::checkpoint_cas_from_etag(Some("   ".into())),
            super::CheckpointCas::Unconditional
        );
        assert_eq!(
            super::checkpoint_cas_from_etag(None),
            super::CheckpointCas::Unconditional
        );
    }

    fn test_checkpoint_identity() -> crate::checkpoint::CheckpointIdentity {
        crate::checkpoint::CheckpointIdentity {
            bucket: "src".into(),
            prefix: String::new(),
            endpoint_url: None,
            delimiter: String::new(),
            max_keys: None,
            versions: false,
            target: None,
            compare: None,
        }
    }

    #[test]
    fn put_checkpoint_recovers_from_ambiguous_500_then_self_412_and_refreshes_cas() {
        let store = Arc::new(Mutex::new(Option::<(Vec<u8>, String)>::None));
        let cp_puts = Arc::new(AtomicUsize::new(0));
        let if_matches_seen = Arc::new(Mutex::new(Vec::<(Option<String>, Option<String>)>::new()));
        let store_srv = Arc::clone(&store);
        let puts_srv = Arc::clone(&cp_puts);
        let hdrs_srv = Arc::clone(&if_matches_seen);

        let server = MockS3Server::start(move |request, _| {
            if request.path.ends_with("/_checkpoint") {
                if request.method == "PUT" {
                    let n = puts_srv.fetch_add(1, Ordering::SeqCst) + 1;
                    let if_match = request.header("if-match").map(ToString::to_string);
                    let if_none_match = request.header("if-none-match").map(ToString::to_string);
                    hdrs_srv
                        .lock()
                        .unwrap()
                        .push((if_match.clone(), if_none_match.clone()));
                    let mut guard = store_srv.lock().unwrap();
                    if n == 1 {
                        // Attempt 1 persists on S3 with new strong ETag, then returns 500.
                        *guard = Some((request.body.clone(), "\"etag-v1\"".to_string()));
                        return MockResponse::error(
                            500,
                            "InternalError",
                            "injected post-write 500",
                        );
                    }
                    if if_none_match.as_deref() == Some("*") && guard.is_some() {
                        return MockResponse::error(412, "PreconditionFailed", "already exists");
                    }
                    if let Some(expected) = if_match.as_deref() {
                        let cur = guard.as_ref().map(|(_, e)| e.as_str());
                        if cur != Some(expected) {
                            return MockResponse::error(412, "PreconditionFailed", "etag mismatch");
                        }
                    }
                    let next_etag = format!("\"etag-v{n}\"");
                    *guard = Some((request.body.clone(), next_etag.clone()));
                    return MockResponse {
                        status: 200,
                        headers: vec![("ETag".to_string(), next_etag)],
                        body: Vec::new(),
                        drop_conn: false,
                    };
                }
                if request.method == "GET" {
                    let guard = store_srv.lock().unwrap();
                    if let Some((bytes, etag)) = guard.as_ref() {
                        return MockResponse {
                            status: 200,
                            headers: vec![("ETag".to_string(), etag.clone())],
                            body: bytes.clone(),
                            drop_conn: false,
                        };
                    }
                    return MockResponse::error(404, "NoSuchKey", "not found");
                }
            }
            MockResponse::empty_ok()
        });

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let creds = Arc::new(crate::s3::credentials::CredentialsCache::new(Some(
                crate::s3::credentials::Credentials::new("k", "s", None, None).into_provider(),
            )));
            let shared = crate::s3::S3Shared {
                transport: crate::s3::S3Transport::new(Duration::from_secs(5)),
                credentials: creds,
                default_region: Some("us-east-1".to_string()),
                no_sign_request: false,
            };
            let client = crate::s3::S3Client::new(
                &shared,
                "bkt",
                Some("us-east-1"),
                Some(&server.endpoint()),
                true,
            )
            .unwrap();
            let out = crate::s3_output::S3Output::new_with_retry(
                client,
                "bkt",
                "out/",
                5,
                1024 * 1024,
                3,
                0,
            );
            let id = test_checkpoint_identity();
            let cp1 = crate::checkpoint::Checkpoint::new("run1".into(), id.clone(), vec![], vec![])
                .with_seq(1);
            out.put_checkpoint(&cp1)
                .await
                .expect("self-412 after ambiguous 500 must self-heal via GET verification");

            // Next checkpoint write must carry refreshed If-Match: "etag-v1".
            let cp2 =
                crate::checkpoint::Checkpoint::new("run1".into(), id, vec![], vec![]).with_seq(2);
            out.put_checkpoint(&cp2)
                .await
                .expect("subsequent checkpoint write must succeed with refreshed CAS ETag");

            let hdrs = if_matches_seen.lock().unwrap();
            assert_eq!(hdrs.len(), 3, "expected 2 attempts for cp1 + 1 for cp2");
            assert_eq!(hdrs[0], (None, Some("*".to_string())));
            assert_eq!(hdrs[1], (None, Some("*".to_string())));
            assert_eq!(hdrs[2], (Some("\"etag-v1\"".to_string()), None));
        });
    }

    #[test]
    fn put_checkpoint_indeterminate_when_ambiguous_and_get_fails() {
        let server = MockS3Server::start(move |request, _| {
            if request.path.ends_with("/_checkpoint") {
                if request.method == "PUT" {
                    return MockResponse::drop_connection();
                }
                if request.method == "GET" {
                    return MockResponse::error(500, "InternalError", "get failed");
                }
            }
            MockResponse::empty_ok()
        });

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let creds = Arc::new(crate::s3::credentials::CredentialsCache::new(Some(
                crate::s3::credentials::Credentials::new("k", "s", None, None).into_provider(),
            )));
            let shared = crate::s3::S3Shared {
                transport: crate::s3::S3Transport::new(Duration::from_secs(5)),
                credentials: creds,
                default_region: Some("us-east-1".to_string()),
                no_sign_request: false,
            };
            let client = crate::s3::S3Client::new(
                &shared,
                "bkt",
                Some("us-east-1"),
                Some(&server.endpoint()),
                true,
            )
            .unwrap();
            let out = crate::s3_output::S3Output::new_with_retry(
                client,
                "bkt",
                "out/",
                5,
                1024 * 1024,
                1,
                0,
            );
            let cp = crate::checkpoint::Checkpoint::new(
                "run1".into(),
                test_checkpoint_identity(),
                vec![],
                vec![],
            )
            .with_seq(1);
            let err = out
                .put_checkpoint(&cp)
                .await
                .expect_err("ambiguous PUT + failed GET must error");
            assert!(
                matches!(err, crate::s3_output::PutCheckpointError::Indeterminate(_)),
                "expected Indeterminate to protect committed part from blind deletion, got {err:?}"
            );
        });
    }

    #[test]
    fn put_checkpoint_weak_etag_falls_back_to_unconditional() {
        let saw_if_match = Arc::new(AtomicBool::new(false));
        let puts = Arc::new(AtomicUsize::new(0));
        let saw_srv = Arc::clone(&saw_if_match);
        let puts_srv = Arc::clone(&puts);

        let server = MockS3Server::start(move |request, _| {
            if request.path.ends_with("/_checkpoint") && request.method == "PUT" {
                let n = puts_srv.fetch_add(1, Ordering::SeqCst) + 1;
                if request.header("if-match").is_some() {
                    saw_srv.store(true, Ordering::SeqCst);
                    return MockResponse::error(412, "PreconditionFailed", "weak etag rejected");
                }
                return MockResponse {
                    status: 200,
                    headers: vec![("ETag".to_string(), format!("W/\"weak-{n}\""))],
                    body: Vec::new(),
                    drop_conn: false,
                };
            }
            MockResponse::empty_ok()
        });

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let creds = Arc::new(crate::s3::credentials::CredentialsCache::new(Some(
                crate::s3::credentials::Credentials::new("k", "s", None, None).into_provider(),
            )));
            let shared = crate::s3::S3Shared {
                transport: crate::s3::S3Transport::new(Duration::from_secs(5)),
                credentials: creds,
                default_region: Some("us-east-1".to_string()),
                no_sign_request: false,
            };
            let client = crate::s3::S3Client::new(
                &shared,
                "bkt",
                Some("us-east-1"),
                Some(&server.endpoint()),
                true,
            )
            .unwrap();
            let out = crate::s3_output::S3Output::new_with_retry(
                client,
                "bkt",
                "out/",
                5,
                1024 * 1024,
                2,
                0,
            );
            let id = test_checkpoint_identity();
            let cp1 = crate::checkpoint::Checkpoint::new("run1".into(), id.clone(), vec![], vec![])
                .with_seq(1);
            let cp2 =
                crate::checkpoint::Checkpoint::new("run1".into(), id, vec![], vec![]).with_seq(2);
            out.put_checkpoint(&cp1).await.unwrap();
            out.put_checkpoint(&cp2).await.unwrap();
            assert_eq!(puts.load(Ordering::SeqCst), 2);
            assert!(
                !saw_if_match.load(Ordering::SeqCst),
                "weak ETag must never be sent in If-Match"
            );
        });
    }

    #[test]
    fn multipart_complete_ambiguous_self_404_heals_commit_and_single_part() {
        // [P1-S3OUT-MP-SELF-404] Both `commit()` and `commit_single_part()` must
        // self-heal via HeadObject(Content-Length) when attempt 1 of
        // CompleteMultipartUpload persists the object then returns 500, and
        // attempt 2 receives self-404 NoSuchUpload.
        for use_single_part in [false, true] {
            let objects = Arc::new(Mutex::new(std::collections::BTreeMap::<
                String,
                (Vec<u8>, Option<String>, String),
            >::new()));
            let uploads = Arc::new(Mutex::new(std::collections::BTreeMap::<
                String,
                (Option<String>, Vec<(Vec<u8>, String)>),
            >::new()));
            let deleted = Arc::new(Mutex::new(Vec::<String>::new()));
            let complete_calls = Arc::new(AtomicUsize::new(0));
            let head_calls = Arc::new(AtomicUsize::new(0));
            let obj_srv = Arc::clone(&objects);
            let up_srv = Arc::clone(&uploads);
            let del_srv = Arc::clone(&deleted);
            let comp_srv = Arc::clone(&complete_calls);
            let head_srv = Arc::clone(&head_calls);

            let server = MockS3Server::start(move |request, seq| {
                let key = request
                    .path
                    .trim_start_matches('/')
                    .split_once('/')
                    .map(|(_, k)| k.to_string())
                    .unwrap_or_default();
                match request.method.as_str() {
                    "POST" if request.query.contains_key("uploads") => {
                        let uid = format!("uid-{seq}");
                        let run_id = request
                            .headers
                            .iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case("x-amz-meta-s3tl-run-id"))
                            .map(|(_, v)| v.clone());
                        up_srv
                            .lock()
                            .unwrap()
                            .insert(uid.clone(), (run_id, Vec::new()));
                        MockResponse::ok_xml(format!(
                            "<?xml version=\"1.0\"?><InitiateMultipartUploadResult><Bucket>bkt</Bucket><Key>{key}</Key><UploadId>{uid}</UploadId></InitiateMultipartUploadResult>"
                        ))
                    }
                    "PUT" if request.query.contains_key("uploadId") => {
                        let uid = request.query.get("uploadId").cloned().unwrap_or_default();
                        let digest = crate::utils::md5_digest(&request.body);
                        let hex_bytes = crate::utils::encode_md5_hex_32(&digest);
                        let etag = format!("\"{}\"", std::str::from_utf8(&hex_bytes).unwrap());
                        if let Some((_, parts)) = up_srv.lock().unwrap().get_mut(&uid) {
                            parts.push((request.body.clone(), etag.clone()));
                        }
                        MockResponse {
                            status: 200,
                            headers: vec![("ETag".to_string(), etag)],
                            body: Vec::new(),
                            drop_conn: false,
                        }
                    }
                    "POST" if request.query.contains_key("uploadId") => {
                        let uid = request.query.get("uploadId").cloned().unwrap_or_default();
                        let call = comp_srv.fetch_add(1, Ordering::SeqCst) + 1;
                        if let Some((run_id, parts)) = up_srv.lock().unwrap().remove(&uid) {
                            let etags: Vec<&str> = parts.iter().map(|(_, e)| e.as_str()).collect();
                            let merged_etag = crate::utils::s3_multipart_etag(&etags)
                                .unwrap_or_else(|| "\"merged\"".to_string());
                            let merged: Vec<u8> = parts.into_iter().flat_map(|(b, _)| b).collect();
                            obj_srv
                                .lock()
                                .unwrap()
                                .insert(key.clone(), (merged, run_id, merged_etag.clone()));
                            if call == 1 {
                                // Attempt 1 merged & persisted the object, then failed with 500.
                                return MockResponse::error(
                                    500,
                                    "InternalError",
                                    "response lost after merge",
                                );
                            }
                            return MockResponse::ok_xml(format!(
                                "<?xml version=\"1.0\"?><CompleteMultipartUploadResult><Key>{key}</Key><ETag>{merged_etag}</ETag></CompleteMultipartUploadResult>"
                            ));
                        }
                        // Attempt 2 sees uploadId already consumed by attempt 1 -> 404 NoSuchUpload.
                        MockResponse::error(404, "NoSuchUpload", "upload already completed")
                    }
                    "HEAD" => {
                        head_srv.fetch_add(1, Ordering::SeqCst);
                        match obj_srv.lock().unwrap().get(&key) {
                            Some((bytes, run_id, etag)) => {
                                let mut headers = vec![
                                    ("Content-Length".to_string(), bytes.len().to_string()),
                                    ("ETag".to_string(), etag.clone()),
                                ];
                                if let Some(rid) = run_id {
                                    headers
                                        .push(("x-amz-meta-s3tl-run-id".to_string(), rid.clone()));
                                }
                                MockResponse {
                                    status: 200,
                                    headers,
                                    body: Vec::new(),
                                    drop_conn: false,
                                }
                            }
                            None => MockResponse::error(404, "NoSuchKey", "missing"),
                        }
                    }
                    "DELETE" => {
                        del_srv.lock().unwrap().push(key);
                        MockResponse::empty_ok()
                    }
                    _ => MockResponse::empty_ok(),
                }
            });

            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                use crate::parquet_output::AsyncByteSink;
                let creds = Arc::new(crate::s3::credentials::CredentialsCache::new(Some(
                    crate::s3::credentials::Credentials::new("k", "s", None, None).into_provider(),
                )));
                let shared = crate::s3::S3Shared {
                    transport: crate::s3::S3Transport::new(Duration::from_secs(5)),
                    credentials: creds,
                    default_region: Some("us-east-1".to_string()),
                    no_sign_request: false,
                };
                let client = crate::s3::S3Client::new(
                    &shared,
                    "bkt",
                    Some("us-east-1"),
                    Some(&server.endpoint()),
                    true,
                )
                .unwrap();
                // 64-byte multipart part threshold so a 128-byte part uses Multipart Upload.
                let out =
                    crate::s3_output::S3Output::new_with_retry(client, "bkt", "out/", 5, 64, 3, 0);
                let sink = crate::s3_output::PartSink::S3(Arc::clone(&out));
                let mut writer = sink.open(0).await.unwrap();
                let payload = bytes::Bytes::from(vec![b'P'; 128]);
                writer.write(payload.clone()).await.unwrap();
                writer.complete().await.unwrap();

                if use_single_part {
                    let (name, bytes) = out
                        .commit_single_part(0)
                        .await
                        .expect("commit_single_part must self-heal on ambiguous self-404");
                    assert_eq!(bytes, 128);
                    let key = format!("out/{name}");
                    assert_eq!(
                        objects.lock().unwrap().get(&key).map(|v| &v.0),
                        Some(&payload.to_vec())
                    );
                } else {
                    let committed = out
                        .commit(&[crate::core::OutputPart {
                            index: 0,
                            rows: 10,
                            objects: 10,
                            folders: 0,
                            data_bytes: 128,
                            min_key: Some("a".to_string()),
                            max_key: Some("z".to_string()),
                            diff: crate::core::DiffCounts::default(),
                            prefix_sketch: Vec::new(),
                        }])
                        .await
                        .expect("commit must self-heal on ambiguous self-404");
                    assert_eq!(committed.len(), 1);
                    assert_eq!(committed[0].bytes, 128);
                    let key = committed[0]
                        .url
                        .strip_prefix("s3://bkt/")
                        .unwrap()
                        .to_string();
                    assert_eq!(
                        objects.lock().unwrap().get(&key).map(|v| &v.0),
                        Some(&payload.to_vec())
                    );
                }
                assert_eq!(
                    complete_calls.load(Ordering::SeqCst),
                    2,
                    "expected attempt 1 (500) + attempt 2 (self-404)"
                );
                assert!(
                    head_calls.load(Ordering::SeqCst) >= 1,
                    "expected HeadObject verification after ambiguous self-404"
                );
                assert!(
                    deleted.lock().unwrap().is_empty(),
                    "healed multipart part must NEVER be deleted: {:?}",
                    deleted.lock().unwrap()
                );
            });
        }
    }

    #[test]
    fn put_checkpoint_501_fallback_runs_fail_closed_head_check() {
        // [P1-S3OUT-501-DEADCODE] HTTP 501 must NOT be marked ever_ambiguous:
        // when `_checkpoint` is absent, HEAD 404 -> unconditional PUT succeeds;
        // when `_checkpoint` already exists, HEAD 200 -> fail-closed rejection.
        for already_exists in [false, true] {
            let objects = Arc::new(Mutex::new(
                std::collections::BTreeMap::<String, Vec<u8>>::new(),
            ));
            if already_exists {
                objects
                    .lock()
                    .unwrap()
                    .insert("out/_checkpoint".to_string(), b"existing".to_vec());
            }
            let head_calls = Arc::new(AtomicUsize::new(0));
            let obj_srv = Arc::clone(&objects);
            let head_srv = Arc::clone(&head_calls);

            let server = MockS3Server::start(move |request, _| {
                let key = request
                    .path
                    .trim_start_matches('/')
                    .split_once('/')
                    .map(|(_, k)| k.to_string())
                    .unwrap_or_default();
                match request.method.as_str() {
                    "PUT" => {
                        if request.header("if-none-match").is_some()
                            || request.header("if-match").is_some()
                        {
                            return MockResponse::error(
                                501,
                                "NotImplemented",
                                "conditional headers unsupported",
                            );
                        }
                        obj_srv.lock().unwrap().insert(key, request.body.clone());
                        MockResponse::empty_ok()
                    }
                    "HEAD" => {
                        head_srv.fetch_add(1, Ordering::SeqCst);
                        if obj_srv.lock().unwrap().contains_key(&key) {
                            MockResponse::empty_ok()
                        } else {
                            MockResponse::error(404, "NoSuchKey", "missing")
                        }
                    }
                    _ => MockResponse::empty_ok(),
                }
            });

            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let creds = Arc::new(crate::s3::credentials::CredentialsCache::new(Some(
                    crate::s3::credentials::Credentials::new("k", "s", None, None).into_provider(),
                )));
                let shared = crate::s3::S3Shared {
                    transport: crate::s3::S3Transport::new(Duration::from_secs(5)),
                    credentials: creds,
                    default_region: Some("us-east-1".to_string()),
                    no_sign_request: false,
                };
                let client = crate::s3::S3Client::new(
                    &shared,
                    "bkt",
                    Some("us-east-1"),
                    Some(&server.endpoint()),
                    true,
                )
                .unwrap();
                let out = crate::s3_output::S3Output::new_with_retry(
                    client,
                    "bkt",
                    "out/",
                    5,
                    1024 * 1024,
                    2,
                    0,
                );
                let cp = crate::checkpoint::Checkpoint::new(
                    "run1".into(),
                    test_checkpoint_identity(),
                    vec![],
                    vec![],
                )
                .with_seq(1);
                let res = out.put_checkpoint(&cp).await;
                assert_eq!(head_calls.load(Ordering::SeqCst), 1);
                if already_exists {
                    assert!(
                        matches!(
                            res,
                            Err(crate::s3_output::PutCheckpointError::NotPersisted(_))
                        ),
                        "501 fallback must fail closed when HEAD sees existing _checkpoint: {res:?}"
                    );
                    assert_eq!(
                        objects.lock().unwrap().get("out/_checkpoint"),
                        Some(&b"existing".to_vec())
                    );
                } else {
                    res.expect("501 fallback must succeed after HEAD 404");
                    assert!(objects.lock().unwrap().contains_key("out/_checkpoint"));
                }
            });
        }
    }

    #[test]
    fn verify_multipart_landed_requires_exact_content_length_and_identity() {
        // [P3-MP-HEAD-NO-LENGTH] & [P1-1]: HEAD must prove BOTH exact Content-Length
        // AND identity (`x-amz-meta-s3tl-run-id` match, or standard multipart ETag
        // match when run_id is absent) before certifying an ambiguous upload.
        let part1 = "0123456789abcdef0123456789abcdef";
        let part2 = "fedcba9876543210fedcba9876543210";
        let valid_mp_etag = crate::utils::s3_multipart_etag(&[part1, part2]).unwrap();
        let parts = vec![
            crate::s3::CompletedPart {
                part_number: 1,
                etag: format!("\"{part1}\""),
            },
            crate::s3::CompletedPart {
                part_number: 2,
                etag: format!("\"{part2}\""),
            },
        ];
        for (mode, expect_landed) in [
            ("missing_length_with_etag", false),
            ("wrong_length", false),
            ("same_length_stale_etag_no_run_id", false),
            ("same_length_wrong_run_id_even_if_etag_matches", false),
            ("same_length_matching_run_id", true),
            ("same_length_matching_mp_etag_no_run_id", true),
        ] {
            let valid_mp_etag_srv = valid_mp_etag.clone();
            let server = MockS3Server::start(move |request, _| {
                if request.method == "HEAD" {
                    let headers = match mode {
                        "missing_length_with_etag" => {
                            vec![("ETag".to_string(), valid_mp_etag_srv.clone())]
                        }
                        "wrong_length" => vec![
                            ("Content-Length".to_string(), "123".to_string()),
                            ("ETag".to_string(), valid_mp_etag_srv.clone()),
                        ],
                        "same_length_stale_etag_no_run_id" => vec![
                            ("Content-Length".to_string(), "4096".to_string()),
                            (
                                "ETag".to_string(),
                                "\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-2\"".to_string(),
                            ),
                        ],
                        "same_length_wrong_run_id_even_if_etag_matches" => vec![
                            ("Content-Length".to_string(), "4096".to_string()),
                            ("ETag".to_string(), valid_mp_etag_srv.clone()),
                            ("x-amz-meta-s3tl-run-id".to_string(), "deadbeef".to_string()),
                        ],
                        "same_length_matching_run_id" => vec![
                            ("Content-Length".to_string(), "4096".to_string()),
                            ("ETag".to_string(), "\"opaque-kms-etag\"".to_string()),
                            ("x-amz-meta-s3tl-run-id".to_string(), "abcd1234".to_string()),
                        ],
                        "same_length_matching_mp_etag_no_run_id" => vec![
                            ("Content-Length".to_string(), "4096".to_string()),
                            ("ETag".to_string(), valid_mp_etag_srv.clone()),
                        ],
                        _ => unreachable!(),
                    };
                    return MockResponse {
                        status: 200,
                        headers,
                        body: Vec::new(),
                        drop_conn: false,
                    };
                }
                MockResponse::empty_ok()
            });

            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let creds = Arc::new(crate::s3::credentials::CredentialsCache::new(Some(
                    crate::s3::credentials::Credentials::new("k", "s", None, None).into_provider(),
                )));
                let shared = crate::s3::S3Shared {
                    transport: crate::s3::S3Transport::new(Duration::from_secs(5)),
                    credentials: creds,
                    default_region: Some("us-east-1".to_string()),
                    no_sign_request: false,
                };
                let client = crate::s3::S3Client::new(
                    &shared,
                    "bkt",
                    Some("us-east-1"),
                    Some(&server.endpoint()),
                    true,
                )
                .unwrap();
                let out = crate::s3_output::S3Output::new_with_retry(
                    client,
                    "bkt",
                    "out/",
                    5,
                    1024 * 1024,
                    2,
                    0,
                );
                out.set_run_tag("abcd1234".to_string());
                let landed = out
                    .verify_multipart_landed("out/part-abcd1234-00000.parquet", 4096, &parts)
                    .await;
                assert_eq!(
                    landed, expect_landed,
                    "mode={mode} expected verify_multipart_landed={expect_landed}"
                );
            });
        }
    }

    #[test]
    fn upload_part_empty_quoted_etag_fails_closed_and_aborts_upload() {
        // [P3-1]: UploadPart returning `ETag: ""` (empty quoted ETag) must be
        // rejected fail-closed and trigger AbortMultipartUpload instead of
        // forwarding an empty ETag into CompleteMultipartUpload.
        use crate::parquet_output::AsyncByteSink as _;

        let aborts = Arc::new(AtomicUsize::new(0));
        let completes = Arc::new(AtomicUsize::new(0));
        let aborts_srv = Arc::clone(&aborts);
        let completes_srv = Arc::clone(&completes);
        let server = MockS3Server::start(move |req, _| {
            if req.method == "POST" && req.query.contains_key("uploads") {
                return MockResponse::ok_xml(
                    r#"<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>bkt</Bucket><Key>out/part-00000.parquet</Key><UploadId>up-empty-etag</UploadId></InitiateMultipartUploadResult>"#
                        .to_string(),
                );
            }
            if req.method == "PUT" && req.query.contains_key("partNumber") {
                return MockResponse {
                    status: 200,
                    headers: vec![("ETag".to_string(), "\"\"".to_string())],
                    body: Vec::new(),
                    drop_conn: false,
                };
            }
            if req.method == "POST" && req.query.contains_key("uploadId") {
                completes_srv.fetch_add(1, Ordering::SeqCst);
                return MockResponse::ok_xml(
                    r#"<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><ETag>"bad"</ETag></CompleteMultipartUploadResult>"#
                        .to_string(),
                );
            }
            if req.method == "DELETE" && req.query.contains_key("uploadId") {
                aborts_srv.fetch_add(1, Ordering::SeqCst);
                return MockResponse {
                    status: 204,
                    headers: Vec::new(),
                    body: Vec::new(),
                    drop_conn: false,
                };
            }
            MockResponse::empty_ok()
        });

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let creds = Arc::new(crate::s3::credentials::CredentialsCache::new(Some(
                crate::s3::credentials::Credentials::new("k", "s", None, None).into_provider(),
            )));
            let shared = crate::s3::S3Shared {
                transport: crate::s3::S3Transport::new(Duration::from_secs(5)),
                credentials: creds,
                default_region: Some("us-east-1".to_string()),
                no_sign_request: false,
            };
            let client = crate::s3::S3Client::new(
                &shared,
                "bkt",
                Some("us-east-1"),
                Some(&server.endpoint()),
                true,
            )
            .unwrap();
            let out =
                crate::s3_output::S3Output::new_with_retry(client, "bkt", "out/", 5, 64, 2, 0);
            let sink = crate::s3_output::PartSink::S3(Arc::clone(&out));
            let mut writer = sink.open(0).await.unwrap();
            let payload = bytes::Bytes::from(vec![b'X'; 128]);
            let write_res = writer.write(payload).await;
            let comp_res = if write_res.is_ok() {
                writer.complete().await
            } else {
                write_res
            };
            assert!(
                comp_res.is_err(),
                "UploadPart with empty quoted ETag \"\" must fail closed"
            );
            out.abort_all().await;
            assert_eq!(
                completes.load(Ordering::SeqCst),
                0,
                "CompleteMultipartUpload must never be called when UploadPart ETag is empty"
            );
            assert!(
                aborts.load(Ordering::SeqCst) >= 1,
                "AbortMultipartUpload must be called after empty UploadPart ETag"
            );
        });
    }
}
