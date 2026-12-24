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

    // Commit-phase retry_call_with_abort ignores `quit` (only responds to sibling `abort`).
    let abort = (AtomicBool::new(false), Notify::new());
    let ok = out
        .retry_call_with_abort(Duration::from_secs(1), &abort, || async {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok::<u32, S3Error>(42)
        })
        .await;
    assert_eq!(ok.unwrap(), 42);
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    // When sibling `abort` is already armed, returns Interrupted { attempted: false } without sending.
    abort.0.store(true, Ordering::Release);
    let err2 = out
        .retry_call_with_abort(Duration::from_secs(1), &abort, || async {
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
        .retry_call_with_abort(Duration::from_secs(1), &abort, || {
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
        query: HashMap<String, String>,
        headers: Vec<(String, String)>,
    }

    struct MockResponse {
        status: u16,
        body: Vec<u8>,
        drop_conn: bool,
    }

    impl MockResponse {
        fn ok_xml(xml: String) -> Self {
            Self {
                status: 200,
                body: xml.into_bytes(),
                drop_conn: false,
            }
        }
        fn empty_ok() -> Self {
            Self {
                status: 200,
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
                body: xml.into_bytes(),
                drop_conn: false,
            }
        }
        fn drop_connection() -> Self {
            Self {
                status: 200,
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
                    query: r.query.clone(),
                    headers: r.headers.clone(),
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
                                let mut query = HashMap::new();
                                if let Some((_, q)) = target.split_once('?') {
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
                                let mut have = buf.len() - header_end;
                                while have < content_len {
                                    match stream.read(&mut tmp) {
                                        Ok(0) | Err(_) => break,
                                        Ok(n) => have += n,
                                    }
                                }
                                let req = RecordedRequest {
                                    method,
                                    query,
                                    headers,
                                };
                                let s = seq_c.fetch_add(1, Ordering::SeqCst);
                                let resp = handler_c(&req, s);
                                reqs_c.lock().unwrap().push(req);
                                if resp.drop_conn {
                                    drop(stream);
                                    return;
                                }
                                let hdr = format!(
                                    "HTTP/1.1 {} OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                    resp.status,
                                    resp.body.len()
                                );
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
                .create_multipart_upload("out/part-00000.parquet", "application/octet-stream")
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
}
