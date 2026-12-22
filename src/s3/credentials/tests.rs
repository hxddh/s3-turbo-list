use super::*;
use crate::s3::pool::S3Transport;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

// ── CredentialsCache single-flight & cooldown invariants ──

#[derive(Debug)]
struct CountingRotatingProvider {
    calls: Arc<AtomicUsize>,
    rotate: bool,
}

impl CredentialsProvider for CountingRotatingProvider {
    fn provide_credentials(&self) -> CredsFuture<'_> {
        let calls = Arc::clone(&self.calls);
        let rotate = self.rotate;
        Box::pin(async move {
            let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
            tokio::time::sleep(Duration::from_millis(15)).await;
            let suffix = if rotate { n } else { 1 };
            Ok(Credentials::new(
                format!("AKIA{suffix:016}"),
                format!("secret-{suffix}"),
                Some(format!("token-{suffix}")),
                None,
            ))
        })
    }
}

#[tokio::test]
async fn refresh_after_expiry_is_single_flight_and_rotates_cached_token() {
    let calls = Arc::new(AtomicUsize::new(0));
    let cache = Arc::new(CredentialsCache::new(Some(Arc::new(
        CountingRotatingProvider {
            calls: Arc::clone(&calls),
            rotate: true,
        },
    ))));
    let first = cache.get().await.unwrap();
    assert_eq!(first.session_token.as_deref(), Some("token-1"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let (r1, r2) = tokio::join!(
        cache.refresh_after_expiry(&first),
        cache.refresh_after_expiry(&first),
    );
    assert!(r1.unwrap());
    assert!(r2.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    let updated = cache.get().await.unwrap();
    assert_eq!(updated.session_token.as_deref(), Some("token-2"));
}

#[tokio::test]
async fn refresh_after_expiry_arms_cooldown_on_unchanged_static_credentials() {
    let calls = Arc::new(AtomicUsize::new(0));
    let cache = Arc::new(CredentialsCache::new(Some(Arc::new(
        CountingRotatingProvider {
            calls: Arc::clone(&calls),
            rotate: false,
        },
    ))));
    let first = cache.get().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    assert!(!cache.refresh_after_expiry(&first).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    assert!(!cache.refresh_after_expiry(&first).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn soft_refresh_failure_cooldown_does_not_block_refresh_after_expiry() {
    #[derive(Debug)]
    struct SoftCooldownThenRotateProvider(Arc<AtomicUsize>);
    impl CredentialsProvider for SoftCooldownThenRotateProvider {
        fn provide_credentials(&self) -> CredsFuture<'_> {
            let calls = Arc::clone(&self.0);
            Box::pin(async move {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                match n {
                    1 => Ok(Credentials::new(
                        "TESTKEY0000000000001",
                        "secret-1",
                        Some("token-1".into()),
                        Some(SystemTime::now() + Duration::from_secs(30)),
                    )),
                    _ => Ok(Credentials::new(
                        "TESTKEY0000000000002",
                        "secret-2",
                        Some("token-2".into()),
                        Some(SystemTime::now() + Duration::from_secs(3600)),
                    )),
                }
            })
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let cache = Arc::new(CredentialsCache::new(Some(Arc::new(
        SoftCooldownThenRotateProvider(Arc::clone(&calls)),
    ))));
    let c1 = cache.get().await.unwrap();
    assert_eq!(c1.session_token.as_deref(), Some("token-1"));
    assert!(cache.in_cooldown());
    assert!(!cache.in_expiry_cooldown());
    assert!(cache.refresh_after_expiry(&c1).await.unwrap());
    let c2 = cache.get().await.unwrap();
    assert_eq!(c2.session_token.as_deref(), Some("token-2"));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn refresh_after_head_rejection_rate_limits_rotating_provider() {
    let calls = Arc::new(AtomicUsize::new(0));
    let cache = Arc::new(CredentialsCache::new(Some(Arc::new(
        CountingRotatingProvider {
            calls: Arc::clone(&calls),
            rotate: true,
        },
    ))));
    let c1 = cache.get().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    assert!(cache.refresh_after_head_rejection(&c1).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let c2 = cache.get().await.unwrap();
    assert_eq!(c2.session_token.as_deref(), Some("token-2"));

    assert!(!cache.refresh_after_head_rejection(&c2).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn session_token_whitespace_is_trimmed() {
    let mk = |tok: Option<String>| {
        Arc::new(CredentialsCache::new(Some(
            Credentials::new("TESTKEY0000000000001", "secret", tok, None).into_provider(),
        )))
    };
    let cache = mk(Some("  tok-trimmed\r\n".into()));
    let creds = cache.get().await.unwrap();
    assert_eq!(creds.session_token.as_deref(), Some("tok-trimmed"));

    let blank_cache = mk(Some("   \t\n ".into()));
    let blank_creds = blank_cache.get().await.unwrap();
    assert_eq!(blank_creds.session_token, None);
}

#[tokio::test]
async fn soft_cooldown_never_returns_locally_expired_credentials() {
    #[derive(Debug)]
    struct ShortLivedThenFailProvider(Arc<AtomicUsize>);
    impl CredentialsProvider for ShortLivedThenFailProvider {
        fn provide_credentials(&self) -> CredsFuture<'_> {
            let n = self.0.fetch_add(1, Ordering::SeqCst) + 1;
            Box::pin(async move {
                if n == 1 {
                    let exp = SystemTime::now() + Duration::from_millis(80);
                    Ok(Credentials::new(
                        "TESTEXPSOFT000000001",
                        "secret-1",
                        Some("token-1".into()),
                        Some(exp),
                    ))
                } else {
                    Err(CredsError::Transient(
                        "STS returned HTTP 503 Service Unavailable".into(),
                    ))
                }
            })
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let cache = Arc::new(CredentialsCache::new(Some(Arc::new(
        ShortLivedThenFailProvider(Arc::clone(&calls)),
    ))));

    let c1 = cache.get().await.unwrap();
    assert_eq!(c1.session_token.as_deref(), Some("token-1"));
    assert!(cache.cooldown_until_ms.load(Ordering::Acquire) > 0);
    assert_eq!(
        cache.expired_cred_cooldown_until_ms.load(Ordering::Acquire),
        0
    );

    tokio::time::sleep(Duration::from_millis(100)).await;
    let err = cache.get().await.unwrap_err();
    assert!(matches!(err, CredsError::Transient(_)), "got {err:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn refresh_after_expiry_propagates_transient_error_without_arming_expiry_cooldown() {
    #[derive(Debug)]
    struct OkThenTransientProvider(Arc<AtomicUsize>);
    impl CredentialsProvider for OkThenTransientProvider {
        fn provide_credentials(&self) -> CredsFuture<'_> {
            let n = self.0.fetch_add(1, Ordering::SeqCst) + 1;
            Box::pin(async move {
                if n == 1 {
                    Ok(Credentials::new(
                        "TESTTRANSIENT0000001",
                        "secret-1",
                        Some("token-1".into()),
                        None,
                    ))
                } else {
                    Err(CredsError::Transient(
                        "STS returned HTTP 503 Service Unavailable".into(),
                    ))
                }
            })
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let cache = Arc::new(CredentialsCache::new(Some(Arc::new(
        OkThenTransientProvider(Arc::clone(&calls)),
    ))));
    let first = cache.get().await.unwrap();
    let err = cache.refresh_after_expiry(&first).await.unwrap_err();
    assert!(matches!(err, CredsError::Transient(_)), "got {err:?}");
    assert_eq!(cache.expiry_cooldown_until_ms.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn soft_refresh_preserves_expiry_cooldown_when_credentials_unchanged() {
    #[derive(Debug)]
    struct StaticExpiringProvider(Arc<AtomicUsize>);
    impl CredentialsProvider for StaticExpiringProvider {
        fn provide_credentials(&self) -> CredsFuture<'_> {
            self.0.fetch_add(1, Ordering::SeqCst);
            let exp = SystemTime::now() + Duration::from_secs(20);
            Box::pin(async move {
                Ok(Credentials::new(
                    "TESTSTATICCOOLDOWN01",
                    "secret-same",
                    Some("token-same".into()),
                    Some(exp),
                ))
            })
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let cache = Arc::new(CredentialsCache::new(Some(Arc::new(
        StaticExpiringProvider(Arc::clone(&calls)),
    ))));
    let first = cache.get().await.unwrap();
    assert!(!cache.refresh_after_expiry(&first).await.unwrap());
    let armed = cache.expiry_cooldown_until_ms.load(Ordering::Acquire);
    assert!(armed > 0);

    cache.cooldown_until_ms.store(0, Ordering::Release);
    let _ = cache.get().await.unwrap();
    assert_eq!(
        cache.expiry_cooldown_until_ms.load(Ordering::Acquire),
        armed
    );
}

#[tokio::test(start_paused = true)]
async fn refresh_after_expiry_transient_failure_deduplicates_concurrent_wave_and_recovers() {
    #[derive(Debug)]
    struct WaveProvider {
        calls: Arc<AtomicUsize>,
        fail_transient: Arc<AtomicBool>,
    }
    impl CredentialsProvider for WaveProvider {
        fn provide_credentials(&self) -> CredsFuture<'_> {
            let calls = Arc::clone(&self.calls);
            let fail = self.fail_transient.load(Ordering::Acquire);
            Box::pin(async move {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                tokio::time::sleep(Duration::from_millis(25)).await;
                if fail {
                    return Err(CredsError::Transient(
                        "STS returned HTTP 503 ServiceUnavailable".into(),
                    ));
                }
                Ok(Credentials::new(
                    format!("TESTWAVE{n:012}"),
                    format!("secret-{n}"),
                    Some(format!("tok-{n}")),
                    Some(SystemTime::now() + Duration::from_secs(3600)),
                ))
            })
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let fail_transient = Arc::new(AtomicBool::new(false));
    let cache = Arc::new(CredentialsCache::new(Some(Arc::new(WaveProvider {
        calls: Arc::clone(&calls),
        fail_transient: Arc::clone(&fail_transient),
    }))));

    let first = cache.get().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    fail_transient.store(true, Ordering::Release);
    let mut handles = Vec::with_capacity(64);
    for _ in 0..64 {
        let c = Arc::clone(&cache);
        let f = Arc::clone(&first);
        handles.push(tokio::spawn(
            async move { c.refresh_after_expiry(&f).await },
        ));
    }
    for h in handles {
        assert!(matches!(h.await.unwrap(), Err(CredsError::Transient(_))));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(cache.expiry_cooldown_until_ms.load(Ordering::Acquire), 0);

    fail_transient.store(false, Ordering::Release);
    assert!(cache.refresh_after_expiry(&first).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn refresh_cold_start_and_cancelled_leader_hand_over_cleanly() {
    #[derive(Debug)]
    struct ColdFailProvider(Arc<AtomicUsize>);
    impl CredentialsProvider for ColdFailProvider {
        fn provide_credentials(&self) -> CredsFuture<'_> {
            let calls = Arc::clone(&self.0);
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(20)).await;
                Err(CredsError::Transient("IMDS HTTP 503 timeout".into()))
            })
        }
    }
    let cold_calls = Arc::new(AtomicUsize::new(0));
    let cold_cache = Arc::new(CredentialsCache::new(Some(Arc::new(ColdFailProvider(
        Arc::clone(&cold_calls),
    )))));
    let mut hs = Vec::with_capacity(64);
    for _ in 0..64 {
        let c = Arc::clone(&cold_cache);
        hs.push(tokio::spawn(async move { c.get().await }));
    }
    for h in hs {
        assert!(matches!(h.await.unwrap(), Err(CredsError::Transient(_))));
    }
    assert_eq!(cold_calls.load(Ordering::SeqCst), 1);

    #[derive(Debug)]
    struct CancelProvider {
        calls: Arc<AtomicUsize>,
        entered: Arc<Notify>,
        gate: Arc<AtomicBool>,
    }
    impl CredentialsProvider for CancelProvider {
        fn provide_credentials(&self) -> CredsFuture<'_> {
            let calls = Arc::clone(&self.calls);
            let entered = Arc::clone(&self.entered);
            let gate = Arc::clone(&self.gate);
            Box::pin(async move {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                entered.notify_waiters();
                if n == 1 && !gate.load(Ordering::Acquire) {
                    std::future::pending::<()>().await;
                }
                Ok(Credentials::new(
                    format!("TESTHANDOVER{n:08}"),
                    "secret-ok",
                    Some("tok-ok".into()),
                    Some(SystemTime::now() + Duration::from_secs(3600)),
                ))
            })
        }
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(Notify::new());
    let gate = Arc::new(AtomicBool::new(false));
    let cache = Arc::new(CredentialsCache::new(Some(Arc::new(CancelProvider {
        calls: Arc::clone(&calls),
        entered: Arc::clone(&entered),
        gate: Arc::clone(&gate),
    }))));

    let leader_cache = Arc::clone(&cache);
    let leader = tokio::spawn(async move { leader_cache.get().await });
    entered.notified().await;

    let waiter_cache = Arc::clone(&cache);
    let waiter = tokio::spawn(async move { waiter_cache.get().await });
    tokio::task::yield_now().await;

    leader.abort();
    let creds = waiter.await.unwrap().unwrap();
    assert_eq!(creds.access_key_id, "TESTHANDOVER00000002");
}

// ── Native INI parser & profile role-chaining tests ──

#[test]
fn ini_parser_merges_config_and_credentials_skips_nested_and_detects_cycles() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("config");
    let creds = dir.path().join("credentials");

    std::fs::write(
        &cfg,
        "\u{FEFF}# comment
[default]
region = eu-west-1
s3 =
  max_concurrent_requests = 20
  region = should-not-clobber

[profile dev]
region = ap-northeast-1
role_arn = arn:aws:iam::111122223333:role/Dev
source_profile = base

[profile loop_a]
role_arn = arn:aws:iam::111122223333:role/A
source_profile = loop_b

[profile loop_b]
role_arn = arn:aws:iam::111122223333:role/B
source_profile = loop_a

[sso-session corp]
sso_start_url = https://corp.awsapps.com/start
sso_region = us-west-2
",
    )
    .unwrap();

    std::fs::write(
        &creds,
        "; credentials file
[base]
aws_access_key_id = AKIABASE000000000001
aws_secret_access_key = secret-base
",
    )
    .unwrap();

    let files = ini::AwsIniFiles::load_from_paths(Some(&cfg), Some(&creds));
    assert_eq!(
        files
            .profile("default")
            .unwrap()
            .get("region")
            .map(String::as_str),
        Some("eu-west-1")
    );
    assert_eq!(
        files
            .profile("dev")
            .unwrap()
            .get("region")
            .map(String::as_str),
        Some("ap-northeast-1")
    );
    assert_eq!(
        files
            .sso_session("corp")
            .unwrap()
            .get("sso_region")
            .map(String::as_str),
        Some("us-west-2")
    );

    let transport = S3Transport::new(Duration::from_secs(2));
    // Valid static source_profile resolves cleanly.
    let base_p = build_profile_provider(
        &files,
        "base",
        &transport,
        "us-east-1",
        &mut HashSet::new(),
        0,
    )
    .unwrap()
    .expect("base profile must resolve");
    assert!(format!("{base_p:?}").contains("StaticCredentialsProvider"));

    // Valid AssumeRole chain resolves cleanly.
    let dev_p = build_profile_provider(
        &files,
        "dev",
        &transport,
        "us-east-1",
        &mut HashSet::new(),
        0,
    )
    .unwrap()
    .expect("dev role profile must resolve");
    assert!(format!("{dev_p:?}").contains("AssumeRoleProvider"));

    // Circular source_profile must fail cleanly instead of stack-overflowing.
    let err = build_profile_provider(
        &files,
        "loop_a",
        &transport,
        "us-east-1",
        &mut HashSet::new(),
        0,
    )
    .unwrap_err();
    assert!(
        matches!(err, CredsError::Provider(ref m) if m.contains("circular")),
        "expected circular error, got {err:?}"
    );
}

// ── credential_process provider tests ──

#[tokio::test]
async fn credential_process_parses_json_redacts_stderr_and_enforces_timeout() {
    let ok = process::CredentialProcessProvider::new(
        r#"printf '{"Version":1,"AccessKeyId":"AKIAPROC1","SecretAccessKey":"sec-proc","SessionToken":"tok-proc","Expiration":"2030-01-01T00:00:00Z"}'"#.to_string(),
    );
    let creds = ok.provide_credentials().await.unwrap();
    assert_eq!(creds.access_key_id, "AKIAPROC1");
    assert_eq!(creds.secret_access_key, "sec-proc");
    assert_eq!(creds.session_token.as_deref(), Some("tok-proc"));
    assert!(creds.expiry.is_some());

    // Failed command with URL password in stderr must redact password.
    let fail = process::CredentialProcessProvider::new(
        "echo 'cannot reach http://admin:SuperSecretPass@127.0.0.1:9000/auth' >&2; exit 2"
            .to_string(),
    );
    let err = fail.provide_credentials().await.unwrap_err();
    let msg = err.to_string();
    assert!(
        !msg.contains("SuperSecretPass"),
        "stderr secret leaked: {msg}"
    );

    // Malformed JSON must not leak partial secret from stdout.
    let bad_json = process::CredentialProcessProvider::new(
        r#"printf '{"Version":1,"SecretAccessKey":"LEAK_ME_NOT"' "#.to_string(),
    );
    let err = bad_json.provide_credentials().await.unwrap_err();
    assert!(
        !err.to_string().contains("LEAK_ME_NOT"),
        "stdout secret leaked: {err}"
    );

    // Hung command times out as CredsError::Transient.
    let slow = process::CredentialProcessProvider::with_timeout(
        "sleep 5".to_string(),
        Duration::from_millis(120),
    );
    let err = slow.provide_credentials().await.unwrap_err();
    assert!(
        matches!(err, CredsError::Transient(ref m) if m.contains("timed out")),
        "expected Transient timeout, got {err:?}"
    );
}

// ── Container SSRF & local mock HTTP server helper ──

async fn spawn_mock_http<F>(handler: F) -> String
where
    F: Fn(String, String, Vec<(String, String)>, String) -> (u16, &'static str, String)
        + Send
        + Sync
        + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Arc::new(handler);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(4096);
                let mut tmp = [0u8; 2048];
                let header_end = loop {
                    let n = match stream.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                };
                let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
                let mut lines = head.lines();
                let req_line = lines.next().unwrap_or("");
                let mut parts = req_line.split_whitespace();
                let method = parts.next().unwrap_or("GET").to_string();
                let target = parts.next().unwrap_or("/").to_string();
                let mut headers = Vec::new();
                let mut content_len = 0usize;
                for line in lines {
                    if let Some((k, v)) = line.split_once(':') {
                        let kl = k.trim().to_ascii_lowercase();
                        let vt = v.trim().to_string();
                        if kl == "content-length" {
                            content_len = vt.parse().unwrap_or(0);
                        }
                        headers.push((kl, vt));
                    }
                }
                while buf.len() - header_end < content_len {
                    let n = match stream.read(&mut tmp).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                }
                let body = String::from_utf8_lossy(
                    &buf[header_end..(header_end + content_len).min(buf.len())],
                )
                .to_string();

                let (status, content_type, resp_body) = handler(method, target, headers, body);
                let resp = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });
    format!("http://{addr}")
}

#[test]
fn container_uri_ssrf_validation_enforces_allowed_hosts() {
    for ok in [
        "http://127.0.0.1:8080/creds",
        "http://[::1]:8080/creds",
        "http://localhost:8080/creds",
        "http://169.254.170.2/v2/credentials/abc",
        "http://169.254.170.23/v1/credentials",
        "http://[fd00:ec2::23]/v1/credentials",
        "https://creds.internal.example.com/v1/token",
    ] {
        assert!(
            container::validate_container_uri(ok).is_ok(),
            "expected valid container URI: {ok}"
        );
    }

    for bad in [
        "http://169.254.169.254/latest/meta-data/",
        "http://10.0.0.5/steal",
        "http://evil.example.com/creds",
        "http://user:pass@127.0.0.1:8080/creds",
        "https://user:pass@creds.example.com/creds",
        "ftp://127.0.0.1/creds",
    ] {
        assert!(
            container::validate_container_uri(bad).is_err(),
            "expected SSRF rejection for: {bad}"
        );
    }
}

#[tokio::test]
async fn container_provider_fetches_creds_and_rotates_auth_token_file() {
    let dir = tempfile::tempdir().unwrap();
    let tok_path = dir.path().join("auth.tok");
    std::fs::write(&tok_path, "Bearer secret-tok-1\n").unwrap();

    let base = spawn_mock_http(|_method, _target, headers, _body| {
        let auth = headers
            .iter()
            .find(|(k, _)| k == "authorization")
            .map(|(_, v)| v.as_str())
            .unwrap_or("");
        if auth == "Bearer secret-tok-1" {
            (
                200,
                "application/json",
                r#"{"AccessKeyId":"ASIACONT1","SecretAccessKey":"sec1","Token":"t1","Expiration":"2030-01-01T00:00:00Z"}"#.to_string(),
            )
        } else if auth == "Bearer secret-tok-2" {
            (
                200,
                "application/json",
                r#"{"AccessKeyId":"ASIACONT2","SecretAccessKey":"sec2","Token":"t2","Expiration":"2030-01-01T00:00:00Z"}"#.to_string(),
            )
        } else {
            (401, "text/plain", "unauthorized".to_string())
        }
    })
    .await;

    let transport = S3Transport::new(Duration::from_secs(2));
    let provider = container::ContainerCredentialsProvider::from_uri(
        transport,
        &format!("{base}/v1/credentials"),
        None,
        Some(tok_path.clone()),
    )
    .unwrap();

    let c1 = provider.provide_credentials().await.unwrap();
    assert_eq!(c1.access_key_id, "ASIACONT1");

    // Rotate authorization token file on disk and verify next fetch picks it up.
    std::fs::write(&tok_path, "Bearer secret-tok-2\n").unwrap();
    let c2 = provider.provide_credentials().await.unwrap();
    assert_eq!(c2.access_key_id, "ASIACONT2");
}

// ── EC2 IMDSv2 provider tests ──

#[tokio::test]
async fn imds_v2_fetches_role_creds_retries_401_and_honors_disabled() {
    let token_calls = Arc::new(AtomicUsize::new(0));
    let tc = Arc::clone(&token_calls);
    let base = spawn_mock_http(move |method, target, headers, _body| {
        if method == "PUT" && target == "/latest/api/token" {
            let n = tc.fetch_add(1, Ordering::SeqCst) + 1;
            return (200, "text/plain", format!("imds-tok-{n}"));
        }
        let tok = headers
            .iter()
            .find(|(k, _)| k == "x-aws-ec2-metadata-token")
            .map(|(_, v)| v.as_str())
            .unwrap_or("");
        // Force a 401 on the first token to verify automatic IMDSv2 token refresh!
        if tok == "imds-tok-1" {
            return (401, "text/plain", "expired token".to_string());
        }
        if target == "/latest/meta-data/iam/security-credentials/" {
            return (200, "text/plain", "my-ec2-role\n".to_string());
        }
        if target == "/latest/meta-data/iam/security-credentials/my-ec2-role" {
            return (
                200,
                "application/json",
                r#"{"AccessKeyId":"ASIAIMDS1","SecretAccessKey":"sec-imds","Token":"tok-imds","Expiration":"2030-06-01T00:00:00Z"}"#.to_string(),
            );
        }
        (404, "text/plain", "not found".to_string())
    })
    .await;

    let transport = S3Transport::new(Duration::from_secs(2));
    // Disabled IMDS must immediately return Missing without touching network.
    let disabled = container::ImdsV2Provider::with_endpoint_and_disabled(
        transport.clone(),
        base.clone(),
        true,
        false,
    );
    assert!(matches!(
        disabled.provide_credentials().await,
        Err(CredsError::Missing(_))
    ));
    assert_eq!(token_calls.load(Ordering::SeqCst), 0);

    // Enabled IMDS recovers from 401 by refreshing token and returns credentials.
    let enabled =
        container::ImdsV2Provider::with_endpoint_and_disabled(transport, base, false, true);
    let creds = enabled.provide_credentials().await.unwrap();
    assert_eq!(creds.access_key_id, "ASIAIMDS1");
    assert_eq!(creds.session_token.as_deref(), Some("tok-imds"));
    assert_eq!(token_calls.load(Ordering::SeqCst), 2);
}

// ── STS AssumeRole & AssumeRoleWithWebIdentity tests ──

#[tokio::test]
async fn sts_assume_role_and_web_identity_work_over_local_mock() {
    let base = spawn_mock_http(|method, _target, headers, body| {
        assert_eq!(method, "POST");
        if body.contains("Action=AssumeRole&") {
            let auth = headers
                .iter()
                .find(|(k, _)| k == "authorization")
                .map(|(_, v)| v.as_str())
                .unwrap_or("");
            assert!(
                auth.contains("/us-west-2/sts/aws4_request"),
                "expected SigV4 sts scope in Authorization: {auth}"
            );
            assert!(body.contains("ExternalId=ext-42"));
            return (
                200,
                "text/xml",
                r#"<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
                  <AssumeRoleResult>
                    <Credentials>
                      <AccessKeyId>ASIAASSUMED1</AccessKeyId>
                      <SecretAccessKey>assumed-secret</SecretAccessKey>
                      <SessionToken>assumed-tok</SessionToken>
                      <Expiration>2030-05-01T12:00:00Z</Expiration>
                    </Credentials>
                  </AssumeRoleResult>
                </AssumeRoleResponse>"#
                    .to_string(),
            );
        }
        if body.contains("Action=AssumeRoleWithWebIdentity") {
            if body.contains("WebIdentityToken=jwt-v1") {
                return (
                    200,
                    "text/xml",
                    r#"<AssumeRoleWithWebIdentityResponse>
                      <AssumeRoleWithWebIdentityResult>
                        <Credentials>
                          <AccessKeyId>ASIAWEB1</AccessKeyId>
                          <SecretAccessKey>web-sec-1</SecretAccessKey>
                          <SessionToken>web-tok-1</SessionToken>
                          <Expiration>2030-05-01T12:00:00Z</Expiration>
                        </Credentials>
                      </AssumeRoleWithWebIdentityResult>
                    </AssumeRoleWithWebIdentityResponse>"#
                        .to_string(),
                );
            }
            if body.contains("WebIdentityToken=jwt-v2") {
                return (
                    200,
                    "text/xml",
                    r#"<AssumeRoleWithWebIdentityResponse>
                      <AssumeRoleWithWebIdentityResult>
                        <Credentials>
                          <AccessKeyId>ASIAWEB2</AccessKeyId>
                          <SecretAccessKey>web-sec-2</SecretAccessKey>
                          <SessionToken>web-tok-2</SessionToken>
                          <Expiration>2030-05-01T13:00:00Z</Expiration>
                        </Credentials>
                      </AssumeRoleWithWebIdentityResult>
                    </AssumeRoleWithWebIdentityResponse>"#
                        .to_string(),
                );
            }
            return (
                400,
                "text/xml",
                "<ErrorResponse><Error><Code>Throttling</Code><Message>Rate exceeded</Message></Error></ErrorResponse>"
                    .to_string(),
            );
        }
        (400, "text/xml", "<ErrorResponse><Error><Code>AccessDenied</Code><Message>denied</Message></Error></ErrorResponse>".to_string())
    })
    .await;

    let transport = S3Transport::new(Duration::from_secs(2));
    let source = Credentials::new("AKIASRC1", "src-secret", None, None).into_provider();
    let assume = sts::AssumeRoleProvider::new(
        transport.clone(),
        source,
        sts::AssumeRoleConfig {
            role_arn: "arn:aws:iam::111122223333:role/ReadOnly".to_string(),
            role_session_name: "test-session".to_string(),
            external_id: Some("ext-42".to_string()),
            duration_seconds: Some(900),
            region: "us-west-2".to_string(),
            endpoint_override: Some(base.clone()),
        },
    );
    let c = assume.provide_credentials().await.unwrap();
    assert_eq!(c.access_key_id, "ASIAASSUMED1");
    assert_eq!(c.session_token.as_deref(), Some("assumed-tok"));
    assert!(c.expiry.is_some());

    // WebIdentity reads token fresh on every refresh (K8s IRSA projected token rotation).
    let dir = tempfile::tempdir().unwrap();
    let jwt_path = dir.path().join("token");
    std::fs::write(&jwt_path, "jwt-v1\n").unwrap();
    let wi = sts::WebIdentityProvider::new(
        transport,
        sts::WebIdentityConfig {
            role_arn: "arn:aws:iam::111122223333:role/Irsa".to_string(),
            role_session_name: "irsa-sess".to_string(),
            token_file: jwt_path.clone(),
            duration_seconds: None,
            region: "us-west-2".to_string(),
            endpoint_override: Some(base),
        },
    );
    assert_eq!(
        wi.provide_credentials().await.unwrap().access_key_id,
        "ASIAWEB1"
    );

    std::fs::write(&jwt_path, "jwt-v2\n").unwrap();
    assert_eq!(
        wi.provide_credentials().await.unwrap().access_key_id,
        "ASIAWEB2"
    );

    std::fs::write(&jwt_path, "jwt-throttle\n").unwrap();
    let err = wi.provide_credentials().await.unwrap_err();
    assert!(
        matches!(err, CredsError::Transient(ref m) if m.contains("Throttling")),
        "expected Transient throttling, got {err:?}"
    );
}

// ── AWS SSO cache + OIDC refresh + Portal exchange tests ──

#[tokio::test]
async fn sso_provider_refreshes_expired_token_via_oidc_and_fetches_portal_creds() {
    let oidc_calls = Arc::new(AtomicUsize::new(0));
    let oc = Arc::clone(&oidc_calls);
    let base = spawn_mock_http(move |method, target, headers, body| {
        if method == "POST" && target == "/token" {
            oc.fetch_add(1, Ordering::SeqCst);
            assert!(body.contains(r#""grantType":"refresh_token""#));
            return (
                200,
                "application/json",
                r#"{"accessToken":"fresh-sso-access-token","expiresIn":3600,"refreshToken":"rotated-refresh-token"}"#.to_string(),
            );
        }
        if method == "GET" && target.starts_with("/federation/credentials?") {
            assert!(target.contains("account_id=123456789012"));
            assert!(target.contains("role_name=ReadOnlyRole"));
            let bearer = headers
                .iter()
                .find(|(k, _)| k == "x-amz-sso_bearer_token")
                .map(|(_, v)| v.as_str())
                .unwrap_or("");
            assert_eq!(bearer, "fresh-sso-access-token");
            return (
                200,
                "application/json",
                r#"{"roleCredentials":{"accessKeyId":"ASIASSO1","secretAccessKey":"sso-sec","sessionToken":"sso-tok","expiration":1900000000000}}"#.to_string(),
            );
        }
        (404, "text/plain", "not found".to_string())
    })
    .await;

    let dir = tempfile::tempdir().unwrap();
    let session_name = "my-corp-sso";
    let cache_file = dir.path().join(format!(
        "{}.json",
        sso::sha1_hex_lower(session_name.as_bytes())
    ));
    std::fs::write(
        &cache_file,
        r#"{
  "startUrl": "https://corp.awsapps.com/start",
  "region": "us-east-1",
  "accessToken": "expired-access-token",
  "expiresAt": "2020-01-01T00:00:00Z",
  "clientId": "cid-1",
  "clientSecret": "csec-1",
  "refreshToken": "rt-1"
}"#,
    )
    .unwrap();

    let transport = S3Transport::new(Duration::from_secs(2));
    let provider = sso::SsoCredentialsProvider::new(
        transport,
        sso::SsoConfig {
            cache_key: session_name.to_string(),
            sso_start_url: Some("https://corp.awsapps.com/start".to_string()),
            sso_region: "us-east-1".to_string(),
            account_id: "123456789012".to_string(),
            role_name: "ReadOnlyRole".to_string(),
            cache_dir: dir.path().to_path_buf(),
            portal_endpoint_override: Some(base.clone()),
            oidc_endpoint_override: Some(base),
        },
    );

    let creds = provider.provide_credentials().await.unwrap();
    assert_eq!(creds.access_key_id, "ASIASSO1");
    assert_eq!(creds.session_token.as_deref(), Some("sso-tok"));
    assert!(creds.expiry.is_some());
    assert_eq!(oidc_calls.load(Ordering::SeqCst), 1);

    // Verify updated token was atomically persisted to disk so next call skips OIDC.
    let persisted = std::fs::read_to_string(&cache_file).unwrap();
    assert!(persisted.contains("fresh-sso-access-token"));
    assert!(persisted.contains("rotated-refresh-token"));

    let creds2 = provider.provide_credentials().await.unwrap();
    assert_eq!(creds2.access_key_id, "ASIASSO1");
    assert_eq!(oidc_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn sso_default_endpoints_respect_aws_partition_suffixes() {
    assert_eq!(
        sso::default_oidc_endpoint("us-east-1", false),
        "https://oidc.us-east-1.amazonaws.com"
    );
    assert_eq!(
        sso::default_portal_endpoint("us-east-1", false),
        "https://portal.sso.us-east-1.amazonaws.com"
    );
    assert_eq!(
        sso::default_oidc_endpoint("us-east-1", true),
        "https://oidc-fips.us-east-1.amazonaws.com"
    );
    assert_eq!(
        sso::default_portal_endpoint("us-east-1", true),
        "https://portal.sso-fips.us-east-1.amazonaws.com"
    );
    assert_eq!(
        sso::default_oidc_endpoint("cn-north-1", false),
        "https://oidc.cn-north-1.amazonaws.com.cn"
    );
    assert_eq!(
        sso::default_portal_endpoint("cn-northwest-1", false),
        "https://portal.sso.cn-northwest-1.amazonaws.com.cn"
    );
    assert_eq!(
        sso::default_oidc_endpoint("us-iso-east-1", false),
        "https://oidc.us-iso-east-1.c2s.ic.gov"
    );
    assert_eq!(
        sso::default_portal_endpoint("us-isob-east-1", false),
        "https://portal.sso.us-isob-east-1.sc2s.sgov.gov"
    );
}

#[tokio::test]
async fn sso_oidc_expires_in_overflow_returns_provider_error_without_panic() {
    let base = spawn_mock_http(move |method, target, _headers, _body| {
        if method == "POST" && target == "/token" {
            return (
                200,
                "application/json",
                format!(
                    r#"{{"accessToken":"tok","expiresIn":{},"refreshToken":"rt2"}}"#,
                    u64::MAX
                ),
            );
        }
        (404, "text/plain", "not found".to_string())
    })
    .await;

    let dir = tempfile::tempdir().unwrap();
    let session_name = "overflow-sso";
    let cache_file = dir.path().join(format!(
        "{}.json",
        sso::sha1_hex_lower(session_name.as_bytes())
    ));
    std::fs::write(
        &cache_file,
        r#"{
  "accessToken": "expired-token",
  "expiresAt": "2020-01-01T00:00:00Z",
  "clientId": "cid-1",
  "clientSecret": "csec-1",
  "refreshToken": "rt-1"
}"#,
    )
    .unwrap();

    let transport = S3Transport::new(Duration::from_secs(2));
    let provider = sso::SsoCredentialsProvider::new(
        transport,
        sso::SsoConfig {
            cache_key: session_name.to_string(),
            sso_start_url: None,
            sso_region: "us-east-1".to_string(),
            account_id: "123456789012".to_string(),
            role_name: "ReadOnlyRole".to_string(),
            cache_dir: dir.path().to_path_buf(),
            portal_endpoint_override: Some(base.clone()),
            oidc_endpoint_override: Some(base),
        },
    );

    let err = provider.provide_credentials().await.unwrap_err();
    assert!(
        matches!(err, CredsError::Provider(ref m) if m.contains("out-of-range expiresIn")),
        "expected out-of-range expiresIn provider error, got {err:?}"
    );
}

#[test]
fn ini_section_inline_comments_malformed_headers_and_services_endpoint_url() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("config");
    let creds = dir.path().join("credentials");
    std::fs::write(
        &cfg,
        "\
[default]
region = us-east-1
endpoint_url = https://default.example.com

[profile prod] # production profile
region = eu-west-1
services = r2-services

[profile staging] ; semicolon comment
region = ap-northeast-1
endpoint_url = https://staging-minio.internal:9000

[profile malformed-unclosed
region = us-gov-west-1

[services r2-services] # service overrides
s3 =
  endpoint_url = https://account.r2.cloudflarestorage.com
",
    )
    .unwrap();
    std::fs::write(
        &creds,
        "\
[default]
aws_access_key_id = AKIA_DEFAULT
aws_secret_access_key = secret-default

[prod] # inline comment must NOT bleed prod keys into [default]
aws_access_key_id = AKIA_PROD
aws_secret_access_key = secret-prod

[broken-header trailing-junk
aws_access_key_id = AKIA_BROKEN
aws_secret_access_key = secret-broken
",
    )
    .unwrap();

    let files = ini::AwsIniFiles::load_from_paths(Some(&cfg), Some(&creds));
    assert_eq!(
        files.profile("default").unwrap().get("region").unwrap(),
        "us-east-1"
    );
    assert_eq!(
        files
            .profile("default")
            .unwrap()
            .get("aws_access_key_id")
            .unwrap(),
        "AKIA_DEFAULT"
    );
    assert_eq!(
        files.profile("prod").unwrap().get("region").unwrap(),
        "eu-west-1"
    );
    assert_eq!(
        files
            .profile("prod")
            .unwrap()
            .get("aws_access_key_id")
            .unwrap(),
        "AKIA_PROD"
    );
    assert_eq!(
        files.profile("staging").unwrap().get("region").unwrap(),
        "ap-northeast-1"
    );
    assert!(files.profile("malformed-unclosed").is_none());
    assert!(files.profile("broken-header").is_none());

    // Endpoint precedence: [services] s3.endpoint_url > profile endpoint_url.
    assert_eq!(
        files.profile_s3_endpoint_url("prod").as_deref(),
        Some("https://account.r2.cloudflarestorage.com")
    );
    assert_eq!(
        files.profile_s3_endpoint_url("staging").as_deref(),
        Some("https://staging-minio.internal:9000")
    );
    assert_eq!(
        files.profile_s3_endpoint_url("default").as_deref(),
        Some("https://default.example.com")
    );
}

#[tokio::test]
async fn container_credentials_on_localhost_bypass_http_proxy() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    // 1. Start a local container credentials server on 127.0.0.1.
    let cred_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cred_port = cred_listener.local_addr().unwrap().port();
    let cred_task = tokio::spawn(async move {
        let (mut sock, _) = cred_listener.accept().await.unwrap();
        let mut buf = [0u8; 4096];
        let n = sock.read(&mut buf).await.unwrap();
        let req = String::from_utf8_lossy(&buf[..n]);
        assert!(
            req.to_ascii_lowercase()
                .contains("authorization: bearer super-secret-pod-token"),
            "expected container auth token directly on localhost: {req}"
        );
        let body = r#"{"AccessKeyId":"ASIA_LOCAL","SecretAccessKey":"secret-local","Token":"tok-local","Expiration":"2099-01-01T00:00:00Z"}"#;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        sock.write_all(resp.as_bytes()).await.unwrap();
    });

    // 2. Start a trap HTTP proxy that MUST receive zero requests.
    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_port = proxy_listener.local_addr().unwrap().port();
    let proxy_hits = Arc::new(AtomicUsize::new(0));
    let proxy_hits_srv = Arc::clone(&proxy_hits);
    let proxy_task = tokio::spawn(async move {
        if let Ok((mut sock, _)) = proxy_listener.accept().await {
            proxy_hits_srv.fetch_add(1, Ordering::SeqCst);
            let _ = sock
                .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
                .await;
        }
    });

    // Build an S3Transport explicitly configured with HTTP_PROXY pointing to the trap proxy.
    let transport = S3Transport::new_with_proxy_for_test(
        Duration::from_secs(2),
        &format!("http://127.0.0.1:{proxy_port}"),
        "",
    );
    let provider = container::ContainerCredentialsProvider::from_uri(
        transport,
        &format!("http://localhost:{cred_port}/creds"),
        Some("Bearer super-secret-pod-token".to_string()),
        None,
    )
    .unwrap();

    let creds = provider.provide_credentials().await.unwrap();
    assert_eq!(creds.access_key_id, "ASIA_LOCAL");
    assert_eq!(
        proxy_hits.load(Ordering::SeqCst),
        0,
        "localhost container credentials must NEVER traverse HTTP_PROXY"
    );

    cred_task.await.unwrap();
    proxy_task.abort();
}

#[test]
fn ini_parses_nested_s3_addressing_style_and_dualstack() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("config");
    std::fs::write(
        &cfg,
        "\
[default]
s3 =
  addressing_style = path
use_dualstack_endpoint = true

[profile vh]
s3 =
  addressing_style = virtual
use_dualstack_endpoint = false
",
    )
    .unwrap();
    let files = ini::AwsIniFiles::load_from_paths(Some(&cfg), None);
    assert_eq!(
        files.profile_s3_addressing_style("default").as_deref(),
        Some("path")
    );
    assert_eq!(
        files.profile_s3_addressing_style("vh").as_deref(),
        Some("virtual")
    );
    assert_eq!(
        files
            .profile("default")
            .and_then(|p| p.get("use_dualstack_endpoint"))
            .map(String::as_str),
        Some("true")
    );
}

#[tokio::test]
async fn sso_expired_registration_fails_cleanly_and_fallback_registration_cache_works() {
    let oidc_calls = Arc::new(AtomicUsize::new(0));
    let oc = Arc::clone(&oidc_calls);
    let base = spawn_mock_http(move |method, target, _headers, body| {
        if method == "POST" && target == "/token" {
            oc.fetch_add(1, Ordering::SeqCst);
            assert!(body.contains(r#""clientId":"fallback-cid""#));
            return (
                200,
                "application/json",
                r#"{"accessToken":"refreshed-from-fallback","expiresIn":3600,"refreshToken":"rt-new"}"#.to_string(),
            );
        }
        if method == "GET" && target.starts_with("/federation/credentials?") {
            return (
                200,
                "application/json",
                r#"{"roleCredentials":{"accessKeyId":"ASIAFALLBACK","secretAccessKey":"s","sessionToken":"t","expiration":1900000000000}}"#.to_string(),
            );
        }
        (404, "text/plain", "not found".to_string())
    })
    .await;

    // 1. Expired registrationExpiresAt must fail cleanly before calling OIDC.
    let dir1 = tempfile::tempdir().unwrap();
    let k1 = "expired-reg-sso";
    std::fs::write(
        dir1.path()
            .join(format!("{}.json", sso::sha1_hex_lower(k1.as_bytes()))),
        r#"{
  "accessToken": "old",
  "expiresAt": "2020-01-01T00:00:00Z",
  "clientId": "cid",
  "clientSecret": "csec",
  "refreshToken": "rt",
  "registrationExpiresAt": "2020-01-01T00:00:00Z"
}"#,
    )
    .unwrap();
    let transport = S3Transport::new(Duration::from_secs(2));
    let p1 = sso::SsoCredentialsProvider::new(
        transport.clone(),
        sso::SsoConfig {
            cache_key: k1.to_string(),
            sso_start_url: None,
            sso_region: "us-east-1".to_string(),
            account_id: "123456789012".to_string(),
            role_name: "ReadOnly".to_string(),
            cache_dir: dir1.path().to_path_buf(),
            portal_endpoint_override: Some(base.clone()),
            oidc_endpoint_override: Some(base.clone()),
        },
    );
    let err = p1.provide_credentials().await.unwrap_err();
    assert!(
        matches!(err, CredsError::Provider(ref m) if m.contains("registration has expired")),
        "expected expired registration error, got {err:?}"
    );
    assert_eq!(oidc_calls.load(Ordering::SeqCst), 0);

    // 2. Missing clientId/clientSecret in token file falls back to sibling registration cache.
    let dir2 = tempfile::tempdir().unwrap();
    let k2 = "fallback-reg-sso";
    std::fs::write(
        dir2.path()
            .join(format!("{}.json", sso::sha1_hex_lower(k2.as_bytes()))),
        r#"{
  "startUrl": "https://corp.awsapps.com/start",
  "region": "us-east-1",
  "accessToken": "expired-tok",
  "expiresAt": "2020-01-01T00:00:00Z",
  "refreshToken": "rt-1"
}"#,
    )
    .unwrap();
    std::fs::write(
        dir2.path().join("botocore-client-id-us-east-1.json"),
        r#"{
  "startUrl": "https://corp.awsapps.com/start",
  "region": "us-east-1",
  "clientId": "fallback-cid",
  "clientSecret": "fallback-csec",
  "expiresAt": "2099-01-01T00:00:00Z"
}"#,
    )
    .unwrap();
    let p2 = sso::SsoCredentialsProvider::new(
        transport,
        sso::SsoConfig {
            cache_key: k2.to_string(),
            sso_start_url: Some("https://corp.awsapps.com/start".to_string()),
            sso_region: "us-east-1".to_string(),
            account_id: "123456789012".to_string(),
            role_name: "ReadOnly".to_string(),
            cache_dir: dir2.path().to_path_buf(),
            portal_endpoint_override: Some(base.clone()),
            oidc_endpoint_override: Some(base),
        },
    );
    let creds = p2.provide_credentials().await.unwrap();
    assert_eq!(creds.access_key_id, "ASIAFALLBACK");
    assert_eq!(oidc_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn credential_process_drains_large_stderr_without_epipe_and_keeps_piped() {
    // Verifies IV.4 and invariant II.1: a credential_process writing >200 KiB
    // to stderr must succeed without SIGPIPE/EPIPE and must NOT inherit parent
    // stderr (which carries machine-readable JSON in `-o -` mode).
    let cmd = "sh -c 'head -c 204800 /dev/zero | tr \"\\0\" \"x\" >&2; printf \"%s\" \"{\\\"Version\\\":1,\\\"AccessKeyId\\\":\\\"AKIALARGESTDERR\\\",\\\"SecretAccessKey\\\":\\\"secret-val\\\"}\"'";
    let provider = process::CredentialProcessProvider::new(cmd.to_string());
    let creds = provider
        .provide_credentials()
        .await
        .expect("200 KiB stderr must drain cleanly without EPIPE");
    assert_eq!(creds.access_key_id, "AKIALARGESTDERR");
    assert_eq!(creds.secret_access_key, "secret-val");
}

#[tokio::test]
async fn profile_static_keys_override_sso_and_mfa_login_session_fail_clearly() {
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config");
    let creds_path = dir.path().join("credentials");
    std::fs::write(
        &cfg_path,
        r#"[profile both]
aws_access_key_id = AKIASTATICWIN
aws_secret_access_key = static-secret
sso_start_url = https://corp.awsapps.com/start
sso_region = us-east-1
sso_account_id = 123456789012
sso_role_name = ReadOnly

[profile with-mfa]
role_arn = arn:aws:iam::123456789012:role/Admin
source_profile = src
mfa_serial = arn:aws:iam::123456789012:mfa/alice

[profile src]
aws_access_key_id = AKIASRC
aws_secret_access_key = src-secret

[profile with-login]
login_session = arn:aws:iam::123456789012:user/alice
"#,
    )
    .unwrap();
    std::fs::write(&creds_path, "").unwrap();
    let files = ini::AwsIniFiles::load_from_paths(Some(&cfg_path), Some(&creds_path));
    let transport = S3Transport::new(Duration::from_secs(2));

    // Invariant II.2: static keys take precedence over `sso_*` in the same profile.
    let static_prov = build_profile_provider(
        &files,
        "both",
        &transport,
        "us-east-1",
        &mut std::collections::HashSet::new(),
        0,
    )
    .expect("both profile must build")
    .expect("both profile must resolve static provider");
    let creds = static_prov.provide_credentials().await.unwrap();
    assert_eq!(creds.access_key_id, "AKIASTATICWIN");

    // IV.9: `mfa_serial` returns an actionable CredsError::Provider diagnostic.
    let mfa_err = match build_profile_provider(
        &files,
        "with-mfa",
        &transport,
        "us-east-1",
        &mut std::collections::HashSet::new(),
        0,
    ) {
        Err(e) => e,
        Ok(_) => panic!("mfa_serial must return actionable Provider error"),
    };
    let mfa_msg = format!("{mfa_err}");
    assert!(
        mfa_msg.contains("mfa_serial") && mfa_msg.contains("credential_process"),
        "unexpected mfa_serial error: {mfa_msg}"
    );

    // IV.9: `login_session` returns an actionable CredsError::Provider diagnostic.
    let login_err = match build_profile_provider(
        &files,
        "with-login",
        &transport,
        "us-east-1",
        &mut std::collections::HashSet::new(),
        0,
    ) {
        Err(e) => e,
        Ok(_) => panic!("login_session must return actionable Provider error"),
    };
    let login_msg = format!("{login_err}");
    assert!(
        login_msg.contains("login_session") && login_msg.contains("credential_process"),
        "unexpected login_session error: {login_msg}"
    );
}

#[test]
fn sts_and_sso_default_endpoints_route_eusc_to_amazonaws_eu() {
    assert_eq!(
        crate::s3::endpoint::aws_dns_suffix("eusc-de-east-1"),
        "amazonaws.eu"
    );
    assert_eq!(
        sso::default_oidc_endpoint("eusc-de-east-1", false),
        "https://oidc.eusc-de-east-1.amazonaws.eu"
    );
    assert_eq!(
        sso::default_portal_endpoint("eusc-de-east-1", false),
        "https://portal.sso.eusc-de-east-1.amazonaws.eu"
    );
}
