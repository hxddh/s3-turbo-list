use super::*;
use aws_credential_types::provider::{ProvideCredentials, future};
use std::sync::atomic::AtomicUsize;

#[derive(Debug)]
struct CountingRotatingProvider {
    calls: Arc<AtomicUsize>,
    rotate: bool,
}

impl ProvideCredentials for CountingRotatingProvider {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        let calls = Arc::clone(&self.calls);
        let rotate = self.rotate;
        future::ProvideCredentials::new(async move {
            let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
            tokio::time::sleep(Duration::from_millis(15)).await;
            let suffix = if rotate { n } else { 1 };
            Ok(Credentials::new(
                format!("AKIA{suffix:016}"),
                format!("secret-{suffix}"),
                Some(format!("token-{suffix}")),
                None,
                "test",
            ))
        })
    }
}

#[tokio::test]
async fn refresh_after_expiry_is_single_flight_and_rotates_cached_token() {
    let calls = Arc::new(AtomicUsize::new(0));
    let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
        CountingRotatingProvider {
            calls: Arc::clone(&calls),
            rotate: true,
        },
    ))));
    let first = cache.get().await.unwrap();
    assert_eq!(first.session_token.as_deref(), Some("token-1"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Two concurrent ExpiredToken rejections must trigger only one provider refresh.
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
    let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
        CountingRotatingProvider {
            calls: Arc::clone(&calls),
            rotate: false,
        },
    ))));
    let first = cache.get().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Provider returns identical credentials -> false + cooldown armed.
    assert!(!cache.refresh_after_expiry(&first).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    // Subsequent rejection inside cooldown skips provider call entirely.
    assert!(!cache.refresh_after_expiry(&first).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn soft_refresh_failure_cooldown_does_not_block_refresh_after_expiry() {
    #[derive(Debug)]
    struct SoftCooldownThenRotateProvider(Arc<AtomicUsize>);
    impl ProvideCredentials for SoftCooldownThenRotateProvider {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            let calls = Arc::clone(&self.0);
            future::ProvideCredentials::new(async move {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                match n {
                    // Initial credential inside the 120s refresh margin: `refresh()`
                    // arms soft `cooldown_until_ms` so background refreshes don't spin.
                    1 => Ok(Credentials::new(
                        "TESTKEY0000000000001",
                        "secret-1",
                        Some("token-1".into()),
                        Some(SystemTime::now() + Duration::from_secs(30)),
                        "test",
                    )),
                    // Explicit `refresh_after_expiry` must ignore soft cooldown and rotate!
                    _ => Ok(Credentials::new(
                        "TESTKEY0000000000002",
                        "secret-2",
                        Some("token-2".into()),
                        Some(SystemTime::now() + Duration::from_secs(3600)),
                        "test",
                    )),
                }
            })
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
        SoftCooldownThenRotateProvider(Arc::clone(&calls)),
    ))));
    let c1 = cache.get().await.unwrap();
    assert_eq!(c1.session_token.as_deref(), Some("token-1"));
    assert!(
        cache.in_cooldown(),
        "short-TTL initial credential must arm soft cooldown"
    );
    assert!(
        !cache.in_expiry_cooldown(),
        "soft cooldown must not arm expiry cooldown"
    );
    // Real ExpiredToken must NOT be blocked by the soft cooldown.
    assert!(cache.refresh_after_expiry(&c1).await.unwrap());
    let c2 = cache.get().await.unwrap();
    assert_eq!(c2.session_token.as_deref(), Some("token-2"));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn refresh_after_head_rejection_rate_limits_rotating_provider() {
    let calls = Arc::new(AtomicUsize::new(0));
    let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
        CountingRotatingProvider {
            calls: Arc::clone(&calls),
            rotate: true,
        },
    ))));
    let c1 = cache.get().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // First speculative HEAD 403 refreshes once AND arms the head cooldown unconditionally.
    assert!(cache.refresh_after_head_rejection(&c1).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let c2 = cache.get().await.unwrap();
    assert_eq!(c2.session_token.as_deref(), Some("token-2"));

    // Repeated HEAD 403s on ACL-denied objects must NOT storm STS while in head cooldown.
    assert!(!cache.refresh_after_head_rejection(&c2).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn session_token_whitespace_is_trimmed() {
    let cache = Arc::new(CredentialsCache::static_creds(
        "TESTKEY0000000000001",
        "secret",
        Some("  tok-trimmed\r\n".into()),
    ));
    let creds = cache.get().await.unwrap();
    assert_eq!(creds.session_token.as_deref(), Some("tok-trimmed"));

    let blank_cache = Arc::new(CredentialsCache::static_creds(
        "TESTKEY0000000000001",
        "secret",
        Some("   \t\n ".into()),
    ));
    let blank_creds = blank_cache.get().await.unwrap();
    assert_eq!(blank_creds.session_token, None);
}

#[derive(Debug)]
struct FailingProvider {
    cause: &'static str,
}

impl ProvideCredentials for FailingProvider {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        let cause = self.cause;
        future::ProvideCredentials::ready(Err(
            aws_credential_types::provider::error::CredentialsError::provider_error(
                std::io::Error::other(cause),
            ),
        ))
    }
}

#[tokio::test]
async fn provider_error_walks_source_chain_for_transient_and_permanent_causes() {
    let transient_cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
        FailingProvider {
            cause: "STS returned HTTP 503 Service Unavailable",
        },
    ))));
    let err = transient_cache.get().await.unwrap_err();
    assert!(
        matches!(err, CredsError::Transient(ref msg) if msg.contains("503")),
        "expected Transient preserving source chain, got {err:?}"
    );

    let perm_cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
        FailingProvider {
            cause: "AccessDeniedException: Not authorized to perform sts:AssumeRole",
        },
    ))));
    let err = perm_cache.get().await.unwrap_err();
    assert!(
        matches!(err, CredsError::Provider(ref msg) if msg.contains("AccessDeniedException")),
        "expected Provider preserving source chain, got {err:?}"
    );
}

#[derive(Debug)]
struct ConnectorFailProvider;

impl ProvideCredentials for ConnectorFailProvider {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        let err = aws_smithy_runtime_api::client::result::ConnectorError::io(Box::new(
            std::io::Error::new(std::io::ErrorKind::ConnectionReset, "peer reset"),
        ));
        future::ProvideCredentials::ready(Err(
            aws_credential_types::provider::error::CredentialsError::provider_error(err),
        ))
    }
}

#[tokio::test]
async fn connector_io_error_is_transient_and_failed_expired_refresh_does_not_arm_cooldown() {
    let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
        ConnectorFailProvider,
    ))));
    let err = cache.get().await.unwrap_err();
    assert!(
        matches!(err, CredsError::Transient(_)),
        "ConnectorError::io must classify as CredsError::Transient, got {err:?}"
    );
    // No valid creds exist, so failed refresh must NOT leave a cooldown armed.
    assert_eq!(
        cache.cooldown_until_ms.load(Ordering::Acquire),
        0,
        "failed refresh without valid fallback creds must not arm cooldown"
    );
}

#[tokio::test]
async fn soft_cooldown_never_returns_locally_expired_credentials() {
    #[derive(Debug)]
    struct ShortLivedThenFailProvider(Arc<AtomicUsize>);
    impl ProvideCredentials for ShortLivedThenFailProvider {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            let n = self.0.fetch_add(1, Ordering::SeqCst) + 1;
            if n == 1 {
                // Valid for 80ms (inside 120s REFRESH_MARGIN -> arms soft cooldown on fetch).
                let exp = SystemTime::now() + Duration::from_millis(80);
                future::ProvideCredentials::ready(Ok(Credentials::new(
                    "TESTEXPSOFT000000001",
                    "secret-1",
                    Some("token-1".into()),
                    Some(exp),
                    "test",
                )))
            } else {
                future::ProvideCredentials::ready(Err(
                    aws_credential_types::provider::error::CredentialsError::provider_error(
                        "STS returned HTTP 503 Service Unavailable",
                    ),
                ))
            }
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
        ShortLivedThenFailProvider(Arc::clone(&calls)),
    ))));

    // Call 1 fetches short-lived creds (valid for 80ms) and arms 15s soft cooldown.
    let c1 = cache.get().await.unwrap();
    assert_eq!(c1.session_token.as_deref(), Some("token-1"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(cache.cooldown_until_ms.load(Ordering::Acquire) > 0);
    assert_eq!(
        cache.expired_cred_cooldown_until_ms.load(Ordering::Acquire),
        0
    );

    // Wait until real wall-clock passes expiry while 15s soft cooldown is STILL active.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Must NOT return expired cached creds under soft cooldown; must refresh and
    // surface CredsError::Transient from provider call 2.
    let err = cache.get().await.unwrap_err();
    assert!(
        matches!(err, CredsError::Transient(_)),
        "expired creds must never be returned under soft cooldown; got {err:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn arn_account_id_digits_do_not_misclassify_provider_error_as_transient() {
    let arn_err_cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
        FailingProvider {
            cause: "User: arn:aws:iam::500123456789:user/bob is not authorized to perform sts:AssumeRole on resource arn:aws:iam::429987654321:role/read",
        },
    ))));
    let err = arn_err_cache.get().await.unwrap_err();
    assert!(
        matches!(err, CredsError::Provider(_)),
        "AWS account IDs containing 500/429 must not trigger transient classification: {err:?}"
    );

    let token_err_cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
        FailingProvider {
            cause: "SSO error code err-503-invalid-grant: token expired",
        },
    ))));
    let err2 = token_err_cache.get().await.unwrap_err();
    assert!(
        matches!(err2, CredsError::Provider(_)),
        "hyphenated identifier containing 503 must not trigger transient classification: {err2:?}"
    );
}

#[tokio::test]
async fn refresh_after_expiry_propagates_transient_error_without_arming_expiry_cooldown() {
    #[derive(Debug)]
    struct OkThenTransientProvider(Arc<AtomicUsize>);
    impl ProvideCredentials for OkThenTransientProvider {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            let n = self.0.fetch_add(1, Ordering::SeqCst) + 1;
            if n == 1 {
                future::ProvideCredentials::ready(Ok(Credentials::new(
                    "TESTTRANSIENT0000001",
                    "secret-1",
                    Some("token-1".into()),
                    None,
                    "test",
                )))
            } else {
                future::ProvideCredentials::ready(Err(
                    aws_credential_types::provider::error::CredentialsError::provider_error(
                        "STS returned HTTP 503 Service Unavailable",
                    ),
                ))
            }
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
        OkThenTransientProvider(Arc::clone(&calls)),
    ))));
    let first = cache.get().await.unwrap();
    let err = cache.refresh_after_expiry(&first).await.unwrap_err();
    assert!(
        matches!(err, CredsError::Transient(_)),
        "transient refresh failure on explicit ExpiredToken must propagate CredsError::Transient, got {err:?}"
    );
    assert_eq!(
        cache.expiry_cooldown_until_ms.load(Ordering::Acquire),
        0,
        "transient STS failure must not arm expiry_cooldown_until_ms"
    );
}

#[tokio::test]
async fn soft_refresh_preserves_expiry_cooldown_when_credentials_unchanged() {
    #[derive(Debug)]
    struct StaticExpiringProvider(Arc<AtomicUsize>);
    impl ProvideCredentials for StaticExpiringProvider {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            self.0.fetch_add(1, Ordering::SeqCst);
            // Expires in 20s (inside REFRESH_LEAD_SECS=60s so `get()` triggers soft refresh).
            let exp = std::time::SystemTime::now() + Duration::from_secs(20);
            future::ProvideCredentials::ready(Ok(Credentials::new(
                "TESTSTATICCOOLDOWN01",
                "secret-same",
                Some("token-same".into()),
                Some(exp),
                "test",
            )))
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
        StaticExpiringProvider(Arc::clone(&calls)),
    ))));
    let first = cache.get().await.unwrap();
    // Server rejects with ExpiredToken; provider returns identical credentials -> arms expiry cooldown.
    assert!(!cache.refresh_after_expiry(&first).await.unwrap());
    let armed = cache.expiry_cooldown_until_ms.load(Ordering::Acquire);
    assert!(
        armed > 0,
        "expiry cooldown must be armed after unchanged refresh"
    );

    // Trigger a subsequent soft `get()` refresh returning the SAME credentials:
    // expiry_cooldown_until_ms must NOT be cleared to 0!
    cache.cooldown_until_ms.store(0, Ordering::Release);
    let _ = cache.get().await.unwrap();
    assert_eq!(
        cache.expiry_cooldown_until_ms.load(Ordering::Acquire),
        armed,
        "soft refresh returning identical credentials must preserve expiry_cooldown_until_ms"
    );
}

#[tokio::test(start_paused = true)]
async fn refresh_after_expiry_transient_failure_deduplicates_concurrent_wave_and_recovers() {
    use aws_credential_types::provider::{error::CredentialsError, future};
    use std::sync::atomic::AtomicBool;

    #[derive(Debug)]
    struct WaveProvider {
        calls: Arc<AtomicUsize>,
        fail_transient: Arc<AtomicBool>,
    }
    impl ProvideCredentials for WaveProvider {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            let calls = Arc::clone(&self.calls);
            let fail = self.fail_transient.load(Ordering::Acquire);
            future::ProvideCredentials::new(async move {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                tokio::time::sleep(Duration::from_millis(25)).await;
                if fail {
                    return Err(CredentialsError::provider_error(
                        "STS returned HTTP 503 ServiceUnavailable",
                    ));
                }
                Ok(Credentials::new(
                    format!("TESTWAVE{n:012}"),
                    format!("secret-{n}"),
                    Some(format!("tok-{n}")),
                    Some(SystemTime::now() + Duration::from_secs(3600)),
                    "test",
                ))
            })
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let fail_transient = Arc::new(AtomicBool::new(false));
    let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
        WaveProvider {
            calls: Arc::clone(&calls),
            fail_transient: Arc::clone(&fail_transient),
        },
    ))));

    // Seed initial valid credentials (call #1).
    let first = cache.get().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Now simulate STS 503 outage and 64 concurrent workers hitting ExpiredToken.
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
        let res = h.await.unwrap();
        assert!(
            matches!(res, Err(CredsError::Transient(_))),
            "expected Transient, got {res:?}"
        );
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "all 64 concurrent ExpiredToken workers must collapse into 1 provider call"
    );
    assert_eq!(
        cache.expiry_cooldown_until_ms.load(Ordering::Acquire),
        0,
        "transient failure must not arm expiry cooldown"
    );

    // Immediate recovery succeeds on the very next call (call #3).
    fail_transient.store(false, Ordering::Release);
    assert!(cache.refresh_after_expiry(&first).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn refresh_cold_start_and_cancelled_leader_hand_over_cleanly() {
    use aws_credential_types::provider::{error::CredentialsError, future};
    use std::sync::atomic::AtomicBool;
    use tokio::sync::Notify;

    // 1) 64 concurrent cold-start `get()` calls during 503 collapse into 1 call.
    #[derive(Debug)]
    struct ColdFailProvider(Arc<AtomicUsize>);
    impl ProvideCredentials for ColdFailProvider {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            let calls = Arc::clone(&self.0);
            future::ProvideCredentials::new(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(20)).await;
                Err(CredentialsError::provider_error("IMDS HTTP 503 timeout"))
            })
        }
    }
    let cold_calls = Arc::new(AtomicUsize::new(0));
    let cold_cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
        ColdFailProvider(Arc::clone(&cold_calls)),
    ))));
    let mut hs = Vec::with_capacity(64);
    for _ in 0..64 {
        let c = Arc::clone(&cold_cache);
        hs.push(tokio::spawn(async move { c.get().await }));
    }
    for h in hs {
        assert!(matches!(h.await.unwrap(), Err(CredsError::Transient(_))));
    }
    assert_eq!(cold_calls.load(Ordering::SeqCst), 1);

    // 2) Leader future cancelled mid-flight hands over cleanly to waiting worker.
    #[derive(Debug)]
    struct CancelProvider {
        calls: Arc<AtomicUsize>,
        entered: Arc<Notify>,
        gate: Arc<AtomicBool>,
    }
    impl ProvideCredentials for CancelProvider {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            let calls = Arc::clone(&self.calls);
            let entered = Arc::clone(&self.entered);
            let gate = Arc::clone(&self.gate);
            future::ProvideCredentials::new(async move {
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
                    "test",
                ))
            })
        }
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(Notify::new());
    let gate = Arc::new(AtomicBool::new(false));
    let cache = Arc::new(CredentialsCache::new(Some(SharedCredentialsProvider::new(
        CancelProvider {
            calls: Arc::clone(&calls),
            entered: Arc::clone(&entered),
            gate: Arc::clone(&gate),
        },
    ))));

    let leader_cache = Arc::clone(&cache);
    let leader = tokio::spawn(async move { leader_cache.get().await });
    entered.notified().await;

    let waiter_cache = Arc::clone(&cache);
    let waiter = tokio::spawn(async move { waiter_cache.get().await });
    tokio::task::yield_now().await;

    // Abort leader mid-provide_credentials(); waiter must elect itself and succeed.
    leader.abort();
    let creds = waiter.await.unwrap().unwrap();
    assert_eq!(creds.access_key_id, "TESTHANDOVER00000002");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}
