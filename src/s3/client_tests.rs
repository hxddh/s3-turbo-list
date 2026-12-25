use super::*;

#[test]
fn map_xml_parse_error_separates_unsupported_truncated_and_malformed() {
    let err = map_xml_parse_error(
        "unexpected empty root element <ListBucketResult/> (expected <ListVersionsResult>)".into(),
    );
    assert!(
        matches!(err, S3Error::UnsupportedResponse(_)),
        "expected UnsupportedResponse, got {err:?}"
    );
    let truncated = map_xml_parse_error("truncated or unclosed XML construct at EOF".into());
    assert!(
        matches!(truncated, S3Error::XmlParse(_)),
        "expected retryable XmlParse for truncated body, got {truncated:?}"
    );
    assert!(truncated.classify(true).is_retryable());
    let corrupt = map_xml_parse_error("illegal XML character U+0000".into());
    assert!(
        matches!(corrupt, S3Error::MalformedResponse(_)),
        "expected non-retryable MalformedResponse for corrupt XML, got {corrupt:?}"
    );
    assert!(!corrupt.classify(true).is_retryable());
    assert!(corrupt.classify(true).is_setup_error());
}

#[tokio::test]
async fn send_signed_rejects_control_char_credentials_as_non_retryable() {
    let creds = crate::s3::credentials::Credentials::new("AKIA\r\nBADKEY", "secret", None, None);
    let shared = S3Shared::from_parts(
        S3Transport::new(Duration::from_secs(2)),
        Arc::new(CredentialsCache::new(Some(creds.into_provider()))),
        None,
    );
    let client = S3Client::new(
        &shared,
        "bucket",
        Some("us-east-1"),
        Some("http://127.0.0.1:1"),
        true,
    )
    .unwrap();
    let err = client.head_bucket().await.unwrap_err();
    assert!(
        matches!(err, S3Error::Credentials(ref m) if m.contains("AWS_ACCESS_KEY_ID")),
        "expected non-retryable Credentials error, got {err:?}"
    );
}

#[tokio::test]
async fn from_env_with_region_does_not_overwrite_default_region_with_hint() {
    let shared = S3Shared::try_from_env_with_options(Duration::from_secs(1), Some("auto"), false)
        .await
        .expect("load S3Shared");
    assert_ne!(
        shared.default_region.as_deref(),
        Some("auto"),
        "CLI region hint must never poison ambient S3Shared::default_region"
    );
}

#[test]
fn virtual_host_fallback_signal_strictly_matches_subdomain_dns_and_tls_name_mismatch() {
    assert!(S3Error::DnsNotFound("nxdomain".into()).is_virtual_host_fallback_signal());
    assert!(
        S3Error::TlsHostnameMismatch("not valid for name".into()).is_virtual_host_fallback_signal()
    );
    // Must NEVER trigger fallback on HTTP 403/404/5xx, untrusted CA, connect refused, or timeout.
    for non_signal in [
        S3Error::Service {
            status: 403,
            code: Some("AccessDenied".into()),
            message: None,
            request_id: None,
            request_id_2: None,
            bucket_region: None,
            body_excerpt: None,
            has_s3_headers: true,
        },
        S3Error::Service {
            status: 404,
            code: Some("NoSuchBucket".into()),
            message: None,
            request_id: None,
            request_id_2: None,
            bucket_region: None,
            body_excerpt: None,
            has_s3_headers: true,
        },
        S3Error::Tls("unknown issuer".into()),
        S3Error::Timeout("connect timed out".into()),
        S3Error::Connect("connection refused".into()),
    ] {
        assert!(
            !non_signal.is_virtual_host_fallback_signal(),
            "{non_signal:?} must not trigger path-style fallback"
        );
    }
}

#[test]
fn virtual_host_fallback_handles_non_s3_ingress_responses_without_masking_s3_errors() {
    for status in [400u16, 404, 421, 502, 503] {
        let ingress = S3Error::Service {
            status,
            code: None,
            message: Some("<html>nginx 404</html>".into()),
            request_id: None,
            request_id_2: None,
            bucket_region: None,
            body_excerpt: Some("<html>nginx</html>".into()),
            has_s3_headers: false,
        };
        assert!(!ingress.is_s3_protocol_response());
        assert!(
            ingress.is_virtual_host_fallback_signal(),
            "non-S3 ingress HTTP {status} should trigger path-style fallback probe"
        );
    }
    // Same status codes carrying any S3 protocol header (e.g. x-amz-request-id,
    // Cloudflare R2 cf-ray / server: cloudflare, Backblaze B2 x-bz-*, MinIO x-minio-*,
    // Ceph x-rgw-*) must NOT fall back.
    for status in [400u16, 404, 421, 502, 503] {
        let real_s3 = S3Error::Service {
            status,
            code: None,
            message: None,
            request_id: Some("REQ123".into()),
            request_id_2: None,
            bucket_region: None,
            body_excerpt: None,
            has_s3_headers: false,
        };
        assert!(real_s3.is_s3_protocol_response());
        assert!(
            !real_s3.is_virtual_host_fallback_signal(),
            "S3 response HTTP {status} with request_id must not trigger fallback"
        );
        let r2_or_b2 = S3Error::Service {
            status,
            code: None,
            message: None,
            request_id: None,
            request_id_2: None,
            bucket_region: None,
            body_excerpt: None,
            has_s3_headers: true,
        };
        assert!(r2_or_b2.is_s3_protocol_response());
        assert!(
            !r2_or_b2.is_virtual_host_fallback_signal(),
            "S3 response HTTP {status} with provider S3 headers must not trigger fallback"
        );
    }

    // Verify header recognizer directly for R2, B2, MinIO, Ceph RGW vs plain NGINX.
    for (hdr, val) in [
        ("cf-ray", "8abc123456-LAX"),
        ("server", "cloudflare"),
        ("server", "MinIO"),
        ("server", "AmazonS3"),
        ("x-bz-request-id", "bz-123"),
        ("x-bz-content-sha1", "none"),
        ("x-minio-deployment-id", "abc"),
        ("x-rgw-object-type", "Normal"),
        ("x-amz-error-code", "NoSuchBucket"),
        ("content-type", "application/xml"),
    ] {
        let mut h = HeaderMap::new();
        h.insert(
            http::header::HeaderName::from_bytes(hdr.as_bytes()).unwrap(),
            http::HeaderValue::from_str(val).unwrap(),
        );
        assert!(
            headers_indicate_s3_storage(&h),
            "expected ({hdr}: {val}) to be recognized as S3 storage"
        );
    }
    let mut nginx = HeaderMap::new();
    nginx.insert("server", http::HeaderValue::from_static("nginx/1.25.3"));
    nginx.insert("content-type", http::HeaderValue::from_static("text/html"));
    assert!(!headers_indicate_s3_storage(&nginx));
}
