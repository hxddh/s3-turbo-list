use super::*;

#[test]
fn map_xml_parse_error_treats_unexpected_empty_root_as_unsupported() {
    let err = map_xml_parse_error(
        "unexpected empty root element <ListBucketResult/> (expected <ListVersionsResult>)".into(),
    );
    assert!(
        matches!(err, S3Error::UnsupportedResponse(_)),
        "expected UnsupportedResponse, got {err:?}"
    );
    let normal = map_xml_parse_error("malformed XML token".into());
    assert!(matches!(normal, S3Error::XmlParse(_)));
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
    let shared = S3Shared::from_env_with_region(Duration::from_secs(1), Some("auto")).await;
    assert_ne!(
        shared.default_region.as_deref(),
        Some("auto"),
        "CLI region hint must never poison ambient S3Shared::default_region"
    );
}
