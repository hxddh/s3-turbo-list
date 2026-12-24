use super::*;

#[test]
fn path_style_is_automatic_for_ip_and_localhost() {
    assert!(needs_path_style(Some("http://localhost:9000")));
    assert!(needs_path_style(Some(" http://127.0.0.1:9000/ ")));
    assert!(needs_path_style(Some("http://127.0.0.1?foo=bar")));
    assert!(needs_path_style(Some("http://localhost#frag")));
    assert!(needs_path_style(Some("http://user:pw@10.0.0.1")));
    assert!(needs_path_style(Some("http://[::1]:9000")));
    assert!(!needs_path_style(Some("https://s3.example.com")));
    assert!(!needs_path_style(Some("https://minio.internal:9000")));
    assert!(!needs_path_style(None));
}

#[test]
fn endpoint_must_be_a_url_and_is_trimmed() {
    assert!(resolve_endpoint(Some("localhost:9000")).is_err());
    assert_eq!(
        resolve_endpoint(Some("  http://127.0.0.1:9000  "))
            .unwrap()
            .as_deref(),
        Some("http://127.0.0.1:9000")
    );
    assert!(resolve_endpoint(Some("http://127.0.0.1:9000\n/bad")).is_err());
}

#[test]
fn region_validation_rejects_control_chars_and_whitespace() {
    assert!(resolve_and_validate_region(Some("us-east-1")).is_ok());
    assert!(resolve_and_validate_region(Some("us-east-1\n")).is_err());
    assert!(resolve_and_validate_region(Some(" us-east-1")).is_err());
    assert!(resolve_and_validate_region(Some("")).is_err());
}

#[test]
fn fresh_dir_rules() {
    let dir = tempfile::tempdir().unwrap();
    assert!(check_fresh_dir(&dir.path().join("new")).unwrap());
    assert!(!check_fresh_dir(dir.path()).unwrap());
    std::fs::write(dir.path().join("x"), "").unwrap();
    let err = check_fresh_dir(dir.path()).unwrap_err();
    assert_eq!(err.error.code, "usage.output_not_empty");
    let err = check_fresh_dir(&dir.path().join("x")).unwrap_err();
    assert_eq!(err.error.code, "usage.output_not_a_directory");
}

#[test]
fn stale_temp_parts_cleaned_and_committed_parts_preserved() {
    let dir = tempfile::tempdir().unwrap();
    assert!(committed_parts(dir.path()).is_empty());
    std::fs::write(dir.path().join("part-a1b2c3d4-00000.parquet"), "").unwrap();
    std::fs::write(dir.path().join("part-a1b2c3d4-00003.parquet"), "").unwrap();
    std::fs::write(dir.path().join("._part-a1b2c3d4-00009.parquet.tmp"), "").unwrap();
    std::fs::write(dir.path().join("._checkpoint.tmp"), "").unwrap();
    std::fs::write(dir.path().join("._manifest.json.tmp"), "").unwrap();
    remove_stale_temp_parts(dir.path());
    assert!(
        !dir.path()
            .join("._part-a1b2c3d4-00009.parquet.tmp")
            .exists()
    );
    assert!(!dir.path().join("._checkpoint.tmp").exists());
    assert!(!dir.path().join("._manifest.json.tmp").exists());
    assert_eq!(committed_parts(dir.path()).len(), 2);
}

#[test]
fn check_trace_path_rejects_empty_and_whitespace() {
    for bad in ["", "   ", "\t"] {
        let err = check_trace_path(bad).unwrap_err();
        assert_eq!(err.error.code, "usage.invalid_trace");
    }
    assert!(check_trace_path("-").is_ok());
}

#[test]
fn target_endpoint_identity_uses_strict_redaction() {
    assert_eq!(
        crate::redact::redact_url("http://user:secret@gw:9000/tenant@org.example/s3"),
        "http://<redacted>@gw:9000/tenant@org.example/s3"
    );
    assert_eq!(
        crate::redact::redact_url("http://gw:9000/tenant@org.example/s3"),
        "http://gw:9000/tenant@org.example/s3"
    );
}
