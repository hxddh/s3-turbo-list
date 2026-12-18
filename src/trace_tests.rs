use super::*;

#[test]
fn test_s3_compat_event_json_roundtrip() {
    let mut event = S3CompatEvent::new(
        "ListObjectsV2",
        "https://s3.amazonaws.com",
        "my-bucket",
        "logs/",
    );
    event.region = Some("us-east-1".into());
    event.addressing_style = "virtual".into();
    event.http_status = 200;
    event.retry_attempt = 0;
    event.latency_ms = 42;
    event.is_truncated = false;
    event.key_count = Some(100);
    event.contents_count = Some(100);
    event.common_prefixes_count = Some(0);

    let json = serde_json::to_string(&event).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();

    assert_eq!(parsed["operation"], "ListObjectsV2");
    assert_eq!(parsed["http_status"], 200);
    assert_eq!(parsed["latency_ms"], 42);
    assert_eq!(parsed["key_count"], 100);
    assert!(parsed.get("s3_error_code").is_none());
}

#[test]
fn test_s3_compat_event_error_fields() {
    let mut event = S3CompatEvent::new(
        "HeadBucket",
        "https://s3.bj.bcebos.com",
        "missing-bucket",
        "/",
    );
    event.region = Some("bj".into());
    event.addressing_style = "path".into();
    event.http_status = 404;
    event.s3_error_code = Some("NoSuchBucket".into());
    event.s3_error_message = Some("The specified bucket does not exist".into());
    event.request_id = Some("abc-123".into());
    event.fatal = true;

    let json = serde_json::to_string(&event).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();

    assert_eq!(parsed["s3_error_code"], "NoSuchBucket");
    assert_eq!(parsed["request_id"], "abc-123");
    assert_eq!(parsed["fatal"], true);
}

#[test]
fn test_s3_compat_event_pagination_fields() {
    let mut event =
        S3CompatEvent::new("ListObjectsV2", "https://s3.example.com", "bucket", "pref/");
    event.delimiter = Some("/".into());
    event.start_after = Some("pref/abc".into());
    event.max_keys = Some(1000);
    event.is_truncated = true;
    event.next_continuation_token = Some("token-xyz".into());
    event.next_continuation_token_present = Some(true);

    let json = serde_json::to_string(&event).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();

    assert_eq!(parsed["delimiter"], "/");
    assert_eq!(parsed["max_keys"], 1000);
    assert_eq!(parsed["is_truncated"], true);
    assert_eq!(parsed["next_continuation_token"], "token-xyz");
    assert_eq!(parsed["next_continuation_token_present"], true);
}

#[test]
fn test_jsonl_trace_writer_writes_lines() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("trace.jsonl");
    let path_str = path.to_str().unwrap();

    let writer = JsonlTraceWriter::new(path_str).unwrap();
    let event = S3CompatEvent::new("HeadBucket", "http://x", "b", "/");
    writer.write_event(event);
    drop(writer);

    let content = std::fs::read_to_string(path_str).unwrap();
    assert!(content.contains("\"operation\":\"HeadBucket\""));
    assert!(content.ends_with('\n'));
}

#[test]
fn test_jsonl_trace_writer_flushes_concurrent_burst_on_drop() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("burst.jsonl");
    let path_str = path.to_str().unwrap();

    let writer = std::sync::Arc::new(JsonlTraceWriter::new(path_str).unwrap());
    let mut threads = Vec::new();
    for t in 0..4 {
        let w = std::sync::Arc::clone(&writer);
        threads.push(std::thread::spawn(move || {
            for i in 0..125 {
                let mut evt =
                    S3CompatEvent::new("ListObjectsV2", "http://x", "b", &format!("t{t}/k{i}"));
                evt.http_status = 200;
                w.write_event(evt);
            }
        }));
    }
    for th in threads {
        th.join().unwrap();
    }
    drop(writer);

    let content = std::fs::read_to_string(path_str).unwrap();
    let lines: Vec<&str> = content.lines().collect();
    assert_eq!(lines.len(), 500);
    for line in lines {
        let parsed: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(parsed["operation"], "ListObjectsV2");
    }
}

#[test]
fn test_trace_writer_for_target() {
    assert!(trace_writer_for_target(None).unwrap().is_none());
    assert!(trace_writer_for_target(Some("-")).unwrap().is_some());
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("t.jsonl");
    let p_str = p.to_str().unwrap();
    let w = trace_writer_for_target(Some(p_str)).unwrap().unwrap();
    w.write_event(S3CompatEvent::new("X", "e", "b", "/"));
    drop(w);
    assert!(
        std::fs::read_to_string(p_str)
            .unwrap()
            .contains("\"operation\":\"X\"")
    );
}

#[test]
fn test_trace_writer_unwritable_path_is_an_error_not_a_panic() {
    // A path whose parent is a regular file can never be created, by any
    // user — unlike a merely absent directory, which some other test or
    // tool may have since created.
    let dir = tempfile::tempdir().unwrap();
    let blocker = dir.path().join("not-a-directory");
    std::fs::write(&blocker, b"x").unwrap();
    let path = blocker.join("trace.jsonl");
    let err = match trace_writer_for_target(Some(path.to_str().unwrap())) {
        Ok(_) => panic!("an unwritable trace path must surface as an error"),
        Err(e) => e,
    };
    assert!(err.contains("trace file"), "{}", err);
}

#[test]
fn test_s3_compat_event_optional_fields_omitted() {
    let event = S3CompatEvent::new("ListObjectsV2", "http://x", "b", "/");
    let json = serde_json::to_string(&event).unwrap();
    let v: serde_json::Value = serde_json::from_str(&json).unwrap();
    let obj = v.as_object().unwrap();
    // These optional fields should NOT appear as keys in the output
    assert!(!obj.contains_key("s3_error_code"));
    assert!(!obj.contains_key("request_id"));
    assert!(!obj.contains_key("delimiter"));
    assert!(!obj.contains_key("continuation_token"));
    assert!(!obj.contains_key("truncated_raw_body"));
}
