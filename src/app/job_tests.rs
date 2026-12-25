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

#[test]
fn posix_shell_escape_and_resume_command_prevent_injection() {
    assert_eq!(shell_escape_posix("--resume"), "--resume");
    assert_eq!(
        shell_escape_posix("s3://bucket/a/b=1/"),
        "s3://bucket/a/b=1/"
    );
    assert_eq!(shell_escape_posix(""), "''");
    assert_eq!(shell_escape_posix("/tmp/my dir"), "'/tmp/my dir'");
    assert_eq!(shell_escape_posix("a'b"), "'a'\\''b'");
    assert_eq!(
        shell_escape_posix("$HOME/$(id);`uname`"),
        "'$HOME/$(id);`uname`'"
    );

    let tricky_source = "s3://bucket/prefix with space/$HOME/$(id)/it's/";
    let tricky_out = "/tmp/out dir/it's/$HOME/$(id)";
    let cli: Cli = clap::Parser::try_parse_from([
        "s3tl",
        "list",
        tricky_source,
        "-o",
        tricky_out,
        "--dry-run",
    ])
    .unwrap();
    let job = prepare(&cli).unwrap();
    let cmd = job.resume_command_string();
    assert!(
        cmd.contains("'s3://bucket/prefix with space/$HOME/$(id)/it'\\''s/'"),
        "source URL must be single-quoted safely: {cmd}"
    );
    assert!(
        cmd.contains("'/tmp/out dir/it'\\''s/$HOME/$(id)'"),
        "output path must be single-quoted safely: {cmd}"
    );
    assert!(cmd.ends_with(" --resume"), "{cmd}");

    // Verify POSIX `sh -c` parses the exact original arguments without expanding `$HOME` or `$(id)`.
    #[cfg(unix)]
    {
        let probe_cmd = cmd.replacen("s3tl ", "printf '%s\\0' ", 1);
        let output = std::process::Command::new("sh")
            .args(["-c", &probe_cmd])
            .output()
            .expect("sh available");
        assert!(output.status.success(), "{output:?}");
        let parsed: Vec<String> = output
            .stdout
            .split(|&b| b == 0)
            .filter(|s| !s.is_empty())
            .map(|s| String::from_utf8(s.to_vec()).unwrap())
            .collect();
        assert_eq!(
            parsed,
            vec!["list", tricky_source, "-o", tricky_out, "--resume",]
        );
    }
}

#[test]
fn output_schema_dispatches_accurately_across_parquet_ndjson_and_none() {
    let parse_job = |argv: &[&str]| -> Job {
        let cli: Cli = clap::Parser::try_parse_from(argv).unwrap();
        prepare(&cli).unwrap()
    };

    // 1. `format == "none"` (no `-o`) -> `output.schema == None` (`null`).
    let none_list = parse_job(&["s3tl", "list", "s3://b/", "--dry-run"]);
    assert_eq!(none_list.output_info().format, "none");
    assert!(
        none_list.output_info().schema.is_none(),
        "format=none must emit null output.schema"
    );
    let none_diff = parse_job(&["s3tl", "diff", "s3://a/", "s3://b/", "--dry-run"]);
    assert_eq!(none_diff.output_info().format, "none");
    assert!(none_diff.output_info().schema.is_none());

    // 2. `format == "ndjson"` (`-o -`) -> matches `ndjson::render_text_row_at` keys exactly.
    let ndjson_list = parse_job(&["s3tl", "list", "s3://b/", "-o", "-", "--dry-run"]);
    let ndjson_info = ndjson_list.output_info();
    assert_eq!(ndjson_info.format, "ndjson");
    let ndjson_names: Vec<&str> = ndjson_info
        .schema
        .as_ref()
        .unwrap()
        .iter()
        .map(|c| c.name)
        .collect();
    assert_eq!(
        ndjson_names,
        vec!["key", "size", "last_modified", "etag", "storage_class"]
    );
    assert_eq!(
        ndjson_info.schema.as_ref().unwrap()[2].col_type,
        "rfc3339_utc"
    );

    let ndjson_ver = parse_job(&[
        "s3tl",
        "list",
        "s3://b/",
        "--versions",
        "-o",
        "-",
        "--dry-run",
    ]);
    let ndjson_ver_names: Vec<&str> = ndjson_ver
        .output_info()
        .schema
        .as_ref()
        .unwrap()
        .iter()
        .map(|c| c.name)
        .collect();
    assert_eq!(
        ndjson_ver_names,
        vec![
            "key",
            "size",
            "last_modified",
            "etag",
            "storage_class",
            "version_id",
            "is_latest",
            "is_delete_marker"
        ]
    );

    // 3. `format == "parquet"` (`-o DIR` / `-o s3://`) -> Parquet physical/logical schema.
    let dir = tempfile::tempdir().unwrap();
    let parquet_list = parse_job(&[
        "s3tl",
        "list",
        "s3://b/",
        "-o",
        dir.path().to_str().unwrap(),
        "--dry-run",
    ]);
    let pq_info = parquet_list.output_info();
    assert_eq!(pq_info.format, "parquet");
    let pq_names: Vec<&str> = pq_info
        .schema
        .as_ref()
        .unwrap()
        .iter()
        .map(|c| c.name)
        .collect();
    assert_eq!(
        pq_names,
        vec![
            "key",
            "size",
            "last_modified",
            "etag_md5",
            "etag_parts",
            "etag_other",
            "storage_class"
        ]
    );

    let parquet_diff = parse_job(&[
        "s3tl",
        "diff",
        "s3://a/",
        "s3://b/",
        "-o",
        "s3://out/prefix/",
        "--dry-run",
    ]);
    let pq_diff_names: Vec<&str> = parquet_diff
        .output_info()
        .schema
        .as_ref()
        .unwrap()
        .iter()
        .map(|c| c.name)
        .collect();
    assert!(pq_diff_names.contains(&"left_etag_md5"));
    assert!(pq_diff_names.contains(&"right_etag_md5"));
}

#[test]
fn resume_command_preserves_path_style_and_all_identity_flags() {
    let list_cli: Cli = clap::Parser::try_parse_from([
        "s3tl",
        "list",
        "s3://mybucket/data/",
        "-o",
        "/tmp/s3tl-resume-list-out",
        "--endpoint-url",
        "https://minio.corp.example:9000",
        "--path-style",
        "--region",
        "ap-southeast-1",
        "--max-keys",
        "500",
        "--versions",
        "--no-sign-request",
        "--dry-run",
    ])
    .unwrap();
    let list_job = prepare(&list_cli).unwrap();
    let list_cmd = list_job.resume_command_string();
    assert!(list_cmd.contains("--path-style"), "{list_cmd}");
    assert!(
        list_cmd.contains("--endpoint-url https://minio.corp.example:9000"),
        "{list_cmd}"
    );
    assert!(list_cmd.contains("--region ap-southeast-1"), "{list_cmd}");
    assert!(list_cmd.contains("--max-keys 500"), "{list_cmd}");
    assert!(list_cmd.contains("--versions"), "{list_cmd}");
    assert!(list_cmd.contains("--no-sign-request"), "{list_cmd}");
    assert!(list_cmd.ends_with(" --resume"), "{list_cmd}");

    // Round-trip through clap and verify identical CheckpointIdentity & path_style.
    let reparsed_args: Vec<&str> = list_cmd.split_whitespace().collect();
    let mut reparsed_with_dry = reparsed_args.clone();
    reparsed_with_dry.push("--dry-run");
    let reparsed_cli: Cli = clap::Parser::try_parse_from(&reparsed_with_dry).unwrap();
    let reparsed_job = prepare(&reparsed_cli).unwrap();
    assert_eq!(reparsed_job.identity(), list_job.identity());
    assert!(reparsed_job.source.path_style);
    assert!(reparsed_job.no_sign_request);

    // Diff with distinct target endpoint + compare mode + explicit --path-style.
    let diff_cli: Cli = clap::Parser::try_parse_from([
        "s3tl",
        "diff",
        "s3://left-bkt/p/",
        "s3://right-bkt/q/",
        "-o",
        "/tmp/s3tl-resume-diff-out",
        "--endpoint-url",
        "https://s3-a.corp.example:9000",
        "--target-endpoint-url",
        "https://s3-b.corp.example:9000",
        "--path-style",
        "--compare",
        "size",
        "--region",
        "eu-west-1",
        "--dry-run",
    ])
    .unwrap();
    let diff_job = prepare(&diff_cli).unwrap();
    let diff_cmd = diff_job.resume_command_string();
    assert!(diff_cmd.contains("--path-style"), "{diff_cmd}");
    assert!(diff_cmd.contains("--compare size"), "{diff_cmd}");
    assert!(
        diff_cmd.contains("--target-endpoint-url https://s3-b.corp.example:9000"),
        "{diff_cmd}"
    );
    let mut diff_roundtrip: Vec<&str> = diff_cmd.split_whitespace().collect();
    diff_roundtrip.push("--dry-run");
    let diff_reparsed_cli: Cli = clap::Parser::try_parse_from(&diff_roundtrip).unwrap();
    let diff_reparsed = prepare(&diff_reparsed_cli).unwrap();
    assert_eq!(diff_reparsed.identity(), diff_job.identity());
    assert!(diff_reparsed.source.path_style);
    assert!(diff_reparsed.target.as_ref().unwrap().path_style);

    // Non-explicit IP endpoint does not redundantly emit --path-style.
    let ip_cli: Cli = clap::Parser::try_parse_from([
        "s3tl",
        "list",
        "s3://bkt/",
        "-o",
        "/tmp/s3tl-resume-ip-out",
        "--endpoint-url",
        "http://127.0.0.1:9000",
        "--dry-run",
    ])
    .unwrap();
    let ip_cmd = prepare(&ip_cli).unwrap().resume_command_string();
    assert!(!ip_cmd.contains("--path-style"), "{ip_cmd}");
}
