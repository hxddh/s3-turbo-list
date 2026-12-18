use super::{detect_command, output_is_stdout};

fn args(a: &[&str]) -> Vec<String> {
    a.iter().map(|s| s.to_string()).collect()
}

#[test]
fn a_rejected_command_line_with_dash_o_dash_still_streams_to_stdout() {
    assert!(output_is_stdout(&args(&[
        "list", "s3://b/", "-o", "-", "--bogus"
    ])));
    assert!(output_is_stdout(&args(&[
        "list",
        "s3://b/",
        "--output=-",
        "-c",
        "0"
    ])));
    assert!(output_is_stdout(&args(&["list", "-o-", "s3://b/"])));
    assert!(!output_is_stdout(&args(&[
        "list", "s3://b/", "-o", "out", "--bogus"
    ])));
    assert!(!output_is_stdout(&args(&["list", "s3://b/", "-"])));
    // Option values like `--trace -o` or tokens after `--` must not spoof `-o -`.
    assert!(!output_is_stdout(&args(&[
        "list", "--trace", "-o", "-", "s3://b/"
    ])));
    assert!(!output_is_stdout(&args(&[
        "list", "s3://b/", "--", "-o", "-"
    ])));
    // Short-flag clusters with -v / -o / -c.
    assert!(output_is_stdout(&args(&["list", "s3://b/", "-vo", "-"])));
    assert!(output_is_stdout(&args(&["list", "s3://b/", "-vo-"])));
    assert!(output_is_stdout(&args(&["list", "s3://b/", "-vvo", "-"])));
    assert!(!output_is_stdout(&args(&["list", "s3://b/", "-vo", "out"])));
    assert!(!output_is_stdout(&args(&[
        "list", "s3://b/", "-vc", "-o", "-"
    ])));
}

#[test]
fn detect_command_skips_option_values_and_stops_at_double_dash() {
    assert_eq!(
        detect_command(&args(&["--region", "list", "diff", "s3://a/", "s3://b/"])),
        "diff"
    );
    assert_eq!(
        detect_command(&args(&["--endpoint-url", "check", "list", "s3://a/"])),
        "list"
    );
    assert_eq!(detect_command(&args(&["-vc", "list", "check"])), "check");
    assert_eq!(detect_command(&args(&["-vc8", "list", "s3://a/"])), "list");
    assert_eq!(detect_command(&args(&["-vo-", "list", "s3://a/"])), "list");
    assert_eq!(detect_command(&args(&["--", "list", "s3://a/"])), "unknown");
    assert_eq!(detect_command(&args(&["check", "--dry-run"])), "check");
}

#[test]
fn panic_hook_child_helper() {
    let Ok(mode) = std::env::var("S3TL_TEST_TRIGGER_PANIC_HOOK") else {
        return;
    };
    let stdout_is_data = mode == "stderr";
    super::install_panic_hook();
    let _guard = super::arm_panic_context("list", stdout_is_data);
    panic!("synthetic panic for contract verification");
}

#[test]
fn panic_hook_emits_internal_panic_json_and_exits_1_in_subprocess() {
    let exe = std::env::current_exe().unwrap();

    // 1. Standard mode: JSON on stdout, exit code 1.
    let out = std::process::Command::new(&exe)
        .args([
            "--exact",
            "app::usage_tests::panic_hook_child_helper",
            "--nocapture",
        ])
        .env("S3TL_TEST_TRIGGER_PANIC_HOOK", "stdout")
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(1),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let json_start = stdout
        .find('{')
        .unwrap_or_else(|| panic!("missing JSON on stdout: {stdout}"));
    let doc: serde_json::Value = serde_json::from_str(&stdout[json_start..]).unwrap();
    assert_eq!(doc["schema"], "s3tl.result/1");
    assert_eq!(doc["command"], "list");
    assert_eq!(doc["exit_code"], 1);
    assert_eq!(doc["error"]["code"], "internal.panic");
    assert!(
        doc["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("synthetic panic for contract verification")
    );

    // 2. `-o -` mode: JSON on stderr (last line), nothing on stdout, exit code 1.
    let out_err = std::process::Command::new(&exe)
        .args([
            "--exact",
            "app::usage_tests::panic_hook_child_helper",
            "--nocapture",
        ])
        .env("S3TL_TEST_TRIGGER_PANIC_HOOK", "stderr")
        .output()
        .unwrap();
    assert_eq!(out_err.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out_err.stderr);
    let last_json = stderr
        .lines()
        .rev()
        .find(|l| l.starts_with('{'))
        .unwrap_or_else(|| panic!("missing JSON on stderr: {stderr}"));
    let doc2: serde_json::Value = serde_json::from_str(last_json).unwrap();
    assert_eq!(doc2["schema"], "s3tl.result/1");
    assert_eq!(doc2["exit_code"], 1);
    assert_eq!(doc2["error"]["code"], "internal.panic");
}
