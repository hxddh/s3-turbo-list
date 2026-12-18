use super::*;
use clap::CommandFactory;

#[test]
fn cli_definition_is_valid() {
    Cli::command().debug_assert();
}

#[test]
fn s3_url_parses_bucket_and_prefix() {
    assert_eq!(
        S3Url::parse("s3://b").unwrap(),
        S3Url {
            bucket: "b".into(),
            prefix: "".into()
        }
    );
    assert_eq!(S3Url::parse("s3://b/").unwrap().prefix, "");
    assert_eq!(
        S3Url::parse("s3://b/logs/2026/").unwrap().prefix,
        "logs/2026/"
    );
    assert_eq!(S3Url::parse("s3://b/a//b").unwrap().prefix, "a//b");
    assert_eq!(
        S3Url::parse("s3://bucket/users/alice@example.com/file.parquet")
            .unwrap()
            .prefix,
        "users/alice@example.com/file.parquet"
    );
    assert!(S3Url::parse("b/x").is_err());
    assert!(S3Url::parse("s3:///x").is_err());
    assert_eq!(S3Url::parse("s3://b/p").unwrap().url(), "s3://b/p");
    assert_eq!(S3Url::parse("s3://b").unwrap().url(), "s3://b/");

    // Credential-bearing and presigned URLs must be rejected without echoing secrets.
    for bad in [
        "https://alice:SuperSecret@s3.example.com/b?X-Amz-Security-Token=TOK999&X-Amz-Signature=SIG999",
        "s3:///prefix?X-Amz-Security-Token=TOK999&X-Amz-Signature=SIG999",
        "s3://alice:SuperSecret@bucket/prefix",
        "s3://admin:Super/SecretPass@host/prefix",
        "s3://bucket?X-Amz-Security-Token=TOK999",
    ] {
        let err = S3Url::parse(bad).unwrap_err();
        for secret in ["SuperSecret", "SecretPass", "TOK999", "SIG999"] {
            assert!(
                !err.contains(secret),
                "S3Url::parse error leaked '{secret}' for '{bad}': {err}"
            );
        }
    }
}

#[test]
fn global_options_go_anywhere() {
    let cli = Cli::try_parse_from([
        "s3tl",
        "-c",
        "8",
        "list",
        "s3://b/p",
        "--endpoint-url",
        "http://h",
        "-o",
        "out",
    ])
    .unwrap();
    assert_eq!(cli.global.concurrency, Some(8));
    assert_eq!(cli.global.endpoint_url.as_deref(), Some("http://h"));
    assert!(matches!(cli.cmd, Command::List { output: Some(ref o), .. } if o == "out"));
}

#[test]
fn diff_takes_resume_but_no_delimiter() {
    let cli =
        Cli::try_parse_from(["s3tl", "diff", "s3://a", "s3://b", "-o", "d", "--resume"]).unwrap();
    assert!(matches!(cli.cmd, Command::Diff { resume: true, .. }));
    assert!(Cli::try_parse_from(["s3tl", "diff", "s3://a", "s3://b", "--delimiter", "/"]).is_err());
}
