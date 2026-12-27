use super::{redact_url as r, redact_url as strict};

#[test]
fn hides_userinfo_and_query() {
    assert_eq!(r("http://u:pw@h:9000/x"), "http://<redacted>@h:9000/x");
    assert_eq!(r("https://h.example/a@b"), "https://h.example/a@b");
    assert_eq!(r("https://h.example"), "https://h.example");
    assert_eq!(r("https://h/x?X-Amz-Security-Token=tok#f"), "https://h/x");
    assert_eq!(r("http://u@h?t=1"), "http://<redacted>@h");
    assert_eq!(r("not a url"), "not a url");
    assert_eq!(
        r("s3://bucket/users/alice@example.com/report.parquet"),
        "s3://bucket/users/alice@example.com/report.parquet"
    );
}

#[test]
fn rejects_leaking_credentials_in_invalid_endpoints_without_corrupting_valid_hosts() {
    // (a) Unsupported schemes fail closed to `<scheme>://<redacted>` (never echoing
    // untrusted authority/path bytes).
    for raw in [
        "ftp://admin:Super/SecretPass@s3.example.com:9000",
        "ftp://user:hunter2@host",
        "https://alice:supersecret@:badport/path?token=leaked",
        "http://alice:SuperSecret",
        "http://alice:SuperSecret\\host:9000",
    ] {
        let out = r(raw);
        let scheme = raw.split("://").next().unwrap();
        assert_eq!(out, format!("{scheme}://<redacted>"), "raw={raw}");
    }

    // (b) Missing `://`, single-slash `scheme:/`, backslashes, embedded `://`,
    // and truncated schemes fail closed to `<redacted>`.
    for raw in [
        "alice:SuperSecretPass99@127.0.0.1:9000",
        "https:/alice:SuperSecretPass99@s3.example.com/my-bucket",
        "https:\\\\alice:SuperSecretPass99@s3.example.com/my-bucket",
        "//alice:SuperSecretPass99@s3.example.com/my-bucket",
        "https:alice:SuperSecretPass99@s3.example.com",
        "  alice:SuperSecretPass99@host/x?next=http://example.com",
        "http:",
        "https:/",
        "s3:/bucket?X-Amz-Security-Token=TOK99",
    ] {
        let out = r(raw);
        assert_eq!(out, "<redacted>", "raw={raw}");
        assert!(!out.contains("SuperSecretPass99") && !out.contains("TOK99"));
    }

    // Unparseable http::Uri with raw `/`, `?`, `#` in password fails closed (zero leak).
    for raw in [
        "  http://alice:p/w@host:9000/x",
        "http://alice:p?w@host:9000/x?tok=1",
        "http://alice:p#w@host:9000/x",
        "http://alice:p/w?secret@host:9000/x",
        "http://alice:p/w#secret@host:9000/x",
        "http://alice:pw?a=b/c@host:9000/x",
        "http://alice:p/w@host:9000/users/bob@example.com",
    ] {
        let out = r(raw);
        assert_eq!(out, "http://<redacted>", "raw={raw}");
        assert!(!out.contains("alice") && !out.contains("secret"));
    }

    // (c) Valid RFC 3986 URL with userinfo AND path `@` on a single-label host
    // MUST preserve host `minio-gw` and full path verbatim.
    assert_eq!(
        r("http://user:secret@minio-gw/tenant@org.example/s3"),
        "http://<redacted>@minio-gw/tenant@org.example/s3"
    );
    assert_eq!(
        r("http://user:pass@minio/org@team/users/alice@example.com"),
        "http://<redacted>@minio/org@team/users/alice@example.com"
    );
    assert_eq!(
        r("http://user:pass@s3.amazonaws.com/x?a=foo@bar&b=baz@qux.com"),
        "http://<redacted>@s3.amazonaws.com/x"
    );
    // Valid unauthenticated URLs with `@` in path or query stay untouched (minus query).
    assert_eq!(
        r("http://gw:9000/tenant@org/s3"),
        "http://gw:9000/tenant@org/s3"
    );
    assert_eq!(
        r("http://minio.local:9000/mybucket/users/alice@example.com/file.parquet"),
        "http://minio.local:9000/mybucket/users/alice@example.com/file.parquet"
    );
    assert_eq!(
        r("http://host:9000?cb=user@evil.com/path"),
        "http://host:9000"
    );
    assert_eq!(r("http://[::1]:9000?a=b@c"), "http://[::1]:9000");

    // (d) P1-SEC-1 vectors: empty/non-numeric/zero/signed/overflow ports,
    // invalid IPv6 brackets, and numeric-port credential-shift paths/queries
    // MUST all fail closed in BOTH `redact_url` and `redact_uri_strict`,
    // and be rejected by `parse_validated_http_uri`.
    for raw in [
        "http://alice:/SuperSecretPass99@127.0.0.1:9000",
        "https://alice:/SuperSecretPass99@127.0.0.1:9000",
        "http://alice:p/SuperSecretPass99@127.0.0.1:9000",
        "https://alice:p/SuperSecretPass99@s3.example.com:9000",
        "http://alice:80/SuperSecretPass99@127.0.0.1:9000",
        "https://alice:443/SuperSecretPass99@127.0.0.1:9000",
        "http://alice:80/SuperSecretPass99@s3.example.com:9000/prefix",
        "http://alice:80/SuperSecretPass99@[::1]:9000",
        "https://alice:443/SuperSecretPass99@[::1]",
        "http://alice:80/SuperSecretPass99@127.0.0.1",
        "http://alice:80?SuperSecretPass99@127.0.0.1:9000",
        "http://alice:80#SuperSecretPass99@127.0.0.1:9000",
        "http://alice:0/SuperSecretPass99@127.0.0.1:9000",
        "http://alice:080/SuperSecretPass99@127.0.0.1:9000",
        "http://alice:+80/SuperSecretPass99@127.0.0.1:9000",
        "http://alice:99999/SuperSecretPass99@127.0.0.1:9000",
        "http://[::1]:/SuperSecretPass99@127.0.0.1:9000",
        "http://[::1]:p/SuperSecretPass99@127.0.0.1:9000",
        "http://[::1]junk/SuperSecretPass99@127.0.0.1:9000",
        "http://[alice:p]:9000/SuperSecretPass99@127.0.0.1:9000",
        "http://user:p@ss:80/SuperSecretPass99@127.0.0.1:9000",
    ] {
        let scheme = raw.split("://").next().unwrap();
        let expected = format!("{scheme}://<redacted>");
        assert!(
            super::parse_validated_http_uri(raw).is_err(),
            "parse_validated_http_uri must reject {raw}"
        );
        assert_eq!(r(raw), expected, "redact_url failed on {raw}");
        assert_eq!(strict(raw), expected, "redact_uri_strict failed on {raw}");
        assert!(!r(raw).contains("SuperSecretPass99"));
    }
}

#[test]
fn redact_uri_strict_matches_rfc3986_authority_only() {
    assert_eq!(
        strict("http://gw:9000/tenant@org.example/s3"),
        "http://gw:9000/tenant@org.example/s3"
    );
    assert_ne!(
        strict("http://gw:9000/tenant@org.example/s3"),
        strict("http://org.example/s3")
    );
    assert_eq!(
        strict("http://user:pass@gw:9000/tenant@org.example/s3?tok=1#frag"),
        "http://<redacted>@gw:9000/tenant@org.example/s3"
    );
    assert_eq!(
        strict("https://[::1]:8443/v1/tenant@org"),
        "https://[::1]:8443/v1/tenant@org"
    );
    assert_eq!(strict("alice:SuperSecret@127.0.0.1:9000"), "<redacted>");
    // Idempotency on already-redacted URIs (critical for checkpoint/error reuse).
    for already in [
        "http://<redacted>@127.0.0.1:9000",
        "http://<redacted>@gw:9000/tenant@org.example/s3",
        "https://<redacted>@[::1]:8443/v1/tenant@org",
        "http://<redacted>",
        "<redacted>",
    ] {
        assert_eq!(
            r(already),
            already,
            "redact_url not idempotent on {already}"
        );
        assert_eq!(
            strict(already),
            already,
            "redact_uri_strict not idempotent on {already}"
        );
    }
}

fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn oracle_seeds(default: usize) -> usize {
    std::env::var("S3TL_ORACLE_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(default)
}

/// Oracle 3 (part 1 — URI redaction): randomized property oracle across valid
/// and invalid schemes, percent-encoded & raw-delimiter credentials, all host
/// classes (single-label, FQDN, IPv4, IPv6, AWS link-local), optional ports,
/// and `@`-bearing paths + queries.
#[test]
fn oracle3_uri_redaction_property_matrix() {
    let valid_schemes = ["http", "https", "HTTP", "HTTPS"];
    let invalid_schemes = ["ftp", "sftp", "ssh", "custom+s3"];
    let hosts = [
        "minio-gw",
        "s3.amazonaws.com",
        "127.0.0.1",
        "169.254.169.254",
        "169.254.170.23",
        "[::1]",
        "[fd00:ec2::254]",
        "[fd00:ec2::23]",
    ];
    let ports = ["", ":80", ":443", ":9000", ":8443"];
    let paths = [
        "",
        "/bucket",
        "/tenant@org.example/s3",
        "/org@team/users/alice@example.com",
        "/a/b/c@d/obj",
    ];
    let queries = [
        "",
        "?X-Amz-Security-Token=QUERYSECRET99",
        "?a=foo@bar&b=baz@qux.com",
        "#frag@mentSECRET",
    ];
    let valid_creds = [
        ("user", "s3cr3tPASS"),
        ("alice", "p%2Fw%3Fq%23f"),
        ("admin", "2026%2FMySecretPass"),
        ("user", "p@ss:word@123"),
        ("007", "9999:secretToken"),
    ];
    let rejected_raw_creds = [
        ("alice", "p/RawSecretA"),
        ("alice", "p?RawSecretB"),
        ("alice", "p#RawSecretC"),
        ("admin", "Super/RawSecretD"),
        ("alice", "/RawSecretEmptyPort"),
        ("alice", "80/RawSecretNumPort"),
        ("alice", "443?RawSecretQueryPort"),
        ("alice", "80#RawSecretFragPort"),
        ("alice", "0/RawSecretZeroPort"),
        ("alice", "+80/RawSecretSignedPort"),
        ("alice", "99999/RawSecretOverflowPort"),
        ("alice", "80/RawSecretMultiQ?part2/part3"),
        ("alice", "80/RawSecretMultiAmp?a=1&b=part3"),
        ("alice", "443/RawSecretMultiFrag#frag/part3"),
        ("alice", "9000/RawSecretMix?a=1#b/c"),
        ("alice", "443/RawSecretB64?part2/tok=="),
        ("alice", "443/RawSecretB64Frag#tok=="),
    ];

    let rounds = oracle_seeds(600);
    let mut rng = 0x5333_746C_0003_3304u64;
    for i in 0..rounds {
        let host = hosts[(splitmix64(&mut rng) as usize) % hosts.len()];
        let port = ports[(splitmix64(&mut rng) as usize) % ports.len()];
        let path = paths[(splitmix64(&mut rng) as usize) % paths.len()];
        let query = queries[(splitmix64(&mut rng) as usize) % queries.len()];

        // 1) Valid RFC 3986 http(s) URI with credentials: zero password residue,
        //    exact preservation of scheme/host/port/path, and idempotency.
        let scheme = valid_schemes[(splitmix64(&mut rng) as usize) % valid_schemes.len()];
        let (u, pw) = valid_creds[(splitmix64(&mut rng) as usize) % valid_creds.len()];
        let url = format!("{scheme}://{u}:{pw}@{host}{port}{path}{query}");
        let expected = format!("{scheme}://<redacted>@{host}{port}{path}");
        let out_r = r(&url);
        let out_s = strict(&url);
        assert_eq!(out_r, expected, "round={i} redact_url corrupted {url}");
        assert_eq!(
            out_s, expected,
            "round={i} redact_uri_strict corrupted {url}"
        );
        assert_eq!(r(&out_r), out_r, "round={i} redact_url not idempotent");
        assert!(!out_r.contains(pw), "round={i} password leaked in {out_r}");
        assert!(!out_r.contains("QUERYSECRET99"));
        assert!(!out_r.contains("frag@mentSECRET"));

        // 2) Unauthenticated valid http(s) URI (including `@` in path): verbatim
        //    identity (with query/fragment stripped). Non-IP `host:port/path`
        //    with `@domain` in query is syntactically ambiguous with a port-prefixed
        //    password shift (`alice:443/Secret?a=1&b=p@domain`) and fails closed.
        let plain = format!("{scheme}://{host}{port}{path}{query}");
        let is_ip_host = host.starts_with('[') || host.parse::<std::net::Ipv4Addr>().is_ok();
        let ambiguous_query_shift =
            !is_ip_host && !port.is_empty() && !path.is_empty() && query.contains("@qux.com");
        let expected_plain = if ambiguous_query_shift {
            format!("{scheme}://<redacted>")
        } else {
            format!("{scheme}://{host}{port}{path}")
        };
        assert_eq!(r(&plain), expected_plain, "round={i} plain={plain}");
        assert_eq!(strict(&plain), expected_plain, "round={i} plain={plain}");

        // 3) Invalid/rejected endpoints with raw unencoded `/`/`?`/`#` passwords
        //    (including empty/numeric/zero/signed/overflow port prefix):
        //    zero password residue across both `redact_url` and `redact_uri_strict`.
        let (ru, rpw) =
            rejected_raw_creds[(splitmix64(&mut rng) as usize) % rejected_raw_creds.len()];
        let bad_scheme = if i % 2 == 0 {
            invalid_schemes[(splitmix64(&mut rng) as usize) % invalid_schemes.len()]
        } else {
            scheme
        };
        // Only path-only numeric-port shifts (`http://alice:80/Secret@domain`)
        // are syntactically isomorphic to valid `@`-bearing gateway paths
        // (`http://gw:9000/tenant@org.example/s3`); query/fragment shifts must
        // fail closed even on portless bare hosts (`localhost`, `s3.example.com`).
        let is_path_only_numeric = !rpw.contains('?')
            && !rpw.contains('#')
            && rpw
                .split_once('/')
                .is_some_and(|(p, _)| p.parse::<u16>().is_ok_and(|n| n > 0 && !p.starts_with('0')));
        let target_port = if is_path_only_numeric
            && port.is_empty()
            && !host.starts_with('[')
            && !host.contains("127.")
            && !host.contains("169.")
        {
            ":9000"
        } else {
            port
        };
        let bad_url = format!("{bad_scheme}://{ru}:{rpw}@{host}{target_port}{path}{query}");
        let out_bad = r(&bad_url);
        assert_eq!(
            strict(&bad_url),
            out_bad,
            "round={i} redact_uri_strict diverged from redact_url on {bad_url}"
        );
        assert!(
            !out_bad.contains("RawSecret") && !out_bad.contains(rpw),
            "round={i} rejected URL leaked secret: {bad_url} -> {out_bad}"
        );
        assert!(
            out_bad.starts_with(&format!("{bad_scheme}://<redacted>")),
            "round={i} expected redacted prefix: {bad_url} -> {out_bad}"
        );
        assert_eq!(
            r(&out_bad),
            out_bad,
            "round={i} bad redaction not idempotent"
        );

        // 4) Non-http(s)/s3 schemes fail closed to `<scheme>://<redacted>` in
        //    BOTH `redact_url` and `redact_uri_strict` (single source of truth).
        let inv_scheme = invalid_schemes[(splitmix64(&mut rng) as usize) % invalid_schemes.len()];
        let ftp_url = format!("{inv_scheme}://{u}:{pw}@{host}{port}/bucket{query}");
        let expected_ftp = format!("{inv_scheme}://<redacted>");
        assert_eq!(r(&ftp_url), expected_ftp, "round={i} ftp_url={ftp_url}");
        assert_eq!(
            strict(&ftp_url),
            expected_ftp,
            "round={i} ftp_url={ftp_url}"
        );

        // 5) `s3://` scheme property matrix: valid bucket names preserve `@`-bearing
        //    object paths while stripping presigned query tokens; credential-bearing
        //    `s3://` URLs fail closed to `<scheme>://<redacted>`.
        let s3_schemes = ["s3", "S3"];
        let valid_buckets = ["b", "my-bucket", "a.b.c", "My_Bucket.123", "-bad"];
        let s3_scheme = s3_schemes[(splitmix64(&mut rng) as usize) % s3_schemes.len()];
        let bucket = valid_buckets[(splitmix64(&mut rng) as usize) % valid_buckets.len()];
        let presigned = "?X-Amz-Security-Token=STSTOKEN88&X-Amz-Signature=SIGHEX77";
        let valid_s3 = format!("{s3_scheme}://{bucket}{path}{presigned}");
        let expected_s3 = format!("{s3_scheme}://{bucket}{path}");
        assert_eq!(r(&valid_s3), expected_s3, "round={i} valid_s3={valid_s3}");
        assert_eq!(
            format!("{}", super::RedactedUri(&valid_s3)),
            expected_s3,
            "round={i} RedactedUri Display mismatch"
        );

        let bad_s3_raw = format!("{s3_scheme}://{ru}:{rpw}@{host}{port}{path}{presigned}");
        let out_bad_s3 = r(&bad_s3_raw);
        assert_eq!(
            out_bad_s3,
            format!("{s3_scheme}://<redacted>"),
            "round={i} bad_s3_raw={bad_s3_raw}"
        );
        for secret in ["RawSecret", rpw, "STSTOKEN88", "SIGHEX77"] {
            assert!(
                !out_bad_s3.contains(secret),
                "round={i} bad_s3_raw leaked '{secret}': {out_bad_s3}"
            );
        }

        let bad_s3_auth = format!("{s3_scheme}://{u}:{pw}@{bucket}/prefix{presigned}");
        let out_s3_auth = r(&bad_s3_auth);
        assert_eq!(
            out_s3_auth,
            format!("{s3_scheme}://<redacted>"),
            "round={i} bad_s3_auth={bad_s3_auth}"
        );
        for secret in [pw, "STSTOKEN88", "SIGHEX77"] {
            assert!(
                !out_s3_auth.contains(secret),
                "round={i} bad_s3_auth leaked '{secret}': {out_s3_auth}"
            );
        }

        // 6) Malformed prefix fuzz matrix (missing `://`, single slash `scheme:/`,
        //    backslashes, leading whitespace, embedded `://`, truncated schemes,
        //    invalid ports): zero secret residue guaranteed fail-closed.
        let malformed_prefixes = [
            "",
            " ",
            "\t ",
            "//",
            "http:",
            "https:",
            "http:/",
            "https:/",
            "s3:/",
            "https:\\\\",
            "http:\\",
            "ftp:/",
            "  https:/",
            "123://",
            "://",
        ];
        let mpref = malformed_prefixes[(splitmix64(&mut rng) as usize) % malformed_prefixes.len()];
        let malformed_cases = [
            format!("{mpref}{u}:{pw}@{host}{port}{path}{presigned}"),
            format!("{mpref}{ru}:{rpw}@{host}{port}{path}{query}"),
            format!("{mpref}{u}:{pw}@{host}/x?next=http://example.com"),
            format!("{scheme}://{u}:{pw}\\{host}{port}{path}"),
            format!("{scheme}://{u}:{pw}@:badport{path}{presigned}"),
            format!("{scheme}://{u}:TopSecretToken99"),
        ];
        for bad in malformed_cases {
            let out = r(&bad);
            for secret in [
                pw,
                rpw,
                "TopSecretToken99",
                "RawSecret",
                "STSTOKEN88",
                "SIGHEX77",
                "QUERYSECRET99",
            ] {
                assert!(
                    !out.contains(secret),
                    "round={i} malformed '{bad}' leaked '{secret}': {out}"
                );
            }
            assert!(
                out.ends_with("<redacted>"),
                "round={i} malformed '{bad}' must fail closed to *<redacted>, got '{out}'"
            );
        }
    }

    // Direct `is_valid_s3_bucket` invariants.
    for ok in ["b", "my-bucket", "a.b.c", "My_Bucket.123", "-bad", "bad-"] {
        assert!(super::is_valid_s3_bucket(ok), "expected valid bucket: {ok}");
    }
    for bad in [
        "",
        ".",
        "..",
        "user:pass@bucket",
        "admin:Super",
        "bucket?tok=1",
        "bucket#frag",
        "bad bucket",
        "a/b",
    ] {
        assert!(
            !super::is_valid_s3_bucket(bad),
            "expected invalid bucket: {bad}"
        );
    }
}

#[test]
fn multi_delimiter_query_fragment_credential_shift_is_redacted() {
    // [P1-SEC-2] & [P1-SEC-3]: password starting with `<valid-port>/` followed
    // by `?` or `#` and secondary delimiters, Base64 `=`/`==` padding, or
    // portless hosts (`@s3.amazonaws.com`, `@s3.example.com`, `@localhost`)
    // must fail closed.
    for bad in [
        "http://alice:80/SuperSecretPass1?part2/part3@127.0.0.1:9000",
        "http://alice:80/SuperSecretPass1?a=1&b=part3@127.0.0.1:9000",
        "http://alice:80/SuperSecretPass1#frag/part3@127.0.0.1:9000",
        "https://alice:443/SuperSecretPass1?k=v&x=y#z/w@s3.example.com",
        "http://alice:9000/SuperSecretPass1?a=1?b=2@[::1]:9000",
        "https://alice:443/SuperSecretKeyPart1?part2/tok==@s3.amazonaws.com",
        "https://alice:443/SuperSecretKeyPart1#tok==@s3.amazonaws.com",
        "https://alice:443/SuperSecretKeyPart1?a=1&b=part3@s3.example.com",
        "https://alice:443/SuperSecretKeyPart1?part2/part3@localhost",
        "http://alice:80/SuperSecretKeyPart1#x=1@localhost",
    ] {
        let out = r(bad);
        assert!(
            !out.contains("SuperSecret"),
            "leaked secret for '{bad}': {out}"
        );
        assert!(
            out.ends_with("<redacted>"),
            "expected fail-closed redaction for '{bad}', got '{out}'"
        );
        assert!(
            super::parse_validated_http_uri(bad).is_err(),
            "parse_validated_http_uri must reject shifted credentials: {bad}"
        );
    }

    // Legitimate gateway paths and non-ambiguous query parameters containing `@`
    // must NOT be false-positived.
    assert_eq!(
        r("https://minio-gw.example.com/s3?cb=user@example.com/path"),
        "https://minio-gw.example.com/s3"
    );
    assert_eq!(
        r("http://gw:9000/tenant@org.example/s3?x=1&y=2"),
        "http://gw:9000/tenant@org.example/s3"
    );
    assert!(
        super::parse_validated_http_uri("http://gw:9000/tenant@org.example/s3").is_ok(),
        "legitimate @ in gateway path must still parse"
    );
}

#[test]
fn redact_error_body_sanitizes_headers_xml_urls_tokens_and_boundary_secrets() {
    let raw = concat!(
        "<Error><Code>AccessDenied</Code>",
        "<AWSAccessKeyId>AKIAIOSFODNN7EXAMPLE</AWSAccessKeyId>",
        "<SessionToken>FwoGZXIvYXdzEBYaDSECRETTOKEN12345</SessionToken>",
        "<Message>Authorization: AWS4-HMAC-SHA256 Credential=ASIA1234567890ABCDEF/20261222/us-east-1/s3/aws4_request, Signature=abcdef0123456789\n",
        "x-amz-security-token: SecTokHeaderValue999\n",
        "x-amz-s3session-token: ExpressTokValue888\n",
        "upstream https://alice:SuperSecretPw@minio.internal:9000/bucket?X-Amz-Security-Token=QueryTok777&X-Amz-Signature=SigHex666",
        "</Message></Error>"
    );
    let redacted = super::redact_error_body(raw, 512);
    for leaked in [
        "AKIAIOSFODNN7EXAMPLE",
        "ASIA1234567890ABCDEF",
        "FwoGZXIvYXdzEBYaDSECRETTOKEN12345",
        "abcdef0123456789",
        "SecTokHeaderValue999",
        "ExpressTokValue888",
        "SuperSecretPw",
        "QueryTok777",
        "SigHex666",
    ] {
        assert!(
            !redacted.contains(leaked),
            "redact_error_body leaked '{leaked}': {redacted}"
        );
    }
    assert!(redacted.contains("AccessDenied"));

    // Secret straddling byte 512 must be redacted BEFORE truncation.
    let pad = "a".repeat(500);
    let boundary_raw = format!("{pad} AKIAIOSFODNN7EXAMPLE tail");
    let boundary_out = super::redact_error_body(&boundary_raw, 512);
    assert!(boundary_out.len() <= 512);
    assert!(
        !boundary_out.contains("AKIAIOSFODNN"),
        "partial AKIA prefix leaked across 512B boundary: {boundary_out}"
    );
}

#[test]
fn redact_error_body_sanitizes_all_aws_key_prefixes_and_json_credentials() {
    let raw = concat!(
        r#"{"AccessKeyId":"AIDA1234567890ABCDEF","#,
        r#""SecretAccessKey":"SuperSecretJsonValue/+=99","#,
        r#""SessionToken":"IQoJb3JpZ2luX2VjECSessionTok88","#,
        r#""accessToken":"sso-bearer-secret-77","#,
        r#""clientSecret":"oidc-client-secret-66","#,
        r#""note":"roles AROA1234567890ABCDEF ABIA1234567890ABCDEF ACCA1234567890ABCDEF"}"#
    );
    let out = super::redact_error_body(raw, 1024);
    for leaked in [
        "AIDA1234567890ABCDEF",
        "SuperSecretJsonValue",
        "IQoJb3JpZ2luX2VjECSessionTok88",
        "sso-bearer-secret-77",
        "oidc-client-secret-66",
        "AROA1234567890ABCDEF",
        "ABIA1234567890ABCDEF",
        "ACCA1234567890ABCDEF",
    ] {
        assert!(!out.contains(leaked), "leaked '{leaked}' in: {out}");
    }
    assert!(out.contains("\"SecretAccessKey\":\"<redacted>\""));
    assert!(out.contains("\"SessionToken\":\"<redacted>\""));
}

#[test]
fn redact_sensitive_text_covers_xml_attrs_kv_json_and_embedded_urls() {
    let raw = concat!(
        r#"<Error><AWSAccessKeyId attr="1">CUSTOMKEYID123456</AWSAccessKeyId>"#,
        r#"<AccessKeyId ns="s3">PLAINKEY987654</AccessKeyId>"#,
        r#"<Signature alg="v4">deadbeefcafebabe00112233</Signature>"#,
        r#"<StringToSign>AWS4-HMAC-SHA256\n20261225T000000Z\nSECRET_STS_PAYLOAD</StringToSign>"#,
        r#"<SelfClosed attr="1"/>"#,
        r#"<Message>AWSAccessKeyId=RAWAKID99&aws_access_key_id=ENVKEY88 Signature=SIGVAL77 password=PASSVAL66 "#,
        r#"endpoint http://alice:UrlPass55@minio.local:9000/b, "#,
        r#"{"x-amz-security-token":"HDRTOK44","signature":"JSONSIG33","password":"JSONPASS22"}</Message></Error>"#
    );
    let out = super::redact_sensitive_text(raw);
    for leaked in [
        "CUSTOMKEYID123456",
        "PLAINKEY987654",
        "deadbeefcafebabe00112233",
        "SECRET_STS_PAYLOAD",
        "RAWAKID99",
        "ENVKEY88",
        "SIGVAL77",
        "PASSVAL66",
        "UrlPass55",
        "HDRTOK44",
        "JSONSIG33",
        "JSONPASS22",
    ] {
        assert!(
            !out.contains(leaked),
            "redact_sensitive_text leaked '{leaked}' in: {out}"
        );
    }
    assert!(
        out.contains("http://<redacted>@minio.local:9000/b"),
        "expected redacted URL host/path preserved in: {out}"
    );
    assert!(out.contains(r#"<SelfClosed attr="1"/>"#));
}

#[test]
fn redact_sensitive_text_handles_escaped_json_in_nested_trace_bodies() {
    // [P3-TRACE-ESCAPED-JSON]: escaped JSON inside serialized error/trace payloads
    // (`\"password\":\"...\"`, `\"SecretAccessKey\":\"...\"`, `\"token\":\"a\\\"b\"`)
    // must be redacted without leaking the secret value.
    let escaped = concat!(
        r#"{"truncated_raw_body":"{\"password\":\"SuperEscapedPass123\","#,
        r#"\"SecretAccessKey\":\"EscapedSecKey/+=456\","#,
        r#"\"SessionToken\":\"Escaped\\\"QuotedTok789\","#,
        r#"\"safe\":\"ok\"}"}"#
    );
    let out = super::redact_sensitive_text(escaped);
    for leaked in [
        "SuperEscapedPass123",
        "EscapedSecKey/+=456",
        "QuotedTok789",
        "Escaped\\",
    ] {
        assert!(
            !out.contains(leaked),
            "escaped JSON secret '{leaked}' leaked in: {out}"
        );
    }
    assert!(
        out.contains(r#"\"safe\":\"ok\""#),
        "non-secret field altered: {out}"
    );
    assert!(
        out.contains(r#"\"password\":\"<redacted>\""#),
        "expected escaped password redaction: {out}"
    );
    assert!(
        out.contains(r#"\"SecretAccessKey\":\"<redacted>\""#),
        "expected escaped SecretAccessKey redaction: {out}"
    );
}

#[test]
fn redact_sensitive_text_normalizes_stems_unicode_escapes_and_json_containers() {
    // [P2-1] Unified stem-normalized redactor covering snake_case, KV forms,
    // JSON `\u00XX` escaped key names, JSON `authorization`, and array/object values.
    let raw = concat!(
        r#"kv: client_secret=CS_KV_11 refresh_token=RT_KV_22 access_token=AT_KV_33 "#,
        r#"id_token=IT_KV_44 token=GEN_TOK_55 secret=GEN_SEC_66 "#,
        r#"json: {"client_secret":"CS_JSON_11","refresh_token":"RT_JSON_22","#,
        r#""access_token":"AT_JSON_33","id_token":"IT_JSON_44","#,
        r#""\u0070assword":"UNI_PASS_77","secret\u0041ccessKey":"UNI_SAK_88","#,
        r#""authorization":"Bearer AUTH_HDR_99","#,
        r#""token":["ARR_TOK_A","ARR_\"QUOTED\"_B"],"#,
        r#""secret":{"nested":"OBJ_SECRET_C","inner":["OBJ_ARR_D"]},"#,
        r#""credentials":{"found":true},"#,
        r#""safe_field":"keep-me"}"#
    );
    let out = super::redact_sensitive_text(raw);
    for leaked in [
        "CS_KV_11",
        "RT_KV_22",
        "AT_KV_33",
        "IT_KV_44",
        "GEN_TOK_55",
        "GEN_SEC_66",
        "CS_JSON_11",
        "RT_JSON_22",
        "AT_JSON_33",
        "IT_JSON_44",
        "UNI_PASS_77",
        "UNI_SAK_88",
        "AUTH_HDR_99",
        "ARR_TOK_A",
        "QUOTED",
        "OBJ_SECRET_C",
        "OBJ_ARR_D",
    ] {
        assert!(
            !out.contains(leaked),
            "secret '{leaked}' leaked after stem-normalized redaction: {out}"
        );
    }
    assert!(
        out.contains(r#""credentials":{"found":true}"#)
            && out.contains(r#""safe_field":"keep-me""#),
        "non-secret JSON field was altered: {out}"
    );
}
