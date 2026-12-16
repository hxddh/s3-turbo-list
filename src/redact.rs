//! Redaction of URLs shown in results, logs and traces.
//!
//! Single source of truth (whitelist structural reconstruction + fail-closed):
//! - [`redact_uri_strict`] implements exact RFC 3986 authority-scoped redaction
//!   for already-validated `scheme://` URIs (replaces `userinfo@` strictly within
//!   `rest[..auth_end]` before `/`, `?`, `#`, strips query/fragment, and fails
//!   closed to `<redacted>` on delimiter-bearing schemeless inputs).
//! - [`redact_url`] reconstructs ONLY strictly validated `http(s)://` and `s3://`
//!   URIs from verified non-secret components (preserving `@` in valid paths and
//!   object keys, dropping query/fragment). Any malformed or unsupported URI
//!   fails closed (`<scheme>://<redacted>` when a valid RFC 3986 `scheme://`
//!   prefix is present, or `<redacted>` for schemeless / single-slash /
//!   backslash / embedded-`://` strings with URI/credential delimiters) so raw
//!   passwords or tokens can never leak into error messages or result JSON.

/// True iff `scheme` is a valid RFC 3986 scheme (`ALPHA *(ALPHA / DIGIT / "+" / "-" / ".")`).
#[inline]
fn is_valid_rfc3986_scheme(scheme: &str) -> bool {
    let mut bytes = scheme.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    first.is_ascii_alphabetic()
        && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
}

/// True iff `path` contains backslashes or ASCII control characters that must
/// fail closed instead of being echoed verbatim.
#[inline]
fn has_unsafe_path_chars(path: &str) -> bool {
    path.bytes().any(|b| b.is_ascii_control() || b == b'\\')
}

/// Fail-closed redaction for inputs without a valid RFC 3986 `scheme://` prefix:
/// echoes only plain delimiter-free words (e.g. `"not a url"`), and collapses
/// any string containing `@`, `:`, `?`, `#`, `=`, `\`, `/`, or control chars
/// (such as `alice:pass@127.0.0.1:9000`, `https:/alice:pass@host`, or
/// `alice:pass@host?next=http://ex.com`) to `"<redacted>"`.
#[inline]
fn redact_schemeless(trimmed: &str) -> String {
    if !trimmed.is_empty()
        && !trimmed.bytes().any(|b| {
            matches!(b, b'@' | b':' | b'?' | b'#' | b'=' | b'\\' | b'/') || b.is_ascii_control()
        })
    {
        trimmed.to_string()
    } else {
        "<redacted>".to_string()
    }
}

/// Strictly RFC 3986 authority-scoped redaction matching `http::Uri`:
/// replaces `userinfo@` only within the authority (before the first `/`, `?`, `#`)
/// and drops any query/fragment. Works for any valid RFC 3986 `scheme://`,
/// preserving valid endpoints with `@` in their base path (e.g.
/// `http://gw:9000/tenant@org.example/s3`) without ever colliding with a
/// different host (`http://org.example/s3`).
pub fn redact_uri_strict(url: &str) -> String {
    let trimmed = url.trim();
    let Some(pos) = trimmed.find("://") else {
        return redact_schemeless(trimmed);
    };
    if !is_valid_rfc3986_scheme(&trimmed[..pos]) {
        return redact_schemeless(trimmed);
    }
    let scheme_end = pos + 3;
    let rest = &trimmed[scheme_end..];
    let auth_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let clean_rest = rest.split(['?', '#']).next().unwrap_or(rest);
    if let Some(at) = rest[..auth_end].rfind('@') {
        let after_at = &clean_rest[at + 1..];
        format!("{}<redacted>@{}", &trimmed[..scheme_end], after_at)
    } else {
        format!("{}{}", &trimmed[..scheme_end], clean_rest)
    }
}

/// Validate an HTTP authority (`[userinfo@]host[:port]`) and return
/// `(has_userinfo, hostport)` iff `host[:port]` is strictly valid RFC 3986.
///
/// `http::Uri` leniently accepts some non-RFC authorities containing `:` in an
/// unbracketed host (such as `alice:p` from `http://alice:p/w@host:9000` or
/// `alice:` from `http://alice:/secret@host:9000`), which would otherwise slip
/// past `http::Uri::parse` and leak unencoded credentials containing `/`/`?`/`#`.
fn parse_valid_http_authority(auth: &str) -> Option<(bool, &str)> {
    let (has_userinfo, hostport) = match auth.rfind('@') {
        Some(at) => (true, &auth[at + 1..]),
        None => (false, auth),
    };
    if hostport.is_empty() {
        return None;
    }
    let (host, port) = if let Some(after_open) = hostport.strip_prefix('[') {
        let close = after_open.find(']')?;
        let host = &after_open[..close];
        if host.is_empty() {
            return None;
        }
        let tail = &after_open[close + 1..];
        if tail.is_empty() {
            (host, None)
        } else {
            let p = tail.strip_prefix(':')?;
            (host, Some(p))
        }
    } else if let Some((h, p)) = hostport.split_once(':') {
        (h, Some(p))
    } else {
        (hostport, None)
    };
    if host.is_empty()
        || host.bytes().any(|b| {
            matches!(b, b'[' | b']' | b'\\' | b' ' | b'\t' | b'\r' | b'\n') || b.is_ascii_control()
        })
    {
        return None;
    }
    if let Some(p) = port
        && (p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()) || p.parse::<u16>().is_err())
    {
        return None;
    }
    Some((has_userinfo, hostport))
}

/// True iff `bucket` contains only valid S3 bucket-name characters (ASCII
/// alphanumeric plus `-`, `_`, `.`; rejecting empty, `.`, `..`, credentials
/// with `:`/`@`, whitespace, and query/fragment delimiters).
#[inline]
pub fn is_valid_s3_bucket(bucket: &str) -> bool {
    !bucket.is_empty()
        && bucket != "."
        && bucket != ".."
        && bucket
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// Zero-overhead `Display`/`Debug` wrapper that formats an untrusted URI via
/// [`redact_url`], preventing accidental raw-URL echoing in error messages.
#[derive(Clone, Copy)]
pub struct RedactedUri<'a>(pub &'a str);

impl std::fmt::Display for RedactedUri<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&redact_url(self.0))
    }
}

impl std::fmt::Debug for RedactedUri<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&redact_url(self.0), f)
    }
}

/// Redact an untrusted endpoint or URL for error messages and diagnostics via
/// strict whitelist structural reconstruction + fail-closed malformed rejection.
///
/// - Valid `s3://bucket[/key]` URLs reconstruct `"{scheme}://{bucket}{path}"`,
///   preserving `@` in object keys while stripping `?query`/`#fragment`.
/// - Valid RFC 3986 `http(s)://[userinfo@]host[:port][/path]` URIs (verified by
///   both [`parse_valid_http_authority`] and `http::Uri`) reconstruct strictly
///   from validated components, replacing any `userinfo@` with `<redacted>@`
///   and dropping `?query`/`#fragment` while preserving `@` in valid paths.
/// - Any unsupported scheme (`ftp://`, `sftp://`, ...) or syntactically invalid
///   URI fails closed (`"{scheme}://<redacted>"` when a valid RFC 3986
///   `scheme://` prefix exists, or `"<redacted>"` for missing `://`, single
///   slash `https:/...`, backslashes, embedded `://`, or delimiter-bearing
///   schemeless strings) instead of guessing where a password begins or ends.
pub fn redact_url(url: &str) -> String {
    let trimmed = url.trim();
    let Some(pos) = trimmed.find("://") else {
        return redact_schemeless(trimmed);
    };
    let scheme = &trimmed[..pos];
    if !is_valid_rfc3986_scheme(scheme) {
        return redact_schemeless(trimmed);
    }
    let rest = &trimmed[pos + 3..];
    let auth_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let auth = &rest[..auth_end];
    let path_only = rest[auth_end..].split(['?', '#']).next().unwrap_or("");

    if !has_unsafe_path_chars(path_only) {
        if scheme.eq_ignore_ascii_case("s3") && is_valid_s3_bucket(auth) {
            return format!("{scheme}://{auth}{path_only}");
        }
        let http_like = scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https");
        if http_like
            && let Some((has_userinfo, hostport)) = parse_valid_http_authority(auth)
            && trimmed
                .parse::<http::Uri>()
                .is_ok_and(|u| u.authority().is_some_and(|a| !a.host().is_empty()))
        {
            return if has_userinfo {
                format!("{scheme}://<redacted>@{hostport}{path_only}")
            } else {
                format!("{scheme}://{hostport}{path_only}")
            };
        }
    }

    format!("{scheme}://<redacted>")
}

#[cfg(test)]
mod tests {
    use super::{redact_uri_strict as strict, redact_url as r};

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
        ];

        let rounds = oracle_seeds(600);
        let mut rng = 0x5333_746C_0003_3304u64;
        for i in 0..rounds {
            let host = hosts[(splitmix64(&mut rng) as usize) % hosts.len()];
            let port = ports[(splitmix64(&mut rng) as usize) % ports.len()];
            let path = paths[(splitmix64(&mut rng) as usize) % paths.len()];
            let query = queries[(splitmix64(&mut rng) as usize) % queries.len()];

            // 1) Valid RFC 3986 http(s) URI with credentials: zero password residue AND
            //    exact preservation of scheme, host, port, and path.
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
            assert!(!out_r.contains(pw), "round={i} password leaked in {out_r}");
            assert!(!out_r.contains("QUERYSECRET99"));
            assert!(!out_r.contains("frag@mentSECRET"));

            // 2) Unauthenticated valid http(s) URI (including `@` in path): verbatim
            //    identity (with query/fragment stripped).
            let plain = format!("{scheme}://{host}{port}{path}{query}");
            let expected_plain = format!("{scheme}://{host}{port}{path}");
            assert_eq!(r(&plain), expected_plain, "round={i} plain={plain}");
            assert_eq!(strict(&plain), expected_plain, "round={i} plain={plain}");

            // 3) Invalid/rejected endpoints with raw unencoded `/`/`?`/`#` passwords:
            //    zero password residue across both http(s) and non-http(s) schemes.
            let (ru, rpw) =
                rejected_raw_creds[(splitmix64(&mut rng) as usize) % rejected_raw_creds.len()];
            let bad_scheme = if i % 2 == 0 {
                invalid_schemes[(splitmix64(&mut rng) as usize) % invalid_schemes.len()]
            } else {
                scheme
            };
            let bad_url = format!("{bad_scheme}://{ru}:{rpw}@{host}{port}{path}{query}");
            let out_bad = r(&bad_url);
            assert!(
                !out_bad.contains("RawSecret") && !out_bad.contains(rpw),
                "round={i} rejected URL leaked secret: {bad_url} -> {out_bad}"
            );
            assert!(
                out_bad.starts_with(&format!("{bad_scheme}://<redacted>")),
                "round={i} expected redacted prefix: {bad_url} -> {out_bad}"
            );

            // 4) Non-http(s)/s3 schemes fail closed to `<scheme>://<redacted>` in
            //    `redact_url` (never echoing untrusted authority/path bytes), while
            //    `redact_uri_strict` preserves authority-scoped redaction.
            let inv_scheme =
                invalid_schemes[(splitmix64(&mut rng) as usize) % invalid_schemes.len()];
            let ftp_url = format!("{inv_scheme}://{u}:{pw}@{host}{port}/bucket{query}");
            let expected_ftp = format!("{inv_scheme}://<redacted>@{host}{port}/bucket");
            assert_eq!(
                r(&ftp_url),
                format!("{inv_scheme}://<redacted>"),
                "round={i} ftp_url={ftp_url}"
            );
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
            let mpref =
                malformed_prefixes[(splitmix64(&mut rng) as usize) % malformed_prefixes.len()];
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
}
