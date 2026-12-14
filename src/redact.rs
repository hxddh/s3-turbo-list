//! Redaction of URLs shown in results, logs and traces.
//!
//! Single source of truth:
//! - [`redact_uri_strict`] implements exact RFC 3986 authority-scoped redaction
//!   for any `scheme://` (redacts `userinfo@` strictly within `rest[..auth_end]`
//!   before the first `/`, `?`, or `#`, and strips query/fragment).
//! - [`redact_url`] delegates every valid RFC 3986 `http(s)://` and `s3://` URI
//!   to [`redact_uri_strict`] (zero character-guessing heuristics, 100% aligned
//!   with `http::Uri`), and fails closed (`<scheme>://<redacted>`) when a
//!   rejected/invalid endpoint (unsupported scheme like `ftp://` or failed
//!   `http::Uri` parse like unencoded `/` or `?` in a password) contains `@`
//!   after the authority delimiter.

/// Strictly RFC 3986 authority-scoped redaction matching `http::Uri`:
/// replaces `userinfo@` only within the authority (before the first `/`, `?`, `#`)
/// and drops any query/fragment. Works for any `scheme://`, preserving valid
/// endpoints with `@` in their base path (e.g. `http://gw:9000/tenant@org.example/s3`)
/// without ever colliding with a different host (`http://org.example/s3`).
pub fn redact_uri_strict(url: &str) -> String {
    let trimmed = url.trim();
    let Some(scheme_end) = trimmed.find("://").map(|i| i + 3) else {
        return trimmed
            .split(['?', '#'])
            .next()
            .unwrap_or(trimmed)
            .to_string();
    };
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

/// True iff `auth` (the slice between `://` and the first `/`, `?`, `#`) has a
/// valid RFC 3986 `host[:port]` after any optional `userinfo@`.
///
/// `http::Uri` leniently accepts some non-RFC authorities containing `:` in an
/// unbracketed host (such as `alice:p` from `http://alice:p/w@host:9000` or
/// `alice:` from `http://alice:/secret@host:9000`), which would otherwise slip
/// past `http::Uri::parse` and leak unencoded credentials containing `/`/`?`/`#`.
fn is_valid_http_authority(auth: &str) -> bool {
    let hostport = match auth.rfind('@') {
        Some(at) => &auth[at + 1..],
        None => auth,
    };
    if hostport.is_empty() {
        return false;
    }
    let (host, port) = if let Some(after_open) = hostport.strip_prefix('[') {
        let Some(close) = after_open.find(']') else {
            return false;
        };
        let host = &after_open[..close];
        if host.is_empty() {
            return false;
        }
        let tail = &after_open[close + 1..];
        if tail.is_empty() {
            (host, None)
        } else if let Some(p) = tail.strip_prefix(':') {
            (host, Some(p))
        } else {
            return false;
        }
    } else if let Some((h, p)) = hostport.split_once(':') {
        (h, Some(p))
    } else {
        (hostport, None)
    };
    if host.is_empty() || host.contains(['[', ']', ' ', '\t', '\r', '\n']) {
        return false;
    }
    if let Some(p) = port
        && (p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()) || p.parse::<u16>().is_err())
    {
        return false;
    }
    true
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

/// Redact an untrusted endpoint or URL for error messages and diagnostics.
///
/// - Valid RFC 3986 `http(s)://` URIs (accepted by `http::Uri` with a valid
///   `host[:port]` authority) and `s3://` URLs with a valid bucket authority
///   delegate directly to [`redact_uri_strict`] so hostnames and paths
///   containing `@` are never corrupted.
/// - Rejected/invalid endpoints (unsupported schemes such as `ftp://`,
///   credential-bearing `s3://user:pass@host`, or unparseable `http::Uri` /
///   invalid-port authorities such as unencoded `/`, `?`, or `#` inside a
///   password) still redact authority credentials via [`redact_uri_strict`],
///   and fail closed to `<scheme>://<redacted>` if `@` appears past the
///   authority delimiter so raw password fragments can never leak into error
///   output.
pub fn redact_url(url: &str) -> String {
    let trimmed = url.trim();
    let Some(scheme_end) = trimmed.find("://").map(|i| i + 3) else {
        return redact_uri_strict(trimmed);
    };
    let scheme = &trimmed[..scheme_end - 3];
    let rest = &trimmed[scheme_end..];
    let auth_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    if scheme.eq_ignore_ascii_case("s3") && is_valid_s3_bucket(&rest[..auth_end]) {
        return redact_uri_strict(trimmed);
    }
    let http_like = scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https");
    if http_like
        && is_valid_http_authority(&rest[..auth_end])
        && trimmed
            .parse::<http::Uri>()
            .is_ok_and(|u| u.authority().is_some_and(|a| !a.host().is_empty()))
    {
        return redact_uri_strict(trimmed);
    }
    if rest[auth_end..].contains('@') {
        return format!("{}<redacted>", &trimmed[..scheme_end]);
    }
    redact_uri_strict(trimmed)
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
        // (a) Non-http(s) invalid endpoints with raw `/` or `?` in password fail closed.
        let ftp_raw = r("ftp://admin:Super/SecretPass@s3.example.com:9000");
        assert!(!ftp_raw.contains("SecretPass") && !ftp_raw.contains("Super"));
        assert_eq!(ftp_raw, "ftp://<redacted>");
        assert_eq!(r("ftp://user:hunter2@host"), "ftp://<redacted>@host");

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

        // Authority-only invalid port still redacts userinfo and keeps non-secret suffix.
        assert_eq!(
            r("https://alice:supersecret@:badport/path?token=leaked"),
            "https://<redacted>@:badport/path"
        );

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

            // 4) Non-http(s) scheme with RFC 3986 authority credentials:
            //    `redact_uri_strict` always preserves host/port/path; `redact_url`
            //    preserves host/port/path when no `@` appears past the authority
            //    and fails closed to `<scheme>://<redacted>` if `@` appears in
            //    the post-authority suffix (e.g. `#frag@mentSECRET`).
            let inv_scheme =
                invalid_schemes[(splitmix64(&mut rng) as usize) % invalid_schemes.len()];
            let ftp_url = format!("{inv_scheme}://{u}:{pw}@{host}{port}/bucket{query}");
            let expected_ftp = format!("{inv_scheme}://<redacted>@{host}{port}/bucket");
            let expected_r = if query.contains('@') {
                format!("{inv_scheme}://<redacted>")
            } else {
                expected_ftp.clone()
            };
            assert_eq!(r(&ftp_url), expected_r, "round={i} ftp_url={ftp_url}");
            assert_eq!(
                strict(&ftp_url),
                expected_ftp,
                "round={i} ftp_url={ftp_url}"
            );

            // 5) `s3://` scheme property matrix: valid bucket names preserve `@`-bearing
            //    object paths while stripping presigned query tokens; credential-bearing
            //    `s3://` URLs never leak passwords or tokens (failing closed on raw `/`/`?`/`#`).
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
            for secret in [pw, "STSTOKEN88", "SIGHEX77"] {
                assert!(
                    !out_s3_auth.contains(secret),
                    "round={i} bad_s3_auth leaked '{secret}': {out_s3_auth}"
                );
            }
            assert!(
                out_s3_auth.starts_with(&format!("{s3_scheme}://<redacted>")),
                "round={i} bad_s3_auth={bad_s3_auth} -> {out_s3_auth}"
            );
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
