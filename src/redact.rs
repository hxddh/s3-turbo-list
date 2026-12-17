//! Redaction and strict validation of URLs shown in results, logs and traces.
//!
//! Single source of truth (strict whitelist structural parsing + fail-closed):
//! - [`parse_validated_http_uri`] is the sole authoritative `http(s)://` URI
//!   parser shared by custom endpoint ingress (`BucketEndpoint::resolve_custom`,
//!   `resolve_request_url`, `needs_path_style`) and egress redaction. It rejects
//!   `http::Uri`'s lenient empty/non-numeric/zero/signed ports, invalid IPv6
//!   bracket contents, unsafe path characters, and credential-shift path/query
//!   segments (`@host:port`, `@ipv4`, `@[ipv6][:port]`) while preserving valid
//!   `@`-bearing gateway paths (e.g. `/tenant@org.example/s3`).
//! - [`redact_url`] reconstructs ONLY strictly validated `http(s)://` and `s3://`
//!   URIs from verified non-secret components (replacing any `userinfo@` with
//!   `<redacted>@` and stripping `?query`/`#fragment`). Any malformed or
//!   unsupported URI fails closed (`<scheme>://<redacted>` when a valid RFC 3986
//!   `scheme://` prefix is present, or `<redacted>` otherwise).
//! - [`redact_uri_strict`] delegates directly to [`redact_url`] so every egress
//!   path obeys the same fail-closed contract with zero dual-track drift.

use std::net::{Ipv4Addr, Ipv6Addr};

/// Strictly validated components of an `http://` or `https://` URI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValidatedHttpUri<'a> {
    /// Original scheme slice (`http` / `https`, case-preserved for display).
    pub scheme: &'a str,
    /// True when the scheme is `https` (ASCII case-insensitive).
    pub is_https: bool,
    /// True when the authority contained RFC 3986 `userinfo@`.
    pub has_userinfo: bool,
    /// Validated `host[:port]` (IPv6 bracketed, without `userinfo@`).
    pub hostport: &'a str,
    /// Validated unbracketed host (DNS label(s), IPv4, or valid IPv6).
    pub host: &'a str,
    /// True when `host` was a bracketed IPv6 literal (`[...]`).
    pub is_ipv6: bool,
    /// Validated explicit TCP port in `1..=65535`, if present.
    pub port: Option<u16>,
    /// Path portion before `?` or `#` (`""` or `"/..."`).
    pub path: &'a str,
    /// True when a `?query` or `#fragment` suffix was present.
    pub has_query_or_fragment: bool,
}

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

/// True iff `host` is a strictly valid unbracketed DNS hostname or IPv4 literal.
#[inline]
fn is_valid_unbracketed_host(host: &str) -> bool {
    !host.is_empty()
        && !host.starts_with('.')
        && !host.contains("..")
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_'))
}

/// Parse a strictly valid TCP port (`1..=65535`, ASCII digits only, no leading
/// `'0'`, no `'+'` sign, non-empty).
#[inline]
fn parse_strict_port(port: &str) -> Option<u16> {
    if port.is_empty() || port.starts_with('0') || !port.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let parsed = port.parse::<u16>().ok()?;
    (parsed != 0).then_some(parsed)
}

/// True iff `candidate` (the suffix after `@` in a path or leading query/frag
/// segment) looks like an authority shifted out of `userinfo@` by an unencoded
/// `/` / `?` / `#` inside a password:
/// - `<valid_unbracketed_host>:<strict_port>` (e.g. `127.0.0.1:9000`, `s3.example.com:9000`)
/// - `[<valid_ipv6>]` or `[<valid_ipv6>]:<strict_port>`
/// - bare `<ipv4>` (e.g. `127.0.0.1`)
///
/// Legitimate `@`-bearing paths like `/tenant@org.example/s3` or
/// `/users/alice@example.com/file.parquet` have no `:port` and are not IP
/// literals, so they return `false`.
fn looks_like_shifted_authority(candidate: &str) -> bool {
    if candidate.is_empty() {
        return false;
    }
    if let Some(after_open) = candidate.strip_prefix('[') {
        let Some(close) = after_open.find(']') else {
            return false;
        };
        let inner = &after_open[..close];
        if inner.parse::<Ipv6Addr>().is_err() {
            return false;
        }
        let tail = &after_open[close + 1..];
        return tail.is_empty() || tail.strip_prefix(':').and_then(parse_strict_port).is_some();
    }
    if let Some((host, port)) = candidate.split_once(':') {
        return is_valid_unbracketed_host(host) && parse_strict_port(port).is_some();
    }
    candidate.parse::<Ipv4Addr>().is_ok()
}

/// Detect credential-shift patterns inside a URI path (e.g.
/// `http://alice:80/SuperSecretPass99@127.0.0.1:9000`).
fn path_has_credential_shift(path: &str) -> bool {
    for seg in path.split('/') {
        if let Some((_, after_at)) = seg.rsplit_once('@')
            && looks_like_shifted_authority(after_at)
        {
            return true;
        }
    }
    false
}

/// Detect credential-shift patterns in the leading `?query` / `#fragment`
/// token (e.g. `http://alice:80?SuperSecretPass99@127.0.0.1:9000` or
/// `http://alice:80#SuperSecretPass99@127.0.0.1:9000`) while allowing benign
/// query values like `?cb=user@evil.com/path`.
fn query_or_fragment_has_credential_shift(qf: &str) -> bool {
    let body = qf.strip_prefix(['?', '#']).unwrap_or(qf);
    let leading = body.split(['&', '/', '#', '?']).next().unwrap_or("");
    leading
        .rsplit_once('@')
        .is_some_and(|(_, after_at)| looks_like_shifted_authority(after_at))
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

/// Validate an HTTP authority (`[userinfo@]host[:port]`) strictly.
///
/// `http::Uri` leniently accepts non-RFC authorities with empty, non-numeric,
/// signed, or overflowing ports (such as `alice:` or `alice:p` or `[::1]:bad`
/// or `[alice:p]:9000`), silently returning `port_u16() == None`. This parser
/// enforces RFC 3986 host + `1..=65535` port syntax strictly.
#[allow(clippy::type_complexity)]
fn parse_valid_http_authority(
    auth: &str,
) -> Result<(bool, &str, &str, bool, Option<u16>), &'static str> {
    let (has_userinfo, hostport) = match auth.rfind('@') {
        Some(at) => {
            let userinfo = &auth[..at];
            if userinfo.bytes().any(|b| b.is_ascii_control() || b == b'\\') {
                return Err("endpoint userinfo contains invalid characters");
            }
            (true, &auth[at + 1..])
        }
        None => (false, auth),
    };
    if hostport.is_empty() {
        return Err("endpoint URL is missing a host");
    }
    if let Some(after_open) = hostport.strip_prefix('[') {
        let close = after_open
            .find(']')
            .ok_or("endpoint IPv6 host is missing closing ']'")?;
        let host = &after_open[..close];
        if host.parse::<Ipv6Addr>().is_err() {
            return Err("endpoint bracketed host is not a valid IPv6 address");
        }
        let tail = &after_open[close + 1..];
        let port = if tail.is_empty() {
            None
        } else {
            let p = tail
                .strip_prefix(':')
                .ok_or("endpoint IPv6 host has unexpected trailing characters")?;
            Some(parse_strict_port(p).ok_or("endpoint URL has an invalid port")?)
        };
        Ok((has_userinfo, hostport, host, true, port))
    } else if let Some((host, p)) = hostport.split_once(':') {
        if !is_valid_unbracketed_host(host) {
            return Err("endpoint URL has an invalid host");
        }
        let port = parse_strict_port(p).ok_or("endpoint URL has an invalid port")?;
        Ok((has_userinfo, hostport, host, false, Some(port)))
    } else {
        if !is_valid_unbracketed_host(hostport) {
            return Err("endpoint URL has an invalid host");
        }
        Ok((has_userinfo, hostport, hostport, false, None))
    }
}

fn parse_validated_http_uri_inner(
    raw: &str,
    allow_redacted_userinfo: bool,
) -> Result<ValidatedHttpUri<'_>, &'static str> {
    let Some(pos) = raw.find("://") else {
        return Err("endpoint URL is missing a scheme");
    };
    let scheme = &raw[..pos];
    let is_https = if scheme.eq_ignore_ascii_case("https") {
        true
    } else if scheme.eq_ignore_ascii_case("http") {
        false
    } else {
        return Err("unsupported endpoint scheme (must be http or https)");
    };
    let rest = &raw[pos + 3..];
    let auth_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let auth = &rest[..auth_end];
    let suffix = &rest[auth_end..];
    let (path, qf) = match suffix.find(['?', '#']) {
        Some(idx) => (&suffix[..idx], Some(&suffix[idx..])),
        None => (suffix, None),
    };

    let (has_userinfo, hostport, host, is_ipv6, port) = parse_valid_http_authority(auth)?;
    if has_unsafe_path_chars(path) {
        return Err("endpoint path contains invalid characters");
    }
    if path_has_credential_shift(path) {
        return Err("endpoint path contains a credential-like @host:port segment");
    }
    if qf.is_some_and(query_or_fragment_has_credential_shift) {
        return Err("endpoint query/fragment contains a credential-like @host:port segment");
    }

    // Verify full agreement with `http::Uri` so hyper/S3Transport never sees a
    // different authority/path interpretation. When redacting an already-redacted
    // URI (`http://<redacted>@host/...`), substitute a valid RFC 3986 userinfo
    // placeholder so redaction stays strictly idempotent.
    let uri_ok = if allow_redacted_userinfo && auth.starts_with("<redacted>@") {
        let probe = format!("{scheme}://u@{}{suffix}", &auth["<redacted>@".len()..]);
        probe
            .parse::<http::Uri>()
            .is_ok_and(|u| u.authority().is_some_and(|a| !a.host().is_empty()))
    } else {
        raw.parse::<http::Uri>()
            .is_ok_and(|u| u.authority().is_some_and(|a| !a.host().is_empty()))
    };
    if !uri_ok {
        return Err("invalid HTTP URI syntax");
    }

    Ok(ValidatedHttpUri {
        scheme,
        is_https,
        has_userinfo,
        hostport,
        host,
        is_ipv6,
        port,
        path,
        has_query_or_fragment: qf.is_some(),
    })
}

/// Parse and strictly validate an `http://` or `https://` URI.
///
/// Shared single source of truth between custom endpoint ingress validation
/// (`BucketEndpoint::resolve_custom`, `resolve_request_url`, `needs_path_style`)
/// and fail-closed URI redaction (`redact_url`).
pub fn parse_validated_http_uri(raw: &str) -> Result<ValidatedHttpUri<'_>, &'static str> {
    parse_validated_http_uri_inner(raw, false)
}

/// Strictly fail-closed redaction unified with [`redact_url`].
///
/// Retained as a public alias for 3.x API compatibility; delegates directly to
/// [`redact_url`] so no egress path can bypass strict authority/port/path
/// validation.
#[inline]
pub fn redact_uri_strict(url: &str) -> String {
    redact_url(url)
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
///   [`parse_validated_http_uri`]) reconstruct strictly from validated
///   components, replacing any `userinfo@` with `<redacted>@` and dropping
///   `?query`/`#fragment` while preserving `@` in valid paths.
/// - Any unsupported scheme (`ftp://`, `sftp://`, ...), malformed port/host,
///   credential-shift path/query (`@host:port`, `@ipv4`, `@[ipv6][:port]`), or
///   syntactically invalid URI fails closed (`"{scheme}://<redacted>"` when a
///   valid RFC 3986 `scheme://` prefix exists, or `"<redacted>"` otherwise).
pub fn redact_url(url: &str) -> String {
    let trimmed = url.trim();
    let Some(pos) = trimmed.find("://") else {
        return redact_schemeless(trimmed);
    };
    let scheme = &trimmed[..pos];
    if !is_valid_rfc3986_scheme(scheme) {
        return redact_schemeless(trimmed);
    }

    if scheme.eq_ignore_ascii_case("s3") {
        let rest = &trimmed[pos + 3..];
        let auth_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let auth = &rest[..auth_end];
        let path_only = rest[auth_end..].split(['?', '#']).next().unwrap_or("");
        if !has_unsafe_path_chars(path_only) && is_valid_s3_bucket(auth) {
            return format!("{scheme}://{auth}{path_only}");
        }
        return format!("{scheme}://<redacted>");
    }

    if let Ok(parsed) = parse_validated_http_uri_inner(trimmed, true) {
        return if parsed.has_userinfo {
            format!(
                "{}://<redacted>@{}{}",
                parsed.scheme, parsed.hostport, parsed.path
            )
        } else {
            format!("{}://{}{}", parsed.scheme, parsed.hostport, parsed.path)
        };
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
            //    identity (with query/fragment stripped).
            let plain = format!("{scheme}://{host}{port}{path}{query}");
            let expected_plain = format!("{scheme}://{host}{port}{path}");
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
            // Use an explicit port when host is a bare DNS name so numeric-port
            // credential shifts remain syntactically distinguishable from valid
            // `@`-bearing gateway paths like `/tenant@org.example/s3`.
            let target_port = if port.is_empty()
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
            let inv_scheme =
                invalid_schemes[(splitmix64(&mut rng) as usize) % invalid_schemes.len()];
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
