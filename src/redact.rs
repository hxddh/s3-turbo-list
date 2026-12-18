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

/// Detect credential-shift patterns across all `?query` / `#fragment` segments
/// (e.g. `http://alice:80?SuperSecretPass99@127.0.0.1:9000`,
/// `http://alice:80/SuperSecretPass1?part2/part3@127.0.0.1:9000`, or
/// `http://alice:80#p1&p2@127.0.0.1:9000`) while allowing benign query values
/// like `?cb=user@example.com/path`.
fn query_or_fragment_has_credential_shift(qf: &str) -> bool {
    let body = qf.strip_prefix(['?', '#']).unwrap_or(qf);
    body.split(['&', '/', '#', '?']).any(|seg| {
        seg.rsplit_once('@').is_some_and(|(before_at, after_at)| {
            looks_like_shifted_authority(after_at)
                || (!before_at.contains('=')
                    && after_at.contains('.')
                    && is_valid_unbracketed_host(after_at))
        })
    })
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
#[path = "redact_tests.rs"]
mod tests;
