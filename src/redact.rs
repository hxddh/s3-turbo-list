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
    let Ok((host, port, bracketed)) = crate::utils::split_bracketed_host_port(candidate) else {
        return false;
    };
    if bracketed {
        return host.parse::<Ipv6Addr>().is_ok()
            && port.is_none_or(|p| parse_strict_port(p).is_some());
    }
    if let Some(p) = port {
        return is_valid_unbracketed_host(host) && parse_strict_port(p).is_some();
    }
    host.parse::<Ipv4Addr>().is_ok()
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

/// True for bare portless hosts that should still fail closed when seen after
/// `@` in a query/fragment credential-shift position: dotted DNS names
/// (`s3.amazonaws.com`, `s3.example.com`) and `localhost`.
#[inline]
fn is_portless_shifted_host(candidate: &str) -> bool {
    candidate.eq_ignore_ascii_case("localhost")
        || (candidate.contains('.') && is_valid_unbracketed_host(candidate))
}

/// Detect credential-shift patterns across `?query` and `#fragment` segments,
/// including portless targets (`@s3.amazonaws.com`, `@localhost`) and Base64
/// `=`/`==` padding (`?part2/tok==@s3.amazonaws.com`, `#tok==@s3.amazonaws.com`).
///
/// - `#fragment` never exempts `=`: any `@<shifted-authority-or-portless-host>`
///   fails closed.
/// - `?query` rejects `@<shifted-authority>`, any `@<portless-host>` appearing
///   after `/` inside a query parameter, after Base64 trailing `=`, without a
///   `key=val` prefix, or whenever `strict_port_path` is true (authority had an
///   explicit `:port` on a non-IPv6 host without `userinfo@` AND a non-empty
///   path, which is syntactically ambiguous with `user:<port>/Secret?...=...@host`).
fn query_or_fragment_has_credential_shift(qf: &str, strict_port_path: bool) -> bool {
    let (query, fragment) = if let Some(after_q) = qf.strip_prefix('?') {
        match after_q.split_once('#') {
            Some((q, f)) => (Some(q), Some(f)),
            None => (Some(after_q), None),
        }
    } else if let Some(after_h) = qf.strip_prefix('#') {
        (None, Some(after_h))
    } else {
        (Some(qf), None)
    };

    if let Some(frag) = fragment {
        let hit = frag.split(['&', '/', '#', '?']).any(|seg| {
            seg.rsplit_once('@').is_some_and(|(_, after_at)| {
                looks_like_shifted_authority(after_at) || is_portless_shifted_host(after_at)
            })
        });
        if hit {
            return true;
        }
    }

    if let Some(q) = query {
        for param in q.split(['&', '?']) {
            for (sub_idx, seg) in param.split('/').enumerate() {
                let Some((before_at, after_at)) = seg.rsplit_once('@') else {
                    continue;
                };
                if looks_like_shifted_authority(after_at) {
                    return true;
                }
                if is_portless_shifted_host(after_at) {
                    if strict_port_path || sub_idx > 0 || before_at.ends_with('=') {
                        return true;
                    }
                    // Allow benign top-level `key=user@domain` query parameter only
                    // when `key` and `user` are both non-empty and not Base64-padded.
                    let benign_kv = before_at
                        .split_once('=')
                        .is_some_and(|(k, v)| !k.is_empty() && !v.is_empty());
                    if !benign_kv {
                        return true;
                    }
                }
            }
        }
    }

    false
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
    let (host, raw_port, is_ipv6) = crate::utils::split_bracketed_host_port(hostport)?;
    if is_ipv6 {
        if host.parse::<Ipv6Addr>().is_err() {
            return Err("endpoint bracketed host is not a valid IPv6 address");
        }
    } else if !is_valid_unbracketed_host(host) {
        return Err("endpoint URL has an invalid host");
    }
    let port = match raw_port {
        Some(p) => Some(parse_strict_port(p).ok_or("endpoint URL has an invalid port")?),
        None => None,
    };
    Ok((has_userinfo, hostport, host, is_ipv6, port))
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
    let is_ip_literal = is_ipv6 || host.parse::<Ipv4Addr>().is_ok();
    let strict_port_path = !is_ip_literal && port.is_some() && !path.is_empty();
    if !has_userinfo
        && qf.is_some_and(|s| query_or_fragment_has_credential_shift(s, strict_port_path))
    {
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

/// Redact credentials, session tokens, signatures, sensitive XML/JSON/KV
/// fields, reflected auth headers, embedded URL userinfo, and AWS access key
/// IDs from arbitrary diagnostic or service error text without truncating.
pub(crate) fn redact_sensitive_text(raw: &str) -> String {
    if raw.is_empty() {
        return String::new();
    }
    let s = redact_xml_sensitive_tags(raw);
    let s = redact_json_secret_fields(&s);
    let s = redact_header_lines(&s);
    let s = redact_embedded_urls(&s);
    let s = redact_sensitive_kv(&s);
    redact_aws_key_ids(&s)
}

/// Sanitize a diagnostic HTTP error body before persisting to `--trace` or logs,
/// redacting reflected authorization/session headers, sensitive XML elements,
/// query tokens, embedded URLs, and AWS access key IDs, then truncating cleanly
/// to at most `max_bytes` on a UTF-8 character boundary.
pub(crate) fn redact_error_body(raw: &str, max_bytes: usize) -> String {
    if raw.is_empty() || max_bytes == 0 {
        return String::new();
    }
    let mut s = redact_sensitive_text(raw);
    if s.len() > max_bytes {
        let mut end = max_bytes;
        while end > 0 && !s.is_char_boundary(end) {
            end -= 1;
        }
        s.truncate(end);
    }
    s
}

fn find_ascii_ci(haystack: &str, needle_lower: &str, from: usize) -> Option<usize> {
    let hb = haystack.as_bytes();
    let nb = needle_lower.as_bytes();
    if nb.is_empty() || from + nb.len() > hb.len() {
        return None;
    }
    let first = nb[0];
    let mut i = from;
    while i + nb.len() <= hb.len() {
        if hb[i].to_ascii_lowercase() == first
            && hb[i..i + nb.len()]
                .iter()
                .zip(nb)
                .all(|(a, b)| a.to_ascii_lowercase() == *b)
        {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn find_xml_close_tag(haystack: &str, close_prefix_lower: &str, from: usize) -> Option<usize> {
    let bytes = haystack.as_bytes();
    let mut search = from;
    while let Some(pos) = find_ascii_ci(haystack, close_prefix_lower, search) {
        let after = pos + close_prefix_lower.len();
        if after < bytes.len() && (bytes[after] == b'>' || bytes[after].is_ascii_whitespace()) {
            return Some(pos);
        }
        search = after;
    }
    None
}

/// Normalize a raw key/header/tag name (ASCII-lowercase, strip `_`/`-`, and
/// optionally decode JSON `\u00XX` escapes at `key_slashes` backslash depth)
/// into `buf`, returning the normalized slice (`None` if too long or non-ASCII).
fn normalize_key_stem<'a>(
    raw: &[u8],
    decode_json_u00: bool,
    key_slashes: usize,
    buf: &'a mut [u8; 40],
) -> Option<&'a [u8]> {
    let mut len = 0usize;
    let mut i = 0usize;
    let u_slashes = key_slashes + 1;
    while i < raw.len() {
        let b = if decode_json_u00
            && i + u_slashes + 5 <= raw.len()
            && raw[i..i + u_slashes].iter().all(|&c| c == b'\\')
            && matches!(raw[i + u_slashes], b'u' | b'U')
            && raw[i + u_slashes + 1] == b'0'
            && raw[i + u_slashes + 2] == b'0'
            && let (Some(hi), Some(lo)) = (
                crate::utils::hex_nibble(raw[i + u_slashes + 3]),
                crate::utils::hex_nibble(raw[i + u_slashes + 4]),
            ) {
            i += u_slashes + 5;
            (hi << 4) | lo
        } else {
            let b = raw[i];
            i += 1;
            b
        };
        if b == b'_' || b == b'-' {
            continue;
        }
        if !b.is_ascii_alphanumeric() || len >= buf.len() {
            return None;
        }
        buf[len] = b.to_ascii_lowercase();
        len += 1;
    }
    (len > 0).then_some(&buf[..len])
}

#[derive(Clone, Copy)]
enum StemScope {
    Common,
    Header,
    Xml,
}

fn is_sensitive_stem(raw: &[u8], scope: StemScope, decode_json_u00: bool, slashes: usize) -> bool {
    let mut buf = [0u8; 40];
    let Some(norm) = normalize_key_stem(raw, decode_json_u00, slashes, &mut buf) else {
        return false;
    };
    let stem = norm
        .strip_prefix(b"xamz")
        .or_else(|| norm.strip_prefix(b"aws"))
        .unwrap_or(norm);
    matches!(
        stem,
        b"password"
            | b"secret"
            | b"token"
            | b"clientsecret"
            | b"refreshtoken"
            | b"accesstoken"
            | b"idtoken"
            | b"apikey"
            | b"privatekey"
            | b"secretaccesskey"
            | b"accesskeyid"
            | b"sessiontoken"
            | b"securitytoken"
            | b"s3sessiontoken"
            | b"ssobearertoken"
            | b"authorization"
            | b"proxyauthorization"
            | b"signature"
            | b"credential"
    ) || matches!(
        (scope, norm),
        (StemScope::Header, b"cookie" | b"setcookie")
            | (StemScope::Xml, b"signatureprovided" | b"stringtosign")
    )
}

#[inline]
fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'-'
}

struct RedactBuf<'a> {
    input: &'a str,
    out: String,
    pos: usize,
}

impl<'a> RedactBuf<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            input,
            out: String::new(),
            pos: 0,
        }
    }

    fn push_span(&mut self, start: usize, end: usize, repl: &str) {
        if self.out.is_empty() {
            self.out.reserve(self.input.len());
        }
        self.out.push_str(&self.input[self.pos..start]);
        self.out.push_str(repl);
        self.pos = end;
    }

    fn finish(mut self) -> String {
        if self.out.is_empty() {
            return self.input.to_string();
        }
        self.out.push_str(&self.input[self.pos..]);
        self.out
    }
}

fn redact_xml_sensitive_tags(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut buf = RedactBuf::new(input);
    let mut i = 0;
    while let Some(rel) = input[i..].find('<') {
        let name_start = i + rel + 1;
        if name_start >= bytes.len() || bytes[name_start] == b'/' {
            i = name_start;
            continue;
        }
        let mut name_end = name_start;
        while name_end < bytes.len() && is_ident_byte(bytes[name_end]) {
            name_end += 1;
        }
        if name_end > name_start
            && name_end < bytes.len()
            && (bytes[name_end] == b'>' || bytes[name_end].is_ascii_whitespace())
            && is_sensitive_stem(&bytes[name_start..name_end], StemScope::Xml, false, 0)
            && let Some(gt_rel) = input[name_end..].find('>')
        {
            let gt = name_end + gt_rel;
            if gt > name_end && bytes[gt - 1] == b'/' {
                i = gt + 1;
                continue;
            }
            let val_start = gt + 1;
            let close_prefix = format!("</{}", input[name_start..name_end].to_ascii_lowercase());
            let val_end =
                find_xml_close_tag(input, &close_prefix, val_start).unwrap_or(bytes.len());
            buf.push_span(val_start, val_end, "<redacted>");
            i = val_end;
        } else {
            i = name_end.max(name_start);
        }
    }
    buf.finish()
}

fn redact_header_lines(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut buf = RedactBuf::new(input);
    let mut i = 0;
    while let Some(rel) = input[i..].find(':') {
        let colon = i + rel;
        let mut start = colon;
        while start > buf.pos && is_ident_byte(bytes[start - 1]) {
            start -= 1;
        }
        let prev_ok = start == 0
            || matches!(
                bytes[start - 1],
                b'\n' | b'\r' | b' ' | b'\t' | b'>' | b'"' | b'\'' | b'{' | b','
            );
        if start < colon
            && prev_ok
            && is_sensitive_stem(&bytes[start..colon], StemScope::Header, false, 0)
        {
            let mut val_start = colon + 1;
            if val_start < bytes.len() && bytes[val_start] == b' ' {
                val_start += 1;
            }
            let mut end = val_start;
            while end < bytes.len() && !matches!(bytes[end], b'\r' | b'\n' | b'<') {
                end += 1;
            }
            if !input[val_start..].starts_with("<redacted>") {
                buf.push_span(val_start, end, "<redacted>");
            }
            i = end;
        } else {
            i = colon + 1;
        }
    }
    buf.finish()
}

fn redact_embedded_urls(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut pos = 0;
    while pos < input.len() {
        let next = ["https://", "http://", "s3://"]
            .into_iter()
            .filter_map(|scheme| find_ascii_ci(input, scheme, pos))
            .min();
        let Some(start) = next else {
            out.push_str(&input[pos..]);
            return out;
        };
        out.push_str(&input[pos..start]);
        let bytes = input.as_bytes();
        let mut end = start;
        while end < bytes.len()
            && !bytes[end].is_ascii_whitespace()
            && !matches!(
                bytes[end],
                b'"' | b'\'' | b'<' | b'>' | b')' | b']' | b'}' | b',' | b';'
            )
        {
            end += 1;
        }
        let token = &input[start..end];
        if token.contains('@') || token.contains('?') || token.contains('#') {
            out.push_str(&redact_url(token));
        } else {
            out.push_str(token);
        }
        pos = end;
    }
    out
}

fn redact_sensitive_kv(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut buf = RedactBuf::new(input);
    let mut i = 0;
    while let Some(rel) = input[i..].find('=') {
        let eq = i + rel;
        let mut start = eq;
        while start > buf.pos && is_ident_byte(bytes[start - 1]) {
            start -= 1;
        }
        let val_start = eq + 1;
        if start < eq
            && (start == 0 || !is_ident_byte(bytes[start - 1]))
            && is_sensitive_stem(&bytes[start..eq], StemScope::Common, false, 0)
            && !input[val_start..].starts_with("<redacted>")
        {
            let mut end = val_start;
            while end < bytes.len()
                && !bytes[end].is_ascii_whitespace()
                && !matches!(
                    bytes[end],
                    b'&' | b'<' | b'>' | b'"' | b'\'' | b',' | b';' | b')' | b']' | b'}'
                )
            {
                end += 1;
            }
            if end > val_start {
                buf.push_span(val_start, end, "<redacted>");
            }
            i = end;
        } else {
            i = val_start;
        }
    }
    buf.finish()
}

/// Count consecutive backslashes immediately preceding `quote_idx`.
#[inline]
fn preceding_slashes(bytes: &[u8], limit: usize, quote_idx: usize) -> usize {
    let mut s = 0;
    while quote_idx > limit + s && bytes[quote_idx - 1 - s] == b'\\' {
        s += 1;
    }
    s
}

/// Match `slashes` consecutive backslashes followed by `"` at `bytes[idx..]`,
/// returning the byte index immediately after the quote.
#[inline]
fn match_escaped_quote(bytes: &[u8], idx: usize, slashes: usize) -> Option<usize> {
    let end = idx.checked_add(slashes)?.checked_add(1)?;
    (end <= bytes.len()
        && bytes[idx..idx + slashes].iter().all(|&b| b == b'\\')
        && bytes[idx + slashes] == b'"')
        .then_some(end)
}

/// Scan a JSON string body starting at `val_start` (immediately after its opening
/// quote at `key_slashes` escape depth), returning `(inner_end, after_close_quote)`.
fn scan_json_string_end(bytes: &[u8], val_start: usize, key_slashes: usize) -> (usize, usize) {
    let mut j = val_start;
    if key_slashes == 0 {
        let mut escaped = false;
        while j < bytes.len() {
            if escaped {
                escaped = false;
            } else if bytes[j] == b'\\' {
                escaped = true;
            } else if bytes[j] == b'"' {
                return (j, j + 1);
            }
            j += 1;
        }
        return (bytes.len(), bytes.len());
    }
    while j < bytes.len() {
        if bytes[j] == b'"' {
            let slashes = preceding_slashes(bytes, val_start, j);
            if slashes <= key_slashes {
                let inner_end = j - slashes;
                return (
                    inner_end,
                    if slashes == key_slashes {
                        j + 1
                    } else {
                        inner_end
                    },
                );
            }
        }
        j += 1;
    }
    (bytes.len(), bytes.len())
}

/// Scan a balanced JSON array (`[...]`) or object (`{...}`) starting at `start`,
/// respecting nested brackets/braces and quoted strings at `key_slashes` escape depth.
fn scan_json_container_end(bytes: &[u8], start: usize, key_slashes: usize) -> usize {
    let mut depth = 0usize;
    let mut i = start;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => {
                let slashes = preceding_slashes(bytes, start, i);
                if key_slashes == 0 {
                    if slashes.is_multiple_of(2) {
                        i = scan_json_string_end(bytes, i + 1, 0).1;
                        continue;
                    }
                } else if slashes < key_slashes {
                    return i - slashes;
                } else if slashes == key_slashes {
                    i = scan_json_string_end(bytes, i + 1, key_slashes).1;
                    continue;
                }
            }
            b'[' | b'{' => depth += 1,
            b']' | b'}' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return i + 1;
                }
            }
            _ => {}
        }
        i += 1;
    }
    bytes.len()
}

fn redact_json_secret_fields(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut buf = RedactBuf::new(input);
    let mut i = 0;
    while let Some(rel) = input[i..].find('"') {
        let open_q = i + rel;
        let key_slashes = preceding_slashes(bytes, buf.pos, open_q);
        if key_slashes > 0 && key_slashes.is_multiple_of(2) {
            i = open_q + 1;
            continue;
        }
        let key_start = open_q + 1;
        let (key_end, after_key_q) = scan_json_string_end(bytes, key_start, key_slashes);
        if after_key_q <= key_end || key_end == key_start {
            i = open_q + 1;
            continue;
        }
        let mut cur = after_key_q;
        while cur < bytes.len() && bytes[cur].is_ascii_whitespace() {
            cur += 1;
        }
        if cur >= bytes.len() || bytes[cur] != b':' {
            i = open_q + 1;
            continue;
        }
        if !is_sensitive_stem(
            &bytes[key_start..key_end],
            StemScope::Common,
            true,
            key_slashes,
        ) {
            i = after_key_q;
            continue;
        }
        cur += 1;
        while cur < bytes.len() && bytes[cur].is_ascii_whitespace() {
            cur += 1;
        }
        if let Some(val_start) = match_escaped_quote(bytes, cur, key_slashes) {
            let (val_end, after_val) = scan_json_string_end(bytes, val_start, key_slashes);
            buf.push_span(val_start, val_end, "<redacted>");
            i = after_val;
        } else if cur < bytes.len() && matches!(bytes[cur], b'[' | b'{') {
            let val_end = scan_json_container_end(bytes, cur, key_slashes);
            let bs = "\\".repeat(key_slashes);
            buf.push_span(cur, val_end, &format!("{bs}\"<redacted>{bs}\""));
            i = val_end;
        } else {
            i = cur;
        }
    }
    buf.finish()
}

fn redact_aws_key_ids(input: &str) -> String {
    const PREFIXES: &[[u8; 4]] = &[*b"AKIA", *b"ASIA", *b"AIDA", *b"AROA", *b"ABIA", *b"ACCA"];
    let bytes = input.as_bytes();
    if bytes.len() < 20 {
        return input.to_string();
    }
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < bytes.len() {
        if i + 20 <= bytes.len()
            && PREFIXES.iter().any(|p| &bytes[i..i + 4] == p)
            && bytes[i + 4..i + 20]
                .iter()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric())
            && (i + 20 == bytes.len() || !bytes[i + 20].is_ascii_alphanumeric())
        {
            out.push_str("<redacted>");
            i += 20;
        } else {
            let ch = input[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out
}

#[cfg(test)]
#[path = "redact_tests.rs"]
mod tests;
