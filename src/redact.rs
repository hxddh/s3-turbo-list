//! Redaction of URLs shown in results, logs and traces.

/// Strictly RFC 3986 authority-scoped redaction matching `http::Uri`:
/// replaces `userinfo@` only within the authority (before the first `/`, `?`, `#`)
/// and drops any query/fragment. Used for checkpoint/resume endpoint identity so
/// valid endpoints with `@` in their base path (e.g. `http://gw:9000/tenant@org.example/s3`)
/// never collide with a different host (`http://org.example/s3`).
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

/// `url` without credentials: userinfo (`user:pass@`) is replaced by
/// `<redacted>`, and a query string or fragment (a presigned URL's
/// `X-Amz-Security-Token`, ...) is dropped.
pub fn redact_url(url: &str) -> String {
    let url = url.trim();
    let Some(scheme_end) = url.find("://").map(|i| i + 3) else {
        return url.split(['?', '#']).next().unwrap_or(url).to_string();
    };
    let rest = &url[scheme_end..];
    let first_slash = rest.find('/').unwrap_or(rest.len());
    let auth_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());

    // Standard RFC 3986 userinfo (`user:pass@host`) before any `/`, `?`, `#`.
    if let Some(at) = rest[..auth_end].rfind('@') {
        let after_at = &rest[at + 1..];
        let clean = after_at.split(['?', '#']).next().unwrap_or(after_at);
        return format!("{}<redacted>@{}", &url[..scheme_end], clean);
    }

    // Raw, unencoded passwords or token-only userinfo containing `/`, `?`, or `#`:
    //   - `http://alice:p/w@host:9000/x` or `https://alice:1234/secret@s3.amazonaws.com/b`
    //   - `https://tok/secret@s3.example.com/b`
    //   - `http://alice:pw?a=b/c@host:9000/x` or `http://alice:123?a=b@host:9000/x`
    // while preserving legitimate URLs whose path/query contains `@`, such as
    // `s3://bucket/users/alice@example.com`, `https://h.example/a@b`,
    // `http://host:9000/users/alice@example.com`, `http://host:9000?email=a@b.com`,
    // and `http://host:9000?cb=user@evil.com/path`.
    let scheme = &url[..scheme_end - 3];
    let http_like = scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https");
    let qf_end = rest.find(['?', '#']).unwrap_or(rest.len());
    let pre = &rest[..auth_end];
    if http_like && !pre.starts_with('[') {
        let has_port = |clean: &str| {
            clean
                .split('/')
                .next()
                .and_then(|h| h.rsplit_once(':'))
                .is_some_and(|(_, p)| !p.is_empty() && p.parse::<u16>().is_ok())
        };
        let looks_like_host_after_at = |clean: &str, before_at: &str| {
            let host = clean.split('/').next().unwrap_or("");
            if host.is_empty() {
                return false;
            }
            if has_port(clean) || host.starts_with('[') {
                return true;
            }
            host.contains('.')
                && !pre.contains('.')
                && !pre.eq_ignore_ascii_case("localhost")
                && (clean.contains('/') || before_at.matches('/').count() <= 1)
        };

        let colon_info = pre.find(':').map(|colon| {
            let after_colon = &pre[colon + 1..];
            !after_colon.is_empty() && after_colon.parse::<u16>().is_ok()
        });

        // Candidate `@` positions past `auth_end`: evaluate from right to left,
        // preferring an `@` that introduces a clean host/authority (not inside a
        // later query/fragment or path after an earlier real `@host/`).
        let mut search_end = rest.len();
        while let Some(at) = rest[..search_end].rfind('@') {
            if at <= auth_end {
                break;
            }
            let after_at = &rest[at + 1..];
            // If an earlier `@` already introduced a real host followed by `/` or
            // `?`/`#` (e.g. `http://alice:p/w@host:9000/users/bob@example.com` or
            // `http://alice:p?w@host:9000/x?email=bob@example.com`), skip `@`s in
            // the trailing path/query/fragment so the real host is preserved.
            let earlier_at_in_rest = rest[auth_end..at].rfind('@').map(|rel| auth_end + rel);
            if let Some(prev_at) = earlier_at_in_rest {
                let between = &rest[prev_at + 1..at];
                let in_query_or_frag = between
                    .find(['?', '#'])
                    .is_some_and(|qf| !between[..qf].is_empty());
                let after_real_host_path = between.find('/').is_some_and(|sl| {
                    let host = &between[..sl];
                    !host.is_empty()
                        && (has_port(host) || host.starts_with('[') || host.contains('.'))
                });
                if in_query_or_frag || after_real_host_path {
                    search_end = at;
                    continue;
                }
            }
            let clean = after_at.split(['?', '#']).next().unwrap_or(after_at);
            let before_at = &rest[auth_end..at];
            if let Some(valid_port) = colon_info {
                if first_slash < qf_end && at < qf_end {
                    let host_after = clean.split('/').next().unwrap_or("");
                    let dotted_host_with_path = host_after.contains('.')
                        && clean.contains('/')
                        && !before_at.contains('=')
                        && before_at.matches('/').count() <= 1;
                    if !valid_port
                        || looks_like_host_after_at(clean, before_at)
                        || dotted_host_with_path
                    {
                        return format!("{}<redacted>@{}", &url[..scheme_end], clean);
                    }
                } else {
                    let has_query_eq = before_at.contains('=');
                    if !valid_port || !has_query_eq || has_port(clean) {
                        return format!("{}<redacted>@{}", &url[..scheme_end], clean);
                    }
                }
            } else if first_slash < qf_end && looks_like_host_after_at(clean, before_at) {
                // Token-only userinfo containing `/` (and optionally `?`/`#`, e.g.
                // `https://tok/secret@s3.example.com/b` or
                // `https://tok/secret?a=b@s3.example.com/b`).
                return format!("{}<redacted>@{}", &url[..scheme_end], clean);
            }
            search_end = at;
        }
    }

    let base = url.split(['?', '#']).next().unwrap_or(url);
    base.to_string()
}

#[cfg(test)]
mod tests {
    use super::redact_url as r;

    #[test]
    fn hides_userinfo_and_query() {
        assert_eq!(r("http://u:pw@h:9000/x"), "http://<redacted>@h:9000/x");
        assert_eq!(r("https://h.example/a@b"), "https://h.example/a@b");
        assert_eq!(r("https://h.example"), "https://h.example");
        assert_eq!(r("https://h/x?X-Amz-Security-Token=tok#f"), "https://h/x");
        assert_eq!(r("http://u@h?t=1"), "http://<redacted>@h");
        assert_eq!(r("not a url"), "not a url");
    }

    #[test]
    fn hides_raw_passwords_containing_query_or_fragment_chars() {
        assert_eq!(
            r("http://alice:p?w@host:9000/x?tok=1"),
            "http://<redacted>@host:9000/x"
        );
        assert_eq!(
            r("http://alice:p#w@host:9000/x"),
            "http://<redacted>@host:9000/x"
        );
        assert_eq!(
            r("http://alice:123?w@host:9000/x"),
            "http://<redacted>@host:9000/x"
        );
        assert_eq!(
            r("http://alice:123?a=b@host:9000/x"),
            "http://<redacted>@host:9000/x"
        );
        assert_eq!(
            r("http://alice:123?a=b@host:9000"),
            "http://<redacted>@host:9000"
        );
        assert_eq!(
            r("http://alice:p/w@host:9000/x"),
            "http://<redacted>@host:9000/x"
        );
        assert_eq!(
            r("http://alice:123/secret@host:9000/x"),
            "http://<redacted>@host:9000/x"
        );
        assert_eq!(
            r("http://alice:pw?a=b/c@host:9000/x"),
            "http://<redacted>@host:9000/x"
        );
        // Raw password containing `/` BEFORE `?` or `#`: must never leak `alice:p/w`.
        assert_eq!(
            r("http://alice:p/w?secret@host:9000/x"),
            "http://<redacted>@host:9000/x"
        );
        assert_eq!(
            r("http://alice:p/w#secret@host:9000/x"),
            "http://<redacted>@host:9000/x"
        );
        // Raw password with `?` plus a query string containing `@`: must preserve real host.
        assert_eq!(
            r("http://alice:p?w@host:9000/x?email=bob@example.com"),
            "http://<redacted>@host:9000/x"
        );
        // Raw password with `/` plus a path containing `@`: must preserve real host and path.
        assert_eq!(
            r("http://alice:p/w@host:9000/users/bob@example.com"),
            "http://<redacted>@host:9000/users/bob@example.com"
        );
        // Dotted username with numeric password prefix before `/`.
        assert_eq!(
            r("https://alice.smith:9000/secret@s3.example.com/b"),
            "https://<redacted>@s3.example.com/b"
        );
        // Token-only userinfo containing `/` and `?a=b`.
        assert_eq!(
            r("https://tok/secret?a=b@s3.example.com/b"),
            "https://<redacted>@s3.example.com/b"
        );
        // Path-style S3 endpoint URL containing an email address deep in the object key must NOT be redacted.
        assert_eq!(
            r("http://minio.local:9000/mybucket/users/alice@example.com/file.parquet"),
            "http://minio.local:9000/mybucket/users/alice@example.com/file.parquet"
        );
        assert_eq!(r("http://host:9000/a@b"), "http://host:9000/a@b");
        assert_eq!(r("http://host?email=a@b.com"), "http://host");
        assert_eq!(r("http://host:9000?email=a@b.com"), "http://host:9000");
        assert_eq!(
            r("http://host:9000?cb=user@evil.com/path"),
            "http://host:9000"
        );
        assert_eq!(r("http://[::1]:9000?a=b@c"), "http://[::1]:9000");
        // Default-port HTTPS password containing `/` and token-only userinfo with `/`.
        assert_eq!(
            r("https://alice:1234/secret@s3.amazonaws.com/bucket"),
            "https://<redacted>@s3.amazonaws.com/bucket"
        );
        assert_eq!(
            r("https://tok/secret@s3.example.com/bucket"),
            "https://<redacted>@s3.example.com/bucket"
        );
        // S3 URLs containing email addresses in object keys must NOT be redacted.
        assert_eq!(
            r("s3://bucket/users/alice@example.com/report.parquet"),
            "s3://bucket/users/alice@example.com/report.parquet"
        );
    }

    #[test]
    fn redact_uri_strict_matches_rfc3986_authority_only() {
        use super::redact_uri_strict as strict;
        // `@` inside the path must never collide with a different host.
        assert_eq!(
            strict("http://gw:9000/tenant@org.example/s3"),
            "http://gw:9000/tenant@org.example/s3"
        );
        assert_ne!(
            strict("http://gw:9000/tenant@org.example/s3"),
            strict("http://org.example/s3")
        );
        // Authority userinfo is redacted while preserving path `@` and stripping query/fragment.
        assert_eq!(
            strict("http://user:pass@gw:9000/tenant@org.example/s3?tok=1#frag"),
            "http://<redacted>@gw:9000/tenant@org.example/s3"
        );
        assert_eq!(
            strict("https://[::1]:8443/v1/tenant@org"),
            "https://[::1]:8443/v1/tenant@org"
        );
    }

    #[test]
    fn redact_url_trims_leading_whitespace_before_redacting_raw_password() {
        use super::redact_url as r;
        assert_eq!(
            r("  http://alice:p/w@host:9000/x"),
            "http://<redacted>@host:9000/x"
        );
        assert_eq!(
            r("\t https://alice:1234/secret@s3.amazonaws.com/bucket "),
            "https://<redacted>@s3.amazonaws.com/bucket"
        );
    }
}
