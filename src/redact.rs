//! Redaction of URLs shown in results, logs and traces.

/// `url` without credentials: userinfo (`user:pass@`) is replaced by
/// `<redacted>`, and a query string or fragment (a presigned URL's
/// `X-Amz-Security-Token`, ...) is dropped.
pub fn redact_url(url: &str) -> String {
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

    // Raw, unencoded passwords containing `/`, `?`, or `#`:
    //   - `http://alice:p/w@host:9000/x` or `http://alice:123/secret@host:9000/x`
    //   - `http://alice:pw?a=b/c@host:9000/x` or `http://alice:123?a=b@host:9000/x`
    // while preserving legitimate URLs whose path/query contains `@`, such as
    // `http://host:9000/users/alice@example.com`, `http://host:9000?email=a@b.com`,
    // and `http://host:9000?cb=user@evil.com/path`.
    let qf_end = rest.find(['?', '#']).unwrap_or(rest.len());
    let pre = &rest[..auth_end];
    if !pre.starts_with('[')
        && let Some(colon) = pre.find(':')
    {
        let after_colon = &pre[colon + 1..];
        let valid_port = !after_colon.is_empty() && after_colon.parse::<u16>().is_ok();
        let has_port = |clean: &str| {
            clean
                .split('/')
                .next()
                .and_then(|h| h.rsplit_once(':'))
                .is_some_and(|(_, p)| !p.is_empty() && p.parse::<u16>().is_ok())
        };

        if first_slash < qf_end {
            if let Some(at) = rest[..qf_end].rfind('@')
                && at > auth_end
            {
                let after_at = &rest[at + 1..];
                let clean = after_at.split(['?', '#']).next().unwrap_or(after_at);
                if !valid_port || has_port(clean) {
                    return format!("{}<redacted>@{}", &url[..scheme_end], clean);
                }
            }
        } else if auth_end < rest.len()
            && let Some(at) = rest.rfind('@')
            && at > auth_end
        {
            let has_query_eq = rest[auth_end..at].contains('=');
            let after_at = &rest[at + 1..];
            let clean = after_at.split(['?', '#']).next().unwrap_or(after_at);
            if !valid_port || !has_query_eq || has_port(clean) {
                return format!("{}<redacted>@{}", &url[..scheme_end], clean);
            }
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
        assert_eq!(r("http://host:9000/a@b"), "http://host:9000/a@b");
        assert_eq!(r("http://host?email=a@b.com"), "http://host");
        assert_eq!(r("http://host:9000?email=a@b.com"), "http://host:9000");
        assert_eq!(
            r("http://host:9000?cb=user@evil.com/path"),
            "http://host:9000"
        );
        assert_eq!(r("http://[::1]:9000?a=b@c"), "http://[::1]:9000");
    }
}
