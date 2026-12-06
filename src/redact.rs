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

    // Raw, unencoded passwords containing `/` (e.g. `http://alice:p/w@host:9000/x`):
    // if the segment before the first `/` contains `:` (not IPv6) whose suffix is
    // not a valid port number, it cannot be `host:port`, so any `@` before `?`/`#`
    // terminates userinfo rather than being part of a path segment.
    let qf_end = rest.find(['?', '#']).unwrap_or(rest.len());
    if first_slash < qf_end {
        let pre_slash = &rest[..first_slash];
        if !pre_slash.starts_with('[')
            && let Some(colon) = pre_slash.find(':')
        {
            let after_colon = &pre_slash[colon + 1..];
            let valid_port = !after_colon.is_empty() && after_colon.parse::<u16>().is_ok();
            if !valid_port && let Some(at) = rest[..qf_end].rfind('@') {
                let after_at = &rest[at + 1..];
                let clean = after_at.split(['?', '#']).next().unwrap_or(after_at);
                return format!("{}<redacted>@{}", &url[..scheme_end], clean);
            }
        }
    }

    // Raw, unencoded passwords containing `?` or `#` (e.g. `http://u:p?w@host/x`
    // or `http://alice:123?a=b@host:9000/x`) place `@` after `?`/`#` but before `/`.
    // Only treat it as userinfo when the pre-`?`/`#` segment has `:` (not IPv6)
    // and either:
    //   - the suffix after `:` is not a valid port number,
    //   - there is no `=` between `?`/`#` and `@`, OR
    //   - the remainder after `@` looks like an authority (`host:port` or has `/path`),
    //     distinguishing `http://alice:123?a=b@host:9000/x` from
    //     `http://host:9000?email=a@b.com`.
    let pre = &rest[..auth_end];
    if auth_end < first_slash
        && !pre.starts_with('[')
        && let Some(colon) = pre.find(':')
        && let Some(at) = rest[..first_slash].rfind('@')
        && at > auth_end
    {
        let after_colon = &pre[colon + 1..];
        let valid_port = !after_colon.is_empty() && after_colon.parse::<u16>().is_ok();
        let has_query_eq = rest[auth_end..at].contains('=');
        let after_at = &rest[at + 1..];
        let clean = after_at.split(['?', '#']).next().unwrap_or(after_at);
        let after_at_has_port = clean
            .split('/')
            .next()
            .and_then(|h| h.rsplit_once(':'))
            .is_some_and(|(_, p)| !p.is_empty() && p.parse::<u16>().is_ok());
        let after_at_has_path = first_slash < rest.len();
        if !valid_port || !has_query_eq || after_at_has_port || after_at_has_path {
            return format!("{}<redacted>@{}", &url[..scheme_end], clean);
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
        assert_eq!(r("http://host:9000/a@b"), "http://host:9000/a@b");
        assert_eq!(r("http://host?email=a@b.com"), "http://host");
        assert_eq!(r("http://host:9000?email=a@b.com"), "http://host:9000");
        assert_eq!(r("http://[::1]:9000?a=b@c"), "http://[::1]:9000");
    }
}
