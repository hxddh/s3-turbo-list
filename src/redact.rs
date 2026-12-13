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

    let scheme = &url[..scheme_end - 3];
    let http_like = scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https");
    let has_port = |clean: &str| {
        clean
            .split('/')
            .next()
            .and_then(|h| h.rsplit_once(':'))
            .is_some_and(|(_, p)| !p.is_empty() && p.parse::<u16>().is_ok())
    };
    let is_host_label = |s: &str| {
        !s.is_empty()
            && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            && s.bytes().next().is_some_and(|b| b.is_ascii_alphanumeric())
            && s.bytes().last().is_some_and(|b| b.is_ascii_alphanumeric())
    };
    let looks_like_authority_host = |host: &str| {
        !host.is_empty()
            && (has_port(host)
                || host.starts_with('[')
                || host.contains('.')
                || host.eq_ignore_ascii_case("localhost"))
    };

    // Standard RFC 3986 userinfo (`user:pass@host`) before any `/`, `?`, `#`.
    // When `rest[..auth_end]` already contains `@`, the URL unambiguously has
    // userinfo; if the password itself contained `@` followed by `/`, `?`, or `#`
    // (e.g. `http://user:p@ss/word@host:9000/b` or `http://user:p@ss?sec@host:9000/b`),
    // advance past the embedded `@` to the actual host-introducing `@` without
    // swallowing `@`s in a real trailing path/query/fragment.
    if let Some(auth_at) = rest[..auth_end].rfind('@') {
        let mut chosen_at = auth_at;
        if http_like {
            let mut search_end = rest.len();
            while let Some(at) = rest[..search_end].rfind('@') {
                if at <= auth_end {
                    break;
                }
                let full_between = &rest[auth_at + 1..at];
                let after_at = &rest[at + 1..];
                let clean = after_at.split(['?', '#']).next().unwrap_or(after_at);
                let host_after = clean.split('/').next().unwrap_or("");
                let after_real_host_path = full_between.find('/').is_some_and(|sl| {
                    let h = &full_between[..sl];
                    looks_like_authority_host(h)
                        || (is_host_label(h)
                            && (full_between[sl + 1..].contains('/')
                                || (!has_port(clean) && !clean.contains('/'))))
                });
                let after_real_host_qf = full_between.find(['?', '#']).is_some_and(|qf| {
                    let host_before = &full_between[..qf];
                    looks_like_authority_host(host_before)
                        || (!host_before.is_empty()
                            && full_between[qf..].contains('=')
                            && !has_port(clean)
                            && !host_after.starts_with('[')
                            && !clean.contains('/'))
                });
                let target_is_host = looks_like_authority_host(host_after)
                    || (is_host_label(host_after) && clean.contains('/') && !clean.contains('@'));
                if !after_real_host_path && !after_real_host_qf && target_is_host {
                    chosen_at = at;
                    break;
                }
                search_end = at;
            }
        }
        let after_at = &rest[chosen_at + 1..];
        let clean = after_at.split(['?', '#']).next().unwrap_or(after_at);
        return format!("{}<redacted>@{}", &url[..scheme_end], clean);
    }

    // Raw, unencoded passwords or token-only userinfo containing `/`, `?`, or `#`:
    //   - `http://alice:p/w@host:9000/x` or `https://alice:1234/secret@s3.amazonaws.com/b`
    //   - `https://tok/secret@s3.example.com/b` or `https://tok?foo@s3.example.com:9000/b`
    //   - `http://alice:pw?a=b/c@host:9000/x` or `http://alice:123?a=b@host:9000/x`
    // while preserving legitimate URLs whose path/query contains `@`, such as
    // `s3://bucket/users/alice@example.com`, `https://h.example/a@b`,
    // `http://host:9000/users/alice@example.com`, `http://host:9000?email=a@b.com`,
    // and `http://host:9000?cb=user@evil.com/path`.
    let qf_end = rest.find(['?', '#']).unwrap_or(rest.len());
    let pre = &rest[..auth_end];
    if http_like && !pre.starts_with('[') {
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
            // If ANY earlier `@` already introduced a real host followed by `/` or
            // `?`/`#` (e.g. `http://alice:p/w@host:9000/x?a=foo@bar&b=baz@qux.com`),
            // skip `@`s in the trailing path/query/fragment so the real host is preserved.
            let behind_real_host = rest[auth_end..at].match_indices('@').any(|(rel, _)| {
                let between = &rest[auth_end + rel + 1..at];
                let in_query_or_frag = between
                    .find(['?', '#'])
                    .is_some_and(|qf| !between[..qf].is_empty());
                let after_real_host_path = between.find('/').is_some_and(|sl| {
                    let host = &between[..sl];
                    !host.is_empty()
                        && (has_port(host) || host.starts_with('[') || host.contains('.'))
                });
                in_query_or_frag || after_real_host_path
            });
            if behind_real_host {
                search_end = at;
                continue;
            }
            let clean = after_at.split(['?', '#']).next().unwrap_or(after_at);
            let before_at = &rest[auth_end..at];
            let host_after = clean.split('/').next().unwrap_or("");
            if let Some(valid_port) = colon_info {
                if first_slash < qf_end && at < qf_end {
                    let dotted_host_with_path = host_after.contains('.')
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
            } else if first_slash >= qf_end
                && !pre.contains('.')
                && !pre.eq_ignore_ascii_case("localhost")
                && (has_port(clean)
                    || host_after.starts_with('[')
                    || (!before_at.contains('=') && host_after.contains('.')))
            {
                // Token-only userinfo containing `?` or `#` (e.g.
                // `https://mysecrettoken?foo@s3.example.com:9000/b` or
                // `https://mysecrettoken#foo@s3.example.com/b`), while preserving
                // `http://host?email=a@b.com`.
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
        // Multi-`@` passwords containing `/`, `?`, or `#`: must redact entire userinfo.
        assert_eq!(
            r("http://user:p@ss/word@host:9000/bucket"),
            "http://<redacted>@host:9000/bucket"
        );
        assert_eq!(
            r("http://user:p@ss?secret@host:9000/bucket"),
            "http://<redacted>@host:9000/bucket"
        );
        assert_eq!(
            r("http://user:p@ss#secret@host:9000/bucket"),
            "http://<redacted>@host:9000/bucket"
        );
        // Token-only userinfo containing `?` or `#` (no `:` and no `/`).
        assert_eq!(
            r("https://mysecrettoken?foo@s3.example.com:9000/bucket"),
            "https://<redacted>@s3.example.com:9000/bucket"
        );
        assert_eq!(
            r("https://mysecrettoken#foo@s3.example.com:9000/bucket"),
            "https://<redacted>@s3.example.com:9000/bucket"
        );
        // Dotted username + numeric password prefix with `/` and NO trailing path after host.
        assert_eq!(
            r("https://alice.smith:9000/secret@s3.example.com"),
            "https://<redacted>@s3.example.com"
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

    #[test]
    fn redact_url_v334_regressions_multi_at_query_path_and_single_label_hosts() {
        use super::redact_url as r;
        // Valid userinfo + real host + multiple `@`s in query/path must NEVER truncate host or path.
        assert_eq!(
            r("http://user:pass@s3.amazonaws.com/x?a=foo@bar&b=baz@qux.com"),
            "http://<redacted>@s3.amazonaws.com/x"
        );
        assert_eq!(
            r("http://user:pass@host:9000/org@team/users/alice@example.com"),
            "http://<redacted>@host:9000/org@team/users/alice@example.com"
        );
        assert_eq!(
            r("http://user:pass@minio/users/alice@example.com"),
            "http://<redacted>@minio/users/alice@example.com"
        );
        // Raw password containing `@` and `/` before a single-label Docker host must NEVER leak `word`.
        assert_eq!(
            r("http://user:p@ss/word@minio/bucket"),
            "http://<redacted>@minio/bucket"
        );
        // Raw password containing `/` before a host followed by multiple `@`s in query.
        assert_eq!(
            r("http://alice:p/w@host:9000/x?a=foo@bar&b=baz@qux.com"),
            "http://<redacted>@host:9000/x"
        );
    }

    #[test]
    fn redact_url_property_matrix_never_leaks_secrets_or_corrupts_rfc3986_hosts() {
        use super::{redact_uri_strict as strict, redact_url as r};

        let schemes = ["http://", "https://"];
        let hosts = [
            "s3.amazonaws.com",
            "host:9000",
            "minio",
            "localhost:9000",
            "[::1]:8443",
        ];
        let paths = [
            "",
            "/bucket",
            "/org@team/users/alice@example.com",
            "/a/b/c@d.example/obj",
        ];
        let queries = [
            "",
            "?X-Amz-Security-Token=TOKSECRET",
            "?a=foo@bar&b=baz@qux.com",
            "#frag@ment",
        ];
        let valid_secrets = ["user:s3cr3tPASS", "alice:p%2Fw", "tokONLY999", "user:12345"];
        let raw_pw_secrets = [
            "alice:p/SECRET1",
            "alice:p?SECRET2",
            "alice:p#SECRET3",
            "user:p@ss/SECRET4",
            "user:p@ss?SECRET5",
        ];

        // 1) Valid RFC 3986 URLs with userinfo: neither `redact_url` nor `redact_uri_strict`
        //    may leak userinfo or query/fragment, and BOTH must preserve host + path verbatim.
        let mut checked = 0usize;
        for scheme in schemes {
            for host in hosts {
                for path in paths {
                    for query in queries {
                        for secret in valid_secrets {
                            let url = format!("{scheme}{secret}@{host}{path}{query}");
                            let expected = format!("{scheme}<redacted>@{host}{path}");
                            let out = r(&url);
                            assert_eq!(out, expected, "redact_url failed on {url}");
                            assert!(!out.contains(secret), "secret leaked in {out}");
                            assert!(!out.contains("TOKSECRET"), "query leaked in {out}");
                            assert_eq!(strict(&url), expected, "redact_uri_strict failed on {url}");
                            checked += 1;
                        }
                        // Unauthenticated valid URLs must preserve host + path verbatim.
                        let plain = format!("{scheme}{host}{path}{query}");
                        let expected_plain = format!("{scheme}{host}{path}");
                        assert_eq!(strict(&plain), expected_plain, "strict corrupted {plain}");
                        checked += 1;
                    }
                }
            }
        }
        assert!(checked >= 500, "checked {checked} combinations");

        // 2) Raw-delimiter passwords on standard/single-label hosts must NEVER leak the secret.
        for scheme in schemes {
            for host in ["s3.example.com", "host:9000", "minio"] {
                for path in ["/bucket", "/x"] {
                    for query in ["", "?a=foo@bar&b=baz@qux.com"] {
                        for secret in raw_pw_secrets {
                            if host == "minio" && !secret.contains('@') {
                                continue;
                            }
                            let url = format!("{scheme}{secret}@{host}{path}{query}");
                            let out = r(&url);
                            assert!(
                                !out.contains("SECRET"),
                                "raw password secret leaked: {url} -> {out}"
                            );
                            assert!(
                                out.starts_with(&format!("{scheme}<redacted>@")),
                                "expected <redacted>@ prefix: {url} -> {out}"
                            );
                        }
                    }
                }
            }
        }
    }
}
