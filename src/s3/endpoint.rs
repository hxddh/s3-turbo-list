//! S3 endpoint, bucket addressing, and precomputed URI resolution.
//!
//! Computes the exact scheme, host, port, `Host` header, and bucket path prefix
//! once per `S3Client` so hot-path requests construct their target URI with a
//! single stack/buffer write.

use http::HeaderValue;

/// Precomputed bucket endpoint target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketEndpoint {
    /// `"http"` or `"https"`.
    pub scheme: &'static str,
    /// Pre-parsed URI scheme for zero-alloc H2 `Uri::from_parts`.
    pub uri_scheme: http::uri::Scheme,
    /// Pre-parsed URI authority matching `host_header` for zero-alloc H2 `Uri::from_parts`.
    pub authority: http::uri::Authority,
    /// Lowercased hostname (without brackets for IPv6) used for TCP/TLS connection.
    pub host: String,
    /// TCP port (80/443 when default).
    pub port: u16,
    /// Exact `Host` header value per RFC 9110 & AWS SigV4 (omits default ports
    /// 80 for http and 443 for https; brackets IPv6 literals).
    pub host_header: String,
    /// Pre-validated HTTP `Host` header value (zero per-request allocation).
    pub host_header_value: HeaderValue,
    /// Base path prefix before object keys:
    /// - virtual-hosted: `""` or `"/custom/base"` (no trailing slash)
    /// - path-style: `"/bucket"` or `"/custom/base/bucket"` (no trailing slash)
    pub base_path: String,
    /// Full bucket URL (for diagnostics and `s3tl check`).
    pub request_url: String,
    /// Signing region.
    pub region: String,
    /// Bucket name.
    pub bucket: String,
    /// Whether path-style addressing is in use.
    pub path_style: bool,
}

/// Validate an S3 signing region name (used in both AWS hostnames and SigV4
/// `Authorization` headers). Rejects control characters, whitespace, and
/// characters that cannot appear in a valid region identifier.
pub fn validate_region(region: &str) -> Result<(), String> {
    if region.is_empty() {
        return Err("region must not be empty".to_string());
    }
    if region.len() > 128 {
        return Err("region is too long".to_string());
    }
    if !region
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        || region.starts_with('.')
        || region.ends_with('.')
        || region.contains("..")
    {
        return Err(format!(
            "region '{}' contains invalid characters",
            region.escape_debug()
        ));
    }
    Ok(())
}

impl BucketEndpoint {
    /// Resolve the bucket endpoint for `bucket`, `region`, optional custom
    /// `endpoint_url`, and `force_path_style`.
    pub fn resolve(
        bucket: &str,
        region: &str,
        endpoint_url: Option<&str>,
        force_path_style: bool,
    ) -> Result<Self, String> {
        if !crate::redact::is_valid_s3_bucket(bucket) {
            return Err("invalid S3 bucket name".to_string());
        }
        let region = if region.is_empty() {
            "us-east-1"
        } else {
            validate_region(region)?;
            region
        };
        if let Some(raw_ep) = endpoint_url.filter(|s| !s.is_empty()) {
            Self::resolve_custom(bucket, region, raw_ep, force_path_style)
        } else {
            Self::resolve_aws(bucket, region, force_path_style)
        }
    }

    fn resolve_aws(bucket: &str, region: &str, force_path_style: bool) -> Result<Self, String> {
        let dns_suffix = aws_dns_suffix(region);
        // Virtual-hosted style requires a DNS-compatible bucket name without dots
        // (dots break the wildcard TLS certificate `*.s3.<region>.amazonaws.com`).
        let use_path_style = force_path_style || !is_virtual_host_compatible(bucket);
        let (host, base_path) = if use_path_style {
            (
                format!("s3.{region}.{dns_suffix}"),
                format!("/{}", encode_path_segment(bucket)),
            )
        } else {
            (format!("{bucket}.s3.{region}.{dns_suffix}"), String::new())
        };
        let host_header = host.clone();
        let host_header_value = HeaderValue::from_str(&host_header)
            .map_err(|e| format!("invalid S3 Host header '{host_header}': {e}"))?;
        let authority: http::uri::Authority = host_header
            .parse()
            .map_err(|e| format!("invalid S3 authority '{host_header}': {e}"))?;
        let request_url = if base_path.is_empty() {
            format!("https://{host}/")
        } else {
            format!("https://{host}{base_path}")
        };
        Ok(Self {
            scheme: "https",
            uri_scheme: http::uri::Scheme::HTTPS,
            authority,
            host_header,
            host_header_value,
            host,
            port: 443,
            base_path,
            request_url,
            region: region.to_string(),
            bucket: bucket.to_string(),
            path_style: use_path_style,
        })
    }

    /// Validate a custom `--endpoint-url` without fabricating a dummy bucket name.
    pub fn validate_custom_endpoint(raw_ep: &str) -> Result<(), String> {
        let safe_ep = || crate::redact::redact_url(raw_ep);
        let parsed = crate::redact::parse_validated_http_uri(raw_ep.trim())
            .map_err(|reason| format!("invalid endpoint URL '{}': {reason}", safe_ep()))?;
        if parsed.has_query_or_fragment {
            return Err(format!(
                "endpoint URL '{}' must not contain a query string or fragment",
                safe_ep()
            ));
        }
        Ok(())
    }

    fn resolve_custom(
        bucket: &str,
        region: &str,
        raw_ep: &str,
        force_path_style: bool,
    ) -> Result<Self, String> {
        let safe_ep = || crate::redact::redact_url(raw_ep);
        let parsed = crate::redact::parse_validated_http_uri(raw_ep.trim())
            .map_err(|reason| format!("invalid endpoint URL '{}': {reason}", safe_ep()))?;
        if parsed.has_query_or_fragment {
            return Err(format!(
                "endpoint URL '{}' must not contain a query string or fragment",
                safe_ep()
            ));
        }
        let (scheme, uri_scheme): (&'static str, http::uri::Scheme) = if parsed.is_https {
            ("https", http::uri::Scheme::HTTPS)
        } else {
            ("http", http::uri::Scheme::HTTP)
        };
        let host_unbracketed = parsed.host.to_ascii_lowercase();
        let default_port = if parsed.is_https { 443 } else { 80 };
        let port = parsed.port.unwrap_or(default_port);

        let ep_path = normalize_sigv4_base_path(parsed.path.trim_end_matches('/'));
        let is_ip = parsed.is_ipv6 || host_unbracketed.parse::<std::net::IpAddr>().is_ok();
        let use_path_style =
            force_path_style || is_ip || !is_virtual_host_compatible_custom(bucket);

        let (host, base_path) = if use_path_style {
            let mut bp = String::with_capacity(ep_path.len() + 1 + bucket.len());
            bp.push_str(&ep_path);
            bp.push('/');
            bp.push_str(&encode_path_segment(bucket));
            (host_unbracketed, bp)
        } else {
            let vhost = format!("{bucket}.{host_unbracketed}");
            (vhost, ep_path)
        };

        let host_for_header = if host.contains(':') {
            format!("[{host}]")
        } else {
            host.clone()
        };
        let host_header = if port == default_port {
            host_for_header
        } else {
            format!("{host_for_header}:{port}")
        };
        let host_header_value = HeaderValue::from_str(&host_header)
            .map_err(|e| format!("invalid endpoint host in '{}': {}", safe_ep(), e))?;
        let uri_authority: http::uri::Authority = host_header
            .parse()
            .map_err(|e| format!("invalid endpoint authority in '{}': {}", safe_ep(), e))?;
        let request_url = if base_path.is_empty() {
            format!("{scheme}://{host_header}/")
        } else {
            format!("{scheme}://{host_header}{base_path}")
        };

        Ok(Self {
            scheme,
            uri_scheme,
            authority: uri_authority,
            host,
            port,
            host_header,
            host_header_value,
            base_path,
            request_url,
            region: region.to_string(),
            bucket: bucket.to_string(),
            path_style: use_path_style,
        })
    }

    /// Build the canonical request path for bucket-level operations
    /// (`ListObjectsV2`, `ListObjectVersions`, `HeadBucket`).
    #[inline]
    pub fn bucket_path(&self) -> &str {
        if self.base_path.is_empty() {
            "/"
        } else {
            &self.base_path
        }
    }

    /// Build the URI-encoded path for an object key under this bucket.
    pub fn object_path(&self, key: &str) -> String {
        let mut out = String::with_capacity(self.base_path.len() + 1 + key.len() + 16);
        out.push_str(&self.base_path);
        out.push('/');
        encode_s3_path_into(key, &mut out);
        out
    }
}

/// Resolve the display/check request URL for an optional bucket (used by `s3tl check`).
pub fn resolve_request_url(
    bucket: Option<&str>,
    region: &str,
    endpoint_url: Option<&str>,
    force_path_style: bool,
) -> Option<String> {
    if let Some(b) = bucket {
        BucketEndpoint::resolve(b, region, endpoint_url, force_path_style)
            .ok()
            .map(|ep| ep.request_url)
    } else if let Some(raw_ep) = endpoint_url.filter(|s| !s.is_empty()) {
        let parsed = crate::redact::parse_validated_http_uri(raw_ep.trim()).ok()?;
        if parsed.has_query_or_fragment {
            return None;
        }
        let scheme = if parsed.is_https { "https" } else { "http" };
        let host_lower = parsed.host.to_ascii_lowercase();
        let host_display = if parsed.is_ipv6 {
            format!("[{host_lower}]")
        } else {
            host_lower
        };
        let default_port = if parsed.is_https { 443 } else { 80 };
        let host_port = match parsed.port {
            Some(port) if port != default_port => format!("{host_display}:{port}"),
            _ => host_display,
        };
        let path = parsed.path;
        if path.is_empty() {
            Some(format!("{scheme}://{host_port}/"))
        } else {
            Some(format!("{scheme}://{host_port}{path}"))
        }
    } else {
        let region = if region.is_empty() {
            "us-east-1"
        } else {
            region
        };
        let suffix = aws_dns_suffix(region);
        Some(format!("https://s3.{region}.{suffix}/"))
    }
}

fn aws_dns_suffix(region: &str) -> &'static str {
    if region.starts_with("cn-") {
        "amazonaws.com.cn"
    } else if region.starts_with("us-iso-") {
        "c2s.ic.gov"
    } else if region.starts_with("us-isob-") {
        "sc2s.sgov.gov"
    } else if region.starts_with("eu-isoe-") {
        "cloud.adc-e.uk"
    } else if region.starts_with("us-isof-") {
        "csp.hci.ic.gov"
    } else {
        "amazonaws.com"
    }
}

fn is_virtual_host_compatible(bucket: &str) -> bool {
    let bytes = bucket.as_bytes();
    if bytes.is_empty() || bytes.len() > 63 {
        return false;
    }
    if bytes[0] == b'-' || bytes[bytes.len() - 1] == b'-' {
        return false;
    }
    bytes
        .iter()
        .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn is_virtual_host_compatible_custom(bucket: &str) -> bool {
    is_virtual_host_compatible(bucket)
}

/// Normalize a custom endpoint's base path into SigV4-canonical form:
/// preserves `/` and valid `%XX` escapes (uppercasing hex digits), and
/// percent-encodes any non-SigV4-unreserved bytes (`:`, `+`, `@`, `=`, etc.)
/// so wire URI and `CanonicalURI` agree with SigV4-compliant S3 gateways.
fn normalize_sigv4_base_path(path: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let bytes = path.as_bytes();
    let mut out = String::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'/' || b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
            i += 1;
        } else if b == b'%'
            && i + 2 < bytes.len()
            && bytes[i + 1].is_ascii_hexdigit()
            && bytes[i + 2].is_ascii_hexdigit()
        {
            out.push('%');
            out.push((bytes[i + 1] as char).to_ascii_uppercase());
            out.push((bytes[i + 2] as char).to_ascii_uppercase());
            i += 3;
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0F) as usize] as char);
            i += 1;
        }
    }
    out
}

/// AWS SigV4 URI-encoding for a single segment (encodes `/`).
pub(crate) fn encode_path_segment(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    encode_uri_component_into(input, &mut out);
    out
}

/// AWS SigV4 URI-encoding for S3 object paths (leaves `/` unencoded).
pub(crate) fn encode_s3_path_into(input: &str, out: &mut String) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for &b in input.as_bytes() {
        if is_sigv4_unreserved(b) || b == b'/' {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0F) as usize] as char);
        }
    }
}

/// AWS SigV4 URI-encoding for query parameter names/values (encodes everything
/// except `A-Z a-z 0-9 - _ . ~`).
#[inline]
pub(crate) fn encode_uri_component_into(input: &str, out: &mut String) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for &b in input.as_bytes() {
        if is_sigv4_unreserved(b) {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0F) as usize] as char);
        }
    }
}

#[inline]
fn is_sigv4_unreserved(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_aws_virtual_and_path_style() {
        let vh = BucketEndpoint::resolve("my-bucket", "us-west-2", None, false).unwrap();
        assert_eq!(vh.host, "my-bucket.s3.us-west-2.amazonaws.com");
        assert_eq!(vh.host_header, "my-bucket.s3.us-west-2.amazonaws.com");
        assert_eq!(vh.base_path, "");
        assert_eq!(vh.bucket_path(), "/");
        assert_eq!(vh.object_path("a/b c.txt"), "/a/b%20c.txt");

        let ps = BucketEndpoint::resolve("my-bucket", "us-west-2", None, true).unwrap();
        assert_eq!(ps.host, "s3.us-west-2.amazonaws.com");
        assert_eq!(ps.base_path, "/my-bucket");
        assert_eq!(ps.bucket_path(), "/my-bucket");
        assert_eq!(ps.object_path("a/b"), "/my-bucket/a/b");

        let cn = BucketEndpoint::resolve("my-bucket", "cn-north-1", None, false).unwrap();
        assert_eq!(cn.host, "my-bucket.s3.cn-north-1.amazonaws.com.cn");

        // Dotted bucket falls back to path style on AWS HTTPS.
        let dot = BucketEndpoint::resolve("a.b.c", "us-east-1", None, false).unwrap();
        assert!(dot.path_style);
        assert_eq!(dot.host, "s3.us-east-1.amazonaws.com");
        assert_eq!(dot.base_path, "/a.b.c");
    }

    #[test]
    fn resolves_custom_endpoint_with_port_and_base_path() {
        let ep = BucketEndpoint::resolve(
            "mock-bucket",
            "us-east-1",
            Some("http://127.0.0.1:9000"),
            false,
        )
        .unwrap();
        assert!(ep.path_style); // IP literal forces path style
        assert_eq!(ep.host, "127.0.0.1");
        assert_eq!(ep.port, 9000);
        assert_eq!(ep.host_header, "127.0.0.1:9000");
        assert_eq!(ep.base_path, "/mock-bucket");

        let vh = BucketEndpoint::resolve("data", "bj", Some("https://s3.bj.bcebos.com:443"), false)
            .unwrap();
        assert!(!vh.path_style);
        assert_eq!(vh.host, "data.s3.bj.bcebos.com");
        assert_eq!(vh.host_header, "data.s3.bj.bcebos.com"); // default port omitted

        let prefixed = BucketEndpoint::resolve(
            "b",
            "us-east-1",
            Some("https://proxy.example.com:8443/s3gw/"),
            true,
        )
        .unwrap();
        assert_eq!(prefixed.host_header, "proxy.example.com:8443");
        assert_eq!(prefixed.base_path, "/s3gw/b");
        assert_eq!(prefixed.object_path("k/1"), "/s3gw/b/k/1");

        // Legacy bucket names with leading or trailing '-' are invalid DNS
        // labels (rejected by rustls SNI) and must fall back to path style.
        for bad_bucket in ["-bad", "bad-", "-"] {
            let ep = BucketEndpoint::resolve(
                bad_bucket,
                "us-east-1",
                Some("https://s3.example.com"),
                false,
            )
            .unwrap();
            assert!(
                ep.path_style,
                "bucket '{bad_bucket}' must fall back to path style"
            );
            assert_eq!(ep.host, "s3.example.com");
            assert_eq!(ep.base_path, format!("/{bad_bucket}"));
        }
    }

    #[test]
    fn custom_endpoint_base_path_normalizes_sigv4_special_chars() {
        let ep = BucketEndpoint::resolve(
            "my-bucket",
            "us-east-1",
            Some("https://gw.example.com:8443/v1:prod/tenant@org/a+b/%2a/"),
            true,
        )
        .unwrap();
        assert_eq!(ep.base_path, "/v1%3Aprod/tenant%40org/a%2Bb/%2A/my-bucket");
        assert_eq!(
            ep.object_path("dir/file+1.txt"),
            "/v1%3Aprod/tenant%40org/a%2Bb/%2A/my-bucket/dir/file%2B1.txt"
        );
        // Unreserved characters and slashes remain untouched.
        assert_eq!(normalize_sigv4_base_path("/a-b_c.d~e/1"), "/a-b_c.d~e/1");
    }
}
