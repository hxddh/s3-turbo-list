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
    /// Whether this bucket is an AWS S3 Express One Zone directory bucket (`--<azid>--x-s3`).
    pub is_s3_express: bool,
}

/// Extract the Availability Zone ID from an AWS S3 Express One Zone directory
/// bucket name (`<base>--<az_id>--x-s3`, e.g. `my-bucket--use1-az4--x-s3`).
pub fn parse_s3_express_az_id(bucket: &str) -> Option<&str> {
    let without_suffix = bucket.strip_suffix("--x-s3")?;
    let (base, az_id) = without_suffix.rsplit_once("--")?;
    if base.is_empty() || az_id.is_empty() {
        return None;
    }
    if !az_id.contains('-')
        || !az_id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        || az_id.starts_with('-')
        || az_id.ends_with('-')
    {
        return None;
    }
    Some(az_id)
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
        let use_fips = crate::s3::credentials::ini::resolve_use_fips_endpoint()?;
        let use_dualstack = crate::s3::credentials::ini::resolve_use_dualstack_endpoint()?;
        Self::resolve_aws_with_flags(bucket, region, force_path_style, use_fips, use_dualstack)
    }

    fn resolve_aws_with_flags(
        bucket: &str,
        region: &str,
        force_path_style: bool,
        use_fips: bool,
        use_dualstack: bool,
    ) -> Result<Self, String> {
        let dns_suffix = aws_dns_suffix(region);
        let express_az = parse_s3_express_az_id(bucket);
        let is_s3_express = express_az.is_some();
        if use_fips && is_s3_express {
            return Err(format!(
                "bucket '{bucket}' is an S3 Express directory bucket, which does not support FIPS endpoints (AWS_USE_FIPS_ENDPOINT / use_fips_endpoint)"
            ));
        }
        if use_dualstack && is_s3_express {
            return Err(format!(
                "bucket '{bucket}' is an S3 Express directory bucket, which does not support dualstack endpoints (AWS_USE_DUALSTACK_ENDPOINT / use_dualstack_endpoint)"
            ));
        }
        validate_aws_endpoint_flags(region, use_fips, use_dualstack)?;
        // S3 Express directory buckets always use virtual-hosted regional AZ endpoints:
        // `{bucket}.s3express-{az_id}.{region}.{dns_suffix}`.
        let (use_path_style, host, base_path) = if let Some(az_id) = express_az {
            (
                false,
                format!("{bucket}.s3express-{az_id}.{region}.{dns_suffix}"),
                String::new(),
            )
        } else {
            let service_host = aws_s3_service_host(use_fips, use_dualstack);
            // Virtual-hosted style requires a DNS-compatible bucket name without dots
            // (dots break the wildcard TLS certificate `*.s3.<region>.amazonaws.com`).
            let use_path_style = force_path_style || !is_virtual_host_compatible(bucket);
            if use_path_style {
                (
                    true,
                    format!("{service_host}.{region}.{dns_suffix}"),
                    format!("/{}", encode_path_segment(bucket)),
                )
            } else {
                (
                    false,
                    format!("{bucket}.{service_host}.{region}.{dns_suffix}"),
                    String::new(),
                )
            }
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
            is_s3_express,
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
            is_s3_express: parse_s3_express_az_id(bucket).is_some(),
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

/// Resolve the display/check request URL for an optional bucket (used by `s3tl check` and `--dry-run`).
pub fn resolve_request_url(
    bucket: Option<&str>,
    region: &str,
    endpoint_url: Option<&str>,
    force_path_style: bool,
) -> Result<String, String> {
    if let Some(b) = bucket {
        BucketEndpoint::resolve(b, region, endpoint_url, force_path_style).map(|ep| ep.request_url)
    } else if let Some(raw_ep) = endpoint_url.filter(|s| !s.is_empty()) {
        let parsed = crate::redact::parse_validated_http_uri(raw_ep.trim())
            .map_err(|reason| format!("invalid endpoint URL: {reason}"))?;
        if parsed.has_query_or_fragment {
            return Err("endpoint URL must not contain a query string or fragment".to_string());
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
            Ok(format!("{scheme}://{host_port}/"))
        } else {
            Ok(format!("{scheme}://{host_port}{path}"))
        }
    } else {
        let region = if region.is_empty() {
            "us-east-1"
        } else {
            region
        };
        let use_fips = crate::s3::credentials::ini::resolve_use_fips_endpoint()?;
        let use_dualstack = crate::s3::credentials::ini::resolve_use_dualstack_endpoint()?;
        validate_aws_endpoint_flags(region, use_fips, use_dualstack)?;
        let service_host = aws_s3_service_host(use_fips, use_dualstack);
        let suffix = aws_dns_suffix(region);
        Ok(format!("https://{service_host}.{region}.{suffix}/"))
    }
}

fn aws_s3_service_host(use_fips: bool, use_dualstack: bool) -> &'static str {
    match (use_fips, use_dualstack) {
        (true, true) => "s3-fips.dualstack",
        (true, false) => "s3-fips",
        (false, true) => "s3.dualstack",
        (false, false) => "s3",
    }
}

fn validate_aws_endpoint_flags(
    region: &str,
    use_fips: bool,
    use_dualstack: bool,
) -> Result<(), String> {
    if use_fips && region.starts_with("cn-") {
        return Err(format!(
            "FIPS S3 endpoints are not supported in China partition region '{region}'"
        ));
    }
    if use_dualstack
        && (region.starts_with("us-iso-")
            || region.starts_with("us-isob-")
            || region.starts_with("eu-isoe-")
            || region.starts_with("us-isof-"))
    {
        return Err(format!(
            "dualstack S3 endpoints are not supported in ISO partition region '{region}'"
        ));
    }
    Ok(())
}

pub(crate) fn aws_dns_suffix(region: &str) -> &'static str {
    if region.starts_with("cn-") {
        "amazonaws.com.cn"
    } else if region.starts_with("eusc-") {
        concat!("amazonaws", ".eu")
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
    let hex = crate::utils::HEX_UPPER;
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
            out.push(hex[(b >> 4) as usize] as char);
            out.push(hex[(b & 0x0F) as usize] as char);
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
    let hex = crate::utils::HEX_UPPER;
    for &b in input.as_bytes() {
        if is_sigv4_unreserved(b) || b == b'/' {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(hex[(b >> 4) as usize] as char);
            out.push(hex[(b & 0x0F) as usize] as char);
        }
    }
}

/// AWS SigV4 URI-encoding for query parameter names/values (encodes everything
/// except `A-Z a-z 0-9 - _ . ~`).
#[inline]
pub(crate) fn encode_uri_component_into(input: &str, out: &mut String) {
    let hex = crate::utils::HEX_UPPER;
    for &b in input.as_bytes() {
        if is_sigv4_unreserved(b) {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(hex[(b >> 4) as usize] as char);
            out.push(hex[(b & 0x0F) as usize] as char);
        }
    }
}

#[inline]
fn is_sigv4_unreserved(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~')
}

#[cfg(test)]
#[path = "endpoint_tests.rs"]
mod tests;
