//! HTTP/HTTPS proxy routing, `NO_PROXY` / AWS link-local exemption, and `CONNECT` tunneling.

use super::{RawResponse, TransportError};
use http::Uri;
use hyper_util::client::proxy::matcher::{Intercept, Matcher as ProxyMatcher};
use std::net::{IpAddr, Ipv6Addr};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub(super) use crate::utils::strip_ipv6_brackets;

/// Returns `true` for AWS instance/container link-local metadata endpoints
/// (`169.254.0.0/16` — EC2 IMDSv2, ECS, EKS Pod Identity — plus IPv6 EC2 IMDS
/// `fd00:ec2::254` and IPv6 EKS Pod Identity `fd00:ec2::23`), which must never
/// be forwarded through an HTTP proxy.
#[inline]
pub(super) fn is_aws_link_local_host(host: &str) -> bool {
    const EC2_IMDS_V6: Ipv6Addr = Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254);
    const EKS_POD_ID_V6: Ipv6Addr = Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0023);
    match strip_ipv6_brackets(host).parse::<IpAddr>() {
        Ok(IpAddr::V4(v4)) => v4.is_link_local(),
        Ok(IpAddr::V6(v6)) => v6 == EC2_IMDS_V6 || v6 == EKS_POD_ID_V6,
        Err(_) => false,
    }
}

/// Returns `true` for loopback hosts (`localhost`, `127.0.0.0/8`, `::1`, and
/// IPv4-mapped loopback), used to prevent local container credential endpoints
/// from leaking `Authorization` tokens through `HTTP_PROXY`.
#[inline]
pub(super) fn is_loopback_host(host: &str) -> bool {
    let bare = strip_ipv6_brackets(host);
    if bare.eq_ignore_ascii_case("localhost") {
        return true;
    }
    match bare.parse::<IpAddr>() {
        Ok(IpAddr::V4(v4)) => v4.is_loopback(),
        Ok(IpAddr::V6(v6)) => {
            v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
        Err(_) => false,
    }
}

/// Single proxy-routing decision shared by `S3Transport::proxy_for_origin`,
/// `S3Transport::send_uri`, and `S3Transport::proxy_display_for_url` (`s3tl check`).
/// AWS link-local metadata endpoints and `NO_PROXY` matches always bypass proxies.
pub(super) fn resolve_proxy_intercept(
    proxy: &ProxyMatcher,
    no_proxy_raw: &str,
    uri: &Uri,
) -> Option<Intercept> {
    if uri
        .host()
        .is_some_and(|h| is_aws_link_local_host(strip_ipv6_brackets(h)))
    {
        return None;
    }
    if no_proxy_matches(no_proxy_raw, uri) {
        return None;
    }
    proxy.intercept(uri)
}

pub(super) fn format_proxy_display(intercept: &Intercept) -> Option<String> {
    let proxy = intercept.uri();
    let host = proxy.host()?;
    let scheme = proxy.scheme_str().unwrap_or("http");
    Some(match proxy.port_u16() {
        Some(port) => format!("{scheme}://{host}:{port}"),
        None => format!("{scheme}://{host}"),
    })
}

/// Snapshot `NO_PROXY` / `no_proxy` once at transport creation so hot-path
/// proxy checks never acquire the process environment lock.
pub(super) fn read_env_no_proxy() -> String {
    std::env::var("NO_PROXY")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            std::env::var("no_proxy")
                .ok()
                .filter(|s| !s.trim().is_empty())
        })
        .unwrap_or_default()
}

pub(super) fn no_proxy_matches(raw: &str, uri: &Uri) -> bool {
    if raw.is_empty() {
        return false;
    }
    let Some(uri_host) = uri.host() else {
        return false;
    };
    let target_host = strip_ipv6_brackets(uri_host);
    let target_port = uri.port_u16().unwrap_or_else(|| {
        if uri
            .scheme_str()
            .is_some_and(|s| s.eq_ignore_ascii_case("https"))
        {
            443
        } else {
            80
        }
    });
    for entry in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if entry == "*" {
            return true;
        }
        if entry.contains('/') {
            // CIDR entry: `10.0.0.0/8`, `192.168.1.0/24:9000`, `fd00::/32`,
            // `[2001:db8::]/32:8443`, or `[2001:db8::/32]:8443`.
            let (cidr_part, entry_port) = if let Some(rest) = entry.strip_prefix('[') {
                if let Some((inside, after)) = rest.split_once(']') {
                    if inside.contains('/') {
                        // `[2001:db8::/32]` or `[2001:db8::/32]:8443`
                        let port = match after.strip_prefix(':') {
                            Some(p) => match p.parse::<u16>() {
                                Ok(v) => Some(v),
                                Err(_) => continue,
                            },
                            None if after.is_empty() => None,
                            None => continue,
                        };
                        (inside, port)
                    } else if let Some(after_slash) = after.strip_prefix('/') {
                        // `[2001:db8::]/32` or `[2001:db8::]/32:8443`
                        let (prefix_str, port) = match after_slash.split_once(':') {
                            Some((pr, p)) => match p.parse::<u16>() {
                                Ok(v) => (pr, Some(v)),
                                Err(_) => continue,
                            },
                            None => (after_slash, None),
                        };
                        if let Some(p) = port
                            && p != target_port
                        {
                            continue;
                        }
                        if cidr_parts_match(inside, prefix_str, target_host) {
                            return true;
                        }
                        continue;
                    } else {
                        continue;
                    }
                } else {
                    continue;
                }
            } else if let Some((net, rest)) = entry.split_once('/') {
                let (prefix_str, port) = match rest.split_once(':') {
                    Some((pr, p)) => match p.parse::<u16>() {
                        Ok(v) => (pr, Some(v)),
                        Err(_) => continue,
                    },
                    None => (rest, None),
                };
                if let Some(p) = port
                    && p != target_port
                {
                    continue;
                }
                if cidr_parts_match(net, prefix_str, target_host) {
                    return true;
                }
                continue;
            } else {
                continue;
            };
            if let Some(p) = entry_port
                && p != target_port
            {
                continue;
            }
            if cidr_matches(cidr_part, target_host) {
                return true;
            }
            continue;
        }
        // Split optional `:port`, handling bracketed IPv6 `[::1]:port` and bare
        // IPv6 `::1` cleanly; skip malformed `:port` entries.
        let (entry_host, entry_port) = if entry.starts_with('[') || entry.matches(':').count() <= 1
        {
            let Ok((h, p_opt, _)) = crate::utils::split_bracketed_host_port(entry) else {
                continue;
            };
            let parsed_port = match p_opt {
                Some(p_str) => match p_str.parse::<u16>() {
                    Ok(p) => Some(p),
                    Err(_) => continue,
                },
                None => None,
            };
            (h, parsed_port)
        } else {
            (entry, None)
        };
        if let Some(p) = entry_port
            && p != target_port
        {
            continue;
        }
        if entry_host.eq_ignore_ascii_case(target_host) {
            return true;
        }
        // Also compare canonical IpAddr equality (e.g. `0:0:0:0:0:0:0:1` vs `::1`).
        if let (Ok(a), Ok(b)) = (entry_host.parse::<IpAddr>(), target_host.parse::<IpAddr>())
            && a == b
        {
            return true;
        }
        // Domain-suffix matching (handles `.s3.internal:9000` and `s3.internal:9000`
        // matching virtual-hosted `bucket.s3.internal:9000`, which hyper-util's
        // NoProxy misses when `:port` is present). Never suffix-match IP literals.
        let suffix = entry_host.strip_prefix('.').unwrap_or(entry_host);
        if !suffix.is_empty()
            && suffix.parse::<IpAddr>().is_err()
            && target_host.parse::<IpAddr>().is_err()
        {
            let target_len = target_host.len();
            let suffix_len = suffix.len();
            if target_len == suffix_len && target_host.eq_ignore_ascii_case(suffix) {
                return true;
            }
            if target_len > suffix_len
                && target_host.as_bytes()[target_len - suffix_len - 1] == b'.'
                && target_host[target_len - suffix_len..].eq_ignore_ascii_case(suffix)
            {
                return true;
            }
        }
    }
    false
}

/// Match an IPv4 or IPv6 CIDR range (e.g. `10.0.0.0/8`, `172.16.0.0/12`,
/// `fd00::/8`, `[fd00::]/8`) against a bare IP target host.
fn cidr_matches(cidr: &str, target_host: &str) -> bool {
    let Some((raw_net, raw_prefix)) = cidr.split_once('/') else {
        return false;
    };
    cidr_parts_match(raw_net, raw_prefix, target_host)
}

fn cidr_parts_match(raw_net: &str, raw_prefix: &str, target_host: &str) -> bool {
    let Ok(prefix_len) = raw_prefix.parse::<u8>() else {
        return false;
    };
    let Ok(net_ip) = strip_ipv6_brackets(raw_net).parse::<IpAddr>() else {
        return false;
    };
    let Ok(target_ip) = target_host.parse::<IpAddr>() else {
        return false;
    };
    match (net_ip, target_ip) {
        (IpAddr::V4(net), IpAddr::V4(tgt)) => {
            if prefix_len > 32 {
                return false;
            }
            let mask = if prefix_len == 0 {
                0u32
            } else {
                !0u32 << (32 - prefix_len)
            };
            (u32::from(net) & mask) == (u32::from(tgt) & mask)
        }
        (IpAddr::V6(net), IpAddr::V6(tgt)) => {
            if prefix_len > 128 {
                return false;
            }
            let mask = if prefix_len == 0 {
                0u128
            } else {
                !0u128 << (128 - prefix_len)
            };
            (u128::from(net) & mask) == (u128::from(tgt) & mask)
        }
        _ => false,
    }
}

pub(super) fn parse_proxy_target(
    intercept: &Intercept,
) -> Result<(&'static str, &str, u16), TransportError> {
    let proxy_uri = intercept.uri();
    let scheme = match proxy_uri.scheme_str() {
        None => "http",
        Some(s) if s.eq_ignore_ascii_case("http") => "http",
        Some(s) if s.eq_ignore_ascii_case("https") => "https",
        Some(other) => {
            return Err(TransportError::ProxyConfig(format!(
                "unsupported proxy scheme '{other}' (only http:// and https:// proxies are supported)"
            )));
        }
    };
    let host = proxy_uri
        .host()
        .map(strip_ipv6_brackets)
        .filter(|h| !h.is_empty())
        .ok_or_else(|| TransportError::ProxyConfig("proxy URI missing host".into()))?;
    let default_port = if scheme == "https" { 443 } else { 80 };
    let port = proxy_uri.port_u16().unwrap_or(default_port);
    Ok((scheme, host, port))
}

/// Issue an HTTP `CONNECT` tunnel handshake over `stream`, reading strictly up
/// to `\r\n\r\n` (never consuming subsequent TLS bytes from `stream`).
pub(super) async fn perform_http_connect<S>(
    stream: &mut S,
    intercept: &Intercept,
    target_host: &str,
    target_port: u16,
    deadline: tokio::time::Instant,
) -> Result<(), TransportError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let authority = if target_host.contains(':') {
        format!("[{target_host}]:{target_port}")
    } else {
        format!("{target_host}:{target_port}")
    };
    let mut req = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
    if let Some(auth) = intercept.basic_auth()
        && let Ok(auth_str) = auth.to_str()
    {
        req.push_str("Proxy-Authorization: ");
        req.push_str(auth_str);
        req.push_str("\r\n");
    }
    req.push_str("\r\n");

    tokio::time::timeout_at(deadline, async {
        stream
            .write_all(req.as_bytes())
            .await
            .map_err(TransportError::Connect)?;
        stream.flush().await.map_err(TransportError::Connect)?;

        // Read 1 byte at a time so zero post-header TLS bytes are over-read.
        let mut resp = Vec::with_capacity(128);
        let mut byte = [0u8; 1];
        loop {
            let n = stream
                .read(&mut byte)
                .await
                .map_err(TransportError::Connect)?;
            if n == 0 {
                return Err(TransportError::Proxy(
                    "proxy closed connection during CONNECT".into(),
                ));
            }
            resp.push(byte[0]);
            if resp.len() >= 4 && &resp[resp.len() - 4..] == b"\r\n\r\n" {
                break;
            }
            if resp.len() > 16 * 1024 {
                return Err(TransportError::Proxy(
                    "proxy CONNECT response headers exceeded 16 KiB".into(),
                ));
            }
        }
        let status_line = resp.split(|&b| b == b'\n').next().unwrap_or_default();
        let status_str = String::from_utf8_lossy(status_line);
        let code = status_str
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(0);
        if !(200..300).contains(&code) {
            let msg = format!(
                "proxy CONNECT rejected with status {code}: {}",
                status_str.trim()
            );
            if matches!(code, 401 | 403 | 407) {
                return Err(TransportError::ProxyConfig(msg));
            }
            return Err(TransportError::Proxy(msg));
        }
        Ok(())
    })
    .await
    .map_err(|_| TransportError::ConnectTimeout("proxy CONNECT timed out".into()))?
}

pub(super) fn check_http_proxy_response(resp: RawResponse) -> Result<RawResponse, TransportError> {
    if resp.status == http::StatusCode::PROXY_AUTHENTICATION_REQUIRED {
        return Err(TransportError::ProxyConfig(
            "HTTP proxy requires authentication (HTTP 407)".to_string(),
        ));
    }
    Ok(resp)
}
