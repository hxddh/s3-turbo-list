//! Leaf low-level utilities (hex lookup tables, IPv6/host-port splitting,
//! directory fsync, and SWAR common-prefix scanning) with zero internal module
//! dependencies.

// ── Shared hex & host-port utilities ───────────────────────

pub(crate) const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";
pub(crate) const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";

pub(crate) const HEX_LOWER_PAIRS: [[u8; 2]; 256] = {
    let mut t = [[0u8; 2]; 256];
    let mut i = 0usize;
    while i < 256 {
        t[i] = [HEX_LOWER[i >> 4], HEX_LOWER[i & 0x0f]];
        i += 1;
    }
    t
};

pub(crate) const HEX_DECODE: [u8; 256] = {
    let mut t = [0xFFu8; 256];
    let mut i = 0u8;
    while i < 10 {
        t[(b'0' + i) as usize] = i;
        i += 1;
    }
    let mut j = 0u8;
    while j < 6 {
        t[(b'a' + j) as usize] = 10 + j;
        t[(b'A' + j) as usize] = 10 + j;
        j += 1;
    }
    t
};

#[inline]
pub(crate) fn hex_nibble(b: u8) -> Option<u8> {
    let v = HEX_DECODE[b as usize];
    (v != 0xFF).then_some(v)
}

#[inline]
pub(crate) fn encode_lower_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        let pair = HEX_LOWER_PAIRS[b as usize];
        out.push(pair[0] as char);
        out.push(pair[1] as char);
    }
    out
}

/// Strip surrounding IPv6 brackets (`"[::1]"` -> `"::1"`), leaving other hosts untouched.
#[inline]
pub(crate) fn strip_ipv6_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host)
}

/// Split a `[ipv6][:port]` or `host[:port]` authority hostport into
/// `(host_without_brackets, optional_port_str, was_bracketed)`.
#[inline]
pub(crate) fn split_bracketed_host_port(
    hostport: &str,
) -> Result<(&str, Option<&str>, bool), &'static str> {
    if let Some(after_open) = hostport.strip_prefix('[') {
        let close = after_open
            .find(']')
            .ok_or("endpoint IPv6 host is missing closing ']'")?;
        let host = &after_open[..close];
        let tail = &after_open[close + 1..];
        let port = if tail.is_empty() {
            None
        } else {
            Some(
                tail.strip_prefix(':')
                    .ok_or("endpoint IPv6 host has unexpected trailing characters")?,
            )
        };
        Ok((host, port, true))
    } else if let Some((host, port)) = hostport.split_once(':') {
        Ok((host, Some(port), false))
    } else {
        Ok((hostport, None, false))
    }
}

/// fsync a directory so a rename or removal inside it is durable. A no-op
/// where directories cannot be opened for syncing (Windows).
pub fn sync_dir(dir: &std::path::Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        std::fs::File::open(dir)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

/// Word-wise `u64` SWAR common prefix length between two byte slices, shared
/// across Parquet `DELTA_BYTE_ARRAY` key encoding and unaligned diff LCP skip.
#[inline]
pub(crate) fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    let len = a.len().min(b.len());
    let mut i = 0;
    while i + 8 <= len {
        let wa = u64::from_ne_bytes(a[i..i + 8].try_into().unwrap());
        let wb = u64::from_ne_bytes(b[i..i + 8].try_into().unwrap());
        let diff = wa ^ wb;
        if diff != 0 {
            #[cfg(target_endian = "little")]
            let tz = (diff.trailing_zeros() >> 3) as usize;
            #[cfg(target_endian = "big")]
            let tz = (diff.leading_zeros() >> 3) as usize;
            return i + tz;
        }
        i += 8;
    }
    while i < len && a[i] == b[i] {
        i += 1;
    }
    i
}
