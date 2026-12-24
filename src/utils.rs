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

/// Word-wise `u64` SWAR common prefix length between two byte slices.
#[inline]
fn common_prefix_len_swar(a: &[u8], b: &[u8], mut i: usize) -> usize {
    let len = a.len().min(b.len());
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

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn common_prefix_len_avx2(a: &[u8], b: &[u8]) -> usize {
    use std::arch::x86_64::{__m256i, _mm256_cmpeq_epi8, _mm256_loadu_si256, _mm256_movemask_epi8};
    let len = a.len().min(b.len());
    let mut i = 0usize;
    while i + 32 <= len {
        let va = unsafe { _mm256_loadu_si256(a.as_ptr().add(i) as *const __m256i) };
        let vb = unsafe { _mm256_loadu_si256(b.as_ptr().add(i) as *const __m256i) };
        let mask = _mm256_movemask_epi8(_mm256_cmpeq_epi8(va, vb)) as u32;
        if mask != u32::MAX {
            return i + (!mask).trailing_zeros() as usize;
        }
        i += 32;
    }
    common_prefix_len_swar(a, b, i)
}

#[cfg(target_arch = "aarch64")]
fn common_prefix_len_neon(a: &[u8], b: &[u8]) -> usize {
    use std::arch::aarch64::{vceqq_u8, vld1q_u8, vminvq_u8};
    let len = a.len().min(b.len());
    let mut i = 0usize;
    while i + 16 <= len {
        // SAFETY: `i + 16 <= len <= a.len()` and `<= b.len()`, and NEON is
        // baseline on all aarch64 targets.
        let all_eq = unsafe {
            let va = vld1q_u8(a.as_ptr().add(i));
            let vb = vld1q_u8(b.as_ptr().add(i));
            vminvq_u8(vceqq_u8(va, vb)) == 0xFF
        };
        if !all_eq {
            break;
        }
        i += 16;
    }
    common_prefix_len_swar(a, b, i)
}

/// SIMD-accelerated (AVX2 / NEON / u64 SWAR) common prefix length between two
/// byte slices, shared across Parquet `DELTA_BYTE_ARRAY`, key sorting, and diff
/// LCP skip. Eliminates static musl libc scalar `memcmp` overhead on hot paths.
#[inline]
pub(crate) fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    #[cfg(target_arch = "x86_64")]
    {
        if a.len().min(b.len()) >= 64 && std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: AVX2 support verified at runtime above.
            return unsafe { common_prefix_len_avx2(a, b) };
        }
    }
    #[cfg(target_arch = "aarch64")]
    {
        if a.len().min(b.len()) >= 16 {
            return common_prefix_len_neon(a, b);
        }
    }
    common_prefix_len_swar(a, b, 0)
}

/// Fast lexicographical byte-slice comparison backed by [`common_prefix_len`],
/// avoiding musl libc's byte-by-byte `memcmp` in XML/Parquet/diff hot loops.
#[inline]
pub(crate) fn bytes_cmp_fast(a: &[u8], b: &[u8]) -> std::cmp::Ordering {
    let p = common_prefix_len(a, b);
    if p < a.len() && p < b.len() {
        a[p].cmp(&b[p])
    } else {
        a.len().cmp(&b.len())
    }
}

/// SWAR 8-byte check: returns `true` iff any byte in `w` is `< 0x20`, `"` (`0x22`),
/// or `\` (`0x5C`). Valid multi-byte UTF-8 (`>= 0x80`) never triggers a false positive.
#[inline]
fn word_needs_json_escape(w: u64) -> bool {
    const LOW_ONES: u64 = 0x0101_0101_0101_0101;
    const HIGH_BITS: u64 = 0x8080_8080_8080_8080;
    let has_ctrl = (!w & w.wrapping_sub(0x2020_2020_2020_2020)) & HIGH_BITS;
    let xq = w ^ 0x2222_2222_2222_2222;
    let has_quote = xq.wrapping_sub(LOW_ONES) & !xq & HIGH_BITS;
    let xs = w ^ 0x5c5c_5c5c_5c5c_5c5c;
    let has_slash = xs.wrapping_sub(LOW_ONES) & !xs & HIGH_BITS;
    (has_ctrl | has_quote | has_slash) != 0
}

#[inline]
fn json_needs_escape_swar(bytes: &[u8]) -> bool {
    let (chunks, remainder) = bytes.as_chunks::<8>();
    for &ch in chunks {
        if word_needs_json_escape(u64::from_ne_bytes(ch)) {
            return true;
        }
    }
    for &b in remainder {
        if b < 0x20 || b == b'"' || b == b'\\' {
            return true;
        }
    }
    false
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn json_needs_escape_avx2(bytes: &[u8]) -> bool {
    use std::arch::x86_64::{
        __m256i, _mm256_cmpeq_epi8, _mm256_loadu_si256, _mm256_min_epu8, _mm256_movemask_epi8,
        _mm256_or_si256, _mm256_set1_epi8,
    };
    let ctrl_max = _mm256_set1_epi8(0x1f);
    let quote = _mm256_set1_epi8(b'"' as i8);
    let slash = _mm256_set1_epi8(b'\\' as i8);
    let mut i = 0usize;
    let len = bytes.len();
    while i + 32 <= len {
        let v = unsafe { _mm256_loadu_si256(bytes.as_ptr().add(i) as *const __m256i) };
        let is_ctrl = _mm256_cmpeq_epi8(_mm256_min_epu8(v, ctrl_max), v);
        let is_quote = _mm256_cmpeq_epi8(v, quote);
        let is_slash = _mm256_cmpeq_epi8(v, slash);
        let hit = _mm256_or_si256(_mm256_or_si256(is_ctrl, is_quote), is_slash);
        if _mm256_movemask_epi8(hit) != 0 {
            return true;
        }
        i += 32;
    }
    json_needs_escape_swar(&bytes[i..])
}

#[cfg(target_arch = "aarch64")]
fn json_needs_escape_neon(bytes: &[u8]) -> bool {
    use std::arch::aarch64::{vceqq_u8, vcltq_u8, vdupq_n_u8, vld1q_u8, vmaxvq_u8, vorrq_u8};
    let mut i = 0usize;
    let len = bytes.len();
    unsafe {
        let ctrl_lim = vdupq_n_u8(0x20);
        let quote = vdupq_n_u8(b'"');
        let slash = vdupq_n_u8(b'\\');
        while i + 16 <= len {
            let v = vld1q_u8(bytes.as_ptr().add(i));
            let hit = vorrq_u8(
                vorrq_u8(vcltq_u8(v, ctrl_lim), vceqq_u8(v, quote)),
                vceqq_u8(v, slash),
            );
            if vmaxvq_u8(hit) != 0 {
                return true;
            }
            i += 16;
        }
    }
    json_needs_escape_swar(&bytes[i..])
}

/// SIMD-accelerated JSON string escape predicate (`< 0x20`, `"` or `\`).
#[inline]
pub(crate) fn json_needs_escape(bytes: &[u8]) -> bool {
    #[cfg(target_arch = "x86_64")]
    {
        if bytes.len() >= 32 && std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: AVX2 support verified at runtime above.
            return unsafe { json_needs_escape_avx2(bytes) };
        }
    }
    #[cfg(target_arch = "aarch64")]
    {
        if bytes.len() >= 16 {
            return json_needs_escape_neon(bytes);
        }
    }
    json_needs_escape_swar(bytes)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "ssse3")]
unsafe fn encode_md5_hex_32_ssse3(md5: &[u8; 16]) -> [u8; 32] {
    use std::arch::x86_64::{
        __m128i, _mm_and_si128, _mm_loadu_si128, _mm_set1_epi8, _mm_shuffle_epi8, _mm_srli_epi16,
        _mm_storeu_si128, _mm_unpackhi_epi8, _mm_unpacklo_epi8,
    };
    let mut out = [0u8; 32];
    unsafe {
        let v = _mm_loadu_si128(md5.as_ptr() as *const __m128i);
        let mask = _mm_set1_epi8(0x0f);
        let hi = _mm_and_si128(_mm_srli_epi16(v, 4), mask);
        let lo = _mm_and_si128(v, mask);
        let lut = _mm_loadu_si128(HEX_LOWER.as_ptr() as *const __m128i);
        let hi_hex = _mm_shuffle_epi8(lut, hi);
        let lo_hex = _mm_shuffle_epi8(lut, lo);
        let first = _mm_unpacklo_epi8(hi_hex, lo_hex);
        let second = _mm_unpackhi_epi8(hi_hex, lo_hex);
        _mm_storeu_si128(out.as_mut_ptr() as *mut __m128i, first);
        _mm_storeu_si128(out.as_mut_ptr().add(16) as *mut __m128i, second);
    }
    out
}

#[cfg(target_arch = "aarch64")]
fn encode_md5_hex_32_neon(md5: &[u8; 16]) -> [u8; 32] {
    use std::arch::aarch64::{
        uint8x16x2_t, vandq_u8, vdupq_n_u8, vld1q_u8, vqtbl1q_u8, vshrq_n_u8, vst2q_u8,
    };
    let mut out = [0u8; 32];
    unsafe {
        let v = vld1q_u8(md5.as_ptr());
        let hi = vshrq_n_u8(v, 4);
        let lo = vandq_u8(v, vdupq_n_u8(0x0f));
        let lut = vld1q_u8(HEX_LOWER.as_ptr());
        let hi_hex = vqtbl1q_u8(lut, hi);
        let lo_hex = vqtbl1q_u8(lut, lo);
        vst2q_u8(out.as_mut_ptr(), uint8x16x2_t(hi_hex, lo_hex));
    }
    out
}

/// Convert a 16-byte binary MD5 digest to 32 lowercase ASCII hex bytes using
/// SSSE3 `pshufb` / NEON `vqtbl1q_u8` when available.
#[inline]
pub(crate) fn encode_md5_hex_32(md5: &[u8; 16]) -> [u8; 32] {
    #[cfg(target_arch = "x86_64")]
    {
        if std::arch::is_x86_feature_detected!("ssse3") {
            // SAFETY: SSSE3 support verified at runtime above.
            return unsafe { encode_md5_hex_32_ssse3(md5) };
        }
    }
    #[cfg(target_arch = "aarch64")]
    {
        return encode_md5_hex_32_neon(md5);
    }
    #[cfg(not(target_arch = "aarch64"))]
    {
        let mut out = [0u8; 32];
        for (i, &b) in md5.iter().enumerate() {
            let pair = HEX_LOWER_PAIRS[b as usize];
            out[i * 2] = pair[0];
            out[i * 2 + 1] = pair[1];
        }
        out
    }
}

#[cfg(test)]
#[path = "utils_tests.rs"]
mod tests;
