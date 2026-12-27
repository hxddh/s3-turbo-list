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

#[inline]
fn bytes_eq_swar(a: &[u8], b: &[u8], mut i: usize) -> bool {
    let len = a.len();
    while i + 8 <= len {
        let wa = u64::from_ne_bytes(a[i..i + 8].try_into().unwrap());
        let wb = u64::from_ne_bytes(b[i..i + 8].try_into().unwrap());
        if wa != wb {
            return false;
        }
        i += 8;
    }
    while i < len {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn bytes_eq_avx2(a: &[u8], b: &[u8]) -> bool {
    use std::arch::x86_64::{
        __m256i, _mm256_and_si256, _mm256_cmpeq_epi8, _mm256_loadu_si256, _mm256_movemask_epi8,
    };
    let len = a.len();
    let ap = a.as_ptr();
    let bp = b.as_ptr();
    let mut i = 0usize;
    while i + 128 <= len {
        let e0 = unsafe {
            _mm256_cmpeq_epi8(
                _mm256_loadu_si256(ap.add(i) as *const __m256i),
                _mm256_loadu_si256(bp.add(i) as *const __m256i),
            )
        };
        let e1 = unsafe {
            _mm256_cmpeq_epi8(
                _mm256_loadu_si256(ap.add(i + 32) as *const __m256i),
                _mm256_loadu_si256(bp.add(i + 32) as *const __m256i),
            )
        };
        let e2 = unsafe {
            _mm256_cmpeq_epi8(
                _mm256_loadu_si256(ap.add(i + 64) as *const __m256i),
                _mm256_loadu_si256(bp.add(i + 64) as *const __m256i),
            )
        };
        let e3 = unsafe {
            _mm256_cmpeq_epi8(
                _mm256_loadu_si256(ap.add(i + 96) as *const __m256i),
                _mm256_loadu_si256(bp.add(i + 96) as *const __m256i),
            )
        };
        let all = _mm256_and_si256(_mm256_and_si256(e0, e1), _mm256_and_si256(e2, e3));
        if _mm256_movemask_epi8(all) != -1i32 {
            return false;
        }
        i += 128;
    }
    while i + 32 <= len {
        let eq = unsafe {
            _mm256_cmpeq_epi8(
                _mm256_loadu_si256(ap.add(i) as *const __m256i),
                _mm256_loadu_si256(bp.add(i) as *const __m256i),
            )
        };
        if _mm256_movemask_epi8(eq) != -1i32 {
            return false;
        }
        i += 32;
    }
    bytes_eq_swar(a, b, i)
}

#[cfg(target_arch = "aarch64")]
fn bytes_eq_neon(a: &[u8], b: &[u8]) -> bool {
    use std::arch::aarch64::{vandq_u8, vceqq_u8, vld1q_u8, vminvq_u8};
    let len = a.len();
    let ap = a.as_ptr();
    let bp = b.as_ptr();
    let mut i = 0usize;
    while i + 64 <= len {
        let all_eq = unsafe {
            let e0 = vceqq_u8(vld1q_u8(ap.add(i)), vld1q_u8(bp.add(i)));
            let e1 = vceqq_u8(vld1q_u8(ap.add(i + 16)), vld1q_u8(bp.add(i + 16)));
            let e2 = vceqq_u8(vld1q_u8(ap.add(i + 32)), vld1q_u8(bp.add(i + 32)));
            let e3 = vceqq_u8(vld1q_u8(ap.add(i + 48)), vld1q_u8(bp.add(i + 48)));
            vminvq_u8(vandq_u8(vandq_u8(e0, e1), vandq_u8(e2, e3))) == 0xFF
        };
        if !all_eq {
            return false;
        }
        i += 64;
    }
    while i + 16 <= len {
        let all_eq =
            unsafe { vminvq_u8(vceqq_u8(vld1q_u8(ap.add(i)), vld1q_u8(bp.add(i)))) == 0xFF };
        if !all_eq {
            return false;
        }
        i += 16;
    }
    bytes_eq_swar(a, b, i)
}

/// SIMD-accelerated (AVX2 / NEON / u64 SWAR) byte-slice equality. Replaces
/// static musl libc's 1-byte-at-a-time `memcmp` on hot page/arena fast paths.
#[inline]
pub(crate) fn bytes_eq_fast(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    #[cfg(target_arch = "x86_64")]
    {
        if a.len() >= 32 && std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: AVX2 support verified at runtime above; `a.len() == b.len()`.
            return unsafe { bytes_eq_avx2(a, b) };
        }
    }
    #[cfg(target_arch = "aarch64")]
    {
        if a.len() >= 16 {
            return bytes_eq_neon(a, b);
        }
    }
    bytes_eq_swar(a, b, 0)
}

/// # Safety
/// `T` must be a plain-old-data integer with no padding bytes.
#[inline]
unsafe fn pod_slice_eq_fast<T>(a: &[T], b: &[T]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let bytes = std::mem::size_of_val(a);
    let (ab, bb) = unsafe {
        (
            std::slice::from_raw_parts(a.as_ptr() as *const u8, bytes),
            std::slice::from_raw_parts(b.as_ptr() as *const u8, bytes),
        )
    };
    bytes_eq_fast(ab, bb)
}

#[inline]
pub(crate) fn u64_slice_eq_fast(a: &[u64], b: &[u64]) -> bool {
    // SAFETY: `u64` has no padding bytes.
    unsafe { pod_slice_eq_fast(a, b) }
}

#[inline]
pub(crate) fn i32_slice_eq_fast(a: &[i32], b: &[i32]) -> bool {
    // SAFETY: `i32` has no padding bytes.
    unsafe { pod_slice_eq_fast(a, b) }
}

#[inline]
pub(crate) fn u16_slice_eq_fast(a: &[u16], b: &[u16]) -> bool {
    // SAFETY: `u16` has no padding bytes.
    unsafe { pod_slice_eq_fast(a, b) }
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

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn scan_xml_leaf_ascii_avx2(bytes: &[u8], check_url: bool) -> Option<(bool, bool, bool)> {
    use std::arch::x86_64::{
        __m256i, _mm256_cmpeq_epi8, _mm256_loadu_si256, _mm256_min_epu8, _mm256_movemask_epi8,
        _mm256_or_si256, _mm256_set1_epi8, _mm256_setzero_si256,
    };
    let ctrl_max = _mm256_set1_epi8(0x1f);
    let rbr = _mm256_set1_epi8(b']' as i8);
    let amp = _mm256_set1_epi8(b'&' as i8);
    let pct = _mm256_set1_epi8(b'%' as i8);
    let plus = _mm256_set1_epi8(b'+' as i8);
    let mut acc_bad = _mm256_setzero_si256();
    let mut acc_rbr = _mm256_setzero_si256();
    let mut acc_amp = _mm256_setzero_si256();
    let mut acc_url = _mm256_setzero_si256();
    let mut i = 0usize;
    let len = bytes.len();
    while i + 32 <= len {
        let v = unsafe { _mm256_loadu_si256(bytes.as_ptr().add(i) as *const __m256i) };
        // Non-ASCII bytes have high bit set (checked by `_mm256_movemask_epi8(v)`);
        // control bytes `0x00..=0x1F` satisfy `min_epu8(v, 0x1F) == v`.
        let is_ctrl = _mm256_cmpeq_epi8(_mm256_min_epu8(v, ctrl_max), v);
        acc_bad = _mm256_or_si256(acc_bad, _mm256_or_si256(v, is_ctrl));
        acc_rbr = _mm256_or_si256(acc_rbr, _mm256_cmpeq_epi8(v, rbr));
        acc_amp = _mm256_or_si256(acc_amp, _mm256_cmpeq_epi8(v, amp));
        if check_url {
            let u = _mm256_or_si256(_mm256_cmpeq_epi8(v, pct), _mm256_cmpeq_epi8(v, plus));
            acc_url = _mm256_or_si256(acc_url, u);
        }
        i += 32;
    }
    if _mm256_movemask_epi8(acc_bad) != 0 {
        return None;
    }
    let mut has_rbr = _mm256_movemask_epi8(acc_rbr) != 0;
    let mut has_amp = _mm256_movemask_epi8(acc_amp) != 0;
    let mut has_url = check_url && _mm256_movemask_epi8(acc_url) != 0;
    for &b in &bytes[i..] {
        if !(0x20..0x80).contains(&b) {
            return None;
        }
        has_rbr |= b == b']';
        has_amp |= b == b'&';
        if check_url {
            has_url |= b == b'%' || b == b'+';
        }
    }
    Some((has_rbr, has_amp, has_url))
}

#[cfg(target_arch = "aarch64")]
fn scan_xml_leaf_ascii_neon(bytes: &[u8], check_url: bool) -> Option<(bool, bool, bool)> {
    use std::arch::aarch64::{
        vceqq_u8, vcgeq_u8, vcltq_u8, vdupq_n_u8, vld1q_u8, vmaxvq_u8, vorrq_u8,
    };
    let mut i = 0usize;
    let len = bytes.len();
    let (mut has_rbr, mut has_amp, mut has_url) = (false, false, false);
    unsafe {
        let ctrl_lim = vdupq_n_u8(0x20);
        let ascii_lim = vdupq_n_u8(0x80);
        let rbr = vdupq_n_u8(b']');
        let amp = vdupq_n_u8(b'&');
        let pct = vdupq_n_u8(b'%');
        let plus = vdupq_n_u8(b'+');
        let mut acc_bad = vdupq_n_u8(0);
        let mut acc_rbr = vdupq_n_u8(0);
        let mut acc_amp = vdupq_n_u8(0);
        let mut acc_url = vdupq_n_u8(0);
        while i + 16 <= len {
            let v = vld1q_u8(bytes.as_ptr().add(i));
            acc_bad = vorrq_u8(
                acc_bad,
                vorrq_u8(vcltq_u8(v, ctrl_lim), vcgeq_u8(v, ascii_lim)),
            );
            acc_rbr = vorrq_u8(acc_rbr, vceqq_u8(v, rbr));
            acc_amp = vorrq_u8(acc_amp, vceqq_u8(v, amp));
            if check_url {
                acc_url = vorrq_u8(acc_url, vorrq_u8(vceqq_u8(v, pct), vceqq_u8(v, plus)));
            }
            i += 16;
        }
        if vmaxvq_u8(acc_bad) != 0 {
            return None;
        }
        has_rbr = vmaxvq_u8(acc_rbr) != 0;
        has_amp = vmaxvq_u8(acc_amp) != 0;
        has_url = check_url && vmaxvq_u8(acc_url) != 0;
    }
    for &b in &bytes[i..] {
        if !(0x20..0x80).contains(&b) {
            return None;
        }
        has_rbr |= b == b']';
        has_amp |= b == b'&';
        if check_url {
            has_url |= b == b'%' || b == b'+';
        }
    }
    Some((has_rbr, has_amp, has_url))
}

#[inline]
fn scan_xml_leaf_ascii_swar(bytes: &[u8], check_url: bool) -> Option<(bool, bool, bool)> {
    const LOW_ONES: u64 = 0x0101_0101_0101_0101;
    const HIGH_BITS: u64 = 0x8080_8080_8080_8080;
    let mut non_clean = 0u64;
    let mut rbracket = 0u64;
    let mut amp = 0u64;
    let mut url = 0u64;
    let (chunks, remainder) = bytes.as_chunks::<8>();
    for &ch in chunks {
        let w = u64::from_ne_bytes(ch);
        non_clean |= (w | w.wrapping_sub(0x2020_2020_2020_2020)) & HIGH_BITS;
        let xr = w ^ 0x5d5d_5d5d_5d5d_5d5d;
        rbracket |= xr.wrapping_sub(LOW_ONES) & !xr & HIGH_BITS;
        let xa = w ^ 0x2626_2626_2626_2626;
        amp |= xa.wrapping_sub(LOW_ONES) & !xa & HIGH_BITS;
        if check_url {
            let xp = w ^ 0x2525_2525_2525_2525;
            let xpl = w ^ 0x2b2b_2b2b_2b2b_2b2b;
            url |= (xp.wrapping_sub(LOW_ONES) & !xp & HIGH_BITS)
                | (xpl.wrapping_sub(LOW_ONES) & !xpl & HIGH_BITS);
        }
    }
    let mut rem_rbr = false;
    let mut rem_amp = false;
    let mut rem_url = false;
    for &b in remainder {
        if !(0x20..0x80).contains(&b) {
            return None;
        }
        rem_rbr |= b == b']';
        rem_amp |= b == b'&';
        if check_url {
            rem_url |= b == b'%' || b == b'+';
        }
    }
    if non_clean != 0 {
        return None;
    }
    Some((
        rbracket != 0 || rem_rbr,
        amp != 0 || rem_amp,
        check_url && (url != 0 || rem_url),
    ))
}

/// SIMD-accelerated (AVX2 / NEON / u64 SWAR) printable-ASCII XML leaf scanner.
/// Returns `Some((has_rbracket, has_amp, has_url_escape))` when every byte is
/// in `0x20..=0x7F`, or `None` when non-ASCII/control bytes require full UTF-8 validation.
#[inline]
pub(crate) fn scan_xml_leaf_ascii(bytes: &[u8], check_url: bool) -> Option<(bool, bool, bool)> {
    #[cfg(target_arch = "x86_64")]
    {
        if bytes.len() >= 32 && std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: AVX2 support verified at runtime above.
            return unsafe { scan_xml_leaf_ascii_avx2(bytes, check_url) };
        }
    }
    #[cfg(target_arch = "aarch64")]
    {
        if bytes.len() >= 16 {
            return scan_xml_leaf_ascii_neon(bytes, check_url);
        }
    }
    scan_xml_leaf_ascii_swar(bytes, check_url)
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
    let xe = w ^ 0xe2e2_e2e2_e2e2_e2e2;
    let has_e2 = xe.wrapping_sub(LOW_ONES) & !xe & HIGH_BITS;
    (has_ctrl | has_quote | has_slash | has_e2) != 0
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
        if b < 0x20 || b == b'"' || b == b'\\' || b == 0xe2 {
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
    let lead_e2 = _mm256_set1_epi8(0xe2u8 as i8);
    let mut i = 0usize;
    let len = bytes.len();
    while i + 32 <= len {
        let v = unsafe { _mm256_loadu_si256(bytes.as_ptr().add(i) as *const __m256i) };
        let is_ctrl = _mm256_cmpeq_epi8(_mm256_min_epu8(v, ctrl_max), v);
        let is_quote = _mm256_cmpeq_epi8(v, quote);
        let is_slash = _mm256_cmpeq_epi8(v, slash);
        let is_e2 = _mm256_cmpeq_epi8(v, lead_e2);
        let hit = _mm256_or_si256(
            _mm256_or_si256(is_ctrl, is_quote),
            _mm256_or_si256(is_slash, is_e2),
        );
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
        let lead_e2 = vdupq_n_u8(0xe2);
        while i + 16 <= len {
            let v = vld1q_u8(bytes.as_ptr().add(i));
            let hit = vorrq_u8(
                vorrq_u8(vcltq_u8(v, ctrl_lim), vceqq_u8(v, quote)),
                vorrq_u8(vceqq_u8(v, slash), vceqq_u8(v, lead_e2)),
            );
            if vmaxvq_u8(hit) != 0 {
                return true;
            }
            i += 16;
        }
    }
    json_needs_escape_swar(&bytes[i..])
}

/// SIMD-accelerated JSON string escape predicate (`< 0x20`, `"`, `\`, or `0xE2`
/// lead byte for Unicode line/paragraph separators `U+2028`/`U+2029`).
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

/// RFC 1321 MD5 digest (used only for S3 multipart ETag verification).
pub(crate) fn md5_digest(data: &[u8]) -> [u8; 16] {
    #[rustfmt::skip]
    const K: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613, 0xfd469501,
        0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821,
        0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
        0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed, 0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a,
        0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70,
        0x289b7ec6, 0xeaa127fa, 0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
        0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
    ];
    const S: [[u32; 4]; 4] = [
        [7, 12, 17, 22],
        [5, 9, 14, 20],
        [4, 11, 16, 23],
        [6, 10, 15, 21],
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = Vec::with_capacity((data.len() + 9 + 63) & !63);
    msg.extend_from_slice(data);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());
    let (mut a0, mut b0, mut c0, mut d0) =
        (0x67452301u32, 0xefcdab89u32, 0x98badcfeu32, 0x10325476u32);
    for chunk in msg.as_chunks::<64>().0 {
        let mut m = [0u32; 16];
        for (i, w) in chunk.as_chunks::<4>().0.iter().enumerate() {
            m[i] = u32::from_le_bytes(*w);
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = match i >> 4 {
                0 => ((b & c) | (!b & d), i),
                1 => ((d & b) | (!d & c), (5 * i + 1) & 15),
                2 => (b ^ c ^ d, (3 * i + 5) & 15),
                _ => (c ^ (b | !d), (7 * i) & 15),
            };
            let tmp = d;
            d = c;
            c = b;
            b = b.wrapping_add(
                a.wrapping_add(f)
                    .wrapping_add(K[i])
                    .wrapping_add(m[g])
                    .rotate_left(S[i >> 4][i & 3]),
            );
            a = tmp;
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }
    let mut out = [0u8; 16];
    out[0..4].copy_from_slice(&a0.to_le_bytes());
    out[4..8].copy_from_slice(&b0.to_le_bytes());
    out[8..12].copy_from_slice(&c0.to_le_bytes());
    out[12..16].copy_from_slice(&d0.to_le_bytes());
    out
}

/// Compute the standard S3 multipart ETag (`"<hex(md5(concat(part_md5s)))>-<parts>"`)
/// from uploaded part ETags, returning `None` if empty or any part ETag is not 32-hex MD5.
pub(crate) fn s3_multipart_etag(part_etags: &[&str]) -> Option<String> {
    if part_etags.is_empty() {
        return None;
    }
    let mut raw = Vec::with_capacity(part_etags.len() * 16);
    for etag in part_etags {
        let hex = etag.trim().trim_matches('"').as_bytes();
        if hex.len() != 32 {
            return None;
        }
        for pair in hex.as_chunks::<2>().0 {
            raw.push((hex_nibble(pair[0])? << 4) | hex_nibble(pair[1])?);
        }
    }
    let digest = encode_md5_hex_32(&md5_digest(&raw));
    let hex = std::str::from_utf8(&digest).ok()?;
    Some(format!("\"{hex}-{}\"", part_etags.len()))
}

#[cfg(test)]
#[path = "utils_tests.rs"]
mod tests;
