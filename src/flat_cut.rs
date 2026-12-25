// ── Flat key-range cut search ──────────────────────────────
//
// A flat namespace (no CommonPrefix structure) is partitioned with single-key
// probes: `probe(start_after)` issues a max-keys=1 ListObjectsV2 under the
// listing prefix and returns the first real key strictly after `start_after`.
// A cut is always the key such a probe *returns*, so every boundary is an
// observed key; the synthetic `start_after` candidate only steers where it
// lands.
//
// Candidates come from the first position where the range's low key and its
// high end differ — the exclusive end bound, or, for an open-ended range, a
// near-maximal key discovered with probes.  A maximal digit run at that
// position is treated as a number (so `obj-000000001.snappy.parquet` ..
// `obj-000199000.snappy.parquet` is cut at `obj-000099500`), other
// alphanumerics by a midpoint over the alphabet the keys use (hex keys split
// within `0-9a-f`), anything else by code point, and the candidate is
// truncated right after the differing position: a long constant suffix plays
// no part in where the cut lands.
//
// Used by startup flat bisection (auto_hints) and runtime flat splitting
// (tasks_s3).  Nothing here runs on the listing hot path.

use std::future::Future;

/// Probes one search round issues concurrently.
const PROBE_FANOUT: usize = 8;
/// Rounds per k-ary search.  With `PROBE_FANOUT` points per round, four rounds
/// resolve a position among ~2400 key characters, and an ASCII character exactly.
const SEARCH_MAX_ROUNDS: usize = 4;
/// Character positions refined, from the first differing one, when estimating
/// an open range's high key.  Three decimal digits put a numeric cut within
/// ~1% of the true middle.
const HIGH_REFINE_POSITIONS: usize = 3;
/// Longest digit run treated as one number (fits in u128).
const MAX_DIGITS: usize = 38;
/// Stand-in for "the key ended here" when a range's low key is a prefix of
/// its high key: just below the printable characters.
const FLOOR_CODE_POINT: u32 = 0x1F;
/// Highest printable ASCII character; the search ceiling for ASCII positions.
const ASCII_CEILING: u32 = 0x7E;

/// Result of one cut search.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct FlatCut {
    /// A real key strictly inside the range, or `None` when the range has no
    /// key to cut at.
    pub cut: Option<String>,
    /// A near-maximal real key of the range discovered along the way, if the
    /// search had to estimate the range's high end.  Callers keep it so later
    /// open-ended ranges skip the estimate.
    pub high: Option<String>,
}

// ── Candidate generation (pure) ────────────────────────────

/// Highest dense index for Unicode scalar values after collapsing the UTF-16
/// surrogate gap (`0xD800..=0xDFFF`, 2,048 code points).
const UNICODE_DENSE_MAX: u32 = (char::MAX as u32) - 0x800;

/// Map a Unicode scalar value to a contiguous order-preserving dense index
/// skipping the UTF-16 surrogate gap (`0xD800..=0xDFFF`).
#[inline]
fn char_to_dense(c: char) -> u32 {
    let n = c as u32;
    if n >= 0xE000 { n - 0x800 } else { n }
}

/// Inverse of [`char_to_dense`]; returns `None` if `idx > UNICODE_DENSE_MAX`.
#[inline]
fn dense_to_char(idx: u32) -> Option<char> {
    if idx > UNICODE_DENSE_MAX {
        return None;
    }
    let raw = if idx >= 0xD800 { idx + 0x800 } else { idx };
    char::from_u32(raw)
}

/// Surrogate-safe Unicode scalar value strictly at fraction `num / den` of `(lo_c, hi_c)`.
fn code_point_fraction(lo_c: Option<char>, hi_c: char, num: u64, den: u64) -> Option<char> {
    let a = u64::from(lo_c.map_or(FLOOR_CODE_POINT, char_to_dense));
    let b = u64::from(char_to_dense(hi_c));
    let span = b.checked_sub(a)?;
    if span <= 1 || den == 0 {
        return None;
    }
    let m = a + (span * num) / den;
    if m <= a || m >= b {
        return None;
    }
    dense_to_char(m as u32)
}

/// The character after `c` in code-point order, skipping surrogates.
fn next_char(c: char) -> Option<char> {
    match c as u32 {
        0xD7FF => Some('\u{E000}'),
        n => char::from_u32(n + 1),
    }
}

/// `key[..pos]` followed by the character after `key`'s character at `pos`:
/// the smallest string above every key that shares `key[..=pos]`.
fn bump_at(key: &str, pos: usize) -> Option<String> {
    let c = key.get(pos..)?.chars().next()?;
    let mut bumped = String::with_capacity(pos + 4);
    bumped.push_str(&key[..pos]);
    bumped.push(next_char(c)?);
    Some(bumped)
}

/// Longest alphanumeric run read from each key when inferring an alphabet.
const ALPHABET_SAMPLE: usize = 32;
/// Most positions a radix midpoint spans (62^6 fits comfortably in u64).
const RADIX_MAX_POSITIONS: usize = 6;

/// Leading ASCII-alphanumeric run of `s`, capped at `ALPHABET_SAMPLE` chars.
fn alnum_run(s: &str) -> &str {
    let len = s
        .bytes()
        .take(ALPHABET_SAMPLE)
        .take_while(u8::is_ascii_alphanumeric)
        .count();
    &s[..len]
}

/// The alphabet two alphanumeric tails are written in, inferred from the
/// tails themselves: every digit if either uses a digit, and for each letter
/// case `a`/`A` up to the largest letter either uses.  Hex keys therefore get
/// `0-9a-f`, not the 62 alphanumerics, and a midpoint over it lands where
/// such keys actually are (`0…`/`f…` splits at `7`, not at `K`).
fn infer_alphabet(lo_run: &str, hi_run: &str) -> Vec<u8> {
    infer_alphabet_from_bytes(lo_run.bytes().chain(hi_run.bytes()))
}

fn infer_alphabet_from_bytes(used: impl Iterator<Item = u8>) -> Vec<u8> {
    let (mut digits, mut max_upper, mut max_lower) = (false, None::<u8>, None::<u8>);
    for b in used {
        match b {
            b'0'..=b'9' => digits = true,
            b'A'..=b'Z' => max_upper = max_upper.max(Some(b)),
            b'a'..=b'z' => max_lower = max_lower.max(Some(b)),
            _ => {}
        }
    }
    // Letters seen only up to `f` (or `F`), in one case, alongside digits: hex,
    // whose largest digits two short tails often do not show (a UUID page's
    // ends share their leading digits). Requiring digits avoids turning pure
    // alphabetic words like `bad`..`cab` into hex.
    match (max_lower, max_upper) {
        (Some(top), None) if digits && top <= b'f' => max_lower = Some(b'f'),
        (None, Some(top)) if digits && top <= b'F' => max_upper = Some(b'F'),
        _ => {}
    }
    let mut alphabet: Vec<u8> = Vec::new();
    if digits {
        alphabet.extend(b'0'..=b'9');
    }
    if let Some(top) = max_upper {
        alphabet.extend(b'A'..=top);
    }
    if let Some(top) = max_lower {
        alphabet.extend(b'a'..=top);
    }
    alphabet
}

/// Structural key-space delimiters used across flat and hierarchical schemas
/// (Hive `dt=YYYY-MM-DD-HH`, UUIDs, dot/colon/underscore-separated tokens).
#[inline]
fn is_structural_sep(b: u8) -> bool {
    matches!(b, b'/' | b'-' | b'_' | b'.' | b':' | b'=')
}

/// Locate a standard 36-byte `8-4-4-4-12` UUID slice in `b` containing `d`,
/// bounded on both ends by string boundaries or non-alphanumeric bytes (so
/// preceding prefixes like `2026-12-06-`, `db-`, `ca-`, or `DB-` are excluded).
fn uuid_containing(b: &[u8], d: usize) -> Option<&[u8]> {
    if !b.get(d).is_some_and(u8::is_ascii_hexdigit) {
        return None;
    }
    let g_start = d - b[..d]
        .iter()
        .rev()
        .take_while(|c| c.is_ascii_hexdigit())
        .count();
    let g_end = d + b[d..].iter().take_while(|c| c.is_ascii_hexdigit()).count();
    let g_len = g_end - g_start;
    let offsets: &[usize] = match g_len {
        8 => &[0],
        4 => &[9, 14, 19],
        12 => &[24],
        _ => return None,
    };
    for &off in offsets {
        let Some(u_start) = g_start.checked_sub(off) else {
            continue;
        };
        let u_end = u_start + 36;
        if u_end > b.len() {
            continue;
        }
        // Must not be fused directly to adjacent alphanumeric characters.
        if u_start > 0 && b[u_start - 1].is_ascii_alphanumeric() {
            continue;
        }
        if b.get(u_end).is_some_and(u8::is_ascii_alphanumeric) {
            continue;
        }
        let candidate = &b[u_start..u_end];
        let valid = candidate.iter().enumerate().all(|(i, c)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                *c == b'-'
            } else {
                c.is_ascii_hexdigit()
            }
        });
        if valid {
            return Some(candidate);
        }
    }
    None
}

/// Whether `key` reads as hex in one case at `d`, where a run's page ends
/// first differ, as UUIDs and hashes are written.  The token around `d` —
/// either a `-`-free hex group holding `d` that contains a letter
/// (`00a3f1b2…`), or a 36-byte UUID (`8-4-4-4-12`) containing `d` whose
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HexShape {
    Lower,
    Upper,
    /// Strictly bounded 36-byte `8-4-4-4-12` UUID whose hex digits happen to
    /// contain only `0-9` (no `a-f`/`A-F` letters in this single key).
    UuidAllDigits,
}

/// Whether `key` at differing byte `d` belongs to a hexadecimal group or a
/// 36-byte `8-4-4-4-12` UUID, and its letter case (if any letters are present).
fn hex_shape(key: &str, d: usize) -> Option<HexShape> {
    let b = key.as_bytes();
    if !b.get(d).is_some_and(u8::is_ascii_hexdigit) {
        return None;
    }
    let (is_uuid, slice) = if let Some(uuid) = uuid_containing(b, d) {
        (true, uuid)
    } else {
        let g_start = d - b[..d]
            .iter()
            .rev()
            .take_while(|c| c.is_ascii_hexdigit())
            .count();
        let g_end = d + b[d..].iter().take_while(|c| c.is_ascii_hexdigit()).count();
        if (g_start > 0 && b[g_start - 1].is_ascii_alphanumeric())
            || b.get(g_end).is_some_and(u8::is_ascii_alphanumeric)
        {
            return None;
        }
        let group = &b[g_start..g_end];
        if !group.iter().any(u8::is_ascii_alphabetic)
            || (!group.iter().any(u8::is_ascii_digit) && group.len() < 8)
        {
            return None;
        }
        (false, group)
    };
    let lower = slice.iter().any(u8::is_ascii_lowercase);
    let upper = slice.iter().any(u8::is_ascii_uppercase);
    match (lower, upper) {
        (true, false) => Some(HexShape::Lower),
        (false, true) => Some(HexShape::Upper),
        (false, false) if is_uuid => Some(HexShape::UuidAllDigits),
        _ => None,
    }
}

/// Combine two endpoint keys' hex shapes at differing byte `d`:
/// - `Some(false)` for lowercase hex, `Some(true)` for uppercase hex.
/// - A 36-byte `8-4-4-4-12` UUID whose digits happen to be all `0-9` adopts
///   its peer's case (or defaults to canonical RFC 4122/9562 lowercase hex
///   when both endpoints are all-digit UUIDs).
pub(crate) fn pair_hex_case(a: &str, b: &str, d: usize) -> Option<bool> {
    match (hex_shape(a, d)?, hex_shape(b, d)?) {
        (HexShape::Lower, HexShape::Lower | HexShape::UuidAllDigits)
        | (HexShape::UuidAllDigits, HexShape::Lower | HexShape::UuidAllDigits) => Some(false),
        (HexShape::Upper, HexShape::Upper | HexShape::UuidAllDigits)
        | (HexShape::UuidAllDigits, HexShape::Upper) => Some(true),
        _ => None,
    }
}

/// Midpoint of two alphanumeric tails read as base-R numbers over their
/// inferred alphabet, using as few leading positions as leave a value
/// strictly between them.  Adjacent leading characters (`9…`/`a…` in hex)
/// simply take one more position: `9c…`/`a0…` gives `9e`.
fn radix_midpoint(lo_tail: &str, hi_tail: &str) -> Option<String> {
    radix_fraction(lo_tail, hi_tail, 1, 2)
}

/// Interpolate `num/den` across two adjacent alphanumeric segments separated by
/// a shared structural delimiter (`-`, `/`, `_`, `.`, `:`, `=`), e.g. UUIDv7's
/// `0193c5a1-0000`..`0193c5a2-0000` or `shard-01-0000`..`shard-02-0000`, when
/// the leading segment alone is too narrow to resolve `den` steps.
fn two_segment_radix_fraction(lo: &str, hi: &str, d: usize, num: u64, den: u64) -> Option<String> {
    let lo_tail = &lo[d..];
    let hi_tail = &hi[d..];
    let (lo1, hi1) = (alnum_run(lo_tail), alnum_run(hi_tail));
    let w1 = lo1.len();
    if w1 == 0 || w1 != hi1.len() || w1 >= RADIX_MAX_POSITIONS {
        return None;
    }
    let sep = *lo_tail.as_bytes().get(w1)?;
    if hi_tail.as_bytes().get(w1) != Some(&sep) || !is_structural_sep(sep) {
        return None;
    }
    let lo2 = alnum_run(&lo_tail[w1 + 1..]);
    let hi2 = alnum_run(&hi_tail[w1 + 1..]);
    if lo2.is_empty() || hi2.is_empty() {
        return None;
    }
    let hex_case = pair_hex_case(lo, hi, d);
    // Require the second segment to look like a numeric/hex counter (not a
    // literal word suffix) so text extensions keep existing subtree behavior.
    let seg2_is_counter = hex_case.is_some()
        || (lo2.bytes().any(|b| b.is_ascii_digit()) && hi2.bytes().any(|b| b.is_ascii_digit()));
    if !seg2_is_counter {
        return None;
    }
    let hex_alpha = |upper: bool| -> Vec<u8> {
        if upper {
            (b'0'..=b'9').chain(b'A'..=b'F').collect()
        } else {
            (b'0'..=b'9').chain(b'a'..=b'f').collect()
        }
    };
    let alpha1 = match hex_case {
        Some(upper) => hex_alpha(upper),
        None => infer_alphabet(lo1, hi1),
    };
    let alpha2 = match hex_case {
        Some(upper) => hex_alpha(upper),
        None => infer_alphabet(lo2, hi2),
    };
    let (r1, r2) = (alpha1.len() as u128, alpha2.len() as u128);
    if r1 < 2 || r2 < 2 {
        return None;
    }
    let w2 = lo2.len().max(hi2.len()).min(RADIX_MAX_POSITIONS - w1);
    let idx = |alpha: &[u8], b: u8| alpha.binary_search(&b).map_or(0, |i| i as u128);
    let eval = |s1: &str, s2: &str| -> Option<u128> {
        let mut acc = 0u128;
        for b in s1.bytes() {
            acc = acc.checked_mul(r1)?.checked_add(idx(&alpha1, b))?;
        }
        let mut d2 = s2
            .bytes()
            .map(|b| idx(&alpha2, b))
            .chain(std::iter::repeat(0));
        for _ in 0..w2 {
            acc = acc.checked_mul(r2)?.checked_add(d2.next()?)?;
        }
        Some(acc)
    };
    let (a, b) = (eval(lo1, lo2)?, eval(hi1, hi2)?);
    let den128 = u128::from(den);
    let num128 = u128::from(num);
    if b < a.saturating_add(den128) {
        return None;
    }
    let mut mid = a + (b - a) / den128 * num128 + (b - a) % den128 * num128 / den128;
    if mid <= a || mid >= b {
        return None;
    }
    let mut out = vec![0u8; w1 + 1 + w2];
    for slot in out[w1 + 1..].iter_mut().rev() {
        *slot = alpha2[(mid % r2) as usize];
        mid /= r2;
    }
    out[w1] = sep;
    for slot in out[..w1].iter_mut().rev() {
        *slot = alpha1[(mid % r1) as usize];
        mid /= r1;
    }
    let tail = String::from_utf8(out).ok()?;
    let candidate = format!("{}{}", &lo[..d], tail);
    (candidate.as_str() > lo && candidate.as_str() < hi).then_some(candidate)
}

fn radix_fraction(lo_tail: &str, hi_tail: &str, num: u64, den: u64) -> Option<String> {
    let (lo_run, hi_run) = (alnum_run(lo_tail), alnum_run(hi_tail));
    if hi_run.is_empty() {
        return None;
    }
    let alphabet = infer_alphabet(lo_run, hi_run);
    let radix = alphabet.len() as u64;
    let index = |b: u8| alphabet.binary_search(&b).map_or(0, |i| i as u64);
    let value = |run: &str, positions: usize| -> u64 {
        let mut digits = run.bytes().map(index).chain(std::iter::repeat(0));
        (0..positions).fold(0u64, |acc, _| acc * radix + digits.next().unwrap_or(0))
    };
    // Do not pad alphanumeric digits past a trailing separator byte smaller than
    // `alphabet[0]` (e.g. `-`, `/`, `.` are all `< '0'`): extending `1-0000` to
    // `18` jumps past the entire `1-*` subtree.
    let lo_sep_smaller = lo_tail
        .as_bytes()
        .get(lo_run.len())
        .is_some_and(|&b| b < alphabet[0]);
    let max_positions = if lo_sep_smaller {
        lo_run.len().max(hi_run.len()).min(RADIX_MAX_POSITIONS)
    } else {
        RADIX_MAX_POSITIONS
    };
    for positions in 1..=max_positions {
        let (a, b) = (value(lo_run, positions), value(hi_run, positions));
        if b < a {
            return None;
        }
        // A plain midpoint takes the fewest positions; a finer fraction
        // resolves each step to ~1/16 so the cuts stay evenly spaced.
        let span = if den == 2 { 2 } else { den * 16 };
        if b >= a + span {
            let mut mid = a + (b - a) / den * num + (b - a) % den * num / den;
            let mut encoded = vec![0u8; positions];
            for slot in encoded.iter_mut().rev() {
                *slot = alphabet[(mid % radix) as usize];
                mid /= radix;
            }
            return String::from_utf8(encoded).ok();
        }
    }
    None
}

/// A character strictly between `lo` (`None`: the low key ended) and `hi`,
/// by code point, skipping surrogates.
fn code_point_mid(lo: Option<char>, hi: char) -> Option<char> {
    let a = lo.map_or(FLOOR_CODE_POINT, |c| c as u32);
    let b = hi as u32;
    if b <= a + 1 {
        return None;
    }
    let m = a + (b - a) / 2;
    let m = if (0xD800..=0xDFFF).contains(&m) {
        if a < 0xD7FF { 0xD7FF } else { 0xE000 }
    } else {
        m
    };
    char::from_u32(m).filter(|&c| lo.is_none_or(|l| c > l) && c < hi)
}

/// Digits of `key` starting at `start`.
fn digit_run(key: &str, start: usize) -> &str {
    let len = key.as_bytes()[start..]
        .iter()
        .take_while(|b| b.is_ascii_digit())
        .count();
    &key[start..start + len]
}

/// Midpoint of two digit runs read as equal-width numbers (the shorter one
/// right-padded with zeros, which preserves their lexicographic order).
/// `None` when no number lies strictly between them.
fn digit_midpoint(lo: &str, hi: &str) -> Option<String> {
    digit_fraction(lo, hi, 1, 2)
}

fn digit_fraction(lo: &str, hi: &str, num: u128, den: u128) -> Option<String> {
    let width = lo.len().max(hi.len()).min(MAX_DIGITS);
    let value = |run: &str| -> u128 {
        run.bytes()
            .chain(std::iter::repeat(b'0'))
            .take(width)
            .fold(0u128, |acc, b| acc * 10 + u128::from(b - b'0'))
    };
    let (a, b) = (value(lo), value(hi));
    if b < a.saturating_add(den) {
        return None;
    }
    Some(format!(
        "{:0width$}",
        a + (b - a) / den * num + (b - a) % den * num / den,
        width = width
    ))
}

/// A `start_after` candidate near the middle of `(lo, hi)`, strictly inside
/// it and truncated right after the first position where `lo` and `hi`
/// differ.  `None` when no string can be placed between them at that depth
/// (adjacent keys).
pub(crate) fn flat_cut_candidate(lo: &str, listing_prefix: &str, hi: &str) -> Option<String> {
    midpoint(lo, hi).filter(|c| c.starts_with(listing_prefix))
}

/// A candidate at fraction `num/den` of `(lo, hi)`, from a digit run or an
/// alphanumeric run at the first differing position (as `midpoint`), with
/// enough positions to resolve `den` steps.  `None` outside those cases.
fn fraction(lo: &str, hi: &str, num: u64, den: u64) -> Option<String> {
    if hi <= lo {
        return None;
    }
    let mut d = lo
        .bytes()
        .zip(hi.bytes())
        .take_while(|(a, b)| a == b)
        .count();
    while !lo.is_char_boundary(d) {
        d -= 1;
    }
    let lo_c = lo[d..].chars().next();
    let hi_c = hi[d..].chars().next()?;
    let inside = |c: &String| c.as_str() > lo && c.as_str() < hi;
    // A digit run that continues into letters is part of a mixed (hex-like)
    // token: read it over its alphabet instead.
    let lettered = |t: &str| alnum_run(t).bytes().any(|b| b.is_ascii_alphabetic());
    if lo_c.is_some_and(|c| c.is_ascii_digit())
        && hi_c.is_ascii_digit()
        && !lettered(&lo[d..])
        && !lettered(&hi[d..])
    {
        let start = d - lo.as_bytes()[..d]
            .iter()
            .rev()
            .take_while(|b| b.is_ascii_digit())
            .count();
        if let Some(m) = digit_fraction(
            digit_run(lo, start),
            digit_run(hi, start),
            num.into(),
            den.into(),
        ) {
            let c = format!("{}{}", &lo[..start], m);
            if inside(&c) {
                return Some(c);
            }
        }
    }
    if hi_c.is_ascii_alphanumeric() && lo_c.is_none_or(|c| c.is_ascii_alphanumeric()) {
        if let Some(m) = radix_fraction(&lo[d..], &hi[d..], num, den) {
            let c = format!("{}{}", &lo[..d], m);
            if inside(&c) {
                return Some(c);
            }
        }
        if let Some(c) = two_segment_radix_fraction(lo, hi, d, num, den) {
            return Some(c);
        }
    }
    if (!hi_c.is_ascii() || lo_c.is_some_and(|c| !c.is_ascii()))
        && let Some(mid) = code_point_fraction(lo_c, hi_c, num, den)
    {
        let mut c = String::with_capacity(d + mid.len_utf8());
        c.push_str(&lo[..d]);
        c.push(mid);
        if inside(&c) {
            return Some(c);
        }
    }
    None
}

fn midpoint(lo: &str, hi: &str) -> Option<String> {
    if hi <= lo {
        return None;
    }
    // First differing position, on a character boundary (the shared bytes
    // are identical in both keys, so a boundary in `lo` is one in `hi`).
    let mut d = lo
        .bytes()
        .zip(hi.bytes())
        .take_while(|(a, b)| a == b)
        .count();
    while !lo.is_char_boundary(d) {
        d -= 1;
    }
    let lo_c = lo[d..].chars().next();
    let hi_c = hi[d..].chars().next()?;
    let inside = |c: &String| c.as_str() > lo && c.as_str() < hi;

    // Maximal digit run through the differing position: cut numerically,
    // unless the token continues into letters (hex / mixed alphanumeric),
    // which should be cut over its inferred alphabet instead.
    let lettered = |t: &str| alnum_run(t).bytes().any(|b| b.is_ascii_alphabetic());
    if lo_c.is_some_and(|c| c.is_ascii_digit())
        && hi_c.is_ascii_digit()
        && !lettered(&lo[d..])
        && !lettered(&hi[d..])
    {
        let start = d - lo.as_bytes()[..d]
            .iter()
            .rev()
            .take_while(|b| b.is_ascii_digit())
            .count();
        if let Some(mid) = digit_midpoint(digit_run(lo, start), digit_run(hi, start)) {
            let candidate = format!("{}{}", &lo[..start], mid);
            if inside(&candidate) {
                return Some(candidate);
            }
        }
    }

    // Alphanumeric at the differing position: midpoint over the keys'
    // inferred alphabet, spanning a few positions when needed.
    if hi_c.is_ascii_alphanumeric() && lo_c.is_none_or(|c| c.is_ascii_alphanumeric()) {
        if let Some(mid) = radix_midpoint(&lo[d..], &hi[d..]) {
            let candidate = format!("{}{}", &lo[..d], mid);
            if inside(&candidate) {
                return Some(candidate);
            }
        }
        if let Some(candidate) = two_segment_radix_fraction(lo, hi, d, 1, 2) {
            return Some(candidate);
        }
    }

    if let Some(mid) = code_point_mid(lo_c, hi_c) {
        let mut candidate = String::with_capacity(d + 4);
        candidate.push_str(&lo[..d]);
        candidate.push(mid);
        if inside(&candidate) {
            return Some(candidate);
        }
    }

    // Adjacent characters: the keys between lie under `lo`'s next character
    // (`lo[..d]` + `lo_c` + …), so cut between `lo`'s remainder and the top
    // of that subtree. When `lo` has a structural separator (`/`, `-`, `_`,
    // `.`, `:`, `=`) immediately after the adjacent character and `hi` shares
    // it (or `hi` was truncated at `p` by `quantile_candidates::walk`), step
    // past the separator so we bisect inside `lo[..p]<sep>` instead of
    // overshooting between `<sep>` and `\x7f`.
    let lc = lo_c?;
    let mut p = d + lc.len_utf8();
    if let Some(&sep) = lo.as_bytes().get(p).filter(|&&b| is_structural_sep(b))
        && (hi.as_bytes().get(p) == Some(&sep) || hi.len() == p)
    {
        p += 1;
    } else if lo.len() == p
        && let Some(&sep) = hi.as_bytes().get(p).filter(|&&b| is_structural_sep(b))
    {
        // Synthetic truncated `lo` (e.g. `dt=2025-12-02`) vs `dt=2025-12-03-alpha`:
        // synthesize a midpoint inside `lo[..p]<sep>` matching `hi`'s next class.
        let mid_ch = match hi.as_bytes().get(p + 1) {
            Some(b'0'..=b'9') => '5',
            Some(b'a'..=b'z') => 'm',
            Some(b'A'..=b'Z') => 'M',
            _ => 'M',
        };
        let mut cand = String::with_capacity(p + 2);
        cand.push_str(&lo[..p]);
        cand.push(sep as char);
        cand.push(mid_ch);
        if inside(&cand) {
            return Some(cand);
        }
    }
    let ceiling = match lo[p..].chars().next() {
        Some(c) if !c.is_ascii() => char::MAX,
        Some(c) => {
            let run = alnum_run(&lo[p..]);
            if !run.is_empty() && run.bytes().all(|b| b.is_ascii_digit()) && c < '9' {
                '9'
            } else if matches!(hex_shape(lo, p), Some(HexShape::Lower)) && c < 'f' {
                'f'
            } else if matches!(hex_shape(lo, p), Some(HexShape::Upper)) && c < 'F' {
                'F'
            } else if c.is_ascii_lowercase() && c < 'z' {
                'z'
            } else if c.is_ascii_uppercase() && c < 'Z' {
                'Z'
            } else {
                '\u{7f}'
            }
        }
        None => '\u{7f}',
    };
    let mut subtree_top = String::with_capacity(p + 4);
    subtree_top.push_str(&lo[..p]);
    subtree_top.push(ceiling);
    midpoint(lo, &subtree_top).filter(|c| c.as_str() < hi)
}

// ── Probe-driven search ────────────────────────────────────

/// `count` distinct ascending points spread over `a..=b`, both ends included.
/// Type-erased async key-probe future used across `flat_cut` control-plane RPCs
/// so multi-hundred-line partitioning algorithms compile once instead of being
/// monomorphized per closure call site (~600 KB `.text` reduction).
pub(crate) type KeyProbeFut<'a> =
    futures_util::future::BoxFuture<'a, Result<Option<String>, String>>;
pub(crate) type KeyProbe<'a> = &'a (dyn Fn(String) -> KeyProbeFut<'a> + Send + Sync);

fn spread_u64_inclusive(a: u64, b: u64, count: usize) -> Vec<u64> {
    let span = b - a;
    if span < count as u64 {
        return (a..=b).collect();
    }
    let steps = count as u64 - 1;
    let mut points: Vec<u64> = (0..=steps).map(|j| a + span * j / steps).collect();
    points.dedup();
    points
}

/// One probe, keeping its key only when it lies inside `(lo, end)` and under
/// `scope`.  An absent candidate (no representable string) probes nothing.
async fn probe_scoped(
    probe: KeyProbe<'_>,
    start_after: Option<String>,
    lo: &str,
    end: Option<&str>,
    scope: &str,
) -> Result<Option<String>, String> {
    let Some(start_after) = start_after else {
        return Ok(None);
    };
    Ok(probe(start_after)
        .await?
        .filter(|k| k.as_str() > lo && k.starts_with(scope) && end.is_none_or(|e| k.as_str() < e)))
}

/// Smallest index in `0..n` whose probe finds a key, for a predicate that is
/// monotone over the indices (absent … absent, present … present).  Each
/// round probes up to `PROBE_FANOUT` points concurrently.  Returns the index
/// and the key its probe found.
async fn search_first_present<E, EFut>(n: usize, eval: E) -> Result<Option<(usize, String)>, String>
where
    E: Fn(usize) -> EFut,
    EFut: Future<Output = Result<Option<String>, String>>,
{
    if n == 0 {
        return Ok(None);
    }
    let (mut a, mut b) = (0usize, n - 1);
    let mut best: Option<(usize, String)> = None;
    for _ in 0..SEARCH_MAX_ROUNDS {
        // `b` is already known present once `best` is set.
        let top = if best.is_some() { b - 1 } else { b };
        if best.is_some() && a > top {
            break;
        }
        let points = spread_u64_inclusive(a as u64, top as u64, PROBE_FANOUT);
        let results =
            futures_util::future::join_all(points.iter().map(|&i| eval(i as usize))).await;
        let mut last_absent: Option<usize> = None;
        let mut first_present: Option<(usize, String)> = None;
        for (&i, result) in points.iter().zip(results) {
            match result? {
                Some(key) if first_present.is_none() => first_present = Some((i as usize, key)),
                None if first_present.is_none() => last_absent = Some(i as usize),
                _ => {}
            }
        }
        match first_present {
            Some((i, key)) => {
                b = i;
                best = Some((i, key));
            }
            // Nothing present up to `top`: the answer is `b` if it was
            // already known, otherwise there is none.
            None => break,
        }
        if let Some(f) = last_absent {
            a = f + 1;
        }
        if a >= b {
            break;
        }
    }
    Ok(best)
}

/// Largest value in `(known, ceiling]` whose probe finds a key, for a
/// predicate that is monotone (present … present, absent … absent).  Returns
/// the key found for it, or `None` when no value above `known` is present.
/// `first_round`, when non-empty, replaces the first round's evenly spread
/// points (values outside `(known, ceiling]` are ignored).
async fn search_last_present<E, EFut>(
    known: u32,
    ceiling: u32,
    first_round: Vec<u64>,
    eval: E,
) -> Result<Option<String>, String>
where
    E: Fn(u32) -> EFut,
    EFut: Future<Output = Result<Option<String>, String>>,
{
    let (mut a, mut b) = (known, ceiling);
    let mut best: Option<String> = None;
    let mut seed = Some(first_round).filter(|points| !points.is_empty());
    for _ in 0..SEARCH_MAX_ROUNDS {
        if a >= b {
            break;
        }
        let points: Vec<u64> = match seed.take() {
            Some(points) => points
                .into_iter()
                .filter(|&v| v > u64::from(a) && v <= u64::from(b))
                .collect(),
            None => spread_u64_inclusive(u64::from(a) + 1, u64::from(b), PROBE_FANOUT),
        };
        let results = futures_util::future::join_all(points.iter().map(|&v| eval(v as u32))).await;
        let mut first_absent: Option<u32> = None;
        for (&v, result) in points.iter().zip(results) {
            match result? {
                Some(key) if first_absent.is_none() => {
                    a = v as u32;
                    best = Some(key);
                }
                None if first_absent.is_none() => first_absent = Some(v as u32),
                _ => {}
            }
        }
        if let Some(f) = first_absent {
            b = f - 1;
        }
    }
    Ok(best)
}

/// Estimate the high end of `(lo, end)` — `end` exclusive, `None` open to the
/// end of the listing prefix — as a real, near-maximal key inside it.
///
/// First finds the shallowest position where the range's keys stop sharing
/// `lo`'s characters (monotone, so a k-ary search over positions), then climbs
/// to the largest character present at that position and the next few,
/// each a k-ary search over characters.  Every round's probes run
/// concurrently; the rounds themselves are sequential.
pub(crate) async fn discover_high_key_erased(
    listing_prefix: &str,
    lo: &str,
    end: Option<&str>,
    probe: KeyProbe<'_>,
) -> Result<Option<String>, String> {
    if !lo.starts_with(listing_prefix) || end.is_some_and(|e| lo >= e) {
        return Ok(None);
    }
    // Candidate positions: every character of `lo` after the listing prefix,
    // then `lo`'s end (any key after `lo` at all).  Present at position i
    // means a key in range lies above everything sharing `lo[..=i]`.
    let mut positions: Vec<usize> = lo
        .char_indices()
        .map(|(i, _)| i)
        .filter(|&i| i >= listing_prefix.len())
        .collect();
    positions.push(lo.len());
    let found = search_first_present(positions.len(), |idx| {
        let pos = positions[idx];
        let start_after = if pos == lo.len() {
            Some(lo.to_string())
        } else {
            bump_at(lo, pos)
        };
        probe_scoped(probe, start_after, lo, end, listing_prefix)
    })
    .await?;
    let Some((idx, mut high)) = found else {
        return Ok(None);
    };

    // Climb: at each position take the largest character any in-range key
    // has there (given the characters already fixed before it). Shared
    // structural separators (`-`, `/`, `_`, `.`, `:`, `=`) are fast-checked
    // with a single probe and, when invariant, do not consume one of the
    // `HIGH_REFINE_POSITIONS` alnum refinement slots (so multi-segment keys
    // like `dt=YYYY-MM-DD` and UUIDv7 `xxxxxxxx-xxxx` resolve past the
    // separator without truncating the tail).
    let mut pos = positions[idx];
    let mut refined = 0usize;
    let mut skipped_seps = 0usize;
    while refined < HIGH_REFINE_POSITIONS {
        let Some(current) = high.get(pos..).and_then(|s| s.chars().next()) else {
            break;
        };
        let shared_sep = current.is_ascii()
            && is_structural_sep(current as u8)
            && lo.as_bytes().get(pos) == Some(&(current as u8));
        let mut climbed = false;
        let ceiling = if current.is_ascii() {
            ASCII_CEILING
        } else {
            UNICODE_DENSE_MAX
        };
        let cur_coord = if current.is_ascii() {
            current as u32
        } else {
            char_to_dense(current)
        };
        if cur_coord < ceiling {
            let scope = high[..pos].to_string();
            // A digit or hex character usually climbs within digits, hex
            // (`0-9A-F` / `0-9a-f`), or alphanumerics: probe the remaining
            // characters in that block plus key alphabet boundaries at once so
            // decimal and hex positions both resolve in a single round.
            // Past ASCII the domain spans a million code points while a
            // script's keys use a narrow block: step geometrically across BMP
            // (+4 .. +65536) in round 1 so CJK/Hangul/Cyrillic bracket fast.
            let first_round: Vec<u64> = if shared_sep {
                vec![u64::from(cur_coord) + 1]
            } else if current.is_ascii_digit() {
                let mut pts: Vec<u64> = (u64::from(cur_coord) + 1..=u64::from('9')).collect();
                for ch in [':', 'F', 'G', 'Z', 'f', 'g', 'z'] {
                    let v = u64::from(ch);
                    if v <= u64::from(ceiling) {
                        pts.push(v);
                    }
                }
                pts.push(u64::from(ceiling));
                pts.dedup();
                pts
            } else if current.is_ascii_hexdigit() {
                let block_end = if current.is_ascii_uppercase() {
                    'F'
                } else {
                    'f'
                };
                let mut pts: Vec<u64> = (u64::from(cur_coord) + 1..=u64::from(block_end)).collect();
                for ch in ['G', 'Z', 'f', 'g', 'z'] {
                    let v = u64::from(ch);
                    if v > u64::from(block_end) && v <= u64::from(ceiling) {
                        pts.push(v);
                    }
                }
                pts.push(u64::from(ceiling));
                pts.dedup();
                pts
            } else if !current.is_ascii() {
                (1..=PROBE_FANOUT as u32)
                    .map(|j| (u64::from(cur_coord) + 4u64.pow(j)).min(u64::from(ceiling)))
                    .chain(std::iter::once(u64::from(ceiling)))
                    .collect()
            } else {
                Vec::new()
            };
            let ascii_mode = current.is_ascii();
            let found = search_last_present(cur_coord, ceiling, first_round, |v| {
                let c = if ascii_mode {
                    char::from_u32(v).unwrap_or('\u{7E}')
                } else {
                    dense_to_char(v).unwrap_or(char::MAX)
                };
                probe_scoped(probe, Some(format!("{}{}", scope, c)), lo, end, &scope)
            })
            .await?;
            if let Some(key) = found.filter(|k| *k > high) {
                high = key;
                climbed = true;
            }
        }
        pos += high[pos..].chars().next().map_or(0, char::len_utf8);
        if shared_sep && !climbed && skipped_seps == 0 && hex_shape(&high, pos).is_none() {
            skipped_seps += 1;
        } else {
            refined += 1;
        }
    }
    Ok(Some(high))
}

/// Find one real key strictly inside `(lo, end)` near the middle of the
/// range's remaining keys.
///
/// With a known upper end — `end`, or `known_high` (a real key from an earlier
/// estimate) for an open range — this is a single probe at the midpoint
/// candidate.  Otherwise, or when that probe finds nothing inside the range
/// (the keys cluster below the midpoint), the range's high key is estimated
/// first and the midpoint probe runs against it.  A probe error aborts the
/// search.
async fn find_flat_cut_erased(
    listing_prefix: &str,
    lo: &str,
    end: Option<&str>,
    known_high: Option<&str>,
    probe: KeyProbe<'_>,
) -> Result<FlatCut, String> {
    let in_range = |k: &str| k > lo && k.starts_with(listing_prefix) && end.is_none_or(|e| k < e);
    let upper = match end {
        Some(e) if e.starts_with(listing_prefix) => Some(e),
        _ => known_high.filter(|h| in_range(h)),
    };
    if let Some(candidate) = upper.and_then(|u| flat_cut_candidate(lo, listing_prefix, u)) {
        if let Some(key) = probe(candidate).await?.filter(|k| in_range(k)) {
            return Ok(FlatCut {
                cut: Some(key),
                high: None,
            });
        }
    }

    let Some(high) = discover_high_key_erased(listing_prefix, lo, end, probe).await? else {
        return Ok(FlatCut::default());
    };
    // `high` is a real key inside the range, so the first key after any
    // candidate below it is inside the range too.
    let cut = match flat_cut_candidate(lo, listing_prefix, &high) {
        Some(candidate) => probe(candidate).await?.filter(|k| in_range(k)),
        None => None,
    };
    // No midpoint (adjacent keys): `high` itself is a real in-range key.
    Ok(FlatCut {
        cut: Some(cut.unwrap_or_else(|| high.clone())),
        high: Some(high),
    })
}

/// Up to `k` ascending `start_after` candidates spread over `(lo, hi)`:
/// midpoints of midpoints (an in-order walk of the midpoint tree, deep enough
/// for `k`), then `k` of them picked evenly.  Pure; each is strictly inside
/// `(lo, hi)` and under the listing prefix.
pub(crate) fn quantile_candidates(
    lo: &str,
    listing_prefix: &str,
    hi: &str,
    k: usize,
) -> Vec<String> {
    fn walk(lo: &str, hi: &str, depth: u32, out: &mut Vec<String>) {
        if depth == 0 {
            return;
        }
        let Some(m) = midpoint(lo, hi) else { return };
        walk(lo, &m, depth - 1, out);
        out.push(m.clone());
        walk(&m, hi, depth - 1, out);
    }
    if k == 0 {
        return Vec::new();
    }
    let den = k as u64 + 1;
    let mut direct: Vec<String> = (1..=k as u64)
        .filter_map(|j| fraction(lo, hi, j, den))
        .collect();
    direct.retain(|c| c.starts_with(listing_prefix));
    direct.dedup();
    if direct.len() == k {
        return direct;
    }
    let depth = usize::BITS - k.leading_zeros(); // 2^depth - 1 >= k
    let mut all = Vec::new();
    walk(lo, hi, depth, &mut all);
    all.retain(|c| c.starts_with(listing_prefix) && c.as_str() > lo && c.as_str() < hi);
    all.dedup();
    if all.len() <= k {
        return all;
    }
    let n = all.len();
    (0..k)
        .map(|j| all[(2 * j + 1) * n / (2 * k)].clone())
        .collect()
}

/// Like [`find_flat_cut`], but up to `k` cuts spread over the range in one
/// probe round (after the high-key estimate, when the range needs one).
/// Returns the real in-range keys found, ascending and distinct, and the
/// high-key estimate if one was made.  Falls back to `find_flat_cut` when the
/// spread probes find nothing inside the range.
pub(crate) async fn find_flat_cuts<F, Fut>(
    listing_prefix: &str,
    lo: &str,
    end: Option<&str>,
    known_high: Option<&str>,
    k: usize,
    allow_bounded_fallback: bool,
    probe: &F,
) -> Result<(Vec<String>, Option<String>), String>
where
    F: Fn(String) -> Fut + Send + Sync,
    Fut: Future<Output = Result<Option<String>, String>> + Send,
{
    let erased = |key: String| -> KeyProbeFut<'_> { Box::pin(probe(key)) };
    find_flat_cuts_erased(
        listing_prefix,
        lo,
        end,
        known_high,
        k,
        allow_bounded_fallback,
        &erased,
    )
    .await
}

pub(crate) async fn find_flat_cuts_erased(
    listing_prefix: &str,
    lo: &str,
    end: Option<&str>,
    known_high: Option<&str>,
    k: usize,
    allow_bounded_fallback: bool,
    probe: KeyProbe<'_>,
) -> Result<(Vec<String>, Option<String>), String> {
    let in_range =
        |key: &str| key > lo && key.starts_with(listing_prefix) && end.is_none_or(|e| key < e);
    if k <= 1 && end.is_none() {
        let one = find_flat_cut_erased(listing_prefix, lo, None, known_high, probe).await?;
        return Ok((one.cut.into_iter().collect(), one.high));
    }
    let mut estimated: Option<String> = None;
    let upper: Option<String> = match end {
        Some(e) if e.starts_with(listing_prefix) => Some(e.to_string()),
        _ => match known_high.filter(|h| in_range(h)) {
            Some(h) => Some(h.to_string()),
            None => {
                estimated = discover_high_key_erased(listing_prefix, lo, end, probe).await?;
                estimated.clone()
            }
        },
    };
    let Some(upper) = upper else {
        return Ok((Vec::new(), None));
    };
    let candidates = if k <= 1 {
        flat_cut_candidate(lo, listing_prefix, &upper)
            .into_iter()
            .collect()
    } else {
        quantile_candidates(lo, listing_prefix, &upper, k)
    };
    let first_candidate = candidates.first().cloned();
    let found = futures_util::future::join_all(candidates.into_iter().map(probe)).await;
    let mut cuts: Vec<String> = Vec::new();
    for r in found {
        if let Some(key) = r?.filter(|key| in_range(key)) {
            cuts.push(key);
        }
    }
    cuts.sort();
    cuts.dedup();
    if cuts.is_empty() {
        // No spread candidate (adjacent keys): the estimate is itself a real
        // in-range key.
        if let Some(h) = estimated {
            return Ok((vec![h.clone()], Some(h)));
        }
        // On a bounded range (`end.is_some()`) where initial probes missed
        // (calendar gaps, non-uniform radix, or shared literal sub-prefixes),
        // never launch a ~55-probe `discover_high_key` climb. Instead run:
        //  - Stage B1 (1 parallel RTT, <= 3-4 probes): geometric halvings toward `lo`.
        //  - Stage B2 (1 parallel RTT, <= 4 probes, only if B1 misses): spread
        //    `bump_at(lo, pos)` probes past the differing position `d`.
        if end.is_some() {
            if !allow_bounded_fallback {
                return Ok((Vec::new(), None));
            }
            let b1_steps = if k <= 1 { 4 } else { 3 };
            let mut b1_cands = Vec::with_capacity(b1_steps);
            let mut hi = first_candidate.unwrap_or_else(|| upper.clone());
            for _ in 0..b1_steps {
                let Some(mid) = flat_cut_candidate(lo, listing_prefix, &hi) else {
                    break;
                };
                if b1_cands.last().is_none_or(|prev| prev != &mid) {
                    b1_cands.push(mid.clone());
                }
                hi = mid;
            }
            if !b1_cands.is_empty() {
                let b1_found =
                    futures_util::future::join_all(b1_cands.into_iter().map(probe)).await;
                let mut b1_cuts = Vec::new();
                for r in b1_found {
                    if let Some(key) = r?.filter(|key| in_range(key)) {
                        b1_cuts.push(key);
                    }
                }
                if !b1_cuts.is_empty() {
                    b1_cuts.sort();
                    b1_cuts.dedup();
                    return Ok((b1_cuts, None));
                }
            }
            // Stage B2: bounded parallel `bump_at(lo, pos)` past the first
            // differing position to crack shared literal sub-prefixes without
            // triggering a full `discover_high_key` climb.
            let mut diff_pos = lo
                .bytes()
                .zip(upper.bytes())
                .take_while(|(a, b)| a == b)
                .count();
            while diff_pos > 0 && !lo.is_char_boundary(diff_pos) {
                diff_pos -= 1;
            }
            let positions: Vec<usize> = lo
                .char_indices()
                .map(|(i, _)| i)
                .filter(|&i| i > diff_pos && i >= listing_prefix.len())
                .collect();
            if !positions.is_empty() {
                // Exclude the final 2 characters when longer positions exist so
                // Stage B2 cracks structural sub-prefixes (hundreds/word/date
                // segments) instead of creeping forward by `+1` key per wave
                // into 2-key slivers on bounded cross-segment tails.
                let eligible = if positions.len() > 2 {
                    &positions[..positions.len() - 2]
                } else {
                    &positions[..1]
                };
                let n = eligible.len();
                let mut b2_cands = Vec::with_capacity(4);
                let picks: Vec<usize> = if n <= 4 {
                    eligible.to_vec()
                } else {
                    (0..4).map(|j| eligible[j * (n - 1) / 3]).collect()
                };
                for pos in picks {
                    if let Some(cand) = bump_at(lo, pos)
                        && cand.starts_with(listing_prefix)
                        && cand.as_str() > lo
                        && cand.as_str() < upper.as_str()
                        && !b2_cands.contains(&cand)
                    {
                        b2_cands.push(cand);
                    }
                }
                if !b2_cands.is_empty() {
                    let b2_found =
                        futures_util::future::join_all(b2_cands.into_iter().map(probe)).await;
                    let mut b2_cuts = Vec::new();
                    for r in b2_found {
                        if let Some(key) = r?.filter(|key| in_range(key)) {
                            b2_cuts.push(key);
                        }
                    }
                    if !b2_cuts.is_empty() {
                        b2_cuts.sort();
                        b2_cuts.dedup();
                        return Ok((b2_cuts, None));
                    }
                }
            }
            return Ok((Vec::new(), None));
        }
        let one = find_flat_cut_erased(listing_prefix, lo, end, known_high, probe).await?;
        return Ok((one.cut.into_iter().collect(), one.high.or(estimated)));
    }
    Ok((cuts, estimated))
}

// ── Run sizing ─────────────────────────────────────────────
//
// Startup discovery sees one page of a flat run of keys — its first and last
// key and how many keys lie between.  Read as a number (a digit run, or an
// alphanumeric run over its alphabet, as the cut candidates are), that page
// spans some distance from the first key; a run `m` times that long ends near
// `first + m × span`.  One probe per point of `SIZE_POINTS` tells which of
// them the run still reaches, which sizes it to within the step between two
// points — enough to share a boundary budget between runs whose sizes differ
// by orders of magnitude.

/// Compact 4x geometric near sizing grid (5 probes covering 2..=512 pages /
/// ~512k keys per prefix in 1 RTT) so multi-prefix buckets avoid firing 14+
/// speculative probes per leaf.
const SIZE_POINTS: [u64; 5] = [2, 8, 32, 128, 512];
/// Far 4x points, probed in a second round ONLY when `512` hits in-scope
/// (>= ~512k keys in one run): up to ~1M pages (~1B keys).
const SIZE_FAR_POINTS: [u64; 6] = [2048, 8192, 32_768, 131_072, 524_288, 1_048_576];
/// Tier-1 progressive dense sizing gate (5 probes spanning 2..=4096 pages):
/// 1–3 page small flat buckets (`reached <= 2`) stop after 1 RTT and 5 probes
/// (`1 root + 5 = 6` total) instead of firing 34 speculative probes.
const SIZE_DENSE_TIER1: [u64; 5] = [2, 4, 16, 256, 4096];
/// Tier-2 bracket grids at `<= 1.5x` spacing, selected from Tier-1's `reached`.
const SIZE_DENSE_BRACKET_4_16: [u64; 3] = [6, 8, 12];
const SIZE_DENSE_BRACKET_16_256: [u64; 7] = [24, 32, 48, 64, 96, 128, 192];
const SIZE_DENSE_BRACKET_256_4096: [u64; 7] = [384, 512, 768, 1024, 1536, 2048, 3072];
const SIZE_DENSE_UPPER: [u64; 12] = [
    6144, 8192, 12_288, 16_384, 24_576, 32_768, 49_152, 65_536, 131_072, 262_144, 524_288,
    1_048_576,
];
/// Full ascending dense checkpoint schedule (union of Tier-1 and all Tier-2 grids).
const SIZE_DENSE_ALL: [u64; 34] = [
    2, 4, 6, 8, 12, 16, 24, 32, 48, 64, 96, 128, 192, 256, 384, 512, 768, 1024, 1536, 2048, 3072,
    4096, 6144, 8192, 12_288, 16_384, 24_576, 32_768, 49_152, 65_536, 131_072, 262_144, 524_288,
    1_048_576,
];
/// Positions a radix run is read over, past the first differing one.
const SIZE_EXTRA_POSITIONS: usize = 4;
/// Most positions a radix value spans (62^20 fits in a u128).
const SIZE_MAX_POSITIONS: usize = 20;

/// A run of keys read as numbers from one character position on: everything
/// before `start` is shared, and `first`/`last` (the ends of one page of the
/// run) are `lo`/`hi` in the run's number system.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunScale {
    /// The keys' shared text before the number: `obj-` for
    /// `obj-000000123.snappy.parquet`.  Every key of the run starts with it.
    pub scope: String,
    lo: u128,
    hi: u128,
    /// Number of characters the value spans.
    width: usize,
    /// Digit characters, ascending: `0-9` for a digit run, the inferred
    /// alphabet for an alphanumeric one, or empty for single-scalar Unicode mode
    /// (`lo`/`hi` in dense surrogate-free space `0..=UNICODE_DENSE_MAX`).
    alphabet: Vec<u8>,
}

impl RunScale {
    /// The number system `first..last` is written in, found where they first
    /// differ (as the cut candidates do), never reaching back into `floor`
    /// (the prefix they were listed under). Supports ASCII digits, ASCII
    /// alphanumerics, and non-ASCII Unicode scalar runs (e.g. CJK).
    pub(crate) fn new(first: &str, last: &str, floor: &str) -> Option<RunScale> {
        if last <= first || !first.starts_with(floor) || !last.starts_with(floor) {
            return None;
        }
        let d = first
            .bytes()
            .zip(last.bytes())
            .take_while(|(a, b)| a == b)
            .count();
        let (lo_b, hi_b) = (*first.as_bytes().get(d)?, *last.as_bytes().get(d)?);
        let lettered = |t: &str| alnum_run(t).bytes().any(|b| b.is_ascii_alphabetic());
        // Characters before `d` in the same run, not reaching into `floor`.
        let back = |pred: fn(&u8) -> bool| {
            first.as_bytes()[floor.len()..d]
                .iter()
                .rev()
                .take_while(|b| pred(b))
                .count()
        };
        // Both keys hex in the same case (including all-digit 36-byte UUIDs).
        let hex = pair_hex_case(first, last, d);
        if lo_b.is_ascii_digit()
            && hi_b.is_ascii_digit()
            && hex.is_none()
            && !lettered(&first[d..])
            && !lettered(&last[d..])
        {
            let start = d - back(u8::is_ascii_digit);
            let (lo_run, hi_run) = (digit_run(first, start), digit_run(last, start));
            let width = lo_run.len().max(hi_run.len()).min(MAX_DIGITS);
            let alphabet: Vec<u8> = (b'0'..=b'9').collect();
            return Self::with(first, start, lo_run, hi_run, width, alphabet);
        }
        if lo_b.is_ascii_alphanumeric() && hi_b.is_ascii_alphanumeric() {
            // Reach back to the start of the alphanumeric run, so a run that
            // outgrows the differing position carries into the ones before it.
            let start = d - back(u8::is_ascii_alphanumeric).min(SIZE_MAX_POSITIONS / 2);
            let (lo_run, hi_run) = (alnum_run(&first[start..]), alnum_run(&last[start..]));
            let alphabet = match hex {
                Some(false) => (b'0'..=b'9').chain(b'a'..=b'f').collect(),
                Some(true) => (b'0'..=b'9').chain(b'A'..=b'F').collect(),
                None => infer_alphabet(lo_run, hi_run),
            };
            let width = (d - start + SIZE_EXTRA_POSITIONS)
                .min(SIZE_MAX_POSITIONS)
                .min(lo_run.len().max(hi_run.len()));
            return Self::with(first, start, lo_run, hi_run, width, alphabet);
        }
        let mut cd = d;
        while cd > floor.len() && !first.is_char_boundary(cd) {
            cd -= 1;
        }
        if first.is_char_boundary(cd)
            && last.is_char_boundary(cd)
            && let (Some(lo_c), Some(hi_c)) =
                (first[cd..].chars().next(), last[cd..].chars().next())
            && (!lo_c.is_ascii() || !hi_c.is_ascii())
            && hi_c > lo_c
        {
            return Some(RunScale {
                scope: first[..cd].to_string(),
                lo: u128::from(char_to_dense(lo_c)),
                hi: u128::from(char_to_dense(hi_c)),
                width: 1,
                alphabet: Vec::new(),
            });
        }
        None
    }

    /// True when this scale's modeled token advances by only a tiny integer
    /// step (`<= 4`) while the suffix after the token varies between `first`
    /// and `last` (e.g. `dt=2025-12-01-item-0000` vs `dt=2025-12-02-bravo-0489`).
    /// Each integer step can then hide an entire multi-page subtree, so a small
    /// `reached` count must not cap budget or skip residual bisection.
    pub(crate) fn has_coarse_varying_suffix(&self, first: &str, last: &str) -> bool {
        if self.hi.saturating_sub(self.lo) > 4 {
            return false;
        }
        if self.alphabet.is_empty() {
            let Some(f_tail) = first.get(self.scope.len()..) else {
                return false;
            };
            let Some(l_tail) = last.get(self.scope.len()..) else {
                return false;
            };
            let Some(f_after) = f_tail.chars().next().map(|c| &f_tail[c.len_utf8()..]) else {
                return false;
            };
            let Some(l_after) = l_tail.chars().next().map(|c| &l_tail[c.len_utf8()..]) else {
                return false;
            };
            !f_after.is_empty() && !l_after.is_empty() && f_after != l_after
        } else {
            let token_end = self.scope.len() + self.width;
            first.len() > token_end
                && last.len() > token_end
                && first.as_bytes()[token_end..] != last.as_bytes()[token_end..]
        }
    }

    /// Infer a [`RunScale`] from a full sorted page of sample keys/prefixes
    /// (up to 1,000 short strings), unioning the character family across every
    /// entry so a hex/base36 bucket whose Page-1 endpoints happen to be all
    /// digits (e.g. `0000/`..`0200/` with `000a/`..`01ff/` in between, or a
    /// 36-byte UUIDv7 whose first and last keys are all digits) is not
    /// misclassified as decimal.
    pub(crate) fn from_samples(samples: &[String], floor: &str) -> Option<RunScale> {
        let first = samples.first()?;
        let last = samples.last()?;
        if last <= first || !first.starts_with(floor) || !last.starts_with(floor) {
            return None;
        }
        let d = first
            .bytes()
            .zip(last.bytes())
            .take_while(|(a, b)| a == b)
            .count();
        let (lo_b, hi_b) = (*first.as_bytes().get(d)?, *last.as_bytes().get(d)?);
        let lettered = |t: &str| alnum_run(t).bytes().any(|b| b.is_ascii_alphabetic());
        let back = |pred: fn(&u8) -> bool| {
            first.as_bytes()[floor.len()..d]
                .iter()
                .rev()
                .take_while(|b| pred(b))
                .count()
        };
        let is_uuid_pair = uuid_containing(first.as_bytes(), d).is_some()
            && uuid_containing(last.as_bytes(), d).is_some();
        let uuid_hex = if is_uuid_pair {
            let mut saw_lower = false;
            let mut saw_upper = false;
            for s in samples {
                if let Some(u) = uuid_containing(s.as_bytes(), d) {
                    saw_lower |= u.iter().any(u8::is_ascii_lowercase);
                    saw_upper |= u.iter().any(u8::is_ascii_uppercase);
                    if saw_lower && saw_upper {
                        break;
                    }
                }
            }
            match (saw_lower, saw_upper) {
                (true, false) => Some(false),
                (false, true) => Some(true),
                (false, false) => Some(false),
                (true, true) => None,
            }
        } else {
            None
        };
        let endpoint_hex = if uuid_hex.is_some() {
            uuid_hex
        } else if samples.len() < 16 {
            pair_hex_case(first, last, d)
        } else {
            None
        };
        if lo_b.is_ascii_digit()
            && hi_b.is_ascii_digit()
            && endpoint_hex.is_none()
            && !lettered(&first[d..])
            && !lettered(&last[d..])
        {
            // Keep literal stems like `d` in `d0000/`..`d0999/` outside the token
            // when every sampled entry is pure digits after the stem; if any
            // entry in the page contains letters (e.g. `0000/`..`0200/` with
            // `000a/`..`01ff/`, or `d0000/`..`d03e7/` with `d000a/`), fall
            // through to the alphanumeric/hex branch below so leading hex chars
            // also participate in carry.
            let start = d - back(u8::is_ascii_digit);
            let scope = &first[..start];
            let mut all_pure_digits = true;
            for s in samples {
                if !s.starts_with(scope) {
                    return None;
                }
                let run = alnum_run(&s[start..]);
                if run.is_empty() {
                    return None;
                }
                if run.bytes().any(|b| b.is_ascii_alphabetic()) {
                    all_pure_digits = false;
                    break;
                }
            }
            if all_pure_digits {
                let (lo_run, hi_run) = (digit_run(first, start), digit_run(last, start));
                let width = lo_run.len().max(hi_run.len()).min(MAX_DIGITS);
                return Self::with(first, start, lo_run, hi_run, width, (b'0'..=b'9').collect())
                    .filter(|scale| scale.has_sample_resolution(samples, start, true));
            }
        }
        if lo_b.is_ascii_alphanumeric() && hi_b.is_ascii_alphanumeric() {
            let start = d - back(u8::is_ascii_alphanumeric).min(SIZE_MAX_POSITIONS / 2);
            let scope = &first[..start];
            let mut max_run_len = 0usize;
            for s in samples {
                if !s.starts_with(scope) {
                    return None;
                }
                let run = alnum_run(&s[start..]);
                if run.is_empty() {
                    return None;
                }
                max_run_len = max_run_len.max(run.len());
            }
            let (lo_run, hi_run) = (alnum_run(&first[start..]), alnum_run(&last[start..]));
            let alphabet = match uuid_hex {
                Some(false) => (b'0'..=b'9').chain(b'a'..=b'f').collect(),
                Some(true) => (b'0'..=b'9').chain(b'A'..=b'F').collect(),
                None => infer_alphabet_from_bytes(
                    samples.iter().flat_map(|s| alnum_run(&s[start..]).bytes()),
                ),
            };
            let width = (d - start + SIZE_EXTRA_POSITIONS)
                .min(SIZE_MAX_POSITIONS)
                .min(max_run_len);
            return Self::with(first, start, lo_run, hi_run, width, alphabet)
                .filter(|scale| scale.has_sample_resolution(samples, start, false));
        }
        None
    }

    /// Verify that the modeled single token at `start..` actually resolves the
    /// sampled prefix series rather than collapsing many distinct entries onto
    /// a coarse leading component (e.g. `dt=2020-01-01/`..`dt=2022-09-26/` or
    /// `dt=2025-01-01-00/`..`dt=2025-02-11-15/` where subsequent hyphenated
    /// sub-segments vary across prefixes).
    fn has_sample_resolution(&self, samples: &[String], start: usize, pure_digits: bool) -> bool {
        let min_span = ((samples.len() as u128) / 2).max(1);
        if self.hi.saturating_sub(self.lo) < min_span {
            return false;
        }
        fn token(s: &str, start: usize, width: usize, pure_digits: bool) -> &str {
            let run = if pure_digits {
                digit_run(s, start)
            } else {
                alnum_run(&s[start..])
            };
            &run[..run.len().min(width)]
        }
        let mut collisions = 0usize;
        for pair in samples.windows(2) {
            if token(&pair[0], start, self.width, pure_digits)
                == token(&pair[1], start, self.width, pure_digits)
            {
                collisions += 1;
            }
        }
        collisions * 10 <= samples.len()
    }

    fn with(
        first: &str,
        start: usize,
        lo_run: &str,
        hi_run: &str,
        width: usize,
        alphabet: Vec<u8>,
    ) -> Option<RunScale> {
        let radix = alphabet.len() as u128;
        let value = |run: &str| -> Option<u128> {
            let mut digits = run
                .bytes()
                .map(|b| alphabet.binary_search(&b).map_or(0, |i| i as u128))
                .chain(std::iter::repeat(0));
            (0..width).try_fold(0u128, |acc, _| {
                acc.checked_mul(radix)?.checked_add(digits.next()?)
            })
        };
        let (lo, hi) = (value(lo_run)?, value(hi_run)?);
        (hi > lo && radix > 1).then(|| RunScale {
            scope: first[..start].to_string(),
            lo,
            hi,
            width,
            alphabet,
        })
    }

    /// How many page spans past the first key `key` lies, along the run's
    /// number; `None` when it is not a key of the run's scope, contains a byte
    /// outside the run's alphabet, or precedes the first key.
    pub(crate) fn spans_to(&self, key: &str) -> Option<f64> {
        let tail = key.strip_prefix(self.scope.as_str())?;
        if self.alphabet.is_empty() {
            let ch = tail.chars().next()?;
            let v = u128::from(char_to_dense(ch));
            return (v >= self.lo).then(|| (v - self.lo) as f64 / (self.hi - self.lo) as f64);
        }
        let run = if self.alphabet.len() == 10 && self.alphabet[0] == b'0' {
            digit_run(tail, 0)
        } else {
            alnum_run(tail)
        };
        if run.is_empty() {
            return None;
        }
        let radix = self.alphabet.len() as u128;
        let bytes = run.as_bytes();
        let mut v = 0u128;
        for i in 0..self.width {
            let digit = match bytes.get(i) {
                Some(&b) => self.alphabet.binary_search(&b).ok()? as u128,
                None => 0,
            };
            v = v.checked_mul(radix)?.checked_add(digit)?;
        }
        (v >= self.lo).then(|| (v - self.lo) as f64 / (self.hi - self.lo) as f64)
    }

    /// The key position `m` page spans past the first key, as a `start_after`
    /// candidate; `None` when it lies past the run's number system.
    pub(crate) fn at(&self, m: u64) -> Option<String> {
        self.at_fraction(u128::from(m), 1)
    }

    /// The key position `num / den` page spans past the first key.
    pub(crate) fn at_fraction(&self, num: u128, den: u128) -> Option<String> {
        let offset = mul_div_u128(self.hi - self.lo, num, den.max(1))?;
        let mut v = self.lo.checked_add(offset)?;
        if self.alphabet.is_empty() {
            let dense = u32::try_from(v).ok()?;
            let ch = dense_to_char(dense)?;
            let mut out = String::with_capacity(self.scope.len() + ch.len_utf8());
            out.push_str(&self.scope);
            out.push(ch);
            return Some(out);
        }
        let radix = self.alphabet.len() as u128;
        let mut encoded = vec![0u8; self.width];
        for slot in encoded.iter_mut().rev() {
            *slot = self.alphabet[(v % radix) as usize];
            v /= radix;
        }
        if v != 0 {
            return None;
        }
        Some(format!(
            "{}{}",
            self.scope,
            String::from_utf8(encoded).ok()?
        ))
    }

    /// Evenly spaced candidate keys across `[from_spans, to_spans]` (in page
    /// spans past `self.lo`), producing up to `k` interior positions via
    /// overflow-safe thousandths scaling (`mul_div_u128`).
    pub(crate) fn even_cuts(&self, from_spans: f64, to_spans: f64, k: usize) -> Vec<String> {
        if k == 0 || !from_spans.is_finite() || !to_spans.is_finite() || to_spans <= from_spans {
            return Vec::new();
        }
        let base = (from_spans.max(0.0) * 1000.0).round().min(u128::MAX as f64) as u128;
        let span = ((to_spans - from_spans) * 1000.0)
            .round()
            .min(u128::MAX as f64) as u128;
        let den = k as u128 + 1;
        (1..=k as u128)
            .filter_map(|j| {
                let delta = mul_div_u128(span, j, den)?;
                let pos = base.checked_add(delta)?;
                self.at_fraction(pos, 1000)
            })
            .collect()
    }

    /// The smallest key strictly greater than every key sharing the maximum
    /// `width`-digit value of this scale (e.g. `"fffg"` for 4-digit hex
    /// `"0000"`..`"ffff"`), used to detect post-alphabet tails like `"zzz/"`.
    pub(crate) fn past_ceiling_key(&self) -> Option<String> {
        if self.alphabet.is_empty() {
            return self
                .scope
                .char_indices()
                .next_back()
                .and_then(|(i, _)| bump_at(&self.scope, i));
        }
        let max_digit = *self.alphabet.last()?;
        let mut ceiling = String::with_capacity(self.scope.len() + self.width);
        ceiling.push_str(&self.scope);
        for _ in 0..self.width {
            ceiling.push(max_digit as char);
        }
        let last_idx = ceiling.len().checked_sub(1)?;
        bump_at(&ceiling, last_idx)
    }
}

/// Exact `floor(a * b / den)` without intermediate `u128` overflow; returns
/// `None` only when the quotient itself exceeds `u128::MAX`.
pub(crate) fn mul_div_u128(a: u128, b: u128, den: u128) -> Option<u128> {
    if let Some(prod) = a.checked_mul(b) {
        return Some(prod / den);
    }
    let (aq, ar) = (a / den, a % den);
    let (bq, br) = (b / den, b % den);
    let tail = match ar.checked_mul(br) {
        Some(prod) => prod / den,
        None => {
            // Both `ar` and `br` are `< den` (so `den > 2^64`). Compute
            // `floor(ar * br / den)` bit-by-bit while keeping `rem < den`.
            let (mut q, mut rem) = (0u128, 0u128);
            for bit in (0..128).rev() {
                q = q.checked_mul(2)?;
                let (doubled, overflow) = rem.overflowing_add(rem);
                if overflow || doubled >= den {
                    rem = doubled.wrapping_sub(den);
                    q = q.checked_add(1)?;
                } else {
                    rem = doubled;
                }
                if (br >> bit) & 1 != 0 {
                    let (sum, overflow) = rem.overflowing_add(ar);
                    if overflow || sum >= den {
                        rem = sum.wrapping_sub(den);
                        q = q.checked_add(1)?;
                    } else {
                        rem = sum;
                    }
                }
            }
            q
        }
    };
    aq.checked_mul(b)?
        .checked_add(ar.checked_mul(bq)?)?
        .checked_add(tail)
}

/// Empirical sizing result from coarse `size_run_pages`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CoarseRunSizing {
    pub(crate) reached: u64,
    pub(crate) next: u64,
    /// Earliest out-of-scope key (`> first`, `!k.starts_with(&scale.scope)`)
    /// observed while sizing (e.g. a hyphenated UUIDv7 advancing into its next
    /// 65.5s high-32-bit window, or a multi-family run).
    pub(crate) post_scope_key: Option<String>,
}

/// How many page spans past `first` a flat run reaches: `(reached, next)`,
/// the farthest point of `SIZE_POINTS` a probe still found the run at and
/// the first one it did not (the run ends between them), plus any earliest
/// out-of-scope `post_scope_key` observed past the scale's scope/ceiling.
/// One concurrent round of probes; `None` when the keys have no numeric reading.
pub(crate) async fn size_run_pages<F, Fut>(
    first: &str,
    last: &str,
    floor: &str,
    probe: &F,
) -> Result<Option<CoarseRunSizing>, String>
where
    F: Fn(String) -> Fut + Send + Sync + ?Sized,
    Fut: Future<Output = Result<Option<String>, String>> + Send,
{
    let erased = |k: String| -> KeyProbeFut<'_> { Box::pin(probe(k)) };
    size_run_pages_erased(first, last, floor, &erased).await
}

pub(crate) async fn size_run_pages_erased(
    first: &str,
    last: &str,
    floor: &str,
    probe: KeyProbe<'_>,
) -> Result<Option<CoarseRunSizing>, String> {
    let Some(scale) = RunScale::new(first, last, floor) else {
        return Ok(None);
    };
    let mut post_scope_key: Option<String> = None;
    let note_post_scope = |slot: &mut Option<String>, k: String| {
        if slot.as_deref().is_none_or(|prev| k.as_str() < prev) {
            *slot = Some(k);
        }
    };
    // Probe a slice of scale points concurrently, optionally probing
    // `past_ceiling_key()` in the same RTT when the near grid hits the
    // representable space ceiling (e.g. UUIDv7 Group 2 overflowing `ffff`).
    let farthest = |points: &'static [u64], probe_ceiling_if_short: bool| {
        let scale = &scale;
        async move {
            let pts: Vec<(u64, String)> = points
                .iter()
                .map_while(|&m| scale.at(m).map(|c| (m, c)))
                .collect();
            let past_ceiling = (probe_ceiling_if_short && pts.len() < points.len())
                .then(|| scale.past_ceiling_key())
                .flatten();
            let (found, ceiling_res) = tokio::join!(
                futures_util::future::join_all(pts.iter().map(|(_, c)| probe(c.clone()))),
                async {
                    match past_ceiling {
                        Some(c) => Some(probe(c).await),
                        None => None,
                    }
                }
            );
            let mut reached = 1u64;
            let mut round_post: Option<String> = None;
            for ((m, _), key) in pts.iter().zip(found) {
                // A probe that failed or gave up says nothing: the run is
                // sized by the points that answered (a failed probe must not
                // hold back or void the round).
                if let Some(k) = key.ok().flatten()
                    && k.as_str() > first
                {
                    if k.starts_with(&scale.scope) {
                        reached = reached.max(*m);
                    } else if round_post.as_deref().is_none_or(|prev| k.as_str() < prev) {
                        round_post = Some(k);
                    }
                }
            }
            if let Some(Ok(Some(k))) = ceiling_res
                && k.as_str() > first
                && !k.starts_with(&scale.scope)
                && round_post.as_deref().is_none_or(|prev| k.as_str() < prev)
            {
                round_post = Some(k);
            }
            (reached, round_post)
        }
    };
    let (mut reached, near_post) = farthest(&SIZE_POINTS, true).await;
    if let Some(k) = near_post {
        note_post_scope(&mut post_scope_key, k);
    }
    let last_pt = SIZE_POINTS[SIZE_POINTS.len() - 1];
    if reached == last_pt {
        let (far_reached, far_post) = farthest(&SIZE_FAR_POINTS, true).await;
        reached = reached.max(far_reached);
        if let Some(k) = far_post {
            note_post_scope(&mut post_scope_key, k);
        }
    }
    let next = SIZE_POINTS
        .iter()
        .chain(&SIZE_FAR_POINTS)
        .copied()
        .find(|&m| m > reached)
        .unwrap_or(reached * 4);
    Ok(Some(CoarseRunSizing {
        reached,
        next,
        post_scope_key,
    }))
}

/// Empirical sizing result from `size_run_pages_dense`.
#[derive(Debug, Clone)]
pub(crate) struct DenseRunSizing {
    pub(crate) reached: u64,
    pub(crate) next: u64,
    /// `true` when every probed dense checkpoint in `2..=reached` returned a
    /// real key lying within `<= 1.15 * m + 1.5` spans (proving a dense,
    /// uniform key distribution with zero interior gaps), AND either a higher
    /// checkpoint missed or the run spans the entire representable number space.
    pub(crate) contiguous: bool,
    /// Real key observed at `reached` (strictly inside the run).
    pub(crate) last_hit_key: Option<String>,
    /// Earliest probed checkpoint `> reached` that returned empty (`Ok(None)`),
    /// proving the run has no keys past this point.
    pub(crate) proven_miss_key: Option<String>,
    /// Earliest out-of-scope key (`> first`, `!k.starts_with(&scale.scope)`)
    /// observed while sizing (e.g., `2026-000000` after a `2025-*` run in a
    /// multi-family flat bucket).
    pub(crate) post_scope_key: Option<String>,
    /// Optional tail refinement `(tail_pos, tail_key)` already prefetched in
    /// Tier 2 for the `(4096, 6144)` bracket so 4M–6M runs finish in 2 RTTs.
    pub(crate) prefetched_tail: Option<(f64, String)>,
}

/// Bracketed 2-tier dense sizing for a single flat run:
/// - Tier 1 probes `SIZE_DENSE_TIER1` (5 probes spanning `2..=4096` pages) so
///   1–3 page small flat buckets stop at 5 sizing probes (`<= 6` total with root).
/// - Tier 2 probes ONLY the `<= 1.5x` bracket selected by Tier-1's `reached`
///   (3–12 probes; for `reached == 4096`, overlaps `(4096, 6144)` tail refinement
///   in the same RTT so 4M–6M runs complete in 2 RTTs total).
pub(crate) async fn size_run_pages_dense<F, Fut>(
    first: &str,
    last: &str,
    floor: &str,
    probe: &F,
) -> Result<Option<DenseRunSizing>, String>
where
    F: Fn(String) -> Fut + Send + Sync,
    Fut: Future<Output = Result<Option<String>, String>> + Send,
{
    let Some(scale) = RunScale::new(first, last, floor) else {
        return Ok(None);
    };
    let erased = |k: String| -> KeyProbeFut<'_> { Box::pin(probe(k)) };
    size_run_pages_dense_with_scale_erased(&scale, first, &erased).await
}

pub(crate) async fn size_run_pages_dense_with_scale_erased(
    scale: &RunScale,
    first: &str,
    probe: KeyProbe<'_>,
) -> Result<Option<DenseRunSizing>, String> {
    #[derive(Debug)]
    enum DenseProbeOutcome {
        InScope(String),
        OutOfScope,
        Empty,
        Err,
    }

    let mut reached = 1u64;
    let mut last_hit_key: Option<String> = None;
    let mut post_scope_key: Option<String> = None;
    let mut points: Vec<(u64, String)> = Vec::with_capacity(SIZE_DENSE_TIER1.len());
    let mut outcomes: Vec<(u64, DenseProbeOutcome)> = Vec::with_capacity(SIZE_DENSE_TIER1.len());
    let mut hit_space_ceiling = false;

    let mut absorb_tier = |tier_pts: Vec<(u64, String)>,
                           found: Vec<Result<Option<String>, String>>,
                           ceiling_res: Option<Result<Option<String>, String>>|
     -> u64 {
        for ((m, c), res) in tier_pts.into_iter().zip(found) {
            match res {
                Ok(Some(k)) if k.as_str() > first && k.starts_with(&scale.scope) => {
                    if m >= reached {
                        reached = m;
                        last_hit_key = Some(k.clone());
                    }
                    outcomes.push((m, DenseProbeOutcome::InScope(k)));
                }
                Ok(Some(k)) if k.as_str() > first => {
                    if post_scope_key
                        .as_deref()
                        .is_none_or(|prev| k.as_str() < prev)
                    {
                        post_scope_key = Some(k);
                    }
                    outcomes.push((m, DenseProbeOutcome::OutOfScope));
                }
                Ok(_) => {
                    outcomes.push((m, DenseProbeOutcome::Empty));
                }
                Err(_) => {
                    outcomes.push((m, DenseProbeOutcome::Err));
                }
            }
            points.push((m, c));
        }
        if let Some(Ok(Some(k))) = ceiling_res
            && k.as_str() > first
            && !k.starts_with(&scale.scope)
            && post_scope_key
                .as_deref()
                .is_none_or(|prev| k.as_str() < prev)
        {
            post_scope_key = Some(k);
        }
        reached
    };

    // Tier 1: compact 5-point gate `[2, 4, 16, 256, 4096]`.
    let near_pts: Vec<(u64, String)> = SIZE_DENSE_TIER1
        .iter()
        .map_while(|&m| scale.at(m).map(|c| (m, c)))
        .collect();
    let near_hit_ceiling = near_pts.len() < SIZE_DENSE_TIER1.len();
    if near_hit_ceiling {
        hit_space_ceiling = true;
    }
    let near_past_ceiling = near_hit_ceiling.then(|| scale.past_ceiling_key()).flatten();
    let (near_found, near_ceiling_res) = tokio::join!(
        futures_util::future::join_all(near_pts.iter().map(|(_, c)| probe(c.clone()))),
        async {
            match near_past_ceiling {
                Some(c) => Some(probe(c).await),
                None => None,
            }
        }
    );
    let near_reached = absorb_tier(near_pts, near_found, near_ceiling_res);

    // Tier 2: refine ONLY the bracket containing the true end (`near_reached >= 4`).
    // Tiny 1–3 page runs (`near_reached <= 2`) skip Tier 2 completely.
    let tier2_grid: &[u64] = match near_reached {
        4 => &SIZE_DENSE_BRACKET_4_16,
        16 => &SIZE_DENSE_BRACKET_16_256,
        256 => &SIZE_DENSE_BRACKET_256_4096,
        4096 => &SIZE_DENSE_UPPER,
        _ => &[],
    };
    let mut prefetched_tail: Option<(f64, String)> = None;
    if !tier2_grid.is_empty() {
        let far_pts: Vec<(u64, String)> = tier2_grid
            .iter()
            .map_while(|&m| scale.at(m).map(|c| (m, c)))
            .collect();
        let far_hit_ceiling = far_pts.len() < tier2_grid.len();
        if far_hit_ceiling {
            hit_space_ceiling = true;
        }
        let far_past_ceiling = (far_hit_ceiling && !near_hit_ceiling)
            .then(|| scale.past_ceiling_key())
            .flatten();
        let prefetch_4096_tail = near_reached == 4096 && !far_pts.is_empty();
        if !far_pts.is_empty() || far_past_ceiling.is_some() {
            let (far_found, far_ceiling_res, tail_opt) = tokio::join!(
                futures_util::future::join_all(far_pts.iter().map(|(_, c)| probe(c.clone()))),
                async {
                    match far_past_ceiling {
                        Some(c) => Some(probe(c).await),
                        None => None,
                    }
                },
                async {
                    if prefetch_4096_tail {
                        refine_contiguous_tail_inner(scale, first, 4096, 6144, false, probe).await
                    } else {
                        None
                    }
                }
            );
            let final_reached = absorb_tier(far_pts, far_found, far_ceiling_res);
            if final_reached == 4096 {
                prefetched_tail = tail_opt;
            }
        }
    }

    // Sort points & outcomes ascending by page multiple so contiguity & miss checks
    // inspect every probed checkpoint in strict order regardless of tier order.
    points.sort_by_key(|(m, _)| *m);
    outcomes.sort_by_key(|(m, _)| *m);

    let next = SIZE_DENSE_ALL
        .iter()
        .copied()
        .find(|&m| m > reached)
        .unwrap_or(reached * 2);

    let found_scope_end = outcomes.iter().any(|(m, o)| {
        *m > reached && matches!(o, DenseProbeOutcome::Empty | DenseProbeOutcome::OutOfScope)
    });
    // Only record `proven_miss_key` when a probe strictly past `reached` returned
    // genuinely empty AND no out-of-scope follow-on key family was seen.
    let proven_miss_key = if post_scope_key.is_none() {
        points
            .iter()
            .zip(&outcomes)
            .find(|((m, _), (_, o))| *m > reached && matches!(o, DenseProbeOutcome::Empty))
            .map(|((_, c), _)| c.clone())
    } else {
        None
    };
    let full_space =
        hit_space_ceiling && !found_scope_end && points.last().is_some_and(|(m, _)| *m == reached);

    // Verify contiguity & linearity across every checkpoint `<= reached`:
    // zero interior misses, at least 2 hits, and every hit sits within
    // `1.15 * m + 1.5` spans of its probe point (rules out sparse gaps or
    // strongly skewed distributions).
    let mut interior_hits = 0usize;
    let mut linear_ok = reached >= 4 && (found_scope_end || full_space);
    if linear_ok {
        for (m, o) in &outcomes {
            if *m > reached {
                break;
            }
            match o {
                DenseProbeOutcome::InScope(k) => {
                    interior_hits += 1;
                    let in_band = scale
                        .spans_to(k)
                        .is_some_and(|s| s >= (*m as f64) * 0.85 && s <= (*m as f64) * 1.15 + 1.5);
                    if !in_band {
                        linear_ok = false;
                        break;
                    }
                }
                DenseProbeOutcome::OutOfScope | DenseProbeOutcome::Empty => {
                    linear_ok = false;
                    break;
                }
                DenseProbeOutcome::Err => {
                    // Transient single-probe error: ignore if enough linear hits exist.
                }
            }
        }
        if interior_hits < 2 {
            linear_ok = false;
        }
    }

    Ok(Some(DenseRunSizing {
        reached,
        next,
        contiguous: linear_ok,
        last_hit_key,
        proven_miss_key,
        post_scope_key,
        prefetched_tail,
    }))
}

/// Synthesize integer-page-aligned cut strings stepping by `step_pages` across
/// `(from_spans, to_spans)` in pure CPU memory (0 RTTs, 0 probes). Aligning
/// segment widths to whole pages prevents fractional-page overshoot (e.g.
/// 5.07 pages/segment forcing 6 RTTs and 1 wasted overshoot request per segment).
#[allow(clippy::too_many_arguments)]
pub(crate) fn synthesize_scale_cuts_step(
    first: &str,
    last: &str,
    floor: &str,
    from_spans: f64,
    to_spans: f64,
    step_pages: f64,
    max_cuts: usize,
    upper_bound: Option<&str>,
) -> Option<Vec<String>> {
    let scale = RunScale::new(first, last, floor)?;
    Some(synthesize_scale_cuts_step_with_scale(
        &scale,
        first,
        from_spans,
        to_spans,
        step_pages,
        max_cuts,
        upper_bound,
    ))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn synthesize_scale_cuts_step_with_scale(
    scale: &RunScale,
    first: &str,
    from_spans: f64,
    to_spans: f64,
    step_pages: f64,
    max_cuts: usize,
    upper_bound: Option<&str>,
) -> Vec<String> {
    if max_cuts == 0 || to_spans <= from_spans || step_pages <= 0.0 {
        return Vec::new();
    }
    let mut cuts = Vec::with_capacity(max_cuts.min(1024));
    let mut k = 1usize;
    while cuts.len() < max_cuts {
        let pos = from_spans + (k as f64) * step_pages;
        if pos >= to_spans {
            break;
        }
        let scaled = (pos * 1000.0).round() as u128;
        if let Some(c) = scale.at_fraction(scaled, 1000)
            && c.as_str() > first
            && upper_bound.is_none_or(|hi| c.as_str() < hi)
            && cuts.last().is_none_or(|prev| prev != &c)
        {
            cuts.push(c);
        }
        k += 1;
    }
    cuts
}

/// Pinpoint the true end of a contiguous flat run inside `(reached, next)` with
/// a single concurrent round of `TAIL_PROBES` `max-keys=1` probes (default 32):
/// narrows a 1.5x sizing interval to within `<= 1.5%` (typically `>= 99%` of
/// the true run) in 1 RTT and ~32 probes instead of 512–1,024 scale probes.
pub(crate) async fn refine_contiguous_tail<F, Fut>(
    first: &str,
    last: &str,
    floor: &str,
    reached: u64,
    next: u64,
    probe: &F,
) -> Option<(f64, String)>
where
    F: Fn(String) -> Fut + Send + Sync + ?Sized,
    Fut: Future<Output = Result<Option<String>, String>> + Send,
{
    let scale = RunScale::new(first, last, floor)?;
    let erased = |k: String| -> KeyProbeFut<'_> { Box::pin(probe(k)) };
    refine_contiguous_tail_inner(&scale, first, reached, next, false, &erased).await
}

pub(crate) async fn refine_contiguous_tail_inner(
    scale: &RunScale,
    first: &str,
    reached: u64,
    next: u64,
    allow_fractional_unit_span: bool,
    probe: KeyProbe<'_>,
) -> Option<(f64, String)> {
    let span_pages = next.saturating_sub(reached) as usize;
    if span_pages == 0 || (!allow_fractional_unit_span && span_pages <= 1) {
        return None;
    }
    // Up to 52 evenly spaced probes across a <=1.5x interval guarantee step size
    // <= 0.5 / 53 = 0.94%, proving >= 99.06% coverage of large runs in 1 RTT,
    // while capping probes to `span_pages - 1` avoids firing 52 requests on
    // small buckets whose `(reached, next)` gap is only a handful of pages.
    const TAIL_PROBES: usize = 52;
    let probe_count = if allow_fractional_unit_span && span_pages == 1 {
        16
    } else {
        TAIL_PROBES.min(span_pages.saturating_sub(1))
    };
    let span = span_pages as f64;
    let mut points: Vec<(f64, String)> = Vec::with_capacity(probe_count);
    for j in 1..=probe_count {
        let pos = reached as f64 + span * (j as f64) / ((probe_count + 1) as f64);
        let scaled = (pos * 1000.0).round() as u128;
        if let Some(c) = scale.at_fraction(scaled, 1000)
            && c.as_str() > first
            && points.last().is_none_or(|(_, prev)| prev != &c)
        {
            points.push((pos, c));
        }
    }
    if points.is_empty() {
        return None;
    }
    let found = futures_util::future::join_all(points.iter().map(|(_, c)| probe(c.clone()))).await;
    let mut best: Option<(f64, String)> = None;
    for ((pos, _), res) in points.into_iter().zip(found) {
        if let Some(key) = res
            .ok()
            .flatten()
            .filter(|k| k.as_str() > first && k.starts_with(&scale.scope))
        {
            let actual_pos = scale.spans_to(&key).unwrap_or(pos).max(pos);
            if best.as_ref().is_none_or(|(bp, _)| actual_pos > *bp) {
                best = Some((actual_pos, key));
            }
        }
    }
    best
}

/// Candidates `scale_cuts` probes for `target` cuts: two per cut, one round
/// of probes, at most `MAX_SCALE_CANDIDATES`.
pub(crate) fn scale_candidates(target: usize) -> usize {
    (target * 2).min(MAX_SCALE_CANDIDATES)
}

/// Candidates of a second scale round, spread over the extent the first one
/// found: nearly all land inside the run, on distinct keys, so a quarter
/// more than the cuts wanted makes up for the few that do not.
pub(crate) fn second_round_candidates(target: usize) -> usize {
    (target + target.div_ceil(4)).min(MAX_SCALE_CANDIDATES)
}

/// Most candidates one scale round probes, and so about the most cuts it
/// returns: a share past it (a window opened to 1,024 slots: six cores at
/// 200 ms asks for 1,023) is judged by what a round can return.  Up to 1.11
/// such a share voided the round and fell back to bisection (5M keys: 26
/// round trips, the last cut at 80% of the run).  Asking more of a round
/// measured no faster for 5M keys and cost a third more requests.
pub(crate) const MAX_SCALE_CANDIDATES: usize = 512;

/// Up to `target` cuts of a flat run in one round, read off its scale, also
/// returning the 1-indexed farthest candidate position (`1..=candidates`) that
/// landed inside the run so a second round estimates the true extent even if
/// intermediate candidates fell in a gap.
pub(crate) async fn scale_cuts_with_extent<F, Fut>(
    first: &str,
    last: &str,
    floor: &str,
    upto: u64,
    target: usize,
    candidates: usize,
    probe: &F,
) -> Result<Option<(Vec<String>, usize)>, String>
where
    F: Fn(String) -> Fut + Send + Sync + ?Sized,
    Fut: Future<Output = Result<Option<String>, String>> + Send,
{
    let erased = |k: String| -> KeyProbeFut<'_> { Box::pin(probe(k)) };
    scale_cuts_with_extent_erased(first, last, floor, upto, target, candidates, &erased).await
}

pub(crate) async fn scale_cuts_with_extent_erased(
    first: &str,
    last: &str,
    floor: &str,
    upto: u64,
    target: usize,
    candidates: usize,
    probe: KeyProbe<'_>,
) -> Result<Option<(Vec<String>, usize)>, String> {
    let Some(scale) = RunScale::new(first, last, floor) else {
        return Ok(None);
    };
    if target == 0 {
        return Ok(Some((Vec::new(), 0)));
    }
    let n = candidates.max(1) as u128;
    let mut probe_points: Vec<(usize, String)> = Vec::new();
    for j in 1..=n {
        if let Some(c) = scale.at_fraction(u128::from(upto.max(1)) * j, n + 1)
            && c.as_str() > first
            && probe_points.last().is_none_or(|(_, prev)| prev != &c)
        {
            probe_points.push((j as usize, c));
        }
    }
    let found =
        futures_util::future::join_all(probe_points.iter().map(|(_, c)| probe(c.clone()))).await;
    let mut cuts: Vec<String> = Vec::new();
    let mut farthest_pos: usize = 0;
    for ((pos, _), key) in probe_points.iter().zip(found) {
        // A probe that failed or gave up is a cut fewer, not a failed round.
        if let Some(key) = key
            .ok()
            .flatten()
            .filter(|k| k.as_str() > first && k.starts_with(&scale.scope))
        {
            farthest_pos = farthest_pos.max(*pos);
            cuts.push(key);
        }
    }
    cuts.sort();
    cuts.dedup();
    let len = cuts.len();
    if len > target {
        // Evenly, ending at the farthest: the last segment holds no more
        // than the others.
        cuts = (1..=target)
            .map(|i| cuts[i * len / target - 1].clone())
            .collect();
    }
    Ok(Some((cuts, farthest_pos)))
}

#[cfg(test)]
#[path = "flat_cut_tests.rs"]
mod tests;
