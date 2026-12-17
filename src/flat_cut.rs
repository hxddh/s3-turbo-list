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

#[cfg(test)]
fn hex_shaped(key: &str, d: usize) -> Option<bool> {
    match hex_shape(key, d)? {
        HexShape::Lower | HexShape::UuidAllDigits => Some(false),
        HexShape::Upper => Some(true),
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
fn spread(a: u64, b: u64, count: usize) -> Vec<u64> {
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
async fn probe_scoped<F, Fut>(
    probe: &F,
    start_after: Option<String>,
    lo: &str,
    end: Option<&str>,
    scope: &str,
) -> Result<Option<String>, String>
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<Option<String>, String>>,
{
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
        let points = spread(a as u64, top as u64, PROBE_FANOUT);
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
            None => spread(u64::from(a) + 1, u64::from(b), PROBE_FANOUT),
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
pub(crate) async fn discover_high_key<F, Fut>(
    listing_prefix: &str,
    lo: &str,
    end: Option<&str>,
    probe: &F,
) -> Result<Option<String>, String>
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<Option<String>, String>>,
{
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
            char::MAX as u32
        };
        if (current as u32) < ceiling {
            let scope = high[..pos].to_string();
            // A digit or hex character usually climbs within digits, hex
            // (`0-9A-F` / `0-9a-f`), or alphanumerics: probe the remaining
            // characters in that block plus key alphabet boundaries at once so
            // decimal and hex positions both resolve in a single round.
            // Past ASCII the domain spans a million code points while a
            // script's keys use a narrow block: step geometrically first.
            let first_round: Vec<u64> = if shared_sep {
                vec![u64::from(current) + 1]
            } else if current.is_ascii_digit() {
                let mut pts: Vec<u64> = (u64::from(current) + 1..=u64::from('9')).collect();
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
                let mut pts: Vec<u64> = (u64::from(current) + 1..=u64::from(block_end)).collect();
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
                (0..PROBE_FANOUT as u32)
                    .map(|j| u64::from(current) + 4u64.pow(j))
                    .chain(std::iter::once(u64::from(ceiling)))
                    .collect()
            } else {
                Vec::new()
            };
            let found = search_last_present(current as u32, ceiling, first_round, |v| {
                let c = char::from_u32(v).unwrap_or('\u{E000}');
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
pub(crate) async fn find_flat_cut<F, Fut>(
    listing_prefix: &str,
    lo: &str,
    end: Option<&str>,
    known_high: Option<&str>,
    probe: &F,
) -> Result<FlatCut, String>
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<Option<String>, String>>,
{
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

    let Some(high) = discover_high_key(listing_prefix, lo, end, probe).await? else {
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
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<Option<String>, String>>,
{
    let in_range =
        |key: &str| key > lo && key.starts_with(listing_prefix) && end.is_none_or(|e| key < e);
    if k <= 1 && end.is_none() {
        let one = find_flat_cut(listing_prefix, lo, None, known_high, probe).await?;
        return Ok((one.cut.into_iter().collect(), one.high));
    }
    let mut estimated: Option<String> = None;
    let upper: Option<String> = match end {
        Some(e) if e.starts_with(listing_prefix) => Some(e.to_string()),
        _ => match known_high.filter(|h| in_range(h)) {
            Some(h) => Some(h.to_string()),
            None => {
                estimated = discover_high_key(listing_prefix, lo, end, probe).await?;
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
                let n = positions.len();
                let mut b2_cands = Vec::with_capacity(4);
                let picks: Vec<usize> = if n <= 4 {
                    positions
                } else {
                    (0..4).map(|j| positions[j * (n - 1) / 3]).collect()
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
        let one = find_flat_cut(listing_prefix, lo, end, known_high, probe).await?;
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

/// Page spans past a run's first key probed when sizing it (one concurrent
/// round): 2x geometric steps from 2 up to 16,384 pages. Tightening from 4x
/// to 2x guarantees `upto <= 2 * actual_pages`, so `scale_cuts` (`2 * target`
/// candidates) lands >= `target` real keys inside the run in a single round
/// instead of needing a second scale round.
const SIZE_POINTS: [u64; 14] = [
    2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384,
];
/// Further 2x points, probed in a second round only for a run that reaches the
/// last of `SIZE_POINTS`: up to about a million pages (a billion keys).
const SIZE_FAR_POINTS: [u64; 6] = [32_768, 65_536, 131_072, 262_144, 524_288, 1_048_576];
/// Single-round ~1.3x dense points covering 2..=1,048,576 pages (up to ~1B
/// keys) in one RTT for single flat runs: guarantees `upto <= 1.3 * actual`,
/// so >= 77% of a contiguous run launches at RTT 2 with zero overshoot.
const SIZE_DENSE_POINTS: [u64; 43] = [
    2, 3, 5, 7, 10, 14, 20, 28, 38, 52, 70, 95, 130, 175, 235, 315, 420, 560, 740, 980, 1280, 1680,
    2200, 2880, 3760, 4900, 6400, 8320, 10_800, 14_000, 18_200, 23_700, 30_800, 40_000, 52_000,
    67_600, 88_000, 114_400, 148_700, 193_300, 251_300, 524_288, 1_048_576,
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
    /// alphabet for an alphanumeric one.
    alphabet: Vec<u8>,
}

impl RunScale {
    /// The number system `first..last` is written in, found where they first
    /// differ (as the cut candidates do), never reaching back into `floor`
    /// (the prefix they were listed under).  `None` when they do not differ
    /// in a digit or alphanumeric position.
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
        None
    }

    /// True when this scale's modeled token advances by only a tiny integer
    /// step (`<= 4`) while the suffix after the token varies between `first`
    /// and `last` (e.g. `dt=2025-12-01-item-0000` vs `dt=2025-12-02-bravo-0489`).
    /// Each integer step can then hide an entire multi-page subtree, so a small
    /// `reached` count must not cap budget or skip residual bisection.
    pub(crate) fn has_coarse_varying_suffix(&self, first: &str, last: &str) -> bool {
        let token_end = self.scope.len() + self.width;
        self.hi.saturating_sub(self.lo) <= 4
            && first.len() > token_end
            && last.len() > token_end
            && first[token_end..] != last[token_end..]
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
        let radix = self.alphabet.len() as u128;
        let offset = mul_div_u128(self.hi - self.lo, num, den.max(1))?;
        let mut v = self.lo.checked_add(offset)?;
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

    /// The smallest key strictly greater than every key sharing the maximum
    /// `width`-digit value of this scale (e.g. `"fffg"` for 4-digit hex
    /// `"0000"`..`"ffff"`), used to detect post-alphabet tails like `"zzz/"`.
    pub(crate) fn past_ceiling_key(&self) -> Option<String> {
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

/// Estimate how many keys a flat run holds from one page of it: `first` and
/// `last` are that page's first and last key and `page_keys` how many it
/// holds.  One concurrent round of probes, one per point of `SIZE_POINTS`
/// page spans past `first`; the run reaches the farthest point whose probe
/// still finds a key under the run's scope, and ends before the next one.
/// `None` when the keys have no numeric reading to extrapolate along.
#[cfg(test)]
pub(crate) async fn estimate_run_keys<F, Fut>(
    first: &str,
    last: &str,
    page_keys: usize,
    floor: &str,
    probe: &F,
) -> Result<Option<u64>, String>
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<Option<String>, String>>,
{
    Ok(size_run_pages(first, last, floor, probe)
        .await?
        .map(|sized| {
            // The run ends between `reached` and `next`: take the middle,
            // geometrically.
            let pages = ((sized.reached * sized.next) as f64).sqrt();
            (page_keys.max(1) as f64 * pages) as u64
        }))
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
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<Option<String>, String>>,
{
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
        let (far_reached, far_post) = farthest(&SIZE_FAR_POINTS, false).await;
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
}

/// Single-RTT ~1.5x sizing for a flat run (covers 2..=1,048,576 pages in one
/// concurrent round of at most 33 `max-keys=1` probes), also verifying
/// contiguity and linear density for zero-RTT synthetic cut generation.
pub(crate) async fn size_run_pages_dense<F, Fut>(
    first: &str,
    last: &str,
    floor: &str,
    probe: &F,
) -> Result<Option<DenseRunSizing>, String>
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<Option<String>, String>>,
{
    let Some(scale) = RunScale::new(first, last, floor) else {
        return Ok(None);
    };
    size_run_pages_dense_with_scale(&scale, first, probe).await
}

pub(crate) async fn size_run_pages_dense_with_scale<F, Fut>(
    scale: &RunScale,
    first: &str,
    probe: &F,
) -> Result<Option<DenseRunSizing>, String>
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<Option<String>, String>>,
{
    #[derive(Debug)]
    enum DenseProbeOutcome {
        InScope(String),
        OutOfScope,
        Empty,
        Err,
    }

    let points: Vec<(u64, String)> = SIZE_DENSE_POINTS
        .iter()
        .map_while(|&m| scale.at(m).map(|c| (m, c)))
        .collect();
    let hit_space_ceiling = points.len() < SIZE_DENSE_POINTS.len();
    let past_ceiling = hit_space_ceiling
        .then(|| scale.past_ceiling_key())
        .flatten();
    let (found, ceiling_res) = tokio::join!(
        futures_util::future::join_all(points.iter().map(|(_, c)| probe(c.clone()))),
        async {
            match past_ceiling {
                Some(c) => Some(probe(c).await),
                None => None,
            }
        }
    );

    let mut reached = 1u64;
    let mut last_hit_key: Option<String> = None;
    let mut post_scope_key: Option<String> = None;
    let mut note_post_scope = |k: String| {
        if post_scope_key
            .as_deref()
            .is_none_or(|prev| k.as_str() < prev)
        {
            post_scope_key = Some(k);
        }
    };
    let mut outcomes: Vec<(u64, DenseProbeOutcome)> = Vec::with_capacity(points.len());
    for ((m, _), res) in points.iter().zip(found) {
        match res {
            Ok(Some(k)) if k.as_str() > first && k.starts_with(&scale.scope) => {
                if *m >= reached {
                    reached = *m;
                    last_hit_key = Some(k.clone());
                }
                outcomes.push((*m, DenseProbeOutcome::InScope(k)));
            }
            Ok(Some(k)) if k.as_str() > first => {
                note_post_scope(k);
                outcomes.push((*m, DenseProbeOutcome::OutOfScope));
            }
            Ok(_) => {
                outcomes.push((*m, DenseProbeOutcome::Empty));
            }
            Err(_) => {
                outcomes.push((*m, DenseProbeOutcome::Err));
            }
        }
    }
    if let Some(Ok(Some(k))) = ceiling_res
        && k.as_str() > first
        && !k.starts_with(&scale.scope)
    {
        note_post_scope(k);
    }

    let next = SIZE_DENSE_POINTS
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
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<Option<String>, String>>,
{
    let scale = RunScale::new(first, last, floor)?;
    refine_contiguous_tail_inner(&scale, first, reached, next, false, probe).await
}

/// Like [`refine_contiguous_tail`], but also probes fractionally across a
/// 1-span gap (`next - reached == 1`, used for wide-prefix series where a
/// single span covers ~1,000 prefixes).
pub(crate) async fn refine_contiguous_tail_fractional_with_scale<F, Fut>(
    scale: &RunScale,
    first: &str,
    reached: u64,
    next: u64,
    probe: &F,
) -> Option<(f64, String)>
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<Option<String>, String>>,
{
    refine_contiguous_tail_inner(scale, first, reached, next, true, probe).await
}

async fn refine_contiguous_tail_inner<F, Fut>(
    scale: &RunScale,
    first: &str,
    reached: u64,
    next: u64,
    allow_fractional_unit_span: bool,
    probe: &F,
) -> Option<(f64, String)>
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<Option<String>, String>>,
{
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
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<Option<String>, String>>,
{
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
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn cand(lo: &str, hi: &str) -> Option<String> {
        flat_cut_candidate(lo, "", hi)
    }

    fn assert_inside(lo: &str, hi: &str) -> String {
        let c = cand(lo, hi).unwrap_or_else(|| panic!("no candidate for ({lo}, {hi})"));
        assert!(
            c.as_str() > lo && c.as_str() < hi,
            "{c} not in ({lo}, {hi})"
        );
        c
    }

    #[test]
    fn test_digit_run_midpoint_ignores_constant_suffix() {
        let c = assert_inside(
            "obj-000000001.snappy.parquet",
            "obj-000199000.snappy.parquet",
        );
        // Truncated right after the numeric run: the suffix plays no part.
        assert_eq!(c, "obj-000099500");
        let c = assert_inside(
            "data/part-000000000-c000.snappy.parquet",
            "data/part-000200000-c000.snappy.parquet",
        );
        assert_eq!(c, "data/part-000100000");
    }

    #[test]
    fn test_digit_run_reaches_back_over_shared_digits() {
        // The keys first differ at the 4th digit; the whole run is one number.
        let c = assert_inside("k-0001234", "k-0009876");
        assert_eq!(c, "k-0005555");
    }

    #[test]
    fn test_digit_runs_of_unequal_width_keep_lexicographic_order() {
        // "10" < "9" lexicographically; padded they are 10 and 90.
        assert_eq!(assert_inside("v-10", "v-9"), "v-50");
        // Run ends in `lo` before `hi`'s: "12" vs "3456" → 1200 and 3456.
        assert_eq!(assert_inside("v-12.x", "v-3456.x"), "v-2328");
    }

    #[test]
    fn test_hex_keys_split_in_the_middle_of_the_alphabet() {
        // Digits then lower-case letters, skipping the punctuation and
        // upper-case letters between them.
        assert_eq!(assert_inside("0a3f", "f91c"), "7");
        assert_eq!(assert_inside("0000", "FFFF"), "7");
        assert_eq!(assert_inside("a000", "f000"), "c");
    }

    #[test]
    fn test_adjacent_hex_characters_take_one_more_position() {
        // '9' and 'a' are neighbours in hex: the cut goes one position deeper
        // instead of into punctuation no key uses.
        assert_eq!(assert_inside("9c3f.bin", "a07b.bin"), "9e");
        assert_eq!(assert_inside("3a7f", "4c21"), "43");
        // Upper-case and mixed alphanumerics stay inside their alphabet.
        let c = assert_inside("Kx9", "Lb2");
        assert!(c.bytes().all(|b| b.is_ascii_alphanumeric()), "{c}");
    }

    #[test]
    fn test_non_alphanumeric_uses_code_point_midpoint() {
        assert_eq!(assert_inside("a!", "a/"), "a(");
    }

    #[test]
    fn test_unicode_keys_stay_valid_utf8() {
        for (a, b) in [
            ("中文键", "中文钥"),
            ("日本/ア", "日本/ン"),
            ("a中", "a文"),
            ("é1", "ê1"),
            ("中文一", "中文丁"),
        ] {
            let (lo, hi) = if a < b { (a, b) } else { (b, a) };
            let c = assert_inside(lo, hi);
            assert!(std::str::from_utf8(c.as_bytes()).is_ok());
        }
        // Midpoint that would land on a surrogate code point skips them.
        let c = assert_inside("\u{D000}", "\u{E800}");
        assert!(
            c.chars()
                .all(|ch| !(0xD800..=0xDFFF).contains(&(ch as u32)))
        );
    }

    #[test]
    fn test_adjacent_characters_descend_into_the_low_subtree() {
        // No character between '4' and '5': cut inside lo's subtree.
        let c = assert_inside("obj-4.snappy", "obj-5.snappy");
        assert!(c.starts_with("obj-4"), "{c}");
        let c = assert_inside("ab", "ac");
        assert!(c.starts_with("ab"), "{c}");
    }

    #[test]
    fn test_no_candidate_between_adjacent_keys() {
        // `lo` is a prefix of `hi` and nothing sorts between their tails.
        assert_eq!(cand("a", "a "), None);
        assert_eq!(cand("a", "a"), None);
        assert_eq!(cand("b", "a"), None);
        // Adjacent characters with `lo` at the ASCII ceiling still descend.
        assert_inside("a~", "b");
    }

    #[test]
    fn test_candidate_respects_listing_prefix() {
        let c = flat_cut_candidate("logs/0001", "logs/", "logs/9999").unwrap();
        assert_eq!(c, "logs/5000");
        let c = flat_cut_candidate("logs0", "logs0", "logs1").unwrap();
        assert!(c.starts_with("logs0"), "{c}");
    }

    /// Max-keys=1 probe over a sorted key set, counting requests.
    fn probe_over(
        keys: Arc<Vec<String>>,
        count: Arc<AtomicUsize>,
    ) -> impl Fn(String) -> std::future::Ready<Result<Option<String>, String>> {
        move |sa: String| {
            count.fetch_add(1, Ordering::Relaxed);
            let i = keys.partition_point(|k| k.as_str() <= sa.as_str());
            std::future::ready(Ok(keys.get(i).cloned()))
        }
    }

    fn position(keys: &[String], key: &str) -> usize {
        keys.partition_point(|k| k.as_str() < key)
    }

    #[tokio::test]
    async fn test_open_range_cut_lands_near_the_middle() {
        for shape in [
            "obj-{:09}.snappy.parquet",
            "data/part-{:09}-c000.snappy.parquet",
        ] {
            let keys: Vec<String> = (0..200_000)
                .map(|i| shape.replace("{:09}", &format!("{:09}", i)))
                .collect();
            let keys = Arc::new(keys);
            let count = Arc::new(AtomicUsize::new(0));
            let probe = probe_over(Arc::clone(&keys), Arc::clone(&count));
            let found = find_flat_cut("", &keys[0], None, None, &probe)
                .await
                .unwrap();
            let cut = found.cut.unwrap();
            let at = position(&keys, &cut);
            assert!((90_000..=110_000).contains(&at), "cut {cut} at {at}");
            let high = found.high.unwrap();
            assert!(position(&keys, &high) >= 198_000, "high {high}");
            let probes = count.load(Ordering::Relaxed);
            assert!(probes <= 120, "{probes} probes");

            // With the high key known, a later cut is a single probe.
            count.store(0, Ordering::Relaxed);
            let found = find_flat_cut("", &cut, None, Some(&high), &probe)
                .await
                .unwrap();
            let at2 = position(&keys, &found.cut.unwrap());
            assert!((140_000..=160_000).contains(&at2), "second cut at {at2}");
            assert_eq!(count.load(Ordering::Relaxed), 1);
        }
    }

    #[tokio::test]
    async fn test_bounded_range_cut_is_one_probe() {
        let keys: Arc<Vec<String>> = Arc::new(
            (0..10_000)
                .map(|i| format!("obj-{:09}.snappy.parquet", i))
                .collect(),
        );
        let count = Arc::new(AtomicUsize::new(0));
        let probe = probe_over(Arc::clone(&keys), Arc::clone(&count));
        let found = find_flat_cut("", &keys[1000], Some(&keys[3000]), None, &probe)
            .await
            .unwrap();
        assert_eq!(found.cut.as_deref(), Some(keys[2000].as_str()));
        assert_eq!(count.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn test_skewed_range_falls_back_to_estimating_the_high_key() {
        // Keys cluster far below the exclusive end bound.
        let mut keys: Vec<String> = (0..1000).map(|i| format!("a-{:04}", i)).collect();
        keys.push("z".to_string());
        let keys = Arc::new(keys);
        let count = Arc::new(AtomicUsize::new(0));
        let probe = probe_over(Arc::clone(&keys), Arc::clone(&count));
        let found = find_flat_cut("", "a-0000", Some("z"), None, &probe)
            .await
            .unwrap();
        let at = position(&keys, &found.cut.unwrap());
        assert!((400..=600).contains(&at), "cut at {at}");
    }

    #[tokio::test]
    async fn test_hex_and_unicode_ranges_cut_inside() {
        let hex: Vec<String> = {
            let mut v: Vec<String> = (0u64..5000)
                .map(|i| format!("{:016x}", i.wrapping_mul(0x9E37_79B9_7F4A_7C15)))
                .collect();
            v.sort();
            v
        };
        let uni: Vec<String> = {
            let mut v: Vec<String> = (0u32..3000)
                .map(|i| format!("文件/{}-{:04}", char::from_u32(0x4E00 + i % 50).unwrap(), i))
                .collect();
            v.sort();
            v
        };
        for (keys, lo_frac, hi_frac) in [(hex, 25, 75), (uni, 10, 90)] {
            let n = keys.len();
            let keys = Arc::new(keys);
            let probe = probe_over(Arc::clone(&keys), Arc::new(AtomicUsize::new(0)));
            let found = find_flat_cut("", &keys[0], None, None, &probe)
                .await
                .unwrap();
            let at = position(&keys, &found.cut.unwrap());
            assert!(
                at > n * lo_frac / 100 && at < n * hi_frac / 100,
                "cut at {at} of {n}"
            );
        }
    }

    #[tokio::test]
    async fn test_adjacent_real_keys_have_no_cut() {
        let keys = Arc::new(vec!["k1".to_string(), "k2".to_string()]);
        let probe = probe_over(Arc::clone(&keys), Arc::new(AtomicUsize::new(0)));
        let found = find_flat_cut("", "k1", Some("k2"), None, &probe)
            .await
            .unwrap();
        assert_eq!(found.cut, None);
        // Open range with a single key after lo: that key is the only cut.
        let found = find_flat_cut("", "k1", None, None, &probe).await.unwrap();
        assert_eq!(found.cut.as_deref(), Some("k2"));
        let found = find_flat_cut("", "k2", None, None, &probe).await.unwrap();
        assert_eq!(found, FlatCut::default());
    }

    #[tokio::test]
    async fn test_probe_error_aborts_the_search() {
        let probe = |_sa: String| std::future::ready(Err::<Option<String>, _>("boom".to_string()));
        assert!(find_flat_cut("", "a", None, None, &probe).await.is_err());
    }

    #[test]
    fn test_run_scale_extrapolates_along_the_number() {
        let s = RunScale::new(
            "data/part-000000000-c000.snappy.parquet",
            "data/part-000000999-c000.snappy.parquet",
            "data/",
        )
        .unwrap();
        assert_eq!(s.scope, "data/part-");
        assert_eq!(s.at(1).as_deref(), Some("data/part-000000999"));
        // And the other way: how far along a key lies, in page spans.
        let spans = s.spans_to("data/part-000009990").unwrap();
        assert!((spans - 10.0).abs() < 0.01, "{spans}");
        assert_eq!(s.spans_to("logs/part-000000001"), None);
        assert_eq!(s.at(64).as_deref(), Some("data/part-000063936"));
        // Past the digit run's width: no candidate.
        assert_eq!(s.at(10_000_000), None);
        // Hex keys read over their own alphabet, from the start of the run.
        let s = RunScale::new("00a3f1b2c4d5e6f7.bin", "0148cd02e1f3a4b5.bin", "").unwrap();
        assert_eq!(s.scope, "");
        let c = s.at(2).unwrap();
        assert!(
            c.as_str() > "0148cd" && c.bytes().all(|b| b.is_ascii_hexdigit()),
            "{c}"
        );
        // The floor is never reached back into, and a run needs a number.
        let s = RunScale::new("logs/2024-01", "logs/2024-09", "logs/2024-").unwrap();
        assert_eq!(s.scope, "logs/2024-");
        assert_eq!(RunScale::new("a/x.txt", "a/x.txt", "a/"), None);
        assert_eq!(RunScale::new("a/x-!", "a/x-~", "a/"), None);
    }

    #[test]
    fn test_hex_keys_are_read_in_the_whole_hex_alphabet() {
        // Two page ends whose tails show letters only up to `c`: still hex.
        assert_eq!(infer_alphabet("0000a3b1", "0002c907"), b"0123456789abcdef");
        assert_eq!(infer_alphabet("0000A3B1", "0002C907"), b"0123456789ABCDEF");
        // Letters past `f`, or both cases: as before.
        assert_eq!(infer_alphabet("a0", "g9").len(), 17);
        assert_eq!(infer_alphabet("aB", "cD"), b"ABCDabc");
        // UUID page ends whose leading groups show no letter at all: hex
        // by their later groups, not decimal (which reaches no key that
        // starts with a letter).
        let scale = RunScale::new(
            "00000027-4410-4a3d-9c1e-0123456789ab",
            "00032917-c0de-4f00-8b2a-ba9876543210",
            "",
        )
        .unwrap();
        assert_eq!(scale.alphabet, b"0123456789abcdef");
        // 16,384 page spans past the first key: about 0xca000000.
        assert!(scale.at(16_384).is_some_and(|k| k.as_str() > "c"));
        // Decimal keys stay decimal; other tails stay as before.
        let scale = RunScale::new("obj-000000123.parquet", "obj-000001122.parquet", "").unwrap();
        assert_eq!(scale.alphabet, b"0123456789");
        let scale = RunScale::new("logs/2024-01-01-0001", "logs/2024-01-01-0999", "logs/");
        assert_eq!(scale.unwrap().alphabet, b"0123456789");
        // Only the varying text counts: hex letters in the shared prefix do
        // not make decimal keys hex, other letters there do not hide a UUID.
        for prefix in ["ca-", "db-", "feed-", "deadbeef/"] {
            let first = format!("{prefix}0000000000");
            let last = format!("{prefix}0000004999");
            let scale = RunScale::new(&first, &last, "").unwrap();
            assert_eq!(scale.alphabet, b"0123456789", "{prefix}");
        }
        for prefix in ["event-", "user-", "order/"] {
            let first = format!("{prefix}00000027-4410-4a3d-9c1e-0123456789ab.json");
            let last = format!("{prefix}00032917-c0de-4f00-8b2a-ba9876543210.json");
            let scale = RunScale::new(&first, &last, "").unwrap();
            assert_eq!(scale.alphabet, b"0123456789abcdef", "{prefix}");
        }
        // Spark-style part names: the `-c000` after the number is not hex.
        let scale = RunScale::new(
            "part-000000000-c000.parquet",
            "part-000004999-c000.parquet",
            "",
        );
        assert_eq!(scale.unwrap().alphabet, b"0123456789");
        // A hash: letters in the group that varies.
        let scale = RunScale::new("x/00a3f1b2c4d5e6f7", "x/0148cd02e1f3a4b5", "x/").unwrap();
        assert_eq!(scale.alphabet, b"0123456789abcdef");
        // UUIDs that first differ in a later group.
        let scale = RunScale::new(
            "0000a000-0000-4000-8000-000000000000",
            "0000a000-0099-4fff-bfff-ffffffffffff",
            "",
        )
        .unwrap();
        assert_eq!(scale.alphabet, b"0123456789abcdef");
        // A token that runs on into letters past `f` is not hex.
        let scale = RunScale::new("k-00a1zz", "k-09b7zz", "").unwrap();
        assert_ne!(scale.alphabet, b"0123456789abcdef");
    }

    #[tokio::test]
    async fn test_a_run_past_the_near_points_is_sized_by_the_far_ones() {
        // `obj-000000000` .. 30M keys: 30,000 pages of 1,000. The near
        // points end at 4,096 pages; the second round tells it reaches
        // 16,384 but not 65,536 (one more round, only for such a run).
        let keys: u64 = 30_000_000;
        let rounds = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&rounds);
        let probe = move |after: String| {
            counted.fetch_add(1, Ordering::Relaxed);
            let digits: String = after["obj-".len()..]
                .chars()
                .take_while(char::is_ascii_digit)
                .collect();
            let next = digits.parse::<u64>().map_or(0, |n| n + 1);
            async move { Ok((next < keys).then(|| format!("obj-{:09}", next))) }
        };
        let sized = size_run_pages("obj-000000000", "obj-000000999", "", &probe)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((sized.reached, sized.next), (16384, 32768));
        assert_eq!(sized.post_scope_key, None);
        // The last far point (about 1.05 billion keys) needs a tenth digit:
        // not probed.
        assert_eq!(
            rounds.load(Ordering::Relaxed),
            SIZE_POINTS.len() + SIZE_FAR_POINTS.len() - 1
        );
        // A run the near points bound sends no far probe.
        rounds.store(0, Ordering::Relaxed);
        let small = move |after: String| {
            let probe = probe.clone();
            async move {
                let key = probe(after).await?;
                Ok(key.filter(|k| k.as_str() < "obj-000500000"))
            }
        };
        let sized = size_run_pages("obj-000000000", "obj-000000999", "", &small)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((sized.reached, sized.next), (256, 512));
        assert_eq!(sized.post_scope_key, None);
        assert_eq!(rounds.load(Ordering::Relaxed), SIZE_POINTS.len());
    }

    #[tokio::test]
    async fn test_run_size_estimate_is_within_the_step() {
        for n in [1_050usize, 20_000, 180_000] {
            let keys: Vec<String> = (0..n)
                .map(|i| format!("data/leaf=07/part-{:09}-c000.snappy.parquet", i * 3))
                .chain(std::iter::once("data/leaf=08/part-0".to_string()))
                .collect();
            let keys = Arc::new(keys);
            let count = Arc::new(AtomicUsize::new(0));
            let probe = probe_over(Arc::clone(&keys), Arc::clone(&count));
            let est = estimate_run_keys(&keys[0], &keys[999], 1000, "data/leaf=07/", &probe)
                .await
                .unwrap()
                .unwrap() as usize;
            assert!(est >= n / 4 && est <= n * 4, "{n} keys estimated at {est}");
            assert!(count.load(Ordering::Relaxed) <= SIZE_POINTS.len() + SIZE_FAR_POINTS.len());
        }
        let hex: Vec<String> = {
            let mut v: Vec<String> = (0u64..100_000)
                .map(|i| format!("{:016x}.bin", i.wrapping_mul(0x9E37_79B9_7F4A_7C15)))
                .collect();
            v.sort();
            v
        };
        let keys = Arc::new(hex);
        let probe = probe_over(Arc::clone(&keys), Arc::new(AtomicUsize::new(0)));
        let est = estimate_run_keys(&keys[0], &keys[999], 1000, "", &probe)
            .await
            .unwrap()
            .unwrap();
        assert!((25_000..=400_000).contains(&est), "hex estimated at {est}");
        // No number to read: no estimate, and no probe spent.
        let count = Arc::new(AtomicUsize::new(0));
        let probe = probe_over(Arc::clone(&keys), Arc::clone(&count));
        let est = estimate_run_keys("a/x-!", "a/x-~", 1000, "a/", &probe).await;
        assert_eq!(est, Ok(None));
        assert_eq!(count.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn test_listing_prefix_scopes_the_search() {
        let keys: Vec<String> = (0..500)
            .map(|i| format!("logs/{:05}", i))
            .chain((0..500).map(|i| format!("other/{:05}", i)))
            .collect();
        let keys = Arc::new(keys);
        let base = probe_over(Arc::clone(&keys), Arc::new(AtomicUsize::new(0)));
        // A probe under a listing prefix only sees that prefix's keys.
        let probe = |sa: String| {
            let r = base(sa);
            async move { Ok(r.await?.filter(|k| k.starts_with("logs/"))) }
        };
        let found = find_flat_cut("logs/", "logs/00000", None, None, &probe)
            .await
            .unwrap();
        let cut = found.cut.unwrap();
        assert!(cut.starts_with("logs/"), "{cut}");
        let at = position(&keys, &cut);
        assert!((200..=300).contains(&at), "cut at {at}");
    }

    #[test]
    fn test_mul_div_u128_exact_without_intermediate_overflow() {
        // Basic path (no overflow).
        assert_eq!(mul_div_u128(100, 3, 4), Some(75));
        assert_eq!(mul_div_u128(0, u128::MAX, 1), Some(0));

        // Large numerator that overflows `a * b` in u128, but exact quotient fits.
        let big = 10u128.pow(34); // 10^34 * 16384 * 512 ~ 8.39e40 > u128::MAX, / 513 ~ 1.64e38 < u128::MAX
        assert!(big.checked_mul(16_384 * 512).is_none());
        let expected = (big / 513) * (16_384 * 512) + ((big % 513) * (16_384 * 512)) / 513;
        assert_eq!(mul_div_u128(big, 16_384 * 512, 513), Some(expected));
        // When the quotient itself exceeds u128::MAX, returns None.
        assert_eq!(mul_div_u128(10u128.pow(35), 16_384 * 512, 513), None);

        // Both `a` and `b` close to `u128::MAX`, `den > 2^64` exercises bit-by-bit fallback.
        let den = (1u128 << 100) + 12345;
        let a = den - 7;
        let b = den - 11;
        // (den - 7)(den - 11) = den^2 - 18*den + 77 => floor(/ den) = den - 18.
        assert_eq!(mul_div_u128(a, b, den), Some(den - 18));

        // Exact division by self returns the other operand.
        assert_eq!(
            mul_div_u128(u128::MAX, u128::MAX - 5, u128::MAX),
            Some(u128::MAX - 5)
        );

        // Quotient exceeding u128::MAX returns None.
        assert_eq!(mul_div_u128(u128::MAX, 2, 1), None);
    }

    #[test]
    fn test_run_scale_at_fraction_handles_wide_38_digit_and_base62_keys() {
        // 38-digit decimal keys spanning ~10^34 per page: previously
        // `(hi - lo).checked_mul(upto * j)` overflowed u128 for large `upto * j`
        // even though the divided offset fits easily in 38 digits.
        let first = format!("obj-{:038}", 1u128);
        let last = format!("obj-{:038}", 1u128 + 10u128.pow(32));
        let scale = RunScale::new(&first, &last, "").unwrap();
        let upto = 16_384u128;
        let n = 512u128;
        let cand = scale.at_fraction(upto * n, n + 1).unwrap();
        assert!(cand.starts_with("obj-"), "{cand}");
        assert!(cand.as_str() > last.as_str(), "{cand} <= {last}");

        // 20-char base62 keys (62^20 ~ 7e35, near u128::MAX).
        let first_b62 = "k/00000000000000000000";
        let last_b62 = "k/001Az000000000000000";
        let scale_b62 = RunScale::new(first_b62, last_b62, "k/").unwrap();
        let cand_b62 = scale_b62.at_fraction(500 * 512, 513).unwrap();
        assert!(cand_b62.starts_with("k/"), "{cand_b62}");
        assert!(cand_b62.as_str() > last_b62, "{cand_b62} <= {last_b62}");
    }

    #[test]
    fn test_hex_shaped_ignores_date_and_hex_hyphen_prefixes_before_uuid() {
        // Pure-digit first UUID group (`00032917`) with preceding date or hex
        // hyphen prefixes must still recognize the 8-4-4-4-12 UUID and use the
        // full hex alphabet (`0..=f`) without absorbing the prefix into case checks.
        let lower_cases = [
            "2026-12-06-00032917-c0de-4f1a-8b2c-1234567890ab",
            "db-00032917-c0de-4f1a-8b2c-1234567890ab",
            "ca-00032917-c0de-4f1a-8b2c-1234567890ab",
            "DB-00032917-c0de-4f1a-8b2c-1234567890ab",
            "2026-12-06-00032917-c0de-4f1a-8b2c-1234567890ab.json",
        ];
        for key in lower_cases {
            let d = key.find("00032917").unwrap() + 3;
            assert_eq!(
                super::hex_shaped(key, d),
                Some(false),
                "expected lowercase hex for {key}"
            );
            // Also verify RunScale uses full hex alphabet (`a..f` covered).
            let last = key.replacen("00032917", "00999999", 1);
            let scale = RunScale::new(key, &last, "").unwrap();
            assert_eq!(
                scale.alphabet.len(),
                16,
                "expected 16-char hex alphabet for {key}"
            );
            assert_eq!(scale.alphabet.last(), Some(&b'f'));
        }

        // Uppercase UUID with lowercase hex prefix `db-` still detects uppercase.
        let upper_key = "db-00032917-C0DE-4F1A-8B2C-1234567890AB";
        let d = upper_key.find("00032917").unwrap() + 2;
        assert_eq!(super::hex_shaped(upper_key, d), Some(true));

        // Decimal runs adjacent to hex labels remain decimal (None).
        assert_eq!(super::hex_shaped("ca-0000000123", 5), None);
        assert_eq!(super::hex_shaped("part-000000000-c000", 8), None);
    }
}

#[cfg(test)]
mod candidate_tests {
    use super::flat_cut_candidate;

    #[test]
    fn test_flat_cut_candidates_numeric_tail() {
        // Numeric tail: the cut lands at the numeric midpoint of the range,
        // strictly above the cursor.
        let candidate = flat_cut_candidate("obj-0014", "", "obj-0214").unwrap();
        assert!(candidate.as_str() > "obj-0014", "{}", candidate);
        assert_eq!(candidate, "obj-0114");
    }

    #[test]
    fn test_flat_cut_candidates_respect_end_bound() {
        let c = flat_cut_candidate("prefix-3/object-000123", "", "prefix-3/p").unwrap();
        assert!(c.as_str() > "prefix-3/object-000123", "{}", c);
        assert!(c.as_str() < "prefix-3/p", "{}", c);
    }

    #[test]
    fn test_flat_cut_candidates_listing_prefix_scopes_tail() {
        // The cut lies between two keys under the listing prefix, so the
        // candidate stays under the listing prefix scope.
        let c = flat_cut_candidate("logs/2026/abcdef", "logs/", "logs/2027/zz").unwrap();
        assert!(c.starts_with("logs/"), "{}", c);
    }

    #[test]
    fn test_flat_cut_candidates_empty_or_non_ascii_tail() {
        assert!(flat_cut_candidate("", "", "").is_none());
        // Multibyte keys yield valid UTF-8 candidates, never split characters.
        let c = flat_cut_candidate("中文键", "", "中文键键").unwrap();
        assert!(std::str::from_utf8(c.as_bytes()).is_ok());
        assert!(c.as_str() > "中文键" && c.as_str() < "中文键键", "{}", c);
    }

    #[tokio::test]
    async fn test_discover_high_key_hex_resolves_in_single_round_per_position() {
        let keys: Vec<String> = (0..4096u32).map(|i| format!("{i:04x}/obj")).collect();
        let probes = std::sync::atomic::AtomicUsize::new(0);
        let high = super::discover_high_key("", &keys[0], None, &|sa: String| {
            probes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let next = keys.iter().find(|k| k.as_str() > sa.as_str()).cloned();
            std::future::ready(Ok::<Option<String>, String>(next))
        })
        .await
        .unwrap()
        .unwrap();
        assert!(
            high.starts_with("0fff/"),
            "expected high near 0fff/, got {high}"
        );
        // Uppercase hex test as well (`0000/`..`FFFF/`).
        let ukeys: Vec<String> = (0..65536u32)
            .step_by(17)
            .map(|i| format!("{i:04X}/obj"))
            .collect();
        let high_upper = super::discover_high_key("", &ukeys[0], None, &|sa: String| {
            let next = ukeys.iter().find(|k| k.as_str() > sa.as_str()).cloned();
            std::future::ready(Ok::<Option<String>, String>(next))
        })
        .await
        .unwrap()
        .unwrap();
        assert!(
            high_upper.starts_with("FFF"),
            "expected uppercase hex high near FFF*, got {high_upper}"
        );
    }

    #[tokio::test]
    async fn test_refine_contiguous_tail_caps_probes_for_small_gap() {
        let probes = std::sync::atomic::AtomicUsize::new(0);
        let keys: Vec<String> = (0..12_000).map(|i| format!("obj-{i:06}")).collect();
        let res = super::refine_contiguous_tail(&keys[0], &keys[999], "", 10, 14, &|sa: String| {
            probes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let next = keys.iter().find(|k| k.as_str() > sa.as_str()).cloned();
            std::future::ready(Ok::<Option<String>, String>(next))
        })
        .await;
        assert!(res.is_some());
        assert_eq!(
            probes.load(std::sync::atomic::Ordering::Relaxed),
            3,
            "4-page gap should issue at most 3 probes, not 52"
        );
    }

    #[test]
    fn test_run_scale_spans_to_rejects_out_of_alphabet_and_computes_past_ceiling() {
        let scale = super::RunScale::new("0000/", "03e7/", "").unwrap();
        assert_eq!(scale.spans_to("0000/a"), Some(0.0));
        assert!(scale.spans_to("07ce/a").is_some());
        assert_eq!(
            scale.spans_to("zzz/a"),
            None,
            "out-of-alphabet key must return None instead of mapping digits to 0"
        );
        assert_eq!(scale.spans_to("/a"), None);
        assert_eq!(scale.past_ceiling_key().as_deref(), Some("fffg"));

        let dec = super::RunScale::new("p/0000/", "p/0999/", "p/").unwrap();
        assert_eq!(dec.spans_to("p/abcd/"), None);
        assert_eq!(dec.past_ceiling_key().as_deref(), Some("p/999:"));
    }

    #[tokio::test]
    async fn test_discover_high_key_short_circuits_when_lo_ge_end() {
        let probes = std::sync::atomic::AtomicUsize::new(0);
        let probe = |_sa: String| {
            probes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            std::future::ready(Ok::<Option<String>, String>(Some("z".to_string())))
        };
        assert_eq!(
            super::discover_high_key("", "m", Some("m"), &probe)
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            super::discover_high_key("", "z", Some("m"), &probe)
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            probes.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "discover_high_key must fire 0 probes when lo >= end"
        );
    }

    #[test]
    fn test_run_scale_from_samples_rejects_coarse_multi_segment_prefixes() {
        // Hive daily partitions spanning 2020..2022 (1,000 prefixes): leading
        // year token only spans 3 values and 99.8% of adjacent entries collide.
        let mut daily = Vec::with_capacity(1000);
        let days_in_month = [31u32, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
        'outer: for year in 2020u32..=2026 {
            for (m_idx, &days) in days_in_month.iter().enumerate() {
                for day in 1..=days {
                    daily.push(format!("dt={year:04}-{:02}-{day:02}/", m_idx + 1));
                    if daily.len() == 1000 {
                        break 'outer;
                    }
                }
            }
        }
        assert!(
            super::RunScale::from_samples(&daily, "").is_none(),
            "Hive daily dt=YYYY-MM-DD/ prefixes must not mis-fit year as single token"
        );

        // Hive hourly partitions spanning ~41 days (1,000 prefixes): leading
        // month token spans 2 values with ~99.9% adjacent collisions.
        let mut hourly = Vec::with_capacity(1000);
        'hourly_outer: for month in 1u32..=12 {
            for day in 1u32..=28 {
                for hour in 0u32..24 {
                    hourly.push(format!("dt=2025-{month:02}-{day:02}-{hour:02}/"));
                    if hourly.len() == 1000 {
                        break 'hourly_outer;
                    }
                }
            }
        }
        assert!(
            super::RunScale::from_samples(&hourly, "").is_none(),
            "Hive hourly dt=YYYY-MM-DD-HH/ prefixes must not mis-fit month as single token"
        );

        // Genuine 4-digit hex wide prefixes (0000/..03e7/) MUST still fit.
        let hex_prefixes: Vec<String> = (0..1000u32).map(|i| format!("{i:04x}/")).collect();
        let hex_scale = super::RunScale::from_samples(&hex_prefixes, "")
            .expect("genuine hex prefix series must fit RunScale");
        assert_eq!(hex_scale.alphabet.len(), 16);

        // Genuine decimal wide prefixes (part-00000/..part-00999/) MUST still fit.
        let dec_prefixes: Vec<String> = (0..1000u32).map(|i| format!("part-{i:05}/")).collect();
        let dec_scale = super::RunScale::from_samples(&dec_prefixes, "")
            .expect("genuine decimal prefix series must fit RunScale");
        assert_eq!(dec_scale.alphabet.len(), 10);
    }

    #[tokio::test]
    async fn test_size_run_pages_detects_post_scope_key_on_uuidv7_ceiling() {
        // Page 1 spans 0193c5a0-0000..0193c5a0-7ce0; next 65.5s window starts at 0193c5a1-.
        let keys: Vec<String> = (0..5_000usize)
            .map(|i| {
                let ts_ms: u64 = 0x0193_c5a0_0000 + (i as u64) * 32;
                let hi = (ts_ms >> 16) as u32;
                let lo = (ts_ms & 0xffff) as u16;
                format!("{hi:08x}-{lo:04x}-7000-8000-{i:012x}")
            })
            .collect();
        let sized = super::size_run_pages(&keys[0], &keys[999], "", &|sa: String| {
            let next = keys.iter().find(|k| k.as_str() > sa.as_str()).cloned();
            std::future::ready(Ok::<Option<String>, String>(next))
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(sized.reached, 2);
        assert!(
            sized
                .post_scope_key
                .as_deref()
                .is_some_and(|k| k.starts_with("0193c5a1-")),
            "expected post_scope_key in next UUIDv7 window, got {:?}",
            sized.post_scope_key
        );
    }

    #[test]
    fn test_all_digit_endpoint_uuidv7_uses_hex_radix() {
        // Both Page-1 endpoints happen to have only 0-9 across all 36 bytes
        // while middle keys contain hex letters a-f.
        let first = "01931234-0000-7000-8000-000000000000";
        let last = "01931234-0399-7000-8000-000000000999";
        let scale = super::RunScale::new(first, last, "").expect("all-digit UUIDv7 must model");
        assert_eq!(
            scale.alphabet.len(),
            16,
            "must use base-16 hex, not base-10"
        );
        assert!(
            scale
                .spans_to("01931234-a000-7000-8000-000000000000")
                .is_some(),
            "hex letters a-f must lie within scale"
        );
        let past = scale.past_ceiling_key().unwrap();
        assert!(
            past.as_str() > "01931234-ffff-7fff-ffff-ffffffffffff",
            "past_ceiling_key '{past}' must jump past ffff, not 9999"
        );

        // Full-page samples with uppercase middle keys infer uppercase hex.
        let samples = vec![
            first.to_string(),
            "01931234-01AF-7000-8000-000000000100".to_string(),
            last.to_string(),
        ];
        let upper_scale = super::RunScale::from_samples(&samples, "").unwrap();
        assert_eq!(upper_scale.alphabet.len(), 16);
        assert!(upper_scale.alphabet.contains(&b'F'));
    }

    #[tokio::test]
    async fn test_bounded_calendar_gap_find_flat_cuts_avoids_high_key_storm() {
        // Adjacent directory-delimited prefixes must stay inside lo's directory
        // rather than overshooting to 'W' (> '/').
        let mid = super::midpoint("dt=2025-12-01-00/part-000", "dt=2025-12-01-01/part-000")
            .expect("adjacent hour dirs must produce a midpoint");
        assert!(
            mid.starts_with("dt=2025-12-01-00/"),
            "midpoint '{mid}' overshot directory boundary"
        );

        // Bounded calendar-gap range (hours 12..23 with 24..99 empty): must find
        // a cut in <= 10 probes instead of launching a ~55-probe discover_high_key storm.
        let mut keys = Vec::new();
        for h in 12..24u32 {
            for i in 0..10u32 {
                keys.push(format!("dt=2025-12-01-{h:02}/obj-{i:04}"));
            }
        }
        keys.push("dt=2025-12-02-00/obj-0000".to_string());
        let probes = std::sync::atomic::AtomicUsize::new(0);
        let (cuts, _) = super::find_flat_cuts(
            "",
            &keys[0],
            Some("dt=2025-12-02-00/obj-0000"),
            None,
            7,
            true,
            &|sa: String| {
                probes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let next = keys.iter().find(|k| k.as_str() > sa.as_str()).cloned();
                std::future::ready(Ok::<Option<String>, String>(next))
            },
        )
        .await
        .unwrap();
        let total = probes.load(std::sync::atomic::Ordering::Relaxed);
        assert!(!cuts.is_empty(), "expected cut inside hours 12..23");
        assert!(
            total <= 10,
            "bounded calendar-gap range burned {total} probes (expected <= 10)"
        );
    }
}
