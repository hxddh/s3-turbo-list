//! Storage class interning, ETag parsing/formatting, and checksum bitmasks.

use std::sync::Arc;

/// Upper 5 bits of `ObjectPage::row_flags`: `<ChecksumAlgorithm>` values
/// reported by `ListObjectsV2` (0 means none reported or an unknown algorithm
/// was present, so pre-filtering stays conservative).
const CFLAG_CRC32: u8 = 1 << 3;
const CFLAG_CRC32C: u8 = 1 << 4;
const CFLAG_SHA1: u8 = 1 << 5;
const CFLAG_SHA256: u8 = 1 << 6;
const CFLAG_CRC64NVME: u8 = 1 << 7;

/// Bit in `ObjectPage::row_flags` for an S3 `<ChecksumAlgorithm>` name, or `0`
/// when unknown.
pub(crate) fn checksum_algorithm_bit(name: &str) -> u8 {
    match name {
        "CRC32" => CFLAG_CRC32,
        "CRC32C" => CFLAG_CRC32C,
        "SHA1" => CFLAG_SHA1,
        "SHA256" => CFLAG_SHA256,
        "CRC64NVME" => CFLAG_CRC64NVME,
        _ => 0,
    }
}

/// Sentinel value in `ObjectPage::last_modified` / `DiffColumnBatch::*_last_modified`
/// representing a missing (`NULL`) timestamp. All real RFC 3339 timestamps —
/// including Unix epoch `0` (`1970-01-01T00:00:00Z`) and pre-1970 negative
/// timestamps (e.g. `1969-12-31T23:59:59Z`, `1900-01-01T00:00:00Z`) — are
/// preserved losslessly as signed milliseconds since Unix epoch. Go/MinIO's
/// zero `time.Time{}` sentinel (`0001-01-01T00:00:00Z`, `GO_ZERO_TIME_MILLIS`)
/// is normalized to `LAST_MODIFIED_NULL` at XML ingress so Spark 3+ and pandas
/// do not reject unset Go timestamps.
pub(crate) const LAST_MODIFIED_NULL: i64 = i64::MIN;

/// Milliseconds since Unix epoch for Go's zero `time.Time{}` (`0001-01-01T00:00:00Z`).
pub(crate) const GO_ZERO_TIME_MILLIS: i64 = -62_135_596_800_000;

/// Normalize an S3 `<LastModified>` epoch-millisecond timestamp, mapping Go's
/// unset zero-time sentinel (`0001-01-01T00:00:00Z`) to [`LAST_MODIFIED_NULL`]
/// while keeping every other pre-1970, epoch-0, and post-1970 timestamp intact.
#[inline]
pub(crate) const fn normalize_last_modified(ms: i64) -> i64 {
    if ms == GO_ZERO_TIME_MILLIS {
        LAST_MODIFIED_NULL
    } else {
        ms
    }
}

// ── Storage classes ────────────────────────────────────────

/// StorageClass values S3 defines; their code is index + 1.
pub(crate) const KNOWN_STORAGE_CLASSES: [&str; 11] = [
    "STANDARD",
    "REDUCED_REDUNDANCY",
    "GLACIER",
    "STANDARD_IA",
    "ONEZONE_IA",
    "INTELLIGENT_TIERING",
    "DEEP_ARCHIVE",
    "OUTPOSTS",
    "GLACIER_IR",
    "SNOW",
    "EXPRESS_ONEZONE",
];

/// Pre-quoted JSON byte literals indexed by 1-byte `storage_class` code (`0` = `null`).
pub(crate) const KNOWN_STORAGE_CLASS_JSON: [&[u8]; 12] = [
    b"null",
    b"\"STANDARD\"",
    b"\"REDUCED_REDUNDANCY\"",
    b"\"GLACIER\"",
    b"\"STANDARD_IA\"",
    b"\"ONEZONE_IA\"",
    b"\"INTELLIGENT_TIERING\"",
    b"\"DEEP_ARCHIVE\"",
    b"\"OUTPOSTS\"",
    b"\"GLACIER_IR\"",
    b"\"SNOW\"",
    b"\"EXPRESS_ONEZONE\"",
];

/// Code for every class beyond the interning limit.
pub(crate) const OTHER_STORAGE_CLASS: u8 = u8::MAX;

/// Vendor storage classes seen in this process (codes after the known ones),
/// published via lock-free `ArcSwap` so hot-path reads take zero locks.
static EXTRA_STORAGE_CLASSES: std::sync::OnceLock<arc_swap::ArcSwap<Vec<Arc<str>>>> =
    std::sync::OnceLock::new();
static EXTRA_STORAGE_CLASSES_WRITE: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[inline]
fn extra_storage_classes_slot() -> &'static arc_swap::ArcSwap<Vec<Arc<str>>> {
    EXTRA_STORAGE_CLASSES.get_or_init(|| arc_swap::ArcSwap::from_pointee(Vec::new()))
}

/// Snapshot of extra vendor storage classes (codes starting at `KNOWN_STORAGE_CLASSES.len() + 1`).
pub(crate) fn extra_storage_classes_snapshot() -> Arc<Vec<Arc<str>>> {
    extra_storage_classes_slot().load_full()
}

/// The one-byte code of a StorageClass name (0: none).
#[inline]
pub fn storage_class_code(name: &str) -> u8 {
    match name {
        "" => 0,
        "STANDARD" => 1,
        "REDUCED_REDUNDANCY" => 2,
        "GLACIER" => 3,
        "STANDARD_IA" => 4,
        "ONEZONE_IA" => 5,
        "INTELLIGENT_TIERING" => 6,
        "DEEP_ARCHIVE" => 7,
        "OUTPOSTS" => 8,
        "GLACIER_IR" => 9,
        "SNOW" => 10,
        "EXPRESS_ONEZONE" => 11,
        _ => storage_class_code_extra(name),
    }
}

#[cold]
fn storage_class_code_extra(name: &str) -> u8 {
    let base = KNOWN_STORAGE_CLASSES.len() + 1;
    let slot = extra_storage_classes_slot();
    {
        let cur = slot.load();
        if let Some(i) = cur.iter().position(|k| k.as_ref() == name) {
            return (base + i) as u8;
        }
    }
    let _write_guard = EXTRA_STORAGE_CLASSES_WRITE
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let cur = slot.load();
    if let Some(i) = cur.iter().position(|k| k.as_ref() == name) {
        return (base + i) as u8;
    }
    if base + cur.len() >= OTHER_STORAGE_CLASS as usize {
        return OTHER_STORAGE_CLASS;
    }
    let mut next = (**cur).clone();
    next.push(Arc::<str>::from(name));
    let code = (base + next.len() - 1) as u8;
    slot.store(Arc::new(next));
    code
}

/// The StorageClass name of a code (`None` for 0). Zero-allocation `Cow::Borrowed`
/// for all 11 standard AWS storage classes and `"OTHER"`.
pub fn storage_class_name(code: u8) -> Option<std::borrow::Cow<'static, str>> {
    match code {
        0 => None,
        OTHER_STORAGE_CLASS => Some(std::borrow::Cow::Borrowed("OTHER")),
        c if (c as usize) <= KNOWN_STORAGE_CLASSES.len() => Some(std::borrow::Cow::Borrowed(
            KNOWN_STORAGE_CLASSES[c as usize - 1],
        )),
        c => extra_storage_classes_slot()
            .load()
            .get(c as usize - KNOWN_STORAGE_CLASSES.len() - 1)
            .map(|s| std::borrow::Cow::Owned(s.to_string())),
    }
}

/// Parsed S3 ETag separating valid MD5 digests (including an all-zero 32-hex
/// digest `00000000000000000000000000000000`) from absent or non-MD5 ETags.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct ParsedEtag {
    pub md5: [u8; 16],
    pub parts: u32,
    pub has_md5: bool,
    pub other: Option<String>,
}

/// Parse an ETag as an endpoint sends it. Surrounding quotes are optional.
/// `<32 hex>` or `<32 hex>-<parts>` decodes into MD5 bytes and a part count;
/// anything else non-empty is kept verbatim (another vendor's format, which
/// diff compares as text); empty is "not available". Decoding goes through a
/// scratch buffer: decoding in place left a partial digest that two
/// different malformed ETags could share — and diff then called them equal.
pub(crate) fn parse_etag(text: &str) -> ParsedEtag {
    let inner = text
        .strip_prefix('"')
        .and_then(|t| t.strip_suffix('"'))
        .unwrap_or(text);
    if let Some((md5, parts)) = parse_etag_inner(inner.as_bytes()) {
        return ParsedEtag {
            md5,
            parts,
            has_md5: true,
            other: None,
        };
    }
    ParsedEtag {
        md5: [0u8; 16],
        parts: 0,
        has_md5: false,
        other: (!inner.is_empty()).then(|| inner.to_string()),
    }
}

/// The MD5 reading of an unquoted ETag: `<32 hex>` or `<32 hex>-<parts>`
/// (with canonical decimal `1 <= parts <= u16::MAX`, no leading zeros), else `None`.
pub(crate) fn parse_etag_inner(inner: &[u8]) -> Option<([u8; 16], u32)> {
    let mut md5 = [0u8; 16];
    if inner.len() == 32 {
        if decode_hex16(inner, &mut md5) {
            return Some((md5, 0));
        }
    } else if inner.len() >= 34 && inner[32] == b'-' {
        let part_bytes = &inner[33..];
        // Reject leading zeros (so `"-01"` is never treated equal to `"-1"` or
        // silently rewritten) and require `u16` range so XML and `ObjectPage::push`
        // agree identically on huge non-standard part counts (`etag_other`).
        let parts = (!part_bytes.is_empty()
            && part_bytes[0] != b'0'
            && part_bytes.iter().all(u8::is_ascii_digit))
        .then(|| std::str::from_utf8(part_bytes).ok())
        .flatten()
        .and_then(|p| p.parse::<u16>().ok())
        .map(u32::from);
        if let Some(parts) = parts
            && decode_hex16(&inner[..32], &mut md5)
        {
            return Some((md5, parts));
        }
    }
    None
}

/// Decode 32 hex digits into `out`; `false` (with `out` unspecified) on any
/// non-hex byte. Table-driven and branch-free per digit: the `hex` crate's
/// per-character match was ~20% of the fast list parser's time on random
/// (unpredictable digit/letter) MD5s.
#[inline]
pub(super) fn decode_hex16(hex: &[u8], out: &mut [u8; 16]) -> bool {
    let Ok(hex) = <&[u8; 32]>::try_from(hex) else {
        return false;
    };
    let mut bad = 0u8;
    for (i, byte) in out.iter_mut().enumerate() {
        let hi = crate::utils::HEX_DECODE[hex[2 * i] as usize];
        let lo = crate::utils::HEX_DECODE[hex[2 * i + 1] as usize];
        bad |= hi | lo;
        *byte = (hi << 4) | (lo & 0x0F);
    }
    bad & 0xF0 == 0
}
