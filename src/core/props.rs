//! Per-object metadata (`ObjectProps`), storage class interning, and checksum masks.

use super::state::CompareMode;
use super::{
    MatchResult, OBJECT_PROPS_FLAG_COMMON_PREFIX, OBJECT_PROPS_FLAG_DIFF_MODE,
    OBJECT_PROPS_FLAG_ZERO_MD5, OBJECT_PROPS_STATUS_OPEN,
};
#[cfg(test)]
use super::{
    OBJECT_PROPS_FLAG_DIR_BOTH, OBJECT_PROPS_FLAG_DIR_LEFT, OBJECT_PROPS_FLAG_DIR_RIGHT,
    OBJECT_PROPS_FLAG_S3_GP_BUCKET,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

// ── ObjectProps ────────────────────────────────────────────

/// Compact object metadata.  Layout is carefully aligned for cache-line behaviour.
#[repr(align(8))]
#[derive(Default, Debug, Clone, Serialize, Deserialize)]
pub struct ObjectProps {
    #[serde(skip)]
    pub(crate) flags: u8,
    #[serde(skip)]
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) status: u8,
    /// `storage_class_code` of the object's StorageClass (0: none).
    #[serde(skip)]
    pub(crate) storage_class: u8,
    /// `VFLAG_*`: version flags of a `--versions` row.
    #[serde(skip)]
    pub(crate) vflags: u8,
    #[serde(skip)]
    pub(crate) etag_parts: u32,
    /// LastModified in milliseconds since the epoch (0: unknown).
    pub last_modified: u64,
    pub size: u64,
    #[serde(skip)]
    pub(crate) etag_md5: [u8; 16],
    /// The rare per-object strings (a non-MD5 ETag, a version ID) behind
    /// one thin pointer: `None` in the common case, so the hot path never
    /// allocates and the struct stays 48 bytes.
    #[serde(skip)]
    pub(crate) extra: Option<Box<ObjectExtra>>,
}

/// The rare per-object strings of an `ObjectProps`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ObjectExtra {
    /// An ETag that is not `<md5>[-<parts>]` (another vendor's format),
    /// verbatim without its quotes.
    pub etag_other: Option<String>,
    /// The version of a `--versions` row (`null` for an unversioned bucket's
    /// objects, which S3 reports as version `null`).
    pub version_id: Option<String>,
}

/// `ObjectProps::vflags`: the newest version of its key.
pub(super) const VFLAG_LATEST: u8 = 0b0000_0001;
/// `ObjectProps::vflags`: a delete marker, not an object.
pub(super) const VFLAG_DELETE_MARKER: u8 = 0b0000_0010;
/// The row came from ListObjectVersions (`list --versions`).
pub(super) const VFLAG_VERSIONED: u8 = 0b0000_0100;
/// `ObjectProps::vflags` upper 5 bits: `<ChecksumAlgorithm>` values reported
/// by `ListObjectsV2` (0 means none reported or an unknown algorithm was
/// present, so pre-filtering stays conservative).
pub(super) const CFLAG_MASK: u8 = 0b1111_1000;
const CFLAG_CRC32: u8 = 1 << 3;
const CFLAG_CRC32C: u8 = 1 << 4;
const CFLAG_SHA1: u8 = 1 << 5;
const CFLAG_SHA256: u8 = 1 << 6;
const CFLAG_CRC64NVME: u8 = 1 << 7;

/// Bit in `ObjectProps::vflags` for an S3 `<ChecksumAlgorithm>` name, or `0`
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

impl ObjectProps {
    /// Create a new ObjectProps with OPEN status and the given direction flags.
    /// For use in tests and when constructing objects programmatically.
    pub fn new_open(dir: u8, size: u64, etag: [u8; 16]) -> Self {
        Self {
            flags: dir,
            status: OBJECT_PROPS_STATUS_OPEN,
            storage_class: 0,
            vflags: 0,
            etag_parts: 0,
            last_modified: 0,
            size,
            etag_md5: etag,
            extra: None,
        }
    }

    pub fn set_dir(&mut self, dir: u8) {
        self.flags |= dir;
    }

    /// Row for a CommonPrefix (a "folder") in a `--delimiter` listing: size
    /// and LastModified 0, no ETag. Counted as a row, not as an object.
    pub fn new_common_prefix(dir: u8) -> Self {
        let mut props = Self::new_open(dir, 0, [0; 16]);
        props.flags |= OBJECT_PROPS_FLAG_COMMON_PREFIX;
        props
    }
    pub fn is_common_prefix(&self) -> bool {
        self.flags & OBJECT_PROPS_FLAG_COMMON_PREFIX != 0
    }
    pub fn is_diff_mode(&self) -> bool {
        (self.flags & OBJECT_PROPS_FLAG_DIFF_MODE) == OBJECT_PROPS_FLAG_DIFF_MODE
    }
    pub fn size(&self) -> u64 {
        self.size
    }
    /// LastModified in milliseconds since the epoch (0: unknown).
    pub fn last_modified_millis(&self) -> u64 {
        self.last_modified
    }

    pub fn set_last_modified_millis(&mut self, ms: u64) {
        self.last_modified = ms;
    }

    /// The object's StorageClass, when the endpoint sent one.
    pub fn storage_class_name(&self) -> Option<std::borrow::Cow<'static, str>> {
        storage_class_name(self.storage_class)
    }

    pub fn set_storage_class(&mut self, name: &str) {
        self.storage_class = storage_class_code(name);
    }

    /// Bitmask of known `<ChecksumAlgorithm>` values reported in ListObjectsV2
    /// (`0` if none were reported or an unknown algorithm was seen).
    #[inline]
    pub(crate) fn checksum_alg_mask(&self) -> u8 {
        self.vflags & CFLAG_MASK
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn set_checksum_alg_mask(&mut self, mask: u8) {
        self.vflags = (self.vflags & !CFLAG_MASK) | (mask & CFLAG_MASK);
    }

    pub fn is_etag_not_avail(&self) -> bool {
        u128::from_ne_bytes(self.etag_md5) == 0
            && self.etag_parts == 0
            && (self.flags & OBJECT_PROPS_FLAG_ZERO_MD5 == 0)
            && self.etag_other().is_none()
    }

    /// Set the ETag from its text as the endpoint sent it.
    pub fn set_etag(&mut self, text: &str) {
        let parsed = parse_etag(text);
        self.etag_md5 = parsed.md5;
        self.etag_parts = parsed.parts;
        if parsed.has_md5 && parsed.parts == 0 && u128::from_ne_bytes(parsed.md5) == 0 {
            self.flags |= OBJECT_PROPS_FLAG_ZERO_MD5;
        } else {
            self.flags &= !OBJECT_PROPS_FLAG_ZERO_MD5;
        }
        self.set_etag_other(parsed.other);
    }

    /// A non-MD5 ETag, verbatim.
    pub fn etag_other(&self) -> Option<&str> {
        self.extra.as_ref()?.etag_other.as_deref()
    }

    pub(crate) fn set_etag_other(&mut self, value: Option<String>) {
        self.update_extra(|extra| extra.etag_other = value);
    }

    /// The version ID of a `--versions` row.
    pub fn version_id(&self) -> Option<&str> {
        self.extra.as_ref()?.version_id.as_deref()
    }

    /// Mark the row as one version of its key.
    pub fn set_version(&mut self, id: Option<String>, latest: bool, delete_marker: bool) {
        self.vflags = (self.vflags & CFLAG_MASK)
            | VFLAG_VERSIONED
            | (if latest { VFLAG_LATEST } else { 0 })
            | (if delete_marker {
                VFLAG_DELETE_MARKER
            } else {
                0
            });
        self.update_extra(|extra| extra.version_id = id);
    }

    /// Whether the row is one version of a `list --versions` listing.
    pub fn is_versioned(&self) -> bool {
        self.vflags & VFLAG_VERSIONED != 0
    }

    pub fn is_latest(&self) -> bool {
        self.vflags & VFLAG_LATEST != 0
    }

    pub fn is_delete_marker(&self) -> bool {
        self.vflags & VFLAG_DELETE_MARKER != 0
    }

    /// Change the extra strings, allocating only when one is set and
    /// freeing the box when none is left.
    fn update_extra(&mut self, change: impl FnOnce(&mut ObjectExtra)) {
        let mut extra = self.extra.take().map(|b| *b).unwrap_or_default();
        change(&mut extra);
        if extra != ObjectExtra::default() {
            self.extra = Some(Box::new(extra));
        }
    }

    /// The ETag as written to outputs: hex MD5 (`-N` for multipart), another
    /// vendor's format verbatim, or `None` (unavailable, or a folder row).
    #[cfg(test)]
    pub(crate) fn etag_text<'a>(&'a self, buf: &'a mut [u8; 43]) -> Option<&'a str> {
        if self.is_common_prefix() {
            return None;
        }
        if let Some(other) = self.etag_other() {
            return Some(other);
        }
        if self.is_etag_not_avail() {
            return None;
        }
        Some(self.write_etag_to_buffer(buf))
    }

    pub fn etag(&self) -> ([u8; 16], u32) {
        (self.etag_md5, self.etag_parts)
    }

    #[cfg(test)]
    pub fn etag_string(&self) -> String {
        let mut buf = [0u8; 43];
        format_md5_etag(&self.etag_md5, self.etag_parts, &mut buf).to_string()
    }

    #[cfg(test)]
    pub(crate) fn write_etag_to_buffer<'a>(&self, buf: &'a mut [u8; 43]) -> &'a str {
        if self.is_common_prefix() {
            return "";
        }
        format_md5_etag(&self.etag_md5, self.etag_parts, buf)
    }

    #[cfg(test)]
    pub(crate) fn include_in_list_output(&self) -> bool {
        if self.is_diff_mode() {
            return false;
        }
        if self.status != OBJECT_PROPS_STATUS_OPEN {
            return false;
        }

        let dir = self.flags & OBJECT_PROPS_FLAG_DIR_BOTH;
        dir == OBJECT_PROPS_FLAG_DIR_LEFT || dir == OBJECT_PROPS_FLAG_DIR_RIGHT
    }

    /// Streaming-diff classification of a key present on both sides: a
    /// size mismatch, an unavailable ETag on either side, or an ETag
    /// mismatch is `Astrisk` (changed); everything else is `Equal`.
    /// [`ObjectProps::classify_pair`] under a compare mode: `Size` ignores
    /// ETags; `Etag` and `Checksum` classify by size and ETag (checksum
    /// verification happens later, on the changed pairs).
    pub fn classify_pair_with(
        mode: CompareMode,
        left: &ObjectProps,
        right: &ObjectProps,
    ) -> MatchResult {
        match mode {
            CompareMode::Size if left.size == right.size => MatchResult::Equal,
            CompareMode::Size => MatchResult::Astrisk,
            CompareMode::Etag | CompareMode::Checksum => Self::classify_pair(left, right),
        }
    }

    pub fn classify_pair(left: &ObjectProps, right: &ObjectProps) -> MatchResult {
        let same_etag = match (left.etag_other(), right.etag_other()) {
            (None, None) => {
                !left.is_etag_not_avail()
                    && !right.is_etag_not_avail()
                    && left.etag() == right.etag()
            }
            // Another vendor's format: equal only verbatim.
            (Some(a), Some(b)) => a == b,
            _ => false,
        };
        if left.size != right.size || !same_etag {
            return MatchResult::Astrisk;
        }
        MatchResult::Equal
    }
}

/// Format a 16-byte MD5 digest plus optional multipart part count (`-N`) into
/// `buf` as lowercase ASCII hex without heap allocation.
#[inline]
pub(crate) fn format_md5_etag<'a>(
    md5: &[u8; 16],
    etag_parts: u32,
    buf: &'a mut [u8; 43],
) -> &'a str {
    const HEX_PAIRS: [[u8; 2]; 256] = {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut table = [[0u8; 2]; 256];
        let mut i = 0;
        while i < 256 {
            table[i] = [HEX[i >> 4], HEX[i & 0x0f]];
            i += 1;
        }
        table
    };

    let mut pos = 0usize;
    for &byte in md5 {
        let pair = HEX_PAIRS[byte as usize];
        buf[pos] = pair[0];
        buf[pos + 1] = pair[1];
        pos += 2;
    }

    if etag_parts != 0 {
        buf[pos] = b'-';
        pos += 1;

        let mut parts = etag_parts;
        let mut digits = [0u8; 10];
        let mut digit_count = 0usize;
        while parts >= 10 {
            digits[digit_count] = b'0' + (parts % 10) as u8;
            parts /= 10;
            digit_count += 1;
        }
        digits[digit_count] = b'0' + parts as u8;
        digit_count += 1;

        for digit in digits[..digit_count].iter().rev() {
            buf[pos] = *digit;
            pos += 1;
        }
    }

    // SAFETY: every byte written above is ASCII hex (`0-9a-f`), `-`, or ASCII digit (`0-9`).
    unsafe { std::str::from_utf8_unchecked(&buf[..pos]) }
}

/// Milliseconds since the epoch as stored in `last_modified`. Timestamps
/// before 1970 (Go-based stores send the zero time `0001-01-01T00:00:00Z`)
/// clamp to 0 ("unknown") instead of wrapping around.
pub(crate) fn epoch_millis_u64(ms: i64) -> u64 {
    ms.max(0) as u64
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

/// Hex digit value, or 0xFF for anything `hex::decode_to_slice` rejects
/// (it accepts `0-9`, `a-f` and `A-F`).
const HEX_VALUE: [u8; 256] = {
    let mut t = [0xFFu8; 256];
    let mut i = 0;
    while i < 10 {
        t[b'0' as usize + i] = i as u8;
        i += 1;
    }
    let mut i = 0;
    while i < 6 {
        t[b'a' as usize + i] = 10 + i as u8;
        t[b'A' as usize + i] = 10 + i as u8;
        i += 1;
    }
    t
};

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
        let hi = HEX_VALUE[hex[2 * i] as usize];
        let lo = HEX_VALUE[hex[2 * i + 1] as usize];
        bad |= hi | lo;
        *byte = (hi << 4) | (lo & 0x0F);
    }
    bad & 0xF0 == 0
}

#[cfg(test)]
impl From<&aws_sdk_s3::types::Object> for ObjectProps {
    fn from(item: &aws_sdk_s3::types::Object) -> Self {
        // The value is whatever the endpoint sent: `parse_etag` only ever
        // slices it as bytes, so a multi-byte character cannot panic it.
        let parsed = item.e_tag().map_or_else(ParsedEtag::default, parse_etag);
        let extra = parsed.other.map(|etag_other| {
            Box::new(ObjectExtra {
                etag_other: Some(etag_other),
                version_id: None,
            })
        });
        let mut checksum_mask = 0u8;
        for alg in item.checksum_algorithm() {
            let bit = checksum_algorithm_bit(alg.as_str());
            if bit == 0 {
                checksum_mask = 0;
                break;
            }
            checksum_mask |= bit;
        }
        let mut flags = OBJECT_PROPS_FLAG_S3_GP_BUCKET;
        if parsed.has_md5 && parsed.parts == 0 && u128::from_ne_bytes(parsed.md5) == 0 {
            flags |= OBJECT_PROPS_FLAG_ZERO_MD5;
        }
        Self {
            flags,
            status: OBJECT_PROPS_STATUS_OPEN,
            storage_class: item
                .storage_class()
                .map_or(0, |c| storage_class_code(c.as_str())),
            vflags: checksum_mask,
            etag_parts: parsed.parts,
            last_modified: item
                .last_modified()
                .and_then(|x| x.to_millis().ok())
                .map_or(0, epoch_millis_u64),
            size: item.size().map_or(0, |x| x.max(0) as u64),
            etag_md5: parsed.md5,
            extra,
        }
    }
}
