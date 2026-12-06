use crate::config::S3Config;
use crate::stats::HttpStatusCodeTracker;
use crate::trace::S3TraceWriter;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::Barrier;
use tokio::sync::mpsc;

// ── Constants ──────────────────────────────────────────────

pub(crate) const MB: usize = 1_048_576;

pub(crate) const DEFAULT_TASK_HEARTBEAT_INTERVAL_SECS: u64 = 5;

// ── ObjectProps: bit-flag state machine ────────────────────

const OBJECT_PROPS_FLAG_S3_GP_BUCKET: u8 = 0b1;
const OBJECT_PROPS_FLAG_DIR_LEFT: u8 = 0b1000_0000;
const OBJECT_PROPS_FLAG_DIR_RIGHT: u8 = 0b0100_0000;
const OBJECT_PROPS_FLAG_DIR_BOTH: u8 = 0b1100_0000;
pub(crate) const OBJECT_PROPS_FLAG_DIFF_MODE: u8 = 0b0010_0000;
/// A `--delimiter` run's CommonPrefix, emitted as a row: not an object.
const OBJECT_PROPS_FLAG_COMMON_PREFIX: u8 = 0b0000_0010;

const OBJECT_PROPS_STATUS_OPEN: u8 = 0xFF;
#[cfg(test)]
const OBJECT_PROPS_STATUS_FILTER_OUT: u8 = 4;

pub const S3_TASK_CONTEXT_DIR_LEFT: u8 = OBJECT_PROPS_FLAG_DIR_LEFT;
pub const S3_TASK_CONTEXT_DIR_RIGHT: u8 = OBJECT_PROPS_FLAG_DIR_RIGHT;
pub const S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE: u8 = OBJECT_PROPS_FLAG_DIR_LEFT;
pub const S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE: u8 =
    OBJECT_PROPS_FLAG_DIR_LEFT | OBJECT_PROPS_FLAG_DIFF_MODE;
pub const S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE: u8 =
    OBJECT_PROPS_FLAG_DIR_RIGHT | OBJECT_PROPS_FLAG_DIFF_MODE;

// ── RunMode ────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
pub enum RunMode {
    List,
    BiDir,
}

// ── MatchResult ────────────────────────────────────────────

#[derive(Debug, Copy, Clone, PartialEq)]
pub enum MatchResult {
    Equal = 0,
    Plus = 1,
    Minus = 2,
    Astrisk = 3,
    Dup = 4,
    Ignore = 5,
}

// ── ObjectKey ──────────────────────────────────────────────

pub type ObjectName = String;
pub type ObjectPrefix = String;

#[derive(Debug, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectKey(String);

impl ObjectKey {
    /// Decode `prefix/name` → `(prefix, name)`. Top-level objects use `"/"` as prefix.
    pub fn decode(&self) -> (ObjectPrefix, ObjectName) {
        self.0
            .rsplit_once('/')
            .map_or(("/".to_owned(), self.0.to_owned()), |(p, n)| {
                (p.to_owned(), n.to_owned())
            })
    }

    /// Consuming variant of [`decode`](Self::decode): reuses this key's
    /// allocation for the prefix, so only the name is newly allocated.
    #[cfg(test)]
    pub fn into_decoded(self) -> (ObjectPrefix, ObjectName) {
        match self.0.rfind('/') {
            Some(pos) => {
                let mut prefix = self.0;
                let name = prefix.split_off(pos + 1);
                prefix.truncate(pos);
                (prefix, name)
            }
            None => ("/".to_owned(), self.0),
        }
    }

    /// The key's directory prefix as S3 writes a CommonPrefix: everything up
    /// to and including the last `/`, or `""` for a top-level key.  This is
    /// the KS file's prefix column.  (It used to drop the trailing `/` and
    /// use `"/"` for the root, which made the root indistinguishable from the
    /// directory of `//x`, and `/x` land under `""`.)
    pub fn prefix(&self) -> &str {
        key_prefix(self.0.as_str())
    }

    pub fn encode(prefix: &ObjectPrefix, name: &ObjectName) -> Self {
        if prefix == "/" {
            return Self(name.to_string());
        }
        Self(format!("{}/{}", prefix, name))
    }

    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl From<&str> for ObjectKey {
    fn from(item: &str) -> Self {
        Self(item.to_string())
    }
}

impl From<String> for ObjectKey {
    fn from(item: String) -> Self {
        Self(item)
    }
}

impl std::fmt::Display for ObjectKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Directory prefix of a key as S3 writes a CommonPrefix: everything up to and
/// including the last `/`, or `""` for a top-level key. Uses SIMD reverse scan.
#[inline]
pub fn key_prefix(key: &str) -> &str {
    memchr::memrchr(b'/', key.as_bytes()).map_or("", |pos| &key[..=pos])
}

// ── ObjectPage (pragmatic SoA key arena) ───────────────────

/// Columnar key-arena page of S3 objects: all keys of a page share one
/// contiguous UTF-8 buffer (`key_data` + `key_offsets`) paired with a compact
/// `Vec<ObjectProps>`, cutting per-page heap allocations from ~1,001 to 3
/// while keeping Arrow `StringArray` construction and Diff indexing trivial.
#[derive(Debug, Clone)]
pub struct ObjectPage {
    key_data: Vec<u8>,
    /// Length is always `props.len() + 1`, starting with `0`.
    key_offsets: Vec<u32>,
    props: Vec<ObjectProps>,
}

impl Default for ObjectPage {
    fn default() -> Self {
        Self::new()
    }
}

impl ObjectPage {
    pub fn new() -> Self {
        Self {
            key_data: Vec::new(),
            key_offsets: vec![0],
            props: Vec::new(),
        }
    }

    pub fn with_capacity(rows: usize, key_bytes: usize) -> Self {
        let mut key_offsets = Vec::with_capacity(rows.saturating_add(1));
        key_offsets.push(0);
        Self {
            key_data: Vec::with_capacity(key_bytes),
            key_offsets,
            props: Vec::with_capacity(rows),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.props.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.props.is_empty()
    }

    #[inline]
    pub fn key(&self, idx: usize) -> &str {
        let start = self.key_offsets[idx] as usize;
        let end = self.key_offsets[idx + 1] as usize;
        // SAFETY: only valid UTF-8 slices are ever pushed into `key_data`.
        unsafe { std::str::from_utf8_unchecked(&self.key_data[start..end]) }
    }

    #[inline]
    pub fn props(&self, idx: usize) -> &ObjectProps {
        &self.props[idx]
    }

    #[inline]
    pub fn props_mut(&mut self, idx: usize) -> &mut ObjectProps {
        &mut self.props[idx]
    }

    #[inline]
    pub fn props_slice(&self) -> &[ObjectProps] {
        &self.props
    }

    #[inline]
    pub fn props_slice_mut(&mut self) -> &mut [ObjectProps] {
        &mut self.props
    }

    #[inline]
    pub fn key_data(&self) -> &[u8] {
        &self.key_data
    }

    #[inline]
    pub fn key_offsets(&self) -> &[u32] {
        &self.key_offsets
    }

    #[inline]
    pub fn first_key(&self) -> Option<&str> {
        (!self.is_empty()).then(|| self.key(0))
    }

    #[inline]
    pub fn last_key(&self) -> Option<&str> {
        let n = self.len();
        (n > 0).then(|| self.key(n - 1))
    }

    #[inline]
    pub fn push(&mut self, key: &str, props: ObjectProps) {
        self.key_data.extend_from_slice(key.as_bytes());
        self.key_offsets
            .push(u32::try_from(self.key_data.len()).expect("page key arena fits u32"));
        self.props.push(props);
    }

    /// Expose the raw UTF-8 key arena for zero-allocation direct writing during
    /// XML parsing; caller MUST follow with [`commit_key`](Self::commit_key) or
    /// [`abort_key`](Self::abort_key) and push only valid UTF-8 bytes.
    #[inline]
    pub(crate) fn key_buf_mut(&mut self) -> &mut Vec<u8> {
        &mut self.key_data
    }

    #[inline]
    pub(crate) fn commit_key(&mut self, props: ObjectProps) {
        self.key_offsets
            .push(u32::try_from(self.key_data.len()).expect("page key arena fits u32"));
        self.props.push(props);
    }

    #[inline]
    pub(crate) fn abort_key(&mut self) {
        let committed = *self.key_offsets.last().unwrap_or(&0) as usize;
        self.key_data.truncate(committed);
    }

    pub fn truncate(&mut self, new_len: usize) {
        if new_len >= self.props.len() {
            return;
        }
        self.props.truncate(new_len);
        self.key_offsets.truncate(new_len + 1);
        let bytes = self.key_offsets[new_len] as usize;
        self.key_data.truncate(bytes);
    }

    pub fn append(&mut self, other: &mut ObjectPage) {
        if other.is_empty() {
            return;
        }
        let base = u32::try_from(self.key_data.len()).expect("page key arena fits u32");
        self.key_data.extend_from_slice(&other.key_data);
        self.key_offsets.reserve(other.props.len());
        for &off in &other.key_offsets[1..] {
            self.key_offsets.push(base + off);
        }
        self.props.append(&mut other.props);
        other.key_data.clear();
        other.key_offsets.truncate(1);
    }

    pub fn split_off(&mut self, at: usize) -> ObjectPage {
        if at >= self.props.len() {
            return ObjectPage::new();
        }
        let tail_props = self.props.split_off(at);
        let byte_split = self.key_offsets[at] as usize;
        let tail_data = self.key_data.split_off(byte_split);
        let base = byte_split as u32;
        let mut tail_offsets = Vec::with_capacity(tail_props.len() + 1);
        tail_offsets.push(0);
        for &off in &self.key_offsets[at + 1..] {
            tail_offsets.push(off - base);
        }
        self.key_offsets.truncate(at + 1);
        ObjectPage {
            key_data: tail_data,
            key_offsets: tail_offsets,
            props: tail_props,
        }
    }

    /// Remove duplicate adjacent rows where `keep[i]` is false (in-place
    /// compaction, only called on rare duplicate keys).
    pub fn retain_indices(&mut self, mut keep: impl FnMut(usize) -> bool) {
        let n = self.props.len();
        let mut new_data = Vec::with_capacity(self.key_data.len());
        let mut new_offsets = Vec::with_capacity(n + 1);
        new_offsets.push(0u32);
        let mut new_props = Vec::with_capacity(n);
        let old_props = std::mem::take(&mut self.props);
        for (i, p) in old_props.into_iter().enumerate() {
            if keep(i) {
                let s = self.key_offsets[i] as usize;
                let e = self.key_offsets[i + 1] as usize;
                new_data.extend_from_slice(&self.key_data[s..e]);
                new_offsets.push(new_data.len() as u32);
                new_props.push(p);
            }
        }
        self.key_data = new_data;
        self.key_offsets = new_offsets;
        self.props = new_props;
    }

    /// Decode `encoding-type=url` keys in-place across the whole page. Fast
    /// paths pages with no `%` or `+` in one vectorized `memchr2` scan over
    /// the contiguous key arena.
    pub fn url_decode_in_place(&mut self) {
        if memchr::memchr2(b'%', b'+', &self.key_data).is_none() {
            return;
        }
        let n = self.props.len();
        let mut new_data = Vec::with_capacity(self.key_data.len());
        let mut new_offsets = Vec::with_capacity(n + 1);
        new_offsets.push(0u32);
        for i in 0..n {
            let k = self.key(i);
            match crate::list_page::url_decode_key(k) {
                Some(decoded) => new_data.extend_from_slice(decoded.as_bytes()),
                None => new_data.extend_from_slice(k.as_bytes()),
            }
            new_offsets.push(new_data.len() as u32);
        }
        self.key_data = new_data;
        self.key_offsets = new_offsets;
    }

    #[inline]
    pub fn iter(&self) -> ObjectPageIter<'_> {
        ObjectPageIter {
            page: self,
            front: 0,
            back: self.props.len(),
        }
    }
}

pub struct ObjectPageIter<'a> {
    page: &'a ObjectPage,
    front: usize,
    back: usize,
}

impl<'a> Iterator for ObjectPageIter<'a> {
    type Item = (&'a str, &'a ObjectProps);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        let idx = self.front;
        self.front += 1;
        Some((self.page.key(idx), self.page.props(idx)))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let rem = self.back - self.front;
        (rem, Some(rem))
    }
}

impl ExactSizeIterator for ObjectPageIter<'_> {}

impl DoubleEndedIterator for ObjectPageIter<'_> {
    #[inline]
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        self.back -= 1;
        let idx = self.back;
        Some((self.page.key(idx), self.page.props(idx)))
    }
}

impl From<Vec<(ObjectKey, ObjectProps)>> for ObjectPage {
    fn from(pairs: Vec<(ObjectKey, ObjectProps)>) -> Self {
        let key_bytes: usize = pairs.iter().map(|(k, _)| k.as_str().len()).sum();
        let mut page = ObjectPage::with_capacity(pairs.len(), key_bytes);
        for (k, p) in pairs {
            page.push(k.as_str(), p);
        }
        page
    }
}

impl FromIterator<(ObjectKey, ObjectProps)> for ObjectPage {
    fn from_iter<T: IntoIterator<Item = (ObjectKey, ObjectProps)>>(iter: T) -> Self {
        let iter = iter.into_iter();
        let (lower, _) = iter.size_hint();
        let mut page = ObjectPage::with_capacity(lower, lower.saturating_mul(32));
        for (k, p) in iter {
            page.push(k.as_str(), p);
        }
        page
    }
}

// ── ObjectProps ────────────────────────────────────────────

/// Compact object metadata.  Layout is carefully aligned for cache-line behaviour.
#[repr(align(8))]
#[derive(Default, Debug, Clone, Serialize, Deserialize)]
pub struct ObjectProps {
    #[serde(skip)]
    pub(crate) flags: u8,
    #[serde(skip)]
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
const VFLAG_LATEST: u8 = 0b0000_0001;
/// `ObjectProps::vflags`: a delete marker, not an object.
const VFLAG_DELETE_MARKER: u8 = 0b0000_0010;
/// The row came from ListObjectVersions (`list --versions`).
const VFLAG_VERSIONED: u8 = 0b0000_0100;
/// `ObjectProps::vflags` upper 5 bits: `<ChecksumAlgorithm>` values reported
/// by `ListObjectsV2` (0 means none reported or an unknown algorithm was
/// present, so pre-filtering stays conservative).
const CFLAG_MASK: u8 = 0b1111_1000;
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
    pub fn storage_class_name(&self) -> Option<&'static str> {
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

    #[inline]
    pub(crate) fn set_checksum_alg_mask(&mut self, mask: u8) {
        self.vflags = (self.vflags & !CFLAG_MASK) | (mask & CFLAG_MASK);
    }

    /// Whether `HeadObject` checksum comparison could possibly find a shared
    /// algorithm: `false` only when BOTH objects reported non-empty known
    /// `<ChecksumAlgorithm>` sets with zero overlap.
    #[inline]
    pub(crate) fn checksum_algorithms_compatible(&self, other: &Self) -> bool {
        let l = self.checksum_alg_mask();
        let r = other.checksum_alg_mask();
        l == 0 || r == 0 || (l & r) != 0
    }

    pub fn is_etag_not_avail(&self) -> bool {
        u128::from_ne_bytes(self.etag_md5) == 0
            && self.etag_parts == 0
            && self.etag_other().is_none()
    }

    /// Set the ETag from its text as the endpoint sent it.
    pub fn set_etag(&mut self, text: &str) {
        let other;
        (self.etag_md5, self.etag_parts, other) = parse_etag(text);
        self.set_etag_other(other);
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
        self.vflags = VFLAG_VERSIONED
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
        if self.etag_parts == 0 {
            hex::encode(self.etag_md5)
        } else {
            format!("{}-{}", hex::encode(self.etag_md5), self.etag_parts)
        }
    }

    pub(crate) fn write_etag_to_buffer<'a>(&self, buf: &'a mut [u8; 43]) -> &'a str {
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
        if self.is_common_prefix() {
            return "";
        }

        let mut pos = 0usize;
        for byte in self.etag_md5 {
            let pair = HEX_PAIRS[byte as usize];
            buf[pos] = pair[0];
            buf[pos + 1] = pair[1];
            pos += 2;
        }

        if self.etag_parts != 0 {
            buf[pos] = b'-';
            pos += 1;

            let mut parts = self.etag_parts;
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

/// Milliseconds since the epoch as stored in `last_modified`. Timestamps
/// before 1970 (Go-based stores send the zero time `0001-01-01T00:00:00Z`)
/// clamp to 0 ("unknown") instead of wrapping around.
pub(crate) fn epoch_millis_u64(ms: i64) -> u64 {
    ms.max(0) as u64
}

// ── Storage classes ────────────────────────────────────────

/// StorageClass values S3 defines; their code is index + 1.
const KNOWN_STORAGE_CLASSES: [&str; 11] = [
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

/// Code for every class beyond the interning limit.
const OTHER_STORAGE_CLASS: u8 = u8::MAX;

/// Vendor storage classes seen in this process (codes after the known
/// ones). Names are leaked: a bucket uses a handful of classes at most, and
/// the table is bounded by the code space.
static EXTRA_STORAGE_CLASSES: std::sync::RwLock<Vec<&'static str>> =
    std::sync::RwLock::new(Vec::new());

/// The one-byte code of a StorageClass name (0: none).
pub fn storage_class_code(name: &str) -> u8 {
    if name.is_empty() {
        return 0;
    }
    if let Some(i) = KNOWN_STORAGE_CLASSES.iter().position(|k| *k == name) {
        return i as u8 + 1;
    }
    let base = KNOWN_STORAGE_CLASSES.len() + 1;
    if let Some(i) = EXTRA_STORAGE_CLASSES
        .read()
        .unwrap()
        .iter()
        .position(|k| *k == name)
    {
        return (base + i) as u8;
    }
    let mut extra = EXTRA_STORAGE_CLASSES.write().unwrap();
    if let Some(i) = extra.iter().position(|k| *k == name) {
        return (base + i) as u8;
    }
    if base + extra.len() >= OTHER_STORAGE_CLASS as usize {
        return OTHER_STORAGE_CLASS;
    }
    extra.push(Box::leak(name.to_string().into_boxed_str()));
    (base + extra.len() - 1) as u8
}

/// The StorageClass name of a code (`None` for 0).
pub fn storage_class_name(code: u8) -> Option<&'static str> {
    match code {
        0 => None,
        OTHER_STORAGE_CLASS => Some("OTHER"),
        c if (c as usize) <= KNOWN_STORAGE_CLASSES.len() => {
            Some(KNOWN_STORAGE_CLASSES[c as usize - 1])
        }
        c => EXTRA_STORAGE_CLASSES
            .read()
            .unwrap()
            .get(c as usize - KNOWN_STORAGE_CLASSES.len() - 1)
            .copied(),
    }
}

/// The current time in whole seconds since the epoch (0 if the clock is set
/// before it); the task heartbeats' clock.
pub(crate) fn epoch_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Parse an ETag as an endpoint sends it. Surrounding quotes are optional.
/// `<32 hex>` or `<32 hex>-<parts>` decodes into MD5 bytes and a part count;
/// anything else non-empty is kept verbatim (another vendor's format, which
/// diff compares as text); empty is "not available". Decoding goes through a
/// scratch buffer: decoding in place left a partial digest that two
/// different malformed ETags could share — and diff then called them equal.
pub(crate) fn parse_etag(text: &str) -> ([u8; 16], u32, Option<String>) {
    let inner = text
        .strip_prefix('"')
        .and_then(|t| t.strip_suffix('"'))
        .unwrap_or(text);
    let (md5, parts) = parse_etag_inner(inner.as_bytes());
    let decoded = parts != 0 || md5 != [0u8; 16];
    let other = (!decoded && !inner.is_empty()).then(|| inner.to_string());
    (md5, parts, other)
}

/// The MD5 reading of an unquoted ETag: `<32 hex>` or `<32 hex>-<parts>`,
/// else all zeros and 0 parts.
pub(crate) fn parse_etag_inner(inner: &[u8]) -> ([u8; 16], u32) {
    const UNAVAILABLE: ([u8; 16], u32) = ([0u8; 16], 0);
    let mut md5 = [0u8; 16];
    if inner.len() == 32 {
        if decode_hex16(inner, &mut md5) {
            return (md5, 0);
        }
    } else if inner.len() >= 34 && inner[32] == b'-' {
        let parts = std::str::from_utf8(&inner[33..])
            .ok()
            .and_then(|p| p.parse::<u32>().ok());
        if let Some(parts) = parts
            && decode_hex16(&inner[..32], &mut md5)
        {
            return (md5, parts);
        }
    }
    UNAVAILABLE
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
fn decode_hex16(hex: &[u8], out: &mut [u8; 16]) -> bool {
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

impl From<&aws_sdk_s3::types::Object> for ObjectProps {
    fn from(item: &aws_sdk_s3::types::Object) -> Self {
        // The value is whatever the endpoint sent: `parse_etag` only ever
        // slices it as bytes, so a multi-byte character cannot panic it.
        let (etag_md5, etag_parts, etag_other) =
            item.e_tag().map_or(([0u8; 16], 0, None), parse_etag);
        let extra = etag_other.map(|etag_other| {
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
        Self {
            flags: OBJECT_PROPS_FLAG_S3_GP_BUCKET,
            status: OBJECT_PROPS_STATUS_OPEN,
            storage_class: item
                .storage_class()
                .map_or(0, |c| storage_class_code(c.as_str())),
            vflags: checksum_mask,
            etag_parts,
            last_modified: item
                .last_modified()
                .and_then(|x| x.to_millis().ok())
                .map_or(0, epoch_millis_u64),
            size: item.size().map_or(0, |x| x.max(0) as u64),
            etag_md5,
            extra,
        }
    }
}

// ── Task rendezvous ────────────────────────────────────────

#[derive(Clone)]
pub(crate) struct TaskRendezvous {
    barrier: Arc<Barrier>,
}

impl TaskRendezvous {
    fn new(tasks_count: usize) -> Self {
        Self {
            barrier: Arc::new(Barrier::new(tasks_count)),
        }
    }
    async fn wait(&self) {
        let _ = self.barrier.wait().await;
    }
}

// ── GlobalState ────────────────────────────────────────────

const TASK_STATUS_BIT_LEFT: usize = 0x1;
const TASK_STATUS_BIT_RIGHT: usize = 0x2;
const TASK_STATUS_BIT_DATA_MAP: usize = 0x4;
const TASK_STATUS_BIT_MON: usize = 0x8;

#[derive(Clone)]
pub struct GlobalState {
    pub state: Arc<AtomicUsize>,
    pub quit: Arc<AtomicBool>,
    pub tracker: Arc<HttpStatusCodeTracker>,
    pub task_next_stream_timeout_count: Arc<AtomicUsize>,
    /// Segments the run listed (startup partitions and split children).
    pub segments_started: Arc<AtomicUsize>,
    pub s3_client_timeout_count: Arc<AtomicUsize>,
    pub s3_client_generic_error_count: Arc<AtomicUsize>,
    /// Responses the endpoint rejected for rate — `SlowDown`,
    /// `TooManyRequests`, `ThrottlingException`.  Keyed on the S3 error code
    /// rather than the HTTP status, because 503 also carries plain
    /// `ServiceUnavailable` and conflating the two makes the number useless
    /// for the question it exists to answer.
    pub throttled_count: Arc<AtomicUsize>,
    pub fatal_error_count: Arc<AtomicUsize>,
    /// The first listing error that ended the run: (errno, one-line summary).
    pub first_fatal_error: Arc<Mutex<Option<(u8, String)>>>,
    /// The first output failure's description, for the manifest and stderr.
    pub first_output_error: Arc<Mutex<Option<String>>>,
    /// Signalled whenever a task completes or the run quits, so the monitor
    /// exits at once instead of on its next poll (which held every small run
    /// open for up to a full poll interval).
    pub state_notify: Arc<tokio::sync::Notify>,
    /// Woken (all waiters) when the run is asked to stop.
    quit_notify: Arc<tokio::sync::Notify>,
    pub output_error_count: Arc<AtomicUsize>,
    /// What the data map wrote, published when it finalizes.
    pub data: Arc<Mutex<DataSummary>>,
    /// A diff merge consumed both sides to the end and wrote its outputs.
    pub diff_merge_complete: Arc<AtomicBool>,
    /// An endpoint has answered a listing request (with any status): a
    /// connection failure after that is a transient, before it the setup.
    answered: Arc<AtomicBool>,
    pub(crate) task_rendez: TaskRendezvous,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct PrefixMetric {
    pub prefix: String,
    pub objects: usize,
    pub bytes: u64,
}

/// One entry of the error-response status histogram.  Only error responses
/// reach the tracker, so an empty histogram means the run saw none.
#[derive(Debug, Clone, Default, Serialize)]
pub struct HttpStatusMetric {
    pub status: u16,
    pub count: usize,
}

/// One Parquet part file a run wrote (as a temp file; the app commits it).
#[derive(Debug, Clone, Default, Serialize)]
pub struct OutputPart {
    pub index: usize,
    pub rows: usize,
}

/// Classification counts of a diff.
#[derive(Debug, Clone, Default, Serialize)]
pub struct DiffCounts {
    pub left_only: usize,
    pub right_only: usize,
    pub changed: usize,
    pub equal: usize,
    /// `--compare checksum`: pairs whose ETags differed but whose stored
    /// checksums proved them equal (included in `equal`).
    pub verified_equal: usize,
    /// `--compare checksum`: changed pairs the checksums could not settle
    /// (no comparable checksum, or the HeadObject failed).
    pub unverified: usize,
}

/// How a diff decides that a key present on both sides changed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CompareMode {
    /// Size and ETag (the default).
    #[default]
    Etag,
    /// Size only.
    Size,
    /// Size and ETag, then the stored checksums for pairs whose sizes match
    /// but whose ETags differ (multipart or SSE copies of the same bytes).
    Checksum,
}

/// What the data map saw and wrote.
#[derive(Debug, Clone, Default)]
pub struct DataSummary {
    /// Object rows (folder rows excluded).
    pub objects: usize,
    /// CommonPrefix ("folder") rows of a `--delimiter` listing.
    pub folders: usize,
    /// Sum of object sizes.
    pub bytes: u64,
    /// Rows written to the output (Parquet or NDJSON).
    pub rows_written: usize,
    pub top_prefixes: Vec<PrefixMetric>,
    /// Parquet parts written, in index order.
    pub parts: Vec<OutputPart>,
    pub diff: Option<DiffCounts>,
}

#[derive(Debug, Clone, Default)]
pub struct RunMetricsSnapshot {
    pub fatal_errors: usize,
    pub output_errors: usize,
    pub stream_timeouts: usize,
    pub s3_client_timeouts: usize,
    pub s3_client_generic_errors: usize,
    /// Rate-limited responses, and the error-status histogram they came from.
    /// A run that spent most of its wall clock being throttled and retried
    /// used to be indistinguishable in the manifest from a clean one — the
    /// numbers existed but only ever reached the heartbeat log, which needs
    /// `--log` and is not machine-readable.
    pub throttled_responses: usize,
    pub http_error_statuses: Vec<HttpStatusMetric>,
    pub data: DataSummary,
}

impl GlobalState {
    pub fn new(quit: Arc<AtomicBool>, tasks_count: usize) -> Self {
        Self {
            state: Arc::new(AtomicUsize::new(0)),
            quit,
            tracker: Arc::new(HttpStatusCodeTracker::new()),
            task_next_stream_timeout_count: Arc::new(AtomicUsize::new(0)),
            segments_started: Arc::new(AtomicUsize::new(0)),
            s3_client_timeout_count: Arc::new(AtomicUsize::new(0)),
            s3_client_generic_error_count: Arc::new(AtomicUsize::new(0)),
            throttled_count: Arc::new(AtomicUsize::new(0)),
            fatal_error_count: Arc::new(AtomicUsize::new(0)),
            first_fatal_error: Arc::new(Mutex::new(None)),
            first_output_error: Arc::new(Mutex::new(None)),
            state_notify: Arc::new(tokio::sync::Notify::new()),
            quit_notify: Arc::new(tokio::sync::Notify::new()),
            output_error_count: Arc::new(AtomicUsize::new(0)),
            data: Arc::new(Mutex::new(DataSummary::default())),
            diff_merge_complete: Arc::new(AtomicBool::new(false)),
            answered: Arc::new(AtomicBool::new(false)),
            task_rendez: TaskRendezvous::new(tasks_count),
        }
    }

    pub async fn wait_to_start(&self) {
        self.task_rendez.wait().await;
    }

    pub fn inc_segments_started(&self) {
        self.segments_started.fetch_add(1, Ordering::Relaxed);
    }
    pub fn segments_started(&self) -> usize {
        self.segments_started.load(Ordering::Relaxed)
    }
    pub fn inc_task_next_stream_timeout(&self) {
        self.task_next_stream_timeout_count
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn read_task_next_stream_timeout(&self) -> usize {
        self.task_next_stream_timeout_count.load(Ordering::Relaxed)
    }
    pub fn inc_s3_client_timeout(&self) {
        self.s3_client_timeout_count.fetch_add(1, Ordering::Relaxed);
    }
    pub fn read_s3_client_timeout(&self) -> usize {
        self.s3_client_timeout_count.load(Ordering::Relaxed)
    }
    pub fn inc_s3_client_generic_error(&self) {
        self.s3_client_generic_error_count
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn read_s3_client_generic_error(&self) -> usize {
        self.s3_client_generic_error_count.load(Ordering::Relaxed)
    }
    pub fn inc_throttled(&self) {
        self.throttled_count.fetch_add(1, Ordering::Relaxed);
    }
    pub fn read_throttled(&self) -> usize {
        self.throttled_count.load(Ordering::Relaxed)
    }
    /// An endpoint answered a request.
    pub fn mark_answered(&self) {
        self.answered.store(true, Ordering::Relaxed);
    }

    /// Whether an endpoint has answered a request yet.
    pub fn has_answered(&self) -> bool {
        self.answered.load(Ordering::Relaxed)
    }

    pub fn inc_fatal_error(&self) {
        self.fatal_error_count.fetch_add(1, Ordering::Relaxed);
    }
    /// Count a fatal listing error and keep the first one's description, so a
    /// failed run can say what failed instead of only that something did.
    pub fn record_fatal_error(&self, errno: u8, summary: String) {
        self.inc_fatal_error();
        let mut first = self.first_fatal_error.lock().unwrap();
        if first.is_none() {
            *first = Some((errno, summary));
        }
    }
    /// Log an output failure and keep the first one's description. Does not
    /// count it: callers already decide when a failure is an output error.
    pub fn note_output_error(&self, message: String) {
        log::error!("{}", message);
        let mut first = self.first_output_error.lock().unwrap();
        if first.is_none() {
            *first = Some(message);
        }
    }
    pub fn first_output_error(&self) -> Option<String> {
        self.first_output_error.lock().unwrap().clone()
    }
    pub fn first_fatal_error(&self) -> Option<(u8, String)> {
        self.first_fatal_error.lock().unwrap().clone()
    }
    pub fn read_fatal_error(&self) -> usize {
        self.fatal_error_count.load(Ordering::Relaxed)
    }
    pub fn inc_output_error(&self) {
        self.output_error_count.fetch_add(1, Ordering::Relaxed);
    }
    pub fn read_output_error(&self) -> usize {
        self.output_error_count.load(Ordering::Relaxed)
    }
    /// Publish what the data map saw and wrote.
    pub fn record_data(&self, summary: DataSummary) {
        *self.data.lock().unwrap() = summary;
    }
    pub fn metrics_snapshot(&self) -> RunMetricsSnapshot {
        RunMetricsSnapshot {
            fatal_errors: self.read_fatal_error(),
            output_errors: self.read_output_error(),
            stream_timeouts: self.read_task_next_stream_timeout(),
            throttled_responses: self.read_throttled(),
            http_error_statuses: self
                .tracker
                .snapshot()
                .into_iter()
                .map(|(status, count)| HttpStatusMetric { status, count })
                .collect(),
            s3_client_timeouts: self.read_s3_client_timeout(),
            s3_client_generic_errors: self.read_s3_client_generic_error(),
            data: self.data.lock().unwrap().clone(),
        }
    }
    pub fn get_tracker(&self) -> Arc<HttpStatusCodeTracker> {
        Arc::clone(&self.tracker)
    }

    fn start(&self, mask: usize) {
        self.state.fetch_or(mask, Ordering::SeqCst);
    }
    fn complete(&self, mask: usize) {
        self.state.fetch_and(!mask, Ordering::SeqCst);
        self.state_notify.notify_one();
    }
    pub fn is_running(&self, mask: usize) -> bool {
        self.state.load(Ordering::SeqCst) & mask != 0
    }
    /// Ask every task to stop. Safe to call from any thread, including a
    /// signal handler.
    pub fn quit(&self) {
        self.quit.store(true, Ordering::SeqCst);
        self.state_notify.notify_one();
        self.quit_notify.notify_waiters();
    }

    /// Resolves once the run has been asked to stop: an await, not a poll.
    pub async fn quit_signalled(&self) {
        loop {
            let notified = self.quit_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_quit() {
                return;
            }
            notified.await;
        }
    }
    pub fn is_quit(&self) -> bool {
        self.quit.load(Ordering::SeqCst)
    }
    pub fn set_diff_merge_complete(&self) {
        self.diff_merge_complete.store(true, Ordering::SeqCst);
    }
    pub fn diff_merge_complete(&self) -> bool {
        self.diff_merge_complete.load(Ordering::SeqCst)
    }

    pub fn list_task_start(&self, dir: u8) {
        match dir {
            S3_TASK_CONTEXT_DIR_LEFT | S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE => {
                self.start(TASK_STATUS_BIT_LEFT)
            }
            S3_TASK_CONTEXT_DIR_RIGHT | S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE => {
                self.start(TASK_STATUS_BIT_RIGHT)
            }
            _ => log::error!("list_task_start: unknown dir {}", dir),
        }
    }
    pub fn list_task_complete(&self, dir: u8) {
        match dir {
            S3_TASK_CONTEXT_DIR_LEFT | S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE => {
                self.complete(TASK_STATUS_BIT_LEFT)
            }
            S3_TASK_CONTEXT_DIR_RIGHT | S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE => {
                self.complete(TASK_STATUS_BIT_RIGHT)
            }
            _ => log::error!("list_task_complete: unknown dir {}", dir),
        }
    }
    pub fn list_task_is_running(&self, dir: u8) -> bool {
        match dir {
            S3_TASK_CONTEXT_DIR_LEFT | S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE => {
                self.is_running(TASK_STATUS_BIT_LEFT)
            }
            S3_TASK_CONTEXT_DIR_RIGHT | S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE => {
                self.is_running(TASK_STATUS_BIT_RIGHT)
            }
            _ => false,
        }
    }
    pub fn all_list_tasks_is_running(&self) -> bool {
        self.is_running(TASK_STATUS_BIT_LEFT | TASK_STATUS_BIT_RIGHT)
    }
    pub fn data_map_task_start(&self) {
        self.start(TASK_STATUS_BIT_DATA_MAP);
    }
    pub fn data_map_task_complete(&self) {
        self.complete(TASK_STATUS_BIT_DATA_MAP);
    }
    pub fn mon_task_start(&self) {
        self.start(TASK_STATUS_BIT_MON);
    }
    pub fn mon_task_complete(&self) {
        self.complete(TASK_STATUS_BIT_MON);
    }
}

/// Build an S3 client from a shared SDK config plus per-run overrides.
pub fn build_s3_client(
    sdk_config: &aws_config::SdkConfig,
    region: Option<&str>,
    endpoint: Option<&str>,
    force_path_style: bool,
) -> aws_sdk_s3::Client {
    let mut builder = aws_sdk_s3::config::Builder::from(sdk_config);
    if let Some(region_str) = region {
        builder = builder.region(aws_sdk_s3::config::Region::new(region_str.to_owned()));
    }
    if let Some(endpoint_url) = endpoint {
        builder = builder.endpoint_url(endpoint_url.to_owned());
    }
    if force_path_style {
        builder = builder.force_path_style(true);
    }
    aws_sdk_s3::Client::from_conf(builder.build())
}

// ── S3TaskContext ──────────────────────────────────────────

#[derive(Clone)]
pub struct S3TaskContext {
    pub s3_bucket_name: String,
    pub s3_client: aws_sdk_s3::Client,
    pub data_map_channel: mpsc::Sender<ObjectPage>,
    pub dir: u8,
    pub g_state: GlobalState,
    // Trace / S3-compat observability
    pub trace_writer: Option<Arc<dyn S3TraceWriter>>,
    pub endpoint_url: String,
    pub region: Option<String>,
    pub addressing_style: String,
    pub delimiter: Option<String>,
    pub max_keys: Option<i32>,
    /// List every version (ListObjectVersions) instead of current objects.
    pub versions: bool,
    /// Stats-only listing (`list` without `-o`): skip parsing metadata fields
    /// unused by summary metrics.
    pub summary_only: bool,
    pub max_attempts: u32,
    /// Seed for the pause between consecutive retries of one segment. Shared
    /// with the SDK's own backoff setting; the app layer owns the retry that
    /// actually paces a rate-limited endpoint.
    pub initial_backoff_secs: u64,
    pub operation_timeout_secs: u64,
    /// Filled by the list reactor as it exits: the key ranges left unwritten,
    /// for the checkpoint a graceful interrupt saves.
    pub resume_progress: Arc<Mutex<Option<crate::checkpoint::ResumeProgress>>>,
    /// This side's request window: every page and probe takes a slot.
    pub window: Arc<crate::window::Window>,
}

/// What `S3TaskContext::new` builds a list side's context from.
pub struct TaskContextParams<'a> {
    pub bucket: &'a str,
    pub region: Option<&'a str>,
    pub endpoint: Option<&'a str>,
    pub force_path_style: bool,
    pub sdk_config: &'a aws_config::SdkConfig,
    pub s3_config: &'a S3Config,
    pub data_map_channel: mpsc::Sender<ObjectPage>,
    pub dir: u8,
    pub g_state: GlobalState,
    pub trace_writer: Option<Arc<dyn S3TraceWriter>>,
    pub addressing_style: &'a str,
    pub delimiter: Option<&'a str>,
    pub max_keys: Option<i32>,
    pub versions: bool,
    pub window: Arc<crate::window::Window>,
}

impl S3TaskContext {
    pub async fn load_sdk_config(s3_config: &S3Config) -> aws_config::SdkConfig {
        aws_config::from_env()
            // One attempt per SDK call: the segment loop owns retries, and two
            // retry layers stacked here did more than duplicate work.
            // `operation_timeout` (the whole call) and `operation_attempt_timeout`
            // (one try) are both `operation_timeout_secs`, and the app's own
            // per-page watchdog is the same value again — so the SDK's retry
            // sequence was always cut short before it could return the
            // `ServiceError` it had. A rate-limited bucket therefore surfaced as
            // a stream timeout: the throttle counters, which increment where
            // that error is handled, stayed at zero while the run spent its
            // whole budget being told to slow down. With a single attempt the
            // real error reaches the segment loop, which classifies it, counts
            // it, and backs off.
            .retry_config(aws_config::retry::RetryConfig::standard().with_max_attempts(1))
            // The run's own timeouts (`window::Window::timeout`: ten typical
            // latencies, at least `operation_timeout_secs`, at most a
            // minute) decide when a request has taken too long; the SDK's
            // are only a backstop at that ceiling.
            .timeout_config({
                let ceiling =
                    std::time::Duration::from_secs(s3_config.operation_timeout_secs.max(60));
                aws_config::timeout::TimeoutConfigBuilder::new()
                    .connect_timeout(std::time::Duration::from_secs(
                        s3_config.connect_timeout_secs,
                    ))
                    .operation_timeout(ceiling)
                    .read_timeout(ceiling)
                    .operation_attempt_timeout(ceiling)
                    .build()
            })
            .http_client(crate::http_client::build_shared_http_client())
            .app_name(
                aws_sdk_s3::config::AppName::new("s3tl")
                    .expect("static app name is a valid AppName"),
            )
            .load()
            .await
    }

    pub fn new(p: TaskContextParams<'_>) -> Self {
        let s3_client = build_s3_client(p.sdk_config, p.region, p.endpoint, p.force_path_style);

        Self {
            s3_bucket_name: p.bucket.to_string(),
            s3_client,
            data_map_channel: p.data_map_channel,
            dir: p.dir,
            g_state: p.g_state,
            trace_writer: p.trace_writer,
            endpoint_url: p.endpoint.unwrap_or("https://s3.amazonaws.com").to_string(),
            region: p.region.map(str::to_string),
            addressing_style: p.addressing_style.to_string(),
            delimiter: p.delimiter.map(str::to_string),
            max_keys: p.max_keys,
            versions: p.versions,
            summary_only: false,
            max_attempts: p.s3_config.max_attempts.max(1),
            initial_backoff_secs: p.s3_config.initial_backoff_secs,
            operation_timeout_secs: p.s3_config.operation_timeout_secs.max(1),
            resume_progress: Arc::new(Mutex::new(None)),
            window: p.window,
        }
    }

    pub fn get_tracker(&self) -> Arc<HttpStatusCodeTracker> {
        self.g_state.get_tracker()
    }
    pub fn start(&self) {
        self.g_state.list_task_start(self.dir);
    }
    pub fn complete(&self) {
        self.g_state.list_task_complete(self.dir);
    }
    pub fn is_running(&self) -> bool {
        self.g_state.list_task_is_running(self.dir)
    }
    pub fn is_quit(&self) -> bool {
        self.g_state.is_quit()
    }
}

// ── DataMapContext ─────────────────────────────────────────

pub struct DataMapContext {
    pub data_map_channel: mpsc::Receiver<ObjectPage>,
    pub g_state: GlobalState,
}

impl DataMapContext {
    pub fn new(data_map_channel: mpsc::Receiver<ObjectPage>, g_state: GlobalState) -> Self {
        Self {
            data_map_channel,
            g_state,
        }
    }
    pub fn start(&self) {
        self.g_state.data_map_task_start();
    }
    pub fn complete(&self) {
        self.g_state.data_map_task_complete();
    }
    pub fn quit(&self) {
        self.g_state.quit();
    }
    pub fn is_quit(&self) -> bool {
        self.g_state.is_quit()
    }
    pub fn all_list_tasks_is_running(&self) -> bool {
        self.g_state.all_list_tasks_is_running()
    }
}

// ── MonContext ─────────────────────────────────────────────

pub struct MonContext {
    pub g_state: GlobalState,
}

impl MonContext {
    pub fn new(g_state: GlobalState) -> Self {
        Self { g_state }
    }
    pub fn get_tracker(&self) -> Arc<HttpStatusCodeTracker> {
        self.g_state.get_tracker()
    }
    pub fn start(&self) {
        self.g_state.mon_task_start();
    }
    pub fn complete(&self) {
        self.g_state.mon_task_complete();
    }
    pub fn is_quit(&self) -> bool {
        self.g_state.is_quit()
    }
}

// ── KeySpace hints ─────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct KeySpacePair {
    pub index: usize,
    pub start: String,
    pub end: Option<String>,
}

impl KeySpacePair {
    pub fn new(index: usize, start: String, end: String) -> Self {
        let e = if end.is_empty() { None } else { Some(end) };
        Self {
            index,
            start,
            end: e,
        }
    }
}

pub struct KeySpaceHints {
    inner: VecDeque<KeySpacePair>,
    inflight: HashMap<usize, KeySpacePair>,
    done: Vec<KeySpacePair>,
}

impl KeySpaceHints {
    pub fn new_from(hints: &[String]) -> Self {
        let v = Self::pairs_from_boundaries(hints);
        Self {
            inner: v,
            inflight: HashMap::new(),
            done: Vec::new(),
        }
    }

    /// Segments for exactly the given ranges — a resume from a checkpoint
    /// that recorded the unwritten key space (0.36+).
    pub fn from_ranges(ranges: &[crate::checkpoint::ResumeRange]) -> Self {
        let inner = ranges
            .iter()
            .enumerate()
            .map(|(index, range)| KeySpacePair {
                index,
                start: range.start_after.clone(),
                end: range.end.clone().filter(|end| !end.is_empty()),
            })
            .collect();
        Self {
            inner,
            inflight: HashMap::new(),
            done: Vec::new(),
        }
    }

    fn pairs_from_boundaries(hints: &[String]) -> VecDeque<KeySpacePair> {
        let mut v = VecDeque::new();
        if hints.is_empty() {
            // No hints → single segment covering everything.
            v.push_back(KeySpacePair::new(0, String::new(), String::new()));
            return v;
        }

        let mut start = String::new();
        for (i, key) in hints.iter().enumerate() {
            v.push_back(KeySpacePair::new(i, start.clone(), key.clone()));
            start = key.clone();
        }
        v.push_back(KeySpacePair::new(hints.len(), start, String::new()));
        v
    }

    pub fn next(&mut self) -> Option<KeySpacePair> {
        if let Some(pair) = self.inner.pop_front() {
            self.inflight.insert(pair.index, pair.clone());
            return Some(pair);
        }
        None
    }

    pub fn finish(&mut self, index: usize) {
        if let Some(pair) = self.inflight.remove(&index) {
            self.done.push(pair);
            return;
        }
        log::warn!("KeySpaceHints::finish: index {} not in inflight", index);
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub fn done_count(&self) -> usize {
        self.done.len()
    }
    pub fn total_count(&self) -> usize {
        self.done.len() + self.inflight.len() + self.inner.len()
    }

    /// One past the highest segment index this set holds.  After a resume the
    /// set holds only the unfinished segments, which keep their original
    /// indices, so `total_count()` can be *below* an index still in flight —
    /// anything minting fresh indices (runtime-split children) must start here.
    pub fn index_end(&self) -> usize {
        self.inner
            .iter()
            .map(|p| p.index)
            .chain(self.inflight.keys().copied())
            .chain(self.done.iter().map(|p| p.index))
            .max()
            .map_or(0, |max| max + 1)
    }
}

// ── Tests ──────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_classes_roundtrip_including_vendor_names() {
        assert_eq!(storage_class_code(""), 0);
        assert_eq!(storage_class_name(0), None);
        for name in ["STANDARD", "GLACIER_IR", "EXPRESS_ONEZONE"] {
            assert_eq!(storage_class_name(storage_class_code(name)), Some(name));
        }
        let vendor = storage_class_code("ARCHIVE_COLD_X");
        assert!(vendor as usize > KNOWN_STORAGE_CLASSES.len());
        assert_eq!(storage_class_code("ARCHIVE_COLD_X"), vendor);
        assert_eq!(storage_class_name(vendor), Some("ARCHIVE_COLD_X"));
    }

    #[test]
    fn object_conversion_keeps_millis_and_storage_class() {
        let object = aws_sdk_s3::types::Object::builder()
            .key("k")
            .last_modified(aws_sdk_s3::primitives::DateTime::from_millis(
                1_767_225_600_123,
            ))
            .storage_class(aws_sdk_s3::types::ObjectStorageClass::StandardIa)
            .build();
        let props = ObjectProps::from(&object);
        assert_eq!(props.last_modified_millis(), 1_767_225_600_123);
        assert_eq!(props.storage_class_name(), Some("STANDARD_IA"));
    }

    #[test]
    fn decode_hex16_matches_the_hex_crate_for_every_byte_at_every_position() {
        let base = *b"0123456789abcdefABCDEF0123456789";
        for pos in 0..32 {
            for byte in 0..=255u8 {
                let mut input = base;
                input[pos] = byte;
                let mut ours = [0u8; 16];
                let mut theirs = [0u8; 16];
                let ok = decode_hex16(&input, &mut ours);
                let expected = hex::decode_to_slice(input, &mut theirs).is_ok();
                assert_eq!(ok, expected, "pos {pos} byte {byte:#x}");
                if ok {
                    assert_eq!(ours, theirs, "pos {pos} byte {byte:#x}");
                }
            }
        }
        assert!(!decode_hex16(b"0123", &mut [0u8; 16]));
    }

    #[test]
    fn test_object_key_top_level() {
        let key = ObjectKey::from("test.jpg");
        let (prefix, name) = key.decode();
        assert_eq!(prefix, "/");
        assert_eq!(key.prefix(), "");
        assert_eq!(name, "test.jpg");
        let rebuilt = ObjectKey::encode(&prefix, &name);
        assert_eq!(rebuilt.as_str(), "test.jpg");
    }

    #[test]
    fn test_object_key_nested() {
        let key = ObjectKey::from("a/b/c/test.jpg");
        let (prefix, name) = key.decode();
        assert_eq!(prefix, "a/b/c");
        assert_eq!(key.prefix(), "a/b/c/");
        assert_eq!(name, "test.jpg");
        let rebuilt = ObjectKey::encode(&prefix, &name);
        assert_eq!(rebuilt.as_str(), "a/b/c/test.jpg");
    }

    #[test]
    fn test_object_key_prefix_is_unambiguous() {
        let prefixes: Vec<String> = ["x", "/x", "//x", "a/x", "a//x"]
            .iter()
            .map(|raw| ObjectKey::from(*raw).prefix().to_string())
            .collect();
        assert_eq!(prefixes, vec!["", "/", "//", "a/", "a//"]);
    }

    #[test]
    fn test_object_key_into_decoded_matches_decode() {
        for raw in ["test.jpg", "a/b/c/test.jpg", "dir/", "a//b", "/leading"] {
            let key = ObjectKey::from(raw);
            assert_eq!(key.decode(), ObjectKey::from(raw).into_decoded(), "{raw}");
        }
    }

    #[test]
    fn test_key_space_hints_empty() {
        let hints = KeySpaceHints::new_from(&[]);
        assert_eq!(hints.total_count(), 1);
    }

    #[test]
    fn test_key_space_hints_with_boundaries() {
        let boundaries = vec!["b/".to_string(), "d/".to_string()];
        let mut hints = KeySpaceHints::new_from(&boundaries);
        assert_eq!(hints.total_count(), 3); // ""→b/, b/→d/, d/→""
        assert_eq!(hints.index_end(), 3);

        let p0 = hints.next().unwrap();
        assert_eq!(p0.start, "");
        assert_eq!(p0.end.as_deref(), Some("b/"));

        let p1 = hints.next().unwrap();
        assert_eq!(p1.start, "b/");
        assert_eq!(p1.end.as_deref(), Some("d/"));

        let p2 = hints.next().unwrap();
        assert_eq!(p2.start, "d/");
        assert_eq!(p2.end, None);

        assert!(hints.next().is_none());
    }

    #[test]
    fn test_key_space_hints_start_after_clean() {
        // Verify that generated start_after values are the exact boundary
        // strings — no leading whitespace, no quotes, no trailing commas.
        let boundaries = vec![
            "alpha/".to_string(),
            "beta/file-05.txt".to_string(),
            "logs/file with spaces.log".to_string(),
            "logs/file+plus.log".to_string(),
            "中文/Unicode".to_string(),
        ];
        let mut hints = KeySpaceHints::new_from(&boundaries);

        // Segment 0: "" → "alpha/"
        let p0 = hints.next().unwrap();
        assert_eq!(p0.start, "");
        assert_eq!(p0.end.as_deref(), Some("alpha/"));

        // Segment 1: "alpha/" → "beta/file-05.txt"
        let p1 = hints.next().unwrap();
        assert_eq!(p1.start, "alpha/");
        assert_eq!(p1.end.as_deref(), Some("beta/file-05.txt"));

        // Segment 2: "beta/file-05.txt" → "logs/file with spaces.log"
        let p2 = hints.next().unwrap();
        assert_eq!(p2.start, "beta/file-05.txt");
        assert_eq!(p2.end.as_deref(), Some("logs/file with spaces.log"));

        // Segment 3: "logs/file with spaces.log" → "logs/file+plus.log"
        let p3 = hints.next().unwrap();
        assert_eq!(p3.start, "logs/file with spaces.log");
        assert_eq!(p3.end.as_deref(), Some("logs/file+plus.log"));

        // Segment 4: "logs/file+plus.log" → "中文/Unicode"
        let p4 = hints.next().unwrap();
        assert_eq!(p4.start, "logs/file+plus.log");
        assert_eq!(p4.end.as_deref(), Some("中文/Unicode"));

        // Segment 5: "中文/Unicode" → (none)
        let p5 = hints.next().unwrap();
        assert_eq!(p5.start, "中文/Unicode");
        assert_eq!(p5.end, None);

        assert!(hints.next().is_none());
    }

    #[test]
    fn test_key_space_hints_with_special_chars_preserved() {
        // Verify spaces, +, /, %, Chinese/Unicode are preserved.
        let boundaries = vec![
            "a b/key.log".to_string(),
            "a+b/key.log".to_string(),
            "a%b/key.log".to_string(),
            "中文/key.log".to_string(),
        ];
        let mut hints = KeySpaceHints::new_from(&boundaries);

        let p = hints.next().unwrap();
        assert_eq!(p.start, "");
        assert_eq!(p.end.as_deref(), Some("a b/key.log"));

        let p = hints.next().unwrap();
        assert_eq!(p.start, "a b/key.log");
        assert_eq!(p.end.as_deref(), Some("a+b/key.log"));

        let p = hints.next().unwrap();
        assert_eq!(p.start, "a+b/key.log");
        assert_eq!(p.end.as_deref(), Some("a%b/key.log"));

        let p = hints.next().unwrap();
        assert_eq!(p.start, "a%b/key.log");
        assert_eq!(p.end.as_deref(), Some("中文/key.log"));
    }

    #[test]
    fn test_classify_pair_equal() {
        let left = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE, 100, [0xab; 16]);
        let right = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE, 100, [0xab; 16]);
        assert_eq!(
            ObjectProps::classify_pair(&left, &right),
            MatchResult::Equal
        );
    }

    #[test]
    fn test_classify_pair_size_diff_is_astrisk() {
        let left = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE, 100, [0xab; 16]);
        let right = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE, 200, [0xab; 16]);
        assert_eq!(
            ObjectProps::classify_pair(&left, &right),
            MatchResult::Astrisk
        );
    }

    #[test]
    fn test_classify_pair_etag_not_avail_is_astrisk() {
        // Unavailable (all-zero) ETag on either side cannot verify equality.
        let avail = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE, 100, [0xab; 16]);
        let missing = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE, 100, [0; 16]);
        assert!(missing.is_etag_not_avail());
        assert_eq!(
            ObjectProps::classify_pair(&avail, &missing),
            MatchResult::Astrisk
        );
        assert_eq!(
            ObjectProps::classify_pair(&missing, &missing),
            MatchResult::Astrisk
        );
    }

    #[test]
    fn test_metrics_snapshot_reports_throttling() {
        let g = GlobalState::new(Arc::new(AtomicBool::new(false)), 1);
        assert_eq!(g.metrics_snapshot().throttled_responses, 0);
        assert!(g.metrics_snapshot().http_error_statuses.is_empty());

        g.inc_throttled();
        g.inc_throttled();
        g.tracker.inc_sync(503);
        g.tracker.inc_sync(503);
        g.tracker.inc_sync(500);

        let snap = g.metrics_snapshot();
        assert_eq!(snap.throttled_responses, 2);
        assert_eq!(
            snap.http_error_statuses
                .iter()
                .map(|m| (m.status, m.count))
                .collect::<Vec<_>>(),
            vec![(500, 1), (503, 2)],
            "the histogram is the raw evidence behind the throttle count"
        );
    }

    #[test]
    fn test_classify_pair_etag_mismatch_is_astrisk() {
        let left = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE, 100, [0xab; 16]);
        let right = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE, 100, [0x42; 16]);
        assert_eq!(
            ObjectProps::classify_pair(&left, &right),
            MatchResult::Astrisk
        );
    }

    #[test]
    fn test_object_props_list_output_includes_open_list_object() {
        let props = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, 100, [1u8; 16]);
        assert!(props.include_in_list_output());
    }

    #[test]
    fn test_object_props_list_output_excludes_filter_out_status() {
        let mut props = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, 100, [1u8; 16]);
        props.status = OBJECT_PROPS_STATUS_FILTER_OUT;
        assert!(!props.include_in_list_output());
    }

    #[test]
    fn test_object_props_list_output_excludes_invalid_direction_state() {
        let mut props = ObjectProps::default();
        props.status = OBJECT_PROPS_STATUS_OPEN;
        assert!(!props.include_in_list_output());

        props.set_dir(S3_TASK_CONTEXT_DIR_LEFT | S3_TASK_CONTEXT_DIR_RIGHT);
        assert!(!props.include_in_list_output());
    }

    #[test]
    fn test_object_props_list_output_excludes_diff_mode() {
        let props = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE, 100, [1u8; 16]);
        assert!(!props.include_in_list_output());
    }

    /// Build the SDK object the listing path actually converts from, so these
    /// exercise the real `From` impl rather than a re-implementation of it.
    fn object_with_etag(etag: &str) -> aws_sdk_s3::types::Object {
        aws_sdk_s3::types::Object::builder()
            .key("k")
            .size(1)
            .e_tag(etag)
            .build()
    }

    #[test]
    fn test_malformed_etags_are_unavailable_not_partially_decoded() {
        // Different malformed values used to decode to the same partial
        // digest ("ab" then zeros) and compare equal in diff.
        // They are kept verbatim instead, and differ.
        let z = ObjectProps::from(&object_with_etag(&format!("\"ab{}\"", "Z".repeat(30))));
        let y = ObjectProps::from(&object_with_etag(&format!("\"ab{}\"", "Y".repeat(30))));
        assert_eq!(z.etag_md5, [0; 16]);
        assert_eq!(
            z.etag_other(),
            Some(format!("ab{}", "Z".repeat(30)).as_str())
        );
        assert_eq!(ObjectProps::classify_pair(&z, &y), MatchResult::Astrisk);
        // A bad part count is not a single-part ETag of the same digest.
        let digest = "d41d8cd98f00b204e9800998ecf8427e";
        let bad_parts = ObjectProps::from(&object_with_etag(&format!("\"{}-x1\"", digest)));
        assert_eq!(bad_parts.etag_md5, [0; 16]);
        assert_eq!(
            bad_parts.etag_other(),
            Some(format!("{}-x1", digest).as_str())
        );
    }

    #[test]
    fn test_pre_epoch_last_modified_clamps_to_zero() {
        let object = aws_sdk_s3::types::Object::builder()
            .key("k")
            .last_modified(aws_sdk_s3::primitives::DateTime::from_secs(-62_135_596_800))
            .build();
        assert_eq!(ObjectProps::from(&object).last_modified_millis(), 0);
    }

    #[test]
    fn test_etag_parses_single_part() {
        let props = ObjectProps::from(&object_with_etag("\"d41d8cd98f00b204e9800998ecf8427e\""));
        assert_eq!(props.etag_string(), "d41d8cd98f00b204e9800998ecf8427e");
        assert!(!props.is_etag_not_avail());
    }

    #[test]
    fn test_etag_parses_multipart() {
        let props = ObjectProps::from(&object_with_etag("\"d41d8cd98f00b204e9800998ecf8427e-37\""));
        assert_eq!(props.etag_string(), "d41d8cd98f00b204e9800998ecf8427e-37");
        assert_eq!(props.etag_parts, 37);
    }

    #[test]
    fn test_etag_parses_max_realistic_part_count() {
        // S3 caps multipart uploads at 10000 parts.
        let props = ObjectProps::from(&object_with_etag(
            "\"d41d8cd98f00b204e9800998ecf8427e-10000\"",
        ));
        assert_eq!(props.etag_parts, 10_000);
    }

    #[test]
    fn test_non_ascii_etag_does_not_panic() {
        // Regression: `&x[1..33]` panicked when byte 1 landed inside a
        // multi-byte character, and the panicking segment task used to be
        // swallowed by the reactor — one malformed ETag from an S3-compatible
        // endpoint silently dropped that segment's whole key range from the
        // output. The value must simply fail to parse.
        let etag = format!("\u{65e5}{}", "a".repeat(31)); // 34 bytes, byte 1 is mid-char
        assert_eq!(etag.len(), 34);
        let props = ObjectProps::from(&object_with_etag(&etag));
        assert_eq!(props.etag_other(), Some(etag.as_str()));
    }

    #[test]
    fn test_non_ascii_multipart_shaped_etag_does_not_panic() {
        // Same hazard on the multipart branch: byte 33 is a valid `-`, so the
        // length check passes, but the hex span and the part-count span are
        // both cut on byte indices.
        let etag = format!("\u{65e5}{}-\u{65e5}7\"", "a".repeat(30));
        assert_eq!(etag.as_bytes()[33], b'-');
        let props = ObjectProps::from(&object_with_etag(&etag));
        assert_eq!(props.etag_md5, [0; 16]);
        assert!(props.etag_other().is_some());
    }

    #[test]
    fn object_props_stays_compact() {
        // The listing moves millions of these through channels.
        assert_eq!(std::mem::size_of::<ObjectProps>(), 48);
    }

    #[test]
    fn test_etag_forms() {
        let digest = "d41d8cd98f00b204e9800998ecf8427e";
        // Quotes are optional: an unquoted MD5 is the same ETag.
        let quoted = ObjectProps::from(&object_with_etag(&format!("\"{}\"", digest)));
        let unquoted = ObjectProps::from(&object_with_etag(digest));
        assert_eq!(unquoted.etag(), quoted.etag());
        assert!(unquoted.etag_other().is_none());
        // Empty is unavailable, which diff reports as a difference.
        assert!(ObjectProps::from(&object_with_etag("\"\"")).is_etag_not_avail());
        assert!(ObjectProps::from(&object_with_etag("")).is_etag_not_avail());
        // Anything else is another vendor's format, kept verbatim.
        for (etag, kept) in [
            (
                "\"zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz\"",
                "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
            ),
            (
                "\"d41d8cd98f00b204e9800998ecf8427e-\"",
                "d41d8cd98f00b204e9800998ecf8427e-",
            ),
            ("W/\"abc\"", "W/\"abc\""),
        ] {
            let props = ObjectProps::from(&object_with_etag(etag));
            assert_eq!(props.etag_other(), Some(kept), "{etag:?}");
            assert!(!props.is_etag_not_avail());
            let mut buf = [0u8; 43];
            assert_eq!(props.etag_text(&mut buf), Some(kept));
        }
    }

    #[test]
    fn test_verbatim_etags_compare_as_text() {
        let dir_l = S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE;
        let dir_r = S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE;
        let with = |dir: u8, etag: &str| {
            let mut p = ObjectProps::new_open(dir, 5, [0; 16]);
            p.set_etag(etag);
            p
        };
        assert_eq!(
            ObjectProps::classify_pair(&with(dir_l, "\"v1-abc\""), &with(dir_r, "\"v1-abc\"")),
            MatchResult::Equal
        );
        assert_eq!(
            ObjectProps::classify_pair(&with(dir_l, "\"v1-abc\""), &with(dir_r, "\"v1-abd\"")),
            MatchResult::Astrisk
        );
        // Verbatim against MD5 never compares equal.
        let md5 = format!("\"{}\"", "ab".repeat(16));
        assert_eq!(
            ObjectProps::classify_pair(&with(dir_l, "\"v1-abc\""), &with(dir_r, &md5)),
            MatchResult::Astrisk
        );
    }

    #[test]
    fn test_object_props_fast_etag_matches_plain_etag_string() {
        let props = ObjectProps::new_open(
            S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE,
            100,
            [
                0x00, 0x01, 0x02, 0x03, 0x0a, 0x0b, 0x0c, 0x0d, 0x10, 0x11, 0x12, 0x13, 0xfa, 0xfb,
                0xfc, 0xff,
            ],
        );
        let mut buf = [0u8; 43];
        assert_eq!(props.write_etag_to_buffer(&mut buf), props.etag_string());
    }

    #[test]
    fn test_object_props_fast_etag_matches_multipart_etag_string() {
        let mut props =
            ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, 100, [0xabu8; 16]);
        props.etag_parts = 12_345;
        let mut buf = [0u8; 43];
        assert_eq!(props.write_etag_to_buffer(&mut buf), props.etag_string());
    }

    #[test]
    fn test_object_props_fast_etag_matches_max_parts_etag_string() {
        let mut props =
            ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, 100, [0xffu8; 16]);
        props.etag_parts = u32::MAX;
        let mut buf = [0u8; 43];
        assert_eq!(props.write_etag_to_buffer(&mut buf), props.etag_string());
    }

    #[test]
    fn test_object_props_fast_etag_matches_zero_etag_string() {
        let props = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, 100, [0u8; 16]);
        let mut buf = [0u8; 43];
        assert_eq!(props.write_etag_to_buffer(&mut buf), props.etag_string());
    }

    #[test]
    fn test_object_page_arena_operations_and_url_decode() {
        let mut page = ObjectPage::with_capacity(4, 32);
        let mk = |sz: u64| ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, sz, [0; 16]);
        page.push("a/1", mk(10));
        page.push("a/2+b", mk(20));
        page.push("b/%E4%B8%AD", mk(30));
        page.push("c/4", mk(40));
        assert_eq!(page.len(), 4);
        assert_eq!(page.first_key(), Some("a/1"));
        assert_eq!(page.last_key(), Some("c/4"));

        // split_off + append round-trip
        let mut tail = page.split_off(2);
        assert_eq!(page.len(), 2);
        assert_eq!(tail.len(), 2);
        assert_eq!(tail.key(0), "b/%E4%B8%AD");
        assert_eq!(tail.key(1), "c/4");
        page.append(&mut tail);
        assert!(tail.is_empty());
        assert_eq!(page.len(), 4);

        // url_decode_in_place decodes encoded keys and preserves plain keys
        page.url_decode_in_place();
        let keys: Vec<&str> = page.iter().map(|(k, _)| k).collect();
        assert_eq!(keys, ["a/1", "a/2 b", "b/中", "c/4"]);
        let sizes: Vec<u64> = page.iter().map(|(_, p)| p.size()).collect();
        assert_eq!(sizes, [10, 20, 30, 40]);

        // retain_indices + truncate
        page.retain_indices(|i| i != 1);
        assert_eq!(
            page.iter().map(|(k, _)| k).collect::<Vec<_>>(),
            ["a/1", "b/中", "c/4"]
        );
        page.truncate(2);
        assert_eq!(
            page.iter().map(|(k, _)| k).collect::<Vec<_>>(),
            ["a/1", "b/中"]
        );
        assert_eq!(key_prefix("a/b/c.txt"), "a/b/");
        assert_eq!(key_prefix("plain.txt"), "");
    }
}
