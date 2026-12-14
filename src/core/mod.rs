use serde::{Deserialize, Serialize};

// ── Constants ──────────────────────────────────────────────

pub(crate) const DEFAULT_TASK_HEARTBEAT_INTERVAL_SECS: u64 = 5;

// ── ObjectProps: bit-flag state machine ────────────────────

pub(super) const OBJECT_PROPS_FLAG_S3_GP_BUCKET: u8 = 0b1;
pub(super) const OBJECT_PROPS_FLAG_DIR_LEFT: u8 = 0b1000_0000;
pub(super) const OBJECT_PROPS_FLAG_DIR_RIGHT: u8 = 0b0100_0000;
#[cfg(test)]
pub(super) const OBJECT_PROPS_FLAG_DIR_BOTH: u8 = 0b1100_0000;
pub(crate) const OBJECT_PROPS_FLAG_DIFF_MODE: u8 = 0b0010_0000;
/// A `--delimiter` run's CommonPrefix, emitted as a row: not an object.
pub(super) const OBJECT_PROPS_FLAG_COMMON_PREFIX: u8 = 0b0000_0010;
/// Valid single-part all-zero 32-hex MD5 ETag (`00000000000000000000000000000000`),
/// distinguishing it from the `([0; 16], 0)` absent-ETag representation.
pub(super) const OBJECT_PROPS_FLAG_ZERO_MD5: u8 = 0b0000_0100;

pub(super) const OBJECT_PROPS_STATUS_OPEN: u8 = 0xFF;
#[cfg(test)]
pub(super) const OBJECT_PROPS_STATUS_FILTER_OUT: u8 = 4;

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

mod diff_batch;
mod page;
mod props;
mod state;

pub(crate) use diff_batch::{
    DIFF_HINT_LEFT_ABSENT, DIFF_HINT_LEFT_NULL_ETAG, DIFF_HINT_LEFT_ZERO_LM,
    DIFF_HINT_RIGHT_ABSENT, DIFF_HINT_RIGHT_NULL_ETAG, DIFF_HINT_RIGHT_ZERO_LM,
};
pub use diff_batch::{
    DIFF_STATUS_CHANGED, DIFF_STATUS_LEFT_ONLY, DIFF_STATUS_RIGHT_ONLY, DiffColumnBatch,
};
pub use page::{ObjectPage, ObjectPageIter, SparseStringArena};
pub(crate) use page::{
    PAGE_HINT_EXTRA_SC, PAGE_HINT_NON_STANDARD_SC, PAGE_HINT_NULL_ETAG, PAGE_HINT_SORTED,
    PAGE_HINT_SUMMARY, PAGE_HINT_ZERO_LM, PAGE_HINT_ZERO_SC, ROW_FLAG_COMMON_PREFIX,
    ROW_FLAG_DELETE_MARKER, ROW_FLAG_LATEST,
};
pub(crate) use props::{
    KNOWN_STORAGE_CLASS_JSON, KNOWN_STORAGE_CLASSES, OTHER_STORAGE_CLASS, checksum_algorithm_bit,
    epoch_millis_u64, extra_storage_classes_snapshot, parse_etag, parse_etag_inner,
};
pub use props::{ObjectExtra, ObjectProps, storage_class_code, storage_class_name};
pub use state::{
    CompareMode, DataMapContext, DataSummary, DiffCounts, GlobalState, HttpStatusMetric,
    KeySpaceHints, KeySpacePair, MonContext, OutputPart, PrefixMetric, RunMetricsSnapshot,
    S3TaskContext, TaskContextParams, build_s3_client,
};

// ── Tests ──────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::props::{CFLAG_MASK, decode_hex16};
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    #[test]
    fn storage_classes_roundtrip_including_vendor_names() {
        assert_eq!(storage_class_code(""), 0);
        assert_eq!(storage_class_name(0), None);
        for name in ["STANDARD", "GLACIER_IR", "EXPRESS_ONEZONE"] {
            assert_eq!(
                storage_class_name(storage_class_code(name)).as_deref(),
                Some(name)
            );
        }
        let vendor = storage_class_code("ARCHIVE_COLD_X");
        assert!(vendor as usize > KNOWN_STORAGE_CLASSES.len());
        assert_eq!(storage_class_code("ARCHIVE_COLD_X"), vendor);
        assert_eq!(
            storage_class_name(vendor).as_deref(),
            Some("ARCHIVE_COLD_X")
        );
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
        assert_eq!(props.storage_class_name().as_deref(), Some("STANDARD_IA"));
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
        let g = GlobalState::new(Arc::new(AtomicBool::new(false)));
        assert_eq!(g.metrics_snapshot().throttled_responses, 0);
        assert!(g.metrics_snapshot().http_error_statuses.is_empty());

        g.inc_throttled();
        g.inc_throttled();
        g.get_tracker().inc_sync(503);
        g.get_tracker().inc_sync(503);
        g.get_tracker().inc_sync(500);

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

    #[test]
    fn test_parse_etag_rejects_leading_zero_and_caps_structured_part_count() {
        let md5 = "d41d8cd98f00b204e9800998ecf8427e";
        // `-1` parses as structured multipart ETag, while `-01` and `-0` stay raw in etag_other
        // so `-01` and `-1` are never treated as equal.
        let p1 = parse_etag(&format!("\"{md5}-1\""));
        assert!(p1.has_md5);
        assert_eq!(p1.parts, 1);
        assert!(p1.other.is_none());

        let p01 = parse_etag(&format!("\"{md5}-01\""));
        assert!(!p01.has_md5);
        assert_eq!(p01.parts, 0);
        assert_eq!(p01.other.as_deref(), Some(format!("{md5}-01").as_str()));

        let p0 = parse_etag(&format!("\"{md5}-0\""));
        assert!(!p0.has_md5);
        assert_eq!(p0.parts, 0);
        assert_eq!(p0.other.as_deref(), Some(format!("{md5}-0").as_str()));

        // Part counts > u16::MAX stay raw consistently (both in parse_etag and ObjectPage::push).
        let pmax = parse_etag(&format!("\"{md5}-65535\""));
        assert!(pmax.has_md5);
        assert_eq!(pmax.parts, 65535);
        assert!(pmax.other.is_none());

        let pover = parse_etag(&format!("\"{md5}-65536\""));
        assert!(!pover.has_md5);
        assert_eq!(pover.parts, 0);
        assert_eq!(
            pover.other.as_deref(),
            Some(format!("{md5}-65536").as_str())
        );

        // Verify ObjectPage diff equality treats `-01` and `-1` as distinct.
        let mut left = ObjectPage::new();
        let mut lp = ObjectProps::new_open(0, 10, [0; 16]);
        lp.set_etag(&format!("\"{md5}-01\""));
        left.push("k", lp);

        let mut right = ObjectPage::new();
        let mut rp = ObjectProps::new_open(0, 10, [0; 16]);
        rp.set_etag(&format!("\"{md5}-1\""));
        right.push("k", rp);

        assert!(!ObjectPage::pair_is_equal(
            CompareMode::Etag,
            &left,
            0,
            &right,
            0
        ));
    }

    #[test]
    fn diff_column_batch_filter_mask_allocates_exact_kept_key_bytes() {
        let mut page = ObjectPage::with_capacity(1024, 1024 * 64);
        let mut batch = DiffColumnBatch::with_capacity(1024, 1024 * 64);
        for i in 0..1024usize {
            let key = format!("prefix/segment/{i:06}/object-payload-name-padding-0123456789");
            let mut p = ObjectProps::new_open(0, 100, [i as u8; 16]);
            p.set_last_modified_millis(1_700_000_000_000);
            page.push(&key, p);
            batch.push_left_only(&page, i, &key);
        }
        let mut mask = vec![false; 1024];
        mask[512] = true;
        let kept_key = batch.key(512).to_string();
        let filtered = batch.filter_mask(&mask);
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered.key(0), kept_key);
        assert_eq!(
            filtered.key_data.capacity(),
            kept_key.len(),
            "filter_mask must size key_data to exact kept bytes, not full pre-filter size"
        );
    }

    #[test]
    fn summary_page_hints_set_version_cflags_and_sparse_filter_mask() {
        // 1) Summary page must not advertise fast MD5; appending a real page onto an empty
        //    summary page must adopt the real page's page_hints.
        let mut summary = ObjectPage::with_summary_capacity(4, 64);
        assert!(!summary.has_fast_md5());
        let mut real = ObjectPage::new();
        let mut p = ObjectProps::new_open(0, 42, [7u8; 16]);
        p.set_etag("\"0123456789abcdef0123456789abcdef\"");
        real.push("k1", p);
        assert!(real.has_fast_md5());
        summary.append(&mut real);
        assert!(
            summary.has_fast_md5(),
            "appending into empty summary page must initialize page_hints from source"
        );

        // 2) ObjectProps::set_version must preserve CFLAG_MASK bits (checksum algorithm flags).
        let mut vp = ObjectProps::new_open(0, 0, [0u8; 16]);
        vp.set_checksum_alg_mask(CFLAG_MASK);
        let cflags_before = vp.checksum_alg_mask();
        assert_eq!(cflags_before, CFLAG_MASK);
        vp.set_version(Some("v1".into()), true, false);
        assert_eq!(
            vp.checksum_alg_mask(),
            cflags_before,
            "set_version must preserve CFLAG_MASK bits"
        );
        assert!(vp.is_latest());
        assert!(!vp.is_delete_marker());

        // 3) DiffColumnBatch::filter_mask must linearly preserve sparse etag_other & zero_md5_rows.
        let mut left = ObjectPage::new();
        let mut right = ObjectPage::new();
        let mut batch = DiffColumnBatch::new_for(true);
        for i in 0..8usize {
            let key = format!("k{i}");
            let mut lp = ObjectProps::new_open(0, 10, [0; 16]);
            let mut rp = ObjectProps::new_open(0, 10, [0; 16]);
            match i {
                1 | 5 => {
                    lp.set_etag("\"00000000000000000000000000000000\"");
                    rp.set_etag(&format!("\"custom-r-{i}\""));
                }
                2 | 6 => {
                    lp.set_etag(&format!("\"custom-l-{i}\""));
                    rp.set_etag("\"00000000000000000000000000000000\"");
                }
                _ => {
                    lp.set_etag("\"11111111111111111111111111111111\"");
                    rp.set_etag("\"22222222222222222222222222222222\"");
                }
            }
            left.push(&key, lp);
            right.push(&key, rp);
            batch.push_changed(&left, i, &right, i, &key);
        }
        let mask = [false, true, false, false, false, true, true, false];
        let filtered = batch.filter_mask(&mask);
        assert_eq!(filtered.len(), 3);
        assert_eq!(filtered.key(0), "k1");
        assert_eq!(filtered.key(1), "k5");
        assert_eq!(filtered.key(2), "k6");
        let l_zero = filtered.left_zero_md5_rows.as_ref().unwrap();
        assert!(l_zero.contains(0));
        assert!(l_zero.contains(1));
        assert!(!l_zero.contains(2));
        let r_other = filtered.right_etag_other.as_ref().unwrap();
        assert_eq!(r_other.get(0), Some("custom-r-1"));
        assert_eq!(r_other.get(1), Some("custom-r-5"));
        let l_other = filtered.left_etag_other.as_ref().unwrap();
        assert_eq!(l_other.get(2), Some("custom-l-6"));
        let r_zero = filtered.right_zero_md5_rows.as_ref().unwrap();
        assert!(r_zero.contains(2));
        assert!(!filtered.track_checksum);
    }

    #[test]
    fn object_page_copy_row_from_preserves_invariants_across_all_summary_full_combinations() {
        let mut full_src = ObjectPage::new();
        let mut p1 = ObjectProps::new_open(0, 100, [0x11; 16]);
        p1.set_last_modified_millis(1_700_000_000_000);
        p1.set_etag("\"11111111111111111111111111111111-3\"");
        p1.set_storage_class("GLACIER");
        full_src.push("a/obj", p1);
        full_src.push_common_prefix("a/dir/");
        full_src.debug_assert_invariants();

        let mut summary_src = ObjectPage::with_summary_capacity(4, 32);
        summary_src.key_buf_mut().extend_from_slice(b"b/obj");
        summary_src.commit_summary_row(200);
        summary_src.push_common_prefix("b/dir/");
        summary_src.debug_assert_invariants();

        // 1) summary <- summary & summary <- full
        let mut dst_summary = ObjectPage::with_summary_capacity(4, 64);
        dst_summary.copy_row_from(&summary_src, 0);
        dst_summary.copy_row_from(&summary_src, 1);
        dst_summary.copy_row_from(&full_src, 0);
        dst_summary.copy_row_from(&full_src, 1);
        dst_summary.debug_assert_invariants();
        assert!(dst_summary.is_summary());
        assert!(!dst_summary.has_fast_md5());
        assert_eq!(dst_summary.len(), 4);
        assert_eq!(dst_summary.key(0), "b/obj");
        assert_eq!(dst_summary.size(0), 200);
        assert!(dst_summary.is_common_prefix_at(1));
        assert_eq!(dst_summary.key(2), "a/obj");
        assert_eq!(dst_summary.size(2), 100);
        assert!(dst_summary.is_common_prefix_at(3));

        // 2) full <- summary & full <- full (previously corrupted full column lengths!)
        let mut dst_full = ObjectPage::with_capacity(4, 64);
        dst_full.copy_row_from(&summary_src, 0);
        dst_full.copy_row_from(&full_src, 0);
        dst_full.copy_row_from(&summary_src, 1);
        dst_full.copy_row_from(&full_src, 1);
        dst_full.debug_assert_invariants();
        assert!(!dst_full.is_summary());
        assert!(!dst_full.has_fast_md5(), "copied summary row has null ETag");
        assert_eq!(dst_full.len(), 4);
        assert_eq!(dst_full.key(1), "a/obj");
        assert_eq!(dst_full.etag_parts_at(1), 3);
        assert_eq!(
            dst_full.storage_class_name_at(1).as_deref(),
            Some("GLACIER")
        );
        assert!(dst_full.is_common_prefix_at(2));
    }

    #[test]
    fn object_page_seeded_mutation_sequence_preserves_invariants_and_cells() {
        let mut seed: u64 = 0x5eed_cafe_1234_5678;
        let mut next_u64 = || -> u64 {
            seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = seed;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        };

        for round in 0..32u64 {
            let mut page = ObjectPage::new();
            let mut model: Vec<(String, u64, bool)> = Vec::new();
            let count = (next_u64() % 40 + 1) as usize;
            for i in 0..count {
                let kind = next_u64() % 5;
                let key = if kind == 4 {
                    format!("r{round}/k%20{i:03}")
                } else {
                    format!("r{round}/k{i:03}")
                };
                if kind == 0 {
                    let pfx = format!("{key}/");
                    page.push_common_prefix(&pfx);
                    model.push((pfx, 0, true));
                } else {
                    let size = next_u64() % 1_000_000;
                    let mut props = ObjectProps::new_open(0, size, [0; 16]);
                    match kind {
                        1 => props.set_etag("\"00000000000000000000000000000000\""),
                        2 => props.set_etag("\"0123456789abcdef0123456789abcdef-12\""),
                        3 => props.set_etag("\"custom-opaque-etag\""),
                        _ => {}
                    }
                    if next_u64() % 2 == 0 {
                        props.set_last_modified_millis(1_700_000_000_000 + i as u64);
                    }
                    if next_u64() % 3 == 0 {
                        props.set_storage_class("CUSTOM_TIER_X");
                    }
                    page.push(&key, props);
                    model.push((key, size, false));
                }
            }
            page.debug_assert_invariants();

            // split_off + append round-trip
            let mid = page.len() / 2;
            let mut tail = page.split_off(mid);
            page.debug_assert_invariants();
            tail.debug_assert_invariants();
            page.append(&mut tail);
            page.debug_assert_invariants();

            // retain_indices (keep even indices)
            page.retain_indices(|i| i % 2 == 0);
            model = model
                .into_iter()
                .enumerate()
                .filter(|(i, _)| i % 2 == 0)
                .map(|(_, v)| v)
                .collect();
            page.debug_assert_invariants();

            // reorder_by (reverse)
            let order: Vec<usize> = (0..page.len()).rev().collect();
            page = page.reorder_by(&order);
            model.reverse();
            page.debug_assert_invariants();

            // url_decode_in_place
            page.url_decode_in_place();
            for (k, _, _) in &mut model {
                if let Some(dec) = crate::s3::url_decode_key(k) {
                    *k = dec;
                }
            }
            page.debug_assert_invariants();

            assert_eq!(page.len(), model.len());
            for (i, (k, sz, is_cp)) in model.iter().enumerate() {
                assert_eq!(page.key(i), k.as_str());
                assert_eq!(page.size(i), *sz);
                assert_eq!(page.is_common_prefix_at(i), *is_cp);
            }

            // truncate to half
            let keep = page.len() / 2;
            page.truncate(keep);
            page.debug_assert_invariants();
            assert_eq!(page.len(), keep);
        }
    }

    #[test]
    fn summary_page_clear_append_and_empty_split_off_preserve_layout_and_zero_absent_md5() {
        // 1) clear() and empty split_off() preserve PAGE_HINT_SUMMARY.
        let mut s1 = ObjectPage::with_summary_capacity(4, 32);
        s1.key_buf_mut().extend_from_slice(b"a");
        s1.commit_summary_row(10);
        let empty_tail = s1.split_off(1);
        assert!(empty_tail.is_summary());
        assert!(empty_tail.is_empty());

        let mut s2 = ObjectPage::with_summary_capacity(4, 32);
        s2.key_buf_mut().extend_from_slice(b"b");
        s2.commit_summary_row(20);
        s1.append(&mut s2);
        assert_eq!(s1.len(), 2);
        assert!(s1.is_summary());
        assert!(s2.is_summary(), "emptied source must keep summary identity");
        s2.key_buf_mut().extend_from_slice(b"c");
        s2.commit_summary_row(30);
        s2.debug_assert_invariants();
        s2.clear();
        assert!(s2.is_summary());
        assert!(s2.is_empty());

        // 2) Defense-in-depth: !has_md5 zeroes any stale non-zero etag_md5/etag_parts.
        let mut full = ObjectPage::with_capacity(2, 16);
        full.push_columns_with_md5("k1", 5, 100, [0xAA; 16], 3, false, 0, 0, None, None);
        assert!(!full.has_etag_md5_at(0));
        assert_eq!(full.etag_md5_at(0), &[0u8; 16]);
        assert_eq!(full.etag_parts_at(0), 0);
        let mut etag_buf = [0u8; 43];
        assert_eq!(full.etag_text_at(0, &mut etag_buf), None);
        full.key_buf_mut().extend_from_slice(b"k2");
        full.commit_columns(6, 200, [0xBB; 16], 7, false, 0, 0, None, None);
        assert!(!full.has_etag_md5_at(1));
        assert_eq!(full.etag_md5_at(1), &[0u8; 16]);
        assert_eq!(full.etag_parts_at(1), 0);
        full.debug_assert_invariants();
    }

    #[test]
    #[should_panic(expected = "cannot push full row into summary ObjectPage")]
    fn pushing_full_row_into_summary_page_panics() {
        let mut s = ObjectPage::with_summary_capacity(2, 16);
        let props = ObjectProps::new_open(0, 10, [1; 16]);
        s.push("k", props);
    }

    #[test]
    #[should_panic(expected = "cannot commit summary row into full ObjectPage")]
    fn committing_summary_row_into_full_page_panics() {
        let mut full = ObjectPage::with_capacity(2, 16);
        full.key_buf_mut().extend_from_slice(b"k");
        full.commit_summary_row(10);
    }

    #[test]
    #[should_panic(expected = "cannot append summary ObjectPage to full ObjectPage")]
    fn appending_mismatched_non_empty_pages_panics() {
        let mut full = ObjectPage::with_capacity(2, 16);
        full.push("a", ObjectProps::new_open(0, 10, [1; 16]));
        let mut summary = ObjectPage::with_summary_capacity(2, 16);
        summary.key_buf_mut().extend_from_slice(b"b");
        summary.commit_summary_row(20);
        full.append(&mut summary);
    }
}
