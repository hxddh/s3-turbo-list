//! Deterministic Simulation Testing (DST) suite — 640 seeded chaos runs
//! verifying streaming XML chunking, transient faults (429/500/HTTP-200 `<Error>`),
//! multi-wave `SIGKILL` + `--resume` on both Local and S3 immutable chunk ledgers,
//! 0-byte directory markers, non-ASCII UTF-8 & `'-' < '/' < '0'` boundaries,
//! S3 Express directory-tree traversal, and Parquet v2 Page Index round-trips
//! against a `BTreeMap` golden oracle.

use crate::checkpoint::{
    Checkpoint, CheckpointIdentity, CommittedChunk, ListWalTracker, fold_chunks,
};
use crate::config::OutputConfig;
use crate::core::{
    DiffCounts, LAST_MODIFIED_NULL, ObjectPage, PrefixStats, ResumeRange, key_prefix,
};
use crate::parquet_output::AsyncParquetOutput;
use crate::parquet_thrift::Layout;
use crate::s3::xml::ListV2StreamParser;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use parquet::file::reader::{FileReader, SerializedFileReader};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9E37_79B9_7F4A_7C15))
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn range(&mut self, lo: usize, hi_excl: usize) -> usize {
        if hi_excl <= lo {
            return lo;
        }
        lo + (self.next_u64() as usize) % (hi_excl - lo)
    }

    fn chance(&mut self, num: u64, den: u64) -> bool {
        (self.next_u64() % den) < num
    }
}

#[derive(Clone, Debug)]
struct VirtualObj {
    size: u64,
    last_modified_xml: String,
    expected_lm_ms: i64,
    etag_xml: String,
}

fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            _ => out.push(c),
        }
    }
    out
}

fn url_encode_key(s: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(b as char);
            }
            b' ' => out.push('+'),
            _ => {
                out.push('%');
                out.push(HEX[(b >> 4) as usize] as char);
                out.push(HEX[(b & 0x0f) as usize] as char);
            }
        }
    }
    out
}

fn make_obj(rng: &mut Rng, force_zero_size: bool) -> VirtualObj {
    let size = if force_zero_size {
        0
    } else {
        rng.next_u64() % 1_000_000
    };
    let (lm_xml, expected_lm_ms) = match rng.range(0, 6) {
        0 => ("0001-01-01T00:00:00Z".to_string(), LAST_MODIFIED_NULL),
        1 => ("1969-12-31T23:59:59.000Z".to_string(), -1000),
        2 => ("1970-01-01T00:00:00.000Z".to_string(), 0),
        _ => (
            "2026-12-24T08:15:30.123Z".to_string(),
            crate::time_util::parse_rfc3339_millis("2026-12-24T08:15:30.123Z").unwrap(),
        ),
    };
    let etag_xml = match rng.range(0, 5) {
        0 => "&quot;d41d8cd98f00b204e9800998ecf8427e&quot;".to_string(),
        1 => format!("&quot;{:032x}-4&quot;", rng.next_u64() as u128),
        2 => "&quot;custom-non-md5-etag&quot;".to_string(),
        _ => format!("&quot;{:032x}&quot;", rng.next_u64() as u128),
    };
    VirtualObj {
        size,
        last_modified_xml: lm_xml,
        expected_lm_ms,
        etag_xml,
    }
}

fn build_virtual_bucket(seed: u64, rng: &mut Rng) -> BTreeMap<String, VirtualObj> {
    let mut map = BTreeMap::new();
    let count = rng.range(25, 160);
    let mode = seed % 5;
    for i in 0..count {
        let key = match mode {
            // Flat mixed keys
            0 => format!("obj-{:05}-{}", i * 3 + rng.range(0, 3), rng.range(0, 99)),
            // Skewed prefixes + 0-byte directory markers
            1 => {
                let dir = if rng.chance(7, 10) {
                    "hot/"
                } else {
                    match i % 4 {
                        0 => "a/",
                        1 => "b/sub/",
                        2 => "c/",
                        _ => "d/deep/nest/",
                    }
                };
                if rng.chance(1, 8) {
                    map.entry(dir.to_string())
                        .or_insert_with(|| make_obj(rng, true));
                }
                format!("{dir}f-{i:04}.parquet")
            }
            // Non-ASCII UTF-8 + spaces + XML special characters
            2 => {
                let pfx = match i % 4 {
                    0 => "数据/2026-12/",
                    1 => "日本語/ログ/",
                    2 => "emoji-🚀/dir/",
                    _ => "space dir/a&b/",
                };
                format!("{pfx}k-{i:04}-项.bin")
            }
            // Structural '-' < '/' < '0' boundary stress
            3 => match i % 3 {
                0 => format!("dt=2026-01-{:02}-tail-{i:03}", (i % 4) + 1),
                1 => format!("dt=2026-01-{:02}/part-{i:03}", (i % 4) + 1),
                _ => format!("dt=2026-01-{:02}0-extra-{i:03}", (i % 4) + 1),
            },
            // Sparse single-file directories + directory markers
            _ => {
                let d = format!("s{:03}/", i);
                if rng.chance(1, 4) {
                    map.entry(d.clone()).or_insert_with(|| make_obj(rng, true));
                }
                format!("{d}leaf.dat")
            }
        };
        map.insert(key, make_obj(rng, false));
    }
    map
}

fn render_list_v2_xml(
    bucket: &BTreeMap<String, VirtualObj>,
    prefix: &str,
    delimiter: &str,
    start_after: Option<&str>,
    token: Option<&str>,
    max_keys: usize,
    url_encode: bool,
) -> Vec<u8> {
    let after = token.or(start_after).unwrap_or("");
    let mut contents: Vec<(&str, &VirtualObj)> = Vec::new();
    let mut cps: Vec<String> = Vec::new();
    let mut last_entry = String::new();
    let mut truncated = false;

    let mut skip_prefix_until: Option<String> = None;
    for (k, obj) in bucket.iter() {
        if !prefix.is_empty() && !k.starts_with(prefix) {
            continue;
        }
        if !after.is_empty() && k.as_str() <= after {
            continue;
        }
        if let Some(ref cp_skip) = skip_prefix_until {
            if k.starts_with(cp_skip.as_str()) {
                continue;
            }
            skip_prefix_until = None;
        }
        if !delimiter.is_empty() {
            let tail = &k[prefix.len()..];
            if let Some(pos) = tail.find(delimiter) {
                let cp = k[..prefix.len() + pos + delimiter.len()].to_string();
                if cp != prefix {
                    // Simulate S3 returning a CommonPrefix for any key strictly under `cp`,
                    // and occasionally also returning a 0-byte `cp` marker object itself
                    // (matching real S3 / Express edge cases).
                    if k.as_str() == cp.as_str() {
                        if contents.len() + cps.len() >= max_keys {
                            truncated = true;
                            break;
                        }
                        contents.push((k.as_str(), obj));
                        last_entry = k.clone();
                        continue;
                    }
                    if contents.len() + cps.len() >= max_keys {
                        truncated = true;
                        break;
                    }
                    if cps.last().map(String::as_str) != Some(cp.as_str()) {
                        cps.push(cp.clone());
                        last_entry = cp.clone();
                    }
                    skip_prefix_until = Some(cp);
                    continue;
                }
            }
        }
        if contents.len() + cps.len() >= max_keys {
            truncated = true;
            break;
        }
        contents.push((k.as_str(), obj));
        last_entry = k.clone();
    }

    let mut xml = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>dst-bucket</Name>"#,
    );
    if url_encode {
        xml.push_str("<EncodingType>url</EncodingType>");
    }
    xml.push_str(&format!(
        "<Prefix>{}</Prefix><KeyCount>{}</KeyCount><MaxKeys>{}</MaxKeys><IsTruncated>{}</IsTruncated>",
        xml_escape(prefix),
        contents.len() + cps.len(),
        max_keys,
        if truncated { "true" } else { "false" }
    ));
    if truncated {
        xml.push_str(&format!(
            "<NextContinuationToken>{}</NextContinuationToken>",
            xml_escape(&last_entry)
        ));
    }
    for (k, o) in &contents {
        let encoded_k = if url_encode {
            xml_escape(&url_encode_key(k))
        } else {
            xml_escape(k)
        };
        xml.push_str(&format!(
            "<Contents><Key>{}</Key><LastModified>{}</LastModified><ETag>{}</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
            encoded_k, o.last_modified_xml, o.etag_xml, o.size
        ));
    }
    for cp in &cps {
        let encoded_cp = if url_encode {
            xml_escape(&url_encode_key(cp))
        } else {
            xml_escape(cp)
        };
        xml.push_str(&format!(
            "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
            encoded_cp
        ));
    }
    xml.push_str("</ListBucketResult>");
    xml.into_bytes()
}

fn parse_chunked_xml(bytes: &[u8], rng: &mut Rng) -> Result<crate::s3::xml::ListV2Page, String> {
    let mut parser = ListV2StreamParser::new(false, Some(1000));
    let mut pos = 0usize;
    while pos < bytes.len() {
        let step = rng.range(1, 19).min(bytes.len() - pos);
        parser.feed(&bytes[pos..pos + step])?;
        pos += step;
    }
    parser.finish()
}

fn dst_identity(seed: u64) -> CheckpointIdentity {
    CheckpointIdentity {
        bucket: format!("dst-bucket-{seed}"),
        prefix: String::new(),
        endpoint_url: Some("http://127.0.0.1:9000".to_string()),
        delimiter: String::new(),
        max_keys: None,
        versions: false,
        target: None,
        compare: None,
    }
}

/// Virtual chunk store supporting BOTH local (with torn tail garbage injection)
/// and S3 immutable snapshot ledger semantics.
struct VirtualChunkStore {
    s3_mode: bool,
    run_tag: String,
    identity: CheckpointIdentity,
    raw_ledger: Vec<u8>,
    parts: BTreeMap<String, Vec<(String, u64, i64)>>,
    next_chunk_id: u64,
    next_part_idx: usize,
    seq: u64,
}

impl VirtualChunkStore {
    fn new(seed: u64, s3_mode: bool) -> Self {
        Self {
            s3_mode,
            run_tag: format!("{seed:08x}"),
            identity: dst_identity(seed),
            raw_ledger: Vec::new(),
            parts: BTreeMap::new(),
            next_chunk_id: 1,
            next_part_idx: 0,
            seq: 1,
        }
    }

    fn commit_part(
        &mut self,
        rows: Vec<(String, u64, i64)>,
        remaining: Vec<ResumeRange>,
        rng: &mut Rng,
        prior_chunks: &mut Vec<CommittedChunk>,
    ) {
        if rows.is_empty() {
            return;
        }
        let part_idx = self.next_part_idx;
        self.next_part_idx += 1;
        let part_name = crate::checkpoint::part_file_name(&self.run_tag, part_idx);
        let mut ps = PrefixStats::default();
        let mut data_bytes = 0u64;
        let mut min_k: Option<String> = None;
        let mut max_k: Option<String> = None;
        for (k, sz, _) in &rows {
            data_bytes = data_bytes.saturating_add(*sz);
            ps.add_run(key_prefix(k), 1, *sz);
            if min_k.as_deref().is_none_or(|m| k.as_str() < m) {
                min_k = Some(k.clone());
            }
            if max_k.as_deref().is_none_or(|m| k.as_str() > m) {
                max_k = Some(k.clone());
            }
        }
        let cid = self.next_chunk_id;
        self.next_chunk_id += 1;
        let chunk = CommittedChunk {
            chunk_id: cid,
            part_index: part_idx,
            part_name: part_name.clone(),
            rows: rows.len(),
            file_bytes: (rows.len() as u64) * 48,
            objects: rows.len(),
            folders: 0,
            data_bytes,
            min_key: min_k,
            max_key: max_k,
            diff: DiffCounts::default(),
            prefix_sketch: ps.snapshot(),
            crc32: 0,
        }
        .seal();
        self.parts.insert(part_name, rows);
        prior_chunks.push(chunk);

        let cp = Checkpoint::new(
            self.run_tag.clone(),
            self.identity.clone(),
            prior_chunks.clone(),
            remaining,
        )
        .with_seq(self.seq);
        self.seq += 1;
        let mut bytes = cp.serialize_bytes().expect("serialize checkpoint");
        // On simulated local SIGKILL, randomly append torn/partial trailing bytes
        // to prove CRC32 frame truncation recovery drops uncommitted tails cleanly.
        if !self.s3_mode && rng.chance(1, 2) {
            let garbage_len = rng.range(1, 23);
            for _ in 0..garbage_len {
                bytes.push(rng.next_u64() as u8);
            }
        }
        self.raw_ledger = bytes;
    }

    fn reload_after_sigkill(&self) -> Checkpoint {
        let cp = Checkpoint::parse_bytes(&self.raw_ledger, &self.identity)
            .expect("checkpoint must parse cleanly after SIGKILL");
        for name in cp.committed_part_names() {
            assert!(
                self.parts.contains_key(&name),
                "reloaded ledger references missing part {name}"
            );
        }
        cp
    }
}

#[tokio::test]
async fn dst_512_seeds_chunked_xml_faults_sigkill_resume_local_and_s3_vs_btreemap() {
    for seed in 0u64..512 {
        let mut rng = Rng::new(seed);
        let bucket = build_virtual_bucket(seed, &mut rng);
        let keys: Vec<String> = bucket.keys().cloned().collect();
        let s3_mode = seed % 2 == 1;
        let mut store = VirtualChunkStore::new(seed, s3_mode);

        // Split the keyspace into 1..=5 disjoint ranges (simulating startup hints).
        let n_ranges = rng.range(1, 6).min(keys.len().max(1));
        let mut initial_ranges: Vec<ResumeRange> = Vec::new();
        let mut cuts: Vec<String> = Vec::new();
        for r in 1..n_ranges {
            let idx = (keys.len() * r) / n_ranges;
            if idx < keys.len() && cuts.last().map(String::as_str) != Some(keys[idx].as_str()) {
                cuts.push(keys[idx].clone());
            }
        }
        let mut prev_start = String::new();
        for c in &cuts {
            initial_ranges.push(ResumeRange {
                start_after: prev_start,
                end: Some(c.clone()),
                prefix: None,
                end_exclusive: false,
            });
            prev_start = c.clone();
        }
        initial_ranges.push(ResumeRange {
            start_after: prev_start,
            end: None,
            prefix: None,
            end_exclusive: false,
        });

        let mut active_ranges = initial_ranges;
        let mut committed_chunks: Vec<CommittedChunk> = Vec::new();
        let mut parquet_pages: Vec<ObjectPage> = Vec::new();
        let verify_parquet = seed % 32 == 0;

        // Multi-wave crash/resume loop (up to 4 simulated SIGKILL cycles per seed).
        for wave in 0..8 {
            if active_ranges.is_empty() {
                break;
            }
            let mut tracker = ListWalTracker::default();
            let hint_pairs: Vec<(usize, ResumeRange)> = active_ranges
                .iter()
                .enumerate()
                .map(|(i, r)| (i, r.clone()))
                .collect();
            tracker.init_hints(hint_pairs);

            let max_pages_before_kill = if wave < 3 && rng.chance(3, 4) {
                rng.range(1, 5)
            } else {
                usize::MAX
            };
            let mut pages_this_wave = 0usize;
            let mut killed = false;

            for (seg_idx, range) in active_ranges.iter().enumerate() {
                tracker.start_segment(seg_idx, true, range.clone());
                let mut token: Option<String> = None;
                let mut seg_cursor = range.start_after.clone();
                let mut pending_rows: Vec<(String, u64, i64)> = Vec::new();

                loop {
                    // Inject random transient 429/500/HTTP-200 <Error> faults and retry cleanly.
                    if rng.chance(1, 6) {
                        let err_xml = b"<?xml version=\"1.0\"?><Error><Code>SlowDown</Code><Message>retry</Message></Error>";
                        let parsed = parse_chunked_xml(err_xml, &mut rng)
                            .expect("embedded error XML parses");
                        assert!(
                            parsed.embedded_error.is_some(),
                            "seed {seed}: HTTP-200 <Error> must be detected"
                        );
                        continue;
                    }

                    let max_keys = rng.range(3, 25);
                    let url_encode = rng.chance(1, 2);
                    let start_after = if token.is_none() && !seg_cursor.is_empty() {
                        Some(seg_cursor.as_str())
                    } else {
                        None
                    };
                    let xml = render_list_v2_xml(
                        &bucket,
                        "",
                        "",
                        start_after,
                        token.as_deref(),
                        max_keys,
                        url_encode,
                    );
                    let page = parse_chunked_xml(&xml, &mut rng)
                        .unwrap_or_else(|e| panic!("seed {seed}: chunked XML failed: {e}"));
                    assert!(page.embedded_error.is_none());

                    let mut hit_end = false;
                    let mut page_last_key: Option<String> = None;
                    let mut filtered_page =
                        verify_parquet.then(|| ObjectPage::with_capacity(page.objects.len(), 256));
                    for i in 0..page.objects.len() {
                        let k = page.objects.key(i);
                        if let Some(ref end) = range.end {
                            if k > end.as_str() {
                                hit_end = true;
                                break;
                            }
                        }
                        pending_rows.push((
                            k.to_string(),
                            page.objects.size(i),
                            page.objects.last_modified_millis(i),
                        ));
                        page_last_key = Some(k.to_string());
                        if let Some(ref mut fp) = filtered_page {
                            fp.copy_row_from(&page.objects, i);
                        }
                    }
                    if let Some(fp) = filtered_page
                        && !fp.is_empty()
                    {
                        parquet_pages.push(fp);
                    }

                    if let Some(last) = page_last_key {
                        seg_cursor = last;
                    }
                    pages_this_wave += 1;

                    let done_seg = hit_end || !page.is_truncated;
                    if done_seg {
                        tracker.finish_segment(seg_idx, Some(seg_cursor.clone()));
                    }

                    // Flush durable chunk commit on segment completion or randomly mid-segment.
                    let should_commit = done_seg || rng.chance(1, 2);
                    if should_commit && !pending_rows.is_empty() {
                        let mut cursors = HashMap::new();
                        cursors.insert(seg_idx as u32, seg_cursor.clone());
                        let remaining = tracker
                            .advance_durable_and_remaining_with_pages(&cursors, &HashMap::new());
                        let commit_rows = std::mem::take(&mut pending_rows);
                        store.commit_part(commit_rows, remaining, &mut rng, &mut committed_chunks);
                    }

                    if pages_this_wave >= max_pages_before_kill && !done_seg {
                        // Simulate sudden SIGKILL: drop any uncommitted `pending_rows`!
                        pending_rows.clear();
                        killed = true;
                        break;
                    }

                    if done_seg {
                        break;
                    }
                    token = page.next_continuation_token;
                    assert!(token.is_some(), "seed {seed}: truncated without token");
                }
                if killed {
                    break;
                }
            }

            if killed && !store.raw_ledger.is_empty() {
                let reloaded = store.reload_after_sigkill();
                committed_chunks = reloaded.chunks;
                active_ranges = reloaded.remaining;
            } else if killed {
                // Crashed before committing any chunk -> full restart from initial ranges.
                continue;
            } else {
                let remaining = tracker
                    .advance_durable_and_remaining_with_pages(&HashMap::new(), &HashMap::new());
                active_ranges = remaining;
            }
        }

        assert!(
            active_ranges.is_empty(),
            "seed {seed}: remaining ranges did not drain: {active_ranges:?}"
        );

        // Verify 100% key, size, and last_modified equivalence vs BTreeMap golden truth.
        let mut observed: BTreeMap<String, (u64, i64)> = BTreeMap::new();
        for rows in store.parts.values() {
            for (k, sz, lm) in rows {
                let prev = observed.insert(k.clone(), (*sz, *lm));
                assert!(prev.is_none(), "seed {seed}: duplicate key emitted: {k}");
            }
        }
        assert_eq!(
            observed.len(),
            bucket.len(),
            "seed {seed}: object count mismatch"
        );
        for (k, exp) in &bucket {
            let got = observed
                .get(k)
                .unwrap_or_else(|| panic!("seed {seed}: missing key {k}"));
            assert_eq!(got.0, exp.size, "seed {seed}: size mismatch for {k}");
            assert_eq!(
                got.1, exp.expected_lm_ms,
                "seed {seed}: last_modified mismatch for {k}"
            );
        }

        // Verify pure-fold ledger totals, per-part min/max keys & top_prefixes match golden BTreeMap.
        let folded = fold_chunks(&committed_chunks);
        let expected_bytes: u64 = bucket.values().map(|v| v.size).sum();
        assert_eq!(folded.objects, bucket.len(), "seed {seed}: folded objects");
        assert_eq!(
            folded.data_bytes, expected_bytes,
            "seed {seed}: folded bytes"
        );
        let folded_min = folded
            .files
            .iter()
            .filter_map(|f| f.min_key.as_deref())
            .min();
        let folded_max = folded
            .files
            .iter()
            .filter_map(|f| f.max_key.as_deref())
            .max();
        assert_eq!(
            folded_min,
            bucket.keys().next().map(String::as_str),
            "seed {seed}: folded min_key"
        );
        assert_eq!(
            folded_max,
            bucket.keys().next_back().map(String::as_str),
            "seed {seed}: folded max_key"
        );
        let mut gold_ps = PrefixStats::default();
        for (k, o) in &bucket {
            gold_ps.add_run(key_prefix(k), 1, o.size);
        }
        let folded_top: Vec<(&str, usize, u64)> = folded
            .top_prefixes
            .iter()
            .map(|p| (p.prefix.as_str(), p.objects, p.bytes))
            .collect();
        let gold_top_vec = gold_ps.top_prefixes(10);
        let gold_top: Vec<(&str, usize, u64)> = gold_top_vec
            .iter()
            .map(|p| (p.prefix.as_str(), p.objects, p.bytes))
            .collect();
        assert_eq!(
            folded_top, gold_top,
            "seed {seed}: folded top_prefixes mismatch"
        );

        // Periodically verify full Parquet v2 Page Index round-trip via Arrow reader.
        if verify_parquet && !parquet_pages.is_empty() {
            let defaults = OutputConfig::default();
            let mut out_bytes = Vec::new();
            let mut writer = AsyncParquetOutput::with_settings(
                &mut out_bytes,
                Layout::List,
                defaults.row_group_size,
                &defaults.compression,
                defaults.compression_level,
            );
            for p in parquet_pages {
                writer.write_list_page(p).await.expect("write parquet page");
            }
            writer.close().await.expect("close parquet");

            let raw = bytes::Bytes::from(out_bytes);
            let meta = ParquetMetaDataReader::new()
                .with_page_index_policy(PageIndexPolicy::Required)
                .parse_and_finish(&raw)
                .expect("ParquetMetaDataReader with PageIndexPolicy::Required");
            assert!(
                meta.page_index().is_some()
                    && meta.row_group(0).column(0).offset_index_offset().is_some(),
                "seed {seed}: Page Index must be present"
            );
            let reader = SerializedFileReader::new(raw).expect("open parquet");
            let read_rows = reader.get_row_iter(None).expect("row iter").count();
            assert!(read_rows >= bucket.len(), "seed {seed}: parquet rows");
        }
    }
}

#[test]
fn dst_128_seeds_express_directory_tree_markers_sigkill_resume_vs_btreemap() {
    for seed in 0u64..128 {
        let mut rng = Rng::new(seed ^ 0xA5A5_5A5A_1234_5678);
        let mut bucket = BTreeMap::new();
        let n_dirs = rng.range(4, 24);
        for d in 0..n_dirs {
            let base = match d % 4 {
                0 => format!("dir-{d:02}/"),
                1 => format!("nested/{d:02}/sub/"),
                2 => format!("数据-{d:02}/子目录/"),
                _ => format!("dt=2026-01-{:02}/", (d % 9) + 1),
            };
            // Always test 0-byte directory placeholder markers at random prefixes.
            if rng.chance(1, 2) {
                bucket.insert(base.clone(), make_obj(&mut rng, true));
            }
            let files = rng.range(1, 8);
            for f in 0..files {
                bucket.insert(format!("{base}file-{f:03}.bin"), make_obj(&mut rng, false));
            }
        }
        // Root-level files alongside subdirectories.
        for r in 0..rng.range(0, 5) {
            bucket.insert(format!("root-{r}.txt"), make_obj(&mut rng, false));
        }

        let mut pending_prefixes: VecDeque<String> = VecDeque::from([String::new()]);
        let mut global_seen_dirs: BTreeSet<String> = BTreeSet::from([String::new()]);
        let mut store = VirtualChunkStore::new(seed + 10_000, seed % 2 == 1);
        let mut committed_chunks: Vec<CommittedChunk> = Vec::new();

        // Simulate multi-wave Express directory-tree traversal with SIGKILL & resume.
        for wave in 0..6 {
            if pending_prefixes.is_empty() {
                break;
            }
            let kill_after = if wave < 2 {
                rng.range(1, 5)
            } else {
                usize::MAX
            };
            let mut dirs_done = 0usize;

            while let Some(dir_pfx) = pending_prefixes.pop_front() {
                let mut token: Option<String> = None;
                let mut dir_rows: Vec<(String, u64, i64)> = Vec::new();
                let mut subdirs: Vec<String> = Vec::new();
                let mut local_seen = std::collections::HashSet::new();
                loop {
                    let max_keys = rng.range(2, 11);
                    let xml = render_list_v2_xml(
                        &bucket,
                        &dir_pfx,
                        "/",
                        None,
                        token.as_deref(),
                        max_keys,
                        rng.chance(1, 2),
                    );
                    let page = parse_chunked_xml(&xml, &mut rng).expect("express XML");
                    let filtered = crate::tasks_s3::chain::filter_express_dir_page(
                        page.objects,
                        page.common_prefixes,
                        &dir_pfx,
                        &mut subdirs,
                        &mut local_seen,
                    )
                    .expect("filter_express_dir_page");
                    for i in 0..filtered.len() {
                        dir_rows.push((
                            filtered.key(i).to_string(),
                            filtered.size(i),
                            filtered.last_modified_millis(i),
                        ));
                    }
                    if !page.is_truncated {
                        break;
                    }
                    token = page.next_continuation_token;
                }
                for c in subdirs {
                    if global_seen_dirs.insert(c.clone()) {
                        pending_prefixes.push_back(c);
                    }
                }
                let rem: Vec<ResumeRange> = pending_prefixes
                    .iter()
                    .map(|p| ResumeRange {
                        start_after: String::new(),
                        end: None,
                        prefix: Some(p.clone()),
                        end_exclusive: false,
                    })
                    .collect();
                if !dir_rows.is_empty() {
                    store.commit_part(dir_rows, rem, &mut rng, &mut committed_chunks);
                }
                dirs_done += 1;
                if dirs_done >= kill_after && !pending_prefixes.is_empty() {
                    // Simulate SIGKILL: wipe in-memory `global_seen_dirs` and reload
                    // remaining directory queue from the durable `_checkpoint` ledger!
                    if !store.raw_ledger.is_empty() {
                        let cp = store.reload_after_sigkill();
                        committed_chunks = cp.chunks;
                        pending_prefixes = cp
                            .remaining
                            .into_iter()
                            .map(|r| r.prefix.unwrap_or_default())
                            .collect();
                        global_seen_dirs = pending_prefixes.iter().cloned().collect();
                    } else {
                        // Crashed before any durable commit -> full restart from root.
                        pending_prefixes = VecDeque::from([String::new()]);
                        global_seen_dirs = BTreeSet::from([String::new()]);
                    }
                    break;
                }
            }
        }

        assert!(
            pending_prefixes.is_empty(),
            "express seed {seed}: leftover dirs: {pending_prefixes:?}"
        );
        let mut observed: BTreeMap<String, u64> = BTreeMap::new();
        for rows in store.parts.values() {
            for (k, sz, _) in rows {
                let prev = observed.insert(k.clone(), *sz);
                assert!(prev.is_none(), "express seed {seed}: duplicate key {k}");
            }
        }
        assert_eq!(
            observed.len(),
            bucket.len(),
            "express seed {seed}: object count mismatch"
        );
        for (k, exp) in &bucket {
            assert_eq!(
                observed.get(k).copied(),
                Some(exp.size),
                "express seed {seed}: mismatch for key {k}"
            );
        }
        let folded = fold_chunks(&committed_chunks);
        assert_eq!(folded.objects, bucket.len());
        assert_eq!(
            folded.data_bytes,
            bucket.values().map(|v| v.size).sum::<u64>()
        );
    }
}

/// Pillar 4: Full-pipeline real-reactor deterministic simulation testing (DST).
///
/// Drives the real `startup_boundaries`, `startup::diff_boundaries_pair`,
/// `flat_list_main_task`, `diff_ranges_task`,
/// `data_map_task_list_streaming_with_wal`,
/// `data_map_task_diff_streaming_with_wal`, `WalCommitter`, `S3Output`, and
/// `S3Client` against an in-process HTTP/1.1 keep-alive chaos S3 server on
/// `127.0.0.1:0` across 64 deterministic seeds on a 2-worker Tokio runtime.
mod full_pipeline_chaos_dst {
    use super::*;
    use crate::checkpoint::{
        CHECKPOINT_FILE, MANIFEST_FILE, WalCommitter, part_file_name, tmp_part_path,
    };
    use crate::config::EngineConfig;
    use crate::core::{
        CompareMode, DataMapContext, GlobalState, HeadProgress, KeySpaceHints,
        S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE, S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE,
        S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE,
    };
    use crate::data_map::{
        DiffOptions, DiffProgress, DiffRanges, DiffStreamOutput, DiffTally, RangeOrder,
        data_map_task_diff_streaming_with_wal, data_map_task_list_streaming_with_wal,
    };
    use crate::s3_output::{PartSink, PutResultError, S3Output};
    use crate::startup::{
        DiffDiscoverySide, DiffDiscoverySpec, StartupListSpec, diff_boundaries_pair,
        startup_boundaries,
    };
    use crate::tasks_s3::{
        DiffRight, DiffSideBounds, KeyMap, LateBoundaries, S3TaskContext, TaskContextParams,
        build_s3_client, diff_ranges_task, flat_list_main_task,
    };
    use crate::window;
    use parquet::record::Field;
    use std::path::Path;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use std::sync::atomic::AtomicU8;

    #[derive(Clone, Debug)]
    struct ChaosObj {
        size: u64,
        last_modified_xml: String,
        expected_lm_ms: i64,
        etag_xml: String,
        etag_raw: String,
        storage_class: String,
        body: Vec<u8>,
        user_meta: BTreeMap<String, String>,
        checksum_sha256: Option<String>,
    }

    struct MultipartUpload {
        bucket: String,
        key: String,
        parts: BTreeMap<u32, Vec<u8>>,
        part_etags: BTreeMap<u32, String>,
        user_meta: BTreeMap<String, String>,
    }

    struct ChaosFaults {
        server_max_keys: usize,
        url_encode_mod: u64,
        transient_503_mod: u64,
        not_implemented_501: bool,
        inject_ambiguous_checkpoint_once: AtomicBool,
        inject_ambiguous_mp_complete_once: AtomicBool,
        /// 0 = normal, 1 = HTTP 500 without persisting, 2 = HTTP 200 embedded `<Error>` without persisting.
        fail_mp_complete_without_persisting_mode: AtomicU8,
        head_503_mod: u64,
        head_404_keys: BTreeSet<String>,
        jitter_mod: u64,
    }

    struct ChaosS3State {
        buckets: Mutex<BTreeMap<String, BTreeMap<String, ChaosObj>>>,
        uploads: Mutex<BTreeMap<String, MultipartUpload>>,
        next_id: AtomicU64,
        wire_list_src: AtomicU64,
        wire_list_dst: AtomicU64,
        wire_head_src: AtomicU64,
        wire_head_dst: AtomicU64,
        head_in_flight: AtomicU64,
        head_peak: AtomicU64,
        abort_uploads: AtomicU64,
        req_seq: AtomicU64,
        faults: ChaosFaults,
    }

    impl ChaosS3State {
        fn new(
            src: BTreeMap<String, ChaosObj>,
            dst: BTreeMap<String, ChaosObj>,
            faults: ChaosFaults,
        ) -> Arc<Self> {
            let mut buckets = BTreeMap::new();
            buckets.insert("src".to_string(), src);
            buckets.insert("dst".to_string(), dst);
            buckets.insert("out".to_string(), BTreeMap::new());
            Arc::new(Self {
                buckets: Mutex::new(buckets),
                uploads: Mutex::new(BTreeMap::new()),
                next_id: AtomicU64::new(1),
                wire_list_src: AtomicU64::new(0),
                wire_list_dst: AtomicU64::new(0),
                wire_head_src: AtomicU64::new(0),
                wire_head_dst: AtomicU64::new(0),
                head_in_flight: AtomicU64::new(0),
                head_peak: AtomicU64::new(0),
                abort_uploads: AtomicU64::new(0),
                req_seq: AtomicU64::new(0),
                faults,
            })
        }
    }

    struct ChaosS3Server {
        endpoint: String,
        state: Arc<ChaosS3State>,
        shutdown: Arc<AtomicBool>,
        conns: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
        handle: tokio::task::JoinHandle<()>,
    }

    impl ChaosS3Server {
        async fn start(state: Arc<ChaosS3State>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind chaos S3 loopback");
            let addr = listener.local_addr().unwrap();
            let shutdown = Arc::new(AtomicBool::new(false));
            let conns: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>> =
                Arc::new(Mutex::new(Vec::new()));
            let sd = Arc::clone(&shutdown);
            let st = Arc::clone(&state);
            let cs = Arc::clone(&conns);
            let handle = tokio::spawn(async move {
                loop {
                    let accepted = tokio::select! {
                        res = listener.accept() => res,
                        _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {
                            if sd.load(Ordering::Relaxed) {
                                break;
                            }
                            continue;
                        }
                    };
                    let Ok((stream, _)) = accepted else {
                        break;
                    };
                    if sd.load(Ordering::Relaxed) {
                        break;
                    }
                    let _ = stream.set_nodelay(true);
                    let st_conn = Arc::clone(&st);
                    let h = tokio::spawn(async move {
                        handle_connection(stream, st_conn).await;
                    });
                    cs.lock().unwrap().push(h);
                }
            });
            Self {
                endpoint: format!("http://{addr}"),
                state,
                shutdown,
                conns,
                handle,
            }
        }

        fn stop(self) {
            self.shutdown.store(true, Ordering::Relaxed);
            self.handle.abort();
            for h in self.conns.lock().unwrap().drain(..) {
                h.abort();
            }
        }
    }

    fn percent_decode(input: &str, plus_as_space: bool) -> String {
        let bytes = input.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            if plus_as_space && bytes[i] == b'+' {
                out.push(b' ');
                i += 1;
            } else if bytes[i] == b'%' && i + 2 < bytes.len() {
                let hi = (bytes[i + 1] as char).to_digit(16);
                let lo = (bytes[i + 2] as char).to_digit(16);
                if let (Some(h), Some(l)) = (hi, lo) {
                    out.push(((h << 4) | l) as u8);
                    i += 3;
                    continue;
                }
                out.push(bytes[i]);
                i += 1;
            } else {
                out.push(bytes[i]);
                i += 1;
            }
        }
        String::from_utf8_lossy(&out).into_owned()
    }

    fn parse_query(q: &str) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        if q.is_empty() {
            return out;
        }
        for pair in q.split('&') {
            if pair.is_empty() {
                continue;
            }
            let (k, v) = match pair.split_once('=') {
                Some((k, v)) => (percent_decode(k, true), percent_decode(v, true)),
                None => (percent_decode(pair, true), String::new()),
            };
            out.insert(k, v);
        }
        out
    }

    async fn read_http_request(
        stream: &mut tokio::net::TcpStream,
        buf: &mut Vec<u8>,
    ) -> Option<(String, String, BTreeMap<String, String>, Vec<u8>)> {
        let header_end = loop {
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos;
            }
            let mut tmp = [0u8; 4096];
            let n = stream.read(&mut tmp).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&tmp[..n]);
        };
        let header_bytes = buf[..header_end].to_vec();
        buf.drain(..header_end + 4);

        let header_str = String::from_utf8_lossy(&header_bytes);
        let mut lines = header_str.split("\r\n");
        let req_line = lines.next()?;
        let mut parts = req_line.split_whitespace();
        let method = parts.next()?.to_string();
        let target = parts.next()?.to_string();

        let mut headers = BTreeMap::new();
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
            }
        }

        let content_len: usize = headers
            .get("content-length")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        while buf.len() < content_len {
            let mut tmp = [0u8; 8192];
            let n = stream.read(&mut tmp).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        let body = buf.drain(..content_len).collect();
        Some((method, target, headers, body))
    }

    async fn write_http_response(
        stream: &mut tokio::net::TcpStream,
        status: u16,
        reason: &str,
        extra_headers: &[(&str, String)],
        body: &[u8],
        omit_body: bool,
    ) -> std::io::Result<()> {
        let mut head = format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: keep-alive\r\n",
            body.len()
        );
        for (k, v) in extra_headers {
            head.push_str(&format!("{k}: {v}\r\n"));
        }
        head.push_str("\r\n");
        stream.write_all(head.as_bytes()).await?;
        if !omit_body && !body.is_empty() {
            stream.write_all(body).await?;
        }
        stream.flush().await
    }

    fn xml_error(code: &str, msg: &str) -> Vec<u8> {
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>{code}</Code><Message>{msg}</Message></Error>"#
        )
        .into_bytes()
    }

    fn render_chaos_list_v2(
        bucket_name: &str,
        objs: &BTreeMap<String, ChaosObj>,
        q: &BTreeMap<String, String>,
        server_max_keys: usize,
        url_encode: bool,
    ) -> Vec<u8> {
        let prefix = q.get("prefix").map(String::as_str).unwrap_or("");
        let delim = q.get("delimiter").map(String::as_str).unwrap_or("");
        let req_max: usize = q
            .get("max-keys")
            .and_then(|v| v.parse().ok())
            .unwrap_or(1000);
        let max_keys = req_max.min(server_max_keys).max(1);
        let token = q.get("continuation-token").map(String::as_str);
        let start_after = q.get("start-after").map(String::as_str);
        let after = token.or(start_after).unwrap_or("");

        let mut entries: Vec<(String, Option<&ChaosObj>)> = Vec::new();
        for (k, o) in objs.iter() {
            if !prefix.is_empty() && !k.starts_with(prefix) {
                continue;
            }
            if !after.is_empty() && k.as_str() <= after {
                continue;
            }
            let rest = &k[prefix.len()..];
            let entry = if !delim.is_empty()
                && let Some(pos) = rest.find(delim)
            {
                let cp = format!("{}{}", prefix, &rest[..pos + delim.len()]);
                if !after.is_empty() && cp.as_str() <= after {
                    continue;
                }
                (cp, None)
            } else {
                (k.clone(), Some(o))
            };
            if entries.last().is_some_and(|(last_k, last_o)| {
                last_k == &entry.0 && last_o.is_none() && entry.1.is_none()
            }) {
                continue;
            }
            entries.push(entry);
            if entries.len() > max_keys {
                break;
            }
        }

        let truncated = entries.len() > max_keys;
        if truncated {
            entries.truncate(max_keys);
        }
        let last_entry = entries.last().map(|(k, _)| k.clone()).unwrap_or_default();

        let mut xml = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>{}</Name>"#,
            xml_escape(bucket_name)
        );
        if url_encode {
            xml.push_str("<EncodingType>url</EncodingType>");
        }
        let enc = |s: &str| {
            if url_encode {
                xml_escape(&url_encode_key(s))
            } else {
                xml_escape(s)
            }
        };
        xml.push_str(&format!(
            "<Prefix>{}</Prefix><KeyCount>{}</KeyCount><MaxKeys>{}</MaxKeys><IsTruncated>{}</IsTruncated>",
            enc(prefix),
            entries.len(),
            max_keys,
            if truncated { "true" } else { "false" }
        ));
        if truncated {
            xml.push_str(&format!(
                "<NextContinuationToken>{}</NextContinuationToken>",
                xml_escape(&last_entry)
            ));
        }
        for (k, o) in &entries {
            if let Some(obj) = o {
                xml.push_str(&format!(
                    "<Contents><Key>{}</Key><LastModified>{}</LastModified><ETag>{}</ETag><Size>{}</Size><StorageClass>{}</StorageClass></Contents>",
                    enc(k),
                    obj.last_modified_xml,
                    obj.etag_xml,
                    obj.size,
                    xml_escape(&obj.storage_class),
                ));
            }
        }
        for (k, o) in &entries {
            if o.is_none() {
                xml.push_str(&format!(
                    "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
                    enc(k)
                ));
            }
        }
        xml.push_str("</ListBucketResult>");
        xml.into_bytes()
    }

    async fn handle_connection(mut stream: tokio::net::TcpStream, state: Arc<ChaosS3State>) {
        let mut buf = Vec::with_capacity(4096);
        while let Some((method, target, headers, body)) =
            read_http_request(&mut stream, &mut buf).await
        {
            let seq = state.req_seq.fetch_add(1, Ordering::Relaxed);
            let (raw_path, raw_query) = match target.split_once('?') {
                Some((p, q)) => (p, q),
                None => (target.as_str(), ""),
            };
            let q = parse_query(raw_query);
            let trimmed = raw_path.trim_start_matches('/');
            let (bucket, key_enc) = match trimmed.split_once('/') {
                Some((b, k)) => (percent_decode(b, false), k),
                None => (percent_decode(trimmed, false), ""),
            };
            let key = percent_decode(key_enc, false);
            if method == "GET" && key.is_empty() {
                if bucket == "src" {
                    state.wire_list_src.fetch_add(1, Ordering::Relaxed);
                } else if bucket == "dst" {
                    state.wire_list_dst.fetch_add(1, Ordering::Relaxed);
                }
            }
            if state.faults.jitter_mod > 0 && seq.is_multiple_of(state.faults.jitter_mod) {
                tokio::time::sleep(std::time::Duration::from_millis((seq % 3) + 1)).await;
            }

            let res = match (method.as_str(), key.is_empty()) {
                ("GET", true) => {
                    if (bucket == "src" || bucket == "dst")
                        && state.faults.transient_503_mod > 0
                        && seq > 0
                        && seq.is_multiple_of(state.faults.transient_503_mod)
                    {
                        let (st, code) = if (seq / state.faults.transient_503_mod).is_multiple_of(2)
                        {
                            (503, "SlowDown")
                        } else {
                            (500, "InternalError")
                        };
                        write_http_response(
                            &mut stream,
                            st,
                            code,
                            &[("Content-Type", "application/xml".to_string())],
                            &xml_error(code, "injected chaos fault"),
                            false,
                        )
                        .await
                    } else {
                        let url_encode = q.get("encoding-type").map(String::as_str) == Some("url")
                            || (state.faults.url_encode_mod > 0
                                && seq.is_multiple_of(state.faults.url_encode_mod));
                        let xml = {
                            let guard = state.buckets.lock().unwrap();
                            let objs = guard.get(&bucket);
                            objs.map(|map| {
                                render_chaos_list_v2(
                                    &bucket,
                                    map,
                                    &q,
                                    state.faults.server_max_keys,
                                    url_encode,
                                )
                            })
                        };
                        match xml {
                            Some(bytes) => {
                                write_http_response(
                                    &mut stream,
                                    200,
                                    "OK",
                                    &[("Content-Type", "application/xml".to_string())],
                                    &bytes,
                                    false,
                                )
                                .await
                            }
                            None => {
                                write_http_response(
                                    &mut stream,
                                    404,
                                    "Not Found",
                                    &[("Content-Type", "application/xml".to_string())],
                                    &xml_error("NoSuchBucket", "bucket not found"),
                                    false,
                                )
                                .await
                            }
                        }
                    }
                }
                ("HEAD", true) => {
                    let exists = state.buckets.lock().unwrap().contains_key(&bucket);
                    if exists {
                        write_http_response(&mut stream, 200, "OK", &[], &[], true).await
                    } else {
                        write_http_response(&mut stream, 404, "Not Found", &[], &[], true).await
                    }
                }
                ("HEAD", false) => {
                    let is_data_side = bucket == "src" || bucket == "dst";
                    if is_data_side {
                        if bucket == "src" {
                            state.wire_head_src.fetch_add(1, Ordering::Relaxed);
                        } else {
                            state.wire_head_dst.fetch_add(1, Ordering::Relaxed);
                        }
                        let cur = state.head_in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                        state.head_peak.fetch_max(cur, Ordering::SeqCst);
                        if state.faults.jitter_mod > 0 {
                            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                        }
                    }
                    let head_res = if is_data_side
                        && state.faults.head_503_mod > 0
                        && seq > 0
                        && seq.is_multiple_of(state.faults.head_503_mod)
                    {
                        write_http_response(&mut stream, 503, "Service Unavailable", &[], &[], true)
                            .await
                    } else if is_data_side && state.faults.head_404_keys.contains(&key) {
                        write_http_response(&mut stream, 404, "Not Found", &[], &[], true).await
                    } else {
                        let meta = state
                            .buckets
                            .lock()
                            .unwrap()
                            .get(&bucket)
                            .and_then(|m| m.get(&key))
                            .map(|o| {
                                let len = if !o.body.is_empty() {
                                    o.body.len() as u64
                                } else {
                                    o.size
                                };
                                (
                                    len,
                                    o.etag_raw.clone(),
                                    o.user_meta.clone(),
                                    o.checksum_sha256.clone(),
                                )
                            });
                        match meta {
                            Some((len, etag, user_meta, cs_sha256)) => {
                                let mut head = format!(
                                    "HTTP/1.1 200 OK\r\nContent-Length: {len}\r\nETag: \"{etag}\"\r\nConnection: keep-alive\r\n"
                                );
                                for (mk, mv) in &user_meta {
                                    head.push_str(&format!("{mk}: {mv}\r\n"));
                                }
                                if let Some(cs) = cs_sha256 {
                                    head.push_str(&format!(
                                        "x-amz-checksum-sha256: {cs}\r\nx-amz-checksum-type: FULL_OBJECT\r\n"
                                    ));
                                }
                                head.push_str("\r\n");
                                stream.write_all(head.as_bytes()).await
                            }
                            None => {
                                write_http_response(&mut stream, 404, "Not Found", &[], &[], true)
                                    .await
                            }
                        }
                    };
                    if is_data_side {
                        state.head_in_flight.fetch_sub(1, Ordering::SeqCst);
                    }
                    head_res
                }
                ("GET", false) => {
                    let found = state
                        .buckets
                        .lock()
                        .unwrap()
                        .get(&bucket)
                        .and_then(|m| m.get(&key))
                        .map(|o| (o.body.clone(), o.etag_raw.clone()));
                    match found {
                        Some((data, etag)) => {
                            write_http_response(
                                &mut stream,
                                200,
                                "OK",
                                &[("ETag", format!("\"{etag}\""))],
                                &data,
                                false,
                            )
                            .await
                        }
                        None => {
                            write_http_response(
                                &mut stream,
                                404,
                                "Not Found",
                                &[("Content-Type", "application/xml".to_string())],
                                &xml_error("NoSuchKey", "key not found"),
                                false,
                            )
                            .await
                        }
                    }
                }
                ("PUT", false) if q.contains_key("partNumber") && q.contains_key("uploadId") => {
                    let uid = q.get("uploadId").cloned().unwrap_or_default();
                    let pnum: u32 = q
                        .get("partNumber")
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(1);
                    let md5 = crate::utils::md5_digest(&body);
                    let part_etag_raw = std::str::from_utf8(&crate::utils::encode_md5_hex_32(&md5))
                        .unwrap()
                        .to_string();
                    let ok = {
                        let mut ups = state.uploads.lock().unwrap();
                        if let Some(up) = ups.get_mut(&uid) {
                            up.parts.insert(pnum, body);
                            up.part_etags.insert(pnum, part_etag_raw.clone());
                            true
                        } else {
                            false
                        }
                    };
                    if ok {
                        let etag = format!("\"{part_etag_raw}\"");
                        write_http_response(&mut stream, 200, "OK", &[("ETag", etag)], &[], false)
                            .await
                    } else {
                        write_http_response(
                            &mut stream,
                            404,
                            "Not Found",
                            &[("Content-Type", "application/xml".to_string())],
                            &xml_error("NoSuchUpload", "upload not found"),
                            false,
                        )
                        .await
                    }
                }
                ("PUT", false) => {
                    let if_none_match = headers.get("if-none-match").cloned();
                    let if_match = headers.get("if-match").cloned();
                    let user_meta: BTreeMap<String, String> = headers
                        .iter()
                        .filter(|(k, _)| k.starts_with("x-amz-meta-"))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    if state.faults.not_implemented_501
                        && (if_none_match.is_some() || if_match.is_some())
                    {
                        write_http_response(
                            &mut stream,
                            501,
                            "Not Implemented",
                            &[("Content-Type", "application/xml".to_string())],
                            &xml_error("NotImplemented", "conditional PUT unsupported"),
                            false,
                        )
                        .await
                    } else {
                        let outcome = {
                            let mut guard = state.buckets.lock().unwrap();
                            let map = guard.entry(bucket.clone()).or_default();
                            let existing_etag =
                                map.get(&key).map(|o| format!("\"{}\"", o.etag_raw));
                            let conflict = match (if_none_match.as_deref(), if_match.as_deref()) {
                                (Some("*"), _) => existing_etag.is_some(),
                                (_, Some(want)) => {
                                    existing_etag.as_deref().map(|e| e.trim_matches('"'))
                                        != Some(want.trim_matches('"'))
                                }
                                _ => false,
                            };
                            if conflict {
                                Err(())
                            } else {
                                let md5 = crate::utils::md5_digest(&body);
                                let etag_raw =
                                    std::str::from_utf8(&crate::utils::encode_md5_hex_32(&md5))
                                        .unwrap()
                                        .to_string();
                                map.insert(
                                    key.clone(),
                                    ChaosObj {
                                        size: body.len() as u64,
                                        last_modified_xml: "2026-12-25T12:00:00.000Z".to_string(),
                                        expected_lm_ms: 0,
                                        etag_xml: format!("&quot;{etag_raw}&quot;"),
                                        etag_raw: etag_raw.clone(),
                                        storage_class: "STANDARD".to_string(),
                                        body,
                                        user_meta,
                                        checksum_sha256: None,
                                    },
                                );
                                Ok(etag_raw)
                            }
                        };
                        match outcome {
                            Err(()) => {
                                write_http_response(
                                    &mut stream,
                                    412,
                                    "Precondition Failed",
                                    &[("Content-Type", "application/xml".to_string())],
                                    &xml_error("PreconditionFailed", "CAS mismatch"),
                                    false,
                                )
                                .await
                            }
                            Ok(etag_raw) => {
                                // Inject ambiguous 500 AFTER persisting `_checkpoint` once:
                                // retry will hit self-412 and must self-heal via GET!
                                if key.ends_with(CHECKPOINT_FILE)
                                    && state
                                        .faults
                                        .inject_ambiguous_checkpoint_once
                                        .swap(false, Ordering::AcqRel)
                                {
                                    write_http_response(
                                        &mut stream,
                                        500,
                                        "Internal Server Error",
                                        &[("Content-Type", "application/xml".to_string())],
                                        &xml_error("InternalError", "ambiguous post-persist 500"),
                                        false,
                                    )
                                    .await
                                } else {
                                    write_http_response(
                                        &mut stream,
                                        200,
                                        "OK",
                                        &[("ETag", format!("\"{etag_raw}\""))],
                                        &[],
                                        false,
                                    )
                                    .await
                                }
                            }
                        }
                    }
                }
                ("POST", false) if q.contains_key("uploads") => {
                    let id = state.next_id.fetch_add(1, Ordering::Relaxed);
                    let uid = format!("up-{id}");
                    let user_meta: BTreeMap<String, String> = headers
                        .iter()
                        .filter(|(k, _)| k.starts_with("x-amz-meta-"))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    state.uploads.lock().unwrap().insert(
                        uid.clone(),
                        MultipartUpload {
                            bucket: bucket.clone(),
                            key: key.clone(),
                            parts: BTreeMap::new(),
                            part_etags: BTreeMap::new(),
                            user_meta,
                        },
                    );
                    let xml = format!(
                        r#"<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>{}</Bucket><Key>{}</Key><UploadId>{uid}</UploadId></InitiateMultipartUploadResult>"#,
                        xml_escape(&bucket),
                        xml_escape(&key)
                    );
                    write_http_response(
                        &mut stream,
                        200,
                        "OK",
                        &[("Content-Type", "application/xml".to_string())],
                        xml.as_bytes(),
                        false,
                    )
                    .await
                }
                ("POST", false) if q.contains_key("uploadId") => {
                    let uid = q.get("uploadId").cloned().unwrap_or_default();
                    let fail_mode = state
                        .faults
                        .fail_mp_complete_without_persisting_mode
                        .load(Ordering::Acquire);
                    if fail_mode != 0 {
                        // Fail CompleteMultipartUpload WITHOUT persisting the object or
                        // removing the upload, so HEAD sees any pre-existing stale object
                        // and client must fail-closed + AbortMultipartUpload.
                        if fail_mode == 2 {
                            write_http_response(
                                &mut stream,
                                200,
                                "OK",
                                &[("Content-Type", "application/xml".to_string())],
                                &xml_error(
                                    "InternalError",
                                    "200 OK embedded CompleteMultipart error",
                                ),
                                false,
                            )
                            .await
                        } else {
                            write_http_response(
                                &mut stream,
                                500,
                                "Internal Server Error",
                                &[("Content-Type", "application/xml".to_string())],
                                &xml_error(
                                    "InternalError",
                                    "CompleteMultipart failed without persist",
                                ),
                                false,
                            )
                            .await
                        }
                    } else {
                        let removed = state.uploads.lock().unwrap().remove(&uid);
                        match removed {
                            None => {
                                write_http_response(
                                    &mut stream,
                                    404,
                                    "Not Found",
                                    &[("Content-Type", "application/xml".to_string())],
                                    &xml_error(
                                        "NoSuchUpload",
                                        "upload already completed or missing",
                                    ),
                                    false,
                                )
                                .await
                            }
                            Some(up) => {
                                let mut merged = Vec::new();
                                let n_parts = up.parts.len();
                                for part in up.parts.values() {
                                    merged.extend_from_slice(part);
                                }
                                let etag_refs: Vec<&str> =
                                    up.part_etags.values().map(String::as_str).collect();
                                let etag_raw = crate::utils::s3_multipart_etag(&etag_refs)
                                    .map(|s| s.trim_matches('"').to_string())
                                    .unwrap_or_else(|| {
                                        let id = state.next_id.fetch_add(1, Ordering::Relaxed);
                                        format!("{id:032x}-{n_parts}")
                                    });
                                {
                                    let mut guard = state.buckets.lock().unwrap();
                                    guard.entry(up.bucket).or_default().insert(
                                        up.key,
                                        ChaosObj {
                                            size: merged.len() as u64,
                                            last_modified_xml: "2026-12-25T12:00:00.000Z"
                                                .to_string(),
                                            expected_lm_ms: 0,
                                            etag_xml: format!("&quot;{etag_raw}&quot;"),
                                            etag_raw: etag_raw.clone(),
                                            storage_class: "STANDARD".to_string(),
                                            body: merged,
                                            user_meta: up.user_meta,
                                            checksum_sha256: None,
                                        },
                                    );
                                }
                                // Inject ambiguous 500 AFTER completing multipart upload once:
                                // retry will receive 404 NoSuchUpload and must self-heal via HEAD!
                                if state
                                    .faults
                                    .inject_ambiguous_mp_complete_once
                                    .swap(false, Ordering::AcqRel)
                                {
                                    write_http_response(
                                        &mut stream,
                                        500,
                                        "Internal Server Error",
                                        &[("Content-Type", "application/xml".to_string())],
                                        &xml_error("InternalError", "ambiguous post-complete 500"),
                                        false,
                                    )
                                    .await
                                } else {
                                    let xml = format!(
                                        r#"<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><ETag>"{etag_raw}"</ETag></CompleteMultipartUploadResult>"#
                                    );
                                    write_http_response(
                                        &mut stream,
                                        200,
                                        "OK",
                                        &[("Content-Type", "application/xml".to_string())],
                                        xml.as_bytes(),
                                        false,
                                    )
                                    .await
                                }
                            }
                        }
                    }
                }
                ("DELETE", false) if q.contains_key("uploadId") => {
                    let uid = q.get("uploadId").cloned().unwrap_or_default();
                    state.abort_uploads.fetch_add(1, Ordering::Relaxed);
                    state.uploads.lock().unwrap().remove(&uid);
                    write_http_response(&mut stream, 204, "No Content", &[], &[], false).await
                }
                ("DELETE", false) => {
                    if let Some(map) = state.buckets.lock().unwrap().get_mut(&bucket) {
                        map.remove(&key);
                    }
                    write_http_response(&mut stream, 204, "No Content", &[], &[], false).await
                }
                _ => {
                    write_http_response(
                        &mut stream,
                        405,
                        "Method Not Allowed",
                        &[],
                        b"unsupported",
                        false,
                    )
                    .await
                }
            };
            if res.is_err() {
                break;
            }
            if headers
                .get("connection")
                .is_some_and(|c| c.eq_ignore_ascii_case("close"))
            {
                break;
            }
        }
    }

    fn make_chaos_obj(rng: &mut Rng, size: u64, storage_class: String) -> ChaosObj {
        let (lm_xml, expected_lm_ms) = match rng.range(0, 6) {
            0 => ("0001-01-01T00:00:00Z".to_string(), LAST_MODIFIED_NULL),
            1 => ("1969-12-31T23:59:59.000Z".to_string(), -1000),
            2 => ("1970-01-01T00:00:00.000Z".to_string(), 0),
            _ => (
                "2026-12-25T08:15:30.123Z".to_string(),
                crate::time_util::parse_rfc3339_millis("2026-12-25T08:15:30.123Z").unwrap(),
            ),
        };
        let etag_raw = match rng.range(0, 4) {
            0 => "d41d8cd98f00b204e9800998ecf8427e".to_string(),
            1 => format!("{:032x}-3", rng.next_u64() as u128),
            2 => format!("opaque-etag-{}", rng.next_u64() % 10_000),
            _ => format!("{:032x}", rng.next_u64() as u128),
        };
        let cs = format!("sha256{:016x}", rng.next_u64());
        ChaosObj {
            size,
            last_modified_xml: lm_xml,
            expected_lm_ms,
            etag_xml: format!("&quot;{}&quot;", xml_escape(&etag_raw)),
            etag_raw,
            storage_class,
            body: Vec::new(),
            user_meta: BTreeMap::new(),
            checksum_sha256: Some(cs),
        }
    }

    fn build_adversarial_bucket(seed: u64, rng: &mut Rng) -> BTreeMap<String, ChaosObj> {
        let mut map = BTreeMap::new();
        let mode = (seed / 2) % 8;
        match mode {
            // 0: '/'-adjacent ASCII boundary collision clusters ('-' < '/' < '0')
            0 => {
                for g in 0..12 {
                    for i in 0..8 {
                        let k1 = format!("dt=2026-01-{g:02}-dash-{i:03}");
                        let k2 = format!("dt=2026-01-{g:02}/slash-{i:03}");
                        let k3 = format!("dt=2026-01-{g:02}0zero-{i:03}");
                        let s1 = rng.next_u64() % 100_000;
                        let s2 = rng.next_u64() % 100_000;
                        let s3 = rng.next_u64() % 100_000;
                        map.insert(k1, make_chaos_obj(rng, s1, "STANDARD".into()));
                        map.insert(k2, make_chaos_obj(rng, s2, "STANDARD".into()));
                        map.insert(k3, make_chaos_obj(rng, s3, "GLACIER".into()));
                    }
                }
            }
            // 1: UTF-8 CJK / Emoji / U+2028 / U+2029 / XML special chars / spaces
            1 => {
                let prefixes = [
                    "数据/2026-12/",
                    "日本語/ログ/",
                    "emoji-🚀/dir/",
                    "space dir/a&b/",
                    "line\u{2028}sep/para\u{2029}/",
                ];
                for i in 0..140 {
                    let p = prefixes[i % prefixes.len()];
                    let k = format!("{p}k-{i:04}-项&<\"%20.bin");
                    let sz = rng.next_u64() % 500_000;
                    map.insert(k, make_chaos_obj(rng, sz, "STANDARD".into()));
                }
            }
            // 2: {0, 1, 64, 65} direct root files mixed with leaf directories
            2 => {
                let root_counts = [0usize, 1, 64, 65];
                let n_root = root_counts[((seed / 16) as usize) % root_counts.len()];
                for r in 0..n_root {
                    let k = if r % 2 == 0 {
                        format!("_root_{r:03}.txt")
                    } else {
                        format!("z_root_{r:03}.txt")
                    };
                    let sz = rng.next_u64() % 10_000;
                    map.insert(k, make_chaos_obj(rng, sz, "STANDARD".into()));
                }
                for d in 0..18 {
                    for f in 0..6 {
                        let k = format!("part={d:02}/file-{f:02}.parquet");
                        let sz = rng.next_u64() % 200_000;
                        map.insert(k, make_chaos_obj(rng, sz, "STANDARD_IA".into()));
                    }
                }
            }
            // 3: Nested Hive directories + mid-level ancestor files
            3 => {
                map.insert("_SUCCESS".into(), make_chaos_obj(rng, 0, "STANDARD".into()));
                map.insert(
                    "2026/_meta.json".into(),
                    make_chaos_obj(rng, 128, "STANDARD".into()),
                );
                for m in 1..=5 {
                    if m % 2 == 0 {
                        map.insert(
                            format!("2026/month={m:02}/_manifest"),
                            make_chaos_obj(rng, 64, "STANDARD".into()),
                        );
                    }
                    for d in 1..=4 {
                        for f in 0..6 {
                            let k = format!("2026/month={m:02}/day={d:02}/f-{f:02}.parquet");
                            let sz = rng.next_u64() % 80_000;
                            map.insert(k, make_chaos_obj(rng, sz, "STANDARD".into()));
                        }
                    }
                }
            }
            // 4: > 260 distinct custom StorageClass values (SparseStringArena + PLAIN fallback)
            4 => {
                for i in 0..270 {
                    let k = format!("sc/obj-{i:04}.dat");
                    let sc = if i == 0 {
                        "STANDARD".to_string()
                    } else {
                        format!("CUSTOM_TIER_{i:03}")
                    };
                    let sz = rng.next_u64() % 40_000;
                    map.insert(k, make_chaos_obj(rng, sz, sc));
                }
            }
            // 5: Extreme u64 sizes (0, 1, i64::MAX, i64::MAX+1, u64::MAX) + timestamps
            5 => {
                let extreme_sizes = [
                    0u64,
                    1,
                    i64::MAX as u64,
                    (i64::MAX as u64) + 1,
                    u64::MAX - 1,
                    u64::MAX,
                ];
                for i in 0..130 {
                    let sz = if i < extreme_sizes.len() * 6 {
                        extreme_sizes[i % extreme_sizes.len()]
                    } else {
                        rng.next_u64() % 1_000_000
                    };
                    let k = format!("extreme/{i:04}.bin");
                    map.insert(k, make_chaos_obj(rng, sz, "STANDARD".into()));
                }
            }
            // 6: Flat sequential/hex keys (great for disjoint & partial-overlap diffs)
            6 => {
                for i in 0..160 {
                    let k = format!("a_{i:06}.bin");
                    let sz = rng.next_u64() % 50_000;
                    map.insert(k, make_chaos_obj(rng, sz, "STANDARD".into()));
                }
            }
            // 7: 0-byte directory placeholder markers + sparse single-file directories
            _ => {
                for d in 0..45 {
                    let dir = format!("s{d:03}/");
                    if d % 2 == 0 {
                        map.insert(dir.clone(), make_chaos_obj(rng, 0, "STANDARD".into()));
                    }
                    for f in 0..rng.range(1, 5) {
                        let k = format!("{dir}leaf-{f:02}.dat");
                        let sz = rng.next_u64() % 30_000;
                        map.insert(k, make_chaos_obj(rng, sz, "DEEP_ARCHIVE".into()));
                    }
                }
            }
        }
        map
    }

    fn build_diff_target_bucket(
        seed: u64,
        src: &BTreeMap<String, ChaosObj>,
        rng: &mut Rng,
    ) -> BTreeMap<String, ChaosObj> {
        let mode = (seed / 2) % 8;
        if mode == 6 && (seed / 16).is_multiple_of(2) {
            // Purely disjoint keyspace: src has a_*, dst has b_*.
            let mut dst = BTreeMap::new();
            for i in 0..150 {
                let sz = rng.next_u64() % 50_000;
                dst.insert(
                    format!("b_{i:06}.bin"),
                    make_chaos_obj(rng, sz, "STANDARD".into()),
                );
            }
            return dst;
        }
        let mut dst = BTreeMap::new();
        for (i, (k, o)) in src.iter().enumerate() {
            match i % 6 {
                0 => {
                    // left_only: omit from dst
                }
                1 => {
                    // changed: mutate size
                    let mut m = o.clone();
                    m.size = m.size.wrapping_add(17);
                    dst.insert(k.clone(), m);
                }
                2 => {
                    // same size, different ETag, MATCHING checksum -> verified_equal in Checksum mode
                    let mut m = o.clone();
                    m.etag_raw = format!("{:032x}-2", rng.next_u64() as u128 | 1);
                    m.etag_xml = format!("&quot;{}&quot;", m.etag_raw);
                    dst.insert(k.clone(), m);
                }
                3 => {
                    // same size, different ETag, DIFFERENT checksum -> changed in Checksum mode
                    let mut m = o.clone();
                    m.etag_raw = format!("{:032x}-4", rng.next_u64() as u128 | 1);
                    m.etag_xml = format!("&quot;{}&quot;", m.etag_raw);
                    m.checksum_sha256 = Some(format!("sha256diff{:016x}", rng.next_u64()));
                    dst.insert(k.clone(), m);
                }
                4 => {
                    // same size, different ETag, MISSING checksum -> unverified + changed in Checksum mode
                    let mut m = o.clone();
                    m.etag_raw = format!("{:032x}-5", rng.next_u64() as u128 | 1);
                    m.etag_xml = format!("&quot;{}&quot;", m.etag_raw);
                    m.checksum_sha256 = None;
                    dst.insert(k.clone(), m);
                }
                _ => {
                    // equal across Size/Etag/Checksum
                    dst.insert(k.clone(), o.clone());
                }
            }
        }
        // Inject right_only keys across boundaries.
        for j in 0..30 {
            let k = format!("z_right_only_{j:03}.dat");
            let sz = rng.next_u64() % 20_000;
            dst.insert(k, make_chaos_obj(rng, sz, "STANDARD".into()));
        }
        dst
    }

    fn wrap_bucket_with_prefix_and_distractors(
        objs: BTreeMap<String, ChaosObj>,
        prefix: &str,
        rng: &mut Rng,
    ) -> BTreeMap<String, ChaosObj> {
        if prefix.is_empty() {
            return objs;
        }
        let mut out = BTreeMap::new();
        for (k, v) in objs {
            out.insert(format!("{prefix}{k}"), v);
        }
        // Out-of-prefix distractors before, adjacent, and after the prefix must
        // never leak into the diff.
        for d in [
            "00_distractor_before.bin".to_string(),
            format!("{}0_adjacent_distractor.bin", prefix.trim_end_matches('/')),
            format!("{}_sibling/distractor.bin", prefix.trim_end_matches('/')),
            "zz_distractor_after.bin".to_string(),
        ] {
            let sz = rng.next_u64() % 4096;
            out.insert(d, make_chaos_obj(rng, sz, "STANDARD".into()));
        }
        out
    }

    fn read_parquet_list_rows(
        raw: bytes::Bytes,
        seed: u64,
    ) -> Vec<(String, u64, i64, Option<String>)> {
        let meta = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&raw)
            .unwrap_or_else(|e| panic!("seed {seed}: PageIndexPolicy::Required failed: {e}"));
        if meta.file_metadata().num_rows() > 0 {
            assert!(
                meta.page_index().is_some()
                    && meta.row_group(0).column(0).offset_index_offset().is_some(),
                "seed {seed}: list Parquet missing Page Index"
            );
        }
        let reader = SerializedFileReader::new(raw).expect("open list parquet");
        let mut out = Vec::new();
        for row_res in reader.get_row_iter(None).expect("list row iter") {
            let row = row_res.expect("read list row");
            let mut key = String::new();
            let mut size = 0u64;
            let mut lm = LAST_MODIFIED_NULL;
            let mut sc = None;
            for (name, field) in row.get_column_iter() {
                match (name.as_str(), field) {
                    ("key", Field::Str(s)) => key = s.clone(),
                    ("size", Field::ULong(v)) => size = *v,
                    ("size", Field::Long(v)) => size = *v as u64,
                    ("last_modified", Field::TimestampMillis(v)) => lm = *v,
                    ("last_modified", Field::Null) => lm = LAST_MODIFIED_NULL,
                    ("storage_class", Field::Str(s)) => sc = Some(s.clone()),
                    ("storage_class", Field::Null) => sc = None,
                    _ => {}
                }
            }
            out.push((key, size, lm, sc));
        }
        out
    }

    fn read_parquet_diff_rows(
        raw: bytes::Bytes,
        seed: u64,
    ) -> Vec<(String, String, Option<u64>, Option<u64>)> {
        let meta = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&raw)
            .unwrap_or_else(|e| panic!("seed {seed}: diff PageIndexPolicy::Required failed: {e}"));
        if meta.file_metadata().num_rows() > 0 {
            assert!(
                meta.page_index().is_some()
                    && meta.row_group(0).column(0).offset_index_offset().is_some(),
                "seed {seed}: diff Parquet missing Page Index"
            );
        }
        let reader = SerializedFileReader::new(raw).expect("open diff parquet");
        let mut out = Vec::new();
        for row_res in reader.get_row_iter(None).expect("diff row iter") {
            let row = row_res.expect("read diff row");
            let mut key = String::new();
            let mut status = String::new();
            let mut ls = None;
            let mut rs = None;
            for (name, field) in row.get_column_iter() {
                match (name.as_str(), field) {
                    ("key", Field::Str(s)) => key = s.clone(),
                    ("status", Field::Str(s)) => status = s.clone(),
                    ("left_size", Field::ULong(v)) => ls = Some(*v),
                    ("left_size", Field::Long(v)) => ls = Some(*v as u64),
                    ("right_size", Field::ULong(v)) => rs = Some(*v),
                    ("right_size", Field::Long(v)) => rs = Some(*v as u64),
                    _ => {}
                }
            }
            out.push((key, status, ls, rs));
        }
        out
    }

    fn test_engine_config(concurrency: usize) -> EngineConfig {
        let mut cfg = EngineConfig::default();
        cfg.s3.max_attempts = 6;
        cfg.s3.initial_backoff_secs = 0;
        cfg.s3.operation_timeout_secs = 15;
        cfg.s3.connect_timeout_secs = 5;
        cfg.runtime.max_concurrency = concurrency;
        cfg.output.row_group_size = 64;
        cfg
    }

    fn verify_local_dir_clean(dir: &Path, expected_parts: &BTreeSet<String>, seed: u64) {
        let mut found = BTreeSet::new();
        for entry in std::fs::read_dir(dir).expect("read local output dir") {
            let name = entry.unwrap().file_name().to_string_lossy().into_owned();
            assert!(
                !name.starts_with("._part-"),
                "seed {seed}: leaked local temp file {name}"
            );
            assert_ne!(
                name, CHECKPOINT_FILE,
                "seed {seed}: leaked local {CHECKPOINT_FILE}"
            );
            found.insert(name);
        }
        assert_eq!(
            &found, expected_parts,
            "seed {seed}: local dir files mismatch committed ledger"
        );
    }

    fn verify_s3_output_clean(
        state: &ChaosS3State,
        out_prefix: &str,
        expected_parts: &BTreeSet<String>,
        seed: u64,
    ) {
        assert!(
            state.uploads.lock().unwrap().is_empty(),
            "seed {seed}: leaked open multipart uploads in S3 mock"
        );
        let guard = state.buckets.lock().unwrap();
        let out_bucket = guard.get("out").unwrap();
        let mut found_parts = BTreeSet::new();
        let mut saw_manifest = false;
        for k in out_bucket.keys() {
            let Some(name) = k.strip_prefix(out_prefix) else {
                continue;
            };
            assert_ne!(
                name, CHECKPOINT_FILE,
                "seed {seed}: leaked S3 {CHECKPOINT_FILE}"
            );
            if name == MANIFEST_FILE {
                saw_manifest = true;
            } else {
                found_parts.insert(name.to_string());
            }
        }
        assert!(saw_manifest, "seed {seed}: missing S3 {MANIFEST_FILE}");
        assert_eq!(
            &found_parts, expected_parts,
            "seed {seed}: S3 output parts mismatch committed ledger"
        );
    }

    struct SeedRunCtx<'a> {
        seed: u64,
        server: &'a ChaosS3Server,
        shared: &'a crate::s3::S3Shared,
        use_s3_output: bool,
        inject_interrupt: bool,
    }

    async fn run_list_seed(run: &SeedRunCtx<'_>, bucket: &BTreeMap<String, ChaosObj>) {
        let SeedRunCtx {
            seed,
            server,
            shared,
            use_s3_output,
            inject_interrupt,
        } = *run;
        let cfg = test_engine_config(8);
        let identity = CheckpointIdentity {
            bucket: "src".to_string(),
            prefix: String::new(),
            endpoint_url: Some(server.endpoint.clone()),
            delimiter: String::new(),
            max_keys: None,
            versions: false,
            target: None,
            compare: None,
        };
        let local_dir = tempfile::tempdir().unwrap();
        let out_prefix = format!("list-seed-{seed}/");
        let mut run_tag = format!("l{seed:04x}w0");
        let mut resume_cp: Option<Checkpoint> = None;
        let mut resume_etag: Option<String> = None;
        let mut total_window_reqs = 0u64;
        let mut any_interrupted_wave = false;
        let mut final_chunks: Vec<CommittedChunk> = Vec::new();

        for wave in 0..2 {
            let g_state = GlobalState::new(Arc::new(AtomicBool::new(false)));
            let win = window::open_with_trace(8, None);
            let is_resume = resume_cp.is_some();
            if use_s3_output && is_resume {
                // Fresh per-attempt run_tag on S3 `--resume` (mirrors app/run.rs).
                run_tag = format!("l{seed:04x}w{wave}");
            }
            let (first_part, init_seq, prior_chunks) = match &resume_cp {
                Some(cp) => (
                    cp.fold().next_part_index,
                    cp.seq.saturating_add(1),
                    cp.chunks.clone(),
                ),
                None => (0, 1, Vec::new()),
            };
            let (sink, s3_out, wal) = if use_s3_output {
                let out_client = build_s3_client(
                    shared,
                    "out",
                    Some("us-east-1"),
                    Some(&server.endpoint),
                    true,
                );
                let part_bytes = if seed.is_multiple_of(4) {
                    256
                } else {
                    8 * 1024 * 1024
                };
                let out =
                    S3Output::new_with_retry(out_client, "out", &out_prefix, 15, part_bytes, 6, 0);
                out.set_run_tag(run_tag.clone());
                if is_resume {
                    out.set_checkpoint_etag(resume_etag.clone());
                }
                let wal = Arc::new(WalCommitter::build(
                    None,
                    run_tag.clone(),
                    identity.clone(),
                    first_part,
                    init_seq,
                    prior_chunks.clone(),
                    35,
                ));
                (PartSink::S3(Arc::clone(&out)), Some(out), wal)
            } else {
                let wal = Arc::new(WalCommitter::build(
                    Some(local_dir.path().to_path_buf()),
                    run_tag.clone(),
                    identity.clone(),
                    first_part,
                    init_seq,
                    prior_chunks.clone(),
                    35,
                ));
                (
                    PartSink::Dir {
                        dir: local_dir.path().to_path_buf(),
                        run_tag: run_tag.clone(),
                    },
                    None,
                    wal,
                )
            };

            let (tx, rx) = tokio::sync::mpsc::channel(32);
            let head_progress = Arc::new(HeadProgress::default());
            let mut task_ctx = S3TaskContext::new(TaskContextParams {
                bucket: "src",
                region: Some("us-east-1"),
                endpoint: Some(&server.endpoint),
                force_path_style: true,
                shared,
                s3_config: &cfg.s3,
                data_map_channel: tx,
                dir: S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE,
                g_state: g_state.clone(),
                trace_writer: None,
                addressing_style: "path",
                delimiter: None,
                max_keys: None,
                versions: false,
                window: Arc::clone(&win),
            });
            task_ctx.head_progress = Some(Arc::clone(&head_progress));

            let (hints, late) = if let Some(cp) = &resume_cp {
                (KeySpaceHints::from_ranges(&cp.remaining), None)
            } else {
                let disc_client = build_s3_client(
                    shared,
                    "src",
                    Some("us-east-1"),
                    Some(&server.endpoint),
                    true,
                );
                let disc_cfg = cfg.clone();
                let disc_g = g_state.clone();
                let disc_win = Arc::clone(&win);
                let disc_hp = Arc::clone(&head_progress);
                let late = LateBoundaries::new(|early| async move {
                    startup_boundaries(StartupListSpec {
                        client: &disc_client,
                        bucket: "src",
                        prefix: "",
                        cfg: &disc_cfg,
                        max_keys: None,
                        g_state: &disc_g,
                        window: &disc_win,
                        early: Some(&early),
                        structural_target: 16,
                        flat_target: 16,
                        versions: false,
                        latency_sized: false,
                        head_progress: Some(&disc_hp),
                    })
                    .await
                    .unwrap_or_default()
                });
                (KeySpaceHints::new_from(&[]), Some(late))
            };

            task_ctx.start();
            let data_ctx = DataMapContext::new(rx, g_state.clone());
            data_ctx.start();

            let wal_r = Arc::clone(&wal);
            let list_handle = tokio::spawn(async move {
                flat_list_main_task(&task_ctx, "", 8, hints, late, Some(wal_r)).await;
            });
            let wal_w = Arc::clone(&wal);
            let out_cfg = cfg.output.clone();
            let data_handle = tokio::spawn(async move {
                data_map_task_list_streaming_with_wal(
                    data_ctx,
                    sink,
                    first_part,
                    out_cfg,
                    Some(wal_w),
                )
                .await;
            });

            // On wave 0 of interrupt seeds, wait until at least 1 chunk commits to WAL, then quit!
            let did_interrupt = if wave == 0 && inject_interrupt {
                let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(800);
                while wal.committed_chunks_snapshot().is_empty()
                    && !list_handle.is_finished()
                    && tokio::time::Instant::now() < deadline
                {
                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                }
                if !list_handle.is_finished() && !wal.committed_chunks_snapshot().is_empty() {
                    g_state.quit();
                    any_interrupted_wave = true;
                    true
                } else {
                    false
                }
            } else {
                false
            };

            list_handle.await.expect("list task join");
            data_handle.await.expect("data map task join");

            // Give loopback server a moment to finish bookkeeping any just-sent request.
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            let ws = win.stats();
            total_window_reqs += ws.list_requests + ws.probes;

            // Invariant 4: Zero silent errors on every wave!
            assert_eq!(
                g_state.read_output_error(),
                0,
                "seed {seed} wave {wave}: unexpected output error: {:?}",
                g_state.first_output_error()
            );
            assert_eq!(
                g_state.read_fatal_error(),
                0,
                "seed {seed} wave {wave}: unexpected fatal error: {:?}",
                g_state.first_fatal_error_kind()
            );

            let committed_so_far = wal.committed_chunks_snapshot();
            let already: BTreeSet<usize> = committed_so_far
                .iter()
                .filter(|c| !c.part_name.is_empty())
                .map(|c| c.part_index)
                .collect();
            let data = g_state.metrics_snapshot().data;
            let tail_parts: Vec<crate::core::OutputPart> = data
                .parts
                .into_iter()
                .filter(|p| !already.contains(&p.index))
                .collect();

            if did_interrupt {
                // Simulate clean Ctrl-C abort: discard uncommitted tail, keep committed WAL + parts.
                if let Some(ref out) = s3_out {
                    out.abort_all().await;
                    let fetched = out
                        .get_control_object_with_etag(CHECKPOINT_FILE, 16 * 1024 * 1024)
                        .await
                        .expect("load S3 checkpoint for resume");
                    if let Some((cp_bytes, etag)) = fetched {
                        let cp = Checkpoint::parse_bytes(&cp_bytes, &identity)
                            .expect("parse S3 checkpoint for resume");
                        if !cp.remaining.is_empty() {
                            resume_cp = Some(cp);
                            resume_etag = etag;
                            continue;
                        }
                        // All ranges happened to finish right as quit arrived; finalize below.
                    }
                } else {
                    wal.close_wal_handle();
                    for p in &tail_parts {
                        let _ = std::fs::remove_file(tmp_part_path(
                            local_dir.path(),
                            &run_tag,
                            p.index,
                        ));
                    }
                    if let Ok(cp) = Checkpoint::load(local_dir.path(), &identity)
                        && !cp.remaining.is_empty()
                    {
                        resume_cp = Some(cp);
                        continue;
                    }
                }
            }

            // Finalize dataset (mirrors app/run.rs finish / finish_s3).
            let mut all_chunks = committed_so_far;
            let mut next_cid = all_chunks
                .iter()
                .map(|c| c.chunk_id.saturating_add(1))
                .max()
                .unwrap_or(1);
            let total_rows: usize = all_chunks.iter().map(|c| c.rows).sum::<usize>()
                + tail_parts.iter().map(|p| p.rows).sum::<usize>();
            let has_file = all_chunks.iter().any(|c| !c.part_name.is_empty());

            if let Some(out) = s3_out {
                out.enter_commit();
                let to_commit: Vec<_> = tail_parts
                    .iter()
                    .enumerate()
                    .filter(|(i, p)| p.rows > 0 || (total_rows == 0 && !has_file && *i == 0))
                    .map(|(_, p)| p.clone())
                    .collect();
                let objs = out
                    .commit(&to_commit)
                    .await
                    .unwrap_or_else(|e| panic!("seed {seed}: S3Output::commit failed: {e:?}"));
                for (p, obj) in to_commit.iter().zip(objs.iter()) {
                    let name = out.part_name(p.index);
                    all_chunks.push(CommittedChunk::from_output_part(
                        next_cid, p, name, obj.bytes,
                    ));
                    next_cid += 1;
                }
                let manifest = format!(
                    "{{\"run_tag\":\"{run_tag}\",\"chunks\":{}}}\n",
                    all_chunks.len()
                );
                match out.put_manifest(manifest.into_bytes()).await {
                    Ok(_) => {}
                    Err(PutResultError::Conflict(m) | PutResultError::Ambiguous(m)) => {
                        panic!("seed {seed}: unexpected manifest conflict/ambiguous: {m}")
                    }
                    Err(PutResultError::Failed(m)) => {
                        panic!("seed {seed}: put_manifest failed: {m}")
                    }
                }
                out.delete_checkpoint()
                    .await
                    .expect("delete S3 checkpoint after manifest");
            } else {
                wal.close_wal_handle();
                for (i, p) in tail_parts.iter().enumerate() {
                    let tmp = tmp_part_path(local_dir.path(), &run_tag, p.index);
                    if p.rows > 0 || (total_rows == 0 && !has_file && i == 0) {
                        let name = part_file_name(&run_tag, p.index);
                        let dst = local_dir.path().join(&name);
                        std::fs::rename(&tmp, &dst).expect("rename local tail part");
                        let fbytes = std::fs::metadata(&dst).unwrap().len();
                        all_chunks
                            .push(CommittedChunk::from_output_part(next_cid, p, name, fbytes));
                        next_cid += 1;
                    } else {
                        let _ = std::fs::remove_file(&tmp);
                    }
                }
                Checkpoint::remove(local_dir.path()).expect("remove local checkpoint");
            }
            final_chunks = all_chunks;
            break;
        }

        // Invariant 1: Data identity via official Parquet crate read-back + ledger fold!
        let mut observed: BTreeMap<String, (u64, i64, Option<String>)> = BTreeMap::new();
        let mut expected_part_names = BTreeSet::new();
        for c in &final_chunks {
            if c.part_name.is_empty() {
                continue;
            }
            expected_part_names.insert(c.part_name.clone());
            let raw = if use_s3_output {
                let full_key = format!("{out_prefix}{}", c.part_name);
                let guard = server.state.buckets.lock().unwrap();
                let obj = guard
                    .get("out")
                    .unwrap()
                    .get(&full_key)
                    .unwrap_or_else(|| panic!("seed {seed}: missing S3 part {full_key}"));
                bytes::Bytes::from(obj.body.clone())
            } else {
                bytes::Bytes::from(
                    std::fs::read(local_dir.path().join(&c.part_name)).unwrap_or_else(|e| {
                        panic!("seed {seed}: read local part {}: {e}", c.part_name)
                    }),
                )
            };
            let rows = read_parquet_list_rows(raw, seed);
            assert_eq!(
                rows.len(),
                c.rows,
                "seed {seed}: part {} row count mismatch vs ledger",
                c.part_name
            );
            for (k, sz, lm, sc) in rows {
                let prev = observed.insert(k.clone(), (sz, lm, sc));
                assert!(
                    prev.is_none(),
                    "seed {seed}: duplicate key {k} in Parquet output"
                );
            }
        }
        assert_eq!(
            observed.len(),
            bucket.len(),
            "seed {seed}: total Parquet row count mismatch vs golden BTreeMap"
        );
        for (k, exp) in bucket {
            let (sz, lm, sc) = observed
                .get(k)
                .unwrap_or_else(|| panic!("seed {seed}: missing key {k}"));
            assert_eq!(*sz, exp.size, "seed {seed}: size mismatch for {k}");
            assert_eq!(
                *lm, exp.expected_lm_ms,
                "seed {seed}: last_modified mismatch for {k}"
            );
            assert_eq!(
                sc.as_deref(),
                Some(exp.storage_class.as_str()),
                "seed {seed}: storage_class mismatch for {k}"
            );
        }
        let folded = fold_chunks(&final_chunks);
        assert_eq!(folded.objects, bucket.len(), "seed {seed}: folded objects");
        let exp_total_bytes: u64 = bucket
            .values()
            .fold(0u64, |acc, o| acc.saturating_add(o.size));
        assert_eq!(
            folded.data_bytes, exp_total_bytes,
            "seed {seed}: folded data_bytes"
        );

        // Invariant 2: Wire telemetry conservation!
        // `window` never undercounts wire requests; any excess over server-read
        // requests comes strictly from speculative `LateBoundaries` / `quorum_deadline`
        // probes dropped after `try_send_request` was queued (`<= 8 * 3 = 24` slots).
        let wire_src = server.state.wire_list_src.load(Ordering::Relaxed);
        if !any_interrupted_wave {
            assert!(
                total_window_reqs >= wire_src && total_window_reqs - wire_src <= 24,
                "seed {seed}: list wire telemetry drift: window={total_window_reqs}, wire={wire_src}"
            );
        } else {
            assert!(
                total_window_reqs >= wire_src,
                "seed {seed}: interrupted list wire undercount: window={total_window_reqs}, wire={wire_src}"
            );
        }

        // Invariant 3: Storage cleanliness!
        if use_s3_output {
            verify_s3_output_clean(&server.state, &out_prefix, &expected_part_names, seed);
        } else {
            verify_local_dir_clean(local_dir.path(), &expected_part_names, seed);
        }
    }

    async fn run_diff_seed(
        run: &SeedRunCtx<'_>,
        src: &BTreeMap<String, ChaosObj>,
        dst: &BTreeMap<String, ChaosObj>,
        compare: CompareMode,
        left_prefix: &str,
        right_prefix: &str,
    ) {
        let SeedRunCtx {
            seed,
            server,
            shared,
            use_s3_output,
            inject_interrupt,
        } = *run;
        let cfg = test_engine_config(8);
        let compare_str = match compare {
            CompareMode::Size => "size",
            CompareMode::Etag => "etag",
            CompareMode::Checksum => "checksum",
        };
        let identity = CheckpointIdentity {
            bucket: "src".to_string(),
            prefix: left_prefix.to_string(),
            endpoint_url: Some(server.endpoint.clone()),
            delimiter: String::new(),
            max_keys: None,
            versions: false,
            target: Some(crate::checkpoint::CheckpointTarget {
                bucket: "dst".to_string(),
                prefix: right_prefix.to_string(),
                endpoint_url: Some(server.endpoint.clone()),
            }),
            compare: Some(compare_str.to_string()),
        };
        let local_dir = tempfile::tempdir().unwrap();
        let out_prefix = format!("diff-seed-{seed}/");
        let mut run_tag = format!("d{seed:04x}w0");
        let mut resume_cp: Option<Checkpoint> = None;
        let mut resume_etag: Option<String> = None;
        let mut total_left_win = 0u64;
        let mut total_right_win = 0u64;
        let mut total_left_heads = 0u64;
        let mut total_right_heads = 0u64;
        let mut any_interrupted_wave = false;
        let mut final_chunks: Vec<CommittedChunk> = Vec::new();
        let verify_cap: usize = if compare == CompareMode::Checksum {
            4
        } else {
            0
        };

        for wave in 0..2 {
            let g_state = GlobalState::new(Arc::new(AtomicBool::new(false)));
            let left_win = window::open_with_trace(8, None);
            let right_win = window::open_with_trace(8, None);
            let is_resume = resume_cp.is_some();
            if use_s3_output && is_resume {
                run_tag = format!("d{seed:04x}w{wave}");
            }
            let start = resume_cp
                .as_ref()
                .and_then(|cp| cp.remaining.first())
                .map(|r| r.start_after.clone())
                .unwrap_or_default();
            let (first_part, init_seq, prior_chunks) = match &resume_cp {
                Some(cp) => (
                    cp.fold().next_part_index,
                    cp.seq.saturating_add(1),
                    cp.chunks.clone(),
                ),
                None => (0, 1, Vec::new()),
            };
            let (sink, s3_out, wal) = if use_s3_output {
                let out_client = build_s3_client(
                    shared,
                    "out",
                    Some("us-east-1"),
                    Some(&server.endpoint),
                    true,
                );
                let out = S3Output::new_with_retry(out_client, "out", &out_prefix, 15, 512, 6, 0);
                out.set_run_tag(run_tag.clone());
                if is_resume {
                    out.set_checkpoint_etag(resume_etag.clone());
                }
                let wal = Arc::new(WalCommitter::build(
                    None,
                    run_tag.clone(),
                    identity.clone(),
                    first_part,
                    init_seq,
                    prior_chunks.clone(),
                    25,
                ));
                (PartSink::S3(Arc::clone(&out)), Some(out), wal)
            } else {
                let wal = Arc::new(WalCommitter::build(
                    Some(local_dir.path().to_path_buf()),
                    run_tag.clone(),
                    identity.clone(),
                    first_part,
                    init_seq,
                    prior_chunks.clone(),
                    25,
                ));
                (
                    PartSink::Dir {
                        dir: local_dir.path().to_path_buf(),
                        run_tag: run_tag.clone(),
                    },
                    None,
                    wal,
                )
            };

            let progress = Arc::new(DiffProgress::new(left_prefix, &start));
            let resume_slot = Arc::new(Mutex::new(None));
            let side_bounds = Arc::new(DiffSideBounds::default());
            let key_map = KeyMap::new(left_prefix, right_prefix);
            let left_sa = (!start.is_empty()).then(|| start.clone());
            let right_sa = left_sa.as_deref().map(|k| key_map.to_right(k));
            let discovery = diff_boundaries_pair(DiffDiscoverySpec {
                left: DiffDiscoverySide {
                    bucket: "src".to_string(),
                    region: "us-east-1".to_string(),
                    endpoint: Some(server.endpoint.clone()),
                    force_path_style: true,
                    prefix: left_prefix.to_string(),
                    start_after: left_sa,
                    window: Arc::clone(&left_win),
                },
                right: DiffDiscoverySide {
                    bucket: "dst".to_string(),
                    region: "us-east-1".to_string(),
                    endpoint: Some(server.endpoint.clone()),
                    force_path_style: true,
                    prefix: right_prefix.to_string(),
                    start_after: right_sa,
                    window: Arc::clone(&right_win),
                },
                keys: key_map,
                cfg: cfg.clone(),
                no_auto_hints: false,
                max_keys: None,
                shared: shared.clone(),
                g_state: g_state.clone(),
                side_bounds: Arc::clone(&side_bounds),
            });

            let ranges = Arc::new(RangeOrder::new(1));
            let tally = Arc::new(Mutex::new(DiffTally::default()));
            let (placeholder, _) = tokio::sync::mpsc::channel(1);
            let left_ctx = S3TaskContext::new(TaskContextParams {
                bucket: "src",
                region: Some("us-east-1"),
                endpoint: Some(&server.endpoint),
                force_path_style: true,
                shared,
                s3_config: &cfg.s3,
                data_map_channel: placeholder.clone(),
                dir: S3_TASK_CONTEXT_DIR_LEFT_DIFF_MODE,
                g_state: g_state.clone(),
                trace_writer: None,
                addressing_style: "path",
                delimiter: None,
                max_keys: None,
                versions: false,
                window: Arc::clone(&left_win),
            });
            let right_ctx = S3TaskContext::new(TaskContextParams {
                bucket: "dst",
                region: Some("us-east-1"),
                endpoint: Some(&server.endpoint),
                force_path_style: true,
                shared,
                s3_config: &cfg.s3,
                data_map_channel: placeholder,
                dir: S3_TASK_CONTEXT_DIR_RIGHT_DIFF_MODE,
                g_state: g_state.clone(),
                trace_writer: None,
                addressing_style: "path",
                delimiter: None,
                max_keys: None,
                versions: false,
                window: Arc::clone(&right_win),
            });
            let verifier = if compare == CompareMode::Checksum {
                let (v, _) = crate::checksum::verifier(
                    crate::checksum::Side {
                        client: build_s3_client(
                            shared,
                            "src",
                            Some("us-east-1"),
                            Some(&server.endpoint),
                            true,
                        ),
                        bucket: "src".to_string(),
                        prefix: left_prefix.to_string(),
                        window: Arc::clone(&left_win),
                    },
                    crate::checksum::Side {
                        client: build_s3_client(
                            shared,
                            "dst",
                            Some("us-east-1"),
                            Some(&server.endpoint),
                            true,
                        ),
                        bucket: "dst".to_string(),
                        prefix: right_prefix.to_string(),
                        window: Arc::clone(&right_win),
                    },
                    crate::checksum::Retry {
                        max_attempts: 6,
                        initial_backoff_secs: 0,
                        timeout: std::time::Duration::from_secs(5),
                    },
                    g_state.clone(),
                );
                Some(v)
            } else {
                None
            };
            let (head_tx, head_rx) = tokio::sync::watch::channel(0usize);
            let right = DiffRight {
                ctx: right_ctx,
                prefix: right_prefix.to_string(),
                compare,
                ranges: DiffRanges {
                    order: Arc::clone(&ranges),
                    head: None,
                    tally: Arc::clone(&tally),
                    progress: Some(Arc::clone(&progress)),
                },
                side_bounds,
            };
            left_ctx.start();
            right.ctx.start();
            g_state.data_map_task_start();

            let start_owned = start.clone();
            let lp_owned = left_prefix.to_string();
            let diff_handle = tokio::spawn(async move {
                diff_ranges_task(
                    &left_ctx,
                    &lp_owned,
                    &start_owned,
                    8,
                    right,
                    Some(head_rx),
                    Some(discovery),
                )
                .await;
            });
            let wal_w = Arc::clone(&wal);
            let g_dm = g_state.clone();
            let out_cfg = cfg.output.clone();
            let data_handle = tokio::spawn(async move {
                data_map_task_diff_streaming_with_wal(
                    g_dm,
                    DiffRanges {
                        order: ranges,
                        head: Some(head_tx),
                        tally,
                        progress: Some(progress),
                    },
                    DiffOptions {
                        verifier,
                        verify_concurrency: verify_cap,
                    },
                    DiffStreamOutput {
                        sink: Some(sink),
                        output_config: out_cfg,
                        first_part,
                        resume: Some(resume_slot),
                        wal: Some(wal_w),
                    },
                )
                .await;
            });

            let did_interrupt = if wave == 0 && inject_interrupt {
                let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(800);
                while wal.committed_chunks_snapshot().is_empty()
                    && !diff_handle.is_finished()
                    && tokio::time::Instant::now() < deadline
                {
                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                }
                if !diff_handle.is_finished() && !wal.committed_chunks_snapshot().is_empty() {
                    g_state.quit();
                    any_interrupted_wave = true;
                    true
                } else {
                    false
                }
            } else {
                false
            };

            diff_handle.await.expect("diff task join");
            data_handle.await.expect("diff data map join");

            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            let lws = left_win.stats();
            let rws = right_win.stats();
            total_left_win += lws.list_requests + lws.probes;
            total_right_win += rws.list_requests + rws.probes;
            total_left_heads += lws.head_requests;
            total_right_heads += rws.head_requests;

            assert_eq!(
                g_state.read_output_error(),
                0,
                "diff seed {seed} wave {wave}: unexpected output error: {:?}",
                g_state.first_output_error()
            );
            assert_eq!(
                g_state.read_fatal_error(),
                0,
                "diff seed {seed} wave {wave}: unexpected fatal error: {:?}",
                g_state.first_fatal_error_kind()
            );

            let committed_so_far = wal.committed_chunks_snapshot();
            let already: BTreeSet<usize> = committed_so_far
                .iter()
                .filter(|c| !c.part_name.is_empty())
                .map(|c| c.part_index)
                .collect();
            let data = g_state.metrics_snapshot().data;
            let tail_parts: Vec<crate::core::OutputPart> = data
                .parts
                .into_iter()
                .filter(|p| !already.contains(&p.index))
                .collect();

            if did_interrupt {
                if let Some(ref out) = s3_out {
                    out.abort_all().await;
                    let fetched = out
                        .get_control_object_with_etag(CHECKPOINT_FILE, 16 * 1024 * 1024)
                        .await
                        .expect("load S3 diff checkpoint");
                    if let Some((cp_bytes, etag)) = fetched {
                        let cp = Checkpoint::parse_bytes(&cp_bytes, &identity)
                            .expect("parse S3 diff checkpoint");
                        if !cp.remaining.is_empty() {
                            resume_cp = Some(cp);
                            resume_etag = etag;
                            continue;
                        }
                    }
                } else {
                    wal.close_wal_handle();
                    for p in &tail_parts {
                        let _ = std::fs::remove_file(tmp_part_path(
                            local_dir.path(),
                            &run_tag,
                            p.index,
                        ));
                    }
                    if let Ok(cp) = Checkpoint::load(local_dir.path(), &identity)
                        && !cp.remaining.is_empty()
                    {
                        resume_cp = Some(cp);
                        continue;
                    }
                }
            }

            let mut all_chunks = committed_so_far;
            let mut next_cid = all_chunks
                .iter()
                .map(|c| c.chunk_id.saturating_add(1))
                .max()
                .unwrap_or(1);
            let total_rows: usize = all_chunks.iter().map(|c| c.rows).sum::<usize>()
                + tail_parts.iter().map(|p| p.rows).sum::<usize>();
            let has_file = all_chunks.iter().any(|c| !c.part_name.is_empty());

            if let Some(out) = s3_out {
                out.enter_commit();
                let to_commit: Vec<_> = tail_parts
                    .iter()
                    .enumerate()
                    .filter(|(i, p)| p.rows > 0 || (total_rows == 0 && !has_file && *i == 0))
                    .map(|(_, p)| p.clone())
                    .collect();
                for p in &tail_parts {
                    if p.rows == 0
                        && !to_commit.iter().any(|c| c.index == p.index)
                        && (p.objects > 0 || !p.diff.is_zero())
                    {
                        all_chunks.push(CommittedChunk::from_output_part(
                            next_cid,
                            p,
                            String::new(),
                            0,
                        ));
                        next_cid += 1;
                    }
                }
                let objs = out
                    .commit(&to_commit)
                    .await
                    .unwrap_or_else(|e| panic!("diff seed {seed}: S3Output::commit failed: {e:?}"));
                for (p, obj) in to_commit.iter().zip(objs.iter()) {
                    let name = out.part_name(p.index);
                    all_chunks.push(CommittedChunk::from_output_part(
                        next_cid, p, name, obj.bytes,
                    ));
                    next_cid += 1;
                }
                let manifest = format!(
                    "{{\"run_tag\":\"{run_tag}\",\"chunks\":{}}}\n",
                    all_chunks.len()
                );
                out.put_manifest(manifest.into_bytes())
                    .await
                    .unwrap_or_else(|e| panic!("diff seed {seed}: put_manifest: {e:?}"));
                out.delete_checkpoint()
                    .await
                    .expect("delete S3 diff checkpoint");
            } else {
                wal.close_wal_handle();
                for (i, p) in tail_parts.iter().enumerate() {
                    let tmp = tmp_part_path(local_dir.path(), &run_tag, p.index);
                    if p.rows > 0 || (total_rows == 0 && !has_file && i == 0) {
                        let name = part_file_name(&run_tag, p.index);
                        let dst_path = local_dir.path().join(&name);
                        std::fs::rename(&tmp, &dst_path).expect("rename local diff tail part");
                        let fbytes = std::fs::metadata(&dst_path).unwrap().len();
                        all_chunks
                            .push(CommittedChunk::from_output_part(next_cid, p, name, fbytes));
                        next_cid += 1;
                    } else {
                        let _ = std::fs::remove_file(&tmp);
                        if p.objects > 0 || !p.diff.is_zero() {
                            all_chunks.push(CommittedChunk::from_output_part(
                                next_cid,
                                p,
                                String::new(),
                                0,
                            ));
                            next_cid += 1;
                        }
                    }
                }
                Checkpoint::remove(local_dir.path()).expect("remove local diff checkpoint");
            }
            final_chunks = all_chunks;
            break;
        }

        // Compute golden diff oracle from BTreeMaps (stripping asymmetric prefixes
        // and ignoring out-of-prefix distractors).
        let src_rel: BTreeMap<&str, &ChaosObj> = src
            .iter()
            .filter_map(|(k, o)| k.strip_prefix(left_prefix).map(|rk| (rk, o)))
            .collect();
        let dst_rel: BTreeMap<&str, &ChaosObj> = dst
            .iter()
            .filter_map(|(k, o)| k.strip_prefix(right_prefix).map(|rk| (rk, o)))
            .collect();
        let mut golden_rows: BTreeMap<String, (&'static str, Option<u64>, Option<u64>)> =
            BTreeMap::new();
        let mut golden_counts = DiffCounts::default();
        for (&rk, &lo) in &src_rel {
            match dst_rel.get(rk) {
                None => {
                    golden_counts.left_only += 1;
                    golden_rows.insert(rk.to_string(), ("left_only", Some(lo.size), None));
                }
                Some(&ro) if lo.size != ro.size => {
                    golden_counts.changed += 1;
                    golden_rows.insert(rk.to_string(), ("changed", Some(lo.size), Some(ro.size)));
                }
                Some(&ro) => match compare {
                    CompareMode::Size => {
                        golden_counts.equal += 1;
                    }
                    CompareMode::Etag => {
                        if lo.etag_raw == ro.etag_raw {
                            golden_counts.equal += 1;
                        } else {
                            golden_counts.changed += 1;
                            golden_rows
                                .insert(rk.to_string(), ("changed", Some(lo.size), Some(ro.size)));
                        }
                    }
                    CompareMode::Checksum => {
                        if lo.etag_raw == ro.etag_raw {
                            golden_counts.equal += 1;
                        } else {
                            let l_full = format!("{left_prefix}{rk}");
                            let r_full = format!("{right_prefix}{rk}");
                            let forced_404 = server.state.faults.head_404_keys.contains(&l_full)
                                || server.state.faults.head_404_keys.contains(&r_full);
                            let verdict = if forced_404 {
                                None
                            } else {
                                match (lo.checksum_sha256.as_deref(), ro.checksum_sha256.as_deref())
                                {
                                    (Some(a), Some(b)) => Some(a == b),
                                    _ => None,
                                }
                            };
                            match verdict {
                                Some(true) => {
                                    golden_counts.equal += 1;
                                    golden_counts.verified_equal += 1;
                                }
                                Some(false) => {
                                    golden_counts.changed += 1;
                                    golden_rows.insert(
                                        rk.to_string(),
                                        ("changed", Some(lo.size), Some(ro.size)),
                                    );
                                }
                                None => {
                                    golden_counts.changed += 1;
                                    golden_counts.unverified += 1;
                                    golden_rows.insert(
                                        rk.to_string(),
                                        ("changed", Some(lo.size), Some(ro.size)),
                                    );
                                }
                            }
                        }
                    }
                },
            }
        }
        for (&rk, &ro) in &dst_rel {
            if !src_rel.contains_key(rk) {
                golden_counts.right_only += 1;
                golden_rows.insert(rk.to_string(), ("right_only", None, Some(ro.size)));
            }
        }

        // Invariant 1: Diff Parquet read-back + DiffCounts match golden oracle 100%!
        let mut observed: BTreeMap<String, (String, Option<u64>, Option<u64>)> = BTreeMap::new();
        let mut expected_part_names = BTreeSet::new();
        for c in &final_chunks {
            if c.part_name.is_empty() {
                continue;
            }
            expected_part_names.insert(c.part_name.clone());
            let raw = if use_s3_output {
                let full_key = format!("{out_prefix}{}", c.part_name);
                let guard = server.state.buckets.lock().unwrap();
                let obj = guard
                    .get("out")
                    .unwrap()
                    .get(&full_key)
                    .unwrap_or_else(|| panic!("diff seed {seed}: missing S3 part {full_key}"));
                bytes::Bytes::from(obj.body.clone())
            } else {
                bytes::Bytes::from(
                    std::fs::read(local_dir.path().join(&c.part_name)).unwrap_or_else(|e| {
                        panic!("diff seed {seed}: read local part {}: {e}", c.part_name)
                    }),
                )
            };
            let rows = read_parquet_diff_rows(raw, seed);
            assert_eq!(
                rows.len(),
                c.rows,
                "diff seed {seed}: part row count mismatch"
            );
            for (k, st, ls, rs) in rows {
                let prev = observed.insert(k.clone(), (st, ls, rs));
                assert!(prev.is_none(), "diff seed {seed}: duplicate diff key {k}");
            }
        }
        assert_eq!(
            observed.len(),
            golden_rows.len(),
            "diff seed {seed} ({compare_str}): diff row count mismatch vs golden"
        );
        for (k, (exp_st, exp_ls, exp_rs)) in &golden_rows {
            let (got_st, got_ls, got_rs) = observed.get(k).unwrap_or_else(|| {
                panic!("diff seed {seed} ({compare_str}): missing diff key {k}")
            });
            assert_eq!(
                got_st, exp_st,
                "diff seed {seed} ({compare_str}): status mismatch for {k}"
            );
            assert_eq!(
                got_ls, exp_ls,
                "diff seed {seed} ({compare_str}): left_size mismatch for {k}"
            );
            assert_eq!(
                got_rs, exp_rs,
                "diff seed {seed} ({compare_str}): right_size mismatch for {k}"
            );
        }
        let folded = fold_chunks(&final_chunks);
        assert_eq!(
            folded.diff, golden_counts,
            "diff seed {seed} ({compare_str}): folded DiffCounts mismatch"
        );

        // Invariant 2: Wire telemetry conservation on both sides (List + HEAD)!
        let wire_src = server.state.wire_list_src.load(Ordering::Relaxed);
        let wire_dst = server.state.wire_list_dst.load(Ordering::Relaxed);
        if !any_interrupted_wave {
            assert!(
                total_left_win >= wire_src && total_left_win - wire_src <= 24,
                "diff seed {seed}: left wire telemetry drift: window={total_left_win}, wire={wire_src}"
            );
            assert!(
                total_right_win >= wire_dst && total_right_win - wire_dst <= 24,
                "diff seed {seed}: right wire telemetry drift: window={total_right_win}, wire={wire_dst}"
            );
        } else {
            assert!(
                total_left_win >= wire_src && total_right_win >= wire_dst,
                "diff seed {seed}: interrupted diff wire undercount: L=({total_left_win},{wire_src}), R=({total_right_win},{wire_dst})"
            );
        }
        if compare == CompareMode::Checksum {
            let wire_head_src = server.state.wire_head_src.load(Ordering::Relaxed);
            let wire_head_dst = server.state.wire_head_dst.load(Ordering::Relaxed);
            let head_peak = server.state.head_peak.load(Ordering::Relaxed);
            // Each in-flight checksum pair issues at most 2 concurrent HEADs (left + right),
            // plus up to 1 speculative hedge per side.
            assert!(
                head_peak <= (verify_cap as u64) * 2 + 4,
                "diff seed {seed}: HEAD concurrency exceeded bound: peak={head_peak}, verify_cap={verify_cap}"
            );
            assert!(
                total_left_heads >= wire_head_src && total_right_heads >= wire_head_dst,
                "diff seed {seed}: HEAD telemetry undercount: L=({total_left_heads},{wire_head_src}), R=({total_right_heads},{wire_head_dst})"
            );
        }

        // Invariant 3: Storage cleanliness!
        if use_s3_output {
            verify_s3_output_clean(&server.state, &out_prefix, &expected_part_names, seed);
        } else {
            verify_local_dir_clean(local_dir.path(), &expected_part_names, seed);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dst_64_seeds_full_pipeline_real_reactor_chaos_s3_and_local() {
        let cfg = test_engine_config(8);
        let mut shared = S3TaskContext::try_load_s3_shared(&cfg.s3, Some("us-east-1"), true)
            .await
            .expect("load anonymous S3Shared");

        for seed in 0u64..64 {
            if seed > 0 && seed.is_multiple_of(8) {
                // Drop previous origin pools so idle sockets for stopped ephemeral
                // ports close immediately instead of accumulating across 64 ports.
                shared = S3TaskContext::try_load_s3_shared(&cfg.s3, Some("us-east-1"), true)
                    .await
                    .expect("reload anonymous S3Shared");
            }
            let mut rng = Rng::new(seed ^ 0x5100_CAFE_BABE_1234);
            let raw_src = build_adversarial_bucket(seed, &mut rng);
            let is_diff = seed % 2 == 1;
            let raw_dst = if is_diff {
                build_diff_target_bucket(seed, &raw_src, &mut rng)
            } else {
                BTreeMap::new()
            };
            let compare = match (seed / 2) % 3 {
                0 => CompareMode::Size,
                1 => CompareMode::Etag,
                _ => CompareMode::Checksum,
            };
            let asym_prefix = is_diff && (seed / 6) % 2 == 1;
            let (left_prefix, right_prefix) = if asym_prefix {
                ("l/v1/", "r/mirror/v2/")
            } else {
                ("", "")
            };
            let src = wrap_bucket_with_prefix_and_distractors(raw_src, left_prefix, &mut rng);
            let dst = wrap_bucket_with_prefix_and_distractors(raw_dst, right_prefix, &mut rng);
            let mut head_404_keys = BTreeSet::new();
            if is_diff && compare == CompareMode::Checksum && seed % 4 == 3 {
                // Inject deterministic HEAD 404 on a subset of right keys.
                for (i, k) in dst.keys().enumerate() {
                    if i % 17 == 3 && k.starts_with(right_prefix) {
                        head_404_keys.insert(k.clone());
                    }
                }
            }
            let use_s3_output = (seed / 2) % 2 == 1;
            let inject_interrupt = (seed / 4) % 2 == 1;
            let faults = ChaosFaults {
                server_max_keys: rng.range(18, 42),
                url_encode_mod: if seed % 3 == 0 { 2 } else { 0 },
                transient_503_mod: if seed % 5 == 0 { 9 } else { 0 },
                not_implemented_501: use_s3_output && seed % 7 == 0,
                inject_ambiguous_checkpoint_once: AtomicBool::new(
                    use_s3_output && !seed.is_multiple_of(7) && seed % 3 == 1,
                ),
                inject_ambiguous_mp_complete_once: AtomicBool::new(
                    use_s3_output && seed.is_multiple_of(4),
                ),
                fail_mp_complete_without_persisting_mode: AtomicU8::new(0),
                head_503_mod: if is_diff && compare == CompareMode::Checksum && seed % 2 == 1 {
                    11
                } else {
                    0
                },
                head_404_keys,
                jitter_mod: if seed % 4 == 0 { 7 } else { 0 },
            };
            let state = ChaosS3State::new(src.clone(), dst.clone(), faults);
            let server = ChaosS3Server::start(state).await;

            let run = SeedRunCtx {
                seed,
                server: &server,
                shared: &shared,
                use_s3_output,
                inject_interrupt,
            };
            if is_diff {
                run_diff_seed(&run, &src, &dst, compare, left_prefix, right_prefix).await;
            } else {
                run_list_seed(&run, &src).await;
            }

            server.stop();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dst_multipart_ambiguous_complete_rejects_same_size_stale_object_and_recovers() {
        use crate::parquet_output::AsyncByteSink as _;

        let cfg = test_engine_config(4);
        let shared = S3TaskContext::try_load_s3_shared(&cfg.s3, Some("us-east-1"), true)
            .await
            .expect("load anonymous S3Shared");

        let payload_bytes: Vec<u8> = (0..1536).map(|i| (i % 251) as u8).collect();
        let stale_bytes: Vec<u8> = vec![0xAA; payload_bytes.len()];
        assert_eq!(stale_bytes.len(), payload_bytes.len());

        // Test all combinations of:
        //   - fault_mode 1 (HTTP 500 without persisting) & 2 (HTTP 200 embedded <Error> without persisting)
        //   - stale object with mismatched x-amz-meta-s3tl-run-id vs no run_id & mismatched ETag
        for (case_idx, (fault_mode, with_wrong_run_id)) in
            [(1u8, true), (1u8, false), (2u8, true), (2u8, false)]
                .into_iter()
                .enumerate()
        {
            let faults = ChaosFaults {
                server_max_keys: 100,
                url_encode_mod: 0,
                transient_503_mod: 0,
                not_implemented_501: false,
                inject_ambiguous_checkpoint_once: AtomicBool::new(false),
                inject_ambiguous_mp_complete_once: AtomicBool::new(false),
                fail_mp_complete_without_persisting_mode: AtomicU8::new(fault_mode),
                head_503_mod: 0,
                head_404_keys: BTreeSet::new(),
                jitter_mod: 0,
            };
            let state = ChaosS3State::new(BTreeMap::new(), BTreeMap::new(), faults);
            let run_tag = format!("mpcase{case_idx}");
            let out_prefix = format!("stale-mp-{case_idx}/");
            let target_key = format!("{out_prefix}part-{run_tag}-00000.parquet");
            {
                let mut user_meta = BTreeMap::new();
                if with_wrong_run_id {
                    user_meta.insert(
                        "x-amz-meta-s3tl-run-id".to_string(),
                        "stale-other-run".to_string(),
                    );
                }
                let stale_etag = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-2".to_string();
                let mut guard = state.buckets.lock().unwrap();
                guard.entry("out".to_string()).or_default().insert(
                    target_key.clone(),
                    ChaosObj {
                        size: stale_bytes.len() as u64,
                        last_modified_xml: "2026-12-20T00:00:00.000Z".to_string(),
                        expected_lm_ms: 0,
                        etag_xml: format!("&quot;{stale_etag}&quot;"),
                        etag_raw: stale_etag,
                        storage_class: "STANDARD".to_string(),
                        body: stale_bytes.clone(),
                        user_meta,
                        checksum_sha256: None,
                    },
                );
            }
            let server = ChaosS3Server::start(Arc::clone(&state)).await;
            let out_client = build_s3_client(
                &shared,
                "out",
                Some("us-east-1"),
                Some(&server.endpoint),
                true,
            );
            let out = S3Output::new_with_retry(out_client, "out", &out_prefix, 10, 512, 2, 0);
            out.set_run_tag(run_tag.clone());
            let sink = PartSink::S3(Arc::clone(&out));
            let mut writer = sink.open(0).await.unwrap();
            writer
                .write(bytes::Bytes::from(payload_bytes.clone()))
                .await
                .unwrap();
            writer.complete().await.unwrap();

            let part = crate::core::OutputPart {
                index: 0,
                rows: 42,
                objects: 42,
                folders: 0,
                data_bytes: payload_bytes.len() as u64,
                min_key: Some("a".to_string()),
                max_key: Some("z".to_string()),
                diff: DiffCounts::default(),
                prefix_sketch: Vec::new(),
            };
            let err = out.commit(std::slice::from_ref(&part)).await.expect_err(
                "ambiguous CompleteMultipartUpload MUST fail closed against same-size stale object",
            );
            assert!(
                !err.message.is_empty(),
                "case {case_idx}: expected descriptive commit error"
            );
            assert!(
                state.abort_uploads.load(Ordering::Relaxed) >= 1,
                "case {case_idx}: expected AbortMultipartUpload after rejecting stale object"
            );
            assert!(
                state.uploads.lock().unwrap().is_empty(),
                "case {case_idx}: upload table must have no leaked active multipart uploads"
            );
            assert!(
                !state
                    .buckets
                    .lock()
                    .unwrap()
                    .get("out")
                    .unwrap()
                    .contains_key(&format!("{out_prefix}{MANIFEST_FILE}")),
                "case {case_idx}: _manifest.json must not exist after failed commit"
            );

            // Clear the fault and verify clean retry lands real bytes + real multipart ETag + x-amz-meta-s3tl-run-id.
            state
                .faults
                .fail_mp_complete_without_persisting_mode
                .store(0, Ordering::Release);
            let mut writer2 = sink.open(0).await.unwrap();
            writer2
                .write(bytes::Bytes::from(payload_bytes.clone()))
                .await
                .unwrap();
            writer2.complete().await.unwrap();
            let committed = out
                .commit(&[part])
                .await
                .expect("clean retry must succeed and overwrite stale object");
            assert_eq!(committed.len(), 1);
            assert_eq!(committed[0].bytes, payload_bytes.len() as u64);
            {
                let guard = state.buckets.lock().unwrap();
                let obj = guard.get("out").unwrap().get(&target_key).unwrap();
                assert_eq!(obj.body, payload_bytes);
                assert_eq!(
                    obj.user_meta
                        .get("x-amz-meta-s3tl-run-id")
                        .map(String::as_str),
                    Some(run_tag.as_str())
                );
            }
            server.stop();
        }
    }
}
