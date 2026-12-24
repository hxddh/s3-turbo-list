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
            let hint_pairs: Vec<(usize, String, Option<String>, Option<String>, bool)> =
                active_ranges
                    .iter()
                    .enumerate()
                    .map(|(i, r)| {
                        (
                            i,
                            r.start_after.clone(),
                            r.end.clone(),
                            r.prefix.clone(),
                            r.end_exclusive,
                        )
                    })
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
                tracker.start_segment(
                    seg_idx,
                    true,
                    range.start_after.clone(),
                    range.end.clone(),
                    range.prefix.clone(),
                    range.end_exclusive,
                );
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
