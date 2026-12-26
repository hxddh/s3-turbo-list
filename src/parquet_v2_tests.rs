use super::*;
use crate::core::{ROW_FLAG_DELETE_MARKER, ROW_FLAG_LATEST, storage_class_code};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::RowAccessor;

fn default_parquet_writer<W: crate::parquet_output::AsyncByteSink>(
    buf_wr: W,
    layout: Layout,
) -> crate::parquet_output::AsyncParquetOutput<W> {
    let defaults = crate::config::OutputConfig::default();
    crate::parquet_output::AsyncParquetOutput::with_settings(
        buf_wr,
        layout,
        defaults.row_group_size,
        &defaults.compression,
        defaults.compression_level,
    )
}

fn read_uleb128(data: &[u8], pos: &mut usize) -> u64 {
    let mut out = 0u64;
    let mut shift = 0u32;
    loop {
        let b = data[*pos];
        *pos += 1;
        out |= u64::from(b & 0x7F) << shift;
        if b & 0x80 == 0 {
            return out;
        }
        shift += 7;
    }
}

fn decode_rle_u8(data: &[u8], bw: u8, expected_len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(expected_len);
    let mut pos = 0;
    let mask = if bw == 8 { 0xFFu64 } else { (1u64 << bw) - 1 };
    while pos < data.len() && out.len() < expected_len {
        let hdr = read_uleb128(data, &mut pos);
        if hdr & 1 == 0 {
            let count = (hdr >> 1) as usize;
            let val = data[pos];
            pos += 1;
            out.extend(std::iter::repeat_n(val, count));
        } else {
            let groups = (hdr >> 1) as usize;
            for _ in 0..groups {
                let mut acc = 0u64;
                for b in 0..bw as usize {
                    acc |= u64::from(data[pos + b]) << (b * 8);
                }
                pos += bw as usize;
                for i in 0..8 {
                    out.push(((acc >> (i * bw as usize)) & mask) as u8);
                }
            }
        }
    }
    assert_eq!(pos, data.len(), "RLE stream must be consumed cleanly");
    out
}

#[test]
fn rle_u8_encoder_round_trips_all_bit_widths_and_edge_runs() {
    for bw in 1u8..=8 {
        let max_val = if bw == 8 { 255u8 } else { (1u8 << bw) - 1 };
        let mut input = Vec::new();
        // Short alternating literals (> 504 to force chunk split at 63 groups).
        for i in 0..600usize {
            input.push((i as u8) & max_val);
        }
        // Long RLE run (>= 8).
        input.extend(std::iter::repeat_n(max_val, 37));
        // Partial 5-value literal tail (non-multiple of 8) followed by another RLE run.
        for i in 0..5u8 {
            input.push(i & max_val);
        }
        input.extend(std::iter::repeat_n(0, 19));
        // Trailing 3 literals.
        for i in 1..=3u8 {
            input.push(i & max_val);
        }

        let mut enc = RleU8Encoder::new(bw, input.len());
        for &v in &input {
            enc.put(v);
        }
        let bytes = enc.finish();
        let decoded = decode_rle_u8(&bytes, bw, input.len());
        assert_eq!(decoded, input, "mismatch at bit_width={bw}");
    }
}

#[test]
fn bit_pack_32_u32_and_u64_exact_across_all_widths() {
    for bw in 1u8..=32 {
        let mask = if bw == 32 { u32::MAX } else { (1u32 << bw) - 1 };
        let mut vals = [0u32; 32];
        for (i, slot) in vals.iter_mut().enumerate() {
            *slot = ((i as u32).wrapping_mul(0x9E37_79B9) ^ 0xA5A5_5A5A) & mask;
        }
        let mut packed = Vec::new();
        pack_32_u32(&mut packed, &vals, bw);
        assert_eq!(packed.len(), 4 * bw as usize);
        // Unpack LSB-first bit-by-bit and verify exact equality.
        for (i, &expected) in vals.iter().enumerate() {
            let bit_start = i * bw as usize;
            let mut got = 0u32;
            for b in 0..bw as usize {
                let byte = packed[(bit_start + b) / 8];
                let bit = (byte >> ((bit_start + b) % 8)) & 1;
                got |= u32::from(bit) << b;
            }
            assert_eq!(got, expected, "u32 unpack mismatch at bw={bw} idx={i}");
        }
    }

    for bw in 1u8..=64 {
        let mask = if bw == 64 { u64::MAX } else { (1u64 << bw) - 1 };
        let mut vals = [0u64; 32];
        for (i, slot) in vals.iter_mut().enumerate() {
            *slot = ((i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x5A5A_A5A5_1234_5678) & mask;
        }
        let mut packed = Vec::new();
        pack_32_values(&mut packed, &vals, bw);
        assert_eq!(packed.len(), 4 * bw as usize);
        for (i, &expected) in vals.iter().enumerate() {
            let bit_start = i * bw as usize;
            let mut got = 0u64;
            for b in 0..bw as usize {
                let byte = packed[(bit_start + b) / 8];
                let bit = (byte >> ((bit_start + b) % 8)) & 1;
                got |= u64::from(bit) << b;
            }
            assert_eq!(got, expected, "u64 unpack mismatch at bw={bw} idx={i}");
        }
    }
}

#[tokio::test]
async fn parquet_v2_list_and_diff_round_trip_readable_by_parquet_crate() {
    // Exercise both low-cardinality dictionary MD5 and high-entropy plain MD5,
    // NULL timestamps (LAST_MODIFIED_NULL), pre-1970 negative timestamps,
    // folder rows, multipart ETags, raw etag_other, and custom storage classes.
    let mut page = ObjectPage::with_capacity(6, 128);
    page.push_columns_with_md5(
        "a/zero.bin",
        0,
        1_700_000_000_000,
        [0x11; 16],
        0,
        true,
        storage_class_code("STANDARD"),
        0,
        None,
        None,
    );
    page.push_columns_with_md5(
        "a/multi.bin",
        123_456,
        crate::core::LAST_MODIFIED_NULL, // NULL timestamp sentinel
        [0x22; 16],
        7,
        true,
        storage_class_code("GLACIER"),
        0,
        None,
        None,
    );
    let sc_custom = storage_class_code("CUSTOM_TIER");
    let custom_row = page.len();
    page.push_columns_with_md5(
        "b/custom.bin",
        42,
        -86_400_001, // 1969-12-30T23:59:59.999Z preserved losslessly
        [0; 16],
        0,
        false,
        sc_custom,
        0,
        Some("non-md5-custom-etag"),
        None,
    );
    if sc_custom == crate::core::OTHER_STORAGE_CLASS {
        page.storage_class_other
            .get_or_insert_with(Default::default)
            .push(custom_row, "CUSTOM_TIER");
    }

    page.push_common_prefix("c/dir/");

    let mut buf: Vec<u8> = Vec::new();
    let mut writer = default_parquet_writer(&mut buf, Layout::List);
    writer.write_list_page(page).await.unwrap();
    writer.close().await.unwrap();

    let reader = SerializedFileReader::new(Bytes::from(buf)).unwrap();
    let rows: Vec<_> = reader
        .get_row_iter(None)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0].get_string(0).unwrap(), "a/zero.bin");
    assert_eq!(rows[0].get_ulong(1).unwrap(), 0);
    assert_eq!(rows[0].get_timestamp_millis(2).unwrap(), 1_700_000_000_000);
    assert_eq!(rows[0].get_string(6).unwrap(), "STANDARD");

    assert_eq!(rows[1].get_string(0).unwrap(), "a/multi.bin");
    assert_eq!(rows[1].get_ulong(1).unwrap(), 123_456);
    assert!(
        rows[1].get_timestamp_millis(2).is_err(),
        "LAST_MODIFIED_NULL sentinel must decode as NULL"
    );
    assert_eq!(rows[1].get_ushort(4).unwrap(), 7);
    assert_eq!(rows[1].get_string(6).unwrap(), "GLACIER");

    assert_eq!(rows[2].get_string(0).unwrap(), "b/custom.bin");
    assert_eq!(rows[2].get_timestamp_millis(2).unwrap(), -86_400_001);
    assert_eq!(rows[2].get_string(5).unwrap(), "non-md5-custom-etag");
    assert_eq!(rows[2].get_string(6).unwrap(), "CUSTOM_TIER");

    assert_eq!(rows[3].get_string(0).unwrap(), "c/dir/");
    assert_eq!(rows[3].get_ulong(1).unwrap(), 0);
    assert!(rows[3].get_timestamp_millis(2).is_err());

    // Also test high-entropy random MD5 path (> 4 KiB raw, > 64 distinct values) uses Plain + Uncompressed.
    let mut big = ObjectPage::with_capacity(400, 8192);
    let splitmix64 = |mut x: u64| -> u64 {
        x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ (x >> 31)
    };
    for i in 0..400u64 {
        let mut md5 = [0u8; 16];
        md5[..8].copy_from_slice(&splitmix64(i * 2 + 1).to_le_bytes());
        md5[8..].copy_from_slice(&splitmix64(i * 2 + 2).to_le_bytes());
        big.push_columns_with_md5(
            &format!("k/{i:05}"),
            i * 100,
            1_700_000_000_000 + i as i64,
            md5,
            0,
            true,
            0,
            0,
            None,
            None,
        );
    }
    let cancelled = AtomicBool::new(false);
    let rg = encode_list_row_group(
        vec![big],
        Layout::List,
        CompressionConfig::zstd(3),
        &cancelled,
    )
    .unwrap();
    assert_eq!(rg.num_rows, 400);
    // Column 3 is `etag_md5`: high-entropy random MD5 must choose Plain + Uncompressed.
    assert_eq!(rg.chunks[3].meta.codec, CompressionCodec::Uncompressed);
    assert!(rg.chunks[3].meta.rel_dict_page_offset.is_none());
}

#[test]
fn zstd_compress_into_safe_roundtrip_and_sparse_strings() {
    let mut dst = vec![0xAA; 16];
    let payload = b"s3tl-parquet-v2-zstd-safe-writebuf-".repeat(64);
    zstd_compress_into(3, &payload, &mut dst).unwrap();
    let decoded = zstd::bulk::decompress(&dst, payload.len() * 2).unwrap();
    assert_eq!(decoded, payload);

    // Reuse the same Vec across a smaller payload to ensure clear + set_len is exact.
    zstd_compress_into(3, b"", &mut dst).unwrap();
    assert_eq!(zstd::bulk::decompress(&dst, 64).unwrap(), b"");

    // Sparse string column with mixed empty string, non-empty string, and nulls.
    let mut arena = crate::core::SparseStringArena::default();
    arena.push(1, "");
    arena.push(4, "custom-etag-value");
    let chunk = encode_sparse_string_column(
        &columns_for(Layout::List)[5],
        CompressionConfig::zstd(3),
        [(6usize, Some(&arena))],
        6,
    )
    .unwrap();
    assert_eq!(chunk.meta.num_values, 6);
    assert!(
        chunk.meta.encodings.contains(&Encoding::Rle),
        "nullable column with definition levels must list Encoding::Rle in chunk metadata"
    );

    // Multi-slice streaming Zstd must decode identically to concatenated slices.
    let s1 = b"first-slice-prefix-lens-".repeat(128);
    let s2 = b"second-slice-suffix-lens-".repeat(128);
    let s3 = b"third-slice-suffix-bytes-".repeat(256);
    let total = s1.len() + s2.len() + s3.len();
    let mut streamed = Vec::new();
    zstd_compress_slices_into(1, &[&s1, &s2, &s3], total, &mut streamed).unwrap();
    let decoded = zstd::bulk::decompress(&streamed, total * 2).unwrap();
    let mut expected = Vec::with_capacity(total);
    expected.extend_from_slice(&s1);
    expected.extend_from_slice(&s2);
    expected.extend_from_slice(&s3);
    assert_eq!(decoded, expected);

    // When data page is incompressible and there is no dictionary page, chunk codec must be Uncompressed.
    let mut incompressible = Vec::with_capacity(64);
    let mut x: u64 = 0x1234_5678_9abc_def0;
    for _ in 0..8 {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        incompressible.extend_from_slice(&x.to_le_bytes());
    }
    let raw_chunk = finalize_column_chunk(
        &columns_for(Layout::List)[0],
        CompressionConfig::zstd(1),
        None,
        Vec::new(),
        incompressible,
        Encoding::Plain,
        1,
        0,
        None,
        None,
    )
    .unwrap();
    assert_eq!(
        raw_chunk.meta.codec,
        CompressionCodec::Uncompressed,
        "incompressible fallback chunk must report Uncompressed in column metadata"
    );

    // Empty slice list must produce a valid empty Zstd frame (not garbage or error).
    let mut empty_zstd = Vec::new();
    zstd_compress_slices_into(1, &[], 0, &mut empty_zstd).unwrap();
    assert_eq!(zstd::bulk::decompress(&empty_zstd, 64).unwrap(), b"");

    // Tiny dictionary + tiny values (<= 64B each, e.g. constant `storage_class`)
    // must skip Zstd and emit CompressionCodec::Uncompressed.
    let mut tiny_dict = Vec::new();
    tiny_dict.extend_from_slice(&(8u32).to_le_bytes());
    tiny_dict.extend_from_slice(b"STANDARD");
    let tiny_chunk = finalize_column_chunk(
        &columns_for(Layout::List)[3],
        CompressionConfig::zstd(1),
        Some((tiny_dict, 1)),
        Vec::new(),
        vec![0u8, 0x02, 0x00],
        Encoding::RleDictionary,
        1,
        0,
        None,
        None,
    )
    .unwrap();
    assert_eq!(
        tiny_chunk.meta.codec,
        CompressionCodec::Uncompressed,
        "tiny <=64B dict+values chunk must skip Zstd and report Uncompressed"
    );
}

#[tokio::test]
async fn differential_oracle_parquet_v2_list_versions_and_diff_across_40_seeds() {
    use crate::core::{DiffColumnBatch, ObjectPage};
    use bytes::Bytes;
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::record::RowAccessor;

    let splitmix = |s: &mut u64| -> u64 {
        *s = s.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = *s;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };

    let row_counts = [0usize, 1, 2, 7, 16, 63, 128, 129, 257, 300];
    let storage_classes = ["STANDARD", "GLACIER", "DEEP_ARCHIVE", "CUSTOM_CLASS_A", ""];

    for seed_idx in 0..40u64 {
        let mut rng = 0xD1FF_0000_0000_0001u64 ^ seed_idx.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let n = row_counts[(seed_idx as usize) % row_counts.len()];
        let is_versions = seed_idx % 3 == 1;
        let layout = if is_versions {
            Layout::ListVersions
        } else {
            Layout::List
        };

        let mut page = ObjectPage::with_capacity(n, n * 24);
        page.versioned = is_versions;
        let mut expected_keys = Vec::with_capacity(n);
        let mut expected_sizes = Vec::with_capacity(n);
        let mut expected_lms = Vec::with_capacity(n);
        let mut expected_md5s = Vec::with_capacity(n);
        let mut expected_parts = Vec::with_capacity(n);
        let mut expected_others = Vec::with_capacity(n);

        for i in 0..n {
            let kind = splitmix(&mut rng) % 6;
            let key = if kind == 5 {
                format!("dir/utf8-中文-{seed_idx}-{i:04}/file")
            } else {
                format!("p{:02}/k-{i:05}", splitmix(&mut rng) % 8)
            };
            if !is_versions && kind == 0 {
                let folder = format!("{key}/");
                page.push_common_prefix(&folder);
                expected_keys.push(folder);
                expected_sizes.push(0u64);
                expected_lms.push(None);
                expected_md5s.push(None);
                expected_parts.push(0u16);
                expected_others.push(None);
                continue;
            }
            let size = match splitmix(&mut rng) % 4 {
                0 => 0,
                1 => u64::MAX / 4,
                _ => splitmix(&mut rng) % 10_000_000,
            };
            let lm = match splitmix(&mut rng) % 5 {
                0 => crate::core::LAST_MODIFIED_NULL,
                1 => -((splitmix(&mut rng) % 10_000_000) as i64) - 1,
                2 => 0i64,
                _ => (1_700_000_000_000 + (splitmix(&mut rng) % 10_000_000)) as i64,
            };
            let (exp_md5, exp_parts, exp_other) = match splitmix(&mut rng) % 5 {
                0 => (Some([0u8; 16]), 0u16, None),
                1 => {
                    let mut md5 = [0u8; 16];
                    md5[..8].copy_from_slice(&splitmix(&mut rng).to_le_bytes());
                    md5[8..].copy_from_slice(&splitmix(&mut rng).to_le_bytes());
                    let parts = ((splitmix(&mut rng) % 500) + 1) as u16;
                    (Some(md5), parts, None)
                }
                2 => {
                    let o = format!("opaque-etag-{seed_idx}-{i}");
                    (None, 0u16, Some(o))
                }
                3 => (None, 0u16, None),
                _ => {
                    let mut md5 = [((seed_idx + i as u64) & 0xFF) as u8; 16];
                    if md5 == [0; 16] {
                        md5[0] = 1;
                    }
                    (Some(md5), 0u16, None)
                }
            };
            let sc = storage_classes[(splitmix(&mut rng) as usize) % storage_classes.len()];
            let sc_code = if sc.is_empty() {
                0
            } else {
                storage_class_code(sc)
            };
            let mut rf = 0u8;
            let version_id = if is_versions {
                let is_dm = splitmix(&mut rng) % 4 == 0;
                if i % 2 == 0 {
                    rf |= ROW_FLAG_LATEST;
                }
                if is_dm {
                    rf |= ROW_FLAG_DELETE_MARKER;
                }
                Some(format!("v-{i}"))
            } else {
                None
            };
            page.push_columns_with_md5(
                &key,
                size,
                lm,
                exp_md5.unwrap_or([0; 16]),
                exp_parts,
                exp_md5.is_some(),
                sc_code,
                rf,
                exp_other.as_deref(),
                version_id.as_deref(),
            );
            expected_keys.push(key);
            expected_sizes.push(size);
            expected_lms.push((lm != crate::core::LAST_MODIFIED_NULL).then_some(lm));
            expected_md5s.push(exp_md5);
            expected_parts.push(exp_parts);
            expected_others.push(exp_other);
        }

        let mut buf: Vec<u8> = Vec::new();
        let mut writer = default_parquet_writer(&mut buf, layout);
        if n > 0 {
            writer.write_list_page(page).await.unwrap();
        }
        writer.close().await.unwrap();
        let reader = SerializedFileReader::new(Bytes::from(buf)).unwrap();
        assert_eq!(reader.metadata().file_metadata().num_rows() as usize, n);
        let rows: Vec<_> = reader
            .get_row_iter(None)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), n);
        for i in 0..n {
            assert_eq!(rows[i].get_string(0).unwrap(), &expected_keys[i]);
            assert_eq!(rows[i].get_ulong(1).unwrap(), expected_sizes[i]);
            assert_eq!(rows[i].get_timestamp_millis(2).ok(), expected_lms[i]);
            assert_eq!(
                rows[i].get_bytes(3).ok().map(|b| b.data()),
                expected_md5s[i].as_ref().map(|m| m.as_slice())
            );
            assert_eq!(rows[i].get_ushort(4).unwrap(), expected_parts[i]);
            assert_eq!(rows[i].get_string(5).ok().cloned(), expected_others[i]);
        }

        // Also verify DiffColumnBatch round-trip for every 4th seed.
        if seed_idx % 4 == 2 && n > 0 {
            let mut lp = ObjectPage::with_capacity(n, n * 16);
            let mut rp = ObjectPage::with_capacity(n, n * 16);
            let mut diff = DiffColumnBatch::with_capacity_for(n, n * 16, true);
            let mut statuses = Vec::with_capacity(n);
            for i in 0..n {
                let k = format!("dk-{i:05}");
                lp.push_columns_with_md5(
                    &k,
                    (i as u64) * 10,
                    1_700_000_000_000 + i as i64,
                    [0x11; 16],
                    0,
                    true,
                    0,
                    0,
                    None,
                    None,
                );
                rp.push_columns_with_md5(
                    &k,
                    (i as u64) * 20,
                    crate::core::LAST_MODIFIED_NULL,
                    [0x22; 16],
                    2,
                    true,
                    0,
                    0,
                    None,
                    None,
                );
                match splitmix(&mut rng) % 3 {
                    0 => {
                        diff.push_left_only(&lp, i, &k);
                        statuses.push("left_only");
                    }
                    1 => {
                        diff.push_right_only(&rp, i, &k);
                        statuses.push("right_only");
                    }
                    _ => {
                        diff.push_changed(&lp, i, &rp, i, &k);
                        statuses.push("changed");
                    }
                }
            }
            let mut dbuf: Vec<u8> = Vec::new();
            let mut dw = default_parquet_writer(&mut dbuf, Layout::Diff);
            dw.write_diff_batch(diff).await.unwrap();
            dw.close().await.unwrap();
            let dr = SerializedFileReader::new(Bytes::from(dbuf)).unwrap();
            let drows: Vec<_> = dr.get_row_iter(None).unwrap().map(|r| r.unwrap()).collect();
            assert_eq!(drows.len(), n);
            for (i, &st) in statuses.iter().enumerate() {
                assert_eq!(drows[i].get_string(0).unwrap(), &format!("dk-{i:05}"));
                assert_eq!(drows[i].get_string(1).unwrap(), st);
            }
        }
    }
}

#[tokio::test]
async fn list_and_diff_emit_honest_sorting_columns_statistics_and_logical_types() {
    use parquet::basic::LogicalType;
    use parquet::file::metadata::SortingColumn;
    use parquet::file::statistics::Statistics;

    // 1. Sorted `list` Row Group emits `sorting_columns = [key ASC]`, Statistics, and LogicalTypes.
    let mut sorted_page = ObjectPage::with_capacity(3, 48);
    for (k, sz) in [("a/01", 10u64), ("a/02", 20), ("b/01", 30)] {
        sorted_page.push_columns_with_md5(
            k,
            sz,
            1_700_000_000_000,
            [0xAB; 16],
            0,
            true,
            0,
            0,
            None,
            None,
        );
    }
    let mut list_buf = Vec::new();
    let mut w = default_parquet_writer(&mut list_buf, Layout::List);
    w.write_list_page(sorted_page).await.unwrap();
    w.close().await.unwrap();

    let reader = SerializedFileReader::new(Bytes::from(list_buf)).unwrap();
    let meta = reader.metadata();
    let schema = meta.file_metadata().schema_descr();
    assert_eq!(
        schema.column(0).logical_type_ref(),
        Some(&LogicalType::String)
    );
    assert_eq!(
        schema.column(1).logical_type_ref(),
        Some(&LogicalType::integer(64, false))
    );
    assert!(matches!(
        schema.column(2).logical_type_ref(),
        Some(LogicalType::Timestamp(ts)) if ts.is_adjusted_to_u_t_c
    ));

    let rg = meta.row_group(0);
    assert_eq!(
        rg.sorting_columns(),
        Some(&vec![SortingColumn {
            column_idx: 0,
            descending: false,
            nulls_first: false,
        }])
    );
    match rg.column(0).statistics().expect("key statistics") {
        Statistics::ByteArray(st) => {
            assert_eq!(st.min_bytes_opt(), Some(b"a/01".as_slice()));
            assert_eq!(st.max_bytes_opt(), Some(b"b/01".as_slice()));
        }
        other => panic!("unexpected key stats: {other:?}"),
    }

    // 2. Unsorted `list` Row Group (e.g. S3 Express / non-lexicographical store)
    //    MUST honestly omit `sorting_columns` while keeping exact min/max Statistics.
    let mut unsorted_page = ObjectPage::with_capacity(3, 48);
    for (k, sz) in [("z/last", 10u64), ("a/first", 20), ("m/mid", 30)] {
        unsorted_page.push_columns_with_md5(
            k,
            sz,
            1_700_000_000_000,
            [0xCD; 16],
            0,
            true,
            0,
            0,
            None,
            None,
        );
    }
    let mut unsorted_buf = Vec::new();
    let mut uw = default_parquet_writer(&mut unsorted_buf, Layout::List);
    uw.write_list_page(unsorted_page).await.unwrap();
    uw.close().await.unwrap();

    let ureader = SerializedFileReader::new(Bytes::from(unsorted_buf)).unwrap();
    let urg = ureader.metadata().row_group(0);
    assert_eq!(
        urg.sorting_columns(),
        None,
        "unsorted Row Group must NOT fabricate sorting_columns"
    );
    match urg.column(0).statistics().expect("unsorted key statistics") {
        Statistics::ByteArray(st) => {
            assert_eq!(st.min_bytes_opt(), Some(b"a/first".as_slice()));
            assert_eq!(st.max_bytes_opt(), Some(b"z/last".as_slice()));
        }
        other => panic!("unexpected unsorted key stats: {other:?}"),
    }

    // 3. `diff` Row Group continues emitting `sorting_columns = [key ASC]`.
    let mut lp = ObjectPage::with_capacity(2, 32);
    let mut rp = ObjectPage::with_capacity(2, 32);
    lp.push_columns_with_md5(
        "k1",
        1,
        1_700_000_000_000,
        [1; 16],
        0,
        true,
        0,
        0,
        None,
        None,
    );
    rp.push_columns_with_md5(
        "k2",
        2,
        1_700_000_000_001,
        [2; 16],
        0,
        true,
        0,
        0,
        None,
        None,
    );
    let mut diff = DiffColumnBatch::with_capacity_for(2, 32, true);
    diff.push_left_only(&lp, 0, "k1");
    diff.push_right_only(&rp, 0, "k2");
    let mut diff_buf = Vec::new();
    let mut dw = default_parquet_writer(&mut diff_buf, Layout::Diff);
    dw.write_diff_batch(diff).await.unwrap();
    dw.close().await.unwrap();
    let dreader = SerializedFileReader::new(Bytes::from(diff_buf)).unwrap();
    assert_eq!(
        dreader.metadata().row_group(0).sorting_columns(),
        Some(&vec![SortingColumn {
            column_idx: 0,
            descending: false,
            nulls_first: false,
        }])
    );
}

#[tokio::test]
async fn parquet_v5_page_index_and_all_column_statistics_verified_by_arrow_reader() {
    use parquet::basic::BoundaryOrder as ParquetBoundaryOrder;
    use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
    use parquet::file::page_index::column_index::ColumnIndexMetaData;

    // Build 40,000 rows (> 2 × PAGE_INDEX_ROWS = 32,768 -> 3 pages on key/size/lm)
    // with varied sizes, timestamps, MD5s, multipart counts, etag_other, and storage classes.
    let total_rows = 40_000usize;
    let mut list_buf = Vec::new();
    let mut w = default_parquet_writer(&mut list_buf, Layout::List);
    for chunk_start in (0..total_rows).step_by(1_000) {
        let mut page = ObjectPage::with_capacity(1_000, 32_000);
        for i in chunk_start..(chunk_start + 1_000).min(total_rows) {
            let key = format!("lake/dt=2026-01-{:02}/obj-{i:06}.parquet", (i % 28) + 1);
            let mut md5 = [0u8; 16];
            md5[0] = ((i >> 8) & 0xFF) as u8;
            md5[1] = (i & 0xFF) as u8;
            md5[15] = 0x5A;
            let parts = if i % 100 == 0 { 4u16 } else { 0u16 };
            let etag_other = (i % 500 == 0).then(|| format!("custom-etag-{i}"));
            let lm = if i % 250 == 0 {
                LAST_MODIFIED_NULL
            } else {
                1_700_000_000_000 + (i as i64) * 1_000
            };
            page.push_columns_with_md5(
                &key,
                (i as u64 + 1) * 1024,
                lm,
                md5,
                parts,
                true,
                storage_class_code("STANDARD"),
                0,
                etag_other.as_deref(),
                None,
            );
        }
        w.write_list_page(page).await.unwrap();
    }
    w.close().await.unwrap();

    let raw = Bytes::from(list_buf);
    // Verify Arrow ParquetMetaDataReader parses ColumnIndex + OffsetIndex natively!
    let meta = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&raw)
        .expect("Arrow reader must parse v5 Parquet metadata + Page Index");

    assert_eq!(
        meta.file_metadata().created_by(),
        Some(concat!("s3tl version ", env!("CARGO_PKG_VERSION")))
    );
    let kv = meta.file_metadata().key_value_metadata().unwrap();
    assert!(
        kv.iter()
            .any(|e| e.key == "s3tl.schema" && e.value.as_deref() == Some("s3tl.list/3")),
        "expected s3tl.list/3 schema tag, got {kv:?}"
    );

    let rg = meta.row_group(0);
    assert_eq!(rg.num_rows(), total_rows as i64);

    // Every single column in the Row Group MUST carry Statistics and Page Index offsets!
    for col_idx in 0..rg.num_columns() {
        let col = rg.column(col_idx);
        assert!(
            col.statistics().is_some(),
            "column {col_idx} ({}) missing Statistics",
            col.column_descr().name()
        );
        assert!(
            col.column_index_offset().is_some() && col.column_index_length().is_some(),
            "column {col_idx} ({}) missing column_index_offset",
            col.column_descr().name()
        );
        assert!(
            col.offset_index_offset().is_some() && col.offset_index_length().is_some(),
            "column {col_idx} ({}) missing offset_index_offset",
            col.column_descr().name()
        );
    }

    let page_index = meta.page_index().expect("parsed Page Index");
    assert!(page_index.has_column_indexes());
    assert!(page_index.has_offset_indexes());
    let expected_pages = total_rows.div_ceil(PAGE_INDEX_ROWS);
    assert!(expected_pages >= 3);

    // Verify key (col 0), size (col 1), last_modified (col 2) have multi-page indexes.
    for col_idx in [0usize, 1, 2] {
        let off = page_index
            .offset_index(0, col_idx)
            .expect("offset index for col");
        assert_eq!(
            off.page_locations().len(),
            expected_pages,
            "col {col_idx} should have {expected_pages} pages"
        );
        assert_eq!(off.page_locations()[0].first_row_index, 0);
        assert_eq!(
            off.page_locations()[1].first_row_index,
            PAGE_INDEX_ROWS as i64
        );
    }

    match page_index.column_index(0, 0).expect("key column index") {
        ColumnIndexMetaData::BYTE_ARRAY(idx) => {
            assert_eq!(idx.num_pages(), expected_pages as u64);
        }
        other => panic!("expected BYTE_ARRAY ColumnIndex for key, got {other:?}"),
    }

    // Also verify strictly sorted keys produce BoundaryOrder::ASCENDING!
    let mut sorted_buf = Vec::new();
    let mut sw = default_parquet_writer(&mut sorted_buf, Layout::List);
    for chunk_start in (0..20_000usize).step_by(1_000) {
        let mut page = ObjectPage::with_capacity(1_000, 20_000);
        for i in chunk_start..chunk_start + 1_000 {
            let key = format!("k/{i:08}");
            page.push_columns_with_md5(
                &key,
                i as u64,
                1_700_000_000_000 + i as i64,
                [0x11; 16],
                0,
                true,
                storage_class_code("STANDARD"),
                0,
                None,
                None,
            );
        }
        sw.write_list_page(page).await.unwrap();
    }
    sw.close().await.unwrap();
    let sorted_raw = Bytes::from(sorted_buf);
    let smeta = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&sorted_raw)
        .unwrap();
    let key_ci = smeta
        .page_index()
        .expect("sorted page index")
        .column_index(0, 0)
        .expect("sorted key column index");
    assert_eq!(
        key_ci.get_boundary_order(),
        Some(ParquetBoundaryOrder::ASCENDING)
    );
    match key_ci {
        ColumnIndexMetaData::BYTE_ARRAY(idx) => {
            assert_eq!(idx.num_pages(), 2);
            assert_eq!(idx.min_value(0), Some(b"k/00000000".as_slice()));
            assert_eq!(idx.max_value(0), Some(b"k/00016383".as_slice()));
            assert_eq!(idx.min_value(1), Some(b"k/00016384".as_slice()));
            assert_eq!(idx.max_value(1), Some(b"k/00019999".as_slice()));
        }
        other => panic!("expected BYTE_ARRAY ColumnIndex, got {other:?}"),
    }

    // Verify full data readback of multi-page file matches every row!
    let reader = SerializedFileReader::new(sorted_raw).unwrap();
    let mut count = 0usize;
    for row_res in reader.get_row_iter(None).unwrap() {
        let row = row_res.unwrap();
        assert_eq!(row.get_string(0).unwrap(), &format!("k/{count:08}"));
        assert_eq!(row.get_ulong(1).unwrap(), count as u64);
        count += 1;
    }
    assert_eq!(count, 20_000);

    // Verify Diff layout also has Statistics + Page Index on ALL 12 columns.
    let mut lp = ObjectPage::with_capacity(2, 32);
    let mut rp = ObjectPage::with_capacity(2, 32);
    lp.push_columns_with_md5(
        "a",
        10,
        1_700_000_000_000,
        [1; 16],
        2,
        true,
        1,
        0,
        Some("lo"),
        None,
    );
    rp.push_columns_with_md5(
        "b",
        20,
        1_700_000_000_001,
        [2; 16],
        3,
        true,
        1,
        0,
        Some("ro"),
        None,
    );
    let mut diff = DiffColumnBatch::with_capacity_for(2, 32, true);
    diff.push_left_only(&lp, 0, "a");
    diff.push_right_only(&rp, 0, "b");
    let mut diff_buf = Vec::new();
    let mut dw = default_parquet_writer(&mut diff_buf, Layout::Diff);
    dw.write_diff_batch(diff).await.unwrap();
    dw.close().await.unwrap();
    let diff_raw = Bytes::from(diff_buf);
    let dmeta = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&diff_raw)
        .unwrap();
    let drg = dmeta.row_group(0);
    for col_idx in 0..drg.num_columns() {
        let col = drg.column(col_idx);
        assert!(
            col.statistics().is_some(),
            "diff col {col_idx} ({}) missing statistics",
            col.column_descr().name()
        );
        assert!(
            col.column_index_offset().is_some() && col.offset_index_offset().is_some(),
            "diff col {col_idx} ({}) missing Page Index",
            col.column_descr().name()
        );
    }
}

#[tokio::test]
async fn parquet_v5_mixed_all_null_pages_decode_cleanly_across_list_versions_and_diff() {
    use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
    use parquet::basic::Encoding as ParquetEncoding;
    use parquet::column::page::Page;
    use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
    use parquet::file::reader::{FileReader, SerializedFileReader};

    let verify_file = |raw: Bytes, expected_rows: usize, label: &str| {
        let meta = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&raw)
            .unwrap_or_else(|e| panic!("{label}: metadata + Page Index parse failed: {e}"));
        assert_eq!(
            meta.file_metadata().num_rows() as usize,
            expected_rows,
            "{label}: num_rows"
        );

        // Verify EVERY DataPageV2 with DELTA_BINARY_PACKED has a non-empty valid header
        // (prevents Apache Parquet C++ / pyarrow `InitHeader EOF` on all-null 16,384-row pages).
        let file_reader = SerializedFileReader::new(raw.clone())
            .unwrap_or_else(|e| panic!("{label}: SerializedFileReader failed: {e}"));
        for rg_idx in 0..file_reader.num_row_groups() {
            let rg_reader = file_reader.get_row_group(rg_idx).unwrap();
            for col_idx in 0..rg_reader.num_columns() {
                let mut page_reader = rg_reader.get_column_page_reader(col_idx).unwrap();
                while let Some(page) = page_reader.get_next_page().unwrap() {
                    if let Page::DataPageV2 {
                        buf,
                        encoding,
                        def_levels_byte_len,
                        rep_levels_byte_len,
                        num_values,
                        num_nulls,
                        ..
                    } = page
                    {
                        if encoding == ParquetEncoding::DELTA_BINARY_PACKED {
                            let val_offset = (rep_levels_byte_len + def_levels_byte_len) as usize;
                            let val_bytes = &buf.as_ref()[val_offset..];
                            assert!(
                                val_bytes.len() >= 5,
                                "{label}: rg={rg_idx} col={col_idx} DELTA_BINARY_PACKED page has {} value bytes (num_values={num_values}, num_nulls={num_nulls}); InitHeader would hit EOF",
                                val_bytes.len()
                            );
                            // Parse DELTA_BINARY_PACKED header: block_size=128, miniblocks=4, total_value_count == non_null.
                            let read_uleb = |slice: &[u8], pos: &mut usize| -> u64 {
                                let mut val = 0u64;
                                let mut shift = 0u32;
                                loop {
                                    let b = slice[*pos];
                                    *pos += 1;
                                    val |= u64::from(b & 0x7f) << shift;
                                    if b & 0x80 == 0 {
                                        return val;
                                    }
                                    shift += 7;
                                }
                            };
                            let mut pos = 0usize;
                            let block_size = read_uleb(val_bytes, &mut pos);
                            let miniblocks = read_uleb(val_bytes, &mut pos);
                            let total_count = read_uleb(val_bytes, &mut pos);
                            assert_eq!(block_size, 128, "{label}: block_size");
                            assert_eq!(miniblocks, 4, "{label}: miniblocks");
                            assert_eq!(
                                total_count as u32,
                                num_values - num_nulls,
                                "{label}: DELTA_BINARY_PACKED total_value_count must equal non-null count"
                            );
                        }
                    }
                }
            }
        }

        // Full Arrow decode across every column and row with Page Index enabled.
        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            raw,
            ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required),
        )
        .unwrap_or_else(|e| panic!("{label}: Arrow reader builder failed: {e}"));
        let reader = builder.build().unwrap();
        let mut decoded = 0usize;
        for batch in reader {
            let b = batch.unwrap_or_else(|e| panic!("{label}: batch decode failed: {e}"));
            decoded += b.num_rows();
        }
        assert_eq!(decoded, expected_rows, "{label}: decoded row count");
    };

    // 1. `list` with 38,000 rows:
    //    - Case A: Page 0 (0..16,384) all-NULL last_modified, Page 1 mixed, Page 2 all-NULL.
    //    - Case B: Page 0 non-null, Page 1 (16,384..32,768) all-NULL, Page 2 non-null.
    for (case_label, null_pattern) in [("list_null_first_and_last", 0u8), ("list_null_middle", 1u8)]
    {
        let total = 38_000usize;
        let mut buf = Vec::new();
        let mut w = default_parquet_writer(&mut buf, Layout::List);
        for chunk_start in (0..total).step_by(1_000) {
            let mut page = ObjectPage::with_capacity(1_000, 32_000);
            for i in chunk_start..(chunk_start + 1_000).min(total) {
                let key = format!("k/{i:06}");
                let is_null_lm = match null_pattern {
                    0 => !(16_384..32_768).contains(&i) || (i % 7 == 0),
                    _ => (16_384..32_768).contains(&i),
                };
                let lm = if is_null_lm {
                    LAST_MODIFIED_NULL
                } else {
                    1_700_000_000_000 + (i as i64) * 10
                };
                page.push_columns_with_md5(
                    &key,
                    i as u64,
                    lm,
                    [0xAB; 16],
                    0,
                    true,
                    storage_class_code("STANDARD"),
                    0,
                    None,
                    None,
                );
            }
            w.write_list_page(page).await.unwrap();
        }
        w.close().await.unwrap();
        verify_file(Bytes::from(buf), total, case_label);
    }

    // 2. `list --versions` with 36,000 rows (all-NULL middle page for last_modified + delete markers).
    {
        let total = 36_000usize;
        let mut buf = Vec::new();
        let mut w = default_parquet_writer(&mut buf, Layout::ListVersions);
        for chunk_start in (0..total).step_by(1_000) {
            let mut page = ObjectPage::with_capacity(1_000, 32_000);
            page.versioned = true;
            for i in chunk_start..(chunk_start + 1_000).min(total) {
                let key = format!("v/{i:06}");
                let is_dm = (16_384..32_768).contains(&i);
                let lm = if is_dm {
                    LAST_MODIFIED_NULL
                } else {
                    1_700_000_000_000 + i as i64
                };
                let flags = if is_dm {
                    crate::core::ROW_FLAG_DELETE_MARKER
                } else {
                    crate::core::ROW_FLAG_LATEST
                };
                page.push_columns_with_md5(
                    &key,
                    if is_dm { 0 } else { i as u64 },
                    lm,
                    if is_dm { [0; 16] } else { [0xCD; 16] },
                    0,
                    !is_dm,
                    if is_dm {
                        0
                    } else {
                        storage_class_code("STANDARD")
                    },
                    flags,
                    None,
                    Some(&format!("vid-{i}")),
                );
            }
            w.write_list_page(page).await.unwrap();
        }
        w.close().await.unwrap();
        verify_file(Bytes::from(buf), total, "list_versions_null_middle");
    }

    // 3. `diff` with 52,000 rows:
    //    - Page 0 (0..16,384): 100% `right_only` -> `left_size` / `left_last_modified` all-NULL
    //    - Page 1 (16,384..32,768): 100% `left_only` -> `right_size` / `right_last_modified` all-NULL
    //    - Page 2 (32,768..49,152): `changed` with partial NULL timestamps
    //    - Page 3 (49,152..52,000): 100% `right_only` -> `left_*` all-NULL again
    {
        let total = 52_000usize;
        let mut lp = ObjectPage::with_capacity(1, 16);
        lp.push_columns_with_md5(
            "x",
            100,
            1_700_000_000_000,
            [1; 16],
            0,
            true,
            1,
            0,
            None,
            None,
        );
        let mut rp = ObjectPage::with_capacity(1, 16);
        rp.push_columns_with_md5(
            "x",
            200,
            1_700_000_000_100,
            [2; 16],
            2,
            true,
            1,
            0,
            None,
            None,
        );
        let mut rp_null_lm = ObjectPage::with_capacity(1, 16);
        rp_null_lm.push_columns_with_md5(
            "x",
            250,
            LAST_MODIFIED_NULL,
            [3; 16],
            0,
            true,
            1,
            0,
            None,
            None,
        );

        let mut buf = Vec::new();
        let mut w = default_parquet_writer(&mut buf, Layout::Diff);
        for chunk_start in (0..total).step_by(2_000) {
            let chunk_end = (chunk_start + 2_000).min(total);
            let mut batch =
                DiffColumnBatch::with_capacity_for(chunk_end - chunk_start, 32_000, true);
            for i in chunk_start..chunk_end {
                let key = format!("d/{i:06}");
                if !(16_384..49_152).contains(&i) {
                    batch.push_right_only(&rp, 0, &key);
                } else if i < 32_768 {
                    batch.push_left_only(&lp, 0, &key);
                } else if i % 5 == 0 {
                    batch.push_changed(&lp, 0, &rp_null_lm, 0, &key);
                } else {
                    batch.push_changed(&lp, 0, &rp, 0, &key);
                }
            }
            w.write_diff_batch(batch).await.unwrap();
        }
        w.close().await.unwrap();
        verify_file(Bytes::from(buf), total, "diff_mixed_all_null_pages");
    }

    // 4. Empty 0-row tables across all three layouts (`list`, `list --versions`, `diff`).
    for (label, layout) in [
        ("empty_list", Layout::List),
        ("empty_list_versions", Layout::ListVersions),
        ("empty_diff", Layout::Diff),
    ] {
        let mut buf = Vec::new();
        let w = default_parquet_writer(&mut buf, layout);
        w.close().await.unwrap();
        verify_file(Bytes::from(buf), 0, label);
    }
}

#[tokio::test]
async fn parquet_v2_u64_size_above_i64_max_roundtrip_and_unsigned_column_index() {
    use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
    use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
    use parquet::file::page_index::column_index::ColumnIndexMetaData;

    let vals: [u64; 5] = [0, 42, i64::MAX as u64, (i64::MAX as u64) + 1, u64::MAX];
    let mut page = ObjectPage::with_capacity(vals.len(), 64);
    for (i, &sz) in vals.iter().enumerate() {
        page.push_columns_with_md5(
            &format!("k{i}"),
            sz,
            1_700_000_000_000,
            [0x11; 16],
            0,
            true,
            storage_class_code("STANDARD"),
            0,
            None,
            None,
        );
    }
    let mut buf = Vec::new();
    let mut w = default_parquet_writer(&mut buf, Layout::List);
    w.write_list_page(page).await.unwrap();
    w.close().await.unwrap();

    let raw = Bytes::from(buf);
    let meta = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&raw)
        .unwrap();
    // Verify unsigned ColumnIndex min/max for size column (index 1).
    let pi = meta.page_index().expect("page index present");
    match pi.column_index(0, 1).expect("size column index") {
        ColumnIndexMetaData::INT64(idx) => {
            assert_eq!(idx.min_value(0).copied().map(|v| v as u64), Some(0));
            assert_eq!(idx.max_value(0).copied().map(|v| v as u64), Some(u64::MAX));
        }
        other => panic!("unexpected size column index variant: {other:?}"),
    }
    // Verify exact u64 values via SerializedFileReader + Arrow reader.
    let reader = SerializedFileReader::new(raw.clone()).unwrap();
    let rows: Vec<_> = reader
        .get_row_iter(None)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(rows.len(), vals.len());
    for (i, &expected) in vals.iter().enumerate() {
        assert_eq!(rows[i].get_ulong(1).unwrap(), expected);
    }
    let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
        raw,
        ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required),
    )
    .unwrap();
    let batches: Vec<_> = builder.build().unwrap().map(|r| r.unwrap()).collect();
    assert_eq!(batches[0].num_rows(), vals.len());
}

#[tokio::test]
async fn parquet_v2_lossless_over_256_custom_storage_classes_and_page_mutations() {
    use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
    use parquet::file::metadata::PageIndexPolicy;

    // Build XML with 300 distinct custom storage classes + STANDARD + absent (null).
    let mut xml = String::from("<ListBucketResult>");
    let mut expected: Vec<Option<String>> = Vec::with_capacity(302);
    for i in 0..300usize {
        let sc = format!("CUSTOM_TIER_V502_{i:04}");
        xml.push_str(&format!(
            "<Contents><Key>k/{i:04}</Key><Size>{i}</Size><StorageClass>{sc}</StorageClass></Contents>"
        ));
        expected.push(Some(sc));
    }
    xml.push_str(
        "<Contents><Key>k/9000</Key><Size>1</Size><StorageClass>STANDARD</StorageClass></Contents>",
    );
    expected.push(Some("STANDARD".to_string()));
    xml.push_str("<Contents><Key>k/9001</Key><Size>2</Size></Contents>");
    expected.push(None);
    xml.push_str("</ListBucketResult>");

    let mut parser = crate::s3::xml::ListV2StreamParser::new(false, Some(1000));
    parser.feed(xml.as_bytes()).unwrap();
    let mut page = parser.finish().unwrap().objects;
    assert_eq!(page.len(), expected.len());

    // Exercise split_off -> compact_copy -> append -> reorder_by to verify all SoA mutations.
    let tail = page.split_off(150);
    let mut tail_compact = tail.compact_copy();
    page.append(&mut tail_compact);
    let rev_order: Vec<usize> = (0..page.len()).rev().collect();
    let reordered = page.reorder_by(&rev_order);
    let restored = reordered.reorder_by(&rev_order);
    for (i, exp) in expected.iter().enumerate() {
        assert_eq!(
            restored.storage_class_name_at(i).as_deref(),
            exp.as_deref(),
            "StorageClass mismatch after page mutations at row {i}"
        );
    }

    // Write to Parquet (>256 distinct classes triggers Encoding::Plain fallback) and read back.
    let mut buf = Vec::new();
    let mut w = default_parquet_writer(&mut buf, Layout::List);
    w.write_list_page(restored).await.unwrap();
    w.close().await.unwrap();

    let raw = Bytes::from(buf);
    let reader = SerializedFileReader::new(raw.clone()).unwrap();
    let rows: Vec<_> = reader
        .get_row_iter(None)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(rows.len(), expected.len());
    for (i, exp) in expected.iter().enumerate() {
        let got = rows[i].get_string(6).ok().map(String::as_str);
        assert_eq!(got, exp.as_deref(), "row {i} StorageClass mismatch");
    }
    let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
        raw,
        ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required),
    )
    .unwrap();
    let batches: Vec<_> = builder.build().unwrap().map(|r| r.unwrap()).collect();
    assert_eq!(batches[0].num_rows(), expected.len());
}
