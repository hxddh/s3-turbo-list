use super::*;
use crate::core::{ObjectProps, S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::RowAccessor;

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
    // NULL timestamps (<= 1970), folder rows, multipart ETags, raw etag_other,
    // and custom storage classes across multi-batch row groups.
    let mut page = ObjectPage::with_capacity(6, 128);
    let mut p0 = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, 0, [0x11; 16]);
    p0.set_etag("\"11111111111111111111111111111111\"");
    p0.set_last_modified_millis(1_700_000_000_000);
    p0.set_storage_class("STANDARD");
    page.push("a/zero.bin", p0);

    let mut p1 = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, 123_456, [0; 16]);
    p1.set_etag("\"22222222222222222222222222222222-7\"");
    p1.set_last_modified_millis(0); // NULL timestamp sentinel
    p1.set_storage_class("GLACIER");
    page.push("a/multi.bin", p1);

    let mut p2 = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, 42, [0; 16]);
    p2.set_etag("\"non-md5-custom-etag\"");
    p2.set_storage_class("CUSTOM_TIER");
    page.push("b/custom.bin", p2);

    page.push_common_prefix("c/dir/");

    let mut buf: Vec<u8> = Vec::new();
    let mut writer = crate::utils::AsyncParquetOutput::new(&mut buf, Layout::List);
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
        "0 sentinel must decode as NULL"
    );
    assert_eq!(rows[1].get_ushort(4).unwrap(), 7);
    assert_eq!(rows[1].get_string(6).unwrap(), "GLACIER");

    assert_eq!(rows[2].get_string(0).unwrap(), "b/custom.bin");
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
        let mut p = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, i * 100, md5);
        p.set_last_modified_millis(1_700_000_000_000 + i);
        big.push(&format!("k/{i:05}"), p);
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
    use crate::core::{
        DiffColumnBatch, ObjectPage, ObjectProps, S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE,
    };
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
            let mut md5 = [0u8; 16];
            let mut props = ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, size, md5);
            let lm = if splitmix(&mut rng) % 3 == 0 {
                0
            } else {
                1_700_000_000_000 + (splitmix(&mut rng) % 10_000_000)
            };
            props.set_last_modified_millis(lm);
            let (exp_md5, exp_parts, exp_other) = match splitmix(&mut rng) % 5 {
                0 => {
                    props.set_etag("\"00000000000000000000000000000000\"");
                    (Some([0u8; 16]), 0u16, None)
                }
                1 => {
                    md5[..8].copy_from_slice(&splitmix(&mut rng).to_le_bytes());
                    md5[8..].copy_from_slice(&splitmix(&mut rng).to_le_bytes());
                    let hex = hex::encode(md5);
                    let parts = ((splitmix(&mut rng) % 500) + 1) as u16;
                    props.set_etag(&format!("\"{hex}-{parts}\""));
                    (Some(md5), parts, None)
                }
                2 => {
                    let o = format!("opaque-etag-{seed_idx}-{i}");
                    props.set_etag(&format!("\"{o}\""));
                    (None, 0u16, Some(o))
                }
                3 => (None, 0u16, None),
                _ => {
                    md5 = [((seed_idx + i as u64) & 0xFF) as u8; 16];
                    if md5 == [0; 16] {
                        md5[0] = 1;
                    }
                    let hex = hex::encode(md5);
                    props.set_etag(&format!("\"{hex}\""));
                    (Some(md5), 0u16, None)
                }
            };
            let sc = storage_classes[(splitmix(&mut rng) as usize) % storage_classes.len()];
            if !sc.is_empty() {
                props.set_storage_class(sc);
            }
            if is_versions {
                let is_dm = splitmix(&mut rng) % 4 == 0;
                props.set_version(Some(format!("v-{i}")), i % 2 == 0, is_dm);
            }
            page.push(&key, props);
            expected_keys.push(key);
            expected_sizes.push(size);
            expected_lms.push((lm != 0).then_some(lm as i64));
            expected_md5s.push(exp_md5);
            expected_parts.push(exp_parts);
            expected_others.push(exp_other);
        }

        let mut buf: Vec<u8> = Vec::new();
        let mut writer = crate::utils::AsyncParquetOutput::new(&mut buf, layout);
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
            let mut diff = DiffColumnBatch::with_capacity(n, n * 16);
            let mut statuses = Vec::with_capacity(n);
            for i in 0..n {
                let k = format!("dk-{i:05}");
                let mut p1 = ObjectProps::new_open(0, (i as u64) * 10, [1; 16]);
                p1.set_etag("\"11111111111111111111111111111111\"");
                p1.set_last_modified_millis(1_700_000_000_000 + i as u64);
                let mut p2 = ObjectProps::new_open(0, (i as u64) * 20, [2; 16]);
                p2.set_etag("\"22222222222222222222222222222222-2\"");
                lp.push(&k, p1);
                rp.push(&k, p2);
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
            let mut dw = crate::utils::AsyncParquetOutput::new(&mut dbuf, Layout::Diff);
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
