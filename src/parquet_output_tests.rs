use super::{AsyncByteSink, AsyncParquetOutput, CompressionConfig, Layout, parse_compression};

fn default_parquet_out<W: AsyncByteSink>(buf_wr: W, layout: Layout) -> AsyncParquetOutput<W> {
    let defaults = crate::config::OutputConfig::default();
    AsyncParquetOutput::with_settings(
        buf_wr,
        layout,
        defaults.row_group_size,
        &defaults.compression,
        defaults.compression_level,
    )
}

#[test]
fn test_parse_compression_uncompressed_and_zstd() {
    assert_eq!(
        parse_compression("uncompressed", 6),
        CompressionConfig::UNCOMPRESSED
    );
    assert_eq!(parse_compression("zstd", 3), CompressionConfig::zstd(3));
    assert_eq!(parse_compression("zstd", 0), CompressionConfig::zstd(1));
    assert_eq!(parse_compression("zstd", 99), CompressionConfig::zstd(1));
    for disabled in ["snappy", "gzip", "lz4", "lz4_raw", "brotli", "unknown"] {
        assert_eq!(
            parse_compression(disabled, 6),
            CompressionConfig::zstd(1),
            "{disabled} must fall back to compiled zstd(1)"
        );
    }
}

#[tokio::test]
async fn test_append_preserves_page_hints_custom_storage_class_delete_markers_and_zero_md5() {
    use crate::core::{ObjectPage, ROW_FLAG_DELETE_MARKER, ROW_FLAG_LATEST, storage_class_code};
    use arrow::array::{Array, AsArray, FixedSizeBinaryArray};
    use arrow::datatypes::TimestampMillisecondType;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let mut src = ObjectPage::with_capacity(3, 64);
    src.versioned = true;
    // Row 0: vendor custom storage class (`COLDLINE`, code >= 12 or overflow) + valid all-zero MD5 ETag.
    let sc_coldline = storage_class_code("COLDLINE");
    src.push_columns_with_md5(
        "k/custom",
        42,
        1_700_000_000_000,
        [0u8; 16],
        0,
        true,
        sc_coldline,
        ROW_FLAG_LATEST,
        None,
        Some("v1"),
    );
    if sc_coldline == crate::core::OTHER_STORAGE_CLASS {
        src.storage_class_other
            .get_or_insert_with(Default::default)
            .push(0, "COLDLINE");
    }

    // Row 1: DeleteMarker with missing storage_class, missing ETag, and NULL last_modified.
    src.push_columns_with_md5(
        "k/deleted",
        0,
        crate::core::LAST_MODIFIED_NULL,
        [0u8; 16],
        0,
        false,
        0,
        ROW_FLAG_DELETE_MARKER,
        None,
        Some("v2"),
    );

    let mut dst = ObjectPage::default();
    dst.append(&mut src);

    let mut buf: Vec<u8> = Vec::new();
    let mut out = default_parquet_out(&mut buf, super::Layout::ListVersions);
    out.write_list_page(dst).await.unwrap();
    out.close().await.unwrap();

    let mut reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(buf))
        .unwrap()
        .build()
        .unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 2);

    let lm = batch
        .column_by_name("last_modified")
        .unwrap()
        .as_primitive::<TimestampMillisecondType>();
    assert!(!lm.is_null(0));
    assert!(
        lm.is_null(1),
        "DeleteMarker with LAST_MODIFIED_NULL must be NULL"
    );

    let md5 = batch
        .column_by_name("etag_md5")
        .unwrap()
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .unwrap();
    assert!(!md5.is_null(0), "all-zero 32-hex MD5 ETag must be non-null");
    assert_eq!(md5.value(0), &[0u8; 16]);
    assert!(md5.is_null(1), "DeleteMarker etag_md5 must be NULL");

    let other = batch
        .column_by_name("etag_other")
        .unwrap()
        .as_string::<i32>();
    assert!(other.is_null(0));
    assert!(other.is_null(1));

    let sc = batch
        .column_by_name("storage_class")
        .unwrap()
        .as_string::<i32>();
    assert!(!sc.is_null(0));
    assert_eq!(sc.value(0), "COLDLINE");
    assert!(sc.is_null(1), "DeleteMarker storage_class must be NULL");

    let is_latest = batch.column_by_name("is_latest").unwrap().as_boolean();
    assert!(is_latest.value(0));
    assert!(!is_latest.value(1));

    let is_dm = batch
        .column_by_name("is_delete_marker")
        .unwrap()
        .as_boolean();
    assert!(!is_dm.value(0));
    assert!(is_dm.value(1));
}

#[tokio::test]
async fn test_native_parquet_v2_high_entropy_and_repeated_etags_roundtrip() {
    use crate::core::ObjectPage;
    use arrow::array::{Array, AsArray, FixedSizeBinaryArray};
    use arrow::datatypes::{TimestampMillisecondType, UInt16Type, UInt64Type};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    // 1. High-entropy random MD5s (> 16 unique in sample -> raw uncompressed PLAIN path).
    let mut page_rand = ObjectPage::with_capacity(512, 512 * 32);
    for i in 0u64..512 {
        let mut md5 = [0u8; 16];
        let lo = i.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let hi = (i ^ 0x517c_c1b7_2722_0a95).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        md5[..8].copy_from_slice(&lo.to_le_bytes());
        md5[8..].copy_from_slice(&hi.to_le_bytes());
        page_rand.push_columns_with_md5(
            &format!("dir/{:04}/obj-{:06}", i / 32, i),
            i * 1024 + 7,
            1_700_000_000_000 + (i as i64) * 13,
            md5,
            (i % 5) as u16,
            true,
            1,
            0,
            None,
            None,
        );
    }
    let mut buf = Vec::new();
    let mut out = default_parquet_out(&mut buf, super::Layout::List);
    out.write_list_page(page_rand).await.unwrap();
    out.close().await.unwrap();

    let mut reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(buf))
        .unwrap()
        .build()
        .unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 512);
    let keys = batch.column_by_name("key").unwrap().as_string::<i32>();
    let sizes = batch
        .column_by_name("size")
        .unwrap()
        .as_primitive::<UInt64Type>();
    let lms = batch
        .column_by_name("last_modified")
        .unwrap()
        .as_primitive::<TimestampMillisecondType>();
    let md5s = batch
        .column_by_name("etag_md5")
        .unwrap()
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .unwrap();
    let parts = batch
        .column_by_name("etag_parts")
        .unwrap()
        .as_primitive::<UInt16Type>();
    let sc = batch
        .column_by_name("storage_class")
        .unwrap()
        .as_string::<i32>();
    for i in 0u64..512 {
        let idx = i as usize;
        assert_eq!(keys.value(idx), format!("dir/{:04}/obj-{:06}", i / 32, i));
        assert_eq!(sizes.value(idx), i * 1024 + 7);
        assert_eq!(lms.value(idx), 1_700_000_000_000 + (i as i64) * 13);
        let mut expected = [0u8; 16];
        expected[..8].copy_from_slice(&i.wrapping_mul(0x9e37_79b9_7f4a_7c15).to_le_bytes());
        expected[8..].copy_from_slice(
            &(i ^ 0x517c_c1b7_2722_0a95)
                .wrapping_mul(0xbf58_476d_1ce4_e5b9)
                .to_le_bytes(),
        );
        assert_eq!(md5s.value(idx), &expected);
        assert_eq!(parts.value(idx), (i % 5) as u16);
        assert_eq!(sc.value(idx), "STANDARD");
    }

    // 2. Repeated constant MD5s (<= 16 unique -> RLE_DICTIONARY path).
    let mut page_rep = ObjectPage::with_capacity(512, 512 * 24);
    let const_md5 = [0xABu8; 16];
    for i in 0u64..512 {
        page_rep.push_columns_with_md5(
            &format!("rep/{i:06}"),
            4096,
            1_700_000_000_000,
            const_md5,
            0,
            true,
            1,
            0,
            None,
            None,
        );
    }
    let mut buf2 = Vec::new();
    let mut out2 = default_parquet_out(&mut buf2, super::Layout::List);
    out2.write_list_page(page_rep).await.unwrap();
    out2.close().await.unwrap();
    assert!(
        buf2.len() < 4096,
        "dictionary-encoded repeated ETags should compress tightly (got {} bytes)",
        buf2.len()
    );
    let mut r2 = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(buf2))
        .unwrap()
        .build()
        .unwrap();
    let b2 = r2.next().unwrap().unwrap();
    assert_eq!(b2.num_rows(), 512);
    let md5s2 = b2
        .column_by_name("etag_md5")
        .unwrap()
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .unwrap();
    for idx in 0..512 {
        assert_eq!(md5s2.value(idx), &const_md5);
    }
}

#[tokio::test]
async fn test_parquet_v2_mixed_rle_literals_builtin_storage_classes_and_key_stats() {
    use crate::core::ObjectPage;
    use arrow::array::AsArray;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::file::statistics::Statistics;

    // Mix non-multiple-of-8 literal runs with >=8 repeated runs across all
    // built-in AWS storage classes + custom storage class + non-monotonic keys.
    let mut page = ObjectPage::with_capacity(64, 64 * 32);
    let sequence: &[(&str, &str)] = &[
        ("z-first", "GLACIER"),
        ("a-01", "STANDARD_IA"),
        ("a-02", "ONEZONE_IA"),
        ("a-03", "INTELLIGENT_TIERING"),
        ("a-04", "DEEP_ARCHIVE"),
        // 10 identical rows -> triggers RLE repeat run immediately after 5 literals!
        ("b-01", "GLACIER_IR"),
        ("b-02", "GLACIER_IR"),
        ("b-03", "GLACIER_IR"),
        ("b-04", "GLACIER_IR"),
        ("b-05", "GLACIER_IR"),
        ("b-06", "GLACIER_IR"),
        ("b-07", "GLACIER_IR"),
        ("b-08", "GLACIER_IR"),
        ("b-09", "GLACIER_IR"),
        ("b-10", "GLACIER_IR"),
        // 3 more distinct literals including custom tier + STANDARD + REDUCED_REDUNDANCY.
        ("c-01", "CUSTOM_ARCHIVE_TIER"),
        ("c-02", "STANDARD"),
        ("c-03", "REDUCED_REDUNDANCY"),
        // 9 identical rows -> triggers another RLE run after 3 literals!
        ("d-01", "EXPRESS_ONEZONE"),
        ("d-02", "EXPRESS_ONEZONE"),
        ("d-03", "EXPRESS_ONEZONE"),
        ("d-04", "EXPRESS_ONEZONE"),
        ("d-05", "EXPRESS_ONEZONE"),
        ("d-06", "EXPRESS_ONEZONE"),
        ("d-07", "EXPRESS_ONEZONE"),
        ("d-08", "EXPRESS_ONEZONE"),
        ("d-09", "EXPRESS_ONEZONE"),
        ("m-last", "OUTPOSTS"),
    ];
    for (idx, (k, sc)) in sequence.iter().enumerate() {
        let sc_id = crate::core::storage_class_code(sc);
        page.push_columns_with_md5(
            k,
            (idx as u64 + 1) * 100,
            1_700_000_000_000 + idx as i64,
            [0u8; 16],
            0,
            false,
            sc_id,
            0,
            None,
            None,
        );
        if sc_id == crate::core::OTHER_STORAGE_CLASS {
            page.storage_class_other
                .get_or_insert_with(Default::default)
                .push(idx, sc);
        }
    }

    let mut buf = Vec::new();
    let mut out = default_parquet_out(&mut buf, super::Layout::List);
    out.write_list_page(page).await.unwrap();
    out.close().await.unwrap();

    let bytes = bytes::Bytes::from(buf);
    // Verify Parquet footer statistics for `key`: min must be "a-01" and max must be "z-first".
    let file_reader = SerializedFileReader::new(bytes.clone()).unwrap();
    let meta = file_reader.metadata();
    assert_eq!(meta.file_metadata().num_rows(), sequence.len() as i64);
    let key_stats = meta.row_group(0).column(0).statistics().unwrap();
    match key_stats {
        Statistics::ByteArray(s) => {
            assert_eq!(s.min_bytes_opt(), Some(b"a-01".as_slice()));
            assert_eq!(s.max_bytes_opt(), Some(b"z-first".as_slice()));
        }
        other => panic!("expected ByteArray stats, got {other:?}"),
    }

    // Verify exact row-by-row roundtrip through Arrow's official Parquet reader.
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
        .unwrap()
        .build()
        .unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), sequence.len());
    let keys = batch.column_by_name("key").unwrap().as_string::<i32>();
    let scs = batch
        .column_by_name("storage_class")
        .unwrap()
        .as_string::<i32>();
    for (idx, (k, sc)) in sequence.iter().enumerate() {
        assert_eq!(keys.value(idx), *k, "key mismatch at row {idx}");
        assert_eq!(
            scs.value(idx),
            *sc,
            "storage_class mismatch at row {idx} (RLE literal/run framing)"
        );
    }

    // Verify zero-dependency `read_parquet_num_rows` matches footer num_rows.
    let dir = tempfile::tempdir().unwrap();
    let file_path = dir.path().join("part-00000.parquet");
    std::fs::write(&file_path, &bytes).unwrap();
    assert_eq!(super::read_parquet_num_rows(&file_path), sequence.len());
    // Truncated/corrupt files must return 0 safely, never panic.
    let bad_path = dir.path().join("bad.parquet");
    std::fs::write(&bad_path, b"PAR1notvalid").unwrap();
    assert_eq!(super::read_parquet_num_rows(&bad_path), 0);
}

#[tokio::test]
async fn write_list_page_rejects_summary_page() {
    let mut page = crate::core::ObjectPage::with_summary_capacity(4, 64);
    page.key_buf_mut().extend_from_slice(b"a/key");
    page.commit_summary_row(42);
    assert!(page.is_summary());

    let mut buf = Vec::new();
    let mut out = default_parquet_out(&mut buf, super::Layout::List);
    let err = out
        .write_list_page(page)
        .await
        .expect_err("summary-only page must be rejected before Parquet encoding");
    assert!(err.contains("summary"), "unexpected error: {err}");
}

#[tokio::test]
async fn parquet_footer_created_by_includes_package_version() {
    use parquet::file::reader::{FileReader, SerializedFileReader};

    let mut page = crate::core::ObjectPage::with_capacity(2, 32);
    page.push_columns_with_md5(
        "a",
        1,
        1_700_000_000_000,
        [0; 16],
        0,
        false,
        1,
        0,
        None,
        None,
    );
    let mut buf = Vec::new();
    let mut out = default_parquet_out(&mut buf, super::Layout::List);
    out.write_list_page(page).await.unwrap();
    out.close().await.unwrap();

    let reader = SerializedFileReader::new(bytes::Bytes::from(buf)).unwrap();
    assert_eq!(
        reader.metadata().file_metadata().created_by(),
        Some(concat!("s3tl version ", env!("CARGO_PKG_VERSION")))
    );
}

#[tokio::test]
async fn sparse_single_row_pages_compact_and_stay_sorted_under_low_memory() {
    use arrow::array::{Array, AsArray};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::reader::{FileReader, SerializedFileReader};

    let mut buf = Vec::new();
    let mut out = default_parquet_out(&mut buf, super::Layout::List);
    // Feed 5,000 pre-allocated 1,000-row XML buffers each holding 1 row from
    // distinct segments in reverse order: compaction must keep pending
    // allocation tiny while preserving per-page key sorting.
    let n = 5_000usize;
    for rev in 0..n {
        let i = n - 1 - rev;
        let mut page = crate::core::ObjectPage::acquire_pooled(1000, 72_000);
        page.segment_id = i as u32;
        page.push_columns_with_md5(
            &format!("dir-{i:05}/file.dat"),
            10,
            1_700_000_000_000,
            [0x22; 16],
            0,
            true,
            1,
            0,
            None,
            None,
        );
        out.write_list_page(page).await.unwrap();
    }
    assert!(
        out.pending_list_alloc_bytes < 8 * 1024 * 1024,
        "compacted 5,000 sparse pages must stay well below 8 MiB, got {} bytes",
        out.pending_list_alloc_bytes
    );
    out.close().await.unwrap();

    let raw = bytes::Bytes::from(buf);
    let sr = SerializedFileReader::new(raw.clone()).unwrap();
    assert!(
        sr.metadata().row_group(0).sorting_columns().is_some(),
        "compacted cross-segment sparse pages must retain sorted RowGroup metadata"
    );
    let reader = ParquetRecordBatchReaderBuilder::try_new(raw)
        .unwrap()
        .build()
        .unwrap();
    let mut keys = Vec::with_capacity(n);
    for b in reader {
        let b = b.unwrap();
        let col = b.column_by_name("key").unwrap().as_string::<i32>();
        for idx in 0..col.len() {
            keys.push(col.value(idx).to_string());
        }
    }
    assert_eq!(keys.len(), n);
    assert!(
        keys.windows(2).all(|w| w[0] < w[1]),
        "keys must be strictly sorted"
    );
}
