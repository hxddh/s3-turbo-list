use bytes::Bytes;
use futures_util::future::BoxFuture;
use log::{info, warn};
use parquet::basic::Compression;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::SchemaDescPtr;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::core::{DiffColumnBatch, ObjectPage};
use crate::parquet_v2::{
    CompressionConfig, EncodedRowGroup, create_file_writer, encode_diff_row_group,
    encode_list_row_group,
};

// ── Async byte sink for Parquet output ─────────────────────

/// Minimal async byte sink for streaming Parquet output (local file, S3
/// multipart upload, or in-memory test buffer).
pub trait AsyncByteSink: Send + Unpin {
    fn write(&mut self, bs: Bytes) -> BoxFuture<'_, Result<(), String>>;
    fn complete(&mut self) -> BoxFuture<'_, Result<(), String>>;
}

impl AsyncByteSink for Box<dyn AsyncByteSink> {
    fn write(&mut self, bs: Bytes) -> BoxFuture<'_, Result<(), String>> {
        (**self).write(bs)
    }

    fn complete(&mut self) -> BoxFuture<'_, Result<(), String>> {
        (**self).complete()
    }
}

impl AsyncByteSink for Vec<u8> {
    fn write(&mut self, bs: Bytes) -> BoxFuture<'_, Result<(), String>> {
        self.extend_from_slice(&bs);
        Box::pin(std::future::ready(Ok(())))
    }

    fn complete(&mut self) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(std::future::ready(Ok(())))
    }
}

impl AsyncByteSink for &mut Vec<u8> {
    fn write(&mut self, bs: Bytes) -> BoxFuture<'_, Result<(), String>> {
        self.extend_from_slice(&bs);
        Box::pin(std::future::ready(Ok(())))
    }

    fn complete(&mut self) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(std::future::ready(Ok(())))
    }
}

impl AsyncByteSink for tokio::io::Sink {
    fn write(&mut self, _bs: Bytes) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn complete(&mut self) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(std::future::ready(Ok(())))
    }
}

impl<W: tokio::io::AsyncWrite + Send + Unpin> AsyncByteSink for tokio::io::BufWriter<W> {
    fn write(&mut self, bs: Bytes) -> BoxFuture<'_, Result<(), String>> {
        use tokio::io::AsyncWriteExt;
        Box::pin(async move {
            self.write_all(&bs)
                .await
                .map_err(|e| format!("write error: {e}"))
        })
    }

    fn complete(&mut self) -> BoxFuture<'_, Result<(), String>> {
        use tokio::io::AsyncWriteExt;
        Box::pin(async move {
            self.flush()
                .await
                .map_err(|e| format!("flush error: {e}"))?;
            self.shutdown()
                .await
                .map_err(|e| format!("shutdown error: {e}"))
        })
    }
}

// ── Output schemas (Parquet v2) ────────────────────────────

/// Parquet key-value metadata key naming the schema of a file.
pub const SCHEMA_METADATA_KEY: &str = "s3tl.schema";
pub const LIST_SCHEMA: &str = "s3tl.list/2";
pub const DIFF_SCHEMA: &str = "s3tl.diff/2";
pub const LIST_VERSIONS_SCHEMA: &str = "s3tl.list-versions/2";

/// Which of the output schemas a writer produces.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Layout {
    /// `key, size, last_modified, etag_md5, etag_parts, etag_other, storage_class`.
    List,
    /// The list columns plus `version_id, is_latest, is_delete_marker` (`list --versions`).
    ListVersions,
    /// `key, status, left_{size,last_modified,etag_md5,etag_parts,etag_other},
    /// right_{size,last_modified,etag_md5,etag_parts,etag_other}`.
    Diff,
}

// ── AsyncParquetOutput ─────────────────────────────────────

/// A streaming native Parquet v2 writer for one output file.
pub struct AsyncParquetOutput<W: AsyncByteSink> {
    layout: Layout,
    writer: Box<ParallelRowGroups<W>>,
    total_rows: usize,
    row_group_size: usize,
    pending_list: Vec<ObjectPage>,
    pending_list_rows: usize,
    pending_diff: Vec<DiffColumnBatch>,
    pending_diff_rows: usize,
}

/// A Parquet file whose row groups are encoded natively on blocking threads in
/// parallel and spliced into the file in order.
struct ParallelRowGroups<W: AsyncByteSink> {
    file: SerializedFileWriter<Vec<u8>>,
    schema_descr: SchemaDescPtr,
    compression: CompressionConfig,
    out: W,
    next_index: usize,
    in_flight: std::collections::VecDeque<tokio::task::JoinHandle<Result<EncodedRowGroup, String>>>,
    max_in_flight: Arc<AtomicUsize>,
    /// Remembered encoded row-group byte size to avoid repeated 0-cap Vec reallocations.
    last_flush_cap: usize,
}

/// Row groups encoding at once (at most one per core, capped at 16).
const MAX_ROW_GROUPS_IN_FLIGHT: usize = 16;

impl<W: AsyncByteSink> ParallelRowGroups<W> {
    fn try_new(
        out: W,
        layout: Layout,
        compression: Compression,
        row_group_size: usize,
    ) -> Result<Self, String> {
        let (file, schema_descr) = create_file_writer(layout, compression, row_group_size)?;
        let default_in_flight = std::thread::available_parallelism()
            .map_or(2, |n| n.get())
            .clamp(2, MAX_ROW_GROUPS_IN_FLIGHT);
        Ok(Self {
            file,
            schema_descr,
            compression: CompressionConfig::from_parquet(compression),
            out,
            next_index: 0,
            in_flight: std::collections::VecDeque::new(),
            max_in_flight: Arc::new(AtomicUsize::new(default_in_flight)),
            last_flush_cap: 0,
        })
    }

    #[inline]
    fn current_max_in_flight(&self) -> usize {
        self.max_in_flight
            .load(Ordering::Relaxed)
            .clamp(1, MAX_ROW_GROUPS_IN_FLIGHT)
    }

    async fn encode_list_pages(
        &mut self,
        pages: Vec<ObjectPage>,
        layout: Layout,
    ) -> Result<(), String> {
        if self.next_index == 0 {
            self.send(true).await?;
        }
        while self.in_flight.len() >= self.current_max_in_flight() {
            self.append_oldest().await?;
        }
        self.next_index += 1;
        let schema_descr = Arc::clone(&self.schema_descr);
        let compression = self.compression;
        self.in_flight
            .push_back(tokio::task::spawn_blocking(move || {
                encode_list_row_group(pages, layout, &schema_descr, compression)
            }));
        Ok(())
    }

    async fn encode_diff_batches(&mut self, batches: Vec<DiffColumnBatch>) -> Result<(), String> {
        if self.next_index == 0 {
            self.send(true).await?;
        }
        while self.in_flight.len() >= self.current_max_in_flight() {
            self.append_oldest().await?;
        }
        self.next_index += 1;
        let schema_descr = Arc::clone(&self.schema_descr);
        let compression = self.compression;
        self.in_flight
            .push_back(tokio::task::spawn_blocking(move || {
                encode_diff_row_group(batches, &schema_descr, compression)
            }));
        Ok(())
    }

    async fn append_oldest(&mut self) -> Result<(), String> {
        let Some(task) = self.in_flight.pop_front() else {
            return Ok(());
        };
        let chunks = task
            .await
            .map_err(|e| format!("Parquet write error: encoder failed: {}", e))??;
        let err = |e: parquet::errors::ParquetError| format!("Parquet write error: {}", e);
        let mut group = self.file.next_row_group().map_err(err)?;
        for chunk in chunks {
            group.append_column(&chunk.data, chunk.close).map_err(err)?;
        }
        group.close().map_err(err)?;
        self.send(true).await
    }

    /// Hand the bytes encoded so far to the output, reserving a tight linear
    /// margin (`len + len/8`) instead of `next_power_of_two` to avoid 2x waste.
    async fn send(&mut self, reserve_next: bool) -> Result<(), String> {
        self.file
            .flush()
            .map_err(|e| format!("Parquet write error: {}", e))?;
        let next_cap = if reserve_next { self.last_flush_cap } else { 0 };
        let bytes = std::mem::replace(self.file.inner_mut(), Vec::with_capacity(next_cap));
        if bytes.is_empty() {
            return Ok(());
        }
        if reserve_next && bytes.len() > 64 {
            self.last_flush_cap = bytes
                .len()
                .saturating_add(bytes.len() / 8)
                .min(16 * 1024 * 1024);
        }
        self.out
            .write(Bytes::from(bytes))
            .await
            .map_err(|e| format!("Parquet write error: {}", e))
    }

    async fn close(mut self) -> Result<(), String> {
        while !self.in_flight.is_empty() {
            self.append_oldest().await?;
        }
        self.file
            .finish()
            .map_err(|e| format!("Parquet close error: {}", e))?;
        self.send(false)
            .await
            .map_err(|e| e.replace("write error", "close error"))?;
        self.out
            .complete()
            .await
            .map_err(|e| format!("Parquet close error: {}", e))
    }
}

impl<W: AsyncByteSink> AsyncParquetOutput<W> {
    /// A writer with the default settings (tests, benchmarks).
    pub fn new(buf_wr: W, layout: Layout) -> Self {
        let defaults = crate::config::OutputConfig::default();
        Self::with_settings(
            buf_wr,
            layout,
            defaults.row_group_size,
            &defaults.compression,
            defaults.compression_level,
        )
    }

    pub fn with_settings(
        buf_wr: W,
        layout: Layout,
        row_group_size: usize,
        compression_name: &str,
        compression_level: u32,
    ) -> Self {
        let compression = parse_compression(compression_name, compression_level);
        let rg_rows = row_group_size.max(1);
        let writer = Box::new(
            ParallelRowGroups::try_new(buf_wr, layout, compression, rg_rows)
                .expect("the output schema is valid"),
        );
        Self {
            layout,
            writer,
            total_rows: 0,
            row_group_size: rg_rows,
            pending_list: Vec::new(),
            pending_list_rows: 0,
            pending_diff: Vec::new(),
            pending_diff_rows: 0,
        }
    }

    /// Cap how many row groups this writer encodes concurrently.
    pub fn with_max_in_flight(self, max_in_flight: usize) -> Self {
        self.writer.max_in_flight.store(
            max_in_flight.clamp(1, MAX_ROW_GROUPS_IN_FLIGHT),
            Ordering::Relaxed,
        );
        self
    }

    pub fn total_rows(&self) -> usize {
        self.total_rows + self.pending_list_rows + self.pending_diff_rows
    }

    /// Enqueue a full columnar `ObjectPage` with zero per-row copies on the
    /// async thread; once `row_group_size` rows accumulate, offloads native
    /// Parquet v2 encoding to `spawn_blocking`.
    pub async fn write_list_page(&mut self, mut page: ObjectPage) -> Result<usize, String> {
        let count = page.len();
        if count == 0 {
            return Ok(0);
        }
        while !page.is_empty() {
            let room = self.row_group_size.saturating_sub(self.pending_list_rows);
            if page.len() <= room {
                self.pending_list_rows += page.len();
                self.pending_list.push(page);
                if self.pending_list_rows >= self.row_group_size {
                    self.flush_list().await?;
                }
                break;
            }
            let tail = page.split_off(room);
            if !page.is_empty() {
                self.pending_list_rows += page.len();
                self.pending_list.push(page);
            }
            self.flush_list().await?;
            page = tail;
        }
        Ok(count)
    }

    /// Enqueue a columnar `DiffColumnBatch` with zero per-row copies on the
    /// async thread; once `row_group_size` rows accumulate, offloads native
    /// Parquet v2 encoding to `spawn_blocking`.
    pub async fn write_diff_batch(&mut self, mut batch: DiffColumnBatch) -> Result<(), String> {
        if batch.is_empty() {
            return Ok(());
        }
        while !batch.is_empty() {
            let room = self.row_group_size.saturating_sub(self.pending_diff_rows);
            if batch.len() <= room {
                self.pending_diff_rows += batch.len();
                self.pending_diff.push(batch);
                if self.pending_diff_rows >= self.row_group_size {
                    self.flush_diff().await?;
                }
                break;
            }
            let tail = batch.split_off(room);
            if !batch.is_empty() {
                self.pending_diff_rows += batch.len();
                self.pending_diff.push(batch);
            }
            self.flush_diff().await?;
            batch = tail;
        }
        Ok(())
    }

    async fn flush_list(&mut self) -> Result<(), String> {
        if self.pending_list_rows == 0 {
            return Ok(());
        }
        let pages = std::mem::take(&mut self.pending_list);
        let rows = std::mem::replace(&mut self.pending_list_rows, 0);
        self.writer.encode_list_pages(pages, self.layout).await?;
        self.total_rows += rows;
        Ok(())
    }

    async fn flush_diff(&mut self) -> Result<(), String> {
        if self.pending_diff_rows == 0 {
            return Ok(());
        }
        let batches = std::mem::take(&mut self.pending_diff);
        let rows = std::mem::replace(&mut self.pending_diff_rows, 0);
        self.writer.encode_diff_batches(batches).await?;
        self.total_rows += rows;
        Ok(())
    }

    pub async fn close(mut self) -> Result<(), String> {
        self.flush_list().await?;
        self.flush_diff().await?;
        self.writer.close().await?;
        info!("Parquet file written: {} rows", self.total_rows);
        Ok(())
    }
}

/// Codec names compiled into the Parquet writer (`zstd` and `uncompressed`).
pub const SUPPORTED_COMPRESSION: &[&str] = &["uncompressed", "zstd"];

pub fn is_supported_compression(name: &str) -> bool {
    let normalized = name.trim().to_lowercase();
    SUPPORTED_COMPRESSION.contains(&normalized.as_str())
}

pub fn compression_setting_error(name: &str, level: u32) -> Option<String> {
    let normalized = name.trim().to_lowercase();
    match normalized.as_str() {
        "uncompressed" => None,
        "zstd" => Compression::from_str(&format!("zstd({})", level))
            .err()
            .map(|e| e.to_string()),
        _ => Some(format!(
            "unsupported Parquet compression '{}'; supported codecs: {}",
            name.trim(),
            SUPPORTED_COMPRESSION.join(", ")
        )),
    }
}

fn parse_compression(name: &str, level: u32) -> Compression {
    let normalized = name.trim().to_lowercase();
    let spec = match normalized.as_str() {
        "zstd" => format!("zstd({})", level),
        "uncompressed" => normalized,
        other => {
            warn!(
                "Unsupported Parquet compression '{}'; falling back to zstd(1)",
                other
            );
            "zstd(1)".to_string()
        }
    };

    Compression::from_str(&spec).unwrap_or_else(|e| {
        warn!(
            "Invalid Parquet compression setting '{}': {}; falling back to zstd(1)",
            spec, e,
        );
        Compression::ZSTD(parquet::basic::ZstdLevel::try_new(1).expect("valid zstd level 1"))
    })
}

/// fsync a directory so a rename or removal inside it is durable. A no-op
/// where directories cannot be opened for syncing (Windows).
pub fn sync_dir(dir: &std::path::Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        std::fs::File::open(dir)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{
        SUPPORTED_COMPRESSION, compression_setting_error, is_supported_compression,
        parse_compression,
    };
    use parquet::basic::Compression;

    #[test]
    fn test_supported_compression_matches_compiled_codecs() {
        assert_eq!(SUPPORTED_COMPRESSION, &["uncompressed", "zstd"]);
        assert!(is_supported_compression("zstd"));
        assert!(is_supported_compression("UNCOMPRESSED"));
        for disabled in ["snappy", "gzip", "lz4", "lz4_raw", "brotli", "unknown"] {
            assert!(
                !is_supported_compression(disabled),
                "{disabled} must not be reported as supported"
            );
            assert!(
                compression_setting_error(disabled, 1).is_some(),
                "{disabled} must return a validation error"
            );
            assert!(
                matches!(parse_compression(disabled, 6), Compression::ZSTD(_)),
                "{disabled} must fall back to compiled zstd instead of panicking in parquet"
            );
        }
    }

    #[test]
    fn test_parse_compression_uncompressed_and_zstd() {
        assert!(matches!(
            parse_compression("uncompressed", 6),
            Compression::UNCOMPRESSED
        ));
        assert!(matches!(parse_compression("zstd", 3), Compression::ZSTD(_)));
    }

    #[test]
    fn test_compression_setting_error_rejects_out_of_range_zstd_levels() {
        assert!(compression_setting_error("zstd", 3).is_none());
        assert!(compression_setting_error("zstd", 99).is_some());
        assert!(compression_setting_error("uncompressed", 99).is_none());
    }

    #[tokio::test]
    async fn test_append_preserves_page_hints_custom_storage_class_delete_markers_and_zero_md5() {
        use crate::core::{ObjectPage, ObjectProps};
        use arrow::array::{Array, AsArray, FixedSizeBinaryArray};
        use arrow::datatypes::TimestampMillisecondType;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let mut src = ObjectPage::with_capacity(3, 64);
        // Row 0: vendor custom storage class (`COLDLINE`, code >= 12) + valid all-zero MD5 ETag.
        let mut p0 = ObjectProps::new_open(0, 42, [0u8; 16]);
        p0.set_last_modified_millis(1_700_000_000_000);
        p0.set_etag("\"00000000000000000000000000000000\"");
        p0.set_storage_class("COLDLINE");
        p0.set_version(Some("v1".into()), true, false);
        src.push("k/custom", p0);

        // Row 1: DeleteMarker with missing storage_class, missing ETag, and 0 last_modified.
        let mut dm = ObjectProps::new_open(0, 0, [0u8; 16]);
        dm.set_version(Some("v2".into()), false, true);
        src.push("k/deleted", dm);

        let mut dst = ObjectPage::default();
        dst.append(&mut src);

        let mut buf: Vec<u8> = Vec::new();
        let mut out = super::AsyncParquetOutput::new(&mut buf, super::Layout::ListVersions);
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
        assert!(lm.is_null(1), "DeleteMarker with 0 timestamp must be NULL");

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
        let mut out = super::AsyncParquetOutput::new(&mut buf, super::Layout::List);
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
        let mut out2 = super::AsyncParquetOutput::new(&mut buf2, super::Layout::List);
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
}
