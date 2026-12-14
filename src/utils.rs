use bytes::Bytes;
use futures_util::future::BoxFuture;
use log::{info, warn};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::core::{DiffColumnBatch, ObjectPage};
use crate::parquet_thrift::{PARQUET_MAGIC, WrittenColumnChunk, WrittenRowGroup, serialize_footer};
use crate::parquet_v2::{
    CompressionConfig, EncodedRowGroup, encode_diff_row_group, encode_list_row_group,
};

// ── Async byte sink for Parquet output ─────────────────────

/// Minimal async byte sink for streaming Parquet output (local file, S3
/// multipart upload, or in-memory test buffer).
pub trait AsyncByteSink: Send + Unpin {
    fn write(&mut self, bs: Bytes) -> BoxFuture<'_, Result<(), String>>;
    fn write_chunks(&mut self, chunks: Vec<Bytes>) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            for bs in chunks {
                if !bs.is_empty() {
                    self.write(bs).await?;
                }
            }
            Ok(())
        })
    }
    fn complete(&mut self) -> BoxFuture<'_, Result<(), String>>;
}

impl AsyncByteSink for Box<dyn AsyncByteSink> {
    fn write(&mut self, bs: Bytes) -> BoxFuture<'_, Result<(), String>> {
        (**self).write(bs)
    }

    fn write_chunks(&mut self, chunks: Vec<Bytes>) -> BoxFuture<'_, Result<(), String>> {
        (**self).write_chunks(chunks)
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

    fn write_chunks(&mut self, chunks: Vec<Bytes>) -> BoxFuture<'_, Result<(), String>> {
        let total: usize = chunks.iter().map(Bytes::len).sum();
        self.reserve(total);
        for bs in chunks {
            self.extend_from_slice(&bs);
        }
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

    fn write_chunks(&mut self, chunks: Vec<Bytes>) -> BoxFuture<'_, Result<(), String>> {
        let total: usize = chunks.iter().map(Bytes::len).sum();
        self.reserve(total);
        for bs in chunks {
            self.extend_from_slice(&bs);
        }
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

    fn write_chunks(&mut self, _chunks: Vec<Bytes>) -> BoxFuture<'_, Result<(), String>> {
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
    pending_list_key_bytes: usize,
    pending_diff: Vec<DiffColumnBatch>,
    pending_diff_rows: usize,
    pending_diff_key_bytes: usize,
}

/// A Parquet file whose row groups are encoded natively on blocking threads in
/// parallel and streamed directly to `out` in order with zero intermediate copy.
struct ParallelRowGroups<W: AsyncByteSink> {
    layout: Layout,
    compression: CompressionConfig,
    out: W,
    file_offset: i64,
    total_rows: i64,
    row_groups: Vec<WrittenRowGroup>,
    in_flight: std::collections::VecDeque<(
        tokio::task::JoinHandle<Result<EncodedRowGroup, String>>,
        usize,
    )>,
    in_flight_bytes: usize,
    max_in_flight: Arc<AtomicUsize>,
    cancelled: Arc<std::sync::atomic::AtomicBool>,
}

/// Row groups encoding at once (scales with available cores up to 16, gated by
/// `MAX_IN_FLIGHT_INPUT_BYTES` so worst-case 1 KiB UTF-8 keys stay RSS-bounded).
const MAX_ROW_GROUPS_IN_FLIGHT: usize = 16;
/// Byte ceiling for unencoded row-group inputs pinned in flight per writer.
/// Always allows at least 2 in-flight row groups (when `max_in_flight >= 2`) so
/// large row groups still overlap encoding without deadlocking.
const MAX_IN_FLIGHT_INPUT_BYTES: usize = 256 * 1024 * 1024;
/// Flush pending pages/batches early once accumulated key bytes reach 32 MiB so
/// 1 KiB-key buckets never buffer 128 MiB before reaching `row_group_size`.
const MAX_PENDING_KEY_BYTES: usize = 32 * 1024 * 1024;

impl<W: AsyncByteSink> Drop for ParallelRowGroups<W> {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        for (handle, _) in self.in_flight.drain(..) {
            handle.abort();
        }
    }
}

impl<W: AsyncByteSink> ParallelRowGroups<W> {
    fn try_new(
        out: W,
        layout: Layout,
        compression: CompressionConfig,
        _row_group_size: usize,
    ) -> Result<Self, String> {
        let default_in_flight = std::thread::available_parallelism()
            .map_or(2, |n| n.get())
            .clamp(2, MAX_ROW_GROUPS_IN_FLIGHT);
        Ok(Self {
            layout,
            compression,
            out,
            file_offset: 0,
            total_rows: 0,
            row_groups: Vec::new(),
            in_flight: std::collections::VecDeque::new(),
            in_flight_bytes: 0,
            max_in_flight: Arc::new(AtomicUsize::new(default_in_flight)),
            cancelled: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        })
    }

    #[inline]
    fn current_max_in_flight(&self) -> usize {
        self.max_in_flight
            .load(Ordering::Relaxed)
            .clamp(1, MAX_ROW_GROUPS_IN_FLIGHT)
    }

    async fn ensure_header(&mut self) -> Result<(), String> {
        if self.file_offset == 0 {
            self.out
                .write(Bytes::from_static(PARQUET_MAGIC))
                .await
                .map_err(|e| format!("Parquet write error: {}", e))?;
            self.file_offset = PARQUET_MAGIC.len() as i64;
        }
        Ok(())
    }

    async fn drain_ready_or_full(&mut self) -> Result<(), String> {
        let max = self.current_max_in_flight();
        while self.in_flight.front().is_some_and(|(h, _)| h.is_finished())
            || self.in_flight.len() >= max
            || (self.in_flight.len() >= 2 && self.in_flight_bytes >= MAX_IN_FLIGHT_INPUT_BYTES)
        {
            self.append_oldest().await?;
        }
        Ok(())
    }

    async fn encode_list_pages(
        &mut self,
        pages: Vec<ObjectPage>,
        layout: Layout,
        approx_input_bytes: usize,
    ) -> Result<(), String> {
        self.ensure_header().await?;
        self.drain_ready_or_full().await?;
        let compression = self.compression;
        let cancelled = Arc::clone(&self.cancelled);
        self.in_flight_bytes = self.in_flight_bytes.saturating_add(approx_input_bytes);
        self.in_flight.push_back((
            tokio::task::spawn_blocking(move || {
                encode_list_row_group(pages, layout, compression, &cancelled)
            }),
            approx_input_bytes,
        ));
        Ok(())
    }

    async fn encode_diff_batches(
        &mut self,
        batches: Vec<DiffColumnBatch>,
        approx_input_bytes: usize,
    ) -> Result<(), String> {
        self.ensure_header().await?;
        self.drain_ready_or_full().await?;
        let compression = self.compression;
        let cancelled = Arc::clone(&self.cancelled);
        self.in_flight_bytes = self.in_flight_bytes.saturating_add(approx_input_bytes);
        self.in_flight.push_back((
            tokio::task::spawn_blocking(move || {
                encode_diff_row_group(batches, compression, &cancelled)
            }),
            approx_input_bytes,
        ));
        Ok(())
    }

    async fn append_oldest(&mut self) -> Result<(), String> {
        let Some((task, input_bytes)) = self.in_flight.pop_front() else {
            return Ok(());
        };
        self.in_flight_bytes = self.in_flight_bytes.saturating_sub(input_bytes);
        let rg = task
            .await
            .map_err(|e| format!("Parquet write error: encoder failed: {}", e))??;
        self.ensure_header().await?;

        let rg_file_offset = self.file_offset;
        let mut total_byte_size = 0i64;
        let mut total_compressed_size = 0i64;
        let mut written_cols = Vec::with_capacity(rg.chunks.len());
        let mut write_bufs: Vec<Bytes> = Vec::with_capacity(rg.chunks.len() * 2);

        for chunk in rg.chunks {
            let col_base = self.file_offset;
            let len = (chunk.prefix.len() + chunk.body.len()) as i64;
            debug_assert_eq!(len, chunk.meta.total_compressed_size);
            let data_page_offset = col_base + chunk.meta.rel_data_page_offset;
            let dict_page_offset = chunk.meta.rel_dict_page_offset.map(|rel| col_base + rel);
            let file_offset = dict_page_offset.unwrap_or(data_page_offset);
            total_byte_size += chunk.meta.total_uncompressed_size;
            total_compressed_size += chunk.meta.total_compressed_size;
            if !chunk.prefix.is_empty() {
                write_bufs.push(Bytes::from(chunk.prefix));
            }
            if !chunk.body.is_empty() {
                write_bufs.push(chunk.body);
            }
            self.file_offset += len;
            written_cols.push(WrittenColumnChunk {
                file_offset,
                data_page_offset,
                dict_page_offset,
                meta: chunk.meta,
            });
        }
        if !write_bufs.is_empty() {
            self.out
                .write_chunks(write_bufs)
                .await
                .map_err(|e| format!("Parquet write error: {}", e))?;
        }

        let ordinal = self.row_groups.len();
        self.total_rows += rg.num_rows as i64;
        self.row_groups.push(WrittenRowGroup {
            columns: written_cols,
            total_byte_size,
            total_compressed_size,
            num_rows: rg.num_rows as i64,
            file_offset: rg_file_offset,
            ordinal,
        });
        Ok(())
    }

    async fn close(mut self) -> Result<(), String> {
        while !self.in_flight.is_empty() {
            self.append_oldest().await?;
        }
        self.ensure_header()
            .await
            .map_err(|e| e.replace("write error", "close error"))?;
        let footer = serialize_footer(self.layout, self.total_rows, &self.row_groups);
        self.out
            .write(Bytes::from(footer))
            .await
            .map_err(|e| format!("Parquet close error: {}", e))?;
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
            pending_list_key_bytes: 0,
            pending_diff: Vec::new(),
            pending_diff_rows: 0,
            pending_diff_key_bytes: 0,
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
    /// async thread; once `row_group_size` rows or `MAX_PENDING_KEY_BYTES`
    /// accumulate, offloads native Parquet v2 encoding to `spawn_blocking`.
    pub async fn write_list_page(&mut self, mut page: ObjectPage) -> Result<usize, String> {
        if page.is_summary() {
            return Err("cannot write summary-only ObjectPage to Parquet".to_string());
        }
        let count = page.len();
        if count == 0 {
            return Ok(0);
        }
        while !page.is_empty() {
            let room = self.row_group_size.saturating_sub(self.pending_list_rows);
            if page.len() <= room {
                self.pending_list_rows += page.len();
                self.pending_list_key_bytes += page.key_bytes_len();
                self.pending_list.push(page);
                if self.pending_list_rows >= self.row_group_size
                    || self.pending_list_key_bytes >= MAX_PENDING_KEY_BYTES
                {
                    self.flush_list().await?;
                }
                break;
            }
            let tail = page.split_off(room);
            if !page.is_empty() {
                self.pending_list_rows += page.len();
                self.pending_list_key_bytes += page.key_bytes_len();
                self.pending_list.push(page);
            }
            self.flush_list().await?;
            page = tail;
        }
        Ok(count)
    }

    /// Enqueue a columnar `DiffColumnBatch` with zero per-row copies on the
    /// async thread; once `row_group_size` rows or `MAX_PENDING_KEY_BYTES`
    /// accumulate, offloads native Parquet v2 encoding to `spawn_blocking`.
    pub async fn write_diff_batch(&mut self, mut batch: DiffColumnBatch) -> Result<(), String> {
        const COALESCE_THRESHOLD: usize = 1024;
        if batch.is_empty() {
            return Ok(());
        }
        while !batch.is_empty() {
            let room = self.row_group_size.saturating_sub(self.pending_diff_rows);
            let chunk = if batch.len() <= room {
                std::mem::take(&mut batch)
            } else {
                let tail = batch.split_off(room);
                std::mem::replace(&mut batch, tail)
            };
            if !chunk.is_empty() {
                self.pending_diff_rows += chunk.len();
                self.pending_diff_key_bytes += chunk.key_bytes_len();
                if chunk.len() < COALESCE_THRESHOLD
                    && let Some(last) = self.pending_diff.last_mut()
                    && last.len() < COALESCE_THRESHOLD
                {
                    last.append(&chunk);
                } else {
                    self.pending_diff.push(chunk);
                }
            }
            if self.pending_diff_rows >= self.row_group_size
                || self.pending_diff_key_bytes >= MAX_PENDING_KEY_BYTES
            {
                self.flush_diff().await?;
            }
        }
        Ok(())
    }

    async fn flush_list(&mut self) -> Result<(), String> {
        if self.pending_list_rows == 0 {
            return Ok(());
        }
        let pages = std::mem::take(&mut self.pending_list);
        let rows = std::mem::replace(&mut self.pending_list_rows, 0);
        let key_bytes = std::mem::replace(&mut self.pending_list_key_bytes, 0);
        let approx_bytes = key_bytes.saturating_add(rows.saturating_mul(64));
        self.writer
            .encode_list_pages(pages, self.layout, approx_bytes)
            .await?;
        self.total_rows += rows;
        Ok(())
    }

    async fn flush_diff(&mut self) -> Result<(), String> {
        if self.pending_diff_rows == 0 {
            return Ok(());
        }
        let batches = std::mem::take(&mut self.pending_diff);
        let rows = std::mem::replace(&mut self.pending_diff_rows, 0);
        let key_bytes = std::mem::replace(&mut self.pending_diff_key_bytes, 0);
        let approx_bytes = key_bytes.saturating_add(rows.saturating_mul(64));
        self.writer
            .encode_diff_batches(batches, approx_bytes)
            .await?;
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

const MIN_ZSTD_LEVEL: u32 = 1;
const MAX_ZSTD_LEVEL: u32 = 22;

pub fn is_supported_compression(name: &str) -> bool {
    let normalized = name.trim().to_lowercase();
    SUPPORTED_COMPRESSION.contains(&normalized.as_str())
}

pub fn compression_setting_error(name: &str, level: u32) -> Option<String> {
    let normalized = name.trim().to_lowercase();
    match normalized.as_str() {
        "uncompressed" => None,
        "zstd" => {
            if (MIN_ZSTD_LEVEL..=MAX_ZSTD_LEVEL).contains(&level) {
                None
            } else {
                Some(format!(
                    "invalid zstd compression level {}; valid range is {}..={}",
                    level, MIN_ZSTD_LEVEL, MAX_ZSTD_LEVEL
                ))
            }
        }
        _ => Some(format!(
            "unsupported Parquet compression '{}'; supported codecs: {}",
            name.trim(),
            SUPPORTED_COMPRESSION.join(", ")
        )),
    }
}

fn parse_compression(name: &str, level: u32) -> CompressionConfig {
    let normalized = name.trim().to_lowercase();
    match normalized.as_str() {
        "uncompressed" => CompressionConfig::UNCOMPRESSED,
        "zstd" => {
            if (MIN_ZSTD_LEVEL..=MAX_ZSTD_LEVEL).contains(&level) {
                CompressionConfig::zstd(level as i32)
            } else {
                warn!(
                    "Invalid Parquet compression setting 'zstd({})': valid range is {}..={}; falling back to zstd(1)",
                    level, MIN_ZSTD_LEVEL, MAX_ZSTD_LEVEL
                );
                CompressionConfig::zstd(1)
            }
        }
        other => {
            warn!(
                "Unsupported Parquet compression '{}'; falling back to zstd(1)",
                other
            );
            CompressionConfig::zstd(1)
        }
    }
}

/// Read the total row count from a Parquet file's Thrift footer. Returns 0 if
/// the file cannot be read or is not a valid Parquet file.
pub fn read_parquet_num_rows(path: &std::path::Path) -> usize {
    crate::parquet_thrift::read_parquet_num_rows(path)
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
        CompressionConfig, SUPPORTED_COMPRESSION, compression_setting_error,
        is_supported_compression, parse_compression,
    };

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
            assert_eq!(
                parse_compression(disabled, 6),
                CompressionConfig::zstd(1),
                "{disabled} must fall back to compiled zstd(1)"
            );
        }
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
    }

    #[test]
    fn test_compression_setting_error_rejects_out_of_range_zstd_levels() {
        assert!(compression_setting_error("zstd", 0).is_some());
        assert!(compression_setting_error("zstd", 1).is_none());
        assert!(compression_setting_error("zstd", 3).is_none());
        assert!(compression_setting_error("zstd", 22).is_none());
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
        }

        let mut buf = Vec::new();
        let mut out = super::AsyncParquetOutput::new(&mut buf, super::Layout::List);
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
        let mut out = super::AsyncParquetOutput::new(&mut buf, super::Layout::List);
        let err = out
            .write_list_page(page)
            .await
            .expect_err("summary-only page must be rejected before Parquet encoding");
        assert!(err.contains("summary"), "unexpected error: {err}");
    }
}
