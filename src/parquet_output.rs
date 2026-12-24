//! Streaming native Parquet v2 output pipeline (`AsyncByteSink` and
//! `AsyncParquetOutput`) extracted out of `utils` to keep the module graph
//! strictly acyclic (`utils -> core -> parquet_thrift -> parquet_v2 -> parquet_output`).

use bytes::Bytes;
use futures_util::future::BoxFuture;
use log::{info, warn};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::core::{DiffColumnBatch, ObjectPage};
pub use crate::parquet_thrift::Layout;
use crate::parquet_thrift::{
    PARQUET_MAGIC, WrittenColumnChunk, WrittenRowGroup, serialize_column_index, serialize_footer,
    serialize_offset_index,
};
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

// ── AsyncParquetOutput ─────────────────────────────────────

/// A streaming native Parquet v2 writer for one output file.
pub struct AsyncParquetOutput<W: AsyncByteSink> {
    layout: Layout,
    writer: Box<ParallelRowGroups<W>>,
    total_rows: usize,
    total_key_bytes: usize,
    row_group_size: usize,
    pending_list: Vec<ObjectPage>,
    pending_list_rows: usize,
    pending_list_key_bytes: usize,
    pending_list_alloc_bytes: usize,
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
/// Flush pending list pages early if actual allocated `Vec` capacity crosses
/// 48 MiB (secondary RSS safety rail alongside sparse-page coalescing).
const MAX_PENDING_ALLOC_BYTES: usize = 48 * 1024 * 1024;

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

    async fn drain_ready_or_full(&mut self, next_bytes: usize) -> Result<(), String> {
        let max = self.current_max_in_flight();
        while self.in_flight.front().is_some_and(|(h, _)| h.is_finished())
            || self.in_flight.len() >= max
            || (!self.in_flight.is_empty()
                && self.in_flight_bytes.saturating_add(next_bytes) > MAX_IN_FLIGHT_INPUT_BYTES)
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
        self.drain_ready_or_full(approx_input_bytes).await?;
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
        self.drain_ready_or_full(approx_input_bytes).await?;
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
            chunk.body.push_into(&mut write_bufs);
            self.file_offset += len;
            written_cols.push(WrittenColumnChunk {
                chunk_base_offset: col_base,
                file_offset,
                data_page_offset,
                dict_page_offset,
                offset_index_offset: None,
                offset_index_length: None,
                column_index_offset: None,
                column_index_length: None,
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
            sorted_by_key: rg.sorted_by_key,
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

        // Emit Parquet Page Index (ColumnIndex + OffsetIndex) right before the footer.
        let mut page_index_buf = Vec::new();
        for rg in &mut self.row_groups {
            for col in &mut rg.columns {
                if let Some(ref idx) = col.meta.page_index
                    && !idx.pages.is_empty()
                {
                    let ci = serialize_column_index(idx);
                    let ci_off = self.file_offset;
                    let ci_len = i32::try_from(ci.len())
                        .map_err(|_| "Parquet ColumnIndex exceeds i32::MAX".to_string())?;
                    page_index_buf.extend_from_slice(&ci);
                    self.file_offset += ci.len() as i64;
                    col.column_index_offset = Some(ci_off);
                    col.column_index_length = Some(ci_len);

                    let oi = serialize_offset_index(col.chunk_base_offset, idx);
                    let oi_off = self.file_offset;
                    let oi_len = i32::try_from(oi.len())
                        .map_err(|_| "Parquet OffsetIndex exceeds i32::MAX".to_string())?;
                    page_index_buf.extend_from_slice(&oi);
                    self.file_offset += oi.len() as i64;
                    col.offset_index_offset = Some(oi_off);
                    col.offset_index_length = Some(oi_len);
                }
            }
        }

        let footer = serialize_footer(self.layout, self.total_rows, &self.row_groups);
        if page_index_buf.is_empty() {
            self.out
                .write(Bytes::from(footer))
                .await
                .map_err(|e| format!("Parquet close error: {}", e))?;
        } else {
            self.out
                .write_chunks(vec![Bytes::from(page_index_buf), Bytes::from(footer)])
                .await
                .map_err(|e| format!("Parquet close error: {}", e))?;
        }
        self.out
            .complete()
            .await
            .map_err(|e| format!("Parquet close error: {}", e))
    }
}

impl<W: AsyncByteSink> AsyncParquetOutput<W> {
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
            total_key_bytes: 0,
            row_group_size: rg_rows,
            pending_list: Vec::new(),
            pending_list_rows: 0,
            pending_list_key_bytes: 0,
            pending_list_alloc_bytes: 0,
            pending_diff: Vec::new(),
            pending_diff_rows: 0,
            pending_diff_key_bytes: 0,
        }
    }

    pub fn total_rows(&self) -> usize {
        self.total_rows + self.pending_list_rows + self.pending_diff_rows
    }

    pub fn total_key_bytes(&self) -> usize {
        self.total_key_bytes + self.pending_list_key_bytes + self.pending_diff_key_bytes
    }

    /// Enqueue a full columnar `ObjectPage` with zero per-row copies on full
    /// pages; sparse/small pages (`< 512` rows) are coalesced into the active
    /// accumulator page and recycled immediately so tens of thousands of tiny
    /// directory pages stay RSS-bounded.
    pub async fn write_list_page(&mut self, mut page: ObjectPage) -> Result<usize, String> {
        const LIST_COALESCE_THRESHOLD: usize = 512;
        const LIST_COALESCE_MAX_ROWS: usize = 1024;
        const LIST_COALESCE_MAX_KEY_BYTES: usize = 256 * 1024;
        if page.is_summary() {
            return Err("cannot write summary-only ObjectPage to Parquet".to_string());
        }
        let count = page.len();
        if count == 0 {
            page.recycle();
            return Ok(0);
        }
        while !page.is_empty() {
            let room = self.row_group_size.saturating_sub(self.pending_list_rows);
            let mut chunk = if page.len() <= room {
                std::mem::take(&mut page)
            } else {
                let tail = page.split_off(room);
                std::mem::replace(&mut page, tail)
            };
            if !chunk.is_empty() {
                let chunk_rows = chunk.len();
                let chunk_key_bytes = chunk.key_bytes_len();
                self.pending_list_rows += chunk_rows;
                self.pending_list_key_bytes += chunk_key_bytes;
                if chunk_rows < LIST_COALESCE_THRESHOLD
                    && let Some(last) = self.pending_list.last_mut()
                    && last.segment_id == chunk.segment_id
                    && last.versioned == chunk.versioned
                    && last.len().saturating_add(chunk_rows) <= LIST_COALESCE_MAX_ROWS
                    && last.key_bytes_len().saturating_add(chunk_key_bytes)
                        <= LIST_COALESCE_MAX_KEY_BYTES
                    && last
                        .last_key()
                        .zip(chunk.first_key())
                        .is_some_and(|(a, b)| a <= b)
                {
                    let old_alloc = last.approx_allocated_bytes();
                    last.append(&mut chunk);
                    let new_alloc = last.approx_allocated_bytes();
                    self.pending_list_alloc_bytes = self
                        .pending_list_alloc_bytes
                        .saturating_sub(old_alloc)
                        .saturating_add(new_alloc);
                    chunk.recycle();
                } else {
                    if chunk_rows < LIST_COALESCE_THRESHOLD
                        && chunk.approx_allocated_bytes()
                            > chunk.approx_heap_bytes().saturating_mul(4).max(8192)
                    {
                        let compact = chunk.compact_copy();
                        chunk.recycle();
                        chunk = compact;
                    }
                    self.pending_list_alloc_bytes = self
                        .pending_list_alloc_bytes
                        .saturating_add(chunk.approx_allocated_bytes());
                    self.pending_list.push(chunk);
                }
            }
            if self.pending_list_rows >= self.row_group_size
                || self.pending_list_key_bytes >= MAX_PENDING_KEY_BYTES
                || self.pending_list_alloc_bytes >= MAX_PENDING_ALLOC_BYTES
            {
                self.flush_list().await?;
            }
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
        self.pending_list_alloc_bytes = 0;
        let approx_bytes: usize = pages.iter().map(ObjectPage::approx_allocated_bytes).sum();
        self.writer
            .encode_list_pages(pages, self.layout, approx_bytes)
            .await?;
        self.total_rows += rows;
        self.total_key_bytes += key_bytes;
        Ok(())
    }

    async fn flush_diff(&mut self) -> Result<(), String> {
        if self.pending_diff_rows == 0 {
            return Ok(());
        }
        let batches = std::mem::take(&mut self.pending_diff);
        let rows = std::mem::replace(&mut self.pending_diff_rows, 0);
        let key_bytes = std::mem::replace(&mut self.pending_diff_key_bytes, 0);
        let approx_bytes: usize = batches.iter().map(DiffColumnBatch::approx_heap_bytes).sum();
        self.writer
            .encode_diff_batches(batches, approx_bytes)
            .await?;
        self.total_rows += rows;
        self.total_key_bytes += key_bytes;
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

const MIN_ZSTD_LEVEL: u32 = 1;
const MAX_ZSTD_LEVEL: u32 = 22;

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

#[cfg(test)]
#[path = "parquet_output_tests.rs"]
mod tests;
