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

// ── Shared hex & host-port utilities ───────────────────────

pub(crate) const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";
pub(crate) const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";

pub(crate) const HEX_LOWER_PAIRS: [[u8; 2]; 256] = {
    let mut t = [[0u8; 2]; 256];
    let mut i = 0usize;
    while i < 256 {
        t[i] = [HEX_LOWER[i >> 4], HEX_LOWER[i & 0x0f]];
        i += 1;
    }
    t
};

pub(crate) const HEX_DECODE: [u8; 256] = {
    let mut t = [0xFFu8; 256];
    let mut i = 0u8;
    while i < 10 {
        t[(b'0' + i) as usize] = i;
        i += 1;
    }
    let mut j = 0u8;
    while j < 6 {
        t[(b'a' + j) as usize] = 10 + j;
        t[(b'A' + j) as usize] = 10 + j;
        j += 1;
    }
    t
};

#[inline]
pub(crate) fn hex_nibble(b: u8) -> Option<u8> {
    let v = HEX_DECODE[b as usize];
    (v != 0xFF).then_some(v)
}

#[inline]
pub(crate) fn encode_lower_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        let pair = HEX_LOWER_PAIRS[b as usize];
        out.push(pair[0] as char);
        out.push(pair[1] as char);
    }
    out
}

/// Strip surrounding IPv6 brackets (`"[::1]"` -> `"::1"`), leaving other hosts untouched.
#[inline]
pub(crate) fn strip_ipv6_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host)
}

/// Split a `[ipv6][:port]` or `host[:port]` authority hostport into
/// `(host_without_brackets, optional_port_str, was_bracketed)`.
#[inline]
pub(crate) fn split_bracketed_host_port(
    hostport: &str,
) -> Result<(&str, Option<&str>, bool), &'static str> {
    if let Some(after_open) = hostport.strip_prefix('[') {
        let close = after_open
            .find(']')
            .ok_or("endpoint IPv6 host is missing closing ']'")?;
        let host = &after_open[..close];
        let tail = &after_open[close + 1..];
        let port = if tail.is_empty() {
            None
        } else {
            Some(
                tail.strip_prefix(':')
                    .ok_or("endpoint IPv6 host has unexpected trailing characters")?,
            )
        };
        Ok((host, port, true))
    } else if let Some((host, port)) = hostport.split_once(':') {
        Ok((host, Some(port), false))
    } else {
        Ok((hostport, None, false))
    }
}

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
        self.pending_list_key_bytes = 0;
        let approx_bytes: usize = pages.iter().map(ObjectPage::approx_heap_bytes).sum();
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
        self.pending_diff_key_bytes = 0;
        let approx_bytes: usize = batches.iter().map(DiffColumnBatch::approx_heap_bytes).sum();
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

/// Word-wise `u64` SWAR common prefix length between two byte slices, shared
/// across Parquet `DELTA_BYTE_ARRAY` key encoding and unaligned diff LCP skip.
#[inline]
pub(crate) fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    let len = a.len().min(b.len());
    let mut i = 0;
    while i + 8 <= len {
        let wa = u64::from_ne_bytes(a[i..i + 8].try_into().unwrap());
        let wb = u64::from_ne_bytes(b[i..i + 8].try_into().unwrap());
        let diff = wa ^ wb;
        if diff != 0 {
            #[cfg(target_endian = "little")]
            let tz = (diff.trailing_zeros() >> 3) as usize;
            #[cfg(target_endian = "big")]
            let tz = (diff.leading_zeros() >> 3) as usize;
            return i + tz;
        }
        i += 8;
    }
    while i < len && a[i] == b[i] {
        i += 1;
    }
    i
}

#[cfg(test)]
#[path = "utils_tests.rs"]
mod tests;
