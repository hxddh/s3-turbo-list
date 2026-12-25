//! Direct native Parquet v2 columnar encoder — zero Arrow and zero `parquet`
//! runtime dependencies.
//!
//! Encodes `s3tl`'s columnar `ObjectPage` and `DiffColumnBatch` arenas straight
//! into Parquet v2 `DataPageV2` / `DictionaryPage` chunks using our minimal
//! Thrift Compact Protocol serializer (`parquet_thrift`):
//! - **Thread-local reusable `zstd::bulk::Compressor`**: eliminates per-column
//!   `ZSTD_CCtx` allocation and teardown (including in the 4 KiB MD5 probe).
//! - **Direct `DELTA_BYTE_ARRAY`** for `key` with 8-byte word-wise prefix
//!   matching straight from `(key_data, key_offsets)`.
//! - **Direct `DELTA_BINARY_PACKED`** for `size`, `last_modified`, `etag_parts`
//!   with O(n/128) constant-zero fast path and single-pass min/max statistics.
//! - **Adaptive `etag_md5`**: samples cardinality per row group (`RLE_DICTIONARY`
//!   when `<= 256` distinct values), then runs an ~8 µs 4 KiB Zstd probe so
//!   structured/repeated MD5s stay Zstd-compressed while true high-entropy random
//!   MD5s skip Zstd with zero wasted CPU.
//! - **Direct `RLE_DICTIONARY`** for `storage_class` & `status` straight from
//!   `u8` codes (zero hash table, O(1) all-STANDARD fast path).
//! - **O(1) all-null `DataPageV2`** for sparse `etag_other` & `version_id`.

use bytes::Bytes;
use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::core::{
    DIFF_HINT_LEFT_ABSENT, DIFF_HINT_LEFT_NULL_ETAG, DIFF_HINT_LEFT_ZERO_LM,
    DIFF_HINT_RIGHT_ABSENT, DIFF_HINT_RIGHT_NULL_ETAG, DIFF_HINT_RIGHT_ZERO_LM,
    DIFF_STATUS_LEFT_ONLY, DIFF_STATUS_RIGHT_ONLY, DiffColumnBatch, KNOWN_STORAGE_CLASSES,
    LAST_MODIFIED_NULL, OTHER_STORAGE_CLASS, ObjectPage, PAGE_HINT_NON_STANDARD_SC,
    PAGE_HINT_NULL_ETAG, PAGE_HINT_ZERO_LM, PAGE_HINT_ZERO_SC, ROW_FLAG_COMMON_PREFIX,
    ROW_FLAG_DELETE_MARKER, ROW_FLAG_LATEST, SparseStringArena, extra_storage_classes_snapshot,
};
use crate::parquet_thrift::{
    BoundaryOrder, ColumnChunkMeta, ColumnPageIndex, ColumnSpec, ColumnStats, CompressionCodec,
    Encoding, Layout, PageEncodingStat, PageIndexEntry, PageType, columns_for,
    write_data_page_v2_header, write_dictionary_page_header,
};

/// Target rows per `DataPageV2` for multi-page indexed columns (`key`, `size`,
/// `last_modified`) so DuckDB / Spark / Polars / PyArrow can prune at 16k-row
/// page granularity inside each Row Group via `ColumnIndex` + `OffsetIndex`.
const PAGE_INDEX_ROWS: usize = 16_384;

/// Payload body for an [`EncodedColumnChunk`]: either empty (compressed
/// payload lives in `prefix`), a single `Bytes` buffer, or zero-copy moved
/// page slices (`Many`) streamed via vectored `writev` without an intermediate
/// 1.6 MiB row-group concatenation copy.
pub(crate) enum ChunkBody {
    Empty,
    One(Bytes),
    Many(Vec<Bytes>),
}

impl ChunkBody {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(b) => b.len(),
            Self::Many(v) => v.iter().map(Bytes::len).sum(),
        }
    }

    #[inline]
    pub(crate) fn push_into(self, out: &mut Vec<Bytes>) {
        match self {
            Self::Empty => {}
            Self::One(b) => {
                if !b.is_empty() {
                    out.push(b);
                }
            }
            Self::Many(v) => {
                for b in v {
                    if !b.is_empty() {
                        out.push(b);
                    }
                }
            }
        }
    }
}

/// One pre-encoded column chunk ready to stream directly to the output sink:
/// `prefix` carries the optional `DictionaryPage`, `DataPageV2` header, and
/// definition levels; `body` carries the `DataPageV2` values payload (zero-copy
/// `ChunkBody::One` or `ChunkBody::Many` for uncompressed columns such as
/// high-entropy `etag_md5`).
pub(crate) struct EncodedColumnChunk {
    pub(crate) prefix: Vec<u8>,
    pub(crate) body: ChunkBody,
    pub(crate) meta: ColumnChunkMeta,
}

/// One pre-encoded row group (column chunks + row count + verified key order).
pub(crate) struct EncodedRowGroup {
    pub(crate) num_rows: usize,
    pub(crate) chunks: Vec<EncodedColumnChunk>,
    pub(crate) sorted_by_key: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CompressionConfig {
    pub(crate) codec: CompressionCodec,
    pub(crate) zstd_level: Option<i32>,
}

impl CompressionConfig {
    pub(crate) const UNCOMPRESSED: Self = Self {
        codec: CompressionCodec::Uncompressed,
        zstd_level: None,
    };

    pub(crate) const fn zstd(level: i32) -> Self {
        Self {
            codec: CompressionCodec::Zstd,
            zstd_level: Some(level),
        }
    }
}

// ── Thread-local reusable ZSTD compressor & scratch buffers ─

struct CachedZstd {
    level: i32,
    compressor: zstd::bulk::Compressor<'static>,
}

/// Maximum retained capacity of `LOCAL_COMPRESS_SCRATCH` per blocking thread
/// so 16 parallel encoding threads retain at most ~128 MiB steady-state
/// instead of 512 MiB after a rare huge column.
const MAX_LOCAL_COMPRESS_SCRATCH_CAP: usize = 8 * 1024 * 1024;

thread_local! {
    static LOCAL_ZSTD: RefCell<Option<CachedZstd>> = const { RefCell::new(None) };
    static LOCAL_ZSTD_CCTX: RefCell<Option<(i32, zstd::zstd_safe::CCtx<'static>)>> =
        const { RefCell::new(None) };
    static LOCAL_PROBE_SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    static LOCAL_COMPRESS_SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

fn zstd_compress_into(level: i32, src: &[u8], dst: &mut Vec<u8>) -> Result<(), String> {
    LOCAL_ZSTD.with(|slot| {
        let mut guard = slot.borrow_mut();
        let cached = match guard.as_mut() {
            Some(c) if c.level == level => c,
            _ => {
                let comp = zstd::bulk::Compressor::new(level)
                    .map_err(|e| format!("ZSTD compressor init failed: {e}"))?;
                *guard = Some(CachedZstd {
                    level,
                    compressor: comp,
                });
                guard.as_mut().expect("just initialized")
            }
        };
        dst.clear();
        dst.reserve(zstd::zstd_safe::compress_bound(src.len()));
        cached
            .compressor
            .compress_to_buffer(src, dst)
            .map_err(|e| format!("ZSTD compress failed: {e}"))?;
        Ok(())
    })
}

/// Compress multiple contiguous slices into one standard Zstd frame without
/// concatenating them into a temporary buffer first (zero `unsafe`).
fn zstd_compress_slices_into(
    level: i32,
    slices: &[&[u8]],
    total_len: usize,
    dst: &mut Vec<u8>,
) -> Result<(), String> {
    use zstd::zstd_safe::zstd_sys::ZSTD_EndDirective;
    use zstd::zstd_safe::{CCtx, CParameter, InBuffer, OutBuffer, ResetDirective};
    LOCAL_ZSTD_CCTX.with(|slot| {
        let mut guard = slot.borrow_mut();
        let cctx = match guard.as_mut() {
            Some((cached_level, ctx)) if *cached_level == level => {
                ctx.reset(ResetDirective::SessionOnly)
                    .map_err(|code| format!("ZSTD stream reset failed: {code}"))?;
                ctx
            }
            _ => {
                let mut ctx = CCtx::create();
                ctx.set_parameter(CParameter::CompressionLevel(level))
                    .map_err(|code| format!("ZSTD stream level failed: {code}"))?;
                *guard = Some((level, ctx));
                &mut guard.as_mut().expect("just initialized").1
            }
        };
        dst.clear();
        dst.reserve(zstd::zstd_safe::compress_bound(total_len));
        if slices.len() == 1 {
            cctx.compress2(dst, slices[0])
                .map_err(|code| format!("ZSTD compress2 failed: {code}"))?;
            return Ok(());
        }
        cctx.set_pledged_src_size(Some(total_len as u64))
            .map_err(|code| format!("ZSTD pledged size failed: {code}"))?;
        let empty_fallback: [&[u8]; 1] = [&[]];
        let input_slices: &[&[u8]] = if slices.is_empty() {
            &empty_fallback
        } else {
            slices
        };
        let mut out = OutBuffer::around_pos(dst, 0);
        for (idx, slice) in input_slices.iter().enumerate() {
            let is_last = idx + 1 == input_slices.len();
            let mut input = InBuffer::around(slice);
            let mode = if is_last {
                ZSTD_EndDirective::ZSTD_e_end
            } else {
                ZSTD_EndDirective::ZSTD_e_continue
            };
            loop {
                let rem = cctx
                    .compress_stream2(&mut out, &mut input, mode)
                    .map_err(|code| format!("ZSTD stream compress failed: {code}"))?;
                if input.pos() >= slice.len() && (!is_last || rem == 0) {
                    break;
                }
                if out.pos() == out.capacity() {
                    let pos = out.pos();
                    let _ = out;
                    dst.reserve(64 * 1024);
                    out = OutBuffer::around_pos(dst, pos);
                }
            }
        }
        Ok(())
    })
}

// ── Low-Level Parquet v2 Bit / Varint / RLE / Delta Encoders ─

use crate::parquet_thrift::{put_uleb128, put_zigzag_i64};
use crate::utils::common_prefix_len;

#[inline]
fn bit_width_u64(v: u64) -> u8 {
    (64 - v.leading_zeros()) as u8
}

#[inline]
fn bit_width_u32(v: u32) -> u8 {
    (32 - v.leading_zeros()) as u8
}

/// Pack 32 `u32` values (each fitting in `bw` bits, `1 <= bw <= 32`) LSB-first
/// into `4 * bw` bytes appended to `out` with zero pre-zeroing.
#[inline]
fn pack_32_u32(out: &mut Vec<u8>, vals: &[u32; 32], bw: u8) {
    if bw == 0 {
        return;
    }
    let bw_usize = bw as usize;
    out.reserve(bw_usize * 4);
    if bw_usize <= 8 {
        // 8 values of width <= 8 fit in a single u64 and align to `bw` exact bytes.
        for g in 0..4 {
            let v = &vals[g * 8..g * 8 + 8];
            let acc = (v[0] as u64)
                | ((v[1] as u64) << bw_usize)
                | ((v[2] as u64) << (bw_usize * 2))
                | ((v[3] as u64) << (bw_usize * 3))
                | ((v[4] as u64) << (bw_usize * 4))
                | ((v[5] as u64) << (bw_usize * 5))
                | ((v[6] as u64) << (bw_usize * 6))
                | ((v[7] as u64) << (bw_usize * 7));
            let bytes = acc.to_le_bytes();
            out.extend_from_slice(&bytes[..bw_usize]);
        }
    } else {
        // General 9..=32 bit width in a single u64 accumulator (bits_in_acc <= 31 + 32 = 63).
        let mut acc: u64 = 0;
        let mut bits_in_acc = 0usize;
        for &v in vals {
            acc |= (v as u64) << bits_in_acc;
            bits_in_acc += bw_usize;
            if bits_in_acc >= 32 {
                out.extend_from_slice(&(acc as u32).to_le_bytes());
                acc >>= 32;
                bits_in_acc -= 32;
            }
        }
        debug_assert_eq!(bits_in_acc, 0);
    }
}

/// Pack 32 `u64` values (each fitting in `bw` bits, `1 <= bw <= 64`) LSB-first
/// into `4 * bw` bytes appended to `out` with zero pre-zeroing.
#[inline]
fn pack_32_values(out: &mut Vec<u8>, vals: &[u64; 32], bw: u8) {
    if bw == 0 {
        return;
    }
    let bw_usize = bw as usize;
    out.reserve(bw_usize * 4);
    if bw_usize <= 8 {
        for g in 0..4 {
            let v = &vals[g * 8..g * 8 + 8];
            let acc = v[0]
                | (v[1] << bw_usize)
                | (v[2] << (bw_usize * 2))
                | (v[3] << (bw_usize * 3))
                | (v[4] << (bw_usize * 4))
                | (v[5] << (bw_usize * 5))
                | (v[6] << (bw_usize * 6))
                | (v[7] << (bw_usize * 7));
            let bytes = acc.to_le_bytes();
            out.extend_from_slice(&bytes[..bw_usize]);
        }
    } else {
        let mut acc: u128 = 0;
        let mut bits_in_acc = 0usize;
        for &v in vals {
            acc |= (v as u128) << bits_in_acc;
            bits_in_acc += bw_usize;
            while bits_in_acc >= 64 {
                out.extend_from_slice(&(acc as u64).to_le_bytes());
                acc >>= 64;
                bits_in_acc -= 64;
            }
        }
        while bits_in_acc > 0 {
            out.push(acc as u8);
            acc >>= 8;
            bits_in_acc = bits_in_acc.saturating_sub(8);
        }
    }
}

/// Pack 8 `u8` values (each `< (1 << bw)`, `1 <= bw <= 8`) LSB-first into `bw` bytes.
#[inline]
fn pack_8_u8(out: &mut Vec<u8>, vals: &[u8; 8], bw: u8) {
    let bw_usize = bw as usize;
    let mut acc = 0u64;
    let mut shift = 0usize;
    for &v in vals {
        acc |= (v as u64) << shift;
        shift += bw_usize;
    }
    let bytes = acc.to_le_bytes();
    out.extend_from_slice(&bytes[..bw_usize]);
}

/// Parquet RLE/Bit-Packed Hybrid encoder for `u8` values (`1 <= bit_width <= 8`),
/// suitable for definition levels (`bit_width = 1`), booleans (`bit_width = 1`),
/// and dictionary indices (`bit_width = 1..=8`).
struct RleU8Encoder {
    bit_width: u8,
    out: Vec<u8>,
    run_val: u8,
    run_len: usize,
    /// Buffered literal values waiting for a bit-packed run (flushed in groups of 8).
    literals: Vec<u8>,
}

impl RleU8Encoder {
    fn new(bit_width: u8, cap: usize) -> Self {
        debug_assert!((1..=8).contains(&bit_width));
        Self {
            bit_width,
            out: Vec::with_capacity(cap),
            run_val: 0,
            run_len: 0,
            literals: Vec::new(),
        }
    }

    #[inline]
    fn put_run(&mut self, val: u8, count: usize) {
        if count == 0 {
            return;
        }
        if self.run_len > 0 && self.run_val == val {
            self.run_len += count;
            if self.run_len >= 8 && !self.literals.is_empty() {
                self.flush_literals_exact();
            }
            return;
        }
        if count >= 8 {
            self.flush_pending();
            self.emit_rle_run(val, count);
            return;
        }
        for _ in 0..count {
            self.put(val);
        }
    }

    #[inline]
    fn put(&mut self, val: u8) {
        if self.run_len == 0 {
            self.run_val = val;
            self.run_len = 1;
            return;
        }
        if val == self.run_val {
            self.run_len += 1;
            if self.run_len == 8 && !self.literals.is_empty() {
                self.flush_literals_exact();
            }
            return;
        }
        // Value changed.
        if self.run_len >= 8 {
            self.flush_literals_exact();
            self.emit_rle_run(self.run_val, self.run_len);
        } else {
            for _ in 0..self.run_len {
                self.literals.push(self.run_val);
            }
            // Keep max bit-packed run <= 504 values (63 groups of 8 -> 1-byte header).
            if self.literals.len() >= 504 {
                let groups = self.literals.len() / 8;
                self.emit_bitpacked_prefix(groups);
            }
        }
        self.run_val = val;
        self.run_len = 1;
    }

    fn emit_rle_run(&mut self, val: u8, count: usize) {
        put_uleb128(&mut self.out, (count as u64) << 1);
        self.out.push(val);
    }

    fn emit_bitpacked_prefix(&mut self, mut groups: usize) {
        while groups > 0 {
            let chunk_groups = groups.min(63);
            let n = chunk_groups * 8;
            put_uleb128(&mut self.out, ((chunk_groups as u64) << 1) | 1);
            for g in 0..chunk_groups {
                let chunk: [u8; 8] = self.literals[g * 8..(g + 1) * 8]
                    .try_into()
                    .expect("exact 8-byte chunk");
                pack_8_u8(&mut self.out, &chunk, self.bit_width);
            }
            self.literals.drain(..n);
            groups -= chunk_groups;
        }
    }

    /// Flush all buffered literals with exact value count (never zero-padding
    /// a partial 8-value bit-packed group mid-stream): full 8-value groups are
    /// bit-packed and any remaining 1..=7 values are emitted as exact RLE runs.
    fn flush_literals_exact(&mut self) {
        if self.literals.is_empty() {
            return;
        }
        let full_groups = self.literals.len() / 8;
        if full_groups > 0 {
            self.emit_bitpacked_prefix(full_groups);
        }
        if !self.literals.is_empty() {
            let mut i = 0;
            while i < self.literals.len() {
                let v = self.literals[i];
                let mut j = i + 1;
                while j < self.literals.len() && self.literals[j] == v {
                    j += 1;
                }
                self.emit_rle_run(v, j - i);
                i = j;
            }
            self.literals.clear();
        }
    }

    fn flush_pending(&mut self) {
        if self.run_len >= 8 {
            self.flush_literals_exact();
            self.emit_rle_run(self.run_val, self.run_len);
            self.run_len = 0;
        } else if self.run_len > 0 {
            if self.literals.is_empty() {
                self.emit_rle_run(self.run_val, self.run_len);
                self.run_len = 0;
            } else {
                for _ in 0..self.run_len {
                    self.literals.push(self.run_val);
                }
                self.run_len = 0;
                self.flush_literals_exact();
            }
        } else {
            self.flush_literals_exact();
        }
    }

    fn finish(mut self) -> Vec<u8> {
        self.flush_pending();
        self.out
    }
}

/// Encode `n` identical 1-bit definition levels (`0` or `1`) in O(1) time (3–4 bytes).
#[inline]
fn encode_constant_def_levels(n: usize, level: u8) -> Vec<u8> {
    if n == 0 {
        return Vec::new();
    }
    let mut buf = Vec::with_capacity(6);
    put_uleb128(&mut buf, (n as u64) << 1);
    buf.push(level);
    buf
}

// ── DELTA_BINARY_PACKED Encoders (i64 & i32) ───────────────

struct DeltaI64Encoder {
    out: Vec<u8>,
    count: usize,
    prev: i64,
    block: [i64; 128],
    in_block: usize,
}

impl DeltaI64Encoder {
    fn new(capacity_hint: usize) -> Self {
        Self {
            out: Vec::with_capacity(16 + capacity_hint * 2),
            count: 0,
            prev: 0,
            block: [0; 128],
            in_block: 0,
        }
    }

    #[inline]
    fn put(&mut self, v: i64) {
        if self.count == 0 {
            put_zigzag_i64(&mut self.out, v);
            self.prev = v;
            self.count = 1;
            return;
        }
        self.block[self.in_block] = v.wrapping_sub(self.prev);
        self.prev = v;
        self.count += 1;
        self.in_block += 1;
        if self.in_block == 128 {
            self.flush_block();
        }
    }

    fn flush_block(&mut self) {
        let m = self.in_block;
        if m == 0 {
            return;
        }
        let mut min_delta = i64::MAX;
        for &d in &self.block[..m] {
            if d < min_delta {
                min_delta = d;
            }
        }
        put_zigzag_i64(&mut self.out, min_delta);
        let bw_pos = self.out.len();
        self.out.extend_from_slice(&[0u8; 4]);

        for mb in 0..4 {
            let start = mb * 32;
            if start >= m {
                break;
            }
            let n = (m - start).min(32);
            let mut adj = [0u64; 32];
            let mut or_all = 0u64;
            for j in 0..n {
                let a = self.block[start + j].wrapping_sub(min_delta) as u64;
                adj[j] = a;
                or_all |= a;
            }
            let bw = bit_width_u64(or_all);
            self.out[bw_pos + mb] = bw;
            if bw > 0 {
                pack_32_values(&mut self.out, &adj, bw);
            }
        }
        self.in_block = 0;
    }

    /// Return `(header_buf, header_len, body_slice)` for the exact number of
    /// non-null values pushed so far. When `count == 0` (an all-null page or
    /// empty column), `header` contains the valid 5-byte zero-value
    /// `DELTA_BINARY_PACKED` header (`block_size=128, miniblocks=4, count=0,
    /// first_value=0`) so readers calling `InitHeader()` never hit EOF.
    fn finish_parts(&mut self) -> ([u8; 16], usize, &[u8]) {
        self.flush_block();
        let mut hdr = [0u8; 16];
        let mut hlen = 0usize;
        let push_uleb = |buf: &mut [u8; 16], len: &mut usize, mut v: u64| {
            loop {
                let mut byte = (v & 0x7f) as u8;
                v >>= 7;
                if v != 0 {
                    byte |= 0x80;
                }
                buf[*len] = byte;
                *len += 1;
                if v == 0 {
                    break;
                }
            }
        };
        push_uleb(&mut hdr, &mut hlen, 128);
        push_uleb(&mut hdr, &mut hlen, 4);
        push_uleb(&mut hdr, &mut hlen, self.count as u64);
        if self.count == 0 {
            hdr[hlen] = 0; // zigzag(first_value = 0)
            hlen += 1;
        }
        (hdr, hlen, &self.out)
    }

    fn reset(&mut self) {
        self.out.clear();
        self.count = 0;
        self.prev = 0;
        self.in_block = 0;
    }

    fn finish(mut self) -> Vec<u8> {
        let (hdr, hlen, body) = self.finish_parts();
        let mut combined = Vec::with_capacity(hlen + body.len());
        combined.extend_from_slice(&hdr[..hlen]);
        combined.extend_from_slice(body);
        combined
    }
}

struct DeltaI32Encoder {
    out: Vec<u8>,
    started: bool,
    prev: i32,
    block: [i32; 128],
    in_block: usize,
}

impl DeltaI32Encoder {
    fn with_buf(mut out: Vec<u8>, total_count: usize) -> Self {
        put_uleb128(&mut out, 128);
        put_uleb128(&mut out, 4);
        put_uleb128(&mut out, total_count as u64);
        Self {
            out,
            started: false,
            prev: 0,
            block: [0; 128],
            in_block: 0,
        }
    }

    fn new(total_count: usize) -> Self {
        Self::with_buf(Vec::with_capacity(16 + total_count), total_count)
    }

    #[inline]
    fn put(&mut self, v: i32) {
        if !self.started {
            put_zigzag_i64(&mut self.out, i64::from(v));
            self.prev = v;
            self.started = true;
            return;
        }
        self.block[self.in_block] = v.wrapping_sub(self.prev);
        self.prev = v;
        self.in_block += 1;
        if self.in_block == 128 {
            self.flush_block();
        }
    }

    fn flush_block(&mut self) {
        let m = self.in_block;
        if m == 0 {
            return;
        }
        let mut min_delta = i32::MAX;
        for &d in &self.block[..m] {
            if d < min_delta {
                min_delta = d;
            }
        }
        put_zigzag_i64(&mut self.out, i64::from(min_delta));
        let bw_pos = self.out.len();
        self.out.extend_from_slice(&[0u8; 4]);

        for mb in 0..4 {
            let start = mb * 32;
            if start >= m {
                break;
            }
            let n = (m - start).min(32);
            let mut adj = [0u32; 32];
            let mut or_all = 0u32;
            for j in 0..n {
                let a = self.block[start + j].wrapping_sub(min_delta) as u32;
                adj[j] = a;
                or_all |= a;
            }
            let bw = bit_width_u32(or_all);
            self.out[bw_pos + mb] = bw;
            if bw > 0 {
                pack_32_u32(&mut self.out, &adj, bw);
            }
        }
        self.in_block = 0;
    }

    fn finish_slice(&mut self) -> &[u8] {
        if !self.started {
            put_zigzag_i64(&mut self.out, 0);
            self.started = true;
        }
        self.flush_block();
        &self.out
    }

    fn reset(&mut self, total_count: usize) {
        self.out.clear();
        put_uleb128(&mut self.out, 128);
        put_uleb128(&mut self.out, 4);
        put_uleb128(&mut self.out, total_count as u64);
        self.started = false;
        self.prev = 0;
        self.in_block = 0;
    }

    fn finish(mut self) -> Vec<u8> {
        let _ = self.finish_slice();
        self.out
    }
}

/// O(n/128) constant-zero `DELTA_BINARY_PACKED` INT32 encoder (e.g. single-part `etag_parts`).
fn encode_delta_i32_all_zeros(n: usize) -> Vec<u8> {
    let blocks = if n <= 1 { 0 } else { (n - 1).div_ceil(128) };
    let mut out = Vec::with_capacity(16 + blocks * 5);
    put_uleb128(&mut out, 128);
    put_uleb128(&mut out, 4);
    put_uleb128(&mut out, n as u64);
    put_zigzag_i64(&mut out, 0); // first value = 0 (required even when n == 0)
    // Each block of all-zero deltas: min_delta = 0 (1 byte), bit_widths = [0, 0, 0, 0] (4 bytes).
    out.resize(out.len() + blocks * 5, 0);
    out
}

// ── Page & Column Chunk Finalizer ──────────────────────────

/// Finalize a column chunk containing a single `DataPageV2` (optionally preceded
/// by a `DictionaryPage`) into an `EncodedColumnChunk` whose `prefix` holds the
/// page headers + definition levels and whose `body` holds the values payload
/// (zero-copy `Bytes::from(values_raw)` when uncompressed).
#[allow(clippy::too_many_arguments)]
fn finalize_column_chunk(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    dict_raw: Option<(Vec<u8>, u32)>,
    def_levels: Vec<u8>,
    values_raw: Vec<u8>,
    encoding: Encoding,
    num_rows: usize,
    num_nulls: usize,
    statistics: Option<ColumnStats>,
    unencoded_byte_array_bytes: Option<i64>,
) -> Result<EncodedColumnChunk, String> {
    let mut encodings: Vec<Encoding> = Vec::with_capacity(2);
    let mut encoding_stats: Vec<PageEncodingStat> = Vec::with_capacity(2);
    let mut total_compressed_size: usize = 0;
    let mut total_uncompressed_size: usize = 0;

    let def_len = def_levels.len();
    let uncomp_size = def_len + values_raw.len();
    let uncomp_size_i32 =
        i32::try_from(uncomp_size).map_err(|_| "Parquet data page exceeds i32::MAX")?;
    let num_rows_i32 =
        i32::try_from(num_rows).map_err(|_| "Parquet row group exceeds i32::MAX rows")?;
    let num_nulls_i32 =
        i32::try_from(num_nulls).map_err(|_| "Parquet null count exceeds i32::MAX")?;
    let def_len_i32 = i32::try_from(def_len).map_err(|_| "Parquet def_levels exceeds i32::MAX")?;
    let skip_tiny_dict_zstd = dict_raw
        .as_ref()
        .is_some_and(|(d, _)| d.len() <= 64 && values_raw.len() <= 64);

    // 1. Optional DictionaryPage (MUST use column chunk's codec when compressed).
    let mut dict_compressed = false;
    let dict_encoded: Option<(Vec<u8>, Vec<u8>)> =
        if let Some((dict_bytes, dict_num_values)) = dict_raw {
            let uncomp_len = dict_bytes.len();
            let uncomp_dict_i32 = i32::try_from(uncomp_len)
                .map_err(|_| "Parquet dictionary page exceeds i32::MAX")?;
            let dict_count_i32 = i32::try_from(dict_num_values)
                .map_err(|_| "Parquet dictionary count exceeds i32")?;
            let payload = if let Some(lvl) = compression.zstd_level
                && !skip_tiny_dict_zstd
            {
                let mut comp = Vec::with_capacity(zstd::zstd_safe::compress_bound(uncomp_len));
                zstd_compress_into(lvl, &dict_bytes, &mut comp)?;
                drop(dict_bytes);
                dict_compressed = true;
                comp
            } else {
                dict_bytes
            };
            let mut hdr = Vec::with_capacity(32);
            write_dictionary_page_header(
                &mut hdr,
                uncomp_dict_i32,
                i32::try_from(payload.len())
                    .map_err(|_| "Parquet compressed dictionary page exceeds i32::MAX")?,
                dict_count_i32,
            );
            total_uncompressed_size += hdr.len() + uncomp_len;
            total_compressed_size += hdr.len() + payload.len();
            encodings.push(Encoding::Plain);
            encoding_stats.push(PageEncodingStat {
                page_type: PageType::DictionaryPage,
                encoding: Encoding::Plain,
                count: 1,
            });
            Some((hdr, payload))
        } else {
            None
        };

    // 2. DataPageV2: `[def_levels][compressed_or_raw values]`.
    // Compress via thread-local scratch (zero per-column mmap/munmap) and pack
    // compressed chunks directly into one contiguous buffer (1 allocation,
    // 1 async write), while keeping uncompressed payloads (e.g. 16 MiB random
    // etag_md5) zero-copy via `Bytes::from(values_raw)`.
    let mut values_opt = Some(values_raw);
    let mut data_hdr = Vec::with_capacity(40);
    let mut compressed_out: Option<(Vec<u8>, usize)> = None;

    if let Some(lvl) = compression.zstd_level
        && !skip_tiny_dict_zstd
        && !values_opt.as_ref().expect("values_raw present").is_empty()
    {
        compressed_out =
            LOCAL_COMPRESS_SCRATCH.with(|slot| -> Result<Option<(Vec<u8>, usize)>, String> {
                let mut scratch = slot.borrow_mut();
                scratch.clear();
                let raw_ref = values_opt.as_ref().expect("values_raw present");
                zstd_compress_into(lvl, raw_ref, &mut scratch)?;
                let out = if scratch.len() < raw_ref.len() {
                    // Drop uncompressed payload before allocating `combined` to bound peak RSS.
                    drop(values_opt.take());
                    let val_len = scratch.len();
                    write_data_page_v2_header(
                        &mut data_hdr,
                        uncomp_size_i32,
                        i32::try_from(def_len + val_len)
                            .map_err(|_| "Parquet compressed data page exceeds i32::MAX")?,
                        num_rows_i32,
                        num_nulls_i32,
                        num_rows_i32,
                        encoding,
                        def_len_i32,
                        true,
                    );
                    let dict_len = dict_encoded
                        .as_ref()
                        .map_or(0, |(dh, dp)| dh.len() + dp.len());
                    let mut combined =
                        Vec::with_capacity(dict_len + data_hdr.len() + def_len + val_len);
                    if let Some((dh, dp)) = dict_encoded.as_ref() {
                        combined.extend_from_slice(dh);
                        combined.extend_from_slice(dp);
                    }
                    combined.extend_from_slice(&data_hdr);
                    combined.extend_from_slice(&def_levels);
                    combined.extend_from_slice(&scratch);
                    Some((combined, val_len))
                } else {
                    None
                };
                if scratch.capacity() > MAX_LOCAL_COMPRESS_SCRATCH_CAP {
                    scratch.clear();
                    scratch.shrink_to(4 * 1024 * 1024);
                }
                Ok(out)
            })?;
    }

    let data_compressed = compressed_out.is_some();
    let (prefix, body, val_len) = match compressed_out {
        Some((combined, val_len)) => (combined, ChunkBody::Empty, val_len),
        None => {
            let raw = values_opt.expect("values_raw retained when uncompressed");
            let val_len = raw.len();
            write_data_page_v2_header(
                &mut data_hdr,
                uncomp_size_i32,
                uncomp_size_i32,
                num_rows_i32,
                num_nulls_i32,
                num_rows_i32,
                encoding,
                def_len_i32,
                false,
            );
            let dict_len = dict_encoded
                .as_ref()
                .map_or(0, |(dh, dp)| dh.len() + dp.len());
            let mut prefix = Vec::with_capacity(dict_len + data_hdr.len() + def_len);
            if let Some((dh, dp)) = dict_encoded.as_ref() {
                prefix.extend_from_slice(dh);
                prefix.extend_from_slice(dp);
            }
            prefix.extend_from_slice(&data_hdr);
            prefix.extend_from_slice(&def_levels);
            let body = if raw.is_empty() {
                ChunkBody::Empty
            } else {
                ChunkBody::One(Bytes::from(raw))
            };
            (prefix, body, val_len)
        }
    };
    total_uncompressed_size += data_hdr.len() + uncomp_size;
    total_compressed_size += data_hdr.len() + def_len + val_len;
    if def_len > 0 && !encodings.contains(&Encoding::Rle) && encoding != Encoding::Rle {
        encodings.push(Encoding::Rle);
    }
    encodings.push(encoding);
    encoding_stats.push(PageEncodingStat {
        page_type: PageType::DataPageV2,
        encoding,
        count: 1,
    });

    let (rel_dict_page_offset, rel_data_page_offset) = match &dict_encoded {
        Some((dh, dp)) => (Some(0i64), (dh.len() + dp.len()) as i64),
        None => (None, 0i64),
    };
    let codec = if !dict_compressed && !data_compressed {
        CompressionCodec::Uncompressed
    } else {
        compression.codec
    };
    debug_assert_eq!(prefix.len() + body.len(), total_compressed_size);

    let data_page_compressed_size = i32::try_from(data_hdr.len() + def_len + val_len)
        .map_err(|_| "Parquet compressed data page exceeds i32::MAX")?;
    let page_index = ColumnPageIndex::single_page(
        rel_data_page_offset,
        data_page_compressed_size,
        statistics.as_ref(),
        num_rows,
        num_nulls,
        BoundaryOrder::Unordered,
    );

    Ok(EncodedColumnChunk {
        prefix,
        body,
        meta: ColumnChunkMeta {
            col,
            codec,
            encodings,
            encoding_stats,
            num_values: num_rows as i64,
            total_uncompressed_size: total_uncompressed_size as i64,
            total_compressed_size: total_compressed_size as i64,
            rel_data_page_offset,
            rel_dict_page_offset,
            statistics,
            unencoded_byte_array_data_bytes: unencoded_byte_array_bytes,
            page_index,
        },
    })
}

/// Accumulates multiple `DataPageV2` pages into one contiguous column chunk
/// while recording exact per-page `ColumnIndex` and `OffsetIndex` metadata.
struct MultiPageBuilder {
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    encoding: Encoding,
    out: Vec<u8>,
    data_hdr: Vec<u8>,
    pages: Vec<PageIndexEntry>,
    total_rows: usize,
    total_uncompressed_size: usize,
    any_compressed: bool,
    has_def_levels: bool,
}

impl MultiPageBuilder {
    fn new(
        col: &'static ColumnSpec,
        compression: CompressionConfig,
        encoding: Encoding,
        est_bytes: usize,
        est_pages: usize,
    ) -> Self {
        Self {
            col,
            compression,
            encoding,
            out: Vec::with_capacity(est_bytes),
            data_hdr: Vec::with_capacity(48),
            pages: Vec::with_capacity(est_pages),
            total_rows: 0,
            total_uncompressed_size: 0,
            any_compressed: false,
            has_def_levels: false,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn push_page_slices(
        &mut self,
        def_levels: &[u8],
        value_slices: &[&[u8]],
        num_rows: usize,
        num_nulls: usize,
        min_value: Option<Vec<u8>>,
        max_value: Option<Vec<u8>>,
    ) -> Result<(), String> {
        let def_len = def_levels.len();
        if def_len > 0 {
            self.has_def_levels = true;
        }
        let val_raw_len: usize = value_slices.iter().map(|s| s.len()).sum();
        let uncomp_size = def_len + val_raw_len;
        let uncomp_size_i32 =
            i32::try_from(uncomp_size).map_err(|_| "Parquet data page exceeds i32::MAX")?;
        let num_rows_i32 =
            i32::try_from(num_rows).map_err(|_| "Parquet data page exceeds i32::MAX rows")?;
        let num_nulls_i32 =
            i32::try_from(num_nulls).map_err(|_| "Parquet null count exceeds i32::MAX")?;
        let def_len_i32 =
            i32::try_from(def_len).map_err(|_| "Parquet def_levels exceeds i32::MAX")?;

        let rel_offset = self.out.len() as i64;
        let first_row_index = self.total_rows as i64;
        self.data_hdr.clear();
        let mut wrote_compressed = false;

        if let Some(lvl) = self.compression.zstd_level
            && val_raw_len > 128
        {
            wrote_compressed = LOCAL_COMPRESS_SCRATCH.with(|slot| -> Result<bool, String> {
                let mut scratch = slot.borrow_mut();
                zstd_compress_slices_into(lvl, value_slices, val_raw_len, &mut scratch)?;
                let used = if scratch.len() < val_raw_len {
                    write_data_page_v2_header(
                        &mut self.data_hdr,
                        uncomp_size_i32,
                        i32::try_from(def_len + scratch.len())
                            .map_err(|_| "Parquet compressed data page exceeds i32::MAX")?,
                        num_rows_i32,
                        num_nulls_i32,
                        num_rows_i32,
                        self.encoding,
                        def_len_i32,
                        true,
                    );
                    self.out.extend_from_slice(&self.data_hdr);
                    self.out.extend_from_slice(def_levels);
                    self.out.extend_from_slice(&scratch);
                    true
                } else {
                    false
                };
                if scratch.capacity() > MAX_LOCAL_COMPRESS_SCRATCH_CAP {
                    scratch.clear();
                    scratch.shrink_to(4 * 1024 * 1024);
                }
                Ok(used)
            })?;
        }

        if wrote_compressed {
            self.any_compressed = true;
        } else {
            write_data_page_v2_header(
                &mut self.data_hdr,
                uncomp_size_i32,
                uncomp_size_i32,
                num_rows_i32,
                num_nulls_i32,
                num_rows_i32,
                self.encoding,
                def_len_i32,
                false,
            );
            self.out.extend_from_slice(&self.data_hdr);
            self.out.extend_from_slice(def_levels);
            for s in value_slices {
                self.out.extend_from_slice(s);
            }
        }

        let compressed_size = i32::try_from(self.out.len() as i64 - rel_offset)
            .map_err(|_| "Parquet page size exceeds i32::MAX")?;
        self.total_uncompressed_size += self.data_hdr.len() + uncomp_size;
        self.total_rows += num_rows;

        let null_page = num_nulls == num_rows;
        self.pages.push(PageIndexEntry {
            rel_offset,
            compressed_size,
            first_row_index,
            null_page,
            min_value: if null_page {
                Vec::new()
            } else {
                min_value.unwrap_or_default()
            },
            max_value: if null_page {
                Vec::new()
            } else {
                max_value.unwrap_or_default()
            },
            null_count: num_nulls as i64,
        });
        Ok(())
    }

    fn finish(
        self,
        statistics: Option<ColumnStats>,
        unencoded_byte_array_data_bytes: Option<i64>,
        boundary_order: BoundaryOrder,
    ) -> EncodedColumnChunk {
        let mut encodings = Vec::with_capacity(2);
        if self.has_def_levels && self.encoding != Encoding::Rle {
            encodings.push(Encoding::Rle);
        }
        encodings.push(self.encoding);
        let page_count = self.pages.len() as i32;
        let total_compressed_size = self.out.len();
        let codec = if self.any_compressed {
            self.compression.codec
        } else {
            CompressionCodec::Uncompressed
        };
        let page_index = (!self.pages.is_empty()).then_some(ColumnPageIndex {
            pages: self.pages,
            boundary_order,
        });
        EncodedColumnChunk {
            prefix: self.out,
            body: ChunkBody::Empty,
            meta: ColumnChunkMeta {
                col: self.col,
                codec,
                encodings,
                encoding_stats: vec![PageEncodingStat {
                    page_type: PageType::DataPageV2,
                    encoding: self.encoding,
                    count: page_count,
                }],
                num_values: self.total_rows as i64,
                total_uncompressed_size: self.total_uncompressed_size as i64,
                total_compressed_size: total_compressed_size as i64,
                rel_data_page_offset: 0,
                rel_dict_page_offset: None,
                statistics,
                unencoded_byte_array_data_bytes,
                page_index,
            },
        }
    }
}

/// Fast O(1) all-null optional column chunk (e.g. `etag_other` / `version_id`).
fn encode_all_null_column(
    col: &'static ColumnSpec,
    num_rows: usize,
) -> Result<EncodedColumnChunk, String> {
    let def_levels = encode_constant_def_levels(num_rows, 0);
    finalize_column_chunk(
        col,
        CompressionConfig::UNCOMPRESSED,
        None,
        def_levels,
        Vec::new(),
        Encoding::Plain,
        num_rows,
        num_rows,
        Some(ColumnStats::bytes(None, None, None, num_rows as i64)),
        None,
    )
}

// ── Specialized Column Encoders ────────────────────────────

/// Encode `key` (`BYTE_ARRAY`, `REQUIRED`, `DELTA_BYTE_ARRAY`) across key arenas
/// in `PAGE_INDEX_ROWS`-row `DataPageV2` pages, returning `(chunk, sorted_by_key)`
/// where `sorted_by_key` is verified across every adjacent key pair (`prev <= cur`).
fn encode_keys_column<'a, I>(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    arenas: I,
    total_rows: usize,
    total_key_bytes: usize,
) -> Result<(EncodedColumnChunk, bool), String>
where
    I: IntoIterator<Item = (&'a [u8], &'a [i32])>,
{
    if total_rows == 0 {
        let mut pfx = DeltaI32Encoder::new(0).finish();
        let sfx = DeltaI32Encoder::new(0).finish();
        pfx.extend_from_slice(&sfx);
        return finalize_column_chunk(
            col,
            CompressionConfig::UNCOMPRESSED,
            None,
            Vec::new(),
            pfx,
            Encoding::DeltaByteArray,
            0,
            0,
            Some(ColumnStats::bytes(None, None, None, 0)),
            Some(0),
        )
        .map(|chunk| (chunk, true));
    }

    let est_pages = total_rows.div_ceil(PAGE_INDEX_ROWS).max(1);
    let mut builder = MultiPageBuilder::new(
        col,
        compression,
        Encoding::DeltaByteArray,
        total_key_bytes / 2 + 128 * est_pages,
        est_pages,
    );

    let mut page_cap = total_rows.min(PAGE_INDEX_ROWS);
    let mut prefix_enc = DeltaI32Encoder::new(page_cap);
    let mut suffix_enc = DeltaI32Encoder::new(page_cap);
    let mut suffixes = Vec::with_capacity((total_key_bytes / est_pages) / 3 + 64);
    let mut page_rows = 0usize;
    let mut page_prev: &[u8] = &[];
    let mut page_min: Option<&[u8]> = None;
    let mut page_max: Option<&[u8]> = None;

    let mut prev_global: &[u8] = &[];
    let mut has_prev_global = false;
    let mut sorted_asc = true;
    let mut min_key: Option<&[u8]> = None;
    let mut max_key: Option<&[u8]> = None;
    let mut remaining_rows = total_rows;

    let flush_page = |builder: &mut MultiPageBuilder,
                      prefix_enc: &mut DeltaI32Encoder,
                      suffix_enc: &mut DeltaI32Encoder,
                      suffixes: &mut Vec<u8>,
                      page_rows: &mut usize,
                      page_prev: &mut &[u8],
                      page_min: &mut Option<&[u8]>,
                      page_max: &mut Option<&[u8]>,
                      next_cap: usize|
     -> Result<(), String> {
        if *page_rows == 0 {
            return Ok(());
        }
        let pfx_lens = prefix_enc.finish_slice();
        let sfx_lens = suffix_enc.finish_slice();
        let slices: [&[u8]; 3] = [pfx_lens, sfx_lens, suffixes.as_slice()];
        builder.push_page_slices(
            &[],
            &slices,
            *page_rows,
            0,
            page_min.map(<[u8]>::to_vec),
            page_max.map(<[u8]>::to_vec),
        )?;
        if next_cap > 0 {
            prefix_enc.reset(next_cap);
            suffix_enc.reset(next_cap);
        }
        suffixes.clear();
        *page_rows = 0;
        *page_prev = &[];
        *page_min = None;
        *page_max = None;
        Ok(())
    };

    for (data, offsets) in arenas {
        let n = offsets.len().saturating_sub(1);
        for i in 0..n {
            let s = offsets[i] as usize;
            let e = offsets[i + 1] as usize;
            let cur = &data[s..e];
            let pfx = common_prefix_len(page_prev, cur);
            // Derive ascending-order check from the already-computed `pfx` when
            // within the same page (0 extra `memcmp` calls per row!).
            if sorted_asc && has_prev_global {
                let lt_prev = if page_rows > 0 {
                    if pfx < cur.len() && pfx < page_prev.len() {
                        cur[pfx] < page_prev[pfx]
                    } else {
                        cur.len() < page_prev.len()
                    }
                } else {
                    crate::utils::bytes_cmp_fast(cur, prev_global) == std::cmp::Ordering::Less
                };
                if lt_prev {
                    sorted_asc = false;
                }
            }
            if sorted_asc {
                if !has_prev_global {
                    min_key = Some(cur);
                }
                max_key = Some(cur);
                if page_rows == 0 {
                    page_min = Some(cur);
                }
                page_max = Some(cur);
            } else {
                if min_key.is_none_or(|m| {
                    crate::utils::bytes_cmp_fast(cur, m) == std::cmp::Ordering::Less
                }) {
                    min_key = Some(cur);
                }
                if max_key.is_none_or(|m| {
                    crate::utils::bytes_cmp_fast(cur, m) == std::cmp::Ordering::Greater
                }) {
                    max_key = Some(cur);
                }
                if page_min.is_none_or(|m| {
                    crate::utils::bytes_cmp_fast(cur, m) == std::cmp::Ordering::Less
                }) {
                    page_min = Some(cur);
                }
                if page_max.is_none_or(|m| {
                    crate::utils::bytes_cmp_fast(cur, m) == std::cmp::Ordering::Greater
                }) {
                    page_max = Some(cur);
                }
            }
            let sfx = cur.len() - pfx;
            prefix_enc.put(pfx as i32);
            suffix_enc.put(sfx as i32);
            suffixes.extend_from_slice(&cur[pfx..]);
            page_prev = cur;
            prev_global = cur;
            has_prev_global = true;
            page_rows += 1;
            remaining_rows -= 1;

            if page_rows == PAGE_INDEX_ROWS {
                page_cap = remaining_rows.min(PAGE_INDEX_ROWS);
                flush_page(
                    &mut builder,
                    &mut prefix_enc,
                    &mut suffix_enc,
                    &mut suffixes,
                    &mut page_rows,
                    &mut page_prev,
                    &mut page_min,
                    &mut page_max,
                    page_cap,
                )?;
            }
        }
    }

    flush_page(
        &mut builder,
        &mut prefix_enc,
        &mut suffix_enc,
        &mut suffixes,
        &mut page_rows,
        &mut page_prev,
        &mut page_min,
        &mut page_max,
        0,
    )?;

    let stats = ColumnStats::bytes(min_key, max_key, None, 0);
    let boundary_order = if sorted_asc {
        BoundaryOrder::Ascending
    } else {
        BoundaryOrder::Unordered
    };
    Ok((
        builder.finish(Some(stats), Some(total_key_bytes as i64), boundary_order),
        sorted_asc,
    ))
}

/// Monomorphized paged `DELTA_BINARY_PACKED` encoder for required/optional
/// signed (`i64`) and unsigned (`u64`) columns with exact Page Index metadata.
struct PagedDeltaI64Writer<const UNSIGNED: bool, const OPTIONAL: bool> {
    builder: MultiPageBuilder,
    remaining: usize,
    total_rows: usize,
    page_rows: usize,
    page_nulls: usize,
    total_nulls: usize,
    track_nulls: bool,
    pmin: i64,
    pmax: i64,
    min_v: i64,
    max_v: i64,
    def: RleU8Encoder,
    enc: DeltaI64Encoder,
}

impl<const UNSIGNED: bool, const OPTIONAL: bool> PagedDeltaI64Writer<UNSIGNED, OPTIONAL> {
    #[inline]
    const fn init_min() -> i64 {
        if UNSIGNED { u64::MAX as i64 } else { i64::MAX }
    }

    #[inline]
    const fn init_max() -> i64 {
        if UNSIGNED { 0 } else { i64::MIN }
    }

    #[inline]
    fn cmp_lt(a: i64, b: i64) -> bool {
        if UNSIGNED {
            (a as u64) < (b as u64)
        } else {
            a < b
        }
    }

    #[inline]
    fn cmp_gt(a: i64, b: i64) -> bool {
        if UNSIGNED {
            (a as u64) > (b as u64)
        } else {
            a > b
        }
    }

    fn new(
        col: &'static ColumnSpec,
        compression: CompressionConfig,
        total_rows: usize,
        track_nulls: bool,
    ) -> Self {
        let est_pages = total_rows.div_ceil(PAGE_INDEX_ROWS).max(1);
        let init_cap = total_rows.min(PAGE_INDEX_ROWS);
        Self {
            builder: MultiPageBuilder::new(
                col,
                compression,
                Encoding::DeltaBinaryPacked,
                total_rows * 2 + 128 * est_pages,
                est_pages,
            ),
            remaining: total_rows,
            total_rows,
            page_rows: 0,
            page_nulls: 0,
            total_nulls: 0,
            track_nulls: OPTIONAL && track_nulls,
            pmin: Self::init_min(),
            pmax: Self::init_max(),
            min_v: Self::init_min(),
            max_v: Self::init_max(),
            def: RleU8Encoder::new(1, if OPTIONAL && track_nulls { 64 } else { 0 }),
            enc: DeltaI64Encoder::new(init_cap),
        }
    }

    #[inline(always)]
    fn push_value(&mut self, v: i64) -> Result<(), String> {
        if OPTIONAL && self.track_nulls {
            self.def.put(1);
        }
        if Self::cmp_lt(v, self.min_v) {
            self.min_v = v;
        }
        if Self::cmp_gt(v, self.max_v) {
            self.max_v = v;
        }
        if Self::cmp_lt(v, self.pmin) {
            self.pmin = v;
        }
        if Self::cmp_gt(v, self.pmax) {
            self.pmax = v;
        }
        self.enc.put(v);
        self.page_rows += 1;
        self.remaining -= 1;
        if self.page_rows == PAGE_INDEX_ROWS {
            self.flush_page(self.remaining.min(PAGE_INDEX_ROWS))?;
        }
        Ok(())
    }

    #[inline(always)]
    fn push_null(&mut self) -> Result<(), String> {
        self.def.put(0);
        self.page_nulls += 1;
        self.total_nulls += 1;
        self.page_rows += 1;
        self.remaining -= 1;
        if self.page_rows == PAGE_INDEX_ROWS {
            self.flush_page(self.remaining.min(PAGE_INDEX_ROWS))?;
        }
        Ok(())
    }

    fn push_u64_slice(&mut self, mut slice: &[u64]) -> Result<(), String> {
        while !slice.is_empty() {
            let take = (PAGE_INDEX_ROWS - self.page_rows).min(slice.len());
            let (chunk, rest) = slice.split_at(take);
            slice = rest;
            let mut pmin = self.pmin as u64;
            let mut pmax = self.pmax as u64;
            for &v in chunk {
                if v < pmin {
                    pmin = v;
                }
                if v > pmax {
                    pmax = v;
                }
                self.enc.put(v as i64);
            }
            self.pmin = pmin as i64;
            self.pmax = pmax as i64;
            if pmin < (self.min_v as u64) {
                self.min_v = pmin as i64;
            }
            if pmax > (self.max_v as u64) {
                self.max_v = pmax as i64;
            }
            self.page_rows += take;
            self.remaining -= take;
            if self.page_rows == PAGE_INDEX_ROWS {
                self.flush_page(self.remaining.min(PAGE_INDEX_ROWS))?;
            }
        }
        Ok(())
    }

    fn push_i64_slice_non_null(&mut self, mut slice: &[i64]) -> Result<(), String> {
        while !slice.is_empty() {
            let take = (PAGE_INDEX_ROWS - self.page_rows).min(slice.len());
            let (chunk, rest) = slice.split_at(take);
            slice = rest;
            let mut pmin = self.pmin;
            let mut pmax = self.pmax;
            for &v in chunk {
                if v < pmin {
                    pmin = v;
                }
                if v > pmax {
                    pmax = v;
                }
                self.enc.put(v);
            }
            self.pmin = pmin;
            self.pmax = pmax;
            if pmin < self.min_v {
                self.min_v = pmin;
            }
            if pmax > self.max_v {
                self.max_v = pmax;
            }
            self.page_rows += take;
            self.remaining -= take;
            if self.page_rows == PAGE_INDEX_ROWS {
                self.flush_page(self.remaining.min(PAGE_INDEX_ROWS))?;
            }
        }
        Ok(())
    }

    fn flush_page(&mut self, next_cap: usize) -> Result<(), String> {
        if self.page_rows == 0 {
            return Ok(());
        }
        let has_val = self.page_nulls < self.page_rows;
        let def_bytes = if !OPTIONAL {
            Vec::new()
        } else if !self.track_nulls {
            encode_constant_def_levels(self.page_rows, 1)
        } else {
            let prev_def = std::mem::replace(&mut self.def, RleU8Encoder::new(1, 64));
            if self.page_nulls == 0 {
                encode_constant_def_levels(self.page_rows, 1)
            } else if !has_val {
                encode_constant_def_levels(self.page_rows, 0)
            } else {
                prev_def.finish()
            }
        };
        debug_assert_eq!(self.enc.count, self.page_rows - self.page_nulls);
        let (hdr, hdr_len, body) = self.enc.finish_parts();
        let slices: [&[u8]; 2] = [&hdr[..hdr_len], body];
        let val_slices: &[&[u8]] = if body.is_empty() {
            &slices[..1]
        } else {
            &slices[..]
        };
        self.builder.push_page_slices(
            &def_bytes,
            val_slices,
            self.page_rows,
            self.page_nulls,
            has_val.then(|| self.pmin.to_le_bytes().to_vec()),
            has_val.then(|| self.pmax.to_le_bytes().to_vec()),
        )?;
        if next_cap > 0 {
            self.enc.reset();
        }
        self.page_rows = 0;
        self.page_nulls = 0;
        self.pmin = Self::init_min();
        self.pmax = Self::init_max();
        Ok(())
    }

    fn finish(mut self) -> Result<EncodedColumnChunk, String> {
        self.flush_page(0)?;
        let non_null = self.total_rows - self.total_nulls;
        let stats = ColumnStats::i64(
            (non_null > 0).then_some(self.min_v),
            (non_null > 0).then_some(self.max_v),
            self.total_nulls as i64,
        );
        Ok(self
            .builder
            .finish(Some(stats), None, BoundaryOrder::Unordered))
    }
}

/// Encode `size` (`INT64`, `UInt64`, `REQUIRED`, `DELTA_BINARY_PACKED`) in
/// `PAGE_INDEX_ROWS`-row pages with exact Page Index metadata.
fn encode_u64_required_column<'a, I>(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    slices: I,
    total_rows: usize,
) -> Result<EncodedColumnChunk, String>
where
    I: IntoIterator<Item = &'a [u64]>,
{
    if total_rows == 0 {
        return finalize_column_chunk(
            col,
            CompressionConfig::UNCOMPRESSED,
            None,
            Vec::new(),
            DeltaI64Encoder::new(0).finish(),
            Encoding::DeltaBinaryPacked,
            0,
            0,
            Some(ColumnStats::i64(None, None, 0)),
            None,
        );
    }
    let mut w = PagedDeltaI64Writer::<true, false>::new(col, compression, total_rows, false);
    for s in slices {
        w.push_u64_slice(s)?;
    }
    w.finish()
}

/// Encode optional `last_modified` (`INT64`, `Timestamp(MILLIS, UTC)`, `DELTA_BINARY_PACKED`)
/// for `List` / `ListVersions` pages (`LAST_MODIFIED_NULL` means NULL) in
/// `PAGE_INDEX_ROWS`-row pages with exact Page Index metadata.
fn encode_list_last_modified(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    pages: &[ObjectPage],
    total_rows: usize,
) -> Result<EncodedColumnChunk, String> {
    if total_rows == 0 {
        return encode_all_null_column(col, 0);
    }
    let any_zero_hint = pages.iter().any(|p| p.page_hints & PAGE_HINT_ZERO_LM != 0);
    if any_zero_hint
        && !pages
            .iter()
            .any(|p| p.last_modified.iter().any(|&ms| ms != LAST_MODIFIED_NULL))
    {
        return encode_all_null_column(col, total_rows);
    }
    let mut w =
        PagedDeltaI64Writer::<false, true>::new(col, compression, total_rows, any_zero_hint);
    if !any_zero_hint {
        for p in pages {
            w.push_i64_slice_non_null(&p.last_modified)?;
        }
    } else {
        for p in pages {
            for &ms in &p.last_modified {
                if ms != LAST_MODIFIED_NULL {
                    w.push_value(ms)?;
                } else {
                    w.push_null()?;
                }
            }
        }
    }
    w.finish()
}

/// Adaptive `FIXED_LEN_BYTE_ARRAY(16)` encoder for `etag_md5`:
/// - Samples up to 64 non-null MD5s: if `<= 16` distinct values (repeated/mock ETags),
///   tries `RLE_DICTIONARY` (capped at 256 entries) + ZSTD for tiny output & <50µs encode.
/// - Otherwise probes the first 4 KiB via reusable `LOCAL_ZSTD`: structured/repeated MD5s
///   stay ZSTD-compressed (streamed directly across page slices without a 1.6 MiB concat copy),
///   while high-entropy random MD5s move the page slices directly into `ChunkBody::Many` for
///   zero-copy vectored `writev`.
fn encode_adaptive_md5_slices(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    def_levels: Vec<u8>,
    present_slices: Option<Vec<&[u8; 16]>>,
    flat_owned: Option<Vec<Vec<u8>>>,
    total_rows: usize,
    num_nulls: usize,
) -> Result<EncodedColumnChunk, String> {
    let non_null = total_rows - num_nulls;
    if non_null == 0 {
        return finalize_column_chunk(
            col,
            CompressionConfig::UNCOMPRESSED,
            None,
            def_levels,
            Vec::new(),
            Encoding::Plain,
            total_rows,
            num_nulls,
            Some(ColumnStats::bytes(None, None, None, num_nulls as i64)),
            None,
        );
    }

    // Fast path when all rows are present (owned contiguous 16-byte Vecs per page/batch).
    if let Some(owned_chunks) = flat_owned {
        // Compute exact 16-byte unsigned min/max (big-endian u128 == lexicographic byte order).
        let mut min_u = u128::MAX;
        let mut max_u = 0u128;
        for ch in &owned_chunks {
            for item in ch.as_chunks::<16>().0 {
                let v = u128::from_be_bytes(*item);
                if v < min_u {
                    min_u = v;
                }
                if v > max_u {
                    max_u = v;
                }
            }
        }
        let min_b = min_u.to_be_bytes();
        let max_b = max_u.to_be_bytes();
        let md5_stats = ColumnStats::bytes(Some(&min_b), Some(&max_b), None, num_nulls as i64);

        // Sample up to 64 rows across chunks.
        let mut sample = [0u128; 17];
        let mut uniq = 0usize;
        let stride = (non_null / 64).max(1);
        let mut global_idx = 0usize;
        let mut next_pick = 0usize;
        'sample: for ch in &owned_chunks {
            let cnt = ch.len() / 16;
            while next_pick < global_idx + cnt {
                let local = next_pick - global_idx;
                let v = u128::from_ne_bytes(ch[local * 16..(local + 1) * 16].try_into().unwrap());
                if !sample[..uniq].contains(&v) {
                    if uniq >= 17 {
                        uniq = 18;
                        break 'sample;
                    }
                    sample[uniq] = v;
                    uniq += 1;
                }
                next_pick += stride;
            }
            global_idx += cnt;
        }

        if uniq <= 16 {
            let refs: Vec<&[u8]> = owned_chunks.iter().map(Vec::as_slice).collect();
            // Try RLE_DICTIONARY (abort cleanly if > 256 unique entries).
            if let Some((dict_bytes, dict_n, idx_bytes)) =
                try_encode_md5_dict_chunks(&refs, non_null)
            {
                return finalize_column_chunk(
                    col,
                    compression,
                    Some((dict_bytes, dict_n)),
                    def_levels,
                    idx_bytes,
                    Encoding::RleDictionary,
                    total_rows,
                    num_nulls,
                    Some(md5_stats),
                    None,
                );
            }
        }

        let total_bytes = non_null * 16;
        let eff_comp = effective_md5_compression_chunks(&owned_chunks, total_bytes, compression);
        return finalize_plain_md5_chunks(
            col,
            eff_comp,
            def_levels,
            owned_chunks,
            total_bytes,
            total_rows,
            num_nulls,
            md5_stats,
        );
    }

    // Sparse/nullable path: consume pre-collected non-null 16-byte slices without cloning.
    let items = present_slices.unwrap_or_default();
    let mut min_u = u128::MAX;
    let mut max_u = 0u128;
    for item in &items {
        let v = u128::from_be_bytes(**item);
        if v < min_u {
            min_u = v;
        }
        if v > max_u {
            max_u = v;
        }
    }
    let min_b = min_u.to_be_bytes();
    let max_b = max_u.to_be_bytes();
    let md5_stats = ColumnStats::bytes(
        (!items.is_empty()).then_some(&min_b[..]),
        (!items.is_empty()).then_some(&max_b[..]),
        None,
        num_nulls as i64,
    );

    let stride = (items.len() / 64).max(1);
    let mut sample = [0u128; 17];
    let mut uniq = 0usize;
    let mut i = 0;
    while i < items.len() {
        let v = u128::from_ne_bytes(*items[i]);
        if !sample[..uniq].contains(&v) {
            if uniq >= 17 {
                uniq = 18;
                break;
            }
            sample[uniq] = v;
            uniq += 1;
        }
        i += stride;
    }
    if uniq <= 16
        && let Some((dict_bytes, dict_n, idx_bytes)) = try_encode_md5_dict_items(&items)
    {
        return finalize_column_chunk(
            col,
            compression,
            Some((dict_bytes, dict_n)),
            def_levels,
            idx_bytes,
            Encoding::RleDictionary,
            total_rows,
            num_nulls,
            Some(md5_stats),
            None,
        );
    }

    let mut raw = Vec::with_capacity(items.len() * 16);
    for s in items {
        raw.extend_from_slice(s);
    }
    let eff_comp = effective_md5_compression(&raw, compression);
    finalize_column_chunk(
        col,
        eff_comp,
        None,
        def_levels,
        raw,
        Encoding::Plain,
        total_rows,
        num_nulls,
        Some(md5_stats),
        None,
    )
}

/// Finalize an optional `PLAIN` `FIXED_LEN_BYTE_ARRAY(16)` column directly from
/// owned page-level `Vec<u8>` slices without concatenating a 1.6 MiB contiguous
/// intermediate buffer:
/// - When Zstd is selected, streams the page slices directly into Zstd via
///   `zstd_compress_slices_into`.
/// - When uncompressed (high-entropy MD5s or incompressible), moves the page
///   `Vec<u8>`s zero-copy into `ChunkBody::Many` for vectored `writev`.
#[allow(clippy::too_many_arguments)]
fn finalize_plain_md5_chunks(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    def_levels: Vec<u8>,
    owned_chunks: Vec<Vec<u8>>,
    val_len: usize,
    total_rows: usize,
    num_nulls: usize,
    stats: ColumnStats,
) -> Result<EncodedColumnChunk, String> {
    let def_len = def_levels.len();
    let uncomp_size = def_len + val_len;
    let uncomp_size_i32 =
        i32::try_from(uncomp_size).map_err(|_| "Parquet data page exceeds i32::MAX".to_string())?;
    let num_rows_i32 = i32::try_from(total_rows)
        .map_err(|_| "Parquet row group exceeds i32::MAX rows".to_string())?;
    let num_nulls_i32 =
        i32::try_from(num_nulls).map_err(|_| "Parquet null count exceeds i32::MAX".to_string())?;
    let def_len_i32 = i32::try_from(def_len)
        .map_err(|_| "Parquet definition levels exceed i32::MAX".to_string())?;

    let mut data_hdr = Vec::with_capacity(40);
    let mut chunks_opt = Some(owned_chunks);
    let mut compressed_out: Option<(Vec<u8>, usize)> = None;

    if let Some(lvl) = compression.zstd_level
        && val_len > 0
    {
        compressed_out =
            LOCAL_COMPRESS_SCRATCH.with(|slot| -> Result<Option<(Vec<u8>, usize)>, String> {
                let mut scratch = slot.borrow_mut();
                let owned_ref = chunks_opt.as_ref().expect("owned_chunks present");
                let refs: Vec<&[u8]> = owned_ref
                    .iter()
                    .map(Vec::as_slice)
                    .filter(|s| !s.is_empty())
                    .collect();
                zstd_compress_slices_into(lvl, &refs, val_len, &mut scratch)?;
                let out = if scratch.len() < val_len {
                    drop(chunks_opt.take());
                    let comp_val_len = scratch.len();
                    write_data_page_v2_header(
                        &mut data_hdr,
                        uncomp_size_i32,
                        i32::try_from(def_len + comp_val_len)
                            .map_err(|_| "Parquet compressed data page exceeds i32::MAX")?,
                        num_rows_i32,
                        num_nulls_i32,
                        num_rows_i32,
                        Encoding::Plain,
                        def_len_i32,
                        true,
                    );
                    let mut combined = Vec::with_capacity(data_hdr.len() + def_len + comp_val_len);
                    combined.extend_from_slice(&data_hdr);
                    combined.extend_from_slice(&def_levels);
                    combined.extend_from_slice(&scratch);
                    Some((combined, comp_val_len))
                } else {
                    None
                };
                if scratch.capacity() > MAX_LOCAL_COMPRESS_SCRATCH_CAP {
                    scratch.clear();
                    scratch.shrink_to(4 * 1024 * 1024);
                }
                Ok(out)
            })?;
    }

    let data_compressed = compressed_out.is_some();
    let (prefix, body, final_val_len) = match compressed_out {
        Some((combined, comp_val_len)) => (combined, ChunkBody::Empty, comp_val_len),
        None => {
            write_data_page_v2_header(
                &mut data_hdr,
                uncomp_size_i32,
                uncomp_size_i32,
                num_rows_i32,
                num_nulls_i32,
                num_rows_i32,
                Encoding::Plain,
                def_len_i32,
                false,
            );
            let mut prefix = Vec::with_capacity(data_hdr.len() + def_len);
            prefix.extend_from_slice(&data_hdr);
            prefix.extend_from_slice(&def_levels);
            let mut bufs: Vec<Bytes> = chunks_opt
                .expect("owned_chunks retained when uncompressed")
                .into_iter()
                .filter(|v| !v.is_empty())
                .map(Bytes::from)
                .collect();
            let body = match bufs.len() {
                0 => ChunkBody::Empty,
                1 => ChunkBody::One(bufs.pop().expect("len == 1")),
                _ => ChunkBody::Many(bufs),
            };
            (prefix, body, val_len)
        }
    };

    let total_uncompressed_size = data_hdr.len() + uncomp_size;
    let total_compressed_size = data_hdr.len() + def_len + final_val_len;
    let mut encodings = Vec::with_capacity(2);
    if def_len > 0 {
        encodings.push(Encoding::Rle);
    }
    encodings.push(Encoding::Plain);
    let codec = if data_compressed {
        compression.codec
    } else {
        CompressionCodec::Uncompressed
    };
    debug_assert_eq!(prefix.len() + body.len(), total_compressed_size);
    let page_index = ColumnPageIndex::single_page(
        0,
        i32::try_from(total_compressed_size)
            .map_err(|_| "Parquet page size exceeds i32::MAX".to_string())?,
        Some(&stats),
        total_rows,
        num_nulls,
        BoundaryOrder::Unordered,
    );

    Ok(EncodedColumnChunk {
        prefix,
        body,
        meta: ColumnChunkMeta {
            col,
            codec,
            encodings,
            encoding_stats: vec![PageEncodingStat {
                page_type: PageType::DataPageV2,
                encoding: Encoding::Plain,
                count: 1,
            }],
            num_values: total_rows as i64,
            total_uncompressed_size: total_uncompressed_size as i64,
            total_compressed_size: total_compressed_size as i64,
            rel_data_page_offset: 0,
            rel_dict_page_offset: None,
            statistics: Some(stats),
            unencoded_byte_array_data_bytes: None,
            page_index,
        },
    })
}

/// Probe the first 4 KiB across owned MD5 chunks via a stack sample buffer +
/// thread-local `LOCAL_ZSTD` to decide whether Zstd saves meaningful space
/// (>= 15% reduction) without concatenating the full row group.
fn effective_md5_compression_chunks(
    chunks: &[Vec<u8>],
    total_bytes: usize,
    requested: CompressionConfig,
) -> CompressionConfig {
    let Some(level) = requested.zstd_level else {
        return requested;
    };
    if total_bytes < 4096 {
        return requested;
    }
    let mut sample = [0u8; 4096];
    let mut filled = 0usize;
    for ch in chunks {
        let take = (4096 - filled).min(ch.len());
        sample[filled..filled + take].copy_from_slice(&ch[..take]);
        filled += take;
        if filled == 4096 {
            break;
        }
    }
    let compressible = LOCAL_PROBE_SCRATCH.with(|slot| {
        let mut scratch = slot.borrow_mut();
        scratch.clear();
        zstd_compress_into(level, &sample[..filled], &mut scratch).is_ok()
            && scratch.len() * 100 < filled * 85
    });
    if compressible {
        requested
    } else {
        CompressionConfig::UNCOMPRESSED
    }
}

/// Probe the first 4 KiB of raw 16-byte MD5 values via thread-local `LOCAL_ZSTD`
/// to decide whether Zstd saves meaningful space (>= 15% reduction).
fn effective_md5_compression(raw: &[u8], requested: CompressionConfig) -> CompressionConfig {
    let Some(level) = requested.zstd_level else {
        return requested;
    };
    if raw.len() < 4096 {
        return requested;
    }
    let sample = &raw[..4096];
    let compressible = LOCAL_PROBE_SCRATCH.with(|slot| {
        let mut scratch = slot.borrow_mut();
        scratch.clear();
        zstd_compress_into(level, sample, &mut scratch).is_ok()
            && scratch.len() * 100 < sample.len() * 85
    });
    if compressible {
        requested
    } else {
        CompressionConfig::UNCOMPRESSED
    }
}

/// 512-slot stack open-addressed hash table for O(1) MD5 dictionary lookup
/// (max 256 entries -> load factor <= 0.5) with lazy `indices` allocation so
/// single-value columns skip the 1 MiB index buffer entirely.
struct Md5DictBuilder {
    table: [u16; 512],
    dict: Vec<u128>,
    dict_bytes: Vec<u8>,
    indices: Vec<u8>,
    seen: usize,
    total: usize,
    last_val: u128,
    last_idx: u8,
    has_last: bool,
}

impl Md5DictBuilder {
    fn new(total: usize) -> Self {
        Self {
            table: [u16::MAX; 512],
            dict: Vec::with_capacity(16),
            dict_bytes: Vec::with_capacity(256),
            indices: Vec::new(),
            seen: 0,
            total,
            last_val: 0,
            last_idx: 0,
            has_last: false,
        }
    }

    #[inline]
    fn push(&mut self, item: &[u8; 16]) -> bool {
        let v = u128::from_ne_bytes(*item);
        let idx = if self.has_last && v == self.last_val {
            self.last_idx
        } else {
            let h = ((v as u64) ^ ((v >> 64) as u64)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let mut slot = ((h >> 55) as usize) & 511;
            let found = loop {
                let entry = self.table[slot];
                if entry == u16::MAX {
                    break None;
                }
                if self.dict[entry as usize] == v {
                    break Some(entry as u8);
                }
                slot = (slot + 1) & 511;
            };
            let pos = if let Some(pos) = found {
                pos
            } else {
                if self.dict.len() >= 256 {
                    return false;
                }
                let pos = self.dict.len() as u8;
                self.table[slot] = pos as u16;
                self.dict.push(v);
                self.dict_bytes.extend_from_slice(item);
                if self.dict.len() == 2 {
                    self.indices = Vec::with_capacity(self.total);
                    self.indices.resize(self.seen, 0);
                }
                pos
            };
            self.last_val = v;
            self.last_idx = pos;
            self.has_last = true;
            pos
        };
        if self.dict.len() > 1 {
            self.indices.push(idx);
        }
        self.seen += 1;
        true
    }

    fn finish(self) -> (Vec<u8>, u32, Vec<u8>) {
        let bw = bit_width_u64((self.dict.len().saturating_sub(1)) as u64).max(1);
        let mut rle = RleU8Encoder::new(bw, 64);
        if self.dict.len() == 1 {
            rle.put_run(0, self.seen);
        } else {
            for &idx in &self.indices {
                rle.put(idx);
            }
        }
        let body = rle.finish();
        let mut val_buf = Vec::with_capacity(1 + body.len());
        val_buf.push(bw);
        val_buf.extend_from_slice(&body);
        (self.dict_bytes, self.dict.len() as u32, val_buf)
    }
}

fn try_encode_md5_dict_chunks(chunks: &[&[u8]], total: usize) -> Option<(Vec<u8>, u32, Vec<u8>)> {
    let mut builder = Md5DictBuilder::new(total);
    for ch in chunks {
        for item in ch.as_chunks::<16>().0 {
            if !builder.push(item) {
                return None;
            }
        }
    }
    Some(builder.finish())
}

fn try_encode_md5_dict_items(items: &[&[u8; 16]]) -> Option<(Vec<u8>, u32, Vec<u8>)> {
    let mut builder = Md5DictBuilder::new(items.len());
    for &item in items {
        if !builder.push(item) {
            return None;
        }
    }
    Some(builder.finish())
}

#[inline]
fn md5_is_zero(bytes: &[u8; 16]) -> bool {
    u128::from_ne_bytes(*bytes) == 0
}

fn encode_list_etag_md5(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    pages: &mut [ObjectPage],
    total_rows: usize,
) -> Result<EncodedColumnChunk, String> {
    let any_null_hint = pages
        .iter()
        .any(|p| p.page_hints & PAGE_HINT_NULL_ETAG != 0);
    if !any_null_hint {
        let owned: Vec<Vec<u8>> = pages
            .iter_mut()
            .map(|p| std::mem::take(&mut p.etag_md5))
            .collect();
        return encode_adaptive_md5_slices(
            col,
            compression,
            encode_constant_def_levels(total_rows, 1),
            None,
            Some(owned),
            total_rows,
            0,
        );
    }

    let mut def = RleU8Encoder::new(1, 32);
    let mut num_nulls = 0usize;
    let mut present_slices: Vec<&[u8; 16]> = Vec::with_capacity(total_rows);
    for p in pages.iter() {
        let n = p.row_flags.len();
        let md5_chunks = p.etag_md5.as_chunks::<16>().0;
        for i in 0..n {
            let is_folder = p.row_flags[i] & ROW_FLAG_COMMON_PREFIX != 0;
            let slice = &md5_chunks[i];
            let present = !is_folder
                && (p.etag_parts[i] != 0
                    || !md5_is_zero(slice)
                    || p.zero_md5_rows.as_ref().is_some_and(|r| r.contains(i)));
            if present {
                def.put(1);
                present_slices.push(slice);
            } else {
                def.put(0);
                num_nulls += 1;
            }
        }
    }
    let def_levels = def.finish();
    if num_nulls == 0 {
        drop(present_slices);
        let owned: Vec<Vec<u8>> = pages
            .iter_mut()
            .map(|p| std::mem::take(&mut p.etag_md5))
            .collect();
        return encode_adaptive_md5_slices(
            col,
            compression,
            def_levels,
            None,
            Some(owned),
            total_rows,
            0,
        );
    }
    encode_adaptive_md5_slices(
        col,
        compression,
        def_levels,
        Some(present_slices),
        None,
        total_rows,
        num_nulls,
    )
}

/// Encode `etag_parts` (`INT32`, `UInt16`, `REQUIRED`, `DELTA_BINARY_PACKED`) with
/// O(n/128) all-zero fast path and exact min/max statistics.
fn encode_u16_required_column<'a, I>(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    slices: I,
    total_rows: usize,
) -> Result<EncodedColumnChunk, String>
where
    I: IntoIterator<Item = &'a [u16]> + Clone,
{
    let all_zero = slices
        .clone()
        .into_iter()
        .all(|s| s.iter().all(|&v| v == 0));
    let (values_raw, min_v, max_v) = if all_zero {
        (encode_delta_i32_all_zeros(total_rows), 0u16, 0u16)
    } else {
        let mut enc = DeltaI32Encoder::new(total_rows);
        let mut min_v = u16::MAX;
        let mut max_v = 0u16;
        for s in slices {
            for &v in s {
                if v < min_v {
                    min_v = v;
                }
                if v > max_v {
                    max_v = v;
                }
                enc.put(i32::from(v));
            }
        }
        (enc.finish(), min_v, max_v)
    };
    let stats = ColumnStats::i32(
        (total_rows > 0).then_some(i32::from(min_v)),
        (total_rows > 0).then_some(i32::from(max_v)),
        0,
    );
    finalize_column_chunk(
        col,
        compression,
        None,
        Vec::new(),
        values_raw,
        Encoding::DeltaBinaryPacked,
        total_rows,
        0,
        Some(stats),
        None,
    )
}

/// Encode a sparse nullable UTF-8 column (`etag_other`, `version_id`) directly from
/// `Option<&SparseStringArena>` per page/batch (O(1) when all null) with exact statistics.
fn encode_sparse_string_column<'a, I>(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    arenas: I,
    total_rows: usize,
) -> Result<EncodedColumnChunk, String>
where
    I: IntoIterator<Item = (usize, Option<&'a SparseStringArena>)> + Clone,
{
    let mut non_null_count = 0usize;
    let mut values_bytes = 0usize;
    for (_, arena) in arenas.clone() {
        if let Some(a) = arena {
            non_null_count += a.entries.len();
            values_bytes += a.entries.len() * 4 + a.data.len();
        }
    }
    if non_null_count == 0 {
        return encode_all_null_column(col, total_rows);
    }

    let mut def = RleU8Encoder::new(1, 64);
    let mut values = Vec::with_capacity(values_bytes);
    let mut num_nulls = 0usize;
    let mut min_b: Option<&[u8]> = None;
    let mut max_b: Option<&[u8]> = None;
    let mut unencoded_bytes = 0usize;
    for (n, arena) in arenas {
        let Some(arena) = arena.filter(|a| !a.is_empty()) else {
            def.put_run(0, n);
            num_nulls += n;
            continue;
        };
        let mut cur = 0usize;
        for &(r, s, e) in &arena.entries {
            let r = r as usize;
            if r > cur {
                let gap = r - cur;
                def.put_run(0, gap);
                num_nulls += gap;
            }
            def.put(1);
            let slice = &arena.data[s as usize..e as usize];
            if min_b.is_none_or(|m| slice < m) {
                min_b = Some(slice);
            }
            if max_b.is_none_or(|m| slice > m) {
                max_b = Some(slice);
            }
            unencoded_bytes += slice.len();
            values.extend_from_slice(&(slice.len() as u32).to_le_bytes());
            values.extend_from_slice(slice);
            cur = r + 1;
        }
        if cur < n {
            let gap = n - cur;
            def.put_run(0, gap);
            num_nulls += gap;
        }
    }
    let stats = ColumnStats::bytes(min_b, max_b, None, num_nulls as i64);
    finalize_column_chunk(
        col,
        compression,
        None,
        def.finish(),
        values,
        Encoding::Plain,
        total_rows,
        num_nulls,
        Some(stats),
        Some(unencoded_bytes as i64),
    )
}

/// Encode `storage_class` (`BYTE_ARRAY`, `OPTIONAL`, `RLE_DICTIONARY`) directly
/// from `u8` codes with an O(1) all-STANDARD fast path.
fn encode_storage_class_column(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    pages: &[ObjectPage],
    total_rows: usize,
) -> Result<EncodedColumnChunk, String> {
    let any_special = pages
        .iter()
        .any(|p| p.page_hints & (PAGE_HINT_ZERO_SC | PAGE_HINT_NON_STANDARD_SC) != 0);

    // Ultra-fast path: every single row is `STANDARD` (code == 1).
    if !any_special {
        let mut dict_bytes = Vec::with_capacity(12);
        let std_bytes = b"STANDARD";
        dict_bytes.extend_from_slice(&(std_bytes.len() as u32).to_le_bytes());
        dict_bytes.extend_from_slice(std_bytes);

        let mut rle = RleU8Encoder::new(1, 8);
        rle.put_run(0, total_rows);
        let body = rle.finish();
        let mut val_buf = Vec::with_capacity(1 + body.len());
        val_buf.push(1u8); // bit_width = 1
        val_buf.extend_from_slice(&body);

        let stats = (total_rows > 0)
            .then(|| ColumnStats::bytes(Some(std_bytes), Some(std_bytes), Some(1), 0));
        return finalize_column_chunk(
            col,
            compression,
            Some((dict_bytes, 1)),
            encode_constant_def_levels(total_rows, 1),
            val_buf,
            Encoding::RleDictionary,
            total_rows,
            0,
            stats,
            Some((total_rows * std_bytes.len()) as i64),
        );
    }

    // General path: map observed `u8` storage-class codes directly to dense dict indices,
    // or fall back to exact string resolution when any page carries overflow `storage_class_other`.
    let extra = extra_storage_classes_snapshot();
    let known_len = KNOWN_STORAGE_CLASSES.len();
    let any_overflow = pages.iter().any(|p| p.storage_class_other.is_some());

    if any_overflow {
        return encode_storage_class_column_overflow(
            col,
            compression,
            pages,
            total_rows,
            &extra,
            known_len,
        );
    }

    let resolve_name = |code: u8| -> Option<&str> {
        if code == 0 {
            None
        } else if (code as usize) <= known_len {
            Some(KNOWN_STORAGE_CLASSES[(code as usize) - 1])
        } else if code == OTHER_STORAGE_CLASS {
            Some("OTHER")
        } else {
            extra
                .get((code as usize) - known_len - 1)
                .map(|s| s.as_ref())
        }
    };

    let mut code_to_dict = [u8::MAX; 256];
    let mut dict_names: Vec<&str> = Vec::with_capacity(8);
    let mut num_nulls = 0usize;
    let mut unencoded_bytes = 0usize;
    let mut min_name: Option<&[u8]> = None;
    let mut max_name: Option<&[u8]> = None;

    for p in pages {
        for &c in &p.storage_class {
            if c == 0 {
                num_nulls += 1;
                continue;
            }
            if code_to_dict[c as usize] == u8::MAX {
                if let Some(name) = resolve_name(c) {
                    let idx = dict_names.len() as u8;
                    code_to_dict[c as usize] = idx;
                    dict_names.push(name);
                    let nb = name.as_bytes();
                    if min_name.is_none_or(|m| nb < m) {
                        min_name = Some(nb);
                    }
                    if max_name.is_none_or(|m| nb > m) {
                        max_name = Some(nb);
                    }
                } else {
                    num_nulls += 1;
                    continue;
                }
            }
            unencoded_bytes += dict_names[code_to_dict[c as usize] as usize].len();
        }
    }

    if dict_names.is_empty() {
        return encode_all_null_column(col, total_rows);
    }

    let mut dict_bytes = Vec::with_capacity(dict_names.len() * 16);
    for name in &dict_names {
        let nb = name.as_bytes();
        dict_bytes.extend_from_slice(&(nb.len() as u32).to_le_bytes());
        dict_bytes.extend_from_slice(nb);
    }

    let bw = bit_width_u64((dict_names.len().saturating_sub(1)) as u64).max(1);
    let mut rle = RleU8Encoder::new(bw, 64);
    let def_levels = if num_nulls == 0 {
        for p in pages {
            for &c in &p.storage_class {
                rle.put(code_to_dict[c as usize]);
            }
        }
        encode_constant_def_levels(total_rows, 1)
    } else {
        let mut def = RleU8Encoder::new(1, 64);
        for p in pages {
            for &c in &p.storage_class {
                let d = code_to_dict[c as usize];
                if d != u8::MAX {
                    def.put(1);
                    rle.put(d);
                } else {
                    def.put(0);
                }
            }
        }
        def.finish()
    };

    let body = rle.finish();
    let mut val_buf = Vec::with_capacity(1 + body.len());
    val_buf.push(bw);
    val_buf.extend_from_slice(&body);

    let stats = ColumnStats::bytes(
        min_name,
        max_name,
        Some(dict_names.len() as i64),
        num_nulls as i64,
    );
    finalize_column_chunk(
        col,
        compression,
        Some((dict_bytes, dict_names.len() as u32)),
        def_levels,
        val_buf,
        Encoding::RleDictionary,
        total_rows,
        num_nulls,
        Some(stats),
        Some(unencoded_bytes as i64),
    )
}

#[inline]
fn resolve_storage_class_row<'a>(
    p: &'a ObjectPage,
    idx: usize,
    code: u8,
    extra: &'a [std::sync::Arc<str>],
    known_len: usize,
) -> Option<&'a str> {
    if code == 0 {
        None
    } else if code == OTHER_STORAGE_CLASS {
        p.storage_class_other_at(idx).or(Some("OTHER"))
    } else if (code as usize) <= known_len {
        Some(KNOWN_STORAGE_CLASSES[(code as usize) - 1])
    } else {
        extra
            .get((code as usize) - known_len - 1)
            .map(|s| s.as_ref())
    }
}

/// Lossless `storage_class` encoder for Row Groups with `storage_class_other`
/// overflow (>243 custom vendor storage classes process-wide). Keeps `RLE_DICTIONARY`
/// when this Row Group has `<= 256` distinct classes and seamlessly falls back to
/// `Encoding::Plain` `BYTE_ARRAY` when `> 256` distinct classes appear.
#[cold]
fn encode_storage_class_column_overflow(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    pages: &[ObjectPage],
    total_rows: usize,
    extra: &[std::sync::Arc<str>],
    known_len: usize,
) -> Result<EncodedColumnChunk, String> {
    let mut dict_map: std::collections::HashMap<&str, u8> = std::collections::HashMap::new();
    let mut dict_names: Vec<&str> = Vec::with_capacity(64);
    let mut use_plain = false;
    let mut num_nulls = 0usize;
    let mut unencoded_bytes = 0usize;
    let mut min_name: Option<&[u8]> = None;
    let mut max_name: Option<&[u8]> = None;

    for p in pages {
        for (idx, &c) in p.storage_class.iter().enumerate() {
            let Some(name) = resolve_storage_class_row(p, idx, c, extra, known_len) else {
                num_nulls += 1;
                continue;
            };
            let nb = name.as_bytes();
            unencoded_bytes += nb.len();
            if min_name.is_none_or(|m| nb < m) {
                min_name = Some(nb);
            }
            if max_name.is_none_or(|m| nb > m) {
                max_name = Some(nb);
            }
            if !use_plain && !dict_map.contains_key(name) {
                if dict_names.len() == 256 {
                    use_plain = true;
                } else {
                    let d = dict_names.len() as u8;
                    dict_map.insert(name, d);
                    dict_names.push(name);
                }
            }
        }
    }

    let non_null = total_rows - num_nulls;
    if non_null == 0 {
        return encode_all_null_column(col, total_rows);
    }

    if !use_plain {
        let mut dict_bytes = Vec::with_capacity(dict_names.len() * 16);
        for name in &dict_names {
            let nb = name.as_bytes();
            dict_bytes.extend_from_slice(&(nb.len() as u32).to_le_bytes());
            dict_bytes.extend_from_slice(nb);
        }
        let bw = bit_width_u64((dict_names.len().saturating_sub(1)) as u64).max(1);
        let mut rle = RleU8Encoder::new(bw, 64);
        let def_levels = if num_nulls == 0 {
            for p in pages {
                for (idx, &c) in p.storage_class.iter().enumerate() {
                    let name =
                        resolve_storage_class_row(p, idx, c, extra, known_len).expect("non-null");
                    rle.put(dict_map[name]);
                }
            }
            encode_constant_def_levels(total_rows, 1)
        } else {
            let mut def = RleU8Encoder::new(1, 64);
            for p in pages {
                for (idx, &c) in p.storage_class.iter().enumerate() {
                    if let Some(name) = resolve_storage_class_row(p, idx, c, extra, known_len) {
                        def.put(1);
                        rle.put(dict_map[name]);
                    } else {
                        def.put(0);
                    }
                }
            }
            def.finish()
        };
        let body = rle.finish();
        let mut val_buf = Vec::with_capacity(1 + body.len());
        val_buf.push(bw);
        val_buf.extend_from_slice(&body);
        let stats = ColumnStats::bytes(
            min_name,
            max_name,
            Some(dict_names.len() as i64),
            num_nulls as i64,
        );
        return finalize_column_chunk(
            col,
            compression,
            Some((dict_bytes, dict_names.len() as u32)),
            def_levels,
            val_buf,
            Encoding::RleDictionary,
            total_rows,
            num_nulls,
            Some(stats),
            Some(unencoded_bytes as i64),
        );
    }

    // >256 distinct custom storage classes in one Row Group: lossless PLAIN BYTE_ARRAY.
    let mut val_buf = Vec::with_capacity(unencoded_bytes + non_null * 4);
    let def_levels = if num_nulls == 0 {
        for p in pages {
            for (idx, &c) in p.storage_class.iter().enumerate() {
                let nb = resolve_storage_class_row(p, idx, c, extra, known_len)
                    .expect("non-null")
                    .as_bytes();
                val_buf.extend_from_slice(&(nb.len() as u32).to_le_bytes());
                val_buf.extend_from_slice(nb);
            }
        }
        encode_constant_def_levels(total_rows, 1)
    } else {
        let mut def = RleU8Encoder::new(1, 64);
        for p in pages {
            for (idx, &c) in p.storage_class.iter().enumerate() {
                if let Some(name) = resolve_storage_class_row(p, idx, c, extra, known_len) {
                    def.put(1);
                    let nb = name.as_bytes();
                    val_buf.extend_from_slice(&(nb.len() as u32).to_le_bytes());
                    val_buf.extend_from_slice(nb);
                } else {
                    def.put(0);
                }
            }
        }
        def.finish()
    };

    let stats = ColumnStats::bytes(min_name, max_name, None, num_nulls as i64);
    finalize_column_chunk(
        col,
        compression,
        None,
        def_levels,
        val_buf,
        Encoding::Plain,
        total_rows,
        num_nulls,
        Some(stats),
        Some(unencoded_bytes as i64),
    )
}

/// Encode `is_latest` or `is_delete_marker` (`BOOLEAN`, `REQUIRED`, `Encoding::Rle`).
fn encode_flag_bool_column(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    pages: &[ObjectPage],
    flag_bit: u8,
    total_rows: usize,
) -> Result<EncodedColumnChunk, String> {
    let mut rle = RleU8Encoder::new(1, 64);
    let mut saw_true = false;
    let mut saw_false = false;
    for p in pages {
        for &rf in &p.row_flags {
            let b = u8::from(rf & flag_bit != 0);
            if b != 0 {
                saw_true = true;
            } else {
                saw_false = true;
            }
            rle.put(b);
        }
    }
    let rle_bytes = rle.finish();
    // Parquet `Encoding::RLE` for BOOLEAN values carries a 4-byte LE byte length prefix.
    let mut values_raw = Vec::with_capacity(4 + rle_bytes.len());
    values_raw.extend_from_slice(&(rle_bytes.len() as u32).to_le_bytes());
    values_raw.extend_from_slice(&rle_bytes);

    let stats = (total_rows > 0).then(|| ColumnStats::bool(!saw_false, saw_true, 0));
    finalize_column_chunk(
        col,
        compression,
        None,
        Vec::new(),
        values_raw,
        Encoding::Rle,
        total_rows,
        0,
        stats,
        None,
    )
}

/// Encode `status` (`BYTE_ARRAY`, `REQUIRED`, `RLE_DICTIONARY`) directly from `&[u8]`.
fn encode_diff_status_column(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    batches: &[DiffColumnBatch],
    total_rows: usize,
) -> Result<EncodedColumnChunk, String> {
    const NAMES: [&[u8]; 3] = [b"left_only", b"right_only", b"changed"];
    let mut dict_bytes = Vec::with_capacity(48);
    for n in NAMES {
        dict_bytes.extend_from_slice(&(n.len() as u32).to_le_bytes());
        dict_bytes.extend_from_slice(n);
    }
    let mut rle = RleU8Encoder::new(2, 64);
    let mut seen = [false; 3];
    let mut unencoded_bytes = 0usize;
    for b in batches {
        for &st in &b.status {
            let idx = (st as usize).min(2);
            seen[idx] = true;
            unencoded_bytes += NAMES[idx].len();
            rle.put(idx as u8);
        }
    }
    let body = rle.finish();
    let mut val_buf = Vec::with_capacity(1 + body.len());
    val_buf.push(2u8); // bit_width = 2
    val_buf.extend_from_slice(&body);

    let mut min_b: Option<&[u8]> = None;
    let mut max_b: Option<&[u8]> = None;
    let mut distinct = 0i64;
    for i in 0..3 {
        if seen[i] {
            distinct += 1;
            let n = NAMES[i];
            if min_b.is_none_or(|m| n < m) {
                min_b = Some(n);
            }
            if max_b.is_none_or(|m| n > m) {
                max_b = Some(n);
            }
        }
    }
    let stats = ColumnStats::bytes(min_b, max_b, (distinct > 0).then_some(distinct), 0);
    finalize_column_chunk(
        col,
        compression,
        Some((dict_bytes, 3)),
        Vec::new(),
        val_buf,
        Encoding::RleDictionary,
        total_rows,
        0,
        Some(stats),
        Some(unencoded_bytes as i64),
    )
}

// ── Diff Optional Side Column Encoders ─────────────────────

fn encode_diff_side_u64(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    batches: &[DiffColumnBatch],
    is_left: bool,
    total_rows: usize,
) -> Result<EncodedColumnChunk, String> {
    if total_rows == 0 {
        return encode_all_null_column(col, 0);
    }
    let absent_status = if is_left {
        DIFF_STATUS_RIGHT_ONLY
    } else {
        DIFF_STATUS_LEFT_ONLY
    };
    let absent_hint = if is_left {
        DIFF_HINT_LEFT_ABSENT
    } else {
        DIFF_HINT_RIGHT_ABSENT
    };
    let any_absent = batches.iter().any(|b| b.hints & absent_hint != 0);
    if any_absent
        && !batches
            .iter()
            .any(|b| b.status.iter().any(|&st| st != absent_status))
    {
        return encode_all_null_column(col, total_rows);
    }
    let mut w = PagedDeltaI64Writer::<true, true>::new(col, compression, total_rows, any_absent);
    for b in batches {
        let sizes = if is_left { &b.left_size } else { &b.right_size };
        for (&st, &v) in b.status.iter().zip(sizes.iter()) {
            if !any_absent || st != absent_status {
                w.push_value(v as i64)?;
            } else {
                w.push_null()?;
            }
        }
    }
    w.finish()
}

fn encode_diff_side_lm(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    batches: &[DiffColumnBatch],
    is_left: bool,
    total_rows: usize,
) -> Result<EncodedColumnChunk, String> {
    if total_rows == 0 {
        return encode_all_null_column(col, 0);
    }
    let absent_status = if is_left {
        DIFF_STATUS_RIGHT_ONLY
    } else {
        DIFF_STATUS_LEFT_ONLY
    };
    let null_hint = if is_left {
        DIFF_HINT_LEFT_ABSENT | DIFF_HINT_LEFT_ZERO_LM
    } else {
        DIFF_HINT_RIGHT_ABSENT | DIFF_HINT_RIGHT_ZERO_LM
    };
    let any_null = batches.iter().any(|b| b.hints & null_hint != 0);
    if any_null
        && !batches.iter().any(|b| {
            let lms = if is_left {
                &b.left_last_modified
            } else {
                &b.right_last_modified
            };
            b.status
                .iter()
                .zip(lms.iter())
                .any(|(&st, &ms)| st != absent_status && ms != LAST_MODIFIED_NULL)
        })
    {
        return encode_all_null_column(col, total_rows);
    }
    let mut w = PagedDeltaI64Writer::<false, true>::new(col, compression, total_rows, any_null);
    for b in batches {
        let lms = if is_left {
            &b.left_last_modified
        } else {
            &b.right_last_modified
        };
        for (&st, &ms) in b.status.iter().zip(lms.iter()) {
            if !any_null || (st != absent_status && ms != LAST_MODIFIED_NULL) {
                w.push_value(ms)?;
            } else {
                w.push_null()?;
            }
        }
    }
    w.finish()
}

fn encode_diff_side_md5(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    batches: &mut [DiffColumnBatch],
    is_left: bool,
    total_rows: usize,
) -> Result<EncodedColumnChunk, String> {
    let absent_status = if is_left {
        DIFF_STATUS_RIGHT_ONLY
    } else {
        DIFF_STATUS_LEFT_ONLY
    };
    let null_hint = if is_left {
        DIFF_HINT_LEFT_ABSENT | DIFF_HINT_LEFT_NULL_ETAG
    } else {
        DIFF_HINT_RIGHT_ABSENT | DIFF_HINT_RIGHT_NULL_ETAG
    };
    let any_null = batches.iter().any(|b| b.hints & null_hint != 0);
    if !any_null {
        let owned: Vec<Vec<u8>> = batches
            .iter_mut()
            .map(|b| {
                if is_left {
                    std::mem::take(&mut b.left_etag_md5)
                } else {
                    std::mem::take(&mut b.right_etag_md5)
                }
            })
            .collect();
        return encode_adaptive_md5_slices(
            col,
            compression,
            encode_constant_def_levels(total_rows, 1),
            None,
            Some(owned),
            total_rows,
            0,
        );
    }

    let mut def = RleU8Encoder::new(1, 64);
    let mut num_nulls = 0usize;
    let mut present_slices: Vec<&[u8; 16]> = Vec::with_capacity(total_rows);
    for b in batches.iter() {
        let md5s = if is_left {
            &b.left_etag_md5
        } else {
            &b.right_etag_md5
        };
        let parts = if is_left {
            &b.left_etag_parts
        } else {
            &b.right_etag_parts
        };
        let zeros = if is_left {
            b.left_zero_md5_rows.as_ref()
        } else {
            b.right_zero_md5_rows.as_ref()
        };
        let md5_chunks = md5s.as_chunks::<16>().0;
        for i in 0..b.len() {
            let slice = &md5_chunks[i];
            let present = b.status[i] != absent_status
                && (parts[i] != 0 || !md5_is_zero(slice) || zeros.is_some_and(|r| r.contains(i)));
            if present {
                def.put(1);
                present_slices.push(slice);
            } else {
                def.put(0);
                num_nulls += 1;
            }
        }
    }
    let def_levels = def.finish();
    if num_nulls == 0 {
        drop(present_slices);
        let owned: Vec<Vec<u8>> = batches
            .iter_mut()
            .map(|b| {
                if is_left {
                    std::mem::take(&mut b.left_etag_md5)
                } else {
                    std::mem::take(&mut b.right_etag_md5)
                }
            })
            .collect();
        return encode_adaptive_md5_slices(
            col,
            compression,
            def_levels,
            None,
            Some(owned),
            total_rows,
            0,
        );
    }
    encode_adaptive_md5_slices(
        col,
        compression,
        def_levels,
        Some(present_slices),
        None,
        total_rows,
        num_nulls,
    )
}

fn encode_diff_side_parts(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    batches: &[DiffColumnBatch],
    is_left: bool,
    total_rows: usize,
) -> Result<EncodedColumnChunk, String> {
    let absent_status = if is_left {
        DIFF_STATUS_RIGHT_ONLY
    } else {
        DIFF_STATUS_LEFT_ONLY
    };
    let absent_hint = if is_left {
        DIFF_HINT_LEFT_ABSENT
    } else {
        DIFF_HINT_RIGHT_ABSENT
    };
    let any_absent = batches.iter().any(|b| b.hints & absent_hint != 0);

    if !any_absent {
        let all_zero = batches.iter().all(|b| {
            let p = if is_left {
                &b.left_etag_parts
            } else {
                &b.right_etag_parts
            };
            p.iter().all(|&v| v == 0)
        });
        let (values_raw, min_v, max_v) = if all_zero {
            (encode_delta_i32_all_zeros(total_rows), 0u16, 0u16)
        } else {
            let mut enc = DeltaI32Encoder::new(total_rows);
            let mut min_v = u16::MAX;
            let mut max_v = 0u16;
            for b in batches {
                let p = if is_left {
                    &b.left_etag_parts
                } else {
                    &b.right_etag_parts
                };
                for &v in p {
                    if v < min_v {
                        min_v = v;
                    }
                    if v > max_v {
                        max_v = v;
                    }
                    enc.put(i32::from(v));
                }
            }
            (enc.finish(), min_v, max_v)
        };
        let stats = ColumnStats::i32(
            (total_rows > 0).then_some(i32::from(min_v)),
            (total_rows > 0).then_some(i32::from(max_v)),
            0,
        );
        return finalize_column_chunk(
            col,
            compression,
            None,
            encode_constant_def_levels(total_rows, 1),
            values_raw,
            Encoding::DeltaBinaryPacked,
            total_rows,
            0,
            Some(stats),
            None,
        );
    }

    let mut non_null = 0usize;
    let mut all_zero = true;
    for b in batches {
        let p = if is_left {
            &b.left_etag_parts
        } else {
            &b.right_etag_parts
        };
        for (&st, &v) in b.status.iter().zip(p.iter()) {
            if st != absent_status {
                non_null += 1;
                if v != 0 {
                    all_zero = false;
                }
            }
        }
    }
    if non_null == 0 {
        return encode_all_null_column(col, total_rows);
    }
    let num_nulls = total_rows - non_null;
    let mut def = RleU8Encoder::new(1, 64);
    let (values_raw, min_v, max_v) = if all_zero {
        for b in batches {
            for &st in &b.status {
                def.put(u8::from(st != absent_status));
            }
        }
        (encode_delta_i32_all_zeros(non_null), 0u16, 0u16)
    } else {
        let mut enc = DeltaI32Encoder::new(non_null);
        let mut min_v = u16::MAX;
        let mut max_v = 0u16;
        for b in batches {
            let p = if is_left {
                &b.left_etag_parts
            } else {
                &b.right_etag_parts
            };
            for (&st, &v) in b.status.iter().zip(p.iter()) {
                if st != absent_status {
                    def.put(1);
                    if v < min_v {
                        min_v = v;
                    }
                    if v > max_v {
                        max_v = v;
                    }
                    enc.put(i32::from(v));
                } else {
                    def.put(0);
                }
            }
        }
        (enc.finish(), min_v, max_v)
    };
    let stats = ColumnStats::i32(
        Some(i32::from(min_v)),
        Some(i32::from(max_v)),
        num_nulls as i64,
    );
    finalize_column_chunk(
        col,
        compression,
        None,
        def.finish(),
        values_raw,
        Encoding::DeltaBinaryPacked,
        total_rows,
        num_nulls,
        Some(stats),
        None,
    )
}

// ── Row-Group Encoders ─────────────────────────────────────

#[inline]
fn check_cancelled(cancelled: &AtomicBool) -> Result<(), String> {
    if cancelled.load(Ordering::Relaxed) {
        Err("Parquet row group encoding cancelled".to_string())
    } else {
        Ok(())
    }
}

pub(crate) fn encode_list_row_group(
    mut pages: Vec<ObjectPage>,
    layout: Layout,
    compression: CompressionConfig,
    cancelled: &AtomicBool,
) -> Result<EncodedRowGroup, String> {
    check_cancelled(cancelled)?;
    if pages.iter().any(ObjectPage::is_summary) {
        return Err("cannot encode summary-only ObjectPage to Parquet".to_string());
    }
    if pages.len() > 1 && !pages.is_sorted_by(|a, b| a.first_key() <= b.first_key()) {
        pages.sort_by(|a, b| a.first_key().cmp(&b.first_key()));
    }
    let total_rows: usize = pages.iter().map(ObjectPage::len).sum();
    let total_key_bytes: usize = pages.iter().map(|p| p.key_data.len()).sum();
    let cols = columns_for(layout);
    let mut chunks = Vec::with_capacity(cols.len());

    // 0. key — encode & immediately free the largest arena (`key_data` + `key_offsets`).
    check_cancelled(cancelled)?;
    let (key_chunk, sorted_by_key) = encode_keys_column(
        &cols[0],
        compression,
        pages
            .iter()
            .map(|p| (p.key_data.as_slice(), p.key_offsets.as_slice())),
        total_rows,
        total_key_bytes,
    )?;
    chunks.push(key_chunk);
    for p in &mut pages {
        p.key_data = Vec::new();
        p.key_offsets = Vec::new();
    }

    // 1. size
    check_cancelled(cancelled)?;
    chunks.push(encode_u64_required_column(
        &cols[1],
        compression,
        pages.iter().map(|p| p.sizes.as_slice()),
        total_rows,
    )?);
    for p in &mut pages {
        p.sizes = Vec::new();
    }

    // 2. last_modified
    check_cancelled(cancelled)?;
    chunks.push(encode_list_last_modified(
        &cols[2],
        compression,
        &pages,
        total_rows,
    )?);
    for p in &mut pages {
        p.last_modified = Vec::new();
    }

    // 3. etag_md5 (adaptive dictionary vs 4 KiB Zstd probe vs zero-copy PLAIN)
    check_cancelled(cancelled)?;
    chunks.push(encode_list_etag_md5(
        &cols[3],
        compression,
        &mut pages,
        total_rows,
    )?);
    for p in &mut pages {
        p.etag_md5 = Vec::new();
        p.zero_md5_rows = None;
    }

    // 4. etag_parts
    check_cancelled(cancelled)?;
    chunks.push(encode_u16_required_column(
        &cols[4],
        compression,
        pages.iter().map(|p| p.etag_parts.as_slice()),
        total_rows,
    )?);
    for p in &mut pages {
        p.etag_parts = Vec::new();
    }

    // 5. etag_other (O(1) when all null)
    check_cancelled(cancelled)?;
    chunks.push(encode_sparse_string_column(
        &cols[5],
        compression,
        pages
            .iter()
            .map(|p| (p.row_flags.len(), p.etag_other.as_ref())),
        total_rows,
    )?);
    for p in &mut pages {
        p.etag_other = None;
    }

    // 6. storage_class
    check_cancelled(cancelled)?;
    chunks.push(encode_storage_class_column(
        &cols[6],
        compression,
        &pages,
        total_rows,
    )?);
    for p in &mut pages {
        p.storage_class = Vec::new();
        p.storage_class_other = None;
    }

    if layout == Layout::ListVersions {
        // 7. version_id
        check_cancelled(cancelled)?;
        chunks.push(encode_sparse_string_column(
            &cols[7],
            compression,
            pages
                .iter()
                .map(|p| (p.row_flags.len(), p.version_id.as_ref())),
            total_rows,
        )?);
        for p in &mut pages {
            p.version_id = None;
        }
        // 8. is_latest
        check_cancelled(cancelled)?;
        chunks.push(encode_flag_bool_column(
            &cols[8],
            compression,
            &pages,
            ROW_FLAG_LATEST,
            total_rows,
        )?);
        // 9. is_delete_marker
        check_cancelled(cancelled)?;
        chunks.push(encode_flag_bool_column(
            &cols[9],
            compression,
            &pages,
            ROW_FLAG_DELETE_MARKER,
            total_rows,
        )?);
    }

    Ok(EncodedRowGroup {
        num_rows: total_rows,
        chunks,
        sorted_by_key,
    })
}

pub(crate) fn encode_diff_row_group(
    mut batches: Vec<DiffColumnBatch>,
    compression: CompressionConfig,
    cancelled: &AtomicBool,
) -> Result<EncodedRowGroup, String> {
    check_cancelled(cancelled)?;
    let total_rows: usize = batches.iter().map(DiffColumnBatch::len).sum();
    let total_key_bytes: usize = batches.iter().map(|b| b.key_data.len()).sum();
    for b in &mut batches {
        b.left_checksum_mask = Vec::new();
        b.right_checksum_mask = Vec::new();
    }
    let cols = columns_for(Layout::Diff);
    let mut chunks = Vec::with_capacity(cols.len());

    // 0. key — drop largest buffer first.
    check_cancelled(cancelled)?;
    let (key_chunk, sorted_by_key) = encode_keys_column(
        &cols[0],
        compression,
        batches
            .iter()
            .map(|b| (b.key_data.as_slice(), b.key_offsets.as_slice())),
        total_rows,
        total_key_bytes,
    )?;
    chunks.push(key_chunk);
    for b in &mut batches {
        b.key_data = Vec::new();
        b.key_offsets = Vec::new();
    }

    // 1. status
    check_cancelled(cancelled)?;
    chunks.push(encode_diff_status_column(
        &cols[1],
        compression,
        &batches,
        total_rows,
    )?);

    // 2. left_size
    check_cancelled(cancelled)?;
    chunks.push(encode_diff_side_u64(
        &cols[2],
        compression,
        &batches,
        true,
        total_rows,
    )?);
    for b in &mut batches {
        b.left_size = Vec::new();
    }

    // 3. left_last_modified
    check_cancelled(cancelled)?;
    chunks.push(encode_diff_side_lm(
        &cols[3],
        compression,
        &batches,
        true,
        total_rows,
    )?);
    for b in &mut batches {
        b.left_last_modified = Vec::new();
    }

    // 4. left_etag_md5
    check_cancelled(cancelled)?;
    chunks.push(encode_diff_side_md5(
        &cols[4],
        compression,
        &mut batches,
        true,
        total_rows,
    )?);
    for b in &mut batches {
        b.left_etag_md5 = Vec::new();
        b.left_zero_md5_rows = None;
    }

    // 5. left_etag_parts
    check_cancelled(cancelled)?;
    chunks.push(encode_diff_side_parts(
        &cols[5],
        compression,
        &batches,
        true,
        total_rows,
    )?);
    for b in &mut batches {
        b.left_etag_parts = Vec::new();
    }

    // 6. left_etag_other
    check_cancelled(cancelled)?;
    chunks.push(encode_sparse_string_column(
        &cols[6],
        compression,
        batches
            .iter()
            .map(|b| (b.status.len(), b.left_etag_other.as_ref())),
        total_rows,
    )?);
    for b in &mut batches {
        b.left_etag_other = None;
    }

    // 7. right_size
    check_cancelled(cancelled)?;
    chunks.push(encode_diff_side_u64(
        &cols[7],
        compression,
        &batches,
        false,
        total_rows,
    )?);
    for b in &mut batches {
        b.right_size = Vec::new();
    }

    // 8. right_last_modified
    check_cancelled(cancelled)?;
    chunks.push(encode_diff_side_lm(
        &cols[8],
        compression,
        &batches,
        false,
        total_rows,
    )?);
    for b in &mut batches {
        b.right_last_modified = Vec::new();
    }

    // 9. right_etag_md5
    check_cancelled(cancelled)?;
    chunks.push(encode_diff_side_md5(
        &cols[9],
        compression,
        &mut batches,
        false,
        total_rows,
    )?);
    for b in &mut batches {
        b.right_etag_md5 = Vec::new();
        b.right_zero_md5_rows = None;
    }

    // 10. right_etag_parts
    check_cancelled(cancelled)?;
    chunks.push(encode_diff_side_parts(
        &cols[10],
        compression,
        &batches,
        false,
        total_rows,
    )?);
    for b in &mut batches {
        b.right_etag_parts = Vec::new();
    }

    // 11. right_etag_other
    check_cancelled(cancelled)?;
    chunks.push(encode_sparse_string_column(
        &cols[11],
        compression,
        batches
            .iter()
            .map(|b| (b.status.len(), b.right_etag_other.as_ref())),
        total_rows,
    )?);

    Ok(EncodedRowGroup {
        num_rows: total_rows,
        chunks,
        sorted_by_key,
    })
}

#[cfg(test)]
#[path = "parquet_v2_tests.rs"]
mod tests;
