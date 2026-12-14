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
    OTHER_STORAGE_CLASS, ObjectPage, PAGE_HINT_NON_STANDARD_SC, PAGE_HINT_NULL_ETAG,
    PAGE_HINT_ZERO_LM, PAGE_HINT_ZERO_SC, ROW_FLAG_COMMON_PREFIX, ROW_FLAG_DELETE_MARKER,
    ROW_FLAG_LATEST, SparseStringArena, extra_storage_classes_snapshot,
};
use crate::parquet_thrift::{
    ColumnChunkMeta, ColumnSpec, ColumnStats, CompressionCodec, Encoding, PageEncodingStat,
    PageType, columns_for, write_data_page_v2_header, write_dictionary_page_header,
};
use crate::utils::Layout;

/// One pre-encoded column chunk ready to stream directly to the output sink:
/// `prefix` carries the optional `DictionaryPage`, `DataPageV2` header, and
/// definition levels; `body` carries the `DataPageV2` values payload (zero-copy
/// `Bytes::from(values_raw)` for uncompressed columns such as random `etag_md5`).
pub(crate) struct EncodedColumnChunk {
    pub(crate) prefix: Vec<u8>,
    pub(crate) body: Bytes,
    pub(crate) meta: ColumnChunkMeta,
}

/// One pre-encoded row group (column chunks + row count).
pub(crate) struct EncodedRowGroup {
    pub(crate) num_rows: usize,
    pub(crate) chunks: Vec<EncodedColumnChunk>,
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
/// so a rare huge column never permanently pins >32 MiB.
const MAX_LOCAL_COMPRESS_SCRATCH_CAP: usize = 32 * 1024 * 1024;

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
        cctx.set_pledged_src_size(Some(total_len as u64))
            .map_err(|code| format!("ZSTD pledged size failed: {code}"))?;

        dst.clear();
        dst.reserve(zstd::zstd_safe::compress_bound(total_len));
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

#[inline]
fn put_uleb128(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let mut byte = (v & 0x7F) as u8;
        v >>= 7;
        if v != 0 {
            byte |= 0x80;
            out.push(byte);
        } else {
            out.push(byte);
            return;
        }
    }
}

#[inline]
fn put_zigzag_i64(out: &mut Vec<u8>, v: i64) {
    let zz = ((v << 1) ^ (v >> 63)) as u64;
    put_uleb128(out, zz);
}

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
    total_count: usize,
    started: bool,
    prev: i64,
    block: [i64; 128],
    in_block: usize,
}

impl DeltaI64Encoder {
    fn new(total_count: usize) -> Self {
        let mut out = Vec::with_capacity(16 + total_count * 2);
        put_uleb128(&mut out, 128);
        put_uleb128(&mut out, 4);
        put_uleb128(&mut out, total_count as u64);
        Self {
            out,
            total_count,
            started: false,
            prev: 0,
            block: [0; 128],
            in_block: 0,
        }
    }

    #[inline]
    fn put(&mut self, v: i64) {
        if !self.started {
            put_zigzag_i64(&mut self.out, v);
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

    fn finish(mut self) -> Vec<u8> {
        debug_assert!(self.total_count == 0 || self.started);
        if !self.started {
            put_zigzag_i64(&mut self.out, 0);
        }
        self.flush_block();
        self.out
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

    fn finish(mut self) -> Vec<u8> {
        if !self.started {
            put_zigzag_i64(&mut self.out, 0);
        }
        self.flush_block();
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

/// Word-wise `u64` common prefix length between two byte slices.
#[inline]
fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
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
        Some((combined, val_len)) => (combined, Bytes::new(), val_len),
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
            (prefix, Bytes::from(raw), val_len)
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
        },
    })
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

/// Encode `key` (`BYTE_ARRAY`, `REQUIRED`, `DELTA_BYTE_ARRAY`) across key arenas.
fn encode_keys_column<'a, I>(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    arenas: I,
    total_rows: usize,
    total_key_bytes: usize,
) -> Result<EncodedColumnChunk, String>
where
    I: IntoIterator<Item = (&'a [u8], &'a [i32])>,
{
    let mut prefix_enc = DeltaI32Encoder::new(total_rows);
    let mut suffix_enc = DeltaI32Encoder::new(total_rows);
    let mut suffixes = Vec::with_capacity(total_key_bytes / 3 + 64);

    let mut prev: &[u8] = &[];
    let mut min_key: Option<&[u8]> = None;
    let mut max_key: Option<&[u8]> = None;

    for (data, offsets) in arenas {
        let n = offsets.len().saturating_sub(1);
        if n == 0 {
            continue;
        }
        // Track chunk min/max across arena endpoints (and record peaks/valleys if unsorted).
        let first = &data[offsets[0] as usize..offsets[1] as usize];
        let last = &data[offsets[n - 1] as usize..offsets[n] as usize];
        if min_key.is_none_or(|m| first < m) {
            min_key = Some(first);
        }
        if max_key.is_none_or(|m| last > m) {
            max_key = Some(last);
        }
        for i in 0..n {
            let s = offsets[i] as usize;
            let e = offsets[i + 1] as usize;
            let cur = &data[s..e];
            // If an input page is ever non-monotonic (`cur < prev`), `prev` is a
            // local maximum and `cur` is a local minimum.
            if cur < prev {
                if min_key.is_none_or(|m| cur < m) {
                    min_key = Some(cur);
                }
                if max_key.is_none_or(|m| prev > m) {
                    max_key = Some(prev);
                }
            }
            let pfx = common_prefix_len(prev, cur);
            let sfx = cur.len() - pfx;
            prefix_enc.put(pfx as i32);
            suffix_enc.put(sfx as i32);
            suffixes.extend_from_slice(&cur[pfx..]);
            prev = cur;
        }
    }

    let mut pfx_lens = prefix_enc.finish();
    let sfx_lens = suffix_enc.finish();
    let uncomp_len = pfx_lens.len() + sfx_lens.len() + suffixes.len();
    let uncomp_i32 =
        i32::try_from(uncomp_len).map_err(|_| "Parquet data page exceeds i32::MAX".to_string())?;
    let rows_i32 = i32::try_from(total_rows)
        .map_err(|_| "Parquet row group exceeds i32::MAX rows".to_string())?;
    let stats = ColumnStats::bytes(min_key, max_key, None, 0);

    // Stream the three delta segments directly into Zstd without concatenating
    // the 3-6 MiB `suffixes` buffer into a temporary `values_raw` allocation.
    if let Some(lvl) = compression.zstd_level
        && uncomp_len > 0
    {
        let compressed =
            LOCAL_COMPRESS_SCRATCH.with(|slot| -> Result<Option<(Vec<u8>, usize)>, String> {
                let mut scratch = slot.borrow_mut();
                let slices: [&[u8]; 3] = [&pfx_lens, &sfx_lens, &suffixes];
                zstd_compress_slices_into(lvl, &slices, uncomp_len, &mut scratch)?;
                let out = if scratch.len() < uncomp_len {
                    let mut hdr = Vec::with_capacity(40);
                    write_data_page_v2_header(
                        &mut hdr,
                        uncomp_i32,
                        i32::try_from(scratch.len())
                            .map_err(|_| "Parquet compressed data page exceeds i32::MAX")?,
                        rows_i32,
                        0,
                        rows_i32,
                        Encoding::DeltaByteArray,
                        0,
                        true,
                    );
                    let hdr_len = hdr.len();
                    let mut combined = Vec::with_capacity(hdr_len + scratch.len());
                    combined.extend_from_slice(&hdr);
                    combined.extend_from_slice(&scratch);
                    Some((combined, hdr_len))
                } else {
                    None
                };
                if scratch.capacity() > MAX_LOCAL_COMPRESS_SCRATCH_CAP {
                    scratch.clear();
                    scratch.shrink_to(4 * 1024 * 1024);
                }
                Ok(out)
            })?;
        if let Some((combined, hdr_len)) = compressed {
            let total_compressed_size = combined.len();
            let total_uncompressed_size = hdr_len + uncomp_len;
            return Ok(EncodedColumnChunk {
                prefix: combined,
                body: Bytes::new(),
                meta: ColumnChunkMeta {
                    col,
                    codec: compression.codec,
                    encodings: vec![Encoding::DeltaByteArray],
                    encoding_stats: vec![PageEncodingStat {
                        page_type: PageType::DataPageV2,
                        encoding: Encoding::DeltaByteArray,
                        count: 1,
                    }],
                    num_values: total_rows as i64,
                    total_uncompressed_size: total_uncompressed_size as i64,
                    total_compressed_size: total_compressed_size as i64,
                    rel_data_page_offset: 0,
                    rel_dict_page_offset: None,
                    statistics: Some(stats),
                    unencoded_byte_array_data_bytes: Some(total_key_bytes as i64),
                },
            });
        }
    }

    pfx_lens.reserve(sfx_lens.len() + suffixes.len());
    pfx_lens.extend_from_slice(&sfx_lens);
    pfx_lens.extend_from_slice(&suffixes);

    finalize_column_chunk(
        col,
        CompressionConfig::UNCOMPRESSED,
        None,
        Vec::new(),
        pfx_lens,
        Encoding::DeltaByteArray,
        total_rows,
        0,
        Some(stats),
        Some(total_key_bytes as i64),
    )
}

/// Encode `size` (`INT64`, `UInt64`, `REQUIRED`, `DELTA_BINARY_PACKED`).
fn encode_u64_required_column<'a, I>(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    slices: I,
    total_rows: usize,
) -> Result<EncodedColumnChunk, String>
where
    I: IntoIterator<Item = &'a [u64]>,
{
    let mut enc = DeltaI64Encoder::new(total_rows);
    let mut min_v = u64::MAX;
    let mut max_v = 0u64;
    for s in slices {
        for &v in s {
            if v < min_v {
                min_v = v;
            }
            if v > max_v {
                max_v = v;
            }
            enc.put(v as i64);
        }
    }
    let stats =
        (total_rows > 0).then(|| ColumnStats::i64(Some(min_v as i64), Some(max_v as i64), 0));
    finalize_column_chunk(
        col,
        compression,
        None,
        Vec::new(),
        enc.finish(),
        Encoding::DeltaBinaryPacked,
        total_rows,
        0,
        stats,
        None,
    )
}

/// Encode optional `last_modified` (`INT64`, `Timestamp(MILLIS, UTC)`, `DELTA_BINARY_PACKED`)
/// for `List` / `ListVersions` pages (0 means NULL).
fn encode_list_last_modified(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    pages: &[ObjectPage],
    total_rows: usize,
) -> Result<EncodedColumnChunk, String> {
    let any_zero_hint = pages.iter().any(|p| p.page_hints & PAGE_HINT_ZERO_LM != 0);
    let mut num_nulls = 0usize;
    let (def_levels, enc_bytes, min_v, max_v) = if !any_zero_hint {
        let mut enc = DeltaI64Encoder::new(total_rows);
        let mut min_v = i64::MAX;
        let mut max_v = i64::MIN;
        for p in pages {
            for &ms in &p.last_modified {
                if ms < min_v {
                    min_v = ms;
                }
                if ms > max_v {
                    max_v = ms;
                }
                enc.put(ms);
            }
        }
        (
            encode_constant_def_levels(total_rows, 1),
            enc.finish(),
            min_v,
            max_v,
        )
    } else {
        let mut non_nulls = 0usize;
        for p in pages {
            for &ms in &p.last_modified {
                if ms != 0 {
                    non_nulls += 1;
                }
            }
        }
        if non_nulls == 0 {
            return encode_all_null_column(col, total_rows);
        }
        num_nulls = total_rows - non_nulls;
        let mut def = RleU8Encoder::new(1, 32);
        let mut enc = DeltaI64Encoder::new(non_nulls);
        let mut min_v = i64::MAX;
        let mut max_v = i64::MIN;
        for p in pages {
            for &ms in &p.last_modified {
                if ms != 0 {
                    def.put(1);
                    if ms < min_v {
                        min_v = ms;
                    }
                    if ms > max_v {
                        max_v = ms;
                    }
                    enc.put(ms);
                } else {
                    def.put(0);
                }
            }
        }
        (def.finish(), enc.finish(), min_v, max_v)
    };

    let non_null = total_rows - num_nulls;
    let stats = ColumnStats::i64(
        (non_null > 0).then_some(min_v),
        (non_null > 0).then_some(max_v),
        num_nulls as i64,
    );
    finalize_column_chunk(
        col,
        compression,
        None,
        def_levels,
        enc_bytes,
        Encoding::DeltaBinaryPacked,
        total_rows,
        num_nulls,
        Some(stats),
        None,
    )
}

/// Adaptive `FIXED_LEN_BYTE_ARRAY(16)` encoder for `etag_md5`:
/// - Samples up to 64 non-null MD5s: if `<= 16` distinct values (repeated/mock ETags),
///   tries `RLE_DICTIONARY` (capped at 256 entries) + ZSTD for tiny output & <50µs encode.
/// - Otherwise probes the first 4 KiB via reusable `LOCAL_ZSTD`: structured/repeated MD5s
///   stay ZSTD-compressed, while high-entropy random MD5s write raw UNCOMPRESSED `PLAIN`.
fn encode_adaptive_md5_slices(
    col: &'static ColumnSpec,
    compression: CompressionConfig,
    def_levels: Vec<u8>,
    present_slices: Option<Vec<&[u8; 16]>>,
    flat_all_present: Option<&[&[u8]]>,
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

    // Fast path when all rows are present (contiguous 16-byte slices per page/batch).
    if let Some(chunks) = flat_all_present {
        // Sample up to 64 rows across chunks.
        let mut sample = [0u128; 17];
        let mut uniq = 0usize;
        let stride = (non_null / 64).max(1);
        let mut global_idx = 0usize;
        let mut next_pick = 0usize;
        'sample: for ch in chunks {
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
            // Try RLE_DICTIONARY (abort cleanly if > 256 unique entries).
            if let Some((dict_bytes, dict_n, idx_bytes)) =
                try_encode_md5_dict_chunks(chunks, non_null)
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
                    None,
                    None,
                );
            }
        }

        let mut raw = Vec::with_capacity(non_null * 16);
        for ch in chunks {
            raw.extend_from_slice(ch);
        }
        let eff_comp = effective_md5_compression(&raw, compression);
        return finalize_column_chunk(
            col,
            eff_comp,
            None,
            def_levels,
            raw,
            Encoding::Plain,
            total_rows,
            num_nulls,
            None,
            None,
        );
    }

    // Sparse/nullable path: consume pre-collected non-null 16-byte slices without cloning.
    let items = present_slices.unwrap_or_default();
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
            None,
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
        None,
        None,
    )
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
    pages: &[ObjectPage],
    total_rows: usize,
) -> Result<EncodedColumnChunk, String> {
    let any_null_hint = pages
        .iter()
        .any(|p| p.page_hints & PAGE_HINT_NULL_ETAG != 0);
    if !any_null_hint {
        let chunks: Vec<&[u8]> = pages.iter().map(|p| p.etag_md5.as_slice()).collect();
        return encode_adaptive_md5_slices(
            col,
            compression,
            encode_constant_def_levels(total_rows, 1),
            None,
            Some(&chunks),
            total_rows,
            0,
        );
    }

    let mut def = RleU8Encoder::new(1, 32);
    let mut num_nulls = 0usize;
    let mut present_slices: Vec<&[u8; 16]> = Vec::with_capacity(total_rows);
    for p in pages {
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
        let chunks: Vec<&[u8]> = pages.iter().map(|p| p.etag_md5.as_slice()).collect();
        return encode_adaptive_md5_slices(
            col,
            compression,
            def_levels,
            None,
            Some(&chunks),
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
/// O(n/128) all-zero fast path.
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
    let values_raw = if all_zero {
        encode_delta_i32_all_zeros(total_rows)
    } else {
        let mut enc = DeltaI32Encoder::new(total_rows);
        for s in slices {
            for &v in s {
                enc.put(i32::from(v));
            }
        }
        enc.finish()
    };
    finalize_column_chunk(
        col,
        compression,
        None,
        Vec::new(),
        values_raw,
        Encoding::DeltaBinaryPacked,
        total_rows,
        0,
        None,
        None,
    )
}

/// Encode a sparse nullable UTF-8 column (`etag_other`, `version_id`) directly from
/// `Option<&SparseStringArena>` per page/batch (O(1) when all null).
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
    finalize_column_chunk(
        col,
        compression,
        None,
        def.finish(),
        values,
        Encoding::Plain,
        total_rows,
        num_nulls,
        None,
        None,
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

    // General path: map observed `u8` storage-class codes directly to dense dict indices.
    let extra = extra_storage_classes_snapshot();
    let known_len = KNOWN_STORAGE_CLASSES.len();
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
        let mut enc = DeltaI64Encoder::new(total_rows);
        let mut min_v = u64::MAX;
        let mut max_v = 0u64;
        for b in batches {
            let sizes = if is_left { &b.left_size } else { &b.right_size };
            for &v in sizes {
                if v < min_v {
                    min_v = v;
                }
                if v > max_v {
                    max_v = v;
                }
                enc.put(v as i64);
            }
        }
        let stats = ColumnStats::i64(
            (total_rows > 0).then_some(min_v as i64),
            (total_rows > 0).then_some(max_v as i64),
            0,
        );
        return finalize_column_chunk(
            col,
            compression,
            None,
            encode_constant_def_levels(total_rows, 1),
            enc.finish(),
            Encoding::DeltaBinaryPacked,
            total_rows,
            0,
            Some(stats),
            None,
        );
    }

    let mut non_null = 0usize;
    for b in batches {
        for &st in &b.status {
            if st != absent_status {
                non_null += 1;
            }
        }
    }
    if non_null == 0 {
        return encode_all_null_column(col, total_rows);
    }
    let num_nulls = total_rows - non_null;
    let mut def = RleU8Encoder::new(1, 64);
    let mut enc = DeltaI64Encoder::new(non_null);
    let mut min_v = u64::MAX;
    let mut max_v = 0u64;
    for b in batches {
        let sizes = if is_left { &b.left_size } else { &b.right_size };
        for (&st, &v) in b.status.iter().zip(sizes.iter()) {
            if st != absent_status {
                def.put(1);
                if v < min_v {
                    min_v = v;
                }
                if v > max_v {
                    max_v = v;
                }
                enc.put(v as i64);
            } else {
                def.put(0);
            }
        }
    }
    let stats = ColumnStats::i64(Some(min_v as i64), Some(max_v as i64), num_nulls as i64);
    finalize_column_chunk(
        col,
        compression,
        None,
        def.finish(),
        enc.finish(),
        Encoding::DeltaBinaryPacked,
        total_rows,
        num_nulls,
        Some(stats),
        None,
    )
}

fn encode_diff_side_lm(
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
    let null_hint = if is_left {
        DIFF_HINT_LEFT_ABSENT | DIFF_HINT_LEFT_ZERO_LM
    } else {
        DIFF_HINT_RIGHT_ABSENT | DIFF_HINT_RIGHT_ZERO_LM
    };
    let any_null = batches.iter().any(|b| b.hints & null_hint != 0);

    if !any_null {
        let mut enc = DeltaI64Encoder::new(total_rows);
        let mut min_v = i64::MAX;
        let mut max_v = i64::MIN;
        for b in batches {
            let lms = if is_left {
                &b.left_last_modified
            } else {
                &b.right_last_modified
            };
            for &ms in lms {
                if ms < min_v {
                    min_v = ms;
                }
                if ms > max_v {
                    max_v = ms;
                }
                enc.put(ms);
            }
        }
        let stats = ColumnStats::i64(
            (total_rows > 0).then_some(min_v),
            (total_rows > 0).then_some(max_v),
            0,
        );
        return finalize_column_chunk(
            col,
            compression,
            None,
            encode_constant_def_levels(total_rows, 1),
            enc.finish(),
            Encoding::DeltaBinaryPacked,
            total_rows,
            0,
            Some(stats),
            None,
        );
    }

    let mut non_null = 0usize;
    for b in batches {
        let lms = if is_left {
            &b.left_last_modified
        } else {
            &b.right_last_modified
        };
        for (&st, &ms) in b.status.iter().zip(lms.iter()) {
            if st != absent_status && ms != 0 {
                non_null += 1;
            }
        }
    }
    if non_null == 0 {
        return encode_all_null_column(col, total_rows);
    }
    let num_nulls = total_rows - non_null;
    let mut def = RleU8Encoder::new(1, 64);
    let mut enc = DeltaI64Encoder::new(non_null);
    let mut min_v = i64::MAX;
    let mut max_v = i64::MIN;
    for b in batches {
        let lms = if is_left {
            &b.left_last_modified
        } else {
            &b.right_last_modified
        };
        for (&st, &ms) in b.status.iter().zip(lms.iter()) {
            if st != absent_status && ms != 0 {
                def.put(1);
                if ms < min_v {
                    min_v = ms;
                }
                if ms > max_v {
                    max_v = ms;
                }
                enc.put(ms);
            } else {
                def.put(0);
            }
        }
    }
    let stats = ColumnStats::i64(Some(min_v), Some(max_v), num_nulls as i64);
    finalize_column_chunk(
        col,
        compression,
        None,
        def.finish(),
        enc.finish(),
        Encoding::DeltaBinaryPacked,
        total_rows,
        num_nulls,
        Some(stats),
        None,
    )
}

fn encode_diff_side_md5(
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
    let null_hint = if is_left {
        DIFF_HINT_LEFT_ABSENT | DIFF_HINT_LEFT_NULL_ETAG
    } else {
        DIFF_HINT_RIGHT_ABSENT | DIFF_HINT_RIGHT_NULL_ETAG
    };
    let any_null = batches.iter().any(|b| b.hints & null_hint != 0);
    if !any_null {
        let chunks: Vec<&[u8]> = batches
            .iter()
            .map(|b| {
                if is_left {
                    b.left_etag_md5.as_slice()
                } else {
                    b.right_etag_md5.as_slice()
                }
            })
            .collect();
        return encode_adaptive_md5_slices(
            col,
            compression,
            encode_constant_def_levels(total_rows, 1),
            None,
            Some(&chunks),
            total_rows,
            0,
        );
    }

    let mut def = RleU8Encoder::new(1, 64);
    let mut num_nulls = 0usize;
    let mut present_slices: Vec<&[u8; 16]> = Vec::with_capacity(total_rows);
    for b in batches {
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
        let chunks: Vec<&[u8]> = batches
            .iter()
            .map(|b| {
                if is_left {
                    b.left_etag_md5.as_slice()
                } else {
                    b.right_etag_md5.as_slice()
                }
            })
            .collect();
        return encode_adaptive_md5_slices(
            col,
            compression,
            def_levels,
            None,
            Some(&chunks),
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
        let values_raw = if all_zero {
            encode_delta_i32_all_zeros(total_rows)
        } else {
            let mut enc = DeltaI32Encoder::new(total_rows);
            for b in batches {
                let p = if is_left {
                    &b.left_etag_parts
                } else {
                    &b.right_etag_parts
                };
                for &v in p {
                    enc.put(i32::from(v));
                }
            }
            enc.finish()
        };
        return finalize_column_chunk(
            col,
            compression,
            None,
            encode_constant_def_levels(total_rows, 1),
            values_raw,
            Encoding::DeltaBinaryPacked,
            total_rows,
            0,
            None,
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
    let values_raw = if all_zero {
        for b in batches {
            for &st in &b.status {
                def.put(u8::from(st != absent_status));
            }
        }
        encode_delta_i32_all_zeros(non_null)
    } else {
        let mut enc = DeltaI32Encoder::new(non_null);
        for b in batches {
            let p = if is_left {
                &b.left_etag_parts
            } else {
                &b.right_etag_parts
            };
            for (&st, &v) in b.status.iter().zip(p.iter()) {
                if st != absent_status {
                    def.put(1);
                    enc.put(i32::from(v));
                } else {
                    def.put(0);
                }
            }
        }
        enc.finish()
    };
    finalize_column_chunk(
        col,
        compression,
        None,
        def.finish(),
        values_raw,
        Encoding::DeltaBinaryPacked,
        total_rows,
        num_nulls,
        None,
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
    chunks.push(encode_keys_column(
        &cols[0],
        compression,
        pages
            .iter()
            .map(|p| (p.key_data.as_slice(), p.key_offsets.as_slice())),
        total_rows,
        total_key_bytes,
    )?);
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

    // 3. etag_md5 (adaptive dictionary vs 4 KiB Zstd probe vs raw PLAIN)
    check_cancelled(cancelled)?;
    chunks.push(encode_list_etag_md5(
        &cols[3],
        compression,
        &pages,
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
    chunks.push(encode_keys_column(
        &cols[0],
        compression,
        batches
            .iter()
            .map(|b| (b.key_data.as_slice(), b.key_offsets.as_slice())),
        total_rows,
        total_key_bytes,
    )?);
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
        &batches,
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
        &batches,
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
    })
}

#[cfg(test)]
mod tests {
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
                *slot =
                    ((i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x5A5A_A5A5_1234_5678) & mask;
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
                let mut props =
                    ObjectProps::new_open(S3_TASK_CONTEXT_DIR_LEFT_LIST_MODE, size, md5);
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
}
