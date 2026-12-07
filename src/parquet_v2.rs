//! Direct native Parquet v2 columnar encoder — zero Arrow runtime dependency.
//!
//! Encodes `s3tl`'s columnar `ObjectPage` and `DiffColumnBatch` arenas straight
//! into Parquet v2 `DataPageV2` / `DictionaryPage` chunks using `parquet`'s
//! low-level `SerializedFileWriter`, `SerializedPageWriter`, and
//! `SerializedRowGroupWriter::append_column`:
//! - **Thread-local reusable `zstd::bulk::Compressor`**: eliminates per-column
//!   `ZSTD_CCtx` allocation and teardown.
//! - **Direct `DELTA_BYTE_ARRAY`** for `key` with 8-byte word-wise prefix
//!   matching straight from `(key_data, key_offsets)`.
//! - **Direct `DELTA_BINARY_PACKED`** for `size`, `last_modified`, `etag_parts`
//!   with O(n/128) constant-zero fast path and single-pass min/max statistics.
//! - **Adaptive `etag_md5`**: samples cardinality per row group — repeated/mock
//!   ETags use `RLE_DICTIONARY` + ZSTD (tiny output, microseconds to encode),
//!   while high-entropy real MD5 hashes write raw uncompressed `PLAIN`
//!   `DataPageV2` in a single copy (zero ZSTD CPU wasted on random bytes).
//! - **Direct `RLE_DICTIONARY`** for `storage_class` & `status` straight from
//!   `u8` codes (zero hash table, O(1) all-STANDARD fast path).
//! - **O(1) all-null `DataPageV2`** for sparse `etag_other` & `version_id`.

use bytes::Bytes;
use parquet::basic::{
    Compression, Encoding, EncodingMask, LogicalType, PageType, Repetition, TimeUnit,
    Type as PhysicalType,
};
use parquet::column::page::{CompressedPage, Page, PageWriter};
use parquet::column::writer::ColumnCloseResult;
use parquet::data_type::ByteArray;
use parquet::file::metadata::{ColumnChunkMetaData, KeyValue, PageEncodingStats, SortingColumn};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::file::statistics::{Statistics, ValueStatistics};
use parquet::file::writer::{SerializedFileWriter, SerializedPageWriter, TrackedWrite};
use parquet::schema::types::{
    ColumnDescPtr, SchemaDescPtr, SchemaDescriptor, Type as SchemaType, TypePtr,
};
use std::cell::RefCell;
use std::sync::Arc;

use crate::core::{
    DIFF_HINT_LEFT_ABSENT, DIFF_HINT_LEFT_NULL_ETAG, DIFF_HINT_LEFT_ZERO_LM,
    DIFF_HINT_RIGHT_ABSENT, DIFF_HINT_RIGHT_NULL_ETAG, DIFF_HINT_RIGHT_ZERO_LM,
    DIFF_STATUS_LEFT_ONLY, DIFF_STATUS_RIGHT_ONLY, DiffColumnBatch, KNOWN_STORAGE_CLASSES,
    OTHER_STORAGE_CLASS, ObjectPage, PAGE_HINT_NON_STANDARD_SC, PAGE_HINT_NULL_ETAG,
    PAGE_HINT_ZERO_LM, PAGE_HINT_ZERO_SC, ROW_FLAG_COMMON_PREFIX, ROW_FLAG_DELETE_MARKER,
    ROW_FLAG_LATEST, SparseStringArena, extra_storage_classes_snapshot,
};
use crate::utils::{DIFF_SCHEMA, LIST_SCHEMA, LIST_VERSIONS_SCHEMA, Layout, SCHEMA_METADATA_KEY};

/// One pre-encoded column chunk ready to splice into a `SerializedRowGroupWriter`.
pub(crate) struct EncodedColumnChunk {
    pub(crate) data: Bytes,
    pub(crate) close: ColumnCloseResult,
}

pub(crate) type EncodedRowGroup = Vec<EncodedColumnChunk>;

#[derive(Clone, Copy)]
pub(crate) struct CompressionConfig {
    pub(crate) codec: Compression,
    pub(crate) zstd_level: Option<i32>,
}

impl CompressionConfig {
    pub(crate) fn from_parquet(codec: Compression) -> Self {
        let zstd_level = match codec {
            Compression::ZSTD(lvl) => Some(lvl.compression_level()),
            _ => None,
        };
        Self { codec, zstd_level }
    }
}

// ── Thread-local reusable ZSTD compressor ──────────────────

struct CachedZstd {
    level: i32,
    compressor: zstd::bulk::Compressor<'static>,
}

thread_local! {
    static LOCAL_ZSTD: RefCell<Option<CachedZstd>> = const { RefCell::new(None) };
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
        let bound = zstd::zstd_safe::compress_bound(src.len());
        let start = dst.len();
        dst.reserve(bound);
        // `compress_to_buffer` writes into an uninitialized spare-capacity slice safely via `set_len`.
        let spare = dst.spare_capacity_mut();
        let out_slice =
            unsafe { std::slice::from_raw_parts_mut(spare.as_mut_ptr().cast::<u8>(), spare.len()) };
        let written = cached
            .compressor
            .compress_to_buffer(src, out_slice)
            .map_err(|e| format!("ZSTD compress failed: {e}"))?;
        unsafe {
            dst.set_len(start + written);
        }
        Ok(())
    })
}

// ── Parquet Schema Construction ────────────────────────────

fn prim_field(
    name: &str,
    phys: PhysicalType,
    rep: Repetition,
    logical: Option<LogicalType>,
    length: Option<i32>,
) -> TypePtr {
    let mut b = SchemaType::primitive_type_builder(name, phys).with_repetition(rep);
    if let Some(lt) = logical {
        b = b.with_logical_type(Some(lt));
    }
    if let Some(len) = length {
        b = b.with_length(len);
    }
    Arc::new(b.build().expect("valid static parquet field"))
}

pub(crate) fn parquet_schema_for(layout: Layout) -> TypePtr {
    let utf8_req = |n| {
        prim_field(
            n,
            PhysicalType::BYTE_ARRAY,
            Repetition::REQUIRED,
            Some(LogicalType::String),
            None,
        )
    };
    let utf8_opt = |n| {
        prim_field(
            n,
            PhysicalType::BYTE_ARRAY,
            Repetition::OPTIONAL,
            Some(LogicalType::String),
            None,
        )
    };
    let u64_ty = LogicalType::integer(64, false);
    let u16_ty = LogicalType::integer(16, false);
    let ts_utc = LogicalType::timestamp(true, TimeUnit::MILLIS);

    let fields = match layout {
        Layout::List | Layout::ListVersions => {
            let mut f = vec![
                utf8_req("key"),
                prim_field(
                    "size",
                    PhysicalType::INT64,
                    Repetition::REQUIRED,
                    Some(u64_ty),
                    None,
                ),
                prim_field(
                    "last_modified",
                    PhysicalType::INT64,
                    Repetition::OPTIONAL,
                    Some(ts_utc),
                    None,
                ),
                prim_field(
                    "etag_md5",
                    PhysicalType::FIXED_LEN_BYTE_ARRAY,
                    Repetition::OPTIONAL,
                    None,
                    Some(16),
                ),
                prim_field(
                    "etag_parts",
                    PhysicalType::INT32,
                    Repetition::REQUIRED,
                    Some(u16_ty),
                    None,
                ),
                utf8_opt("etag_other"),
                utf8_opt("storage_class"),
            ];
            if layout == Layout::ListVersions {
                f.push(utf8_opt("version_id"));
                f.push(prim_field(
                    "is_latest",
                    PhysicalType::BOOLEAN,
                    Repetition::REQUIRED,
                    None,
                    None,
                ));
                f.push(prim_field(
                    "is_delete_marker",
                    PhysicalType::BOOLEAN,
                    Repetition::REQUIRED,
                    None,
                    None,
                ));
            }
            f
        }
        Layout::Diff => vec![
            utf8_req("key"),
            utf8_req("status"),
            prim_field(
                "left_size",
                PhysicalType::INT64,
                Repetition::OPTIONAL,
                Some(u64_ty.clone()),
                None,
            ),
            prim_field(
                "left_last_modified",
                PhysicalType::INT64,
                Repetition::OPTIONAL,
                Some(ts_utc.clone()),
                None,
            ),
            prim_field(
                "left_etag_md5",
                PhysicalType::FIXED_LEN_BYTE_ARRAY,
                Repetition::OPTIONAL,
                None,
                Some(16),
            ),
            prim_field(
                "left_etag_parts",
                PhysicalType::INT32,
                Repetition::OPTIONAL,
                Some(u16_ty.clone()),
                None,
            ),
            utf8_opt("left_etag_other"),
            prim_field(
                "right_size",
                PhysicalType::INT64,
                Repetition::OPTIONAL,
                Some(u64_ty),
                None,
            ),
            prim_field(
                "right_last_modified",
                PhysicalType::INT64,
                Repetition::OPTIONAL,
                Some(ts_utc),
                None,
            ),
            prim_field(
                "right_etag_md5",
                PhysicalType::FIXED_LEN_BYTE_ARRAY,
                Repetition::OPTIONAL,
                None,
                Some(16),
            ),
            prim_field(
                "right_etag_parts",
                PhysicalType::INT32,
                Repetition::OPTIONAL,
                Some(u16_ty),
                None,
            ),
            utf8_opt("right_etag_other"),
        ],
    };

    Arc::new(
        SchemaType::group_type_builder("s3tl")
            .with_fields(fields)
            .build()
            .expect("valid static parquet schema"),
    )
}

pub(crate) fn create_file_writer(
    layout: Layout,
    compression: Compression,
    row_group_size: usize,
) -> Result<(SerializedFileWriter<Vec<u8>>, SchemaDescPtr), String> {
    let schema = parquet_schema_for(layout);
    let schema_descr = Arc::new(SchemaDescriptor::new(Arc::clone(&schema)));
    let mut props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(compression)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_max_row_group_row_count(Some(row_group_size.max(1)))
        .set_key_value_metadata(Some(vec![KeyValue::new(
            SCHEMA_METADATA_KEY.to_string(),
            match layout {
                Layout::List => LIST_SCHEMA,
                Layout::ListVersions => LIST_VERSIONS_SCHEMA,
                Layout::Diff => DIFF_SCHEMA,
            }
            .to_string(),
        )]));

    if layout == Layout::Diff {
        props = props.set_sorting_columns(Some(vec![SortingColumn {
            column_idx: 0,
            descending: false,
            nulls_first: false,
        }]));
    }

    let file = SerializedFileWriter::new(Vec::new(), schema, Arc::new(props.build()))
        .map_err(|e| format!("Parquet writer error: {e}"))?;
    Ok((file, schema_descr))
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

/// Pack 32 `u64` values (each fitting in `bw` bits, `1 <= bw <= 64`) LSB-first
/// into `4 * bw` bytes appended to `out`.
#[inline]
fn pack_32_values(out: &mut Vec<u8>, vals: &[u64; 32], bw: u8) {
    if bw == 0 {
        return;
    }
    let bw = bw as usize;
    let total_bytes = bw * 4;
    let start = out.len();
    out.resize(start + total_bytes, 0);
    let dst = &mut out[start..start + total_bytes];

    // Fast path for byte-aligned widths or general 128-bit accumulator.
    let mut bit_pos = 0usize;
    let mut acc: u128 = 0;
    let mut bits_in_acc = 0usize;
    let mut byte_idx = 0usize;
    for &v in vals {
        acc |= (v as u128) << bits_in_acc;
        bits_in_acc += bw;
        while bits_in_acc >= 64 {
            let chunk = (acc as u64).to_le_bytes();
            dst[byte_idx..byte_idx + 8].copy_from_slice(&chunk);
            byte_idx += 8;
            acc >>= 64;
            bits_in_acc -= 64;
        }
        bit_pos += bw;
    }
    let _ = bit_pos;
    while bits_in_acc > 0 {
        dst[byte_idx] = acc as u8;
        byte_idx += 1;
        acc >>= 8;
        bits_in_acc = bits_in_acc.saturating_sub(8);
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
                self.flush_literals();
            }
            return;
        }
        // Value changed.
        if self.run_len >= 8 {
            self.flush_literals();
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

    fn emit_bitpacked_prefix(&mut self, groups: usize) {
        if groups == 0 {
            return;
        }
        let n = groups * 8;
        put_uleb128(&mut self.out, ((groups as u64) << 1) | 1);
        for g in 0..groups {
            let chunk: [u8; 8] = self.literals[g * 8..(g + 1) * 8]
                .try_into()
                .expect("exact 8-byte chunk");
            pack_8_u8(&mut self.out, &chunk, self.bit_width);
        }
        self.literals.drain(..n);
    }

    fn flush_literals(&mut self) {
        if self.literals.is_empty() {
            return;
        }
        let rem = self.literals.len() % 8;
        if rem != 0 {
            self.literals.resize(self.literals.len() + (8 - rem), 0);
        }
        let groups = self.literals.len() / 8;
        self.emit_bitpacked_prefix(groups);
    }

    fn flush_pending(&mut self) {
        if self.run_len >= 8 {
            self.flush_literals();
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
                self.flush_literals();
            }
        } else {
            self.flush_literals();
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
            let mut adj = [0u64; 32];
            let mut or_all = 0u64;
            for j in 0..n {
                let a = u64::from(self.block[start + j].wrapping_sub(min_delta) as u32);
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
/// by a `DictionaryPage`) into an `EncodedColumnChunk` ready for `append_column`.
#[allow(clippy::too_many_arguments)]
fn finalize_column_chunk(
    descr: ColumnDescPtr,
    compression: CompressionConfig,
    dict_raw: Option<(Vec<u8>, u32)>,
    def_levels: Vec<u8>,
    values_raw: Vec<u8>,
    encoding: Encoding,
    num_rows: usize,
    num_nulls: usize,
    statistics: Option<Statistics>,
    unencoded_byte_array_bytes: Option<i64>,
) -> Result<EncodedColumnChunk, String> {
    let err = |e: parquet::errors::ParquetError| format!("Parquet write error: {e}");
    let mut tracked = TrackedWrite::new(Vec::with_capacity(
        64 + def_levels.len() + values_raw.len() / 2,
    ));
    let mut total_compressed_size: usize = 0;
    let mut total_uncompressed_size: usize = 0;
    let mut encodings: Vec<Encoding> = Vec::with_capacity(3);
    let mut encoding_stats: Vec<PageEncodingStats> = Vec::with_capacity(2);
    let mut dict_page_offset: Option<i64> = None;

    {
        let mut pw = SerializedPageWriter::new(&mut tracked);

        // 1. Optional DictionaryPage (MUST use column chunk's codec when compressed).
        if let Some((dict_bytes, dict_num_values)) = dict_raw {
            let uncomp_len = dict_bytes.len();
            let page_buf = if let Some(lvl) = compression.zstd_level {
                let mut comp = Vec::with_capacity(uncomp_len);
                zstd_compress_into(lvl, &dict_bytes, &mut comp)?;
                Bytes::from(comp)
            } else {
                Bytes::from(dict_bytes)
            };
            let page = Page::DictionaryPage {
                buf: page_buf,
                num_values: dict_num_values,
                encoding: Encoding::PLAIN,
                is_sorted: false,
            };
            let spec = pw
                .write_page(CompressedPage::new(page, uncomp_len))
                .map_err(err)?;
            dict_page_offset = Some(spec.offset as i64);
            total_compressed_size += spec.compressed_size;
            total_uncompressed_size += spec.uncompressed_size;
            encodings.push(Encoding::PLAIN);
            encoding_stats.push(PageEncodingStats {
                page_type: PageType::DICTIONARY_PAGE,
                encoding: Encoding::PLAIN,
                count: 1,
            });
        }

        // 2. DataPageV2: `[def_levels][compressed_or_raw values]`
        let def_len = def_levels.len();
        let uncomp_size = def_len + values_raw.len();
        let mut page_buf = def_levels;
        let is_compressed = if let Some(lvl) = compression.zstd_level
            && !values_raw.is_empty()
        {
            let before = page_buf.len();
            zstd_compress_into(lvl, &values_raw, &mut page_buf)?;
            let comp_val_len = page_buf.len() - before;
            if comp_val_len >= values_raw.len() {
                page_buf.truncate(before);
                page_buf.extend_from_slice(&values_raw);
                false
            } else {
                true
            }
        } else {
            page_buf.extend_from_slice(&values_raw);
            false
        };

        let data_page = Page::DataPageV2 {
            buf: Bytes::from(page_buf),
            num_values: num_rows as u32,
            encoding,
            num_nulls: num_nulls as u32,
            num_rows: num_rows as u32,
            def_levels_byte_len: def_len as u32,
            rep_levels_byte_len: 0,
            is_compressed,
            statistics: None,
        };
        let spec = pw
            .write_page(CompressedPage::new(data_page, uncomp_size))
            .map_err(err)?;
        let data_page_offset = spec.offset as i64;
        total_compressed_size += spec.compressed_size;
        total_uncompressed_size += spec.uncompressed_size;
        encodings.push(encoding);
        encoding_stats.push(PageEncodingStats {
            page_type: PageType::DATA_PAGE_V2,
            encoding,
            count: 1,
        });
        pw.close().map_err(err)?;

        let bytes_written = tracked.bytes_written() as u64;
        let mut builder = ColumnChunkMetaData::builder(descr)
            .set_compression(compression.codec)
            .set_encodings_mask(EncodingMask::new_from_encodings(encodings.iter()))
            .set_page_encoding_stats(encoding_stats)
            .set_total_compressed_size(total_compressed_size as i64)
            .set_total_uncompressed_size(total_uncompressed_size as i64)
            .set_num_values(num_rows as i64)
            .set_data_page_offset(data_page_offset)
            .set_dictionary_page_offset(dict_page_offset);
        if let Some(stats) = statistics {
            builder = builder
                .set_statistics(stats)
                .set_unencoded_byte_array_data_bytes(unencoded_byte_array_bytes);
        }
        let metadata = builder.build().map_err(err)?;
        let raw_bytes = tracked.into_inner().map_err(err)?;
        Ok(EncodedColumnChunk {
            data: Bytes::from(raw_bytes),
            close: ColumnCloseResult {
                bytes_written,
                rows_written: num_rows as u64,
                metadata,
                bloom_filter: None,
                column_index: None,
                offset_index: None,
            },
        })
    }
}

/// Fast O(1) all-null optional column chunk (e.g. `etag_other` / `version_id`).
fn encode_all_null_column(
    descr: ColumnDescPtr,
    num_rows: usize,
) -> Result<EncodedColumnChunk, String> {
    let def_levels = encode_constant_def_levels(num_rows, 0);
    finalize_column_chunk(
        descr,
        CompressionConfig {
            codec: Compression::UNCOMPRESSED,
            zstd_level: None,
        },
        None,
        def_levels,
        Vec::new(),
        Encoding::PLAIN,
        num_rows,
        num_rows,
        None,
        None,
    )
}

// ── Specialized Column Encoders ────────────────────────────

/// Encode `key` (`BYTE_ARRAY`, `REQUIRED`, `DELTA_BYTE_ARRAY`) across key arenas.
fn encode_keys_column<'a, I>(
    descr: ColumnDescPtr,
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
        // Track chunk min/max across arena endpoints (and check every key only if unsorted).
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
            // Also guard min/max if an input page ever wasn't strictly monotonic.
            if cur < prev {
                if min_key.is_none_or(|m| cur < m) {
                    min_key = Some(cur);
                }
                if max_key.is_none_or(|m| cur > m) {
                    max_key = Some(cur);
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

    let mut values_raw = prefix_enc.finish();
    let sfx_lens = suffix_enc.finish();
    values_raw.reserve(sfx_lens.len() + suffixes.len());
    values_raw.extend_from_slice(&sfx_lens);
    values_raw.extend_from_slice(&suffixes);

    let stats = Statistics::ByteArray(
        ValueStatistics::new(
            min_key.map(|k| ByteArray::from(k.to_vec())),
            max_key.map(|k| ByteArray::from(k.to_vec())),
            None,
            Some(0),
            false,
        )
        .with_backwards_compatible_min_max(false),
    );

    finalize_column_chunk(
        descr,
        compression,
        None,
        Vec::new(),
        values_raw,
        Encoding::DELTA_BYTE_ARRAY,
        total_rows,
        0,
        Some(stats),
        Some(total_key_bytes as i64),
    )
}

/// Encode `size` (`INT64`, `UInt64`, `REQUIRED`, `DELTA_BINARY_PACKED`).
fn encode_u64_required_column<'a, I>(
    descr: ColumnDescPtr,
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
    let stats = (total_rows > 0).then(|| {
        Statistics::Int64(
            ValueStatistics::new(Some(min_v as i64), Some(max_v as i64), None, Some(0), false)
                .with_backwards_compatible_min_max(false),
        )
    });
    finalize_column_chunk(
        descr,
        compression,
        None,
        Vec::new(),
        enc.finish(),
        Encoding::DELTA_BINARY_PACKED,
        total_rows,
        0,
        stats,
        None,
    )
}

/// Encode optional `last_modified` (`INT64`, `Timestamp(MILLIS, UTC)`, `DELTA_BINARY_PACKED`)
/// for `List` / `ListVersions` pages (0 means NULL).
fn encode_list_last_modified(
    descr: ColumnDescPtr,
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
    let stats = Statistics::Int64(
        ValueStatistics::new(
            (non_null > 0).then_some(min_v),
            (non_null > 0).then_some(max_v),
            None,
            Some(num_nulls as u64),
            false,
        )
        .with_backwards_compatible_min_max(true),
    );
    finalize_column_chunk(
        descr,
        compression,
        None,
        def_levels,
        enc_bytes,
        Encoding::DELTA_BINARY_PACKED,
        total_rows,
        num_nulls,
        Some(stats),
        None,
    )
}

/// Adaptive `FIXED_LEN_BYTE_ARRAY(16)` encoder for `etag_md5`:
/// - Samples up to 64 non-null MD5s: if `<= 16` distinct values (repeated/mock ETags),
///   tries `RLE_DICTIONARY` (capped at 256 entries) + ZSTD for tiny output & <50µs encode.
/// - Otherwise (high-entropy real MD5 hashes), writes raw **UNCOMPRESSED** `PLAIN`
///   `DataPageV2` in one memcpy with zero ZSTD CPU waste!
fn encode_adaptive_md5_slices<'a>(
    descr: ColumnDescPtr,
    compression: CompressionConfig,
    def_levels: Vec<u8>,
    non_null_md5s: impl Fn() -> Vec<&'a [u8]>,
    flat_all_present: Option<&[&[u8]]>,
    total_rows: usize,
    num_nulls: usize,
) -> Result<EncodedColumnChunk, String> {
    let non_null = total_rows - num_nulls;
    if non_null == 0 {
        return finalize_column_chunk(
            descr,
            CompressionConfig {
                codec: Compression::UNCOMPRESSED,
                zstd_level: None,
            },
            None,
            def_levels,
            Vec::new(),
            Encoding::PLAIN,
            total_rows,
            num_nulls,
            None,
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
                    descr,
                    compression,
                    Some((dict_bytes, dict_n)),
                    def_levels,
                    idx_bytes,
                    Encoding::RLE_DICTIONARY,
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
            descr,
            eff_comp,
            None,
            def_levels,
            raw,
            Encoding::PLAIN,
            total_rows,
            num_nulls,
            None,
            None,
        );
    }

    // Sparse/nullable path: materialize non-null slices once.
    let items = non_null_md5s();
    let stride = (items.len() / 64).max(1);
    let mut sample = [0u128; 17];
    let mut uniq = 0usize;
    let mut i = 0;
    while i < items.len() {
        let v = u128::from_ne_bytes(items[i].try_into().unwrap());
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
            descr,
            compression,
            Some((dict_bytes, dict_n)),
            def_levels,
            idx_bytes,
            Encoding::RLE_DICTIONARY,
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
        descr,
        eff_comp,
        None,
        def_levels,
        raw,
        Encoding::PLAIN,
        total_rows,
        num_nulls,
        None,
        None,
    )
}

/// Probe the first 4 KiB of raw 16-byte MD5 values to decide whether Zstd saves
/// meaningful space (>= 15% reduction). True cryptographic random MD5s fail
/// this ~8 us probe and skip Zstd completely (zero wasted CPU), while structured
/// or partially repeated MD5 columns keep full Zstd compression.
fn effective_md5_compression(raw: &[u8], requested: CompressionConfig) -> CompressionConfig {
    let Some(level) = requested.zstd_level else {
        return requested;
    };
    if raw.len() < 4096 {
        return requested;
    }
    let sample = &raw[..4096];
    let compressible =
        zstd::bulk::compress(sample, level).is_ok_and(|c| c.len() * 100 < sample.len() * 85);
    if compressible {
        requested
    } else {
        CompressionConfig {
            codec: Compression::UNCOMPRESSED,
            zstd_level: None,
        }
    }
}

fn try_encode_md5_dict_chunks(chunks: &[&[u8]], total: usize) -> Option<(Vec<u8>, u32, Vec<u8>)> {
    let mut dict: Vec<u128> = Vec::with_capacity(16);
    let mut dict_bytes: Vec<u8> = Vec::with_capacity(256);
    let mut indices: Vec<u8> = Vec::with_capacity(total);
    let mut last_val = 0u128;
    let mut last_idx = 0u8;
    let mut has_last = false;

    for ch in chunks {
        for item in ch.as_chunks::<16>().0 {
            let v = u128::from_ne_bytes(*item);
            let idx = if has_last && v == last_val {
                last_idx
            } else if let Some(pos) = dict.iter().position(|&d| d == v) {
                last_val = v;
                last_idx = pos as u8;
                has_last = true;
                pos as u8
            } else {
                if dict.len() >= 256 {
                    return None;
                }
                let pos = dict.len() as u8;
                dict.push(v);
                dict_bytes.extend_from_slice(item);
                last_val = v;
                last_idx = pos;
                has_last = true;
                pos
            };
            indices.push(idx);
        }
    }
    let bw = bit_width_u64((dict.len().saturating_sub(1)) as u64).max(1);
    let mut rle = RleU8Encoder::new(bw, 64);
    if dict.len() == 1 {
        rle.put_run(0, total);
    } else {
        for &idx in &indices {
            rle.put(idx);
        }
    }
    let body = rle.finish();
    let mut val_buf = Vec::with_capacity(1 + body.len());
    val_buf.push(bw);
    val_buf.extend_from_slice(&body);
    Some((dict_bytes, dict.len() as u32, val_buf))
}

fn try_encode_md5_dict_items(items: &[&[u8]]) -> Option<(Vec<u8>, u32, Vec<u8>)> {
    let mut dict: Vec<u128> = Vec::with_capacity(16);
    let mut dict_bytes: Vec<u8> = Vec::with_capacity(256);
    let mut indices: Vec<u8> = Vec::with_capacity(items.len());
    let mut last_val = 0u128;
    let mut last_idx = 0u8;
    let mut has_last = false;

    for &item in items {
        let v = u128::from_ne_bytes(item.try_into().unwrap());
        let idx = if has_last && v == last_val {
            last_idx
        } else if let Some(pos) = dict.iter().position(|&d| d == v) {
            last_val = v;
            last_idx = pos as u8;
            has_last = true;
            pos as u8
        } else {
            if dict.len() >= 256 {
                return None;
            }
            let pos = dict.len() as u8;
            dict.push(v);
            dict_bytes.extend_from_slice(item);
            last_val = v;
            last_idx = pos;
            has_last = true;
            pos
        };
        indices.push(idx);
    }
    let bw = bit_width_u64((dict.len().saturating_sub(1)) as u64).max(1);
    let mut rle = RleU8Encoder::new(bw, 64);
    if dict.len() == 1 {
        rle.put_run(0, items.len());
    } else {
        for &idx in &indices {
            rle.put(idx);
        }
    }
    let body = rle.finish();
    let mut val_buf = Vec::with_capacity(1 + body.len());
    val_buf.push(bw);
    val_buf.extend_from_slice(&body);
    Some((dict_bytes, dict.len() as u32, val_buf))
}

#[inline]
fn md5_is_zero(bytes: &[u8]) -> bool {
    u128::from_ne_bytes(bytes.try_into().expect("16-byte md5")) == 0
}

fn encode_list_etag_md5(
    descr: ColumnDescPtr,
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
            descr,
            compression,
            encode_constant_def_levels(total_rows, 1),
            Vec::new,
            Some(&chunks),
            total_rows,
            0,
        );
    }

    let mut def = RleU8Encoder::new(1, 32);
    let mut num_nulls = 0usize;
    let mut present_slices: Vec<&[u8]> = Vec::with_capacity(total_rows);
    for p in pages {
        let n = p.row_flags.len();
        for i in 0..n {
            let is_folder = p.row_flags[i] & ROW_FLAG_COMMON_PREFIX != 0;
            let slice = &p.etag_md5[i * 16..(i + 1) * 16];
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
        let chunks: Vec<&[u8]> = pages.iter().map(|p| p.etag_md5.as_slice()).collect();
        return encode_adaptive_md5_slices(
            descr,
            compression,
            def_levels,
            Vec::new,
            Some(&chunks),
            total_rows,
            0,
        );
    }
    encode_adaptive_md5_slices(
        descr,
        compression,
        def_levels,
        || present_slices.clone(),
        None,
        total_rows,
        num_nulls,
    )
}

/// Encode `etag_parts` (`INT32`, `UInt16`, `REQUIRED`, `DELTA_BINARY_PACKED`) with
/// O(n/128) all-zero fast path.
fn encode_u16_required_column<'a, I>(
    descr: ColumnDescPtr,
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
        descr,
        compression,
        None,
        Vec::new(),
        values_raw,
        Encoding::DELTA_BINARY_PACKED,
        total_rows,
        0,
        None,
        None,
    )
}

/// Encode a sparse nullable UTF-8 column (`etag_other`, `version_id`) directly from
/// `Option<&SparseStringArena>` per page/batch (O(1) when all null).
fn encode_sparse_string_column<'a, I>(
    descr: ColumnDescPtr,
    compression: CompressionConfig,
    arenas: I,
    total_rows: usize,
) -> Result<EncodedColumnChunk, String>
where
    I: IntoIterator<Item = (usize, Option<&'a SparseStringArena>)> + Clone,
{
    let any_present = arenas
        .clone()
        .into_iter()
        .any(|(_, a)| a.is_some_and(|x| !x.is_empty()));
    if !any_present {
        return encode_all_null_column(descr, total_rows);
    }

    let mut def = RleU8Encoder::new(1, 64);
    let mut values = Vec::new();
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
        descr,
        compression,
        None,
        def.finish(),
        values,
        Encoding::PLAIN,
        total_rows,
        num_nulls,
        None,
        None,
    )
}

/// Encode `storage_class` (`BYTE_ARRAY`, `OPTIONAL`, `RLE_DICTIONARY`) directly
/// from `u8` codes with an O(1) all-STANDARD fast path.
fn encode_storage_class_column(
    descr: ColumnDescPtr,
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

        let stats = (total_rows > 0).then(|| {
            Statistics::ByteArray(
                ValueStatistics::new(
                    Some(ByteArray::from(std_bytes.to_vec())),
                    Some(ByteArray::from(std_bytes.to_vec())),
                    Some(1),
                    Some(0),
                    false,
                )
                .with_backwards_compatible_min_max(false),
            )
        });
        return finalize_column_chunk(
            descr,
            compression,
            Some((dict_bytes, 1)),
            encode_constant_def_levels(total_rows, 1),
            val_buf,
            Encoding::RLE_DICTIONARY,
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
            extra.get((code as usize) - known_len - 1).map(Arc::as_ref)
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
        return encode_all_null_column(descr, total_rows);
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

    let stats = Statistics::ByteArray(
        ValueStatistics::new(
            min_name.map(|b| ByteArray::from(b.to_vec())),
            max_name.map(|b| ByteArray::from(b.to_vec())),
            Some(dict_names.len() as u64),
            Some(num_nulls as u64),
            false,
        )
        .with_backwards_compatible_min_max(false),
    );
    finalize_column_chunk(
        descr,
        compression,
        Some((dict_bytes, dict_names.len() as u32)),
        def_levels,
        val_buf,
        Encoding::RLE_DICTIONARY,
        total_rows,
        num_nulls,
        Some(stats),
        Some(unencoded_bytes as i64),
    )
}

/// Encode `is_latest` or `is_delete_marker` (`BOOLEAN`, `REQUIRED`, `Encoding::RLE`).
fn encode_flag_bool_column(
    descr: ColumnDescPtr,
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

    let stats = (total_rows > 0).then(|| {
        Statistics::Boolean(
            ValueStatistics::new(Some(!saw_false), Some(saw_true), None, Some(0), false)
                .with_backwards_compatible_min_max(false),
        )
    });
    finalize_column_chunk(
        descr,
        compression,
        None,
        Vec::new(),
        values_raw,
        Encoding::RLE,
        total_rows,
        0,
        stats,
        None,
    )
}

/// Encode `status` (`BYTE_ARRAY`, `REQUIRED`, `RLE_DICTIONARY`) directly from `&[u8]`.
fn encode_diff_status_column(
    descr: ColumnDescPtr,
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
    let mut distinct = 0u64;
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
    let stats = Statistics::ByteArray(
        ValueStatistics::new(
            min_b.map(|b| ByteArray::from(b.to_vec())),
            max_b.map(|b| ByteArray::from(b.to_vec())),
            (distinct > 0).then_some(distinct),
            Some(0),
            false,
        )
        .with_backwards_compatible_min_max(false),
    );
    finalize_column_chunk(
        descr,
        compression,
        Some((dict_bytes, 3)),
        Vec::new(),
        val_buf,
        Encoding::RLE_DICTIONARY,
        total_rows,
        0,
        Some(stats),
        Some(unencoded_bytes as i64),
    )
}

// ── Diff Optional Side Column Encoders ─────────────────────

fn encode_diff_side_u64(
    descr: ColumnDescPtr,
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
        let stats = Statistics::Int64(
            ValueStatistics::new(
                (total_rows > 0).then_some(min_v as i64),
                (total_rows > 0).then_some(max_v as i64),
                None,
                Some(0),
                false,
            )
            .with_backwards_compatible_min_max(false),
        );
        return finalize_column_chunk(
            descr,
            compression,
            None,
            encode_constant_def_levels(total_rows, 1),
            enc.finish(),
            Encoding::DELTA_BINARY_PACKED,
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
    let stats = Statistics::Int64(
        ValueStatistics::new(
            (non_null > 0).then_some(min_v as i64),
            (non_null > 0).then_some(max_v as i64),
            None,
            Some(num_nulls as u64),
            false,
        )
        .with_backwards_compatible_min_max(false),
    );
    finalize_column_chunk(
        descr,
        compression,
        None,
        def.finish(),
        enc.finish(),
        Encoding::DELTA_BINARY_PACKED,
        total_rows,
        num_nulls,
        Some(stats),
        None,
    )
}

fn encode_diff_side_lm(
    descr: ColumnDescPtr,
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
        let stats = Statistics::Int64(
            ValueStatistics::new(
                (total_rows > 0).then_some(min_v),
                (total_rows > 0).then_some(max_v),
                None,
                Some(0),
                false,
            )
            .with_backwards_compatible_min_max(true),
        );
        return finalize_column_chunk(
            descr,
            compression,
            None,
            encode_constant_def_levels(total_rows, 1),
            enc.finish(),
            Encoding::DELTA_BINARY_PACKED,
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
    let stats = Statistics::Int64(
        ValueStatistics::new(
            (non_null > 0).then_some(min_v),
            (non_null > 0).then_some(max_v),
            None,
            Some(num_nulls as u64),
            false,
        )
        .with_backwards_compatible_min_max(true),
    );
    finalize_column_chunk(
        descr,
        compression,
        None,
        def.finish(),
        enc.finish(),
        Encoding::DELTA_BINARY_PACKED,
        total_rows,
        num_nulls,
        Some(stats),
        None,
    )
}

fn encode_diff_side_md5(
    descr: ColumnDescPtr,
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
            descr,
            compression,
            encode_constant_def_levels(total_rows, 1),
            Vec::new,
            Some(&chunks),
            total_rows,
            0,
        );
    }

    let mut def = RleU8Encoder::new(1, 64);
    let mut num_nulls = 0usize;
    let mut present_slices: Vec<&[u8]> = Vec::with_capacity(total_rows);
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
        for i in 0..b.len() {
            let slice = &md5s[i * 16..(i + 1) * 16];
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
            descr,
            compression,
            def_levels,
            Vec::new,
            Some(&chunks),
            total_rows,
            0,
        );
    }
    encode_adaptive_md5_slices(
        descr,
        compression,
        def_levels,
        || present_slices.clone(),
        None,
        total_rows,
        num_nulls,
    )
}

fn encode_diff_side_parts(
    descr: ColumnDescPtr,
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
            descr,
            compression,
            None,
            encode_constant_def_levels(total_rows, 1),
            values_raw,
            Encoding::DELTA_BINARY_PACKED,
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
        descr,
        compression,
        None,
        def.finish(),
        values_raw,
        Encoding::DELTA_BINARY_PACKED,
        total_rows,
        num_nulls,
        None,
        None,
    )
}

// ── Row-Group Encoders ─────────────────────────────────────

pub(crate) fn encode_list_row_group(
    mut pages: Vec<ObjectPage>,
    layout: Layout,
    schema_descr: &SchemaDescPtr,
    compression: CompressionConfig,
) -> Result<EncodedRowGroup, String> {
    if pages.len() > 1 && !pages.is_sorted_by(|a, b| a.first_key() <= b.first_key()) {
        pages.sort_by(|a, b| a.first_key().cmp(&b.first_key()));
    }
    let total_rows: usize = pages.iter().map(ObjectPage::len).sum();
    let total_key_bytes: usize = pages.iter().map(|p| p.key_data.len()).sum();
    let cols = schema_descr.columns();
    let mut chunks = Vec::with_capacity(cols.len());

    // 0. key — encode & immediately free the largest arena (`key_data` + `key_offsets`).
    chunks.push(encode_keys_column(
        Arc::clone(&cols[0]),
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
    chunks.push(encode_u64_required_column(
        Arc::clone(&cols[1]),
        compression,
        pages.iter().map(|p| p.sizes.as_slice()),
        total_rows,
    )?);
    for p in &mut pages {
        p.sizes = Vec::new();
    }

    // 2. last_modified
    chunks.push(encode_list_last_modified(
        Arc::clone(&cols[2]),
        compression,
        &pages,
        total_rows,
    )?);
    for p in &mut pages {
        p.last_modified = Vec::new();
    }

    // 3. etag_md5 (adaptive dictionary vs uncompressed raw PLAIN)
    chunks.push(encode_list_etag_md5(
        Arc::clone(&cols[3]),
        compression,
        &pages,
        total_rows,
    )?);
    for p in &mut pages {
        p.etag_md5 = Vec::new();
        p.zero_md5_rows = None;
    }

    // 4. etag_parts
    chunks.push(encode_u16_required_column(
        Arc::clone(&cols[4]),
        compression,
        pages.iter().map(|p| p.etag_parts.as_slice()),
        total_rows,
    )?);
    for p in &mut pages {
        p.etag_parts = Vec::new();
    }

    // 5. etag_other (O(1) when all null)
    chunks.push(encode_sparse_string_column(
        Arc::clone(&cols[5]),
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
    chunks.push(encode_storage_class_column(
        Arc::clone(&cols[6]),
        compression,
        &pages,
        total_rows,
    )?);
    for p in &mut pages {
        p.storage_class = Vec::new();
    }

    if layout == Layout::ListVersions {
        // 7. version_id
        chunks.push(encode_sparse_string_column(
            Arc::clone(&cols[7]),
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
        chunks.push(encode_flag_bool_column(
            Arc::clone(&cols[8]),
            compression,
            &pages,
            ROW_FLAG_LATEST,
            total_rows,
        )?);
        // 9. is_delete_marker
        chunks.push(encode_flag_bool_column(
            Arc::clone(&cols[9]),
            compression,
            &pages,
            ROW_FLAG_DELETE_MARKER,
            total_rows,
        )?);
    }

    Ok(chunks)
}

pub(crate) fn encode_diff_row_group(
    mut batches: Vec<DiffColumnBatch>,
    schema_descr: &SchemaDescPtr,
    compression: CompressionConfig,
) -> Result<EncodedRowGroup, String> {
    let total_rows: usize = batches.iter().map(DiffColumnBatch::len).sum();
    let total_key_bytes: usize = batches.iter().map(|b| b.key_data.len()).sum();
    for b in &mut batches {
        b.left_checksum_mask = Vec::new();
        b.right_checksum_mask = Vec::new();
    }
    let cols = schema_descr.columns();
    let mut chunks = Vec::with_capacity(cols.len());

    // 0. key — drop largest buffer first.
    chunks.push(encode_keys_column(
        Arc::clone(&cols[0]),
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
    chunks.push(encode_diff_status_column(
        Arc::clone(&cols[1]),
        compression,
        &batches,
        total_rows,
    )?);

    // 2. left_size
    chunks.push(encode_diff_side_u64(
        Arc::clone(&cols[2]),
        compression,
        &batches,
        true,
        total_rows,
    )?);
    for b in &mut batches {
        b.left_size = Vec::new();
    }

    // 3. left_last_modified
    chunks.push(encode_diff_side_lm(
        Arc::clone(&cols[3]),
        compression,
        &batches,
        true,
        total_rows,
    )?);
    for b in &mut batches {
        b.left_last_modified = Vec::new();
    }

    // 4. left_etag_md5
    chunks.push(encode_diff_side_md5(
        Arc::clone(&cols[4]),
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
    chunks.push(encode_diff_side_parts(
        Arc::clone(&cols[5]),
        compression,
        &batches,
        true,
        total_rows,
    )?);
    for b in &mut batches {
        b.left_etag_parts = Vec::new();
    }

    // 6. left_etag_other
    chunks.push(encode_sparse_string_column(
        Arc::clone(&cols[6]),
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
    chunks.push(encode_diff_side_u64(
        Arc::clone(&cols[7]),
        compression,
        &batches,
        false,
        total_rows,
    )?);
    for b in &mut batches {
        b.right_size = Vec::new();
    }

    // 8. right_last_modified
    chunks.push(encode_diff_side_lm(
        Arc::clone(&cols[8]),
        compression,
        &batches,
        false,
        total_rows,
    )?);
    for b in &mut batches {
        b.right_last_modified = Vec::new();
    }

    // 9. right_etag_md5
    chunks.push(encode_diff_side_md5(
        Arc::clone(&cols[9]),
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
    chunks.push(encode_diff_side_parts(
        Arc::clone(&cols[10]),
        compression,
        &batches,
        false,
        total_rows,
    )?);
    for b in &mut batches {
        b.right_etag_parts = Vec::new();
    }

    // 11. right_etag_other
    chunks.push(encode_sparse_string_column(
        Arc::clone(&cols[11]),
        compression,
        batches
            .iter()
            .map(|b| (b.status.len(), b.right_etag_other.as_ref())),
        total_rows,
    )?);

    Ok(chunks)
}
