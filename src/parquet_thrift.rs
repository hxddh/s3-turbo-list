//! Minimal, zero-dependency Parquet Thrift Compact Protocol (`TCompactProtocol`)
//! writer and footer row-count reader for native Parquet v2 output.

use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

use crate::utils::{DIFF_SCHEMA, LIST_SCHEMA, LIST_VERSIONS_SCHEMA, Layout, SCHEMA_METADATA_KEY};

pub(crate) const PARQUET_MAGIC: &[u8; 4] = b"PAR1";

// ── Parquet Thrift Enum Discriminants (Apache Parquet format spec) ──

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub(crate) enum PhysicalType {
    Boolean = 0,
    Int32 = 1,
    Int64 = 2,
    ByteArray = 6,
    FixedLenByteArray = 7,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub(crate) enum Repetition {
    Required = 0,
    Optional = 1,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub(crate) enum Encoding {
    Plain = 0,
    Rle = 3,
    DeltaBinaryPacked = 5,
    DeltaByteArray = 7,
    RleDictionary = 8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub(crate) enum CompressionCodec {
    Uncompressed = 0,
    Zstd = 6,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub(crate) enum PageType {
    DictionaryPage = 2,
    DataPageV2 = 3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LogicalColType {
    None,
    String,
    Uint64,
    Uint16,
    TimestampMillisUtc,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ColumnSpec {
    pub(crate) name: &'static str,
    pub(crate) physical: PhysicalType,
    pub(crate) repetition: Repetition,
    pub(crate) logical: LogicalColType,
    pub(crate) type_length: Option<i32>,
}

impl ColumnSpec {
    const fn new(
        name: &'static str,
        physical: PhysicalType,
        repetition: Repetition,
        logical: LogicalColType,
        type_length: Option<i32>,
    ) -> Self {
        Self {
            name,
            physical,
            repetition,
            logical,
            type_length,
        }
    }
}

pub(crate) static LIST_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new(
        "key",
        PhysicalType::ByteArray,
        Repetition::Required,
        LogicalColType::String,
        None,
    ),
    ColumnSpec::new(
        "size",
        PhysicalType::Int64,
        Repetition::Required,
        LogicalColType::Uint64,
        None,
    ),
    ColumnSpec::new(
        "last_modified",
        PhysicalType::Int64,
        Repetition::Optional,
        LogicalColType::TimestampMillisUtc,
        None,
    ),
    ColumnSpec::new(
        "etag_md5",
        PhysicalType::FixedLenByteArray,
        Repetition::Optional,
        LogicalColType::None,
        Some(16),
    ),
    ColumnSpec::new(
        "etag_parts",
        PhysicalType::Int32,
        Repetition::Required,
        LogicalColType::Uint16,
        None,
    ),
    ColumnSpec::new(
        "etag_other",
        PhysicalType::ByteArray,
        Repetition::Optional,
        LogicalColType::String,
        None,
    ),
    ColumnSpec::new(
        "storage_class",
        PhysicalType::ByteArray,
        Repetition::Optional,
        LogicalColType::String,
        None,
    ),
];

pub(crate) static LIST_VERSIONS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new(
        "key",
        PhysicalType::ByteArray,
        Repetition::Required,
        LogicalColType::String,
        None,
    ),
    ColumnSpec::new(
        "size",
        PhysicalType::Int64,
        Repetition::Required,
        LogicalColType::Uint64,
        None,
    ),
    ColumnSpec::new(
        "last_modified",
        PhysicalType::Int64,
        Repetition::Optional,
        LogicalColType::TimestampMillisUtc,
        None,
    ),
    ColumnSpec::new(
        "etag_md5",
        PhysicalType::FixedLenByteArray,
        Repetition::Optional,
        LogicalColType::None,
        Some(16),
    ),
    ColumnSpec::new(
        "etag_parts",
        PhysicalType::Int32,
        Repetition::Required,
        LogicalColType::Uint16,
        None,
    ),
    ColumnSpec::new(
        "etag_other",
        PhysicalType::ByteArray,
        Repetition::Optional,
        LogicalColType::String,
        None,
    ),
    ColumnSpec::new(
        "storage_class",
        PhysicalType::ByteArray,
        Repetition::Optional,
        LogicalColType::String,
        None,
    ),
    ColumnSpec::new(
        "version_id",
        PhysicalType::ByteArray,
        Repetition::Optional,
        LogicalColType::String,
        None,
    ),
    ColumnSpec::new(
        "is_latest",
        PhysicalType::Boolean,
        Repetition::Required,
        LogicalColType::None,
        None,
    ),
    ColumnSpec::new(
        "is_delete_marker",
        PhysicalType::Boolean,
        Repetition::Required,
        LogicalColType::None,
        None,
    ),
];

pub(crate) static DIFF_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new(
        "key",
        PhysicalType::ByteArray,
        Repetition::Required,
        LogicalColType::String,
        None,
    ),
    ColumnSpec::new(
        "status",
        PhysicalType::ByteArray,
        Repetition::Required,
        LogicalColType::String,
        None,
    ),
    ColumnSpec::new(
        "left_size",
        PhysicalType::Int64,
        Repetition::Optional,
        LogicalColType::Uint64,
        None,
    ),
    ColumnSpec::new(
        "left_last_modified",
        PhysicalType::Int64,
        Repetition::Optional,
        LogicalColType::TimestampMillisUtc,
        None,
    ),
    ColumnSpec::new(
        "left_etag_md5",
        PhysicalType::FixedLenByteArray,
        Repetition::Optional,
        LogicalColType::None,
        Some(16),
    ),
    ColumnSpec::new(
        "left_etag_parts",
        PhysicalType::Int32,
        Repetition::Optional,
        LogicalColType::Uint16,
        None,
    ),
    ColumnSpec::new(
        "left_etag_other",
        PhysicalType::ByteArray,
        Repetition::Optional,
        LogicalColType::String,
        None,
    ),
    ColumnSpec::new(
        "right_size",
        PhysicalType::Int64,
        Repetition::Optional,
        LogicalColType::Uint64,
        None,
    ),
    ColumnSpec::new(
        "right_last_modified",
        PhysicalType::Int64,
        Repetition::Optional,
        LogicalColType::TimestampMillisUtc,
        None,
    ),
    ColumnSpec::new(
        "right_etag_md5",
        PhysicalType::FixedLenByteArray,
        Repetition::Optional,
        LogicalColType::None,
        Some(16),
    ),
    ColumnSpec::new(
        "right_etag_parts",
        PhysicalType::Int32,
        Repetition::Optional,
        LogicalColType::Uint16,
        None,
    ),
    ColumnSpec::new(
        "right_etag_other",
        PhysicalType::ByteArray,
        Repetition::Optional,
        LogicalColType::String,
        None,
    ),
];

#[inline]
pub(crate) fn columns_for(layout: Layout) -> &'static [ColumnSpec] {
    match layout {
        Layout::List => LIST_COLUMNS,
        Layout::ListVersions => LIST_VERSIONS_COLUMNS,
        Layout::Diff => DIFF_COLUMNS,
    }
}

// ── Metadata Records ───────────────────────────────────────

#[derive(Debug, Clone)]
pub(crate) struct ColumnStats {
    pub(crate) min_value: Option<Vec<u8>>,
    pub(crate) max_value: Option<Vec<u8>>,
    pub(crate) null_count: i64,
    pub(crate) distinct_count: Option<i64>,
}

impl ColumnStats {
    pub(crate) fn bytes(
        min: Option<&[u8]>,
        max: Option<&[u8]>,
        distinct_count: Option<i64>,
        null_count: i64,
    ) -> Self {
        Self {
            min_value: min.map(|b| b.to_vec()),
            max_value: max.map(|b| b.to_vec()),
            null_count,
            distinct_count,
        }
    }

    pub(crate) fn i64(min: Option<i64>, max: Option<i64>, null_count: i64) -> Self {
        Self {
            min_value: min.map(|v| v.to_le_bytes().to_vec()),
            max_value: max.map(|v| v.to_le_bytes().to_vec()),
            null_count,
            distinct_count: None,
        }
    }

    pub(crate) fn bool(min: bool, max: bool, null_count: i64) -> Self {
        Self {
            min_value: Some(vec![u8::from(min)]),
            max_value: Some(vec![u8::from(max)]),
            null_count,
            distinct_count: None,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct PageEncodingStat {
    pub(crate) page_type: PageType,
    pub(crate) encoding: Encoding,
    pub(crate) count: i32,
}

#[derive(Debug, Clone)]
pub(crate) struct ColumnChunkMeta {
    pub(crate) col: &'static ColumnSpec,
    pub(crate) codec: CompressionCodec,
    pub(crate) encodings: Vec<Encoding>,
    pub(crate) encoding_stats: Vec<PageEncodingStat>,
    pub(crate) num_values: i64,
    pub(crate) total_uncompressed_size: i64,
    pub(crate) total_compressed_size: i64,
    /// Relative offset within this column chunk's bytes (0 if no dictionary page).
    pub(crate) rel_data_page_offset: i64,
    /// Relative offset of dictionary page within this column chunk's bytes (`Some(0)` if present).
    pub(crate) rel_dict_page_offset: Option<i64>,
    pub(crate) statistics: Option<ColumnStats>,
    pub(crate) unencoded_byte_array_data_bytes: Option<i64>,
}

#[derive(Debug, Clone)]
pub(crate) struct WrittenColumnChunk {
    pub(crate) file_offset: i64,
    pub(crate) data_page_offset: i64,
    pub(crate) dict_page_offset: Option<i64>,
    pub(crate) meta: ColumnChunkMeta,
}

#[derive(Debug, Clone)]
pub(crate) struct WrittenRowGroup {
    pub(crate) columns: Vec<WrittenColumnChunk>,
    pub(crate) total_byte_size: i64,
    pub(crate) total_compressed_size: i64,
    pub(crate) num_rows: i64,
    pub(crate) file_offset: i64,
    pub(crate) ordinal: usize,
}

// ── TCompactProtocol Writer ────────────────────────────────

const CT_STOP: u8 = 0;
const CT_BOOL_TRUE: u8 = 1;
const CT_BOOL_FALSE: u8 = 2;
const CT_BYTE: u8 = 3;
const CT_I16: u8 = 4;
const CT_I32: u8 = 5;
const CT_I64: u8 = 6;
const CT_BINARY: u8 = 8;
const CT_LIST: u8 = 9;
const CT_STRUCT: u8 = 12;

#[inline]
pub(crate) fn put_uleb128(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let mut b = (v & 0x7f) as u8;
        v >>= 7;
        if v != 0 {
            b |= 0x80;
        }
        out.push(b);
        if v == 0 {
            break;
        }
    }
}

#[inline]
pub(crate) fn put_zigzag_i64(out: &mut Vec<u8>, v: i64) {
    let z = ((v << 1) ^ (v >> 63)) as u64;
    put_uleb128(out, z);
}

pub(crate) struct CompactWriter<'a> {
    out: &'a mut Vec<u8>,
}

impl<'a> CompactWriter<'a> {
    #[inline]
    pub(crate) fn new(out: &'a mut Vec<u8>) -> Self {
        Self { out }
    }

    #[inline]
    fn put_varint(&mut self, v: u64) {
        put_uleb128(self.out, v);
    }

    #[inline]
    fn put_zigzag_i32(&mut self, v: i32) {
        let z = ((v << 1) ^ (v >> 31)) as u32;
        put_uleb128(self.out, z as u64);
    }

    #[inline]
    fn put_zigzag_i64(&mut self, v: i64) {
        put_zigzag_i64(self.out, v);
    }

    #[inline]
    fn field_header(&mut self, field_type: u8, field_id: i16, last_field_id: &mut i16) {
        let delta = field_id - *last_field_id;
        if (1..=15).contains(&delta) {
            self.out.push(((delta as u8) << 4) | field_type);
        } else {
            self.out.push(field_type);
            self.put_zigzag_i32(field_id as i32);
        }
        *last_field_id = field_id;
    }

    #[inline]
    fn field_bool(&mut self, field_id: i16, last: &mut i16, val: bool) {
        self.field_header(
            if val { CT_BOOL_TRUE } else { CT_BOOL_FALSE },
            field_id,
            last,
        );
    }

    #[inline]
    fn field_i8(&mut self, field_id: i16, last: &mut i16, val: i8) {
        self.field_header(CT_BYTE, field_id, last);
        self.out.push(val as u8);
    }

    #[inline]
    fn field_i16(&mut self, field_id: i16, last: &mut i16, val: i16) {
        self.field_header(CT_I16, field_id, last);
        self.put_zigzag_i32(val as i32);
    }

    #[inline]
    fn field_i32(&mut self, field_id: i16, last: &mut i16, val: i32) {
        self.field_header(CT_I32, field_id, last);
        self.put_zigzag_i32(val);
    }

    #[inline]
    fn field_i64(&mut self, field_id: i16, last: &mut i16, val: i64) {
        self.field_header(CT_I64, field_id, last);
        self.put_zigzag_i64(val);
    }

    #[inline]
    fn field_bytes(&mut self, field_id: i16, last: &mut i16, bytes: &[u8]) {
        self.field_header(CT_BINARY, field_id, last);
        self.put_varint(bytes.len() as u64);
        self.out.extend_from_slice(bytes);
    }

    #[inline]
    fn field_str(&mut self, field_id: i16, last: &mut i16, s: &str) {
        self.field_bytes(field_id, last, s.as_bytes());
    }

    #[inline]
    fn field_list_begin(&mut self, field_id: i16, last: &mut i16, elem_type: u8, len: usize) {
        self.field_header(CT_LIST, field_id, last);
        if len < 15 {
            self.out.push(((len as u8) << 4) | elem_type);
        } else {
            self.out.push(0xF0 | elem_type);
            self.put_varint(len as u64);
        }
    }

    #[inline]
    fn field_struct_begin(&mut self, field_id: i16, last: &mut i16) {
        self.field_header(CT_STRUCT, field_id, last);
    }

    #[inline]
    fn struct_end(&mut self) {
        self.out.push(CT_STOP);
    }
}

// ── PageHeader Writers ─────────────────────────────────────

pub(crate) fn write_dictionary_page_header(
    out: &mut Vec<u8>,
    uncompressed_size: i32,
    compressed_size: i32,
    num_values: i32,
) {
    let mut w = CompactWriter::new(out);
    let mut last = 0i16;
    w.field_i32(1, &mut last, PageType::DictionaryPage as i32);
    w.field_i32(2, &mut last, uncompressed_size);
    w.field_i32(3, &mut last, compressed_size);
    w.field_struct_begin(7, &mut last);
    {
        let mut dlast = 0i16;
        w.field_i32(1, &mut dlast, num_values);
        w.field_i32(2, &mut dlast, Encoding::Plain as i32);
        w.field_bool(3, &mut dlast, false);
        w.struct_end();
    }
    w.struct_end();
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn write_data_page_v2_header(
    out: &mut Vec<u8>,
    uncompressed_size: i32,
    compressed_size: i32,
    num_values: i32,
    num_nulls: i32,
    num_rows: i32,
    encoding: Encoding,
    def_levels_byte_len: i32,
    is_compressed: bool,
) {
    let mut w = CompactWriter::new(out);
    let mut last = 0i16;
    w.field_i32(1, &mut last, PageType::DataPageV2 as i32);
    w.field_i32(2, &mut last, uncompressed_size);
    w.field_i32(3, &mut last, compressed_size);
    w.field_struct_begin(8, &mut last);
    {
        let mut dlast = 0i16;
        w.field_i32(1, &mut dlast, num_values);
        w.field_i32(2, &mut dlast, num_nulls);
        w.field_i32(3, &mut dlast, num_rows);
        w.field_i32(4, &mut dlast, encoding as i32);
        w.field_i32(5, &mut dlast, def_levels_byte_len);
        w.field_i32(6, &mut dlast, 0); // repetition_levels_byte_length
        w.field_bool(7, &mut dlast, is_compressed);
        w.struct_end();
    }
    w.struct_end();
}

// ── FileMetaData Footer Writer ─────────────────────────────

fn write_schema_element(w: &mut CompactWriter<'_>, col: &ColumnSpec) {
    let mut last = 0i16;
    w.field_i32(1, &mut last, col.physical as i32);
    if let Some(len) = col.type_length {
        w.field_i32(2, &mut last, len);
    }
    w.field_i32(3, &mut last, col.repetition as i32);
    w.field_str(4, &mut last, col.name);
    // Emit legacy ConvertedType alongside LogicalType for full reader compatibility.
    match col.logical {
        LogicalColType::None => {}
        LogicalColType::String => w.field_i32(6, &mut last, 0), // UTF8
        LogicalColType::TimestampMillisUtc => w.field_i32(6, &mut last, 9), // TIMESTAMP_MILLIS
        LogicalColType::Uint16 => w.field_i32(6, &mut last, 12), // UINT_16
        LogicalColType::Uint64 => w.field_i32(6, &mut last, 14), // UINT_64
    }
    match col.logical {
        LogicalColType::None => {}
        LogicalColType::String => {
            w.field_struct_begin(10, &mut last);
            let mut ulast = 0i16;
            w.field_struct_begin(1, &mut ulast); // LogicalType::String
            w.struct_end();
            w.struct_end();
        }
        LogicalColType::TimestampMillisUtc => {
            w.field_struct_begin(10, &mut last);
            let mut ulast = 0i16;
            w.field_struct_begin(8, &mut ulast); // LogicalType::Timestamp
            {
                let mut tlast = 0i16;
                w.field_bool(1, &mut tlast, true); // isAdjustedToUTC = true
                w.field_struct_begin(2, &mut tlast); // unit: TimeUnit
                {
                    let mut tulast = 0i16;
                    w.field_struct_begin(1, &mut tulast); // TimeUnit::MILLIS
                    w.struct_end();
                    w.struct_end();
                }
                w.struct_end();
            }
            w.struct_end();
        }
        LogicalColType::Uint16 => {
            w.field_struct_begin(10, &mut last);
            let mut ulast = 0i16;
            w.field_struct_begin(10, &mut ulast); // LogicalType::Integer
            {
                let mut ilast = 0i16;
                w.field_i8(1, &mut ilast, 16);
                w.field_bool(2, &mut ilast, false);
                w.struct_end();
            }
            w.struct_end();
        }
        LogicalColType::Uint64 => {
            w.field_struct_begin(10, &mut last);
            let mut ulast = 0i16;
            w.field_struct_begin(10, &mut ulast); // LogicalType::Integer
            {
                let mut ilast = 0i16;
                w.field_i8(1, &mut ilast, 64);
                w.field_bool(2, &mut ilast, false);
                w.struct_end();
            }
            w.struct_end();
        }
    }
    w.struct_end();
}

fn write_column_chunk(w: &mut CompactWriter<'_>, chunk: &WrittenColumnChunk) {
    let mut last = 0i16;
    w.field_i64(2, &mut last, chunk.file_offset);
    w.field_struct_begin(3, &mut last);
    {
        let m = &chunk.meta;
        let mut mlast = 0i16;
        w.field_i32(1, &mut mlast, m.col.physical as i32);
        w.field_list_begin(2, &mut mlast, CT_I32, m.encodings.len());
        for &enc in &m.encodings {
            w.put_zigzag_i32(enc as i32);
        }
        w.field_list_begin(3, &mut mlast, CT_BINARY, 1);
        w.put_varint(m.col.name.len() as u64);
        w.out.extend_from_slice(m.col.name.as_bytes());
        w.field_i32(4, &mut mlast, m.codec as i32);
        w.field_i64(5, &mut mlast, m.num_values);
        w.field_i64(6, &mut mlast, m.total_uncompressed_size);
        w.field_i64(7, &mut mlast, m.total_compressed_size);
        w.field_i64(9, &mut mlast, chunk.data_page_offset);
        if let Some(dict_off) = chunk.dict_page_offset {
            w.field_i64(11, &mut mlast, dict_off);
        }
        if let Some(stats) = &m.statistics {
            w.field_struct_begin(12, &mut mlast);
            {
                let mut slast = 0i16;
                w.field_i64(3, &mut slast, stats.null_count);
                if let Some(dc) = stats.distinct_count {
                    w.field_i64(4, &mut slast, dc);
                }
                if let Some(max) = &stats.max_value {
                    w.field_bytes(5, &mut slast, max);
                }
                if let Some(min) = &stats.min_value {
                    w.field_bytes(6, &mut slast, min);
                }
                if stats.max_value.is_some() {
                    w.field_bool(7, &mut slast, true);
                }
                if stats.min_value.is_some() {
                    w.field_bool(8, &mut slast, true);
                }
                w.struct_end();
            }
        }
        if !m.encoding_stats.is_empty() {
            w.field_list_begin(13, &mut mlast, CT_STRUCT, m.encoding_stats.len());
            for es in &m.encoding_stats {
                let mut elast = 0i16;
                w.field_i32(1, &mut elast, es.page_type as i32);
                w.field_i32(2, &mut elast, es.encoding as i32);
                w.field_i32(3, &mut elast, es.count);
                w.struct_end();
            }
        }
        if let Some(unenc_bytes) = m.unencoded_byte_array_data_bytes {
            w.field_struct_begin(16, &mut mlast);
            {
                let mut zlast = 0i16;
                w.field_i64(1, &mut zlast, unenc_bytes);
                w.struct_end();
            }
        }
        w.struct_end();
    }
    w.struct_end();
}

fn write_row_group(w: &mut CompactWriter<'_>, rg: &WrittenRowGroup, is_diff: bool) {
    let mut last = 0i16;
    w.field_list_begin(1, &mut last, CT_STRUCT, rg.columns.len());
    for c in &rg.columns {
        write_column_chunk(w, c);
    }
    w.field_i64(2, &mut last, rg.total_byte_size);
    w.field_i64(3, &mut last, rg.num_rows);
    if is_diff {
        w.field_list_begin(4, &mut last, CT_STRUCT, 1);
        let mut slast = 0i16;
        w.field_i32(1, &mut slast, 0); // column_idx = 0 (`key`)
        w.field_bool(2, &mut slast, false); // descending = false
        w.field_bool(3, &mut slast, false); // nulls_first = false
        w.struct_end();
    }
    w.field_i64(5, &mut last, rg.file_offset);
    w.field_i64(6, &mut last, rg.total_compressed_size);
    if let Ok(ord) = i16::try_from(rg.ordinal) {
        w.field_i16(7, &mut last, ord);
    }
    w.struct_end();
}

/// Serialize `FileMetaData` + 4-byte LE footer length + trailing `PAR1` magic.
pub(crate) fn serialize_footer(
    layout: Layout,
    total_rows: i64,
    row_groups: &[WrittenRowGroup],
) -> Vec<u8> {
    let cols = columns_for(layout);
    let mut out = Vec::with_capacity(512 + row_groups.len() * cols.len() * 64);
    {
        let mut w = CompactWriter::new(&mut out);
        let mut last = 0i16;
        // 1: version = 2 (Parquet v2)
        w.field_i32(1, &mut last, 2);
        // 2: schema (root + leaf elements)
        w.field_list_begin(2, &mut last, CT_STRUCT, 1 + cols.len());
        {
            let mut rlast = 0i16;
            w.field_str(4, &mut rlast, "s3tl");
            w.field_i32(5, &mut rlast, cols.len() as i32);
            w.struct_end();
        }
        for col in cols {
            write_schema_element(&mut w, col);
        }
        // 3: num_rows
        w.field_i64(3, &mut last, total_rows);
        // 4: row_groups
        w.field_list_begin(4, &mut last, CT_STRUCT, row_groups.len());
        let is_diff = layout == Layout::Diff;
        for rg in row_groups {
            write_row_group(&mut w, rg, is_diff);
        }
        // 5: key_value_metadata
        w.field_list_begin(5, &mut last, CT_STRUCT, 1);
        {
            let mut klast = 0i16;
            let schema_val = match layout {
                Layout::List => LIST_SCHEMA,
                Layout::ListVersions => LIST_VERSIONS_SCHEMA,
                Layout::Diff => DIFF_SCHEMA,
            };
            w.field_str(1, &mut klast, SCHEMA_METADATA_KEY);
            w.field_str(2, &mut klast, schema_val);
            w.struct_end();
        }
        // 6: created_by
        w.field_str(6, &mut last, concat!("s3tl ", env!("CARGO_PKG_VERSION")));
        // 7: column_orders (TYPE_DEFINED_ORDER for each leaf column)
        w.field_list_begin(7, &mut last, CT_STRUCT, cols.len());
        for _ in cols {
            let mut clast = 0i16;
            w.field_struct_begin(1, &mut clast); // TypeDefinedOrder {}
            w.struct_end();
            w.struct_end();
        }
        w.struct_end();
    }
    let footer_len = u32::try_from(out.len()).expect("parquet footer fits u32");
    out.extend_from_slice(&footer_len.to_le_bytes());
    out.extend_from_slice(PARQUET_MAGIC);
    out
}

// ── Minimal TCompactProtocol Footer Reader (`num_rows`) ────

struct CompactReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> CompactReader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn read_u8(&mut self) -> Option<u8> {
        let b = *self.buf.get(self.pos)?;
        self.pos += 1;
        Some(b)
    }

    fn read_varint(&mut self) -> Option<u64> {
        let mut res = 0u64;
        let mut shift = 0u32;
        loop {
            let b = self.read_u8()?;
            if shift == 63 && b > 1 {
                return None;
            }
            res |= ((b & 0x7F) as u64) << shift;
            if b & 0x80 == 0 {
                return Some(res);
            }
            shift += 7;
            if shift >= 64 {
                return None;
            }
        }
    }

    fn read_zigzag_i64(&mut self) -> Option<i64> {
        let u = self.read_varint()?;
        Some(((u >> 1) as i64) ^ -((u & 1) as i64))
    }

    fn read_field_header(&mut self, last_field_id: i16) -> Option<(u8, i16)> {
        let b = self.read_u8()?;
        if b == CT_STOP {
            return Some((CT_STOP, 0));
        }
        let ftype = b & 0x0F;
        let delta = (b >> 4) as i16;
        let fid = if delta != 0 {
            last_field_id.checked_add(delta)?
        } else {
            i16::try_from(self.read_zigzag_i64()?).ok()?
        };
        Some((ftype, fid))
    }

    fn skip(&mut self, ftype: u8, depth: usize) -> Option<()> {
        if depth > 32 {
            return None;
        }
        match ftype {
            CT_BOOL_TRUE | CT_BOOL_FALSE => Some(()),
            CT_BYTE => {
                self.read_u8()?;
                Some(())
            }
            CT_I16 | CT_I32 | CT_I64 => {
                self.read_varint()?;
                Some(())
            }
            7 => {
                // DOUBLE (8 bytes)
                self.pos = self.pos.checked_add(8)?;
                (self.pos <= self.buf.len()).then_some(())
            }
            CT_BINARY => {
                let len = usize::try_from(self.read_varint()?).ok()?;
                self.pos = self.pos.checked_add(len)?;
                (self.pos <= self.buf.len()).then_some(())
            }
            CT_LIST | 10 => {
                // LIST or SET
                let hdr = self.read_u8()?;
                let elem_type = hdr & 0x0F;
                let len = if (hdr >> 4) == 0x0F {
                    usize::try_from(self.read_varint()?).ok()?
                } else {
                    (hdr >> 4) as usize
                };
                for _ in 0..len {
                    // In list/set elements, bool (2) takes 1 byte.
                    let et = if elem_type == CT_BOOL_FALSE || elem_type == CT_BOOL_TRUE {
                        CT_BYTE
                    } else {
                        elem_type
                    };
                    self.skip(et, depth + 1)?;
                }
                Some(())
            }
            11 => {
                // MAP
                let len = usize::try_from(self.read_varint()?).ok()?;
                if len > 0 {
                    let kv = self.read_u8()?;
                    let kt = kv >> 4;
                    let vt = kv & 0x0F;
                    for _ in 0..len {
                        self.skip(if kt == 2 || kt == 1 { CT_BYTE } else { kt }, depth + 1)?;
                        self.skip(if vt == 2 || vt == 1 { CT_BYTE } else { vt }, depth + 1)?;
                    }
                }
                Some(())
            }
            CT_STRUCT => {
                let mut last = 0i16;
                loop {
                    let (ft, fid) = self.read_field_header(last)?;
                    if ft == CT_STOP {
                        return Some(());
                    }
                    self.skip(ft, depth + 1)?;
                    last = fid;
                }
            }
            13 => {
                // UUID (16 bytes, Thrift Compact Protocol type 13)
                self.pos = self.pos.checked_add(16)?;
                (self.pos <= self.buf.len()).then_some(())
            }
            _ => None,
        }
    }
}

/// Read `FileMetaData.num_rows` directly from a Parquet file's footer (returns `0` if unreadable).
pub(crate) fn read_parquet_num_rows(path: &Path) -> usize {
    read_parquet_num_rows_opt(path).unwrap_or(0)
}

fn read_parquet_num_rows_opt(path: &Path) -> Option<usize> {
    let mut f = std::fs::File::open(path).ok()?;
    let file_len = f.metadata().ok()?.len();
    if file_len < 12 {
        return None;
    }
    let mut head = [0u8; 4];
    f.read_exact(&mut head).ok()?;
    if &head != PARQUET_MAGIC {
        return None;
    }
    f.seek(SeekFrom::End(-8)).ok()?;
    let mut tail = [0u8; 8];
    f.read_exact(&mut tail).ok()?;
    if &tail[4..8] != PARQUET_MAGIC {
        return None;
    }
    let footer_len = u32::from_le_bytes(tail[0..4].try_into().ok()?) as u64;
    if footer_len == 0 || footer_len > 64 * 1024 * 1024 || footer_len + 12 > file_len {
        return None;
    }
    f.seek(SeekFrom::Start(file_len - 8 - footer_len)).ok()?;
    let mut buf = vec![0u8; footer_len as usize];
    f.read_exact(&mut buf).ok()?;

    let mut r = CompactReader::new(&buf);
    let mut last = 0i16;
    loop {
        let (ft, fid) = r.read_field_header(last)?;
        if ft == CT_STOP {
            return None;
        }
        if fid == 3 && ft == CT_I64 {
            let n = r.read_zigzag_i64()?;
            return Some(n.max(0) as usize);
        }
        r.skip(ft, 0)?;
        last = fid;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_writer_and_reader_roundtrip_boundary_integers_deltas_lists_and_nested_structs() {
        let mut buf = Vec::new();
        {
            let mut w = CompactWriter::new(&mut buf);
            let mut last = 0i16;
            // Field 1: bool true
            w.field_bool(1, &mut last, true);
            // Field 2: bool false
            w.field_bool(2, &mut last, false);
            // Field 3: i8
            w.field_i8(3, &mut last, -42);
            // Field 4: i16
            w.field_i16(4, &mut last, i16::MIN);
            // Field 5: i32 extreme
            w.field_i32(5, &mut last, i32::MIN);
            // Field 25 (delta > 15 forces full zigzag field id encoding): list of 20 strings (>= 15)
            w.field_list_begin(25, &mut last, CT_BINARY, 20);
            for i in 0..20 {
                let s = format!("item-{i}");
                w.put_varint(s.len() as u64);
                w.out.extend_from_slice(s.as_bytes());
            }
            // Field 26: nested struct
            w.field_struct_begin(26, &mut last);
            {
                let mut nlast = 0i16;
                w.field_i64(1, &mut nlast, i64::MIN);
                w.field_i64(2, &mut nlast, i64::MAX);
                w.field_str(3, &mut nlast, "nested-utf8-测试");
                w.struct_end();
            }
            // Field 42: target i64 value to verify reader skips every prior type accurately
            w.field_i64(42, &mut last, 987_654_321_012);
            w.struct_end();
        }

        let mut r = CompactReader::new(&buf);
        let mut last = 0i16;
        let mut seen_fields = Vec::new();
        let mut found_42 = None;
        loop {
            let (ft, fid) = r.read_field_header(last).expect("valid field header");
            if ft == CT_STOP {
                break;
            }
            seen_fields.push(fid);
            if fid == 42 {
                assert_eq!(ft, CT_I64);
                found_42 = Some(r.read_zigzag_i64().unwrap());
            } else {
                r.skip(ft, 0).expect("skip prior field");
            }
            last = fid;
        }
        assert_eq!(seen_fields, vec![1, 2, 3, 4, 5, 25, 26, 42]);
        assert_eq!(found_42, Some(987_654_321_012));
    }

    #[test]
    fn read_parquet_num_rows_rejects_corrupt_or_truncated_files_without_panicking() {
        let dir = tempfile::tempdir().unwrap();
        let cases: &[(&str, &[u8])] = &[
            ("empty.parquet", b""),
            ("short.parquet", b"PAR1"),
            ("bad_magic.parquet", b"NOPE12345678PAR1"),
            ("bad_tail_magic.parquet", b"PAR112345678NOPE"),
            // Footer length claims 100 bytes on a 16-byte file.
            (
                "oversized_footer.parquet",
                b"PAR1\x64\x00\x00\x00\x64\x00\x00\x00PAR1",
            ),
            // Zero footer length.
            ("zero_footer.parquet", b"PAR1\x00\x00\x00\x00PAR1"),
            // Truncated Thrift payload inside valid magic framing.
            (
                "corrupt_thrift.parquet",
                b"PAR1\x19\xFF\xFF\xFF\x04\x00\x00\x00PAR1",
            ),
        ];
        for (name, bytes) in cases {
            let p = dir.path().join(name);
            std::fs::write(&p, bytes).unwrap();
            assert_eq!(
                read_parquet_num_rows(&p),
                0,
                "corrupt fixture {name} must safely return 0"
            );
        }
        assert_eq!(
            read_parquet_num_rows(&dir.path().join("missing.parquet")),
            0
        );
    }
}
