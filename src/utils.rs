use arrow_array::array::ArrayRef;
use arrow_array::types::UInt8Type;
use arrow_array::{
    BooleanArray, DictionaryArray, FixedSizeBinaryArray, StringArray, TimestampMillisecondArray,
    UInt8Array, UInt16Array, UInt64Array,
};
use arrow_buffer::{BooleanBufferBuilder, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use log::{info, warn};
use parquet::arrow::async_writer::AsyncFileWriter;
use parquet::basic::{Compression, Encoding};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::schema::types::ColumnPath;
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use crate::core::{
    DIFF_HINT_LEFT_ABSENT, DIFF_HINT_LEFT_NULL_ETAG, DIFF_HINT_LEFT_ZERO_LM,
    DIFF_HINT_RIGHT_ABSENT, DIFF_HINT_RIGHT_NULL_ETAG, DIFF_HINT_RIGHT_ZERO_LM,
    DIFF_STATUS_LEFT_ONLY, DIFF_STATUS_RIGHT_ONLY, DiffColumnBatch, KNOWN_STORAGE_CLASSES,
    OTHER_STORAGE_CLASS, ObjectPage, PAGE_HINT_NON_STANDARD_SC, PAGE_HINT_NULL_ETAG,
    PAGE_HINT_ZERO_LM, PAGE_HINT_ZERO_SC, ROW_FLAG_COMMON_PREFIX, ROW_FLAG_DELETE_MARKER,
    ROW_FLAG_LATEST, SparseStringArena, extra_storage_classes_snapshot,
};

// ── Output schemas (v2 Parquet) ────────────────────────────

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

/// How a key differs between the two sides of a diff.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiffStatus {
    LeftOnly,
    RightOnly,
    Changed,
}

impl DiffStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            DiffStatus::LeftOnly => "left_only",
            DiffStatus::RightOnly => "right_only",
            DiffStatus::Changed => "changed",
        }
    }
}

fn timestamp_type() -> DataType {
    DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))
}

fn dict_u8_utf8_type() -> DataType {
    DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::Utf8))
}

pub fn schema_for(layout: Layout) -> SchemaRef {
    let fields = match layout {
        Layout::List | Layout::ListVersions => {
            let mut fields = vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("size", DataType::UInt64, false),
                Field::new("last_modified", timestamp_type(), true),
                Field::new("etag_md5", DataType::FixedSizeBinary(16), true),
                Field::new("etag_parts", DataType::UInt16, false),
                Field::new("etag_other", DataType::Utf8, true),
                Field::new("storage_class", dict_u8_utf8_type(), true),
            ];
            if layout == Layout::ListVersions {
                fields.push(Field::new("version_id", DataType::Utf8, true));
                fields.push(Field::new("is_latest", DataType::Boolean, false));
                fields.push(Field::new("is_delete_marker", DataType::Boolean, false));
            }
            fields
        }
        Layout::Diff => vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("status", dict_u8_utf8_type(), false),
            Field::new("left_size", DataType::UInt64, true),
            Field::new("left_last_modified", timestamp_type(), true),
            Field::new("left_etag_md5", DataType::FixedSizeBinary(16), true),
            Field::new("left_etag_parts", DataType::UInt16, true),
            Field::new("left_etag_other", DataType::Utf8, true),
            Field::new("right_size", DataType::UInt64, true),
            Field::new("right_last_modified", timestamp_type(), true),
            Field::new("right_etag_md5", DataType::FixedSizeBinary(16), true),
            Field::new("right_etag_parts", DataType::UInt16, true),
            Field::new("right_etag_other", DataType::Utf8, true),
        ],
    };
    Arc::new(Schema::new(fields))
}

// ── Static Arrow dictionary value arrays ───────────────────

fn known_storage_class_dict() -> &'static ArrayRef {
    static DICT: OnceLock<ArrayRef> = OnceLock::new();
    DICT.get_or_init(|| {
        let mut vals = Vec::with_capacity(KNOWN_STORAGE_CLASSES.len() + 1);
        vals.push("");
        vals.extend_from_slice(&KNOWN_STORAGE_CLASSES);
        Arc::new(StringArray::from(vals))
    })
}

fn diff_status_dict() -> &'static ArrayRef {
    static DICT: OnceLock<ArrayRef> = OnceLock::new();
    DICT.get_or_init(|| {
        Arc::new(StringArray::from(vec![
            "left_only",
            "right_only",
            "changed",
        ]))
    })
}

fn cached_null_utf8(len: usize) -> ArrayRef {
    const CACHED_LEN: usize = 1024;
    static NULL_UTF8: OnceLock<ArrayRef> = OnceLock::new();
    if len <= CACHED_LEN {
        let base =
            NULL_UTF8.get_or_init(|| arrow_array::new_null_array(&DataType::Utf8, CACHED_LEN));
        if len == CACHED_LEN {
            Arc::clone(base)
        } else {
            base.slice(0, len)
        }
    } else {
        arrow_array::new_null_array(&DataType::Utf8, len)
    }
}

fn build_storage_class_array(mut codes: Vec<u8>, hints: u8) -> ArrayRef {
    let known_max = KNOWN_STORAGE_CLASSES.len() as u8;
    if hints & (PAGE_HINT_ZERO_SC | PAGE_HINT_NON_STANDARD_SC) == 0 {
        let keys = UInt8Array::new(ScalarBuffer::from(codes), None);
        if let Ok(dict) =
            DictionaryArray::<UInt8Type>::try_new(keys, Arc::clone(known_storage_class_dict()))
        {
            return Arc::new(dict);
        }
        unreachable!("hint-validated storage class codes fit known dictionary");
    }

    let n = codes.len();
    let mut has_zero = false;
    let mut has_extra = false;
    let mut has_other = false;
    for &c in &codes {
        if c == 0 {
            has_zero = true;
        } else if c == OTHER_STORAGE_CLASS {
            has_other = true;
        } else if c > known_max {
            has_extra = true;
        }
    }
    let nulls = if has_zero {
        let mut bb = BooleanBufferBuilder::new(n);
        for &c in &codes {
            bb.append(c != 0);
        }
        Some(NullBuffer::new(bb.finish()))
    } else {
        None
    };

    if !has_extra && !has_other {
        let keys = UInt8Array::new(ScalarBuffer::from(codes), nulls);
        let dict =
            DictionaryArray::<UInt8Type>::try_new(keys, Arc::clone(known_storage_class_dict()))
                .expect("validated storage class codes fit dictionary");
        return Arc::new(dict);
    }

    let extra = extra_storage_classes_snapshot();
    let mut vals: Vec<&str> = Vec::with_capacity(1 + KNOWN_STORAGE_CLASSES.len() + extra.len() + 1);
    vals.push("");
    vals.extend_from_slice(&KNOWN_STORAGE_CLASSES);
    vals.extend(extra.iter().map(Arc::as_ref));
    let other_idx = if has_other {
        let idx = vals.len() as u8;
        vals.push("OTHER");
        Some(idx)
    } else {
        None
    };
    let max_valid = (vals.len() - 1) as u8;
    for c in &mut codes {
        if *c == OTHER_STORAGE_CLASS {
            *c = other_idx.unwrap_or(0);
        } else if *c > max_valid {
            *c = 0;
        }
    }
    let dict_values: ArrayRef = Arc::new(StringArray::from(vals));
    let keys = UInt8Array::new(ScalarBuffer::from(codes), nulls);
    let dict = DictionaryArray::<UInt8Type>::try_new(keys, dict_values)
        .expect("clamped storage class codes fit dictionary");
    Arc::new(dict)
}

fn build_sparse_string_array_single(
    arena: Option<&SparseStringArena>,
    total_rows: usize,
) -> ArrayRef {
    let Some(arena) = arena.filter(|a| !a.is_empty()) else {
        return cached_null_utf8(total_rows);
    };

    let mut data = Vec::with_capacity(arena.data.len());
    let mut offsets = Vec::with_capacity(total_rows + 1);
    offsets.push(0i32);
    let mut valid = BooleanBufferBuilder::new(total_rows);
    let mut cur_row = 0usize;
    for &(r, s, e) in &arena.entries {
        let r = r as usize;
        if r > cur_row {
            let gap = r - cur_row;
            let cur = i32::try_from(data.len()).expect("string column fits i32");
            offsets.resize(offsets.len() + gap, cur);
            valid.append_n(gap, false);
        }
        data.extend_from_slice(&arena.data[s as usize..e as usize]);
        offsets.push(i32::try_from(data.len()).expect("string column fits i32"));
        valid.append(true);
        cur_row = r + 1;
    }
    if cur_row < total_rows {
        let gap = total_rows - cur_row;
        let cur = i32::try_from(data.len()).expect("string column fits i32");
        offsets.resize(offsets.len() + gap, cur);
        valid.append_n(gap, false);
    }

    let offsets = unsafe { OffsetBuffer::new_unchecked(ScalarBuffer::from(offsets)) };
    let nulls = Some(NullBuffer::new(valid.finish()));
    // SAFETY: `data` comes strictly from valid UTF-8 `SparseStringArena` slices.
    let arr = unsafe { StringArray::new_unchecked(offsets, Buffer::from_vec(data), nulls) };
    Arc::new(arr)
}

#[inline]
fn md5_is_zero(bytes: &[u8]) -> bool {
    let arr: [u8; 16] = bytes.try_into().expect("16-byte slice");
    u128::from_ne_bytes(arr) == 0
}

// ── Direct column-by-column Parquet row-group encoding ───────

#[inline]
fn write_column_array(
    writer: &mut parquet::arrow::arrow_writer::ArrowColumnWriter,
    field: &Field,
    column: &ArrayRef,
) -> Result<(), String> {
    let err = |e: parquet::errors::ParquetError| format!("Parquet write error: {}", e);
    for leaf in parquet::arrow::arrow_writer::compute_leaves(field, column).map_err(err)? {
        writer.write(&leaf).map_err(err)?;
    }
    Ok(())
}

/// Encode a batch of `ObjectPage`s directly column-by-column on a blocking
/// worker thread with zero intermediate `RecordBatch` creation. Encodes and
/// drops `key_data` (~5–8 MiB per 100k-row group) FIRST, then streams each
/// subsequent column and immediately closes its `ArrowColumnWriter` so at most
/// one `ZSTD_CCtx` is live per blocking thread.
fn encode_list_row_group(
    mut pages: Vec<ObjectPage>,
    layout: Layout,
    factory: &parquet::arrow::arrow_writer::ArrowRowGroupWriterFactory,
    rg_index: usize,
    schema: &Schema,
) -> Result<EncodedRowGroup, String> {
    let err = |e: parquet::errors::ParquetError| format!("Parquet write error: {}", e);
    if pages.len() > 1 && !pages.is_sorted_by(|a, b| a.first_key() <= b.first_key()) {
        pages.sort_by(|a, b| a.first_key().cmp(&b.first_key()));
    }
    let row_counts: Vec<usize> = pages.iter().map(ObjectPage::len).collect();
    let writers = factory.create_column_writers(rg_index).map_err(err)?;
    let mut chunks = Vec::with_capacity(writers.len());
    let mut writers_iter = writers.into_iter();
    let fields = schema.fields();

    // 0. key: Utf8 (non-null) — take & drop ~5-8 MiB key buffers first!
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no key column writer")?;
        let f = &fields[0];
        for p in &mut pages {
            let key_data = std::mem::take(&mut p.key_data);
            let key_offsets = std::mem::take(&mut p.key_offsets);
            let offsets = unsafe { OffsetBuffer::new_unchecked(ScalarBuffer::from(key_offsets)) };
            let arr: ArrayRef = Arc::new(unsafe {
                StringArray::new_unchecked(offsets, Buffer::from_vec(key_data), None)
            });
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    // 1. size: UInt64 (non-null)
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no size column writer")?;
        let f = &fields[1];
        for p in &mut pages {
            let sizes = std::mem::take(&mut p.sizes);
            let arr: ArrayRef = Arc::new(UInt64Array::new(ScalarBuffer::from(sizes), None));
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    // 2. last_modified: Timestamp(Millisecond, UTC) (nullable when 0)
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no last_modified column writer")?;
        let f = &fields[2];
        for (p, &n) in pages.iter_mut().zip(&row_counts) {
            let last_modified = std::mem::take(&mut p.last_modified);
            let lm_nulls = if p.page_hints & PAGE_HINT_ZERO_LM != 0 && last_modified.contains(&0) {
                let mut bb = BooleanBufferBuilder::new(n);
                for &ms in &last_modified {
                    bb.append(ms != 0);
                }
                Some(NullBuffer::new(bb.finish()))
            } else {
                None
            };
            let arr: ArrayRef = Arc::new(
                TimestampMillisecondArray::new(ScalarBuffer::from(last_modified), lm_nulls)
                    .with_timezone("UTC"),
            );
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    // 3. etag_md5: FixedSizeBinary(16) (nullable when absent/non-MD5 or folder)
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no etag_md5 column writer")?;
        let f = &fields[3];
        for (p, &n) in pages.iter_mut().zip(&row_counts) {
            let etag_md5 = std::mem::take(&mut p.etag_md5);
            let zero_md5_rows = p.zero_md5_rows.take();
            let etag_nulls = if p.page_hints & PAGE_HINT_NULL_ETAG != 0 {
                let mut any_etag_null = false;
                for i in 0..n {
                    let is_folder = p.row_flags[i] & ROW_FLAG_COMMON_PREFIX != 0;
                    let present = !is_folder
                        && (p.etag_parts[i] != 0
                            || !md5_is_zero(&etag_md5[i * 16..(i + 1) * 16])
                            || zero_md5_rows.as_ref().is_some_and(|r| r.contains(i)));
                    if !present {
                        any_etag_null = true;
                        break;
                    }
                }
                if any_etag_null {
                    let mut bb = BooleanBufferBuilder::new(n);
                    for i in 0..n {
                        let is_folder = p.row_flags[i] & ROW_FLAG_COMMON_PREFIX != 0;
                        let present = !is_folder
                            && (p.etag_parts[i] != 0
                                || !md5_is_zero(&etag_md5[i * 16..(i + 1) * 16])
                                || zero_md5_rows.as_ref().is_some_and(|r| r.contains(i)));
                        bb.append(present);
                    }
                    Some(NullBuffer::new(bb.finish()))
                } else {
                    None
                }
            } else {
                None
            };
            let arr: ArrayRef = Arc::new(
                FixedSizeBinaryArray::try_new(16, Buffer::from_vec(etag_md5), etag_nulls)
                    .map_err(|e| format!("FixedSizeBinary error: {}", e))?,
            );
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    // 4. etag_parts: UInt16 (non-null)
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no etag_parts column writer")?;
        let f = &fields[4];
        for p in &mut pages {
            let parts = std::mem::take(&mut p.etag_parts);
            let arr: ArrayRef = Arc::new(UInt16Array::new(ScalarBuffer::from(parts), None));
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    // 5. etag_other: Utf8 (nullable, sparse)
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no etag_other column writer")?;
        let f = &fields[5];
        for (p, &n) in pages.iter_mut().zip(&row_counts) {
            let other = p.etag_other.take();
            let arr = build_sparse_string_array_single(other.as_ref(), n);
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    // 6. storage_class: Dictionary(UInt8, Utf8) (nullable)
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no storage_class column writer")?;
        let f = &fields[6];
        for p in &mut pages {
            let sc = std::mem::take(&mut p.storage_class);
            let arr = build_storage_class_array(sc, p.page_hints);
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    if layout == Layout::ListVersions {
        // 7. version_id: Utf8 (nullable, sparse)
        {
            let mut w = writers_iter
                .next()
                .ok_or("Parquet write error: no version_id column writer")?;
            let f = &fields[7];
            for (p, &n) in pages.iter_mut().zip(&row_counts) {
                let vid = p.version_id.take();
                let arr = build_sparse_string_array_single(vid.as_ref(), n);
                write_column_array(&mut w, f, &arr)?;
            }
            chunks.push(w.close().map_err(err)?);
        }
        // 8. is_latest: Boolean (non-null)
        {
            let mut w = writers_iter
                .next()
                .ok_or("Parquet write error: no is_latest column writer")?;
            let f = &fields[8];
            for (p, &n) in pages.iter().zip(&row_counts) {
                let mut bb = BooleanBufferBuilder::new(n);
                for &rf in &p.row_flags {
                    bb.append(rf & ROW_FLAG_LATEST != 0);
                }
                let arr: ArrayRef = Arc::new(BooleanArray::new(bb.finish(), None));
                write_column_array(&mut w, f, &arr)?;
            }
            chunks.push(w.close().map_err(err)?);
        }
        // 9. is_delete_marker: Boolean (non-null)
        {
            let mut w = writers_iter
                .next()
                .ok_or("Parquet write error: no is_delete_marker column writer")?;
            let f = &fields[9];
            for (p, &n) in pages.iter_mut().zip(&row_counts) {
                let row_flags = std::mem::take(&mut p.row_flags);
                let mut bb = BooleanBufferBuilder::new(n);
                for &rf in &row_flags {
                    bb.append(rf & ROW_FLAG_DELETE_MARKER != 0);
                }
                let arr: ArrayRef = Arc::new(BooleanArray::new(bb.finish(), None));
                write_column_array(&mut w, f, &arr)?;
            }
            chunks.push(w.close().map_err(err)?);
        }
    }

    Ok(chunks)
}

#[inline]
fn build_diff_side_present_nulls(
    status: &[u8],
    absent_status: u8,
    has_absent_hint: bool,
) -> Option<NullBuffer> {
    if !has_absent_hint {
        return None;
    }
    let mut bb = BooleanBufferBuilder::new(status.len());
    let mut any_absent = false;
    for &st in status {
        let p = st != absent_status;
        if !p {
            any_absent = true;
        }
        bb.append(p);
    }
    any_absent.then(|| NullBuffer::new(bb.finish()))
}

/// Encode a batch of `DiffColumnBatch`es directly column-by-column using
/// `DiffColumnBatch::hints` to skip null-bitmap construction & MD5 scans when
/// no nulls exist.
fn encode_diff_row_group(
    mut batches: Vec<DiffColumnBatch>,
    factory: &parquet::arrow::arrow_writer::ArrowRowGroupWriterFactory,
    rg_index: usize,
    schema: &Schema,
) -> Result<EncodedRowGroup, String> {
    let err = |e: parquet::errors::ParquetError| format!("Parquet write error: {}", e);
    let row_counts: Vec<usize> = batches.iter().map(DiffColumnBatch::len).collect();
    for b in &mut batches {
        b.left_checksum_mask = Vec::new();
        b.right_checksum_mask = Vec::new();
    }
    let writers = factory.create_column_writers(rg_index).map_err(err)?;
    let mut chunks = Vec::with_capacity(writers.len());
    let mut writers_iter = writers.into_iter();
    let fields = schema.fields();

    // 0. key: Utf8 (non-null) — drop key buffers first!
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no key column writer")?;
        let f = &fields[0];
        for b in &mut batches {
            let key_data = std::mem::take(&mut b.key_data);
            let key_offsets = std::mem::take(&mut b.key_offsets);
            let offsets = unsafe { OffsetBuffer::new_unchecked(ScalarBuffer::from(key_offsets)) };
            let arr: ArrayRef = Arc::new(unsafe {
                StringArray::new_unchecked(offsets, Buffer::from_vec(key_data), None)
            });
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    // 1. status: Dictionary(UInt8, Utf8) (non-null)
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no status column writer")?;
        let f = &fields[1];
        for b in &batches {
            let keys = UInt8Array::new(ScalarBuffer::from(b.status.clone()), None);
            let arr: ArrayRef = Arc::new(
                DictionaryArray::<UInt8Type>::try_new(keys, Arc::clone(diff_status_dict()))
                    .expect("diff status codes fit dictionary"),
            );
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    // Precompute per-batch left presence nulls (only when hint indicates absent rows).
    let left_nulls: Vec<Option<NullBuffer>> = batches
        .iter()
        .map(|b| {
            build_diff_side_present_nulls(
                &b.status,
                DIFF_STATUS_RIGHT_ONLY,
                b.hints & DIFF_HINT_LEFT_ABSENT != 0,
            )
        })
        .collect();

    // 2. left_size: UInt64
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no left_size column writer")?;
        let f = &fields[2];
        for (b, nulls) in batches.iter_mut().zip(&left_nulls) {
            let sizes = std::mem::take(&mut b.left_size);
            let arr: ArrayRef =
                Arc::new(UInt64Array::new(ScalarBuffer::from(sizes), nulls.clone()));
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    // 3. left_last_modified: Timestamp(Millisecond, UTC)
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no left_last_modified column writer")?;
        let f = &fields[3];
        for (b, nulls) in batches.iter_mut().zip(&left_nulls) {
            let lm = std::mem::take(&mut b.left_last_modified);
            let lm_nulls = if b.hints & DIFF_HINT_LEFT_ZERO_LM == 0 {
                nulls.clone()
            } else {
                let mut bb = BooleanBufferBuilder::new(lm.len());
                let mut any_null = false;
                for (i, &ms) in lm.iter().enumerate() {
                    let v = (b.status[i] != DIFF_STATUS_RIGHT_ONLY) && ms != 0;
                    if !v {
                        any_null = true;
                    }
                    bb.append(v);
                }
                any_null.then(|| NullBuffer::new(bb.finish()))
            };
            let arr: ArrayRef = Arc::new(
                TimestampMillisecondArray::new(ScalarBuffer::from(lm), lm_nulls)
                    .with_timezone("UTC"),
            );
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    // 4. left_etag_md5: FixedSizeBinary(16)
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no left_etag_md5 column writer")?;
        let f = &fields[4];
        for ((b, &n), nulls) in batches.iter_mut().zip(&row_counts).zip(&left_nulls) {
            let md5 = std::mem::take(&mut b.left_etag_md5);
            let zero_rows = b.left_zero_md5_rows.take();
            let etag_nulls = if b.hints & DIFF_HINT_LEFT_NULL_ETAG == 0 {
                nulls.clone()
            } else {
                let mut bb = BooleanBufferBuilder::new(n);
                let mut any_null = false;
                for i in 0..n {
                    let v = (b.status[i] != DIFF_STATUS_RIGHT_ONLY)
                        && (b.left_etag_parts[i] != 0
                            || !md5_is_zero(&md5[i * 16..(i + 1) * 16])
                            || zero_rows.as_ref().is_some_and(|r| r.contains(i)));
                    if !v {
                        any_null = true;
                    }
                    bb.append(v);
                }
                any_null.then(|| NullBuffer::new(bb.finish()))
            };
            let arr: ArrayRef = Arc::new(
                FixedSizeBinaryArray::try_new(16, Buffer::from_vec(md5), etag_nulls)
                    .map_err(|e| format!("FixedSizeBinary error: {}", e))?,
            );
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    // 5. left_etag_parts: UInt16
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no left_etag_parts column writer")?;
        let f = &fields[5];
        for (b, nulls) in batches.iter_mut().zip(left_nulls) {
            let parts = std::mem::take(&mut b.left_etag_parts);
            let arr: ArrayRef = Arc::new(UInt16Array::new(ScalarBuffer::from(parts), nulls));
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    // 6. left_etag_other: Utf8
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no left_etag_other column writer")?;
        let f = &fields[6];
        for (b, &n) in batches.iter_mut().zip(&row_counts) {
            let other = b.left_etag_other.take();
            let arr = build_sparse_string_array_single(other.as_ref(), n);
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    // Precompute per-batch right presence nulls (only when hint indicates absent rows).
    let right_nulls: Vec<Option<NullBuffer>> = batches
        .iter()
        .map(|b| {
            build_diff_side_present_nulls(
                &b.status,
                DIFF_STATUS_LEFT_ONLY,
                b.hints & DIFF_HINT_RIGHT_ABSENT != 0,
            )
        })
        .collect();

    // 7. right_size: UInt64
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no right_size column writer")?;
        let f = &fields[7];
        for (b, nulls) in batches.iter_mut().zip(&right_nulls) {
            let sizes = std::mem::take(&mut b.right_size);
            let arr: ArrayRef =
                Arc::new(UInt64Array::new(ScalarBuffer::from(sizes), nulls.clone()));
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    // 8. right_last_modified: Timestamp(Millisecond, UTC)
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no right_last_modified column writer")?;
        let f = &fields[8];
        for (b, nulls) in batches.iter_mut().zip(&right_nulls) {
            let lm = std::mem::take(&mut b.right_last_modified);
            let lm_nulls = if b.hints & DIFF_HINT_RIGHT_ZERO_LM == 0 {
                nulls.clone()
            } else {
                let mut bb = BooleanBufferBuilder::new(lm.len());
                let mut any_null = false;
                for (i, &ms) in lm.iter().enumerate() {
                    let v = (b.status[i] != DIFF_STATUS_LEFT_ONLY) && ms != 0;
                    if !v {
                        any_null = true;
                    }
                    bb.append(v);
                }
                any_null.then(|| NullBuffer::new(bb.finish()))
            };
            let arr: ArrayRef = Arc::new(
                TimestampMillisecondArray::new(ScalarBuffer::from(lm), lm_nulls)
                    .with_timezone("UTC"),
            );
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    // 9. right_etag_md5: FixedSizeBinary(16)
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no right_etag_md5 column writer")?;
        let f = &fields[9];
        for ((b, &n), nulls) in batches.iter_mut().zip(&row_counts).zip(&right_nulls) {
            let md5 = std::mem::take(&mut b.right_etag_md5);
            let zero_rows = b.right_zero_md5_rows.take();
            let etag_nulls = if b.hints & DIFF_HINT_RIGHT_NULL_ETAG == 0 {
                nulls.clone()
            } else {
                let mut bb = BooleanBufferBuilder::new(n);
                let mut any_null = false;
                for i in 0..n {
                    let v = (b.status[i] != DIFF_STATUS_LEFT_ONLY)
                        && (b.right_etag_parts[i] != 0
                            || !md5_is_zero(&md5[i * 16..(i + 1) * 16])
                            || zero_rows.as_ref().is_some_and(|r| r.contains(i)));
                    if !v {
                        any_null = true;
                    }
                    bb.append(v);
                }
                any_null.then(|| NullBuffer::new(bb.finish()))
            };
            let arr: ArrayRef = Arc::new(
                FixedSizeBinaryArray::try_new(16, Buffer::from_vec(md5), etag_nulls)
                    .map_err(|e| format!("FixedSizeBinary error: {}", e))?,
            );
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    // 10. right_etag_parts: UInt16
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no right_etag_parts column writer")?;
        let f = &fields[10];
        for (b, nulls) in batches.iter_mut().zip(right_nulls) {
            let parts = std::mem::take(&mut b.right_etag_parts);
            let arr: ArrayRef = Arc::new(UInt16Array::new(ScalarBuffer::from(parts), nulls));
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    // 11. right_etag_other: Utf8
    {
        let mut w = writers_iter
            .next()
            .ok_or("Parquet write error: no right_etag_other column writer")?;
        let f = &fields[11];
        for (b, &n) in batches.iter_mut().zip(&row_counts) {
            let other = b.right_etag_other.take();
            let arr = build_sparse_string_array_single(other.as_ref(), n);
            write_column_array(&mut w, f, &arr)?;
        }
        chunks.push(w.close().map_err(err)?);
    }

    Ok(chunks)
}

// ── AsyncParquetOutput ─────────────────────────────────────

/// A streaming Parquet v2 writer for one output file.
pub struct AsyncParquetOutput<W: AsyncFileWriter> {
    layout: Layout,
    writer: Box<ParallelRowGroups<W>>,
    total_rows: usize,
    row_group_size: usize,
    pending_list: Vec<ObjectPage>,
    pending_list_rows: usize,
    pending_diff: Vec<DiffColumnBatch>,
    pending_diff_rows: usize,
}

/// A Parquet file whose row groups are assembled into Arrow buffers and encoded
/// on blocking threads in parallel, then appended in order.
struct ParallelRowGroups<W: AsyncFileWriter> {
    file: parquet::file::writer::SerializedFileWriter<Vec<u8>>,
    factory: Arc<parquet::arrow::arrow_writer::ArrowRowGroupWriterFactory>,
    out: W,
    schema: SchemaRef,
    next_index: usize,
    in_flight: std::collections::VecDeque<tokio::task::JoinHandle<Result<EncodedRowGroup, String>>>,
    max_in_flight: Arc<AtomicUsize>,
    /// Remembered encoded row-group byte size to avoid repeated 0-cap Vec reallocations.
    last_flush_cap: usize,
}

type EncodedRowGroup = Vec<parquet::arrow::arrow_writer::ArrowColumnChunk>;

/// Row groups encoding at once (at most one per core, capped at 16).
const MAX_ROW_GROUPS_IN_FLIGHT: usize = 16;

impl<W: AsyncFileWriter> ParallelRowGroups<W> {
    fn try_new(out: W, schema: SchemaRef, props: WriterProperties) -> Result<Self, String> {
        let writer =
            parquet::arrow::ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), Some(props))
                .and_then(|w| w.into_serialized_writer())
                .map_err(|e| format!("Parquet writer error: {}", e))?;
        let (file, factory) = writer;
        let default_in_flight = std::thread::available_parallelism()
            .map_or(1, |n| n.get())
            .clamp(1, MAX_ROW_GROUPS_IN_FLIGHT);
        Ok(Self {
            file,
            factory: Arc::new(factory),
            out,
            schema,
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
        let rg_index = self.next_index;
        self.next_index += 1;
        let factory = Arc::clone(&self.factory);
        let schema = Arc::clone(&self.schema);
        self.in_flight
            .push_back(tokio::task::spawn_blocking(move || {
                encode_list_row_group(pages, layout, &factory, rg_index, &schema)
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
        let rg_index = self.next_index;
        self.next_index += 1;
        let factory = Arc::clone(&self.factory);
        let schema = Arc::clone(&self.schema);
        self.in_flight
            .push_back(tokio::task::spawn_blocking(move || {
                encode_diff_row_group(batches, &factory, rg_index, &schema)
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
            chunk.append_to_row_group(&mut group).map_err(err)?;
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
            .write(bytes::Bytes::from(bytes))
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

impl<W: AsyncFileWriter> AsyncParquetOutput<W> {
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
        let schema_ref = schema_for(layout);
        let compression = parse_compression(compression_name, compression_level);
        let rg_rows = row_group_size.max(1);
        let mut props = WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_2_0)
            .set_encoding(Encoding::PLAIN)
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_compression(compression)
            .set_dictionary_enabled(false)
            .set_max_row_group_row_count(Some(rg_rows))
            // Let compact columns fit in 1 ZSTD frame per row group (while the
            // default 1 MiB data_page_size_limit still splits wide columns),
            // cutting 280-480 ZSTD frame headers per 1M rows & shrinking output.
            .set_data_page_row_count_limit(rg_rows)
            .set_write_batch_size(8192)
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
            props = props.set_sorting_columns(Some(vec![parquet::file::metadata::SortingColumn {
                column_idx: 0,
                descending: false,
                nulls_first: false,
            }]));
        }

        // S3 keys are sorted and prefix-heavy: DELTA_BYTE_ARRAY collapses
        // repeated prefixes 5-15x before compression.
        props = props.set_column_encoding(ColumnPath::from("key"), Encoding::DELTA_BYTE_ARRAY);

        // Numeric/timestamp columns benefit from DELTA_BINARY_PACKED.
        for column in [
            "size",
            "last_modified",
            "etag_parts",
            "left_size",
            "left_last_modified",
            "left_etag_parts",
            "right_size",
            "right_last_modified",
            "right_etag_parts",
        ] {
            props =
                props.set_column_encoding(ColumnPath::from(column), Encoding::DELTA_BINARY_PACKED);
        }

        // Low-cardinality dictionary-typed columns.
        for column in ["storage_class", "status"] {
            props = props.set_column_dictionary_enabled(ColumnPath::from(column), true);
        }

        // Boolean version flags encode cleanly with RLE in Parquet v2.
        for column in ["is_latest", "is_delete_marker"] {
            props = props.set_column_encoding(ColumnPath::from(column), Encoding::RLE);
        }

        // Random hashes, part counts, and version ids prune nothing via min/max.
        for column in [
            "etag_md5",
            "etag_parts",
            "etag_other",
            "left_etag_md5",
            "left_etag_parts",
            "left_etag_other",
            "right_etag_md5",
            "right_etag_parts",
            "right_etag_other",
            "version_id",
        ] {
            props = props
                .set_column_statistics_enabled(ColumnPath::from(column), EnabledStatistics::None);
        }

        let writer = Box::new(
            ParallelRowGroups::try_new(buf_wr, Arc::clone(&schema_ref), props.build())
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

    /// Cap how many row groups this writer encodes concurrently (used by
    /// multi-worker list output to bound total memory across workers).
    pub fn with_max_in_flight(self, max_in_flight: usize) -> Self {
        self.writer.max_in_flight.store(
            max_in_flight.clamp(1, MAX_ROW_GROUPS_IN_FLIGHT),
            Ordering::Relaxed,
        );
        self
    }

    /// Bind a dynamically adjustable concurrency cap (lets worker 0 use up to
    /// 8 parallel encoders while single-worker, then throttle to 2 if the
    /// governor spawns additional workers).
    pub fn with_shared_max_in_flight(mut self, max_in_flight: Arc<AtomicUsize>) -> Self {
        self.writer.max_in_flight = max_in_flight;
        self
    }

    pub fn total_rows(&self) -> usize {
        self.total_rows + self.pending_list_rows + self.pending_diff_rows
    }

    /// Enqueue a full columnar `ObjectPage` with zero per-row copies on the
    /// async thread; once `row_group_size` rows accumulate, offloads Arrow
    /// assembly and Parquet v2 encoding to `spawn_blocking`.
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
    /// async thread; once `row_group_size` rows accumulate, offloads Arrow
    /// assembly and Parquet v2 encoding to `spawn_blocking`.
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
        use arrow_array::cast::AsArray;
        use arrow_array::types::{TimestampMillisecondType, UInt8Type};
        use arrow_array::{Array, DictionaryArray, FixedSizeBinaryArray};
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

        // Append into an empty page (reproduces `versions_list`'s `let mut batch = take(held); batch.append(&mut rows)`).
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
            .as_any()
            .downcast_ref::<DictionaryArray<UInt8Type>>()
            .unwrap();
        let sc_vals = sc.values().as_string::<i32>();
        assert!(!sc.is_null(0));
        assert_eq!(sc_vals.value(sc.keys().value(0) as usize), "COLDLINE");
        assert!(sc.is_null(1), "DeleteMarker storage_class must be NULL");
    }
}
