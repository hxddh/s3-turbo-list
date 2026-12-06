use arrow_array::array::ArrayRef;
use arrow_array::types::UInt8Type;
use arrow_array::{
    BooleanArray, DictionaryArray, FixedSizeBinaryArray, RecordBatch, StringArray,
    TimestampMillisecondArray, UInt8Array, UInt16Array, UInt64Array,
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
use std::sync::{Arc, OnceLock};

use crate::core::{
    DiffColumnBatch, KNOWN_STORAGE_CLASSES, OTHER_STORAGE_CLASS, ObjectPage,
    PAGE_HINT_NON_STANDARD_SC, PAGE_HINT_NULL_ETAG, PAGE_HINT_ZERO_LM, PAGE_HINT_ZERO_SC,
    ROW_FLAG_COMMON_PREFIX, ROW_FLAG_DELETE_MARKER, ROW_FLAG_LATEST, SparseStringArena,
    extra_storage_classes_snapshot,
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

fn build_storage_class_array(mut codes: Vec<u8>, hints: u8) -> ArrayRef {
    let known_max = KNOWN_STORAGE_CLASSES.len() as u8;
    if hints & (PAGE_HINT_ZERO_SC | PAGE_HINT_NON_STANDARD_SC) == 0
        && codes.iter().all(|&c| c >= 1 && c <= known_max)
    {
        let keys = UInt8Array::new(ScalarBuffer::from(codes), None);
        let dict =
            DictionaryArray::<UInt8Type>::try_new(keys, Arc::clone(known_storage_class_dict()))
                .expect("validated known storage class codes fit dictionary");
        return Arc::new(dict);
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
        return arrow_array::new_null_array(&DataType::Utf8, total_rows);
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

// ── Zero-copy per-page Arrow RecordBatch assembly (blocking thread) ──

fn build_list_page_record_batch(
    p: ObjectPage,
    layout: Layout,
    schema: SchemaRef,
) -> Result<RecordBatch, String> {
    let total_rows = p.len();
    let page_hints = p.page_hints;
    let zero_md5_rows = p.zero_md5_rows;
    let etag_other = p.etag_other;
    let version_id = p.version_id;
    let key_data = p.key_data;
    let key_offsets = p.key_offsets;
    let sizes = p.sizes;
    let last_modified = p.last_modified;
    let etag_md5 = p.etag_md5;
    let etag_parts = p.etag_parts;
    let storage_class = p.storage_class;
    let row_flags = p.row_flags;

    // 1. key: Utf8 (non-null)
    let key_offsets_buf = unsafe { OffsetBuffer::new_unchecked(ScalarBuffer::from(key_offsets)) };
    let key_arr: ArrayRef = Arc::new(unsafe {
        StringArray::new_unchecked(key_offsets_buf, Buffer::from_vec(key_data), None)
    });

    // 2. size: UInt64 (non-null)
    let size_arr: ArrayRef = Arc::new(UInt64Array::new(ScalarBuffer::from(sizes), None));

    // 3. last_modified: Timestamp(Millisecond, UTC) (nullable when 0)
    let lm_nulls = if page_hints & PAGE_HINT_ZERO_LM != 0 && last_modified.contains(&0) {
        let mut bb = BooleanBufferBuilder::new(total_rows);
        for &ms in &last_modified {
            bb.append(ms != 0);
        }
        Some(NullBuffer::new(bb.finish()))
    } else {
        None
    };
    let lm_arr: ArrayRef = Arc::new(
        TimestampMillisecondArray::new(ScalarBuffer::from(last_modified), lm_nulls)
            .with_timezone("UTC"),
    );

    // 4. etag_md5: FixedSizeBinary(16) (nullable when absent/non-MD5 or folder)
    let etag_nulls = if page_hints & PAGE_HINT_NULL_ETAG != 0 {
        let mut any_etag_null = false;
        for i in 0..total_rows {
            let is_folder = row_flags[i] & ROW_FLAG_COMMON_PREFIX != 0;
            let present = !is_folder
                && (etag_parts[i] != 0
                    || !md5_is_zero(&etag_md5[i * 16..(i + 1) * 16])
                    || zero_md5_rows.as_ref().is_some_and(|r| r.contains(i)));
            if !present {
                any_etag_null = true;
                break;
            }
        }
        if any_etag_null {
            let mut bb = BooleanBufferBuilder::new(total_rows);
            for i in 0..total_rows {
                let is_folder = row_flags[i] & ROW_FLAG_COMMON_PREFIX != 0;
                let present = !is_folder
                    && (etag_parts[i] != 0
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
    let etag_md5_arr: ArrayRef = Arc::new(
        FixedSizeBinaryArray::try_new(16, Buffer::from_vec(etag_md5), etag_nulls)
            .map_err(|e| format!("FixedSizeBinary error: {}", e))?,
    );

    // 5. etag_parts: UInt16 (non-null)
    let etag_parts_arr: ArrayRef = Arc::new(UInt16Array::new(ScalarBuffer::from(etag_parts), None));

    // 6. etag_other: Utf8 (nullable, sparse)
    let etag_other_arr = build_sparse_string_array_single(etag_other.as_ref(), total_rows);

    // 7. storage_class: Dictionary(UInt8, Utf8) (nullable)
    let sc_arr = build_storage_class_array(storage_class, page_hints);

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(10);
    columns.push(key_arr);
    columns.push(size_arr);
    columns.push(lm_arr);
    columns.push(etag_md5_arr);
    columns.push(etag_parts_arr);
    columns.push(etag_other_arr);
    columns.push(sc_arr);

    if layout == Layout::ListVersions {
        let version_id_arr = build_sparse_string_array_single(version_id.as_ref(), total_rows);
        let mut latest_bb = BooleanBufferBuilder::new(total_rows);
        let mut dm_bb = BooleanBufferBuilder::new(total_rows);
        for &rf in &row_flags {
            latest_bb.append(rf & ROW_FLAG_LATEST != 0);
            dm_bb.append(rf & ROW_FLAG_DELETE_MARKER != 0);
        }
        columns.push(version_id_arr);
        columns.push(Arc::new(BooleanArray::new(latest_bb.finish(), None)));
        columns.push(Arc::new(BooleanArray::new(dm_bb.finish(), None)));
    }

    RecordBatch::try_new(schema, columns).map_err(|e| format!("RecordBatch error: {}", e))
}

#[allow(clippy::too_many_arguments)]
fn build_diff_side_columns(
    total_rows: usize,
    status: &[u8],
    absent_status: u8,
    sizes: Vec<u64>,
    last_modified: Vec<i64>,
    etag_md5: Vec<u8>,
    etag_parts: Vec<u16>,
    zero_md5_rows: Option<&crate::core::SparseRowSet>,
    etag_other_arr: ArrayRef,
    columns: &mut Vec<ArrayRef>,
) -> Result<(), String> {
    let mut present_bb = BooleanBufferBuilder::new(total_rows);
    let mut any_absent = false;
    for &st in status {
        let p = st != absent_status;
        if !p {
            any_absent = true;
        }
        present_bb.append(p);
    }
    let side_nulls = any_absent.then(|| NullBuffer::new(present_bb.finish()));

    let mut lm_bb = BooleanBufferBuilder::new(total_rows);
    let mut any_lm_null = false;
    for (i, &ms) in last_modified.iter().enumerate() {
        let v = (status[i] != absent_status) && ms != 0;
        if !v {
            any_lm_null = true;
        }
        lm_bb.append(v);
    }
    let lm_nulls = any_lm_null.then(|| NullBuffer::new(lm_bb.finish()));

    let mut etag_bb = BooleanBufferBuilder::new(total_rows);
    let mut any_etag_null = false;
    for i in 0..total_rows {
        let v = (status[i] != absent_status)
            && (etag_parts[i] != 0
                || !md5_is_zero(&etag_md5[i * 16..(i + 1) * 16])
                || zero_md5_rows.is_some_and(|r| r.contains(i)));
        if !v {
            any_etag_null = true;
        }
        etag_bb.append(v);
    }
    let etag_nulls = any_etag_null.then(|| NullBuffer::new(etag_bb.finish()));

    columns.push(Arc::new(UInt64Array::new(
        ScalarBuffer::from(sizes),
        side_nulls.clone(),
    )));
    columns.push(Arc::new(
        TimestampMillisecondArray::new(ScalarBuffer::from(last_modified), lm_nulls)
            .with_timezone("UTC"),
    ));
    columns.push(Arc::new(
        FixedSizeBinaryArray::try_new(16, Buffer::from_vec(etag_md5), etag_nulls)
            .map_err(|e| format!("FixedSizeBinary error: {}", e))?,
    ));
    columns.push(Arc::new(UInt16Array::new(
        ScalarBuffer::from(etag_parts),
        side_nulls,
    )));
    columns.push(etag_other_arr);
    Ok(())
}

fn build_diff_batch_record_batch(
    b: DiffColumnBatch,
    schema: SchemaRef,
) -> Result<RecordBatch, String> {
    let total_rows = b.len();

    let key_offsets_buf = unsafe { OffsetBuffer::new_unchecked(ScalarBuffer::from(b.key_offsets)) };
    let key_arr: ArrayRef = Arc::new(unsafe {
        StringArray::new_unchecked(key_offsets_buf, Buffer::from_vec(b.key_data), None)
    });

    let left_other_arr = build_sparse_string_array_single(b.left_etag_other.as_ref(), total_rows);
    let right_other_arr = build_sparse_string_array_single(b.right_etag_other.as_ref(), total_rows);

    let mut side_columns: Vec<ArrayRef> = Vec::with_capacity(10);
    build_diff_side_columns(
        total_rows,
        &b.status,
        crate::core::DIFF_STATUS_RIGHT_ONLY,
        b.left_size,
        b.left_last_modified,
        b.left_etag_md5,
        b.left_etag_parts,
        b.left_zero_md5_rows.as_ref(),
        left_other_arr,
        &mut side_columns,
    )?;
    build_diff_side_columns(
        total_rows,
        &b.status,
        crate::core::DIFF_STATUS_LEFT_ONLY,
        b.right_size,
        b.right_last_modified,
        b.right_etag_md5,
        b.right_etag_parts,
        b.right_zero_md5_rows.as_ref(),
        right_other_arr,
        &mut side_columns,
    )?;

    let status_keys = UInt8Array::new(ScalarBuffer::from(b.status), None);
    let status_arr: ArrayRef = Arc::new(
        DictionaryArray::<UInt8Type>::try_new(status_keys, Arc::clone(diff_status_dict()))
            .expect("diff status codes fit dictionary"),
    );

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(12);
    columns.push(key_arr);
    columns.push(status_arr);
    columns.extend(side_columns);

    RecordBatch::try_new(schema, columns).map_err(|e| format!("RecordBatch error: {}", e))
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
    factory: parquet::arrow::arrow_writer::ArrowRowGroupWriterFactory,
    out: W,
    schema: SchemaRef,
    next_index: usize,
    in_flight: std::collections::VecDeque<tokio::task::JoinHandle<Result<EncodedRowGroup, String>>>,
    max_in_flight: usize,
    /// Remembered encoded row-group byte size to avoid repeated 0-cap Vec reallocations.
    last_flush_cap: usize,
}

type EncodedRowGroup = Vec<parquet::arrow::arrow_writer::ArrowColumnChunk>;

/// Row groups encoding at once (at most one per core, capped at 16).
const MAX_ROW_GROUPS_IN_FLIGHT: usize = 16;

fn encode_record_batches<I>(
    batches: I,
    mut writers: Vec<parquet::arrow::arrow_writer::ArrowColumnWriter>,
    schema: &Schema,
) -> Result<EncodedRowGroup, String>
where
    I: IntoIterator<Item = Result<RecordBatch, String>>,
{
    let err = |e: parquet::errors::ParquetError| format!("Parquet write error: {}", e);
    for batch in batches {
        let record_batch = batch?;
        let mut writer_idx = 0usize;
        for (field, column) in schema.fields().iter().zip(record_batch.columns()) {
            for leaf in parquet::arrow::arrow_writer::compute_leaves(field, column).map_err(err)? {
                let writer = writers
                    .get_mut(writer_idx)
                    .ok_or("Parquet write error: no column writer")?;
                writer.write(&leaf).map_err(err)?;
                writer_idx += 1;
            }
        }
    }
    let mut chunks = Vec::with_capacity(writers.len());
    for writer in writers {
        chunks.push(writer.close().map_err(err)?);
    }
    Ok(chunks)
}

impl<W: AsyncFileWriter> ParallelRowGroups<W> {
    fn try_new(out: W, schema: SchemaRef, props: WriterProperties) -> Result<Self, String> {
        let writer =
            parquet::arrow::ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), Some(props))
                .and_then(|w| w.into_serialized_writer())
                .map_err(|e| format!("Parquet writer error: {}", e))?;
        let (file, factory) = writer;
        Ok(Self {
            file,
            factory,
            out,
            schema,
            next_index: 0,
            in_flight: std::collections::VecDeque::new(),
            max_in_flight: std::thread::available_parallelism()
                .map_or(1, |n| n.get())
                .clamp(1, MAX_ROW_GROUPS_IN_FLIGHT),
            last_flush_cap: 0,
        })
    }

    async fn encode_list_pages(
        &mut self,
        mut pages: Vec<ObjectPage>,
        layout: Layout,
    ) -> Result<(), String> {
        if self.next_index == 0 {
            self.send().await?;
        }
        while self.in_flight.len() >= self.max_in_flight {
            self.append_oldest().await?;
        }
        let writers = self
            .factory
            .create_column_writers(self.next_index)
            .map_err(|e| format!("Parquet write error: {}", e))?;
        self.next_index += 1;
        let schema = Arc::clone(&self.schema);
        self.in_flight
            .push_back(tokio::task::spawn_blocking(move || {
                // Sort the ~100-256 pages within the row group by first key (<1 us)
                // so DELTA_BYTE_ARRAY + Page Index pruning stay tight even under
                // multi-segment parallel listing.
                if pages.len() > 1 {
                    pages.sort_by(|a, b| a.first_key().cmp(&b.first_key()));
                }
                encode_record_batches(
                    pages
                        .into_iter()
                        .map(|p| build_list_page_record_batch(p, layout, Arc::clone(&schema))),
                    writers,
                    &schema,
                )
            }));
        Ok(())
    }

    async fn encode_diff_batches(&mut self, batches: Vec<DiffColumnBatch>) -> Result<(), String> {
        if self.next_index == 0 {
            self.send().await?;
        }
        while self.in_flight.len() >= self.max_in_flight {
            self.append_oldest().await?;
        }
        let writers = self
            .factory
            .create_column_writers(self.next_index)
            .map_err(|e| format!("Parquet write error: {}", e))?;
        self.next_index += 1;
        let schema = Arc::clone(&self.schema);
        self.in_flight
            .push_back(tokio::task::spawn_blocking(move || {
                encode_record_batches(
                    batches
                        .into_iter()
                        .map(|b| build_diff_batch_record_batch(b, Arc::clone(&schema))),
                    writers,
                    &schema,
                )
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
        self.send().await
    }

    /// Hand the bytes encoded so far to the output, reserving the previous
    /// flush capacity to avoid 0-cap reallocation churn.
    async fn send(&mut self) -> Result<(), String> {
        self.file
            .flush()
            .map_err(|e| format!("Parquet write error: {}", e))?;
        let next_cap = self.last_flush_cap;
        let bytes = std::mem::replace(self.file.inner_mut(), Vec::with_capacity(next_cap));
        if bytes.is_empty() {
            return Ok(());
        }
        if bytes.len() > 64 {
            self.last_flush_cap = bytes.len().next_power_of_two().min(16 * 1024 * 1024);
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
        self.send()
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
        let mut props = WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_2_0)
            .set_encoding(Encoding::PLAIN)
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_compression(compression)
            .set_dictionary_enabled(false)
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
            props = props.set_sorting_columns(Some(vec![parquet::file::metadata::SortingColumn {
                column_idx: 0,
                descending: false,
                nulls_first: false,
            }]));
        }

        // S3 keys are sorted and prefix-heavy: DELTA_BYTE_ARRAY collapses
        // repeated prefixes 5-15x before compression.
        props = props.set_column_encoding(ColumnPath::from("key"), Encoding::DELTA_BYTE_ARRAY);

        // Page Index statistics on key/size/last_modified accelerate DuckDB
        // predicate pushdown (prefix LIKE, size range, date range).
        for column in [
            "key",
            "size",
            "last_modified",
            "left_size",
            "left_last_modified",
            "right_size",
            "right_last_modified",
        ] {
            props = props
                .set_column_statistics_enabled(ColumnPath::from(column), EnabledStatistics::Page);
        }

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

        // 16-byte MD5 digests are uniform cryptographic entropy (65-75% of file
        // bytes): skipping ZSTD cuts Parquet encode CPU 30-50% at ~0% size cost.
        for column in ["etag_md5", "left_etag_md5", "right_etag_md5"] {
            props =
                props.set_column_compression(ColumnPath::from(column), Compression::UNCOMPRESSED);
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
            row_group_size: row_group_size.max(1),
            pending_list: Vec::new(),
            pending_list_rows: 0,
            pending_diff: Vec::new(),
            pending_diff_rows: 0,
        }
    }

    /// Cap how many row groups this writer encodes concurrently (used by
    /// multi-worker list output to bound total memory across workers).
    pub fn with_max_in_flight(mut self, max_in_flight: usize) -> Self {
        self.writer.max_in_flight = max_in_flight.clamp(1, MAX_ROW_GROUPS_IN_FLIGHT);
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

/// Codec names the Parquet writer accepts.
pub const SUPPORTED_COMPRESSION: &[&str] = &[
    "uncompressed",
    "snappy",
    "gzip",
    "lz4",
    "lz4_raw",
    "zstd",
    "brotli",
];

pub fn is_supported_compression(name: &str) -> bool {
    let normalized = name.trim().to_lowercase();
    SUPPORTED_COMPRESSION.contains(&normalized.as_str())
}

pub fn compression_setting_error(name: &str, level: u32) -> Option<String> {
    let normalized = name.trim().to_lowercase();
    if !matches!(normalized.as_str(), "gzip" | "zstd" | "brotli") {
        return None;
    }
    Compression::from_str(&format!("{}({})", normalized, level))
        .err()
        .map(|e| e.to_string())
}

fn parse_compression(name: &str, level: u32) -> Compression {
    let normalized = name.trim().to_lowercase();
    let spec = match normalized.as_str() {
        "gzip" | "zstd" | "brotli" => format!("{}({})", normalized, level),
        "uncompressed" | "snappy" | "lz4" | "lz4_raw" => normalized,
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
    use super::{compression_setting_error, parse_compression};
    use parquet::basic::Compression;

    #[test]
    fn test_parse_compression_gzip_level() {
        assert!(matches!(parse_compression("gzip", 6), Compression::GZIP(_)));
    }

    #[test]
    fn test_parse_compression_snappy_no_level() {
        assert!(matches!(
            parse_compression("snappy", 6),
            Compression::SNAPPY
        ));
    }

    #[test]
    fn test_parse_compression_lz4_raw() {
        assert!(matches!(
            parse_compression("lz4_raw", 1),
            Compression::LZ4_RAW
        ));
    }

    #[test]
    fn test_compression_setting_error_rejects_out_of_range_levels() {
        assert!(compression_setting_error("zstd", 3).is_none());
        assert!(compression_setting_error("zstd", 99).is_some());
        assert!(compression_setting_error("gzip", 11).is_some());
        assert!(compression_setting_error("brotli", 12).is_some());
        assert!(compression_setting_error("snappy", 99).is_none());
    }

    #[test]
    fn test_parse_compression_unknown_falls_back() {
        assert!(matches!(
            parse_compression("unknown", 6),
            Compression::ZSTD(_)
        ));
    }

    #[test]
    fn test_append_preserves_page_hints_custom_storage_class_delete_markers_and_zero_md5() {
        use crate::core::{ObjectPage, ObjectProps};
        use arrow_array::cast::AsArray;
        use arrow_array::types::{TimestampMillisecondType, UInt8Type};
        use arrow_array::{Array, DictionaryArray, FixedSizeBinaryArray};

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

        let schema = super::schema_for(super::Layout::ListVersions);
        let batch =
            super::build_list_page_record_batch(dst, super::Layout::ListVersions, schema).unwrap();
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
