//! Crate-local Arrow 60 (`arrow-array`, `arrow-schema`, `arrow-ipc`) serialization to `VTBARROW` IPC bytes.
//!
//! `oracledb = "=26.0.0-beta.6"` aligns with workspace Arrow 60 (`=60.1.0`). This module serializes
//! `RecordBatch` streams into Arrow IPC stream bytes (`(Vec<u8>, usize)`), which are then framed
//! into 16-byte `VTBARROW` shared-memory segments via `vertebra-db`.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder,
};
use arrow_array::{
    Array, ArrayRef, Decimal128Array, Float64Array, Int8Array, Int16Array, Int32Array, RecordBatch,
};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use tokio::sync::mpsc;
use vertebra_db::arrow_ffi::{ArrowFfiInput, project_record_batch, unpack_dictionary_batch};
use vertebra_db::arrow_shm::next_shm_name;
use vertebra_db::arrow_shm::{
    ArrowIpcDelivery, MAX_INLINE_ARROW_IPC_BYTES, ThresholdArrowBatchWriter,
};
use vertebra_db::civil::format_iso_date_ymd;
use vertebra_db::{
    ArrowStreamSource, BoxFuture, CancelHandle, ChannelArrowStreamSource, TransportError,
    VecArrowStreamSource,
};

use crate::client::OracleBreakHandle;
use crate::errors::{OracleError, OracleErrorKind};
use crate::types::{OracleCellValue, OracleColumn};

/// Normalize an Arrow 60 [`Schema`] by lowercasing field names when `lowercase_column_names` is `true`.
#[must_use]
pub fn normalize_arrow59_schema(schema: &Arc<Schema>, lowercase_column_names: bool) -> Arc<Schema> {
    if !lowercase_column_names {
        return Arc::clone(schema);
    }
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|f| {
            Field::new(
                f.name().to_ascii_lowercase(),
                f.data_type().clone(),
                f.is_nullable(),
            )
            .with_metadata(f.metadata().clone())
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// Serialize a slice of Arrow 60 [`RecordBatch`] values into an Arrow IPC stream `(ipc_bytes, row_count)`.
pub fn batches_to_arrow_ipc(
    batches: &[RecordBatch],
    lowercase_column_names: bool,
) -> Result<(Vec<u8>, usize), OracleError> {
    let norm_schema = batches.first().map_or_else(
        || Arc::new(Schema::empty()),
        |first| normalize_arrow59_schema(&first.schema(), lowercase_column_names),
    );
    let mut writer = StreamWriter::try_new(Vec::new(), &norm_schema)
        .map_err(|e| OracleError::data_error(format!("Arrow 60 StreamWriter init error: {e}")))?;
    let mut total_rows = 0usize;

    for batch in batches {
        let rebound = if lowercase_column_names {
            RecordBatch::try_new(Arc::clone(&norm_schema), batch.columns().to_vec()).map_err(
                |e| OracleError::data_error(format!("Arrow 60 RecordBatch schema error: {e}")),
            )?
        } else {
            batch.clone()
        };
        total_rows = total_rows.saturating_add(rebound.num_rows());
        writer.write(&rebound).map_err(|e| {
            OracleError::data_error(format!("Arrow 60 StreamWriter write error: {e}"))
        })?;
    }

    writer
        .finish()
        .map_err(|e| OracleError::data_error(format!("Arrow 60 StreamWriter finish error: {e}")))?;
    let ipc_bytes = writer
        .into_inner()
        .map_err(|e| OracleError::data_error(format!("Arrow 60 StreamWriter buffer error: {e}")))?;
    Ok((ipc_bytes, total_rows))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ColumnArrowKind {
    Int64,
    Float64,
    Boolean,
    Binary,
    Utf8,
}

fn infer_column_kind(
    col: &OracleColumn,
    rows: &[Vec<OracleCellValue>],
    col_idx: usize,
) -> ColumnArrowKind {
    for row in rows {
        if let Some(cell) = row.get(col_idx) {
            match cell {
                OracleCellValue::Null => continue,
                OracleCellValue::Int(_) => return ColumnArrowKind::Int64,
                OracleCellValue::Float(_) => return ColumnArrowKind::Float64,
                OracleCellValue::Bool(_) => return ColumnArrowKind::Boolean,
                OracleCellValue::Bytes(_) => return ColumnArrowKind::Binary,
                OracleCellValue::Str(_)
                | OracleCellValue::DecimalStr(_)
                | OracleCellValue::Date { .. }
                | OracleCellValue::Timestamp { .. }
                | OracleCellValue::Oson(_)
                | OracleCellValue::Vector(_) => return ColumnArrowKind::Utf8,
            }
        }
    }
    let upper = col.type_name.to_ascii_uppercase();
    if upper == "NUMBER" && col.scale == Some(0) {
        ColumnArrowKind::Int64
    } else if upper == "BINARY_FLOAT" || upper == "BINARY_DOUBLE" || upper == "FLOAT" {
        ColumnArrowKind::Float64
    } else if upper == "BOOLEAN" {
        ColumnArrowKind::Boolean
    } else if upper.contains("RAW") || upper == "BLOB" {
        ColumnArrowKind::Binary
    } else {
        ColumnArrowKind::Utf8
    }
}

fn build_record_batch_chunk(
    schema: &Arc<Schema>,
    kinds: &[ColumnArrowKind],
    chunk: &[Vec<OracleCellValue>],
) -> Result<RecordBatch, OracleError> {
    let num_rows = chunk.len();
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(kinds.len());

    for (col_idx, kind) in kinds.iter().copied().enumerate() {
        let array: ArrayRef = match kind {
            ColumnArrowKind::Int64 => {
                let mut b = Int64Builder::with_capacity(num_rows);
                for row in chunk {
                    match row.get(col_idx).unwrap_or(&OracleCellValue::Null) {
                        OracleCellValue::Null => b.append_null(),
                        OracleCellValue::Int(v) => b.append_value(*v),
                        OracleCellValue::Float(v) => b.append_value(*v as i64),
                        OracleCellValue::Bool(v) => b.append_value(i64::from(*v)),
                        OracleCellValue::DecimalStr(s) | OracleCellValue::Str(s) => {
                            if let Ok(parsed) = s.parse::<i64>() {
                                b.append_value(parsed);
                            } else {
                                b.append_null();
                            }
                        }
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            ColumnArrowKind::Float64 => {
                let mut b = Float64Builder::with_capacity(num_rows);
                for row in chunk {
                    match row.get(col_idx).unwrap_or(&OracleCellValue::Null) {
                        OracleCellValue::Null => b.append_null(),
                        OracleCellValue::Float(v) => b.append_value(*v),
                        OracleCellValue::Int(v) => b.append_value(*v as f64),
                        OracleCellValue::DecimalStr(s) | OracleCellValue::Str(s) => {
                            if let Ok(parsed) = s.parse::<f64>() {
                                b.append_value(parsed);
                            } else {
                                b.append_null();
                            }
                        }
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            ColumnArrowKind::Boolean => {
                let mut b = BooleanBuilder::with_capacity(num_rows);
                for row in chunk {
                    match row.get(col_idx).unwrap_or(&OracleCellValue::Null) {
                        OracleCellValue::Null => b.append_null(),
                        OracleCellValue::Bool(v) => b.append_value(*v),
                        OracleCellValue::Int(v) => b.append_value(*v != 0),
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            ColumnArrowKind::Binary => {
                let mut b = BinaryBuilder::with_capacity(num_rows, num_rows * 16);
                for row in chunk {
                    match row.get(col_idx).unwrap_or(&OracleCellValue::Null) {
                        OracleCellValue::Null => b.append_null(),
                        OracleCellValue::Bytes(bytes) => b.append_value(bytes),
                        OracleCellValue::Str(s) => b.append_value(s.as_bytes()),
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            ColumnArrowKind::Utf8 => {
                let mut b = StringBuilder::with_capacity(num_rows, num_rows * 16);
                for row in chunk {
                    match row.get(col_idx).unwrap_or(&OracleCellValue::Null) {
                        OracleCellValue::Null => b.append_null(),
                        OracleCellValue::Str(s) | OracleCellValue::DecimalStr(s) => {
                            b.append_value(s)
                        }
                        OracleCellValue::Int(v) => b.append_value(v.to_string()),
                        OracleCellValue::Float(v) => b.append_value(v.to_string()),
                        OracleCellValue::Bool(v) => {
                            b.append_value(if *v { "true" } else { "false" })
                        }
                        OracleCellValue::Date { year, month, day } => {
                            b.append_value(
                                format_iso_date_ymd(
                                    i64::from(*year),
                                    u32::from(*month),
                                    u32::from(*day),
                                )
                                .as_str(),
                            );
                        }
                        OracleCellValue::Timestamp {
                            year,
                            month,
                            day,
                            hour,
                            minute,
                            second,
                            nanosecond,
                            ..
                        } => {
                            let micro = nanosecond / 1_000;
                            b.append_value(format!(
                                "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{micro:06}"
                            ));
                        }
                        OracleCellValue::Oson(bytes) | OracleCellValue::Bytes(bytes) => {
                            b.append_value(String::from_utf8_lossy(bytes));
                        }
                        OracleCellValue::Vector(vec_val) => {
                            b.append_value(format!("{vec_val:?}"));
                        }
                    }
                }
                Arc::new(b.finish())
            }
        };
        arrays.push(array);
    }

    RecordBatch::try_new(Arc::clone(schema), arrays)
        .map_err(|e| OracleError::data_error(format!("Arrow 59 RecordBatch build error: {e}")))
}

/// Convert decoded [`OracleColumn`] metadata and [`OracleCellValue`] rows into an Arrow 59 IPC stream.
pub fn rows_to_arrow_ipc(
    columns: &[OracleColumn],
    rows: &[Vec<OracleCellValue>],
    lowercase_column_names: bool,
) -> Result<(Vec<u8>, usize), OracleError> {
    rows_to_arrow_ipc_chunked(columns, rows, lowercase_column_names, 8192)
}

fn resolve_columns_schema_and_kinds(
    columns: &[OracleColumn],
    rows: &[Vec<OracleCellValue>],
    lowercase_column_names: bool,
) -> (SchemaRef, Vec<ColumnArrowKind>) {
    if columns.is_empty() && rows.is_empty() {
        return (Arc::new(Schema::empty()), Vec::new());
    }

    let effective_cols: Vec<OracleColumn> = if !columns.is_empty() {
        columns.to_vec()
    } else if let Some(first) = rows.first() {
        (0..first.len())
            .map(|i| {
                OracleColumn::new(
                    format!("col_{i}"),
                    "VARCHAR2".to_owned(),
                    1,
                    None,
                    None,
                    None,
                    true,
                )
            })
            .collect()
    } else {
        Vec::new()
    };

    let kinds: Vec<ColumnArrowKind> = effective_cols
        .iter()
        .enumerate()
        .map(|(idx, col)| infer_column_kind(col, rows, idx))
        .collect();

    let fields: Vec<Field> = effective_cols
        .iter()
        .zip(kinds.iter())
        .map(|(col, kind)| {
            let dt = match kind {
                ColumnArrowKind::Int64 => DataType::Int64,
                ColumnArrowKind::Float64 => DataType::Float64,
                ColumnArrowKind::Boolean => DataType::Boolean,
                ColumnArrowKind::Binary => DataType::Binary,
                ColumnArrowKind::Utf8 => DataType::Utf8,
            };
            let name = if lowercase_column_names {
                col.name.to_ascii_lowercase()
            } else {
                col.name.clone()
            };
            Field::new(name, dt, col.nullable)
        })
        .collect();

    (Arc::new(Schema::new(fields)), kinds)
}

/// Convert decoded [`OracleColumn`] metadata and [`OracleCellValue`] rows into a chunked Arrow 59 IPC stream.
pub fn rows_to_arrow_ipc_chunked(
    columns: &[OracleColumn],
    rows: &[Vec<OracleCellValue>],
    lowercase_column_names: bool,
    batch_size: usize,
) -> Result<(Vec<u8>, usize), OracleError> {
    if columns.is_empty() && rows.is_empty() {
        return batches_to_arrow_ipc(&[], lowercase_column_names);
    }

    let (schema, kinds) = resolve_columns_schema_and_kinds(columns, rows, lowercase_column_names);
    let chunk_len = batch_size.max(1);
    let mut batches = Vec::new();
    if rows.is_empty() {
        batches.push(build_record_batch_chunk(&schema, &kinds, &[])?);
    } else {
        for chunk in rows.chunks(chunk_len) {
            batches.push(build_record_batch_chunk(&schema, &kinds, chunk)?);
        }
    }

    batches_to_arrow_ipc(&batches, lowercase_column_names)
}

fn int64_field(field: &Field) -> Field {
    Field::new(field.name(), DataType::Int64, field.is_nullable())
        .with_metadata(field.metadata().clone())
}

fn try_promote_column_to_int64(field: &Field, col: &ArrayRef) -> Option<(Field, ArrayRef)> {
    let len = col.len();
    macro_rules! promote_narrow_int {
        ($arr_ty:ty) => {{
            let arr = col.as_any().downcast_ref::<$arr_ty>()?;
            let mut b = Int64Builder::with_capacity(len);
            for i in 0..len {
                if arr.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(i64::from(arr.value(i)));
                }
            }
            Some((int64_field(field), Arc::new(b.finish())))
        }};
    }
    match field.data_type() {
        DataType::Int8 => promote_narrow_int!(Int8Array),
        DataType::Int16 => promote_narrow_int!(Int16Array),
        DataType::Int32 => promote_narrow_int!(Int32Array),
        DataType::Decimal128(_, 0) => {
            let arr = col.as_any().downcast_ref::<Decimal128Array>()?;
            let mut b = Int64Builder::with_capacity(len);
            for i in 0..len {
                if arr.is_null(i) {
                    b.append_null();
                } else {
                    let v = i64::try_from(arr.value(i)).ok()?;
                    b.append_value(v);
                }
            }
            Some((int64_field(field), Arc::new(b.finish())))
        }
        DataType::Float64
            if field
                .metadata()
                .get("oracle.type-name")
                .is_some_and(|t| t.eq_ignore_ascii_case("NUMBER")) =>
        {
            const MAX_SAFE_F64_INT: f64 = 9_007_199_254_740_992.0;
            let arr = col.as_any().downcast_ref::<Float64Array>()?;
            if len == 0 || arr.null_count() == len {
                return None;
            }
            let mut b = Int64Builder::with_capacity(len);
            for i in 0..len {
                if arr.is_null(i) {
                    b.append_null();
                } else {
                    let v = arr.value(i);
                    if !v.is_finite() || v.fract() != 0.0 || v.abs() > MAX_SAFE_F64_INT {
                        return None;
                    }
                    b.append_value(v as i64);
                }
            }
            Some((int64_field(field), Arc::new(b.finish())))
        }
        _ => None,
    }
}

const ARROW_SHM_THRESHOLD_ROWS: usize = 256;

fn resolve_delivery_limits(force_shm: Option<bool>) -> (usize, usize) {
    match force_shm {
        Some(true) => (0, 0),
        Some(false) => (usize::MAX, usize::MAX),
        None => (ARROW_SHM_THRESHOLD_ROWS, MAX_INLINE_ARROW_IPC_BYTES),
    }
}

fn stream_batches_to_delivery(
    norm_schema: &Arc<Schema>,
    batches: &[RecordBatch],
    lowercase_column_names: bool,
    force_shm: Option<bool>,
) -> Result<ArrowIpcDelivery, OracleError> {
    let (threshold_rows, max_inline_bytes) = resolve_delivery_limits(force_shm);
    let shm_name = next_shm_name("/vtb-ora-arrow", '-');
    let mut writer = ThresholdArrowBatchWriter::create_with_max_inline_bytes(
        &shm_name,
        MAX_INLINE_ARROW_IPC_BYTES,
        norm_schema,
        threshold_rows,
        max_inline_bytes,
    )
    .map_err(|e| OracleError::data_error(format!("Arrow 60 delivery writer init error: {e}")))?;

    for batch in batches {
        let rebound = if lowercase_column_names {
            RecordBatch::try_new(Arc::clone(norm_schema), batch.columns().to_vec()).map_err(
                |e| OracleError::data_error(format!("Arrow 60 RecordBatch schema error: {e}")),
            )?
        } else {
            batch.clone()
        };
        writer.write(&rebound).map_err(|e| {
            OracleError::data_error(format!("Arrow 60 StreamWriter write error: {e}"))
        })?;
    }

    writer
        .finish()
        .map_err(|e| OracleError::data_error(format!("Arrow 60 delivery finish error: {e}")))
}

/// Convert decoded [`OracleColumn`] metadata and [`OracleCellValue`] rows directly into an [`ArrowIpcDelivery`].
pub fn rows_to_arrow_delivery(
    columns: &[OracleColumn],
    rows: &[Vec<OracleCellValue>],
    lowercase_column_names: bool,
    batch_size: usize,
    force_shm: Option<bool>,
) -> Result<ArrowIpcDelivery, OracleError> {
    if columns.is_empty() && rows.is_empty() {
        return Ok(ArrowIpcDelivery::Inline {
            ipc_bytes: Vec::new(),
            row_count: 0,
            columns: Vec::new(),
        });
    }

    let (schema, kinds) = resolve_columns_schema_and_kinds(columns, rows, lowercase_column_names);
    let (threshold_rows, max_inline_bytes) = resolve_delivery_limits(force_shm);
    let shm_name = next_shm_name("/vtb-ora-arrow", '-');
    let mut writer = ThresholdArrowBatchWriter::create_with_max_inline_bytes(
        &shm_name,
        MAX_INLINE_ARROW_IPC_BYTES,
        &schema,
        threshold_rows,
        max_inline_bytes,
    )
    .map_err(|e| OracleError::data_error(format!("Arrow 60 delivery writer init error: {e}")))?;

    let chunk_len = batch_size.max(1);
    if rows.is_empty() {
        let batch = build_record_batch_chunk(&schema, &kinds, &[])?;
        writer.write(&batch).map_err(|e| {
            OracleError::data_error(format!("Arrow 60 StreamWriter write error: {e}"))
        })?;
    } else {
        for chunk in rows.chunks(chunk_len) {
            let batch = build_record_batch_chunk(&schema, &kinds, chunk)?;
            writer.write(&batch).map_err(|e| {
                OracleError::data_error(format!("Arrow 60 StreamWriter write error: {e}"))
            })?;
        }
    }

    writer
        .finish()
        .map_err(|e| OracleError::data_error(format!("Arrow 60 delivery finish error: {e}")))
}

fn normalize_oracledb_batch(
    batch: &RecordBatch,
    lowercase_column_names: bool,
) -> Result<(SchemaRef, RecordBatch), OracleError> {
    let orig_schema = batch.schema();
    let mut fields = Vec::with_capacity(orig_schema.fields().len());
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (idx, field_arc) in orig_schema.fields().iter().enumerate() {
        let col = batch.column(idx);
        if let Some((new_field, new_col)) = try_promote_column_to_int64(field_arc.as_ref(), col) {
            fields.push(new_field);
            columns.push(new_col);
        } else {
            fields.push(field_arc.as_ref().clone());
            columns.push(Arc::clone(col));
        }
    }

    let promoted_schema = Arc::new(Schema::new_with_metadata(
        fields,
        orig_schema.metadata().clone(),
    ));
    let delivery_schema = normalize_arrow59_schema(&promoted_schema, lowercase_column_names);
    let norm_batch = RecordBatch::try_new(Arc::clone(&delivery_schema), columns).map_err(|e| {
        OracleError::data_error(format!("Arrow 59 RecordBatch normalize error: {e}"))
    })?;
    Ok((delivery_schema, norm_batch))
}

/// Normalize a native `oracledb` Arrow 59 [`RecordBatch`] and stream directly into an [`ArrowIpcDelivery`].
pub fn oracledb_batch_to_arrow_delivery(
    batch: &RecordBatch,
    lowercase_column_names: bool,
    batch_size: usize,
    force_shm: Option<bool>,
) -> Result<ArrowIpcDelivery, OracleError> {
    let orig_schema = batch.schema();
    if orig_schema.fields().is_empty() && batch.num_rows() == 0 {
        return Ok(ArrowIpcDelivery::Inline {
            ipc_bytes: Vec::new(),
            row_count: 0,
            columns: Vec::new(),
        });
    }

    let mut fields = Vec::with_capacity(orig_schema.fields().len());
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (idx, field_arc) in orig_schema.fields().iter().enumerate() {
        let col = batch.column(idx);
        if let Some((new_field, new_col)) = try_promote_column_to_int64(field_arc.as_ref(), col) {
            fields.push(new_field);
            columns.push(new_col);
        } else {
            fields.push(field_arc.as_ref().clone());
            columns.push(Arc::clone(col));
        }
    }

    let norm_schema = Arc::new(Schema::new_with_metadata(
        fields,
        orig_schema.metadata().clone(),
    ));
    let norm_batch = RecordBatch::try_new(Arc::clone(&norm_schema), columns).map_err(|e| {
        OracleError::data_error(format!("Arrow 59 RecordBatch normalize error: {e}"))
    })?;
    let delivery_schema = normalize_arrow59_schema(&norm_schema, lowercase_column_names);

    let chunk_len = batch_size.max(1);
    let total_rows = norm_batch.num_rows();
    let mut slices = Vec::new();
    if total_rows == 0 {
        slices.push(norm_batch);
    } else {
        let mut offset = 0usize;
        while offset < total_rows {
            let len = (total_rows - offset).min(chunk_len);
            slices.push(norm_batch.slice(offset, len));
            offset += len;
        }
    }

    stream_batches_to_delivery(&delivery_schema, &slices, lowercase_column_names, force_shm)
}

/// Normalize a native `oracledb` Arrow 59 [`RecordBatch`] and serialize into chunked Arrow IPC bytes.
pub fn oracledb_batch_to_arrow_ipc_chunked(
    batch: &RecordBatch,
    lowercase_column_names: bool,
    batch_size: usize,
) -> Result<(Vec<u8>, usize), OracleError> {
    let orig_schema = batch.schema();
    if orig_schema.fields().is_empty() && batch.num_rows() == 0 {
        return batches_to_arrow_ipc(&[], lowercase_column_names);
    }

    let mut fields = Vec::with_capacity(orig_schema.fields().len());
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (idx, field_arc) in orig_schema.fields().iter().enumerate() {
        let col = batch.column(idx);
        if let Some((new_field, new_col)) = try_promote_column_to_int64(field_arc.as_ref(), col) {
            fields.push(new_field);
            columns.push(new_col);
        } else {
            fields.push(field_arc.as_ref().clone());
            columns.push(Arc::clone(col));
        }
    }

    let norm_schema = Arc::new(Schema::new_with_metadata(
        fields,
        orig_schema.metadata().clone(),
    ));
    let norm_batch = RecordBatch::try_new(norm_schema, columns).map_err(|e| {
        OracleError::data_error(format!("Arrow 59 RecordBatch normalize error: {e}"))
    })?;

    let chunk_len = batch_size.max(1);
    let total_rows = norm_batch.num_rows();
    let mut slices = Vec::new();
    if total_rows == 0 {
        slices.push(norm_batch);
    } else {
        let mut offset = 0usize;
        while offset < total_rows {
            let len = (total_rows - offset).min(chunk_len);
            slices.push(norm_batch.slice(offset, len));
            offset += len;
        }
    }

    batches_to_arrow_ipc(&slices, lowercase_column_names)
}

fn validate_oracle_ident_part(part: &str, label: &str) -> Result<(), OracleError> {
    let bytes = part.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return Err(OracleError::Interface(format!(
            "Invalid Oracle {label} identifier `{part}`"
        )));
    }
    if !matches!(bytes[0], b'A'..=b'Z' | b'a'..=b'z' | b'_') {
        return Err(OracleError::Interface(format!(
            "Invalid Oracle {label} identifier `{part}`"
        )));
    }
    if !bytes[1..]
        .iter()
        .all(|b| matches!(b, b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'$' | b'#'))
    {
        return Err(OracleError::Interface(format!(
            "Invalid Oracle {label} identifier `{part}`"
        )));
    }
    Ok(())
}

/// Validate a possibly schema-qualified Oracle table name (`table` or `schema.table`).
pub fn validate_oracle_table_name(table_name: &str) -> Result<(), OracleError> {
    if table_name.is_empty() || table_name.contains('\0') {
        return Err(OracleError::Interface(format!(
            "Invalid Oracle table_name `{table_name}`"
        )));
    }
    let parts: Vec<&str> = table_name.split('.').collect();
    if parts.is_empty() || parts.len() > 2 {
        return Err(OracleError::Interface(format!(
            "Invalid Oracle table_name `{table_name}`"
        )));
    }
    for part in parts {
        validate_oracle_ident_part(part, "table_name")?;
    }
    Ok(())
}

/// Validate an Oracle column identifier.
pub fn validate_oracle_column_name(column_name: &str) -> Result<(), OracleError> {
    validate_oracle_ident_part(column_name, "column_name")
}

/// Build an Oracle `INSERT [/*+ APPEND_VALUES */ ]INTO <table> (<cols>) VALUES (:1, ...)` statement.
pub fn build_oracle_insert_sql(
    table_name: &str,
    columns: &[String],
    direct_path: bool,
) -> Result<String, OracleError> {
    validate_oracle_table_name(table_name)?;
    if columns.is_empty() {
        return Err(OracleError::Interface(
            "Oracle load_from_arrow requires at least one column".to_owned(),
        ));
    }
    for col in columns {
        validate_oracle_column_name(col)?;
    }
    let hint = if direct_path {
        "/*+ APPEND_VALUES */ "
    } else {
        ""
    };
    let col_list = columns.join(", ");
    let mut placeholders = String::with_capacity(columns.len() * 4);
    for idx in 0..columns.len() {
        if idx > 0 {
            placeholders.push_str(", ");
        }
        use std::fmt::Write as _;
        let _ = write!(placeholders, ":{}", idx + 1);
    }
    Ok(format!(
        "INSERT {hint}INTO {table_name} ({col_list}) VALUES ({placeholders})"
    ))
}

/// Decode raw Arrow IPC stream/file bytes or a `VTBARROW` framed buffer into an [`ArrowFfiInput`].
pub fn decode_arrow_ipc_or_vtbarrow(bytes: &[u8]) -> Result<ArrowFfiInput, OracleError> {
    if bytes.is_empty() {
        return Err(OracleError::data_error(
            "Arrow IPC payload is empty".to_owned(),
        ));
    }
    vertebra_db::arrow_ffi::decode_arrow_ipc_or_vtbarrow(bytes).map_err(OracleError::data_error)
}

/// Project `batch` to `column_indices` and unpack dictionary-encoded columns so `oracledb` can bind
/// the resulting [`RecordBatch`] directly via `BindParameters::Arrow`.
pub fn prepare_batch_for_oracledb(
    batch: &RecordBatch,
    column_indices: &[usize],
) -> Result<RecordBatch, OracleError> {
    let projected = project_record_batch(batch, column_indices)
        .map_err(|e| OracleError::data_error(format!("Arrow column projection failed: {e}")))?;
    unpack_dictionary_batch(&projected)
        .map_err(|e| OracleError::data_error(format!("Arrow dictionary unpack failed: {e}")))
}

/// Map an [`OracleError`] onto a canonical [`TransportError`] without panicking.
#[must_use]
pub fn oracle_error_to_transport(err: OracleError) -> TransportError {
    let classified = err.classify();
    match err {
        OracleError::Cancelled(_) => TransportError::Cancelled,
        OracleError::Config(msg)
        | OracleError::Interface(msg)
        | OracleError::InvalidIdentifier(msg) => TransportError::InvalidConfig(msg),
        OracleError::Server { code, message } => {
            if code == 1013 || classified.kind == OracleErrorKind::QueryCancelled {
                TransportError::Cancelled
            } else if matches!(code, 3113 | 3114 | 3135 | 12537) {
                TransportError::Closed
            } else if classified.kind == OracleErrorKind::Data {
                TransportError::InvalidConfig(message)
            } else {
                TransportError::Io(std::io::Error::other(message))
            }
        }
        OracleError::Transport { code, message } => {
            if code == Some(1013) || classified.kind == OracleErrorKind::QueryCancelled {
                TransportError::Cancelled
            } else if matches!(code, Some(3113 | 3114 | 3135 | 12537))
                || message.to_ascii_lowercase().contains("closed")
                || message.to_ascii_lowercase().contains("eof")
            {
                TransportError::Closed
            } else {
                TransportError::Io(std::io::Error::other(message))
            }
        }
        OracleError::PoolExhausted(msg) | OracleError::Auth(msg) => {
            TransportError::Io(std::io::Error::other(msg))
        }
    }
}

impl CancelHandle for OracleBreakHandle {
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
        self.break_execution();
        Box::pin(async { Ok(()) })
    }
}

/// [`CancelHandle`] adapter wrapping [`OracleBreakHandle`] for out-of-band Oracle statement break.
#[derive(Clone)]
pub struct OracleCancelHandle {
    break_handle: Arc<OracleBreakHandle>,
}

impl std::fmt::Debug for OracleCancelHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OracleCancelHandle")
            .field("is_cancelled", &self.break_handle.is_cancelled())
            .finish()
    }
}

impl OracleCancelHandle {
    /// Wrap an [`OracleBreakHandle`] as an [`OracleCancelHandle`].
    #[must_use]
    pub fn new(break_handle: Arc<OracleBreakHandle>) -> Self {
        Self { break_handle }
    }

    /// Borrow the underlying [`OracleBreakHandle`].
    #[must_use]
    pub fn break_handle(&self) -> &Arc<OracleBreakHandle> {
        &self.break_handle
    }
}

impl CancelHandle for OracleCancelHandle {
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
        self.break_handle.break_execution();
        Box::pin(async { Ok(()) })
    }
}

enum OracleArrowStreamInner {
    Channel(ChannelArrowStreamSource),
    ChunkedRows {
        kinds: Vec<ColumnArrowKind>,
        rows: Vec<Vec<OracleCellValue>>,
        offset: usize,
        batch_size: usize,
        break_handle: Option<Arc<OracleBreakHandle>>,
        exhausted: bool,
    },
    Batches(VecArrowStreamSource),
}

/// Pure-Rust [`ArrowStreamSource`] streaming chunked Arrow [`RecordBatch`]es for Oracle 26ai.
pub struct OracleArrowStream {
    schema: SchemaRef,
    cancel: Option<Arc<dyn CancelHandle>>,
    inner: OracleArrowStreamInner,
}

impl std::fmt::Debug for OracleArrowStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match &self.inner {
            OracleArrowStreamInner::Channel(_) => "channel",
            OracleArrowStreamInner::ChunkedRows { .. } => "chunked_rows",
            OracleArrowStreamInner::Batches(_) => "batches",
        };
        f.debug_struct("OracleArrowStream")
            .field("kind", &kind)
            .field("columns", &self.schema.fields().len())
            .field("has_cancel", &self.cancel.is_some())
            .finish()
    }
}

impl OracleArrowStream {
    /// Create a bounded-channel [`OracleArrowStream`] paired with an optional [`CancelHandle`].
    #[must_use]
    pub fn from_channel(
        schema: SchemaRef,
        rx: mpsc::Receiver<Result<RecordBatch, TransportError>>,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        let source = ChannelArrowStreamSource::new(Arc::clone(&schema), rx, None);
        Self {
            schema,
            cancel,
            inner: OracleArrowStreamInner::Channel(source),
        }
    }

    /// Create an [`OracleArrowStream`] over pre-built [`RecordBatch`]es, preserving `schema()`
    /// even when `batches` is empty.
    #[must_use]
    pub fn from_batches(
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        let source = VecArrowStreamSource::new(Arc::clone(&schema), batches);
        Self {
            schema,
            cancel,
            inner: OracleArrowStreamInner::Batches(source),
        }
    }

    /// Create an incrementally chunked [`OracleArrowStream`] from decoded Oracle `columns` and
    /// `rows`, optionally paired with an [`OracleBreakHandle`].
    #[must_use]
    pub fn from_rows(
        columns: &[OracleColumn],
        rows: Vec<Vec<OracleCellValue>>,
        lowercase_column_names: bool,
        batch_size: usize,
        break_handle: Option<Arc<OracleBreakHandle>>,
    ) -> Self {
        let (schema, kinds) =
            resolve_columns_schema_and_kinds(columns, &rows, lowercase_column_names);
        let cancel = break_handle
            .as_ref()
            .map(|bh| Arc::new(OracleCancelHandle::new(Arc::clone(bh))) as Arc<dyn CancelHandle>);
        Self {
            schema,
            cancel,
            inner: OracleArrowStreamInner::ChunkedRows {
                kinds,
                rows,
                offset: 0,
                batch_size: batch_size.max(1),
                break_handle,
                exhausted: false,
            },
        }
    }

    /// Normalize a native `oracledb` [`RecordBatch`] and slice it into bounded `batch_size` chunks,
    /// preserving the normalized schema when `batch` has zero rows.
    pub fn from_oracledb_batch(
        batch: &RecordBatch,
        lowercase_column_names: bool,
        batch_size: usize,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Result<Self, OracleError> {
        let (delivery_schema, norm_batch) =
            normalize_oracledb_batch(batch, lowercase_column_names)?;
        let chunk_len = batch_size.max(1);
        let total_rows = norm_batch.num_rows();
        let mut slices = Vec::new();
        let mut offset = 0usize;
        while offset < total_rows {
            let len = (total_rows - offset).min(chunk_len);
            slices.push(norm_batch.slice(offset, len));
            offset += len;
        }
        Ok(Self::from_batches(delivery_schema, slices, cancel))
    }

    /// Attach or replace the stream's out-of-band [`CancelHandle`].
    #[must_use]
    pub fn with_cancel(mut self, cancel: Arc<dyn CancelHandle>) -> Self {
        self.cancel = Some(cancel);
        self
    }
}

impl ArrowStreamSource for OracleArrowStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn poll_next_batch(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        let schema = Arc::clone(&self.schema);
        match &mut self.inner {
            OracleArrowStreamInner::Channel(source) => Pin::new(source).poll_next_batch(cx),
            OracleArrowStreamInner::Batches(source) => Pin::new(source).poll_next_batch(cx),
            OracleArrowStreamInner::ChunkedRows {
                kinds,
                rows,
                offset,
                batch_size,
                break_handle,
                exhausted,
            } => {
                if *exhausted {
                    return Poll::Ready(None);
                }
                if break_handle.as_ref().is_some_and(|bh| bh.is_cancelled()) {
                    *exhausted = true;
                    return Poll::Ready(Some(Err(TransportError::Cancelled)));
                }
                if *offset >= rows.len() {
                    *exhausted = true;
                    return Poll::Ready(None);
                }
                let end = (*offset).saturating_add(*batch_size).min(rows.len());
                let chunk = &rows[*offset..end];
                *offset = end;
                if *offset >= rows.len() {
                    *exhausted = true;
                }
                match build_record_batch_chunk(&schema, kinds, chunk) {
                    Ok(batch) => Poll::Ready(Some(Ok(batch))),
                    Err(err) => {
                        *exhausted = true;
                        Poll::Ready(Some(Err(oracle_error_to_transport(err))))
                    }
                }
            }
        }
    }

    fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        self.cancel.as_ref().map(Arc::clone)
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::types::Int32Type;
    use arrow_array::{DictionaryArray, Int64Array, StringArray};

    use super::*;

    #[test]
    fn test_rows_to_arrow_ipc_and_schema_lowercase_normalization() {
        let cols = vec![
            OracleColumn::new(
                "ID".to_owned(),
                "NUMBER".to_owned(),
                2,
                Some(22),
                Some(10),
                Some(0),
                false,
            ),
            OracleColumn::new(
                "NAME".to_owned(),
                "VARCHAR2".to_owned(),
                1,
                Some(64),
                None,
                None,
                true,
            ),
        ];
        let rows = vec![
            vec![
                OracleCellValue::Int(1),
                OracleCellValue::Str("Ada".to_owned()),
            ],
            vec![
                OracleCellValue::Int(2),
                OracleCellValue::Str("Grace".to_owned()),
            ],
        ];
        let (ipc_bytes, row_count) = rows_to_arrow_ipc(&cols, &rows, true).expect("arrow ipc");
        assert_eq!(row_count, 2);
        assert!(!ipc_bytes.is_empty());
    }

    #[test]
    fn test_build_oracle_insert_sql_and_identifier_validation() {
        let cols = vec!["id".to_owned(), "name".to_owned()];
        assert_eq!(
            build_oracle_insert_sql("hr.items", &cols, true).expect("direct path sql"),
            "INSERT /*+ APPEND_VALUES */ INTO hr.items (id, name) VALUES (:1, :2)"
        );
        assert_eq!(
            build_oracle_insert_sql("items", &cols, false).expect("standard sql"),
            "INSERT INTO items (id, name) VALUES (:1, :2)"
        );
        assert!(build_oracle_insert_sql("bad;table", &cols, false).is_err());
        assert!(build_oracle_insert_sql("items", &["bad;col".to_owned()], false).is_err());
    }

    #[test]
    fn test_decode_ipc_and_prepare_dictionary_batch_for_oracledb() {
        let dict: DictionaryArray<Int32Type> =
            vec![Some("alpha"), None, Some("beta"), Some("alpha")]
                .into_iter()
                .collect();
        let ids = Int64Array::from(vec![10, 20, 30, 40]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tag", dict.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(dict)])
            .expect("record batch");

        let prepared = prepare_batch_for_oracledb(&batch, &[1, 0]).expect("prepared");
        assert_eq!(prepared.schema().field(0).name(), "tag");
        assert_eq!(prepared.schema().field(0).data_type(), &DataType::Utf8);
        assert_eq!(prepared.schema().field(1).name(), "id");
        let tags = prepared
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("unpacked utf8");
        assert_eq!(tags.value(0), "alpha");
        assert!(tags.is_null(1));
        assert_eq!(tags.value(2), "beta");
        assert_eq!(tags.value(3), "alpha");

        let (ipc_bytes, _) = batches_to_arrow_ipc(&[prepared], false).expect("ipc");
        let mut decoded = decode_arrow_ipc_or_vtbarrow(&ipc_bytes).expect("decode ipc");
        let decoded_batch = decoded.next().expect("batch").expect("ok");
        assert_eq!(decoded_batch.num_rows(), 4);
        assert_eq!(decoded_batch.num_columns(), 2);

        let empty_err = decode_arrow_ipc_or_vtbarrow(b"").expect_err("empty payload");
        assert!(empty_err.to_string().contains("Arrow IPC payload is empty"));
    }

    fn assert_oracle_stream_send_unpin<T: ArrowStreamSource + Send + Unpin>() {}

    #[tokio::test]
    async fn oracle_arrow_stream_chunked_rows_zero_row_and_break_cancel() {
        use vertebra_db::ArrowStreamSourceExt;

        assert_oracle_stream_send_unpin::<OracleArrowStream>();

        let cols = vec![
            OracleColumn::new(
                "ID".to_owned(),
                "NUMBER".to_owned(),
                2,
                Some(22),
                Some(10),
                Some(0),
                false,
            ),
            OracleColumn::new(
                "NAME".to_owned(),
                "VARCHAR2".to_owned(),
                1,
                Some(64),
                None,
                None,
                true,
            ),
        ];
        let rows = vec![
            vec![
                OracleCellValue::Int(1),
                OracleCellValue::Str("Ada".to_owned()),
            ],
            vec![OracleCellValue::Int(2), OracleCellValue::Null],
            vec![
                OracleCellValue::Int(3),
                OracleCellValue::Str("Grace".to_owned()),
            ],
        ];

        let mut stream = OracleArrowStream::from_rows(&cols, rows.clone(), true, 2, None);
        let schema = stream.schema();
        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).name(), "name");
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);

        let b1 = stream.next_batch().await.expect("batch 1").expect("ok");
        assert_eq!(b1.num_rows(), 2);
        let b2 = stream.next_batch().await.expect("batch 2").expect("ok");
        assert_eq!(b2.num_rows(), 1);
        assert!(stream.next_batch().await.is_none());
        assert!(stream.next_batch().await.is_none());

        // Zero-row stream preserves declared schema.
        let mut empty_stream = OracleArrowStream::from_rows(&cols, Vec::new(), true, 4, None);
        assert_eq!(empty_stream.schema(), schema);
        assert!(empty_stream.next_batch().await.is_none());
        assert_eq!(empty_stream.schema(), schema);

        // Armed OracleBreakHandle wired through CancelHandle stops iteration with Cancelled.
        let break_handle = Arc::new(OracleBreakHandle::new());
        break_handle.begin_operation();
        let mut cancel_stream =
            OracleArrowStream::from_rows(&cols, rows, true, 1, Some(Arc::clone(&break_handle)));
        let first = cancel_stream.next_batch().await.unwrap().unwrap();
        assert_eq!(first.num_rows(), 1);
        cancel_stream
            .cancel_handle()
            .expect("cancel handle")
            .cancel()
            .await
            .expect("cancel ok");
        assert!(break_handle.is_cancelled());
        let cancel_err = cancel_stream.next_batch().await.unwrap().unwrap_err();
        assert!(matches!(cancel_err, TransportError::Cancelled));
        assert_eq!(cancel_err.sqlstate(), Some("57014"));
        assert!(cancel_stream.next_batch().await.is_none());
    }

    #[tokio::test]
    async fn oracle_arrow_stream_channel_and_error_mapping() {
        use vertebra_db::ArrowStreamSourceExt;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![7, 8]))],
        )
        .unwrap();

        let break_handle: Arc<dyn CancelHandle> = Arc::new(OracleBreakHandle::new());
        let (tx, rx) = mpsc::channel(2);
        tx.send(Ok(batch)).await.unwrap();
        tx.send(Err(oracle_error_to_transport(OracleError::Server {
            code: 1013,
            message: "ORA-01013: user requested cancel".to_owned(),
        })))
        .await
        .unwrap();
        drop(tx);

        let mut stream: Box<dyn ArrowStreamSource> = Box::new(OracleArrowStream::from_channel(
            Arc::clone(&schema),
            rx,
            Some(break_handle),
        ));
        assert_eq!(stream.schema(), schema);
        assert!(stream.cancel_handle().is_some());
        assert_eq!(stream.next_batch().await.unwrap().unwrap().num_rows(), 2);
        assert!(matches!(
            stream.next_batch().await.unwrap().unwrap_err(),
            TransportError::Cancelled
        ));
        assert!(stream.next_batch().await.is_none());

        assert!(matches!(
            oracle_error_to_transport(OracleError::Cancelled("aborted".to_owned())),
            TransportError::Cancelled
        ));
        assert!(matches!(
            oracle_error_to_transport(OracleError::Server {
                code: 3113,
                message: "ORA-03113: end-of-file on communication channel".to_owned(),
            }),
            TransportError::Closed
        ));
        assert!(matches!(
            oracle_error_to_transport(OracleError::Transport {
                code: None,
                message: "connection reset".to_owned(),
            }),
            TransportError::Io(_)
        ));
        assert!(matches!(
            oracle_error_to_transport(OracleError::data_error("schema mismatch")),
            TransportError::InvalidConfig(_)
        ));
        assert!(matches!(
            oracle_error_to_transport(OracleError::Config("bad dsn".to_owned())),
            TransportError::InvalidConfig(_)
        ));
    }
}
