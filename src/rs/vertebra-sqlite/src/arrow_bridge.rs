//! Zero-copy VTBARROW shared-memory Arrow IPC streaming and bulk Arrow table ingestion.

use std::fmt::Write as _;
use std::io::Cursor;
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder,
};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Date64Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
    Decimal128Array, FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, RecordBatch, StringArray,
    StringViewArray, Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
    Time64NanosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_ipc::reader::{FileReader, StreamReader};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use rusqlite::types::ValueRef;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_ffi::{ArrowFfiInput, resolve_column_indices};
use vertebra_db::arrow_shm::{
    SHM_ARROW_MAGIC, ShmArrowFrameHeader, write_shm_arrow_region_unregistered,
};
use vertebra_db::py_broker::next_shm_name;

use crate::errors::SqliteClientError;
use crate::value::{BoundParams, SqliteValue};

/// Payload representation of an Arrow query result set.
#[derive(Clone, Debug)]
pub enum ArrowResultPayload {
    /// Zero-copy `VTBARROW` shared-memory region.
    Shm {
        shm_name: String,
        byte_len: usize,
        row_count: usize,
        region: Arc<ShmRegion>,
    },
    /// Inline IPC bytes fallback for small or empty payloads.
    Inline {
        ipc_bytes: Vec<u8>,
        row_count: usize,
        columns: Vec<String>,
    },
}

enum ColumnBuilder {
    Int64(Int64Builder),
    Float64(Float64Builder),
    Boolean(BooleanBuilder),
    Utf8(StringBuilder),
    Binary(BinaryBuilder),
}

impl ColumnBuilder {
    fn new(data_type: &DataType, capacity: usize) -> Self {
        match data_type {
            DataType::Int64 => Self::Int64(Int64Builder::with_capacity(capacity)),
            DataType::Float64 => Self::Float64(Float64Builder::with_capacity(capacity)),
            DataType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(capacity)),
            DataType::Binary => Self::Binary(BinaryBuilder::with_capacity(capacity, capacity * 32)),
            _ => Self::Utf8(StringBuilder::with_capacity(capacity, capacity * 32)),
        }
    }

    fn append_value_ref(&mut self, val: ValueRef<'_>) -> Result<(), SqliteClientError> {
        match self {
            Self::Int64(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Integer(i) => b.append_value(i),
                ValueRef::Real(r) => b.append_value(r as i64),
                ValueRef::Text(t) => {
                    let s = std::str::from_utf8(t).map_err(|e| SqliteClientError::Data {
                        message: format!("invalid UTF-8 for integer: {e}"),
                        code: None,
                        sqlstate: Some("22000"),
                    })?;
                    let i: i64 = s.trim().parse().map_err(|e| SqliteClientError::Data {
                        message: format!("failed to parse integer `{s}`: {e}"),
                        code: None,
                        sqlstate: Some("22000"),
                    })?;
                    b.append_value(i);
                }
                ValueRef::Blob(_) => b.append_null(),
            },
            Self::Float64(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Integer(i) => b.append_value(i as f64),
                ValueRef::Real(r) => b.append_value(r),
                ValueRef::Text(t) => {
                    let s = std::str::from_utf8(t).map_err(|e| SqliteClientError::Data {
                        message: format!("invalid UTF-8 for float: {e}"),
                        code: None,
                        sqlstate: Some("22000"),
                    })?;
                    let f: f64 = s.trim().parse().map_err(|e| SqliteClientError::Data {
                        message: format!("failed to parse float `{s}`: {e}"),
                        code: None,
                        sqlstate: Some("22000"),
                    })?;
                    b.append_value(f);
                }
                ValueRef::Blob(_) => b.append_null(),
            },
            Self::Boolean(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Integer(i) => b.append_value(i != 0),
                ValueRef::Real(r) => b.append_value(r != 0.0),
                ValueRef::Text(t) => {
                    let s = std::str::from_utf8(t).map_err(|e| SqliteClientError::Data {
                        message: format!("invalid UTF-8 for boolean: {e}"),
                        code: None,
                        sqlstate: Some("22000"),
                    })?;
                    b.append_value(s.eq_ignore_ascii_case("true") || s == "1");
                }
                ValueRef::Blob(_) => b.append_null(),
            },
            Self::Utf8(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Integer(i) => b.append_value(i.to_string()),
                ValueRef::Real(r) => b.append_value(r.to_string()),
                ValueRef::Text(t) => {
                    let s = std::str::from_utf8(t).map_err(|e| SqliteClientError::Data {
                        message: format!("invalid UTF-8 for text: {e}"),
                        code: None,
                        sqlstate: Some("22000"),
                    })?;
                    b.append_value(s);
                }
                ValueRef::Blob(bytes) => {
                    b.append_value(String::from_utf8_lossy(bytes));
                }
            },
            Self::Binary(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Blob(bytes) => b.append_value(bytes),
                ValueRef::Text(t) => b.append_value(t),
                ValueRef::Integer(i) => b.append_value(i.to_le_bytes()),
                ValueRef::Real(r) => b.append_value(r.to_le_bytes()),
            },
        }
        Ok(())
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Int64(b) => Arc::new(b.finish()),
            Self::Float64(b) => Arc::new(b.finish()),
            Self::Boolean(b) => Arc::new(b.finish()),
            Self::Utf8(b) => Arc::new(b.finish()),
            Self::Binary(b) => Arc::new(b.finish()),
        }
    }
}

fn infer_decl_data_type(decl_type: Option<&str>) -> Option<DataType> {
    let decl = decl_type?;
    let upper = decl.to_ascii_uppercase();
    if upper.contains("BOOL") {
        return Some(DataType::Boolean);
    }
    if upper.contains("INT") {
        return Some(DataType::Int64);
    }
    if upper.contains("REAL") || upper.contains("FLOA") || upper.contains("DOUB") {
        return Some(DataType::Float64);
    }
    if upper.contains("BLOB") || upper.contains("BINARY") || upper.contains("JSONB") {
        return Some(DataType::Binary);
    }
    if upper.contains("CHAR")
        || upper.contains("CLOB")
        || upper.contains("TEXT")
        || upper.contains("STR")
    {
        return Some(DataType::Utf8);
    }
    None
}

fn infer_value_data_type(val: ValueRef<'_>) -> Option<DataType> {
    match val {
        ValueRef::Null => None,
        ValueRef::Integer(_) => Some(DataType::Int64),
        ValueRef::Real(_) => Some(DataType::Float64),
        ValueRef::Text(_) => Some(DataType::Utf8),
        ValueRef::Blob(_) => Some(DataType::Binary),
    }
}

/// Execute a query and stream its results into a `VTBARROW` shared-memory region.
pub fn execute_select_to_arrow(
    conn: &rusqlite::Connection,
    sql: &str,
    params: &BoundParams,
    batch_size: usize,
) -> Result<ArrowResultPayload, SqliteClientError> {
    let mut stmt = conn
        .prepare(sql)
        .map_err(SqliteClientError::from_rusqlite)?;
    params.bind_to_stmt(&mut stmt)?;

    let col_meta: Vec<(String, Option<DataType>)> = stmt
        .columns()
        .map(|col| {
            (
                col.name().to_string(),
                infer_decl_data_type(col.decl_type()),
            )
        })
        .collect();
    let col_count = col_meta.len();
    let target_batch_size = if batch_size == 0 { 8192 } else { batch_size };

    let mut rows = stmt.raw_query();
    let mut ipc_buffer = Vec::new();
    let mut total_rows = 0;
    let mut current_batch_len = 0;

    let (schema, mut stream_writer, mut builders) =
        if let Some(row) = rows.next().map_err(SqliteClientError::from_rusqlite)? {
            let mut fields = Vec::with_capacity(col_count);
            for (idx, (name, decl_dt)) in col_meta.iter().enumerate() {
                let dt = if let Some(dt) = decl_dt {
                    dt.clone()
                } else {
                    let val_ref = row.get_ref(idx).map_err(SqliteClientError::from_rusqlite)?;
                    infer_value_data_type(val_ref).unwrap_or(DataType::Utf8)
                };
                fields.push(Field::new(name.clone(), dt, true));
            }
            let schema: SchemaRef = Arc::new(Schema::new(fields));
            let writer = StreamWriter::try_new(&mut ipc_buffer, &schema).map_err(|e| {
                SqliteClientError::ShmArrow(format!(
                    "failed to initialize Arrow IPC stream writer: {e}"
                ))
            })?;
            let mut builders: Vec<ColumnBuilder> = schema
                .fields()
                .iter()
                .map(|f| ColumnBuilder::new(f.data_type(), target_batch_size))
                .collect();
            for (idx, builder) in builders.iter_mut().enumerate().take(col_count) {
                let val_ref = row.get_ref(idx).map_err(SqliteClientError::from_rusqlite)?;
                builder.append_value_ref(val_ref)?;
            }
            total_rows = 1;
            current_batch_len = 1;
            (schema, writer, builders)
        } else {
            let fields: Vec<Field> = col_meta
                .into_iter()
                .map(|(name, decl_dt)| Field::new(name, decl_dt.unwrap_or(DataType::Utf8), true))
                .collect();
            let schema: SchemaRef = Arc::new(Schema::new(fields));
            let writer = StreamWriter::try_new(&mut ipc_buffer, &schema).map_err(|e| {
                SqliteClientError::ShmArrow(format!(
                    "failed to initialize Arrow IPC stream writer: {e}"
                ))
            })?;
            (schema, writer, Vec::new())
        };

    if current_batch_len >= target_batch_size && current_batch_len > 0 {
        let arrays: Vec<ArrayRef> = builders.iter_mut().map(ColumnBuilder::finish).collect();
        let batch = RecordBatch::try_new(Arc::clone(&schema), arrays).map_err(|e| {
            SqliteClientError::ShmArrow(format!("failed to construct RecordBatch: {e}"))
        })?;
        stream_writer.write(&batch).map_err(|e| {
            SqliteClientError::ShmArrow(format!("failed to write Arrow RecordBatch: {e}"))
        })?;
        current_batch_len = 0;
        builders = schema
            .fields()
            .iter()
            .map(|f| ColumnBuilder::new(f.data_type(), target_batch_size))
            .collect();
    }

    while let Some(row) = rows.next().map_err(SqliteClientError::from_rusqlite)? {
        for (idx, builder) in builders.iter_mut().enumerate().take(col_count) {
            let val_ref = row.get_ref(idx).map_err(SqliteClientError::from_rusqlite)?;
            builder.append_value_ref(val_ref)?;
        }
        total_rows += 1;
        current_batch_len += 1;

        if current_batch_len >= target_batch_size {
            let arrays: Vec<ArrayRef> = builders.iter_mut().map(ColumnBuilder::finish).collect();
            let batch = RecordBatch::try_new(Arc::clone(&schema), arrays).map_err(|e| {
                SqliteClientError::ShmArrow(format!("failed to construct RecordBatch: {e}"))
            })?;
            stream_writer.write(&batch).map_err(|e| {
                SqliteClientError::ShmArrow(format!("failed to write Arrow RecordBatch: {e}"))
            })?;
            current_batch_len = 0;
            builders = schema
                .fields()
                .iter()
                .map(|f| ColumnBuilder::new(f.data_type(), target_batch_size))
                .collect();
        }
    }

    if current_batch_len > 0 {
        let arrays: Vec<ArrayRef> = builders.iter_mut().map(ColumnBuilder::finish).collect();
        let batch = RecordBatch::try_new(Arc::clone(&schema), arrays).map_err(|e| {
            SqliteClientError::ShmArrow(format!("failed to construct RecordBatch: {e}"))
        })?;
        stream_writer.write(&batch).map_err(|e| {
            SqliteClientError::ShmArrow(format!("failed to write Arrow RecordBatch: {e}"))
        })?;
    } else if total_rows == 0 {
        let empty_batch = RecordBatch::new_empty(Arc::clone(&schema));
        stream_writer.write(&empty_batch).map_err(|e| {
            SqliteClientError::ShmArrow(format!("failed to write empty Arrow RecordBatch: {e}"))
        })?;
    }

    stream_writer.finish().map_err(|e| {
        SqliteClientError::ShmArrow(format!("failed to finalize Arrow IPC stream: {e}"))
    })?;

    let shm_name = next_shm_name("/vtb_sqlite", '_');
    let (norm_name, byte_len, region) = write_shm_arrow_region_unregistered(&shm_name, &ipc_buffer)
        .map_err(SqliteClientError::ShmArrow)?;

    Ok(ArrowResultPayload::Shm {
        shm_name: norm_name,
        byte_len,
        row_count: total_rows,
        region,
    })
}

#[inline]
fn civil_from_days(z: i32) -> (i32, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u32;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i32) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    (year, m, d)
}

fn format_date_days(days: i32, buf: &mut String) {
    buf.clear();
    let (y, m, d) = civil_from_days(days);
    let _ = write!(buf, "{y:04}-{m:02}-{d:02}");
}

fn format_timestamp_micros(total_us: i64, buf: &mut String) {
    buf.clear();
    let secs = total_us.div_euclid(1_000_000);
    let us = total_us.rem_euclid(1_000_000) as u32;
    let days = secs.div_euclid(86_400) as i32;
    let rem_secs = secs.rem_euclid(86_400) as u32;
    let hh = rem_secs / 3_600;
    let mm = (rem_secs % 3_600) / 60;
    let ss = rem_secs % 60;
    let (y, m, d) = civil_from_days(days);
    if us == 0 {
        let _ = write!(buf, "{y:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}");
    } else {
        let _ = write!(buf, "{y:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}.{us:06}");
    }
}

fn format_time_micros(total_us: i64, buf: &mut String) {
    buf.clear();
    let rem_day = total_us.rem_euclid(86_400_000_000);
    let hh = rem_day / 3_600_000_000;
    let mm = (rem_day % 3_600_000_000) / 60_000_000;
    let ss = (rem_day % 60_000_000) / 1_000_000;
    let us = rem_day % 1_000_000;
    if us == 0 {
        let _ = write!(buf, "{hh:02}:{mm:02}:{ss:02}");
    } else {
        let _ = write!(buf, "{hh:02}:{mm:02}:{ss:02}.{us:06}");
    }
}

fn format_decimal128_into(val: i128, scale: i8, buf: &mut String) {
    buf.clear();
    if scale <= 0 {
        let _ = write!(buf, "{val}");
        if scale < 0 {
            for _ in 0..scale.unsigned_abs() {
                buf.push('0');
            }
        }
        return;
    }
    let scale_u = scale as u32;
    let factor = 10_u128.pow(scale_u);
    let abs = val.unsigned_abs();
    let int_part = abs / factor;
    let frac_part = abs % factor;
    if val < 0 {
        buf.push('-');
    }
    let _ = write!(buf, "{int_part}");
    if frac_part != 0 {
        buf.push('.');
        let start = buf.len();
        let _ = write!(buf, "{frac_part:0width$}", width = scale_u as usize);
        while buf.len() > start && buf.as_bytes()[buf.len() - 1] == b'0' {
            buf.pop();
        }
    }
}

/// Per-column typed Arrow array binder bound once per [`RecordBatch`] so inner row loops bind
/// directly to `rusqlite::Statement::raw_bind_parameter` with zero per-cell downcasting.
enum SqliteColumnBinder<'a> {
    Null,
    Boolean(&'a BooleanArray),
    Int8(&'a Int8Array),
    Int16(&'a Int16Array),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    UInt8(&'a UInt8Array),
    UInt16(&'a UInt16Array),
    UInt32(&'a UInt32Array),
    UInt64(&'a UInt64Array),
    Float32(&'a Float32Array),
    Float64(&'a Float64Array),
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
    Binary(&'a BinaryArray),
    LargeBinary(&'a LargeBinaryArray),
    BinaryView(&'a BinaryViewArray),
    FixedSizeBinary(&'a FixedSizeBinaryArray),
    Date32(&'a Date32Array),
    Date64(&'a Date64Array),
    Time32Second(&'a Time32SecondArray),
    Time32Millisecond(&'a Time32MillisecondArray),
    Time64Microsecond(&'a Time64MicrosecondArray),
    Time64Nanosecond(&'a Time64NanosecondArray),
    TimestampSecond(&'a TimestampSecondArray),
    TimestampMillisecond(&'a TimestampMillisecondArray),
    TimestampMicrosecond(&'a TimestampMicrosecondArray),
    TimestampNanosecond(&'a TimestampNanosecondArray),
    Decimal128(&'a Decimal128Array, i8),
}

impl<'a> SqliteColumnBinder<'a> {
    fn bind(col: &'a dyn Array) -> Self {
        match col.data_type() {
            DataType::Boolean => Self::Boolean(col.as_boolean()),
            DataType::Int8 => Self::Int8(col.as_primitive::<Int8Type>()),
            DataType::Int16 => Self::Int16(col.as_primitive::<Int16Type>()),
            DataType::Int32 => Self::Int32(col.as_primitive::<Int32Type>()),
            DataType::Int64 => Self::Int64(col.as_primitive::<Int64Type>()),
            DataType::UInt8 => Self::UInt8(col.as_primitive::<UInt8Type>()),
            DataType::UInt16 => Self::UInt16(col.as_primitive::<UInt16Type>()),
            DataType::UInt32 => Self::UInt32(col.as_primitive::<UInt32Type>()),
            DataType::UInt64 => Self::UInt64(col.as_primitive::<UInt64Type>()),
            DataType::Float32 => Self::Float32(col.as_primitive::<Float32Type>()),
            DataType::Float64 => Self::Float64(col.as_primitive::<Float64Type>()),
            DataType::Utf8 => Self::Utf8(col.as_string::<i32>()),
            DataType::LargeUtf8 => Self::LargeUtf8(col.as_string::<i64>()),
            DataType::Utf8View => Self::Utf8View(col.as_string_view()),
            DataType::Binary => Self::Binary(col.as_binary::<i32>()),
            DataType::LargeBinary => Self::LargeBinary(col.as_binary::<i64>()),
            DataType::BinaryView => Self::BinaryView(col.as_binary_view()),
            DataType::FixedSizeBinary(_) => Self::FixedSizeBinary(col.as_fixed_size_binary()),
            DataType::Date32 => Self::Date32(col.as_primitive::<Date32Type>()),
            DataType::Date64 => Self::Date64(col.as_primitive::<Date64Type>()),
            DataType::Time32(TimeUnit::Second) => {
                Self::Time32Second(col.as_primitive::<Time32SecondType>())
            }
            DataType::Time32(TimeUnit::Millisecond) => {
                Self::Time32Millisecond(col.as_primitive::<Time32MillisecondType>())
            }
            DataType::Time64(TimeUnit::Microsecond) => {
                Self::Time64Microsecond(col.as_primitive::<Time64MicrosecondType>())
            }
            DataType::Time64(TimeUnit::Nanosecond) => {
                Self::Time64Nanosecond(col.as_primitive::<Time64NanosecondType>())
            }
            DataType::Timestamp(TimeUnit::Second, _) => {
                Self::TimestampSecond(col.as_primitive::<TimestampSecondType>())
            }
            DataType::Timestamp(TimeUnit::Millisecond, _) => {
                Self::TimestampMillisecond(col.as_primitive::<TimestampMillisecondType>())
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                Self::TimestampMicrosecond(col.as_primitive::<TimestampMicrosecondType>())
            }
            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                Self::TimestampNanosecond(col.as_primitive::<TimestampNanosecondType>())
            }
            DataType::Decimal128(_, scale) => {
                Self::Decimal128(col.as_primitive::<Decimal128Type>(), *scale)
            }
            _ => Self::Null,
        }
    }

    #[inline]
    fn bind_cell(
        &self,
        stmt: &mut rusqlite::Statement<'_>,
        param_idx: usize,
        row_idx: usize,
        scratch: &mut String,
    ) -> Result<(), SqliteClientError> {
        let res = match self {
            Self::Null => stmt.raw_bind_parameter(param_idx, &SqliteValue::Null),
            Self::Boolean(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    stmt.raw_bind_parameter(param_idx, i64::from(a.value(row_idx)))
                }
            }
            Self::Int8(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    stmt.raw_bind_parameter(param_idx, i64::from(a.value(row_idx)))
                }
            }
            Self::Int16(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    stmt.raw_bind_parameter(param_idx, i64::from(a.value(row_idx)))
                }
            }
            Self::Int32(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    stmt.raw_bind_parameter(param_idx, i64::from(a.value(row_idx)))
                }
            }
            Self::Int64(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    stmt.raw_bind_parameter(param_idx, a.value(row_idx))
                }
            }
            Self::UInt8(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    stmt.raw_bind_parameter(param_idx, i64::from(a.value(row_idx)))
                }
            }
            Self::UInt16(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    stmt.raw_bind_parameter(param_idx, i64::from(a.value(row_idx)))
                }
            }
            Self::UInt32(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    stmt.raw_bind_parameter(param_idx, i64::from(a.value(row_idx)))
                }
            }
            Self::UInt64(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    stmt.raw_bind_parameter(param_idx, a.value(row_idx) as i64)
                }
            }
            Self::Float32(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    stmt.raw_bind_parameter(param_idx, f64::from(a.value(row_idx)))
                }
            }
            Self::Float64(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    stmt.raw_bind_parameter(param_idx, a.value(row_idx))
                }
            }
            Self::Utf8(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    stmt.raw_bind_parameter(param_idx, a.value(row_idx))
                }
            }
            Self::LargeUtf8(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    stmt.raw_bind_parameter(param_idx, a.value(row_idx))
                }
            }
            Self::Utf8View(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    stmt.raw_bind_parameter(param_idx, a.value(row_idx))
                }
            }
            Self::Binary(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    stmt.raw_bind_parameter(param_idx, a.value(row_idx))
                }
            }
            Self::LargeBinary(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    stmt.raw_bind_parameter(param_idx, a.value(row_idx))
                }
            }
            Self::BinaryView(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    stmt.raw_bind_parameter(param_idx, a.value(row_idx))
                }
            }
            Self::FixedSizeBinary(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    stmt.raw_bind_parameter(param_idx, a.value(row_idx))
                }
            }
            Self::Date32(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    format_date_days(a.value(row_idx), scratch);
                    stmt.raw_bind_parameter(param_idx, scratch.as_str())
                }
            }
            Self::Date64(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    let days = a.value(row_idx).div_euclid(86_400_000) as i32;
                    format_date_days(days, scratch);
                    stmt.raw_bind_parameter(param_idx, scratch.as_str())
                }
            }
            Self::Time32Second(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    format_time_micros(i64::from(a.value(row_idx)) * 1_000_000, scratch);
                    stmt.raw_bind_parameter(param_idx, scratch.as_str())
                }
            }
            Self::Time32Millisecond(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    format_time_micros(i64::from(a.value(row_idx)) * 1_000, scratch);
                    stmt.raw_bind_parameter(param_idx, scratch.as_str())
                }
            }
            Self::Time64Microsecond(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    format_time_micros(a.value(row_idx), scratch);
                    stmt.raw_bind_parameter(param_idx, scratch.as_str())
                }
            }
            Self::Time64Nanosecond(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    format_time_micros(a.value(row_idx).div_euclid(1_000), scratch);
                    stmt.raw_bind_parameter(param_idx, scratch.as_str())
                }
            }
            Self::TimestampSecond(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    format_timestamp_micros(a.value(row_idx).saturating_mul(1_000_000), scratch);
                    stmt.raw_bind_parameter(param_idx, scratch.as_str())
                }
            }
            Self::TimestampMillisecond(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    format_timestamp_micros(a.value(row_idx).saturating_mul(1_000), scratch);
                    stmt.raw_bind_parameter(param_idx, scratch.as_str())
                }
            }
            Self::TimestampMicrosecond(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    format_timestamp_micros(a.value(row_idx), scratch);
                    stmt.raw_bind_parameter(param_idx, scratch.as_str())
                }
            }
            Self::TimestampNanosecond(a) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    format_timestamp_micros(a.value(row_idx).div_euclid(1_000), scratch);
                    stmt.raw_bind_parameter(param_idx, scratch.as_str())
                }
            }
            Self::Decimal128(a, scale) => {
                if a.is_null(row_idx) {
                    stmt.raw_bind_parameter(param_idx, &SqliteValue::Null)
                } else {
                    format_decimal128_into(a.value(row_idx), *scale, scratch);
                    stmt.raw_bind_parameter(param_idx, scratch.as_str())
                }
            }
        };
        res.map_err(SqliteClientError::from_rusqlite)
    }
}

/// Decode raw Arrow IPC stream/file bytes or a `VTBARROW` frame into an [`ArrowFfiInput`].
pub fn decode_arrow_ipc_or_vtbarrow(bytes: &[u8]) -> Result<ArrowFfiInput, SqliteClientError> {
    if bytes.is_empty() {
        return Ok(ArrowFfiInput::from_batches(
            Arc::new(Schema::empty()),
            Vec::new(),
        ));
    }
    let payload = if bytes.starts_with(SHM_ARROW_MAGIC) {
        let header =
            ShmArrowFrameHeader::from_slice(bytes).map_err(|msg| SqliteClientError::Data {
                message: msg,
                code: None,
                sqlstate: Some("22000"),
            })?;
        let byte_len = usize::try_from(header.byte_len).map_err(|_| SqliteClientError::Data {
            message: "VTBARROW frame byte_len overflows usize".to_string(),
            code: None,
            sqlstate: Some("22000"),
        })?;
        let end = ShmArrowFrameHeader::SIZE
            .checked_add(byte_len)
            .filter(|&e| e <= bytes.len())
            .ok_or_else(|| SqliteClientError::Data {
                message: "VTBARROW frame exceeds buffer length".to_string(),
                code: None,
                sqlstate: Some("22000"),
            })?;
        &bytes[ShmArrowFrameHeader::SIZE..end]
    } else {
        bytes
    };

    if payload.starts_with(b"ARROW1") {
        let reader = FileReader::try_new(Cursor::new(payload), None).map_err(|e| {
            SqliteClientError::Data {
                message: format!("invalid Arrow IPC file: {e}"),
                code: None,
                sqlstate: Some("22000"),
            }
        })?;
        let schema = reader.schema();
        let mut batches = Vec::new();
        for batch_res in reader {
            let batch = batch_res.map_err(|e| SqliteClientError::Data {
                message: format!("failed to decode Arrow RecordBatch: {e}"),
                code: None,
                sqlstate: Some("22000"),
            })?;
            batches.push(batch);
        }
        Ok(ArrowFfiInput::from_batches(schema, batches))
    } else {
        let reader = StreamReader::try_new(Cursor::new(payload), None).map_err(|e| {
            SqliteClientError::Data {
                message: format!("invalid Arrow IPC stream: {e}"),
                code: None,
                sqlstate: Some("22000"),
            }
        })?;
        let schema = reader.schema();
        let mut batches = Vec::new();
        for batch_res in reader {
            let batch = batch_res.map_err(|e| SqliteClientError::Data {
                message: format!("failed to decode Arrow RecordBatch: {e}"),
                code: None,
                sqlstate: Some("22000"),
            })?;
            batches.push(batch);
        }
        Ok(ArrowFfiInput::from_batches(schema, batches))
    }
}

fn load_arrow_batches_on_conn(
    tx: &rusqlite::Connection,
    table_name: &str,
    input: ArrowFfiInput,
    columns: Option<&[String]>,
) -> Result<usize, SqliteClientError> {
    let schema = input.schema();
    if schema.fields().is_empty() {
        return Ok(0);
    }
    let (target_names, col_indices) =
        resolve_column_indices(&schema, columns).map_err(|msg| SqliteClientError::Programming {
            message: msg,
            code: None,
            sqlstate: Some("42000"),
        })?;
    if target_names.is_empty() {
        return Ok(0);
    }

    let table_exists: bool = tx
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name = ?1 \
             UNION ALL SELECT 1 FROM sqlite_temp_master WHERE type='table' AND name = ?1 LIMIT 1",
            [table_name],
            |_| Ok(true),
        )
        .unwrap_or(false);

    if !table_exists {
        let mut ddl_cols = Vec::with_capacity(col_indices.len());
        for &idx in &col_indices {
            let f = schema.field(idx);
            let col_name = f.name().replace('"', "\"\"");
            let sql_type = match f.data_type() {
                DataType::Boolean
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64 => "INTEGER",
                DataType::Float16 | DataType::Float32 | DataType::Float64 => "REAL",
                DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Date32
                | DataType::Date64
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Timestamp(_, _)
                | DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _) => "TEXT",
                _ => "BLOB",
            };
            ddl_cols.push(format!("\"{col_name}\" {sql_type}"));
        }
        let create_sql = format!(
            "CREATE TABLE IF NOT EXISTS \"{}\" ({})",
            table_name.replace('"', "\"\""),
            ddl_cols.join(", ")
        );
        tx.execute_batch(&create_sql)
            .map_err(SqliteClientError::from_rusqlite)?;
    }

    let col_names_quoted: Vec<String> = target_names
        .iter()
        .map(|name| format!("\"{}\"", name.replace('"', "\"\"")))
        .collect();
    let placeholders: Vec<String> = (1..=target_names.len()).map(|i| format!("?{i}")).collect();
    let insert_sql = format!(
        "INSERT INTO \"{}\" ({}) VALUES ({})",
        table_name.replace('"', "\"\""),
        col_names_quoted.join(", "),
        placeholders.join(", ")
    );

    let mut stmt = tx
        .prepare(&insert_sql)
        .map_err(SqliteClientError::from_rusqlite)?;
    let mut total_inserted = 0usize;
    let mut scratch = String::with_capacity(64);

    for batch_res in input {
        let batch = batch_res.map_err(|e| SqliteClientError::Data {
            message: format!("failed to decode Arrow RecordBatch: {e}"),
            code: None,
            sqlstate: Some("22000"),
        })?;
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            continue;
        }
        let binders: Vec<SqliteColumnBinder<'_>> = col_indices
            .iter()
            .map(|&idx| SqliteColumnBinder::bind(batch.column(idx).as_ref()))
            .collect();

        for row_idx in 0..num_rows {
            for (pos, binder) in binders.iter().enumerate() {
                binder.bind_cell(&mut stmt, pos + 1, row_idx, &mut scratch)?;
            }
            stmt.raw_execute()
                .map_err(SqliteClientError::from_rusqlite)?;
            total_inserted += 1;
        }
    }

    Ok(total_inserted)
}

/// Ingest an [`ArrowFfiInput`] stream directly into a SQLite table inside a transaction or savepoint.
pub fn execute_load_from_arrow_input(
    conn: &mut rusqlite::Connection,
    table_name: &str,
    input: ArrowFfiInput,
    columns: Option<&[String]>,
) -> Result<usize, SqliteClientError> {
    if conn.is_autocommit() {
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(SqliteClientError::from_rusqlite)?;
        let count = load_arrow_batches_on_conn(&tx, table_name, input, columns)?;
        tx.commit().map_err(SqliteClientError::from_rusqlite)?;
        Ok(count)
    } else {
        let sp = conn.savepoint().map_err(SqliteClientError::from_rusqlite)?;
        let count = load_arrow_batches_on_conn(&sp, table_name, input, columns)?;
        sp.commit().map_err(SqliteClientError::from_rusqlite)?;
        Ok(count)
    }
}

/// Ingest Arrow IPC stream bytes into a SQLite database table inside a transaction.
pub fn execute_load_from_arrow(
    conn: &mut rusqlite::Connection,
    table_name: &str,
    arrow_ipc_bytes: &[u8],
) -> Result<usize, SqliteClientError> {
    if arrow_ipc_bytes.is_empty() {
        return Ok(0);
    }
    let input = decode_arrow_ipc_or_vtbarrow(arrow_ipc_bytes)?;
    execute_load_from_arrow_input(conn, table_name, input, None)
}
