//! Zero-copy `VTBARROW` POSIX shared-memory Arrow IPC serialization and bulk-load decoding for `vertebra-mysql`.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float64Builder, Int64Builder,
    StringBuilder, Time64MicrosecondBuilder, TimestampMicrosecondBuilder, UInt64Builder,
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
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use mysql_async::Value;
use mysql_async::consts::ColumnType;
use tokio::sync::mpsc;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_ffi::ArrowFfiInput;
use vertebra_db::arrow_shm::next_shm_name;
use vertebra_db::arrow_shm::{ArrowIpcDelivery, ShmArrowBatchWriter, ThresholdArrowBatchWriter};
use vertebra_db::civil::{
    civil_from_days, days_from_civil as shared_days_from_civil, format_iso_date_ymd,
};
use vertebra_db::{
    ArrowStreamSource, BoxFuture, CancelHandle, ChannelArrowStreamSource, TransportError,
    VecArrowStreamSource,
};

use crate::client::{DecodedCell, DecodedResultSet, MySQLClientCore};
use crate::errors::{MySQLError, MySQLErrorKind};

/// Default initial byte capacity (`64 KiB`) when opening a MySQL `VTBARROW` stream writer.
pub const DEFAULT_MYSQL_ARROW_SHM_CAPACITY: usize = 64 * 1024;

/// Default scale (`9`) used when encoding MySQL `DECIMAL` columns into `Decimal128(38, 9)`.
pub const MYSQL_ARROW_DECIMAL_SCALE: i8 = 9;

/// Tuple `(shm_name, byte_len, row_count, Arc<ShmRegion>)` representing a materialized `VTBARROW` segment.
pub type ShmArrowBatchHandle = (String, usize, usize, Arc<ShmRegion>);

const MYSQL_SHM_PREFIX: &str = "/vtb-my";
const MYSQL_SHM_SEP: char = '-';

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ArrowColKind {
    Boolean,
    Int64,
    UInt64,
    Float64,
    Decimal128,
    Date32,
    TimestampMicros,
    Time64Micros,
    Binary,
    Utf8,
}

impl ArrowColKind {
    fn data_type(self) -> DataType {
        match self {
            Self::Boolean => DataType::Boolean,
            Self::Int64 => DataType::Int64,
            Self::UInt64 => DataType::UInt64,
            Self::Float64 => DataType::Float64,
            Self::Decimal128 => DataType::Decimal128(38, MYSQL_ARROW_DECIMAL_SCALE),
            Self::Date32 => DataType::Date32,
            Self::TimestampMicros => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Self::Time64Micros => DataType::Time64(TimeUnit::Microsecond),
            Self::Binary => DataType::Binary,
            Self::Utf8 => DataType::Utf8,
        }
    }
}

fn infer_column_kind(col_type: u8, rows: &[Vec<DecodedCell>], col_idx: usize) -> ArrowColKind {
    for row in rows {
        if let Some(cell) = row.get(col_idx) {
            match cell {
                DecodedCell::Null => continue,
                DecodedCell::Bool(_) => return ArrowColKind::Boolean,
                DecodedCell::Int(_) => return ArrowColKind::Int64,
                DecodedCell::UInt(u) => {
                    if *u > i64::MAX as u64 {
                        return ArrowColKind::UInt64;
                    }
                    return ArrowColKind::Int64;
                }
                DecodedCell::Float(_) => return ArrowColKind::Float64,
                DecodedCell::Decimal(s) => {
                    if parse_decimal128_scaled(s, MYSQL_ARROW_DECIMAL_SCALE as u32).is_some() {
                        return ArrowColKind::Decimal128;
                    }
                    return ArrowColKind::Utf8;
                }
                DecodedCell::Date(..) => return ArrowColKind::Date32,
                DecodedCell::DateTime(..) => return ArrowColKind::TimestampMicros,
                DecodedCell::Time(..) => return ArrowColKind::Time64Micros,
                DecodedCell::Bytes(_) => return ArrowColKind::Binary,
                DecodedCell::Json(_) | DecodedCell::Text(_) => return ArrowColKind::Utf8,
            }
        }
    }

    if col_type == ColumnType::MYSQL_TYPE_TINY as u8
        || col_type == ColumnType::MYSQL_TYPE_SHORT as u8
        || col_type == ColumnType::MYSQL_TYPE_INT24 as u8
        || col_type == ColumnType::MYSQL_TYPE_LONG as u8
        || col_type == ColumnType::MYSQL_TYPE_LONGLONG as u8
        || col_type == ColumnType::MYSQL_TYPE_YEAR as u8
    {
        return ArrowColKind::Int64;
    }
    if col_type == ColumnType::MYSQL_TYPE_FLOAT as u8
        || col_type == ColumnType::MYSQL_TYPE_DOUBLE as u8
    {
        return ArrowColKind::Float64;
    }
    if col_type == ColumnType::MYSQL_TYPE_DECIMAL as u8
        || col_type == ColumnType::MYSQL_TYPE_NEWDECIMAL as u8
    {
        return ArrowColKind::Decimal128;
    }
    if col_type == ColumnType::MYSQL_TYPE_DATE as u8
        || col_type == ColumnType::MYSQL_TYPE_NEWDATE as u8
    {
        return ArrowColKind::Date32;
    }
    if col_type == ColumnType::MYSQL_TYPE_DATETIME as u8
        || col_type == ColumnType::MYSQL_TYPE_TIMESTAMP as u8
        || col_type == ColumnType::MYSQL_TYPE_DATETIME2 as u8
        || col_type == ColumnType::MYSQL_TYPE_TIMESTAMP2 as u8
    {
        return ArrowColKind::TimestampMicros;
    }
    if col_type == ColumnType::MYSQL_TYPE_TIME as u8
        || col_type == ColumnType::MYSQL_TYPE_TIME2 as u8
    {
        return ArrowColKind::Time64Micros;
    }
    if col_type == ColumnType::MYSQL_TYPE_BIT as u8
        || col_type == ColumnType::MYSQL_TYPE_BLOB as u8
        || col_type == ColumnType::MYSQL_TYPE_TINY_BLOB as u8
        || col_type == ColumnType::MYSQL_TYPE_MEDIUM_BLOB as u8
        || col_type == ColumnType::MYSQL_TYPE_LONG_BLOB as u8
        || col_type == ColumnType::MYSQL_TYPE_VECTOR as u8
    {
        return ArrowColKind::Binary;
    }
    ArrowColKind::Utf8
}

/// Convert a Gregorian `(year, month, day)` triple into days since `1970-01-01`.
#[inline]
pub fn days_from_civil(y: i32, m: u32, d: u32) -> i32 {
    shared_days_from_civil(i64::from(y), m, d.max(1)) as i32
}

fn parse_decimal128_scaled(text: &str, scale: u32) -> Option<i128> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    let (is_neg, body) = if let Some(rest) = trimmed.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = trimmed.strip_prefix('+') {
        (false, rest)
    } else {
        (false, trimmed)
    };
    let (int_str, frac_str) = match body.split_once('.') {
        Some((i, f)) => (i, f),
        None => (body, ""),
    };
    let int_val: i128 = if int_str.is_empty() {
        0
    } else {
        int_str.parse::<i128>().ok()?
    };
    let factor = 10_i128.checked_pow(scale)?;
    let mut padded_frac = String::with_capacity(scale as usize);
    for ch in frac_str.chars().take(scale as usize) {
        if !ch.is_ascii_digit() {
            return None;
        }
        padded_frac.push(ch);
    }
    while padded_frac.len() < scale as usize {
        padded_frac.push('0');
    }
    let frac_val: i128 = if padded_frac.is_empty() {
        0
    } else {
        padded_frac.parse::<i128>().ok()?
    };
    let combined = int_val.checked_mul(factor)?.checked_add(frac_val)?;
    Some(if is_neg { -combined } else { combined })
}

fn format_decimal128_scaled_bytes(val: i128, scale: i8) -> Vec<u8> {
    let mut s = String::with_capacity(42);
    vertebra_db::sql_text::format_decimal128_into(val, scale, true, &mut s);
    s.into_bytes()
}

fn build_record_batch(
    schema: &Arc<Schema>,
    kinds: &[ArrowColKind],
    rows: &[Vec<DecodedCell>],
) -> Result<RecordBatch, MySQLError> {
    if schema.fields().is_empty() {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    let num_rows = rows.len();
    let mut columns_out: Vec<ArrayRef> = Vec::with_capacity(kinds.len());

    for (col_idx, kind) in kinds.iter().enumerate() {
        match kind {
            ArrowColKind::Boolean => {
                let mut builder = BooleanBuilder::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx).unwrap_or(&DecodedCell::Null) {
                        DecodedCell::Null => builder.append_null(),
                        DecodedCell::Bool(b) => builder.append_value(*b),
                        DecodedCell::Int(i) => builder.append_value(*i != 0),
                        DecodedCell::UInt(u) => builder.append_value(*u != 0),
                        _ => builder.append_null(),
                    }
                }
                columns_out.push(Arc::new(builder.finish()));
            }
            ArrowColKind::Int64 => {
                let mut builder = Int64Builder::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx).unwrap_or(&DecodedCell::Null) {
                        DecodedCell::Null => builder.append_null(),
                        DecodedCell::Int(i) => builder.append_value(*i),
                        DecodedCell::UInt(u) => builder.append_value(*u as i64),
                        DecodedCell::Bool(b) => builder.append_value(if *b { 1 } else { 0 }),
                        DecodedCell::Text(s) => match s.trim().parse::<i64>() {
                            Ok(v) => builder.append_value(v),
                            Err(_) => builder.append_null(),
                        },
                        _ => builder.append_null(),
                    }
                }
                columns_out.push(Arc::new(builder.finish()));
            }
            ArrowColKind::UInt64 => {
                let mut builder = UInt64Builder::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx).unwrap_or(&DecodedCell::Null) {
                        DecodedCell::Null => builder.append_null(),
                        DecodedCell::UInt(u) => builder.append_value(*u),
                        DecodedCell::Int(i) if *i >= 0 => builder.append_value(*i as u64),
                        DecodedCell::Bool(b) => builder.append_value(if *b { 1 } else { 0 }),
                        _ => builder.append_null(),
                    }
                }
                columns_out.push(Arc::new(builder.finish()));
            }
            ArrowColKind::Float64 => {
                let mut builder = Float64Builder::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx).unwrap_or(&DecodedCell::Null) {
                        DecodedCell::Null => builder.append_null(),
                        DecodedCell::Float(f) => builder.append_value(*f),
                        DecodedCell::Int(i) => builder.append_value(*i as f64),
                        DecodedCell::UInt(u) => builder.append_value(*u as f64),
                        DecodedCell::Decimal(s) | DecodedCell::Text(s) => {
                            match s.trim().parse::<f64>() {
                                Ok(v) => builder.append_value(v),
                                Err(_) => builder.append_null(),
                            }
                        }
                        _ => builder.append_null(),
                    }
                }
                columns_out.push(Arc::new(builder.finish()));
            }
            ArrowColKind::Decimal128 => {
                let mut builder = Decimal128Builder::with_capacity(num_rows)
                    .with_data_type(DataType::Decimal128(38, MYSQL_ARROW_DECIMAL_SCALE));
                for row in rows {
                    match row.get(col_idx).unwrap_or(&DecodedCell::Null) {
                        DecodedCell::Null => builder.append_null(),
                        DecodedCell::Decimal(s) | DecodedCell::Text(s) => {
                            if let Some(scaled) =
                                parse_decimal128_scaled(s, MYSQL_ARROW_DECIMAL_SCALE as u32)
                            {
                                builder.append_value(scaled);
                            } else {
                                builder.append_null();
                            }
                        }
                        DecodedCell::Int(i) => {
                            let factor = 10_i128.pow(MYSQL_ARROW_DECIMAL_SCALE as u32);
                            builder.append_value((*i as i128) * factor);
                        }
                        DecodedCell::UInt(u) => {
                            let factor = 10_i128.pow(MYSQL_ARROW_DECIMAL_SCALE as u32);
                            builder.append_value((*u as i128) * factor);
                        }
                        _ => builder.append_null(),
                    }
                }
                columns_out.push(Arc::new(builder.finish()));
            }
            ArrowColKind::Date32 => {
                let mut builder = Date32Builder::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx).unwrap_or(&DecodedCell::Null) {
                        DecodedCell::Null => builder.append_null(),
                        DecodedCell::Date(y, m, d) => {
                            builder.append_value(days_from_civil(*y, *m, *d));
                        }
                        DecodedCell::DateTime(y, m, d, ..) => {
                            builder.append_value(days_from_civil(*y, *m, *d));
                        }
                        _ => builder.append_null(),
                    }
                }
                columns_out.push(Arc::new(builder.finish()));
            }
            ArrowColKind::TimestampMicros => {
                let mut builder =
                    TimestampMicrosecondBuilder::with_capacity(num_rows).with_timezone("UTC");
                for row in rows {
                    match row.get(col_idx).unwrap_or(&DecodedCell::Null) {
                        DecodedCell::Null => builder.append_null(),
                        DecodedCell::DateTime(y, m, d, hh, mm, ss, us) => {
                            let days = days_from_civil(*y, *m, *d) as i64;
                            let secs = days * 86_400
                                + (*hh as i64) * 3_600
                                + (*mm as i64) * 60
                                + (*ss as i64);
                            builder.append_value(secs * 1_000_000 + (*us as i64));
                        }
                        DecodedCell::Date(y, m, d) => {
                            let days = days_from_civil(*y, *m, *d) as i64;
                            builder.append_value(days * 86_400 * 1_000_000);
                        }
                        _ => builder.append_null(),
                    }
                }
                columns_out.push(Arc::new(builder.finish()));
            }
            ArrowColKind::Time64Micros => {
                let mut builder = Time64MicrosecondBuilder::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx).unwrap_or(&DecodedCell::Null) {
                        DecodedCell::Null => builder.append_null(),
                        DecodedCell::Time(is_neg, days, hh, mm, ss, us) => {
                            let secs = (*days as i64) * 86_400
                                + (*hh as i64) * 3_600
                                + (*mm as i64) * 60
                                + (*ss as i64);
                            let abs_us = secs * 1_000_000 + (*us as i64);
                            builder.append_value(if *is_neg { -abs_us } else { abs_us });
                        }
                        _ => builder.append_null(),
                    }
                }
                columns_out.push(Arc::new(builder.finish()));
            }
            ArrowColKind::Binary => {
                let mut builder = BinaryBuilder::with_capacity(num_rows, num_rows * 16);
                for row in rows {
                    match row.get(col_idx).unwrap_or(&DecodedCell::Null) {
                        DecodedCell::Null => builder.append_null(),
                        DecodedCell::Bytes(b) => builder.append_value(b.as_slice()),
                        DecodedCell::Text(s) | DecodedCell::Json(s) | DecodedCell::Decimal(s) => {
                            builder.append_value(s.as_bytes());
                        }
                        _ => builder.append_null(),
                    }
                }
                columns_out.push(Arc::new(builder.finish()));
            }
            ArrowColKind::Utf8 => {
                let mut builder = StringBuilder::with_capacity(num_rows, num_rows * 16);
                for row in rows {
                    match row.get(col_idx).unwrap_or(&DecodedCell::Null) {
                        DecodedCell::Null => builder.append_null(),
                        DecodedCell::Text(s) | DecodedCell::Json(s) | DecodedCell::Decimal(s) => {
                            builder.append_value(s.as_str());
                        }
                        DecodedCell::Int(i) => builder.append_value(i.to_string()),
                        DecodedCell::UInt(u) => builder.append_value(u.to_string()),
                        DecodedCell::Float(f) => builder.append_value(f.to_string()),
                        DecodedCell::Bool(b) => {
                            builder.append_value(if *b { "true" } else { "false" })
                        }
                        DecodedCell::Bytes(b) => {
                            builder.append_value(String::from_utf8_lossy(b));
                        }
                        DecodedCell::Date(y, m, d) => {
                            builder
                                .append_value(format_iso_date_ymd(i64::from(*y), *m, *d).as_str());
                        }
                        DecodedCell::DateTime(y, m, d, hh, mm, ss, us) => {
                            if *us > 0 {
                                builder.append_value(format!(
                                    "{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}.{us:06}"
                                ));
                            } else {
                                builder.append_value(format!(
                                    "{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}"
                                ));
                            }
                        }
                        DecodedCell::Time(is_neg, days, hh, mm, ss, us) => {
                            let sign = if *is_neg { "-" } else { "" };
                            let total_hh = days * 24 + hh;
                            if *us > 0 {
                                builder.append_value(format!(
                                    "{sign}{total_hh:02}:{mm:02}:{ss:02}.{us:06}"
                                ));
                            } else {
                                builder
                                    .append_value(format!("{sign}{total_hh:02}:{mm:02}:{ss:02}"));
                            }
                        }
                    }
                }
                columns_out.push(Arc::new(builder.finish()));
            }
        }
    }

    RecordBatch::try_new(Arc::clone(schema), columns_out)
        .map_err(|e| MySQLError::protocol(format!("Failed to build Arrow RecordBatch: {e}")))
}

fn infer_result_set_schema(
    columns: &[(String, u8)],
    rows: &[Vec<DecodedCell>],
) -> (Arc<Schema>, Vec<ArrowColKind>) {
    let mut fields = Vec::with_capacity(columns.len());
    let mut kinds = Vec::with_capacity(columns.len());
    for (col_idx, (col_name, col_type)) in columns.iter().enumerate() {
        let kind = infer_column_kind(*col_type, rows, col_idx);
        fields.push(Field::new(col_name.as_str(), kind.data_type(), true));
        kinds.push(kind);
    }
    (Arc::new(Schema::new(fields)), kinds)
}

/// Encode a decoded MySQL result set into one Arrow IPC stream of `batch_size`-row batches.
///
/// Results with fewer than `threshold_rows` rows are delivered inline while they stay below
/// [`MAX_INLINE_ARROW_IPC_BYTES`](vertebra_db::arrow_shm::MAX_INLINE_ARROW_IPC_BYTES).
/// Larger results use an unregistered `VTBARROW` shared-memory segment.
pub fn encode_result_set_to_arrow(
    columns: &[(String, u8)],
    rows: &[Vec<DecodedCell>],
    batch_size: usize,
    threshold_rows: usize,
) -> Result<ArrowIpcDelivery, MySQLError> {
    let (schema, kinds) = infer_result_set_schema(columns, rows);
    let mut writer = ThresholdArrowBatchWriter::create(
        &next_shm_name(MYSQL_SHM_PREFIX, MYSQL_SHM_SEP),
        DEFAULT_MYSQL_ARROW_SHM_CAPACITY,
        &schema,
        threshold_rows,
    )
    .map_err(MySQLError::protocol)?;
    if rows.is_empty() {
        let batch = build_record_batch(&schema, &kinds, &[])?;
        writer.write(&batch).map_err(MySQLError::protocol)?;
    } else {
        for chunk in rows.chunks(batch_size.max(1)) {
            let batch = build_record_batch(&schema, &kinds, chunk)?;
            writer.write(&batch).map_err(MySQLError::protocol)?;
        }
    }
    writer.finish().map_err(MySQLError::protocol)
}

/// Encode a decoded MySQL result set into chunked `VTBARROW` POSIX shared-memory batch segments.
pub fn encode_result_set_to_shm_batches(
    columns: &[(String, u8)],
    rows: &[Vec<DecodedCell>],
    batch_size: usize,
) -> Result<Vec<ShmArrowBatchHandle>, MySQLError> {
    let chunk_len = batch_size.max(1);
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let mut handles = Vec::with_capacity(rows.len().div_ceil(chunk_len));
    for chunk in rows.chunks(chunk_len) {
        let (schema, kinds) = infer_result_set_schema(columns, chunk);
        let mut writer = ShmArrowBatchWriter::create(
            &next_shm_name(MYSQL_SHM_PREFIX, MYSQL_SHM_SEP),
            DEFAULT_MYSQL_ARROW_SHM_CAPACITY,
            schema.as_ref(),
        )
        .map_err(MySQLError::protocol)?;
        writer
            .write(&build_record_batch(&schema, &kinds, chunk)?)
            .map_err(MySQLError::protocol)?;
        handles.push(writer.finish_unregistered().map_err(MySQLError::protocol)?);
    }
    Ok(handles)
}

#[inline]
fn micros_clamp(us: u32) -> u32 {
    us.min(999_999)
}

#[inline]
fn timestamp_micros_to_mysql_date(total_us: i64) -> Value {
    let secs = total_us.div_euclid(1_000_000);
    let us = total_us.rem_euclid(1_000_000) as u32;
    let days = secs.div_euclid(86_400);
    let rem_secs = secs.rem_euclid(86_400) as u32;
    let hh = (rem_secs / 3_600) as u8;
    let mm = ((rem_secs % 3_600) / 60) as u8;
    let ss = (rem_secs % 60) as u8;
    let (y, m, d) = civil_from_days(days);
    Value::Date(y.max(0) as u16, m as u8, d as u8, hh, mm, ss, us)
}

#[inline]
fn time_micros_to_mysql_time(signed_us: i64) -> Value {
    let is_neg = signed_us < 0;
    let abs_us = signed_us.unsigned_abs();
    let us = (abs_us % 1_000_000) as u32;
    let total_secs = abs_us / 1_000_000;
    let days = (total_secs / 86_400) as u32;
    let rem = total_secs % 86_400;
    let hh = (rem / 3_600) as u8;
    let mm = ((rem % 3_600) / 60) as u8;
    let ss = (rem % 60) as u8;
    Value::Time(is_neg, days, hh, mm, ss, micros_clamp(us))
}

/// Per-column typed Arrow array reader bound once per [`RecordBatch`] so row encoding avoids
/// per-cell `DataType` branching and dynamic downcasting.
pub enum MysqlColumnReader<'a> {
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
    Decimal128(&'a Decimal128Array, i8),
    Date32(&'a Date32Array),
    Date64(&'a Date64Array),
    TimestampSecond(&'a TimestampSecondArray),
    TimestampMillisecond(&'a TimestampMillisecondArray),
    TimestampMicrosecond(&'a TimestampMicrosecondArray),
    TimestampNanosecond(&'a TimestampNanosecondArray),
    Time32Second(&'a Time32SecondArray),
    Time32Millisecond(&'a Time32MillisecondArray),
    Time64Microsecond(&'a Time64MicrosecondArray),
    Time64Nanosecond(&'a Time64NanosecondArray),
    Binary(&'a BinaryArray),
    LargeBinary(&'a LargeBinaryArray),
    BinaryView(&'a BinaryViewArray),
    FixedSizeBinary(&'a FixedSizeBinaryArray),
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
}

impl<'a> MysqlColumnReader<'a> {
    /// Bind an Arrow column array once for fast row-indexed extraction.
    #[must_use]
    pub fn bind(col: &'a dyn Array) -> Self {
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
            DataType::Decimal128(_, scale) => {
                Self::Decimal128(col.as_primitive::<Decimal128Type>(), *scale)
            }
            DataType::Date32 => Self::Date32(col.as_primitive::<Date32Type>()),
            DataType::Date64 => Self::Date64(col.as_primitive::<Date64Type>()),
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
            DataType::Binary => Self::Binary(col.as_binary::<i32>()),
            DataType::LargeBinary => Self::LargeBinary(col.as_binary::<i64>()),
            DataType::BinaryView => Self::BinaryView(col.as_binary_view()),
            DataType::FixedSizeBinary(_) => Self::FixedSizeBinary(col.as_fixed_size_binary()),
            DataType::Utf8 => Self::Utf8(col.as_string::<i32>()),
            DataType::LargeUtf8 => Self::LargeUtf8(col.as_string::<i64>()),
            DataType::Utf8View => Self::Utf8View(col.as_string_view()),
            _ => Self::Null,
        }
    }

    #[inline]
    pub fn read_value(&self, row_idx: usize) -> Value {
        match self {
            Self::Null => Value::NULL,
            Self::Boolean(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::Int(i64::from(a.value(row_idx)))
                }
            }
            Self::Int8(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::Int(i64::from(a.value(row_idx)))
                }
            }
            Self::Int16(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::Int(i64::from(a.value(row_idx)))
                }
            }
            Self::Int32(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::Int(i64::from(a.value(row_idx)))
                }
            }
            Self::Int64(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::Int(a.value(row_idx))
                }
            }
            Self::UInt8(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::UInt(u64::from(a.value(row_idx)))
                }
            }
            Self::UInt16(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::UInt(u64::from(a.value(row_idx)))
                }
            }
            Self::UInt32(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::UInt(u64::from(a.value(row_idx)))
                }
            }
            Self::UInt64(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::UInt(a.value(row_idx))
                }
            }
            Self::Float32(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::Double(f64::from(a.value(row_idx)))
                }
            }
            Self::Float64(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::Double(a.value(row_idx))
                }
            }
            Self::Decimal128(a, scale) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::Bytes(format_decimal128_scaled_bytes(a.value(row_idx), *scale))
                }
            }
            Self::Date32(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    let (y, m, d) = civil_from_days(i64::from(a.value(row_idx)));
                    Value::Date(y.max(0) as u16, m as u8, d as u8, 0, 0, 0, 0)
                }
            }
            Self::Date64(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    let days = a.value(row_idx).div_euclid(86_400_000);
                    let (y, m, d) = civil_from_days(days);
                    Value::Date(y.max(0) as u16, m as u8, d as u8, 0, 0, 0, 0)
                }
            }
            Self::TimestampSecond(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    timestamp_micros_to_mysql_date(a.value(row_idx).saturating_mul(1_000_000))
                }
            }
            Self::TimestampMillisecond(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    timestamp_micros_to_mysql_date(a.value(row_idx).saturating_mul(1_000))
                }
            }
            Self::TimestampMicrosecond(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    timestamp_micros_to_mysql_date(a.value(row_idx))
                }
            }
            Self::TimestampNanosecond(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    timestamp_micros_to_mysql_date(a.value(row_idx).div_euclid(1_000))
                }
            }
            Self::Time32Second(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    time_micros_to_mysql_time(i64::from(a.value(row_idx)) * 1_000_000)
                }
            }
            Self::Time32Millisecond(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    time_micros_to_mysql_time(i64::from(a.value(row_idx)) * 1_000)
                }
            }
            Self::Time64Microsecond(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    time_micros_to_mysql_time(a.value(row_idx))
                }
            }
            Self::Time64Nanosecond(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    time_micros_to_mysql_time(a.value(row_idx).div_euclid(1_000))
                }
            }
            Self::Binary(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::Bytes(a.value(row_idx).to_vec())
                }
            }
            Self::LargeBinary(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::Bytes(a.value(row_idx).to_vec())
                }
            }
            Self::BinaryView(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::Bytes(a.value(row_idx).to_vec())
                }
            }
            Self::FixedSizeBinary(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::Bytes(a.value(row_idx).to_vec())
                }
            }
            Self::Utf8(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::Bytes(a.value(row_idx).as_bytes().to_vec())
                }
            }
            Self::LargeUtf8(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::Bytes(a.value(row_idx).as_bytes().to_vec())
                }
            }
            Self::Utf8View(a) => {
                if a.is_null(row_idx) {
                    Value::NULL
                } else {
                    Value::Bytes(a.value(row_idx).as_bytes().to_vec())
                }
            }
        }
    }
}

/// Bound per-batch reader that pushes flat `mysql_async::Value` parameters directly into a buffer.
pub struct MysqlBatchReader<'a> {
    columns: Vec<MysqlColumnReader<'a>>,
}

impl<'a> MysqlBatchReader<'a> {
    /// Bind `batch` once against resolved `col_positions`.
    #[must_use]
    pub fn bind(batch: &'a RecordBatch, col_positions: &[Option<usize>]) -> Self {
        let columns = col_positions
            .iter()
            .map(|pos_opt| match pos_opt {
                Some(idx) => MysqlColumnReader::bind(batch.column(*idx).as_ref()),
                None => MysqlColumnReader::Null,
            })
            .collect();
        Self { columns }
    }

    /// Append one row's bound `mysql_async::Value` cells directly onto `out`.
    #[inline]
    pub fn push_row_values(&self, row_idx: usize, out: &mut Vec<Value>) {
        for reader in &self.columns {
            out.push(reader.read_value(row_idx));
        }
    }
}

/// Decode an Arrow IPC stream/file (or `VTBARROW`-prefixed shared-memory frame) into an [`ArrowFfiInput`].
pub fn decode_arrow_ipc_to_ffi_input(ipc_or_vtbarrow: &[u8]) -> Result<ArrowFfiInput, MySQLError> {
    vertebra_db::arrow_ffi::decode_arrow_ipc_or_vtbarrow(ipc_or_vtbarrow)
        .map_err(MySQLError::protocol)
}

/// Resolve target MySQL column names and their positions in an Arrow `schema`.
#[must_use]
pub fn resolve_mysql_column_positions(
    schema: &Schema,
    requested_columns: Option<&[String]>,
) -> (Vec<String>, Vec<Option<usize>>) {
    let schema_names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    if let Some(req) = requested_columns {
        let positions = req
            .iter()
            .map(|c| schema_names.iter().position(|s| s == c))
            .collect();
        (req.to_vec(), positions)
    } else {
        let positions = (0..schema_names.len()).map(Some).collect();
        (schema_names, positions)
    }
}

/// Decode an Arrow IPC stream (or `VTBARROW`-prefixed shared-memory frame) into column names and
/// rows of `mysql_async::Value`.
pub fn decode_arrow_ipc_to_mysql_rows(
    ipc_or_vtbarrow: &[u8],
    requested_columns: Option<&[String]>,
) -> Result<(Vec<String>, Vec<Vec<Value>>), MySQLError> {
    if ipc_or_vtbarrow.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let input = decode_arrow_ipc_to_ffi_input(ipc_or_vtbarrow)?;
    let schema = input.schema();
    let (target_cols, col_positions) = resolve_mysql_column_positions(&schema, requested_columns);

    let mut out_rows = Vec::new();
    for batch_res in input {
        let batch = batch_res.map_err(|e| {
            MySQLError::protocol(format!("Failed to decode Arrow RecordBatch: {e}"))
        })?;
        let reader = MysqlBatchReader::bind(&batch, &col_positions);
        for row_idx in 0..batch.num_rows() {
            let mut row = Vec::with_capacity(col_positions.len());
            reader.push_row_values(row_idx, &mut row);
            out_rows.push(row);
        }
    }

    Ok((target_cols, out_rows))
}

/// Map a [`MySQLError`] onto a canonical [`TransportError`] without panicking.
#[must_use]
pub fn mysql_error_to_transport(err: MySQLError) -> TransportError {
    match err.kind {
        MySQLErrorKind::QueryCancelled => TransportError::Cancelled,
        MySQLErrorKind::ImproperConfiguration | MySQLErrorKind::DataError => {
            TransportError::InvalidConfig(err.message)
        }
        MySQLErrorKind::ConnectionFailure => {
            let lower = err.message.to_ascii_lowercase();
            if matches!(err.errno, Some(2006 | 2013))
                || lower.contains("closed")
                || lower.contains("disconnected")
                || lower.contains("gone away")
                || lower.contains("eof")
            {
                TransportError::Closed
            } else {
                TransportError::Io(std::io::Error::other(err.message))
            }
        }
        MySQLErrorKind::IntegrityError
        | MySQLErrorKind::SerializationFailure
        | MySQLErrorKind::ProgrammingError
        | MySQLErrorKind::OperationalError
        | MySQLErrorKind::NotFound => TransportError::Io(std::io::Error::other(err.message)),
    }
}

/// Out-of-band MySQL query cancellation handle implementing [`CancelHandle`].
///
/// Marks cancellation atomically and, when bound to a [`MySQLClientCore`] connection ID, dispatches
/// `KILL QUERY <conn_id>` over a dedicated control connection.
#[derive(Clone)]
pub struct MySQLCancelHandle {
    core: Option<Arc<MySQLClientCore>>,
    conn_id: u32,
    cancelled: Arc<AtomicBool>,
}

impl std::fmt::Debug for MySQLCancelHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MySQLCancelHandle")
            .field("conn_id", &self.conn_id)
            .field("has_core", &self.core.is_some())
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

impl MySQLCancelHandle {
    /// Construct a handle targeting `conn_id` on `core` (`KILL QUERY <conn_id>`).
    #[must_use]
    pub fn for_connection(core: Arc<MySQLClientCore>, conn_id: u32) -> Self {
        Self {
            core: Some(core),
            conn_id,
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Construct a local cancellation handle without a live control connection.
    #[must_use]
    pub fn local() -> Self {
        Self {
            core: None,
            conn_id: 0,
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Return `true` after cancellation has been signaled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    fn cancelled_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.cancelled)
    }
}

impl CancelHandle for MySQLCancelHandle {
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
        self.cancelled.store(true, Ordering::SeqCst);
        let core = self.core.clone();
        let conn_id = self.conn_id;
        Box::pin(async move {
            if let Some(core) = core
                && conn_id != 0
            {
                core.cancel_query_by_id(conn_id)
                    .await
                    .map(|_| ())
                    .map_err(mysql_error_to_transport)?;
            }
            Ok(())
        })
    }
}

enum MySQLArrowStreamInner {
    Channel(ChannelArrowStreamSource),
    ChunkedRows {
        kinds: Vec<ArrowColKind>,
        rows: Vec<Vec<DecodedCell>>,
        offset: usize,
        batch_size: usize,
        cancelled: Option<Arc<AtomicBool>>,
        exhausted: bool,
    },
    Batches(VecArrowStreamSource),
}

/// Pure-Rust [`ArrowStreamSource`] streaming chunked Arrow [`RecordBatch`]es for MySQL and MariaDB.
pub struct MySQLArrowStream {
    schema: SchemaRef,
    cancel: Option<Arc<dyn CancelHandle>>,
    inner: MySQLArrowStreamInner,
}

impl std::fmt::Debug for MySQLArrowStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match &self.inner {
            MySQLArrowStreamInner::Channel(_) => "channel",
            MySQLArrowStreamInner::ChunkedRows { .. } => "chunked_rows",
            MySQLArrowStreamInner::Batches(_) => "batches",
        };
        f.debug_struct("MySQLArrowStream")
            .field("kind", &kind)
            .field("columns", &self.schema.fields().len())
            .field("has_cancel", &self.cancel.is_some())
            .finish()
    }
}

impl MySQLArrowStream {
    /// Create a bounded-channel [`MySQLArrowStream`] paired with an optional [`CancelHandle`].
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
            inner: MySQLArrowStreamInner::Channel(source),
        }
    }

    /// Create a [`MySQLArrowStream`] over pre-built [`RecordBatch`]es, preserving `schema()` even
    /// when `batches` is empty.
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
            inner: MySQLArrowStreamInner::Batches(source),
        }
    }

    /// Create an incrementally chunked [`MySQLArrowStream`] from decoded MySQL `columns` and
    /// `rows`, preserving the declared schema when `rows` is empty.
    #[must_use]
    pub fn from_rows(
        columns: &[(String, u8)],
        rows: Vec<Vec<DecodedCell>>,
        batch_size: usize,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        let (schema, kinds) = infer_result_set_schema(columns, &rows);
        Self {
            schema,
            cancel,
            inner: MySQLArrowStreamInner::ChunkedRows {
                kinds,
                rows,
                offset: 0,
                batch_size: batch_size.max(1),
                cancelled: None,
                exhausted: false,
            },
        }
    }

    /// Create an incrementally chunked [`MySQLArrowStream`] from a [`DecodedResultSet`].
    #[must_use]
    pub fn from_result_set(
        result_set: DecodedResultSet,
        batch_size: usize,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        Self::from_rows(&result_set.columns, result_set.rows, batch_size, cancel)
    }

    /// Pair this stream with a [`MySQLCancelHandle`] so out-of-band `cancel()` signals abort
    /// subsequent chunk pulls with [`TransportError::Cancelled`].
    #[must_use]
    pub fn with_mysql_cancel(mut self, handle: MySQLCancelHandle) -> Self {
        if let MySQLArrowStreamInner::ChunkedRows { cancelled, .. } = &mut self.inner {
            *cancelled = Some(handle.cancelled_flag());
        }
        self.cancel = Some(Arc::new(handle));
        self
    }

    /// Attach or replace the stream's out-of-band [`CancelHandle`].
    #[must_use]
    pub fn with_cancel(mut self, cancel: Arc<dyn CancelHandle>) -> Self {
        self.cancel = Some(cancel);
        self
    }
}

impl ArrowStreamSource for MySQLArrowStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn poll_next_batch(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        let schema = Arc::clone(&self.schema);
        match &mut self.inner {
            MySQLArrowStreamInner::Channel(source) => Pin::new(source).poll_next_batch(cx),
            MySQLArrowStreamInner::Batches(source) => Pin::new(source).poll_next_batch(cx),
            MySQLArrowStreamInner::ChunkedRows {
                kinds,
                rows,
                offset,
                batch_size,
                cancelled,
                exhausted,
            } => {
                if *exhausted {
                    return Poll::Ready(None);
                }
                if cancelled
                    .as_ref()
                    .is_some_and(|flag| flag.load(Ordering::Acquire))
                {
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
                match build_record_batch(&schema, kinds, chunk) {
                    Ok(batch) => Poll::Ready(Some(Ok(batch))),
                    Err(err) => {
                        *exhausted = true;
                        Poll::Ready(Some(Err(mysql_error_to_transport(err))))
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
    use vertebra_db::arrow_shm::ShmArrowFrameHeader;

    use super::*;

    #[test]
    fn test_encode_and_decode_arrow_ipc_roundtrip_all_types() {
        let columns = vec![
            ("id".to_string(), ColumnType::MYSQL_TYPE_LONGLONG as u8),
            ("flag".to_string(), ColumnType::MYSQL_TYPE_TINY as u8),
            ("big_u".to_string(), ColumnType::MYSQL_TYPE_LONGLONG as u8),
            ("score".to_string(), ColumnType::MYSQL_TYPE_DOUBLE as u8),
            ("price".to_string(), ColumnType::MYSQL_TYPE_NEWDECIMAL as u8),
            ("d_val".to_string(), ColumnType::MYSQL_TYPE_DATE as u8),
            ("dt_val".to_string(), ColumnType::MYSQL_TYPE_DATETIME as u8),
            ("t_val".to_string(), ColumnType::MYSQL_TYPE_TIME as u8),
            ("raw_bin".to_string(), ColumnType::MYSQL_TYPE_BLOB as u8),
            ("label".to_string(), ColumnType::MYSQL_TYPE_VAR_STRING as u8),
        ];
        let rows = vec![
            vec![
                DecodedCell::Int(1),
                DecodedCell::Bool(true),
                DecodedCell::UInt(10_000_000_000_000_000_000),
                DecodedCell::Float(12.5),
                DecodedCell::Decimal("99.125".to_string()),
                DecodedCell::Date(2026, 11, 9),
                DecodedCell::DateTime(2026, 11, 9, 15, 30, 0, 500_000),
                DecodedCell::Time(false, 0, 8, 15, 30, 0),
                DecodedCell::Bytes(vec![1, 2, 3]),
                DecodedCell::Text("alpha".to_string()),
            ],
            vec![
                DecodedCell::Int(2),
                DecodedCell::Null,
                DecodedCell::Null,
                DecodedCell::Null,
                DecodedCell::Null,
                DecodedCell::Null,
                DecodedCell::Null,
                DecodedCell::Null,
                DecodedCell::Null,
                DecodedCell::Text("beta".to_string()),
            ],
        ];

        let ArrowIpcDelivery::Shm {
            shm_name,
            byte_len,
            row_count,
            region,
        } = encode_result_set_to_arrow(&columns, &rows, 1024, 0).expect("encode to shm")
        else {
            panic!("threshold_rows=0 must always use shared memory");
        };
        assert!(shm_name.starts_with("/vtb-my-"));
        assert!(
            shm_name.len() <= 31,
            "SHM name too long: {} ({})",
            shm_name,
            shm_name.len()
        );
        assert!(byte_len > 0);
        assert_eq!(row_count, 2);

        // SAFETY: `region` was initialized by `encode_result_set_to_arrow` and is immutable.
        let slice = unsafe { region.as_slice() };
        let (decoded_cols, decoded_rows) =
            decode_arrow_ipc_to_mysql_rows(&slice[..ShmArrowFrameHeader::SIZE + byte_len], None)
                .expect("decode from vtbarrow frame");
        assert_eq!(decoded_cols.len(), 10);
        assert_eq!(decoded_rows.len(), 2);
        assert_eq!(decoded_rows[0][0], Value::Int(1));
        assert_eq!(decoded_rows[0][4], Value::Bytes(b"99.125".to_vec()));
        assert_eq!(decoded_rows[0][5], Value::Date(2026, 11, 9, 0, 0, 0, 0));
        assert_eq!(
            decoded_rows[0][6],
            Value::Date(2026, 11, 9, 15, 30, 0, 500_000)
        );
        assert_eq!(decoded_rows[0][9], Value::Bytes(b"alpha".to_vec()));
        assert_eq!(decoded_rows[1][1], Value::NULL);
        assert_eq!(decoded_rows[1][9], Value::Bytes(b"beta".to_vec()));
    }

    fn assert_mysql_stream_send_unpin<T: ArrowStreamSource + Send + Unpin>() {}

    #[tokio::test]
    async fn mysql_arrow_stream_multi_batch_zero_row_and_cancel() {
        use vertebra_db::ArrowStreamSourceExt;

        assert_mysql_stream_send_unpin::<MySQLArrowStream>();

        let columns = vec![
            ("id".to_string(), ColumnType::MYSQL_TYPE_LONGLONG as u8),
            ("label".to_string(), ColumnType::MYSQL_TYPE_VAR_STRING as u8),
        ];
        let rows = vec![
            vec![DecodedCell::Int(1), DecodedCell::Text("one".to_string())],
            vec![DecodedCell::Int(2), DecodedCell::Null],
            vec![DecodedCell::Int(3), DecodedCell::Text("three".to_string())],
        ];

        let mut stream = MySQLArrowStream::from_rows(&columns, rows.clone(), 2, None);
        let schema = stream.schema();
        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).name(), "label");
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);

        let b1 = stream.next_batch().await.expect("batch 1").expect("ok");
        assert_eq!(b1.num_rows(), 2);
        let b2 = stream.next_batch().await.expect("batch 2").expect("ok");
        assert_eq!(b2.num_rows(), 1);
        assert!(stream.next_batch().await.is_none());
        assert!(stream.next_batch().await.is_none());

        // Zero-row result preserves declared schema.
        let mut empty = MySQLArrowStream::from_rows(&columns, Vec::new(), 4, None);
        assert_eq!(empty.schema(), schema);
        assert!(empty.next_batch().await.is_none());
        assert_eq!(empty.schema(), schema);

        // MySQLCancelHandle interrupts streaming cleanly with Cancelled.
        let cancel_handle = MySQLCancelHandle::local();
        let mut cancel_stream = MySQLArrowStream::from_rows(&columns, rows, 1, None)
            .with_mysql_cancel(cancel_handle.clone());
        assert_eq!(
            cancel_stream
                .next_batch()
                .await
                .unwrap()
                .unwrap()
                .num_rows(),
            1
        );
        cancel_stream
            .cancel_handle()
            .expect("cancel handle")
            .cancel()
            .await
            .expect("cancel ok");
        assert!(cancel_handle.is_cancelled());
        let err = cancel_stream.next_batch().await.unwrap().unwrap_err();
        assert!(matches!(err, TransportError::Cancelled));
        assert_eq!(err.sqlstate(), Some("57014"));
        assert!(cancel_stream.next_batch().await.is_none());
    }

    #[tokio::test]
    async fn mysql_arrow_stream_channel_and_error_mapping() {
        use vertebra_db::ArrowStreamSourceExt;

        let columns = vec![
            ("id".to_string(), ColumnType::MYSQL_TYPE_LONGLONG as u8),
            ("label".to_string(), ColumnType::MYSQL_TYPE_VAR_STRING as u8),
        ];
        let rows = vec![vec![
            DecodedCell::Int(42),
            DecodedCell::Text("mysql".to_string()),
        ]];
        let (schema, kinds) = infer_result_set_schema(&columns, &rows);
        let batch = build_record_batch(&schema, &kinds, &rows).unwrap();
        let cancel_handle = MySQLCancelHandle::local();

        let (tx, rx) = mpsc::channel(2);
        tx.send(Ok(batch)).await.unwrap();
        tx.send(Err(mysql_error_to_transport(
            MySQLError::from_server_error(1317, Some("70100"), "Query execution was interrupted"),
        )))
        .await
        .unwrap();
        drop(tx);

        let mut stream: Box<dyn ArrowStreamSource> = Box::new(MySQLArrowStream::from_channel(
            Arc::clone(&schema),
            rx,
            Some(Arc::new(cancel_handle.clone())),
        ));
        assert_eq!(stream.schema(), schema);
        stream
            .cancel_handle()
            .expect("cancel handle")
            .cancel()
            .await
            .unwrap();
        assert!(cancel_handle.is_cancelled());

        assert_eq!(stream.next_batch().await.unwrap().unwrap().num_rows(), 1);
        assert!(matches!(
            stream.next_batch().await.unwrap().unwrap_err(),
            TransportError::Cancelled
        ));
        assert!(stream.next_batch().await.is_none());

        assert!(matches!(
            mysql_error_to_transport(MySQLError::cancelled("cancelled")),
            TransportError::Cancelled
        ));
        assert!(matches!(
            mysql_error_to_transport(MySQLError::from_server_error(
                2006,
                Some("08S01"),
                "MySQL server has gone away"
            )),
            TransportError::Closed
        ));
        assert!(matches!(
            mysql_error_to_transport(MySQLError::connection("connection refused")),
            TransportError::Io(_)
        ));
        assert!(matches!(
            mysql_error_to_transport(MySQLError::data("data truncated")),
            TransportError::InvalidConfig(_)
        ));
        assert!(matches!(
            mysql_error_to_transport(MySQLError::config("invalid dsn")),
            TransportError::InvalidConfig(_)
        ));
        assert!(matches!(
            mysql_error_to_transport(MySQLError::protocol("RecordBatch schema error")),
            TransportError::Io(_)
        ));
    }
}
