//! Inline/columnar Databricks rows to Arrow SHM conversion and Arrow IPC stream to row decoding.

use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder,
    Float64Builder, Int8Builder, Int16Builder, Int32Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    Decimal256Array, FixedSizeBinaryArray, FixedSizeListArray, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray, LargeListArray,
    LargeStringArray, ListArray, MapArray, NullArray, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use bytes::Bytes;
use chrono::{DateTime, Duration as ChronoDuration, NaiveDate, NaiveDateTime};
use serde_json::{Map as JsonMap, Number as JsonNumber, Value as JsonValue};
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_ffi::{decode_arrow_ipc, unpack_dictionary_batch};
use vertebra_db::arrow_shm::ShmArrowStreamWriter;

use crate::arrow_ipc::{
    DEFAULT_SHM_INITIAL_CAPACITY, arrow_schema_from_columns, encode_empty_schema_ipc,
    next_databricks_shm_name,
};
use crate::codec::{DatabricksCellValue, DatabricksColumnSchema};
use crate::errors::DatabricksError;

fn unix_epoch_date() -> NaiveDate {
    NaiveDate::from_ymd_opt(1970, 1, 1).expect("1970-01-01 is a valid date")
}

fn parse_decimal128_str(raw: &str, precision: u8, scale: i8) -> Result<i128, DatabricksError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(DatabricksError::Codec(
            "empty DECIMAL string value".to_string(),
        ));
    }
    let (neg, unsigned) = if let Some(rest) = trimmed.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = trimmed.strip_prefix('+') {
        (false, rest)
    } else {
        (false, trimmed)
    };

    let (int_part, frac_part) = match unsigned.split_once('.') {
        Some((i, f)) => (i, f),
        None => (unsigned, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return Err(DatabricksError::Codec(format!(
            "invalid DECIMAL value `{raw}`"
        )));
    }
    if !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(DatabricksError::Codec(format!(
            "invalid DECIMAL value `{raw}`"
        )));
    }

    let mut combined = String::with_capacity(int_part.len() + frac_part.len() + 8);
    combined.push_str(int_part);
    if scale >= 0 {
        let target_frac = scale as usize;
        if frac_part.len() > target_frac {
            let extra = &frac_part[target_frac..];
            if extra.bytes().any(|b| b != b'0') {
                return Err(DatabricksError::Codec(format!(
                    "DECIMAL value `{raw}` exceeds scale {scale}"
                )));
            }
            combined.push_str(&frac_part[..target_frac]);
        } else {
            combined.push_str(frac_part);
            for _ in frac_part.len()..target_frac {
                combined.push('0');
            }
        }
    } else {
        if !frac_part.is_empty() && frac_part.bytes().any(|b| b != b'0') {
            return Err(DatabricksError::Codec(format!(
                "DECIMAL value `{raw}` has fractional digits for negative scale {scale}"
            )));
        }
        let drop_digits = (-scale) as usize;
        if combined.len() <= drop_digits {
            combined.clear();
            combined.push('0');
        } else {
            combined.truncate(combined.len() - drop_digits);
        }
    }

    let sig = combined.trim_start_matches('0');
    if sig.len() > usize::from(precision) {
        return Err(DatabricksError::Codec(format!(
            "DECIMAL value `{raw}` exceeds precision {precision}"
        )));
    }
    let abs_val = if sig.is_empty() {
        0i128
    } else {
        sig.parse::<i128>()
            .map_err(|e| DatabricksError::Codec(format!("invalid DECIMAL `{raw}`: {e}")))?
    };
    Ok(if neg { -abs_val } else { abs_val })
}

fn parse_date32_str(raw: &str) -> Result<i32, DatabricksError> {
    let date = NaiveDate::parse_from_str(raw.trim(), "%Y-%m-%d")
        .map_err(|e| DatabricksError::Codec(format!("invalid DATE `{raw}`: {e}")))?;
    let days = (date - unix_epoch_date()).num_days();
    i32::try_from(days).map_err(|_| DatabricksError::Codec(format!("DATE `{raw}` out of range")))
}

fn parse_timestamp_micros_str(raw: &str) -> Result<i64, DatabricksError> {
    let trimmed = raw.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Ok(dt.timestamp_micros());
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f%#z",
        "%Y-%m-%dT%H:%M:%S%.f%#z",
        "%Y-%m-%d %H:%M:%S%#z",
    ] {
        if let Ok(dt) = DateTime::parse_from_str(trimmed, fmt) {
            return Ok(dt.timestamp_micros());
        }
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, fmt) {
            return Ok(ndt.and_utc().timestamp_micros());
        }
    }
    Err(DatabricksError::Codec(format!("invalid TIMESTAMP `{raw}`")))
}

fn cell_as_i64(cell: &DatabricksCellValue, col_name: &str) -> Result<i64, DatabricksError> {
    match cell {
        DatabricksCellValue::Int64(n) => Ok(*n),
        DatabricksCellValue::String(s) => s.trim().parse::<i64>().map_err(|e| {
            DatabricksError::Codec(format!(
                "invalid integer `{s}` for column `{col_name}`: {e}"
            ))
        }),
        other => Err(DatabricksError::Codec(format!(
            "cannot convert {other:?} to integer for column `{col_name}`"
        ))),
    }
}

fn build_column_array(
    field: &Field,
    rows: &[Vec<DatabricksCellValue>],
    col_idx: usize,
) -> Result<ArrayRef, DatabricksError> {
    let col_name = field.name();
    match field.data_type() {
        DataType::Boolean => {
            let mut b = BooleanBuilder::with_capacity(rows.len());
            for row in rows {
                match &row[col_idx] {
                    DatabricksCellValue::Null => b.append_null(),
                    DatabricksCellValue::Bool(v) => b.append_value(*v),
                    DatabricksCellValue::String(s) => {
                        match s.trim().to_ascii_lowercase().as_str() {
                            "true" | "1" => b.append_value(true),
                            "false" | "0" => b.append_value(false),
                            other => {
                                return Err(DatabricksError::Codec(format!(
                                    "invalid BOOLEAN `{other}` for column `{col_name}`"
                                )));
                            }
                        }
                    }
                    other => {
                        return Err(DatabricksError::Codec(format!(
                            "cannot convert {other:?} to BOOLEAN for column `{col_name}`"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int8 => {
            let mut b = Int8Builder::with_capacity(rows.len());
            for row in rows {
                if matches!(row[col_idx], DatabricksCellValue::Null) {
                    b.append_null();
                } else {
                    let v = i8::try_from(cell_as_i64(&row[col_idx], col_name)?).map_err(|_| {
                        DatabricksError::Codec(format!("INT8 overflow in column `{col_name}`"))
                    })?;
                    b.append_value(v);
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int16 => {
            let mut b = Int16Builder::with_capacity(rows.len());
            for row in rows {
                if matches!(row[col_idx], DatabricksCellValue::Null) {
                    b.append_null();
                } else {
                    let v = i16::try_from(cell_as_i64(&row[col_idx], col_name)?).map_err(|_| {
                        DatabricksError::Codec(format!("INT16 overflow in column `{col_name}`"))
                    })?;
                    b.append_value(v);
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int32 => {
            let mut b = Int32Builder::with_capacity(rows.len());
            for row in rows {
                if matches!(row[col_idx], DatabricksCellValue::Null) {
                    b.append_null();
                } else {
                    let v = i32::try_from(cell_as_i64(&row[col_idx], col_name)?).map_err(|_| {
                        DatabricksError::Codec(format!("INT32 overflow in column `{col_name}`"))
                    })?;
                    b.append_value(v);
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int64 => {
            let mut b = Int64Builder::with_capacity(rows.len());
            for row in rows {
                if matches!(row[col_idx], DatabricksCellValue::Null) {
                    b.append_null();
                } else {
                    b.append_value(cell_as_i64(&row[col_idx], col_name)?);
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Float32 => {
            let mut b = Float32Builder::with_capacity(rows.len());
            for row in rows {
                match &row[col_idx] {
                    DatabricksCellValue::Null => b.append_null(),
                    DatabricksCellValue::Float64(v) => b.append_value(*v as f32),
                    DatabricksCellValue::Int64(v) => b.append_value(*v as f32),
                    DatabricksCellValue::String(s) => {
                        let parsed = s.trim().parse::<f32>().map_err(|e| {
                            DatabricksError::Codec(format!(
                                "invalid FLOAT `{s}` for column `{col_name}`: {e}"
                            ))
                        })?;
                        b.append_value(parsed);
                    }
                    other => {
                        return Err(DatabricksError::Codec(format!(
                            "cannot convert {other:?} to FLOAT for column `{col_name}`"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Float64 => {
            let mut b = Float64Builder::with_capacity(rows.len());
            for row in rows {
                match &row[col_idx] {
                    DatabricksCellValue::Null => b.append_null(),
                    DatabricksCellValue::Float64(v) => b.append_value(*v),
                    DatabricksCellValue::Int64(v) => b.append_value(*v as f64),
                    DatabricksCellValue::String(s) => {
                        let parsed = s.trim().parse::<f64>().map_err(|e| {
                            DatabricksError::Codec(format!(
                                "invalid DOUBLE `{s}` for column `{col_name}`: {e}"
                            ))
                        })?;
                        b.append_value(parsed);
                    }
                    other => {
                        return Err(DatabricksError::Codec(format!(
                            "cannot convert {other:?} to DOUBLE for column `{col_name}`"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Decimal128(precision, scale) => {
            let mut b = Decimal128Builder::with_capacity(rows.len())
                .with_data_type(DataType::Decimal128(*precision, *scale));
            for row in rows {
                match &row[col_idx] {
                    DatabricksCellValue::Null => b.append_null(),
                    DatabricksCellValue::String(s) => {
                        b.append_value(parse_decimal128_str(s, *precision, *scale)?);
                    }
                    DatabricksCellValue::Int64(n) => {
                        b.append_value(parse_decimal128_str(&n.to_string(), *precision, *scale)?);
                    }
                    other => {
                        return Err(DatabricksError::Codec(format!(
                            "cannot convert {other:?} to DECIMAL for column `{col_name}`"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Binary => {
            let mut b = BinaryBuilder::new();
            for row in rows {
                match &row[col_idx] {
                    DatabricksCellValue::Null => b.append_null(),
                    DatabricksCellValue::Bytes(bytes) => b.append_value(bytes),
                    DatabricksCellValue::String(s) => b.append_value(s.as_bytes()),
                    other => {
                        return Err(DatabricksError::Codec(format!(
                            "cannot convert {other:?} to BINARY for column `{col_name}`"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Date32 => {
            let mut b = Date32Builder::with_capacity(rows.len());
            for row in rows {
                match &row[col_idx] {
                    DatabricksCellValue::Null => b.append_null(),
                    DatabricksCellValue::String(s) => b.append_value(parse_date32_str(s)?),
                    DatabricksCellValue::Int64(d) => {
                        let days = i32::try_from(*d).map_err(|_| {
                            DatabricksError::Codec(format!("DATE overflow in column `{col_name}`"))
                        })?;
                        b.append_value(days);
                    }
                    other => {
                        return Err(DatabricksError::Codec(format!(
                            "cannot convert {other:?} to DATE for column `{col_name}`"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            let mut b = TimestampMicrosecondBuilder::with_capacity(rows.len())
                .with_timezone_opt(tz.clone());
            for row in rows {
                match &row[col_idx] {
                    DatabricksCellValue::Null => b.append_null(),
                    DatabricksCellValue::String(s) => {
                        b.append_value(parse_timestamp_micros_str(s)?);
                    }
                    DatabricksCellValue::Int64(micros) => b.append_value(*micros),
                    other => {
                        return Err(DatabricksError::Codec(format!(
                            "cannot convert {other:?} to TIMESTAMP for column `{col_name}`"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Null => Ok(Arc::new(NullArray::new(rows.len()))),
        _ => {
            let mut b = StringBuilder::new();
            for row in rows {
                match &row[col_idx] {
                    DatabricksCellValue::Null => b.append_null(),
                    DatabricksCellValue::String(s) | DatabricksCellValue::Json(s) => {
                        b.append_value(s);
                    }
                    DatabricksCellValue::Bool(v) => {
                        b.append_value(if *v { "true" } else { "false" });
                    }
                    DatabricksCellValue::Int64(n) => b.append_value(n.to_string()),
                    DatabricksCellValue::Float64(f) => b.append_value(f.to_string()),
                    DatabricksCellValue::Bytes(bytes) => b.append_value(BASE64_STD.encode(bytes)),
                }
            }
            Ok(Arc::new(b.finish()))
        }
    }
}

/// Convert inline REST or columnar Thrift rows into a typed Arrow `VTBARROW` SHM region.
pub fn write_inline_result_to_shm(
    schema: &[DatabricksColumnSchema],
    rows: &[Vec<DatabricksCellValue>],
) -> Result<(String, usize, usize, Arc<ShmRegion>), DatabricksError> {
    let arrow_schema = Arc::new(arrow_schema_from_columns(schema));
    let shm_name = next_databricks_shm_name();

    if rows.is_empty() {
        let empty_ipc = encode_empty_schema_ipc(&arrow_schema)?;
        let writer =
            ShmArrowStreamWriter::create(&shm_name, DEFAULT_SHM_INITIAL_CAPACITY, &empty_ipc)
                .map_err(DatabricksError::Shm)?;
        let (final_name, byte_len, region) =
            writer.finish_unregistered().map_err(DatabricksError::Shm)?;
        return Ok((final_name, byte_len, 0, region));
    }

    for (row_idx, row) in rows.iter().enumerate() {
        if row.len() != schema.len() {
            return Err(DatabricksError::Codec(format!(
                "inline row {row_idx} has {} column(s), expected {}",
                row.len(),
                schema.len()
            )));
        }
    }

    let mut columns = Vec::with_capacity(arrow_schema.fields().len());
    for (col_idx, field) in arrow_schema.fields().iter().enumerate() {
        columns.push(build_column_array(field, rows, col_idx)?);
    }

    let batch = RecordBatch::try_new(Arc::clone(&arrow_schema), columns).map_err(|err| {
        DatabricksError::Codec(format!("failed to construct Arrow RecordBatch: {err}"))
    })?;

    let mut ipc_writer = StreamWriter::try_new(Vec::new(), &arrow_schema)
        .map_err(|err| DatabricksError::Codec(format!("failed to encode Arrow stream: {err}")))?;
    ipc_writer
        .write(&batch)
        .map_err(|err| DatabricksError::Codec(format!("failed to write Arrow batch: {err}")))?;
    ipc_writer
        .finish()
        .map_err(|err| DatabricksError::Codec(format!("failed to finish Arrow stream: {err}")))?;
    let ipc_bytes = ipc_writer
        .into_inner()
        .map_err(|err| DatabricksError::Codec(format!("failed to extract Arrow IPC: {err}")))?;

    let mut shm_writer = ShmArrowStreamWriter::create(&shm_name, DEFAULT_SHM_INITIAL_CAPACITY, &[])
        .map_err(DatabricksError::Shm)?;
    shm_writer
        .append_raw_stream_chunk(&ipc_bytes, rows.len())
        .map_err(DatabricksError::Shm)?;
    let total_rows = shm_writer.row_count();
    let (final_name, byte_len, region) = shm_writer
        .finish_unregistered()
        .map_err(DatabricksError::Shm)?;
    Ok((final_name, byte_len, total_rows, region))
}

fn format_decimal128(value: i128, scale: i8) -> String {
    if scale == 0 {
        return value.to_string();
    }
    if scale < 0 {
        let zeros = "0".repeat((-scale) as usize);
        return format!("{value}{zeros}");
    }
    let scale_usize = scale as usize;
    let negative = value < 0;
    let digits = value.unsigned_abs().to_string();
    let formatted = if digits.len() <= scale_usize {
        let pad = "0".repeat(scale_usize - digits.len());
        format!("0.{pad}{digits}")
    } else {
        let split = digits.len() - scale_usize;
        format!("{}.{}", &digits[..split], &digits[split..])
    };
    if negative {
        format!("-{formatted}")
    } else {
        formatted
    }
}

fn format_date32(days: i32) -> String {
    (unix_epoch_date() + ChronoDuration::days(i64::from(days)))
        .format("%Y-%m-%d")
        .to_string()
}

fn format_timestamp(value: i64, unit: &TimeUnit, tz: Option<&str>) -> String {
    let dt_opt = match unit {
        TimeUnit::Second => DateTime::from_timestamp(value, 0),
        TimeUnit::Millisecond => DateTime::from_timestamp_millis(value),
        TimeUnit::Microsecond => DateTime::from_timestamp_micros(value),
        TimeUnit::Nanosecond => Some(DateTime::from_timestamp_nanos(value)),
    };
    let Some(dt) = dt_opt else {
        return value.to_string();
    };
    if tz.is_some() {
        if dt.timestamp_subsec_nanos() == 0 {
            dt.format("%Y-%m-%dT%H:%M:%SZ").to_string()
        } else {
            dt.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string()
        }
    } else if dt.timestamp_subsec_nanos() == 0 {
        dt.format("%Y-%m-%dT%H:%M:%S").to_string()
    } else {
        dt.format("%Y-%m-%dT%H:%M:%S%.6f").to_string()
    }
}

fn arrow_cell_to_json(array: &dyn Array, row: usize) -> Result<JsonValue, DatabricksError> {
    if array.is_null(row) {
        return Ok(JsonValue::Null);
    }
    match array.data_type() {
        DataType::Boolean => Ok(JsonValue::Bool(
            array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("BooleanArray")
                .value(row),
        )),
        DataType::Int8 => Ok(JsonValue::from(
            array
                .as_any()
                .downcast_ref::<Int8Array>()
                .expect("Int8Array")
                .value(row),
        )),
        DataType::Int16 => Ok(JsonValue::from(
            array
                .as_any()
                .downcast_ref::<Int16Array>()
                .expect("Int16Array")
                .value(row),
        )),
        DataType::Int32 => Ok(JsonValue::from(
            array
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("Int32Array")
                .value(row),
        )),
        DataType::Int64 => Ok(JsonValue::from(
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64Array")
                .value(row),
        )),
        DataType::UInt8 => Ok(JsonValue::from(
            array
                .as_any()
                .downcast_ref::<UInt8Array>()
                .expect("UInt8Array")
                .value(row),
        )),
        DataType::UInt16 => Ok(JsonValue::from(
            array
                .as_any()
                .downcast_ref::<UInt16Array>()
                .expect("UInt16Array")
                .value(row),
        )),
        DataType::UInt32 => Ok(JsonValue::from(
            array
                .as_any()
                .downcast_ref::<UInt32Array>()
                .expect("UInt32Array")
                .value(row),
        )),
        DataType::UInt64 => Ok(JsonValue::from(
            array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("UInt64Array")
                .value(row),
        )),
        DataType::Float32 => {
            let v = f64::from(
                array
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .expect("Float32Array")
                    .value(row),
            );
            Ok(JsonNumber::from_f64(v).map_or(JsonValue::Null, JsonValue::Number))
        }
        DataType::Float64 => {
            let v = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("Float64Array")
                .value(row);
            Ok(JsonNumber::from_f64(v).map_or(JsonValue::Null, JsonValue::Number))
        }
        DataType::Utf8 => Ok(JsonValue::String(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("StringArray")
                .value(row)
                .to_string(),
        )),
        DataType::LargeUtf8 => Ok(JsonValue::String(
            array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .expect("LargeStringArray")
                .value(row)
                .to_string(),
        )),
        DataType::Binary => Ok(JsonValue::String(
            BASE64_STD.encode(
                array
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .expect("BinaryArray")
                    .value(row),
            ),
        )),
        DataType::LargeBinary => Ok(JsonValue::String(
            BASE64_STD.encode(
                array
                    .as_any()
                    .downcast_ref::<LargeBinaryArray>()
                    .expect("LargeBinaryArray")
                    .value(row),
            ),
        )),
        DataType::Decimal128(_, scale) => {
            let val = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("Decimal128Array")
                .value(row);
            Ok(JsonValue::String(format_decimal128(val, *scale)))
        }
        DataType::Date32 => {
            let days = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .expect("Date32Array")
                .value(row);
            Ok(JsonValue::String(format_date32(days)))
        }
        DataType::Timestamp(unit, tz) => {
            let raw = match unit {
                TimeUnit::Second => array
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .expect("TimestampSecondArray")
                    .value(row),
                TimeUnit::Millisecond => array
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .expect("TimestampMillisecondArray")
                    .value(row),
                TimeUnit::Microsecond => array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .expect("TimestampMicrosecondArray")
                    .value(row),
                TimeUnit::Nanosecond => array
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .expect("TimestampNanosecondArray")
                    .value(row),
            };
            Ok(JsonValue::String(format_timestamp(
                raw,
                unit,
                tz.as_deref(),
            )))
        }
        DataType::List(_) => {
            let list = array
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("ListArray");
            let values = list.value(row);
            let mut items = Vec::with_capacity(values.len());
            for i in 0..values.len() {
                items.push(arrow_cell_to_json(values.as_ref(), i)?);
            }
            Ok(JsonValue::Array(items))
        }
        DataType::LargeList(_) => {
            let list = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .expect("LargeListArray");
            let values = list.value(row);
            let mut items = Vec::with_capacity(values.len());
            for i in 0..values.len() {
                items.push(arrow_cell_to_json(values.as_ref(), i)?);
            }
            Ok(JsonValue::Array(items))
        }
        DataType::FixedSizeList(_, _) => {
            let list = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .expect("FixedSizeListArray");
            let values = list.value(row);
            let mut items = Vec::with_capacity(values.len());
            for i in 0..values.len() {
                items.push(arrow_cell_to_json(values.as_ref(), i)?);
            }
            Ok(JsonValue::Array(items))
        }
        DataType::Struct(fields) => {
            let st = array
                .as_any()
                .downcast_ref::<StructArray>()
                .expect("StructArray");
            let mut obj = JsonMap::with_capacity(fields.len());
            for (idx, f) in fields.iter().enumerate() {
                obj.insert(
                    f.name().clone(),
                    arrow_cell_to_json(st.column(idx).as_ref(), row)?,
                );
            }
            Ok(JsonValue::Object(obj))
        }
        DataType::Map(_, _) => {
            let map = array.as_any().downcast_ref::<MapArray>().expect("MapArray");
            let entry_struct = map.value(row);
            let keys = entry_struct.column(0);
            let vals = entry_struct.column(1);
            let mut obj = JsonMap::with_capacity(entry_struct.len());
            for i in 0..entry_struct.len() {
                let key_json = arrow_cell_to_json(keys.as_ref(), i)?;
                let key_str = match key_json {
                    JsonValue::String(s) => s,
                    other => other.to_string(),
                };
                obj.insert(key_str, arrow_cell_to_json(vals.as_ref(), i)?);
            }
            Ok(JsonValue::Object(obj))
        }
        DataType::Null => Ok(JsonValue::Null),
        other => Err(DatabricksError::Codec(format!(
            "unsupported nested Arrow data type {other}"
        ))),
    }
}

fn arrow_cell_to_value(
    array: &dyn Array,
    row: usize,
) -> Result<DatabricksCellValue, DatabricksError> {
    if array.is_null(row) {
        return Ok(DatabricksCellValue::Null);
    }
    match array.data_type() {
        DataType::Null => Ok(DatabricksCellValue::Null),
        DataType::Boolean => Ok(DatabricksCellValue::Bool(
            array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("BooleanArray")
                .value(row),
        )),
        DataType::Int8 => Ok(DatabricksCellValue::Int64(i64::from(
            array
                .as_any()
                .downcast_ref::<Int8Array>()
                .expect("Int8Array")
                .value(row),
        ))),
        DataType::Int16 => Ok(DatabricksCellValue::Int64(i64::from(
            array
                .as_any()
                .downcast_ref::<Int16Array>()
                .expect("Int16Array")
                .value(row),
        ))),
        DataType::Int32 => Ok(DatabricksCellValue::Int64(i64::from(
            array
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("Int32Array")
                .value(row),
        ))),
        DataType::Int64 => Ok(DatabricksCellValue::Int64(
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64Array")
                .value(row),
        )),
        DataType::UInt8 => Ok(DatabricksCellValue::Int64(i64::from(
            array
                .as_any()
                .downcast_ref::<UInt8Array>()
                .expect("UInt8Array")
                .value(row),
        ))),
        DataType::UInt16 => Ok(DatabricksCellValue::Int64(i64::from(
            array
                .as_any()
                .downcast_ref::<UInt16Array>()
                .expect("UInt16Array")
                .value(row),
        ))),
        DataType::UInt32 => Ok(DatabricksCellValue::Int64(i64::from(
            array
                .as_any()
                .downcast_ref::<UInt32Array>()
                .expect("UInt32Array")
                .value(row),
        ))),
        DataType::UInt64 => {
            let v = array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("UInt64Array")
                .value(row);
            match i64::try_from(v) {
                Ok(n) => Ok(DatabricksCellValue::Int64(n)),
                Err(_) => Ok(DatabricksCellValue::String(v.to_string())),
            }
        }
        DataType::Float32 => Ok(DatabricksCellValue::Float64(f64::from(
            array
                .as_any()
                .downcast_ref::<Float32Array>()
                .expect("Float32Array")
                .value(row),
        ))),
        DataType::Float64 => Ok(DatabricksCellValue::Float64(
            array
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("Float64Array")
                .value(row),
        )),
        DataType::Utf8 => Ok(DatabricksCellValue::String(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("StringArray")
                .value(row)
                .to_string(),
        )),
        DataType::LargeUtf8 => Ok(DatabricksCellValue::String(
            array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .expect("LargeStringArray")
                .value(row)
                .to_string(),
        )),
        DataType::Binary => Ok(DatabricksCellValue::Bytes(
            array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .expect("BinaryArray")
                .value(row)
                .to_vec(),
        )),
        DataType::LargeBinary => Ok(DatabricksCellValue::Bytes(
            array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .expect("LargeBinaryArray")
                .value(row)
                .to_vec(),
        )),
        DataType::FixedSizeBinary(_) => Ok(DatabricksCellValue::Bytes(
            array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .expect("FixedSizeBinaryArray")
                .value(row)
                .to_vec(),
        )),
        DataType::Decimal128(_, scale) => {
            let val = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("Decimal128Array")
                .value(row);
            Ok(DatabricksCellValue::String(format_decimal128(val, *scale)))
        }
        DataType::Decimal256(_, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<Decimal256Array>()
                .expect("Decimal256Array");
            Ok(DatabricksCellValue::String(arr.value_as_string(row)))
        }
        DataType::Date32 => {
            let days = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .expect("Date32Array")
                .value(row);
            Ok(DatabricksCellValue::String(format_date32(days)))
        }
        DataType::Date64 => {
            let ms = array
                .as_any()
                .downcast_ref::<Date64Array>()
                .expect("Date64Array")
                .value(row);
            let formatted = DateTime::from_timestamp_millis(ms)
                .map(|dt| dt.format("%Y-%m-%d").to_string())
                .unwrap_or_else(|| ms.to_string());
            Ok(DatabricksCellValue::String(formatted))
        }
        DataType::Timestamp(unit, tz) => {
            let raw = match unit {
                TimeUnit::Second => array
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .expect("TimestampSecondArray")
                    .value(row),
                TimeUnit::Millisecond => array
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .expect("TimestampMillisecondArray")
                    .value(row),
                TimeUnit::Microsecond => array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .expect("TimestampMicrosecondArray")
                    .value(row),
                TimeUnit::Nanosecond => array
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .expect("TimestampNanosecondArray")
                    .value(row),
            };
            Ok(DatabricksCellValue::String(format_timestamp(
                raw,
                unit,
                tz.as_deref(),
            )))
        }
        DataType::List(_)
        | DataType::LargeList(_)
        | DataType::FixedSizeList(_, _)
        | DataType::Struct(_)
        | DataType::Map(_, _) => {
            let val = arrow_cell_to_json(array, row)?;
            Ok(DatabricksCellValue::Json(val.to_string()))
        }
        other => Err(DatabricksError::Codec(format!(
            "unsupported Arrow data type {other}"
        ))),
    }
}

fn columns_from_arrow_schema(schema: &Schema) -> Vec<DatabricksColumnSchema> {
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(position, field)| {
            let (type_name, type_text, type_precision, type_scale) = match field.data_type() {
                DataType::Boolean => ("BOOLEAN".into(), "BOOLEAN".into(), None, None),
                DataType::Int8 => ("BYTE".into(), "TINYINT".into(), None, None),
                DataType::Int16 => ("SHORT".into(), "SMALLINT".into(), None, None),
                DataType::Int32 => ("INT".into(), "INT".into(), None, None),
                DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64 => ("LONG".into(), "BIGINT".into(), None, None),
                DataType::Float32 => ("FLOAT".into(), "FLOAT".into(), None, None),
                DataType::Float64 => ("DOUBLE".into(), "DOUBLE".into(), None, None),
                DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => (
                    "DECIMAL".into(),
                    format!("DECIMAL({p},{s})"),
                    Some(i64::from(*p)),
                    Some(i64::from(*s)),
                ),
                DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => {
                    ("BINARY".into(), "BINARY".into(), None, None)
                }
                DataType::Date32 | DataType::Date64 => ("DATE".into(), "DATE".into(), None, None),
                DataType::Timestamp(_, Some(_)) => {
                    ("TIMESTAMP".into(), "TIMESTAMP".into(), None, None)
                }
                DataType::Timestamp(_, None) => {
                    ("TIMESTAMP_NTZ".into(), "TIMESTAMP_NTZ".into(), None, None)
                }
                DataType::Null => ("NULL".into(), "VOID".into(), None, None),
                DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _) => {
                    ("ARRAY".into(), "ARRAY".into(), None, None)
                }
                DataType::Map(_, _) => ("MAP".into(), "MAP".into(), None, None),
                DataType::Struct(_) => ("STRUCT".into(), "STRUCT".into(), None, None),
                _ => ("STRING".into(), "STRING".into(), None, None),
            };
            DatabricksColumnSchema {
                name: field.name().clone(),
                type_name,
                type_text,
                position,
                type_precision,
                type_scale,
                nullable: field.is_nullable(),
            }
        })
        .collect()
}

/// Decode one or more Arrow IPC streams into shared Databricks schema descriptors and rows,
/// reusing `vertebra_db::arrow_ffi::decode_arrow_ipc`.
pub fn arrow_streams_to_rows(
    ipc_streams: &[Bytes],
) -> Result<(Vec<DatabricksColumnSchema>, Vec<Vec<DatabricksCellValue>>), DatabricksError> {
    let mut schema: Vec<DatabricksColumnSchema> = Vec::new();
    let mut rows: Vec<Vec<DatabricksCellValue>> = Vec::new();

    for stream in ipc_streams {
        if stream.is_empty() {
            continue;
        }
        let input = decode_arrow_ipc(stream).map_err(DatabricksError::Codec)?;
        if schema.is_empty() && !input.schema().fields().is_empty() {
            schema = columns_from_arrow_schema(&input.schema());
        }
        for batch_res in input {
            let raw_batch = batch_res.map_err(|err| {
                DatabricksError::Codec(format!("failed to decode Arrow IPC batch: {err}"))
            })?;
            let batch = unpack_dictionary_batch(&raw_batch).map_err(|err| {
                DatabricksError::Codec(format!("failed to unpack Arrow dictionary batch: {err}"))
            })?;
            let num_cols = batch.num_columns();
            for row_idx in 0..batch.num_rows() {
                let mut decoded_row = Vec::with_capacity(num_cols);
                for col_idx in 0..num_cols {
                    decoded_row.push(arrow_cell_to_value(
                        batch.column(col_idx).as_ref(),
                        row_idx,
                    )?);
                }
                rows.push(decoded_row);
            }
        }
    }

    Ok((schema, rows))
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use arrow_array::builder::{Int64Builder, ListBuilder};
    use arrow_ipc::reader::StreamReader;
    use vertebra_db::arrow_shm::ShmArrowFrameHeader;

    use super::*;

    fn col(
        position: usize,
        name: &str,
        type_name: &str,
        type_text: &str,
        precision: Option<i64>,
        scale: Option<i64>,
    ) -> DatabricksColumnSchema {
        DatabricksColumnSchema {
            name: name.into(),
            type_name: type_name.into(),
            type_text: type_text.into(),
            position,
            type_precision: precision,
            type_scale: scale,
            nullable: true,
        }
    }

    fn read_region_ipc(region: &Arc<ShmRegion>, byte_len: usize) -> Vec<u8> {
        // SAFETY: Test holds exclusive immutable access to the finalized SHM region.
        let slice = unsafe { region.as_slice() };
        let hdr = ShmArrowFrameHeader::from_slice(&slice[..16]).expect("header");
        assert_eq!(hdr.byte_len as usize, byte_len);
        slice[16..16 + byte_len].to_vec()
    }

    #[test]
    fn inline_rows_write_typed_shm_including_decimal_date_and_empty() {
        let schema = vec![
            col(0, "b", "BOOLEAN", "BOOLEAN", None, None),
            col(1, "i", "LONG", "BIGINT", None, None),
            col(2, "f", "DOUBLE", "DOUBLE", None, None),
            col(3, "s", "STRING", "STRING", None, None),
            col(4, "bin", "BINARY", "BINARY", None, None),
            col(5, "amt", "DECIMAL", "DECIMAL(10,2)", Some(10), Some(2)),
            col(6, "dt", "DATE", "DATE", None, None),
            col(7, "ts", "TIMESTAMP", "TIMESTAMP", None, None),
        ];
        let rows = vec![
            vec![
                DatabricksCellValue::Bool(true),
                DatabricksCellValue::Int64(99),
                DatabricksCellValue::Float64(1.5),
                DatabricksCellValue::String("hello".into()),
                DatabricksCellValue::Bytes(vec![1, 2, 3]),
                DatabricksCellValue::String("123.45".into()),
                DatabricksCellValue::String("2026-12-08".into()),
                DatabricksCellValue::String("2026-12-08T01:02:03Z".into()),
            ],
            vec![
                DatabricksCellValue::Null,
                DatabricksCellValue::Null,
                DatabricksCellValue::Null,
                DatabricksCellValue::Null,
                DatabricksCellValue::Null,
                DatabricksCellValue::Null,
                DatabricksCellValue::Null,
                DatabricksCellValue::Null,
            ],
        ];

        let (shm_name, byte_len, row_count, region) =
            write_inline_result_to_shm(&schema, &rows).expect("write inline shm");
        assert!(shm_name.starts_with("/vtb-dbx-"));
        assert_eq!(row_count, 2);

        let payload = read_region_ipc(&region, byte_len);
        let mut reader = StreamReader::try_new(Cursor::new(payload.clone()), None).expect("reader");
        let batch = reader.next().expect("batch").expect("ok");
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(
            batch.schema().field(5).data_type(),
            &DataType::Decimal128(10, 2)
        );
        assert_eq!(batch.schema().field(6).data_type(), &DataType::Date32);
        drop(region);

        let (decoded_schema, decoded_rows) =
            arrow_streams_to_rows(&[Bytes::from(payload)]).expect("decode back");
        assert_eq!(decoded_schema.len(), 8);
        assert_eq!(decoded_rows.len(), 2);
        assert_eq!(decoded_rows[0][0], DatabricksCellValue::Bool(true));
        assert_eq!(decoded_rows[0][1], DatabricksCellValue::Int64(99));
        assert_eq!(
            decoded_rows[0][5],
            DatabricksCellValue::String("123.45".into())
        );
        assert_eq!(
            decoded_rows[0][6],
            DatabricksCellValue::String("2026-12-08".into())
        );
        assert_eq!(
            decoded_rows[0][7],
            DatabricksCellValue::String("2026-12-08T01:02:03Z".into())
        );
        assert!(
            decoded_rows[1]
                .iter()
                .all(|c| *c == DatabricksCellValue::Null)
        );

        let empty_schema = vec![
            col(0, "x", "INT", "INT", None, None),
            col(1, "y", "STRING", "STRING", None, None),
        ];
        let (_e_name, e_len, e_rows, e_region) =
            write_inline_result_to_shm(&empty_schema, &[]).expect("empty inline shm");
        assert_eq!(e_rows, 0);
        let e_payload = read_region_ipc(&e_region, e_len);
        let e_reader = StreamReader::try_new(Cursor::new(e_payload), None).expect("e reader");
        assert_eq!(e_reader.schema().fields().len(), 2);
        drop(e_region);
    }

    #[test]
    fn arrow_streams_to_rows_concatenates_streams_and_handles_nested_types() {
        let mut list_builder1 = ListBuilder::new(Int64Builder::new());
        list_builder1.values().append_value(10);
        list_builder1.values().append_value(20);
        list_builder1.append(true);
        let list_arr1 = Arc::new(list_builder1.finish());

        let mut list_builder2 = ListBuilder::new(Int64Builder::new());
        list_builder2.append_null();
        let list_arr2 = Arc::new(list_builder2.finish());

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("nums", list_arr1.data_type().clone(), true),
        ]));

        let encode = |batch: &RecordBatch| {
            let mut w = StreamWriter::try_new(Vec::new(), batch.schema_ref()).unwrap();
            w.write(batch).unwrap();
            w.finish().unwrap();
            Bytes::from(w.into_inner().unwrap())
        };

        let s1 = encode(
            &RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![1])), list_arr1],
            )
            .unwrap(),
        );
        let s2 = encode(
            &RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![2])), list_arr2],
            )
            .unwrap(),
        );

        let (cols, rows) = arrow_streams_to_rows(&[s1, s2]).expect("decode 2 streams");
        assert_eq!(cols.len(), 2);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], DatabricksCellValue::Int64(1));
        assert_eq!(rows[0][1], DatabricksCellValue::Json("[10,20]".into()));
        assert_eq!(rows[1][0], DatabricksCellValue::Int64(2));
        assert_eq!(rows[1][1], DatabricksCellValue::Null);

        let (empty_cols, empty_rows) = arrow_streams_to_rows(&[]).expect("empty streams");
        assert!(empty_cols.is_empty());
        assert!(empty_rows.is_empty());
    }
}
