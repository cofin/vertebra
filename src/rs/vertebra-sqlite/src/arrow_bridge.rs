//! Zero-copy VTBARROW shared-memory Arrow IPC streaming and bulk Arrow table ingestion.

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Float32Builder, Float64Builder, Int32Builder,
    Int64Builder, StringBuilder, TimestampMicrosecondBuilder, TimestampMillisecondBuilder,
    TimestampNanosecondBuilder, TimestampSecondBuilder,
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
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use rusqlite::types::ValueRef;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_ffi::{ArrowFfiInput, resolve_column_indices};
use vertebra_db::arrow_shm::write_shm_arrow_region_unregistered;
use vertebra_db::civil::civil_from_days;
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
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Boolean(BooleanBuilder),
    Utf8(StringBuilder),
    Binary(BinaryBuilder),
    Date32(Date32Builder),
    TimestampSeconds(TimestampSecondBuilder),
    TimestampMillis(TimestampMillisecondBuilder),
    TimestampMicros(TimestampMicrosecondBuilder),
    TimestampNanos(TimestampNanosecondBuilder),
}

const fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

const fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

const fn days_from_civil(year: i32, month: u32, day: u32) -> i32 {
    let y = (year as i64) - if month <= 2 { 1 } else { 0 };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400) as u64;
    let m = month as u64;
    let d = day as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    (era * 146_097 + (doe as i64) - 719_468) as i32
}

fn parse_ascii_u32(bytes: &[u8]) -> Option<u32> {
    if bytes.is_empty() {
        return None;
    }
    let mut acc = 0_u32;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        acc = acc.checked_mul(10)?.checked_add(u32::from(b - b'0'))?;
    }
    Some(acc)
}

fn parse_ymd_prefix(s: &str) -> Option<(i32, u32, u32, &str)> {
    let bytes = s.as_bytes();
    if bytes.len() < 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }
    let year = i32::try_from(parse_ascii_u32(&bytes[0..4])?).ok()?;
    let month = parse_ascii_u32(&bytes[5..7])?;
    let day = parse_ascii_u32(&bytes[8..10])?;
    if !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
        return None;
    }
    Some((year, month, day, &s[10..]))
}

fn parse_iso_date_days(s: &str) -> Option<i32> {
    let trimmed = s.trim();
    let (year, month, day, rest) = parse_ymd_prefix(trimmed)?;
    if !rest.is_empty()
        && !rest.starts_with('T')
        && !rest.starts_with('t')
        && !rest.starts_with(' ')
    {
        return None;
    }
    Some(days_from_civil(year, month, day))
}

fn parse_iso_timestamp_micros(s: &str) -> Option<i64> {
    let trimmed = s.trim();
    let (year, month, day, rest) = parse_ymd_prefix(trimmed)?;
    let day_us = i64::from(days_from_civil(year, month, day)) * 86_400_000_000;
    if rest.is_empty() {
        return Some(day_us);
    }
    let time_part = rest
        .strip_prefix('T')
        .or_else(|| rest.strip_prefix('t'))
        .or_else(|| rest.strip_prefix(' '))?;
    let tb = time_part.as_bytes();
    if tb.len() < 5 || tb[2] != b':' {
        return None;
    }
    let hour = i64::from(parse_ascii_u32(&tb[0..2])?);
    let minute = i64::from(parse_ascii_u32(&tb[3..5])?);
    if !(0..=23).contains(&hour) || !(0..=59).contains(&minute) {
        return None;
    }
    let mut after_hm = &time_part[5..];
    let second: i64 = if let Some(sec_rest) = after_hm.strip_prefix(':') {
        let sb = sec_rest.as_bytes();
        if sb.len() < 2 {
            return None;
        }
        let sec = i64::from(parse_ascii_u32(&sb[0..2])?);
        if !(0..=59).contains(&sec) {
            return None;
        }
        after_hm = &sec_rest[2..];
        sec
    } else {
        0
    };

    let mut micros: i64 = 0;
    if let Some(frac_rest) = after_hm.strip_prefix('.') {
        let digits_len = frac_rest
            .as_bytes()
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .count();
        if digits_len == 0 {
            return None;
        }
        let mut scale = 100_000_i64;
        for &b in frac_rest.as_bytes()[..digits_len].iter().take(6) {
            micros += i64::from(b - b'0') * scale;
            scale /= 10;
        }
        after_hm = &frac_rest[digits_len..];
    }

    let offset_us: i64 = if after_hm.is_empty() || after_hm.eq_ignore_ascii_case("z") {
        0
    } else {
        let sign_mult = after_hm
            .strip_prefix('+')
            .map(|_| 1_i64)
            .or_else(|| after_hm.strip_prefix('-').map(|_| -1_i64))?;
        let tz_bytes = &after_hm.as_bytes()[1..];
        let (oh, om) = if let Some(colon) = tz_bytes.iter().position(|&b| b == b':') {
            if colon == 0 || colon + 1 >= tz_bytes.len() {
                return None;
            }
            (
                i64::from(parse_ascii_u32(&tz_bytes[..colon])?),
                i64::from(parse_ascii_u32(&tz_bytes[colon + 1..])?),
            )
        } else if tz_bytes.len() == 4 {
            (
                i64::from(parse_ascii_u32(&tz_bytes[0..2])?),
                i64::from(parse_ascii_u32(&tz_bytes[2..4])?),
            )
        } else if tz_bytes.len() == 2 {
            (i64::from(parse_ascii_u32(tz_bytes)?), 0)
        } else {
            return None;
        };
        if !(0..=23).contains(&oh) || !(0..=59).contains(&om) {
            return None;
        }
        sign_mult * (oh * 3_600 + om * 60) * 1_000_000
    };

    let local_us = day_us + (hour * 3_600 + minute * 60 + second) * 1_000_000 + micros;
    Some(local_us - offset_us)
}

fn parse_sqlite_timestamp(
    val: ValueRef<'_>,
    unit: TimeUnit,
) -> Result<Option<i64>, SqliteClientError> {
    match val {
        ValueRef::Null => Ok(None),
        ValueRef::Integer(i) => Ok(Some(i)),
        ValueRef::Text(t) => {
            let s = std::str::from_utf8(t).map_err(|e| {
                SqliteClientError::data(format!("invalid UTF-8 for Timestamp: {e}"))
            })?;
            let us = parse_iso_timestamp_micros(s).ok_or_else(|| {
                SqliteClientError::data(format!("failed to parse Timestamp `{s}`"))
            })?;
            let scaled = match unit {
                TimeUnit::Second => us.div_euclid(1_000_000),
                TimeUnit::Millisecond => us.div_euclid(1_000),
                TimeUnit::Microsecond => us,
                TimeUnit::Nanosecond => us.checked_mul(1_000).ok_or_else(|| {
                    SqliteClientError::data(format!("Timestamp `{s}` overflows Nanosecond range"))
                })?,
            };
            Ok(Some(scaled))
        }
        ValueRef::Real(_) | ValueRef::Blob(_) => Err(SqliteClientError::data(
            "cannot coerce non-timestamp SQLite value to Timestamp",
        )),
    }
}

impl ColumnBuilder {
    fn normalize_data_type(data_type: &DataType) -> Result<DataType, SqliteClientError> {
        match data_type {
            DataType::Boolean
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Utf8
            | DataType::Binary
            | DataType::Date32
            | DataType::Timestamp(_, _) => Ok(data_type.clone()),
            DataType::Int8 | DataType::Int16 => Ok(DataType::Int32),
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
                Ok(DataType::Int64)
            }
            DataType::LargeUtf8 | DataType::Utf8View => Ok(DataType::Utf8),
            DataType::LargeBinary | DataType::BinaryView => Ok(DataType::Binary),
            other => Err(SqliteClientError::InvalidInput(format!(
                "unsupported Arrow schema hint data type: {other}"
            ))),
        }
    }

    fn new(data_type: &DataType, capacity: usize) -> Self {
        match data_type {
            DataType::Int32 => Self::Int32(Int32Builder::with_capacity(capacity)),
            DataType::Int64 => Self::Int64(Int64Builder::with_capacity(capacity)),
            DataType::Float32 => Self::Float32(Float32Builder::with_capacity(capacity)),
            DataType::Float64 => Self::Float64(Float64Builder::with_capacity(capacity)),
            DataType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(capacity)),
            DataType::Binary => Self::Binary(BinaryBuilder::with_capacity(capacity, capacity * 32)),
            DataType::Date32 => Self::Date32(Date32Builder::with_capacity(capacity)),
            DataType::Timestamp(TimeUnit::Second, tz) => Self::TimestampSeconds(
                TimestampSecondBuilder::with_capacity(capacity).with_timezone_opt(tz.clone()),
            ),
            DataType::Timestamp(TimeUnit::Millisecond, tz) => Self::TimestampMillis(
                TimestampMillisecondBuilder::with_capacity(capacity).with_timezone_opt(tz.clone()),
            ),
            DataType::Timestamp(TimeUnit::Microsecond, tz) => Self::TimestampMicros(
                TimestampMicrosecondBuilder::with_capacity(capacity).with_timezone_opt(tz.clone()),
            ),
            DataType::Timestamp(TimeUnit::Nanosecond, tz) => Self::TimestampNanos(
                TimestampNanosecondBuilder::with_capacity(capacity).with_timezone_opt(tz.clone()),
            ),
            _ => Self::Utf8(StringBuilder::with_capacity(capacity, capacity * 32)),
        }
    }

    fn append_value_ref(&mut self, val: ValueRef<'_>) -> Result<(), SqliteClientError> {
        match self {
            Self::Int32(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Integer(i) => {
                    let v = i32::try_from(i).map_err(|e| {
                        SqliteClientError::data(format!("integer `{i}` out of Int32 range: {e}"))
                    })?;
                    b.append_value(v);
                }
                ValueRef::Real(r) => b.append_value(r as i32),
                ValueRef::Text(t) => {
                    let s = std::str::from_utf8(t).map_err(|e| {
                        SqliteClientError::data(format!("invalid UTF-8 for Int32: {e}"))
                    })?;
                    let i: i32 = s.trim().parse().map_err(|e| {
                        SqliteClientError::data(format!("failed to parse Int32 `{s}`: {e}"))
                    })?;
                    b.append_value(i);
                }
                ValueRef::Blob(_) => b.append_null(),
            },
            Self::Int64(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Integer(i) => b.append_value(i),
                ValueRef::Real(r) => b.append_value(r as i64),
                ValueRef::Text(t) => {
                    let s = std::str::from_utf8(t).map_err(|e| {
                        SqliteClientError::data(format!("invalid UTF-8 for integer: {e}"))
                    })?;
                    let i: i64 = s.trim().parse().map_err(|e| {
                        SqliteClientError::data(format!("failed to parse integer `{s}`: {e}"))
                    })?;
                    b.append_value(i);
                }
                ValueRef::Blob(_) => b.append_null(),
            },
            Self::Float32(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Integer(i) => b.append_value(i as f32),
                ValueRef::Real(r) => b.append_value(r as f32),
                ValueRef::Text(t) => {
                    let s = std::str::from_utf8(t).map_err(|e| {
                        SqliteClientError::data(format!("invalid UTF-8 for Float32: {e}"))
                    })?;
                    let f: f32 = s.trim().parse().map_err(|e| {
                        SqliteClientError::data(format!("failed to parse Float32 `{s}`: {e}"))
                    })?;
                    b.append_value(f);
                }
                ValueRef::Blob(_) => b.append_null(),
            },
            Self::Float64(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Integer(i) => b.append_value(i as f64),
                ValueRef::Real(r) => b.append_value(r),
                ValueRef::Text(t) => {
                    let s = std::str::from_utf8(t).map_err(|e| {
                        SqliteClientError::data(format!("invalid UTF-8 for float: {e}"))
                    })?;
                    let f: f64 = s.trim().parse().map_err(|e| {
                        SqliteClientError::data(format!("failed to parse float `{s}`: {e}"))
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
                    let s = std::str::from_utf8(t).map_err(|e| {
                        SqliteClientError::data(format!("invalid UTF-8 for boolean: {e}"))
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
                    let s = std::str::from_utf8(t).map_err(|e| {
                        SqliteClientError::data(format!("invalid UTF-8 for text: {e}"))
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
            Self::Date32(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Integer(i) => {
                    let days = i32::try_from(i).map_err(|e| {
                        SqliteClientError::data(format!("Date32 days `{i}` out of range: {e}"))
                    })?;
                    b.append_value(days);
                }
                ValueRef::Text(t) => {
                    let s = std::str::from_utf8(t).map_err(|e| {
                        SqliteClientError::data(format!("invalid UTF-8 for Date32: {e}"))
                    })?;
                    let days = parse_iso_date_days(s).ok_or_else(|| {
                        SqliteClientError::data(format!("failed to parse Date32 `{s}`"))
                    })?;
                    b.append_value(days);
                }
                ValueRef::Real(_) | ValueRef::Blob(_) => {
                    return Err(SqliteClientError::data(
                        "cannot coerce non-date SQLite value to Date32",
                    ));
                }
            },
            Self::TimestampSeconds(b) => match parse_sqlite_timestamp(val, TimeUnit::Second)? {
                Some(v) => b.append_value(v),
                None => b.append_null(),
            },
            Self::TimestampMillis(b) => match parse_sqlite_timestamp(val, TimeUnit::Millisecond)? {
                Some(v) => b.append_value(v),
                None => b.append_null(),
            },
            Self::TimestampMicros(b) => match parse_sqlite_timestamp(val, TimeUnit::Microsecond)? {
                Some(v) => b.append_value(v),
                None => b.append_null(),
            },
            Self::TimestampNanos(b) => match parse_sqlite_timestamp(val, TimeUnit::Nanosecond)? {
                Some(v) => b.append_value(v),
                None => b.append_null(),
            },
        }
        Ok(())
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Int32(b) => Arc::new(b.finish()),
            Self::Int64(b) => Arc::new(b.finish()),
            Self::Float32(b) => Arc::new(b.finish()),
            Self::Float64(b) => Arc::new(b.finish()),
            Self::Boolean(b) => Arc::new(b.finish()),
            Self::Utf8(b) => Arc::new(b.finish()),
            Self::Binary(b) => Arc::new(b.finish()),
            Self::Date32(b) => Arc::new(b.finish()),
            Self::TimestampSeconds(b) => Arc::new(b.finish()),
            Self::TimestampMillis(b) => Arc::new(b.finish()),
            Self::TimestampMicros(b) => Arc::new(b.finish()),
            Self::TimestampNanos(b) => Arc::new(b.finish()),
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

fn lookup_schema_hint<'a>(
    schema_hints: Option<&'a [(String, DataType)]>,
    name: &str,
) -> Option<&'a DataType> {
    schema_hints?
        .iter()
        .rfind(|(col, _)| col == name)
        .map(|(_, dt)| dt)
}

/// Execute a query and stream its results into a `VTBARROW` shared-memory region.
pub fn execute_select_to_arrow(
    conn: &rusqlite::Connection,
    sql: &str,
    params: &BoundParams,
    batch_size: usize,
    schema_hints: Option<&[(String, DataType)]>,
) -> Result<ArrowResultPayload, SqliteClientError> {
    let mut stmt = conn
        .prepare(sql)
        .map_err(SqliteClientError::from_rusqlite)?;
    if let Err(err) = params.bind_to_stmt(&mut stmt) {
        stmt.clear_bindings();
        return Err(err);
    }

    let col_meta: Vec<(String, Option<DataType>)> = stmt
        .columns()
        .map(|col| {
            let name = col.name().to_string();
            let resolved_dt = if let Some(hint) = lookup_schema_hint(schema_hints, &name) {
                Some(ColumnBuilder::normalize_data_type(hint)?)
            } else {
                infer_decl_data_type(col.decl_type())
            };
            Ok((name, resolved_dt))
        })
        .collect::<Result<Vec<_>, SqliteClientError>>()?;
    let col_count = col_meta.len();
    let target_batch_size = if batch_size == 0 { 8192 } else { batch_size };

    let mut ipc_buffer = Vec::new();
    let stream_res: Result<usize, SqliteClientError> = (|| {
        let mut rows = stmt.raw_query();
        let mut total_rows = 0;
        let mut current_batch_len = 0;

        let (schema, mut stream_writer, mut builders) = if let Some(row) =
            rows.next().map_err(SqliteClientError::from_rusqlite)?
        {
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
                let arrays: Vec<ArrayRef> =
                    builders.iter_mut().map(ColumnBuilder::finish).collect();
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

        Ok(total_rows)
    })();
    stmt.clear_bindings();
    let total_rows = stream_res?;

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

fn format_date_days(days: i32, buf: &mut String) {
    buf.clear();
    let (y, m, d) = civil_from_days(i64::from(days));
    let _ = write!(buf, "{y:04}-{m:02}-{d:02}");
}

fn format_timestamp_micros(total_us: i64, buf: &mut String) {
    buf.clear();
    let secs = total_us.div_euclid(1_000_000);
    let us = total_us.rem_euclid(1_000_000) as u32;
    let days = secs.div_euclid(86_400);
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
    vertebra_db::arrow_ffi::decode_arrow_ipc_or_vtbarrow(bytes).map_err(SqliteClientError::data)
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
        resolve_column_indices(&schema, columns).map_err(SqliteClientError::programming)?;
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
        let batch = batch_res.map_err(|e| {
            SqliteClientError::data(format!("failed to decode Arrow RecordBatch: {e}"))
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn decode_payload(payload: ArrowResultPayload) -> (SchemaRef, Vec<RecordBatch>) {
        match payload {
            ArrowResultPayload::Shm { region, .. } => {
                // SAFETY: `region` holds an immutable VTBARROW payload written by `execute_select_to_arrow` and stays mapped for this call.
                let input = decode_arrow_ipc_or_vtbarrow(unsafe { region.as_slice() })
                    .expect("decode VTBARROW region");
                let schema = input.schema();
                let batches = input
                    .collect::<Result<Vec<_>, _>>()
                    .expect("collect Arrow batches");
                (schema, batches)
            }
            ArrowResultPayload::Inline { ipc_bytes, .. } => {
                let input = decode_arrow_ipc_or_vtbarrow(&ipc_bytes).expect("decode inline IPC");
                let schema = input.schema();
                let batches = input
                    .collect::<Result<Vec<_>, _>>()
                    .expect("collect Arrow batches");
                (schema, batches)
            }
        }
    }

    #[test]
    fn schema_hints_override_empty_and_all_null_columns() {
        let conn = rusqlite::Connection::open_in_memory().expect("open memory");
        conn.execute_batch("CREATE TABLE expr_src (id INTEGER, raw_txt TEXT)")
            .expect("create table");

        let empty_hints = vec![
            ("id".to_string(), DataType::Float64),
            ("null_int".to_string(), DataType::Int64),
            ("raw_txt".to_string(), DataType::Date32),
        ];
        let payload = execute_select_to_arrow(
            &conn,
            "SELECT id, NULL AS null_int, raw_txt FROM expr_src",
            &BoundParams::Empty,
            8192,
            Some(&empty_hints),
        )
        .expect("empty select with hints");
        let (schema, batches) = decode_payload(payload);
        assert_eq!(schema.field(0).data_type(), &DataType::Float64);
        assert_eq!(schema.field(1).data_type(), &DataType::Int64);
        assert_eq!(schema.field(2).data_type(), &DataType::Date32);
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 0);

        let tz: Arc<str> = Arc::from("UTC");
        let null_hints = vec![
            ("maybe_int".to_string(), DataType::Int64),
            ("maybe_flag".to_string(), DataType::Boolean),
            (
                "maybe_ts".to_string(),
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(&tz))),
            ),
        ];
        let payload = execute_select_to_arrow(
            &conn,
            "SELECT NULL AS maybe_int, NULL AS maybe_flag, NULL AS maybe_ts",
            &BoundParams::Empty,
            8192,
            Some(&null_hints),
        )
        .expect("all-null select with hints");
        let (schema, batches) = decode_payload(payload);
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).data_type(), &DataType::Boolean);
        assert_eq!(
            schema.field(2).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some(tz))
        );
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert!(batches[0].column(0).is_null(0));
        assert!(batches[0].column(1).is_null(0));
        assert!(batches[0].column(2).is_null(0));
    }

    #[test]
    fn schema_hints_coerce_mixed_type_expressions_and_dates() {
        let conn = rusqlite::Connection::open_in_memory().expect("open memory");
        conn.execute_batch(
            "CREATE TABLE mixed (idx INTEGER PRIMARY KEY, val, dt TEXT, ts TEXT);
             INSERT INTO mixed VALUES (1, NULL, NULL, NULL);
             INSERT INTO mixed VALUES (2, '42', '2026-01-15', '2026-01-15T12:30:45.125000Z');
             INSERT INTO mixed VALUES (3, 7, '1970-01-01', '1970-01-01 00:00:01');
             INSERT INTO mixed VALUES (4, 3.0, '2024-02-29', '2024-02-29T23:59:59+02:00');",
        )
        .expect("seed mixed");

        let hints = vec![
            ("mixed_num".to_string(), DataType::Int64),
            ("dt".to_string(), DataType::Date32),
            (
                "ts".to_string(),
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            ),
        ];
        let payload = execute_select_to_arrow(
            &conn,
            "SELECT CASE WHEN idx = 1 THEN NULL ELSE val END AS mixed_num, dt, ts FROM mixed ORDER BY idx",
            &BoundParams::Empty,
            8192,
            Some(&hints),
        )
        .expect("mixed select with hints");
        let (schema, batches) = decode_payload(payload);
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).data_type(), &DataType::Date32);
        assert_eq!(
            schema.field(2).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
        );

        let batch = &batches[0];
        let nums = batch.column(0).as_primitive::<Int64Type>();
        assert!(nums.is_null(0));
        assert_eq!(nums.value(1), 42);
        assert_eq!(nums.value(2), 7);
        assert_eq!(nums.value(3), 3);

        let dates = batch.column(1).as_primitive::<Date32Type>();
        assert!(dates.is_null(0));
        assert_eq!(dates.value(1), days_from_civil(2026, 1, 15));
        assert_eq!(dates.value(2), 0);
        assert_eq!(dates.value(3), days_from_civil(2024, 2, 29));

        let timestamps = batch.column(2).as_primitive::<TimestampMicrosecondType>();
        assert!(timestamps.is_null(0));
        assert_eq!(
            timestamps.value(1),
            i64::from(days_from_civil(2026, 1, 15)) * 86_400_000_000
                + (12 * 3_600 + 30 * 60 + 45) * 1_000_000
                + 125_000
        );
        assert_eq!(timestamps.value(2), 1_000_000);
        assert_eq!(
            timestamps.value(3),
            i64::from(days_from_civil(2024, 2, 29)) * 86_400_000_000
                + (21 * 3_600 + 59 * 60 + 59) * 1_000_000
        );
    }

    #[test]
    fn execute_select_to_arrow_rejects_unsupported_hint_and_resets_on_interrupt() {
        let mut conn = rusqlite::Connection::open_in_memory().expect("open memory");
        let bad_hints = vec![("v".to_string(), DataType::Null)];
        let err = execute_select_to_arrow(
            &conn,
            "SELECT 1 AS v",
            &BoundParams::Empty,
            8192,
            Some(&bad_hints),
        )
        .expect_err("unsupported hint type must fail");
        assert!(matches!(err, SqliteClientError::InvalidInput(_)));

        let should_interrupt = Arc::new(AtomicBool::new(true));
        let flag = Arc::clone(&should_interrupt);
        conn.progress_handler(1, Some(move || flag.load(Ordering::Relaxed)))
            .expect("register progress handler");
        let interrupted = execute_select_to_arrow(
            &conn,
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT x FROM c",
            &BoundParams::Empty,
            8192,
            None,
        )
        .expect_err("progress handler must interrupt Arrow query");
        assert!(matches!(
            interrupted,
            SqliteClientError::Operational { code: Some(9), .. }
        ));

        should_interrupt.store(false, Ordering::Relaxed);
        conn.progress_handler(0, None::<fn() -> bool>)
            .expect("clear progress handler");

        let payload =
            execute_select_to_arrow(&conn, "SELECT 7 AS v", &BoundParams::Empty, 8192, None)
                .expect("subsequent Arrow query after interrupt succeeds");
        let (_, batches) = decode_payload(payload);
        assert_eq!(batches[0].column(0).as_primitive::<Int64Type>().value(0), 7);
    }

    #[test]
    fn malformed_multibyte_utf8_dates_and_timestamps_return_data_error_without_panicking() {
        let malformed = [
            "2026-01-1€",
            "2026-01-01T12:0€",
            "2026-01-01T12:00:0€",
            "2026-01-01T12:00:00+0€",
            "2026-01-01T12:00:00+01:0€",
        ];
        for sample in malformed {
            assert_eq!(
                parse_iso_timestamp_micros(sample),
                None,
                "timestamp {sample}"
            );
        }
        assert_eq!(parse_iso_date_days("2026-01-1€"), None);

        let conn = rusqlite::Connection::open_in_memory().expect("open memory");
        let date_err = execute_select_to_arrow(
            &conn,
            "SELECT '2026-01-1€' AS dt",
            &BoundParams::Empty,
            8192,
            Some(&[("dt".to_string(), DataType::Date32)]),
        )
        .expect_err("malformed UTF-8 date must fail with Data error");
        assert!(matches!(date_err, SqliteClientError::Data { .. }));

        for ts_sample in malformed {
            let ts_err = execute_select_to_arrow(
                &conn,
                "SELECT ? AS ts",
                &BoundParams::Positional(vec![SqliteValue::Text(ts_sample.to_string())]),
                8192,
                Some(&[(
                    "ts".to_string(),
                    DataType::Timestamp(TimeUnit::Microsecond, None),
                )]),
            )
            .expect_err("malformed UTF-8 timestamp must fail with Data error");
            assert!(matches!(ts_err, SqliteClientError::Data { .. }));
        }
    }

    #[test]
    fn schema_hints_preserve_non_microsecond_timestamp_units() {
        let conn = rusqlite::Connection::open_in_memory().expect("open memory");
        conn.execute_batch(
            "CREATE TABLE ts_units (ts_s TEXT, ts_ms TEXT, ts_ns TEXT, ts_int INTEGER);
             INSERT INTO ts_units VALUES ('1970-01-01T00:00:02Z', '1970-01-01T00:00:02.125Z', '1970-01-01T00:00:02.125000Z', 42);",
        )
        .expect("seed ts_units");

        let tz: Arc<str> = Arc::from("UTC");
        let hints = vec![
            (
                "ts_s".to_string(),
                DataType::Timestamp(TimeUnit::Second, Some(Arc::clone(&tz))),
            ),
            (
                "ts_ms".to_string(),
                DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::clone(&tz))),
            ),
            (
                "ts_ns".to_string(),
                DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::clone(&tz))),
            ),
            (
                "ts_int".to_string(),
                DataType::Timestamp(TimeUnit::Second, None),
            ),
        ];
        let payload = execute_select_to_arrow(
            &conn,
            "SELECT ts_s, ts_ms, ts_ns, ts_int FROM ts_units",
            &BoundParams::Empty,
            8192,
            Some(&hints),
        )
        .expect("select timestamp units");
        let (schema, batches) = decode_payload(payload);
        assert_eq!(
            schema.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Second, Some(Arc::clone(&tz)))
        );
        assert_eq!(
            schema.field(1).data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::clone(&tz)))
        );
        assert_eq!(
            schema.field(2).data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, Some(tz))
        );
        assert_eq!(
            schema.field(3).data_type(),
            &DataType::Timestamp(TimeUnit::Second, None)
        );
        let batch = &batches[0];
        assert_eq!(
            batch
                .column(0)
                .as_primitive::<TimestampSecondType>()
                .value(0),
            2
        );
        assert_eq!(
            batch
                .column(1)
                .as_primitive::<TimestampMillisecondType>()
                .value(0),
            2_125
        );
        assert_eq!(
            batch
                .column(2)
                .as_primitive::<TimestampNanosecondType>()
                .value(0),
            2_125_000_000
        );
        assert_eq!(
            batch
                .column(3)
                .as_primitive::<TimestampSecondType>()
                .value(0),
            42
        );
    }
}
