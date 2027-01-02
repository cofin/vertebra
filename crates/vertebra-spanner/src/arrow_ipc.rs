//! `VTBARROW` and Arrow IPC decoding, direct Arrow-to-Mutation columnar encoders, and pure-Rust
//! [`SpannerArrowStream`] for `vertebra-spanner`.

use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Float32Builder, Float64Builder, Int64Builder,
    StringBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
    Decimal128Array, FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, LargeBinaryArray, LargeListArray, LargeStringArray, ListArray,
    RecordBatch, RecordBatchOptions, StringArray, StringViewArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt8Array,
    UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use google_cloud_spanner::mutation::Mutation as OfficialMutation;
use google_cloud_spanner::value::Value as OfficialValue;
use tokio::sync::mpsc;
use vertebra_db::arrow_ffi::ArrowFfiInput;
use vertebra_db::civil::{civil_from_days, days_from_civil, format_iso_date};
use vertebra_db::gcp::gax_error_info;
use vertebra_db::{
    ArrowStreamSource, BoxFuture, CancelHandle, ChannelArrowStreamSource, TransportError,
};

use crate::client::SpannerError;
use crate::codec::{
    SpannerQueryResult, SpannerStructField, SpannerType, SpannerTypeCode, SpannerValue,
};

/// Default number of rows converted per Arrow [`RecordBatch`] emitted by [`SpannerArrowStream`].
pub const DEFAULT_SPANNER_ARROW_BATCH_ROWS: usize = 4_096;

/// Conservative per-commit mutated cell cap (`20,000` cells) keeping commits safely within
/// Spanner's `80,000` mutation limit even when tables maintain multiple secondary indexes.
pub const DEFAULT_SPANNER_ARROW_MAX_CELLS_PER_COMMIT: usize = 20_000;

/// Mutation operation applied to rows streamed into [`SpannerClient::load_from_arrow`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpannerMutationMode {
    Insert,
    Update,
    InsertOrUpdate,
    Replace,
}

impl SpannerMutationMode {
    /// Parse a case-insensitive mutation mode (`insert`, `update`, `insert_or_update`, `replace`).
    pub fn from_str_mode(raw: &str) -> Result<Self, SpannerError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "insert" => Ok(Self::Insert),
            "update" => Ok(Self::Update),
            "insert_or_update" | "upsert" => Ok(Self::InsertOrUpdate),
            "replace" => Ok(Self::Replace),
            other => Err(SpannerError::InvalidArgument(format!(
                "unsupported Spanner Arrow mutation_mode {other:?}; expected 'insert', 'update', 'insert_or_update', or 'replace'"
            ))),
        }
    }
}

/// Decode raw Arrow IPC bytes (or a `VTBARROW`-framed slice) into an [`ArrowFfiInput`].
pub fn decode_arrow_ipc_to_ffi_input(
    ipc_or_vtbarrow: &[u8],
) -> Result<ArrowFfiInput, SpannerError> {
    vertebra_db::arrow_ffi::decode_arrow_ipc_or_vtbarrow(ipc_or_vtbarrow)
        .map_err(SpannerError::InvalidArgument)
}

fn format_rfc3339_utc(secs: i64, nanos: u32) -> String {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400) as u32;
    let (year, month, day) = civil_from_days(days);
    let hh = rem / 3_600;
    let mm = (rem % 3_600) / 60;
    let ss = rem % 60;
    if nanos == 0 {
        format!("{year:04}-{month:02}-{day:02}T{hh:02}:{mm:02}:{ss:02}Z")
    } else {
        let frac_full = format!("{nanos:09}");
        let frac = frac_full.trim_end_matches('0');
        format!("{year:04}-{month:02}-{day:02}T{hh:02}:{mm:02}:{ss:02}.{frac}Z")
    }
}

fn format_decimal128(val: i128, scale: i8) -> String {
    if val == 0 && scale <= 0 {
        return "0".to_string();
    }
    let mut s = String::new();
    vertebra_db::sql_text::format_decimal128_into(val, scale, false, &mut s);
    s
}

#[inline]
fn encode_float_value(f: f64) -> OfficialValue {
    if f.is_nan() {
        "NaN".to_string().into()
    } else if f.is_infinite() {
        if f.is_sign_positive() {
            "Infinity".to_string().into()
        } else {
            "-Infinity".to_string().into()
        }
    } else {
        f.into()
    }
}

/// Columnar encoder bound once per Arrow [`RecordBatch`] column to emit [`OfficialValue`] cells
/// without per-cell downcasting or intermediate JSON/dict allocations.
pub enum SpannerColumnEncoder<'a> {
    Null,
    Bool(&'a BooleanArray),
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
    TimestampSecond(&'a TimestampSecondArray),
    TimestampMillisecond(&'a TimestampMillisecondArray),
    TimestampMicrosecond(&'a TimestampMicrosecondArray),
    TimestampNanosecond(&'a TimestampNanosecondArray),
    Decimal128(&'a Decimal128Array, i8),
    List {
        array: &'a ListArray,
        values: Box<SpannerColumnEncoder<'a>>,
    },
    LargeList {
        array: &'a LargeListArray,
        values: Box<SpannerColumnEncoder<'a>>,
    },
}

impl<'a> SpannerColumnEncoder<'a> {
    /// Bind a columnar encoder for `array`.
    pub fn bind(array: &'a dyn Array, col_name: &str) -> Result<Self, SpannerError> {
        let mismatch = || {
            SpannerError::InvalidArgument(format!(
                "unsupported Arrow column type {:?} for Spanner column `{col_name}`",
                array.data_type()
            ))
        };
        macro_rules! bind_downcast {
            ($arr_ty:ty, $variant:path) => {
                array
                    .as_any()
                    .downcast_ref::<$arr_ty>()
                    .map($variant)
                    .ok_or_else(mismatch)
            };
        }
        match array.data_type() {
            DataType::Null => Ok(Self::Null),
            DataType::Boolean => bind_downcast!(BooleanArray, Self::Bool),
            DataType::Int8 => bind_downcast!(Int8Array, Self::Int8),
            DataType::Int16 => bind_downcast!(Int16Array, Self::Int16),
            DataType::Int32 => bind_downcast!(Int32Array, Self::Int32),
            DataType::Int64 => bind_downcast!(Int64Array, Self::Int64),
            DataType::UInt8 => bind_downcast!(UInt8Array, Self::UInt8),
            DataType::UInt16 => bind_downcast!(UInt16Array, Self::UInt16),
            DataType::UInt32 => bind_downcast!(UInt32Array, Self::UInt32),
            DataType::UInt64 => bind_downcast!(UInt64Array, Self::UInt64),
            DataType::Float32 => bind_downcast!(Float32Array, Self::Float32),
            DataType::Float64 => bind_downcast!(Float64Array, Self::Float64),
            DataType::Utf8 => bind_downcast!(StringArray, Self::Utf8),
            DataType::LargeUtf8 => bind_downcast!(LargeStringArray, Self::LargeUtf8),
            DataType::Utf8View => bind_downcast!(StringViewArray, Self::Utf8View),
            DataType::Binary => bind_downcast!(BinaryArray, Self::Binary),
            DataType::LargeBinary => bind_downcast!(LargeBinaryArray, Self::LargeBinary),
            DataType::BinaryView => bind_downcast!(BinaryViewArray, Self::BinaryView),
            DataType::FixedSizeBinary(_) => {
                bind_downcast!(FixedSizeBinaryArray, Self::FixedSizeBinary)
            }
            DataType::Date32 => bind_downcast!(Date32Array, Self::Date32),
            DataType::Date64 => bind_downcast!(Date64Array, Self::Date64),
            DataType::Timestamp(TimeUnit::Second, _) => {
                bind_downcast!(TimestampSecondArray, Self::TimestampSecond)
            }
            DataType::Timestamp(TimeUnit::Millisecond, _) => {
                bind_downcast!(TimestampMillisecondArray, Self::TimestampMillisecond)
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                bind_downcast!(TimestampMicrosecondArray, Self::TimestampMicrosecond)
            }
            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                bind_downcast!(TimestampNanosecondArray, Self::TimestampNanosecond)
            }
            DataType::Decimal128(_, scale) => array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .map(|arr| Self::Decimal128(arr, *scale))
                .ok_or_else(mismatch),
            DataType::List(_) => {
                let list = array
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(mismatch)?;
                let values = Box::new(Self::bind(list.values().as_ref(), col_name)?);
                Ok(Self::List {
                    array: list,
                    values,
                })
            }
            DataType::LargeList(_) => {
                let list = array
                    .as_any()
                    .downcast_ref::<LargeListArray>()
                    .ok_or_else(mismatch)?;
                let values = Box::new(Self::bind(list.values().as_ref(), col_name)?);
                Ok(Self::LargeList {
                    array: list,
                    values,
                })
            }
            _ => Err(mismatch()),
        }
    }

    /// Encode row `row_idx` into a Spanner [`OfficialValue`].
    #[inline]
    pub fn encode_row(&self, row_idx: usize) -> Result<OfficialValue, SpannerError> {
        match self {
            Self::Null => Ok(OfficialValue::null()),
            Self::Bool(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).into())
                }
            }
            Self::Int8(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_string().into())
                }
            }
            Self::Int16(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_string().into())
                }
            }
            Self::Int32(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_string().into())
                }
            }
            Self::Int64(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_string().into())
                }
            }
            Self::UInt8(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_string().into())
                }
            }
            Self::UInt16(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_string().into())
                }
            }
            Self::UInt32(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_string().into())
                }
            }
            Self::UInt64(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    let v = i64::try_from(arr.value(row_idx)).map_err(|_| {
                        SpannerError::InvalidArgument(format!(
                            "UInt64 value {} overflows Spanner INT64",
                            arr.value(row_idx)
                        ))
                    })?;
                    Ok(v.to_string().into())
                }
            }
            Self::Float32(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(encode_float_value(f64::from(arr.value(row_idx))))
                }
            }
            Self::Float64(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(encode_float_value(arr.value(row_idx)))
                }
            }
            Self::Utf8(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_owned().into())
                }
            }
            Self::LargeUtf8(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_owned().into())
                }
            }
            Self::Utf8View(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_owned().into())
                }
            }
            Self::Binary(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(BASE64_STANDARD.encode(arr.value(row_idx)).into())
                }
            }
            Self::LargeBinary(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(BASE64_STANDARD.encode(arr.value(row_idx)).into())
                }
            }
            Self::BinaryView(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(BASE64_STANDARD.encode(arr.value(row_idx)).into())
                }
            }
            Self::FixedSizeBinary(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(BASE64_STANDARD.encode(arr.value(row_idx)).into())
                }
            }
            Self::Date32(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(format_iso_date(i64::from(arr.value(row_idx)))
                        .as_str()
                        .to_owned()
                        .into())
                }
            }
            Self::Date64(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    let days = arr.value(row_idx).div_euclid(86_400_000);
                    Ok(format_iso_date(days).as_str().to_owned().into())
                }
            }
            Self::TimestampSecond(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(format_rfc3339_utc(arr.value(row_idx), 0).into())
                }
            }
            Self::TimestampMillisecond(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    let ms = arr.value(row_idx);
                    let secs = ms.div_euclid(1_000);
                    let nanos = (ms.rem_euclid(1_000) * 1_000_000) as u32;
                    Ok(format_rfc3339_utc(secs, nanos).into())
                }
            }
            Self::TimestampMicrosecond(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    let us = arr.value(row_idx);
                    let secs = us.div_euclid(1_000_000);
                    let nanos = (us.rem_euclid(1_000_000) * 1_000) as u32;
                    Ok(format_rfc3339_utc(secs, nanos).into())
                }
            }
            Self::TimestampNanosecond(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    let ns = arr.value(row_idx);
                    let secs = ns.div_euclid(1_000_000_000);
                    let nanos = ns.rem_euclid(1_000_000_000) as u32;
                    Ok(format_rfc3339_utc(secs, nanos).into())
                }
            }
            Self::Decimal128(arr, scale) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(format_decimal128(arr.value(row_idx), *scale).into())
                }
            }
            Self::List { array, values } => {
                if array.is_null(row_idx) {
                    return Ok(OfficialValue::null());
                }
                let offsets = array.value_offsets();
                let start = offsets[row_idx] as usize;
                let end = offsets[row_idx + 1] as usize;
                let mut out = Vec::with_capacity(end.saturating_sub(start));
                for idx in start..end {
                    out.push(values.encode_row(idx)?);
                }
                Ok(out.into())
            }
            Self::LargeList { array, values } => {
                if array.is_null(row_idx) {
                    return Ok(OfficialValue::null());
                }
                let offsets = array.value_offsets();
                let start = offsets[row_idx] as usize;
                let end = offsets[row_idx + 1] as usize;
                let mut out = Vec::with_capacity(end.saturating_sub(start));
                for idx in start..end {
                    out.push(values.encode_row(idx)?);
                }
                Ok(out.into())
            }
        }
    }
}

/// Bind encoders once for all columns in `batch`.
pub fn bind_spanner_batch_encoders<'a>(
    batch: &'a RecordBatch,
    col_names: &[String],
) -> Result<Vec<SpannerColumnEncoder<'a>>, SpannerError> {
    let mut encoders = Vec::with_capacity(batch.num_columns());
    for (idx, col) in batch.columns().iter().enumerate() {
        let name = col_names
            .get(idx)
            .map(String::as_str)
            .unwrap_or_else(|| batch.schema_ref().field(idx).name().as_str());
        encoders.push(SpannerColumnEncoder::bind(col.as_ref(), name)?);
    }
    Ok(encoders)
}

/// Build one official Cloud Spanner [`OfficialMutation`] for row `row_idx` from pre-bound encoders.
pub fn build_spanner_mutation_row(
    mode: SpannerMutationMode,
    table: &str,
    col_names: &[String],
    encoders: &[SpannerColumnEncoder<'_>],
    row_idx: usize,
) -> Result<OfficialMutation, SpannerError> {
    match mode {
        SpannerMutationMode::Insert => {
            let mut builder = OfficialMutation::new_insert_builder(table);
            for (col, enc) in col_names.iter().zip(encoders.iter()) {
                builder = builder.set(col).to(enc.encode_row(row_idx)?);
            }
            Ok(builder.build())
        }
        SpannerMutationMode::Update => {
            let mut builder = OfficialMutation::new_update_builder(table);
            for (col, enc) in col_names.iter().zip(encoders.iter()) {
                builder = builder.set(col).to(enc.encode_row(row_idx)?);
            }
            Ok(builder.build())
        }
        SpannerMutationMode::InsertOrUpdate => {
            let mut builder = OfficialMutation::new_insert_or_update_builder(table);
            for (col, enc) in col_names.iter().zip(encoders.iter()) {
                builder = builder.set(col).to(enc.encode_row(row_idx)?);
            }
            Ok(builder.build())
        }
        SpannerMutationMode::Replace => {
            let mut builder = OfficialMutation::new_replace_builder(table);
            for (col, enc) in col_names.iter().zip(encoders.iter()) {
                builder = builder.set(col).to(enc.encode_row(row_idx)?);
            }
            Ok(builder.build())
        }
    }
}

/// Convert a [`SpannerError`] into an engine-neutral [`TransportError`].
pub fn spanner_error_to_transport(err: SpannerError) -> TransportError {
    match err {
        SpannerError::InvalidArgument(msg) => TransportError::InvalidConfig(msg),
        SpannerError::Client(gax_err) => {
            let info = gax_error_info(&gax_err);
            match info.code {
                1 => TransportError::Cancelled,
                3 => TransportError::InvalidConfig(info.message),
                4 => TransportError::Io(io::Error::new(io::ErrorKind::TimedOut, info.message)),
                14 => {
                    TransportError::Io(io::Error::new(io::ErrorKind::ConnectionReset, info.message))
                }
                _ => TransportError::Io(io::Error::other(info.message)),
            }
        }
        SpannerError::Gcp(info) => match info.code {
            1 => TransportError::Cancelled,
            3 => TransportError::InvalidConfig(info.message),
            4 => TransportError::Io(io::Error::new(io::ErrorKind::TimedOut, info.message)),
            9 if info.message.contains("closed") => TransportError::Closed,
            14 => TransportError::Io(io::Error::new(io::ErrorKind::ConnectionReset, info.message)),
            _ => TransportError::Io(io::Error::other(info.message)),
        },
        SpannerError::Ddl { code: 1, .. } => TransportError::Cancelled,
        SpannerError::Ddl {
            code: 3, message, ..
        } => TransportError::InvalidConfig(message),
        SpannerError::Ddl {
            operation,
            code,
            message,
        } => TransportError::Io(io::Error::other(format!(
            "UpdateDatabaseDdl operation {operation} failed with code {code}: {message}"
        ))),
        SpannerError::DdlTimeout { timeout_ms, .. } => {
            TransportError::Timeout(Duration::from_millis(timeout_ms))
        }
        SpannerError::Auth(msg) | SpannerError::Protocol(msg) => {
            TransportError::Io(io::Error::other(msg))
        }
    }
}

/// Map a Cloud Spanner result schema (`&[SpannerStructField]`) onto an Arrow [`SchemaRef`].
#[must_use]
pub fn spanner_schema_to_arrow(fields: &[SpannerStructField]) -> SchemaRef {
    let arrow_fields: Vec<Field> = fields
        .iter()
        .map(|f| {
            let dt = match f.field_type.code {
                SpannerTypeCode::Bool => DataType::Boolean,
                SpannerTypeCode::Int64 | SpannerTypeCode::Enum => DataType::Int64,
                SpannerTypeCode::Float32 => DataType::Float32,
                SpannerTypeCode::Float64 => DataType::Float64,
                SpannerTypeCode::Bytes | SpannerTypeCode::Proto => DataType::Binary,
                SpannerTypeCode::Date => DataType::Date32,
                SpannerTypeCode::Timestamp => {
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
                }
                SpannerTypeCode::String
                | SpannerTypeCode::Json
                | SpannerTypeCode::Numeric
                | SpannerTypeCode::Uuid
                | SpannerTypeCode::Interval
                | SpannerTypeCode::Array
                | SpannerTypeCode::Struct
                | SpannerTypeCode::Unspecified => DataType::Utf8,
            };
            Field::new(&f.name, dt, true)
        })
        .collect();
    Arc::new(Schema::new(arrow_fields))
}

fn parse_iso_date_days(raw: &str) -> Result<i32, TransportError> {
    let trimmed = raw.trim();
    let bytes = trimmed.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return Err(TransportError::InvalidConfig(format!(
            "invalid Spanner DATE value `{raw}`: expected YYYY-MM-DD"
        )));
    }
    let year: i64 = trimmed[0..4].parse().map_err(|_| {
        TransportError::InvalidConfig(format!("invalid Spanner DATE year in `{raw}`"))
    })?;
    let month: u32 = trimmed[5..7].parse().map_err(|_| {
        TransportError::InvalidConfig(format!("invalid Spanner DATE month in `{raw}`"))
    })?;
    let day: u32 = trimmed[8..10].parse().map_err(|_| {
        TransportError::InvalidConfig(format!("invalid Spanner DATE day in `{raw}`"))
    })?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return Err(TransportError::InvalidConfig(format!(
            "out-of-range Spanner DATE value `{raw}`"
        )));
    }
    let days = days_from_civil(year, month, day);
    if civil_from_days(days) != (year, month, day) {
        return Err(TransportError::InvalidConfig(format!(
            "invalid calendar Spanner DATE value `{raw}`"
        )));
    }
    i32::try_from(days).map_err(|_| {
        TransportError::InvalidConfig(format!("Spanner DATE `{raw}` overflows Arrow Date32"))
    })
}

fn parse_rfc3339_utc_micros(raw: &str) -> Result<i64, TransportError> {
    let trimmed = raw.trim();
    let Some(sep_idx) = trimmed.find(['T', 't', ' ']) else {
        return Err(TransportError::InvalidConfig(format!(
            "invalid Spanner TIMESTAMP value `{raw}`: missing date/time separator"
        )));
    };
    let date_part = &trimmed[..sep_idx];
    let time_and_tz = &trimmed[sep_idx + 1..];
    let days = i64::from(parse_iso_date_days(date_part)?);

    let (time_part, tz_offset_secs) = if let Some(rest) = time_and_tz.strip_suffix(['Z', 'z']) {
        (rest, 0i64)
    } else if let Some(sign_idx) = time_and_tz.rfind(['+', '-']) {
        let sign = if time_and_tz.as_bytes()[sign_idx] == b'+' {
            1i64
        } else {
            -1i64
        };
        let tz_str = &time_and_tz[sign_idx + 1..];
        let tz_bytes = tz_str.as_bytes();
        if tz_bytes.len() != 5 || tz_bytes[2] != b':' {
            return Err(TransportError::InvalidConfig(format!(
                "invalid Spanner TIMESTAMP timezone offset in `{raw}`"
            )));
        }
        let tz_hh: i64 = tz_str[0..2].parse().map_err(|_| {
            TransportError::InvalidConfig(format!(
                "invalid Spanner TIMESTAMP timezone hour in `{raw}`"
            ))
        })?;
        let tz_mm: i64 = tz_str[3..5].parse().map_err(|_| {
            TransportError::InvalidConfig(format!(
                "invalid Spanner TIMESTAMP timezone minute in `{raw}`"
            ))
        })?;
        if !(0..=23).contains(&tz_hh) || !(0..=59).contains(&tz_mm) {
            return Err(TransportError::InvalidConfig(format!(
                "out-of-range Spanner TIMESTAMP timezone offset in `{raw}`"
            )));
        }
        (
            &time_and_tz[..sign_idx],
            sign * (tz_hh * 3_600 + tz_mm * 60),
        )
    } else {
        return Err(TransportError::InvalidConfig(format!(
            "invalid Spanner TIMESTAMP value `{raw}`: missing timezone designator"
        )));
    };

    let (hms_part, frac_part) = match time_part.split_once('.') {
        Some((hms, frac)) => (hms, Some(frac)),
        None => (time_part, None),
    };
    let hms_bytes = hms_part.as_bytes();
    if hms_bytes.len() != 8 || hms_bytes[2] != b':' || hms_bytes[5] != b':' {
        return Err(TransportError::InvalidConfig(format!(
            "invalid Spanner TIMESTAMP time component in `{raw}`"
        )));
    }
    let hh: i64 = hms_part[0..2].parse().map_err(|_| {
        TransportError::InvalidConfig(format!("invalid Spanner TIMESTAMP hour in `{raw}`"))
    })?;
    let mm: i64 = hms_part[3..5].parse().map_err(|_| {
        TransportError::InvalidConfig(format!("invalid Spanner TIMESTAMP minute in `{raw}`"))
    })?;
    let ss: i64 = hms_part[6..8].parse().map_err(|_| {
        TransportError::InvalidConfig(format!("invalid Spanner TIMESTAMP second in `{raw}`"))
    })?;
    if !(0..=23).contains(&hh) || !(0..=59).contains(&mm) || !(0..=59).contains(&ss) {
        return Err(TransportError::InvalidConfig(format!(
            "out-of-range Spanner TIMESTAMP time component in `{raw}`"
        )));
    }

    let frac_micros = if let Some(frac) = frac_part {
        if frac.is_empty() || frac.len() > 9 || !frac.bytes().all(|b| b.is_ascii_digit()) {
            return Err(TransportError::InvalidConfig(format!(
                "invalid Spanner TIMESTAMP fractional seconds in `{raw}`"
            )));
        }
        let mut padded = [b'0'; 6];
        let copy_len = frac.len().min(6);
        padded[..copy_len].copy_from_slice(&frac.as_bytes()[..copy_len]);
        let micros_str = std::str::from_utf8(&padded).map_err(|_| {
            TransportError::InvalidConfig(format!(
                "invalid Spanner TIMESTAMP fractional seconds in `{raw}`"
            ))
        })?;
        micros_str.parse::<i64>().map_err(|_| {
            TransportError::InvalidConfig(format!(
                "invalid Spanner TIMESTAMP fractional seconds in `{raw}`"
            ))
        })?
    } else {
        0i64
    };

    let total_secs = days
        .checked_mul(86_400)
        .and_then(|s| s.checked_add(hh * 3_600 + mm * 60 + ss))
        .and_then(|s| s.checked_sub(tz_offset_secs))
        .ok_or_else(|| {
            TransportError::InvalidConfig(format!(
                "Spanner TIMESTAMP `{raw}` overflows i64 seconds"
            ))
        })?;
    total_secs
        .checked_mul(1_000_000)
        .and_then(|us| us.checked_add(frac_micros))
        .ok_or_else(|| {
            TransportError::InvalidConfig(format!(
                "Spanner TIMESTAMP `{raw}` overflows Arrow microsecond timestamp"
            ))
        })
}

fn build_spanner_column_array(
    field: &Field,
    rows: &[Vec<SpannerValue>],
    col_idx: usize,
) -> Result<ArrayRef, TransportError> {
    let col_name = field.name();
    match field.data_type() {
        DataType::Boolean => {
            let mut b = BooleanBuilder::with_capacity(rows.len());
            for row in rows {
                match &row[col_idx] {
                    SpannerValue::Null => b.append_null(),
                    SpannerValue::Bool(v) => b.append_value(*v),
                    other => {
                        return Err(TransportError::InvalidConfig(format!(
                            "cannot coerce Spanner value {other:?} to BOOL for column `{col_name}`"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int64 => {
            let mut b = Int64Builder::with_capacity(rows.len());
            for row in rows {
                match &row[col_idx] {
                    SpannerValue::Null => b.append_null(),
                    SpannerValue::Int64(v) => b.append_value(*v),
                    other => {
                        return Err(TransportError::InvalidConfig(format!(
                            "cannot coerce Spanner value {other:?} to INT64 for column `{col_name}`"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Float32 => {
            let mut b = Float32Builder::with_capacity(rows.len());
            for row in rows {
                match &row[col_idx] {
                    SpannerValue::Null => b.append_null(),
                    SpannerValue::Float64(v) => b.append_value(*v as f32),
                    SpannerValue::Int64(v) => b.append_value(*v as f32),
                    other => {
                        return Err(TransportError::InvalidConfig(format!(
                            "cannot coerce Spanner value {other:?} to FLOAT32 for column `{col_name}`"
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
                    SpannerValue::Null => b.append_null(),
                    SpannerValue::Float64(v) => b.append_value(*v),
                    SpannerValue::Int64(v) => b.append_value(*v as f64),
                    other => {
                        return Err(TransportError::InvalidConfig(format!(
                            "cannot coerce Spanner value {other:?} to FLOAT64 for column `{col_name}`"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Binary => {
            let mut b = BinaryBuilder::with_capacity(rows.len(), rows.len().saturating_mul(16));
            for row in rows {
                match &row[col_idx] {
                    SpannerValue::Null => b.append_null(),
                    SpannerValue::Bytes(bytes) => b.append_value(bytes),
                    other => {
                        return Err(TransportError::InvalidConfig(format!(
                            "cannot coerce Spanner value {other:?} to BYTES for column `{col_name}`"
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
                    SpannerValue::Null => b.append_null(),
                    SpannerValue::Date(s) | SpannerValue::String(s) => {
                        b.append_value(parse_iso_date_days(s)?);
                    }
                    other => {
                        return Err(TransportError::InvalidConfig(format!(
                            "cannot coerce Spanner value {other:?} to DATE for column `{col_name}`"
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
                    SpannerValue::Null => b.append_null(),
                    SpannerValue::Timestamp(s) | SpannerValue::String(s) => {
                        b.append_value(parse_rfc3339_utc_micros(s)?);
                    }
                    other => {
                        return Err(TransportError::InvalidConfig(format!(
                            "cannot coerce Spanner value {other:?} to TIMESTAMP for column `{col_name}`"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        _ => {
            let mut b = StringBuilder::with_capacity(rows.len(), rows.len().saturating_mul(16));
            for row in rows {
                match &row[col_idx] {
                    SpannerValue::Null => b.append_null(),
                    SpannerValue::String(s)
                    | SpannerValue::Json(s)
                    | SpannerValue::Numeric(s)
                    | SpannerValue::Timestamp(s)
                    | SpannerValue::Date(s)
                    | SpannerValue::Uuid(s) => b.append_value(s),
                    SpannerValue::Bool(v) => b.append_value(if *v { "true" } else { "false" }),
                    SpannerValue::Int64(v) => b.append_value(v.to_string()),
                    SpannerValue::Float64(v) => b.append_value(v.to_string()),
                    SpannerValue::Bytes(bytes) => b.append_value(BASE64_STANDARD.encode(bytes)),
                    other @ (SpannerValue::Array(_) | SpannerValue::Struct(_)) => {
                        b.append_value(other.to_serde_json().to_string());
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
    }
}

/// Convert a slice of decoded Spanner rows into an Arrow [`RecordBatch`] conforming to `schema`.
pub fn spanner_rows_to_record_batch(
    schema: &SchemaRef,
    rows: &[Vec<SpannerValue>],
) -> Result<RecordBatch, TransportError> {
    let expected_cols = schema.fields().len();
    for (row_idx, row) in rows.iter().enumerate() {
        if row.len() != expected_cols {
            return Err(TransportError::InvalidConfig(format!(
                "Spanner row {row_idx} has {} column(s), expected {expected_cols}",
                row.len()
            )));
        }
    }
    if expected_cols == 0 {
        return RecordBatch::try_new_with_options(
            Arc::clone(schema),
            Vec::new(),
            &RecordBatchOptions::new().with_row_count(Some(rows.len())),
        )
        .map_err(|err| {
            TransportError::InvalidConfig(format!(
                "failed to construct empty-column Spanner RecordBatch: {err}"
            ))
        });
    }
    let mut columns = Vec::with_capacity(expected_cols);
    for (col_idx, field) in schema.fields().iter().enumerate() {
        columns.push(build_spanner_column_array(field, rows, col_idx)?);
    }
    RecordBatch::try_new(Arc::clone(schema), columns).map_err(|err| {
        TransportError::InvalidConfig(format!(
            "failed to construct Spanner Arrow RecordBatch: {err}"
        ))
    })
}

struct SpannerCancelWrapper {
    cancelled: Arc<AtomicBool>,
    inner: Arc<dyn CancelHandle>,
}

impl CancelHandle for SpannerCancelWrapper {
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
        self.cancelled.store(true, Ordering::Release);
        Box::pin(async move { self.inner.cancel().await })
    }
}

fn wrap_cancel_handle(
    cancelled: &Arc<AtomicBool>,
    cancel: Option<Arc<dyn CancelHandle>>,
) -> Option<Arc<dyn CancelHandle>> {
    cancel.map(|inner| {
        let wrapped: Arc<dyn CancelHandle> = Arc::new(SpannerCancelWrapper {
            cancelled: Arc::clone(cancelled),
            inner,
        });
        wrapped
    })
}

enum SpannerArrowStreamInner {
    Channel(ChannelArrowStreamSource),
    Rows {
        rows: VecDeque<Vec<SpannerValue>>,
        batch_rows: usize,
    },
}

/// Pure-Rust [`ArrowStreamSource`] streaming chunked [`RecordBatch`] values from Cloud Spanner
/// rows or a bounded channel, paired with an optional out-of-band [`CancelHandle`].
pub struct SpannerArrowStream {
    schema: SchemaRef,
    inner: SpannerArrowStreamInner,
    cancelled: Arc<AtomicBool>,
    cancel: Option<Arc<dyn CancelHandle>>,
    exhausted: bool,
}

const _: fn() = || {
    fn assert_stream<T: ArrowStreamSource + Send + Unpin>() {}
    assert_stream::<SpannerArrowStream>();
};

impl SpannerArrowStream {
    /// Wrap a bounded [`mpsc::Receiver`] carrying [`RecordBatch`] values.
    #[must_use]
    pub fn from_channel(
        schema: SchemaRef,
        rx: mpsc::Receiver<Result<RecordBatch, TransportError>>,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        let cancelled = Arc::new(AtomicBool::new(false));
        let wrapped = wrap_cancel_handle(&cancelled, cancel);
        Self {
            schema: Arc::clone(&schema),
            inner: SpannerArrowStreamInner::Channel(ChannelArrowStreamSource::new(
                schema, rx, None,
            )),
            cancelled,
            cancel: wrapped,
            exhausted: false,
        }
    }

    /// Construct a chunked streaming adapter converting decoded Spanner rows into Arrow
    /// [`RecordBatch`] values of at most `batch_rows` rows per poll.
    #[must_use]
    pub fn from_rows(
        fields: &[SpannerStructField],
        rows: Vec<Vec<SpannerValue>>,
        batch_rows: usize,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        let schema = spanner_schema_to_arrow(fields);
        let cancelled = Arc::new(AtomicBool::new(false));
        let wrapped = wrap_cancel_handle(&cancelled, cancel);
        Self {
            schema,
            inner: SpannerArrowStreamInner::Rows {
                rows: VecDeque::from(rows),
                batch_rows: batch_rows.max(1),
            },
            cancelled,
            cancel: wrapped,
            exhausted: false,
        }
    }

    /// Construct a chunked [`SpannerArrowStream`] directly from a [`SpannerQueryResult`].
    #[must_use]
    pub fn from_query_result(
        result: SpannerQueryResult,
        batch_rows: usize,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        let fields = if !result.schema.is_empty() {
            result.schema
        } else {
            result
                .columns
                .into_iter()
                .map(|name| SpannerStructField {
                    name,
                    field_type: SpannerType::scalar(SpannerTypeCode::Unspecified),
                })
                .collect()
        };
        Self::from_rows(&fields, result.rows, batch_rows, cancel)
    }

    /// Attach or replace the out-of-band [`CancelHandle`] paired with this stream.
    #[must_use]
    pub fn with_cancel(mut self, cancel: Arc<dyn CancelHandle>) -> Self {
        self.cancel = wrap_cancel_handle(&self.cancelled, Some(cancel));
        self
    }
}

impl ArrowStreamSource for SpannerArrowStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn poll_next_batch(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        let this = self.get_mut();
        if this.exhausted {
            return Poll::Ready(None);
        }
        if this.cancelled.load(Ordering::Acquire) {
            this.exhausted = true;
            return Poll::Ready(Some(Err(TransportError::Cancelled)));
        }

        match &mut this.inner {
            SpannerArrowStreamInner::Channel(channel) => {
                match Pin::new(channel).poll_next_batch(cx) {
                    Poll::Ready(Some(Ok(batch))) => Poll::Ready(Some(Ok(batch))),
                    Poll::Ready(Some(Err(err))) => {
                        this.exhausted = true;
                        Poll::Ready(Some(Err(err)))
                    }
                    Poll::Ready(None) => {
                        this.exhausted = true;
                        Poll::Ready(None)
                    }
                    Poll::Pending => Poll::Pending,
                }
            }
            SpannerArrowStreamInner::Rows { rows, batch_rows } => {
                if rows.is_empty() {
                    this.exhausted = true;
                    return Poll::Ready(None);
                }
                let take = (*batch_rows).min(rows.len());
                let chunk: Vec<Vec<SpannerValue>> = rows.drain(..take).collect();
                match spanner_rows_to_record_batch(&this.schema, &chunk) {
                    Ok(batch) => Poll::Ready(Some(Ok(batch))),
                    Err(err) => {
                        this.exhausted = true;
                        Poll::Ready(Some(Err(err)))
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
    use std::sync::Arc;

    use arrow_array::{
        BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
        StringViewArray, TimestampMicrosecondArray,
    };
    use arrow_schema::{Field, Schema};

    use super::*;

    #[test]
    fn spanner_column_encoders_cover_scalar_and_temporal_types() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("active", DataType::Boolean, true),
            Field::new("score", DataType::Float64, true),
            Field::new("label", DataType::Utf8View, true),
            Field::new("raw", DataType::Binary, true),
            Field::new("day", DataType::Date32, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("amt", DataType::Decimal128(10, 2), true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![42, 99])),
                Arc::new(BooleanArray::from(vec![Some(true), None])),
                Arc::new(Float64Array::from(vec![Some(3.5), Some(f64::INFINITY)])),
                Arc::new(StringViewArray::from(vec![Some("alpha"), Some("beta")])),
                Arc::new(BinaryArray::from_opt_vec(vec![Some(b"hi"), None])),
                Arc::new(Date32Array::from(vec![Some(0), Some(20_000)])),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(0),
                    Some(1_000_500),
                ])),
                Arc::new(
                    Decimal128Array::from(vec![Some(-12345), Some(5)])
                        .with_precision_and_scale(10, 2)
                        .expect("dec"),
                ),
            ],
        )
        .expect("batch");
        let cols: Vec<String> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let encoders = bind_spanner_batch_encoders(&batch, &cols).expect("bind");
        assert_eq!(encoders[0].encode_row(0).unwrap().as_str(), Some("42"));
        assert_eq!(encoders[1].encode_row(0).unwrap().as_bool(), Some(true));
        assert!(encoders[1].encode_row(1).unwrap().is_null());
        assert_eq!(encoders[2].encode_row(0).unwrap().as_f64(), Some(3.5));
        assert_eq!(
            encoders[2].encode_row(1).unwrap().as_str(),
            Some("Infinity")
        );
        assert_eq!(encoders[3].encode_row(0).unwrap().as_str(), Some("alpha"));
        assert_eq!(encoders[4].encode_row(0).unwrap().as_str(), Some("aGk="));
        assert_eq!(
            encoders[5].encode_row(0).unwrap().as_str(),
            Some("1970-01-01")
        );
        assert_eq!(
            encoders[6].encode_row(0).unwrap().as_str(),
            Some("1970-01-01T00:00:00Z")
        );
        assert_eq!(
            encoders[6].encode_row(1).unwrap().as_str(),
            Some("1970-01-01T00:00:01.0005Z")
        );
        assert_eq!(encoders[7].encode_row(0).unwrap().as_str(), Some("-123.45"));
        assert_eq!(encoders[7].encode_row(1).unwrap().as_str(), Some("0.05"));

        let _mut0 = build_spanner_mutation_row(
            SpannerMutationMode::InsertOrUpdate,
            "items",
            &cols,
            &encoders,
            0,
        )
        .expect("mutation");
    }

    struct FlagCancel {
        fired: Arc<AtomicBool>,
    }

    impl CancelHandle for FlagCancel {
        fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
            self.fired.store(true, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
    }

    fn sample_spanner_fields() -> Vec<SpannerStructField> {
        vec![
            SpannerStructField {
                name: "id".into(),
                field_type: SpannerType::scalar(SpannerTypeCode::Int64),
            },
            SpannerStructField {
                name: "active".into(),
                field_type: SpannerType::scalar(SpannerTypeCode::Bool),
            },
            SpannerStructField {
                name: "score".into(),
                field_type: SpannerType::scalar(SpannerTypeCode::Float64),
            },
            SpannerStructField {
                name: "label".into(),
                field_type: SpannerType::scalar(SpannerTypeCode::String),
            },
            SpannerStructField {
                name: "raw".into(),
                field_type: SpannerType::scalar(SpannerTypeCode::Bytes),
            },
            SpannerStructField {
                name: "day".into(),
                field_type: SpannerType::scalar(SpannerTypeCode::Date),
            },
            SpannerStructField {
                name: "created_at".into(),
                field_type: SpannerType::scalar(SpannerTypeCode::Timestamp),
            },
            SpannerStructField {
                name: "tags".into(),
                field_type: SpannerType::array(SpannerType::scalar(SpannerTypeCode::String)),
            },
        ]
    }

    #[tokio::test]
    async fn spanner_arrow_stream_chunks_rows_all_types_and_channel() {
        use vertebra_db::ArrowStreamSourceExt as _;

        let fields = sample_spanner_fields();
        let rows = vec![
            vec![
                SpannerValue::Int64(1),
                SpannerValue::Bool(true),
                SpannerValue::Float64(1.25),
                SpannerValue::String("alpha".into()),
                SpannerValue::Bytes(vec![1, 2]),
                SpannerValue::Date("2024-02-29".into()),
                SpannerValue::Timestamp("1970-01-01T00:00:01.0005Z".into()),
                SpannerValue::Array(vec![SpannerValue::String("x".into())]),
            ],
            vec![
                SpannerValue::Int64(2),
                SpannerValue::Null,
                SpannerValue::Float64(2.5),
                SpannerValue::Null,
                SpannerValue::Null,
                SpannerValue::Date("1970-01-01".into()),
                SpannerValue::Timestamp("1970-01-01T02:00:00+02:00".into()),
                SpannerValue::Null,
            ],
            vec![
                SpannerValue::Int64(3),
                SpannerValue::Bool(false),
                SpannerValue::Float64(3.75),
                SpannerValue::String("gamma".into()),
                SpannerValue::Bytes(vec![9]),
                SpannerValue::Null,
                SpannerValue::Null,
                SpannerValue::Array(Vec::new()),
            ],
        ];

        let mut stream = SpannerArrowStream::from_rows(&fields, rows, 2, None);
        let schema = stream.schema();
        assert_eq!(schema.fields().len(), 8);
        assert_eq!(schema.field(5).data_type(), &DataType::Date32);
        assert_eq!(
            schema.field(6).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
        assert!(stream.cancel_handle().is_none());

        let b1 = stream.next_batch().await.expect("b1").expect("ok");
        let b2 = stream.next_batch().await.expect("b2").expect("ok");
        assert_eq!(b1.num_rows(), 2);
        assert_eq!(b2.num_rows(), 1);
        assert!(stream.next_batch().await.is_none());
        assert!(stream.next_batch().await.is_none());

        let days = b1
            .column(5)
            .as_any()
            .downcast_ref::<Date32Array>()
            .expect("date32");
        assert_eq!(days.value(0), 19_782);
        assert_eq!(days.value(1), 0);

        let ts = b1
            .column(6)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("ts");
        assert_eq!(ts.value(0), 1_000_500);
        assert_eq!(ts.value(1), 0);

        let tags = b1
            .column(7)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("tags");
        assert_eq!(tags.value(0), r#"["x"]"#);
        assert!(tags.is_null(1));

        // Channel-backed stream.
        let (tx, rx) = mpsc::channel(2);
        tx.send(Ok(b1)).await.expect("send b1");
        tx.send(Ok(b2)).await.expect("send b2");
        drop(tx);
        let mut chan_stream = SpannerArrowStream::from_channel(Arc::clone(&schema), rx, None);
        assert_eq!(chan_stream.schema(), schema);
        assert_eq!(
            chan_stream
                .next_batch()
                .await
                .expect("b1")
                .expect("ok")
                .num_rows(),
            2
        );
        assert_eq!(
            chan_stream
                .next_batch()
                .await
                .expect("b2")
                .expect("ok")
                .num_rows(),
            1
        );
        assert!(chan_stream.next_batch().await.is_none());
    }

    #[tokio::test]
    async fn spanner_arrow_stream_zero_row_preserves_schema() {
        use vertebra_db::ArrowStreamSourceExt as _;

        let fields = sample_spanner_fields();
        let result = SpannerQueryResult {
            columns: fields.iter().map(|f| f.name.clone()).collect(),
            schema: fields,
            rows: Vec::new(),
            row_count_exact: Some(0),
            row_count_lower_bound: None,
        };
        let mut stream = SpannerArrowStream::from_query_result(result, 4, None);
        let schema = stream.schema();
        assert_eq!(schema.fields().len(), 8);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert!(stream.next_batch().await.is_none());

        let (tx, rx) = mpsc::channel(1);
        drop(tx);
        let mut chan_empty = SpannerArrowStream::from_channel(Arc::clone(&schema), rx, None);
        assert_eq!(chan_empty.schema(), schema);
        assert!(chan_empty.next_batch().await.is_none());
    }

    #[tokio::test]
    async fn spanner_arrow_stream_rejects_invalid_payloads_and_maps_errors() {
        use vertebra_db::ArrowStreamSourceExt as _;
        use vertebra_db::gcp::GcpErrorInfo;

        let fields = vec![
            SpannerStructField {
                name: "id".into(),
                field_type: SpannerType::scalar(SpannerTypeCode::Int64),
            },
            SpannerStructField {
                name: "day".into(),
                field_type: SpannerType::scalar(SpannerTypeCode::Date),
            },
            SpannerStructField {
                name: "ts".into(),
                field_type: SpannerType::scalar(SpannerTypeCode::Timestamp),
            },
        ];

        // Wrong column count.
        let mut bad_arity =
            SpannerArrowStream::from_rows(&fields, vec![vec![SpannerValue::Int64(1)]], 4, None);
        assert!(matches!(
            bad_arity.next_batch().await.expect("err"),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(bad_arity.next_batch().await.is_none());

        // Type mismatch.
        let mut bad_type = SpannerArrowStream::from_rows(
            &fields,
            vec![vec![
                SpannerValue::String("oops".into()),
                SpannerValue::Null,
                SpannerValue::Null,
            ]],
            4,
            None,
        );
        assert!(matches!(
            bad_type.next_batch().await.expect("err"),
            Err(TransportError::InvalidConfig(_))
        ));

        // Impossible calendar date.
        let mut bad_date = SpannerArrowStream::from_rows(
            &fields,
            vec![vec![
                SpannerValue::Int64(1),
                SpannerValue::Date("2024-02-30".into()),
                SpannerValue::Null,
            ]],
            4,
            None,
        );
        assert!(matches!(
            bad_date.next_batch().await.expect("err"),
            Err(TransportError::InvalidConfig(_))
        ));

        // Invalid timestamp missing timezone.
        let mut bad_ts = SpannerArrowStream::from_rows(
            &fields,
            vec![vec![
                SpannerValue::Int64(1),
                SpannerValue::Null,
                SpannerValue::Timestamp("2024-02-29T10:00:00".into()),
            ]],
            4,
            None,
        );
        assert!(matches!(
            bad_ts.next_batch().await.expect("err"),
            Err(TransportError::InvalidConfig(_))
        ));

        assert!(matches!(
            spanner_error_to_transport(SpannerError::Gcp(GcpErrorInfo::new(1, "cancelled"))),
            TransportError::Cancelled
        ));
        assert!(matches!(
            spanner_error_to_transport(SpannerError::Gcp(GcpErrorInfo::new(
                9,
                "Spanner client is closed",
            ))),
            TransportError::Closed
        ));
        assert!(matches!(
            spanner_error_to_transport(SpannerError::InvalidArgument("bad".into())),
            TransportError::InvalidConfig(_)
        ));
        assert!(matches!(
            spanner_error_to_transport(SpannerError::DdlTimeout {
                operation: "op-1".into(),
                timeout_ms: 250,
            }),
            TransportError::Timeout(d) if d == Duration::from_millis(250)
        ));
    }

    #[tokio::test]
    async fn spanner_arrow_stream_cancel_handle_signals_and_aborts() {
        use vertebra_db::ArrowStreamSourceExt as _;

        let fields = vec![SpannerStructField {
            name: "id".into(),
            field_type: SpannerType::scalar(SpannerTypeCode::Int64),
        }];
        let rows = vec![
            vec![SpannerValue::Int64(1)],
            vec![SpannerValue::Int64(2)],
            vec![SpannerValue::Int64(3)],
        ];

        let fired = Arc::new(AtomicBool::new(false));
        let cancel: Arc<dyn CancelHandle> = Arc::new(FlagCancel {
            fired: Arc::clone(&fired),
        });
        let mut stream = SpannerArrowStream::from_rows(&fields, rows, 1, Some(cancel));
        assert_eq!(
            stream
                .next_batch()
                .await
                .expect("b1")
                .expect("ok")
                .num_rows(),
            1
        );
        stream
            .cancel_handle()
            .expect("cancel handle")
            .cancel()
            .await
            .expect("cancel ok");
        assert!(fired.load(Ordering::SeqCst));

        let err = stream
            .next_batch()
            .await
            .expect("cancel err")
            .expect_err("must yield Cancelled");
        assert!(matches!(err, TransportError::Cancelled));
        assert_eq!(err.sqlstate(), Some("57014"));
        assert!(stream.next_batch().await.is_none());

        let fired_chan = Arc::new(AtomicBool::new(false));
        let cancel_chan: Arc<dyn CancelHandle> = Arc::new(FlagCancel {
            fired: Arc::clone(&fired_chan),
        });
        let schema = spanner_schema_to_arrow(&fields);
        let batch =
            spanner_rows_to_record_batch(&schema, &[vec![SpannerValue::Int64(9)]]).expect("batch");
        let (tx, rx) = mpsc::channel(1);
        tx.send(Ok(batch)).await.expect("send");
        let mut chan_stream =
            SpannerArrowStream::from_channel(Arc::clone(&schema), rx, Some(cancel_chan));
        chan_stream
            .cancel_handle()
            .expect("handle")
            .cancel()
            .await
            .expect("cancel");
        assert!(fired_chan.load(Ordering::SeqCst));
        assert!(matches!(
            chan_stream.next_batch().await.expect("err"),
            Err(TransportError::Cancelled)
        ));
    }
}
