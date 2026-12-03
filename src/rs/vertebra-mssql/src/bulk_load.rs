//! Arrow IPC to TDS `BulkLoadRequest` (`0x07` `BULK_LOAD`) ingestion for `vertebra-mssql`.

use std::borrow::Cow;
use std::io::Cursor;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Date64Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, LargeBinaryArray, LargeStringArray, RecordBatch, StringArray, StringViewArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_ipc::reader::{FileReader, StreamReader};
use arrow_schema::{DataType, TimeUnit};
use chrono::{DateTime, NaiveDate};
use tiberius::numeric::Numeric;
use tiberius::{ColumnData, TokenRow};
use vertebra_db::arrow_ffi::ArrowFfiInput;
use vertebra_db::arrow_shm::read_shm_arrow_frame_with;

use crate::errors::MssqlError;
use crate::params::MssqlParam;

const UNIX_EPOCH_CE_DAYS: i32 = 719_163;

/// Decode an Arrow IPC stream or file byte slice into a vector of [`RecordBatch`]es.
pub fn decode_arrow_ipc_batches(ipc_bytes: &[u8]) -> Result<Vec<RecordBatch>, MssqlError> {
    if ipc_bytes.starts_with(b"ARROW1") {
        let reader = FileReader::try_new(Cursor::new(ipc_bytes), None).map_err(|e| {
            MssqlError::data(format!(
                "failed to decode Arrow IPC file for bulk load: {e}"
            ))
        })?;
        let mut batches = Vec::new();
        for item in reader {
            let batch = item.map_err(|e| {
                MssqlError::data(format!("corrupted RecordBatch in Arrow IPC file: {e}"))
            })?;
            batches.push(batch);
        }
        return Ok(batches);
    }
    let reader = StreamReader::try_new(Cursor::new(ipc_bytes), None).map_err(|e| {
        MssqlError::data(format!(
            "failed to decode Arrow IPC stream for bulk load: {e}"
        ))
    })?;
    let mut batches = Vec::new();
    for item in reader {
        let batch = item.map_err(|e| {
            MssqlError::data(format!("corrupted RecordBatch in Arrow IPC stream: {e}"))
        })?;
        batches.push(batch);
    }
    Ok(batches)
}

/// Decode an Arrow IPC stream or file byte slice into an [`ArrowFfiInput`].
pub fn decode_arrow_ipc_input(ipc_bytes: &[u8]) -> Result<ArrowFfiInput, MssqlError> {
    if ipc_bytes.starts_with(b"ARROW1") {
        let reader = FileReader::try_new(Cursor::new(ipc_bytes), None).map_err(|e| {
            MssqlError::data(format!(
                "failed to decode Arrow IPC file for bulk load: {e}"
            ))
        })?;
        let schema = reader.schema();
        let mut batches = Vec::new();
        for item in reader {
            let batch = item.map_err(|e| {
                MssqlError::data(format!("corrupted RecordBatch in Arrow IPC file: {e}"))
            })?;
            batches.push(batch);
        }
        return Ok(ArrowFfiInput::from_batches(schema, batches));
    }
    let reader = StreamReader::try_new(Cursor::new(ipc_bytes), None).map_err(|e| {
        MssqlError::data(format!(
            "failed to decode Arrow IPC stream for bulk load: {e}"
        ))
    })?;
    let schema = reader.schema();
    let mut batches = Vec::new();
    for item in reader {
        let batch = item.map_err(|e| {
            MssqlError::data(format!("corrupted RecordBatch in Arrow IPC stream: {e}"))
        })?;
        batches.push(batch);
    }
    Ok(ArrowFfiInput::from_batches(schema, batches))
}

/// Read an Arrow IPC stream from a `VTBARROW` shared-memory segment (`shm_name`) and decode its [`RecordBatch`]es.
pub fn decode_shm_arrow_batches(shm_name: &str) -> Result<Vec<RecordBatch>, MssqlError> {
    read_shm_arrow_frame_with(shm_name, decode_arrow_ipc_batches).map_err(MssqlError::data)?
}

/// Read a `VTBARROW` shared-memory segment into an [`ArrowFfiInput`].
pub fn decode_shm_arrow_input(shm_name: &str) -> Result<ArrowFfiInput, MssqlError> {
    read_shm_arrow_frame_with(shm_name, decode_arrow_ipc_input).map_err(MssqlError::data)?
}

fn format_decimal128_string(val: i128, scale: i8) -> String {
    use std::fmt::Write as _;

    if scale <= 0 {
        let mut s = String::with_capacity(40);
        let _ = write!(s, "{val}");
        if scale < 0 {
            for _ in 0..scale.unsigned_abs() {
                s.push('0');
            }
        }
        return s;
    }
    let scale_u = scale as u32;
    let factor = 10_u128.pow(scale_u);
    let abs = val.unsigned_abs();
    let int_part = abs / factor;
    let frac_part = abs % factor;
    let mut s = String::with_capacity(42);
    if val < 0 {
        s.push('-');
    }
    let _ = write!(
        s,
        "{int_part}.{frac_part:0width$}",
        width = scale_u as usize
    );
    s
}

fn format_time_micros(total_us: i64) -> String {
    let rem_day = total_us.rem_euclid(86_400_000_000);
    let hours = rem_day / 3_600_000_000;
    let mins = (rem_day % 3_600_000_000) / 60_000_000;
    let secs = (rem_day % 60_000_000) / 1_000_000;
    let us = rem_day % 1_000_000;
    format!("{hours:02}:{mins:02}:{secs:02}.{us:06}")
}

/// Per-column typed Arrow array reader bound once per [`RecordBatch`] for TDS `0x07` `BulkLoad`.
pub enum MssqlColumnReader<'a> {
    Null,
    Boolean(&'a BooleanArray),
    UInt8(&'a UInt8Array),
    Int8(&'a Int8Array),
    Int16(&'a Int16Array),
    UInt16(&'a UInt16Array),
    Int32(&'a Int32Array),
    UInt32(&'a UInt32Array),
    Int64(&'a Int64Array),
    UInt64(&'a UInt64Array),
    Float32(&'a Float32Array),
    Float64(&'a Float64Array),
    Decimal128(&'a Decimal128Array, i8),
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
}

impl<'a> MssqlColumnReader<'a> {
    /// Bind an Arrow column array once for fast row-by-row TDS encoding.
    pub fn bind(col: &'a dyn Array) -> Result<Self, MssqlError> {
        match col.data_type() {
            DataType::Null => Ok(Self::Null),
            DataType::Boolean => Ok(Self::Boolean(col.as_boolean())),
            DataType::UInt8 => Ok(Self::UInt8(col.as_primitive::<UInt8Type>())),
            DataType::Int8 => Ok(Self::Int8(col.as_primitive::<Int8Type>())),
            DataType::Int16 => Ok(Self::Int16(col.as_primitive::<Int16Type>())),
            DataType::UInt16 => Ok(Self::UInt16(col.as_primitive::<UInt16Type>())),
            DataType::Int32 => Ok(Self::Int32(col.as_primitive::<Int32Type>())),
            DataType::UInt32 => Ok(Self::UInt32(col.as_primitive::<UInt32Type>())),
            DataType::Int64 => Ok(Self::Int64(col.as_primitive::<Int64Type>())),
            DataType::UInt64 => Ok(Self::UInt64(col.as_primitive::<UInt64Type>())),
            DataType::Float32 => Ok(Self::Float32(col.as_primitive::<Float32Type>())),
            DataType::Float64 => Ok(Self::Float64(col.as_primitive::<Float64Type>())),
            DataType::Decimal128(_, scale) => Ok(Self::Decimal128(
                col.as_primitive::<Decimal128Type>(),
                *scale,
            )),
            DataType::Utf8 => Ok(Self::Utf8(col.as_string::<i32>())),
            DataType::LargeUtf8 => Ok(Self::LargeUtf8(col.as_string::<i64>())),
            DataType::Utf8View => Ok(Self::Utf8View(col.as_string_view())),
            DataType::Binary => Ok(Self::Binary(col.as_binary::<i32>())),
            DataType::LargeBinary => Ok(Self::LargeBinary(col.as_binary::<i64>())),
            DataType::BinaryView => Ok(Self::BinaryView(col.as_binary_view())),
            DataType::FixedSizeBinary(_) => Ok(Self::FixedSizeBinary(col.as_fixed_size_binary())),
            DataType::Date32 => Ok(Self::Date32(col.as_primitive::<Date32Type>())),
            DataType::Date64 => Ok(Self::Date64(col.as_primitive::<Date64Type>())),
            DataType::Time32(TimeUnit::Second) => {
                Ok(Self::Time32Second(col.as_primitive::<Time32SecondType>()))
            }
            DataType::Time32(TimeUnit::Millisecond) => Ok(Self::Time32Millisecond(
                col.as_primitive::<Time32MillisecondType>(),
            )),
            DataType::Time64(TimeUnit::Microsecond) => Ok(Self::Time64Microsecond(
                col.as_primitive::<Time64MicrosecondType>(),
            )),
            DataType::Time64(TimeUnit::Nanosecond) => Ok(Self::Time64Nanosecond(
                col.as_primitive::<Time64NanosecondType>(),
            )),
            DataType::Timestamp(TimeUnit::Second, _) => Ok(Self::TimestampSecond(
                col.as_primitive::<TimestampSecondType>(),
            )),
            DataType::Timestamp(TimeUnit::Millisecond, _) => Ok(Self::TimestampMillisecond(
                col.as_primitive::<TimestampMillisecondType>(),
            )),
            DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(Self::TimestampMicrosecond(
                col.as_primitive::<TimestampMicrosecondType>(),
            )),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => Ok(Self::TimestampNanosecond(
                col.as_primitive::<TimestampNanosecondType>(),
            )),
            other => Err(MssqlError::data(format!(
                "unsupported Arrow column data type for MSSQL bulk load: {other:?}"
            ))),
        }
    }

    #[inline]
    pub fn read_column_data(&self, row_idx: usize) -> Result<ColumnData<'static>, MssqlError> {
        match self {
            Self::Null => Ok(ColumnData::String(None)),
            Self::Boolean(a) => Ok(if a.is_null(row_idx) {
                ColumnData::Bit(None)
            } else {
                ColumnData::Bit(Some(a.value(row_idx)))
            }),
            Self::UInt8(a) => Ok(if a.is_null(row_idx) {
                ColumnData::U8(None)
            } else {
                ColumnData::U8(Some(a.value(row_idx)))
            }),
            Self::Int8(a) => Ok(if a.is_null(row_idx) {
                ColumnData::I16(None)
            } else {
                ColumnData::I16(Some(i16::from(a.value(row_idx))))
            }),
            Self::Int16(a) => Ok(if a.is_null(row_idx) {
                ColumnData::I16(None)
            } else {
                ColumnData::I16(Some(a.value(row_idx)))
            }),
            Self::UInt16(a) => Ok(if a.is_null(row_idx) {
                ColumnData::I32(None)
            } else {
                ColumnData::I32(Some(i32::from(a.value(row_idx))))
            }),
            Self::Int32(a) => Ok(if a.is_null(row_idx) {
                ColumnData::I32(None)
            } else {
                ColumnData::I32(Some(a.value(row_idx)))
            }),
            Self::UInt32(a) => Ok(if a.is_null(row_idx) {
                ColumnData::I64(None)
            } else {
                ColumnData::I64(Some(i64::from(a.value(row_idx))))
            }),
            Self::Int64(a) => Ok(if a.is_null(row_idx) {
                ColumnData::I64(None)
            } else {
                ColumnData::I64(Some(a.value(row_idx)))
            }),
            Self::UInt64(a) => {
                if a.is_null(row_idx) {
                    return Ok(ColumnData::I64(None));
                }
                let v = a.value(row_idx);
                let signed = i64::try_from(v).map_err(|_| {
                    MssqlError::data(format!("UInt64 value {v} overflows SQL Server BIGINT"))
                })?;
                Ok(ColumnData::I64(Some(signed)))
            }
            Self::Float32(a) => Ok(if a.is_null(row_idx) {
                ColumnData::F32(None)
            } else {
                ColumnData::F32(Some(a.value(row_idx)))
            }),
            Self::Float64(a) => Ok(if a.is_null(row_idx) {
                ColumnData::F64(None)
            } else {
                ColumnData::F64(Some(a.value(row_idx)))
            }),
            Self::Decimal128(a, scale) => {
                if *scale >= 0 && (*scale as u8) <= Numeric::MAX_NUMERIC_SCALE {
                    if a.is_null(row_idx) {
                        Ok(ColumnData::Numeric(None))
                    } else {
                        Ok(ColumnData::Numeric(Some(Numeric::new_with_scale(
                            a.value(row_idx),
                            *scale as u8,
                        ))))
                    }
                } else if a.is_null(row_idx) {
                    Ok(ColumnData::String(None))
                } else {
                    Ok(ColumnData::String(Some(Cow::Owned(
                        format_decimal128_string(a.value(row_idx), *scale),
                    ))))
                }
            }
            Self::Utf8(a) => Ok(if a.is_null(row_idx) {
                ColumnData::String(None)
            } else {
                ColumnData::String(Some(Cow::Owned(a.value(row_idx).to_string())))
            }),
            Self::LargeUtf8(a) => Ok(if a.is_null(row_idx) {
                ColumnData::String(None)
            } else {
                ColumnData::String(Some(Cow::Owned(a.value(row_idx).to_string())))
            }),
            Self::Utf8View(a) => Ok(if a.is_null(row_idx) {
                ColumnData::String(None)
            } else {
                ColumnData::String(Some(Cow::Owned(a.value(row_idx).to_string())))
            }),
            Self::Binary(a) => Ok(if a.is_null(row_idx) {
                ColumnData::Binary(None)
            } else {
                ColumnData::Binary(Some(Cow::Owned(a.value(row_idx).to_vec())))
            }),
            Self::LargeBinary(a) => Ok(if a.is_null(row_idx) {
                ColumnData::Binary(None)
            } else {
                ColumnData::Binary(Some(Cow::Owned(a.value(row_idx).to_vec())))
            }),
            Self::BinaryView(a) => Ok(if a.is_null(row_idx) {
                ColumnData::Binary(None)
            } else {
                ColumnData::Binary(Some(Cow::Owned(a.value(row_idx).to_vec())))
            }),
            Self::FixedSizeBinary(a) => Ok(if a.is_null(row_idx) {
                ColumnData::Binary(None)
            } else {
                ColumnData::Binary(Some(Cow::Owned(a.value(row_idx).to_vec())))
            }),
            Self::Date32(a) => {
                if a.is_null(row_idx) {
                    return Ok(ColumnData::String(None));
                }
                let d = NaiveDate::from_num_days_from_ce_opt(a.value(row_idx) + UNIX_EPOCH_CE_DAYS)
                    .ok_or_else(|| MssqlError::data("Date32 out of range"))?;
                Ok(ColumnData::String(Some(Cow::Owned(d.to_string()))))
            }
            Self::Date64(a) => {
                if a.is_null(row_idx) {
                    return Ok(ColumnData::String(None));
                }
                let days = a.value(row_idx).div_euclid(86_400_000) as i32;
                let d = NaiveDate::from_num_days_from_ce_opt(days + UNIX_EPOCH_CE_DAYS)
                    .ok_or_else(|| MssqlError::data("Date64 out of range"))?;
                Ok(ColumnData::String(Some(Cow::Owned(d.to_string()))))
            }
            Self::Time32Second(a) => Ok(if a.is_null(row_idx) {
                ColumnData::String(None)
            } else {
                ColumnData::String(Some(Cow::Owned(format_time_micros(
                    i64::from(a.value(row_idx)) * 1_000_000,
                ))))
            }),
            Self::Time32Millisecond(a) => Ok(if a.is_null(row_idx) {
                ColumnData::String(None)
            } else {
                ColumnData::String(Some(Cow::Owned(format_time_micros(
                    i64::from(a.value(row_idx)) * 1_000,
                ))))
            }),
            Self::Time64Microsecond(a) => Ok(if a.is_null(row_idx) {
                ColumnData::String(None)
            } else {
                ColumnData::String(Some(Cow::Owned(format_time_micros(a.value(row_idx)))))
            }),
            Self::Time64Nanosecond(a) => Ok(if a.is_null(row_idx) {
                ColumnData::String(None)
            } else {
                ColumnData::String(Some(Cow::Owned(format_time_micros(
                    a.value(row_idx).div_euclid(1_000),
                ))))
            }),
            Self::TimestampSecond(a) => {
                if a.is_null(row_idx) {
                    return Ok(ColumnData::String(None));
                }
                let micros = a.value(row_idx).saturating_mul(1_000_000);
                let dt = DateTime::from_timestamp_micros(micros)
                    .ok_or_else(|| MssqlError::data("Timestamp out of range"))?;
                Ok(ColumnData::String(Some(Cow::Owned(
                    dt.naive_utc().format("%Y-%m-%dT%H:%M:%S%.6f").to_string(),
                ))))
            }
            Self::TimestampMillisecond(a) => {
                if a.is_null(row_idx) {
                    return Ok(ColumnData::String(None));
                }
                let micros = a.value(row_idx).saturating_mul(1_000);
                let dt = DateTime::from_timestamp_micros(micros)
                    .ok_or_else(|| MssqlError::data("Timestamp out of range"))?;
                Ok(ColumnData::String(Some(Cow::Owned(
                    dt.naive_utc().format("%Y-%m-%dT%H:%M:%S%.6f").to_string(),
                ))))
            }
            Self::TimestampMicrosecond(a) => {
                if a.is_null(row_idx) {
                    return Ok(ColumnData::String(None));
                }
                let dt = DateTime::from_timestamp_micros(a.value(row_idx))
                    .ok_or_else(|| MssqlError::data("Timestamp out of range"))?;
                Ok(ColumnData::String(Some(Cow::Owned(
                    dt.naive_utc().format("%Y-%m-%dT%H:%M:%S%.6f").to_string(),
                ))))
            }
            Self::TimestampNanosecond(a) => {
                if a.is_null(row_idx) {
                    return Ok(ColumnData::String(None));
                }
                let dt = DateTime::from_timestamp_micros(a.value(row_idx).div_euclid(1_000))
                    .ok_or_else(|| MssqlError::data("Timestamp out of range"))?;
                Ok(ColumnData::String(Some(Cow::Owned(
                    dt.naive_utc().format("%Y-%m-%dT%H:%M:%S%.6f").to_string(),
                ))))
            }
        }
    }
}

/// Bound per-batch reader that builds one [`TokenRow<'static>`] at a time for streaming TDS `BulkLoad`.
pub struct MssqlBatchReader<'a> {
    columns: Vec<MssqlColumnReader<'a>>,
    num_rows: usize,
}

impl<'a> MssqlBatchReader<'a> {
    /// Bind all selected columns in `batch` once.
    pub fn bind(batch: &'a RecordBatch, indices: Option<&[usize]>) -> Result<Self, MssqlError> {
        let mut columns =
            Vec::with_capacity(indices.map_or_else(|| batch.num_columns(), <[usize]>::len));
        if let Some(col_indices) = indices {
            for &idx in col_indices {
                columns.push(MssqlColumnReader::bind(batch.column(idx).as_ref())?);
            }
        } else {
            for col in batch.columns() {
                columns.push(MssqlColumnReader::bind(col.as_ref())?);
            }
        }
        Ok(Self {
            columns,
            num_rows: batch.num_rows(),
        })
    }

    #[inline]
    #[must_use]
    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    /// Build a single [`TokenRow<'static>`] for `row_idx`.
    #[inline]
    pub fn build_row(&self, row_idx: usize) -> Result<TokenRow<'static>, MssqlError> {
        let mut row = TokenRow::with_capacity(self.columns.len());
        for reader in &self.columns {
            row.push(reader.read_column_data(row_idx)?);
        }
        Ok(row)
    }
}

/// Convert an Arrow [`RecordBatch`] into owned [`TokenRow<'static>`] rows suitable for
/// `tiberius::BulkLoadRequest::send`.
pub fn record_batch_to_token_rows(
    batch: &RecordBatch,
) -> Result<Vec<TokenRow<'static>>, MssqlError> {
    let reader = MssqlBatchReader::bind(batch, None)?;
    let mut rows = Vec::with_capacity(reader.num_rows());
    for row_idx in 0..reader.num_rows() {
        rows.push(reader.build_row(row_idx)?);
    }
    Ok(rows)
}

/// Convert an Arrow [`RecordBatch`] into parameter rows (`Vec<Vec<MssqlParam>>`) and column names.
pub fn record_batch_to_param_rows(
    batch: &RecordBatch,
) -> Result<(Vec<String>, Vec<Vec<MssqlParam>>), MssqlError> {
    let schema = batch.schema();
    let col_names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    let num_rows = batch.num_rows();
    let num_cols = batch.num_columns();
    let mut rows: Vec<Vec<MssqlParam>> = (0..num_rows)
        .map(|_| Vec::with_capacity(num_cols))
        .collect();

    for col_idx in 0..num_cols {
        let col = batch.column(col_idx);
        for (row_idx, row_out) in rows.iter_mut().enumerate() {
            row_out.push(arrow_cell_to_param(col.as_ref(), row_idx)?);
        }
    }
    Ok((col_names, rows))
}

fn arrow_cell_to_param(col: &dyn Array, row_idx: usize) -> Result<MssqlParam, MssqlError> {
    if col.is_null(row_idx) {
        return Ok(MssqlParam::null());
    }
    match col.data_type() {
        DataType::Boolean => Ok(MssqlParam::Bool(col.as_boolean().value(row_idx))),
        DataType::UInt8 => Ok(MssqlParam::I64(i64::from(
            col.as_primitive::<UInt8Type>().value(row_idx),
        ))),
        DataType::Int8 => Ok(MssqlParam::I64(i64::from(
            col.as_primitive::<Int8Type>().value(row_idx),
        ))),
        DataType::Int16 => Ok(MssqlParam::I64(i64::from(
            col.as_primitive::<Int16Type>().value(row_idx),
        ))),
        DataType::UInt16 => Ok(MssqlParam::I64(i64::from(
            col.as_primitive::<UInt16Type>().value(row_idx),
        ))),
        DataType::Int32 => Ok(MssqlParam::I64(i64::from(
            col.as_primitive::<Int32Type>().value(row_idx),
        ))),
        DataType::UInt32 => Ok(MssqlParam::I64(i64::from(
            col.as_primitive::<UInt32Type>().value(row_idx),
        ))),
        DataType::Int64 => Ok(MssqlParam::I64(
            col.as_primitive::<Int64Type>().value(row_idx),
        )),
        DataType::UInt64 => {
            let v = col.as_primitive::<UInt64Type>().value(row_idx);
            let signed = i64::try_from(v).map_err(|_| {
                MssqlError::data(format!("UInt64 value {v} overflows SQL Server BIGINT"))
            })?;
            Ok(MssqlParam::I64(signed))
        }
        DataType::Float32 => Ok(MssqlParam::F64(f64::from(
            col.as_primitive::<Float32Type>().value(row_idx),
        ))),
        DataType::Float64 => Ok(MssqlParam::F64(
            col.as_primitive::<Float64Type>().value(row_idx),
        )),
        DataType::Utf8 => Ok(MssqlParam::String(
            col.as_string::<i32>().value(row_idx).to_string(),
        )),
        DataType::LargeUtf8 => Ok(MssqlParam::String(
            col.as_string::<i64>().value(row_idx).to_string(),
        )),
        DataType::Binary => Ok(MssqlParam::Bytes(
            col.as_binary::<i32>().value(row_idx).to_vec(),
        )),
        DataType::LargeBinary => Ok(MssqlParam::Bytes(
            col.as_binary::<i64>().value(row_idx).to_vec(),
        )),
        DataType::Date32 => {
            let days = col.as_primitive::<Date32Type>().value(row_idx);
            let d = NaiveDate::from_num_days_from_ce_opt(days + UNIX_EPOCH_CE_DAYS)
                .ok_or_else(|| MssqlError::data("Date32 out of range"))?;
            Ok(MssqlParam::Date(d))
        }
        DataType::Timestamp(unit, _) => {
            let micros = match unit {
                TimeUnit::Second => {
                    col.as_primitive::<TimestampSecondType>().value(row_idx) * 1_000_000
                }
                TimeUnit::Millisecond => {
                    col.as_primitive::<TimestampMillisecondType>()
                        .value(row_idx)
                        * 1_000
                }
                TimeUnit::Microsecond => col
                    .as_primitive::<TimestampMicrosecondType>()
                    .value(row_idx),
                TimeUnit::Nanosecond => {
                    col.as_primitive::<TimestampNanosecondType>().value(row_idx) / 1_000
                }
            };
            let dt = DateTime::from_timestamp_micros(micros)
                .ok_or_else(|| MssqlError::data("Timestamp out of range"))?;
            Ok(MssqlParam::DateTime(dt.naive_utc()))
        }
        other => Err(MssqlError::data(format!(
            "unsupported Arrow column data type for MSSQL bulk load: {other:?}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{Field, Schema};

    use crate::arrow_export::encode_batch_to_ipc_stream;

    use super::*;

    #[test]
    fn arrow_batch_roundtrips_to_tds_token_rows() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![10, 20])),
                Arc::new(StringArray::from(vec![Some("alpha"), None])),
            ],
        )
        .unwrap();
        let ipc = encode_batch_to_ipc_stream(&batch).unwrap();
        let decoded = decode_arrow_ipc_batches(&ipc).unwrap();
        assert_eq!(decoded.len(), 1);
        let token_rows = record_batch_to_token_rows(&decoded[0]).unwrap();
        assert_eq!(token_rows.len(), 2);
    }
}
