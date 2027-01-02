//! Arrow IPC to TDS `BulkLoadRequest` (`0x07` `BULK_LOAD`) ingestion for `vertebra-mssql`.

use std::borrow::Cow;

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
use arrow_schema::{DataType, Field, TimeUnit};
use chrono::{DateTime, NaiveDate};
use tiberius::numeric::Numeric;
use tiberius::{ColumnData, TokenRow};
use uuid::Uuid;
use vertebra_db::arrow_ffi::{ArrowFfiInput, decode_arrow_ipc};
use vertebra_db::arrow_shm::read_shm_arrow_frame_with;

use crate::arrow_export::{ARROW_EXTENSION_NAME_KEY, ARROW_UUID_EXTENSION_NAME};
use crate::errors::MssqlError;

const UNIX_EPOCH_CE_DAYS: i32 = 719_163;
const NANOS_PER_DAY: i64 = 86_400_000_000_000;

/// Decode an Arrow IPC stream or file byte slice into a vector of [`RecordBatch`]es.
pub fn decode_arrow_ipc_batches(ipc_bytes: &[u8]) -> Result<Vec<RecordBatch>, MssqlError> {
    decode_arrow_ipc_input(ipc_bytes)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| MssqlError::data(format!("corrupted RecordBatch in Arrow IPC: {e}")))
}

/// Decode an Arrow IPC stream or file byte slice into an [`ArrowFfiInput`].
pub fn decode_arrow_ipc_input(ipc_bytes: &[u8]) -> Result<ArrowFfiInput, MssqlError> {
    decode_arrow_ipc(ipc_bytes)
        .map_err(|e| MssqlError::data(format!("failed to decode Arrow IPC for bulk load: {e}")))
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
    let mut s = String::new();
    vertebra_db::sql_text::format_decimal128_into(val, scale, false, &mut s);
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

fn format_time_100ns(total_ns: i64) -> String {
    let ticks_100ns = total_ns.rem_euclid(NANOS_PER_DAY) / 100;
    let hours = ticks_100ns / 36_000_000_000;
    let mins = (ticks_100ns % 36_000_000_000) / 600_000_000;
    let secs = (ticks_100ns % 600_000_000) / 10_000_000;
    let frac_100ns = ticks_100ns % 10_000_000;
    format!("{hours:02}:{mins:02}:{secs:02}.{frac_100ns:07}")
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
    Uuid(&'a FixedSizeBinaryArray),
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
    /// Bind an Arrow column array using its [`Field`] metadata (e.g. `arrow.uuid` extension).
    pub fn bind_field(field: &Field, col: &'a dyn Array) -> Result<Self, MssqlError> {
        if matches!(field.data_type(), DataType::FixedSizeBinary(16))
            && field
                .metadata()
                .get(ARROW_EXTENSION_NAME_KEY)
                .map(String::as_str)
                == Some(ARROW_UUID_EXTENSION_NAME)
        {
            if col.data_type() != &DataType::FixedSizeBinary(16) {
                return Err(MssqlError::data(format!(
                    "column `{}` declared as arrow.uuid FixedSizeBinary(16), got {:?}",
                    field.name(),
                    col.data_type()
                )));
            }
            return Ok(Self::Uuid(col.as_fixed_size_binary()));
        }
        Self::bind(col)
    }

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
            Self::Uuid(a) => {
                if a.is_null(row_idx) {
                    return Ok(ColumnData::Guid(None));
                }
                let uuid = Uuid::from_slice(a.value(row_idx)).map_err(|e| {
                    MssqlError::data(format!(
                        "invalid 16-byte arrow.uuid value at row {row_idx}: {e}"
                    ))
                })?;
                Ok(ColumnData::Guid(Some(uuid)))
            }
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
                ColumnData::String(Some(Cow::Owned(format_time_100ns(a.value(row_idx)))))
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
        let schema = batch.schema_ref();
        let mut columns =
            Vec::with_capacity(indices.map_or_else(|| batch.num_columns(), <[usize]>::len));
        if let Some(col_indices) = indices {
            for &idx in col_indices {
                columns.push(MssqlColumnReader::bind_field(
                    schema.field(idx),
                    batch.column(idx).as_ref(),
                )?);
            }
        } else {
            for (idx, col) in batch.columns().iter().enumerate() {
                columns.push(MssqlColumnReader::bind_field(
                    schema.field(idx),
                    col.as_ref(),
                )?);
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, StringArray};
    use arrow_ipc::writer::StreamWriter;
    use arrow_schema::{Field, Schema};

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
        let mut ipc = Vec::with_capacity(4096);
        {
            let mut writer = StreamWriter::try_new(&mut ipc, batch.schema_ref()).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        let decoded = decode_arrow_ipc_batches(&ipc).unwrap();
        assert_eq!(decoded.len(), 1);
        let token_rows = record_batch_to_token_rows(&decoded[0]).unwrap();
        assert_eq!(token_rows.len(), 2);
    }

    #[test]
    fn typed_arrow_export_roundtrips_decimal_time100ns_uuid_and_plain_fixed_binary() {
        use arrow_array::builder::FixedSizeBinaryBuilder;
        use chrono::NaiveTime;
        use tiberius::ColumnType;

        use crate::arrow_export::{build_arrow_schema, rows_to_record_batch};
        use crate::codecs::{MssqlCellValue, MssqlColumnMeta};

        let u1 = Uuid::parse_str("01020304-0506-0708-090a-0b0c0d0e0f10").unwrap();
        let u2 = Uuid::parse_str("f1e2d3c4-b5a6-9788-7766-554433221100").unwrap();
        let raw_hash: [u8; 16] = [0xAA; 16];

        let cols = vec![
            MssqlColumnMeta::new("amount", ColumnType::Decimaln).with_decimal_meta(18, 4),
            MssqlColumnMeta::new("max_frac", ColumnType::Numericn).with_decimal_meta(38, 38),
            MssqlColumnMeta::new("event_time", ColumnType::Timen),
            MssqlColumnMeta::new("item_id", ColumnType::Guid),
        ];
        let rows = vec![
            vec![
                MssqlCellValue::Decimal(Numeric::new_with_scale(123_456_789, 4)),
                MssqlCellValue::Decimal(Numeric::new_with_scale(-1, 38)),
                MssqlCellValue::Time(
                    NaiveTime::from_hms_nano_opt(12, 34, 56, 123_456_700).unwrap(),
                ),
                MssqlCellValue::Uuid(u1),
            ],
            vec![
                MssqlCellValue::Decimal(Numeric::new_with_scale(-98_765_432, 4)),
                MssqlCellValue::Decimal(Numeric::new_with_scale(0, 38)),
                MssqlCellValue::Time(
                    NaiveTime::from_hms_nano_opt(23, 59, 59, 999_999_900).unwrap(),
                ),
                MssqlCellValue::Uuid(u2),
            ],
            vec![
                MssqlCellValue::Null,
                MssqlCellValue::Null,
                MssqlCellValue::Null,
                MssqlCellValue::Null,
            ],
        ];

        let exported_schema = build_arrow_schema(&cols, &rows);
        let exported_batch = rows_to_record_batch(exported_schema, &rows).unwrap();

        let mut fields: Vec<Field> = exported_batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        fields.push(Field::new("digest", DataType::FixedSizeBinary(16), true));

        let mut digest_builder = FixedSizeBinaryBuilder::with_capacity(3, 16);
        digest_builder.append_value(raw_hash).unwrap();
        digest_builder.append_null();
        digest_builder.append_value([0x55; 16]).unwrap();

        let mut arrays = exported_batch.columns().to_vec();
        arrays.push(Arc::new(digest_builder.finish()));

        let combined = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
        let token_rows = record_batch_to_token_rows(&combined).unwrap();
        assert_eq!(token_rows.len(), 3);

        let r0: Vec<ColumnData<'static>> = token_rows[0].clone().into_iter().collect();
        assert_eq!(
            r0[0],
            ColumnData::Numeric(Some(Numeric::new_with_scale(123_456_789, 4)))
        );
        assert_eq!(
            r0[1],
            ColumnData::Numeric(Some(Numeric::new_with_scale(-1, 38)))
        );
        assert_eq!(
            r0[2],
            ColumnData::String(Some(Cow::Borrowed("12:34:56.1234567")))
        );
        assert_eq!(r0[3], ColumnData::Guid(Some(u1)));
        assert_eq!(
            r0[4],
            ColumnData::Binary(Some(Cow::Owned(raw_hash.to_vec())))
        );

        let r1: Vec<ColumnData<'static>> = token_rows[1].clone().into_iter().collect();
        assert_eq!(
            r1[0],
            ColumnData::Numeric(Some(Numeric::new_with_scale(-98_765_432, 4)))
        );
        assert_eq!(
            r1[1],
            ColumnData::Numeric(Some(Numeric::new_with_scale(0, 38)))
        );
        assert_eq!(
            r1[2],
            ColumnData::String(Some(Cow::Borrowed("23:59:59.9999999")))
        );
        assert_eq!(r1[3], ColumnData::Guid(Some(u2)));
        assert_eq!(r1[4], ColumnData::Binary(None));

        let r2: Vec<ColumnData<'static>> = token_rows[2].clone().into_iter().collect();
        assert_eq!(r2[0], ColumnData::Numeric(None));
        assert_eq!(r2[1], ColumnData::Numeric(None));
        assert_eq!(r2[2], ColumnData::String(None));
        assert_eq!(r2[3], ColumnData::Guid(None));
        assert_eq!(r2[4], ColumnData::Binary(Some(Cow::Owned(vec![0x55; 16]))));

        let projected = MssqlBatchReader::bind(&combined, Some(&[3, 4])).unwrap();
        assert_eq!(projected.num_rows(), 3);
        let p0: Vec<ColumnData<'static>> = projected.build_row(0).unwrap().into_iter().collect();
        assert_eq!(p0.len(), 2);
        assert_eq!(p0[0], ColumnData::Guid(Some(u1)));
        assert_eq!(
            p0[1],
            ColumnData::Binary(Some(Cow::Owned(raw_hash.to_vec())))
        );
        let p1: Vec<ColumnData<'static>> = projected.build_row(1).unwrap().into_iter().collect();
        assert_eq!(p1[0], ColumnData::Guid(Some(u2)));
        assert_eq!(p1[1], ColumnData::Binary(None));
        let p2: Vec<ColumnData<'static>> = projected.build_row(2).unwrap().into_iter().collect();
        assert_eq!(p2[0], ColumnData::Guid(None));
        assert_eq!(p2[1], ColumnData::Binary(Some(Cow::Owned(vec![0x55; 16]))));
    }

    #[test]
    fn bulk_load_edge_cases_uuid_validation_scale0_negative_decimal_and_time_wrap() {
        use std::collections::HashMap;

        use arrow_array::builder::FixedSizeBinaryBuilder;

        use crate::errors::MssqlErrorKind;

        let mut uuid_meta = HashMap::with_capacity(1);
        uuid_meta.insert(
            ARROW_EXTENSION_NAME_KEY.to_string(),
            ARROW_UUID_EXTENSION_NAME.to_string(),
        );

        let uuid_field = Field::new("item_id", DataType::FixedSizeBinary(16), true)
            .with_metadata(uuid_meta.clone());
        let wrong_bin = BinaryArray::from_opt_vec(vec![Some(b"0123456789abcdef".as_slice())]);
        let err = match MssqlColumnReader::bind_field(&uuid_field, &wrong_bin) {
            Ok(_) => panic!("arrow.uuid Field bound to BinaryArray must error"),
            Err(err) => err,
        };
        assert_eq!(err.kind, MssqlErrorKind::Data);

        let mut eight_byte_builder = FixedSizeBinaryBuilder::with_capacity(1, 8);
        eight_byte_builder.append_value([0x11; 8]).unwrap();
        let eight_byte_arr = eight_byte_builder.finish();

        let bad_uuid_reader = MssqlColumnReader::Uuid(&eight_byte_arr);
        let err = bad_uuid_reader
            .read_column_data(0)
            .expect_err("Uuid reader with 8-byte FixedSizeBinaryArray must error");
        assert_eq!(err.kind, MssqlErrorKind::Data);

        let short_uuid_field =
            Field::new("short_id", DataType::FixedSizeBinary(8), true).with_metadata(uuid_meta);
        let short_reader = MssqlColumnReader::bind_field(&short_uuid_field, &eight_byte_arr)
            .expect("FixedSizeBinary(8) with arrow.uuid metadata falls back to Binary");
        assert_eq!(
            short_reader.read_column_data(0).unwrap(),
            ColumnData::Binary(Some(Cow::Owned(vec![0x11; 8])))
        );

        let scale0_arr = Decimal128Array::from(vec![Some(-42i128), Some(0i128), None])
            .with_precision_and_scale(10, 0)
            .unwrap();
        let scale0_field = Field::new("neg_int_dec", DataType::Decimal128(10, 0), true);
        let scale0_reader =
            MssqlColumnReader::bind_field(&scale0_field, &scale0_arr).expect("bind scale-0 dec");
        assert_eq!(
            scale0_reader.read_column_data(0).unwrap(),
            ColumnData::Numeric(Some(Numeric::new_with_scale(-42, 0)))
        );
        assert_eq!(
            scale0_reader.read_column_data(1).unwrap(),
            ColumnData::Numeric(Some(Numeric::new_with_scale(0, 0)))
        );
        assert_eq!(
            scale0_reader.read_column_data(2).unwrap(),
            ColumnData::Numeric(None)
        );

        assert_eq!(format_time_100ns(0), "00:00:00.0000000");
        assert_eq!(format_time_100ns(100), "00:00:00.0000001");
        assert_eq!(format_time_100ns(-100), "23:59:59.9999999");
        assert_eq!(format_time_100ns(-NANOS_PER_DAY), "00:00:00.0000000");
        assert_eq!(format_time_100ns(NANOS_PER_DAY), "00:00:00.0000000");
        assert_eq!(format_time_100ns(NANOS_PER_DAY + 100), "00:00:00.0000001");
        assert_eq!(
            format_time_100ns(2 * NANOS_PER_DAY + 3_600_000_000_000 + 500),
            "01:00:00.0000005"
        );
    }
}
