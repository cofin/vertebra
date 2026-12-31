use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    Decimal256Array, DictionaryArray, DurationMicrosecondArray, DurationMillisecondArray,
    DurationNanosecondArray, DurationSecondArray, FixedSizeBinaryArray, Float16Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, IntervalDayTimeArray,
    IntervalMonthDayNanoArray, IntervalYearMonthArray, LargeBinaryArray, LargeStringArray,
    StringArray, StringViewArray, StructArray, Time32MillisecondArray, Time32SecondArray,
    Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt8Array,
    UInt16Array, UInt32Array, UInt64Array, types as arrow_types,
};
use arrow_schema::TimeUnit;
use bytes::{BufMut, BytesMut};

use crate::codecs::temporal::{validate_interval_parts, validate_time_micros};
use crate::codecs::{CodecContext, JSONB_OID, encode_value_with_catalog};
use crate::errors::PostgresError;
use crate::result::{
    Format, PG_DATE_NEG_INF, PG_DATE_POS_INF, PG_TS_NEG_INF, PG_TS_POS_INF, PgValue,
};
use crate::types::TypeCatalog;

use super::extract::{downcast_array, downcast_err, extract_field_value};
use super::plan::{
    BinaryTargetKind, DictKeyType, FieldImporter, FloatTargetKind, IntTargetKind, MILLIS_PER_DAY,
    StringTargetKind, TemporalStructTarget, UNIX_TO_PG_EPOCH_DAYS, UNIX_TO_PG_EPOCH_MICROS,
};

pub(crate) struct BoundBatchEncoder<'a> {
    pub(super) columns: Vec<BoundColumnEncoder<'a>>,
    pub(super) col_count_i16: i16,
    pub(super) num_rows: usize,
}

impl<'a> BoundBatchEncoder<'a> {
    #[inline]
    pub(crate) fn num_rows(&self) -> usize {
        self.num_rows
    }

    #[inline]
    pub(crate) fn num_columns(&self) -> usize {
        self.columns.len()
    }

    #[inline]
    pub(crate) fn encode_row_into(
        &self,
        row_idx: usize,
        max_field_bytes: usize,
        max_row_bytes: usize,
        field_ctx: &CodecContext,
        catalog: &TypeCatalog,
        out: &mut BytesMut,
    ) -> Result<(), PostgresError> {
        out.put_i16(self.col_count_i16);
        let mut row_payload_bytes = 0usize;
        for col in &self.columns {
            let flen = col.encode_cell_binary(row_idx, max_field_bytes, field_ctx, catalog, out)?;
            row_payload_bytes = row_payload_bytes.checked_add(flen).ok_or_else(|| {
                PostgresError::Data("encoded COPY row payload size overflowed".to_string())
            })?;
            if row_payload_bytes > max_row_bytes {
                return Err(PostgresError::Data(format!(
                    "encoded COPY row payload {row_payload_bytes} exceeds max_row_bytes {max_row_bytes}"
                )));
            }
        }
        Ok(())
    }
}

enum BoundDictKeys<'a> {
    Int8(&'a DictionaryArray<arrow_types::Int8Type>),
    Int16(&'a DictionaryArray<arrow_types::Int16Type>),
    Int32(&'a DictionaryArray<arrow_types::Int32Type>),
    Int64(&'a DictionaryArray<arrow_types::Int64Type>),
    UInt8(&'a DictionaryArray<arrow_types::UInt8Type>),
    UInt16(&'a DictionaryArray<arrow_types::UInt16Type>),
    UInt32(&'a DictionaryArray<arrow_types::UInt32Type>),
    UInt64(&'a DictionaryArray<arrow_types::UInt64Type>),
}

impl<'a> BoundDictKeys<'a> {
    #[inline]
    fn is_null(&self, row_idx: usize) -> bool {
        match self {
            Self::Int8(d) => d.is_null(row_idx),
            Self::Int16(d) => d.is_null(row_idx),
            Self::Int32(d) => d.is_null(row_idx),
            Self::Int64(d) => d.is_null(row_idx),
            Self::UInt8(d) => d.is_null(row_idx),
            Self::UInt16(d) => d.is_null(row_idx),
            Self::UInt32(d) => d.is_null(row_idx),
            Self::UInt64(d) => d.is_null(row_idx),
        }
    }

    #[inline]
    fn value_index(&self, row_idx: usize, values_len: usize) -> Result<usize, PostgresError> {
        use arrow_buffer::ArrowNativeType;
        let idx = match self {
            Self::Int8(d) => d.keys().value(row_idx).to_usize(),
            Self::Int16(d) => d.keys().value(row_idx).to_usize(),
            Self::Int32(d) => d.keys().value(row_idx).to_usize(),
            Self::Int64(d) => d.keys().value(row_idx).to_usize(),
            Self::UInt8(d) => d.keys().value(row_idx).to_usize(),
            Self::UInt16(d) => d.keys().value(row_idx).to_usize(),
            Self::UInt32(d) => d.keys().value(row_idx).to_usize(),
            Self::UInt64(d) => d.keys().value(row_idx).to_usize(),
        }
        .ok_or_else(|| {
            PostgresError::Data("invalid negative or overflowing Arrow dictionary key".to_string())
        })?;
        if idx >= values_len {
            return Err(PostgresError::Data(format!(
                "Arrow dictionary key index {idx} out of bounds for dictionary of length {values_len}"
            )));
        }
        Ok(idx)
    }
}

enum BoundTime64Us<'a> {
    Time64(&'a Time64MicrosecondArray),
    Int64(&'a Int64Array),
}

enum BoundColumnKind<'a> {
    Null,
    Bool(&'a BooleanArray),
    Int8(&'a Int8Array, IntTargetKind),
    Int16(&'a Int16Array, IntTargetKind),
    Int32(&'a Int32Array, IntTargetKind),
    Int64(&'a Int64Array, IntTargetKind),
    UInt8(&'a UInt8Array, IntTargetKind),
    UInt16(&'a UInt16Array, IntTargetKind),
    UInt32(&'a UInt32Array, IntTargetKind),
    UInt64(&'a UInt64Array, IntTargetKind),
    Float16(&'a Float16Array, FloatTargetKind),
    Float32(&'a Float32Array, FloatTargetKind),
    Float64(&'a Float64Array, FloatTargetKind),
    Utf8(&'a StringArray, StringTargetKind, bool),
    LargeUtf8(&'a LargeStringArray, StringTargetKind, bool),
    Utf8View(&'a StringViewArray, StringTargetKind, bool),
    Binary(&'a BinaryArray),
    LargeBinary(&'a LargeBinaryArray),
    BinaryView(&'a BinaryViewArray),
    FixedSizeBinary(&'a FixedSizeBinaryArray, usize),
    Decimal128(&'a Decimal128Array, u8, i8),
    Decimal256(&'a Decimal256Array, u8, i8),
    Date32(&'a Date32Array),
    Date64(&'a Date64Array),
    Time32Sec(&'a Time32SecondArray),
    Time32Ms(&'a Time32MillisecondArray),
    Time64Us(BoundTime64Us<'a>),
    Time64Ns(&'a Time64NanosecondArray),
    TimestampSec(&'a TimestampSecondArray),
    TimestampMs(&'a TimestampMillisecondArray),
    TimestampUs(&'a TimestampMicrosecondArray),
    TimestampNs(&'a TimestampNanosecondArray),
    IntervalYearMonth(&'a IntervalYearMonthArray),
    IntervalDayTime(&'a IntervalDayTimeArray),
    IntervalMonthDayNano(&'a IntervalMonthDayNanoArray),
    DurationSec(&'a DurationSecondArray),
    DurationMs(&'a DurationMillisecondArray),
    DurationUs(&'a DurationMicrosecondArray),
    DurationNs(&'a DurationNanosecondArray),
    PgDateStruct {
        st: &'a StructArray,
        kind: &'a Int8Array,
        value: &'a Int32Array,
    },
    PgTimestampStruct {
        st: &'a StructArray,
        kind: &'a Int8Array,
        value: &'a Int64Array,
    },
    PgIntervalStruct {
        st: &'a StructArray,
        months: &'a Int32Array,
        days: &'a Int32Array,
        micros: &'a Int64Array,
    },
    Dictionary {
        keys: BoundDictKeys<'a>,
        values_len: usize,
        values: Box<BoundColumnEncoder<'a>>,
    },
    Fallback {
        importer: &'a FieldImporter,
        array: &'a dyn Array,
        target_oid: u32,
    },
}

pub(super) struct BoundColumnEncoder<'a> {
    has_nulls: bool,
    kind: BoundColumnKind<'a>,
}

#[inline]
fn check_field_len(flen: usize, max_field_bytes: usize) -> Result<i32, PostgresError> {
    if flen > max_field_bytes {
        return Err(PostgresError::Data(format!(
            "encoded COPY field length {flen} exceeds max_field_bytes {max_field_bytes}"
        )));
    }
    i32::try_from(flen).map_err(|_| {
        PostgresError::Data(format!("encoded COPY field length {flen} exceeds i32::MAX"))
    })
}

#[inline]
fn write_int_target_binary(
    val: i128,
    target: IntTargetKind,
    max_field_bytes: usize,
    out: &mut BytesMut,
) -> Result<usize, PostgresError> {
    match target {
        IntTargetKind::Int2 => {
            let n = i16::try_from(val)
                .map_err(|_| PostgresError::Data(format!("Arrow integer {val} overflows INT2")))?;
            check_field_len(2, max_field_bytes)?;
            out.put_i32(2);
            out.put_i16(n);
            Ok(2)
        }
        IntTargetKind::Int4 => {
            let n = i32::try_from(val)
                .map_err(|_| PostgresError::Data(format!("Arrow integer {val} overflows INT4")))?;
            check_field_len(4, max_field_bytes)?;
            out.put_i32(4);
            out.put_i32(n);
            Ok(4)
        }
        IntTargetKind::Int8 => {
            let n = i64::try_from(val)
                .map_err(|_| PostgresError::Data(format!("Arrow integer {val} overflows INT8")))?;
            check_field_len(8, max_field_bytes)?;
            out.put_i32(8);
            out.put_i64(n);
            Ok(8)
        }
        IntTargetKind::OidU32 => {
            let u = u32::try_from(val).map_err(|_| {
                PostgresError::Data(format!(
                    "Arrow integer {val} overflows unsigned 32-bit PostgreSQL OID/XID/CID"
                ))
            })?;
            check_field_len(4, max_field_bytes)?;
            out.put_i32(4);
            out.put_u32(u);
            Ok(4)
        }
        IntTargetKind::Numeric => {
            let len_pos = out.len();
            out.put_i32(0);
            crate::codecs::numeric::encode_i128_as_numeric_binary(val, out)?;
            let flen = out.len() - len_pos - 4;
            let flen_i32 = check_field_len(flen, max_field_bytes)?;
            out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
            Ok(flen)
        }
    }
}

#[inline]
fn write_str_target_binary(
    s: &str,
    target: StringTargetKind,
    is_jsonb: bool,
    max_field_bytes: usize,
    field_ctx: &CodecContext,
    out: &mut BytesMut,
) -> Result<usize, PostgresError> {
    let bytes = s.as_bytes();
    if bytes.contains(&0) {
        return Err(PostgresError::Data(
            "PostgreSQL text/json value in Arrow batch cannot contain embedded NUL byte"
                .to_string(),
        ));
    }
    match target {
        StringTargetKind::Text => {
            let flen_i32 = check_field_len(bytes.len(), max_field_bytes)?;
            out.put_i32(flen_i32);
            out.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        StringTargetKind::Json => {
            let len_pos = out.len();
            out.put_i32(0);
            if is_jsonb {
                crate::codecs::json::encode_jsonb_binary(bytes, out, field_ctx)?;
            } else {
                crate::codecs::json::encode_json_binary(bytes, out, field_ctx)?;
            }
            let flen = out.len() - len_pos - 4;
            let flen_i32 = check_field_len(flen, max_field_bytes)?;
            out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
            Ok(flen)
        }
        StringTargetKind::NumericDecimal => {
            let num = crate::codecs::numeric::decode_numeric_text(s)?;
            let len_pos = out.len();
            out.put_i32(0);
            crate::codecs::numeric::encode_numeric_binary(&num, out)?;
            let flen = out.len() - len_pos - 4;
            let flen_i32 = check_field_len(flen, max_field_bytes)?;
            out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
            Ok(flen)
        }
    }
}

#[inline]
fn write_timestamp_tick_binary(
    raw: i64,
    unit: TimeUnit,
    max_field_bytes: usize,
    out: &mut BytesMut,
) -> Result<usize, PostgresError> {
    let unix_us: i128 = match unit {
        TimeUnit::Second => i128::from(raw) * 1_000_000,
        TimeUnit::Millisecond => i128::from(raw) * 1_000,
        TimeUnit::Microsecond => i128::from(raw),
        TimeUnit::Nanosecond => {
            if raw % 1_000 != 0 {
                return Err(PostgresError::Data(format!(
                    "refusing sub-microsecond truncation for Arrow Timestamp(Nanosecond) value {raw} (ns % 1000 != 0)"
                )));
            }
            i128::from(raw / 1_000)
        }
    };
    let pg_us_128 = unix_us - UNIX_TO_PG_EPOCH_MICROS;
    let Ok(pg_us) = i64::try_from(pg_us_128) else {
        return Err(PostgresError::Data(format!(
            "Arrow Timestamp value {raw} ({unit:?}) overflows PostgreSQL i64 microsecond bounds"
        )));
    };
    if !(crate::codecs::temporal::PG_TS_MIN_FINITE..=crate::codecs::temporal::PG_TS_MAX_FINITE)
        .contains(&pg_us)
    {
        return Err(PostgresError::Data(format!(
            "Arrow Timestamp value {pg_us}us is outside PostgreSQL finite timestamp range"
        )));
    }
    check_field_len(8, max_field_bytes)?;
    out.put_i32(8);
    out.put_i64(pg_us);
    Ok(8)
}

#[inline]
fn write_pg_date_days_binary(
    pg_days_i64: i64,
    label: &str,
    max_field_bytes: usize,
    out: &mut BytesMut,
) -> Result<usize, PostgresError> {
    let pg_days = i32::try_from(pg_days_i64)
        .map_err(|_| PostgresError::Data(format!("{label} overflows PostgreSQL i32 days")))?;
    if !(crate::codecs::temporal::PG_DATE_MIN_FINITE..=crate::codecs::temporal::PG_DATE_MAX_FINITE)
        .contains(&pg_days)
    {
        return Err(PostgresError::Data(format!(
            "{label} -> {pg_days} is outside PostgreSQL finite date bounds"
        )));
    }
    check_field_len(4, max_field_bytes)?;
    out.put_i32(4);
    out.put_i32(pg_days);
    Ok(4)
}

#[inline]
fn write_interval_binary(
    months: i32,
    days: i32,
    micros: i64,
    max_field_bytes: usize,
    out: &mut BytesMut,
) -> Result<usize, PostgresError> {
    let (m, d, u) = validate_interval_parts(months, days, micros)?;
    check_field_len(16, max_field_bytes)?;
    out.put_i32(16);
    out.put_i64(u);
    out.put_i32(d);
    out.put_i32(m);
    Ok(16)
}

impl<'a> BoundColumnEncoder<'a> {
    pub(super) fn bind(
        importer: &'a FieldImporter,
        array: &'a dyn Array,
        target_oid: u32,
        base_oid: u32,
    ) -> Result<Self, PostgresError> {
        let has_nulls = array.null_count() > 0;
        let is_jsonb = base_oid == JSONB_OID;
        let kind = match importer {
            FieldImporter::Null => BoundColumnKind::Null,
            FieldImporter::Bool => {
                BoundColumnKind::Bool(downcast_array::<BooleanArray>(array, "BooleanArray")?)
            }
            FieldImporter::Int8(t) => {
                BoundColumnKind::Int8(downcast_array::<Int8Array>(array, "Int8Array")?, *t)
            }
            FieldImporter::Int16(t) => {
                BoundColumnKind::Int16(downcast_array::<Int16Array>(array, "Int16Array")?, *t)
            }
            FieldImporter::Int32(t) => {
                BoundColumnKind::Int32(downcast_array::<Int32Array>(array, "Int32Array")?, *t)
            }
            FieldImporter::Int64(t) => {
                BoundColumnKind::Int64(downcast_array::<Int64Array>(array, "Int64Array")?, *t)
            }
            FieldImporter::UInt8(t) => {
                BoundColumnKind::UInt8(downcast_array::<UInt8Array>(array, "UInt8Array")?, *t)
            }
            FieldImporter::UInt16(t) => {
                BoundColumnKind::UInt16(downcast_array::<UInt16Array>(array, "UInt16Array")?, *t)
            }
            FieldImporter::UInt32(t) => {
                BoundColumnKind::UInt32(downcast_array::<UInt32Array>(array, "UInt32Array")?, *t)
            }
            FieldImporter::UInt64(t) => {
                BoundColumnKind::UInt64(downcast_array::<UInt64Array>(array, "UInt64Array")?, *t)
            }
            FieldImporter::Float16(t) => {
                BoundColumnKind::Float16(downcast_array::<Float16Array>(array, "Float16Array")?, *t)
            }
            FieldImporter::Float32(t) => {
                BoundColumnKind::Float32(downcast_array::<Float32Array>(array, "Float32Array")?, *t)
            }
            FieldImporter::Float64(t) => {
                BoundColumnKind::Float64(downcast_array::<Float64Array>(array, "Float64Array")?, *t)
            }
            FieldImporter::Utf8(t) => BoundColumnKind::Utf8(
                downcast_array::<StringArray>(array, "StringArray")?,
                *t,
                is_jsonb,
            ),
            FieldImporter::LargeUtf8(t) => BoundColumnKind::LargeUtf8(
                downcast_array::<LargeStringArray>(array, "LargeStringArray")?,
                *t,
                is_jsonb,
            ),
            FieldImporter::Utf8View(t) => BoundColumnKind::Utf8View(
                downcast_array::<StringViewArray>(array, "StringViewArray")?,
                *t,
                is_jsonb,
            ),
            FieldImporter::Binary(BinaryTargetKind::Bytea) => {
                BoundColumnKind::Binary(downcast_array::<BinaryArray>(array, "BinaryArray")?)
            }
            FieldImporter::Binary(BinaryTargetKind::Uuid) => {
                unreachable!("UUID uses FixedSizeBinary")
            }
            FieldImporter::LargeBinary => {
                BoundColumnKind::LargeBinary(downcast_array::<LargeBinaryArray>(
                    array,
                    "LargeBinaryArray",
                )?)
            }
            FieldImporter::BinaryView => BoundColumnKind::BinaryView(downcast_array::<
                BinaryViewArray,
            >(
                array, "BinaryViewArray"
            )?),
            FieldImporter::FixedSizeBinary { size, .. } => BoundColumnKind::FixedSizeBinary(
                downcast_array::<FixedSizeBinaryArray>(array, "FixedSizeBinaryArray")?,
                *size as usize,
            ),
            FieldImporter::Decimal128 { precision, scale } => BoundColumnKind::Decimal128(
                downcast_array::<Decimal128Array>(array, "Decimal128Array")?,
                *precision,
                *scale,
            ),
            FieldImporter::Decimal256 { precision, scale } => BoundColumnKind::Decimal256(
                downcast_array::<Decimal256Array>(array, "Decimal256Array")?,
                *precision,
                *scale,
            ),
            FieldImporter::Date32 => {
                BoundColumnKind::Date32(downcast_array::<Date32Array>(array, "Date32Array")?)
            }
            FieldImporter::Date64 => {
                BoundColumnKind::Date64(downcast_array::<Date64Array>(array, "Date64Array")?)
            }
            FieldImporter::Time32Sec => BoundColumnKind::Time32Sec(downcast_array::<
                Time32SecondArray,
            >(
                array, "Time32SecondArray"
            )?),
            FieldImporter::Time32Ms => {
                BoundColumnKind::Time32Ms(downcast_array::<Time32MillisecondArray>(
                    array,
                    "Time32MillisecondArray",
                )?)
            }
            FieldImporter::Time64Us => {
                if let Some(arr) = array.as_any().downcast_ref::<Time64MicrosecondArray>() {
                    BoundColumnKind::Time64Us(BoundTime64Us::Time64(arr))
                } else if let Some(arr) = array.as_any().downcast_ref::<Int64Array>() {
                    BoundColumnKind::Time64Us(BoundTime64Us::Int64(arr))
                } else {
                    return Err(downcast_err(
                        "Time64MicrosecondArray or Int64Array",
                        array.data_type(),
                    ));
                }
            }
            FieldImporter::Time64Ns => BoundColumnKind::Time64Ns(downcast_array::<
                Time64NanosecondArray,
            >(
                array, "Time64NanosecondArray"
            )?),
            FieldImporter::Timestamp { unit, .. } => match unit {
                TimeUnit::Second => BoundColumnKind::TimestampSec(downcast_array::<
                    TimestampSecondArray,
                >(
                    array, "TimestampSecondArray"
                )?),
                TimeUnit::Millisecond => {
                    BoundColumnKind::TimestampMs(downcast_array::<TimestampMillisecondArray>(
                        array,
                        "TimestampMillisecondArray",
                    )?)
                }
                TimeUnit::Microsecond => {
                    BoundColumnKind::TimestampUs(downcast_array::<TimestampMicrosecondArray>(
                        array,
                        "TimestampMicrosecondArray",
                    )?)
                }
                TimeUnit::Nanosecond => {
                    BoundColumnKind::TimestampNs(downcast_array::<TimestampNanosecondArray>(
                        array,
                        "TimestampNanosecondArray",
                    )?)
                }
            },
            FieldImporter::IntervalYearMonth => BoundColumnKind::IntervalYearMonth(
                downcast_array::<IntervalYearMonthArray>(array, "IntervalYearMonthArray")?,
            ),
            FieldImporter::IntervalDayTime => {
                BoundColumnKind::IntervalDayTime(downcast_array::<IntervalDayTimeArray>(
                    array,
                    "IntervalDayTimeArray",
                )?)
            }
            FieldImporter::IntervalMonthDayNano => BoundColumnKind::IntervalMonthDayNano(
                downcast_array::<IntervalMonthDayNanoArray>(array, "IntervalMonthDayNanoArray")?,
            ),
            FieldImporter::Duration(unit) => match unit {
                TimeUnit::Second => BoundColumnKind::DurationSec(downcast_array::<
                    DurationSecondArray,
                >(
                    array, "DurationSecondArray"
                )?),
                TimeUnit::Millisecond => {
                    BoundColumnKind::DurationMs(downcast_array::<DurationMillisecondArray>(
                        array,
                        "DurationMillisecondArray",
                    )?)
                }
                TimeUnit::Microsecond => {
                    BoundColumnKind::DurationUs(downcast_array::<DurationMicrosecondArray>(
                        array,
                        "DurationMicrosecondArray",
                    )?)
                }
                TimeUnit::Nanosecond => {
                    BoundColumnKind::DurationNs(downcast_array::<DurationNanosecondArray>(
                        array,
                        "DurationNanosecondArray",
                    )?)
                }
            },
            FieldImporter::PgTemporalStruct(target) => {
                let st = downcast_array::<StructArray>(array, "StructArray (temporal)")?;
                let kind_arr = downcast_array::<Int8Array>(
                    st.column(0).as_ref(),
                    "Int8Array (temporal.kind)",
                )?;
                match target {
                    TemporalStructTarget::Date => BoundColumnKind::PgDateStruct {
                        st,
                        kind: kind_arr,
                        value: downcast_array::<Int32Array>(
                            st.column(1).as_ref(),
                            "Int32Array (date.value)",
                        )?,
                    },
                    TemporalStructTarget::Timestamp | TemporalStructTarget::TimestampTz => {
                        BoundColumnKind::PgTimestampStruct {
                            st,
                            kind: kind_arr,
                            value: downcast_array::<Int64Array>(
                                st.column(1).as_ref(),
                                "Int64Array (timestamp.value)",
                            )?,
                        }
                    }
                }
            }
            FieldImporter::PgIntervalStruct => {
                let st = downcast_array::<StructArray>(array, "StructArray (pg-interval)")?;
                BoundColumnKind::PgIntervalStruct {
                    st,
                    months: downcast_array::<Int32Array>(
                        st.column(0).as_ref(),
                        "Int32Array (months)",
                    )?,
                    days: downcast_array::<Int32Array>(st.column(1).as_ref(), "Int32Array (days)")?,
                    micros: downcast_array::<Int64Array>(
                        st.column(2).as_ref(),
                        "Int64Array (microseconds)",
                    )?,
                }
            }
            FieldImporter::Dictionary { key_type, values } => {
                let (keys, vals_arr): (BoundDictKeys<'a>, &'a dyn Array) = match key_type {
                    DictKeyType::Int8 => {
                        let d = downcast_array::<DictionaryArray<arrow_types::Int8Type>>(
                            array,
                            "DictionaryArray",
                        )?;
                        (BoundDictKeys::Int8(d), d.values().as_ref())
                    }
                    DictKeyType::Int16 => {
                        let d = downcast_array::<DictionaryArray<arrow_types::Int16Type>>(
                            array,
                            "DictionaryArray",
                        )?;
                        (BoundDictKeys::Int16(d), d.values().as_ref())
                    }
                    DictKeyType::Int32 => {
                        let d = downcast_array::<DictionaryArray<arrow_types::Int32Type>>(
                            array,
                            "DictionaryArray",
                        )?;
                        (BoundDictKeys::Int32(d), d.values().as_ref())
                    }
                    DictKeyType::Int64 => {
                        let d = downcast_array::<DictionaryArray<arrow_types::Int64Type>>(
                            array,
                            "DictionaryArray",
                        )?;
                        (BoundDictKeys::Int64(d), d.values().as_ref())
                    }
                    DictKeyType::UInt8 => {
                        let d = downcast_array::<DictionaryArray<arrow_types::UInt8Type>>(
                            array,
                            "DictionaryArray",
                        )?;
                        (BoundDictKeys::UInt8(d), d.values().as_ref())
                    }
                    DictKeyType::UInt16 => {
                        let d = downcast_array::<DictionaryArray<arrow_types::UInt16Type>>(
                            array,
                            "DictionaryArray",
                        )?;
                        (BoundDictKeys::UInt16(d), d.values().as_ref())
                    }
                    DictKeyType::UInt32 => {
                        let d = downcast_array::<DictionaryArray<arrow_types::UInt32Type>>(
                            array,
                            "DictionaryArray",
                        )?;
                        (BoundDictKeys::UInt32(d), d.values().as_ref())
                    }
                    DictKeyType::UInt64 => {
                        let d = downcast_array::<DictionaryArray<arrow_types::UInt64Type>>(
                            array,
                            "DictionaryArray",
                        )?;
                        (BoundDictKeys::UInt64(d), d.values().as_ref())
                    }
                };
                let values_len = vals_arr.len();
                let bound_values = Box::new(Self::bind(values, vals_arr, target_oid, base_oid)?);
                BoundColumnKind::Dictionary {
                    keys,
                    values_len,
                    values: bound_values,
                }
            }
            FieldImporter::PgBitStringStruct { .. }
            | FieldImporter::PgVector { .. }
            | FieldImporter::PgLosslessArray { .. }
            | FieldImporter::OrdinaryArray { .. }
            | FieldImporter::CompositeStruct { .. } => BoundColumnKind::Fallback {
                importer,
                array,
                target_oid,
            },
        };
        Ok(Self { has_nulls, kind })
    }

    #[inline]
    fn is_null_at(&self, row_idx: usize) -> bool {
        match &self.kind {
            BoundColumnKind::Null => true,
            BoundColumnKind::Bool(a) => a.is_null(row_idx),
            BoundColumnKind::Int8(a, _) => a.is_null(row_idx),
            BoundColumnKind::Int16(a, _) => a.is_null(row_idx),
            BoundColumnKind::Int32(a, _) => a.is_null(row_idx),
            BoundColumnKind::Int64(a, _) => a.is_null(row_idx),
            BoundColumnKind::UInt8(a, _) => a.is_null(row_idx),
            BoundColumnKind::UInt16(a, _) => a.is_null(row_idx),
            BoundColumnKind::UInt32(a, _) => a.is_null(row_idx),
            BoundColumnKind::UInt64(a, _) => a.is_null(row_idx),
            BoundColumnKind::Float16(a, _) => a.is_null(row_idx),
            BoundColumnKind::Float32(a, _) => a.is_null(row_idx),
            BoundColumnKind::Float64(a, _) => a.is_null(row_idx),
            BoundColumnKind::Utf8(a, _, _) => a.is_null(row_idx),
            BoundColumnKind::LargeUtf8(a, _, _) => a.is_null(row_idx),
            BoundColumnKind::Utf8View(a, _, _) => a.is_null(row_idx),
            BoundColumnKind::Binary(a) => a.is_null(row_idx),
            BoundColumnKind::LargeBinary(a) => a.is_null(row_idx),
            BoundColumnKind::BinaryView(a) => a.is_null(row_idx),
            BoundColumnKind::FixedSizeBinary(a, _) => a.is_null(row_idx),
            BoundColumnKind::Decimal128(a, _, _) => a.is_null(row_idx),
            BoundColumnKind::Decimal256(a, _, _) => a.is_null(row_idx),
            BoundColumnKind::Date32(a) => a.is_null(row_idx),
            BoundColumnKind::Date64(a) => a.is_null(row_idx),
            BoundColumnKind::Time32Sec(a) => a.is_null(row_idx),
            BoundColumnKind::Time32Ms(a) => a.is_null(row_idx),
            BoundColumnKind::Time64Us(BoundTime64Us::Time64(a)) => a.is_null(row_idx),
            BoundColumnKind::Time64Us(BoundTime64Us::Int64(a)) => a.is_null(row_idx),
            BoundColumnKind::Time64Ns(a) => a.is_null(row_idx),
            BoundColumnKind::TimestampSec(a) => a.is_null(row_idx),
            BoundColumnKind::TimestampMs(a) => a.is_null(row_idx),
            BoundColumnKind::TimestampUs(a) => a.is_null(row_idx),
            BoundColumnKind::TimestampNs(a) => a.is_null(row_idx),
            BoundColumnKind::IntervalYearMonth(a) => a.is_null(row_idx),
            BoundColumnKind::IntervalDayTime(a) => a.is_null(row_idx),
            BoundColumnKind::IntervalMonthDayNano(a) => a.is_null(row_idx),
            BoundColumnKind::DurationSec(a) => a.is_null(row_idx),
            BoundColumnKind::DurationMs(a) => a.is_null(row_idx),
            BoundColumnKind::DurationUs(a) => a.is_null(row_idx),
            BoundColumnKind::DurationNs(a) => a.is_null(row_idx),
            BoundColumnKind::PgDateStruct { st, .. }
            | BoundColumnKind::PgTimestampStruct { st, .. }
            | BoundColumnKind::PgIntervalStruct { st, .. } => st.is_null(row_idx),
            BoundColumnKind::Dictionary { keys, .. } => keys.is_null(row_idx),
            BoundColumnKind::Fallback { array, .. } => array.is_null(row_idx),
        }
    }

    #[inline]
    fn encode_cell_binary(
        &self,
        row_idx: usize,
        max_field_bytes: usize,
        field_ctx: &CodecContext,
        catalog: &TypeCatalog,
        out: &mut BytesMut,
    ) -> Result<usize, PostgresError> {
        if matches!(self.kind, BoundColumnKind::Null)
            || (self.has_nulls && self.is_null_at(row_idx))
        {
            out.put_i32(-1);
            return Ok(0);
        }

        match &self.kind {
            BoundColumnKind::Null => {
                out.put_i32(-1);
                Ok(0)
            }
            BoundColumnKind::Bool(arr) => {
                check_field_len(1, max_field_bytes)?;
                out.put_i32(1);
                out.put_u8(u8::from(arr.value(row_idx)));
                Ok(1)
            }
            BoundColumnKind::Int64(arr, IntTargetKind::Int8) => {
                check_field_len(8, max_field_bytes)?;
                out.put_i32(8);
                out.put_i64(arr.value(row_idx));
                Ok(8)
            }
            BoundColumnKind::Int32(arr, IntTargetKind::Int4) => {
                check_field_len(4, max_field_bytes)?;
                out.put_i32(4);
                out.put_i32(arr.value(row_idx));
                Ok(4)
            }
            BoundColumnKind::Int16(arr, IntTargetKind::Int2) => {
                check_field_len(2, max_field_bytes)?;
                out.put_i32(2);
                out.put_i16(arr.value(row_idx));
                Ok(2)
            }
            BoundColumnKind::Int8(arr, t) => {
                write_int_target_binary(i128::from(arr.value(row_idx)), *t, max_field_bytes, out)
            }
            BoundColumnKind::Int16(arr, t) => {
                write_int_target_binary(i128::from(arr.value(row_idx)), *t, max_field_bytes, out)
            }
            BoundColumnKind::Int32(arr, t) => {
                write_int_target_binary(i128::from(arr.value(row_idx)), *t, max_field_bytes, out)
            }
            BoundColumnKind::Int64(arr, t) => {
                write_int_target_binary(i128::from(arr.value(row_idx)), *t, max_field_bytes, out)
            }
            BoundColumnKind::UInt8(arr, t) => {
                write_int_target_binary(i128::from(arr.value(row_idx)), *t, max_field_bytes, out)
            }
            BoundColumnKind::UInt16(arr, t) => {
                write_int_target_binary(i128::from(arr.value(row_idx)), *t, max_field_bytes, out)
            }
            BoundColumnKind::UInt32(arr, t) => {
                write_int_target_binary(i128::from(arr.value(row_idx)), *t, max_field_bytes, out)
            }
            BoundColumnKind::UInt64(arr, t) => {
                write_int_target_binary(i128::from(arr.value(row_idx)), *t, max_field_bytes, out)
            }
            BoundColumnKind::Float16(arr, target) => {
                let v = arr.value(row_idx).to_f32();
                match target {
                    FloatTargetKind::Float4 => {
                        check_field_len(4, max_field_bytes)?;
                        out.put_i32(4);
                        out.put_f32(v);
                        Ok(4)
                    }
                    FloatTargetKind::Float8 => {
                        check_field_len(8, max_field_bytes)?;
                        out.put_i32(8);
                        out.put_f64(f64::from(v));
                        Ok(8)
                    }
                }
            }
            BoundColumnKind::Float32(arr, target) => {
                let v = arr.value(row_idx);
                match target {
                    FloatTargetKind::Float4 => {
                        check_field_len(4, max_field_bytes)?;
                        out.put_i32(4);
                        out.put_f32(v);
                        Ok(4)
                    }
                    FloatTargetKind::Float8 => {
                        check_field_len(8, max_field_bytes)?;
                        out.put_i32(8);
                        out.put_f64(f64::from(v));
                        Ok(8)
                    }
                }
            }
            BoundColumnKind::Float64(arr, target) => {
                let v = arr.value(row_idx);
                match target {
                    FloatTargetKind::Float8 => {
                        check_field_len(8, max_field_bytes)?;
                        out.put_i32(8);
                        out.put_f64(v);
                        Ok(8)
                    }
                    FloatTargetKind::Float4 => {
                        let narrowed = v as f32;
                        if v.is_finite() && !narrowed.is_finite() {
                            return Err(PostgresError::Data(format!(
                                "Arrow Float64 value {v} overflows PostgreSQL FLOAT4"
                            )));
                        }
                        check_field_len(4, max_field_bytes)?;
                        out.put_i32(4);
                        out.put_f32(narrowed);
                        Ok(4)
                    }
                }
            }
            BoundColumnKind::Utf8(arr, target, is_jsonb) => write_str_target_binary(
                arr.value(row_idx),
                *target,
                *is_jsonb,
                max_field_bytes,
                field_ctx,
                out,
            ),
            BoundColumnKind::LargeUtf8(arr, target, is_jsonb) => write_str_target_binary(
                arr.value(row_idx),
                *target,
                *is_jsonb,
                max_field_bytes,
                field_ctx,
                out,
            ),
            BoundColumnKind::Utf8View(arr, target, is_jsonb) => write_str_target_binary(
                arr.value(row_idx),
                *target,
                *is_jsonb,
                max_field_bytes,
                field_ctx,
                out,
            ),
            BoundColumnKind::Binary(arr) => {
                let bytes = arr.value(row_idx);
                let flen_i32 = check_field_len(bytes.len(), max_field_bytes)?;
                out.put_i32(flen_i32);
                out.extend_from_slice(bytes);
                Ok(bytes.len())
            }
            BoundColumnKind::LargeBinary(arr) => {
                let bytes = arr.value(row_idx);
                let flen_i32 = check_field_len(bytes.len(), max_field_bytes)?;
                out.put_i32(flen_i32);
                out.extend_from_slice(bytes);
                Ok(bytes.len())
            }
            BoundColumnKind::BinaryView(arr) => {
                let bytes = arr.value(row_idx);
                let flen_i32 = check_field_len(bytes.len(), max_field_bytes)?;
                out.put_i32(flen_i32);
                out.extend_from_slice(bytes);
                Ok(bytes.len())
            }
            BoundColumnKind::FixedSizeBinary(arr, expected_size) => {
                let bytes = arr.value(row_idx);
                if bytes.len() != *expected_size {
                    return Err(PostgresError::Data(format!(
                        "FixedSizeBinary slice length {} does not match size {expected_size}",
                        bytes.len()
                    )));
                }
                let flen_i32 = check_field_len(bytes.len(), max_field_bytes)?;
                out.put_i32(flen_i32);
                out.extend_from_slice(bytes);
                Ok(bytes.len())
            }
            BoundColumnKind::Decimal128(arr, precision, scale) => {
                let len_pos = out.len();
                out.put_i32(0);
                crate::codecs::numeric::encode_decimal128_binary(
                    arr.value(row_idx),
                    *precision,
                    *scale,
                    out,
                )?;
                let flen = out.len() - len_pos - 4;
                let flen_i32 = check_field_len(flen, max_field_bytes)?;
                out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
                Ok(flen)
            }
            BoundColumnKind::Decimal256(arr, precision, scale) => {
                let len_pos = out.len();
                out.put_i32(0);
                crate::codecs::numeric::encode_decimal256_binary(
                    arr.value(row_idx),
                    *precision,
                    *scale,
                    out,
                )?;
                let flen = out.len() - len_pos - 4;
                let flen_i32 = check_field_len(flen, max_field_bytes)?;
                out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
                Ok(flen)
            }
            BoundColumnKind::Date32(arr) => {
                let unix_days = i64::from(arr.value(row_idx));
                write_pg_date_days_binary(
                    unix_days - UNIX_TO_PG_EPOCH_DAYS,
                    &format!("Arrow Date32 {unix_days}"),
                    max_field_bytes,
                    out,
                )
            }
            BoundColumnKind::Date64(arr) => {
                let unix_ms = arr.value(row_idx);
                if unix_ms % MILLIS_PER_DAY != 0 {
                    return Err(PostgresError::Data(format!(
                        "Arrow Date64 value {unix_ms}ms is not an exact multiple of 86_400_000ms"
                    )));
                }
                write_pg_date_days_binary(
                    (unix_ms / MILLIS_PER_DAY) - UNIX_TO_PG_EPOCH_DAYS,
                    &format!("Arrow Date64 {unix_ms}ms"),
                    max_field_bytes,
                    out,
                )
            }
            BoundColumnKind::Time32Sec(arr) => {
                let micros = validate_time_micros(i64::from(arr.value(row_idx)) * 1_000_000)?;
                check_field_len(8, max_field_bytes)?;
                out.put_i32(8);
                out.put_i64(micros);
                Ok(8)
            }
            BoundColumnKind::Time32Ms(arr) => {
                let micros = validate_time_micros(i64::from(arr.value(row_idx)) * 1_000)?;
                check_field_len(8, max_field_bytes)?;
                out.put_i32(8);
                out.put_i64(micros);
                Ok(8)
            }
            BoundColumnKind::Time64Us(inner) => {
                let raw = match inner {
                    BoundTime64Us::Time64(a) => a.value(row_idx),
                    BoundTime64Us::Int64(a) => a.value(row_idx),
                };
                let micros = validate_time_micros(raw)?;
                check_field_len(8, max_field_bytes)?;
                out.put_i32(8);
                out.put_i64(micros);
                Ok(8)
            }
            BoundColumnKind::Time64Ns(arr) => {
                let ns = arr.value(row_idx);
                if ns % 1_000 != 0 {
                    return Err(PostgresError::Data(format!(
                        "refusing sub-microsecond truncation for Arrow Time64(Nanosecond) value {ns} (ns % 1000 != 0)"
                    )));
                }
                let micros = validate_time_micros(ns / 1_000)?;
                check_field_len(8, max_field_bytes)?;
                out.put_i32(8);
                out.put_i64(micros);
                Ok(8)
            }
            BoundColumnKind::TimestampSec(arr) => write_timestamp_tick_binary(
                arr.value(row_idx),
                TimeUnit::Second,
                max_field_bytes,
                out,
            ),
            BoundColumnKind::TimestampMs(arr) => write_timestamp_tick_binary(
                arr.value(row_idx),
                TimeUnit::Millisecond,
                max_field_bytes,
                out,
            ),
            BoundColumnKind::TimestampUs(arr) => write_timestamp_tick_binary(
                arr.value(row_idx),
                TimeUnit::Microsecond,
                max_field_bytes,
                out,
            ),
            BoundColumnKind::TimestampNs(arr) => write_timestamp_tick_binary(
                arr.value(row_idx),
                TimeUnit::Nanosecond,
                max_field_bytes,
                out,
            ),
            BoundColumnKind::IntervalYearMonth(arr) => {
                write_interval_binary(arr.value(row_idx), 0, 0, max_field_bytes, out)
            }
            BoundColumnKind::IntervalDayTime(arr) => {
                let v = arr.value(row_idx);
                write_interval_binary(
                    0,
                    v.days,
                    i64::from(v.milliseconds) * 1_000,
                    max_field_bytes,
                    out,
                )
            }
            BoundColumnKind::IntervalMonthDayNano(arr) => {
                let v = arr.value(row_idx);
                if v.nanoseconds % 1_000 != 0 {
                    return Err(PostgresError::Data(format!(
                        "refusing sub-microsecond truncation for Arrow Interval(MonthDayNano) nanoseconds {}",
                        v.nanoseconds
                    )));
                }
                write_interval_binary(
                    v.months,
                    v.days,
                    v.nanoseconds / 1_000,
                    max_field_bytes,
                    out,
                )
            }
            BoundColumnKind::DurationSec(arr) => {
                let raw = arr.value(row_idx);
                let micros = raw.checked_mul(1_000_000).ok_or_else(|| {
                    PostgresError::Data(format!("Arrow Duration(Second) {raw} overflows i64us"))
                })?;
                write_interval_binary(0, 0, micros, max_field_bytes, out)
            }
            BoundColumnKind::DurationMs(arr) => {
                let raw = arr.value(row_idx);
                let micros = raw.checked_mul(1_000).ok_or_else(|| {
                    PostgresError::Data(format!(
                        "Arrow Duration(Millisecond) {raw} overflows i64us"
                    ))
                })?;
                write_interval_binary(0, 0, micros, max_field_bytes, out)
            }
            BoundColumnKind::DurationUs(arr) => {
                write_interval_binary(0, 0, arr.value(row_idx), max_field_bytes, out)
            }
            BoundColumnKind::DurationNs(arr) => {
                let ns = arr.value(row_idx);
                if ns % 1_000 != 0 {
                    return Err(PostgresError::Data(format!(
                        "refusing sub-microsecond truncation for Arrow Duration(Nanosecond) {ns}"
                    )));
                }
                write_interval_binary(0, 0, ns / 1_000, max_field_bytes, out)
            }
            BoundColumnKind::PgDateStruct { kind, value, .. } => {
                if kind.is_null(row_idx) {
                    return Err(PostgresError::Data(
                        "non-null PostgreSQL Arrow temporal struct has NULL `kind`".to_string(),
                    ));
                }
                let k = kind.value(row_idx);
                if k == 2 {
                    return Err(PostgresError::Data(
                        "unresolved PostgreSQL temporal `wire_text` (kind = 2) cannot be imported via binary COPY"
                            .to_string(),
                    ));
                }
                let days = match k {
                    -1 => PG_DATE_NEG_INF,
                    1 => PG_DATE_POS_INF,
                    0 => {
                        if value.is_null(row_idx) {
                            return Err(PostgresError::Data(
                                "PostgreSQL Arrow `pg-date` kind=0 has NULL `value`".to_string(),
                            ));
                        }
                        let d = value.value(row_idx);
                        if !(crate::codecs::temporal::PG_DATE_MIN_FINITE
                            ..=crate::codecs::temporal::PG_DATE_MAX_FINITE)
                            .contains(&d)
                        {
                            return Err(PostgresError::Data(format!(
                                "PostgreSQL Arrow `pg-date` finite value {d} is out of range"
                            )));
                        }
                        d
                    }
                    other => {
                        return Err(PostgresError::Data(format!(
                            "invalid PostgreSQL Arrow temporal `kind` {other}"
                        )));
                    }
                };
                check_field_len(4, max_field_bytes)?;
                out.put_i32(4);
                out.put_i32(days);
                Ok(4)
            }
            BoundColumnKind::PgTimestampStruct { kind, value, .. } => {
                if kind.is_null(row_idx) {
                    return Err(PostgresError::Data(
                        "non-null PostgreSQL Arrow temporal struct has NULL `kind`".to_string(),
                    ));
                }
                let k = kind.value(row_idx);
                if k == 2 {
                    return Err(PostgresError::Data(
                        "unresolved PostgreSQL temporal `wire_text` (kind = 2) cannot be imported via binary COPY"
                            .to_string(),
                    ));
                }
                let us = match k {
                    -1 => PG_TS_NEG_INF,
                    1 => PG_TS_POS_INF,
                    0 => {
                        if value.is_null(row_idx) {
                            return Err(PostgresError::Data(
                                "PostgreSQL Arrow timestamp kind=0 has NULL `value`".to_string(),
                            ));
                        }
                        let v = value.value(row_idx);
                        if !(crate::codecs::temporal::PG_TS_MIN_FINITE
                            ..=crate::codecs::temporal::PG_TS_MAX_FINITE)
                            .contains(&v)
                        {
                            return Err(PostgresError::Data(format!(
                                "PostgreSQL Arrow timestamp finite value {v} is out of range"
                            )));
                        }
                        v
                    }
                    other => {
                        return Err(PostgresError::Data(format!(
                            "invalid PostgreSQL Arrow temporal `kind` {other}"
                        )));
                    }
                };
                check_field_len(8, max_field_bytes)?;
                out.put_i32(8);
                out.put_i64(us);
                Ok(8)
            }
            BoundColumnKind::PgIntervalStruct {
                months,
                days,
                micros,
                ..
            } => {
                if months.is_null(row_idx) || days.is_null(row_idx) || micros.is_null(row_idx) {
                    return Err(PostgresError::Data(
                        "non-null PostgreSQL Arrow `pg-interval` struct contains NULL component"
                            .to_string(),
                    ));
                }
                write_interval_binary(
                    months.value(row_idx),
                    days.value(row_idx),
                    micros.value(row_idx),
                    max_field_bytes,
                    out,
                )
            }
            BoundColumnKind::Dictionary {
                keys,
                values_len,
                values,
            } => {
                let val_idx = keys.value_index(row_idx, *values_len)?;
                values.encode_cell_binary(val_idx, max_field_bytes, field_ctx, catalog, out)
            }
            BoundColumnKind::Fallback {
                importer,
                array,
                target_oid,
            } => {
                let val = extract_field_value(importer, *array, row_idx)?;
                if matches!(val, PgValue::Null) {
                    out.put_i32(-1);
                    return Ok(0);
                }
                let len_pos = out.len();
                out.put_i32(0);
                encode_value_with_catalog(
                    &val,
                    *target_oid,
                    Format::Binary,
                    out,
                    field_ctx,
                    catalog,
                )?;
                let flen = out.len() - len_pos - 4;
                let flen_i32 = check_field_len(flen, max_field_bytes)?;
                out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
                Ok(flen)
            }
        }
    }
}
