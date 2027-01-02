//! Thin `vertebra-postgres` binary `COPY` batch encoder delegating to `vertebra_db::postgres::BoundBatchEncoder`.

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
use bytes::BytesMut;
use vertebra_db::postgres::{
    BoundBatchEncoder as DbBoundBatchEncoder, BoundColumnEncoder as DbBoundColumnEncoder,
    BoundColumnSpec,
};

use crate::codecs::{CodecContext, JSONB_OID, encode_value_with_catalog};
use crate::errors::PostgresError;
use crate::result::{Format, PgValue};
use crate::types::TypeCatalog;

use super::extract::{downcast_array, downcast_err, extract_field_value};
use super::plan::{BinaryTargetKind, DictKeyType, FieldImporter, TemporalStructTarget};

pub(super) struct FallbackColumn<'a> {
    importer: &'a FieldImporter,
    array: &'a dyn Array,
    target_oid: u32,
}

pub(crate) struct BoundBatchEncoder<'a> {
    inner: DbBoundBatchEncoder<'a, FallbackColumn<'a>>,
}

impl<'a> BoundBatchEncoder<'a> {
    pub(super) fn new(
        columns: Vec<BoundColumnEncoder<'a>>,
        num_rows: usize,
    ) -> Result<Self, PostgresError> {
        let inner_cols = columns.into_iter().map(|c| c.inner).collect();
        let inner = DbBoundBatchEncoder::new(inner_cols, num_rows)?;
        Ok(Self { inner })
    }

    #[inline]
    pub(crate) fn num_rows(&self) -> usize {
        self.inner.num_rows()
    }

    #[inline]
    pub(crate) fn num_columns(&self) -> usize {
        self.inner.num_columns()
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
        self.inner.encode_row_into_with_fallback(
            row_idx,
            max_field_bytes,
            max_row_bytes,
            field_ctx,
            catalog,
            out,
            |fb, idx, buf| {
                let val = extract_field_value(fb.importer, fb.array, idx)?;
                if matches!(val, PgValue::Null) {
                    return Ok(false);
                }
                encode_value_with_catalog(
                    &val,
                    fb.target_oid,
                    Format::Binary,
                    buf,
                    field_ctx,
                    catalog,
                )
            },
        )
    }
}

pub(super) struct BoundColumnEncoder<'a> {
    inner: DbBoundColumnEncoder<'a, FallbackColumn<'a>>,
}

impl<'a> BoundColumnEncoder<'a> {
    pub(super) fn bind(
        importer: &'a FieldImporter,
        array: &'a dyn Array,
        target_oid: u32,
        base_oid: u32,
    ) -> Result<Self, PostgresError> {
        let is_jsonb = base_oid == JSONB_OID;
        let spec = match importer {
            FieldImporter::Null => BoundColumnSpec::Null,
            FieldImporter::Bool => {
                BoundColumnSpec::Bool(downcast_array::<BooleanArray>(array, "BooleanArray")?)
            }
            FieldImporter::Int8(t) => {
                BoundColumnSpec::Int8(downcast_array::<Int8Array>(array, "Int8Array")?, *t)
            }
            FieldImporter::Int16(t) => {
                BoundColumnSpec::Int16(downcast_array::<Int16Array>(array, "Int16Array")?, *t)
            }
            FieldImporter::Int32(t) => {
                BoundColumnSpec::Int32(downcast_array::<Int32Array>(array, "Int32Array")?, *t)
            }
            FieldImporter::Int64(t) => {
                BoundColumnSpec::Int64(downcast_array::<Int64Array>(array, "Int64Array")?, *t)
            }
            FieldImporter::UInt8(t) => {
                BoundColumnSpec::UInt8(downcast_array::<UInt8Array>(array, "UInt8Array")?, *t)
            }
            FieldImporter::UInt16(t) => {
                BoundColumnSpec::UInt16(downcast_array::<UInt16Array>(array, "UInt16Array")?, *t)
            }
            FieldImporter::UInt32(t) => {
                BoundColumnSpec::UInt32(downcast_array::<UInt32Array>(array, "UInt32Array")?, *t)
            }
            FieldImporter::UInt64(t) => {
                BoundColumnSpec::UInt64(downcast_array::<UInt64Array>(array, "UInt64Array")?, *t)
            }
            FieldImporter::Float16(t) => {
                BoundColumnSpec::Float16(downcast_array::<Float16Array>(array, "Float16Array")?, *t)
            }
            FieldImporter::Float32(t) => {
                BoundColumnSpec::Float32(downcast_array::<Float32Array>(array, "Float32Array")?, *t)
            }
            FieldImporter::Float64(t) => {
                BoundColumnSpec::Float64(downcast_array::<Float64Array>(array, "Float64Array")?, *t)
            }
            FieldImporter::Utf8(t) => BoundColumnSpec::Utf8(
                downcast_array::<StringArray>(array, "StringArray")?,
                *t,
                is_jsonb,
            ),
            FieldImporter::LargeUtf8(t) => BoundColumnSpec::LargeUtf8(
                downcast_array::<LargeStringArray>(array, "LargeStringArray")?,
                *t,
                is_jsonb,
            ),
            FieldImporter::Utf8View(t) => BoundColumnSpec::Utf8View(
                downcast_array::<StringViewArray>(array, "StringViewArray")?,
                *t,
                is_jsonb,
            ),
            FieldImporter::Binary(BinaryTargetKind::Bytea) => {
                BoundColumnSpec::Binary(downcast_array::<BinaryArray>(array, "BinaryArray")?)
            }
            FieldImporter::Binary(BinaryTargetKind::Uuid) => {
                unreachable!("UUID uses FixedSizeBinary")
            }
            FieldImporter::LargeBinary => {
                BoundColumnSpec::LargeBinary(downcast_array::<LargeBinaryArray>(
                    array,
                    "LargeBinaryArray",
                )?)
            }
            FieldImporter::BinaryView => BoundColumnSpec::BinaryView(downcast_array::<
                BinaryViewArray,
            >(
                array, "BinaryViewArray"
            )?),
            FieldImporter::FixedSizeBinary { size, target } => BoundColumnSpec::FixedSizeBinary(
                downcast_array::<FixedSizeBinaryArray>(array, "FixedSizeBinaryArray")?,
                *size as usize,
                *target,
            ),
            FieldImporter::Decimal128 { precision, scale } => BoundColumnSpec::Decimal128(
                downcast_array::<Decimal128Array>(array, "Decimal128Array")?,
                *precision,
                *scale,
            ),
            FieldImporter::Decimal256 { precision, scale } => BoundColumnSpec::Decimal256(
                downcast_array::<Decimal256Array>(array, "Decimal256Array")?,
                *precision,
                *scale,
            ),
            FieldImporter::Date32 => {
                BoundColumnSpec::Date32(downcast_array::<Date32Array>(array, "Date32Array")?)
            }
            FieldImporter::Date64 => {
                BoundColumnSpec::Date64(downcast_array::<Date64Array>(array, "Date64Array")?)
            }
            FieldImporter::Time32Sec => BoundColumnSpec::Time32Sec(downcast_array::<
                Time32SecondArray,
            >(
                array, "Time32SecondArray"
            )?),
            FieldImporter::Time32Ms => {
                BoundColumnSpec::Time32Ms(downcast_array::<Time32MillisecondArray>(
                    array,
                    "Time32MillisecondArray",
                )?)
            }
            FieldImporter::Time64Us => {
                if let Some(arr) = array.as_any().downcast_ref::<Time64MicrosecondArray>() {
                    BoundColumnSpec::Time64Us(arr)
                } else if let Some(arr) = array.as_any().downcast_ref::<Int64Array>() {
                    BoundColumnSpec::Time64UsInt64(arr)
                } else {
                    return Err(downcast_err(
                        "Time64MicrosecondArray or Int64Array",
                        array.data_type(),
                    ));
                }
            }
            FieldImporter::Time64Ns => BoundColumnSpec::Time64Ns(downcast_array::<
                Time64NanosecondArray,
            >(
                array, "Time64NanosecondArray"
            )?),
            FieldImporter::Timestamp { unit, is_tz } => match unit {
                TimeUnit::Second => BoundColumnSpec::TimestampSec(
                    downcast_array::<TimestampSecondArray>(array, "TimestampSecondArray")?,
                    *is_tz,
                ),
                TimeUnit::Millisecond => BoundColumnSpec::TimestampMs(
                    downcast_array::<TimestampMillisecondArray>(
                        array,
                        "TimestampMillisecondArray",
                    )?,
                    *is_tz,
                ),
                TimeUnit::Microsecond => BoundColumnSpec::TimestampUs(
                    downcast_array::<TimestampMicrosecondArray>(
                        array,
                        "TimestampMicrosecondArray",
                    )?,
                    *is_tz,
                ),
                TimeUnit::Nanosecond => BoundColumnSpec::TimestampNs(
                    downcast_array::<TimestampNanosecondArray>(array, "TimestampNanosecondArray")?,
                    *is_tz,
                ),
            },
            FieldImporter::IntervalYearMonth => BoundColumnSpec::IntervalYearMonth(
                downcast_array::<IntervalYearMonthArray>(array, "IntervalYearMonthArray")?,
            ),
            FieldImporter::IntervalDayTime => {
                BoundColumnSpec::IntervalDayTime(downcast_array::<IntervalDayTimeArray>(
                    array,
                    "IntervalDayTimeArray",
                )?)
            }
            FieldImporter::IntervalMonthDayNano => BoundColumnSpec::IntervalMonthDayNano(
                downcast_array::<IntervalMonthDayNanoArray>(array, "IntervalMonthDayNanoArray")?,
            ),
            FieldImporter::Duration(unit) => match unit {
                TimeUnit::Second => BoundColumnSpec::DurationSec(downcast_array::<
                    DurationSecondArray,
                >(
                    array, "DurationSecondArray"
                )?),
                TimeUnit::Millisecond => {
                    BoundColumnSpec::DurationMs(downcast_array::<DurationMillisecondArray>(
                        array,
                        "DurationMillisecondArray",
                    )?)
                }
                TimeUnit::Microsecond => {
                    BoundColumnSpec::DurationUs(downcast_array::<DurationMicrosecondArray>(
                        array,
                        "DurationMicrosecondArray",
                    )?)
                }
                TimeUnit::Nanosecond => {
                    BoundColumnSpec::DurationNs(downcast_array::<DurationNanosecondArray>(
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
                    TemporalStructTarget::Date => BoundColumnSpec::PgDateStruct {
                        st,
                        kind: kind_arr,
                        value: downcast_array::<Int32Array>(
                            st.column(1).as_ref(),
                            "Int32Array (date.value)",
                        )?,
                    },
                    TemporalStructTarget::Timestamp | TemporalStructTarget::TimestampTz => {
                        BoundColumnSpec::PgTimestampStruct {
                            st,
                            kind: kind_arr,
                            value: downcast_array::<Int64Array>(
                                st.column(1).as_ref(),
                                "Int64Array (timestamp.value)",
                            )?,
                            is_tz: matches!(target, TemporalStructTarget::TimestampTz),
                        }
                    }
                }
            }
            FieldImporter::PgIntervalStruct => {
                let st = downcast_array::<StructArray>(array, "StructArray (pg-interval)")?;
                BoundColumnSpec::PgIntervalStruct {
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
                let vals_arr: &'a dyn Array =
                    match key_type {
                        DictKeyType::Int8 => downcast_array::<
                            DictionaryArray<arrow_types::Int8Type>,
                        >(array, "DictionaryArray")?
                        .values()
                        .as_ref(),
                        DictKeyType::Int16 => downcast_array::<
                            DictionaryArray<arrow_types::Int16Type>,
                        >(array, "DictionaryArray")?
                        .values()
                        .as_ref(),
                        DictKeyType::Int32 => downcast_array::<
                            DictionaryArray<arrow_types::Int32Type>,
                        >(array, "DictionaryArray")?
                        .values()
                        .as_ref(),
                        DictKeyType::Int64 => downcast_array::<
                            DictionaryArray<arrow_types::Int64Type>,
                        >(array, "DictionaryArray")?
                        .values()
                        .as_ref(),
                        DictKeyType::UInt8 => downcast_array::<
                            DictionaryArray<arrow_types::UInt8Type>,
                        >(array, "DictionaryArray")?
                        .values()
                        .as_ref(),
                        DictKeyType::UInt16 => downcast_array::<
                            DictionaryArray<arrow_types::UInt16Type>,
                        >(array, "DictionaryArray")?
                        .values()
                        .as_ref(),
                        DictKeyType::UInt32 => downcast_array::<
                            DictionaryArray<arrow_types::UInt32Type>,
                        >(array, "DictionaryArray")?
                        .values()
                        .as_ref(),
                        DictKeyType::UInt64 => downcast_array::<
                            DictionaryArray<arrow_types::UInt64Type>,
                        >(array, "DictionaryArray")?
                        .values()
                        .as_ref(),
                    };
                let bound_values = Self::bind(values, vals_arr, target_oid, base_oid)?;
                BoundColumnSpec::Dictionary {
                    array,
                    key_type: *key_type,
                    values: Box::new(bound_values.inner),
                }
            }
            FieldImporter::PgBitStringStruct { .. }
            | FieldImporter::PgVector { .. }
            | FieldImporter::PgLosslessArray { .. }
            | FieldImporter::OrdinaryArray { .. }
            | FieldImporter::CompositeStruct { .. } => BoundColumnSpec::Fallback {
                array,
                payload: FallbackColumn {
                    importer,
                    array,
                    target_oid,
                },
            },
        };
        Ok(Self {
            inner: DbBoundColumnEncoder::from_spec(spec)?,
        })
    }
}
