use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
    Decimal128Array, Decimal256Array, DictionaryArray, DurationMicrosecondArray,
    DurationMillisecondArray, DurationNanosecondArray, DurationSecondArray, FixedSizeBinaryArray,
    FixedSizeListArray, Float16Array, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, IntervalDayTimeArray, IntervalMonthDayNanoArray,
    IntervalYearMonthArray, LargeBinaryArray, LargeListArray, LargeStringArray, ListArray,
    StringArray, StringViewArray, StructArray, Time32MillisecondArray, Time32SecondArray,
    Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt8Array,
    UInt16Array, UInt32Array, UInt64Array, types as arrow_types,
};
use arrow_schema::{DataType, TimeUnit};

use crate::codecs::array::MAX_ARRAY_DIMS;
use crate::codecs::temporal::{validate_interval_parts, validate_time_micros};
use crate::errors::PostgresError;
use crate::result::{
    PG_DATE_NEG_INF, PG_DATE_POS_INF, PG_TS_NEG_INF, PG_TS_POS_INF, PgValue, VectorKind,
};

use super::super::schema::MAX_PGVECTOR_ARROW_DIM;
use super::plan::{
    BinaryTargetKind, DictKeyType, FieldImporter, FloatTargetKind, IntTargetKind, ListOffsetsKind,
    MILLIS_PER_DAY, StringTargetKind, TemporalStructTarget, UNIX_TO_PG_EPOCH_DAYS,
    UNIX_TO_PG_EPOCH_MICROS,
};

fn convert_i128_to_int_target(val: i128, target: IntTargetKind) -> Result<PgValue, PostgresError> {
    match target {
        IntTargetKind::Int2 => i16::try_from(val)
            .map(PgValue::Int2)
            .map_err(|_| PostgresError::Data(format!("Arrow integer {val} overflows INT2"))),
        IntTargetKind::Int4 => i32::try_from(val)
            .map(PgValue::Int4)
            .map_err(|_| PostgresError::Data(format!("Arrow integer {val} overflows INT4"))),
        IntTargetKind::Int8 => i64::try_from(val)
            .map(PgValue::Int8)
            .map_err(|_| PostgresError::Data(format!("Arrow integer {val} overflows INT8"))),
        IntTargetKind::OidU32 => u32::try_from(val)
            .map(|u| PgValue::Int8(i64::from(u)))
            .map_err(|_| {
                PostgresError::Data(format!(
                    "Arrow integer {val} overflows unsigned 32-bit PostgreSQL OID/XID/CID"
                ))
            }),
        IntTargetKind::Numeric => {
            crate::codecs::numeric::decode_numeric_text(&val.to_string()).map(PgValue::Numeric)
        }
    }
}

fn convert_string_to_target(s: &str, target: StringTargetKind) -> Result<PgValue, PostgresError> {
    if s.as_bytes().contains(&0) {
        return Err(PostgresError::Data(
            "PostgreSQL text/json value in Arrow batch cannot contain embedded NUL byte"
                .to_string(),
        ));
    }
    match target {
        StringTargetKind::Text => Ok(PgValue::Text(s.to_owned())),
        StringTargetKind::Json => Ok(PgValue::Json(s.as_bytes().to_vec())),
        StringTargetKind::NumericDecimal => {
            crate::codecs::numeric::decode_numeric_text(s).map(PgValue::Numeric)
        }
    }
}

fn convert_timestamp_tick_to_pg(
    raw: i64,
    unit: TimeUnit,
    is_tz: bool,
) -> Result<PgValue, PostgresError> {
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
    if is_tz {
        Ok(PgValue::TimestampTz(pg_us))
    } else {
        Ok(PgValue::Timestamp(pg_us))
    }
}

pub(super) fn downcast_err(expected: &str, actual: &DataType) -> PostgresError {
    PostgresError::Data(format!(
        "Arrow array downcast mismatch: expected {expected}, got {actual:?}"
    ))
}

pub(super) fn downcast_array<'a, T: 'static>(
    array: &'a dyn Array,
    expected: &str,
) -> Result<&'a T, PostgresError> {
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| downcast_err(expected, array.data_type()))
}

fn extract_list_offsets<O: TryInto<usize> + Copy>(
    offs: &[O],
    row_idx: usize,
    invalid_msg: &str,
    non_mono_msg: &str,
) -> Result<(usize, usize), PostgresError> {
    let start: usize = offs[row_idx]
        .try_into()
        .map_err(|_| PostgresError::Data(invalid_msg.to_string()))?;
    let end: usize = offs[row_idx + 1]
        .try_into()
        .map_err(|_| PostgresError::Data(invalid_msg.to_string()))?;
    if end < start {
        return Err(PostgresError::Data(non_mono_msg.to_string()));
    }
    Ok((start, end))
}

fn list_row_slice_bounds(
    array: &dyn Array,
    offsets: ListOffsetsKind,
    row_idx: usize,
) -> Result<(ArrayRef, usize, usize), PostgresError> {
    match offsets {
        ListOffsetsKind::I32 => {
            let list = downcast_array::<ListArray>(array, "ListArray")?;
            let (start, end) = extract_list_offsets(
                list.value_offsets(),
                row_idx,
                "negative Arrow ListArray offset",
                "non-monotonic Arrow ListArray offsets",
            )?;
            Ok((Arc::clone(list.values()), start, end))
        }
        ListOffsetsKind::I64 => {
            let list = downcast_array::<LargeListArray>(array, "LargeListArray")?;
            let (start, end) = extract_list_offsets(
                list.value_offsets(),
                row_idx,
                "invalid Arrow LargeListArray offset",
                "non-monotonic Arrow LargeListArray offsets",
            )?;
            Ok((Arc::clone(list.values()), start, end))
        }
        ListOffsetsKind::Fixed(dim) => {
            let list = downcast_array::<FixedSizeListArray>(array, "FixedSizeListArray")?;
            let step = usize::try_from(dim).map_err(|_| {
                PostgresError::Data("negative FixedSizeListArray dimension".to_string())
            })?;
            let start = row_idx.checked_mul(step).ok_or_else(|| {
                PostgresError::Data("FixedSizeListArray offset overflow".to_string())
            })?;
            let end = start.checked_add(step).ok_or_else(|| {
                PostgresError::Data("FixedSizeListArray offset overflow".to_string())
            })?;
            Ok((Arc::clone(list.values()), start, end))
        }
    }
}

fn float32_to_pg_target(f: f32, target: FloatTargetKind) -> PgValue {
    match target {
        FloatTargetKind::Float4 => PgValue::Float4(f),
        FloatTargetKind::Float8 => PgValue::Float8(f64::from(f)),
    }
}

fn checked_pg_date_days(pg_days_i64: i64, label: &str) -> Result<PgValue, PostgresError> {
    let pg_days = i32::try_from(pg_days_i64)
        .map_err(|_| PostgresError::Data(format!("{label} overflows PostgreSQL i32 days")))?;
    if !(crate::codecs::temporal::PG_DATE_MIN_FINITE..=crate::codecs::temporal::PG_DATE_MAX_FINITE)
        .contains(&pg_days)
    {
        return Err(PostgresError::Data(format!(
            "{label} -> {pg_days} is outside PostgreSQL finite date bounds"
        )));
    }
    Ok(PgValue::Date(pg_days))
}

fn validated_interval(months: i32, days: i32, micros: i64) -> Result<PgValue, PostgresError> {
    let (m, d, u) = validate_interval_parts(months, days, micros)?;
    Ok(PgValue::Interval {
        months: m,
        days: d,
        microseconds: u,
    })
}

fn decimal_str_to_pg_value(
    rendered: &str,
    precision: u8,
    scale: i8,
    label: &str,
) -> Result<PgValue, PostgresError> {
    let (negative, digit_str) = match rendered.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, rendered),
    };
    if digit_str != "0" && digit_str.len() > usize::from(precision) {
        return Err(PostgresError::Data(format!(
            "Arrow {label} value {rendered} exceeds declared precision {precision}"
        )));
    }
    let digits: Vec<u8> = digit_str
        .bytes()
        .map(|b| {
            if b.is_ascii_digit() {
                Ok(b - b'0')
            } else {
                Err(PostgresError::Data(format!(
                    "unexpected character in {label} rendering {rendered:?}"
                )))
            }
        })
        .collect::<Result<Vec<u8>, PostgresError>>()?;
    let num = crate::codecs::numeric::numeric_from_decimal_parts(
        negative,
        &digits,
        -i32::from(scale),
        false,
    )?;
    Ok(PgValue::Numeric(num))
}

macro_rules! match_arrow_importers {
    (
        $importer:expr, $array:expr, $row_idx:expr;
        ints: [ $( $int_var:ident => $int_arr:ty ),* $(,)? ];
        strings: [ $( $str_var:ident => $str_arr:ty ),* $(,)? ];
        bytes: [ $( $bin_pat:pat => $bin_arr:ty ),* $(,)? ];
        rest: { $( $rest_pat:pat $(if $guard:expr)? => $rest_body:expr ),* $(,)? }
    ) => {
        match $importer {
            $(
                FieldImporter::$int_var(target) => {
                    let arr = downcast_array::<$int_arr>($array, stringify!($int_arr))?;
                    convert_i128_to_int_target(i128::from(arr.value($row_idx)), *target)
                }
            )*
            $(
                FieldImporter::$str_var(target) => {
                    let arr = downcast_array::<$str_arr>($array, stringify!($str_arr))?;
                    convert_string_to_target(arr.value($row_idx), *target)
                }
            )*
            $(
                $bin_pat => {
                    let arr = downcast_array::<$bin_arr>($array, stringify!($bin_arr))?;
                    Ok(PgValue::Bytes(arr.value($row_idx).to_vec()))
                }
            )*
            $(
                $rest_pat $(if $guard)? => $rest_body,
            )*
        }
    };
}

macro_rules! extract_vector_slice {
    ($values_arr:expr, $arr_ty:ty, $start:expr, $end:expr, $kind:expr, $out:expr, |$raw:ident| $to_f32:expr) => {{
        let typed = downcast_array::<$arr_ty>($values_arr.as_ref(), stringify!($arr_ty))?;
        for idx in $start..$end {
            if typed.is_null(idx) {
                return Err(PostgresError::Data(
                    "pgvector elements cannot be NULL".to_string(),
                ));
            }
            let $raw = typed.value(idx);
            let f: f32 = $to_f32;
            $out.push(validate_vector_elem(f, $kind)?);
        }
    }};
}

macro_rules! dispatch_dict_key {
    ($key_type:expr, $array:expr, $row_idx:expr; [ $( $var:ident => $key_ty:ty ),* $(,)? ]) => {
        match $key_type {
            $( DictKeyType::$var => extract_dict_entry::<$key_ty>($array, $row_idx)?, )*
        }
    };
}

pub(super) fn extract_field_value(
    importer: &FieldImporter,
    array: &dyn Array,
    row_idx: usize,
) -> Result<PgValue, PostgresError> {
    if array.is_null(row_idx) {
        return Ok(PgValue::Null);
    }

    match_arrow_importers!(
        importer, array, row_idx;
        ints: [
            Int8 => Int8Array,
            Int16 => Int16Array,
            Int32 => Int32Array,
            Int64 => Int64Array,
            UInt8 => UInt8Array,
            UInt16 => UInt16Array,
            UInt32 => UInt32Array,
            UInt64 => UInt64Array,
        ];
        strings: [
            Utf8 => StringArray,
            LargeUtf8 => LargeStringArray,
            Utf8View => StringViewArray,
        ];
        bytes: [
            FieldImporter::Binary(BinaryTargetKind::Bytea) => BinaryArray,
            FieldImporter::LargeBinary => LargeBinaryArray,
            FieldImporter::BinaryView => BinaryViewArray,
        ];
        rest: {
            FieldImporter::Null => Ok(PgValue::Null),
            FieldImporter::Bool => {
                let arr = downcast_array::<BooleanArray>(array, "BooleanArray")?;
                Ok(PgValue::Bool(arr.value(row_idx)))
            },
            FieldImporter::Float16(target) => {
                let arr = downcast_array::<Float16Array>(array, "Float16Array")?;
                Ok(float32_to_pg_target(arr.value(row_idx).to_f32(), *target))
            },
            FieldImporter::Float32(target) => {
                let arr = downcast_array::<Float32Array>(array, "Float32Array")?;
                Ok(float32_to_pg_target(arr.value(row_idx), *target))
            },
            FieldImporter::Float64(target) => {
                let v = downcast_array::<Float64Array>(array, "Float64Array")?.value(row_idx);
                match target {
                    FloatTargetKind::Float8 => Ok(PgValue::Float8(v)),
                    FloatTargetKind::Float4 => {
                        let narrowed = v as f32;
                        if v.is_finite() && !narrowed.is_finite() {
                            return Err(PostgresError::Data(format!(
                                "Arrow Float64 value {v} overflows PostgreSQL FLOAT4"
                            )));
                        }
                        Ok(PgValue::Float4(narrowed))
                    }
                }
            },
            FieldImporter::Binary(BinaryTargetKind::Uuid) => unreachable!("UUID uses FixedSizeBinary"),
            FieldImporter::FixedSizeBinary { size, target } => {
                let arr = downcast_array::<FixedSizeBinaryArray>(array, "FixedSizeBinaryArray")?;
                let slice = arr.value(row_idx);
                if slice.len() != (*size as usize) {
                    return Err(PostgresError::Data(format!(
                        "FixedSizeBinary slice length {} does not match size {size}",
                        slice.len()
                    )));
                }
                match target {
                    BinaryTargetKind::Uuid => {
                        let bytes: [u8; 16] = slice.try_into().map_err(|_| {
                            PostgresError::Data("UUID FixedSizeBinary must be 16 bytes".to_string())
                        })?;
                        Ok(PgValue::Uuid(bytes))
                    }
                    BinaryTargetKind::Bytea => Ok(PgValue::Bytes(slice.to_vec())),
                }
            },
            FieldImporter::Decimal128 { precision, scale } => {
                let raw = downcast_array::<Decimal128Array>(array, "Decimal128Array")?.value(row_idx);
                decimal_str_to_pg_value(&raw.to_string(), *precision, *scale, "Decimal128")
            },
            FieldImporter::Decimal256 { precision, scale } => {
                let raw = downcast_array::<Decimal256Array>(array, "Decimal256Array")?.value(row_idx);
                decimal_str_to_pg_value(&raw.to_string(), *precision, *scale, "Decimal256")
            },
            FieldImporter::Date32 => {
                let unix_days =
                    i64::from(downcast_array::<Date32Array>(array, "Date32Array")?.value(row_idx));
                checked_pg_date_days(
                    unix_days - UNIX_TO_PG_EPOCH_DAYS,
                    &format!("Arrow Date32 {unix_days}"),
                )
            },
            FieldImporter::Date64 => {
                let unix_ms = downcast_array::<Date64Array>(array, "Date64Array")?.value(row_idx);
                if unix_ms % MILLIS_PER_DAY != 0 {
                    return Err(PostgresError::Data(format!(
                        "Arrow Date64 value {unix_ms}ms is not an exact multiple of 86_400_000ms"
                    )));
                }
                checked_pg_date_days(
                    (unix_ms / MILLIS_PER_DAY) - UNIX_TO_PG_EPOCH_DAYS,
                    &format!("Arrow Date64 {unix_ms}ms"),
                )
            },
            FieldImporter::Time32Sec => {
                let raw = downcast_array::<Time32SecondArray>(array, "Time32SecondArray")?
                    .value(row_idx);
                validate_time_micros(i64::from(raw) * 1_000_000).map(PgValue::Time)
            },
            FieldImporter::Time32Ms => {
                let raw = downcast_array::<Time32MillisecondArray>(array, "Time32MillisecondArray")?
                    .value(row_idx);
                validate_time_micros(i64::from(raw) * 1_000).map(PgValue::Time)
            },
            FieldImporter::Time64Us => {
                let micros = if let Some(arr) = array.as_any().downcast_ref::<Time64MicrosecondArray>() {
                    arr.value(row_idx)
                } else if let Some(arr) = array.as_any().downcast_ref::<Int64Array>() {
                    arr.value(row_idx)
                } else {
                    return Err(downcast_err(
                        "Time64MicrosecondArray or Int64Array",
                        array.data_type(),
                    ));
                };
                validate_time_micros(micros).map(PgValue::Time)
            },
            FieldImporter::Time64Ns => {
                let ns = downcast_array::<Time64NanosecondArray>(array, "Time64NanosecondArray")?
                    .value(row_idx);
                if ns % 1_000 != 0 {
                    return Err(PostgresError::Data(format!(
                        "refusing sub-microsecond truncation for Arrow Time64(Nanosecond) value {ns} (ns % 1000 != 0)"
                    )));
                }
                validate_time_micros(ns / 1_000).map(PgValue::Time)
            },
            FieldImporter::Timestamp { unit, is_tz } => {
                let raw = match unit {
                    TimeUnit::Second => {
                        downcast_array::<TimestampSecondArray>(array, "TimestampSecondArray")?
                            .value(row_idx)
                    }
                    TimeUnit::Millisecond => downcast_array::<TimestampMillisecondArray>(
                        array,
                        "TimestampMillisecondArray",
                    )?
                    .value(row_idx),
                    TimeUnit::Microsecond => downcast_array::<TimestampMicrosecondArray>(
                        array,
                        "TimestampMicrosecondArray",
                    )?
                    .value(row_idx),
                    TimeUnit::Nanosecond => downcast_array::<TimestampNanosecondArray>(
                        array,
                        "TimestampNanosecondArray",
                    )?
                    .value(row_idx),
                };
                convert_timestamp_tick_to_pg(raw, *unit, *is_tz)
            },
            FieldImporter::IntervalYearMonth => {
                let months =
                    downcast_array::<IntervalYearMonthArray>(array, "IntervalYearMonthArray")?
                        .value(row_idx);
                validated_interval(months, 0, 0)
            },
            FieldImporter::IntervalDayTime => {
                let dt_val =
                    downcast_array::<IntervalDayTimeArray>(array, "IntervalDayTimeArray")?
                        .value(row_idx);
                validated_interval(0, dt_val.days, i64::from(dt_val.milliseconds) * 1_000)
            },
            FieldImporter::IntervalMonthDayNano => {
                let v = downcast_array::<IntervalMonthDayNanoArray>(
                    array,
                    "IntervalMonthDayNanoArray",
                )?
                .value(row_idx);
                if v.nanoseconds % 1_000 != 0 {
                    return Err(PostgresError::Data(format!(
                        "refusing sub-microsecond truncation for Arrow Interval(MonthDayNano) nanoseconds {}",
                        v.nanoseconds
                    )));
                }
                validated_interval(v.months, v.days, v.nanoseconds / 1_000)
            },
            FieldImporter::Duration(unit) => {
                let micros: i64 = match unit {
                    TimeUnit::Second => {
                        let raw =
                            downcast_array::<DurationSecondArray>(array, "DurationSecondArray")?
                                .value(row_idx);
                        raw.checked_mul(1_000_000).ok_or_else(|| {
                            PostgresError::Data(format!(
                                "Arrow Duration(Second) {raw} overflows i64us"
                            ))
                        })?
                    }
                    TimeUnit::Millisecond => {
                        let raw = downcast_array::<DurationMillisecondArray>(
                            array,
                            "DurationMillisecondArray",
                        )?
                        .value(row_idx);
                        raw.checked_mul(1_000).ok_or_else(|| {
                            PostgresError::Data(format!(
                                "Arrow Duration(Millisecond) {raw} overflows i64us"
                            ))
                        })?
                    }
                    TimeUnit::Microsecond => downcast_array::<DurationMicrosecondArray>(
                        array,
                        "DurationMicrosecondArray",
                    )?
                    .value(row_idx),
                    TimeUnit::Nanosecond => {
                        let ns = downcast_array::<DurationNanosecondArray>(
                            array,
                            "DurationNanosecondArray",
                        )?
                        .value(row_idx);
                        if ns % 1_000 != 0 {
                            return Err(PostgresError::Data(format!(
                                "refusing sub-microsecond truncation for Arrow Duration(Nanosecond) {ns}"
                            )));
                        }
                        ns / 1_000
                    }
                };
                validated_interval(0, 0, micros)
            },
            FieldImporter::PgTemporalStruct(target) => {
                let st = downcast_array::<StructArray>(array, "StructArray (temporal)")?;
                let kind_arr = downcast_array::<Int8Array>(
                    st.column(0).as_ref(),
                    "Int8Array (temporal.kind)",
                )?;
                if kind_arr.is_null(row_idx) {
                    return Err(PostgresError::Data(
                        "non-null PostgreSQL Arrow temporal struct has NULL `kind`".to_string(),
                    ));
                }
                let kind = kind_arr.value(row_idx);
                if kind == 2 {
                    return Err(PostgresError::Data(
                        "unresolved PostgreSQL temporal `wire_text` (kind = 2) cannot be imported via binary COPY"
                            .to_string(),
                    ));
                }
                match target {
                    TemporalStructTarget::Date => match kind {
                        -1 => Ok(PgValue::Date(PG_DATE_NEG_INF)),
                        1 => Ok(PgValue::Date(PG_DATE_POS_INF)),
                        0 => {
                            let val_arr = downcast_array::<Int32Array>(
                                st.column(1).as_ref(),
                                "Int32Array (date.value)",
                            )?;
                            if val_arr.is_null(row_idx) {
                                return Err(PostgresError::Data(
                                    "PostgreSQL Arrow `pg-date` kind=0 has NULL `value`"
                                        .to_string(),
                                ));
                            }
                            let days = val_arr.value(row_idx);
                            if !(crate::codecs::temporal::PG_DATE_MIN_FINITE
                                ..=crate::codecs::temporal::PG_DATE_MAX_FINITE)
                                .contains(&days)
                            {
                                return Err(PostgresError::Data(format!(
                                    "PostgreSQL Arrow `pg-date` finite value {days} is out of range"
                                )));
                            }
                            Ok(PgValue::Date(days))
                        }
                        other => Err(PostgresError::Data(format!(
                            "invalid PostgreSQL Arrow temporal `kind` {other}"
                        ))),
                    },
                    TemporalStructTarget::Timestamp | TemporalStructTarget::TimestampTz => {
                        let wrap_ts = |us: i64| match target {
                            TemporalStructTarget::Timestamp => PgValue::Timestamp(us),
                            TemporalStructTarget::TimestampTz => PgValue::TimestampTz(us),
                            TemporalStructTarget::Date => unreachable!(),
                        };
                        match kind {
                            -1 => Ok(wrap_ts(PG_TS_NEG_INF)),
                            1 => Ok(wrap_ts(PG_TS_POS_INF)),
                            0 => {
                                let val_arr = downcast_array::<Int64Array>(
                                    st.column(1).as_ref(),
                                    "Int64Array (timestamp.value)",
                                )?;
                                if val_arr.is_null(row_idx) {
                                    return Err(PostgresError::Data(
                                        "PostgreSQL Arrow timestamp kind=0 has NULL `value`"
                                            .to_string(),
                                    ));
                                }
                                let us = val_arr.value(row_idx);
                                if !(crate::codecs::temporal::PG_TS_MIN_FINITE
                                    ..=crate::codecs::temporal::PG_TS_MAX_FINITE)
                                    .contains(&us)
                                {
                                    return Err(PostgresError::Data(format!(
                                        "PostgreSQL Arrow timestamp finite value {us} is out of range"
                                    )));
                                }
                                Ok(wrap_ts(us))
                            }
                            other => Err(PostgresError::Data(format!(
                                "invalid PostgreSQL Arrow temporal `kind` {other}"
                            ))),
                        }
                    }
                }
            },
            FieldImporter::PgIntervalStruct => {
                let st = downcast_array::<StructArray>(array, "StructArray (pg-interval)")?;
                let m_arr =
                    downcast_array::<Int32Array>(st.column(0).as_ref(), "Int32Array (months)")?;
                let d_arr =
                    downcast_array::<Int32Array>(st.column(1).as_ref(), "Int32Array (days)")?;
                let u_arr = downcast_array::<Int64Array>(
                    st.column(2).as_ref(),
                    "Int64Array (microseconds)",
                )?;
                if m_arr.is_null(row_idx) || d_arr.is_null(row_idx) || u_arr.is_null(row_idx) {
                    return Err(PostgresError::Data(
                        "non-null PostgreSQL Arrow `pg-interval` struct contains NULL component"
                            .to_string(),
                    ));
                }
                validated_interval(
                    m_arr.value(row_idx),
                    d_arr.value(row_idx),
                    u_arr.value(row_idx),
                )
            },
            FieldImporter::PgBitStringStruct { fixed_bit_typmod } => {
                let st = downcast_array::<StructArray>(array, "StructArray (pg-bits)")?;
                let b_arr =
                    downcast_array::<BinaryArray>(st.column(0).as_ref(), "BinaryArray (bytes)")?;
                let len_arr = downcast_array::<Int32Array>(
                    st.column(1).as_ref(),
                    "Int32Array (bit_length)",
                )?;
                if b_arr.is_null(row_idx) || len_arr.is_null(row_idx) {
                    return Err(PostgresError::Data(
                        "non-null PostgreSQL Arrow `pg-bits` struct contains NULL component"
                            .to_string(),
                    ));
                }
                let bit_length = len_arr.value(row_idx);
                if bit_length < 0 {
                    return Err(PostgresError::Data(format!(
                        "negative `pg-bits` bit_length {bit_length}"
                    )));
                }
                if let Some(exp_bits) = fixed_bit_typmod
                    && bit_length != *exp_bits
                {
                    return Err(PostgresError::Data(format!(
                        "BIT({exp_bits}) target requires exact bit_length {exp_bits}, got {bit_length}"
                    )));
                }
                let raw_bytes = b_arr.value(row_idx);
                let expected_bytes = (bit_length as usize).div_ceil(8);
                if raw_bytes.len() != expected_bytes {
                    return Err(PostgresError::Data(format!(
                        "`pg-bits` bytes length {} does not match bit_length {bit_length} ({expected_bytes} bytes)",
                        raw_bytes.len()
                    )));
                }
                let rem = (bit_length as usize) % 8;
                if rem != 0 {
                    let mask = (1u8 << (8 - rem)) - 1;
                    if let Some(&last) = raw_bytes.last()
                        && last & mask != 0
                    {
                        return Err(PostgresError::Data(
                            "`pg-bits` payload contains non-zero trailing padding bits".to_string(),
                        ));
                    }
                }
                Ok(PgValue::BitString {
                    data: raw_bytes.to_vec(),
                    bit_length,
                })
            },
            FieldImporter::PgVector {
                offsets,
                kind,
                expected_dim,
            } => {
                let (values_arr, start, end) = list_row_slice_bounds(array, *offsets, row_idx)?;
                let len = end - start;
                if len == 0 || len > MAX_PGVECTOR_ARROW_DIM as usize {
                    return Err(PostgresError::Data(format!(
                        "PostgreSQL {kind:?} dimension {len} must be within 1..={MAX_PGVECTOR_ARROW_DIM}"
                    )));
                }
                if let Some(exp) = expected_dim
                    && len != *exp
                {
                    return Err(PostgresError::Data(format!(
                        "PostgreSQL {kind:?} dimension {len} does not match column typmod {exp}"
                    )));
                }
                let mut out_vals = Vec::with_capacity(len);
                match values_arr.data_type() {
                    DataType::Float32 => {
                        extract_vector_slice!(values_arr, Float32Array, start, end, *kind, out_vals, |v| v);
                    }
                    DataType::Float16 => {
                        extract_vector_slice!(values_arr, Float16Array, start, end, *kind, out_vals, |v| v.to_f32());
                    }
                    DataType::Float64 => {
                        extract_vector_slice!(values_arr, Float64Array, start, end, *kind, out_vals, |v64| {
                            let narrowed = v64 as f32;
                            if !v64.is_finite() || !narrowed.is_finite() {
                                return Err(PostgresError::Data(format!(
                                    "non-finite or overflowing Float64 element {v64} in pgvector"
                                )));
                            }
                            narrowed
                        });
                    }
                    other => {
                        return Err(PostgresError::Data(format!(
                            "unsupported vector element DataType {other:?}"
                        )));
                    }
                }
                Ok(PgValue::Vector {
                    values: out_vals,
                    kind: *kind,
                })
            },
            FieldImporter::PgLosslessArray {
                element_oid,
                element,
            } => {
                let st = downcast_array::<StructArray>(array, "StructArray (pg-array)")?;
                if st.column(0).is_null(row_idx)
                    || st.column(1).is_null(row_idx)
                    || st.column(2).is_null(row_idx)
                {
                    return Err(PostgresError::Data(
                        "non-null PostgreSQL Arrow `pg-array` struct contains NULL child list"
                            .to_string(),
                    ));
                }
                let (dim_vals, d_start, d_end) =
                    list_row_slice_bounds(st.column(0).as_ref(), ListOffsetsKind::I32, row_idx)?;
                let (lb_vals, lb_start, lb_end) =
                    list_row_slice_bounds(st.column(1).as_ref(), ListOffsetsKind::I32, row_idx)?;
                let (elem_vals, v_start, v_end) =
                    list_row_slice_bounds(st.column(2).as_ref(), ListOffsetsKind::I32, row_idx)?;

                let dim_i32 =
                    downcast_array::<Int32Array>(dim_vals.as_ref(), "Int32Array (dimensions)")?;
                let lb_i32 =
                    downcast_array::<Int32Array>(lb_vals.as_ref(), "Int32Array (lower_bounds)")?;

                let ndim = d_end - d_start;
                if ndim != lb_end - lb_start {
                    return Err(PostgresError::Data(format!(
                        "`pg-array` dimensions length {ndim} does not match lower_bounds length {}",
                        lb_end - lb_start
                    )));
                }
                if ndim > MAX_ARRAY_DIMS {
                    return Err(PostgresError::Data(format!(
                        "`pg-array` ndim {ndim} exceeds MAX_ARRAY_DIMS ({MAX_ARRAY_DIMS})"
                    )));
                }

                let mut dimensions = Vec::with_capacity(ndim);
                let mut lower_bounds = Vec::with_capacity(ndim);
                let mut expected_total: usize = if ndim == 0 { 0 } else { 1 };
                for i in 0..ndim {
                    if dim_i32.is_null(d_start + i) || lb_i32.is_null(lb_start + i) {
                        return Err(PostgresError::Data(
                            "`pg-array` dimensions and lower_bounds cannot contain NULL"
                                .to_string(),
                        ));
                    }
                    let d = dim_i32.value(d_start + i);
                    let lb = lb_i32.value(lb_start + i);
                    if d <= 0 {
                        return Err(PostgresError::Data(format!(
                            "`pg-array` non-empty dimension must be >= 1, got {d}"
                        )));
                    }
                    if lb.checked_add(d - 1).is_none() {
                        return Err(PostgresError::Data(format!(
                            "`pg-array` lower_bound {lb} + dim {d} overflows i32"
                        )));
                    }
                    expected_total = expected_total
                        .checked_mul(d as usize)
                        .ok_or_else(|| PostgresError::Data("`pg-array` cardinality overflow".into()))?;
                    dimensions.push(d);
                    lower_bounds.push(lb);
                }

                let actual_total = v_end - v_start;
                if actual_total != expected_total {
                    return Err(PostgresError::Data(format!(
                        "`pg-array` values length {actual_total} does not match dimensions product {expected_total}"
                    )));
                }

                let mut values = Vec::with_capacity(actual_total);
                for idx in v_start..v_end {
                    values.push(extract_field_value(element, elem_vals.as_ref(), idx)?);
                }
                Ok(PgValue::Array {
                    values,
                    dimensions,
                    lower_bounds,
                    element_oid: *element_oid,
                })
            },
            FieldImporter::OrdinaryArray {
                offsets,
                element_oid,
                element,
            } => {
                let (elem_vals, start, end) = list_row_slice_bounds(array, *offsets, row_idx)?;
                let len = end - start;
                if len == 0 {
                    return Ok(PgValue::Array {
                        values: Vec::new(),
                        dimensions: Vec::new(),
                        lower_bounds: Vec::new(),
                        element_oid: *element_oid,
                    });
                }
                let len_i32 = i32::try_from(len).map_err(|_| {
                    PostgresError::Data(format!("Arrow list length {len} overflows PostgreSQL i32"))
                })?;
                let mut values = Vec::with_capacity(len);
                for idx in start..end {
                    values.push(extract_field_value(element, elem_vals.as_ref(), idx)?);
                }
                Ok(PgValue::Array {
                    values,
                    dimensions: vec![len_i32],
                    lower_bounds: vec![1],
                    element_oid: *element_oid,
                })
            },
            FieldImporter::CompositeStruct {
                type_oid,
                field_names,
                field_oids,
                children,
            } => {
                let st = downcast_array::<StructArray>(array, "StructArray (composite)")?;
                if st.num_columns() != children.len() {
                    return Err(PostgresError::Data(format!(
                        "composite StructArray column count {} does not match expected {}",
                        st.num_columns(),
                        children.len()
                    )));
                }
                let mut values = Vec::with_capacity(children.len());
                for (idx, child_imp) in children.iter().enumerate() {
                    values.push(extract_field_value(
                        child_imp,
                        st.column(idx).as_ref(),
                        row_idx,
                    )?);
                }
                Ok(PgValue::Composite {
                    type_oid: *type_oid,
                    field_names: field_names.clone(),
                    field_oids: field_oids.clone(),
                    values,
                })
            },
            FieldImporter::Dictionary { key_type, values } => {
                let (dict_values, val_idx) = dispatch_dict_key!(
                    key_type, array, row_idx;
                    [
                        Int8 => arrow_types::Int8Type,
                        Int16 => arrow_types::Int16Type,
                        Int32 => arrow_types::Int32Type,
                        Int64 => arrow_types::Int64Type,
                        UInt8 => arrow_types::UInt8Type,
                        UInt16 => arrow_types::UInt16Type,
                        UInt32 => arrow_types::UInt32Type,
                        UInt64 => arrow_types::UInt64Type,
                    ]
                );
                extract_field_value(values, dict_values.as_ref(), val_idx)
            },
        }
    )
}

fn validate_vector_elem(val: f32, kind: VectorKind) -> Result<f32, PostgresError> {
    if !val.is_finite() {
        return Err(PostgresError::Data(format!(
            "PostgreSQL {kind:?} does not accept non-finite float value {val}"
        )));
    }
    if kind == VectorKind::HalfVec {
        let h = half::f16::from_f32(val);
        if !h.is_finite() {
            return Err(PostgresError::Data(format!(
                "Float32 value {val} overflows IEEE-754 binary16 `halfvec` range"
            )));
        }
        return Ok(h.to_f32());
    }
    Ok(val)
}

fn extract_dict_entry<K: arrow_types::ArrowDictionaryKeyType>(
    array: &dyn Array,
    row_idx: usize,
) -> Result<(ArrayRef, usize), PostgresError> {
    let dict = downcast_array::<DictionaryArray<K>>(array, "DictionaryArray")?;
    let val_idx = dict.keys().value(row_idx);
    use arrow_buffer::ArrowNativeType;
    let idx = val_idx.to_usize().ok_or_else(|| {
        PostgresError::Data("invalid negative or overflowing Arrow dictionary key".to_string())
    })?;
    let vals = dict.values();
    if idx >= vals.len() {
        return Err(PostgresError::Data(format!(
            "Arrow dictionary key index {idx} out of bounds for dictionary of length {}",
            vals.len()
        )));
    }
    Ok((Arc::clone(vals), idx))
}
