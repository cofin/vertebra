//! Zero-allocation Arrow-to-PostgreSQL binary `COPY`, text, and mixed-format PGWire `DataRow`
//! row encoders plus Arrow-to-PostgreSQL `RowDescription` type mapping.

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    Decimal256Array, DictionaryArray, DurationMicrosecondArray, DurationMillisecondArray,
    DurationNanosecondArray, DurationSecondArray, FixedSizeBinaryArray, FixedSizeListArray,
    Float16Array, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    IntervalDayTimeArray, IntervalMonthDayNanoArray, IntervalYearMonthArray, LargeBinaryArray,
    LargeListArray, LargeStringArray, ListArray, RecordBatch, StringArray, StringViewArray,
    StructArray, Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
    Time64NanosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array, types as arrow_types,
};
use arrow_schema::{DataType, Field, IntervalUnit, TimeUnit};
use bytes::{BufMut, BytesMut};

use super::error::PgCodecError;
use super::numeric::{
    decode_numeric_text, encode_decimal128_binary, encode_decimal128_text,
    encode_decimal256_binary, encode_decimal256_text, encode_i128_as_numeric_binary,
    encode_numeric_binary, encode_numeric_text_into,
};
use super::oids::{
    BIT_OID, BOOL_OID, BPCHAR_OID, BYTEA_OID, BinaryTargetKind, CID_OID, DATE_OID, DictKeyType,
    FLOAT4_OID, FLOAT8_OID, FloatTargetKind, Format, INT2_OID, INT4_OID, INT8_OID, INTERVAL_OID,
    IntTargetKind, JSON_OID, JSONB_OID, MILLIS_PER_DAY, NAME_OID, NUMERIC_OID, OID_OID,
    PG_DATE_NEG_INF, PG_DATE_POS_INF, PG_TS_NEG_INF, PG_TS_POS_INF, REGPROC_OID, StringTargetKind,
    TEXT_OID, TIME_OID, TIMESTAMP_OID, TIMESTAMPTZ_OID, UNIX_TO_PG_EPOCH_DAYS,
    UNIX_TO_PG_EPOCH_MICROS, UNKNOWN_OID, UUID_OID, VARBIT_OID, VARCHAR_OID, XID_OID, XML_OID,
    array_oid_for_element,
};
use super::temporal::{
    PG_DATE_MAX_FINITE, PG_DATE_MIN_FINITE, PG_TS_MAX_FINITE, PG_TS_MIN_FINITE,
    encode_date_text_into, encode_interval_text_into, encode_time_text_into,
    encode_timestamp_text_into, validate_interval_parts, validate_time_micros,
};
use super::types::{CodecContext, TypeCatalog};
use super::{encode_json_binary, encode_json_text, encode_jsonb_binary};

/// PostgreSQL maximum bounded `VARCHAR(N)` / `BPCHAR(N)` length (`10_485_760`, `MaxAttrSize`).
pub const PG_MAX_VARCHAR_LEN: i32 = 10_485_760;

/// Arrow field metadata key carrying an explicit PostgreSQL type OID.
pub const POSTGRES_FIELD_OID_KEY: &str = "postgres.oid";
/// Arrow field metadata key carrying an explicit PostgreSQL `atttypmod`.
pub const POSTGRES_FIELD_TYPMOD_KEY: &str = "postgres.typmod";
/// Arrow field metadata key carrying a PostgreSQL type name.
pub const POSTGRES_FIELD_TYPE_NAME_KEY: &str = "postgres.type_name";
/// Arrow field metadata key carrying a Vertebra PostgreSQL Arrow encoding tag.
pub const POSTGRES_FIELD_ENCODING_KEY: &str = "postgres.encoding";
/// Arrow field metadata key carrying bounded `VARCHAR(N)` length (`vertebra.pg.max_length`).
pub const VERTEBRA_PG_MAX_LENGTH_KEY: &str = "vertebra.pg.max_length";
/// Alternate Arrow field metadata key carrying bounded `VARCHAR(N)` length (`max_length`).
pub const GENERIC_MAX_LENGTH_KEY: &str = "max_length";
/// Arrow extension type metadata key (`ARROW:extension:name`).
const ARROW_EXTENSION_NAME_KEY: &str = "ARROW:extension:name";

/// PostgreSQL wire type descriptor emitted in `RowDescription` messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PgTypeDescriptor {
    /// PostgreSQL type OID (`pg_type.oid`).
    pub oid: u32,
    /// PostgreSQL `pg_type.typlen` (`-1` for variable-length types, `-2` for `cstring`/`unknown`).
    pub typlen: i16,
    /// PostgreSQL `atttypmod` (`-1` when unconstrained; `N + 4` for `VARCHAR(N)` / `BPCHAR(N)`).
    pub typmod: i32,
}

fn parse_validated_varchar_max_len(raw: &str, key: &str) -> Result<i32, PgCodecError> {
    let n: i64 = raw.trim().parse().map_err(|_| {
        PgCodecError::Data(format!(
            "invalid integer {raw:?} in Arrow field metadata `{key}`"
        ))
    })?;
    if n <= 0 || n > i64::from(PG_MAX_VARCHAR_LEN) {
        return Err(PgCodecError::Data(format!(
            "bounded VARCHAR length {n} in `{key}` is outside valid range 1..={PG_MAX_VARCHAR_LEN}"
        )));
    }
    Ok((n as i32) + 4)
}

fn parse_validated_varchar_typmod(raw: &str) -> Result<i32, PgCodecError> {
    let typmod: i32 = raw.trim().parse().map_err(|_| {
        PgCodecError::Data(format!(
            "invalid integer {raw:?} in Arrow field metadata `{POSTGRES_FIELD_TYPMOD_KEY}`"
        ))
    })?;
    if typmod == -1 {
        return Ok(-1);
    }
    let Some(n) = typmod.checked_sub(4) else {
        return Err(PgCodecError::Data(format!(
            "invalid PostgreSQL VARCHAR/BPCHAR typmod {typmod}"
        )));
    };
    if n <= 0 || n > PG_MAX_VARCHAR_LEN {
        return Err(PgCodecError::Data(format!(
            "bounded VARCHAR/BPCHAR length {n} (typmod {typmod}) is outside valid range 1..={PG_MAX_VARCHAR_LEN}"
        )));
    }
    Ok(typmod)
}

fn parse_meta_oid(field: &Field) -> Result<Option<u32>, PgCodecError> {
    let Some(raw) = field.metadata().get(POSTGRES_FIELD_OID_KEY) else {
        return Ok(None);
    };
    let oid: u32 = raw.trim().parse().map_err(|_| {
        PgCodecError::Data(format!(
            "invalid integer {raw:?} in Arrow field `{}` metadata `{POSTGRES_FIELD_OID_KEY}`",
            field.name()
        ))
    })?;
    Ok(Some(oid))
}

fn resolve_utf8_pg_type(field: &Field) -> Result<PgTypeDescriptor, PgCodecError> {
    let meta = field.metadata();
    let max_len_override = meta
        .get(VERTEBRA_PG_MAX_LENGTH_KEY)
        .map(|v| (VERTEBRA_PG_MAX_LENGTH_KEY, v.as_str()))
        .or_else(|| {
            meta.get(GENERIC_MAX_LENGTH_KEY)
                .map(|v| (GENERIC_MAX_LENGTH_KEY, v.as_str()))
        });

    if let Some(oid) = parse_meta_oid(field)? {
        match oid {
            VARCHAR_OID | BPCHAR_OID => {
                if let Some(raw_typmod) = meta.get(POSTGRES_FIELD_TYPMOD_KEY) {
                    let typmod = parse_validated_varchar_typmod(raw_typmod)?;
                    return Ok(PgTypeDescriptor {
                        oid,
                        typlen: -1,
                        typmod,
                    });
                }
                if let Some((key, val)) = max_len_override {
                    let typmod = parse_validated_varchar_max_len(val, key)?;
                    return Ok(PgTypeDescriptor {
                        oid,
                        typlen: -1,
                        typmod,
                    });
                }
                return Ok(PgTypeDescriptor {
                    oid,
                    typlen: -1,
                    typmod: -1,
                });
            }
            JSON_OID => {
                return Ok(PgTypeDescriptor {
                    oid: JSON_OID,
                    typlen: -1,
                    typmod: -1,
                });
            }
            JSONB_OID => {
                return Ok(PgTypeDescriptor {
                    oid: JSONB_OID,
                    typlen: -1,
                    typmod: -1,
                });
            }
            NUMERIC_OID => {
                let typmod = match meta.get(POSTGRES_FIELD_TYPMOD_KEY) {
                    Some(raw) => raw.trim().parse::<i32>().map_err(|_| {
                        PgCodecError::Data(format!(
                            "invalid integer {raw:?} in `{POSTGRES_FIELD_TYPMOD_KEY}`"
                        ))
                    })?,
                    None => -1,
                };
                return Ok(PgTypeDescriptor {
                    oid: NUMERIC_OID,
                    typlen: -1,
                    typmod,
                });
            }
            XML_OID => {
                return Ok(PgTypeDescriptor {
                    oid: XML_OID,
                    typlen: -1,
                    typmod: -1,
                });
            }
            NAME_OID => {
                return Ok(PgTypeDescriptor {
                    oid: NAME_OID,
                    typlen: 64,
                    typmod: -1,
                });
            }
            _ => {}
        }
    }

    if let Some(enc) = meta.get(POSTGRES_FIELD_ENCODING_KEY).map(String::as_str) {
        match enc {
            "json" => {
                return Ok(PgTypeDescriptor {
                    oid: JSON_OID,
                    typlen: -1,
                    typmod: -1,
                });
            }
            "jsonb" => {
                return Ok(PgTypeDescriptor {
                    oid: JSONB_OID,
                    typlen: -1,
                    typmod: -1,
                });
            }
            "numeric-decimal" => {
                return Ok(PgTypeDescriptor {
                    oid: NUMERIC_OID,
                    typlen: -1,
                    typmod: -1,
                });
            }
            _ => {}
        }
    }

    if let Some(type_name) = meta.get(POSTGRES_FIELD_TYPE_NAME_KEY).map(String::as_str) {
        let char_oid = if type_name.eq_ignore_ascii_case("varchar") {
            Some(VARCHAR_OID)
        } else if type_name.eq_ignore_ascii_case("bpchar") {
            Some(BPCHAR_OID)
        } else {
            None
        };
        if let Some(oid) = char_oid {
            let typmod = if let Some(raw) = meta.get(POSTGRES_FIELD_TYPMOD_KEY) {
                parse_validated_varchar_typmod(raw)?
            } else if let Some((key, val)) = max_len_override {
                parse_validated_varchar_max_len(val, key)?
            } else {
                -1
            };
            return Ok(PgTypeDescriptor {
                oid,
                typlen: -1,
                typmod,
            });
        }
    }

    if let Some((key, val)) = max_len_override {
        let typmod = parse_validated_varchar_max_len(val, key)?;
        return Ok(PgTypeDescriptor {
            oid: VARCHAR_OID,
            typlen: -1,
            typmod,
        });
    }

    Ok(PgTypeDescriptor {
        oid: TEXT_OID,
        typlen: -1,
        typmod: -1,
    })
}

fn is_uuid_fixed_binary(field: &Field, size: i32) -> bool {
    if size != 16 {
        return false;
    }
    let meta = field.metadata();
    if meta
        .get(ARROW_EXTENSION_NAME_KEY)
        .is_some_and(|v| v == "arrow.uuid" || v == "uuid")
    {
        return true;
    }
    if meta
        .get(POSTGRES_FIELD_OID_KEY)
        .is_some_and(|v| v.trim() == "2950")
    {
        return true;
    }
    meta.get(POSTGRES_FIELD_TYPE_NAME_KEY)
        .is_some_and(|v| v.eq_ignore_ascii_case("uuid"))
}

fn numeric_typmod_from_decimal(
    precision: u8,
    scale: i8,
    max_precision: u8,
) -> Result<i32, PgCodecError> {
    if precision == 0 || precision > max_precision {
        return Err(PgCodecError::Data(format!(
            "Arrow Decimal precision {precision} is outside valid range 1..={max_precision}"
        )));
    }
    let p = i32::from(precision);
    let s = i32::from(scale);
    Ok(((p << 16) | (s & 0x7FF)) + 4)
}

/// Map an Arrow [`Field`] (including bounded `VARCHAR(N)` / `BPCHAR(N)` / UUID metadata) to its
/// PostgreSQL `RowDescription` [`PgTypeDescriptor`] `(oid, typlen, typmod)`.
pub fn arrow_field_to_pg_type(field: &Field) -> Result<PgTypeDescriptor, PgCodecError> {
    match field.data_type() {
        DataType::Null => Ok(PgTypeDescriptor {
            oid: UNKNOWN_OID,
            typlen: -2,
            typmod: -1,
        }),
        DataType::Boolean => Ok(PgTypeDescriptor {
            oid: BOOL_OID,
            typlen: 1,
            typmod: -1,
        }),
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => Ok(PgTypeDescriptor {
            oid: INT2_OID,
            typlen: 2,
            typmod: -1,
        }),
        DataType::Int32 | DataType::UInt16 => Ok(PgTypeDescriptor {
            oid: INT4_OID,
            typlen: 4,
            typmod: -1,
        }),
        DataType::Int64 => {
            if field
                .metadata()
                .get(POSTGRES_FIELD_ENCODING_KEY)
                .is_some_and(|v| v == "pg-time-micros")
            {
                Ok(PgTypeDescriptor {
                    oid: TIME_OID,
                    typlen: 8,
                    typmod: -1,
                })
            } else {
                Ok(PgTypeDescriptor {
                    oid: INT8_OID,
                    typlen: 8,
                    typmod: -1,
                })
            }
        }
        DataType::UInt32 => {
            if let Some(oid) = parse_meta_oid(field)?
                && matches!(oid, OID_OID | XID_OID | CID_OID | REGPROC_OID)
            {
                return Ok(PgTypeDescriptor {
                    oid,
                    typlen: 4,
                    typmod: -1,
                });
            }
            Ok(PgTypeDescriptor {
                oid: INT8_OID,
                typlen: 8,
                typmod: -1,
            })
        }
        DataType::UInt64 => Ok(PgTypeDescriptor {
            oid: NUMERIC_OID,
            typlen: -1,
            typmod: -1,
        }),
        DataType::Float16 | DataType::Float32 => Ok(PgTypeDescriptor {
            oid: FLOAT4_OID,
            typlen: 4,
            typmod: -1,
        }),
        DataType::Float64 => Ok(PgTypeDescriptor {
            oid: FLOAT8_OID,
            typlen: 8,
            typmod: -1,
        }),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => resolve_utf8_pg_type(field),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => Ok(PgTypeDescriptor {
            oid: BYTEA_OID,
            typlen: -1,
            typmod: -1,
        }),
        DataType::FixedSizeBinary(size) => {
            if *size < 0 {
                return Err(PgCodecError::Data(format!(
                    "negative Arrow FixedSizeBinary size {size}"
                )));
            }
            if is_uuid_fixed_binary(field, *size) {
                Ok(PgTypeDescriptor {
                    oid: UUID_OID,
                    typlen: 16,
                    typmod: -1,
                })
            } else {
                Ok(PgTypeDescriptor {
                    oid: BYTEA_OID,
                    typlen: -1,
                    typmod: -1,
                })
            }
        }
        DataType::Decimal128(precision, scale) => {
            let typmod = numeric_typmod_from_decimal(*precision, *scale, 38)?;
            Ok(PgTypeDescriptor {
                oid: NUMERIC_OID,
                typlen: -1,
                typmod,
            })
        }
        DataType::Decimal256(precision, scale) => {
            let typmod = numeric_typmod_from_decimal(*precision, *scale, 76)?;
            Ok(PgTypeDescriptor {
                oid: NUMERIC_OID,
                typlen: -1,
                typmod,
            })
        }
        DataType::Date32 | DataType::Date64 => Ok(PgTypeDescriptor {
            oid: DATE_OID,
            typlen: 4,
            typmod: -1,
        }),
        DataType::Time32(_) | DataType::Time64(_) => Ok(PgTypeDescriptor {
            oid: TIME_OID,
            typlen: 8,
            typmod: -1,
        }),
        DataType::Timestamp(_, None) => Ok(PgTypeDescriptor {
            oid: TIMESTAMP_OID,
            typlen: 8,
            typmod: -1,
        }),
        DataType::Timestamp(_, Some(_)) => Ok(PgTypeDescriptor {
            oid: TIMESTAMPTZ_OID,
            typlen: 8,
            typmod: -1,
        }),
        DataType::Interval(_) | DataType::Duration(_) => Ok(PgTypeDescriptor {
            oid: INTERVAL_OID,
            typlen: 16,
            typmod: -1,
        }),
        DataType::Dictionary(_, value_type) => {
            let value_field = Field::new(field.name(), (**value_type).clone(), field.is_nullable())
                .with_metadata(field.metadata().clone());
            arrow_field_to_pg_type(&value_field)
        }
        DataType::List(elem) | DataType::LargeList(elem) => {
            let elem_desc = arrow_field_to_pg_type(elem.as_ref())?;
            let array_oid = array_oid_for_element(elem_desc.oid).ok_or_else(|| {
                PgCodecError::Data(format!(
                    "no built-in PostgreSQL array OID for Arrow list element OID {}",
                    elem_desc.oid
                ))
            })?;
            Ok(PgTypeDescriptor {
                oid: array_oid,
                typlen: -1,
                typmod: elem_desc.typmod,
            })
        }
        DataType::FixedSizeList(elem, dim) => {
            if *dim < 0 {
                return Err(PgCodecError::Data(format!(
                    "negative Arrow FixedSizeList dimension {dim}"
                )));
            }
            let elem_desc = arrow_field_to_pg_type(elem.as_ref())?;
            let array_oid = array_oid_for_element(elem_desc.oid).ok_or_else(|| {
                PgCodecError::Data(format!(
                    "no built-in PostgreSQL array OID for Arrow list element OID {}",
                    elem_desc.oid
                ))
            })?;
            Ok(PgTypeDescriptor {
                oid: array_oid,
                typlen: -1,
                typmod: elem_desc.typmod,
            })
        }
        DataType::Struct(_) => match field
            .metadata()
            .get(POSTGRES_FIELD_ENCODING_KEY)
            .map(String::as_str)
        {
            Some("pg-date") => Ok(PgTypeDescriptor {
                oid: DATE_OID,
                typlen: 4,
                typmod: -1,
            }),
            Some("pg-timestamp") => Ok(PgTypeDescriptor {
                oid: TIMESTAMP_OID,
                typlen: 8,
                typmod: -1,
            }),
            Some("pg-timestamptz") => Ok(PgTypeDescriptor {
                oid: TIMESTAMPTZ_OID,
                typlen: 8,
                typmod: -1,
            }),
            Some("pg-interval") => Ok(PgTypeDescriptor {
                oid: INTERVAL_OID,
                typlen: 16,
                typmod: -1,
            }),
            Some("pg-bits") => {
                let oid = if parse_meta_oid(field)? == Some(BIT_OID) {
                    BIT_OID
                } else {
                    VARBIT_OID
                };
                Ok(PgTypeDescriptor {
                    oid,
                    typlen: -1,
                    typmod: -1,
                })
            }
            _ => Err(PgCodecError::Data(format!(
                "unsupported Arrow Struct field `{}` for PostgreSQL wire type mapping",
                field.name()
            ))),
        },
        other => Err(PgCodecError::Data(format!(
            "unsupported Arrow DataType {other:?} on field `{}` for PostgreSQL wire type mapping",
            field.name()
        ))),
    }
}

/// Pre-bound per-column specification for constructing a [`BoundBatchEncoder`].
pub enum BoundColumnSpec<'a, F = ()> {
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
    FixedSizeBinary(&'a FixedSizeBinaryArray, usize, BinaryTargetKind),
    Decimal128(&'a Decimal128Array, u8, i8),
    Decimal256(&'a Decimal256Array, u8, i8),
    Date32(&'a Date32Array),
    Date64(&'a Date64Array),
    Time32Sec(&'a Time32SecondArray),
    Time32Ms(&'a Time32MillisecondArray),
    Time64Us(&'a Time64MicrosecondArray),
    Time64UsInt64(&'a Int64Array),
    Time64Ns(&'a Time64NanosecondArray),
    TimestampSec(&'a TimestampSecondArray, bool),
    TimestampMs(&'a TimestampMillisecondArray, bool),
    TimestampUs(&'a TimestampMicrosecondArray, bool),
    TimestampNs(&'a TimestampNanosecondArray, bool),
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
        is_tz: bool,
    },
    PgIntervalStruct {
        st: &'a StructArray,
        months: &'a Int32Array,
        days: &'a Int32Array,
        micros: &'a Int64Array,
    },
    PgBitStringStruct {
        st: &'a StructArray,
        bytes: &'a BinaryArray,
        bit_length: &'a Int32Array,
    },
    List {
        list: &'a ListArray,
        element_oid: u32,
        element: Box<BoundColumnEncoder<'a, F>>,
    },
    LargeList {
        list: &'a LargeListArray,
        element_oid: u32,
        element: Box<BoundColumnEncoder<'a, F>>,
    },
    FixedSizeList {
        list: &'a FixedSizeListArray,
        step: usize,
        element_oid: u32,
        element: Box<BoundColumnEncoder<'a, F>>,
    },
    Dictionary {
        array: &'a dyn Array,
        key_type: DictKeyType,
        values: Box<BoundColumnEncoder<'a, F>>,
    },
    Fallback {
        array: &'a dyn Array,
        payload: F,
    },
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
    fn value_index(&self, row_idx: usize, values_len: usize) -> Result<usize, PgCodecError> {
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
            PgCodecError::Data("invalid negative or overflowing Arrow dictionary key".to_string())
        })?;
        if idx >= values_len {
            return Err(PgCodecError::Data(format!(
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

enum BoundColumnKind<'a, F> {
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
    FixedSizeBinary(&'a FixedSizeBinaryArray, usize, BinaryTargetKind),
    Decimal128(&'a Decimal128Array, u8, i8),
    Decimal256(&'a Decimal256Array, u8, i8),
    Date32(&'a Date32Array),
    Date64(&'a Date64Array),
    Time32Sec(&'a Time32SecondArray),
    Time32Ms(&'a Time32MillisecondArray),
    Time64Us(BoundTime64Us<'a>),
    Time64Ns(&'a Time64NanosecondArray),
    TimestampSec(&'a TimestampSecondArray, bool),
    TimestampMs(&'a TimestampMillisecondArray, bool),
    TimestampUs(&'a TimestampMicrosecondArray, bool),
    TimestampNs(&'a TimestampNanosecondArray, bool),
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
        is_tz: bool,
    },
    PgIntervalStruct {
        st: &'a StructArray,
        months: &'a Int32Array,
        days: &'a Int32Array,
        micros: &'a Int64Array,
    },
    PgBitStringStruct {
        st: &'a StructArray,
        bytes: &'a BinaryArray,
        bit_length: &'a Int32Array,
    },
    List {
        list: &'a ListArray,
        element_oid: u32,
        element: Box<BoundColumnEncoder<'a, F>>,
    },
    LargeList {
        list: &'a LargeListArray,
        element_oid: u32,
        element: Box<BoundColumnEncoder<'a, F>>,
    },
    FixedSizeList {
        list: &'a FixedSizeListArray,
        step: usize,
        element_oid: u32,
        element: Box<BoundColumnEncoder<'a, F>>,
    },
    Dictionary {
        keys: BoundDictKeys<'a>,
        values_len: usize,
        values: Box<BoundColumnEncoder<'a, F>>,
    },
    Fallback {
        array: &'a dyn Array,
        payload: F,
    },
}

/// Pre-downcast single-column Arrow encoder supporting both binary and text PostgreSQL wire formats.
pub struct BoundColumnEncoder<'a, F = ()> {
    has_nulls: bool,
    kind: BoundColumnKind<'a, F>,
}

/// Zero-allocation Arrow-to-PostgreSQL binary `COPY` tuple encoder bound once per `RecordBatch`.
pub struct BoundBatchEncoder<'a, F = ()> {
    columns: Vec<BoundColumnEncoder<'a, F>>,
    col_count_i16: i16,
    num_rows: usize,
}

/// Zero-allocation Arrow-to-PostgreSQL `Format::Text` row encoder bound once per `RecordBatch`.
pub struct BoundTextBatchEncoder<'a> {
    columns: Vec<BoundColumnEncoder<'a, ()>>,
    col_count_i16: i16,
    num_rows: usize,
}

/// Unified PGWire `DataRow` encoder binding a `RecordBatch` once alongside per-column wire formats,
/// supporting all-Text, all-Binary, and mixed per-column `Format::Binary` / `Format::Text` rows.
pub struct PgDataRowEncoder<'a> {
    columns: Vec<BoundColumnEncoder<'a, ()>>,
    column_formats: Vec<Format>,
    col_count_i16: i16,
    num_rows: usize,
}

fn downcast_err(expected: &str, actual: &DataType) -> PgCodecError {
    PgCodecError::Data(format!(
        "Arrow array downcast mismatch: expected {expected}, got {actual:?}"
    ))
}

fn downcast_array<'a, T: 'static>(
    array: &'a dyn Array,
    expected: &str,
) -> Result<&'a T, PgCodecError> {
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| downcast_err(expected, array.data_type()))
}

#[inline]
fn check_field_len(flen: usize, max_field_bytes: usize) -> Result<i32, PgCodecError> {
    if flen > max_field_bytes {
        return Err(PgCodecError::Data(format!(
            "encoded COPY field length {flen} exceeds max_field_bytes {max_field_bytes}"
        )));
    }
    i32::try_from(flen).map_err(|_| {
        PgCodecError::Data(format!("encoded COPY field length {flen} exceeds i32::MAX"))
    })
}

#[inline]
fn write_int_target_binary(
    val: i128,
    target: IntTargetKind,
    max_field_bytes: usize,
    out: &mut BytesMut,
) -> Result<usize, PgCodecError> {
    match target {
        IntTargetKind::Int2 => {
            let n = i16::try_from(val)
                .map_err(|_| PgCodecError::Data(format!("Arrow integer {val} overflows INT2")))?;
            check_field_len(2, max_field_bytes)?;
            out.put_i32(2);
            out.put_i16(n);
            Ok(2)
        }
        IntTargetKind::Int4 => {
            let n = i32::try_from(val)
                .map_err(|_| PgCodecError::Data(format!("Arrow integer {val} overflows INT4")))?;
            check_field_len(4, max_field_bytes)?;
            out.put_i32(4);
            out.put_i32(n);
            Ok(4)
        }
        IntTargetKind::Int8 => {
            let n = i64::try_from(val)
                .map_err(|_| PgCodecError::Data(format!("Arrow integer {val} overflows INT8")))?;
            check_field_len(8, max_field_bytes)?;
            out.put_i32(8);
            out.put_i64(n);
            Ok(8)
        }
        IntTargetKind::OidU32 => {
            let u = u32::try_from(val).map_err(|_| {
                PgCodecError::Data(format!(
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
            encode_i128_as_numeric_binary(val, out)?;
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
) -> Result<usize, PgCodecError> {
    let bytes = s.as_bytes();
    if bytes.contains(&0) {
        return Err(PgCodecError::Data(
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
                encode_jsonb_binary(bytes, out, field_ctx)?;
            } else {
                encode_json_binary(bytes, out, field_ctx)?;
            }
            let flen = out.len() - len_pos - 4;
            let flen_i32 = check_field_len(flen, max_field_bytes)?;
            out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
            Ok(flen)
        }
        StringTargetKind::NumericDecimal => {
            let num = decode_numeric_text(s)?;
            let len_pos = out.len();
            out.put_i32(0);
            encode_numeric_binary(&num, out)?;
            let flen = out.len() - len_pos - 4;
            let flen_i32 = check_field_len(flen, max_field_bytes)?;
            out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
            Ok(flen)
        }
    }
}

#[inline]
fn write_str_target_text(
    s: &str,
    target: StringTargetKind,
    is_jsonb: bool,
    max_field_bytes: usize,
    field_ctx: &CodecContext,
    out: &mut BytesMut,
) -> Result<usize, PgCodecError> {
    let bytes = s.as_bytes();
    if bytes.contains(&0) {
        return Err(PgCodecError::Data(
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
            encode_json_text(bytes, is_jsonb, out, field_ctx)?;
            let flen = out.len() - len_pos - 4;
            let flen_i32 = check_field_len(flen, max_field_bytes)?;
            out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
            Ok(flen)
        }
        StringTargetKind::NumericDecimal => {
            let num = decode_numeric_text(s)?;
            let len_pos = out.len();
            out.put_i32(0);
            encode_numeric_text_into(&num, out);
            let flen = out.len() - len_pos - 4;
            let flen_i32 = check_field_len(flen, max_field_bytes)?;
            out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
            Ok(flen)
        }
    }
}

#[inline]
fn timestamp_tick_to_pg_us(raw: i64, unit: TimeUnit) -> Result<i64, PgCodecError> {
    let unix_us: i128 = match unit {
        TimeUnit::Second => i128::from(raw) * 1_000_000,
        TimeUnit::Millisecond => i128::from(raw) * 1_000,
        TimeUnit::Microsecond => i128::from(raw),
        TimeUnit::Nanosecond => {
            if raw % 1_000 != 0 {
                return Err(PgCodecError::Data(format!(
                    "refusing sub-microsecond truncation for Arrow Timestamp(Nanosecond) value {raw} (ns % 1000 != 0)"
                )));
            }
            i128::from(raw / 1_000)
        }
    };
    let pg_us_128 = unix_us - UNIX_TO_PG_EPOCH_MICROS;
    let Ok(pg_us) = i64::try_from(pg_us_128) else {
        return Err(PgCodecError::Data(format!(
            "Arrow Timestamp value {raw} ({unit:?}) overflows PostgreSQL i64 microsecond bounds"
        )));
    };
    if !(PG_TS_MIN_FINITE..=PG_TS_MAX_FINITE).contains(&pg_us) {
        return Err(PgCodecError::Data(format!(
            "Arrow Timestamp value {pg_us}us is outside PostgreSQL finite timestamp range"
        )));
    }
    Ok(pg_us)
}

#[inline]
fn write_timestamp_tick_binary(
    raw: i64,
    unit: TimeUnit,
    max_field_bytes: usize,
    out: &mut BytesMut,
) -> Result<usize, PgCodecError> {
    let pg_us = timestamp_tick_to_pg_us(raw, unit)?;
    check_field_len(8, max_field_bytes)?;
    out.put_i32(8);
    out.put_i64(pg_us);
    Ok(8)
}

#[inline]
fn write_timestamp_tick_text(
    raw: i64,
    unit: TimeUnit,
    is_tz: bool,
    max_field_bytes: usize,
    out: &mut BytesMut,
) -> Result<usize, PgCodecError> {
    let pg_us = timestamp_tick_to_pg_us(raw, unit)?;
    let len_pos = out.len();
    out.put_i32(0);
    encode_timestamp_text_into(pg_us, is_tz, out)?;
    let flen = out.len() - len_pos - 4;
    let flen_i32 = check_field_len(flen, max_field_bytes)?;
    out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
    Ok(flen)
}

#[inline]
fn checked_pg_date_days(
    pg_days_i64: i64,
    kind: &'static str,
    raw: i64,
) -> Result<i32, PgCodecError> {
    let pg_days = i32::try_from(pg_days_i64)
        .map_err(|_| PgCodecError::Data(format!("{kind} {raw} overflows PostgreSQL i32 days")))?;
    if !(PG_DATE_MIN_FINITE..=PG_DATE_MAX_FINITE).contains(&pg_days) {
        return Err(PgCodecError::Data(format!(
            "{kind} {raw} -> {pg_days} is outside PostgreSQL finite date bounds"
        )));
    }
    Ok(pg_days)
}

#[inline]
fn write_pg_date_days_binary(
    pg_days_i64: i64,
    kind: &'static str,
    raw: i64,
    max_field_bytes: usize,
    out: &mut BytesMut,
) -> Result<usize, PgCodecError> {
    let pg_days = checked_pg_date_days(pg_days_i64, kind, raw)?;
    check_field_len(4, max_field_bytes)?;
    out.put_i32(4);
    out.put_i32(pg_days);
    Ok(4)
}

#[inline]
fn write_pg_date_days_text(
    pg_days_i64: i64,
    kind: &'static str,
    raw: i64,
    max_field_bytes: usize,
    out: &mut BytesMut,
) -> Result<usize, PgCodecError> {
    let pg_days = checked_pg_date_days(pg_days_i64, kind, raw)?;
    let len_pos = out.len();
    out.put_i32(0);
    encode_date_text_into(pg_days, out)?;
    let flen = out.len() - len_pos - 4;
    let flen_i32 = check_field_len(flen, max_field_bytes)?;
    out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
    Ok(flen)
}

#[inline]
fn write_interval_binary(
    months: i32,
    days: i32,
    micros: i64,
    max_field_bytes: usize,
    out: &mut BytesMut,
) -> Result<usize, PgCodecError> {
    let (m, d, u) = validate_interval_parts(months, days, micros)?;
    check_field_len(16, max_field_bytes)?;
    out.put_i32(16);
    out.put_i64(u);
    out.put_i32(d);
    out.put_i32(m);
    Ok(16)
}

#[inline]
fn write_interval_text(
    months: i32,
    days: i32,
    micros: i64,
    max_field_bytes: usize,
    out: &mut BytesMut,
) -> Result<usize, PgCodecError> {
    let len_pos = out.len();
    out.put_i32(0);
    encode_interval_text_into(months, days, micros, out)?;
    let flen = out.len() - len_pos - 4;
    let flen_i32 = check_field_len(flen, max_field_bytes)?;
    out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
    Ok(flen)
}

#[inline]
fn write_itoa_text<T: itoa::Integer>(
    val: T,
    max_field_bytes: usize,
    out: &mut BytesMut,
) -> Result<usize, PgCodecError> {
    let mut buf = itoa::Buffer::new();
    let bytes = buf.format(val).as_bytes();
    let flen_i32 = check_field_len(bytes.len(), max_field_bytes)?;
    out.put_i32(flen_i32);
    out.extend_from_slice(bytes);
    Ok(bytes.len())
}

#[inline]
fn write_f32_text(
    v: f32,
    max_field_bytes: usize,
    out: &mut BytesMut,
) -> Result<usize, PgCodecError> {
    let mut rbuf = ryu::Buffer::new();
    let bytes: &[u8] = if v.is_nan() {
        b"NaN"
    } else if v == f32::INFINITY {
        b"Infinity"
    } else if v == f32::NEG_INFINITY {
        b"-Infinity"
    } else {
        rbuf.format_finite(v).as_bytes()
    };
    let flen_i32 = check_field_len(bytes.len(), max_field_bytes)?;
    out.put_i32(flen_i32);
    out.extend_from_slice(bytes);
    Ok(bytes.len())
}

#[inline]
fn write_f64_text(
    v: f64,
    max_field_bytes: usize,
    out: &mut BytesMut,
) -> Result<usize, PgCodecError> {
    let mut rbuf = ryu::Buffer::new();
    let bytes: &[u8] = if v.is_nan() {
        b"NaN"
    } else if v == f64::INFINITY {
        b"Infinity"
    } else if v == f64::NEG_INFINITY {
        b"-Infinity"
    } else {
        rbuf.format_finite(v).as_bytes()
    };
    let flen_i32 = check_field_len(bytes.len(), max_field_bytes)?;
    out.put_i32(flen_i32);
    out.extend_from_slice(bytes);
    Ok(bytes.len())
}

#[inline]
fn write_bytea_hex_text(
    bytes: &[u8],
    max_field_bytes: usize,
    out: &mut BytesMut,
) -> Result<usize, PgCodecError> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let flen = bytes
        .len()
        .checked_mul(2)
        .and_then(|v| v.checked_add(2))
        .ok_or_else(|| PgCodecError::Data("hex BYTEA text length overflow".to_string()))?;
    let flen_i32 = check_field_len(flen, max_field_bytes)?;
    out.reserve(4 + flen);
    out.put_i32(flen_i32);
    out.put_slice(b"\\x");
    for &b in bytes {
        out.put_u8(HEX[(b >> 4) as usize]);
        out.put_u8(HEX[(b & 0x0f) as usize]);
    }
    Ok(flen)
}

#[inline]
fn write_uuid_text(
    bytes: &[u8],
    max_field_bytes: usize,
    out: &mut BytesMut,
) -> Result<usize, PgCodecError> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    if bytes.len() != 16 {
        return Err(PgCodecError::Data(format!(
            "UUID FixedSizeBinary must be 16 bytes, got {}",
            bytes.len()
        )));
    }
    check_field_len(36, max_field_bytes)?;
    let mut buf = [0u8; 36];
    let mut dst = 0usize;
    for (idx, &b) in bytes.iter().enumerate() {
        if matches!(idx, 4 | 6 | 8 | 10) {
            buf[dst] = b'-';
            dst += 1;
        }
        buf[dst] = HEX[(b >> 4) as usize];
        buf[dst + 1] = HEX[(b & 0x0f) as usize];
        dst += 2;
    }
    out.put_i32(36);
    out.extend_from_slice(&buf);
    Ok(36)
}

fn pg_array_text_needs_quoting(elem: &[u8], delimiter: u8) -> bool {
    if elem.is_empty() || elem.eq_ignore_ascii_case(b"NULL") {
        return true;
    }
    elem.iter().any(|&b| {
        b == delimiter
            || matches!(
                b,
                b'"' | b'\\' | b'{' | b'}' | b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c
            )
    })
}

fn append_pg_array_text_elem(raw: &[u8], delimiter: u8, out: &mut BytesMut) {
    if !pg_array_text_needs_quoting(raw, delimiter) {
        out.extend_from_slice(raw);
        return;
    }
    out.put_u8(b'"');
    for &b in raw {
        if b == b'"' || b == b'\\' {
            out.put_u8(b'\\');
        }
        out.put_u8(b);
    }
    out.put_u8(b'"');
}

fn bind_dict_keys<'a>(
    array: &'a dyn Array,
    key_type: DictKeyType,
) -> Result<(BoundDictKeys<'a>, &'a dyn Array), PgCodecError> {
    match key_type {
        DictKeyType::Int8 => {
            let d =
                downcast_array::<DictionaryArray<arrow_types::Int8Type>>(array, "DictionaryArray")?;
            Ok((BoundDictKeys::Int8(d), d.values().as_ref()))
        }
        DictKeyType::Int16 => {
            let d = downcast_array::<DictionaryArray<arrow_types::Int16Type>>(
                array,
                "DictionaryArray",
            )?;
            Ok((BoundDictKeys::Int16(d), d.values().as_ref()))
        }
        DictKeyType::Int32 => {
            let d = downcast_array::<DictionaryArray<arrow_types::Int32Type>>(
                array,
                "DictionaryArray",
            )?;
            Ok((BoundDictKeys::Int32(d), d.values().as_ref()))
        }
        DictKeyType::Int64 => {
            let d = downcast_array::<DictionaryArray<arrow_types::Int64Type>>(
                array,
                "DictionaryArray",
            )?;
            Ok((BoundDictKeys::Int64(d), d.values().as_ref()))
        }
        DictKeyType::UInt8 => {
            let d = downcast_array::<DictionaryArray<arrow_types::UInt8Type>>(
                array,
                "DictionaryArray",
            )?;
            Ok((BoundDictKeys::UInt8(d), d.values().as_ref()))
        }
        DictKeyType::UInt16 => {
            let d = downcast_array::<DictionaryArray<arrow_types::UInt16Type>>(
                array,
                "DictionaryArray",
            )?;
            Ok((BoundDictKeys::UInt16(d), d.values().as_ref()))
        }
        DictKeyType::UInt32 => {
            let d = downcast_array::<DictionaryArray<arrow_types::UInt32Type>>(
                array,
                "DictionaryArray",
            )?;
            Ok((BoundDictKeys::UInt32(d), d.values().as_ref()))
        }
        DictKeyType::UInt64 => {
            let d = downcast_array::<DictionaryArray<arrow_types::UInt64Type>>(
                array,
                "DictionaryArray",
            )?;
            Ok((BoundDictKeys::UInt64(d), d.values().as_ref()))
        }
    }
}

impl<'a, F> BoundColumnEncoder<'a, F> {
    /// Construct a [`BoundColumnEncoder`] from a pre-validated [`BoundColumnSpec`].
    pub fn from_spec(spec: BoundColumnSpec<'a, F>) -> Result<Self, PgCodecError> {
        let (has_nulls, kind) = match spec {
            BoundColumnSpec::Null => (true, BoundColumnKind::Null),
            BoundColumnSpec::Bool(a) => (a.null_count() > 0, BoundColumnKind::Bool(a)),
            BoundColumnSpec::Int8(a, t) => (a.null_count() > 0, BoundColumnKind::Int8(a, t)),
            BoundColumnSpec::Int16(a, t) => (a.null_count() > 0, BoundColumnKind::Int16(a, t)),
            BoundColumnSpec::Int32(a, t) => (a.null_count() > 0, BoundColumnKind::Int32(a, t)),
            BoundColumnSpec::Int64(a, t) => (a.null_count() > 0, BoundColumnKind::Int64(a, t)),
            BoundColumnSpec::UInt8(a, t) => (a.null_count() > 0, BoundColumnKind::UInt8(a, t)),
            BoundColumnSpec::UInt16(a, t) => (a.null_count() > 0, BoundColumnKind::UInt16(a, t)),
            BoundColumnSpec::UInt32(a, t) => (a.null_count() > 0, BoundColumnKind::UInt32(a, t)),
            BoundColumnSpec::UInt64(a, t) => (a.null_count() > 0, BoundColumnKind::UInt64(a, t)),
            BoundColumnSpec::Float16(a, t) => (a.null_count() > 0, BoundColumnKind::Float16(a, t)),
            BoundColumnSpec::Float32(a, t) => (a.null_count() > 0, BoundColumnKind::Float32(a, t)),
            BoundColumnSpec::Float64(a, t) => (a.null_count() > 0, BoundColumnKind::Float64(a, t)),
            BoundColumnSpec::Utf8(a, t, b) => (a.null_count() > 0, BoundColumnKind::Utf8(a, t, b)),
            BoundColumnSpec::LargeUtf8(a, t, b) => {
                (a.null_count() > 0, BoundColumnKind::LargeUtf8(a, t, b))
            }
            BoundColumnSpec::Utf8View(a, t, b) => {
                (a.null_count() > 0, BoundColumnKind::Utf8View(a, t, b))
            }
            BoundColumnSpec::Binary(a) => (a.null_count() > 0, BoundColumnKind::Binary(a)),
            BoundColumnSpec::LargeBinary(a) => {
                (a.null_count() > 0, BoundColumnKind::LargeBinary(a))
            }
            BoundColumnSpec::BinaryView(a) => (a.null_count() > 0, BoundColumnKind::BinaryView(a)),
            BoundColumnSpec::FixedSizeBinary(a, sz, t) => (
                a.null_count() > 0,
                BoundColumnKind::FixedSizeBinary(a, sz, t),
            ),
            BoundColumnSpec::Decimal128(a, p, s) => {
                (a.null_count() > 0, BoundColumnKind::Decimal128(a, p, s))
            }
            BoundColumnSpec::Decimal256(a, p, s) => {
                (a.null_count() > 0, BoundColumnKind::Decimal256(a, p, s))
            }
            BoundColumnSpec::Date32(a) => (a.null_count() > 0, BoundColumnKind::Date32(a)),
            BoundColumnSpec::Date64(a) => (a.null_count() > 0, BoundColumnKind::Date64(a)),
            BoundColumnSpec::Time32Sec(a) => (a.null_count() > 0, BoundColumnKind::Time32Sec(a)),
            BoundColumnSpec::Time32Ms(a) => (a.null_count() > 0, BoundColumnKind::Time32Ms(a)),
            BoundColumnSpec::Time64Us(a) => (
                a.null_count() > 0,
                BoundColumnKind::Time64Us(BoundTime64Us::Time64(a)),
            ),
            BoundColumnSpec::Time64UsInt64(a) => (
                a.null_count() > 0,
                BoundColumnKind::Time64Us(BoundTime64Us::Int64(a)),
            ),
            BoundColumnSpec::Time64Ns(a) => (a.null_count() > 0, BoundColumnKind::Time64Ns(a)),
            BoundColumnSpec::TimestampSec(a, is_tz) => {
                (a.null_count() > 0, BoundColumnKind::TimestampSec(a, is_tz))
            }
            BoundColumnSpec::TimestampMs(a, is_tz) => {
                (a.null_count() > 0, BoundColumnKind::TimestampMs(a, is_tz))
            }
            BoundColumnSpec::TimestampUs(a, is_tz) => {
                (a.null_count() > 0, BoundColumnKind::TimestampUs(a, is_tz))
            }
            BoundColumnSpec::TimestampNs(a, is_tz) => {
                (a.null_count() > 0, BoundColumnKind::TimestampNs(a, is_tz))
            }
            BoundColumnSpec::IntervalYearMonth(a) => {
                (a.null_count() > 0, BoundColumnKind::IntervalYearMonth(a))
            }
            BoundColumnSpec::IntervalDayTime(a) => {
                (a.null_count() > 0, BoundColumnKind::IntervalDayTime(a))
            }
            BoundColumnSpec::IntervalMonthDayNano(a) => {
                (a.null_count() > 0, BoundColumnKind::IntervalMonthDayNano(a))
            }
            BoundColumnSpec::DurationSec(a) => {
                (a.null_count() > 0, BoundColumnKind::DurationSec(a))
            }
            BoundColumnSpec::DurationMs(a) => (a.null_count() > 0, BoundColumnKind::DurationMs(a)),
            BoundColumnSpec::DurationUs(a) => (a.null_count() > 0, BoundColumnKind::DurationUs(a)),
            BoundColumnSpec::DurationNs(a) => (a.null_count() > 0, BoundColumnKind::DurationNs(a)),
            BoundColumnSpec::PgDateStruct { st, kind, value } => (
                st.null_count() > 0,
                BoundColumnKind::PgDateStruct { st, kind, value },
            ),
            BoundColumnSpec::PgTimestampStruct {
                st,
                kind,
                value,
                is_tz,
            } => (
                st.null_count() > 0,
                BoundColumnKind::PgTimestampStruct {
                    st,
                    kind,
                    value,
                    is_tz,
                },
            ),
            BoundColumnSpec::PgIntervalStruct {
                st,
                months,
                days,
                micros,
            } => (
                st.null_count() > 0,
                BoundColumnKind::PgIntervalStruct {
                    st,
                    months,
                    days,
                    micros,
                },
            ),
            BoundColumnSpec::PgBitStringStruct {
                st,
                bytes,
                bit_length,
            } => (
                st.null_count() > 0,
                BoundColumnKind::PgBitStringStruct {
                    st,
                    bytes,
                    bit_length,
                },
            ),
            BoundColumnSpec::List {
                list,
                element_oid,
                element,
            } => (
                list.null_count() > 0,
                BoundColumnKind::List {
                    list,
                    element_oid,
                    element,
                },
            ),
            BoundColumnSpec::LargeList {
                list,
                element_oid,
                element,
            } => (
                list.null_count() > 0,
                BoundColumnKind::LargeList {
                    list,
                    element_oid,
                    element,
                },
            ),
            BoundColumnSpec::FixedSizeList {
                list,
                step,
                element_oid,
                element,
            } => (
                list.null_count() > 0,
                BoundColumnKind::FixedSizeList {
                    list,
                    step,
                    element_oid,
                    element,
                },
            ),
            BoundColumnSpec::Dictionary {
                array,
                key_type,
                values,
            } => {
                let (keys, vals_arr) = bind_dict_keys(array, key_type)?;
                (
                    array.null_count() > 0,
                    BoundColumnKind::Dictionary {
                        keys,
                        values_len: vals_arr.len(),
                        values,
                    },
                )
            }
            BoundColumnSpec::Fallback { array, payload } => (
                array.null_count() > 0,
                BoundColumnKind::Fallback { array, payload },
            ),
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
            BoundColumnKind::FixedSizeBinary(a, _, _) => a.is_null(row_idx),
            BoundColumnKind::Decimal128(a, _, _) => a.is_null(row_idx),
            BoundColumnKind::Decimal256(a, _, _) => a.is_null(row_idx),
            BoundColumnKind::Date32(a) => a.is_null(row_idx),
            BoundColumnKind::Date64(a) => a.is_null(row_idx),
            BoundColumnKind::Time32Sec(a) => a.is_null(row_idx),
            BoundColumnKind::Time32Ms(a) => a.is_null(row_idx),
            BoundColumnKind::Time64Us(BoundTime64Us::Time64(a)) => a.is_null(row_idx),
            BoundColumnKind::Time64Us(BoundTime64Us::Int64(a)) => a.is_null(row_idx),
            BoundColumnKind::Time64Ns(a) => a.is_null(row_idx),
            BoundColumnKind::TimestampSec(a, _) => a.is_null(row_idx),
            BoundColumnKind::TimestampMs(a, _) => a.is_null(row_idx),
            BoundColumnKind::TimestampUs(a, _) => a.is_null(row_idx),
            BoundColumnKind::TimestampNs(a, _) => a.is_null(row_idx),
            BoundColumnKind::IntervalYearMonth(a) => a.is_null(row_idx),
            BoundColumnKind::IntervalDayTime(a) => a.is_null(row_idx),
            BoundColumnKind::IntervalMonthDayNano(a) => a.is_null(row_idx),
            BoundColumnKind::DurationSec(a) => a.is_null(row_idx),
            BoundColumnKind::DurationMs(a) => a.is_null(row_idx),
            BoundColumnKind::DurationUs(a) => a.is_null(row_idx),
            BoundColumnKind::DurationNs(a) => a.is_null(row_idx),
            BoundColumnKind::PgDateStruct { st, .. }
            | BoundColumnKind::PgTimestampStruct { st, .. }
            | BoundColumnKind::PgIntervalStruct { st, .. }
            | BoundColumnKind::PgBitStringStruct { st, .. } => st.is_null(row_idx),
            BoundColumnKind::List { list, .. } => list.is_null(row_idx),
            BoundColumnKind::LargeList { list, .. } => list.is_null(row_idx),
            BoundColumnKind::FixedSizeList { list, .. } => list.is_null(row_idx),
            BoundColumnKind::Dictionary { keys, .. } => keys.is_null(row_idx),
            BoundColumnKind::Fallback { array, .. } => array.is_null(row_idx),
        }
    }

    #[inline]
    fn encode_cell_binary<E, CB>(
        &self,
        row_idx: usize,
        max_field_bytes: usize,
        field_ctx: &CodecContext,
        catalog: &TypeCatalog,
        out: &mut BytesMut,
        fallback: &mut CB,
    ) -> Result<usize, E>
    where
        E: From<PgCodecError>,
        CB: FnMut(&F, usize, &mut BytesMut) -> Result<bool, E>,
    {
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
            BoundColumnKind::Int8(arr, t) => Ok(write_int_target_binary(
                i128::from(arr.value(row_idx)),
                *t,
                max_field_bytes,
                out,
            )?),
            BoundColumnKind::Int16(arr, t) => Ok(write_int_target_binary(
                i128::from(arr.value(row_idx)),
                *t,
                max_field_bytes,
                out,
            )?),
            BoundColumnKind::Int32(arr, t) => Ok(write_int_target_binary(
                i128::from(arr.value(row_idx)),
                *t,
                max_field_bytes,
                out,
            )?),
            BoundColumnKind::Int64(arr, t) => Ok(write_int_target_binary(
                i128::from(arr.value(row_idx)),
                *t,
                max_field_bytes,
                out,
            )?),
            BoundColumnKind::UInt8(arr, t) => Ok(write_int_target_binary(
                i128::from(arr.value(row_idx)),
                *t,
                max_field_bytes,
                out,
            )?),
            BoundColumnKind::UInt16(arr, t) => Ok(write_int_target_binary(
                i128::from(arr.value(row_idx)),
                *t,
                max_field_bytes,
                out,
            )?),
            BoundColumnKind::UInt32(arr, t) => Ok(write_int_target_binary(
                i128::from(arr.value(row_idx)),
                *t,
                max_field_bytes,
                out,
            )?),
            BoundColumnKind::UInt64(arr, t) => Ok(write_int_target_binary(
                i128::from(arr.value(row_idx)),
                *t,
                max_field_bytes,
                out,
            )?),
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
                            return Err(PgCodecError::Data(format!(
                                "Arrow Float64 value {v} overflows PostgreSQL FLOAT4"
                            ))
                            .into());
                        }
                        check_field_len(4, max_field_bytes)?;
                        out.put_i32(4);
                        out.put_f32(narrowed);
                        Ok(4)
                    }
                }
            }
            BoundColumnKind::Utf8(arr, target, is_jsonb) => Ok(write_str_target_binary(
                arr.value(row_idx),
                *target,
                *is_jsonb,
                max_field_bytes,
                field_ctx,
                out,
            )?),
            BoundColumnKind::LargeUtf8(arr, target, is_jsonb) => Ok(write_str_target_binary(
                arr.value(row_idx),
                *target,
                *is_jsonb,
                max_field_bytes,
                field_ctx,
                out,
            )?),
            BoundColumnKind::Utf8View(arr, target, is_jsonb) => Ok(write_str_target_binary(
                arr.value(row_idx),
                *target,
                *is_jsonb,
                max_field_bytes,
                field_ctx,
                out,
            )?),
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
            BoundColumnKind::FixedSizeBinary(arr, expected_size, _) => {
                let bytes = arr.value(row_idx);
                if bytes.len() != *expected_size {
                    return Err(PgCodecError::Data(format!(
                        "FixedSizeBinary slice length {} does not match size {expected_size}",
                        bytes.len()
                    ))
                    .into());
                }
                let flen_i32 = check_field_len(bytes.len(), max_field_bytes)?;
                out.put_i32(flen_i32);
                out.extend_from_slice(bytes);
                Ok(bytes.len())
            }
            BoundColumnKind::Decimal128(arr, precision, scale) => {
                let len_pos = out.len();
                out.put_i32(0);
                encode_decimal128_binary(arr.value(row_idx), *precision, *scale, out)?;
                let flen = out.len() - len_pos - 4;
                let flen_i32 = check_field_len(flen, max_field_bytes)?;
                out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
                Ok(flen)
            }
            BoundColumnKind::Decimal256(arr, precision, scale) => {
                let len_pos = out.len();
                out.put_i32(0);
                encode_decimal256_binary(arr.value(row_idx), *precision, *scale, out)?;
                let flen = out.len() - len_pos - 4;
                let flen_i32 = check_field_len(flen, max_field_bytes)?;
                out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
                Ok(flen)
            }
            BoundColumnKind::Date32(arr) => {
                let unix_days = i64::from(arr.value(row_idx));
                Ok(write_pg_date_days_binary(
                    unix_days - UNIX_TO_PG_EPOCH_DAYS,
                    "Arrow Date32",
                    unix_days,
                    max_field_bytes,
                    out,
                )?)
            }
            BoundColumnKind::Date64(arr) => {
                let unix_ms = arr.value(row_idx);
                if unix_ms % MILLIS_PER_DAY != 0 {
                    return Err(PgCodecError::Data(format!(
                        "Arrow Date64 value {unix_ms}ms is not an exact multiple of 86_400_000ms"
                    ))
                    .into());
                }
                Ok(write_pg_date_days_binary(
                    (unix_ms / MILLIS_PER_DAY) - UNIX_TO_PG_EPOCH_DAYS,
                    "Arrow Date64",
                    unix_ms,
                    max_field_bytes,
                    out,
                )?)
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
                    return Err(PgCodecError::Data(format!(
                        "refusing sub-microsecond truncation for Arrow Time64(Nanosecond) value {ns} (ns % 1000 != 0)"
                    ))
                    .into());
                }
                let micros = validate_time_micros(ns / 1_000)?;
                check_field_len(8, max_field_bytes)?;
                out.put_i32(8);
                out.put_i64(micros);
                Ok(8)
            }
            BoundColumnKind::TimestampSec(arr, _) => Ok(write_timestamp_tick_binary(
                arr.value(row_idx),
                TimeUnit::Second,
                max_field_bytes,
                out,
            )?),
            BoundColumnKind::TimestampMs(arr, _) => Ok(write_timestamp_tick_binary(
                arr.value(row_idx),
                TimeUnit::Millisecond,
                max_field_bytes,
                out,
            )?),
            BoundColumnKind::TimestampUs(arr, _) => Ok(write_timestamp_tick_binary(
                arr.value(row_idx),
                TimeUnit::Microsecond,
                max_field_bytes,
                out,
            )?),
            BoundColumnKind::TimestampNs(arr, _) => Ok(write_timestamp_tick_binary(
                arr.value(row_idx),
                TimeUnit::Nanosecond,
                max_field_bytes,
                out,
            )?),
            BoundColumnKind::IntervalYearMonth(arr) => Ok(write_interval_binary(
                arr.value(row_idx),
                0,
                0,
                max_field_bytes,
                out,
            )?),
            BoundColumnKind::IntervalDayTime(arr) => {
                let v = arr.value(row_idx);
                Ok(write_interval_binary(
                    0,
                    v.days,
                    i64::from(v.milliseconds) * 1_000,
                    max_field_bytes,
                    out,
                )?)
            }
            BoundColumnKind::IntervalMonthDayNano(arr) => {
                let v = arr.value(row_idx);
                if v.nanoseconds % 1_000 != 0 {
                    return Err(PgCodecError::Data(format!(
                        "refusing sub-microsecond truncation for Arrow Interval(MonthDayNano) nanoseconds {}",
                        v.nanoseconds
                    ))
                    .into());
                }
                Ok(write_interval_binary(
                    v.months,
                    v.days,
                    v.nanoseconds / 1_000,
                    max_field_bytes,
                    out,
                )?)
            }
            BoundColumnKind::DurationSec(arr) => {
                let raw = arr.value(row_idx);
                let micros = raw.checked_mul(1_000_000).ok_or_else(|| {
                    PgCodecError::Data(format!("Arrow Duration(Second) {raw} overflows i64us"))
                })?;
                Ok(write_interval_binary(0, 0, micros, max_field_bytes, out)?)
            }
            BoundColumnKind::DurationMs(arr) => {
                let raw = arr.value(row_idx);
                let micros = raw.checked_mul(1_000).ok_or_else(|| {
                    PgCodecError::Data(format!("Arrow Duration(Millisecond) {raw} overflows i64us"))
                })?;
                Ok(write_interval_binary(0, 0, micros, max_field_bytes, out)?)
            }
            BoundColumnKind::DurationUs(arr) => Ok(write_interval_binary(
                0,
                0,
                arr.value(row_idx),
                max_field_bytes,
                out,
            )?),
            BoundColumnKind::DurationNs(arr) => {
                let ns = arr.value(row_idx);
                if ns % 1_000 != 0 {
                    return Err(PgCodecError::Data(format!(
                        "refusing sub-microsecond truncation for Arrow Duration(Nanosecond) {ns}"
                    ))
                    .into());
                }
                Ok(write_interval_binary(
                    0,
                    0,
                    ns / 1_000,
                    max_field_bytes,
                    out,
                )?)
            }
            BoundColumnKind::PgDateStruct { kind, value, .. } => {
                if kind.is_null(row_idx) {
                    return Err(PgCodecError::Data(
                        "non-null PostgreSQL Arrow temporal struct has NULL `kind`".to_string(),
                    )
                    .into());
                }
                let k = kind.value(row_idx);
                if k == 2 {
                    return Err(PgCodecError::Data(
                        "unresolved PostgreSQL temporal `wire_text` (kind = 2) cannot be imported via binary COPY"
                            .to_string(),
                    )
                    .into());
                }
                let days = match k {
                    -1 => PG_DATE_NEG_INF,
                    1 => PG_DATE_POS_INF,
                    0 => {
                        if value.is_null(row_idx) {
                            return Err(PgCodecError::Data(
                                "PostgreSQL Arrow `pg-date` kind=0 has NULL `value`".to_string(),
                            )
                            .into());
                        }
                        let d = value.value(row_idx);
                        if !(PG_DATE_MIN_FINITE..=PG_DATE_MAX_FINITE).contains(&d) {
                            return Err(PgCodecError::Data(format!(
                                "PostgreSQL Arrow `pg-date` finite value {d} is out of range"
                            ))
                            .into());
                        }
                        d
                    }
                    other => {
                        return Err(PgCodecError::Data(format!(
                            "invalid PostgreSQL Arrow temporal `kind` {other}"
                        ))
                        .into());
                    }
                };
                check_field_len(4, max_field_bytes)?;
                out.put_i32(4);
                out.put_i32(days);
                Ok(4)
            }
            BoundColumnKind::PgTimestampStruct { kind, value, .. } => {
                if kind.is_null(row_idx) {
                    return Err(PgCodecError::Data(
                        "non-null PostgreSQL Arrow temporal struct has NULL `kind`".to_string(),
                    )
                    .into());
                }
                let k = kind.value(row_idx);
                if k == 2 {
                    return Err(PgCodecError::Data(
                        "unresolved PostgreSQL temporal `wire_text` (kind = 2) cannot be imported via binary COPY"
                            .to_string(),
                    )
                    .into());
                }
                let us = match k {
                    -1 => PG_TS_NEG_INF,
                    1 => PG_TS_POS_INF,
                    0 => {
                        if value.is_null(row_idx) {
                            return Err(PgCodecError::Data(
                                "PostgreSQL Arrow timestamp kind=0 has NULL `value`".to_string(),
                            )
                            .into());
                        }
                        let v = value.value(row_idx);
                        if !(PG_TS_MIN_FINITE..=PG_TS_MAX_FINITE).contains(&v) {
                            return Err(PgCodecError::Data(format!(
                                "PostgreSQL Arrow timestamp finite value {v} is out of range"
                            ))
                            .into());
                        }
                        v
                    }
                    other => {
                        return Err(PgCodecError::Data(format!(
                            "invalid PostgreSQL Arrow temporal `kind` {other}"
                        ))
                        .into());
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
                    return Err(PgCodecError::Data(
                        "non-null PostgreSQL Arrow `pg-interval` struct contains NULL component"
                            .to_string(),
                    )
                    .into());
                }
                Ok(write_interval_binary(
                    months.value(row_idx),
                    days.value(row_idx),
                    micros.value(row_idx),
                    max_field_bytes,
                    out,
                )?)
            }
            BoundColumnKind::PgBitStringStruct {
                bytes, bit_length, ..
            } => {
                if bytes.is_null(row_idx) || bit_length.is_null(row_idx) {
                    return Err(PgCodecError::Data(
                        "non-null PostgreSQL Arrow `pg-bits` struct contains NULL component"
                            .to_string(),
                    )
                    .into());
                }
                let raw_bytes = bytes.value(row_idx);
                let blen = bit_length.value(row_idx);
                let _ = validate_pg_bitstring(raw_bytes, blen)?;
                let flen = raw_bytes.len().checked_add(4).ok_or_else(|| {
                    PgCodecError::Data("`pg-bits` byte length overflow".to_string())
                })?;
                let flen_i32 = check_field_len(flen, max_field_bytes)?;
                out.reserve(4 + flen);
                out.put_i32(flen_i32);
                out.put_i32(blen);
                out.extend_from_slice(raw_bytes);
                Ok(flen)
            }
            BoundColumnKind::List {
                list,
                element_oid,
                element,
            } => {
                let offs = list.value_offsets();
                let start = usize::try_from(offs[row_idx]).map_err(|_| {
                    PgCodecError::Data("negative Arrow ListArray offset".to_string())
                })?;
                let end = usize::try_from(offs[row_idx + 1]).map_err(|_| {
                    PgCodecError::Data("negative Arrow ListArray offset".to_string())
                })?;
                encode_list_range_binary(
                    start,
                    end,
                    *element_oid,
                    element,
                    max_field_bytes,
                    field_ctx,
                    catalog,
                    out,
                    fallback,
                )
            }
            BoundColumnKind::LargeList {
                list,
                element_oid,
                element,
            } => {
                let offs = list.value_offsets();
                let start = usize::try_from(offs[row_idx]).map_err(|_| {
                    PgCodecError::Data("invalid Arrow LargeListArray offset".to_string())
                })?;
                let end = usize::try_from(offs[row_idx + 1]).map_err(|_| {
                    PgCodecError::Data("invalid Arrow LargeListArray offset".to_string())
                })?;
                encode_list_range_binary(
                    start,
                    end,
                    *element_oid,
                    element,
                    max_field_bytes,
                    field_ctx,
                    catalog,
                    out,
                    fallback,
                )
            }
            BoundColumnKind::FixedSizeList {
                step,
                element_oid,
                element,
                ..
            } => {
                let start = row_idx.checked_mul(*step).ok_or_else(|| {
                    PgCodecError::Data("FixedSizeListArray offset overflow".to_string())
                })?;
                let end = start.checked_add(*step).ok_or_else(|| {
                    PgCodecError::Data("FixedSizeListArray offset overflow".to_string())
                })?;
                encode_list_range_binary(
                    start,
                    end,
                    *element_oid,
                    element,
                    max_field_bytes,
                    field_ctx,
                    catalog,
                    out,
                    fallback,
                )
            }
            BoundColumnKind::Dictionary {
                keys,
                values_len,
                values,
            } => {
                let val_idx = keys.value_index(row_idx, *values_len)?;
                values.encode_cell_binary(
                    val_idx,
                    max_field_bytes,
                    field_ctx,
                    catalog,
                    out,
                    fallback,
                )
            }
            BoundColumnKind::Fallback { payload, .. } => {
                let len_pos = out.len();
                out.put_i32(0);
                let non_null = fallback(payload, row_idx, out)?;
                if !non_null {
                    out.truncate(len_pos);
                    out.put_i32(-1);
                    return Ok(0);
                }
                let flen = out.len() - len_pos - 4;
                let flen_i32 = check_field_len(flen, max_field_bytes)?;
                out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
                Ok(flen)
            }
        }
    }

    #[inline]
    fn encode_cell_text(
        &self,
        row_idx: usize,
        max_field_bytes: usize,
        field_ctx: &CodecContext,
        catalog: &TypeCatalog,
        out: &mut BytesMut,
    ) -> Result<usize, PgCodecError> {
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
                out.put_u8(if arr.value(row_idx) { b't' } else { b'f' });
                Ok(1)
            }
            BoundColumnKind::Int8(arr, _) => {
                write_itoa_text(arr.value(row_idx), max_field_bytes, out)
            }
            BoundColumnKind::Int16(arr, _) => {
                write_itoa_text(arr.value(row_idx), max_field_bytes, out)
            }
            BoundColumnKind::Int32(arr, _) => {
                write_itoa_text(arr.value(row_idx), max_field_bytes, out)
            }
            BoundColumnKind::Int64(arr, _) => {
                write_itoa_text(arr.value(row_idx), max_field_bytes, out)
            }
            BoundColumnKind::UInt8(arr, _) => {
                write_itoa_text(arr.value(row_idx), max_field_bytes, out)
            }
            BoundColumnKind::UInt16(arr, _) => {
                write_itoa_text(arr.value(row_idx), max_field_bytes, out)
            }
            BoundColumnKind::UInt32(arr, _) => {
                write_itoa_text(arr.value(row_idx), max_field_bytes, out)
            }
            BoundColumnKind::UInt64(arr, _) => {
                write_itoa_text(arr.value(row_idx), max_field_bytes, out)
            }
            BoundColumnKind::Float16(arr, target) => {
                let v = arr.value(row_idx).to_f32();
                match target {
                    FloatTargetKind::Float4 => write_f32_text(v, max_field_bytes, out),
                    FloatTargetKind::Float8 => write_f64_text(f64::from(v), max_field_bytes, out),
                }
            }
            BoundColumnKind::Float32(arr, target) => {
                let v = arr.value(row_idx);
                match target {
                    FloatTargetKind::Float4 => write_f32_text(v, max_field_bytes, out),
                    FloatTargetKind::Float8 => write_f64_text(f64::from(v), max_field_bytes, out),
                }
            }
            BoundColumnKind::Float64(arr, target) => {
                let v = arr.value(row_idx);
                match target {
                    FloatTargetKind::Float8 => write_f64_text(v, max_field_bytes, out),
                    FloatTargetKind::Float4 => {
                        let narrowed = v as f32;
                        if v.is_finite() && !narrowed.is_finite() {
                            return Err(PgCodecError::Data(format!(
                                "Arrow Float64 value {v} overflows PostgreSQL FLOAT4"
                            )));
                        }
                        write_f32_text(narrowed, max_field_bytes, out)
                    }
                }
            }
            BoundColumnKind::Utf8(arr, target, is_jsonb) => write_str_target_text(
                arr.value(row_idx),
                *target,
                *is_jsonb,
                max_field_bytes,
                field_ctx,
                out,
            ),
            BoundColumnKind::LargeUtf8(arr, target, is_jsonb) => write_str_target_text(
                arr.value(row_idx),
                *target,
                *is_jsonb,
                max_field_bytes,
                field_ctx,
                out,
            ),
            BoundColumnKind::Utf8View(arr, target, is_jsonb) => write_str_target_text(
                arr.value(row_idx),
                *target,
                *is_jsonb,
                max_field_bytes,
                field_ctx,
                out,
            ),
            BoundColumnKind::Binary(arr) => {
                write_bytea_hex_text(arr.value(row_idx), max_field_bytes, out)
            }
            BoundColumnKind::LargeBinary(arr) => {
                write_bytea_hex_text(arr.value(row_idx), max_field_bytes, out)
            }
            BoundColumnKind::BinaryView(arr) => {
                write_bytea_hex_text(arr.value(row_idx), max_field_bytes, out)
            }
            BoundColumnKind::FixedSizeBinary(arr, expected_size, target) => {
                let bytes = arr.value(row_idx);
                if bytes.len() != *expected_size {
                    return Err(PgCodecError::Data(format!(
                        "FixedSizeBinary slice length {} does not match size {expected_size}",
                        bytes.len()
                    )));
                }
                match target {
                    BinaryTargetKind::Uuid => write_uuid_text(bytes, max_field_bytes, out),
                    BinaryTargetKind::Bytea => write_bytea_hex_text(bytes, max_field_bytes, out),
                }
            }
            BoundColumnKind::Decimal128(arr, precision, scale) => {
                let len_pos = out.len();
                out.put_i32(0);
                encode_decimal128_text(arr.value(row_idx), *precision, *scale, out)?;
                let flen = out.len() - len_pos - 4;
                let flen_i32 = check_field_len(flen, max_field_bytes)?;
                out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
                Ok(flen)
            }
            BoundColumnKind::Decimal256(arr, precision, scale) => {
                let len_pos = out.len();
                out.put_i32(0);
                encode_decimal256_text(arr.value(row_idx), *precision, *scale, out)?;
                let flen = out.len() - len_pos - 4;
                let flen_i32 = check_field_len(flen, max_field_bytes)?;
                out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
                Ok(flen)
            }
            BoundColumnKind::Date32(arr) => {
                let unix_days = i64::from(arr.value(row_idx));
                write_pg_date_days_text(
                    unix_days - UNIX_TO_PG_EPOCH_DAYS,
                    "Arrow Date32",
                    unix_days,
                    max_field_bytes,
                    out,
                )
            }
            BoundColumnKind::Date64(arr) => {
                let unix_ms = arr.value(row_idx);
                if unix_ms % MILLIS_PER_DAY != 0 {
                    return Err(PgCodecError::Data(format!(
                        "Arrow Date64 value {unix_ms}ms is not an exact multiple of 86_400_000ms"
                    )));
                }
                write_pg_date_days_text(
                    (unix_ms / MILLIS_PER_DAY) - UNIX_TO_PG_EPOCH_DAYS,
                    "Arrow Date64",
                    unix_ms,
                    max_field_bytes,
                    out,
                )
            }
            BoundColumnKind::Time32Sec(arr) => {
                let len_pos = out.len();
                out.put_i32(0);
                encode_time_text_into(i64::from(arr.value(row_idx)) * 1_000_000, out)?;
                let flen = out.len() - len_pos - 4;
                let flen_i32 = check_field_len(flen, max_field_bytes)?;
                out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
                Ok(flen)
            }
            BoundColumnKind::Time32Ms(arr) => {
                let len_pos = out.len();
                out.put_i32(0);
                encode_time_text_into(i64::from(arr.value(row_idx)) * 1_000, out)?;
                let flen = out.len() - len_pos - 4;
                let flen_i32 = check_field_len(flen, max_field_bytes)?;
                out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
                Ok(flen)
            }
            BoundColumnKind::Time64Us(inner) => {
                let raw = match inner {
                    BoundTime64Us::Time64(a) => a.value(row_idx),
                    BoundTime64Us::Int64(a) => a.value(row_idx),
                };
                let len_pos = out.len();
                out.put_i32(0);
                encode_time_text_into(raw, out)?;
                let flen = out.len() - len_pos - 4;
                let flen_i32 = check_field_len(flen, max_field_bytes)?;
                out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
                Ok(flen)
            }
            BoundColumnKind::Time64Ns(arr) => {
                let ns = arr.value(row_idx);
                if ns % 1_000 != 0 {
                    return Err(PgCodecError::Data(format!(
                        "refusing sub-microsecond truncation for Arrow Time64(Nanosecond) value {ns} (ns % 1000 != 0)"
                    )));
                }
                let len_pos = out.len();
                out.put_i32(0);
                encode_time_text_into(ns / 1_000, out)?;
                let flen = out.len() - len_pos - 4;
                let flen_i32 = check_field_len(flen, max_field_bytes)?;
                out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
                Ok(flen)
            }
            BoundColumnKind::TimestampSec(arr, is_tz) => write_timestamp_tick_text(
                arr.value(row_idx),
                TimeUnit::Second,
                *is_tz,
                max_field_bytes,
                out,
            ),
            BoundColumnKind::TimestampMs(arr, is_tz) => write_timestamp_tick_text(
                arr.value(row_idx),
                TimeUnit::Millisecond,
                *is_tz,
                max_field_bytes,
                out,
            ),
            BoundColumnKind::TimestampUs(arr, is_tz) => write_timestamp_tick_text(
                arr.value(row_idx),
                TimeUnit::Microsecond,
                *is_tz,
                max_field_bytes,
                out,
            ),
            BoundColumnKind::TimestampNs(arr, is_tz) => write_timestamp_tick_text(
                arr.value(row_idx),
                TimeUnit::Nanosecond,
                *is_tz,
                max_field_bytes,
                out,
            ),
            BoundColumnKind::IntervalYearMonth(arr) => {
                write_interval_text(arr.value(row_idx), 0, 0, max_field_bytes, out)
            }
            BoundColumnKind::IntervalDayTime(arr) => {
                let v = arr.value(row_idx);
                write_interval_text(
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
                    return Err(PgCodecError::Data(format!(
                        "refusing sub-microsecond truncation for Arrow Interval(MonthDayNano) nanoseconds {}",
                        v.nanoseconds
                    )));
                }
                write_interval_text(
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
                    PgCodecError::Data(format!("Arrow Duration(Second) {raw} overflows i64us"))
                })?;
                write_interval_text(0, 0, micros, max_field_bytes, out)
            }
            BoundColumnKind::DurationMs(arr) => {
                let raw = arr.value(row_idx);
                let micros = raw.checked_mul(1_000).ok_or_else(|| {
                    PgCodecError::Data(format!("Arrow Duration(Millisecond) {raw} overflows i64us"))
                })?;
                write_interval_text(0, 0, micros, max_field_bytes, out)
            }
            BoundColumnKind::DurationUs(arr) => {
                write_interval_text(0, 0, arr.value(row_idx), max_field_bytes, out)
            }
            BoundColumnKind::DurationNs(arr) => {
                let ns = arr.value(row_idx);
                if ns % 1_000 != 0 {
                    return Err(PgCodecError::Data(format!(
                        "refusing sub-microsecond truncation for Arrow Duration(Nanosecond) {ns}"
                    )));
                }
                write_interval_text(0, 0, ns / 1_000, max_field_bytes, out)
            }
            BoundColumnKind::PgDateStruct { kind, value, .. } => {
                if kind.is_null(row_idx) {
                    return Err(PgCodecError::Data(
                        "non-null PostgreSQL Arrow temporal struct has NULL `kind`".to_string(),
                    ));
                }
                let k = kind.value(row_idx);
                if k == 2 {
                    return Err(PgCodecError::Data(
                        "unresolved PostgreSQL temporal `wire_text` (kind = 2) cannot be encoded"
                            .to_string(),
                    ));
                }
                let days = match k {
                    -1 => PG_DATE_NEG_INF,
                    1 => PG_DATE_POS_INF,
                    0 => {
                        if value.is_null(row_idx) {
                            return Err(PgCodecError::Data(
                                "PostgreSQL Arrow `pg-date` kind=0 has NULL `value`".to_string(),
                            ));
                        }
                        let d = value.value(row_idx);
                        if !(PG_DATE_MIN_FINITE..=PG_DATE_MAX_FINITE).contains(&d) {
                            return Err(PgCodecError::Data(format!(
                                "PostgreSQL Arrow `pg-date` finite value {d} is out of range"
                            )));
                        }
                        d
                    }
                    other => {
                        return Err(PgCodecError::Data(format!(
                            "invalid PostgreSQL Arrow temporal `kind` {other}"
                        )));
                    }
                };
                let len_pos = out.len();
                out.put_i32(0);
                encode_date_text_into(days, out)?;
                let flen = out.len() - len_pos - 4;
                let flen_i32 = check_field_len(flen, max_field_bytes)?;
                out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
                Ok(flen)
            }
            BoundColumnKind::PgTimestampStruct {
                kind, value, is_tz, ..
            } => {
                if kind.is_null(row_idx) {
                    return Err(PgCodecError::Data(
                        "non-null PostgreSQL Arrow temporal struct has NULL `kind`".to_string(),
                    ));
                }
                let k = kind.value(row_idx);
                if k == 2 {
                    return Err(PgCodecError::Data(
                        "unresolved PostgreSQL temporal `wire_text` (kind = 2) cannot be encoded"
                            .to_string(),
                    ));
                }
                let us = match k {
                    -1 => PG_TS_NEG_INF,
                    1 => PG_TS_POS_INF,
                    0 => {
                        if value.is_null(row_idx) {
                            return Err(PgCodecError::Data(
                                "PostgreSQL Arrow timestamp kind=0 has NULL `value`".to_string(),
                            ));
                        }
                        let v = value.value(row_idx);
                        if !(PG_TS_MIN_FINITE..=PG_TS_MAX_FINITE).contains(&v) {
                            return Err(PgCodecError::Data(format!(
                                "PostgreSQL Arrow timestamp finite value {v} is out of range"
                            )));
                        }
                        v
                    }
                    other => {
                        return Err(PgCodecError::Data(format!(
                            "invalid PostgreSQL Arrow temporal `kind` {other}"
                        )));
                    }
                };
                let len_pos = out.len();
                out.put_i32(0);
                encode_timestamp_text_into(us, *is_tz, out)?;
                let flen = out.len() - len_pos - 4;
                let flen_i32 = check_field_len(flen, max_field_bytes)?;
                out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
                Ok(flen)
            }
            BoundColumnKind::PgIntervalStruct {
                months,
                days,
                micros,
                ..
            } => {
                if months.is_null(row_idx) || days.is_null(row_idx) || micros.is_null(row_idx) {
                    return Err(PgCodecError::Data(
                        "non-null PostgreSQL Arrow `pg-interval` struct contains NULL component"
                            .to_string(),
                    ));
                }
                write_interval_text(
                    months.value(row_idx),
                    days.value(row_idx),
                    micros.value(row_idx),
                    max_field_bytes,
                    out,
                )
            }
            BoundColumnKind::PgBitStringStruct {
                bytes, bit_length, ..
            } => {
                if bytes.is_null(row_idx) || bit_length.is_null(row_idx) {
                    return Err(PgCodecError::Data(
                        "non-null PostgreSQL Arrow `pg-bits` struct contains NULL component"
                            .to_string(),
                    ));
                }
                let raw_bytes = bytes.value(row_idx);
                let bit_len = validate_pg_bitstring(raw_bytes, bit_length.value(row_idx))?;
                let flen_i32 = check_field_len(bit_len, max_field_bytes)?;
                out.reserve(4 + bit_len);
                out.put_i32(flen_i32);
                for idx in 0..bit_len {
                    let bit = (raw_bytes[idx / 8] >> (7 - (idx % 8))) & 1;
                    out.put_u8(if bit == 1 { b'1' } else { b'0' });
                }
                Ok(bit_len)
            }
            BoundColumnKind::List {
                list,
                element_oid,
                element,
            } => {
                let offs = list.value_offsets();
                let start = usize::try_from(offs[row_idx]).map_err(|_| {
                    PgCodecError::Data("negative Arrow ListArray offset".to_string())
                })?;
                let end = usize::try_from(offs[row_idx + 1]).map_err(|_| {
                    PgCodecError::Data("negative Arrow ListArray offset".to_string())
                })?;
                encode_list_range_text(
                    start,
                    end,
                    *element_oid,
                    element,
                    max_field_bytes,
                    field_ctx,
                    catalog,
                    out,
                )
            }
            BoundColumnKind::LargeList {
                list,
                element_oid,
                element,
            } => {
                let offs = list.value_offsets();
                let start = usize::try_from(offs[row_idx]).map_err(|_| {
                    PgCodecError::Data("invalid Arrow LargeListArray offset".to_string())
                })?;
                let end = usize::try_from(offs[row_idx + 1]).map_err(|_| {
                    PgCodecError::Data("invalid Arrow LargeListArray offset".to_string())
                })?;
                encode_list_range_text(
                    start,
                    end,
                    *element_oid,
                    element,
                    max_field_bytes,
                    field_ctx,
                    catalog,
                    out,
                )
            }
            BoundColumnKind::FixedSizeList {
                step,
                element_oid,
                element,
                ..
            } => {
                let start = row_idx.checked_mul(*step).ok_or_else(|| {
                    PgCodecError::Data("FixedSizeListArray offset overflow".to_string())
                })?;
                let end = start.checked_add(*step).ok_or_else(|| {
                    PgCodecError::Data("FixedSizeListArray offset overflow".to_string())
                })?;
                encode_list_range_text(
                    start,
                    end,
                    *element_oid,
                    element,
                    max_field_bytes,
                    field_ctx,
                    catalog,
                    out,
                )
            }
            BoundColumnKind::Dictionary {
                keys,
                values_len,
                values,
            } => {
                let val_idx = keys.value_index(row_idx, *values_len)?;
                values.encode_cell_text(val_idx, max_field_bytes, field_ctx, catalog, out)
            }
            BoundColumnKind::Fallback { .. } => Err(PgCodecError::Data(
                "fallback column encoder is not supported in pure-Rust Format::Text mode"
                    .to_string(),
            )),
        }
    }
}

fn validate_pg_bitstring(raw_bytes: &[u8], bit_length: i32) -> Result<usize, PgCodecError> {
    if bit_length < 0 {
        return Err(PgCodecError::Data(format!(
            "negative `pg-bits` bit_length {bit_length}"
        )));
    }
    let bit_len = bit_length as usize;
    let expected_bytes = bit_len.div_ceil(8);
    if raw_bytes.len() != expected_bytes {
        return Err(PgCodecError::Data(format!(
            "`pg-bits` bytes length {} does not match bit_length {bit_length} ({expected_bytes} bytes)",
            raw_bytes.len()
        )));
    }
    let rem = bit_len % 8;
    if rem != 0
        && let Some(&last) = raw_bytes.last()
        && (last & ((1u8 << (8 - rem)) - 1)) != 0
    {
        return Err(PgCodecError::Data(
            "`pg-bits` payload contains non-zero trailing padding bits".to_string(),
        ));
    }
    Ok(bit_len)
}

#[allow(
    clippy::too_many_arguments,
    reason = "internal list binary helper threads encoder limits, context, catalog, output buffer, and fallback closure"
)]
fn encode_list_range_binary<F, E, CB>(
    start: usize,
    end: usize,
    element_oid: u32,
    element: &BoundColumnEncoder<'_, F>,
    max_field_bytes: usize,
    field_ctx: &CodecContext,
    catalog: &TypeCatalog,
    out: &mut BytesMut,
    fallback: &mut CB,
) -> Result<usize, E>
where
    E: From<PgCodecError>,
    CB: FnMut(&F, usize, &mut BytesMut) -> Result<bool, E>,
{
    if end < start {
        return Err(PgCodecError::Data("non-monotonic Arrow ListArray offsets".to_string()).into());
    }
    let len_pos = out.len();
    out.put_i32(0);
    let count = end - start;
    if count == 0 {
        out.put_i32(0);
        out.put_i32(0);
        out.put_u32(element_oid);
    } else {
        let count_i32 = i32::try_from(count).map_err(|_| {
            PgCodecError::Data(format!("PostgreSQL array length {count} exceeds i32::MAX"))
        })?;
        out.put_i32(1);
        let flags_pos = out.len();
        out.put_i32(0);
        out.put_u32(element_oid);
        out.put_i32(count_i32);
        out.put_i32(1);
        let mut has_null = false;
        let null_marker = (-1i32).to_be_bytes();
        for idx in start..end {
            let cell_pos = out.len();
            element.encode_cell_binary(idx, max_field_bytes, field_ctx, catalog, out, fallback)?;
            if out.len() >= cell_pos + 4 && out[cell_pos..cell_pos + 4] == null_marker {
                has_null = true;
            }
            let cur_len = out.len() - len_pos - 4;
            if cur_len > max_field_bytes {
                return Err(PgCodecError::Data(format!(
                    "encoded COPY field length {cur_len} exceeds max_field_bytes {max_field_bytes}"
                ))
                .into());
            }
        }
        if has_null {
            out[flags_pos..flags_pos + 4].copy_from_slice(&1i32.to_be_bytes());
        }
    }
    let flen = out.len() - len_pos - 4;
    let flen_i32 = check_field_len(flen, max_field_bytes)?;
    out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
    Ok(flen)
}

#[allow(
    clippy::too_many_arguments,
    reason = "internal list text helper threads encoder limits, context, catalog, and output buffer"
)]
fn encode_list_range_text<F>(
    start: usize,
    end: usize,
    element_oid: u32,
    element: &BoundColumnEncoder<'_, F>,
    max_field_bytes: usize,
    field_ctx: &CodecContext,
    catalog: &TypeCatalog,
    out: &mut BytesMut,
) -> Result<usize, PgCodecError> {
    if end < start {
        return Err(PgCodecError::Data(
            "non-monotonic Arrow ListArray offsets".to_string(),
        ));
    }
    let delimiter = catalog
        .type_info(element_oid)
        .map_or(b',', |ti| ti.delimiter);
    let len_pos = out.len();
    out.put_i32(0);
    out.put_u8(b'{');
    let mut scratch = BytesMut::new();
    let null_marker = (-1i32).to_be_bytes();
    for idx in start..end {
        if idx > start {
            out.put_u8(delimiter);
        }
        if matches!(element.kind, BoundColumnKind::Null)
            || (element.has_nulls && element.is_null_at(idx))
        {
            out.put_slice(b"NULL");
        } else {
            scratch.clear();
            let _ =
                element.encode_cell_text(idx, max_field_bytes, field_ctx, catalog, &mut scratch)?;
            if scratch.len() == 4 && scratch[..4] == null_marker {
                out.put_slice(b"NULL");
            } else if scratch.len() >= 4 {
                append_pg_array_text_elem(&scratch[4..], delimiter, out);
            }
        }
        let cur_len = out.len() - len_pos - 4;
        if cur_len > max_field_bytes {
            return Err(PgCodecError::Data(format!(
                "encoded COPY field length {cur_len} exceeds max_field_bytes {max_field_bytes}"
            )));
        }
    }
    out.put_u8(b'}');
    let flen = out.len() - len_pos - 4;
    let flen_i32 = check_field_len(flen, max_field_bytes)?;
    out[len_pos..len_pos + 4].copy_from_slice(&flen_i32.to_be_bytes());
    Ok(flen)
}

impl<'a> BoundColumnEncoder<'a, ()> {
    /// Bind a standalone Arrow [`Field`] and [`Array`] for PostgreSQL binary or text encoding.
    pub fn from_arrow_array(field: &Field, array: &'a dyn Array) -> Result<Self, PgCodecError> {
        let desc = arrow_field_to_pg_type(field)?;
        let spec = match field.data_type() {
            DataType::Null => BoundColumnSpec::Null,
            DataType::Boolean => {
                BoundColumnSpec::Bool(downcast_array::<BooleanArray>(array, "BooleanArray")?)
            }
            DataType::Int8 => BoundColumnSpec::Int8(
                downcast_array::<Int8Array>(array, "Int8Array")?,
                IntTargetKind::Int2,
            ),
            DataType::Int16 => BoundColumnSpec::Int16(
                downcast_array::<Int16Array>(array, "Int16Array")?,
                IntTargetKind::Int2,
            ),
            DataType::Int32 => BoundColumnSpec::Int32(
                downcast_array::<Int32Array>(array, "Int32Array")?,
                IntTargetKind::Int4,
            ),
            DataType::Int64 => {
                let arr = downcast_array::<Int64Array>(array, "Int64Array")?;
                if desc.oid == TIME_OID {
                    BoundColumnSpec::Time64UsInt64(arr)
                } else {
                    BoundColumnSpec::Int64(arr, IntTargetKind::Int8)
                }
            }
            DataType::UInt8 => BoundColumnSpec::UInt8(
                downcast_array::<UInt8Array>(array, "UInt8Array")?,
                IntTargetKind::Int2,
            ),
            DataType::UInt16 => BoundColumnSpec::UInt16(
                downcast_array::<UInt16Array>(array, "UInt16Array")?,
                IntTargetKind::Int4,
            ),
            DataType::UInt32 => {
                let target = if matches!(desc.oid, OID_OID | XID_OID | CID_OID | REGPROC_OID) {
                    IntTargetKind::OidU32
                } else {
                    IntTargetKind::Int8
                };
                BoundColumnSpec::UInt32(
                    downcast_array::<UInt32Array>(array, "UInt32Array")?,
                    target,
                )
            }
            DataType::UInt64 => BoundColumnSpec::UInt64(
                downcast_array::<UInt64Array>(array, "UInt64Array")?,
                IntTargetKind::Numeric,
            ),
            DataType::Float16 => BoundColumnSpec::Float16(
                downcast_array::<Float16Array>(array, "Float16Array")?,
                FloatTargetKind::Float4,
            ),
            DataType::Float32 => BoundColumnSpec::Float32(
                downcast_array::<Float32Array>(array, "Float32Array")?,
                FloatTargetKind::Float4,
            ),
            DataType::Float64 => BoundColumnSpec::Float64(
                downcast_array::<Float64Array>(array, "Float64Array")?,
                FloatTargetKind::Float8,
            ),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                let (target, is_jsonb) = match desc.oid {
                    JSON_OID => (StringTargetKind::Json, false),
                    JSONB_OID => (StringTargetKind::Json, true),
                    NUMERIC_OID => (StringTargetKind::NumericDecimal, false),
                    _ => (StringTargetKind::Text, false),
                };
                match field.data_type() {
                    DataType::Utf8 => BoundColumnSpec::Utf8(
                        downcast_array::<StringArray>(array, "StringArray")?,
                        target,
                        is_jsonb,
                    ),
                    DataType::LargeUtf8 => BoundColumnSpec::LargeUtf8(
                        downcast_array::<LargeStringArray>(array, "LargeStringArray")?,
                        target,
                        is_jsonb,
                    ),
                    DataType::Utf8View => BoundColumnSpec::Utf8View(
                        downcast_array::<StringViewArray>(array, "StringViewArray")?,
                        target,
                        is_jsonb,
                    ),
                    _ => unreachable!(),
                }
            }
            DataType::Binary => {
                BoundColumnSpec::Binary(downcast_array::<BinaryArray>(array, "BinaryArray")?)
            }
            DataType::LargeBinary => BoundColumnSpec::LargeBinary(downcast_array::<
                LargeBinaryArray,
            >(
                array, "LargeBinaryArray"
            )?),
            DataType::BinaryView => BoundColumnSpec::BinaryView(downcast_array::<BinaryViewArray>(
                array,
                "BinaryViewArray",
            )?),
            DataType::FixedSizeBinary(size) => {
                let expected_size = usize::try_from(*size).map_err(|_| {
                    PgCodecError::Data(format!("negative Arrow FixedSizeBinary size {size}"))
                })?;
                let target = if desc.oid == UUID_OID {
                    BinaryTargetKind::Uuid
                } else {
                    BinaryTargetKind::Bytea
                };
                BoundColumnSpec::FixedSizeBinary(
                    downcast_array::<FixedSizeBinaryArray>(array, "FixedSizeBinaryArray")?,
                    expected_size,
                    target,
                )
            }
            DataType::Decimal128(precision, scale) => BoundColumnSpec::Decimal128(
                downcast_array::<Decimal128Array>(array, "Decimal128Array")?,
                *precision,
                *scale,
            ),
            DataType::Decimal256(precision, scale) => BoundColumnSpec::Decimal256(
                downcast_array::<Decimal256Array>(array, "Decimal256Array")?,
                *precision,
                *scale,
            ),
            DataType::Date32 => {
                BoundColumnSpec::Date32(downcast_array::<Date32Array>(array, "Date32Array")?)
            }
            DataType::Date64 => {
                BoundColumnSpec::Date64(downcast_array::<Date64Array>(array, "Date64Array")?)
            }
            DataType::Time32(TimeUnit::Second) => {
                BoundColumnSpec::Time32Sec(downcast_array::<Time32SecondArray>(
                    array,
                    "Time32SecondArray",
                )?)
            }
            DataType::Time32(TimeUnit::Millisecond) => {
                BoundColumnSpec::Time32Ms(downcast_array::<Time32MillisecondArray>(
                    array,
                    "Time32MillisecondArray",
                )?)
            }
            DataType::Time64(TimeUnit::Microsecond) => {
                BoundColumnSpec::Time64Us(downcast_array::<Time64MicrosecondArray>(
                    array,
                    "Time64MicrosecondArray",
                )?)
            }
            DataType::Time64(TimeUnit::Nanosecond) => {
                BoundColumnSpec::Time64Ns(downcast_array::<Time64NanosecondArray>(
                    array,
                    "Time64NanosecondArray",
                )?)
            }
            DataType::Timestamp(unit, tz) => {
                let is_tz = tz.is_some();
                match unit {
                    TimeUnit::Second => BoundColumnSpec::TimestampSec(
                        downcast_array::<TimestampSecondArray>(array, "TimestampSecondArray")?,
                        is_tz,
                    ),
                    TimeUnit::Millisecond => BoundColumnSpec::TimestampMs(
                        downcast_array::<TimestampMillisecondArray>(
                            array,
                            "TimestampMillisecondArray",
                        )?,
                        is_tz,
                    ),
                    TimeUnit::Microsecond => BoundColumnSpec::TimestampUs(
                        downcast_array::<TimestampMicrosecondArray>(
                            array,
                            "TimestampMicrosecondArray",
                        )?,
                        is_tz,
                    ),
                    TimeUnit::Nanosecond => BoundColumnSpec::TimestampNs(
                        downcast_array::<TimestampNanosecondArray>(
                            array,
                            "TimestampNanosecondArray",
                        )?,
                        is_tz,
                    ),
                }
            }
            DataType::Interval(IntervalUnit::YearMonth) => BoundColumnSpec::IntervalYearMonth(
                downcast_array::<IntervalYearMonthArray>(array, "IntervalYearMonthArray")?,
            ),
            DataType::Interval(IntervalUnit::DayTime) => BoundColumnSpec::IntervalDayTime(
                downcast_array::<IntervalDayTimeArray>(array, "IntervalDayTimeArray")?,
            ),
            DataType::Interval(IntervalUnit::MonthDayNano) => {
                BoundColumnSpec::IntervalMonthDayNano(downcast_array::<IntervalMonthDayNanoArray>(
                    array,
                    "IntervalMonthDayNanoArray",
                )?)
            }
            DataType::Duration(unit) => match unit {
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
            DataType::Dictionary(key_dt, val_dt) => {
                let key_type = match key_dt.as_ref() {
                    DataType::Int8 => DictKeyType::Int8,
                    DataType::Int16 => DictKeyType::Int16,
                    DataType::Int32 => DictKeyType::Int32,
                    DataType::Int64 => DictKeyType::Int64,
                    DataType::UInt8 => DictKeyType::UInt8,
                    DataType::UInt16 => DictKeyType::UInt16,
                    DataType::UInt32 => DictKeyType::UInt32,
                    DataType::UInt64 => DictKeyType::UInt64,
                    other => {
                        return Err(PgCodecError::Data(format!(
                            "unsupported Arrow Dictionary key type {other:?}"
                        )));
                    }
                };
                let (_, vals_arr) = bind_dict_keys(array, key_type)?;
                let val_field = Field::new(field.name(), (**val_dt).clone(), field.is_nullable())
                    .with_metadata(field.metadata().clone());
                let bound_vals = Box::new(Self::from_arrow_array(&val_field, vals_arr)?);
                BoundColumnSpec::Dictionary {
                    array,
                    key_type,
                    values: bound_vals,
                }
            }
            DataType::List(elem_field) => {
                let list = downcast_array::<ListArray>(array, "ListArray")?;
                let elem_desc = arrow_field_to_pg_type(elem_field.as_ref())?;
                let bound_elem = Box::new(Self::from_arrow_array(
                    elem_field.as_ref(),
                    list.values().as_ref(),
                )?);
                BoundColumnSpec::List {
                    list,
                    element_oid: elem_desc.oid,
                    element: bound_elem,
                }
            }
            DataType::LargeList(elem_field) => {
                let list = downcast_array::<LargeListArray>(array, "LargeListArray")?;
                let elem_desc = arrow_field_to_pg_type(elem_field.as_ref())?;
                let bound_elem = Box::new(Self::from_arrow_array(
                    elem_field.as_ref(),
                    list.values().as_ref(),
                )?);
                BoundColumnSpec::LargeList {
                    list,
                    element_oid: elem_desc.oid,
                    element: bound_elem,
                }
            }
            DataType::FixedSizeList(elem_field, dim) => {
                let step = usize::try_from(*dim).map_err(|_| {
                    PgCodecError::Data(format!("negative Arrow FixedSizeList dimension {dim}"))
                })?;
                let list = downcast_array::<FixedSizeListArray>(array, "FixedSizeListArray")?;
                let elem_desc = arrow_field_to_pg_type(elem_field.as_ref())?;
                let bound_elem = Box::new(Self::from_arrow_array(
                    elem_field.as_ref(),
                    list.values().as_ref(),
                )?);
                BoundColumnSpec::FixedSizeList {
                    list,
                    step,
                    element_oid: elem_desc.oid,
                    element: bound_elem,
                }
            }
            DataType::Struct(_) => {
                let st = downcast_array::<StructArray>(array, "StructArray")?;
                match field
                    .metadata()
                    .get(POSTGRES_FIELD_ENCODING_KEY)
                    .map(String::as_str)
                {
                    Some("pg-date") => {
                        if st.num_columns() < 2 {
                            return Err(PgCodecError::Data(format!(
                                "PostgreSQL Arrow `pg-date` struct `{}` requires at least 2 columns, got {}",
                                field.name(),
                                st.num_columns()
                            )));
                        }
                        BoundColumnSpec::PgDateStruct {
                            st,
                            kind: downcast_array::<Int8Array>(
                                st.column(0).as_ref(),
                                "Int8Array (temporal.kind)",
                            )?,
                            value: downcast_array::<Int32Array>(
                                st.column(1).as_ref(),
                                "Int32Array (date.value)",
                            )?,
                        }
                    }
                    Some("pg-timestamp") => {
                        if st.num_columns() < 2 {
                            return Err(PgCodecError::Data(format!(
                                "PostgreSQL Arrow `pg-timestamp` struct `{}` requires at least 2 columns, got {}",
                                field.name(),
                                st.num_columns()
                            )));
                        }
                        BoundColumnSpec::PgTimestampStruct {
                            st,
                            kind: downcast_array::<Int8Array>(
                                st.column(0).as_ref(),
                                "Int8Array (temporal.kind)",
                            )?,
                            value: downcast_array::<Int64Array>(
                                st.column(1).as_ref(),
                                "Int64Array (timestamp.value)",
                            )?,
                            is_tz: false,
                        }
                    }
                    Some("pg-timestamptz") => {
                        if st.num_columns() < 2 {
                            return Err(PgCodecError::Data(format!(
                                "PostgreSQL Arrow `pg-timestamptz` struct `{}` requires at least 2 columns, got {}",
                                field.name(),
                                st.num_columns()
                            )));
                        }
                        BoundColumnSpec::PgTimestampStruct {
                            st,
                            kind: downcast_array::<Int8Array>(
                                st.column(0).as_ref(),
                                "Int8Array (temporal.kind)",
                            )?,
                            value: downcast_array::<Int64Array>(
                                st.column(1).as_ref(),
                                "Int64Array (timestamp.value)",
                            )?,
                            is_tz: true,
                        }
                    }
                    Some("pg-interval") => {
                        if st.num_columns() < 3 {
                            return Err(PgCodecError::Data(format!(
                                "PostgreSQL Arrow `pg-interval` struct `{}` requires at least 3 columns, got {}",
                                field.name(),
                                st.num_columns()
                            )));
                        }
                        BoundColumnSpec::PgIntervalStruct {
                            st,
                            months: downcast_array::<Int32Array>(
                                st.column(0).as_ref(),
                                "Int32Array (months)",
                            )?,
                            days: downcast_array::<Int32Array>(
                                st.column(1).as_ref(),
                                "Int32Array (days)",
                            )?,
                            micros: downcast_array::<Int64Array>(
                                st.column(2).as_ref(),
                                "Int64Array (microseconds)",
                            )?,
                        }
                    }
                    Some("pg-bits") => {
                        if st.num_columns() < 2 {
                            return Err(PgCodecError::Data(format!(
                                "PostgreSQL Arrow `pg-bits` struct `{}` requires at least 2 columns, got {}",
                                field.name(),
                                st.num_columns()
                            )));
                        }
                        BoundColumnSpec::PgBitStringStruct {
                            st,
                            bytes: downcast_array::<BinaryArray>(
                                st.column(0).as_ref(),
                                "BinaryArray (bytes)",
                            )?,
                            bit_length: downcast_array::<Int32Array>(
                                st.column(1).as_ref(),
                                "Int32Array (bit_length)",
                            )?,
                        }
                    }
                    _ => {
                        return Err(PgCodecError::Data(format!(
                            "unsupported Arrow Struct field `{}` for PostgreSQL wire encoding",
                            field.name()
                        )));
                    }
                }
            }
            other => {
                return Err(PgCodecError::Data(format!(
                    "unsupported Arrow DataType {other:?} on field `{}` for PostgreSQL wire encoding",
                    field.name()
                )));
            }
        };
        Self::from_spec(spec)
    }
}

impl<'a, F> BoundBatchEncoder<'a, F> {
    /// Construct a [`BoundBatchEncoder`] from pre-bound columns and a row count.
    pub fn new(
        columns: Vec<BoundColumnEncoder<'a, F>>,
        num_rows: usize,
    ) -> Result<Self, PgCodecError> {
        let col_count_i16 = i16::try_from(columns.len()).map_err(|_| {
            PgCodecError::Data(format!(
                "COPY FROM Arrow column count {} exceeds i16::MAX",
                columns.len()
            ))
        })?;
        Ok(Self {
            columns,
            col_count_i16,
            num_rows,
        })
    }

    /// Return the number of rows in the bound `RecordBatch`.
    #[inline]
    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    /// Return the number of columns in the bound `RecordBatch`.
    #[inline]
    pub fn num_columns(&self) -> usize {
        self.columns.len()
    }

    /// Encode row `row_idx` as a PostgreSQL binary `COPY` tuple (`[i16 col_count]` followed by
    /// length-prefixed binary fields) using `fallback` for driver-specific fallback columns.
    ///
    /// On error, `out` is truncated back to its pre-row length.
    #[allow(
        clippy::too_many_arguments,
        reason = "hot-path row encoder keeps limits, context, catalog, output buffer, and fallback closure explicit"
    )]
    #[inline]
    pub fn encode_row_into_with_fallback<E, CB>(
        &self,
        row_idx: usize,
        max_field_bytes: usize,
        max_row_bytes: usize,
        field_ctx: &CodecContext,
        catalog: &TypeCatalog,
        out: &mut BytesMut,
        mut fallback: CB,
    ) -> Result<(), E>
    where
        E: From<PgCodecError>,
        CB: FnMut(&F, usize, &mut BytesMut) -> Result<bool, E>,
    {
        if row_idx >= self.num_rows {
            return Err(PgCodecError::Data(format!(
                "row_idx {row_idx} out of bounds for RecordBatch with {} rows",
                self.num_rows
            ))
            .into());
        }
        let saved_len = out.len();
        out.put_i16(self.col_count_i16);
        let mut row_payload_bytes = 0usize;
        for col in &self.columns {
            let flen = match col.encode_cell_binary(
                row_idx,
                max_field_bytes,
                field_ctx,
                catalog,
                out,
                &mut fallback,
            ) {
                Ok(n) => n,
                Err(err) => {
                    out.truncate(saved_len);
                    return Err(err);
                }
            };
            let Some(next_total) = row_payload_bytes.checked_add(flen) else {
                out.truncate(saved_len);
                return Err(PgCodecError::Data(
                    "encoded COPY row payload size overflowed".to_string(),
                )
                .into());
            };
            row_payload_bytes = next_total;
            if row_payload_bytes > max_row_bytes {
                out.truncate(saved_len);
                return Err(PgCodecError::Data(format!(
                    "encoded COPY row payload {row_payload_bytes} exceeds max_row_bytes {max_row_bytes}"
                ))
                .into());
            }
        }
        Ok(())
    }

    /// Encode row `row_idx` as a PostgreSQL binary `COPY` tuple without custom fallback columns.
    #[inline]
    pub fn encode_row_into(
        &self,
        row_idx: usize,
        max_field_bytes: usize,
        max_row_bytes: usize,
        field_ctx: &CodecContext,
        catalog: &TypeCatalog,
        out: &mut BytesMut,
    ) -> Result<(), PgCodecError> {
        self.encode_row_into_with_fallback(
            row_idx,
            max_field_bytes,
            max_row_bytes,
            field_ctx,
            catalog,
            out,
            |_, _, _| {
                Err(PgCodecError::Data(
                    "column requires custom fallback encoder".to_string(),
                ))
            },
        )
    }
}

impl<'a> BoundBatchEncoder<'a, ()> {
    /// Bind an Arrow [`RecordBatch`] once for zero-allocation binary `COPY` tuple encoding.
    pub fn from_record_batch(batch: &'a RecordBatch) -> Result<Self, PgCodecError> {
        let schema = batch.schema_ref();
        let mut columns = Vec::with_capacity(batch.num_columns());
        for (idx, field) in schema.fields().iter().enumerate() {
            columns.push(BoundColumnEncoder::from_arrow_array(
                field.as_ref(),
                batch.column(idx).as_ref(),
            )?);
        }
        Self::new(columns, batch.num_rows())
    }
}

impl<'a> BoundTextBatchEncoder<'a> {
    /// Bind an Arrow [`RecordBatch`] once for zero-allocation PostgreSQL `Format::Text` encoding.
    pub fn from_record_batch(batch: &'a RecordBatch) -> Result<Self, PgCodecError> {
        let schema = batch.schema_ref();
        let mut columns = Vec::with_capacity(batch.num_columns());
        for (idx, field) in schema.fields().iter().enumerate() {
            columns.push(BoundColumnEncoder::from_arrow_array(
                field.as_ref(),
                batch.column(idx).as_ref(),
            )?);
        }
        let col_count_i16 = i16::try_from(columns.len()).map_err(|_| {
            PgCodecError::Data(format!(
                "Arrow RecordBatch column count {} exceeds i16::MAX",
                columns.len()
            ))
        })?;
        Ok(Self {
            columns,
            col_count_i16,
            num_rows: batch.num_rows(),
        })
    }

    /// Return the number of rows in the bound `RecordBatch`.
    #[inline]
    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    /// Return the number of columns in the bound `RecordBatch`.
    #[inline]
    pub fn num_columns(&self) -> usize {
        self.columns.len()
    }

    /// Encode row `row_idx` as a length-prefixed PostgreSQL `Format::Text` tuple body
    /// (`[i16 col_count]` followed by `[i32 len | -1][text bytes]`), truncating `out` on error.
    #[inline]
    pub fn encode_row_into(
        &self,
        row_idx: usize,
        max_field_bytes: usize,
        max_row_bytes: usize,
        field_ctx: &CodecContext,
        catalog: &TypeCatalog,
        out: &mut BytesMut,
    ) -> Result<(), PgCodecError> {
        if row_idx >= self.num_rows {
            return Err(PgCodecError::Data(format!(
                "row_idx {row_idx} out of bounds for RecordBatch with {} rows",
                self.num_rows
            )));
        }
        let saved_len = out.len();
        out.put_i16(self.col_count_i16);
        let mut row_payload_bytes = 0usize;
        for col in &self.columns {
            let flen = match col.encode_cell_text(row_idx, max_field_bytes, field_ctx, catalog, out)
            {
                Ok(n) => n,
                Err(err) => {
                    out.truncate(saved_len);
                    return Err(err);
                }
            };
            let Some(next_total) = row_payload_bytes.checked_add(flen) else {
                out.truncate(saved_len);
                return Err(PgCodecError::Data(
                    "encoded text row payload size overflowed".to_string(),
                ));
            };
            row_payload_bytes = next_total;
            if row_payload_bytes > max_row_bytes {
                out.truncate(saved_len);
                return Err(PgCodecError::Data(format!(
                    "encoded text row payload {row_payload_bytes} exceeds max_row_bytes {max_row_bytes}"
                )));
            }
        }
        Ok(())
    }

    /// Encode row `row_idx` as a complete PGWire `DataRow` (`b'D'`) frame using `Format::Text`,
    /// truncating `out` back to its pre-row mark on failure.
    #[inline]
    pub fn encode_data_row_into(
        &self,
        row_idx: usize,
        max_field_bytes: usize,
        max_row_bytes: usize,
        field_ctx: &CodecContext,
        catalog: &TypeCatalog,
        out: &mut BytesMut,
    ) -> Result<(), PgCodecError> {
        let saved_len = out.len();
        out.put_u8(b'D');
        let frame_len_pos = out.len();
        out.put_i32(0);
        if let Err(err) = self.encode_row_into(
            row_idx,
            max_field_bytes,
            max_row_bytes,
            field_ctx,
            catalog,
            out,
        ) {
            out.truncate(saved_len);
            return Err(err);
        }
        let frame_len = out.len() - frame_len_pos;
        let Ok(frame_len_i32) = i32::try_from(frame_len) else {
            out.truncate(saved_len);
            return Err(PgCodecError::Protocol(format!(
                "encoded DataRow frame length {frame_len} exceeds i32::MAX"
            )));
        };
        out[frame_len_pos..frame_len_pos + 4].copy_from_slice(&frame_len_i32.to_be_bytes());
        Ok(())
    }
}

impl<'a> PgDataRowEncoder<'a> {
    /// Bind an Arrow [`RecordBatch`] once alongside PGWire per-column result formats.
    ///
    /// Follows PostgreSQL `Bind` message format-code semantics:
    /// - Empty `column_formats`: all columns default to [`Format::Text`].
    /// - Single-element `column_formats`: that format applies to every column.
    /// - `column_formats.len() == batch.num_columns()`: explicit per-column formats (including mixed
    ///   [`Format::Binary`] and [`Format::Text`] columns on the same portal).
    pub fn from_record_batch(
        batch: &'a RecordBatch,
        column_formats: &[Format],
    ) -> Result<Self, PgCodecError> {
        let num_cols = batch.num_columns();
        let resolved_formats = if column_formats.is_empty() {
            vec![Format::Text; num_cols]
        } else if column_formats.len() == 1 {
            vec![column_formats[0]; num_cols]
        } else if column_formats.len() == num_cols {
            column_formats.to_vec()
        } else {
            return Err(PgCodecError::Protocol(format!(
                "column_formats length {} does not match RecordBatch column count {num_cols}",
                column_formats.len()
            )));
        };

        let schema = batch.schema_ref();
        let mut columns = Vec::with_capacity(num_cols);
        for (idx, field) in schema.fields().iter().enumerate() {
            columns.push(BoundColumnEncoder::from_arrow_array(
                field.as_ref(),
                batch.column(idx).as_ref(),
            )?);
        }
        let col_count_i16 = i16::try_from(num_cols).map_err(|_| {
            PgCodecError::Data(format!(
                "Arrow RecordBatch column count {num_cols} exceeds i16::MAX"
            ))
        })?;
        Ok(Self {
            columns,
            column_formats: resolved_formats,
            col_count_i16,
            num_rows: batch.num_rows(),
        })
    }

    /// Return the number of rows in the bound `RecordBatch`.
    #[inline]
    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    /// Return the number of columns in the bound `RecordBatch`.
    #[inline]
    pub fn num_columns(&self) -> usize {
        self.columns.len()
    }

    /// Return the resolved per-column wire formats for this encoder.
    #[inline]
    pub fn column_formats(&self) -> &[Format] {
        &self.column_formats
    }

    /// Encode row `row_idx` body (`[i16 col_count]` + per-column Binary or Text cells) directly
    /// into `out`, truncating `out` back to its pre-row mark on failure.
    #[inline]
    pub fn encode_row_body_into(
        &self,
        row_idx: usize,
        max_field_bytes: usize,
        max_row_bytes: usize,
        ctx: &CodecContext,
        catalog: &TypeCatalog,
        out: &mut BytesMut,
    ) -> Result<(), PgCodecError> {
        if row_idx >= self.num_rows {
            return Err(PgCodecError::Data(format!(
                "row_idx {row_idx} out of bounds for RecordBatch with {} rows",
                self.num_rows
            )));
        }
        let saved_len = out.len();
        out.put_i16(self.col_count_i16);
        let mut row_payload_bytes = 0usize;
        let mut no_fallback = |_: &(), _: usize, _: &mut BytesMut| -> Result<bool, PgCodecError> {
            Err(PgCodecError::Data(
                "column requires custom fallback encoder".to_string(),
            ))
        };
        for (col, &fmt) in self.columns.iter().zip(self.column_formats.iter()) {
            let flen_res = match fmt {
                Format::Binary => col.encode_cell_binary(
                    row_idx,
                    max_field_bytes,
                    ctx,
                    catalog,
                    out,
                    &mut no_fallback,
                ),
                Format::Text => col.encode_cell_text(row_idx, max_field_bytes, ctx, catalog, out),
            };
            let flen = match flen_res {
                Ok(n) => n,
                Err(err) => {
                    out.truncate(saved_len);
                    return Err(err);
                }
            };
            let Some(next_total) = row_payload_bytes.checked_add(flen) else {
                out.truncate(saved_len);
                return Err(PgCodecError::Data(
                    "encoded DataRow payload size overflowed".to_string(),
                ));
            };
            row_payload_bytes = next_total;
            if row_payload_bytes > max_row_bytes {
                out.truncate(saved_len);
                return Err(PgCodecError::Data(format!(
                    "encoded DataRow payload {row_payload_bytes} exceeds max_row_bytes {max_row_bytes}"
                )));
            }
        }
        Ok(())
    }

    /// Encode row `row_idx` as a complete PGWire `DataRow` (`b'D'`) message frame directly into
    /// `out` supporting all-Text, all-Binary, and mixed per-column formats on the same portal.
    ///
    /// On any encoding error or limit breach, `out` is truncated back to its pre-row length.
    #[inline]
    pub fn encode_data_row_into(
        &self,
        row_idx: usize,
        max_field_bytes: usize,
        max_row_bytes: usize,
        ctx: &CodecContext,
        catalog: &TypeCatalog,
        out: &mut BytesMut,
    ) -> Result<(), PgCodecError> {
        let saved_len = out.len();
        out.put_u8(b'D');
        let frame_len_pos = out.len();
        out.put_i32(0);
        if let Err(err) =
            self.encode_row_body_into(row_idx, max_field_bytes, max_row_bytes, ctx, catalog, out)
        {
            out.truncate(saved_len);
            return Err(err);
        }
        let frame_len = out.len() - frame_len_pos;
        let Ok(frame_len_i32) = i32::try_from(frame_len) else {
            out.truncate(saved_len);
            return Err(PgCodecError::Protocol(format!(
                "encoded DataRow frame length {frame_len} exceeds i32::MAX"
            )));
        };
        out[frame_len_pos..frame_len_pos + 4].copy_from_slice(&frame_len_i32.to_be_bytes());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::{
        BinaryArray, BooleanArray, Date32Array, Decimal128Array, DictionaryArray,
        FixedSizeBinaryArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
        IntervalDayTimeArray, ListArray, StringArray, Time64MicrosecondArray,
        TimestampMicrosecondArray, TimestampNanosecondArray, types::Int32Type,
    };
    use arrow_buffer::{IntervalDayTime, OffsetBuffer};
    use arrow_schema::{DataType, Field, IntervalUnit, Schema, TimeUnit};

    use super::*;
    use crate::postgres::oids::{INT4_ARRAY_OID, TEXT_ARRAY_OID};
    use crate::postgres::types::BUILTIN_CATALOG;

    fn parse_data_row_cells(frame: &[u8]) -> Vec<Option<&[u8]>> {
        assert_eq!(frame[0], b'D');
        let msg_len = i32::from_be_bytes([frame[1], frame[2], frame[3], frame[4]]) as usize;
        assert_eq!(frame.len(), 1 + msg_len);
        let col_count = i16::from_be_bytes([frame[5], frame[6]]) as usize;
        let mut pos = 7usize;
        let mut cells = Vec::with_capacity(col_count);
        for _ in 0..col_count {
            let len =
                i32::from_be_bytes([frame[pos], frame[pos + 1], frame[pos + 2], frame[pos + 3]]);
            pos += 4;
            if len == -1 {
                cells.push(None);
            } else {
                let ulen = len as usize;
                cells.push(Some(&frame[pos..pos + ulen]));
                pos += ulen;
            }
        }
        assert_eq!(pos, frame.len());
        cells
    }

    #[test]
    fn test_arrow_field_to_pg_type_all_types_and_bounded_varchar() {
        let f_bool = Field::new("b", DataType::Boolean, true);
        assert_eq!(
            arrow_field_to_pg_type(&f_bool).unwrap(),
            PgTypeDescriptor {
                oid: BOOL_OID,
                typlen: 1,
                typmod: -1
            }
        );

        let f_i16 = Field::new("i16", DataType::Int16, true);
        assert_eq!(
            arrow_field_to_pg_type(&f_i16).unwrap(),
            PgTypeDescriptor {
                oid: INT2_OID,
                typlen: 2,
                typmod: -1
            }
        );

        let f_i32 = Field::new("i32", DataType::Int32, true);
        assert_eq!(
            arrow_field_to_pg_type(&f_i32).unwrap(),
            PgTypeDescriptor {
                oid: INT4_OID,
                typlen: 4,
                typmod: -1
            }
        );

        let f_i64 = Field::new("i64", DataType::Int64, true);
        assert_eq!(
            arrow_field_to_pg_type(&f_i64).unwrap(),
            PgTypeDescriptor {
                oid: INT8_OID,
                typlen: 8,
                typmod: -1
            }
        );

        let f_u64 = Field::new("u64", DataType::UInt64, true);
        assert_eq!(
            arrow_field_to_pg_type(&f_u64).unwrap(),
            PgTypeDescriptor {
                oid: NUMERIC_OID,
                typlen: -1,
                typmod: -1
            }
        );

        let f_f32 = Field::new("f32", DataType::Float32, true);
        assert_eq!(
            arrow_field_to_pg_type(&f_f32).unwrap(),
            PgTypeDescriptor {
                oid: FLOAT4_OID,
                typlen: 4,
                typmod: -1
            }
        );

        let f_f64 = Field::new("f64", DataType::Float64, true);
        assert_eq!(
            arrow_field_to_pg_type(&f_f64).unwrap(),
            PgTypeDescriptor {
                oid: FLOAT8_OID,
                typlen: 8,
                typmod: -1
            }
        );

        let f_text = Field::new("t", DataType::Utf8, true);
        assert_eq!(
            arrow_field_to_pg_type(&f_text).unwrap(),
            PgTypeDescriptor {
                oid: TEXT_OID,
                typlen: -1,
                typmod: -1
            }
        );

        let mut vc_meta = HashMap::new();
        vc_meta.insert(VERTEBRA_PG_MAX_LENGTH_KEY.to_string(), "64".to_string());
        let f_varchar = Field::new("vc", DataType::Utf8, true).with_metadata(vc_meta);
        assert_eq!(
            arrow_field_to_pg_type(&f_varchar).unwrap(),
            PgTypeDescriptor {
                oid: VARCHAR_OID,
                typlen: -1,
                typmod: 68
            }
        );

        let mut generic_meta = HashMap::new();
        generic_meta.insert(GENERIC_MAX_LENGTH_KEY.to_string(), "32".to_string());
        let f_varchar2 = Field::new("vc2", DataType::LargeUtf8, true).with_metadata(generic_meta);
        assert_eq!(
            arrow_field_to_pg_type(&f_varchar2).unwrap(),
            PgTypeDescriptor {
                oid: VARCHAR_OID,
                typlen: -1,
                typmod: 36
            }
        );

        let mut bpchar_meta = HashMap::new();
        bpchar_meta.insert(POSTGRES_FIELD_OID_KEY.to_string(), BPCHAR_OID.to_string());
        bpchar_meta.insert(POSTGRES_FIELD_TYPMOD_KEY.to_string(), "14".to_string());
        let f_bpchar = Field::new("ch", DataType::Utf8, true).with_metadata(bpchar_meta);
        assert_eq!(
            arrow_field_to_pg_type(&f_bpchar).unwrap(),
            PgTypeDescriptor {
                oid: BPCHAR_OID,
                typlen: -1,
                typmod: 14
            }
        );

        let f_dec = Field::new("d", DataType::Decimal128(10, 2), true);
        assert_eq!(
            arrow_field_to_pg_type(&f_dec).unwrap(),
            PgTypeDescriptor {
                oid: NUMERIC_OID,
                typlen: -1,
                typmod: ((10 << 16) | 2) + 4
            }
        );

        let mut uuid_meta = HashMap::new();
        uuid_meta.insert(
            ARROW_EXTENSION_NAME_KEY.to_string(),
            "arrow.uuid".to_string(),
        );
        let f_uuid = Field::new("u", DataType::FixedSizeBinary(16), true).with_metadata(uuid_meta);
        assert_eq!(
            arrow_field_to_pg_type(&f_uuid).unwrap(),
            PgTypeDescriptor {
                oid: UUID_OID,
                typlen: 16,
                typmod: -1
            }
        );

        let f_ts = Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true);
        assert_eq!(
            arrow_field_to_pg_type(&f_ts).unwrap(),
            PgTypeDescriptor {
                oid: TIMESTAMP_OID,
                typlen: 8,
                typmod: -1
            }
        );

        let f_tstz = Field::new(
            "tstz",
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            true,
        );
        assert_eq!(
            arrow_field_to_pg_type(&f_tstz).unwrap(),
            PgTypeDescriptor {
                oid: TIMESTAMPTZ_OID,
                typlen: 8,
                typmod: -1
            }
        );

        let f_list = Field::new(
            "arr",
            DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
            true,
        );
        assert_eq!(
            arrow_field_to_pg_type(&f_list).unwrap(),
            PgTypeDescriptor {
                oid: INT4_ARRAY_OID,
                typlen: -1,
                typmod: -1
            }
        );

        let f_str_list = Field::new(
            "sarr",
            DataType::LargeList(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        );
        assert_eq!(
            arrow_field_to_pg_type(&f_str_list).unwrap(),
            PgTypeDescriptor {
                oid: TEXT_ARRAY_OID,
                typlen: -1,
                typmod: -1
            }
        );

        let f_null = Field::new("n", DataType::Null, true);
        assert_eq!(
            arrow_field_to_pg_type(&f_null).unwrap(),
            PgTypeDescriptor {
                oid: UNKNOWN_OID,
                typlen: -2,
                typmod: -1
            }
        );

        for bad in ["0", "-1", "10485761", "2147483647", "notanint"] {
            let mut bad_meta = HashMap::new();
            bad_meta.insert(VERTEBRA_PG_MAX_LENGTH_KEY.to_string(), bad.to_string());
            let f_bad = Field::new("bad", DataType::Utf8, true).with_metadata(bad_meta);
            assert!(
                matches!(arrow_field_to_pg_type(&f_bad), Err(PgCodecError::Data(_))),
                "expected error for max_length={bad}"
            );
        }
    }

    fn build_multi_type_batch() -> RecordBatch {
        let mut uuid_meta = HashMap::new();
        uuid_meta.insert(
            ARROW_EXTENSION_NAME_KEY.to_string(),
            "arrow.uuid".to_string(),
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("flag", DataType::Boolean, true),
            Field::new("i16", DataType::Int16, true),
            Field::new("i32", DataType::Int32, true),
            Field::new("i64", DataType::Int64, true),
            Field::new("f32", DataType::Float32, true),
            Field::new("f64", DataType::Float64, true),
            Field::new("txt", DataType::Utf8, true),
            Field::new("bin", DataType::Binary, true),
            Field::new("uuid", DataType::FixedSizeBinary(16), true).with_metadata(uuid_meta),
            Field::new("dec", DataType::Decimal128(10, 4), true),
            Field::new("dt", DataType::Date32, true),
            Field::new("tm", DataType::Time64(TimeUnit::Microsecond), true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new(
                "tstz",
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                true,
            ),
            Field::new("iv", DataType::Interval(IntervalUnit::DayTime), true),
            Field::new(
                "dict",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
            Field::new(
                "nums",
                DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                true,
            ),
        ]));

        let uuid_bytes: [u8; 16] = [
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54,
            0x32, 0x10,
        ];
        let dict_vals = Arc::new(StringArray::from(vec!["alpha", "beta"]));
        let dict_keys = Int32Array::from(vec![Some(1), None]);
        let dict_arr = DictionaryArray::<Int32Type>::new(dict_keys, dict_vals);

        let list_vals = Arc::new(Int32Array::from(vec![Some(10), None, Some(20)]));
        let list_offsets = OffsetBuffer::new(vec![0i32, 3, 3].into());
        let list_arr = ListArray::new(
            Arc::new(Field::new("item", DataType::Int32, true)),
            list_offsets,
            list_vals,
            None,
        );

        let dec_arr = Decimal128Array::from(vec![Some(12_300i128), None])
            .with_precision_and_scale(10, 4)
            .unwrap();

        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(BooleanArray::from(vec![Some(true), None])),
                Arc::new(Int16Array::from(vec![Some(-7), None])),
                Arc::new(Int32Array::from(vec![Some(42), None])),
                Arc::new(Int64Array::from(vec![Some(-9_000_000_000), None])),
                Arc::new(Float32Array::from(vec![Some(1.5f32), Some(f32::NAN)])),
                Arc::new(Float64Array::from(vec![
                    Some(-2.25f64),
                    Some(f64::INFINITY),
                ])),
                Arc::new(StringArray::from(vec![Some("hello"), Some("")])),
                Arc::new(BinaryArray::from_opt_vec(vec![
                    Some(b"\xde\xad\xbe\xef"),
                    None,
                ])),
                Arc::new(
                    FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                        vec![Some(uuid_bytes.as_slice()), None].into_iter(),
                        16,
                    )
                    .unwrap(),
                ),
                Arc::new(dec_arr),
                Arc::new(Date32Array::from(vec![Some(10_957), None])),
                Arc::new(Time64MicrosecondArray::from(vec![
                    Some(3_723_004_500),
                    None,
                ])),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(946_684_800_000_000),
                    None,
                ])),
                Arc::new(
                    TimestampMicrosecondArray::from(vec![Some(946_684_800_000_000), None])
                        .with_timezone("UTC"),
                ),
                Arc::new(IntervalDayTimeArray::from(vec![
                    Some(IntervalDayTime::new(2, 3_500)),
                    None,
                ])),
                Arc::new(dict_arr),
                Arc::new(list_arr),
            ],
        )
        .unwrap()
    }

    #[test]
    fn test_bound_text_binary_and_mixed_data_row_encoders() {
        let batch = build_multi_type_batch();
        let ctx = CodecContext::default();

        let text_enc = BoundTextBatchEncoder::from_record_batch(&batch).unwrap();
        let mut text_frame = BytesMut::new();
        text_enc
            .encode_data_row_into(0, 65_536, 65_536, &ctx, &BUILTIN_CATALOG, &mut text_frame)
            .unwrap();
        let cells = parse_data_row_cells(&text_frame);
        assert_eq!(cells[0], Some(b"t".as_slice()));
        assert_eq!(cells[1], Some(b"-7".as_slice()));
        assert_eq!(cells[2], Some(b"42".as_slice()));
        assert_eq!(cells[3], Some(b"-9000000000".as_slice()));
        assert_eq!(cells[4], Some(b"1.5".as_slice()));
        assert_eq!(cells[5], Some(b"-2.25".as_slice()));
        assert_eq!(cells[6], Some(b"hello".as_slice()));
        assert_eq!(cells[7], Some(b"\\xdeadbeef".as_slice()));
        assert_eq!(
            cells[8],
            Some(b"01234567-89ab-cdef-fedc-ba9876543210".as_slice())
        );
        assert_eq!(cells[9], Some(b"1.2300".as_slice()));
        assert_eq!(cells[10], Some(b"2000-01-01".as_slice()));
        assert_eq!(cells[11], Some(b"01:02:03.0045".as_slice()));
        assert_eq!(cells[12], Some(b"2000-01-01 00:00:00".as_slice()));
        assert_eq!(cells[13], Some(b"2000-01-01 00:00:00+00".as_slice()));
        assert_eq!(cells[14], Some(b"P2DT3.5S".as_slice()));
        assert_eq!(cells[15], Some(b"beta".as_slice()));
        assert_eq!(cells[16], Some(b"{10,NULL,20}".as_slice()));

        let mut row1_text = BytesMut::new();
        text_enc
            .encode_data_row_into(1, 65_536, 65_536, &ctx, &BUILTIN_CATALOG, &mut row1_text)
            .unwrap();
        let cells1 = parse_data_row_cells(&row1_text);
        assert_eq!(cells1[0], None);
        assert_eq!(cells1[4], Some(b"NaN".as_slice()));
        assert_eq!(cells1[5], Some(b"Infinity".as_slice()));
        assert_eq!(cells1[6], Some(b"".as_slice()));
        assert_eq!(cells1[15], None);
        assert_eq!(cells1[16], Some(b"{}".as_slice()));

        let bin_enc = PgDataRowEncoder::from_record_batch(&batch, &[Format::Binary]).unwrap();
        let mut bin_frame = BytesMut::new();
        bin_enc
            .encode_data_row_into(0, 65_536, 65_536, &ctx, &BUILTIN_CATALOG, &mut bin_frame)
            .unwrap();
        let bcells = parse_data_row_cells(&bin_frame);
        assert_eq!(bcells[0], Some(&[1u8][..]));
        assert_eq!(bcells[1], Some(&(-7i16).to_be_bytes()[..]));
        assert_eq!(bcells[2], Some(&42i32.to_be_bytes()[..]));
        assert_eq!(bcells[3], Some(&(-9_000_000_000i64).to_be_bytes()[..]));
        assert_eq!(bcells[7], Some(b"\xde\xad\xbe\xef".as_slice()));
        assert_eq!(bcells[10], Some(&0i32.to_be_bytes()[..]));
        assert_eq!(bcells[12], Some(&0i64.to_be_bytes()[..]));
        assert_eq!(bcells[15], Some(b"beta".as_slice()));

        let mut mixed_formats = vec![Format::Text; batch.num_columns()];
        mixed_formats[0] = Format::Binary;
        mixed_formats[2] = Format::Binary;
        mixed_formats[7] = Format::Binary;
        mixed_formats[9] = Format::Binary;
        let mixed_enc = PgDataRowEncoder::from_record_batch(&batch, &mixed_formats).unwrap();
        let mut mixed_frame = BytesMut::new();
        mixed_enc
            .encode_data_row_into(0, 65_536, 65_536, &ctx, &BUILTIN_CATALOG, &mut mixed_frame)
            .unwrap();
        let mcells = parse_data_row_cells(&mixed_frame);
        assert_eq!(mcells[0], Some(&[1u8][..]));
        assert_eq!(mcells[1], Some(b"-7".as_slice()));
        assert_eq!(mcells[2], Some(&42i32.to_be_bytes()[..]));
        assert_eq!(mcells[6], Some(b"hello".as_slice()));
        assert_eq!(mcells[7], Some(b"\xde\xad\xbe\xef".as_slice()));
        assert_eq!(
            mcells[8],
            Some(b"01234567-89ab-cdef-fedc-ba9876543210".as_slice())
        );
        assert_eq!(mcells[9], bcells[9]);
        assert_eq!(mcells[10], Some(b"2000-01-01".as_slice()));
    }

    #[test]
    fn test_rollback_on_limit_breach_and_error_guards() {
        let batch = build_multi_type_batch();
        let ctx = CodecContext::default();
        let enc = PgDataRowEncoder::from_record_batch(&batch, &[Format::Text]).unwrap();
        let mut out = BytesMut::from(&b"PREFIX"[..]);
        let err = enc.encode_data_row_into(0, 65_536, 10, &ctx, &BUILTIN_CATALOG, &mut out);
        assert!(matches!(err, Err(PgCodecError::Data(_))));
        assert_eq!(&out[..], b"PREFIX");

        let bin_copy = BoundBatchEncoder::from_record_batch(&batch).unwrap();
        let err2 = bin_copy.encode_row_into(0, 65_536, 10, &ctx, &BUILTIN_CATALOG, &mut out);
        assert!(matches!(err2, Err(PgCodecError::Data(_))));
        assert_eq!(&out[..], b"PREFIX");

        let nul_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let nul_batch = RecordBatch::try_new(
            nul_schema,
            vec![Arc::new(StringArray::from(vec![Some("bad\0str")]))],
        )
        .unwrap();
        let nul_enc = PgDataRowEncoder::from_record_batch(&nul_batch, &[Format::Text]).unwrap();
        assert!(matches!(
            nul_enc.encode_data_row_into(0, 65_536, 65_536, &ctx, &BUILTIN_CATALOG, &mut out),
            Err(PgCodecError::Data(_))
        ));
        assert_eq!(&out[..], b"PREFIX");

        let ns_schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            true,
        )]));
        let ns_batch = RecordBatch::try_new(
            ns_schema,
            vec![Arc::new(TimestampNanosecondArray::from(vec![Some(1_001)]))],
        )
        .unwrap();
        let ns_enc = PgDataRowEncoder::from_record_batch(&ns_batch, &[Format::Text]).unwrap();
        assert!(matches!(
            ns_enc.encode_data_row_into(0, 65_536, 65_536, &ctx, &BUILTIN_CATALOG, &mut out),
            Err(PgCodecError::Data(_))
        ));
        assert_eq!(&out[..], b"PREFIX");
    }

    #[test]
    fn test_list_of_dictionary_with_null_dict_value_binary_and_text() {
        let dict_vals = Arc::new(StringArray::from(vec![Some("alpha"), None, Some("")]));
        let dict_keys = Int32Array::from(vec![Some(0), Some(1), Some(2)]);
        let dict_arr = Arc::new(DictionaryArray::<Int32Type>::new(dict_keys, dict_vals));
        let item_field = Arc::new(Field::new(
            "item",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ));
        let offsets = OffsetBuffer::new(vec![0i32, 3].into());
        let list_arr = Arc::new(ListArray::new(
            Arc::clone(&item_field),
            offsets,
            dict_arr,
            None,
        ));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ld",
            DataType::List(item_field),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![list_arr]).unwrap();
        let ctx = CodecContext::default();

        // Text mode: key -> NULL dict value must emit NULL, not ""
        let text_enc = PgDataRowEncoder::from_record_batch(&batch, &[Format::Text]).unwrap();
        let mut text_out = BytesMut::new();
        text_enc
            .encode_data_row_into(0, 65_536, 65_536, &ctx, &BUILTIN_CATALOG, &mut text_out)
            .unwrap();
        let tcells = parse_data_row_cells(&text_out);
        assert_eq!(tcells[0], Some(br#"{alpha,NULL,""}"#.as_slice()));

        // Binary mode: has_null flag (bytes 4..8 of PG array) MUST be 1 and second element MUST be -1
        let bin_enc = PgDataRowEncoder::from_record_batch(&batch, &[Format::Binary]).unwrap();
        let mut bin_out = BytesMut::new();
        bin_enc
            .encode_data_row_into(0, 65_536, 65_536, &ctx, &BUILTIN_CATALOG, &mut bin_out)
            .unwrap();
        let bcells = parse_data_row_cells(&bin_out);
        let arr_bytes = bcells[0].expect("non-null array");
        let ndim = i32::from_be_bytes(arr_bytes[0..4].try_into().unwrap());
        let has_null = i32::from_be_bytes(arr_bytes[4..8].try_into().unwrap());
        let elem_oid = u32::from_be_bytes(arr_bytes[8..12].try_into().unwrap());
        let dim = i32::from_be_bytes(arr_bytes[12..16].try_into().unwrap());
        let lb = i32::from_be_bytes(arr_bytes[16..20].try_into().unwrap());
        assert_eq!((ndim, has_null, elem_oid, dim, lb), (1, 1, TEXT_OID, 3, 1));
        // Element 0: "alpha" (len 5)
        assert_eq!(i32::from_be_bytes(arr_bytes[20..24].try_into().unwrap()), 5);
        assert_eq!(&arr_bytes[24..29], b"alpha");
        // Element 1: NULL (-1)
        assert_eq!(
            i32::from_be_bytes(arr_bytes[29..33].try_into().unwrap()),
            -1
        );
        // Element 2: "" (len 0)
        assert_eq!(i32::from_be_bytes(arr_bytes[33..37].try_into().unwrap()), 0);
        assert_eq!(arr_bytes.len(), 37);
    }

    #[test]
    fn test_row_idx_bounds_empty_and_non_empty_batches() {
        let ctx = CodecContext::default();
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, true)]));
        let empty_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(Vec::<Option<i32>>::new()))],
        )
        .unwrap();
        let non_empty_batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![Some(10)]))]).unwrap();

        for (batch, bad_idx) in [(&empty_batch, 0usize), (&non_empty_batch, 1usize)] {
            let mut out = BytesMut::from(&b"KEEP"[..]);

            let bin = BoundBatchEncoder::from_record_batch(batch).unwrap();
            assert!(matches!(
                bin.encode_row_into(bad_idx, 65_536, 65_536, &ctx, &BUILTIN_CATALOG, &mut out),
                Err(PgCodecError::Data(_))
            ));
            assert_eq!(&out[..], b"KEEP");

            let txt = BoundTextBatchEncoder::from_record_batch(batch).unwrap();
            assert!(matches!(
                txt.encode_row_into(bad_idx, 65_536, 65_536, &ctx, &BUILTIN_CATALOG, &mut out),
                Err(PgCodecError::Data(_))
            ));
            assert_eq!(&out[..], b"KEEP");

            let row = PgDataRowEncoder::from_record_batch(batch, &[Format::Binary]).unwrap();
            assert!(matches!(
                row.encode_data_row_into(bad_idx, 65_536, 65_536, &ctx, &BUILTIN_CATALOG, &mut out),
                Err(PgCodecError::Data(_))
            ));
            assert_eq!(&out[..], b"KEEP");
        }
    }

    #[test]
    fn test_decimal_negative_scale_bpchar_precedence_fixed_size_list_and_pg_bits() {
        let f_dec_neg = Field::new("dneg", DataType::Decimal128(10, -2), true);
        assert_eq!(
            arrow_field_to_pg_type(&f_dec_neg).unwrap(),
            PgTypeDescriptor {
                oid: NUMERIC_OID,
                typlen: -1,
                typmod: 657_410,
            }
        );

        let mut bp_meta = HashMap::new();
        bp_meta.insert(
            POSTGRES_FIELD_TYPE_NAME_KEY.to_string(),
            "bpchar".to_string(),
        );
        bp_meta.insert(GENERIC_MAX_LENGTH_KEY.to_string(), "10".to_string());
        let f_bp = Field::new("code", DataType::Utf8, true).with_metadata(bp_meta);
        assert_eq!(
            arrow_field_to_pg_type(&f_bp).unwrap(),
            PgTypeDescriptor {
                oid: BPCHAR_OID,
                typlen: -1,
                typmod: 14,
            }
        );

        let f_neg_fsb = Field::new("bad_fsb", DataType::FixedSizeBinary(-1), true);
        assert!(matches!(
            arrow_field_to_pg_type(&f_neg_fsb),
            Err(PgCodecError::Data(_))
        ));

        // FixedSizeList + pg-bits schema-to-encoder parity (binary & text)
        let fsl_item = Arc::new(Field::new("item", DataType::Int32, true));
        let fsl_vals = Arc::new(Int32Array::from(vec![Some(1), None]));
        let fsl_arr = Arc::new(FixedSizeListArray::new(
            Arc::clone(&fsl_item),
            2,
            fsl_vals,
            None,
        ));

        let mut bits_meta = HashMap::new();
        bits_meta.insert(
            POSTGRES_FIELD_ENCODING_KEY.to_string(),
            "pg-bits".to_string(),
        );
        let bits_fields = arrow_schema::Fields::from(vec![
            Field::new("bytes", DataType::Binary, true),
            Field::new("bit_length", DataType::Int32, true),
        ]);
        let bits_arr = Arc::new(StructArray::new(
            bits_fields.clone(),
            vec![
                Arc::new(BinaryArray::from_opt_vec(vec![Some(&[0b1010_0000u8][..])])),
                Arc::new(Int32Array::from(vec![Some(5)])),
            ],
            None,
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("fsl", DataType::FixedSizeList(fsl_item, 2), true),
            Field::new("bits", DataType::Struct(bits_fields), true).with_metadata(bits_meta),
        ]));
        let batch = RecordBatch::try_new(schema, vec![fsl_arr, bits_arr]).unwrap();
        let ctx = CodecContext::default();

        let txt_enc = PgDataRowEncoder::from_record_batch(&batch, &[Format::Text]).unwrap();
        let mut txt_out = BytesMut::new();
        txt_enc
            .encode_data_row_into(0, 65_536, 65_536, &ctx, &BUILTIN_CATALOG, &mut txt_out)
            .unwrap();
        let tcells = parse_data_row_cells(&txt_out);
        assert_eq!(tcells[0], Some(b"{1,NULL}".as_slice()));
        assert_eq!(tcells[1], Some(b"10100".as_slice()));

        let bin_enc = PgDataRowEncoder::from_record_batch(&batch, &[Format::Binary]).unwrap();
        let mut bin_out = BytesMut::new();
        bin_enc
            .encode_data_row_into(0, 65_536, 65_536, &ctx, &BUILTIN_CATALOG, &mut bin_out)
            .unwrap();
        let bcells = parse_data_row_cells(&bin_out);
        let bit_bin = bcells[1].unwrap();
        assert_eq!(&bit_bin[0..4], &5i32.to_be_bytes());
        assert_eq!(&bit_bin[4..], &[0b1010_0000u8]);

        // StructArray column-count guard (no panic)
        let mut bad_date_meta = HashMap::new();
        bad_date_meta.insert(
            POSTGRES_FIELD_ENCODING_KEY.to_string(),
            "pg-date".to_string(),
        );
        let short_fields =
            arrow_schema::Fields::from(vec![Field::new("kind", DataType::Int8, true)]);
        let short_st = StructArray::new(
            short_fields.clone(),
            vec![Arc::new(Int8Array::from(vec![Some(0)]))],
            None,
        );
        let bad_field =
            Field::new("d", DataType::Struct(short_fields), true).with_metadata(bad_date_meta);
        assert!(matches!(
            BoundColumnEncoder::from_arrow_array(&bad_field, &short_st),
            Err(PgCodecError::Data(_))
        ));

        // PgDateStruct & PgTimestampStruct text range & kind=2 validation
        let mut date_meta = HashMap::new();
        date_meta.insert(
            POSTGRES_FIELD_ENCODING_KEY.to_string(),
            "pg-date".to_string(),
        );
        let date_fields = arrow_schema::Fields::from(vec![
            Field::new("kind", DataType::Int8, true),
            Field::new("value", DataType::Int32, true),
        ]);
        let date_st = Arc::new(StructArray::new(
            date_fields.clone(),
            vec![
                Arc::new(Int8Array::from(vec![Some(0), Some(2)])),
                Arc::new(Int32Array::from(vec![Some(PG_DATE_POS_INF), None])),
            ],
            None,
        ));
        let date_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("d", DataType::Struct(date_fields), true).with_metadata(date_meta),
            ])),
            vec![date_st],
        )
        .unwrap();
        let d_enc = PgDataRowEncoder::from_record_batch(&date_batch, &[Format::Text]).unwrap();
        let mut tmp = BytesMut::new();
        assert!(matches!(
            d_enc.encode_data_row_into(0, 65_536, 65_536, &ctx, &BUILTIN_CATALOG, &mut tmp),
            Err(PgCodecError::Data(_))
        ));
        assert!(matches!(
            d_enc.encode_data_row_into(1, 65_536, 65_536, &ctx, &BUILTIN_CATALOG, &mut tmp),
            Err(PgCodecError::Data(_))
        ));

        let mut ts_meta = HashMap::new();
        ts_meta.insert(
            POSTGRES_FIELD_ENCODING_KEY.to_string(),
            "pg-timestamp".to_string(),
        );
        let ts_fields = arrow_schema::Fields::from(vec![
            Field::new("kind", DataType::Int8, true),
            Field::new("value", DataType::Int64, true),
        ]);
        let ts_st = Arc::new(StructArray::new(
            ts_fields.clone(),
            vec![
                Arc::new(Int8Array::from(vec![Some(0), Some(2)])),
                Arc::new(Int64Array::from(vec![Some(PG_TS_POS_INF), None])),
            ],
            None,
        ));
        let ts_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("ts", DataType::Struct(ts_fields), true).with_metadata(ts_meta),
            ])),
            vec![ts_st],
        )
        .unwrap();
        let ts_enc = PgDataRowEncoder::from_record_batch(&ts_batch, &[Format::Text]).unwrap();
        assert!(matches!(
            ts_enc.encode_data_row_into(0, 65_536, 65_536, &ctx, &BUILTIN_CATALOG, &mut tmp),
            Err(PgCodecError::Data(_))
        ));
        assert!(matches!(
            ts_enc.encode_data_row_into(1, 65_536, 65_536, &ctx, &BUILTIN_CATALOG, &mut tmp),
            Err(PgCodecError::Data(_))
        ));
    }
}
