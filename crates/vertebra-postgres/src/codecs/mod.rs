//! Central PostgreSQL wire codec dispatcher (`CodecContext`, `format_for_oid`, `decode_value`, `encode_value`).

use bytes::{BufMut, BytesMut};
use postgres_protocol::types;
pub use vertebra_db::postgres::{
    BIT_ARRAY_OID, BIT_OID, BOOL_OID, BOX_ARRAY_OID, BOX_OID, BPCHAR_OID, BYTEA_OID, CID_ARRAY_OID,
    CID_OID, CodecContext, CompositeField, DATE_OID, DEFAULT_MAX_FIELD_BYTES,
    DEFAULT_MAX_NESTING_DEPTH, FLOAT4_OID, FLOAT8_OID, INT2_OID, INT4_OID, INT8_OID, INTERVAL_OID,
    JSON_OID, JSONB_OID, NAME_OID, NUMERIC_OID, OID_OID, ParameterMap, RECORD_ARRAY_OID,
    RECORD_OID, REGPROC_ARRAY_OID, REGPROC_OID, TEXT_OID, TIME_OID, TIMESTAMP_OID, TIMESTAMPTZ_OID,
    TypeCatalog, TypeInfo, TypeKind, UNKNOWN_OID, UUID_OID, VARBIT_ARRAY_OID, VARBIT_OID,
    VARCHAR_OID, XID_ARRAY_OID, XID_OID, XML_ARRAY_OID, XML_OID, format_for_oid,
    format_for_oid_with_catalog,
};
pub(crate) use vertebra_db::postgres::{BUILTIN_CATALOG, supports_binary_with_catalog};
use vertebra_db::postgres::{
    PGVECTOR_MAX_DIM, decode_pgvector_bit, decode_pgvector_f16, decode_pgvector_f32,
    encode_pgvector_bit, encode_pgvector_f16, encode_pgvector_f32,
};

use crate::errors::PostgresError;
use crate::result::{Format, PgValue, TemporalKind, VectorKind};

pub mod array;
pub mod array_text;
pub mod composite;
pub mod datetime_text;
pub mod interval_text;
pub mod json;
pub mod numeric;
pub mod temporal;

fn validate_no_nul_utf8(raw: &[u8]) -> Result<String, PostgresError> {
    if raw.contains(&0) {
        return Err(PostgresError::Data(
            "PostgreSQL text payload cannot contain embedded NUL bytes".to_string(),
        ));
    }
    let s = std::str::from_utf8(raw)
        .map_err(|e| PostgresError::Data(format!("invalid UTF-8 in PostgreSQL text field: {e}")))?;
    Ok(s.to_owned())
}

fn decode_bool_text(s: &str) -> Result<bool, PostgresError> {
    match s.trim().to_ascii_lowercase().as_str() {
        "t" | "true" | "y" | "yes" | "on" | "1" => Ok(true),
        "f" | "false" | "n" | "no" | "off" | "0" => Ok(false),
        _ => Err(PostgresError::Data(format!(
            "invalid PostgreSQL bool text {s:?}"
        ))),
    }
}

fn decode_float4_text(s: &str) -> Result<f32, PostgresError> {
    let trimmed = s.trim();
    if trimmed.eq_ignore_ascii_case("nan") {
        return Ok(f32::NAN);
    }
    if trimmed.eq_ignore_ascii_case("infinity")
        || trimmed.eq_ignore_ascii_case("+infinity")
        || trimmed.eq_ignore_ascii_case("inf")
        || trimmed.eq_ignore_ascii_case("+inf")
    {
        return Ok(f32::INFINITY);
    }
    if trimmed.eq_ignore_ascii_case("-infinity") || trimmed.eq_ignore_ascii_case("-inf") {
        return Ok(f32::NEG_INFINITY);
    }
    let parsed: f32 = trimmed
        .parse()
        .map_err(|_| PostgresError::Data(format!("invalid float4 text {s:?}")))?;
    if !parsed.is_finite() {
        return Err(PostgresError::Data(format!(
            "float4 text {s:?} overflowed finite IEEE-754 binary32"
        )));
    }
    Ok(parsed)
}

fn decode_float8_text(s: &str) -> Result<f64, PostgresError> {
    let trimmed = s.trim();
    if trimmed.eq_ignore_ascii_case("nan") {
        return Ok(f64::NAN);
    }
    if trimmed.eq_ignore_ascii_case("infinity")
        || trimmed.eq_ignore_ascii_case("+infinity")
        || trimmed.eq_ignore_ascii_case("inf")
        || trimmed.eq_ignore_ascii_case("+inf")
    {
        return Ok(f64::INFINITY);
    }
    if trimmed.eq_ignore_ascii_case("-infinity") || trimmed.eq_ignore_ascii_case("-inf") {
        return Ok(f64::NEG_INFINITY);
    }
    let parsed: f64 = trimmed
        .parse()
        .map_err(|_| PostgresError::Data(format!("invalid float8 text {s:?}")))?;
    if !parsed.is_finite() {
        return Err(PostgresError::Data(format!(
            "float8 text {s:?} overflowed finite IEEE-754 binary64"
        )));
    }
    Ok(parsed)
}

fn hex_nibble(b: u8) -> Result<u8, PostgresError> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(PostgresError::Data(format!(
            "invalid hex digit 0x{b:02x} in bytea/uuid text"
        ))),
    }
}

fn decode_bytea_text(raw: &[u8]) -> Result<Vec<u8>, PostgresError> {
    if let Some(hex_body) = raw.strip_prefix(b"\\x") {
        let mut out = Vec::with_capacity(hex_body.len() / 2);
        let mut iter = hex_body
            .iter()
            .copied()
            .filter(|b| !matches!(b, b' ' | b'\t' | b'\r' | b'\n'));
        while let Some(hi) = iter.next() {
            let lo = iter.next().ok_or_else(|| {
                PostgresError::Data("odd number of hex digits in bytea \\x payload".to_string())
            })?;
            out.push((hex_nibble(hi)? << 4) | hex_nibble(lo)?);
        }
        return Ok(out);
    }

    let mut out = Vec::with_capacity(raw.len());
    let mut i = 0;
    while i < raw.len() {
        if raw[i] == b'\\' {
            if i + 1 < raw.len() && raw[i + 1] == b'\\' {
                out.push(b'\\');
                i += 2;
            } else if i + 3 < raw.len() {
                let d0 = raw[i + 1];
                let d1 = raw[i + 2];
                let d2 = raw[i + 3];
                if !(b'0'..=b'3').contains(&d0)
                    || !(b'0'..=b'7').contains(&d1)
                    || !(b'0'..=b'7').contains(&d2)
                {
                    return Err(PostgresError::Data(
                        "invalid octal escape in bytea text".to_string(),
                    ));
                }
                let val = ((d0 - b'0') << 6) | ((d1 - b'0') << 3) | (d2 - b'0');
                out.push(val);
                i += 4;
            } else {
                return Err(PostgresError::Data(
                    "truncated escape sequence in bytea text".to_string(),
                ));
            }
        } else {
            out.push(raw[i]);
            i += 1;
        }
    }
    Ok(out)
}

fn encode_bytea_hex(bytes: &[u8], out: &mut BytesMut) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.reserve(2 + bytes.len() * 2);
    out.put_slice(b"\\x");
    for &b in bytes {
        out.put_u8(HEX[(b >> 4) as usize]);
        out.put_u8(HEX[(b & 0x0f) as usize]);
    }
}

fn decode_uuid_text(s: &str) -> Result<[u8; 16], PostgresError> {
    let trimmed = s.trim();
    let hex_bytes: Vec<u8> = if trimmed.len() == 36 {
        let bytes = trimmed.as_bytes();
        if bytes[8] != b'-' || bytes[13] != b'-' || bytes[18] != b'-' || bytes[23] != b'-' {
            return Err(PostgresError::Data(format!(
                "invalid hyphen positions in UUID {s:?}"
            )));
        }
        bytes
            .iter()
            .enumerate()
            .filter_map(|(i, &b)| (!matches!(i, 8 | 13 | 18 | 23)).then_some(b))
            .collect()
    } else if trimmed.len() == 32 {
        trimmed.as_bytes().to_vec()
    } else {
        return Err(PostgresError::Data(format!("invalid UUID text {s:?}")));
    };

    let mut out = [0u8; 16];
    for (idx, &pair) in hex_bytes.as_chunks::<2>().0.iter().enumerate() {
        out[idx] = (hex_nibble(pair[0])? << 4) | hex_nibble(pair[1])?;
    }
    Ok(out)
}

fn format_uuid_hyphenated(uuid: &[u8; 16]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        uuid[0],
        uuid[1],
        uuid[2],
        uuid[3],
        uuid[4],
        uuid[5],
        uuid[6],
        uuid[7],
        uuid[8],
        uuid[9],
        uuid[10],
        uuid[11],
        uuid[12],
        uuid[13],
        uuid[14],
        uuid[15]
    )
}

fn decode_bitstring_text(s: &str) -> Result<PgValue, PostgresError> {
    let bit_len = i32::try_from(s.len())
        .map_err(|_| PostgresError::Data("bitstring length exceeds i32::MAX".to_string()))?;
    let mut data = vec![0u8; s.len().div_ceil(8)];
    for (idx, b) in s.bytes().enumerate() {
        match b {
            b'0' => {}
            b'1' => {
                data[idx / 8] |= 1u8 << (7 - (idx % 8));
            }
            other => {
                return Err(PostgresError::Data(format!(
                    "invalid character {:?} in PostgreSQL bitstring literal",
                    other as char
                )));
            }
        }
    }
    Ok(PgValue::BitString {
        data,
        bit_length: bit_len,
    })
}

fn encode_bitstring_text(
    data: &[u8],
    bit_length: i32,
    out: &mut BytesMut,
) -> Result<(), PostgresError> {
    if bit_length < 0 {
        return Err(PostgresError::Data(format!(
            "BitString bit_length must be >= 0, got {bit_length}"
        )));
    }
    let bit_len = bit_length as usize;
    let _ = encode_pgvector_bit(data, bit_len).map_err(PostgresError::Data)?;
    out.reserve(bit_len);
    for idx in 0..bit_len {
        let bit = (data[idx / 8] >> (7 - (idx % 8))) & 1;
        out.put_u8(if bit == 1 { b'1' } else { b'0' });
    }
    Ok(())
}

fn decode_vector_text(s: &str, kind: VectorKind) -> Result<PgValue, PostgresError> {
    let trimmed = s.trim();
    let Some(inner) = trimmed.strip_prefix('[').and_then(|t| t.strip_suffix(']')) else {
        return Err(PostgresError::Data(format!(
            "pgvector text literal {s:?} must be bracketed [v1,v2,...]"
        )));
    };
    if inner.trim().is_empty() {
        return Err(PostgresError::Data(
            "pgvector text literal cannot be empty []".to_string(),
        ));
    }
    let mut values = Vec::new();
    for part in inner.split(',') {
        let token = part.trim();
        if token.is_empty() {
            return Err(PostgresError::Data(format!(
                "empty component in pgvector text literal {s:?}"
            )));
        }
        let v: f32 = token.parse().map_err(|_| {
            PostgresError::Data(format!("invalid float {token:?} in pgvector text"))
        })?;
        if !v.is_finite() {
            return Err(PostgresError::Data(format!(
                "non-finite float {token:?} in pgvector text"
            )));
        }
        if kind == VectorKind::HalfVec {
            let h = half::f16::from_f32(v);
            if !h.is_finite() {
                return Err(PostgresError::Data(format!(
                    "halfvec text component {v} overflowed finite IEEE-754 binary16"
                )));
            }
            values.push(h.to_f32());
        } else {
            values.push(v);
        }
    }
    if !(1..=PGVECTOR_MAX_DIM).contains(&values.len()) {
        return Err(PostgresError::Data(format!(
            "pgvector text dimension {} outside valid range 1..={PGVECTOR_MAX_DIM}",
            values.len()
        )));
    }
    Ok(PgValue::Vector { values, kind })
}

fn encode_vector_text(
    values: &[f32],
    kind: VectorKind,
    out: &mut BytesMut,
) -> Result<(), PostgresError> {
    if !(1..=PGVECTOR_MAX_DIM).contains(&values.len()) {
        return Err(PostgresError::Data(format!(
            "pgvector dimension {} outside valid range 1..={PGVECTOR_MAX_DIM}",
            values.len()
        )));
    }
    out.put_u8(b'[');
    for (idx, &v) in values.iter().enumerate() {
        if !v.is_finite() {
            return Err(PostgresError::Data(
                "pgvector does not allow NaN or infinite values".to_string(),
            ));
        }
        if idx > 0 {
            out.put_u8(b',');
        }
        let formatted = if kind == VectorKind::HalfVec {
            let h = half::f16::from_f32(v);
            if !h.is_finite() {
                return Err(PostgresError::Data(format!(
                    "halfvec value {v} overflowed finite IEEE-754 binary16"
                )));
            }
            let q = h.to_f32();
            if q == 0.0 && q.is_sign_negative() {
                "-0".to_string()
            } else {
                q.to_string()
            }
        } else if v == 0.0 && v.is_sign_negative() {
            "-0".to_string()
        } else {
            v.to_string()
        };
        out.put_slice(formatted.as_bytes());
    }
    out.put_u8(b']');
    Ok(())
}

/// Decode a single PostgreSQL cell payload into an owned [`PgValue`] using built-in OID metadata.
pub fn decode_value(
    oid: u32,
    format: Format,
    raw: Option<&[u8]>,
    ctx: &CodecContext,
) -> Result<PgValue, PostgresError> {
    decode_value_with_catalog(oid, format, raw, ctx, &BUILTIN_CATALOG)
}

/// Decode a single PostgreSQL cell payload into an owned [`PgValue`] consulting `catalog`.
pub fn decode_value_with_catalog(
    oid: u32,
    format: Format,
    raw: Option<&[u8]>,
    ctx: &CodecContext,
    catalog: &TypeCatalog,
) -> Result<PgValue, PostgresError> {
    decode_value_with_catalog_at_depth(oid, format, raw, ctx, catalog, 0)
}

pub(crate) fn decode_value_with_catalog_at_depth(
    oid: u32,
    format: Format,
    raw: Option<&[u8]>,
    ctx: &CodecContext,
    catalog: &TypeCatalog,
    depth: usize,
) -> Result<PgValue, PostgresError> {
    let Some(bytes) = raw else {
        return Ok(PgValue::Null);
    };
    let base_oid = catalog.resolve_domain_base(oid)?;
    decode_value_with_resolved_oid_at_depth(base_oid, format, Some(bytes), ctx, catalog, depth)
}

/// Decode a wire value whose column domain chain has already been resolved to `base_oid`.
pub(crate) fn decode_value_with_resolved_oid(
    base_oid: u32,
    format: Format,
    raw: Option<&[u8]>,
    ctx: &CodecContext,
    catalog: &TypeCatalog,
) -> Result<PgValue, PostgresError> {
    decode_value_with_resolved_oid_at_depth(base_oid, format, raw, ctx, catalog, 0)
}

pub(crate) fn decode_value_with_resolved_oid_at_depth(
    base_oid: u32,
    format: Format,
    raw: Option<&[u8]>,
    ctx: &CodecContext,
    catalog: &TypeCatalog,
    depth: usize,
) -> Result<PgValue, PostgresError> {
    let Some(bytes) = raw else {
        return Ok(PgValue::Null);
    };
    if bytes.len() > ctx.max_field_bytes {
        return Err(PostgresError::Data(format!(
            "field length {} exceeds max_field_bytes {}",
            bytes.len(),
            ctx.max_field_bytes
        )));
    }
    if depth > ctx.max_nesting_depth {
        return Err(PostgresError::Data(format!(
            "value nesting depth {depth} exceeds max_nesting_depth {}",
            ctx.max_nesting_depth
        )));
    }

    match (base_oid, format) {
        (BOOL_OID, Format::Binary) => match bytes {
            [0] => Ok(PgValue::Bool(false)),
            [1] => Ok(PgValue::Bool(true)),
            other => Err(PostgresError::Data(format!(
                "invalid binary bool payload {other:?} (expected [0] or [1])"
            ))),
        },
        (BOOL_OID, Format::Text) => {
            let s = validate_no_nul_utf8(bytes)?;
            Ok(PgValue::Bool(decode_bool_text(&s)?))
        }
        (INT2_OID, Format::Binary) => {
            let v = types::int2_from_sql(bytes)
                .map_err(|e| PostgresError::Data(format!("invalid binary int2: {e}")))?;
            Ok(PgValue::Int2(v))
        }
        (INT2_OID, Format::Text) => {
            let s = validate_no_nul_utf8(bytes)?;
            let v: i16 = s
                .trim()
                .parse()
                .map_err(|_| PostgresError::Data(format!("invalid int2 text {s:?}")))?;
            Ok(PgValue::Int2(v))
        }
        (INT4_OID, Format::Binary) => {
            let v = types::int4_from_sql(bytes)
                .map_err(|e| PostgresError::Data(format!("invalid binary int4: {e}")))?;
            Ok(PgValue::Int4(v))
        }
        (INT4_OID, Format::Text) => {
            let s = validate_no_nul_utf8(bytes)?;
            let v: i32 = s
                .trim()
                .parse()
                .map_err(|_| PostgresError::Data(format!("invalid int4 text {s:?}")))?;
            Ok(PgValue::Int4(v))
        }
        (INT8_OID, Format::Binary) => {
            let v = types::int8_from_sql(bytes)
                .map_err(|e| PostgresError::Data(format!("invalid binary int8: {e}")))?;
            Ok(PgValue::Int8(v))
        }
        (INT8_OID, Format::Text) => {
            let s = validate_no_nul_utf8(bytes)?;
            let v: i64 = s
                .trim()
                .parse()
                .map_err(|_| PostgresError::Data(format!("invalid int8 text {s:?}")))?;
            Ok(PgValue::Int8(v))
        }
        (OID_OID | REGPROC_OID | XID_OID | CID_OID, Format::Binary) => {
            let v = types::oid_from_sql(bytes).map_err(|e| {
                PostgresError::Data(format!(
                    "invalid binary unsigned 32-bit OID {base_oid} payload: {e}"
                ))
            })?;
            Ok(PgValue::Int8(i64::from(v)))
        }
        (OID_OID | XID_OID | CID_OID, Format::Text) => {
            let s = validate_no_nul_utf8(bytes)?;
            let v: u32 = s.trim().parse().map_err(|_| {
                PostgresError::Data(format!(
                    "invalid unsigned 32-bit text {s:?} for OID {base_oid}"
                ))
            })?;
            Ok(PgValue::Int8(i64::from(v)))
        }
        (REGPROC_OID, Format::Text) => Ok(PgValue::Text(validate_no_nul_utf8(bytes)?)),
        (FLOAT4_OID, Format::Binary) => {
            let v = types::float4_from_sql(bytes)
                .map_err(|e| PostgresError::Data(format!("invalid binary float4: {e}")))?;
            Ok(PgValue::Float4(v))
        }
        (FLOAT4_OID, Format::Text) => {
            let s = validate_no_nul_utf8(bytes)?;
            Ok(PgValue::Float4(decode_float4_text(&s)?))
        }
        (FLOAT8_OID, Format::Binary) => {
            let v = types::float8_from_sql(bytes)
                .map_err(|e| PostgresError::Data(format!("invalid binary float8: {e}")))?;
            Ok(PgValue::Float8(v))
        }
        (FLOAT8_OID, Format::Text) => {
            let s = validate_no_nul_utf8(bytes)?;
            Ok(PgValue::Float8(decode_float8_text(&s)?))
        }
        (
            TEXT_OID | VARCHAR_OID | BPCHAR_OID | NAME_OID | XML_OID | UNKNOWN_OID,
            Format::Binary | Format::Text,
        ) => Ok(PgValue::Text(validate_no_nul_utf8(bytes)?)),
        (BYTEA_OID, Format::Binary) => Ok(PgValue::Bytes(bytes.to_vec())),
        (BYTEA_OID, Format::Text) => Ok(PgValue::Bytes(decode_bytea_text(bytes)?)),
        (UUID_OID, Format::Binary) => {
            let arr: [u8; 16] = bytes.try_into().map_err(|_| {
                PostgresError::Data(format!("UUID binary must be 16 bytes, got {}", bytes.len()))
            })?;
            Ok(PgValue::Uuid(arr))
        }
        (UUID_OID, Format::Text) => {
            let s = validate_no_nul_utf8(bytes)?;
            Ok(PgValue::Uuid(decode_uuid_text(&s)?))
        }
        (NUMERIC_OID, Format::Binary) => {
            Ok(PgValue::Numeric(numeric::decode_numeric_binary(bytes)?))
        }
        (NUMERIC_OID, Format::Text) => {
            let s = validate_no_nul_utf8(bytes)?;
            Ok(PgValue::Numeric(numeric::decode_numeric_text(&s)?))
        }
        (DATE_OID, Format::Binary) => Ok(PgValue::Date(temporal::decode_date_binary(bytes)?)),
        (DATE_OID, Format::Text) => {
            let s = validate_no_nul_utf8(bytes)?;
            Ok(PgValue::Date(datetime_text::decode_date_text(&s, ctx)?))
        }
        (TIME_OID, Format::Binary) => Ok(PgValue::Time(temporal::decode_time_binary(bytes)?)),
        (TIME_OID, Format::Text) => {
            let s = validate_no_nul_utf8(bytes)?;
            Ok(PgValue::Time(datetime_text::decode_time_text(&s)?))
        }
        (TIMESTAMP_OID, Format::Binary) => Ok(PgValue::Timestamp(
            temporal::decode_timestamp_binary(bytes)?,
        )),
        (TIMESTAMP_OID, Format::Text) => {
            let s = validate_no_nul_utf8(bytes)?;
            datetime_text::decode_timestamp_text(&s, TemporalKind::Timestamp, ctx)
        }
        (TIMESTAMPTZ_OID, Format::Binary) => Ok(PgValue::TimestampTz(
            temporal::decode_timestamp_binary(bytes)?,
        )),
        (TIMESTAMPTZ_OID, Format::Text) => {
            let s = validate_no_nul_utf8(bytes)?;
            datetime_text::decode_timestamp_text(&s, TemporalKind::TimestampTz, ctx)
        }
        (INTERVAL_OID, Format::Binary) => {
            let (months, days, microseconds) = temporal::decode_interval_binary(bytes)?;
            Ok(PgValue::Interval {
                months,
                days,
                microseconds,
            })
        }
        (INTERVAL_OID, Format::Text) => {
            let s = validate_no_nul_utf8(bytes)?;
            let (months, days, microseconds) = interval_text::decode_interval_text(&s, ctx)?;
            Ok(PgValue::Interval {
                months,
                days,
                microseconds,
            })
        }
        (BIT_OID | VARBIT_OID, Format::Binary) => {
            let (data, bit_len) = decode_pgvector_bit(bytes).map_err(PostgresError::Data)?;
            let bit_length = i32::try_from(bit_len).map_err(|_| {
                PostgresError::Data(format!("bitstring bit_len {bit_len} exceeds i32::MAX"))
            })?;
            Ok(PgValue::BitString { data, bit_length })
        }
        (BIT_OID | VARBIT_OID, Format::Text) => {
            let s = validate_no_nul_utf8(bytes)?;
            decode_bitstring_text(&s)
        }
        (JSON_OID, Format::Binary) => Ok(PgValue::Json(json::decode_json_binary(bytes, ctx)?)),
        (JSON_OID, Format::Text) => Ok(PgValue::Json(json::decode_json_text(bytes, ctx)?)),
        (JSONB_OID, Format::Binary) => Ok(PgValue::Json(json::decode_jsonb_binary(bytes, ctx)?)),
        (JSONB_OID, Format::Text) => Ok(PgValue::Json(json::decode_json_text(bytes, ctx)?)),
        (RECORD_OID, Format::Binary) => {
            composite::decode_composite_binary(RECORD_OID, bytes, ctx, catalog, depth)
        }
        (RECORD_OID, Format::Text) => Ok(PgValue::Text(validate_no_nul_utf8(bytes)?)),
        _ => match catalog.type_info(base_oid) {
            Some(TypeInfo {
                kind:
                    TypeKind::Array {
                        element_oid,
                        delimiter,
                    },
                ..
            }) => match format {
                Format::Binary => {
                    array::decode_array_binary(base_oid, *element_oid, bytes, ctx, catalog, depth)
                }
                Format::Text => {
                    let s = validate_no_nul_utf8(bytes)?;
                    array_text::decode_array_text(
                        base_oid,
                        *element_oid,
                        *delimiter,
                        &s,
                        ctx,
                        catalog,
                        depth,
                    )
                }
            },
            Some(TypeInfo {
                kind: TypeKind::Composite { fields },
                ..
            }) => match format {
                Format::Binary => {
                    composite::decode_composite_binary(base_oid, bytes, ctx, catalog, depth)
                }
                Format::Text => {
                    let s = validate_no_nul_utf8(bytes)?;
                    composite::decode_composite_text(base_oid, fields, &s, ctx, catalog, depth)
                }
            },
            Some(TypeInfo {
                kind: TypeKind::Extension { name, .. },
                ..
            }) if name == "vector" => match format {
                Format::Binary => {
                    let values = decode_pgvector_f32(bytes).map_err(PostgresError::Data)?;
                    Ok(PgValue::Vector {
                        values,
                        kind: VectorKind::Vector,
                    })
                }
                Format::Text => {
                    let s = validate_no_nul_utf8(bytes)?;
                    decode_vector_text(&s, VectorKind::Vector)
                }
            },
            Some(TypeInfo {
                kind: TypeKind::Extension { name, .. },
                ..
            }) if name == "halfvec" => match format {
                Format::Binary => {
                    let values = decode_pgvector_f16(bytes).map_err(PostgresError::Data)?;
                    Ok(PgValue::Vector {
                        values,
                        kind: VectorKind::HalfVec,
                    })
                }
                Format::Text => {
                    let s = validate_no_nul_utf8(bytes)?;
                    decode_vector_text(&s, VectorKind::HalfVec)
                }
            },
            Some(TypeInfo {
                kind: TypeKind::Enum,
                ..
            }) => Ok(PgValue::Text(validate_no_nul_utf8(bytes)?)),
            _ => match format {
                Format::Text => Ok(PgValue::Text(validate_no_nul_utf8(bytes)?)),
                Format::Binary => Err(PostgresError::Data(format!(
                    "cannot decode unknown PostgreSQL OID {base_oid} from binary format"
                ))),
            },
        },
    }
}

/// Encode an owned [`PgValue`] into `out` for `target_oid` and `format` using built-in OID metadata.
pub fn encode_value(
    value: &PgValue,
    target_oid: u32,
    format: Format,
    out: &mut BytesMut,
    ctx: &CodecContext,
) -> Result<bool, PostgresError> {
    encode_value_with_catalog(value, target_oid, format, out, ctx, &BUILTIN_CATALOG)
}

/// Encode an owned [`PgValue`] into `out` for `target_oid` and `format` consulting `catalog`.
pub fn encode_value_with_catalog(
    value: &PgValue,
    target_oid: u32,
    format: Format,
    out: &mut BytesMut,
    ctx: &CodecContext,
    catalog: &TypeCatalog,
) -> Result<bool, PostgresError> {
    encode_value_with_catalog_at_depth(value, target_oid, format, out, ctx, catalog, 0)
}

pub(crate) fn encode_value_with_catalog_at_depth(
    value: &PgValue,
    target_oid: u32,
    format: Format,
    out: &mut BytesMut,
    ctx: &CodecContext,
    catalog: &TypeCatalog,
    depth: usize,
) -> Result<bool, PostgresError> {
    if matches!(value, PgValue::Null) {
        return Ok(false);
    }
    if depth > ctx.max_nesting_depth {
        return Err(PostgresError::Data(format!(
            "value nesting depth {depth} exceeds max_nesting_depth {}",
            ctx.max_nesting_depth
        )));
    }
    if target_oid == 0 && format == Format::Binary {
        return Err(PostgresError::Data(
            "cannot encode binary parameter with unspecified target_oid == 0".to_string(),
        ));
    }

    let resolved_target = if target_oid != 0 {
        catalog.resolve_domain_base(target_oid)?
    } else {
        0
    };
    let start_len = out.len();

    match (value, format) {
        (PgValue::Bool(v), Format::Binary) => {
            if resolved_target != BOOL_OID {
                return Err(PostgresError::Data(format!(
                    "cannot encode Bool as binary OID {target_oid}"
                )));
            }
            types::bool_to_sql(*v, out);
        }
        (PgValue::Bool(v), Format::Text) => {
            out.put_slice(if *v { b"t" } else { b"f" });
        }
        (PgValue::Int2(v), Format::Binary) => match resolved_target {
            INT2_OID => types::int2_to_sql(*v, out),
            INT4_OID => types::int4_to_sql(i32::from(*v), out),
            INT8_OID => types::int8_to_sql(i64::from(*v), out),
            _ => {
                return Err(PostgresError::Data(format!(
                    "cannot encode Int2 as binary OID {target_oid}"
                )));
            }
        },
        (PgValue::Int2(v), Format::Text) => {
            out.put_slice(v.to_string().as_bytes());
        }
        (PgValue::Int4(v), Format::Binary) => match resolved_target {
            INT2_OID => {
                let n = i16::try_from(*v)
                    .map_err(|_| PostgresError::Data(format!("Int4 value {v} overflows INT2")))?;
                types::int2_to_sql(n, out);
            }
            INT4_OID => types::int4_to_sql(*v, out),
            INT8_OID => types::int8_to_sql(i64::from(*v), out),
            OID_OID | REGPROC_OID | XID_OID | CID_OID => {
                let u = u32::try_from(*v).map_err(|_| {
                    PostgresError::Data(format!(
                        "Int4 value {v} is invalid for unsigned 32-bit OID target {target_oid}"
                    ))
                })?;
                types::oid_to_sql(u, out);
            }
            _ => {
                return Err(PostgresError::Data(format!(
                    "cannot encode Int4 as binary OID {target_oid}"
                )));
            }
        },
        (PgValue::Int4(v), Format::Text) => {
            if matches!(resolved_target, OID_OID | REGPROC_OID | XID_OID | CID_OID) && *v < 0 {
                return Err(PostgresError::Data(format!(
                    "Int4 value {v} is invalid for unsigned 32-bit OID target {target_oid}"
                )));
            }
            out.put_slice(v.to_string().as_bytes());
        }
        (PgValue::Int8(v), Format::Binary) => match resolved_target {
            INT2_OID => {
                let n = i16::try_from(*v)
                    .map_err(|_| PostgresError::Data(format!("Int8 value {v} overflows INT2")))?;
                types::int2_to_sql(n, out);
            }
            INT4_OID => {
                let n = i32::try_from(*v)
                    .map_err(|_| PostgresError::Data(format!("Int8 value {v} overflows INT4")))?;
                types::int4_to_sql(n, out);
            }
            INT8_OID => types::int8_to_sql(*v, out),
            OID_OID | REGPROC_OID | XID_OID | CID_OID => {
                let u = u32::try_from(*v).map_err(|_| {
                    PostgresError::Data(format!(
                        "Int8 value {v} overflows unsigned 32-bit OID target {target_oid}"
                    ))
                })?;
                types::oid_to_sql(u, out);
            }
            _ => {
                return Err(PostgresError::Data(format!(
                    "cannot encode Int8 as binary OID {target_oid}"
                )));
            }
        },
        (PgValue::Int8(v), Format::Text) => {
            if matches!(resolved_target, OID_OID | REGPROC_OID | XID_OID | CID_OID) {
                let u = u32::try_from(*v).map_err(|_| {
                    PostgresError::Data(format!(
                        "Int8 value {v} overflows unsigned 32-bit OID target {target_oid}"
                    ))
                })?;
                out.put_slice(u.to_string().as_bytes());
            } else {
                out.put_slice(v.to_string().as_bytes());
            }
        }
        (PgValue::Float4(v), Format::Binary) => match resolved_target {
            FLOAT4_OID => types::float4_to_sql(*v, out),
            FLOAT8_OID => types::float8_to_sql(f64::from(*v), out),
            _ => {
                return Err(PostgresError::Data(format!(
                    "cannot encode Float4 as binary OID {target_oid}"
                )));
            }
        },
        (PgValue::Float4(v), Format::Text) => {
            let s = if v.is_nan() {
                "NaN".to_string()
            } else if *v == f32::INFINITY {
                "Infinity".to_string()
            } else if *v == f32::NEG_INFINITY {
                "-Infinity".to_string()
            } else if *v == 0.0 && v.is_sign_negative() {
                "-0.0".to_string()
            } else {
                v.to_string()
            };
            out.put_slice(s.as_bytes());
        }
        (PgValue::Float8(v), Format::Binary) => match resolved_target {
            FLOAT8_OID => types::float8_to_sql(*v, out),
            FLOAT4_OID => {
                let narrowed = *v as f32;
                if v.is_finite() && !narrowed.is_finite() {
                    return Err(PostgresError::Data(format!(
                        "Float8 value {v} overflows FLOAT4"
                    )));
                }
                types::float4_to_sql(narrowed, out);
            }
            _ => {
                return Err(PostgresError::Data(format!(
                    "cannot encode Float8 as binary OID {target_oid}"
                )));
            }
        },
        (PgValue::Float8(v), Format::Text) => {
            let s = if v.is_nan() {
                "NaN".to_string()
            } else if *v == f64::INFINITY {
                "Infinity".to_string()
            } else if *v == f64::NEG_INFINITY {
                "-Infinity".to_string()
            } else if *v == 0.0 && v.is_sign_negative() {
                "-0.0".to_string()
            } else {
                v.to_string()
            };
            out.put_slice(s.as_bytes());
        }
        (PgValue::Text(s), Format::Binary) => {
            if s.as_bytes().contains(&0) {
                return Err(PostgresError::Data(
                    "PostgreSQL text value cannot contain embedded NUL byte".to_string(),
                ));
            }
            let is_enum = matches!(
                catalog.type_info(resolved_target),
                Some(TypeInfo {
                    kind: TypeKind::Enum,
                    ..
                })
            );
            match resolved_target {
                TEXT_OID | VARCHAR_OID | BPCHAR_OID | NAME_OID | XML_OID | UNKNOWN_OID => {
                    out.put_slice(s.as_bytes());
                }
                _ if is_enum => {
                    out.put_slice(s.as_bytes());
                }
                _ => {
                    return Err(PostgresError::Data(format!(
                        "cannot encode Text as binary OID {target_oid}"
                    )));
                }
            }
        }
        (PgValue::Text(s), Format::Text) => {
            if s.as_bytes().contains(&0) {
                return Err(PostgresError::Data(
                    "PostgreSQL text value cannot contain embedded NUL byte".to_string(),
                ));
            }
            out.put_slice(s.as_bytes());
        }
        (PgValue::Bytes(b), Format::Binary) => {
            if resolved_target != BYTEA_OID {
                return Err(PostgresError::Data(format!(
                    "cannot encode Bytes as binary OID {target_oid}"
                )));
            }
            out.put_slice(b);
        }
        (PgValue::Bytes(b), Format::Text) => {
            encode_bytea_hex(b, out);
        }
        (PgValue::Uuid(u), Format::Binary) => {
            if resolved_target != UUID_OID {
                return Err(PostgresError::Data(format!(
                    "cannot encode Uuid as binary OID {target_oid}"
                )));
            }
            out.put_slice(u);
        }
        (PgValue::Uuid(u), Format::Text) => {
            out.put_slice(format_uuid_hyphenated(u).as_bytes());
        }
        (PgValue::Numeric(n), Format::Binary) => {
            if resolved_target != NUMERIC_OID {
                return Err(PostgresError::Data(format!(
                    "cannot encode Numeric as binary OID {target_oid}"
                )));
            }
            numeric::encode_numeric_binary(n, out)?;
        }
        (PgValue::Numeric(n), Format::Text) => {
            out.put_slice(numeric::encode_numeric_text(n).as_bytes());
        }
        (PgValue::Date(days), Format::Binary) => {
            if resolved_target != DATE_OID {
                return Err(PostgresError::Data(format!(
                    "cannot encode Date as binary OID {target_oid}"
                )));
            }
            temporal::encode_date_binary(*days, out)?;
        }
        (PgValue::Time(micros), Format::Binary) => {
            if resolved_target != TIME_OID {
                return Err(PostgresError::Data(format!(
                    "cannot encode Time as binary OID {target_oid}"
                )));
            }
            temporal::encode_time_binary(*micros, out)?;
        }
        (PgValue::Timestamp(micros), Format::Binary) => {
            if resolved_target != TIMESTAMP_OID {
                return Err(PostgresError::Data(format!(
                    "cannot encode naive Timestamp as binary OID {target_oid} (expected {TIMESTAMP_OID})"
                )));
            }
            temporal::encode_timestamp_binary(*micros, out)?;
        }
        (PgValue::TimestampTz(micros), Format::Binary) => {
            if resolved_target != TIMESTAMPTZ_OID {
                return Err(PostgresError::Data(format!(
                    "cannot encode TimestampTz as binary OID {target_oid} (expected {TIMESTAMPTZ_OID})"
                )));
            }
            temporal::encode_timestamp_binary(*micros, out)?;
        }
        (
            PgValue::Date(_)
            | PgValue::Time(_)
            | PgValue::Timestamp(_)
            | PgValue::TimestampTz(_)
            | PgValue::TemporalText { .. },
            Format::Text,
        ) => {
            if matches!(value, PgValue::Timestamp(_))
                && resolved_target != 0
                && resolved_target != TIMESTAMP_OID
            {
                return Err(PostgresError::Data(format!(
                    "cannot encode naive Timestamp as text OID {target_oid}"
                )));
            }
            if matches!(value, PgValue::TimestampTz(_))
                && resolved_target != 0
                && resolved_target != TIMESTAMPTZ_OID
            {
                return Err(PostgresError::Data(format!(
                    "cannot encode TimestampTz as text OID {target_oid}"
                )));
            }
            let rendered = datetime_text::encode_temporal_text(value)?;
            out.put_slice(rendered.as_bytes());
        }
        (PgValue::TemporalText { .. }, Format::Binary) => {
            return Err(PostgresError::Data(
                "unresolved TemporalText (wire_text) values are output-only and cannot be bound"
                    .to_string(),
            ));
        }
        (
            PgValue::Interval {
                months,
                days,
                microseconds,
            },
            Format::Binary,
        ) => {
            if resolved_target != INTERVAL_OID {
                return Err(PostgresError::Data(format!(
                    "cannot encode Interval as binary OID {target_oid}"
                )));
            }
            temporal::encode_interval_binary(*months, *days, *microseconds, out)?;
        }
        (
            PgValue::Interval {
                months,
                days,
                microseconds,
            },
            Format::Text,
        ) => {
            temporal::validate_interval_parts(*months, *days, *microseconds)?;
            let s = interval_text::encode_interval_text(*months, *days, *microseconds);
            out.put_slice(s.as_bytes());
        }
        (PgValue::BitString { data, bit_length }, Format::Binary) => {
            if resolved_target != BIT_OID && resolved_target != VARBIT_OID {
                return Err(PostgresError::Data(format!(
                    "cannot encode BitString as binary OID {target_oid}"
                )));
            }
            if *bit_length < 0 {
                return Err(PostgresError::Data(format!(
                    "BitString bit_length must be >= 0, got {bit_length}"
                )));
            }
            let encoded =
                encode_pgvector_bit(data, *bit_length as usize).map_err(PostgresError::Data)?;
            out.put_slice(&encoded);
        }
        (PgValue::BitString { data, bit_length }, Format::Text) => {
            if resolved_target != 0 && resolved_target != BIT_OID && resolved_target != VARBIT_OID {
                return Err(PostgresError::Data(format!(
                    "cannot encode BitString as text OID {target_oid}"
                )));
            }
            encode_bitstring_text(data, *bit_length, out)?;
        }
        (PgValue::Vector { values, kind }, Format::Binary) => {
            let expected_ext = match kind {
                VectorKind::Vector => "vector",
                VectorKind::HalfVec => "halfvec",
            };
            let matches_ext = matches!(
                catalog.type_info(resolved_target),
                Some(TypeInfo {
                    kind: TypeKind::Extension { name, .. },
                    ..
                }) if name == expected_ext
            );
            if !matches_ext {
                return Err(PostgresError::Data(format!(
                    "cannot encode {kind:?} as binary OID {target_oid} (expected discovered {expected_ext} OID)"
                )));
            }
            let encoded = match kind {
                VectorKind::Vector => encode_pgvector_f32(values),
                VectorKind::HalfVec => encode_pgvector_f16(values),
            }
            .map_err(PostgresError::Data)?;
            out.put_slice(&encoded);
        }
        (PgValue::Vector { values, kind }, Format::Text) => {
            let expected_ext = match kind {
                VectorKind::Vector => "vector",
                VectorKind::HalfVec => "halfvec",
            };
            if resolved_target != 0 {
                let matches_ext = matches!(
                    catalog.type_info(resolved_target),
                    Some(TypeInfo {
                        kind: TypeKind::Extension { name, .. },
                        ..
                    }) if name == expected_ext
                );
                if !matches_ext {
                    return Err(PostgresError::Data(format!(
                        "cannot encode {kind:?} as text OID {target_oid} (expected {expected_ext})"
                    )));
                }
            }
            encode_vector_text(values, *kind, out)?;
        }
        (PgValue::Json(raw_json), Format::Binary) => match resolved_target {
            JSON_OID => json::encode_json_binary(raw_json, out, ctx)?,
            JSONB_OID => json::encode_jsonb_binary(raw_json, out, ctx)?,
            _ => {
                return Err(PostgresError::Data(format!(
                    "cannot encode Json as binary OID {target_oid}"
                )));
            }
        },
        (PgValue::Json(raw_json), Format::Text) => {
            let for_jsonb = resolved_target == JSONB_OID || resolved_target == 0;
            json::encode_json_text(raw_json, for_jsonb, out, ctx)?;
        }
        (PgValue::Array { element_oid, .. }, Format::Binary) => {
            let expected_elem_oid = if resolved_target != 0 {
                match catalog.type_info(resolved_target) {
                    Some(TypeInfo {
                        kind: TypeKind::Array { element_oid: e, .. },
                        ..
                    }) => *e,
                    _ => {
                        return Err(PostgresError::Data(format!(
                            "cannot encode Array as non-array binary OID {target_oid}"
                        )));
                    }
                }
            } else {
                *element_oid
            };
            array::encode_array_binary(
                value,
                resolved_target,
                expected_elem_oid,
                out,
                ctx,
                catalog,
                depth,
            )?;
        }
        (PgValue::Array { element_oid, .. }, Format::Text) => {
            let (expected_elem_oid, delimiter) = if resolved_target != 0 {
                match catalog.type_info(resolved_target) {
                    Some(TypeInfo {
                        kind:
                            TypeKind::Array {
                                element_oid: e,
                                delimiter: d,
                            },
                        ..
                    }) => (*e, *d),
                    _ => {
                        return Err(PostgresError::Data(format!(
                            "cannot encode Array as non-array text OID {target_oid}"
                        )));
                    }
                }
            } else {
                let delim = catalog
                    .type_info(*element_oid)
                    .map(|ti| ti.delimiter)
                    .unwrap_or(b',');
                (*element_oid, delim)
            };
            array_text::encode_array_text(
                value,
                expected_elem_oid,
                delimiter,
                out,
                ctx,
                catalog,
                depth,
            )?;
        }
        (PgValue::Composite { .. }, Format::Binary) => {
            composite::encode_composite_binary(value, resolved_target, out, ctx, catalog, depth)?;
        }
        (PgValue::Composite { .. }, Format::Text) => {
            composite::encode_composite_text(value, resolved_target, out, ctx, catalog, depth)?;
        }
        (PgValue::Null, _) => unreachable!("handled above"),
    }

    if out.len() - start_len > ctx.max_field_bytes {
        out.truncate(start_len);
        return Err(PostgresError::Data(format!(
            "encoded parameter exceeds max_field_bytes {}",
            ctx.max_field_bytes
        )));
    }
    Ok(true)
}
