//! Shared PostgreSQL v3 codecs, OIDs, `TypeCatalog`, pooler topology rules, binary `JSONB`,
//! `PGCOPY`, pgvector codecs, and Arrow row encoders.

use bytes::{BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};

#[cfg(feature = "arrow-ffi")]
pub mod arrow_encode;
pub mod error;
pub mod numeric;
pub mod oids;
pub mod temporal;
pub mod types;

#[cfg(feature = "arrow-ffi")]
pub use arrow_encode::{
    BoundBatchEncoder, BoundColumnEncoder, BoundColumnSpec, BoundTextBatchEncoder,
    GENERIC_MAX_LENGTH_KEY, PG_MAX_VARCHAR_LEN, POSTGRES_FIELD_ENCODING_KEY,
    POSTGRES_FIELD_OID_KEY, POSTGRES_FIELD_TYPE_NAME_KEY, POSTGRES_FIELD_TYPMOD_KEY,
    PgDataRowEncoder, PgTypeDescriptor, VERTEBRA_PG_MAX_LENGTH_KEY, arrow_field_to_pg_type,
};
pub use error::PgCodecError;
pub use numeric::{
    MAX_DSCALE, MAX_NUMERIC_DIGITS, NUMERIC_NAN, NUMERIC_NEG, NUMERIC_NINF, NUMERIC_PINF,
    NUMERIC_POS, decode_numeric_binary, decode_numeric_text, encode_decimal128_binary,
    encode_decimal128_text, encode_i128_as_numeric_binary, encode_numeric_binary,
    encode_numeric_text, encode_numeric_text_into, normalize_finite_parts,
    numeric_from_decimal_parts,
};
#[cfg(feature = "arrow-ffi")]
pub use numeric::{encode_decimal256_binary, encode_decimal256_text};
pub use oids::{
    BIT_ARRAY_OID, BIT_OID, BOOL_ARRAY_OID, BOOL_OID, BOX_ARRAY_OID, BOX_OID, BPCHAR_ARRAY_OID,
    BPCHAR_OID, BYTEA_ARRAY_OID, BYTEA_OID, BinaryTargetKind, CHAR_ARRAY_OID, CID_ARRAY_OID,
    CID_OID, DATE_ARRAY_OID, DATE_OID, DEFAULT_MAX_FIELD_BYTES, DEFAULT_MAX_NESTING_DEPTH,
    DictKeyType, FLOAT4_ARRAY_OID, FLOAT4_OID, FLOAT8_ARRAY_OID, FLOAT8_OID, FloatTargetKind,
    Format, INT2_ARRAY_OID, INT2_OID, INT4_ARRAY_OID, INT4_OID, INT8_ARRAY_OID, INT8_OID,
    INTERVAL_ARRAY_OID, INTERVAL_OID, IntTargetKind, JSON_ARRAY_OID, JSON_OID, JSONB_ARRAY_OID,
    JSONB_OID, MILLIS_PER_DAY, NAME_ARRAY_OID, NAME_OID, NUMERIC_ARRAY_OID, NUMERIC_OID,
    OID_ARRAY_OID, OID_OID, PG_DATE_NEG_INF, PG_DATE_POS_INF, PG_INTERVAL_NEG_INF,
    PG_INTERVAL_POS_INF, PG_TIME_MAX_MICROS, PG_TS_NEG_INF, PG_TS_POS_INF, PgNumeric,
    RECORD_ARRAY_OID, RECORD_OID, REGPROC_ARRAY_OID, REGPROC_OID, StringTargetKind, TEXT_ARRAY_OID,
    TEXT_OID, TIME_ARRAY_OID, TIME_OID, TIMESTAMP_ARRAY_OID, TIMESTAMP_OID, TIMESTAMPTZ_ARRAY_OID,
    TIMESTAMPTZ_OID, TemporalKind, TemporalStructTarget, UNIX_TO_PG_EPOCH_DAYS,
    UNIX_TO_PG_EPOCH_MICROS, UNKNOWN_OID, UUID_ARRAY_OID, UUID_OID, VARBIT_ARRAY_OID, VARBIT_OID,
    VARCHAR_ARRAY_OID, VARCHAR_OID, VectorKind, XID_ARRAY_OID, XID_OID, XML_ARRAY_OID, XML_OID,
    array_oid_for_element,
};
pub use temporal::{
    PG_DATE_MAX_FINITE, PG_DATE_MIN_FINITE, PG_TS_MAX_FINITE, PG_TS_MIN_FINITE, days_in_month,
    decode_date_binary, decode_interval_binary, decode_time_binary, decode_timestamp_binary,
    encode_date_binary, encode_date_text_into, encode_interval_binary, encode_interval_text_into,
    encode_time_binary, encode_time_text_into, encode_timestamp_binary, encode_timestamp_text_into,
    is_leap_year, pg_days_to_ymd, validate_date_days, validate_interval_parts,
    validate_time_micros, validate_timestamp_micros, ymd_to_pg_days,
};
pub use types::{
    BUILTIN_CATALOG, CodecContext, CompositeField, MAX_DOMAIN_DEPTH, ParameterMap, TypeCatalog,
    TypeInfo, TypeKind, format_for_oid, format_for_oid_with_catalog, supports_binary_with_catalog,
};

/// Canonical 11-byte PostgreSQL binary `COPY` stream header signature.
pub const PGCOPY_SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";

/// PostgreSQL connection pooler topology mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PoolerMode {
    /// Direct connection to PostgreSQL primary/replica (`5432`) or session-mode pooler.
    Direct,
    /// Traditional PgBouncer in `pool_mode = transaction` without protocol-level prepared statement multiplexing.
    PgBouncerTransaction,
    /// PgCat transaction pooler supporting protocol-level prepared statement rewriting.
    PgCat,
    /// Supavisor transaction pooler supporting protocol-level prepared statement multiplexing.
    Supavisor,
}

impl PoolerMode {
    /// Parse a pooler mode name (`"direct"`, `"transaction"`, `"pgbouncer_transaction"`, `"pgcat"`, `"supavisor"`).
    pub fn parse(mode: &str) -> Self {
        match mode.trim().to_ascii_lowercase().as_str() {
            "transaction" | "pgbouncer" | "pgbouncer_transaction" | "statement" => {
                Self::PgBouncerTransaction
            }
            "pgcat" => Self::PgCat,
            "supavisor" | "pgdog" => Self::Supavisor,
            _ => Self::Direct,
        }
    }

    /// Return `true` if the pooler mode safely supports protocol-level (`Parse`/`Bind`) prepared statements.
    pub const fn supports_protocol_prepared_statements(&self) -> bool {
        match self {
            Self::Direct | Self::PgCat | Self::Supavisor => true,
            Self::PgBouncerTransaction => false,
        }
    }

    /// Return `true` if the connection requires `DISCARD ALL` when returned to the pool.
    pub const fn requires_discard_all_on_release(&self) -> bool {
        matches!(self, Self::Direct)
    }

    /// Return the connection reset SQL statement for this pooler mode.
    pub const fn reset_query(&self) -> &'static str {
        if self.requires_discard_all_on_release() {
            "DISCARD ALL"
        } else {
            ""
        }
    }
}

/// Compute per-worker database pool size from a total cluster connection budget.
pub fn compute_worker_pool_budget(
    total_budget: usize,
    replica_count: usize,
    workers_per_replica: usize,
    reserved_admin_connections: usize,
) -> usize {
    let usable = total_budget.saturating_sub(reserved_admin_connections);
    let total_shards = replica_count
        .max(1)
        .saturating_mul(workers_per_replica.max(1));
    (usable / total_shards).max(1)
}

/// Strip the 1-byte PostgreSQL binary `JSONB` version header (`0x01`) with zero copy.
pub fn strip_pg_jsonb_header(raw: &[u8]) -> Result<&[u8], &'static str> {
    if raw.is_empty() {
        return Err("empty PostgreSQL binary JSONB payload");
    }
    if raw[0] != 0x01 {
        return Err("unsupported PostgreSQL binary JSONB version byte (expected 0x01)");
    }
    Ok(&raw[1..])
}

/// Prepend the 1-byte PostgreSQL binary `JSONB` version header (`0x01`) to UTF-8 JSON bytes.
pub fn encode_pg_jsonb(json_bytes: &[u8]) -> Bytes {
    let mut buf = BytesMut::with_capacity(1 + json_bytes.len());
    buf.put_u8(0x01);
    buf.extend_from_slice(json_bytes);
    buf.freeze()
}

/// Validate that `raw` is a complete UTF-8 RFC 8259 JSON document within `max_depth`.
///
/// Numbers are validated lexically so integers > `2^53` never lose precision through `f64`.
/// If `forbid_unicode_nul` is `true` (`JSONB`), `\u0000` escapes inside strings are rejected.
pub fn validate_json_bytes_strict(
    raw: &[u8],
    max_depth: usize,
    forbid_unicode_nul: bool,
) -> Result<&str, PgCodecError> {
    let text = std::str::from_utf8(raw)
        .map_err(|e| PgCodecError::Data(format!("JSON payload is not valid UTF-8: {e}")))?;
    if text.as_bytes().contains(&0) {
        return Err(PgCodecError::Data(
            "JSON payload contains embedded NUL byte".to_string(),
        ));
    }
    let bytes = text.as_bytes();
    let mut pos = skip_json_ws(bytes, 0);
    if pos >= bytes.len() {
        return Err(PgCodecError::Data("JSON payload is empty".to_string()));
    }
    pos = parse_json_value(bytes, pos, 0, max_depth, forbid_unicode_nul)?;
    pos = skip_json_ws(bytes, pos);
    if pos != bytes.len() {
        return Err(PgCodecError::Data(
            "JSON payload has trailing tokens after root value".to_string(),
        ));
    }
    Ok(text)
}

fn skip_json_ws(bytes: &[u8], mut pos: usize) -> usize {
    while pos < bytes.len() && matches!(bytes[pos], b' ' | b'\t' | b'\r' | b'\n') {
        pos += 1;
    }
    pos
}

fn parse_json_value(
    bytes: &[u8],
    pos: usize,
    depth: usize,
    max_depth: usize,
    forbid_unicode_nul: bool,
) -> Result<usize, PgCodecError> {
    if pos >= bytes.len() {
        return Err(PgCodecError::Data("unexpected EOF in JSON".to_string()));
    }
    match bytes[pos] {
        b'"' => parse_json_string(bytes, pos, forbid_unicode_nul),
        b'{' => {
            let next_depth = depth + 1;
            if next_depth > max_depth {
                return Err(PgCodecError::Data(format!(
                    "JSON nesting depth {next_depth} exceeds max_nesting_depth {max_depth}"
                )));
            }
            let mut idx = skip_json_ws(bytes, pos + 1);
            if idx < bytes.len() && bytes[idx] == b'}' {
                return Ok(idx + 1);
            }
            loop {
                if idx >= bytes.len() || bytes[idx] != b'"' {
                    return Err(PgCodecError::Data(
                        "expected string key in JSON object".to_string(),
                    ));
                }
                idx = parse_json_string(bytes, idx, forbid_unicode_nul)?;
                idx = skip_json_ws(bytes, idx);
                if idx >= bytes.len() || bytes[idx] != b':' {
                    return Err(PgCodecError::Data(
                        "expected ':' after JSON object key".to_string(),
                    ));
                }
                idx = skip_json_ws(bytes, idx + 1);
                idx = parse_json_value(bytes, idx, next_depth, max_depth, forbid_unicode_nul)?;
                idx = skip_json_ws(bytes, idx);
                if idx >= bytes.len() {
                    return Err(PgCodecError::Data("unterminated JSON object".to_string()));
                }
                match bytes[idx] {
                    b',' => {
                        idx = skip_json_ws(bytes, idx + 1);
                        if idx < bytes.len() && bytes[idx] == b'}' {
                            return Err(PgCodecError::Data(
                                "trailing comma in JSON object".to_string(),
                            ));
                        }
                    }
                    b'}' => return Ok(idx + 1),
                    _ => {
                        return Err(PgCodecError::Data(
                            "expected ',' or '}' in JSON object".to_string(),
                        ));
                    }
                }
            }
        }
        b'[' => {
            let next_depth = depth + 1;
            if next_depth > max_depth {
                return Err(PgCodecError::Data(format!(
                    "JSON nesting depth {next_depth} exceeds max_nesting_depth {max_depth}"
                )));
            }
            let mut idx = skip_json_ws(bytes, pos + 1);
            if idx < bytes.len() && bytes[idx] == b']' {
                return Ok(idx + 1);
            }
            loop {
                idx = parse_json_value(bytes, idx, next_depth, max_depth, forbid_unicode_nul)?;
                idx = skip_json_ws(bytes, idx);
                if idx >= bytes.len() {
                    return Err(PgCodecError::Data("unterminated JSON array".to_string()));
                }
                match bytes[idx] {
                    b',' => {
                        idx = skip_json_ws(bytes, idx + 1);
                        if idx < bytes.len() && bytes[idx] == b']' {
                            return Err(PgCodecError::Data(
                                "trailing comma in JSON array".to_string(),
                            ));
                        }
                    }
                    b']' => return Ok(idx + 1),
                    _ => {
                        return Err(PgCodecError::Data(
                            "expected ',' or ']' in JSON array".to_string(),
                        ));
                    }
                }
            }
        }
        b't' => {
            if bytes.get(pos..pos + 4) == Some(b"true") {
                Ok(pos + 4)
            } else {
                Err(PgCodecError::Data("invalid JSON literal".to_string()))
            }
        }
        b'f' => {
            if bytes.get(pos..pos + 5) == Some(b"false") {
                Ok(pos + 5)
            } else {
                Err(PgCodecError::Data("invalid JSON literal".to_string()))
            }
        }
        b'n' => {
            if bytes.get(pos..pos + 4) == Some(b"null") {
                Ok(pos + 4)
            } else {
                Err(PgCodecError::Data("invalid JSON literal".to_string()))
            }
        }
        b'-' | b'0'..=b'9' => parse_json_number(bytes, pos),
        _ => Err(PgCodecError::Data(
            "unexpected token in JSON payload".to_string(),
        )),
    }
}

fn parse_json_hex4(slice: &[u8]) -> Result<u16, PgCodecError> {
    if slice.len() != 4 {
        return Err(PgCodecError::Data(
            "truncated \\uXXXX escape in JSON string".to_string(),
        ));
    }
    let mut val = 0u16;
    for &b in slice {
        let d = match b {
            b'0'..=b'9' => u16::from(b - b'0'),
            b'a'..=b'f' => u16::from(b - b'a' + 10),
            b'A'..=b'F' => u16::from(b - b'A' + 10),
            _ => {
                return Err(PgCodecError::Data(
                    "invalid hex digit in \\uXXXX JSON escape".to_string(),
                ));
            }
        };
        val = (val << 4) | d;
    }
    Ok(val)
}

fn parse_json_string(
    bytes: &[u8],
    pos: usize,
    forbid_unicode_nul: bool,
) -> Result<usize, PgCodecError> {
    let mut idx = pos + 1;
    while idx < bytes.len() {
        let b = bytes[idx];
        if b == b'"' {
            return Ok(idx + 1);
        }
        if b < 0x20 {
            return Err(PgCodecError::Data(
                "unescaped control character in JSON string".to_string(),
            ));
        }
        if b == b'\\' {
            idx += 1;
            if idx >= bytes.len() {
                return Err(PgCodecError::Data(
                    "unterminated escape in JSON string".to_string(),
                ));
            }
            match bytes[idx] {
                b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => {
                    idx += 1;
                }
                b'u' => {
                    let code = parse_json_hex4(bytes.get(idx + 1..idx + 5).unwrap_or(&[]))?;
                    idx += 5;
                    if forbid_unicode_nul && code == 0 {
                        return Err(PgCodecError::Data(
                            "PostgreSQL JSONB forbids \\u0000 inside strings".to_string(),
                        ));
                    }
                    if (0xD800..=0xDBFF).contains(&code) {
                        if bytes.get(idx..idx + 2) != Some(b"\\u") {
                            return Err(PgCodecError::Data(
                                "unpaired high UTF-16 surrogate in JSON string".to_string(),
                            ));
                        }
                        let low = parse_json_hex4(bytes.get(idx + 2..idx + 6).unwrap_or(&[]))?;
                        if !(0xDC00..=0xDFFF).contains(&low) {
                            return Err(PgCodecError::Data(
                                "invalid low UTF-16 surrogate in JSON string".to_string(),
                            ));
                        }
                        idx += 6;
                    } else if (0xDC00..=0xDFFF).contains(&code) {
                        return Err(PgCodecError::Data(
                            "unpaired low UTF-16 surrogate in JSON string".to_string(),
                        ));
                    }
                }
                _ => {
                    return Err(PgCodecError::Data(
                        "invalid escape sequence in JSON string".to_string(),
                    ));
                }
            }
        } else {
            idx += 1;
        }
    }
    Err(PgCodecError::Data("unterminated JSON string".to_string()))
}

fn parse_json_number(bytes: &[u8], mut idx: usize) -> Result<usize, PgCodecError> {
    if bytes[idx] == b'-' {
        idx += 1;
        if idx >= bytes.len() {
            return Err(PgCodecError::Data("incomplete JSON number".to_string()));
        }
    }
    match bytes[idx] {
        b'0' => {
            idx += 1;
            if idx < bytes.len() && bytes[idx].is_ascii_digit() {
                return Err(PgCodecError::Data(
                    "JSON numbers cannot have leading zeros".to_string(),
                ));
            }
        }
        b'1'..=b'9' => {
            idx += 1;
            while idx < bytes.len() && bytes[idx].is_ascii_digit() {
                idx += 1;
            }
        }
        _ => {
            return Err(PgCodecError::Data("invalid JSON number".to_string()));
        }
    }
    if idx < bytes.len() && bytes[idx] == b'.' {
        idx += 1;
        let frac_start = idx;
        while idx < bytes.len() && bytes[idx].is_ascii_digit() {
            idx += 1;
        }
        if idx == frac_start {
            return Err(PgCodecError::Data(
                "JSON number missing digits after decimal point".to_string(),
            ));
        }
    }
    if idx < bytes.len() && (bytes[idx] == b'e' || bytes[idx] == b'E') {
        idx += 1;
        if idx < bytes.len() && (bytes[idx] == b'+' || bytes[idx] == b'-') {
            idx += 1;
        }
        let exp_start = idx;
        while idx < bytes.len() && bytes[idx].is_ascii_digit() {
            idx += 1;
        }
        if idx == exp_start {
            return Err(PgCodecError::Data(
                "JSON number missing exponent digits".to_string(),
            ));
        }
    }
    Ok(idx)
}

/// Encode a validated JSON payload for PostgreSQL binary `JSON` (`OID 114`).
pub fn encode_json_binary(
    json: &[u8],
    out: &mut BytesMut,
    ctx: &CodecContext,
) -> Result<(), PgCodecError> {
    validate_json_bytes_strict(json, ctx.max_nesting_depth, false)?;
    out.put_slice(json);
    Ok(())
}

/// Encode a validated JSON payload for PostgreSQL binary `JSONB` (`OID 3802`, prepending `0x01`).
pub fn encode_jsonb_binary(
    json: &[u8],
    out: &mut BytesMut,
    ctx: &CodecContext,
) -> Result<(), PgCodecError> {
    validate_json_bytes_strict(json, ctx.max_nesting_depth, true)?;
    out.put_u8(0x01);
    out.put_slice(json);
    Ok(())
}

/// Encode a validated JSON payload for PostgreSQL text `JSON` (`114`) or `JSONB` (`3802`).
pub fn encode_json_text(
    json: &[u8],
    for_jsonb: bool,
    out: &mut BytesMut,
    ctx: &CodecContext,
) -> Result<(), PgCodecError> {
    validate_json_bytes_strict(json, ctx.max_nesting_depth, for_jsonb)?;
    out.put_slice(json);
    Ok(())
}

/// Encode rows into a PostgreSQL binary `COPY` stream (`PGCOPY\n\xff\r\n\0` + flags + rows + `-1i16` trailer).
pub fn encode_pgcopy_binary_rows(rows: &[Vec<Option<Vec<u8>>>]) -> Bytes {
    let mut buf = BytesMut::with_capacity(64 + rows.len() * 32);
    buf.extend_from_slice(PGCOPY_SIGNATURE);
    buf.put_u32(0); // flags field
    buf.put_u32(0); // header extension area length

    for row in rows {
        buf.put_i16(row.len() as i16);
        for col in row {
            match col {
                Some(bytes) => {
                    buf.put_i32(bytes.len() as i32);
                    buf.extend_from_slice(bytes);
                }
                None => {
                    buf.put_i32(-1);
                }
            }
        }
    }
    buf.put_i16(-1); // file trailer
    buf.freeze()
}

/// Decode a PostgreSQL binary `COPY` stream (`PGCOPY\n\xff\r\n\0`) into rows of optional byte vectors.
pub fn decode_pgcopy_binary_rows(buf: &[u8]) -> Result<Vec<Vec<Option<Vec<u8>>>>, String> {
    if buf.len() < PGCOPY_SIGNATURE.len() || &buf[..PGCOPY_SIGNATURE.len()] != PGCOPY_SIGNATURE {
        return Err("invalid PGCOPY binary signature".to_string());
    }
    if buf.len() < PGCOPY_SIGNATURE.len() + 8 {
        return Err("truncated PGCOPY binary header".to_string());
    }

    let sig_len = PGCOPY_SIGNATURE.len();
    let _flags = u32::from_be_bytes([
        buf[sig_len],
        buf[sig_len + 1],
        buf[sig_len + 2],
        buf[sig_len + 3],
    ]);
    let ext_len = u32::from_be_bytes([
        buf[sig_len + 4],
        buf[sig_len + 5],
        buf[sig_len + 6],
        buf[sig_len + 7],
    ]) as usize;

    let mut pos = sig_len + 8 + ext_len;
    if pos > buf.len() {
        return Err("corrupted PGCOPY header extension length".to_string());
    }

    let mut rows = Vec::new();
    while pos + 2 <= buf.len() {
        let field_count = i16::from_be_bytes([buf[pos], buf[pos + 1]]);
        pos += 2;
        if field_count == -1 {
            return Ok(rows);
        }
        if field_count < -1 {
            return Err(format!("invalid PGCOPY field count: {field_count}"));
        }

        let count = field_count as usize;
        let mut row = Vec::with_capacity(count);
        for _ in 0..count {
            if pos + 4 > buf.len() {
                return Err("truncated PGCOPY field length".to_string());
            }
            let col_len = i32::from_be_bytes([buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]]);
            pos += 4;
            if col_len == -1 {
                row.push(None);
            } else if col_len < -1 {
                return Err(format!("invalid negative PGCOPY column length: {col_len}"));
            } else {
                let len = col_len as usize;
                if pos + len > buf.len() {
                    return Err("truncated PGCOPY column payload".to_string());
                }
                row.push(Some(buf[pos..pos + len].to_vec()));
                pos += len;
            }
        }
        rows.push(row);
    }

    Err("missing PGCOPY -1 trailer".to_string())
}

/// Maximum allowed dimension for `pgvector` `vector` and `halfvec` values (`16000`).
pub const PGVECTOR_MAX_DIM: usize = 16_000;

/// Encode a `pgvector` binary `vector` (`[u16 dim BE][u16 unused=0 BE][f32 BE; dim]`).
pub fn encode_pgvector_f32(values: &[f32]) -> Result<Vec<u8>, String> {
    if values.is_empty() {
        return Err("pgvector must have at least 1 dimension".to_string());
    }
    if values.len() > PGVECTOR_MAX_DIM {
        return Err(format!(
            "pgvector dimension {} exceeds PGVECTOR_MAX_DIM ({PGVECTOR_MAX_DIM})",
            values.len()
        ));
    }
    let mut out = Vec::with_capacity(4 + values.len() * 4);
    out.extend_from_slice(&(values.len() as u16).to_be_bytes());
    out.extend_from_slice(&0u16.to_be_bytes());
    for &v in values {
        if !v.is_finite() {
            return Err("pgvector does not allow NaN or infinite values".to_string());
        }
        out.extend_from_slice(&v.to_be_bytes());
    }
    Ok(out)
}

/// Decode a `pgvector` binary `vector` (`[u16 dim BE][u16 unused=0 BE][f32 BE; dim]`).
pub fn decode_pgvector_f32(buf: &[u8]) -> Result<Vec<f32>, String> {
    if buf.len() < 4 {
        return Err("pgvector binary buffer too short (< 4 bytes)".to_string());
    }
    let dim = u16::from_be_bytes([buf[0], buf[1]]) as usize;
    let unused = u16::from_be_bytes([buf[2], buf[3]]);
    if unused != 0 {
        return Err(format!(
            "pgvector unused header field must be 0, got {unused}"
        ));
    }
    if !(1..=PGVECTOR_MAX_DIM).contains(&dim) {
        return Err(format!(
            "pgvector dimension {dim} is out of valid range 1..={PGVECTOR_MAX_DIM}"
        ));
    }
    let expected = 4 + dim * 4;
    if buf.len() != expected {
        return Err(format!(
            "pgvector byte length {} does not match expected {expected} for dim {dim}",
            buf.len()
        ));
    }
    let mut out = Vec::with_capacity(dim);
    for &chunk in buf[4..].as_chunks::<4>().0 {
        let v = f32::from_be_bytes(chunk);
        if !v.is_finite() {
            return Err("pgvector binary payload contains non-finite float".to_string());
        }
        out.push(v);
    }
    Ok(out)
}

/// Encode a `pgvector` binary `halfvec` (`[u16 dim BE][u16 unused=0 BE][f16 BE; dim]`).
pub fn encode_pgvector_f16(values: &[f32]) -> Result<Vec<u8>, String> {
    if values.is_empty() {
        return Err("halfvec must have at least 1 dimension".to_string());
    }
    if values.len() > PGVECTOR_MAX_DIM {
        return Err(format!(
            "halfvec dimension {} exceeds PGVECTOR_MAX_DIM ({PGVECTOR_MAX_DIM})",
            values.len()
        ));
    }
    let mut out = Vec::with_capacity(4 + values.len() * 2);
    out.extend_from_slice(&(values.len() as u16).to_be_bytes());
    out.extend_from_slice(&0u16.to_be_bytes());
    for &v in values {
        if !v.is_finite() {
            return Err("halfvec does not allow NaN or infinite values".to_string());
        }
        let h = half::f16::from_f32(v);
        if !h.is_finite() {
            return Err(format!(
                "halfvec value {v} overflowed finite IEEE-754 binary16"
            ));
        }
        out.extend_from_slice(&h.to_bits().to_be_bytes());
    }
    Ok(out)
}

/// Decode a `pgvector` binary `halfvec` (`[u16 dim BE][u16 unused=0 BE][f16 BE; dim]`).
pub fn decode_pgvector_f16(buf: &[u8]) -> Result<Vec<f32>, String> {
    if buf.len() < 4 {
        return Err("halfvec binary buffer too short (< 4 bytes)".to_string());
    }
    let dim = u16::from_be_bytes([buf[0], buf[1]]) as usize;
    let unused = u16::from_be_bytes([buf[2], buf[3]]);
    if unused != 0 {
        return Err(format!(
            "halfvec unused header field must be 0, got {unused}"
        ));
    }
    if !(1..=PGVECTOR_MAX_DIM).contains(&dim) {
        return Err(format!(
            "halfvec dimension {dim} is out of valid range 1..={PGVECTOR_MAX_DIM}"
        ));
    }
    let expected = 4 + dim * 2;
    if buf.len() != expected {
        return Err(format!(
            "halfvec byte length {} does not match expected {expected} for dim {dim}",
            buf.len()
        ));
    }
    let mut out = Vec::with_capacity(dim);
    for &chunk in buf[4..].as_chunks::<2>().0 {
        let h = half::f16::from_bits(u16::from_be_bytes(chunk));
        if !h.is_finite() {
            return Err("halfvec binary payload contains non-finite float".to_string());
        }
        out.push(h.to_f32());
    }
    Ok(out)
}

/// Encode a PostgreSQL / `pgvector` binary `bit` (`VARBIT`: `[i32 bit_len BE][u8; ceil(bit_len / 8)]`).
pub fn encode_pgvector_bit(packed_bytes: &[u8], bit_len: usize) -> Result<Vec<u8>, String> {
    let bit_len_i32 =
        i32::try_from(bit_len).map_err(|_| format!("bit_len {bit_len} exceeds i32::MAX"))?;
    let expected_bytes = bit_len.div_ceil(8);
    if packed_bytes.len() != expected_bytes {
        return Err(format!(
            "packed_bytes length {} does not match bit_len {bit_len} (expected {expected_bytes})",
            packed_bytes.len()
        ));
    }
    let rem = bit_len % 8;
    if rem != 0
        && let Some(&last) = packed_bytes.last()
        && (last & ((1u8 << (8 - rem)) - 1)) != 0
    {
        return Err(format!(
            "nonzero unused low-order padding bits in final byte 0x{last:02x} for bit_len {bit_len}"
        ));
    }
    let mut out = Vec::with_capacity(4 + expected_bytes);
    out.extend_from_slice(&bit_len_i32.to_be_bytes());
    out.extend_from_slice(packed_bytes);
    Ok(out)
}

/// Decode a PostgreSQL / `pgvector` binary `bit` (`VARBIT`: `[i32 bit_len BE][u8; ceil(bit_len / 8)]`).
pub fn decode_pgvector_bit(buf: &[u8]) -> Result<(Vec<u8>, usize), String> {
    if buf.len() < 4 {
        return Err("pgvector bit buffer too short (< 4 bytes)".to_string());
    }
    let bit_len_i32 = i32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    if bit_len_i32 < 0 {
        return Err(format!("invalid negative pgvector bit_len {bit_len_i32}"));
    }
    let bit_len = bit_len_i32 as usize;
    let expected_bytes = bit_len.div_ceil(8);
    if buf.len() != 4 + expected_bytes {
        return Err(format!(
            "pgvector bit buffer length {} does not match expected {}",
            buf.len(),
            4 + expected_bytes
        ));
    }
    let payload = &buf[4..];
    let rem = bit_len % 8;
    if rem != 0
        && let Some(&last) = payload.last()
        && (last & ((1u8 << (8 - rem)) - 1)) != 0
    {
        return Err(format!(
            "nonzero unused low-order padding bits in final byte 0x{last:02x} for bit_len {bit_len}"
        ));
    }
    Ok((payload.to_vec(), bit_len))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pooler_mode_rules() {
        assert!(PoolerMode::Direct.supports_protocol_prepared_statements());
        assert!(PoolerMode::Direct.requires_discard_all_on_release());
        assert_eq!(PoolerMode::Direct.reset_query(), "DISCARD ALL");

        assert!(!PoolerMode::PgBouncerTransaction.supports_protocol_prepared_statements());
        assert!(!PoolerMode::PgBouncerTransaction.requires_discard_all_on_release());
        assert_eq!(PoolerMode::PgBouncerTransaction.reset_query(), "");

        assert!(PoolerMode::PgCat.supports_protocol_prepared_statements());
        assert!(PoolerMode::Supavisor.supports_protocol_prepared_statements());
        assert_eq!(compute_worker_pool_budget(200, 5, 4, 20), 9);
    }

    #[test]
    fn test_pg_jsonb_encode_and_strip() {
        let raw_json = br#"{"id":42,"active":true}"#;
        let encoded = encode_pg_jsonb(raw_json);
        assert_eq!(encoded[0], 0x01);
        let stripped = strip_pg_jsonb_header(&encoded).unwrap();
        assert_eq!(stripped, raw_json);
        assert!(strip_pg_jsonb_header(b"").is_err());
        assert!(strip_pg_jsonb_header(b"\x02{}").is_err());
    }

    #[test]
    fn test_pgcopy_binary_roundtrip() {
        let rows = vec![
            vec![Some(b"hello".to_vec()), None, Some(vec![1, 2, 3, 4])],
            vec![None, Some(b"world".to_vec()), Some(vec![])],
        ];
        let encoded = encode_pgcopy_binary_rows(&rows);
        let decoded = decode_pgcopy_binary_rows(&encoded).unwrap();
        assert_eq!(decoded, rows);
    }

    #[test]
    fn test_pgvector_f32_f16_and_bit_codecs() {
        let vals = [0.25f32, -0.5, 1.0, -2.0];
        let enc32 = encode_pgvector_f32(&vals).expect("encode f32");
        assert_eq!(enc32.len(), 20);
        let dec32 = decode_pgvector_f32(&enc32).expect("decode f32");
        assert_eq!(dec32, vals);

        let enc16 = encode_pgvector_f16(&vals).expect("encode f16");
        assert_eq!(enc16.len(), 12);
        let dec16 = decode_pgvector_f16(&enc16).expect("decode f16");
        for (a, b) in vals.iter().zip(dec16.iter()) {
            assert!((a - b).abs() < 1e-3);
        }

        let bits = [0b1010_0101u8, 0b1100_0011];
        let enc_bit = encode_pgvector_bit(&bits, 16).expect("encode bit");
        let (dec_bits, bit_len) = decode_pgvector_bit(&enc_bit).expect("decode bit");
        assert_eq!(dec_bits, bits);
        assert_eq!(bit_len, 16);

        assert!(encode_pgvector_f32(&[f32::NAN]).is_err());
        assert!(encode_pgvector_f32(&[f32::INFINITY]).is_err());
    }

    #[test]
    fn test_lifted_numeric_roundtrips_and_errors() {
        let parsed = decode_numeric_text("12345.6700").unwrap();
        assert_eq!(encode_numeric_text(&parsed), "12345.6700");

        let mut bin = BytesMut::new();
        encode_numeric_binary(&parsed, &mut bin).unwrap();
        assert_eq!(decode_numeric_binary(&bin).unwrap(), parsed);

        let mut d128_bin = BytesMut::new();
        encode_decimal128_binary(123_456_700, 10, 4, &mut d128_bin).unwrap();
        assert_eq!(d128_bin, bin);

        let mut d128_txt = BytesMut::new();
        encode_decimal128_text(123_456_700, 10, 4, &mut d128_txt).unwrap();
        assert_eq!(&d128_txt[..], b"12345.6700");

        let mut zero_txt = BytesMut::new();
        encode_decimal128_text(0, 10, 3, &mut zero_txt).unwrap();
        assert_eq!(&zero_txt[..], b"0.000");

        let mut neg_scale_txt = BytesMut::new();
        encode_decimal128_text(-5, 10, -2, &mut neg_scale_txt).unwrap();
        assert_eq!(&neg_scale_txt[..], b"-500");

        assert!(matches!(
            encode_decimal128_binary(1_000, 3, 2, &mut BytesMut::new()),
            Err(PgCodecError::Data(_))
        ));
        assert!(matches!(
            encode_decimal128_text(1_000, 3, 2, &mut BytesMut::new()),
            Err(PgCodecError::Data(_))
        ));

        for special in [PgNumeric::NaN, PgNumeric::PosInf, PgNumeric::NegInf] {
            let mut buf = BytesMut::new();
            encode_numeric_binary(&special, &mut buf).unwrap();
            assert_eq!(decode_numeric_binary(&buf).unwrap(), special);
        }

        #[cfg(feature = "arrow-ffi")]
        {
            let v = arrow_buffer::i256::from_string("-987654321098765432109876543210").unwrap();
            let mut b256 = BytesMut::new();
            encode_decimal256_binary(v, 50, 6, &mut b256).unwrap();
            let mut t256 = BytesMut::new();
            encode_decimal256_text(v, 50, 6, &mut t256).unwrap();
            assert_eq!(
                encode_numeric_text(&decode_numeric_binary(&b256).unwrap()),
                std::str::from_utf8(&t256).unwrap()
            );
            assert_eq!(&t256[..], b"-987654321098765432109876.543210");
        }
    }

    #[test]
    fn test_lifted_temporal_leap_years_bc_ad_and_interval_bounds() {
        assert!(is_leap_year(2000));
        assert!(!is_leap_year(1900));
        assert!(is_leap_year(0)); // 1 BC
        assert!(is_leap_year(-4)); // 5 BC

        let d_bc = ymd_to_pg_days(-4, 2, 29).unwrap();
        assert_eq!(pg_days_to_ymd(d_bc), (-4, 2, 29));
        let mut out = BytesMut::new();
        encode_date_text_into(d_bc, &mut out).unwrap();
        assert_eq!(&out[..], b"0005-02-29 BC");

        out.clear();
        encode_date_text_into(PG_DATE_POS_INF, &mut out).unwrap();
        assert_eq!(&out[..], b"infinity");

        out.clear();
        encode_time_text_into(PG_TIME_MAX_MICROS, &mut out).unwrap();
        assert_eq!(&out[..], b"24:00:00");
        assert!(matches!(
            validate_time_micros(PG_TIME_MAX_MICROS + 1),
            Err(PgCodecError::Data(_))
        ));

        assert!(matches!(
            validate_interval_parts(i32::MAX, 0, 0),
            Err(PgCodecError::Data(_))
        ));
        assert_eq!(
            validate_interval_parts(
                PG_INTERVAL_POS_INF.0,
                PG_INTERVAL_POS_INF.1,
                PG_INTERVAL_POS_INF.2
            )
            .unwrap(),
            PG_INTERVAL_POS_INF
        );
    }

    #[test]
    fn test_lifted_type_catalog_domains_cycles_depth_and_invalidation() {
        let mut cat = TypeCatalog::new_with_builtins();
        assert_eq!(cat.generation(), 0);
        assert_eq!(cat.type_info(INT4_OID).unwrap().name, "int4");
        assert_eq!(cat.type_info(BOX_ARRAY_OID).unwrap().delimiter, b';');

        // Domain cycle detection
        cat.insert_custom_type(TypeInfo {
            oid: 50001,
            schema: "public".to_string(),
            name: "dom_a".to_string(),
            kind: TypeKind::Domain { base_oid: 50002 },
            delimiter: b',',
        });
        cat.insert_custom_type(TypeInfo {
            oid: 50002,
            schema: "public".to_string(),
            name: "dom_b".to_string(),
            kind: TypeKind::Domain { base_oid: 50001 },
            delimiter: b',',
        });
        assert!(matches!(
            cat.resolve_domain_base(50001),
            Err(PgCodecError::Data(_))
        ));

        // Depth limit (> MAX_DOMAIN_DEPTH = 16)
        cat.invalidate();
        assert_eq!(cat.generation(), 1);
        assert!(cat.type_info(50001).is_none());
        assert!(cat.type_info(INT4_OID).is_some());

        let mut base = INT4_OID;
        for step in 0..=(MAX_DOMAIN_DEPTH as u32) {
            let oid = 60000 + step;
            cat.insert_custom_type(TypeInfo {
                oid,
                schema: "public".to_string(),
                name: format!("d_{step}"),
                kind: TypeKind::Domain { base_oid: base },
                delimiter: b',',
            });
            base = oid;
        }
        assert_eq!(
            cat.resolve_domain_base(60000 + (MAX_DOMAIN_DEPTH as u32) - 1)
                .unwrap(),
            INT4_OID
        );
        assert!(matches!(
            cat.resolve_domain_base(base),
            Err(PgCodecError::Data(_))
        ));
    }
}
