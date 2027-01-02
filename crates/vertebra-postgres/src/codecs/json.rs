//! Strict RFC 8259 `JSON` (`OID 114`) and version-validated `JSONB` (`OID 3802`, `0x01`) codecs
//! backed by `vertebra_db::postgres`.

use bytes::BytesMut;
pub use vertebra_db::postgres::{JSON_OID, JSONB_OID};
use vertebra_db::postgres::{strip_pg_jsonb_header, validate_json_bytes_strict};

use crate::codecs::CodecContext;
use crate::errors::PostgresError;

/// Validate that `raw` is a complete UTF-8 RFC 8259 JSON document within `max_depth`.
#[inline]
pub fn validate_json_bytes(raw: &[u8], max_depth: usize) -> Result<&str, PostgresError> {
    validate_json_bytes_strict(raw, max_depth, false).map_err(PostgresError::from)
}

/// Decode a PostgreSQL binary `JSON` (`OID 114`) payload.
#[inline]
pub fn decode_json_binary(raw: &[u8], ctx: &CodecContext) -> Result<Vec<u8>, PostgresError> {
    validate_json_bytes_strict(raw, ctx.max_nesting_depth, false)?;
    Ok(raw.to_vec())
}

/// Decode a PostgreSQL text `JSON` (`OID 114`) or `JSONB` (`OID 3802`) payload.
#[inline]
pub fn decode_json_text(raw: &[u8], ctx: &CodecContext) -> Result<Vec<u8>, PostgresError> {
    validate_json_bytes_strict(raw, ctx.max_nesting_depth, false)?;
    Ok(raw.to_vec())
}

/// Decode a PostgreSQL binary `JSONB` (`OID 3802`, `0x01` version prefix) payload.
#[inline]
pub fn decode_jsonb_binary(raw: &[u8], ctx: &CodecContext) -> Result<Vec<u8>, PostgresError> {
    let body = strip_pg_jsonb_header(raw)
        .map_err(|e| PostgresError::Data(format!("invalid JSONB binary header: {e}")))?;
    validate_json_bytes_strict(body, ctx.max_nesting_depth, true)?;
    Ok(body.to_vec())
}

/// Encode a validated JSON payload for PostgreSQL binary `JSON` (`OID 114`).
#[inline]
pub fn encode_json_binary(
    json: &[u8],
    out: &mut BytesMut,
    ctx: &CodecContext,
) -> Result<(), PostgresError> {
    vertebra_db::postgres::encode_json_binary(json, out, ctx).map_err(PostgresError::from)
}

/// Encode a validated JSON payload for PostgreSQL binary `JSONB` (`OID 3802`, prepending `0x01`).
#[inline]
pub fn encode_jsonb_binary(
    json: &[u8],
    out: &mut BytesMut,
    ctx: &CodecContext,
) -> Result<(), PostgresError> {
    vertebra_db::postgres::encode_jsonb_binary(json, out, ctx).map_err(PostgresError::from)
}

/// Encode a validated JSON payload for PostgreSQL text `JSON` (`114`) or `JSONB` (`3802`).
#[inline]
pub fn encode_json_text(
    json: &[u8],
    for_jsonb: bool,
    out: &mut BytesMut,
    ctx: &CodecContext,
) -> Result<(), PostgresError> {
    vertebra_db::postgres::encode_json_text(json, for_jsonb, out, ctx).map_err(PostgresError::from)
}
