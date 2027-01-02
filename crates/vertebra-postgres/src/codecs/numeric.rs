//! Arbitrary-precision PostgreSQL `NUMERIC` (`OID 1700`) binary (base-10000) and text codecs
//! backed by `vertebra_db::postgres::numeric`.

use bytes::BytesMut;
pub use vertebra_db::postgres::numeric::{
    MAX_DSCALE, MAX_NUMERIC_DIGITS, NUMERIC_NAN, NUMERIC_NEG, NUMERIC_NINF, NUMERIC_PINF,
    NUMERIC_POS, encode_numeric_text, encode_numeric_text_into,
};

use crate::errors::PostgresError;
use crate::result::PgNumeric;

/// Encode an Arrow `Decimal128` unscaled `i128` directly into PostgreSQL binary `numeric_recv`
/// wire format using a stack-allocated base-10000 buffer with zero heap allocations.
#[inline]
pub fn encode_decimal128_binary(
    raw: i128,
    precision: u8,
    scale: i8,
    out: &mut BytesMut,
) -> Result<(), PostgresError> {
    vertebra_db::postgres::numeric::encode_decimal128_binary(raw, precision, scale, out)
        .map_err(PostgresError::from)
}

/// Encode a signed 128-bit integer directly into PostgreSQL binary `numeric_recv` wire format
/// with `scale = 0` and zero heap allocations.
#[inline]
pub fn encode_i128_as_numeric_binary(raw: i128, out: &mut BytesMut) -> Result<(), PostgresError> {
    vertebra_db::postgres::numeric::encode_i128_as_numeric_binary(raw, out)
        .map_err(PostgresError::from)
}

/// Encode an Arrow `Decimal256` unscaled [`arrow_buffer::i256`] directly into PostgreSQL binary
/// `numeric_recv` wire format using a stack-allocated base-10000 buffer with zero heap allocations.
#[inline]
pub fn encode_decimal256_binary(
    raw: arrow_buffer::i256,
    precision: u8,
    scale: i8,
    out: &mut BytesMut,
) -> Result<(), PostgresError> {
    vertebra_db::postgres::numeric::encode_decimal256_binary(raw, precision, scale, out)
        .map_err(PostgresError::from)
}

/// Normalize leading and trailing zero base-10000 digit groups while preserving `dscale`.
#[inline]
pub fn normalize_finite_parts(
    negative: bool,
    weight: i16,
    dscale: u16,
    digits: &[i16],
) -> Result<PgNumeric, PostgresError> {
    vertebra_db::postgres::numeric::normalize_finite_parts(negative, weight, dscale, digits)
        .map_err(PostgresError::from)
}

/// Construct a [`PgNumeric`] from base-10 digits (`0..=9`) and a base-10 exponent.
#[inline]
pub fn numeric_from_decimal_parts(
    negative: bool,
    base10_digits: &[u8],
    exponent: i32,
    signaling_nan: bool,
) -> Result<PgNumeric, PostgresError> {
    vertebra_db::postgres::numeric::numeric_from_decimal_parts(
        negative,
        base10_digits,
        exponent,
        signaling_nan,
    )
    .map_err(PostgresError::from)
}

/// Decode a PostgreSQL binary `NUMERIC` (`numeric_send`) frame.
#[inline]
pub fn decode_numeric_binary(raw: &[u8]) -> Result<PgNumeric, PostgresError> {
    vertebra_db::postgres::numeric::decode_numeric_binary(raw).map_err(PostgresError::from)
}

/// Encode a [`PgNumeric`] into PostgreSQL binary `numeric_recv` wire format.
#[inline]
pub fn encode_numeric_binary(num: &PgNumeric, out: &mut BytesMut) -> Result<(), PostgresError> {
    vertebra_db::postgres::numeric::encode_numeric_binary(num, out).map_err(PostgresError::from)
}

/// Decode a PostgreSQL text `NUMERIC` string without floating-point or fixed-width intermediaries.
#[inline]
pub fn decode_numeric_text(text: &str) -> Result<PgNumeric, PostgresError> {
    vertebra_db::postgres::numeric::decode_numeric_text(text).map_err(PostgresError::from)
}
