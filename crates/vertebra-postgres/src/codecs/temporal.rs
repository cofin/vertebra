//! Lossless PostgreSQL `2000-01-01` epoch temporal and interval binary codecs backed by
//! `vertebra_db::postgres::temporal`.

use bytes::BytesMut;
pub use vertebra_db::postgres::temporal::{
    DATE_OID, INTERVAL_OID, PG_DATE_MAX_FINITE, PG_DATE_MIN_FINITE, PG_TS_MAX_FINITE,
    PG_TS_MIN_FINITE, TIME_OID, TIMESTAMP_OID, TIMESTAMPTZ_OID, is_leap_year, pg_days_to_ymd,
};

use crate::errors::PostgresError;

/// Return the number of days in `month` (`1..=12`) for astronomical year `year_astro`.
#[inline]
pub fn days_in_month(year_astro: i32, month: u8) -> Result<u8, PostgresError> {
    vertebra_db::postgres::temporal::days_in_month(year_astro, month).map_err(PostgresError::from)
}

/// Convert an astronomical proleptic Gregorian `(year_astro, month, day)` to days since `2000-01-01`.
#[inline]
pub fn ymd_to_pg_days(year_astro: i32, month: u8, day: u8) -> Result<i32, PostgresError> {
    vertebra_db::postgres::temporal::ymd_to_pg_days(year_astro, month, day)
        .map_err(PostgresError::from)
}

/// Validate a PostgreSQL `DATE` (`i32` days since `2000-01-01` or `±infinity`).
#[inline]
pub fn validate_date_days(days: i32) -> Result<i32, PostgresError> {
    vertebra_db::postgres::temporal::validate_date_days(days).map_err(PostgresError::from)
}

/// Validate a PostgreSQL `TIME` value (`0..=86_400_000_000` microseconds).
#[inline]
pub fn validate_time_micros(micros: i64) -> Result<i64, PostgresError> {
    vertebra_db::postgres::temporal::validate_time_micros(micros).map_err(PostgresError::from)
}

/// Validate a PostgreSQL `TIMESTAMP` or `TIMESTAMPTZ` value (`i64` microseconds since `2000-01-01` or `±infinity`).
#[inline]
pub fn validate_timestamp_micros(micros: i64) -> Result<i64, PostgresError> {
    vertebra_db::postgres::temporal::validate_timestamp_micros(micros).map_err(PostgresError::from)
}

/// Validate a PostgreSQL `INTERVAL` `(months, days, microseconds)` triple, rejecting partial infinity sentinels.
#[inline]
pub fn validate_interval_parts(
    months: i32,
    days: i32,
    microseconds: i64,
) -> Result<(i32, i32, i64), PostgresError> {
    vertebra_db::postgres::temporal::validate_interval_parts(months, days, microseconds)
        .map_err(PostgresError::from)
}

/// Decode a 4-byte big-endian PostgreSQL `DATE` (`OID 1082`).
#[inline]
pub fn decode_date_binary(raw: &[u8]) -> Result<i32, PostgresError> {
    vertebra_db::postgres::temporal::decode_date_binary(raw).map_err(PostgresError::from)
}

/// Encode a 4-byte big-endian PostgreSQL `DATE` (`OID 1082`).
#[inline]
pub fn encode_date_binary(days: i32, out: &mut BytesMut) -> Result<(), PostgresError> {
    vertebra_db::postgres::temporal::encode_date_binary(days, out).map_err(PostgresError::from)
}

/// Decode an 8-byte big-endian PostgreSQL `TIME` (`OID 1083`).
#[inline]
pub fn decode_time_binary(raw: &[u8]) -> Result<i64, PostgresError> {
    vertebra_db::postgres::temporal::decode_time_binary(raw).map_err(PostgresError::from)
}

/// Encode an 8-byte big-endian PostgreSQL `TIME` (`OID 1083`).
#[inline]
pub fn encode_time_binary(micros: i64, out: &mut BytesMut) -> Result<(), PostgresError> {
    vertebra_db::postgres::temporal::encode_time_binary(micros, out).map_err(PostgresError::from)
}

/// Decode an 8-byte big-endian PostgreSQL `TIMESTAMP` (`OID 1114`) or `TIMESTAMPTZ` (`OID 1184`).
#[inline]
pub fn decode_timestamp_binary(raw: &[u8]) -> Result<i64, PostgresError> {
    vertebra_db::postgres::temporal::decode_timestamp_binary(raw).map_err(PostgresError::from)
}

/// Encode an 8-byte big-endian PostgreSQL `TIMESTAMP` (`OID 1114`) or `TIMESTAMPTZ` (`OID 1184`).
#[inline]
pub fn encode_timestamp_binary(micros: i64, out: &mut BytesMut) -> Result<(), PostgresError> {
    vertebra_db::postgres::temporal::encode_timestamp_binary(micros, out)
        .map_err(PostgresError::from)
}

/// Decode a 16-byte big-endian PostgreSQL `INTERVAL` (`[i64 microseconds][i32 days][i32 months]`).
#[inline]
pub fn decode_interval_binary(raw: &[u8]) -> Result<(i32, i32, i64), PostgresError> {
    vertebra_db::postgres::temporal::decode_interval_binary(raw).map_err(PostgresError::from)
}

/// Encode a 16-byte big-endian PostgreSQL `INTERVAL` (`[i64 microseconds][i32 days][i32 months]`).
#[inline]
pub fn encode_interval_binary(
    months: i32,
    days: i32,
    microseconds: i64,
    out: &mut BytesMut,
) -> Result<(), PostgresError> {
    vertebra_db::postgres::temporal::encode_interval_binary(months, days, microseconds, out)
        .map_err(PostgresError::from)
}
