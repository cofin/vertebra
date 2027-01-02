//! Lossless PostgreSQL `2000-01-01` epoch temporal and interval binary and text codecs
//! (`DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMPTZ`, `INTERVAL`).

use bytes::{BufMut, BytesMut};

use super::error::PgCodecError;
pub use super::oids::{DATE_OID, INTERVAL_OID, TIME_OID, TIMESTAMP_OID, TIMESTAMPTZ_OID};
use super::oids::{
    PG_DATE_NEG_INF, PG_DATE_POS_INF, PG_INTERVAL_NEG_INF, PG_INTERVAL_POS_INF, PG_TIME_MAX_MICROS,
    PG_TS_NEG_INF, PG_TS_POS_INF,
};

/// Minimum finite PostgreSQL `DATE` value (`-2_451_545` days from `2000-01-01`).
pub const PG_DATE_MIN_FINITE: i32 = -2_451_545;
/// Maximum finite PostgreSQL `DATE` value (`2_147_483_493` days from `2000-01-01`, `5874897-12-31 AD`).
pub const PG_DATE_MAX_FINITE: i32 = 2_147_483_493;
/// Minimum finite PostgreSQL `TIMESTAMP` / `TIMESTAMPTZ` value in microseconds from `2000-01-01 00:00:00`.
pub const PG_TS_MIN_FINITE: i64 = -211_813_488_000_000_000;
/// Maximum finite PostgreSQL `TIMESTAMP` / `TIMESTAMPTZ` value in microseconds (`294276-12-31 23:59:59.999999 AD`).
pub const PG_TS_MAX_FINITE: i64 = 9_223_371_331_200_000_000;

const MICROS_PER_SEC: i64 = 1_000_000;
const MICROS_PER_MIN: i64 = 60 * MICROS_PER_SEC;
const MICROS_PER_HOUR: i64 = 3600 * MICROS_PER_SEC;
const MICROS_PER_DAY: i64 = 86_400_000_000;

/// Return `true` if `year_astro` (where `1 AD = 1`, `1 BC = 0`, `5 BC = -4`) is a proleptic Gregorian leap year.
pub const fn is_leap_year(year_astro: i32) -> bool {
    year_astro.rem_euclid(4) == 0
        && (year_astro.rem_euclid(100) != 0 || year_astro.rem_euclid(400) == 0)
}

/// Return the number of days in `month` (`1..=12`) for astronomical year `year_astro`.
pub fn days_in_month(year_astro: i32, month: u8) -> Result<u8, PgCodecError> {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => Ok(31),
        4 | 6 | 9 | 11 => Ok(30),
        2 => Ok(if is_leap_year(year_astro) { 29 } else { 28 }),
        other => Err(PgCodecError::Data(format!(
            "invalid calendar month {other} (expected 1..=12)"
        ))),
    }
}

/// Convert an astronomical proleptic Gregorian `(year_astro, month, day)` to days since `2000-01-01`.
pub fn ymd_to_pg_days(year_astro: i32, month: u8, day: u8) -> Result<i32, PgCodecError> {
    let max_day = days_in_month(year_astro, month)?;
    if day < 1 || day > max_day {
        return Err(PgCodecError::Data(format!(
            "invalid calendar day {day} for year_astro={year_astro}, month={month}"
        )));
    }
    let y = i64::from(year_astro) - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let m_adj = if month > 2 {
        i64::from(month - 3)
    } else {
        i64::from(month + 9)
    };
    let doy = (153 * m_adj + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let pg_days_i64 = era * 146_097 + doe - 730_425;
    let pg_days = i32::try_from(pg_days_i64).map_err(|_| {
        PgCodecError::Data(format!(
            "calendar date ({year_astro}, {month}, {day}) overflows PostgreSQL i32 days"
        ))
    })?;
    if !(PG_DATE_MIN_FINITE..=PG_DATE_MAX_FINITE).contains(&pg_days) {
        return Err(PgCodecError::Data(format!(
            "calendar date ({year_astro}, {month}, {day}) -> {pg_days} is outside PostgreSQL finite date bounds"
        )));
    }
    Ok(pg_days)
}

/// Convert finite PostgreSQL days since `2000-01-01` into astronomical `(year_astro, month, day)`.
pub const fn pg_days_to_ymd(days: i32) -> (i32, u8, u8) {
    let z = (days as i64) + 730_425;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year_astro = (y + if m <= 2 { 1 } else { 0 }) as i32;
    (year_astro, m as u8, d as u8)
}

/// Validate a PostgreSQL `DATE` (`i32` days since `2000-01-01` or `±infinity`).
pub fn validate_date_days(days: i32) -> Result<i32, PgCodecError> {
    if days == PG_DATE_NEG_INF
        || days == PG_DATE_POS_INF
        || (PG_DATE_MIN_FINITE..=PG_DATE_MAX_FINITE).contains(&days)
    {
        Ok(days)
    } else {
        Err(PgCodecError::Data(format!(
            "PostgreSQL DATE value {days} is outside valid finite server range and not ±infinity"
        )))
    }
}

/// Validate a PostgreSQL `TIME` value (`0..=86_400_000_000` microseconds).
pub fn validate_time_micros(micros: i64) -> Result<i64, PgCodecError> {
    if (0..=PG_TIME_MAX_MICROS).contains(&micros) {
        Ok(micros)
    } else {
        Err(PgCodecError::Data(format!(
            "PostgreSQL TIME value {micros} is outside 0..={PG_TIME_MAX_MICROS}"
        )))
    }
}

/// Validate a PostgreSQL `TIMESTAMP` or `TIMESTAMPTZ` value (`i64` microseconds since `2000-01-01` or `±infinity`).
pub fn validate_timestamp_micros(micros: i64) -> Result<i64, PgCodecError> {
    if micros == PG_TS_NEG_INF
        || micros == PG_TS_POS_INF
        || (PG_TS_MIN_FINITE..=PG_TS_MAX_FINITE).contains(&micros)
    {
        Ok(micros)
    } else {
        Err(PgCodecError::Data(format!(
            "PostgreSQL TIMESTAMP value {micros} is outside valid finite server range and not ±infinity"
        )))
    }
}

/// Validate a PostgreSQL `INTERVAL` `(months, days, microseconds)` triple, rejecting partial infinity sentinels.
pub fn validate_interval_parts(
    months: i32,
    days: i32,
    microseconds: i64,
) -> Result<(i32, i32, i64), PgCodecError> {
    let tuple = (months, days, microseconds);
    if tuple == PG_INTERVAL_POS_INF || tuple == PG_INTERVAL_NEG_INF {
        return Ok(tuple);
    }
    let has_pos_extreme = months == i32::MAX || days == i32::MAX || microseconds == i64::MAX;
    let has_neg_extreme = months == i32::MIN || days == i32::MIN || microseconds == i64::MIN;
    if has_pos_extreme || has_neg_extreme {
        return Err(PgCodecError::Data(format!(
            "PostgreSQL INTERVAL ({months}, {days}, {microseconds}) has partial infinity sentinel components"
        )));
    }
    Ok(tuple)
}

/// Decode a 4-byte big-endian PostgreSQL `DATE` (`OID 1082`).
pub fn decode_date_binary(raw: &[u8]) -> Result<i32, PgCodecError> {
    let bytes: [u8; 4] = raw.try_into().map_err(|_| {
        PgCodecError::Data(format!(
            "DATE binary payload must be 4 bytes, got {}",
            raw.len()
        ))
    })?;
    validate_date_days(i32::from_be_bytes(bytes))
}

/// Encode a 4-byte big-endian PostgreSQL `DATE` (`OID 1082`).
pub fn encode_date_binary(days: i32, out: &mut BytesMut) -> Result<(), PgCodecError> {
    validate_date_days(days)?;
    out.put_i32(days);
    Ok(())
}

/// Decode an 8-byte big-endian PostgreSQL `TIME` (`OID 1083`).
pub fn decode_time_binary(raw: &[u8]) -> Result<i64, PgCodecError> {
    let bytes: [u8; 8] = raw.try_into().map_err(|_| {
        PgCodecError::Data(format!(
            "TIME binary payload must be 8 bytes, got {}",
            raw.len()
        ))
    })?;
    validate_time_micros(i64::from_be_bytes(bytes))
}

/// Encode an 8-byte big-endian PostgreSQL `TIME` (`OID 1083`).
pub fn encode_time_binary(micros: i64, out: &mut BytesMut) -> Result<(), PgCodecError> {
    validate_time_micros(micros)?;
    out.put_i64(micros);
    Ok(())
}

/// Decode an 8-byte big-endian PostgreSQL `TIMESTAMP` (`OID 1114`) or `TIMESTAMPTZ` (`OID 1184`).
pub fn decode_timestamp_binary(raw: &[u8]) -> Result<i64, PgCodecError> {
    let bytes: [u8; 8] = raw.try_into().map_err(|_| {
        PgCodecError::Data(format!(
            "TIMESTAMP binary payload must be 8 bytes, got {}",
            raw.len()
        ))
    })?;
    validate_timestamp_micros(i64::from_be_bytes(bytes))
}

/// Encode an 8-byte big-endian PostgreSQL `TIMESTAMP` (`OID 1114`) or `TIMESTAMPTZ` (`OID 1184`).
pub fn encode_timestamp_binary(micros: i64, out: &mut BytesMut) -> Result<(), PgCodecError> {
    validate_timestamp_micros(micros)?;
    out.put_i64(micros);
    Ok(())
}

/// Decode a 16-byte big-endian PostgreSQL `INTERVAL` (`[i64 microseconds][i32 days][i32 months]`).
pub fn decode_interval_binary(raw: &[u8]) -> Result<(i32, i32, i64), PgCodecError> {
    let bytes: [u8; 16] = raw.try_into().map_err(|_| {
        PgCodecError::Data(format!(
            "INTERVAL binary payload must be 16 bytes, got {}",
            raw.len()
        ))
    })?;
    let microseconds = i64::from_be_bytes(bytes[0..8].try_into().expect("8B slice"));
    let days = i32::from_be_bytes(bytes[8..12].try_into().expect("4B slice"));
    let months = i32::from_be_bytes(bytes[12..16].try_into().expect("4B slice"));
    validate_interval_parts(months, days, microseconds)
}

/// Encode a 16-byte big-endian PostgreSQL `INTERVAL` (`[i64 microseconds][i32 days][i32 months]`).
pub fn encode_interval_binary(
    months: i32,
    days: i32,
    microseconds: i64,
    out: &mut BytesMut,
) -> Result<(), PgCodecError> {
    validate_interval_parts(months, days, microseconds)?;
    out.reserve(16);
    out.put_i64(microseconds);
    out.put_i32(days);
    out.put_i32(months);
    Ok(())
}

#[inline]
fn write_2digits(v: u8, out: &mut BytesMut) {
    out.put_u8(b'0' + (v / 10));
    out.put_u8(b'0' + (v % 10));
}

#[inline]
fn write_date_iso_parts(days: i32, out: &mut BytesMut) -> bool {
    let (year_astro, month, day) = pg_days_to_ymd(days);
    let (year_pos, is_bc) = if year_astro <= 0 {
        (1 - year_astro, true)
    } else {
        (year_astro, false)
    };
    let mut ibuf = itoa::Buffer::new();
    let y_bytes = ibuf.format(year_pos).as_bytes();
    for _ in y_bytes.len()..4 {
        out.put_u8(b'0');
    }
    out.put_slice(y_bytes);
    out.put_u8(b'-');
    write_2digits(month, out);
    out.put_u8(b'-');
    write_2digits(day, out);
    is_bc
}

#[inline]
fn write_time_iso_parts(micros: i64, out: &mut BytesMut) {
    if micros == PG_TIME_MAX_MICROS {
        out.put_slice(b"24:00:00");
        return;
    }
    let total_secs = micros / MICROS_PER_SEC;
    let rem_micros = micros % MICROS_PER_SEC;
    let hours = (total_secs / 3600) as u8;
    let mins = ((total_secs % 3600) / 60) as u8;
    let secs = (total_secs % 60) as u8;
    write_2digits(hours, out);
    out.put_u8(b':');
    write_2digits(mins, out);
    out.put_u8(b':');
    write_2digits(secs, out);
    if rem_micros != 0 {
        let frac = [
            b'0' + ((rem_micros / 100_000) % 10) as u8,
            b'0' + ((rem_micros / 10_000) % 10) as u8,
            b'0' + ((rem_micros / 1_000) % 10) as u8,
            b'0' + ((rem_micros / 100) % 10) as u8,
            b'0' + ((rem_micros / 10) % 10) as u8,
            b'0' + (rem_micros % 10) as u8,
        ];
        let mut len = 6;
        while len > 0 && frac[len - 1] == b'0' {
            len -= 1;
        }
        out.put_u8(b'.');
        out.put_slice(&frac[..len]);
    }
}

/// Write a PostgreSQL `DATE` (`days` since `2000-01-01` or `±infinity`) in ISO-8601 text format
/// directly into `out` with zero heap allocations.
pub fn encode_date_text_into(days: i32, out: &mut BytesMut) -> Result<(), PgCodecError> {
    validate_date_days(days)?;
    if days == PG_DATE_POS_INF {
        out.put_slice(b"infinity");
        return Ok(());
    }
    if days == PG_DATE_NEG_INF {
        out.put_slice(b"-infinity");
        return Ok(());
    }
    let is_bc = write_date_iso_parts(days, out);
    if is_bc {
        out.put_slice(b" BC");
    }
    Ok(())
}

/// Write a PostgreSQL `TIME` (`micros` since `00:00:00`) in ISO-8601 text format directly into `out`
/// with zero heap allocations.
pub fn encode_time_text_into(micros: i64, out: &mut BytesMut) -> Result<(), PgCodecError> {
    validate_time_micros(micros)?;
    write_time_iso_parts(micros, out);
    Ok(())
}

/// Write a PostgreSQL `TIMESTAMP` or `TIMESTAMPTZ` (`micros` since `2000-01-01` or `±infinity`) in
/// ISO-8601 text format directly into `out` with zero heap allocations.
pub fn encode_timestamp_text_into(
    micros: i64,
    is_tz: bool,
    out: &mut BytesMut,
) -> Result<(), PgCodecError> {
    validate_timestamp_micros(micros)?;
    if micros == PG_TS_POS_INF {
        out.put_slice(b"infinity");
        return Ok(());
    }
    if micros == PG_TS_NEG_INF {
        out.put_slice(b"-infinity");
        return Ok(());
    }
    let days_i64 = micros.div_euclid(MICROS_PER_DAY);
    let time_micros = micros.rem_euclid(MICROS_PER_DAY);
    let days = i32::try_from(days_i64)
        .map_err(|_| PgCodecError::Data("TIMESTAMP day component overflows i32".to_string()))?;
    if !(PG_DATE_MIN_FINITE..=PG_DATE_MAX_FINITE).contains(&days) {
        return Err(PgCodecError::Data(
            "TIMESTAMP day component outside finite bounds".to_string(),
        ));
    }
    let is_bc = write_date_iso_parts(days, out);
    out.put_u8(b' ');
    write_time_iso_parts(time_micros, out);
    if is_tz {
        out.put_slice(b"+00");
    }
    if is_bc {
        out.put_slice(b" BC");
    }
    Ok(())
}

/// Write a PostgreSQL `INTERVAL` `(months, days, microseconds)` in canonical ISO-8601 text format
/// directly into `out` with zero heap allocations.
pub fn encode_interval_text_into(
    months: i32,
    days: i32,
    microseconds: i64,
    out: &mut BytesMut,
) -> Result<(), PgCodecError> {
    validate_interval_parts(months, days, microseconds)?;
    if (months, days, microseconds) == PG_INTERVAL_POS_INF {
        out.put_slice(b"infinity");
        return Ok(());
    }
    if (months, days, microseconds) == PG_INTERVAL_NEG_INF {
        out.put_slice(b"-infinity");
        return Ok(());
    }
    if months == 0 && days == 0 && microseconds == 0 {
        out.put_slice(b"PT0S");
        return Ok(());
    }

    let mut ibuf = itoa::Buffer::new();
    out.put_u8(b'P');
    if months != 0 {
        out.put_slice(ibuf.format(months).as_bytes());
        out.put_u8(b'M');
    }
    if days != 0 {
        out.put_slice(ibuf.format(days).as_bytes());
        out.put_u8(b'D');
    }
    if microseconds != 0 {
        out.put_u8(b'T');
        let hours = microseconds / MICROS_PER_HOUR;
        let rem_after_h = microseconds % MICROS_PER_HOUR;
        let mins = rem_after_h / MICROS_PER_MIN;
        let rem_after_m = rem_after_h % MICROS_PER_MIN;
        let secs = rem_after_m / MICROS_PER_SEC;
        let frac = rem_after_m % MICROS_PER_SEC;

        if hours != 0 {
            out.put_slice(ibuf.format(hours).as_bytes());
            out.put_u8(b'H');
        }
        if mins != 0 {
            out.put_slice(ibuf.format(mins).as_bytes());
            out.put_u8(b'M');
        }
        if secs != 0 || frac != 0 {
            if frac == 0 {
                out.put_slice(ibuf.format(secs).as_bytes());
                out.put_u8(b'S');
            } else {
                if secs < 0 || frac < 0 {
                    out.put_u8(b'-');
                }
                let abs_secs = secs.unsigned_abs();
                let abs_frac = frac.unsigned_abs();
                out.put_slice(ibuf.format(abs_secs).as_bytes());
                out.put_u8(b'.');
                let frac_bytes = [
                    b'0' + ((abs_frac / 100_000) % 10) as u8,
                    b'0' + ((abs_frac / 10_000) % 10) as u8,
                    b'0' + ((abs_frac / 1_000) % 10) as u8,
                    b'0' + ((abs_frac / 100) % 10) as u8,
                    b'0' + ((abs_frac / 10) % 10) as u8,
                    b'0' + (abs_frac % 10) as u8,
                ];
                let mut len = 6;
                while len > 0 && frac_bytes[len - 1] == b'0' {
                    len -= 1;
                }
                out.put_slice(&frac_bytes[..len]);
                out.put_u8(b'S');
            }
        }
    }
    Ok(())
}
