//! Sybase TDS 5.0 temporal codecs, full column value dispatch, and Python object conversion.

use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, TimeDelta, Timelike};
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::sync::PyOnceLock;
#[cfg(feature = "pyo3")]
use pyo3::types::PyBytes;

use crate::codecs::numeric;
use crate::codecs::text;
use crate::codecs::{SybaseCellValue, SybaseColumnMeta, SybaseTypeId};
use crate::errors::SybaseError;

/// Number of 1/300-second ticks in a single day (`24 * 60 * 60 * 300`).
pub const SYBASE_TICKS_PER_DAY: u32 = 25_920_000;
/// Number of minutes in a single day (`24 * 60`).
pub const SYBASE_MINUTES_PER_DAY: u16 = 1_440;
/// Microseconds in a single day (`24 * 60 * 60 * 1_000_000`).
pub const SYBASE_MICROSECONDS_PER_DAY: u64 = 86_400_000_000;
/// Minimum valid `BIGDATETIME` (`0001-01-01T00:00:00.000000`, 366 days after `0000-01-01`).
pub const MIN_BIGDATETIME_US: u64 = 31_622_400_000_000;
/// Unix epoch (`1970-01-01T00:00:00.000000`) in Sybase `BIGDATETIME` microseconds since `0000-01-01`.
pub const UNIX_EPOCH_BIGDATETIME_US: u64 = 62_167_219_200_000_000;
/// Maximum valid `BIGDATETIME` (`9999-12-31T23:59:59.999999`).
pub const MAX_BIGDATETIME_US: u64 = 315_569_519_999_999_999;

fn sybase_1900_epoch() -> NaiveDate {
    NaiveDate::from_ymd_opt(1900, 1, 1).expect("1900-01-01 is a valid NaiveDate")
}

fn days_since_1900_to_date(days: i32) -> Result<NaiveDate, SybaseError> {
    sybase_1900_epoch()
        .checked_add_signed(TimeDelta::days(i64::from(days)))
        .ok_or_else(|| SybaseError::data(format!("Sybase date day offset {days} out of range")))
}

fn ticks_to_time(ticks: u32) -> Result<NaiveTime, SybaseError> {
    if ticks >= SYBASE_TICKS_PER_DAY {
        return Err(SybaseError::data(format!(
            "Sybase time tick count {ticks} out of range (must be < {SYBASE_TICKS_PER_DAY})"
        )));
    }
    let total_us = (u64::from(ticks) * 1_000_000 + 150) / 300;
    microseconds_to_time(total_us)
}

fn microseconds_to_time(total_us: u64) -> Result<NaiveTime, SybaseError> {
    if total_us >= SYBASE_MICROSECONDS_PER_DAY {
        return Err(SybaseError::data(format!(
            "Sybase time microseconds {total_us} out of range (must be < {SYBASE_MICROSECONDS_PER_DAY})"
        )));
    }
    let secs = (total_us / 1_000_000) as u32;
    let nanos = ((total_us % 1_000_000) * 1_000) as u32;
    NaiveTime::from_num_seconds_from_midnight_opt(secs, nanos)
        .ok_or_else(|| SybaseError::data(format!("invalid Sybase time microseconds {total_us}")))
}

/// Decode `DATE` (4-byte `i32` LE days since `1900-01-01`).
pub fn decode_date(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    let arr: [u8; 4] = raw
        .try_into()
        .map_err(|_| SybaseError::data(format!("invalid DATE byte length {}", raw.len())))?;
    let date = days_since_1900_to_date(i32::from_le_bytes(arr))?;
    Ok(SybaseCellValue::Date(date))
}

/// Decode nullable `DATEN` (length `0` or `4`).
pub fn decode_daten(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    match raw.len() {
        0 => Ok(SybaseCellValue::Null),
        4 => decode_date(raw),
        other => Err(SybaseError::data(format!(
            "invalid DATEN byte length {other}"
        ))),
    }
}

/// Decode `TIME` (4-byte `u32` LE ticks of 1/300 s).
pub fn decode_time(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    let arr: [u8; 4] = raw
        .try_into()
        .map_err(|_| SybaseError::data(format!("invalid TIME byte length {}", raw.len())))?;
    let time = ticks_to_time(u32::from_le_bytes(arr))?;
    Ok(SybaseCellValue::Time(time))
}

/// Decode nullable `TIMEN` (length `0` or `4`).
pub fn decode_timen(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    match raw.len() {
        0 => Ok(SybaseCellValue::Null),
        4 => decode_time(raw),
        other => Err(SybaseError::data(format!(
            "invalid TIMEN byte length {other}"
        ))),
    }
}

/// Decode `DATETIME` (4-byte `i32` LE days since `1900-01-01` + 4-byte `u32` LE ticks).
pub fn decode_datetime(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    if raw.len() != 8 {
        return Err(SybaseError::data(format!(
            "invalid DATETIME byte length {}",
            raw.len()
        )));
    }
    let days = i32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
    let ticks = u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]);
    let date = days_since_1900_to_date(days)?;
    let time = ticks_to_time(ticks)?;
    Ok(SybaseCellValue::DateTime(date.and_time(time)))
}

/// Decode `DATETIME4` (`SMALLDATETIME`: `u16` LE days since `1900-01-01` + `u16` LE minutes).
pub fn decode_datetime4(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    if raw.len() != 4 {
        return Err(SybaseError::data(format!(
            "invalid DATETIME4 byte length {}",
            raw.len()
        )));
    }
    let days = u16::from_le_bytes([raw[0], raw[1]]);
    let minutes = u16::from_le_bytes([raw[2], raw[3]]);
    if minutes >= SYBASE_MINUTES_PER_DAY {
        return Err(SybaseError::data(format!(
            "Sybase smalldatetime minutes {minutes} out of range (must be < {SYBASE_MINUTES_PER_DAY})"
        )));
    }
    let date = days_since_1900_to_date(i32::from(days))?;
    let time = NaiveTime::from_num_seconds_from_midnight_opt(u32::from(minutes) * 60, 0)
        .ok_or_else(|| SybaseError::data(format!("invalid smalldatetime minutes {minutes}")))?;
    Ok(SybaseCellValue::DateTime(date.and_time(time)))
}

/// Decode nullable `DATETIMEN` (length `0`, `4`, or `8`).
pub fn decode_datetimen(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    match raw.len() {
        0 => Ok(SybaseCellValue::Null),
        4 => decode_datetime4(raw),
        8 => decode_datetime(raw),
        other => Err(SybaseError::data(format!(
            "invalid DATETIMEN byte length {other}"
        ))),
    }
}

/// Decode nullable `BIGDATETIMEN` (`u64` LE microseconds since `0000-01-01T00:00:00`).
pub fn decode_bigdatetimen(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    if raw.is_empty() {
        return Ok(SybaseCellValue::Null);
    }
    let arr: [u8; 8] = raw.try_into().map_err(|_| {
        SybaseError::data(format!("invalid BIGDATETIMEN byte length {}", raw.len()))
    })?;
    let us = u64::from_le_bytes(arr);
    if !(MIN_BIGDATETIME_US..=MAX_BIGDATETIME_US).contains(&us) {
        return Err(SybaseError::data(format!(
            "Sybase BIGDATETIME value {us} out of valid range {MIN_BIGDATETIME_US}..={MAX_BIGDATETIME_US}"
        )));
    }
    let since_0001 = us - MIN_BIGDATETIME_US;
    let days_since_0001 = (since_0001 / SYBASE_MICROSECONDS_PER_DAY) as i32;
    let rem_us = since_0001 % SYBASE_MICROSECONDS_PER_DAY;
    let date = NaiveDate::from_num_days_from_ce_opt(days_since_0001 + 1).ok_or_else(|| {
        SybaseError::data(format!("invalid BIGDATETIME day count {days_since_0001}"))
    })?;
    let time = microseconds_to_time(rem_us)?;
    Ok(SybaseCellValue::DateTime(date.and_time(time)))
}

/// Decode nullable `BIGTIMEN` (`u64` LE microseconds since midnight `< 86_400_000_000`).
pub fn decode_bigtimen(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    if raw.is_empty() {
        return Ok(SybaseCellValue::Null);
    }
    let arr: [u8; 8] = raw
        .try_into()
        .map_err(|_| SybaseError::data(format!("invalid BIGTIMEN byte length {}", raw.len())))?;
    let us = u64::from_le_bytes(arr);
    let time = microseconds_to_time(us)?;
    Ok(SybaseCellValue::Time(time))
}

/// Encode a [`NaiveDate`] as 4-byte `DATEN` payload (`i32` LE days since `1900-01-01`).
pub fn encode_date(date: NaiveDate) -> Result<[u8; 4], SybaseError> {
    let days = (date - sybase_1900_epoch()).num_days();
    let days_i32 = i32::try_from(days)
        .map_err(|_| SybaseError::data(format!("date {date} out of Sybase DATE range")))?;
    Ok(days_i32.to_le_bytes())
}

/// Encode a [`NaiveTime`] as 8-byte `BIGTIMEN` payload (`u64` LE microseconds since midnight).
pub fn encode_bigtime(time: NaiveTime) -> [u8; 8] {
    let us = u64::from(time.num_seconds_from_midnight()) * 1_000_000
        + u64::from(time.nanosecond() / 1_000);
    us.to_le_bytes()
}

/// Encode a [`NaiveDateTime`] as 8-byte `BIGDATETIMEN` payload (`u64` LE microseconds since `0000-01-01`).
pub fn encode_bigdatetime(dt: NaiveDateTime) -> Result<[u8; 8], SybaseError> {
    let year = dt.date().year();
    if !(1..=9999).contains(&year) {
        return Err(SybaseError::data(format!(
            "datetime {dt} year {year} out of Sybase BIGDATETIME range 0001..=9999"
        )));
    }
    let days_since_0001 = (dt.date().num_days_from_ce() - 1) as u64;
    let time_us = u64::from(dt.time().num_seconds_from_midnight()) * 1_000_000
        + u64::from(dt.time().nanosecond() / 1_000);
    let total_us = MIN_BIGDATETIME_US + days_since_0001 * SYBASE_MICROSECONDS_PER_DAY + time_us;
    Ok(total_us.to_le_bytes())
}

/// Dispatch a column's extracted value bytes to the matching Sybase type codec.
pub fn decode_column_value(
    col: &SybaseColumnMeta,
    raw: &[u8],
) -> Result<SybaseCellValue, SybaseError> {
    match col.data_type {
        SybaseTypeId::Null => Ok(SybaseCellValue::Null),
        SybaseTypeId::Bit => numeric::decode_bit(raw),
        SybaseTypeId::Int1 => numeric::decode_int1(raw),
        SybaseTypeId::SInt1 => numeric::decode_sint1(raw),
        SybaseTypeId::Int2 => numeric::decode_int2(raw),
        SybaseTypeId::Int4 => numeric::decode_int4(raw),
        SybaseTypeId::Int8 => numeric::decode_int8(raw),
        SybaseTypeId::IntN => numeric::decode_intn(raw),
        SybaseTypeId::UInt2 => numeric::decode_uint2(raw),
        SybaseTypeId::UInt4 => numeric::decode_uint4(raw),
        SybaseTypeId::UInt8 => numeric::decode_uint8(raw),
        SybaseTypeId::UIntN => numeric::decode_uintn(raw),
        SybaseTypeId::Flt4 => numeric::decode_flt4(raw),
        SybaseTypeId::Flt8 => numeric::decode_flt8(raw),
        SybaseTypeId::FltN => numeric::decode_fltn(raw),
        SybaseTypeId::DecimalN | SybaseTypeId::NumericN => {
            numeric::decode_numeric(raw, col.precision, col.scale)
        }
        SybaseTypeId::Money => numeric::decode_money(raw),
        SybaseTypeId::Money4 => numeric::decode_money4(raw),
        SybaseTypeId::MoneyN => numeric::decode_moneyn(raw),
        SybaseTypeId::Char | SybaseTypeId::VarChar | SybaseTypeId::LongChar => {
            text::decode_utf8(raw)
        }
        SybaseTypeId::Binary | SybaseTypeId::VarBinary => Ok(text::decode_binary(raw)),
        SybaseTypeId::LongBinary => text::decode_long_binary(col, raw),
        SybaseTypeId::Text | SybaseTypeId::UniText | SybaseTypeId::Image => {
            text::decode_lob_payload(col, raw)
        }
        SybaseTypeId::Date => decode_date(raw),
        SybaseTypeId::DateN => decode_daten(raw),
        SybaseTypeId::Time => decode_time(raw),
        SybaseTypeId::TimeN => decode_timen(raw),
        SybaseTypeId::DateTime => decode_datetime(raw),
        SybaseTypeId::DateTime4 => decode_datetime4(raw),
        SybaseTypeId::DateTimeN => decode_datetimen(raw),
        SybaseTypeId::BigDateTimeN => decode_bigdatetimen(raw),
        SybaseTypeId::BigTimeN => decode_bigtimen(raw),
    }
}

#[cfg(feature = "pyo3")]
struct PyCodecImporters {
    decimal_cls: Py<PyAny>,
    date_cls: Py<PyAny>,
    time_cls: Py<PyAny>,
    datetime_cls: Py<PyAny>,
    utc_tz: Py<PyAny>,
}

#[cfg(feature = "pyo3")]
static PY_CODEC_IMPORTERS: PyOnceLock<PyCodecImporters> = PyOnceLock::new();

#[cfg(feature = "pyo3")]
fn codec_importers(py: Python<'_>) -> PyResult<&'static PyCodecImporters> {
    PY_CODEC_IMPORTERS.get_or_try_init(py, || {
        let decimal_mod = py.import("decimal")?;
        let dt_mod = py.import("datetime")?;
        let tz = dt_mod.getattr("timezone")?;
        Ok(PyCodecImporters {
            decimal_cls: decimal_mod.getattr("Decimal")?.unbind(),
            date_cls: dt_mod.getattr("date")?.unbind(),
            time_cls: dt_mod.getattr("time")?.unbind(),
            datetime_cls: dt_mod.getattr("datetime")?.unbind(),
            utc_tz: tz.getattr("utc")?.unbind(),
        })
    })
}

/// Convert a [`SybaseCellValue`] into its canonical Python object representation.
#[cfg(feature = "pyo3")]
pub fn cell_to_py(py: Python<'_>, val: &SybaseCellValue) -> PyResult<Py<PyAny>> {
    match val {
        SybaseCellValue::Null => Ok(py.None()),
        SybaseCellValue::Bool(b) => Ok((*b).into_pyobject(py)?.to_owned().into_any().unbind()),
        SybaseCellValue::Int64(n) => Ok(n.into_pyobject(py)?.into_any().unbind()),
        SybaseCellValue::UInt64(n) => Ok(n.into_pyobject(py)?.into_any().unbind()),
        SybaseCellValue::Float32(f) => Ok(f64::from(*f).into_pyobject(py)?.into_any().unbind()),
        SybaseCellValue::Float64(f) => Ok(f.into_pyobject(py)?.into_any().unbind()),
        SybaseCellValue::String(s) => Ok(s.into_pyobject(py)?.into_any().unbind()),
        SybaseCellValue::Bytes(b) => Ok(PyBytes::new(py, b).into_any().unbind()),
        SybaseCellValue::Decimal(dec) => {
            let imp = codec_importers(py)?;
            let obj = imp.decimal_cls.bind(py).call1((dec.format_decimal(),))?;
            Ok(obj.unbind())
        }
        SybaseCellValue::Date(d) => {
            let imp = codec_importers(py)?;
            let obj = imp
                .date_cls
                .bind(py)
                .call1((d.year(), d.month(), d.day()))?;
            Ok(obj.unbind())
        }
        SybaseCellValue::Time(t) => {
            let imp = codec_importers(py)?;
            let micro = t.nanosecond() / 1_000;
            let obj = imp
                .time_cls
                .bind(py)
                .call1((t.hour(), t.minute(), t.second(), micro))?;
            Ok(obj.unbind())
        }
        SybaseCellValue::DateTime(dt) => {
            let imp = codec_importers(py)?;
            let d = dt.date();
            let t = dt.time();
            let micro = t.nanosecond() / 1_000;
            let obj = imp.datetime_cls.bind(py).call1((
                d.year(),
                d.month(),
                d.day(),
                t.hour(),
                t.minute(),
                t.second(),
                micro,
                imp.utc_tz.bind(py),
            ))?;
            Ok(obj.unbind())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "pyo3")]
    use crate::codecs::SybaseDecimal;
    use crate::errors::SybaseErrorKind;

    #[test]
    fn datetime_epoch_and_ticks_decode_exact() {
        let mut raw = Vec::new();
        raw.extend_from_slice(&0_i32.to_le_bytes());
        raw.extend_from_slice(&300_u32.to_le_bytes());
        let expected = NaiveDate::from_ymd_opt(1900, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 1)
            .unwrap();
        assert_eq!(
            decode_datetime(&raw).unwrap(),
            SybaseCellValue::DateTime(expected)
        );
    }

    #[test]
    fn datetime4_decodes_year_2000() {
        let mut raw = Vec::new();
        raw.extend_from_slice(&36_524_u16.to_le_bytes());
        raw.extend_from_slice(&90_u16.to_le_bytes());
        let expected = NaiveDate::from_ymd_opt(2000, 1, 1)
            .unwrap()
            .and_hms_opt(1, 30, 0)
            .unwrap();
        assert_eq!(
            decode_datetime4(&raw).unwrap(),
            SybaseCellValue::DateTime(expected)
        );
    }

    #[test]
    fn bigdatetime_decodes_unix_epoch_and_rejects_below_floor() {
        let expected = NaiveDate::from_ymd_opt(1970, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap();
        assert_eq!(
            decode_bigdatetimen(&UNIX_EPOCH_BIGDATETIME_US.to_le_bytes()).unwrap(),
            SybaseCellValue::DateTime(expected)
        );
        assert_eq!(
            encode_bigdatetime(expected).unwrap(),
            UNIX_EPOCH_BIGDATETIME_US.to_le_bytes()
        );

        let below_floor = (MIN_BIGDATETIME_US - 1).to_le_bytes();
        let err = decode_bigdatetimen(&below_floor).unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::Data);
    }

    #[test]
    fn bigtime_overflow_and_time_ticks_rounding() {
        let err = decode_bigtimen(&SYBASE_MICROSECONDS_PER_DAY.to_le_bytes()).unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::Data);

        let expected = NaiveTime::from_hms_micro_opt(0, 0, 0, 3_333).unwrap();
        assert_eq!(
            decode_time(&1_u32.to_le_bytes()).unwrap(),
            SybaseCellValue::Time(expected)
        );
    }

    #[cfg(feature = "pyo3")]
    #[test]
    fn cell_to_py_decimal_and_temporal_values() {
        Python::initialize();
        Python::attach(|py| {
            let dec = SybaseCellValue::Decimal(SybaseDecimal::new(-1234, 10, 2).unwrap());
            let py_dec = cell_to_py(py, &dec).unwrap();
            let decimal_cls = py.import("decimal").unwrap().getattr("Decimal").unwrap();
            assert!(py_dec.bind(py).is_instance(&decimal_cls).unwrap());
            assert_eq!(py_dec.bind(py).str().unwrap().to_str().unwrap(), "-12.34");

            let dt = SybaseCellValue::DateTime(
                NaiveDate::from_ymd_opt(2026, 12, 5)
                    .unwrap()
                    .and_hms_micro_opt(12, 34, 56, 789_012)
                    .unwrap(),
            );
            let py_dt = cell_to_py(py, &dt).unwrap();
            assert_eq!(
                py_dt.bind(py).str().unwrap().to_str().unwrap(),
                "2026-12-05 12:34:56.789012+00:00"
            );

            assert!(cell_to_py(py, &SybaseCellValue::Null).unwrap().is_none(py));
        });
    }
}
