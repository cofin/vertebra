//! Proleptic Gregorian civil calendar conversions and zero-allocation ISO-8601 formatters
//! shared across database drivers.

use std::fmt;
use std::ops::Deref;

/// Microseconds in a standard 24-hour day (`86_400 * 1_000_000`).
pub const MICROS_PER_DAY: i64 = 86_400_000_000;

/// Stack-allocated UTF-8 string returned by zero-allocation ISO-8601 date/time formatters.
#[derive(Clone, Copy, Eq)]
pub struct IsoStackStr<const N: usize> {
    buf: [u8; N],
    len: u8,
}

impl<const N: usize> IsoStackStr<N> {
    /// Borrow the formatted ISO-8601 text as a `&str`.
    #[inline]
    #[must_use]
    pub fn as_str(&self) -> &str {
        // SAFETY: All writers in this module emit strictly ASCII bytes (`0x2B..=0x5A`).
        unsafe { std::str::from_utf8_unchecked(&self.buf[..usize::from(self.len)]) }
    }

    /// Return the byte length of the formatted string.
    #[inline]
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len as usize
    }

    /// Return `true` when the formatted string is empty.
    #[inline]
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl<const N: usize> Deref for IsoStackStr<N> {
    type Target = str;

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.as_str()
    }
}

impl<const N: usize> AsRef<str> for IsoStackStr<N> {
    #[inline]
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl<const N: usize> fmt::Display for IsoStackStr<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl<const N: usize> fmt::Debug for IsoStackStr<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), f)
    }
}

impl<const N: usize> PartialEq for IsoStackStr<N> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl<const N: usize> PartialEq<str> for IsoStackStr<N> {
    #[inline]
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}

impl<const N: usize> PartialEq<&str> for IsoStackStr<N> {
    #[inline]
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl<const N: usize> PartialEq<String> for IsoStackStr<N> {
    #[inline]
    fn eq(&self, other: &String) -> bool {
        self.as_str() == other.as_str()
    }
}

/// Convert days since `1970-01-01` into a proleptic Gregorian `(year, month, day)` triple
/// using Howard Hinnant's civil-from-days algorithm.
#[inline]
#[must_use]
pub const fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    (year, m as u32, d as u32)
}

/// Convert a proleptic Gregorian `(year, month, day)` triple into days since `1970-01-01`
/// using Howard Hinnant's days-from-civil algorithm.
#[inline]
#[must_use]
pub const fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - if month <= 2 { 1 } else { 0 };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400) as u64;
    let m = month as u64;
    let d = day as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

#[inline]
fn write_2digits(buf: &mut [u8], pos: usize, val: u32) -> usize {
    buf[pos] = b'0' + ((val / 10) % 10) as u8;
    buf[pos + 1] = b'0' + (val % 10) as u8;
    pos + 2
}

#[inline]
fn write_6digits(buf: &mut [u8], pos: usize, val: u32) -> usize {
    buf[pos] = b'0' + ((val / 100_000) % 10) as u8;
    buf[pos + 1] = b'0' + ((val / 10_000) % 10) as u8;
    buf[pos + 2] = b'0' + ((val / 1_000) % 10) as u8;
    buf[pos + 3] = b'0' + ((val / 100) % 10) as u8;
    buf[pos + 4] = b'0' + ((val / 10) % 10) as u8;
    buf[pos + 5] = b'0' + (val % 10) as u8;
    pos + 6
}

fn write_ymd_into(buf: &mut [u8], mut pos: usize, year: i64, month: u32, day: u32) -> usize {
    let abs_year = year.unsigned_abs();
    if year < 0 {
        buf[pos] = b'-';
        pos += 1;
    } else if abs_year > 9_999 {
        buf[pos] = b'+';
        pos += 1;
    }
    if abs_year <= 9_999 {
        let y = abs_year as u32;
        buf[pos] = b'0' + (y / 1_000) as u8;
        buf[pos + 1] = b'0' + ((y / 100) % 10) as u8;
        buf[pos + 2] = b'0' + ((y / 10) % 10) as u8;
        buf[pos + 3] = b'0' + (y % 10) as u8;
        pos += 4;
    } else {
        let mut itoa_buf = itoa::Buffer::new();
        let digits = itoa_buf.format(abs_year).as_bytes();
        let copy_len = digits.len().min(buf.len().saturating_sub(pos + 6));
        buf[pos..pos + copy_len].copy_from_slice(&digits[..copy_len]);
        pos += copy_len;
    }
    buf[pos] = b'-';
    pos = write_2digits(buf, pos + 1, month);
    buf[pos] = b'-';
    write_2digits(buf, pos + 1, day)
}

fn write_time_us_into(buf: &mut [u8], mut pos: usize, micros_since_midnight: i64) -> usize {
    let day_us = micros_since_midnight.rem_euclid(MICROS_PER_DAY) as u64;
    let total_secs = day_us / 1_000_000;
    let micros = (day_us % 1_000_000) as u32;
    let hour = (total_secs / 3_600) as u32;
    let minute = ((total_secs % 3_600) / 60) as u32;
    let second = (total_secs % 60) as u32;
    pos = write_2digits(buf, pos, hour);
    buf[pos] = b':';
    pos = write_2digits(buf, pos + 1, minute);
    buf[pos] = b':';
    pos = write_2digits(buf, pos + 1, second);
    if micros != 0 {
        buf[pos] = b'.';
        pos = write_6digits(buf, pos + 1, micros);
    }
    pos
}

/// Format a proleptic Gregorian `(year, month, day)` triple as ISO-8601 `YYYY-MM-DD` on the stack.
#[inline]
#[must_use]
pub fn format_iso_date_ymd(year: i64, month: u32, day: u32) -> IsoStackStr<26> {
    let mut buf = [0u8; 26];
    let len = write_ymd_into(&mut buf, 0, year, month, day);
    IsoStackStr {
        buf,
        len: len as u8,
    }
}

/// Format days since `1970-01-01` as ISO-8601 `YYYY-MM-DD` on the stack without heap allocation.
#[inline]
#[must_use]
pub fn format_iso_date(days_since_epoch: i64) -> IsoStackStr<26> {
    let (year, month, day) = civil_from_days(days_since_epoch);
    format_iso_date_ymd(year, month, day)
}

/// Format microseconds since midnight as ISO-8601 `HH:MM:SS` or `HH:MM:SS.uuuuuu` on the stack.
#[inline]
#[must_use]
pub fn format_iso_time_us(micros_since_midnight: i64) -> IsoStackStr<16> {
    let mut buf = [0u8; 16];
    let len = write_time_us_into(&mut buf, 0, micros_since_midnight);
    IsoStackStr {
        buf,
        len: len as u8,
    }
}

/// Format microseconds since `1970-01-01T00:00:00` as ISO-8601 `YYYY-MM-DDTHH:MM:SS[.uuuuuu]` on
/// the stack without heap allocation.
#[inline]
#[must_use]
pub fn format_iso_timestamp_us(micros_since_epoch: i64) -> IsoStackStr<36> {
    let days = micros_since_epoch.div_euclid(MICROS_PER_DAY);
    let day_us = micros_since_epoch.rem_euclid(MICROS_PER_DAY);
    let (year, month, day) = civil_from_days(days);
    let mut buf = [0u8; 36];
    let pos = write_ymd_into(&mut buf, 0, year, month, day);
    buf[pos] = b'T';
    let len = write_time_us_into(&mut buf, pos + 1, day_us);
    IsoStackStr {
        buf,
        len: len as u8,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        civil_from_days, days_from_civil, format_iso_date, format_iso_time_us,
        format_iso_timestamp_us,
    };

    #[test]
    fn civil_from_days_epoch_and_known_dates() {
        const EPOCH: (i64, u32, u32) = civil_from_days(0);
        assert_eq!(EPOCH, (1970, 1, 1));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
        assert_eq!(civil_from_days(19_723), (2024, 1, 1));
        assert_eq!(
            super::format_iso_date_ymd(i64::MIN, 1, 1).as_str(),
            "-9223372036854775808-01-01"
        );
        assert_eq!(
            super::format_iso_date_ymd(i64::MAX, 12, 31).as_str(),
            "+9223372036854775807-12-31"
        );
    }

    #[test]
    fn civil_from_days_leap_and_century_boundaries() {
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
        assert_eq!(civil_from_days(11_017), (2000, 3, 1));
        assert_eq!(civil_from_days(19_782), (2024, 2, 29));
        assert_eq!(civil_from_days(19_783), (2024, 3, 1));
        assert_eq!(civil_from_days(-25_509), (1900, 2, 28));
        assert_eq!(civil_from_days(-25_508), (1900, 3, 1));
        assert_eq!(civil_from_days(-719_469), (0, 2, 29));
        assert_eq!(civil_from_days(-719_468), (0, 3, 1));
    }

    #[test]
    fn days_from_civil_round_trips_leap_and_century_dates() {
        for (days, (y, m, d)) in [
            (0, (1970, 1, 1)),
            (-1, (1969, 12, 31)),
            (11_016, (2000, 2, 29)),
            (11_017, (2000, 3, 1)),
            (19_782, (2024, 2, 29)),
            (19_783, (2024, 3, 1)),
            (-25_509, (1900, 2, 28)),
            (-25_508, (1900, 3, 1)),
            (-719_469, (0, 2, 29)),
            (-719_468, (0, 3, 1)),
            (-719_528, (0, 1, 1)),
            (-719_529, (-1, 12, 31)),
            (2_932_896, (9999, 12, 31)),
        ] {
            assert_eq!(days_from_civil(y, m, d), days);
            assert_eq!(civil_from_days(days), (y, m, d));
        }
    }

    #[test]
    fn iso_stack_formatters_emit_exact_strings() {
        assert_eq!(format_iso_date(0), "1970-01-01");
        assert_eq!(format_iso_date(19_782), "2024-02-29");
        assert_eq!(format_iso_date(-1), "1969-12-31");
        assert_eq!(format_iso_date(-719_529), "-0001-12-31");

        assert_eq!(format_iso_time_us(0), "00:00:00");
        assert_eq!(
            format_iso_time_us(13 * 3_600_000_000 + 5 * 60_000_000 + 9_000_000),
            "13:05:09"
        );
        assert_eq!(
            format_iso_time_us(23 * 3_600_000_000 + 59 * 60_000_000 + 59_000_042),
            "23:59:59.000042"
        );

        assert_eq!(format_iso_timestamp_us(0), "1970-01-01T00:00:00");
        assert_eq!(format_iso_timestamp_us(-1), "1969-12-31T23:59:59.999999");
        assert_eq!(
            format_iso_timestamp_us(19_782 * 86_400_000_000 + 123_456),
            "2024-02-29T00:00:00.123456"
        );
    }
}
