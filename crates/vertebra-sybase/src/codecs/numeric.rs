//! Sybase TDS 5.0 integer, unsigned integer, bit, floating-point, numeric/decimal, and money codecs.

use crate::codecs::{SybaseCellValue, SybaseDecimal};
use crate::errors::SybaseError;

/// Maximum decimal precision supported by Sybase ASE (`CS_MAX_PREC`).
pub const MAX_SYBASE_NUMERIC_PRECISION: u8 = 38;

/// Return the total TDS 5.0 wire byte length (1 sign byte + big-endian magnitude bytes)
/// required for a `NUMERIC`/`DECIMAL` of the given `precision` (`1..=38`).
pub fn numeric_storage_len(precision: u8) -> Result<usize, SybaseError> {
    let mag_bytes = match precision {
        1..=2 => 1,
        3..=4 => 2,
        5..=7 => 3,
        8..=9 => 4,
        10..=12 => 5,
        13..=14 => 6,
        15..=16 => 7,
        17..=19 => 8,
        20..=21 => 9,
        22..=24 => 10,
        25..=26 => 11,
        27..=28 => 12,
        29..=31 => 13,
        32..=33 => 14,
        34..=36 => 15,
        37..=38 => 16,
        _ => {
            return Err(SybaseError::data(format!(
                "Sybase numeric precision {precision} out of range 1..=38"
            )));
        }
    };
    Ok(1 + mag_bytes)
}

/// Decode fixed 1-byte unsigned `INT1` (`TINYINT`).
pub fn decode_int1(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    if raw.len() != 1 {
        return Err(SybaseError::data(format!(
            "invalid INT1 byte length {}",
            raw.len()
        )));
    }
    Ok(SybaseCellValue::Int64(i64::from(raw[0])))
}

/// Decode fixed 1-byte signed `SINT1`.
pub fn decode_sint1(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    if raw.len() != 1 {
        return Err(SybaseError::data(format!(
            "invalid SINT1 byte length {}",
            raw.len()
        )));
    }
    Ok(SybaseCellValue::Int64(i64::from(raw[0] as i8)))
}

/// Decode fixed 2-byte little-endian `INT2` (`SMALLINT`).
pub fn decode_int2(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    let arr: [u8; 2] = raw
        .try_into()
        .map_err(|_| SybaseError::data(format!("invalid INT2 byte length {}", raw.len())))?;
    Ok(SybaseCellValue::Int64(i64::from(i16::from_le_bytes(arr))))
}

/// Decode fixed 4-byte little-endian `INT4` (`INT`).
pub fn decode_int4(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    let arr: [u8; 4] = raw
        .try_into()
        .map_err(|_| SybaseError::data(format!("invalid INT4 byte length {}", raw.len())))?;
    Ok(SybaseCellValue::Int64(i64::from(i32::from_le_bytes(arr))))
}

/// Decode fixed 8-byte little-endian `INT8` (`BIGINT`).
pub fn decode_int8(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    let arr: [u8; 8] = raw
        .try_into()
        .map_err(|_| SybaseError::data(format!("invalid INT8 byte length {}", raw.len())))?;
    Ok(SybaseCellValue::Int64(i64::from_le_bytes(arr)))
}

/// Decode nullable `INTN` (lengths `0`, `1`, `2`, `4`, `8`).
pub fn decode_intn(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    match raw.len() {
        0 => Ok(SybaseCellValue::Null),
        1 => decode_int1(raw),
        2 => decode_int2(raw),
        4 => decode_int4(raw),
        8 => decode_int8(raw),
        other => Err(SybaseError::data(format!(
            "invalid INTN byte length {other}"
        ))),
    }
}

/// Decode fixed 2-byte little-endian `UINT2` (`UNSIGNED SMALLINT`).
pub fn decode_uint2(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    let arr: [u8; 2] = raw
        .try_into()
        .map_err(|_| SybaseError::data(format!("invalid UINT2 byte length {}", raw.len())))?;
    Ok(SybaseCellValue::UInt64(u64::from(u16::from_le_bytes(arr))))
}

/// Decode fixed 4-byte little-endian `UINT4` (`UNSIGNED INT`).
pub fn decode_uint4(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    let arr: [u8; 4] = raw
        .try_into()
        .map_err(|_| SybaseError::data(format!("invalid UINT4 byte length {}", raw.len())))?;
    Ok(SybaseCellValue::UInt64(u64::from(u32::from_le_bytes(arr))))
}

/// Decode fixed 8-byte little-endian `UINT8` (`UNSIGNED BIGINT`).
pub fn decode_uint8(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    let arr: [u8; 8] = raw
        .try_into()
        .map_err(|_| SybaseError::data(format!("invalid UINT8 byte length {}", raw.len())))?;
    Ok(SybaseCellValue::UInt64(u64::from_le_bytes(arr)))
}

/// Decode nullable `UINTN` (lengths `0`, `1`, `2`, `4`, `8`).
pub fn decode_uintn(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    match raw.len() {
        0 => Ok(SybaseCellValue::Null),
        1 => Ok(SybaseCellValue::UInt64(u64::from(raw[0]))),
        2 => decode_uint2(raw),
        4 => decode_uint4(raw),
        8 => decode_uint8(raw),
        other => Err(SybaseError::data(format!(
            "invalid UINTN byte length {other}"
        ))),
    }
}

/// Decode `BIT` (`byte != 0`, empty slice treated as null).
pub fn decode_bit(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    match raw.len() {
        0 => Ok(SybaseCellValue::Null),
        1 => Ok(SybaseCellValue::Bool(raw[0] != 0)),
        other => Err(SybaseError::data(format!(
            "invalid BIT byte length {other}"
        ))),
    }
}

/// Decode 4-byte little-endian IEEE 754 `FLT4` (`REAL`).
pub fn decode_flt4(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    let arr: [u8; 4] = raw
        .try_into()
        .map_err(|_| SybaseError::data(format!("invalid FLT4 byte length {}", raw.len())))?;
    Ok(SybaseCellValue::Float32(f32::from_le_bytes(arr)))
}

/// Decode 8-byte little-endian IEEE 754 `FLT8` (`FLOAT`).
pub fn decode_flt8(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    let arr: [u8; 8] = raw
        .try_into()
        .map_err(|_| SybaseError::data(format!("invalid FLT8 byte length {}", raw.len())))?;
    Ok(SybaseCellValue::Float64(f64::from_le_bytes(arr)))
}

/// Decode nullable `FLTN` (lengths `0`, `4`, `8`).
pub fn decode_fltn(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    match raw.len() {
        0 => Ok(SybaseCellValue::Null),
        4 => decode_flt4(raw),
        8 => decode_flt8(raw),
        other => Err(SybaseError::data(format!(
            "invalid FLTN byte length {other}"
        ))),
    }
}

/// Decode Sybase TDS 5.0 `NUMERICN` / `DECIMALN`.
///
/// Byte `0` is the sign (`0` positive, `1` negative) and bytes `1..` hold a big-endian
/// unsigned magnitude of `1..=16` bytes.
pub fn decode_numeric(
    raw: &[u8],
    precision: u8,
    scale: u8,
) -> Result<SybaseCellValue, SybaseError> {
    if !(1..=MAX_SYBASE_NUMERIC_PRECISION).contains(&precision) {
        return Err(SybaseError::data(format!(
            "Sybase numeric precision {precision} out of range 1..=38"
        )));
    }
    if scale > precision {
        return Err(SybaseError::data(format!(
            "Sybase numeric scale {scale} exceeds precision {precision}"
        )));
    }
    if raw.is_empty() {
        return Ok(SybaseCellValue::Null);
    }

    let sign_byte = raw[0];
    let negative = match sign_byte {
        0 => false,
        1 => true,
        other => {
            return Err(SybaseError::data(format!(
                "invalid Sybase numeric sign byte 0x{other:02X}: expected 0x00 or 0x01"
            )));
        }
    };

    let mag_bytes = &raw[1..];
    if mag_bytes.is_empty() || mag_bytes.len() > 16 {
        return Err(SybaseError::data(format!(
            "invalid Sybase numeric magnitude byte length {}: expected 1..=16",
            mag_bytes.len()
        )));
    }

    let mut padded = [0u8; 16];
    padded[16 - mag_bytes.len()..].copy_from_slice(mag_bytes);
    let magnitude = u128::from_be_bytes(padded);
    if magnitude > i128::MAX as u128 {
        return Err(SybaseError::data(
            "Sybase numeric magnitude overflows i128::MAX",
        ));
    }

    let mantissa = if negative && magnitude > 0 {
        -(magnitude as i128)
    } else {
        magnitude as i128
    };

    Ok(SybaseCellValue::Decimal(SybaseDecimal {
        mantissa,
        precision,
        scale,
    }))
}

/// Encode a [`SybaseDecimal`] into Sybase TDS 5.0 wire bytes (`sign || big-endian magnitude`).
pub fn encode_numeric(dec: &SybaseDecimal) -> Result<Vec<u8>, SybaseError> {
    if !(1..=MAX_SYBASE_NUMERIC_PRECISION).contains(&dec.precision) {
        return Err(SybaseError::data(format!(
            "Sybase numeric precision {} out of range 1..=38",
            dec.precision
        )));
    }
    if dec.scale > dec.precision {
        return Err(SybaseError::data(format!(
            "Sybase numeric scale {} exceeds precision {}",
            dec.scale, dec.precision
        )));
    }
    let total_len = numeric_storage_len(dec.precision)?;
    let mag_len = total_len - 1;
    let abs = dec.mantissa.unsigned_abs();
    let be = abs.to_be_bytes();
    let lead_zero_end = 16 - mag_len;
    if be[..lead_zero_end].iter().any(|&b| b != 0) {
        return Err(SybaseError::data(format!(
            "Sybase decimal value {} exceeds precision {} storage width",
            dec.format_decimal(),
            dec.precision
        )));
    }

    let mut out = Vec::with_capacity(total_len);
    out.push(u8::from(dec.mantissa < 0));
    out.extend_from_slice(&be[lead_zero_end..]);
    Ok(out)
}

/// Decode 8-byte `MONEY` (`hi: i32` LE, `lo: u32` LE, exact scale `4`).
pub fn decode_money(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    if raw.len() != 8 {
        return Err(SybaseError::data(format!(
            "invalid MONEY byte length {}",
            raw.len()
        )));
    }
    let hi = i32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
    let lo = u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]);
    let combined = (i64::from(hi) << 32) | i64::from(lo);
    Ok(SybaseCellValue::Decimal(SybaseDecimal {
        mantissa: i128::from(combined),
        precision: 19,
        scale: 4,
    }))
}

/// Decode 4-byte `MONEY4` (`SMALLMONEY`, `i32` LE, exact scale `4`).
pub fn decode_money4(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    let arr: [u8; 4] = raw
        .try_into()
        .map_err(|_| SybaseError::data(format!("invalid MONEY4 byte length {}", raw.len())))?;
    let val = i32::from_le_bytes(arr);
    Ok(SybaseCellValue::Decimal(SybaseDecimal {
        mantissa: i128::from(val),
        precision: 10,
        scale: 4,
    }))
}

/// Decode nullable `MONEYN` (lengths `0`, `4`, `8`).
pub fn decode_moneyn(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    match raw.len() {
        0 => Ok(SybaseCellValue::Null),
        4 => decode_money4(raw),
        8 => decode_money(raw),
        other => Err(SybaseError::data(format!(
            "invalid MONEYN byte length {other}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::SybaseErrorKind;

    #[test]
    fn positive_and_negative_numeric_decode_exact_strings() {
        let pos = decode_numeric(&[0x00, 0x04, 0xD2], 10, 2).unwrap();
        let SybaseCellValue::Decimal(pos_dec) = pos else {
            panic!("expected decimal");
        };
        assert_eq!(pos_dec.format_decimal(), "12.34");

        let neg = decode_numeric(&[0x01, 0x04, 0xD2], 10, 2).unwrap();
        let SybaseCellValue::Decimal(neg_dec) = neg else {
            panic!("expected decimal");
        };
        assert_eq!(neg_dec.format_decimal(), "-12.34");
    }

    #[test]
    fn small_negative_fraction_formats_with_leading_zero() {
        let dec = SybaseDecimal::new(-5, 6, 3).unwrap();
        assert_eq!(dec.format_decimal(), "-0.005");
    }

    #[test]
    fn invalid_sign_byte_and_precision_out_of_range_return_data_error() {
        let bad_sign = decode_numeric(&[0x02, 0x01], 10, 2).unwrap_err();
        assert_eq!(bad_sign.kind, SybaseErrorKind::Data);

        let bad_prec = decode_numeric(&[0x00, 0x01], 39, 2).unwrap_err();
        assert_eq!(bad_prec.kind, SybaseErrorKind::Data);

        let bad_scale = decode_numeric(&[0x00, 0x01], 4, 5).unwrap_err();
        assert_eq!(bad_scale.kind, SybaseErrorKind::Data);

        let overflow = decode_numeric(
            &[0x00, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
            38,
            0,
        )
        .unwrap_err();
        assert_eq!(overflow.kind, SybaseErrorKind::Data);
    }

    #[test]
    fn negative_money_and_money4_decode_exact_scale_4() {
        let mut raw = Vec::new();
        raw.extend_from_slice(&(-1_i32).to_le_bytes());
        raw.extend_from_slice(&0xFFFF_D8F0_u32.to_le_bytes());
        let SybaseCellValue::Decimal(dec) = decode_money(&raw).unwrap() else {
            panic!("expected decimal");
        };
        assert_eq!(dec.format_decimal(), "-1.0000");

        let SybaseCellValue::Decimal(small) = decode_money4(&(-25_000_i32).to_le_bytes()).unwrap()
        else {
            panic!("expected decimal");
        };
        assert_eq!(small.format_decimal(), "-2.5000");
        assert_eq!(decode_moneyn(&[]).unwrap(), SybaseCellValue::Null);
    }

    #[test]
    fn nullable_intn_and_uintn_all_lengths() {
        assert_eq!(decode_intn(&[]).unwrap(), SybaseCellValue::Null);
        assert_eq!(decode_intn(&[250]).unwrap(), SybaseCellValue::Int64(250));
        assert_eq!(
            decode_intn(&(-1234_i16).to_le_bytes()).unwrap(),
            SybaseCellValue::Int64(-1234)
        );
        assert_eq!(
            decode_intn(&(-123_456_i32).to_le_bytes()).unwrap(),
            SybaseCellValue::Int64(-123_456)
        );
        assert_eq!(
            decode_intn(&(-9_000_000_000_i64).to_le_bytes()).unwrap(),
            SybaseCellValue::Int64(-9_000_000_000)
        );

        assert_eq!(decode_uintn(&[]).unwrap(), SybaseCellValue::Null);
        assert_eq!(decode_uintn(&[250]).unwrap(), SybaseCellValue::UInt64(250));
        assert_eq!(
            decode_uintn(&65_000_u16.to_le_bytes()).unwrap(),
            SybaseCellValue::UInt64(65_000)
        );
        assert_eq!(
            decode_uintn(&4_000_000_000_u32.to_le_bytes()).unwrap(),
            SybaseCellValue::UInt64(4_000_000_000)
        );
        assert_eq!(
            decode_uintn(&u64::MAX.to_le_bytes()).unwrap(),
            SybaseCellValue::UInt64(u64::MAX)
        );
    }

    #[test]
    fn numeric_38_digit_round_trip() {
        let max_38: i128 = 99_999_999_999_999_999_999_999_999_999_999_999_999;
        for mantissa in [max_38, -max_38, 0, 1, -1] {
            let dec = SybaseDecimal::new(mantissa, 38, 10).unwrap();
            let encoded = encode_numeric(&dec).unwrap();
            assert_eq!(encoded.len(), 17);
            let decoded = decode_numeric(&encoded, 38, 10).unwrap();
            assert_eq!(decoded, SybaseCellValue::Decimal(dec));
        }
    }
}
