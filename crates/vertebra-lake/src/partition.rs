//! Iceberg-compatible Murmur3 x86_32 hashing and partition transforms.

use chrono::{DateTime, Datelike, NaiveDate, Timelike};

use crate::catalog::PartitionTransform;
use crate::error::LakeError;
use crate::scan::ScalarValue;

const EPOCH_DAYS_OFFSET: i32 = 719_163;
const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_HOUR: i64 = 3_600 * MICROS_PER_SECOND;
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SECOND;

/// Compute the 32-bit x86 Murmur3 hash matching Apache Iceberg Appendix B (`seed = 0`).
#[must_use]
pub fn murmur3_x86_32(bytes: &[u8], seed: u32) -> i32 {
    const C1: u32 = 0xcc9e_2d51;
    const C2: u32 = 0x1b87_3593;

    let mut h1 = seed;
    let nblocks = bytes.len() / 4;

    for i in 0..nblocks {
        let offset = i * 4;
        let mut k1 = u32::from_le_bytes([
            bytes[offset],
            bytes[offset + 1],
            bytes[offset + 2],
            bytes[offset + 3],
        ]);
        k1 = k1.wrapping_mul(C1);
        k1 = k1.rotate_left(15);
        k1 = k1.wrapping_mul(C2);

        h1 ^= k1;
        h1 = h1.rotate_left(13);
        h1 = h1.wrapping_mul(5).wrapping_add(0xe654_6b64);
    }

    let tail = &bytes[nblocks * 4..];
    let mut k1: u32 = 0;
    match tail.len() {
        3 => {
            k1 ^= u32::from(tail[2]) << 16;
            k1 ^= u32::from(tail[1]) << 8;
            k1 ^= u32::from(tail[0]);
            k1 = k1.wrapping_mul(C1);
            k1 = k1.rotate_left(15);
            k1 = k1.wrapping_mul(C2);
            h1 ^= k1;
        }
        2 => {
            k1 ^= u32::from(tail[1]) << 8;
            k1 ^= u32::from(tail[0]);
            k1 = k1.wrapping_mul(C1);
            k1 = k1.rotate_left(15);
            k1 = k1.wrapping_mul(C2);
            h1 ^= k1;
        }
        1 => {
            k1 ^= u32::from(tail[0]);
            k1 = k1.wrapping_mul(C1);
            k1 = k1.rotate_left(15);
            k1 = k1.wrapping_mul(C2);
            h1 ^= k1;
        }
        _ => {}
    }

    h1 ^= bytes.len() as u32;
    h1 ^= h1 >> 16;
    h1 = h1.wrapping_mul(0x85eb_ca6b);
    h1 ^= h1 >> 13;
    h1 = h1.wrapping_mul(0xc2b2_ae35);
    h1 ^= h1 >> 16;

    h1 as i32
}

/// Encode a signed 128-bit integer as minimal big-endian two's-complement bytes per Iceberg spec.
#[must_use]
pub fn i128_to_minimal_be_bytes(value: i128) -> Vec<u8> {
    let raw = value.to_be_bytes();
    let mut start = 0usize;
    while start + 1 < raw.len() {
        let cur = raw[start];
        let next = raw[start + 1];
        if (cur == 0x00 && (next & 0x80) == 0) || (cur == 0xFF && (next & 0x80) != 0) {
            start += 1;
        } else {
            break;
        }
    }
    raw[start..].to_vec()
}

/// Decode minimal big-endian two's-complement bytes into a signed 128-bit integer.
pub fn minimal_be_bytes_to_i128(bytes: &[u8]) -> Result<i128, LakeError> {
    if bytes.is_empty() || bytes.len() > 16 {
        return Err(LakeError::InvalidInput(format!(
            "invalid decimal byte length {}; expected 1..=16",
            bytes.len()
        )));
    }
    let sign_fill = if (bytes[0] & 0x80) != 0 { 0xFF } else { 0x00 };
    let mut buf = [sign_fill; 16];
    let offset = 16 - bytes.len();
    buf[offset..].copy_from_slice(bytes);
    Ok(i128::from_be_bytes(buf))
}

/// Compute the Apache Iceberg Appendix B bucket hash of a typed [`ScalarValue`].
pub fn iceberg_bucket_hash(value: &ScalarValue) -> Result<i32, LakeError> {
    match value {
        ScalarValue::Int32(v) | ScalarValue::Date32(v) => {
            Ok(murmur3_x86_32(&i64::from(*v).to_le_bytes(), 0))
        }
        ScalarValue::Int64(v) | ScalarValue::Time64Micros(v) | ScalarValue::TimestampMicros(v) => {
            Ok(murmur3_x86_32(&v.to_le_bytes(), 0))
        }
        ScalarValue::Decimal128 { value, .. } => {
            let bytes = i128_to_minimal_be_bytes(*value);
            Ok(murmur3_x86_32(&bytes, 0))
        }
        ScalarValue::String(s) => Ok(murmur3_x86_32(s.as_bytes(), 0)),
        ScalarValue::Binary(b) => Ok(murmur3_x86_32(b, 0)),
        ScalarValue::Uuid(u) => Ok(murmur3_x86_32(u, 0)),
        other => Err(LakeError::Unsupported(format!(
            "Iceberg bucket transform is not supported for scalar type {other:?}"
        ))),
    }
}

/// Compute `(iceberg_bucket_hash(value) & i32::MAX) % num_buckets`.
pub fn bucket_partition(value: &ScalarValue, num_buckets: u32) -> Result<i32, LakeError> {
    if num_buckets == 0 {
        return Err(LakeError::InvalidInput(
            "num_buckets must be >= 1".to_string(),
        ));
    }
    let buckets = i32::try_from(num_buckets).map_err(|_| {
        LakeError::InvalidInput(format!("num_buckets {num_buckets} exceeds i32::MAX"))
    })?;
    let hash = iceberg_bucket_hash(value)?;
    Ok((hash & i32::MAX) % buckets)
}

fn date32_to_naive_date(days: i32) -> Result<NaiveDate, LakeError> {
    let ce_days = days
        .checked_add(EPOCH_DAYS_OFFSET)
        .ok_or_else(|| LakeError::InvalidInput(format!("date32 overflow: {days}")))?;
    NaiveDate::from_num_days_from_ce_opt(ce_days)
        .ok_or_else(|| LakeError::InvalidInput(format!("invalid date32 value: {days}")))
}

fn timestamp_micros_to_date(micros: i64) -> Result<NaiveDate, LakeError> {
    let dt = DateTime::from_timestamp_micros(micros)
        .ok_or_else(|| LakeError::InvalidInput(format!("invalid timestamp micros: {micros}")))?;
    Ok(dt.date_naive())
}

/// Apply an Iceberg [`PartitionTransform`] to an optional [`ScalarValue`].
pub fn apply_partition_transform(
    value: Option<&ScalarValue>,
    transform: &PartitionTransform,
) -> Result<Option<ScalarValue>, LakeError> {
    let Some(val) = value else {
        return Ok(None);
    };
    match transform {
        PartitionTransform::Void => Ok(None),
        PartitionTransform::Identity => Ok(Some(val.clone())),
        PartitionTransform::Bucket(n) => Ok(Some(ScalarValue::Int32(bucket_partition(val, *n)?))),
        PartitionTransform::Truncate(width) => {
            if *width == 0 {
                return Err(LakeError::InvalidInput(
                    "truncate width must be >= 1".to_string(),
                ));
            }
            match val {
                ScalarValue::Int32(v) => {
                    let w = i32::try_from(*width).map_err(|_| {
                        LakeError::InvalidInput(format!("truncate width {width} exceeds i32::MAX"))
                    })?;
                    let truncated = v.checked_sub(v.rem_euclid(w)).ok_or_else(|| {
                        LakeError::InvalidInput(format!(
                            "int32 truncate[{width}] overflow for value {v}"
                        ))
                    })?;
                    Ok(Some(ScalarValue::Int32(truncated)))
                }
                ScalarValue::Int64(v) => {
                    let w = i64::from(*width);
                    let truncated = v.checked_sub(v.rem_euclid(w)).ok_or_else(|| {
                        LakeError::InvalidInput(format!(
                            "int64 truncate[{width}] overflow for value {v}"
                        ))
                    })?;
                    Ok(Some(ScalarValue::Int64(truncated)))
                }
                ScalarValue::Decimal128 {
                    value: v,
                    precision,
                    scale,
                } => {
                    let w = i128::from(*width);
                    let truncated = v.checked_sub(v.rem_euclid(w)).ok_or_else(|| {
                        LakeError::InvalidInput(format!(
                            "decimal128 truncate[{width}] overflow for value {v}"
                        ))
                    })?;
                    Ok(Some(ScalarValue::Decimal128 {
                        value: truncated,
                        precision: *precision,
                        scale: *scale,
                    }))
                }
                ScalarValue::String(s) => {
                    let truncated: String = s.chars().take(*width as usize).collect();
                    Ok(Some(ScalarValue::String(truncated)))
                }
                ScalarValue::Binary(b) => {
                    let end = b.len().min(*width as usize);
                    Ok(Some(ScalarValue::Binary(b[..end].to_vec())))
                }
                other => Err(LakeError::Unsupported(format!(
                    "truncate transform not supported for {other:?}"
                ))),
            }
        }
        PartitionTransform::Year => {
            let date = match val {
                ScalarValue::Date32(d) => date32_to_naive_date(*d)?,
                ScalarValue::TimestampMicros(us) => timestamp_micros_to_date(*us)?,
                other => {
                    return Err(LakeError::Unsupported(format!(
                        "year transform not supported for {other:?}"
                    )));
                }
            };
            Ok(Some(ScalarValue::Int32(date.year() - 1970)))
        }
        PartitionTransform::Month => {
            let date = match val {
                ScalarValue::Date32(d) => date32_to_naive_date(*d)?,
                ScalarValue::TimestampMicros(us) => timestamp_micros_to_date(*us)?,
                other => {
                    return Err(LakeError::Unsupported(format!(
                        "month transform not supported for {other:?}"
                    )));
                }
            };
            let months = (date.year() - 1970) * 12 + (date.month0() as i32);
            Ok(Some(ScalarValue::Int32(months)))
        }
        PartitionTransform::Day => match val {
            ScalarValue::Date32(d) => Ok(Some(ScalarValue::Date32(*d))),
            ScalarValue::TimestampMicros(us) => {
                let days = i32::try_from(us.div_euclid(MICROS_PER_DAY)).map_err(|_| {
                    LakeError::InvalidInput(format!("day transform overflow for timestamp {us}"))
                })?;
                Ok(Some(ScalarValue::Date32(days)))
            }
            other => Err(LakeError::Unsupported(format!(
                "day transform not supported for {other:?}"
            ))),
        },
        PartitionTransform::Hour => match val {
            ScalarValue::TimestampMicros(us) => {
                let hours = i32::try_from(us.div_euclid(MICROS_PER_HOUR)).map_err(|_| {
                    LakeError::InvalidInput(format!("hour transform overflow for timestamp {us}"))
                })?;
                Ok(Some(ScalarValue::Int32(hours)))
            }
            other => Err(LakeError::Unsupported(format!(
                "hour transform not supported for {other:?}"
            ))),
        },
    }
}

/// Format an Iceberg temporal timestamp microsecond value's hour component for partition paths.
#[must_use]
pub fn timestamp_micros_hour_of_day(micros: i64) -> Option<u32> {
    DateTime::from_timestamp_micros(micros).map(|dt| dt.hour())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iceberg_appendix_b_murmur3_test_vectors() {
        assert_eq!(
            iceberg_bucket_hash(&ScalarValue::Int32(34)).unwrap(),
            2_017_239_379
        );
        assert_eq!(
            iceberg_bucket_hash(&ScalarValue::Int64(34)).unwrap(),
            2_017_239_379
        );
        assert_eq!(
            iceberg_bucket_hash(&ScalarValue::Decimal128 {
                value: 1420,
                precision: 9,
                scale: 2,
            })
            .unwrap(),
            -500_754_589
        );
        // 2017-11-16 is 17486 days since 1970-01-01.
        assert_eq!(
            iceberg_bucket_hash(&ScalarValue::Date32(17_486)).unwrap(),
            -653_330_422
        );
        // 22:31:08 = 81068 seconds = 81_068_000_000 microseconds.
        assert_eq!(
            iceberg_bucket_hash(&ScalarValue::Time64Micros(81_068_000_000)).unwrap(),
            -662_762_989
        );
        // 2017-11-16T22:31:08 UTC = 1_510_871_468_000_000 microseconds.
        assert_eq!(
            iceberg_bucket_hash(&ScalarValue::TimestampMicros(1_510_871_468_000_000)).unwrap(),
            -2_047_944_441
        );
        assert_eq!(
            iceberg_bucket_hash(&ScalarValue::String("iceberg".to_string())).unwrap(),
            1_210_000_089
        );
        let uuid = uuid::Uuid::parse_str("f79c3e09-677c-4bbd-a479-3f349cb785e7").unwrap();
        assert_eq!(
            iceberg_bucket_hash(&ScalarValue::Uuid(*uuid.as_bytes())).unwrap(),
            1_488_055_340
        );
        assert_eq!(
            iceberg_bucket_hash(&ScalarValue::Binary(vec![0x00, 0x01, 0x02, 0x03])).unwrap(),
            -188_683_207
        );
    }

    #[test]
    fn bucket_truncate_and_temporal_transforms() {
        assert!(matches!(
            bucket_partition(&ScalarValue::Int32(34), 0),
            Err(LakeError::InvalidInput(_))
        ));
        assert_eq!(
            bucket_partition(&ScalarValue::Int32(34), 16).unwrap(),
            2_017_239_379 % 16
        );

        assert_eq!(
            apply_partition_transform(
                Some(&ScalarValue::Int32(-1)),
                &PartitionTransform::Truncate(10)
            )
            .unwrap(),
            Some(ScalarValue::Int32(-10))
        );
        assert_eq!(
            apply_partition_transform(
                Some(&ScalarValue::String("iceberg".to_string())),
                &PartitionTransform::Truncate(3)
            )
            .unwrap(),
            Some(ScalarValue::String("ice".to_string()))
        );
        assert_eq!(
            apply_partition_transform(
                Some(&ScalarValue::Binary(vec![1, 2, 3, 4])),
                &PartitionTransform::Truncate(2)
            )
            .unwrap(),
            Some(ScalarValue::Binary(vec![1, 2]))
        );
        assert!(matches!(
            apply_partition_transform(
                Some(&ScalarValue::Int32(5)),
                &PartitionTransform::Truncate(0)
            ),
            Err(LakeError::InvalidInput(_))
        ));

        // 2017-11-16 = 17486 days; year = 47, month = 47*12 + 10 = 574.
        assert_eq!(
            apply_partition_transform(
                Some(&ScalarValue::Date32(17_486)),
                &PartitionTransform::Year
            )
            .unwrap(),
            Some(ScalarValue::Int32(47))
        );
        assert_eq!(
            apply_partition_transform(
                Some(&ScalarValue::Date32(17_486)),
                &PartitionTransform::Month
            )
            .unwrap(),
            Some(ScalarValue::Int32(574))
        );
        assert_eq!(
            apply_partition_transform(
                Some(&ScalarValue::TimestampMicros(1_510_871_468_000_000)),
                &PartitionTransform::Day
            )
            .unwrap(),
            Some(ScalarValue::Date32(17_486))
        );
        assert_eq!(
            apply_partition_transform(
                Some(&ScalarValue::TimestampMicros(1_510_871_468_000_000)),
                &PartitionTransform::Hour
            )
            .unwrap(),
            Some(ScalarValue::Int32(17_486 * 24 + 22))
        );
        assert_eq!(
            apply_partition_transform(Some(&ScalarValue::Int32(1)), &PartitionTransform::Void)
                .unwrap(),
            None
        );
        assert_eq!(
            apply_partition_transform(None, &PartitionTransform::Identity).unwrap(),
            None
        );
    }

    #[test]
    fn decimal_minimal_be_roundtrip() {
        for v in [
            0_i128,
            1,
            -1,
            127,
            128,
            -128,
            -129,
            1420,
            -1420,
            i128::MAX,
            i128::MIN,
        ] {
            let bytes = i128_to_minimal_be_bytes(v);
            assert_eq!(minimal_be_bytes_to_i128(&bytes).unwrap(), v);
        }
    }
}
