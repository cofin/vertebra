//! Integration tests for arbitrary-precision PostgreSQL `NUMERIC` (`OID 1700`) codecs (`ch09:t04`).

extern crate _postgres as vertebra_postgres;

use bytes::BytesMut;
use vertebra_postgres::codecs::numeric::{
    decode_numeric_binary, decode_numeric_text, encode_decimal128_binary, encode_decimal256_binary,
    encode_numeric_binary, encode_numeric_text, numeric_from_decimal_parts,
};
use vertebra_postgres::errors::{PgCodecError, PostgresError};
use vertebra_postgres::result::PgNumeric;

#[test]
fn numeric_pg18_golden_trailing_scale_and_sub_unit_weight() {
    let golden_1_2300: [u8; 12] = [
        0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x00, 0x01, 0x08, 0xfc,
    ];
    let decoded = decode_numeric_binary(&golden_1_2300).unwrap();
    assert_eq!(
        decoded,
        PgNumeric::Finite {
            negative: false,
            weight: 0,
            dscale: 4,
            digits: vec![1, 2300],
        }
    );
    assert_eq!(encode_numeric_text(&decoded), "1.2300");
    assert_eq!(decode_numeric_text("1.2300").unwrap(), decoded);

    let mut reencoded = BytesMut::new();
    encode_numeric_binary(&decoded, &mut reencoded).unwrap();
    assert_eq!(&reencoded[..], &golden_1_2300);

    let sub = decode_numeric_text("-0.000056").unwrap();
    assert_eq!(
        sub,
        PgNumeric::Finite {
            negative: true,
            weight: -2,
            dscale: 6,
            digits: vec![5600],
        }
    );
    assert_eq!(encode_numeric_text(&sub), "-0.000056");

    let zero_scaled = decode_numeric_text("-0.000").unwrap();
    assert_eq!(
        zero_scaled,
        PgNumeric::Finite {
            negative: false,
            weight: 0,
            dscale: 3,
            digits: Vec::new(),
        }
    );
    assert_eq!(encode_numeric_text(&zero_scaled), "0.000");
}

#[test]
fn numeric_50_digit_precision_specials_and_malformed_wire_rejection() {
    let high_prec = "123456789012345678901234567890.00009876543210987654";
    let parsed = decode_numeric_text(high_prec).unwrap();
    assert_eq!(encode_numeric_text(&parsed), high_prec);
    let mut bin = BytesMut::new();
    encode_numeric_binary(&parsed, &mut bin).unwrap();
    assert_eq!(decode_numeric_binary(&bin).unwrap(), parsed);

    let big_exp = decode_numeric_text("1e1000").unwrap();
    let rendered = encode_numeric_text(&big_exp);
    assert_eq!(rendered.len(), 1001);
    assert!(rendered.starts_with('1'));

    for (raw, expected) in [
        ([0, 0, 0, 0, 0xc0, 0, 0, 0], PgNumeric::NaN),
        ([0, 0, 0, 0, 0xd0, 0, 0, 0], PgNumeric::PosInf),
        ([0, 0, 0, 0, 0xf0, 0, 0, 0], PgNumeric::NegInf),
    ] {
        assert_eq!(decode_numeric_binary(&raw).unwrap(), expected);
    }

    let snan_err = PgNumeric::from_decimal_parts(false, &[1], 0, true).unwrap_err();
    assert!(matches!(snan_err, PgCodecError::Data(_)));
    assert!(matches!(
        PostgresError::from(snan_err),
        PostgresError::Data(_)
    ));
    assert!(matches!(
        decode_numeric_text("sNaN"),
        Err(PostgresError::Data(_))
    ));
    assert!(matches!(
        decode_numeric_binary(&[0, 1, 0, 0, 0, 0, 0, 0, 0x27, 0x10]),
        Err(PostgresError::Data(_))
    ));
    assert!(matches!(
        decode_numeric_binary(&[0, 0, 0, 0, 0x80, 0, 0, 0]),
        Err(PostgresError::Data(_))
    ));
    assert!(matches!(
        decode_numeric_binary(&[0, 1, 0, 0, 0xc0, 0, 0, 0, 0, 1]),
        Err(PostgresError::Data(_))
    ));
}

fn reference_decimal_bytes(rendered: &str, scale: i8) -> Vec<u8> {
    let (negative, digit_str) = match rendered.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, rendered),
    };
    let digits: Vec<u8> = digit_str.bytes().map(|b| b - b'0').collect();
    let num = numeric_from_decimal_parts(negative, &digits, -i32::from(scale), false).unwrap();
    let mut out = BytesMut::new();
    encode_numeric_binary(&num, &mut out).unwrap();
    out.to_vec()
}

#[test]
fn direct_decimal128_and_decimal256_binary_parity() {
    let cases_128: &[(i128, u8, i8)] = &[
        (0, 18, 0),
        (0, 18, 4),
        (0, 18, -3),
        (12_300, 18, 4),
        (-56, 18, 6),
        (100, 10, 2),
        (5, 10, -2),
        (5, 10, -5),
        (999_999_999_999_999_999, 18, 4),
        (-999_999_999_999_999_999, 18, 9),
        (99_999_999_999_999_999_999_999_999_999_999_999_999, 38, 18),
        (-99_999_999_999_999_999_999_999_999_999_999_999_999, 38, 3),
        (i128::MIN, 39, 3),
        (i128::MAX, 39, 1),
    ];
    for &(raw, precision, scale) in cases_128 {
        let mut direct = BytesMut::new();
        encode_decimal128_binary(raw, precision, scale, &mut direct).unwrap();
        let expected = reference_decimal_bytes(&raw.to_string(), scale);
        assert_eq!(
            direct.as_ref(),
            expected.as_slice(),
            "Decimal128 mismatch for raw={raw}, precision={precision}, scale={scale}"
        );
    }

    let mut overflow_out = BytesMut::new();
    assert!(matches!(
        encode_decimal128_binary(1_000, 3, 2, &mut overflow_out),
        Err(PostgresError::Data(_))
    ));

    let cases_256: &[(arrow_buffer::i256, u8, i8)] = &[
        (arrow_buffer::i256::ZERO, 76, 0),
        (arrow_buffer::i256::ZERO, 76, 10),
        (arrow_buffer::i256::from_i128(123_456_789), 50, 4),
        (arrow_buffer::i256::from_i128(-987_654_321_000), 50, 6),
        (
            arrow_buffer::i256::from_string("12345678901234567890123456789012345678901234567890")
                .unwrap(),
            76,
            18,
        ),
        (
            arrow_buffer::i256::from_string("-99999999999999999999999999999999999999999999999999")
                .unwrap(),
            76,
            -5,
        ),
        (arrow_buffer::i256::MIN, 78, 3),
        (arrow_buffer::i256::MAX, 78, 2),
    ];
    for &(raw, precision, scale) in cases_256 {
        let mut direct = BytesMut::new();
        encode_decimal256_binary(raw, precision, scale, &mut direct).unwrap();
        let expected = reference_decimal_bytes(&raw.to_string(), scale);
        assert_eq!(
            direct.as_ref(),
            expected.as_slice(),
            "Decimal256 mismatch for raw={raw}, precision={precision}, scale={scale}"
        );
    }

    let mut overflow256 = BytesMut::new();
    assert!(matches!(
        encode_decimal256_binary(
            arrow_buffer::i256::from_i128(10_000),
            4,
            2,
            &mut overflow256
        ),
        Err(PostgresError::Data(_))
    ));
}
