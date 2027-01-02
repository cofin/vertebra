//! Arbitrary-precision PostgreSQL `NUMERIC` (`OID 1700`) binary (base-10000) and text codecs.

use bytes::{BufMut, BytesMut};

use super::error::PgCodecError;
use super::oids::PgNumeric;

/// Wire sign flag for positive finite `NUMERIC`.
pub const NUMERIC_POS: u16 = 0x0000;
/// Wire sign flag for negative finite `NUMERIC`.
pub const NUMERIC_NEG: u16 = 0x4000;
/// Wire sign flag for `NUMERIC` quiet `NaN`.
pub const NUMERIC_NAN: u16 = 0xC000;
/// Wire sign flag for `NUMERIC` `+Infinity` (PG14+).
pub const NUMERIC_PINF: u16 = 0xD000;
/// Wire sign flag for `NUMERIC` `-Infinity` (PG14+).
pub const NUMERIC_NINF: u16 = 0xF000;
/// Maximum PostgreSQL `NUMERIC` display scale (`0x3FFF` = `16_383`).
pub const MAX_DSCALE: u16 = 0x3FFF;
/// Maximum number of base-10000 digit groups accepted on the wire.
pub const MAX_NUMERIC_DIGITS: usize = 32_768;

const POW10: [i16; 4] = [1, 10, 100, 1000];

const POW10_U128: [u128; 39] = {
    let mut table = [1u128; 39];
    let mut i = 1;
    while i < 39 {
        table[i] = table[i - 1] * 10;
        i += 1;
    }
    table
};

#[cfg(feature = "arrow-ffi")]
const POW10_U256: [[u64; 4]; 78] = {
    let mut table = [[0u64; 4]; 78];
    table[0] = [1, 0, 0, 0];
    let mut i = 1;
    while i < 78 {
        let prev = table[i - 1];
        let mut next = [0u64; 4];
        let mut carry: u128 = 0;
        let mut limb = 0;
        while limb < 4 {
            let prod = (prev[limb] as u128) * 10 + carry;
            next[limb] = prod as u64;
            carry = prod >> 64;
            limb += 1;
        }
        table[i] = next;
        i += 1;
    }
    table
};

#[cfg(feature = "arrow-ffi")]
#[inline]
fn u256_ge(lhs: &[u64; 4], rhs: &[u64; 4]) -> bool {
    let mut i = 4;
    while i > 0 {
        i -= 1;
        if lhs[i] != rhs[i] {
            return lhs[i] > rhs[i];
        }
    }
    true
}

#[cfg(feature = "arrow-ffi")]
#[inline]
fn div_rem_u256_by_u64(limbs: &mut [u64; 4], divisor: u64) -> u64 {
    let mut rem: u128 = 0;
    let div = u128::from(divisor);
    for i in (0..4).rev() {
        let cur = (rem << 64) | u128::from(limbs[i]);
        limbs[i] = (cur / div) as u64;
        rem = cur % div;
    }
    rem as u64
}

/// Encode an Arrow `Decimal128` unscaled `i128` directly into PostgreSQL binary `numeric_recv`
/// wire format using a stack-allocated base-10000 buffer with zero heap allocations.
#[inline]
pub fn encode_decimal128_binary(
    raw: i128,
    precision: u8,
    scale: i8,
    out: &mut BytesMut,
) -> Result<(), PgCodecError> {
    let mag = raw.unsigned_abs();
    if precision <= 38 && mag != 0 && mag >= POW10_U128[usize::from(precision)] {
        return Err(PgCodecError::Data(format!(
            "Arrow Decimal128 value {raw} exceeds declared precision {precision}"
        )));
    }
    encode_u128_scaled_binary(raw < 0, mag, scale, out)
}

/// Encode an Arrow `Decimal128` unscaled `i128` directly into PostgreSQL text `NUMERIC` format
/// with exact display scale trailing zeros and zero heap allocations.
#[inline]
pub fn encode_decimal128_text(
    raw: i128,
    precision: u8,
    scale: i8,
    out: &mut BytesMut,
) -> Result<(), PgCodecError> {
    let mag = raw.unsigned_abs();
    if precision <= 38 && mag != 0 && mag >= POW10_U128[usize::from(precision)] {
        return Err(PgCodecError::Data(format!(
            "Arrow Decimal128 value {raw} exceeds declared precision {precision}"
        )));
    }
    if mag == 0 {
        write_zero_decimal_text(scale, out);
        return Ok(());
    }
    let mut buf = itoa::Buffer::new();
    let digits = buf.format(mag).as_bytes();
    write_scaled_digits_text(raw < 0, digits, scale, out);
    Ok(())
}

/// Encode a signed 128-bit integer directly into PostgreSQL binary `numeric_recv` wire format
/// with `scale = 0` and zero heap allocations.
#[inline]
pub fn encode_i128_as_numeric_binary(raw: i128, out: &mut BytesMut) -> Result<(), PgCodecError> {
    encode_u128_scaled_binary(raw < 0, raw.unsigned_abs(), 0, out)
}

#[inline]
fn write_zero_decimal_text(scale: i8, out: &mut BytesMut) {
    if scale <= 0 {
        out.put_u8(b'0');
    } else {
        let s = scale as usize;
        out.reserve(2 + s);
        out.put_slice(b"0.");
        for _ in 0..s {
            out.put_u8(b'0');
        }
    }
}

#[inline]
fn write_scaled_digits_text(negative: bool, digits: &[u8], scale: i8, out: &mut BytesMut) {
    if negative {
        out.put_u8(b'-');
    }
    if scale <= 0 {
        let zeros = (-i32::from(scale)) as usize;
        out.reserve(digits.len() + zeros);
        out.put_slice(digits);
        for _ in 0..zeros {
            out.put_u8(b'0');
        }
    } else {
        let s = scale as usize;
        if digits.len() <= s {
            let leading_zeros = s - digits.len();
            out.reserve(2 + s);
            out.put_slice(b"0.");
            for _ in 0..leading_zeros {
                out.put_u8(b'0');
            }
            out.put_slice(digits);
        } else {
            let split = digits.len() - s;
            out.reserve(digits.len() + 1);
            out.put_slice(&digits[..split]);
            out.put_u8(b'.');
            out.put_slice(&digits[split..]);
        }
    }
}

#[inline]
fn encode_u128_scaled_binary(
    negative: bool,
    mag: u128,
    scale: i8,
    out: &mut BytesMut,
) -> Result<(), PgCodecError> {
    let exp = -i32::from(scale);
    let dscale = i32::from(scale).max(0) as u16;
    if mag == 0 {
        out.reserve(8);
        out.put_i16(0);
        out.put_i16(0);
        out.put_u16(NUMERIC_POS);
        out.put_u16(dscale);
        return Ok(());
    }

    let g_min = exp.div_euclid(4);
    let rem = exp.rem_euclid(4) as usize;
    let shift = POW10_U128[rem];
    let inv_shift = POW10_U128[4 - rem];

    let mut rev_digits = [0i16; 11];
    rev_digits[0] = ((mag % inv_shift) * shift) as i16;
    let mut len = 1usize;
    let mut q = mag / inv_shift;
    while q > 0 {
        rev_digits[len] = (q % 10_000) as i16;
        q /= 10_000;
        len += 1;
    }

    let mut low = 0usize;
    while low < len && rev_digits[low] == 0 {
        low += 1;
    }

    let weight_i32 = g_min + (len as i32) - 1;
    let weight = i16::try_from(weight_i32).map_err(|_| {
        PgCodecError::Data(format!(
            "NUMERIC base-10000 weight {weight_i32} overflows signed 16-bit integer"
        ))
    })?;
    let ndigits = (len - low) as i16;
    let sign = if negative { NUMERIC_NEG } else { NUMERIC_POS };

    out.reserve(8 + (len - low) * 2);
    out.put_i16(ndigits);
    out.put_i16(weight);
    out.put_u16(sign);
    out.put_u16(dscale);
    for idx in (low..len).rev() {
        out.put_i16(rev_digits[idx]);
    }
    Ok(())
}

/// Encode an Arrow `Decimal256` unscaled [`arrow_buffer::i256`] directly into PostgreSQL binary
/// `numeric_recv` wire format using a stack-allocated base-10000 buffer with zero heap allocations.
#[cfg(feature = "arrow-ffi")]
#[inline]
pub fn encode_decimal256_binary(
    raw: arrow_buffer::i256,
    precision: u8,
    scale: i8,
    out: &mut BytesMut,
) -> Result<(), PgCodecError> {
    let le = raw.to_le_bytes();
    let mut limbs = [
        u64::from_le_bytes([le[0], le[1], le[2], le[3], le[4], le[5], le[6], le[7]]),
        u64::from_le_bytes([le[8], le[9], le[10], le[11], le[12], le[13], le[14], le[15]]),
        u64::from_le_bytes([
            le[16], le[17], le[18], le[19], le[20], le[21], le[22], le[23],
        ]),
        u64::from_le_bytes([
            le[24], le[25], le[26], le[27], le[28], le[29], le[30], le[31],
        ]),
    ];
    let negative = raw.is_negative();
    if negative {
        let mut carry = true;
        for limb in &mut limbs {
            let inv = !*limb;
            let (sum, overflow) = inv.overflowing_add(u64::from(carry));
            *limb = sum;
            carry = overflow;
        }
    }

    let is_zero = limbs == [0, 0, 0, 0];
    if !is_zero && precision <= 77 && u256_ge(&limbs, &POW10_U256[usize::from(precision)]) {
        return Err(PgCodecError::Data(format!(
            "Arrow Decimal256 value {raw} exceeds declared precision {precision}"
        )));
    }

    let exp = -i32::from(scale);
    let dscale = i32::from(scale).max(0) as u16;
    if is_zero {
        out.reserve(8);
        out.put_i16(0);
        out.put_i16(0);
        out.put_u16(NUMERIC_POS);
        out.put_u16(dscale);
        return Ok(());
    }

    let g_min = exp.div_euclid(4);
    let rem = exp.rem_euclid(4) as usize;
    let shift = POW10_U128[rem] as u64;
    let inv_shift = POW10_U128[4 - rem] as u64;

    let mut rev_digits = [0i16; 21];
    let low_rem = div_rem_u256_by_u64(&mut limbs, inv_shift);
    rev_digits[0] = (low_rem * shift) as i16;
    let mut len = 1usize;
    while limbs != [0, 0, 0, 0] {
        rev_digits[len] = div_rem_u256_by_u64(&mut limbs, 10_000) as i16;
        len += 1;
    }

    let mut low = 0usize;
    while low < len && rev_digits[low] == 0 {
        low += 1;
    }

    let weight_i32 = g_min + (len as i32) - 1;
    let weight = i16::try_from(weight_i32).map_err(|_| {
        PgCodecError::Data(format!(
            "NUMERIC base-10000 weight {weight_i32} overflows signed 16-bit integer"
        ))
    })?;
    let ndigits = (len - low) as i16;
    let sign = if negative { NUMERIC_NEG } else { NUMERIC_POS };

    out.reserve(8 + (len - low) * 2);
    out.put_i16(ndigits);
    out.put_i16(weight);
    out.put_u16(sign);
    out.put_u16(dscale);
    for idx in (low..len).rev() {
        out.put_i16(rev_digits[idx]);
    }
    Ok(())
}

/// Encode an Arrow `Decimal256` unscaled [`arrow_buffer::i256`] directly into PostgreSQL text
/// `NUMERIC` format with exact display scale trailing zeros and zero heap allocations.
#[cfg(feature = "arrow-ffi")]
#[inline]
pub fn encode_decimal256_text(
    raw: arrow_buffer::i256,
    precision: u8,
    scale: i8,
    out: &mut BytesMut,
) -> Result<(), PgCodecError> {
    let le = raw.to_le_bytes();
    let mut limbs = [
        u64::from_le_bytes([le[0], le[1], le[2], le[3], le[4], le[5], le[6], le[7]]),
        u64::from_le_bytes([le[8], le[9], le[10], le[11], le[12], le[13], le[14], le[15]]),
        u64::from_le_bytes([
            le[16], le[17], le[18], le[19], le[20], le[21], le[22], le[23],
        ]),
        u64::from_le_bytes([
            le[24], le[25], le[26], le[27], le[28], le[29], le[30], le[31],
        ]),
    ];
    let negative = raw.is_negative();
    if negative {
        let mut carry = true;
        for limb in &mut limbs {
            let inv = !*limb;
            let (sum, overflow) = inv.overflowing_add(u64::from(carry));
            *limb = sum;
            carry = overflow;
        }
    }

    let is_zero = limbs == [0, 0, 0, 0];
    if !is_zero && precision <= 77 && u256_ge(&limbs, &POW10_U256[usize::from(precision)]) {
        return Err(PgCodecError::Data(format!(
            "Arrow Decimal256 value {raw} exceeds declared precision {precision}"
        )));
    }
    if is_zero {
        write_zero_decimal_text(scale, out);
        return Ok(());
    }

    let mut rev_chunks = [0u64; 9];
    let mut chunk_count = 0usize;
    while limbs != [0, 0, 0, 0] {
        rev_chunks[chunk_count] = div_rem_u256_by_u64(&mut limbs, 1_000_000_000);
        chunk_count += 1;
    }

    let mut digit_buf = [0u8; 81];
    let mut pos = 0usize;
    let mut itoa_buf = itoa::Buffer::new();
    let top = itoa_buf.format(rev_chunks[chunk_count - 1]).as_bytes();
    digit_buf[pos..pos + top.len()].copy_from_slice(top);
    pos += top.len();

    for idx in (0..chunk_count - 1).rev() {
        let mut v = rev_chunks[idx];
        for offset in (0..9).rev() {
            digit_buf[pos + offset] = b'0' + (v % 10) as u8;
            v /= 10;
        }
        pos += 9;
    }

    write_scaled_digits_text(negative, &digit_buf[..pos], scale, out);
    Ok(())
}

/// Normalize leading and trailing zero base-10000 digit groups while preserving `dscale`.
pub fn normalize_finite_parts(
    negative: bool,
    mut weight: i16,
    dscale: u16,
    digits: &[i16],
) -> Result<PgNumeric, PgCodecError> {
    if dscale > MAX_DSCALE {
        return Err(PgCodecError::Data(format!(
            "NUMERIC dscale {dscale} exceeds maximum {MAX_DSCALE}"
        )));
    }
    if digits.len() > MAX_NUMERIC_DIGITS {
        return Err(PgCodecError::Data(format!(
            "NUMERIC ndigits {} exceeds maximum {MAX_NUMERIC_DIGITS}",
            digits.len()
        )));
    }
    for &d in digits {
        if !(0..=9999).contains(&d) {
            return Err(PgCodecError::Data(format!(
                "NUMERIC base-10000 digit {d} is outside 0..=9999"
            )));
        }
    }

    let mut slice = digits;
    while let Some(&0) = slice.first() {
        slice = &slice[1..];
        weight = weight
            .checked_sub(1)
            .ok_or_else(|| PgCodecError::Data("NUMERIC weight underflow".to_string()))?;
    }
    while let Some(&0) = slice.last() {
        slice = &slice[..slice.len() - 1];
    }

    if slice.is_empty() {
        Ok(PgNumeric::Finite {
            negative: false,
            weight: 0,
            dscale,
            digits: Vec::new(),
        })
    } else {
        Ok(PgNumeric::Finite {
            negative,
            weight,
            dscale,
            digits: slice.to_vec(),
        })
    }
}

/// Construct a [`PgNumeric`] from base-10 digits (`0..=9`) and a base-10 exponent.
pub fn numeric_from_decimal_parts(
    negative: bool,
    base10_digits: &[u8],
    exponent: i32,
    signaling_nan: bool,
) -> Result<PgNumeric, PgCodecError> {
    if signaling_nan {
        return Err(PgCodecError::Data(
            "PostgreSQL NUMERIC does not support signaling NaN (sNaN)".to_string(),
        ));
    }
    for &d in base10_digits {
        if d > 9 {
            return Err(PgCodecError::Data(format!(
                "invalid base-10 digit {d} in Decimal tuple"
            )));
        }
    }

    let dscale_i32 = (-exponent).max(0);
    if dscale_i32 > i32::from(MAX_DSCALE) {
        return Err(PgCodecError::Data(format!(
            "NUMERIC decimal scale {dscale_i32} exceeds maximum {MAX_DSCALE}"
        )));
    }
    let dscale = dscale_i32 as u16;

    let mut first_nz = 0;
    while first_nz < base10_digits.len() && base10_digits[first_nz] == 0 {
        first_nz += 1;
    }
    if first_nz == base10_digits.len() {
        return Ok(PgNumeric::Finite {
            negative: false,
            weight: 0,
            dscale,
            digits: Vec::new(),
        });
    }

    let mut last_nz = base10_digits.len();
    while last_nz > first_nz && base10_digits[last_nz - 1] == 0 {
        last_nz -= 1;
    }
    let trimmed = &base10_digits[first_nz..last_nz];
    let trailing_zeros = (base10_digits.len() - last_nz) as i32;
    let adj_exp = exponent
        .checked_add(trailing_zeros)
        .ok_or_else(|| PgCodecError::Data("NUMERIC exponent overflow".to_string()))?;
    let num_digits = i32::try_from(trimmed.len())
        .map_err(|_| PgCodecError::Data("NUMERIC digit length overflow".to_string()))?;
    let int_len = num_digits
        .checked_add(adj_exp)
        .ok_or_else(|| PgCodecError::Data("NUMERIC integer length overflow".to_string()))?;

    let p10_max = int_len
        .checked_sub(1)
        .ok_or_else(|| PgCodecError::Data("NUMERIC power underflow".to_string()))?;
    let p10_min = adj_exp;
    let g_max = p10_max.div_euclid(4);
    let g_min = p10_min.div_euclid(4);

    let weight = i16::try_from(g_max).map_err(|_| {
        PgCodecError::Data(format!(
            "NUMERIC base-10000 weight {g_max} overflows signed 16-bit integer"
        ))
    })?;
    let group_span = g_max
        .checked_sub(g_min)
        .and_then(|v| v.checked_add(1))
        .ok_or_else(|| PgCodecError::Data("NUMERIC group span overflow".to_string()))?;
    let group_count = usize::try_from(group_span)
        .map_err(|_| PgCodecError::Data("NUMERIC invalid group count".to_string()))?;
    if group_count > MAX_NUMERIC_DIGITS {
        return Err(PgCodecError::Data(format!(
            "NUMERIC requires {group_count} base-10000 groups, exceeding maximum {MAX_NUMERIC_DIGITS}"
        )));
    }

    let mut groups = vec![0i16; group_count];
    for (idx, &digit) in trimmed.iter().enumerate() {
        if digit == 0 {
            continue;
        }
        let j = idx as i32;
        let p10 = int_len - 1 - j;
        let g = p10.div_euclid(4);
        let r = p10.rem_euclid(4) as usize;
        let group_idx = (g_max - g) as usize;
        groups[group_idx] += i16::from(digit) * POW10[r];
    }

    normalize_finite_parts(negative, weight, dscale, &groups)
}

/// Decode a PostgreSQL binary `NUMERIC` (`numeric_send`) frame.
pub fn decode_numeric_binary(raw: &[u8]) -> Result<PgNumeric, PgCodecError> {
    if raw.len() < 8 {
        return Err(PgCodecError::Data(format!(
            "NUMERIC binary payload too short ({} bytes, expected >= 8)",
            raw.len()
        )));
    }
    let ndigits_i16 = i16::from_be_bytes([raw[0], raw[1]]);
    let weight = i16::from_be_bytes([raw[2], raw[3]]);
    let sign = u16::from_be_bytes([raw[4], raw[5]]);
    let dscale = u16::from_be_bytes([raw[6], raw[7]]);

    if ndigits_i16 < 0 {
        return Err(PgCodecError::Data(format!(
            "NUMERIC binary ndigits {ndigits_i16} must be non-negative"
        )));
    }
    let ndigits = ndigits_i16 as usize;
    if ndigits > MAX_NUMERIC_DIGITS {
        return Err(PgCodecError::Data(format!(
            "NUMERIC binary ndigits {ndigits} exceeds maximum {MAX_NUMERIC_DIGITS}"
        )));
    }
    let expected_len = 8 + ndigits * 2;
    if raw.len() != expected_len {
        return Err(PgCodecError::Data(format!(
            "NUMERIC binary length {} does not match header ndigits {ndigits} ({expected_len} bytes)",
            raw.len()
        )));
    }

    match sign {
        NUMERIC_NAN => {
            if ndigits != 0 || weight != 0 || dscale != 0 {
                return Err(PgCodecError::Data(
                    "NUMERIC NaN frame must have zero ndigits, weight, and dscale".to_string(),
                ));
            }
            Ok(PgNumeric::NaN)
        }
        NUMERIC_PINF => {
            if ndigits != 0 || weight != 0 || dscale != 0 {
                return Err(PgCodecError::Data(
                    "NUMERIC +Infinity frame must have zero ndigits, weight, and dscale"
                        .to_string(),
                ));
            }
            Ok(PgNumeric::PosInf)
        }
        NUMERIC_NINF => {
            if ndigits != 0 || weight != 0 || dscale != 0 {
                return Err(PgCodecError::Data(
                    "NUMERIC -Infinity frame must have zero ndigits, weight, and dscale"
                        .to_string(),
                ));
            }
            Ok(PgNumeric::NegInf)
        }
        NUMERIC_POS | NUMERIC_NEG => {
            if dscale > MAX_DSCALE {
                return Err(PgCodecError::Data(format!(
                    "NUMERIC binary dscale {dscale} exceeds maximum {MAX_DSCALE}"
                )));
            }
            let mut digits = Vec::with_capacity(ndigits);
            for &chunk in raw[8..].as_chunks::<2>().0 {
                let d = i16::from_be_bytes(chunk);
                if !(0..=9999).contains(&d) {
                    return Err(PgCodecError::Data(format!(
                        "NUMERIC binary base-10000 digit {d} is outside 0..=9999"
                    )));
                }
                digits.push(d);
            }
            normalize_finite_parts(sign == NUMERIC_NEG, weight, dscale, &digits)
        }
        other => Err(PgCodecError::Data(format!(
            "unknown NUMERIC binary sign word 0x{other:04x}"
        ))),
    }
}

/// Encode a [`PgNumeric`] into PostgreSQL binary `numeric_recv` wire format.
pub fn encode_numeric_binary(num: &PgNumeric, out: &mut BytesMut) -> Result<(), PgCodecError> {
    match num {
        PgNumeric::NaN => {
            out.reserve(8);
            out.put_i16(0);
            out.put_i16(0);
            out.put_u16(NUMERIC_NAN);
            out.put_u16(0);
            Ok(())
        }
        PgNumeric::PosInf => {
            out.reserve(8);
            out.put_i16(0);
            out.put_i16(0);
            out.put_u16(NUMERIC_PINF);
            out.put_u16(0);
            Ok(())
        }
        PgNumeric::NegInf => {
            out.reserve(8);
            out.put_i16(0);
            out.put_i16(0);
            out.put_u16(NUMERIC_NINF);
            out.put_u16(0);
            Ok(())
        }
        PgNumeric::Finite {
            negative,
            weight,
            dscale,
            digits,
        } => {
            let normalized = normalize_finite_parts(*negative, *weight, *dscale, digits)?;
            if let PgNumeric::Finite {
                negative: norm_neg,
                weight: norm_weight,
                dscale: norm_dscale,
                digits: norm_digits,
            } = normalized
            {
                let ndigits = i16::try_from(norm_digits.len())
                    .map_err(|_| PgCodecError::Data("NUMERIC ndigits overflows i16".to_string()))?;
                let sign = if norm_neg && !norm_digits.is_empty() {
                    NUMERIC_NEG
                } else {
                    NUMERIC_POS
                };
                out.reserve(8 + norm_digits.len() * 2);
                out.put_i16(ndigits);
                out.put_i16(if norm_digits.is_empty() {
                    0
                } else {
                    norm_weight
                });
                out.put_u16(sign);
                out.put_u16(norm_dscale);
                for d in norm_digits {
                    out.put_i16(d);
                }
            }
            Ok(())
        }
    }
}

/// Decode a PostgreSQL text `NUMERIC` string without floating-point or fixed-width intermediaries.
pub fn decode_numeric_text(text: &str) -> Result<PgNumeric, PgCodecError> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(PgCodecError::Data(
            "empty string is not a valid PostgreSQL NUMERIC".to_string(),
        ));
    }

    if trimmed.eq_ignore_ascii_case("snan")
        || trimmed.eq_ignore_ascii_case("-snan")
        || trimmed.eq_ignore_ascii_case("+snan")
    {
        return Err(PgCodecError::Data(
            "PostgreSQL NUMERIC does not support signaling NaN (sNaN)".to_string(),
        ));
    }
    if trimmed.eq_ignore_ascii_case("nan") {
        return Ok(PgNumeric::NaN);
    }
    if trimmed.eq_ignore_ascii_case("infinity")
        || trimmed.eq_ignore_ascii_case("+infinity")
        || trimmed.eq_ignore_ascii_case("inf")
        || trimmed.eq_ignore_ascii_case("+inf")
    {
        return Ok(PgNumeric::PosInf);
    }
    if trimmed.eq_ignore_ascii_case("-infinity") || trimmed.eq_ignore_ascii_case("-inf") {
        return Ok(PgNumeric::NegInf);
    }

    let (negative, rest) = if let Some(after) = trimmed.strip_prefix('-') {
        (true, after)
    } else if let Some(after) = trimmed.strip_prefix('+') {
        (false, after)
    } else {
        (false, trimmed)
    };

    if rest.is_empty() {
        return Err(PgCodecError::Data(format!(
            "invalid PostgreSQL NUMERIC literal {text:?}"
        )));
    }

    let (mantissa, exp_val) = if let Some(exp_idx) = rest.find(['e', 'E']) {
        let m = &rest[..exp_idx];
        let e_str = &rest[exp_idx + 1..];
        if e_str.is_empty() {
            return Err(PgCodecError::Data(format!(
                "missing exponent in NUMERIC literal {text:?}"
            )));
        }
        let exp: i32 = e_str.parse().map_err(|_| {
            PgCodecError::Data(format!("invalid NUMERIC exponent in literal {text:?}"))
        })?;
        (m, exp)
    } else {
        (rest, 0i32)
    };

    let (int_part, frac_part) = if let Some(dot_idx) = mantissa.find('.') {
        let after_dot = &mantissa[dot_idx + 1..];
        if after_dot.contains('.') {
            return Err(PgCodecError::Data(format!(
                "multiple decimal points in NUMERIC literal {text:?}"
            )));
        }
        (&mantissa[..dot_idx], after_dot)
    } else {
        (mantissa, "")
    };

    if int_part.is_empty() && frac_part.is_empty() {
        return Err(PgCodecError::Data(format!(
            "NUMERIC literal {text:?} has no digits"
        )));
    }
    if !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(PgCodecError::Data(format!(
            "invalid non-digit character in NUMERIC literal {text:?}"
        )));
    }

    let frac_len = i32::try_from(frac_part.len())
        .map_err(|_| PgCodecError::Data("NUMERIC fractional length overflow".to_string()))?;
    let total_exponent = exp_val
        .checked_sub(frac_len)
        .ok_or_else(|| PgCodecError::Data("NUMERIC exponent underflow".to_string()))?;

    let mut base10_digits = Vec::with_capacity(int_part.len() + frac_part.len());
    for b in int_part.bytes().chain(frac_part.bytes()) {
        base10_digits.push(b - b'0');
    }

    numeric_from_decimal_parts(negative, &base10_digits, total_exponent, false)
}

#[inline]
fn write_4digits(d: i16, out: &mut BytesMut) {
    let v = d as u16;
    let bytes = [
        b'0' + (v / 1000) as u8,
        b'0' + ((v / 100) % 10) as u8,
        b'0' + ((v / 10) % 10) as u8,
        b'0' + (v % 10) as u8,
    ];
    out.put_slice(&bytes);
}

/// Write a [`PgNumeric`] into `out` in its exact canonical decimal text representation.
pub fn encode_numeric_text_into(num: &PgNumeric, out: &mut BytesMut) {
    match num {
        PgNumeric::NaN => out.put_slice(b"NaN"),
        PgNumeric::PosInf => out.put_slice(b"Infinity"),
        PgNumeric::NegInf => out.put_slice(b"-Infinity"),
        PgNumeric::Finite {
            negative,
            weight,
            dscale,
            digits,
        } => {
            let normalized = normalize_finite_parts(*negative, *weight, *dscale, digits).unwrap_or(
                PgNumeric::Finite {
                    negative: false,
                    weight: 0,
                    dscale: *dscale,
                    digits: Vec::new(),
                },
            );
            let PgNumeric::Finite {
                negative: norm_neg,
                weight: norm_weight,
                dscale: norm_dscale,
                digits: norm_digits,
            } = normalized
            else {
                out.put_slice(b"NaN");
                return;
            };

            if norm_digits.is_empty() {
                if norm_dscale == 0 {
                    out.put_u8(b'0');
                    return;
                }
                out.reserve(2 + usize::from(norm_dscale));
                out.put_slice(b"0.");
                for _ in 0..norm_dscale {
                    out.put_u8(b'0');
                }
                return;
            }

            if norm_neg {
                out.put_u8(b'-');
            }

            if norm_weight < 0 {
                out.put_u8(b'0');
            } else {
                let mut ibuf = itoa::Buffer::new();
                for g in (0..=norm_weight).rev() {
                    let idx = (norm_weight - g) as usize;
                    let d = norm_digits.get(idx).copied().unwrap_or(0);
                    if g == norm_weight {
                        out.put_slice(ibuf.format(d).as_bytes());
                    } else {
                        write_4digits(d, out);
                    }
                }
            }

            let min_digit_group = i32::from(norm_weight) - (norm_digits.len() as i32) + 1;
            let dscale_groups = -((i32::from(norm_dscale) + 3) / 4);
            let lowest_group = min_digit_group.min(dscale_groups);

            if lowest_group < 0 {
                let dot_pos = out.len();
                out.put_u8(b'.');
                let frac_start = out.len();
                out.reserve(((-lowest_group) as usize) * 4);
                for g in (lowest_group..=-1).rev() {
                    let idx = i32::from(norm_weight) - g;
                    let d = if idx >= 0 {
                        norm_digits.get(idx as usize).copied().unwrap_or(0)
                    } else {
                        0
                    };
                    write_4digits(d, out);
                }
                let min_frac_len = usize::from(norm_dscale);
                while out.len() - frac_start > min_frac_len && out.last() == Some(&b'0') {
                    out.truncate(out.len() - 1);
                }
                if out.len() == frac_start {
                    out.truncate(dot_pos);
                }
            }
        }
    }
}

/// Render a [`PgNumeric`] into its exact canonical decimal text representation.
pub fn encode_numeric_text(num: &PgNumeric) -> String {
    let mut out = BytesMut::new();
    encode_numeric_text_into(num, &mut out);
    String::from_utf8(out.to_vec()).expect("encode_numeric_text_into emits only ASCII bytes")
}
