---
type: Task
id: "ch04-sybase:t05"
chapter_id: ch04-sybase
title: "Implement ASE numeric, integer, bit, float, decimal, and money codecs"
description: "Create codecs/mod.rs and codecs/numeric.rs defining SybaseTypeId, SybaseColumnMeta, SybaseDecimal, SybaseCellValue, and exact ASE numeric wire codecs."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t02"
read_set:
  - "src/rs/vertebra-mssql/src/codecs.rs:1-100"
  - "src/rs/vertebra-sybase/src/errors.rs:1-80"
files:
  - src/rs/vertebra-sybase/src/codecs/mod.rs
  - src/rs/vertebra-sybase/src/codecs/numeric.rs
tests:
  - src/rs/vertebra-sybase/src/codecs/numeric.rs
estimated_loc: 230
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: mssql-codecs
    resource: src/rs/vertebra-mssql/src/codecs.rs
    title: "Reference column metadata and cell value enum shape"
tags:
  - sybase
  - rust
  - codecs
  - decimal
---

# Implement ASE numeric, integer, bit, float, decimal, and money codecs

## Objective & Scope Boundary

Define core ASE type identifiers, column metadata, `SybaseDecimal`, `SybaseCellValue`, and binary decoders/encoders for signed/unsigned integers, `bit`, floats, exact `numeric`/`decimal`, and `money`/`smallmoney`. Include inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/codecs.rs:1-100`
- `src/rs/vertebra-sybase/src/errors.rs:1-80`

## Contracts & Edge Cases

- `codecs/mod.rs`:
  - `pub enum SybaseTypeId` covers integer, float, bit, numeric, and money wire bytes (`Int1=0x30`, `SInt1=0xB0`, `Int2=0x34`, `Int4=0x38`, `Int8=0xBF`, `IntN=0x26`, `UInt2=0x41`, `UInt4=0x42`, `UInt8=0x43`, `UIntN=0x44`, `Bit=0x32`, `Flt4=0x3B`, `Flt8=0x3E`, `FltN=0x6D`, `DecimalN=0x6A`, `NumericN=0x6C`, `Money=0x3C`, `Money4=0x7A`, `MoneyN=0x6E`).
  - `SybaseTypeId` also covers character, binary, LOB, temporal, and null bytes (`Null=0x1F`, `Image=0x22`, `Text=0x23`, `VarBinary=0x25`, `VarChar=0x27`, `Binary=0x2D`, `Char=0x2F`, `Date=0x31`, `Time=0x33`, `DateTime4=0x3A`, `DateTime=0x3D`, `DateTimeN=0x6F`, `DateN=0x7B`, `TimeN=0x93`, `UniText=0xAE`, `LongChar=0xAF`, `BigDateTime=0xBB`, `BigTime=0xBC`, `LongBinary=0xE1`).
  - `pub struct SybaseColumnMeta`: `name: String`, `label: String`, `catalog: String`, `schema: String`, `table: String`, `status: u32`, `usertype: u32`, `data_type: SybaseTypeId`, `max_len: u32`, `precision: u8`, `scale: u8`, `nullable: bool`. Helper `is_unicode_binary(&self) -> bool` returns `true` when `data_type == LongBinary && matches!(usertype, 34 | 35)` (`unichar` / `univarchar`).
  - `pub struct SybaseDecimal { pub mantissa: i128, pub precision: u8, pub scale: u8 }` with `format_decimal(&self) -> String` (exact base-10 formatting with leading zeros when `|mantissa| < 10^scale` and `-` prefix when negative).
  - `pub enum SybaseCellValue`: `Null`, `Bool(bool)`, `Int64(i64)`, `UInt64(u64)`, `Float32(f32)`, `Float64(f64)`, `Decimal(SybaseDecimal)`, `String(String)`, `Bytes(Vec<u8>)`, `Date(NaiveDate)`, `Time(NaiveTime)`, `DateTime(NaiveDateTime)`.
  - `pub struct SybaseQueryResult`: `columns: Vec<SybaseColumnMeta>`, `rows: Vec<Vec<SybaseCellValue>>`, `rows_affected: i64`, `return_status: Option<i32>`, `warnings: Vec<String>`.
- `codecs/numeric.rs`:
  - Decode `Int1` (`u8` -> `Int64`), `SInt1` (`i8` -> `Int64`), `Int2` (`i16` LE), `Int4` (`i32` LE), `Int8` (`i64` LE), `IntN` (len `0`=Null, `1`=`u8`, `2`=`i16`, `4`=`i32`, `8`=`i64`).
  - Decode `UInt2` (`u16` LE), `UInt4` (`u32` LE), `UInt8` (`u64` LE), `UIntN` (len `0`=Null, `1`/`2`/`4`/`8`).
  - Decode `Bit` (`byte != 0`).
  - Decode `Flt4` (`f32` LE), `Flt8` (`f64` LE), `FltN` (len `0`=Null, `4`/`8`).
  - **ASE exact `NumericN` / `DecimalN`**: validate `1 <= precision <= 38` and `scale <= precision`. Length `0` is `Null`. Byte `0` is sign (`0` = positive, `1` = negative; reject other bytes with `DataError`). Remaining `1..=16` bytes are **big-endian** unsigned magnitude `u128`. Reject magnitude overflow above `i128::MAX` with `DataError`.
  - Encode `encode_ase_numeric(dec: &SybaseDecimal) -> Result<Vec<u8>, SybaseError>` emitting exact byte length for `precision` (`sign` byte + big-endian magnitude).
  - Decode `Money` (`hi: i32` LE, `lo: u32` LE combined as `((i64::from(hi)) << 32) | i64::from(lo)`, `precision = 19`, `scale = 4`), `Money4` (`i32` LE, `precision = 10`, `scale = 4`), `MoneyN` (len `0`/`4`/`8`).

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Positive ASE numeric | `precision=10, scale=2`, `[0x00, 0x04, 0xD2]` | `Decimal(+1234, 10, 2)` -> `"12.34"` |
| Negative ASE numeric | `precision=10, scale=2`, `[0x01, 0x04, 0xD2]` | `Decimal(-1234, 10, 2)` -> `"-12.34"` |
| Small fractional numeric | `mantissa=-5, scale=3` | `"-0.005"` |
| Invalid sign byte | `[0x02, 0x01]` | `Err(DataError)` |
| Precision out of range | `precision=39, scale=0` | `Err(DataError)` |
| ASE `MONEY` negative | `hi=-1, lo=0xFFFFD8F0` (`-10000`) | `Decimal(-10000, 19, 4)` -> `"-1.0000"` |
| Nullable `INTN` / `UINTN` | len `0`, `1`, `2`, `4`, `8` | `Null` and exact integer values |
| Numeric round-trip | `encode_ase_numeric` -> `decode_ase_numeric` | Identical `SybaseDecimal` including `38`-digit values |

## Verification

Check Rust 2024 formatting on both files. Compiled codec tests run in `t15`.

```bash
rustfmt --edition 2024 --check src/rs/vertebra-sybase/src/codecs/mod.rs src/rs/vertebra-sybase/src/codecs/numeric.rs
```

## Acceptance Criteria

- [ ] ASE numeric sign convention (`0` positive, `1` negative) and big-endian magnitude match TDS `5.0`.
- [ ] `Money` and `Money4` decode into exact `SybaseDecimal` with scale `4`.
- [ ] All signed, unsigned, bit, and float wire types decode with strict length validation.
- [ ] Inline `#[cfg(test)] mod tests` covers all eight matrix rows.
