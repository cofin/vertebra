---
type: Task
id: "ch04-sybase:t09"
chapter_id: ch04-sybase
title: "Implement Sybase numeric, integer, bit, float, decimal, and money codecs"
description: "Create codecs/mod.rs and codecs/numeric.rs defining SybaseTypeId, SybaseColumnMeta, SybaseDecimal, SybaseCellValue, and exact numeric wire codecs."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t05"
  - "ch04-sybase:t08"
read_set:
  - "src/rs/vertebra-mssql/src/codecs.rs:1-100"
  - "src/rs/vertebra-sybase/src/errors.rs::SybaseError"
files:
  - src/rs/vertebra-sybase/src/codecs/mod.rs
  - src/rs/vertebra-sybase/src/codecs/numeric.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/codecs/numeric.rs
estimated_loc: 300
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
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
updated_at: "2026-12-05T22:30:00Z"
commit: null
sources:
  - id: mssql-codecs
    resource: src/rs/vertebra-mssql/src/codecs.rs
    title: "Reference column metadata, cell value enum, and cell_to_py"
  - id: research-dossier
    resource: .agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md
    title: "Feasibility dossier for pure-Rust companion driver wheels"
tags:
  - sybase
  - rust
  - codecs
  - decimal
---

# Implement Sybase numeric, integer, bit, float, decimal, and money codecs

## Objective & Scope Boundary

Define the shared Sybase type model and the numeric decoders and encoders, with inline tests. Add `mod codecs;` to `lib.rs`; `codecs/mod.rs` declares `pub mod numeric;`. [^mssql-codecs] [^research-dossier]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/codecs.rs:1-100`
- `src/rs/vertebra-sybase/src/errors.rs::SybaseError`

## Contracts & Edge Cases

- `codecs/mod.rs`:
  - `pub enum SybaseTypeId` with numeric bytes `Int1=0x30`, `SInt1=0xB0`, `Int2=0x34`, `Int4=0x38`, `Int8=0xBF`, `IntN=0x26`, `UInt2=0x41`, `UInt4=0x42`, `UInt8=0x43`, `UIntN=0x44`, `Bit=0x32`, `Flt4=0x3B`, `Flt8=0x3E`, `FltN=0x6D`, `DecimalN=0x6A`, `NumericN=0x6C`, `Money=0x3C`, `Money4=0x7A`, `MoneyN=0x6E`, and other bytes `Null=0x1F`, `Image=0x22`, `Text=0x23`, `VarBinary=0x25`, `VarChar=0x27`, `Binary=0x2D`, `Char=0x2F`, `Date=0x31`, `Time=0x33`, `DateTime4=0x3A`, `DateTime=0x3D`, `DateTimeN=0x6F`, `DateN=0x7B`, `TimeN=0x93`, `UniText=0xAE`, `LongChar=0xAF`, `BigDateTimeN=0xBB`, `BigTimeN=0xBC`, `LongBinary=0xE1`; `TryFrom<u8>` rejects unknown bytes with `SybaseError::protocol`.
  - `pub struct SybaseColumnMeta { name, label, catalog, schema, table: String, status: u32, usertype: u32, data_type: SybaseTypeId, max_len: u32, precision: u8, scale: u8, nullable: bool }` with `is_unicode_binary()` (`LongBinary` with usertype `34` or `35`) and `is_unitext_image()` (`Image` with usertype `36`).
  - `pub struct SybaseDecimal { mantissa: i128, precision: u8, scale: u8 }` with exact `format_decimal()`.
  - `pub enum SybaseCellValue`: `Null`, `Bool`, `Int64`, `UInt64`, `Float32`, `Float64`, `Decimal`, `String`, `Bytes`, `Date`, `Time`, `DateTime`.
  - `pub struct SybaseQueryResult { columns, rows, rows_affected: i64, return_status: Option<i32>, warnings: Vec<String> }`.
- `codecs/numeric.rs`:
  - Little-endian integers: `Int1` (`u8`), `SInt1` (`i8`), `Int2`, `Int4`, `Int8`, `IntN` (length `0` null, `1`/`2`/`4`/`8`), `UInt2`, `UInt4`, `UInt8`, `UIntN`.
  - `Bit` (`byte != 0`), `Flt4`, `Flt8`, `FltN` (length `0`/`4`/`8`).
  - `NumericN`/`DecimalN`: precision `1..=38`, scale `<= precision`; length `0` is null; byte `0` is the sign (`0` positive, `1` negative, other values `DataError`); the remaining `1..=16` bytes are a big-endian magnitude; overflow above `i128::MAX` is `DataError`.
  - `encode_numeric(&SybaseDecimal) -> Result<Vec<u8>, SybaseError>` emits the sign byte plus the byte length the precision requires.
  - `Money` is `hi: i32` LE then `lo: u32` LE as `(i64::from(hi) << 32) | i64::from(lo)` with scale `4`; `Money4` is `i32` LE with scale `4`; `MoneyN` length `0`/`4`/`8`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Positive numeric | `p=10, s=2`, `[0x00, 0x04, 0xD2]` | `"12.34"` |
| Negative numeric | `p=10, s=2`, `[0x01, 0x04, 0xD2]` | `"-12.34"` |
| Small fraction | `mantissa=-5, s=3` | `"-0.005"` |
| Bad sign byte | `[0x02, 0x01]` | `Err(Data)` |
| Precision out of range | `p=39` | `Err(Data)` |
| Negative money | `hi=-1, lo=0xFFFFD8F0` | `"-1.0000"` |
| Nullable `INTN`/`UINTN` | Lengths `0`, `1`, `2`, `4`, `8` | `Null` and exact values |
| Numeric round-trip | `encode_numeric` then decode | Identical 38-digit values |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib codecs::numeric:: --quiet
```

## Acceptance Criteria

- [ ] Numeric sign (`0` positive, `1` negative) and big-endian magnitude match TDS 5.0.
- [ ] `Money` and `Money4` decode exactly with scale `4`.
- [ ] `cargo test --lib codecs::numeric::` passes with all eight matrix rows.

[^mssql-codecs]: `src/rs/vertebra-mssql/src/codecs.rs` — Reference column metadata, cell value enum, and cell_to_py.
[^research-dossier]: `.agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility dossier for pure-Rust companion driver wheels.
