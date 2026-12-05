---
type: Task
id: "ch04-sybase:t06"
chapter_id: ch04-sybase
title: "Implement ASE text, unicode, LOB, binary, and temporal codecs"
description: "Create codecs/text_and_temporal.rs handling char, unichar, text, unitext, image, binary, date, time, datetime, bigdatetime, bigtime, and Python value conversion."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t05"
read_set:
  - "src/rs/vertebra-sybase/src/codecs/mod.rs:1-100"
  - "src/rs/vertebra-mssql/src/codecs.rs:240-340"
files:
  - src/rs/vertebra-sybase/src/codecs/text_and_temporal.rs
tests:
  - src/rs/vertebra-sybase/src/codecs/text_and_temporal.rs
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
    title: "Reference cell_to_py conversion for Python DB-API values"
tags:
  - sybase
  - rust
  - codecs
  - temporal
---

# Implement ASE text, unicode, LOB, binary, and temporal codecs

## Objective & Scope Boundary

Implement `src/rs/vertebra-sybase/src/codecs/text_and_temporal.rs` decoding character, UTF-16LE unicode, LOB (`text`/`unitext`/`image`), binary, and all ASE temporal types, plus `cell_to_py`. Include inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-sybase/src/codecs/mod.rs:1-100`
- `src/rs/vertebra-mssql/src/codecs.rs:240-340`

## Contracts & Edge Cases

- Character and Unicode decoding:
  - `Char` (`0x2F`), `VarChar` (`0x27`): 1-byte length (`0` = NULL in TDS `5.0` variable fields; note single space for empty string in older ASE is preserved as `" "` without lossy stripping). Decode UTF-8 strictly with `std::str::from_utf8`, returning `SybaseError::data` on invalid byte sequences (default session charset is `utf8`).
  - `LongChar` (`0xAF`): 4-byte LE length (`0` = NULL).
  - `LongBinary` (`0xE1`): 4-byte LE length (`0` = NULL). When `col.is_unicode_binary()` (`usertype` `34` `unichar` or `35` `univarchar`), decode UTF-16LE pairs; reject odd byte counts or unpaired surrogates with `DataError`. Otherwise return `SybaseCellValue::Bytes`.
  - `Binary` (`0x2D`), `VarBinary` (`0x25`): 1-byte length (`0` = NULL).
- LOB wire layout (`Text` `0x23`, `UniText` `0xAE`, `Image` `0x22`):
  - Read 1-byte `textptr_len`. When `0`, return `SybaseCellValue::Null`.
  - Skip `textptr_len` bytes plus 8-byte timestamp.
  - Read 4-byte LE `data_len` and `data_len` payload bytes (`Text` -> UTF-8 `String`, `UniText` -> UTF-16LE `String`, `Image` -> `Bytes`).
- Temporal wire layout (epoch `1900-01-01` = CE day `693_595` after `0001-01-01`, `693_961` after `0000-01-01`; `0000-01-01` for `BIGDATETIME`):
  - `Date` (`0x31`) / `DateN` (`0x7B`): `i32` LE days offset from `1900-01-01` -> `NaiveDate`.
  - `Time` (`0x33`) / `TimeN` (`0x93`): `u32` LE ticks of `1/300` s (`0..25_920_000`) -> `NaiveTime` via integer rounding `(u64::from(ticks) * 1_000_000 + 150) / 300` microseconds.
  - `DateTime` (`0x3D`): `days: i32` LE + `ticks: u32` LE (`1/300` s) -> `NaiveDateTime`.
  - `DateTime4` (`0x3A`, smalldatetime): `days: u16` LE since `1900-01-01` + `minutes: u16` LE (`0..1440`) -> `NaiveDateTime`.
  - `DateTimeN` (`0x6F`): 1-byte length (`0`=Null, `4`=`DateTime4`, `8`=`DateTime`).
  - `BigDateTime` (`0xBB`): 1-byte length (`0`=Null, `8`=`u64` LE microseconds since **`0000-01-01T00:00:00`**, where Unix `1970-01-01T00:00:00` equals `62_167_219_200_000_000` µs and `1900-01-01` equals day `693_961`; year `0000` is a 366-day leap year). Reject values `< 31_622_400_000_000` (before `0001-01-01`) or after `9999-12-31T23:59:59.999999` with `SybaseError::data`.
  - `BigTime` (`0xBC`): 1-byte length (`0`=Null, `8`=`u64` LE microseconds since midnight, `< 86_400_000_000`) -> `NaiveTime`.
- Reject out-of-range tick/minute/microsecond values with `SybaseError::data`.
- `pub fn decode_column_value(col: &SybaseColumnMeta, raw: &[u8]) -> Result<SybaseCellValue, SybaseError>` dispatches across `numeric` and `text_and_temporal` helpers.
- `pub fn cell_to_py(py: Python<'_>, val: &SybaseCellValue) -> PyResult<Py<PyAny>>`: maps `Decimal` to cached `decimal.Decimal(format_decimal())`, `Date`/`Time`/`DateTime` to `datetime.{date,time,datetime}`, `Bytes` to `bytes`, `String` to `str`, `Null` to `None`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| `unichar` UTF-16LE | `LongBinary`, `usertype=34`, `"hé"` in UTF-16LE | `String("hé")` |
| Odd `unichar` length | `LongBinary`, `usertype=35`, 3 bytes | `Err(DataError)` |
| `TEXT` NULL | `textptr_len = 0` | `SybaseCellValue::Null` |
| `UNITEXT` value | `textptr_len = 16`, 8-byte ts, UTF-16LE `"ok"` | `String("ok")` |
| `DATETIME` epoch | `days = 0, ticks = 300` | `1900-01-01 00:00:01` |
| `DATETIME4` | `days = 36524, minutes = 90` | `2000-01-01 01:30:00` |
| `BIGDATETIME` | `62_167_219_200_000_000` (`1970-01-01`) and `2026-12-05T12:34:56.789012` from `0000-01-01` | Exact `NaiveDateTime` (values `< 31_622_400_000_000` return `Err(DataError)`) |
| Out-of-range `BIGTIME` | `86_400_000_000` | `Err(DataError)` |

## Verification

Check Rust 2024 formatting. Compiled tests run in `t15`.

```bash
rustfmt --edition 2024 --check src/rs/vertebra-sybase/src/codecs/text_and_temporal.rs
```

## Acceptance Criteria

- [ ] `unichar`, `univarchar`, `text`, `unitext`, and `image` decode cleanly with NULL handling.
- [ ] All six ASE temporal types decode accurately to `chrono` types and reject invalid ranges.
- [ ] `cell_to_py` caches `decimal.Decimal` lookup safely for free-threaded Python.
- [ ] Inline `#[cfg(test)] mod tests` covers all eight matrix rows.
