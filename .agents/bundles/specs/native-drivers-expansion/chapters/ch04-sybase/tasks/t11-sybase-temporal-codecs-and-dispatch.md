---
type: Task
id: "ch04-sybase:t11"
chapter_id: ch04-sybase
title: "Implement temporal codecs, value dispatch, and cell_to_py"
description: "Create codecs/temporal.rs for date, time, datetime, smalldatetime, bigdatetime, and bigtime, plus decode_column_value and cell_to_py."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t10"
read_set:
  - "src/rs/vertebra-sybase/src/codecs/mod.rs::SybaseCellValue"
  - "src/rs/vertebra-mssql/src/codecs.rs:240-340"
files:
  - src/rs/vertebra-sybase/src/codecs/temporal.rs
  - src/rs/vertebra-sybase/src/codecs/mod.rs
tests:
  - src/rs/vertebra-sybase/src/codecs/temporal.rs
estimated_loc: 300
plan_revision: 4
plan_commit: a75234db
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
updated_at: "2026-12-06T03:45:00Z"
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
  - temporal
---

# Implement temporal codecs, value dispatch, and cell_to_py

## Objective & Scope Boundary

Decode all Sybase temporal types, add the per-column dispatcher, and convert cells to Python values, with inline tests. Add `pub mod temporal;` to `codecs/mod.rs`. [^mssql-codecs] [^research-dossier]

## Bounded Read Manifest

- `src/rs/vertebra-sybase/src/codecs/mod.rs::SybaseCellValue`
- `src/rs/vertebra-mssql/src/codecs.rs:240-340`

## Contracts & Edge Cases

- Epoch `1900-01-01` for `date`, `datetime`, and `smalldatetime`; `0000-01-01T00:00:00` for `bigdatetime` (Unix epoch is `62_167_219_200_000_000` µs; year `0000` has 366 days).
- `Date`/`DateN`: `i32` LE days since `1900-01-01`.
- `Time`/`TimeN`: `u32` LE ticks of 1/300 s below `25_920_000`; microseconds are `(u64::from(ticks) * 1_000_000 + 150) / 300`.
- `DateTime`: `i32` LE days plus `u32` LE ticks. `DateTime4`: `u16` LE days plus `u16` LE minutes below `1440`. `DateTimeN`: length `0`/`4`/`8`.
- `BigDateTimeN`: length `0` or `8` (`u64` LE microseconds since `0000-01-01`); values below `31_622_400_000_000` or after `9999-12-31T23:59:59.999999` return `DataError`.
- `BigTimeN`: length `0` or `8` (`u64` LE microseconds below `86_400_000_000`).
- The `BIGDATETIMEN`/`BIGTIMEN` column format carries a precision byte after the length byte; `t04` confirms it from the fixture and `t15` reads it.
- Out-of-range ticks, minutes, or microseconds return `SybaseError::data`.
- `pub fn decode_column_value(col: &SybaseColumnMeta, raw: &[u8]) -> Result<SybaseCellValue, SybaseError>` dispatches to `numeric`, `text`, and `temporal`.
- `pub fn cell_to_py(py: Python<'_>, val: &SybaseCellValue) -> PyResult<Py<PyAny>>` maps `Decimal` to `decimal.Decimal` (class cached in a `PyOnceLock`), temporal values to `datetime` types, `Bytes` to `bytes`, `String` to `str`, and `Null` to `None`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| `DATETIME` epoch | `days=0, ticks=300` | `1900-01-01 00:00:01` |
| `DATETIME4` | `days=36524, minutes=90` | `2000-01-01 01:30:00` |
| `BIGDATETIME` | `62_167_219_200_000_000` | `1970-01-01 00:00:00` |
| `BIGDATETIME` floor | `31_622_399_999_999` | `Err(Data)` |
| `BIGTIME` overflow | `86_400_000_000` | `Err(Data)` |
| `TIME` ticks | `ticks=1` | `00:00:00.003333` |
| `cell_to_py` decimal | `Decimal(-1234, 10, 2)` | `decimal.Decimal("-12.34")` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib codecs::temporal:: --quiet
```

## Acceptance Criteria

- [ ] All six temporal types decode to `chrono` values and reject invalid ranges.
- [ ] `decode_column_value` covers every `SybaseTypeId`.
- [ ] `cargo test --lib codecs::temporal::` passes with all seven matrix rows.

[^mssql-codecs]: `src/rs/vertebra-mssql/src/codecs.rs` — Reference column metadata, cell value enum, and cell_to_py.
[^research-dossier]: `.agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility dossier for pure-Rust companion driver wheels.
