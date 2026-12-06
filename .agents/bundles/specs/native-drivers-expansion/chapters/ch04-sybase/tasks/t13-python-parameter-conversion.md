---
type: Task
id: "ch04-sybase:t13"
chapter_id: ch04-sybase
title: "Convert Python parameters into SybaseParam values"
description: "Create py_params.rs converting Python scalars, sequences, and mappings into SybaseParam lists for execute and executemany."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t09"
  - "ch04-sybase:t12"
read_set:
  - "src/rs/vertebra-mssql/src/params.rs:100-300"
  - "src/rs/vertebra-sybase/src/params.rs::SybaseParam"
  - "src/rs/vertebra-db/src/py_bytes.rs::copy_bytes_like"
files:
  - src/rs/vertebra-sybase/src/py_params.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/py_params.rs
estimated_loc: 280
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
  - id: mssql-params
    resource: src/rs/vertebra-mssql/src/params.rs
    title: "Reference Python parameter conversion"
  - id: db-py-bytes
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/tasks/t10-db-python-bytes-helpers.md
    title: "Hoisted vertebra_db::py_bytes copy_bytes_like and copy_contiguous_buffer contract"
tags:
  - sybase
  - rust
  - params
  - pyo3
---

# Convert Python parameters into SybaseParam values

## Objective & Scope Boundary

Convert Python values and parameter containers into `SybaseParam`, with inline tests run through the `auto-initialize` interpreter. Add `mod py_params;` to `lib.rs`. [^mssql-params] [^db-py-bytes]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/params.rs:100-300`
- `src/rs/vertebra-sybase/src/params.rs::SybaseParam`
- `src/rs/vertebra-db/src/py_bytes.rs::copy_bytes_like`

## Contracts & Edge Cases

- `pub fn py_any_to_sybase_param(obj: &Bound<'_, PyAny>) -> Result<SybaseParam, SybaseError>`: `None`; `bool` before `int`; `int` (`i64` overflow `DataError`); `float` (`NaN` and infinities `DataError`); `decimal.Decimal` (non-finite, precision above `38`, or scale above precision `DataError`); `str`; `bytes`/`bytearray` via `vertebra_db::py_bytes::copy_bytes_like` (with optional buffer fallback via `vertebra_db::py_bytes::copy_contiguous_buffer` without duplicating critical-section byte extraction); `datetime.datetime` before `datetime.date`; `datetime.time`.
- `pub fn prepare_sql_and_params(sql: &str, params: &Bound<'_, PyAny>) -> Result<(String, Vec<SybaseParam>), SybaseError>`: uses `rewrite_sybase_sql` and `ensure_single_style`; rejects `str` or `bytes` containers; requires exact sequence length; maps named markers through `dict` or `Mapping` and reports missing keys with `SybaseError::programming`.
- `pub fn prepare_many_sql_and_params(sql, seq_of_params) -> Result<(String, Vec<Vec<SybaseParam>>), SybaseError>` rewrites once and converts each set.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Missing key | `"SELECT :id"`, `{}` | `Err(Programming)` |
| `str` container | `params = "abc"` | `Err(Programming)` |
| Length mismatch | `"SELECT ?, ?"`, `(1,)` | `Err(Programming)` |
| `NaN` | `float("nan")` | `Err(Data)` |
| `bool` before `int` | `True` | `SybaseParam::Bool(true)` |
| `bytearray` | `bytearray(b"ab")` | `Bytes(vec![0x61, 0x62])` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib py_params:: --quiet
```

## Acceptance Criteria

- [ ] `bytes` and `bytearray` extraction reuses `vertebra_db::py_bytes::copy_bytes_like`.
- [ ] Count mismatches, missing keys, and non-finite floats raise canonical errors.
- [ ] `cargo test --lib py_params::` passes with all six matrix rows.

[^mssql-params]: `src/rs/vertebra-mssql/src/params.rs` — Reference Python parameter conversion.
[^db-py-bytes]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/tasks/t10-db-python-bytes-helpers.md` — Hoisted `vertebra_db::py_bytes` `copy_bytes_like` and `copy_contiguous_buffer` contract.
