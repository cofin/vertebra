---
type: Task
id: "ch03-db2:t05"
chapter_id: ch03-db2
title: "Implement Python parameter extraction and row conversion"
description: "Add extract_py_params, extract_py_param_sets, cell_to_py, row_to_py_tuple, and row_to_py_dict with free-threaded safe bytearray reads."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t04"
read_set:
  - "src/rs/vertebra-mssql/src/params.rs:1-80"
  - "src/rs/vertebra-mssql/src/codecs.rs:100-180"
files:
  - src/rs/vertebra-db2/src/py_codecs.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 220
plan_revision: 3
plan_commit: ca4b96e4
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T23:30:00Z"
commit: null
sources:
  - id: mssql-params
    resource: src/rs/vertebra-mssql/src/params.rs
    title: "Reference Python parameter extraction"
  - id: mssql-codecs
    resource: src/rs/vertebra-mssql/src/codecs.rs
    title: "Reference cell to Python conversion"
tags:
  - db2
  - rust
  - pyo3
  - codecs
---

# Implement Python parameter extraction and row conversion

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/py_codecs.rs` and add `pub mod py_codecs;` to `src/lib.rs`. Convert Python parameters into `Db2Param` and `Db2CellValue` rows into Python objects [^mssql-params] [^mssql-codecs]. Types come from `codecs.rs` (`t04`).

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/params.rs:1-80`
- `src/rs/vertebra-mssql/src/codecs.rs:100-180`

## Contracts & Edge Cases

- `extract_py_params(py, raw: Option<&Bound<'_, PyAny>>) -> Result<Vec<Db2Param>, Db2Error>` accepts `None`, `tuple`, `list`, or any sequence; it rejects bare `str`, `bytes`, and mappings with `Db2Error::programming`.
- `extract_py_param_sets(py, raw: &Bound<'_, PyAny>) -> Result<Vec<Vec<Db2Param>>, Db2Error>` for `executemany`.
- Check `bool` before `int`. Integers outside `i64` become `Db2Param::Decimal(str)` up to 31 digits, else `Db2Error::data`.
- `decimal.Decimal` values become `Db2Param::Decimal`; `NaN` and `Infinity` fail with `Db2Error::data`. Cache the `Decimal` type in a `PyOnceLock<Py<PyType>>`.
- `datetime.date`, `datetime.time`, and naive `datetime.datetime` map to the temporal params; aware datetimes fail with `Db2Error::data`.
- Read `bytearray` under `pyo3::sync::critical_section::with_critical_section`.
- `cell_to_py(py, value: &Db2CellValue) -> PyResult<Py<PyAny>>`: `Decimal` to `decimal.Decimal`, temporals to `datetime` types, `Bytes` to `bytes`, `Null` to `None`; `Lob` raises `InterfaceError` telling callers to use `stream_lob`.
- `row_to_py_tuple(py, row) -> PyResult<Py<PyTuple>>` and `row_to_py_dict(py, cols, row) -> PyResult<Py<PyDict>>`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Bool before int | `(True, 1)` | `[Bool(true), Int64(1)]`. |
| Bare string | `"abc"` | `Db2Error::programming`. |
| Big int | `10**20` | `Decimal("100000000000000000000")`. |
| Decimal NaN | `Decimal("NaN")` | `Db2Error::data`. |
| Temporals and bytes | `date`, `time`, `datetime`, `bytearray` | Matching `Db2Param` variants. |
| Round trip | Each `Db2CellValue` kind | Python object of the expected type and value. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib py_codecs:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- Parameter extraction is safe under free-threaded Python and rejects ambiguous inputs.
- Row conversion builds tuples and dicts directly without intermediate Python objects.

[^mssql-params]: `src/rs/vertebra-mssql/src/params.rs` — Reference Python parameter extraction.
[^mssql-codecs]: `src/rs/vertebra-mssql/src/codecs.rs` — Reference cell to Python conversion.
