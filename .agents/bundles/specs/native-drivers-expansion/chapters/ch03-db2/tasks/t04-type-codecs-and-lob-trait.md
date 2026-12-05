---
type: Task
id: "ch03-db2:t04"
chapter_id: ch03-db2
title: "Implement Db2 type codecs, binds, and LOB reader trait"
description: "Add Db2ColumnMeta, Db2CellValue, Db2Param extraction, Python conversion, and progressive LOB chunk reader abstraction."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t02"
read_set:
  - "src/rs/vertebra-mssql/src/codecs.rs:1-100"
  - "src/rs/vertebra-mssql/src/params.rs:1-80"
files:
  - src/rs/vertebra-db2/src/codecs.rs
tests: []
estimated_loc: 240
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
    title: "Reference cell value enum and PyO3 conversion"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Parent spec REQ-32 and REQ-33 contracts"
tags:
  - db2
  - rust
  - codecs
  - lob
---

# Implement Db2 type codecs, binds, and LOB reader trait

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/codecs.rs` defining column metadata, typed Db2 cell values, positional parameter extraction from Python (`?` qmark style), and a progressive LOB chunk reader trait (`Db2LobChunkSource`) [^mssql-codecs] [^root-spec]. Include inline `#[cfg(test)] mod tests`. Arrow `RecordBatch` building belongs in `t05`, not here.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/codecs.rs:1-100`
- `src/rs/vertebra-mssql/src/params.rs:1-80`

## Symbol & Signature Contracts

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Db2SqlType {
    Boolean,
    SmallInt,
    Integer,
    BigInt,
    Real,
    Double,
    Decimal { precision: u8, scale: i8 },
    DecFloat,
    Char,
    VarChar,
    Graphic,
    VarGraphic,
    Clob,
    DbClob,
    Binary,
    VarBinary,
    Blob,
    Date,
    Time,
    Timestamp { scale: u8 },
    Xml,
    Unknown(u16),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Db2ColumnMeta {
    pub name: String,
    pub sql_type: Db2SqlType,
    pub nullable: bool,
    pub display_size: Option<usize>,
    pub precision: Option<u8>,
    pub scale: Option<i8>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Db2CellValue {
    Null,
    Bool(bool),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    Decimal(String),
    String(String),
    Bytes(Vec<u8>),
    Date(chrono::NaiveDate),
    Time(chrono::NaiveTime),
    Timestamp(chrono::NaiveDateTime),
    LobRef(Db2LobDescriptor),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Db2LobDescriptor {
    pub locator_id: u64,
    pub is_binary: bool,
    pub total_length: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Db2Param {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    Decimal(String),
    String(String),
    Bytes(Vec<u8>),
    Date(chrono::NaiveDate),
    Time(chrono::NaiveTime),
    Timestamp(chrono::NaiveDateTime),
}

pub trait Db2LobChunkSource: Send {
    fn is_binary(&self) -> bool;
    fn total_length(&self) -> Option<u64>;
    fn next_chunk(&mut self, max_bytes: usize) -> Result<Option<Vec<u8>>, Db2Error>;
    fn close(&mut self) -> Result<(), Db2Error>;
}
```

- `pub fn extract_py_params(py: Python<'_>, raw: Option<&Bound<'_, PyAny>>) -> Result<Vec<Db2Param>, Db2Error>`: accepts `None`, `tuple`, `list`, or any Python sequence (rejecting bare `str`/`bytes` and unsupported mappings with a clear `ProgrammingError`).
- `pub fn extract_py_param_sets(py: Python<'_>, raw: &Bound<'_, PyAny>) -> Result<Vec<Vec<Db2Param>>, Db2Error>` for `executemany`.
- `pub fn cell_to_py(py: Python<'_>, value: &Db2CellValue) -> PyResult<Py<PyAny>>`: converts `Decimal` string to `decimal.Decimal`, `Date`/`Time`/`Timestamp` to Python `datetime` types, `Bytes` to `bytes`, `Null` to `None`.
- `pub fn row_to_py_tuple(py: Python<'_>, row: &[Db2CellValue]) -> PyResult<Py<PyTuple>>` and `pub fn row_to_py_dict(py: Python<'_>, cols: &[Db2ColumnMeta], row: &[Db2CellValue]) -> PyResult<Py<PyDict>>`.
- `pub fn count_qmark_placeholders(sql: &str) -> usize`: skips single-quoted string literals (`''` escapes), double-quoted identifiers, `--` line comments, and `/* */` block comments.
- Free-threaded safety: use `pyo3::sync::critical_section::with_critical_section` when reading `PyByteArray` into `Db2Param::Bytes`.

## Edge Cases & Error Semantics

- Check `bool` before `int` during Python parameter extraction because Python `bool` subclasses `int`.
- Reject integer overflow outside `i64` range by converting to `Db2Param::Decimal(str)` or returning `Db2Error::data` when out of Db2 `DECIMAL(31, 0)` bounds.
- Reject non-finite `Decimal` (`NaN`, `Infinity`) with `Db2Error::data`.
- Validate `max_bytes > 0` inside progressive LOB helpers; return `Ok(None)` consistently after EOF without panicking on repeat reads.
- `count_qmark_placeholders` ignores `?` inside `'what?'`, `"col?"`, `-- ?`, and `/* ? */`.

## Public-Seam Test Blueprint

Add inline `#[cfg(test)] mod tests`:
- `test_count_qmark_skips_literals_identifiers_and_comments`.
- `test_extract_py_params_bool_before_int_and_rejects_bare_str`.
- `test_extract_py_params_decimal_date_time_timestamp_and_bytes`.
- `test_cell_to_py_round_trip_preserves_types`.
- `test_in_memory_lob_chunk_source_eof_and_repeat_read`.
- `test_decimal_nan_rejected_with_data_error`.

## Verification

Run targeted Rust unit tests once `t13` wires `src/lib.rs`:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 codecs::tests --quiet
```

## Acceptance Criteria

- Every Db2 LUW scalar, temporal, binary, character, decimal, and LOB descriptor type is represented without lossy fallback.
- `extract_py_params` handles `bool` before `int` and safely reads `PyByteArray` under free-threaded Python.
- `Db2LobChunkSource` provides a clean progressive streaming interface decoupled from network I/O.

## Notes & Discoveries

- Cache `decimal.Decimal` type via `PyOnceLock<Py<PyType>>` to avoid repeated module imports on hot row-conversion loops.

[^mssql-codecs]: `src/rs/vertebra-mssql/src/codecs.rs` — Reference cell value enum and Python conversion helpers.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-32 and REQ-33 requirements.
