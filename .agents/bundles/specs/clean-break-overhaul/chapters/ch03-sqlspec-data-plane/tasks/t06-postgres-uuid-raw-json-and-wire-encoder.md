---
type: Task
id: "ch03:t06"
chapter_id: ch03-sqlspec-data-plane
title: "Fix Postgres UUID projection, add JsonDecodeMode::Raw, and implement Postgres RowWireEncoder and cursor helpers"
description: "Eliminate the per-UUID PyDict allocation in vertebra-postgres/src/python_values.rs, add JsonDecodeMode::Raw returning msgspec.Raw verbatim for PgValue::Json, declare pub(crate) mod wire_encode directly in lib.rs, implement RowWireEncoder for QueryResult, and delegate rows_to_python_structs to vertebra_db::py_cursor::rows_to_structs."
worksheet_format: full
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t05"
read_set:
  - "src/rs/vertebra-postgres/src/lib.rs:1-80"
  - "src/rs/vertebra-postgres/src/python_values.rs:1245-1435"
  - "src/rs/vertebra-postgres/src/cursor.rs:1-190"
  - "src/rs/vertebra-postgres/src/result.rs:45-110"
  - "src/rs/vertebra-postgres/src/result.rs:195-263"
files:
  - src/rs/vertebra-db/src/wire_encode.rs
  - src/rs/vertebra-postgres/src/lib.rs
  - src/rs/vertebra-postgres/src/python_values.rs
  - src/rs/vertebra-postgres/src/wire_encode.rs
  - src/rs/vertebra-postgres/src/cursor.rs
tests:
  - src/rs/vertebra-postgres/src/wire_encode.rs
estimated_loc: 235
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: 47be52fc
sources:
  - id: pg-values
    resource: "repo:src/rs/vertebra-postgres/src/python_values.rs::pg_value_to_python"
    title: "PostgreSQL value-to-Python projection and UUID construction"
  - id: pg-cursor
    resource: "repo:src/rs/vertebra-postgres/src/cursor.rs::SyncPostgresCursor"
    title: "PostgreSQL cursor row materialization"
  - id: pg-result
    resource: "repo:src/rs/vertebra-postgres/src/result.rs::QueryResult"
    title: "PostgreSQL wire query result rows and columns"
  - id: pg-lib
    resource: "repo:src/rs/vertebra-postgres/src/lib.rs::_postgres"
    title: "PostgreSQL PyO3 module root"
tags:
  - rust
  - postgres
  - uuid
  - raw-json
  - wire-encode
---

# Task ch03:t06: Fix Postgres UUID projection, add `JsonDecodeMode::Raw`, and implement Postgres `RowWireEncoder` and cursor helpers

## Objective & Scope Boundary

Fix PostgreSQL's hot-path UUID projection (`PyDict` allocated per UUID cell) and add `JsonDecodeMode::Raw` returning `msgspec.Raw` verbatim for `PgValue::Json` columns[^pg-values][^pg-result]. Declare `pub(crate) mod wire_encode;` directly in `lib.rs`, implement `RowWireEncoder` for `QueryResult`, and add mode-aware tuple and struct hydration helpers in `cursor.rs` delegating to `vertebra_db::py_cursor::rows_to_structs`[^pg-cursor][^pg-lib].

In scope:
- Declaring `pub(crate) mod wire_encode;` directly in `src/rs/vertebra-postgres/src/lib.rs` (no `#[path]` shim inside `cursor.rs`).
- Positional `uuid.UUID(None, None, None, None, int_val)` construction in `src/rs/vertebra-postgres/src/python_values.rs`.
- `JsonDecodeMode` enum (`Decode`, `Raw`), cached `msgspec_raw: Py<PyAny>` constructor on `CachedPythonTypes`, and `pg_value_to_python_with_mode` in `python_values.rs`.
- New `src/rs/vertebra-postgres/src/wire_encode.rs` implementing `RowWireEncoder` for `QueryResult`, `extract_raw_json_value(result: QueryResult) -> Result<Option<Vec<u8>>, String>`, and Rust unit tests.
- Mode-aware tuple projection and `rows_to_python_structs` in `src/rs/vertebra-postgres/src/cursor.rs` delegating to `vertebra_db::py_cursor::rows_to_structs` from `ch03:t05`.

Out of scope:
- Exposing client and pool PyO3 methods (owned by `ch03:t07` and `ch03:t08`).
- Python Postgres driver wrappers (owned by `ch03:t09`).

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/lib.rs:1-80`: crate module declarations.
- `src/rs/vertebra-postgres/src/python_values.rs:1245-1435`: `CachedPythonTypes`, `PgValue::Uuid`, `PgValue::Json`, and `pg_value_to_python`.
- `src/rs/vertebra-postgres/src/cursor.rs:1-190`: `rows_to_python_tuples`, `rows_to_python_dicts`, and cursor materialization.
- `src/rs/vertebra-postgres/src/result.rs:45-110`: `Column` and `QueryResult`.
- `src/rs/vertebra-postgres/src/result.rs:195-263`: exact `PgValue` variants (`Null`, `Bool`, `Int2`, `Int4`, `Int8`, `Float4`, `Float8`, `Text`, `Bytes`, `Uuid`, `Numeric`, `Date`, `Time`, `Timestamp`, `TimestampTz`, `TemporalText`, `Interval`, `Json`, `Array`, `Composite`, `BitString`, `Vector`).

## Symbol & Signature Contracts

### `src/rs/vertebra-postgres/src/lib.rs`

Declare `pub(crate) mod wire_encode;` directly alongside existing module declarations.

### `src/rs/vertebra-postgres/src/python_values.rs`

1. Add `JsonDecodeMode`:
   ```rust
   #[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
   pub enum JsonDecodeMode {
       #[default]
       Decode,
       Raw,
   }

   impl JsonDecodeMode {
       pub fn parse(mode: Option<&str>) -> PyResult<Self> { ... }
   }
   ```
   Accept `None | Some("decode")` -> `Decode`, `Some("raw")` -> `Raw`, and reject any other string with `PyValueError`.
2. Add `msgspec_raw: Py<PyAny>` (imported from `msgspec.Raw`) to `CachedPythonTypes` once on initialization.
3. Fix `PgValue::Uuid(bytes)` projection (replacing `PyDict::new(py)` plus `kwargs.set_item("int", int_val)`):
   ```rust
   let int_val = u128::from_be_bytes(*bytes);
   let none = py.None();
   types.uuid.bind(py).call1((&none, &none, &none, &none, int_val))
   ```
   `uuid.UUID.__init__(self, hex=None, bytes=None, bytes_le=None, fields=None, int=None, ...)` accepts this 5-tuple with zero `PyDict` allocation and zero `PyBytes` allocation.
4. Add `pub fn pg_value_to_python_with_mode<'py>(py: Python<'py>, value: &PgValue, mode: JsonDecodeMode) -> PyResult<Py<PyAny>>` (and internal `pg_value_to_python_with_types_and_mode` so row loops resolve `CachedPythonTypes` once per result set):
   - For `PgValue::Json(raw_bytes)` when `mode == JsonDecodeMode::Raw`: return `types.msgspec_raw.bind(py).call1((PyBytes::new(py, raw_bytes),))?.unbind()`.
   - Keep `pg_value_to_python(py, value)` delegating to `pg_value_to_python_with_mode(py, value, JsonDecodeMode::Decode)`.

### `src/rs/vertebra-postgres/src/wire_encode.rs`

1. Implement `pub struct PgResultWireEncoder<'a> { result: &'a QueryResult, column_names: Vec<String> }` (reading `Column.name` from `result.columns`) implementing `vertebra_db::wire_encode::RowWireEncoder`:
   - Map every `PgValue` variant from `src/rs/vertebra-postgres/src/result.rs:199-263` into `WireCell`:
     - `PgValue::Null` -> `WireCell::Null`
     - `PgValue::Bool(b)` -> `WireCell::Bool(*b)`
     - `PgValue::Int2(v)` / `PgValue::Int4(v)` / `PgValue::Int8(v)` -> `WireCell::I64(...)`
     - `PgValue::Float4(v)` / `PgValue::Float8(v)` -> `WireCell::F64(...)`
     - `PgValue::Text(s)` (covers `TEXT`, `VARCHAR`, `BPCHAR`, `NAME`, and unknown-OID text) -> `WireCell::Str(s)`
     - `PgValue::Bytes(b)` (`BYTEA`) -> `WireCell::Bytes(b)`
     - `PgValue::Json(raw)` (already validated UTF-8 RFC 8259 with PostgreSQL JSONB `0x01` wire prefix stripped per `src/rs/vertebra-postgres/src/result.rs:243`) -> `WireCell::RawJson(raw)`
     - `PgValue::Uuid(bytes)` -> `WireCell::Uuid(*bytes)`
     - `PgValue::Numeric` / `PgValue::Date` / `PgValue::Time` / `PgValue::Timestamp` / `PgValue::TimestampTz` / `PgValue::TemporalText` / `PgValue::Interval` / `PgValue::Array` / `PgValue::Composite` / `PgValue::BitString` / `PgValue::Vector` -> canonical ISO/decimal string or JSON representation via `WireCell::Str` / `WireCell::DecimalStr` / `WireCell::RawJson` matching existing Python serialization semantics.
2. Add helpers:
   - `pub fn encode_pg_result(result: &QueryResult, format: WireOutputFormat) -> Result<Vec<u8>, String>` (GIL-free, callable inside `py.detach` or Tokio task).
   - `pub fn extract_raw_json_value(result: QueryResult) -> Result<Option<Vec<u8>>, String>`: returns `Ok(None)` when `result.rows.is_empty()`, returns `Err` when `result.rows.len() > 1` or `result.columns.len() != 1`, returns `Ok(Some(b"null".to_vec()))` when the single cell is `PgValue::Null`, returns `Ok(Some(raw.clone()))` when `PgValue::Json(raw)` or `PgValue::Text(s)` (`s.as_bytes().to_vec()`), or encodes a single scalar cell as JSON bytes.

### `src/rs/vertebra-postgres/src/cursor.rs`

1. Add `pub fn rows_to_python_tuples_with_mode<'py>(py: Python<'py>, result: &QueryResult, mode: JsonDecodeMode) -> PyResult<Bound<'py, PyList>>`.
2. Add `pub fn rows_to_python_structs<'py>(py: Python<'py>, result: &QueryResult, schema_type: &Bound<'py, PyAny>, mode: JsonDecodeMode) -> PyResult<Bound<'py, PyList>>`:
   - Resolve `CachedPythonTypes` once and extract column names `let col_names: Vec<String> = result.columns.iter().map(|c| c.name.clone()).collect();`.
   - Delegate directly to `vertebra_db::py_cursor::rows_to_structs(py, &col_names, &result.rows, schema_type, |py, _col_idx, cell| pg_value_to_python_with_types_and_mode(py, cell, types, mode))` so `kw_only=True`, contiguous prefix `0..n`, duplicate/unknown columns, and `PyObject_Vectorcall` are handled by the single shared implementation in `vertebra-db`.

## Edge Cases & Error Semantics

- **JSONB binary version prefix (`0x01`)**: `PgValue::Json(Vec<u8>)` in `src/rs/vertebra-postgres/src/result.rs:243` already strips the `0x01` JSONB wire header during protocol decoding, so `WireCell::RawJson(raw)` splices clean RFC 8259 UTF-8 JSON bytes.
- **`extract_raw_json_value` on empty result vs. SQL NULL vs. multi-row**: `Ok(None)` on 0 rows (allowing Python `select_raw_json_value` to raise `NotFoundError`), `Ok(Some(b"null".to_vec()))` on 1 row containing `PgValue::Null`, `Ok(Some(raw))` on 1 row containing `PgValue::Json`/`PgValue::Text`, and `Err` when `rows.len() > 1` or `columns.len() != 1`.
- **Reordered columns, middle-omitted defaults, `kw_only=True`, and unknown columns in `rows_to_python_structs`**: Enforced automatically via `vertebra_db::py_cursor::rows_to_structs`.

## Public-Seam Test Blueprint

- Rust unit tests in `src/rs/vertebra-postgres/src/wire_encode.rs`:
  - `test_encode_pg_result_json_and_msgpack_splices_json_and_uuids`: construct `QueryResult` with `Column` entries and `PgValue::{Int8, Text, Uuid, Json, Bytes, Null}`, verify verbatim JSON splicing, lowercase hyphenated UUID, base64 `Bytes`, and MessagePack decoding.
  - `test_extract_raw_json_value_null_empty_multi_row`: verify `Ok(None)` on 0 rows, `Ok(Some(b"null"))` on SQL NULL, `Ok(Some(raw))` on `PgValue::Json`, and `Err` on 2 rows or 2 columns.

The shared row and capsule APIs come from `ch03:t05`. Native code can compile independently of ArrowCursor. Serialize extension installs with the core rebuild.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres wire_encode -q
```

## Acceptance Criteria

- [ ] `pub(crate) mod wire_encode;` is declared directly in `src/rs/vertebra-postgres/src/lib.rs` with zero `#[path]` shims in `cursor.rs`.
- [ ] `PgValue::Uuid` projection constructs `uuid.UUID` via positional arguments with zero `PyDict` allocation.
- [ ] `JsonDecodeMode::Raw` returns `msgspec.Raw` verbatim for `PgValue::Json` cells using `CachedPythonTypes`.
- [ ] `PgResultWireEncoder`, `encode_pg_result`, `extract_raw_json_value` (`Result<Option<Vec<u8>>, String>`), and `rows_to_python_structs` (delegating to `vertebra_db::py_cursor::rows_to_structs`) compile and pass Rust unit tests.
- [ ] `cargo fmt --check`, `cargo clippy -D warnings`, and `cargo test -p vertebra-postgres` pass.

## Notes & Discoveries

- Verified against `src/rs/vertebra-postgres/src/result.rs:51-263` and `src/rs/vertebra-postgres/src/python_values.rs:1279`: exact live symbols are `Column`, `CachedPythonTypes`, `PgValue::Bytes`, `PgValue::Text`, and `PgValue::Json(Vec<u8>)`.
