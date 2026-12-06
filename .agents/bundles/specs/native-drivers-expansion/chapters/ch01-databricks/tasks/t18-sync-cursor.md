---
type: Task
id: "ch01-databricks:t18"
chapter_id: ch01-databricks
title: "Implement cursor helpers and SyncDatabricksCursor"
description: "Add Python conversion helpers, CursorState over BufferedCursorState, and the frozen SyncDatabricksCursor sharing DatabricksClient::execute_statement."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t17"
read_set:
  - "src/rs/vertebra-db/src/py_cursor.rs:78-241"
  - "src/rs/vertebra-bigquery/src/cursor.rs:54-175"
  - "src/rs/vertebra-db/src/py_async.rs:15-22"
  - "src/rs/vertebra-db/src/py_errors.rs:282-300"
  - "src/rs/vertebra-databricks/src/client.rs:1-120"
files:
  - src/rs/vertebra-databricks/src/cursor.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/cursor.rs
estimated_loc: 300
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: db-py-cursor
    resource: src/rs/vertebra-db/src/py_cursor.rs
    title: "BufferedCursorState and build_description_7tuple"
  - id: bigquery-cursor
    resource: src/rs/vertebra-bigquery/src/cursor.rs
    title: "Reference CursorState wrapper"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "PEP 249 native cursor rules"
tags:
  - databricks
  - cursor
  - pyo3
  - rust
---

# Implement cursor helpers and SyncDatabricksCursor

## Objective & Scope Boundary

Add `src/cursor.rs` with conversion helpers, `CursorState`, and `PySyncDatabricksCursor` (`#[pyclass(name = "SyncDatabricksCursor", frozen)]`) (`REQ-02`, `REQ-14`).

Add `pub mod cursor;` to `src/lib.rs` and `pub(crate) fn register(m)` adding the class. Module registration in `#[pymodule]` happens in `t20`.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_cursor.rs:78-241` — `BufferedCursorState` (`store`, `clear_result`, `fetch*`, `set_arraysize`, `close`) and `build_description_7tuple` (line 213).
- `src/rs/vertebra-bigquery/src/cursor.rs:54-175` — `CursorState` with `Deref`/`DerefMut` and `store_query_result`.
- `src/rs/vertebra-db/src/py_async.rs:15-22` — `block_on_db`.
- `src/rs/vertebra-db/src/py_errors.rs:282-300` — `cursor_interface_err`, `cursor_programming_err`.
- `src/rs/vertebra-databricks/src/client.rs:1-120` — `execute_statement`, `cancel_active`.

## Symbol & Signature Contracts

- Helpers, all `pub(crate)` for reuse by `t19`..`t21`:
  - `cell_to_py(py, &DatabricksCellValue) -> PyResult<Py<PyAny>>`
  - `rows_to_tuples(py, &DatabricksQueryResult) -> PyResult<Vec<Py<PyTuple>>>`
  - `rows_to_dicts(py, &DatabricksQueryResult) -> PyResult<Vec<Py<PyDict>>>`
  - `describe_columns(py, &[DatabricksColumnSchema]) -> PyResult<Py<PyTuple>>` calls `build_description_7tuple(py, schema.iter().map(|c| (c.name.as_str(), Some(PyString::new(py, &c.type_name).into_any().unbind()), Some(c.nullable))))`. The 7-tuple is `(name, type_name, None, None, None, None, nullable)`; precision and scale stay `None`.
  - `query_metadata_to_py(py, &DatabricksQueryResult) -> PyResult<Py<PyDict>>` with keys `statement_id`, `total_rows`, `total_byte_count`, `truncated`, `disposition`, `format`, `compression`, `num_dml_affected_rows`.
  - `resolve_params_json(py, sql, params: Option<&Bound<PyAny>>, param_encoder: Option<&Py<PyAny>>) -> PyResult<(String, Vec<DatabricksParameter>)>`; `param_encoder(sql, params)` returns `(sql, json | None)`.
- `pub(crate) struct CursorState { buf: BufferedCursorState, statement_id: Option<String>, query_metadata: Option<Py<PyDict>> }` with `Deref`/`DerefMut` to `buf`:
  - `new() -> Self`.
  - `store_query_result(&mut self, py, result: &DatabricksQueryResult) -> PyResult<()>`:
    - Empty `result.schema`: `self.store(None, Vec::new(), result.num_dml_affected_rows.unwrap_or(-1), None)`.
    - Otherwise: `self.store(Some(describe_columns(..)?), rows_to_tuples(..)?, result.num_dml_affected_rows.unwrap_or(rows.len() as i64), None)`.
    - Then `query_metadata = Some(query_metadata_to_py(..)?)` and `statement_id = result.statement_id.clone()`.
  - `clear_result(&mut self)`: `buf.clear_result()`, `query_metadata = None`, `statement_id = None`.
  - `close(&mut self)`: `buf.close()`, `query_metadata = None`.
- `PySyncDatabricksCursor { client: Arc<DatabricksClient>, opts: DatabricksQueryOptions, param_encoder: Option<Py<PyAny>>, state: Mutex<CursorState> }`:
  - Properties: `description`, `rowcount`, `lastrowid` (`None`), `arraysize` (get/set via `set_arraysize`), `query_metadata`, `statement_id`, `closed`.
  - Methods: `execute(sql, params=None) -> Self`, `executemany(sql, seq_of_params) -> Self`, `fetchone`, `fetchmany(size=None)`, `fetchall`, `cancel`, `close`, `setinputsizes`, `setoutputsize`, `__enter__`, `__exit__`, `__iter__`, `__next__`.

## Edge Cases & Error Semantics

- `execute` releases the GIL (`py.detach`) around `block_on_db(client.execute_statement(..))` and never holds the state `Mutex` across it.
- Operations on a closed cursor raise `InterfaceError` through `BufferedCursorState::ensure_open`.
- A failed `execute` calls `clear_result()` before raising.
- `executemany` with an empty sequence stores `rowcount = 0` and sends nothing; otherwise `rowcount` is the sum of per-call counts.
- `close()` is idempotent.

## Public-Seam Test Blueprint

Unit tests in `src/cursor.rs` under `Python::attach`:

- `store_query_result` with 2 columns: each description entry is `(name, type_name, None, None, None, None, nullable)`; `rowcount == rows.len()`; `statement_id` and `query_metadata` set.
- `store_query_result` with empty schema and `num_dml_affected_rows = Some(3)`: `description is None`, `rowcount == 3`.
- `clear_result` resets `rowcount = -1`, `query_metadata = None`, `statement_id = None`.
- `cell_to_py` converts every `DatabricksCellValue` variant.
- `rows_to_dicts` preserves column order.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib cursor:: --quiet
```

## Acceptance Criteria

- `describe_columns` uses `build_description_7tuple` unchanged.
- `SyncDatabricksCursor` is a `frozen` class that calls `DatabricksClient::execute_statement` with the GIL released.
- `cursor::` tests pass.

## Notes & Discoveries

None yet.

[^db-py-cursor]: `src/rs/vertebra-db/src/py_cursor.rs` — Shared `BufferedCursorState`.
[^bigquery-cursor]: `src/rs/vertebra-bigquery/src/cursor.rs` — Reference cursor wrapper.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor rules.
