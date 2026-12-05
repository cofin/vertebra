---
type: Task
id: "ch01-databricks:t11"
chapter_id: ch01-databricks
title: "Implement native PEP 249 sync and async cursors"
description: "Add SyncDatabricksCursor and AsyncDatabricksCursor backed by BufferedCursorState and DatabricksClient's single statement runner."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t10"
read_set:
  - "src/rs/vertebra-bigquery/src/cursor.rs:54-160"
  - "src/rs/vertebra-db/src/py_cursor.rs:77-150"
  - "src/rs/vertebra-db/src/py_async.rs:15-24"
  - "src/rs/vertebra-databricks/src/client.rs:40-120"
files:
  - src/rs/vertebra-databricks/src/cursor.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/cursor.rs
estimated_loc: 235
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bigquery-cursor
    resource: src/rs/vertebra-bigquery/src/cursor.rs
    title: "Reference PEP 249 sync and async native cursors"
  - id: db-py-cursor
    resource: src/rs/vertebra-db/src/py_cursor.rs
    title: "Shared BufferedCursorState and build_description_7tuple"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "PEP 249 native cursor specification"
tags:
  - databricks
  - cursor
  - pyo3
  - rust
---

# Implement native PEP 249 sync and async cursors

## Objective & Scope Boundary

Create `src/rs/vertebra-databricks/src/cursor.rs` defining `PySyncDatabricksCursor` (`#[pyclass(name = "SyncDatabricksCursor")]`) and `PyAsyncDatabricksCursor` (`#[pyclass(name = "AsyncDatabricksCursor")]`) sharing `DatabricksClient::execute_statement` and `BufferedCursorState` (`REQ-02`, `REQ-14`).

Add `pub mod cursor;` to `src/rs/vertebra-databricks/src/lib.rs`. Register both classes inside `pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()>`.

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/src/cursor.rs:54-160` — `CursorState` wrapping `BufferedCursorState`, description builder, and `store_query_result`.
- `src/rs/vertebra-db/src/py_cursor.rs:77-150` — `BufferedCursorState` methods (`store`, `fetchone`, `fetchmany`, `fetchall`, `clear_result`).
- `src/rs/vertebra-db/src/py_async.rs:15-24` — `block_on_db`, `spawn_rust_db_task_with_attr_and_cancel`, `ReadyAwaitable`, `TaskAwaitable`.
- `src/rs/vertebra-databricks/src/client.rs:40-120` — `DatabricksClient::execute_statement` and `cancel_active`.

## Symbol & Signature Contracts

- Helper conversions (`pub(crate)` so `lib.rs` single-call methods reuse them directly):
  - `pub(crate) fn cell_to_py(py: Python<'_>, cell: &DatabricksCellValue) -> PyResult<Py<PyAny>>`
  - `pub(crate) fn rows_to_tuples(py: Python<'_>, result: &DatabricksQueryResult) -> PyResult<Vec<Py<PyTuple>>>`
  - `pub(crate) fn rows_to_dicts(py: Python<'_>, result: &DatabricksQueryResult) -> PyResult<Vec<Py<PyDict>>>`
  - `pub(crate) fn describe_columns(py: Python<'_>, schema: &[DatabricksColumnSchema]) -> PyResult<Py<PyTuple>>` (uses `build_description_7tuple(py, &col.name, &col.type_name, None, None, col.type_precision, col.type_scale, Some(col.nullable))`).
  - `pub(crate) fn query_metadata_to_py(py: Python<'_>, result: &DatabricksQueryResult) -> PyResult<Py<PyDict>>` (`statement_id`, `total_rows`, `total_byte_count`, `truncated`, `disposition`, `format`, `compression`, `num_dml_affected_rows`).
  - `pub(crate) fn resolve_params_json(py: Python<'_>, sql: &str, params: Option<&Bound<'_, PyAny>>, param_encoder: Option<&Py<PyAny>>) -> PyResult<Vec<DatabricksParameter>>`
- `#[pyclass(name = "SyncDatabricksCursor", frozen)] pub struct PySyncDatabricksCursor`:
  - Properties: `description`, `rowcount` (`i64`, `-1` before execute), `lastrowid` (`None`), `arraysize` (`getter`/`setter`, rejects `<= 0`), `query_metadata` (`dict[str, Any] | None`), `statement_id` (`str | None`), `closed` (`bool`).
  - Query methods: `execute(sql, params=None) -> Self`, `executemany(sql, seq_of_params) -> Self`, `fetchone()`, `fetchmany(size=None)`, `fetchall()`.
  - Lifecycle methods: `cancel()`, `close()`, `setinputsizes(sizes)`, `setoutputsize(size, column=None)`, `__enter__`, `__exit__`, `__iter__`, `__next__`.
- `#[pyclass(name = "AsyncDatabricksCursor", frozen)] pub struct PyAsyncDatabricksCursor`:
  - Same properties (`description`, `rowcount`, `lastrowid`, `arraysize`, `query_metadata`, `statement_id`, `closed`).
  - Async methods returning `TaskAwaitable` or `ReadyAwaitable`: `execute`, `executemany`, `fetchone`, `fetchmany`, `fetchall`, `cancel`, `close`, `__aenter__`, `__aexit__`, `__aiter__`, `__anext__`.
  - `execute` uses `spawn_rust_db_task_with_attr_and_cancel` with `DATABRICKS_COMPLETION_DRAINER_ATTR` so Python task cancellation triggers server-side `cancel_active(None)`.
- `pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()>`

## Edge Cases & Error Semantics

- Both cursor structs are `frozen` PyO3 classes with interior `Mutex<CursorState>` for free-threaded Python `3.14t` and `3.15t` safety. Never hold `MutexGuard` across `block_on_db` or Python callbacks.
- Calling `execute`, `executemany`, `fetchone`, `fetchmany`, or `fetchall` on a closed cursor raises `InterfaceError` via `cursor_interface_err`.
- Calling `fetchone`/`fetchmany`/`fetchall` before `execute` or after a non-row-returning statement raises `InterfaceError` or `ProgrammingError` matching `BufferedCursorState` rules in `vertebra-db`.
- `executemany` with an empty sequence resets result state cleanly with `rowcount = 0` without sending an RPC.
- Failed `execute` clears prior buffered rows, sets `description = None`, `rowcount = -1`, and clears `query_metadata`.
- `close()` is idempotent.

## Public-Seam Test Blueprint

- Unit tests in `src/cursor.rs`:
  - `CursorState::store_query_result` builds 7-tuples with `precision`/`scale`/`nullable`, computes `rowcount` from `num_dml_affected_rows` or `rows.len()`, and populates `query_metadata` and `statement_id`.
  - `CursorState::store_query_result` on empty schema sets `description = None` and `rowcount = num_dml_affected_rows.unwrap_or(-1)`.
  - `CursorState::clear_result` drops buffered rows and resets `rowcount = -1` and `query_metadata = None`.
  - `cell_to_py` converts `Null`, `Bool`, `Int64`, `Float64`, `String`, `Json`, and `Bytes` accurately under `Python::attach`.
  - `rows_to_dicts` zips column names and cells into Python dicts matching row order.

## Verification

Run the cursor library unit tests.

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib cursor --quiet
```

## Acceptance Criteria

- Both `SyncDatabricksCursor` and `AsyncDatabricksCursor` are `frozen` thread-safe PyO3 classes with full PEP 249 surface.
- Both share `DatabricksClient::execute_statement` and release the GIL around execution.
- All cursor unit tests pass.

## Notes & Discoveries

- Keeping `cell_to_py`, `rows_to_tuples`, and `rows_to_dicts` `pub(crate)` ensures single-call client methods in `lib.rs` reuse identical tuple/dict conversion code.

[^bigquery-cursor]: `src/rs/vertebra-bigquery/src/cursor.rs` — Reference cursor implementation.
[^db-py-cursor]: `src/rs/vertebra-db/src/py_cursor.rs` — Shared `BufferedCursorState`.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor rules.
