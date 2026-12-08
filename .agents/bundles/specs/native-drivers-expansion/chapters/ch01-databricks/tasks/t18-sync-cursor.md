---
type: Task
id: "ch01-databricks:t18"
chapter_id: ch01-databricks
title: "Implement SyncDatabricksCursor and hoist sync queue helper"
description: "Hoist run_sync_with_completion_queue into vertebra-db py_async, add CursorState over BufferedCursorState, and implement the frozen immutable_type SyncDatabricksCursor."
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
  - "src/rs/vertebra-db/src/py_async.rs:15-50"
  - "src/rs/vertebra-mssql/src/lib.rs:51-67"
  - "src/rs/vertebra-db/src/py_errors.rs:282-300"
  - "src/rs/vertebra-databricks/src/client.rs:1-120"
files:
  - src/rs/vertebra-db/src/py_async.rs
  - src/rs/vertebra-databricks/src/cursor.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-db/src/py_async.rs
  - src/rs/vertebra-databricks/src/cursor.rs
estimated_loc: 300
plan_revision: 4
plan_commit: a75234db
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
  - id: mssql-sync-queue
    resource: src/rs/vertebra-mssql/src/lib.rs
    title: "Reference run_sync_with_completion_queue implementation"
  - id: cleanup-cursor-guard
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/tasks/t12-db-cursor-executing-guard.md
    title: "Shared lock_state, BufferedExecutingGuard, CursorResultState, and AttachingExecutingGuard in vertebra-db"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "PEP 249 native cursor rules"
tags:
  - databricks
  - cursor
  - pyo3
  - rust
---

# Implement SyncDatabricksCursor and hoist sync queue helper

## Objective & Scope Boundary

Hoist `run_sync_with_completion_queue` into `src/rs/vertebra-db/src/py_async.rs` (under `#[cfg(feature = "pyo3")]`) so `ch01`, `ch03`, and `ch04` share one GIL-detached Tokio completion bridge [^mssql-sync-queue]. Add `src/rs/vertebra-databricks/src/cursor.rs` with conversion helpers, `CursorState`, and `SyncDatabricksCursor` (`#[pyclass(name = "SyncDatabricksCursor", frozen, immutable_type, module = "vertebra._databricks")]`) (`REQ-02`, `REQ-14`) [^adr-006].

Add `pub mod cursor;` to `src/rs/vertebra-databricks/src/lib.rs` and `pub(crate) fn register(m)` adding the class. Module registration in `#[pymodule]` happens in `t20`.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_cursor.rs:78-241` — `BufferedCursorState`, `build_description_7tuple`, `lock_state`, `CursorResultState`, `AttachingExecutingGuard`, `BufferedExecutingGuard` [^db-py-cursor] [^cleanup-cursor-guard].
- `src/rs/vertebra-bigquery/src/cursor.rs:54-175` — `CursorState` with `Deref`/`DerefMut` and `store_query_result` [^bigquery-cursor].
- `src/rs/vertebra-db/src/py_async.rs:15-50` — `db_runtime_handle`, `ReadyAwaitable`, `TaskAwaitable`.
- `src/rs/vertebra-mssql/src/lib.rs:51-67` — Reference `run_sync_with_completion_queue` body [^mssql-sync-queue].
- `src/rs/vertebra-db/src/py_errors.rs:282-300` — `cursor_interface_err`, `cursor_programming_err`.
- `src/rs/vertebra-databricks/src/client.rs:1-120` — `execute_statement`, `cancel_active`.

## Symbol & Signature Contracts

- In `src/rs/vertebra-db/src/py_async.rs` (under `#[cfg(feature = "pyo3")]`, importing no Arrow types):
  - `pub fn run_sync_with_completion_queue<F, T>(py: Python<'_>, fut: F) -> T where F: std::future::Future<Output = T> + Send + 'static, T: Send + 'static`: detaches the GIL via `py.detach`, spawns `fut` on `db_runtime_handle()`, pushes the result to `vertebra_core::notify::SyncCompletionQueue<T>`, and returns `queue.pop_blocking()` [^mssql-sync-queue].
- Helpers in `src/rs/vertebra-databricks/src/cursor.rs`, all `pub(crate)` for reuse by `t19`..`t21`:
  - `cell_to_py(py, &DatabricksCellValue) -> PyResult<Py<PyAny>>`
  - `rows_to_tuples(py, &DatabricksQueryResult) -> PyResult<Vec<Py<PyTuple>>>`
  - `rows_to_dicts(py, &DatabricksQueryResult) -> PyResult<Vec<Py<PyDict>>>`
  - `describe_columns(py, &[DatabricksColumnSchema]) -> PyResult<Py<PyTuple>>` calls `build_description_7tuple(py, schema.iter().map(|c| (c.name.as_str(), Some(PyString::new(py, &c.type_name).into_any().unbind()), Some(c.nullable))))`. The 7-tuple is `(name, type_name, None, None, None, None, nullable)`; precision and scale stay `None` [^db-py-cursor].
  - `query_metadata_to_py(py, &DatabricksQueryResult) -> PyResult<Py<PyDict>>` with keys `statement_id`, `total_rows`, `total_byte_count`, `truncated`, `disposition`, `format`, `compression`, `num_dml_affected_rows`.
  - `resolve_params_json(py, sql, params: Option<&Bound<PyAny>>, param_encoder: Option<&Py<PyAny>>) -> PyResult<(String, Vec<DatabricksParameter>)>`; `param_encoder(sql, params)` returns `(sql, json | None)`.
- `pub(crate) struct CursorState { buf: BufferedCursorState, statement_id: Option<String>, query_metadata: Option<Py<PyDict>> }` with `Deref`/`DerefMut` to `buf` and `impl vertebra_db::py_cursor::CursorResultState for CursorState`:
  - `new() -> Self`.
  - `store_query_result(&mut self, py, result: &DatabricksQueryResult) -> PyResult<()>`:
    - Empty `result.schema`: `self.store(None, Vec::new(), result.num_dml_affected_rows.unwrap_or(-1), None)`.
    - Otherwise: `self.store(Some(describe_columns(..)?), rows_to_tuples(..)?, result.num_dml_affected_rows.unwrap_or(rows.len() as i64), None)`.
    - Then `query_metadata = Some(query_metadata_to_py(..)?)` and `statement_id = result.statement_id.clone()`.
  - `clear_result(&mut self)`: `buf.clear_result()`, `query_metadata = None`, `statement_id = None`.
  - `close(&mut self)`: `buf.close()`, `query_metadata = None`.
- `#[pyclass(name = "SyncDatabricksCursor", frozen, immutable_type, module = "vertebra._databricks")] pub struct SyncDatabricksCursor` (no `Py` struct prefix):
  - Fields: `client: Arc<DatabricksClient>`, `opts: DatabricksQueryOptions`, `param_encoder: Option<Py<PyAny>>`, `state: Arc<Mutex<CursorState>>`, `executing: Arc<AtomicBool>`.
  - Properties: `description`, `rowcount`, `lastrowid` (`None`), `arraysize` (get/set via `set_arraysize`), `query_metadata`, `statement_id`, `closed`.
  - Methods: `execute(sql, params=None) -> Self`, `executemany(sql, seq_of_params) -> Self`, `fetchone`, `fetchmany(size=None)`, `fetchall`, `cancel`, `close`, `setinputsizes`, `setoutputsize`, `__enter__`, `__exit__`, `__iter__`, `__next__`.

## Edge Cases & Error Semantics

- `execute`, `executemany`, and `cancel` run through `vertebra_db::py_async::run_sync_with_completion_queue` (GIL detached) and guard concurrent execution on the same cursor using `vertebra_db::py_cursor::AttachingExecutingGuard<CursorState>` (sync thread only; never sent onto a Tokio worker thread) [^cleanup-cursor-guard].
- Every `std::sync::Mutex` lock goes through `vertebra_db::py_cursor::lock_state` (recovering poison with `PoisonError::into_inner`) and is never held across network I/O or Python callbacks.
- Operations on a closed cursor raise `InterfaceError` through `BufferedCursorState::ensure_open`.
- A failed `execute` clears prior results through the guard's `settle_with` before raising.
- `executemany` with an empty sequence stores `rowcount = 0` and sends nothing; otherwise `rowcount` is the sum of per-call counts.
- `close()` is idempotent.

## Public-Seam Test Blueprint

Unit tests in `src/rs/vertebra-db/src/py_async.rs` and `src/rs/vertebra-databricks/src/cursor.rs` under `Python::attach`:

- `run_sync_with_completion_queue` resolves an async Tokio future and returns its value while detaching the GIL.
- `store_query_result` with 2 columns: each description entry is `(name, type_name, None, None, None, None, nullable)`; `rowcount == rows.len()`; `statement_id` and `query_metadata` set.
- `store_query_result` with empty schema and `num_dml_affected_rows = Some(3)`: `description is None`, `rowcount == 3`.
- `clear_result` resets `rowcount = -1`, `query_metadata = None`, `statement_id = None`.
- `cell_to_py` converts every `DatabricksCellValue` variant; `rows_to_dicts` preserves column order.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --features pyo3 --lib py_async:: --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib cursor:: --quiet
```

## Acceptance Criteria

- `vertebra_db::py_async::run_sync_with_completion_queue` is exported under `#[cfg(feature = "pyo3")]` with no Arrow dependencies.
- `SyncDatabricksCursor` drops the `Py` struct prefix, declares `#[pyclass(name = "SyncDatabricksCursor", frozen, immutable_type, module = "vertebra._databricks")]`, reuses `vertebra_db::py_cursor::{BufferedCursorState, lock_state, CursorResultState, AttachingExecutingGuard, build_description_7tuple}`, and calls `DatabricksClient::execute_statement` via `run_sync_with_completion_queue`.
- Both test suites pass.

## Notes & Discoveries

None yet.

[^db-py-cursor]: `src/rs/vertebra-db/src/py_cursor.rs` — Shared `BufferedCursorState`.
[^bigquery-cursor]: `src/rs/vertebra-bigquery/src/cursor.rs` — Reference cursor wrapper.
[^mssql-sync-queue]: `src/rs/vertebra-mssql/src/lib.rs` — Reference `run_sync_with_completion_queue` implementation.
[^cleanup-cursor-guard]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/tasks/t12-db-cursor-executing-guard.md` — Shared `lock_state`, `BufferedExecutingGuard`, `CursorResultState`, and `AttachingExecutingGuard` in `vertebra-db`.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor rules.
