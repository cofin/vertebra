---
type: Task
id: "ch04-sybase:t14"
chapter_id: ch04-sybase
title: "Implement PyO3 SyncSybaseCursor and AsyncSybaseCursor"
description: "Create cursor.rs exposing PEP 249-shaped sync and async cursors backed by BufferedCursorState and SybaseClient::execute_statement."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t12"
read_set:
  - "src/rs/vertebra-mssql/src/cursor.rs:1-120"
  - "src/rs/vertebra-db/src/py_cursor.rs:77-160"
files:
  - src/rs/vertebra-sybase/src/cursor.rs
tests:
  - src/rs/vertebra-sybase/src/cursor.rs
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
  - id: mssql-cursor
    resource: src/rs/vertebra-mssql/src/cursor.rs
    title: "Reference PyO3 PEP 249 sync and async cursor classes"
  - id: db-py-cursor
    resource: src/rs/vertebra-db/src/py_cursor.rs
    title: "Shared BufferedCursorState and build_description_7tuple"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "PEP 249 cursor tuple materialization and single runner rule"
tags:
  - sybase
  - rust
  - pyo3
  - cursor
---

# Implement PyO3 `SyncSybaseCursor` and `AsyncSybaseCursor`

## Objective & Scope Boundary

Implement `src/rs/vertebra-sybase/src/cursor.rs` exporting `SyncSybaseCursor` and `AsyncSybaseCursor` with the PEP 249 shape directly in Rust, delegating every statement to `SybaseClient::execute_statement`. Include inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/cursor.rs:1-120`
- `src/rs/vertebra-db/src/py_cursor.rs:77-160`

## Contracts & Edge Cases

- Use `vertebra_db::py_cursor::{BufferedCursorState, PlanLruCache, DEFAULT_PLAN_CACHE_CAPACITY, build_description_7tuple}`.
- Process-scoped `OnceLock<Mutex<PlanLruCache<Arc<RewrittenSql>>>>` caching rewritten SQL text.
- `pub(crate) fn materialize_rows(py: Python<'_>, result: &SybaseQueryResult) -> PyResult<Vec<Py<PyTuple>>>` builds each row once as a Python `tuple` via `cell_to_py`.
- `pub(crate) fn build_cursor_description(py: Python<'_>, columns: &[SybaseColumnMeta]) -> PyResult<Option<Py<PyTuple>>>`: returns `None` when `columns.is_empty()`; otherwise builds 7-tuples `(display_name, type_code_name, None, None, precision_or_none, scale_or_none, nullable)`.
- `#[pyclass(name = "SyncSybaseCursor", module = "vertebra._sybase", frozen)]`:
  - Properties: `arraysize` (getter + setter; reject `< 1` with `InterfaceError`), `description`, `rowcount` (`-1` before execute or on SELECT with unknown count), `lastrowid` (`None`).
  - Methods: `execute(sql, params=None) -> Self`, `executemany(sql, seq_of_params) -> Self`, `fetchone() -> tuple | None`, `fetchmany(size=None) -> list[tuple]`, `fetchall() -> list[tuple]`, `close() -> None`, `__enter__`, `__exit__`, `__iter__`, `__next__`.
  - When `lazy_begin` is `true` and `!client.in_transaction()`, open an explicit `BEGIN TRANSACTION` inside Rust before executing the statement.
  - Release the GIL using `crate::run_sync_with_completion_queue`.
- `#[pyclass(name = "AsyncSybaseCursor", module = "vertebra._sybase", frozen)]`:
  - Same properties (`arraysize`, `description`, `rowcount`, `lastrowid`).
  - Async methods returning `TaskAwaitable` / `ReadyAwaitable` via `spawn_rust_db_task_with_attr(..., SYBASE_COMPLETION_DRAINER_ATTR)`: `execute`, `executemany`, `fetchone`, `fetchmany`, `fetchall`, `close`, `__aenter__`, `__aexit__`, `__aiter__`, `__anext__`.
- Calling `execute`, `executemany`, `fetchone`, `fetchmany`, or `fetchall` on a closed cursor raises canonical `InterfaceError("cursor is closed")`.
- Calling `fetchone` / `fetchmany` / `fetchall` before `execute` (or after a DML statement with no result set) follows `BufferedCursorState` semantics (`None` / `[]` or `ProgrammingError` matching `vertebra-mssql`).
- `pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()>` registers both cursor classes.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Closed cursor guard | `close()` then `fetchone()` | Raises `InterfaceError` |
| `description` metadata | 2-column `SybaseQueryResult` | Tuple of two 7-tuples with names and type names |
| Empty column metadata | DML result (`columns = []`) | `description` is `None`, `rowcount == rows_affected` |
| `fetchmany` default | `arraysize = 2`, 3 rows buffered | First returns 2 tuples, second returns 1, third returns `[]` |
| Invalid `arraysize` | `cur.arraysize = 0` | Raises `InterfaceError` |
| Plan cache reuse | Same SQL rewritten twice | Returns `Arc::ptr_eq` cached `RewrittenSql` |

## Verification

Check Rust 2024 formatting. Compiled cursor tests run in `t15`.

```bash
rustfmt --edition 2024 --check src/rs/vertebra-sybase/src/cursor.rs
```

## Acceptance Criteria

- [ ] Both cursor classes are `frozen` with interior `Mutex` state safe under free-threaded Python `3.14t`/`3.15t`.
- [ ] `execute` and `executemany` delegate directly to `SybaseClient::execute_statement` / `execute_many`.
- [ ] Rows materialize once in Rust as Python tuples without Python SQL scanning.
- [ ] Inline `#[cfg(test)] mod tests` covers all six matrix rows.
