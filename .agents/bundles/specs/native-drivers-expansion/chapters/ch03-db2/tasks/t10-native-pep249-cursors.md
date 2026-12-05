---
type: Task
id: "ch03-db2:t10"
chapter_id: ch03-db2
title: "Implement native SyncDb2Cursor and AsyncDb2Cursor"
description: "Add PEP 249-shaped SyncDb2Cursor and AsyncDb2Cursor backed by Db2StatementRunner with tuple rows built once in Rust."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t09"
read_set:
  - "src/rs/vertebra-mssql/src/cursor.rs:1-100"
  - "src/py/vertebra/_mssql.pyi:125-146"
  - "src/rs/vertebra-db/src/py_async.rs:15-24"
files:
  - src/rs/vertebra-db2/src/cursor.rs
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
  - id: mssql-stub
    resource: src/py/vertebra/_mssql.pyi
    title: "Reference PEP 249 cursor stub contract"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native PEP 249 cursor decision"
tags:
  - db2
  - rust
  - pyo3
  - cursor
---

# Implement native `SyncDb2Cursor` and `AsyncDb2Cursor`

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/cursor.rs` exporting `#[pyclass] SyncDb2Cursor` and `#[pyclass] AsyncDb2Cursor` with full PEP 249 shape backed by `Db2StatementRunner` [^mssql-stub] [^adr-006]. Materialize rows as Python tuples once in Rust, release the GIL during network work, and expose `pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()>`. Include inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/cursor.rs:1-100`
- `src/py/vertebra/_mssql.pyi:125-146`
- `src/rs/vertebra-db/src/py_async.rs:15-24`

## Symbol & Signature Contracts

```rust
pub const DB2_COMPLETION_DRAINER_ATTR: &str = "_vertebra_db2_completion_drainer";

#[pyclass(module = "vertebra._db2")]
pub struct SyncDb2Cursor { /* Arc<tokio::sync::Mutex<Option<Db2Session>>>, CursorBuffer, lazy_begin, closed */ }

#[pyclass(module = "vertebra._db2")]
pub struct AsyncDb2Cursor { /* Arc<tokio::sync::Mutex<Option<Db2Session>>>, CursorBuffer, lazy_begin, closed */ }

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()>;
```

- Shared `CursorBuffer` state (protected by `std::sync::Mutex` for free-threaded Python `3.14t`/`3.15t` safety):
  - `arraysize: usize` (default `1`, rejected if set `<= 0` via `InterfaceError`).
  - `columns: Option<Vec<Db2ColumnMeta>>` -> `description` returns `None` before execution or after DML without a result set, else 7-tuples `(name, type_name, display_size, None, precision, scale, nullable)`.
  - `rows: Vec<Vec<Db2CellValue>>`, `position: usize`.
  - `rowcount: i64` (`-1` initially and before execution).
  - `lastrowid: Option<i64>`.
  - `closed: bool`.
- `SyncDb2Cursor` methods (releasing GIL via `py.detach` on `execute`/`executemany`):
  - `arraysize` getter/setter, `description`, `rowcount`, `lastrowid`, `closed` properties.
  - `execute(slf, sql, params=None) -> Py<Self>`.
  - `executemany(slf, sql, seq_of_params) -> Py<Self>`.
  - `fetchone() -> Option<Py<PyTuple>>`.
  - `fetchmany(size=None) -> Py<PyList>` (defaults to `self.arraysize`; `size <= 0` returns `[]`).
  - `fetchall() -> Py<PyList>`.
  - `close() -> None` (idempotent; clears buffered rows).
  - `__enter__(slf) -> Py<Self>`, `__exit__(exc_type, exc_val, exc_tb) -> None`, `__iter__(slf) -> Py<Self>`, `__next__() -> Option<Py<PyTuple>>`.
- `AsyncDb2Cursor` mirrors the same attributes and returns `TaskAwaitable` via `spawn_rust_db_task_with_attr_and_cancel` using `DB2_COMPLETION_DRAINER_ATTR` on `execute`, `executemany`, `fetchone`, `fetchmany`, `fetchall`, `close`, `__aenter__`, and `__aexit__`.

## Edge Cases & Error Semantics

- Operating (`execute`, `executemany`, `fetchone`, `fetchmany`, `fetchall`) on a closed cursor raises `InterfaceError` (`"cursor is closed"`).
- Calling `fetchone`/`fetchmany`/`fetchall` before `execute` or after a DML statement with no result set raises `InterfaceError` (`"no result set available"`).
- Re-executing on an open cursor replaces previous buffered rows, resets `position = 0`, and updates `description`, `rowcount`, and `lastrowid` atomically from the new outcome.
- If `execute` raises an error, clear stale buffered rows and set `description = None`, `rowcount = -1`.
- Cancelling an awaited `AsyncDb2Cursor.execute` triggers `Db2CancelHandle::cancel()` via the cancel hook.
- All mutable fields use `Mutex` (zero `RefCell` or `unsafe` interior mutability) so concurrent threads under `gil_used = false` never data-race.

## Public-Seam Test Blueprint

Add inline `#[cfg(test)] mod tests`:
- `test_cursor_buffer_initial_state_and_description_shape`.
- `test_cursor_buffer_fetchone_fetchmany_fetchall_progression`.
- `test_cursor_buffer_zero_and_negative_fetchmany_returns_empty`.
- `test_cursor_buffer_rejects_non_positive_arraysize`.
- `test_cursor_buffer_closed_raises_interface_error`.
- `test_cursor_buffer_reexecute_clears_stale_rows_on_error`.

## Verification

Run targeted Rust tests once `t13` wires `src/lib.rs`:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 cursor::tests --quiet
```

## Acceptance Criteria

- Both `SyncDb2Cursor` and `AsyncDb2Cursor` implement PEP 249 metadata, fetch methods, and context manager protocols.
- Rows are built directly as Python tuples without intermediate Python wrapper classes.
- `AsyncDb2Cursor` attaches exclusively to `_vertebra_db2_completion_drainer` and hooks task cancellation to DRDA interrupt.

## Notes & Discoveries

- `register(m)` is called from `lib.rs` (`t13`), keeping `lib.rs` minimal like `vertebra-oracle/src/lib.rs:411`.

[^mssql-stub]: `src/py/vertebra/_mssql.pyi` — Reference PEP 249 cursor signature contract.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor and reply-derived metadata rules.
