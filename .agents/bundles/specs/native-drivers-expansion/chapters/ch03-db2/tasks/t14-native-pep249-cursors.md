---
type: Task
id: "ch03-db2:t14"
chapter_id: ch03-db2
title: "Implement native SyncDb2Cursor and AsyncDb2Cursor"
description: "Add PEP 249-shaped SyncDb2Cursor and AsyncDb2Cursor backed by Db2StatementRunner with tuple rows built once in Rust."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t05"
  - "ch03-db2:t12"
  - "ch03-db2:t13"
read_set:
  - "src/rs/vertebra-mssql/src/cursor.rs:1-100"
  - "src/py/vertebra/_mssql.pyi:125-146"
  - "src/rs/vertebra-db/src/py_async.rs:15-24"
files:
  - src/rs/vertebra-db2/src/cursor.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 290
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
  - id: mssql-stub
    resource: src/py/vertebra/_mssql.pyi
    title: "Reference PEP 249 cursor stub contract"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native cursor, single runner, and connection-scoped lease rules"
tags:
  - db2
  - rust
  - pyo3
  - cursor
---

# Implement native `SyncDb2Cursor` and `AsyncDb2Cursor`

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/cursor.rs` and add `pub mod cursor;` to `src/lib.rs`. Export `SyncDb2Cursor` and `AsyncDb2Cursor` backed by `Db2StatementRunner` (`t12`) and expose `pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()>` [^mssql-stub] [^adr-006].

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/cursor.rs:1-100`
- `src/py/vertebra/_mssql.pyi:125-146`
- `src/rs/vertebra-db/src/py_async.rs:15-24`

## Symbol & Signature Contracts

```rust
pub const DB2_COMPLETION_DRAINER_ATTR: &str = "_vertebra_db2_completion_drainer";
pub type SharedConnection = Arc<tokio::sync::Mutex<Option<Db2Connection>>>;

#[pyclass(module = "vertebra._db2", frozen)]
pub struct SyncDb2Cursor { /* SharedConnection, std::sync::Mutex<CursorBuffer>, lazy_begin */ }

#[pyclass(module = "vertebra._db2", frozen)]
pub struct AsyncDb2Cursor { /* SharedConnection, std::sync::Mutex<CursorBuffer>, lazy_begin */ }

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()>;
```

- `CursorBuffer`: `arraysize` (default `1`, `<= 0` raises `InterfaceError`), `columns`, `rows`, `position`, `rowcount` (`-1` initially), `lastrowid`, `closed`. `description` returns `None` without a result set, else 7-tuples `(name, type_name, display_size, None, precision, scale, nullable)`.
- `SyncDb2Cursor` runs `execute`/`executemany` under `py.detach` and blocks on the DB runtime through the crate completion helper; it provides `arraysize`, `description`, `rowcount`, `lastrowid`, `closed`, `fetchone`, `fetchmany(size=None)`, `fetchall`, `close`, `__enter__`, `__exit__`, `__iter__`, `__next__`.
- `AsyncDb2Cursor` returns `TaskAwaitable` from `spawn_rust_db_task_with_attr_and_cancel` with `DB2_COMPLETION_DRAINER_ATTR` for `execute`, `executemany`, `fetchone`, `fetchmany`, `fetchall`, `close`, `__aenter__`, `__aexit__`; the cancel hook calls `Db2CancelHandle::cancel()`.

## Edge Cases & Error Semantics

- Operations on a closed cursor raise `InterfaceError("cursor is closed")`.
- Fetching without a result set raises `InterfaceError("no result set available")`.
- Re-execute replaces rows and metadata atomically; a failed execute clears rows and sets `description = None`, `rowcount = -1`.
- Mutable state uses `Mutex`, never `RefCell` or `unsafe`.

## Public-Seam Test Blueprint

Pure `CursorBuffer` tests:
- `test_cursor_buffer_initial_state_and_description_shape`.
- `test_cursor_buffer_fetch_progression`.
- `test_cursor_buffer_zero_and_negative_fetchmany_returns_empty`.
- `test_cursor_buffer_rejects_non_positive_arraysize`.
- `test_cursor_buffer_closed_raises_interface_error`.
- `test_cursor_buffer_failed_execute_clears_rows`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib cursor:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- Both cursors implement PEP 249 metadata, fetch methods, and context managers.
- The async cursor uses only `_vertebra_db2_completion_drainer` and wires cancellation to the DRDA interrupt.

[^mssql-stub]: `src/py/vertebra/_mssql.pyi` — Reference PEP 249 cursor stub contract.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor, single runner, and connection-scoped lease rules.
