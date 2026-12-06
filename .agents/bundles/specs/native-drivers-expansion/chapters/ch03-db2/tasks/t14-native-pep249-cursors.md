---
type: Task
id: "ch03-db2:t14"
chapter_id: ch03-db2
title: "Implement native SyncDb2Cursor and AsyncDb2Cursor"
description: "Add immutable PEP 249-shaped SyncDb2Cursor and AsyncDb2Cursor reusing vertebra-db py_cursor guards, lock_state, and run_sync_with_completion_queue."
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
  - "src/rs/vertebra-db/src/py_cursor.rs::BufferedCursorState"
files:
  - src/rs/vertebra-db2/src/cursor.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 270
plan_revision: 4
plan_commit: a75234db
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
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: mssql-stub
    resource: src/py/vertebra/_mssql.pyi
    title: "Reference PEP 249 cursor stub contract"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native cursor, single runner, and connection-scoped lease rules"
  - id: cleanup-cursor
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/tasks/t12-db-cursor-executing-guard.md
    title: "Shared lock_state, BufferedExecutingGuard, and AttachingExecutingGuard in vertebra-db"
  - id: cleanup-cursor-core
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/tasks/t14-oracle-cursor-twin-core.md
    title: "Shared non-I/O cursor core struct pattern"
tags:
  - db2
  - rust
  - pyo3
  - cursor
---

# Implement native `SyncDb2Cursor` and `AsyncDb2Cursor`

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/cursor.rs` and add `pub mod cursor;` to `src/lib.rs`. Export `SyncDb2Cursor` and `AsyncDb2Cursor` backed by `Db2StatementRunner` (`t12`), reusing `vertebra_db::py_cursor::{BufferedCursorState, lock_state, BufferedExecutingGuard}` [^cleanup-cursor], a shared non-I/O `Db2CursorCore` [^cleanup-cursor-core], and hoisted `vertebra_db::py_async::run_sync_with_completion_queue`. Expose `pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()>` [^mssql-stub] [^adr-006].

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/cursor.rs:1-100`
- `src/py/vertebra/_mssql.pyi:125-146`
- `src/rs/vertebra-db/src/py_async.rs:15-24`
- `src/rs/vertebra-db/src/py_cursor.rs::BufferedCursorState`

## Symbol & Signature Contracts

```rust
pub const DB2_COMPLETION_DRAINER_ATTR: &str = "_vertebra_db2_completion_drainer";
pub type SharedConnection = Arc<tokio::sync::Mutex<Option<Db2OwnedConn>>>;

struct Db2CursorCore {
    conn: SharedConnection,
    state: Arc<std::sync::Mutex<BufferedCursorState>>,
    executing: Arc<std::sync::atomic::AtomicBool>,
    lazy_begin: bool,
}

#[pyclass(module = "vertebra._db2", frozen, immutable_type)]
pub struct SyncDb2Cursor {
    core: Db2CursorCore,
}

#[pyclass(module = "vertebra._db2", frozen, immutable_type)]
pub struct AsyncDb2Cursor {
    core: Db2CursorCore,
}

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()>;
```

- Both `#[pyclass]` attributes include `frozen, immutable_type` (required by `test_freethreaded_gil.py::_IMMUTABLE_PYCLASSES`) and carry no `Py` prefix on struct names.
- `Db2CursorCore` owns all non-I/O members (`arraysize` default `1`, `<= 0` raises `InterfaceError`; `description` returning `None` or 7-tuples `(name, type_name, display_size, None, precision, scale, nullable)`; `rowcount` initially `-1`; `lastrowid`; `closed`; fetch slicing; close) using `vertebra_db::py_cursor::{BufferedCursorState, lock_state, BufferedExecutingGuard}`. Because `BufferedExecutingGuard` drops without calling `Python::attach`, async futures can carry the guard safely across Tokio worker threads [^cleanup-cursor].
- Every `std::sync::Mutex` access goes through `vertebra_db::py_cursor::lock_state` (recovering poison with `PoisonError::into_inner` per PA-22). Never use `RefCell`, `unsafe`, or `.lock().unwrap()`.
- `SyncDb2Cursor` runs `execute`/`executemany` through hoisted `vertebra_db::py_async::run_sync_with_completion_queue` (detaching the GIL) and exposes `arraysize`, `description`, `rowcount`, `lastrowid`, `closed`, `fetchone`, `fetchmany(size=None)`, `fetchall`, `close`, `__enter__`, `__exit__`, `__iter__`, `__next__`.
- `AsyncDb2Cursor` returns `TaskAwaitable` from `spawn_rust_db_task_with_attr_and_cancel` with `DB2_COMPLETION_DRAINER_ATTR` for `execute`, `executemany`, `fetchone`, `fetchmany`, `fetchall`, `close`, `__aenter__`, `__aexit__`; the cancel hook calls `Db2CancelHandle::cancel()`.

## Edge Cases & Error Semantics

- Operations on a closed cursor raise `InterfaceError("cursor is closed")`.
- Concurrent execute on the same cursor fails via `BufferedExecutingGuard::try_acquire` with `InterfaceError`.
- Fetching without a result set raises `InterfaceError("no result set available")`.
- Re-execute replaces rows and metadata atomically; a failed or cancelled execute clears rows and resets `executing` via `BufferedExecutingGuard::settle_with` / `Drop` (`description = None`, `rowcount = -1`).

## Public-Seam Test Blueprint

Pure `Db2CursorCore` / `BufferedCursorState` tests:
- `test_cursor_core_initial_state_and_description_shape`.
- `test_cursor_core_fetch_progression`.
- `test_cursor_core_zero_and_negative_fetchmany_returns_empty`.
- `test_cursor_core_rejects_non_positive_arraysize`.
- `test_cursor_core_closed_raises_interface_error`.
- `test_cursor_core_failed_or_cancelled_execute_clears_rows_and_resets_guard`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib cursor:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- Both cursors carry `#[pyclass(module = "vertebra._db2", frozen, immutable_type)]` and delegate non-I/O logic to `Db2CursorCore`.
- Execution guards and mutex locks reuse `vertebra_db::py_cursor::{BufferedCursorState, lock_state, BufferedExecutingGuard}` with no crate-local `ExecutingGuard`.
- The async cursor uses only `_vertebra_db2_completion_drainer` and wires cancellation to the DRDA interrupt.

## Notes & Discoveries

- `AttachingExecutingGuard` / `CursorResultState` from `vertebra_db::py_cursor` is reserved for cursors holding `Py<PyAny>` inside state; Db2 stores pure-Rust `BufferedCursorState` so `BufferedExecutingGuard` avoids `Python::attach` on Tokio worker drops.

[^mssql-stub]: `src/py/vertebra/_mssql.pyi` — Reference PEP 249 cursor stub contract.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor, single runner, and connection-scoped lease rules.
[^cleanup-cursor]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/tasks/t12-db-cursor-executing-guard.md` — Shared `lock_state`, `BufferedExecutingGuard`, and `AttachingExecutingGuard` in `vertebra-db`.
[^cleanup-cursor-core]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/tasks/t14-oracle-cursor-twin-core.md` — Shared non-I/O cursor core struct pattern.
