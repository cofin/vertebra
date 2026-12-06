---
type: Task
id: "ch04-sybase:t28"
chapter_id: ch04-sybase
title: "Implement the PyO3 AsyncSybaseCursor"
description: "Create cursor_async.rs exposing a frozen immutable_type async PEP 249-shaped cursor backed by vertebra_db::py_cursor helpers and spawn_rust_db_task_with_attr."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t26"
  - "ch04-sybase:t27"
read_set:
  - "src/rs/vertebra-mssql/src/cursor.rs:518-830"
  - "src/rs/vertebra-db/src/py_async.rs::spawn_rust_db_task_with_attr"
files:
  - src/rs/vertebra-sybase/src/cursor_async.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/cursor_async.rs
estimated_loc: 300
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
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
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: mssql-cursor
    resource: src/rs/vertebra-mssql/src/cursor.rs
    title: "Reference PyO3 PEP 249 sync and async cursors"
  - id: db-py-cursor
    resource: src/rs/vertebra-db/src/py_cursor.rs
    title: "Shared BufferedCursorState and PlanLruCache"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native PEP 249 cursors and connection-scoped leases"
tags:
  - sybase
  - rust
  - pyo3
  - cursor
  - async
---

# Implement the PyO3 AsyncSybaseCursor

## Objective & Scope Boundary

Expose the async cursor in Rust. Add `mod cursor_async;` to `lib.rs`. [^mssql-cursor] [^db-py-cursor] [^adr-006]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/cursor.rs:518-830`
- `src/rs/vertebra-db/src/py_async.rs::spawn_rust_db_task_with_attr`

## Contracts & Edge Cases

- `#[pyclass(name = "AsyncSybaseCursor", module = "vertebra._sybase", frozen, immutable_type)] pub struct AsyncSybaseCursor` (`immutable_type` is required for `test_freethreaded_gil.py::_IMMUTABLE_PYCLASSES`), sharing non-I/O properties through `SybaseCursorCore` and using `vertebra_db::py_cursor::{BufferedCursorState, lock_state, BufferedExecutingGuard}` (`BufferedExecutingGuard` never calls `Python::attach` in `Drop`, keeping Tokio worker drops GIL-safe).
- Async methods return `TaskAwaitable` or `ReadyAwaitable` through `spawn_rust_db_task_with_attr(..., SYBASE_COMPLETION_DRAINER_ATTR)`: `execute`, `executemany`, `fetchone`, `fetchmany`, `fetchall`, `close`, `__aenter__`, `__aexit__`, `__aiter__`, `__anext__`.
- Buffered fetches return `ReadyAwaitable` without a runtime hop.
- Closed cursors raise `InterfaceError("cursor is closed")`.
- `pub(crate) fn register(m)` adds the class.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Ready fetch | Buffered rows | `fetchone()` returns a `ReadyAwaitable` |
| Closed guard | `close()` then `fetchall()` | `InterfaceError` |
| `__anext__` end | Buffer empty after execute | Raises `StopAsyncIteration` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib cursor_async:: --quiet
```

## Acceptance Criteria

- [ ] `AsyncSybaseCursor` declares `frozen, immutable_type`, reuses `vertebra_db::py_cursor::{BufferedCursorState, lock_state, BufferedExecutingGuard}`, and uses the Sybase drainer attribute.
- [ ] `cargo test --lib cursor_async::` passes with all three matrix rows.

[^mssql-cursor]: `src/rs/vertebra-mssql/src/cursor.rs` — Reference PyO3 PEP 249 sync and async cursors.
[^db-py-cursor]: `src/rs/vertebra-db/src/py_cursor.rs` — Shared BufferedCursorState and PlanLruCache.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native PEP 249 cursors and connection-scoped leases.
