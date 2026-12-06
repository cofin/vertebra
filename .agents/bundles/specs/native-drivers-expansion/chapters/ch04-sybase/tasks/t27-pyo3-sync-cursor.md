---
type: Task
id: "ch04-sybase:t27"
chapter_id: ch04-sybase
title: "Implement the PyO3 SyncSybaseCursor"
description: "Create cursor_sync.rs exposing a frozen immutable_type PEP 249 sync cursor backed by vertebra_db::py_cursor helpers and SybaseClient::execute_statement."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t26"
read_set:
  - "src/rs/vertebra-mssql/src/cursor.rs:259-518"
  - "src/rs/vertebra-sybase/src/cursor_common.rs::materialize_rows"
files:
  - src/rs/vertebra-sybase/src/cursor_sync.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/cursor_sync.rs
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
---

# Implement the PyO3 SyncSybaseCursor

## Objective & Scope Boundary

Expose the sync PEP 249 cursor in Rust. Add `mod cursor_sync;` to `lib.rs`. [^mssql-cursor] [^db-py-cursor] [^adr-006]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/cursor.rs:259-518`
- `src/rs/vertebra-sybase/src/cursor_common.rs::materialize_rows`

## Contracts & Edge Cases

- `#[pyclass(name = "SyncSybaseCursor", module = "vertebra._sybase", frozen, immutable_type)] pub struct SyncSybaseCursor` (`immutable_type` is required for free-threaded `3.14t`/`3.15t` `test_freethreaded_gil.py::_IMMUTABLE_PYCLASSES`) with interior `Mutex<BufferedCursorState>` locked through `vertebra_db::py_cursor::lock_state` (or `.unwrap_or_else(PoisonError::into_inner)` per PA-22) and `vertebra_db::py_cursor::BufferedExecutingGuard`.
- Properties (delegating to `SybaseCursorCore` in `cursor_common.rs`): `arraysize` (setter rejects `< 1` with `InterfaceError`), `description`, `rowcount` (`-1` before execute or for unknown counts), `lastrowid` (`None`).
- Methods: `execute(sql, params=None)`, `executemany(sql, seq_of_params)`, `fetchone`, `fetchmany(size=None)`, `fetchall`, `close`, `__enter__`, `__exit__`, `__iter__`, `__next__`.
- `lazy_begin = True` opens `BEGIN TRANSACTION` before the first statement when no transaction is open.
- Statements call `SybaseClient::execute_statement` or `execute_many` through the hoisted `run_sync_with_completion_queue` from `vertebra-db`.
- Closed cursors raise `InterfaceError("cursor is closed")`; fetch before execute follows `BufferedCursorState` semantics.
- `pub(crate) fn register(m)` adds the class.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Closed guard | `close()` then `fetchone()` | `InterfaceError` |
| DML result | No columns, 3 rows affected | `description is None`, `rowcount == 3` |
| `fetchmany` | `arraysize = 2`, 3 rows | 2, then 1, then `[]` |
| Bad `arraysize` | `0` | `InterfaceError` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib cursor_sync:: --quiet
```

## Acceptance Criteria

- [ ] `SyncSybaseCursor` declares `frozen, immutable_type`, uses `vertebra_db::py_cursor::{BufferedCursorState, lock_state, BufferedExecutingGuard}` and hoisted `run_sync_with_completion_queue`, and delegates to the shared runner.
- [ ] `cargo test --lib cursor_sync::` passes with all four matrix rows.

[^mssql-cursor]: `src/rs/vertebra-mssql/src/cursor.rs` — Reference PyO3 PEP 249 sync and async cursors.
[^db-py-cursor]: `src/rs/vertebra-db/src/py_cursor.rs` — Shared BufferedCursorState and PlanLruCache.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native PEP 249 cursors and connection-scoped leases.
