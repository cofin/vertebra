---
type: Task
id: "ch04-sybase:t26"
chapter_id: ch04-sybase
title: "Implement cursor helpers and the sync completion runtime"
description: "Create runtime.rs and cursor_common.rs re-exporting hoisted vertebra-db completion and cursor helpers alongside the Sybase rewrite plan cache, row materialization, and description building."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t13"
  - "ch04-sybase:t24"
  - "ch04-sybase:t25"
read_set:
  - "src/rs/vertebra-mssql/src/lib.rs:44-75"
  - "src/rs/vertebra-mssql/src/cursor.rs:30-250"
  - "src/rs/vertebra-db/src/py_cursor.rs:77-160"
files:
  - src/rs/vertebra-sybase/src/runtime.rs
  - src/rs/vertebra-sybase/src/cursor_common.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/cursor_common.rs
estimated_loc: 230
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
  - id: mssql-lib
    resource: src/rs/vertebra-mssql/src/lib.rs
    title: "Reference PyO3 clients, completion queue helper, and pymodule"
  - id: mssql-cursor
    resource: src/rs/vertebra-mssql/src/cursor.rs
    title: "Reference PyO3 PEP 249 sync and async cursors"
  - id: db-py-cursor
    resource: src/rs/vertebra-db/src/py_cursor.rs
    title: "Shared BufferedCursorState and PlanLruCache"
  - id: db-cursor-guards
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/tasks/t12-db-cursor-executing-guard.md
    title: "Hoisted vertebra_db::py_cursor lock_state and executing guards"
tags:
  - sybase
  - rust
  - pyo3
  - cursor
---

# Implement cursor helpers and the sync completion runtime

## Objective & Scope Boundary

Land the helpers both cursors and both clients call, reusing the hoisted `vertebra-db` primitives instead of re-implementing them. Add `mod runtime;` and `mod cursor_common;` to `lib.rs`. [^mssql-lib] [^mssql-cursor] [^db-py-cursor] [^db-cursor-guards]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/lib.rs:44-75`
- `src/rs/vertebra-mssql/src/cursor.rs:30-250`
- `src/rs/vertebra-db/src/py_cursor.rs:77-160`

## Contracts & Edge Cases

- `runtime.rs`: defines `pub const SYBASE_COMPLETION_DRAINER_ATTR: &str = "_vertebra_sybase_completion_drainer";` and re-exports the hoisted `run_sync_with_completion_queue` and `LeaseSlot` from `vertebra-db` (`pyo3` feature) rather than duplicating them locally.
- `cursor_common.rs`:
  - Re-exports `vertebra_db::py_cursor::{BufferedCursorState, lock_state, BufferedExecutingGuard, AttachingExecutingGuard, CursorResultState}` for `cursor_sync.rs` and `cursor_async.rs`; never re-implements `ExecutingGuard` or `lock_state` locally.
  - Process-wide `OnceLock<Mutex<PlanLruCache<Arc<RewrittenSql>>>>` with `pub(crate) fn rewrite_plan_for(sql) -> Arc<RewrittenSql>`; lock the `Mutex` via `vertebra_db::py_cursor::lock_state` (or `.unwrap_or_else(PoisonError::into_inner)` per PA-22).
  - `pub(crate) fn materialize_rows(py, result: &SybaseQueryResult) -> PyResult<Vec<Py<PyTuple>>>` builds each row once with `cell_to_py`.
  - `pub(crate) fn build_cursor_description(py, columns) -> PyResult<Option<Py<PyTuple>>>`: `None` for no columns, else 7-tuples `(name, type_name, None, None, precision_or_none, scale_or_none, nullable)` through `build_description_7tuple`.
  - Shared non-I/O cursor core helper (`SybaseCursorCore`) for properties (`arraysize`, `description`, `rowcount`, `lastrowid`) and buffered fetch slicing so `SyncSybaseCursor` and `AsyncSybaseCursor` do not duplicate non-I/O method bodies.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Drainer attribute | `SYBASE_COMPLETION_DRAINER_ATTR` | `"_vertebra_sybase_completion_drainer"` |
| Plan cache reuse | Same SQL twice | `Arc::ptr_eq` holds |
| No columns | DML result | `description` is `None` |
| Two columns | `INT4`, `VARCHAR` | Two 7-tuples with names and type names |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib cursor_common:: --quiet
```

## Acceptance Criteria

- [ ] Helpers reuse hoisted `vertebra-db` primitives (`run_sync_with_completion_queue`, `LeaseSlot`, `BufferedCursorState`, `lock_state`, `BufferedExecutingGuard`) and recover from `Mutex` poison via `lock_state` / `.unwrap_or_else(PoisonError::into_inner)`.
- [ ] `cargo test --lib cursor_common::` passes with all four matrix rows.

[^mssql-lib]: `src/rs/vertebra-mssql/src/lib.rs` — Reference PyO3 clients, completion queue helper, and pymodule.
[^mssql-cursor]: `src/rs/vertebra-mssql/src/cursor.rs` — Reference PyO3 PEP 249 sync and async cursors.
[^db-py-cursor]: `src/rs/vertebra-db/src/py_cursor.rs` — Shared BufferedCursorState and PlanLruCache.
[^db-cursor-guards]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/tasks/t12-db-cursor-executing-guard.md` — Hoisted `vertebra_db::py_cursor` `lock_state` and executing guards.
