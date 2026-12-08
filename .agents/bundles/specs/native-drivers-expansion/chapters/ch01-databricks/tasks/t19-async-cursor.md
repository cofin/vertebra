---
type: Task
id: "ch01-databricks:t19"
chapter_id: ch01-databricks
title: "Implement AsyncDatabricksCursor"
description: "Add the frozen immutable_type AsyncDatabricksCursor returning TaskAwaitable or ReadyAwaitable and cancelling server-side when the Python task is cancelled."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t18"
read_set:
  - "src/rs/vertebra-databricks/src/cursor.rs:1-120"
  - "src/rs/vertebra-db/src/py_async.rs:15-50"
  - "src/rs/vertebra-bigquery/src/cursor.rs:608-800"
files:
  - src/rs/vertebra-databricks/src/async_cursor.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/async_cursor.rs
estimated_loc: 260
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bigquery-cursor
    resource: src/rs/vertebra-bigquery/src/cursor.rs
    title: "Reference AsyncBigQueryCursor"
  - id: cleanup-cursor-guard
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/tasks/t12-db-cursor-executing-guard.md
    title: "Shared lock_state and non-attaching guard rules for Tokio worker threads"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "PEP 249 native cursor rules"
tags:
  - databricks
  - cursor
  - async
  - rust
---

# Implement AsyncDatabricksCursor

## Objective & Scope Boundary

Add `src/async_cursor.rs` with `AsyncDatabricksCursor` (`#[pyclass(name = "AsyncDatabricksCursor", frozen, immutable_type, module = "vertebra._databricks")]`, no `Py` struct prefix) reusing `CursorState` and helpers from `t18` (`REQ-02`, `REQ-14`) [^bigquery-cursor] [^adr-006].

Add `pub mod async_cursor;` to `src/lib.rs` and `pub(crate) fn register(m)`.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/cursor.rs:1-120` — Helpers and `CursorState`.
- `src/rs/vertebra-db/src/py_async.rs:15-50` — `ReadyAwaitable`, `TaskAwaitable`, `spawn_rust_db_task_with_attr_and_cancel`.
- `src/rs/vertebra-bigquery/src/cursor.rs:608-800` — Reference async cursor [^bigquery-cursor].

## Contracts & Edge Cases

- `#[pyclass(name = "AsyncDatabricksCursor", frozen, immutable_type, module = "vertebra._databricks")] pub struct AsyncDatabricksCursor`.
- Same properties as `SyncDatabricksCursor`.
- `execute`, `executemany`, and `cancel` return `TaskAwaitable` from `spawn_rust_db_task_with_attr_and_cancel` with `DATABRICKS_COMPLETION_DRAINER_ATTR`; the cancel hook calls `client.cancel_active(None)`.
- **Tokio-safe executing guard & poison recovery:** lock `state` only through `vertebra_db::py_cursor::lock_state` (recovering poison with `PoisonError::into_inner`) and never hold a `MutexGuard` across an await point or Python call. Never move `AttachingExecutingGuard` onto a Tokio worker thread (Tokio worker threads must never call `Python::attach` in `Drop`); either settle on the Python completion callback or guard with a non-attaching `executing: Arc<AtomicBool>` / `BufferedExecutingGuard` discipline so aborted async futures clear `executing` without attaching and release `Py<PyDict>` only on the Python thread [^cleanup-cursor-guard].
- The completion stores the result with `CursorState::store_query_result` and resolves to the cursor.
- `fetchone`, `fetchmany`, `fetchall`, `close`, `__aenter__`, and `__aexit__` read buffered state and return `ReadyAwaitable`.
- `__aiter__` returns self; `__anext__` returns a `ReadyAwaitable` that raises `StopAsyncIteration` when rows run out.
- A failed `execute` clears prior results before the awaitable raises.

## Test Matrix

| Case | Expected Result |
| --- | --- |
| Fresh cursor properties | `rowcount == -1`, `description is None`, `closed is False` |
| `close()` twice | Idempotent; later `fetchone()` raises `InterfaceError` |
| `fetchone()` before `execute` | Resolves to `None` per `BufferedCursorState` |
| `__anext__` on exhausted buffer | Raises `StopAsyncIteration` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib async_cursor:: --quiet
```

## Acceptance Criteria

- `AsyncDatabricksCursor` drops the `Py` struct prefix, declares `#[pyclass(name = "AsyncDatabricksCursor", frozen, immutable_type, module = "vertebra._databricks")]`, shares `DatabricksClient::execute_statement`, and locks state via `vertebra_db::py_cursor::lock_state`.
- Task cancellation calls `cancel_active(None)` and never calls `Python::attach` on a Tokio worker thread.
- `async_cursor::` tests pass; end-to-end async coverage lands in `t22`.

[^bigquery-cursor]: `src/rs/vertebra-bigquery/src/cursor.rs` — Reference async cursor.
[^cleanup-cursor-guard]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/tasks/t12-db-cursor-executing-guard.md` — Shared `lock_state` and non-attaching guard rules for Tokio worker threads.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor rules.
