---
type: Task
id: "ch01-databricks:t19"
chapter_id: ch01-databricks
title: "Implement AsyncDatabricksCursor"
description: "Add the frozen AsyncDatabricksCursor returning TaskAwaitable or ReadyAwaitable and cancelling server-side when the Python task is cancelled."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t18"
read_set:
  - "src/rs/vertebra-databricks/src/cursor.rs:1-120"
  - "src/rs/vertebra-db/src/py_async.rs:15-22"
  - "src/rs/vertebra-bigquery/src/cursor.rs:608-800"
files:
  - src/rs/vertebra-databricks/src/async_cursor.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/async_cursor.rs
estimated_loc: 260
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bigquery-cursor
    resource: src/rs/vertebra-bigquery/src/cursor.rs
    title: "Reference AsyncBigQueryCursor"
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

Add `src/async_cursor.rs` with `PyAsyncDatabricksCursor` (`#[pyclass(name = "AsyncDatabricksCursor", frozen)]`) reusing `CursorState` and helpers from `t18` (`REQ-02`, `REQ-14`).

Add `pub mod async_cursor;` to `src/lib.rs` and `pub(crate) fn register(m)`.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/cursor.rs:1-120` — Helpers and `CursorState`.
- `src/rs/vertebra-db/src/py_async.rs:15-22` — `ReadyAwaitable`, `TaskAwaitable`, `spawn_rust_db_task_with_attr_and_cancel`.
- `src/rs/vertebra-bigquery/src/cursor.rs:608-800` — Reference async cursor.

## Contracts & Edge Cases

- Same properties as `SyncDatabricksCursor`.
- `execute`, `executemany`, and `cancel` return `TaskAwaitable` from `spawn_rust_db_task_with_attr_and_cancel` with `DATABRICKS_COMPLETION_DRAINER_ATTR`; the cancel hook calls `client.cancel_active(None)`.
- The completion stores the result with `CursorState::store_query_result` and resolves to the cursor.
- `fetchone`, `fetchmany`, `fetchall`, `close`, `__aenter__`, and `__aexit__` read buffered state and return `ReadyAwaitable`.
- `__aiter__` returns self; `__anext__` returns a `ReadyAwaitable` that raises `StopAsyncIteration` when rows run out.
- The state `Mutex` is never held across an await point or Python call.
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

- `AsyncDatabricksCursor` is `frozen` and shares `DatabricksClient::execute_statement`.
- Task cancellation calls `cancel_active(None)`.
- `async_cursor::` tests pass; end-to-end async coverage lands in `t22`.

[^bigquery-cursor]: `src/rs/vertebra-bigquery/src/cursor.rs` — Reference async cursor.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor rules.
