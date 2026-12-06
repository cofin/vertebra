---
type: Task
id: "ch03-db2:t17"
chapter_id: ch03-db2
title: "Implement PyO3 AsyncDb2Client and AsyncDb2LobReader"
description: "Expose the asynchronous client and LOB reader on the dedicated Db2 completion drainer with cancel hooks wired to the DRDA interrupt."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t11"
  - "ch03-db2:t13"
  - "ch03-db2:t14"
  - "ch03-db2:t15"
  - "ch03-db2:t16"
read_set:
  - "src/rs/vertebra-db/src/py_async.rs:1-65"
  - "src/py/vertebra/_mssql.pyi:147-180"
files:
  - src/rs/vertebra-db2/src/async_client.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 300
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
  - id: py-async
    resource: src/rs/vertebra-db/src/py_async.rs
    title: "Per-extension completion drainer and cancel hook"
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "Companion wheel boundaries and ShmCapsule ownership"
tags:
  - db2
  - rust
  - pyo3
  - async
---

# Implement PyO3 `AsyncDb2Client` and `AsyncDb2LobReader`

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/async_client.rs` and add `pub mod async_client;` to `src/lib.rs`. Mirror `SyncDb2Client` (`t16`) with `TaskAwaitable` returns from `spawn_rust_db_task_with_attr_and_cancel` on `DB2_COMPLETION_DRAINER_ATTR` [^py-async] [^adr-004]. The pool class belongs to `t18`.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_async.rs:1-65`
- `src/py/vertebra/_mssql.pyi:147-180`

## Symbol & Signature Contracts

- `AsyncDb2Client` takes the same constructor arguments and properties as `SyncDb2Client` and stages secrets once for its lifetime.
- Sync helpers: `cursor(lazy_begin=False) -> AsyncDb2Cursor`, `attach_lease(release)`, `release_lease()`, `lease_stats()`, `statement_cache_stats()`, `cancel()`.
- Awaitables: `connect`, `ping`, `close`, `fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`, `execute`, `execute_many`, `begin`, `commit`, `rollback`, `savepoint`, `rollback_to_savepoint`, `release_savepoint`, `select_to_arrow`, `stream_arrow_batches`, `stream_lob`, `__aenter__`, `__aexit__`.
- `AsyncDb2LobReader` wraps `Db2LobChannel`; properties `is_binary`, `total_length`, `closed`; awaitables `read(size=None)`, `close()`, `__aenter__`, `__aexit__`, `__anext__` (raising `StopAsyncIteration` at EOF), plus `__aiter__`.
- Each query awaitable registers a cancel callback that calls `Db2CancelHandle::cancel()`. The interrupt runs on `db_runtime_handle()` bounded by `query_timeout_ms`; the awaited query then fails with `QueryCancelledError` (SQLCODE `-952`) or completes normally.
- `cancel()` is synchronous and returns immediately.

## Edge Cases & Error Semantics

- Only `_vertebra_db2_completion_drainer` is used [^adr-004].
- Tokio panics surface as `TaskPanicError`.
- `Drop` and `close()` release the lease once, including after a cancelled task.
- After `close()`, awaitables return `ready_err` with `InterfaceError`.

## Public-Seam Test Blueprint

- `test_drainer_attr_is_unique_to_db2`.
- `test_async_client_repr_redacts_secrets`.
- `test_async_client_close_releases_lease_once`.
- `test_async_lob_reader_tracks_closed_and_length`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib async_client:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- Async methods run off the event loop through the Db2 drainer.
- Python task cancellation triggers the DRDA interrupt without blocking.

[^py-async]: `src/rs/vertebra-db/src/py_async.rs` — Per-extension completion drainer and cancel hook.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Companion wheel boundaries and ShmCapsule ownership.
