---
type: Task
id: "ch03-db2:t12"
chapter_id: ch03-db2
title: "Implement PyO3 AsyncDb2Client, AsyncDb2Pool, and AsyncDb2LobReader"
description: "Expose asynchronous PyO3 client, pool, and progressive LOB reader with dedicated completion drainer and cancel hooks."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t08"
  - "ch03-db2:t10"
read_set:
  - "src/rs/vertebra-db/src/py_async.rs:1-65"
  - "src/py/vertebra/_mssql.pyi:147-180"
files:
  - src/rs/vertebra-db2/src/async_client.rs
tests: []
estimated_loc: 245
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
  - id: py-async
    resource: src/rs/vertebra-db/src/py_async.rs
    title: "Per-extension event-loop completion drainer and cancel hook"
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "Distinct event-loop drainer attribute rule"
tags:
  - db2
  - rust
  - pyo3
  - async
---

# Implement PyO3 `AsyncDb2Client`, `AsyncDb2Pool`, and `AsyncDb2LobReader`

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/async_client.rs` exposing `AsyncDb2Client`, `AsyncDb2Pool`, and `AsyncDb2LobReader` backed by `spawn_rust_db_task_with_attr_and_cancel` on `DB2_COMPLETION_DRAINER_ATTR = "_vertebra_db2_completion_drainer"` [^py-async] [^adr-004]. Mirror the `SyncDb2Client`/`SyncDb2Pool` contract with non-blocking `TaskAwaitable` returns and DRDA interrupt cancellation on Python future cancel. Include inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_async.rs:1-65`
- `src/py/vertebra/_mssql.pyi:147-180`

## Symbol & Signature Contracts

- `#[pyclass(module = "vertebra._db2")] pub struct AsyncDb2Client`:
  - Same constructor kwargs as `SyncDb2Client` (accepting `dsn` + keyword overrides).
  - Read-only properties: `dsn`, `host`, `port`, `database`, `application_name`, `security`, `tls_enabled`, `tls_profile`, `in_transaction`, `closed`.
  - Redacted `__repr__`.
  - Synchronous non-I/O helpers: `cursor(lazy_begin=False) -> AsyncDb2Cursor`, `attach_lease(release)`, `release_lease()`, `lease_stats() -> dict[str, int]`, `statement_cache_stats() -> dict[str, int] | None`.
  - Awaitable methods (`TaskAwaitable` via `DB2_COMPLETION_DRAINER_ATTR`): `connect()`, `ping() -> bool`, `close()`, `cancel()`, `fetch_rows(sql, params=None)`, `fetch_dicts(sql, params=None)`, `fetch_value(sql, params=None)`, `execute_dml(sql, params=None)`, `execute(sql, parameters=None)`, `execute_many(sql, parameter_sets)`, `begin(isolation_level=None)`, `commit()`, `rollback()`, `savepoint(name)`, `rollback_to_savepoint(name)`, `release_savepoint(name)`, `select_to_arrow(sql, parameters=None) -> ArrowCursor`, `stream_arrow_batches(sql, parameters=None, batch_size=1024) -> list[ArrowCursor]`, `stream_lob(sql, parameters=None, column_index=0, chunk_size=None) -> AsyncDb2LobReader`.
  - Async context manager: `__aenter__`, `__aexit__`.
- `#[pyclass(module = "vertebra._db2")] pub struct AsyncDb2Pool`:
  - Properties: `min_size`, `max_size`, `size`, `idle_size`, `borrowed_size`, `closed`.
  - Awaitable methods: `acquire() -> AsyncDb2Client`, `release(client)`, `close()`, `fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`, `select_to_arrow`, `stream_arrow_batches`, `__aenter__`, `__aexit__`.
- `#[pyclass(module = "vertebra._db2")] pub struct AsyncDb2LobReader`:
  - Backed by a bounded `tokio::sync::mpsc::Receiver<Result<Vec<u8>, Db2Error>>` fed by the producer task owning the live `Db2RowReader` / `Db2LobReader<'reader, 'session>` (zero `unsafe` self-referential borrows).
  - Properties: `is_binary`, `total_length`, `closed`.
  - Awaitable methods: `read(size=None) -> bytes`, `close()`, `__aenter__`, `__aexit__`, plus `__aiter__` and `__anext__` (raising `StopAsyncIteration` at EOF).
- Register every query awaitable with a cancel callback that triggers `Db2CancelHandle::cancel()` when Python cancels the wrapping `asyncio.Task`.

## Edge Cases & Error Semantics

- **Distinct drainer attribute:** Must use `_vertebra_db2_completion_drainer` so `vertebra._db2` never collides with `vertebra._vertebra` or sibling extension `PyTypeObject` cast checks [^adr-004].
- **Worker panic isolation:** `spawn_rust_db_task_with_attr_and_cancel` translates any Tokio panic into canonical `TaskPanicError`.
- **Lease release on drop or cancel:** `Drop` and `close()` release attached `LeaseGuard` exactly once, even when an async task is cancelled before `close()`.
- **Closed guards:** Return `ready_err` with `InterfaceError` when invoked after `close()`.
- **Cross-extension `ArrowCursor` handoff:** Build `ArrowCursor` on the Python completion callback thread via `construct_py_arrow_cursor` and `wrap_shm_region_capsule`.

## Public-Seam Test Blueprint

Add inline `#[cfg(test)] mod tests`:
- `test_drainer_attr_is_unique_to_db2`.
- `test_async_client_repr_redacts_secrets`.
- `test_async_client_close_and_drop_releases_lease_once`.
- `test_async_client_rejects_empty_krb_token_in_constructor`.
- `test_async_lob_reader_tracks_closed_and_length_metadata`.

## Verification

Run targeted Rust tests once `t13` wires `src/lib.rs`:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 async_client::tests --quiet
```

## Acceptance Criteria

- All async client, pool, and LOB methods run off the Python event loop via `_vertebra_db2_completion_drainer`.
- Python task cancellation triggers the DRDA SQL interrupt hook.
- Secret redaction, lease release, and `ArrowCursor` capsule handoff match `sync_client.rs`.

## Notes & Discoveries

- Note: `t11` and `t12` are parallel; keep `build_config_from_kwargs` inside `config.rs` or a tiny private helper in each module so `t11` and `t12` have zero cross-file coupling.

[^py-async]: `src/rs/vertebra-db/src/py_async.rs` — Per-extension completion queue and cancel bridge.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Distinct event-loop drainer attribute invariant.
