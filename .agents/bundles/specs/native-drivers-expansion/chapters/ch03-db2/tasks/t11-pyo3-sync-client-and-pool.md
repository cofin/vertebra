---
type: Task
id: "ch03-db2:t11"
chapter_id: ch03-db2
title: "Implement PyO3 SyncDb2Client, SyncDb2Pool, and SyncDb2LobReader"
description: "Expose synchronous PyO3 client, pool, and progressive LOB reader with single-call methods, broker leases, and ShmCapsule Arrow handoff."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t08"
  - "ch03-db2:t10"
read_set:
  - "src/rs/vertebra-mssql/src/lib.rs:51-67"
  - "src/py/vertebra/_mssql.pyi:27-124"
  - "src/rs/vertebra-db/src/py_async.rs:60-65"
files:
  - src/rs/vertebra-db2/src/sync_client.rs
tests: []
estimated_loc: 235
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
  - id: mssql-lib
    resource: src/rs/vertebra-mssql/src/lib.rs
    title: "Reference run_sync_with_completion_queue GIL detach helper"
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "ShmCapsule ArrowCursor handoff contract"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Single-call methods and LeaseGuard release rules"
tags:
  - db2
  - rust
  - pyo3
  - sync
---

# Implement PyO3 `SyncDb2Client`, `SyncDb2Pool`, and `SyncDb2LobReader`

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/sync_client.rs` exposing `SyncDb2Client`, `SyncDb2Pool`, and `SyncDb2LobReader` to Python [^mssql-lib] [^adr-004] [^adr-006]. Every blocking DRDA call releases the GIL via `py.detach` and signals completion through `SyncCompletionQueue`. Include inline `#[cfg(test)] mod tests`. Async PyO3 classes belong in `t12`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/lib.rs:51-67`
- `src/py/vertebra/_mssql.pyi:27-124`
- `src/rs/vertebra-db/src/py_async.rs:60-65`

## Symbol & Signature Contracts

- Shared helper `pub(crate) fn run_sync<F, T>(py: Python<'_>, fut: F) -> T` using `py.detach` + `SyncCompletionQueue` on `db_runtime_handle()`.
- Shared config builder `pub(crate) fn build_config_from_kwargs(...) -> Result<Db2ClientConfig, Db2Error>` accepting `dsn`, `host`, `port`, `database`, `user`, `password`, `application_name`, `current_schema`, `security`, `secmec`, `tls_enabled`, `tls_profile`, `trust_server_certificate`, `ca_pem`, `server_name`, `krb_token`, `krb_principal`, `connect_timeout_ms`, `query_timeout_ms`, `pool_min_size`, `pool_max_size`, `statement_cache_capacity`, `fetch_batch_size`, `lob_chunk_size`.
- `#[pyclass(module = "vertebra._db2")] pub struct SyncDb2Client`:
  - Read-only properties: `dsn`, `host`, `port`, `database`, `application_name`, `security`, `tls_enabled`, `tls_profile`, `in_transaction`, `closed`.
  - Redacted `__repr__` omitting password and `krb_token`.
  - Lifecycle: `connect()`, `ping() -> bool`, `close()`, `attach_lease(release)`, `release_lease()`, `cancel()`.
  - Cursor & single-call methods (all delegating to `Db2StatementRunner`): `cursor(lazy_begin=False) -> SyncDb2Cursor`, `fetch_rows(sql, params=None) -> tuple[list[tuple[...]], tuple[str, ...]]`, `fetch_dicts(sql, params=None) -> list[dict[str, Any]]`, `fetch_value(sql, params=None) -> Any`, `execute_dml(sql, params=None) -> tuple[int, int | None]`, `execute(sql, parameters=None) -> int`, `execute_many(sql, parameter_sets) -> int`.
  - Transactions: `begin(isolation_level=None)`, `commit()`, `rollback()`, `savepoint(name)`, `rollback_to_savepoint(name)`, `release_savepoint(name)`.
  - Streaming Arrow & LOBs: `select_to_arrow(sql, parameters=None) -> ArrowCursor`, `stream_arrow_batches(sql, parameters=None, batch_size=1024) -> list[ArrowCursor]`, `stream_lob(sql, parameters=None, column_index=0, chunk_size=None) -> SyncDb2LobReader`.
  - Stats: `lease_stats() -> dict[str, int]`, `statement_cache_stats() -> dict[str, int] | None`.
  - Context manager: `__enter__`, `__exit__`.
- `#[pyclass(module = "vertebra._db2")] pub struct SyncDb2Pool`:
  - Properties: `min_size`, `max_size`, `size`, `idle_size`, `borrowed_size`, `closed`.
  - Methods: `acquire() -> SyncDb2Client`, `release(client)`, `close()`, `fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`, `select_to_arrow`, `stream_arrow_batches`, `__enter__`, `__exit__`.
- `#[pyclass(module = "vertebra._db2")] pub struct SyncDb2LobReader`:
  - Backed by a bounded `tokio::sync::mpsc::Receiver<Result<Vec<u8>, Db2Error>>` fed by the producer task owning the live `Db2RowReader` / `Db2LobReader<'reader, 'session>` (zero `unsafe` self-referential borrows).
  - Properties: `is_binary`, `total_length`, `closed`.
  - Methods: `read(size=None) -> bytes`, `close()`, `__iter__`, `__next__`, `__enter__`, `__exit__`.
- `Drop` on `SyncDb2Client` releases any attached `LeaseGuard` callback cleanly.
- Arrow handoff calls `construct_py_arrow_cursor` with `wrap_shm_region_capsule` so producer cleanup runs on `ArrowCursor` release or drop [^adr-004].

## Edge Cases & Error Semantics

- Calling query methods on a closed `SyncDb2Client` or `SyncDb2Pool` raises `InterfaceError`.
- Calling `close()` or `release_lease()` multiple times is idempotent and never invokes the Python lease release callback twice.
- `SyncDb2LobReader.read(size)` returns `b""` at EOF and rejects `size <= 0` with `InterfaceError`.
- `fetch_value` raises canonical `NotFoundError` when zero rows return.
- If `krb_token` is passed as `bytes` or `bytearray`, extract under `with_critical_section` for free-threaded safety and reject empty bytes before returning from `__new__`.

## Public-Seam Test Blueprint

Add inline `#[cfg(test)] mod tests`:
- `test_build_config_kwargs_overrides_dsn_and_enforces_fail_closed_krb`.
- `test_sync_client_repr_redacts_password_and_token`.
- `test_sync_client_close_and_drop_releases_lease_once`.
- `test_sync_lob_reader_chunking_eof_and_close`.
- `test_sync_pool_metrics_and_closed_guard`.

## Verification

Run targeted Rust tests once `t13` wires `src/lib.rs`:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 sync_client::tests --quiet
```

## Acceptance Criteria

- `SyncDb2Client`, `SyncDb2Pool`, and `SyncDb2LobReader` expose all single-call, cursor, transaction, Arrow `ShmCapsule`, and progressive LOB methods.
- Every blocking operation releases the Python GIL.
- Attached checkout leases release exactly once on `close()`, error, or `Drop`.

## Notes & Discoveries

- Keep keyword-override config validation delegated to `Db2ClientConfig::validate` in `config.rs` so `t11` and `t12` build independently in parallel.

[^mssql-lib]: `src/rs/vertebra-mssql/src/lib.rs` — Reference `SyncCompletionQueue` GIL-detach helper.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — `ShmCapsule` ownership callback handoff.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Single-call methods and checkout lease guard rules.
