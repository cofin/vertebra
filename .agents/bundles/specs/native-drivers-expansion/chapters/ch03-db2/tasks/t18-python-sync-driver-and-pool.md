---
type: Task
id: "ch03-db2:t18"
chapter_id: ch03-db2
title: "Add SyncDb2Driver, SyncDb2Pool, and sync unit tests"
description: "Implement _sync.py with SyncDb2Pool and SyncDb2Driver calling single-call native methods, checkout leases, ArrowCursor, and LOB streaming."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t17"
read_set:
  - "src/py/vertebra/db/adapters/oracle/_sync.py:53-115"
  - "src/py/vertebra/db/driver/_sync.py:22-257"
  - "src/py/vertebra/db/adapters/mssql/_sync.py:31-90"
files:
  - src/py/vertebra/db/adapters/db2/_sync.py
tests:
  - src/py/tests/unit/db/test_db2_sync_driver.py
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
  - id: sync-base
    resource: src/py/vertebra/db/driver/_sync.py
    title: "SyncDatabaseDriver base execution contract"
  - id: oracle-sync
    resource: src/py/vertebra/db/adapters/oracle/_sync.py
    title: "Reference SyncOraclePool wrapper and single-call dispatch"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native cursor, single-call methods, and checkout broker leases"
tags:
  - db2
  - python
  - sync
  - adapter
---

# Add `SyncDb2Driver`, `SyncDb2Pool`, and sync unit tests

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/db2/_sync.py` defining `SyncDb2Pool` and `SyncDb2Driver(SyncDatabaseDriver[Db2Config])`, paired with unit tests in `src/py/tests/unit/db/test_db2_sync_driver.py` [^sync-base] [^oracle-sync]. Route query methods through the extension's single-call methods (`fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`) and attach checkout broker leases via `CommonDriverMixin` [^adr-006]. Follow PEP 585/604 typing, Google docstrings, and zero inline `#` comments.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/oracle/_sync.py:53-115`
- `src/py/vertebra/db/driver/_sync.py:22-257`
- `src/py/vertebra/db/adapters/mssql/_sync.py:31-90`

## Symbol & Signature Contracts

- `__all__ = ("SyncDb2Driver", "SyncDb2Pool")`.
- `class SyncDb2Pool`:
  - `__init__(self, config: Db2Config | str | None = None, *, native_pool: Any | None = None, **overrides: Any) -> None`.
  - Properties: `config`, `native_pool`, `min_size`, `max_size`, `size`, `idle_size`, `borrowed_size`, `closed`.
  - Methods: `acquire(*, broker: Any = None) -> SyncDb2Driver` (checks out a native client and wraps it with checkout broker lease), `release(driver: SyncDb2Driver) -> None`, `close() -> None`, `__enter__`, `__exit__`.
- `class SyncDb2Driver(SyncDatabaseDriver[Db2Config])`:
  - `dialect: ClassVar[str] = "db2"`, `dialect_tag: ClassVar[int] = DB2_DIALECT_TAG`.
  - `__slots__ = ("_client", "_in_transaction", "_owns_pool", "_pool")`.
  - `__init__(self, config: Db2Config | str | None = None, *, broker: Any = None, client: SyncDb2Client | Any | None = None, pool: SyncDb2Pool | None = None, **overrides: Any) -> None`.
  - Properties: `in_transaction -> bool`, `native_client -> Any`.
  - Lifecycle: `connect() -> Self` (attaches checkout broker lease via `_attach_checkout_lease`), `ping() -> bool`, `close() -> None` (idempotent; releases lease and returns client to `_pool` if pooled or closes client).
  - Cursor: `cursor(*, lazy_begin: bool = False) -> SyncDb2Cursor`.
  - Single-call query overrides delegating straight to native extension without Python wrapper cursors:
    - `execute(sql, parameters=None, **kwargs) -> int` (via `execute_dml`).
    - `execute_dml(sql, parameters=None, **kwargs) -> tuple[int, Any]`.
    - `execute_many(sql, parameter_sets, **kwargs) -> int`.
    - `execute_with_description(sql, parameters=None, **kwargs) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]` (via `fetch_rows`).
    - `select(sql, parameters=None, *, schema_type=None, **kwargs) -> list[Any]` (`fetch_dicts` when `schema_type is None` or `schema_type is dict`, else `fetch_rows` + `hydrate_rows`).
    - `select_value(sql, parameters=None, *, value_type=None, **kwargs) -> Any` (via `fetch_value` + optional `to_value_type`).
  - Transactions: `begin(isolation_level=None)`, `commit()`, `rollback()`, `savepoint(name)`, `rollback_to_savepoint(name)`, `release_savepoint(name)`, plus inherited `transaction()` rolling back on `BaseException`.
  - Arrow & LOBs: `select_to_arrow(sql, parameters=None, **kwargs) -> ArrowCursor`, `stream_arrow_batches(sql, parameters=None, *, batch_size=1024, **kwargs) -> Iterator[ArrowCursor]`, `stream_lob(sql, parameters=None, *, column_index=0, chunk_size=None) -> Any`.
  - Cancel: `cancel() -> None`.

## Edge Cases & Error Semantics

- Raise `InterfaceError` when any query or transaction method is called after `close()`.
- `transaction()` rolls back on `BaseException` (including `KeyboardInterrupt`) and restores `_in_transaction = False` in `finally`.
- Broker lease acquisition stays best-effort per ADR-006; a release callback runs once even if `close()` is invoked repeatedly or `connect()` raises partway through.
- `close()` on a driver borrowed from `SyncDb2Pool` releases its connection back to the pool rather than closing the pool itself.

## Public-Seam Test Blueprint

In `src/py/tests/unit/db/test_db2_sync_driver.py` (using a clean fake native client stand-in for offline tests, plus threaded `GIL_USED is False` check when `vertebra._db2` is built):
- `test_sync_driver_single_call_methods_delegate_and_hydrate_schema_type`.
- `test_sync_driver_cursor_and_arrow_stream_forward_parameters`.
- `test_sync_driver_stream_lob_iterates_chunks`.
- `test_sync_driver_transaction_commits_and_rolls_back_on_base_exception`.
- `test_sync_driver_close_is_idempotent_and_releases_broker_lease_once`.
- `test_sync_driver_closed_raises_interface_error`.
- `test_sync_pool_acquire_release_and_metrics`.
- `test_sync_extension_exposes_gil_used_false_across_threads` (imports `vertebra._db2` and spawns worker threads).

## Verification

Run Ruff and targeted sync unit tests (run pytest after `t21` and `make dev-ext EXT=db2`):

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/db2/_sync.py src/py/tests/unit/db/test_db2_sync_driver.py
uv run --no-sync pytest src/py/tests/unit/db/test_db2_sync_driver.py -q --tb=short
```

## Acceptance Criteria

- `SyncDb2Driver` routes query operations through native single-call methods and exposes native `SyncDb2Cursor`.
- Checkout broker leases attach on connect and release once on close or error.
- `SyncDb2Pool` manages `acquire`/`release` cleanly without leaking connections.

## Notes & Discoveries

- Note: do not use `class Test*` or inline `#` comments inside test files.

[^sync-base]: `src/py/vertebra/db/driver/_sync.py` — Base synchronous driver interface.
[^oracle-sync]: `src/py/vertebra/db/adapters/oracle/_sync.py` — Reference pool wrapper and single-call routing.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Single-call and broker lease contracts.
