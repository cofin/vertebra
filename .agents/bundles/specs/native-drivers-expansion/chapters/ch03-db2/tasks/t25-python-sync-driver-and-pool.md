---
type: Task
id: "ch03-db2:t25"
chapter_id: ch03-db2
title: "Add SyncDb2Driver, SyncDb2Pool, and sync unit tests"
description: "Implement _sync.py with SyncDb2Pool and SyncDb2Driver over native single-call methods, checkout leases, ArrowCursor, cancel, and LOB streaming."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t19"
  - "ch03-db2:t24"
read_set:
  - "src/py/vertebra/db/adapters/oracle/_sync.py:53-115"
  - "src/py/vertebra/db/driver/_sync.py:22-257"
  - "src/py/vertebra/db/adapters/mssql/_sync.py:31-90"
files:
  - src/py/vertebra/db/adapters/db2/_sync.py
tests:
  - src/py/tests/unit/db/test_db2_sync_driver.py
estimated_loc: 270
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
  - id: sync-base
    resource: src/py/vertebra/db/driver/_sync.py
    title: "SyncDatabaseDriver base execution contract"
  - id: oracle-sync
    resource: src/py/vertebra/db/adapters/oracle/_sync.py
    title: "Reference SyncOraclePool wrapper and single-call dispatch"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native cursor, single runner, and connection-scoped lease rules"
tags:
  - db2
  - python
  - sync
  - adapter
---

# Add `SyncDb2Driver`, `SyncDb2Pool`, and sync unit tests

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/db2/_sync.py` with `SyncDb2Pool` and `SyncDb2Driver(SyncDatabaseDriver[Db2Config])`, plus `test_db2_sync_driver.py` [^sync-base] [^oracle-sync]. Queries route through native single-call methods, and checkout leases attach through `CommonDriverMixin` [^adr-006].

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/oracle/_sync.py:53-115`
- `src/py/vertebra/db/driver/_sync.py:22-257`
- `src/py/vertebra/db/adapters/mssql/_sync.py:31-90`

## Symbol & Signature Contracts

- `__all__ = ("SyncDb2Driver", "SyncDb2Pool")`.
- `SyncDb2Pool(config=None, *, native_pool=None, **overrides)` with properties `config`, `native_pool`, `min_size`, `max_size`, `size`, `idle_size`, `borrowed_size`, `closed`; methods `acquire(*, broker=None) -> SyncDb2Driver`, `release(driver)`, `close()`, context manager.
- `SyncDb2Driver`: `dialect = "db2"`, `dialect_tag = DB2_DIALECT_TAG`, `__slots__ = ("_client", "_in_transaction", "_owns_pool", "_pool")`; `__init__(config=None, *, broker=None, client=None, pool=None, **overrides)`.
- Lifecycle: `connect()`, `ping()`, `close()` (idempotent; returns pooled clients).
- `cursor(*, lazy_begin=False) -> SyncDb2Cursor`.
- Single-call overrides: `execute`, `execute_dml`, `execute_many`, `execute_with_description` (`fetch_rows`), `select` (`fetch_dicts`, or `fetch_rows` plus `hydrate_rows` for a `schema_type`), `select_value` (`fetch_value`).
- Transactions: `begin`, `commit`, `rollback`, `savepoint`, `rollback_to_savepoint`, `release_savepoint`, inherited `transaction()`.
- Arrow and LOBs: `select_to_arrow`, `stream_arrow_batches(*, batch_size=1024) -> Iterator[ArrowCursor]`, `stream_lob(*, column_index=0)`.
- `cancel()` delegates to the native client; it raises `NotSupportedError` when the server gave no interrupt token.

## Edge Cases & Error Semantics

- Methods after `close()` raise `InterfaceError`.
- `transaction()` rolls back on `BaseException` and resets `_in_transaction` in `finally`.
- The lease release callback runs once even when `close()` repeats or `connect()` fails partway.
- `close()` on a pooled driver returns the connection instead of closing the pool.

## Public-Seam Test Blueprint

Fake native client for offline cases, plus one extension-backed case:
- `test_sync_driver_single_call_methods_delegate_and_hydrate`.
- `test_sync_driver_cursor_and_arrow_stream_forward_parameters`.
- `test_sync_driver_stream_lob_iterates_chunks`.
- `test_sync_driver_transaction_rolls_back_on_base_exception`.
- `test_sync_driver_close_releases_lease_once`.
- `test_sync_driver_closed_raises_interface_error`.
- `test_sync_pool_acquire_release_and_metrics`.
- `test_sync_extension_gil_used_false_across_threads` (imports `vertebra._db2`).

## Verification

Run after `t19` and `make dev-ext EXT=db2`:

```bash
make dev-ext EXT=db2
uv run --no-sync ruff check src/py/vertebra/db/adapters/db2/_sync.py src/py/tests/unit/db/test_db2_sync_driver.py
uv run --no-sync pytest src/py/tests/unit/db/test_db2_sync_driver.py -q --tb=short
```

## Acceptance Criteria

- Queries use native single-call methods and native `SyncDb2Cursor`.
- Leases attach on connect and release once.

[^sync-base]: `src/py/vertebra/db/driver/_sync.py` — SyncDatabaseDriver base execution contract.
[^oracle-sync]: `src/py/vertebra/db/adapters/oracle/_sync.py` — Reference SyncOraclePool wrapper and single-call dispatch.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor, single runner, and connection-scoped lease rules.
