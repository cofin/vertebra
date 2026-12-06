---
type: Task
id: "ch03-db2:t25"
chapter_id: ch03-db2
title: "Add SyncDb2Driver, SyncDb2Pool, and sync unit tests"
description: "Implement _sync.py inheriting _Db2DriverBase over typed native SyncDb2Client, lazy Arrow/LOB streams with pool-safe early drop, and the mode-parametrized test_driver.py harness."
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
  - "src/py/vertebra/db/adapters/db2/_base.py::_Db2DriverBase"
files:
  - src/py/vertebra/db/adapters/db2/_sync.py
tests:
  - src/py/tests/unit/db/adapters/db2/test_driver.py
estimated_loc: 260
plan_revision: 4
plan_commit: a75234db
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
updated_at: "2026-12-06T03:45:00Z"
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
  - id: cleanup-base
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t05-mssql-driver-base-and-typed-client.md
    title: "Shared _<Engine>DriverBase inheritance and typed native client rules"
tags:
  - db2
  - python
  - sync
  - adapter
---

# Add `SyncDb2Driver`, `SyncDb2Pool`, and sync unit tests

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/db2/_sync.py` with `SyncDb2Pool` and `SyncDb2Driver(_Db2DriverBase, SyncDatabaseDriver[Db2Config])`, plus `src/py/tests/unit/db/adapters/db2/test_driver.py` structured for `mode`-parametrized sync/async driver testing (`t26` adds `mode="async"` sequentially) [^sync-base] [^oracle-sync] [^cleanup-base]. Queries route through native single-call methods, and checkout leases attach through `CommonDriverMixin` [^adr-006].

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/oracle/_sync.py:53-115`
- `src/py/vertebra/db/driver/_sync.py:22-257`
- `src/py/vertebra/db/adapters/mssql/_sync.py:31-90`
- `src/py/vertebra/db/adapters/db2/_base.py::_Db2DriverBase`

## Symbol & Signature Contracts

- `__all__ = ("SyncDb2Driver", "SyncDb2Pool")` (sorted per `RUF022`).
- `SyncDb2Pool(config=None, *, native_pool=None, **overrides)` with properties `config`, `native_pool`, `min_size`, `max_size`, `size`, `idle_size`, `borrowed_size`, `closed`; methods `acquire(*, broker=None) -> SyncDb2Driver`, `release(driver)`, `close()`, context manager.
- `class SyncDb2Driver(_Db2DriverBase, SyncDatabaseDriver[Db2Config])` lists `_Db2DriverBase` first in its MRO, defines `__slots__ = ("_client", "_in_transaction", "_owns_pool", "_pool")`, and types `_client: SyncDb2Client | None` (call stub-declared methods directly; zero `hasattr`/`getattr` duck probes and zero `_ = kwargs` lines) [^cleanup-base].
- Lifecycle: `connect()`, `ping()`, `close()` (idempotent; returns pooled clients).
- `cursor(*, lazy_begin=False) -> SyncDb2Cursor`.
- Single-call overrides: `execute`, `execute_dml`, `execute_many`, `execute_with_description` (`fetch_rows`), `select` (`fetch_dicts`, or `fetch_rows` plus `hydrate_rows` for a `schema_type`), `select_value` (`fetch_value`).
- Transactions: `begin`, `commit`, `rollback`, `savepoint`, `rollback_to_savepoint`, `release_savepoint`, inherited `transaction()`.
- Arrow and LOBs: `select_to_arrow`, `stream_arrow_batches(*, batch_size=1024) -> Iterator[ArrowCursor]` (yielding lazily from native `SyncDb2ArrowStream` with `try ... finally: stream.close()`), `stream_lob(*, column_index=0) -> SyncDb2LobReader`.
- `cancel()` delegates directly to the native client; it raises `NotSupportedError` when the server gave no interrupt token.
- Enforce R5 module/class ordering, zero `PLC0415` function-scoped imports, zero `BLE001`/`S110`/`S112`, and clean Pyright unnecessary rules.

## Edge Cases & Error Semantics

- Methods after `close()` raise `InterfaceError`.
- `transaction()` rolls back on `BaseException` and resets `_in_transaction` in `finally`.
- The lease release callback runs once even when `close()` repeats or `connect()` fails partway.
- `close()` on a pooled driver returns the connection instead of closing the pool.
- Early break/drop of `stream_lob` or `stream_arrow_batches` closes the native stream and returns the pooled connection slot (`pool.borrowed_size == 0`) with zero slot leaks.

## Public-Seam Test Blueprint

In `src/py/tests/unit/db/adapters/db2/test_driver.py` (mode-parametrized harness starting with `mode="sync"`, fake native client for offline cases plus one extension-backed case):
- `test_driver_single_call_methods_delegate_and_hydrate`.
- `test_driver_cursor_and_arrow_stream_forward_parameters` (including early generator close closing the native stream).
- `test_driver_stream_lob_iterates_chunks_and_early_drop_returns_pool_slot`.
- `test_driver_transaction_rolls_back_on_base_exception`.
- `test_driver_close_releases_lease_once`.
- `test_driver_closed_raises_interface_error`.
- `test_pool_acquire_release_and_metrics`.
- `test_driver_mro_places_base_first`.
- `test_sync_extension_gil_used_false_across_threads` (imports `vertebra._db2`).

## Verification

Run after `t19` and `make dev-ext EXT=db2`:

```bash
make dev-ext EXT=db2
uv run --no-sync ruff check src/py/vertebra/db/adapters/db2/_sync.py src/py/tests/unit/db/adapters/db2/test_driver.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/db2/test_driver.py -q --tb=short
```

## Acceptance Criteria

- `SyncDb2Driver` inherits `_Db2DriverBase` first, types `_client: SyncDb2Client | None`, and uses native single-call methods and `SyncDb2Cursor`.
- Early `stream_lob` and `stream_arrow_batches` drops return pool slots cleanly.
- Leases attach on connect and release once.

## Notes & Discoveries

- `t26` depends on `t25` so both extend `src/py/tests/unit/db/adapters/db2/test_driver.py` without concurrent file edits.

[^sync-base]: `src/py/vertebra/db/driver/_sync.py` — SyncDatabaseDriver base execution contract.
[^oracle-sync]: `src/py/vertebra/db/adapters/oracle/_sync.py` — Reference SyncOraclePool wrapper and single-call dispatch.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor, single runner, and connection-scoped lease rules.
[^cleanup-base]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t05-mssql-driver-base-and-typed-client.md` — Shared `_<Engine>DriverBase` inheritance and typed native client rules.
