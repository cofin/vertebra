---
type: Task
id: "ch03-db2:t26"
chapter_id: ch03-db2
title: "Add AsyncDb2Driver, AsyncDb2Pool, and async unit tests"
description: "Implement _async.py inheriting _Db2DriverBase over typed native AsyncDb2Client with shielded rollback, pool-safe early stream drop, and async parametrization in test_driver.py."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t19"
  - "ch03-db2:t24"
  - "ch03-db2:t25"
read_set:
  - "src/py/vertebra/db/adapters/mssql/_async.py:1-90"
  - "src/py/vertebra/db/adapters/oracle/_async.py:50-110"
  - "src/py/vertebra/db/adapters/db2/_base.py::_Db2DriverBase"
  - "src/py/tests/unit/db/adapters/db2/test_driver.py"
files:
  - src/py/vertebra/db/adapters/db2/_async.py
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
  - id: drivers-chapter
    resource: .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
    title: "Shielded rollback on BaseException and single-call async rules"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native cursor, single runner, and connection-scoped lease rules"
  - id: cleanup-base
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t05-mssql-driver-base-and-typed-client.md
    title: "Shared _<Engine>DriverBase inheritance and typed native client rules"
tags:
  - db2
  - python
  - async
  - adapter
---

# Add `AsyncDb2Driver`, `AsyncDb2Pool`, and async unit tests

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/db2/_async.py` with `AsyncDb2Pool` and `AsyncDb2Driver(_Db2DriverBase, AsyncDatabaseDriver[Db2Config])`, and extend `src/py/tests/unit/db/adapters/db2/test_driver.py` to parametrize tests across `mode=("sync", "async")` with `@pytest.mark.anyio` [^drivers-chapter] [^adr-006] [^cleanup-base]. Rollback runs inside `anyio.CancelScope(shield=True)` on any `BaseException` and re-raises.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mssql/_async.py:1-90`
- `src/py/vertebra/db/adapters/oracle/_async.py:50-110`
- `src/py/vertebra/db/adapters/db2/_base.py::_Db2DriverBase`
- `src/py/tests/unit/db/adapters/db2/test_driver.py`

## Symbol & Signature Contracts

- `__all__ = ("AsyncDb2Driver", "AsyncDb2Pool")` (sorted per `RUF022`).
- `AsyncDb2Pool` mirrors `SyncDb2Pool` with `async def acquire`, `release`, `close`, `__aenter__`, `__aexit__`.
- `class AsyncDb2Driver(_Db2DriverBase, AsyncDatabaseDriver[Db2Config])` lists `_Db2DriverBase` first in its MRO, types `_client: AsyncDb2Client | None` (zero duck probes on stub-declared methods and zero `_ = kwargs` lines), and exposes `async def connect`, `ping`, `close`; `cursor(*, lazy_begin=False) -> AsyncDb2Cursor`; async single-call overrides; async transactions with `@asynccontextmanager transaction()` shielding `await self.rollback()` on `BaseException`; `select_to_arrow`, `stream_arrow_batches -> AsyncIterator[ArrowCursor]` (yielding lazily from native `AsyncDb2ArrowStream` with shielded `await stream.close()` in `finally`), and `stream_lob -> AsyncDb2LobReader`.
- `cancel()` is synchronous; it delegates directly to the native client, which spawns the interrupt on the DB runtime.
- `token_provider` passes straight to the native client, which calls it per connect; the driver does not resolve tokens itself.
- Enforce R5 module/class ordering, zero `PLC0415` function-scoped imports, zero `BLE001`/`S110`/`S112` swallowed-error blocks, and clean Pyright unnecessary rules.

## Edge Cases & Error Semantics

- Cleanup paths catch `BaseException`, run shielded rollback or close, and always re-raise so `CancelledError`, `KeyboardInterrupt`, and `SystemExit` propagate untouched. Never swallow errors with bare `except Exception`.
- Methods after `await close()` raise `InterfaceError`.
- `await close()` is idempotent and releases the lease once inside a shielded scope.
- Early exit, cancellation, or drop of `stream_lob` or `stream_arrow_batches` closes the native stream cleanly and returns pool slots (`pool.borrowed_size == 0`).

## Public-Seam Test Blueprint

Extend `src/py/tests/unit/db/adapters/db2/test_driver.py` (`mode=("sync", "async")` parametrization plus async-specific shielded cancellation coverage):
- `test_driver_single_call_methods_delegate_and_hydrate` (`sync` + `async`).
- `test_driver_cursor_and_arrow_stream_forward_parameters` (`sync` + `async`, including early async generator `aclose()`).
- `test_driver_stream_lob_iterates_chunks_and_early_drop_returns_pool_slot` (`sync` + `async`).
- `test_async_driver_transaction_rollback_shielded_on_cancellation`.
- `test_driver_close_releases_lease_once` (`sync` + `async`).
- `test_driver_closed_raises_interface_error` (`sync` + `async`).
- `test_pool_acquire_release_and_metrics` (`sync` + `async`).
- `test_driver_mro_places_base_first` (`sync` + `async`).

## Verification

Run after `t19`, `t25`, and `make dev-ext EXT=db2`:

```bash
make dev-ext EXT=db2
uv run --no-sync ruff check src/py/vertebra/db/adapters/db2/_async.py src/py/tests/unit/db/adapters/db2/test_driver.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/db2/test_driver.py -q --tb=short
```

## Acceptance Criteria

- `AsyncDb2Driver` inherits `_Db2DriverBase` first, types `_client: AsyncDb2Client | None`, and uses native single-call methods and `AsyncDb2Cursor` without blocking the loop.
- Cancellation rolls back under a shielded scope, releases the lease, and returns pool slots on early `stream_lob` / `stream_arrow_batches` exit.

## Notes & Discoveries

- Keeping both modes parametrized in `adapters/db2/test_driver.py` enforces parity across sync and async drivers while following the post-cleanup `ch10-tests-data` layout.

[^drivers-chapter]: `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` — Shielded rollback on BaseException and single-call async rules.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor, single runner, and connection-scoped lease rules.
[^cleanup-base]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t05-mssql-driver-base-and-typed-client.md` — Shared `_<Engine>DriverBase` inheritance and typed native client rules.
