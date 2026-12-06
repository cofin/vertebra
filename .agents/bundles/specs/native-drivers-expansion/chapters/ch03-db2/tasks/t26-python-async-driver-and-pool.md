---
type: Task
id: "ch03-db2:t26"
chapter_id: ch03-db2
title: "Add AsyncDb2Driver, AsyncDb2Pool, and async unit tests"
description: "Implement _async.py with AsyncDb2Pool, AsyncDb2Driver, shielded rollback on BaseException, single-call dispatch, and AnyIO tests."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t19"
  - "ch03-db2:t24"
read_set:
  - "src/py/vertebra/db/adapters/mssql/_async.py:1-90"
  - "src/py/vertebra/db/adapters/oracle/_async.py:50-110"
files:
  - src/py/vertebra/db/adapters/db2/_async.py
tests:
  - src/py/tests/unit/db/test_db2_async_driver.py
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
  - id: drivers-chapter
    resource: .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
    title: "Shielded rollback on BaseException and single-call async rules"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native cursor, single runner, and connection-scoped lease rules"
tags:
  - db2
  - python
  - async
  - adapter
---

# Add `AsyncDb2Driver`, `AsyncDb2Pool`, and async unit tests

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/db2/_async.py` with `AsyncDb2Pool` and `AsyncDb2Driver(AsyncDatabaseDriver[Db2Config])`, plus `@pytest.mark.anyio` tests in `test_db2_async_driver.py` [^drivers-chapter] [^adr-006]. Rollback runs inside `anyio.CancelScope(shield=True)` on any `BaseException`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mssql/_async.py:1-90`
- `src/py/vertebra/db/adapters/oracle/_async.py:50-110`

## Symbol & Signature Contracts

- `__all__ = ("AsyncDb2Driver", "AsyncDb2Pool")`.
- `AsyncDb2Pool` mirrors `SyncDb2Pool` with `async def acquire`, `release`, `close`, `__aenter__`, `__aexit__`.
- `AsyncDb2Driver`: same slots, constructor, and properties as `SyncDb2Driver`; `async def connect`, `ping`, `close`; `cursor(*, lazy_begin=False) -> AsyncDb2Cursor`; async single-call overrides; async transactions with `@asynccontextmanager transaction()` shielding `await self.rollback()`; `select_to_arrow`, `stream_arrow_batches -> AsyncIterator[ArrowCursor]`, `stream_lob`.
- `cancel()` is synchronous; it delegates to the native client, which spawns the interrupt on the DB runtime.
- `token_provider` passes straight to the native client, which calls it per connect; the driver does not resolve tokens itself.

## Edge Cases & Error Semantics

- Error handlers catch `Exception` only, so `CancelledError`, `KeyboardInterrupt`, and `SystemExit` propagate.
- Methods after `await close()` raise `InterfaceError`.
- `await close()` is idempotent and releases the lease once inside a shielded scope.

## Public-Seam Test Blueprint

- `test_async_driver_single_call_methods_and_schema_hydration`.
- `test_async_driver_cursor_and_arrow_batch_streaming`.
- `test_async_driver_stream_lob_async_iteration`.
- `test_async_driver_transaction_rollback_shielded_on_cancellation`.
- `test_async_driver_close_releases_lease_once`.
- `test_async_driver_closed_raises_interface_error`.
- `test_async_pool_acquire_release_and_context_manager`.

## Verification

Run after `t19` and `make dev-ext EXT=db2`:

```bash
make dev-ext EXT=db2
uv run --no-sync ruff check src/py/vertebra/db/adapters/db2/_async.py src/py/tests/unit/db/test_db2_async_driver.py
uv run --no-sync pytest src/py/tests/unit/db/test_db2_async_driver.py -q --tb=short
```

## Acceptance Criteria

- The async driver uses native single-call methods and `AsyncDb2Cursor` without blocking the loop.
- Cancellation rolls back under a shielded scope and releases the lease.

[^drivers-chapter]: `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` — Shielded rollback on BaseException and single-call async rules.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor, single runner, and connection-scoped lease rules.
