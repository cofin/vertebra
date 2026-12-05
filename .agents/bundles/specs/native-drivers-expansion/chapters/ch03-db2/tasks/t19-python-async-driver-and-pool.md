---
type: Task
id: "ch03-db2:t19"
chapter_id: ch03-db2
title: "Add AsyncDb2Driver, AsyncDb2Pool, and async unit tests"
description: "Implement _async.py with AsyncDb2Pool, AsyncDb2Driver, shielded rollback on BaseException, single-call dispatch, and AnyIO unit tests."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t17"
read_set:
  - "src/py/vertebra/db/adapters/mssql/_async.py:1-90"
  - "src/py/vertebra/db/adapters/oracle/_async.py:50-110"
files:
  - src/py/vertebra/db/adapters/db2/_async.py
tests:
  - src/py/tests/unit/db/test_db2_async_driver.py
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
  - id: drivers-chapter
    resource: .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
    title: "Shielded rollback on BaseException and single-call async rules"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native cursor and checkout broker lease contract"
tags:
  - db2
  - python
  - async
  - adapter
---

# Add `AsyncDb2Driver`, `AsyncDb2Pool`, and async unit tests

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/db2/_async.py` defining `AsyncDb2Pool` and `AsyncDb2Driver(AsyncDatabaseDriver[Db2Config])`, paired with `@pytest.mark.anyio` unit tests in `src/py/tests/unit/db/test_db2_async_driver.py` [^drivers-chapter] [^adr-006]. Ensure transaction rollback runs inside `anyio.CancelScope(shield=True)` on any `BaseException` (including `asyncio.CancelledError`). Use PEP 585/604 typing, Google docstrings, and zero inline `#` comments.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mssql/_async.py:1-90`
- `src/py/vertebra/db/adapters/oracle/_async.py:50-110`

## Symbol & Signature Contracts

- `__all__ = ("AsyncDb2Driver", "AsyncDb2Pool")`.
- `class AsyncDb2Pool`:
  - `__init__(self, config: Db2Config | str | None = None, *, native_pool: Any | None = None, **overrides: Any) -> None`.
  - Properties: `config`, `native_pool`, `min_size`, `max_size`, `size`, `idle_size`, `borrowed_size`, `closed`.
  - Async methods: `async def acquire(self, *, broker: Any = None) -> AsyncDb2Driver`, `async def release(self, driver: AsyncDb2Driver) -> None`, `async def close(self) -> None`, `__aenter__`, `__aexit__`.
- `class AsyncDb2Driver(AsyncDatabaseDriver[Db2Config])`:
  - `dialect: ClassVar[str] = "db2"`, `dialect_tag: ClassVar[int] = DB2_DIALECT_TAG`.
  - `__slots__ = ("_client", "_in_transaction", "_owns_pool", "_pool")`.
  - `__init__(self, config: Db2Config | str | None = None, *, broker: Any = None, client: AsyncDb2Client | Any | None = None, pool: AsyncDb2Pool | None = None, **overrides: Any) -> None`.
  - Properties: `in_transaction -> bool`, `native_client -> Any`.
  - Lifecycle: `async def connect(self) -> Self` (resolves async `token_provider` via `resolve_krb_token_async()` before opening native client when needed and attaches checkout broker lease), `async def ping(self) -> bool`, `async def close(self) -> None`.
  - Cursor: `def cursor(self, *, lazy_begin: bool = False) -> AsyncDb2Cursor`.
  - Single-call async overrides: `execute`, `execute_dml`, `execute_many`, `execute_with_description`, `select`, `select_value`.
  - Transactions: `begin(isolation_level=None)`, `commit()`, `rollback()`, `savepoint(name)`, `rollback_to_savepoint(name)`, `release_savepoint(name)`, and `@asynccontextmanager async def transaction(self) -> AsyncIterator[Self]` shielding `await self.rollback()` inside `with anyio.CancelScope(shield=True):`.
  - Streaming Arrow & LOBs: `async def select_to_arrow(sql, parameters=None, **kwargs) -> ArrowCursor`, `async def stream_arrow_batches(sql, parameters=None, *, batch_size=1024, **kwargs) -> AsyncIterator[ArrowCursor]`, `async def stream_lob(sql, parameters=None, *, column_index=0, chunk_size=None) -> Any`.
  - Cancel: `async def cancel(self) -> None`.

## Edge Cases & Error Semantics

- Operational error handlers catch `Exception` only, preserving `asyncio.CancelledError`, `KeyboardInterrupt`, and `SystemExit`.
- Transaction rollback handles `BaseException` inside `anyio.CancelScope(shield=True)` so task cancellation rolls back cleanly before re-raising [^drivers-chapter].
- Calling any query or transaction method after `await close()` raises `InterfaceError`.
- `await close()` is idempotent and releases the broker checkout lease once inside a shielded scope so cancellation during teardown does not leak the lease.
- If `config.token_provider` is an async callable, instantiate the native client lazily on `await connect()` rather than blocking inside `__init__`.

## Public-Seam Test Blueprint

In `src/py/tests/unit/db/test_db2_async_driver.py` (all async tests marked `@pytest.mark.anyio`, no `pytest-asyncio`):
- `test_async_driver_single_call_methods_and_schema_hydration`.
- `test_async_driver_cursor_and_arrow_batch_streaming`.
- `test_async_driver_stream_lob_async_iteration`.
- `test_async_driver_transaction_rollback_shielded_on_cancellation`.
- `test_async_driver_resolves_async_krb_token_provider_on_connect`.
- `test_async_driver_close_idempotent_and_releases_broker_lease_once`.
- `test_async_driver_closed_raises_interface_error`.
- `test_async_pool_acquire_release_and_context_manager`.

## Verification

Run Ruff and targeted async unit tests (run pytest after `t21` and `make dev-ext EXT=db2`):

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/db2/_async.py src/py/tests/unit/db/test_db2_async_driver.py
uv run --no-sync pytest src/py/tests/unit/db/test_db2_async_driver.py -q --tb=short
```

## Acceptance Criteria

- `AsyncDb2Driver` uses single-call native methods, native `AsyncDb2Cursor`, and async `token_provider` resolution without blocking the event loop.
- Task cancellation rolls back open transactions under `anyio.CancelScope(shield=True)` and releases checkout broker leases.
- All async tests run under AnyIO (`asyncio` backend).

## Notes & Discoveries

- Note: do not use `pytest_asyncio`; `src/py/tests/conftest.py` enforces AnyIO across the test suite.

[^drivers-chapter]: `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` — Rollback shielding and single-call async contract.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor and checkout broker lease contract.
