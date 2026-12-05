---
type: Task
id: "ch04-sybase:t20"
chapter_id: ch04-sybase
title: "Implement AsyncSybaseDriver, package exports, and async unit tests"
description: "Create _async.py, driver.py barrel, and __init__.py lazy_exports for vertebra.db.adapters.sybase plus AnyIO async unit tests."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t19"
read_set:
  - "src/py/vertebra/db/adapters/mssql/_async.py:31-105"
  - "src/py/vertebra/db/adapters/mssql/driver.py:1-11"
  - "src/py/vertebra/db/adapters/mssql/__init__.py:1-56"
files:
  - src/py/vertebra/db/adapters/sybase/_async.py
  - src/py/vertebra/db/adapters/sybase/driver.py
  - src/py/vertebra/db/adapters/sybase/__init__.py
tests:
  - src/py/tests/unit/db/test_sybase_async_driver.py
estimated_loc: 250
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
  - id: mssql-async-driver
    resource: src/py/vertebra/db/adapters/mssql/_async.py
    title: "Reference AsyncDatabaseDriver with shielded rollback"
  - id: mssql-init
    resource: src/py/vertebra/db/adapters/mssql/__init__.py
    title: "Reference lazy_exports package layout"
tags:
  - sybase
  - python
  - async-driver
  - adapter
---

# Implement `AsyncSybaseDriver`, package exports, and async unit tests

## Objective & Scope Boundary

Implement `AsyncSybaseDriver` (`_async.py`), the `driver.py` barrel, and lazy `__init__.py` exports for `src/py/vertebra/db/adapters/sybase/`, paired with AnyIO tests in `src/py/tests/unit/db/test_sybase_async_driver.py`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mssql/_async.py:31-105`
- `src/py/vertebra/db/adapters/mssql/driver.py:1-11`
- `src/py/vertebra/db/adapters/mssql/__init__.py:1-56`

## Contracts & Edge Cases

- `src/py/vertebra/db/adapters/sybase/_async.py`:
  - `class AsyncSybaseDriver(AsyncDatabaseDriver[SybaseConfig])` mirroring `SyncSybaseDriver` asynchronously:
    - `async def connect(self) -> Self` attaching checkout broker lease (`await self._attach_checkout_lease_async(...)` or matching `AsyncDatabaseDriver` helper) with close-on-failure cleanup.
    - `cursor(self, *, lazy_begin: bool = False) -> AsyncSybaseCursor`.
    - Async query methods awaiting native `fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`, `execute_many`.
    - Async Arrow IPC: `async def select_to_arrow(...) -> ArrowCursor`, `async def stream_arrow_batches(...) -> AsyncIterator[ArrowCursor]`.
    - `@contextlib.asynccontextmanager async def transaction(self, isolation_level: str | None = None)`: rolls back on `BaseException` inside `with anyio.CancelScope(shield=True):` so task cancellation never leaks an open ASE transaction.
    - `async def cancel(self) -> None`, `async def use_database(self, database: str) -> None`, `async def close(self) -> None`.
    - `async def connect_database(self, database: str, *, connect: bool = True) -> AsyncSybaseDriver`: builds `self.config.for_database(database)`, creates an isolated `AsyncSybaseDriver`, and awaits `.connect()` when `connect=True`.
    - `async def load_from_arrow(...)`: raises `NotSupportedError`.
- `src/py/vertebra/db/adapters/sybase/driver.py`: re-exports `AsyncSybaseDriver` and `SyncSybaseDriver`.
- `src/py/vertebra/db/adapters/sybase/__init__.py`: `lazy_exports` exporting `SYBASE_DIALECT_TAG`, `ArrowCursor`, `AsyncSybaseDriver`, `SybaseConfig`, `SybaseCore`, `SyncSybaseDriver`, `rewrite_sybase_placeholders`.
- `src/py/tests/unit/db/test_sybase_async_driver.py`: uses `@pytest.mark.anyio` (never `pytest-asyncio`).

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Async `connect` + lease | Fake async client + stub broker | Attaches lease on connect, releases on close |
| Shielded cancel rollback | `asyncio.CancelledError` inside `transaction()` | Rollback runs under shielded `CancelScope`, re-raises `CancelledError` |
| `connect_database` async | `await driver.connect_database("billing")` | Connects new isolated driver targeting `"billing"` |
| Async `stream_arrow_batches` | Fake returning 2 cursors | Yields both `ArrowCursor` instances in order |
| Lazy `__init__` exports | `dir(vertebra.db.adapters.sybase)` | Exposes exact 7 symbols without eager native import |

## Verification

Run Ruff and bytecode compile check now. `pytest` runs in `t29`.

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/sybase/_async.py src/py/vertebra/db/adapters/sybase/driver.py src/py/vertebra/db/adapters/sybase/__init__.py src/py/tests/unit/db/test_sybase_async_driver.py
uv run --no-sync python -m py_compile src/py/vertebra/db/adapters/sybase/_async.py src/py/vertebra/db/adapters/sybase/driver.py src/py/vertebra/db/adapters/sybase/__init__.py
```

## Acceptance Criteria

- [ ] `AsyncSybaseDriver.transaction()` rolls back on `BaseException` under `anyio.CancelScope(shield=True)`.
- [ ] `connect_database(database)` creates and optionally connects an isolated driver for `database`.
- [ ] `driver.py` and `__init__.py` match the exact lazy export convention used by `adapters/mssql/`.
- [ ] Zero inline `#` comments; `@pytest.mark.anyio` tests cover all five matrix rows.
