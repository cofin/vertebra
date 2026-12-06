---
type: Task
id: "ch04-sybase:t40"
chapter_id: ch04-sybase
title: "Implement AsyncSybaseDriver, package exports, and async unit tests"
description: "Create _async.py, the driver.py barrel, and lazy __init__.py exports for vertebra.db.adapters.sybase plus AnyIO unit tests."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t39"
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
estimated_loc: 300
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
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
updated_at: "2026-12-05T22:30:00Z"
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
---

# Implement AsyncSybaseDriver, package exports, and async unit tests

## Objective & Scope Boundary

Implement the async adapter and package exports with tests that run in this task. [^mssql-async-driver] [^mssql-init]

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mssql/_async.py:31-105`
- `src/py/vertebra/db/adapters/mssql/driver.py:1-11`
- `src/py/vertebra/db/adapters/mssql/__init__.py:1-56`

## Contracts & Edge Cases

- `class AsyncSybaseDriver(AsyncDatabaseDriver[SybaseConfig])` mirrors the sync driver asynchronously: `connect` with lease attachment and close-on-failure, `cursor`, query methods, `select_to_arrow`, `stream_arrow_batches -> AsyncIterator[ArrowCursor]`, `cancel`, `use_database`, `close`, `connect_database`, and `load_from_arrow` raising `NotSupportedError`.
- `transaction()` is an `asynccontextmanager` that rolls back on `BaseException` inside `anyio.CancelScope(shield=True)`.
- `driver.py` re-exports both drivers; `__init__.py` uses `lazy_exports` for `SYBASE_DIALECT_TAG`, `ArrowCursor`, `AsyncSybaseDriver`, `SybaseConfig`, `SybaseCore`, `SyncSybaseDriver`, and `rewrite_sybase_placeholders`.
- Tests use `@pytest.mark.anyio`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Async lease | Fake async client, stub broker | Attached on connect, released on close |
| Shielded rollback | Cancellation inside `transaction()` | Rollback runs; cancellation re-raised |
| `connect_database` | `await driver.connect_database("billing")` | Connected driver for `billing` |
| Lazy exports | `dir(vertebra.db.adapters.sybase)` | Seven symbols without importing the native module |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/sybase/_async.py src/py/vertebra/db/adapters/sybase/driver.py src/py/vertebra/db/adapters/sybase/__init__.py src/py/tests/unit/db/test_sybase_async_driver.py
uv run --no-sync pytest src/py/tests/unit/db/test_sybase_async_driver.py -q --tb=short
```

## Acceptance Criteria

- [ ] `AsyncSybaseDriver.transaction()` rolls back under a shielded cancel scope.
- [ ] `test_sybase_async_driver.py` passes with all four matrix rows.

[^mssql-async-driver]: `src/py/vertebra/db/adapters/mssql/_async.py` — Reference AsyncDatabaseDriver with shielded rollback.
[^mssql-init]: `src/py/vertebra/db/adapters/mssql/__init__.py` — Reference lazy_exports package layout.
