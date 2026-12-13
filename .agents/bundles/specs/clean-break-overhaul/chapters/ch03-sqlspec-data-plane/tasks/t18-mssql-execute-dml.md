---
type: Task
id: "ch03:t18"
chapter_id: ch03-sqlspec-data-plane
title: "Add execute_dml to sync and async MSSQL native drivers"
description: "Implement execute_dml(sql, parameters=None, **kwargs) -> tuple[int, int | None] on SyncMSSQLDriver and AsyncMSSQLDriver so MSSQL SQLSpec drivers automatically activate single-call cached statement execution."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/mssql/_sync.py:160-220"
  - "src/py/vertebra/db/adapters/mssql/_async.py:170-230"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py:1-120"
  - "src/py/tests/unit/db/adapters/mssql/test_driver.py:1-120"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py:1-120"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py
  - src/py/vertebra/db/adapters/mssql/_sync.py
  - src/py/vertebra/db/adapters/mssql/_async.py
tests:
  - src/py/tests/unit/db/adapters/mssql/test_driver.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py
estimated_loc: 55
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: d89ec906
sources:
  - id: mssql-sync
    resource: "repo:src/py/vertebra/db/adapters/mssql/_sync.py::SyncMSSQLDriver"
    title: "Python synchronous MSSQL driver"
  - id: mssql-async
    resource: "repo:src/py/vertebra/db/adapters/mssql/_async.py::AsyncMSSQLDriver"
    title: "Python asynchronous MSSQL driver"
tags:
  - python
  - mssql
  - sqlspec
  - cached-executor
---

# Task ch03:t18: Add `execute_dml` to sync and async MSSQL native drivers

## Objective & Scope Boundary

Add `execute_dml` to `SyncMSSQLDriver` and `AsyncMSSQLDriver`[^mssql-sync][^mssql-async] matching the `(rowcount, lastrowid)` single-call contract expected by `BaseSyncDriver._cache_hit_callables()`, activating cached statement execution for `MSSQLSyncDriver` and `MSSQLAsyncDriver`.

In scope:
- Adding `execute_dml` on `SyncMSSQLDriver` (`src/py/vertebra/db/adapters/mssql/_sync.py`) and `AsyncMSSQLDriver` (`src/py/vertebra/db/adapters/mssql/_async.py`).
- Unit tests in `test_driver.py` and `extensions/sqlspec/adapters/test_mssql.py`.

Out of scope:
- MSSQL `core.py` `StatementConfig` and ADK codec migration (owned by `ch03:t24` and `ch03:t27`).

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mssql/_sync.py:160-220`: `execute`, `execute_tuples`, and `execute_with_description`.
- `src/py/vertebra/db/adapters/mssql/_async.py:170-230`: async counterparts.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py:1-120`: `MSSQLSyncDriver` and `MSSQLAsyncDriver`.
- `src/py/tests/unit/db/adapters/mssql/test_driver.py:1-120`: MSSQL native driver unit tests.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py:1-120`: MSSQL SQLSpec adapter unit tests.

## Contracts & Edge Cases

Override the cursor-based inherited method without narrowing its signature. Exercise cached statements with bound parameters.

1. Signature on `SyncMSSQLDriver` (and `async def` mirror on `AsyncMSSQLDriver`):
   ```python
   def execute_dml(
       self,
       sql: str,
       parameters: Sequence[Any] | Mapping[str, Any] | None = None,
       **kwargs: Any,
   ) -> tuple[int, int | None]:
       """Execute a T-SQL DML or DDL statement and return (rowcount, None)."""
   ```
2. Use `max(0, count)` on the integer returned by the TDS client and return no insert ID. Remove identity type coercions that prevent bound statements from using the cached executor.
3. Edge cases:
   - Closed driver raises the standard closed-connection exception.
   - `None` or empty `params` forwards as `()`.
   - Auth/transient retry and exception mapping match `execute()`.

## Test Matrix

- `src/py/tests/unit/db/adapters/mssql/test_driver.py`:
  - Sync and async `execute_dml` returning `(affected, None)` for positive rowcounts and `(0, None)` for `-1` DDL sentinels.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py`:
  - Verify `MSSQLSyncDriver._cache_hit_callables()` and `MSSQLAsyncDriver._cache_hit_callables()` return non-`None` `(execute_with_description, execute_dml)` pairs.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/mssql/_sync.py src/py/vertebra/db/adapters/mssql/_async.py src/py/tests/unit/db/adapters/mssql/test_driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py
uv run --no-sync mypy src/py/vertebra/db/adapters/mssql/_sync.py src/py/vertebra/db/adapters/mssql/_async.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/mssql/test_driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py -q --tb=short
```

## Acceptance Criteria

- [ ] `SyncMSSQLDriver.execute_dml` and `AsyncMSSQLDriver.execute_dml` return `(rowcount, None)`.
- [ ] `MSSQLSyncDriver` and `MSSQLAsyncDriver` register the cached-statement executor automatically via `_single_call_pair`.
- [ ] `ruff check`, `mypy`, and both MSSQL unit test modules pass.
