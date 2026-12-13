---
type: Task
id: "ch03:t17"
chapter_id: ch03-sqlspec-data-plane
title: "Add execute_dml to sync and async MySQL native drivers"
description: "Implement execute_dml(sql, params=None) -> tuple[int, int | None] on SyncMySQLDriver and AsyncMySQLDriver so MySQL SQLSpec drivers automatically activate single-call cached statement execution."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/mysql/_sync.py:168-240"
  - "src/py/vertebra/db/adapters/mysql/_async.py:176-248"
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/driver.py:1-90"
  - "src/py/tests/unit/db/adapters/mysql/test_driver.py:1-120"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py:1-120"
files:
  - src/py/vertebra/db/adapters/mysql/_sync.py
  - src/py/vertebra/db/adapters/mysql/_async.py
tests:
  - src/py/tests/unit/db/adapters/mysql/test_driver.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py
estimated_loc: 55
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: codex:clean-break-ch03
claimed_at: 2026-12-13T03:30:21Z
commit: null
sources:
  - id: mysql-sync
    resource: "repo:src/py/vertebra/db/adapters/mysql/_sync.py::SyncMySQLDriver"
    title: "Python synchronous MySQL driver"
  - id: mysql-async
    resource: "repo:src/py/vertebra/db/adapters/mysql/_async.py::AsyncMySQLDriver"
    title: "Python asynchronous MySQL driver"
tags:
  - python
  - mysql
  - sqlspec
  - cached-executor
---

# Task ch03:t17: Add `execute_dml` to sync and async MySQL native drivers

## Objective & Scope Boundary

Add `execute_dml` to `SyncMySQLDriver` and `AsyncMySQLDriver`[^mysql-sync][^mysql-async] matching the `(rowcount, lastrowid)` single-call contract expected by `BaseSyncDriver._cache_hit_callables()` (`self._single_call_pair(self.native_driver, "execute_with_description", "execute_dml")`), activating cached statement execution for `MySQLSyncDriver` and `MySQLAsyncDriver`.

In scope:
- Adding `execute_dml` on `SyncMySQLDriver` (`src/py/vertebra/db/adapters/mysql/_sync.py`) and `AsyncMySQLDriver` (`src/py/vertebra/db/adapters/mysql/_async.py`).
- Unit tests in `test_driver.py` and `extensions/sqlspec/adapters/test_mysql.py` verifying `(rowcount, lastrowid)` return values and cached-statement executor activation.

Out of scope:
- MySQL `core.py` `StatementConfig` and ADK codec migration (owned by `ch03:t24` and `ch03:t27`).

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mysql/_sync.py:168-240`: `execute`, `execute_with_description`, and `_run_with_client`.
- `src/py/vertebra/db/adapters/mysql/_async.py:176-248`: async counterparts.
- `src/py/vertebra/extensions/sqlspec/adapters/mysql/driver.py:1-90`: `MySQLSyncDriver` and `MySQLAsyncDriver` inheritance from `BaseSyncDriver` / `BaseAsyncDriver`.
- `src/py/tests/unit/db/adapters/mysql/test_driver.py:1-120`: MySQL native driver unit tests.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py:1-120`: MySQL SQLSpec adapter tests.

## Contracts & Edge Cases

1. Signature on `SyncMySQLDriver` (and `async def` mirror on `AsyncMySQLDriver`):
   ```python
   def execute_dml(
       self,
       sql: str,
       params: Sequence[Any] | Mapping[str, Any] | None = None,
   ) -> tuple[int, int | None]:
       """Execute a DML or DDL statement and return (rowcount, last_insert_id)."""
   ```
2. Route through `self._run_with_client(...)` calling the native client's `execute_dml(sql, normalized_params)` if present, else `client.execute(sql, normalized_params)` returning `(max(0, int(rowcount)), last_id if last_id and last_id > 0 else None)` so IAM auth refresh and error mapping behave identically to `execute()`.
3. Edge cases:
   - `last_insert_id == 0` (non-auto-increment DML such as `UPDATE`/`DELETE`): return `None` as the second tuple element rather than `0`.
   - Negative rowcount sentinel (`-1`): normalize to `0`.
   - Empty or `None` params: forward as `()` matching `execute()`.

## Test Matrix

- `src/py/tests/unit/db/adapters/mysql/test_driver.py`:
  - Sync and async `execute_dml` returning `(1, 42)` on `INSERT` and `(3, None)` on `UPDATE` (`last_insert_id=0`).
  - Parameter normalization for `None`, tuple, and mapping inputs.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py`:
  - Verify `MySQLSyncDriver._cache_hit_callables()` and `MySQLAsyncDriver._cache_hit_callables()` return non-`None` `(execute_with_description, execute_dml)` pairs.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/mysql/_sync.py src/py/vertebra/db/adapters/mysql/_async.py src/py/tests/unit/db/adapters/mysql/test_driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py
uv run --no-sync mypy src/py/vertebra/db/adapters/mysql/_sync.py src/py/vertebra/db/adapters/mysql/_async.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/mysql/test_driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py -q --tb=short
```

## Acceptance Criteria

- [ ] `SyncMySQLDriver.execute_dml` and `AsyncMySQLDriver.execute_dml` return `(rowcount, last_insert_id | None)`.
- [ ] `MySQLSyncDriver` and `MySQLAsyncDriver` register the cached-statement executor automatically via `_single_call_pair`.
- [ ] `ruff check`, `mypy`, and both MySQL unit test modules pass.
