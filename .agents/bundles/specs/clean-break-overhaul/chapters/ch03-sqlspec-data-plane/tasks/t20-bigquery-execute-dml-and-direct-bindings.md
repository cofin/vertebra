---
type: Task
id: "ch03:t20"
chapter_id: ch03-sqlspec-data-plane
title: "Add execute_dml on BigQuery native drivers and bind direct cache-hit executors on BigQuery SQLSpec drivers"
description: "Implement execute_dml on SyncBigQueryDriver and AsyncBigQueryDriver and wire BigQuerySyncDriver and BigQueryAsyncDriver _cache_hit_callables() directly to native execute_with_description and execute_dml."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch03:t18"
read_set:
  - "src/py/vertebra/db/adapters/bigquery/_sync.py:230-310"
  - "src/py/vertebra/db/adapters/bigquery/_async.py:235-315"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py:46-80"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py:410-445"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py:860-940"
  - "src/py/tests/unit/db/adapters/bigquery/test_driver.py:1-120"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py:1-120"
files:
  - src/py/vertebra/db/adapters/bigquery/_sync.py
  - src/py/vertebra/db/adapters/bigquery/_async.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py
tests:
  - src/py/tests/unit/db/adapters/bigquery/test_driver.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
estimated_loc: 120
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: aefe2960
sources:
  - id: bq-native-sync
    resource: "repo:src/py/vertebra/db/adapters/bigquery/_sync.py::SyncBigQueryDriver"
    title: "Python synchronous BigQuery driver"
  - id: bq-sqlspec-driver
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py::BigQuerySyncDriver"
    title: "BigQuery SQLSpec sync and async driver bindings"
tags:
  - python
  - bigquery
  - sqlspec
  - cached-executor
---

# Task ch03:t20: Add `execute_dml` on BigQuery native drivers and bind direct cache-hit executors on BigQuery SQLSpec drivers

## Objective & Scope Boundary

Add `execute_dml` on `SyncBigQueryDriver` and `AsyncBigQueryDriver`, and update `BigQuerySyncDriver` and `BigQueryAsyncDriver` to dispatch cached statement hits directly through native `execute_with_description` and `execute_dml` instead of constructing per-call Python cursors[^bq-native-sync][^bq-sqlspec-driver].

In scope:
- Adding `execute_dml(sql, parameters=None, **kwargs) -> tuple[int, None]` on `SyncBigQueryDriver` (`src/py/vertebra/db/adapters/bigquery/_sync.py`) and `AsyncBigQueryDriver` (`src/py/vertebra/db/adapters/bigquery/_async.py`).
- Updating `BigQuerySyncDriver` / `BigQueryAsyncDriver` (`src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py`) `_cache_hit_callables()` to bind directly to `execute_with_description` and `execute_dml` while keeping BigQuery job metadata recording intact when metadata attributes are exposed on the native driver or falling back to cursor execution when absent.
- Unit tests in `db/adapters/bigquery/test_driver.py` and `extensions/sqlspec/adapters/test_bigquery.py`.

Out of scope:
- BigQuery `core.py` `StatementConfig` and ADK codec migration (owned by `ch03:t24`, `ch03:t25`, `ch03:t26`).

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/bigquery/_sync.py:230-310`: `execute` and `execute_with_description`.
- `src/py/vertebra/db/adapters/bigquery/_async.py:235-315`: async `execute` and `execute_with_description`.
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py:46-80`: `_BigQueryDriverMixin._cache_hit_callables`.
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py:410-445`: `BigQuerySyncDriver._cached_fetch_rows` and `_cached_run_dml`.
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py:860-940`: `BigQueryAsyncDriver._cached_fetch_rows` and `_cached_run_dml`.
- `src/py/tests/unit/db/adapters/bigquery/test_driver.py:1-120`: BigQuery native driver tests.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py:1-120`: BigQuery SQLSpec adapter tests.

## Contracts & Edge Cases

Override the cursor-based inherited method without narrowing its signature. Exercise cached statements with bound parameters.

1. **`SyncBigQueryDriver.execute_dml` & `AsyncBigQueryDriver.execute_dml`**:
   ```python
   def execute_dml(
       self,
       sql: str,
       parameters: Sequence[Any] | Mapping[str, Any] | None = None,
       **kwargs: Any,
   ) -> tuple[int, None]:
       """Execute a BigQuery DML or DDL statement and return (rowcount, None)."""
   ```
   Execute through the underlying native client (recording `last_job_id` / `last_job_stats` on the driver identically to `execute()`), normalize `rowcount = max(0, int(count))` when non-bool int else `0`, and return `(rowcount, None)`.
2. **`BigQuerySyncDriver` & `BigQueryAsyncDriver` `_cache_hit_callables()`**:
   - Check `BaseSyncDriver._single_call_pair(self.native_driver, "execute_with_description", "execute_dml")`.
   - When present (and no per-call `job_config` override is active), use direct `execute_with_description` and `execute_dml` calls without allocating a Python `cursor()`, syncing recorded metadata from `self.native_driver` if present.
   - Fall back to `_cached_fetch_rows` / `_cached_run_dml` only when `self.native_driver` is a cursor-only stub lacking `execute_with_description`/`execute_dml`.
3. Edge cases:
   - BigQuery `resolve_last_inserted_id` always returns `None`; `execute_dml` must likewise return `(rowcount, None)`.
   - Compound GoogleSQL scripts continue routing through non-cached script dispatch.

## Test Matrix

- `src/py/tests/unit/db/adapters/bigquery/test_driver.py`:
  - Sync and async `execute_dml` returning `(rowcount, None)` and preserving negative sentinel normalization.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py`:
  - Verify `BigQuerySyncDriver` and `BigQueryAsyncDriver` invoke native `execute_with_description` and `execute_dml` directly on cached hits without calling `cursor()`.
  - Verify cursor-only mock connections still fall back to `_cached_fetch_rows` / `_cached_run_dml`.

Direct DML and cached executor bindings depend on the existing executor interface. Verify together with the base driver projections before chapter completion.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/bigquery/_sync.py src/py/vertebra/db/adapters/bigquery/_async.py src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py src/py/tests/unit/db/adapters/bigquery/test_driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
uv run --no-sync mypy src/py/vertebra/db/adapters/bigquery/_sync.py src/py/vertebra/db/adapters/bigquery/_async.py src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/bigquery/test_driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py -q --tb=short
```

## Acceptance Criteria

- [ ] `SyncBigQueryDriver.execute_dml` and `AsyncBigQueryDriver.execute_dml` return `(rowcount, None)`.
- [ ] `BigQuerySyncDriver` and `BigQueryAsyncDriver` bind directly to native `execute_with_description` and `execute_dml` on cached statement hits.
- [ ] `ruff check`, `mypy`, and both BigQuery test modules pass.
