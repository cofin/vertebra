---
type: Task
id: "ch05:t07"
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "Enable DB-API autocommit=False, begin, commit, and rollback on BigQuery, Spanner, and Databricks (#467)"
description: "Allow autocommit=False on BigQuery, Spanner, and Databricks DB-API connections, wire begin/commit/rollback and cursor routing, and preserve clear unsupported-mode errors."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch05:t06"
  - "ch05:t14"
read_set:
  - "src/py/vertebra/db/dbapi/_sync.py:297-389"
  - "src/py/vertebra/db/dbapi/_sync.py:500-577"
  - "src/py/vertebra/db/dbapi/_sync.py:878-920"
  - "src/py/vertebra/db/dbapi/_async.py:23-199"
  - "src/py/vertebra/db/adapters/bigquery/config.py:29-40"
  - "src/py/vertebra/db/adapters/spanner/config.py:28-38"
files:
  - src/py/vertebra/db/dbapi/_sync.py
  - src/py/vertebra/db/dbapi/_async.py
  - src/py/vertebra/db/adapters/bigquery/config.py
  - src/py/vertebra/db/adapters/spanner/config.py
tests:
  - src/py/tests/unit/db/dbapi/test_dbapi.py
estimated_loc: 175
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 09acc1c10
sources:
  - id: dbapi-sync
    resource: repo:src/py/vertebra/db/dbapi/_sync.py::_BaseDBAPIConnection
    title: "DB-API connection autocommit setter and session-routed cursor"
  - id: dbapi-async
    resource: repo:src/py/vertebra/db/dbapi/_async.py::AsyncDBAPIConnection
    title: "Async DB-API connection transaction lifecycle and cursor factory"
  - id: bq-config
    resource: repo:src/py/vertebra/db/adapters/bigquery/config.py::BigQueryConfig
    title: "BigQuery config autocommit capability flag"
  - id: spanner-config
    resource: repo:src/py/vertebra/db/adapters/spanner/config.py::SpannerConfig
    title: "Spanner config autocommit capability flag"
tags:
  - dbapi
  - bigquery
  - spanner
  - databricks
  - transactions
completed_at: 2026-12-16T14:41:28Z
blocked_reason: null
---

# Task ch05:t07 — Enable DB-API autocommit=False, begin, commit, and rollback on BigQuery, Spanner, and Databricks (#467)

## Objective & Scope Boundary

Wire `autocommit=False`, `begin()`, `commit()`, and `rollback()` in `vertebra.db.dbapi` (`_sync.py` and `_async.py`) for BigQuery, Spanner, and Databricks, clearing `requires_statement_autocommit = True` on `BigQueryConfig` and `SpannerConfig` while preserving clear errors when a mode does not support transactions[^dbapi-sync][^dbapi-async][^bq-config][^spanner-config]. Completes GitHub issue `#467`.

## Bounded Read Manifest

- `src/py/vertebra/db/dbapi/_sync.py:297-389` (`autocommit`, `_bound_cursor`, `_session_routed_cursor`)
- `src/py/vertebra/db/dbapi/_sync.py:500-577` (`begin`, `commit`, `rollback`, `SyncDBAPIConnection._session_routed_cursor`)
- `src/py/vertebra/db/dbapi/_sync.py:878-920` (`_SUPPORTED_CONNECT_ARGS_BY_DIALECT`, `_POOL_ROUTED_DIALECTS`)
- `src/py/vertebra/db/dbapi/_async.py:23-199` (`AsyncSQLDriverProtocol`, `AsyncDBAPIConnection`)
- `src/py/vertebra/db/adapters/bigquery/config.py:29-40` (`BigQueryConfig.requires_statement_autocommit`)
- `src/py/vertebra/db/adapters/spanner/config.py:28-38` (`SpannerConfig.requires_statement_autocommit`)

## Contracts & Edge Cases

- Set `requires_statement_autocommit = False` on `BigQueryConfig` and `SpannerConfig`, and add `"databricks"` connect args to `_SUPPORTED_CONNECT_ARGS_BY_DIALECT` in `db/dbapi/_sync.py`.
- Update `_BaseDBAPIConnection._bound_cursor`, `SyncDBAPIConnection._session_routed_cursor` (`_sync.py`), and `AsyncDBAPIConnection` (`_async.py`) so when `autocommit=False`:
  - `spanner` / `spangres` uses `cursor(lazy_begin=True)` (backed by `ch05:t14`, which registers a lazy `SpannerReadWriteTx` on the driver's `_active_transaction`) or the active transaction cursor.
  - `bigquery` and `databricks` are routed directly (via a `_BEGIN_ROUTED_DIALECTS = frozenset({"bigquery", "databricks"})` check before passing `lazy_begin=True`, avoiding `SyncBigQueryClient.cursor(lazy_begin=True)` raising `NotSupportedError` and Databricks native cursors ignoring `lazy_begin`):
    - On `SyncDBAPIConnection`, `_begin_routed_cursor()` calls `self.begin()` when `not self._in_transaction` and then returns `factory()` (without `lazy_begin=True`), propagating `NotSupportedError` if Databricks REST stateless mode or another unsupported mode rejects transactions.
    - On `AsyncDBAPIConnection`, `cursor()` stays synchronous (preserving PEP 249 `acur = async_conn.cursor()`) and returns a lightweight `_DeferredBeginAsyncCursor` wrapper when `self._engine_key() in _BEGIN_ROUTED_DIALECTS` and `not self._autocommit`. On first `await cur.execute(...)` or `await cur.executemany(...)` while `not conn._in_transaction`, the wrapper calls `await conn.begin()`, constructs the underlying async cursor via `driver.cursor()` (without `lazy_begin=True`), and delegates execution, fetch methods, `close()`, and cursor attributes (`description`, `rowcount`, `lastrowid`, `arraysize`) to it.
- Ensure `begin()`, `commit()`, and `rollback()` update `_in_transaction` consistently in both `SyncDBAPIConnection` and `AsyncDBAPIConnection`.

## Test Matrix

- Update and extend `src/py/tests/unit/db/dbapi/test_dbapi.py` (replacing `test_dbapi_rejects_autocommit_false_for_autocommit_only_backends` with explicit transaction lifecycle tests across `bigquery`, `spanner`, `spangres`, and `databricks`):
  - Sync and async `connect(..., autocommit=False)` / toggling `conn.autocommit = False`, `begin()`, `commit()`, `rollback()`, and context-manager exit commit/rollback on driver doubles for BigQuery, Spanner, and Databricks.
  - Unsupported mode (such as Databricks REST stateless mode or Spanner read-only snapshot) raises `NotSupportedError` with a descriptive message.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/dbapi/_sync.py src/py/vertebra/db/dbapi/_async.py src/py/vertebra/db/adapters/bigquery/config.py src/py/vertebra/db/adapters/spanner/config.py src/py/tests/unit/db/dbapi/test_dbapi.py && uv run --no-sync mypy src/py/vertebra/db/dbapi/_sync.py src/py/vertebra/db/dbapi/_async.py src/py/vertebra/db/adapters/bigquery/config.py src/py/vertebra/db/adapters/spanner/config.py src/py/tests/unit/db/dbapi/test_dbapi.py && uv run --no-sync pytest src/py/tests/unit/db/dbapi/test_dbapi.py -q --tb=short
```

## Acceptance Criteria

- Issue `#467` criteria pass: DB-API `autocommit=False`, `begin()`, `commit()`, and `rollback()` work across BigQuery, Spanner, and Databricks in sync and async modes, and unsupported modes raise clear errors.
- `ruff`, `mypy`, and `test_dbapi.py` pass with zero errors.
