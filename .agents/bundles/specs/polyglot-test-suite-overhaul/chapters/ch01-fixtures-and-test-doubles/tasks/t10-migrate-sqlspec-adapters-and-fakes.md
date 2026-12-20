---
type: Task
id: "ch01:t10"
chapter_id: ch01-fixtures-and-test-doubles
title: "Migrate SQLSpec adapter suites and collapse inline adapter fakes"
description: "Migrate all 19 SQLSpec adapter unit test modules onto tests._support.{sql,sql_adapters} and consolidate duplicated inline cursor, connection, pool, scripted-driver, and data-dictionary fakes."
status: stable
state: completed
priority: high
verification_strategy: characterization
worksheet_format: compact
depends_on:
  - "ch01:t07"
read_set:
  - src/py/tests/_support/sql.py
  - src/py/tests/_support/sql_adapters/bigquery.py
  - src/py/tests/_support/sql_adapters/oracle.py
  - src/py/tests/_support/sql_adapters/spanner.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py
files:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_db2_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres_compiler.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_events.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_db2_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres_compiler.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_events.py
estimated_loc: 1100
plan_revision: 3
plan_commit: f9db7db3
commit: 12c128c2
last_verified_at: "2026-12-20T00:51:00Z"
last_verified_commit: 12c128c2
verification_evidence: "ruff check, pytest 934 passed across 19 SQLSpec adapter suites (-520 net LOC)"
claimed_by: null
claimed_at: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: oracle-adapter-test
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py
    title: "SQLSpec Oracle adapter suite with 25+ inline cursor/pool/client fakes"
  - id: bq-adapter-test
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
    title: "SQLSpec BigQuery adapter suite with 9+ inline counting/recording fakes"
  - id: spanner-adapter-test
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
    title: "SQLSpec Spanner adapter suite with 9+ inline snapshot/client fakes"
  - id: dbx-events-test
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_events.py
    title: "SQLSpec Databricks events suite with 8 inline scripted driver/config fakes"
  - id: db2-adapter-test
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py
    title: "SQLSpec DB2 adapter suite with savepoint and reset-hook inline fakes"
  - id: sybase-adapter-test
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py
    title: "SQLSpec Sybase adapter suite with inline dictionary and cursor fakes"
tags:
  - testing
  - sqlspec
  - adapters
  - test-doubles
---

# ch01:t10 — Migrate SQLSpec adapter suites and collapse inline adapter fakes

## Objective & Scope Boundary

Migrate all 19 SQLSpec adapter test files away from `tests.unit.extensions.sqlspec._doubles`, `tests.unit.extensions.sqlspec.adapters._doubles`, `tests.unit.db._doubles`, and `tests.unit.db.adapters.{bigquery,oracle,spanner}._doubles` onto `tests._support`, `tests._support.sql`, and `tests._support.sql_adapters.*`. Collapse duplicated inline cursor, connection, pool, rollback, savepoint, scripted-driver, and data-dictionary fake classes across `test_oracle.py`[^oracle-adapter-test], `test_bigquery.py`[^bq-adapter-test], `test_spanner.py`[^spanner-adapter-test], `test_databricks_events.py`[^dbx-events-test], `test_databricks.py`, `test_db2.py`[^db2-adapter-test], `test_sybase.py`[^sybase-adapter-test], `test_mssql.py`, `test_mysql.py`, `test_postgres.py`, and `test_postgres_compiler.py`.

Do not fold `test_*_events.py` into `AdapterContractCase` (`ch04`) and do not delete legacy `*_doubles.py` files here (`ch01:t11`).

## Bounded Read Manifest

- `src/py/tests/_support/sql.py` and `src/py/tests/_support/sql_adapters/{bigquery,oracle,spanner}.py` (created by `ch01:t07`)
- `src/py/tests/unit/extensions/sqlspec/adapters/test_{oracle,bigquery,spanner,databricks,databricks_events,db2,sybase}.py`[^oracle-adapter-test][^bq-adapter-test][^spanner-adapter-test][^dbx-events-test][^db2-adapter-test][^sybase-adapter-test]
- Import blocks and inline fakes in the remaining 12 `unit/extensions/sqlspec/adapters/test_*.py` files

## Contracts & Edge Cases

- **Inline fake collapse targets**:
  - Replace repeated `_Counting*Cursor` / `_SyncCounting*Cursor` / `_AsyncCounting*Cursor` across `test_bigquery.py`[^bq-adapter-test], `test_mssql.py`, `test_mysql.py`, `test_oracle.py`[^oracle-adapter-test], and `test_postgres_compiler.py` with `CountingSyncCursor` / `CountingAsyncCursor` from `tests._support.sql`.
  - Replace `_CountingSyncPool`/`_CountingAsyncPool`, `_SavepointSyncConn`/`_SavepointAsyncConn`, `_ResetHook*Conn`, `_Failing*Rollback*Conn`, `_Scripted*Driver`/`_Scripted*Config`, and `_Fake*DataDictionaryDriver` across `test_oracle.py`, `test_db2.py`[^db2-adapter-test], `test_mysql.py`, `test_mssql.py`, `test_databricks.py`, `test_databricks_events.py`[^dbx-events-test], and `test_sybase.py`[^sybase-adapter-test] with shared `tests._support.sql` classes.
  - Keep genuinely vendor-specific hooks (for example Oracle AQ sessionless transaction stubs or Spanner staleness/thread trackers) as minimal subclasses of `tests._support.sql` bases instead of rewriting boilerplate PEP 249 cursor methods.
- **No weakened assertions**: Keep every test function, contract case, and error-mapping check intact across all 19 adapter files.

## Test Matrix

| Adapter Group | Suites | Observable Assertion |
|---|---|---|
| Cloud & warehouse adapters | `test_{bigquery,bigquery_events,spanner,spanner_events,databricks,databricks_events,datafusion}.py` | GoogleSQL/Spanner/Databricks/DataFusion execution, Arrow, store, and event tests pass |
| Relational adapters | `test_{oracle,postgres,postgres_compiler,mysql,mssql,db2,db2_events,sybase,sybase_events,sqlite,duckdb}.py` | Cursor counting, savepoints, reset/rollback hooks, pool lifecycle, and compiler tests pass |
| Cross-adapter contract harness | `test_adapter_contract.py` | Full `AdapterContractCase` matrix passes unchanged |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/extensions/sqlspec/adapters
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters -n auto -q --tb=short
```

## Acceptance Criteria

- [ ] Zero imports from legacy `*_doubles.py` modules remain across all 19 SQLSpec adapter test files.
- [ ] Repeated inline cursor, connection, pool, savepoint, rollback, scripted-driver, and dictionary fakes are consolidated onto `tests._support.sql`.
- [ ] All 19 SQLSpec adapter suites pass under `pytest -n auto` with zero skipped or weakened assertions.

[^oracle-adapter-test]: `src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py`
[^bq-adapter-test]: `src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py`
[^spanner-adapter-test]: `src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py`
[^dbx-events-test]: `src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_events.py`
[^db2-adapter-test]: `src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py`
[^sybase-adapter-test]: `src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py`
