---
type: Task
id: "ch05:t03"
chapter_id: ch05-sqlspec-and-python-db
title: "Enable raw-select across 8 SQLSpec adapters and consolidate 12 driver and _typing modules"
description: "Broaden _enable_raw_select_executor across Postgres, MySQL, MSSQL, DB2, Sybase, Databricks, DataFusion, and Oracle, replace uncached inspect.signature() in Spanner/BigQuery via _callable_accepts_param, and apply Stream 3 pure mixins and TypedDict bases (net -1,800 to -2,300 LOC)."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch05:t01"
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch05-sqlspec-and-python-db/spec.md
  - src/py/vertebra/extensions/sqlspec/driver/base.py
  - src/py/vertebra/extensions/sqlspec/driver/projection.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py
files:
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/db2/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/db2/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/_typing.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py
estimated_loc: 2050
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:58:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 05 specification and Stream 3 raw-select contract"
  - id: sqlspec-audit
    resource: ../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md
    title: "SQLSpec raw-select executor and Stream 3 debloat audit"
  - id: oracle-drv
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py
    title: "Oracle driver execute override and inspect.signature call"
  - id: spanner-drv
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py
    title: "Spanner driver _arrow_cursor_to_pyarrow usage and inspect.signature call"
  - id: bq-drv
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py
    title: "BigQuery driver _arrow_cursor_to_pyarrow usage and inspect.signature call"
tags:
  - performance
  - debloat
  - sqlspec
  - drivers
  - typing
---

# Enable SQLSpec Raw-Select and Consolidate Adapter Drivers

## Objective & Scope Boundary

Broaden `_enable_raw_select_executor = True` across 8 additional SQLSpec engines, eliminate uncached `inspect.signature()` calls, and deliver Stream 3 (`-1,800` to `-2,300` LOC combined with `ch05:t01`) across all 12 adapters' `driver.py` and `_typing.py` files[^ch-spec][^sqlspec-audit].

Changes stay strictly inside `adapters/*/{driver,_typing}.py`. Do not edit `driver/{base,contexts,config,projection}.py` or `adapters/*/{config,core,data_dictionary,litestar,events}.py`.

## Bounded Read Manifest

- `../spec.md` — Stream 3 contracts, raw-select broadening, and `_arrow_cursor_to_pyarrow` preservation[^ch-spec].
- `src/py/vertebra/extensions/sqlspec/driver/base.py` & `src/py/vertebra/extensions/sqlspec/driver/projection.py` — Inspect `_enable_raw_select_executor`, `_data_dictionary_cls`, `_SAVEPOINT_SQL`, `_callable_accepts_param`, and `src/py/vertebra/extensions/sqlspec/driver/projection.py::_prepare_raw_select_hit` `execute` identity guard.
- `src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py` — Inspect `OracleSyncDriver.execute`, `OracleAsyncDriver.execute`, and `_fn_has_suspend_on_success` (already `@lru_cache`d)[^oracle-drv].
- `src/py/vertebra/extensions/sqlspec/adapters/{spanner,bigquery,datafusion}/driver.py` — Inspect sync/async duplication, `_arrow_cursor_to_pyarrow` calls, and uncached `inspect.signature()` sites (`src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py::_accepts_kwarg`, `src/py/vertebra/extensions/sqlspec/adapters/spanner/_typing.py::_accepts_kwarg`, `src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py::_open_cursor`)[^spanner-drv][^bq-drv].

## Contracts & Edge Cases

- **Broaden `_enable_raw_select_executor = True`**: Enable `_enable_raw_select_executor = True` on `Postgres`, `MySQL`, `MSSQL`, `DB2`, `Sybase`, `Databricks`, `DataFusion`, and `Oracle` sync/async drivers (joining `SQLite` and `DuckDB`)[^sqlspec-audit].
- **Oracle raw-select hit alignment**: Rely on `ch05:t01`'s `expected_execute=driver._cache_hit_owner().execute` in `SyncProjection._try_raw_select_hit`/`AsyncProjection._try_raw_select_hit` so `OracleSyncDriver` and `OracleAsyncDriver` hit `_raw_select_executor` on normal queries without breaking their public `execute(..., suspend_on_success=...)` override[^oracle-drv].
- **Replace uncached `inspect.signature()` calls**: Replace uncached runtime `inspect.signature()` calls in `src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py::_accepts_kwarg` and `src/py/vertebra/extensions/sqlspec/adapters/spanner/_typing.py::_accepts_kwarg` with cached `_callable_accepts_param(..., allow_var_keyword=True)`, and in `src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py::_open_cursor` with `_callable_accepts_param(..., allow_var_keyword=True, on_error=True)` (from `ch05:t01`)[^spanner-drv][^bq-drv]. Note `src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py::_fn_has_suspend_on_success` already uses `@functools.lru_cache` and may optionally delegate to the shared helper for debloat[^oracle-drv].
- **Pure sync/async mixins & shared `TypedDict` bases**: Use `_data_dictionary_cls`, lazy `data_dictionary`, and `_SAVEPOINT_SQL` hoisted in `ch05:t01` across all 12 `driver.py` modules; extract pure sync/async helper mixins for `Spanner`, `BigQuery`, `Oracle`, and `DataFusion`; keep `_arrow_cursor_to_pyarrow` calls working in `BigQuery` and `Spanner`[^spanner-drv][^bq-drv]; factor shared base `TypedDict` definitions across the 12 `_typing.py` files without dropping any public `TypedDict` name or key.

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| Raw-select fast path across 8 newly enabled engines | `adapters/test_{postgres,mysql,mssql,db2,sybase,databricks,datafusion,oracle}.py` | Warm `select()`/`select_one()` hits `_raw_select_executor`; Oracle `suspend_on_success=True` still suspends transactions cleanly |
| Cached parameter capability detection | `adapters/test_{spanner,bigquery,oracle}.py` | Repeated calls avoid per-call `inspect.signature()` and preserve optional-parameter forwarding |
| Arrow delegation & sync/async driver parity | `adapters/test_{bigquery,spanner,duckdb,sqlite}.py` | `select_to_arrow` and `_arrow_cursor_to_pyarrow` return identical PyArrow/Polars outputs; all public `TypedDict` classes pass `mypy` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters && \
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/postgres/driver.py src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py && \
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py -q --tb=short
```

## Acceptance Criteria

- [ ] `_enable_raw_select_executor = True` is active across `Postgres`, `MySQL`, `MSSQL`, `DB2`, `Sybase`, `Databricks`, `DataFusion`, and `Oracle`, with `Oracle*Driver` hitting `_raw_select_executor` via `_cache_hit_owner().execute`.
- [ ] Zero uncached `inspect.signature()` calls remain in `spanner` or `bigquery` SQLSpec adapter drivers/`_typing.py` (preserving `allow_var_keyword` and `on_error` semantics).
- [ ] Pure sync/async driver mixins and shared `TypedDict` bases remove duplicated code without altering public symbols or breaking `_arrow_cursor_to_pyarrow` callers.
- [ ] Scoped `ruff`, `mypy`, and all 12 adapter pytest suites exit 0.

[^ch-spec]: `../spec.md`
[^sqlspec-audit]: `../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md`
[^oracle-drv]: `src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py`
[^spanner-drv]: `src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py`
[^bq-drv]: `src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py`
