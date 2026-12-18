---
type: Task
id: "ch04:t15"
chapter_id: ch04-sqlalchemy-dialects
title: "Remove legacy dialect guards and verify 48 schemes in test_types, test_dialects, and test_contracts (#401-#412)"
description: "Remove _HAS_DUCKDB_ENGINE and _HAS_SQLALCHEMY_GCP skip guards from test_types.py, test_dialects.py, and test_contracts.py, update ALL_DIALECT_SCHEMES count to 48, and test new dialects in NullPool checks."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch04:t01"
  - "ch04:t05"
  - "ch04:t13"
read_set:
  - "src/py/tests/unit/extensions/sqlalchemy/test_types.py:53-97"
  - "src/py/tests/unit/extensions/sqlalchemy/test_types.py:192-343"
  - "src/py/tests/unit/extensions/sqlalchemy/test_types.py:345-380"
  - "src/py/tests/unit/extensions/sqlalchemy/test_dialects.py:105-136"
  - "src/py/tests/unit/extensions/sqlalchemy/test_dialects.py:512-530"
  - "src/py/tests/unit/extensions/sqlalchemy/test_dialects.py:1620-1645"
  - "src/py/tests/unit/db/driver/test_contracts.py:90-105"
  - "src/py/tests/unit/db/driver/test_contracts.py:820-835"
files: []
tests:
  - src/py/tests/unit/extensions/sqlalchemy/test_types.py
  - src/py/tests/unit/extensions/sqlalchemy/test_dialects.py
  - src/py/tests/unit/db/driver/test_contracts.py
estimated_loc: 80
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca1af8b78
sources:
  - id: types-test
    resource: "repo:src/py/tests/unit/extensions/sqlalchemy/test_types.py::test_vector_comparator_compiles_in_select_where_and_order_by"
    title: "SQLAlchemy custom type unit tests"
  - id: dialects-test
    resource: "repo:src/py/tests/unit/extensions/sqlalchemy/test_dialects.py::test_sqlalchemy_vtb_dialect_nullpool_selection"
    title: "SQLAlchemy dialect registry and NullPool unit tests"
  - id: contracts-test
    resource: "repo:src/py/tests/unit/db/driver/test_contracts.py"
    title: "Cross-engine DBAPI and SQLAlchemy contract tests"
tags:
  - sqlalchemy
  - testing
  - cleanup
completed_at: 2026-12-17T20:53:15Z
blocked_reason: null
---

## Objective & Scope Boundary

Remove all remaining `_HAS_DUCKDB_ENGINE` and `_HAS_SQLALCHEMY_GCP` skip guards across `test_types.py` [^types-test], `test_dialects.py` [^dialects-test], and `test_contracts.py` [^contracts-test], and update `test_dialects.py` for `48` dialect schemes including `db2.vtb`, `sybase.vtb`, and `databricks.vtb`.

Scope boundaries:
- Edit only the three test files listed in `tests:`.
- Omit `from __future__ import annotations` and inline `#` comments.

## Bounded Read Manifest

- `src/py/tests/unit/extensions/sqlalchemy/test_types.py:53-97`, `192-343`, `345-380` — `_HAS_DUCKDB_ENGINE` and `_HAS_SQLALCHEMY_GCP` guards plus `test_vector_duckdb_ddl_distance_and_live_execution` (`duckdb:///:memory:` URL at line 263) [^types-test]
- `src/py/tests/unit/extensions/sqlalchemy/test_dialects.py:105-136`, `512-530`, `1620-1645` — `ALL_DIALECT_SCHEMES == 36`, Spangres skip, `NullPool` selection [^dialects-test]
- `src/py/tests/unit/db/driver/test_contracts.py:90-105`, `820-835` — `_HAS_SQLALCHEMY_GCP` guard [^contracts-test]

## Contracts & Edge Cases

- Remove remaining `_HAS_DUCKDB_ENGINE` (in `test_types.py`) and `_HAS_SQLALCHEMY_GCP` (in `test_types.py`, `test_dialects.py`, and `test_contracts.py`) guards along with `importlib.util` if unused; `_HAS_DUCKDB_ENGINE` in `test_dialects.py` is already removed by `ch04:t01`.
- Update `src/py/tests/unit/extensions/sqlalchemy/test_types.py:263` inside `test_vector_duckdb_ddl_distance_and_live_execution` from `create_engine("duckdb:///:memory:")` to `create_engine("duckdb+vtb:///:memory:")` so it uses Vertebra's built-in DuckDB dialect instead of `duckdb-engine`'s `sqlalchemy.dialects:duckdb` entry point.
- Import `SyncDuckDBDialect`, `AsyncDuckDBDialect`, `SyncBigQueryDialect`, `SyncSpannerDialect`, `SyncSpangresDialect`, and `AsyncSpangresDialect` unconditionally in those files.
- Update `test_sqlalchemy_vtb_dialect_nullpool_selection` (`src/py/tests/unit/extensions/sqlalchemy/test_dialects.py:1620-1639`) to assert `len(ALL_DIALECT_SCHEMES) == 48` and parametrize `db2.vtb`, `sybase.vtb`, and `databricks.vtb` alongside existing schemes.

## Test Matrix

- Unconditional execution of `test_types.py`, `test_dialects.py`, and `test_contracts.py` verifying all 48 dialect schemes and zero skipped dialect tests.

## Verification

- `uv run --no-sync ruff check src/py/tests/unit/extensions/sqlalchemy/test_types.py src/py/tests/unit/extensions/sqlalchemy/test_dialects.py src/py/tests/unit/db/driver/test_contracts.py`
- `uv run --no-sync mypy src/py/tests/unit/extensions/sqlalchemy/test_types.py src/py/tests/unit/extensions/sqlalchemy/test_dialects.py src/py/tests/unit/db/driver/test_contracts.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_types.py src/py/tests/unit/extensions/sqlalchemy/test_dialects.py src/py/tests/unit/db/driver/test_contracts.py -q --tb=short`

## Acceptance Criteria

- Zero references to `duckdb_engine`, `sqlalchemy_bigquery`, or `google.cloud.sqlalchemy_spanner` remain in `test_types.py`, `test_dialects.py`, or `test_contracts.py`.
- All tests in all three files pass unconditionally.
