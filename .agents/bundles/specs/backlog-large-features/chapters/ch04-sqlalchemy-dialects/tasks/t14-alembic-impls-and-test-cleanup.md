---
type: Task
id: "ch04:t14"
chapter_id: ch04-sqlalchemy-dialects
title: "Add Db2/Sybase/Databricks Alembic impls and drop legacy test skip guards (#401-#412)"
description: "Add DB2AlembicImpl, SybaseAlembicImpl, and DatabricksAlembicImpl to alembic/impl.py and alembic/__init__.py, and remove _HAS_DUCKDB_ENGINE and _HAS_SQLALCHEMY_GCP skip guards from test_alembic.py."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch04:t01"
  - "ch04:t03"
  - "ch04:t05"
  - "ch04:t13"
read_set:
  - "src/py/vertebra/extensions/sqlalchemy/alembic/impl.py:48-138"
  - "src/py/vertebra/extensions/sqlalchemy/alembic/__init__.py:1-35"
  - "src/py/tests/unit/extensions/sqlalchemy/test_alembic.py:42-80"
  - "src/py/tests/unit/extensions/sqlalchemy/test_alembic.py:223-260"
  - "src/py/tests/unit/extensions/sqlalchemy/test_alembic.py:333-341"
files:
  - src/py/vertebra/extensions/sqlalchemy/alembic/impl.py
  - src/py/vertebra/extensions/sqlalchemy/alembic/__init__.py
tests:
  - src/py/tests/unit/extensions/sqlalchemy/test_alembic.py
estimated_loc: 90
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca1af8b78
sources:
  - id: sa-alembic-impl
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/alembic/impl.py::DuckDBAlembicImpl"
    title: "Alembic DefaultImpl subclasses"
  - id: sa-alembic-init
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/alembic/__init__.py"
    title: "Alembic package exports"
  - id: alembic-test
    resource: "repo:src/py/tests/unit/extensions/sqlalchemy/test_alembic.py::test_alembic_impl_dialect_resolution_gcp"
    title: "Alembic dialect resolution unit tests"
tags:
  - sqlalchemy
  - alembic
  - db2
  - sybase
  - databricks
completed_at: 2026-12-17T20:53:15Z
blocked_reason: null
---

## Objective & Scope Boundary

Register `DB2AlembicImpl`, `SybaseAlembicImpl`, and `DatabricksAlembicImpl` in `src/py/vertebra/extensions/sqlalchemy/alembic/impl.py` [^sa-alembic-impl] and `alembic/__init__.py` [^sa-alembic-init], and remove all `_HAS_DUCKDB_ENGINE` and `_HAS_SQLALCHEMY_GCP` skip guards from `src/py/tests/unit/extensions/sqlalchemy/test_alembic.py` [^alembic-test].

Scope boundaries:
- Keep `BigQueryAlembicImpl`, `DuckDBAlembicImpl`, `SpannerAlembicImpl`, and `SpangresAlembicImpl` contracts intact.
- Omit `from __future__ import annotations` and inline `#` comments.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlalchemy/alembic/impl.py:48-138` — existing `DefaultImpl` classes [^sa-alembic-impl]
- `src/py/vertebra/extensions/sqlalchemy/alembic/__init__.py:1-35` — `__all__` exports [^sa-alembic-init]
- `src/py/tests/unit/extensions/sqlalchemy/test_alembic.py:42-80`, `223-260`, `333-341` — optional dialect guards [^alembic-test]

## Contracts & Edge Cases

- Add `DB2AlembicImpl(DefaultImpl)` (`__dialect__ = "db2"`, `transactional_ddl = True`), `SybaseAlembicImpl(DefaultImpl)` (`__dialect__ = "sybase"`, `transactional_ddl = True`), and `DatabricksAlembicImpl(DefaultImpl)` (`__dialect__ = "databricks"`, `transactional_ddl = False`) in `alembic/impl.py` and export them in `alembic/__init__.py`.
- In `test_alembic.py`, remove `_HAS_DUCKDB_ENGINE`, `_HAS_SQLALCHEMY_GCP`, `_DuckDBDialectStub`, and all `@pytest.mark.skipif(...)` decorators tied to `duckdb-engine` or `sqlalchemy-bigquery`/`sqlalchemy-spanner`.
- Assert `DefaultImpl.get_by_dialect(...)` resolves the matching `DefaultImpl` subclass for `SyncDuckDBDialect`, `SyncBigQueryDialect`, `SyncSpannerDialect`, `SyncSpangresDialect`, `SyncDB2Dialect`, `SyncSybaseDialect`, and `SyncDatabricksDialect`.

## Test Matrix

- Unconditional `test_alembic.py` execution covering `DuckDBAlembicImpl`, `BigQueryAlembicImpl`, `SpannerAlembicImpl`, `SpangresAlembicImpl`, `DB2AlembicImpl`, `SybaseAlembicImpl`, and `DatabricksAlembicImpl`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/extensions/sqlalchemy/alembic/ src/py/tests/unit/extensions/sqlalchemy/test_alembic.py`
- `uv run --no-sync mypy src/py/vertebra/extensions/sqlalchemy/alembic/ src/py/tests/unit/extensions/sqlalchemy/test_alembic.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_alembic.py -q --tb=short`

## Acceptance Criteria

- Alembic resolves `DefaultImpl` subclasses for all custom Vertebra dialects without third-party dialect packages.
- `ruff`, `mypy`, and `test_alembic.py` pass with zero skips.
