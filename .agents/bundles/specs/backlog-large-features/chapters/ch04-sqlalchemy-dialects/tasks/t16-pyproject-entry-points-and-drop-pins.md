---
type: Task
id: "ch04:t16"
chapter_id: ch04-sqlalchemy-dialects
title: "Register 12 dialect entry points and drop third-party dialect pins in pyproject.toml and uv.lock (#401-#412)"
description: "Add db2, sybase, and databricks entry points to pyproject.toml, remove duckdb-engine, sqlalchemy-bigquery, and sqlalchemy-spanner from test dependencies and mypy overrides, refresh uv.lock, and update test_extension_wheels.py."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch04:t01"
  - "ch04:t03"
  - "ch04:t05"
  - "ch04:t13"
read_set:
  - "pyproject.toml:44-82"
  - "pyproject.toml:235-255"
  - "pyproject.toml:527-554"
  - "src/py/tests/unit/build/packaging/test_extension_wheels.py:14-45"
files:
  - pyproject.toml
  - uv.lock
tests:
  - src/py/tests/unit/build/packaging/test_extension_wheels.py
estimated_loc: 90
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca1af8b78
sources:
  - id: core-pyproject
    resource: "repo:pyproject.toml"
    title: "vertebra-core entry points, test dependencies, and mypy overrides"
  - id: ext-wheels-test
    resource: "repo:src/py/tests/unit/build/packaging/test_extension_wheels.py::test_pyproject_sqlalchemy_dialect_entry_points_set_is_complete"
    title: "SQLAlchemy dialect entry-point resolution tests"
tags:
  - packaging
  - pyproject
  - entry-points
  - uv-lock
completed_at: 2026-12-17T20:53:15Z
blocked_reason: null
---

## Objective & Scope Boundary

Update `pyproject.toml` [^core-pyproject], `uv.lock`, and `src/py/tests/unit/build/packaging/test_extension_wheels.py` [^ext-wheels-test] to register the 12 new `sqlalchemy.dialects` entry points (`db2`, `sybase`, `databricks`) and remove `duckdb-engine`, `sqlalchemy-bigquery`, and `sqlalchemy-spanner` completely.

Scope boundaries:
- Do not modify `[project.dependencies]` on `vertebra-core` or `src/rs/vertebra-http/pyproject.toml` (owned by `ch04:t17`).
- Omit `from __future__ import annotations` and inline `#` comments.

## Bounded Read Manifest

- `pyproject.toml:44-82`, `235-255`, `527-554` — `[project.entry-points."sqlalchemy.dialects"]`, `[dependency-groups].test`, `[[tool.mypy.overrides]]` [^core-pyproject]
- `src/py/tests/unit/build/packaging/test_extension_wheels.py:14-45` — `test_pyproject_sqlalchemy_dialect_entry_points_set_is_complete`, `test_pyproject_sqlalchemy_dialect_entry_points_resolve` [^ext-wheels-test]

## Contracts & Edge Cases

- In `pyproject.toml`:
  - Add 12 entries to `[project.entry-points."sqlalchemy.dialects"]`:
    - `db2.{vertebra,vtb}` -> `vertebra.extensions.sqlalchemy.dialects.db2:SyncDB2Dialect`
    - `db2.{vertebra_async,vtb_async}` -> `vertebra.extensions.sqlalchemy.dialects.db2:AsyncDB2Dialect`
    - `sybase.{vertebra,vtb}` -> `vertebra.extensions.sqlalchemy.dialects.sybase:SyncSybaseDialect`
    - `sybase.{vertebra_async,vtb_async}` -> `vertebra.extensions.sqlalchemy.dialects.sybase:AsyncSybaseDialect`
    - `databricks.{vertebra,vtb}` -> `vertebra.extensions.sqlalchemy.dialects.databricks:SyncDatabricksDialect`
    - `databricks.{vertebra_async,vtb_async}` -> `vertebra.extensions.sqlalchemy.dialects.databricks:AsyncDatabricksDialect`
  - Remove `"duckdb-engine; python_version < '3.14'"`, `"sqlalchemy-bigquery; python_version < '3.14'"`, and `"sqlalchemy-spanner; python_version < '3.14'"` from `[dependency-groups].test`.
  - Remove `"sqlalchemy_bigquery"`, `"sqlalchemy_bigquery.*"`, `"google.cloud.sqlalchemy_spanner"`, and `"google.cloud.sqlalchemy_spanner.*"` from `[[tool.mypy.overrides]]`.
- Regenerate `uv.lock` via `uv lock` so lockfile metadata stays in sync with `pyproject.toml` without touching unrelated package pins.
- Update `src/py/tests/unit/build/packaging/test_extension_wheels.py` lines 21 and 29 to expect all `12` engines (`"postgresql"`, `"oracle"`, `"mysql"`, `"sqlite"`, `"mssql"`, `"duckdb"`, `"bigquery"`, `"spanner"`, `"spangres"`, `"db2"`, `"sybase"`, `"databricks"` -> `48` entry points).

## Test Matrix

- `test_extension_wheels.py` resolves all `48` dialect entry points from `pyproject.toml` and verifies exact engine/suffix coverage.

## Verification

- `uv lock --check`
- `uv run --no-sync ruff check src/py/tests/unit/build/packaging/test_extension_wheels.py`
- `uv run --no-sync python tools/scripts/check_package_metadata.py`
- `uv run --no-sync pytest src/py/tests/unit/build/packaging/test_extension_wheels.py -q --tb=short`

## Acceptance Criteria

- `pyproject.toml` declares `48` `sqlalchemy.dialects` entry points and zero references to `duckdb-engine`, `sqlalchemy-bigquery`, or `sqlalchemy-spanner`.
- `uv lock --check`, `check_package_metadata.py`, and `test_extension_wheels.py` pass.
