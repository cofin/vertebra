---
type: Task
id: "ch04:t17"
chapter_id: ch04-sqlalchemy-dialects
title: "Sync vertebra-server exclusions, check_extras.py, and core-wheel import boundaries (#401-#412)"
description: "Add db2.py, sybase.py, and databricks.py to vertebra-server Maturin excludes, drop old dialect packages from check_extras.py, and verify core-wheel import isolation in test_import_boundaries.py."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch04:t14"
  - "ch04:t15"
  - "ch04:t16"
read_set:
  - "src/rs/vertebra-http/pyproject.toml:101-133"
  - "tools/scripts/check_extras.py:32-90"
  - "src/py/tests/unit/test_import_boundaries.py:207-253"
files:
  - src/rs/vertebra-http/pyproject.toml
  - tools/scripts/check_extras.py
tests:
  - src/py/tests/unit/test_import_boundaries.py
estimated_loc: 80
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca1af8b78
sources:
  - id: server-pyproject
    resource: "repo:src/rs/vertebra-http/pyproject.toml"
    title: "vertebra-server Maturin wheel rules"
  - id: check-extras
    resource: "repo:tools/scripts/check_extras.py::find_extras_mismatches"
    title: "Optional import parity verifier"
  - id: import-boundaries
    resource: "repo:src/py/tests/unit/test_import_boundaries.py::test_top_level_packages_do_not_import_upward"
    title: "Core wheel and layer import boundary suite"
tags:
  - packaging
  - import-boundaries
  - wheel-split
completed_at: 2026-12-17T20:53:15Z
blocked_reason: null
---

## Objective & Scope Boundary

Keep the `#552` `vertebra-core` vs `vertebra-server` wheel boundary exact after adding `db2.py`, `sybase.py`, and `databricks.py` and removing `duckdb-engine`, `sqlalchemy-bigquery`, and `sqlalchemy-spanner` [^server-pyproject] [^check-extras] [^import-boundaries].

Scope boundaries:
- Do not modify `pyproject.toml` (owned by `ch04:t16`) or `[project.entry-points]` in `src/rs/vertebra-http/pyproject.toml` (already removed by `backlog-fixes` `ch12:t02`).
- Omit `from __future__ import annotations` and inline `#` comments.

## Bounded Read Manifest

- `src/rs/vertebra-http/pyproject.toml:101-133` — `[tool.maturin]` include/exclude lists [^server-pyproject]
- `tools/scripts/check_extras.py:32-90` — `_APP_PROVIDED_MODULES`, `_APP_PROVIDED_DISTS` [^check-extras]
- `src/py/tests/unit/test_import_boundaries.py:207-253` — subprocess isolation tests [^import-boundaries]

## Contracts & Edge Cases

- In `src/rs/vertebra-http/pyproject.toml`:
  - Add `"**/py/vertebra/extensions/sqlalchemy/dialects/db2.py"`, `"**/py/vertebra/extensions/sqlalchemy/dialects/sybase.py"`, and `"**/py/vertebra/extensions/sqlalchemy/dialects/databricks.py"` to `[tool.maturin].exclude` (matching the existing core dialect exclusions from `#552`) so `vertebra-server` never ships duplicate core dialect files.
- In `tools/scripts/check_extras.py`:
  - Remove `"duckdb_engine"`, `"google.cloud.sqlalchemy_spanner"`, and `"sqlalchemy_bigquery"` from `_APP_PROVIDED_MODULES`, and remove `"duckdb-engine"`, `"sqlalchemy-bigquery"`, and `"sqlalchemy-spanner"` from `_APP_PROVIDED_DISTS`.
- In `src/py/tests/unit/test_import_boundaries.py`:
  - Extend core-wheel subprocess isolation tests to verify `duckdb+vtb:///:memory:`, `bigquery+vtb://proj/ds`, `spanner+vtb://proj/inst/db`, `spangres+vtb://proj/inst/db`, `db2+vtb://host/db`, `sybase+vtb://host/db`, and `databricks+vtb://host?http_path=/sql/1.0/warehouses/w` resolve their dialects with `vertebra.framework`, `vertebra.server`, `vertebra.cli`, `duckdb_engine`, `sqlalchemy_bigquery`, and `google.cloud.sqlalchemy_spanner` blocked in `sys.modules`.

## Test Matrix

- `check_extras.py` exits `0` with zero mismatches.
- `test_import_boundaries.py` passes AST and subprocess isolation checks across all 6 chapter dialects.
- `test_extension_wheels.py` confirms core and server wheel manifests partition every `.py` file under `src/py/vertebra/extensions/` cleanly.

## Verification

- `uv run --no-sync ruff check tools/scripts/check_extras.py src/py/tests/unit/test_import_boundaries.py`
- `uv run --no-sync mypy tools/scripts/check_extras.py src/py/tests/unit/test_import_boundaries.py`
- `uv run --no-sync python tools/scripts/check_extras.py`
- `uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/build/packaging/test_extension_wheels.py -q --tb=short`

## Acceptance Criteria

- `vertebra-core` and `vertebra-server` wheel manifests partition all extension files with zero overlaps.
- `check_extras.py`, `test_import_boundaries.py`, and `test_extension_wheels.py` pass cleanly.
