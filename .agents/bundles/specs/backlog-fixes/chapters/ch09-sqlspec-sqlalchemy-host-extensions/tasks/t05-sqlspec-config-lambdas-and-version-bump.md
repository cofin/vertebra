---
type: Task
id: "ch09:t05"
chapter_id: ch09-sqlspec-sqlalchemy-host-extensions
title: "Replace per-call config lambdas in MySQL/SQLite and bump sqlspec>=0.76.2 (#503 part 1)"
description: "Replace per-call lambda value: value in mysql/core.py and sqlite/core.py with a module-level named helper and conditionally bump sqlspec>=0.76.2 in pyproject.toml and uv.lock when resolvable."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/core.py:66-120"
  - "src/py/vertebra/extensions/sqlspec/adapters/sqlite/core.py:83-119"
  - "pyproject.toml:235-250"
  - "uv.lock:5238-5242"
  - "uv.lock:6020-6024"
  - "uv.lock:6085-6089"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py:1-90"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py:1-90"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/core.py
  - pyproject.toml
  - uv.lock
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py
estimated_loc: 65
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e6d18d3b0
sources:
  - id: sqlspec-mysql-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mysql/core.py::driver_profile"
    title: "MySQL SQLSpec driver profile and type coercions"
  - id: sqlspec-sqlite-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/sqlite/core.py::driver_profile"
    title: "SQLite SQLSpec driver profile and type coercions"
  - id: pyproject
    resource: "repo:pyproject.toml"
    title: "Python package dependencies including sqlspec floor"
tags:
  - sqlspec
  - statement-config
  - mysql
  - sqlite
completed_at: 2026-12-17T00:09:42Z
blocked_reason: null
---

# Task ch09:t05 — Replace per-call config lambdas in MySQL/SQLite and bump sqlspec>=0.76.2 (#503 part 1)

## Objective & Scope Boundary

Replace `type(None): lambda value: value` in `mysql/core.py`[^sqlspec-mysql-core] and `sqlite/core.py`[^sqlspec-sqlite-core] with a module-level named helper so repeated `driver_profile()` / `build_statement_config()` calls produce equal `StatementConfig` objects and matching pipeline fingerprints, and conditionally bump `"sqlspec>=0.76.2"` in `pyproject.toml` (`[dependency-groups].test`) and `uv.lock` when `sqlspec 0.76.2` is resolvable from the configured index[^pyproject]. Covers part 1 of GitHub issue `#503`; `ch09:t06` handles Spanner session config reuse and `Proxy*Config` holder stripping.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/mysql/core.py:66-120` (`driver_profile`, `build_statement_config`)
- `src/py/vertebra/extensions/sqlspec/adapters/sqlite/core.py:83-119` (`driver_profile`, `default_statement_config`)
- `pyproject.toml:235-250` (`[dependency-groups].test` `sqlspec` pin)
- `uv.lock:5238-5242,6020-6024,6085-6089` (locked `sqlspec` package and specifier entries)
- `src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py:1-90`
- `src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py:1-90`

## Contracts & Edge Cases

- Add a module-level `def _identity(value: Any) -> Any: return value` (or shared helper in `statement.py` / local `_identity`) in `src/py/vertebra/extensions/sqlspec/adapters/mysql/core.py` and `src/py/vertebra/extensions/sqlspec/adapters/sqlite/core.py`, mapping `type(None): _identity` inside `driver_profile()`.
- Verify `driver_profile() == driver_profile()`, `build_statement_config(...) == build_statement_config(...)`, and `hash` / pipeline fingerprints match across repeated calls (with and without custom `json_serializer`).
- Conditional version bump: update `pyproject.toml:241` (`[dependency-groups].test`) from `"sqlspec>=0.76.1"` to `"sqlspec>=0.76.2"` and run `uv lock --upgrade-package sqlspec` so `uv.lock` stays in sync for CI `uv sync --frozen`. If `sqlspec 0.76.2` is not yet published or resolvable in the configured PyPI/index, leave `pyproject.toml:241` at `"sqlspec>=0.76.1"` and `uv.lock` untouched while keeping the MySQL/SQLite config-lambda fixes intact.

## Test Matrix

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py` and `src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py` verifying repeated `driver_profile()` and `build_statement_config(json_serializer=...)` calls return equal `StatementConfig` instances with identical `type_coercion_map[type(None)]` function identity and matching `StatementPipelineRegistry` cache keys.

## Verification

```bash
uv lock --check && uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/mysql/core.py src/py/vertebra/extensions/sqlspec/adapters/sqlite/core.py src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/mysql/core.py src/py/vertebra/extensions/sqlspec/adapters/sqlite/core.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py -q --tb=short
```

## Acceptance Criteria

- Issue `#503` MySQL, SQLite, and `pyproject.toml` criteria pass: zero per-call `lambda` allocations in `driver_profile()`, and `"sqlspec>=0.76.2"` pinned in `pyproject.toml` + `uv.lock` when resolvable (or `"sqlspec>=0.76.1"` preserved cleanly with `uv lock --check` passing if `0.76.2` is unavailable).
- `uv lock --check`, `ruff`, `mypy`, `test_mysql.py`, and `test_sqlite.py` pass with zero errors.

## Notes & Discoveries

- `pyproject.toml` (`[dependency-groups].test`) and `uv.lock` already had `sqlspec>=0.76.2` (`0.76.2`) resolved and passing `uv lock --check`.
- `sqlspec.core.DriverParameterProfile` inherits `object.__eq__` in `sqlspec 0.76.2`, so profile equivalence is checked through `custom_type_coercions` equality and `type(None)` function identity (`_identity`), while `StatementConfig` equality, `hash()`, and `StatementPipelineRegistry` cache keys match across repeated calls.
- Full `make lint` was not run because other `ch09` tasks are concurrently `in_progress` in this workspace; targeted `ruff check`, `ruff format --check`, `mypy`, `pyright`, `check_extras.py`, `check_package_metadata.py`, `uv lock --check`, and `pytest` passed on all touched files.
