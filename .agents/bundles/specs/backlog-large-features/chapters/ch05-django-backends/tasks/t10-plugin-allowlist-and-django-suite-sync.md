---
type: Task
id: "ch05:t10"
chapter_id: ch05-django-backends
title: "Enable DuckDB, BigQuery, Spanner, and MSSQL in VertebraPlugin and sync canonical Django tests"
description: "Remove bigquery, duckdb, and mssql from VertebraPlugin._UNSUPPORTED_VERTEBRA_BACKENDS in plugin.py and update test_plugin.py and test_orm.py to verify all 8 Vertebra Django backends without driver shims or django-google-spanner."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch05:t02"
  - "ch05:t04"
  - "ch05:t06"
  - "ch05:t09"
read_set:
  - "src/py/vertebra/extensions/django/plugin.py:24-30"
  - "src/py/vertebra/extensions/django/plugin.py:291-306"
  - "src/py/tests/unit/extensions/django/test_plugin.py:343-350"
  - "src/py/tests/unit/extensions/django/test_orm.py:39-56"
  - "src/py/tests/unit/extensions/django/test_orm.py:85-134"
  - "src/py/tests/unit/extensions/django/test_orm.py:261-291"
  - "src/py/tests/unit/extensions/django/test_orm.py:574-647"
  - "src/py/tests/unit/extensions/django/test_orm.py:1453-1573"
files:
  - src/py/vertebra/extensions/django/plugin.py
tests:
  - src/py/tests/unit/extensions/django/test_plugin.py
  - src/py/tests/unit/extensions/django/test_orm.py
estimated_loc: 110
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: f2ff9008b
sources:
  - id: django-plugin
    resource: "repo:src/py/vertebra/extensions/django/plugin.py::VertebraPlugin"
    title: "VertebraPlugin Django settings validator"
  - id: django-plugin-tests
    resource: "repo:src/py/tests/unit/extensions/django/test_plugin.py"
    title: "Canonical VertebraPlugin unit test suite"
  - id: django-orm-tests
    resource: "repo:src/py/tests/unit/extensions/django/test_orm.py"
    title: "Canonical Django ORM and DatabaseWrapper unit test suite"
tags:
  - django
  - plugin
  - tests
  - regression
---

## Objective & Scope Boundary

Enable the newly implemented `duckdb`, `bigquery`, `spanner`, and `mssql` Django backends in `VertebraPlugin` (`src/py/vertebra/extensions/django/plugin.py`), update `src/py/tests/unit/extensions/django/test_plugin.py`, and update `src/py/tests/unit/extensions/django/test_orm.py` to remove stale `django-google-spanner` assertions while covering all new backends and cursor wrappers.

## Bounded Read Manifest

- `src/py/vertebra/extensions/django/plugin.py:24-30` and `291-306` — `_UNSUPPORTED_VERTEBRA_BACKENDS` and `_validate_settings`.
- `src/py/tests/unit/extensions/django/test_plugin.py:343-350` — `test_unsupported_django_backends_raise_error`.
- `src/py/tests/unit/extensions/django/test_orm.py:39-56` — backend and cursor wrapper imports.
- `src/py/tests/unit/extensions/django/test_orm.py:85-134` — Spanner `django-google-spanner` `MissingDependencyError` test and monkeypatch.
- `src/py/tests/unit/extensions/django/test_orm.py:261-291` — `test_django_db_backends_never_inject_driver_shims`.
- `src/py/tests/unit/extensions/django/test_orm.py:574-647` — `test_django_db_wrapper_is_usable_and_set_autocommit`.
- `src/py/tests/unit/extensions/django/test_orm.py:1453-1573` — `test_django_backend_cursor_wrappers_use_slots_and_direct_forwarding`.

## Contracts & Edge Cases

- **`src/py/vertebra/extensions/django/plugin.py`**:
  - Clear `_UNSUPPORTED_VERTEBRA_BACKENDS: tuple[str, ...] = ()` (or remove the unsupported check while keeping `_validate_settings` clean for `VertebraPlugin.setup`), so `vertebra.extensions.django.db.backends.{duckdb,bigquery,spanner,mssql}` all pass settings validation.
- **`src/py/tests/unit/extensions/django/test_plugin.py`**:
  - Replace `test_unsupported_django_backends_raise_error` (`bigquery`, `duckdb`, `mssql`) with `test_vertebra_django_backends_accepted_by_plugin` parametrizing across `["bigquery", "duckdb", "mssql", "spanner"]` and verifying `VertebraPlugin(settings=...)` succeeds.
- **`src/py/tests/unit/extensions/django/test_orm.py`**:
  - In `test_django_backends_and_shared_provider_fingerprinting`: remove the `MissingDependencyError` expectation and `ensure_module` monkeypatch for `django_spanner.base`, and assert `SpannerDatabaseWrapper` initializes cleanly while `sys.modules["django_spanner"]` and `sys.modules["django_spanner.base"]` are `None`.
  - In `test_django_db_backends_never_inject_driver_shims`: extend the subprocess import list with `duckdb`, `bigquery`, `spanner`, and `mssql`, verifying `MySQLdb`, `oracledb`, `psycopg`, `psycopg2`, `django_spanner`, and `duckdb_engine` stay absent from `sys.modules`.
  - In `test_django_db_wrapper_is_usable_and_set_autocommit`: remove the `django_spanner` `ModuleType` monkeypatch and add `DuckDBDatabaseWrapper`, `BigQueryDatabaseWrapper`, and `MSSQLDatabaseWrapper` to the parametrized matrix (`SELECT 1`).
  - In `test_django_backend_cursor_wrappers_use_slots_and_direct_forwarding`: add `DuckDBCursorWrapper`, `BigQueryCursorWrapper`, `SpangresCursorWrapper`, and `MSSQLCursorWrapper` alongside `MySQLCursorWrapper`, `OracleCursorWrapper`, and `SpannerCursorWrapper` (all declaring `__slots__ = ()` so `src/py/tests/unit/extensions/django/test_orm.py:1547` passes unchanged), and add `BigQueryCursorWrapper` to the `_named_param_keys` cache-hit check at `src/py/tests/unit/extensions/django/test_orm.py:1560`.

## Test Matrix

- All existing and new tests across `src/py/tests/unit/extensions/django/` (`test_plugin.py`, `test_orm.py`, `test_duckdb_backend.py`, `test_bigquery_backend.py`, `test_spanner_backend.py`, `test_mssql_backend.py`, `test_cache.py`, `test_storage.py`, `test_tasks.py`) pass in one quiet pytest invocation.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/django src/py/tests/unit/extensions/django && uv run --no-sync ruff format --check src/py/vertebra/extensions/django src/py/tests/unit/extensions/django && uv run --no-sync mypy src/py/vertebra/extensions/django src/py/tests/unit/extensions/django && uv run --no-sync pytest src/py/tests/unit/extensions/django -q --tb=short
```

## Acceptance Criteria

- [x] `VertebraPlugin` accepts `duckdb`, `bigquery`, `spanner`, and `mssql` Django backends.
- [x] `test_orm.py` and `test_plugin.py` contain zero stale `django-google-spanner` or unsupported-backend failures, and verify all 8 Vertebra Django backends inject zero driver shims.
- [x] Entire `src/py/tests/unit/extensions/django` suite, `ruff`, and `mypy` pass with zero errors.
