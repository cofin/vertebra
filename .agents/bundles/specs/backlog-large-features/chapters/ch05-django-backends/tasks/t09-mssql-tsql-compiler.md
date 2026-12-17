---
type: Task
id: "ch05:t09"
chapter_id: ch05-django-backends
title: "Issue #407: Implement T-SQL SQLCompiler, SQLInsertCompiler, and identity handling"
description: "Add mssql/compiler.py with ORDER BY (SELECT NULL) pagination fallback, INSERT ... OUTPUT INSERTED.[col] placement before VALUES, and SET IDENTITY_INSERT wrapping, and wire MSSQLOperations.compiler_module."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch05:t08"
read_set:
  - "src/py/vertebra/extensions/django/db/backends/mssql/operations.py:1-150"
  - "src/py/vertebra/extensions/django/db/backends/mssql/base.py:1-160"
  - "src/py/tests/unit/extensions/django/test_mssql_backend.py:1-180"
files:
  - src/py/vertebra/extensions/django/db/backends/mssql/compiler.py
  - src/py/vertebra/extensions/django/db/backends/mssql/operations.py
tests:
  - src/py/tests/unit/extensions/django/test_mssql_backend.py
estimated_loc: 210
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: f2ff9008b
sources:
  - id: mssql-config
    resource: "repo:src/py/vertebra/db/adapters/mssql/config.py::MSSQLConfig"
    title: "SQL Server TDS 7.4 configuration"
tags:
  - django
  - mssql
  - compiler
  - tsql
---

## Objective & Scope Boundary

Implement `src/py/vertebra/extensions/django/db/backends/mssql/compiler.py` (`SQLCompiler`, `SQLInsertCompiler`, `SQLUpdateCompiler`, `SQLDeleteCompiler`, `SQLAggregateCompiler`), wire `MSSQLOperations.compiler_module = "vertebra.extensions.django.db.backends.mssql.compiler"` in `operations.py`, and add Django ORM query/insert SQL compiler tests in `src/py/tests/unit/extensions/django/test_mssql_backend.py` (`#407` part 3).

## Bounded Read Manifest

- `src/py/vertebra/extensions/django/db/backends/mssql/operations.py:1-150` — `MSSQLOperations.limit_offset_sql`, `returning_columns`, `compiler_module`.
- `src/py/vertebra/extensions/django/db/backends/mssql/base.py:1-160` — `MSSQLFeatures` and `data_types_suffix`.
- `src/py/tests/unit/extensions/django/test_mssql_backend.py:1-180` — existing MSSQL backend tests.

## Symbol & Signature Contracts

- **`src/py/vertebra/extensions/django/db/backends/mssql/compiler.py`**:
  - Lazy-import base compiler classes (`BaseSQLCompiler`, `BaseSQLInsertCompiler`, `BaseSQLUpdateCompiler`, `BaseSQLDeleteCompiler`, `BaseSQLAggregateCompiler`) from `django.db.models.sql.compiler` via `ensure_module(..., package="django")` with `if TYPE_CHECKING:` type declarations.
  - `SQLCompiler(BaseSQLCompiler)`:
    - `as_sql(with_limits: bool = True, with_col_aliases: bool = False) -> tuple[str, tuple[Any, ...]]`: when `with_limits and self.query.is_sliced` and `not self.get_order_by()` (for example, `Model.objects.all()[:10]` or `[5:15]` with no `.order_by()`), inject `ORDER BY (SELECT NULL)` immediately before the `OFFSET ... ROWS` clause emitted by `limit_offset_sql` (never rely on raw SQL `"ORDER BY"` substring checks, which misclassify subqueries or string literals). Rely on `MSSQLFeatures.has_select_for_update = False` for `FOR UPDATE` handling without adding any custom compiler hook.
  - `SQLInsertCompiler(BaseSQLInsertCompiler)`:
    - `as_sql() -> list[tuple[str, tuple[Any, ...]]]`: when `self.returning_fields` is non-empty, emit `INSERT INTO [table] ([cols]) OUTPUT INSERTED.[pk_col] VALUES (...)` (or `DEFAULT VALUES` when inserting zero columns) instead of trailing `RETURNING`.
    - `execute_sql(returning_fields: Any = None) -> list[Any]`: detect when explicit values are supplied for an `AutoField` / `BigAutoField` / `SmallAutoField` primary key on `self.query.fields`, bracket execution with `SET IDENTITY_INSERT [table] ON` before `INSERT` and `SET IDENTITY_INSERT [table] OFF` in `finally:`.
  - `SQLUpdateCompiler(BaseSQLUpdateCompiler)`, `SQLDeleteCompiler(BaseSQLDeleteCompiler)`, `SQLAggregateCompiler(BaseSQLAggregateCompiler)`.
- **`src/py/vertebra/extensions/django/db/backends/mssql/operations.py`**:
  - Set `compiler_module = "vertebra.extensions.django.db.backends.mssql.compiler"`.

## Edge Cases & Error Semantics

- **`OFFSET ... FETCH` without `ORDER BY`**: SQL Server fails with a syntax error if `OFFSET N ROWS` appears without `ORDER BY`. `SQLCompiler` must check `not self.get_order_by()` on sliced queries (avoiding raw SQL substring matching that misclassifies subqueries or string literals containing `"ORDER BY"`) and emit `ORDER BY (SELECT NULL)` before `OFFSET`.
- **`SET IDENTITY_INSERT` cleanup**: `execute_sql` must always emit `SET IDENTITY_INSERT [table] OFF` inside a `finally:` block so a failing explicit-ID insert never leaves identity insert enabled on the session.
- **No `OUTPUT INSERTED` duplication**: Because `SQLInsertCompiler.as_sql()` places `OUTPUT INSERTED.[col]` before `VALUES`, ensure Django 6.0 `BaseSQLInsertCompiler`'s trailing `ops.returning_columns(self.returning_fields)` fragment is not appended after `VALUES`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/django/test_mssql_backend.py`:
  - `test_mssql_compiler_pagination_and_order_by`: build Django `Query` / `QuerySet` slices (`[:5]` and `[10:20]`) with and without `.order_by("name")` using `MSSQLDatabaseWrapper` + `MSSQLOperations.compiler("SQLCompiler")`, asserting `ORDER BY (SELECT NULL) OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY` when un-ordered and preserving `ORDER BY [t].[name]` when ordered.
  - `test_mssql_insert_compiler_output_inserted_and_identity_insert`: verify `SQLInsertCompiler.as_sql()` emits `INSERT INTO [...] ([...]) OUTPUT INSERTED.[id] VALUES (%s)` and `execute_sql()` wraps explicit identity primary key inserts with `SET IDENTITY_INSERT [...] ON` and `SET IDENTITY_INSERT [...] OFF`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/django/db/backends/mssql src/py/tests/unit/extensions/django/test_mssql_backend.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/django/db/backends/mssql src/py/tests/unit/extensions/django/test_mssql_backend.py && uv run --no-sync mypy src/py/vertebra/extensions/django/db/backends/mssql src/py/tests/unit/extensions/django/test_mssql_backend.py && uv run --no-sync pytest src/py/tests/unit/extensions/django/test_mssql_backend.py -q --tb=short
```

## Acceptance Criteria

- [x] `MSSQLOperations.compiler_module` resolves `mssql/compiler.py` (`SQLCompiler`, `SQLInsertCompiler`, `SQLUpdateCompiler`, `SQLDeleteCompiler`, `SQLAggregateCompiler`).
- [x] Sliced queries without `ORDER BY` emit `ORDER BY (SELECT NULL)` before `OFFSET ... ROWS`, and inserts place `OUTPUT INSERTED` before `VALUES` with `SET IDENTITY_INSERT` handling.
- [x] `test_mssql_backend.py`, `ruff`, and `mypy` pass offline with zero errors.

## Notes & Discoveries

Live SQL Server query execution for T-SQL compiler output is deferred to `ch07-live-cloud-and-db-tests` (`#415` `Refs`).
