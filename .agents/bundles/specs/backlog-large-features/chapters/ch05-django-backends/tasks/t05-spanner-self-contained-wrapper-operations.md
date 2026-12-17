---
type: Task
id: "ch05:t05"
chapter_id: ch05-django-backends
title: "Issue #406: Make Spanner DatabaseWrapper self-contained with dual-dialect cursor and operations"
description: "Remove django-google-spanner dependency from spanner/base.py, export DatabaseWrapper in spanner/__init__.py, add Spangres $1 and GoogleSQL @p0 cursor translation, and implement SpannerFeatures, Client, Validation, Creation, and Operations."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/django/db/backends/spanner/__init__.py:1-1"
  - "src/py/vertebra/extensions/django/db/backends/spanner/base.py:1-136"
  - "src/py/vertebra/extensions/django/db/backends/_cursor.py:14-119"
  - "src/py/vertebra/db/adapters/spanner/config.py:28-200"
  - "src/py/vertebra/db/adapters/spanner/core.py:189-235"
files:
  - src/py/vertebra/extensions/django/db/backends/spanner/__init__.py
  - src/py/vertebra/extensions/django/db/backends/spanner/base.py
  - src/py/vertebra/extensions/django/db/backends/spanner/operations.py
tests:
  - src/py/tests/unit/extensions/django/test_spanner_backend.py
estimated_loc: 245
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: f2ff9008b
sources:
  - id: django-spanner-base
    resource: "repo:src/py/vertebra/extensions/django/db/backends/spanner/base.py::DatabaseWrapper"
    title: "Existing Django Spanner DatabaseWrapper"
  - id: spanner-config
    resource: "repo:src/py/vertebra/db/adapters/spanner/config.py::SpannerConfig"
    title: "Spanner configuration and GoogleSQL/Spangres dialect fields"
tags:
  - django
  - spanner
  - spangres
  - operations
---

## Objective & Scope Boundary

Eliminate the `django-google-spanner` (`django_spanner.base`) runtime dependency from `src/py/vertebra/extensions/django/db/backends/spanner/base.py` (`#406` part 1), export `DatabaseWrapper` from `spanner/__init__.py`, support both GoogleSQL (`@p0` via `SpannerCursorWrapper`) and Spangres (`$1` / `p1..pN` via `SpangresCursorWrapper`) in `DatabaseWrapper`, and implement `SpannerFeatures`, `SpannerClient`, `SpannerValidation`, `SpannerCreation`, and `SpannerOperations`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/django/db/backends/spanner/__init__.py:1-1` — current empty init module.
- `src/py/vertebra/extensions/django/db/backends/spanner/base.py:1-136` — existing `SpannerCursorWrapper`, `DatabaseWrapper`, and `ensure_module("django_spanner.base")` call to remove.
- `src/py/vertebra/extensions/django/db/backends/_cursor.py:14-119` — `_NamedFormatCursorWrapper` and `bind_named_args`.
- `src/py/vertebra/db/adapters/spanner/config.py:28-200` — `SpannerConfig` and `from_dsn`.
- `src/py/vertebra/db/adapters/spanner/core.py:189-235` — `SpannerCore._encode_parameters_payload` parameter naming (`p1`, `p2` for Spangres).

## Symbol & Signature Contracts

- **`src/py/vertebra/extensions/django/db/backends/spanner/__init__.py`**:
  - Export `DatabaseWrapper` in `__all__ = ("DatabaseWrapper",)`.
- **`src/py/vertebra/extensions/django/db/backends/spanner/operations.py`**:
  - `SpannerOperations(BaseDatabaseOperations)`:
    - `compiler_module = "django.db.models.sql.compiler"`
    - Helper `_is_spangres() -> bool` checking `getattr(self.connection, "dialect", "googlesql") == "spangres"`.
    - `max_name_length() -> int`: return `128`
    - `quote_name(name: str) -> str`: wrap in `"..."` for Spangres or `` `...` `` for GoogleSQL.
    - `no_limit_value() -> None`: return `None`.
    - `limit_offset_sql(low_mark: int, high_mark: int | None) -> str`: emit `LIMIT {n}` / `OFFSET {m}`.
    - `returning_columns(self, fields: Any) -> tuple[str, tuple[Any, ...]]`: return `("", ())` when `not fields`; emit `RETURNING "table"."col", ...` for Spangres and `` THEN RETURN `col`, ... `` for GoogleSQL matching Django 6.0 `BaseDatabaseOperations.returning_columns`.
    - `date_extract_sql`, `datetime_extract_sql`, `date_trunc_sql`, `datetime_trunc_sql`, `time_trunc_sql`: emit GoogleSQL `EXTRACT(... FROM ...)` / `DATE_TRUNC(..., ...)` / `TIMESTAMP_TRUNC(..., ...)` or Spangres `EXTRACT(... FROM ...)` / `DATE_TRUNC(%s, ...)`.
    - `regex_lookup(lookup_type: str) -> str`: emit `~` / `~*` for Spangres and `REGEXP_CONTAINS(%s, %s)` for GoogleSQL.
    - `sql_flush`, `format_for_duration_arithmetic`, `fk_on_delete_sql` (`ON DELETE CASCADE` / `ON DELETE NO ACTION`), `prep_for_iexact_query`.
- **`src/py/vertebra/extensions/django/db/backends/spanner/base.py`**:
  - Remove `ensure_module("django_spanner.base", package="django-google-spanner")` completely (zero `django_spanner` imports or shims).
  - Keep `SpannerCursorWrapper(_NamedFormatCursorWrapper)` (`__slots__ = ()`, `_param_prefix = "p"`) for GoogleSQL (`%s` -> `@p0, @p1`, `{"p0": ..., "p1": ...}` via `_format_to_spanner`) so `SpannerCursorWrapper.__dict__["__slots__"] == ()` and existing GoogleSQL callers stay unchanged.
  - Add `SpangresCursorWrapper(_FormatCursorWrapper)` (`__slots__ = ()`, exported in `spanner/base.py` `__all__`) for Spangres:
    - Implement a local `@functools.lru_cache(maxsize=2048)` `_format_to_spangres(sql: str) -> tuple[str, int]` 1-based scanner (do not delegate to `translate_format_placeholders`, which is 0-based and locked in `backends/__init__.py`): skip `'...'` strings (`''` escapes), `"..."` identifiers (`""` escapes), `--` comments, and `/* */` comments; translate `%s` -> `$1, $2, ...` and `%%` -> `%`.
    - Override `execute(self, query: str, args: Any = None)` and `executemany(self, query: str, args: Any)` to bind positional sequence parameters to 1-based `{"p1": v0, "p2": v1, ...}` via a local `@functools.lru_cache(maxsize=256)` `_spangres_param_keys(length: int) -> tuple[str, ...]` helper (`SpannerCore._encode_parameters_payload` expects `p1, p2` keys for `$1, $2`).
  - `SpannerClient(BaseDatabaseClient)`, `SpannerValidation(BaseDatabaseValidation)`, `SpannerCreation(BaseDatabaseCreation)` (overriding `_create_test_db` and `_destroy_test_db`).
  - `SpannerFeatures(BaseDatabaseFeatures)`: `supports_transactions` (`@cached_property` returning `True`), `uses_savepoints = False`, `can_rollback_ddl = False`, `supports_foreign_keys = True`, `can_return_columns_from_insert = True`, `can_return_rows_from_bulk_insert = True`, `has_native_json_field = True`, `supports_paramstyle_pyformat = False`.
  - `DatabaseWrapper(DatabaseWrapperMixin, BaseDatabaseWrapper)`:
    - Expose `@property def dialect(self) -> Literal["googlesql", "spangres"]` resolving from `OPTIONS["dialect"]`, `DIALECT`, or `dsn` (`spangres://`).
    - Wire `client_class = SpannerClient`, `creation_class = SpannerCreation`, `features_class = SpannerFeatures`, `ops_class = SpannerOperations`, `validation_class = SpannerValidation`.
    - Provide `data_types` property/dict covering all standard Django fields for both dialects:
      - GoogleSQL: `AutoField`/`BigAutoField`/`SmallAutoField`/`IntegerField`/`BigIntegerField`/`SmallIntegerField`/`PositiveIntegerField`/`PositiveBigIntegerField`/`PositiveSmallIntegerField` -> `INT64`, `BooleanField` -> `BOOL`, `CharField`/`FileField`/`FilePathField`/`SlugField` -> `STRING(%(max_length)s)`, `TextField` -> `STRING(MAX)`, `BinaryField` -> `BYTES(MAX)`, `DateField` -> `DATE`, `DateTimeField` -> `TIMESTAMP`, `TimeField` -> `STRING(32)`, `DecimalField` -> `NUMERIC`, `DurationField` -> `INT64`, `FloatField` -> `FLOAT64`, `IPAddressField` -> `STRING(15)`, `GenericIPAddressField` -> `STRING(39)`, `JSONField` -> `JSON`, `UUIDField` -> `STRING(36)`.
      - Spangres: `AutoField`/`BigAutoField`/`SmallAutoField`/`IntegerField`/`BigIntegerField`/`SmallIntegerField`/`PositiveIntegerField`/`PositiveBigIntegerField`/`PositiveSmallIntegerField` -> `bigint`, `BooleanField` -> `boolean`, `CharField`/`FileField`/`FilePathField`/`SlugField` -> `varchar(%(max_length)s)`, `TextField` -> `text`, `BinaryField` -> `bytea`, `DateField` -> `date`, `DateTimeField` -> `timestamptz`, `TimeField` -> `varchar(32)`, `DecimalField` -> `numeric`, `DurationField` -> `bigint`, `FloatField` -> `double precision`, `IPAddressField` -> `varchar(15)`, `GenericIPAddressField` -> `varchar(39)`, `JSONField` -> `jsonb`, `UUIDField` -> `varchar(36)`.
    - `create_cursor(name=None)` returns `SpangresCursorWrapper(self.connection.cursor())` when `self.dialect == "spangres"` else `SpannerCursorWrapper(self.connection.cursor())`.
    - `get_database_version()` returns `(1, 0)` (or queries `SELECT 1`).

## Edge Cases & Error Semantics

- **Backward compatibility of `SpannerCursorWrapper(cur)`**: Keeping `SpannerCursorWrapper` slotted with `__slots__ = ()` for GoogleSQL (`SELECT @p0, @p1`, `{"p0": 1, "p1": 2}`) preserves `test_orm.py` slot assertions and direct `SpannerCursorWrapper(_RecCursor())` calls.
- **Spangres `$1` 1-based indexing**: Spanner PostgreSQL interface uses `$1, $2` (1-based) and `SpannerCore` maps positional/named keys `p1, p2`; `SpangresCursorWrapper(cur)` must emit `$1, $2` with `{"p1": v0, "p2": v1}` on both `execute` and `executemany` without modifying locked `backends/__init__.py` or `backends/_cursor.py`.
- **Zero `django-google-spanner` references**: Setting `sys.modules["django_spanner"] = None` must not affect `SpannerDatabaseWrapper` initialization.

## Public-Seam Test Blueprint

- In `src/py/tests/unit/extensions/django/test_spanner_backend.py`:
  - `test_spanner_initializes_without_django_google_spanner`: block `django_spanner` and `django_spanner.base` in `sys.modules`, instantiate `SpannerDatabaseWrapper` for both `googlesql` and `spangres`, verify `get_connection_params()` and `DatabaseWrapper` attributes (`client_class`, `ops_class`, `features_class`, `creation_class`, `validation_class`).
  - `test_spanner_dual_dialect_cursor_wrappers`: verify `@p0`/`p0` binding on `SpannerCursorWrapper` (`googlesql`) and `$1`/`p1` 1-based binding on `SpangresCursorWrapper` (`spangres`) for both `execute` and `executemany`, plus comment/literal preservation and `__slots__ == ()`.
  - `test_spanner_operations_and_features_both_dialects`: verify `quote_name`, `returning_columns` (`THEN RETURN` vs `RETURNING`), `date_extract_sql`, `date_trunc_sql`, `regex_lookup`, complete `data_types` coverage for both dialects (including integer, positive-integer, file, slug, and IP fields), and `SpannerFeatures`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/django/db/backends/spanner src/py/tests/unit/extensions/django/test_spanner_backend.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/django/db/backends/spanner src/py/tests/unit/extensions/django/test_spanner_backend.py && uv run --no-sync mypy src/py/vertebra/extensions/django/db/backends/spanner src/py/tests/unit/extensions/django/test_spanner_backend.py && uv run --no-sync pytest src/py/tests/unit/extensions/django/test_spanner_backend.py -q --tb=short
```

## Acceptance Criteria

- [x] `SpannerDatabaseWrapper` initializes and connects without `django-google-spanner` installed.
- [x] `SpannerOperations`, `SpannerFeatures`, and `SpannerCursorWrapper` support both GoogleSQL and Spangres dialects.
- [x] `test_spanner_backend.py`, `ruff`, and `mypy` pass offline with zero errors.

## Notes & Discoveries

Verified `SpannerCore._encode_parameters_payload` maps positional parameters to `p1, p2, ...` and `vertebra-spanner/src/client.rs` rewrites `$1..$N` to `@p1..@pN` in GoogleSQL mode while preserving `$1..$N` in Spangres mode.
