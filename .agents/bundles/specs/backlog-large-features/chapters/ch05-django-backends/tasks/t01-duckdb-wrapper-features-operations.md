---
type: Task
id: "ch05:t01"
chapter_id: ch05-django-backends
title: "Issue #402: Implement DuckDB DatabaseWrapper, cursor wrapper, features, and operations"
description: "Create the self-contained Django DuckDB backend package with DatabaseWrapper, DuckDBCursorWrapper (%s to ?), DuckDBFeatures, DuckDBClient, DuckDBValidation, DuckDBCreation, and DuckDBOperations over DuckDBConfig."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/django/db/backends/__init__.py:71-127"
  - "src/py/vertebra/extensions/django/db/backends/__init__.py:204-264"
  - "src/py/vertebra/extensions/django/db/backends/__init__.py:377-464"
  - "src/py/vertebra/extensions/django/db/backends/_cursor.py:14-81"
  - "src/py/vertebra/extensions/django/db/backends/postgresql/base.py:46-125"
  - "src/py/vertebra/extensions/django/db/backends/sqlite3/base.py:22-67"
  - "src/py/vertebra/db/adapters/duckdb/config.py:193-301"
files:
  - src/py/vertebra/extensions/django/db/backends/duckdb/__init__.py
  - src/py/vertebra/extensions/django/db/backends/duckdb/base.py
  - src/py/vertebra/extensions/django/db/backends/duckdb/operations.py
tests:
  - src/py/tests/unit/extensions/django/test_duckdb_backend.py
estimated_loc: 230
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: f2ff9008b
sources:
  - id: duckdb-config
    resource: "repo:src/py/vertebra/db/adapters/duckdb/config.py::DuckDBConfig"
    title: "DuckDB engine configuration struct"
  - id: django-backends-mixin
    resource: "repo:src/py/vertebra/extensions/django/db/backends/__init__.py::DatabaseWrapperMixin"
    title: "Shared Django DatabaseWrapperMixin"
  - id: django-cursor-base
    resource: "repo:src/py/vertebra/extensions/django/db/backends/_cursor.py::_FormatCursorWrapper"
    title: "Base slotted DB-API cursor wrapper"
tags:
  - django
  - duckdb
  - dbapi
  - operations
---

## Objective & Scope Boundary

Implement the core Django DuckDB database backend (`#402` part 1) under `src/py/vertebra/extensions/django/db/backends/duckdb/` (`__init__.py`, `base.py`, `operations.py`) with unit and live `:memory:` tests in `src/py/tests/unit/extensions/django/test_duckdb_backend.py`. Keep all DuckDB helpers local to `backends/duckdb/` with zero cross-adapter helper modules or `duckdb-engine` shims.

## Bounded Read Manifest

- `src/py/vertebra/extensions/django/db/backends/__init__.py:71-127` — `DatabaseWrapperMixin.__init__` settings normalization and broker setup.
- `src/py/vertebra/extensions/django/db/backends/__init__.py:204-264` — `get_connection_params`, `derive_direct_settings`, `schema_editor`.
- `src/py/vertebra/extensions/django/db/backends/__init__.py:377-464` — `translate_format_placeholders`.
- `src/py/vertebra/extensions/django/db/backends/_cursor.py:14-81` — `_FormatCursorWrapper`.
- `src/py/vertebra/extensions/django/db/backends/postgresql/base.py:46-125` — reference `DatabaseWrapper`, `data_types`, `operators`.
- `src/py/vertebra/extensions/django/db/backends/sqlite3/base.py:22-67` — embedded `NAME` / `:memory:` connection setup pattern.
- `src/py/vertebra/db/adapters/duckdb/config.py:193-301` — `DuckDBConfig` fields and `from_url`.

## Symbol & Signature Contracts

- **`src/py/vertebra/extensions/django/db/backends/duckdb/__init__.py`**:
  - Export `DatabaseWrapper` in `__all__ = ("DatabaseWrapper",)`.
- **`src/py/vertebra/extensions/django/db/backends/duckdb/operations.py`**:
  - `DuckDBOperations(BaseDatabaseOperations)`:
    - `compiler_module = "django.db.models.sql.compiler"`
    - `cast_char_field_without_max_length = "varchar"`, `cast_data_types = {"AutoField": "integer", "BigAutoField": "bigint", "SmallAutoField": "smallint", "TextField": "varchar"}`, `explain_prefix = "EXPLAIN"`
    - `max_name_length() -> int`: return `63`
    - `quote_name(name: str) -> str`: double-quote `"..."` escaping embedded `"` as `""`
    - `no_limit_value() -> None`: return `None`
    - `limit_offset_sql(low_mark: int, high_mark: int | None) -> str`: emit `LIMIT {n}` and `OFFSET {m}`
    - `returning_columns(self, fields: Any) -> tuple[str, tuple[Any, ...]]`: return `("", ())` when `not fields`, else render `RETURNING "table"."col", ...` matching Django 6.0 `BaseDatabaseOperations.returning_columns`
    - `date_extract_sql`, `datetime_extract_sql`, `date_trunc_sql`, `datetime_trunc_sql`, `time_trunc_sql`: emit DuckDB `EXTRACT(... FROM ...)` (mapping `week_day` to `EXTRACT(DOW FROM ...) + 1`, `iso_week_day` to `EXTRACT(ISODOW FROM ...)`, `iso_year` to `EXTRACT(ISOYEAR FROM ...)`) and `DATE_TRUNC(%s, ...)`
    - `regex_lookup(lookup_type: str) -> str`: emit `REGEXP_MATCHES(%s, %s)` (case-insensitive flag `'i'` for `iregex`)
    - `sql_flush(style: Any, tables: Sequence[str], *, reset_sequences: bool = False, allow_cascade: bool = False) -> list[str]`: emit `DELETE FROM ...;` (DuckDB rejects `TRUNCATE` with FKs in some versions, or `TRUNCATE TABLE` + sequence reset SQL)
    - `sequence_reset_by_name_sql`, `format_for_duration_arithmetic`, `fk_on_delete_sql`, `prep_for_iexact_query`, `subtract_temporals`.
- **`src/py/vertebra/extensions/django/db/backends/duckdb/base.py`**:
  - `DuckDBCursorWrapper(_FormatCursorWrapper)` (`__slots__ = ()`): translate `%s` -> `?` and `%%` -> `%` via `@functools.lru_cache(maxsize=2048)` `_format_to_qmark(sql)` calling `translate_format_placeholders(sql, placeholder="?", string_quotes=("'",), identifier_quotes=('"',), backslash_escape=False)`.
  - `DuckDBClient(BaseDatabaseClient)`, `DuckDBValidation(BaseDatabaseValidation)`, `DuckDBCreation(BaseDatabaseCreation)` (overriding `_create_test_db` and `_destroy_test_db` to return `:memory:` or open/remove the DuckDB file without running `CREATE DATABASE`).
  - `DuckDBFeatures(BaseDatabaseFeatures)`: `supports_transactions` (`@cached_property` returning `True`), `uses_savepoints = True`, `can_release_savepoints = True`, `can_return_columns_from_insert = True`, `can_return_rows_from_bulk_insert = True`, `has_native_uuid_field = True`, `has_native_json_field = True`, `has_native_duration_field = True`, `supports_paramstyle_pyformat = False`.
  - `DatabaseWrapper(DatabaseWrapperMixin, BaseDatabaseWrapper)`:
    - `vendor = "duckdb"`, `display_name = "DuckDB (Vertebra)"`, `driver_scheme = "duckdb"`, `Database = SyncDBAPIModule(paramstyle="qmark")`
    - `client_class = DuckDBClient`, `creation_class = DuckDBCreation`, `features_class = DuckDBFeatures`, `ops_class = DuckDBOperations`, `validation_class = DuckDBValidation`, `SchemaEditorClass = BaseDatabaseSchemaEditor`, `introspection_class = BaseDatabaseIntrospection` (temporarily until `ch05:t02`)
    - `data_types` (mapping `AutoField` -> `integer`, `BigAutoField` -> `bigint`, `SmallAutoField` -> `smallint`, `IntegerField` -> `integer`, `BigIntegerField` -> `bigint`, `SmallIntegerField` -> `smallint`, `PositiveIntegerField` -> `integer`, `PositiveBigIntegerField` -> `bigint`, `PositiveSmallIntegerField` -> `smallint`, `BooleanField` -> `boolean`, `CharField` -> `varchar`, `FileField` -> `varchar`, `FilePathField` -> `varchar`, `SlugField` -> `varchar`, `TextField` -> `varchar`, `BinaryField` -> `blob`, `DateField` -> `date`, `DateTimeField` -> `timestamp`, `TimeField` -> `time`, `DecimalField` -> `decimal(%(max_digits)s, %(decimal_places)s)`, `DurationField` -> `interval`, `FloatField` -> `double`, `IPAddressField` -> `varchar`, `GenericIPAddressField` -> `varchar`, `JSONField` -> `json`, `UUIDField` -> `uuid`), `data_type_check_constraints` (`PositiveIntegerField`, `PositiveBigIntegerField`, `PositiveSmallIntegerField` -> `'"%(column)s" >= 0'`), `operators`, `pattern_esc`, `pattern_ops`.
    - `get_connection_params()`: build `DuckDBConfig` from `NAME` (default `":memory:"`) and `OPTIONS` (`dsn`, `memory_limit_mb`, `threads`, `temp_directory`, `read_only`, `secrets`, `extensions`, `init_statements`, `config`, `parquet_metadata_cache`, `httpfs_connection_caching`, `enable_http_metadata_cache`, `broker`).
    - `get_new_connection(conn_params)`: return `SyncDBAPIConnection(cfg)` with `conn.autocommit = True`.
    - `create_cursor(name=None)`: return `DuckDBCursorWrapper(self.connection.cursor())`.
    - `get_database_version()`: query `SELECT version()` via `temporary_connection()` and parse major/minor/patch integers.

## Edge Cases & Error Semantics

- **Lazy `django.*` imports**: Keep all `django.*` imports under `if TYPE_CHECKING:` and `ensure_module(..., package="django")` in the `else:` branch so importing without `django` raises `MissingDependencyError`.
- **DuckDB `:memory:` pool sharing**: `DuckDBConfig.pool_key()` returns `None` for `:memory:`, so `SyncDBAPIConnection` creates an isolated in-memory engine per connection while file-backed paths share pools cleanly when `share_pool=True`.
- **Python Style**: Omit `from __future__ import annotations`, use PEP 585/604 types, Google docstrings, and zero inline `#` comments.

## Public-Seam Test Blueprint

- In `src/py/tests/unit/extensions/django/test_duckdb_backend.py`:
  - `test_duckdb_wrapper_config_and_live_connection`: verify `DatabaseWrapper({"NAME": ":memory:", "OPTIONS": {"threads": 2, "memory_limit_mb": 256}})` builds `DuckDBConfig`, connects to live embedded DuckDB, returns `get_database_version()` tuple, reports `is_usable() is True`, and closes cleanly.
  - `test_duckdb_cursor_wrapper_placeholder_translation`: parametrized tests verifying `%s` -> `?`, `%%` -> `%`, string literal preservation (`'literal %s'`), `--` and `/* */` comment skipping, and live parameterized `SELECT ?, ?` execution.
  - `test_duckdb_operations_and_features`: verify `quote_name`, `limit_offset_sql`, `returning_columns`, `date_extract_sql`, `date_trunc_sql`, `regex_lookup`, `sql_flush`, complete `data_types` coverage (including integer, positive-integer, file, slug, and IP fields), and `DuckDBFeatures` flags (`supports_transactions`, `can_return_columns_from_insert`, `can_return_rows_from_bulk_insert`).

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/django/db/backends/duckdb src/py/tests/unit/extensions/django/test_duckdb_backend.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/django/db/backends/duckdb src/py/tests/unit/extensions/django/test_duckdb_backend.py && uv run --no-sync mypy src/py/vertebra/extensions/django/db/backends/duckdb src/py/tests/unit/extensions/django/test_duckdb_backend.py && uv run --no-sync pytest src/py/tests/unit/extensions/django/test_duckdb_backend.py -q --tb=short
```

## Acceptance Criteria

- [x] `vertebra.extensions.django.db.backends.duckdb.DatabaseWrapper` connects to embedded DuckDB over `SyncDBAPIConnection` and exposes `DuckDBOperations`, `DuckDBFeatures`, `DuckDBClient`, `DuckDBCreation`, and `DuckDBValidation`.
- [x] `DuckDBCursorWrapper` declares `__slots__ = ()` and translates `%s` to `?` outside quotes and comments.
- [x] `test_duckdb_backend.py`, `ruff`, and `mypy` pass with zero errors and zero inline comments.

## Notes & Discoveries

Live verification against `SyncDBAPIConnection("duckdb:///:memory:")` confirmed `SELECT version()` works and DuckDB supports `INSERT ... RETURNING` directly.
DuckDB 2.0.1 rejects `ON DELETE CASCADE`/`SET NULL`/`SET DEFAULT` clauses on foreign keys and requires detaching column `DEFAULT` (`ALTER TABLE ... ALTER COLUMN ... DROP DEFAULT`) before `CREATE OR REPLACE SEQUENCE ... START 1` and reattaching `SET DEFAULT nextval(...)` during sequence resets.
