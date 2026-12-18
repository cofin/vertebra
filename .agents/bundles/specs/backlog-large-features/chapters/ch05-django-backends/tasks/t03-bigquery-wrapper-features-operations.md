---
type: Task
id: "ch05:t03"
chapter_id: ch05-django-backends
title: "Issue #404: Implement BigQuery DatabaseWrapper, cursor wrapper, features, and operations"
description: "Create the self-contained Django BigQuery backend package with DatabaseWrapper, BigQueryCursorWrapper (@p0 named binds), BigQueryFeatures, BigQueryClient, BigQueryValidation, BigQueryCreation, and BigQueryOperations over BigQueryConfig."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/django/db/backends/__init__.py:71-127"
  - "src/py/vertebra/extensions/django/db/backends/__init__.py:377-464"
  - "src/py/vertebra/extensions/django/db/backends/_cursor.py:14-119"
  - "src/py/vertebra/extensions/django/db/backends/spanner/base.py:43-136"
  - "src/py/vertebra/db/adapters/bigquery/config.py:29-185"
  - "src/py/vertebra/db/adapters/bigquery/core.py:105-124"
files:
  - src/py/vertebra/extensions/django/db/backends/bigquery/__init__.py
  - src/py/vertebra/extensions/django/db/backends/bigquery/base.py
  - src/py/vertebra/extensions/django/db/backends/bigquery/operations.py
tests:
  - src/py/tests/unit/extensions/django/test_bigquery_backend.py
estimated_loc: 235
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: f2ff9008b
sources:
  - id: bigquery-config
    resource: "repo:src/py/vertebra/db/adapters/bigquery/config.py::BigQueryConfig"
    title: "Google BigQuery configuration struct and DSN parser"
  - id: django-cursor-base
    resource: "repo:src/py/vertebra/extensions/django/db/backends/_cursor.py::_NamedFormatCursorWrapper"
    title: "Slotted named-parameter cursor wrapper"
tags:
  - django
  - bigquery
  - gcp
  - operations
---

## Objective & Scope Boundary

Implement the core Django BigQuery database backend (`#404` part 1) under `src/py/vertebra/extensions/django/db/backends/bigquery/` (`__init__.py`, `base.py`, `operations.py`) with unit tests over driver/cursor doubles in `src/py/tests/unit/extensions/django/test_bigquery_backend.py`. Keep all BigQuery helpers local to `backends/bigquery/` with zero cross-adapter helper modules or `sqlalchemy-bigquery` shims.

## Bounded Read Manifest

- `src/py/vertebra/extensions/django/db/backends/__init__.py:71-127` — `DatabaseWrapperMixin.__init__`.
- `src/py/vertebra/extensions/django/db/backends/__init__.py:377-464` — `translate_format_placeholders`.
- `src/py/vertebra/extensions/django/db/backends/_cursor.py:14-119` — `_NamedFormatCursorWrapper` and `bind_named_args`.
- `src/py/vertebra/extensions/django/db/backends/spanner/base.py:43-136` — reference `_NamedFormatCursorWrapper` subclass and GoogleSQL config pattern.
- `src/py/vertebra/db/adapters/bigquery/config.py:29-185` — `BigQueryConfig` fields and `from_dsn`.
- `src/py/vertebra/db/adapters/bigquery/core.py:105-124` — `BigQueryCore.encode_parameters_json` named mapping handling.

## Symbol & Signature Contracts

- **`src/py/vertebra/extensions/django/db/backends/bigquery/__init__.py`**:
  - Export `DatabaseWrapper` in `__all__ = ("DatabaseWrapper",)`.
- **`src/py/vertebra/extensions/django/db/backends/bigquery/operations.py`**:
  - `BigQueryOperations(BaseDatabaseOperations)`:
    - `compiler_module = "django.db.models.sql.compiler"`
    - `cast_char_field_without_max_length = "STRING"`, `cast_data_types = {"AutoField": "INT64", "BigAutoField": "INT64", "SmallAutoField": "INT64", "TextField": "STRING", "CharField": "STRING"}`
    - `max_name_length() -> int`: return `300`
    - `quote_name(name: str) -> str`: wrap in backticks `` `name` `` (escaping embedded backticks or preserving qualified `` `dataset`.`table` ``)
    - `no_limit_value() -> None`: return `None`
    - `limit_offset_sql(low_mark: int, high_mark: int | None) -> str`: emit `LIMIT {n}` and `OFFSET {m}`
    - `last_insert_id(cursor: Any, table_name: str, pk_name: str) -> None`: return `None`
    - `date_extract_sql`, `datetime_extract_sql`, `date_trunc_sql`, `datetime_trunc_sql`, `time_trunc_sql`: emit GoogleSQL `EXTRACT(... FROM ...)` (mapping `week_day` to `DAYOFWEEK`, `iso_year` to `ISOYEAR`) and `DATE_TRUNC(..., DAY)` / `DATETIME_TRUNC` / `TIMESTAMP_TRUNC` / `TIME_TRUNC`
    - `regex_lookup(lookup_type: str) -> str`: emit `REGEXP_CONTAINS(%s, %s)` (prepending `(?i)` handling or `LOWER`)
    - `sql_flush(style: Any, tables: Sequence[str], *, reset_sequences: bool = False, allow_cascade: bool = False) -> list[str]`: emit `TRUNCATE TABLE ...;`
    - `format_for_duration_arithmetic`, `fk_on_delete_sql` (return `""`), `prep_for_iexact_query`, `lookup_cast`.
- **`src/py/vertebra/extensions/django/db/backends/bigquery/base.py`**:
  - `BigQueryCursorWrapper(_NamedFormatCursorWrapper)` (`__slots__ = ()`, `_param_prefix = "p"`): `_translate_sql(query)` calls `@functools.lru_cache(maxsize=2048)` `_format_to_bigquery(sql)` via `translate_format_placeholders(sql, placeholder="@p", indexed=True, allow_hash_comment=True, string_quotes=("'", '"'), identifier_quotes=("`",), backslash_escape=True)`.
  - `BigQueryClient(BaseDatabaseClient)`, `BigQueryValidation(BaseDatabaseValidation)`, `BigQueryCreation(BaseDatabaseCreation)` (overriding `_create_test_db` and `_destroy_test_db` with `CREATE SCHEMA IF NOT EXISTS` / `DROP SCHEMA IF EXISTS ... CASCADE`).
  - `BigQueryFeatures(BaseDatabaseFeatures)`: `supports_transactions` (`@cached_property` returning `False`), `can_rollback_ddl = False`, `uses_savepoints = False`, `supports_foreign_keys = False`, `can_create_inline_fk = False`, `supports_check_constraints = False`, `can_return_columns_from_insert = False`, `can_return_rows_from_bulk_insert = False`, `has_native_json_field = True`, `supports_over_clause = True`, `supports_paramstyle_pyformat = False`, `supports_atomic_references_rename = False`.
  - `DatabaseWrapper(DatabaseWrapperMixin, BaseDatabaseWrapper)`:
    - `vendor = "bigquery"`, `display_name = "BigQuery (Vertebra)"`, `driver_scheme = "bigquery"`, `Database = SyncDBAPIModule(paramstyle="named")`
    - `client_class = BigQueryClient`, `creation_class = BigQueryCreation`, `features_class = BigQueryFeatures`, `ops_class = BigQueryOperations`, `validation_class = BigQueryValidation`, `SchemaEditorClass = BaseDatabaseSchemaEditor`, `introspection_class = BaseDatabaseIntrospection` (temporarily until `ch05:t04`)
    - `data_types` (`AutoField` -> `INT64`, `BigAutoField` -> `INT64`, `SmallAutoField` -> `INT64`, `IntegerField` -> `INT64`, `BigIntegerField` -> `INT64`, `SmallIntegerField` -> `INT64`, `PositiveIntegerField` -> `INT64`, `PositiveBigIntegerField` -> `INT64`, `PositiveSmallIntegerField` -> `INT64`, `BooleanField` -> `BOOL`, `CharField` -> `STRING`, `FileField` -> `STRING`, `FilePathField` -> `STRING`, `SlugField` -> `STRING`, `TextField` -> `STRING`, `BinaryField` -> `BYTES`, `DateField` -> `DATE`, `DateTimeField` -> `TIMESTAMP`, `TimeField` -> `TIME`, `DecimalField` -> `NUMERIC`, `DurationField` -> `INT64`, `FloatField` -> `FLOAT64`, `IPAddressField` -> `STRING`, `GenericIPAddressField` -> `STRING`, `JSONField` -> `JSON`, `UUIDField` -> `STRING`), `operators`, `pattern_esc`, `pattern_ops`.
    - `get_connection_params()`: build `BigQueryConfig` from `OPTIONS["dsn"]` or `PROJECT`/`project_id`, `NAME`/`dataset_id`, `location`, `rest_endpoint`, `storage_endpoint`, `credentials_path`, `service_account_key`, `quota_project_id`, `impersonate_service_account`, `access_token`, `maximum_bytes_billed`, `job_timeout_ms`, `priority`, `broker`.
    - `get_new_connection(conn_params)`: return `SyncDBAPIConnection(cfg)` with `conn.autocommit = True`.
    - `create_cursor(name=None)`: return `BigQueryCursorWrapper(self.connection.cursor())`.
    - `get_database_version()`: return `(2, 0)` (or query version safely when connected).

## Edge Cases & Error Semantics

- **Offline unit testing**: `test_bigquery_backend.py` must pass `access_token="mock-oauth-token"` or local `rest_endpoint="http://127.0.0.1:..."` and use driver/connection doubles without dialing Google Cloud or using real OAuth token prefixes.
- **Transactional DDL flags**: Setting `supports_transactions = False`, `can_rollback_ddl = False`, and `uses_savepoints = False` ensures Django migrations and `atomic()` report or bypass unsupported transactional DDL cleanly instead of silently ignoring rollback failures.
- **Python Style**: Omit `from __future__ import annotations`, use PEP 585/604 types, Google docstrings, and zero inline `#` comments.

## Public-Seam Test Blueprint

- In `src/py/tests/unit/extensions/django/test_bigquery_backend.py`:
  - `test_bigquery_wrapper_config_mapping_and_broker`: verify `BigQueryConfig` construction from `DATABASES` (`PROJECT`, `NAME`, `OPTIONS` with `dsn`, `location`, `quota_project_id`, `rest_endpoint`, `share_pool`) and `SyncDBAPIConnection` attachment without network I/O.
  - `test_bigquery_cursor_wrapper_named_params_and_comments`: verify `__slots__ == ()`, `%s` -> `@p0, @p1`, `%%` -> `%`, backtick identifier and `#`/`--`/`/* */` comment preservation, and `executemany` key binding.
  - `test_bigquery_features_and_operations`: assert `supports_transactions is False`, `can_rollback_ddl is False`, `supports_foreign_keys is False`, verify complete `data_types` coverage (including integer, positive-integer, file, slug, and IP fields), and verify `BigQueryOperations` SQL output (`quote_name`, `limit_offset_sql`, `date_extract_sql`, `date_trunc_sql`, `regex_lookup`, `sql_flush`).

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/django/db/backends/bigquery src/py/tests/unit/extensions/django/test_bigquery_backend.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/django/db/backends/bigquery src/py/tests/unit/extensions/django/test_bigquery_backend.py && uv run --no-sync mypy src/py/vertebra/extensions/django/db/backends/bigquery src/py/tests/unit/extensions/django/test_bigquery_backend.py && uv run --no-sync pytest src/py/tests/unit/extensions/django/test_bigquery_backend.py -q --tb=short
```

## Acceptance Criteria

- [x] `vertebra.extensions.django.db.backends.bigquery.DatabaseWrapper` maps `DATABASES` settings to `BigQueryConfig` and translates `%s` binds to `@p0` GoogleSQL parameters.
- [x] `BigQueryFeatures` and `BigQueryOperations` report non-transactional DDL, non-enforced FKs, and GoogleSQL SQL compilation.
- [x] `test_bigquery_backend.py`, `ruff`, and `mypy` pass offline with zero errors.

## Notes & Discoveries

Live Google Cloud BigQuery execution is deferred to `ch07-live-cloud-and-db-tests` (`#415` `Refs`).
