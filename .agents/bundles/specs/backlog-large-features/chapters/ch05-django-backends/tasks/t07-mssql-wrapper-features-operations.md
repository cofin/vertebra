---
type: Task
id: "ch05:t07"
chapter_id: ch05-django-backends
title: "Issue #407: Implement MSSQL DatabaseWrapper, cursor wrapper, features, and operations"
description: "Create the self-contained Django SQL Server backend package with DatabaseWrapper, bracket-safe MSSQLCursorWrapper (%s to ?), MSSQLFeatures, MSSQLClient, MSSQLValidation, MSSQLCreation, and MSSQLOperations over MSSQLConfig."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/django/db/backends/__init__.py:71-127"
  - "src/py/vertebra/extensions/django/db/backends/_cursor.py:14-81"
  - "src/py/vertebra/extensions/django/db/backends/oracle/base.py:241-369"
  - "src/py/vertebra/db/adapters/mssql/config.py:117-200"
  - "src/py/vertebra/db/adapters/mssql/config.py:278-365"
files:
  - src/py/vertebra/extensions/django/db/backends/mssql/__init__.py
  - src/py/vertebra/extensions/django/db/backends/mssql/base.py
  - src/py/vertebra/extensions/django/db/backends/mssql/operations.py
tests:
  - src/py/tests/unit/extensions/django/test_mssql_backend.py
estimated_loc: 240
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: f2ff9008b
sources:
  - id: mssql-config
    resource: "repo:src/py/vertebra/db/adapters/mssql/config.py::MSSQLConfig"
    title: "SQL Server TDS 7.4 configuration struct and URL parser"
  - id: django-cursor-base
    resource: "repo:src/py/vertebra/extensions/django/db/backends/_cursor.py::_FormatCursorWrapper"
    title: "Slotted base cursor wrapper"
tags:
  - django
  - mssql
  - sqlserver
  - operations
---

## Objective & Scope Boundary

Implement the core Django SQL Server database backend (`#407` part 1) under `src/py/vertebra/extensions/django/db/backends/mssql/` (`__init__.py`, `base.py`, `operations.py`) with unit tests over driver/cursor doubles in `src/py/tests/unit/extensions/django/test_mssql_backend.py`. Keep all SQL Server helpers local to `backends/mssql/` with zero cross-adapter helper modules or `pyodbc`/`pymssql` shims.

## Bounded Read Manifest

- `src/py/vertebra/extensions/django/db/backends/__init__.py:71-127` — `DatabaseWrapperMixin.__init__`.
- `src/py/vertebra/extensions/django/db/backends/_cursor.py:14-81` — `_FormatCursorWrapper`.
- `src/py/vertebra/extensions/django/db/backends/oracle/base.py:241-369` — reference `Operations` implementation.
- `src/py/vertebra/db/adapters/mssql/config.py:117-200` — `MSSQLConfig` fields and TLS profile.
- `src/py/vertebra/db/adapters/mssql/config.py:278-365` — `MSSQLConfig.from_url` and authority instance parsing.

## Symbol & Signature Contracts

- **`src/py/vertebra/extensions/django/db/backends/mssql/__init__.py`**:
  - Export `DatabaseWrapper` in `__all__ = ("DatabaseWrapper",)`.
- **`src/py/vertebra/extensions/django/db/backends/mssql/operations.py`**:
  - `MSSQLOperations(BaseDatabaseOperations)`:
    - `compiler_module = "django.db.models.sql.compiler"` (switched to `vertebra.extensions.django.db.backends.mssql.compiler` in `ch05:t09`)
    - `cast_char_field_without_max_length = "nvarchar(max)"`, `cast_data_types = {"AutoField": "int", "BigAutoField": "bigint", "SmallAutoField": "smallint", "TextField": "nvarchar(max)"}`
    - `max_name_length() -> int`: return `128`
    - `quote_name(name: str) -> str`: wrap in `[...]` escaping embedded `]` as `]]`
    - `no_limit_value() -> None`: return `None`
    - `limit_offset_sql(low_mark: int, high_mark: int | None) -> str`: emit `OFFSET {offset} ROWS` and `FETCH NEXT {count} ROWS ONLY` when `high_mark is not None`
    - `returning_columns(self, fields: Any) -> tuple[str, tuple[Any, ...]]`: return `("", ())` when `not fields`, else render `OUTPUT INSERTED.[col], ...` matching Django 6.0 `BaseDatabaseOperations.returning_columns` (consumed before `VALUES` by `mssql/compiler.py` in `ch05:t09`)
    - `last_insert_id(cursor: Any, table_name: str, pk_name: str) -> Any`: execute `SELECT CAST(SCOPE_IDENTITY() AS BIGINT)`
    - `savepoint_create_sql(sid: str) -> str`: `SAVE TRANSACTION [{sid}]`
    - `savepoint_rollback_sql(sid: str) -> str`: `ROLLBACK TRANSACTION [{sid}]`
    - `savepoint_commit_sql(sid: str) -> str`: return `""` (T-SQL does not require release)
    - `date_extract_sql`, `datetime_extract_sql`, `date_trunc_sql`, `datetime_trunc_sql`, `time_trunc_sql`: emit T-SQL `DATEPART(...)` and `DATETRUNC(...)`
    - `sql_flush`, `format_for_duration_arithmetic`, `fk_on_delete_sql`, `regex_lookup` (`LIKE` or `NotSupportedError`), `prep_for_iexact_query`, `bulk_batch_size` (capping bind count within T-SQL `2100` parameter limit).
- **`src/py/vertebra/extensions/django/db/backends/mssql/base.py`**:
  - `_format_to_qmark_mssql(sql: str) -> str` (`@functools.lru_cache(maxsize=2048)`): scan `sql`, skipping `'...'` strings (`''` escapes), `[...]` bracket identifiers (`]]` escapes), `--` comments, and `/* */` comments, translating `%s` -> `?` and `%%` -> `%`.
  - `MSSQLCursorWrapper(_FormatCursorWrapper)` (`__slots__ = ()`): translate `%s` -> `?` on `execute` and `executemany`.
  - `MSSQLClient(BaseDatabaseClient)`, `MSSQLValidation(BaseDatabaseValidation)`, `MSSQLCreation(BaseDatabaseCreation)` (overriding `_create_test_db` and `_destroy_test_db` with `CREATE DATABASE [name]` / `DROP DATABASE [name]`).
  - `MSSQLFeatures(BaseDatabaseFeatures)`: `supports_transactions` (`@cached_property` returning `True`), `uses_savepoints = True`, `can_release_savepoints = False`, `can_rollback_ddl = True`, `supports_sequence_reset = False`, `can_return_columns_from_insert = True`, `can_return_rows_from_bulk_insert = False`, `has_native_uuid_field = False`, `has_select_for_update = False`, `max_query_params = 2100`, `supports_paramstyle_pyformat = False`.
  - `DatabaseWrapper(DatabaseWrapperMixin, BaseDatabaseWrapper)`:
    - `vendor = "mssql"`, `display_name = "SQL Server (Vertebra)"`, `driver_scheme = "mssql"`, `Database = SyncDBAPIModule(paramstyle="qmark")`
    - `client_class`, `creation_class`, `features_class`, `ops_class`, `validation_class`
    - `data_types` (`AutoField` -> `int`, `BigAutoField` -> `bigint`, `SmallAutoField` -> `smallint`, `IntegerField` -> `int`, `BigIntegerField` -> `bigint`, `SmallIntegerField` -> `smallint`, `PositiveIntegerField` -> `int`, `PositiveBigIntegerField` -> `bigint`, `PositiveSmallIntegerField` -> `smallint`, `BooleanField` -> `bit`, `CharField` -> `nvarchar(%(max_length)s)`, `FileField` -> `nvarchar(%(max_length)s)`, `FilePathField` -> `nvarchar(%(max_length)s)`, `SlugField` -> `nvarchar(%(max_length)s)`, `TextField` -> `nvarchar(max)`, `BinaryField` -> `varbinary(max)`, `DateField` -> `date`, `DateTimeField` -> `datetime2`, `TimeField` -> `time`, `DecimalField` -> `numeric(%(max_digits)s, %(decimal_places)s)`, `DurationField` -> `bigint`, `FloatField` -> `double precision`, `IPAddressField` -> `nvarchar(15)`, `GenericIPAddressField` -> `nvarchar(39)`, `JSONField` -> `nvarchar(max)`, `UUIDField` -> `uniqueidentifier`), `data_type_check_constraints` (`PositiveIntegerField`, `PositiveBigIntegerField`, `PositiveSmallIntegerField` -> `"[%(column)s] >= 0"`), `data_types_suffix = {"AutoField": "IDENTITY (1, 1)", "BigAutoField": "IDENTITY (1, 1)", "SmallAutoField": "IDENTITY (1, 1)"}`, `operators`, `pattern_esc`, `pattern_ops`.
    - `get_connection_params()`: build `MSSQLConfig` via `MSSQLConfig.from_url(dsn, ...)` when `OPTIONS["dsn"]` is set or construct `MSSQLConfig` from `HOST` (supporting `host\instance`), `PORT` (default `1433` when no `instance_name`), `NAME` (default `"master"`), `USER`, `PASSWORD`, and `OPTIONS` (`instance_name`, `encryption`, `trust_server_certificate`, `ca_pem`, `client_cert_pem`, `client_key_pem`, `server_name`, `tls_profile`, `read_only_intent`, `cloud_sql_instance`, `cloudsql_ip_type`, `cloudsql_auth_type`, `token_provider`, Entra params `tenant_id`/`client_id`/`client_secret`/`federated_token_file`/`authority_host`/`scope`/`aad_token`/`fedauth`, `broker`).
    - `get_new_connection(conn_params)`: return `SyncDBAPIConnection(cfg)` with `conn.autocommit = True`.
    - `create_cursor(name=None)`: return `MSSQLCursorWrapper(self.connection.cursor())`.
    - `get_database_version()`: query `SELECT CAST(SERVERPROPERTY('ProductVersion') AS VARCHAR(64))` via `temporary_connection()`.

## Edge Cases & Error Semantics

- **Bracket identifier escaping**: `translate_format_placeholders` in `backends/__init__.py` closes identifier quotes with the identical character, which leaves `[col %s]` unclosed; `_format_to_qmark_mssql` handles asymmetric `[` / `]` brackets and `]]` escapes directly inside `mssql/base.py`.
- **Entra and TLS option forwarding**: Pass Entra credential keys (`tenant_id`, `client_id`, `client_secret`, etc.) through `MSSQLConfig.from_url(..., **entra_overrides)` or `MSSQLConfig._resolve_driver_config` semantics (matching post-`backlog-fixes` `ch06:t03`) so `AzureEntraTokenProvider` is constructed cleanly without `ActiveDirectoryPassword` ROPC.

## Public-Seam Test Blueprint

- In `src/py/tests/unit/extensions/django/test_mssql_backend.py`:
  - `test_mssql_wrapper_config_and_entra_tls_mapping`: verify `HOST` with `host\instance`, `PORT`, `NAME`, `USER`, `PASSWORD`, `OPTIONS` (`dsn`, `encryption`, `ca_pem`, `tls_profile`, `read_only_intent`, `cloud_sql_instance`, Entra params, `share_pool`) map cleanly to `MSSQLConfig`.
  - `test_mssql_cursor_wrapper_bracket_safe_translation`: verify `__slots__ == ()`, `%s` -> `?`, `%%` -> `%`, preservation of `[col %s]`, `'literal %s'`, `-- %s`, and `/* %s */`, and `executemany` forwarding.
  - `test_mssql_features_and_operations`: verify `quote_name`, `limit_offset_sql`, `returning_columns`, `last_insert_id`, `savepoint_*_sql`, `date_extract_sql`, `date_trunc_sql`, complete `data_types` coverage (including integer, positive-integer, file, slug, and IP fields), and `MSSQLFeatures`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/django/db/backends/mssql src/py/tests/unit/extensions/django/test_mssql_backend.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/django/db/backends/mssql src/py/tests/unit/extensions/django/test_mssql_backend.py && uv run --no-sync mypy src/py/vertebra/extensions/django/db/backends/mssql src/py/tests/unit/extensions/django/test_mssql_backend.py && uv run --no-sync pytest src/py/tests/unit/extensions/django/test_mssql_backend.py -q --tb=short
```

## Acceptance Criteria

- [x] `vertebra.extensions.django.db.backends.mssql.DatabaseWrapper` builds `MSSQLConfig` from Django `DATABASES` settings and exposes `MSSQLFeatures` and `MSSQLOperations`.
- [x] `MSSQLCursorWrapper` translates `%s` to `?` safely around `[...]` bracket identifiers, strings, and comments.
- [x] `test_mssql_backend.py`, `ruff`, and `mypy` pass offline with zero errors.

## Notes & Discoveries

`MSSQLConfig` after `backlog-fixes` `ch06:t03` accepts `ca_pem: bytes | str | None` and forwards Entra credential parameters via `from_url` overrides.
