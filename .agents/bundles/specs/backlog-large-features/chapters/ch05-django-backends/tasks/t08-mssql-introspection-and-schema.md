---
type: Task
id: "ch05:t08"
chapter_id: ch05-django-backends
title: "Issue #407: Implement MSSQLIntrospection and MSSQLSchemaEditor"
description: "Add MSSQLIntrospection over INFORMATION_SCHEMA and sys.* catalogs plus MSSQLSchemaEditor with T-SQL IDENTITY, ALTER COLUMN, sp_rename, and default-constraint cleanup, wire onto mssql.base.DatabaseWrapper, and extend tests."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch05:t07"
read_set:
  - "src/py/vertebra/extensions/django/db/backends/mssql/base.py:1-200"
  - "src/py/vertebra/extensions/django/db/backends/mssql/operations.py:1-150"
  - "src/py/vertebra/extensions/django/db/backends/postgresql/base.py:425-567"
  - "src/py/tests/unit/extensions/django/test_mssql_backend.py:1-150"
files:
  - src/py/vertebra/extensions/django/db/backends/mssql/introspection.py
  - src/py/vertebra/extensions/django/db/backends/mssql/schema.py
  - src/py/vertebra/extensions/django/db/backends/mssql/base.py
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
    title: "SQL Server TDS 7.4 configuration struct"
  - id: django-pg-base
    resource: "repo:src/py/vertebra/extensions/django/db/backends/postgresql/base.py::_PostgreSQLSchemaEditor"
    title: "Reference Django SchemaEditor implementation"
tags:
  - django
  - mssql
  - introspection
  - schema-editor
---

## Objective & Scope Boundary

Implement `MSSQLIntrospection` (`introspection.py`) and `MSSQLSchemaEditor` (`schema.py`), wire `introspection_class` and `SchemaEditorClass` onto `DatabaseWrapper` in `src/py/vertebra/extensions/django/db/backends/mssql/base.py`, and extend `src/py/tests/unit/extensions/django/test_mssql_backend.py` (`#407` part 2).

## Bounded Read Manifest

- `src/py/vertebra/extensions/django/db/backends/mssql/base.py:1-200` — `DatabaseWrapper`, `data_types`, `data_types_suffix`.
- `src/py/vertebra/extensions/django/db/backends/mssql/operations.py:1-150` — `MSSQLOperations.quote_name`.
- `src/py/vertebra/extensions/django/db/backends/postgresql/base.py:425-567` — reference `Introspection` and `SchemaEditor` interface.
- `src/py/tests/unit/extensions/django/test_mssql_backend.py:1-150` — existing MSSQL unit tests.

## Symbol & Signature Contracts

- **`src/py/vertebra/extensions/django/db/backends/mssql/introspection.py`**:
  - `MSSQLIntrospection(BaseDatabaseIntrospection)`:
    - `data_types_reverse`: map SQL Server types (`int`, `integer`, `bigint`, `smallint`, `tinyint`, `bit`, `float`, `real`, `decimal`, `numeric`, `varchar`, `nvarchar`, `char`, `nchar`, `text`, `ntext`, `varbinary`, `binary`, `date`, `time`, `datetime`, `datetime2`, `datetimeoffset`, `uniqueidentifier`) to Django internal field names.
    - `get_table_list(cursor) -> list[TableInfo]`: query `INFORMATION_SCHEMA.TABLES` (`TABLE_NAME`, `TABLE_TYPE`) mapping `'BASE TABLE'` -> `'t'` and `'VIEW'` -> `'v'`.
    - `get_table_description(cursor, table_name: str) -> list[FieldInfo]`: query `INFORMATION_SCHEMA.COLUMNS` joined with `sys.columns` / `sys.tables` (`c.is_identity`, `COLUMN_NAME`, `DATA_TYPE`, `CHARACTER_MAXIMUM_LENGTH`, `NUMERIC_PRECISION`, `NUMERIC_SCALE`, `IS_NULLABLE`, `COLUMN_DEFAULT`, `COLLATION_NAME`).
    - `get_sequences(cursor, table_name: str, table_fields: Iterable[Any] = ()) -> list[Any]`: query `sys.identity_columns` for identity column descriptors (`{"table": table_name, "column": row[0]}`).
    - `get_relations(cursor, table_name: str) -> dict[str, tuple[str, str, Any]]`: query `sys.foreign_key_columns` joined with `sys.foreign_keys` (`fk.delete_referential_action_desc`), `sys.tables`, and `sys.columns`, normalizing `_` to space (`NO_ACTION` -> `NO ACTION`, `SET_NULL` -> `SET NULL`, `SET_DEFAULT` -> `SET DEFAULT`) and returning Django 6.0 3-tuples `(referenced_column, referenced_table, self.on_delete_types.get(delete_rule))`.
    - `get_constraints(cursor, table_name: str) -> dict[str, Any]`: query `INFORMATION_SCHEMA.TABLE_CONSTRAINTS`, `KEY_COLUMN_USAGE`, `sys.indexes`, and `sys.index_columns` for PK, unique, FK, check, and non-unique index definitions.
- **`src/py/vertebra/extensions/django/db/backends/mssql/schema.py`**:
  - `MSSQLSchemaEditor(BaseDatabaseSchemaEditor)`:
    - `sql_create_table = "CREATE TABLE %(table)s (%(definition)s)"`
    - `sql_delete_table = "DROP TABLE %(table)s"`
    - `sql_rename_table = "EXEC sp_rename %(old_table)s, %(new_table)s"`
    - `sql_create_column = "ALTER TABLE %(table)s ADD %(column)s %(definition)s"`
    - `sql_alter_column_type = "ALTER COLUMN %(column)s %(type)s%(collation)s"`
    - `sql_alter_column_null = "ALTER COLUMN %(column)s %(type)s NULL"`
    - `sql_alter_column_not_null = "ALTER COLUMN %(column)s %(type)s NOT NULL"`
    - `sql_alter_column_default = "ALTER TABLE %(table)s ADD DEFAULT %(default)s FOR %(column)s"`
    - `sql_delete_column = "ALTER TABLE %(table)s DROP COLUMN %(column)s"`
    - `sql_delete_index = "DROP INDEX %(name)s ON %(table)s"`
    - `sql_delete_fk = "ALTER TABLE %(table)s DROP CONSTRAINT %(name)s"`
    - `sql_delete_unique = "ALTER TABLE %(table)s DROP CONSTRAINT %(name)s"`
    - Override `_alter_column_default_sql` / `remove_field` to drop existing T-SQL `sys.default_constraints` before altering/dropping a column with a default constraint.
    - Implement `quote_value(value)` (`N'...'` for strings when appropriate or `'...'` escaping `''`, `0x...` for bytes, `1`/`0` for bool) and `prepare_default(value)`.
- **`src/py/vertebra/extensions/django/db/backends/mssql/base.py`**:
  - Set `SchemaEditorClass = MSSQLSchemaEditor` and `introspection_class = MSSQLIntrospection` on `DatabaseWrapper`.

## Edge Cases & Error Semantics

- **T-SQL `DROP INDEX` table qualification**: SQL Server requires `DROP INDEX [idx] ON [table]` rather than bare `DROP INDEX [idx]`.
- **T-SQL `ALTER COLUMN` nullability requires full column type**: Unlike PostgreSQL `ALTER COLUMN x DROP NOT NULL`, T-SQL requires `ALTER COLUMN [x] <type> NULL|NOT NULL`; `MSSQLSchemaEditor` must include `%(type)s` in nullability changes.
- **T-SQL default constraints**: Dropping or changing a column that owns a named default constraint fails unless the `sys.default_constraints` entry is dropped first.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/django/test_mssql_backend.py`:
  - `test_mssql_schema_editor_tsql_ddl`: verify `CREATE TABLE` with `IDENTITY (1, 1)`, `ALTER TABLE ... ADD`, `ALTER COLUMN ... NULL|NOT NULL`, `DROP INDEX ... ON ...`, `EXEC sp_rename`, and `quote_value` (`bool` -> `1`/`0`, `bytes` -> `0x...`, `str` escaping).
  - `test_mssql_introspection_catalog_queries`: use a recording cursor double returning sample `INFORMATION_SCHEMA` and `sys.*` rows to verify `get_table_list`, `get_table_description`, `get_sequences`, `get_relations` (3-tuple `(ref_col, ref_table, db_on_delete)` unpacking), and `get_constraints`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/django/db/backends/mssql src/py/tests/unit/extensions/django/test_mssql_backend.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/django/db/backends/mssql src/py/tests/unit/extensions/django/test_mssql_backend.py && uv run --no-sync mypy src/py/vertebra/extensions/django/db/backends/mssql src/py/tests/unit/extensions/django/test_mssql_backend.py && uv run --no-sync pytest src/py/tests/unit/extensions/django/test_mssql_backend.py -q --tb=short
```

## Acceptance Criteria

- [x] `MSSQLIntrospection` and `MSSQLSchemaEditor` generate valid T-SQL DDL and inspect `INFORMATION_SCHEMA` / `sys.*` catalogs.
- [x] `DatabaseWrapper` wires `MSSQLIntrospection` and `MSSQLSchemaEditor`.
- [x] `test_mssql_backend.py`, `ruff`, and `mypy` pass offline with zero errors.

## Notes & Discoveries

Live SQL Server DDL and catalog execution is deferred to `ch07-live-cloud-and-db-tests` (`#415` `Refs`).
