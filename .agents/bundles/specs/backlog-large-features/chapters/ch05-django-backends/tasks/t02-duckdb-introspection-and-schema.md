---
type: Task
id: "ch05:t02"
chapter_id: ch05-django-backends
title: "Issue #402: Implement DuckDBIntrospection, DuckDBSchemaEditor, and live ORM tests"
description: "Add DuckDBIntrospection over information_schema and duckdb_constraints, DuckDBSchemaEditor with sequence-backed AutoField DDL, wire them onto duckdb.base.DatabaseWrapper, and test live :memory: ORM and migrations."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch05:t01"
read_set:
  - "src/py/vertebra/extensions/django/db/backends/duckdb/base.py:1-200"
  - "src/py/vertebra/extensions/django/db/backends/duckdb/operations.py:1-150"
  - "src/py/vertebra/extensions/django/db/backends/postgresql/base.py:425-567"
  - "src/py/tests/unit/extensions/django/test_duckdb_backend.py:1-150"
files:
  - src/py/vertebra/extensions/django/db/backends/duckdb/introspection.py
  - src/py/vertebra/extensions/django/db/backends/duckdb/schema.py
  - src/py/vertebra/extensions/django/db/backends/duckdb/base.py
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
  - id: django-pg-base
    resource: "repo:src/py/vertebra/extensions/django/db/backends/postgresql/base.py::_PostgreSQLIntrospection"
    title: "Reference Django introspection and SchemaEditor implementation"
  - id: duckdb-config
    resource: "repo:src/py/vertebra/db/adapters/duckdb/config.py::DuckDBConfig"
    title: "DuckDB engine configuration"
tags:
  - django
  - duckdb
  - introspection
  - schema-editor
---

## Objective & Scope Boundary

Implement `DuckDBIntrospection` (`introspection.py`) and `DuckDBSchemaEditor` (`schema.py`), wire them onto `DatabaseWrapper` in `src/py/vertebra/extensions/django/db/backends/duckdb/base.py`, and add end-to-end live `:memory:` ORM, migration, and introspection tests to `src/py/tests/unit/extensions/django/test_duckdb_backend.py` (`#402` part 2).

## Bounded Read Manifest

- `src/py/vertebra/extensions/django/db/backends/duckdb/base.py:1-200` — `DatabaseWrapper` and `DuckDBFeatures`.
- `src/py/vertebra/extensions/django/db/backends/duckdb/operations.py:1-150` — `DuckDBOperations` quoting and `returning_columns`.
- `src/py/vertebra/extensions/django/db/backends/postgresql/base.py:425-567` — reference `Introspection` and `SchemaEditor` patterns.
- `src/py/tests/unit/extensions/django/test_duckdb_backend.py:1-150` — existing DuckDB unit test suite.

## Symbol & Signature Contracts

- **`src/py/vertebra/extensions/django/db/backends/duckdb/introspection.py`**:
  - `DuckDBIntrospection(BaseDatabaseIntrospection)`:
    - `data_types_reverse`: map DuckDB `data_type` strings (`integer`, `int4`, `bigint`, `int8`, `smallint`, `int2`, `hugeint`, `double`, `float8`, `float`, `real`, `decimal`, `numeric`, `varchar`, `text`, `boolean`, `bool`, `blob`, `bytea`, `date`, `timestamp`, `timestamp with time zone`, `timestamptz`, `time`, `interval`, `uuid`, `json`) to Django internal field names (`IntegerField`, `BigIntegerField`, `SmallIntegerField`, `FloatField`, `DecimalField`, `CharField`, `BooleanField`, `BinaryField`, `DateField`, `DateTimeField`, `TimeField`, `DurationField`, `UUIDField`, `JSONField`).
    - `get_table_list(cursor) -> list[TableInfo]`: query `information_schema.tables` where `table_schema = current_schema()` mapping `BASE TABLE` -> `'t'` and `VIEW` -> `'v'`.
    - `get_table_description(cursor, table_name: str) -> list[FieldInfo]`: query `information_schema.columns` (`column_name`, `data_type`, `character_maximum_length`, `numeric_precision`, `numeric_scale`, `is_nullable`, `column_default`) ordered by `ordinal_position`.
    - `get_sequences(cursor, table_name: str, table_fields: Iterable[Any] = ()) -> list[dict[str, Any]]`: inspect `information_schema.columns` `column_default` for `nextval('...')` sequence names matching `table_name`.
    - `get_relations(cursor, table_name: str) -> dict[str, tuple[str, str, Any]]`: query `duckdb_constraints()` (`constraint_type = 'FOREIGN KEY'`) and map each column to Django 6.0 3-tuples `(referenced_column, referenced_table, self.on_delete_types.get(delete_rule))` (passing `None` when no `ON DELETE` rule is recorded).
    - `get_constraints(cursor, table_name: str) -> dict[str, Any]`: query `duckdb_constraints()` (`PRIMARY KEY`, `UNIQUE`, `FOREIGN KEY`, `CHECK`) plus `duckdb_indexes()` for index metadata.
- **`src/py/vertebra/extensions/django/db/backends/duckdb/schema.py`**:
  - `DuckDBSchemaEditor(BaseDatabaseSchemaEditor)`:
    - `sql_delete_table = "DROP TABLE IF EXISTS %(table)s"`
    - `sql_alter_column_type = "ALTER COLUMN %(column)s TYPE %(type)s"`
    - `sql_alter_column_null = "ALTER COLUMN %(column)s DROP NOT NULL"`
    - `sql_alter_column_not_null = "ALTER COLUMN %(column)s SET NOT NULL"`
    - `sql_alter_column_default = "ALTER COLUMN %(column)s SET DEFAULT %(default)s"`
    - `sql_alter_column_no_default = "ALTER COLUMN %(column)s DROP DEFAULT"`
    - `sql_delete_index = "DROP INDEX IF EXISTS %(name)s"`
    - `sql_delete_unique = "ALTER TABLE %(table)s DROP CONSTRAINT %(name)s"`
    - Override `column_sql` / `create_model` / `delete_model`: for `AutoField` / `BigAutoField` / `SmallAutoField`, emit `CREATE SEQUENCE IF NOT EXISTS "<table_col_seq>" START 1` before `CREATE TABLE` and append `DEFAULT nextval('<table_col_seq>')` on the auto-increment PK column; drop the sequence with `DROP SEQUENCE IF EXISTS "<table_col_seq>"` on `delete_model`.
    - Implement `quote_value(value)` and `prepare_default(value)`.
- **`src/py/vertebra/extensions/django/db/backends/duckdb/base.py`**:
  - Set `SchemaEditorClass = DuckDBSchemaEditor` and `introspection_class = DuckDBIntrospection` on `DatabaseWrapper`.

## Edge Cases & Error Semantics

- **DuckDB sequence requirement for `AutoField`**: Verified live against DuckDB that `INTEGER PRIMARY KEY` without `DEFAULT nextval(...)` rejects `INSERT` omitting `id` with `NOT NULL constraint failed`. `DuckDBSchemaEditor` must create the sequence before `CREATE TABLE` and attach `DEFAULT nextval(...)`.
- **Sequence identifier truncation**: Sequence names `<db_table>_<column>_seq` must respect `ops.max_name_length()` (`63` bytes).
- **DuckDB `DROP TABLE` without `CASCADE` requirement**: Use `DROP TABLE IF EXISTS %(table)s` cleanly so single-table drops do not fail on unsupported syntax.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/django/test_duckdb_backend.py`:
  - `test_duckdb_schema_editor_and_live_orm_roundtrip`: define dynamic unmanaged/app Django `models.Model` classes with `AutoField`, `CharField`, `IntegerField`, `BooleanField`, `DateTimeField`, `JSONField`, and `UUIDField`; execute `with wrapper.schema_editor() as ed: ed.create_model(Model)` on live `:memory:` DuckDB, run `INSERT ... RETURNING` / `SELECT` / `UPDATE` / `DELETE` via `SQLInsertCompiler` / `SQLCompiler` or `cursor()`, verify auto-incremented primary keys, and clean up via `ed.delete_model(Model)`.
  - `test_duckdb_introspection_live_tables_columns_and_constraints`: after creating tables and indexes via `DuckDBSchemaEditor`, assert `get_table_list`, `get_table_description`, `get_sequences`, `get_relations` (3-tuple `(ref_col, ref_table, db_on_delete)` unpacking compatible with Django 6.0 `inspectdb`), and `get_constraints` return accurate metadata from live DuckDB `information_schema` and `duckdb_constraints()`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/django/db/backends/duckdb src/py/tests/unit/extensions/django/test_duckdb_backend.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/django/db/backends/duckdb src/py/tests/unit/extensions/django/test_duckdb_backend.py && uv run --no-sync mypy src/py/vertebra/extensions/django/db/backends/duckdb src/py/tests/unit/extensions/django/test_duckdb_backend.py && uv run --no-sync pytest src/py/tests/unit/extensions/django/test_duckdb_backend.py -q --tb=short
```

## Acceptance Criteria

- [x] `DuckDBSchemaEditor` creates sequence-backed `AutoField` tables and supports column/index DDL against live DuckDB.
- [x] `DuckDBIntrospection` accurately reports tables, columns, sequences, relations, and constraints from live DuckDB.
- [x] `test_duckdb_backend.py`, `ruff`, and `mypy` pass with zero errors.

## Notes & Discoveries

Confirmed against live DuckDB (`SyncDBAPIConnection("duckdb:///:memory:")`) that `duckdb_constraints()` returns `(constraint_type, constraint_column_names, referenced_table, referenced_column_names)` cleanly.
DuckDB 2.0.1 rejects `ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY`, so `DuckDBSchemaEditor` sets `sql_create_inline_fk = "REFERENCES %(to_table)s (%(to_column)s)%(on_delete_db)s"` to emit foreign keys inline during `CREATE TABLE`.
