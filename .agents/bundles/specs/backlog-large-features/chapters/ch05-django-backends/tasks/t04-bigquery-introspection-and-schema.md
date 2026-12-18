---
type: Task
id: "ch05:t04"
chapter_id: ch05-django-backends
title: "Issue #404: Implement BigQueryIntrospection and BigQuerySchemaEditor"
description: "Add BigQueryIntrospection querying dataset INFORMATION_SCHEMA and BigQuerySchemaEditor supporting non-transactional GoogleSQL DDL, wire them onto bigquery.base.DatabaseWrapper, and extend unit tests."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch05:t03"
read_set:
  - "src/py/vertebra/extensions/django/db/backends/bigquery/base.py:1-200"
  - "src/py/vertebra/extensions/django/db/backends/bigquery/operations.py:1-150"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/data_dictionary.py:72-120"
  - "src/py/tests/unit/extensions/django/test_bigquery_backend.py:1-150"
files:
  - src/py/vertebra/extensions/django/db/backends/bigquery/introspection.py
  - src/py/vertebra/extensions/django/db/backends/bigquery/schema.py
  - src/py/vertebra/extensions/django/db/backends/bigquery/base.py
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
    title: "Google BigQuery configuration struct"
  - id: sqlspec-bq-dd
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/data_dictionary.py::BigQuerySyncDataDictionary"
    title: "Reference BigQuery INFORMATION_SCHEMA SQL queries"
tags:
  - django
  - bigquery
  - introspection
  - schema-editor
---

## Objective & Scope Boundary

Implement `BigQueryIntrospection` (`introspection.py`) and `BigQuerySchemaEditor` (`schema.py`), wire them onto `DatabaseWrapper` in `src/py/vertebra/extensions/django/db/backends/bigquery/base.py`, and extend `src/py/tests/unit/extensions/django/test_bigquery_backend.py` (`#404` part 2).

## Bounded Read Manifest

- `src/py/vertebra/extensions/django/db/backends/bigquery/base.py:1-200` — `DatabaseWrapper` and `BigQueryFeatures`.
- `src/py/vertebra/extensions/django/db/backends/bigquery/operations.py:1-150` — `BigQueryOperations.quote_name`.
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/data_dictionary.py:72-120` — BigQuery `INFORMATION_SCHEMA` scoping reference.
- `src/py/tests/unit/extensions/django/test_bigquery_backend.py:1-150` — existing BigQuery unit tests.

## Symbol & Signature Contracts

- **`src/py/vertebra/extensions/django/db/backends/bigquery/introspection.py`**:
  - `BigQueryIntrospection(BaseDatabaseIntrospection)`:
    - `data_types_reverse`: map BigQuery standard SQL types (`INT64`, `INTEGER`, `FLOAT64`, `FLOAT`, `NUMERIC`, `BIGNUMERIC`, `BOOL`, `BOOLEAN`, `STRING`, `BYTES`, `DATE`, `DATETIME`, `TIME`, `TIMESTAMP`, `JSON`) to Django field names.
    - `_dataset_prefix()` helper local to `BigQueryIntrospection`: resolve validated dataset prefix from `self.connection.settings_dict` (`NAME` / `OPTIONS["dataset_id"]`) via `BigQueryTableIdentifier` or `ops.quote_name`.
    - `get_table_list(cursor) -> list[TableInfo]`: query `<dataset>.INFORMATION_SCHEMA.TABLES` (`table_name`, `table_type`), mapping `BASE TABLE` -> `'t'` and `VIEW`/`MATERIALIZED VIEW` -> `'v'`.
    - `get_table_description(cursor, table_name: str) -> list[FieldInfo]`: query `<dataset>.INFORMATION_SCHEMA.COLUMNS` (`column_name`, `data_type`, `is_nullable`, `column_default`) ordered by `ordinal_position`.
    - `get_sequences(cursor, table_name: str, table_fields: Iterable[Any] = ()) -> list[Any]`: return `[]` (BigQuery has no auto-increment sequences).
    - `get_relations(cursor, table_name: str) -> dict[str, tuple[str, str, Any]]`: query `<dataset>.INFORMATION_SCHEMA.KEY_COLUMN_USAGE` joined with `REFERENTIAL_CONSTRAINTS` / `CONSTRAINT_COLUMN_USAGE` when present, returning Django 6.0 3-tuples `(referenced_column, referenced_table, self.on_delete_types.get(delete_rule))`.
    - `get_constraints(cursor, table_name: str) -> dict[str, Any]`: query `<dataset>.INFORMATION_SCHEMA.TABLE_CONSTRAINTS` and `KEY_COLUMN_USAGE` for `PRIMARY KEY` and `FOREIGN KEY` (`NOT ENFORCED`) entries.
- **`src/py/vertebra/extensions/django/db/backends/bigquery/schema.py`**:
  - `BigQuerySchemaEditor(BaseDatabaseSchemaEditor)`:
    - `sql_create_table = "CREATE TABLE %(table)s (%(definition)s)"`
    - `sql_delete_table = "DROP TABLE IF EXISTS %(table)s"`
    - `sql_create_column = "ALTER TABLE %(table)s ADD COLUMN %(column)s %(definition)s"`
    - `sql_alter_column_type = "ALTER COLUMN %(column)s SET DATA TYPE %(type)s"`
    - `sql_alter_column_null = "ALTER COLUMN %(column)s DROP NOT NULL"`
    - `sql_alter_column_not_null = None` (or raise `NotSupportedError` when attempting `SET NOT NULL` since BigQuery only allows `DROP NOT NULL`)
    - `sql_delete_column = "ALTER TABLE %(table)s DROP COLUMN %(column)s"`
    - `sql_create_fk = None`, `sql_delete_fk = None`, `sql_create_index = None`, `sql_delete_index = None`, `sql_create_unique = None`, `sql_delete_unique = None`
    - Override `_create_fk_sql`, `_create_index_sql`, `_create_unique_sql`, and `create_index` / `remove_index` to emit no-op / skip unsupported traditional B-tree index and inline FK clauses cleanly (or raise `NotSupportedError` when explicitly requested for unsupported transactional/index operations as documented).
    - Implement `quote_value(value)` and `prepare_default(value)`.
- **`src/py/vertebra/extensions/django/db/backends/bigquery/base.py`**:
  - Set `SchemaEditorClass = BigQuerySchemaEditor` and `introspection_class = BigQueryIntrospection` on `DatabaseWrapper`.

## Edge Cases & Error Semantics

- **Dataset-qualified `INFORMATION_SCHEMA`**: BigQuery `INFORMATION_SCHEMA` views are scoped per dataset (`\`dataset\`.INFORMATION_SCHEMA.TABLES`). Validate dataset identifiers with `validate_identifier` / `BigQueryTableIdentifier` before interpolating into catalog queries so untrusted `NAME` settings cannot inject SQL.
- **No `NOT NULL` addition or `CASCADE` in `DROP TABLE`**: BigQuery supports `DROP NOT NULL` and `DROP TABLE IF EXISTS`, not `SET NOT NULL` or `DROP TABLE ... CASCADE`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/django/test_bigquery_backend.py`:
  - `test_bigquery_schema_editor_ddl_and_unsupported_transactional_ops`: verify `BigQuerySchemaEditor` generates valid `CREATE TABLE`, `ADD COLUMN`, `SET DATA TYPE`, `DROP NOT NULL`, `DROP COLUMN`, and `DROP TABLE IF EXISTS` SQL for a Django model while omitting inline FK/index DDL and reporting `can_rollback_ddl is False`.
  - `test_bigquery_introspection_information_schema_queries`: use a recording cursor double returning sample `INFORMATION_SCHEMA` rows to verify `get_table_list`, `get_table_description`, `get_sequences`, `get_relations` (3-tuple `(ref_col, ref_table, db_on_delete)` unpacking), and `get_constraints`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/django/db/backends/bigquery src/py/tests/unit/extensions/django/test_bigquery_backend.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/django/db/backends/bigquery src/py/tests/unit/extensions/django/test_bigquery_backend.py && uv run --no-sync mypy src/py/vertebra/extensions/django/db/backends/bigquery src/py/tests/unit/extensions/django/test_bigquery_backend.py && uv run --no-sync pytest src/py/tests/unit/extensions/django/test_bigquery_backend.py -q --tb=short
```

## Acceptance Criteria

- [x] `BigQueryIntrospection` queries dataset-scoped `INFORMATION_SCHEMA` views safely and maps BigQuery types to Django field names.
- [x] `BigQuerySchemaEditor` emits GoogleSQL DDL without `CASCADE` or unsupported B-tree index/FK DDL.
- [x] `test_bigquery_backend.py`, `ruff`, and `mypy` pass offline with zero errors.

## Notes & Discoveries

Live BigQuery dataset execution and introspection verification remain deferred to `ch07-live-cloud-and-db-tests` (`#415` `Refs`).
