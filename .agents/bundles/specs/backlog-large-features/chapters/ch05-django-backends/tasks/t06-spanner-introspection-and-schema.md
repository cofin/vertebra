---
type: Task
id: "ch05:t06"
chapter_id: ch05-django-backends
title: "Issue #406: Implement SpannerIntrospection and SpannerSchemaEditor for GoogleSQL and Spangres"
description: "Add dual-dialect SpannerIntrospection over INFORMATION_SCHEMA and SpannerSchemaEditor handling GoogleSQL trailing PRIMARY KEY and Spangres PostgreSQL DDL, wire onto spanner.base.DatabaseWrapper, and extend tests."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch05:t05"
read_set:
  - "src/py/vertebra/extensions/django/db/backends/spanner/base.py:1-136"
  - "src/py/vertebra/extensions/django/db/backends/spanner/operations.py:1-150"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/data_dictionary.py:52-120"
  - "src/py/tests/unit/extensions/django/test_spanner_backend.py:1-150"
files:
  - src/py/vertebra/extensions/django/db/backends/spanner/introspection.py
  - src/py/vertebra/extensions/django/db/backends/spanner/schema.py
  - src/py/vertebra/extensions/django/db/backends/spanner/base.py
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
    title: "Self-contained Django Spanner DatabaseWrapper"
  - id: sqlspec-spanner-dd
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/data_dictionary.py::SpannerSyncDataDictionary"
    title: "Spanner GoogleSQL and Spangres INFORMATION_SCHEMA reference"
tags:
  - django
  - spanner
  - spangres
  - introspection
  - schema-editor
---

## Objective & Scope Boundary

Implement `SpannerIntrospection` (`introspection.py`) and `SpannerSchemaEditor` (`schema.py`) supporting both GoogleSQL and Spangres dialects, wire `introspection_class` and `SchemaEditorClass` onto `DatabaseWrapper` in `src/py/vertebra/extensions/django/db/backends/spanner/base.py`, and extend `src/py/tests/unit/extensions/django/test_spanner_backend.py` (`#406` part 2).

## Bounded Read Manifest

- `src/py/vertebra/extensions/django/db/backends/spanner/base.py:1-136` — `DatabaseWrapper.dialect` and `SpannerFeatures`.
- `src/py/vertebra/extensions/django/db/backends/spanner/operations.py:1-150` — `SpannerOperations.quote_name`.
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/data_dictionary.py:52-120` — GoogleSQL vs Spangres catalog schema defaults (`""` vs `"public"`).
- `src/py/tests/unit/extensions/django/test_spanner_backend.py:1-150` — existing Spanner unit tests.

## Symbol & Signature Contracts

- **`src/py/vertebra/extensions/django/db/backends/spanner/introspection.py`**:
  - `SpannerIntrospection(BaseDatabaseIntrospection)`:
    - `data_types_reverse`: map both GoogleSQL `SPANNER_TYPE` prefixes (`INT64`, `FLOAT64`, `NUMERIC`, `BOOL`, `STRING`, `BYTES`, `DATE`, `TIMESTAMP`, `JSON`) and Spangres PostgreSQL types (`bigint`, `double precision`, `numeric`, `boolean`, `character varying`, `text`, `bytea`, `date`, `timestamp with time zone`, `jsonb`) to Django internal field names, normalizing parameterized types such as `STRING(255)` -> `STRING`.
    - `get_table_list(cursor) -> list[TableInfo]`: query `INFORMATION_SCHEMA.TABLES` scoped to `table_schema = ''` (GoogleSQL) or `table_schema = 'public'` (Spangres).
    - `get_table_description(cursor, table_name: str) -> list[FieldInfo]`: query `INFORMATION_SCHEMA.COLUMNS` (`column_name`, `spanner_type`/`data_type`, `is_nullable`, `column_default`) ordered by `ordinal_position`.
    - `get_sequences(cursor, table_name: str, table_fields: Iterable[Any] = ()) -> list[Any]`: query `INFORMATION_SCHEMA.COLUMNS` `generation_expression` / `identity_kind` (`BIT_REVERSED_POSITIVE` / `GET_NEXT_SEQUENCE_VALUE`).
    - `get_relations(cursor, table_name: str) -> dict[str, tuple[str, str, Any]]`: query `INFORMATION_SCHEMA.KEY_COLUMN_USAGE` joined with `INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE` and `INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS` (`delete_rule`) for foreign keys, returning Django 6.0 3-tuples `(referenced_column, referenced_table, self.on_delete_types.get(delete_rule))`.
    - `get_constraints(cursor, table_name: str) -> dict[str, Any]`: query `INFORMATION_SCHEMA.TABLE_CONSTRAINTS`, `KEY_COLUMN_USAGE`, `INDEXES`, and `INDEX_COLUMNS` (excluding `PRIMARY_KEY` synthetic index duplication).
- **`src/py/vertebra/extensions/django/db/backends/spanner/schema.py`**:
  - `SpannerSchemaEditor(BaseDatabaseSchemaEditor)`:
    - Helper `_is_spangres() -> bool` dispatching GoogleSQL vs Spangres DDL rules:
    - `sql_delete_table = "DROP TABLE %(table)s"` (GoogleSQL omits `CASCADE` and `IF EXISTS` or uses `DROP TABLE IF EXISTS` for Spangres)
    - `sql_create_column = "ALTER TABLE %(table)s ADD COLUMN %(column)s %(definition)s"`
    - `sql_alter_column_type`: `"ALTER COLUMN %(column)s %(type)s"` in GoogleSQL (without `TYPE` keyword) vs `"ALTER COLUMN %(column)s TYPE %(type)s"` in Spangres.
    - `sql_delete_index`: `"DROP INDEX %(name)s"` in GoogleSQL (plus `DROP INDEX IF EXISTS` in Spangres).
    - Override `table_sql(model)`: in GoogleSQL mode, extract primary key columns from `model._meta.pk` / `local_fields` and emit `CREATE TABLE \`table\` (...) PRIMARY KEY (\`pk\`)` (omitting inline `PRIMARY KEY` inside the column definition so GoogleSQL syntax is valid); in Spangres mode, keep inline `PRIMARY KEY`.
    - Implement `quote_value(value)` and `prepare_default(value)`.
- **`src/py/vertebra/extensions/django/db/backends/spanner/base.py`**:
  - Set `SchemaEditorClass = SpannerSchemaEditor` and `introspection_class = SpannerIntrospection` on `DatabaseWrapper`.

## Edge Cases & Error Semantics

- **GoogleSQL `PRIMARY KEY (...)` placement**: Spanner GoogleSQL rejects `CREATE TABLE t (id INT64 PRIMARY KEY, ...)` and requires `CREATE TABLE t (id INT64 NOT NULL, ...) PRIMARY KEY (id)`. `SpannerSchemaEditor.table_sql` must emit the trailing `PRIMARY KEY (...)` clause for GoogleSQL.
- **Parameterized `SPANNER_TYPE` normalization**: `STRING(64)`, `STRING(MAX)`, and `BYTES(MAX)` must strip length suffixes when looking up `data_types_reverse` while extracting `internal_size` for `FieldInfo`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/django/test_spanner_backend.py`:
  - `test_spanner_schema_editor_googlesql_and_spangres_ddl`: verify `SpannerSchemaEditor.table_sql` emits `CREATE TABLE \`...\` (...) PRIMARY KEY (\`id\`)` for GoogleSQL and standard PostgreSQL DDL for Spangres, plus column add/alter and `DROP INDEX` / `DROP TABLE` SQL.
  - `test_spanner_introspection_googlesql_and_spangres`: use a recording cursor double returning sample `INFORMATION_SCHEMA` rows to verify `get_table_list`, `get_table_description` (including `STRING(128)` / `STRING(MAX)`), `get_relations` (3-tuple `(ref_col, ref_table, db_on_delete)` unpacking), and `get_constraints` for both dialects.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/django/db/backends/spanner src/py/tests/unit/extensions/django/test_spanner_backend.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/django/db/backends/spanner src/py/tests/unit/extensions/django/test_spanner_backend.py && uv run --no-sync mypy src/py/vertebra/extensions/django/db/backends/spanner src/py/tests/unit/extensions/django/test_spanner_backend.py && uv run --no-sync pytest src/py/tests/unit/extensions/django/test_spanner_backend.py -q --tb=short
```

## Acceptance Criteria

- [x] `SpannerIntrospection` and `SpannerSchemaEditor` handle both GoogleSQL and Spangres DDL and `INFORMATION_SCHEMA` catalog formats.
- [x] `SpannerDatabaseWrapper` wires `SpannerIntrospection` and `SpannerSchemaEditor` with zero dependency on `django-google-spanner`.
- [x] `test_spanner_backend.py`, `ruff`, and `mypy` pass offline with zero errors.

## Notes & Discoveries

Live Spanner server/emulator verification of generated DDL and introspection queries is deferred to `ch07-live-cloud-and-db-tests` (`#415` `Refs`).
