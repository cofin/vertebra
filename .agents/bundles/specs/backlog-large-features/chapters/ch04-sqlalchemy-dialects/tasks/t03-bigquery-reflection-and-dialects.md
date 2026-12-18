---
type: Task
id: "ch04:t03"
chapter_id: ch04-sqlalchemy-dialects
title: "Complete BigQuery reflection, dialect classes, Alembic cleanup, and opt-in live test (#403 part 2)"
description: "Switch SyncBigQueryDialect and AsyncBigQueryDialect onto DefaultDialect, implement INFORMATION_SCHEMA reflection, remove sqlalchemy-bigquery imports from bigquery.py and alembic/impl.py, and add opt-in live test."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch04:t02"
read_set:
  - "src/py/vertebra/extensions/sqlalchemy/dialects/bigquery.py:1-75"
  - "src/py/vertebra/extensions/sqlalchemy/dialects/_base.py:28-165"
  - "src/py/vertebra/extensions/sqlalchemy/alembic/impl.py:48-70"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/data_dictionary.py:72-120"
  - "src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py:113-196"
  - "src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py:598-634"
  - "src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py:758-827"
files:
  - src/py/vertebra/extensions/sqlalchemy/dialects/bigquery.py
  - src/py/vertebra/extensions/sqlalchemy/alembic/impl.py
tests:
  - src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py
estimated_loc: 230
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca1af8b78
sources:
  - id: sa-bigquery
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/bigquery.py::SyncBigQueryDialect"
    title: "BigQuery SQLAlchemy dialect module"
  - id: sa-alembic-impl
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/alembic/impl.py::BigQueryAlembicImpl"
    title: "BigQuery Alembic implementation"
  - id: sqlspec-bq-dd
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/data_dictionary.py::BigQuerySyncDataDictionary"
    title: "Reference BigQuery INFORMATION_SCHEMA queries"
  - id: gcp-tests
    resource: "repo:src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py::test_bigquery_and_spanner_missing_dependency_raises"
    title: "GCP dialect reflection and dependency isolation tests"
tags:
  - sqlalchemy
  - bigquery
  - reflection
  - issue-403
completed_at: 2026-12-17T20:30:22Z
blocked_reason: null
---

## Objective & Scope Boundary

Complete the self-contained BigQuery SQLAlchemy dialect in `src/py/vertebra/extensions/sqlalchemy/dialects/bigquery.py` over `DefaultDialect`, remove `sqlalchemy_bigquery` from both `bigquery.py` and `alembic/impl.py`, and verify reflection, protocol execution, and opt-in live BigQuery execution in `test_gcp_dialects.py` (`#403` part 2) [^sa-bigquery] [^sa-alembic-impl].

Scope boundaries:
- Do not modify `spanner.py` or Spanner skip guards in `test_gcp_dialects.py` (owned by `ch04:t04` and `ch04:t05`).
- Do not add cross-adapter helper modules.
- Link any cloud-only live BigQuery verification via `Refs #403` and guard it behind `VERTEBRA_LIVE_BIGQUERY=1`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlalchemy/dialects/bigquery.py:1-75` — dialect mixins and base class [^sa-bigquery]
- `src/py/vertebra/extensions/sqlalchemy/alembic/impl.py:48-70` — `import_optional("sqlalchemy_bigquery.base")` removal seam [^sa-alembic-impl]
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/data_dictionary.py:72-120` — `INFORMATION_SCHEMA` catalog patterns [^sqlspec-bq-dd]
- `src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py:113-196`, `598-634`, `758-827` — BigQuery execution, pool, disconnect, and dependency tests [^gcp-tests]

## Symbol & Signature Contracts

1. **`_BigQueryDialectMixin`, `SyncBigQueryDialect`, `AsyncBigQueryDialect` (`dialects/bigquery.py`)**:
   - Subclass `sqlalchemy.engine.default.DefaultDialect` directly (`SyncBigQueryDialect(_BigQueryDialectMixin, _SyncDialectMixin, DefaultDialect)`, `AsyncBigQueryDialect(_BigQueryDialectMixin, _AsyncDialectMixin, DefaultDialect)`), removing `ensure_module("sqlalchemy_bigquery", ...)`.
   - Set dialect capability flags: `supports_alter = True`, `supports_comments = True`, `inline_comments = True`, `supports_pk_autoincrement = False`, `supports_default_values = False`, `supports_empty_insert = False`, `supports_multivalues_insert = True`, `supports_sequences = False`, `supports_identity_columns = False`, `supports_native_boolean = True`, `supports_native_decimal = True`, `supports_native_jsonb = False`, `postfetch_lastrowid = False`, `insert_returning = False`, `update_returning = False`, `delete_returning = False`, `supports_statement_cache = True`, `paramstyle = "named"`, `default_paramstyle = "named"`, `positional = False`.
   - Define `ischema_names` (`INT64`, `FLOAT64`, `BOOL`, `STRING`, `BYTES`, `NUMERIC`, `BIGNUMERIC`, `DATE`, `DATETIME`, `TIME`, `TIMESTAMP`, `JSON`, `GEOGRAPHY`) and `colspecs`.
   - Implement `INFORMATION_SCHEMA` reflection on `_BigQueryDialectMixin`: `get_schema_names`, `get_table_names`, `get_view_names`, `get_view_definition`, `has_table`, `get_columns`, `get_pk_constraint`, `get_foreign_keys`, `get_indexes`, and `get_table_comment`, plus `do_ping` (`SELECT 1`), `do_rollback`, and `_get_server_version_info` returning `None`.
2. **`src/py/vertebra/extensions/sqlalchemy/alembic/impl.py`**:
   - Remove `import_optional("sqlalchemy_bigquery.base")` (line 55); keep `BigQueryAlembicImpl(DefaultImpl)` with `__dialect__ = "bigquery"` and `transactional_ddl = False`.
3. **Tests (`src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py`)**:
   - Unconditionally test `SyncBigQueryDialect` and `AsyncBigQueryDialect` (removing `_HAS_SQLALCHEMY_GCP` guards on BigQuery tests).
   - Verify `sqlalchemy_bigquery` is never imported (`sys.modules["sqlalchemy_bigquery"] = None` isolation test).
   - Add protocol-fake reflection tests (`get_schema_names`, `get_table_names`, `get_view_names`, `has_table`, `get_columns`, `get_pk_constraint`, `get_foreign_keys`) and an opt-in live BigQuery test guarded by `VERTEBRA_LIVE_BIGQUERY=1` and `VERTEBRA_BIGQUERY_PROJECT` (`Refs #403`).

## Edge Cases & Error Semantics

- Dataset schema scoping: `schema` parameter in BigQuery reflection maps to `<dataset>` (or `<project>.<dataset>`), falling back to the connection URL's dataset when `schema=None`.
- Unimplemented or unsupported BigQuery constraints (such as server-enforced unique/check constraints) return `[]` from `get_unique_constraints` / `get_check_constraints` without issuing invalid catalog queries.
- Offline CI runs skip only the env-gated `VERTEBRA_LIVE_BIGQUERY=1` integration test; all unit compilation, execution, reflection, pool, and disconnect tests run unconditionally.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py`**:
  - Verify `SyncBigQueryDialect` / `AsyncBigQueryDialect` work when `sys.modules["sqlalchemy_bigquery"] = None`.
  - Exercise `sqlalchemy.inspect(engine)` reflection queries against `_ProtocolFakeGCPDriver` for `get_schema_names`, `get_table_names`, `get_view_names`, `get_columns`, `get_pk_constraint`, and `get_foreign_keys`.
  - Exercise `DefaultImpl.get_by_dialect(SyncBigQueryDialect()) is BigQueryAlembicImpl` without `sqlalchemy_bigquery`.
  - Add `@pytest.mark.skipif(os.environ.get("VERTEBRA_LIVE_BIGQUERY") != "1", ...)` live BigQuery round-trip test (`Refs #403`).

## Verification

- `uv run --no-sync ruff check src/py/vertebra/extensions/sqlalchemy/dialects/bigquery.py src/py/vertebra/extensions/sqlalchemy/alembic/impl.py src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py`
- `uv run --no-sync mypy src/py/vertebra/extensions/sqlalchemy/dialects/bigquery.py src/py/vertebra/extensions/sqlalchemy/alembic/impl.py src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py -k bigquery -q --tb=short`

## Acceptance Criteria

- `bigquery.py` and `alembic/impl.py` contain zero references to `sqlalchemy_bigquery`.
- All BigQuery SQLAlchemy unit tests pass unconditionally without `sqlalchemy-bigquery` installed, and the opt-in live test skips cleanly unless `VERTEBRA_LIVE_BIGQUERY=1`.

## Notes & Discoveries

- Removing `sqlalchemy-bigquery` from `pyproject.toml`, `uv.lock`, and `check_extras.py` lands in `ch04:t16` and `ch04:t17`.
- `SyncBigQueryDialect` and `AsyncBigQueryDialect` declare `supports_statement_cache = True` directly on each concrete leaf dialect class in addition to `_BigQueryDialectMixin` because SQLAlchemy 2.1 checks `cls.__dict__.get("supports_statement_cache")` directly.
- Opt-in live BigQuery verification (`test_bigquery_live_roundtrip_and_reflection`, guarded by `VERTEBRA_LIVE_BIGQUERY=1` and `VERTEBRA_BIGQUERY_PROJECT`, `Refs #403`) was skipped in offline runs; all compilation, dependency-isolation, and `INFORMATION_SCHEMA` reflection tests ran against `_BigQueryReflectionFakeDriver`.
