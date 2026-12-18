---
type: Task
id: "ch04:t02"
chapter_id: ch04-sqlalchemy-dialects
title: "Implement BigQuery preparer, type/SQL/DDL compilers, and execution context (#403 part 1)"
description: "Add self-contained BigQueryIdentifierPreparer, BigQueryTypeCompiler, BigQueryCompiler, BigQueryDDLCompiler, and BigQueryExecutionContext in dialects/bigquery.py with SQL and DDL compilation tests."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlalchemy/dialects/bigquery.py:1-75"
  - "src/py/vertebra/extensions/sqlalchemy/types.py:825-882"
  - "src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py:52-196"
  - "src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py:521-596"
files:
  - src/py/vertebra/extensions/sqlalchemy/dialects/bigquery.py
tests:
  - src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py
estimated_loc: 240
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
  - id: sa-types
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/types.py::_compile_vector_distance_bigquery"
    title: "BigQuery vector type and distance compilers"
  - id: gcp-tests
    resource: "repo:src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py::test_bigquery_sqlalchemy21_compilation_and_execution"
    title: "GCP SQLAlchemy dialect unit tests"
tags:
  - sqlalchemy
  - bigquery
  - compiler
  - issue-403
completed_at: 2026-12-17T20:18:54Z
blocked_reason: null
---

## Objective & Scope Boundary

Implement the self-contained BigQuery SQLAlchemy identifier preparer, type compiler, SQL compiler, DDL compiler, and execution context inside `src/py/vertebra/extensions/sqlalchemy/dialects/bigquery.py` for issue `#403` part 1, wired with SQL/DDL compilation tests in `test_gcp_dialects.py` [^sa-bigquery] [^gcp-tests].

Scope boundaries:
- Keep `BigQueryIdentifierPreparer`, `BigQueryTypeCompiler`, `BigQueryCompiler`, `BigQueryDDLCompiler`, and `BigQueryExecutionContext` local to `dialects/bigquery.py`.
- Leave switching `SyncBigQueryDialect`/`AsyncBigQueryDialect` off `sqlalchemy_bigquery` and removing `alembic/impl.py` `import_optional("sqlalchemy_bigquery.base")` to `ch04:t03` (once reflection and dialect attributes land).
- Omit `from __future__ import annotations` and inline `#` comments.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlalchemy/dialects/bigquery.py:1-75` — current dialect stub [^sa-bigquery]
- `src/py/vertebra/extensions/sqlalchemy/types.py:825-882` — `@compiles(..., "bigquery")` type/distance hooks [^sa-types]
- `src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py:52-196`, `521-596` — BigQuery compilation, `Vector`, and identifier quoting assertions [^gcp-tests]

## Symbol & Signature Contracts

1. **`BigQueryIdentifierPreparer(IdentifierPreparer)`**:
   - Quote identifiers with backticks (`` ` ``), escaping embedded backticks as `` \` ``, and validate identifier/table parts cleanly (supporting `dataset.table` and `project.dataset.table` formatting).
   - Override `_requires_quotes` to return `True` (quoting identifiers unconditionally with backticks) so lowercase non-reserved column identifiers like `` `embedding` `` remain backtick-quoted (`COSINE_DISTANCE(`Documents`.`embedding`,`) per `src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py:137`.
2. **`BigQueryTypeCompiler(GenericTypeCompiler)`**:
   - Map SQLAlchemy generic types to BigQuery Standard SQL: `INT64` (`Integer`, `SmallInteger`, `BigInteger`), `FLOAT64` (`Float`), `BOOL` (`Boolean`), `STRING` (`String`, `Text`, `Unicode`, `Enum`), `BYTES` (`LargeBinary`), `NUMERIC` / `BIGNUMERIC` (`Numeric`), `DATE`, `DATETIME`, `TIME`, `TIMESTAMP`, `JSON`, `GEOGRAPHY`, `ARRAY<...>`, and `STRUCT<...>`.
3. **`BigQueryCompiler(SQLCompiler)`**:
   - Render named bind parameters as `@<name>` while keeping clean key names in `compiled.params` and `paramstyle = "named"`.
   - Support BigQuery `JSON` subscript (`JSON_VALUE` / `JSON_QUERY`), `ARRAY` subscript (`OFFSET(...)`), `IN UNNEST(...)` or expanding `IN` parameters, `REGEXP_CONTAINS`, `MOD(...)`, `CURRENT_TIMESTAMP()`, `SAFE_CAST`, `LIMIT` / `OFFSET`, and `visit_insert` without `AUTOINCREMENT` `lastrowid` assumptions.
4. **`BigQueryDDLCompiler(DDLCompiler)`**:
   - Compile `CREATE TABLE` with `NOT NULL`, `OPTIONS(description=...)`, time/range partitioning options (`bigquery_time_partitioning`, `bigquery_clustering`), and skip or emit `NOT ENFORCED` primary/foreign key constraints (`visit_primary_key_constraint`, `visit_foreign_key_constraint`, `visit_unique_constraint` returning empty or `NOT ENFORCED` per BigQuery DDL rules).
5. **`BigQueryExecutionContext(DefaultExecutionContext)`**:
   - Implement `get_insert_default` / `pre_exec` cleanly for `DefaultDialect` without relying on `sqlalchemy_bigquery`.
   - Attach `preparer`, `statement_compiler`, `ddl_compiler`, `type_compiler_cls`, and `execution_ctx_cls` on `_BigQueryDialectMixin` so `SyncBigQueryDialect`/`AsyncBigQueryDialect` use the new self-contained compilers immediately.

## Edge Cases & Error Semantics

- Quoted hyphenated table names (such as `` `user-events` ``) must quote cleanly in `SELECT`, `INSERT`, `UPDATE`, and `DELETE` without splitting on `-`.
- BigQuery `visit_bindparam` must escape or normalize bind names (`[A-Za-z_][A-Za-z0-9_]*`) so `@name` binds remain valid BigQuery parameter identifiers even when column names contain hyphens.
- `BigQueryDDLCompiler` must not emit invalid `AUTO_INCREMENT` or `SERIAL` keywords on `Integer` primary key columns.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py`**:
  - Add BigQuery compilation tests verifying backtick quoting on hyphenated table/column names, `@param` named bind syntax with `compiled.params`, `BigQueryTypeCompiler` DDL types (`INT64`, `FLOAT64`, `BOOL`, `STRING`, `BYTES`, `NUMERIC`, `TIMESTAMP`, `JSON`, `ARRAY<INT64>`), `CREATE TABLE` with `OPTIONS`, `LIMIT`/`OFFSET`, and `REGEXP_CONTAINS`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/extensions/sqlalchemy/dialects/bigquery.py src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py`
- `uv run --no-sync mypy src/py/vertebra/extensions/sqlalchemy/dialects/bigquery.py src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py -k bigquery -q --tb=short`

## Acceptance Criteria

- All BigQuery SQL, DDL, `@param` bind, and type compilation constructs execute through the self-contained classes in `dialects/bigquery.py`.
- `ruff`, `mypy`, and BigQuery tests in `test_gcp_dialects.py` pass.

## Notes & Discoveries

- `ch04:t03` completes BigQuery reflection, removes `sqlalchemy_bigquery` from `bigquery.py` and `alembic/impl.py`, and deletes BigQuery `_HAS_SQLALCHEMY_GCP` skip guards.
- `_BigQueryDialectMixin.__init__` explicitly initializes `type_compiler_instance` / `type_compiler` from `self.type_compiler_cls` when `DefaultDialect.__init__` resolves the legacy `type_compiler` attribute inherited from `_BaseBigQueryDialect`; `ch04:t03` can remove that guard once `_BaseBigQueryDialect` is replaced by `DefaultDialect`.
