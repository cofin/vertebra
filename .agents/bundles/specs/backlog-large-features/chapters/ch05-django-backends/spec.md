---
type: Spec
flow_id: backlog-large-features
parent_flow: backlog-large-features
chapter_id: ch05-django-backends
title: "Django Backends for DuckDB, BigQuery, Spanner, and SQL Server"
description: "Implement self-contained Django DatabaseWrapper backends for DuckDB (#402), BigQuery (#404), Cloud Spanner GoogleSQL and Spangres without django-google-spanner (#406), and SQL Server (#407), and allow all backends in VertebraPlugin."
status: implemented
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: ch05-django-backends
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
last_reviewed_commit: f2ff9008b
created_at: "2026-12-16T01:28:00Z"
tags:
  - django
  - duckdb
  - bigquery
  - spanner
  - spangres
  - mssql
  - backends
sources:
  - id: root-spec
    resource: "repo:.agents/bundles/specs/backlog-large-features/spec.md"
    title: "Backlog Large Features Stacked PR Suite Root Specification"
  - id: workflow
    resource: "repo:.agents/bundles/knowledge/workflow.md"
    title: "Project Workflow, Verification Commands, and Polyglot Rules"
  - id: django-backends-mixin
    resource: "repo:src/py/vertebra/extensions/django/db/backends/__init__.py::DatabaseWrapperMixin"
    title: "Shared Django DatabaseWrapperMixin over vertebra.db.dbapi"
  - id: django-cursor-base
    resource: "repo:src/py/vertebra/extensions/django/db/backends/_cursor.py::_NamedFormatCursorWrapper"
    title: "Slotted Django DB-API cursor wrappers and named parameter binding"
  - id: django-pg-base
    resource: "repo:src/py/vertebra/extensions/django/db/backends/postgresql/base.py::DatabaseWrapper"
    title: "Reference driver-free Django PostgreSQL DatabaseWrapper, Features, Operations, Introspection, and SchemaEditor"
  - id: django-spanner-base
    resource: "repo:src/py/vertebra/extensions/django/db/backends/spanner/base.py::DatabaseWrapper"
    title: "Existing Django Cloud Spanner wrapper currently gated on django-google-spanner"
  - id: django-plugin
    resource: "repo:src/py/vertebra/extensions/django/plugin.py::VertebraPlugin"
    title: "VertebraPlugin Django settings validation and backend allowlist"
  - id: duckdb-config
    resource: "repo:src/py/vertebra/db/adapters/duckdb/config.py::DuckDBConfig"
    title: "DuckDB engine configuration struct"
  - id: bigquery-config
    resource: "repo:src/py/vertebra/db/adapters/bigquery/config.py::BigQueryConfig"
    title: "Google BigQuery configuration struct and DSN parser"
  - id: spanner-config
    resource: "repo:src/py/vertebra/db/adapters/spanner/config.py::SpannerConfig"
    title: "Google Cloud Spanner configuration struct and GoogleSQL/Spangres dialect fields"
  - id: mssql-config
    resource: "repo:src/py/vertebra/db/adapters/mssql/config.py::MSSQLConfig"
    title: "SQL Server TDS 7.4 configuration struct, TLS profile, and Entra forwarding"
  - id: django-orm-tests
    resource: "repo:src/py/tests/unit/extensions/django/test_orm.py"
    title: "Canonical Django ORM and DatabaseWrapper unit test suite"
  - id: django-plugin-tests
    resource: "repo:src/py/tests/unit/extensions/django/test_plugin.py"
    title: "Canonical Django VertebraPlugin unit test suite"
---

# Chapter 05: Django Backends for DuckDB, BigQuery, Spanner, and SQL Server

<!-- truth: start -->
- Resolves issues `#402` (DuckDB), `#404` (BigQuery), `#406` (self-contained Spanner), and `#407` (SQL Server) across 10 task worksheets (`ch05:t01`–`ch05:t10`) as an independent root PR atop `backlog-fixes` [^root-spec].
- Each backend under `src/py/vertebra/extensions/django/db/backends/{duckdb,bigquery,spanner,mssql}/` owns its own `DatabaseWrapper`, cursor wrapper, `Features`, `Operations`, `Introspection`, `SchemaEditor`, `Client`, `Creation`, and `Validation` over `DatabaseWrapperMixin` and `SyncDBAPIConnection` with zero cross-adapter shared helper modules or compatibility shims [^django-backends-mixin] [^django-cursor-base].
- Issue `#406` removes `ensure_module("django_spanner.base", package="django-google-spanner")` from `spanner/base.py` and delivers native GoogleSQL (`@p0` placeholders, `` `col` `` quotes, `CREATE TABLE (...) PRIMARY KEY (...)`, `THEN RETURN`) and Spangres (`$1` placeholders, `"col"` quotes, `RETURNING`) support [^django-spanner-base] [^spanner-config].
- Issue `#407` adds `mssql/compiler.py` (`ORDER BY (SELECT NULL)` pagination fallback, `INSERT ... OUTPUT INSERTED.[col] VALUES`, and `SET IDENTITY_INSERT` wrapping) alongside bracket-safe `%s` to `?` translation and `MSSQLConfig` Entra/TLS option mapping [^mssql-config].
- `ch05:t10` enables `bigquery`, `duckdb`, and `mssql` in `VertebraPlugin` [^django-plugin] and syncs `test_plugin.py` and `test_orm.py` [^django-plugin-tests] [^django-orm-tests].
- DuckDB (`#402`) is verified end-to-end against live embedded `:memory:` DuckDB; BigQuery (`#404`), Spanner (`#406`), and MSSQL (`#407`) are verified offline with driver/cursor doubles, deferring live cloud/vendor verification and OKF limitation updates to `ch07-live-cloud-and-db-tests` (`Refs`) [^root-spec].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Scope & Verified Baseline

`ch05-django-backends` implements four large-feature issues (`#402`, `#404`, `#406`, `#407`) atop the `backlog-fixes` baseline where `BigQueryConfig` and `SpannerConfig` clear `requires_statement_autocommit` (`backlog-fixes` `ch05:t07`) and `MSSQLConfig` accepts `ca_pem: bytes | str | None` and forwards Entra parameters (`backlog-fixes` `ch06:t03`) [^root-spec]:

- **DuckDB (`#402`, `ch05:t01`–`ch05:t02`)**: No Django backend directory exists under `src/py/vertebra/extensions/django/db/backends/`. DuckDB requires explicit sequences (`CREATE SEQUENCE ...` + `DEFAULT nextval('...')`) for `AutoField`/`BigAutoField`/`SmallAutoField` columns and supports `RETURNING` on inserts (`lastrowid` is `None` in `vertebra-duckdb`) [^duckdb-config].
- **BigQuery (`#404`, `ch05:t03`–`ch05:t04`)**: No Django backend directory exists. BigQuery uses GoogleSQL backtick identifiers, `@p0` named parameters (`BigQueryCore.encode_parameters_json` accepts named `dict` mappings), and `INFORMATION_SCHEMA`, while lacking transactional DDL, savepoints, enforced foreign keys, and auto-increment keys [^bigquery-config].
- **Spanner (`#406`, `ch05:t05`–`ch05:t06`)**: `spanner/base.py` currently calls `ensure_module("django_spanner.base", package="django-google-spanner")` in `__init__`, leaves `Operations`, `Features`, `Introspection`, `SchemaEditor`, `Client`, `Creation`, and `Validation` at Django's abstract `BaseDatabase*` defaults, and lacks `DatabaseWrapper` re-export in `spanner/__init__.py` and `$1` placeholder mapping for `spangres` [^django-spanner-base] [^spanner-config].
- **SQL Server (`#407`, `ch05:t07`–`ch05:t09`)**: No Django backend directory exists. `translate_format_placeholders` assumes symmetric identifier quotes (`c == quote_ch`), so MSSQL needs its own `[bracket]`-aware `%s` to `?` scanner alongside T-SQL `OFFSET ... FETCH NEXT`, `ORDER BY (SELECT NULL)` fallback, `OUTPUT INSERTED` placement before `VALUES`, `IDENTITY(1, 1)`, and `SAVE TRANSACTION` savepoints [^django-backends-mixin] [^mssql-config].
- **Plugin & Canonical Test Sync (`ch05:t10`)**: `VertebraPlugin._UNSUPPORTED_VERTEBRA_BACKENDS` currently rejects `("bigquery", "duckdb", "mssql")` [^django-plugin], and `test_orm.py` asserts `MissingDependencyError` for `django-google-spanner` [^django-orm-tests].

### 1.2 Baseline Invariants

- Python modules omit `from __future__ import annotations`, use PEP 585/604/695 annotations and Google docstrings with zero inline `#` comments, and pass `ruff check`, `ruff format --check`, and `mypy` [^workflow].
- Each backend keeps all dialect helpers self-contained in its own package (`duckdb/`, `bigquery/`, `spanner/`, `mssql/`) with zero new shared helper modules in `backends/` and zero `sys.modules` driver shims (`duckdb_engine`, `django_spanner`, `pyodbc`, `pymssql`).
- Every backend isolates `django.*` imports behind `if TYPE_CHECKING:` and lazy `ensure_module(..., package="django")` at module load, and overrides `BaseDatabaseFeatures.supports_transactions` so Django never runs `CREATE TABLE ROLLBACK_TEST` probes unexpectedly.
- `pyproject.toml` and `.agents/bundles/knowledge/**` remain untouched in `ch05`; `ch07` handles env-gated live integration suites (`#415`) and OKF limitation updates [^root-spec].

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`C5.R1`..`C5.R5`)

- **`C5.R1` (`#402` DuckDB -> `ch05:t01`–`ch05:t02`)**: Implement `vertebra.extensions.django.db.backends.duckdb` (`DatabaseWrapper`, `DuckDBCursorWrapper`, `DuckDBFeatures`, `DuckDBOperations`, `DuckDBIntrospection`, `DuckDBSchemaEditor`, `DuckDBClient`, `DuckDBCreation`, `DuckDBValidation`) over `DuckDBConfig` and `SyncDBAPIConnection` [^duckdb-config] [^django-backends-mixin]. Support sequence-backed `AutoField` DDL, `INSERT ... RETURNING`, `information_schema` and `duckdb_constraints()` / `duckdb_sequences()` introspection, and live `:memory:` ORM and migration verification.
- **`C5.R2` (`#404` BigQuery -> `ch05:t03`–`ch05:t04`)**: Implement `vertebra.extensions.django.db.backends.bigquery` (`DatabaseWrapper`, `BigQueryCursorWrapper`, `BigQueryFeatures`, `BigQueryOperations`, `BigQueryIntrospection`, `BigQuerySchemaEditor`, `BigQueryClient`, `BigQueryCreation`, `BigQueryValidation`) over `BigQueryConfig` [^bigquery-config]. Translate `%s` to `@p0` named binds, emit GoogleSQL DDL/types (`INT64`, `FLOAT64`, `STRING`, `BOOL`, `BYTES`, `NUMERIC`, `TIMESTAMP`, `JSON`), query dataset `INFORMATION_SCHEMA`, and report `supports_transactions = False`, `can_rollback_ddl = False`, and `supports_foreign_keys = False`.
- **`C5.R3` (`#406` Self-Contained Spanner -> `ch05:t05`–`ch05:t06`)**: Remove the `django_spanner.base` (`django-google-spanner`) dependency check from `spanner/base.py`, export `DatabaseWrapper` from `spanner/__init__.py`, and implement native `SpannerFeatures`, `SpannerOperations`, `SpannerIntrospection`, `SpannerSchemaEditor`, `SpannerClient`, `SpannerCreation`, and `SpannerValidation` supporting both GoogleSQL (`@p0`, `` `col` ``, trailing `PRIMARY KEY (...)`, `THEN RETURN`) and Spangres (`$1`, `"col"`, `RETURNING`) [^django-spanner-base] [^spanner-config].
- **`C5.R4` (`#407` SQL Server -> `ch05:t07`–`ch05:t09`)**: Implement `vertebra.extensions.django.db.backends.mssql` (`DatabaseWrapper`, `MSSQLCursorWrapper`, `MSSQLFeatures`, `MSSQLOperations`, `MSSQLIntrospection`, `MSSQLSchemaEditor`, `MSSQLCompiler` suite, `MSSQLClient`, `MSSQLCreation`, `MSSQLValidation`) over `MSSQLConfig` [^mssql-config]. Map `HOST\INSTANCE`, TLS/PEM, Cloud SQL, and Entra options; translate `%s` to `?` outside `[...]` brackets, quotes, and comments; emit T-SQL `IDENTITY(1, 1)`, `OUTPUT INSERTED.[col]`, `ORDER BY (SELECT NULL)` pagination fallback, `SAVE TRANSACTION` savepoints, and `INFORMATION_SCHEMA` / `sys.*` introspection.
- **`C5.R5` (Plugin & Canonical Suite Sync -> `ch05:t10`)**: Allow `bigquery`, `duckdb`, `mssql`, and `spanner` in `VertebraPlugin._validate_settings` [^django-plugin], update `test_plugin.py` [^django-plugin-tests], and update `test_orm.py` to remove `django_spanner` failure assertions and test all new wrappers and slotted cursor classes without driver shims [^django-orm-tests].

### Non-Goals

- Do not touch `pyproject.toml`, `tools/scripts/check_extras.py`, `src/py/vertebra/extensions/django/db/backends/__init__.py`, or `backends/_cursor.py`.
- Do not introduce new cross-adapter helper modules shared across `{duckdb,bigquery,spanner,mssql}` or compatibility shims (`django_spanner`, `duckdb_engine`, `pyodbc`, `pymssql`).
- Do not require live BigQuery, Spanner, or SQL Server network servers in `ch05` unit suites; opt-in live cloud and multi-engine tests and OKF limitation updates belong to `ch07-live-cloud-and-db-tests` [^root-spec].

### Failure Modes

- **Bracket-quote skipping in MSSQL placeholders**: `translate_format_placeholders` matches identical opening/closing characters (`c == quote_ch`), so passing `"["` fails to close on `"]"`; `mssql/base.py` must use a dedicated `_format_to_qmark_mssql` scanner that closes `[` on `]` (handling `]]` escapes).
- **DuckDB `AutoField` `NOT NULL` failures**: DuckDB rejects `INSERT INTO t (name) VALUES (?) RETURNING id` on `INTEGER PRIMARY KEY` without `DEFAULT nextval(...)`; `DuckDBSchemaEditor` must create and attach a sequence per auto-increment primary key.
- **T-SQL `OFFSET` and `OUTPUT INSERTED` syntax rejections**: T-SQL rejects `OFFSET ... ROWS` without an `ORDER BY` clause and rejects `OUTPUT INSERTED` after `VALUES (...)`; `mssql/compiler.py` must inject `ORDER BY (SELECT NULL)` on un-ordered sliced queries and emit `OUTPUT INSERTED` before `VALUES`.
- **Spanner GoogleSQL vs Spangres syntax drift**: Emitting `@p0` or trailing `PRIMARY KEY (...)` on `spangres`, or `$1` / inline `PRIMARY KEY` on `googlesql`, fails Spanner execution; `SpannerCursorWrapper`, `SpannerOperations`, `SpannerSchemaEditor`, and `SpannerIntrospection` must dispatch cleanly on `self.dialect`.

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Module Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| Per-Engine Backend Structure | Self-contained `base.py`, `operations.py`, `introspection.py`, `schema.py` (plus `mssql/compiler.py`) per engine over existing `DatabaseWrapperMixin` [^django-backends-mixin] | (B) Single monolithic `base.py` per engine (>500 LOC); (C) Shared cross-engine SQL/introspection helper package | **Depth:** high (each backend owns its dialect semantics and stays <= 250 LOC per task); **Locality:** isolated inside each engine directory; **Adapters:** `0` cross-adapter shims, avoiding the bloat of (B) and coupling of (C). |
| Spanner Dual-Dialect Support (`#406`) | Keep slotted `SpannerCursorWrapper` (`@p0` GoogleSQL) plus slotted `SpangresCursorWrapper` (`$1` / `p1..pN` Spangres) and dispatch inside `spanner/` [^django-spanner-base] [^spanner-config] | (B) Split `backends/spangres/` as a separate Django engine; (C) Route Spangres through `backends/postgresql/` | **Depth:** high (`1` `spanner` backend supports both `DIALECT` values matching `SpannerConfig`); **Locality:** confined to `spanner/`; **Adapters:** `0` cross-backend imports or duplicate packages. |
| MSSQL Pagination & `OUTPUT` Compilation (`#407`) | Dedicated `mssql/compiler.py` (`SQLCompiler`, `SQLInsertCompiler`) referenced via `MSSQLOperations.compiler_module` | (B) Regex-rewrite compiled SQL strings inside `MSSQLCursorWrapper.execute`; (C) Inherit Django's default `SQLCompiler` without `OUTPUT`/`ORDER BY` handling | **Depth:** high (AST-level T-SQL generation without runtime regex hacks); **Locality:** isolated to `mssql/compiler.py`; **Adapters:** `0` string-rewriting shims. |

## 3. Documentation & OKF Knowledge Plan

No shared OKF knowledge or limitation chapters are edited in `ch05`. Once `ch05` lands, `ch07-live-cloud-and-db-tests` updates `.agents/bundles/knowledge/domains/data/database-driver-limitations.md`, `.agents/bundles/knowledge/domains/framework/framework-extension-limitations.md`, and `.agents/bundles/knowledge/domains/extensions/litestar.md` to record resolved Django backend capabilities (`#402`, `#404`, `#406`, `#407`) and document that live BigQuery, Spanner, and SQL Server server-backed Django paths await env-gated `ch07` verification (`Refs #404`, `Refs #406`, `Refs #407` for cloud/vendor live paths) [^root-spec].

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task ID | Owning Files | Canonical Test File |
| --- | --- | --- | --- | --- |
| `C5.R1` DuckDB wrapper, features, operations | `#402` | `"ch05:t01"` | `src/py/vertebra/extensions/django/db/backends/duckdb/{__init__.py,base.py,operations.py}` | `src/py/tests/unit/extensions/django/test_duckdb_backend.py` |
| `C5.R1` DuckDB introspection & schema editor | `#402` | `"ch05:t02"` | `src/py/vertebra/extensions/django/db/backends/duckdb/{introspection.py,schema.py,base.py}` | `src/py/tests/unit/extensions/django/test_duckdb_backend.py` |
| `C5.R2` BigQuery wrapper, features, operations | `#404` | `"ch05:t03"` | `src/py/vertebra/extensions/django/db/backends/bigquery/{__init__.py,base.py,operations.py}` | `src/py/tests/unit/extensions/django/test_bigquery_backend.py` |
| `C5.R2` BigQuery introspection & schema editor | `#404` | `"ch05:t04"` | `src/py/vertebra/extensions/django/db/backends/bigquery/{introspection.py,schema.py,base.py}` | `src/py/tests/unit/extensions/django/test_bigquery_backend.py` |
| `C5.R3` Spanner self-contained wrapper & operations | `#406` | `"ch05:t05"` | `src/py/vertebra/extensions/django/db/backends/spanner/{__init__.py,base.py,operations.py}` | `src/py/tests/unit/extensions/django/test_spanner_backend.py` |
| `C5.R3` Spanner introspection & schema editor | `#406` | `"ch05:t06"` | `src/py/vertebra/extensions/django/db/backends/spanner/{introspection.py,schema.py,base.py}` | `src/py/tests/unit/extensions/django/test_spanner_backend.py` |
| `C5.R4` MSSQL wrapper, features, operations | `#407` | `"ch05:t07"` | `src/py/vertebra/extensions/django/db/backends/mssql/{__init__.py,base.py,operations.py}` | `src/py/tests/unit/extensions/django/test_mssql_backend.py` |
| `C5.R4` MSSQL introspection & schema editor | `#407` | `"ch05:t08"` | `src/py/vertebra/extensions/django/db/backends/mssql/{introspection.py,schema.py,base.py}` | `src/py/tests/unit/extensions/django/test_mssql_backend.py` |
| `C5.R4` MSSQL T-SQL compiler | `#407` | `"ch05:t09"` | `src/py/vertebra/extensions/django/db/backends/mssql/{compiler.py,operations.py}` | `src/py/tests/unit/extensions/django/test_mssql_backend.py` |
| `C5.R5` Plugin allowlist & Django suite sync | `#402`–`#407` | `"ch05:t10"` | `src/py/vertebra/extensions/django/plugin.py` | `src/py/tests/unit/extensions/django/{test_plugin.py,test_orm.py}` |

## 5. Implementation Plan

### Tasks

- [x] [f2ff900] `"ch05:t01"` — `#402`: Implement DuckDB `DatabaseWrapper`, `DuckDBCursorWrapper`, `DuckDBFeatures`, `DuckDBClient`, `DuckDBValidation`, `DuckDBCreation`, and `DuckDBOperations` ([tasks/t01-duckdb-wrapper-features-operations.md](tasks/t01-duckdb-wrapper-features-operations.md))
- [x] [f2ff900] `"ch05:t02"` — `#402`: Implement `DuckDBIntrospection`, `DuckDBSchemaEditor` (sequence-backed `AutoField`), wire `base.py`, and run live `:memory:` ORM tests ([tasks/t02-duckdb-introspection-and-schema.md](tasks/t02-duckdb-introspection-and-schema.md); `depends_on: ["ch05:t01"]`)
- [x] [f2ff900] `"ch05:t03"` — `#404`: Implement BigQuery `DatabaseWrapper`, `BigQueryCursorWrapper` (`@p0`), `BigQueryFeatures`, `BigQueryClient`, `BigQueryValidation`, `BigQueryCreation`, and `BigQueryOperations` ([tasks/t03-bigquery-wrapper-features-operations.md](tasks/t03-bigquery-wrapper-features-operations.md))
- [x] [f2ff900] `"ch05:t04"` — `#404`: Implement `BigQueryIntrospection`, `BigQuerySchemaEditor`, and wire `base.py` ([tasks/t04-bigquery-introspection-and-schema.md](tasks/t04-bigquery-introspection-and-schema.md); `depends_on: ["ch05:t03"]`)
- [x] [f2ff900] `"ch05:t05"` — `#406`: Remove `django_spanner` gate from `spanner/base.py`, export `DatabaseWrapper` in `__init__.py`, and implement dual-dialect `SpannerCursorWrapper`/`SpangresCursorWrapper`, `SpannerFeatures`, `SpannerClient`, `SpannerValidation`, `SpannerCreation`, and `SpannerOperations` ([tasks/t05-spanner-self-contained-wrapper-operations.md](tasks/t05-spanner-self-contained-wrapper-operations.md))
- [x] [f2ff900] `"ch05:t06"` — `#406`: Implement `SpannerIntrospection` and `SpannerSchemaEditor` for GoogleSQL and Spangres, and wire `base.py` ([tasks/t06-spanner-introspection-and-schema.md](tasks/t06-spanner-introspection-and-schema.md); `depends_on: ["ch05:t05"]`)
- [x] [f2ff900] `"ch05:t07"` — `#407`: Implement MSSQL `DatabaseWrapper`, `MSSQLCursorWrapper` (`[...]`-safe `%s` to `?`), `MSSQLFeatures`, `MSSQLClient`, `MSSQLValidation`, `MSSQLCreation`, and `MSSQLOperations` ([tasks/t07-mssql-wrapper-features-operations.md](tasks/t07-mssql-wrapper-features-operations.md))
- [x] [f2ff900] `"ch05:t08"` — `#407`: Implement `MSSQLIntrospection` and `MSSQLSchemaEditor`, and wire `base.py` ([tasks/t08-mssql-introspection-and-schema.md](tasks/t08-mssql-introspection-and-schema.md); `depends_on: ["ch05:t07"]`)
- [x] [f2ff900] `"ch05:t09"` — `#407`: Implement `mssql/compiler.py` (`ORDER BY (SELECT NULL)` pagination fallback, `OUTPUT INSERTED`, `SET IDENTITY_INSERT`) and wire `compiler_module` ([tasks/t09-mssql-tsql-compiler.md](tasks/t09-mssql-tsql-compiler.md); `depends_on: ["ch05:t08"]`)
- [x] [f2ff900] `"ch05:t10"` — `#402`, `#404`, `#406`, `#407`: Allow all backends in `VertebraPlugin` (`plugin.py`) and sync `test_plugin.py` and `test_orm.py` ([tasks/t10-plugin-allowlist-and-django-suite-sync.md](tasks/t10-plugin-allowlist-and-django-suite-sync.md); `depends_on: ["ch05:t02", "ch05:t04", "ch05:t06", "ch05:t09"]`)

### Chapter Verification Checkpoint

After completing `ch05:t01`–`ch05:t10`, run quiet Ruff (`ruff check`, `ruff format --check`), `mypy`, and `pytest -q --tb=short` over `src/py/vertebra/extensions/django/` and `src/py/tests/unit/extensions/django/` before creating the signed chapter PR commit.

## 6. Current State & Remaining Plan Snapshot

Chapter `ch05-django-backends` is implemented (`status: implemented`, `state: completed`, `planning_status: complete`, `plan_revision: 2`, `plan_commit: "64b3c27"`). All 10 task worksheets (`ch05:t01`–`ch05:t10`) covering `#402`, `#404`, `#406`, and `#407` are complete, independently reviewed, and verified locally.
