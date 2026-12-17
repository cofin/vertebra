---
type: Spec
parent_flow: backlog-large-features
chapter_id: ch04-sqlalchemy-dialects
title: "SQLAlchemy Dialects for DuckDB, BigQuery, Spanner, Db2, Sybase, and Databricks"
description: "Implement self-contained SQLAlchemy 2.1 sync and async dialects for DuckDB, BigQuery, Spanner/Spangres, IBM Db2, SAP ASE/Sybase, and Databricks over vertebra.db.dbapi, removing duckdb-engine, sqlalchemy-bigquery, and sqlalchemy-spanner."
status: implemented
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
last_reviewed_commit: 7d76117f3
created_at: "2026-12-16T01:18:15Z"
tags:
  - sqlalchemy
  - dialects
  - duckdb
  - bigquery
  - spanner
  - db2
  - sybase
  - databricks
sources:
  - id: root-spec
    resource: "repo:.agents/bundles/specs/backlog-large-features/spec.md"
    title: "Backlog Large Features Root Specification"
  - id: sa-dialects-init
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py::register_sqlalchemy_dialects"
    title: "SQLAlchemy +vtb and +vertebra dialect registry"
  - id: sa-dialects-base
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/_base.py::_CommonDialectMixin"
    title: "Shared SQLAlchemy 2.1 dialect mixins and disconnect checks"
  - id: sa-duckdb
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/duckdb.py::SyncDuckDBDialect"
    title: "Existing DuckDB dialect wrapping duckdb-engine"
  - id: sa-bigquery
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/bigquery.py::SyncBigQueryDialect"
    title: "Existing BigQuery dialect wrapping sqlalchemy-bigquery"
  - id: sa-spanner
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/spanner.py::SyncSpannerDialect"
    title: "Existing Spanner and Spangres dialects"
  - id: sa-alembic-impl
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/alembic/impl.py::BigQueryAlembicImpl"
    title: "Alembic DefaultImpl registrations for custom dialects"
  - id: dbapi-sync
    resource: "repo:src/py/vertebra/db/dbapi/_sync.py::_SUPPORTED_CONNECT_ARGS_BY_DIALECT"
    title: "Standalone DB-API connect_args allowlists and scheme aliases"
  - id: alchemy-config
    resource: "repo:src/py/vertebra/extensions/alchemy/config.py::normalize_alchemy_url"
    title: "Advanced Alchemy URL normalization for +vtb/+vtb_async schemes"
  - id: core-pyproject
    resource: "repo:pyproject.toml"
    title: "vertebra-core package entry points and test dependency groups"
  - id: server-pyproject
    resource: "repo:src/rs/vertebra-http/pyproject.toml"
    title: "vertebra-server Maturin exclusion rules preserving core wheel boundaries"
  - id: check-extras
    resource: "repo:tools/scripts/check_extras.py::find_extras_mismatches"
    title: "Optional import parity verifier against pyproject.toml"
  - id: ext-wheels-test
    resource: "repo:src/py/tests/unit/build/packaging/test_extension_wheels.py::test_pyproject_sqlalchemy_dialect_entry_points_set_is_complete"
    title: "SQLAlchemy dialect entry-point and wheel partition tests"
  - id: import-boundaries
    resource: "repo:src/py/tests/unit/test_import_boundaries.py::test_top_level_packages_do_not_import_upward"
    title: "Core wheel and layer import boundary tests"
---

# Chapter 4: SQLAlchemy Dialects for DuckDB, BigQuery, Spanner, Db2, Sybase, and Databricks

<!-- truth: start -->
- Resolves issues `#401`, `#403`, `#405`, `#408`, `#410`, and `#412` across 17 worksheets (`ch04:t01`–`ch04:t17`) targeting one stacked PR atop `backlog-fixes` [^root-spec].
- Replaces third-party dialect bases in `duckdb.py` (`#401`), `bigquery.py` (`#403`), and `spanner.py` (`#405`), removing `duckdb-engine`, `sqlalchemy-bigquery`, and `sqlalchemy-spanner` from `pyproject.toml`, `alembic/impl.py`, `check_extras.py`, `uv.lock`, and test skip guards [^core-pyproject] [^sa-alembic-impl] [^check-extras].
- Adds self-contained sync and async dialects (`+vertebra`, `+vtb`, `+vertebra_async`, `+vtb_async`) for IBM Db2 (`#408`), SAP ASE / Sybase (`#410`), and Databricks (`#412`), expanding `ALL_DIALECT_SCHEMES` and `[project.entry-points."sqlalchemy.dialects"]` from `36` to `48` variants [^sa-dialects-init] [^core-pyproject].
- Every dialect keeps its preparer, compilers, execution context, reflection, and disconnect rules inside its own module over `_base.py` mixins and `vertebra.db.dbapi` [^sa-dialects-base]. Cross-adapter shared helper modules and compatibility shims are prohibited.
- Preserves the `#552` `vertebra-core` vs `vertebra-server` split by keeping zero upward framework/server imports and excluding `db2.py`, `sybase.py`, and `databricks.py` from `src/rs/vertebra-http/pyproject.toml` [^server-pyproject] [^import-boundaries].
- Cloud-only dialect paths lacking live services get opt-in env-gated tests (`VERTEBRA_LIVE_BIGQUERY`, `VERTEBRA_LIVE_SPANNER`, `VERTEBRA_LIVE_DB2`, `VERTEBRA_LIVE_SYBASE`, `VERTEBRA_LIVE_DATABRICKS`) linked with `Refs`; unverified paths are recorded in OKF limitations by `ch07-live-cloud-and-db-tests` [^root-spec].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Scope & Verified Post-`backlog-fixes` Baseline

`ch04-sqlalchemy-dialects` owns all SQLAlchemy 2.1 dialect work for `#401`, `#403`, `#405`, `#408`, `#410`, and `#412` on top of the post-`backlog-fixes` tree [^root-spec]:

- **DuckDB (`#401`)**: `duckdb.py` currently loads `duckdb_engine.Dialect` via `ensure_module` and subclasses `PGExecutionContext_psycopg2` [^sa-duckdb]. Removing `duckdb-engine` lets DuckDB run on Python `3.14+` and free-threaded `3.14t`/`3.15t` by subclassing SQLAlchemy's built-in `PGDialect` and `PGExecutionContext` directly.
- **BigQuery (`#403`)**: `bigquery.py` currently loads `sqlalchemy_bigquery.BigQueryDialect` via `ensure_module` [^sa-bigquery], and `alembic/impl.py` calls `import_optional("sqlalchemy_bigquery.base")` [^sa-alembic-impl]. BigQuery moves directly onto `DefaultDialect` with local backtick quoting, `@param` named binds, `INFORMATION_SCHEMA` reflection, and `ARRAY`/`STRUCT`/`OPTIONS` DDL.
- **Spanner & Spangres (`#405`)**: `spanner.py` already implements `SyncSpangresDialect`/`AsyncSpangresDialect` directly over `PGDialect`, while `SyncSpannerDialect`/`AsyncSpannerDialect` still load `google.cloud.sqlalchemy_spanner.SpannerDialect` [^sa-spanner]. GoogleSQL Spanner moves directly onto `DefaultDialect` with local `@param` binds, `THEN RETURN` returning clauses, out-of-line `PRIMARY KEY (...)` / `INTERLEAVE IN PARENT` / `BIT_REVERSED_POSITIVE` DDL, and `INFORMATION_SCHEMA` reflection.
- **IBM Db2 (`#408`), SAP ASE / Sybase (`#410`), and Databricks (`#412`)**: Native Rust-backed drivers and DB-API support (`backlog-fixes` `ch05:t07` adds `databricks` DB-API transactions and connect args) already exist. However, `extensions/sqlalchemy/dialects/` lacks `db2.py`, `sybase.py`, and `databricks.py`, `_SUPPORTED_CONNECT_ARGS_BY_DIALECT` lacks `db2` and `sybase` [^dbapi-sync], `_NORMALIZABLE_ENGINES` lacks all three [^alchemy-config], and `pyproject.toml` declares only `36` dialect entry points [^core-pyproject].
- **Post-`backlog-fixes` wheel boundary (`#552`)**: `pyproject.toml` owns `extensions/sqlalchemy/` (minus `store.py`) and `[project.entry-points."sqlalchemy.dialects"]`, while `src/rs/vertebra-http/pyproject.toml` explicitly excludes every core file under `extensions/sqlalchemy/` [^server-pyproject]. Adding `db2.py`, `sybase.py`, and `databricks.py` requires matching exclusions in `src/rs/vertebra-http/pyproject.toml` so `vertebra-core` and `vertebra-server` keep zero shared archive paths [^ext-wheels-test].

### 1.2 Task Serialization & File Ownership

Every task touches at most `3` files (`files` + `tests`) and stays at or below `240` estimated LOC. Independent dialect tracks (`t01` DuckDB, `t02` BigQuery, `t06` Db2, `t08` Sybase, `t10` Databricks, `t12` DB-API/Alchemy URL wiring) edit separate files in parallel; sequential edges (`t02 -> t03 -> t04 -> t05`, `t06 -> t07`, `t08 -> t09`, `t10 -> t11`, `{t07, t09, t11, t12} -> t13`, `{t01, t03, t05, t13} -> {t14, t16}`, `{t01, t05, t13} -> t15`, `{t14, t15, t16} -> t17`) ensure no two ready tasks edit the same file and third-party dialect pins or skip guards are removed only after every self-contained dialect lands.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`C4.R1`..`C4.R7`)

- **`C4.R1` (`#401`, `ch04:t01`)**: Replace `duckdb-engine` in `dialects/duckdb.py` with self-contained `DuckDBIdentifierPreparer(PGIdentifierPreparer)`, `DuckDBInspector(PGInspector)`, `DuckDBExecutionContext(PGExecutionContext)`, and `_DuckDBDialectMixin` over `PGDialect` + `_SyncDialectMixin`/`_AsyncDialectMixin` (`qmark` paramstyle, DuckDB `ischema_names`, `duckdb_*()` / `information_schema` reflection, `:memory:` connect args, `do_ping`, `json_serializer`/`json_deserializer`) [^sa-duckdb]. Remove stale `duckdb-engine` note in `src/rs/vertebra-duckdb/README.md` and `_HAS_DUCKDB_ENGINE` skip guards in `test_dialects.py`.
- **`C4.R2` (`#403`, `ch04:t02`–`t03`)**: Replace `sqlalchemy-bigquery` in `dialects/bigquery.py` with self-contained `BigQueryIdentifierPreparer`, `BigQueryTypeCompiler`, `BigQueryCompiler` (`@param` named binds, `JSON_VALUE`/`JSON_QUERY`, `LIMIT`/`OFFSET`), `BigQueryDDLCompiler` (`ARRAY`, `STRUCT`, `OPTIONS`, no sequences), `BigQueryExecutionContext`, and `_BigQueryDialectMixin` (`INFORMATION_SCHEMA` reflection, `NullPool` default, gRPC/HTTP disconnects) over `DefaultDialect` [^sa-bigquery]. Remove `import_optional("sqlalchemy_bigquery.base")` from `alembic/impl.py` [^sa-alembic-impl], remove BigQuery `_HAS_SQLALCHEMY_GCP` guards in `test_gcp_dialects.py`, and add an opt-in `VERTEBRA_LIVE_BIGQUERY=1` integration check (`Refs #403`).
- **`C4.R3` (`#405`, `ch04:t04`–`t05`)**: Replace `google.cloud.sqlalchemy_spanner` in `dialects/spanner.py` with self-contained `SpannerIdentifierPreparer`, `SpannerTypeCompiler`, `SpannerSQLCompiler` (`@param` named binds, `THEN RETURN`, `GET_NEXT_SEQUENCE_VALUE`), `SpannerDDLCompiler` (out-of-line `PRIMARY KEY (...)`, `INTERLEAVE IN PARENT`, `OPTIONS`, `CREATE [NULL_FILTERED] INDEX ... STORING`, `CREATE SEQUENCE ... BIT_REVERSED_POSITIVE`, `IDENTITY`), `SpannerExecutionContext`, and `INFORMATION_SCHEMA` reflection on `_SpannerDialectMixin` over `DefaultDialect`, keeping `SyncSpangresDialect`/`AsyncSpangresDialect` intact over `PGDialect` [^sa-spanner]. Remove Spanner `_HAS_SQLALCHEMY_GCP` guards in `test_gcp_dialects.py` and add an opt-in `VERTEBRA_LIVE_SPANNER=1` integration check (`Refs #405`).
- **`C4.R4` (`#408`, `ch04:t06`–`t07`)**: Implement self-contained `db2.py` (`DB2IdentifierPreparer`, `DB2TypeCompiler`, `DB2Compiler` with `FROM SYSIBM.SYSDUMMY1`, `FETCH FIRST` / `OFFSET ... FETCH NEXT`, and `FINAL TABLE` returning, `DB2DDLCompiler` with `GENERATED BY DEFAULT AS IDENTITY`, `DB2ExecutionContext`, `SYSCAT.*` reflection, isolation levels, Db2 SQLSTATE/SQLCODE disconnects, `SyncDB2Dialect`, `AsyncDB2Dialect` with `paramstyle = "qmark"` and `positional = True`) plus `test_db2_dialect.py` including opt-in `VERTEBRA_LIVE_DB2=1` (`Refs #408`).
- **`C4.R5` (`#410`, `ch04:t08`–`t09`)**: Implement self-contained `sybase.py` (`SybaseIdentifierPreparer`, `SybaseTypeCompiler`, `SybaseCompiler` with `SELECT TOP`, `GETDATE()`, `+` concat, `SybaseDDLCompiler` with `IDENTITY` and `DROP INDEX table.index`, `SybaseExecutionContext` with `@@identity`, ASE `sysobjects`/`syscolumns`/`sysindexes`/`sysreferences` reflection, isolation levels `0..3`, TDS disconnects, `SyncSybaseDialect`, `AsyncSybaseDialect` with `paramstyle = "qmark"` and `positional = True`) plus `test_sybase_dialect.py` including opt-in `VERTEBRA_LIVE_SYBASE=1` (`Refs #410`).
- **`C4.R6` (`#412`, `ch04:t10`–`t11`)**: Implement self-contained `databricks.py` (`DatabricksIdentifierPreparer` with backticks and 3-part `catalog.schema.table` Unity Catalog names, `DatabricksTypeCompiler`, `DatabricksCompiler` with `:name` binds, `LIMIT`/`OFFSET`, `RLIKE`, `DatabricksDDLCompiler` with `USING DELTA`, `CLUSTER BY`, `NOT ENFORCED` constraints, `DatabricksExecutionContext`, `INFORMATION_SCHEMA` reflection, `NullPool` default, REST/Thrift disconnects, `SyncDatabricksDialect`, `AsyncDatabricksDialect` with `paramstyle = "named"` and `positional = False`) plus `test_databricks_dialect.py` including opt-in `VERTEBRA_LIVE_DATABRICKS=1` (`Refs #412`).
- **`C4.R7` (`ch04:t12`–`t17`)**: Add `"db2"`/`"sybase"` connect args and `"db2s"`/`"sybases"` aliases in `db/dbapi/_sync.py` [^dbapi-sync]; add `"db2"`, `"sybase"`, `"databricks"` to `_NORMALIZABLE_ENGINES` [^alchemy-config], `dialects/__init__.py` (`48` variants) [^sa-dialects-init], `sqlalchemy/__init__.py`, `alembic/impl.py` (`DB2AlembicImpl`, `SybaseAlembicImpl`, `DatabricksAlembicImpl`), and `pyproject.toml` entry points [^core-pyproject]; remove `duckdb-engine`, `sqlalchemy-bigquery`, and `sqlalchemy-spanner` from `pyproject.toml`, `uv.lock`, `check_extras.py` [^check-extras], and all remaining test skip guards; exclude `db2.py`, `sybase.py`, and `databricks.py` from `src/rs/vertebra-http/pyproject.toml` [^server-pyproject] and enforce core-wheel import boundaries [^import-boundaries].

### Non-Goals

- Do not create cross-adapter shared helper modules (`_gcp_common.py`, `_sql_dialects_common.py`) or compatibility shims delegating back to `duckdb-engine`, `sqlalchemy-bigquery`, or `sqlalchemy-spanner`.
- Do not modify `vertebra.db.dbapi` `databricks` transaction handling (owned by `backlog-fixes` `ch05:t07`) or `.agents/bundles/knowledge/**` limitation chapters (owned by `ch07-live-cloud-and-db-tests`).
- Do not mark cloud-only or vendor-server dialect tests `Closes` when live endpoints are absent in CI; guard live runs behind environment variables and link with `Refs`.

### Failure Modes & Invariants

- **Server wheel archive overlap**: Adding `db2.py`, `sybase.py`, or `databricks.py` without adding them to `src/rs/vertebra-http/pyproject.toml` `exclude` causes `maturin` to copy them into `vertebra-server`, breaking `verify_server_wheel` and `test_extension_wheels.py` [^server-pyproject] [^ext-wheels-test].
- **Upward core-wheel import leak**: Any runtime import of `vertebra.framework`, `vertebra.server`, `vertebra.cli`, or removed third-party dialect packages inside `extensions/sqlalchemy/` fails `test_import_boundaries.py` and `check_extras.py` [^check-extras] [^import-boundaries].
- **BigQuery/Spanner `@param` vs DB-API bind key mismatch**: `BigQueryCompiler` and `SpannerSQLCompiler` must render `@name` placeholders in SQL while preserving clean bind keys in `compiled.params` so `vertebra-bigquery` and `vertebra-spanner` parameter encoders match bind names without double `@` prefixes.
- **Db2/Sybase placeholder parity**: `SyncDB2Dialect`/`AsyncDB2Dialect` (`qmark`) and `SyncSybaseDialect`/`AsyncSybaseDialect` (`qmark`) must emit positional `?` placeholders matching `count_qmark_placeholders` in `vertebra-db2` and `TDS_DYNAMIC` in `vertebra-sybase`.

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Module Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| Dialect Hierarchy for DuckDB, BigQuery & Spanner (`#401`, `#403`, `#405`) | Inherit `PGDialect` for DuckDB (`duckdb.py` [^sa-duckdb]) and `DefaultDialect` for BigQuery (`bigquery.py` [^sa-bigquery]) and Spanner (`spanner.py` [^sa-spanner]), keeping preparer, compilers, and reflection local per module | (B) Keep optional `ensure_module` wrappers over `duckdb-engine`, `sqlalchemy-bigquery`, `sqlalchemy-spanner`; (C) Extract a shared `_cloud_sql_common.py` compiler helper | **Depth:** high (zero external dependency blockers on Python `3.14+`); **Locality:** `1` module per engine; **Adapters:** `0` wrapper packages or cross-adapter helper modules. |
| New Dialects (`#408` Db2, `#410` Sybase, `#412` Databricks) | Implement each dialect directly in `dialects/{db2,sybase,databricks}.py` over `_SyncDialectMixin`/`_AsyncDialectMixin` [^sa-dialects-base] and `DefaultDialect`, updating `db/dbapi/_sync.py` [^dbapi-sync] and `pyproject.toml` [^core-pyproject] | (B) Thin wrappers over `ibm_db_sa`, `sqlalchemy-sybase`, or `databricks-sqlalchemy`; (C) Defer `db2`/`sybase` `connect_args` and `Alembic` impls | **Depth:** high (full control over `FINAL TABLE`, `TOP`, `USING DELTA`, and native async DBAPI); **Locality:** `1` module + `1` test module per engine; **Adapters:** `0` external dialect shims. |
| Packaging & Test Guard Cleanup (`#401`–`#412`) | Drop third-party dialect pins from `pyproject.toml` [^core-pyproject] and `uv.lock`, remove `check_extras.py` [^check-extras] entries and `_HAS_*` skip guards, and mirror `#552` exclusions in `src/rs/vertebra-http/pyproject.toml` [^server-pyproject] | (B) Leave third-party dialect pins in `[dependency-groups].test`; (C) Keep `_HAS_SQLALCHEMY_GCP` skip branches indefinitely | **Depth:** high (all 48 dialects tested unconditionally on Python `3.12`–`3.15`); **Locality:** confined to `pyproject.toml`, `vertebra-http/pyproject.toml`, `check_extras.py`, and test modules; **Adapters:** `0` compatibility guards. |

## 3. Documentation & OKF Knowledge Plan

Checklist status: `[0/1 deferred to ch07-live-cloud-and-db-tests]`

| Target | Planned Update | Owning Chapter |
| --- | --- | --- |
| `.agents/bundles/knowledge/domains/extensions/sqlalchemy-limitations.md` & `sqlspec-alchemy-and-dialects.md` | Remove resolved `duckdb-engine`, `sqlalchemy-bigquery`, and `sqlalchemy-spanner` limitation notes (`#401`, `#403`, `#405`), document `48` dialect schemes including Db2 (`#408`), Sybase (`#410`), and Databricks (`#412`), and record any unverified live cloud/vendor dialect paths | `ch07-live-cloud-and-db-tests` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task ID | Primary Files | Primary Verification |
| --- | --- | --- | --- | --- |
| `C4.R1` Self-contained DuckDB dialect | `#401` | `"ch04:t01"` | `dialects/duckdb.py`, `vertebra-duckdb/README.md`, `test_dialects.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_dialects.py -k duckdb -q --tb=short` |
| `C4.R2` BigQuery compilers & DDL | `#403` | `"ch04:t02"` | `dialects/bigquery.py`, `test_gcp_dialects.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py -k bigquery -q --tb=short` |
| `C4.R2` BigQuery reflection, Alembic & opt-in live test | `#403` | `"ch04:t03"` | `dialects/bigquery.py`, `alembic/impl.py`, `test_gcp_dialects.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py -k bigquery -q --tb=short` |
| `C4.R3` Spanner GoogleSQL compilers & DDL | `#405` | `"ch04:t04"` | `dialects/spanner.py`, `test_gcp_dialects.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py -k spanner -q --tb=short` |
| `C4.R3` Spanner reflection, dialect classes & opt-in live test | `#405` | `"ch04:t05"` | `dialects/spanner.py`, `test_gcp_dialects.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py -q --tb=short` |
| `C4.R4` IBM Db2 compilers & DDL | `#408` | `"ch04:t06"` | `dialects/db2.py`, `test_db2_dialect.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_db2_dialect.py -q --tb=short` |
| `C4.R4` IBM Db2 reflection, dialects & opt-in live test | `#408` | `"ch04:t07"` | `dialects/db2.py`, `test_db2_dialect.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_db2_dialect.py -q --tb=short` |
| `C4.R5` SAP ASE / Sybase compilers & DDL | `#410` | `"ch04:t08"` | `dialects/sybase.py`, `test_sybase_dialect.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_sybase_dialect.py -q --tb=short` |
| `C4.R5` SAP ASE / Sybase reflection, dialects & opt-in live test | `#410` | `"ch04:t09"` | `dialects/sybase.py`, `test_sybase_dialect.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_sybase_dialect.py -q --tb=short` |
| `C4.R6` Databricks compilers & DDL | `#412` | `"ch04:t10"` | `dialects/databricks.py`, `test_databricks_dialect.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_databricks_dialect.py -q --tb=short` |
| `C4.R6` Databricks reflection, dialects & opt-in live test | `#412` | `"ch04:t11"` | `dialects/databricks.py`, `test_databricks_dialect.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_databricks_dialect.py -q --tb=short` |
| `C4.R7` DB-API connect_args & Alchemy URLs | `#408`, `#410`, `#412` | `"ch04:t12"` | `db/dbapi/_sync.py`, `alchemy/config.py`, `test_dbapi.py` | `uv run --no-sync pytest src/py/tests/unit/db/dbapi/test_dbapi.py -q --tb=short` |
| `C4.R7` 48-dialect registry & lazy exports | `#408`, `#410`, `#412` | `"ch04:t13"` | `dialects/__init__.py`, `sqlalchemy/__init__.py`, `test_exports.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/alchemy/test_exports.py -q --tb=short` |
| `C4.R7` Alembic impls & `test_alembic.py` cleanup | `#401`–`#412` | `"ch04:t14"` | `alembic/impl.py`, `alembic/__init__.py`, `test_alembic.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_alembic.py -q --tb=short` |
| `C4.R7` Guard removal in `test_types`, `test_dialects`, `test_contracts` | `#401`–`#412` | `"ch04:t15"` | `test_types.py`, `test_dialects.py`, `test_contracts.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_types.py src/py/tests/unit/extensions/sqlalchemy/test_dialects.py src/py/tests/unit/db/driver/test_contracts.py -q --tb=short` |
| `C4.R7` Entry points, drop old pins & `uv.lock` | `#401`–`#412` | `"ch04:t16"` | `pyproject.toml`, `uv.lock`, `test_extension_wheels.py` | `uv lock --check && uv run --no-sync pytest src/py/tests/unit/build/packaging/test_extension_wheels.py -q --tb=short` |
| `C4.R7` Server wheel excludes, `check_extras` & import boundaries | `#401`–`#412` | `"ch04:t17"` | `vertebra-http/pyproject.toml`, `check_extras.py`, `test_import_boundaries.py` | `uv run --no-sync python tools/scripts/check_extras.py && uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py -q --tb=short` |

## 5. Implementation Plan

### Tasks

- [x] [ca1af8b] `"ch04:t01"` — Implement self-contained DuckDB SQLAlchemy dialect without `duckdb-engine` (`#401`, `tasks/t01-duckdb-self-contained-dialect.md`)
- [x] [ca1af8b] `"ch04:t02"` — Implement BigQuery preparer, type/SQL/DDL compilers, and execution context (`#403` part 1, `tasks/t02-bigquery-compilers-and-ddl.md`)
- [x] [ca1af8b] `"ch04:t03"` — Complete BigQuery reflection, dialect classes, Alembic cleanup, and opt-in live test (`#403` part 2, `tasks/t03-bigquery-reflection-and-dialects.md`)
- [x] [ca1af8b] `"ch04:t04"` — Implement Spanner GoogleSQL preparer, type/SQL/DDL compilers, and execution context (`#405` part 1, `tasks/t04-spanner-compilers-and-ddl.md`)
- [x] [ca1af8b] `"ch04:t05"` — Complete Spanner reflection, dialect classes, and opt-in live test (`#405` part 2, `tasks/t05-spanner-reflection-and-dialects.md`)
- [x] [ca1af8b] `"ch04:t06"` — Implement IBM Db2 preparer, type/SQL/DDL compilers, and execution context (`#408` part 1, `tasks/t06-db2-compilers-and-ddl.md`)
- [x] [ca1af8b] `"ch04:t07"` — Complete IBM Db2 reflection, Sync/Async dialects, and opt-in live test (`#408` part 2, `tasks/t07-db2-reflection-and-dialects.md`)
- [x] [ca1af8b] `"ch04:t08"` — Implement SAP ASE / Sybase preparer, type/SQL/DDL compilers, and execution context (`#410` part 1, `tasks/t08-sybase-compilers-and-ddl.md`)
- [x] [ca1af8b] `"ch04:t09"` — Complete SAP ASE / Sybase reflection, Sync/Async dialects, and opt-in live test (`#410` part 2, `tasks/t09-sybase-reflection-and-dialects.md`)
- [x] [ca1af8b] `"ch04:t10"` — Implement Databricks preparer, type/SQL/DDL compilers, and execution context (`#412` part 1, `tasks/t10-databricks-compilers-and-ddl.md`)
- [x] [ca1af8b] `"ch04:t11"` — Complete Databricks reflection, Sync/Async dialects, and opt-in live test (`#412` part 2, `tasks/t11-databricks-reflection-and-dialects.md`)
- [x] [ca1af8b] `"ch04:t12"` — Add Db2/Sybase DB-API connect_args, scheme aliases, and Alchemy URL normalization (`#408`, `#410`, `#412`, `tasks/t12-dbapi-and-alchemy-url-wiring.md`)
- [x] [ca1af8b] `"ch04:t13"` — Register all 48 dialect variants and lazy exports (`#408`, `#410`, `#412`, `tasks/t13-registry-and-exports-48-dialects.md`)
- [x] [ca1af8b] `"ch04:t14"` — Add Db2/Sybase/Databricks Alembic impls and drop legacy test skip guards (`#401`–`#412`, `tasks/t14-alembic-impls-and-test-cleanup.md`)
- [x] [ca1af8b] `"ch04:t15"` — Remove legacy dialect guards and verify 48 schemes in `test_types`, `test_dialects`, and `test_contracts` (`#401`–`#412`, `tasks/t15-cross-dialect-test-cleanup.md`)
- [x] [ca1af8b] `"ch04:t16"` — Register 12 dialect entry points, drop third-party dialect pins in `pyproject.toml` and `uv.lock` (`#401`–`#412`, `tasks/t16-pyproject-entry-points-and-drop-pins.md`)
- [x] [ca1af8b] `"ch04:t17"` — Sync `vertebra-server` exclusions, `check_extras.py`, and core-wheel import boundary tests (`#401`–`#412`, `tasks/t17-server-wheel-excludes-and-boundaries.md`)

### Chapter Verification Checkpoint

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlalchemy/ src/py/vertebra/extensions/alchemy/config.py src/py/vertebra/db/dbapi/_sync.py tools/scripts/check_extras.py src/py/tests/unit/extensions/sqlalchemy/ src/py/tests/unit/extensions/alchemy/test_exports.py src/py/tests/unit/db/dbapi/test_dbapi.py src/py/tests/unit/db/driver/test_contracts.py src/py/tests/unit/build/packaging/test_extension_wheels.py src/py/tests/unit/test_import_boundaries.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlalchemy/ src/py/vertebra/extensions/alchemy/config.py src/py/vertebra/db/dbapi/_sync.py tools/scripts/check_extras.py
uv run --no-sync python tools/scripts/check_extras.py
uv lock --check
uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/ src/py/tests/unit/build/packaging/test_extension_wheels.py src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/db/dbapi/test_dbapi.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

Chapter `ch04-sqlalchemy-dialects` is implemented (`status: implemented`, `state: completed`, `planning_status: complete`, `plan_revision: 2`, `plan_commit: "64b3c27"`). All 17 worksheets (`ch04:t01`–`ch04:t17`) covering `#401`, `#403`, `#405`, `#408`, `#410`, and `#412` are complete, independently reviewed, and verified locally.
