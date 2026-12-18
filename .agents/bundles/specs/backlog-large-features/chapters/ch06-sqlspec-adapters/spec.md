---
type: Spec
flow_id: backlog-large-features
parent_flow: backlog-large-features
chapter_id: ch06-sqlspec-adapters
title: "SQLSpec Adapters for Db2, Sybase, Databricks, and DataFusion"
description: "Implement self-contained SQLSpec sync and async adapters, data dictionaries, event/Litestar/ADK stores, and contract/import-boundary tests for IBM Db2 (#409), SAP ASE / Sybase (#411), Databricks (#413), and Apache DataFusion (#414)."
status: implemented
state: completed
planning_status: complete
depends_on_chapters:
  - ch04-sqlalchemy-dialects
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: ch06-sqlspec-adapters
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
last_reviewed_commit: 9262f376a
created_at: "2026-12-16T01:23:20Z"
tags:
  - sqlspec
  - db2
  - sybase
  - databricks
  - datafusion
  - adk
  - adapters
sources:
  - id: root-spec
    resource: "repo:.agents/bundles/specs/backlog-large-features/spec.md"
    title: "Backlog Large Features Stacked PR Suite Root Specification"
  - id: workflow
    resource: "repo:.agents/bundles/knowledge/workflow.md"
    title: "Project Workflow, Verification Commands, and Polyglot Rules"
  - id: sqlspec-driver-base
    resource: "repo:src/py/vertebra/extensions/sqlspec/driver/base.py::BaseSyncDriver"
    title: "Template-method SQLSpec sync and async driver dispatch bases"
  - id: sqlspec-driver-config
    resource: "repo:src/py/vertebra/extensions/sqlspec/driver/config.py::SyncAdapterConfig"
    title: "Shared SQLSpec adapter lifecycle mixin and sync/async configs"
  - id: sqlspec-adk-base
    resource: "repo:src/py/vertebra/extensions/sqlspec/adk/__init__.py"
    title: "Shared SQLSpec ADK session, memory, and artifact template bases"
  - id: sqlspec-reconcile
    resource: "repo:src/py/vertebra/extensions/sqlspec/reconcile.py::make_adapter_reconciler"
    title: "Adapter schema reconciler factory over public sqlspec helpers"
  - id: sqlspec-adapters-init
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/__init__.py"
    title: "Lazy PEP 562 SQLSpec adapter exports"
  - id: sqlspec-init
    resource: "repo:src/py/vertebra/extensions/sqlspec/__init__.py"
    title: "Root SQLSpec extension lazy exports"
  - id: db2-driver
    resource: "repo:src/py/vertebra/db/adapters/db2/driver.py::SyncDB2Driver"
    title: "Native IBM Db2 LUW sync and async drivers"
  - id: sybase-driver
    resource: "repo:src/py/vertebra/db/adapters/sybase/driver.py::SyncSybaseDriver"
    title: "Native SAP ASE / Sybase sync and async drivers"
  - id: databricks-driver
    resource: "repo:src/py/vertebra/db/adapters/databricks/driver.py::SyncDatabricksDriver"
    title: "Native Databricks SQL sync and async drivers"
  - id: datafusion-driver
    resource: "repo:src/py/vertebra/db/adapters/datafusion/driver.py::DataFusionEngine"
    title: "Embedded Apache DataFusion query engine"
  - id: mssql-adapter
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/config.py::MSSQLSyncConfig"
    title: "Reference network SQLSpec adapter package layout"
  - id: duckdb-adapter
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/duckdb/config.py::DuckDBSyncConfig"
    title: "Reference embedded analytical SQLSpec adapter package layout"
  - id: adapter-contract-tests
    resource: "repo:src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py::ENGINE_CASES"
    title: "Engine-parametrized SQLSpec adapter contract suite"
  - id: import-boundary-tests
    resource: "repo:src/py/tests/unit/extensions/test_import_boundaries.py::test_isolated_adapter_core_has_no_driver_or_sibling_imports"
    title: "SQLSpec extension import-boundary checks"
  - id: server-pyproject
    resource: "repo:src/rs/vertebra-http/pyproject.toml"
    title: "vertebra-server Maturin exclusion rules preserving core wheel boundaries"
  - id: ext-wheels-test
    resource: "repo:src/py/tests/unit/build/packaging/test_extension_wheels.py"
    title: "Core and server wheel manifest partitioning tests"
  - id: wheel-verify
    resource: "repo:tools/scripts/_wheel_verify.py::verify_server_wheel"
    title: "Core and server wheel archive overlap and isolation verifier"
---

# Chapter 06: SQLSpec Adapters for Db2, Sybase, Databricks, and DataFusion

<!-- truth: start -->
- Resolves issues `#409` (Db2), `#411` (Sybase), `#413` (Databricks), and `#414` (DataFusion) across 35 task worksheets (`ch06:t01`–`ch06:t35`) as a stacked PR after `ch04-sqlalchemy-dialects` atop `backlog-fixes` [^root-spec].
- Adds four self-contained adapter packages under `src/py/vertebra/extensions/sqlspec/adapters/{db2,sybase,databricks,datafusion}/` (`__init__.py`, `_typing.py`, `core.py`, `data_dictionary.py`, `driver.py`, `config.py`, `events.py`, `litestar.py`, `reconcile.py`, and `adk/`) built directly over `BaseSyncDriver`/`BaseAsyncDriver` and `SyncAdapterConfig`/`AsyncAdapterConfig` with zero cross-adapter shared helper modules and zero compatibility shims [^sqlspec-driver-base] [^sqlspec-driver-config].
- Preserves the `#552` `vertebra-core` vs `vertebra-server` boundary: no top-level `litestar`, `django`, `vertebra.framework`, `vertebra.server`, `sqlspec.adapters.*`, or private `sqlspec._*` imports, while `core.py` imports neither `vertebra.extensions.sqlspec.driver` nor sibling adapters [^import-boundary-tests].
- `DataFusionSyncDriver` and `DataFusionAsyncDriver` wrap `DataFusionEngine` (`SessionContext.sql(query, param_values=...)`) with `ParameterStyle.NUMERIC` (`$1`), `"postgres"` SQLGlot AST parsing (`dialect = "datafusion"` on config/driver), zero-copy `select_to_arrow`, and `anyio.to_thread.run_sync` async execution [^datafusion-driver].
- Registers lazy PEP 562 exports in `adapters/__init__.py` and `sqlspec/__init__.py`, updates `src/rs/vertebra-http/pyproject.toml` `[tool.maturin].exclude` for the new core adapter modules (`ch06:t35`), and verifies `test_import_boundaries.py`, `test_adapter_contract.py` (`12` engines), `test_extension_wheels.py`, `make core-wheel-check`, and `make server-wheel-check` [^sqlspec-adapters-init] [^adapter-contract-tests] [^server-pyproject] [^wheel-verify].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Scope

`ch06-sqlspec-adapters` implements the four remaining database adapters for `vertebra.extensions.sqlspec` atop the post-`backlog-fixes` codebase [^root-spec]:

- **`#409` (IBM Db2, `ch06:t01`–`ch06:t08`)**: Wrap `DB2Config`, `SyncDB2Driver`, and `AsyncDB2Driver` (`vertebra._db2`) [^db2-driver] with `ParameterStyle.QMARK`, `sqlspec.data_dictionary.dialects.db2.dictionary` (`Db2SyncDataDictionary`, `Db2AsyncDataDictionary`), `SAVEPOINT ... ON ROLLBACK RETAIN CURSORS` savepoints, `SYSCAT.*` catalog checks, `BLOB(10M)` / `CLOB(1M)` stores, and ADK session/memory/artifact persistence.
- **`#411` (SAP ASE / Sybase, `ch06:t09`–`ch06:t16`)**: Wrap `SybaseConfig`, `SyncSybaseDriver`, and `AsyncSybaseDriver` (`vertebra._sybase`) [^sybase-driver] with `ParameterStyle.QMARK` / `rewrite_sybase_placeholders`, `SybaseSyncDataDictionary` + `AsyncDataDictionaryBase`-backed `SybaseAsyncDataDictionary`, `SAVE TRANSACTION` savepoints, ASE `IF OBJECT_ID(...)` / `BIGDATETIME` / `IMAGE` / `TEXT` stores, and ADK persistence.
- **`#413` (Databricks SQL, `ch06:t17`–`ch06:t24`)**: Wrap `DatabricksConfig`, `SyncDatabricksDriver`, and `AsyncDatabricksDriver` (`vertebra._databricks`, including `backlog-fixes` `ch05` `begin`/`commit`/`rollback`/`in_transaction` and `load_from_arrow` updates) [^databricks-driver] with `ParameterStyle.QMARK`, `DatabricksSyncDataDictionary` + `AsyncDataDictionaryBase`-backed `DatabricksAsyncDataDictionary`, 3-part Unity Catalog identifiers, Delta Lake index-free `STRING`/`BINARY`/`TIMESTAMP` stores, and ADK session/memory/cloud-artifact stores.
- **`#414` (Apache DataFusion, `ch06:t25`–`ch06:t32`)**: Wrap `DataFusionConfig`, `TableRegistration`, and `DataFusionEngine` (including `backlog-fixes` `ch06` `register_object_store` and `register_store_source`) [^datafusion-driver] with `ParameterStyle.NUMERIC` (`$1`), `"postgres"` SQLGlot AST parsing (`dialect = "datafusion"` on config/driver), `SyncDataDictionaryBase` / `AsyncDataDictionaryBase` over `information_schema`, in-process + `anyio.to_thread.run_sync` execution, Arrow `select_to_arrow`, and index-free Event/Litestar/ADK stores.
- **Package Wiring, Wheel Exclusions & Contract Verification (`ch06:t33`–`ch06:t35`)**:
  - `ch06:t33` exports all four engines lazily from `adapters/__init__.py` and `sqlspec/__init__.py` [^sqlspec-adapters-init] [^sqlspec-init]. It also enforces AST core/data-dictionary isolation in `extensions/test_import_boundaries.py` [^import-boundary-tests].
  - `ch06:t34` verifies all 12 engines in `test_adapter_contract.py` [^adapter-contract-tests].
  - `ch06:t35` adds the new `adapters/{db2,sybase,databricks,datafusion}/` packages to `src/rs/vertebra-http/pyproject.toml` `[tool.maturin].exclude` under `#552` [^server-pyproject]. It then verifies `test_extension_wheels.py`, `make core-wheel-check`, and `make server-wheel-check` [^ext-wheels-test] [^wheel-verify].

### 1.2 Baseline Invariants

- `ch06` depends on `ch04-sqlalchemy-dialects` so `src/rs/vertebra-http/pyproject.toml` remains single-writer across stacked PRs [^root-spec]. Inside `ch06`, only `ch06:t35` edits that file.
- All Python code omits `from __future__ import annotations`, uses PEP 585/604/695 annotations and Google-style docstrings, keeps zero inline `#` comments, and passes quiet Ruff and Mypy checks [^workflow].
- Each adapter keeps its own `core.py`, `_typing.py`, `data_dictionary.py`, `driver.py`, `config.py`, `events.py`, `litestar.py`, `reconcile.py`, and `adk/` helpers without cross-adapter shared helper modules or compatibility shims [^root-spec].
- `adk/` modules defer `sqlspec.extensions.adk.*` imports under `if not TYPE_CHECKING: ensure_module(..., package="google-adk")` [^sqlspec-adk-base], `litestar.py` avoids top-level `litestar` imports, and `data_dictionary.py` uses only public `sqlspec.data_dictionary` / `sqlspec.driver` APIs [^import-boundary-tests].
- Unit suites run 100% offline using native in-process engines (`DataFusionEngine`) or `RecordingSyncConn` / `RecordingAsyncConn` doubles in canonical `src/py/tests/unit/extensions/sqlspec/adapters/` modules (`test_<engine>.py`, `test_<engine>_adk_events.py`, `test_adapter_contract.py`).

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`C6.R1`..`C6.R6`)

- **`C6.R1` (IBM Db2 SQLSpec Adapter, `#409` -> `ch06:t01`–`ch06:t08`)**: Implement `adapters/db2/` exporting `DB2SyncConfig`, `DB2AsyncConfig`, `DB2SyncDriver`, `DB2AsyncDriver`, `DB2SyncDataDictionary`, `DB2AsyncDataDictionary`, `DB2EventQueueStore`, `DB2LitestarStore`, `DB2*ADK*Store`, `reconcile`/`downgrade`/`down`, typed contexts, and `core.py` helpers over `vertebra.db.adapters.db2` [^db2-driver].
- **`C6.R2` (SAP ASE / Sybase SQLSpec Adapter, `#411` -> `ch06:t09`–`ch06:t16`)**: Implement `adapters/sybase/` exporting `SybaseSyncConfig`, `SybaseAsyncConfig`, `SybaseSyncDriver`, `SybaseAsyncDriver`, `SybaseSyncDataDictionary`, `SybaseAsyncDataDictionary`, `SybaseEventQueueStore`, `SybaseLitestarStore`, `Sybase*ADK*Store`, `reconcile`/`downgrade`/`down`, typed contexts, and `core.py` helpers over `vertebra.db.adapters.sybase` [^sybase-driver].
- **`C6.R3` (Databricks SQLSpec Adapter, `#413` -> `ch06:t17`–`ch06:t24`)**: Implement `adapters/databricks/` exporting `DatabricksSyncConfig`, `DatabricksAsyncConfig`, `DatabricksSyncDriver`, `DatabricksAsyncDriver`, `DatabricksSyncDataDictionary`, `DatabricksAsyncDataDictionary`, `DatabricksEventQueueStore`, `DatabricksLitestarStore`, `Databricks*ADK*Store`, `reconcile`/`downgrade`/`down`, typed contexts, and `core.py` helpers over `vertebra.db.adapters.databricks` [^databricks-driver].
- **`C6.R4` (Apache DataFusion SQLSpec Adapter, `#414` -> `ch06:t25`–`ch06:t32`)**: Implement `adapters/datafusion/` exporting `DataFusionSyncConfig`, `DataFusionAsyncConfig`, `DataFusionSyncDriver`, `DataFusionAsyncDriver`, `DataFusionSyncDataDictionary`, `DataFusionAsyncDataDictionary`, `DataFusionEventQueueStore`, `DataFusionLitestarStore`, `DataFusion*ADK*Store`, `reconcile`/`downgrade`/`down`, typed contexts, and `core.py` helpers over `vertebra.db.adapters.datafusion` [^datafusion-driver].
- **`C6.R5` (Exports, Import Boundaries & Contract Parity -> `ch06:t33`–`ch06:t34`)**: Wire PEP 562 lazy exports into `adapters/__init__.py` and `sqlspec/__init__.py` [^sqlspec-adapters-init] [^sqlspec-init], enforce AST core/data-dictionary checks across all 12 adapters in `extensions/test_import_boundaries.py` [^import-boundary-tests], and verify all 12 engines in `test_adapter_contract.py` [^adapter-contract-tests].
- **`C6.R6` (Server Wheel Exclusions & Packaging Checks -> `ch06:t35`)**: Update `src/rs/vertebra-http/pyproject.toml` `[tool.maturin].exclude` for all new core modules under `src/py/vertebra/extensions/sqlspec/adapters/{db2,sybase,databricks,datafusion}/` (matching the `#552` exclusion layout while keeping `sqlspec/{native,store}.py` in `vertebra-server`) [^server-pyproject], and verify zero wheel overlap via `test_extension_wheels.py` [^ext-wheels-test], `make core-wheel-check`, and `make server-wheel-check` [^wheel-verify].

### Non-Goals

- Do not add cross-adapter helper modules or compatibility shims across `db2`, `sybase`, `databricks`, `datafusion`, or existing adapters [^root-spec].
- Do not modify the root `pyproject.toml`, `extensions/sqlspec/{native,store}.py`, or `.agents/bundles/knowledge/**` limitation chapters (`ch07-live-cloud-and-db-tests` updates OKF knowledge once all code PRs land) [^root-spec]. `src/rs/vertebra-http/pyproject.toml` is in scope and owned by `ch06:t35` alone.
- Do not introduce `sqlspec.adapters.*` or private `sqlspec._*` imports into `vertebra.extensions.sqlspec` [^import-boundary-tests].
- Do not require live Db2, Sybase ASE, or Databricks workspaces in unit suites; live runs belong to env-gated integration suites in `ch07`.

### Failure Modes

- **SQLGlot Unknown Dialect on DataFusion**: `sqlglot` rejects `dialect="datafusion"` in `SchemaTarget.from_ddl` and falls back to non-parsed `SQL.returns_rows() == False`. `DataFusionConfig` and `DataFusionDriver` expose `dialect = "datafusion"` while DataFusion `StatementConfig` and `SchemaTarget.from_ddl` pass `"postgres"` so AST parsing and parameter rewriting work accurately.
- **Upstream `sqlspec` Async Dictionary & Private-Import Trap**: Upstream `sqlspec.data_dictionary.dialects.{sybase,databricks}` provide sync dictionaries only and `sqlspec.adapters.*` are banned by `test_sqlspec_adapters_use_public_upstream_imports_only` [^import-boundary-tests]. `SybaseAsyncDataDictionary`, `DatabricksAsyncDataDictionary`, and `DataFusion*DataDictionary` must subclass public `SyncDataDictionaryBase` / `AsyncDataDictionaryBase` (`sqlspec.driver`) using public `sqlspec.data_dictionary` types only.
- **DataFusion Missing DB-API `cursor()` Method**: `DataFusionEngine` exposes `execute_arrow` / `execute_dicts` / `SessionContext.sql` rather than `.cursor()`. `DataFusionSyncDriver` and `DataFusionAsyncDriver` provide adapter-local `_DataFusionSyncCursor` / `_DataFusionAsyncCursor` wrappers when `connection` lacks `.cursor()` while delegating `.cursor()` when test doubles supply one.
- **`test_adapter_contract.py` Optional Package Resolution**: `AdapterContractCase.optional_package` defaults to `f"vertebra._{engine}"`. `DataFusion` has no `vertebra._datafusion` wheel and uses Python package `"datafusion"`, so `AdapterContractCase` needs an explicit `optional_package_override` field for `datafusion` (`ch06:t34`).
- **DataFusion Information Schema Is Off By Default**: `DataFusionCore.build_session_context` builds a `SessionContext` without the information schema, so `SELECT ... FROM information_schema.tables` fails with `table 'datafusion.information_schema.tables' not found`. `adapters/datafusion/core.py` provides `enable_information_schema(engine)` (`SET datafusion.catalog.information_schema = true`), and `DataFusion*Config` calls it for every engine it builds (`ch06:t25`, `ch06:t28`).
- **DataFusion Has No Transactions**: `DataFusionSyncDriver.commit()` and `DataFusionAsyncDriver.commit()` raise `DialectNotSupportedError`, so every DataFusion Litestar and ADK store sets `_commit_after_write = False` (`ch06:t29`–`ch06:t32`).
- **`build_connection_config` Keyword Contract**: `_AdapterLifecycleMixin._resolve_engine_config` calls `build_fn(connection_config=..., driver_features=..., broker=..., overrides=...)`. Each adapter `core.py` defines `build_connection_config` with exactly those four parameters (`ch06:t01`, `ch06:t09`, `ch06:t17`, `ch06:t25`).
- **Guarded Drops On Db2 And Sybase**: `ReconcileVariantExpectation` defaults expect `DROP TABLE IF EXISTS`. Db2 emits `BEGIN ... DROP TABLE ... END` and Sybase emits `IF OBJECT_ID(...) IS NOT NULL DROP TABLE ...`, so their `ENGINE_CASES` entries override the drop substrings (`ch06:t05`, `ch06:t13`, `ch06:t34`).
- **Server Wheel Archive Overlap (`#552`)**: Adding ~56 core modules under `extensions/sqlspec/adapters/{db2,sybase,databricks,datafusion}/` without excluding them in `src/rs/vertebra-http/pyproject.toml` `[tool.maturin].exclude` causes `maturin` (`python-packages = ["vertebra"]`) to copy core files into `vertebra-server`, failing `verify_server_wheel` (`make server-wheel-check`) and `test_extension_wheels.py` [^server-pyproject] [^ext-wheels-test] [^wheel-verify].

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Module Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| Adapter Package Isolation (`#409`, `#411`, `#413`, `#414`) | Four self-contained packages under `adapters/{db2,sybase,databricks,datafusion}/` subclassing existing `driver/`, `adk/`, `litestar.py`, and `reconcile.py` bases [^sqlspec-driver-base] [^sqlspec-adk-base] | (B) Extract a new cross-adapter helper module for TDS/DDL/store code; (C) Re-export upstream `sqlspec.adapters.*` wrappers | **Depth:** high (each adapter owns its native driver seam, SQL dialect, and error table); **Locality:** zero cross-adapter coupling; **Adapters:** `0` shims, whereas (B) violates the zero-cross-adapter-helper rule and (C) fails `test_import_boundaries.py`. |
| DataFusion Execution & SQLGlot Seam (`#414`) | Keep `dialect = "datafusion"` on config/driver, pass `"postgres"` to `StatementConfig`/`SchemaTarget.from_ddl`, compile to `$1` (`ParameterStyle.NUMERIC`), and wrap `DataFusionEngine` with an adapter-local cursor + `anyio.to_thread.run_sync` [^datafusion-driver] | (B) Register a monkeypatched custom SQLGlot dialect globally at import time; (C) Add DB-API `.cursor()` shims into `vertebra.db.adapters.datafusion` | **Depth:** high (zero global SQLGlot mutation and zero low-level driver churn); **Locality:** confined to `adapters/datafusion/`; **Adapters:** `1` internal cursor adapter inside `datafusion/driver.py`. |
| Missing Upstream Async Data Dictionaries (`#411`, `#413`, `#414`) | Subclass public `AsyncDataDictionaryBase` (and `SyncDataDictionaryBase` for DataFusion) from `sqlspec.driver` using public `sqlspec.data_dictionary` metadata types | (B) Import `sqlspec.adapters.*` internal stores; (C) Return `None` or raise `NotImplementedError` on async `data_dictionary` | **Depth:** high (full sync/async reflection parity); **Locality:** isolated to each engine's `data_dictionary.py`; **Adapters:** `0` private imports, passing `test_import_boundaries.py`. |

## 3. Documentation & OKF Knowledge Plan

Shared OKF knowledge and limitation chapters remain untouched during `ch06` [^root-spec]. Once `ch06` merges, `ch07-live-cloud-and-db-tests` updates `.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md`, `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md`, and `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` to document the four new SQLSpec adapters and any unverified live-vendor paths.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task IDs | Owning Files | Canonical Test File |
| --- | --- | --- | --- | --- |
| `C6.R1` Db2 core helpers | `#409` | `"ch06:t01"` | `adapters/db2/core.py` | `tests/.../adapters/test_db2.py` |
| `C6.R1` Db2 typing & data dictionary | `#409` | `"ch06:t02"` | `adapters/db2/{_typing,data_dictionary}.py` | `tests/.../adapters/test_db2.py` |
| `C6.R1` Db2 sync/async drivers | `#409` | `"ch06:t03"` | `adapters/db2/driver.py` | `tests/.../adapters/test_db2.py` |
| `C6.R1` Db2 sync/async configs | `#409` | `"ch06:t04"` | `adapters/db2/config.py` | `tests/.../adapters/test_db2.py` |
| `C6.R1` Db2 events, Litestar & `reconcile` | `#409` | `"ch06:t05"` | `adapters/db2/{events,litestar,reconcile}.py` | `tests/.../adapters/test_db2_adk_events.py` |
| `C6.R1` Db2 ADK session store | `#409` | `"ch06:t06"` | `adapters/db2/adk/{__init__,_common,session}.py` | `tests/.../adapters/test_db2_adk_events.py` |
| `C6.R1` Db2 ADK memory store | `#409` | `"ch06:t07"` | `adapters/db2/adk/memory.py` | `tests/.../adapters/test_db2_adk_events.py` |
| `C6.R1` Db2 ADK artifact store & exports | `#409` | `"ch06:t08"` | `adapters/db2/{adk/artifact,__init__}.py` | `tests/.../adapters/test_db2_adk_events.py` |
| `C6.R2` Sybase core helpers | `#411` | `"ch06:t09"` | `adapters/sybase/core.py` | `tests/.../adapters/test_sybase.py` |
| `C6.R2` Sybase typing & data dictionary | `#411` | `"ch06:t10"` | `adapters/sybase/{_typing,data_dictionary}.py` | `tests/.../adapters/test_sybase.py` |
| `C6.R2` Sybase sync/async drivers | `#411` | `"ch06:t11"` | `adapters/sybase/driver.py` | `tests/.../adapters/test_sybase.py` |
| `C6.R2` Sybase sync/async configs | `#411` | `"ch06:t12"` | `adapters/sybase/config.py` | `tests/.../adapters/test_sybase.py` |
| `C6.R2` Sybase events, Litestar & `reconcile` | `#411` | `"ch06:t13"` | `adapters/sybase/{events,litestar,reconcile}.py` | `tests/.../adapters/test_sybase_adk_events.py` |
| `C6.R2` Sybase ADK session store | `#411` | `"ch06:t14"` | `adapters/sybase/adk/{__init__,_common,session}.py` | `tests/.../adapters/test_sybase_adk_events.py` |
| `C6.R2` Sybase ADK memory store | `#411` | `"ch06:t15"` | `adapters/sybase/adk/memory.py` | `tests/.../adapters/test_sybase_adk_events.py` |
| `C6.R2` Sybase ADK artifact store & exports | `#411` | `"ch06:t16"` | `adapters/sybase/{adk/artifact,__init__}.py` | `tests/.../adapters/test_sybase_adk_events.py` |
| `C6.R3` Databricks core helpers | `#413` | `"ch06:t17"` | `adapters/databricks/core.py` | `tests/.../adapters/test_databricks.py` |
| `C6.R3` Databricks typing & data dictionary | `#413` | `"ch06:t18"` | `adapters/databricks/{_typing,data_dictionary}.py` | `tests/.../adapters/test_databricks.py` |
| `C6.R3` Databricks sync/async drivers | `#413` | `"ch06:t19"` | `adapters/databricks/driver.py` | `tests/.../adapters/test_databricks.py` |
| `C6.R3` Databricks sync/async configs | `#413` | `"ch06:t20"` | `adapters/databricks/config.py` | `tests/.../adapters/test_databricks.py` |
| `C6.R3` Databricks events, Litestar & `reconcile` | `#413` | `"ch06:t21"` | `adapters/databricks/{events,litestar,reconcile}.py` | `tests/.../adapters/test_databricks_adk_events.py` |
| `C6.R3` Databricks ADK session store | `#413` | `"ch06:t22"` | `adapters/databricks/adk/{__init__,_common,session}.py` | `tests/.../adapters/test_databricks_adk_events.py` |
| `C6.R3` Databricks ADK memory store | `#413` | `"ch06:t23"` | `adapters/databricks/adk/memory.py` | `tests/.../adapters/test_databricks_adk_events.py` |
| `C6.R3` Databricks ADK artifact store & exports | `#413` | `"ch06:t24"` | `adapters/databricks/{adk/artifact,__init__}.py` | `tests/.../adapters/test_databricks_adk_events.py` |
| `C6.R4` DataFusion core helpers | `#414` | `"ch06:t25"` | `adapters/datafusion/core.py` | `tests/.../adapters/test_datafusion.py` |
| `C6.R4` DataFusion typing & data dictionary | `#414` | `"ch06:t26"` | `adapters/datafusion/{_typing,data_dictionary}.py` | `tests/.../adapters/test_datafusion.py` |
| `C6.R4` DataFusion sync/async drivers | `#414` | `"ch06:t27"` | `adapters/datafusion/driver.py` | `tests/.../adapters/test_datafusion.py` |
| `C6.R4` DataFusion sync/async configs | `#414` | `"ch06:t28"` | `adapters/datafusion/config.py` | `tests/.../adapters/test_datafusion.py` |
| `C6.R4` DataFusion events, Litestar & `reconcile` | `#414` | `"ch06:t29"` | `adapters/datafusion/{events,litestar,reconcile}.py` | `tests/.../adapters/test_datafusion_adk_events.py` |
| `C6.R4` DataFusion ADK session store | `#414` | `"ch06:t30"` | `adapters/datafusion/adk/{__init__,_common,session}.py` | `tests/.../adapters/test_datafusion_adk_events.py` |
| `C6.R4` DataFusion ADK memory store | `#414` | `"ch06:t31"` | `adapters/datafusion/adk/memory.py` | `tests/.../adapters/test_datafusion_adk_events.py` |
| `C6.R4` DataFusion ADK artifact store & exports | `#414` | `"ch06:t32"` | `adapters/datafusion/{adk/artifact,__init__}.py` | `tests/.../adapters/test_datafusion_adk_events.py` |
| `C6.R5` Top-level SQLSpec exports & import checks | `#409`, `#411`, `#413`, `#414` | `"ch06:t33"` | `extensions/sqlspec/{adapters/,}__init__.py` | `tests/.../extensions/test_import_boundaries.py` |
| `C6.R5` 12-engine contract suite registration | `#409`, `#411`, `#413`, `#414` | `"ch06:t34"` | `—` | `tests/.../adapters/test_adapter_contract.py` |
| `C6.R6` Server wheel excludes & wheel checks | `#409`, `#411`, `#413`, `#414` | `"ch06:t35"` | `src/rs/vertebra-http/pyproject.toml` | `tests/.../packaging/test_extension_wheels.py` (three manifest tests), `make core-wheel-check`, `make server-wheel-check` |

## 5. Implementation Plan

- [x] [9262f37] `"ch06:t01"` — `#409`: Implement Db2 `core.py` statement profiles, connection builders, identifiers, and error mapping (`tasks/t01-db2-core.md`)
- [x] [9262f37] `"ch06:t02"` — `#409`: Implement Db2 `_typing.py` contexts/schemas and `data_dictionary.py` (`depends_on: ["ch06:t01"]`, `tasks/t02-db2-typing-and-data-dictionary.md`)
- [x] [9262f37] `"ch06:t03"` — `#409`: Implement `DB2SyncDriver` and `DB2AsyncDriver` in `adapters/db2/driver.py` (`depends_on: ["ch06:t02"]`, `tasks/t03-db2-driver.md`)
- [x] [9262f37] `"ch06:t04"` — `#409`: Implement `DB2SyncConfig` and `DB2AsyncConfig` in `adapters/db2/config.py` (`depends_on: ["ch06:t03"]`, `tasks/t04-db2-config.md`)
- [x] [9262f37] `"ch06:t05"` — `#409`: Implement Db2 `events.py`, `litestar.py`, and `reconcile.py` (`depends_on: ["ch06:t04"]`, `tasks/t05-db2-events-litestar-reconcile.md`)
- [x] [9262f37] `"ch06:t06"` — `#409`: Implement Db2 `adk/__init__.py`, `adk/_common.py`, and `adk/session.py` (`depends_on: ["ch06:t05"]`, `tasks/t06-db2-adk-session.md`)
- [x] [9262f37] `"ch06:t07"` — `#409`: Implement Db2 `adk/memory.py` (`depends_on: ["ch06:t06"]`, `tasks/t07-db2-adk-memory.md`)
- [x] [9262f37] `"ch06:t08"` — `#409`: Implement Db2 `adk/artifact.py` and `adapters/db2/__init__.py` lazy exports (`depends_on: ["ch06:t07"]`, `tasks/t08-db2-adk-artifact-and-init.md`)
- [x] [9262f37] `"ch06:t09"` — `#411`: Implement Sybase `core.py` statement profiles, connection builders, identifiers, and error mapping (`tasks/t09-sybase-core.md`)
- [x] [9262f37] `"ch06:t10"` — `#411`: Implement Sybase `_typing.py` contexts/schemas and `data_dictionary.py` (`depends_on: ["ch06:t09"]`, `tasks/t10-sybase-typing-and-data-dictionary.md`)
- [x] [9262f37] `"ch06:t11"` — `#411`: Implement `SybaseSyncDriver` and `SybaseAsyncDriver` in `adapters/sybase/driver.py` (`depends_on: ["ch06:t10"]`, `tasks/t11-sybase-driver.md`)
- [x] [9262f37] `"ch06:t12"` — `#411`: Implement `SybaseSyncConfig` and `SybaseAsyncConfig` in `adapters/sybase/config.py` (`depends_on: ["ch06:t11"]`, `tasks/t12-sybase-config.md`)
- [x] [9262f37] `"ch06:t13"` — `#411`: Implement Sybase `events.py`, `litestar.py`, and `reconcile.py` (`depends_on: ["ch06:t12"]`, `tasks/t13-sybase-events-litestar-reconcile.md`)
- [x] [9262f37] `"ch06:t14"` — `#411`: Implement Sybase `adk/__init__.py`, `adk/_common.py`, and `adk/session.py` (`depends_on: ["ch06:t13"]`, `tasks/t14-sybase-adk-session.md`)
- [x] [9262f37] `"ch06:t15"` — `#411`: Implement Sybase `adk/memory.py` (`depends_on: ["ch06:t14"]`, `tasks/t15-sybase-adk-memory.md`)
- [x] [9262f37] `"ch06:t16"` — `#411`: Implement Sybase `adk/artifact.py` and `adapters/sybase/__init__.py` lazy exports (`depends_on: ["ch06:t15"]`, `tasks/t16-sybase-adk-artifact-and-init.md`)
- [x] [9262f37] `"ch06:t17"` — `#413`: Implement Databricks `core.py` statement profiles, connection builders, Unity Catalog helpers, and error mapping (`tasks/t17-databricks-core.md`)
- [x] [9262f37] `"ch06:t18"` — `#413`: Implement Databricks `_typing.py` contexts/schemas and `data_dictionary.py` (`depends_on: ["ch06:t17"]`, `tasks/t18-databricks-typing-and-data-dictionary.md`)
- [x] [9262f37] `"ch06:t19"` — `#413`: Implement `DatabricksSyncDriver` and `DatabricksAsyncDriver` in `adapters/databricks/driver.py` (`depends_on: ["ch06:t18"]`, `tasks/t19-databricks-driver.md`)
- [x] [9262f37] `"ch06:t20"` — `#413`: Implement `DatabricksSyncConfig` and `DatabricksAsyncConfig` in `adapters/databricks/config.py` (`depends_on: ["ch06:t19"]`, `tasks/t20-databricks-config.md`)
- [x] [9262f37] `"ch06:t21"` — `#413`: Implement Databricks `events.py`, `litestar.py`, and `reconcile.py` (`depends_on: ["ch06:t20"]`, `tasks/t21-databricks-events-litestar-reconcile.md`)
- [x] [9262f37] `"ch06:t22"` — `#413`: Implement Databricks `adk/__init__.py`, `adk/_common.py`, and `adk/session.py` (`depends_on: ["ch06:t21"]`, `tasks/t22-databricks-adk-session.md`)
- [x] [9262f37] `"ch06:t23"` — `#413`: Implement Databricks `adk/memory.py` (`depends_on: ["ch06:t22"]`, `tasks/t23-databricks-adk-memory.md`)
- [x] [9262f37] `"ch06:t24"` — `#413`: Implement Databricks `adk/artifact.py` and `adapters/databricks/__init__.py` lazy exports (`depends_on: ["ch06:t23"]`, `tasks/t24-databricks-adk-artifact-and-init.md`)
- [x] [9262f37] `"ch06:t25"` — `#414`: Implement DataFusion `core.py` statement profiles, config builders, identifiers, and error mapping (`tasks/t25-datafusion-core.md`)
- [x] [9262f37] `"ch06:t26"` — `#414`: Implement DataFusion `_typing.py` contexts/schemas and `data_dictionary.py` (`depends_on: ["ch06:t25"]`, `tasks/t26-datafusion-typing-and-data-dictionary.md`)
- [x] [9262f37] `"ch06:t27"` — `#414`: Implement `DataFusionSyncDriver` and `DataFusionAsyncDriver` in `adapters/datafusion/driver.py` (`depends_on: ["ch06:t26"]`, `tasks/t27-datafusion-driver.md`)
- [x] [9262f37] `"ch06:t28"` — `#414`: Implement `DataFusionSyncConfig` and `DataFusionAsyncConfig` in `adapters/datafusion/config.py` (`depends_on: ["ch06:t27"]`, `tasks/t28-datafusion-config.md`)
- [x] [9262f37] `"ch06:t29"` — `#414`: Implement DataFusion `events.py`, `litestar.py`, and `reconcile.py` (`depends_on: ["ch06:t28"]`, `tasks/t29-datafusion-events-litestar-reconcile.md`)
- [x] [9262f37] `"ch06:t30"` — `#414`: Implement DataFusion `adk/__init__.py`, `adk/_common.py`, and `adk/session.py` (`depends_on: ["ch06:t29"]`, `tasks/t30-datafusion-adk-session.md`)
- [x] [9262f37] `"ch06:t31"` — `#414`: Implement DataFusion `adk/memory.py` (`depends_on: ["ch06:t30"]`, `tasks/t31-datafusion-adk-memory.md`)
- [x] [9262f37] `"ch06:t32"` — `#414`: Implement DataFusion `adk/artifact.py` and `adapters/datafusion/__init__.py` lazy exports (`depends_on: ["ch06:t31"]`, `tasks/t32-datafusion-adk-artifact-and-init.md`)
- [x] [9262f37] `"ch06:t33"` — `#409`, `#411`, `#413`, `#414`: Export new adapters in `adapters/__init__.py` + `sqlspec/__init__.py` and extend `extensions/test_import_boundaries.py` (`depends_on: ["ch06:t08", "ch06:t16", "ch06:t24", "ch06:t32"]`, `tasks/t33-package-exports-and-import-boundaries.md`)
- [x] [9262f37] `"ch06:t34"` — `#409`, `#411`, `#413`, `#414`: Register all four engines in `test_adapter_contract.py` and verify contract + import boundaries (`depends_on: ["ch06:t33"]`, `tasks/t34-contract-suite-registration.md`)
- [x] [9262f37] `"ch06:t35"` — `#409`, `#411`, `#413`, `#414`: Add the four adapter packages to `src/rs/vertebra-http/pyproject.toml` `[tool.maturin].exclude`, add manifest tests to `test_extension_wheels.py`, and run `make core-wheel-check` and `make server-wheel-check` (`depends_on: ["ch06:t33", "ch06:t34"]`, `tasks/t35-server-wheel-excludes-and-checks.md`)

### Chapter Verification Checkpoint

After completing `ch06:t01`–`ch06:t35`, run quiet Ruff (`ruff check` and `ruff format --check`), Mypy (`mypy`), and pytest (`pytest -q --tb=short`) across `src/py/vertebra/extensions/sqlspec/`, `src/py/tests/unit/extensions/sqlspec/adapters/`, `src/py/tests/unit/extensions/test_import_boundaries.py`, `src/py/tests/unit/test_import_boundaries.py`, and `src/py/tests/unit/build/packaging/test_extension_wheels.py`, then run `make core-wheel-check` and `make server-wheel-check` before creating the signed chapter PR commit.

## 6. Current State & Remaining Plan Snapshot

Chapter `ch06-sqlspec-adapters` is implemented (`status: implemented`, `state: completed`, `planning_status: complete`, `plan_revision: 2`, `plan_commit: "64b3c27"`). All 35 task worksheets (`ch06:t01`–`ch06:t35`) covering `#409`, `#411`, `#413`, and `#414` are complete, independently reviewed, and verified locally.
