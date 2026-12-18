---
type: Task
id: "ch06:t32"
chapter_id: ch06-sqlspec-adapters
title: "Issue #414 (part 8): Implement DataFusion ADK artifact stores and package lazy exports"
description: "Create adapters/datafusion/adk/artifact.py implementing DataFusionSyncADKArtifactStore and DataFusionAsyncADKArtifactStore, and create adapters/datafusion/__init__.py with PEP 562 lazy_exports."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t31"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adk/artifact.py:39-90"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/artifact.py:1-80"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/__init__.py:1-127"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/artifact.py
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/__init__.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py
estimated_loc: 240
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: duckdb-adk-artifact
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/artifact.py::DuckDBSyncADKArtifactStore"
    title: "Reference analytical ADK artifact store"
  - id: mssql-init
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/__init__.py"
    title: "Reference adapter PEP 562 lazy exports"
tags:
  - sqlspec
  - datafusion
  - adk
  - artifact
  - exports
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/artifact.py`, export `DataFusionSyncADKArtifactStore`/`DataFusionAsyncADKArtifactStore` from `adk/__init__.py`, create `src/py/vertebra/extensions/sqlspec/adapters/datafusion/__init__.py` using `lazy_exports`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py` for `#414`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adk/artifact.py:39-90` — `_ADKArtifactStoreCore` SQL hooks.
- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/artifact.py:1-80` — `_DuckDBADKArtifactSQLMixin` pattern.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/__init__.py:1-127` — PEP 562 `lazy_exports` layout.

## Symbol & Signature Contracts

- **`_DataFusionADKArtifactSQLMixin`**:
  - `adapter_name = "vertebra_datafusion"`, `extension_config_options = DATAFUSION_ADK_EXTENSION_OPTIONS`, `_commit_after_write: ClassVar[bool] = False` (DataFusion drivers do not support `commit()`), `_transactional_artifact_delete = False`.
  - `_build_artifact_table_ddl()`: DataFusion `CREATE TABLE IF NOT EXISTS` (`VARCHAR`, `BIGINT`, `TIMESTAMP`, zero `CREATE INDEX`).
  - `$1..$n` parameterized SQL hooks (`_insert_artifact_sql_and_params`, `_insert_artifact_ref_sql_and_params`, `_get_artifact_sql_and_params`, `_list_artifact_keys_sql_and_params`, `_list_artifact_versions_sql_and_params`, `_delete_artifact_sql_and_params`, `_is_table_missing`).
- **`DataFusionSyncADKArtifactStore`** and **`DataFusionAsyncADKArtifactStore`**: subclass `_DataFusionADKArtifactSQLMixin` + `AdapterSyncADKArtifactStore` / `AdapterAsyncADKArtifactStore` (unsubscripted bases; type `config: "DataFusionSyncConfig"` / `config: "DataFusionAsyncConfig"` in `__init__`).
- **`adapters/datafusion/__init__.py`**:
  - Export all `DataFusion*` classes, `TypedDict`s, contexts, ADK stores, and `core.py` public helpers (`build_connection_config`, `build_statement_config`, `coerce_table_registrations`, `default_statement_config`, `driver_profile`, `map_datafusion_exception`) via `lazy_exports`.

## Edge Cases & Error Semantics

- Raise `AttributeError` on unknown attribute access in `adapters/datafusion/__init__.py`.
- Keep `google-adk` lazily guarded inside `adk/`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py` verifying `DataFusionSyncADKArtifactStore`/`DataFusionAsyncADKArtifactStore` artifact CRUD and `adapters.datafusion` PEP 562 lazy exports and `AttributeError`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/datafusion/ src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/datafusion/ src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/datafusion/ src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] `DataFusionSyncADKArtifactStore`, `DataFusionAsyncADKArtifactStore`, and `adapters/datafusion/__init__.py` complete issue `#414`.
- [x] All DataFusion unit tests, `ruff`, and `mypy` pass with zero errors.

## Notes & Discoveries

- Verified all 29 PEP 562 lazy exports in `vertebra.extensions.sqlspec.adapters.datafusion` plus `AttributeError` on unknown symbols.
