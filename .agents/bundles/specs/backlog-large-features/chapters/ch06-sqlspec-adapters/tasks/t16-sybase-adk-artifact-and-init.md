---
type: Task
id: "ch06:t16"
chapter_id: ch06-sqlspec-adapters
title: "Issue #411 (part 8): Implement Sybase ADK artifact stores and package lazy exports"
description: "Create adapters/sybase/adk/artifact.py implementing SybaseSyncADKArtifactStore and SybaseAsyncADKArtifactStore, and create adapters/sybase/__init__.py with PEP 562 lazy_exports."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t15"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adk/artifact.py:39-90"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/artifact.py:1-100"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/__init__.py:1-127"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/artifact.py
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/__init__.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py
estimated_loc: 245
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: adk-artifact-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adk/artifact.py::_ADKArtifactStoreCore"
    title: "Shared ADK artifact store core"
  - id: mssql-init
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/__init__.py"
    title: "Reference adapter PEP 562 lazy exports"
tags:
  - sqlspec
  - sybase
  - adk
  - artifact
  - exports
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/artifact.py`, export `SybaseSyncADKArtifactStore`/`SybaseAsyncADKArtifactStore` from `adk/__init__.py`, create `src/py/vertebra/extensions/sqlspec/adapters/sybase/__init__.py` using `lazy_exports`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py` for `#411`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adk/artifact.py:39-90` — `_ADKArtifactStoreCore` SQL hooks.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/artifact.py:1-100` — `_MSSQLADKArtifactSQLMixin` pattern.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/__init__.py:1-127` — PEP 562 `lazy_exports` layout.

## Symbol & Signature Contracts

- **`_SybaseADKArtifactSQLMixin`**:
  - `adapter_name = "vertebra_sybase"`, `extension_config_options = SYBASE_ADK_EXTENSION_OPTIONS`, `_transactional_artifact_delete = True`.
  - `_build_artifact_table_ddl()`: ASE `CREATE TABLE` with `(app_name, user_id, session_id, filename, version)` primary key, `TEXT` `custom_metadata`/`canonical_uri`/`signed_url`, `BIGINT` `size`, `BIGDATETIME` `updated`/`created_at`, wrapped in `IF OBJECT_ID(...) IS NULL EXECUTE(...)`.
  - `_insert_artifact_sql_and_params` (ASE `IF EXISTS (...) UPDATE ... ELSE INSERT ...`), `_insert_artifact_ref_sql_and_params`, `_get_artifact_sql_and_params`, `_list_artifact_keys_sql_and_params`, `_list_artifact_versions_sql_and_params`, `_delete_artifact_sql_and_params`, `_is_table_missing`.
- **`SybaseSyncADKArtifactStore`** and **`SybaseAsyncADKArtifactStore`**: subclass `_SybaseADKArtifactSQLMixin` + `AdapterSyncADKArtifactStore` / `AdapterAsyncADKArtifactStore` (unsubscripted bases; type `config: "SybaseSyncConfig"` / `config: "SybaseAsyncConfig"` in `__init__`).
- **`adapters/sybase/__init__.py`**:
  - Export all `Sybase*` classes, `TypedDict`s, contexts, ADK stores, and `core.py` public helpers (`build_connection_config`, `build_statement_config`, `default_statement_config`, `driver_profile`, `map_sybase_exception`, `rewrite_sybase_placeholders`, `quote_bracket_identifier`, `split_schema_and_table`) via `lazy_exports`.

## Edge Cases & Error Semantics

- Raise `AttributeError` on unknown attribute access in `adapters/sybase/__init__.py`.
- Keep `google-adk` lazily guarded inside `adk/`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py` verifying `SybaseSyncADKArtifactStore`/`SybaseAsyncADKArtifactStore` artifact CRUD and `adapters.sybase` PEP 562 lazy export resolution and `AttributeError`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/sybase/ src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/sybase/ src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/sybase/ src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] `SybaseSyncADKArtifactStore`, `SybaseAsyncADKArtifactStore`, and `adapters/sybase/__init__.py` complete issue `#411`.
- [x] All Sybase unit tests, `ruff`, and `mypy` pass with zero errors.

## Notes & Discoveries

None yet.
