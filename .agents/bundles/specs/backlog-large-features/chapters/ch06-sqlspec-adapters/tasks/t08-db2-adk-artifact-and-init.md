---
type: Task
id: "ch06:t08"
chapter_id: ch06-sqlspec-adapters
title: "Issue #409 (part 8): Implement Db2 ADK artifact stores and package lazy exports"
description: "Create adapters/db2/adk/artifact.py implementing DB2SyncADKArtifactStore and DB2AsyncADKArtifactStore, and create adapters/db2/__init__.py with PEP 562 lazy_exports."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t07"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adk/artifact.py:39-90"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/artifact.py:1-100"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/__init__.py:1-127"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/db2/adk/artifact.py
  - src/py/vertebra/extensions/sqlspec/adapters/db2/adk/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/db2/__init__.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py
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
  - db2
  - adk
  - artifact
  - exports
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/db2/adk/artifact.py`, export `DB2SyncADKArtifactStore`/`DB2AsyncADKArtifactStore` from `adk/__init__.py`, create `src/py/vertebra/extensions/sqlspec/adapters/db2/__init__.py` using `lazy_exports`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py` for `#409`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adk/artifact.py:39-90` — `_ADKArtifactStoreCore` SQL hooks.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/artifact.py:1-100` — `_MSSQLADKArtifactSQLMixin` pattern.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/__init__.py:1-127` — PEP 562 `lazy_exports` map and `TYPE_CHECKING` block.

## Symbol & Signature Contracts

- **`_DB2ADKArtifactSQLMixin`**:
  - `adapter_name = "vertebra_db2"`, `extension_config_options = DB2_ADK_EXTENSION_OPTIONS`, `_transactional_artifact_delete = True`.
  - `_build_artifact_table_ddl()`: Db2 `CREATE TABLE` with `(app_name, user_id, session_id, filename, version)` primary key, `CLOB(1M)` `custom_metadata`, `VARCHAR(2048)` `canonical_uri`/`signed_url`, `BIGINT` `size`, `TIMESTAMP` `updated`/`created_at`.
  - `_insert_artifact_sql_and_params` using Db2 `MERGE INTO ... USING (VALUES (...)) AS src ON (...) WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED THEN INSERT ...`, plus `_insert_artifact_ref_sql_and_params`, `_get_artifact_sql_and_params`, `_list_artifact_keys_sql_and_params`, `_list_artifact_versions_sql_and_params`, `_delete_artifact_sql_and_params`, `_is_table_missing`.
- **`DB2SyncADKArtifactStore`** and **`DB2AsyncADKArtifactStore`**: subclass `_DB2ADKArtifactSQLMixin` + `AdapterSyncADKArtifactStore` / `AdapterAsyncADKArtifactStore` (unsubscripted bases; type `config: "DB2SyncConfig"` / `config: "DB2AsyncConfig"` in `__init__`).
- **`adapters/db2/__init__.py`**:
  - Export all `DB2*` classes, `TypedDict`s, contexts, ADK stores, and `core.py` public helpers (`build_connection_config`, `build_statement_config`, `default_statement_config`, `driver_profile`, `map_db2_exception`, `split_db2_table_name`, `quote_db2_identifier`) via `lazy_exports`.

## Edge Cases & Error Semantics

- Raise `AttributeError` on unknown attribute access in `adapters/db2/__init__.py`.
- Keep `google-adk` lazily guarded in `adk/` so importing `adapters.db2` or `adapters.db2.config` never imports `google.adk`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py` verifying `DB2SyncADKArtifactStore`/`DB2AsyncADKArtifactStore` artifact save/get/list/delete and `adapters.db2` PEP 562 lazy export identity and `AttributeError`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/db2/ src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/db2/ src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/db2/ src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] `DB2SyncADKArtifactStore`, `DB2AsyncADKArtifactStore`, and `adapters/db2/__init__.py` complete issue `#409`.
- [x] All Db2 unit tests, `ruff`, and `mypy` pass with zero errors.

## Notes & Discoveries

None yet.
