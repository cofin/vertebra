---
type: Task
id: "ch06:t24"
chapter_id: ch06-sqlspec-adapters
title: "Issue #413 (part 8): Implement Databricks ADK artifact stores and package lazy exports"
description: "Create adapters/databricks/adk/artifact.py implementing DatabricksSyncADKArtifactStore and DatabricksAsyncADKArtifactStore, and create adapters/databricks/__init__.py with PEP 562 lazy_exports."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t23"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adk/artifact.py:39-90"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/artifact.py:1-120"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/__init__.py:1-127"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/artifact.py
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/__init__.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py
estimated_loc: 245
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: bq-adk-artifact
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/artifact.py::BigQuerySyncADKArtifactStore"
    title: "Reference CloudADKArtifactStore implementation"
  - id: mssql-init
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/__init__.py"
    title: "Reference adapter PEP 562 lazy exports"
tags:
  - sqlspec
  - databricks
  - adk
  - artifact
  - exports
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/artifact.py`, export `DatabricksSyncADKArtifactStore`/`DatabricksAsyncADKArtifactStore` from `adk/__init__.py`, create `src/py/vertebra/extensions/sqlspec/adapters/databricks/__init__.py` using `lazy_exports`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py` for `#413`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adk/artifact.py:39-90` — `_ADKArtifactStoreCore` SQL hooks.
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/artifact.py:1-120` — `CloudSyncADKArtifactStore` / `CloudAsyncADKArtifactStore` + `ObjectStoreBackend` pattern.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/__init__.py:1-127` — PEP 562 `lazy_exports` layout.

## Symbol & Signature Contracts

- **`_DatabricksADKArtifactMixin`**:
  - `adapter_name = "vertebra_databricks"`, `extension_config_options = DATABRICKS_ADK_EXTENSION_OPTIONS`.
  - `_init_storage(config, storage_backend=None)` resolving `ObjectStoreBackend` via `resolve_storage_backend(...)` (`artifact_storage_uri`).
  - `_build_artifact_table_ddl()`: Delta `CREATE TABLE IF NOT EXISTS {table} (app_name STRING NOT NULL, user_id STRING NOT NULL, session_id STRING NOT NULL, filename STRING NOT NULL, version BIGINT NOT NULL, mime_type STRING, canonical_uri STRING NOT NULL, custom_metadata STRING, size BIGINT, updated TIMESTAMP, signed_url STRING, created_at TIMESTAMP NOT NULL)`.
  - `_insert_artifact_sql_and_params` (Delta `MERGE INTO`), `_insert_artifact_ref_sql_and_params`, `_get_artifact_sql_and_params`, `_list_artifact_keys_sql_and_params`, `_list_artifact_versions_sql_and_params`, `_delete_artifact_sql_and_params`, `_is_table_missing`.
- **`DatabricksSyncADKArtifactStore`** and **`DatabricksAsyncADKArtifactStore`**: subclass `_DatabricksADKArtifactMixin` + `CloudSyncADKArtifactStore` / `CloudAsyncADKArtifactStore` (unsubscripted bases; type `config: "DatabricksSyncConfig"` / `config: "DatabricksAsyncConfig"` in `__init__`).
- **`adapters/databricks/__init__.py`**:
  - Export all `Databricks*` classes, `TypedDict`s, contexts, ADK stores, `DatabricksTokenProvider`, and `core.py` public helpers via `lazy_exports`.

## Edge Cases & Error Semantics

- Raise `AttributeError` on unknown attribute access in `adapters/databricks/__init__.py`.
- Keep `google-adk` lazily guarded inside `adk/`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py` verifying `DatabricksSyncADKArtifactStore`/`DatabricksAsyncADKArtifactStore` save/get/list/delete with `ObjectStoreBackend` and `adapters.databricks` PEP 562 lazy exports.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/databricks/ src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/databricks/ src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/databricks/ src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] `DatabricksSyncADKArtifactStore`, `DatabricksAsyncADKArtifactStore`, and `adapters/databricks/__init__.py` complete issue `#413`.
- [x] All Databricks unit tests, `ruff`, and `mypy` pass with zero errors.

## Notes & Discoveries

None yet.
