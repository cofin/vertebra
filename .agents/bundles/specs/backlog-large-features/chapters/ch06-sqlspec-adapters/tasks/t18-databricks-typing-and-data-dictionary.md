---
type: Task
id: "ch06:t18"
chapter_id: ch06-sqlspec-adapters
title: "Issue #413 (part 2): Implement Databricks typing contexts and data dictionary"
description: "Create adapters/databricks/_typing.py (parameter TypedDicts and contexts) and adapters/databricks/data_dictionary.py providing DatabricksSyncDataDictionary and AsyncDataDictionaryBase-backed DatabricksAsyncDataDictionary."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t17"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/data_dictionary.py:1-120"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py:1-60"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py:131-220"
  - "src/py/vertebra/extensions/sqlspec/driver/contexts.py:89-130"
  - "src/py/vertebra/extensions/sqlspec/driver/contexts.py:244-268"
  - "src/py/vertebra/extensions/sqlspec/driver/contexts.py:838-935"
  - "src/py/vertebra/db/adapters/databricks/driver.py:128-160"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/data_dictionary.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py
estimated_loc: 245
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: bq-dd
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/data_dictionary.py::BigQuerySyncDataDictionary"
    title: "Reference analytical SQLSpec data dictionary"
  - id: driver-contexts
    resource: "repo:src/py/vertebra/extensions/sqlspec/driver/contexts.py::_AdapterSyncConnectionContext"
    title: "Shared connection and session contexts"
tags:
  - sqlspec
  - databricks
  - typing
  - data-dictionary
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/databricks/_typing.py` and `src/py/vertebra/extensions/sqlspec/adapters/databricks/data_dictionary.py`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py` for `#413`. Upstream `sqlspec.data_dictionary.dialects.databricks.dictionary` provides `DatabricksSyncDataDictionary` only, so build `DatabricksAsyncDataDictionary` over public `AsyncDataDictionaryBase` (`sqlspec.driver`) and `sqlspec.data_dictionary.dialects.databricks.config` without importing `sqlspec.adapters.*`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/data_dictionary.py:1-120` — analytical `SyncDataDictionary`/`AsyncDataDictionary` layout.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py:1-60` — imports, `TYPE_CHECKING` base aliases, and the start of the `TypedDict` layout.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py:131-220` — pool and feature `TypedDict`s and the four context subclasses.
- `src/py/vertebra/extensions/sqlspec/driver/contexts.py:89-130` — `_AdapterSyncConnectionContext` attributes and constructor.
- `src/py/vertebra/extensions/sqlspec/driver/contexts.py:244-268` — `_needs_cleanup`, `_should_reset`, and the default `_rollback_conn` / `_reset_conn` hooks.
- `src/py/vertebra/extensions/sqlspec/driver/contexts.py:838-935` — `_record_exit_exception`, `_rollback_connection_sync` / `_async`, and `_reset_connection_sync` / `_async`.
- `src/py/vertebra/db/adapters/databricks/driver.py:128-160` — `_DatabricksDriverBase.in_transaction` and `_require_transaction_support`.

## Symbol & Signature Contracts

- **`adapters/databricks/_typing.py`**:
  - `DatabricksConnectionParams(TypedDict, total=False)`: `dsn`, `url`, `host`, `server_hostname`, `http_path`, `warehouse_id`, `catalog`, `schema`, `token`, `access_token`, `client_id`, `client_secret`, `oauth_scope`, `config_file`, `config_profile`, `cli_provider`, `auth_type`, `token_provider`, `credentials_provider`, `protocol`, `disposition`, `wait_timeout_secs`, `query_timeout_ms`, `cli_timeout_s`, `oauth_timeout_s`, `ca_pem`, `user_agent`, `extra`.
  - `DatabricksPoolParams(DatabricksConnectionParams, total=False)`: `min_size`, `max_size`, `acquire_timeout`, `share_pool`.
  - `DatabricksDriverFeatures(TypedDict, total=False)`: `json_serializer`, `json_deserializer`, `on_connection_create`, `reset_session_on_release`, `storage_backend`, `enable_events`, `events_backend`.
  - `DatabricksSyncConnectionContext`, `DatabricksAsyncConnectionContext`, `DatabricksSyncSessionContext`, `DatabricksAsyncSessionContext` with `__slots__ = ()` and `_engine_label: ClassVar[str] = "Databricks"`. The session contexts set `_connection_context_type` to the matching connection context.
  - Under `TYPE_CHECKING`, parameterize the connection bases with `SyncDatabricksDriver` / `AsyncDatabricksDriver` and the session bases with `Any`. `_typing.py` does not import `adapters/databricks/driver.py`, which `ch06:t19` creates.
  - `_rollback_conn(self, conn)` returns at once unless `conn.in_transaction` is true, then calls `conn.rollback()` (awaited on the async context). It never sends rollback SQL, so stateless REST connections are untouched.
  - `_reset_conn(self, conn)` keeps the inherited behavior: call `reset_session()` or `reset()` when the connection has one, else do nothing.
- **`adapters/databricks/data_dictionary.py`**:
  - `DatabricksSyncDataDictionary(_UpstreamDatabricksSyncDataDictionary)`: `dialect: ClassVar[str] = "databricks"`, `__slots__ = ()`.
  - `DatabricksAsyncDataDictionary(AsyncDataDictionaryBase)`: `dialect: ClassVar[str] = "databricks"`, `__slots__ = ()`, using `DATABRICKS_CONFIG`, `parse_databricks_catalog_scope`, `parse_databricks_show_tables`, `parse_databricks_describe_columns`, `parse_databricks_foreign_keys`, and `await driver.select(...)` / `await driver.select_value_or_none(...)` for `get_version`, `get_feature_flag`, `get_optimal_type`, `list_available_features`, `get_tables`, `get_columns`, `get_foreign_keys`, and `async def get_indexes(self, driver: Any, table: str | None = None, schema: str | None = None) -> list[IndexMetadata]` returning `[]` (matching `DatabricksSyncDataDictionary.get_indexes` and satisfying `AsyncDataDictionaryBase.get_indexes`).

## Edge Cases & Error Semantics

- Keep `data_dictionary.py` free of `sqlspec.adapters.*` or private `sqlspec._*` imports.
- Ensure `_rollback_conn` / `_reset_conn` never trigger `NotSupportedError` when `in_transaction` is `False` on stateless REST connections.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py` verifying `DatabricksSyncDataDictionary` and `DatabricksAsyncDataDictionary` metadata methods (`get_optimal_type`, `list_available_features`, async `get_tables`/`get_columns`) and context cleanup behavior on REST vs Thrift doubles.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/databricks/_typing.py src/py/vertebra/extensions/sqlspec/adapters/databricks/data_dictionary.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/databricks/_typing.py src/py/vertebra/extensions/sqlspec/adapters/databricks/data_dictionary.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/databricks/_typing.py src/py/vertebra/extensions/sqlspec/adapters/databricks/data_dictionary.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py -q --tb=short
```

## Acceptance Criteria

- [x] `_typing.py` defines schemas and contexts that roll back open Thrift transactions on release.
- [x] `data_dictionary.py` implements `DatabricksSyncDataDictionary` and `DatabricksAsyncDataDictionary` using public `sqlspec` APIs only.
- [x] `ruff`, `mypy`, and `test_databricks.py` pass with zero errors.

## Notes & Discoveries

None yet.
