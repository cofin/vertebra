---
type: Task
id: "ch06:t20"
chapter_id: ch06-sqlspec-adapters
title: "Issue #413 (part 4): Implement DatabricksSyncConfig and DatabricksAsyncConfig"
description: "Create adapters/databricks/config.py implementing _DatabricksConfigMixin, DatabricksSyncConfig, and DatabricksAsyncConfig over SyncAdapterConfig/AsyncAdapterConfig with LazyStoreAttr stores and Unity Catalog/auth inheritance."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t19"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py:51-120"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/config.py:33-399"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/config.py:258-320"
  - "src/py/vertebra/extensions/sqlspec/driver/config.py:72-310"
  - "src/py/vertebra/db/adapters/databricks/config.py:25-110"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/config.py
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
  - id: bq-config
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py::BigQuerySyncConfig"
    title: "Reference analytical SQLSpec config"
  - id: dbx-config
    resource: "repo:src/py/vertebra/db/adapters/databricks/config.py::DatabricksConfig"
    title: "Databricks native config fields"
tags:
  - sqlspec
  - databricks
  - config
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/databricks/config.py` implementing `_DatabricksConfigMixin`, `DatabricksSyncConfig`, and `DatabricksAsyncConfig`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py` for `#413`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py:51-120` — analytical config mixin pattern (`_SIGNATURE_NAMESPACE_TYPES`, feature keys).
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/config.py:33-399` — config mixin constructor, `derive_pool`, replica endpoint parsing, `_prepare_setup`, and `SyncAdapterConfig`/`AsyncAdapterConfig` subclass wiring.
- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/config.py:258-320` — `_prepare_setup` calling `cls._resolve_engine_config(...)` (Databricks has no connector retry features, so it does not use `_resolve_retry_engine_config`).
- `src/py/vertebra/extensions/sqlspec/driver/config.py:72-310` — `_AdapterLifecycleMixin` setup and replica derivation.
- `src/py/vertebra/db/adapters/databricks/config.py:25-110` — `DatabricksConfig` fields and auth options.

## Symbol & Signature Contracts

- **`_DatabricksConfigMixin(_AdapterLifecycleMixin)`**:
  - `adapter_name: ClassVar[str | None] = "vertebra_databricks"`, `dialect: ClassVar[str] = "databricks"`, `_config_cls: ClassVar[type[DatabricksConfig]] = DatabricksConfig`.
  - `events_store_class = LazyStoreAttr("vertebra.extensions.sqlspec.adapters.databricks.events", "DatabricksEventQueueStore")`.
  - `litestar_store_class = LazyStoreAttr("vertebra.extensions.sqlspec.adapters.databricks.litestar", "DatabricksLitestarStore", package="litestar")`.
  - `_SIGNATURE_NAMESPACE_TYPES` mapping `DatabricksConnectionParams`, `DatabricksDriverFeatures`, and `DatabricksPoolParams`.
  - `_POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset({"share_pool", "min_size", "max_size"})`. Define no `_DEFAULT_DSN`; only `_resolve_retry_engine_config` reads one.
  - `_ENDPOINT_KEYS` holds `host`, `server_hostname`, `http_path`, `warehouse_id`, and the URL aliases. `_INHERITED_ENDPOINT_FIELDS` holds `catalog`, `schema`, `token`, `client_id`, `client_secret`, `oauth_scope`, `config_file`, `config_profile`, `cli_provider`, `auth_type`, `token_provider`, `protocol`, `disposition`, `ca_pem`, and `user_agent`.
  - `__init__` takes the same parameters as `_MSSQLConfigMixin.__init__` with `Databricks*` types, creates `InitializedConnections`, and keeps the user `on_connection_create` hook.
  - `_prepare_setup(cls, config, *, share_pool, broker, connection_config, driver_features, reset_session_on_release, kwargs) -> tuple[DatabricksConfig, Any, bool, dict[str, Any], dict[str, Any]]` accepts `DatabricksConfig`, `DatabricksConnectionParams`, `databricks://` URL strings, and keyword overrides (`server_hostname`, `access_token`, `http_path`, `warehouse_id`, `catalog`, `schema`). It strips `_POOL_ONLY_KEYS` (`DatabricksConfig` has no pool-size fields), then calls `cls._resolve_engine_config(cls, explicit_cfg, build_fn=build_connection_config, share_pool=..., broker=..., connection_config=build_conn, driver_features=features, kwargs=build_overrides)`.
  - `derive_pool(self, **overrides: Any) -> Self` follows `_MSSQLConfigMixin.derive_pool` without the retry-key step, so an endpoint override keeps the `_INHERITED_ENDPOINT_FIELDS` values of the parent (OAuth, PAT, or CLI auth, `ca_pem`, `catalog`, and `schema`).
  - `_build_replica_spec_overrides` delegates to `_build_endpoint_replica_overrides` with `_parse_replica_endpoint`, which accepts `databricks://` URLs only.
  - `get_signature_namespace` adds `_SIGNATURE_NAMESPACE_TYPES` through `_update_signature_namespace`.
- **`DatabricksSyncConfig(_DatabricksConfigMixin, SyncAdapterConfig[DatabricksConfig, SyncDatabricksDriver, SyncDatabricksDriver, DatabricksSyncDriver])`** and **`DatabricksAsyncConfig(_DatabricksConfigMixin, AsyncAdapterConfig[DatabricksConfig, AsyncDatabricksDriver, AsyncDatabricksDriver, DatabricksAsyncDriver])`**:
  - Wire `connection_type`, `_driver_cls`, `driver_type`, `_connection_context_class`, `_session_context_class`, and lazy `adk_*` descriptors (`package="google-adk"`).

## Edge Cases & Error Semantics

- Reject `replicas=True` with `ImproperConfigurationError` (raised by `_build_endpoint_replica_overrides`).
- Reject an empty replica endpoint and any scheme other than `databricks://` with `ImproperConfigurationError`.
- Preserve `driver_features` isolation across `derive_pool` without mutating the parent `driver_features` dict.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py` verifying `DatabricksSyncConfig`/`DatabricksAsyncConfig` initialization from `databricks://` URLs and param dicts, `derive_pool` auth/catalog inheritance, and `provide_session()`/`provide_connection()` lifecycle.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/databricks/config.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/databricks/config.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/databricks/config.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py -q --tb=short
```

## Acceptance Criteria

- [x] `DatabricksSyncConfig` and `DatabricksAsyncConfig` normalize workspace/warehouse/auth settings, derive replicas cleanly, and expose lazy store descriptors.
- [x] `ruff`, `mypy`, and `test_databricks.py` pass with zero errors.

## Notes & Discoveries

None yet.
