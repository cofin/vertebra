---
type: Task
id: "ch06:t28"
chapter_id: ch06-sqlspec-adapters
title: "Issue #414 (part 4): Implement DataFusionSyncConfig and DataFusionAsyncConfig"
description: "Create adapters/datafusion/config.py implementing _DataFusionConfigMixin, DataFusionSyncConfig, and DataFusionAsyncConfig registering configured tables, Arrow tables, and object stores on session/pool creation."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t27"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/config.py:35-140"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/config.py:405-462"
  - "src/py/vertebra/extensions/sqlspec/driver/config.py:72-310"
  - "src/py/vertebra/extensions/sqlspec/driver/config.py:714-725"
  - "src/py/vertebra/extensions/sqlspec/driver/config.py:844-861"
  - "src/py/vertebra/extensions/sqlspec/driver/config.py:961-971"
  - "src/py/vertebra/extensions/sqlspec/driver/config.py:1064-1129"
  - "src/py/vertebra/db/adapters/datafusion/driver.py:56-96"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/config.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py
estimated_loc: 245
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: duckdb-config
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/duckdb/config.py::DuckDBSyncConfig"
    title: "Reference analytical adapter config"
  - id: df-engine
    resource: "repo:src/py/vertebra/db/adapters/datafusion/driver.py::DataFusionEngine"
    title: "DataFusionEngine source registration methods"
tags:
  - sqlspec
  - datafusion
  - config
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/datafusion/config.py` implementing `_DataFusionConfigMixin`, `DataFusionSyncConfig`, and `DataFusionAsyncConfig`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py` for `#414`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/config.py:35-140` and `405-462` — `_DuckDBConfigMixin` and `SyncAdapterConfig`/`AsyncAdapterConfig` wiring.
- `src/py/vertebra/extensions/sqlspec/driver/config.py:72-310`, `714-725`, `844-861`, `961-971`, and `1064-1129` — `_AdapterLifecycleMixin` setup and `SyncAdapterConfig`/`AsyncAdapterConfig` `_create_pool`, `_acquire_pool_sync`, and `create_connection` hooks.
- `src/py/vertebra/db/adapters/datafusion/driver.py:56-96` — `register_table`, `register_arrow_table`, `register_parquet_from_store` (plus post-`backlog-fixes` `register_object_store`).

## Symbol & Signature Contracts

- **`_DataFusionConfigMixin(_AdapterLifecycleMixin)`**:
  - `adapter_name: ClassVar[str | None] = "vertebra_datafusion"`, `dialect: ClassVar[str] = "datafusion"`, `_config_cls: ClassVar[type[DataFusionConfig]] = DataFusionConfig`, `supports_transactions: ClassVar[bool] = False`.
  - `events_store_class = LazyStoreAttr("vertebra.extensions.sqlspec.adapters.datafusion.events", "DataFusionEventQueueStore")`.
  - `litestar_store_class = LazyStoreAttr("vertebra.extensions.sqlspec.adapters.datafusion.litestar", "DataFusionLitestarStore", package="litestar")`.
  - `_SIGNATURE_NAMESPACE_TYPES` mapping `DataFusionConnectionParams`, `DataFusionDriverFeatures`, and `DataFusionPoolParams`.
  - Extract optional `tables` (`Sequence[TableRegistration | Mapping[str, Any]] | Mapping[str, Any]`), `arrow_tables` (`Mapping[str, Any]`), and `object_stores` (`Mapping[str, SyncObjectStore]`) from `connection_config` / `driver_features` / `kwargs`.
  - Provide `_build_datafusion_engine(self) -> DataFusionEngine` constructing `DataFusionEngine(self.driver_config)` (without `broker=`), calling `enable_information_schema(engine)` from `adapters/datafusion/core.py` so the data dictionary can read `information_schema`, and then registering configured `object_stores`, `arrow_tables`, and `tables` (via `engine.register_object_store`, `engine.register_arrow_table`, `engine.register_table`) before running any user `on_connection_create` hook.
- **`DataFusionSyncConfig(_DataFusionConfigMixin, SyncAdapterConfig[DataFusionConfig, DataFusionEngine, DataFusionEngine, DataFusionSyncDriver])`** and **`DataFusionAsyncConfig(_DataFusionConfigMixin, AsyncAdapterConfig[DataFusionConfig, DataFusionEngine, DataFusionEngine, DataFusionAsyncDriver])`**:
  - Wire `connection_type = DataFusionEngine`, `_driver_cls = DataFusionEngine`, `driver_type`, `_connection_context_class`, `_session_context_class`, and lazy `adk_*` descriptors (`package="google-adk"`).
  - Override `_create_pool(self)` and `create_connection(self)` on `DataFusionSyncConfig`, and override `_create_pool(self)`, `_acquire_pool_sync(self)`, and `create_connection(self)` on `DataFusionAsyncConfig` to delegate to `_build_datafusion_engine()` (avoiding `SyncAdapterConfig`/`AsyncAdapterConfig` passing `broker=` to `DataFusionEngine.__init__`).

## Edge Cases & Error Semantics

- Handle `provide_session()` / `provide_connection()` / `create_driver()` when `DataFusionEngine` is unpooled (`_create_pool()` and `_acquire_pool_sync()` return a configured `DataFusionEngine`, `self._pool_is_shared = False`, and `close_pool()` releases references without error).
- Reject unsupported `mode="pgwire_fdw"` or `replicas=True` with `ImproperConfigurationError`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py` verifying `DataFusionSyncConfig` and `DataFusionAsyncConfig` querying registered local Parquet/CSV/NDJSON files, registered `pyarrow.Table` datasets, and registered `SyncObjectStore` (`MemoryConfig`) sources via `provide_session()`, and `session.data_dictionary.get_tables(session)` listing the registered tables.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/datafusion/config.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/datafusion/config.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/datafusion/config.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py -q --tb=short
```

## Acceptance Criteria

- [x] `DataFusionSyncConfig` and `DataFusionAsyncConfig` register local files, Arrow tables, and object stores on `DataFusionEngine` and run SQLSpec queries via `provide_session()`.
- [x] `ruff`, `mypy`, and `test_datafusion.py` pass with zero errors.

## Notes & Discoveries

Implemented `adapters/datafusion/config.py` with `_DataFusionConfigMixin`, `DataFusionSyncConfig`, and `DataFusionAsyncConfig` enabling `information_schema` and registering `object_stores`, `arrow_tables`, and `tables` on every built `DataFusionEngine`. Verified with `ruff`, `mypy`, `pyright`, and live sync/async tests in `test_datafusion.py`.
