---
type: Guide
title: SQLSpec, Advanced Alchemy & SQLAlchemy Dialect Extensions
description: "The `vertebra.extensions.sqlspec`, `vertebra.extensions.alchemy`, and `vertebra.extensions.sqlalchemy` packages providing native SHM adapters (`SyncAdapterConfig`, `AsyncAdapterConfig`), universal SHM broker proxies (`ProxySyncConfig`, `ProxyAsyncConfig`), `+vtb` dialect implementations, column types, and CDC event backends."
status: stable
tags:
- domains
- extensions
- sqlspec
- sqlalchemy
- alembic
- shm
- arrow
generated:
  by: flow/0.26.0
  at: '2026-11-04T04:33:00Z'
x-last_reviewed_commit: cd553e2a
verified:
- by: agent:bb-executor
  at: "2026-12-17T23:15:00Z"
  commit: cd553e2a
- by: agent:bb-executor
  at: "2026-12-13T22:15:00Z"
  commit: 5a018240
- by: agent:flow-executor
  at: "2026-12-13T16:35:13Z"
  commit: 7975525e
- by: agent:flow-docs
  at: '2026-12-13T15:48:03Z'
  commit: 30416beb
- by: agent:flow-learn
  at: '2026-12-10T22:36:00Z'
  commit: 045964f1
- by: agent:flow-executor
  at: '2026-12-06T23:05:00Z'
  commit: 234bd468
- by: agent:flow-setup
  at: '2026-11-27T22:10:00Z'
  commit: f3b624a2
- by: agent:flow-executor
  at: '2026-11-27T21:12:00Z'
  commit: 4f64c6e5
- by: agent:flow-executor
  at: '2026-11-22T01:02:00Z'
  commit: 9077dd3e
- by: agent:flow-executor
  at: '2026-11-21T21:08:00Z'
  commit: 06e99fbf
- by: agent:bb-executor
  at: '2026-11-21T01:17:00Z'
  commit: 06e99fbf
- by: agent:flow-executor
  at: '2026-11-17T08:15:00Z'
  commit: 5a833832
- by: agent:flow-archive
  at: '2026-11-15T17:48:00Z'
  commit: 246d7d0e
- by: agent:flow-executor
  at: '2026-11-14T01:18:00Z'
  commit: 7116ba13
- by: agent:flow-executor
  at: '2026-11-09T15:23:00Z'
  commit: af1b3d30
- by: agent:codex
  at: '2026-11-08T18:27:30.456016Z'
  commit: 067fa901
sources:
- id: adk-dialect
  resource: repo:src/py/vertebra/extensions/sqlspec/adk/_common.py::ADKSQLDialect
  title: ADK SQL binding and pagination
- id: config-sql
  resource: repo:src/py/vertebra/extensions/sqlspec/statement.py::native_statement_config
  title: Shared statement configuration
- id: sql-projection
  resource: repo:src/py/vertebra/extensions/sqlspec/proxy/_common.py::_Projection
  title: Broker result projection
- id: sql-arrow
  resource: repo:src/py/vertebra/extensions/sqlspec/provider/arrow.py
  title: Arrow IPC handoff
- id: alchemy-cache
  resource: repo:src/py/vertebra/extensions/alchemy/cache.py
  title: Tagged cache values
- id: driver-wire
  resource: repo:src/py/vertebra/extensions/sqlspec/driver/base.py::BaseSyncDriver
  title: Sync and async SQLSpec projections
- id: raw-response
  resource: repo:src/rs/vertebra-py/src/response.rs::RawJsonResponse
  title: Immutable JSON and MessagePack response buffers
- id: plan-status
  resource: repo:src/py/vertebra/server/dispatch/handlers.py::_route_captures_response_status
  title: Route status capture at compilation
- id: sql-native
  resource: repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin
  title: Session acquisition, commit policy and teardown
- id: scope-lifecycle
  resource: repo:src/py/vertebra/framework/di/_context.py::DIContext
  title: Request-scoped cleanup and error handling
- id: src-oracle-driver-py
  resource: repo:src/py/vertebra/db/adapters/oracle/driver.py::SyncOracleDriver
  title: Oracle drivers over the standalone vertebra._oracle module
- id: src-extensions-sqlspec-init-py
  resource: repo:src/py/vertebra/extensions/sqlspec/__init__.py
  title: Python implementation module (src/py/vertebra/extensions/sqlspec/__init__.py)
- id: src-extensions-sqlspec-native-py
  resource: repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin
  title: Native Vertebra SQLSpecPlugin without a Litestar dependency
- id: src-native-sqlspec-import-closure-test
  resource: repo:src/py/tests/unit/extensions/test_import_boundaries.py::test_native_sqlspec_import_closure_has_no_litestar_modules
  title: Static import-closure gate proving the native SQLSpec plugin and CLI load no Litestar module
- id: src-extensions-sqlspec-plugin-py
  resource: repo:src/py/vertebra/extensions/sqlspec/plugin.py
  title: Python implementation module (src/py/vertebra/extensions/sqlspec/plugin.py)
- id: src-extensions-sqlspec-driver-py
  resource: repo:src/py/vertebra/extensions/sqlspec/driver/__init__.py
  title: Shared SQLSpec driver package (SyncAdapterConfig, AsyncAdapterConfig, BaseSyncDriver, BaseAsyncDriver, and strict connection/session contexts)
- id: src-extensions-sqlspec-adk-py
  resource: repo:src/py/vertebra/extensions/sqlspec/adk/__init__.py
  title: Shared ADK template bases (_common, session, memory, artifact) and missing-table decorators
- id: src-extensions-sqlspec-leases-py
  resource: repo:src/py/vertebra/extensions/sqlspec/leases.py
  title: Shared SQLSpec broker lease helpers typed to SyncBrokerLeaseSource and AsyncBrokerLeaseSource
- id: src-extensions-sqlspec-adapters-py
  resource: repo:src/py/vertebra/extensions/sqlspec/adapters/__init__.py
  title: Per-engine SQLSpec 0.76.2+ adapter packages (postgres, sqlite, mysql, oracle, mssql, duckdb, bigquery, spanner, db2, sybase, databricks, datafusion)
- id: src-extensions-sqlspec-datafusion-config-py
  resource: repo:src/py/vertebra/extensions/sqlspec/adapters/datafusion/config.py
  title: DataFusionSyncConfig and DataFusionAsyncConfig in-process SQLSpec adapter configurations
- id: src-extensions-sqlspec-datafusion-driver-py
  resource: repo:src/py/vertebra/extensions/sqlspec/adapters/datafusion/driver.py
  title: DataFusionSyncDriver and DataFusionAsyncDriver adapters over DataFusionEngine
- id: src-extensions-sqlspec-postgres-typing-py
  resource: repo:src/py/vertebra/extensions/sqlspec/adapters/postgres/_typing.py
  title: Per-session and connection contexts plus TypedDict schemas across adapter packages
- id: src-extensions-sqlspec-postgres-reconcile-py
  resource: repo:src/py/vertebra/extensions/sqlspec/adapters/postgres/reconcile.py
  title: Per-adapter extension schema reconcilers (reconcile.py)
- id: src-extensions-sqlspec-spanner-adk-session-py
  resource: repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py
  title: Spanner ADK session store with explicit ReadWrite/ReadOnly split and select-before-write mutations
- id: src-extensions-sqlspec-spanner-core-py
  resource: repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py
  title: Spanner SQLSpec core helpers re-exporting farmhash_fingerprint64
- id: src-db-spanner-farmhash-py
  resource: repo:src/py/vertebra/db/adapters/spanner/farmhash.py
  title: Single FarmHash fingerprint64 implementation (farm_fingerprint64)
- id: src-extensions-sqlspec-proxy-py
  resource: repo:src/py/vertebra/extensions/sqlspec/proxy/_common.py
  title: Python implementation module (src/py/vertebra/extensions/sqlspec/proxy/_common.py)
- id: src-extensions-sqlspec-provider-py
  resource: repo:src/py/vertebra/extensions/sqlspec/provider/__init__.py
  title: SQLSpec host provider package (_common, _sync, _async, arrow, rpc) accepting only SQLSpec configs and drivers
- id: src-extensions-sqlspec-storage-py
  resource: repo:src/py/vertebra/extensions/sqlspec/storage.py
  title: Python implementation module (src/py/vertebra/extensions/sqlspec/storage.py)
- id: src-extensions-sqlspec-events-py
  resource: repo:src/py/vertebra/extensions/sqlspec/events.py
  title: Python implementation module (src/py/vertebra/extensions/sqlspec/events.py)
- id: src-extensions-alchemy-init-py
  resource: repo:src/py/vertebra/extensions/alchemy/__init__.py
  title: Python implementation module (src/py/vertebra/extensions/alchemy/__init__.py)
- id: src-cache-init-py
  resource: repo:src/py/vertebra/cache/__init__.py
  title: Framework-neutral cache store package (src/py/vertebra/cache/__init__.py)
- id: src-extensions-alchemy-cache-py
  resource: repo:src/py/vertebra/extensions/alchemy/cache.py
  title: Advanced Alchemy cache regions, serializers, and SchemaServiceMixin (src/py/vertebra/extensions/alchemy/cache.py)
- id: src-extensions-alchemy-plugin-py
  resource: repo:src/py/vertebra/extensions/alchemy/plugin.py
  title: Python implementation module (src/py/vertebra/extensions/alchemy/plugin.py)
- id: src-extensions-broker-transport-py
  resource: repo:src/py/vertebra/extensions/broker/transport.py
  title: Python implementation module (src/py/vertebra/extensions/broker/transport.py)
- id: src-extensions-broker-config-py
  resource: repo:src/py/vertebra/extensions/broker/_config.py
  title: BrokerConfig, BrokerMetrics, PoolMetrics, ChannelMessage, and StatementPlan structs
- id: src-extensions-broker-lease-py
  resource: repo:src/py/vertebra/extensions/broker/_lease.py
  title: SyncBrokerLeaseSource, AsyncBrokerLeaseSource, SyncConnectionLease, and AsyncConnectionLease
- id: src-extensions-broker-stream-py
  resource: repo:src/py/vertebra/extensions/broker/_stream.py
  title: SyncBrokerStream and AsyncBrokerStream DBRPC stream iterators
- id: src-extensions-alchemy-broker-py
  resource: repo:src/py/vertebra/extensions/alchemy/broker.py
  title: Python implementation module (src/py/vertebra/extensions/alchemy/broker.py)
- id: src-extensions-alchemy-storage-py
  resource: repo:src/py/vertebra/extensions/alchemy/storage.py
  title: Python implementation module (src/py/vertebra/extensions/alchemy/storage.py)
- id: src-extensions-sqlalchemy-dialects-py
  resource: repo:src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py
  title: Python implementation module (src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py)
- id: src-extensions-sqlalchemy-dialects-base-py
  resource: repo:src/py/vertebra/extensions/sqlalchemy/dialects/_base.py
  title: Shared SQLAlchemy 2.1 dialect mixins and disconnect checks (src/py/vertebra/extensions/sqlalchemy/dialects/_base.py)
- id: src-extensions-sqlalchemy-async-adapter-py
  resource: repo:src/py/vertebra/extensions/sqlalchemy/async_adapter.py
  title: AsyncAdapt_dbapi_* subclasses and AsyncSQLAlchemyDBAPI (src/py/vertebra/extensions/sqlalchemy/async_adapter.py)
- id: src-extensions-sqlalchemy-pool-py
  resource: repo:src/py/vertebra/extensions/sqlalchemy/pool.py
  title: Python implementation module (src/py/vertebra/extensions/sqlalchemy/pool.py)
- id: src-db-dbapi-init-py
  resource: repo:src/py/vertebra/db/dbapi/__init__.py
  title: Python implementation module (src/py/vertebra/db/dbapi/__init__.py)
- id: src-extensions-sqlalchemy-types-py
  resource: repo:src/py/vertebra/extensions/sqlalchemy/types.py
  title: Python implementation module (src/py/vertebra/extensions/sqlalchemy/types.py)
- id: src-extensions-sqlalchemy-alembic-py
  resource: repo:src/py/vertebra/extensions/sqlalchemy/alembic/__init__.py
  title: Python implementation module (src/py/vertebra/extensions/sqlalchemy/alembic/__init__.py)
- id: src-extensions-sqlalchemy-alembic-hooks-py
  resource: repo:src/py/vertebra/extensions/sqlalchemy/alembic/hooks.py
  title: Alembic 1.18+ column comparator and item rendering hooks (src/py/vertebra/extensions/sqlalchemy/alembic/hooks.py)
- id: src-extensions-sqlalchemy-alembic-impl-py
  resource: repo:src/py/vertebra/extensions/sqlalchemy/alembic/impl.py
  title: Alembic DefaultImpl subclasses and Spanner DDL batching (src/py/vertebra/extensions/sqlalchemy/alembic/impl.py)
- id: src-extensions-sqlalchemy-alembic-ops-py
  resource: repo:src/py/vertebra/extensions/sqlalchemy/alembic/ops.py
  title: Alembic MigrateOperation view and vector index operations (src/py/vertebra/extensions/sqlalchemy/alembic/ops.py)
- id: src-pyproject-toml
  resource: repo:pyproject.toml
  title: Python package metadata, dependencies, and tool configuration
- id: src-storage-arrow-codecs
  resource: repo:src/py/vertebra/storage/arrow.py
  title: Bounded PyArrow codec scheduling and native I/O adapters
---

# SQLSpec, Advanced Alchemy & SQLAlchemy Dialect Extensions

<!-- truth: start -->
- Across all 12 SQLSpec adapters and 12 SQLAlchemy dialect engines, SQLSpec and SQLAlchemy share the engine's native cursor as their execution seam; cached SQLSpec statements execute in one native call via `set_cached_statement_executor` with no Python row-coercion, SQL-scanning, or error-translation layer.
- `vertebra.extensions.sqlspec.SQLSpecPlugin` is the native Vertebra plugin (no module-level Litestar import within the `vertebra` package, and construction, a request, CLI registration, and shutdown succeed with Litestar blocked); it injects every driver and connection type held by one config by type and registers per-config replica session, replica connection, and opt-in routing session keys. `create_sqlspec_plugin(...)` returns it by default (`framework="vertebra"`), `framework="litestar"` returns the upstream Litestar plugin, and extra keyword options go to the selected constructor. The factory runs before any app exists, so it cannot detect the host; and Litestar's CLI finds the upstream plugin by exact type (`app.plugins.get(SQLSpecPlugin)`), so one object cannot serve both hosts [^src-extensions-sqlspec-native-py] [^src-native-sqlspec-import-closure-test].
- `create_sqlspec_plugin` and `create_alchemy_plugin` (plus FastAPI, Starlette, and Flask factories) return upstream plugin instances wired to `LeaseBroker` (`SyncBrokerPool` / `AsyncBrokerPool` for brokered configs, `NullPool` on direct `+vtb` URLs), `ObjectStoreBackend`, and `CacheConfig`.
- Twelve self-contained per-engine `sqlspec>=0.76.2` adapters (`vertebra.extensions.sqlspec.adapters.*`), `ProxySyncConfig` / `ProxyAsyncConfig` wrappers, and 48 self-contained SQLAlchemy 2.1 `+vertebra`/`+vtb` dialect entry points across 12 engines share pools through `DatabaseRegistry.default()` with zero monkeypatching and zero `vertebra-core`/`vertebra-server` wheel overlap.
- Each SQLSpec adapter isolates `core.py` helpers, pairs Sync/Async twins (configs, ADK stores, providers, drivers) over no-I/O shared bases, builds fresh drivers per `_typing.py` context with strict rollback/reset/release cleanup across all 12 engines (`driver/`), declares stores via `LazyStoreAttr`, and wires `lazy_exports` across all 14 SQLSpec `__init__.py` packages [^src-extensions-sqlspec-init-py] [^src-extensions-sqlspec-driver-py] [^src-extensions-sqlspec-adapters-py].
- Shared ADK session/memory/artifact/cloud cores, sync/async template bases, and missing-table decorators (`returns_when_table_missing` / `returns_when_table_missing_async`) live in `adk/`; engine `adapters/<engine>/adk/` packages supply SQL hooks and I/O twins, while Spanner keeps `get_session` and `append_event_and_update_state` explicit for its ReadWrite/ReadOnly split and select-before-write mutation sequence [^src-extensions-sqlspec-adk-py] [^src-extensions-sqlspec-spanner-adk-session-py].
- `SQLSpecSyncProvider` and `SQLSpecAsyncProvider` (`provider/`) accept only SQLSpec configs or driver adapters (`upstream=` and `register_pool()`, raising `TypeError` on factories or raw DB-API connections), share broker lease helpers in `leases.py` typed to `SyncBrokerLeaseSource`/`AsyncBrokerLeaseSource`, and pair with `ProxySyncDriver`/`ProxyAsyncDriver` (`stream_open`/`stream_fetch`/`stream_close` RPCs, `sqlspec.exceptions` error mapping) [^src-extensions-sqlspec-provider-py] [^src-extensions-sqlspec-leases-py].
- Spanner FarmHash lives in a single source (`vertebra.db.adapters.spanner.farmhash.farm_fingerprint64`), re-exported by `sqlspec.adapters.spanner.core` as `farmhash_fingerprint64` [^src-db-spanner-farmhash-py] [^src-extensions-sqlspec-spanner-core-py].
- `vertebra.cache` (`SyncCacheStore`, `AsyncCacheStore`) provides framework-neutral `bytes` caching across `memory://`, `shm://`, `valkey(s)://`, `redis(s)://`, and object-store URLs; `SyncCacheRegion` / `AsyncCacheRegion` implement Advanced Alchemy regions returning `NO_VALUE` on miss.
- `alchemy/broker.py` re-exports `SyncBrokerLeaseSource` / `AsyncBrokerLeaseSource` (defined in `vertebra.extensions.broker._lease` and re-exported by `vertebra.extensions.broker.transport`); `ObjectStoreBackend` preserves `content_type` and `metadata` across both SQLSpec and Advanced Alchemy [^src-extensions-sqlspec-storage-py] [^src-extensions-alchemy-storage-py].
- `execute(..., return_format="json_bytes")` returns `RawJsonResponse`. Use `"msgpack_bytes"` for `RawMsgPackResponse`. Native projections encode rows directly. Incompatible hooks and drivers use SQLSpec execution and then encode the result [^driver-wire][^raw-response].
- `json_decode_mode="raw"` keeps JSON fragments encoded. `select_raw_json_value()` returns one document, including JSON `null` for SQL `NULL`. A missing row raises SQLSpec’s `NotFoundError`. Typed `select`, `select_one` and `select_one_or_none` hydrate structs via vectorcall. The `Proxy*Driver` projection shares this path [^driver-wire][^sql-projection].
- At freeze time the route compiler determines which handlers need transaction status. `SQLSpecPlugin` adds teardown callbacks to the request’s `DIContext` when a session is acquired. Scopes own their cleanup independently [^plan-status][^sql-native][^scope-lifecycle].
- Shared `StatementConfig` builders select bind styles and caching. `ADKSQLDialect` renders engine-specific placeholders and pagination for the shared stores [^config-sql][^adk-dialect].
- Vertebra codecs serialize adapter values. Alchemy preserves typed cache values with `msgspec.msgpack.Ext`. The Arrow provider exposes a `memoryview` of the IPC buffer without copying it to Python bytes [^alchemy-cache][^sql-arrow].
<!-- truth: end -->

These packages integrate SQLSpec, Advanced Alchemy, SQLAlchemy 2.1, and Alembic without hard-importing optional dependencies at module load (using [`vertebra.utils.module_loader`](../../../../../src/py/vertebra/utils/module_loader.py)). Unit suites live under `src/py/tests/unit/extensions/` (`sqlspec/`, `sqlspec/adapters/`, `alchemy/`, and `sqlalchemy/`).

## 1. Plugins, Tier-1 Adapters & Tier-2 Broker Proxy

Use the native plugin for Vertebra applications. The Litestar integration uses the upstream SQLSpec plugin and its own dependency providers.

| Component | Source | Responsibility |
|---|---|---|
| `create_sqlspec_plugin` | `sqlspec/plugin.py` | Builds one `SQLSpec` container from the given configs, registers an optional `ObjectStoreBackend` under `storage_alias`, and returns the native `SQLSpecPlugin` for `framework="vertebra"` (default) or the upstream `sqlspec.extensions.litestar.SQLSpecPlugin` for `framework="litestar"`, passing extra keyword options (such as `pagination_cursor_secret`) to that constructor so unknown options raise `TypeError`. |
| [`SQLSpecPlugin`](../../../../../src/py/vertebra/extensions/sqlspec/native.py)[^src-extensions-sqlspec-native-py] | `sqlspec/native.py`, `sqlspec/cli.py` | Native `InitPlugin` + `CLIPlugin` mirroring `AlchemyPlugin`; see the native plugin notes below. |
| `create_alchemy_plugin` / `create_{fastapi,starlette,flask}_alchemy` | `alchemy/plugin.py`, `alchemy/__init__.py` | Returns upstream `SQLAlchemyPlugin` or `AdvancedAlchemy` with `storage_key` uniqueness validation and lazy exports (`ServiceGroup`, `FilterSet`, `RelationshipFilter`, `SchemaDumpConfig`). |
| `create_{sync,async}_alchemy_config` / `normalize_alchemy_url` | `alchemy/plugin.py` | Framework-aware PEP 695 helpers normalizing shorthand URLs to `+vtb`/`+vtb_async` and wiring `SyncBrokerPool`, `ObjectStoreBackend`, and `CacheConfig` without calling global `setup_cache_listeners()`. |
| [`SyncAdapterConfig` / `AsyncAdapterConfig`](../../../../../src/py/vertebra/extensions/sqlspec/driver/__init__.py)[^src-extensions-sqlspec-driver-py] & [`adapters/`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/__init__.py)[^src-extensions-sqlspec-adapters-py] | `sqlspec/driver/`, `sqlspec/adapters/<engine>/` | **Tier-1 native adapters (`sqlspec>=0.76.2`, 12 engines)**: `driver/` (`base.py`, `config.py`, `contexts.py`) provides 4-arg engine configs (`adapter_name = "vertebra_<engine>"`), drivers, `LazyStoreAttr` store descriptors, and generic contexts; per-engine packages (`postgres`, `sqlite`, `mysql`, `oracle`, `mssql`, `duckdb`, `bigquery`, `spanner`, `db2`, `sybase`, `databricks`, `datafusion`) ship `adk/`, data dictionaries, events, [`reconcile.py`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/postgres/reconcile.py)[^src-extensions-sqlspec-postgres-reconcile-py], `replicas=` (except embedded DataFusion), routing sessions, and streaming `select_to_storage`. |
| Session & Connection Contexts | [`adapters/<engine>/_typing.py`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/postgres/_typing.py)[^src-extensions-sqlspec-postgres-typing-py], `sqlspec/driver/contexts.py` | `TypedDict` parameter schemas plus generic sync/async session and connection contexts. Entering acquires a lease and creates a fresh driver; exiting closes streams, rolls back open transactions, optionally resets session state (`reset_session_on_release`), and releases the lease with strict cleanup across all 12 engines (every rollback, reset, or release failure propagates via `_record_exit_exception` while keeping any primary body exception first). |
| [`Proxy*Config`](../../../../../src/py/vertebra/extensions/sqlspec/plugin.py)[^src-extensions-sqlspec-plugin-py], [`Proxy*Driver`](../../../../../src/py/vertebra/extensions/sqlspec/proxy/_common.py)[^src-extensions-sqlspec-proxy-py], [`SQLSpec*Provider`](../../../../../src/py/vertebra/extensions/sqlspec/provider/__init__.py)[^src-extensions-sqlspec-provider-py], [`leases.py`](../../../../../src/py/vertebra/extensions/sqlspec/leases.py)[^src-extensions-sqlspec-leases-py] | `sqlspec/{plugin,leases}.py`, `sqlspec/proxy/`, `sqlspec/provider/` | **Tier-2 universal SHM broker proxy**: `provider/` (`_common.py`, `_sync.py`, `_async.py`, `arrow.py`, `rpc.py`) accepts only SQLSpec configs or driver adapters (`upstream=` and `register_pool()`, rejecting factories and raw DB-API connections with `TypeError`), shares `leases.py` lease helpers typed to `SyncBrokerLeaseSource`/`AsyncBrokerLeaseSource` with `proxy/`, maps remote errors to `sqlspec.exceptions`, and streams chunks via `stream_open`/`stream_fetch`/`stream_close` RPCs. |
| [`ChangeFeed*EventBackend`](../../../../../src/py/vertebra/extensions/sqlspec/events.py)[^src-extensions-sqlspec-events-py] | `sqlspec/events.py` | Bridges SQLSpec transactions to Vertebra CDC `ChangeFeed` with durable checkpoints and `> 8,000` B payload spillover. |

### Adapter Internals

- **Single Native Cursor Seam**: SQLSpec (`with_cursor`) and SQLAlchemy (`SyncDBAPIConnection.cursor` / `AsyncDBAPIConnection.cursor`) both execute directly on the engine's native cursor.
- **Cached-Statement Executor**: `BaseSyncDriver` and `BaseAsyncDriver` register `_run_cached_statement` via `set_cached_statement_executor(..., owner=self._cache_hit_owner())` at construction [^src-extensions-sqlspec-driver-py]. SQLite and DuckDB (without dynamic secrets) bind client `fetch_rows`/`execute_dml` directly; network engines bind driver `execute_with_description`/`execute_dml`. `_run_cached_statement` executes once, builds `SQLResult.create_cached_select` or `DMLResult`, and chains native errors via `_map_exception`.
- **No-I/O Shared-Base Rule for Sync/Async Twins**: Sync and async twin pairs across adapter configs (`_<Engine>ConfigMixin` over `_AdapterLifecycleMixin`), ADK stores (`_ADK*StoreCore` / `_CloudADKArtifactStoreCore`), providers (`_BaseSQLSpecProvider`), and drivers isolate pure no-I/O logic in a shared base while sync and async subclasses carry only I/O methods.
- **ADK Template Architecture, Data Dictionaries & Events**: [`sqlspec/adk/`](../../../../../src/py/vertebra/extensions/sqlspec/adk/__init__.py)[^src-extensions-sqlspec-adk-py] (`_common.py`, `session.py`, `memory.py`, `artifact.py`) holds shared session/memory/artifact/cloud cores, sync/async template bases (`AdapterSyncADK*`, `AdapterAsyncADK*`, `CloudSyncADKArtifactStore`, `CloudAsyncADKArtifactStore`), and missing-table decorators (`returns_when_table_missing`, `returns_when_table_missing_async`), subclassing upstream SQLSpec ADK bases via `ensure_module(..., package="google-adk", extra="adk")` with zero fallback stores. Engine `adapters/<engine>/adk/` packages (`_common.py`, `session.py`, `memory.py`, `artifact.py`) supply SQL hooks and I/O twins; Spanner keeps `get_session` and `append_event_and_update_state` explicit in [`adapters/spanner/adk/session.py`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py)[^src-extensions-sqlspec-spanner-adk-session-py] for its ReadWrite/ReadOnly split and select-before-write mutation sequence. Nine adapters (`postgres`, `sqlite`, `mysql`, `oracle`, `mssql`, `duckdb`, `bigquery`, `spanner`, `db2`) subclass upstream sync/async dialect dictionaries, while `SybaseSyncDataDictionary` and `DatabricksSyncDataDictionary` subclass upstream sync bases and `SybaseAsyncDataDictionary`, `DatabricksAsyncDataDictionary`, and `DataFusionSyncDataDictionary`/`DataFusionAsyncDataDictionary` subclass `SyncDataDictionaryBase`/`AsyncDataDictionaryBase` directly (Oracle adds 26ai Duality View helpers; BigQuery adds `get_partitions`; Postgres and Oracle ship native event backends). [`DataFusionSyncConfig` / `DataFusionAsyncConfig`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/datafusion/config.py)[^src-extensions-sqlspec-datafusion-config-py] and [`DataFusionSyncDriver` / `DataFusionAsyncDriver`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/datafusion/driver.py)[^src-extensions-sqlspec-datafusion-driver-py] run in-process with `dialect="datafusion"`, `"postgres"` SQLGlot AST parsing, `ParameterStyle.NUMERIC`, and `supports_transactions=False`.
- **Lazy Exports & Single FarmHash Source**: All 14 SQLSpec `__init__.py` packages (`sqlspec/__init__.py`, `sqlspec/adapters/__init__.py`, and all 12 `sqlspec/adapters/<engine>/__init__.py`) bind `__getattr__` / `__dir__` via `lazy_exports` so optional engine and store symbols stay lazy while preserving root and engine exports [^src-extensions-sqlspec-init-py] [^src-extensions-sqlspec-adapters-py]. Spanner FarmHash lives solely in [`vertebra.db.adapters.spanner.farmhash`](../../../../../src/py/vertebra/db/adapters/spanner/farmhash.py)[^src-db-spanner-farmhash-py] (`farm_fingerprint64`) and is re-exported by [`sqlspec/adapters/spanner/core.py`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py)[^src-extensions-sqlspec-spanner-core-py] as `farmhash_fingerprint64`.
- **Tenant Predicates & Pooling**: `apply_tenant_predicate` raises `NotSupportedError` by default. Postgres compiles `set_config($1, $2, $3)` over `vertebra._postgres`, Oracle runs `OracleCore.build_session_context_sql` over `vertebra._oracle` [^src-oracle-driver-py], and BigQuery/Spanner reject tenant predicates in constructors. Shared pools resolve via `DatabaseRegistry.default()`; brokered Alchemy configs use `SyncBrokerPool` / `AsyncBrokerPool`, while direct `+vtb` URLs with `?shm_broker=true` default to `NullPool`.

### Native `SQLSpecPlugin`

[`SQLSpecPlugin`](../../../../../src/py/vertebra/extensions/sqlspec/native.py)[^src-extensions-sqlspec-native-py] accepts a `SQLSpec` container, one config, or a sequence of sync, async, or no-pool SQLSpec configs, and never imports `sqlspec.extensions.litestar`.

- **Per-config settings**: each config reads `extension_config["litestar"]` and then `extension_config["vertebra"]`, with `vertebra` keys overriding. Dependency keys default to `db_session` / `db_connection` (or `<bind_key>_session` / `<bind_key>_connection`). `replica_session_key` and `replica_connection_key` default to `db_replica_session` / `db_replica_connection` for the default binding and `<session_key>_replica` / `<connection_key>_replica` otherwise, matching the upstream Litestar plugin; `routing_session_key` defaults to `None`. Every key a DI-enabled config registers (session, connection, pool, replica, and routing) must be unique within and across configs, checked in `__init__`, so a `bind_key` or `session_key` that produces another config's derived key (for example `bind_key="db_replica"` beside a default config, both yielding `db_replica_session`) is rejected. A `disable_di` config registers no DI keys; only its `pool_key` counts, and only when it manages its pool. `commit_mode` is `manual`, `autocommit` (default), or `autocommit_include_redirect`; configs without transaction support accept only `manual`.
- App startup registers the SQLSpec container and managed pools. Shutdown closes managed pools. Unique driver types resolve by type. Shared types select the default binding and other bindings resolve by name.
- Session teardowns run in reverse checkout order. Replica sessions exit their context. A guard or handler failure rolls back a transactional session even if an exception handler returns success [^sql-native].
- The transaction policy uses the handler status before response middleware, serialization or streaming. Signed redirects and ranges with known metadata contribute their effective status. Later errors cannot reverse a commit.
- **Litestar isolation**: `test_native_sqlspec_import_closure_has_no_litestar_modules` walks module-level imports, module-level dynamic loader calls (`import_optional`, `ensure_module`, `import_string`, `import_module`, `__import__`), and the dict passed to each package's `lazy_exports(...)` from `native.py` and `cli.py` through the `vertebra` package, including the bodies of module-level `if`, `try`, `with`, `for`, `while`, and `match` statements. It approximates the `vertebra` modules a real import loads and does not inspect third-party modules such as `sqlspec`. An in-process test blocks every `litestar` and `sqlspec.extensions.litestar` `sys.modules` key, including cached submodules, then boots, serves, registers the CLI, and shuts down [^src-native-sqlspec-import-closure-test].

## 2. Connection Broker (`extensions/broker/`, `alchemy/broker.py`, `sqlalchemy/pool.py`)

| Symbol | Responsibility |
|---|---|
| [`BrokerConfig`](../../../../../src/py/vertebra/extensions/broker/_config.py)[^src-extensions-broker-config-py], `BrokerMetrics`, `ChannelMessage` | Pool/TTL config (`acquire_timeout_ms`, `lease_ttl_ms`), metrics counters, and array-like pub/sub frame defined in `_config.py` and re-exported by `transport.py` and [`alchemy/broker.py`](../../../../../src/py/vertebra/extensions/alchemy/broker.py)[^src-extensions-alchemy-broker-py]. |
| [`SyncBrokerLeaseSource` / `AsyncBrokerLeaseSource`](../../../../../src/py/vertebra/extensions/broker/_lease.py)[^src-extensions-broker-lease-py] & `*SessionBroker` | Defined in `_lease.py` (re-exported by `transport.py` and `alchemy/broker.py`); manage `acquire`/`release`/`in_use` with `_active_leases` tracking (`AsyncSessionBroker` rejects sync SQLAlchemy pool hooks with `InterfaceError`). |
| `SyncConnectionLease` / `AsyncConnectionLease` | TTL-bound context managers (`_lease.py`); set `_released = True` only after native release succeeds (`AsyncConnectionLease.release_sync()` calls `_transport._release_impl` synchronously and raises `LeaseQuarantinedError` on quarantined leases). |
| [`SyncBrokerTransport` / `AsyncBrokerTransport`](../../../../../src/py/vertebra/extensions/broker/transport.py)[^src-extensions-broker-transport-py] & [`AsyncBrokerStream`](../../../../../src/py/vertebra/extensions/broker/_stream.py)[^src-extensions-broker-stream-py] | Attach to `LeaseBroker`, `StatementCache`, and `ShmChannelSlot` via named SHM or UDS `SCM_RIGHTS`. `AsyncBrokerTransport` has no `*_sync` methods, coordinates contended `acquire()` via per-loop FIFO local handoff and a single `LeaseBroker.wait_for_wake_async()` watcher (using `SyncPool.default()` only for DBRPC/reclaim), and streams DBRPC frames via `AsyncBrokerStream`. |
| `BrokerPlugin` / `BrokerHost` / `SyncBrokerPool` | Installs broker state/metrics, tracks disposal failures in `ShutdownReport`, and backs SQLAlchemy pooling (`SyncBrokerPool` / `AsyncBrokerPool` / `broker_creator` require typed broker protocol inputs, raising `TypeError` on non-conforming duck-typed brokers, with `reset_on_return` and `?broker=true` routing). |

## 3. Object-Storage & Caching Adapters

- **Framework-Neutral Cache (`vertebra.cache`)**: [`SyncCacheStore` / `AsyncCacheStore` / `CacheStats`](../../../../../src/py/vertebra/cache/__init__.py)[^src-cache-init-py] store raw `bytes` across `memory://`, `shm://`, `valkey(s)://`, `redis(s)://`, and object-store URLs (`VTBSTORE\x01`) with no ORM imports, backed internally by `keys.py`, `_memory.py`, and `backends.py`. Keys over 128 bytes hash with `blake2b`; `shm://` stores values up to `856 B` inline and up to `max_value_bytes` (default `64 KiB`, `4 MiB` overflow ring arena) before evicting stale L1 entries.
- **Advanced Alchemy Cache & Zero-Copy Projection**: [`SyncCacheRegion` / `AsyncCacheRegion`](../../../../../src/py/vertebra/extensions/alchemy/cache.py)[^src-extensions-alchemy-cache-py] wrap `vertebra.cache`, returning `NO_VALUE` on miss. `create_cache_config(...)` pairs upstream `CacheManager` with `msgspec_model_serializer` and `msgspec_model_deserializer`. `msgspec_model_serializer` caches non-sentinel `mapper.column_attrs` keys per mapped class under a bounded copy-on-write lock and skips keys in `_sa_instance_state.unloaded` using `state.dict` directly. `SchemaServiceMixin.to_schema` excludes single `Row` values from batch detection and guards C-API vectorcall with `can_vectorcall_hydrate_schema`. It batch-projects `Sequence[Row]` and `Sequence[RowMapping]` via `plan.hydrate_rows`, validates `pydantic.BaseModel` batches via cached `TypeAdapter(list[T])`, and delegates `@pydantic.dataclasses.dataclass` non-dict inputs to `ResultConverter.to_schema`.
- **Advanced Alchemy Storage**: [`ObjectStoreBackend`](../../../../../src/py/vertebra/extensions/alchemy/storage.py)[^src-extensions-alchemy-storage-py] subclasses `advanced_alchemy.types.file_object.StorageBackend`, forwarding `content_type` and `metadata`. `register_storage_backend` registers concrete instances in `StorageRegistry`, rejecting conflicting keys or key-only registration [^src-extensions-alchemy-plugin-py].
- **SQLSpec Storage & Arrow Codecs**: [`ObjectStoreBackend`](../../../../../src/py/vertebra/extensions/sqlspec/storage.py)[^src-extensions-sqlspec-storage-py] implements `ObjectStoreProtocol` (`supports_direct_arrow_write` for `parquet`, `arrow`, `ipc`, `feather`, `csv`) and delegates `register_storage_alias` to `StorageRegistry.register_alias`. `read_arrow_*` returns complete Tables, `write_arrow_*` / `write_arrow_cursor_*` return `None` while keeping PyArrow work in `SyncPool` and async I/O on the caller loop, Parquet batch readers default to `pre_buffer=False`, and SQLSpec writers preserve PyArrow's unspecified compression default [^src-storage-arrow-codecs].

## 4. `+vtb` Dialects, Types & Alembic (`sqlalchemy/`)

| Component | Responsibility |
|---|---|
| `DIALECT_SCHEMES` / `ALL_DIALECT_SCHEMES` | Registers 48 sync/async entry points across 12 engines (`postgresql`, `oracle`, `mysql`, `sqlite`, `mssql`, `duckdb`, `bigquery`, `spanner`, `spangres`, `db2`, `sybase`, `databricks`) using `+{vertebra,vtb,vertebra_async,vtb_async}`. |
| Dialects ([`dialects/`](../../../../../src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py)[^src-extensions-sqlalchemy-dialects-py], [`_base.py`](../../../../../src/py/vertebra/extensions/sqlalchemy/dialects/_base.py)[^src-extensions-sqlalchemy-dialects-base-py], [`pool.py`](../../../../../src/py/vertebra/extensions/sqlalchemy/pool.py)[^src-extensions-sqlalchemy-pool-py]) | Self-contained SQLAlchemy 2.1 dialects across all 12 engines with zero third-party dialect packages (`postgresql`, `mysql`, `sqlite`, `oracle`, `mssql`, `duckdb`, and `spangres` subclass built-in SQLAlchemy 2.1 dialects with `Spangres` setting `supports_twophase = False`; `bigquery`, `spanner`, `db2`, `sybase`, and `databricks` subclass `DefaultDialect` with self-contained compilers, preparers, and reflection). Mixins handle `is_disconnect` (SQLSTATE, MySQL/Oracle/MSSQL/Sybase/gRPC codes) and pool selection (`NullPool` for `?shm_broker=true` or BigQuery/Spanner/Databricks, `SyncBrokerPool` for `?broker=true`, `StaticPool` for in-memory SQLite, `QueuePool` otherwise). SQLite `+vtb` / `+vtb_async` dialects default `max_readers=0` per SQLAlchemy pool slot (extracting and stripping case-insensitive `?max_readers=` URL query overrides) and skip implicit `BEGIN IMMEDIATE` on read-only `lazy_begin` queries. |
| Async DB-API Adapter ([`async_adapter.py`](../../../../../src/py/vertebra/extensions/sqlalchemy/async_adapter.py)[^src-extensions-sqlalchemy-async-adapter-py]) | `AsyncSQLAlchemyDBAPI`, `SQLAlchemyAsyncConnection`, `SQLAlchemyAsyncCursor` (`_aenter_cursor` returns the native async cursor without `__aenter__`), and `SQLAlchemyAsyncStreamingCursor` (`server_side = True`, streaming directly from `self._cursor`). `SQLAlchemyAsyncCursor` replaces `collections.deque` with O(1) indexed `_rows_list`/`_row_idx` buffering (zero-copy `fetchall` from index `0` and immediate buffer release on exhaustion) while exposing `setinputsizes`, `var()`, `nextset()`, and `async_creator_fn`. |
| Standalone PEP 249 (`vertebra.db.dbapi`[^src-db-dbapi-init-py]) | `SyncDBAPIConnection` / `AsyncDBAPIConnection` bind directly to the driver's native cursor factory, validate `connect_args` allowlists, take ownership of and close caller-supplied `driver=` instances (while `share_pool=True` preserves shared registry drivers), re-export `vertebra._vertebra` exceptions without translation, and run without SQLAlchemy imports. |
| Column Types ([`types.py`](../../../../../src/py/vertebra/extensions/sqlalchemy/types.py)[^src-extensions-sqlalchemy-types-py]) | `Vector`, dialect vector types (`PgVector`, `HalfVector`, `SparseVector`, `OracleVector`, `SpannerVector`), `BigQueryGeography` with `_VectorDistance` distance operators, and `StructuredJSON` (`JSONB` on PG/SQLite, `NVARCHAR(MAX)` on MSSQL, `JSON` on Oracle/others). |
| Alembic ([`alembic/`](../../../../../src/py/vertebra/extensions/sqlalchemy/alembic/__init__.py)[^src-extensions-sqlalchemy-alembic-py], [`impl.py`](../../../../../src/py/vertebra/extensions/sqlalchemy/alembic/impl.py)[^src-extensions-sqlalchemy-alembic-impl-py], [`hooks.py`](../../../../../src/py/vertebra/extensions/sqlalchemy/alembic/hooks.py)[^src-extensions-sqlalchemy-alembic-hooks-py], [`ops.py`](../../../../../src/py/vertebra/extensions/sqlalchemy/alembic/ops.py)[^src-extensions-sqlalchemy-alembic-ops-py]) | Registers 7 custom `DefaultImpl` subclasses (`DuckDBAlembicImpl`, `BigQueryAlembicImpl`, `SpannerAlembicImpl`, `SpangresAlembicImpl`, `DB2AlembicImpl`, `SybaseAlembicImpl`, and `DatabricksAlembicImpl`; `transactional_ddl = False` on BigQuery, Spanner, Spangres, and Databricks, with online DDL batching via `update_ddl` on Spanner/Spangres), autogenerate comparators/renderers for `Vector`/`StructuredJSON`, and reversible `CreateViewOp` / `DropViewOp` / `CreateVectorIndexOp` / `DropVectorIndexOp` operations. |

Provenance sources: [^src-extensions-sqlspec-init-py], [^src-extensions-sqlspec-plugin-py], [^src-extensions-sqlspec-provider-py], [^src-extensions-alchemy-init-py], [^src-extensions-alchemy-plugin-py], [^src-pyproject-toml].

[^src-extensions-sqlspec-init-py]: `src/py/vertebra/extensions/sqlspec/__init__.py` — Python implementation module (src/py/vertebra/extensions/sqlspec/__init__.py).
[^src-extensions-sqlspec-native-py]: `src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin` — Native Vertebra `SQLSpecPlugin` (`InitPlugin`, `CLIPlugin`) without a Litestar dependency.
[^src-native-sqlspec-import-closure-test]: `src/py/tests/unit/extensions/test_import_boundaries.py::test_native_sqlspec_import_closure_has_no_litestar_modules` — Static import-closure gate proving the native SQLSpec plugin and CLI load no Litestar module.
[^src-extensions-sqlspec-plugin-py]: `src/py/vertebra/extensions/sqlspec/plugin.py` — Python implementation module (src/py/vertebra/extensions/sqlspec/plugin.py).
[^src-extensions-sqlspec-driver-py]: `src/py/vertebra/extensions/sqlspec/driver/__init__.py` — Shared SQLSpec `driver` package (`SyncAdapterConfig`, `AsyncAdapterConfig`, `BaseSyncDriver`, `BaseAsyncDriver`, and strict connection/session contexts).
[^src-extensions-sqlspec-adk-py]: `src/py/vertebra/extensions/sqlspec/adk/__init__.py` — Shared ADK template bases (`_common`, `session`, `memory`, `artifact`) and missing-table decorators.
[^src-extensions-sqlspec-leases-py]: `src/py/vertebra/extensions/sqlspec/leases.py` — Shared SQLSpec broker lease helpers typed to `SyncBrokerLeaseSource` and `AsyncBrokerLeaseSource`.
[^src-extensions-sqlspec-adapters-py]: `src/py/vertebra/extensions/sqlspec/adapters/__init__.py` — Per-engine SQLSpec 0.76.2+ adapter packages (`postgres`, `sqlite`, `mysql`, `oracle`, `mssql`, `duckdb`, `bigquery`, `spanner`, `db2`, `sybase`, `databricks`, `datafusion`).
[^src-extensions-sqlspec-datafusion-config-py]: `src/py/vertebra/extensions/sqlspec/adapters/datafusion/config.py` — `DataFusionSyncConfig` and `DataFusionAsyncConfig` in-process SQLSpec adapter configurations.
[^src-extensions-sqlspec-datafusion-driver-py]: `src/py/vertebra/extensions/sqlspec/adapters/datafusion/driver.py` — `DataFusionSyncDriver` and `DataFusionAsyncDriver` adapters over `DataFusionEngine`.
[^src-extensions-sqlspec-postgres-typing-py]: `src/py/vertebra/extensions/sqlspec/adapters/postgres/_typing.py` — Per-session and connection contexts plus `TypedDict` schemas across adapter packages.
[^src-extensions-sqlspec-postgres-reconcile-py]: `src/py/vertebra/extensions/sqlspec/adapters/postgres/reconcile.py` — Per-adapter extension schema reconcilers (`reconcile.py`).
[^src-extensions-sqlspec-spanner-adk-session-py]: `src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py` — Spanner ADK session store with explicit ReadWrite/ReadOnly split and select-before-write mutations.
[^src-extensions-sqlspec-spanner-core-py]: `src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py` — Spanner SQLSpec core helpers re-exporting `farmhash_fingerprint64`.
[^src-db-spanner-farmhash-py]: `src/py/vertebra/db/adapters/spanner/farmhash.py` — Single FarmHash fingerprint64 implementation (`farm_fingerprint64`).
[^src-extensions-sqlspec-proxy-py]: `src/py/vertebra/extensions/sqlspec/proxy/_common.py` — Python implementation module (src/py/vertebra/extensions/sqlspec/proxy/_common.py).
[^src-extensions-sqlspec-provider-py]: `src/py/vertebra/extensions/sqlspec/provider/__init__.py` — SQLSpec host provider package (`_common`, `_sync`, `_async`, `arrow`, `rpc`) accepting only SQLSpec configs and drivers.
[^src-extensions-sqlspec-storage-py]: `src/py/vertebra/extensions/sqlspec/storage.py` — Python implementation module (src/py/vertebra/extensions/sqlspec/storage.py).
[^src-extensions-sqlspec-events-py]: `src/py/vertebra/extensions/sqlspec/events.py` — Python implementation module (src/py/vertebra/extensions/sqlspec/events.py).
[^src-extensions-alchemy-init-py]: `src/py/vertebra/extensions/alchemy/__init__.py` — Python implementation module (src/py/vertebra/extensions/alchemy/__init__.py).
[^src-cache-init-py]: `src/py/vertebra/cache/__init__.py` — Framework-neutral cache store package (`SyncCacheStore`, `AsyncCacheStore`, `CacheStats`).
[^src-extensions-alchemy-cache-py]: `src/py/vertebra/extensions/alchemy/cache.py` — Advanced Alchemy cache regions, serializers, and `SchemaServiceMixin`.
[^src-extensions-alchemy-plugin-py]: `src/py/vertebra/extensions/alchemy/plugin.py` — Python implementation module (src/py/vertebra/extensions/alchemy/plugin.py).
[^src-extensions-broker-transport-py]: `src/py/vertebra/extensions/broker/transport.py` — Python implementation module (src/py/vertebra/extensions/broker/transport.py).
[^src-extensions-broker-config-py]: `src/py/vertebra/extensions/broker/_config.py` — `BrokerConfig`, `BrokerMetrics`, `PoolMetrics`, `ChannelMessage`, and `StatementPlan` structs.
[^src-extensions-broker-lease-py]: `src/py/vertebra/extensions/broker/_lease.py` — `SyncBrokerLeaseSource`, `AsyncBrokerLeaseSource`, `SyncConnectionLease`, and `AsyncConnectionLease`.
[^src-extensions-broker-stream-py]: `src/py/vertebra/extensions/broker/_stream.py` — `SyncBrokerStream` and `AsyncBrokerStream` DBRPC stream iterators.
[^src-extensions-alchemy-broker-py]: `src/py/vertebra/extensions/alchemy/broker.py` — Python implementation module (src/py/vertebra/extensions/alchemy/broker.py).
[^src-extensions-alchemy-storage-py]: `src/py/vertebra/extensions/alchemy/storage.py` — Python implementation module (src/py/vertebra/extensions/alchemy/storage.py).
[^src-extensions-sqlalchemy-dialects-py]: `src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py` — Per-engine SQLAlchemy 2.1 sync and async dialects.
[^src-extensions-sqlalchemy-dialects-base-py]: `src/py/vertebra/extensions/sqlalchemy/dialects/_base.py` — Shared SQLAlchemy 2.1 dialect mixins and disconnect checks.
[^src-extensions-sqlalchemy-async-adapter-py]: `src/py/vertebra/extensions/sqlalchemy/async_adapter.py` — `AsyncAdapt_dbapi_*` subclasses and `AsyncSQLAlchemyDBAPI`.
[^src-extensions-sqlalchemy-pool-py]: `src/py/vertebra/extensions/sqlalchemy/pool.py` — `SyncBrokerPool`, `AsyncBrokerPool`, and `broker_creator`.
[^src-db-dbapi-init-py]: `src/py/vertebra/db/dbapi/__init__.py` — Standalone PEP 249 DB-API 2.0 interfaces and typed SQL driver protocols.
[^src-extensions-sqlalchemy-types-py]: `src/py/vertebra/extensions/sqlalchemy/types.py` — `Vector`, dialect vector types, `_VectorDistance`, and `StructuredJSON`.
[^src-extensions-sqlalchemy-alembic-py]: `src/py/vertebra/extensions/sqlalchemy/alembic/__init__.py` — Alembic `DefaultImpl` subclasses, custom DDL ops, and autogenerate hooks.
[^src-extensions-sqlalchemy-alembic-hooks-py]: `src/py/vertebra/extensions/sqlalchemy/alembic/hooks.py` — Alembic 1.18+ column comparator and item rendering hooks.
[^src-extensions-sqlalchemy-alembic-impl-py]: `src/py/vertebra/extensions/sqlalchemy/alembic/impl.py` — `DuckDBAlembicImpl`, `BigQueryAlembicImpl`, `SpannerAlembicImpl`, `SpangresAlembicImpl`, `DB2AlembicImpl`, `SybaseAlembicImpl`, and `DatabricksAlembicImpl`.
[^src-extensions-sqlalchemy-alembic-ops-py]: `src/py/vertebra/extensions/sqlalchemy/alembic/ops.py` — `MigrateOperation` view and vector index DDL operations.
[^src-pyproject-toml]: `pyproject.toml` — Python package metadata, dependencies, and tool configuration.
[^src-storage-arrow-codecs]: `src/py/vertebra/storage/arrow.py` — Bounded codecs, format options, and resource ownership.
[^src-oracle-driver-py]: `src/py/vertebra/db/adapters/oracle/driver.py::SyncOracleDriver` — Oracle drivers over the standalone `vertebra._oracle` module.
[^adk-dialect]: `src/py/vertebra/extensions/sqlspec/adk/_common.py::ADKSQLDialect` — ADK SQL binding and pagination.
[^config-sql]: `src/py/vertebra/extensions/sqlspec/statement.py::native_statement_config` — Shared statement configuration.
[^sql-projection]: `src/py/vertebra/extensions/sqlspec/proxy/_common.py::_Projection` — Broker result projection.
[^sql-arrow]: `src/py/vertebra/extensions/sqlspec/provider/arrow.py` — Arrow IPC handoff.
[^alchemy-cache]: `src/py/vertebra/extensions/alchemy/cache.py` — Tagged cache values.
[^driver-wire]: `src/py/vertebra/extensions/sqlspec/driver/base.py::BaseSyncDriver` — Sync and async SQLSpec projections.
[^raw-response]: `src/rs/vertebra-py/src/response.rs::RawJsonResponse` — Immutable JSON and MessagePack response buffers.
[^plan-status]: `src/py/vertebra/server/dispatch/handlers.py::_route_captures_response_status` — Route status capture at compilation.
[^sql-native]: `src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin` — Session acquisition, commit policy and teardown.
[^scope-lifecycle]: `src/py/vertebra/framework/di/_context.py::DIContext` — Request-scoped cleanup and error handling.
