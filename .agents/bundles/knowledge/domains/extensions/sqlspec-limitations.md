---
type: Knowledge
title: SQLSpec Adapter, Proxy & Store Limitations
description: Operational boundaries for SQLSpec 0.77.0+ cached statement executor registration, nested schema mapping, shared dialect data dictionary bases, native Oracle sessionless hooks, session reset semantics, custom storage backend/instance aliases, and TxEventQ acknowledgment.
status: stable
tags:
  - domains
  - extensions
  - sqlspec
  - oracle
  - storage
  - limitations
generated:
  by: flow/0.30.1
  at: "2026-11-17T06:55:00Z"
x-last_reviewed_commit: cd553e2a
verified:
  - by: agent:executor
    at: "2026-12-20T20:55:00Z"
    commit: "712f80c60"
  - by: agent:executor
    at: "2026-12-19T18:45:00Z"
    commit: "48cc1425"
  - by: agent:bb-executor
    at: "2026-12-17T23:15:00Z"
    commit: cd553e2a
  - by: agent:bb-executor
    at: "2026-12-17T06:00:00Z"
    commit: 5adf4c459
  - by: agent:flow-executor
    at: "2026-12-13T17:03:29Z"
    commit: e74575a5
  - by: agent:flow-executor
    at: "2026-12-13T16:48:28Z"
    commit: d64def3b
  - by: agent:flow-executor
    at: "2026-12-13T16:35:13Z"
    commit: 58b4975c
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 30416beb
  - by: agent:coordinator
    at: "2026-12-08T02:15:00Z"
    commit: 8be11953
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-executor
    at: "2026-11-22T01:02:00Z"
    commit: 9077dd3e
  - by: agent:bb-executor
    at: "2026-11-21T01:17:00Z"
    commit: 06e99fbf
  - by: agent:flow-executor
    at: "2026-11-18T14:25:00Z"
    commit: 7ae5ae50
sources:
  - id: sqlspec-fix
    resource: https://github.com/litestar-org/sqlspec/commit/2181f9a6f9e4dd54cdfaa2195c8c4ac862531ad5
    title: Runtime aliases and compiled wheel probes
  - id: async-throw
    resource: https://github.com/litestar-org/sqlspec/issues/1021
    title: Compiled async exception propagation
  - id: alias-runtime
    resource: https://github.com/litestar-org/sqlspec/issues/1020
    title: SQLSpec runtime parameter unions
  - id: plan-status
    resource: repo:src/py/vertebra/server/dispatch/handlers.py::_route_captures_response_status
    title: Route status capture at compilation
  - id: sql-native
    resource: repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin
    title: Session acquisition, commit policy and teardown
  - id: scope-lifecycle
    resource: repo:src/py/vertebra/di/_context.py::DIContext
    title: Request-scoped cleanup and error handling
  - id: duck-reuse
    resource: repo:src/rs/vertebra-duckdb/src/exec.rs::prepare_cached
    title: DuckDB cached statements
  - id: duck-options
    resource: repo:src/py/vertebra/db/adapters/duckdb/config.py
    title: DuckDB extension and statement-cache defaults
  - id: sql-storage
    resource: repo:src/py/vertebra/extensions/sqlspec/storage.py::_qualify
    title: Storage key normalization
  - id: src-sqlspec-driver
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/base.py
    title: BaseSyncDriver and BaseAsyncDriver native cursor dispatch and statement config pass-through
  - id: src-pyproject
    resource: repo:pyproject.toml
    title: SQLSpec >=0.77.0 PyPI dependency floor without upstream git pins
  - id: src-sqlspec-mysql-dict
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/mysql/driver.py::MySQLSyncDataDictionary
    title: MySQL data dictionary subclassing upstream sqlspec.data_dictionary.dialects.mysql.dictionary
  - id: src-sqlspec-pg-dict
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/postgres/driver.py::PostgresSyncDataDictionary
    title: PostgreSQL data dictionary subclassing upstream sqlspec.data_dictionary.dialects.postgres.dictionary
  - id: src-sqlspec-oracle-driver
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py
    title: Oracle SQLSpec driver sessionless transaction and priority hooks
  - id: src-sqlspec-oracle-core
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/oracle/core.py::apply_oracle_transaction_priority
    title: Synchronous apply_oracle_transaction_priority helper
  - id: src-oracle-native-driver
    resource: repo:src/py/vertebra/db/adapters/oracle/driver.py::AsyncOracleDriver.set_transaction_priority
    title: Async native Oracle driver set_transaction_priority coroutine
  - id: src-sqlspec-oracle-events
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py
    title: Oracle AQ and TxEventQ dequeue-commit and nack republish behavior
  - id: src-sqlspec-bigquery-typing
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py
    title: BigQuery reset_session_on_release and stateless REST no-op behavior
  - id: src-sqlspec-spanner-typing
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py
    title: Spanner reset_session_on_release local flag cleanup
  - id: src-sqlspec-duckdb-typing
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/duckdb/config.py
    title: DuckDB reset_session_on_release temporary object cleanup and baseline pragma restoration
  - id: src-sqlspec-mssql-typing
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/config.py
    title: MSSQL reset_session_on_release EXEC sp_reset_connection batch fallback
  - id: src-sqlspec-storage
    resource: repo:src/py/vertebra/extensions/sqlspec/storage.py
    title: SQLSpec ObjectStoreRegistry, StorageRegistry.register_alias delegation, and direct SQLSpecObjectStoreBackend construction
  - id: src-sqlspec-reconcile
    resource: repo:src/py/vertebra/extensions/sqlspec/reconcile.py
    title: Shared extension schema reconciler factory over public sqlspec helpers
  - id: src-sqlspec-bigquery-driver
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py
    title: BigQuery tenant isolation rejection guard
  - id: src-sqlspec-spanner-driver
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py
    title: Spanner tenant isolation rejection guard
  - id: src-sqlspec-postgres-config
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py
    title: PostgresSyncConfig and PostgresAsyncConfig derive_pool cloud auth preservation
  - id: src-sqlspec-mysql-config
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/mysql/config.py
    title: MySQLSyncConfig and MySQLAsyncConfig derive_pool cloud auth and ssl_ca preservation
  - id: src-dbapi-sync
    resource: repo:src/py/vertebra/db/dbapi/_sync.py
    title: PEP 249 connect_args allowlists and +vertebra scheme normalization
  - id: src-sqlspec-store
    resource: repo:src/py/vertebra/extensions/sqlspec/store.py
    title: Standalone SQLSpecStore key-value store and SQLite schema-qualified index DDL
  - id: src-spanner-events
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py
    title: SpannerEventQueueStore DDL OPTIONS normalization across GoogleSQL and spangres
  - id: src-sqlspec-native-plugin
    resource: repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin
    title: Native SQLSpecPlugin DI keys, replica pools, and request routing middleware
  - id: src-sqlspec-proxy-config
    resource: repo:src/py/vertebra/extensions/sqlspec/plugin.py::ProxyAsyncConfig
    title: Brokered proxy config forwarding the wrapped config's driver_type
  - id: src-sqlspec-adapters-init
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/__init__.py
    title: 12-engine SQLSpec adapters facade
  - id: src-sqlspec-db2-dict
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/db2/driver.py::DB2SyncDataDictionary
    title: Db2 data dictionary subclassing upstream sqlspec.data_dictionary.dialects.db2.dictionary
  - id: src-sqlspec-sybase-dict
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/sybase/data_dictionary.py
    title: Sybase sync upstream dictionary and SybaseAsyncDataDictionary over AsyncDataDictionaryBase
  - id: src-sqlspec-databricks-dict
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/databricks/data_dictionary.py
    title: Databricks sync upstream dictionary and DatabricksAsyncDataDictionary over AsyncDataDictionaryBase
  - id: src-sqlspec-datafusion-config
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/datafusion/config.py
    title: DataFusionSyncConfig and DataFusionAsyncConfig with supports_transactions=False
  - id: src-sqlspec-datafusion-driver
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/datafusion/driver.py
    title: DataFusionSyncDriver and DataFusionAsyncDriver with dialect="datafusion" and ParameterStyle.NUMERIC
  - id: src-sqlspec-datafusion-core
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/datafusion/core.py
    title: DataFusion enable_information_schema and PostgreSQL SQLGlot AST statement config
  - id: src-sqlspec-datafusion-dict
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/datafusion/data_dictionary.py
    title: DataFusionSyncDataDictionary and DataFusionAsyncDataDictionary over SyncDataDictionaryBase and AsyncDataDictionaryBase
  - id: src-sqlspec-proxy-driver
    resource: repo:src/py/vertebra/extensions/sqlspec/proxy/_async.py::ProxyAsyncDriver
    title: Brokered ProxyAsyncDriver execution and SQLSpec exception parity
  - id: src-sqlspec-native-isolation-test
    resource: repo:src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py::test_native_sqlspec_import_isolation_in_fresh_interpreter
    title: Fresh-interpreter zero-attempt Litestar import isolation test for native SQLSpecPlugin
---

# SQLSpec Adapter, Proxy & Store Limitations

<!-- truth: start -->
- **Native Cursor & Cache-Hit Seam**: `BaseSyncDriver.with_cursor` and `BaseAsyncDriver.with_cursor` yield the engine's native cursor so a SQLSpec cache hit performs one native `execute`; SQL and parameters pass through unchanged, and extra value conversions live in statement-config type converters [^src-sqlspec-driver].
- **Dependency Floor & Schema Normalization**: `pyproject.toml` pins `"sqlspec>=0.77.0"` from PyPI with no git sources. Driver `to_schema` and tabular row hydrators default to `normalize_nested=True`, whereas standalone `sqlspec.utils.schema.to_schema` and `vertebra.utils.schema.to_schema` default to `normalize_nested=False` [^src-pyproject].
- **12 Self-Contained Adapters & Data Dictionaries**: Vertebra ships 12 self-contained SQLSpec adapters (`postgres`, `sqlite`, `mysql`, `oracle`, `mssql`, `duckdb`, `bigquery`, `spanner`, `db2`, `sybase`, `databricks`, `datafusion`) with Events, Litestar, and schema reconciliation support and zero `vertebra-core`/`vertebra-server` wheel overlap [^src-sqlspec-adapters-init]. Nine engines (`postgres`, `sqlite`, `mysql`, `oracle`, `mssql`, `duckdb`, `bigquery`, `spanner`, `db2`) subclass upstream `sqlspec.data_dictionary.dialects.<dialect>.dictionary` for both sync and async; `SybaseSyncDataDictionary` and `DatabricksSyncDataDictionary` subclass upstream sync bases while `SybaseAsyncDataDictionary`, `DatabricksAsyncDataDictionary`, and `DataFusionSyncDataDictionary`/`DataFusionAsyncDataDictionary` subclass `SyncDataDictionaryBase`/`AsyncDataDictionaryBase` directly [^src-sqlspec-mysql-dict] [^src-sqlspec-pg-dict] [^src-sqlspec-db2-dict] [^src-sqlspec-sybase-dict] [^src-sqlspec-databricks-dict] [^src-sqlspec-datafusion-dict]. Deprecated SQLSpec ADK session/memory/artifact stores are removed across all adapters.
- **DataFusion 55 In-Process & Live Vendor Verification Bounds**: `DataFusionSyncConfig`/`DataFusionAsyncConfig` and `DataFusionSyncDriver`/`DataFusionAsyncDriver` (`dialect="datafusion"`, `"postgres"` SQLGlot AST parsing, `ParameterStyle.NUMERIC`, `supports_transactions=False`) are verified live in-process on DataFusion 55: `enable_information_schema` executes `SET datafusion.catalog.information_schema = true`, transactions and savepoints raise `DialectNotSupportedError` (`autocommit = True`), `MemTable` lacks PK/UNIQUE enforcement, and `MemTable::delete_from` deletes all rows on `LeftSemi Join` subqueries (`IN`/`EXISTS`) [^src-sqlspec-datafusion-config] [^src-sqlspec-datafusion-driver] [^src-sqlspec-datafusion-core]. Live SQLSpec execution for Db2, Sybase, and Databricks requires external servers and DSN env vars and remains unverified against live vendor servers in offline CI [^src-sqlspec-adapters-init].
- **Oracle Sessionless, Priority & TxEventQ**: `vertebra.db.adapters.oracle._native` exposes native sessionless hooks (`begin_sessionless_transaction`, `resume_sessionless_transaction`, `suspend_sessionless_transaction`, `set_transaction_priority`, and `suspend_on_success` on clients and cursors); `OracleSyncDriver` and `OracleAsyncDriver` expose `sessionless_transaction()`, `suspend_on_success=True`, and sync/async `set_transaction_priority` (`apply_oracle_transaction_priority` / `apply_oracle_transaction_priority_async`), while live Oracle 26ai server round-trips remain unverified without a live 26ai instance [^src-sqlspec-oracle-driver] [^src-sqlspec-oracle-core] [^src-oracle-native-driver]. `Oracle*EventsBackend` commits the AQ transaction on `ack()` and rolls back on `nack()` when a transactional AQ session is bound, falling back to republishing for non-transactional sources [^src-sqlspec-oracle-events].
- **Session Reset Bounds (`reset_session_on_release=True`)**: BigQuery skips stateless REST connections and calls `BQ.ABORT_SESSION` only when a `session_id` exists; Spanner clears only local transaction flags; DuckDB drops temporary objects/non-baseline catalogs and restores pragmas; MSSQL sets the TDS `0x08` (`RESETCONNECTION`) flag on plaintext and pre-login strict TLS (`encryption="strict"` / Cloud SQL) connections and executes `EXEC sp_reset_connection` when `tiberius` manages TLS above the transport (`encryption="required"`) [^src-sqlspec-bigquery-typing] [^src-sqlspec-spanner-typing] [^src-sqlspec-duckdb-typing] [^src-sqlspec-mssql-typing].
- **Storage Aliases, Direct Arrow Writes, Tenant Guards & Replica Cloud Auth**: `register_storage_alias` preserves pre-configured store instances across `clear_cache()` (rejecting extra kwargs on pre-configured `SQLSpecObjectStoreBackend`) [^src-sqlspec-storage]. Under `sqlspec>=0.77.0`, `SQLSpecObjectStoreBackend` implements `DirectStreamWriteProtocol` (`supports_direct_arrow_write`, `open_write_stream_sync`, `open_write_stream_async`) and direct `write_arrow_sync`/`write_arrow_async` streaming across `parquet`, `arrow-ipc`, and `csv` (`overwrite=False` -> `if_not_exists=True`) [^src-sqlspec-storage]. Spanner rejects `tenant_predicate` and `tenant_id` with `NotSupportedError`, while BigQuery rejects `tenant_predicate` everywhere and `tenant_id` on stateless or `dry_run` connections, emitting session `DECLARE`/`SET` variables when `session_enabled=True` or a session is active [^src-sqlspec-bigquery-driver] [^src-sqlspec-spanner-driver]. `derive_pool` preserves `token_provider` and CA bundles across PostgreSQL/MySQL replicas, though AWS SigV4 providers bind one `endpoint_host` and need per-replica overrides [^src-sqlspec-postgres-config] [^src-sqlspec-mysql-config] [^src-dbapi-sync].
- **Store & Event DDL Bounds**: Standalone `SQLSpecStore` emits SQLite schema-qualified indexes using `CREATE INDEX IF NOT EXISTS schema.idx ON bare_table` [^src-sqlspec-store]. `SpannerEventQueueStore` validates `table_options`/`index_options` string types on GoogleSQL and rejects non-empty GoogleSQL-only `OPTIONS` keys with `ImproperConfigurationError` on PostgreSQL-dialect Spanner (`spangres`) [^src-spanner-events].
- **Native Plugin Read Routing & Proxy Bounds**: Native `SQLSpecPlugin` registers `replica_pool_key` (`db_replica_pool`, falling back to `pool_key`), `db_replica_session`, `db_replica_connection`, and opt-in `routing_session_key`, and attaches `_SQLSpecRoutingMiddleware` only when replicas or explicit routing are configured (`supports_read_routing` is `False` without replicas, preserving zero-middleware inline dispatch), while omitting type keys for replica and routing sessions [^src-sqlspec-native-plugin]. `ProxyAsyncConfig` forwards the wrapped config's `driver_type` while its sessions are `ProxyAsyncDriver` instances with native result, `row_format`, metadata, and exception parity [^src-sqlspec-proxy-config] [^src-sqlspec-proxy-driver].
- **Arrow SHM & `EPERM` Resilience**: Restricted-SHM (`EPERM`/`EACCES`) environments fall back to `ShmRegion::create_in_process` in Rust and inline Arrow buffers in `provider/arrow.py`; macOS SHM segments unlink cleanly without leaking descriptors.
- At freeze time the route compiler determines which handlers need transaction status. `SQLSpecPlugin` adds teardown callbacks to the request’s `DIContext` when a session is acquired. Scopes own their cleanup independently [^plan-status][^sql-native][^scope-lifecycle].
- DuckDB uses `Connection::prepare_cached` for eligible statements. `statement_cache_size` defaults to 256 per connection and zero disables reuse. Plain `:memory:` connections start without loading `parquet` or `httpfs` [^duck-reuse][^duck-options].
<!-- truth: end -->

## Operational Boundaries

### Checking SQLSpec upgrades

SQLSpec `2181f9a6` fixes the runtime aliases and compiled async exception propagation [^sqlspec-fix]. Verify the installed wheel with its `statement_parameters_typing` and `aiosqlite_strict_deprecation_error` smoke checks. The latter starts Python with `-I`, which ignores `PYTHONPATH`. Use an isolated interpreter with the candidate wheel installed and confirm `sqlspec.driver._async.__file__` points to the compiled extension. A source import in the parent process can otherwise test a different revision from the child.

Compare the installed wheel with the same revision from source. SQLSpec 0.76.0 and the 0.76.1 source at `774d279` expose `StatementParameters` as a string. Quote the entire union in annotations, such as `"StatementParameters | StatementFilter"`. This avoids an import-time `TypeError`. Runtime consumers using `get_type_hints()` still need a resolvable alias [^alias-runtime].

On the compiled async path, mypyc’s `CPy_YieldFromErrorHandle` calls the deprecated three-argument form of `throw()`. Promoting deprecations to errors can mask the original `OperationalError`. Recheck the compiled wheel under strict warnings when upgrading and compare the exception with the pure Python path [^async-throw].

### Native `SQLSpecPlugin` Read Routing

- **Request Routing Middleware**: [`SQLSpecPlugin`](../../../../../src/py/vertebra/extensions/sqlspec/native.py)[^src-sqlspec-native-plugin] reads both `extension_config["litestar"]` and `extension_config["vertebra"]` and attaches `_SQLSpecRoutingMiddleware` when `_uses_request_routing(binding)` is true, evaluating `default_routing_mode`, `routing_header`, and signed or unsigned `primary_pin_cookie` tokens via `sqlspec.utils.routing` without importing private `sqlspec` internals.
- **Replica Pool Key & Name-Only Session Keys**: `SQLSpecPlugin` registers `replica_pool_key` (`db_replica_pool` by default, or `pool_key` when no replicas are configured) in app state and DI. Replica and routing sessions (`db_replica_session`, `routing_session_key`) still inject only by name, because a replica driver shares the primary's driver type and `routing_session_key` registers `return_type=None`.
- **Replica Detection**: Vertebra adapter configs report `supports_read_routing=True` only when replicas are configured; apps without replicas skip `_SQLSpecRoutingMiddleware` and stay on zero-middleware inline dispatch. When replicas are configured, replica sessions only exit their context and never commit or roll back.
- **Fresh-Interpreter Litestar Isolation**: [`test_native_sqlspec_import_isolation_in_fresh_interpreter`](../../../../../src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py)[^src-sqlspec-native-isolation-test] spawns a fresh Python subprocess that installs `_LitestarBlockingFinder` at `sys.meta_path[0]` before any import and verifies zero `litestar` or `sqlspec.extensions.litestar` import attempts across importing and constructing `SQLSpecPlugin` and `create_sqlspec_plugin` (paired with a positive control test confirming the finder rejects blocked imports and in-process request/CLI/shutdown checks).
- **Proxy Driver Type & Native Parity**: A brokered [`ProxyAsyncConfig`](../../../../../src/py/vertebra/extensions/sqlspec/plugin.py)[^src-sqlspec-proxy-config] forwards the wrapped config's `driver_type`, so the plugin keys its type provider by that driver class while the injected sessions are [`ProxyAsyncDriver`](../../../../../src/py/vertebra/extensions/sqlspec/proxy/_async.py)[^src-sqlspec-proxy-driver] instances. Inject brokered sessions by name when the concrete class matters. `ProxyAsyncDriver` and `ProxySyncDriver` preserve native `row_format` (`"tuple"` / `"dict"`), response metadata, `StackExecutionError` cause payloads, and `SQLSpecError` / `TypeError` / `ValueError` mapping across broker RPCs.

### Cached statements and projections

SQLSpec 0.76.1 allocates its stream registry on first use. Open streams with `select_stream()`. Session cleanup tests register their stream doubles with `_register_open_stream()` so both eager and lazy registries see them. The driver checks for custom dispatch and result builders before enabling native projections [^src-sqlspec-driver].

- [`BaseSyncDriver`](../../../../../src/py/vertebra/extensions/sqlspec/driver/base.py)[^src-sqlspec-driver] and `BaseAsyncDriver` register cached executors for compatible hooks. SQLSpec can use cursor dispatch for parameter rebinding. Session exit invalidates the connection for projection calls too.
- The registry caches sync and async storage pipelines but resolves destination aliases on each lookup. `SQLSpecObjectStoreBackend._qualify` reuses the resolved local root and checks each absolute candidate against it [^sql-storage].
- `select_raw_json_value` requires one row and one column. SQL `NULL` becomes JSON `null`. An empty result raises `NotFoundError`. Multiple rows raise `ValueError` in the native encoders and `MultipleResultsFoundError` in the SQLSpec fallback [^src-sqlspec-driver]. Native struct hydration assumes the caller controls column types. Adapters without type metadata recognize valid JSON arrays and objects in text on explicit raw reads.
- **SQLite & DuckDB Reconnect Caveat**: `SQLite*Driver` and `DuckDB*Driver` bind the native client's `_fetch_rows` and `_run_dml` callables once at construction when no dynamic DuckDB secrets are configured. Reconnecting the native driver under an existing adapter leaves cached statements bound to the closed client until a new session adapter is constructed. With dynamic DuckDB secrets, cache hits route through `execute_with_description` / `execute_dml` so secret refresh still runs.
- **Insert IDs & Cancellation**: Both executor and cursor cache-hit paths preserve `last_inserted_id` on `INSERT` when rows change, normalize empty-string `lastrowid` to `None`, and reject `bool` sentinels (`BigQuery*`, `Spanner*`, and `Proxy*` override `resolve_last_inserted_id()` to return `None`). In `BaseAsyncDriver._run_cached_statement`, `asyncio.CancelledError` propagates unmapped.
- **Fused `provide_session` scope**: Nine of the 12 SQLSpec adapters (DataFusion, SQLite, DuckDB, Sybase, PostgreSQL, MySQL, MSSQL, Db2, and Databricks) plus bare `_Adapter*ConnectionContext` take the fused `provide_session` path on warm acquire. Cold first-acquire and cleanup hooks delegate to the adapter connection context. Oracle and BigQuery stay unfused, and Spanner defines its own session context. All 12 adapters still use cached `config._resolve_pool_dispatch_mode(pool)`.
- **In-memory `share_pool` default**: SQLite and DuckDB SQLSpec configs default `share_pool` to `False` for `:memory:` and `mode=memory` URIs, including top-level `database=` and `url=` keyword arguments.

### Schema Normalization & Data Dictionaries

- **Nested `msgspec.Struct` Defaults**: Driver `to_schema` and Vertebra's row hydrators (`_hydrate_rows_with_schema`, `BigQueryCore.hydrate_query_rows`, `SpannerCore.hydrate_query_rows`) default to `normalize_nested=True` (opt-out with `False`), whereas standalone `to_schema` helpers default to `False` [^src-pyproject].
- **Upstream Data Dictionaries & Reconcilers**: Nine of the 12 adapters (`postgres`, `sqlite`, `mysql`, `oracle`, `mssql`, `duckdb`, `bigquery`, `spanner`, `db2`) inherit both sync and async upstream dialect dictionaries ([`mysql/driver.py`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/mysql/driver.py)[^src-sqlspec-mysql-dict], [`postgres/driver.py`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/postgres/driver.py)[^src-sqlspec-pg-dict], [`db2/driver.py`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/db2/driver.py)[^src-sqlspec-db2-dict]). `SybaseSyncDataDictionary` and `DatabricksSyncDataDictionary` subclass upstream sync bases, while `SybaseAsyncDataDictionary` ([`sybase/data_dictionary.py`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/sybase/data_dictionary.py)[^src-sqlspec-sybase-dict]), `DatabricksAsyncDataDictionary` ([`databricks/data_dictionary.py`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/databricks/data_dictionary.py)[^src-sqlspec-databricks-dict]), and `DataFusionSyncDataDictionary`/`DataFusionAsyncDataDictionary` ([`datafusion/data_dictionary.py`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/datafusion/data_dictionary.py)[^src-sqlspec-datafusion-dict]) subclass `SyncDataDictionaryBase`/`AsyncDataDictionaryBase` directly. All 12 `reconcile.py` modules declare an `AdapterReconcilerSpec` delegating to [`reconcile.py`](../../../../../src/py/vertebra/extensions/sqlspec/reconcile.py)[^src-sqlspec-reconcile], which reconciles Litestar and Events schemas using public `sqlspec.extensions.events.resolve_backend_name`, `sqlspec.migrations.schema`, and `sqlspec.utils.adapters` helpers with zero private imports.

### Engine Session Reset, Oracle & Tenant Guards

- **Oracle 26ai Sessionless & `TXN_PRIORITY` Bounds**: [`OracleSyncDriver`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py)[^src-sqlspec-oracle-driver] and `OracleAsyncDriver` expose `begin/resume/suspend_sessionless_transaction`, `set_transaction_priority` (`apply_oracle_transaction_priority` on sync and `await apply_oracle_transaction_priority_async` on async), and `suspend_on_success=True`, and `vertebra.db.adapters.oracle._native` exposes the native hooks across `SyncOracleClient`, `AsyncOracleClient`, `SyncOracleCursor`, and `AsyncOracleCursor` [^src-sqlspec-oracle-core] [^src-oracle-native-driver]. Live Oracle 26ai server round-trips for sessionless transactions and `TXN_PRIORITY` remain unverified without a running Oracle 26ai instance.
- **`reset_session_on_release=True` per Engine**:
  - **BigQuery** ([`bigquery/config.py`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py)[^src-sqlspec-bigquery-typing]): Calls `reset_session()`/`reset()` if present or `CALL BQ.ABORT_SESSION(@session_id)` when a session is active; no remote call on stateless REST.
  - **Spanner** ([`spanner/config.py`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py)[^src-sqlspec-spanner-typing]): Calls `reset_session()`/`reset()` if present and clears local `_active_transaction`/`_in_transaction` flags (Spanner has no `RESET ALL`).
  - **DuckDB** ([`duckdb/config.py`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/duckdb/config.py)[^src-sqlspec-duckdb-typing]): Drops temporary objects in `temp.main`, detaches non-baseline databases, and re-applies baseline pragmas; permanent file-backed tables persist. Plain `:memory:` stays isolated per config, while `:memory:<name>` shares named catalogs within a single process only.
  - **SQL Server** ([`mssql/config.py`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/mssql/config.py)[^src-sqlspec-mssql-typing]): Calls native `reset_session()`, which arms the TDS `0x08` (`RESETCONNECTION`) header flag on plaintext and pre-login strict TLS (`encryption="strict"` / Cloud SQL) streams and executes `EXEC sp_reset_connection` when `tiberius` manages TLS above the transport (`encryption="required"`).
- **Oracle TxEventQ & Cloud Tenant Guards**: [`OracleSyncEventsBackend`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py)[^src-sqlspec-oracle-events] and `OracleAsyncEventsBackend` commit the active AQ session on `ack()` and roll back on `nack()`, falling back to republishing when no transactional AQ session is attached. [`Spanner`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py)[^src-sqlspec-spanner-driver] rejects `tenant_predicate` and `tenant_id` with `NotSupportedError` before initialization. [`BigQuery`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py)[^src-sqlspec-bigquery-driver] rejects `tenant_predicate` everywhere, rejects `tenant_id` on stateless connections (`session_enabled=False` and no active `session_id`), and rejects `tenant_id` on `dry_run` because dry runs are metadata-only and cannot execute `DECLARE`/`SET` session statements; when `session_enabled=True` or a session is active, `BigQuerySyncDriver` and `BigQueryAsyncDriver` emit `DECLARE <key> STRING DEFAULT @tenant_id` once per session and `SET <key> = @tenant_id` on subsequent tenant switches (verified against local HTTP mock servers rather than live GCP BigQuery; `execute_many` with a pre-constructed `SQL` object bypasses `prepare_statement` in `sqlspec`).
- **BigQuery Direct Cursor Identity**: [`SyncBigQueryDriver.cursor`](../../../../../src/py/vertebra/db/adapters/bigquery/driver.py) and `AsyncBigQueryDriver.cursor` return the native Rust cursor directly (preserving `isinstance(..., SyncBigQueryCursor)`), so standalone cursor `execute()` calls update the cursor's `query_metadata` without updating `driver.session_id` unless routed through driver execution, SQLSpec `_record_cursor_metadata`, or `driver._after_query(cursor.query_metadata)`.
- **DataFusion 55 In-Process Caveats**: [`DataFusionSyncConfig` / `DataFusionAsyncConfig`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/datafusion/config.py)[^src-sqlspec-datafusion-config] and [`DataFusionSyncDriver` / `DataFusionAsyncDriver`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/datafusion/driver.py)[^src-sqlspec-datafusion-driver] expose `dialect = "datafusion"` while compiling SQLGlot ASTs with the `"postgres"` dialect and `ParameterStyle.NUMERIC` (`$1`), reject read replicas with `ImproperConfigurationError`, and set `supports_transactions = False` (transactions and savepoints raise `DialectNotSupportedError`, with `autocommit = True`). [`enable_information_schema`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/datafusion/core.py)[^src-sqlspec-datafusion-core] runs `SET datafusion.catalog.information_schema = true` on the active `SessionContext`. DataFusion 55 `MemTable` lacks PK/UNIQUE constraint enforcement and `MemTable::delete_from` deletes all rows on `LeftSemi Join` subqueries (`IN`/`EXISTS`), so store upserts and deletes must use scalar predicates.
- **External Vendor Server Bounds (Db2, Sybase, Databricks)**: Live SQLSpec execution for `db2`, `sybase`, and `databricks` ([`adapters/__init__.py`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/__init__.py)[^src-sqlspec-adapters-init]) requires external vendor servers and DSN env vars and remains unverified against live servers in offline CI.

### Storage Aliases & Cloud Auth Inheritance

- **Storage Aliases & Direct Arrow Write Dispatch**: [`sqlspec/storage.py`](../../../../../src/py/vertebra/extensions/sqlspec/storage.py)[^src-sqlspec-storage] registers `"vertebra"` via `ObjectStoreRegistry._register_native_backend` (`StorageRegistry.register_backend()`). Passing a live store or `SQLSpecObjectStoreBackend` to `register_storage_alias` registers an instance alias surviving `clear_cache()`; passing `base_path` or extra kwargs with a pre-configured `SQLSpecObjectStoreBackend` raises `ImproperConfigurationError`. `sqlspec>=0.76.2` ships `DirectStreamWriteProtocol`, and `SQLSpecObjectStoreBackend` implements `supports_direct_arrow_write(file_format, *, overwrite=True)`, `open_write_stream_sync`, and `open_write_stream_async` across `parquet`, `arrow`, `ipc`, `arrow-ipc`, `feather`, and `csv` without whole-table buffering (forwarding `overwrite=False` as `if_not_exists=True` create-only streaming writes, raising `FileExistsError` on destination conflicts).
- **SQLite Store Index DDL & Spanner Event Options**: [`SQLSpecStore`](../../../../../src/py/vertebra/extensions/sqlspec/store.py)[^src-sqlspec-store] qualifies the SQLite index name rather than the `ON` table name when a schema is configured, matching SQLite `CREATE INDEX` syntax. [`SpannerEventQueueStore`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py)[^src-spanner-events] rejects non-empty GoogleSQL-only `OPTIONS` keys (`table_options`, `index_options`) with `ImproperConfigurationError` on `spangres` databases while normalizing whitespace-only values to `None`.
- **Connector Retries & Replica Cloud Auth**: PostgreSQL ([`postgres/config.py`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py)[^src-sqlspec-postgres-config]), MySQL ([`mysql/config.py`](../../../../../src/py/vertebra/extensions/sqlspec/adapters/mysql/config.py)[^src-sqlspec-mysql-config]), and MSSQL configs forward `connector_retry_*` into Python Cloud SQL/AlloyDB dialers (Rust `vertebra-postgres` `CloudConnector` issues a single bounded request within the connect deadline). `derive_pool` preserves `token_provider` and CA bundles (`ca_pem` on PG, `ssl_ca` on MySQL unless overridden in the replica URL). Distinct AWS replica endpoints require explicit SigV4 `token_provider` overrides because SigV4 binds one `endpoint_host:port`. In PEP 249 `connect_args` ([`dbapi/_sync.py`](../../../../../src/py/vertebra/db/dbapi/_sync.py)[^src-dbapi-sync]), `_normalize_dbapi_tls_kwargs` accepts either `ca_pem` or `ssl_ca` as `str | bytes` (mutually exclusive) across all 10 TLS dialects (`postgres`, `postgresql`, `mysql`, `mssql`, `bigquery`, `spanner`, `spangres`, `databricks`, `db2`, `sybase`), normalizing to each config's canonical field and type (`ca_pem` as `str` on PostgreSQL, `ssl_ca` as `str` on MySQL, and `ca_pem` as `bytes` on the remaining 7 dialects).

[^src-sqlspec-driver]: `src/py/vertebra/extensions/sqlspec/driver/base.py` — `BaseSyncDriver` and `BaseAsyncDriver` native cursor dispatch and statement config pass-through.
[^src-pyproject]: `pyproject.toml` — SQLSpec `>=0.77.0` PyPI dependency floor without upstream git pins.
[^src-sqlspec-mysql-dict]: `src/py/vertebra/extensions/sqlspec/adapters/mysql/driver.py::MySQLSyncDataDictionary` — MySQL data dictionary subclassing `sqlspec.data_dictionary.dialects.mysql.dictionary`.
[^src-sqlspec-pg-dict]: `src/py/vertebra/extensions/sqlspec/adapters/postgres/driver.py::PostgresSyncDataDictionary` — PostgreSQL data dictionary subclassing `sqlspec.data_dictionary.dialects.postgres.dictionary`.
[^src-sqlspec-oracle-driver]: `src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py` — Oracle SQLSpec driver sessionless transaction and priority hooks.
[^src-sqlspec-oracle-core]: `src/py/vertebra/extensions/sqlspec/adapters/oracle/core.py::apply_oracle_transaction_priority` — Synchronous `set_transaction_priority` helper.
[^src-oracle-native-driver]: `src/py/vertebra/db/adapters/oracle/driver.py::AsyncOracleDriver.set_transaction_priority` — Async native Oracle driver `set_transaction_priority` coroutine.
[^src-sqlspec-oracle-events]: `src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py` — Oracle AQ and TxEventQ dequeue-commit and `nack()` republish behavior.
[^src-sqlspec-bigquery-typing]: `src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py` — BigQuery `reset_session_on_release` and stateless REST no-op behavior.
[^src-sqlspec-spanner-typing]: `src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py` — Spanner `reset_session_on_release` local flag cleanup.
[^src-sqlspec-duckdb-typing]: `src/py/vertebra/extensions/sqlspec/adapters/duckdb/config.py` — DuckDB `reset_session_on_release` temporary object cleanup and baseline pragma restoration.
[^src-sqlspec-mssql-typing]: `src/py/vertebra/extensions/sqlspec/adapters/mssql/config.py` — MSSQL `reset_session_on_release` `EXEC sp_reset_connection` batch fallback.
[^src-sqlspec-storage]: `src/py/vertebra/extensions/sqlspec/storage.py` — `ObjectStoreRegistry`, `StorageRegistry.register_alias` delegation, and direct `SQLSpecObjectStoreBackend` construction.
[^src-sqlspec-reconcile]: `src/py/vertebra/extensions/sqlspec/reconcile.py` — Shared extension schema reconciler factory over public `sqlspec` helpers.
[^src-sqlspec-bigquery-driver]: `src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py` — BigQuery `tenant_predicate` rejection, stateless `tenant_id` guard, and session-scoped `DECLARE`/`SET` tenant propagation.
[^src-sqlspec-spanner-driver]: `src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py` — Spanner tenant isolation rejection guard.
[^src-sqlspec-postgres-config]: `src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py` — `PostgresSyncConfig` and `PostgresAsyncConfig` `derive_pool` cloud auth preservation.
[^src-sqlspec-mysql-config]: `src/py/vertebra/extensions/sqlspec/adapters/mysql/config.py` — `MySQLSyncConfig` and `MySQLAsyncConfig` `derive_pool` cloud auth and `ssl_ca` preservation.
[^src-dbapi-sync]: `src/py/vertebra/db/dbapi/_sync.py` — PEP 249 `connect_args` allowlists and `+vertebra` scheme normalization.
[^src-sqlspec-store]: `src/py/vertebra/extensions/sqlspec/store.py` — Standalone `SQLSpecStore` key-value store and SQLite schema-qualified index DDL.
[^src-spanner-events]: `src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py` — `SpannerEventQueueStore` DDL `OPTIONS` normalization across GoogleSQL and `spangres`.
[^src-sqlspec-native-plugin]: `src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin` — Native `SQLSpecPlugin` DI keys, replica pools, and request routing middleware.
[^src-sqlspec-proxy-config]: `src/py/vertebra/extensions/sqlspec/plugin.py::ProxyAsyncConfig` — Brokered proxy config forwarding the wrapped config's `driver_type`.
[^src-sqlspec-adapters-init]: `src/py/vertebra/extensions/sqlspec/adapters/__init__.py` — 12-engine SQLSpec adapters facade.
[^src-sqlspec-db2-dict]: `src/py/vertebra/extensions/sqlspec/adapters/db2/driver.py::DB2SyncDataDictionary` — Db2 data dictionary subclassing upstream `sqlspec.data_dictionary.dialects.db2.dictionary`.
[^src-sqlspec-sybase-dict]: `src/py/vertebra/extensions/sqlspec/adapters/sybase/data_dictionary.py` — Sybase sync upstream dictionary and `SybaseAsyncDataDictionary` over `AsyncDataDictionaryBase`.
[^src-sqlspec-databricks-dict]: `src/py/vertebra/extensions/sqlspec/adapters/databricks/data_dictionary.py` — Databricks sync upstream dictionary and `DatabricksAsyncDataDictionary` over `AsyncDataDictionaryBase`.
[^src-sqlspec-datafusion-config]: `src/py/vertebra/extensions/sqlspec/adapters/datafusion/config.py` — `DataFusionSyncConfig` and `DataFusionAsyncConfig` with `supports_transactions=False`.
[^src-sqlspec-datafusion-driver]: `src/py/vertebra/extensions/sqlspec/adapters/datafusion/driver.py` — `DataFusionSyncDriver` and `DataFusionAsyncDriver` with `dialect="datafusion"` and `ParameterStyle.NUMERIC`.
[^src-sqlspec-datafusion-core]: `src/py/vertebra/extensions/sqlspec/adapters/datafusion/core.py` — DataFusion `enable_information_schema` and PostgreSQL SQLGlot AST statement config.
[^src-sqlspec-datafusion-dict]: `src/py/vertebra/extensions/sqlspec/adapters/datafusion/data_dictionary.py` — `DataFusionSyncDataDictionary` and `DataFusionAsyncDataDictionary` over `SyncDataDictionaryBase` and `AsyncDataDictionaryBase`.
[^src-sqlspec-proxy-driver]: `src/py/vertebra/extensions/sqlspec/proxy/_async.py::ProxyAsyncDriver` — Brokered `ProxyAsyncDriver` execution and SQLSpec exception parity.
[^src-sqlspec-native-isolation-test]: `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py::test_native_sqlspec_import_isolation_in_fresh_interpreter` — Fresh-interpreter zero-attempt Litestar import isolation test for native `SQLSpecPlugin`.
[^plan-status]: `src/py/vertebra/server/dispatch/handlers.py::_route_captures_response_status` — Route status capture at compilation.
[^sql-native]: `src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin` — Session acquisition, commit policy and teardown.
[^scope-lifecycle]: `src/py/vertebra/di/_context.py::DIContext` — Request-scoped cleanup and error handling.
[^duck-reuse]: `src/rs/vertebra-duckdb/src/exec.rs::prepare_cached` — DuckDB cached statements.
[^duck-options]: `src/py/vertebra/db/adapters/duckdb/config.py` — DuckDB extension and statement-cache defaults.
[^sql-storage]: `src/py/vertebra/extensions/sqlspec/storage.py::_qualify` — Storage key normalization.
[^alias-runtime]: [Upstream issue](https://github.com/litestar-org/sqlspec/issues/1020) — SQLSpec runtime parameter unions.
[^async-throw]: [Upstream issue](https://github.com/litestar-org/sqlspec/issues/1021) — Compiled async exception propagation.
[^sqlspec-fix]: [Upstream fix](https://github.com/litestar-org/sqlspec/commit/2181f9a6f9e4dd54cdfaa2195c8c4ac862531ad5) — Runtime aliases and compiled wheel probes.
