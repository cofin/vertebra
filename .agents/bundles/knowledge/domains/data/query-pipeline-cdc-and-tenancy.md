---
type: Guide
title: "Native Pipelines, Change Feeds, Arrow IPC, Tenant Predicates & DataFusion"
description: "Unified pipeline exit contracts, fail-loud Arrow IPC and Arrow C Stream export, engine-neutral change feeds, SQL-backed PostgreSQL CDC checkpoints, Oracle/PostgreSQL notifications, VPD/RLS tenant scopes, and DataFusion."
status: stable
tags:
  - domains
  - database
  - postgres
  - oracle
  - arrow
  - cdc
  - tenancy
generated:
  by: flow/0.30.1
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:bb-executor
    at: "2026-12-23T03:29:00Z"
    commit: "692e01b7a"
  - by: agent:executor
    at: "2026-12-17T23:30:00Z"
    commit: "cd553e2a4"
  - by: agent:flow-executor
    at: "2026-11-17T01:22:00Z"
    commit: 5a833832
  - by: agent:flow-completion
    at: "2026-11-14T21:38:00Z"
    commit: c526639f
sources:
  - id: src-postgres-stream-rs
    resource: repo:crates/vertebra-postgres/src/replication/stream.rs::ReplicationSession
    title: "Bounded replication session, publication leases and shutdown"
  - id: src-postgres-pgoutput-rs
    resource: repo:crates/vertebra-postgres/src/replication/pgoutput.rs::PgOutputDecoder
    title: "Incremental pgoutput v1/v2 streaming decoder, transaction records, and bounded queue"
  - id: src-postgres-tenant-core
    resource: repo:python/vertebra/db/adapters/postgres/core.py
    title: "PostgreSQL tenant and session SQL builders"
  - id: src-postgres-pipeline-py
    resource: repo:python/vertebra/db/adapters/postgres/pipeline.py
    title: "SyncPostgresPipeline and AsyncPostgresPipeline unified exit contract"
  - id: src-sqlite-pipeline-py
    resource: repo:python/vertebra/db/adapters/sqlite/driver.py::SyncSQLitePipeline
    title: "SyncSQLitePipeline and AsyncSQLitePipeline unified exit contract"
  - id: src-mysql-pipeline-py
    resource: repo:python/vertebra/db/adapters/mysql/driver.py::SyncMySQLPipeline
    title: "SyncMySQLPipeline and AsyncMySQLPipeline unified exit contract"
  - id: src-mssql-pipeline-py
    resource: repo:python/vertebra/db/adapters/mssql/driver.py::SyncMSSQLPipeline
    title: "SyncMSSQLPipeline and AsyncMSSQLPipeline unified exit contract"
  - id: src-oracle-tenant-core
    resource: repo:python/vertebra/db/adapters/oracle/core.py
    title: "Oracle VPD trusted-package and SET_IDENTIFIER context SQL builders"
  - id: src-oracle-pipeline-py
    resource: repo:python/vertebra/db/adapters/oracle/pipeline.py
    title: "SyncOraclePipeline and AsyncOraclePipeline delayed-commit batching"
  - id: src-oracle-driver-py
    resource: repo:python/vertebra/db/adapters/oracle/driver.py
    title: "SyncOracleDriver and AsyncOracleDriver VPD reset-or-evict pool hooks"
  - id: src-db-oracle-notify-py
    resource: repo:python/vertebra/db/adapters/oracle/notify.py
    title: "OracleNotifyConfig and Sync/AsyncOracleNotificationSource TxEventQ / DBMS_AQ streaming"
  - id: src-vertebra-oracle-notify-rs
    resource: repo:crates/vertebra-oracle/src/notify.rs
    title: "Dedicated AsyncOracleListener DBMS_AQ.DEQUEUE worker pump"
  - id: src-extensions-ords-session-py
    resource: repo:python/vertebra/extensions/ords/session.py
    title: "OracleSessionManager ORDS/APEX VPD propagation and ECID piggyback"
  - id: src-extensions-sqlspec-bigquery-py
    resource: repo:python/vertebra/extensions/sqlspec/adapters/bigquery/driver.py
    title: "BigQuery SQLSpec native statement defaults and session execution"
  - id: src-extensions-sqlspec-spanner-py
    resource: repo:python/vertebra/extensions/sqlspec/adapters/spanner/driver.py
    title: "Spanner SQLSpec parser and native parameter defaults"
  - id: src-extensions-sqlspec-adapters-py
    resource: repo:python/vertebra/extensions/sqlspec/driver/base.py
    title: "SQLSpec native pipeline dispatch and sequential stack execution"
  - id: src-db-duckdb-pipeline-py
    resource: repo:python/vertebra/db/adapters/duckdb/driver.py::SyncDuckDBPipeline
    title: "Delayed-commit SyncDuckDBPipeline and AsyncDuckDBPipeline with savepoint nesting"
  - id: src-db-arrow-py
    resource: repo:python/vertebra/db/arrow.py
    title: "Fail-loud ArrowCursor, write_arrow_shm, read_arrow_shm, and Arrow C Stream export"
  - id: src-vertebra-py-db-rs
    resource: repo:crates/vertebra-py/src/db/cursor.rs
    title: "Native ArrowCursor.__arrow_c_stream__ PyCapsule export"
  - id: src-db-cdc-py
    resource: repo:python/vertebra/db/cdc.py
    title: "Engine-neutral ChangeFeed with locked _next_id increments and spill hydration"
  - id: src-db-spanner-change-stream-py
    resource: repo:python/vertebra/db/adapters/spanner/change_stream.py
    title: "Spanner change-stream readers and partition record types"
  - id: src-db-postgres-notify-py
    resource: repo:python/vertebra/db/adapters/postgres/notify.py
    title: "PostgreSQL notification transport and logical message builders"
  - id: src-extensions-sqlspec-events-py
    resource: repo:python/vertebra/extensions/sqlspec/events.py
    title: "Engine-neutral SQLSpec change-feed event backends"
  - id: src-postgres-supervisor-rs
    resource: repo:crates/vertebra-postgres/src/replication/supervisor.rs::ReplicationSupervisor
    title: "Generation-fenced reconnect supervision and identity verification"
  - id: src-db-postgres-change-stream-py
    resource: repo:python/vertebra/db/adapters/postgres/change_stream.py::AsyncPostgresChangeStreamSource
    title: "Durable PostgreSQL CDC source with MemoryPostgresCheckpointStore and SQLPostgresCheckpointStore"
  - id: src-db-rls-py
    resource: repo:python/vertebra/db/rls.py
    title: "TenantScopeConfig, TenantPredicate, and reset-or-evict tenant scopes"
  - id: src-db-datafusion-config-py
    resource: repo:python/vertebra/db/adapters/datafusion/config.py
    title: "DataFusionConfig and TableRegistration"
  - id: src-db-datafusion-core-py
    resource: repo:python/vertebra/db/adapters/datafusion/core.py
    title: "DataFusionCore session builder, source registration, and explain helpers"
  - id: src-db-datafusion-driver-py
    resource: repo:python/vertebra/db/adapters/datafusion/driver.py
    title: "DataFusionEngine federated Arrow SessionContext"
  - id: src-db-datafusion-providers-py
    resource: repo:python/vertebra/db/adapters/datafusion/providers.py::RelationalTableDataset
    title: "Pushdown RelationalTableDataset, LakeTableDataset, predicate translator, and async stream bridge"
  - id: src-extensions-ords-apex-bridge-py
    resource: repo:python/vertebra/extensions/ords/apex/bridge.py::ApexFederatedQuery
    title: "Executable ApexFederatedQuery with safe :BIND to $BIND compilation and DataFusion Arrow streaming"
  - id: src-db-registry-py
    resource: repo:python/vertebra/db/registry.py
    title: "Polymorphic DatabaseRegistry URL and config resolution"
  - id: src-db-driver-capabilities-py
    resource: repo:python/vertebra/db/driver/capabilities.py
    title: "Sync/Async pipeline and change-source capability protocols"
  - id: src-db-driver-change-stream-py
    resource: repo:python/vertebra/db/driver/change_stream.py::SyncSQLCheckpointStore
    title: "Dialect-neutral SQL and ETag-CAS object-store durable CDC checkpoint stores"
  - id: src-db-mongodb-change-stream-py
    resource: repo:python/vertebra/db/adapters/mongodb/change_stream.py::SyncMongoDBChangeStreamSource
    title: "MongoDB $changeStream sync/async sources and optimistic CAS checkpoints"
  - id: src-db-mssql-change-stream-py
    resource: repo:python/vertebra/db/adapters/mssql/change_stream.py::SyncMSSQLChangeStreamSource
    title: "MSSQL Change Tracking CHANGETABLE(CHANGES ...) sync/async sources and checkpoints"
  - id: src-db-oracle-change-stream-py
    resource: repo:python/vertebra/db/adapters/oracle/change_stream.py::SyncOracleChangeStreamSource
    title: "Oracle Flashback VERSIONS BETWEEN SCN sync/async sources and checkpoints"
  - id: src-db-mysql-change-stream-py
    resource: repo:python/vertebra/db/adapters/mysql/change_stream.py::SyncMySQLChangeStreamSource
    title: "MySQL/MariaDB SHOW BINLOG EVENTS sync/async sources and checkpoints"
---

# Native Pipelines, Change Feeds, Arrow IPC, Tenant Predicates & DataFusion

<!-- truth: start -->
- **Unified Pipeline Exit & Transaction Ownership Contract (`pipeline.py`)**: All six relational pipeline pairs (`SQLite`, `DuckDB`, `MySQL`, `MSSQL`, `Oracle`, `PostgreSQL`) share one exit contract: clean `__exit__`/`__aexit__` flushes queued operations and commits only a transaction the pipeline itself opened (or releases its nested `_vtb_*` savepoint); exit with an exception discards queued operations and rolls back only a pipeline-owned transaction or savepoint; caller-owned transactions are never committed or rolled back by the pipeline [^src-sqlite-pipeline-py] [^src-postgres-pipeline-py] [^src-oracle-pipeline-py].
- **Fail-Loud Arrow IPC & Native Arrow C Stream Export (`db/arrow.py`, `vertebra-py/src/db/cursor.rs`)**: `ArrowCursor.to_arrow_table()`, `ArrowCursor.to_polars()`, `write_arrow_shm()`, and `read_arrow_shm()` raise `MissingDependencyError` via `ensure_module` when optional packages are absent and `DataError` when payloads are empty or invalid Arrow IPC (never falling back to `self` or JSON). Native `vertebra._vertebra.ArrowCursor` and Python `ArrowCursor` implement `__arrow_c_stream__(requested_schema=None)` exporting an `arrow_array_stream` `PyCapsule` [^src-db-arrow-py] [^src-vertebra-py-db-rs].
- **Native PostgreSQL Replication (`pgoutput` v1/v2) & `SQLPostgresCheckpointStore`**: `PgOutputDecoder::next_record` emits ordered `pgoutput` v1 transaction envelopes by default and supports opt-in `pgoutput` v2 streaming (`proto_version = 2`, `streaming = True` / `streaming 'on'`, `StreamStart`, `StreamStop`, `StreamCommit`, `StreamAbort`, `DEFAULT_MAX_STREAMING_TXS = 1024`). `ReplicationSession` runs concurrent reader/writer loops (`1–1024` records, `8 MiB` / `16 MiB` bounds, cancel-safe delivery leases), `ReplicationSupervisor` handles generation-fenced reconnects, and [`AsyncPostgresChangeStreamSource`](../../../../../python/vertebra/db/adapters/postgres/change_stream.py)[^src-db-postgres-change-stream-py] commits CAS checkpoints via `MemoryPostgresCheckpointStore` or SQL-backed `SQLPostgresCheckpointStore` strictly before `acknowledge(lsn)` [^src-postgres-pgoutput-rs] [^src-postgres-stream-rs] [^src-postgres-supervisor-rs].
- **Thread-Safe `ChangeFeed` & Six Change-Stream Engines (`cdc.py`, `notify.py`, `change_stream.py`)**: `ChangeFeed` serializes `_next_id` increments under `self._id_lock` (`threading.Lock`) and backs six adapter-owned change-stream engines—PostgreSQL (`pgoutput` v1/v2), Spanner (`READ_<stream_name>`), MongoDB (`$changeStream`), MSSQL (`CHANGETABLE(CHANGES ...)`), Oracle (`VERSIONS BETWEEN SCN`), and MySQL/MariaDB (`SHOW BINLOG EVENTS`)—alongside PostgreSQL and Oracle notification sources; unit tests verify MongoDB/MSSQL/Oracle/MySQL protocol and SQL builders offline while live vendor change-stream runs require Docker or external servers [^src-db-cdc-py] [^src-db-postgres-notify-py] [^src-db-oracle-notify-py] [^src-db-spanner-change-stream-py] [^src-db-mongodb-change-stream-py] [^src-db-mssql-change-stream-py] [^src-db-oracle-change-stream-py] [^src-db-mysql-change-stream-py].
- **Dialect-Neutral Durable CDC Checkpoint Stores (`db/driver/change_stream.py`)**: `SyncSQLCheckpointStore` and `AsyncSQLCheckpointStore` persist canonical sorted JSON cursor payloads with atomic `(stream_key, next_event_id, version)` CAS across Oracle (`:1`, `ORA-00955`-safe DDL), PostgreSQL (`$1`, `ON CONFLICT ... DO NOTHING RETURNING version`), SQLite (`?`), and DuckDB (`?`) without importing adapter modules. `SyncObjectStoreCheckpointStore` and `AsyncObjectStoreCheckpointStore` enforce conditional `if_not_exists=True` (`PutMode::Create`) and `if_match=etag` (`PutMode::Update`) writes with bounded 3-retry `head -> get -> head` ETag verification, failing closed with `CheckpointConflictError` on concurrent writer races or missing tracked ETags. `AsyncPollingChangeStreamSource` awaits async `_commit_batch` hooks while keeping sync stores compatible; `SyncOracleChangeStreamSource` accepts sync `OracleCheckpointStore` implementations while `AsyncOracleChangeStreamSource` accepts both sync `OracleCheckpointStore` and async `AsyncOracleCheckpointStore` implementations [^src-db-driver-change-stream-py] [^src-db-oracle-change-stream-py].
- **Reset-or-Evict Tenant Scoping**: `SyncTenantConnectionScope` / `AsyncTenantConnectionScope` (`vertebra.db.rls`), `OracleCore`, and `OracleSessionManager` always clear session context on exit and evict sessions on failure [^src-db-rls-py] [^src-oracle-tenant-core] [^src-extensions-ords-session-py].
- **Native Object-Store DataFusion, Lakehouse & Relational Pushdown (`adapters/datafusion/`)**: `DataFusionEngine` (`mode="in_process"`) constructs native `datafusion.object_store` backends (`AmazonS3`, `GoogleCloud`, `MicrosoftAzure`, `Http`, `LocalFileSystem`) and registers partitioned Parquet/CSV/JSON prefixes via `register_listing_table` / `CsvReadOptions` / `register_json` without full-file PyArrow RAM downloads (retaining `SyncObjectStore` fallback and failing closed on unregistered `http://`/`https://` URIs), registers `vertebra.db.lake` Iceberg and DuckLake tables via `LakeTableDataset` (with optional `snapshot_id` time travel), and exposes pushdown `RelationalTableDataset` providers across `oracle`, `postgres`, `duckdb`, `bigquery`, `snowflake`, and `spanner` (`googlesql`/`spangres`) with zero-dependency recursive-descent `pyarrow.compute.Expression` SQL pushdown, exact PyArrow residual filtering, lazy `__arrow_c_stream__` batching (`0` remote queries on `explain_plan`), `GlobalLimitExec` early-stop cursor close, and deadlock-free `AsyncDriverStreamBridge` execution [^src-db-datafusion-config-py] [^src-db-datafusion-core-py] [^src-db-datafusion-driver-py] [^src-db-datafusion-providers-py].
- **Executable `ApexFederatedQuery` (`extensions/ords/apex/bridge.py`)**: `ApexFederatedQuery` delegates every `ApexFederatedSource` directly into `DataFusionEngine` (`register_relational_table`, `register_lake_table`, or `register_table`), compiles Oracle APEX `:BIND` placeholders (including `$`/`#` APEX item names and unambiguous case-insensitive `page_items` lookup, with authoritative `APP_ID`, `APP_PAGE_ID`, `APP_SESSION`, `APP_USER` taking precedence over `page_items`) into DataFusion `$BIND` `param_values` while preserving single-quoted, `E'...'`, and dollar-quoted (`$$...$$` / `$tag$...$tag$`) literals, quoted identifiers, comments, and `::type` casts, returning only referenced binds in `plan["session_binds"]`, and executing via `execute_arrow`, `aexecute_arrow`, `stream_arrow_ipc`, `astream_arrow_ipc`, and planner-backed `build_federated_plan` / `abuild_federated_plan` [^src-extensions-ords-apex-bridge-py].
<!-- truth: end -->

The native pipeline capability protocols, Arrow IPC helpers, and tenant scopes in [`vertebra.db`](../../../../../python/vertebra/db/__init__.py) define engine batching, zero-copy Arrow transfer, and session isolation contracts. [`cdc.py`](../../../../../python/vertebra/db/cdc.py)[^src-db-cdc-py] manages engine-neutral change-feed envelopes, [`postgres.notify`](../../../../../python/vertebra/db/adapters/postgres/notify.py)[^src-db-postgres-notify-py] owns PostgreSQL notification SQL, [`oracle.notify`](../../../../../python/vertebra/db/adapters/oracle/notify.py)[^src-db-oracle-notify-py] and [`vertebra-oracle/src/notify.rs`](../../../../../crates/vertebra-oracle/src/notify.rs)[^src-vertebra-oracle-notify-rs] own Oracle 26ai TxEventQ / `DBMS_AQ` streaming, adapter `change_stream.py` modules own change streams for PostgreSQL, Spanner, MongoDB, MSSQL, Oracle, and MySQL/MariaDB, and [`vertebra.db.adapters.datafusion`](../../../../../python/vertebra/db/adapters/datafusion/__init__.py) maintains federated analytical sessions. All SQL builders validate identifiers against `^[A-Za-z_][A-Za-z0-9_]*$` (`validate_identifier`, or AQ's `^[A-Za-z_][A-Za-z0-9_$#]{0,127}$`). Drivers and dialers live in [database-drivers-and-dialers](database-drivers-and-dialers.md).

## 1. Native Pipeline Capabilities & Fail-Loud Arrow IPC

[`SyncPipelineCapable` / `AsyncPipelineCapable`](../../../../../python/vertebra/db/driver/capabilities.py)[^src-db-driver-capabilities-py] expose `driver.pipeline()` as a sync or async context manager (`pipe.select(sql, params)`, `pipe.execute(sql, params)`, `pipe.results()`). All six relational pipeline implementations share one exit and transaction-ownership contract:

- **SQLite, DuckDB, MySQL, MSSQL, Oracle, and PostgreSQL (`pipeline.py`)**: Entering a pipeline outside an active transaction begins a pipeline-owned transaction (`_owns_tx = True`); entering inside an existing caller transaction creates a nested savepoint (`_owns_tx = False`). On a clean `__exit__`/`__aexit__` (`exc_type is None` and not already failed), remaining queued operations flush through `results()`, and the pipeline commits only if `_owns_tx` is `True` (or releases its nested savepoint). On an exception exit or flush failure, remaining queued operations are cleared (`_ops.clear()`), and the pipeline rolls back only its own transaction or nested savepoint (`ROLLBACK TO SAVEPOINT`); caller-owned outer transactions are never committed or rolled back by the pipeline [^src-sqlite-pipeline-py] [^src-db-duckdb-pipeline-py] [^src-mysql-pipeline-py] [^src-mssql-pipeline-py] [^src-oracle-pipeline-py] [^src-postgres-pipeline-py].
- **Fail-Loud Arrow IPC & `__arrow_c_stream__` (`db/arrow.py`, `vertebra-py/src/db/cursor.rs`)**: [`ArrowCursor.to_arrow_table()`](../../../../../python/vertebra/db/arrow.py)[^src-db-arrow-py], `ArrowCursor.to_polars()`, `write_arrow_shm()`, and `read_arrow_shm()` require optional packages via `ensure_module` (`MissingDependencyError`) and raise `DataError` whenever an input buffer is empty or fails Arrow IPC stream decoding (with `ValueError` on malformed `VTBARROW` headers in `read_arrow_shm`); no path falls back to `self` or JSON. Native `vertebra._vertebra.ArrowCursor.__arrow_c_stream__` ([`crates/vertebra-py/src/db/cursor.rs`](../../../../../crates/vertebra-py/src/db/cursor.rs)[^src-vertebra-py-db-rs]) and Python `ArrowCursor.__arrow_c_stream__` export an `arrow_array_stream` `PyCapsule` for zero-copy Arrow PyCapsule consumers (rejecting unsupported `requested_schema` casts).
- **SQLSpec Stack Dispatch**: [`BaseSyncDriver.execute_stack` / `BaseAsyncDriver.execute_stack`](../../../../../python/vertebra/extensions/sqlspec/driver/base.py)[^src-extensions-sqlspec-adapters-py] dispatch multi-statement `execute` stacks with `continue_on_error=False` through `driver.pipeline()`, preserving prepared operation types (including `INSERT ... RETURNING`) in ordered `StackResult` entries. Driver-owned statement defaults preserve native bind styles without importing optional upstream SDKs: PostgreSQL compiles `$1..$N` (`ParameterStyle.NUMERIC`), MySQL uses positional `?` (`ParameterStyle.QMARK`), `OracleSyncDriver` / `OracleAsyncDriver` set `_execution_parameter_style = ParameterStyle.NAMED_COLON`, BigQuery owns `bigquery` named-`@` parameters, and Spanner selects `spanner` named-`@` (GoogleSQL) or `spangres` numeric parameters [^src-extensions-sqlspec-bigquery-py] [^src-extensions-sqlspec-spanner-py].

## 2. Tenant Isolation (`rls.py`)

| Symbol | Responsibility |
|---|---|
| [`TenantScopeConfig` / `TenantPredicate`](../../../../../python/vertebra/db/rls.py)[^src-db-rls-py] | Frozen engine-neutral scope (`setting_name="app.tenant_id"`, `tenant_column="tenant_id"`, `parameter_cast=None`) and predicate (`table_alias=""`, `tenant_value`, `column_reference()`, ANSI `to_sql_fragment(placeholder="?")` applying optional `CAST(<placeholder> AS <type>)` to preserve column indexes). |
| [`SyncTenantConnectionScope` / `AsyncTenantConnectionScope`](../../../../../python/vertebra/db/rls.py)[^src-db-rls-py] | Sync/async context managers calling `driver.enter_tenant_scope(tenant_value, config)` on entry and guaranteeing `driver.exit_tenant_scope(config)` on exit; if reset raises, invokes `driver.evict_connection()` before re-raising so tainted sessions never return to a pool. |
| [`PostgreSQLCore`](../../../../../python/vertebra/db/adapters/postgres/core.py)[^src-postgres-tenant-core] | `build_session_guc_sql` binds `(setting_name, tenant_value, local)` in `SELECT set_config($1, $2, $3)`; `build_tenant_predicate_sql` renders `$N` with optional `::<type>` cast. |
| [`OracleCore`](../../../../../python/vertebra/db/adapters/oracle/core.py)[^src-oracle-tenant-core] | `build_session_context_sql` and `build_clear_context_sql` route `OracleConfig.context_package_proc` / `context_clear_proc` (`validate_identifier(..., allow_dots=True)`) to trusted PL/SQL procedures (`BEGIN <proc>(:namespace, :attribute, :value); END;`) and default `namespace="USERENV"` to `DBMS_SESSION.SET_IDENTIFIER(:value)` / `DBMS_SESSION.CLEAR_IDENTIFIER` so Oracle 26ai never fails with unprivileged `ORA-01031`. |

`BaseSyncDriver.apply_tenant_predicate` and its async counterpart refuse unsupported engines with native `NotSupportedError`. PostgreSQL sync and async adapters both compile session GUC SQL (`SELECT set_config($1, $2, $3)`) through `ParameterStyle.NUMERIC` `$N` binds and unwrap typed SQLSpec parameters before native `vertebra.db.adapters.postgres._native` transport. Oracle adapters bind the context setter and return a named predicate, propagating original setter exceptions unchanged.

BigQuery and Spanner's eight SQLSpec config/driver constructors reject a non-None `tenant_predicate` as their first executable statement, before base initialization, core access, config resolution, broker allocation, or native side effects.

Because Oracle `SYS_CONTEXT` and `USERENV.CLIENT_IDENTIFIER` survive `ROLLBACK`, [`SyncOracleDriver` / `AsyncOracleDriver`](../../../../../python/vertebra/db/adapters/oracle/driver.py)[^src-oracle-driver-py] (`enter_tenant_scope`, `exit_tenant_scope`, `evict_connection`) and [`OracleSessionManager`](../../../../../python/vertebra/extensions/ords/session.py)[^src-extensions-ords-session-py] (`build_attach_plsql`, `build_detach_plsql`, `acquire_scoped`, plus TTC `ECID` `set_session_attrs` piggyback) execute explicit clear procedures before pool release and permanently evict the physical session if detach or reset raises. Live Oracle `DBMS_SESSION.SET_CONTEXT` execution requires a trusted package associated with `CREATE CONTEXT` in the call stack, and no helper provisions RLS or VPD policies ([Oracle DBMS_SESSION reference](https://docs.oracle.com/en/database/oracle/oracle-database/26/arpls/DBMS_SESSION.html)).

### Generic Database Engine Purity

The AST gate scans `db/*.py` and `db/driver/*.py` for adapter imports, executable adapter-class use, literal adapter loading, and engine-specific SQL construction. It excludes docstrings, annotations, and engine metadata. The registry permits only module-level adapter config imports directly listed in `REGISTERED_CONFIG_TYPES`, their declarative tuple and annotation/type-alias uses, and guarded `TYPE_CHECKING` driver imports used in annotations/type aliases. `SCHEME_REGISTRY` derives URL schemes from that tuple. Runtime driver imports, engine-class branches, identity dispatch, and direct construction are forbidden.

Cloud SQL and AlloyDB transport dialers belong in `db.cloud` with dedicated registry branches. Polymorphic `config_cls.from_url`, `config.build_sync_driver`, `config.build_async_driver`, and `ensure_module(self.driver_module)` provide configuration-owned driver resolution across stable broker dialect IDs. [^src-db-registry-py]

## 3. Change Feed (`cdc.py`) & `SQLPostgresCheckpointStore`

| Symbol | Responsibility |
|---|---|
| [`ChangeEvent`](../../../../../python/vertebra/db/cdc.py)[^src-db-cdc-py] | `FrozenBaseStruct(frozen=True, gc=False, kw_only=True)`: `event_id`, `channel`, `operation`, `payload`, `spilled`. |
| `CDCConfig` | Engine-neutral frozen configuration: `channel="vertebra_events"`, `spill_threshold_bytes=7500`, `spill_prefix="cdc/spill"`, `max_history_size=1024`, `max_memory_spills=1024`. `max_memory_spills` must be at least `1`. |
| `ChangeFeed.publish_event(operation, payload)` | Assigns a monotonically increasing `event_id` guarded by `self._id_lock` (`threading.Lock`) and serializes with `encode_json_bytes`. Payloads strictly larger than the byte threshold spill to an attached `SyncObjectStore` or bounded in-memory `OrderedDict`; the wire envelope carries `spilled: true` and `spill_key` without the payload. Returns `(wire_envelope, ChangeEvent)` and appends to bounded replay history. |
| `ChangeFeed.hydrate_notification(envelope)` | Decodes with `decode_json`, restores inline payloads, or hydrates spills from `SyncObjectStore` or the memory cache. Successful memory hydration refreshes LRU recency. Store errors propagate directly; an evicted or unknown memory spill raises `KeyError("Evicted or unknown in-memory CDC spill id: <id>")`. |
| `ChangeFeed.replay_since(last_event_id)` | Returns buffered events newer than the id. |
| [`SyncPostgresNotificationSource`](../../../../../python/vertebra/db/adapters/postgres/notify.py)[^src-db-postgres-notify-py] / `AsyncPostgresNotificationSource` | Implements `SyncNotificationSource` / `AsyncNotificationSource` (`publish`, `subscribe`, `unsubscribe`, `listen`). With a `ChangeFeed`, publishes canonical `PUBLISH` envelopes containing `channel` and base64 `data_b64`; otherwise strings pass through and bytes use a `b64:` prefix. Subscription identifiers are validated. Sync and async drivers expose `listen_notifications(*, change_feed=None, queue_capacity=1024, reconnect=False)`. |
| `build_emit_message_sql` / `build_notify_sql` (static) | `build_emit_message_sql` returns `("SELECT pg_logical_emit_message($1, $2, $3)", (transactional, prefix, payload_bytes))`; `build_notify_sql` validates the channel and returns `("SELECT pg_notify($1, $2)", (channel, payload))`. |
| [`AsyncPostgresChangeStreamSource`](../../../../../python/vertebra/db/adapters/postgres/change_stream.py)[^src-db-postgres-change-stream-py] & [`SQLPostgresCheckpointStore`](../../../../../python/vertebra/db/adapters/postgres/change_stream.py) | Durable `AsyncChangeSource` over `AsyncPostgresReplication` (`PostgresChangeConfig` defaults to `proto_version = 1, streaming = False` and supports opt-in `proto_version = 2, streaming = True`): runs `PostgresCheckpointStore` (`MemoryPostgresCheckpointStore` or SQL-backed `SQLPostgresCheckpointStore` over `AsyncPostgreSQLDriver`, providing `ddl()`, async-locked `ensure_table()`, `load(identity_key)`, and optimistic versioned CAS `save(checkpoint, *, expected=...)` persisting `identity_key`, `commit_end_lsn`, `next_event_id`, and `version`) strictly before `acknowledge(lsn)`, raising `PostgresReplicationGapError` or `PostgresCheckpointConflictError` fail-closed. |
| [`OracleNotifyConfig` / `SyncOracleNotificationSource` / `AsyncOracleNotificationSource`](../../../../../python/vertebra/db/adapters/oracle/notify.py)[^src-db-oracle-notify-py] & [`AsyncOracleListener`](../../../../../crates/vertebra-oracle/src/notify.rs)[^src-vertebra-oracle-notify-rs] | Implements `SyncNotificationSource` / `AsyncNotificationSource` (`publish`, `subscribe`, `unsubscribe`, `listen`) plus `subscribe_aq`/`publish_aq`/`listen_aq`/`close`. Validates AQ queue identifiers (`^[A-Za-z_][A-Za-z0-9_$#]{0,127}$`, `ProgrammingError` `42602`), runs 1s-sliced server-blocking `DBMS_AQ.DEQUEUE` / TxEventQ iterations on a dedicated non-pooled Rust worker thread (`1024`-frame oldest-drop buffer), retries transient disconnects with exponential backoff, and hydrates optional `ChangeFeed` envelopes. |
| [`ChangeFeedSyncEventsBackend` / `ChangeFeedAsyncEventsBackend`](../../../../../python/vertebra/extensions/sqlspec/events.py)[^src-extensions-sqlspec-events-py] | Engine-neutral SQLSpec event backends support `publish`, `publish_many`, spill-hydrating `dequeue`, `ack`, `nack` redelivery, and `shutdown`. |
| [`SyncSpannerChangeStreamSource` / `AsyncSpannerChangeStreamSource`](../../../../../python/vertebra/db/adapters/spanner/change_stream.py)[^src-db-spanner-change-stream-py] | Implements [`SyncChangeSource` / `AsyncChangeSource`](../../../../../python/vertebra/db/driver/capabilities.py)[^src-db-driver-capabilities-py] with zero-argument `stream()` calls, parsing `DataChangeRecord`, `HeartbeatRecord`, and `ChildPartitionsRecord` payloads into `SpannerChangeStreamRecord` and `SpannerChildPartition` structs across GoogleSQL (`READ_<stream_name>`) and Spangres (`spanner.read_json_<stream_name>`), fanning out child partition readers and forwarding data changes into `ChangeFeed.publish_event()`. |
| [`SyncMongoDBChangeStreamSource` / `AsyncMongoDBChangeStreamSource`](../../../../../python/vertebra/db/adapters/mongodb/change_stream.py)[^src-db-mongodb-change-stream-py] | Implements `SyncChangeSource` / `AsyncChangeSource` over MongoDB `$changeStream` aggregation cursors (`MongoDBChangeConfig`, `fullDocument`, `fullDocumentBeforeChange`, `resumeAfter`/`startAfter`), optimistic CAS `MemoryMongoDBCheckpointStore`, reconnect on transient cursor failures, and `ChangeFeed` spill. |
| [`SyncMSSQLChangeStreamSource` / `AsyncMSSQLChangeStreamSource`](../../../../../python/vertebra/db/adapters/mssql/change_stream.py)[^src-db-mssql-change-stream-py] | Implements `SyncChangeSource` / `AsyncChangeSource` polling SQL Server Change Tracking (`CHANGETABLE(CHANGES ...)`), monotonic `sync_version` CAS checkpoints (`MemoryMSSQLCheckpointStore`, `MSSQLCheckpointConflictError`), and `ChangeFeed` spill. |
| [`SyncOracleChangeStreamSource` / `AsyncOracleChangeStreamSource`](../../../../../python/vertebra/db/adapters/oracle/change_stream.py)[^src-db-oracle-change-stream-py] | Implements `SyncChangeSource` / `AsyncChangeSource` polling Oracle Flashback Version Queries (`VERSIONS BETWEEN SCN`), monotonic SCN CAS checkpoints (`MemoryOracleCheckpointStore`, `OracleCheckpointStore`, `AsyncOracleCheckpointStore`, `OracleCheckpointConflictError(CheckpointConflictError)`), sync/async durable SQL and object-store checkpoint wiring, and `ChangeFeed` spill. |
| [`SyncSQLCheckpointStore` / `AsyncSQLCheckpointStore`](../../../../../python/vertebra/db/driver/change_stream.py)[^src-db-driver-change-stream-py] | Engine-neutral SQL optimistic CAS checkpoint stores supporting Oracle (`:1`), PostgreSQL (`$1`), SQLite (`?`), and DuckDB (`?`) resolved via `BaseDatabaseConfig.dialect_tag` without adapter imports. Persists canonical sorted JSON payloads (`DurableCheckpoint` or adapter checkpoint structs), validates column/payload metadata integrity on `load(stream_key, /)` (`DataError` on divergence), and raises `CheckpointConflictError(SerializationFailure)` on CAS races. |
| [`SyncObjectStoreCheckpointStore` / `AsyncObjectStoreCheckpointStore`](../../../../../python/vertebra/db/driver/change_stream.py)[^src-db-driver-change-stream-py] | ETag-CAS object-store checkpoint stores backed by `SyncObjectStore` / `AsyncObjectStore` (`if_not_exists=True` on create, `if_match=etag` on update) with bounded 3-retry `head -> get -> head` ETag consistency verification on `load(stream_key, /)`, path traversal validation, and fail-closed `CheckpointConflictError` when tracked ETags are absent or stale. |
| [`SyncMySQLChangeStreamSource` / `AsyncMySQLChangeStreamSource`](../../../../../python/vertebra/db/adapters/mysql/change_stream.py)[^src-db-mysql-change-stream-py] | Implements `SyncChangeSource` / `AsyncChangeSource` polling MySQL/MariaDB `SHOW BINLOG EVENTS` (resolving initial file via `SHOW BINARY LOG STATUS` with legacy fallback, tracking `Rotate` events and `(log_file, position)`), CAS checkpoints (`MemoryMySQLCheckpointStore`, `MySQLCheckpointConflictError`), and `ChangeFeed` spill. |

Unit tests verify the MongoDB, MSSQL, Oracle, and MySQL change-stream protocol/SQL builders and CAS checkpoint semantics offline against test doubles; live vendor change-stream runs require Docker containers or external servers configured with replica sets, Change Tracking, Flashback undo retention, or binary logging.

Replay history buffers up to `max_history_size` events. Without an object store, spill payloads use an LRU cache bounded by `max_memory_spills`; publication evicts the least recently used spill when the bound is exceeded. Hydration refreshes recency, and an evicted envelope fails explicitly instead of returning an empty payload.

Store keys use `spill_prefix.rstrip("/")`: a non-empty normalized prefix yields `<prefix>/<event_id>.json`, and an empty prefix yields `<event_id>.json`. Publication and hydration without an explicit `spill_key` apply the same normalization. `SyncObjectStore.get()` exceptions, including missing-object errors, reach the caller unchanged. PostgreSQL logical replication settings belong to `PostgresChangeConfig`, notification channels pass directly to `subscribe(channels)`, and `CDCConfig` holds spill and replay settings.

### Native PostgreSQL Session Ownership

`PostgresReplicationConnection::into_stream` initializes feedback from its connection-owned successful START LSN. Received, published, and acknowledged Commit ends are tracked separately; flush/apply never advance from `wal_end`. At most 1024 published Commits await acknowledgement. Reader admission pauses at capacity while periodic status writes continue; only parsed keepalive reply requests can trigger immediate responses. [^src-postgres-stream-rs]

`next()` allows one pending receiver or held delivery lease. Dropping a pending future releases the reservation; dropping a held lease restores the same record before later FIFO records. Explicit `shutdown()` fences publication, clears session-owned records, and uses one absolute deadline for final feedback, frontend CopyDone, backend CopyDone/CommandComplete/ReadyForQuery and socket closure. `cancel()` requests synchronous fencing and worker abortion without requiring a runtime; caller-owned leases keep valid borrows until consumed or dropped. Natural clean CopyDone closes transport while preserving decoded records for draining and publication. `wait_closed()` supports multiple cancellation-safe waiters and preserves the first terminal error. Frame-boundary transport loss is handled by [`ReplicationSupervisor`](../../../../../crates/vertebra-postgres/src/replication/supervisor.rs)[^src-postgres-supervisor-rs]; truncated frames and unfinished transactions at normal CopyDone are protocol errors. [^src-postgres-stream-rs]

`ReplicationProtocolOptions` defaults to `proto_version = 1, streaming = false` and rejects `streaming = true` with `proto_version = 1`. When opted into `proto_version = 2, streaming = true`, `START_REPLICATION` negotiates `streaming 'on'` and [`PgOutputDecoder`](../../../../../crates/vertebra-postgres/src/replication/pgoutput.rs)[^src-postgres-pgoutput-rs] tracks up to `DEFAULT_MAX_STREAMING_TXS = 1024` interleaved in-progress transactions across `StreamStart` (`'S'`), `StreamStop` (`'E'`), `StreamCommit` (`'c'`), and `StreamAbort` (`'A'`) frames, carrying `stream_xid` on `ReplicationDedupKey`.

## 4. DataFusion Federation Adapter (`adapters/datafusion/`) & Executable `ApexFederatedQuery`

| Symbol | Responsibility |
|---|---|
| `ARROW_STREAM_MEDIA_TYPE` | `"application/vnd.apache.arrow.stream"`, also exposed as `DataFusionEngine.ARROW_STREAM_MEDIA_TYPE`. |
| `DataFusionMode` | `Literal["in_process"]` (`pgwire_fdw` and `host:port` endpoints raise `ImproperConfigurationError`). |
| [`TableRegistration`](../../../../../python/vertebra/db/adapters/datafusion/config.py)[^src-db-datafusion-config-py] | Frozen redacted struct (`name`, `uri`, `format` across `parquet`, `vortex`, `arrow`, `csv`, `ndjson`, `duckdb`, `postgres`, `oracle`, `bigquery`, `snowflake`, `spanner`, `iceberg`, `ducklake`, plus `table_partition_cols`, `file_extension`, `storage_options`, `snapshot_id`, `source_table`, `catalog_uri`); `__repr__` redacts URI credentials, sensitive query keys (`REDACTED_URI_QUERY_KEYS`), and `storage_options` values. |
| `DataFusionConfig` | `BaseDatabaseConfig` subclass (`url_schemes = ("datafusion",)`, `from_url`, `pool_key`, `build_sync_driver`, `build_async_driver`) resolved polymorphically via [`DatabaseRegistry`](../../../../../python/vertebra/db/registry.py)[^src-db-registry-py] and `provide_driver`. Validates `scheme == "datafusion"` (when present), `path in {"", "/"}`, `parse_qsl(..., keep_blank_values=True)`, `mode="in_process"`, `target_partitions >= 1`, and `memory_limit_mb >= 1`. |
| [`DataFusionCore`](../../../../../python/vertebra/db/adapters/datafusion/core.py)[^src-db-datafusion-core-py] | Builds the `SessionContext` from `target_partitions` and `memory_limit_mb` (`build_session_context`), constructs native `datafusion.object_store` backends (`AmazonS3`, `GoogleCloud`, `MicrosoftAzure`, `Http`, `LocalFileSystem`) via `build_native_object_store`, resolves partition column types (`_resolve_partition_cols`), registers partitioned Parquet/CSV/JSON prefixes via `register_listing_source` (`register_listing_table`, `CsvReadOptions`, `register_json`) with `SyncObjectStore` fallback (`register_store_source`, `register_store_parquet`) and path-traversal/NUL validation, opens `vertebra.db.lake` datasets (`open_lake_dataset`, `register_lake_source`), normalizes Arrow inputs (`coerce_arrow_table`), and formats parameterized planner explain output (`format_explain_plan`). |
| [`RelationalTableDataset` / `LakeTableDataset` / `RelationalPredicateTranslator` / `AsyncDriverStreamBridge`](../../../../../python/vertebra/db/adapters/datafusion/providers.py)[^src-db-datafusion-providers-py] | Pushdown `pyarrow.dataset.Dataset` providers registered via `SessionContext.register_dataset`. `RelationalPredicateTranslator` uses a zero-dependency recursive-descent parser over `pyarrow.compute.Expression` to emit dialect-parameterized SQL (`oracle` `:1`, `postgres`/`duckdb`/`spangres` `$1`, `bigquery`/`spanner` `@pN`, `snowflake` `?`) and fails closed to exact PyArrow `residual_filter` evaluation when any conjunct cannot be pushed. Streams batches lazily inside `pa.RecordBatchReader.from_batches` via `__arrow_c_stream__` (`0` remote SQL queries on `explain_plan`, early-stop cursor close under `GlobalLimitExec`), with per-invocation `AsyncDriverStreamBridge` scopes preventing event-loop deadlocks. `LakeTableDataset` wraps `vertebra.db.lake` Iceberg and DuckLake tables with lazy batch streaming and `snapshot_id` time travel. |
| [`DataFusionEngine`](../../../../../python/vertebra/db/adapters/datafusion/driver.py)[^src-db-datafusion-driver-py] | Unified federated session API (`register_object_store`, `register_table`, `register_lake_table`, `register_relational_table`, `register_arrow_table`, `register_store_source`, `explain_plan`, `aexplain_plan`, `execute_arrow`, `aexecute_arrow`, `execute_dicts`, `stream_arrow_ipc`, `astream_arrow_ipc`, `close`) with lazy `SessionContext` replay, sync-on-running-loop deadlock guard for `AsyncDatabaseDriver`, and owned driver/catalog/bridge cleanup. |
| [`ApexFederatedSource` / `ApexFederatedQuery`](../../../../../python/vertebra/extensions/ords/apex/bridge.py)[^src-extensions-ords-apex-bridge-py] | Registers relational (`oracle`, `postgres`, `duckdb`, `bigquery`, `snowflake`, `spanner`), lakehouse (`iceberg`, `ducklake`), file/object-store (`parquet`, `csv`, `ndjson`), and `arrow` sources directly into `DataFusionEngine` (with userinfo/credential/presigned-query redaction in `ApexFederatedSource.__repr__`). `_compile_apex_binds` lexes SQL skipping `'...'`/`E'...'`/`$$...$$`/`$tag$...$tag$` literals, `"..."` quoted identifiers, `--` and nested `/* ... */` comments, and `::type` casts while rewriting `:BIND` placeholders (supporting `$`/`#` item names via safe synthetic `$__vtb_bind_<n>` parameters and unambiguous case-insensitive `page_items` lookup) into DataFusion `param_values` with authoritative system binds (`APP_ID`, `APP_PAGE_ID`, `APP_SESSION`, `APP_USER`) taking precedence over `page_items`, recording only referenced logical binds in `plan["session_binds"]`, and failing closed on unbound/ambiguous `:TOKEN` or unterminated literals/comments. Exposes context-manager lifecycle (`__enter__`/`__exit__`/`close`), `build_federated_plan`, `abuild_federated_plan`, `execute_arrow`, `aexecute_arrow`, `stream_arrow_ipc`, and `astream_arrow_ipc`. |

[^src-extensions-sqlspec-adapters-py]: `python/vertebra/extensions/sqlspec/driver/base.py` — SQLSpec native pipeline dispatch and sequential stack execution.
[^src-db-duckdb-pipeline-py]: `python/vertebra/db/adapters/duckdb/driver.py::SyncDuckDBPipeline` — Delayed-commit SyncDuckDBPipeline and AsyncDuckDBPipeline with savepoint nesting.
[^src-db-arrow-py]: `python/vertebra/db/arrow.py` — Fail-loud ArrowCursor, write_arrow_shm, read_arrow_shm, and Arrow C Stream export.
[^src-vertebra-py-db-rs]: `crates/vertebra-py/src/db/cursor.rs` — Native ArrowCursor.__arrow_c_stream__ PyCapsule export.
[^src-db-cdc-py]: `python/vertebra/db/cdc.py` — Engine-neutral ChangeFeed with locked _next_id increments and spill hydration.
[^src-db-rls-py]: `python/vertebra/db/rls.py` — TenantScopeConfig, TenantPredicate, and reset-or-evict tenant scopes.
[^src-db-datafusion-config-py]: `python/vertebra/db/adapters/datafusion/config.py` — DataFusionConfig and TableRegistration.
[^src-db-datafusion-core-py]: `python/vertebra/db/adapters/datafusion/core.py` — DataFusionCore session builder, source registration, and explain helpers.
[^src-db-datafusion-driver-py]: `python/vertebra/db/adapters/datafusion/driver.py` — DataFusionEngine federated Arrow SessionContext.
[^src-db-datafusion-providers-py]: `python/vertebra/db/adapters/datafusion/providers.py::RelationalTableDataset` — Pushdown RelationalTableDataset, LakeTableDataset, predicate translator, and async stream bridge.
[^src-extensions-ords-apex-bridge-py]: `python/vertebra/extensions/ords/apex/bridge.py::ApexFederatedQuery` — Executable ApexFederatedQuery with safe :BIND to $BIND compilation and DataFusion Arrow streaming.
[^src-db-registry-py]: `python/vertebra/db/registry.py` — Polymorphic DatabaseRegistry URL and config resolution.
[^src-db-driver-capabilities-py]: `python/vertebra/db/driver/capabilities.py` — Sync/Async pipeline and change-source capability protocols.
[^src-db-driver-change-stream-py]: `python/vertebra/db/driver/change_stream.py::SyncSQLCheckpointStore` — Dialect-neutral SQL and ETag-CAS object-store durable CDC checkpoint stores.
[^src-db-postgres-notify-py]: `python/vertebra/db/adapters/postgres/notify.py` — PostgreSQL notification transport and logical message builders.
[^src-extensions-sqlspec-events-py]: `python/vertebra/extensions/sqlspec/events.py` — Engine-neutral SQLSpec change-feed event backends.
[^src-db-spanner-change-stream-py]: `python/vertebra/db/adapters/spanner/change_stream.py` — Spanner readers, constructor-bound stream defaults, record parsing, and child-partition scheduling.
[^src-extensions-sqlspec-bigquery-py]: `python/vertebra/extensions/sqlspec/adapters/bigquery/driver.py` — BigQuery SQLSpec native statement defaults and session execution.
[^src-extensions-sqlspec-spanner-py]: `python/vertebra/extensions/sqlspec/adapters/spanner/driver.py` — Spanner SQLSpec parser and native parameter defaults.
[^src-postgres-tenant-core]: `python/vertebra/db/adapters/postgres/core.py` — PostgreSQL tenant and session SQL builders.
[^src-postgres-pipeline-py]: `python/vertebra/db/adapters/postgres/pipeline.py` — SyncPostgresPipeline and AsyncPostgresPipeline unified exit contract.
[^src-sqlite-pipeline-py]: `python/vertebra/db/adapters/sqlite/driver.py::SyncSQLitePipeline` — SyncSQLitePipeline and AsyncSQLitePipeline unified exit contract.
[^src-mysql-pipeline-py]: `python/vertebra/db/adapters/mysql/driver.py::SyncMySQLPipeline` — SyncMySQLPipeline and AsyncMySQLPipeline unified exit contract.
[^src-mssql-pipeline-py]: `python/vertebra/db/adapters/mssql/driver.py::SyncMSSQLPipeline` — SyncMSSQLPipeline and AsyncMSSQLPipeline unified exit contract.
[^src-oracle-tenant-core]: `python/vertebra/db/adapters/oracle/core.py` — Oracle VPD trusted-package and SET_IDENTIFIER context SQL builders.
[^src-oracle-pipeline-py]: `python/vertebra/db/adapters/oracle/pipeline.py` — SyncOraclePipeline and AsyncOraclePipeline delayed-commit batching.
[^src-oracle-driver-py]: `python/vertebra/db/adapters/oracle/driver.py` — SyncOracleDriver and AsyncOracleDriver VPD reset-or-evict pool hooks.
[^src-db-oracle-notify-py]: `python/vertebra/db/adapters/oracle/notify.py` — OracleNotifyConfig and Sync/AsyncOracleNotificationSource TxEventQ / DBMS_AQ streaming.
[^src-vertebra-oracle-notify-rs]: `crates/vertebra-oracle/src/notify.rs` — Dedicated AsyncOracleListener DBMS_AQ.DEQUEUE worker pump.
[^src-extensions-ords-session-py]: `python/vertebra/extensions/ords/session.py` — OracleSessionManager ORDS/APEX VPD propagation and ECID piggyback.
[^src-postgres-pgoutput-rs]: `crates/vertebra-postgres/src/replication/pgoutput.rs::PgOutputDecoder` — Incremental `pgoutput` v1/v2 streaming decoder, transaction records, and bounded queue.
[^src-postgres-stream-rs]: `crates/vertebra-postgres/src/replication/stream.rs::ReplicationSession` — Bounded replication session, publication leases and shutdown.
[^src-postgres-supervisor-rs]: `crates/vertebra-postgres/src/replication/supervisor.rs::ReplicationSupervisor` — Generation-fenced reconnect supervision and identity verification.
[^src-db-postgres-change-stream-py]: `python/vertebra/db/adapters/postgres/change_stream.py::AsyncPostgresChangeStreamSource` — Durable PostgreSQL CDC source with MemoryPostgresCheckpointStore and SQLPostgresCheckpointStore.
[^src-db-mongodb-change-stream-py]: `python/vertebra/db/adapters/mongodb/change_stream.py::SyncMongoDBChangeStreamSource` — MongoDB `$changeStream` sync/async sources and optimistic CAS checkpoints.
[^src-db-mssql-change-stream-py]: `python/vertebra/db/adapters/mssql/change_stream.py::SyncMSSQLChangeStreamSource` — MSSQL Change Tracking `CHANGETABLE(CHANGES ...)` sync/async sources and checkpoints.
[^src-db-oracle-change-stream-py]: `python/vertebra/db/adapters/oracle/change_stream.py::SyncOracleChangeStreamSource` — Oracle Flashback `VERSIONS BETWEEN SCN` sync/async sources and checkpoints.
[^src-db-mysql-change-stream-py]: `python/vertebra/db/adapters/mysql/change_stream.py::SyncMySQLChangeStreamSource` — MySQL/MariaDB `SHOW BINLOG EVENTS` sync/async sources and checkpoints.
