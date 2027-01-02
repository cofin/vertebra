---
type: Guide
title: Database Drivers & Cloud Dialers
description: Per-adapter database and cache contracts, standalone driver wheels, shared Rust transport and Arrow SHM bridges, cloud IAM token providers, and Cloud SQL, AlloyDB, AWS, and Azure dialers.
status: stable
tags:
  - database
  - postgres
  - oracle
  - cloud-sql
  - alloydb
  - aws-rds
  - azure-entra
  - shm
generated:
  by: flow/0.30.1
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:executor
    at: "2027-01-02T02:25:00Z"
    commit: "4ad1d2188"
  - by: agent:executor
    at: "2026-12-19T18:45:00Z"
    commit: "48cc1425"
  - by: agent:executor
    at: "2026-12-17T23:30:00Z"
    commit: "cd553e2a4"
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 30416beb
  - by: agent:flow-executor
    at: "2026-11-21T21:06:00Z"
    commit: 06e99fbf
  - by: agent:flow-executor
    at: "2026-11-21T01:18:00Z"
    commit: 06e99fbf
  - by: agent:flow-executor
    at: "2026-11-19T03:10:00Z"
    commit: 6f76f8a7
  - by: agent:flow-executor
    at: "2026-11-17T01:22:00Z"
    commit: 5a833832
  - by: agent:flow-completion
    at: "2026-11-14T21:38:00Z"
    commit: c526639f
  - by: agent:flow-executor
    at: "2026-11-14T20:49:30Z"
    commit: c526639f
  - by: agent:flow-setup
    at: "2026-11-14T18:43:00Z"
    commit: 1b191388
sources:
  - id: db-wire
    resource: repo:crates/vertebra-db/src/wire_encode.rs::RowWireEncoder
    title: Native row projection
  - id: duck-reuse
    resource: repo:crates/vertebra-duckdb/src/exec.rs::prepare_cached
    title: DuckDB cached statements
  - id: duck-options
    resource: repo:python/vertebra/db/adapters/duckdb/config.py
    title: DuckDB extension and statement-cache defaults
  - id: sqlite-epoch
    resource: repo:crates/vertebra-sqlite/src/worker.rs::schema_epoch
    title: SQLite schema invalidation
  - id: plan-cache
    resource: repo:crates/vertebra-db/src/plan_cache.rs::PlanLruCache
    title: Bounded query plans
  - id: src-vertebra-db-src-sync-util-rs
    resource: repo:crates/vertebra-db/src/sync_util.rs::lock_state
    title: Pure-Rust poison-recovering mutex lock helper
  - id: src-vertebra-db-src-errors-rs
    resource: repo:crates/vertebra-db/src/errors.rs::DbErrorClass
    title: Pure-Rust DbErrorClass and SQLSTATE classification helpers
  - id: blocking-db
    resource: repo:crates/vertebra-core/src/py_async/mod.rs::spawn_blocking_completion
    title: Blocking tasks and loop completion
  - id: queue-dialect
    resource: repo:python/vertebra/db/driver/sql_queue.py::SqlQueueDialect
    title: SQL queue dialects
  - id: pg-uuid
    resource: repo:crates/vertebra-postgres/src/python_values.rs
    title: PostgreSQL value projection
  - id: src-vertebra-core-src-shm-rs
    resource: repo:crates/vertebra-core/src/shm.rs
    title: ShmRegion and ShmCapsule shared-memory primitives
  - id: src-vertebra-core-src-proto-rs
    resource: repo:crates/vertebra-core/src/proto.rs
    title: Zero-dependency Protobuf v3 wire helpers
  - id: src-vertebra-db-src-lib-rs
    resource: repo:crates/vertebra-db/src/lib.rs
    title: Explicit vertebra-db Rust crate exports
  - id: src-vertebra-db-src-arrow-ffi-rs
    resource: repo:crates/vertebra-db/src/arrow_ffi.rs
    title: Shared Arrow FFI extraction and decode_arrow_ipc / decode_arrow_ipc_or_vtbarrow helpers
  - id: src-vertebra-db-src-arrow-stream-rs
    resource: repo:crates/vertebra-db/src/arrow_stream.rs::ArrowStreamSource
    title: Engine-neutral pure-Rust ArrowStreamSource and ArrowStreamBlockingReader
  - id: src-vertebra-db-src-arrow-c-abi-rs
    resource: repo:crates/vertebra-db/src/arrow_c_abi.rs::export_stream_ffi
    title: Pure-Rust Arrow C Data Interface, C Stream Interface, and IPC Bytes boundaries
  - id: src-vertebra-db-src-cancel-rs
    resource: repo:crates/vertebra-db/src/cancel.rs::CancelHandle
    title: Transport-independent BoxFuture, CancelHandle, and TransportError primitives
  - id: src-vertebra-db-src-arrow-shm-rs
    resource: repo:crates/vertebra-db/src/arrow_shm.rs
    title: Shared-memory Arrow IPC writers and unregistered regions
  - id: src-vertebra-db-src-connection-rs
    resource: repo:crates/vertebra-db/src/connection.rs
    title: TransportStream, TlsMode, EndpointTarget, and Connection traits
  - id: src-vertebra-db-src-py-async-rs
    resource: repo:crates/vertebra-db/src/py_async.rs
    title: Per-extension event-loop completion drainer and ShmCapsule bridge
  - id: src-vertebra-db-src-py-bytes-rs
    resource: repo:crates/vertebra-db/src/py_bytes.rs
    title: Shared Python bytes, bytearray, and C-contiguous buffer extraction helpers
  - id: src-vertebra-db-src-py-cursor-rs
    resource: repo:crates/vertebra-db/src/py_cursor.rs
    title: Shared PEP 249 buffered cursor state, execution guards, and tuple converters (re-exporting pure-Rust plan_cache and sync_util)
  - id: src-vertebra-resp-src-py-commands-rs
    resource: repo:crates/vertebra-resp/src/py_commands.rs
    title: Shared PyO3 RESP command builders, executors, and reply converters for Redis and Valkey
  - id: src-vertebra-db-src-dialer-rs
    resource: repo:crates/vertebra-db/src/dialer.rs
    title: Zero-sidecar Cloud SQL, AlloyDB, AWS RDS, Aurora DSQL, and Azure Entra dialers plus AWS RDS Root CAs
  - id: src-dialer-base-py
    resource: repo:python/vertebra/db/cloud/_common.py
    title: Shared _BaseGCPDialer, EphemeralCertBundle, and VALID_GCP_IP_TYPES primitives
  - id: src-dialer-aws-py
    resource: repo:python/vertebra/db/cloud/aws.py
    title: Python SyncAWSRDSDialer, AsyncAWSRDSDialer, SyncAWSAuroraDSQLDialer, and AsyncAWSAuroraDSQLDialer
  - id: src-dialer-azure-py
    resource: repo:python/vertebra/db/cloud/azure.py
    title: Python SyncAzureEntraDialer and AsyncAzureEntraDialer TLS and token dialers
  - id: src-vertebra-postgres-src-lib-rs
    resource: repo:crates/vertebra-postgres/src/lib.rs
    title: Standalone vertebra.db.adapters.postgres._native free-threaded extension exports
  - id: src-postgres-driver-py
    resource: repo:python/vertebra/db/adapters/postgres/driver.py
    title: PostgreSQL SyncPostgreSQLDriver and AsyncPostgreSQLDriver drivers
  - id: src-vertebra-mysql-src-lib-rs
    resource: repo:crates/vertebra-mysql/src/lib.rs
    title: Native MySQL and MariaDB binary wire extension crate
  - id: src-vertebra-oracle-src-lib-rs
    resource: repo:crates/vertebra-oracle/src/lib.rs
    title: Standalone vertebra.db.adapters.oracle._native gil_used=false PyO3 extension exports
  - id: src-oracle-driver-py
    resource: repo:python/vertebra/db/adapters/oracle/driver.py
    title: Python SyncOracleDriver and AsyncOracleDriver in driver.py
  - id: src-oracle-pipeline-py
    resource: repo:python/vertebra/db/adapters/oracle/pipeline.py
    title: Delayed-commit SyncOraclePipeline and AsyncOraclePipeline
  - id: src-bigquery-object-tables-py
    resource: repo:python/vertebra/db/adapters/bigquery/object_tables.py
    title: BigQuery ObjectRef and ObjectTableConfig domain helpers
  - id: src-spanner-mutations-py
    resource: repo:python/vertebra/db/adapters/spanner/mutations.py
    title: Spanner StalenessBound, Mutation, and MutationGroup structs
  - id: src-mssql-driver-py
    resource: repo:python/vertebra/db/adapters/mssql/driver.py
    title: Python SyncMSSQLDriver and AsyncMSSQLDriver over vertebra.db.adapters.mssql._native
  - id: src-vertebra-mssql-arrow-export
    resource: repo:crates/vertebra-mssql/src/arrow_export.rs::column_to_arrow_field
    title: MSSQL typed Arrow export (Decimal128, Time64(Nanosecond), FixedSizeBinary(16) arrow.uuid)
  - id: src-vertebra-mssql-bulk-load
    resource: repo:crates/vertebra-mssql/src/bulk_load.rs::MssqlColumnReader
    title: MSSQL BulkLoad Arrow column reader with arrow.uuid Guid binding and 100ns Time64 formatting
  - id: src-vertebra-duckdb-src-client-rs
    resource: repo:crates/vertebra-duckdb/src/client.rs
    title: Native DuckDB 2.0 PyO3 client wrappers paired with inner.rs, exec.rs, values.rs, sql.rs, cursor.rs, and broker.rs
  - id: src-duckdb-driver-py
    resource: repo:python/vertebra/db/adapters/duckdb/driver.py
    title: SyncDuckDBDriver and AsyncDuckDBDriver native DuckDB 2.0 adapters
  - id: src-vertebra-sqlite-src-lib-rs
    resource: repo:crates/vertebra-sqlite/src/lib.rs
    title: Native SQLite PyO3 client, WAL worker pool, and Arrow SHM bridge
  - id: src-vertebra-snowflake-src-lib-rs
    resource: repo:crates/vertebra-snowflake/src/lib.rs
    title: Native Snowflake SQL REST API v2, key-pair JWT/OAuth/MFA auth, and origin-isolated Arrow IPC extension crate
  - id: src-snowflake-driver-py
    resource: repo:python/vertebra/db/adapters/snowflake/driver.py
    title: SyncSnowflakeDriver and AsyncSnowflakeDriver pure-Rust Snowflake adapters
  - id: src-sqlite-driver-py
    resource: repo:python/vertebra/db/adapters/sqlite/driver.py
    title: SyncSQLiteDriver and AsyncSQLiteDriver in driver.py
  - id: src-redis-driver-py
    resource: repo:python/vertebra/db/adapters/redis/driver.py
    title: SyncRedisDriver and AsyncRedisDriver in driver.py
  - id: src-valkey-driver-py
    resource: repo:python/vertebra/db/adapters/valkey/driver.py
    title: SyncValkeyDriver and AsyncValkeyDriver in driver.py
  - id: src-datafusion-core-py
    resource: repo:python/vertebra/db/adapters/datafusion/core.py
    title: DataFusionCore session builder, source registration, and explain helpers
  - id: src-datafusion-driver-py
    resource: repo:python/vertebra/db/adapters/datafusion/driver.py
    title: DataFusionEngine federated Arrow session context
  - id: src-vertebra-py-src-errors-rs
    resource: repo:crates/vertebra-py/src/errors.rs
    title: Canonical DatabaseError and multi-base cloud exception hierarchy
  - id: src-db-init-py
    resource: repo:python/vertebra/db/__init__.py
    title: Lazy engine-agnostic vertebra.db public exports
  - id: src-db-registry-py
    resource: repo:python/vertebra/db/registry.py
    title: Declarative DatabaseRegistry URL parsing and pool deduplication
  - id: src-db-driver-init-py
    resource: repo:python/vertebra/db/driver/__init__.py
    title: SyncDatabaseDriver and AsyncDatabaseDriver base hierarchy
  - id: src-db-driver-common-py
    resource: repo:python/vertebra/db/driver/_common.py
    title: CommonDriverMixin shared checkout broker lease, trace annotation, and row hydration helpers
  - id: src-db-driver-resp-py
    resource: repo:python/vertebra/db/driver/resp.py
    title: Shared RESP3 ClusterRedirect, PubSubMessage, CRC16-XMODEM, and RESP3Error helpers
  - id: src-db-driver-resp-queue-scripts-py
    resource: repo:python/vertebra/db/driver/resp_queue.py
    title: Shared Redis and Valkey Lua scripts for RESP queue stores
  - id: src-db-driver-cloud-auth-py
    resource: repo:python/vertebra/db/cloud/_common.py
    title: DatabaseTokenProvider, TokenSnapshot, and Azure scope constants
  - id: src-db-driver-auth-http-py
    resource: repo:python/vertebra/db/cloud/_common.py
    title: Cloud credential HTTP validation, redirect refusal, and AWS profile helpers
  - id: src-db-driver-aws-auth-py
    resource: repo:python/vertebra/db/cloud/aws.py
    title: AWSRDSIAMTokenProvider and AWSAuroraDSQLIAMTokenProvider
  - id: src-db-driver-entra-auth-py
    resource: repo:python/vertebra/db/cloud/azure.py
    title: AzureEntraTokenProvider OAuth2, WIF, Managed Identity, and IMDS provider
  - id: src-db-driver-capabilities-py
    resource: repo:python/vertebra/db/driver/capabilities.py
    title: Runtime-checkable driver capability protocols
  - id: src-tests-integration-db-conformance-py
    resource: repo:tests/integration/db/test_driver_conformance.py
    title: Cross-driver acceptance and conformance suite
  - id: src-module-loader
    resource: repo:python/vertebra/utils/module_loader.py::ensure_module
    title: Dynamic optional dependency loader and MissingDependencyError
  - id: src-packaging-extras-gate
    resource: repo:tools/scripts/check_extras.py
    title: Packaging extras gate verifying ensure_module optional imports against pyproject.toml extras
  - id: src-tests-cockroachdb-live-py
    resource: repo:tests/integration/db/test_cockroachdb_live.py
    title: Opt-in CockroachDB container integration suite
  - id: src-tests-gcp-cloud-db-live-py
    resource: repo:tests/integration/db/test_gcp_cloud_db_live.py
    title: Opt-in live GCP Cloud SQL, AlloyDB, BigQuery, and Spanner integration suite
  - id: src-tests-multicloud-live-py
    resource: repo:tests/integration/db/test_multicloud_and_named_instance_live.py
    title: Opt-in live AWS RDS/Aurora DSQL, Azure Entra FEDAUTH, and MSSQL named-instance suite
---

# Database Drivers & Cloud Dialers

<!-- truth: start -->
- **Per-Adapter Layout (`python/vertebra/db/adapters/<engine>/`)**: All ten client/embedded adapters (`postgres`, `mysql`, `sqlite`, `oracle`, `mssql`, `duckdb`, `bigquery`, `spanner`, `redis`, `valkey`) define sync and async drivers in `driver.py`, alongside `config.py`, `core.py`, and engine-specific modules (`pipeline.py`, `object_tables.py`, `mutations.py`, `notify.py`). Embedded `datafusion` uses `DataFusionCore` (`mode="in_process"`), and `vertebra.db` lazily exports only engine-agnostic bases, dialers, `ArrowCursor`, `DatabaseRegistry`, CDC, and RLS primitives [^src-db-init-py] [^src-datafusion-core-py].
- **Cursor Surface, Single-Call Methods & Shared Driver Mixins (`db/driver/`)**: Every SQL driver exposes `cursor()` returning the extension's PEP 249-shaped cursor. SQLite, DuckDB, PostgreSQL, and Oracle call `fetch_rows`, `fetch_dicts`, `fetch_value`, or `execute_dml` directly for query methods; MySQL, MSSQL, Spanner, and BigQuery run queries on the cursor. `CommonDriverMixin` (`_common.py`) attaches per-connection checkout broker leases for network pools (embedded SQLite and DuckDB take none). `db/driver/resp.py` delegates RESP3 CRC16/slot/redirect helpers to native `_valkey` or `_redis` extensions, `db/driver/resp_queue.py` holds RESP queue Lua scripts, and `db/cloud/_common.py`, `db/cloud/aws.py`, and `db/cloud/azure.py` implement token provider contracts, redirect-refusing HTTP validation, and AWS RDS, Aurora DSQL, and Azure Entra token providers [^src-db-driver-common-py] [^src-db-driver-resp-py] [^src-db-driver-resp-queue-scripts-py] [^src-db-driver-cloud-auth-py] [^src-db-driver-auth-http-py] [^src-db-driver-aws-auth-py] [^src-db-driver-entra-auth-py].
- **Companion Wheels & Shared Rust Helpers**: Optional driver wheels (`vertebra.db.adapters.postgres._native`, `_mysql`, `_oracle`, `_mssql`, `_duckdb`, `_sqlite`, `_bigquery`, `_databricks`, `_db2`, `_mongodb`, `_snowflake`, `_spanner`, `_sybase`, `_redis`, `_valkey`) load through `ensure_module` (raising `MissingDependencyError` with `vertebra-core[<extra>]`). `vertebra-db` centralizes stream transport (`connection.rs`), per-extension completion drainers (`py_async.rs`), `ShmCapsule` `ArrowCursor` handoff (`arrow_shm.rs`), Arrow FFI/IPC decoding (`arrow_ffi.rs::decode_arrow_ipc_or_vtbarrow`), buffer extraction (`py_bytes.rs`), cursor guards and tuple builders (`py_cursor.rs`), civil date conversion (`civil.rs`), and SQL comment stripping (`sql_text.rs`), while `vertebra-resp::py_commands` shares RESP command bindings across `_redis` and `_valkey`; `postgres`, `mysql`, `redis`, and `valkey` reject `memory://` [^src-module-loader] [^src-vertebra-db-src-connection-rs] [^src-vertebra-db-src-py-async-rs] [^src-vertebra-db-src-arrow-ffi-rs] [^src-vertebra-db-src-py-bytes-rs] [^src-vertebra-db-src-py-cursor-rs] [^src-vertebra-resp-src-py-commands-rs].
- **Cloud Wire Extensions & Dialers**: `vertebra-postgres` handles CockroachDB (`--cluster=<id>`, `RESET ALL`, `SAVEPOINT cockroach_restart`) and AlloyDB (`v1beta`/`v1alpha` fallback, PSC DNS precedence, `MetadataExchangeResponse`). [`dialer.rs`](../../../../../crates/vertebra-db/src/dialer.rs)[^src-vertebra-db-src-dialer-rs] and `vertebra.db.cloud` bundle 114 AWS RDS Root CAs alongside Cloud SQL, AlloyDB, AWS RDS/Aurora DSQL, and Azure Entra dialers. CockroachDB has an opt-in container suite (`test_cockroachdb_live.py`, `vtb_cockroachdb_config`), while live cloud dialers and MSSQL `[MC-SQLR]` named instances have env-gated opt-in suites (`test_gcp_cloud_db_live.py`, `test_multicloud_and_named_instance_live.py`) and remain unverified against live cloud services in default CI [^src-tests-cockroachdb-live-py] [^src-tests-gcp-cloud-db-live-py] [^src-tests-multicloud-live-py].
- `vertebra_db::RowWireEncoder` streams native rows into JSON or MessagePack. PostgreSQL projects UUIDs directly from their binary representation [^db-wire][^pg-uuid].
- DuckDB uses `Connection::prepare_cached` for eligible statements. `statement_cache_size` defaults to 256 per connection and zero disables reuse. Plain `:memory:` connections start without loading `parquet` or `httpfs` [^duck-reuse][^duck-options].
- `SqlitePool.schema_epoch` shares an `Arc<AtomicU64>` across workers. A changed epoch invalidates cached columns without a per-query `PRAGMA`. Row builders reserve capacity and `PlanLruCache` provides constant-time lookup and promotion [^sqlite-epoch][^plan-cache].
- SQLite, DuckDB and Oracle submit blocking work through `spawn_blocking_completion`. After the blocking call, the event loop drains the completion directly [^blocking-db].
- **Pure-Rust Arrow Streaming & C Data Interface**: `vertebra_db::cancel` decouples `BoxFuture`, `CancelHandle`, and `TransportError` from TLS/networking features; `vertebra_db::arrow_stream` defines `ArrowStreamSource`, `ArrowStreamSourceExt`, `VecArrowStreamSource`, `ChannelArrowStreamSource`, and `ArrowStreamBlockingReader` (`--no-default-features --features arrow-ffi`); `vertebra_db::arrow_c_abi` provides pure-Rust `FFI_ArrowArray`/`FFI_ArrowSchema`/`FFI_ArrowArrayStream` export/import and raw IPC `Bytes` boundaries; all 13 Arrow-capable Rust driver crates (`postgres`, `oracle`, `mssql`, `mysql`, `duckdb`, `sqlite`, `db2`, `sybase`, `bigquery`, `databricks`, `snowflake`, `spanner`, `mongodb`) export pure-Rust `ArrowStreamSource` implementations paired with `CancelHandle` [^src-vertebra-db-src-cancel-rs][^src-vertebra-db-src-arrow-stream-rs][^src-vertebra-db-src-arrow-c-abi-rs].
- MySQL, MSSQL and BigQuery expose `execute_dml` for affected-row counts and insert IDs. SQL-backed queues share statement rendering and row conversion through `db/driver/sql_queue.py` [^queue-dialect].
<!-- truth: end -->

[`crates/vertebra-db`](../../../../../crates/vertebra-db/src/lib.rs)[^src-vertebra-db-src-lib-rs] and [`vertebra.db`](../../../../../python/vertebra/db/__init__.py)[^src-db-init-py] define Vertebra's engine-neutral database contracts, companion PyO3 wheel seams, `VTBARROW` `ArrowCursor` transport, wire codecs, cloud IAM token providers, and direct cloud dialers.

Related chapters: [PostgreSQL Native Extension](postgres-native-driver.md), [Google Cloud BigQuery & Spanner Native Drivers](gcp-bigquery-and-spanner-drivers.md), [ADR-004](../../decisions/adr-004-optional-driver-wheels-and-shm-ownership.md), [Native Pipelines, Change Feeds, Tenant Predicates & DataFusion](query-pipeline-cdc-and-tenancy.md), [PostgreSQL Limitations](postgres-limitations.md), and [Database Driver Limitations](database-driver-limitations.md).

## Registry, Shared Driver Surface & Cloud Auth

- **URL Dispatch & Pool Deduplication**: [`DatabaseRegistry`](../../../../../python/vertebra/db/registry.py)[^src-db-registry-py] builds `SCHEME_REGISTRY` from `REGISTERED_CONFIG_TYPES` (`BaseDatabaseConfig.url_schemes`). `parse_url` resolves all ten engine schemes plus `datafusion`, `cloudsql`, and `alloydb`. `get_shared_driver` and `get_shared_sync_driver` deduplicate by `config.pool_key()` (`None` isolates `:memory:` SQLite/DuckDB), while `provide_driver` rejects `CloudSQLConfig` / `AlloyDBConfig` with `TypeError` (use `get_dialer`).
- **Standard Driver Methods**: [`vertebra.db.driver`](../../../../../python/vertebra/db/driver/__init__.py)[^src-db-driver-init-py] standardizes `cursor()`, `execute`, `execute_dml`, `execute_many`, `execute_tuples`, `execute_with_description`, `select`, `select_one` (`NotFoundError`), `select_one_or_none`, `select_value`, `select_to_arrow`, `stream_arrow_batches`, `load_from_arrow`, `transaction()`, `cancel()`, and `close()`. [`capabilities.py`](../../../../../python/vertebra/db/driver/capabilities.py)[^src-db-driver-capabilities-py] defines runtime-checkable protocols for pipelines, notifications, change streams, queue stores, and embedding pushdown.
- **Checkout Broker Leases**: [`CommonDriverMixin`](../../../../../python/vertebra/db/driver/_common.py)[^src-db-driver-common-py] classifies broker inputs against `LeaseBroker`, `*BrokerTransport`, and `*BrokerLeaseSource` (`TypeError` on non-conforming inputs) and manages per-connection checkout leases (`_attach_checkout_lease`, `_acquire_broker_lease`) for network adapters (`postgres`, `mysql`, `mssql`, `oracle`). Embedded engines (`sqlite`, `duckdb`) take no broker lease.
- **AWS & Azure IAM Token Providers**: [`db/cloud/_common.py`](../../../../../python/vertebra/db/cloud/_common.py)[^src-db-driver-cloud-auth-py] defines `DatabaseTokenProvider`, `TokenSnapshot`, and Azure scope constants with pre-expiry refresh margins and temporary credential expiry clamping, alongside shared redirect-refusing HTTP and URL validation helpers[^src-db-driver-auth-http-py]:
  - [`db/cloud/aws.py`](../../../../../python/vertebra/db/cloud/aws.py)[^src-db-driver-aws-auth-py] provides `AWSRDSIAMTokenProvider` (`ttl <= 900s`) and `AWSAuroraDSQLIAMTokenProvider` (`ttl <= 604800s`), resolving `AWS_*` env vars, `~/.aws/{credentials,config}`, Web Identity STS XML, allowlisted container credential endpoints, and EC2 IMDSv2 off-loop via `vertebra.utils.concurrency.run_sync`.
  - [`db/cloud/azure.py`](../../../../../python/vertebra/db/cloud/azure.py)[^src-db-driver-entra-auth-py] provides `AzureEntraTokenProvider` (`AZURE_{POSTGRES,MYSQL,MSSQL,REDIS}_SCOPE`), supporting client secrets, ambient `AZURE_*` env vars, `AZURE_FEDERATED_TOKEN_FILE`, App Service `IDENTITY_ENDPOINT`, and VM IMDS.

### Single-Call Native Methods

SQLite, DuckDB, PostgreSQL, and Oracle clients (and PostgreSQL/Oracle pool classes) expose four single-call methods that run through the same statement runner as `cursor()` without keeping cursor state:

| Single-call method | Returns | Driver methods that call it |
| --- | --- | --- |
| `fetch_rows(sql, params=())` | `(rows, names)`; `([], ())` with no result set | `execute_with_description`, `execute_tuples`, and `select*` with `schema_type` |
| `fetch_dicts(sql, params=())` | One `dict` per row keyed by column name | `select`, `select_one`, `select_one_or_none` without `schema_type` (or `dict`) |
| `fetch_value(sql, params=())` | First column of first row; `NotFoundError` if empty | `select_value` |
| `execute_dml(sql, params=())` | `(rowcount, lastrowid)` | `execute` and `execute_dml` |

Pool methods check a connection out, execute the statement, and return the connection inside the extension. MySQL, SQL Server, Spanner, and BigQuery run their query methods on the cursor. On Oracle, out-bind values and session-context tracking come back only from `execute_dml` (called by `execute`), so statements needing both rows and out-binds must use `cursor()`.

## Relational, Analytical & Cache Adapters

| Adapter & Crate | Layout | Wire & Runtime Behavior |
|---|---|---|
| [`adapters/postgres/`](../../../../../python/vertebra/db/adapters/postgres/__init__.py)[^src-postgres-driver-py] / [`vertebra-postgres`](../../../../../crates/vertebra-postgres/src/lib.rs)[^src-vertebra-postgres-src-lib-rs] | `config.py`, `core.py`, `driver.py`, `binds.py`, `options.py`, `change_stream.py` | Protocol 3.0 (PG 14–18), SCRAM-SHA-256-PLUS, Cloud SQL (`:3307`), AlloyDB (`:5433`), CockroachDB, AWS/Azure IAM tokens, `PoolerMode` LRU `StatementCache`, `PGCOPY`, `VTBARROW`, `LISTEN/NOTIFY`, and logical replication; rejects `memory://`. |
| [`adapters/mysql/`](../../../../../python/vertebra/db/adapters/mysql/__init__.py) / [`vertebra-mysql`](../../../../../crates/vertebra-mysql/src/lib.rs)[^src-vertebra-mysql-src-lib-rs] | `config.py`, `core.py`, `driver.py`, `pipeline.py`, `change_stream.py` | Handshake v10, binary prepared statements, MySQL 9 `VECTOR(N)`, pipelines, binlog CDC, `VTBARROW`, AWS/Azure IAM, Cloud SQL `:3307` mTLS, broker leasing, `KILL QUERY`, and Cargo `test-server`-gated `MySQLWireTestServer` (`loopback.rs`, omitted from release wheels). |
| [`adapters/sqlite/`](../../../../../python/vertebra/db/adapters/sqlite/__init__.py)[^src-sqlite-driver-py] / [`vertebra-sqlite`](../../../../../crates/vertebra-sqlite/src/lib.rs)[^src-vertebra-sqlite-src-lib-rs] | `config.py`, `core.py`, `driver.py`, `pipeline.py` | Bundled SQLite (`rusqlite`), 1-writer/multi-reader WAL pool, autocommit `execute_tuples` outside transactions, pipelines, `VTBARROW`, online backup/restore, and `InterruptHandle`. |
| [`adapters/oracle/`](../../../../../python/vertebra/db/adapters/oracle/driver.py)[^src-oracle-driver-py] / [`vertebra-oracle`](../../../../../crates/vertebra-oracle/src/lib.rs)[^src-vertebra-oracle-src-lib-rs] | `config.py`, `core.py`, `driver.py`, [`pipeline.py`](../../../../../python/vertebra/db/adapters/oracle/pipeline.py)[^src-oracle-pipeline-py], `change_stream.py` | Thin TNS/TTC (`oracledb 26.0.0-beta.7`), `proxy_user` (`Config::set_proxy_user`), validated `session_timezone` (UTC default, `"inherit"` opt-out, offset/IANA allowlist), parse-only DDL-safe `describe()` (`WorkerCommand::Describe` with `.fetch_lobs()`, `OracleColumn.char_length`), in-memory `.zip`/`ewallet.pem` mTLS + SEPS `cwallet.sso` zip extraction (via zeroized `0o700`/`0o600` `EphemeralWalletDir` writing only `ewallet.pem`) + IAM, optional `enable_reset_relay` (default `True`), DRCP, 26ai `VECTOR`/`OSON`, `LONG`/`CLOB` dictionary views, `VTBARROW`, delayed-commit pipelines, Flashback CDC, and TxEventQ notifications. |
| [`adapters/mssql/`](../../../../../python/vertebra/db/adapters/mssql/driver.py)[^src-mssql-driver-py] / [`vertebra-mssql`](../../../../../crates/vertebra-mssql/src/lib.rs) | `config.py`, `core.py`, `driver.py`, `pipeline.py`, `change_stream.py` | TDS 7.4 (`tiberius` + `rustls`), named instances (`MSSQLConfig.instance_name`, `host\instance`, `port: int \| None`) via GIL-released SQL Server Browser `[MC-SQLR]` UDP `1434` (`CLNT_UCAST_INST` in `browser.rs`, 256-entry / 300s cache with connect-failure invalidation), Azure Entra `FEDAUTH` (`set_aad_token`), `sp_executesql` RPC with `@P1` rewriter, `BulkLoad` (native `ColumnData::Numeric`, `arrow.uuid` `ColumnData::Guid`, and 100ns `TIME(7)` string formatting)[^src-vertebra-mssql-bulk-load], `ATTENTION` cancel, Change Tracking CDC, typed `VTBARROW` export (`Decimal128(p, s)`, `Time64(Nanosecond)`, `FixedSizeBinary(16)` with `ARROW:extension:name = "arrow.uuid"`)[^src-vertebra-mssql-arrow-export], and Cloud SQL `:3307` mTLS. |
| [`adapters/sybase/`](../../../../../python/vertebra/db/adapters/sybase/driver.py) / [`vertebra-sybase`](../../../../../crates/vertebra-sybase/src/lib.rs) | `config.py`, `core.py`, `driver.py`, `pipeline.py` | TDS 5.0 wire protocol, opt-in `SybaseConfig.enable_lowercase_column_names: bool = False` across cursor metadata and dict row projection, statement cache (`128`), packet sizing, and broker lease integration. |
| [`adapters/snowflake/`](../../../../../python/vertebra/db/adapters/snowflake/driver.py)[^src-snowflake-driver-py] / [`vertebra-snowflake`](../../../../../crates/vertebra-snowflake/src/lib.rs)[^src-vertebra-snowflake-src-lib-rs] | `auth.py`, `config.py`, `core.py`, `driver.py` | Pure-Rust SQL REST API v2 async submit/poll/cancel (`snowflake://`, `SNOWFLAKE_DIALECT_TAG = 17`), key-pair RS256 JWT (unencrypted and PBES2 passphrase-encrypted PKCS#8 PEM), OAuth/PAT/workload-identity callbacks, password/MFA session login with renewal, origin-isolated gzip/zstd presigned Arrow IPC partition streaming (`VTBARROW` + `SnowflakeArrowStream`), DB-API 2.0, `snowflake.vertebra` / `snowflake.vertebra_async` SQLAlchemy + Alembic dialects, and SQLSpec adapter. |
| [`adapters/duckdb/`](../../../../../python/vertebra/db/adapters/duckdb/driver.py)[^src-duckdb-driver-py] / [`vertebra-duckdb`](../../../../../crates/vertebra-duckdb/src/client.rs)[^src-vertebra-duckdb-src-client-rs] | `config.py`, `core.py`, `driver.py`, `pipeline.py` | Bundled DuckDB 2.0, lazy-scaling single-writer/multi-reader pool (`DuckDBConfig.pool_recycle_seconds` and opportunistic idle shrink on checkout/return without background reaper threads), `TxJournal` savepoints, pipelines, `VTBARROW`, `Appender` bulk load, `InterruptHandle`, and GCS `CREATE SECRET` rotation with 401/403 refresh. |
| [`adapters/redis/`](../../../../../python/vertebra/db/adapters/redis/driver.py)[^src-redis-driver-py] & [`valkey/`](../../../../../python/vertebra/db/adapters/valkey/driver.py)[^src-valkey-driver-py] | `config.py`, `core.py`, `driver.py`, `notify.py`, [`resp.py`](../../../../../python/vertebra/db/driver/resp.py)[^src-db-driver-resp-py] | Standalone `_redis` and `_valkey` wheels over `vertebra-resp` (`py_commands.rs`[^src-vertebra-resp-src-py-commands-rs]): RESP2/RESP3, Azure Entra & Valkey IAM, `slot_map()` Cluster routing, Sentinel failover preserving TLS/tracking/IAM; reject `memory://`. |
| [`adapters/datafusion/`](../../../../../python/vertebra/db/adapters/datafusion/__init__.py) | `config.py`, [`core.py`](../../../../../python/vertebra/db/adapters/datafusion/core.py)[^src-datafusion-core-py], [`driver.py`](../../../../../python/vertebra/db/adapters/datafusion/driver.py)[^src-datafusion-driver-py] | Embedded `SessionContext` with `target_partitions` and `memory_limit_mb`, registering Parquet, CSV, NDJSON, object-store Parquet, and `ArrowCursor`/PyArrow tables, with planner-backed `explain_plan`. |

BigQuery ([`object_tables.py`](../../../../../python/vertebra/db/adapters/bigquery/object_tables.py)[^src-bigquery-object-tables-py]) and Spanner ([`mutations.py`](../../../../../python/vertebra/db/adapters/spanner/mutations.py)[^src-spanner-mutations-py]) are covered in [Google Cloud BigQuery & Spanner Native Drivers](gcp-bigquery-and-spanner-drivers.md).

## Shared Transport, Drainers & Cloud Dialers

- **Transport & Error Normalization**: [`connection.rs`](../../../../../crates/vertebra-db/src/connection.rs)[^src-vertebra-db-src-connection-rs] normalizes TCP, `rustls`, Unix socket, Cloud SQL `:3307`, and AlloyDB `:5433` streams with `is_transient()` and SQLSTATE mapping. Canonical `DatabaseError` and cloud exception types live in [`errors.rs`](../../../../../crates/vertebra-py/src/errors.rs)[^src-vertebra-py-src-errors-rs], and Protobuf v3 wire helpers live in [`proto.rs`](../../../../../crates/vertebra-core/src/proto.rs)[^src-vertebra-core-src-proto-rs].
- **Completion Drainers, Arrow SHM & Shared Arrow FFI**: [`py_async.rs`](../../../../../crates/vertebra-db/src/py_async.rs)[^src-vertebra-db-src-py-async-rs] attaches per-extension `AsyncCompletionQueue` drainers, maps worker panics to `TaskPanicError`, ties Python future cancellation to Tokio `AbortHandle` or cancel hooks, and wraps [`ShmRegion`](../../../../../crates/vertebra-core/src/shm.rs)[^src-vertebra-core-src-shm-rs] ownership in `vertebra.ShmCapsule`. [`arrow_shm.rs`](../../../../../crates/vertebra-db/src/arrow_shm.rs)[^src-vertebra-db-src-arrow-shm-rs] writes `VTBARROW` IPC frames. In `select_to_arrow`, the DuckDB, Db2, MySQL, SQL Server, and Sybase clients return inline Arrow IPC when a result has fewer than `threshold_rows` rows and less than 64 KiB of IPC bytes, and use shared memory otherwise. The Python drivers default to 256 rows, and the native default of `0` always uses shared memory. `ThresholdArrowBatchWriter` applies both limits while Db2, MySQL, SQL Server, and Sybase write batches, and `construct_py_arrow_delivery` in `py_async.rs` builds the matching cursor. For shared-memory cursors, `ArrowCursor.release()`, `close()`, `__exit__()`, and `Drop` unlink the segment. [`arrow_ffi.rs`](../../../../../crates/vertebra-db/src/arrow_ffi.rs)[^src-vertebra-db-src-arrow-ffi-rs] centralizes `ArrowFfiInput`, `vertebra_db::arrow_ffi::decode_arrow_ipc`, `vertebra_db::arrow_ffi::decode_arrow_ipc_or_vtbarrow`, `record_batch_logical_memory_size`, `resolve_column_indices`, `project_record_batch`, `unpack_dictionary_batch`, and `try_extract_arrow_ffi` (paired with `is_arrow_bulk_input` in `vertebra.db.arrow`), enabling direct Arrow C Data Interface streaming (`__arrow_c_stream__`, `__arrow_c_array__`, `PyCapsule`) and once-per-batch columnar ingestion across PostgreSQL, Oracle (`BindParameters::Arrow` + chunked `execute_batch`), DuckDB (streaming `Appender::append_record_batch` + `Arc<Vec<RecordBatch>>` savepoint journal), MySQL (reused prepared statement + 65,535-placeholder chunk clamp), MSSQL (native TDS binary `Numeric` `Decimal128`, `arrow.uuid` `FixedSizeBinary(16)` -> `ColumnData::Guid` while keeping plain `FixedSizeBinary` as `ColumnData::Binary`, and 100ns `TIME(7)` `Time64(Nanosecond)` formatting)[^src-vertebra-mssql-bulk-load], SQLite (optional `columns`, `sqlite_temp_master`, nested `SAVEPOINT`), BigQuery, and Spanner.
- **Pure-Rust Arrow Streaming & C Data Interface**: [`cancel.rs`](../../../../../crates/vertebra-db/src/cancel.rs)[^src-vertebra-db-src-cancel-rs] lifts `BoxFuture`, `CancelHandle`, and `TransportError` out of `feature = "transport"` (preserving `connection::*` re-exports). Under `--no-default-features --features arrow-ffi` with zero `pyo3` or TLS dependencies, [`arrow_stream.rs`](../../../../../crates/vertebra-db/src/arrow_stream.rs)[^src-vertebra-db-src-arrow-stream-rs] defines `ArrowStreamSource` (`Send + Unpin`), `ArrowStreamSourceExt::next_batch`, `VecArrowStreamSource`, `ChannelArrowStreamSource`, and `ArrowStreamBlockingReader` (safe both outside and inside active Tokio runtimes via `vertebra_db::runtime::block_on_runtime`). [`arrow_c_abi.rs`](../../../../../crates/vertebra-db/src/arrow_c_abi.rs)[^src-vertebra-db-src-arrow-c-abi-rs] exposes pure-Rust `export_record_batch_ffi`, `unsafe fn import_record_batch_ffi`, `export_stream_ffi`, `import_stream_ffi`, `encode_batches_to_ipc_bytes`, `collect_stream_to_ipc_bytes`, and `decode_ipc_bytes_to_stream`. All 13 Arrow-capable Rust driver crates (`PostgresArrowStream`, `OracleArrowStream`, `MssqlArrowStream`, `MySQLArrowStream`, `DuckDBArrowStream`, `SqliteArrowStream`, `Db2ArrowStream`, `SybaseArrowStream`, `BigQueryArrowStream`, `DatabricksArrowStream`, `SnowflakeArrowStream`, `SpannerArrowStream`, `MongoArrowStream`) implement `ArrowStreamSource` unconditionally.
- **Shared Driver Helpers (`vertebra-db`, `vertebra-resp`)**: Unconditional pure-Rust modules in `vertebra-db` provide [`plan_cache`](../../../../../crates/vertebra-db/src/plan_cache.rs)[^plan-cache] (`PlanLruCache`, `ShardedPlanCache`), [`sync_util`](../../../../../crates/vertebra-db/src/sync_util.rs)[^src-vertebra-db-src-sync-util-rs] (`lock_state`), [`errors`](../../../../../crates/vertebra-db/src/errors.rs)[^src-vertebra-db-src-errors-rs] (`DbErrorClass`, `SqlStateCategory`, `classify_sqlstate`), `vertebra_db::civil::civil_from_days`, and `vertebra_db::sql_text::strip_leading_sql_comments`. When `pyo3` is enabled, [`vertebra_db::py_bytes`](../../../../../crates/vertebra-db/src/py_bytes.rs)[^src-vertebra-db-src-py-bytes-rs] provides `copy_bytes_like` (with critical-section `bytearray` locking for free-threaded Python) and `copy_contiguous_buffer`, [`vertebra_db::py_cursor`](../../../../../crates/vertebra-db/src/py_cursor.rs)[^src-vertebra-db-src-py-cursor-rs] provides `BufferedCursorState`, `build_description_7tuple`, `BufferedExecutingGuard`, `CursorResultState`, and `rows_to_tuples` (re-exporting `PlanLruCache`, `ShardedPlanCache`, and `lock_state`), and [`vertebra_resp::py_commands`](../../../../../crates/vertebra-resp/src/py_commands.rs)[^src-vertebra-resp-src-py-commands-rs] centralizes PyO3 RESP command builders, executors, and reply converters shared by `vertebra-redis` and `vertebra-valkey`.
- **Missing Dependency Guards**: [`ensure_module`](../../../../../python/vertebra/utils/module_loader.py)[^src-module-loader] raises `MissingDependencyError` with `install_package="vertebra-core[<extra>]"` for companion wheels (or the standalone package name for app-provided libraries), verified by AST scanning in [`check_extras.py`](../../../../../tools/scripts/check_extras.py)[^src-packaging-extras-gate].
- **Cloud Dialers**: [`db/cloud/_common.py`](../../../../../python/vertebra/db/cloud/_common.py)[^src-dialer-base-py] (`_BaseGCPDialer`, `EphemeralCertBundle`) shares ephemeral certificate refresh, native ECDSA P-384 keygen, verified TLS 1.3 mTLS, IAM propagation, and jittered exponential retries (`connector_retry_count=3`, `0.5s`–`5.0s`) across Cloud SQL, AlloyDB, and SQL configs. [`aws.py`](../../../../../python/vertebra/db/cloud/aws.py)[^src-dialer-aws-py] and [`azure.py`](../../../../../python/vertebra/db/cloud/azure.py)[^src-dialer-azure-py] provide `verify-full` TLS contexts (defaulting AWS RDS to the bundled 114-cert `aws_rds_root_ca_pem()`) and `connection_kwargs()`.

## Conformance Testing

Operational paths catch `Exception` (preserving `asyncio.CancelledError`, `KeyboardInterrupt`, and `SystemExit`), while transactions roll back on `BaseException` under `vertebra.utils.concurrency.shield_cleanup`.

Cross-engine parity is enforced by [`test_driver_conformance.py`](../../../../../tests/integration/db/test_driver_conformance.py)[^src-tests-integration-db-conformance-py] and `test_{duckdb,mysql,mssql,oracle}_native.py` under zero-skip `ConformanceGate` (`VERTEBRA_CONFORMANCE_ENGINES`) and `ServiceVersionMatrix`, covering DuckDB, MySQL (`8.0`–`9.7`), MariaDB (`11.3`–`13.0`), MSSQL (`2022`, `2025`), Oracle (`23ai`/`26ai Free`), SQLite, Redis, Valkey, PostgreSQL (`14`–`18`), BigQuery, and Spanner.

CockroachDB (`--cluster=<id>`, `SAVEPOINT cockroach_restart`, `RESET ALL`) is covered by the opt-in container suite [`test_cockroachdb_live.py`](../../../../../tests/integration/db/test_cockroachdb_live.py)[^src-tests-cockroachdb-live-py] (`vtb_cockroachdb_config`, gated on `VERTEBRA_CONFORMANCE_ENGINES=cockroachdb`, `VERTEBRA_CONFORMANCE_DOCKER=1`, `VERTEBRA_LIVE_COCKROACHDB=1`, or `VERTEBRA_CONFORMANCE_COCKROACHDB_DSN`). Live cloud dialers and MSSQL `[MC-SQLR]` named-instance discovery have env-gated opt-in suites in [`test_gcp_cloud_db_live.py`](../../../../../tests/integration/db/test_gcp_cloud_db_live.py)[^src-tests-gcp-cloud-db-live-py] (Cloud SQL, AlloyDB, BigQuery, Spanner) and [`test_multicloud_and_named_instance_live.py`](../../../../../tests/integration/db/test_multicloud_and_named_instance_live.py)[^src-tests-multicloud-live-py] (AWS RDS, Aurora DSQL, Azure Entra `FEDAUTH`, MSSQL `[MC-SQLR]`): resolver contracts run offline in unit/integration CI, while live cloud vendor endpoints remain unverified in default CI unless their `VERTEBRA_LIVE_*` environment variables are provided.

[^src-vertebra-core-src-shm-rs]: `crates/vertebra-core/src/shm.rs` — ShmRegion and ShmCapsule shared-memory primitives.
[^src-vertebra-core-src-proto-rs]: `crates/vertebra-core/src/proto.rs` — Zero-dependency Protobuf v3 wire helpers.
[^src-vertebra-db-src-lib-rs]: `crates/vertebra-db/src/lib.rs` — Explicit vertebra-db Rust crate exports.
[^src-vertebra-db-src-arrow-ffi-rs]: `crates/vertebra-db/src/arrow_ffi.rs` — Shared Arrow FFI extraction and `decode_arrow_ipc` / `decode_arrow_ipc_or_vtbarrow` helpers.
[^src-vertebra-db-src-arrow-stream-rs]: `crates/vertebra-db/src/arrow_stream.rs::ArrowStreamSource` — Engine-neutral pure-Rust `ArrowStreamSource` and `ArrowStreamBlockingReader`.
[^src-vertebra-db-src-arrow-c-abi-rs]: `crates/vertebra-db/src/arrow_c_abi.rs::export_stream_ffi` — Pure-Rust Arrow C Data Interface, C Stream Interface, and IPC `Bytes` boundaries.
[^src-vertebra-db-src-cancel-rs]: `crates/vertebra-db/src/cancel.rs::CancelHandle` — Transport-independent `BoxFuture`, `CancelHandle`, and `TransportError` primitives.
[^src-vertebra-db-src-arrow-shm-rs]: `crates/vertebra-db/src/arrow_shm.rs` — Shared-memory Arrow IPC writers and unregistered regions.
[^src-vertebra-db-src-connection-rs]: `crates/vertebra-db/src/connection.rs` — TransportStream, TlsMode, EndpointTarget, and Connection traits.
[^src-vertebra-db-src-py-async-rs]: `crates/vertebra-db/src/py_async.rs` — Per-extension event-loop completion drainer and ShmCapsule bridge.
[^src-vertebra-db-src-py-bytes-rs]: `crates/vertebra-db/src/py_bytes.rs` — Shared Python `bytes`, `bytearray`, and C-contiguous buffer extraction helpers.
[^src-vertebra-db-src-py-cursor-rs]: `crates/vertebra-db/src/py_cursor.rs` — Shared PEP 249 buffered cursor state, execution guards, and tuple converters (re-exporting pure-Rust `plan_cache` and `sync_util`).
[^src-vertebra-db-src-sync-util-rs]: `crates/vertebra-db/src/sync_util.rs::lock_state` — Pure-Rust poison-recovering mutex lock helper.
[^src-vertebra-db-src-errors-rs]: `crates/vertebra-db/src/errors.rs::DbErrorClass` — Pure-Rust `DbErrorClass` and SQLSTATE classification helpers.
[^src-vertebra-resp-src-py-commands-rs]: `crates/vertebra-resp/src/py_commands.rs` — Shared PyO3 RESP command builders, executors, and reply converters for Redis and Valkey.
[^src-vertebra-db-src-dialer-rs]: `crates/vertebra-db/src/dialer.rs` — Cloud SQL, AlloyDB, AWS RDS, Aurora DSQL, and Azure Entra dialers plus AWS RDS Root CAs.
[^src-dialer-base-py]: `python/vertebra/db/cloud/_common.py` — Shared `_BaseGCPDialer`, `EphemeralCertBundle`, and `VALID_GCP_IP_TYPES` primitives.
[^src-dialer-aws-py]: `python/vertebra/db/cloud/aws.py` — Python `SyncAWSRDSDialer`, `AsyncAWSRDSDialer`, `SyncAWSAuroraDSQLDialer`, and `AsyncAWSAuroraDSQLDialer`.
[^src-dialer-azure-py]: `python/vertebra/db/cloud/azure.py` — Python `SyncAzureEntraDialer` and `AsyncAzureEntraDialer` TLS and token dialers.
[^src-vertebra-postgres-src-lib-rs]: `crates/vertebra-postgres/src/lib.rs` — Standalone `vertebra.db.adapters.postgres._native` extension exports.
[^src-postgres-driver-py]: `python/vertebra/db/adapters/postgres/driver.py` — PostgreSQL `SyncPostgreSQLDriver` and `AsyncPostgreSQLDriver` drivers.
[^src-vertebra-mysql-src-lib-rs]: `crates/vertebra-mysql/src/lib.rs` — Native MySQL and MariaDB binary wire extension crate.
[^src-vertebra-oracle-src-lib-rs]: `crates/vertebra-oracle/src/lib.rs` — Standalone `vertebra.db.adapters.oracle._native` `gil_used=false` PyO3 extension exports.
[^src-oracle-driver-py]: `python/vertebra/db/adapters/oracle/driver.py` — Python `SyncOracleDriver` and `AsyncOracleDriver` in `driver.py`.
[^src-oracle-pipeline-py]: `python/vertebra/db/adapters/oracle/pipeline.py` — Delayed-commit `SyncOraclePipeline` and `AsyncOraclePipeline`.
[^src-bigquery-object-tables-py]: `python/vertebra/db/adapters/bigquery/object_tables.py` — BigQuery `ObjectRef` and `ObjectTableConfig` domain helpers.
[^src-spanner-mutations-py]: `python/vertebra/db/adapters/spanner/mutations.py` — Spanner `StalenessBound`, `Mutation`, and `MutationGroup` structs.
[^src-mssql-driver-py]: `python/vertebra/db/adapters/mssql/driver.py` — Python `SyncMSSQLDriver` and `AsyncMSSQLDriver` over `vertebra.db.adapters.mssql._native`.
[^src-vertebra-duckdb-src-client-rs]: `crates/vertebra-duckdb/src/client.rs` — Native DuckDB 2.0 PyO3 client wrappers paired with `inner.rs`, `exec.rs`, `values.rs`, `sql.rs`, `cursor.rs`, and `broker.rs`.
[^src-duckdb-driver-py]: `python/vertebra/db/adapters/duckdb/driver.py` — `SyncDuckDBDriver` and `AsyncDuckDBDriver` native DuckDB 2.0 adapters.
[^src-vertebra-sqlite-src-lib-rs]: `crates/vertebra-sqlite/src/lib.rs` — Native SQLite PyO3 client, WAL worker pool, and Arrow SHM bridge.
[^src-vertebra-snowflake-src-lib-rs]: `crates/vertebra-snowflake/src/lib.rs` — Native Snowflake SQL REST API v2, key-pair JWT/OAuth/MFA auth, and origin-isolated Arrow IPC extension crate.
[^src-snowflake-driver-py]: `python/vertebra/db/adapters/snowflake/driver.py` — `SyncSnowflakeDriver` and `AsyncSnowflakeDriver` pure-Rust Snowflake adapters.
[^src-sqlite-driver-py]: `python/vertebra/db/adapters/sqlite/driver.py` — `SyncSQLiteDriver` and `AsyncSQLiteDriver` in `driver.py`.
[^src-redis-driver-py]: `python/vertebra/db/adapters/redis/driver.py` — `SyncRedisDriver` and `AsyncRedisDriver` in `driver.py`.
[^src-valkey-driver-py]: `python/vertebra/db/adapters/valkey/driver.py` — `SyncValkeyDriver` and `AsyncValkeyDriver` in `driver.py`.
[^src-datafusion-core-py]: `python/vertebra/db/adapters/datafusion/core.py` — `DataFusionCore` session builder, source registration, and explain helpers.
[^src-datafusion-driver-py]: `python/vertebra/db/adapters/datafusion/driver.py` — `DataFusionEngine` federated Arrow session context.
[^src-vertebra-py-src-errors-rs]: `crates/vertebra-py/src/errors.rs` — Canonical `DatabaseError` and multi-base cloud exception hierarchy.
[^src-db-init-py]: `python/vertebra/db/__init__.py` — Lazy engine-agnostic `vertebra.db` public exports.
[^src-db-registry-py]: `python/vertebra/db/registry.py` — Declarative `DatabaseRegistry` URL parsing and pool deduplication.
[^src-db-driver-init-py]: `python/vertebra/db/driver/__init__.py` — `SyncDatabaseDriver` and `AsyncDatabaseDriver` base hierarchy.
[^src-db-driver-common-py]: `python/vertebra/db/driver/_common.py` — `CommonDriverMixin` shared checkout broker lease, trace annotation, and row hydration helpers.
[^src-db-driver-resp-py]: `python/vertebra/db/driver/resp.py` — Shared RESP3 `ClusterRedirect`, `PubSubMessage`, CRC16-XMODEM, and `RESP3Error` helpers.
[^src-db-driver-resp-queue-scripts-py]: `python/vertebra/db/driver/resp_queue.py` — Shared Redis and Valkey Lua scripts for RESP queue stores.
[^src-db-driver-cloud-auth-py]: `python/vertebra/db/cloud/_common.py` — `DatabaseTokenProvider`, `TokenSnapshot`, and Azure scope constants.
[^src-db-driver-auth-http-py]: `python/vertebra/db/cloud/_common.py` — Cloud credential HTTP validation, redirect refusal, and AWS profile helpers.
[^src-db-driver-aws-auth-py]: `python/vertebra/db/cloud/aws.py` — `AWSRDSIAMTokenProvider` and `AWSAuroraDSQLIAMTokenProvider`.
[^src-db-driver-entra-auth-py]: `python/vertebra/db/cloud/azure.py` — `AzureEntraTokenProvider` OAuth2, WIF, Managed Identity, and IMDS provider.
[^src-db-driver-capabilities-py]: `python/vertebra/db/driver/capabilities.py` — Runtime-checkable driver capability protocols.
[^src-tests-integration-db-conformance-py]: `tests/integration/db/test_driver_conformance.py` — Cross-driver acceptance and conformance suite.
[^src-module-loader]: `python/vertebra/utils/module_loader.py::ensure_module` — Dynamic optional dependency loader.
[^src-packaging-extras-gate]: `tools/scripts/check_extras.py` — Packaging extras gate verifying `ensure_module` optional imports against `pyproject.toml` extras.
[^db-wire]: `crates/vertebra-db/src/wire_encode.rs::RowWireEncoder` — Native row projection.
[^duck-reuse]: `crates/vertebra-duckdb/src/exec.rs::prepare_cached` — DuckDB cached statements.
[^duck-options]: `python/vertebra/db/adapters/duckdb/config.py` — DuckDB extension and statement-cache defaults.
[^sqlite-epoch]: `crates/vertebra-sqlite/src/worker.rs::schema_epoch` — SQLite schema invalidation.
[^plan-cache]: `crates/vertebra-db/src/plan_cache.rs::PlanLruCache` — Bounded query plans.
[^blocking-db]: `crates/vertebra-core/src/py_async/mod.rs::spawn_blocking_completion` — Blocking tasks and loop completion.
[^queue-dialect]: `python/vertebra/db/driver/sql_queue.py::SqlQueueDialect` — SQL queue dialects.
[^pg-uuid]: `crates/vertebra-postgres/src/python_values.rs` — PostgreSQL value projection.
[^src-tests-cockroachdb-live-py]: `tests/integration/db/test_cockroachdb_live.py` — Opt-in CockroachDB container integration suite.
[^src-tests-gcp-cloud-db-live-py]: `tests/integration/db/test_gcp_cloud_db_live.py` — Opt-in live GCP Cloud SQL, AlloyDB, BigQuery, and Spanner integration suite.
[^src-tests-multicloud-live-py]: `tests/integration/db/test_multicloud_and_named_instance_live.py` — Opt-in live AWS RDS/Aurora DSQL, Azure Entra `FEDAUTH`, and MSSQL named-instance suite.
[^src-vertebra-mssql-arrow-export]: `crates/vertebra-mssql/src/arrow_export.rs::column_to_arrow_field` — MSSQL typed Arrow export (`Decimal128`, `Time64(Nanosecond)`, `FixedSizeBinary(16)` `arrow.uuid`).
[^src-vertebra-mssql-bulk-load]: `crates/vertebra-mssql/src/bulk_load.rs::MssqlColumnReader` — MSSQL BulkLoad Arrow column reader with `arrow.uuid` `Guid` binding and 100ns `Time64` formatting.
