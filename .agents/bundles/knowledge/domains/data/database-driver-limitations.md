---
type: Gotcha
title: Database Driver Limitations
description: Cross-driver runtime caveats covering companion wheel loading, GIL-only DuckDB benchmark packaging, queue executors, and GCS secret configuration.
status: stable
tags:
- data
- database
- postgres
- duckdb
- limitations
generated:
  by: flow/0.28.0
  at: "2026-11-12T01:15:00Z"
verified:
- by: agent:executor
  at: "2026-12-20T20:55:00Z"
  commit: "712f80c60"
- by: agent:executor
  at: "2026-12-19T18:45:00Z"
  commit: "48cc1425"
- by: agent:bb-executor
  at: "2026-12-18T03:00:00Z"
  commit: "b2578e2d5"
- by: agent:bb-executor
  at: "2026-12-17T23:30:00Z"
  commit: "cd553e2a"
- by: agent:executor
  at: "2026-12-17T01:45:00Z"
  commit: "5adf4c459"
- by: agent:executor
  at: "2026-12-15T14:50:00Z"
  commit: "0e7787446"
- by: agent:flow-executor
  at: "2026-12-13T16:35:13Z"
  commit: d033c298
- by: agent:flow-docs
  at: '2026-12-13T15:48:03Z'
  commit: 30416beb
- by: agent:flow-executor
  at: "2026-12-06T19:35:00Z"
  commit: 5f5ca22b
- by: agent:bb-executor
  at: "2026-11-21T21:30:00Z"
  commit: 06e99fbf
- by: agent:flow-executor
  at: "2026-11-19T03:10:00Z"
  commit: 6f76f8a7
- by: agent:flow-executor
  at: "2026-11-17T01:28:00Z"
  commit: 5a833832
- by: agent:flow-executor
  at: "2026-11-14T18:05:00Z"
  commit: 1b191388
- by: agent:flow-learn
  at: "2026-11-14T17:15:00Z"
  commit: 1b191388
sources:
- id: bson-depth
  resource: repo:crates/vertebra-mongodb/src/bson_encode.rs::validate_raw_depth
  title: Bounded BSON container and JavaScript scope traversal
- id: postgres-loop
  resource: repo:crates/vertebra-postgres/src/cursor.rs::PersistentLoopReader
  title: PostgreSQL event loop reads
- id: duck-reuse
  resource: repo:crates/vertebra-duckdb/src/exec.rs::prepare_cached
  title: DuckDB cached statements
- id: duck-options
  resource: repo:python/vertebra/db/adapters/duckdb/config.py
  title: DuckDB extension and statement-cache defaults
- id: sqlite-epoch
  resource: repo:crates/vertebra-sqlite/src/worker.rs::schema_epoch
  title: SQLite schema invalidation
- id: duck-bench
  resource: repo:tools/benchmarks/adapters/sql/comparators.py
  title: Approved comparator gaps
- id: gcs-secrets
  resource: repo:python/vertebra/storage/_secrets.py::SyncGcsBearerSecretProvider
  title: Shipped DuckDB GCS OAuth2 bearer secret providers in vertebra.storage
- id: pg-driver
  resource: repo:python/vertebra/db/adapters/postgres/driver.py::SyncPostgreSQLDriver
  title: PostgreSQL SyncPostgreSQLDriver and AsyncPostgreSQLDriver in driver.py over vertebra.db.adapters.postgres._native
- id: pg-queue
  resource: repo:python/vertebra/framework/queues/backends/postgres.py::PostgreSQLQueueBackend
  title: PostgreSQL queue backend native queue stores
- id: pg-stub
  resource: repo:python/vertebra/db/adapters/postgres/_native.pyi
  title: Native vertebra.db.adapters.postgres._native client, pool, COPY, Arrow, and listener stubs
- id: duckdb-core
  resource: repo:python/vertebra/db/adapters/duckdb/core.py::DuckDBCore
  title: DuckDBCore parameter normalization for Arrow row ingestion
- id: duckdb-secret
  resource: repo:python/vertebra/db/adapters/duckdb/config.py::DuckDBSecretConfig
  title: Cloud-agnostic DuckDB CREATE SECRET declaration
- id: duckdb-driver
  resource: repo:python/vertebra/db/adapters/duckdb/driver.py::SyncDuckDBDriver
  title: DuckDB driver HTTP 401/403 regex invalidation and startup cleanup
- id: ci-workflow
  resource: repo:.github/workflows/ci.yml
  title: Non-blocking conformance-oracle job and test-db-conformance matrix
- id: datafusion-core
  resource: repo:python/vertebra/db/adapters/datafusion/core.py::DataFusionCore
  title: DataFusion session builder, source registration, and planner helpers
- id: entra-auth
  resource: repo:python/vertebra/db/cloud/azure.py::AzureEntraTokenProvider
  title: Azure Entra ID database token provider and PostgreSQL/MySQL default scope wiring
- id: gcp-wif
  resource: repo:crates/vertebra-core/src/gcp_auth/source.rs::parse_external_account_json
  title: Google Cloud external_account workload identity federation parser and restrictions
- id: mssql-entra
  resource: repo:python/vertebra/db/adapters/mssql/config.py::MSSQLConfig
  title: SQL Server AZURE_MSSQL_SCOPE normalization and set_aad_token reconnect override behavior
- id: driver-stubs
  resource: repo:python/vertebra/db/adapters/bigquery/_native.pyi::BigQueryQueryResult
  title: Native driver stub TypedDict shapes and type_check_only stubtest contract
- id: crdb-alloydb
  resource: repo:crates/vertebra-postgres/src/session/connection_tx.rs::PostgresConnection.reset_for_pool_return
  title: CockroachDB RESET ALL / cockroach_restart and AlloyDB v1beta/v1alpha fallback wire contracts
- id: queue-store-protocol
  resource: repo:python/vertebra/db/driver/capabilities.py::AsyncQueueStore
  title: Extended AsyncQueueStore and SyncQueueStore runtime-checkable protocol contract
- id: oracle-queue
  resource: repo:python/vertebra/db/adapters/oracle/queue.py::AsyncOracleQueueStore
  title: Oracle queue store extended capabilities and named-bind MERGE/JSON_VALUE queries
- id: spanner-queue
  resource: repo:python/vertebra/db/adapters/spanner/queue.py::AsyncSpannerQueueStore
  title: Spanner queue store extended capabilities and transactional reservation checks
- id: aws-azure-rs-dialers
  resource: repo:crates/vertebra-db/src/dialer.rs::AwsRdsDialer
  title: Native AWS RDS, Aurora DSQL, and Azure Entra endpoint dialer metadata and RDS Root CA bundle
- id: aws-sigv4-auth
  resource: repo:python/vertebra/db/cloud/aws.py::AWSRDSIAMTokenProvider
  title: Ambient AWS RDS and Aurora DSQL SigV4 credential chains and temporary credential expiry clamping
- id: py-aws-azure-dialers
  resource: repo:python/vertebra/db/cloud/aws.py::SyncAWSRDSDialer
  title: Python sync and async AWS RDS, Aurora DSQL, and Azure Entra TLS dialers
- id: pg-mysql-cloud-tls
  resource: repo:python/vertebra/db/adapters/postgres/options.py::build_native_client_options
  title: PostgreSQL and MySQL Azure Entra default scopes, bundled RDS Root CA attachment, and remote TLS enforcement
- id: cargo-release-profile
  resource: repo:Cargo.toml
  title: Rust workspace release profile with panic = "unwind" for PyO3 PanicException safety
- id: arrow-cursor-ipc
  resource: repo:crates/vertebra-py/src/db/cursor.rs::ArrowCursor
  title: Single-pass CompiledIpcLayout validation, overflow guards, cached validation flag, and to_pylist signal checks
- id: bench-arrow-ipc
  resource: repo:tools/benchmarks/micro.py::benchmark_arrow_ipc_stream
  title: Arrow IPC stream open and single-pass iteration microbenchmark
- id: bench-sql-check
  resource: repo:tools/benchmarks/adapters/sql/comparators.py::check_report_against_comparators
  title: Adapter benchmark comparator check and allow-list enforcement
- id: driver-common
  resource: repo:python/vertebra/db/driver/_common.py::CommonDriverMixin
  title: Shared driver base mixin, build_dialer_driver, normalize_tls_profile, hydrate_query_rows, and SQL verb helpers
- id: driver-async
  resource: repo:python/vertebra/db/driver/_async.py::select_rows
  title: Asynchronous base driver contracts and shared select_rows helper
- id: db-arrow
  resource: repo:python/vertebra/db/arrow.py::ArrowStreamView
  title: Arrow IPC cursor and ArrowStreamView / ArrowArrayView capsule proxies
- id: bigquery-embeddings
  resource: repo:python/vertebra/db/driver/vector_pushdown.py::extract_vector
  title: BigQuery SQL embedding pushdown, VERTEX_TASK_TYPES, and extract_vector helper
- id: spanner-embeddings
  resource: repo:python/vertebra/db/driver/vector_pushdown.py::extract_vector
  title: Spanner SQL embedding pushdown, VERTEX_TASK_TYPES, and extract_vector helper
- id: resp-driver-base
  resource: repo:python/vertebra/db/driver/resp.py::_RESPDriverBase
  title: Shared synchronous and asynchronous RESP driver bases for Redis and Valkey
- id: resp-notify-base
  resource: repo:python/vertebra/db/driver/resp_notify.py::SyncRESPNotificationSource
  title: Shared RESP notification source bases and strict payload hydration
- id: queue-rows
  resource: repo:python/vertebra/db/driver/sql_queue.py::row_to_reservation
  title: Shared SQL queue row decoding, header serialization, and table identifier helpers
- id: oracle-core
  resource: repo:python/vertebra/db/adapters/oracle/core.py::OracleCore
  title: Oracle native codec bindings (TNS, TTC session attributes, VECTOR, and OSON)
- id: mssql-core
  resource: repo:python/vertebra/db/adapters/mssql/core.py::MSSQLCore
  title: MSSQL native placeholder rewriter binding
- id: pg-core
  resource: repo:python/vertebra/db/adapters/postgres/core.py::PostgreSQLCore
  title: PostgreSQL native JSONB and PGCOPY codec bindings
- id: core-tls
  resource: repo:crates/vertebra-core/src/tls.rs::TlsProfile
  title: TlsProfile protocol versions and Strict key exchange group selection
- id: cargo-lock
  resource: repo:Cargo.lock
  title: Pinned rustls 0.23.49 and aws-lc-rs 1.20.0 versions
- id: oracle-seps
  resource: repo:crates/vertebra-oracle/src/seps.rs::SepsCredentialStore
  title: Pure-Rust Oracle SEPS PKCS#12 PBES2 and 3DES wallet parser
- id: oracle-dialer-ephemeral
  resource: repo:crates/vertebra-oracle/src/dialer.rs::EphemeralWalletDir
  title: Oracle EphemeralWalletDir mode-0700/0600 zeroize-before-unlink mTLS PEM staging
- id: oracle-sql-facts
  resource: repo:crates/vertebra-oracle/src/client/sql_facts.rs::validate_describable_query_sql
  title: Oracle parse-only Describe local DDL/DML/PLSQL guard and lexer
- id: mssql-cursor
  resource: repo:crates/vertebra-mssql/src/cursor.rs::SyncMSSQLCursor
  title: Native MSSQL cursors, context managers, and nextset multi-result stepping
- id: bigquery-cursor
  resource: repo:crates/vertebra-bigquery/src/cursor.rs::CursorQueryOptions
  title: BigQuery cursor query options including create_session and context managers
- id: duckdb-cursor
  resource: repo:crates/vertebra-duckdb/src/cursor.rs::SyncDuckDBCursor
  title: Native DuckDB sync and async cursor context managers
- id: django-plugin
  resource: repo:python/vertebra/extensions/django/plugin.py::VertebraPlugin
  title: Django VertebraPlugin allowlisting all 8 self-contained database backends
- id: django-duckdb-ops
  resource: repo:python/vertebra/extensions/django/db/backends/duckdb/base.py::DuckDBOperations
  title: DuckDB Django sequence reset, ON DELETE rejection, and UTC-offset timezone shifts
- id: crdb-live-tests
  resource: repo:tests/integration/db/test_cockroachdb_live.py
  title: Opt-in CockroachDB container integration suite
- id: gcp-live-tests
  resource: repo:tests/integration/db/test_gcp_cloud_db_live.py
  title: Opt-in live GCP Cloud SQL, AlloyDB, BigQuery, and Spanner integration suite
- id: multicloud-live-tests
  resource: repo:tests/integration/db/test_multicloud_and_named_instance_live.py
  title: Opt-in live AWS RDS/DSQL, Azure Entra FEDAUTH, and MSSQL Browser named-instance suite
- id: databricks-live-tests
  resource: repo:tests/integration/db/test_databricks_live.py
  title: Opt-in live Databricks SQL Warehouse and Thrift cluster integration suite
- id: django-mssql-live-tests
  resource: repo:tests/integration/extensions/test_django_mssql_live.py
  title: Live SQL Server 2022 Django backend integration suite
- id: gcp-emulators-live-tests
  resource: repo:tests/integration/extensions/test_gcp_emulators_live.py
  title: Live BigQuery and Spanner emulator SQLAlchemy and Django integration suite
- id: db2-sybase-ext-live-tests
  resource: repo:tests/integration/extensions/test_db2_sybase_extensions_live.py
  title: Live IBM Db2 12.1 and SAP ASE 16.0 SQLAlchemy and SQLSpec integration suite
- id: sybase-data-dict
  resource: repo:python/vertebra/extensions/sqlspec/adapters/sybase/data_dictionary.py
  title: SAP ASE SQLSpec data dictionary query normalization
- id: mysql-config
  resource: repo:python/vertebra/db/adapters/mysql/config.py::MySQLConfig
  title: MySQLConfig lazy effective_ssl_ca resolution without in-place ssl_ca mutation
- id: databricks-config
  resource: repo:python/vertebra/db/adapters/databricks/config.py::DatabricksConfig
  title: DatabricksConfig workspace mTLS client_cert_pem/client_key_pem and tls_profile validation
- id: redis-config
  resource: repo:python/vertebra/db/adapters/redis/config.py::RedisConfig
  title: RedisConfig opt-in read_from_replicas and enable_capa_redirect routing flags
- id: dbapi-tls
  resource: repo:python/vertebra/db/dbapi/_sync.py::_normalize_dbapi_tls_kwargs
  title: DB-API unified ca_pem and ssl_ca normalization across 10 TLS dialects
- id: duckdb-inner-rs
  resource: repo:crates/vertebra-duckdb/src/inner.rs::DuckDBInner
  title: DuckDB process-local weak-seed NAMED_MEMORY_REGISTRY and nested TIMESTAMPTZ hints
- id: mssql-arrow-export
  resource: repo:crates/vertebra-mssql/src/arrow_export.rs::column_to_arrow_field
  title: MSSQL typed Arrow Decimal128 fallback, Time64(Nanosecond), and arrow.uuid export
- id: mssql-bulk-load
  resource: repo:crates/vertebra-mssql/src/bulk_load.rs::MssqlColumnReader
  title: MSSQL BulkLoad arrow.uuid Guid binding and 100ns TIME(7) formatting
---

# Database Driver Limitations

<!-- truth: start -->
- **Companion Wheel Loading & Layout**: All 14 optional database and cache wheels (`bigquery`, `databricks`, `db2`, `duckdb`, `mongodb`, `mssql`, `mysql`, `oracle`, `postgres`, `redis`, `spanner`, `sqlite`, `sybase`, `valkey`, alongside `storage` and `bundler` for 16 total companion distributions) load via `ensure_module` and raise `MissingDependencyError(install_package="vertebra-core[<extra>]")` when absent. Upstream PyPI `duckdb` stays isolated in `[dependency-groups].duckdb` (composed into `bench`), while `vertebra.db.adapters.duckdb._native` builds for every supported Python ABI.
- **PostgreSQL & Queue Stores**: PostgreSQL drivers run over `vertebra.db.adapters.postgres._native` (see [PostgreSQL Limitations](postgres-limitations.md)) [^pg-driver] [^pg-stub]. `PostgreSQLQueueBackend` and `OracleQueueBackend` probe their native extensions when no `store` or `driver` is passed, raising `ImproperConfigurationError` if no DSN is configured [^pg-queue]. `AsyncQueueStore` and `SyncQueueStore` (`db/driver/capabilities.py`) are `@runtime_checkable` protocols requiring the full reservation, heartbeat, and cleanup surface, paired with optional `AsyncQueuePayloadCapable` / `SyncQueuePayloadCapable` (`replace_payload`) for CAS payload rewrites and grouped `get_statistics` across SQL, SQLite, Oracle, Spanner, MongoDB, and RESP stores; `expire_overdue` leaves `claimed` rows untouched across all engines, Spanner caps claims and reaping at `max_retries`, Oracle `reap_stale` populates `error` and `completed_at_ms`, and SQLite `reserve_identity` raises `RuntimeError` after five lost retries [^queue-store-protocol] [^oracle-queue] [^spanner-queue].
- **Mandatory Native Codecs & Per-Engine Base Layout**: Adapter codecs and statement builders call `vertebra._vertebra` unconditionally without pure-Python fallbacks across `OracleCore` (TNS, TTC session attributes, 26ai `VECTOR`, `OSON`), `MSSQLCore.rewrite_placeholders`, `PostgreSQLCore.encode_jsonb` and `decode_pgcopy_rows`, `PostgreSQLConfig` / `MySQLConfig` Google Cloud IAM token resolution, and `DuckDBConfig.bootstrap_statements`; only `PostgreSQLCore.encode_pgcopy_rows` retains Python encoding for non-zero `flags` or header extension bytes [^oracle-core] [^mssql-core] [^pg-core]. Each SQL and analytical engine (`postgres`, `mysql`, `mssql`, `oracle`, `bigquery`, `spanner`, `duckdb`, `sqlite`) stores shared no-I/O members in `<engine>/driver.py` (`_<Engine>DriverBase(CommonDriverMixin[<Engine>Config])` with `__slots__ = ()`), inherited first by `Sync*` and `Async*` drivers in the same module; shared cross-engine helpers live in `python/vertebra/db/driver/` (`_common.py`, `_async.py`, `sql_queue.py`, `resp.py`, `resp_notify.py`), with Arrow capsule proxies in `python/vertebra/db/arrow.py` and embedding helpers in `db/adapters/bigquery/embeddings.py` and `db/adapters/spanner/embeddings.py`, keeping `python/vertebra/db/adapters/` strictly to the 15 engine packages [^driver-common] [^driver-async] [^db-arrow] [^bigquery-embeddings] [^spanner-embeddings] [^resp-driver-base] [^resp-notify-base] [^queue-rows].
- **Django Backends & DB-API Transactions**: `VertebraPlugin` accepts all 8 self-contained Vertebra Django backends (`postgresql`, `mysql`, `sqlite3`, `oracle`, `duckdb`, `bigquery`, `spanner` GoogleSQL + Spangres, `mssql`) over `vertebra.db.dbapi` with zero third-party driver packages [^django-plugin]. `BigQueryConfig`, `SpannerConfig`, and `DatabricksConfig` support DB-API `autocommit=False` (`requires_statement_autocommit = False`). Live suites verify Django DuckDB (`:memory:` DuckDB 2.0.1, inline FK DDL, no `ON DELETE`, detach/reattach sequence reset, UTC-offset shift [^django-duckdb-ops]). Live containers also verify Django SQL Server on SQL Server 2022 [^django-mssql-live-tests] and BigQuery/Spanner SQLAlchemy and Django backends on local emulators [^gcp-emulators-live-tests].
- **Opt-In Live Cloud & Container Paths**: Live Docker suites verify CockroachDB 25.x (`SET LOCAL allow_unsafe_internals = on` [^crdb-live-tests]), IBM Db2 12.1 SQLAlchemy/SQLSpec, and SAP ASE 16.0 native/SQLAlchemy/SQLSpec [^db2-sybase-ext-live-tests]. External cloud and host-specific paths stay wired into opt-in `VERTEBRA_LIVE_*` and `VERTEBRA_CONFORMANCE_DATABRICKS_*` suites [^gcp-live-tests] [^multicloud-live-tests] [^databricks-live-tests]. These include Cloud SQL (`:3307`), AlloyDB (`:5433`), AWS RDS/Aurora DSQL, Azure Entra `FEDAUTH`, MSSQL `[MC-SQLR]` named instances, hosted BigQuery/Spanner, Databricks SQL Warehouse/Thrift, and Windows named pipes.
- **DuckDB & DataFusion**: Plain `:memory:` DuckDB databases are isolated per config while `:memory:<name>` shares named catalogs within a single process only via weak-seed `NAMED_MEMORY_REGISTRY` handles (rejecting conflicting `read_only` or engine settings); top-level and nested (`List`/`Array`/`Struct`/`Map`) `TIMESTAMPTZ` values decode as UTC-aware `datetime`; `httpfs` 401/403 secret rotation relies on exception-message regex matching and re-raises without retrying [^duckdb-core] [^duckdb-secret] [^gcs-secrets] [^duckdb-driver] [^duckdb-inner-rs]. `DataFusionEngine` defers registration without the `datafusion` wheel and fails closed on execution [^datafusion-core].
- **Cloud IAM, Workspace mTLS, Unified DB-API TLS & Async `aclose()`**: AWS RDS/DSQL and Azure Entra token providers refresh single-flight per event loop, refuse redirects, and cap responses at 1 MiB. Remote AWS/Azure configs default to `verify-full` and reject weaker modes (`disable`, `allow`, `prefer`); `MySQLConfig.effective_ssl_ca` and PostgreSQL `build_native_client_options()` resolve bundled AWS RDS Root CAs lazily without mutating `ssl_ca` or `ca_pem` in place; `DatabricksConfig` supports workspace mTLS (`client_cert_pem`/`client_key_pem`, forbidden in URL query strings) and `tls_profile` (`"compatible"` default, `"strict"` requiring TLS 1.3 and `https://`) scoped strictly to workspace REST/Thrift clients while keeping `PresignedDownloader` and `TokenSource` origin-isolated; `RedisConfig` exposes opt-in `read_from_replicas` and `enable_capa_redirect` (both defaulting to `False`); `vertebra.db.dbapi` unifies `ca_pem` and `ssl_ca` (`str | bytes`, mutually exclusive) across all 10 TLS dialects (`postgres`, `postgresql`, `mysql`, `mssql`, `bigquery`, `spanner`, `spangres`, `databricks`, `db2`, `sybase`); all 14 `Async*Driver` classes expose `aclose()` parity delegating to `close()`; `external_account` WIF rejects `executable` sources; `MSSQLConfig` updates tokens via `set_aad_token` for future reconnects [^entra-auth] [^aws-sigv4-auth] [^mssql-entra] [^gcp-wif] [^aws-azure-rs-dialers] [^py-aws-azure-dialers] [^pg-mysql-cloud-tls] [^mysql-config] [^databricks-config] [^redis-config] [^dbapi-tls] [^driver-async].
- **Stubs, CI & Arrow Validation**: `db/adapters/{bigquery,spanner}/_native.pyi` `TypedDict` shapes need `@typing.type_check_only` and `Mapping[str, Any]` protocol signatures [^driver-stubs]. Release wheels compile with `panic = "unwind"` so `catch_unwind` maps Rust panics to `PanicException`; `ArrowCursor` validates `CompiledIpcLayout` once, caches `validated`, guards `MAX_PYLIST_ROWS`, and checks signals every 4,096 rows / 1,024 batches; `arrow_py.rs::resolve_tzinfo` raises `ValueError` for all malformed `[+-]...` offsets instead of falling through to `ZoneInfo` [^cargo-release-profile] [^arrow-cursor-ipc] [^bench-arrow-ipc].
- DuckDB uses `Connection::prepare_cached` for eligible statements. `statement_cache_size` defaults to 256 per connection and zero disables reuse. Plain `:memory:` connections start without loading `parquet` or `httpfs` [^duck-reuse][^duck-options].
- The DuckDB comparator allows a gap for parameterized binds through the C API on the direct driver. The SQLSpec adapter has no such exception [^duck-bench] [^bench-sql-check].
<!-- truth: end -->

## Cloud IAM, Dialers & Test Coverage Caveats

- **Azure Entra ID (`db/cloud/azure.py`)**: Supports explicit client credentials, ambient `AZURE_*` env vars, Workload Identity Federation (`AZURE_FEDERATED_TOKEN_FILE`), Managed Identity (`IDENTITY_ENDPOINT` + `IDENTITY_HEADER`), and VM IMDS (`169.254.169.254`). Adapter configs inject `AZURE_{POSTGRES,MYSQL,MSSQL,REDIS}_SCOPE`; direct unscoped calls raise `ImproperConfigurationError`. Loopback, link-local, and `IDENTITY_ENDPOINT` requests bypass HTTP proxies while remote HTTPS authorities honor them [^entra-auth].
- **AWS RDS & Aurora DSQL (`db/cloud/aws.py`)**: `AWSRDSIAMTokenProvider` (`ttl <= 900s`) and `AWSAuroraDSQLIAMTokenProvider` (`ttl <= 604800s`) resolve explicit keys, `AWS_*` env vars, `~/.aws/{credentials,config}` (including bounded `source_profile` `AssumeRole` chains with cycle detection and `external_id`), cached AWS SSO role credentials (`~/.aws/sso/cache` for `sso-session` and legacy `sso_start_url`, with HTTPS/loopback `sso_endpoint` overrides; interactive SSO device-authorization login flows still require an external CLI login), opt-in `credential_process` commands (`allow_credential_process=True`, disabled by default, executed without shell interpolation), Web Identity STS, allowlisted container endpoints, and EC2 IMDSv2 off-loop [^aws-sigv4-auth].
- **TLS Defaults, Lazy CA Resolution & Scope Quirks**: `MySQLConfig.effective_ssl_ca` and PostgreSQL `build_native_client_options()` resolve `aws_rds_root_ca_pem()` lazily for remote AWS RDS IAM hosts without custom CAs, without mutating `ssl_ca` or `ca_pem` in place (so `msgspec.structs.replace` to a different host re-evaluates cleanly; MySQL `verify-ca` also checks the hostname) [^mysql-config] [^pg-mysql-cloud-tls]. In `vertebra.db.dbapi`, `_normalize_dbapi_tls_kwargs` accepts either `ca_pem` or `ssl_ca` (`str | bytes`, rejecting specifying both non-`None`) across all 10 TLS dialects (`postgres`, `postgresql`, `mysql`, `mssql`, `bigquery`, `spanner`, `spangres`, `databricks`, `db2`, `sybase`) and converts to each config's canonical field and type (`str` on PostgreSQL/MySQL, `bytes` on the remaining 7 dialects) [^dbapi-tls]. `MSSQLConfig` with Entra rejects unencrypted/login-only modes and `trust_server_certificate=True` on remote hosts. `AzureEntraDialer` picks Azure Government/China authorities automatically, whereas standalone configs default to public cloud unless `scope=` is set. Loopback, Unix socket, and Cloud SQL targets keep local defaults [^aws-azure-rs-dialers] [^py-aws-azure-dialers] [^pg-mysql-cloud-tls].
- **Async Driver `aclose()` & Redis Routing Parity**: All 14 `Async*Driver` classes (`AsyncDatabaseDriver` subclasses, `_AsyncRESPDriverBase` subclasses `AsyncRedisDriver`/`AsyncValkeyDriver`, and `AsyncMongoDBDriver`) expose `async def aclose()` delegating to `close()` [^driver-async] [^resp-driver-base]. `RedisConfig` exposes opt-in `read_from_replicas: bool = False` and `enable_capa_redirect: bool = False` (included in `BaseRESPConfig.pool_key()`), leaving Redis defaults unchanged while matching Valkey's cluster routing surface [^redis-config].
- **Offline Mock Verification**: Cloud dialers and token providers (AWS RDS/DSQL SigV4, `source_profile`, cached SSO, `credential_process`, STS, ECS, IMDSv2, Azure Entra dialers, Cloud SQL, AlloyDB `v1beta`/`v1alpha`), enterprise/cloud auth paths (MongoDB `GSSAPI` config/URL validation, Entra `FEDAUTH`, Oracle SEPS `ewallet.p12`/`cwallet.sso` PBES2 and 3DES PKCS#12 parsing, `external_account` WIF), and external cloud/enterprise DB wire features lacking default live CI execution (BigQuery sessions/REST/Arrow Storage API fallback, Spanner `lazy_begin`/queue stores, MSSQL `[MC-SQLR]` browser UDP resolution/`nextset`/`FEDAUTH`, and Oracle queue stores `:named` binds/`JSON_VALUE`/`MERGE`) are verified in default CI against in-process loopback harnesses, synthetic responders, or driver doubles rather than live cloud services. `vertebra-mysql` gates `MySQLWireTestServer` (`loopback.rs`) behind the Cargo `test-server` feature so release wheels omit the test server while development builds and wire tests enable it [^crdb-alloydb] [^oracle-queue] [^spanner-queue] [^oracle-seps].
- **Opt-In Live Cloud & Container Suites**: CockroachDB (`--cluster=<id>`, `SAVEPOINT cockroach_restart`, `RESET ALL`) is covered by the opt-in container suite [`test_cockroachdb_live.py`](../../../../../tests/integration/db/test_cockroachdb_live.py)[^crdb-live-tests] (`make db-conformance ENGINE=cockroachdb`, gated on `VERTEBRA_CONFORMANCE_COCKROACHDB_DSN`, `VERTEBRA_CONFORMANCE_DOCKER=1`, `VERTEBRA_LIVE_COCKROACHDB=1`, or `cockroachdb` in `VERTEBRA_CONFORMANCE_ENGINES`). Live Google Cloud SQL (`:3307` for PostgreSQL, MySQL, and SQL Server), AlloyDB (`:5433`), BigQuery, and Spanner paths are wired into opt-in `VERTEBRA_LIVE_*` tests in [`test_gcp_cloud_db_live.py`](../../../../../tests/integration/db/test_gcp_cloud_db_live.py)[^gcp-live-tests]; live AWS RDS IAM, AWS Aurora DSQL IAM, Azure Entra ID (PostgreSQL, MySQL, and SQL Server `FEDAUTH`), and SQL Server `[MC-SQLR]` Browser named-instance paths are wired into opt-in `VERTEBRA_LIVE_*` tests in [`test_multicloud_and_named_instance_live.py`](../../../../../tests/integration/db/test_multicloud_and_named_instance_live.py)[^multicloud-live-tests]; and live Databricks SQL Warehouse and HiveServer2 Thrift cluster paths are wired into opt-in `VERTEBRA_CONFORMANCE_DATABRICKS_DSN` / `VERTEBRA_CONFORMANCE_DATABRICKS_CLUSTER_DSN` tests in [`test_databricks_live.py`](../../../../../tests/integration/db/test_databricks_live.py)[^databricks-live-tests]. All of these live cloud and external vendor paths remain unverified during offline CI, which exercises only their config resolvers, wire harnesses, and recording doubles.
- **CI Gates**: Live DuckDB `httpfs` tests require `VERTEBRA_CONFORMANCE_DUCKDB_HTTPFS=1` (outbound network needed for `INSTALL httpfs`), and `conformance-oracle` in `.github/workflows/ci.yml` uses `continue-on-error: true` to isolate Oracle Free container startup variance [^ci-workflow].

## Native projections and driver comparisons

MongoDB counts documents, arrays and JavaScript scopes toward a nesting limit of 128. At depth 129 the driver raises `DataError`. Keep scalar conversion separate from recursive traversal so a valid document fits the default worker stack [^bson-depth].

Pooled async PostgreSQL can read cached single statements on the Python event loop via `PersistentLoopReader` [^postgres-loop]. Keep client and pool settings equal when comparing drivers. For Arrow IPC, measure opening a stream separately from iterating the batches. The [benchmark guide](../../testing/benchmarks-and-free-threaded.md) covers release profiles, comparator selection and result storage [^duck-bench].

## Oracle Session & Pool Caveats

- Sync Oracle calls run on the calling thread under the session mutex, while async calls and `Close` run on `vtb-ora-worker`; mixing sync and async on one session does not guarantee FIFO ordering.
- Out-bind values and session-context tracking return only from `execute` and `execute_dml`. Fetch methods reset `out_binds` to `None`, so statements needing both rows and out-binds must use `cursor()` or `checkout_cursor()`.
- Pooled Oracle release dispatches `WorkerCommand::ResetIfDirty`: skips rollback when `!in_transaction && !may_have_open_txn`, but sends rollback after any query/DML/pipeline because those commands mark `may_have_open_txn`.
- Pure-Rust Oracle SEPS (`vertebra-oracle/src/seps.rs`) supports standard PBES2+PBKDF2+AES-CBC PKCS#12 `ewallet.p12` wallets as well as legacy 3DES PKCS#12 PBE schemes (`pbeWithSHAAnd3-KeyTripleDES-CBC` and `pbeWithSHAAnd2-KeyTripleDES-CBC`), across both `ewallet.p12` and empty-password 12-byte SSO-prefixed `cwallet.sso` containers (verified via RFC 7292 `MacData` HMAC when present, bounded to `4 MiB` and capped PBKDF2/PBE iteration budgets) [^oracle-seps]. Proprietary obfuscated `orapki`/`mkstore` auto-login `cwallet.sso` password headers are not supported [^oracle-seps].
- Oracle `IN OUT` `OracleOutBindVar` parameters read element `0` as the initial input value and infer the bind buffer type from the declared `OracleOutBindVar` type/size; `rowfactory` exceptions raised mid-batch consume the rows already popped from the cursor fetch buffer.
- **Parse-Only `describe()` & `OracleColumn.char_length`**: `WorkerCommand::Describe` (`SyncOracleDriver.describe` / `AsyncOracleDriver.describe` and pure-Rust `OracleWorkerHandle::{describe_sync, describe_async}`) validates queries locally via `validate_describable_query_sql` (single-pass lexer handling `--`, `/*...*/`, `'...'`, `"..."`, and `q'[...]'`, accepting only `SELECT` or `WITH` queries and rejecting unquoted `;`) and checks `Statement::{is_ddl, is_dml, is_plsql, is_query}` with `.exclude_from_cache().fetch_lobs()` before calling `ensure_fully_parsed()` so Oracle never executes DDL during describe and preserves `CLOB`/`NCLOB`/`BLOB` metadata [^oracle-sql-facts]. Because `oracledb 26.0.0-beta.7` exposes `Metadata::max_size()` without a separate character-length accessor, `OracleColumn.char_length` is populated from `meta.max_size()` for `CHAR`, `VARCHAR2`, `NCHAR`, and `NVARCHAR2` columns (`None` for non-character types).
- **Upstream Blocker Review Note — Oracle `ECID` Wire Propagation (`oracledb = "=26.0.0-beta.7"`, `Refs #719`)**: `oracledb 26.0.0-beta.7` exposes `Connection::{set_client_identifier, set_module, set_action, set_client_info, set_db_op}` but omits `Connection::set_ecid`. `attrs.ecid` therefore remains local-only diagnostic staging (recorded in `pending_session_attrs`, `active_session_attrs`, and the local TTC `0x11 0x6e` `last_piggyback_frame`, and cleared on untagged pool return via `reset_untagged_session_attrs` and `purity="NEW"` via `reset_for_new_purity`) rather than being forwarded to `SYS_CONTEXT('USERENV', 'ECID')`. `test_oracle_26ai_ecid_propagation_and_pool_reset` stays marked skipped with this blocker reason until an upstream `oracledb` release adds `Connection::set_ecid`.
- **Upstream Blocker Review Note — Oracle In-Memory Wallet Material (`oracledb = "=26.0.0-beta.7"`, `Refs #732`)**: `oracledb 26.0.0-beta.7` exposes only `Config::set_wallet_location(&str)` and reads `Path::new(wallet_location).join("ewallet.pem")` from disk during TLS connect (`src/transport.rs`). For in-memory `.zip` / `pem_cert_data` buffers and `.zip` `wallet_location` archives carrying `ewallet.pem`, `EphemeralWalletDir` materializes an owner-only temporary directory (`0o700` dir, `0o600` `create_new` writing only `ewallet.pem`, redacted `Debug`) immediately before `oracledb::connect` and overwrites the file with zeros before unlinking and removing the directory on `Drop` (skipping wallet dir creation when `ewallet.pem` is absent for 1-way TCPS / SEPS-only zips) [^oracle-dialer-ephemeral]. `seps.rs::discover_seps_wallet` extracts `cwallet.sso` / `ewallet.p12` from bounded `b"PK"` in-memory zip buffers directly without disk I/O [^oracle-seps].
- **Upstream Blocker Review Note — Oracle `tls_profile="strict"` (`oracledb = "=26.0.0-beta.7"`, `Refs #732`)**: `oracledb 26.0.0-beta.7` constructs `rustls::ClientConfig` internally in `CustomClientCertResolver::get_tls_config` (`src/transport.rs`) using `with_safe_default_protocol_versions()` and provides no hook to inject a custom `rustls::ClientConfig`, TLS 1.3 restriction, or key-exchange group list. `config.rs::parse_supported_tls_profile` and `OracleCore.normalize_tls_profile` fail closed on `tls_profile="strict"`.

## DuckDB Execution, Cursors & Secrets

DuckDB release medians on arm64 macOS use 50 warmups and 500 iterations per case. The direct driver takes 116.71 µs for a bound point select against 89.31 µs for the DuckDB wheel. The 1,000-row scan takes 77.71 µs against 175.02 µs. SQLSpec runs an unparameterized select in 38.54 µs against 219.13 µs. Only the direct driver retains a comparator exception.

- A failed execution discards the cached statement. Schema changes and transaction rollback invalidate cached metadata [^duck-reuse].
- SQLite also compares live column names after stepping a statement. An external connection can rename a column without changing the column count [^sqlite-epoch].
- **Sync Cursor & Named Memory Sharing (`cursor.rs::SyncDuckDBCursor`, `inner.rs::DuckDBInner`)**: `lastrowid` is always `None`. `TIMESTAMP` and top-level or nested (`List`/`Array`/`Struct`/`Map`) `TIMESTAMPTZ` values read back as UTC-aware `datetime` and `UUID` as `str` (nested `Union` values decode without child timezone metadata). Named `:memory:<name>` catalogs share state within a single process only via `Weak<NamedMemorySeed>` entries in `NAMED_MEMORY_REGISTRY` (rejecting conflicting `read_only` or custom engine settings); anonymous `:memory:` pools remain isolated per config. Empty `executemany` returns `rowcount == 0` without calling DuckDB or starting a lazy transaction [^duckdb-inner-rs].
- Concurrent calls on the same async DuckDB cursor raise `InterfaceError`. Cancellation clears the previous result and signals the running statement. A late completion must leave any later execution intact.
- **Driver & Secrets (`driver.py`)**: Drivers bind single-call methods on connect and swap to `_raise_closed` on close; `_client=` test doubles must implement `fetch_rows`, `fetch_dicts`, `fetch_value`, and `execute_dml`. Dynamic secrets refresh on open, lazily before query/DML/Arrow/transaction dispatch (`force=False` generation/interval check, failing loud when a required dynamic secret refresh fails rather than serving an expired token), on explicit `refresh_secrets()`, and on HTTP 401/403 (re-raising the original error with failed refresh attached as a note). `DuckDBSecretConfig.to_create_secret_sql()` emits `TEMPORARY SECRET` when `persistent=False`, permitted even on `read_only=True` connections. Native sync and async cursors across SQL, analytical, and NoSQL engines (including `SyncDuckDBCursor`/`AsyncDuckDBCursor` and `ArrowCursor`) implement `with` and `async with` context managers that close the cursor on exit [^duckdb-cursor] [^db-arrow].

## SQL Server, Spanner & BigQuery Cursor Paths

- **SQL Server (`adapters/mssql/`)**: Queries run on native `SyncMSSQLCursor` / `AsyncMSSQLCursor`; `nextset()` on `SyncMSSQLCursor`, `AsyncMSSQLCursor`, and `_AsyncMSSQLTokenCursor` steps through buffered `SELECT_MULTI` result sets (verified against synthetic TDS responses) [^mssql-cursor]. `MSSQLConfig.ca_pem` (`bytes | str | None`, normalized to PEM bytes and accepted via URL `ca_pem=`) configures custom root CA trust on `tiberius` and Cloud SQL connections [^mssql-entra]. Named-instance resolution (`host\instance` / `MSSQLConfig.instance_name` with `port=None`) queries SQL Server Browser `[MC-SQLR]` UDP `1434` (`browser.rs`, up to 3 attempts at 1.5s timeout, 256-entry 300s process cache invalidated on TCP connect failure); unit tests verify it against synthetic UDP responders, while live named-instance runs are opt-in via `VERTEBRA_LIVE_MSSQL_NAMED_INSTANCE` (or `VERTEBRA_LIVE_MSSQL_HOST` + `VERTEBRA_LIVE_MSSQL_INSTANCE`) in `test_multicloud_and_named_instance_live.py` and remain unverified in offline CI [^multicloud-live-tests]. The self-contained Django SQL Server backend (`vertebra.extensions.django.db.backends.mssql`) is verified live on SQL Server 2022 Docker [^django-mssql-live-tests], with `vertebra-mssql` inlining `NULL` parameter binds and routing batch-scoped DDL and savepoint commands via `simple_query()`. Broker leases attach once in `connect()` to the Rust lease guard and release on `close()` or GC drop. `MSSQLCore.rewrite_placeholders` remains for config/SQLSpec callers. Arrow export maps TDS `Decimaln`/`Numericn` to `DataType::Decimal128(p, s)`, `Timen` to `DataType::Time64(TimeUnit::Nanosecond)`, and `Guid` to `DataType::FixedSizeBinary(16)` with `ARROW:extension:name = "arrow.uuid"` (RFC 4122 big-endian bytes); because `tiberius::Column` does not expose declared decimal `(precision, scale)` publicly, live TDS queries infer `(p, s)` from decoded rows and fall back to `Decimal128(38, 0)` on empty or all-`NULL` decimal result sets unless `MssqlColumnMeta::with_decimal_meta` is supplied [^mssql-arrow-export]. In `bulk_load.rs`, `MssqlBatchReader::bind` routes `FixedSizeBinary(16)` fields carrying `arrow.uuid` to `ColumnData::Guid` (leaving raw `FixedSizeBinary` as `ColumnData::Binary`), binds `Decimal128` as `ColumnData::Numeric`, and formats `Time64(Nanosecond)` via `format_time_100ns` as `ColumnData::String("HH:MM:SS.fffffff")` at 100-nanosecond `TIME(7)` resolution (truncating sub-100ns nanoseconds; `tiberius 0.13.0` `BulkLoad` accepts `ColumnData::String` for `NVARCHAR`/staging targets and does not expose native `VarLenType::Timen` bulk-load encoding) [^mssql-bulk-load].
- **Spanner (`adapters/spanner/` & SQLSpec)**: Queries and transactions run on native `SyncSpannerCursor` / `AsyncSpannerCursor`; `cursor()` delegates to active transactions when `staleness is None` (or `lazy_begin=True` with strong/unset staleness) and opens a lazy `ReadWrite` transaction on `_active_transaction` when `lazy_begin=True` without an active transaction (`begin_read_write_transaction(..., lazy_begin=True)` for sync, synchronous `lazy_read_write_transaction(...)` for async), rejecting non-strong `staleness` with `NotSupportedError`. `FakeSpannerClient` / `FakeAsyncSpannerClient` in `tests/_support/sql_adapters/spanner.py` still reject `lazy_begin=True` and omit `lazy_read_write_transaction`, while real `lazy_begin` and `lazy_read_write_transaction` behavior (including reusing an active transaction in `test_cursor.py`) is verified against the in-process gRPC wire harness (`SpannerWireState`), emulator SQLAlchemy/Django runs pass in `test_gcp_emulators_live.py` [^gcp-emulators-live-tests], and live hosted Spanner runs remain opt-in via `test_gcp_cloud_db_live.py` [^gcp-live-tests]. `SpannerExecutionContext.create_cursor()` rejects DDL inside an active transaction with `InvalidRequestError` and temporarily runs clean-connection DDL in autocommit mode across execution. `BigQuery` and `Spanner` SQLAlchemy reflection normalizes `str` subclasses (`quoted_name`) when serializing JSON fallback values. In SQLSpec, `SpannerAsyncDriver.with_cursor` wraps injected sync drivers in `_ThreadedAsyncCursor` (`asyncio.to_thread`). `SpannerConfig` instances carrying a shared `SyncGcpTokenCache` / `AsyncGcpTokenCache` (`token_cache`) are not picklable across processes and include `(principal, target_service_account, id(token_cache))` in `pool_key()`.
- **BigQuery (`adapters/bigquery/`)**: Queries, DML, scripts, and existing-session transactions run on native cursors. `CursorQueryOptions` and `SyncBigQueryDriver.cursor` / `AsyncBigQueryDriver.cursor` support `create_session: bool = False` (rejecting combining `session_id` and `create_session=True` with `InterfaceError`, and sending `createSession` on the first query when no session is bound) [^bigquery-cursor]; initial session creation in `begin()` (`_session_id is None`) still calls `client.query("BEGIN TRANSACTION", None, None, True)` directly to establish and capture `_session_id`. `BigQueryClient` also exposes backpressured `read_table_stream` (`ArrowStreamSource` over bounded `mpsc` with `LZ4_FRAME`/`ZSTD` IPC validation, `TableModifiers.snapshot_time`, and per-stream `offset` resume), `submit_query_job_and_wait` (polling `jobs.get` without draining REST JSON rows), and `cancel_job` (`POST .../jobs/{jobId}/cancel`), and `SyncBigQueryDriver.select_to_arrow` / `AsyncBigQueryDriver.select_to_arrow` forward `snapshot_time_unix_micros` to Storage Read or emit `FOR SYSTEM_TIME AS OF TIMESTAMP_MICROS(...)` on validated bare table REST fallback while failing closed on arbitrary SQL queries. `SyncBigQueryDriver.pipeline(*, transaction: bool = False)` and `AsyncBigQueryDriver.pipeline(*, transaction: bool = False)` (`SyncBigQueryPipeline` / `AsyncBigQueryPipeline`) execute queued operations sequentially in FIFO order without savepoints (`transaction=False` by default, matching independent statement jobs and SQLSpec `execute_stack`; `transaction=True` wraps in `begin()` / `commit()` / `rollback()` only when not already in a transaction). `BigQueryToolClient` / `AsyncBigQueryToolClient` in `tests/_support/sql_adapters/bigquery.py` accept `create_session: bool = False`, while `_MinimalClient` in `tests/unit/db/adapters/bigquery/test_driver.py` intentionally omits `create_session` to verify `_build_cursor_kwargs` compatibility when `create_session` is `False`. Emulator SQLAlchemy and Django runs pass in `test_gcp_emulators_live.py` [^gcp-emulators-live-tests] (with `BigQueryCompiler.visit_column()` omitting dataset qualifiers on columns and emulator gaps for `INFORMATION_SCHEMA` and multi-statement transactions), while hosted BigQuery runs remain opt-in via `test_gcp_cloud_db_live.py` [^gcp-live-tests]. `SyncBigQueryDriver._run_query` / `AsyncBigQueryDriver._run_query` remain for `select_to_arrow` REST fallback. `BigQueryConfig` instances carrying a shared `token_cache` are not picklable across processes and include `(principal, target_service_account, id(token_cache))` in `pool_key()`.

## IBM Db2 & SAP ASE (Sybase) Runtime Caveats

- **IBM Db2 (`adapters/db2/` & Extensions)**: Live Db2 12.1 Docker runs verify sync and async SQLAlchemy DDL, reflection (`duplicates_constraint` populated for UNIQUE-constraint backing indexes), isolation switching, SQLSpec savepoints, Arrow export, data dictionary, `DB2EventQueueStore`, and `DB2LitestarStore` [^db2-sybase-ext-live-tests]. Db2 rejects untyped `?` markers in `SELECT` projection lists (`SQLCODE=-418`), so queries binding literals in projections must cast parameters (such as `CAST(? AS INT)`). `db2/driver.py` `commit()` clears `_in_transaction = False` in `finally:` because the `in_transaction` property falls through to `bool(self._client.in_transaction)`.
- **SAP ASE / Sybase (`adapters/sybase/` & Extensions)**: Live SAP ASE 16.0 Docker runs verify native sync/async drivers, SQLAlchemy DDL/reflection/isolation, SQLSpec savepoints/data dictionary, `SybaseEventQueueStore`, and `SybaseLitestarStore` [^db2-sybase-ext-live-tests]:
  - `TDS_DYNAMIC` executes as a lightweight stored procedure in `tempdb` and does not update session `@@identity`, rejects control-flow/multi-statement batches (`IF EXISTS ... UPDATE ... ELSE INSERT ...`), and rejects untyped `?` placeholders in function arguments or `? IS NULL` predicates (Msg `2782` and `11060`). `vertebra-sybase` routes parameterized `INSERT`, control-flow/batch SQL, and Msg `2782`/`11060` fallbacks over parameterized `TDS_LANGUAGE` (`has_params=true`, `@p0`, `@p1`, ...).
  - SAP ASE caps `CREATE INDEX` names at 30 bytes unbracketed (28 bytes bracketed); `SybaseEventQueueStore` and `SybaseLitestarStore` generate deterministic 28-character unbracketed index names.
  - SAP ASE `dbo.sysindexes` marks declarative `PRIMARY KEY` and `UNIQUE` constraint backing indexes via `status2 & 2` (with `status & 2048` for primary keys), not `status & 4096`.
  - Upstream `sqlspec` Sybase catalog queries include `CROSS JOIN`, unquoted `AS level` (reserved keyword in SAP ASE), and trailing semicolons; `SybaseSyncDataDictionary` and `SybaseAsyncDataDictionary` normalize these before execution [^sybase-data-dict].
  - Switching `SQLAlchemyAsyncConnection.autocommit = True` commits any open async DBAPI transaction immediately (matching `SyncDBAPIConnection`), preventing SAP ASE Msg `2762` errors on subsequent DDL after isolation-level switches.
- **SQL Conformance Pipeline & Arrow Matrix**: Every `EngineConformanceSpec` in [`test_driver_conformance.py`](../../../../../tests/integration/db/test_driver_conformance.py) sets `supports_pipeline=True` (including Db2, Sybase, BigQuery, Databricks, and Spanner), checked offline against `SyncPipelineCapable` and `AsyncPipelineCapable` by `test_engine_conformance_spec_matches_pipeline_capability`, and Sybase executes the full `load_from_arrow` round-trip. Live Db2 and Sybase conformance runs require `VERTEBRA_CONFORMANCE_DOCKER=1` (or `VERTEBRA_CONFORMANCE_DB2_DSN` / `VERTEBRA_CONFORMANCE_SYBASE_DSN`) and execute in `ci-full.yml` (`db-conformance-full`). Live `test_sync_pipeline_capability` and `test_async_pipeline_capability` runs for BigQuery, Databricks, and Spanner require `VERTEBRA_CONFORMANCE_BIGQUERY_DSN`, `VERTEBRA_CONFORMANCE_DATABRICKS_DSN`, or `VERTEBRA_CONFORMANCE_SPANNER_DSN` / `SPANNER_EMULATOR_HOST` and remain unverified in offline CI.

## Oracle Queue Store Application Columns & Cancel Requests

- `QueueEntry.metadata` is persisted across PostgreSQL, Spanner, MySQL, MSSQL, DuckDB, SQLite, MongoDB, Redis, and Valkey queue stores, while `SyncOracleQueueStore` / `AsyncOracleQueueStore` persist metadata keys bound to a declared `QueueExtraColumn`.
- `ensure_schema()` never creates `extra_columns`; the application owns their types and constraints. It adds `cancel_request_column` as `NUMBER(1) DEFAULT 0 NOT NULL` when missing.
- A missing metadata key binds `NULL`, so a `NOT NULL` application column surfaces `ORA-01400` from `enqueue()`.
- The cancel-request flag is not cleared by `nack`, `release`, `reap_stale`, or `interrupt_task`; a job requeued after `request_cancel` reports the flag again on the next claimer's first `renew_claims`.
- `renew_claims` relies on multi-row `UPDATE ... RETURNING ... INTO` returning one row per renewed job through the native Oracle driver; `test_oracle_26ai_queue_store_extra_columns_and_cancel_requests` covers it against live Oracle 26ai for the async store. The sync store shares the statement builders and is covered against driver doubles only.
- `WorkerRunner` and `StoreQueueBackend` inspect `cancel_requested_job_ids` returned by `heartbeat()` / `renew_claims()` (`QueueHeartbeatResult`) and cancel running tasks cooperatively, settling cancelled claims via `cancel()` rather than requeuing them.
- `StoreQueueBackend` copies enqueue `metadata` onto `QueueEntry.metadata` and merges store-returned values over the payload metadata on read, so a declared column that is `NULL` reads back as `None` for its key.

## TLS Profile Limitations

- `TlsProfile::Strict` (`tls_profile="strict"`, `VERTEBRA_TLS_PROFILE=strict`) restricts protocol version to TLS 1.3 and key exchange groups to `X25519MLKEM768`, `SECP384R1MLKEM1024`, and then `SECP384R1` [^core-tls]. `TlsProfile::Compatible` keeps the `aws-lc-rs` default provider (`DEFAULT_KX_GROUPS`, which omits `SECP384R1MLKEM1024`, pinned in `Cargo.lock` [^cargo-lock]). Cipher suites and signature algorithms remain at the `aws-lc-rs` defaults (TLS 1.3 AES-128-GCM and ChaCha20-Poly1305 stay enabled).
- MySQL/MariaDB (`mysql_async`) and Oracle (`oracledb`) raise a configuration error for `tls_profile="strict"` because their wire crates construct TLS internally without hooks for protocol versions or key exchange groups.
- SQL Server (`tiberius`) only supports `tls_profile="strict"` with `encryption="strict"` (pre-login TLS) or a Cloud SQL connector endpoint.
- BigQuery (`BigQueryConfig.tls_profile` and `ca_pem`), Spanner (`SpannerConfig.tls_profile` and non-googleapis `ca_pem`), Databricks (`DatabricksConfig.tls_profile` defaulting to `"compatible"` with `"strict"` requiring TLS 1.3 and `https://`, plus paired workspace mTLS `client_cert_pem`/`client_key_pem` forbidden in URL query parameters and kept isolated from `PresignedDownloader` and `TokenSource` origins [^databricks-config]), object storage (`tls_profile` across S3/R2/GCS including JSON compose/Azure/OCI/WebDAV/HTTP store configs, rejecting `allow_http=True` or `allow_invalid_certificates=True` with `strict`), and outbound HTTPS clients (`OutboundClientConfig.tls_profile` / `HttpClient(tls_profile=...)`) enforce `tls_profile` (`"compatible"` / `"strict"`), with `strict` rejecting `http://` endpoints.
- **BigQuery Storage API gRPC TLS — Upstream Blocker Review Note (`google-cloud-bigquery = "=0.21.0"`, `google-cloud-gax = "1.16.0"`, `google-cloud-gax-internal = "0.7.23"`, `tonic = "0.14.11"`, `Refs #721`, `Refs #538`, `Refs #486`)**:
  - **Custom `ca_pem` on Storage Read**: Supported on HTTPS endpoints via `Read::builder().with_extension(tonic::transport::ClientTlsConfig)` (consumed by `google-cloud-gax-internal 0.7.23` `grpc::Client::make_endpoint`).
  - **Custom `ca_pem` on Storage Write (Upstream Blocker)**: `google_cloud_bigquery::write::client_builder::ClientBuilder` (`Write::builder()`) keeps `config: gaxi::options::ClientConfig` `pub(super)` and omits `with_extension(...)`. `BigQueryClient::storage_write()` fails closed on HTTPS endpoints when `ca_pem` is set (`BigQueryError::InvalidArgument`) rather than silently ignoring `ca_pem`.
  - **`tls_profile="strict"` on Storage Read & Write (Upstream Blocker)**: Neither `google-cloud-gax-internal 0.7.23` nor `tonic 0.14.11::transport::ClientTlsConfig` accepts a custom `rustls::ClientConfig` to restrict protocol versions to TLS 1.3 and PQ key exchange groups (`X25519MLKEM768`, `SECP384R1MLKEM1024`). Both `BigQueryClient::storage_read()` and `BigQueryClient::storage_write()` fail closed under `TlsProfile::Strict` (`BigQueryError::InvalidArgument`), while BigQuery REST v2 (`jobs.query`, `jobs.insert`, `jobs.get`, `jobs.cancel`) enforces full `TlsProfile::Strict`.
- Cloud SQL / AlloyDB ephemeral RSA key default remains 2048-bit pending live API verification of RSA-3072, and Google Cloud IAP JWT verification remains `ES256`-only per IAP's documented signing algorithm.

## Mandatory Native Codecs & Shared Driver Bases

- **Mandatory `vertebra._vertebra` Codecs & Builders**: Pure-Python fallbacks behind `_vertebra` attribute probes are absent across database adapters: [`OracleCore`](../../../../../python/vertebra/db/adapters/oracle/core.py)[^oracle-core] delegates TNS descriptor parsing, TTC session attribute encoding, 26ai `VECTOR` codecs, and `OSON` encoding/decoding directly to native functions; [`MSSQLCore.rewrite_placeholders`](../../../../../python/vertebra/db/adapters/mssql/core.py)[^mssql-core], [`PostgreSQLCore.encode_jsonb`](../../../../../python/vertebra/db/adapters/postgres/core.py)[^pg-core], `PostgreSQLCore.decode_pgcopy_rows`, `PostgreSQLConfig` / `MySQLConfig` Google Cloud IAM token resolution, and `DuckDBConfig.bootstrap_statements` call `vertebra._vertebra` unconditionally. `PostgreSQLCore.encode_pgcopy_rows` keeps its Python encoder exclusively when `flags != 0` or header extension bytes are present.
- **Per-Engine `driver.py` & `db/driver/` Shared Helpers**: Each engine with sync/async driver twins (`bigquery`, `duckdb`, `mssql`, `mysql`, `oracle`, `postgres`, `spanner`, `sqlite`) defines `_<Engine>DriverBase(CommonDriverMixin[<Engine>Config])` with `__slots__ = ()` in `<engine>/driver.py` and lists it first in both `Sync<Engine>Driver` and `Async<Engine>Driver` so MRO resolves no-I/O members without extra per-query call frames. Cross-engine shared helpers live under `python/vertebra/db/driver/`—[`_common.py`](../../../../../python/vertebra/db/driver/_common.py)[^driver-common] (`CommonDriverMixin`, `build_dialer_driver`, `normalize_tls_profile`, `hydrate_query_rows`, `MUTATING_VERBS`, `leading_verb`), [`_async.py`](../../../../../python/vertebra/db/driver/_async.py)[^driver-async] (`select_rows`), [`sql_queue.py`](../../../../../python/vertebra/db/driver/sql_queue.py)[^queue-rows] (`parse_headers`, `serialize_headers`, `row_to_reservation`, `parse_table_identifier`), [`resp.py`](../../../../../python/vertebra/db/driver/resp.py)[^resp-driver-base] (`_RESPDriverBase`, `SyncRESPDriverBase`, `AsyncRESPDriverBase`), and [`resp_notify.py`](../../../../../python/vertebra/db/driver/resp_notify.py)[^resp-notify-base] (`RESPNotifyConfig`, `SyncRESPNotificationSource`, `AsyncRESPNotificationSource`, `_hydrate_payload`)—with Arrow capsule proxies in [`db/arrow.py`](../../../../../python/vertebra/db/arrow.py)[^db-arrow] (`ArrowStreamView`, `ArrowArrayView`) and embedding vector helpers in [`bigquery/embeddings.py`](../../../../../python/vertebra/db/adapters/bigquery/embeddings.py)[^bigquery-embeddings] and [`spanner/embeddings.py`](../../../../../python/vertebra/db/adapters/spanner/embeddings.py)[^spanner-embeddings] (`extract_vector`, `VERTEX_TASK_TYPES`), leaving `python/vertebra/db/adapters/` strictly to the 15 engine packages.
- **Strict Hydration & Canonical Public Names**: `db/driver/_common.py::hydrate_query_rows` and `db/driver/resp_notify.py::_hydrate_payload` propagate schema validation, `ChangeFeed`, and `b64:` decode errors directly rather than falling back to raw bytes (plain notification payloads without a `ChangeFeed` or `b64:` prefix still return raw bytes unchanged). Public naming uses `hash_slot` on `RedisCore` and `ValkeyCore`, `MySQLConfig.parse_dsn_params_sync` / `parse_dsn_params_async`, `AsyncOracleDriver.exec_returning`, and `PostgreSQLConfig.pooler_mode` / `pgbouncer`.
- **`threshold_rows` differences**: `select_to_arrow` keeps results below `threshold_rows` (256 by default) out of shared memory [^db-arrow]. PostgreSQL includes the limit itself, and the other drivers stop one row short of it. Databricks accepts the option but always uses shared memory, because Cloud Fetch data goes there without being decoded. SQLite accepts `threshold_rows` for API compatibility and always returns results through its shared-memory Arrow IPC cursor. BigQuery applies `threshold_rows` on its fallback query path; the Storage Read API fast path (`read_table_arrow`) streams straight into shared memory. Oracle treats `threshold_rows=0` as `force_shm=True` on the native `query_arrow` path (other custom non-default thresholds use `ArrowCursor.from_rows`), and `vertebra-oracle` keeps single-batch `query_arrow` offload detached from the GIL so `force_shm=False` can keep results over 64 KiB inline. SQLSpec adapters do not pass `arrow_threshold_rows` to the driver, so direct SQLSpec reads use the default.

## Related Context

- [PostgreSQL Native Driver Limitations](postgres-limitations.md)
- [Database Drivers & Cloud Dialers](database-drivers-and-dialers.md)

[^pg-driver]: `python/vertebra/db/adapters/postgres/driver.py::SyncPostgreSQLDriver` — Native PostgreSQL drivers over `vertebra.db.adapters.postgres._native`.
[^pg-queue]: `python/vertebra/framework/queues/backends/postgres.py::PostgreSQLQueueBackend` — PostgreSQL queue backend native queue stores.
[^pg-stub]: `python/vertebra/db/adapters/postgres/_native.pyi` — Native `vertebra.db.adapters.postgres._native` client, pool, COPY, Arrow, and listener stubs.
[^duckdb-core]: `python/vertebra/db/adapters/duckdb/core.py::DuckDBCore` — `DuckDBCore` parameter normalization for Arrow row ingestion.
[^duckdb-secret]: `python/vertebra/db/adapters/duckdb/config.py::DuckDBSecretConfig` — Cloud-agnostic DuckDB `CREATE SECRET` declaration.
[^gcs-secrets]: `python/vertebra/storage/_secrets.py::SyncGcsBearerSecretProvider` — Shipped DuckDB GCS OAuth2 bearer secret providers in `vertebra.storage`.
[^duckdb-driver]: `python/vertebra/db/adapters/duckdb/driver.py::SyncDuckDBDriver` — DuckDB driver HTTP 401/403 regex invalidation and startup cleanup.
[^queue-store-protocol]: `python/vertebra/db/driver/capabilities.py::AsyncQueueStore` — Extended `AsyncQueueStore` and `SyncQueueStore` protocol methods and `QueueReservation` record.
[^ci-workflow]: `.github/workflows/ci.yml` — Non-blocking `conformance-oracle` job and `test-db-conformance` matrix.
[^datafusion-core]: `python/vertebra/db/adapters/datafusion/core.py::DataFusionCore` — DataFusion session builder, source registration, and planner helpers.
[^entra-auth]: `python/vertebra/db/cloud/azure.py::AzureEntraTokenProvider` — Azure Entra ID database token provider and PostgreSQL/MySQL/MSSQL/Redis/Valkey default scope wiring.
[^gcp-wif]: `crates/vertebra-core/src/gcp_auth/source.rs::parse_external_account_json` — Google Cloud `external_account` workload identity federation parser and restrictions.
[^mssql-entra]: `python/vertebra/db/adapters/mssql/config.py::MSSQLConfig` — SQL Server `AZURE_MSSQL_SCOPE` normalization and `set_aad_token` reconnect override behavior.
[^driver-stubs]: `python/vertebra/db/adapters/bigquery/_native.pyi::BigQueryQueryResult` — Stub-only `@type_check_only` `TypedDict` shapes in `db/adapters/{bigquery,spanner}/_native.pyi`.
[^crdb-alloydb]: `crates/vertebra-postgres/src/session/connection_tx.rs::PostgresConnection.reset_for_pool_return` — CockroachDB `RESET ALL` / `cockroach_restart` and AlloyDB `v1beta`/`v1alpha` fallback wire contracts.
[^oracle-queue]: `python/vertebra/db/adapters/oracle/queue.py::AsyncOracleQueueStore` — Extended Oracle queue store methods, `JSON_VALUE` key lookups, and forever-safe `vertebra_queue_unique_keys` cleanup.
[^spanner-queue]: `python/vertebra/db/adapters/spanner/queue.py::AsyncSpannerQueueStore` — Extended Spanner queue store methods across GoogleSQL and Spangres dialects with transactional `reserve_identity` and `cleanup_terminal`.
[^aws-azure-rs-dialers]: `crates/vertebra-db/src/dialer.rs::AwsRdsDialer` — Native AWS RDS, Aurora DSQL, and Azure Entra dialer metadata, SigV4 token signing, and bundled AWS RDS Root CAs.
[^aws-sigv4-auth]: `python/vertebra/db/cloud/aws.py::AWSRDSIAMTokenProvider` — Ambient AWS SigV4 credential chains (`~/.aws`, Web Identity STS, ECS, IMDSv2) and temporary credential expiry clamping.
[^py-aws-azure-dialers]: `python/vertebra/db/cloud/aws.py::SyncAWSRDSDialer` — Python sync/async AWS RDS, Aurora DSQL, and Azure Entra `verify-full` TLS dialers and `connection_kwargs()`.
[^pg-mysql-cloud-tls]: `python/vertebra/db/adapters/postgres/options.py::build_native_client_options` — PostgreSQL and MySQL Azure Entra default scopes, bundled RDS Root CA attachment, and remote TLS enforcement.
[^cargo-release-profile]: `Cargo.toml` — Rust workspace `[profile.release]` `panic = "unwind"` policy.
[^arrow-cursor-ipc]: `crates/vertebra-py/src/db/cursor.rs::ArrowCursor` — Single-pass `CompiledIpcLayout` validation, overflow guards, cached `validated` flag, and `to_pylist` signal and row-ceiling checks.
[^bench-arrow-ipc]: `tools/benchmarks/micro.py::benchmark_arrow_ipc_stream` — Release Arrow IPC stream open and iteration microbenchmark.
[^bench-sql-check]: `tools/benchmarks/adapters/sql/comparators.py::check_report_against_comparators` — Adapter benchmark comparator check and allow-list enforcement.
[^driver-common]: `python/vertebra/db/driver/_common.py::CommonDriverMixin` — Shared driver base mixin, `build_dialer_driver`, `normalize_tls_profile`, `hydrate_query_rows`, and SQL verb helpers.
[^driver-async]: `python/vertebra/db/driver/_async.py::select_rows` — Asynchronous base driver contracts and shared `select_rows` helper.
[^db-arrow]: `python/vertebra/db/arrow.py::ArrowStreamView` — Arrow IPC cursor and `ArrowStreamView` / `ArrowArrayView` capsule proxies.
[^bigquery-embeddings]: `python/vertebra/db/adapters/bigquery/embeddings.py::extract_vector` — BigQuery SQL embedding pushdown, `VERTEX_TASK_TYPES`, and `extract_vector` helper.
[^spanner-embeddings]: `python/vertebra/db/adapters/spanner/embeddings.py::extract_vector` — Spanner SQL embedding pushdown, `VERTEX_TASK_TYPES`, and `extract_vector` helper.
[^resp-driver-base]: `python/vertebra/db/driver/resp.py::_RESPDriverBase` — Shared synchronous and asynchronous RESP driver bases for Redis and Valkey.
[^resp-notify-base]: `python/vertebra/db/driver/resp_notify.py::SyncRESPNotificationSource` — Shared RESP notification source bases and strict payload hydration.
[^queue-rows]: `python/vertebra/db/driver/sql_queue.py::row_to_reservation` — Shared SQL queue row decoding, header serialization, and table identifier helpers.
[^oracle-core]: `python/vertebra/db/adapters/oracle/core.py::OracleCore` — Oracle native codec bindings (TNS, TTC session attributes, `VECTOR`, and `OSON`).
[^mssql-core]: `python/vertebra/db/adapters/mssql/core.py::MSSQLCore` — MSSQL native placeholder rewriter binding.
[^pg-core]: `python/vertebra/db/adapters/postgres/core.py::PostgreSQLCore` — PostgreSQL native JSONB and `PGCOPY` codec bindings.
[^duck-reuse]: `crates/vertebra-duckdb/src/exec.rs::prepare_cached` — DuckDB cached statements.
[^duck-options]: `python/vertebra/db/adapters/duckdb/config.py` — DuckDB extension and statement-cache defaults.
[^sqlite-epoch]: `crates/vertebra-sqlite/src/worker.rs::schema_epoch` — SQLite schema invalidation.
[^duck-bench]: `tools/benchmarks/adapters/sql/comparators.py` — Approved comparator gaps.

[^bson-depth]: `crates/vertebra-mongodb/src/bson_encode.rs::validate_raw_depth` checks raw values before materializing a scope.
[^postgres-loop]: `crates/vertebra-postgres/src/cursor.rs::PersistentLoopReader` manages reads from the pooled connection.
[^core-tls]: `crates/vertebra-core/src/tls.rs::TlsProfile`: `TlsProfile` protocol versions and `Strict` key exchange groups (`X25519MLKEM768`, `SECP384R1MLKEM1024`, `SECP384R1`).
[^cargo-lock]: `Cargo.lock`: Pinned `rustls 0.23.49` and `aws-lc-rs 1.20.0` versions.
[^oracle-seps]: `crates/vertebra-oracle/src/seps.rs::SepsCredentialStore`: Pure-Rust Oracle SEPS PKCS#12 PBES2 and 3DES wallet parser.
[^oracle-dialer-ephemeral]: `crates/vertebra-oracle/src/dialer.rs::EphemeralWalletDir`: Oracle `EphemeralWalletDir` mode-`0700`/`0600` zeroize-before-unlink mTLS PEM staging.
[^oracle-sql-facts]: `crates/vertebra-oracle/src/client/sql_facts.rs::validate_describable_query_sql`: Oracle parse-only `Describe` local DDL/DML/PLSQL guard and lexer.
[^mssql-cursor]: `crates/vertebra-mssql/src/cursor.rs::SyncMSSQLCursor`: Native MSSQL cursors, context managers, and `nextset` multi-result stepping.
[^bigquery-cursor]: `crates/vertebra-bigquery/src/cursor.rs::CursorQueryOptions`: BigQuery cursor query options including `create_session` and context managers.
[^duckdb-cursor]: `crates/vertebra-duckdb/src/cursor.rs::SyncDuckDBCursor`: Native DuckDB sync and async cursor context managers.
[^django-plugin]: `python/vertebra/extensions/django/plugin.py::VertebraPlugin`: Django `VertebraPlugin` allowlisting all 8 self-contained database backends.
[^django-duckdb-ops]: `python/vertebra/extensions/django/db/backends/duckdb/base.py::DuckDBOperations`: DuckDB Django sequence reset, `ON DELETE` rejection, and UTC-offset timezone shifts.
[^crdb-live-tests]: `tests/integration/db/test_cockroachdb_live.py`: Opt-in CockroachDB container integration suite (`make db-conformance ENGINE=cockroachdb`).
[^gcp-live-tests]: `tests/integration/db/test_gcp_cloud_db_live.py`: Opt-in live GCP Cloud SQL, AlloyDB, BigQuery, and Spanner integration suite.
[^multicloud-live-tests]: `tests/integration/db/test_multicloud_and_named_instance_live.py`: Opt-in live AWS RDS/DSQL, Azure Entra `FEDAUTH`, and MSSQL `[MC-SQLR]` Browser named-instance suite.
[^databricks-live-tests]: `tests/integration/db/test_databricks_live.py`: Opt-in live Databricks SQL Warehouse and HiveServer2 Thrift cluster integration suite.
[^django-mssql-live-tests]: `tests/integration/extensions/test_django_mssql_live.py`: Live SQL Server 2022 Django backend integration suite.
[^gcp-emulators-live-tests]: `tests/integration/extensions/test_gcp_emulators_live.py`: Live BigQuery and Spanner emulator SQLAlchemy and Django integration suite.
[^db2-sybase-ext-live-tests]: `tests/integration/extensions/test_db2_sybase_extensions_live.py`: Live IBM Db2 12.1 and SAP ASE 16.0 SQLAlchemy and SQLSpec integration suite.
[^sybase-data-dict]: `python/vertebra/extensions/sqlspec/adapters/sybase/data_dictionary.py`: SAP ASE SQLSpec data dictionary query normalization (`CROSS JOIN`, `[level]`, trailing semicolons).
[^mysql-config]: `python/vertebra/db/adapters/mysql/config.py::MySQLConfig`: `MySQLConfig.effective_ssl_ca` lazy AWS RDS root CA resolution without in-place `ssl_ca` mutation.
[^databricks-config]: `python/vertebra/db/adapters/databricks/config.py::DatabricksConfig`: Databricks workspace mTLS (`client_cert_pem`/`client_key_pem`), URL query rejection, and `tls_profile` validation.
[^redis-config]: `python/vertebra/db/adapters/redis/config.py::RedisConfig`: Redis opt-in `read_from_replicas` and `enable_capa_redirect` flags.
[^dbapi-tls]: `python/vertebra/db/dbapi/_sync.py::_normalize_dbapi_tls_kwargs`: Unified `ca_pem` and `ssl_ca` (`str | bytes`) normalization across 10 TLS dialects.
[^duckdb-inner-rs]: `crates/vertebra-duckdb/src/inner.rs::DuckDBInner`: Process-local `NAMED_MEMORY_REGISTRY` weak-seed sharing and nested `TIMESTAMPTZ` decoding hints.
[^mssql-arrow-export]: `crates/vertebra-mssql/src/arrow_export.rs::column_to_arrow_field`: MSSQL typed Arrow `Decimal128` fallback, `Time64(Nanosecond)`, and `arrow.uuid` export.
[^mssql-bulk-load]: `crates/vertebra-mssql/src/bulk_load.rs::MssqlColumnReader`: MSSQL BulkLoad `arrow.uuid` `Guid` binding and 100ns `TIME(7)` formatting.
