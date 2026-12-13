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
- id: duck-reuse
  resource: repo:src/rs/vertebra-duckdb/src/exec.rs::prepare_cached
  title: DuckDB cached statements
- id: duck-options
  resource: repo:src/py/vertebra/db/adapters/duckdb/config.py
  title: DuckDB extension and statement-cache defaults
- id: sqlite-epoch
  resource: repo:src/rs/vertebra-sqlite/src/worker.rs::schema_epoch
  title: SQLite schema invalidation
- id: duck-bench
  resource: repo:tools/benchmarks/adapters/sql/comparators.py
  title: Approved comparator gaps
- id: gcs-secrets
  resource: repo:src/py/vertebra/storage/_secrets.py::SyncGcsBearerSecretProvider
  title: Shipped DuckDB GCS OAuth2 bearer secret providers in vertebra.storage
- id: pg-driver
  resource: repo:src/py/vertebra/db/adapters/postgres/driver.py::SyncPostgreSQLDriver
  title: PostgreSQL drivers re-exported over native _sync and _async engines
- id: pg-queue
  resource: repo:src/py/vertebra/framework/queues/postgres.py::PostgreSQLQueueBackend
  title: PostgreSQL queue backend native queue stores
- id: pg-stub
  resource: repo:src/py/vertebra/_postgres.pyi
  title: Native vertebra._postgres client, pool, COPY, Arrow, and listener stubs
- id: duckdb-core
  resource: repo:src/py/vertebra/db/adapters/duckdb/core.py::DuckDBCore
  title: DuckDBCore parameter normalization for Arrow row ingestion
- id: duckdb-secret
  resource: repo:src/py/vertebra/db/adapters/duckdb/config.py::DuckDBSecretConfig
  title: Cloud-agnostic DuckDB CREATE SECRET declaration
- id: duckdb-driver
  resource: repo:src/py/vertebra/db/adapters/duckdb/driver.py::SyncDuckDBDriver
  title: DuckDB driver HTTP 401/403 regex invalidation and startup cleanup
- id: ci-workflow
  resource: repo:.github/workflows/ci.yml
  title: Non-blocking conformance-oracle job and test-db-conformance matrix
- id: datafusion-core
  resource: repo:src/py/vertebra/db/adapters/datafusion/core.py::DataFusionCore
  title: DataFusion session builder, source registration, and planner helpers
- id: entra-auth
  resource: repo:src/py/vertebra/db/driver/_entra_auth.py::AzureEntraTokenProvider
  title: Azure Entra ID database token provider and PostgreSQL/MySQL default scope wiring
- id: gcp-wif
  resource: repo:src/rs/vertebra-core/src/gcp_auth/source.rs::parse_external_account_json
  title: Google Cloud external_account workload identity federation parser and restrictions
- id: mssql-entra
  resource: repo:src/py/vertebra/db/adapters/mssql/config.py::MSSQLConfig
  title: SQL Server AZURE_MSSQL_SCOPE normalization and set_aad_token reconnect override behavior
- id: driver-stubs
  resource: repo:src/py/vertebra/_bigquery.pyi::BigQueryQueryResult
  title: Native driver stub TypedDict shapes and type_check_only stubtest contract
- id: crdb-alloydb
  resource: repo:src/rs/vertebra-postgres/src/session/connection_tx.rs::PostgresConnection.reset_for_pool_return
  title: CockroachDB RESET ALL / cockroach_restart and AlloyDB v1beta/v1alpha fallback wire contracts
- id: queue-store-protocol
  resource: repo:src/py/vertebra/db/driver/capabilities.py::AsyncQueueStore
  title: Extended AsyncQueueStore and SyncQueueStore runtime-checkable protocol contract
- id: oracle-queue
  resource: repo:src/py/vertebra/db/adapters/oracle/queue.py::AsyncOracleQueueStore
  title: Oracle queue store extended capabilities and named-bind MERGE/JSON_VALUE queries
- id: spanner-queue
  resource: repo:src/py/vertebra/db/adapters/spanner/queue.py::AsyncSpannerQueueStore
  title: Spanner queue store extended capabilities and transactional reservation checks
- id: aws-azure-rs-dialers
  resource: repo:src/rs/vertebra-db/src/dialer.rs::AwsRdsDialer
  title: Native AWS RDS, Aurora DSQL, and Azure Entra endpoint dialer metadata and RDS Root CA bundle
- id: aws-sigv4-auth
  resource: repo:src/py/vertebra/db/driver/_aws_auth.py::AWSRDSIAMTokenProvider
  title: Ambient AWS RDS and Aurora DSQL SigV4 credential chains and temporary credential expiry clamping
- id: py-aws-azure-dialers
  resource: repo:src/py/vertebra/db/dialer/aws.py::SyncAWSRDSDialer
  title: Python sync and async AWS RDS, Aurora DSQL, and Azure Entra TLS dialers
- id: pg-mysql-cloud-tls
  resource: repo:src/py/vertebra/db/adapters/postgres/options.py::build_native_client_options
  title: PostgreSQL and MySQL Azure Entra default scopes, bundled RDS Root CA attachment, and remote TLS enforcement
- id: cargo-release-profile
  resource: repo:src/rs/Cargo.toml
  title: Rust workspace release profile with panic = "unwind" for PyO3 PanicException safety
- id: arrow-cursor-ipc
  resource: repo:src/rs/vertebra-py/src/db/cursor.rs::ArrowCursor
  title: Single-pass CompiledIpcLayout validation, overflow guards, cached validation flag, and to_pylist signal checks
- id: bench-arrow-ipc
  resource: repo:tools/benchmarks/micro.py::benchmark_arrow_ipc_stream
  title: Arrow IPC stream open and single-pass iteration microbenchmark
- id: bench-sql-check
  resource: repo:tools/benchmarks/adapters/sql/comparators.py::check_report_against_comparators
  title: Adapter benchmark comparator check and allow-list enforcement
- id: driver-common
  resource: repo:src/py/vertebra/db/driver/_common.py::CommonDriverMixin
  title: Shared driver base mixin, build_dialer_driver, and normalize_tls_profile helpers
- id: gcp-driver-helpers
  resource: repo:src/py/vertebra/db/driver/_gcp.py::hydrate_query_rows
  title: Shared Google Cloud BigQuery and Spanner row hydration, Arrow capsule proxy, and tool helpers
- id: resp-driver-base
  resource: repo:src/py/vertebra/db/driver/_resp_driver.py::_RESPDriverBase
  title: Shared synchronous and asynchronous RESP driver bases for Redis and Valkey
- id: resp-notify-base
  resource: repo:src/py/vertebra/db/driver/_resp_notify.py::_SyncRESPNotificationSource
  title: Shared RESP notification source bases and strict payload hydration
- id: queue-rows
  resource: repo:src/py/vertebra/db/driver/_queue_rows.py::row_to_reservation
  title: Shared SQL queue row decoding, header serialization, and table identifier helpers
- id: oracle-core
  resource: repo:src/py/vertebra/db/adapters/oracle/core.py::OracleCore
  title: Oracle native codec bindings (TNS, TTC session attributes, VECTOR, and OSON)
- id: mssql-core
  resource: repo:src/py/vertebra/db/adapters/mssql/core.py::MSSQLCore
  title: MSSQL native placeholder rewriter binding
- id: pg-core
  resource: repo:src/py/vertebra/db/adapters/postgres/core.py::PostgreSQLCore
  title: PostgreSQL native JSONB and PGCOPY codec bindings
---

# Database Driver Limitations

<!-- truth: start -->
- **Companion Wheel Loading & Layout**: All ten optional database wheels load via `ensure_module` and raise `MissingDependencyError(install_package="vertebra-core[<extra>]")` when absent. Upstream PyPI `duckdb` has no free-threaded wheel and stays isolated in `[dependency-groups].bench` (`python_version < '3.14'`), while `vertebra._duckdb` builds for every supported Python ABI.
- **PostgreSQL & Queue Stores**: PostgreSQL drivers run over `vertebra._postgres` (see [PostgreSQL Limitations](postgres-limitations.md)) [^pg-driver] [^pg-stub]. `PostgreSQLQueueBackend` and `OracleQueueBackend` probe their native extensions when no `store` or `driver` is passed, raising `ImproperConfigurationError` if no DSN is configured [^pg-queue]. `AsyncQueueStore` and `SyncQueueStore` (`db/driver/capabilities.py`) are `@runtime_checkable` protocols requiring the full reservation, heartbeat, and cleanup surface [^queue-store-protocol].
- **Mandatory Native Codecs & Per-Engine Base Layout**: Adapter codecs and statement builders call `vertebra._vertebra` unconditionally without pure-Python fallbacks across `OracleCore` (TNS, TTC session attributes, 26ai `VECTOR`, `OSON`), `MSSQLCore.rewrite_placeholders`, `PostgreSQLCore.encode_jsonb` and `decode_pgcopy_rows`, `PostgreSQLConfig` / `MySQLConfig` GCP IAM token resolution, and `DuckDBConfig.bootstrap_statements`; only `PostgreSQLCore.encode_pgcopy_rows` retains Python encoding for non-zero `flags` or header extension bytes [^oracle-core] [^mssql-core] [^pg-core]. Each SQL and analytical engine (`postgres`, `mysql`, `mssql`, `oracle`, `bigquery`, `spanner`, `duckdb`, `sqlite`) stores shared no-I/O members in `<engine>/_base.py` (`_<Engine>DriverBase(CommonDriverMixin[<Engine>Config])` with `__slots__ = ()`), inherited first by `Sync*` and `Async*` drivers; shared cross-engine helpers live in `src/py/vertebra/db/driver/` (`_common.py`, `_gcp.py`, `_queue_rows.py`, `_resp_driver.py`, `_resp_notify.py`), keeping `src/py/vertebra/db/adapters/` strictly to the 11 engine packages [^driver-common] [^gcp-driver-helpers] [^resp-driver-base] [^resp-notify-base] [^queue-rows].
- **Django & SQLAlchemy Dialect Gaps**: BigQuery, DuckDB, and SQL Server have no Vertebra Django backend; BigQuery and Spanner reject `autocommit=False` with `NotSupportedError`; `vertebra.extensions.django.db.backends.spanner.base.DatabaseWrapper` subclasses `BaseDatabaseWrapper` directly and probes `django_spanner.base` inside `__init__` because `django-google-spanner 5.0.0` fails on import under Django 6.1.x.
- **DuckDB & DataFusion**: Plain `:memory:` DuckDB databases are isolated per config while `:memory:<name>` shares named catalogs; `httpfs` 401/403 secret rotation relies on exception-message regex matching and re-raises without retrying [^duckdb-core] [^duckdb-secret] [^gcs-secrets] [^duckdb-driver]. `DataFusionEngine` defers registration without the `datafusion` wheel and fails closed on execution [^datafusion-core].
- **Cloud IAM & Dialer Boundaries**: AWS RDS/DSQL and Azure Entra token providers refresh single-flight per event loop, refuse redirects, and cap responses at 1 MiB. Remote AWS/Azure configs default to `verify-full` and reject weaker modes (`disable`, `allow`, `prefer`); `external_account` WIF rejects `executable` sources; `MSSQLConfig` updates tokens via `set_aad_token` for future reconnects [^entra-auth] [^aws-sigv4-auth] [^mssql-entra] [^gcp-wif] [^aws-azure-rs-dialers] [^py-aws-azure-dialers] [^pg-mysql-cloud-tls].
- **Stubs, CI & Arrow Hardening**: `_bigquery.pyi` and `_spanner.pyi` `TypedDict` shapes need `@typing.type_check_only` and `Mapping[str, Any]` protocol signatures [^driver-stubs]. Release wheels compile with `panic = "unwind"` so `catch_unwind` maps Rust panics to `PanicException`; `ArrowCursor` validates `CompiledIpcLayout` once, caches `validated`, guards `MAX_PYLIST_ROWS`, and checks signals every 4,096 rows / 1,024 batches [^cargo-release-profile] [^arrow-cursor-ipc] [^bench-arrow-ipc].
- DuckDB uses `Connection::prepare_cached` for eligible statements. `statement_cache_size` defaults to 256 per connection and zero disables reuse. Plain `:memory:` connections start without loading `parquet` or `httpfs` [^duck-reuse][^duck-options].
- The DuckDB comparator allows a gap for parameterized binds through the C API on the direct driver. The SQLSpec adapter has no such exception [^duck-bench].
<!-- truth: end -->

## Cloud IAM, Dialers & Test Coverage Caveats

- **Azure Entra ID (`_entra_auth.py`)**: Supports explicit client credentials, ambient `AZURE_*` env vars, Workload Identity Federation (`AZURE_FEDERATED_TOKEN_FILE`), Managed Identity (`IDENTITY_ENDPOINT` + `IDENTITY_HEADER`), and VM IMDS (`169.254.169.254`). Adapter configs inject `AZURE_{POSTGRES,MYSQL,MSSQL,REDIS}_SCOPE`; direct unscoped calls raise `ImproperConfigurationError`. Loopback, link-local, and `IDENTITY_ENDPOINT` requests bypass HTTP proxies while remote HTTPS authorities honor them [^entra-auth].
- **AWS RDS & Aurora DSQL (`_aws_auth.py`)**: `AWSRDSIAMTokenProvider` (`ttl <= 900s`) and `AWSAuroraDSQLIAMTokenProvider` (`ttl <= 604800s`) resolve explicit keys, `AWS_*` env vars, `~/.aws/{credentials,config}`, Web Identity STS, allowlisted container endpoints, and EC2 IMDSv2 off-loop. External `credential_process`, AWS SSO device flows, and chained `source_profile` `AssumeRole` profiles are not executed without an external helper [^aws-sigv4-auth].
- **TLS Defaults & Scope Quirks**: `PostgreSQLConfig` and `MySQLConfig` attach `aws_rds_root_ca_pem()` for remote RDS hosts without custom CAs (note: an attached CA remains if `msgspec.structs.replace` changes the host; MySQL `verify-ca` also checks the hostname). `MSSQLConfig` with Entra rejects unencrypted/login-only modes and `trust_server_certificate=True` on remote hosts. `AzureEntraDialer` picks Azure Government/China authorities automatically, whereas standalone configs default to public cloud unless `scope=` is set. Loopback, Unix socket, and Cloud SQL targets keep local defaults [^aws-azure-rs-dialers] [^py-aws-azure-dialers] [^pg-mysql-cloud-tls].
- **Offline Mock Verification**: STS, ECS, IMDSv2, Entra, MSSQL `FEDAUTH`, CockroachDB (`--cluster=<id>`, `RESET ALL`, `cockroach_restart`), AlloyDB `v1beta`/`v1alpha` fallback, Oracle queue stores (`:named` binds, `JSON_VALUE`, `MERGE`), and Spanner queue stores (`FOR UPDATE`, `LEFT JOIN`) are verified against loopback harnesses or fake drivers rather than live cloud services. `vertebra-mysql` gates `MySQLWireTestServer` (`loopback.rs`) behind the Cargo `test-server` feature so release wheels omit the test server while development builds and wire tests enable it [^crdb-alloydb] [^oracle-queue] [^spanner-queue].
- **CI Gates**: Live DuckDB `httpfs` tests require `VERTEBRA_CONFORMANCE_DUCKDB_HTTPFS=1` (outbound network needed for `INSTALL httpfs`), and `conformance-oracle` in `.github/workflows/ci.yml` uses `continue-on-error: true` to isolate Oracle Free container startup variance [^ci-workflow].

## Arrow IPC Release Timing Baseline

Measured on a release build of `vertebra-py` (`maturin develop --release --uv -m src/rs/vertebra-py/Cargo.toml` + `python -m tools.benchmarks.micro --arrow-ipc-only --json`):

| Workload | Payload Size | Phase | Median (ms) | p99 (ms) | Ops/sec |
| --- | --- | --- | --- | --- | --- |
| `2,000 x (8 rows x 20 cols)` (`tiny_2000x8x20`) | 5.01 MiB | Open (`__arrow_c_stream__`) | 0.510 | 0.539 | 1,959.62 |
| `2,000 x (8 rows x 20 cols)` (`tiny_2000x8x20`) | 5.01 MiB | Full iteration (`RecordBatchReader`) | 200.816 | 207.463 | 4.98 |
| `20 x (50,000 rows x 20 cols)` (`large_20x50000x20`) | 163.94 MiB | Open (`__arrow_c_stream__`) | 0.082 | 0.086 | 12,232.27 |
| `20 x (50,000 rows x 20 cols)` (`large_20x50000x20`) | 163.94 MiB | Full iteration (`RecordBatchReader`) | 469.724 | 475.618 | 2.13 |

## Adapter Results Against Third-Party Drivers

Measured on 2026-11-21 on 64-bit glibc Linux (release builds, Python 3.12, loopback, `tmpfs` containers). Embedded: 2,000 iterations (200 warmup); network: 500 (50 warmup); BigQuery emulator: 100 (10 warmup). All 13 reports pass `python -m tools.benchmarks.adapters.sql check` [^bench-sql-check]:

| Adapter and case | Vertebra | Comparator | Status | Cause of any gap |
| --- | --- | --- | --- | --- |
| SQLite sync `point_select_1` | 0.93 us | `sqlite3` 1.57 us | at or ahead | — |
| SQLite reused cursor `cursor_point_select_1` | 0.75 us | `sqlite3` 1.37 us | at or ahead | — |
| SQLite async `point_select_1` | 38.79 us | `aiosqlite` 84.75 us | at or ahead | — |
| SQLSpec SQLite sync `point_select_1` | 2.19 us | `sqlspec-sqlite-sync` 2.97 us | at or ahead | — |
| SQLAlchemy `sqlite+vtb` `sa_point_select_1` | 26.87 us | `sqlalchemy-vanilla-sync` 26.93 us | at or ahead | — |
| PostgreSQL sync `point_select_1` | 67.51 us | `psycopg-sync` 71.34 us | at or ahead | — |
| PostgreSQL async pooled `point_select_1` | 71.55 us | `asyncpg` 71.96 us | at or ahead | — |
| SQLSpec PostgreSQL async `point_select_1` | 71.81 us | `sqlspec-asyncpg` 84.64 us | at or ahead | — |
| MySQL sync `point_select_1` | 117.51 us | `pymysql` 122.27 us | at or ahead | — |
| MySQL async `point_select_1` | 94.48 us | `aiomysql` 144.99 us | at or ahead | — |
| SQL Server sync `point_select_1` | 354.46 us | `pymssql` 287.92 us | allowed | Dominated by engine round trip; within run-to-run variance. |
| Oracle sync `point_select_1` (relay on / off) | 99.94 / 92.64 us | `oracledb-sync` 72.17 / 71.56 us | allowed | TNS reset relay + upstream `oracle/rust-oracledb#101` statement cache clear. |
| Oracle async `point_select_1` (relay on / off) | 164.73 / 152.53 us | `oracledb-async` 100.27 / 104.67 us | allowed | TNS reset relay + `vtb-ora-worker` hand-off + `oracle/rust-oracledb#101`. |
| Spanner emulator sync `point_select_1` | 2.54 ms | `google-cloud-spanner-sync` 3.21 ms | at or ahead | — |
| BigQuery emulator sync `point_select_1` | 54.57 ms | `google-cloud-bigquery-sync` 56.45 ms | at or ahead | — |
| Storage `file://` sync get | 98 us | `obstore` 35 us | behind | The Python path-containment check re-resolves the storage root on every call (about 73 us); the native read is about 18 us. |
| Storage `memory://` sync put | 2.1 us | `obstore` 1.4 us | behind | Native call is 0.8 us; `PutResult` construction and key normalization add overhead. |

Comparatorless async timings: Spanner `2.52 ms`, BigQuery `54.34 ms`, PostgreSQL `pipeline_select_16` `1.07 ms`. Pooled async PostgreSQL runs clean cached one-shot queries directly on the Python event loop via `PersistentLoopReader` to avoid Tokio wakeups.

## Oracle Session & Pool Caveats

- Sync Oracle calls run on the calling thread under the session mutex, while async calls and `Close` run on `vtb-ora-worker`; mixing sync and async on one session does not guarantee FIFO ordering.
- Out-bind values and session-context tracking return only from `execute` and `execute_dml`. Fetch methods reset `out_binds` to `None`, so statements needing both rows and out-binds must use `cursor()` or `checkout_cursor()`.
- Pooled Oracle release dispatches `WorkerCommand::ResetIfDirty`: skips rollback when `!in_transaction && !may_have_open_txn`, but sends rollback after any query/DML/pipeline because those commands mark `may_have_open_txn`.
- Pure-Rust Oracle SEPS (`vertebra-oracle/src/seps.rs`) supports standard PBES2+PBKDF2+AES-CBC PKCS#12 `ewallet.p12` wallets (verified via RFC 7292 `MacData` HMAC before parsing) and empty-password 12-byte SSO-prefixed wallets, bounded to `4 MiB` and capped PBKDF2 iteration budgets. Legacy 3DES PKCS#12 PBE schemes and proprietary obfuscated `orapki`/`mkstore` auto-login `cwallet.sso` password headers are not supported.
- Oracle `IN OUT` `OracleOutBindVar` parameters read element `0` as the initial input value and infer the bind buffer type from the declared `OracleOutBindVar` type/size; `rowfactory` exceptions raised mid-batch consume the rows already popped from the cursor fetch buffer.

## DuckDB Execution, Cursors & Secrets

DuckDB release medians on arm64 macOS use 50 warmups and 500 iterations per case. The direct driver takes 116.71 µs for a bound point select against 89.31 µs for the DuckDB wheel. The 1,000-row scan takes 77.71 µs against 175.02 µs. SQLSpec runs an unparameterized select in 38.54 µs against 219.13 µs. Only the direct driver retains a comparator exception.

- A failed execution discards the cached statement. Schema changes and transaction rollback invalidate cached metadata [^duck-reuse].
- SQLite also compares live column names after stepping a statement. An external connection can rename a column without changing the column count [^sqlite-epoch].
- **Sync Cursor (`cursor.rs::SyncDuckDBCursor`)**: `lastrowid` is always `None`. `TIMESTAMP` reads back as UTC-aware `datetime` and `UUID` as `str`. Empty `executemany` returns `rowcount == 0` without calling DuckDB or starting a lazy transaction.
- Concurrent calls on the same async DuckDB cursor raise `InterfaceError`. Cancellation clears the previous result and signals the running statement. A late completion must leave any later execution intact.
- **Driver & Secrets (`_sync.py`, `_async.py`)**: Drivers bind single-call methods on connect and swap to `_raise_closed` on close; `_client=` test doubles must implement `fetch_rows`, `fetch_dicts`, `fetch_value`, and `execute_dml`. Dynamic secrets refresh on open, lazily before query/DML/Arrow/transaction dispatch (`force=False` generation/interval check, failing loud when a required dynamic secret refresh fails rather than serving an expired token), on explicit `refresh_secrets()`, and on HTTP 401/403 (re-raising the original error with failed refresh attached as a note). `DuckDBSecretConfig.to_create_secret_sql()` emits `TEMPORARY SECRET` when `persistent=False`, permitted even on `read_only=True` connections. Native cursors are not context managers; close them in `try/finally`.

## SQL Server, Spanner & BigQuery Cursor Paths

- **SQL Server (`adapters/mssql/`)**: Queries run on native `SyncMSSQLCursor` / `AsyncMSSQLCursor`. Broker leases attach once in `connect()` to the Rust lease guard and release on `close()` or GC drop. `MSSQLCore.rewrite_placeholders` remains for config/SQLSpec callers.
- **Spanner (`adapters/spanner/` & SQLSpec)**: Queries and transactions run on native `SyncSpannerCursor` / `AsyncSpannerCursor`; `cursor()` delegates to active transactions when `staleness is None` and rejects `lazy_begin=True`. In SQLSpec, `SpannerAsyncDriver.with_cursor` wraps injected sync drivers in `_ThreadedAsyncCursor` (`asyncio.to_thread`). `SpannerConfig` instances carrying a shared `SyncGcpTokenCache` / `AsyncGcpTokenCache` (`token_cache`) are not picklable across processes and include `(principal, target_service_account, id(token_cache))` in `pool_key()`.
- **BigQuery (`adapters/bigquery/`)**: Queries, DML, scripts, and existing-session transactions run on native cursors. Initial session creation in `begin()` (`_session_id is None`) calls `client.query("BEGIN TRANSACTION", None, None, True)` because `CursorQueryOptions` lacks `create_session`. `SyncBigQueryDriver._run_query` / `AsyncBigQueryDriver._run_query` remain for `select_to_arrow` REST fallback. `BigQueryConfig` instances carrying a shared `token_cache` are not picklable across processes and include `(principal, target_service_account, id(token_cache))` in `pool_key()`.

## Oracle Queue Store Application Columns & Cancel Requests

- `QueueEntry.metadata` is persisted only by `SyncOracleQueueStore` / `AsyncOracleQueueStore`, and only for keys bound to a declared `QueueExtraColumn`. PostgreSQL, Spanner, Redis, and Valkey queue stores ignore it on enqueue and return an empty mapping on read.
- `ensure_schema()` never creates `extra_columns`; the application owns their types and constraints. It adds `cancel_request_column` as `NUMBER(1) DEFAULT 0 NOT NULL` when missing.
- A missing metadata key binds `NULL`, so a `NOT NULL` application column surfaces `ORA-01400` from `enqueue()`.
- The cancel-request flag is not cleared by `nack`, `release`, `reap_stale`, or `interrupt_task`; a job requeued after `request_cancel` reports the flag again on the next claimer's first `renew_claims`.
- `renew_claims` relies on multi-row `UPDATE ... RETURNING ... INTO` returning one row per renewed job through the native Oracle driver; `test_oracle_26ai_queue_store_extra_columns_and_cancel_requests` covers it against live Oracle 26ai for the async store. The sync store shares the statement builders and is covered against driver doubles only.
- `WorkerRunner` and the Litestar `StoreQueueBackend` still renew leases through `heartbeat()` and do not act on `cancel_requested_job_ids`. In both, cancelling the running coroutine releases or abandons the claim without a terminal write, so a flagged job would be requeued. Workers that drive the store directly call `renew_claims`, unwind the flagged job, and settle it with `cancel`, `ack`, or `nack`.
- `StoreQueueBackend` copies enqueue `metadata` onto `QueueEntry.metadata` and merges store-returned values over the payload metadata on read, so a declared column that is `NULL` reads back as `None` for its key.

## TLS Profile Limitations

- `TlsProfile::Strict` (`tls_profile="strict"`, `VERTEBRA_TLS_PROFILE=strict`) restricts protocol version to TLS 1.3 and key exchange groups to `X25519MLKEM768` then `SECP384R1`. `SecP384r1MLKEM1024` is not yet exposed by `rustls` 0.23.48 (`aws-lc-rs`). Cipher suites and signature algorithms remain at the `aws-lc-rs` defaults (TLS 1.3 AES-128-GCM and ChaCha20-Poly1305 stay enabled).
- MySQL/MariaDB (`mysql_async`) and Oracle (`oracledb`) raise a configuration error for `tls_profile="strict"` because their wire crates construct TLS internally without hooks for protocol versions or key exchange groups.
- SQL Server (`tiberius`) only supports `tls_profile="strict"` with `encryption="strict"` (pre-login TLS) or a Cloud SQL connector endpoint.
- BigQuery, Spanner, object storage, and outbound HTTPS clients (`reqwest`, `tonic`) are not covered by `tls_profile` and keep their library defaults.
- Cloud SQL / AlloyDB ephemeral RSA key default remains 2048-bit pending live API verification of RSA-3072, and Google Cloud IAP JWT verification remains `ES256`-only per IAP's documented signing algorithm.

## Mandatory Native Codecs & Shared Driver Bases

- **Mandatory `vertebra._vertebra` Codecs & Builders**: Pure-Python fallbacks behind `_vertebra` attribute probes are absent across database adapters: [`OracleCore`](../../../../../src/py/vertebra/db/adapters/oracle/core.py)[^oracle-core] delegates TNS descriptor parsing, TTC session attribute encoding, 26ai `VECTOR` codecs, and `OSON` encoding/decoding directly to native functions; [`MSSQLCore.rewrite_placeholders`](../../../../../src/py/vertebra/db/adapters/mssql/core.py)[^mssql-core], [`PostgreSQLCore.encode_jsonb`](../../../../../src/py/vertebra/db/adapters/postgres/core.py)[^pg-core], `PostgreSQLCore.decode_pgcopy_rows`, `PostgreSQLConfig` / `MySQLConfig` GCP IAM token resolution, and `DuckDBConfig.bootstrap_statements` call `vertebra._vertebra` unconditionally. `PostgreSQLCore.encode_pgcopy_rows` keeps its Python encoder exclusively when `flags != 0` or header extension bytes are present.
- **Per-Engine `_base.py` & `db/driver/` Shared Helpers**: Each engine with sync/async driver twins (`bigquery`, `duckdb`, `mssql`, `mysql`, `oracle`, `postgres`, `spanner`, `sqlite`) defines `_<Engine>DriverBase(CommonDriverMixin[<Engine>Config])` with `__slots__ = ()` in `<engine>/_base.py` and lists it first in both `Sync<Engine>Driver` and `Async<Engine>Driver` so MRO resolves no-I/O members without extra per-query call frames. Cross-engine shared helpers live under `src/py/vertebra/db/driver/`—[`_common.py`](../../../../../src/py/vertebra/db/driver/_common.py)[^driver-common] (`CommonDriverMixin`, `build_dialer_driver`, `normalize_tls_profile`), [`_gcp.py`](../../../../../src/py/vertebra/db/driver/_gcp.py)[^gcp-driver-helpers] (`hydrate_query_rows`, `ArrowStreamView`, `ArrowArrayView`, `select_rows`, `extract_vector`, `leading_verb`), [`_queue_rows.py`](../../../../../src/py/vertebra/db/driver/_queue_rows.py)[^queue-rows] (`parse_headers`, `serialize_headers`, `row_to_reservation`, `parse_table_identifier`), [`_resp_driver.py`](../../../../../src/py/vertebra/db/driver/_resp_driver.py)[^resp-driver-base] (`_RESPDriverBase`, `_SyncRESPDriverBase`, `_AsyncRESPDriverBase`), and [`_resp_notify.py`](../../../../../src/py/vertebra/db/driver/_resp_notify.py)[^resp-notify-base] (`_RESPNotifyConfig`, `_SyncRESPNotificationSource`, `_AsyncRESPNotificationSource`, `_hydrate_payload`)—leaving `src/py/vertebra/db/adapters/` strictly to the 11 engine packages.
- **Strict Hydration & Canonical Public Names**: `db/driver/_gcp.py::hydrate_query_rows` and `db/driver/_resp_notify.py::_hydrate_payload` propagate schema validation, `ChangeFeed`, and `b64:` decode errors directly rather than falling back to raw bytes (plain notification payloads without a `ChangeFeed` or `b64:` prefix still return raw bytes unchanged). Public naming uses `hash_slot` on `RedisCore` and `ValkeyCore`, `MySQLConfig.parse_dsn_params_sync` / `parse_dsn_params_async`, `AsyncOracleDriver.exec_returning`, and `PostgreSQLConfig.pooler_mode` / `pgbouncer`.

## Related Context

- [PostgreSQL Native Driver Limitations](postgres-limitations.md)
- [Database Drivers & Cloud Dialers](database-drivers-and-dialers.md)

[^pg-driver]: `src/py/vertebra/db/adapters/postgres/driver.py::SyncPostgreSQLDriver` — Native PostgreSQL drivers over `vertebra._postgres`.
[^pg-queue]: `src/py/vertebra/framework/queues/postgres.py::PostgreSQLQueueBackend` — PostgreSQL queue backend native queue stores.
[^pg-stub]: `src/py/vertebra/_postgres.pyi` — Native `vertebra._postgres` client, pool, COPY, Arrow, and listener stubs.
[^duckdb-core]: `src/py/vertebra/db/adapters/duckdb/core.py::DuckDBCore` — `DuckDBCore` parameter normalization for Arrow row ingestion.
[^duckdb-secret]: `src/py/vertebra/db/adapters/duckdb/config.py::DuckDBSecretConfig` — Cloud-agnostic DuckDB `CREATE SECRET` declaration.
[^gcs-secrets]: `src/py/vertebra/storage/_secrets.py::SyncGcsBearerSecretProvider` — Shipped DuckDB GCS OAuth2 bearer secret providers in `vertebra.storage`.
[^duckdb-driver]: `src/py/vertebra/db/adapters/duckdb/driver.py::SyncDuckDBDriver` — DuckDB driver HTTP 401/403 regex invalidation and startup cleanup.
[^queue-store-protocol]: `src/py/vertebra/db/driver/capabilities.py::AsyncQueueStore` — Extended `AsyncQueueStore` and `SyncQueueStore` protocol methods and `QueueReservation` record.
[^ci-workflow]: `.github/workflows/ci.yml` — Non-blocking `conformance-oracle` job and `test-db-conformance` matrix.
[^datafusion-core]: `src/py/vertebra/db/adapters/datafusion/core.py::DataFusionCore` — DataFusion session builder, source registration, and planner helpers.
[^entra-auth]: `src/py/vertebra/db/driver/_entra_auth.py::AzureEntraTokenProvider` — Azure Entra ID database token provider and PostgreSQL/MySQL/MSSQL/Redis/Valkey default scope wiring.
[^gcp-wif]: `src/rs/vertebra-core/src/gcp_auth/source.rs::parse_external_account_json` — Google Cloud `external_account` workload identity federation parser and restrictions.
[^mssql-entra]: `src/py/vertebra/db/adapters/mssql/config.py::MSSQLConfig` — SQL Server `AZURE_MSSQL_SCOPE` normalization and `set_aad_token` reconnect override behavior.
[^driver-stubs]: `src/py/vertebra/_bigquery.pyi::BigQueryQueryResult` — Stub-only `@type_check_only` `TypedDict` shapes in `_bigquery.pyi` and `_spanner.pyi`.
[^crdb-alloydb]: `src/rs/vertebra-postgres/src/session/connection_tx.rs::PostgresConnection.reset_for_pool_return` — CockroachDB `RESET ALL` / `cockroach_restart` and AlloyDB `v1beta`/`v1alpha` fallback wire contracts.
[^oracle-queue]: `src/py/vertebra/db/adapters/oracle/queue.py::AsyncOracleQueueStore` — Extended Oracle queue store methods, `JSON_VALUE` key lookups, and forever-safe `vertebra_queue_unique_keys` cleanup.
[^spanner-queue]: `src/py/vertebra/db/adapters/spanner/queue.py::AsyncSpannerQueueStore` — Extended Spanner queue store methods across GoogleSQL and Spangres dialects with transactional `reserve_identity` and `cleanup_terminal`.
[^aws-azure-rs-dialers]: `src/rs/vertebra-db/src/dialer.rs::AwsRdsDialer` — Native AWS RDS, Aurora DSQL, and Azure Entra dialer metadata, SigV4 token signing, and bundled AWS RDS Root CAs.
[^aws-sigv4-auth]: `src/py/vertebra/db/driver/_aws_auth.py::AWSRDSIAMTokenProvider` — Ambient AWS SigV4 credential chains (`~/.aws`, Web Identity STS, ECS, IMDSv2) and temporary credential expiry clamping.
[^py-aws-azure-dialers]: `src/py/vertebra/db/dialer/aws.py::SyncAWSRDSDialer` — Python sync/async AWS RDS, Aurora DSQL, and Azure Entra `verify-full` TLS dialers and `connection_kwargs()`.
[^pg-mysql-cloud-tls]: `src/py/vertebra/db/adapters/postgres/options.py::build_native_client_options` — PostgreSQL and MySQL Azure Entra default scopes, bundled RDS Root CA attachment, and remote TLS enforcement.
[^cargo-release-profile]: `src/rs/Cargo.toml` — Rust workspace `[profile.release]` `panic = "unwind"` policy.
[^arrow-cursor-ipc]: `src/rs/vertebra-py/src/db/cursor.rs::ArrowCursor` — Single-pass `CompiledIpcLayout` validation, overflow guards, cached `validated` flag, and `to_pylist` signal and row-ceiling checks.
[^bench-arrow-ipc]: `tools/benchmarks/micro.py::benchmark_arrow_ipc_stream` — Release Arrow IPC stream open and iteration microbenchmark.
[^bench-sql-check]: `tools/benchmarks/adapters/sql/comparators.py::check_report_against_comparators` — Adapter benchmark comparator check and allow-list enforcement.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::CommonDriverMixin` — Shared driver base mixin, `build_dialer_driver`, and `normalize_tls_profile` helpers.
[^gcp-driver-helpers]: `src/py/vertebra/db/driver/_gcp.py::hydrate_query_rows` — Shared Google Cloud BigQuery and Spanner row hydration, Arrow capsule proxy, and tool helpers.
[^resp-driver-base]: `src/py/vertebra/db/driver/_resp_driver.py::_RESPDriverBase` — Shared synchronous and asynchronous RESP driver bases for Redis and Valkey.
[^resp-notify-base]: `src/py/vertebra/db/driver/_resp_notify.py::_SyncRESPNotificationSource` — Shared RESP notification source bases and strict payload hydration.
[^queue-rows]: `src/py/vertebra/db/driver/_queue_rows.py::row_to_reservation` — Shared SQL queue row decoding, header serialization, and table identifier helpers.
[^oracle-core]: `src/py/vertebra/db/adapters/oracle/core.py::OracleCore` — Oracle native codec bindings (TNS, TTC session attributes, `VECTOR`, and `OSON`).
[^mssql-core]: `src/py/vertebra/db/adapters/mssql/core.py::MSSQLCore` — MSSQL native placeholder rewriter binding.
[^pg-core]: `src/py/vertebra/db/adapters/postgres/core.py::PostgreSQLCore` — PostgreSQL native JSONB and `PGCOPY` codec bindings.
[^duck-reuse]: `src/rs/vertebra-duckdb/src/exec.rs::prepare_cached` — DuckDB cached statements.
[^duck-options]: `src/py/vertebra/db/adapters/duckdb/config.py` — DuckDB extension and statement-cache defaults.
[^sqlite-epoch]: `src/rs/vertebra-sqlite/src/worker.rs::schema_epoch` — SQLite schema invalidation.
[^duck-bench]: `tools/benchmarks/adapters/sql/comparators.py` — Approved comparator gaps.
