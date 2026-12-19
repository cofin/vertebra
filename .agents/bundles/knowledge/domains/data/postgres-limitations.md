---
type: Gotcha
title: PostgreSQL Native Driver Limitations
description: Operational boundaries for native PostgreSQL pooler modes, logical replication streams and publications, queue stores, Arrow conversion, and SQLSpec protocol alignment.
status: stable
tags: [postgres, limitations, driver, replication]
generated:
  by: agent:flow-implement
  at: "2026-11-12T02:22:54Z"
verified:
  - by: agent:executor
    at: "2026-12-19T18:45:00Z"
    commit: "48cc1425"
  - by: agent:executor
    at: "2026-12-17T23:30:00Z"
    commit: "cd553e2a4"
  - by: agent:executor
    at: "2026-12-17T01:45:00Z"
    commit: "5adf4c459"
  - by: agent:coordinator
    at: "2026-12-08T02:15:00Z"
    commit: 8be11953
  - by: agent:bb-executor
    at: "2026-11-21T01:40:00Z"
    commit: 06e99fbf
  - by: agent:flow-executor
    at: "2026-11-17T01:28:00Z"
    commit: 5a833832
  - by: agent:executor
    at: "2026-11-14T01:15:00Z"
    commit: 7116ba13
sources:
  - id: pg-config-py
    resource: repo:src/py/vertebra/db/adapters/postgres/config.py::PostgreSQLConfig
    title: Pooler mode gating, derive_direct_config, and direct_dsn resolution
  - id: pg-supervisor
    resource: repo:src/rs/vertebra-postgres/src/replication/supervisor.rs::ReplicationSupervisor
    title: Multi-generation verified reconnect supervisor and pooler/identity checks
  - id: pg-change-stream
    resource: repo:src/py/vertebra/db/adapters/postgres/change_stream.py::AsyncPostgresChangeStreamSource
    title: Durable CAS checkpoint-before-ack change stream coordinator and SQLPostgresCheckpointStore
  - id: pg-queue-py
    resource: repo:src/py/vertebra/framework/queues/backends/postgres.py::PostgreSQLQueueBackend
    title: Native PostgreSQL queue store integration
  - id: pg-sqlspec-py
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py::PostgresSyncConfig
    title: PostgreSQL SQLSpec adapter configs and ParameterStyle.NUMERIC driver
  - id: pg-arrow-py
    resource: repo:src/py/vertebra/db/arrow.py::ArrowCursor
    title: Zero-copy VTBARROW cursor, Arrow C Stream export, and optional pyarrow/polars conversion
  - id: pg-session-rs
    resource: repo:src/rs/vertebra-postgres/src/session/connection_tx.rs::PostgresConnection.reset_for_pool_return
    title: CockroachDB RESET ALL / cockroach_restart and AlloyDB v1beta/v1alpha fallback contracts
  - id: pg-notify-py
    resource: repo:src/py/vertebra/db/adapters/postgres/notify.py
    title: Sync and async PostgresNotificationSource eager LISTEN and listener reuse
  - id: pg-pool-rs
    resource: repo:src/rs/vertebra-postgres/src/pool.rs::PostgresPool.query_oneshot_cancellable
    title: Pooled oneshot query cancellation, clean-idle reset bypass, and ReadyForQuery drain
  - id: pg-driver-py
    resource: repo:src/py/vertebra/db/adapters/postgres/driver.py::SyncPostgreSQLDriver
    title: Sync and async PostgreSQL driver lease lifecycle, execute_many options, and cursor wrappers
  - id: pg-repl-rs
    resource: repo:src/rs/vertebra-postgres/src/replication/mod.rs::PostgresReplicationConnection
    title: Standalone non-pooled replication slot and publication DDL helpers
  - id: pg-tls-rs
    resource: repo:src/rs/vertebra-postgres/src/tls.rs::extract_tls_server_end_point
    title: PostgreSQL TLS negotiation and strict channel_binding enforcement
  - id: pg-errors-rs
    resource: repo:src/rs/vertebra-postgres/src/errors.rs::postgres_error_to_py
    title: PostgreSQL error mapping and transient propagation
  - id: pg-lib-rs
    resource: repo:src/rs/vertebra-postgres/src/lib.rs::parse_postgres_broker_dsn
    title: PostgreSQL broker DSN verify-full sslmode default
  - id: pg-creds-rs
    resource: repo:src/rs/vertebra-postgres/src/credentials.rs::ScopedLoginSnapshot
    title: Dual monotonic and wall-clock token freshness validation
  - id: pg-pgoutput-rs
    resource: repo:src/rs/vertebra-postgres/src/replication/pgoutput.rs::PgOutputDecoder
    title: pgoutput v1/v2 streaming decoder and DEFAULT_MAX_STREAMING_TXS
  - id: pg-cockroachdb-live
    resource: repo:src/py/tests/integration/db/test_cockroachdb_live.py
    title: Opt-in CockroachDB container integration suite
  - id: gcp-cloud-db-live
    resource: repo:src/py/tests/integration/db/test_gcp_cloud_db_live.py
    title: Opt-in live GCP Cloud SQL, AlloyDB, BigQuery, and Spanner integration suite
  - id: multicloud-live
    resource: repo:src/py/tests/integration/db/test_multicloud_and_named_instance_live.py
    title: Opt-in live AWS RDS/Aurora DSQL, Azure Entra, and MSSQL named-instance suite
  - id: pg-broker-rs
    resource: repo:src/rs/vertebra-postgres/src/lib.rs::PostgresBrokerBackend
    title: PostgreSQL DBRPC v2 row paging (handle_fetch_chunk / has_more) and savepoint backend
---

# PostgreSQL Native Driver Limitations

<!-- truth: start -->
- **Queue Backend & Stores**: `PostgreSQLQueueBackend` uses native queue stores (`vertebra.db.adapters.postgres.queue`); without an explicit driver or store, it probes `vertebra.db.adapters.postgres._native` and raises `ImproperConfigurationError` if no non-placeholder DSN is configured [^pg-queue-py].
- **External Poolers (`PgBouncer`, `PgCat`, `pgdog`)**: `PoolerMode::Statement` disables statement caching (`effective_capacity = 0`), `Transaction`/`Auto` disables named prepared statements unless `protocol_level_pooler_cache=True`, and `ReplicationSupervisor` rejects non-session poolers before dialing (`LISTEN/NOTIFY`, migrations, and replication require `direct_dsn` / `derive_direct_config()`) [^pg-config-py] [^pg-supervisor].
- **Logical Replication (`pgoutput` v1 & v2)**: `proto_version = 1` remains the default; `proto_version = 2` with `streaming = True` (`streaming 'on'`) opts into streaming large in-progress transactions (`StreamStart`, `StreamStop`, `StreamCommit`, `StreamAbort`, `DEFAULT_MAX_STREAMING_TXS = 1024`). `ReplicationSupervisor` and `AsyncPostgresChangeStreamSource` do not automatically create or drop slots or publications (explicit DDL helpers live on `PostgresReplicationConnection` / `AsyncPostgresReplication`), and both fail closed on identity mismatch, WAL gap, or CAS conflict (pending commits cap at 1,024; queues `1..=1024` / 8 MiB). `SQLPostgresCheckpointStore` persists checkpoints in a caller-managed table [^pg-supervisor] [^pg-change-stream] [^pg-repl-rs] [^pg-pgoutput-rs].
- **Arrow Conversion & Validation**: `ArrowCursor` exports `__arrow_c_schema__`, lazy `__arrow_c_stream__` over both SHM and inline IPC buffers (no casting on `requested_schema`), `buffer_view()`, and Rust `to_pylist()` (unsupported on union/REE arrays) without `pyarrow`. `load_from_arrow` / `copy_from_arrow` / `CopyIn.write_arrow` accept Arrow C Data Interface producers directly without `pyarrow` IPC serialization, enforce `max_batch_bytes` against logical slice size (`record_batch_logical_memory_size`), and surface stream-producer failures as `OSError`. `to_pyarrow()` / `from_rows()` / `write_arrow_shm()` require `pyarrow`, and `to_polars()` requires `polars`. Pre-decode buffer-range validation scales with `batches * buffers` and skips element-width checks for unsupported compressed batches [^pg-arrow-py].
- **Broker Leases, DBRPC v2 Row Paging, TLS & Rewriting**: PostgreSQL drivers take one broker lease at pool checkout and return it on release. `PostgresBrokerBackend` supports DBRPC v2 ops `1..=11` including `SAVEPOINT`, `RELEASE_SAVEPOINT`, `ROLLBACK_TO_SAVEPOINT`, and `FETCH_CHUNK` row paging (`has_more`) while rejecting `named_params` (SQLite-only over DBRPC). `parse_postgres_broker_dsn` defaults `sslmode` to `"verify-full"` (outside Unix sockets), `channel_binding='require'` rejects unbindable certificates, and named (`%(name)s`) / `pyformat` (`%s`) bind rewriting runs in Rust (`vertebra.db.adapters.postgres._native.compile_binds`) [^pg-lib-rs] [^pg-broker-rs] [^pg-tls-rs].
- **SQLSpec, CockroachDB & Cloud Verification**: `PostgresSyncConfig` / `PostgresAsyncConfig` execute via `ParameterStyle.NUMERIC` (`adapter_name = "vertebra_postgres"`) [^pg-sqlspec-py]. CockroachDB (`--cluster=<id>`, `SAVEPOINT cockroach_restart`, `RESET ALL`) has an opt-in container suite (`test_cockroachdb_live.py`, `vtb_cockroachdb_config`, `VERTEBRA_CONFORMANCE_ENGINES=cockroachdb`) [^pg-session-rs] [^pg-cockroachdb-live]. AlloyDB (`v1beta`/`v1alpha` fallback), Cloud SQL, AWS RDS/Aurora DSQL, and Azure Entra have env-gated opt-in suites (`test_gcp_cloud_db_live.py`, `test_multicloud_and_named_instance_live.py`) and remain unverified against live cloud services in default CI; Docker-backed suites (`test_postgres_command_deadlines.py`, `test_postgres_replication_live.py`) require a running Docker daemon [^gcp-cloud-db-live] [^multicloud-live].
<!-- truth: end -->

## Operational Boundaries

### Poolers, Autocommit Reset & Idle Probes

- **Session-Pinned Features Behind Poolers**: Set `direct_dsn` on [`PostgreSQLConfig`](../../../../../src/py/vertebra/db/adapters/postgres/config.py)[^pg-config-py] behind PgBouncer `transaction`/`statement` pooling so `derive_direct_config()` isolates `LISTEN/NOTIFY`, logical replication, and migrations onto direct session connections. In [`notify.py`](../../../../../src/py/vertebra/db/adapters/postgres/notify.py)[^pg-notify-py], `subscribe()` waits on a readiness event when `_listening` is `True` and `_listener` is `None` or closed (mid-dial or redial), re-raises startup failures, and confirms `listener.subscribe()` before returning.
- **Autocommit Pool Reset Bypass**: Outside a transaction or tenant scope, pooled queries ([`pool.rs`](../../../../../src/rs/vertebra-postgres/src/pool.rs)[^pg-pool-rs]) skip `DISCARD ALL` and retain prepared statements only when the command ends idle with empty `notifications`, unchanged `parameter_status` (length and hash), a standard tag (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `VALUES`, `SHOW`, `EXPLAIN`), no multi-statement `;` outside quoted literals/comments, no statement-leading session mutators (`SET`, `RESET`, `LISTEN`, `UNLISTEN`, `PREPARE`, `DEALLOCATE`, `DISCARD`, `NOTIFY`, `BEGIN`, `START TRANSACTION`), and no `set_config`/`pg_advisory_`/`advisory`/`temp`/`unlogged`. Run session-mutating UDFs that do not emit `ParameterStatus` or `NotificationResponse` inside an explicit transaction or tenant scope so full reset occurs; Rust and Python pool reset tests verify against loopback mock servers rather than a live Docker PostgreSQL instance.
- **Idle Liveness Probe Window**: `PostgresPool` hands out the most recently returned connection first and skips the idle-socket probe for connections returned under 1 second ago; a server disconnect in that window surfaces as a query error.
- **TLS Channel Binding, Broker DSN & Error Mapping**: `extract_tls_server_end_point` ([`tls.rs`](../../../../../src/rs/vertebra-postgres/src/tls.rs)[^pg-tls-rs]) raises `NotSupportedError` (`UnsupportedAuth`) when `channel_binding='require'` encounters an unbindable (such as Ed25519/Ed448) or missing peer leaf certificate. `parse_postgres_broker_dsn` ([`lib.rs`](../../../../../src/rs/vertebra-postgres/src/lib.rs)[^pg-lib-rs]) defaults `sslmode` to `"verify-full"` (falling back to `"disable"` only for `unix_socket` targets without an explicit `sslmode`), and `postgres_error_to_py` ([`errors.rs`](../../../../../src/rs/vertebra-postgres/src/errors.rs)[^pg-errors-rs]) maps `PostgresError::Config` to `ImproperConfigurationError` while preserving `err.is_transient()` (`false` for `Protocol`).
- **Bind Rewriting**: `vertebra.db.adapters.postgres._native.compile_binds` and [`binds.py`](../../../../../src/py/vertebra/db/adapters/postgres/binds.py) rewrite `%(name)s` and `%s` placeholders to `$1..$N`, rejecting ordinary-string backslash escapes in favor of explicit `E'...'`.

### Cancellation & Lease Lifecycles

- **Pooled Query Cancellation**: `driver.cancel()` targets `_active_client`, `_tx_conn`, or `_tenant_conn`, so single-call pooled autocommit queries on `_fast_pool` do not register an active client for `driver.cancel()` [^pg-driver-py]. Cancelling an in-flight `asyncio` pooled query or `AsyncPostgresCursor` on a pool triggers `OneshotCancelToken::cancel()` (`query_oneshot_cancellable` / `PgLoopOneshot`[^pg-pool-rs]), sending an out-of-band `CancelRequest` after wire submission, draining to `ReadyForQuery` within `reset_timeout`, and calling `reset_standalone_cancel_for_reuse()` without retiring healthy clean-idle sockets (retiring only on drain failure, `write_uncertain`, or timeout).
- **Direct Async Cancellation Retires Sockets**: Cancelling an in-flight `AsyncPostgresCursor` or `AsyncPostgresClient` single-call task on a direct/session handle invokes `SessionHandle::trigger_async_cancel` and clears cursor state. If cancelled before wire submission, the client remains usable; once a wire cancel is sent, `SessionHandle` retires the socket and subsequent calls raise `InterfaceError("session is not connected")`.
- **Checkout Leases & `execute_many`**: Drivers take the broker lease at `_acquire_pool_client` and release it on `_release_pooled_client`, `_evict_pinned_connections`, or `close()` [^pg-driver-py]. Unpinned pooled `driver.cursor()` acquires a checkout lease when `_lease_at_checkout` is `True` (synchronously on sync `cursor()` and released on `close()`/`__exit__`/weakref finalizer; deferred to `execute`/`executemany`/`callproc`/`__aenter__` on async `cursor()` and released in `finally`/`aclose()`/`close()`/`__aexit__`), while pinned `_tx_conn`/`_tenant_conn` cursors reuse the session lease and unleased pooled drivers (`_lease_at_checkout=False`) return raw native cursors. `execute_many()` forwards `timeout` (cumulative `CommandBudget` across the batch) and `parameter_oids` into native `executemany()`, validating both even on empty `parameter_sets` batches.

- **Broker DBRPC v2 Row Paging & Savepoints**: [`PostgresBrokerBackend`](../../../../../src/rs/vertebra-postgres/src/lib.rs)[^pg-broker-rs] handles DBRPC v2 `SAVEPOINT`, `RELEASE_SAVEPOINT`, and `ROLLBACK_TO_SAVEPOINT` on pinned lease transactions, pages buffered result rows via `handle_fetch_chunk` (`chunk_rows` / `has_more`, returning `DataError` on unknown or exhausted cursors), and rejects `named_params` because DBRPC named binds are SQLite-only.

### Fast Path, Tokens & Testing Limits

- **Async Single-Call Pool Fast Path**: `AsyncPostgreSQLDriver` routes direct query/DML methods through `_single_call()` -> native `fetch_rows`/`fetch_dicts`/`fetch_value`/`execute_dml`, returning the native awaitable directly on pinned, tenant, and `_fast_pool` paths when no token provider, client factory, or broker is active.
- **OAuth2 Clock Source**: `CloudConnector` / `CloudMaterialProvider` inject `Arc<dyn Clock>` (`SystemClock` in production), and `ScopedLoginSnapshot` checks freshness against both monotonic `Instant` deadlines (`monotonic_expires_at`, capped at 100 years for open-ended static tokens to avoid `Instant` overflow) and wall-clock `expires_at_unix_ms`, with `ensure_usable_at(now_ms, now_instant)` in Rust tests and no Python clock-injection hook [^pg-creds-rs].
- **SQLSpec & Unit Test Doubles**: `PostgresSyncDriver` / `PostgresAsyncDriver` dispatch via native cursors with `TypedParameter` coercion registered in `build_postgres_statement_config()`. Unit tests (`db/adapters/postgres/test_adapters.py`, `extensions/sqlspec/adapters/test_postgres_compiler.py`) verify these paths against `FakeSyncPostgresPool` / `FakeAsyncPostgresPool`; live benchmark capture requires a reachable Docker daemon.
- **Replication Slot & Publication DDL Helpers**: `PostgresReplicationConnection` (`src/rs/vertebra-postgres/src/replication/mod.rs`[^pg-repl-rs]) and `AsyncPostgresReplication` (`src/rs/vertebra-postgres/src/replication/py_bridge.rs`) provide `create_replication_slot`, `drop_replication_slot`, `create_publication`, and `drop_publication` over standalone non-pooled direct/session SQL connections (`drop_replication_slot` uses `SELECT 1 FROM pg_catalog.pg_drop_replication_slot($1)` to return `INT4_OID` instead of `VOID_OID` `2278` and avoid extra `pg_type` discovery queries). Live server execution requires a reachable PostgreSQL server / Docker daemon (`test_postgres_replication_live.py`).
- **`pgoutput` v2 Streaming Transactions**: `ReplicationProtocolOptions` defaults to `proto_version = 1, streaming = false` and rejects `streaming = true` when `proto_version == 1`. Setting `proto_version = 2, streaming = True` sends `streaming 'on'` in `START_REPLICATION` and decodes interleaved `StreamStart` (`'S'`), `StreamStop` (`'E'`), `StreamCommit` (`'c'`), and `StreamAbort` (`'A'`) frames in [`PgOutputDecoder`](../../../../../src/rs/vertebra-postgres/src/replication/pgoutput.rs)[^pg-pgoutput-rs] (`DEFAULT_MAX_STREAMING_TXS = 1024`). Wire decoding is verified offline in unit tests; live streaming transactions require PostgreSQL 14+ under Docker (`test_postgres_replication_live.py`).
- **CockroachDB & Cloud Dialer Live Suites**: [`test_cockroachdb_live.py`](../../../../../src/py/tests/integration/db/test_cockroachdb_live.py)[^pg-cockroachdb-live] verifies `--cluster=<id>` option merging offline and runs live CockroachDB container tests (`vtb_cockroachdb_config`, `SAVEPOINT cockroach_restart`, `RESET ALL`) when opted in via `VERTEBRA_CONFORMANCE_ENGINES=cockroachdb`, `VERTEBRA_CONFORMANCE_DOCKER=1`, `VERTEBRA_LIVE_COCKROACHDB=1`, or `VERTEBRA_CONFORMANCE_COCKROACHDB_DSN`. Cloud SQL, AlloyDB (`v1beta`/`v1alpha` fallback), AWS RDS/Aurora DSQL, and Azure Entra live suites ([`test_gcp_cloud_db_live.py`](../../../../../src/py/tests/integration/db/test_gcp_cloud_db_live.py)[^gcp-cloud-db-live], [`test_multicloud_and_named_instance_live.py`](../../../../../src/py/tests/integration/db/test_multicloud_and_named_instance_live.py)[^multicloud-live]) skip unless `VERTEBRA_LIVE_*` environment variables are set, leaving live cloud service paths unverified in default CI.

[^pg-config-py]: `src/py/vertebra/db/adapters/postgres/config.py::PostgreSQLConfig` — Pooler mode gating, `derive_direct_config`, and `direct_dsn` resolution.
[^pg-supervisor]: `src/rs/vertebra-postgres/src/replication/supervisor.rs::ReplicationSupervisor` — Multi-generation verified reconnect supervisor and pooler/identity checks.
[^pg-change-stream]: `src/py/vertebra/db/adapters/postgres/change_stream.py::AsyncPostgresChangeStreamSource` — Durable CAS checkpoint-before-ack change stream coordinator and `SQLPostgresCheckpointStore`.
[^pg-queue-py]: `src/py/vertebra/framework/queues/backends/postgres.py::PostgreSQLQueueBackend` — Native PostgreSQL queue store integration.
[^pg-sqlspec-py]: `src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py::PostgresSyncConfig` — PostgreSQL SQLSpec adapter configs and `ParameterStyle.NUMERIC` driver.
[^pg-arrow-py]: `src/py/vertebra/db/arrow.py::ArrowCursor` — Zero-copy `VTBARROW` cursor, Arrow C Stream export, and optional `pyarrow`/`polars` conversion.
[^pg-session-rs]: `src/rs/vertebra-postgres/src/session/connection_tx.rs::PostgresConnection.reset_for_pool_return` — CockroachDB `RESET ALL` / `cockroach_restart` and AlloyDB `v1beta`/`v1alpha` fallback contracts.
[^pg-notify-py]: `src/py/vertebra/db/adapters/postgres/notify.py` — Sync and async `PostgresNotificationSource` eager `LISTEN` and listener reuse.
[^pg-pool-rs]: `src/rs/vertebra-postgres/src/pool.rs::PostgresPool.query_oneshot_cancellable` — Pooled oneshot query cancellation, clean-idle reset bypass, and `ReadyForQuery` drain.
[^pg-driver-py]: `src/py/vertebra/db/adapters/postgres/driver.py::SyncPostgreSQLDriver` — Sync and async PostgreSQL driver lease lifecycle, `execute_many` options, and cursor wrappers.
[^pg-repl-rs]: `src/rs/vertebra-postgres/src/replication/mod.rs::PostgresReplicationConnection` — Standalone non-pooled replication slot and publication DDL helpers.
[^pg-tls-rs]: `src/rs/vertebra-postgres/src/tls.rs::extract_tls_server_end_point` — PostgreSQL TLS negotiation and strict `channel_binding` enforcement.
[^pg-errors-rs]: `src/rs/vertebra-postgres/src/errors.rs::postgres_error_to_py` — PostgreSQL error mapping and transient propagation.
[^pg-lib-rs]: `src/rs/vertebra-postgres/src/lib.rs::parse_postgres_broker_dsn` — PostgreSQL broker DSN `verify-full` `sslmode` default.
[^pg-creds-rs]: `src/rs/vertebra-postgres/src/credentials.rs::ScopedLoginSnapshot` — Dual monotonic and wall-clock token freshness validation.
[^pg-pgoutput-rs]: `src/rs/vertebra-postgres/src/replication/pgoutput.rs::PgOutputDecoder` — `pgoutput` v1/v2 streaming decoder and `DEFAULT_MAX_STREAMING_TXS`.
[^pg-cockroachdb-live]: `src/py/tests/integration/db/test_cockroachdb_live.py` — Opt-in CockroachDB container integration suite.
[^gcp-cloud-db-live]: `src/py/tests/integration/db/test_gcp_cloud_db_live.py` — Opt-in live GCP Cloud SQL, AlloyDB, BigQuery, and Spanner integration suite.
[^multicloud-live]: `src/py/tests/integration/db/test_multicloud_and_named_instance_live.py` — Opt-in live AWS RDS/Aurora DSQL, Azure Entra, and MSSQL named-instance suite.
[^pg-broker-rs]: `src/rs/vertebra-postgres/src/lib.rs::PostgresBrokerBackend` — PostgreSQL DBRPC v2 row paging (`handle_fetch_chunk` / `has_more`) and savepoint backend.
