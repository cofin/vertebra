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
---

# PostgreSQL Native Driver Limitations

<!-- truth: start -->
- **Queue Backend & Stores**: `PostgreSQLQueueBackend` uses native queue stores (`vertebra.db.adapters.postgres.queue`); without an explicit driver or store, it probes `vertebra._postgres` and raises `ImproperConfigurationError` if no non-placeholder DSN is configured [^pg-queue-py].
- **External Poolers (`PgBouncer`, `PgCat`, `pgdog`)**: `PoolerMode::Statement` disables statement caching (`effective_capacity = 0`), `Transaction`/`Auto` disables named prepared statements unless `protocol_level_pooler_cache=True`, and `ReplicationSupervisor` rejects non-session poolers before dialing (`LISTEN/NOTIFY`, migrations, and replication require `direct_dsn` / `derive_direct_config()`) [^pg-config-py] [^pg-supervisor].
- **Logical Replication (`pgoutput` v1)**: Neither `ReplicationSupervisor` nor `AsyncPostgresChangeStreamSource` creates or drops slots or publications. Both fail closed on identity mismatch, WAL gap, or CAS conflict (pending commits cap at 1,024; queues `1..=1024` / 8 MiB). `SQLPostgresCheckpointStore` persists checkpoints in a caller-managed table [^pg-supervisor] [^pg-change-stream].
- **Arrow Conversion & Validation**: `ArrowCursor` exports `__arrow_c_schema__`, lazy `__arrow_c_stream__` over both SHM and inline IPC buffers (no casting on `requested_schema`), `buffer_view()`, and Rust `to_pylist()` (unsupported on union/REE arrays) without `pyarrow`. `load_from_arrow` / `copy_from_arrow` / `CopyIn.write_arrow` accept Arrow C Data Interface producers directly without `pyarrow` IPC serialization, enforce `max_batch_bytes` against logical slice size (`record_batch_logical_memory_size`), and surface stream-producer failures as `OSError`. `to_pyarrow()` / `from_rows()` / `write_arrow_shm()` require `[arrow]`, and `to_polars()` requires `[polars]`. Pre-decode buffer-range validation scales with `batches * buffers` and skips element-width checks for unsupported compressed batches [^pg-arrow-py].
- **Broker Leases & Rewriting**: PostgreSQL drivers take one broker lease at pool checkout and return it on release. Named (`%(name)s`) and `pyformat` (`%s`) bind rewriting runs in Rust (`vertebra._postgres.compile_binds`).
- **SQLSpec & Mock Verification**: `PostgresSyncConfig` / `PostgresAsyncConfig` execute via `ParameterStyle.NUMERIC` (`adapter_name = "vertebra_postgres"`) [^pg-sqlspec-py]. CockroachDB wire paths, AlloyDB `v1beta`/`v1alpha` fallback, extended queue stores, and SQLSpec cursor dispatch are verified against fakes or loopback mocks in unit runs; Docker-backed suites (`test_postgres_command_deadlines.py`, `test_postgres_replication_live.py`) require a running Docker daemon [^pg-session-rs].
<!-- truth: end -->

## Operational Boundaries

### Poolers, Autocommit Reset & Idle Probes

- **Session-Pinned Features Behind Poolers**: Set `direct_dsn` on [`PostgreSQLConfig`](../../../../../src/py/vertebra/db/adapters/postgres/config.py)[^pg-config-py] behind PgBouncer `transaction`/`statement` pooling so `derive_direct_config()` isolates `LISTEN/NOTIFY`, logical replication, and migrations onto direct session connections. In [`notify.py`](../../../../../src/py/vertebra/db/adapters/postgres/notify.py)[^pg-notify-py], `subscribe()` waits on a readiness event when `_listening` is `True` and `_listener` is `None` or closed (mid-dial or redial), re-raises startup failures, and confirms `listener.subscribe()` before returning.
- **Autocommit Pool Reset Bypass**: Outside a transaction or tenant scope, pooled queries ([`pool.rs`](../../../../../src/rs/vertebra-postgres/src/pool.rs)) skip `DISCARD ALL` and retain prepared statements only when the command ends idle with empty `notifications`, unchanged `parameter_status`, a standard tag (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `VALUES`, `SHOW`, `EXPLAIN`), no multi-statement `;` outside quoted literals/comments, no statement-leading session mutators (`SET`, `RESET`, `LISTEN`, `UNLISTEN`, `PREPARE`, `DEALLOCATE`, `DISCARD`, `NOTIFY`, `BEGIN`, `START TRANSACTION`), and no `set_config`/`pg_advisory_`/`advisory`/`temp`/`unlogged`. Run session-mutating UDFs that do not emit `ParameterStatus` or `NotificationResponse` inside an explicit transaction or tenant scope so full reset occurs; Rust and Python pool reset tests verify against loopback mock servers rather than a live Docker PostgreSQL instance.
- **Idle Liveness Probe Window**: `PostgresPool` hands out the most recently returned connection first and skips the idle-socket probe for connections returned under 1 second ago; a server disconnect in that window surfaces as a query error.
- **Bind Rewriting**: `vertebra._postgres.compile_binds` and [`binds.py`](../../../../../src/py/vertebra/db/adapters/postgres/binds.py) rewrite `%(name)s` and `%s` placeholders to `$1..$N`, rejecting ordinary-string backslash escapes in favor of explicit `E'...'`.

### Cancellation & Lease Lifecycles

- **Cancelling Autocommit Pooled Queries**: Pooled autocommit queries are not tracked as the driver's active client, so `cancel()` or `asyncio` cancellation does not send a protocol-level cancel; dropping the future drains and resets the lease within `reset_timeout`. Use `timeout=` or an explicit transaction when protocol cancellation is required.
- **Direct Async Cancellation Retires Sockets**: Cancelling an in-flight `AsyncPostgresCursor` or `AsyncPostgresClient` single-call task invokes `SessionHandle::trigger_async_cancel` and clears cursor state. If cancelled before wire submission, the client remains usable; once a wire cancel is sent, `SessionHandle` retires the socket and subsequent calls raise `InterfaceError("session is not connected")`.
- **Checkout Leases & `execute_many`**: Drivers take the broker lease at `_acquire_pool_client` and release it on `_release_pooled_client`, `_evict_pinned_connections`, or `close()`. Unpinned pooled `driver.cursor()` acquires a checkout lease when `_lease_at_checkout` is `True` (synchronously on sync `cursor()` and released on `close()`/`__exit__`/weakref finalizer; deferred to `execute`/`executemany`/`callproc`/`__aenter__` on async `cursor()` and released in `finally`/`aclose()`/`close()`/`__aexit__`), while pinned `_tx_conn`/`_tenant_conn` cursors reuse the session lease and unleased pooled drivers (`_lease_at_checkout=False`) return raw native cursors. Existing test `src/py/tests/unit/db/adapters/postgres/test_adapters.py::test_cursor_method_session_and_lazy_begin_contracts` still asserts the pre-`#457` `len(broker.acquire_calls) == 0` contract on `drv.cursor()`. `execute_many()` forwards `timeout` (cumulative `CommandBudget` across the batch) and `parameter_oids` into native `executemany()`, validating both even on empty `parameter_sets` batches; test doubles `FakeSyncPostgresCursor.executemany` and `FakeAsyncPostgresCursor.executemany` in `src/py/tests/unit/db/adapters/postgres/_doubles/ports.py` do not yet accept `timeout` or `parameter_oids`, and `cargo test -p vertebra-postgres` currently fails to compile test targets due to pre-existing `BinaryCopyDecoder` mismatches in `src/rs/vertebra-postgres/src/arrow/import/plan.rs:1656`.

### Fast Path, Tokens & Testing Limits

- **Async Single-Call Pool Fast Path**: `AsyncPostgreSQLDriver` routes direct query/DML methods through `_single_call()` -> native `fetch_rows`/`fetch_dicts`/`fetch_value`/`execute_dml`, returning the native awaitable directly on pinned, tenant, and `_fast_pool` paths when no token provider, client factory, or broker is active.
- **OAuth2 Clock Source**: `GcpTokenCache` and `ScopedLoginSnapshot` check freshness against both monotonic `Instant` deadlines (`monotonic_expires_at`, capped at 100 years for open-ended static tokens to avoid `Instant` overflow) and wall-clock `expires_at_unix_ms` (`SystemTime::now()` / `Clock`), with no Python clock-injection hook; Rust tests verify clock-skew behavior via explicit `(now_unix_ms, now_instant)` helpers (`get_cached_at`, `ensure_usable_at`) against loopback mock HTTP servers.
- **SQLSpec & Unit Test Doubles**: `PostgresSyncDriver` / `PostgresAsyncDriver` dispatch via native cursors with `TypedParameter` coercion registered in `build_postgres_statement_config()`. Unit tests (`db/adapters/postgres/test_adapters.py`, `extensions/sqlspec/adapters/test_postgres_compiler.py`) verify these paths against `FakeSyncPostgresPool` / `FakeAsyncPostgresPool`; live benchmark capture requires a reachable Docker daemon.
- **Replication Slot & Publication DDL Helpers**: `PostgresReplicationConnection` (`src/rs/vertebra-postgres/src/replication/mod.rs`) and `AsyncPostgresReplication` (`src/rs/vertebra-postgres/src/replication/py_bridge.rs`) provide `create_replication_slot`, `drop_replication_slot`, `create_publication`, and `drop_publication` over standalone non-pooled direct/session SQL connections (`drop_replication_slot` uses `SELECT 1 FROM pg_catalog.pg_drop_replication_slot($1)` to return `INT4_OID` instead of `VOID_OID` `2278` and avoid extra `pg_type` discovery queries). In this change, unit and wire behavior were verified against Rust `ddl_tests` and the `_ScriptedReplicationServer` loopback mock (`test_replication.py`) rather than a live Docker PostgreSQL server.

[^pg-config-py]: `src/py/vertebra/db/adapters/postgres/config.py::PostgreSQLConfig` — Pooler mode gating, `derive_direct_config`, and `direct_dsn` resolution.
[^pg-supervisor]: `src/rs/vertebra-postgres/src/replication/supervisor.rs::ReplicationSupervisor` — Multi-generation verified reconnect supervisor and pooler/identity checks.
[^pg-change-stream]: `src/py/vertebra/db/adapters/postgres/change_stream.py::AsyncPostgresChangeStreamSource` — Durable CAS checkpoint-before-ack change stream coordinator and `SQLPostgresCheckpointStore`.
[^pg-queue-py]: `src/py/vertebra/framework/queues/backends/postgres.py::PostgreSQLQueueBackend` — Native PostgreSQL queue store integration.
[^pg-sqlspec-py]: `src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py::PostgresSyncConfig` — PostgreSQL SQLSpec adapter configs and `ParameterStyle.NUMERIC` driver.
[^pg-arrow-py]: `src/py/vertebra/db/arrow.py::ArrowCursor` — Zero-copy `VTBARROW` cursor, Arrow C Stream export, and optional `pyarrow`/`polars` conversion.
[^pg-session-rs]: `src/rs/vertebra-postgres/src/session/connection_tx.rs::PostgresConnection.reset_for_pool_return` — CockroachDB `RESET ALL` / `cockroach_restart` and AlloyDB `v1beta`/`v1alpha` fallback contracts.
[^pg-notify-py]: `src/py/vertebra/db/adapters/postgres/notify.py` — Sync and async `PostgresNotificationSource` eager `LISTEN` and listener reuse.
