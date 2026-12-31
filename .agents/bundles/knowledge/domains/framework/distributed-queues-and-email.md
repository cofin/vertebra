---
type: Concept
title: "Distributed Queues, Cron Leader Election & Transactional Email"
description: "The vertebra.framework.queues backends (Memory, SHM, SQLite, DuckDB, PostgreSQL, MySQL/MariaDB, MSSQL, Oracle, Spanner, MongoDB, Redis, Valkey), CronScheduler leader election, WorkerRunner lanes, and vertebra.framework.email transactional transports."
status: stable
tags:
  - domains
  - framework
  - queues
  - email
  - cron
  - workers
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:bb-review
    at: "2026-12-18T01:15:00Z"
    commit: 59bad1dcc
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 30416beb
  - by: agent:flow-executor
    at: "2026-11-17T08:15:00Z"
    commit: 5a833832
  - by: agent:flow-archive
    at: "2026-11-09T20:56:00Z"
    commit: af1b3d30
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
sources:
  - id: queue-dialect
    resource: repo:python/vertebra/db/driver/sql_queue.py::SqlQueueDialect
    title: SQL queue dialects
  - id: shm-queues
    resource: repo:python/vertebra/framework/queues/backends/core.py
    title: Ring notifications and fencing
  - id: queue-kv
    resource: repo:python/vertebra/cache/_async.py::AsyncCacheStore
    title: Asynchronous KV store
  - id: queue-kv-backends
    resource: repo:python/vertebra/cache/backends.py
    title: Backend dispatch
  - id: queue-query
    resource: repo:python/vertebra/framework/queues/service/core.py
    title: Task envelope decoding
  - id: src-framework-queues-init-py
    resource: repo:python/vertebra/framework/queues/__init__.py
    title: "Python implementation module (python/vertebra/framework/queues/__init__.py)"
  - id: src-framework-email-init-py
    resource: repo:python/vertebra/framework/email/__init__.py
    title: "Python implementation module (python/vertebra/framework/email/__init__.py)"
  - id: src-server-lanes-py
    resource: repo:python/vertebra/server/lanes.py
    title: "Python implementation module (python/vertebra/server/lanes.py)"
  - id: src-vertebra-storage-src-lib-rs
    resource: repo:crates/vertebra-storage/src/lib.rs
    title: "Rust implementation module (crates/vertebra-storage/src/lib.rs)"
  - id: src-tests-unit-framework-test-queue-worker-and-scheduler-py
    resource: repo:tests/unit/framework/test_queue_worker_and_scheduler.py
    title: "Distributed queue workers, retry/DLQ lifecycle, cron scheduler, and Django tasks tests"
  - id: src-tests-unit-framework-test-queue-backends-py
    resource: repo:tests/unit/framework/test_queue_backends.py
    title: "Consolidated SQL, RESP, shared-memory, and in-memory queue backend tests"
  - id: src-tests-unit-framework-test-channels-py
    resource: repo:tests/unit/framework/test_channels.py
    title: "Distributed ChannelBus and channel backend wiring tests"
  - id: src-tests-unit-framework-test-email-providers-py
    resource: repo:tests/unit/framework/test_email_providers.py
    title: "Python implementation module (tests/unit/framework/test_email_providers.py)"
  - id: src-db-capabilities-py
    resource: repo:python/vertebra/db/driver/capabilities.py
    title: "SyncQueueStore, AsyncQueueStore, and QueueEntry capability contracts"
  - id: src-db-pg-queue-py
    resource: repo:python/vertebra/db/adapters/postgres/queue.py
    title: "SyncPostgresQueueStore and AsyncPostgresQueueStore"
  - id: src-db-ora-queue-py
    resource: repo:python/vertebra/db/adapters/oracle/queue.py
    title: "SyncOracleQueueStore and AsyncOracleQueueStore"
  - id: src-db-spn-queue-py
    resource: repo:python/vertebra/db/adapters/spanner/queue.py
    title: "SyncSpannerQueueStore and AsyncSpannerQueueStore"
  - id: src-framework-queues-service-py
    resource: repo:python/vertebra/framework/queues/service/core.py::QueueService._build_backend
    title: "Queue URL scheme routing and QueueBackendSettings construction"
  - id: src-framework-queues-postgres-py
    resource: repo:python/vertebra/framework/queues/backends/postgres.py::PostgreSQLQueueBackend
    title: "PostgreSQL queue backend over Sync/AsyncPostgresQueueStore"
  - id: src-framework-queues-backends-py
    resource: repo:python/vertebra/framework/queues/backends/core.py::SharedQueueBackend
    title: "Cross-process SharedQueueBackend over Rust SharedQueue"
  - id: src-rs-queue-ring-rs
    resource: repo:crates/vertebra-py/src/queue_ring.rs::SharedQueue
    title: "POSIX shared-memory queue ring and CAS record store"
  - id: src-framework-queues-resp-py
    resource: repo:python/vertebra/framework/queues/backends/resp.py
    title: "Shared RESPQueueDialect, RESPStreamQueueBackend, and RESPQueueStoreBase"
  - id: src-framework-queues-redis-py
    resource: repo:python/vertebra/framework/queues/backends/redis.py::RedisQueueBackend
    title: "Redis Streams queue backend over vertebra.db.adapters.redis._native"
  - id: src-framework-queues-valkey-py
    resource: repo:python/vertebra/framework/queues/backends/valkey.py::ValkeyQueueBackend
    title: "Valkey Streams queue backend over vertebra.db.adapters.valkey._native"
  - id: src-db-redis-queue-py
    resource: repo:python/vertebra/db/adapters/redis/driver.py::SyncRedisQueueStore
    title: "SyncRedisQueueStore and AsyncRedisQueueStore"
  - id: src-db-valkey-queue-py
    resource: repo:python/vertebra/db/adapters/valkey/driver.py::SyncValkeyQueueStore
    title: "SyncValkeyQueueStore and AsyncValkeyQueueStore"
  - id: src-framework-queues-oracle-py
    resource: repo:python/vertebra/framework/queues/backends/oracle.py::OracleQueueBackend
    title: "Oracle queue backend over Sync/AsyncOracleQueueStore"
  - id: src-framework-queues-spanner-py
    resource: repo:python/vertebra/framework/queues/backends/spanner.py::SpannerQueueBackend
    title: "Spanner queue backend"
  - id: src-framework-stores-py
    resource: repo:python/vertebra/framework/stores.py
    title: "ValkeyStore, RedisStore, MemoryStore, and KeyValueStore"
  - id: src-framework-channels-py
    resource: repo:python/vertebra/framework/realtime/channels.py
    title: "ChannelsBackend and create_channels_backend across 5 backends"
  - id: src-framework-queues-enqueue-py
    resource: repo:python/vertebra/framework/queues/service/core.py::enqueue_sync_with_options
    title: "Queue backend routing, enqueue_sync_with_options, and _enqueue_via_store async bridge"
  - id: src-framework-queues-sql-py
    resource: repo:python/vertebra/framework/queues/backends/sql.py
    title: "Shared _SqlQueueBackendBase, metadata conversion, and cancel_task delegation"
  - id: src-framework-queues-sqlite-py
    resource: repo:python/vertebra/framework/queues/backends/sqlite.py::SQLiteQueueBackend
    title: "SQLite queue backend over Sync/AsyncSQLiteQueueStore"
  - id: src-framework-queues-mysql-py
    resource: repo:python/vertebra/framework/queues/backends/mysql.py::MySQLQueueBackend
    title: "MySQL and MariaDB queue backend over Sync/AsyncMySQLQueueStore"
  - id: src-framework-queues-mssql-py
    resource: repo:python/vertebra/framework/queues/backends/mssql.py::MSSQLQueueBackend
    title: "SQL Server (MSSQL) queue backend over Sync/AsyncMSSQLQueueStore"
  - id: src-framework-queues-duckdb-py
    resource: repo:python/vertebra/framework/queues/backends/duckdb.py::DuckDBQueueBackend
    title: "DuckDB queue backend over Sync/AsyncDuckDBQueueStore"
  - id: src-framework-queues-mongodb-py
    resource: repo:python/vertebra/framework/queues/backends/mongodb.py::MongoDBQueueBackend
    title: "MongoDB queue backend over Sync/AsyncMongoDBQueueStore"
  - id: src-db-sqlite-queue-py
    resource: repo:python/vertebra/db/adapters/sqlite/queue.py
    title: "SyncSQLiteQueueStore and AsyncSQLiteQueueStore"
  - id: src-db-mysql-queue-py
    resource: repo:python/vertebra/db/adapters/mysql/queue.py
    title: "SyncMySQLQueueStore and AsyncMySQLQueueStore"
  - id: src-db-mssql-queue-py
    resource: repo:python/vertebra/db/adapters/mssql/queue.py
    title: "SyncMSSQLQueueStore and AsyncMSSQLQueueStore"
  - id: src-db-duckdb-queue-py
    resource: repo:python/vertebra/db/adapters/duckdb/queue.py
    title: "SyncDuckDBQueueStore and AsyncDuckDBQueueStore"
  - id: src-db-mongodb-queue-py
    resource: repo:python/vertebra/db/adapters/mongodb/queue.py
    title: "SyncMongoDBQueueStore and AsyncMongoDBQueueStore"
  - id: src-framework-email-base-py
    resource: repo:python/vertebra/framework/email/base.py
    title: "EmailBackendType, EmailConfig, EmailMessage, EmailService, and EmailTransport"
  - id: src-framework-email-ses-py
    resource: repo:python/vertebra/framework/email/ses.py::SESEmailTransport
    title: "AWS SES v2 transport with SigV4 signing and MIME attachment support"
  - id: src-framework-email-providers-py
    resource: repo:python/vertebra/framework/email/providers.py
    title: "REST email transports (Resend, SendGrid, Mailgun, Postmark, Brevo, SparkPost)"
---

# Distributed Queues, Cron Leader Election & Transactional Email

<!-- truth: start -->
- `capabilities.py` defines `@runtime_checkable SyncQueueStore` and `@runtime_checkable AsyncQueueStore` (`QueueEntry` with priority/expiry/heartbeat/result/error/`metadata` fields, `QueueHeartbeatResult` with `touched_job_ids`/`locked_job_ids`/`missed_job_ids`/`cancel_requested_job_ids`, `QueueReservation`, `cleanup_terminal`, `get_entry_by_key`, `reserve_identity`/`get_reservation`/`reset_identity`, `assign_worker`, `touch_heartbeats`/`null_heartbeats`, `interrupt_task`, `expire_overdue`, `next_due_delay`) implemented by PostgreSQL (`FOR UPDATE OF q SKIP LOCKED`, `FOR NO KEY UPDATE OF q SKIP LOCKED` sorted heartbeats with locked-row classification, `pg_notify`), SQLite (`BEGIN IMMEDIATE`), DuckDB, MySQL/MariaDB (`FOR UPDATE SKIP LOCKED`), MSSQL (`UPDLOCK, READPAST, ROWLOCK` `OUTPUT`), Oracle (`FOR UPDATE SKIP LOCKED`, `heartbeat_at_ms` updates, TxEventQ), Spanner (interactive `ReadWrite` `SELECT ... FOR UPDATE`, `heartbeat_at_ms` updates), MongoDB (`findOneAndUpdate`), Redis, and Valkey (`SyncRESPQueueStore` / `AsyncRESPQueueStore`), sorting bulk heartbeat job IDs lexicographically before writes [^src-db-capabilities-py] [^src-db-pg-queue-py] [^src-db-sqlite-queue-py] [^src-db-duckdb-queue-py] [^src-db-mysql-queue-py] [^src-db-mssql-queue-py] [^src-db-ora-queue-py] [^src-db-spn-queue-py] [^src-db-mongodb-queue-py] [^src-framework-queues-resp-py].
- `SharedQueueBackend` (`framework/queues/backends/core.py`) performs single-pass SHM dequeue and persists tasks, `metadata`, and `cancel_requested` CAS records across Unix processes in Rust [`SharedQueue`](../../../../../crates/vertebra-py/src/queue_ring.rs)[^src-rs-queue-ring-rs] with macOS-safe 22-byte `/vtbq_<16-hex>` hashed segment paths, configurable `capacity` (`4096`), `slot_bytes` (`8192`), and optional `spill_dir` (`SPILL_MIN_SLOT_BYTES = 64`) for file-spilled oversized payloads, producer-exit persistence, and futex/ulock wakeups [^src-framework-queues-backends-py].
- `QueueService` (`QueueBackendSettings`, `TaskResultRecord`) and `@task` execute priority, delayed, sync (`enqueue_sync`, falling back via `_enqueue_via_store` / `_run_enqueue_coro_sync` for async-only backends without `enqueue_sync`), cooperative `cancel_task` / `request_cancel`, and dead-letter jobs across `MemoryQueueBackend`, `SharedQueueBackend`, lazy-pooled SQL backends (`SQLiteQueueBackend`, `DuckDBQueueBackend`, `PostgreSQLQueueBackend`, `MySQLQueueBackend`, `MSSQLQueueBackend`, `OracleQueueBackend`, `SpannerQueueBackend`), `MongoDBQueueBackend`, and throttled 1-RTT RESP backends (`RedisQueueBackend`, `ValkeyQueueBackend`) [^src-framework-queues-service-py] [^src-framework-queues-enqueue-py] [^src-framework-queues-sql-py].
- `WorkerRunner` (`server/lanes.py`) enters `Container.scope()` per task attempt with cached task DI plans, maintains sorted lease heartbeats with configurable `heartbeat_miss_threshold` (default `2`, ignoring `locked_job_ids` and resetting on `touched_job_ids`), guards teardown metrics/tracing so primary exceptions and `CancelledError` are preserved, emits `MaintenanceSweepResult` to `on_maintenance_complete` callbacks after stale reaping and terminal purging, supports queue-wide default `retry_policy`/`retry_backoff`, per-call `Task.using(retry_policy=...)`, structured `WARNING`/`ERROR` failure logging with `exc_info` and `error_sanitizer`, invokes idempotent timeout-bounded `on_drain` hooks once on shutdown, and handles `TaskReleasedError` / `TASK_RELEASED`, `cancel_requested_job_ids`, and `asyncio.CancelledError` claim release alongside throttled `CronScheduler` slot-keyed leader election (`UTC`/`Etc/UTC` direct resolution and 3-letter month/weekday names) [^src-server-lanes-py] [^src-framework-queues-service-py].
- `ChannelsBackend` (`create_channels_backend`) bridges `SyncNotificationSource`/`AsyncNotificationSource` across Memory, Redis, Valkey, PostgreSQL, and Oracle with origin-node deduplication, while `ValkeyStore` (`vertebra.db.adapters.valkey._native`) and `RedisStore` (`vertebra.db.adapters.redis._native`) provide RESP3 `CLIENT TRACKING` L1 invalidation and prefix-scoped `SCAN` + `UNLINK` [^src-framework-channels-py] [^src-framework-stores-py].
- `EmailService` sends transactional email across `MemoryEmailTransport`, `SMTPEmailTransport`, and pooled `AsyncHttpClient` REST transports (`ResendEmailTransport`, `SendGridEmailTransport`, `MailgunEmailTransport` with MIME header sanitization, `SESEmailTransport` sending SES v2 `Content.Raw` MIME when `attachments` or `headers` are present else `Content.Simple`, `PostmarkEmailTransport`, `BrevoEmailTransport`, `SparkPostEmailTransport`) with concurrent `send_batch` dispatch behind the `EmailTransport` protocol [^src-framework-email-init-py] [^src-framework-email-base-py] [^src-framework-email-ses-py] [^src-framework-email-providers-py].
- `framework/queues/backends/core.py` centralizes wakeups and fenced compare-and-swap operations. SQL stores select a `SqlQueueDialect` for binding and pagination [^shm-queues][^queue-dialect].
- `AsyncCacheStore` routes key-value operations through `cache/backends.py`. The Litestar queue integration delegates backend operations to the framework [^queue-kv][^queue-kv-backends].
- The queue service decodes envelopes once with `decode_json(raw_payload, type=TaskEnvelope)`. `EmailService.send` returns an `EmailReceipt` [^queue-query].
<!-- truth: end -->

Vertebra provides pluggable distributed background task queues, multi-process cron scheduling, worker execution lanes, distributed channels, RESP3 key-value stores, and transactional email dispatch through [`vertebra.framework.queues`](../../../../../python/vertebra/framework/queues/__init__.py)[^src-framework-queues-init-py], [`vertebra.server.lanes`](../../../../../python/vertebra/server/lanes.py)[^src-server-lanes-py], [`vertebra.framework.realtime.channels`](../../../../../python/vertebra/framework/realtime/channels.py)[^src-framework-channels-py], [`vertebra.framework.stores`](../../../../../python/vertebra/framework/stores.py)[^src-framework-stores-py], and [`vertebra.framework.email`](../../../../../python/vertebra/framework/email/__init__.py)[^src-framework-email-init-py]. See [Framework Extension Limitations](framework-extension-limitations.md) for `SharedQueue` capacity and host extra boundaries.

The SQLite, DuckDB, PostgreSQL, MySQL/MariaDB, MSSQL, Oracle, and Spanner stores share statement binding, `metadata` JSON serialization, `cancel_requested` flags, and row conversion in [the SQL queue base](../../../../../python/vertebra/db/driver/sql_queue.py). Each engine owns its atomic claim and enqueue transactions. The framework and Litestar queue backends use the same [ring wakeups and ownership checks](../../../../../python/vertebra/framework/queues/backends/core.py).

## 1. Distributed Queue Backends (`framework/queues/` & `db/adapters/*/queue.py`)

[`QueueService`](../../../../../python/vertebra/framework/queues/__init__.py) dispatches `@task` enqueueing (`enqueue` and synchronous `enqueue_sync`, with `_enqueue_via_store` / `_run_enqueue_coro_sync` bridging async-only backends that omit `enqueue_sync`), delayed scheduling, `metadata` persistence, cooperative `cancel_task` / `request_cancel`, `TaskResultRecord` storage, dead-letter routing, and retry backoff across storage backends routed by `build_backend`[^src-framework-queues-service-py] [^src-framework-queues-enqueue-py] [^src-framework-queues-sql-py]:

| Backend | Implementation & Storage Mechanics |
| :--- | :--- |
| `MemoryQueueBackend` | In-process priority queue with monotonic sequence tracking, `metadata` persistence, and `request_cancel`/`cancel_task` support for hermetic unit testing and single-process servers. |
| `SharedQueueBackend` | Cross-process shared-memory queue over Rust `SharedQueue` on Unix (POSIX `shm_open` with macOS-safe `/vtbq_<16-hex>` hashed paths and futex/ulock wakeups) and Windows (named file mappings and Win32 Event wakeups), with `capacity=4096`, `slot_bytes=8192` default, optional `spill_dir` (`SPILL_MIN_SLOT_BYTES=64`) via `QueueBackendSettings` or `shm://` query params, producer-exit survival, `metadata` persistence, and atomic CAS `cancel_requested` updates[^src-framework-queues-backends-py] [^src-rs-queue-ring-rs]. |
| `SQLiteQueueBackend` | Auto-constructs `SyncSQLiteQueueStore` / `AsyncSQLiteQueueStore` (`sqlite://`) with WAL mode, `BEGIN IMMEDIATE` atomic claims, `metadata` JSON column, `cancel_requested` cooperative cancellation, and `Sync/Async` DLQ/event persistence[^src-framework-queues-sqlite-py] [^src-db-sqlite-queue-py]. |
| `DuckDBQueueBackend` | Auto-constructs `SyncDuckDBQueueStore` / `AsyncDuckDBQueueStore` (`duckdb://`, `vertebra-core[duckdb]`) with lazy DDL (`DUCKDB_QUEUE_DDL`), `metadata` JSON column, `cancel_requested` flag, heartbeats, and DLQ/lease persistence[^src-framework-queues-duckdb-py] [^src-db-duckdb-queue-py]. |
| `PostgreSQLQueueBackend` | Auto-constructs `SyncPostgresQueueStore` / `AsyncPostgresQueueStore` (`vertebra-core[postgres]`) executing `FOR UPDATE OF q SKIP LOCKED ... RETURNING`, `metadata` and `QueueExtraColumn` persistence, `cancel_requested`, heartbeats, DLQ, cron leases, and `pg_notify` wakeups (or accepts an explicit `store=`)[^src-framework-queues-postgres-py] [^src-db-pg-queue-py]. |
| `MySQLQueueBackend` | Auto-constructs `SyncMySQLQueueStore` / `AsyncMySQLQueueStore` (`mysql://`, `mariadb://`, `vertebra-core[mysql]`) executing InnoDB `FOR UPDATE SKIP LOCKED` claims, `metadata` JSON column, `cancel_requested` flag, heartbeats, DLQ, and cron leases[^src-framework-queues-mysql-py] [^src-db-mysql-queue-py]. |
| `MSSQLQueueBackend` | Auto-constructs `SyncMSSQLQueueStore` / `AsyncMSSQLQueueStore` (`mssql://`, `sqlserver://`, `vertebra-core[mssql]`) executing `UPDLOCK, READPAST, ROWLOCK` CTE claims with `UPDATE ... OUTPUT`, `metadata` JSON column, `cancel_requested` bit flag, heartbeats, DLQ, and cron leases[^src-framework-queues-mssql-py] [^src-db-mssql-queue-py]. |
| `OracleQueueBackend` | Auto-constructs `SyncOracleQueueStore` / `AsyncOracleQueueStore` (`vertebra-core[oracle]`) executing `FOR UPDATE SKIP LOCKED`, `MERGE INTO vertebra_queue_leases`, `metadata` and `QueueExtraColumn` persistence, `cancel_requested`, heartbeats, DLQ, and TxEventQ wakeups (or accepts an explicit `store=`)[^src-framework-queues-oracle-py] [^src-db-ora-queue-py]. |
| `SpannerQueueBackend` | Auto-constructs `SyncSpannerQueueStore` / `AsyncSpannerQueueStore` (`vertebra-core[spanner]`) with hash-sharded primary keys (`shard_count` default `16`), atomic `SELECT ... FOR UPDATE` -> `UPDATE ... THEN RETURN *` (`RETURNING *` on Spangres) inside `driver.run_in_transaction`, stateless `spn:{shard_id}:{task_id}:{attempt}` receipt tokens, `metadata` and `cancel_requested` support, conditional non-stealing `acquire_lease`, adaptive polling wakeups (`next_due_delay`), and asynchronous `ROW DELETION POLICY` / `TTL INTERVAL` background compaction[^src-framework-queues-spanner-py] [^src-db-spn-queue-py]. |
| `MongoDBQueueBackend` | Auto-constructs `SyncMongoDBQueueStore` / `AsyncMongoDBQueueStore` (`mongodb://`, `mongodb+srv://`, `vertebra-core[mongodb]`) executing atomic `findOneAndUpdate` claims, document `metadata` persistence, `cancel_requested` cooperative cancellation, heartbeats, DLQ, and cron leases[^src-framework-queues-mongodb-py] [^src-db-mongodb-queue-py]. |
| `RedisQueueBackend` | Thin driver binding over shared `RESPStreamQueueBackend` (`backends/resp.py`) and `vertebra.db.adapters.redis._native` (`vertebra-core[redis]`): per-lane Redis Streams (`XADD`, `XREADGROUP`, `XAUTOCLAIM`, `XACK`), sorted-set delayed scheduling (`ZADD`), `metadata` and `cancel_requested` Lua support, `TaskResultRecord` persistence, and `SyncRedisQueueStore` / `AsyncRedisQueueStore` (`SyncRESPQueueStore` / `AsyncRESPQueueStore`)[^src-framework-queues-resp-py] [^src-framework-queues-redis-py] [^src-db-redis-queue-py]. |
| `ValkeyQueueBackend` | Thin driver binding over shared `RESPStreamQueueBackend` (`backends/resp.py`) and `vertebra.db.adapters.valkey._native` (`vertebra-core[valkey]`): Valkey Streams (`vtb:valkey:queue`), sorted-set promotion, `metadata` and `cancel_requested` Lua support, `TaskResultRecord` persistence, and `SyncValkeyQueueStore` / `AsyncValkeyQueueStore`[^src-framework-queues-resp-py] [^src-framework-queues-valkey-py] [^src-db-valkey-queue-py]. |

## 2. [Multi-Lane Worker Runner](../server/worker-lanes.md), Scoped DI, Channels & Stores

[`vertebra.server.lanes`](../../../../../python/vertebra/server/lanes.py), [`CronScheduler`](../../../../../python/vertebra/framework/queues/__init__.py), [`ChannelsBackend`](../../../../../python/vertebra/framework/realtime/channels.py), and [`ValkeyStore` / `RedisStore`](../../../../../python/vertebra/framework/stores.py) coordinate worker execution and cross-node fan-out:

- **Priority Worker Lanes, Batched Heartbeats & Scoped DI (`WorkerRunner`)**: Partitions workers into `TaskLane.CPU`, `TaskLane.IO`, and `TaskLane.AGENT` lanes, entering `vertebra.di.DIContext` per task attempt with cached task DI plans, batched lease heartbeats, and lame-duck shutdown draining. SQL queue backends initialize underlying driver pools lazily on first use, `SharedQueueBackend` dequeues in a single scan, and RESP backends throttle delayed-task promotion to keep steady-state dequeue at 1 RTT.
- **Distributed Cron Leader Election (`CronScheduler`)**: Uses slot-keyed heartbeat leases (`acquire_lease` / `renew_lease`) so exactly one node enqueues each scheduled cron window.
- **Distributed Channels & Native Stores**: `create_channels_backend` connects `ChannelBus` to `SyncNotificationSource` and `AsyncNotificationSource` across `memory`, `redis`, `valkey`, `postgres`, and `oracle`, while `ValkeyStore` and `RedisStore` pair native drivers with RESP3 `CLIENT TRACKING` local L1 eviction and prefix-scoped `SCAN` + `UNLINK`.

## 3. Transactional Email Transports (`framework/email/`)

`EmailService.send()` returns an `EmailReceipt` with the transport message ID, and `send_batch()` dispatches messages concurrently over pooled `AsyncHttpClient` instances for HTTP REST providers. The service normalizes messages (`from_email` fallback to `EmailConfig.default_from`) before handing them to one of the 9 `EmailBackendType` transports[^src-framework-email-base-py] [^src-framework-email-providers-py] [^src-framework-email-ses-py]:

| Transport | Transport & Authentication Mechanics |
| :--- | :--- |
| `MemoryEmailTransport` | Records dispatched messages in an in-memory audit log for test inspection (`clear()`, `sent` / `outbox`). |
| `SMTPEmailTransport` | Pooled SMTP over STARTTLS or SSL/TLS with RFC 5322 MIME construction (`build_mime_message`) and configurable auth credentials. |
| `ResendEmailTransport` | HTTP REST API transport using bearer API keys and JSON payload formatting with base64 attachments. |
| `SendGridEmailTransport` | HTTP REST v3 transport with mail-send payload serialization and base64 attachments. |
| `MailgunEmailTransport` | HTTP API transport with basic auth API keys, multipart attachment uploads, and domain-routed sending. |
| `SESEmailTransport` | AWS SES v2 REST transport (`/v2/email/outbound-emails`) authenticated via native Rust `sign_aws_sigv4_headers` in `vertebra-storage` (with pure-Python SigV4 fallback); sends `Content.Raw` base64 RFC 5322 MIME via `SMTPEmailTransport.build_mime_message` when `attachments` or custom `headers` are present, and `Content.Simple` otherwise[^src-framework-email-ses-py]. |
| `PostmarkEmailTransport` | Postmark REST API transport (`/email` and `/email/batch`) using `x-postmark-server-token`, `Metadata`, `Tag`, and base64 `Attachments`[^src-framework-email-providers-py]. |
| `BrevoEmailTransport` | Brevo v3 SMTP email REST transport (`/v3/smtp/email`) using `api-key`, `tags`, and base64 `attachment` entries[^src-framework-email-providers-py]. |
| `SparkPostEmailTransport` | SparkPost v1 transmissions REST transport (`/api/v1/transmissions`) using `authorization`, `cc`/`bcc` `header_to` routing, and base64 `attachments`[^src-framework-email-providers-py]. |

Provenance sources: [^src-vertebra-storage-src-lib-rs], [^src-tests-unit-framework-test-queue-worker-and-scheduler-py], [^src-tests-unit-framework-test-queue-backends-py], [^src-tests-unit-framework-test-channels-py], [^src-tests-unit-framework-test-email-providers-py].

[^src-framework-queues-init-py]: `python/vertebra/framework/queues/__init__.py` — Python implementation module (python/vertebra/framework/queues/__init__.py).
[^src-framework-email-init-py]: `python/vertebra/framework/email/__init__.py` — Python implementation module (python/vertebra/framework/email/__init__.py).
[^src-server-lanes-py]: `python/vertebra/server/lanes.py` — Python implementation module (python/vertebra/server/lanes.py).
[^src-vertebra-storage-src-lib-rs]: `crates/vertebra-storage/src/lib.rs` — Rust implementation module (crates/vertebra-storage/src/lib.rs).
[^src-tests-unit-framework-test-queue-worker-and-scheduler-py]: `tests/unit/framework/test_queue_worker_and_scheduler.py` — Distributed queue workers, retry/DLQ lifecycle, cron scheduler, and Django tasks tests.
[^src-tests-unit-framework-test-queue-backends-py]: `tests/unit/framework/test_queue_backends.py` — Consolidated SQL, RESP, shared-memory, and in-memory queue backend tests.
[^src-tests-unit-framework-test-channels-py]: `tests/unit/framework/test_channels.py` — Distributed `ChannelBus` and channel backend wiring tests.
[^src-tests-unit-framework-test-email-providers-py]: `tests/unit/framework/test_email_providers.py` — Python implementation module (tests/unit/framework/test_email_providers.py).
[^src-db-capabilities-py]: `python/vertebra/db/driver/capabilities.py` — `SyncQueueStore`, `AsyncQueueStore`, and `QueueEntry` capability contracts.
[^src-db-pg-queue-py]: `python/vertebra/db/adapters/postgres/queue.py` — `SyncPostgresQueueStore` and `AsyncPostgresQueueStore`.
[^src-db-ora-queue-py]: `python/vertebra/db/adapters/oracle/queue.py` — `SyncOracleQueueStore` and `AsyncOracleQueueStore`.
[^src-db-spn-queue-py]: `python/vertebra/db/adapters/spanner/queue.py` — `SyncSpannerQueueStore` and `AsyncSpannerQueueStore`.
[^src-framework-queues-service-py]: `python/vertebra/framework/queues/service/core.py::QueueService._build_backend` — Queue URL scheme routing and `QueueBackendSettings` construction.
[^src-framework-queues-backends-py]: `python/vertebra/framework/queues/backends/core.py::SharedQueueBackend` — Cross-process `SharedQueueBackend` over Rust `SharedQueue`.
[^src-rs-queue-ring-rs]: `crates/vertebra-py/src/queue_ring.rs::SharedQueue` — POSIX shared-memory queue ring and CAS record store.
[^src-framework-queues-resp-py]: `python/vertebra/framework/queues/backends/resp.py` — Shared `RESPQueueDialect`, `RESPStreamQueueBackend`, and `RESPQueueStoreBase`.
[^src-framework-queues-postgres-py]: `python/vertebra/framework/queues/backends/postgres.py::PostgreSQLQueueBackend` — PostgreSQL queue backend over `SyncPostgresQueueStore` and `AsyncPostgresQueueStore`.
[^src-framework-queues-redis-py]: `python/vertebra/framework/queues/backends/redis.py::RedisQueueBackend` — Redis Streams queue backend over `vertebra.db.adapters.redis._native`.
[^src-framework-queues-valkey-py]: `python/vertebra/framework/queues/backends/valkey.py::ValkeyQueueBackend` — Valkey Streams queue backend over `vertebra.db.adapters.valkey._native`.
[^src-db-redis-queue-py]: `python/vertebra/db/adapters/redis/driver.py::SyncRedisQueueStore` — `SyncRedisQueueStore` and `AsyncRedisQueueStore`.
[^src-db-valkey-queue-py]: `python/vertebra/db/adapters/valkey/driver.py::SyncValkeyQueueStore` — `SyncValkeyQueueStore` and `AsyncValkeyQueueStore`.
[^src-framework-queues-oracle-py]: `python/vertebra/framework/queues/backends/oracle.py::OracleQueueBackend` — Oracle queue backend over `SyncOracleQueueStore` and `AsyncOracleQueueStore`.
[^src-framework-queues-spanner-py]: `python/vertebra/framework/queues/backends/spanner.py::SpannerQueueBackend` — Spanner queue backend.
[^src-framework-stores-py]: `python/vertebra/framework/stores.py` — `ValkeyStore`, `RedisStore`, `MemoryStore`, and `KeyValueStore`.
[^src-framework-channels-py]: `python/vertebra/framework/realtime/channels.py` — `ChannelsBackend` and `create_channels_backend` across 5 backends.
[^queue-dialect]: `python/vertebra/db/driver/sql_queue.py::SqlQueueDialect` — SQL queue dialects.
[^shm-queues]: `python/vertebra/framework/queues/backends/core.py` — Ring notifications and fencing.
[^queue-kv]: `python/vertebra/cache/_async.py::AsyncCacheStore` — Asynchronous KV store.
[^queue-kv-backends]: `python/vertebra/cache/backends.py` — Backend dispatch.
[^queue-query]: `python/vertebra/framework/queues/service/core.py` — Task envelope decoding.
[^src-framework-queues-enqueue-py]: `python/vertebra/framework/queues/service/core.py::enqueue_sync_with_options` — Queue backend routing, `enqueue_sync_with_options`, and `_enqueue_via_store` async bridge.
[^src-framework-queues-sql-py]: `python/vertebra/framework/queues/backends/sql.py` — Shared `_SqlQueueBackendBase`, metadata conversion, and `cancel_task` delegation.
[^src-framework-queues-sqlite-py]: `python/vertebra/framework/queues/backends/sqlite.py::SQLiteQueueBackend` — SQLite queue backend over `SyncSQLiteQueueStore` and `AsyncSQLiteQueueStore`.
[^src-framework-queues-mysql-py]: `python/vertebra/framework/queues/backends/mysql.py::MySQLQueueBackend` — MySQL and MariaDB queue backend over `SyncMySQLQueueStore` and `AsyncMySQLQueueStore`.
[^src-framework-queues-mssql-py]: `python/vertebra/framework/queues/backends/mssql.py::MSSQLQueueBackend` — SQL Server (MSSQL) queue backend over `SyncMSSQLQueueStore` and `AsyncMSSQLQueueStore`.
[^src-framework-queues-duckdb-py]: `python/vertebra/framework/queues/backends/duckdb.py::DuckDBQueueBackend` — DuckDB queue backend over `SyncDuckDBQueueStore` and `AsyncDuckDBQueueStore`.
[^src-framework-queues-mongodb-py]: `python/vertebra/framework/queues/backends/mongodb.py::MongoDBQueueBackend` — MongoDB queue backend over `SyncMongoDBQueueStore` and `AsyncMongoDBQueueStore`.
[^src-db-sqlite-queue-py]: `python/vertebra/db/adapters/sqlite/queue.py` — `SyncSQLiteQueueStore` and `AsyncSQLiteQueueStore`.
[^src-db-mysql-queue-py]: `python/vertebra/db/adapters/mysql/queue.py` — `SyncMySQLQueueStore` and `AsyncMySQLQueueStore`.
[^src-db-mssql-queue-py]: `python/vertebra/db/adapters/mssql/queue.py` — `SyncMSSQLQueueStore` and `AsyncMSSQLQueueStore`.
[^src-db-duckdb-queue-py]: `python/vertebra/db/adapters/duckdb/queue.py` — `SyncDuckDBQueueStore` and `AsyncDuckDBQueueStore`.
[^src-db-mongodb-queue-py]: `python/vertebra/db/adapters/mongodb/queue.py` — `SyncMongoDBQueueStore` and `AsyncMongoDBQueueStore`.
[^src-framework-email-base-py]: `python/vertebra/framework/email/base.py` — `EmailBackendType`, `EmailConfig`, `EmailMessage`, `EmailService`, and `EmailTransport`.
[^src-framework-email-ses-py]: `python/vertebra/framework/email/ses.py::SESEmailTransport` — AWS SES v2 transport with SigV4 signing and MIME attachment support.
[^src-framework-email-providers-py]: `python/vertebra/framework/email/providers.py` — REST email transports (`Resend`, `SendGrid`, `Mailgun`, `Postmark`, `Brevo`, `SparkPost`).
