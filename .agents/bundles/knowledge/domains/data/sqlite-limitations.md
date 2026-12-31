---
type: Gotcha
title: SQLite Native Driver Limitations
description: Operational boundaries for SQLite single-writer WAL serialization, in-memory worker affinity, dynamic VTBARROW schema inference, and extension loading security.
status: stable
tags:
  - data
  - database
  - sqlite
  - limitations
generated:
  by: flow/0.30.1
  at: "2026-11-16T00:30:00Z"
verified:
  - by: agent:bb-learn
    at: "2026-12-28T21:08:00Z"
    commit: "210343e74"
  - by: agent:executor
    at: "2026-12-20T20:55:00Z"
    commit: "712f80c60"
  - by: agent:executor
    at: "2026-12-19T18:45:00Z"
    commit: "48cc1425"
  - by: agent:executor
    at: "2026-12-17T01:45:00Z"
    commit: "5adf4c459"
  - by: agent:flow-executor
    at: "2026-12-13T16:11:48Z"
    commit: 4469f2f8
  - by: agent:coordinator
    at: "2026-12-08T02:15:00Z"
    commit: 8be11953
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-executor
    at: "2026-11-27T21:12:00Z"
    commit: 4f64c6e5
  - by: agent:bb-executor
    at: "2026-11-21T01:40:00Z"
    commit: 06e99fbf
  - by: agent:flow-executor
    at: "2026-11-17T01:28:00Z"
    commit: 5a833832
  - by: agent:sqlite-exec
    at: "2026-11-16T00:30:00Z"
    commit: 473e1f2e
sources:
  - id: sqlite-worker
    resource: repo:crates/vertebra-sqlite/src/worker.rs::SqlitePool
    title: WAL multi-reader single-writer connection pool
  - id: sqlite-config
    resource: repo:crates/vertebra-sqlite/src/config.rs::SqliteClientConfig
    title: Shared and isolated in-memory URI parsing and journal_mode pragma gating
  - id: sqlite-sa
    resource: repo:python/vertebra/extensions/sqlalchemy/dialects/sqlite.py::_SQLiteDialectMixin
    title: SQLAlchemy SQLite dialect isolation levels including AUTOCOMMIT
  - id: sqlite-py-client
    resource: repo:crates/vertebra-sqlite/src/client.rs::SyncSQLiteClient
    title: Native SyncSQLiteClient and AsyncSQLiteClient wrappers
  - id: sqlite-py-cursor
    resource: repo:crates/vertebra-sqlite/src/cursor.rs::SyncSQLiteCursor
    title: Native SyncSQLiteCursor and AsyncSQLiteCursor execution, classification, and result-set description
  - id: sqlite-arrow
    resource: repo:crates/vertebra-sqlite/src/arrow_bridge.rs::execute_select_to_arrow
    title: SQLite ArrowCursor streaming and dynamic schema inference
  - id: sqlite-sync
    resource: repo:python/vertebra/db/adapters/sqlite/driver.py::SyncSQLiteDriver
    title: Sync/async SQLite adapter layout, autocommit execute_tuples, and native-cursor query path
  - id: sqlite-driver
    resource: repo:python/vertebra/db/adapters/sqlite/driver.py
    title: Python SQLite driver module defining SyncSQLiteDriver and AsyncSQLiteDriver
  - id: sqlite-queue
    resource: repo:python/vertebra/db/adapters/sqlite/queue.py
    title: SQLiteQueueStore schema-qualified index DDL and 5-attempt reserve_identity retry loop
  - id: terminal
    resource: repo:python/vertebra/framework/queues/service/identity.py::release_terminal_identity
    title: Terminal identity release policy
  - id: queue-service
    resource: repo:python/vertebra/framework/queues/service/core.py
    title: QueueService reservation rollback, cross-process dedup lookup, and DI arg binding
  - id: sqlite-broker
    resource: repo:crates/vertebra-sqlite/src/broker.rs::SqliteBrokerBackend
    title: SQLite DBRPC v2 Arrow SHM paging, savepoints, and SQLite-only named_params backend
  - id: sqlite-lib
    resource: repo:crates/vertebra-sqlite/src/lib.rs
    title: SQLite PyO3 module runtime configuration, blocking thread clamp, and SQLITE_VERSION
---

# SQLite Native Driver Limitations

<!-- truth: start -->
- For dictionary results, `select_one` and `select_one_or_none` call `fetch_dict`. SQLite materializes at most the first row (`max_materialized_rows: Some(1)`) and drains remaining rows, so errors from later rows still propagate. Only the first row becomes a Python dictionary. Typed queries hydrate the first tuple through the schema adapter [^sqlite-driver] [^sqlite-py-client].
- **Adapter Layout & Single-Call Path**: `SyncSQLiteDriver` and `AsyncSQLiteDriver` live in `driver.py` and bind the native client's single-call methods (`fetch_dict`, `fetch_dicts`, `fetch_rows`, `fetch_value`, `execute_dml`) onto driver slots at connect (`_raise_closed` on close). `cursor()` and `execute_many` stay on the native cursor path, queries take no broker lease or SHM statement cache entry, and `execute_tuples` / `execute_with_description` run in autocommit mode outside an explicit transaction [^sqlite-sync] [^sqlite-driver] [^sqlite-py-cursor].
- **Blocking Lane Cap**: Module initialization clamps the steady-state `max_blocking_threads` to `available_parallelism().clamp(4, 8)` (fallback 4) on the shared spin-then-park `blocking_lane` so high-concurrency WAL reads avoid Linux `fcntl(F_SETLK)` contention. If every active worker goes 2 ms without completing a job while work stays queued (for example, multiple independent connections waiting inside `busy_timeout`), a lazy watchdog spawns temporary burst workers up to 512 (exiting after 50 ms idle) so a queued commit or rollback cannot starve [^sqlite-lib].
- **Single-Writer WAL Serialization**: WAL mode permits concurrent readers, but write transactions serialize strictly; writers exceeding `busy_timeout_ms` raise `OperationalError` (`SQLITE_BUSY`, sqlstate `55P03`) [^sqlite-worker] [^sqlite-py-client].
- **In-Memory Worker Affinity**: Plain `:memory:` and non-shared `file:...?mode=memory` URIs pin all queries to the single writer connection; multi-reader in-memory concurrency requires a shared-cache URI (`file:...?mode=memory&cache=shared`, `file::memory:?cache=shared`, or `?mode=memory&cache=shared`), and WAL `PRAGMA journal_mode` is omitted for all in-memory targets [^sqlite-worker] [^sqlite-config].
- **Dynamic Arrow Schema Inference & Hints**: `select_to_arrow` and `stream_arrow_batches` accept explicit `schema` / `schema_hints` overrides first, then declared table column affinity, falling back to first-non-null-row inference for untyped expressions (defaulting all-NULL columns to `DataType::Utf8`) [^sqlite-arrow] [^sqlite-sync].
- **Extension Loading Disabled**: Runtime `load_extension` is disabled by default for FFI and worker thread isolation [^sqlite-worker].
- **DBRPC v2 Arrow Paging & Named Binds**: `SqliteBrokerBackend` is the sole broker capsule enabling `supports_named_params() == true` (accepting `named_params` mutually exclusive with positional `params`) and supports DBRPC v2 `FETCH_CHUNK` Arrow SHM batch paging (`has_more`) and savepoint ops (`SAVEPOINT`, `RELEASE_SAVEPOINT`, `ROLLBACK_TO_SAVEPOINT`); plain `:memory:` still cannot open a second pinned connection across broker slots [^sqlite-broker].
<!-- truth: end -->

## Operational Boundaries

### Concurrency, Transactions & Schema Inference

SQLite can store a number in a declared JSON column as `INTEGER` or `REAL`. A raw projection re-encodes the stored value. It cannot recover the input spelling. Ordinary numeric columns keep their Python types [^sqlite-py-client].

- **WAL Write Serialization**: Tune `busy_timeout_ms` on [`SQLiteConfig`](../../../../../python/vertebra/db/adapters/sqlite/config.py) to absorb write-lock contention rather than running unbounded retry loops.
- **Explicit Transaction Scope**: Because `execute_tuples` and `execute_with_description` open no implicit transaction, wrap multi-statement atomic writes in `begin()` / `commit()` / `rollback()` or `pipeline()` (which enters `BEGIN IMMEDIATE`, or `SAVEPOINT` if already inside a transaction) [^sqlite-sync] [^sqlite-worker].
- **In-Memory Thread Affinity**: [`SqlitePool`](../../../../../crates/vertebra-sqlite/src/worker.rs)[^sqlite-worker] and [`SqliteClientConfig`](../../../../../crates/vertebra-sqlite/src/config.rs)[^sqlite-config] route plain `:memory:` and unshared `file:...?mode=memory` URIs through the single writer connection so state persists across queries, omit `PRAGMA journal_mode` for all in-memory targets, and spawn reader workers for shared-cache memory URIs (`file:...?mode=memory&cache=shared`, `file::memory:?cache=shared`, `?mode=memory&cache=shared`, or `name?mode=memory&cache=shared`).
- **Dynamic Expression Schema Inference & Hints**: [`execute_select_to_arrow`](../../../../../crates/vertebra-sqlite/src/arrow_bridge.rs)[^sqlite-arrow] and `select_to_arrow` / `stream_arrow_batches`[^sqlite-sync] resolve column types from explicit `schema` (or `schema_hints`) overrides first, declared table column types second, and first-non-null-row inference for computed expressions (defaulting all-NULL columns to `DataType::Utf8`).
- **Extension Loading Security**: `sqlite3_enable_load_extension` stays disabled; custom SQLite extensions must be compiled into the binary rather than loaded via SQL.

### Statement Routing & Cursor Semantics

- **Lexical Reader/Writer Routing & `lazy_begin` (`worker.rs`, `cursor.rs`)**: `analyze_statement_facts` runs a single-pass comment-, quote-, and bind-parameter-aware lexical scan (skipping leading whitespace, comments, `;`, `(`, string/identifier literals, and `:param`/`@param`/`$param` tokens), so read-only queries referencing audit columns such as `created_at` or `updated_at` classify as `read_only = true`. `SqlitePool` executes `WorkerSlot::with_conn` directly under `self.conn.lock()` (with no per-statement `mpsc::channel()` allocation) and keeps `in_transaction` synchronized strictly from `!conn.is_autocommit()` under the writer lock. `SyncSQLiteCursor::execute` and `AsyncSQLiteCursor::execute` skip implicit `BEGIN IMMEDIATE` on read-only statements and non-transactional control commands (`PRAGMA`, `BEGIN`, `COMMIT`, `ROLLBACK`) while keeping `BEGIN IMMEDIATE` for DML/DDL, `SAVEPOINT`, and non-empty `executemany`. `rowcount` is `-1` for read-only statements; `run_many` returns the summed changed-row count only (`lastrowid` is `None`, and `last_insert_rowid()` is unchanged) [^sqlite-worker] [^sqlite-py-cursor].
- **Cancellation**. Each queued operation holds a per-operation `OpCancel` atomic flag paired with a Dekker handshake against the active worker slot. A queued cancellation skips execution before start, and cancelling a running operation calls `sqlite3_interrupt` on its connection. Late callbacks have no effect [^sqlite-worker].
- **Sync Cursor Locking (`cursor.rs`)**: `SyncSQLiteCursor` serializes `execute` / `executemany` per cursor (two cursors on one client still interleave on the writer). With `lazy_begin`, empty `executemany` opens no transaction. Results completing after `close()` on another thread are discarded [^sqlite-py-cursor].
- **Async Cursor In-Flight Rules (`cursor.rs`)**: `AsyncSQLiteCursor` rejects concurrent `execute` / `executemany` with `InterfaceError("cursor is already executing")`. Cancelling or dropping an unawaited execute awaitable interrupts the statement and clears results, rejecting new statements until the worker finishes unwinding, while cancelled/interrupted parameterized executions in `worker.rs` and `arrow_bridge.rs` always run `stmt.clear_bindings()` so subsequent cached-statement calls do not see stale bindings [^sqlite-worker] [^sqlite-py-cursor]. Transactions opened by `lazy_begin` stay open on error or cancellation. `ReadyAwaitable` fetch methods drain buffered rows synchronously when called, so rows handed to a cancelled or unawaited fetch awaitable are lost. `AsyncSQLiteCursor` also still raises state errors synchronously at call time rather than on `await`, unlike `AsyncSpannerCursor` and `impl_async_buffered_cursor_methods!` cursors [^sqlite-py-cursor].

### Single-Call Driver Path & SQLAlchemy Autocommit

- **Single-Call Slot Binding**: `SyncSQLiteDriver` and `AsyncSQLiteDriver` bind `fetch_dicts`, `fetch_rows`, `fetch_value`, and `execute_dml` directly in `_bind_client` and swap them to `_raise_closed` on `close()`. Custom `_client=` test doubles must expose those four methods plus `last_statement_rowid`. `lastrowid` reads `client.last_statement_rowid` (untouched by `execute_many`, `cursor()`, or failed statements) [^sqlite-py-cursor].
- **SQLAlchemy `AUTOCOMMIT` Isolation**: [`sqlite.py`](../../../../../python/vertebra/extensions/sqlalchemy/dialects/sqlite.py)[^sqlite-sa] (`_SQLiteDialectMixin`) supports `"SERIALIZABLE"`, `"READ UNCOMMITTED"`, and `"AUTOCOMMIT"` via `get_isolation_level_values`, `detect_autocommit_setting`, `get_isolation_level`, and `set_isolation_level` (toggling `dbapi_connection.autocommit`), raising `ArgumentError` for other isolation levels.
- **DB-API version attributes**: `sqlite_version` and `sqlite_version_info` on the SQLite DB-API modules report the bundled engine through `SQLITE_VERSION` in the native module. Without `vertebra-sqlite` installed they report the standard library version, because the SQLAlchemy dialect reads them at import [^sqlite-lib].
- **Queue identities**. The SQLite store qualifies the schema on the index name and retries contended reservations [^sqlite-queue]. The service releases the reservation when enqueue fails. Terminal cleanup can recover the key from the envelope and preserves forever reservations [^queue-service][^terminal].

- **DBRPC v2 Broker Arrow Paging & Named Parameters**: [`SqliteBrokerBackend`](../../../../../crates/vertebra-sqlite/src/broker.rs)[^sqlite-broker] accepts `named_params` over DBRPC v2 (`supports_named_params() == true`, mutually exclusive with positional `params`), pages Arrow SHM batches through `handle_fetch_chunk` (`has_more`), and executes `SAVEPOINT`, `RELEASE_SAVEPOINT`, and `ROLLBACK_TO_SAVEPOINT` on pinned lease transactions; plain `:memory:` databases still pin to a single connection and require file-backed or shared-cache URIs for concurrent pinned broker transactions. Dedicated `BrokerPinnedOp::Rollback` executes raw `ROLLBACK` without checking `is_autocommit()`. When `sqlite3_interrupt` stops an `INSERT`, SQLite rolls back automatically, so the first `DbRpcOp::Rollback` returns `cannot rollback - no transaction is active` and discards the pinned entry.

[^sqlite-worker]: `crates/vertebra-sqlite/src/worker.rs::SqlitePool` — WAL multi-reader single-writer connection pool.
[^sqlite-config]: `crates/vertebra-sqlite/src/config.rs::SqliteClientConfig` — Shared and isolated in-memory URI parsing and `journal_mode` pragma gating.
[^sqlite-sa]: `python/vertebra/extensions/sqlalchemy/dialects/sqlite.py::_SQLiteDialectMixin` — SQLAlchemy SQLite dialect isolation levels including `AUTOCOMMIT`.
[^sqlite-py-client]: `crates/vertebra-sqlite/src/client.rs::SyncSQLiteClient` — Native `SyncSQLiteClient` and `AsyncSQLiteClient` wrappers.
[^sqlite-py-cursor]: `crates/vertebra-sqlite/src/cursor.rs::SyncSQLiteCursor` — Native `SyncSQLiteCursor` and `AsyncSQLiteCursor` execution, classification, and result-set description.
[^sqlite-arrow]: `crates/vertebra-sqlite/src/arrow_bridge.rs::execute_select_to_arrow` — SQLite `ArrowCursor` streaming and dynamic schema inference.
[^sqlite-sync]: `python/vertebra/db/adapters/sqlite/driver.py::SyncSQLiteDriver` — Sync/async SQLite adapter layout, autocommit `execute_tuples`, and native-cursor query path.
[^sqlite-driver]: `python/vertebra/db/adapters/sqlite/driver.py` — Python SQLite driver module defining `SyncSQLiteDriver` and `AsyncSQLiteDriver`.
[^sqlite-queue]: `python/vertebra/db/adapters/sqlite/queue.py` — `SQLiteQueueStore` schema-qualified index DDL and `5`-attempt `reserve_identity` retry loop.
[^queue-service]: `python/vertebra/framework/queues/service/core.py` — `QueueService` reservation rollback, cross-process dedup lookup, and DI arg binding.
[^terminal]: `python/vertebra/framework/queues/service/identity.py::release_terminal_identity` — Terminal identity release policy.
[^sqlite-broker]: `crates/vertebra-sqlite/src/broker.rs::SqliteBrokerBackend` — SQLite DBRPC v2 Arrow SHM paging, savepoints, and SQLite-only `named_params` backend.
[^sqlite-lib]: `crates/vertebra-sqlite/src/lib.rs` — SQLite PyO3 module runtime configuration, blocking thread clamp, and `SQLITE_VERSION`.
