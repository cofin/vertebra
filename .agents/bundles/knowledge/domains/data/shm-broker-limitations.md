---
type: Gotcha
title: Shared-Memory Broker & Cross-Process Limitations
description: "Platform, ABI, capacity, security, and cloud-driver boundaries governing Vertebra's shared-memory connection broker and standalone DB-API."
status: stable
tags:
- data
- broker
- shm
- dbapi
- limitations
generated:
  by: flow/0.30.1
  at: "2026-11-15T00:45:00Z"
verified:
- by: agent:executor
  at: "2026-12-20T20:55:00Z"
  commit: "712f80c60"
- by: agent:executor
  at: "2026-12-19T18:45:00Z"
  commit: "48cc1425"
- by: agent:bb-executor
  at: "2026-12-18T17:50:00Z"
  commit: "86a84d91b"
- by: agent:flow-executor
  at: "2026-12-17T23:15:00Z"
  commit: cd553e2a4
- by: agent:flow-executor
  at: "2026-11-17T01:28:00Z"
  commit: 5a833832
- by: agent:flow-archive
  at: "2026-11-15T17:48:00Z"
  commit: 246d7d0e
- by: agent:flow-executor
  at: "2026-11-15T00:45:00Z"
  commit: 1b191388
sources:
- id: broker-engines
  resource: repo:src/py/vertebra/extensions/broker/engines.py::BrokerEngineDiscovery
  title: Native engine capsule module discovery list
- id: broker-host
  resource: repo:src/py/vertebra/extensions/broker/host.py::BrokerHost
  title: Owning-thread broker host and multi-URL primary/replica pool opening
- id: broker-config
  resource: repo:src/py/vertebra/extensions/broker/_config.py::BrokerConfig
  title: BrokerConfig validation for max_partitions and max_tracked_segments
- id: broker-transport
  resource: repo:src/py/vertebra/extensions/broker/transport.py::AsyncBrokerTransport
  title: Async SHM broker transport and multi-URL route resolution contract
- id: broker-lease
  resource: repo:src/py/vertebra/extensions/broker/_lease.py::AsyncConnectionLease
  title: Sync and async broker lease protocols and connection lease wrappers
- id: broker-stream
  resource: repo:src/py/vertebra/extensions/broker/_stream.py::AsyncBrokerStream
  title: Sync and async DBRPC broker stream iterators
- id: broker-capsule
  resource: repo:src/rs/vertebra-db/src/broker_capsule.rs::BrokerEngineCapsule
  title: Versioned C-ABI vtable and ABI version constant for native engine capsules
- id: core-broker
  resource: repo:src/rs/vertebra-core/src/broker/mod.rs::MAX_POOL_PARTITIONS
  title: Compile-time SHM lease partition table limit and dialect tags
- id: core-cache
  resource: repo:src/rs/vertebra-core/src/broker/cache/mod.rs::SharedCache
  title: TTL-aware SharedCache overflow arena and CLOCK eviction
- id: core-shm
  resource: repo:src/rs/vertebra-core/src/shm.rs::ShmOwnerHeader
  title: Cross-platform named SHM owner header and macOS PSHMNAMLEN length limit
- id: core-cleanup
  resource: repo:src/rs/vertebra-core/src/cleanup.rs::MAX_OWNED_SEGMENTS
  title: Async-signal-safe owned SHM segment tracking limit
- id: core-attach
  resource: repo:src/rs/vertebra-core/src/broker_attach.rs::AttachError
  title: Unix UDS SCM_RIGHTS and Windows Named Pipe attachment errors
- id: dbapi-sync
  resource: repo:src/py/vertebra/db/dbapi/_sync.py::SyncDBAPIConnection
  title: Standalone sync DB-API connection and dialect transaction routing
- id: dbapi-async
  resource: repo:src/py/vertebra/db/dbapi/_async.py::AsyncDBAPIConnection
  title: Standalone async DB-API connection and deferred-begin cursor routing
- id: broker-dbrpc
  resource: repo:src/py/vertebra/extensions/broker/dbrpc.py::DBRPCRequest
  title: DBRPC v2 23-byte binary header, ops 1..=11, mutually exclusive params/named_params, and PEP 249 error decoding
- id: core-dbrpc
  resource: repo:src/rs/vertebra-core/src/dbrpc/mod.rs::DbRpcHeader
  title: Rust DBRPC v2 header codec rejecting non-v2 versions and out-of-range op discriminants
- id: py-broker-registry
  resource: repo:src/rs/vertebra-py/src/broker/registry.rs::BrokerEngineRegistry
  title: Zero-copy 32-slot ForeignEngineCapsule registry keyed by dialect tag
- id: core-stmt-cache
  resource: repo:src/rs/vertebra-core/src/broker/statement_cache.rs::ShmStatementCache
  title: ShmStatementCache monotonic seq ABA fix and selective dialect/SQL invalidation
- id: pg-broker
  resource: repo:src/rs/vertebra-postgres/src/lib.rs::PostgresBrokerBackend
  title: PostgreSQL DBRPC v2 row paging and savepoint backend
- id: sqlite-broker
  resource: repo:src/rs/vertebra-sqlite/src/broker.rs::SqliteBrokerBackend
  title: SQLite DBRPC v2 Arrow paging, savepoints, and SQLite-only named_params backend
- id: duckdb-broker
  resource: repo:src/rs/vertebra-duckdb/src/broker.rs::DuckDBBrokerBackend
  title: DuckDB DBRPC v2 pinned TxJournal savepoint replay backend
---

# Shared-Memory Broker & Cross-Process Limitations

<!-- truth: start -->
- `BrokerEngineDiscovery` loads `broker_engine_capsule()` (`BrokerEngineCapsule`, ABI version `1`) from `vertebra.db.adapters.postgres._native`, `vertebra.db.adapters.mysql._native`, `vertebra.db.adapters.oracle._native`, `vertebra.db.adapters.mssql._native`, `vertebra.db.adapters.duckdb._native`, `vertebra.db.adapters.sqlite._native`, `vertebra.db.adapters.db2._native`, and `vertebra.db.adapters.sybase._native` into the fixed 32-slot zero-copy `BrokerEngineRegistry` (`[Option<Arc<ForeignEngineCapsule>>; 32]`); BigQuery, Spanner, MongoDB, Databricks, Redis, and Valkey export no `BrokerEngineCapsule` because their transports are multiplexed HTTP/2 gRPC, REST, or standalone native pools [^broker-engines] [^broker-capsule] [^py-broker-registry].
- DBRPC v2 is a clean-break wire protocol (`<HBQIQ` 23-byte header, `DBRPC_VERSION = 2` only with no v1 fallback or mixed-version deployment support, ops `1..=11` including `RELEASE_SAVEPOINT = 10` and `ROLLBACK_TO_SAVEPOINT = 11`, mutually exclusive `params` and `named_params`, and 12-element responses carrying `version`, `has_more`, canonical PEP 249 `error_class`, and validated 5-character `sqlstate`); `SqliteBrokerBackend` is the sole capsule implementing `supports_named_params() == true`, while the remaining 7 engines reject `named_params` [^broker-dbrpc] [^core-dbrpc] [^sqlite-broker] [^broker-capsule].
- Paged streaming (`FETCH_CHUNK` / `has_more`) supports row paging on `PostgresBrokerBackend` and Arrow SHM batch paging on `SqliteBrokerBackend`; DuckDB broker savepoints (`SAVEPOINT`, `RELEASE_SAVEPOINT`, `ROLLBACK_TO_SAVEPOINT`) run via `TxJournal` replay on pinned connections [^pg-broker] [^sqlite-broker] [^duckdb-broker].
- `ShmStatementCache` prevents ABA races by never resetting `seq` to `0` (`publish_slot_seq` wraps `0 -> 2` alongside `VALID_BIT` gating) and supports selective `StatementCache.invalidate(dialect_tag, raw_sql)` / `invalidate_statements(dialect=..., raw_sql=...)` (dialect-scoped or exact-SQL eviction without SQL table parsing) [^core-stmt-cache] [^broker-transport].
- `BrokerHost` enforces a `5.0`-second executor startup timeout (`_wait_ready`, raising `BrokerAttachError`), reconciles reclaimed leases across `g` and `g+1` generations (`_recover_single_lease` matching `lease.generation` and `lease.generation - 1`, incrementing `_rolled_back_leases` only on successful rollbacks and `_rollback_errors` on failure), and surfaces per-partition live counters via `SyncBrokerTransport.metrics()` -> `partition_stats()` (`PoolMetrics`) [^broker-host] [^broker-transport].
- `AsyncBrokerTransport` exposes strictly asynchronous operations (`stream_dbrpc(...)` returns `AsyncBrokerStream` and blocking SHM calls offload through `SyncPool.default().submit_async(...)`) with no `*_sync` methods; `AsyncConnectionLease.release_sync()` calls `_transport._release_impl(self.lease_id)` synchronously for non-greenlet teardown and raises `LeaseQuarantinedError` on quarantined leases. Drivers, broker pools, and session brokers require typed broker protocol inputs (`LeaseBroker`, `*BrokerTransport`, or `*BrokerLeaseSource`) and reject non-conforming duck-typed brokers with `TypeError` [^broker-transport] [^broker-lease] [^broker-stream].
- Multi-URL broker routing (`SyncBrokerTransport.register_pool_routes` / `resolve_route_bind_key` and `BrokerHost.open_multi_url_pool`) registers primary and named/indexed read-replica partitions (`<pool_name>:replica:<name>`), routing `role="primary"` to the primary partition and round-robining `role="read"` across registered replicas (or selecting `replica_name`, falling back to the primary partition when no replicas exist) [^broker-transport] [^broker-host].
- Standalone `SyncDBAPIConnection` and `AsyncDBAPIConnection` support `autocommit=False` transactions across BigQuery, Spanner (`spanner`/`spangres`), and Databricks (`requires_statement_autocommit = False` on `BigQueryConfig`, `SpannerConfig`, and `DatabricksConfig`): `_BEGIN_ROUTED_DIALECTS` (`{"bigquery", "databricks"}`) routes via `begin()` / `_DeferredBeginAsyncCursor`, Spanner uses `lazy_begin=True` cursors, and PostgreSQL uses `_POOL_ROUTED_DIALECTS` session-pinned cursors; passing `driver=` transfers ownership so `close()` closes the supplied driver, while `share_pool=True` URL connections leave shared registry drivers open [^dbapi-sync] [^dbapi-async].
- All 8 `BrokerPoolBackend` capsules (`_postgres`, `_mysql`, `_oracle`, `_mssql`, `_duckdb`, `_sqlite`, `_db2`, and `_sybase`) support per-`(pool_id, lease_slot)` pinned server transactions with `lease_generation` fencing, unleased autocommit isolation, stale-generation eviction, per-slot `Cancel` isolation, and crash-rollback cleanup on `close_pool` and worker exit (with pinned transaction and broker capsule parity aligned across DuckDB, Postgres, Oracle, and MSSQL). Plain SQLite `:memory:` databases cannot open a second pinned connection and still require writer-fencing or file-backed/shared-cache DSNs [^broker-capsule].
- `ShmRegion::open_or_create_named`, `LeaseBroker::open_or_create_named`, `ShmStatementCache::open_or_create_named`, `BrokerAttachServer`, and `BrokerAttachClient` support both Unix and Windows (`AttachError::UnsupportedPlatform` applies only on non-Unix, non-Windows targets). On Windows, named segments use `CreateFileMappingW` / `OpenFileMappingW` (`Local\...`) and `MapViewOfFile`, overflow regions use `%TEMP%\vtb-*` file-backed mappings, cross-process SPSC and lease wakeups use `WinNamedEvent` and `WinNamedSemaphore`, and attachment uses Named Pipes (`\\.\pipe\vtb-attach-*`) with explicit SDDL owner (`O:{sid}`) and current-user-SID DACL, `DuplicateHandle`, and `BrokerAttachClient.close_handle`. Windows targets cross-compile cleanly (`x86_64-pc-windows-msvc` with `-D warnings`), while live Windows runtime SHM execution runs on `windows-latest` CI (`ci-full.yml` `test-windows`) and remains unverified on Linux workstations [^core-shm] [^core-attach].
- macOS XNU bounds POSIX `shm_open` names (`PSHMNAMLEN`) to `31` bytes including the leading `/`, constraining named broker segments on Darwin hosts [^core-shm].
- `ShmLeaseTable` (broker ABI v3) defaults to `DEFAULT_POOL_PARTITIONS = 64` (`MAX_POOL_PARTITIONS = 64`) and supports configurable `max_partitions` up to `MAX_CONFIGURABLE_PARTITIONS = 4096` (`BrokerConfig.max_partitions`); owned SHM cleanup tracking defaults to `MAX_OWNED_SEGMENTS = 256` lock-free async-signal-safe slots and supports configurable `max_tracked_segments` up to `MAX_CONFIGURABLE_TRACKED_SEGMENTS = 4096` (`BrokerConfig.max_tracked_segments`, `set_max_tracked_segments`), overflowing beyond `256` into `OVERFLOW_OWNED_SEGMENTS` (`Mutex<Vec<String>>`, reaped via `cleanup_overflow()` outside async-signal context) [^core-broker] [^core-cleanup] [^broker-config].
- On Unix, authenticated UDS attachment fails closed with `AttachError::InsecurePermissions` (`BrokerAuthenticationError` / `BrokerAttachError`) unless the socket parent directory is a non-symlinked UID-matched mode `0700` directory and the socket itself is a non-symlinked UID-matched mode `0600` Unix socket; on Windows, Named Pipe attachment enforces an explicit SDDL owner (`O:{sid}`), a current-user-SID DACL, and constant-time secret verification [^core-attach].
- `SharedCache` stores values up to `856` bytes inline and larger values up to `max_value_bytes` (default `64 KiB` on `shm://` stores) in a contiguous overflow arena (`arena_bytes` default `4 MiB`, ~`6 MiB` total footprint). Both the inline probe table and overflow arena perform TTL-first sweeps that reclaim expired entries (`expirations`) before evicting live entries (`evictions`), selecting live victims by CLOCK reference bit (`CLOCK_REF_BIT`), soonest expiry, and `alloc_seq` while advancing `clock_hand` and recovering dead-owner `arena_lock` ownership on process crash. Overflow reservations pack `(alloc_seq << 32) | byte_off` ABA tickets verified on read with `XxHash3_64` to reject lapped writes. Segment headers carry `SHM_CACHE_MAGIC` (`0x4342_5456`, ABI v2), and `CacheSlotSnapshot::Busy` retries with bounded backoff (`SHM_CACHE_MAX_BUSY_RETRIES = 64`) before returning `false` or `BrokerError::PoolExhausted` [^core-cache] [^core-broker].
<!-- truth: end -->

## Residual Protocol & Recovery Boundaries

- **No Mixed-Version DBRPC Deployment**: [`DBRPCHeader`](../../../../../src/py/vertebra/extensions/broker/dbrpc.py)[^broker-dbrpc] and [`DbRpcHeader`](../../../../../src/rs/vertebra-core/src/dbrpc/mod.rs)[^core-dbrpc] enforce `DBRPC_VERSION == 2` (`23`-byte `<HBQIQ` header, 10-element request array, 12-element response array) and reject v1 frames with `ValueError` / `DbRpcError::UnsupportedVersion`; broker hosts and workers must run matching v2 builds.
- **SQLite-Only DBRPC Named Binds**: Only [`SqliteBrokerBackend`](../../../../../src/rs/vertebra-sqlite/src/broker.rs)[^sqlite-broker] returns `supports_named_params() == true`; [`broker_capsule.rs`](../../../../../src/rs/vertebra-db/src/broker_capsule.rs)[^broker-capsule] rejects `named_params` for PostgreSQL, MySQL, Oracle, MSSQL, DuckDB, Db2, and Sybase, and `DBRPCRequest` rejects setting both `params` and `named_params`.
- **Dialect-Scoped Statement Eviction Without SQL Parsing**: [`ShmStatementCache::invalidate`](../../../../../src/rs/vertebra-core/src/broker/statement_cache.rs)[^core-stmt-cache] and `SyncBrokerTransport.invalidate_statements` evict either all statements (`invalidate_all()`), all entries for one `dialect`, or one exact `(dialect, raw_sql)` entry; Vertebra does not parse SQL tables for automatic schema-triggered eviction.
- **Recovery Accounting & Host Startup Timeout**: [`BrokerHost`](../../../../../src/py/vertebra/extensions/broker/host.py)[^broker-host] fails closed with `BrokerAttachError` if its executor thread does not signal ready within `5.0 s`, matches reclaimed lease sessions at `(slot, g)` or `(slot, g - 1)` for `g + 1` quarantine transitions, increments `_rolled_back_leases` only after a rollback succeeds, and records failed rollbacks in `_rollback_errors`.
- **Statement cache metrics and capacity bounds**: `BrokerMetrics.statement_cache_hits` counts shared-memory hits only, while `statement_cache_l1_hits` (default 0) counts transport-local L1 hits [^broker-config] [^broker-transport]. `BrokerPlugin` zpages exposes `statement_cache_l1_hits` and a combined `statement_cache_hit_ratio`, while `snapshot_metrics` (`DbPoolMetricSample`) keeps `statement_cache_hits` as shared-memory-only. `BrokerConfig.__post_init__` requires `statement_cache_capacity` of at least 1 because named segments in `src/rs/vertebra-core/src/broker/lease/mod.rs` clamp 0 up to 4.
- **Sanitized host error tracebacks**: `BrokerHost` logs sanitized error messages without `__cause__`, `__context__`, or `exc_info` [^broker-host]. It formats stack frames as plain text through `_format_traceback` (`traceback.format_tb`), so log handlers do not receive live traceback frames or local variables.
- **Cancel scope and cached SHM override**: Pinned `trigger_cancel` on PostgreSQL, Oracle, MSSQL, MySQL, Sybase, and DuckDB remains lease-scoped rather than gated on an exact `request_id` [^broker-capsule]. Shared broker pinning tests in `vertebra-test-support` and the MSSQL, MySQL, and Db2 suites send a fresh `request_id` to cancel a pinned `Execute`. For unpinned `DbRpcOp::Cancel`, only PostgreSQL, Oracle, and SQLite match an exact `request_id` (SQLite keys both pool and dedicated operations by `(lease_slot, lease_generation, request_id)`). MSSQL, Sybase, Db2, MySQL, and DuckDB ignore `request_id` and cancel all active queries in the matching scope: unleased queries when `lease_generation` is 0 (regardless of `lease_slot`, without cancelling leased or pinned queries), or the exact `(lease_slot, lease_generation)` when `lease_generation` is greater than 0. DuckDB interrupts matching unpinned queries through `DuckDBInner::interrupt_matching`, and `begin_close_pool` sets all flags and calls `interrupt_all()`. MySQL sends `KILL QUERY` only for tracked active unpinned connection IDs (never idle connections), and `MySQLBrokerDialect` has no `begin_close_pool`. In `GenericBrokerEngine`, `cancel_cursors` runs its scope-wide fallback only when `request_id` is 0, so a missing non-zero `request_id` preserves sibling cursors. `VERTEBRA_SHM_FORCE_EPERM` is cached once per process in `OnceLock<bool>` to avoid environment-variable races on free-threaded Python, so set it before process start.

## Related Context

- Broker design, supervision, and SQLAlchemy pool architecture: [Shared-Memory Connection Broker & Statement Cache](broker-and-shm-leases.md).
- PostgreSQL-specific runtime limits: [PostgreSQL Native Driver Limitations](postgres-limitations.md).
- Driver wheel and GCS secret caveats: [Database Driver Limitations](database-driver-limitations.md).

[^broker-engines]: `src/py/vertebra/extensions/broker/engines.py::BrokerEngineDiscovery` — Native engine capsule module discovery list (`_postgres`, `_mysql`, `_oracle`, `_mssql`, `_duckdb`, `_sqlite`, `_db2`, `_sybase`).
[^broker-host]: `src/py/vertebra/extensions/broker/host.py::BrokerHost` — Owning-thread broker host and multi-URL primary/replica pool opening.
[^broker-config]: `src/py/vertebra/extensions/broker/_config.py::BrokerConfig` — `BrokerConfig` validation for `max_partitions` (`1..=4096`) and `max_tracked_segments` (`>= 1`).
[^broker-transport]: `src/py/vertebra/extensions/broker/transport.py::AsyncBrokerTransport` — Async SHM broker transport and multi-URL route resolution contract.
[^broker-lease]: `src/py/vertebra/extensions/broker/_lease.py::AsyncConnectionLease` — Sync and async broker lease protocols and connection lease wrappers.
[^broker-stream]: `src/py/vertebra/extensions/broker/_stream.py::AsyncBrokerStream` — Sync and async DBRPC broker stream iterators.
[^broker-capsule]: `src/rs/vertebra-db/src/broker_capsule.rs::BrokerEngineCapsule` — Versioned C-ABI vtable (`BROKER_ENGINE_ABI_VERSION = 1`).
[^core-broker]: `src/rs/vertebra-core/src/broker/mod.rs::MAX_POOL_PARTITIONS` — Default SHM lease partition limit (`64`) and configurable bound (`MAX_CONFIGURABLE_PARTITIONS = 4096`).
[^core-cache]: `src/rs/vertebra-core/src/broker/cache/mod.rs::SharedCache` — TTL-aware `SharedCache` overflow arena, CLOCK eviction, and `(alloc_seq << 32) | byte_off` ABA tickets.
[^core-shm]: `src/rs/vertebra-core/src/shm.rs::ShmOwnerHeader` — Cross-platform named SHM owner header, Windows `CreateFileMappingW`/`OpenFileMappingW` mappings, and macOS `31`-byte `PSHMNAMLEN` limit.
[^core-cleanup]: `src/rs/vertebra-core/src/cleanup.rs::MAX_OWNED_SEGMENTS` — Async-signal-safe owned SHM segment limit (`256`) and configurable tracking cap (`MAX_CONFIGURABLE_TRACKED_SEGMENTS = 4096`).
[^core-attach]: `src/rs/vertebra-core/src/broker_attach.rs::AttachError` — Unix UDS `SCM_RIGHTS` and Windows Named Pipe (`\\.\pipe\vtb-attach-*`) permission and secret authentication errors.
[^dbapi-sync]: `src/py/vertebra/db/dbapi/_sync.py::SyncDBAPIConnection` — Standalone sync DB-API connection and dialect transaction routing.
[^dbapi-async]: `src/py/vertebra/db/dbapi/_async.py::AsyncDBAPIConnection` — Standalone async DB-API connection and deferred-begin cursor routing.
[^broker-dbrpc]: `src/py/vertebra/extensions/broker/dbrpc.py::DBRPCRequest` — DBRPC v2 23-byte `<HBQIQ` binary header, ops `1..=11`, mutually exclusive `params`/`named_params`, and PEP 249 error decoding.
[^core-dbrpc]: `src/rs/vertebra-core/src/dbrpc/mod.rs::DbRpcHeader` — Rust DBRPC v2 header codec rejecting non-v2 versions and out-of-range op discriminants.
[^py-broker-registry]: `src/rs/vertebra-py/src/broker/registry.rs::BrokerEngineRegistry` — Zero-copy 32-slot `[Option<Arc<ForeignEngineCapsule>>; 32]` registry keyed by dialect tag.
[^core-stmt-cache]: `src/rs/vertebra-core/src/broker/statement_cache.rs::ShmStatementCache` — Monotonic `seq` ABA fix (`publish_slot_seq` wrapping `0 -> 2`) and selective dialect/SQL invalidation.
[^pg-broker]: `src/rs/vertebra-postgres/src/lib.rs::PostgresBrokerBackend` — PostgreSQL DBRPC v2 row paging (`handle_fetch_chunk` / `has_more`) and savepoint ops.
[^sqlite-broker]: `src/rs/vertebra-sqlite/src/broker.rs::SqliteBrokerBackend` — SQLite DBRPC v2 Arrow SHM batch paging (`handle_fetch_chunk` / `has_more`), savepoints, and SQLite-only `named_params`.
[^duckdb-broker]: `src/rs/vertebra-duckdb/src/broker.rs::DuckDBBrokerBackend` — DuckDB DBRPC v2 pinned `TxJournal` savepoint replay backend.
