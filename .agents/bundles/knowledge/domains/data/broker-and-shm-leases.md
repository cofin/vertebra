---
type: Concept
title: "Shared-Memory Connection Broker & Statement Cache"
description: "Cross-process shared-memory connection lease tables, seqlock statement caches, PyO3 broker bindings, and loop-sharded sync thread pools."
status: stable
tags:
  - domains
  - data
  - broker
  - shm
  - ipc
  - database
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:executor
    at: "2027-01-02T02:25:00Z"
    commit: "4ad1d2188"
  - by: agent:executor
    at: "2026-12-20T20:55:00Z"
    commit: "712f80c60"
  - by: agent:flow-executor
    at: "2026-12-17T23:15:00Z"
    commit: cd553e2a4
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-executor
    at: "2026-11-27T21:12:00Z"
    commit: 4f64c6e5
  - by: agent:flow-executor
    at: "2026-11-21T01:18:00Z"
    commit: 06e99fbf
  - by: agent:flow-executor
    at: "2026-11-17T08:15:00Z"
    commit: 5a833832
  - by: agent:flow-archive
    at: "2026-11-15T17:48:00Z"
    commit: 246d7d0e
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
  - by: agent:flow-setup
    at: "2026-11-04T04:33:00Z"
    commit: f741701
sources:
  - id: src-vertebra-core-src-broker-rs
    resource: repo:crates/vertebra-core/src/broker/mod.rs
    title: "Rust broker module root, lease table, and statement cache exports (crates/vertebra-core/src/broker/mod.rs)"
  - id: src-vertebra-core-src-broker-attach-rs
    resource: repo:crates/vertebra-core/src/broker_attach.rs
    title: "Authenticated UDS SCM_RIGHTS and Windows Named Pipe broker attachment"
  - id: src-vertebra-db-src-broker-capsule-rs
    resource: repo:crates/vertebra-db/src/broker_capsule.rs
    title: "Cross-cdylib BrokerEngineCapsule ABI and BrokerPoolBackend contract"
  - id: src-vertebra-db-src-broker-state-rs
    resource: repo:crates/vertebra-db/src/broker_state.rs::GenericBrokerEngine
    title: "GenericBrokerEngine<D: BrokerDialect> shared pinned-slot state machine"
  - id: src-vertebra-duckdb-src-broker-rs
    resource: repo:crates/vertebra-duckdb/src/broker.rs::DuckDBBrokerBackend
    title: "DuckDB broker dialect with chunk_rows-paged select_arrow_ipc"
  - id: src-vertebra-bigquery-src-broker-rs
    resource: repo:crates/vertebra-bigquery/src/broker.rs::BigQueryBrokerBackend
    title: "BigQuery broker dialect and BrokerEngineCapsule (DIALECT_TAG_BIGQUERY = 7)"
  - id: src-vertebra-databricks-src-broker-rs
    resource: repo:crates/vertebra-databricks/src/broker.rs::DatabricksBrokerBackend
    title: "Databricks broker dialect and BrokerEngineCapsule (DIALECT_TAG_DATABRICKS = 13)"
  - id: src-vertebra-db-src-arrow-shm-rs
    resource: repo:crates/vertebra-db/src/arrow_shm.rs::write_batches_to_shm_ipc
    title: "Shared Arrow SHM IPC writer with EPERM in-process fallback"
  - id: src-vertebra-db-src-arrow-slab-ring
    resource: repo:crates/vertebra-db/src/arrow_shm.rs::ArrowSlabRing
    title: "Fixed-memory ArrowSlabRing over SCM_RIGHTS SHM with headroom spill fallback"
  - id: src-vertebra-core-src-dbrpc-endpoint-rs
    resource: repo:crates/vertebra-core/src/dbrpc/endpoint.rs::DbRpcEndpointServer
    title: "Cross-process UDS SCM_RIGHTS DBRPC endpoint with PeerAuthPolicy"
  - id: src-vertebra-py-src-lib-rs
    resource: repo:crates/vertebra-py/src/lib.rs
    title: "Rust implementation module (crates/vertebra-py/src/lib.rs)"
  - id: src-extensions-broker-transport-py
    resource: repo:python/vertebra/extensions/broker/transport.py
    title: "Python implementation module (python/vertebra/extensions/broker/transport.py)"
  - id: src-extensions-broker-config-py
    resource: repo:python/vertebra/extensions/broker/_config.py
    title: "BrokerConfig, BrokerMetrics, PoolMetrics, ChannelMessage, and StatementPlan structs"
  - id: src-extensions-broker-lease-py
    resource: repo:python/vertebra/extensions/broker/_lease.py
    title: "SyncBrokerLeaseSource, AsyncBrokerLeaseSource, SyncConnectionLease, and AsyncConnectionLease"
  - id: src-extensions-broker-stream-py
    resource: repo:python/vertebra/extensions/broker/_stream.py
    title: "SyncBrokerStream and AsyncBrokerStream DBRPC stream iterators"
  - id: src-extensions-broker-host-py
    resource: repo:python/vertebra/extensions/broker/host.py
    title: "Python implementation module (python/vertebra/extensions/broker/host.py)"
  - id: src-extensions-broker-engines-py
    resource: repo:python/vertebra/extensions/broker/engines.py
    title: "Python implementation module (python/vertebra/extensions/broker/engines.py)"
  - id: src-extensions-broker-plugin-py
    resource: repo:python/vertebra/extensions/broker/plugin.py
    title: "Python implementation module (python/vertebra/extensions/broker/plugin.py)"
  - id: src-extensions-sqlalchemy-pool-py
    resource: repo:python/vertebra/extensions/sqlalchemy/pool.py
    title: "Python implementation module (python/vertebra/extensions/sqlalchemy/pool.py)"
  - id: src-extensions-sqlalchemy-async-adapter-py
    resource: repo:python/vertebra/extensions/sqlalchemy/async_adapter.py
    title: "Python implementation module (python/vertebra/extensions/sqlalchemy/async_adapter.py)"
  - id: src-db-dbapi-sync-py
    resource: repo:python/vertebra/db/dbapi/_sync.py
    title: "Python implementation module (python/vertebra/db/dbapi/_sync.py)"
  - id: src-db-registry-py
    resource: repo:python/vertebra/db/registry.py
    title: "Python implementation module (python/vertebra/db/registry.py)"
  - id: src-db-driver-common-py
    resource: repo:python/vertebra/db/driver/_common.py
    title: "Python implementation module (python/vertebra/db/driver/_common.py)"
  - id: src-utils-concurrency-py
    resource: repo:python/vertebra/utils/concurrency/_pool.py
    title: "Python implementation module (python/vertebra/utils/concurrency/_pool.py)"
  - id: src-tests-unit-db-test-registry-py
    resource: repo:tests/unit/db/test_registry.py
    title: "DatabaseRegistry pool_key isolation, provide_driver, and shared SHM broker resolution"
  - id: src-tests-unit-db-driver-test-lease-py
    resource: repo:tests/unit/db/driver/test_lease.py
    title: "Sync and async driver broker lease acquisition, attachment, and release tests"
  - id: src-tests-unit-extensions-broker-test-transport-py
    resource: repo:tests/unit/extensions/broker/test_transport.py
    title: "SHM broker transport, DBRPC stream, and BrokerPlugin tests"
  - id: src-tests-unit-extensions-broker-test-shm-broker-py
    resource: repo:tests/unit/extensions/broker/test_shm_broker.py
    title: "SHM broker co-located cache, channel ring, capsule discovery, and BrokerHost tests"
  - id: src-tests-unit-extensions-broker-test-lease-broker-py
    resource: repo:tests/unit/extensions/broker/test_lease_broker.py
    title: "Native LeaseBroker cross-process reclamation, waiter queue, and session broker tests"
---

# Shared-Memory Connection Broker & Statement Cache

<!-- truth: start -->
- `ShmLeaseTable` co-locates lock-free CAS connection lease slots (`LeaseState::{Free,Leased,Quarantined}`), a seqlock `ShmStatementCache` (256 B `StatementSlot`), and a `ShmChannelSlot` pub/sub ring (`64 x 384 B`) in one shared-memory region.
- Expired or crashed worker leases are reclaimed via monotonic `expiry_ns` deadlines and PID-tagged `reclaim_worker_leases` sweeps into `LeaseState::Quarantined` until explicit server rollback and `dispose_quarantined`.
- `BrokerConfig` (`_config.py`) exposes millisecond fields (`acquire_timeout_ms = 5_000`, `lease_ttl_ms = 30_000`); lease `release()` (`_lease.py`) marks `_released = True` only after native release succeeds, and `AsyncConnectionLease.release_sync()` calls `_transport._release_impl` synchronously for non-greenlet teardown.
- `AsyncBrokerTransport` exposes `AsyncBrokerStream` (`_stream.py`) from `stream_dbrpc(...)`, has no `*_sync` methods, coordinates contended `acquire()` via per-event-loop FIFO waiter deques with direct local handoff and a single `LeaseBroker.wait_for_wake_async()` watcher (using `SyncPool.default()` only for DBRPC/reclaim), and pairs with `BrokerHost` disposal-error tracking and `BrokerEngineDiscovery`.
- Named broker segments and authenticated attachment work on both Unix (POSIX `shm_open`/UDS `SCM_RIGHTS` with opt-in `PeerAuthPolicy::{SameUid, AllowGid, AllowUids}` defaulting to strict `SameUid` `0o700`/`0o600`) and Windows (`CreateFileMappingW`/`Local\...` and current-user-SID Named Pipes `\\.\pipe\vtb-attach-*` with `DuplicateHandle`, returning `UnsupportedPlatform` for Unix-only `AllowGid`/`AllowUids`), falling back to `ShmRegion::create_in_process` when `shm_open` fails with `EPERM`/`EACCES` [^src-vertebra-core-src-broker-attach-rs][^src-vertebra-db-src-arrow-shm-rs].
- Fixed-memory `ArrowSlabRing` (`ArrowSlabProducer` / `ArrowSlabConsumer`) streams multi-hundred-MiB Arrow IPC datasets over `SCM_RIGHTS` FDs backed by `ShmRegion::create_anonymous_or_spill` (`memfd`/`shm_open` with automatic unlinked `/tmp/vtb-slab-*` spill under constrained `/dev/shm`), and `DbRpcEndpointServer` / `DbRpcEndpointClient` stream DBRPC commands and 24-byte `DbRpcStreamFrameHeader` Arrow frames between separate OS processes over UDS + `SCM_RIGHTS` SPSC rings [^src-vertebra-db-src-arrow-slab-ring][^src-vertebra-core-src-dbrpc-endpoint-rs].
- All 10 `BrokerEngineCapsule` backends (Cargo `[lib]` names `_postgres`, `_mysql`, `_oracle`, `_mssql`, `_duckdb`, `_sqlite`, `_db2`, `_sybase`, `_bigquery`, and `_databricks`, exporting Python modules `vertebra.db.adapters.<engine>._native`) share `GenericBrokerEngine<D: BrokerDialect>`: the 8 transactional SQL backends support per-`(pool_id, lease_slot)` pinned transactions with `lease_generation` fencing, whereas BigQuery (`7`) and Databricks (`13`) are stateless OLAP engines that reject explicit transactions and savepoints with `NotSupportedError`, and DuckDB (`6`), BigQuery (`7`), and Databricks (`13`) implement `chunk_rows`-paged `select_arrow_ipc`; `DIALECT_TAG_DATABRICKS = 13` and `DIALECT_TAG_MONGODB = 14` are centralized in `vertebra-core::broker`, while Spanner, MongoDB, Redis, and Valkey export no capsule [^src-vertebra-db-src-broker-capsule-rs][^src-vertebra-db-src-broker-state-rs][^src-vertebra-duckdb-src-broker-rs][^src-vertebra-bigquery-src-broker-rs][^src-vertebra-databricks-src-broker-rs].
- Arrow-emitting DB crates serialize batches through `arrow_shm::write_batches_to_shm_ipc` with `ShmRegion::create_in_process` fallback on `EPERM`; `AsyncBrokerTransport` maintains an epoch-checked L1 process-local statement cache, PostgreSQL exposes native `fetch_structs` (`return_raw_on_mismatch`), drivers keep `propagate_trace=True` with a fast idle check when no trace context is active, and Oracle/Cloud SQL/AlloyDB/AWS SigV4 dialers cache persistent sessions and TLS/credential state.
- Network database pools take one broker lease at connection checkout and return it at release (never per query or statement); embedded engines (SQLite, DuckDB) take no lease. A Rust guard owns the lease and returns it on drop.
<!-- truth: end -->

Vertebra coordinates cross-process database connection leases, statement caching, and pub/sub notifications via [`crates/vertebra-core/src/broker/mod.rs`](../../../../../crates/vertebra-core/src/broker/mod.rs)[^src-vertebra-core-src-broker-rs] and [`python/vertebra/extensions/broker/transport.py`](../../../../../python/vertebra/extensions/broker/transport.py)[^src-extensions-broker-transport-py].

## 1. Rust SHM Lease Table (`broker/lease.rs`)

[`ShmLeaseTable`](../../../../../crates/vertebra-core/src/broker/lease/mod.rs) packs all broker structures into one fixed-size shared-memory segment (`VERTEBRA_BROKER_SHM_FD` / `VERTEBRA_BROKER_SHM_SIZE` on Unix; `CreateFileMappingW`/`Local\...` handle on Windows):

- **Co-Located Layout**: `ShmLeaseHeader`, `LeaseSlot` array (64 B each), up to `MAX_POOL_PARTITIONS = 64` `ShmPartitionEntry` slots (64 B each, resolved via `lookup_partition`), `ShmChannelSlot` ring (64 x 384 B), and `ShmStatementCache` (256 B slots). All slot structs are cache-line aligned to prevent false sharing. `LeaseBroker.statement_cache()` returns a handle bound to the same segment.
- **Slot State Machine, Single-Waiter Wake & Async Wait**: Each `LeaseSlot` tracks atomic `state_and_pid` (`Free`, `Leased`, `Quarantined`, plus transient claiming/reclaiming states), `generation`, `acquired_ns`, `expiry_ns`, and `bind_key_hash`. Single-slot `release()` and `dispose_quarantined()` call `wake_one_waiter_seqcst()` (`wake_one()` when `partition_count <= 1`, falling back to `wake_all()` when `partition_count > 1`, paired with `Ordering::Release` on `register_partition`), while multi-slot `reap_expired()` and `reclaim_worker()` call `wake_all()`. `ShmLeaseTable::{wake_seq, partition_count, record_timeout, wait_for_wake}` preserve Dekker `SeqCst` waiter ordering and bridge to Python via `LeaseBroker::{wake_seq, partition_count, record_timeout, wait_for_wake_async}` over Tokio `spawn_blocking` and `TaskAwaitable`.
- **Crash Reclamation & Quarantine**: On worker exit or `expiry_ns` expiration, `reclaim_worker_leases(pid)` moves slots into `LeaseState::Quarantined` and returns `ReclaimedLease` records. `BrokerHost.on_worker_exit(pid)` runs server `ROLLBACK` cleanup and calls `dispose_quarantined` to restore capacity (unpartitioned `reclaim_worker` / `reap_expired` reset directly to `Free`).
- **Cross-Process Channel Ring**: `publish_channel` and `drain_channel` pass messages across workers via atomic `CHAN_SLOT_FREE` -> `WRITING` -> `READY` transitions.

## 2. Shared Statement Cache (`ShmStatementCache`)

[`ShmStatementCache`](../../../../../crates/vertebra-core/src/broker/statement_cache.rs) shares compiled SQL plans across workers:

- **Deterministic Key Hashing**: Hashes SQL text and partition keys with unseeded XXH3-64 (`stable_hash64`) plus a `u16` dialect tag (`DIALECT_TAG_*`).
- **Seqlock Storage & Eviction**: Four-way set-associative 256 B `StatementSlot` entries store up to 224 B of compiled SQL, parameter counts, and MsgPack parameter plans under an optimistic seqlock, using clock eviction (`CLOCK_REF_BIT`) over a power-of-two capacity.

## 3. Python Broker Layer (`vertebra.extensions.broker`)

Key modules: [`transport.py`](../../../../../python/vertebra/extensions/broker/transport.py), [`_config.py`](../../../../../python/vertebra/extensions/broker/_config.py)[^src-extensions-broker-config-py], [`_lease.py`](../../../../../python/vertebra/extensions/broker/_lease.py)[^src-extensions-broker-lease-py], [`_stream.py`](../../../../../python/vertebra/extensions/broker/_stream.py)[^src-extensions-broker-stream-py], [`host.py`](../../../../../python/vertebra/extensions/broker/host.py)[^src-extensions-broker-host-py], [`engines.py`](../../../../../python/vertebra/extensions/broker/engines.py)[^src-extensions-broker-engines-py], and [`plugin.py`](../../../../../python/vertebra/extensions/broker/plugin.py)[^src-extensions-broker-plugin-py].

- **Config & Lease Teardown**: [`BrokerConfig`](../../../../../python/vertebra/extensions/broker/_config.py) defines `lease_ttl_ms` (30,000) and `acquire_timeout_ms` (5,000), alongside `BrokerMetrics`, `PoolMetrics`, `ChannelMessage`, and `StatementPlan`. [`SyncConnectionLease.release()` and `AsyncConnectionLease.release()`](../../../../../python/vertebra/extensions/broker/_lease.py) set `_released = True` only after native release succeeds; `AsyncConnectionLease.release_sync()` calls `_transport._release_impl` synchronously for non-greenlet teardown and raises `LeaseQuarantinedError` if the lease is quarantined. All config, lease, and stream types are re-exported by `transport.py`.
- **SHM Transports, Cross-UID Attachment & DBRPC Endpoints**: `SyncBrokerTransport` and `AsyncBrokerTransport` attach to `LeaseBroker` via named SHM (`ShmOwnerHeader`, falling back to `ShmRegion::create_in_process` on `EPERM`/`EACCES`), UDS `SCM_RIGHTS` on Unix, or current-user-SID Named Pipes (`\\.\pipe\vtb-attach-*`) with `DuplicateHandle` and `BrokerAttachClient.close_handle` on Windows (`BrokerAttachClient` / `BrokerAttachServer`)[^src-vertebra-core-src-broker-attach-rs]. On Unix, `BrokerAttachServer::bind_with_policy` and `BrokerAttachClient::attach_with_policy` accept opt-in `PeerAuthPolicy`: `SameUid` (default, `0o700`/`0o600`), `AllowGid(gid)` (`0o750`/`0o660`, matching peer primary effective GID via `SO_PEERCRED`/`getpeereid`), and `AllowUids(uids)` (non-group/world-writable parent directory, `SO_PEERCRED`/`getpeereid` UID allowlist checked before constant-time secret verification); `DbRpcEndpointServer` and `DbRpcEndpointClient` reuse this exact peer-auth layer to hand off per-session `(cmd_ring, stream_ring)` `SpscRing` FDs over `SCM_RIGHTS` for cross-process Arrow frame streaming[^src-vertebra-core-src-dbrpc-endpoint-rs]. Fixed-memory `ArrowSlabRing` (`ArrowSlabProducer` / `ArrowSlabConsumer`) streams bounded Arrow IPC batches over `ShmRegion::create_anonymous_or_spill` with automatic unlinked file-backed spill when `/dev/shm` headroom is constrained[^src-vertebra-db-src-arrow-slab-ring]. Both Python transports maintain an L1 process-local statement cache in front of `ShmStatementCache` and perform single-lock checkout on hot paths. `AsyncBrokerTransport` caches `_DEFAULT_BIND_KEY_HASH`, skips partition locks when `partition_count() == 0`, queues contended `acquire()` callers in per-event-loop FIFO `_PartitionWaitQueue` deques (`WeakKeyDictionary` with no strong loop reference in values) woken directly on local `_release_impl` / `_dispose_quarantined_impl` (`_on_slot_freed` skipping closed loops) or by a single background `_watch_broker_wakes` task (spawned outside `_waiter_lock` for `eager_task_factory` safety with `watcher_seq`-bounded `local_wakes` accounting), records async timeouts via `record_timeout()`, falls back to `SyncPool.default()` only for DBRPC/reclaim, and returns [`AsyncBrokerStream`](../../../../../python/vertebra/extensions/broker/_stream.py) from `stream_dbrpc(...)` (`DataError` on malformed frames).
- **Host Supervision, Engine Discovery & Shared Arrow SHM**: `BrokerHost` (a library class; `vtb run` creates the worker broker itself) manages server pools and `BrokerEngineCapsule` (ABI v1) vtables discovered via `BrokerEngineDiscovery.register_installed()` across `_postgres`, `_mysql`, `_oracle`, `_mssql`, `_duckdb`, `_sqlite`, `_db2`, `_sybase`, `_bigquery` (`DIALECT_TAG_BIGQUERY = 7`), and `_databricks` (`DIALECT_TAG_DATABRICKS = 13`), with `BaseBrokerTransport._SUPPORTED_BROKER_DIALECT_TAGS` allowing tags `{1, 2, 3, 4, 5, 6, 7, 13, 15, 16}` and `_DIALECT_TAGS` reserving `databricks = 13` and `mongodb = 14`[^src-vertebra-db-src-broker-capsule-rs][^src-vertebra-duckdb-src-broker-rs][^src-vertebra-bigquery-src-broker-rs][^src-vertebra-databricks-src-broker-rs]. All 10 capsules instantiate [`GenericBrokerEngine<D: BrokerDialect>`](../../../../../crates/vertebra-db/src/broker_state.rs)[^src-vertebra-db-src-broker-state-rs]: the 8 transactional SQL backends support per-`(pool_id, lease_slot)` pinned server transactions with `lease_generation` fencing, unleased autocommit isolation, stale-generation eviction, per-slot `Cancel` isolation, and crash-rollback cleanup on `close_pool` and worker exit; BigQuery (`7`) and Databricks (`13`) operate as stateless OLAP backends rejecting explicit transactions and savepoints with `NotSupportedError` (with pool-wide active statement cancellation on Databricks); and `DuckDBBrokerDialect`, `BigQueryBrokerDialect`, and `DatabricksBrokerDialect` override `BrokerDialect::select_arrow_ipc` for `chunk_rows`-paged Arrow IPC streaming (while SQLite emits `BrokerExecOutcome::Arrow` directly and the remaining OLTP engines use row/SHM execution); Spanner, MongoDB, Redis, and Valkey export no `BrokerEngineCapsule`. All 12 Arrow-emitting crates write IPC streams via [`arrow_shm::write_batches_to_shm_ipc`](../../../../../crates/vertebra-db/src/arrow_shm.rs)[^src-vertebra-db-src-arrow-shm-rs] with `ShmRegion::create_in_process` `EPERM` fallback. Disposal failures during `_recover_single_lease` increment `ShutdownReport.disposal_errors`, record `last_disposal_error`, and fire `on_disposal_error` callbacks.
- **DB-API, SQLAlchemy & Diagnostics**: Standalone PEP 249 wrappers ([`dbapi/_sync.py`](../../../../../python/vertebra/db/dbapi/_sync.py)[^src-db-dbapi-sync-py]) run without SQLAlchemy; passing `driver=` transfers ownership so `close()` closes the supplied driver, while URL/config connections with `share_pool=True` preserve shared registry drivers. `AsyncSQLAlchemyDBAPI` ([`async_adapter.py`](../../../../../python/vertebra/extensions/sqlalchemy/async_adapter.py)[^src-extensions-sqlalchemy-async-adapter-py]) pairs with `SyncBrokerPool` / `AsyncBrokerPool` ([`pool.py`](../../../../../python/vertebra/extensions/sqlalchemy/pool.py)[^src-extensions-sqlalchemy-pool-py]), requiring typed broker protocol inputs (`TypeError` otherwise) and quarantining leases on pool-return errors (`LeaseQuarantinedError`). `BrokerPlugin` wires DI, `/brokerz` ZPages, and OpenTelemetry `DbPoolMetricSample` counters (see [SHM Broker Limitations](shm-broker-limitations.md)).

## 4. Driver Lease Contract, Registry & Sync Pools

- **Checkout-Scoped Driver Leases**: [`CommonDriverMixin`](../../../../../python/vertebra/db/driver/_common.py)[^src-db-driver-common-py] classifies broker inputs against `LeaseBroker`, `SyncBrokerTransport`, `AsyncBrokerTransport`, `SyncBrokerLeaseSource`, or `AsyncBrokerLeaseSource` (rejecting non-conforming brokers with `TypeError` at construction), acquires one broker lease at connection checkout (`_attach_checkout_lease`) for network adapters (`postgres`, `mysql`, `mssql`, `oracle`), and returns it on release via a Rust drop guard. Single-client drivers hold their lease while open; embedded SQLite and DuckDB take no lease.
- **Shared Pool Registry & Dialer Caching**: [`DatabaseRegistry`](../../../../../python/vertebra/db/registry.py)[^src-db-registry-py] deduplicates pools by `BaseDatabaseConfig.pool_key()` (`None` isolates `:memory:` SQLite/DuckDB) using a `WeakKeyDictionary` event-loop map. `DatabaseRegistry.default()`, `default_broker()`, and `provide_driver()` let Django, Litestar/SQLSpec, SQLAlchemy `+vertebra`, and native apps share the same underlying pools, persistent Oracle and Cloud SQL/AlloyDB/AWS SigV4 dialers (caching `SSLContext` and credentials), and SHM `LeaseBroker` unless `share_pool=False`. Native PostgreSQL clients and pools accept `return_raw_on_mismatch=True` on `fetch_structs` to return raw rows and column names on mismatch, and PostgreSQL driver `select(schema_type=T)` calls it internally for direct hydration. Drivers keep `propagate_trace=True` by default and skip SQL annotation when `TraceContext.current()` is `None`.
- **Thread Pools & Loop-Sharded Resources**: [`SyncPool`](../../../../../python/vertebra/utils/concurrency/_pool.py)[^src-utils-concurrency-py] runs a `ThreadPoolExecutor` (`cpu_count * 2` default), propagates `contextvars`, recreates after `fork`, and coalesces `submit_async` completions per event loop via `_AsyncCompletionQueue`. `SyncLoopShardedResource[T]` / `AsyncLoopShardedResource[T]` shard non-thread-safe primitives per event-loop thread.

Provenance sources: [^src-vertebra-py-src-lib-rs], [^src-tests-unit-db-test-registry-py], [^src-tests-unit-db-driver-test-lease-py], [^src-tests-unit-extensions-broker-test-transport-py], [^src-tests-unit-extensions-broker-test-shm-broker-py], [^src-tests-unit-extensions-broker-test-lease-broker-py].

[^src-vertebra-core-src-broker-rs]: `crates/vertebra-core/src/broker/mod.rs` — Rust broker module root, lease table, and statement cache exports (crates/vertebra-core/src/broker/mod.rs).
[^src-vertebra-core-src-broker-attach-rs]: `crates/vertebra-core/src/broker_attach.rs` — Authenticated UDS `SCM_RIGHTS` and Windows Named Pipe (`\\.\pipe\vtb-attach-*`) broker attachment.
[^src-vertebra-db-src-broker-capsule-rs]: `crates/vertebra-db/src/broker_capsule.rs` — Cross-cdylib `BrokerEngineCapsule` ABI and `BrokerPoolBackend` contract.
[^src-vertebra-db-src-broker-state-rs]: `crates/vertebra-db/src/broker_state.rs::GenericBrokerEngine` — `GenericBrokerEngine<D: BrokerDialect>` shared pinned-slot state machine.
[^src-vertebra-duckdb-src-broker-rs]: `crates/vertebra-duckdb/src/broker.rs::DuckDBBrokerBackend` — DuckDB broker dialect with `chunk_rows`-paged `select_arrow_ipc`.
[^src-vertebra-bigquery-src-broker-rs]: `crates/vertebra-bigquery/src/broker.rs::BigQueryBrokerBackend` — BigQuery broker dialect and `BrokerEngineCapsule` (`DIALECT_TAG_BIGQUERY = 7`).
[^src-vertebra-databricks-src-broker-rs]: `crates/vertebra-databricks/src/broker.rs::DatabricksBrokerBackend` — Databricks broker dialect and `BrokerEngineCapsule` (`DIALECT_TAG_DATABRICKS = 13`).
[^src-vertebra-db-src-arrow-shm-rs]: `crates/vertebra-db/src/arrow_shm.rs::write_batches_to_shm_ipc` — Shared Arrow SHM IPC writer with `EPERM` in-process fallback.
[^src-vertebra-db-src-arrow-slab-ring]: `crates/vertebra-db/src/arrow_shm.rs::ArrowSlabRing` — Fixed-memory `ArrowSlabRing` over `SCM_RIGHTS` SHM with headroom spill fallback.
[^src-vertebra-core-src-dbrpc-endpoint-rs]: `crates/vertebra-core/src/dbrpc/endpoint.rs::DbRpcEndpointServer` — Cross-process UDS `SCM_RIGHTS` DBRPC endpoint with `PeerAuthPolicy`.
[^src-vertebra-py-src-lib-rs]: `crates/vertebra-py/src/lib.rs` — Rust implementation module (crates/vertebra-py/src/lib.rs).
[^src-extensions-broker-transport-py]: `python/vertebra/extensions/broker/transport.py` — Python implementation module (python/vertebra/extensions/broker/transport.py).
[^src-extensions-broker-config-py]: `python/vertebra/extensions/broker/_config.py` — `BrokerConfig`, `BrokerMetrics`, `PoolMetrics`, `ChannelMessage`, and `StatementPlan` structs.
[^src-extensions-broker-lease-py]: `python/vertebra/extensions/broker/_lease.py` — `SyncBrokerLeaseSource`, `AsyncBrokerLeaseSource`, `SyncConnectionLease`, and `AsyncConnectionLease`.
[^src-extensions-broker-stream-py]: `python/vertebra/extensions/broker/_stream.py` — `SyncBrokerStream` and `AsyncBrokerStream` DBRPC stream iterators.
[^src-extensions-broker-host-py]: `python/vertebra/extensions/broker/host.py` — Python implementation module (python/vertebra/extensions/broker/host.py).
[^src-extensions-broker-engines-py]: `python/vertebra/extensions/broker/engines.py` — Python implementation module (python/vertebra/extensions/broker/engines.py).
[^src-extensions-broker-plugin-py]: `python/vertebra/extensions/broker/plugin.py` — Python implementation module (python/vertebra/extensions/broker/plugin.py).
[^src-extensions-sqlalchemy-pool-py]: `python/vertebra/extensions/sqlalchemy/pool.py` — Python implementation module (python/vertebra/extensions/sqlalchemy/pool.py).
[^src-extensions-sqlalchemy-async-adapter-py]: `python/vertebra/extensions/sqlalchemy/async_adapter.py` — Python implementation module (python/vertebra/extensions/sqlalchemy/async_adapter.py).
[^src-db-dbapi-sync-py]: `python/vertebra/db/dbapi/_sync.py` — Python implementation module (python/vertebra/db/dbapi/_sync.py).
[^src-db-registry-py]: `python/vertebra/db/registry.py` — Python implementation module (python/vertebra/db/registry.py).
[^src-db-driver-common-py]: `python/vertebra/db/driver/_common.py` — Python implementation module (python/vertebra/db/driver/_common.py).
[^src-utils-concurrency-py]: `python/vertebra/utils/concurrency/_pool.py` — Python implementation module (python/vertebra/utils/concurrency/_pool.py).
[^src-tests-unit-db-test-registry-py]: `tests/unit/db/test_registry.py` — `DatabaseRegistry` `pool_key` isolation, `provide_driver`, and shared SHM broker resolution.
[^src-tests-unit-db-driver-test-lease-py]: `tests/unit/db/driver/test_lease.py` — Sync and async driver broker lease acquisition, attachment, and release tests.
[^src-tests-unit-extensions-broker-test-transport-py]: `tests/unit/extensions/broker/test_transport.py` — SHM broker transport, DBRPC stream, and `BrokerPlugin` tests.
[^src-tests-unit-extensions-broker-test-shm-broker-py]: `tests/unit/extensions/broker/test_shm_broker.py` — SHM broker co-located cache, channel ring, capsule discovery, and `BrokerHost` tests.
[^src-tests-unit-extensions-broker-test-lease-broker-py]: `tests/unit/extensions/broker/test_lease_broker.py` — Native `LeaseBroker` cross-process reclamation, waiter queue, and session broker tests.
