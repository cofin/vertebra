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
- id: broker-transport
  resource: repo:src/py/vertebra/extensions/broker/transport.py::AsyncBrokerTransport
  title: Async SHM broker transport contract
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
- id: core-shm
  resource: repo:src/rs/vertebra-core/src/shm.rs::ShmOwnerHeader
  title: Named POSIX SHM owner header and macOS PSHMNAMLEN length limit
- id: core-cleanup
  resource: repo:src/rs/vertebra-core/src/cleanup.rs::MAX_OWNED_SEGMENTS
  title: Async-signal-safe owned SHM segment tracking limit
- id: core-attach
  resource: repo:src/rs/vertebra-core/src/broker_attach.rs::AttachError
  title: Unix UDS SCM_RIGHTS permission and secret authentication errors
- id: dbapi-sync
  resource: repo:src/py/vertebra/db/dbapi/_sync.py::SyncDBAPIConnection
  title: Statement-autocommit enforcement on standalone DB-API connections
---

# Shared-Memory Broker & Cross-Process Limitations

<!-- truth: start -->
- `BrokerEngineDiscovery` loads `broker_engine_capsule()` (`BrokerEngineCapsule`, ABI version `1`) only from `vertebra._postgres`, `vertebra._mysql`, `vertebra._oracle`, `vertebra._mssql`, `vertebra._duckdb`, and `vertebra._sqlite`; `vertebra._bigquery` and `vertebra._spanner` export no native capsule because their Rust clients run over multiplexed HTTP/2 gRPC and REST transports rather than stateful TCP session pools [^broker-engines] [^broker-capsule].
- `AsyncBrokerTransport` exposes strictly asynchronous operations (`stream_dbrpc(...)` returns `AsyncBrokerStream` and blocking SHM calls offload through `SyncPool.default().submit_async(...)`) with no `*_sync` methods; `AsyncConnectionLease.release_sync()` calls `_transport._release_impl(self.lease_id)` synchronously for non-greenlet teardown and raises `LeaseQuarantinedError` on quarantined leases. Drivers, broker pools, and session brokers require typed broker protocol inputs (`LeaseBroker`, `*BrokerTransport`, or `*BrokerLeaseSource`) and reject non-conforming duck-typed brokers with `TypeError` [^broker-transport] [^broker-lease] [^broker-stream].
- Standalone `SyncDBAPIConnection` and `AsyncDBAPIConnection` raise PEP 249 `NotSupportedError` when `autocommit=False` is requested on `bigquery`, `spanner`, or `spangres` configurations because those engines commit per statement or RPC boundary; passing `driver=` transfers ownership so `close()` closes the supplied driver, while `share_pool=True` URL connections leave shared registry drivers open [^dbapi-sync].
- `PostgresBrokerBackend` supports per-`(pool_id, lease_slot)` pinned server transactions, whereas MySQL, Oracle, MSSQL, DuckDB, and SQLite `BrokerEngineCapsule` backends serialize or pool on capsule-owned handles without per-slot pinned server transactions across interleaved workers; multi-worker transactional isolation tests on non-PostgreSQL capsules set `pool_size=1` per partition [^broker-capsule].
- `BrokerAttachServer`, `BrokerAttachClient`, `ShmRegion::open_or_create_named`, `LeaseBroker::open_or_create_named`, and `ShmStatementCache::open_or_create_named` are Unix-only (`#[cfg(unix)]`); UDS `SCM_RIGHTS` attachment returns `AttachError::UnsupportedPlatform` on non-Unix hosts [^core-shm] [^core-attach].
- macOS XNU bounds POSIX `shm_open` names (`PSHMNAMLEN`) to `31` bytes including the leading `/`, constraining named broker segments on Darwin hosts [^core-shm].
- `ShmLeaseTable` caps distinct pool partitions at `MAX_POOL_PARTITIONS = 64`, and async-signal-safe panic/signal segment reaping caps simultaneously tracked owned SHM names per process at `MAX_OWNED_SEGMENTS = 256` [^core-broker] [^core-cleanup].
- Authenticated UDS attachment fails closed with `AttachError::InsecurePermissions` (`BrokerAuthenticationError` / `BrokerAttachError`) unless the socket parent directory is non-symlinked UID-matched mode `0700` and the socket itself is a non-symlinked UID-matched mode `0600` Unix socket [^core-attach].
- `SharedCache` stores values up to `856` bytes inline and larger values up to `max_value_bytes` (default `64 KiB` on `shm://` stores) in a contiguous overflow ring arena (`arena_bytes` default `4 MiB`, ~`6 MiB` total `/dev/shm` footprint). Large overflow entries are evicted FIFO-by-overwrite when the ring wraps regardless of TTL or CLOCK reference bits (holding roughly `arena_bytes / value_size` entries), verified on read with `XxHash3_64` to reject lapped writes. Segment headers carry `SHM_CACHE_MAGIC` (`0x4342_5456`, ABI v2) so attaching across incompatible v1/v2 layouts fails cleanly. When a writer holds an odd seqlock sequence past the initial spin window (`CacheSlotSnapshot::Busy`), `set`, `add`, and `incr` retry with bounded backoff (`SHM_CACHE_MAX_BUSY_RETRIES = 64`) rather than inserting a duplicate key past the busy slot, returning `false` or `BrokerError::PoolExhausted` if the slot stays stuck [^core-broker].
<!-- truth: end -->

## Related Context

- Broker design, supervision, and SQLAlchemy pool architecture: [Shared-Memory Connection Broker & Statement Cache](broker-and-shm-leases.md).
- PostgreSQL-specific runtime limits: [PostgreSQL Native Driver Limitations](postgres-limitations.md).
- Driver wheel and GCS secret caveats: [Database Driver Limitations](database-driver-limitations.md).

[^broker-engines]: `src/py/vertebra/extensions/broker/engines.py::BrokerEngineDiscovery` — Native engine capsule module discovery list.
[^broker-transport]: `src/py/vertebra/extensions/broker/transport.py::AsyncBrokerTransport` — Async SHM broker transport contract.
[^broker-lease]: `src/py/vertebra/extensions/broker/_lease.py::AsyncConnectionLease` — Sync and async broker lease protocols and connection lease wrappers.
[^broker-stream]: `src/py/vertebra/extensions/broker/_stream.py::AsyncBrokerStream` — Sync and async DBRPC broker stream iterators.
[^broker-capsule]: `src/rs/vertebra-db/src/broker_capsule.rs::BrokerEngineCapsule` — Versioned C-ABI vtable (`BROKER_ENGINE_ABI_VERSION = 1`).
[^core-broker]: `src/rs/vertebra-core/src/broker/mod.rs::MAX_POOL_PARTITIONS` — Compile-time SHM lease partition limit (`64`).
[^core-shm]: `src/rs/vertebra-core/src/shm.rs::ShmOwnerHeader` — Named POSIX SHM owner header and macOS `31`-byte `PSHMNAMLEN` limit.
[^core-cleanup]: `src/rs/vertebra-core/src/cleanup.rs::MAX_OWNED_SEGMENTS` — Async-signal-safe owned SHM segment tracking limit (`256`).
[^core-attach]: `src/rs/vertebra-core/src/broker_attach.rs::AttachError` — Unix UDS `SCM_RIGHTS` permission and secret authentication errors.
[^dbapi-sync]: `src/py/vertebra/db/dbapi/_sync.py::SyncDBAPIConnection` — Statement-autocommit enforcement on standalone DB-API connections.
