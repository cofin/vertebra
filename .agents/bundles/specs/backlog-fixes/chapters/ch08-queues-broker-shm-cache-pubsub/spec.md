---
type: Spec
flow_id: backlog-fixes
parent_flow: backlog-fixes
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Queues, Broker, SHM Cache, and Pub/Sub"
description: "Resolve backlog issues #475, #488-#499, #511, #512, and #549 across queue stores/backends, SharedQueue spill, SHM broker capsules/partitions/DBRPC/routing, SHM cache invalidation, cache codec types, and SHM pub/sub."
status: draft
state: completed
planning_status: complete
depends_on_chapters:
  - ch05-duckdb-sqlite-bigquery-spanner-databricks
  - ch06-mssql-db2-sybase-mongodb-datafusion
  - ch07-redis-valkey-cloud-tls-driver-api
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: ch08-queues-broker-shm-cache-pubsub
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
last_reviewed_commit: e6d18d3b0
created_at: "2026-12-15T22:30:00Z"
tags:
  - queues
  - broker
  - shm
  - cache
  - pubsub
sources:
  - id: root-spec
    resource: "repo:.agents/bundles/specs/backlog-fixes/spec.md"
    title: "Backlog Fixes Stacked PR Suite Root Specification"
  - id: queues-base
    resource: "repo:src/py/vertebra/framework/queues/base.py::TaskEnvelope"
    title: "Queue backend protocol, TaskEnvelope, TaskRecord, and settings"
  - id: sql-queue-base
    resource: "repo:src/py/vertebra/db/driver/sql_queue.py::BaseSyncSqlQueueStore"
    title: "Shared SQL queue store base classes and row mapping"
  - id: resp-queue-base
    resource: "repo:src/py/vertebra/db/driver/resp_queue.py::RESPQueueStoreBase"
    title: "Shared RESP3 Lua-script queue store base"
  - id: queue-ring
    resource: "repo:src/rs/vertebra-py/src/queue_ring.rs::SharedQueue"
    title: "PyO3 SharedQueue SHM ring and record store"
  - id: broker-engines
    resource: "repo:src/py/vertebra/extensions/broker/engines.py::BrokerEngineDiscovery"
    title: "Native broker engine capsule discovery"
  - id: broker-transport
    resource: "repo:src/py/vertebra/extensions/broker/transport.py::AsyncBrokerTransport"
    title: "SHM broker transport, statement cache, and lease tracking"
  - id: broker-host
    resource: "repo:src/py/vertebra/extensions/broker/host.py::BrokerHost"
    title: "Broker host supervision and engine pool lifecycle"
  - id: rust-broker-core
    resource: "repo:src/rs/vertebra-core/src/broker/mod.rs::ShmLeaseHeader"
    title: "Rust SHM lease table layout and partition limits"
  - id: cache-sync
    resource: "repo:src/py/vertebra/cache/_sync.py::SyncCacheStore"
    title: "Synchronous L1/L2 cache store"
  - id: alchemy-cache
    resource: "repo:src/py/vertebra/extensions/alchemy/cache.py::_encode_msgpack_column_value"
    title: "Advanced Alchemy cache MessagePack Ext encoder"
  - id: rust-ipc
    resource: "repo:src/rs/vertebra-core/src/ipc.rs::encode_pubsub_message"
    title: "Pub/sub wire framing and MAX_PUBSUB_MESSAGE_BYTES"
  - id: http-pubsub
    resource: "repo:src/rs/vertebra-http/src/pubsub.rs::PubSubBroker"
    title: "Rust HTTP pub/sub broker and SHM channel forwarder"
---

# Chapter 08: Queues, Broker, SHM Cache, and Pub/Sub

<!-- truth: start -->
- Resolves issues `#475`, `#488`, `#489`, `#490`, `#491`, `#492`, `#493`, `#494`, `#495`, `#496`, `#497`, `#498`, `#499`, `#511`, `#512`, and `#549` in one stacked PR after `ch05`, `ch06`, and `ch07`, leaving shared `AGENTS.md`, `CHANGELOG.md`, and `.agents/bundles/knowledge/**` updates to `ch12`[^root-spec].
- Splits `src/py/tests/unit/framework/_queue_doubles.py` into focused RESP and store double modules (`#512`), persists JSON-serializable job `metadata` across every queue store and backend (`#488`), and wires cooperative `request_cancel` plus `QueueHeartbeatResult` cancel reporting across SQL, RESP, memory, and SHM stores (`#489`)[^queues-base][^sql-queue-base][^resp-queue-base].
- Adds native `Sync*QueueStore`/`Async*QueueStore` and `QueueBackend` implementations plus URL factory registrations for MySQL/MariaDB (`#475`), SQL Server (`#490`), DuckDB (`#491`), and MongoDB (`#492`), supports synchronous `enqueue()` on async-only backends (`#493`), and exposes configurable `SharedQueue` `capacity`, `slot_bytes`, and large-payload overflow spill (`#494`)[^queues-base][^queue-ring].
- Loads `vertebra._db2` (`DIALECT_TAG_DB2 = 15`) and `vertebra._sybase` (`DIALECT_TAG_SYBASE = 16`) capsules (`#495`), hardens DBRPC `lease_slot`/`lease_generation` validation, `DBRPCOp.CLOSE` emission, unknown dialect rejection, `BrokerPlugin` state keys/shutdown/unlink, transport `close()`, and `reclaim_worker` counters (`#549`)[^broker-engines][^broker-transport].
- Makes broker pool partition capacity and tracked SHM segment limits configurable across `vertebra-core`, PyO3 `LeaseBroker`, and `BrokerConfig` (`#496`), and adds primary plus named read-replica multi-URL routing in `BrokerHost` and `DatabaseRegistry` (`#499`)[^rust-broker-core][^broker-host].
- Subscribes `SyncCacheStore` and `AsyncCacheStore` L1 caches to `SharedCache.drain_invalidations` (`#497`), adds MessagePack ext-type round-trips for `set`, `frozenset`, `Path`, and `Enum` in `extensions/alchemy/cache.py` (`#511`), and supports SHM `pubsub_publish` payloads above `256` bytes via overflow SHM regions while preserving the inline fast path (`#498`)[^cache-sync][^alchemy-cache][^rust-ipc][^http-pubsub].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Scope & Issue Mapping

This chapter delivers 16 backlog issues across distributed queues, the shared-memory database broker, cache stores/codecs, and cross-process SHM pub/sub[^root-spec]:

- **`#512` (`ch08:t01`)**: Split `src/py/tests/unit/framework/_queue_doubles.py` (`1,094` lines) into focused RESP and store double modules while preserving re-exports for existing callers.
- **`#488` (`ch08:t02`–`ch08:t05`, `ch08:t10`)**: Add `metadata` on `TaskEnvelope`/`TaskRecord`[^queues-base], decode/merge JSON `metadata` alongside `QueueExtraColumn` in `sql_queue.py`[^sql-queue-base], serialize `metadata` in `RESPQueueStoreBase`[^resp-queue-base], and persist `metadata` across SQLite, PostgreSQL, Oracle, Spanner, memory, RESP stream, and SHM queue backends.
- **`#489` (`ch08:t06`–`ch08:t10`)**: Implement `request_cancel` and `renew_claims -> QueueHeartbeatResult` across PostgreSQL, Oracle (enabled by default), Spanner, RESP, memory, and SHM stores/backends, return `QueueHeartbeatResult` from SQL backend `heartbeat()`, and teach `WorkerRunner` to prefer `renew_claims` over raw integer `heartbeat`.
- **`#475`, `#490`, `#491`, `#492` (`ch08:t11`–`ch08:t18`)**: Add native sync/async queue stores and `QueueBackend` classes plus `build_backend` URL registration for MySQL/MariaDB (`FOR UPDATE SKIP LOCKED`), SQL Server (`UPDLOCK, READPAST, ROWLOCK`), DuckDB, and MongoDB (`findOneAndUpdate`).
- **`#493` (`ch08:t19`)**: Make sync `enqueue()` work cleanly on async-only queue backends and `SharedQueueBackend` without deadlocking when an event loop runs on another thread.
- **`#494` (`ch08:t20`–`ch08:t21`)**: Make `SharedQueue` `capacity`/`slot_bytes` configurable on `QueueBackendSettings` (alongside the new `QueueBackendSettings.kind` literals) and `SharedQueueBackend`[^queue-ring], and spill task payloads exceeding `slot_bytes` transparently.
- **`#495` (`ch08:t22`)**: Register `vertebra._db2` and `vertebra._sybase` in `BrokerEngineDiscovery.ENGINE_MODULES`[^broker-engines] and add `"db2": 15`, `"sybase": 16`, `"ase": 16` in `_DIALECT_TAGS`[^broker-transport].
- **`#549` (`ch08:t23`–`ch08:t24`)**: Verify `lease_slot` and `lease_generation` in `decode_dbrpc_request`, send `DBRPCOp.CLOSE` on stream `close()`/`aclose()`, reject unknown dialects instead of colliding on tag `0`, implement `SyncBrokerTransport.close()`/`AsyncBrokerTransport.close()`, honor `config.state_key` and shutdown/unlink hooks in `BrokerPlugin`, and update `_pool_counters`/`_pinned_sessions` in `reclaim_worker`[^broker-transport].
- **`#496` (`ch08:t25`–`ch08:t27`)**: Make pool partition limits (`MAX_POOL_PARTITIONS` default `64`) and tracked SHM segment limits (`MAX_OWNED_SEGMENTS` default `256`) configurable across `vertebra-core`, PyO3 `LeaseBroker`, and `BrokerConfig`[^rust-broker-core].
- **`#499` (`ch08:t28`)**: Support primary plus named read-replica pool URLs and lease routing hints across `BrokerHost`[^broker-host], `DatabaseRegistry`, and `_BaseBrokerTransport`.
- **`#497` (`ch08:t29`)**: Wire `SyncCacheStore` and `AsyncCacheStore` L1 tiers to attach `LeaseBroker` and drain `SharedCache.drain_invalidations()` so writes, deletes, prefix invalidations, and clears evict sibling L1 caches[^cache-sync].
- **`#511` (`ch08:t30`)**: Extend `_encode_msgpack_column_value`/`_decode_msgpack_ext` in `extensions/alchemy/cache.py` for `set`, `frozenset`, `Path`, and `Enum`[^alchemy-cache].
- **`#498` (`ch08:t31`–`ch08:t32`)**: Support SHM `pubsub_publish` payloads above `256` bytes up to `MAX_PUBSUB_MESSAGE_BYTES` via one-shot `ShmRegion::create_overflow_region` pointer frames while preserving the `<= 256`-byte zero-allocation inline path[^rust-ipc][^http-pubsub].

### 1.2 Coordination & File Ownership

- Tasks touching shared files (`base.py`, `sql_queue.py`, `resp_queue.py`, `backends/{sql,memory,resp,core}.py`, `service/enqueue.py`, `extensions/broker/transport.py`, `src/rs/vertebra-py/src/broker.rs`, `_vertebra.pyi`) are chained strictly sequentially via `depends_on` so no two ready tasks ever edit the same source or test file.
- `ch08` executes after `ch05`–`ch07` and before `ch09` (`extensions/sqlspec/`), `ch10` (`framework/` & `storage/`), and `ch12` (shared docs and wheel split).

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`C8.R1`..`C8.R16`)

- **`C8.R1` (`#512` -> `ch08:t01`)**: Split `_queue_doubles.py` into `_queue_resp_doubles.py` (`FakeRedisStreamClient`, `InMemoryAsyncNotificationSource`, `InMemoryRESPQueueStoreDriver`, `InMemoryAsyncRESPQueueStoreDriver`) and `_queue_store_doubles.py` (`StatefulAsyncQueueStore`, `create_backend_by_url`), keeping `_queue_doubles.py` as a clean re-export module.
- **`C8.R2` (`#488` -> `ch08:t02`–`ch08:t05`, `ch08:t10`)**: Persist arbitrary JSON-serializable `metadata` dicts on `QueueEntry`, `TaskEnvelope`, and `TaskRecord` across Memory, SHM, RESP, SQLite, PostgreSQL, Oracle, and Spanner stores, merging `QueueExtraColumn` overrides cleanly without breaking backward compatibility when `metadata` is absent or empty.
- **`C8.R3` (`#489` -> `ch08:t06`–`ch08:t10`)**: Add `cancel_requested` schema support, `request_cancel(job_id)`, and `renew_claims(...) -> QueueHeartbeatResult` across PostgreSQL, Oracle (enabled by default), Spanner, RESP, Memory, and SHM stores/backends; return `QueueHeartbeatResult` from SQL backend `heartbeat()` and update `WorkerRunner` to invoke `renew_claims` when available.
- **`C8.R4` (`#475` -> `ch08:t11`–`ch08:t12`)**: Implement `SyncMySQLQueueStore`, `AsyncMySQLQueueStore`, and `MySQLQueueBackend` (`mysql://`, `mariadb://`) using `FOR UPDATE SKIP LOCKED` claims, lease tables, unique keys, `metadata`, and `cancel_requested`.
- **`C8.R5` (`#490` -> `ch08:t13`–`ch08:t14`)**: Implement `SyncMSSQLQueueStore`, `AsyncMSSQLQueueStore`, and `MSSQLQueueBackend` (`mssql://`) using `WITH (UPDLOCK, READPAST, ROWLOCK)` atomic claims and `OUTPUT INSERTED.*`.
- **`C8.R6` (`#491` -> `ch08:t15`–`ch08:t16`)**: Implement `SyncDuckDBQueueStore`, `AsyncDuckDBQueueStore`, and `DuckDBQueueBackend` (`duckdb://`) with transactional claims supporting both `:memory:` and file-backed DuckDB stores.
- **`C8.R7` (`#492` -> `ch08:t17`–`ch08:t18`)**: Implement `SyncMongoDBQueueStore`, `AsyncMongoDBQueueStore`, and `MongoDBQueueBackend` (`mongodb://`, `mongodb+srv://`) using atomic `findOneAndUpdate` claims.
- **`C8.R8` (`#493` -> `ch08:t19`)**: Bridge synchronous `enqueue_sync_with_options` / `enqueue()` safely onto async-only backends via a dedicated background event-loop thread when `enqueue_sync` and sync native stores are absent, plus implement `SharedQueueBackend.enqueue_sync`.
- **`C8.R9` (`#494` -> `ch08:t20`–`ch08:t21`)**: Expose `capacity`, `slot_bytes`, and `spill_dir` on `QueueBackendSettings` and `SharedQueueBackend`, and spill `SharedQueue` records/payloads exceeding `slot_bytes` to bounded overflow files or SHM spill regions transparently.
- **`C8.R10` (`#495` -> `ch08:t22`)**: Add `vertebra._db2` and `vertebra._sybase` to `BrokerEngineDiscovery.ENGINE_MODULES` and map `"db2": 15`, `"sybase": 16`, `"ase": 16` in `_DIALECT_TAGS`.
- **`C8.R11` (`#549` -> `ch08:t23`–`ch08:t24`)**: Validate `lease_slot`/`lease_generation` in `decode_dbrpc_request`, emit `DBRPCOp.CLOSE` in `_BaseBrokerStream.close`/`aclose`, reject unknown dialects with `ValueError`, implement `close()` on `SyncBrokerTransport`/`AsyncBrokerTransport`, honor `config.state_key` and shutdown/unlink hooks in `BrokerPlugin`, and update `_pool_counters`/`_pinned_sessions` in `reclaim_worker`.
- **`C8.R12` (`#496` -> `ch08:t25`–`ch08:t27`)**: Replace fixed compile-time `MAX_POOL_PARTITIONS` and `MAX_OWNED_SEGMENTS` limits with validated configurable capacities on `ShmLeaseTable`, `cleanup`, `LeaseBroker`, `BrokerConfig`, and `_BaseBrokerTransport` while keeping defaults (`64`, `256`) unchanged.
- **`C8.R13` (`#499` -> `ch08:t28`)**: Support primary and named read-replica URLs per pool in `BrokerHost`, `DatabaseRegistry`, and `_BaseBrokerTransport`, routing read-replica lease hints to matching partitions with fallback to primary.
- **`C8.R14` (`#497` -> `ch08:t29`)**: Wire `SyncCacheStore` and `AsyncCacheStore` L1 caches to `SharedCache.drain_invalidations` (attaching a `LeaseBroker` and propagating local/cross-handle invalidations) so writes, deletes, prefixes, and clears evict sibling L1 entries.
- **`C8.R15` (`#511` -> `ch08:t30`)**: Add tagged MessagePack `Ext` codecs (`_EXT_SET = 6`, `_EXT_FROZENSET = 7`, `_EXT_PATH = 8`, `_EXT_ENUM = 9`) in `extensions/alchemy/cache.py`.
- **`C8.R16` (`#498` -> `ch08:t31`–`ch08:t32`)**: Encode SHM pub/sub messages exceeding `CHAN_MAX_PAYLOAD_BYTES` (`256` B) up to `MAX_PUBSUB_MESSAGE_BYTES` via `ShmRegion::create_overflow_region` pointer frames on `SHM_PUBSUB_CHANNEL` and decode/unlink them in `PubSubBroker.spawn_shm_channel_forwarder` while preserving the inline fast path.

### Non-Goals

- Do not modify `extensions/sqlspec/` (`ch09` owns SQLSpec proxy/plugin changes) or `storage/` (`ch10` owns object storage).
- Do not edit `CHANGELOG.md`, `AGENTS.md`, or `.agents/bundles/knowledge/**` (`ch12` owns shared docs and limitation chapters).
- Do not require live external MySQL, MSSQL, or MongoDB servers in unit suites; test SQL/query builders and protocol harnesses offline, and verify DuckDB against real embedded `:memory:` and `tmp_path` files.

### Failure Modes

- **Breaking `SyncQueueStore.heartbeat` `int` contract**: Existing `db/` tests assert `store.heartbeat(...) -> int`. Keep `store.heartbeat(...) -> int` intact on `SyncQueueStore`/`AsyncQueueStore`, and route cooperative cancel reporting through `renew_claims(...) -> QueueHeartbeatResult` and backend-level `heartbeat()`.
- **Destructive `ShmLeaseTable.drain_channel` starving sibling L1 handles**: `drain_channel` removes frames from `vtb:cache:inv`. Coordinate in-process sibling L1 invalidation fanout alongside `SharedCache.drain_invalidations` so two handles in the same or separate processes both observe evictions.
- **SHM ABI / overflow segment leaks**: Dynamic `ShmLeaseHeader` partition offsets must validate alignment and bounds via `checked_aligned_section`, and `pubsub_publish` overflow SHM regions must unlink after decoding in `spawn_shm_channel_forwarder` (or register for cleanup on drop/error).

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Module Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| SQL heartbeat cancel contract (`#489`) | Keep `store.heartbeat() -> int` on `SyncQueueStore`/`AsyncQueueStore`[^sql-queue-base], implement `renew_claims() -> QueueHeartbeatResult` across all stores, and return `QueueHeartbeatResult` from SQL backend `heartbeat()` | (B) Change `SyncQueueStore.heartbeat` return type from `int` to `QueueHeartbeatResult`; (C) Poll `get_entry_status()` per heartbeat tick | **Depth:** high (`1` atomic `renew_claims` round-trip); **Locality:** preserves all existing `test_capabilities`/`test_sql_queue_base` contracts; **Adapters:** `0` breaking protocol changes, whereas (B) breaks every DB store test and (C) doubles DB round-trips. |
| SHM pub/sub payloads above 256 bytes (`#498`) | Keep `<= 256`-byte inline channel frames zero-alloc and wrap payloads `> 256` bytes up to `MAX_PUBSUB_MESSAGE_BYTES` in `ShmRegion::create_overflow_region` pointer frames[^rust-ipc][^http-pubsub] | (B) Enlarge `ShmChannelSlot::payload_words` to `64 KiB` inline; (C) Split arbitrary payloads into multi-frame reassembly packets on the 64-entry ring | **Depth:** high (reuses `ShmRegion::create_overflow_region` and `shm_unlink_named`); **Locality:** isolated to `ipc.rs`, `pubsub.rs`, and PyO3 `broker.rs`; **Adapters:** `0` ABI bloat on `ShmLeaseTable`, whereas (B) balloons every broker segment by 4 MiB and (C) drops large messages when the 64-entry ring wraps. |
| Multi-URL broker pool routing (`#499`) | Add primary + named replica pool URL map on `BrokerHost`[^broker-host], `DatabaseRegistry`, and `_BaseBrokerTransport` partition lookup | (B) Construct separate `BrokerHost` instances per replica URL; (C) Round-robin URLs inside SQLAlchemy dialects only | **Depth:** high (single broker host manages primary and replica partitions and shutdown); **Locality:** `host.py`, `registry.py`, `transport.py`; **Adapters:** `0` extra hosts or framework-specific shims. |

## 3. Documentation & OKF Knowledge Plan

Checklist status: `[0/1 chapter doc note planned]`

| Target | Planned Update | Owning Task |
| --- | --- | --- |
| `ch12-packaging-and-docs` handoff notes | Record live-DB conformance limits for MySQL, MSSQL, and MongoDB queues plus resolved SHM broker/pubsub/cache limits in task notes for `ch12` `#529` cleanup | `ch08:t12`, `ch08:t14`, `ch08:t18`, `ch08:t27`, `ch08:t32` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task ID | Target Files | Primary Verification |
| --- | --- | --- | --- | --- |
| `C8.R1` Split queue doubles | `#512` | `ch08:t01` | `tests/unit/framework/{_queue_doubles,_queue_resp_doubles,_queue_store_doubles}.py` | `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/framework/test_queue_worker_and_scheduler.py -q --tb=short` |
| `C8.R2` Metadata contract | `#488` | `ch08:t02` | `queues/base.py`, `db/driver/{sql_queue,resp_queue}.py` | `uv run --no-sync pytest src/py/tests/unit/db/driver/test_sql_queue_base.py src/py/tests/unit/db/adapters/redis_valkey/test_queue.py -q --tb=short` |
| `C8.R2` SQLite & Postgres metadata | `#488` | `ch08:t03` | `db/adapters/{sqlite,postgres}/queue.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/sqlite/test_queue.py src/py/tests/unit/db/adapters/postgres/test_queue.py -q --tb=short` |
| `C8.R2` Oracle & Spanner metadata | `#488` | `ch08:t04` | `db/adapters/oracle/queue.py`, `db/adapters/spanner/{_queue_schema,_queue_sql}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle/test_queue.py src/py/tests/unit/db/adapters/spanner/test_queue.py -q --tb=short` |
| `C8.R2` Backend metadata round-trip | `#488` | `ch08:t05` | `queues/backends/{sql,memory,resp}.py` | `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short` |
| `C8.R3` SQL/PG/Oracle cancel requests | `#489` | `ch08:t06` | `db/driver/sql_queue.py`, `db/adapters/{postgres,oracle}/queue.py` | `uv run --no-sync pytest src/py/tests/unit/db/driver/test_sql_queue_base.py src/py/tests/unit/db/adapters/postgres/test_queue.py src/py/tests/unit/db/adapters/oracle/test_queue.py -q --tb=short` |
| `C8.R3` Spanner cancel requests | `#489` | `ch08:t07` | `db/adapters/spanner/{_queue_schema,_queue_sql,queue}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/spanner/test_queue.py -q --tb=short` |
| `C8.R3` RESP/SQLite/Runner cancel | `#489` | `ch08:t08` | `db/driver/resp_queue.py`, `queues/backends/sqlite.py`, `queues/runner.py`, `tests/unit/framework/_queue_resp_doubles.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/redis_valkey/test_queue.py src/py/tests/unit/db/adapters/sqlite/test_queue.py src/py/tests/unit/framework/test_queue_worker_and_scheduler.py src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short` |
| `C8.R3` SQL & Memory backend cancel | `#489` | `ch08:t09` | `queues/backends/{sql,memory}.py` | `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_introspection_events_and_background.py -q --tb=short` |
| `C8.R2`/`C8.R3` RESP & SHM cancel/meta | `#488`, `#489` | `ch08:t10` | `queues/backends/{resp,core}.py` | `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short` |
| `C8.R4` MySQL queue stores | `#475` | `ch08:t11` | `db/adapters/mysql/{queue,__init__}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/mysql/test_queue.py -q --tb=short` |
| `C8.R4` MySQLQueueBackend & factory | `#475` | `ch08:t12` | `queues/backends/mysql.py`, `queues/{service/enqueue,__init__}.py` | `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short` |
| `C8.R5` MSSQL queue stores | `#490` | `ch08:t13` | `db/adapters/mssql/{queue,__init__}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/mssql/test_queue.py -q --tb=short` |
| `C8.R5` MSSQLQueueBackend & factory | `#490` | `ch08:t14` | `queues/backends/mssql.py`, `queues/{service/enqueue,__init__}.py` | `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short` |
| `C8.R6` DuckDB queue stores | `#491` | `ch08:t15` | `db/adapters/duckdb/{queue,__init__}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb/test_queue.py -q --tb=short` |
| `C8.R6` DuckDBQueueBackend & factory | `#491` | `ch08:t16` | `queues/backends/duckdb.py`, `queues/{service/enqueue,__init__}.py` | `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short` |
| `C8.R7` MongoDB queue stores | `#492` | `ch08:t17` | `db/adapters/mongodb/{queue,__init__}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_queue.py -q --tb=short` |
| `C8.R7` MongoDBQueueBackend & factory | `#492` | `ch08:t18` | `queues/backends/mongodb.py`, `queues/{service/enqueue,__init__}.py` | `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short` |
| `C8.R8` Sync enqueue on async backends | `#493` | `ch08:t19` | `queues/service/enqueue.py`, `queues/backends/core.py` | `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/framework/test_queue_task_api_and_di.py -q --tb=short` |
| `C8.R9` SharedQueue capacity & spill | `#494` | `ch08:t20` | `queues/base.py`, `src/rs/vertebra-py/src/queue_ring.rs`, `_vertebra.pyi` | `make dev-ext EXT=core && uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -k shm -q --tb=short` |
| `C8.R9` SharedQueueBackend spill wiring | `#494` | `ch08:t21` | `queues/backends/core.py`, `queues/service/enqueue.py` | `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short` |
| `C8.R10` Db2 & Sybase broker capsules | `#495` | `ch08:t22` | `extensions/broker/{engines,transport}.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_transport.py -q --tb=short` |
| `C8.R11` DBRPC validation & CLOSE | `#549` | `ch08:t23` | `extensions/broker/{dbrpc,_stream,transport}.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_transport.py -q --tb=short` |
| `C8.R11` BrokerPlugin & reclaim counters | `#549` | `ch08:t24` | `extensions/broker/{plugin,transport}.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_transport.py src/py/tests/unit/extensions/broker/test_shm_broker.py -q --tb=short` |
| `C8.R12` Rust configurable partitions/segments | `#496` | `ch08:t25` | `src/rs/vertebra-core/src/{broker/mod.rs,broker/lease/mod.rs,broker/lease/reclaim.rs,cleanup.rs}` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core` |
| `C8.R12` PyO3 LeaseBroker bounds | `#496` | `ch08:t26` | `src/rs/vertebra-py/src/broker.rs`, `_vertebra.pyi` | `make dev-ext EXT=core && uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_lease_broker.py -q --tb=short` |
| `C8.R12` BrokerConfig partition/segment wiring | `#496` | `ch08:t27` | `extensions/broker/{_config,transport}.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_transport.py -q --tb=short` |
| `C8.R13` Multi-URL broker pool routing | `#499` | `ch08:t28` | `extensions/broker/{host,transport}.py`, `db/registry.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_lease_broker.py src/py/tests/unit/db/test_registry.py -q --tb=short` |
| `C8.R14` SHM invalidation ring in cache | `#497` | `ch08:t29` | `src/rs/vertebra-core/src/broker/cache/ops.rs`, `cache/{_sync,_async,backends}.py` | `make dev-ext EXT=core && uv run --no-sync pytest src/py/tests/unit/cache/test_cache.py -q --tb=short` |
| `C8.R15` Extension cache MessagePack types | `#511` | `ch08:t30` | `extensions/alchemy/cache.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/alchemy/test_cache.py -q --tb=short` |
| `C8.R16` Rust overflow SHM pubsub | `#498` | `ch08:t31` | `src/rs/vertebra-core/src/ipc.rs`, `src/rs/vertebra-http/src/pubsub.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http` |
| `C8.R16` PyO3 SHM pubsub_publish > 256B | `#498` | `ch08:t32` | `src/rs/vertebra-py/src/broker.rs` | `make dev-ext EXT=core && uv run --no-sync pytest src/py/tests/unit/server/test_pubsub_bridge.py -q --tb=short` |

## 5. Implementation Plan

### Tasks

- [x] [6b7e9f9] `ch08:t01` — Split `_queue_doubles.py` into focused RESP and store double modules (`#512`)
- [x] [6b7e9f9] `ch08:t02` — Add `metadata` contract to `TaskEnvelope`, `TaskRecord`, `sql_queue.py`, and `resp_queue.py` (`#488`)
- [x] [6b7e9f9] `ch08:t03` — Persist and decode job `metadata` in SQLite and PostgreSQL queue stores (`#488`)
- [x] [6b7e9f9] `ch08:t04` — Persist and decode job `metadata` in Oracle and Spanner queue stores (`#488`)
- [x] [6b7e9f9] `ch08:t05` — Round-trip job `metadata` across SQL, memory, and RESP stream queue backends (`#488`)
- [x] [6b7e9f9] `ch08:t06` — Add `request_cancel` and `renew_claims` across `sql_queue.py`, PostgreSQL, and Oracle (`#489`)
- [x] [6b7e9f9] `ch08:t07` — Add `request_cancel` and `renew_claims` across Spanner queue stores (`#489`)
- [x] [6b7e9f9] `ch08:t08` — Add `request_cancel`/`renew_claims` to RESP store, `QueueHeartbeatResult` to `SQLiteQueueBackend`, and `renew_claims` support in `WorkerRunner` (`#489`)
- [x] [6b7e9f9] `ch08:t09` — Implement cooperative cancel requests and `QueueHeartbeatResult` in SQL and memory backends (`#489`)
- [x] [6b7e9f9] `ch08:t10` — Implement cooperative cancel requests in RESP/SHM backends and SHM `metadata` round-trip (`#488`, `#489`)
- [x] [6b7e9f9] `ch08:t11` — Implement `SyncMySQLQueueStore` and `AsyncMySQLQueueStore` (`#475`)
- [x] [6b7e9f9] `ch08:t12` — Implement `MySQLQueueBackend` and register `mysql://`/`mariadb://` (`#475`)
- [x] [6b7e9f9] `ch08:t13` — Implement `SyncMSSQLQueueStore` and `AsyncMSSQLQueueStore` (`#490`)
- [x] [6b7e9f9] `ch08:t14` — Implement `MSSQLQueueBackend` and register `mssql://` (`#490`)
- [x] [6b7e9f9] `ch08:t15` — Implement `SyncDuckDBQueueStore` and `AsyncDuckDBQueueStore` (`#491`)
- [x] [6b7e9f9] `ch08:t16` — Implement `DuckDBQueueBackend` and register `duckdb://` (`#491`)
- [x] [6b7e9f9] `ch08:t17` — Implement `SyncMongoDBQueueStore` and `AsyncMongoDBQueueStore` (`#492`)
- [x] [6b7e9f9] `ch08:t18` — Implement `MongoDBQueueBackend` and register `mongodb://`/`mongodb+srv://` (`#492`)
- [x] [6b7e9f9] `ch08:t19` — Bridge synchronous `enqueue()` safely on async-only backends and `SharedQueueBackend` (`#493`)
- [x] [6b7e9f9] `ch08:t20` — Expose configurable `SharedQueue` `capacity`/`slot_bytes` bounds, payload spill, and `QueueBackendSettings.kind` literals in Rust and Python (`#494`)
- [x] [6b7e9f9] `ch08:t21` — Wire `SharedQueueBackend` `capacity`, `slot_bytes`, and large-payload spill (`#494`)
- [x] [6b7e9f9] `ch08:t22` — Load `vertebra._db2` and `vertebra._sybase` capsules and dialect tags (`#495`)
- [x] [6b7e9f9] `ch08:t23` — Validate DBRPC `lease_slot`/`lease_generation`, emit `DBRPCOp.CLOSE`, and reject unknown dialects (`#549`)
- [x] [6b7e9f9] `ch08:t24` — Wire `BrokerPlugin` state keys/shutdown/unlink, transport `close()`, and `reclaim_worker` counters (`#549`)
- [x] [6b7e9f9] `ch08:t25` — Make broker pool partition and tracked SHM segment limits configurable in `vertebra-core` (`#496`)
- [x] [6b7e9f9] `ch08:t26` — Expose configurable partition and segment tracking limits on PyO3 `LeaseBroker` (`#496`)
- [x] [6b7e9f9] `ch08:t27` — Wire partition and segment tracking limits through `BrokerConfig` and `_BaseBrokerTransport` (`#496`)
- [x] [6b7e9f9] `ch08:t28` — Add multi-URL primary and named replica routing in `BrokerHost`, `DatabaseRegistry`, and `_BaseBrokerTransport` (`#499`)
- [x] [6b7e9f9] `ch08:t29` — Follow Rust SHM invalidation ring in `SyncCacheStore` and `AsyncCacheStore` L1 caches (`#497`)
- [x] [6b7e9f9] `ch08:t30` — Add MessagePack `Ext` codecs for `set`, `frozenset`, `Path`, and `Enum` in `extensions/alchemy/cache.py` (`#511`)
- [x] [6b7e9f9] `ch08:t31` — Support overflow SHM framing for `SHM_PUBSUB_CHANNEL` messages above 256 bytes in `vertebra-core` and `vertebra-http` (`#498`)
- [x] [6b7e9f9] `ch08:t32` — Lift the 256-byte SHM `pubsub_publish` cap in PyO3 `broker.rs` and verify large payloads (`#498`)

### Chapter Verification Checkpoint

After `ch08:t32` lands, rebuild `vertebra-py` via `make dev-ext EXT=core`, run Ruff and Mypy on touched Python files, run `cargo fmt --all -- --check`, `cargo clippy -p vertebra-core -p vertebra-http -p vertebra-py --all-targets -- -D warnings`, and `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http`, run `make stubtest` for `_vertebra`, and run the targeted pytest suites under `src/py/tests/unit/framework/`, `src/py/tests/unit/cache/`, `src/py/tests/unit/extensions/broker/`, `src/py/tests/unit/extensions/alchemy/test_cache.py`, `src/py/tests/unit/server/test_pubsub_bridge.py`, and `src/py/tests/unit/db/`.

## 6. Current State & Remaining Plan Snapshot

Chapter `ch08-queues-broker-shm-cache-pubsub` is fully planned (`status: draft`, `state: planned`, `planning_status: complete`) with 32 tasks covering all 16 assigned issues (`#475`, `#488`–`#499`, `#511`, `#512`, `#549`). Execution begins at `"ch08:t01"`, `"ch08:t22"`, `"ch08:t25"`, `"ch08:t30"`, and `"ch08:t31"`.
