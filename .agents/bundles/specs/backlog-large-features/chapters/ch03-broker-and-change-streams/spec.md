---
type: Spec
flow_id: backlog-large-features
parent_flow: backlog-large-features
chapter_id: ch03-broker-and-change-streams
title: "Postgres pgoutput v2, Change Streams, and Broker Capsules"
description: "Implement PostgreSQL pgoutput protocol version 2 streaming transactions (#400), adapter-owned change streams for MongoDB, MSSQL, Oracle, and MySQL (#416), and per-lease pinned transactions across all 7 non-Postgres broker capsules (#417)."
status: draft
state: completed
planning_status: complete
depends_on_chapters:
  - ch02-shm-and-windows-ipc
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: ch03-broker-and-change-streams
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
last_reviewed_commit: 7d76117f3
created_at: "2026-12-16T01:20:00Z"
tags:
  - postgres
  - replication
  - change-streams
  - broker
  - capsules
sources:
  - id: root-spec
    resource: "repo:.agents/bundles/specs/backlog-large-features/spec.md"
    title: "Backlog Large Features Root Specification"
  - id: pg-pgoutput
    resource: "repo:src/rs/vertebra-postgres/src/replication/pgoutput.rs::PgOutputDecoder"
    title: "PostgreSQL pgoutput logical replication decoder and bounded queue"
  - id: pg-preflight
    resource: "repo:src/rs/vertebra-postgres/src/replication/preflight.rs::build_start_replication_command"
    title: "PostgreSQL replication START_REPLICATION command builder"
  - id: pg-change-stream
    resource: "repo:src/py/vertebra/db/adapters/postgres/change_stream.py::AsyncPostgresChangeStreamSource"
    title: "PostgreSQL CDC change-stream source and checkpoint store"
  - id: db-capabilities
    resource: "repo:src/py/vertebra/db/driver/capabilities.py::AsyncChangeSource"
    title: "SyncChangeSource and AsyncChangeSource capability protocols"
  - id: db-cdc
    resource: "repo:src/py/vertebra/db/cdc.py::ChangeFeed"
    title: "Engine-neutral ChangeFeed spill and replay buffer"
  - id: db-capsule
    resource: "repo:src/rs/vertebra-db/src/broker_capsule.rs::BrokerPoolBackend"
    title: "Cross-cdylib BrokerPoolBackend and BrokerEngineCapsule vtable"
  - id: pg-broker
    resource: "repo:src/rs/vertebra-postgres/src/lib.rs::PostgresBrokerBackend"
    title: "Reference per-lease pinned transaction implementation for PostgreSQL"
  - id: broker-host
    resource: "repo:src/py/vertebra/extensions/broker/host.py::BrokerHost"
    title: "Broker host worker-exit recovery and DBRPC rollback dispatch"
---

# Chapter 03: Postgres pgoutput v2, Change Streams, and Broker Capsules

<!-- truth: start -->
- Resolves issues `#400`, `#416`, and `#417` in one stacked PR after `ch02-shm-and-windows-ipc`, leaving shared `.agents/bundles/knowledge/**` limitation updates to `ch07-live-cloud-and-db-tests` [^root-spec].
- Issue `#400` (`ch03:t01`–`ch03:t05`) adds `pgoutput` protocol version `2` streaming (`proto_version '2'`, `streaming 'on'`) with `StreamStart` (`'S'`), `StreamStop` (`'E'`), `StreamCommit` (`'c'`), `StreamAbort` (`'A'`), and in-stream `xid` prefix decoding while keeping `proto_version '1'` as the backward-compatible default [^pg-pgoutput] [^pg-preflight].
- Issue `#416` (`ch03:t06`–`ch03:t09`) adds self-contained `SyncChangeSource` and `AsyncChangeSource` implementations with adapter-owned checkpoints and `ChangeFeed` spill for MongoDB (`$changeStream`), MSSQL (`CHANGETABLE(CHANGES ...)`), Oracle (`VERSIONS BETWEEN SCN`), and MySQL (`SHOW BINLOG EVENTS`) with zero cross-adapter shared helper modules [^db-capabilities] [^db-cdc].
- Issue `#417` (`ch03:t10`–`ch03:t17`) implements per-`(pool_id, lease_slot)` pinned transactions with `lease_generation` fencing, unleased isolation, stale eviction, and crash-rollback cleanup across all 7 non-Postgres capsules (`vertebra-mysql`, `vertebra-mssql`, `vertebra-oracle`, `vertebra-duckdb`, `vertebra-sqlite`, `vertebra-db2`, `vertebra-sybase`) matching `PostgresBrokerBackend` [^pg-broker] [^db-capsule].
- `backlog-fixes` `ch08:t22` already registers `vertebra._db2` (`15`) and `vertebra._sybase` (`16`) in `BrokerEngineDiscovery` and `_DIALECT_TAGS`; `ch03` builds atop that stack without re-planning `backlog-fixes` tasks [^root-spec].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Scope & Verified Baseline

This chapter covers three open large-feature issues (`#400`, `#416`, `#417`) built atop `backlog-fixes` and `ch02-shm-and-windows-ipc` [^root-spec]:

- **`#400` (`feat(postgres): pgoutput protocol version 2`, `ch03:t01`–`ch03:t05`)**: `PgOutputDecoder` [^pg-pgoutput] currently rejects tags outside v1 (`R`, `Y`, `I`, `U`, `D`, `T`, `B`, `O`, `M`, `C`), and `build_start_replication_command` [^pg-preflight] hardcodes `proto_version '1'` and `streaming 'false'`. Adding opt-in `proto_version=2` and `streaming=True` enables `StreamStart`, `StreamStop`, `StreamCommit`, `StreamAbort`, and in-stream `xid` decoding without breaking existing v1 callers or wire tests.
- **`#416` (`feat(db): change streams beyond Postgres and Spanner`, `ch03:t06`–`ch03:t09`)**: Only `postgres` [^pg-change-stream] and `spanner` implement `SyncChangeSource` and `AsyncChangeSource` [^db-capabilities]. Adding adapter-owned change streams for MongoDB, MSSQL, Oracle, and MySQL gives all primary transactional engines resumable `ChangeEvent` feeds backed by `ChangeFeed` [^db-cdc] without introducing cross-adapter helper modules.
- **`#417` (`feat(broker): pinned transactions in the non-Postgres capsules`, `ch03:t10`–`ch03:t17`)**: While `PostgresBrokerBackend` [^pg-broker] pins a dedicated server connection per `(pool_id, lease_slot)` with `lease_generation` fencing, the 7 non-Postgres capsules (`mysql`, `mssql`, `oracle`, `duckdb`, `sqlite`, `db2`, `sybase`) dispatch `Begin`, `Commit`, `Rollback`, `Savepoint`, and `Execute` without per-lease connection pinning. Live GitHub issue `#417` targets these 7 existing capsules and `pool_size > 1` broker tests rather than adding new capsules for MongoDB, Databricks, Redis, or Valkey.

### 1.2 Coordination & File Ownership

- `ch03` depends on `ch02-shm-and-windows-ipc` per `chapters/index.md` because both chapters touch `src/py/tests/unit/extensions/broker/test_shm_broker.py` and SHM broker transport contracts (with zero edits to `src/rs/vertebra-core/src/broker/mod.rs` in `ch03`).
- Within `#400`, `t01 -> t02 -> t03 -> t04 -> t05` serialize edits across `pgoutput.rs`, `replication/`, `py_bridge.rs`, `async_client.rs`, `types.py`, `_postgres.pyi`, `change_stream.py`, and `driver.py`.
- Within `#416`, `t06` (`mongodb`), `t07` (`mssql`), `t08` (`oracle`), and `t09` (`mysql`) operate on separate adapter packages and canonical unit test files in parallel.
- Within `#417`, `t10`–`t16` operate on separate Rust extension crates in parallel, and `t17` follows all 7 Rust tasks to verify Python `BrokerHost` and multiprocess `pool_size > 1` isolation.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`C3.R1`..`C3.R17`)

- **`C3.R1` (`#400` -> `ch03:t01`)**: Extend `PgOutputDecoder` [^pg-pgoutput] to support `proto_version = 2` streaming blocks (`StreamStart` `'S'`, `StreamStop` `'E'`, `StreamCommit` `'c'`, `StreamAbort` `'A'`), read the leading `Int32` `xid` on streamed `'R'`, `'Y'`, `'I'`, `'U'`, `'D'`, `'T'`, and transactional `'M'` frames inside `StreamStart..StreamStop`, bound active streaming transactions (`DEFAULT_MAX_STREAMING_TXS = 1024`), discard aborted XIDs promptly on `StreamAbort` (`subxact_xid == xid`), and expose `commit_end_lsn()` on `ReplicationRecord::StreamCommit`.
- **`C3.R2` (`#400` -> `ch03:t02`)**: Add `ReplicationProtocolOptions { proto_version: u8, streaming: bool }` (`Default` = `proto_version: 1, streaming: false`), validate `proto_version in 1..=2` and disallow `streaming=true` on `proto_version=1`, emit `(proto_version '2', ..., streaming 'on', ...)` when negotiated [^pg-preflight], and thread options into `PostgresReplicationConnection` and `ReplicationSession`.
- **`C3.R3` (`#400` -> `ch03:t03`)**: Add `ReplicationSupervisor::open_with_options`, serialize `StreamStart`/`StreamStop`/`StreamCommit`/`StreamAbort` into Python `PostgresReplicationRecord` in `py_bridge.rs`, and add `proto_version=1, streaming=False` keyword arguments on `AsyncPostgresClient.open_replication` with strict integer/bool checks.
- **`C3.R4` (`#400` -> `ch03:t04`)**: Extend `PostgresReplicationRecord.kind` in `types.py` with `"stream_start"`, `"stream_stop"`, `"stream_commit"`, and `"stream_abort"` and update `src/py/vertebra/_postgres.pyi` signatures and docstrings for `stubtest` parity.
- **`C3.R5` (`#400` -> `ch03:t05`)**: Add `proto_version: Literal[1, 2] = 1` and `streaming: bool = False` on `PostgresChangeConfig`, forward them in `AsyncPostgreSQLDriver._open_replication_stream`, and handle `stream_commit` checkpoints and `stream_abort` records in `AsyncPostgresChangeStreamSource` [^pg-change-stream].
- **`C3.R6` (`#416` -> `ch03:t06`)**: Add `MongoDBChangeConfig`, `MongoDBCheckpoint`, `MemoryMongoDBCheckpointStore`, `SyncMongoDBChangeStreamSource`, and `AsyncMongoDBChangeStreamSource` using native `$changeStream` aggregation and resume-token checkpoints with `ChangeFeed` spill.
- **`C3.R7` (`#416` -> `ch03:t07`)**: Add `MSSQLChangeConfig`, `MSSQLCheckpoint`, `MemoryMSSQLCheckpointStore`, `SyncMSSQLChangeStreamSource`, and `AsyncMSSQLChangeStreamSource` using `CHANGETABLE(CHANGES ...)` and `CHANGE_TRACKING_CURRENT_VERSION()` with `ChangeFeed` spill.
- **`C3.R8` (`#416` -> `ch03:t08`)**: Add `OracleChangeConfig`, `OracleCheckpoint`, `MemoryOracleCheckpointStore`, `SyncOracleChangeStreamSource`, and `AsyncOracleChangeStreamSource` using Flashback `VERSIONS BETWEEN SCN` and monotonic SCN checkpoints with `ChangeFeed` spill.
- **`C3.R9` (`#416` -> `ch03:t09`)**: Add `MySQLChangeConfig`, `MySQLCheckpoint`, `MemoryMySQLCheckpointStore`, `SyncMySQLChangeStreamSource`, and `AsyncMySQLChangeStreamSource` using `SHOW BINARY LOG STATUS` / `SHOW BINLOG EVENTS` and `(log_file, pos)` checkpoints with `ChangeFeed` spill.
- **`C3.R10` (`#417` -> `ch03:t10`)**: Add per-`(pool_id, lease_slot)` pinned `mysql_async::Conn` transactions, `lease_generation` fencing, and pool-close draining in `MySQLBrokerBackend`.
- **`C3.R11` (`#417` -> `ch03:t11`)**: Replace single-session `MssqlClient` storage in `MssqlBrokerBackend` with a bounded `MssqlSession` pool and per-`(pool_id, lease_slot)` pinned transaction state.
- **`C3.R12` (`#417` -> `ch03:t12`)**: Pin checked-out `Arc<OracleWorkerHandle>` instances per `(pool_id, lease_slot)` in `OracleBrokerBackend` from `Begin` through `Commit` or `Rollback`.
- **`C3.R13` (`#417` -> `ch03:t13`)**: Pin dedicated cloned `duckdb::Connection` instances with per-slot `TxJournal` savepoint replay per `(pool_id, lease_slot)` in `DuckDBBrokerBackend`.
- **`C3.R14` (`#417` -> `ch03:t14`)**: Pin dedicated `rusqlite::Connection` instances (defaulting `DbRpcOp::Begin` with `req.sql == None` to `"DEFERRED"` for WAL concurrency) on file/shared-cache pools and generation-fenced writer ownership for `:memory:` pools in `SqliteBrokerBackend`.
- **`C3.R15` (`#417` -> `ch03:t15`)**: Pin `PooledDb2Connection` per `(pool_id, lease_slot)` in `Db2BrokerBackend` across `Begin`, `Execute`, `Savepoint`, `Rollback`, and `Commit`.
- **`C3.R16` (`#417` -> `ch03:t16`)**: Replace single-session `SybaseClient` storage in `SybaseBrokerBackend` with a bounded `SybaseSession` pool and per-`(pool_id, lease_slot)` pinned transaction state.
- **`C3.R17` (`#417` -> `ch03:t17`)**: Add Python multi-worker broker isolation and lease-expiry rollback tests with `pool_size > 1` in `test_shm_broker.py` and `test_multiprocess_pool_sharing.py` [^broker-host].

### Non-Goals

- Do not create cross-adapter shared helper modules in Python or Rust, and do not introduce compatibility shims.
- Do not modify `.agents/bundles/knowledge/**` limitation files in `ch03`; `ch07-live-cloud-and-db-tests` updates shared OKF documentation once code chapters land.
- Do not add `BrokerEngineCapsule` implementations for MongoDB, Databricks, Redis, or Valkey under `#417` (out of scope for live issue `#417`).
- Do not require live external MySQL, MSSQL, Oracle, Db2, Sybase, or MongoDB servers in unit suites; test protocol harnesses and SQL/command builders offline, and test DuckDB/SQLite against real temporary databases.

### Failure Modes

- **Protocol Version Confusion in `pgoutput` v2**: Receiving `StreamStart` (`'S'`) or `StreamCommit` (`'c'`) when `proto_version == 1`, or receiving `Begin`/`Commit` inside an open `StreamStart..StreamStop` block, must fail closed with `PostgresError::Protocol` without mutating active transaction state.
- **Unbounded Streaming Abort Memory (`#400`)**: A primary that streams thousands of tuples and then sends `StreamAbort` (`'A'`) must not leave orphaned transaction state in `PgOutputDecoder::streaming_txs`; top-level aborts (`subxact_xid == xid`) evict the entry immediately and bound concurrent active streaming XIDs to `max_streaming_txs`.
- **Stale Lease Corruption Across Broker Capsules (`#417`)**: If a worker's lease expires and `BrokerHost` reclaims it (`generation` increments), late DBRPC frames carrying the older `lease_generation` must return a stale-generation error without touching the replacement worker's transaction.
- **SQLite Plain `:memory:` Connection Isolation**: Plain `:memory:` SQLite cannot share tables across separate `Connection::open_in_memory()` calls; `SqliteBrokerBackend` must keep `:memory:` on the fenced writer while using per-lease `rusqlite::Connection` handles on file-backed and shared-cache URI databases.

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Module Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| `pgoutput` v2 Streaming Default (`#400`) | Add opt-in `ReplicationProtocolOptions { proto_version: 1..=2, streaming: bool }` defaulting to v1 (`1`, `false`) [^pg-preflight] [^pg-pgoutput] | (B) Switch all `START_REPLICATION` calls unconditionally to `proto_version '2', streaming 'on'`; (C) Buffer entire streamed transactions in Rust until `StreamCommit` | **Depth:** high (`PgOutputDecoder` emits incremental `stream_*` events with bounded memory); **Locality:** preserves all existing v1 wire tests; **Adapters:** `0` wrapper types, whereas (B) breaks v1-only peers and (C) reintroduces commit-time OOM. |
| Multi-Engine Change Streams (`#416`) | Self-contained `change_stream.py` per adapter (`mongodb`, `mssql`, `oracle`, `mysql`) over each driver's native feed and `ChangeFeed` [^db-capabilities] [^db-cdc] | (B) Extract a shared polling base class in `db/driver/`; (C) Add new Rust binlog/change-stream protocol crates for all 4 engines | **Depth:** high (each adapter owns its native cursor/SCN/version/binlog semantics); **Locality:** isolated per adapter folder; **Adapters:** `0` cross-adapter helpers or extra native dependencies. |
| Non-Postgres Broker Pinning (`#417`) | Per-crate `pinned: Mutex<HashMap<(u64, u32), PinnedSlotState>>` inside each of the 7 capsules matching `PostgresBrokerBackend` [^pg-broker] [^db-capsule] | (B) Add a shared generic pinning helper in `vertebra-db`; (C) Bump `BROKER_ENGINE_ABI_VERSION` to `2` with separate transaction handles | **Depth:** high (keeps existing C-ABI v1 vtable and `BrokerHost` rollback flow intact); **Locality:** zero cross-adapter coupling and per-crate pool semantics (such as DuckDB `TxJournal` and SQLite `:memory:` fencing); **Adapters:** `0` ABI shims. |

## 3. Documentation & OKF Knowledge Plan

Checklist status: `[0/1 deferred to ch07]`

| Target | Planned Update | Owning Chapter |
| --- | --- | --- |
| `.agents/bundles/knowledge/domains/data/{postgres-limitations,query-pipeline-cdc-and-tenancy,shm-broker-limitations,broker-and-shm-leases}.md` | Document `pgoutput` v2 streaming (`#400`), multi-engine change streams (`#416`), and per-lease pinned transactions in all 7 non-Postgres capsules (`#417`) | `ch07-live-cloud-and-db-tests` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task ID | Primary Files | Primary Verification |
| --- | --- | --- | --- | --- |
| `C3.R1` `pgoutput` v2 decoder | `#400` | `"ch03:t01"` | `src/rs/vertebra-postgres/src/replication/pgoutput.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test postgres_pgoutput_tests` |
| `C3.R2` `START_REPLICATION` v2 & session | `#400` | `"ch03:t02"` | `src/rs/vertebra-postgres/src/replication/{preflight,mod,stream}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test postgres_replication_wire_tests` |
| `C3.R3` Supervisor, bridge & client | `#400` | `"ch03:t03"` | `src/rs/vertebra-postgres/src/{replication/supervisor,replication/py_bridge,async_client}.rs` | `make dev-ext EXT=postgres && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test postgres_pgoutput_tests` |
| `C3.R4` `PostgresReplicationRecord` & stubs | `#400` | `"ch03:t04"` | `src/py/vertebra/db/adapters/postgres/types.py`, `src/py/vertebra/_postgres.pyi` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_types.py -q --tb=short` |
| `C3.R5` `PostgresChangeConfig` & source | `#400` | `"ch03:t05"` | `src/py/vertebra/db/adapters/postgres/{change_stream,driver}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_change_stream.py src/py/tests/unit/db/adapters/postgres/test_replication.py -q --tb=short` |
| `C3.R6` MongoDB change stream | `#416` | `"ch03:t06"` | `src/py/vertebra/db/adapters/mongodb/{change_stream,__init__,driver}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_change_stream.py -q --tb=short` |
| `C3.R7` MSSQL change stream | `#416` | `"ch03:t07"` | `src/py/vertebra/db/adapters/mssql/{change_stream,__init__,driver}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/mssql/test_change_stream.py -q --tb=short` |
| `C3.R8` Oracle change stream | `#416` | `"ch03:t08"` | `src/py/vertebra/db/adapters/oracle/{change_stream,__init__,driver}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle/test_change_stream.py -q --tb=short` |
| `C3.R9` MySQL change stream | `#416` | `"ch03:t09"` | `src/py/vertebra/db/adapters/mysql/{change_stream,__init__,driver}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/mysql/test_change_stream.py -q --tb=short` |
| `C3.R10` MySQL broker pinning | `#417` | `"ch03:t10"` | `src/rs/vertebra-mysql/src/{client,lib}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mysql --test broker_pinning_tests` |
| `C3.R11` MSSQL broker pinning | `#417` | `"ch03:t11"` | `src/rs/vertebra-mssql/src/broker.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mssql --test broker_pinning_tests` |
| `C3.R12` Oracle broker pinning | `#417` | `"ch03:t12"` | `src/rs/vertebra-oracle/src/lib.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-oracle --test broker_pinning_tests` |
| `C3.R13` DuckDB broker pinning | `#417` | `"ch03:t13"` | `src/rs/vertebra-duckdb/src/{inner,broker}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-duckdb --test broker_pinning_tests` |
| `C3.R14` SQLite broker pinning | `#417` | `"ch03:t14"` | `src/rs/vertebra-sqlite/src/{worker,broker}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sqlite --test broker_pinning_tests` |
| `C3.R15` Db2 broker pinning | `#417` | `"ch03:t15"` | `src/rs/vertebra-db2/src/broker.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --test broker_pinning_tests` |
| `C3.R16` Sybase broker pinning | `#417` | `"ch03:t16"` | `src/rs/vertebra-sybase/src/{session,broker}.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --test broker_pinning_tests` |
| `C3.R17` Python `pool_size > 1` broker tests | `#417` | `"ch03:t17"` | `src/py/tests/unit/extensions/broker/test_shm_broker.py`, `src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py` | `make dev && uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_shm_broker.py src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py -q --tb=short` |

## 5. Implementation Plan

### Tasks

- [x] [deeff84] `"ch03:t01"` — Decode `pgoutput` v2 streaming frames and bounded streaming transaction state (`#400`, `tasks/t01-pgoutput-v2-decoder.md`)
- [x] [deeff84] `"ch03:t02"` — Negotiate `proto_version '2'` and `streaming 'on'` in `START_REPLICATION` and `ReplicationSession` (`#400`, `tasks/t02-pgoutput-v2-negotiation-and-session.md`)
- [x] [deeff84] `"ch03:t03"` — Expose `proto_version` and `streaming` on `ReplicationSupervisor`, `py_bridge.rs`, and `open_replication` (`#400`, `tasks/t03-pgoutput-v2-supervisor-and-bridge.md`)
- [x] [deeff84] `"ch03:t04"` — Add `stream_*` record kinds to `PostgresReplicationRecord` and update `_postgres.pyi` (`#400`, `tasks/t04-postgres-replication-types-and-stubs.md`)
- [x] [deeff84] `"ch03:t05"` — Wire `pgoutput` v2 options through `PostgresChangeConfig`, `AsyncPostgresChangeStreamSource`, and `driver.py` (`#400`, `tasks/t05-postgres-change-stream-v2-wiring.md`)
- [x] [deeff84] `"ch03:t06"` — Implement `SyncMongoDBChangeStreamSource` and `AsyncMongoDBChangeStreamSource` (`#416`, `tasks/t06-mongodb-change-stream.md`)
- [x] [deeff84] `"ch03:t07"` — Implement `SyncMSSQLChangeStreamSource` and `AsyncMSSQLChangeStreamSource` (`#416`, `tasks/t07-mssql-change-stream.md`)
- [x] [deeff84] `"ch03:t08"` — Implement `SyncOracleChangeStreamSource` and `AsyncOracleChangeStreamSource` (`#416`, `tasks/t08-oracle-change-stream.md`)
- [x] [deeff84] `"ch03:t09"` — Implement `SyncMySQLChangeStreamSource` and `AsyncMySQLChangeStreamSource` (`#416`, `tasks/t09-mysql-change-stream.md`)
- [x] [deeff84] `"ch03:t10"` — Implement per-lease pinned transactions in `MySQLBrokerBackend` (`#417`, `tasks/t10-mysql-broker-pinning.md`)
- [x] [deeff84] `"ch03:t11"` — Implement per-lease pinned transactions in `MssqlBrokerBackend` (`#417`, `tasks/t11-mssql-broker-pinning.md`)
- [x] [deeff84] `"ch03:t12"` — Implement per-lease pinned transactions in `OracleBrokerBackend` (`#417`, `tasks/t12-oracle-broker-pinning.md`)
- [x] [deeff84] `"ch03:t13"` — Implement per-lease pinned transactions in `DuckDBBrokerBackend` (`#417`, `tasks/t13-duckdb-broker-pinning.md`)
- [x] [deeff84] `"ch03:t14"` — Implement per-lease pinned transactions in `SqliteBrokerBackend` (`#417`, `tasks/t14-sqlite-broker-pinning.md`)
- [x] [deeff84] `"ch03:t15"` — Implement per-lease pinned transactions in `Db2BrokerBackend` (`#417`, `tasks/t15-db2-broker-pinning.md`)
- [x] [deeff84] `"ch03:t16"` — Implement per-lease pinned transactions in `SybaseBrokerBackend` (`#417`, `tasks/t16-sybase-broker-pinning.md`)
- [x] [deeff84] `"ch03:t17"` — Add Python multi-worker `pool_size > 1` broker isolation and lease-expiry rollback tests (`#417`, `tasks/t17-python-broker-pinning-tests.md`)

### Chapter Verification Checkpoint

After `ch03:t17` lands, rebuild touched PyO3 extensions via `make dev`, run Ruff and Mypy on all touched Python files, run `cargo fmt --all -- --check` and Clippy on `vertebra-{postgres,mysql,mssql,oracle,duckdb,sqlite,db2,sybase}`, run `make postgres-test`, `make mysql-test`, `make mssql-test`, `make oracle-test`, `make duckdb-test`, `make sqlite-test`, `make db2-test`, and `make sybase-test`, and run the Python change-stream and broker test suites.

## 6. Current State & Remaining Plan Snapshot

Chapter `ch03-broker-and-change-streams` is complete across all 17 tasks (`ch03:t01` through `ch03:t17`) covering `#400`, `#416`, and `#417`, delivering opt-in PostgreSQL `pgoutput` protocol version `2` streaming transactions, adapter-owned sync and async change streams for MongoDB, MSSQL, Oracle, and MySQL, and per-`(pool_id, lease_slot)` pinned transactions with `lease_generation` fencing across all 7 non-PostgreSQL broker capsules.
