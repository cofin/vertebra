---
type: Spec
flow_id: vdp-stacked-prs
parent_flow: vdp-stacked-prs
chapter_id: ch14-cdc-durable-checkpoints
title: "Durable SQL and Object-Store CAS Checkpoint Stores for CDC"
description: "Add dialect-neutral SQL and ETag-CAS object-store durable checkpoint stores in vertebra.db.driver.change_stream, wire sync and async checkpoint commits into OracleChangeStream and generic polling ChangeFeeds, verify Parquet crash recovery, and sync OKF CDC docs."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch06-storage-enterprise-signing
replan_trigger: null
plan_revision: 2
plan_commit: "9e85026a8"
current_task: null
last_verified_checkpoint: "b6340af54"
last_reviewed_commit: b6340af54
generated:
  by: "flow/0.30.1"
  at: "2027-01-01T22:30:00Z"
verified:
  - by: "agent:code-reviewer"
    at: "2027-01-02T04:05:00Z"
    commit: "b6340af54"
  - by: "agent:spec-reviewer"
    at: "2027-01-01T23:21:01Z"
    commit: "9e85026a8"
sources:
  - id: py-cdc-stream
    resource: repo:python/vertebra/db/driver/change_stream.py::BasePollingChangeStreamSource
    title: "Polling change-stream bases, CAS validation, and in-memory checkpoint stores"
  - id: py-cdc-feed
    resource: repo:python/vertebra/db/cdc.py::ChangeFeed
    title: "Engine-neutral ChangeFeed spill hydration and flush_to_parquet"
  - id: py-oracle-cdc
    resource: repo:python/vertebra/db/adapters/oracle/change_stream.py::SyncOracleChangeStreamSource
    title: "Oracle Flashback change stream and OracleCheckpointStore contract"
  - id: py-pg-cdc
    resource: repo:python/vertebra/db/adapters/postgres/change_stream.py::SQLPostgresCheckpointStore
    title: "Reference SQL optimistic CAS checkpoint pattern for PostgreSQL CDC"
  - id: py-storage-sync
    resource: repo:python/vertebra/storage/_sync.py::SyncObjectStore
    title: "SyncObjectStore conditional put(if_not_exists, if_match) and head(etag) API"
  - id: py-storage-async
    resource: repo:python/vertebra/storage/_async.py::AsyncObjectStore
    title: "AsyncObjectStore conditional put(if_not_exists, if_match) and head(etag) API"
  - id: rs-storage-engine
    resource: repo:crates/vertebra-storage/src/store/engine.rs::ObjectStoreEngine
    title: "Native PutMode::Create and PutMode::Update ETag enforcement"
  - id: py-cdc-tests
    resource: repo:tests/unit/db/test_cdc.py
    title: "CDC unit test harness covering polling change streams and ChangeFeed"
  - id: okf-cdc
    resource: repo:.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md
    title: "OKF knowledge chapter documenting CDC feeds and checkpoint stores"
tags:
  - cdc
  - checkpoints
  - cas
  - sql
  - object-storage
  - oracle
  - durability
---

# Durable SQL and Object-Store CAS Checkpoint Stores for CDC (`#734`)

<!-- truth: start -->
- Adds dialect-neutral `SyncSQLCheckpointStore` and `AsyncSQLCheckpointStore` in `python/vertebra/db/driver/change_stream.py` supporting Oracle (`:1`), PostgreSQL (`$1`), SQLite (`?`), and DuckDB (`?`) with canonical JSON cursor payloads and atomic `(stream_key, next_event_id, version)` CAS persistence.
- Adds ETag-CAS `SyncObjectStoreCheckpointStore` and `AsyncObjectStoreCheckpointStore` backed by `SyncObjectStore` / `AsyncObjectStore` (`if_not_exists=True` -> `PutMode::Create`, `if_match=etag` -> `PutMode::Update`) raising explicit `CheckpointConflictError` on concurrent writer races.
- Preserves generic database purity in `python/vertebra/db/driver/change_stream.py` by resolving SQL dialects through `BaseDatabaseConfig.dialect_tag` constants without importing adapter modules or runtime `vertebra.storage` internals.
- Updates `AsyncPollingChangeStreamSource` and `OracleChangeStream` (`SyncOracleChangeStreamSource` / `AsyncOracleChangeStreamSource`) to handle both sync and async checkpoint stores cleanly during initialization, baseline anchoring, and `_commit_batch`.
- Verifies crash-safe restart recovery across simulated mid-batch crashes when flushing `ChangeFeed` batches to Parquet with zero duplicate rows, zero missed rows, and continuous `event_id` sequences.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Scope

GitHub issue `#734` highlights that polling CDC sources (`OracleChangeStream`, `MSSQLChangeStreamSource`, `MySQLChangeStreamSource`, and generic polling `ChangeFeed` consumers) currently ship only in-memory CAS checkpoint stores (`MemoryOracleCheckpointStore`, `SyncMemoryCASCheckpointStore`), losing cursor positions on process restart. Only PostgreSQL logical replication currently ships a SQL-backed checkpoint store (`SQLPostgresCheckpointStore`)[^py-pg-cdc].

This chapter adds engine-neutral durable SQL and object-store optimistic CAS checkpoint stores in [`python/vertebra/db/driver/change_stream.py`](../../../../../../python/vertebra/db/driver/change_stream.py)[^py-cdc-stream], upgrades `AsyncPollingChangeStreamSource` and [`OracleChangeStream`](../../../../../../python/vertebra/db/adapters/oracle/change_stream.py)[^py-oracle-cdc] to support both sync and async durable checkpoint stores without breaking existing sync callers, proves end-to-end crash recovery with Parquet flushes, and updates OKF CDC documentation.

### 1.2 Scoped Codebase Anchors

- **Polling Base & Sync `_commit_batch` Seam**: `AsyncPollingChangeStreamSource.poll_once()` and `stream()` in [`change_stream.py`](../../../../../../python/vertebra/db/driver/change_stream.py)[^py-cdc-stream] currently invoke `self._commit_batch(commit_token)` synchronously, and `AsyncOracleChangeStreamSource` calls `self._checkpoint_store.load(...)` and `.save(...)` synchronously. Supporting `AsyncSQLCheckpointStore` and `AsyncObjectStoreCheckpointStore` requires clean awaitable dispatch while preserving sync store compatibility.
- **Conditional Object-Store Writes**: [`SyncObjectStore.put`](../../../../../../python/vertebra/storage/_sync.py)[^py-storage-sync] and [`AsyncObjectStore.put`](../../../../../../python/vertebra/storage/_async.py)[^py-storage-async] already expose `if_not_exists=True` (`PutMode::Create`, raising `FileExistsError`) and `if_match=etag` (`PutMode::Update`, raising `PreconditionError`) backed by [`ObjectStoreEngine::put_opts`](../../../../../../crates/vertebra-storage/src/store/engine.rs)[^rs-storage-engine].
- **Parquet Flush & Replay**: [`ChangeFeed.flush_to_parquet`](../../../../../../python/vertebra/db/cdc.py)[^py-cdc-feed] writes buffered events to a Parquet object in an attached `SyncObjectStore`, and `_sync_feed_cursor` resumes `ChangeFeed._next_id` monotonically from durable checkpoints.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Functional Requirements (`C01`–`C04`)

- **C01 (Dialect-Neutral SQL Checkpoint Stores)**: Provide `CheckpointConflictError(SerializationFailure)`, `SyncSQLCheckpointStore[CheckpointT]`, and `AsyncSQLCheckpointStore[CheckpointT]` in `python/vertebra/db/driver/change_stream.py` supporting Oracle (`:1`, `INSERT` + `IntegrityError` and `UPDATE ... WHERE version = :n` checking `rowcount == 1`), PostgreSQL (`$1`), SQLite (`?`), and DuckDB (`?`) with canonical deterministic JSON cursor payloads and atomic `(stream_key, next_event_id, version)` CAS persistence.
- **C02 (ETag-CAS Object-Store Checkpoint Stores)**: Provide `SyncObjectStoreCheckpointStore[CheckpointT]` and `AsyncObjectStoreCheckpointStore[CheckpointT]` in `python/vertebra/db/driver/change_stream.py` backed by `SyncObjectStore` / `AsyncObjectStore`, mapping create (`expected=None`) to `if_not_exists=True` (`PutMode::Create`) and update (`expected!=None`) to `if_match=etag` (`PutMode::Update`), failing closed with `CheckpointConflictError` on `FileExistsError`, `PreconditionError`, or missing tracked ETag.
- **C03 (Sync/Async Change-Stream Wiring)**: Wire both durable checkpoint store families cleanly into `SyncOracleChangeStreamSource`, `AsyncOracleChangeStreamSource`, and generic polling `ChangeFeed` sources (`SyncPollingChangeStreamSource` / `AsyncPollingChangeStreamSource`), handling sync and async checkpoint load/save/`_commit_batch` transparently while preserving backward compatibility with existing sync stores (`MemoryOracleCheckpointStore`, `MemoryMSSQLCheckpointStore`, `MemoryMySQLCheckpointStore`).
- **C04 (Crash-Recovery Tests & OKF Sync)**: Add simulated-restart crash-recovery integration tests in `tests/unit/db/test_cdc.py`[^py-cdc-tests] verifying zero duplicate and zero missed rows across Parquet batch flushes (`ChangeFeed.flush_to_parquet`) and update `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md`[^okf-cdc].

### 2.2 Concrete Python Contracts (`python/vertebra/db/driver/change_stream.py`)

#### Shared Error & Serialization Contract
- `CheckpointConflictError(SerializationFailure)`: carries `stream_key: str | None`, `expected_version: int | None`, `actual_version: int | None`. `OracleCheckpointConflictError` inherits from `CheckpointConflictError` so callers catching either `OracleCheckpointConflictError`, `CheckpointConflictError`, or `SerializationFailure` succeed.
- `DurableCheckpoint(FrozenBaseStruct, frozen=True)`: default generic checkpoint struct with `(stream_key: str, cursor: dict[str, Any], next_event_id: int, version: int = 1)` and `.advance(*, cursor, next_event_id)` for generic polling `ChangeFeed` sources; both SQL and object-store checkpoint stores are generic over `CheckpointT: _CASCheckpointLike` and serialize arbitrary `msgspec.Struct` checkpoints (`OracleCheckpoint`, `MSSQLCheckpoint`, `MySQLCheckpoint`, `MongoDBCheckpoint`, `DurableCheckpoint`) deterministically via `msgspec.json.encode(..., order="deterministic")`.
- Key extraction defaults to `stream_key` or `table_key` (`key_extractor` overridable), and optional `check_monotonic(checkpoint, expected) -> str | None` + `conflict_error_factory` allow engine-specific monotonicity checks (such as Oracle `scn` non-regression and raising `OracleCheckpointConflictError`).

#### SQL Schema & Dialect CAS Contract
- Table columns: `(stream_key <VARCHAR2(512)|VARCHAR(512)> PRIMARY KEY, cursor_payload <CLOB|TEXT> NOT NULL, next_event_id <NUMBER(19)|BIGINT> NOT NULL, version <NUMBER(19)|BIGINT> NOT NULL)` (`VARCHAR2(512)`, `CLOB`, and `NUMBER(19)` on Oracle; `VARCHAR(512)`, `TEXT`, and `BIGINT` on PostgreSQL, SQLite, and DuckDB).
- `SyncSQLCheckpointStore.load(self, stream_key: str, /) -> CheckpointT | None` and `AsyncSQLCheckpointStore.load(self, stream_key: str, /) -> CheckpointT | None` accept a positional-only `stream_key` so instances structurally satisfy adapter protocols with different key parameter names (`table_key: str, /`) under `mypy --strict` and `pyright`. `load()` validates that the DB row columns (`next_event_id`, `version`) match the decoded JSON `cursor_payload` fields and raises `DataError` on any divergence.
- Dialect auto-resolution inspects `getattr(getattr(driver, "config", None), "dialect_tag", 0)` against `ORACLE_DIALECT_TAG`, `POSTGRES_DIALECT_TAG`, `SQLITE_DIALECT_TAG`, `DUCKDB_DIALECT_TAG` (zero adapter imports in `db/driver/change_stream.py`), with explicit `dialect: SQLCheckpointDialect | None = None` override.
- **Oracle (`:1`)**: idempotent DDL handles `ORA-00955` (table exists); initial create runs `INSERT INTO <table> (stream_key, cursor_payload, next_event_id, version) VALUES (:1, :2, :3, 1)` catching `IntegrityError` -> conflict; CAS update runs `UPDATE <table> SET cursor_payload = :1, next_event_id = :2, version = version + 1 WHERE stream_key = :3 AND version = :4 AND next_event_id <= :5` asserting `rowcount == 1` (else conflict).
- **PostgreSQL (`$1`)**: `CREATE TABLE IF NOT EXISTS`; initial create uses `INSERT ... ON CONFLICT (stream_key) DO NOTHING RETURNING version`; CAS update uses `UPDATE ... WHERE stream_key = $1 AND version = $4 AND next_event_id <= $3 RETURNING version`.
- **SQLite & DuckDB (`?`)**: `CREATE TABLE IF NOT EXISTS`; initial create uses `INSERT INTO <table> ... VALUES (?, ?, ?, 1)` catching `IntegrityError` (or `ON CONFLICT (stream_key) DO NOTHING` + `rowcount == 1`); CAS update uses `UPDATE <table> SET cursor_payload = ?, next_event_id = ?, version = version + 1 WHERE stream_key = ? AND version = ? AND next_event_id <= ?` asserting `rowcount == 1`.

#### Object-Store ETag-CAS Contract
- Normalized key: `f"{prefix.rstrip('/')}/{stream_key}.json"` (rejecting `..`, leading `/`, `\x00`, or empty keys with `ImproperConfigurationError` / `ValueError`).
- Tracks `(version, etag)` per `stream_key` under a lock, updated on `load(self, stream_key: str, /)` and `save()` (`PutResult.etag`).
- `load(self, stream_key: str, /)` executes a bounded 3-retry `head(key) -> get(key) -> head(key)` ETag consistency verification loop (returning `None` on `FileNotFoundError`), recording `(loaded.version, etag)` only when pre-get and post-get ETags match and failing closed with `CheckpointConflictError` if ETags keep mutating across all 3 retries so mismatched payload bytes are never paired with a stale ETag.
- `expected is None`: `put(key, payload, content_type="application/json", if_not_exists=True)` -> `FileExistsError` or `PreconditionError` raises `CheckpointConflictError`.
- `expected is not None`: requires a tracked ETag matching `expected.version` (missing tracked ETag fails closed with `CheckpointConflictError`, never issuing an unconditional overwrite); calls `put(key, payload, content_type="application/json", if_match=etag)` -> `PreconditionError` or `FileExistsError` raises `CheckpointConflictError`.

#### Sync/Async Polling & Oracle Wiring Contract
- `AsyncPollingChangeStreamSource._commit_batch(token)` allows returning `Awaitable[None] | None`; `poll_once()` and `stream()` await the return value when `inspect.isawaitable(result)`.
- `OracleCheckpointStore` and `AsyncOracleCheckpointStore` protocols declare positional-only `load(self, table_key: str, /) -> OracleCheckpoint | None` (matching positional-only `stream_key: str, /` on `Sync/AsyncSQLCheckpointStore` and `Sync/AsyncObjectStoreCheckpointStore`) and `save(self, checkpoint, *, expected) -> OracleCheckpoint`.
- Parameterize `_OracleChangeStreamBase[DriverT, StoreT]` over `StoreT`: `SyncOracleChangeStreamSource` binds `OracleCheckpointStore` and `AsyncOracleChangeStreamSource` binds `OracleCheckpointStore | AsyncOracleCheckpointStore` so `mypy --strict` and `pyright` pass cleanly while awaiting store operations via `_maybe_await` across `_load_initial_checkpoint_async`, `_anchor_baseline_async`, and `_commit_batch`.

### Non-Goals / Out-of-Scope

- No replacement or removal of existing `SQLPostgresCheckpointStore` in `python/vertebra/db/adapters/postgres/change_stream.py` (PostgreSQL logical replication keeps its specialized 4-tuple `IdentityKey` + `commit_end_lsn` store).
- No changes to Rust `crates/vertebra-storage` (`PutMode::Create` and `PutMode::Update` already exist on `main`).
- No live Docker/Oracle server requirement for unit tests (real SQLite, DuckDB, and `memory://` / `LocalConfig` object stores run locally in unit tests alongside Oracle/PostgreSQL dialect contract doubles).

### Failure Modes & Invariants

- **No Silent Overwrites**: Object-store checkpoint updates without a verified tracked ETag MUST fail closed with `CheckpointConflictError`; SQL updates affecting `0` rows MUST fail closed with `CheckpointConflictError`.
- **Single-Writer Fencing**: Under concurrent multi-thread or multi-task writers attempting the same version transition, exactly one writer succeeds and all remaining writers receive `CheckpointConflictError` (or adapter-specific subclass).
- **Generic DB Purity**: `python/vertebra/db/driver/change_stream.py` MUST NOT import from `vertebra.db.adapters.*` or perform runtime imports of optional `vertebra.storage._native`.
- **Save-After-Publish Crash Safety**: When a consumer crashes before checkpoint commit, restart resumes from the last committed checkpoint without losing events; once a batch is flushed and its checkpoint commits, restart skips already-committed events and never duplicates them.

## 3. Documentation & OKF Knowledge Plan

Status: [1/1 files documented]

| Target File | Kind | Task | Summary of Update |
| --- | --- | --- | --- |
| `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md` | OKF | `ch14:t03` | Document `CheckpointConflictError`, `DurableCheckpoint`, `Sync/AsyncSQLCheckpointStore`, `Sync/AsyncObjectStoreCheckpointStore`, and sync/async polling + Oracle checkpoint wiring in present tense. |

## 4. Requirement-to-Task Traceability Matrix

| Req ID | Task ID | Verification Strategy |
| --- | --- | --- |
| `C01` | `ch14:t01` | Unit tests on real SQLite/DuckDB + PostgreSQL (`$1`) and Oracle (`:1`) SQL doubles covering DDL, canonical JSON cursor round-trip, monotonicity, `IntegrityError`/`rowcount == 0` conflicts, and concurrent CAS races |
| `C02` | `ch14:t02` | Unit tests on real `SyncObjectStore("memory://")`, `AsyncObjectStore("memory://")`, and `LocalConfig` covering `if_not_exists=True`, `if_match=etag`, concurrent two-writer races, missing-ETag fail-closed, and key validation |
| `C03`, `C04` | `ch14:t03` | Sync/async `OracleChangeStream` + generic polling `ChangeFeed` tests with both durable stores, simulated crash-restart Parquet flush tests asserting zero duplicates/gaps, plus `ruff`, `mypy`, `pyright`, and OKF validation |

## 5. Implementation Plan

- [x] [b6340af] `ch14:t01` — Add dialect-neutral `SyncSQLCheckpointStore` and `AsyncSQLCheckpointStore` with canonical JSON payloads and atomic CAS (`tasks/t01-dialect-neutral-sql-checkpoint-stores.md`)
- [x] [b6340af] `ch14:t02` — Add ETag-CAS `SyncObjectStoreCheckpointStore` and `AsyncObjectStoreCheckpointStore` over `SyncObjectStore` / `AsyncObjectStore` (`tasks/t02-etag-cas-object-store-checkpoint-stores.md`)
- [x] [b6340af] `ch14:t03` — Wire durable stores into `OracleChangeStream` and polling `ChangeFeed`s, add Parquet crash-recovery tests, and update OKF CDC docs (`tasks/t03-change-stream-wiring-crash-tests-and-docs.md`)

### Fast Chapter Check (`< 60s`)

```bash
uv run --no-sync ruff check python/vertebra/db/driver/change_stream.py python/vertebra/db/driver/__init__.py python/vertebra/db/__init__.py python/vertebra/db/adapters/oracle/change_stream.py python/vertebra/db/adapters/oracle/__init__.py tests/unit/db/test_cdc.py && uv run --no-sync mypy python/vertebra/db/driver/change_stream.py python/vertebra/db/adapters/oracle/change_stream.py tests/unit/db/test_cdc.py && uv run --no-sync pyright python/vertebra/db/driver/change_stream.py python/vertebra/db/adapters/oracle/change_stream.py && uv run --no-sync pytest tests/unit/db/test_cdc.py -q --tb=short && make review-check
```

At PR closeout, run `flow okf validate --strict --json` and `uv run --no-sync python tools/scripts/check_extras.py` per [`knowledge/workflow.md`](../../../../knowledge/workflow.md).

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 2`, `plan_commit: "9e85026a8"`, `last_verified_checkpoint: "b6340af54"`, `last_reviewed_commit: "b6340af54"`).
- **Progress**: `3/3` tasks completed (`b6340af54`); independently audited (2/2 `APPROVE`), 134/134 `tests/unit/db/test_cdc.py` tests passing alongside Ruff, mypy, pyright, `check_extras.py`, `flow okf validate`, and `make review-check`.

[^py-cdc-stream]: `python/vertebra/db/driver/change_stream.py::BasePollingChangeStreamSource` — Polling change-stream bases, CAS validation, and in-memory checkpoint stores.
[^py-cdc-feed]: `python/vertebra/db/cdc.py::ChangeFeed` — Engine-neutral `ChangeFeed` spill hydration and `flush_to_parquet`.
[^py-oracle-cdc]: `python/vertebra/db/adapters/oracle/change_stream.py::SyncOracleChangeStreamSource` — Oracle Flashback change stream and `OracleCheckpointStore` contract.
[^py-pg-cdc]: `python/vertebra/db/adapters/postgres/change_stream.py::SQLPostgresCheckpointStore` — Reference SQL optimistic CAS checkpoint pattern for PostgreSQL CDC.
[^py-storage-sync]: `python/vertebra/storage/_sync.py::SyncObjectStore` — `SyncObjectStore` conditional `put(if_not_exists, if_match)` and `head(etag)` API.
[^py-storage-async]: `python/vertebra/storage/_async.py::AsyncObjectStore` — `AsyncObjectStore` conditional `put(if_not_exists, if_match)` and `head(etag)` API.
[^rs-storage-engine]: `crates/vertebra-storage/src/store/engine.rs::ObjectStoreEngine` — Native `PutMode::Create` and `PutMode::Update` ETag enforcement.
[^py-cdc-tests]: `tests/unit/db/test_cdc.py` — CDC unit test harness covering polling change streams and `ChangeFeed`.
[^okf-cdc]: `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md` — OKF knowledge chapter documenting CDC feeds and checkpoint stores.
