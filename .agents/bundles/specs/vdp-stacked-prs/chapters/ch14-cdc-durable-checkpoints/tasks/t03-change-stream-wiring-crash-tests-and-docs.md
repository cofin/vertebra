---
type: Task
id: "ch14:t03"
chapter_id: ch14-cdc-durable-checkpoints
title: "Wire durable stores into Oracle and polling ChangeFeeds, add crash tests, and sync OKF docs"
description: "Update AsyncPollingChangeStreamSource and OracleChangeStream to cleanly await async checkpoint stores, add simulated crash-recovery Parquet flush integration tests, and update OKF query-pipeline-cdc-and-tenancy.md."
status: stable
state: completed
priority: P2
verification_strategy: integration_acceptance
worksheet_format: full
depends_on:
  - "ch14:t01"
  - "ch14:t02"
read_set:
  - python/vertebra/db/driver/change_stream.py
  - python/vertebra/db/cdc.py
  - python/vertebra/db/adapters/oracle/change_stream.py
  - python/vertebra/db/adapters/oracle/__init__.py
  - python/vertebra/db/adapters/mssql/change_stream.py
  - python/vertebra/db/adapters/mysql/change_stream.py
  - tests/unit/db/test_cdc.py
  - .agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md
files:
  - python/vertebra/db/driver/change_stream.py
  - python/vertebra/db/adapters/oracle/change_stream.py
  - python/vertebra/db/adapters/oracle/__init__.py
  - .agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md
tests:
  - tests/unit/db/test_cdc.py
estimated_loc: 380
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "b6340af54"
sources:
  - id: py-cdc-stream
    resource: repo:python/vertebra/db/driver/change_stream.py::AsyncPollingChangeStreamSource
    title: "Async polling change-stream source with _commit_batch hook"
  - id: py-cdc-feed
    resource: repo:python/vertebra/db/cdc.py::ChangeFeed
    title: "ChangeFeed.flush_to_parquet and replay cursor management"
  - id: py-oracle-cdc
    resource: repo:python/vertebra/db/adapters/oracle/change_stream.py::AsyncOracleChangeStreamSource
    title: "Oracle sync/async Flashback change-stream sources and OracleCheckpointStore"
  - id: py-oracle-init
    resource: repo:python/vertebra/db/adapters/oracle/__init__.py
    title: "Oracle adapter lazy export registry"
  - id: py-mssql-cdc
    resource: repo:python/vertebra/db/adapters/mssql/change_stream.py::AsyncMSSQLChangeStreamSource
    title: "Sibling AsyncPollingChangeStreamSource consumer validating backward compatibility"
  - id: py-mysql-cdc
    resource: repo:python/vertebra/db/adapters/mysql/change_stream.py::AsyncMySQLChangeStreamSource
    title: "Sibling AsyncPollingChangeStreamSource consumer validating backward compatibility"
  - id: okf-cdc
    resource: repo:.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md
    title: "OKF knowledge chapter for CDC feeds and checkpoint stores"
tags:
  - cdc
  - oracle
  - checkpoints
  - parquet
  - crash-recovery
  - okf
---

# `ch14:t03` — Wire Durable Stores into Oracle & Polling ChangeFeeds, Crash Tests & OKF Sync

## Objective & Scope Boundary

Wire `Sync/AsyncSQLCheckpointStore` and `Sync/AsyncObjectStoreCheckpointStore` cleanly into `OracleChangeStream` ([`python/vertebra/db/adapters/oracle/change_stream.py`](../../../../../../../python/vertebra/db/adapters/oracle/change_stream.py)[^py-oracle-cdc]) and generic polling `ChangeFeed` sources ([`python/vertebra/db/driver/change_stream.py`](../../../../../../../python/vertebra/db/driver/change_stream.py)[^py-cdc-stream]), add crash-recovery integration tests proving zero duplicate and zero missed rows across simulated restarts when flushing `ChangeFeed` batches to Parquet, and update [`query-pipeline-cdc-and-tenancy.md`](../../../../../knowledge/domains/data/query-pipeline-cdc-and-tenancy.md)[^okf-cdc].

In scope:
- Clean sync/async `_commit_batch` dispatch in `AsyncPollingChangeStreamSource` without breaking `AsyncMSSQLChangeStreamSource`[^py-mssql-cdc] or `AsyncMySQLChangeStreamSource`[^py-mysql-cdc].
- `AsyncOracleCheckpointStore` protocol, `OracleCheckpointConflictError` inheriting `CheckpointConflictError`, and async checkpoint load/anchor/commit support in `AsyncOracleChangeStreamSource` alongside sync durable store support in `SyncOracleChangeStreamSource`.
- Convenience constructors or helpers wiring `OracleCheckpoint` monotonicity (`scn` non-regression) and `OracleCheckpointConflictError` with `Sync/AsyncSQLCheckpointStore` and `Sync/AsyncObjectStoreCheckpointStore`.
- End-to-end crash-recovery integration tests in `tests/unit/db/test_cdc.py` flushing `ChangeFeed` batches to Parquet via `ChangeFeed.flush_to_parquet`[^py-cdc-feed].
- Present-tense OKF update to `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md`.

Out of scope:
- Rewriting PostgreSQL's `SQLPostgresCheckpointStore` or adding live Docker Oracle tests.

## Bounded Read Manifest

- `python/vertebra/db/driver/change_stream.py` — `SyncPollingChangeStreamSource`, `AsyncPollingChangeStreamSource`, and new durable stores from `ch14:t01`–`ch14:t02`.
- `python/vertebra/db/cdc.py` — `ChangeFeed`, `ChangeEvent`, `flush_to_parquet`.
- `python/vertebra/db/adapters/oracle/change_stream.py` and `__init__.py` — `OracleCheckpoint`, `OracleCheckpointStore`, `OracleCheckpointConflictError`, `SyncOracleChangeStreamSource`, `AsyncOracleChangeStreamSource`.
- `python/vertebra/db/adapters/{mssql,mysql}/change_stream.py` — Verify sibling `AsyncPollingChangeStreamSource` subclasses stay type-safe and unaffected.
- `tests/unit/db/test_cdc.py` — Existing Oracle and polling CDC test patterns.
- `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md` — OKF chapter to synchronize.

## Symbol & Signature Contracts

Reference shared architecture in [`spec.md`](../spec.md):

- **`python/vertebra/db/driver/change_stream.py`**:
  - Add helper `async def _maybe_await[T](value: T | Awaitable[T]) -> T` (using `inspect.isawaitable`).
  - Update `AsyncPollingChangeStreamSource._commit_batch(self, token: CommitTokenT) -> Awaitable[None] | None` and await its result in both `poll_once()` and `stream()` when awaitable so subclasses with sync `_commit_batch` (`AsyncMSSQLChangeStreamSource`, `AsyncMySQLChangeStreamSource`) remain 100% compatible while subclasses backed by `AsyncSQLCheckpointStore` or `AsyncObjectStoreCheckpointStore` commit asynchronously without blocking the event loop.
- **`python/vertebra/db/adapters/oracle/change_stream.py`**:
  - Change `OracleCheckpointConflictError(SerializationFailure)` to `OracleCheckpointConflictError(CheckpointConflictError)` (preserving `SerializationFailure` subclassing and SQLSTATE `40001`).
  - Make `OracleCheckpointStore.load(self, table_key: str, /) -> OracleCheckpoint | None` (and `MemoryOracleCheckpointStore.load(self, table_key: str, /) -> OracleCheckpoint | None`) positional-only and add `@runtime_checkable class AsyncOracleCheckpointStore(Protocol)` defining `async def load(self, table_key: str, /) -> OracleCheckpoint | None` and `async def save(self, checkpoint: OracleCheckpoint, *, expected: OracleCheckpoint | None) -> OracleCheckpoint`, matching positional-only `stream_key: str, /` on `Sync/AsyncSQLCheckpointStore` and `Sync/AsyncObjectStoreCheckpointStore`.
  - Parameterize `_OracleChangeStreamBase[DriverT, StoreT]` over `StoreT` (`BasePollingChangeStreamSource[DriverT, OracleChangeConfig, OracleCheckpoint, StoreT]`) so `SyncOracleChangeStreamSource` binds `StoreT = OracleCheckpointStore` (`_OracleChangeStreamBase[_SyncOracleSelectDriver, OracleCheckpointStore]`) and `AsyncOracleChangeStreamSource` binds `StoreT = OracleCheckpointStore | AsyncOracleCheckpointStore` (`_OracleChangeStreamBase[_AsyncOracleSelectDriver, OracleCheckpointStore | AsyncOracleCheckpointStore]`), passing `mypy --strict` and `pyright` cleanly with zero override or protocol incompatibilities.
  - Add async counterparts `_load_initial_checkpoint_async`, `_anchor_baseline_async`, and async `_commit_batch` on `AsyncOracleChangeStreamSource` using `_maybe_await` so BOTH sync (`MemoryOracleCheckpointStore`, `SyncSQLCheckpointStore`, `SyncObjectStoreCheckpointStore`) and async (`AsyncSQLCheckpointStore`, `AsyncObjectStoreCheckpointStore`) checkpoint stores work seamlessly.
  - Export `AsyncOracleCheckpointStore` in `python/vertebra/db/adapters/oracle/change_stream.py` and `python/vertebra/db/adapters/oracle/__init__.py`[^py-oracle-init].

## Edge Cases & Error Semantics

- **Crash Before Commit vs After Commit**:
  - If a consumer crashes after yielding events (or mid-Parquet write) BEFORE `_commit_batch` completes, the durable checkpoint remains at the prior SCN/cursor; on restart, the fresh source replays the uncommitted window so zero rows are missed.
  - Once Parquet flush succeeds and `_commit_batch` persists the advanced checkpoint, a crash and restart resumes strictly AFTER the committed cursor (`checkpoint.scn + 1` for Oracle, next sequence ID for generic polling feeds), guaranteeing zero duplicate rows in subsequent Parquet batches.
- **Event ID Continuity Across Restarts**: On restart, `_load_initial_checkpoint` / `_load_initial_checkpoint_async` calls `_sync_feed_cursor(loaded.next_event_id)` so newly published `ChangeEvent.event_id` values continue monotonically above previously flushed Parquet `event_id`s.
- **Split-Brain Stale Writer After Restart**: If a crashed worker recovers late with an old in-memory checkpoint while a replacement worker has already advanced the durable store, the stale worker's `_commit_batch` fails closed with `CheckpointConflictError` / `OracleCheckpointConflictError` without corrupting the store.
- **Backward Compatibility**: All existing tests in `tests/unit/db/test_cdc.py` for MSSQL, MySQL, MongoDB, Oracle, and Spanner continue passing unchanged.

## Public-Seam Test Blueprint

In `tests/unit/db/test_cdc.py`:
- **Oracle Sync & Async Durable Wiring**:
  - Wire `SyncOracleChangeStreamSource` with `SyncSQLCheckpointStore` (SQLite) and `SyncObjectStoreCheckpointStore` (`memory://`), and wire `AsyncOracleChangeStreamSource` with `AsyncSQLCheckpointStore` (SQLite) and `AsyncObjectStoreCheckpointStore` (`memory://`); verify multi-poll SCN advancement, baseline anchoring, reload on a fresh instance, and `CheckpointConflictError` on concurrent writer fencing.
- **Simulated Crash-Recovery with Parquet Batch Flushes**:
  - Build a multi-batch change stream pipeline (covering both `SyncOracleChangeStreamSource` / `AsyncOracleChangeStreamSource` AND a concrete generic `SyncPollingChangeStreamSource` / `AsyncPollingChangeStreamSource` backed by `DurableCheckpoint`):
    1. Poll batch 1 -> flush `ChangeFeed.flush_to_parquet("cdc/batch-001.parquet")` to `SyncObjectStore("memory://")` -> commit checkpoint (`v1`).
    2. Inject crash during batch 2 BEFORE checkpoint commit (discarding the source instance and recreating it against the same durable SQLite store / `memory://` object store).
    3. Restart fresh source -> poll batch 2 again -> flush `cdc/batch-002.parquet` -> commit checkpoint (`v2`).
    4. Crash AFTER `v2` commit -> restart fresh source -> poll batch 3 -> flush `cdc/batch-003.parquet` -> commit checkpoint (`v3`).
    5. Read all 3 flushed Parquet files via `pyarrow.parquet.read_table`, concatenate all rows, and assert: exact set of expected source rows with ZERO duplicates and ZERO missed rows, strictly increasing `event_id`s across restart boundaries, and stale-worker fencing on an obsolete instance.
- **OKF Sync Verification**: Update `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md` truth block, Section 3 table, and `sources:` / footnotes in present tense.

## Verification

```bash
uv run --no-sync ruff check python/vertebra/db/driver/change_stream.py python/vertebra/db/adapters/oracle/change_stream.py python/vertebra/db/adapters/oracle/__init__.py tests/unit/db/test_cdc.py && uv run --no-sync mypy python/vertebra/db/driver/change_stream.py python/vertebra/db/adapters/oracle/change_stream.py tests/unit/db/test_cdc.py && uv run --no-sync pyright python/vertebra/db/driver/change_stream.py python/vertebra/db/adapters/oracle/change_stream.py && uv run --no-sync pytest tests/unit/db/test_cdc.py -q --tb=short && make review-check
```

At PR closeout, run `flow okf validate --strict --json`.

## Acceptance Criteria

1. `SyncOracleChangeStreamSource`, `AsyncOracleChangeStreamSource`, `SyncPollingChangeStreamSource`, and `AsyncPollingChangeStreamSource` work cleanly with both SQL and object-store durable checkpoint stores (sync and async).
2. Simulated crash-recovery tests flushing `ChangeFeed` batches to Parquet pass with zero duplicate rows, zero missed rows, monotonic `event_id` continuity, and fail-closed stale-writer fencing.
3. All existing tests in `tests/unit/db/test_cdc.py` pass with zero regressions, and `ruff`, `mypy`, `pyright`, `make review-check`, and `flow okf validate --strict --json` pass cleanly.
4. `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md` accurately reflects the durable checkpoint stores in present tense.

## Notes & Discoveries

- `AsyncMSSQLChangeStreamSource` and `AsyncMySQLChangeStreamSource` currently override `_commit_batch(self, token) -> None` synchronously; making `AsyncPollingChangeStreamSource._commit_batch` return `Awaitable[None] | None` and awaiting when awaitable avoids breaking sibling adapters while enabling full async I/O checkpoint persistence.

[^py-cdc-stream]: `python/vertebra/db/driver/change_stream.py::AsyncPollingChangeStreamSource` — Async polling change-stream source with `_commit_batch` hook.
[^py-cdc-feed]: `python/vertebra/db/cdc.py::ChangeFeed` — `ChangeFeed.flush_to_parquet` and replay cursor management.
[^py-oracle-cdc]: `python/vertebra/db/adapters/oracle/change_stream.py::AsyncOracleChangeStreamSource` — Oracle sync/async Flashback change-stream sources and `OracleCheckpointStore`.
[^py-oracle-init]: `python/vertebra/db/adapters/oracle/__init__.py` — Oracle adapter lazy export registry.
[^py-mssql-cdc]: `python/vertebra/db/adapters/mssql/change_stream.py::AsyncMSSQLChangeStreamSource` — Sibling `AsyncPollingChangeStreamSource` consumer validating backward compatibility.
[^py-mysql-cdc]: `python/vertebra/db/adapters/mysql/change_stream.py::AsyncMySQLChangeStreamSource` — Sibling `AsyncPollingChangeStreamSource` consumer validating backward compatibility.
[^okf-cdc]: `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md` — OKF knowledge chapter for CDC feeds and checkpoint stores.
