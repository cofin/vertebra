---
type: Task
id: "ch03:t06"
chapter_id: ch03-broker-and-change-streams
title: "Implement SyncMongoDBChangeStreamSource and AsyncMongoDBChangeStreamSource (#416)"
description: "Add self-contained MongoDB $changeStream SyncChangeSource and AsyncChangeSource implementations with resume-token checkpoints, ChangeFeed spill, and driver entrypoints."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/driver/capabilities.py:224-240"
  - "src/py/vertebra/db/cdc.py:21-180"
  - "src/py/vertebra/db/adapters/mongodb/driver.py:263-330"
  - "src/py/vertebra/db/adapters/mongodb/driver.py:611-675"
  - "src/py/vertebra/db/adapters/mongodb/__init__.py:1-54"
files:
  - src/py/vertebra/db/adapters/mongodb/change_stream.py
  - src/py/vertebra/db/adapters/mongodb/__init__.py
  - src/py/vertebra/db/adapters/mongodb/driver.py
tests:
  - src/py/tests/unit/db/adapters/mongodb/test_change_stream.py
estimated_loc: 235
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: deeff846a
sources:
  - id: db-capabilities
    resource: "repo:src/py/vertebra/db/driver/capabilities.py::AsyncChangeSource"
    title: "SyncChangeSource and AsyncChangeSource protocols"
  - id: mongo-driver
    resource: "repo:src/py/vertebra/db/adapters/mongodb/driver.py::SyncMongoDBDriver"
    title: "MongoDB sync and async drivers"
tags:
  - mongodb
  - change-stream
  - cdc
  - issue-416
completed_at: 2026-12-17T17:20:43Z
blocked_reason: null
---

# Task ch03:t06 — Implement SyncMongoDBChangeStreamSource and AsyncMongoDBChangeStreamSource (#416)

## Objective & Scope Boundary

Implement adapter-owned `SyncMongoDBChangeStreamSource` (`SyncChangeSource`) and `AsyncMongoDBChangeStreamSource` (`AsyncChangeSource`) [^db-capabilities] in `src/py/vertebra/db/adapters/mongodb/change_stream.py` over MongoDB `$changeStream` aggregation cursors [^mongo-driver] for GitHub issue `#416`. Keep all checkpoint and `$changeStream` logic self-contained inside `mongodb/` with zero cross-adapter shared helper modules.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/capabilities.py:224-240` (`SyncChangeSource`, `AsyncChangeSource`)
- `src/py/vertebra/db/cdc.py:21-180` (`ChangeEvent`, `CDCConfig`, `ChangeFeed`)
- `src/py/vertebra/db/adapters/mongodb/driver.py:263-330` (`SyncMongoDBDriver.aggregate`)
- `src/py/vertebra/db/adapters/mongodb/driver.py:611-675` (`AsyncMongoDBDriver.aggregate`)
- `src/py/vertebra/db/adapters/mongodb/__init__.py:1-54` (lazy exports map)

## Symbol & Signature Contracts

1. **`src/py/vertebra/db/adapters/mongodb/change_stream.py`**:
   - `MongoDBChangeConfig(FrozenBaseStruct, frozen=True)` (keeping default `gc=True` because it holds mutable `dict`/`Mapping` containers): `collection: str | None = None`, `database: str | None = None`, `pipeline: tuple[Mapping[str, Any], ...] = ()`, `full_document: Literal["default", "updateLookup", "whenAvailable", "required"] = "default"`, `full_document_before_change: Literal["off", "whenAvailable", "required"] = "off"`, `resume_after: dict[str, Any] | None = None`, `start_after: dict[str, Any] | None = None`, `max_await_time_ms: int = 1000`, `batch_size: int = 100`, `reconnect: bool = True`, `max_reconnect_attempts: int = 5`, `cdc_config: CDCConfig | None = None`. Validate `max_await_time_ms >= 0`, `batch_size >= 1`, `max_reconnect_attempts >= 0`, and non-empty `collection` when provided.
   - `MongoDBCheckpoint(FrozenBaseStruct, frozen=True)` (keeping default `gc=True` because `resume_token` is a `dict[str, Any]`): `stream_key: str`, `resume_token: dict[str, Any]`, `next_event_id: int`, `version: int = 1`.
   - `MongoDBCheckpointStore` (`Protocol`) + `MemoryMongoDBCheckpointStore`: optimistic CAS `load(stream_key)` / `save(checkpoint, *, expected)`.
   - `SyncMongoDBChangeStreamSource(SyncChangeSource)` and `AsyncMongoDBChangeStreamSource(AsyncChangeSource)`:
     - `build_pipeline()` prepending `{"$changeStream": ...}` (including `resumeAfter` from checkpoint or config, `startAfter`, `fullDocument`, `fullDocumentBeforeChange`) ahead of `config.pipeline`.
     - `poll_once()` / `stream()` consuming cursor documents via `driver.aggregate(config.collection, self.build_pipeline(), database=config.database, max_time_ms=config.max_await_time_ms, batch_size=config.batch_size)`, extracting `_id` resume token, `operationType`, `ns`, `documentKey`, `fullDocument`, `fullDocumentBeforeChange`, publishing to `ChangeFeed` (supporting `ObjectStore` spill), and advancing `checkpoint` via `acknowledge()` or automatic resume-token tracking.
     - `replay_since(last_event_id)` and `close()` / `aclose()`.
2. **`src/py/vertebra/db/adapters/mongodb/driver.py` & `__init__.py`**:
   - Add `open_change_stream(self, config: MongoDBChangeConfig | None = None, checkpoint_store: MongoDBCheckpointStore | None = None, *, feed: ChangeFeed | None = None, store: SyncObjectStore | None = None)` on `SyncMongoDBDriver` (returning `SyncMongoDBChangeStreamSource`) and `AsyncMongoDBDriver` (returning `AsyncMongoDBChangeStreamSource`).
   - Export `AsyncMongoDBChangeStreamSource`, `MemoryMongoDBCheckpointStore`, `MongoDBChangeConfig`, `MongoDBCheckpoint`, `MongoDBCheckpointStore`, `SyncMongoDBChangeStreamSource` via `__all__`, `__lazy_modules__`, and `_EXPORT_MAP` in `mongodb/__init__.py`.
   - Omit `from __future__ import annotations` and inline `#` comments.

## Edge Cases & Error Semantics

- **Resume After vs Start After**: `resume_after` and `start_after` are mutually exclusive in `MongoDBChangeConfig`; reject providing both with `ImproperConfigurationError`. Once a checkpoint resume token is saved, reconnects resume with `resumeAfter` (clearing any initial `startAfter`).
- **Transient Cursor Failure**: When `reconnect=True`, transient `OperationalError` / `ConnectionError` triggers bounded reconnect using the latest resume token up to `max_reconnect_attempts`.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/db/adapters/mongodb/test_change_stream.py`**:
  - Verify `isinstance(sync_src, SyncChangeSource)` and `isinstance(async_src, AsyncChangeSource)`.
  - Exercise `build_pipeline()`, sync and async `stream()` consumption against fake MongoDB cursor drivers, resume-token checkpoint persistence and reconnect recovery, `ChangeFeed` `ObjectStore` spill, and config validation errors.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb/change_stream.py src/py/vertebra/db/adapters/mongodb/__init__.py src/py/vertebra/db/adapters/mongodb/driver.py src/py/tests/unit/db/adapters/mongodb/test_change_stream.py && uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb/change_stream.py src/py/vertebra/db/adapters/mongodb/__init__.py src/py/vertebra/db/adapters/mongodb/driver.py src/py/tests/unit/db/adapters/mongodb/test_change_stream.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_change_stream.py -q --tb=short
```

## Acceptance Criteria

- MongoDB `SyncMongoDBChangeStreamSource` and `AsyncMongoDBChangeStreamSource` satisfy `SyncChangeSource` and `AsyncChangeSource`, resume from saved `_id` tokens, and spill oversized payloads via `ChangeFeed`.
- Ruff, Mypy, and `test_change_stream.py` pass with zero errors.

## Notes & Discoveries

- Keeping `MongoDBCheckpoint` and `$changeStream` pipeline assembly inside `mongodb/change_stream.py` avoids any cross-adapter helper module.
- Unit verification ran against fake sync/async MongoDB cursor drivers and in-memory `SyncObjectStore("memory://")`; live MongoDB replica-set `$changeStream` integration was not run in this unit job.
