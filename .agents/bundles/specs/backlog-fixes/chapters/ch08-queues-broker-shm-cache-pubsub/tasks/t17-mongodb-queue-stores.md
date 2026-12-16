---
type: Task
id: "ch08:t17"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Implement MongoDB native queue stores using findOneAndUpdate (#492)"
description: "Add SyncMongoDBQueueStore and AsyncMongoDBQueueStore supporting atomic findOneAndUpdate claims, leases, unique keys, metadata, and cancel requests."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch08:t06"
read_set:
  - "src/py/vertebra/db/driver/capabilities.py:243-410"
  - "src/py/vertebra/db/adapters/mongodb/__init__.py:1-50"
  - "src/py/vertebra/db/adapters/mongodb/driver.py:105-185"
  - "src/py/vertebra/db/adapters/mongodb/driver.py:454-525"
files:
  - src/py/vertebra/db/adapters/mongodb/queue.py
  - src/py/vertebra/db/adapters/mongodb/__init__.py
tests:
  - src/py/tests/unit/db/adapters/mongodb/test_queue.py
estimated_loc: 240
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: capabilities
    resource: "repo:src/py/vertebra/db/driver/capabilities.py::SyncQueueStore"
    title: "SyncQueueStore and AsyncQueueStore protocols"
  - id: mongo-driver
    resource: "repo:src/py/vertebra/db/adapters/mongodb/driver.py::SyncMongoDBDriver"
    title: "MongoDB sync and async driver command APIs"
tags:
  - queues
  - mongodb
  - issue-492
completed_at: 2026-12-16T21:39:25Z
blocked_reason: null
---

## Objective & Scope Boundary

Implement `SyncMongoDBQueueStore` and `AsyncMongoDBQueueStore` in `src/py/vertebra/db/adapters/mongodb/queue.py` and export them from `src/py/vertebra/db/adapters/mongodb/__init__.py` for GitHub issue `#492`[^capabilities][^mongo-driver].

Scope boundaries:
- `MongoDBQueueBackend` and `mongodb://`/`mongodb+srv://` registration live in `ch08:t18`.
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/capabilities.py:243-410` — `SyncQueueStore` / `AsyncQueueStore` contracts[^capabilities]
- `src/py/vertebra/db/adapters/mongodb/__init__.py:1-50` — lazy export map
- `src/py/vertebra/db/adapters/mongodb/driver.py:105-185` — `SyncMongoDBDriver` methods[^mongo-driver]
- `src/py/vertebra/db/adapters/mongodb/driver.py:454-525` — `AsyncMongoDBDriver` methods[^mongo-driver]

## Symbol & Signature Contracts

1. **`src/py/vertebra/db/adapters/mongodb/queue.py`**:
   - Define `_BaseMongoDBQueueStore` mapping `QueueEntry` fields (including `metadata` dict and `cancel_requested: bool`) to MongoDB documents in `collection_name` (`"vertebra_queue_jobs"`), `lease_collection_name` (`"vertebra_queue_leases"`), and `unique_keys_collection_name` (`"vertebra_queue_unique_keys"`).
   - Implement `ensure_schema()` creating indexes via `createIndexes` command (`queue, status, scheduled_at_ms, lease_until_ms`, `unique_key` unique index, `lease_key` unique index).
   - Implement atomic `claim(..., limit, worker_id, lease_seconds)` and `claim_job(...)` using MongoDB `findAndModify` (`findOneAndUpdate`) sorted by `priority: -1, created_at_ms: 1` with `new: True`, handling both ready jobs and expired claims (`attempt < max_attempts`).
   - Implement full `SyncQueueStore` / `AsyncQueueStore` and `SyncQueueCancelRequestCapable` / `AsyncQueueCancelRequestCapable` methods (`enqueue`, `ack`, `nack`, `release`, `heartbeat`, `request_cancel`, `renew_claims`, `reap_stale`, `promote_scheduled`, `cancel`, `get_entry`, `list_entries`, `cleanup_terminal`, `pop_dead_letter`, `reserve_identity`, `acquire_lease`, `release_lease`, `close`/`aclose`).
2. **`src/py/vertebra/db/adapters/mongodb/__init__.py`**:
   - Export `SyncMongoDBQueueStore` and `AsyncMongoDBQueueStore`.

## Edge Cases & Error Semantics

- **Document `findOneAndUpdate` returning `None`**: When `findAndModify` returns `value: None`, stop claiming early and return collected claims.
- **Unique index conflict on `reserve_identity`**: Catch duplicate-key errors and inspect existing active reservation or atomically replace expired reservation via conditional `findAndModify`.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/db/adapters/mongodb/test_queue.py`**:
  - Add `@pytest.mark.parametrize("mode", ["sync", "async"])` tests using an in-memory MongoDB command harness implementing `findAndModify`, `insert`, `update`, `delete`, `find`, and `createIndexes` verifying atomic `findOneAndUpdate` claim fencing, `ack`, `nack`, `retry`, `release`, `metadata`, `request_cancel`, `renew_claims`, `acquire_lease`, and `reserve_identity`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb/queue.py src/py/vertebra/db/adapters/mongodb/__init__.py src/py/tests/unit/db/adapters/mongodb/test_queue.py`
- `uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb/queue.py src/py/vertebra/db/adapters/mongodb/__init__.py`
- `uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_queue.py -q --tb=short`

## Acceptance Criteria

- `SyncMongoDBQueueStore` and `AsyncMongoDBQueueStore` implement atomic `findOneAndUpdate` claims and full queue protocols.
- Ruff, Mypy, and targeted pytest pass.

## Notes & Discoveries

- Live MongoDB conformance execution requires Docker (`make db-conformance ENGINE=mongodb`); note in `ch12` if unchanged.
