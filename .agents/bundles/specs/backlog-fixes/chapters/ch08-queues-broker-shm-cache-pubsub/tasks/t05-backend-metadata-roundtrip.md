---
type: Task
id: "ch08:t05"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Round-trip job metadata across SQL, memory, and RESP stream queue backends (#488)"
description: "Propagate TaskEnvelope.metadata through envelope_to_queue_entry, _entry_to_task_record, MemoryQueueBackend, and RESPStreamQueueBackend."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch08:t02"
read_set:
  - "src/py/vertebra/framework/queues/backends/sql.py:41-87"
  - "src/py/vertebra/framework/queues/backends/sql.py:526-546"
  - "src/py/vertebra/framework/queues/backends/memory.py:79-96"
  - "src/py/vertebra/framework/queues/backends/resp.py:290-360"
  - "src/py/tests/unit/framework/test_queue_backends_and_channels.py:1-80"
files:
  - src/py/vertebra/framework/queues/backends/sql.py
  - src/py/vertebra/framework/queues/backends/memory.py
  - src/py/vertebra/framework/queues/backends/resp.py
tests:
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
estimated_loc: 120
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: sql-backend
    resource: "repo:src/py/vertebra/framework/queues/backends/sql.py::envelope_to_queue_entry"
    title: "SQL queue backend envelope and record conversions"
  - id: mem-backend
    resource: "repo:src/py/vertebra/framework/queues/backends/memory.py::MemoryQueueBackend"
    title: "In-memory queue backend"
  - id: resp-backend
    resource: "repo:src/py/vertebra/framework/queues/backends/resp.py::RESPStreamQueueBackend"
    title: "RESP stream queue backend"
tags:
  - queues
  - metadata
  - backends
  - issue-488
completed_at: 2026-12-16T21:26:59Z
blocked_reason: null
---

## Objective & Scope Boundary

Ensure job `metadata` round-trips identically through `TaskEnvelope`, `QueueEntry`, and `TaskRecord` in `_SqlQueueBackendBase` (`backends/sql.py`), `MemoryQueueBackend` (`backends/memory.py`), and `RESPStreamQueueBackend` (`backends/resp.py`) for issue `#488`[^sql-backend][^mem-backend][^resp-backend].

Scope boundaries:
- `SharedQueueBackend` (`backends/core.py`) metadata and cancel handling live in `ch08:t10` to avoid concurrent edits to `core.py`.
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/backends/sql.py:41-87` — `envelope_to_queue_entry` and `decode_entry_envelope`[^sql-backend]
- `src/py/vertebra/framework/queues/backends/sql.py:526-546` — `_entry_to_task_record`[^sql-backend]
- `src/py/vertebra/framework/queues/backends/memory.py:79-96` — `MemoryQueueBackend.enqueue_sync` `TaskRecord` creation[^mem-backend]
- `src/py/vertebra/framework/queues/backends/resp.py:290-360` — `RESPStreamQueueBackend` stream encoding/decoding[^resp-backend]
- `src/py/tests/unit/framework/test_queue_backends_and_channels.py:1-80` — backend test harness

## Contracts & Edge Cases

1. **`backends/sql.py`**:
   - Pass `metadata=dict(envelope.metadata)` inside `envelope_to_queue_entry`.
   - In `decode_entry_envelope`, merge `entry.metadata` when `env.metadata` is empty (so store-level metadata updates are reflected on claimed envelopes).
   - Populate `metadata=dict(entry.metadata or env.metadata)` on `TaskRecord` in `_entry_to_task_record`.
2. **`backends/memory.py`**:
   - Copy `metadata=dict(envelope.metadata)` onto `TaskRecord` in `enqueue_sync` and preserve `envelope.metadata` across claim, nack retry, release, and `replay_dlq`.
3. **`backends/resp.py`**:
   - Preserve `envelope.metadata` inside serialized envelope stream payloads and populate `TaskRecord(metadata=dict(env.metadata))` in `get_task` and `list_tasks`.

## Test Matrix

- `src/py/tests/unit/framework/test_queue_backends_and_channels.py`: Add `@pytest.mark.parametrize` test across `memory://`, `sqlite://`, and `redis://`/`valkey://` (using test doubles) verifying `TaskEnvelope.metadata` round-trips identically through `enqueue`, `dequeue`, `get_task`, and `list_tasks`, and defaults to `{}` when omitted.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/queues/backends/sql.py src/py/vertebra/framework/queues/backends/memory.py src/py/vertebra/framework/queues/backends/resp.py src/py/tests/unit/framework/test_queue_backends_and_channels.py`
- `uv run --no-sync mypy src/py/vertebra/framework/queues/backends/sql.py src/py/vertebra/framework/queues/backends/memory.py src/py/vertebra/framework/queues/backends/resp.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short`

## Acceptance Criteria

- Job `metadata` survives `enqueue -> dequeue -> get_task -> list_tasks` across SQL, memory, and RESP backends.
- Ruff, Mypy, and targeted pytest suites pass.

## Notes & Discoveries

- `MemoryQueueBackend.enqueue_sync` copies `metadata=dict(envelope.metadata)` onto both the stored `TaskEnvelope` and `TaskRecord` so caller dictionary mutations after enqueue do not leak into subsequent `dequeue`, `release`, `nack`, or `replay_dlq` calls.
- `decode_entry_envelope` overlays non-empty `entry.metadata` onto `env.metadata`, and `_entry_to_task_record` sets `TaskRecord(metadata=dict(env.metadata))` so `TaskRecord.metadata` and `TaskRecord.envelope.metadata` stay consistent across stores with `metadata` columns, `QueueExtraColumn`, and legacy schemas.
- `test_queue_backends_roundtrip_job_metadata` uses `create_backend_by_url` test doubles (`memory://`, `postgres://fake`, `oracle://fake`, `redis://`, `valkey://`) instead of `sqlite://` because `SQLiteQueueStore` `metadata` persistence is owned by `ch08:t03` and `SQLiteQueueBackend.get_task`/`list_tasks` delegate directly to the store rather than `_entry_to_task_record`.
- Scoped `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` ran instead of global `make lint` because parallel workers are editing other files in `ch08`.
