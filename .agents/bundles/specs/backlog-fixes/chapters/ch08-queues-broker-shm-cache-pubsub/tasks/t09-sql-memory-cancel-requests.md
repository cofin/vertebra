---
type: Task
id: "ch08:t09"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Implement cooperative cancel requests and QueueHeartbeatResult in SQL and memory backends (#489)"
description: "Add heartbeat -> QueueHeartbeatResult and request_cancel/cancel_task(include_running=True) support in _SqlQueueBackendBase and MemoryQueueBackend."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch08:t05"
  - "ch08:t08"
read_set:
  - "src/py/vertebra/framework/queues/backends/sql.py:195-219"
  - "src/py/vertebra/framework/queues/backends/sql.py:408-420"
  - "src/py/vertebra/framework/queues/backends/memory.py:45-61"
  - "src/py/tests/unit/framework/test_queue_introspection_events_and_background.py:450-510"
files:
  - src/py/vertebra/framework/queues/backends/sql.py
  - src/py/vertebra/framework/queues/backends/memory.py
tests:
  - src/py/tests/unit/framework/test_queue_introspection_events_and_background.py
estimated_loc: 115
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: sql-backend
    resource: "repo:src/py/vertebra/framework/queues/backends/sql.py::_SqlQueueBackendBase"
    title: "SQL queue backend base cancel and heartbeat"
  - id: mem-backend
    resource: "repo:src/py/vertebra/framework/queues/backends/memory.py::MemoryQueueBackend"
    title: "In-memory queue backend"
tags:
  - queues
  - cancel
  - memory
  - sql-backend
  - issue-489
completed_at: 2026-12-16T21:51:49Z
blocked_reason: null
---

## Objective & Scope Boundary

Add `heartbeat() -> QueueHeartbeatResult` and `request_cancel(task_id)` support across `_SqlQueueBackendBase` (`backends/sql.py`) and `MemoryQueueBackend` (`backends/memory.py`) so SQL and memory backends report `cancel_requested_job_ids` identically to `WorkerRunner` for issue `#489`[^sql-backend][^mem-backend].

Scope boundaries:
- Do not modify `backends/resp.py` or `backends/core.py` (owned by `ch08:t10`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/backends/sql.py:195-219` — `ack` and `release` methods[^sql-backend]
- `src/py/vertebra/framework/queues/backends/sql.py:408-420` — `cancel_task`[^sql-backend]
- `src/py/vertebra/framework/queues/backends/memory.py:45-61` — `MemoryQueueBackend` `__slots__` and state[^mem-backend]
- `src/py/tests/unit/framework/test_queue_introspection_events_and_background.py:450-510` — `WorkerRunner` heartbeat cancel tests

## Contracts & Edge Cases

1. **`_SqlQueueBackendBase` (`src/py/vertebra/framework/queues/backends/sql.py`)**:
   - Add `async def heartbeat(self, envelope_or_ids: TaskEnvelope | Sequence[str], *, worker_id: str | None = None, lease_seconds: float | None = None) -> QueueHeartbeatResult` (aligned with `SQLiteQueueBackend.heartbeat` in `ch08:t08`): normalize `task_ids` from `TaskEnvelope` or `Sequence[str]`; when `store` implements `renew_claims`, await `store.renew_claims(...)`; otherwise call `store.heartbeat(...)` and synthesize `QueueHeartbeatResult(touched_job_ids=..., missed_job_ids=...)`.
   - Add `async def request_cancel(self, task_id: str) -> bool` delegating to `store.request_cancel(task_id)` when callable.
   - Update `cancel_task(self, task_id: str, include_running: bool = False) -> bool`: when `store.cancel_task` is absent, call `store.cancel(task_id)` first (if callable) to cancel queued jobs; only if `include_running` is `True` and `store.cancel(task_id)` returned `False` (or `store.cancel` is absent), call `store.request_cancel(task_id)`. When `include_running` is `False`, never call `store.request_cancel(task_id)`.
2. **`MemoryQueueBackend` (`src/py/vertebra/framework/queues/backends/memory.py`)**:
   - Track `_cancel_requested: set[str]` on in-flight task IDs; add `async def request_cancel(self, task_id: str) -> bool` (flagging active in-flight tasks and returning `True`, else `False`).
   - Add `async def heartbeat(self, envelope_or_ids: TaskEnvelope | Sequence[str], *, lease_seconds: float | None = None) -> QueueHeartbeatResult` extending `locked_until` on active `_in_flight` handles and returning `QueueHeartbeatResult` with `cancel_requested_job_ids` when flagged.
   - Clear `_cancel_requested` on `ack`, `nack`, `release`, and reclaim; update `cancel_task(..., include_running=True)` to also mark `_cancel_requested` for active tasks.

## Test Matrix

- `src/py/tests/unit/framework/test_queue_introspection_events_and_background.py`: Add `@pytest.mark.parametrize` tests covering `MemoryQueueBackend` and `_SqlQueueBackendBase` `request_cancel`, `heartbeat() -> QueueHeartbeatResult`, `WorkerRunner` cancellation, `cancel_task(task_id, include_running=False)` canceling queued jobs via `store.cancel(task_id)` without calling `request_cancel`, and `cancel_task(task_id, include_running=True)` falling through to `store.request_cancel(task_id)` when `store.cancel` returns `False`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/queues/backends/sql.py src/py/vertebra/framework/queues/backends/memory.py src/py/tests/unit/framework/test_queue_introspection_events_and_background.py`
- `uv run --no-sync mypy src/py/vertebra/framework/queues/backends/sql.py src/py/vertebra/framework/queues/backends/memory.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_introspection_events_and_background.py -q --tb=short`

## Acceptance Criteria

- `_SqlQueueBackendBase` and `MemoryQueueBackend` expose `request_cancel` and return `QueueHeartbeatResult` with `cancel_requested_job_ids` from `heartbeat()`.
- Ruff, Mypy, and targeted pytest pass.
