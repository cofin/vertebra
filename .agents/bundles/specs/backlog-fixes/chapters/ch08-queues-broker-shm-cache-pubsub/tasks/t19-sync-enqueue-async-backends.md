---
type: Task
id: "ch08:t19"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Support synchronous enqueue on async-only queue backends (#493)"
description: "Bridge enqueue_sync_with_options onto a dedicated worker loop when a backend is async-only and add SharedQueueBackend.enqueue_sync."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch08:t10"
  - "ch08:t18"
read_set:
  - "src/py/vertebra/framework/queues/service/enqueue.py:149-192"
  - "src/py/vertebra/framework/queues/service/enqueue.py:260-267"
  - "src/py/vertebra/framework/queues/backends/core.py:106-126"
  - "src/py/tests/unit/framework/test_queue_task_api_and_di.py:1-80"
files:
  - src/py/vertebra/framework/queues/service/enqueue.py
  - src/py/vertebra/framework/queues/backends/core.py
tests:
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/framework/test_queue_task_api_and_di.py
estimated_loc: 95
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: enqueue-svc
    resource: "repo:src/py/vertebra/framework/queues/service/enqueue.py::enqueue_sync_with_options"
    title: "Synchronous queue enqueue dispatch"
  - id: shm-backend
    resource: "repo:src/py/vertebra/framework/queues/backends/core.py::SharedQueueBackend"
    title: "SharedQueueBackend enqueue implementation"
tags:
  - queues
  - sync-enqueue
  - async-bridge
  - issue-493
completed_at: 2026-12-16T22:20:56Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#493` so calling synchronous `enqueue_sync()` on a `QueueService` or `Task` backed by an async-only queue backend succeeds cleanly. This covers custom async-only backends and `SharedQueueBackend` without raising `UnsupportedBackendError` or deadlocking when an event loop runs elsewhere[^enqueue-svc][^shm-backend].

Scope boundaries:
- Do not change `SharedQueue` capacity or spill yet (owned by `ch08:t20`–`ch08:t21`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/service/enqueue.py:149-192` — `enqueue_sync_with_options`[^enqueue-svc]
- `src/py/vertebra/framework/queues/service/enqueue.py:260-267` — `_enqueue_via_store`[^enqueue-svc]
- `src/py/vertebra/framework/queues/backends/core.py:106-126` — `SharedQueueBackend.enqueue`[^shm-backend]
- `src/py/tests/unit/framework/test_queue_task_api_and_di.py:1-80` — `Task.enqueue_sync` test setup

## Symbol & Signature Contracts

1. **`src/py/vertebra/framework/queues/backends/core.py`**:
   - Add `def enqueue_sync(self, envelope: TaskEnvelope) -> TaskEnvelope` on `SharedQueueBackend` performing the exact same synchronous SHM `cas_record`/`put_record`/`_emit_wakeup` operations as `enqueue` (since `SharedQueue` calls are already synchronous), and delegate `async def enqueue` to `enqueue_sync`.
2. **`src/py/vertebra/framework/queues/service/enqueue.py`**:
   - In `_enqueue_via_store(backend, envelope) -> TaskEnvelope`:
     - First try `sync_store = getattr(backend, "sync_store", None) or getattr(backend, "_sync_store", None)` or a synchronous `store.enqueue`.
     - If no synchronous store path exists and `callable(getattr(backend, "enqueue", None))`, run `backend.enqueue(envelope)` on a dedicated background event loop and return the resolved `TaskEnvelope`. Use a worker-thread `asyncio.run(...)` helper when another event loop is active, or direct `asyncio.run(...)` when no loop is running on the caller thread.
     - Raise `UnsupportedBackendError` only if neither `enqueue_sync`, a sync `store.enqueue`, nor an async `enqueue` exists.

## Edge Cases & Error Semantics

- **Running event loop on caller thread or another thread**: Offloading `asyncio.run(backend.enqueue(envelope))` to a dedicated worker thread (`concurrent.futures.ThreadPoolExecutor` or `threading.Thread` with explicit exception propagation) avoids `RuntimeError: asyncio.run() cannot be called from a running event loop` and prevents deadlocks against loops running in other threads.
- **Reservation rollback on error**: If the async backend `enqueue` raises, `enqueue_sync_with_options` still calls `identity.rollback_reservation_sync(...)` and re-raises the original exception.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/framework/test_queue_backends_and_channels.py`**: Verify `SharedQueueBackend.enqueue_sync` and async-only `QueueBackend` sync `enqueue_sync_with_options` round-trips, plus error propagation and reservation rollback on failure.
- **`src/py/tests/unit/framework/test_queue_task_api_and_di.py`**: Add `@pytest.mark.parametrize` test calling `task.enqueue_sync(...)` against an async-only backend both outside an event loop and from a sync thread while an `asyncio` loop runs on another thread.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/queues/service/enqueue.py src/py/vertebra/framework/queues/backends/core.py src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/framework/test_queue_task_api_and_di.py`
- `uv run --no-sync mypy src/py/vertebra/framework/queues/service/enqueue.py src/py/vertebra/framework/queues/backends/core.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/framework/test_queue_task_api_and_di.py -q --tb=short`

## Acceptance Criteria

- Calling `enqueue_sync()` on async-only backends and `SharedQueueBackend` succeeds without event-loop errors or deadlocks.
- Ruff, Mypy, and targeted pytest pass.

## Notes & Discoveries

- `SharedQueueBackend` uses synchronous PyO3 `SharedQueue` primitives internally, so `enqueue_sync` avoids event-loop dispatch entirely.
- `_enqueue_via_store` checks `sync_store`, `_sync_store`, and `store` for a synchronous `enqueue` callable before bridging `backend.enqueue(envelope)` via `_run_enqueue_coro_sync`, which runs `asyncio.run(...)` directly when no loop is active on the caller thread and offloads to a single-worker `ThreadPoolExecutor` when the caller thread has an active loop.
- Caveat: async-only backends bridged by `_run_enqueue_coro_sync` execute on a fresh `asyncio` loop, so `backend.enqueue` implementations must not capture primitives bound to a different running event loop.
- Repo-wide `make lint-py` hit 23 pre-existing `mypy` errors in 4 unrelated/pre-existing test lines (`test_sql_queue_base.py`, `oracle/test_queue.py`, `test_queues.py`, and pre-existing lines 351/504/2779 in `test_queue_backends_and_channels.py`), while Ruff, targeted Mypy, Pyright on the modified source files and `test_queue_task_api_and_di.py`, and all 221 targeted tests passed.
