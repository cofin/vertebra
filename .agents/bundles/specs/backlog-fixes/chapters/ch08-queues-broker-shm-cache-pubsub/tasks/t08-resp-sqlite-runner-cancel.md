---
type: Task
id: "ch08:t08"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Add RESP request_cancel/renew_claims, SQLite QueueHeartbeatResult, and WorkerRunner renew_claims (#489)"
description: "Implement request_cancel and renew_claims in RESPQueueStoreBase, return QueueHeartbeatResult from SQLiteQueueBackend.heartbeat, and prefer renew_claims in WorkerRunner."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch08:t02"
  - "ch08:t03"
  - "ch08:t06"
  - "ch08:t07"
read_set:
  - "src/py/vertebra/db/driver/resp_queue.py:235-275"
  - "src/py/vertebra/db/driver/resp_queue.py:905-940"
  - "src/py/vertebra/framework/queues/backends/sqlite.py:248-265"
  - "src/py/vertebra/framework/queues/runner.py:750-807"
  - "src/py/vertebra/framework/queues/runner.py:933-942"
  - "src/py/tests/unit/framework/_queue_resp_doubles.py:1-120"
  - "src/py/tests/unit/db/adapters/redis_valkey/test_queue.py:95-230"
files:
  - src/py/vertebra/db/driver/resp_queue.py
  - src/py/vertebra/framework/queues/backends/sqlite.py
  - src/py/vertebra/framework/queues/runner.py
  - src/py/tests/unit/framework/_queue_resp_doubles.py
tests:
  - src/py/tests/unit/db/adapters/redis_valkey/test_queue.py
  - src/py/tests/unit/db/adapters/sqlite/test_queue.py
  - src/py/tests/unit/framework/test_queue_worker_and_scheduler.py
estimated_loc: 205
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: resp-queue
    resource: "repo:src/py/vertebra/db/driver/resp_queue.py::RESPQueueStoreBase"
    title: "RESP Lua queue store heartbeat script"
  - id: sqlite-backend
    resource: "repo:src/py/vertebra/framework/queues/backends/sqlite.py::SQLiteQueueBackend"
    title: "SQLiteQueueBackend heartbeat wrapper"
  - id: worker-runner
    resource: "repo:src/py/vertebra/framework/queues/runner.py::WorkerRunner"
    title: "WorkerRunner heartbeat loop and cancel detection"
tags:
  - queues
  - cancel
  - resp
  - sqlite
  - runner
  - issue-489
completed_at: 2026-12-16T21:41:59Z
blocked_reason: null
---

## Objective & Scope Boundary

Complete store-side cancel requests on `RESPQueueStoreBase` (`SyncRESPQueueStore` / `AsyncRESPQueueStore`), update `SQLiteQueueBackend.heartbeat` to return `QueueHeartbeatResult` instead of a raw `int`, and teach `WorkerRunner` to invoke `store.renew_claims` (when supported) before `store.heartbeat` so `cancel_requested_job_ids` triggers task cancellation across every SQL/RESP store for issue `#489`[^resp-queue][^sqlite-backend][^worker-runner].

Scope boundaries:
- Do not break `SyncRESPQueueStore.heartbeat(...) -> int`.
- `backends/sql.py`, `backends/memory.py`, `backends/resp.py`, and `backends/core.py` updates live in `ch08:t09` and `ch08:t10`.
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/resp_queue.py:235-275` — `_STORE_HEARTBEAT_LUA`[^resp-queue]
- `src/py/vertebra/db/driver/resp_queue.py:905-940` — `SyncRESPQueueStore.heartbeat`[^resp-queue]
- `src/py/vertebra/framework/queues/backends/sqlite.py:248-265` — `SQLiteQueueBackend.heartbeat`[^sqlite-backend]
- `src/py/vertebra/framework/queues/runner.py:750-807` — `WorkerRunner` heartbeat setup and loop[^worker-runner]
- `src/py/vertebra/framework/queues/runner.py:933-942` — `_detect_heartbeat_claim_loss`[^worker-runner]
- `src/py/tests/unit/framework/_queue_resp_doubles.py:1-120` — `InMemoryRESPQueueStoreDriver.eval_script` Lua emulation
- `src/py/tests/unit/db/adapters/redis_valkey/test_queue.py:95-230` — `_ValkeyInMemoryRESPDriver` Lua emulation

## Symbol & Signature Contracts

1. **`resp_queue.py`**:
   - Add `_STORE_REQUEST_CANCEL_LUA` setting `data.cancel_requested = true` on `status == 'claimed'` jobs and `_STORE_RENEW_CLAIMS_LUA` returning `[touched_ids, cancel_requested_ids]`.
   - Clear `data.cancel_requested = false` on claim, ack, nack, and release.
   - Implement `request_cancel(job_id) -> bool` and `renew_claims(job_ids, *, worker_id, lease_seconds) -> QueueHeartbeatResult` on `SyncRESPQueueStore` and `AsyncRESPQueueStore`.
2. **`backends/sqlite.py`**:
   - Update `SQLiteQueueBackend.heartbeat(self, envelope_or_ids: TaskEnvelope | Sequence[str], *, worker_id: str | None = None, lease_seconds: float | None = None) -> QueueHeartbeatResult` (matching `_SqlQueueBackendBase.heartbeat` in `ch08:t09` so mypy override checks stay aligned) to normalize `task_ids` from `TaskEnvelope` or `Sequence[str]` and delegate to `await store.renew_claims(...)` so SQLite backends never return a raw integer.
   - Update `SQLiteQueueBackend.cancel_task(task_id, include_running=True)` so if a running task is not yet marked terminal, it also calls `await store.request_cancel(task_id)`.
3. **`runner.py`**:
   - Check `store_renew = getattr(store, "renew_claims", None)` first (preferring `renew_claims` over `store.heartbeat` when `callable(store_renew)`), passing `[env.task_id], worker_id=worker_id, lease_seconds=self._heartbeat_interval_seconds * 3`.
   - Ensure `_detect_heartbeat_claim_loss` handles `QueueHeartbeatResult`, `bool`, and `int` cleanly.
4. **`src/py/tests/unit/framework/_queue_resp_doubles.py`**:
   - Update `InMemoryRESPQueueStoreDriver.eval_script` to emulate `_STORE_REQUEST_CANCEL_LUA` and `_STORE_RENEW_CLAIMS_LUA` (setting `data["cancel_requested"] = True` for claimed jobs, returning `[touched_ids, cancel_requested_ids]` on renew, and clearing `cancel_requested` on claim, ack, nack, and release) so `test_queue_backends_and_channels.py` and RESP double callers do not hit `NotImplementedError("Unknown Lua script")`.

## Edge Cases & Error Semantics

- **Mixed claimed/missing/cancelled IDs in `renew_claims`**: Jobs renewed by `worker_id` populate `touched_job_ids`; missing or foreign-claimed jobs populate `missed_job_ids`; renewed jobs with `cancel_requested=True` populate `cancel_requested_job_ids`.
- **`SQLiteQueueBackend.cancel_task(include_running=True)`**: Calling `cancel_task` on an active job flags cooperative cancellation cleanly so `WorkerRunner` observes `cancel_requested_job_ids`.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/db/adapters/redis_valkey/test_queue.py`**: Add `@pytest.mark.parametrize("mode", ["sync", "async"])` tests for `request_cancel` and `renew_claims` on RESP queue stores.
- **`src/py/tests/unit/db/adapters/sqlite/test_queue.py`**: Verify `SQLiteQueueBackend.heartbeat(...)` returns `QueueHeartbeatResult` with `cancel_requested_job_ids` when `request_cancel` is invoked.
- **`src/py/tests/unit/framework/test_queue_worker_and_scheduler.py`**: Verify `WorkerRunner` cancels a running task on the next heartbeat tick when `store.request_cancel` flags it.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/db/driver/resp_queue.py src/py/vertebra/framework/queues/backends/sqlite.py src/py/vertebra/framework/queues/runner.py src/py/tests/unit/framework/_queue_resp_doubles.py src/py/tests/unit/db/adapters/redis_valkey/test_queue.py src/py/tests/unit/db/adapters/sqlite/test_queue.py src/py/tests/unit/framework/test_queue_worker_and_scheduler.py`
- `uv run --no-sync mypy src/py/vertebra/db/driver/resp_queue.py src/py/vertebra/framework/queues/backends/sqlite.py src/py/vertebra/framework/queues/runner.py src/py/tests/unit/framework/_queue_resp_doubles.py`
- `uv run --no-sync pytest src/py/tests/unit/db/adapters/redis_valkey/test_queue.py src/py/tests/unit/db/adapters/sqlite/test_queue.py src/py/tests/unit/framework/test_queue_worker_and_scheduler.py src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short`

## Acceptance Criteria

- `RESPQueueStoreBase` implements `request_cancel` and `renew_claims`.
- `SQLiteQueueBackend.heartbeat` returns `QueueHeartbeatResult` instead of raw `int`.
- `WorkerRunner` observes `cancel_requested_job_ids` via `renew_claims` and cancels running tasks.

## Notes & Discoveries

- `_ValkeyInMemoryRESPDriver` in `src/py/tests/unit/db/adapters/redis_valkey/test_queue.py` and `InMemoryRESPQueueStoreDriver` in `src/py/tests/unit/framework/_queue_resp_doubles.py` both dispatch Lua scripts by identity and must both support `_STORE_REQUEST_CANCEL_LUA` and `_STORE_RENEW_CLAIMS_LUA`.
