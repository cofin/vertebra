---
type: Task
id: "ch08:t10"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Implement cooperative cancel requests in RESP/SHM backends and SHM metadata round-trip (#488, #489)"
description: "Add request_cancel and QueueHeartbeatResult heartbeat to RESPStreamQueueBackend and SharedQueueBackend, plus SHM TaskEnvelope/TaskRecord metadata persistence."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch08:t05"
  - "ch08:t08"
read_set:
  - "src/py/vertebra/framework/queues/backends/resp.py:420-520"
  - "src/py/vertebra/framework/queues/backends/resp.py:770-791"
  - "src/py/vertebra/framework/queues/backends/core.py:218-245"
  - "src/py/vertebra/framework/queues/backends/core.py:660-760"
  - "src/py/tests/unit/framework/test_queue_backends_and_channels.py:400-520"
files:
  - src/py/vertebra/framework/queues/backends/resp.py
  - src/py/vertebra/framework/queues/backends/core.py
tests:
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
estimated_loc: 150
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: resp-backend
    resource: "repo:src/py/vertebra/framework/queues/backends/resp.py::RESPStreamQueueBackend"
    title: "RESP stream queue backend"
  - id: shm-backend
    resource: "repo:src/py/vertebra/framework/queues/backends/core.py::SharedQueueBackend"
    title: "SHM SharedQueueBackend"
tags:
  - queues
  - cancel
  - metadata
  - shm
  - resp
  - issue-488
  - issue-489
completed_at: 2026-12-16T21:51:05Z
blocked_reason: null
---

## Objective & Scope Boundary

Finish issues `#488` and `#489` across `RESPStreamQueueBackend` (`backends/resp.py`) and `SharedQueueBackend` (`backends/core.py`): persist/restore `metadata` in SHM records and support `request_cancel` + `heartbeat() -> QueueHeartbeatResult` on both backends[^resp-backend][^shm-backend].

Scope boundaries:
- Do not change `SharedQueue` capacity or spill yet (owned by `ch08:t20`–`ch08:t21`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/backends/resp.py:420-520` — `RESPStreamQueueBackend` ack/nack/heartbeat/cancel helpers[^resp-backend]
- `src/py/vertebra/framework/queues/backends/resp.py:770-791` — `cancel_task`[^resp-backend]
- `src/py/vertebra/framework/queues/backends/core.py:218-245` — `SharedQueueBackend.heartbeat`[^shm-backend]
- `src/py/vertebra/framework/queues/backends/core.py:660-760` — `_envelope_to_dict`, `_dict_to_envelope`, `_dict_to_record`[^shm-backend]
- `src/py/tests/unit/framework/test_queue_backends_and_channels.py:400-520` — SHM and RESP backend tests

## Contracts & Edge Cases

1. **`RESPStreamQueueBackend` (`src/py/vertebra/framework/queues/backends/resp.py`)**:
   - Add `async def request_cancel(self, task_id: str) -> bool` setting a short-TTL cancel marker (`{prefix}:cancel:{task_id}`) in RESP when the task is active (or forwarding to `store.request_cancel` if backed by `RESPQueueStoreBase`).
   - Add `async def heartbeat(self, envelope_or_ids, *, lease_seconds=None) -> QueueHeartbeatResult` checking `{prefix}:cancel:{task_id}` and returning `cancel_requested_job_ids` when flagged, clearing the marker on `ack`/`nack`/`release`.
   - Update `cancel_task(..., include_running=True)` to call `request_cancel` when a running stream entry is matched.
2. **`SharedQueueBackend` (`src/py/vertebra/framework/queues/backends/core.py`)**:
   - Include `"metadata": dict(envelope.metadata)` in `_envelope_to_dict` and restore `metadata=dict(data.get("metadata") or {})` in `_dict_to_envelope` and `_dict_to_record`.
   - Add `cancel_requested: bool` flag inside SHM task JSON records, `async def request_cancel(self, task_id: str) -> bool` via `cas_record_update` when `status == "in_flight"`, and update `heartbeat(...)` to return `QueueHeartbeatResult` reporting `cancel_requested_job_ids` (while clearing `cancel_requested` on `ack`/`nack`/`release` and flagging active tasks in `cancel_task(..., include_running=True)`).

## Test Matrix

- `src/py/tests/unit/framework/test_queue_backends_and_channels.py`: Add `@pytest.mark.parametrize` tests verifying SHM `metadata` round-trip (`{}` default and nested dicts) and `request_cancel` + `heartbeat() -> QueueHeartbeatResult` on both `SharedQueueBackend` and `RESPStreamQueueBackend`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/queues/backends/resp.py src/py/vertebra/framework/queues/backends/core.py src/py/tests/unit/framework/test_queue_backends_and_channels.py`
- `uv run --no-sync mypy src/py/vertebra/framework/queues/backends/resp.py src/py/vertebra/framework/queues/backends/core.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short`

## Acceptance Criteria

- `SharedQueueBackend` persists `metadata` cleanly and both `SharedQueueBackend` and `RESPStreamQueueBackend` report `cancel_requested_job_ids` via `QueueHeartbeatResult`.
- Ruff, Mypy, and targeted pytest pass.

## Notes & Discoveries

- `src/py/tests/unit/extensions/litestar/test_queues.py:1069` (`test_framework_shm_queue_backend_cross_handle_persistence`) asserts `await consumer.heartbeat(claimed[0], lease_seconds=1.0) is True` against the legacy `bool` return contract of `SharedQueueBackend.heartbeat`; that file is outside `ch08:t10` ownership and should be updated at chapter verification/follow-up to expect `QueueHeartbeatResult`.
- `RESPStreamQueueBackend` tests run against `FakeRedisStreamClient` in `src/py/tests/unit/framework/_queue_resp_doubles.py`, which does not expose `delete()` or handle `DEL` in `eval()`; `_clear_cancel_marker` falls back to `set(cancel_key, "", px=1)` when `delete` is absent and `eval` returns `None`, and live Redis/Valkey execution was not run in this task.
- Repo-wide `make lint` (which runs `--fix` across all files) was omitted to avoid colliding with concurrent `ch08:t09` edits; scoped `ruff check`, `ruff format --check`, `mypy`, and `pyright` all passed on `resp.py`, `core.py`, and `test_queue_backends_and_channels.py`.
