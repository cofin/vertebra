---
type: Task
id: "ch02:t16"
chapter_id: ch02-agent-protocols
title: "Wire queue_service in AgentChatController.turns_async (#545)"
description: "Dispatch queued turns through self.queue_service when configured in AgentChatController.turns_async while keeping asyncio.create_task fallback when queue_service is None."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/controller.py:128-298"
  - "src/py/vertebra/framework/queues/service/core.py:188-206"
  - "src/py/tests/unit/agent/test_controller.py::test_live_queued_stream_recovers_burst_from_replay"
files:
  - src/py/vertebra/agent/controller.py
tests:
  - src/py/tests/unit/agent/test_controller.py
estimated_loc: 90
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: agent-controller
    resource: repo:src/py/vertebra/agent/controller.py::AgentChatController.turns_async
    title: "AgentChatController asynchronous turn enqueueing"
tags:
  - agent
  - controller
  - queues
completed_at: 2026-12-16T00:54:21Z
blocked_reason: null
---

# Task ch02:t16 — Wire queue_service in AgentChatController.turns_async (#545)

## Objective & Scope Boundary

Use `self.queue_service` inside `AgentChatController.turns_async`[^agent-controller] when configured to dispatch background turn execution through the queue service, preserving the process-local `asyncio.create_task` fallback when `queue_service` is `None`. Covers the `controller.py` portion of GitHub issue `#545`.

## Bounded Read Manifest

- `src/py/vertebra/agent/controller.py:128-298` (`AgentChatController.__init__`, `turns_async`, `get_turn_stream`)
- `src/py/vertebra/framework/queues/service/core.py:188-206` (`QueueService.enqueue` async contract)
- `src/py/tests/unit/agent/test_controller.py::test_live_queued_stream_recovers_burst_from_replay`

## Contracts & Edge Cases

- In `AgentChatController` (`controller.py`):
  - Add an optional `turn_task_name: str = "vertebra.agent.turn"` and an `execute_queued_turn(payload)` helper so when `self.queue_service is not None`:
    - `turns_async` serializes the turn payload (`turn_id`, `session_id`, `owner`, `request` fields, `context` identity metadata) and persists a shared `(turn_id -> owner)` entry under `vtb:agent:turn_owner:{turn_id}` with the replay TTL (using `self.stream_broker._store` for `CacheSseStreamBroker` or the controller's configured cache store). Then call `await self.queue_service.enqueue(self.turn_task_name, payload=...)` directly without speculative `callable`/`maybe_await` shims.
    - `get_turn_stream` checks `_queued_turns.get(turn_id)` first. When absent on a peer worker with `self.queue_service is not None` and a shared `stream_broker`, read the shared `(turn_id -> owner)` entry and verify `stored_owner == owner` before attaching `CacheSseStreamBroker` or `HubStreamBroker`, raising `SessionNotFoundError` when missing or mismatched.
  - When `self.queue_service is None`, preserve the existing `asyncio.create_task` path unchanged.

## Test Matrix

- Extend `src/py/tests/unit/agent/test_controller.py` with tests covering:
  - `AgentChatController(..., queue_service=stub_queue)` dispatches `turns_async` through `await queue_service.enqueue(...)` instead of spawning an unqueued `asyncio.create_task`, persists shared `(turn_id -> owner)` metadata, allows the matching owner on a peer controller instance to attach `get_turn_stream`, and rejects a different owner with `SessionNotFoundError`.
  - `queue_service=None` preserves local task execution and owner checks.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/controller.py src/py/tests/unit/agent/test_controller.py && uv run --no-sync mypy src/py/vertebra/agent/controller.py src/py/tests/unit/agent/test_controller.py && uv run --no-sync pytest src/py/tests/unit/agent/test_controller.py -q --tb=short
```

## Acceptance Criteria

- Issue `#545` controller requirement passes: `AgentChatController.turns_async` dispatches through `queue_service` when supplied and streams SSE frames cleanly.
- `ruff`, `mypy`, and `test_controller.py` pass with zero errors.
