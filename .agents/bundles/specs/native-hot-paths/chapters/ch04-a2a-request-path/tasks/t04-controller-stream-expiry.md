---
type: Task
id: "native-hot-paths:ch04:t04"
chapter_id: ch04-a2a-request-path
title: Chat controller stream expiry order
description: Replace the per-call scan in AgentChatController._prune_streams with an expiry-ordered queue.
status: draft
state: completed
priority: medium
verification_strategy: controller-public-method-tests-plus-timing
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
  - src/py/vertebra/agent/controller.py
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
files:
  - src/py/vertebra/agent/controller.py
tests:
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
estimated_loc: 45
plan_revision: 1
plan_commit: null
commit: 60b84ac5
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
    title: Chapter spec sections 1.3 and 2.7
tags: [agent, controller, performance]
---
# Chat controller stream expiry order

## Objective & Scope Boundary

Make `_prune_streams` cost proportional to the number of expired turns. [^chapter-spec] Covers brief item 13. Edit only `_prune_streams`, `turns_async`, and the fields they use in `agent/controller.py`. ch05 edits session saving and ch06 edits stream delivery in this file; leave `_stream_turn`, `turns`, and `get_turn_stream`'s generator alone.

## Bounded Read Manifest

Read `controller.py` in full. In `test_runtime_and_workflows.py` read `test_agent_chat_controller_endpoints` and the tests that call `turns_async` or `get_turn_stream`.

## Contracts & Edge Cases

- Add `self._expiring_turns: deque[tuple[float, str]]`. The `finally` block of `_background_task` appends `(queued.expires_at, turn_id)` when it sets `expires_at`.
- The replay TTL is constant per controller, so the deque is in expiry order.
- `_prune_streams` pops from the left while the front deadline has passed. For each popped turn it removes the `_queued_turns` entry and calls `self.stream_broker.close_session(turn_id)`.
- A turn that never finishes has no deque entry and is never pruned, as today.
- When `_replay_ttl_seconds` is `None`, nothing is appended and nothing expires, as today.
- Keep every stream call on the broker methods listed in chapter spec section 2.7.
- Use `time.monotonic()` once per `_prune_streams` call.

## Test Matrix

Add to `test_runtime_and_workflows.py`, through `turns_async` and `get_turn_stream` only, with `time.monotonic` patched:

| Test | Asserts |
| --- | --- |
| `test_expired_turn_stream_is_closed_and_not_found` | After the TTL, `get_turn_stream` raises `SessionNotFoundError` and the broker has no replay frames for the turn |
| `test_unexpired_turn_stream_survives_pruning` | A turn finished later is still readable after an earlier one expires |
| `test_running_turn_is_never_pruned` | A turn whose background task has not finished stays readable past the TTL |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/controller.py
uv run --no-sync mypy src/py/vertebra/agent/controller.py
uv run --no-sync pytest src/py/tests/unit/agent/test_runtime_and_workflows.py -q -k "chat or turn or controller"
```

## Acceptance Criteria

- The three tests pass and the existing controller tests pass.
- `_prune_streams` contains no iteration over `self._queued_turns`.
- Measurement, recorded here before and after: with 5,000 finished, unexpired entries in `_queued_turns`, time 10,000 `_prune_streams()` calls. The after value is under 1 µs per call and does not grow with the entry count.

## Notes & Discoveries

Done: `AgentChatController._expiring_turns` is a `deque[tuple[float, str]]` appended in `_background_task`'s `finally` block. `_prune_streams` returns at once on an empty deque, reads `time.monotonic()` once, and pops expired entries from the left; it no longer iterates `_queued_turns`. The three tests read finished turns through `get_turn_stream` (the stream ends on `disconnect`, after the deque append) and patch `vertebra.agent.controller.time.monotonic`.

Verification: ruff, ruff format, mypy, pyright pass on `controller.py`; `pytest test_runtime_and_workflows.py -k "chat or turn or controller"` passes 24 tests.

Measurement (load average 28): 5,000 finished unexpired entries, before 111.6 µs per call (HEAD scan), after 0.100 µs per call over 10,000 calls; 50,000 entries, before 1,557 µs, after 0.097 µs.

[^chapter-spec]: [Chapter spec](../spec.md), sections 1.3 and 2.7.
