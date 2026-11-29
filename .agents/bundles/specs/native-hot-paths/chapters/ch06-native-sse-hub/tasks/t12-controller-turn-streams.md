---
type: Task
id: native-hot-paths:ch06:t12
chapter_id: ch06-native-sse-hub
title: Controller turn streams on the hub
description: Serve queued turn streams from AgentChatController through broker attach with cursor replay and terminal close.
status: draft
state: pending
priority: medium
verification_strategy: unit
worksheet_format: compact
depends_on: ["native-hot-paths:ch06:t11"]
read_set:
  - src/py/vertebra/agent/controller.py
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/agent/core/sse_hub.py
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
  - src/py/tests/unit/agent/test_core_and_observability.py
  - .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
  - .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
files:
  - src/py/vertebra/agent/controller.py
tests:
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
estimated_loc: 160
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch06-native-sse-hub/spec.md
    title: Chapter spec, sections 2.8 and 2.10
tags: [agent, sse, controller]
---
# Controller turn streams on the hub

## Objective & Scope Boundary

`GET {base}/turns/{turn_id}/stream` returns a broker attach body. The background turn publishes each frame once and marks the last one terminal. `AgentChatController.chat` stays a per-request Python stream; ch05 owns its cost.

`controller.py` is also edited by ch04 (item 13) and ch05 (item 7). This task runs after both.

## Bounded Read Manifest

- `controller.py` — `__init__`, `turns_async`, `get_turn_stream`, the HTTP dispatch method that returns `(status, headers, body)`, `_prune_streams`, `_TERMINAL_EVENTS`, and the mount function that registers native routes.
- Locate the canonical controller tests with `grep -rn "get_turn_stream" src/py/tests`; use that file if it is not `test_runtime_and_workflows.py` and record the path here.

## Contracts & Edge Cases

- `stream_broker` becomes a lazy property over `resolve_stream_broker(configured, namespace="turn", native_mount=..., ...)`. [^chapter] The native mount marks native; the ASGI and framework mounts call `require_python_streams()`.
- `turns_async` calls `stream_broker.open_topic(turn_id, owner_id=owner)` before it starts the background task.
- The background task calls `publish(turn_id, frame, terminal=frame.event in _TERMINAL_EVENTS)`. The synthesized error frame is published with `terminal=True`. The `disconnect` call in `finally` is removed.
- `get_turn_stream` checks ownership, then returns `await stream_broker.attach_async(turn_id, owner_id=owner, replay="cursor" if last_event_id else "retained", cursor=last_event_id or "")`.
- The nested generator, the integer id comparison, and the gap re-read are removed. Replay order and deduplication are the broker's job on both transports.
- Its return type becomes `StreamBody`.
- `_replay_ttl_seconds` reads `ttl_seconds` from the resolved broker when it has one, else 3,600.
- `_prune_streams` keeps calling `close_session` for expired turns, using the expiry structure ch04 gives it.

Edge cases:

| Case | Behavior |
| --- | --- |
| Unknown turn or wrong owner | `SessionNotFoundError`, mapped to 404 as today |
| `Last-Event-ID` equals the terminal frame id | Empty stream that ends |
| `Last-Event-ID` outside the window | Exceeded frame, then a closed stream |
| Client connects after the turn finished | Retained frames including the terminal one, then end |
| Turn cancelled | Error frame published terminal; stream ends |
| Two clients on one turn | Both receive every frame |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types.

## Test Matrix

Through `AgentChatController.handle` style dispatch with a scripted runtime:

- Stream attached before the turn starts receives every frame and ends at the terminal one.
- Stream attached after completion replays all frames and ends.
- Reconnect with `Last-Event-ID` receives only later frames.
- `Last-Event-ID` equal to the terminal id yields nothing.
- A failing turn yields one error frame and ends.
- Wrong owner returns 404.
- Under a native mount with `hub_transport_ready` patched true, the route returns a `TopicSubscription` with `replay` and `cursor` set, and the turn sends one publish frame per event with a terminal op last.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_runtime_and_workflows.py -q -k "turn or controller"
uv run --no-sync ruff check src/py/vertebra/agent/controller.py
uv run --no-sync mypy src/py/vertebra/agent/controller.py
```

## Acceptance Criteria

- Every test in the matrix passes.
- `get_turn_stream` holds no generator, no id parsing, and no replay loop.
- Before/after: a short script runs a 1,000-frame scripted turn with one stream attached, on the Python broker and on the hub broker with a no-op stream sink. Record µs per frame for both.
- Public-seam behavior on a real server is asserted in t13.

## Notes & Discoveries

Done in `controller.py`; the canonical test file is `test_runtime_and_workflows.py`. `stream_broker` is a lazy property over `resolve_stream_broker(namespace="turn")`; `mark_native_mount()` and `require_python_streams()` exist. `turns_async` opens the topic and publishes each frame with `terminal` set on the last one (including the synthesized error frame); `disconnect` is gone. `get_turn_stream` checks the owner and returns `attach_async(..., replay="cursor" if last_event_id else "retained")`; the nested generator and id parsing are removed.

Tests: reconnect after a cursor and at the terminal id; hub marker with a terminal last publish. Existing turn tests pass.

Verification: `pytest test_runtime_and_workflows.py -k "turn or controller"` 17 passed (overlay run); ruff and mypy clean.

`AgentPlugin.mount_native` calls `chat_controller.mark_native_mount()`, and the Litestar MCP and A2A mounts call `require_python_streams()`; the four `plugin.py` type errors are fixed. A live test streams a queued turn over the hub and resumes it after Last-Event-ID.

[^chapter]: [Chapter spec](../spec.md), sections 2.8 and 2.10.
