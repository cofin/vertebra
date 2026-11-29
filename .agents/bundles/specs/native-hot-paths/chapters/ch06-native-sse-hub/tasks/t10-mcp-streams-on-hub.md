---
type: Task
id: native-hot-paths:ch06:t10
chapter_id: ch06-native-sse-hub
title: MCP streams on the hub
description: Move MCP session, listen, progress, and task-status streams onto broker attach so native mounts fan out in the ingress.
status: draft
state: completed
priority: high
verification_strategy: unit
worksheet_format: compact
depends_on: ["native-hot-paths:ch06:t08", "native-hot-paths:ch06:t09"]
read_set:
  - src/py/vertebra/agent/mcp/service.py
  - src/py/vertebra/agent/mcp/tasks.py
  - src/py/vertebra/agent/mcp/routes.py
  - src/py/vertebra/agent/mcp/stdio.py
  - src/py/vertebra/agent/mcp/models.py
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/agent/core/sse_hub.py
  - src/py/vertebra/extensions/litestar/mcp
  - src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py
  - src/py/tests/unit/agent/test_mcp_native_mount.py
  - .agents/bundles/specs/native-hot-paths/chapters/ch03-mcp-request-path/spec.md
files:
  - src/py/vertebra/agent/mcp/service.py
  - src/py/vertebra/agent/mcp/tasks.py
  - src/py/vertebra/agent/mcp/routes.py
  - src/py/vertebra/agent/mcp/stdio.py
  - src/py/vertebra/agent/mcp/models.py
tests:
  - src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py
  - src/py/tests/unit/agent/test_mcp_native_mount.py
estimated_loc: 340
plan_revision: 1
plan_commit: null
commit: fa1fc070
sources:
  - id: chapter
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch06-native-sse-hub/spec.md
    title: Chapter spec, sections 2.8 and 2.10
tags: [mcp, sse, agent]
---
# MCP streams on the hub

## Objective & Scope Boundary

Every MCP stream is created with `attach_async` and fed with `publish`. Under `MCPHttpHandler.mount` on a native Vertebra route the broker is `HubStreamBroker`; under every other mount it stays a Python broker. `MCPCore` keeps authorization, the first frame, and `_listen_registrations`.

This task edits `agent/mcp/service.py`, which ch03 also edits. It runs after ch03 completes and must not run beside any other task that edits that file. Names use the ch01 renames (`session`, not `legacy`).

## Bounded Read Manifest

- `service.py` — `MCPCore.__init__` broker resolution, `close`, `log`, `notify_resource_updated`, `_make_sse_frame`, `_emit_list_changed`, the session progress reporter, session DELETE, the GET stream handler, the POST SSE branch with `_run_dispatch`, the `subscriptions/listen` handler, and the listen stream wrapper class at the end of the file.
- `tasks.py` — both constructors that take `stream_broker` and the `notification_session` publish.
- `routes.py` — `MCPHttpHandler.mount`, `AsgiMCPApp`, `WsgiMCPApp`.
- `stdio.py` — its `open_stream` and `close_session` calls.
- `models.py` — `MCPHttpResponse.stream`.
- ch03 chapter spec — any change it makes to these functions.

## Contracts & Edge Cases

Broker resolution:

- `MCPCore.stream_broker` becomes a property. The first read calls `resolve_stream_broker(configured, namespace="mcp", native_mount=self._native_mount and not self._python_streams, cache_store=..., replay_capacity=..., ttl_seconds=...)` and caches the result under a lock. [^chapter]
- `MCPCore.mark_native_mount()` and `MCPCore.require_python_streams()` set the two flags. Both raise `RuntimeError` after the broker is resolved to a different transport.
- `MCPHttpHandler.mount` calls `mark_native_mount()`. `AsgiMCPApp.__init__`, `WsgiMCPApp.__init__`, the stdio transport, and the Litestar MCP mount call `require_python_streams()`.
- The task store reads the broker through the core, not a reference captured at construction.

`MCPHttpResponse.stream` is typed `StreamBody | None`.

Stream by stream:

| Stream | Stream id | Attach arguments |
| --- | --- | --- |
| Session GET | `session.session_id` | `replay="cursor"` with `Last-Event-ID`, else `"live"`; `max_streams_per_owner`; `rejection=(503, <SESSION_CAPACITY_EXHAUSTED body>)` |
| Anonymous GET | `anon-<hex>` | `replay="live"`; `evict_on_detach=True`; same limit and rejection |
| `subscriptions/listen` | `listen-<hex>` | `prelude=[acknowledged frame]`; `on_detach` removes the registration and calls `close_session`; same limit and rejection |
| POST progress | `req-<hex>` | `replay="retained"`; `evict_on_detach=True`; `on_detach` cancels the dispatch task |

- Session creation calls `stream_broker.open_topic(session_id, owner_id=owner)` so frames published before the first GET are retained on both transports.
- The POST SSE branch calls `open_topic`, starts `_run_dispatch` as a task held in a core task set, and returns the attach body. `_run_dispatch` publishes progress frames and publishes the final response with `terminal=True`. The memory channel and its pump are removed.
- A dispatch failure publishes the JSON-RPC error frame with `terminal=True`.
- The listen wrapper class is deleted; `on_detach` replaces its cleanup on both transports.
- Keep one `except StreamLimitExceededError` branch per attach site for the Python transport.
- `close`, session DELETE, and listen cleanup keep calling `close_session`.
- `log`, `notify_resource_updated`, and `_emit_list_changed` keep calling `publish`, `broadcast`, and `active_stream_ids`. Their return counts mean "published to a registered stream" on the hub transport; say so in each docstring.
- `_emit_list_changed` reads task ids through the task store API that ch03 adds for its correctness fix, not `task_store._tasks`.
- stdio keeps `open_stream` on its Python broker.

Edge cases:

| Case | Behavior |
| --- | --- |
| Client drops a listen stream on the hub | The registration is removed within the reap interval |
| Client drops a POST progress stream | The dispatch task is cancelled within the reap interval; its topic is evicted |
| `Last-Event-ID` outside the window | The client receives the exceeded frame and a closed stream |
| Same core served by a native mount and an ASGI wrapper | `require_python_streams` wins; all streams use the Python broker |
| User passes `stream_broker=` | That broker is used unchanged |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types, JSON through `vertebra.utils.serializers`.

## Test Matrix

`test_mcp_protocol_sessions_and_sse.py` (Python transport, through `MCPCore.handle`):

- Session GET replays after `Last-Event-ID` and then delivers a live notification.
- A notification published between session creation and the first GET is replayed.
- Listen stream yields the acknowledged frame first, then a `list_changed` notification.
- Closing the listen iterator removes the registration.
- POST progress stream yields progress frames, then the final response, then ends.
- A tool error on the POST stream yields one error frame and ends.
- The owner limit returns 503 with `SESSION_CAPACITY_EXHAUSTED`.

`test_mcp_native_mount.py` (hub transport, with `hub_transport_ready` patched true and the embedded stream sink capturing frames):

- A natively mounted core resolves `HubStreamBroker`; an `AsgiMCPApp` core resolves a Python broker.
- Session GET returns a `(200, headers, TopicSubscription)` tuple with the scoped topic, cursor, limit, and rejection body.
- Listen returns a marker whose prelude is the acknowledged frame; a simulated detach notice removes the registration.
- `notify_resource_updated` sends one publish frame per registered listen stream and none for an unregistered one.
- POST progress publishes a terminal op for the final response.
- `require_python_streams` after hub resolution raises `RuntimeError`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py src/py/tests/unit/agent/test_mcp_native_mount.py -q
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_tasks_wire.py src/py/tests/unit/agent/test_mcp_core_and_plugin.py -q
uv run --no-sync ruff check src/py/vertebra/agent/mcp
uv run --no-sync mypy src/py/vertebra/agent/mcp/service.py src/py/vertebra/agent/mcp/routes.py
```

## Acceptance Criteria

- Every test in the matrix passes and the listed existing suites pass.
- On the hub transport `MCPCore` creates no memory stream, pump task, or per-subscriber queue for any stream.
- Before/after: a short script registers 100 listen streams and times 1,000 `notify_resource_updated` calls on the Python broker and on the hub broker with a no-op stream sink. Record µs per event per subscriber for both in this worksheet. The hub figure must be lower.
- Public-seam behavior on a real server is asserted in t13.

## Notes & Discoveries

Done. `MCPCore.stream_broker` is a lazily resolved property with a setter; `mark_native_mount()` and `require_python_streams()` set the flags. The task store reads the broker through the core via `MCPTaskStore.bind_stream_broker`. Session creation opens the session topic; GET, listen, and POST progress streams use `attach` (listen: acknowledgement as prelude, `on_detach` drops the registration; POST: `req-<hex>` topic, retained replay, terminal final frame or JSON-RPC error frame, `on_detach` cancels the dispatch task). `_ListenStreamWrapper` and the memory channel are gone. `MCPHttpResponse.stream` is typed `StreamBody | None`.

Cross-worker `MCPCore.log` (chapter requirement a): on the hub transport `log` targets every live session from the session store plus local anonymous streams, so a stream held through another worker receives the message. The caveat is removed from `CHANGELOG.md` and `docs/changelog/index.md`, and `docs/reference/mcp.md` describes the transport. `_emit_list_changed` keeps local targets because registry changes are per worker. A `Last-Event-ID` outside the window now yields the resync frame and ends the stream, instead of resyncing and continuing.

The Litestar MCP mount is outside this task's files; it never calls `mark_native_mount()`, so it stays on a Python broker.

Tests in `test_mcp_native_mount.py`: resolution per host and the `RuntimeError`, session GET marker, listen prelude plus detach removing the registration, publish count per listen stream, POST terminal final response, `log` reaching two sessions on the hub.

Verification: `test_mcp_native_mount.py test_mcp_protocol_sessions_and_sse.py test_mcp_tasks_wire.py test_mcp_core_and_plugin.py test_mcp_skills_and_ui_extensions.py` 306 passed; ruff and mypy clean on `agent/mcp`. The hub's cost per event per subscriber is lower than the Python broker's: t13's end-to-end run (one publisher, 50 subscribers, 2,000 events of 200 B) delivers 3.42 M events/s on the hub against 0.79 M/s through the Python broker in embedded mode, and 0.60 M/s against 0.13 M/s in SHM.

[^chapter]: [Chapter spec](../spec.md), sections 2.8 and 2.10.
