---
type: Task
id: native-hot-paths:ch03:t11
chapter_id: ch03-mcp-request-path
title: Fix stream publish targets, log fan-out, and framing
description: Select list-changed targets from tracked MCP session streams, make MCPCore.log visit open streams only, build MCP frames from bytes, and emit worker-unique event ids.
status: draft
state: completed
priority: high
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-hot-paths:ch03:t06", "native-hot-paths:ch03:t08", "native-hot-paths:ch03:t10"]
read_set:
  - src/py/vertebra/agent/mcp/service.py
  - src/py/vertebra/agent/mcp/tasks.py
  - src/py/vertebra/agent/mcp/stdio.py
  - src/py/vertebra/agent/mcp/sessions.py
  - src/py/vertebra/agent/core/sse.py
  - .agents/bundles/specs/native-hot-paths/chapters/ch02-sse-framing-and-broker/spec.md
  - src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py
files:
  - src/py/vertebra/agent/mcp/service.py
  - src/py/vertebra/agent/mcp/tasks.py
  - src/py/vertebra/agent/mcp/stdio.py
tests:
  - src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py
estimated_loc: 200
plan_revision: 1
plan_commit: null
commit: 11dfa042
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 4 item 8 and correctness notes; section 3 bullets citing mcp/service.py
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch03-mcp-request-path/spec.md
    title: Requirements M8, M14, M15
  - id: ch02-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch02-sse-framing-and-broker/spec.md
    title: SseFrame byte framing contract
tags: [mcp, sse, sessions, logging]
---
# t11 — Fix stream publish targets, log fan-out, and framing

## Objective & Scope Boundary

Four defects on the MCP publish path are fixed. [^research]

1. `_emit_list_changed` reads `task_store._tasks` to pick targets. The cache store has no such data, and a shared broker can carry non-MCP streams.
2. `MCPCore.log` loads every session to find the few that have an open stream.
3. MCP frames are built as JSON bytes, decoded to `str`, and re-encoded.
4. Event ids come from a per-process counter, so two workers on one replay cache emit equal ids.

Out of scope: `SseFrame` and broker internals (ch02) and the native hub (ch06).

## Bounded Read Manifest

- `service.py` — `log`, `notify_resource_updated`, `_next_event_id`, `_make_sse_frame`, `_emit_list_changed`, `_handle_get`, `_open_post_progress_stream`, `_handle_subscriptions_listen`, the `DELETE` branch of `_handle_http`, `aclose`.
- `tasks.py` — `_emit_status`.
- `stdio.py` — the `open_stream` and `close_session` calls.
- `sessions.py` — `log_levels` from t06.
- The ch02 chapter spec — the byte constructor of `SseFrame` and its `encode` contract. [^ch02-spec]

## Contracts & Edge Cases

- `MCPCore._session_streams: set[str]` holds stream ids opened for session-mode `GET` streams and stdio streams. Add `MCPCore.open_session_stream(stream_id, *, owner_id, last_event_id=None) -> AsyncIterator[bytes]`, which calls `stream_broker.open_stream` with the configured heartbeat and limit and records the id. `_handle_get` and `stdio.py` call it. The `DELETE` branch and `stdio.py` discard the id when they close the session.
- `_emit_list_changed` targets `self._session_streams & set(self.stream_broker.active_stream_ids())` and then assigns that intersection back to `_session_streams`. Remove the `task_store._tasks` read. Listen registrations are handled as now. [^chapter-spec]
- `log`: take `open_ids = self._session_streams & set(active_stream_ids())`. Call `await self.session_store.log_levels(tuple(open_ids))` once. Publish to ids whose level admits the message. Ids that start with `anon-` and have no session use `config.default_log_level`.
- `_make_sse_frame` passes the `encode_json_bytes` result to the ch02 byte constructor with no `decode`. The final frame in `_open_post_progress_stream` passes `resp_bytes` the same way. `MCPTaskStore._emit_status` does the same.
- Event ids: `MCPCore.__init__` sets `self._event_prefix = f"mcp-evt-{secrets.token_hex(4)}-"`. `_next_event_id` returns the prefix plus the counter. The counter increment is guarded by a `threading.Lock` or replaced by `itertools.count`, whose `next` is atomic.
- Use the ch01 names for the frame mode flag and session helpers.
- Rules: no inline `#` comments, JSON through `vertebra.utils.serializers`.

## Test Matrix

| Test | Assertion |
| --- | --- |
| Session `GET` stream open, tool registered | Stream receives `notifications/tools/list_changed` |
| Stream opened directly on a shared broker under a non-MCP id | It receives no MCP list-changed frame |
| `MCPCore` built with `CacheMCPTaskStore` | Registering a tool raises nothing and notifies session streams |
| 1000 sessions, two with open streams, `log("info", ...)` | Two deliveries; a spy shows `active_sessions` is not called |
| Session with level `error`, `log("info", ...)` | Not delivered |
| Anonymous `GET` stream | Receives logs at or above the default level |
| Session deleted | Its id leaves `_session_streams`; later logs skip it |
| Two `MCPCore` instances | Event ids differ in prefix |
| Payload containing U+2028 in a log message | Client parses one `data:` line; relies on ch02 |
| Task status notification | Frame bytes equal the JSON payload framed once |

## Verification

```bash
make lint-py
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py src/py/tests/unit/agent/test_mcp_tasks_wire.py -q
```

## Acceptance Criteria

- `MCPCore.log` with 10,000 sessions and two open streams takes under 50 µs. Record before and after with `timeit` over 2000 awaited calls.
- `service.py` contains no `task_store._tasks` access and no `.decode("utf-8")` on a frame payload.
- A 20 KB final progress frame is framed without a `str` round trip; record the frame-build time before and after.


## Notes & Discoveries

- Event ids come from ch02's `SseEventIdSequence("mcp-evt")`, which draws a random token per instance and guards its counter with a lock.
- `MCPCore.open_session_stream` and `close_session_stream` record and drop session stream ids; `_handle_get`, the `DELETE` branch, and `stdio.py` use them. `_emit_list_changed` and `log` target recorded ids that are still open on this worker.
- `log` reaches only streams open on this worker. Before, it published to every live session, which on a shared cache broker also reached streams held by other workers through the replay log. Cross-worker log delivery now needs each worker to log, or a broker-level fan-out (ch06).
- No `agent/mcp` module calls `replay_after`, `replay_after_checked`, or `replay_subscription`, so there is nothing to switch to ch02's `areplay_*` variants.
- Measurement (load average 5–28 during the run): `log` with 10,000 sessions and two open streams 4892 µs before, 3.7 µs after; building and encoding a 20 KB final frame 2.9 µs from `str`, 1.5 µs from bytes.
- Verified: `test_mcp_protocol_sessions_and_sse.py` and `test_mcp_tasks_wire.py` pass; ruff, mypy, pyright clean.

[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), section 4 item 8, section 4 correctness notes, and section 3 bullets that cite `mcp/service.py`.
[^chapter-spec]: [Chapter spec](../spec.md), requirements M8, M14, and M15.
[^ch02-spec]: [ch02 chapter spec](../../ch02-sse-framing-and-broker/spec.md), `SseFrame` byte framing.
