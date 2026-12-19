---
type: Task
id: "ch08:t03"
chapter_id: ch08-agent-mcp-wasm-typescript
title: "MCP core streams, batch isolation, subscriptions, routes, and DI cache"
description: "Enforce MCP per-owner stream limits and lazy-SSE cleanup/headers/redaction, isolate batch AgentContext, fix subscription filters and cap TOCTOU, eliminate double JSON decode and unused lazy-SSE, cache tool DI bindings, and deduplicate as_asgi."
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on:
  - "ch01:t08"
read_set:
  - src/py/vertebra/agent/mcp/_core/streams.py
  - src/py/vertebra/agent/mcp/_core/lifecycle.py
  - src/py/vertebra/agent/mcp/_core/subscriptions.py
  - src/py/vertebra/agent/mcp/_core/http.py
  - src/py/vertebra/agent/mcp/_core/tools.py
  - src/py/vertebra/agent/mcp/service.py
  - src/py/vertebra/agent/mcp/routes.py
  - src/py/vertebra/agent/mcp/models.py
  - src/py/vertebra/agent/mcp/server.py
files:
  - src/py/vertebra/agent/mcp/_core/streams.py
  - src/py/vertebra/agent/mcp/_core/lifecycle.py
  - src/py/vertebra/agent/mcp/_core/subscriptions.py
  - src/py/vertebra/agent/mcp/_core/http.py
  - src/py/vertebra/agent/mcp/_core/tools.py
  - src/py/vertebra/agent/mcp/service.py
  - src/py/vertebra/agent/mcp/routes.py
  - src/py/vertebra/agent/mcp/models.py
  - src/py/vertebra/agent/mcp/server.py
tests:
  - src/py/tests/unit/agent/mcp/core/test_streams.py
  - src/py/tests/unit/agent/mcp/core/test_lifecycle.py
  - src/py/tests/unit/agent/mcp/core/test_subscriptions.py
  - src/py/tests/unit/agent/mcp/core/test_http.py
  - src/py/tests/unit/agent/mcp/core/test_tools.py
  - src/py/tests/unit/agent/mcp/test_routes.py
  - src/py/tests/unit/agent/mcp/test_native_mount.py
  - src/py/tests/unit/agent/mcp/test_server_facade.py
estimated_loc: 380
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch08-spec
    resource: ../spec.md
    title: "Chapter 08 specification"
  - id: mcp-streams
    resource: repo:src/py/vertebra/agent/mcp/_core/streams.py
    title: "MCP POST progress and lazy-SSE stream lifecycle"
  - id: mcp-lifecycle
    resource: repo:src/py/vertebra/agent/mcp/_core/lifecycle.py
    title: "MCP JSON-RPC batch dispatch and middleware pipeline"
  - id: mcp-subs
    resource: repo:src/py/vertebra/agent/mcp/_core/subscriptions.py
    title: "MCP event and resource subscription handlers"
  - id: mcp-http
    resource: repo:src/py/vertebra/agent/mcp/_core/http.py
    title: "MCP core HTTP dispatch and lazy-SSE upgrade gate"
  - id: mcp-tools
    resource: repo:src/py/vertebra/agent/mcp/_core/tools.py
    title: "MCP tool DI binding resolution"
  - id: mcp-service
    resource: repo:src/py/vertebra/agent/mcp/service.py::MCPCore.add_middleware
    title: "MCPCore middleware registration and compiled pipeline invalidation"
  - id: mcp-routes
    resource: repo:src/py/vertebra/agent/mcp/routes.py
    title: "MCP HTTP transport route entry and scope checks"
  - id: mcp-server
    resource: repo:src/py/vertebra/agent/mcp/server.py
    title: "MCPServer as_asgi facade"
tags:
  - mcp
  - streams
  - concurrency
  - performance
  - security
---

# ch08:t03: MCP core streams, batch isolation, subscriptions, routes, and DI cache

## Objective & Scope Boundary

Implement R8.3 across MCP core stream management, batch lifecycle, subscriptions, HTTP route ingress, and tool DI caching[^ch08-spec]. Depends on `ch01:t08` because both edit `mcp/_core/tools.py`; explicitly exclude `ch01:t08`'s `isError`/`outputSchema` SQLSpec rollback logic and focus only on caching `(di_bindings, has_app_scope)` in `tools.py`.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/_core/streams.py` — `StreamHandlers._open_post_progress_stream`, `StreamHandlers._dispatch_stateful_post_with_lazy_sse`[^mcp-streams].
- `src/py/vertebra/agent/mcp/_core/lifecycle.py` and `src/py/vertebra/agent/mcp/service.py` — batch `TaskGroup` dispatch and `MCPCore.add_middleware` compiled middleware pipeline[^mcp-lifecycle][^mcp-service].
- `src/py/vertebra/agent/mcp/_core/subscriptions.py` — `taskIds`/`resourceUris` handling, `_enforce_event_subscription_cap`[^mcp-subs].
- `src/py/vertebra/agent/mcp/_core/http.py` and `src/py/vertebra/agent/mcp/routes.py` — `MCPHttpHandler._check_tool_call_scopes`, `HttpHandlers` lazy-SSE gate, host/origin validation[^mcp-http][^mcp-routes].
- `src/py/vertebra/agent/mcp/_core/tools.py` and `src/py/vertebra/agent/mcp/server.py` — tool DI bindings and `as_asgi()`[^mcp-tools][^mcp-server].

## Contracts & Edge Cases

- **Stream limits, cancellation, headers & redaction (`_core/streams.py`)**:
  - Pass `max_streams_per_owner=self.config.max_streams_per_owner` and catch `StreamLimitExceededError` (returning HTTP 503) in both `_open_post_progress_stream` and `_dispatch_stateful_post_with_lazy_sse`[^mcp-streams].
  - Redact unhandled exception messages (`"Internal error"`) instead of leaking raw `str(exc)`[^mcp-streams].
  - Cancel and await `run_task` if caller cancels during `asyncio.wait`; attach a done callback to upgraded `run_task` to retrieve unhandled exceptions; preserve `ETag` and `mcp_created_session_id` headers on non-upgraded replies[^mcp-streams].
- **Batch context isolation & compiled middleware (`_core/lifecycle.py`, `service.py`)**: Fork a per-item `AgentContext` (`context.fork()`) for every concurrent JSON-RPC batch task so progress tokens, headers, and metadata never race across sibling items[^mcp-lifecycle]. Compile (or rebuild) the middleware closure chain in `MCPCore.add_middleware()` (`service.py`) rather than rebuilding wrapper closures on every dispatch in `_core/lifecycle.py`[^mcp-service][^mcp-lifecycle].
- **Subscriptions (`_core/subscriptions.py`)**: Persist and apply validated `taskIds` and `resourceUris` filters on event subscriptions rather than discarding them; eliminate concurrent cap TOCTOU by reserving the slot under lock before suspending on `subscribe_events_from_params` and rolling back on failure[^mcp-subs].
- **Single-decode HTTP route & lazy-SSE fast path (`routes.py`, `models.py`, `_core/http.py`)**:
  - Short-circuit `_check_tool_call_scopes()` before `decode_json(body)` when no tool scopes are configured[^mcp-routes].
  - Attach `parsed_body` on `MCPHttpRequest` so `_core/http.py` avoids double JSON decoding, duplicate frame validation, and triple host/origin checks[^mcp-http][^mcp-routes].
  - Skip `_dispatch_stateful_post_with_lazy_sse` task and future allocation when the negotiated session lacks sampling or elicitation client capabilities[^mcp-http].
- **DI cache & ASGI facade (`_core/tools.py`, `server.py`)**: Cache `(di_bindings, has_app_scope)` keyed by `(tool, registry)` with safe invalidation when registry providers change[^mcp-tools]. Deduplicate `MCPServer.as_asgi()` into shared `AsgiMCPApp`[^mcp-server].

## Test Matrix

| Case | File | Assertion |
|---|---|---|
| Per-owner stream cap, orphan cancel, headers, redaction | `core/test_streams.py` | Exceeding `max_streams_per_owner` yields HTTP 503; cancelled POST cancels `run_task`; non-upgraded reply retains `ETag` and `mcp_created_session_id`; error omits raw exception text. |
| Batch `AgentContext` isolation & compiled middleware | `core/test_lifecycle.py` | Concurrent batch items mutate context without cross-talk; middleware runs once per call with zero per-request wrapper rebuild. |
| Subscription filters & concurrent cap | `core/test_subscriptions.py` | `taskIds`/`resourceUris` filter delivered events; concurrent subscribe bursts never exceed cap. |
| Single JSON decode & lazy-SSE bypass | `core/test_http.py`, `test_routes.py`, `test_native_mount.py` | Unscoped POST decodes JSON once; clients without sampling/elicitation skip lazy-SSE task creation. |
| Cached DI bindings & `as_asgi` parity | `core/test_tools.py`, `test_server_facade.py` | Repeated tool calls reuse cached DI bindings; `MCPServer.as_asgi()` delegates cleanly to `AsgiMCPApp`. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/mcp/_core/streams.py src/py/vertebra/agent/mcp/_core/lifecycle.py src/py/vertebra/agent/mcp/_core/subscriptions.py src/py/vertebra/agent/mcp/_core/http.py src/py/vertebra/agent/mcp/_core/tools.py src/py/vertebra/agent/mcp/service.py src/py/vertebra/agent/mcp/routes.py src/py/vertebra/agent/mcp/models.py src/py/vertebra/agent/mcp/server.py
uv run --no-sync mypy src/py/vertebra/agent/mcp/_core/streams.py src/py/vertebra/agent/mcp/_core/lifecycle.py src/py/vertebra/agent/mcp/_core/subscriptions.py src/py/vertebra/agent/mcp/_core/http.py src/py/vertebra/agent/mcp/_core/tools.py src/py/vertebra/agent/mcp/service.py src/py/vertebra/agent/mcp/routes.py src/py/vertebra/agent/mcp/models.py src/py/vertebra/agent/mcp/server.py
uv run --no-sync pytest src/py/tests/unit/agent/mcp/core/test_streams.py src/py/tests/unit/agent/mcp/core/test_lifecycle.py src/py/tests/unit/agent/mcp/core/test_subscriptions.py src/py/tests/unit/agent/mcp/core/test_http.py src/py/tests/unit/agent/mcp/core/test_tools.py src/py/tests/unit/agent/mcp/test_routes.py src/py/tests/unit/agent/mcp/test_native_mount.py src/py/tests/unit/agent/mcp/test_server_facade.py -q --tb=short
```

## Acceptance Criteria

- Both POST progress and lazy-SSE streams enforce `max_streams_per_owner` (503), redact raw errors, preserve headers, and leave zero orphaned tasks.
- JSON-RPC batches isolate `AgentContext` per item; event subscriptions honor `taskIds`/`resourceUris` and prevent cap TOCTOU.
- Hot MCP POST requests decode JSON once, skip unused lazy-SSE allocation, and hit compiled middleware and cached tool DI bindings.

[^ch08-spec]: `../spec.md`
[^mcp-streams]: `src/py/vertebra/agent/mcp/_core/streams.py`
[^mcp-lifecycle]: `src/py/vertebra/agent/mcp/_core/lifecycle.py`
[^mcp-subs]: `src/py/vertebra/agent/mcp/_core/subscriptions.py`
[^mcp-http]: `src/py/vertebra/agent/mcp/_core/http.py`
[^mcp-tools]: `src/py/vertebra/agent/mcp/_core/tools.py`
[^mcp-service]: `src/py/vertebra/agent/mcp/service.py::MCPCore.add_middleware`
[^mcp-routes]: `src/py/vertebra/agent/mcp/routes.py`
[^mcp-server]: `src/py/vertebra/agent/mcp/server.py`
