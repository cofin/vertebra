---
type: Task
id: "ch08:t04"
chapter_id: ch08-agent-mcp-wasm-typescript
title: "MCP proxy, client Last-Event-ID, transport deadlocks/mixin, and auth locks"
description: "Fix SSE Last-Event-ID resumability and GET SSE stalls, eliminate proxy 50-item truncation with TaskGroup fan-out and in-process _CoreProxyBackend._rpc, resolve stdio callback deadlock, factor _MCPTransportMethodsMixin, and add 3.14t auth locks."
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/agent/mcp/proxy.py
  - src/py/vertebra/agent/mcp/client/models.py
  - src/py/vertebra/agent/mcp/client/http.py
  - src/py/vertebra/agent/mcp/client/facade.py
  - src/py/vertebra/agent/mcp/transports/stdio.py
  - src/py/vertebra/agent/mcp/transports/memory.py
  - src/py/vertebra/agent/mcp/transports/multi.py
  - src/py/vertebra/agent/mcp/auth.py
files:
  - src/py/vertebra/agent/mcp/proxy.py
  - src/py/vertebra/agent/mcp/client/models.py
  - src/py/vertebra/agent/mcp/client/http.py
  - src/py/vertebra/agent/mcp/client/facade.py
  - src/py/vertebra/agent/mcp/transports/_mixin.py
  - src/py/vertebra/agent/mcp/transports/stdio.py
  - src/py/vertebra/agent/mcp/transports/memory.py
  - src/py/vertebra/agent/mcp/transports/multi.py
  - src/py/vertebra/agent/mcp/auth.py
tests:
  - src/py/tests/unit/agent/mcp/test_client.py
  - src/py/tests/unit/agent/mcp/test_stdio.py
  - src/py/tests/unit/agent/mcp/test_multi_transport_client.py
  - src/py/tests/unit/agent/mcp/test_auth.py
  - src/py/tests/unit/agent/mcp/test_proxy.py
estimated_loc: 460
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
  - id: mcp-proxy
    resource: repo:src/py/vertebra/agent/mcp/proxy.py
    title: "MCP ProxyDispatcher and _CoreProxyBackend"
  - id: mcp-client-models
    resource: repo:src/py/vertebra/agent/mcp/client/models.py
    title: "MCP client SSE chunk parser"
  - id: mcp-client-http
    resource: repo:src/py/vertebra/agent/mcp/client/http.py
    title: "MCP HTTP client SSE reconnect and server requests"
  - id: mcp-stdio
    resource: repo:src/py/vertebra/agent/mcp/transports/stdio.py
    title: "MCP stdio stdout reader notification deadlock"
  - id: mcp-memory
    resource: repo:src/py/vertebra/agent/mcp/transports/memory.py
    title: "MCP in-memory transport SSE relay"
  - id: mcp-multi
    resource: repo:src/py/vertebra/agent/mcp/transports/multi.py
    title: "MultiServerMCPTransport pagination and fan-out"
  - id: mcp-auth
    resource: repo:src/py/vertebra/agent/mcp/auth.py
    title: "MCPAuthPolicy and MCPTokenProvider 3.14t locking"
tags:
  - mcp
  - proxy
  - transports
  - concurrency
  - debloat
---

# ch08:t04: MCP proxy, client Last-Event-ID, transport deadlocks/mixin, and auth locks

## Objective & Scope Boundary

Implement R8.4 across MCP proxy composition, HTTP client resumability, stdio/memory/multi transports, shared transport method consolidation, and `3.14t` auth locks[^ch08-spec]. Create `src/py/tests/unit/agent/mcp/test_proxy.py` as a new canonical proxy test suite owned exclusively by `ch08:t04` (running `src/py/tests/unit/agent/mcp/test_composition_and_openapi.py` read-only during verification without editing it), and keep all production and test edits strictly disjoint from `ch08:t03` (`_core/`, `service.py`, `routes.py`, `server.py`) and `ch08:t05` (`oauth_proxy/`, `openapi.py`, `mrtr.py`, `skills.py`, `test_composition_and_openapi.py`).

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/proxy.py` — `ProxyDispatcher.list_*`, `_CoreProxyBackend._rpc`[^mcp-proxy].
- `src/py/vertebra/agent/mcp/client/{models,http}.py` — `_iter_sse_chunks`, `_last_event_id`, GET SSE reader loop[^mcp-client-models][^mcp-client-http].
- `src/py/vertebra/agent/mcp/transports/{stdio,memory,multi}.py` — `_read_stdout_loop`, memory SSE relay, multi-server pagination[^mcp-stdio][^mcp-memory][^mcp-multi].
- `src/py/vertebra/agent/mcp/auth.py` — `MCPAuthPolicy.authorize`, `MCPTokenProvider`[^mcp-auth].

## Contracts & Edge Cases

- **Client `Last-Event-ID` & non-blocking GET SSE (`client/models.py`, `client/http.py`)**:
  - Parse SSE `id:` fields in `_iter_sse_chunks` (ignoring values containing `NUL`, clearing on empty `id:` per SSE spec) and assign `self._last_event_id` in `client/http.py` so reconnects send `Last-Event-ID`[^mcp-client-models][^mcp-client-http].
  - Spawn background tasks (tracked and cancelled on client close) for server-initiated requests on GET SSE so nested callbacks never stall or deadlock the reader loop[^mcp-client-http].
- **Proxy catalog pagination, `TaskGroup` & direct RPC (`proxy.py`)**:
  - Loop local catalog cursors until exhausted so `list_tools`, `list_resources`, `list_resource_templates`, and `list_prompts` never truncate at 50 items[^mcp-proxy].
  - Fan out `ProxyDispatcher.list_*` across mounted backends concurrently via `asyncio.TaskGroup`, dispatch `_CoreProxyBackend._rpc` directly in-process without JSON encode/decode round-trips, and factor generic `_merge_catalog()` (-160 LOC)[^mcp-proxy].
- **Transports deadlock, pagination & mixin dedup (`transports/{_mixin,stdio,memory,multi}.py`, `client/facade.py`)**:
  - Offload notification callback dispatch in `transports/stdio.py` (`_read_stdout_loop`) via a bounded worker queue/task so callbacks can issue re-entrant RPCs without deadlocking stdout reads[^mcp-stdio].
  - Avoid blocking `transports/memory.py` SSE relay on server-initiated requests or notifications[^mcp-memory].
  - Honor pagination `cursor` and parallelize fan-out with `asyncio.TaskGroup` in `MultiServerMCPTransport`[^mcp-multi].
  - Extract internal `_MCPTransportMethodsMixin` (`mcp/transports/_mixin.py`) shared across `stdio`, `memory`, `multi`, and `client/http` (-500 to -700 LOC) preserving all typed signatures.
- **3.14t auth locks (`auth.py`)**: Guard `_verifications` reads in `MCPAuthPolicy.authorize()` with `_verifications_lock` and guard `MCPTokenProvider._locks` and `_generation` mutations with a `threading.Lock`[^mcp-auth].

## Test Matrix

| Case | File | Assertion |
|---|---|---|
| `Last-Event-ID` parse & GET SSE server request | `test_client.py` | Reconnect sends parsed SSE `id:` in `Last-Event-ID`; nested server-initiated RPC on GET SSE completes without deadlock. |
| Proxy 50+ catalog, parallel fan-out & direct RPC | `test_proxy.py` (new canonical file) + read-only `test_composition_and_openapi.py` | Local server with 75 tools exposes all 75 through `ProxyDispatcher`; `_CoreProxyBackend._rpc` bypasses JSON serialization; existing composition tests stay green. |
| Stdio re-entrant notification & multi-server cursor | `test_stdio.py`, `test_multi_transport_client.py` | Notification callback calling `call_tool()` over stdio completes within timeout; `MultiServerMCPTransport` paginates with `cursor`. |
| Free-threaded `MCPAuthPolicy` & `MCPTokenProvider` | `test_auth.py` | Barrier-synchronized threads concurrently authorize and refresh tokens without `RuntimeError` or stale generation races. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/mcp/proxy.py src/py/vertebra/agent/mcp/client src/py/vertebra/agent/mcp/transports src/py/vertebra/agent/mcp/auth.py
uv run --no-sync mypy src/py/vertebra/agent/mcp/proxy.py src/py/vertebra/agent/mcp/client src/py/vertebra/agent/mcp/transports src/py/vertebra/agent/mcp/auth.py
uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_client.py src/py/tests/unit/agent/mcp/test_stdio.py src/py/tests/unit/agent/mcp/test_multi_transport_client.py src/py/tests/unit/agent/mcp/test_auth.py src/py/tests/unit/agent/mcp/test_proxy.py src/py/tests/unit/agent/mcp/test_composition_and_openapi.py -q --tb=short
```

## Acceptance Criteria

- MCP HTTP clients resume streams with parsed `Last-Event-ID` and handle server-initiated GET SSE requests without deadlocking.
- `ProxyDispatcher` returns all items beyond 50, executes parallel backend discovery, and dispatches in-process core RPCs directly, verified by new canonical `src/py/tests/unit/agent/mcp/test_proxy.py` plus read-only `test_composition_and_openapi.py`.
- `transports/stdio.py` never deadlocks on re-entrant notification RPCs; `_MCPTransportMethodsMixin` and `_merge_catalog` trim ~660–860 LOC cleanly.
- `MCPAuthPolicy` and `MCPTokenProvider` pass multi-threaded contention tests cleanly.

[^ch08-spec]: `../spec.md`
[^mcp-proxy]: `src/py/vertebra/agent/mcp/proxy.py`
[^mcp-client-models]: `src/py/vertebra/agent/mcp/client/models.py`
[^mcp-client-http]: `src/py/vertebra/agent/mcp/client/http.py`
[^mcp-stdio]: `src/py/vertebra/agent/mcp/transports/stdio.py`
[^mcp-memory]: `src/py/vertebra/agent/mcp/transports/memory.py`
[^mcp-multi]: `src/py/vertebra/agent/mcp/transports/multi.py`
[^mcp-auth]: `src/py/vertebra/agent/mcp/auth.py`
