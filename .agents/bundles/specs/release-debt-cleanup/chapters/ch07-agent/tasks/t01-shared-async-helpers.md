---
type: Task
id: "ch07-agent:t01"
chapter_id: ch07-agent
title: "Share await, stream-close, and identity helpers"
description: "Add one maybe_await, one quiet stream close, and one caller-identity resolver, and replace the copies in route, plugin, stdio, and bridge modules."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/agent/a2a/grpc_routes.py::resolve_caller"
  - "src/py/vertebra/agent/mcp/routes.py::MCPHttpHandler.request_context"
  - "src/py/vertebra/agent/mcp/routes.py::AsgiMCPApp._close_async_stream"
  - "src/py/vertebra/agent/mcp/routes.py::_WsgiStreamIterator.close"
  - "src/py/vertebra/agent/a2a/routes.py::A2AHttpHandler.request_context"
  - "src/py/vertebra/agent/a2a/routes.py::A2AHttpHandler._handle_rpc"
  - "src/py/vertebra/agent/plugin.py::AgentPlugin"
  - "src/py/vertebra/agent/mcp/stdio.py"
  - "src/py/vertebra/agent/mcp/bridge.py::_maybe_await"
  - "src/py/vertebra/agent/core/identity.py::IdentitySource"
files:
  - "src/py/vertebra/agent/core/_async.py"
  - "src/py/vertebra/agent/core/identity.py"
  - "src/py/vertebra/agent/mcp/routes.py"
  - "src/py/vertebra/agent/a2a/routes.py"
  - "src/py/vertebra/agent/a2a/grpc_routes.py"
  - "src/py/vertebra/agent/plugin.py"
  - "src/py/vertebra/agent/mcp/stdio.py"
  - "src/py/vertebra/agent/mcp/bridge.py"
tests:
  - "src/py/tests/unit/agent/test_core_and_observability.py"
  - "src/py/tests/unit/agent/test_a2a_grpc_binding.py"
  - "src/py/tests/unit/agent/test_a2a_http_bindings.py"
  - "src/py/tests/unit/agent/test_mcp_native_mount.py"
  - "src/py/tests/unit/agent/test_mcp_client_wire.py"
estimated_loc: 180
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T00:25:00Z"
last_verified_commit: f112e766
last_reviewed_commit: null
verification_evidence: "ruff/mypy/pyright + 421 agent unit tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: 9a2c359a
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
  - id: grpc-routes
    resource: src/py/vertebra/agent/a2a/grpc_routes.py
    title: "Existing resolve_caller identity helper"
tags:
  - agent
  - dedupe
  - async
---

# Share await, stream-close, and identity helpers

## Objective & Scope Boundary

Collapse three repeated idioms into shared helpers (scout findings 11, 12, 13)[^scout-agent]. This task creates the helpers and fixes the route, plugin, stdio, and bridge copies. Service modules adopt `maybe_await` in `t02`, `t04`, and `t05`. Class: `equivalent`[^root-spec].

## Bounded Read Manifest

- `src/py/vertebra/agent/a2a/grpc_routes.py::resolve_caller`[^grpc-routes]
- `src/py/vertebra/agent/mcp/routes.py::MCPHttpHandler.request_context`, `AsgiMCPApp._close_async_stream`, `_WsgiStreamIterator.close`
- `src/py/vertebra/agent/a2a/routes.py::A2AHttpHandler.request_context` and the stream `finally` block in `A2AHttpHandler._handle_rpc`
- `src/py/vertebra/agent/plugin.py` nested `_litestar_stream` inside `AgentPlugin`; `src/py/vertebra/agent/mcp/stdio.py` nested `_relay_session_notifications`
- `src/py/vertebra/agent/mcp/bridge.py::_maybe_await` and its seven call sites

## Contracts & Edge Cases

- New private module `src/py/vertebra/agent/core/_async.py` with a module docstring, `__all__ = ("aclose_quietly", "maybe_await")`, and:
  - `async def maybe_await[T](value: T | Awaitable[T]) -> T` returning `await value` when `inspect.isawaitable(value)`, else `value`.
  - `async def aclose_quietly(stream: object) -> None`: look up `aclose`, call it when callable, and suppress `BaseException`. Streams come from host code, so this probe is the one allowed copy.
- `src/py/vertebra/agent/core/identity.py`: add `async def resolve_caller_identity(source: IdentitySource | None, headers: Mapping[str, str], peer: str | None) -> CallerIdentity | None` with the body of `grpc_routes.resolve_caller`. Do not add it to `__all__`.
- `grpc_routes.resolve_caller` stays because it is in that module's `__all__`; its body becomes one `return await resolve_caller_identity(...)` line.
- Replace the `resolve_async = cast(...)` blocks in both `request_context` methods with `resolve_caller_identity`.
- Delete `AsgiMCPApp._close_async_stream`; its two callers use `aclose_quietly`. `_WsgiStreamIterator.close` calls `self._portal.call(aclose_quietly, self._stream)`.
- Replace the inline `getattr(stream, "aclose")` plus `suppress(BaseException)` blocks in `a2a/routes.py`, `plugin.py`, and `mcp/stdio.py` with `aclose_quietly`.
- Delete `bridge._maybe_await`; its callers import `maybe_await`.
- Hot-path perf guard: keep inline `x = f(); if inspect.isawaitable(x): x = await x` on hot per-request MCP and A2A paths (`MCPCore._handle_http`, tool dispatch) instead of `await maybe_await(f())`, because `maybe_await` allocates a coroutine object on every synchronous callback. Use `maybe_await` only on cold or lifecycle paths (bridge, teardown, registration, async DAG workflow steps).
- Keep `suppress(BaseException)` semantics exactly; changing cancellation behavior is out of scope.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Sync identity source | Source with only `resolve` | Resolved on a worker thread, as before. |
| Async identity source | Source with `resolve_async` | Awaited directly. |
| Stream close raises | `aclose` raises `RuntimeError` | Error suppressed; response finishes. |
| Bridge token source | Sync and async `get_token` | Both return the token. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/agent/test_a2a_grpc_binding.py src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/test_mcp_native_mount.py src/py/tests/unit/agent/test_mcp_client_wire.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/core src/py/vertebra/agent/mcp/routes.py src/py/vertebra/agent/a2a/routes.py src/py/vertebra/agent/a2a/grpc_routes.py src/py/vertebra/agent/plugin.py src/py/vertebra/agent/mcp/stdio.py src/py/vertebra/agent/mcp/bridge.py
uv run --no-sync mypy src/py/vertebra/agent/core src/py/vertebra/agent/mcp/routes.py src/py/vertebra/agent/a2a/routes.py src/py/vertebra/agent/a2a/grpc_routes.py src/py/vertebra/agent/plugin.py src/py/vertebra/agent/mcp/stdio.py src/py/vertebra/agent/mcp/bridge.py
```

## Acceptance Criteria

- `git grep -n "resolve_async = cast" src/py/vertebra/agent` returns nothing.
- `git grep -n "_maybe_await\|_close_async_stream" src/py/vertebra/agent` returns nothing.
- The listed tests pass unchanged.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
[^grpc-routes]: `src/py/vertebra/agent/a2a/grpc_routes.py` — Existing resolve_caller identity helper.
