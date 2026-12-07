---
type: Task
id: "ch07-agent:t03"
chapter_id: ch07-agent
title: "Type MCP handlers and drop context re-checks"
description: "Give every MCPCore JSON-RPC handler a typed params and AgentContext signature and delete the re-narrowing it makes unnecessary."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/agent/mcp/service.py::MCPCore.__init__"
  - "src/py/vertebra/agent/mcp/service.py::MCPCore._dispatch_request"
  - "src/py/vertebra/agent/mcp/service.py::MCPCore.caller_owner"
  - "src/py/vertebra/agent/mcp/service.py::MCPCore.handle_tool_call"
  - "src/py/vertebra/agent/mcp/service.py::MCPCore._handle_tools_call"
  - "src/py/vertebra/agent/bridges/a2a.py"
  - "src/py/vertebra/agent/core/jsonrpc.py::callable_shape"
  - "src/py/vertebra/agent/core/jsonrpc.py::parse_request"
files:
  - "src/py/vertebra/agent/mcp/service.py"
  - "src/py/tests/unit/agent/test_mcp_core_and_plugin.py"
  - "src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py"
tests:
  - "src/py/tests/unit/agent/test_mcp_core_and_plugin.py"
  - "src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py"
  - "src/py/tests/unit/agent/test_mcp_tasks_wire.py"
  - "src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py"
estimated_loc: 260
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
verification_evidence: "ruff/mypy/pyright + 509 MCP/JSON-RPC tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: ff25a898
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
  - id: jsonrpc
    resource: src/py/vertebra/agent/core/jsonrpc.py
    title: "JSON-RPC parse_request and callable_shape"
tags:
  - agent
  - mcp
  - typing
  - over-check
---

# Type MCP handlers and drop context re-checks

## Objective & Scope Boundary

`MCPCore._dispatch_request` always passes a decoded `params` and an `AgentContext`, yet 26 handlers accept `params: Any = None, context: Any = None` and re-check both (scout findings 1 and 14, MCP part)[^scout-agent]. Type the router-only handlers and delete their re-checks. Class: `behavior_change`, internal; only tests call these handlers without a context[^root-spec].

`_handle_tools_call` is out of scope. The public, documented `MCPCore.handle_tool_call(params: Any = None, context: Any = None, *, exposure=...)` forwards to it, and `bridges/a2a.py` passes `AgentContext.current()`, which can be `None`. Its `params` check and its `current_agent_context()` fallback stay as they are.

## Bounded Read Manifest

- `MCPCore.__init__` router registrations (`self.router.register(...)`)
- `MCPCore._dispatch_request` and `MCPCore.caller_owner`
- `MCPCore.handle_tool_call` and `MCPCore._handle_tools_call` (public entry and its `current_agent_context()` fallback)
- `bridges/a2a.py` (calls `handle_tool_call` with `context=AgentContext.current()`)
- `core/jsonrpc.py::callable_shape` (finds the context argument by the name `context`) and `parse_request` (`require_object_params=True`)[^jsonrpc]

## Contracts & Edge Cases

- Every registered `_handle_*` method except `_handle_tools_call` becomes `(self, params: dict[str, Any] | None, context: AgentContext)` with no defaults. `_route_tools_call`, the router entry for `tools/call`, takes the same typed signature and still forwards with `defer_stateless_meta=True`. Keep the names `params` and `context`; `callable_shape` matches on them.
- `_handle_tools_call` keeps `params: Any = None, context: Any = None`, its `Mapping` check on `params`, and `caller = context if isinstance(context, AgentContext) else current_agent_context()`. `handle_tool_call` keeps its signature.
- `isinstance(params, Mapping)` becomes `params is not None`; `parse_request` guarantees a `dict` or `None`.
- Keep `isinstance` checks on values read out of `params`; those are wire values.
- `_with_meta` keeps `context: Any = None` and its fallback; `_handle_tools_call` and the task handlers call it without a context.
- Delete the `isinstance(context, AgentContext)` guards in the router-only handlers (every one except those in `_handle_tools_call` and `_with_meta`) and the `context is None` or `caller is None` branches that exist only for direct calls.
- `caller_owner(self, context: Any)` keeps its signature and its `None` branch; it is a public method of `MCPCore`, and `submit_client_response` calls it.
- Delete `_ = (params, context)` in `_handle_ping`; Ruff `ARG` rules are not enabled.
- Add one private `_require_task_id(params: dict[str, Any] | None) -> str` that raises the existing `INVALID_PARAMS` "Missing 'taskId'" error. `_handle_tasks_get`, `_handle_tasks_update`, and `_handle_tasks_cancel` call it.
- Rewrite the 32 direct `core._handle_*(...)` test calls to pass an `AgentContext` built the way the surrounding test builds one, or `AgentContext()`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| No params | `ping`, `tools/list` with `params` absent | Same result as before. |
| Missing task id | `tasks/get` with `{}` | `INVALID_PARAMS` with "Missing 'taskId'". |
| Initialize | `initialize` over HTTP | Session id and negotiated version recorded in `context.metadata`. |
| Direct handler call | Rewritten tests | Pass with an explicit context. |
| Public tool call without a context | `handle_tool_call({"name": ...})` with no `context`, inside a bound `AgentContext` | Runs with the bound context; same result as before. |
| A2A bridge tool call | `bridges/a2a.py` path with no current context | Same result as before; no `AttributeError`. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py src/py/tests/unit/agent/test_mcp_tasks_wire.py src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/mcp/service.py
uv run --no-sync mypy src/py/vertebra/agent/mcp/service.py
```

## Acceptance Criteria

- `git grep -n "context: Any = None" src/py/vertebra/agent/mcp/service.py` returns exactly three lines: `handle_tool_call`, `_handle_tools_call`, and `_with_meta`.
- `git grep -n "isinstance(context, AgentContext)" src/py/vertebra/agent/mcp/service.py` returns exactly two lines, in `_handle_tools_call` and `_with_meta`.
- The existing tests that call `handle_tool_call` without a context pass unchanged.
- Pyright on `src/py/vertebra/agent/mcp/service.py` reports no new errors.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
[^jsonrpc]: `src/py/vertebra/agent/core/jsonrpc.py` — JSON-RPC parse_request and callable_shape.
