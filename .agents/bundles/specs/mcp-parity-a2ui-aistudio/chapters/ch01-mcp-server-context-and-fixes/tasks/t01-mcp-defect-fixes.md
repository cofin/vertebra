---
type: Task
id: "ch01-mcp-server-context-and-fixes:t01"
chapter_id: ch01-mcp-server-context-and-fixes
title: "Fix AgentPlugin shutdown, FastAPI/Starlette DELETE, ASGI/WSGI bindings, and HTTP cancellation"
description: "Register mcp_service.aclose in AgentPlugin shutdown hooks, allow DELETE in FastAPI/Starlette mount_mcp_routes, wire MCPBindingsConfig into AsgiMCPApp and WsgiMCPApp, and handle HTTP POST notifications/cancelled in MCPCore."
worksheet_format: full
status: stable
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/plugin.py:200-340"
  - "src/py/vertebra/agent/mcp/routes.py:550-830"
  - "src/py/vertebra/agent/mcp/_core/lifecycle.py:1-160"
  - "src/py/vertebra/extensions/fastapi/mcp.py:50-120"
  - "src/py/vertebra/extensions/starlette/mcp.py:55-130"
files:
  - src/py/vertebra/agent/plugin.py
  - src/py/vertebra/agent/mcp/routes.py
  - src/py/vertebra/agent/mcp/_core/lifecycle.py
  - src/py/vertebra/extensions/fastapi/mcp.py
  - src/py/vertebra/extensions/starlette/mcp.py
tests:
  - src/py/tests/unit/agent/test_plugin.py
  - src/py/tests/unit/agent/mcp/test_routes.py
estimated_loc: 180
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
completed_at: null
blocked_reason: null
sources:
  - id: src-agent-plugin
    resource: src/py/vertebra/agent/plugin.py
    title: "AgentPlugin"
tags:
  - mcp
  - bugfix
---

# Task t01: Fix AgentPlugin shutdown, FastAPI/Starlette DELETE, ASGI/WSGI bindings, and HTTP cancellation

## Objective & Scope Boundary

Fix the four verified MCP integration defects so all six framework mounts share identical shutdown lifecycle, HTTP method, auth binding, and cancellation behavior.

## Bounded Read Manifest

- `src/py/vertebra/agent/plugin.py:200-340`: Native, `AppConfig`, and Litestar shutdown hook registration.
- `src/py/vertebra/agent/mcp/routes.py:550-830`: `AsgiMCPApp` and `WsgiMCPApp` dispatchers.
- `src/py/vertebra/agent/mcp/_core/lifecycle.py:1-160`: `MCPCore` router registration and dispatch.
- `src/py/vertebra/extensions/fastapi/mcp.py:50-120`: FastAPI route registration.
- `src/py/vertebra/extensions/starlette/mcp.py:55-130`: Starlette route registration.

## Symbol & Signature Contracts

- Register `self.mcp_service.aclose` on shutdown in `src/py/vertebra/agent/plugin.py::AgentPlugin`.
- Add `"DELETE"` to allowed methods in `src/py/vertebra/extensions/fastapi/mcp.py::mount_mcp_routes` and `src/py/vertebra/extensions/starlette/mcp.py::mount_mcp_routes`.
- Accept `bindings: MCPBindingsConfig | None = None` on `AsgiMCPApp` and `WsgiMCPApp` in `src/py/vertebra/agent/mcp/routes.py`.
- Handle `notifications/cancelled` on HTTP POST in `src/py/vertebra/agent/mcp/_core/lifecycle.py`.

## Edge Cases & Error Semantics

- Deduplicate `mcp_service.aclose` across repeated `mount_native` calls.
- Cancel only active in-flight scopes owned by the requesting caller/session; ignore unknown request IDs silently per JSON-RPC notification semantics.

## Public-Seam Test Blueprint

- Add shutdown hook assertion in `src/py/tests/unit/agent/test_plugin.py`.
- Add `DELETE /mcp`, `AsgiMCPApp`/`WsgiMCPApp` `MCPBindingsConfig`, and HTTP POST `notifications/cancelled` tests in `src/py/tests/unit/agent/mcp/test_routes.py`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_plugin.py src/py/tests/unit/agent/mcp/test_routes.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/plugin.py src/py/vertebra/agent/mcp/routes.py src/py/vertebra/agent/mcp/_core/lifecycle.py src/py/vertebra/extensions/fastapi/mcp.py src/py/vertebra/extensions/starlette/mcp.py
```

## Acceptance Criteria

- [ ] `mcp_service.aclose` runs on shutdown across native Vertebra and Litestar apps.
- [ ] FastAPI and Starlette MCP mounts accept `DELETE`.
- [ ] `AsgiMCPApp` and `WsgiMCPApp` enforce `MCPBindingsConfig`.
- [ ] HTTP POST `notifications/cancelled` cancels matching in-flight requests.

## Notes & Discoveries

- Verified directly in code audit prior to planning.
