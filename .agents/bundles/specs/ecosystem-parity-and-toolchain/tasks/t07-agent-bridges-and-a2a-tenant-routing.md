---
okf_version: "0.2"
kind: task
flow_id: ecosystem-parity-and-toolchain
task_id: t07
title: Direct Agent Bridges (agent_to_a2a, agent_to_mcp, mcp_to_tools) and A2A X-A2A-Tenant / agent_card_route_opt
state: completed
commit: ba6caa61
---

# t07: Direct Agent Bridges (`agent_to_a2a`, `agent_to_mcp`, `mcp_to_tools`) and A2A `X-A2A-Tenant` / `agent_card_route_opt`

## Read List

- `src/py/vertebra/agent/bridges/{a2a.py,mcp.py,__init__.py}`
- `src/py/vertebra/agent/a2a/{config.py,routes.py}`
- `src/py/vertebra/agent/{plugin.py,__init__.py}`

## Scope

1. **Direct agent bridges**: Add `agent_to_a2a(agent_or_group, ...)` in `bridges/a2a.py` and `agent_to_mcp`, `mcp_to_tools`, `discover_mcp_tools` (filtering app-only tools unless `include_app_only=True`) in `bridges/mcp.py`; export from `bridges/__init__.py` and `agent/__init__.py`.
2. **A2A `X-A2A-Tenant` fallback & `agent_card_route_opt`**: Add `tenant_header: str | None = "X-A2A-Tenant"` (validated) and `agent_card_route_opt: dict[str, Any]` on `A2AConfig`; implement strict `path > payload > header` tenant precedence in `A2AHttpHandler` preserving `path != payload` conflict errors and fail-closed `authorize_tenant`; apply `agent_card_route_opt` on both native `A2AHttpHandler.mount()` and `AgentPlugin._mount_litestar_a2a()`.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/agent/test_agent_bridges.py src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/test_a2a_bridge_wire.py src/py/tests/unit/agent/test_plugin.py -q`
