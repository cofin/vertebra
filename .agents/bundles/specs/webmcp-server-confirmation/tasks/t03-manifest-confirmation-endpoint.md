---
type: Task
id: webmcp-server-confirmation:t03
chapter_id: null
title: Manifest confirmationEndpoint field and AgentPlugin default
description: Add WebMCPConfig.confirmation_endpoint, emit it as manifest confirmationEndpoint, and have AgentPlugin advertise its agent confirmation route.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/webmcp-server-confirmation/spec.md
  - src/py/vertebra/agent/mcp/webmcp.py
  - src/py/vertebra/agent/plugin.py
  - src/py/vertebra/agent/mcp/models.py
  - src/py/vertebra/agent/mcp/routes.py
  - src/py/tests/unit/agent/test_plugin.py
files:
  - src/py/vertebra/agent/mcp/webmcp.py
  - src/py/vertebra/agent/plugin.py
tests:
  - src/py/tests/unit/agent/test_plugin.py
estimated_loc: 90
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: py-webmcp
    resource: repo:src/py/vertebra/agent/mcp/webmcp.py::WebMCPConfig
    title: WebMCP manifest configuration and builder
  - id: py-plugin
    resource: repo:src/py/vertebra/agent/plugin.py::AgentPlugin
    title: AgentPlugin MCP config wiring and agent_base_path
  - id: py-mcp-config
    resource: repo:src/py/vertebra/agent/mcp/models.py::MCPConfig
    title: MCPConfig.webmcp field
  - id: py-mcp-routes
    resource: repo:src/py/vertebra/agent/mcp/routes.py::MCPHttpHandler
    title: MCPHttpHandler.webmcp manifest projection
  - id: py-plugin-tests
    resource: repo:src/py/tests/unit/agent/test_plugin.py::test_webmcp_manifest_uses_to_webmcp_dict_and_preserves_consequential_precedence
    title: Existing WebMCP manifest tests in the plugin suite
tags: [webmcp, agent, mcp, manifest, tdd]
---

# t03: Manifest confirmationEndpoint field and AgentPlugin default

## Objective & Scope Boundary

Implement spec requirements R5 and R6 using the contracts in spec section 2.3.
`WebMCPConfig` and `WebMCPManifest` live in `webmcp.py`[^py-webmcp].
`AgentPlugin` owns `agent_base_path` and builds `MCPCore` from `MCPConfig` in its non-`MCPServer` branch[^py-plugin][^py-mcp-config].
Out of scope: TypeScript (t01, t02), docs (t04), framework-extension MCP mounts, and the pre-built `MCPServer` branch.

## Bounded Read Manifest

- `webmcp.py`: `WebMCPConfig`, `WebMCPManifest`, `build_webmcp_manifest`.
- `plugin.py`: `AgentPluginConfig.mcp` and `agent_base_path`, and the `else:` branch of `AgentPlugin.__init__` where `mcp_cfg = raw_mcp` feeds `MCPCore(...)`.
- `routes.py`: `MCPHttpHandler.webmcp()` returns the projected manifest dict[^py-mcp-routes].
- `test_plugin.py`: the WebMCP manifest tests and `AgentPlugin` construction patterns[^py-plugin-tests].

## Contracts & Edge Cases

- Add `confirmation_endpoint: str | None = None` to `WebMCPConfig` after `mcp_endpoint`, with an attribute docstring.
- Add `confirmation_endpoint: str | None = None` to `WebMCPManifest` between `mcp_endpoint` and `tools`, and add `"confirmation_endpoint": "confirmationEndpoint"` to its `rename` map.
- `build_webmcp_manifest` passes `confirmation_endpoint=cfg.confirmation_endpoint`. An unset value serializes as JSON `null`; do not enable `omit_defaults`.
- Add module-private `_advertise_confirmation_endpoint(config, agent_base_path)` to `plugin.py`, as specified in spec section 2.3. It returns `config` unchanged unless `isinstance(config.webmcp, WebMCPConfig)` and `config.webmcp.confirmation_endpoint is None`. Otherwise it returns `msgspec.structs.replace` copies with `f"{agent_base_path.rstrip('/')}/confirmations/{{token}}"`.
- Apply it in the `MCPConfig` branch only: `mcp_cfg = _advertise_confirmation_endpoint(raw_mcp, self.config.agent_base_path) if raw_mcp is not None else None`, before `ToolRegistry` and `MCPCore` use `mcp_cfg`.
- Import `WebMCPConfig` from `vertebra.agent.mcp.webmcp` at module top level. Use no inline `#` comments, no `from __future__ import annotations` in new code, and PEP 604 types.
- The manifest is memoized by `MCPHttpHandler`; no request path changes.

## Test Matrix

Add tests to `src/py/tests/unit/agent/test_plugin.py`:

| Test | Setup | Assertion |
| --- | --- | --- |
| `test_webmcp_manifest_emits_confirmation_endpoint` | `build_webmcp_manifest([], WebMCPConfig(confirmation_endpoint="/x/confirm/{token}"))` and the default config, via `msgspec.to_builtins` | `"confirmationEndpoint"` equals the template; default emits `None` |
| `test_agent_plugin_advertises_confirmation_endpoint_from_base_path` | `AgentPlugin(AgentPluginConfig(agent_base_path="/assist/", mcp=MCPConfig(webmcp=WebMCPConfig())))` | `plugin.mcp_http_handler.webmcp()["confirmationEndpoint"] == "/assist/confirmations/{token}"` |
| `test_agent_plugin_keeps_explicit_confirmation_endpoint` | `WebMCPConfig(confirmation_endpoint="https://api.example.com/c/{token}")` | Value preserved verbatim |
| `test_agent_plugin_without_webmcp_config_serves_no_manifest` | `MCPConfig()` with `webmcp=None` | `plugin.mcp_http_handler.webmcp_path is None` |

Assert on observable manifest output only; do not snapshot whole manifests.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/mcp/webmcp.py src/py/vertebra/agent/plugin.py src/py/tests/unit/agent/test_plugin.py
uv run --no-sync ruff format --check src/py/vertebra/agent/mcp/webmcp.py src/py/vertebra/agent/plugin.py src/py/tests/unit/agent/test_plugin.py
uv run --no-sync mypy src/py/vertebra/agent/mcp/webmcp.py src/py/vertebra/agent/plugin.py
uv run --no-sync pytest src/py/tests/unit/agent/test_plugin.py -q --tb=short
```

## Acceptance Criteria

- R5 and R6 hold, and all four new tests pass with the existing plugin suite.
- `confirmationEndpoint` appears in every served WebMCP manifest, as a template or `null`.
- A pre-built `MCPServer` config is never modified.

[^py-webmcp]: repo:src/py/vertebra/agent/mcp/webmcp.py::WebMCPConfig
[^py-plugin]: repo:src/py/vertebra/agent/plugin.py::AgentPlugin
[^py-mcp-config]: repo:src/py/vertebra/agent/mcp/models.py::MCPConfig
[^py-mcp-routes]: repo:src/py/vertebra/agent/mcp/routes.py::MCPHttpHandler
[^py-plugin-tests]: repo:src/py/tests/unit/agent/test_plugin.py::test_webmcp_manifest_uses_to_webmcp_dict_and_preserves_consequential_precedence
