---
type: Task
id: "ch01-vertebra-app-plugins-and-cli:t09"
chapter_id: ch01-vertebra-app-plugins-and-cli
title: "Migrate AgentPlugin to AppConfig, InitPlugin, ReceiveRoutePlugin, and on_app_ready"
description: "Update AgentPlugin to implement InitPlugin and ReceiveRoutePlugin against Vertebra AppConfig using the explicit AppConfig.on_app_ready contract while preserving Litestar dual-mode support and migrating agent unit tests."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch01-vertebra-app-plugins-and-cli:t02"
read_set:
  - "src/py/vertebra/agent/plugin.py:1-215"
  - "src/py/vertebra/agent/mcp/routes.py:355-375"
  - "src/py/vertebra/agent/a2a/routes.py:485-505"
  - "src/py/vertebra/framework/_plugins.py::InitPlugin"
  - "src/py/vertebra/framework/_plugins.py::ReceiveRoutePlugin"
  - "src/py/tests/unit/agent/test_mcp_core_and_plugin.py:1-80"
files:
  - src/py/vertebra/agent/plugin.py
tests:
  - src/py/tests/unit/agent/test_mcp_core_and_plugin.py
  - src/py/tests/unit/agent/test_mcp_native_mount.py
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
estimated_loc: 155
plan_revision: 2
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:35:00Z"
sources:
  - id: vtb-agent-plugin
    resource: src/py/vertebra/agent/plugin.py::AgentPlugin
    title: "First-party dual native/Litestar AgentPlugin"
tags:
  - plugins
  - agent
  - mcp
  - a2a
commit: 713518f2
---

# t09: Migrate AgentPlugin to AppConfig, InitPlugin, ReceiveRoutePlugin, and on_app_ready

## Objective & Scope Boundary

Update `AgentPlugin` in `src/py/vertebra/agent/plugin.py` to implement `InitPlugin` and `ReceiveRoutePlugin` directly against Vertebra `AppConfig`. Use the explicit `AppConfig.on_app_ready` contract from `t01`/`t02` for native MCP/A2A mounting, preserve Litestar dual-mode compatibility and `mount_native(app)`, and migrate the three paired agent test files to `Vertebra`.

Out of scope: modifying `MCPHttpHandler`, `A2AHttpHandler`, or `agent/{mcp,a2a}/routes.py` (renamed in `t02`, tests in `t04`).

## Bounded Read Manifest

- `src/py/vertebra/agent/plugin.py:1-215` (`AgentPlugin.__init__`, `mount_native`, `on_app_init`)
- `src/py/vertebra/agent/mcp/routes.py:355-375` (`MCPHttpHandler.mount` setting `self._app = app` and publishing discovery docs)
- `src/py/vertebra/agent/a2a/routes.py:485-505` (`A2AHttpHandler.mount` publishing discovery docs and calling `mount_a2a_grpc`)
- `src/py/vertebra/framework/_plugins.py::InitPlugin`, `ReceiveRoutePlugin`
- `src/py/tests/unit/agent/test_mcp_core_and_plugin.py:1-80`

## Symbol & Signature Contracts

### `src/py/vertebra/agent/plugin.py`

- Import `AppConfig` from `vertebra.framework._config` and `InitPlugin`, `ReceiveRoutePlugin` from `vertebra.framework._plugins` at module level (zero function-scoped `import` statements, honoring `src/py/tests/unit/framework/test_typing.py::test_chapter_modules_have_no_disallowed_function_scoped_imports`).
- `class AgentPlugin(InitPlugin, ReceiveRoutePlugin)`:
  - `mount_native(self, app: Vertebra) -> None`: preserved for direct imperative mounting on a `Vertebra` instance.
  - `_mount_native_protocols(self, app: Vertebra) -> None`: shared helper invoked by `on_app_ready` (and reused by `mount_native`) that calls `self.mcp_http_handler.mount(app, identity_source=self.config.identity_source)` and `self.a2a_http_handler.mount(app, identity_source=self.config.identity_source)`. Because `Vertebra.__init__` runs `on_app_ready` after `route_handlers` registration, all `@mcp.tool` routes are already discovered via `receive_route`, `MCPHttpHandler._app` binds to `app`, discovery documents publish cleanly, and `mount_a2a_grpc(app, ...)` mounts gRPC routes when enabled.
  - `on_app_init(self, app_config: Any) -> Any`:
    - When `isinstance(app_config, Vertebra)`: delegates to `self.mount_native(app_config)` and returns `app_config`.
    - When `isinstance(app_config, AppConfig)` (native Vertebra pre-freeze `AppConfig`):
      - Populates `app_config.state` with `mcp_registry`, `mcp_service`, `skill_catalog`, `a2a_service`, `agent_runtime`, `agent_observability`, `agent_chat_controller`.
      - Registers plain zero-argument callables for `"mcp_registry"` and `"agent_runtime"` in `app_config.dependencies` via `setdefault` (zero `Provide` import so DI v2 and Chapter 02 DI v3 both accept them).
      - Appends chat endpoints (`POST /chat`, `POST /turns`, `POST /turns/async`, `GET /turns/{turn_id}/stream`, `POST /confirmations/{token}`, `GET /sessions/{session_id}`, `DELETE /sessions/{session_id}` under `agent_base_path`) as `Route` objects onto `app_config.route_handlers`, and calls `self.chat_controller.mark_native_mount()`.
      - Appends `self._mount_native_protocols` onto `app_config.on_app_ready`.
      - When `self.a2a_service is not None`, constructs `self.a2a_http_handler` if needed and appends `self.a2a_service.aclose` onto `app_config.on_shutdown`.
      - Returns `app_config`.
    - Otherwise (Litestar `AppConfig` path): preserves existing Litestar handler discovery, `litestar.di.Provide` registration, and `_mount_litestar_routes` behavior unchanged.
  - `receive_route(self, route: Route) -> None`: inspects `route.handler` for MCP decorators (`_mcp_tool_meta`, `_mcp_resource`, `_mcp_resource_template`, `_mcp_prompt`) and registers them onto `self.mcp_registry` automatically as routes are added to `Vertebra`.

## Edge Cases & Error Semantics

- `Vertebra(route_handlers=[my_tool_handler], plugins=[AgentPlugin()])` discovers `@mcp.tool` routes via `receive_route` before `on_app_ready` runs `MCPHttpHandler.mount(app)`, so `/.well-known/mcp` manifests include the discovered tool and `app.discovery_documents` is populated.
- Registering `AgentPlugin` on a Litestar application continues to take the Litestar branch without touching native Vertebra `AppConfig` logic.
- Calling `agent_plugin.mount_native(app)` directly on a `Vertebra` instance continues to work identically and does not double-register shutdown hooks.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Native `Vertebra(plugins=[AgentPlugin()])` | Native `Vertebra` with `@mcp_tool` route + `AgentPlugin()` | `app.plugins.get(AgentPlugin)` succeeds; tool discovered via `receive_route`; `mcp_registry` and `agent_runtime` in `app.dependencies`; `/mcp` and `/agent/chat` indexed; MCP discovery docs published on `app` |
| A2A native mount via `AppConfig` | `Vertebra(plugins=[AgentPlugin(AgentPluginConfig(a2a=...))])` | A2A routes and discovery document published on `app`; `a2a_service.aclose` registered on `on_shutdown` |
| Direct `mount_native(Vertebra())` | Imperative `plugin.mount_native(app)` | Works cleanly with `Vertebra` |
| Litestar `AgentPlugin` parity | Litestar app with `AgentPlugin()` | Existing Litestar tests remain green |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/agent/test_mcp_native_mount.py src/py/tests/unit/agent/test_a2a_http_bindings.py -q
uv run --no-sync ruff check src/py/vertebra/agent/plugin.py src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/agent/test_mcp_native_mount.py src/py/tests/unit/agent/test_a2a_http_bindings.py
uv run --no-sync mypy src/py/vertebra/agent/plugin.py
uv run --no-sync pyright src/py/vertebra/agent/plugin.py
```

## Acceptance Criteria

- `AgentPlugin` implements `InitPlugin` and `ReceiveRoutePlugin`, binds to `AppConfig.on_app_ready`, contains zero function-scoped runtime `import` statements, and passes all three agent test suites, Ruff, Mypy, and Pyright.

## Notes & Discoveries

- Root `vtb ai` is registered unconditionally on `root_cli` in `src/py/vertebra/cli/__init__.py`, so `AgentPlugin` omits a redundant `CLIPlugin` mixin.
