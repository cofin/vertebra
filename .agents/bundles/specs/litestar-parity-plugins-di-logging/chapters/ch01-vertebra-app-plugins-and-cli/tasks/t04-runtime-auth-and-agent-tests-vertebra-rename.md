---
type: Task
id: "ch01-vertebra-app-plugins-and-cli:t04"
chapter_id: ch01-vertebra-app-plugins-and-cli
title: "Migrate Server, Supervisor, Auth, and Agent Route Test Suites to Vertebra"
description: "Migrate the 8 server, supervisor, auth-association, cross-origin-isolation, and agent-route unit test suites to Vertebra and verify type-checking across all paired runtime and route modules."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch01-vertebra-app-plugins-and-cli:t02"
read_set:
  - "src/py/vertebra/server/_realtime.py:15-25"
  - "src/py/vertebra/supervisor/_worker.py:25-80"
  - "src/py/vertebra/framework/auth/associations.py:10-20"
  - "src/py/vertebra/agent/mcp/routes.py:40-50"
  - "src/py/vertebra/agent/a2a/routes.py:44-52"
  - "src/py/vertebra/agent/a2a/grpc_routes.py:32-38"
files: []
tests:
  - src/py/tests/unit/server/test_lazy_mounts.py
  - src/py/tests/unit/server/test_realtime_dispatch.py
  - src/py/tests/unit/server/test_routing.py
  - src/py/tests/unit/framework/test_app_associations.py
  - src/py/tests/unit/framework/test_cross_origin_isolation.py
  - src/py/tests/unit/agent/test_a2a_grpc_binding.py
  - src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py
  - src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py
estimated_loc: 115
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
  - id: vtb-app
    resource: src/py/vertebra/framework/_app.py::App
    title: "Application container rename scope"
  - id: vtb-agent-plugin
    resource: src/py/vertebra/agent/mcp/routes.py::MCPHttpHandler
    title: "Native MCP HTTP route mounting"
tags:
  - server
  - supervisor
  - auth
  - agent
  - vertebra-app
commit: 713518f2
---

# t04: Migrate Server, Supervisor, Auth, and Agent Route Test Suites to Vertebra

## Objective & Scope Boundary

Migrate the eight server, supervisor, auth-association, cross-origin-isolation, and agent-route unit test suites from `App` to `Vertebra`. Verify runtime behavior and static typing across the paired internal modules renamed in `t02`.

Out of scope: modifying `AgentPlugin` (`t09`), worker logging diagnostics (Chapter 04), or other test suites (`t12`).

## Bounded Read Manifest

- `src/py/vertebra/server/_realtime.py:15-25`, `src/py/vertebra/supervisor/_worker.py:25-80`, `src/py/vertebra/framework/auth/associations.py:10-20`
- `src/py/vertebra/agent/mcp/routes.py:40-50`, `src/py/vertebra/agent/a2a/routes.py:44-52`, `src/py/vertebra/agent/a2a/grpc_routes.py:32-38`
- Run `git grep -n -E '\bApp\b'` on the 8 listed test files before editing.

## Contracts & Edge Cases

- Replace all `from vertebra import App`, `from vertebra.framework import App`, `from vertebra.framework._app import App`, and `App(...)` calls with `Vertebra` across all eight test files.
- Preserve unrelated identifiers containing `App` (for example `AppAssociations`, `AsgiMCPApp`, `WsgiMCPApp`).
- Add a focused check in `test_app_associations.py` or `test_cross_origin_isolation.py` confirming `WelcomePageRenderer.render_html(Vertebra(debug=True))` contains `from vertebra import Vertebra` and omits `from vertebra import App`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Server & supervisor suites | `test_lazy_mounts.py`, `test_realtime_dispatch.py`, `test_routing.py` | Pass with `Vertebra` for composite mounts, nested realtime mounts, and worker targets |
| Auth & welcome suites | `test_app_associations.py`, `test_cross_origin_isolation.py` | Pass with `Vertebra`; welcome HTML renders `Vertebra` quickstart |
| Agent MCP & A2A route suites | `test_a2a_grpc_binding.py`, `test_mcp_protocol_sessions_and_sse.py`, `test_mcp_skills_and_ui_extensions.py` | Pass with `Vertebra` |
| Static typing | `mypy` and `pyright` on paired server, supervisor, auth, and agent route modules | Zero unresolved `App` imports |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/server/test_lazy_mounts.py src/py/tests/unit/server/test_realtime_dispatch.py src/py/tests/unit/server/test_routing.py src/py/tests/unit/framework/test_app_associations.py src/py/tests/unit/framework/test_cross_origin_isolation.py src/py/tests/unit/agent/test_a2a_grpc_binding.py src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py -q
uv run --no-sync ruff check src/py/tests/unit/server/test_lazy_mounts.py src/py/tests/unit/server/test_realtime_dispatch.py src/py/tests/unit/server/test_routing.py src/py/tests/unit/framework/test_app_associations.py src/py/tests/unit/framework/test_cross_origin_isolation.py src/py/tests/unit/agent/test_a2a_grpc_binding.py src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py
uv run --no-sync mypy src/py/vertebra/server/_realtime.py src/py/vertebra/supervisor/_worker.py src/py/vertebra/framework/auth/associations.py src/py/vertebra/agent/mcp/routes.py src/py/vertebra/agent/a2a/routes.py src/py/vertebra/agent/a2a/grpc_routes.py
uv run --no-sync pyright src/py/vertebra/server/_realtime.py src/py/vertebra/supervisor/_worker.py src/py/vertebra/framework/auth/associations.py src/py/vertebra/agent/mcp/routes.py src/py/vertebra/agent/a2a/routes.py src/py/vertebra/agent/a2a/grpc_routes.py
```

## Acceptance Criteria

- All eight unit test suites pass with zero `vertebra.App` references remaining.
- Ruff, Mypy, and Pyright pass cleanly across the verified modules.
