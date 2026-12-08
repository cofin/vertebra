---
type: Task
id: "ch07-agent:t16"
chapter_id: ch07-agent
title: "Split MCPCore private handlers into mixin modules"
description: "Move MCPCore private handler groups from the 4,337-line mcp/service.py into private mixin modules while MCPCore and its public methods stay in service.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch07-agent:t03"
  - "ch07-agent:t04"
  - "ch07-agent:t06"
read_set:
  - "src/py/vertebra/agent/mcp/service.py::MCPCore"
  - "src/py/vertebra/agent/mcp/service.py::_PendingServerRequest"
  - "src/py/vertebra/agent/mcp/service.py::_ListenRegistration"
  - "docs/reference/mcp.md"
files:
  - "src/py/vertebra/agent/mcp/service.py"
  - "src/py/vertebra/agent/mcp/_core/__init__.py"
  - "src/py/vertebra/agent/mcp/_core/base.py"
  - "src/py/vertebra/agent/mcp/_core/http.py"
  - "src/py/vertebra/agent/mcp/_core/streams.py"
  - "src/py/vertebra/agent/mcp/_core/subscriptions.py"
  - "src/py/vertebra/agent/mcp/_core/lifecycle.py"
  - "src/py/vertebra/agent/mcp/_core/tools.py"
  - "src/py/vertebra/agent/mcp/_core/resources.py"
  - "src/py/vertebra/agent/mcp/_core/skills.py"
  - "src/py/vertebra/agent/mcp/_core/tasks.py"
tests:
  - "src/py/tests/unit/agent/test_mcp_core_and_plugin.py"
  - "src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py"
  - "src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py"
  - "src/py/tests/unit/agent/test_mcp_native_mount.py"
  - "src/py/tests/unit/agent/test_mcp_tasks_wire.py"
estimated_loc: 4400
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
verification_evidence: "ruff/mypy/pyright + 410 MCP tests; service.py 686L, max _core 752L"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: 466285ac
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
  - id: mcp-docs
    resource: docs/reference/mcp.md
    title: "mkdocstrings entry for vertebra.agent.mcp.service.MCPCore"
tags:
  - agent
  - mcp
  - file-split
---

# Split MCPCore private handlers into mixin modules

## Objective & Scope Boundary

Split `mcp/service.py` along the scout's seams (scout section 3, R6)[^scout-agent][^root-spec]. `docs/reference/mcp.md` renders `vertebra.agent.mcp.service.MCPCore`, so the class and its public methods stay in `service.py`[^mcp-docs]. Only underscore methods move. Pure move; no logic edits.

## Bounded Read Manifest

- `mcp/service.py`, read in full after `t03`, `t04`, and `t06` land
- `docs/reference/mcp.md` (`::: vertebra.agent.mcp.service.MCPCore`)

## Contracts & Edge Cases

- New private package `src/py/vertebra/agent/mcp/_core/` with an empty-docstring `__init__.py` and these modules, each holding one mixin class:

| Module | Mixin | Moves |
| --- | --- | --- |
| `base.py` | `CoreBase` | Class-level attribute annotations shared by all mixins; no methods |
| `http.py` | `HttpHandlers` | `_handle_http`, `_handle_get`, header, CORS, and ETag helpers |
| `streams.py` | `StreamHandlers` | SSE frames, session streams, POST progress stream, server-initiated requests, `_PendingServerRequest` |
| `subscriptions.py` | `SubscriptionHandlers` | `subscriptions/listen`, authorization, list-changed emit, `_ListenRegistration` |
| `lifecycle.py` | `LifecycleHandlers` | initialize, ping, logging, discover, capabilities, negotiation, `_dispatch_request`, page cache |
| `tools.py` | `ToolHandlers` | tools list and call, confirmation, continuation, output formatting, task start |
| `resources.py` | `ResourceHandlers` | resources, prompts, completion |
| `skills.py` | `SkillHandlers` | skills and directory read |
| `tasks.py` | `TaskHandlers` | `tasks/*` handlers and queued execution |

- `MCPCore(HttpHandlers, StreamHandlers, SubscriptionHandlers, LifecycleHandlers, ToolHandlers, ResourceHandlers, SkillHandlers, TaskHandlers)` keeps `__init__`, broker resolution, `aclose`, `validate`, `register_*`, `handle`, `reject_early`, `caller_owner`, and the `__all__` constants.
- `_handle_http` moves as one unit. Breaking it into smaller methods would add call frames on a per-request path, so it stays inline.
- Method names stay so the tests that call `core._handle_*`, `core._listen_registrations`, and `core._pages` keep working.
- Type-only imports in mixin modules sit under `TYPE_CHECKING`. No function-local imports.
- Mixins hold no `__init__` and no state of their own.
- Run `uv run --no-sync python -c "import vertebra.agent.mcp.service"` to catch import cycles.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Import | `import vertebra.agent.mcp.service` | No cycle. |
| Private handler access | Tests calling `core._handle_*` | Pass unchanged. |
| Docs path | `vertebra.agent.mcp.service.MCPCore.handle` | Still defined in `service.py`. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py src/py/tests/unit/agent/test_mcp_native_mount.py src/py/tests/unit/agent/test_mcp_tasks_wire.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/mcp
uv run --no-sync mypy src/py/vertebra/agent/mcp
uv run --no-sync pyright src/py/vertebra/agent/mcp
```

## Acceptance Criteria

- `mcp/service.py` is under 700 lines and each `_core` module is under 1,000 lines.
- `git diff --stat` shows moves with no logic edits beyond imports and class headers.
- The listed tests pass unchanged.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
[^mcp-docs]: `docs/reference/mcp.md` — mkdocstrings entry for vertebra.agent.mcp.service.MCPCore.
