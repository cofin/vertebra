---
type: Task
id: "t10"
chapter_id: ch04-agent-and-apex
title: "Apply exact tool visibility through MCP"
description: "Apply exact tool visibility through MCP and verify the public behavior offline."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t09"]
read_set:
  - "src/py/vertebra/agent/mcp/registry/catalog.py::mcp_tool_visible_for"
  - "src/py/vertebra/agent/mcp/registry/catalog.py:93-104"
  - "src/py/vertebra/agent/mcp/registry/catalog.py:133-157"
  - "src/py/vertebra/agent/mcp/service.py:888-924"
  - "src/py/vertebra/agent/ui/a2ui.py::is_reserved_a2ui_tool"
  - "src/py/tests/unit/agent/ui/test_a2ui_extensions.py:182-222"
  - "src/py/tests/unit/agent/ui/test_a2ui_extensions.py:267-301"
files: ["src/py/vertebra/agent/mcp/registry/catalog.py","src/py/vertebra/agent/mcp/service.py"]
tests: ["src/py/tests/unit/agent/ui/test_a2ui_extensions.py"]
estimated_loc: 102
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 20626e04
sources:
  - id: seam
    resource: "repo:src/py/vertebra/agent/mcp/registry/catalog.py::mcp_tool_visible_for"
    title: "Apply exact tool visibility through MCP"
tags: [agents, compatibility]
---
# Apply exact tool visibility through MCP

## Objective & Scope Boundary

Apply exact tool visibility through MCP through `mcp_tool_visible_for`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/registry/catalog.py::mcp_tool_visible_for`
- `src/py/vertebra/agent/mcp/registry/catalog.py:93-104`
- `src/py/vertebra/agent/mcp/registry/catalog.py:133-157`
- `src/py/vertebra/agent/mcp/service.py:888-924`
- `src/py/vertebra/agent/ui/a2ui.py::is_reserved_a2ui_tool`
- `src/py/tests/unit/agent/ui/test_a2ui_extensions.py:182-222`
- `src/py/tests/unit/agent/ui/test_a2ui_extensions.py:267-301`

## Contracts & Edge Cases

Use is_reserved_a2ui_tool in has_a2ui_surface_for, mcp_tool_visible_for and MCPCore._prepare_a2ui_tool_call through the existing lazy UI import mechanism. Keep explicit metadata and audience rules independent. A custom prefix alone neither advertises the extension nor requires negotiation.

Update `has_a2ui_surface_for` (`catalog.py:101`) to recognize scalar and flat A2UI extension forms via shared `extract_a2ui_resource_uris`.

## Test Matrix

List and call a custom a2ui_report without negotiation. Each reserved name stays hidden from models and unavailable to unnegotiated callers. A negotiated app can dispatch it. Check explicit app-only visibility too.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/agent/ui/test_a2ui_extensions.py
uv run --no-sync ruff check src/py/vertebra/agent/mcp/registry/catalog.py src/py/vertebra/agent/mcp/service.py src/py/tests/unit/agent/ui/test_a2ui_extensions.py
```

## Acceptance Criteria

- [x] List and call a custom a2ui_report without negotiation.
- [x] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
