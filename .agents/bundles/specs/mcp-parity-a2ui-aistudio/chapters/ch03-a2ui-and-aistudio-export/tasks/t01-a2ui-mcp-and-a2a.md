---
type: Task
id: "ch03-a2ui-and-aistudio-export:t01"
chapter_id: ch03-a2ui-and-aistudio-export
title: "Add A2UI v1.0 MCP and A2A protocol extensions coexisting with SEP-1865"
description: "Implement org.a2ui/ui capability negotiation, a2ui:// application/a2ui+json resources, _meta['org.a2ui/ui'] tool binding, rendererDataModel extraction, reserved app-only a2ui_* tools, and A2A v1.0 extension metadata and DataPart emission."
worksheet_format: full
status: stable
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/mcp/models.py:1-120"
  - "src/py/vertebra/agent/mcp/registry.py:400-540"
  - "src/py/vertebra/agent/mcp/service.py:1-160"
  - "src/py/vertebra/agent/a2a/service.py:1-160"
files:
  - src/py/vertebra/agent/ui/__init__.py
  - src/py/vertebra/agent/ui/a2ui.py
  - src/py/vertebra/agent/mcp/models.py
  - src/py/vertebra/agent/mcp/registry.py
  - src/py/vertebra/agent/mcp/service.py
  - src/py/vertebra/agent/a2a/service.py
tests:
  - src/py/tests/unit/agent/ui/test_a2ui_extensions.py
estimated_loc: 280
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
completed_at: null
blocked_reason: null
sources:
  - id: src-a2ui-spec
    resource: https://a2ui.org/
    title: "A2UI v1.0 Specification"
tags:
  - a2ui
  - mcp
  - a2a
---

# Task t01: Add A2UI v1.0 MCP and A2A protocol extensions coexisting with SEP-1865

## Objective & Scope Boundary

Implement A2UI v1.0 transport extensions on both MCP (`org.a2ui/ui`) and A2A (`https://a2ui.org/a2a-extension/a2ui/v1.0`) while keeping existing SEP-1865 `_meta.ui` (`ui://`) apps intact.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/models.py:1-120`: `UI_EXTENSION` and `UI_MIME_TYPE` constants.
- `src/py/vertebra/agent/mcp/registry.py:400-540`: SEP-1865 UI link validation and tool visibility filtering.
- `src/py/vertebra/agent/mcp/service.py:1-160`: Capability advertisement and tool call dispatch.
- `src/py/vertebra/agent/a2a/service.py:1-160`: `AgentCard.capabilities.extensions` and task artifact emission.

## Symbol & Signature Contracts

- Define `A2UI_MCP_EXTENSION = "org.a2ui/ui"`, `A2UI_MIME_TYPE = "application/a2ui+json"`, `A2UI_A2A_EXTENSION = "https://a2ui.org/a2a-extension/a2ui/v1.0"`, and capability negotiation helpers in `src/py/vertebra/agent/ui/a2ui.py`.
- Support `a2ui://` MCP resources, `_meta["org.a2ui/ui"]` tool metadata, `rendererDataModel` extraction, reserved app-only `a2ui_*` tools, and A2A `DataPart` emission.

## Edge Cases & Error Semantics

- Reject callers without an accepted A2UI capability invoking reserved `a2ui_*` tools with `-32021` on `2026-07-28` and `-32602` on `2025-11-25`.
- Preserve simultaneous `_meta["org.a2ui/ui"]` and `_meta["ui"]` on the same tool without overwriting either key.

## Public-Seam Test Blueprint

- Add `src/py/tests/unit/agent/ui/test_a2ui_extensions.py` verifying MCP capability negotiation, `a2ui://` resource reads, reserved tool enforcement across both eras, coexistence with `ui://`, and A2A `AgentCard` + `DataPart` output.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/ui/test_a2ui_extensions.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/ui src/py/vertebra/agent/mcp/registry.py src/py/vertebra/agent/a2a/service.py
```

## Acceptance Criteria

- [ ] A2UI v1.0 MCP and A2A extensions pass unit tests without breaking any existing SEP-1865 or A2A tests.

## Notes & Discoveries

- Follows A2UI v1.0 specification wire schemas strictly.
