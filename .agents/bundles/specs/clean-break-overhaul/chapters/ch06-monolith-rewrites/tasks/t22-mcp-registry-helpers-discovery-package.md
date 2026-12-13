---
type: Task
id: "ch06:t22"
chapter_id: ch06-monolith-rewrites
title: "Convert agent/mcp/registry.py into registry/{__init__,helpers,discovery,core}.py"
description: "Convert agent/mcp/registry.py into a same-name package extracting UI/tag/digest helpers and route/controller discovery into dedicated submodules."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t21"
read_set:
  - "src/py/vertebra/agent/mcp/registry.py:50-150"
  - "src/py/vertebra/agent/mcp/registry.py:990-1210"
  - "src/py/vertebra/agent/mcp/registry.py:1530-1695"
files:
  - src/py/vertebra/agent/mcp/registry.py
  - src/py/vertebra/agent/mcp/registry/__init__.py
  - src/py/vertebra/agent/mcp/registry/helpers.py
  - src/py/vertebra/agent/mcp/registry/discovery.py
  - src/py/vertebra/agent/mcp/registry/core.py
tests:
  - src/py/tests/unit/agent/mcp/test_registry.py
estimated_loc: 240
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: mcp-registry
    resource: "repo:src/py/vertebra/agent/mcp/registry.py::ToolRegistry"
    title: "MCP tool, resource, and prompt registry monolith"
tags:
  - refactoring
  - python
  - mcp
  - modularity
---

# Task ch06:t22 — Convert agent/mcp/registry.py into registry/{__init__,helpers,discovery,core}.py

## Objective & Scope Boundary

Convert `src/py/vertebra/agent/mcp/registry.py` into a same-name package `src/py/vertebra/agent/mcp/registry/` by extracting `helpers.py` and `discovery.py`, placing `ToolRegistry` in `core.py` (with catalog/transform resolution extracted in `ch06:t23`), re-exporting all public symbols from `__init__.py`, and deleting `registry.py`[^mcp-registry]. Zero changes required across the 20 production callers of `vertebra.agent.mcp.registry`.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/registry.py:50-150` — `__all__`, type aliases (`ComponentKind`, `MCPAppAudience`, `RegistryChangeKind`), `infer_http_method_annotations`, `ToolRegistry.__slots__`, `__init__`.
- `src/py/vertebra/agent/mcp/registry.py:990-1210` — `register_controller`, `register_route_handler`, `register_routes`, `discover_app_routes`, `_register_routes_recursive`.
- `src/py/vertebra/agent/mcp/registry.py:1530-1695` — annotation merging, tool projection, MIME/UI visibility checks, tag extraction, and digest byte builders.

## Contracts & Edge Cases

- `src/py/vertebra/agent/mcp/registry/helpers.py`:
  - Own `ComponentKind`, `MCPAppAudience`, `RegistryChangeKind`, `infer_http_method_annotations`, `_merge_annotations`, `_project_tool`, `_normalize_mime_type`, `_supports_apps_mime_type`, `_read_ui_visibility`, `_explicit_ui_visibility`, `_explicit_a2ui_visibility`, `_normalize_component_kind`, `_change_kind_for`, `_extract_component_tags`, `_tool_digest_bytes`, `_resource_digest_bytes`, `_template_digest_bytes`, and `_prompt_digest_bytes`.
- `src/py/vertebra/agent/mcp/registry/discovery.py`:
  - Own typed helpers operating on `registry: ToolRegistry`: `register_controller_into`, `register_route_handler_into`, `register_routes_recursive`, and `discover_app_routes_into`.
- `src/py/vertebra/agent/mcp/registry/core.py`:
  - Own `ToolRegistry` with explicit `__slots__` delegating discovery to `discovery.py` and retaining catalog/transform logic until `ch06:t23`.
- `src/py/vertebra/agent/mcp/registry/__init__.py`:
  - Re-export `ComponentKind`, `MCPAppAudience`, `RegistryChangeKind`, `ToolRegistry`, `infer_http_method_annotations` in sorted `__all__` tuple.
- Delete `src/py/vertebra/agent/mcp/registry.py`. Zero inline `#` comments.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Registry unit suite | Run `src/py/tests/unit/agent/mcp/test_registry.py` | All registration, discovery, visibility, and ETag tests pass |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `agent/mcp/registry/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/mcp/registry/
uv run --no-sync mypy src/py/vertebra/agent/mcp/registry/
uv run --no-sync pyright src/py/vertebra/agent/mcp/registry/
uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_registry.py -q --tb=short
```

## Acceptance Criteria

- `agent/mcp/registry.py` is deleted and replaced by `agent/mcp/registry/{__init__,helpers,discovery,core}.py`.
- All 5 public exports resolve from `vertebra.agent.mcp.registry` with zero caller changes.
- All static checks and `test_registry.py` pass.
