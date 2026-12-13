---
type: Task
id: "ch06:t23"
chapter_id: ch06-monolith-rewrites
title: "Extract agent/mcp/registry/catalog.py from registry/core.py"
description: "Extract effective catalog transforms, tag filtering, enable/disable toggles, UI link validation, ETag fingerprinting, and schema cache rebuild into agent/mcp/registry/catalog.py."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t22"
read_set:
  - "src/py/vertebra/agent/mcp/registry/core.py::ToolRegistry"
files:
  - src/py/vertebra/agent/mcp/registry/core.py
  - src/py/vertebra/agent/mcp/registry/catalog.py
  - src/py/vertebra/agent/mcp/registry/__init__.py
tests:
  - src/py/tests/unit/agent/mcp/test_registry.py
estimated_loc: 220
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: mcp-registry
    resource: "repo:src/py/vertebra/agent/mcp/registry.py::ToolRegistry"
    title: "MCP registry effective catalog, UI link validation, and ETag helpers"
tags:
  - refactoring
  - python
  - mcp
  - modularity
---

# Task ch06:t23 — Extract agent/mcp/registry/catalog.py from registry/core.py

## Objective & Scope Boundary

Complete the `src/py/vertebra/agent/mcp/registry/` split by moving effective catalog resolution, transform pipelines, UI/A2UI projection and link validation, enable/disable state toggles, ETag fingerprinting, and schema-cache rebuild out of `registry/core.py` into `registry/catalog.py`[^mcp-registry].

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/registry/core.py::ToolRegistry` — `apps_binding`, `has_a2ui_surface`, `a2ui_binding`, `mcp_tool_visible`, `project_mcp_tool`, `validate_ui_links`, `effective_catalog`, `_set_enabled_state`, `_toggle_single`, `_toggle_by_tags`, `_mutate_disabled_set`, `_has_dynamic_pipeline`, `_resolve_effective`, `_effective_compiled_templates`, `_catalog_fingerprint`, `_rebuild_schema_cache`.

## Contracts & Edge Cases

- `src/py/vertebra/agent/mcp/registry/catalog.py`:
  - Own typed helpers taking `registry: ToolRegistry` (`if TYPE_CHECKING:`): `apps_binding_for`, `has_a2ui_surface_for`, `a2ui_binding_for`, `mcp_tool_visible_for`, `project_mcp_tool_for`, `validate_ui_links_for`, `resolve_effective_catalog`, `set_enabled_state`, `toggle_single`, `toggle_by_tags`, `mutate_disabled_set`, `has_dynamic_pipeline`, `resolve_effective_view`, `effective_compiled_templates`, `catalog_fingerprint`, and `rebuild_schema_cache`.
- `src/py/vertebra/agent/mcp/registry/core.py`:
  - Keep `ToolRegistry` focused on state ownership, properties, direct registration/unregistration CRUD, listener notifications, and delegation to `catalog.py`, `discovery.py`, and `helpers.py`.
- Zero inline `#` comments, sorted `__all__` tuples, strict `mypy` and `pyright` compliance.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Transform, tag filter, UI link, and ETag parity | Run `src/py/tests/unit/agent/mcp/test_registry.py` | All tests pass |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `agent/mcp/registry/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/mcp/registry/
uv run --no-sync mypy src/py/vertebra/agent/mcp/registry/
uv run --no-sync pyright src/py/vertebra/agent/mcp/registry/
uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_registry.py -q --tb=short
```

## Acceptance Criteria

- `agent/mcp/registry/` contains `__init__.py`, `helpers.py`, `discovery.py`, `catalog.py`, and `core.py`.
- `ToolRegistry` maintains explicit `__slots__` and all public methods/exports unchanged.
- All static checks and `test_registry.py` pass.
