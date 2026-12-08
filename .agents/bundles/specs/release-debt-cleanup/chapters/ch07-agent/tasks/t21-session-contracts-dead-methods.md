---
type: Task
id: "ch07-agent:t21"
chapter_id: ch07-agent
title: "Fix session store contracts and wire WebMCP/skills helpers"
description: "Remove SQLSpecSessionStore(adk_store=...), give each session store one backend contract, preserve all six end-user public methods, and wire webmcp.py and skills.py onto their helpers."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: regression_tdd
depends_on:
  - "ch07-agent:t18"
  - "ch07-agent:t19"
  - "ch07-agent:t20"
read_set:
  - "src/py/vertebra/agent/sessions.py::SQLSpecSessionStore"
  - "src/py/vertebra/agent/sessions.py::ObjectStoreSessionStore"
  - "src/py/vertebra/agent/sessions.py::AgentSessionStore"
  - "src/py/vertebra/agent/core/schema.py::ToolAnnotations.to_webmcp_dict"
  - "src/py/vertebra/agent/mcp/webmcp.py"
  - "src/py/vertebra/agent/mcp/skills.py::MCPSkillsConfig.resolved_paths"
  - "src/py/vertebra/storage/_store.py::AsyncObjectStore"
  - "docs/reference/agent/workflows.md"
files:
  - "src/py/vertebra/agent/sessions.py"
  - "src/py/vertebra/agent/mcp/webmcp.py"
  - "src/py/vertebra/agent/mcp/skills.py"
  - "src/py/tests/unit/agent/test_runtime_and_workflows.py"
  - "docs/reference/agent/workflows.md"
  - "CHANGELOG.md"
tests:
  - "src/py/tests/unit/agent/test_runtime_and_workflows.py"
  - "src/py/tests/unit/agent/test_mcp_skills_wire.py"
  - "src/py/tests/unit/agent/test_mcp_core_and_plugin.py"
estimated_loc: 180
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
verification_evidence: "ruff/mypy/pyright + 255 session/skills/MCP tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: 2c170cd3
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
  - id: sessions
    resource: src/py/vertebra/agent/sessions.py
    title: "Agent session store implementations"
  - id: workflows-docs
    resource: docs/reference/agent/workflows.md
    title: "mkdocstrings entries for session stores"
tags:
  - agent
  - sessions
  - dead-code
  - public-api
---

# Fix session store contracts and wire WebMCP/skills helpers

## Objective & Scope Boundary

Session stores guess method names and call arity on untyped backends and swallow errors, and `SQLSpecSessionStore(adk_store=...)` is dead and broken (scout findings 6 and 7)[^scout-agent][^sessions]. Under approved register row PA-19[^root-spec][^workflows-docs], deletion is scoped **only** to `SQLSpecSessionStore(adk_store=...)` (`agent/sessions.py`) while enforcing one typed backend contract per session store. All six end-user public methods (`PlanTree.mark_failed`, `PlanTree.mark_skipped`, `WorkflowEngine.to_checkpoint`, `ToolAnnotations.to_webmcp_dict`, `MCPSkillsConfig.resolved_paths`, and `SkillController.get_guard_chain`) are preserved, and two internal call sites (`mcp/webmcp.py:137`, `mcp/skills.py:516`) are wired onto their existing helpers. Class: `behavior_change`, public.

## Bounded Read Manifest

- `sessions.py::SQLSpecSessionStore` and `ObjectStoreSessionStore`
- `sqlspec.driver.AsyncDriverAdapterBase.execute` and `select_one_or_none`; `SQLResult.rows_affected`
- `storage/_store.py::AsyncObjectStore.get`, `put`, `delete` (`get` raises `FileNotFoundError` for a missing key)
- `src/py/vertebra/agent/mcp/webmcp.py:137` and `src/py/vertebra/agent/core/schema.py::ToolAnnotations.to_webmcp_dict`
- `src/py/vertebra/agent/mcp/skills.py:516` and `MCPSkillsConfig.resolved_paths`

## Contracts & Edge Cases

- `SQLSpecSessionStore(driver: AsyncDriverAdapterBase, *, table_name: str = "vertebra_agent_sessions")`. Delete `adk_store`, its attribute, and its three branches. Delete `_execute` and `_fetch_one`; call `await self.driver.execute(query, params)` and `await self.driver.select_one_or_none(query, params)`. Use `result.rows_affected` for the upsert decision. `driver` is required.
- `ObjectStoreSessionStore(bucket_store: AsyncObjectStore, *, prefix: str = "agent-sessions/")`. Call `get`, `put`, and `delete` directly. `load` returns `None` on `FileNotFoundError` and lets every other error raise.
- Keep the upsert fallback `except Exception` blocks in `SQLSpecSessionStore.save` and `AlchemySessionStore.save`; they handle insert races across database dialects.
- Preserve all six end-user public methods intact: `PlanTree.mark_failed`, `PlanTree.mark_skipped`, `WorkflowEngine.to_checkpoint`, `ToolAnnotations.to_webmcp_dict`, `MCPSkillsConfig.resolved_paths`, and `SkillController.get_guard_chain`.
- Wire `src/py/vertebra/agent/mcp/webmcp.py:133-137` to call `spec.annotations.to_webmcp_dict(requires_confirmation=spec.requires_confirmation)` while preserving `consequentialHint = True` precedence when `tool_obj.annotations` is merged (do not let `tool_obj.annotations = {"consequentialHint": False}` clear `consequentialHint` when `spec.requires_confirmation` or `spec.annotations.consequential` is `True`).
- Wire `src/py/vertebra/agent/mcp/skills.py:516` to call `MCPSkillsConfig.resolved_paths()`.
- Rewrite the session tests in `test_runtime_and_workflows.py`: the sync `SQLiteSyncDriver` double becomes an async double exposing `execute` and `select_one_or_none`; table-name validation tests pass a driver double.
- Update the session store docstrings that mkdocstrings renders and add one `CHANGELOG.md` entry documenting the `SQLSpecSessionStore(adk_store=...)` removal and typed session store backend contracts.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| SQL round trip | Async driver double | Save, load, owner isolation, delete as before. |
| Object round trip | `AsyncObjectStore` double | Same. |
| Missing object | `get` raises `FileNotFoundError` | `load` returns `None`. |
| Backend failure | `get` raises `PermissionError` | Error propagates. |
| Removed kwarg | `SQLSpecSessionStore(driver, adk_store=x)` | `TypeError`. |
| Helper wiring | WebMCP annotation export and skills path resolution | Identical output via `to_webmcp_dict()` and `resolved_paths()`. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_runtime_and_workflows.py src/py/tests/unit/agent/test_mcp_skills_wire.py src/py/tests/unit/agent/test_mcp_core_and_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/sessions.py src/py/vertebra/agent/mcp/webmcp.py src/py/vertebra/agent/mcp/skills.py
uv run --no-sync mypy src/py/vertebra/agent/sessions.py src/py/vertebra/agent/mcp/webmcp.py src/py/vertebra/agent/mcp/skills.py
```

## Acceptance Criteria

- `git grep -n "adk_store\b" src/py docs` returns nothing outside `CHANGELOG.md` (`adk_store_class` in `extensions/sqlspec` is unrelated).
- `git grep -n "getattr(self.bucket_store\|getattr(self.adk_store\|hasattr(self.driver" src/py/vertebra/agent/sessions.py` returns nothing.
- All six end-user public methods (`mark_failed`, `mark_skipped`, `to_checkpoint`, `to_webmcp_dict`, `resolved_paths`, `get_guard_chain`) remain defined and exported.
- `mcp/webmcp.py` calls `to_webmcp_dict()` and `mcp/skills.py` calls `resolved_paths()`.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
[^sessions]: `src/py/vertebra/agent/sessions.py` — Agent session store implementations.
[^workflows-docs]: `docs/reference/agent/workflows.md` — mkdocstrings entries for session stores.
