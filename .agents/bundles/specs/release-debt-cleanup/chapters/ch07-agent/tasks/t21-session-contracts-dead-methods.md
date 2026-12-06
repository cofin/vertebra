---
type: Task
id: "ch07-agent:t21"
chapter_id: ch07-agent
title: "Fix session store contracts and drop dead methods"
description: "Remove SQLSpecSessionStore(adk_store=...), give each session store one backend contract, and delete six public methods with no references."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: regression_tdd
depends_on:
  - "ch07-agent:t02"
  - "ch07-agent:t11"
  - "ch07-agent:t12"
  - "ch07-agent:t18"
  - "ch07-agent:t19"
  - "ch07-agent:t20"
read_set:
  - "src/py/vertebra/agent/sessions.py::SQLSpecSessionStore"
  - "src/py/vertebra/agent/sessions.py::ObjectStoreSessionStore"
  - "src/py/vertebra/agent/sessions.py::AgentSessionStore"
  - "src/py/vertebra/agent/planning.py::PlanTree"
  - "src/py/vertebra/agent/workflow.py::WorkflowEngine.to_checkpoint"
  - "src/py/vertebra/agent/core/schema.py::ToolAnnotations.to_webmcp_dict"
  - "src/py/vertebra/agent/mcp/skills.py::MCPSkillsConfig.resolved_paths"
  - "src/py/vertebra/agent/mcp/controllers.py::SkillController.get_guard_chain"
  - "src/py/vertebra/storage/_store.py::AsyncObjectStore"
  - "docs/reference/agent/workflows.md"
files:
  - "src/py/vertebra/agent/sessions.py"
  - "src/py/vertebra/agent/planning.py"
  - "src/py/vertebra/agent/workflow.py"
  - "src/py/vertebra/agent/core/schema.py"
  - "src/py/vertebra/agent/mcp/skills.py"
  - "src/py/vertebra/agent/mcp/controllers.py"
  - "src/py/tests/unit/agent/test_runtime_and_workflows.py"
  - "docs/reference/agent/workflows.md"
  - "CHANGELOG.md"
tests:
  - "src/py/tests/unit/agent/test_runtime_and_workflows.py"
  - "src/py/tests/unit/agent/test_workflow_planning.py"
  - "src/py/tests/unit/agent/test_mcp_skills_wire.py"
  - "src/py/tests/unit/agent/test_mcp_core_and_plugin.py"
estimated_loc: 260
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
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

# Fix session store contracts and drop dead methods

## Objective & Scope Boundary

Session stores guess method names and call arity on untyped backends and swallow errors; `SQLSpecSessionStore(adk_store=...)` has no caller; six public methods have no reference (scout findings 6, 7, and 8)[^scout-agent][^sessions]. These change documented arguments, so this is `behavior_change`, public, under PA-19[^root-spec][^workflows-docs].

## Bounded Read Manifest

- `sessions.py::SQLSpecSessionStore` and `ObjectStoreSessionStore`
- `sqlspec.driver.AsyncDriverAdapterBase.execute` and `select_one_or_none`; `SQLResult.rows_affected`
- `storage/_store.py::AsyncObjectStore.get`, `put`, `delete` (`get` raises `FileNotFoundError` for a missing key)
- The six dead methods listed below and their test references (`git grep -n -F` each name)

## Contracts & Edge Cases

- `SQLSpecSessionStore(driver: AsyncDriverAdapterBase, *, table_name: str = "vertebra_agent_sessions")`. Delete `adk_store`, its attribute, and its three branches. Delete `_execute` and `_fetch_one`; call `await self.driver.execute(query, params)` and `await self.driver.select_one_or_none(query, params)`. Use `result.rows_affected` for the upsert decision. `driver` is required.
- `ObjectStoreSessionStore(bucket_store: AsyncObjectStore, *, prefix: str = "agent-sessions/")`. Call `get`, `put`, and `delete` directly. `load` returns `None` on `FileNotFoundError` and lets every other error raise.
- Keep the upsert fallback `except Exception` blocks in `SQLSpecSessionStore.save` and `AlchemySessionStore.save`; they handle insert races across database dialects.
- Delete `PlanTree.mark_failed`, `PlanTree.mark_skipped`, `WorkflowEngine.to_checkpoint`, `ToolAnnotations.to_webmcp_dict`, `MCPSkillsConfig.resolved_paths`, and `SkillController.get_guard_chain`. Keep `PlanTree.to_checkpoint_bytes`.
- Rewrite the session tests in `test_runtime_and_workflows.py`: the sync `SQLiteSyncDriver` double becomes an async double exposing `execute` and `select_one_or_none`; table-name validation tests pass a driver double.
- Update the session store docstrings that mkdocstrings renders and add one `CHANGELOG.md` entry naming every removed argument and method.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| SQL round trip | Async driver double | Save, load, owner isolation, delete as before. |
| Object round trip | `AsyncObjectStore` double | Same. |
| Missing object | `get` raises `FileNotFoundError` | `load` returns `None`. |
| Backend failure | `get` raises `PermissionError` | Error propagates. |
| Removed kwarg | `SQLSpecSessionStore(driver, adk_store=x)` | `TypeError`. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_runtime_and_workflows.py src/py/tests/unit/agent/test_workflow_planning.py src/py/tests/unit/agent/test_mcp_skills_wire.py src/py/tests/unit/agent/test_mcp_core_and_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/sessions.py src/py/vertebra/agent/planning.py src/py/vertebra/agent/workflow.py src/py/vertebra/agent/core/schema.py src/py/vertebra/agent/mcp/skills.py src/py/vertebra/agent/mcp/controllers.py
uv run --no-sync mypy src/py/vertebra/agent/sessions.py src/py/vertebra/agent/planning.py src/py/vertebra/agent/workflow.py src/py/vertebra/agent/core/schema.py src/py/vertebra/agent/mcp/skills.py src/py/vertebra/agent/mcp/controllers.py
```

## Acceptance Criteria

- `git grep -n "adk_store\b\|mark_failed\|mark_skipped\|to_webmcp_dict\|resolved_paths\|get_guard_chain\|def to_checkpoint(" src/py docs` returns nothing outside `CHANGELOG.md` (`adk_store_class` in `extensions/sqlspec` is unrelated).
- `git grep -n "getattr(self.bucket_store\|getattr(self.adk_store\|hasattr(self.driver" src/py/vertebra/agent/sessions.py` returns nothing.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
[^sessions]: `src/py/vertebra/agent/sessions.py` — Agent session store implementations.
[^workflows-docs]: `docs/reference/agent/workflows.md` — mkdocstrings entries for session stores.
