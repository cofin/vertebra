---
type: Task
id: "ch07-agent:t02"
chapter_id: ch07-agent
title: "Replace the await idiom in leaf modules"
description: "Replace the two-step isawaitable idiom with maybe_await across MCP, core, and experimental leaf modules."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch07-agent:t01"
read_set:
  - "src/py/vertebra/agent/core/_async.py::maybe_await"
  - "src/py/vertebra/agent/mcp/client.py"
  - "src/py/vertebra/agent/core/schema.py"
  - "src/py/vertebra/agent/core/jsonrpc.py"
  - "src/py/vertebra/agent/core/guards.py"
  - "src/py/vertebra/agent/mcp/tasks.py"
  - "src/py/vertebra/agent/mcp/task_binding.py"
  - "src/py/vertebra/agent/mcp/skills_binding.py"
  - "src/py/vertebra/agent/mcp/events.py"
  - "src/py/vertebra/agent/mcp/controllers.py"
  - "src/py/vertebra/agent/mcp/auth.py"
  - "src/py/vertebra/agent/mcp/experimental/interceptors.py"
  - "src/py/vertebra/agent/mcp/experimental/tool_annotations.py"
  - "src/py/vertebra/agent/mcp/experimental/resource_operations.py"
  - "src/py/vertebra/agent/mcp/experimental/files.py"
files:
  - "src/py/vertebra/agent/mcp/client.py"
  - "src/py/vertebra/agent/core/schema.py"
  - "src/py/vertebra/agent/core/jsonrpc.py"
  - "src/py/vertebra/agent/core/guards.py"
  - "src/py/vertebra/agent/mcp/tasks.py"
  - "src/py/vertebra/agent/mcp/task_binding.py"
  - "src/py/vertebra/agent/mcp/skills_binding.py"
  - "src/py/vertebra/agent/mcp/events.py"
  - "src/py/vertebra/agent/mcp/controllers.py"
  - "src/py/vertebra/agent/mcp/auth.py"
  - "src/py/vertebra/agent/mcp/experimental/interceptors.py"
  - "src/py/vertebra/agent/mcp/experimental/tool_annotations.py"
  - "src/py/vertebra/agent/mcp/experimental/resource_operations.py"
  - "src/py/vertebra/agent/mcp/experimental/files.py"
tests:
  - "src/py/tests/unit/agent/test_mcp_client_wire.py"
  - "src/py/tests/unit/agent/test_mcp_tasks_wire.py"
  - "src/py/tests/unit/agent/test_mcp_event_binding.py"
  - "src/py/tests/unit/agent/test_mcp_experimental_bindings.py"
  - "src/py/tests/unit/agent/test_mcp_auth_extensions.py"
  - "src/py/tests/unit/agent/test_mcp_core_and_plugin.py"
estimated_loc: 140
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
tags:
  - agent
  - dedupe
  - async
---

# Replace the await idiom in leaf modules

## Objective & Scope Boundary

Replace `x = f(); if inspect.isawaitable(x): x = await x` with `x = await maybe_await(f())` in the 14 leaf modules listed in `files` (scout finding 11)[^scout-agent]. `mcp/service.py`, `a2a/service.py`, `sessions.py`, and `workflow.py` belong to `t04`, `t05`, `t21`, and `t11`. Class: `equivalent`[^root-spec].

## Bounded Read Manifest

- `src/py/vertebra/agent/core/_async.py::maybe_await` (created in `t01`)
- Each file in `files`, at every `inspect.isawaitable` site (`git grep -n "inspect.isawaitable" <file>`)

## Contracts & Edge Cases

- Replace only the two-step form. Branches that do different work for sync and async results stay.
- `inspect.iscoroutinefunction` checks stay; they choose a call path, not an await.
- The values are user callbacks (guards, bindings, authorizers, `task_promoter`), so awaiting both kinds stays the contract.
- `core/guards.py::authorize` keeps `getattr(spec, "guards", ()) or ()`; `spec` is a public `Any` argument.
- Delete `import inspect` where it becomes unused.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Sync callback | Guard or binding returning a value | Same result as before. |
| Async callback | Coroutine-returning callback | Awaited once. |
| Existing suites | Listed test files | Pass unchanged. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_client_wire.py src/py/tests/unit/agent/test_mcp_tasks_wire.py src/py/tests/unit/agent/test_mcp_event_binding.py src/py/tests/unit/agent/test_mcp_experimental_bindings.py src/py/tests/unit/agent/test_mcp_auth_extensions.py src/py/tests/unit/agent/test_mcp_core_and_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/mcp/client.py src/py/vertebra/agent/core/schema.py src/py/vertebra/agent/core/jsonrpc.py src/py/vertebra/agent/core/guards.py src/py/vertebra/agent/mcp/tasks.py src/py/vertebra/agent/mcp/task_binding.py src/py/vertebra/agent/mcp/skills_binding.py src/py/vertebra/agent/mcp/events.py src/py/vertebra/agent/mcp/controllers.py src/py/vertebra/agent/mcp/auth.py src/py/vertebra/agent/mcp/experimental/interceptors.py src/py/vertebra/agent/mcp/experimental/tool_annotations.py src/py/vertebra/agent/mcp/experimental/resource_operations.py src/py/vertebra/agent/mcp/experimental/files.py
uv run --no-sync mypy src/py/vertebra/agent/mcp/client.py src/py/vertebra/agent/core/schema.py src/py/vertebra/agent/core/jsonrpc.py src/py/vertebra/agent/core/guards.py src/py/vertebra/agent/mcp/tasks.py src/py/vertebra/agent/mcp/task_binding.py src/py/vertebra/agent/mcp/skills_binding.py src/py/vertebra/agent/mcp/events.py src/py/vertebra/agent/mcp/controllers.py src/py/vertebra/agent/mcp/auth.py src/py/vertebra/agent/mcp/experimental/interceptors.py src/py/vertebra/agent/mcp/experimental/tool_annotations.py src/py/vertebra/agent/mcp/experimental/resource_operations.py src/py/vertebra/agent/mcp/experimental/files.py
```

## Acceptance Criteria

- No file in `files` contains a two-step `isawaitable` then `await` sequence.
- The listed tests pass unchanged.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
