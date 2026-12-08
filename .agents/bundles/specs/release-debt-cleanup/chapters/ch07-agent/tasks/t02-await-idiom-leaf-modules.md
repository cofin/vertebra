---
type: Task
id: "ch07-agent:t02"
chapter_id: ch07-agent
title: "Replace cold-path await idioms and clean MCP auth leaf"
description: "Replace the two-step isawaitable idiom with maybe_await on cold/lifecycle paths in leaf modules, drop auth._await_value, and simplify the redundant CORS check in auth.py."
worksheet_format: compact
status: stable
state: completed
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
estimated_loc: 160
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
verification_evidence: "ruff/mypy/pyright + 437 agent unit tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: 4b25cc92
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

# Replace cold-path await idioms and clean MCP auth leaf

## Objective & Scope Boundary

Replace `x = f(); if inspect.isawaitable(x): x = await x` with `x = await maybe_await(f())` on cold/lifecycle paths in the 14 leaf modules listed in `files` (scout finding 11)[^scout-agent], and apply the two leaf cleanups in `agent/mcp/auth.py`. `mcp/service.py`, `a2a/service.py`, `sessions.py`, and `workflow.py` belong to `t04`, `t05`, `t21`, and `t11`. Class: `equivalent`[^root-spec].

## Bounded Read Manifest

- `src/py/vertebra/agent/core/_async.py::maybe_await` (created in `t01`)
- Each file in `files`, at every `inspect.isawaitable` site (`git grep -n "inspect.isawaitable" <file>`)
- `src/py/vertebra/agent/mcp/auth.py:119-120,145,420,469,487,657` (`_await_value` and `_is_safe_cors_origin`)

## Contracts & Edge Cases

- Hot-path perf guard: keep inline `x = f(); if inspect.isawaitable(x): x = await x` on hot per-request MCP/A2A paths (`MCPCore._handle_http`, tool dispatch, per-request dispatch loops) instead of `await maybe_await(f())`, which allocates a coroutine object on every synchronous callback. Use `maybe_await` only on cold/lifecycle paths (bridge, teardown, registration, auth, experimental bindings, async DAG workflow steps).
- Replace only the two-step form on cold/lifecycle paths. Branches that do different work for sync and async results stay.
- `inspect.iscoroutinefunction` checks stay; they choose a call path, not an await.
- The values are user callbacks (guards, bindings, authorizers, `task_promoter`), so awaiting both kinds stays the contract.
- `core/guards.py::authorize` keeps `getattr(spec, "guards", ()) or ()`; `spec` is a public `Any` argument.
- `agent/mcp/auth.py:119-120,145,469,487,657`: delete duplicate `_await_value` and replace its callers with `maybe_await`, dropping unused `import inspect` and `cast`.
- `agent/mcp/auth.py:420`: simplify `elif origin and _is_safe_cors_origin(origin):` to `elif origin:` (the safety predicate is already checked on the enclosing path).
- Keep `except Exception` in `mcp/auth.py` (auth fails closed without leaking detail).
- Delete `import inspect` wherever it becomes unused.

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

- Cold/lifecycle two-step `isawaitable` sequences in `files` use `maybe_await`; hot per-request dispatch sites stay inline.
- `git grep -n "_await_value" src/py/vertebra/agent/mcp/auth.py` returns nothing.
- The listed tests pass unchanged.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
