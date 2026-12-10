---
type: Task
id: "ch01-mcp-server-context-and-fixes:t03"
chapter_id: ch01-mcp-server-context-and-fixes
title: "Add MCPContext back-channel helpers and declarative MRTR resolvers"
description: "Introduce MCPContext(AgentContext) with debug/info/notice/warning/error, report_progress, read_resource, elicit (form+URL), sample (with tools), list_roots, get_state/set_state, and lifespan, plus declarative MRTR Elicit/Resolve annotations."
worksheet_format: full
status: stable
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on:
  - ch01-mcp-server-context-and-fixes:t02
read_set:
  - "src/py/vertebra/agent/core/context.py:245-445"
  - "src/py/vertebra/agent/mcp/mrtr.py:1-180"
  - "src/py/vertebra/agent/mcp/_core/tools.py:1-180"
files:
  - src/py/vertebra/agent/mcp/context.py
  - src/py/vertebra/agent/mcp/mrtr.py
  - src/py/vertebra/agent/mcp/_core/tools.py
  - src/py/vertebra/agent/mcp/__init__.py
tests:
  - src/py/tests/unit/agent/mcp/test_context.py
estimated_loc: 260
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
completed_at: null
blocked_reason: null
sources:
  - id: src-agent-context
    resource: src/py/vertebra/agent/core/context.py
    title: "AgentContext"
tags:
  - mcp
  - context
  - mrtr
---

# Task t03: Add MCPContext back-channel helpers and declarative MRTR resolvers

## Objective & Scope Boundary

Add `MCPContext(AgentContext)` providing ergonomic async helpers (`debug`, `info`, `notice`, `warning`, `error`, `report_progress`, `read_resource`, `elicit`, `sample`, `list_roots`, `get_state`, `set_state`, `lifespan`) plus declarative `Elicit` MRTR annotations.

## Bounded Read Manifest

- `src/py/vertebra/agent/core/context.py:245-445`: `AgentContext` fields and `ProgressReporter`.
- `src/py/vertebra/agent/mcp/mrtr.py:1-180`: `MCPInputRequest`, `MCPInputRequired`, `MRTRManager`.
- `src/py/vertebra/agent/mcp/_core/tools.py:1-180`: Tool invocation and stateful/MRTR input fulfillment.

## Symbol & Signature Contracts

- Define `MCPContext(AgentContext)` in `src/py/vertebra/agent/mcp/context.py` and inject it automatically when a tool/resource/prompt annotates a parameter as `MCPContext`.
- Define `Elicit(message, schema=..., mode="form" | "url", url=...)` metadata marker usable in `Annotated[T, Elicit(...)]`.

## Edge Cases & Error Semantics

- In `2025-11-25` stateful sessions, `ctx.elicit`/`ctx.sample`/`ctx.list_roots` dispatch directly over the bidirectional session channel; in `2026-07-28` stateless mode, they raise/resume cleanly via `MCPInputRequired` and `MRTRManager`.
- `ctx.read_resource` enforces the active caller identity and resource guards.

## Public-Seam Test Blueprint

- Add `src/py/tests/unit/agent/mcp/test_context.py` testing all `MCPContext` helpers across both `2026-07-28` MRTR and `2025-11-25` stateful sessions plus `Annotated[T, Elicit(...)]`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_context.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/mcp/context.py src/py/vertebra/agent/mcp/mrtr.py src/py/vertebra/agent/mcp/_core/tools.py
```

## Acceptance Criteria

- [ ] `MCPContext` injects automatically alongside existing `AgentContext` handlers.
- [ ] Form/URL elicitation, sampling, roots, logging, progress, and resource reads pass tests in both protocol eras.

## Notes & Discoveries

- Builds directly on existing `MRTRManager` and `_fulfill_stateful_input_requests`.
