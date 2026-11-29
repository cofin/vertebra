---
type: Task
id: agent-runtime-and-protocols:ch06-mcp-extensions:t04
chapter_id: ch06-mcp-extensions
title: MCP Tasks binding and lifecycle projection
description: MCP Tasks binding and lifecycle projection with native verification.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: [agent-runtime-and-protocols:ch06-mcp-extensions:t03]
read_set: [src/py/vertebra/agent/mcp/models.py, src/py/vertebra/agent/mcp/service.py]
files: [src/py/vertebra/agent/mcp/tasks.py, src/py/vertebra/agent/mcp/task_binding.py]
tests: [src/py/tests/unit/agent/test_mcp_tasks_wire.py]
estimated_loc: 550
plan_revision: 2
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: 158c3520
last_verified_commit: 158c3520
last_verified_at: "2026-11-29T00:31:01.295177+00:00"
verification_evidence: "137 MCP tests; Ruff, mypy and Pyright"
sources:
  - id: published-mcp
    resource: https://modelcontextprotocol.io/specification/2026-07-28
    title: MCP 2026-07-28 specification
tags: [agent, mcp, tests]
---
# MCP Tasks binding and lifecycle projection

## Objective & Scope Boundary

Implement the task's native MCP surface with explicit protocol and feature admission. [^published-mcp]

## Bounded Read Manifest

Read the chapter's pinned source table and the existing source and tests in the worksheet. [^published-mcp]

## Contracts & Edge Cases

Own `mcp/tasks.py`, new `mcp/task_binding.py`, and `test_mcp_tasks_wire.py`. Implement modern `capabilities.extensions["io.modelcontextprotocol/tasks"]={}` with peer opt-in. Project existing owner-scoped `TaskRecord` lifecycle into the dated official schema for `resultType:"task"`, `tasks/get`, `tasks/update`, `tasks/cancel`, statuses, nested result/error/input request fields, poll interval/TTL rules, and task status routing if explicitly supported. Remove modern top-level `capabilities.tasks` and old request opt-in key or list/result route from modern dispatch. Keep legacy task compatibility scoped to the exact legacy revision feature the service implements; do not expose incompatible method names. Keep cache and queue semantics; verify atomic cancel/complete outcome and access controls in the existing store boundary rather than encouraging blind resubmission. Use exact source schema and fake queue/events, two principals, mid-flight input, terminal repeats and rejected unknown ID with no real queue dependency.

## Test Matrix

Cover the task's real API, negotiated or disabled behavior, and negative cases specified above.

## Verification

```sh
.venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_mcp_tasks_wire.py
```

## Acceptance Criteria

The bounded public contract passes the chapter gate. Advertised capabilities match implemented and enabled operations.

[^published-mcp]: [MCP 2026-07-28 specification](https://modelcontextprotocol.io/specification/2026-07-28).
