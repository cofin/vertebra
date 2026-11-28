---
type: Task
id: agent-runtime-and-protocols:ch03-durable-workflows:t01
chapter_id: ch03-durable-workflows
title: Execute and revise model-authored plans
description: Execute and revise model-authored plans with public-interface regression coverage.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/agent/workflow.py, src/py/tests/unit/agent/test_runtime_and_workflows.py]
files: [src/py/vertebra/agent/workflow.py, src/py/vertebra/agent/planning.py, src/py/vertebra/agent/__init__.py]
tests: [src/py/tests/unit/agent/test_workflow_planning.py, src/py/tests/unit/agent/test_runtime_and_workflows.py]
estimated_loc: 230
plan_revision: 2
plan_commit: a1ced285
claimed_by: null
claimed_at: null
commit: 7ab011a7
last_verified_commit: 7ab011a7
last_verified_at: "2026-11-28T22:19:24.251594+00:00"
verification_evidence: "359 targeted tests, Ruff, mypy, correctness and quality reviews"
sources:
  - id: implementation
    resource: src/py/vertebra/agent/workflow.py
    title: Existing implementation
tags: [agent, tests]
---
# Execute and revise model-authored plans

## Objective & Scope Boundary

Validate typed plans and revisions against an application-owned action registry and caller-visible local, MCP, skill and A2A capabilities. Preserve completed and running nodes at revision boundaries, verify approved tool identity and arguments, and use checkpointed action reservations and stable idempotency keys. Recompute ready nodes after revisions, report progress through LiveState, and pause ambiguous side effects for reconciliation.

## Bounded Read Manifest

Read the implementation and tests listed in frontmatter and the chapter specification. [^implementation]

## Contracts & Edge Cases

Expose typed plan, step, output binding, action and checkpoint APIs. Run, resume, revise and reconcile through WorkflowEngine. Use owner-scoped compare-and-swap to acquire an action reservation before dispatch and refuse to repeat ambiguous effects. WorkflowPlanner requests typed JSON from a configured AgentRuntime and validates it against the caller-visible registry before execution. Preserve the existing callable workflow and checkpoint APIs.

## Test Matrix

Exercise the chapter's positive and failure-path contracts through the listed public-interface tests. Verify buffered, streamed, cancellation, retry or resume behavior where the chapter exposes those modes.

## Verification

```sh
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_runtime_and_workflows.py
.venv/bin/ruff check src/py/vertebra/agent/workflow.py src/py/tests/unit/agent/test_runtime_and_workflows.py
```

## Acceptance Criteria

Regression fixtures exercise the behavior described in the objective. The targeted gate passes and the chapter documents its supported behavior.

[^implementation]: `src/py/vertebra/agent/workflow.py` — existing implementation.
