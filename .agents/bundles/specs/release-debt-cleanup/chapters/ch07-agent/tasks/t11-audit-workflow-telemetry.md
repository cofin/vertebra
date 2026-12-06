---
type: Task
id: "ch07-agent:t11"
chapter_id: ch07-agent
title: "Audit and cut workflow, planning, and telemetry"
description: "Audit workflow.py, workflow_store.py, planning.py, and telemetry.py for R1 to R5 patterns the scout covered only by grep, and apply the cuts."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch07-agent:t01"
read_set:
  - "src/py/vertebra/agent/workflow.py"
  - "src/py/vertebra/agent/workflow_store.py"
  - "src/py/vertebra/agent/planning.py"
  - "src/py/vertebra/agent/telemetry.py"
files:
  - "src/py/vertebra/agent/workflow.py"
  - "src/py/vertebra/agent/workflow_store.py"
  - "src/py/vertebra/agent/planning.py"
  - "src/py/vertebra/agent/telemetry.py"
tests:
  - "src/py/tests/unit/agent/test_workflow_planning.py"
  - "src/py/tests/unit/agent/test_workflow_store.py"
  - "src/py/tests/unit/agent/test_agent_telemetry.py"
  - "src/py/tests/unit/agent/test_runtime_and_workflows.py"
estimated_loc: 150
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
  - workflow
  - audit
---

# Audit and cut workflow, planning, and telemetry

## Objective & Scope Boundary

The scout gave these four files grep-level coverage only (scout section 6)[^scout-agent]. Audit them against R1 to R5 and apply `equivalent` cuts[^root-spec]. Removing `PlanTree.mark_failed`, `PlanTree.mark_skipped`, and `WorkflowEngine.to_checkpoint` belongs to `t21`.

## Bounded Read Manifest

- Every file in `files`, read in full

## Contracts & Edge Cases

- Look for: `isinstance`, `hasattr`, `getattr` with default, and `callable` on values our code produced; `Any` on our own types; two-step `isawaitable` (four sites in `workflow.py`); `except Exception` or `suppress(Exception)` around our own code; private helpers with one caller; zero-reference private functions.
- Replace two-step `isawaitable` sites with `maybe_await`.
- Keep: `suppress(Exception)` around `_OpenTelemetry` calls in `telemetry.py` (they reach user-supplied tracer and meter providers); `assert x is not None` after lock or optional lookups; `isawaitable` on user step callbacks.
- Any cut that changes a public name, argument, return value, or error stops here: record it under `Root Spec Issues` in `planner-notes.md` through `/flow:revise` instead of applying it.
- Record each file's outcome (cuts made, or "no cuts") in `verification_evidence`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Workflow run and resume | Existing workflow tests | Pass unchanged. |
| Telemetry export failure | OTel provider raising | Request still completes. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_workflow_planning.py src/py/tests/unit/agent/test_workflow_store.py src/py/tests/unit/agent/test_agent_telemetry.py src/py/tests/unit/agent/test_runtime_and_workflows.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/workflow.py src/py/vertebra/agent/workflow_store.py src/py/vertebra/agent/planning.py src/py/vertebra/agent/telemetry.py
uv run --no-sync mypy src/py/vertebra/agent/workflow.py src/py/vertebra/agent/workflow_store.py src/py/vertebra/agent/planning.py src/py/vertebra/agent/telemetry.py
```

## Acceptance Criteria

- Each file has a recorded audit outcome.
- The listed tests pass; only tests of removed guards change.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
