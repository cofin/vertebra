---
type: Task
id: "ch07-agent:t11"
chapter_id: ch07-agent
title: "Cut workflow step duplication and planning PlanNode copies"
description: "Collapse the 4-way telemetry and timeout copy-paste in workflow.py:_run_single_step and replace manual 10-field PlanNode reconstructions in planning.py with msgspec.structs.replace."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch07-agent:t01"
read_set:
  - "src/py/vertebra/agent/workflow.py"
  - "src/py/vertebra/agent/planning.py"
files:
  - "src/py/vertebra/agent/workflow.py"
  - "src/py/vertebra/agent/planning.py"
tests:
  - "src/py/tests/unit/agent/test_workflow_planning.py"
  - "src/py/tests/unit/agent/test_runtime_and_workflows.py"
estimated_loc: 90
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
verification_evidence: "ruff/mypy/pyright + 163 workflow/planning tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: 174c3534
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

# Cut workflow step duplication and planning PlanNode copies

## Objective & Scope Boundary

Apply concrete `equivalent` cuts in `agent/workflow.py` and `agent/planning.py` (`workflow_store.py` and `telemetry.py` audited clean)[^scout-agent][^root-spec]. Public methods `PlanTree.mark_failed`, `PlanTree.mark_skipped`, and `WorkflowEngine.to_checkpoint` stay untouched.

## Bounded Read Manifest

- `src/py/vertebra/agent/workflow.py:10,697-730` (`_run_single_step` and imports)
- `src/py/vertebra/agent/planning.py:92-104,149-177,263-275` (`PlanNode` updates)

## Contracts & Edge Cases

- `src/py/vertebra/agent/workflow.py:697-730`: collapse the 4-way telemetry × timeout copy-paste in `_run_single_step` using `contextlib.nullcontext()` and `await maybe_await(target_step.fn(ctx))`; delete the unused `import inspect` at `:10`.
- `src/py/vertebra/agent/planning.py:92-104,149-177,263-275`: replace all 4 manual 10-field `PlanNode(...)` reconstructions with `msgspec.structs.replace(...)`.
- Keep `assert x is not None` after lock or optional lookups and `isawaitable` semantics on user step callbacks via `maybe_await`.
- Keep `PlanTree.mark_failed`, `PlanTree.mark_skipped`, and `WorkflowEngine.to_checkpoint` intact.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Workflow run, timeout, and resume | Existing workflow tests with and without telemetry | Pass unchanged. |
| Plan tree transitions | Existing planning tests | Identical `PlanNode` field updates. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_workflow_planning.py src/py/tests/unit/agent/test_runtime_and_workflows.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/workflow.py src/py/vertebra/agent/planning.py
uv run --no-sync mypy src/py/vertebra/agent/workflow.py src/py/vertebra/agent/planning.py
```

## Acceptance Criteria

- `workflow.py` has no unused `import inspect` and one unified `_run_single_step` execution body.
- `planning.py` uses `msgspec.structs.replace` for all four `PlanNode` updates.
- The listed tests pass unchanged.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
