---
type: Task
id: "ch02:t15"
chapter_id: ch02-agent-protocols
title: "Enforce WorkflowEngine timeouts, concurrency, CAS retry cap, and cancel_plan (#545)"
description: "Enforce run_timeout_seconds and max_concurrent_steps in WorkflowEngine, add cancel_plan and bounded CAS retries, and make approval consumption recovery-safe across CAS retries and crashes."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch02:t14"
read_set:
  - "src/py/vertebra/agent/workflow.py:434-749"
  - "src/py/vertebra/agent/workflow.py:820-910"
  - "src/py/vertebra/agent/workflow.py:1078-1152"
  - "src/py/tests/unit/agent/test_workflow.py::test_workflow_engine_store_ttl_default_and_explicit"
files:
  - src/py/vertebra/agent/workflow.py
tests:
  - src/py/tests/unit/agent/test_workflow.py
  - src/py/tests/unit/agent/test_planning.py
estimated_loc: 220
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: workflow-engine
    resource: repo:src/py/vertebra/agent/workflow.py::WorkflowEngine
    title: "WorkflowEngine imperative and durable plan execution"
tags:
  - workflow
  - timeout
  - concurrency
completed_at: 2026-12-16T01:02:20Z
blocked_reason: null
---

# Task ch02:t15 — Enforce WorkflowEngine timeouts, concurrency, CAS retry cap, and cancel_plan (#545)

## Objective & Scope Boundary

Enforce `WorkflowEngine.run_timeout_seconds` and `max_concurrent_steps` across imperative and plan runs, cap `_PlanRun._commit` CAS retries with backoff, add `WorkflowEngine.cancel_plan`, make `ConfirmationGate` approval consumption recovery-safe across CAS retries and crashes, and validate `workflow_name` in `resume_run`. Covers the `workflow.py` portion of GitHub issue `#545`.

## Bounded Read Manifest

- `src/py/vertebra/agent/workflow.py:434-749` (`WorkflowEngine.__init__`, `run`, `resume_run`, `run_plan`, `revise_plan`, `_execute_waves`)
- `src/py/vertebra/agent/workflow.py:820-910` (`_PlanRun._commit`, `_PlanRun.advance`)
- `src/py/vertebra/agent/workflow.py:1078-1152` (`_PlanRun._run_round`, `_PlanRun._run_prepared`)
- `src/py/tests/unit/agent/test_workflow.py::test_workflow_engine_store_ttl_default_and_explicit`

## Contracts & Edge Cases

- Enforce `self.run_timeout_seconds`: wrap `WorkflowEngine.run`, `resume_run`, and `run_plan` / `resume_plan` execution with `anyio.fail_after(self.run_timeout_seconds)` when non-`None`.
- Enforce `self.max_concurrent_steps` in `_execute_waves`: bound concurrent `_run_single_step` tasks per step group using `anyio.CapacityLimiter(self.max_concurrent_steps)`.
- In `resume_run`: reject mismatched `checkpoint.workflow_name != workflow.name` with `ValueError`.
- In `WorkflowEngine`: add `async def cancel_plan(self, run_id: str, *, store: WorkflowCheckpointStore, context: AgentContext, reason: str = "") -> WorkflowPlanCheckpoint` that commits `status="cancelled"` (clearing `approval_required` reservations and preserving terminal runs idempotently, while rejecting `revise_plan` on terminal runs).
- In `_PlanRun._commit`: add `max_cas_retries: int = 16` with short jittered sleep between lost swaps, raising `RuntimeError("Workflow checkpoint compare_and_swap retry limit exceeded")` if exceeded.
- In `_PlanRun._run_round` / `_run_prepared`: validate the approval ticket is approved (read-only check) before committing, then record the approved ticket token on the `"running"` reservation during `_commit` (CAS). A lost CAS swap retries without burning the single-use ticket, and `consume_call_approval(...)` runs idempotently once `_commit` succeeds. During recovery (`reconcile_plan`), a `"running"` reservation carrying the recorded ticket token can complete or finalize without stranding `"approval_required"` with a burned ticket or re-running the same approval.
- Apply `store_ttl_seconds` cleanup best-effort via `store.prune_expired(max_age_seconds=self.store_ttl_seconds)` when supported by the checkpoint store.

## Test Matrix

- Extend `src/py/tests/unit/agent/test_workflow.py` with tests covering:
  - `run_timeout_seconds` raises `TimeoutError` on slow imperative and plan runs.
  - `max_concurrent_steps` bounds parallel step execution in `WorkflowEngine.run`.
  - `cancel_plan` transitions an active or paused plan to `status="cancelled"` and `revise_plan` rejects terminal plans.
  - Exhausting CAS retries raises `RuntimeError` instead of looping forever.
  - Lost CAS swaps during `"approval_required"` -> `"running"` commit do not burn the single-use ticket, and recovery after a crash between commit and consumption handles the recorded ticket token idempotently.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/workflow.py src/py/tests/unit/agent/test_workflow.py && uv run --no-sync mypy src/py/vertebra/agent/workflow.py src/py/tests/unit/agent/test_workflow.py && uv run --no-sync pytest src/py/tests/unit/agent/test_workflow.py -q --tb=short
```

## Acceptance Criteria

- All `workflow.py` gaps in issue `#545` are fixed and verified without affecting existing `reconcile_plan` recovery semantics.
- `ruff`, `mypy`, and `test_workflow.py` pass with zero errors.
