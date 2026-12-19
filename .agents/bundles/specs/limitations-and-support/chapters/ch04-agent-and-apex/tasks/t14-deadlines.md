---
type: Task
id: "t14"
chapter_id: ch04-agent-and-apex
title: "Apply step deadlines and sanitize workflow failures"
description: "Apply step deadlines and sanitize workflow failures and verify the public behavior offline."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: ["ch04-agent-and-apex:t13"]
read_set:
  - "src/py/vertebra/agent/workflow/plan.py::WorkflowPlanStep"
  - "src/py/vertebra/agent/workflow/plan.py:113-122"
  - "src/py/vertebra/agent/workflow/plan.py:231-283"
  - "src/py/vertebra/agent/workflow/plan.py:748-766"
  - "src/py/vertebra/agent/workflow/plan.py:910-947"
  - "src/py/vertebra/agent/planning.py:256-263"
  - "src/py/vertebra/agent/workflow/plan.py:581-611"
  - "src/py/tests/unit/agent/workflow/test_workflow.py:122-162"
  - "src/py/tests/unit/agent/workflow/test_workflow.py:396-419"
files: ["src/py/vertebra/agent/workflow/plan.py"]
tests: ["src/py/tests/unit/agent/workflow/test_workflow.py"]
estimated_loc: 143
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/agent/workflow/plan.py::WorkflowPlanStep"
    title: "Apply step deadlines and sanitize workflow failures"
tags: [agents, compatibility]
---
# Apply step deadlines and sanitize workflow failures

## Objective & Scope Boundary

Apply step deadlines and sanitize workflow failures through `WorkflowPlanStep`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/agent/workflow/plan.py::WorkflowPlanStep`
- `src/py/vertebra/agent/workflow/plan.py:113-122`
- `src/py/vertebra/agent/workflow/plan.py:231-283`
- `src/py/vertebra/agent/workflow/plan.py:748-766`
- `src/py/vertebra/agent/workflow/plan.py:910-947`
- `src/py/vertebra/agent/planning.py:256-263`
- `src/py/vertebra/agent/workflow/plan.py:581-611`
- `src/py/tests/unit/agent/workflow/test_workflow.py:122-162`
- `src/py/tests/unit/agent/workflow/test_workflow.py:396-419`

## Contracts & Edge Cases

Add `timeout_seconds: float | None = None` to WorkflowPlanStep. Reject boolean, nonfinite and nonpositive values in __post_init__. Use step, tool, then 60 seconds in that order for dispatch and lease plus existing grace. Retain the outer run deadline. Keep errors as dict[str, str] keyed by step ID. Store only `dispatch:timeout` or `dispatch:tool_failed` followed by a colon and the fixed outcome code. Log these codes without exception text or traceback. Preserve cancellation propagation, shielded cleanup and uncertain mutation outcomes. Keep watchdog_interval solely for default checkpoint TTL.

## Test Matrix

A private marker stays out of logs, checkpoints and live updates. Round-trip old and new plans. Time out a blocked tool and verify lease, status and error. Check cancellation, explicit TTL and the 86400 second default minimum.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/agent/workflow/test_workflow.py
uv run --no-sync ruff check src/py/vertebra/agent/workflow/plan.py src/py/tests/unit/agent/workflow/test_workflow.py
```

## Acceptance Criteria

- [ ] A private marker stays out of logs, checkpoints and live updates.
- [ ] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
