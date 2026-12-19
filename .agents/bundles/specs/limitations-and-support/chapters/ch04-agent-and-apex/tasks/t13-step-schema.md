---
type: Task
id: "t13"
chapter_id: ch04-agent-and-apex
title: "Validate static and bound workflow arguments"
description: "Validate static and bound workflow arguments and verify the public behavior offline."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/workflow/plan.py::WorkflowPlan"
  - "src/py/vertebra/agent/workflow/plan.py:129-157"
  - "src/py/vertebra/agent/workflow/plan.py:723-752"
  - "src/py/vertebra/agent/workflow/_schema.py:13-62"
  - "src/py/vertebra/agent/workflow/_schema.py:188-232"
  - "src/py/tests/unit/agent/workflow/test_workflow.py:200-228"
  - "src/py/tests/unit/agent/workflow/test_workflow.py:275-289"
files:
  - "src/py/vertebra/agent/workflow/plan.py"
  - "src/py/vertebra/agent/workflow/_schema.py"
  - "src/py/vertebra/agent/workflow/engine.py"
  - "src/py/vertebra/agent/sessions/sql.py"
tests: ["src/py/tests/unit/agent/workflow/test_workflow.py"]
estimated_loc: 155
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 20626e04
sources:
  - id: seam
    resource: "repo:src/py/vertebra/agent/workflow/plan.py::WorkflowPlan"
    title: "Validate static and bound workflow arguments"
tags: [agents, compatibility]
---
# Validate static and bound workflow arguments

## Objective & Scope Boundary

Validate static and bound workflow arguments through `WorkflowPlan`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/agent/workflow/plan.py::WorkflowPlan`
- `src/py/vertebra/agent/workflow/plan.py:129-157`
- `src/py/vertebra/agent/workflow/plan.py:723-752`
- `src/py/vertebra/agent/workflow/_schema.py:13-62`
- `src/py/vertebra/agent/workflow/_schema.py:188-232`
- `src/py/tests/unit/agent/workflow/test_workflow.py:200-228`
- `src/py/tests/unit/agent/workflow/test_workflow.py:275-289`

## Contracts & Edge Cases

Use compile_response_schema and validate_json_schema for the supported workflow subset. Preserve required-name, dependency and cycle checks. Validate unbound steps fully in WorkflowPlan.validate. For mixed steps validate literal properties with root definitions and defer only checks needing bound values. Validate the complete resolved object in _PlanRun._prepare before authorization, approval or reservation. Reject unsupported schema keywords and invalid values as ValueError with step identifier and fixed reason without arguments. Never coerce input.

Expand `workflow/_schema.py` to support standard `Tool.input_schema` constraints (`format`, `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum`, `minLength`, `maxLength`, `pattern`, `minItems`, `maxItems`, `uniqueItems`, `$schema`). Replace misleading `WorkflowEngine(watchdog_interval=...)` cleanly with `store_ttl_seconds`. Broadcast `failed_nodes` and `skipped_nodes` in `WorkflowEngine._publish_live_state` (`engine.py:508-514`). Narrow `SQLSpecSessionStore._write_sql_session` (`sessions/sql.py:222`) bare `except Exception` to integrity/constraint errors.

## Test Matrix

Invalid bound output never reaches the consumer. Nested invalid enums, bool as integer, extra properties and invalid arrays fail before invocation. A valid local reference and mixed literal plus binding execute once.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/agent/workflow/test_workflow.py
uv run --no-sync ruff check src/py/vertebra/agent/workflow/plan.py src/py/tests/unit/agent/workflow/test_workflow.py
```

## Acceptance Criteria

- [ ] Invalid bound output never reaches the consumer.
- [ ] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
