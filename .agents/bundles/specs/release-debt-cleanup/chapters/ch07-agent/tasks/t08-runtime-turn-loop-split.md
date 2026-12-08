---
type: Task
id: "ch07-agent:t08"
chapter_id: ch07-agent
title: "Split the AgentRuntime turn loop into steps"
description: "Break the 296-line AgentRuntime._run_turn and 103-line _consume_model into named private steps over one turn-state object."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch07-agent:t07"
read_set:
  - "src/py/vertebra/agent/runtime.py::AgentRuntime._run_turn"
  - "src/py/vertebra/agent/runtime.py::AgentRuntime._consume_model"
  - "src/py/vertebra/agent/runtime.py::AgentRuntime._confirm_step_calls"
  - "src/py/vertebra/agent/runtime.py::_TurnRelay"
files:
  - "src/py/vertebra/agent/runtime.py"
tests:
  - "src/py/tests/unit/agent/test_runtime_and_workflows.py"
  - "src/py/tests/unit/agent/test_core_and_observability.py"
estimated_loc: 300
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
verification_evidence: "ruff/mypy/pyright + 439 runtime/workflow tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: b0c3dda9
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
tags:
  - agent
  - runtime
  - readability
---

# Split the AgentRuntime turn loop into steps

## Objective & Scope Boundary

`AgentRuntime._run_turn` is 296 lines with nested closures and a dozen `nonlocal` locals; `_consume_model` is 103 lines (scout section 3)[^scout-agent]. Split both into named private steps. No behavior change. Class: `equivalent`[^root-spec].

## Bounded Read Manifest

- `AgentRuntime._run_turn`, `_consume_model`, `_confirm_step_calls`, `_await_operation`, `_terminal_frame`
- `_TurnRelay` and `_TurnCancelled`

## Contracts & Edge Cases

- Add a private mutable `_TurnState` class with `__slots__` holding `text`, `calls`, `results`, `seen_call_ids`, `usage`, `model_costs`, `ticket`, `status`, `step_text`, `replay`, `provider_key`, and `model`.
- Extract from `_run_turn`: `_start_turn` (request, agent, pending message, and deadline setup), `_model_step` (provider call inside `span_model`, error and cancel mapping), `_execute_step_calls` (confirmation, deadline, cancel, and tool execution), and `_finish_turn` (builds `TurnResponse`).
- Keep `on_delta` as a bound method of `_TurnState` or a closure over it; it runs per delta, so it must not add a lookup per call beyond the current closure.
- Keep `except Exception` around the provider step; it is a user-provider boundary.
- Keep the `assert x is not None` lines; they are on the keep list.
- Each extracted method is at most 80 lines.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Plain turn | One model step, no tools | Same `TurnResponse`. |
| Tool turn | Tool call then final text | Same messages and results. |
| Confirmation | Tool requiring confirmation | `confirmation_required` with the same ticket. |
| Budget and cancel | Deadline passed, token cancelled | `budget_exceeded` and `cancelled` as before. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_runtime_and_workflows.py src/py/tests/unit/agent/test_core_and_observability.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/runtime.py
uv run --no-sync mypy src/py/vertebra/agent/runtime.py
```

## Acceptance Criteria

- No method in `AgentRuntime` exceeds 80 lines.
- The listed tests pass unchanged.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
