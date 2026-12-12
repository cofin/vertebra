---
type: Task
id: "ch02:t18"
chapter_id: ch02-serializers-bridge-caches
title: "Replace confirmation, workflow, and Gemini Live roundtrips with to_json_builtins"
description: "Eliminate decode_json(encode_json_bytes(...)) roundtrips in agent/confirmation.py, workflow.py, and live/gemini.py using to_json_builtins, adopt is_struct, and remove gc=False on cyclic workflow/confirmation structs."
worksheet_format: compact
status: stable
state: completed
priority: medium
verification_strategy: characterization
depends_on:
  - "ch02:t01"
  - "ch02:t04"
read_set:
  - "src/py/vertebra/agent/confirmation.py:30-62"
  - "src/py/vertebra/agent/confirmation.py:290-305"
  - "src/py/vertebra/agent/workflow.py:60-315"
  - "src/py/vertebra/agent/workflow.py:615-625"
  - "src/py/vertebra/agent/workflow.py:1175-1185"
  - "src/py/vertebra/agent/live/gemini.py:680-690"
files:
  - src/py/vertebra/agent/confirmation.py
  - src/py/vertebra/agent/workflow.py
  - src/py/vertebra/agent/live/gemini.py
tests:
  - src/py/tests/unit/agent/test_confirmation.py
  - src/py/tests/unit/agent/test_workflow.py
  - src/py/tests/unit/agent/test_gemini_live_bridge.py
estimated_loc: 90
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: agent-confirmation
    resource: "repo:src/py/vertebra/agent/confirmation.py::ConfirmationTicket"
    title: "Agent confirmation ticket model"
  - id: agent-workflow
    resource: "repo:src/py/vertebra/agent/workflow.py::WorkflowPlan"
    title: "Agent workflow plan and checkpoint models"
  - id: agent-gemini-live
    resource: "repo:src/py/vertebra/agent/live/gemini.py::GeminiLiveBridge"
    title: "Gemini Live tool output normalizer"
tags:
  - agent
  - serializers
  - msgspec
  - gc-safety
completed_at: 2026-12-12T20:59:08Z
blocked_reason: null
---

## Objective & Scope Boundary

Replace the remaining four agent `decode_json(encode_json_bytes(...))` roundtrips in `src/py/vertebra/agent/confirmation.py`, `workflow.py`, and `live/gemini.py` with `to_json_builtins` (`#343`), adopt `msgspec.inspect.is_struct` in `confirmation.py` (`#345`), and remove `gc=False` from `ConfirmationTicket` and the cyclic-capable workflow structs (`#344`)[^agent-confirmation][^agent-workflow][^agent-gemini-live].

Out of scope: other agent modules (`ch02:t25`) and CLI ACP (`ch02:t19`).

## Bounded Read Manifest

- `src/py/vertebra/agent/confirmation.py:30-62, 290-305` — `ConfirmationTicket.to_dict` and `isinstance(left, msgspec.Struct)`.
- `src/py/vertebra/agent/workflow.py:60-315, 615-625, 1175-1185` — cyclic-capable workflow structs and output JSON normalization sites.
- `src/py/vertebra/agent/live/gemini.py:680-690` — `_normalize_tool_output`.

## Contracts & Edge Cases

1. **`src/py/vertebra/agent/confirmation.py`**[^agent-confirmation]:
   - Replace `decode_json(encode_json_bytes(self))` at line 59 with `to_json_builtins(self)`.
   - Replace `isinstance(left, msgspec.Struct)` at line 296 with `is_struct(left)` from `msgspec.inspect`.
   - Remove `gc=False` from `ConfirmationTicket` (`arguments: dict[str, Any]`).
2. **`src/py/vertebra/agent/workflow.py`**[^agent-workflow]:
   - Replace `decode_json(encode_json_bytes(output))` at lines 619 and 1180 with `to_json_builtins(output)`.
   - Remove `gc=False` from `WorkflowStepResult`, `WorkflowCheckpoint`, `WorkflowAction`, `WorkflowPlanStep`, `WorkflowPlan`, `WorkflowPlanCheckpoint`, and `WorkflowStep` (all carry `Any`, `dict`, `Callable`, or nested cyclic structs). Keep strictly acyclic primitive/flat-tuple structs in `workflow.py` unchanged.
3. **`src/py/vertebra/agent/live/gemini.py`**[^agent-gemini-live]:
   - Replace `wire = decode_json(encode_json_bytes(output))` at line 684 with `wire = to_json_builtins(output)`.
   - Verify `to_json_builtins` produces a detached plain builtin copy (deep copy of dicts/lists) so caller mutation after `ConfirmationTicket.to_dict()` or workflow output normalization cannot mutate the source object.

## Test Matrix

- `test_confirmation.py`: `ConfirmationTicket.to_dict()` returns detached JSON-compatible builtins and `ConfirmationTicket.__struct_config__.gc is True`.
- `test_workflow.py`: workflow step output normalization and blocked-reservation recovery preserve exact JSON-builtin semantics for structs, datetimes, and enums; `WorkflowStepResult`/`WorkflowCheckpoint`/`WorkflowPlan` report `__struct_config__.gc is True`.
- `test_gemini_live_bridge.py`: `_normalize_tool_output` handles structs, dicts, lists, and scalars identically via `to_json_builtins`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/confirmation.py src/py/vertebra/agent/workflow.py src/py/vertebra/agent/live/gemini.py
uv run --no-sync ruff format --check src/py/vertebra/agent/confirmation.py src/py/vertebra/agent/workflow.py src/py/vertebra/agent/live/gemini.py
uv run --no-sync mypy src/py/vertebra/agent/confirmation.py src/py/vertebra/agent/workflow.py src/py/vertebra/agent/live/gemini.py
uv run --no-sync pytest src/py/tests/unit/agent/test_confirmation.py src/py/tests/unit/agent/test_workflow.py src/py/tests/unit/agent/test_gemini_live_bridge.py -q --tb=short
```

## Acceptance Criteria

- Zero `decode_json(encode_json_bytes(...))` roundtrips remain in `agent/confirmation.py`, `agent/workflow.py`, or `agent/live/gemini.py`.
- Cyclic confirmation and workflow structs run with `gc=True`.
- All ruff, mypy, and pytest checks exit `0`.
