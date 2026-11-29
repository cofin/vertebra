---
type: Task
id: native-hot-paths:ch05:t06
chapter_id: ch05-agent-turn-streaming
title: Typed checkpoint decode
description: Decode workflow and plan-tree checkpoints straight into their structs instead of decoding to builtins and converting.
status: draft
state: completed
priority: low
verification_strategy: round-trip-tests-plus-decode-timing
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
  - src/py/vertebra/agent/workflow.py
  - src/py/vertebra/agent/planning.py
  - src/py/vertebra/utils/serializers/_json.py
  - src/py/tests/unit/agent/test_workflow_planning.py
files:
  - src/py/vertebra/agent/workflow.py
  - src/py/vertebra/agent/planning.py
tests:
  - src/py/tests/unit/agent/test_workflow_planning.py
estimated_loc: 45
plan_revision: 1
plan_commit: null
commit: b45d97e1
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
    title: Chapter spec, section 1.3 item 5
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 6, item 5 (from_bytes)
tags: [agent, workflow, serialization, performance]
---
# Typed checkpoint decode

## Objective & Scope Boundary

Checkpoint decoding makes one pass. [^research] `WorkflowCheckpoint.from_bytes`, `WorkflowPlanCheckpoint.from_bytes`, and `PlanTree.from_checkpoint_bytes` decode with `decode_json(data, type=...)`. `PlanTree.to_checkpoint_bytes` stops round-tripping every node through JSON. The store contract and the plan runner are t07 and t08. [^chapter-spec]

## Bounded Read Manifest

- `workflow.py`: `WorkflowCheckpoint`, `WorkflowPlanCheckpoint`, `WorkflowReservation`, `WorkflowPlan`, `WorkflowPlanStep`, `WorkflowOutputBinding`.
- `planning.py`: `PlanNode`, `PlanTree.to_checkpoint_bytes`, `PlanTree.from_checkpoint_bytes`.
- `utils/serializers/_json.py`: `decode_json(data, *, decode_bytes=True, type=Any)`.
- `test_workflow_planning.py`: uses of `from_bytes` and `to_bytes`.

## Contracts & Edge Cases

- `WorkflowCheckpoint.from_bytes` returns `decode_json(data, type=cls)`. Annotate the return as `Self` and delete the override on `WorkflowPlanCheckpoint`; the inherited classmethod covers it.
- `PlanTree` checkpoint wire format is unchanged: `{"rootId": str, "nodes": [PlanNode, ...]}`.
- Add a module-private struct in `planning.py`: `_PlanTreeCheckpoint(msgspec.Struct, frozen=True, gc=False, kw_only=True, rename={"root_id": "rootId"})` with `root_id: str = "root"` and `nodes: tuple[PlanNode, ...] = ()`.
- `to_checkpoint_bytes` returns `encode_json_bytes(_PlanTreeCheckpoint(root_id=self.root_id, nodes=tuple(self._nodes.values())))`.
- `from_checkpoint_bytes` decodes with `type=_PlanTreeCheckpoint` and fills `_nodes` in order.

| Edge case | Behavior |
| --- | --- |
| Unknown field in a plan step | Raises a validation error, as `forbid_unknown_fields` requires today. |
| Missing optional fields | Defaults apply. |
| Malformed JSON | Raises the serializer's decode error. Tests that match on the exception type are updated to the type `decode_json(type=...)` raises. |
| Payload missing `rootId` | Root id is `"root"`, as today. |
| Tuple fields encoded as JSON arrays | Decoded to tuples by the typed decoder. |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types, JSON through `vertebra.utils.serializers`.

## Test Matrix

Add to `test_workflow_planning.py`:

| Test | Asserts |
| --- | --- |
| `test_plan_checkpoint_round_trips_through_typed_decode` | A checkpoint with a plan, bindings with mixed `str` and `int` path segments, reservations, errors, and nested outputs equals `from_bytes(to_bytes())`. |
| same test | A payload with an unknown step field raises. |
| `test_plan_tree_checkpoint_bytes_are_stable` | `to_checkpoint_bytes()` decodes to the same `rootId` and node list as before, and `from_checkpoint_bytes` restores equal nodes. |
| Existing `test_plantree_decomposition_and_checkpoint` in `test_runtime_and_workflows.py` | Passes unchanged; do not edit that file in this task. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_workflow_planning.py -q
uv run --no-sync pytest src/py/tests/unit/agent/test_runtime_and_workflows.py -q -k "plantree or workflow"
uv run --no-sync ruff check src/py/vertebra/agent/workflow.py src/py/vertebra/agent/planning.py src/py/tests/unit/agent/test_workflow_planning.py
uv run --no-sync mypy src/py/vertebra/agent/workflow.py src/py/vertebra/agent/planning.py
```

Measurement: `python -m timeit` over `WorkflowPlanCheckpoint.from_bytes` on a 200-step checkpoint with 1 KiB outputs, before and after.

## Acceptance Criteria

- `grep -n "msgspec.convert(decode_json" src/py/vertebra/agent/workflow.py src/py/vertebra/agent/planning.py` prints nothing.
- Decode time for the 200-step checkpoint is lower than before; record both numbers here when the task completes.
- Wire bytes for `PlanTree.to_checkpoint_bytes` decode to the same document as before.

[^chapter-spec]: [Chapter spec](../spec.md), section 1.3.
[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 6 item 5.

## Notes & Discoveries

- Measurement (`timeit`, best of 7 x 500, debug build, CPython from the project `.venv`), 200-step `WorkflowPlanCheckpoint` with 190 outputs of about 1 KiB each (235,017 bytes): `from_bytes` takes 312.8 usec before and 217.1 usec after.
- `PlanTree` with 201 nodes (36,432 bytes): `to_checkpoint_bytes` takes 274.1 usec before and 29.7 usec after; `from_checkpoint_bytes` takes 194.7 usec before and 94.0 usec after.
- `PlanTree.to_checkpoint_bytes` output is byte-identical before and after for that tree (same SHA-256), because the default encoder keeps struct field order and `rootId` precedes `nodes` in both forms.
- Exception types are unchanged: malformed JSON raises `msgspec.DecodeError` and a schema mismatch raises `msgspec.ValidationError`, so no existing test needed a new exception type.
- `PlanTree.from_checkpoint_bytes` rejects a non-string `rootId` with `msgspec.ValidationError`. The builtins path coerced it with `str()`. `to_checkpoint_bytes` only writes a string there.
- `from_bytes` assigns the decode result to a `Self`-annotated local because `decode_json` returns `Any` and mypy runs with `warn_return_any`.
