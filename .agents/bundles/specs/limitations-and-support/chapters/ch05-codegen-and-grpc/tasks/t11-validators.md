---
type: Task
id: "t11"
chapter_id: ch05-codegen-and-grpc
title: "Share validator inputs and recursion detection"
description: "Share validator inputs and recursion detection."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on: ["t06","t08"]
read_set: ["src/py/vertebra/build/codegen/_emitter.py::_BaseValidatorEmitter","src/py/vertebra/build/codegen/_emitter.py:151-220","src/py/vertebra/build/codegen/_emitter.py:238-269"]
files: ["src/py/vertebra/build/codegen/_emitter.py"]
tests: ["src/py/tests/unit/build/codegen/test_codegen_suite.py"]
estimated_loc: 170
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/_emitter.py::_BaseValidatorEmitter"
    title: "_BaseValidatorEmitter"
tags: [codegen, compatibility]
---
# Share validator inputs and recursion detection

## Objective & Scope Boundary

Share validator inputs and recursion detection. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/_emitter.py::_BaseValidatorEmitter`
- `src/py/vertebra/build/codegen/_emitter.py:151-220`
- `src/py/vertebra/build/codegen/_emitter.py:238-269`

## Contracts & Edge Cases

Use visible_parameters and normalized roots. Emit `<safeId>Receive` and `<safeId>Send` only for declared directions. Preserve constraints, defaults and scalar definitions. Detect recursive edges by graph reachability including self edges. Route references through `_reference(name: str, *, recursive: bool) -> str` returning the existing schema identifier by default. Emit structural type aliases for recursive objects to avoid circular inference.

## Test Matrix

Compare HTTP and socket exports across generators. Check hidden inputs disappear and self, mutual and acyclic references terminate.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_suite.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/_emitter.py src/py/tests/unit/build/codegen/test_codegen_suite.py
```

## Acceptance Criteria

- [ ] Compare HTTP and socket exports across generators.
- [ ] All listed cases pass through the public interface. Report skipped dependencies separately.
