---
type: Task
id: "t02"
chapter_id: ch05-codegen-and-grpc
title: "Apply the same options on reload"
description: "Apply the same options on reload."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on: ["t01"]
read_set: ["src/py/vertebra/build/_orchestrator.py::BuildOrchestrator","src/py/vertebra/build/_orchestrator.py:34-48","src/py/vertebra/build/_orchestrator.py:150-183","src/py/vertebra/build/_orchestrator.py:431-455","src/py/vertebra/build/codegen/watch.py:109-171"]
files: ["src/py/vertebra/build/_orchestrator.py","src/py/vertebra/build/codegen/watch.py"]
tests: ["src/py/tests/unit/build/test_orchestrator.py"]
estimated_loc: 165
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/_orchestrator.py::BuildOrchestrator"
    title: "BuildOrchestrator"
tags: [codegen, compatibility]
---
# Apply the same options on reload

## Objective & Scope Boundary

Apply the same options on reload. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/_orchestrator.py::BuildOrchestrator`
- `src/py/vertebra/build/_orchestrator.py:34-48`
- `src/py/vertebra/build/_orchestrator.py:150-183`
- `src/py/vertebra/build/_orchestrator.py:431-455`
- `src/py/vertebra/build/codegen/watch.py:109-171`

## Contracts & Edge Cases

Use CodegenConfig.from_build at initial emission. Explicit codegen_only output and targets override project values, resetting only schema selection. Watch pyproject.toml in both native and polling paths. Reload BuildConfig in the child before app import. Pass only explicit overrides and app path, never stale defaults. For projects without a file pass a serialized snapshot of codegen fields. Suppress notification and preserve output on invalid config.

## Test Matrix

Compare initial and child output after changing only filters, service, title and output. Check explicit overrides and recovery after an invalid edit.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/test_orchestrator.py
uv run --no-sync ruff check src/py/vertebra/build/_orchestrator.py src/py/vertebra/build/codegen/watch.py src/py/tests/unit/build/test_orchestrator.py
```

## Acceptance Criteria

- [ ] Compare initial and child output after changing only filters, service, title and output.
- [ ] All listed cases pass through the public interface. Report skipped dependencies separately.
