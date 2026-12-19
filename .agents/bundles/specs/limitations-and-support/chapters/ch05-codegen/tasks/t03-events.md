---
type: Task
id: "t03"
chapter_id: ch05-codegen
title: "Deliver mixed reload events"
description: "Deliver mixed reload events."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t02"]
read_set: ["src/py/vertebra/build/codegen/watch.py::HmrEventRouter","src/py/vertebra/build/codegen/watch.py:193-258"]
files: ["src/py/vertebra/build/codegen/watch.py"]
tests: ["src/py/tests/unit/build/codegen/test_codegen_watch.py"]
estimated_loc: 95
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 24f72351
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/watch.py::HmrEventRouter"
    title: "HmrEventRouter"
tags: [codegen, compatibility]
---
# Deliver mixed reload events

## Objective & Scope Boundary

Deliver mixed reload events. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/watch.py::HmrEventRouter`
- `src/py/vertebra/build/codegen/watch.py:193-258`

## Contracts & Edge Cases

Group route_event paths with classify_file. Process config, python and frontend once each in that order. Preserve event names. Log missing loop and skip scheduling. Discard and await close of failed subscribers only. Release the lock before awaiting.

## Test Matrix

Observe all categories in a mixed change list with repeated paths. Check one failed close attempt, healthy delivery and missing-loop diagnostics.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_watch.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/watch.py src/py/tests/unit/build/codegen/test_codegen_watch.py
```

## Acceptance Criteria

- [x] Observe all categories in a mixed change list with repeated paths.
- [x] All listed cases pass through the public interface. Report skipped dependencies separately.
