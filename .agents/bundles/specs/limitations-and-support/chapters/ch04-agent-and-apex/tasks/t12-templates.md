---
type: Task
id: "t12"
chapter_id: ch04-agent-and-apex
title: "Reset inherited surface settings"
description: "Reset inherited surface settings and verify the public behavior offline."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/ui/builder.py::Surface"
  - "src/py/vertebra/agent/ui/builder.py:394-464"
  - "src/py/tests/unit/agent/ui/test_surface_builder.py:45-84"
files: ["src/py/vertebra/agent/ui/builder.py"]
tests: ["src/py/tests/unit/agent/ui/test_surface_builder.py"]
estimated_loc: 68
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 20626e04
sources:
  - id: seam
    resource: "repo:src/py/vertebra/agent/ui/builder.py::Surface"
    title: "Reset inherited surface settings"
tags: [agents, compatibility]
---
# Reset inherited surface settings

## Objective & Scope Boundary

Reset inherited surface settings through `Surface`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/agent/ui/builder.py::Surface`
- `src/py/vertebra/agent/ui/builder.py:394-464`
- `src/py/tests/unit/agent/ui/test_surface_builder.py:45-84`

## Contracts & Edge Cases

Change Surface.template keyword defaults to `catalog_id: str | None = None` and `send_data_model: bool | None = None`. None inherits from a supplied Surface or selects A2UI_DEFAULT_CATALOG_ID and False for a component. Explicit default and False override inherited values. Preserve valid custom IDs, fallback URI and source surface.

Also add `Form.action_context` parity with `Button` (`builder.py:235`).

## Test Matrix

A reset emits the default catalog and omits sendDataModel. Compare createSurface for inherited, overridden and fresh templates. The original retains the custom ID and true.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/agent/ui/test_surface_builder.py
uv run --no-sync ruff check src/py/vertebra/agent/ui/builder.py src/py/tests/unit/agent/ui/test_surface_builder.py
```

## Acceptance Criteria

- [ ] A reset emits the default catalog and omits sendDataModel.
- [ ] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
