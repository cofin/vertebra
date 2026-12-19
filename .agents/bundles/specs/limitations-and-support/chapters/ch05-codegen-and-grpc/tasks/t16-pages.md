---
type: Task
id: "t16"
chapter_id: ch05-codegen-and-grpc
title: "Retain shared page routes"
description: "Retain shared page routes."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on: ["t15"]
read_set: ["src/py/vertebra/build/codegen/inertia.py::extract_inertia_pages","src/py/vertebra/build/codegen/inertia.py:61-114","src/py/vertebra/build/codegen/inertia.py:261-368"]
files: ["src/py/vertebra/build/codegen/inertia.py"]
tests: ["src/py/tests/unit/build/codegen/test_codegen_inertia_and_asyncapi.py"]
estimated_loc: 140
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/inertia.py::extract_inertia_pages"
    title: "extract_inertia_pages"
tags: [codegen, compatibility]
---
# Retain shared page routes

## Objective & Scope Boundary

Retain shared page routes. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/inertia.py::extract_inertia_pages`
- `src/py/vertebra/build/codegen/inertia.py:61-114`
- `src/py/vertebra/build/codegen/inertia.py:261-368`

## Contracts & Edge Cases

Keep distinct component, method and path triples in page JSON. Sort GET first then path and method. Emit one TypeScript key per component with a union of props shapes. Preserve named recursion, shared props intersections, auth and flash switches and scalar content wrapping. Exclude hidden routes.

## Test Matrix

Compile props for two routes sharing a page and one recursive field. Check JSON ordering, hidden routes and optional shared keys.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_inertia_and_asyncapi.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/inertia.py src/py/tests/unit/build/codegen/test_codegen_inertia_and_asyncapi.py
```

## Acceptance Criteria

- [ ] Compile props for two routes sharing a page and one recursive field.
- [ ] All listed cases pass through the public interface. Report skipped dependencies separately.
