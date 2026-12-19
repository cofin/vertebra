---
type: Task
id: "t09"
chapter_id: ch05-codegen-and-grpc
title: "Describe visible routes and socket directions"
description: "Describe visible routes and socket directions."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on: ["t06"]
read_set: ["src/py/vertebra/build/codegen/_manifest.py::ManifestGenerator","src/py/vertebra/build/codegen/_manifest.py:15-43","src/py/vertebra/build/codegen/metadata.py:90-123"]
files: ["src/py/vertebra/build/codegen/_manifest.py"]
tests: ["src/py/tests/unit/build/codegen/test_codegen_manifest.py"]
estimated_loc: 105
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/_manifest.py::ManifestGenerator"
    title: "ManifestGenerator"
tags: [codegen, compatibility]
---
# Describe visible routes and socket directions

## Objective & Scope Boundary

Describe visible routes and socket directions. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/_manifest.py::ManifestGenerator`
- `src/py/vertebra/build/codegen/_manifest.py:15-43`
- `src/py/vertebra/build/codegen/metadata.py:90-123`

## Contracts & Edge Cases

Emit version 2 retaining routes and websocketRoutes. Skip hidden routes. Add component when known, parameters as ordered objects with name, location and required, plus receiveSchema and sendSchema as TypeScript strings when declared. Keep schema identifiers. Fail on duplicate operation or channel keys.

## Test Matrix

Assert aliases, locations, both message directions and component in parsed JSON. Check hidden and duplicate routes.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_manifest.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/_manifest.py src/py/tests/unit/build/codegen/test_codegen_manifest.py
```

## Acceptance Criteria

- [ ] Assert aliases, locations, both message directions and component in parsed JSON.
- [ ] All listed cases pass through the public interface. Report skipped dependencies separately.
