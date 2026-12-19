---
type: Task
id: "t21"
chapter_id: ch04-agent-and-apex
title: "Resolve local ORDS request schemas"
description: "Resolve local ORDS request schemas and verify the public behavior offline."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t20"]
read_set:
  - "src/py/vertebra/extensions/apex/openapi.py::ApexOpenAPIGenerator"
  - "src/py/vertebra/extensions/apex/openapi.py:340-412"
  - "src/py/tests/unit/extensions/apex/test_apex.py:459-490"
files: ["src/py/vertebra/extensions/apex/openapi.py"]
tests:
  - "src/py/tests/unit/extensions/apex/test_apex_ords.py"
estimated_loc: 194
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 5fdab9df
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/apex/openapi.py::ApexOpenAPIGenerator"
    title: "Resolve local ORDS request schemas"
tags: [apex, compatibility]
---
# Resolve local ORDS request schemas

## Objective & Scope Boundary

Resolve local ORDS request schemas through `ApexOpenAPIGenerator`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/extensions/apex/openapi.py::ApexOpenAPIGenerator`
- `src/py/vertebra/extensions/apex/openapi.py:340-412`
- `src/py/tests/unit/extensions/apex/test_apex.py:459-490`

## Contracts & Edge Cases

Resolve local JSON Pointer references in parameters, requestBody and nested application/json schemas against the supplied document. Decode ~1 and ~0, copy nodes, reject external, missing, cyclic or deeper than 32 references with ValueError. Merge object allOf properties and required names in declaration order. Reject incompatible duplicate definitions. Keep nested oneOf and anyOf as alternatives. Combine path and operation parameters by location and name with operation precedence. Require path values. Reject ambiguous body and parameter collisions. Stage endpoints and publish only after the whole document passes.

Migrate `test_apex.py:487` assertion if schema shape updates.

## Test Matrix

A bad later endpoint leaves the registry and source document unchanged. Inspect generated tool input_schema for nested arrays, escaped names, required fields, shared references and branches. No external fetch occurs.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/apex/test_apex.py
uv run --no-sync ruff check src/py/vertebra/extensions/apex/openapi.py src/py/tests/unit/extensions/apex/test_apex.py
```

## Acceptance Criteria

- [x] A bad later endpoint leaves the registry and source document unchanged.
- [x] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
