---
type: Task
id: "t22"
chapter_id: ch04-agent-and-apex
title: "Close only owned ORDS clients"
description: "Close only owned ORDS clients and verify the public behavior offline."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: ["ch04-agent-and-apex:t21"]
read_set:
  - "src/py/vertebra/extensions/apex/openapi.py::ApexOpenAPIGenerator"
  - "src/py/vertebra/extensions/apex/openapi.py:62-126"
  - "src/py/vertebra/extensions/apex/openapi.py:170-190"
  - "src/py/vertebra/extensions/apex/openapi.py:312-323"
  - "src/py/vertebra/extensions/apex/openapi.py:412-422"
  - "src/py/tests/unit/extensions/apex/test_apex.py:825-890"
files: ["src/py/vertebra/extensions/apex/openapi.py"]
tests: ["src/py/tests/unit/extensions/apex/test_apex.py"]
estimated_loc: 135
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/apex/openapi.py::ApexOpenAPIGenerator"
    title: "Close only owned ORDS clients"
tags: [apex, compatibility]
---
# Close only owned ORDS clients

## Objective & Scope Boundary

Close only owned ORDS clients through `ApexOpenAPIGenerator`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/extensions/apex/openapi.py::ApexOpenAPIGenerator`
- `src/py/vertebra/extensions/apex/openapi.py:62-126`
- `src/py/vertebra/extensions/apex/openapi.py:170-190`
- `src/py/vertebra/extensions/apex/openapi.py:312-323`
- `src/py/vertebra/extensions/apex/openapi.py:412-422`
- `src/py/tests/unit/extensions/apex/test_apex.py:825-890`

## Contracts & Edge Cases

Give ApexOpenAPIGenerator an async `aclose(self) -> None` and one lazy default transport shared by to_mcp_tools and to_mcp_resources. Extend __slots__. Track ownership by creation, never by isinstance. Direct handlers and synthesizers close only transports they create. Nested duality handlers borrow the parent transport. Closing is idempotent. Mark owned transports closed before cleanup and reject later use with RuntimeError rather than reopening. Borrowed transports remain usable. Keep redirects disabled.

## Test Matrix

One internal client closes exactly once. Create several tool sets and resources, exercise failed and successful requests, and close twice. Closing a child or injected wrapper leaves the external client usable.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/apex/test_apex.py
uv run --no-sync ruff check src/py/vertebra/extensions/apex/openapi.py src/py/tests/unit/extensions/apex/test_apex.py
```

## Acceptance Criteria

- [ ] One internal client closes exactly once.
- [ ] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
