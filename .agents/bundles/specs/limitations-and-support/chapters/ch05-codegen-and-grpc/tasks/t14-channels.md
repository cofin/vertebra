---
type: Task
id: "t14"
chapter_id: ch05-codegen-and-grpc
title: "Keep distinct channel operations and schemas"
description: "Keep distinct channel operations and schemas."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on: ["t08"]
read_set: ["src/py/vertebra/build/codegen/asyncapi.py::AsyncAPIGenerator","src/py/vertebra/build/codegen/asyncapi.py:45-137","src/py/vertebra/build/codegen/asyncapi.py:586-616","src/py/vertebra/build/codegen/asyncapi.py:659-706"]
files: ["src/py/vertebra/build/codegen/asyncapi.py"]
tests: ["src/py/tests/unit/build/codegen/test_codegen_inertia_and_asyncapi.py"]
estimated_loc: 210
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/asyncapi.py::AsyncAPIGenerator"
    title: "AsyncAPIGenerator"
tags: [codegen, compatibility]
---
# Keep distinct channel operations and schemas

## Objective & Scope Boundary

Keep distinct channel operations and schemas. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/asyncapi.py::AsyncAPIGenerator`
- `src/py/vertebra/build/codegen/asyncapi.py:45-137`
- `src/py/vertebra/build/codegen/asyncapi.py:586-616`
- `src/py/vertebra/build/codegen/asyncapi.py:659-706`

## Contracts & Edge Cases

Merge plugin and discovered operations by normalized address, method, protocol and action. Preserve existing keys, allocate distinct keys for different operations and reject incompatible duplicates. Reuse OpenAPI components and visible_parameters. Extract AsyncGenerator, AsyncIterable and AsyncIterator items. Emit SSE send only and socket receive and send from the server perspective. Do not invent absent directions.

## Test Matrix

Inspect two methods on one address, a plugin channel, a recursive constrained payload and one-way socket. Resolve each pointer and confirm SSE retains its item type.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_inertia_and_asyncapi.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/asyncapi.py src/py/tests/unit/build/codegen/test_codegen_inertia_and_asyncapi.py
```

## Acceptance Criteria

- [ ] Inspect two methods on one address, a plugin channel, a recursive constrained payload and one-way socket.
- [ ] All listed cases pass through the public interface. Report skipped dependencies separately.
