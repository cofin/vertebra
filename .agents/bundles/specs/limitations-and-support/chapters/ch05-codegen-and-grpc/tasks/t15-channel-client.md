---
type: Task
id: "t15"
chapter_id: ch05-codegen-and-grpc
title: "Compile channel references and safe paths"
description: "Compile channel references and safe paths."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on: ["t14"]
read_set: ["src/py/vertebra/build/codegen/asyncapi.py::render_channels_ts","src/py/vertebra/build/codegen/asyncapi.py:233-277","src/py/vertebra/build/codegen/asyncapi.py:757-812","src/py/vertebra/build/codegen/asyncapi.py:839-910"]
files: ["src/py/vertebra/build/codegen/asyncapi.py"]
tests: ["src/py/tests/unit/build/codegen/test_codegen_inertia_and_asyncapi.py"]
estimated_loc: 185
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/asyncapi.py::render_channels_ts"
    title: "render_channels_ts"
tags: [codegen, compatibility]
---
# Compile channel references and safe paths

## Objective & Scope Boundary

Compile channel references and safe paths. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/asyncapi.py::render_channels_ts`
- `src/py/vertebra/build/codegen/asyncapi.py:233-277`
- `src/py/vertebra/build/codegen/asyncapi.py:757-812`
- `src/py/vertebra/build/codegen/asyncapi.py:839-910`

## Contracts & Edge Cases

Decode escaped local pointers, retain named recursive declarations and render compatible allOf as intersections. Reject missing and external references. Map server send to client receive and vice versa. Use never for missing directions. Support brace, typed, colon, angle and star forms. Encode catch-all segments separately and reject empty, dot, parent or non-catch-all slash values.

## Test Matrix

Compile and execute channel helpers with escaped references and distinct directions. Check recursion, catch-all URLs and rejected segments.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_inertia_and_asyncapi.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/asyncapi.py src/py/tests/unit/build/codegen/test_codegen_inertia_and_asyncapi.py
```

## Acceptance Criteria

- [ ] Compile and execute channel helpers with escaped references and distinct directions.
- [ ] All listed cases pass through the public interface. Report skipped dependencies separately.
