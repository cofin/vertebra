---
type: Task
id: "t12"
chapter_id: ch05-codegen
title: "Validate generated Zod contracts"
description: "Validate generated Zod contracts."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t11"]
read_set: ["src/py/vertebra/build/codegen/zod.py::ZodGenerator","src/py/vertebra/build/codegen/_emitter.py:238-269","src/py/vertebra/build/codegen/zod.py:22-45"]
files: ["src/py/vertebra/build/codegen/zod.py"]
tests: ["src/py/tests/unit/build/codegen/test_codegen_zod.py"]
estimated_loc: 150
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 24f72351
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/zod.py::ZodGenerator"
    title: "ZodGenerator"
tags: [codegen, compatibility]
---
# Validate generated Zod contracts

## Objective & Scope Boundary

Validate generated Zod contracts. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/zod.py::ZodGenerator`
- `src/py/vertebra/build/codegen/_emitter.py:238-269`
- `src/py/vertebra/build/codegen/zod.py:22-45`

## Contracts & Edge Cases

Override _reference with z.lazy on cyclic edges. Annotate declarations with z.ZodType of the structural alias. Use z.strictObject for closed types. Check signed decimal strings with optional fraction and exponent, minItems, maxItems, structural JSON uniqueness with sorted keys and record keys. Validate defaults before emission and apply only to undefined.

Use Zod 4 (`src/ts/vertebra-client/node_modules/zod`), migrate legacy `test_codegen_zod.py:67,108,118` assertions to explicit defaults, and emit two-parameter `z.ZodType<TOutput, TInput>` for recursive schemas with defaults.

## Test Matrix

Compile against Zod 4 and parse recursive fixtures with false and zero defaults. Reject reordered duplicate objects, extra keys, invalid decimals and array length violations.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_zod.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/zod.py src/py/tests/unit/build/codegen/test_codegen_zod.py
```

## Acceptance Criteria

- [ ] Compile against Zod 4 and parse recursive fixtures with false and zero defaults.
- [ ] All listed cases pass through the public interface. Report skipped dependencies separately.
