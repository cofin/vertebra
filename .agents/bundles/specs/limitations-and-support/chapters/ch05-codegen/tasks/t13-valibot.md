---
type: Task
id: "t13"
chapter_id: ch05-codegen
title: "Validate generated Valibot contracts"
description: "Validate generated Valibot contracts."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t11"]
read_set: ["src/py/vertebra/build/codegen/valibot.py::ValibotGenerator","src/py/vertebra/build/codegen/valibot.py:53-86","src/py/vertebra/build/codegen/_emitter.py:238-269"]
files: ["src/py/vertebra/build/codegen/valibot.py"]
tests: ["src/py/tests/unit/build/codegen/test_codegen_valibot.py"]
estimated_loc: 150
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 24f72351
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/valibot.py::ValibotGenerator"
    title: "ValibotGenerator"
tags: [codegen, compatibility]
---
# Validate generated Valibot contracts

## Objective & Scope Boundary

Validate generated Valibot contracts. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/valibot.py::ValibotGenerator`
- `src/py/vertebra/build/codegen/valibot.py:53-86`
- `src/py/vertebra/build/codegen/_emitter.py:238-269`

## Contracts & Edge Cases

Override _reference with v.lazy on cyclic edges and annotate with v.GenericSchema of the structural alias. Use v.strictObject, v.pipe and v.check for closed objects, signed decimal strings with optional fraction and exponent, array length, record keys and structural JSON uniqueness with sorted keys. Validate defaults before emission and apply v.optional defaults only on undefined.

Migrate legacy `test_codegen_valibot.py:64,100,263-273` assertions to explicit defaults, and emit two-parameter `v.GenericSchema<TInput, TOutput>` for recursive schemas with defaults.

## Test Matrix

Compile against Valibot 1 and parse recursive fixtures with false and zero defaults. Reject reordered duplicate objects, extra keys, invalid decimals and array length violations.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_valibot.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/valibot.py src/py/tests/unit/build/codegen/test_codegen_valibot.py
```

## Acceptance Criteria

- [x] Compile against Valibot 1 and parse recursive fixtures with false and zero defaults.
- [x] All listed cases pass through the public interface. Report skipped dependencies separately.
