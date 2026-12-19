---
type: Task
id: "t10"
chapter_id: ch05-codegen-and-grpc
title: "Type routes and match links by method"
description: "Type routes and match links by method."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on: ["t06"]
read_set: ["src/py/vertebra/build/codegen/typescript.py::TypeScriptGenerator","src/py/vertebra/build/codegen/typescript.py:93-160","src/py/vertebra/build/codegen/typescript.py:166-224","src/py/vertebra/build/codegen/typescript.py:572-636"]
files: ["src/py/vertebra/build/codegen/typescript.py"]
tests: ["src/py/tests/unit/build/codegen/test_codegen_typescript.py"]
estimated_loc: 230
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/typescript.py::TypeScriptGenerator"
    title: "TypeScriptGenerator"
tags: [codegen, compatibility]
---
# Type routes and match links by method

## Objective & Scope Boundary

Type routes and match links by method. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/typescript.py::TypeScriptGenerator`
- `src/py/vertebra/build/codegen/typescript.py:93-160`
- `src/py/vertebra/build/codegen/typescript.py:166-224`
- `src/py/vertebra/build/codegen/typescript.py:572-636`

## Contracts & Edge Cases

Use visible_parameters for HTTP and socket namespaces. Quote aliases, preserve optionality and binary Uint8Array. Emit literal methods and paths with as const. Add optional final method: string to toRoute. Filter uppercase methods before matching and prefer GET only if omitted. Share matching and interpolation syntax for `{*name}`, `{name:path}` and `<path:name>`. Encode catch-all segments individually. Reject empty, dot and parent segments. Repeat query keys for arrays in order. Reject conflicting IDs.

## Test Matrix

Compile generated modules under strict TypeScript. Execute shared paths, slash aliases, catch-alls, repeated query values and invalid segments.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_typescript.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/typescript.py src/py/tests/unit/build/codegen/test_codegen_typescript.py
```

## Acceptance Criteria

- [ ] Compile generated modules under strict TypeScript.
- [ ] All listed cases pass through the public interface. Report skipped dependencies separately.
