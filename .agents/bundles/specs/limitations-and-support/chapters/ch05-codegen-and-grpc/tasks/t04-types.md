---
type: Task
id: "t04"
chapter_id: ch05-codegen-and-grpc
title: "Preserve field identity and defaults"
description: "Preserve field identity and defaults."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set: ["src/py/vertebra/build/codegen/_extractor.py::TypeExtractor","src/py/vertebra/build/codegen/_ir.py:72-90","src/py/vertebra/build/codegen/_ir.py:174-195","src/py/vertebra/build/codegen/_extractor.py:122-216"]
files: ["src/py/vertebra/build/codegen/_ir.py","src/py/vertebra/build/codegen/_extractor.py"]
tests: ["src/py/tests/unit/build/codegen/test_codegen_extractor.py"]
estimated_loc: 220
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/_extractor.py::TypeExtractor"
    title: "TypeExtractor"
tags: [codegen, compatibility]
---
# Preserve field identity and defaults

## Objective & Scope Boundary

Preserve field identity and defaults. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/_extractor.py::TypeExtractor`
- `src/py/vertebra/build/codegen/_ir.py:72-90`
- `src/py/vertebra/build/codegen/_ir.py:174-195`
- `src/py/vertebra/build/codegen/_extractor.py:122-216`

## Contracts & Edge Cases

Append origin: str or None default None to ObjectType and NamedTypeRef using module plus qualname. Add ObjectType.defaults: dict[str, object] with empty factory and closed: bool = False. Use wire aliases for fields and optionality. Cache by type per extraction with named back references. Preserve literal defaults including null, false and zero. Mark factory fields optional without executing factories. Carry Annotated markers and parameter defaults as constraints. Normalize Mapping, Sequence, frozenset, TypedDict required keys and bounded TypeVars to existing nodes. Skip ClassVar.

## Test Matrix

Inspect recursive renamed structs, equal class names in distinct modules and nullable fields. Confirm no factory runs and required keys remain distinct from defaulted keys.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_extractor.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/_ir.py src/py/vertebra/build/codegen/_extractor.py src/py/tests/unit/build/codegen/test_codegen_extractor.py
```

## Acceptance Criteria

- [ ] Inspect recursive renamed structs, equal class names in distinct modules and nullable fields.
- [ ] All listed cases pass through the public interface. Report skipped dependencies separately.
