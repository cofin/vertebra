---
type: Task
id: "t19"
chapter_id: ch05-codegen
title: "Resolve imported and recursive message fields"
description: "Resolve imported and recursive message fields."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t18"]
read_set: ["src/py/vertebra/build/codegen/protobuf.py::ProtobufGenerator","src/py/vertebra/build/codegen/protobuf.py:478-514","src/py/vertebra/build/codegen/protobuf.py:612-717"]
files: ["src/py/vertebra/build/codegen/protobuf.py"]
tests:
  - "src/py/tests/unit/build/codegen/test_codegen_protobuf.py"
  - "src/py/tests/unit/build/codegen/test_codegen_typescript.py"
estimated_loc: 235
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 2a2990d2
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/protobuf.py::ProtobufGenerator"
    title: "ProtobufGenerator"
tags: [codegen, compatibility]
---
# Resolve imported and recursive message fields

## Objective & Scope Boundary

Resolve imported and recursive message fields. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/protobuf.py::ProtobufGenerator`
- `src/py/vertebra/build/codegen/protobuf.py:478-514`
- `src/py/vertebra/build/codegen/protobuf.py:612-717`

## Contracts & Edge Cases

Add optional keyword imports of type dict[str, ProtoSpec] default None to load_runtime_types and parse_proto. Resolve only supplied imports and built-in google.protobuf.Empty. Reject missing, cyclic imports and ambiguous symbols. Resolve runtime types in two passes with forward annotations. Preserve integer, bool and string map keys, IntEnum numbers and optional absence. Reject simultaneous non-null oneof members in post-init. Never substitute Any or string for unknown types.

Keep `enum.StrEnum` in `load_runtime_types` (preserving `test_codegen_typescript.py:1256-1326`) and run `test_codegen_typescript.py` in verification.

## Test Matrix

Decode recursive values and forward enum and message maps from supplied imports. Check absent and conflicting oneof members and unresolved imports.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_suite.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/protobuf.py src/py/tests/unit/build/codegen/test_codegen_suite.py
```

## Acceptance Criteria

- [x] Decode recursive values and forward enum and message maps from supplied imports.
- [x] All listed cases pass through the public interface. Report skipped dependencies separately.
