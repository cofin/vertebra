---
type: Task
id: "t18"
chapter_id: ch05-codegen
title: "Retain Protobuf declarations"
description: "Retain Protobuf declarations."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t04"]
read_set: ["src/py/vertebra/build/codegen/protobuf.py::ProtobufParser","src/py/vertebra/build/codegen/protobuf.py:114-184","src/py/vertebra/build/codegen/protobuf.py:1106-1197"]
files: ["src/py/vertebra/build/codegen/protobuf.py"]
tests:
  - "src/py/tests/unit/build/codegen/test_codegen_protobuf.py"
estimated_loc: 215
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 2a2990d2
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/protobuf.py::ProtobufParser"
    title: "ProtobufParser"
tags: [codegen, compatibility]
---
# Retain Protobuf declarations

## Objective & Scope Boundary

Retain Protobuf declarations. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/protobuf.py::ProtobufParser`
- `src/py/vertebra/build/codegen/protobuf.py:114-184`
- `src/py/vertebra/build/codegen/protobuf.py:1106-1197`

## Contracts & Edge Cases

Append nullable map_key_type and oneof strings to ProtoFieldSpec. Add imports: tuple[str, ...] and enum_numbers: dict[str, dict[str, int]] to ProtoSpec with empty defaults. Parse proto3 imports, signed enum values, tags and group membership. Preserve qualified names. Reject duplicate tags, reserved ranges, illegal map keys and duplicate names with ValueError. Keep both streaming flags and wrap streaming inputs in StreamType.

## Test Matrix

Parse nested messages, forward maps, non-contiguous tags, imports, oneof, enums and all four method shapes. Reject malformed groups and illegal tags.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_suite.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/protobuf.py src/py/tests/unit/build/codegen/test_codegen_suite.py
```

## Acceptance Criteria

- [ ] Parse nested messages, forward maps, non-contiguous tags, imports, oneof, enums and all four method shapes.
- [ ] All listed cases pass through the public interface. Report skipped dependencies separately.
