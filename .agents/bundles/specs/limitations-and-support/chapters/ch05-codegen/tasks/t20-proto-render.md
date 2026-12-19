---
type: Task
id: "t20"
chapter_id: ch05-codegen
title: "Round-trip field tags and streaming signatures"
description: "Round-trip field tags and streaming signatures."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t19"]
read_set: ["src/py/vertebra/build/codegen/protobuf.py::ProtobufGenerator","src/py/vertebra/build/codegen/protobuf.py:534-611","src/py/vertebra/build/codegen/protobuf.py:718-760","src/py/vertebra/build/codegen/protobuf.py:847-895"]
files: ["src/py/vertebra/build/codegen/protobuf.py"]
tests:
  - "src/py/tests/unit/build/codegen/test_codegen_protobuf.py"
estimated_loc: 240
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
# Round-trip field tags and streaming signatures

## Objective & Scope Boundary

Round-trip field tags and streaming signatures. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/protobuf.py::ProtobufGenerator`
- `src/py/vertebra/build/codegen/protobuf.py:534-611`
- `src/py/vertebra/build/codegen/protobuf.py:718-760`
- `src/py/vertebra/build/codegen/protobuf.py:847-895`

## Contracts & Edge Cases

Add `generate_spec(spec: ProtoSpec) -> str` rendering imports, enum numbers, original tags, oneof groups, maps and both stream modifiers. In generate(routes) use StreamType on both sides. Allocate positive numbers in declaration order skipping 19000 through 19999. Reject duplicate RPC names. Render disjoint unions as numbered oneof members. Emit Python stubs with AsyncIterator on each streaming side and fail on unrepresentable types.

Verify `.proto` output using `/opt/homebrew/bin/protoc` with WKT include path `/opt/homebrew/include`.

## Test Matrix

Parse emitted schema again and compare tags, key types, enums and stream flags. Compile Python stubs and compile a self-contained service with protoc. Reject duplicate RPC names.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_suite.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/protobuf.py src/py/tests/unit/build/codegen/test_codegen_suite.py
```

## Acceptance Criteria

- [ ] Parse emitted schema again and compare tags, key types, enums and stream flags.
- [ ] All listed cases pass through the public interface. Report skipped dependencies separately.
