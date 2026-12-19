---
type: Task
id: "t21"
chapter_id: ch05-codegen
title: "Emit complete service schemas"
description: "Emit complete service schemas."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t20"]
read_set: ["src/py/vertebra/extensions/grpc/proto.py::ProtobufSchemaGenerator","src/py/vertebra/extensions/grpc/proto.py:23-91","src/py/vertebra/extensions/grpc/proto.py:111-151"]
files: ["src/py/vertebra/extensions/grpc/proto.py"]
tests:
  - "src/py/tests/unit/extensions/grpc/test_grpc_proto.py"
estimated_loc: 225
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 2a2990d2
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/grpc/proto.py::ProtobufSchemaGenerator"
    title: "ProtobufSchemaGenerator"
tags: [grpc, compatibility]
---
# Emit complete service schemas

## Objective & Scope Boundary

Emit complete service schemas. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/grpc/proto.py::ProtobufSchemaGenerator`
- `src/py/vertebra/extensions/grpc/proto.py:23-91`
- `src/py/vertebra/extensions/grpc/proto.py:111-151`

## Contracts & Edge Cases

Build ProtoSpec in generate_from_registry and render_struct_message and reuse generate_spec. Include reachable dependencies once with qualified collision rules. Reserve Annotated metadata `{"proto_tag": int}` before allocating unused numbers. Map empty messages to imported google.protobuf.Empty, datetime to Timestamp, Decimal and UUID to string, IntEnum to enum with required zero value and supported unions to oneof. Reject invalid tags and Any.

## Test Matrix

Compile nested maps, colliding names, annotated tags, streaming methods and imports. Compare tags after reordering and reject duplicate tags and missing enum zero.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/grpc/test_routes.py
uv run --no-sync ruff check src/py/vertebra/extensions/grpc/proto.py src/py/tests/unit/extensions/grpc/test_routes.py
```

## Acceptance Criteria

- [x] Compile nested maps, colliding names, annotated tags, streaming methods and imports.
- [x] All listed cases pass through the public interface. Report skipped dependencies separately.
