---
type: Task
id: "t08"
chapter_id: ch06-grpc-transport
title: "Enable optional health and reflection services"
description: "Enable optional health and reflection services."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t07"]
read_set: ["src/py/vertebra/extensions/grpc/plugin.py::GrpcPlugin","src/py/vertebra/extensions/grpc/registry.py:139-159","src/py/vertebra/extensions/grpc/plugin.py:79-109"]
files:
  - "src/py/vertebra/extensions/grpc/discovery.py"
  - "src/py/vertebra/extensions/grpc/plugin.py"
tests:
  - "src/py/tests/unit/extensions/grpc/test_grpc_discovery.py"
estimated_loc: 245
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 2
claimed_by: null
claimed_at: null
commit: "616c5600"
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/grpc/plugin.py::GrpcPlugin"
    title: "GrpcPlugin"
tags: [grpc, compatibility]
---
# Enable optional health and reflection services

## Objective & Scope Boundary

Enable optional health and reflection services. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/grpc/plugin.py::GrpcPlugin`
- `src/py/vertebra/extensions/grpc/registry.py:139-159`
- `src/py/vertebra/extensions/grpc/plugin.py:79-109`

## Contracts & Edge Cases

Add health: bool = False and reflection: bool = False to GrpcPlugin. Lazily import grpc_health.v1 and grpc_reflection.v1alpha generated messages when requested. Raise ImportError naming grpcio-health-checking or grpcio-reflection if missing. Register before mounting. Check and Watch expose SERVING for registered services and aggregate, NOT_FOUND for unknown Check and SERVICE_UNKNOWN for unknown Watch. Notify NOT_SERVING on shutdown and release watchers. ServerReflectionInfo bidi lists registered names and returns reachable serialized descriptors by file or symbol. Return NOT_FOUND for missing descriptors and UNIMPLEMENTED for unsupported queries. Apply normal auth and Web stream rejection.

Implement health and reflection services in dedicated `extensions/grpc/discovery.py` wired from `plugin.py`. Build binary `google.protobuf.descriptor_pb2.FileDescriptorProto` programmatically from `ProtoSpec` for `msgspec.Struct` services and reuse `.DESCRIPTOR.file.serialized_pb` for protobuf messages; test real interop with `grpcio-health-checking` and `grpcio-reflection`.

## Test Matrix

Call standard paths, compare names and descriptors and observe shutdown. Check disabled startup without optional modules, explicit import errors, auth and path collisions.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/grpc/test_routes.py
uv run --no-sync ruff check src/py/vertebra/extensions/grpc/plugin.py src/py/vertebra/extensions/grpc/registry.py src/py/tests/unit/extensions/grpc/test_routes.py
```

## Acceptance Criteria

- [x] Call standard paths, compare names and descriptors and observe shutdown.
- [x] All listed cases pass through the public interface. Report skipped dependencies separately.
