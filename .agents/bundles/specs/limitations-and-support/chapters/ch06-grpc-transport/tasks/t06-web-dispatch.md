---
type: Task
id: "t06"
chapter_id: ch06-grpc-transport
title: "Dispatch typed JSON and enforce decoded limits"
description: "Dispatch typed JSON and enforce decoded limits."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t04", "t05"]
read_set: ["src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry","src/py/vertebra/extensions/grpc/registry.py:372-424","src/py/vertebra/extensions/grpc/registry.py:490-570","src/py/vertebra/extensions/grpc/plugin.py:32-69"]
files: ["src/py/vertebra/extensions/grpc/registry.py","src/py/vertebra/extensions/grpc/plugin.py"]
tests:
  - "src/py/tests/unit/extensions/grpc/test_grpc_web_dispatch.py"
estimated_loc: 190
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 2
claimed_by: null
claimed_at: null
commit: "616c5600"
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry"
    title: "GrpcServiceRegistry"
tags: [grpc, compatibility]
---
# Dispatch typed JSON and enforce decoded limits

## Objective & Scope Boundary

Dispatch typed JSON and enforce decoded limits. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry`
- `src/py/vertebra/extensions/grpc/registry.py:372-424`
- `src/py/vertebra/extensions/grpc/registry.py:490-570`
- `src/py/vertebra/extensions/grpc/plugin.py:32-69`

## Contracts & Edge Cases

Pass parsed codec separately to _resolve_codec. Keep native auto selection. Decode JSON into declared structs through framework serializers and Protobuf classes through google.protobuf.json_format on demand. Encode matching responses. Reject incompatible codecs with UNIMPLEMENTED and malformed payloads with INVALID_ARGUMENT. Use LpmDecoder for receive, require negotiated gzip for flag one and check response size before compression. Propagate nullable limits through registry and plugin including supplied-registry conflicts.

Merged with single-terminal Web `0x80` trailer frame finish (`t26`). Also delete dead `normalized.startswith(b'application/grpc')` branch (`registry.py:608-611`) and double LPM header check (`registry.py:409-452`).

## Test Matrix

Exercise JSON round trips, malformed input, proto and msgpack regressions through handle_asgi. Check compressed overflow, unnegotiated flags, None and oversized replies.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/grpc/test_routes.py
uv run --no-sync ruff check src/py/vertebra/extensions/grpc/registry.py src/py/vertebra/extensions/grpc/plugin.py src/py/tests/unit/extensions/grpc/test_routes.py
```

## Acceptance Criteria

- [x] Exercise JSON round trips, malformed input, proto and msgpack regressions through handle_asgi.
- [x] All listed cases pass through the public interface. Report skipped dependencies separately.
