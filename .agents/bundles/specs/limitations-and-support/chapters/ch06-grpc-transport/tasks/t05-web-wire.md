---
type: Task
id: "t05"
chapter_id: ch06-grpc-transport
title: "Separate Web envelopes from codecs"
description: "Separate Web envelopes from codecs."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t01"]
read_set: ["src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry","src/py/vertebra/extensions/grpc/registry.py:519-572","src/py/vertebra/extensions/grpc/registry.py:603-613"]
files: ["src/py/vertebra/extensions/grpc/framing.py"]
tests:
  - "src/py/tests/unit/extensions/grpc/test_grpc_web_wire.py"
estimated_loc: 205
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
# Separate Web envelopes from codecs

## Objective & Scope Boundary

Separate Web envelopes from codecs. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry`
- `src/py/vertebra/extensions/grpc/registry.py:519-572`
- `src/py/vertebra/extensions/grpc/registry.py:603-613`

## Contracts & Edge Cases

Add `parse_media_type(value: str) -> tuple[str, str]` in framing returning native, web-text or web-binary and auto, proto, msgpack or json. Normalize parameters and case. Bare Web defaults to proto. Preserve unsupported suffix for rejection. `WebTextDecoder.feed(data: bytes) -> bytes` decodes complete quartets independently including concatenated padded groups. finish() rejects leftovers. Map malformed alphabet and padding to INVALID_ARGUMENT. `web_trailers(headers: list[tuple[bytes, bytes]]) -> bytes` writes 0x80, big-endian u32 length and lowercase name, colon, space, value and CRLF per line. Reject CR or LF in values. Never compress trailers.

## Test Matrix

Split concatenated padded groups at every position against independent byte fixtures. Verify exact trailer bytes, media combinations, unfinished quartets and injected newlines.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/grpc/test_routes.py
uv run --no-sync ruff check src/py/vertebra/extensions/grpc/framing.py src/py/tests/unit/extensions/grpc/test_routes.py
```

## Acceptance Criteria

- [x] Split concatenated padded groups at every position against independent byte fixtures.
- [x] All listed cases pass through the public interface. Report skipped dependencies separately.
