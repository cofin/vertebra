---
type: Task
id: "t26"
chapter_id: ch05-codegen-and-grpc
title: "Terminate every Web call exactly once"
description: "Terminate every Web call exactly once."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on: ["t25"]
read_set: ["src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry","src/py/vertebra/extensions/grpc/registry.py:160-276","src/py/vertebra/extensions/grpc/registry.py:572-613"]
files: ["src/py/vertebra/extensions/grpc/registry.py"]
tests: ["src/py/tests/unit/extensions/grpc/test_routes.py"]
estimated_loc: 235
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry"
    title: "GrpcServiceRegistry"
tags: [grpc, compatibility]
---
# Terminate every Web call exactly once

## Objective & Scope Boundary

Terminate every Web call exactly once. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry`
- `src/py/vertebra/extensions/grpc/registry.py:160-276`
- `src/py/vertebra/extensions/grpc/registry.py:572-613`

## Contracts & Edge Cases

Select framing before method, auth, timeout and codec checks. Wrap ASGI receive for text fragments and send for data and metadata. Echo normalized Web media type. Send HTTP 200 without ASGI trailers for Web. Encode each text frame independently with padded Base64. Funnel all outcomes through one finish operation with grpc-status, percent-encoded grpc-message when present and optional grpc-status-details-bin. Send exactly one uncompressed final 0x80 body with more_body false even on early errors. Reject Web client and bidi streams before invocation with UNIMPLEMENTED. Preserve native http.response.trailers without Web frames. Malformed timeouts return INVALID_ARGUMENT.

## Test Matrix

Decode raw events for unary, server stream, partial failure, bad auth, malformed timeout, decode failure, unknown service, unsupported codec, both unsupported streams and deadline. Assert one terminal status and no trailing bytes in both Web formats and native trailer parity.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/grpc/test_routes.py
uv run --no-sync ruff check src/py/vertebra/extensions/grpc/registry.py src/py/tests/unit/extensions/grpc/test_routes.py
```

## Acceptance Criteria

- [ ] Decode raw events for unary, server stream, partial failure, bad auth, malformed timeout, decode failure, unknown service, unsupported codec, both unsupported streams and deadline.
- [ ] All listed cases pass through the public interface. Report skipped dependencies separately.
