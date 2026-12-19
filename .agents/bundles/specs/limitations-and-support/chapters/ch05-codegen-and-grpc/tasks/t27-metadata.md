---
type: Task
id: "t27"
chapter_id: ch05-codegen-and-grpc
title: "Preserve repeated and binary metadata"
description: "Preserve repeated and binary metadata."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on: ["t26"]
read_set: ["src/py/vertebra/extensions/grpc/status.py::GrpcContext","src/py/vertebra/extensions/grpc/registry.py:572-588","src/py/vertebra/extensions/grpc/registry.py:614-659"]
files: ["src/py/vertebra/extensions/grpc/status.py","src/py/vertebra/extensions/grpc/registry.py"]
tests: ["src/py/tests/unit/extensions/grpc/test_routes.py"]
estimated_loc: 210
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/grpc/status.py::GrpcContext"
    title: "GrpcContext"
tags: [grpc, compatibility]
---
# Preserve repeated and binary metadata

## Objective & Scope Boundary

Preserve repeated and binary metadata. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/grpc/status.py::GrpcContext`
- `src/py/vertebra/extensions/grpc/registry.py:572-588`
- `src/py/vertebra/extensions/grpc/registry.py:614-659`

## Contracts & Edge Cases

Retain metadata as last text value per key. Add metadata_items as ordered pairs of lowercase str and str or bytes, and get_all(name: str) returning a tuple. Decode comma-separated padded or unpadded binary values. Reject malformed input with INVALID_ARGUMENT. Provide add_initial_metadata(name, value) and add_trailing_metadata(name, value) returning None with per-call lists. Require bytes for -bin and printable ASCII strings otherwise. Reject reserved grpc-, pseudo, framing and content headers. Delay start until first output or completion. Reject late initial values with RuntimeError. Encode binary once on both transports.

## Test Matrix

Observe ordered duplicates, binary values and custom headers on empty success and failure. Check invalid input, late mutation and concurrent isolation.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/grpc/test_routes.py
uv run --no-sync ruff check src/py/vertebra/extensions/grpc/status.py src/py/vertebra/extensions/grpc/registry.py src/py/tests/unit/extensions/grpc/test_routes.py
```

## Acceptance Criteria

- [ ] Observe ordered duplicates, binary values and custom headers on empty success and failure.
- [ ] All listed cases pass through the public interface. Report skipped dependencies separately.
