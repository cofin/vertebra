---
type: Task
id: "t07"
chapter_id: ch06-grpc-transport
title: "Run interceptors inside deadlines"
description: "Run interceptors inside deadlines."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t06"]
read_set: ["src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry","src/py/vertebra/extensions/grpc/registry.py:160-196","src/py/vertebra/extensions/grpc/registry.py:297-370","src/py/vertebra/extensions/grpc/plugin.py:32-76"]
files: ["src/py/vertebra/extensions/grpc/registry.py","src/py/vertebra/extensions/grpc/plugin.py"]
tests:
  - "src/py/tests/unit/extensions/grpc/test_grpc_interceptors.py"
estimated_loc: 145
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
# Run interceptors inside deadlines

## Objective & Scope Boundary

Run interceptors inside deadlines. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry`
- `src/py/vertebra/extensions/grpc/registry.py:160-196`
- `src/py/vertebra/extensions/grpc/registry.py:297-370`
- `src/py/vertebra/extensions/grpc/plugin.py:32-76`

## Contracts & Edge Cases

Accept interceptors as a sequence of async callables `(spec: GrpcMethodSpec, ctx: GrpcContext, call_next: Callable[[], Awaitable[None]]) -> None` default empty. Freeze order at creation. Wrap authenticated dispatch including iteration in registration order and unwind in reverse. Reject repeated continuation and missing continuation without GrpcError as INTERNAL. Preserve redaction and cancellation. Forward compression: bool = True and interceptors from GrpcPlugin. Reject nondefault construction options with supplied registry.

Include delayed `http.response.start`, repeated/binary metadata emission, interceptors inside deadline, `compression` toggle, and `server/routing/direct.py::resolve_relative_path` for `mount_prefix`.

## Test Matrix

Record entry, items and cleanup with two interceptors. Confirm auth skips both, denial skips handler, timeout unwinds, duplicate continuation never invokes twice and gzip can be disabled.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/grpc/test_routes.py
uv run --no-sync ruff check src/py/vertebra/extensions/grpc/registry.py src/py/vertebra/extensions/grpc/plugin.py src/py/tests/unit/extensions/grpc/test_routes.py
```

## Acceptance Criteria

- [x] Record entry, items and cleanup with two interceptors.
- [x] All listed cases pass through the public interface. Report skipped dependencies separately.
