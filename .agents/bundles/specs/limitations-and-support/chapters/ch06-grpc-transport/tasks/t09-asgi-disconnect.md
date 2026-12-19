---
type: Task
id: "t09"
chapter_id: ch06-grpc-transport
title: "Cancel producers before the first yield"
description: "Cancel producers before the first yield."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t07"]
read_set: ["src/py/vertebra/framework/routing/grpc.py::grpc_stream_route","src/py/vertebra/framework/routing/grpc.py:123-165","src/py/vertebra/framework/routing/grpc.py:183-216","src/py/vertebra/extensions/grpc/registry.py:297-370"]
files:
  - "src/py/vertebra/extensions/grpc/registry.py"
tests:
  - "src/py/tests/unit/extensions/grpc/test_grpc_disconnect.py"
estimated_loc: 195
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 2
claimed_by: null
claimed_at: null
commit: "616c5600"
sources:
  - id: seam
    resource: "repo:src/py/vertebra/framework/routing/grpc.py::grpc_stream_route"
    title: "grpc_stream_route"
tags: [grpc, compatibility]
---
# Cancel producers before the first yield

## Objective & Scope Boundary

Cancel producers before the first yield. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/framework/routing/grpc.py::grpc_stream_route`
- `src/py/vertebra/framework/routing/grpc.py:123-165`
- `src/py/vertebra/framework/routing/grpc.py:183-216`
- `src/py/vertebra/extensions/grpc/registry.py:297-370`

## Contracts & Edge Cases

Arm _CloseWatch before awaiting the producer and cancel in finally. Watch ASGI disconnect after unary request body completion for unary and server streams. For input streams use a single receive owner and one-message queue. Cancel and await owned tasks and close generators exactly once. Never send status after disconnect. Preserve external cancellation and deadline precedence. Accept None for native helper request and response limits.

ASGI disconnect watcher & single receive owner (native Rust `GrpcResponseStream` half is handled in `t03`).

## Test Matrix

Block before first yield with events and disconnect without producing an item. Repeat midstream and on external cancellation. Assert no reader, timer, duplicate trailers or writes after close.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/grpc/test_routes.py
uv run --no-sync ruff check src/py/vertebra/framework/routing/grpc.py src/py/vertebra/extensions/grpc/registry.py src/py/tests/unit/extensions/grpc/test_routes.py
```

## Acceptance Criteria

- [x] Block before first yield with events and disconnect without producing an item.
- [x] All listed cases pass through the public interface. Report skipped dependencies separately.
