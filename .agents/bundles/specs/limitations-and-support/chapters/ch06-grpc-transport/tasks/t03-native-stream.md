---
type: Task
id: "t03"
chapter_id: ch06-grpc-transport
title: "Fix native GrpcResponseStream pre-yield disconnect, Option<usize> limits, and route parity"
description: "Update vertebra-py GrpcResponseStream for Option<usize> max_message_bytes and STATE_OPEN disconnect detection, and align framework/routing/grpc.py with GrpcServiceRegistry."
status: stable
state: completed
priority: 1
depends_on: []
worksheet_format: compact
verification_strategy: regression_tdd
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 2
commit: "616c5600"
claimed_by: null
claimed_at: null
estimated_loc: 185
read_set:
  - "src/rs/vertebra-py/src/grpc.rs:160-370"
  - "src/py/vertebra/_vertebra.pyi:1-120"
  - "src/py/vertebra/framework/routing/grpc.py:30-320"
files:
  - "src/rs/vertebra-py/src/grpc.rs"
  - "src/py/vertebra/_vertebra.pyi"
  - "src/py/vertebra/framework/routing/grpc.py"
tests:
  - "src/py/tests/unit/extensions/grpc/test_grpc_native_routes.py"
---
# Fix native GrpcResponseStream pre-yield disconnect, Option<usize> limits, and route parity

## Objective & Scope Boundary

Fix the two Rust blockers in `vertebra-py/src/grpc.rs` (`STATE_OPEN` disconnect detection and `Option<usize>` `max_message_bytes`) and align `framework/routing/grpc.py` with `GrpcServiceRegistry`.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/grpc.rs:160-370`
- `src/py/vertebra/_vertebra.pyi:1-120`
- `src/py/vertebra/framework/routing/grpc.py:30-320`

## Contracts & Edge Cases

Change `GrpcResponseStream::new` (`src/rs/vertebra-py/src/grpc.rs:215-216`) from `max_message_bytes: usize` to `Option<usize>` (default `Some(4_194_304)`, `None` disables limit) and update `_vertebra.pyi`. Register `closed_streams::register_stream(request_id)` at stream creation and check `closed_streams::stream_closed(request_id)` in `STATE_OPEN` as well as `STATE_HEADERS_SENT` so `_CloseWatch` armed before the first yield cancels idle producers on real native streams. In `framework/routing/grpc.py`, remove the redundant Python LPM header scan (`235-254`) and dead `await _ensure_task()` (`51`), return `INTERNAL` on unhandled exceptions, and share codec/metadata/compression helpers with `GrpcServiceRegistry`.

## Test Matrix

Verify `max_message_bytes=None` accepts > 4 MiB messages, pre-yield disconnect cancels a native stream producer before its first yield, and unhandled errors return `INTERNAL`.

## Verification

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-py grpc
gmake dev-ext EXT=core
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/grpc/test_grpc_native_routes.py
```

## Acceptance Criteria

- [x] Real `GrpcResponseStream` supports `max_message_bytes=None` and cancels producers before the first yield on peer disconnect.
