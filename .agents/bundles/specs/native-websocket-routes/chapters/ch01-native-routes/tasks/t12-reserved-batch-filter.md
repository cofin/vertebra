---
type: Task
id: "native-websocket-routes:ch01:t12"
chapter_id: ch01-native-routes
title: Reserved IDs leave batch fast paths
description: Split reserved handler IDs out of multi-request batches before the single-root ASGI, RSGI, and WSGI fast paths and the partitioned dispatch, so a WebSocket or realtime operation never reaches an app as an HTTP request.
status: draft
state: completed
priority: P2
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-websocket-routes:ch01:t11"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/spec.md
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/server/_dispatch.py
  - src/py/tests/unit/server/test_worker.py
files:
  - src/py/vertebra/server/worker.py
  - src/py/tests/unit/server/test_worker.py
tests:
  - src/py/tests/unit/server/test_worker.py
estimated_loc: 70
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: 65b68e359
last_verified_at: "2026-12-11T12:30:00Z"
last_verified_commit: ff02dbd79
verification_evidence: "test_worker.py with worker native WebSocket suite 48 passed; new tests fail without the change; ruff, mypy clean"
sources:
  - id: worker
    resource: repo:src/py/vertebra/server/worker.py::Worker
    title: "_process_batch fast paths and _handle_reserved_request"
  - id: ws-dispatch
    resource: repo:src/rs/vertebra-http/src/asgi_ws.rs
    title: "dispatch_ws_op sends each operation as a one-request batch"
tags: [worker, websocket, dispatch]
---

## Objective & Scope Boundary

Harden the worker batch path [^worker]. Planning confirmed that the Rust ingress sends every WebSocket and realtime operation as a one-request batch on the bridge, direct, and SHM backends [^ws-dispatch]. The existing `batch_len == 1` reserved check catches those. This filter is defensive: it keeps a future coalescing change from feeding a reserved ID to `drive_asgi_batch` or `partition_batch`, which would answer 404.

## Bounded Read Manifest

- `worker.py`: the batch method around `_RESERVED_HANDLER_IDS`, the single-root fast paths, `partition_batch`, `_handle_reserved_request`.
- `_dispatch.py`: `partition_batch` unmatched handling.
- `test_worker.py`: batch fakes.

## Contracts & Edge Cases

- After the native-batch branch and before the single-root fast paths, when `batch_len > 1` and any request has a reserved ID:
  - Hand each reserved request to `_handle_reserved_request`.
  - Continue with the remaining requests as a plain list through `partition_batch` and `dispatch_batch`, skipping the single-root batch drivers, which need a `RequestBatch`.
- The scan runs only when `batch_len > 1`, so single-request batches keep the existing check.
- The lame-duck counters keep counting the original batch length.

## Test Matrix

| Test | Asserts |
| --- | --- |
| `test_mixed_batch_routes_reserved_websocket_op_separately` | A two-request batch with one HTTP request and one WebSocket open: the open reaches the registry; the HTTP request gets its normal response |
| `test_mixed_batch_with_single_root_asgi_skips_fast_path` | Same with a single-root ASGI app; the ASGI app never sees the reserved request |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/worker.py src/py/tests/unit/server/test_worker.py
uv run --no-sync ruff format --check src/py/vertebra/server/worker.py src/py/tests/unit/server/test_worker.py
uv run --no-sync mypy src/py/vertebra/server/worker.py
uv run --no-sync pytest src/py/tests/unit/server/test_worker.py src/py/tests/unit/server/test_worker_native_websocket.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass, and every existing worker test passes.

[^worker]: repo:src/py/vertebra/server/worker.py::Worker
[^ws-dispatch]: repo:src/rs/vertebra-http/src/asgi_ws.rs
