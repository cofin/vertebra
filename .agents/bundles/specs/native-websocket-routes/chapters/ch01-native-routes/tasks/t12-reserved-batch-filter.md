---
type: Task
id: "native-websocket-routes:ch01:t12"
chapter_id: ch01-native-routes
title: Reserved operations bypass batch fast paths
description: Confirm that every WebSocket and realtime operation reaches the worker as a one-request batch, and pin that the batch_len == 1 reserved check routes it ahead of the single-root ASGI, RSGI, and WSGI fast paths.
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
estimated_loc: 45
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: 004043d0a
last_verified_at: "2026-12-11T18:00:00Z"
last_verified_commit: 004043d0a
verification_evidence: "test_worker.py 51 passed; ruff, mypy clean"
sources:
  - id: worker
    resource: repo:src/py/vertebra/server/worker.py::Worker
    title: "_process_batch fast paths and _handle_reserved_request"
  - id: ws-dispatch
    resource: repo:src/rs/vertebra-http/src/asgi_ws.rs
    title: "dispatch_ws_op sends each operation as a one-request batch"
  - id: shm-dispatch
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm.rs
    title: "dispatch_to_worker writes one node per ring slot"
  - id: core-transport
    resource: repo:src/rs/vertebra-core/src/transport/mod.rs
    title: "poll_batch turns one ring slot or bridge submission into one BatchSnapshot"
tags: [worker, websocket, dispatch]
---

## Objective & Scope Boundary

Keep reserved operations off the worker's HTTP fast paths [^worker]. The ingress sends every WebSocket and realtime operation as its own one-request batch [^ws-dispatch], so the existing `batch_len == 1` reserved check in `_process_batch` routes it to `_handle_reserved_request` before the single-root drivers and `partition_batch`. This task records that guarantee and pins it with a worker test; no multi-request scan exists.

## Bounded Read Manifest

- `worker.py`: `_process_batch`, `_RESERVED_HANDLER_IDS`, `_handle_reserved_request`.
- `asgi_ws.rs::dispatch_ws_op` and `realtime.rs`: each operation is one `PendingRequest`.
- `dispatcher/shm.rs::dispatch_to_worker` [^shm-dispatch] and `vertebra-core` `transport/mod.rs` [^core-transport].

## Contracts & Edge Cases

- One operation per batch on every backend:
  - SHM: `dispatch_to_worker` writes a ring slot with exactly one node (`nodes: vec![node]`), and `Transport::poll_batch` / `poll_batch_async` turn one slot into one `BatchSnapshot` (`BatchSnapshot::from_mpmc_slot`).
  - Bridge: `BridgeCorrelation::dispatch_single` submits `vec![inproc_req]` through `BatchBridge::submit_inprocess_batch`, one snapshot per submission.
  - Direct: `dispatch_direct_vec` sends a one-element `Batch`; this backend only exists in Rust tests and benchmarks and never feeds the Python worker.
- `_process_batch` checks `batch_len == 1` and a reserved ID before the single-root ASGI, RSGI, and WSGI drivers, so a WebSocket operation never reaches an app as an HTTP request.

## Test Matrix

| Test | Asserts |
| --- | --- |
| `test_worker_single_websocket_op_bypasses_single_root_fastpaths` | Parametrized single-root ASGI, RSGI, WSGI: a one-request WebSocket batch reaches `_handle_websocket_request`; no batch driver runs |
| `test_worker_process_batch_intercepts_zpages_before_single_root_fastpaths` | The same branch serves z-pages ahead of the drivers |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/worker.py src/py/tests/unit/server/test_worker.py
uv run --no-sync ruff format --check src/py/vertebra/server/worker.py src/py/tests/unit/server/test_worker.py
uv run --no-sync mypy src/py/vertebra/server/worker.py
uv run --no-sync pytest src/py/tests/unit/server/test_worker.py src/py/tests/unit/server/test_worker_websocket_routes.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass, and every existing worker test passes.

## Notes & Discoveries

- The single-op guarantee holds at the transport: SHM `dispatch_to_worker` (`dispatcher/shm.rs`, one node per slot), `Transport::poll_batch` (`vertebra-core/src/transport/mod.rs`, one slot per snapshot), and `BatchBridge::submit_inprocess_batch` (`vertebra-core/src/bridge.rs`, one snapshot per submission).

[^worker]: repo:src/py/vertebra/server/worker.py::Worker
[^ws-dispatch]: repo:src/rs/vertebra-http/src/asgi_ws.rs
[^shm-dispatch]: repo:src/rs/vertebra-http/src/dispatcher/shm.rs
[^core-transport]: repo:src/rs/vertebra-core/src/transport/mod.rs
