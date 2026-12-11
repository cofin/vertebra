---
type: Task
id: "native-websocket-routes:ch01:t11"
chapter_id: ch01-native-routes
title: Worker builds the router at startup
description: Build NativeWebSocketRouter once at worker startup, pass it to the bridge, raise WorkerStartupError with a websocket phase and lifespan unwind on conflicts, and probe nested Vertebra mounts through the Worker.
status: draft
state: completed
priority: P1
verification_strategy: tdd
worksheet_format: full
depends_on: ["native-websocket-routes:ch01:t10"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/chapters/ch01-native-routes/spec.md
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/server/_mounts.py
  - src/py/tests/unit/server/test_worker.py
files:
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/server/_mounts.py
  - src/py/tests/unit/server/test_worker_native_websocket.py
tests:
  - src/py/tests/unit/server/test_worker_native_websocket.py
estimated_loc: 170
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: e19c95989
last_verified_at: "2026-12-11T12:30:00Z"
last_verified_commit: ff02dbd79
verification_evidence: "worker native WebSocket, worker, bridge, lazy mount suites 71 passed; ruff, mypy clean"
sources:
  - id: worker
    resource: repo:src/py/vertebra/server/worker.py::Worker
    title: "Startup lifespans, _build_asgi_websocket_registry, _handle_websocket_request, shutdown"
  - id: startup-error
    resource: repo:src/py/vertebra/server/_mounts.py::WorkerStartupError
    title: "Startup failure type with prefix and phase Literal"
tags: [websocket, worker, server]
---

## Objective & Scope Boundary

Meet R9's startup half and the server side of R7 [^worker]. Reserved-ID batch filtering is ch01:t12.

## Bounded Read Manifest

- `worker.py`: the startup method that enters lifespans and raises `WorkerStartupError(_prefix, "lifespan")`, `_build_asgi_websocket_registry`, `_handle_websocket_request`, and shutdown (`close_all`, `lifespan_stack.close()`).
- `_mounts.py`: `WorkerStartupError.__init__` and its `phase` Literal [^startup-error].
- `test_worker.py`: worker construction and submit fakes.

## Symbol & Signature Contracts

- `_mounts.py` widens `phase` to `Literal["import", "lifespan", "rsgi_init", "websocket"]`. The docstring adds native WebSocket route setup.
- `Worker._build_asgi_websocket_registry` builds `NativeWebSocketRouter.from_app(self._app_obj)` when `_app_obj` is a `Vertebra`. It passes `None` when the router is empty or the app is not a `Vertebra`.
- The router is built after app lifespans start. `ImproperConfigurationError` from `from_app` becomes `WorkerStartupError("/", "websocket")` after the entered lifespans unwind, the path that lifespan errors take.
- Native sessions run on `loop_pool.primary_loop`, like every bridge session.

## Edge Cases & Error Semantics

| Case | Result |
| --- | --- |
| App without servable WebSocket routes | Registry built with `native_router=None` |
| Native route and an ASGI mount at `/` | Native route serves `/ws` through `Worker` |
| Native route conflicts with an ingress LiveState prefix | `WorkerStartupError` with `phase == "websocket"`; lifespan shutdown hooks ran |
| Handler fails to compile | Same |
| Nested `Vertebra` mount at `/api` with `/chat` | Probe: served with `root_path == "/api"` |

## Public-Seam Test Blueprint

Construct a real `Worker` for a real app, as `test_worker.py` does, and feed `_handle_websocket_request` open, frame, and close operations.

| Test | Asserts |
| --- | --- |
| `test_worker_serves_native_route_over_asgi_mount` | Native handler answers |
| `test_worker_without_native_routes_passes_no_router` | `native_router is None` on the registry |
| `test_router_conflict_fails_startup_and_unwinds_lifespan` | `WorkerStartupError.phase == "websocket"`; shutdown hook ran |
| `test_nested_vertebra_mount_probe` | Nested `/api/chat` served with `root_path == "/api"` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/worker.py src/py/vertebra/server/_mounts.py src/py/tests/unit/server/test_worker_native_websocket.py
uv run --no-sync ruff format --check src/py/vertebra/server/worker.py src/py/vertebra/server/_mounts.py src/py/tests/unit/server/test_worker_native_websocket.py
uv run --no-sync mypy src/py/vertebra/server/worker.py src/py/vertebra/server/_mounts.py
uv run --no-sync pytest src/py/tests/unit/server/test_worker_native_websocket.py src/py/tests/unit/server/test_worker.py src/py/tests/unit/server/test_websocket_asgi.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass; existing worker and bridge tests pass.
- The nested probe result is recorded under Notes. A failing probe routes through `/flow:revise` (chapter section 2.4).

## Notes & Discoveries

- Nested `Vertebra` probe passed: with `/api` mounted as a `Vertebra` app (interface detected as ASGI), the worker registry serves `/api/chat` natively with `scope["root_path"] == "/api"`. Nested support stays. The router is built right after mount runners are created and before co-located workers start; a startup error unwinds lifespans through `Worker.run`'s shutdown path.

[^worker]: repo:src/py/vertebra/server/worker.py::Worker
[^startup-error]: repo:src/py/vertebra/server/_mounts.py::WorkerStartupError
