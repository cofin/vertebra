---
type: Task
id: "native-websocket-routes:ch01:t10"
chapter_id: ch01-native-routes
title: Bridge resolves native routes first
description: Give AsgiWebSocketRegistry an optional NativeWebSocketRouter, resolve native matches before mounts and the WSGI block, and drain native sessions with close_all.
status: draft
state: completed
priority: P1
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-websocket-routes:ch01:t09"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/chapters/ch01-native-routes/spec.md
  - src/py/vertebra/server/_asgi/_ws_bridge.py
  - src/py/vertebra/server/_native_websocket.py
  - src/py/tests/unit/server/test_websocket_asgi.py
files:
  - src/py/vertebra/server/_asgi/_ws_bridge.py
  - src/py/tests/unit/server/test_websocket_asgi.py
tests:
  - src/py/tests/unit/server/test_websocket_asgi.py
estimated_loc: 110
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: cee55c29d
last_verified_at: "2026-12-11T12:30:00Z"
last_verified_commit: ff02dbd79
verification_evidence: "test_websocket_asgi.py 16 passed; worker and app suites 74 passed; ruff, mypy clean"
sources:
  - id: ws-bridge
    resource: repo:src/py/vertebra/server/_asgi/_ws_bridge.py::AsgiWebSocketRegistry
    title: "_resolve_target, _handle_open, close_all"
tags: [websocket, worker, server]
---

## Objective & Scope Boundary

Teach the bridge to serve native routes [^ws-bridge]. Building the router at worker startup is ch01:t11. No Rust change: the ingress already forwards these upgrades.

## Bounded Read Manifest

- `_ws_bridge.py`: `AsgiWebSocketRegistry.__init__`, `_resolve_target`, `_handle_open`, `close_all`.
- `_native_websocket.py`: `NativeWebSocketRouter.match`, `NativeWebSocketApp`.
- `test_websocket_asgi.py`: `test_ws_bridge_scope_chunking_mount_routing_and_shutdown` and its submit-callback fakes.

## Contracts & Edge Cases

- `AsgiWebSocketRegistry.__init__` gains `native_router: NativeWebSocketRouter | None = None`.
- `_resolve_target` calls `native_router.match(decoded_path)` first. A match returns `AsgiWebSocketTarget(app=NativeWebSocketApp(match), root_path=match.root_path)` with the stripped path. Otherwise the mount logic, including the WSGI block, runs unchanged.
- Native sessions join `_sessions`, so `close_all(1001)` drains them.

## Test Matrix

Build the registry directly with a router from a real app, as the existing bridge tests do.

| Test | Asserts |
| --- | --- |
| `test_native_route_beats_covering_asgi_mount` | Open at `/ws` reaches the native handler with an ASGI mount at `/` |
| `test_native_route_under_wsgi_prefix_is_served` | Native match wins; a sibling path under the prefix gets 404 |
| `test_unmatched_path_falls_back_to_mounts` | The mount target serves |
| `test_native_handler_exception_after_accept_closes_1011` | Out-close record with `1011` |
| `test_close_all_drains_native_session` | Handler sees `WebSocketDisconnect(1001)` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/_asgi/_ws_bridge.py src/py/tests/unit/server/test_websocket_asgi.py
uv run --no-sync ruff format --check src/py/vertebra/server/_asgi/_ws_bridge.py src/py/tests/unit/server/test_websocket_asgi.py
uv run --no-sync mypy src/py/vertebra/server/_asgi/_ws_bridge.py
uv run --no-sync pytest src/py/tests/unit/server/test_websocket_asgi.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass, and existing bridge tests pass.
- With `native_router=None`, behaviour is unchanged.

## Notes & Discoveries

- A native target skips the registry-level `ws_security_config`; native routes apply their own `ws_security`.

[^ws-bridge]: repo:src/py/vertebra/server/_asgi/_ws_bridge.py::AsgiWebSocketRegistry
