---
type: Task
id: "native-websocket-routes:ch01:t04"
chapter_id: ch01-native-routes
title: Codegen collects WebSocket routes
description: Make RouteCollector honour WebSocketRouteOptions receives and sends for WebSocket routes, keep the message-shaped handler convention as the fallback, and keep the connection, seeds, and DI markers out of route params.
status: draft
state: completed
priority: P2
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-websocket-routes:ch01:t03"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/spec.md
  - src/py/vertebra/build/codegen/_metadata.py
  - src/py/tests/unit/build/codegen/test_codegen_typescript.py
files:
  - src/py/vertebra/build/codegen/_metadata.py
  - src/py/tests/unit/build/codegen/test_codegen_typescript.py
tests:
  - src/py/tests/unit/build/codegen/test_codegen_typescript.py
estimated_loc: 110
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: b715b8934
last_verified_at: "2026-12-11T12:30:00Z"
last_verified_commit: ff02dbd79
verification_evidence: "codegen TypeScript, suite, Inertia/AsyncAPI, cli_js suites 67 passed, 2 skipped; ruff, mypy clean"
sources:
  - id: codegen
    resource: repo:src/py/vertebra/build/codegen/_metadata.py::RouteCollector
    title: "_from_route, _from_websocket_handler, seed and marker exclusion"
tags: [codegen, websocket, typescript]
---

## Objective & Scope Boundary

Meet the codegen half of R11 [^codegen]. The TypeScript emitter (`_typescript.py`) stays unchanged; it already emits `websocketRoutes` from `protocol="websocket"` metadata.

## Bounded Read Manifest

- `_metadata.py`: `_from_route` (WS branch and seed exclusion), `_from_websocket_handler`, `_is_seed_type`, `inspect_callable_bindings` usage.
- `test_codegen_typescript.py`: `test_websocket_route_extraction_and_ws_url_codegen` and its helpers.

## Contracts & Edge Cases

- `_from_route` passes `route.websocket`, the DI registry, and DI plugins to `_from_websocket_handler`.
- `_from_websocket_handler`:
  - Excludes parameters annotated `WebSocket` or `WebSocketConnectAuthorization`, seed types, and bindings with a DI marker, using the same `inspect_callable_bindings` check `_from_route` uses.
  - With `options.receives` set, uses its type node as `receive_schema` and skips the `data`/`payload`/`message` inference.
  - With `options.sends` set, uses its type node as `send_schema` and ignores the return type.
  - With neither set, keeps the existing message-shaped convention unchanged.
- A servable handler returns `None`; with no `sends`, `send_schema` stays `None`.

## Test Matrix

| Test | Asserts |
| --- | --- |
| `test_websocket_routes_route_uses_receives_and_sends` | `receive_schema` and `send_schema` match the option types |
| `test_websocket_routes_route_excludes_socket_and_dependencies` | `params` holds only `room_id` for `(socket: WebSocket, room_id: int, rooms: TypeDependency[RoomService])` |
| `test_message_shaped_websocket_route_keeps_inference` | Existing `data` and return-type inference unchanged |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/build/codegen/_metadata.py src/py/tests/unit/build/codegen/test_codegen_typescript.py
uv run --no-sync ruff format --check src/py/vertebra/build/codegen/_metadata.py src/py/tests/unit/build/codegen/test_codegen_typescript.py
uv run --no-sync mypy src/py/vertebra/build/codegen/_metadata.py
uv run --no-sync pytest src/py/tests/unit/build/codegen/test_codegen_typescript.py src/py/tests/unit/build/codegen/test_codegen_suite.py src/py/tests/unit/build/codegen/test_codegen_inertia_and_asyncapi.py src/py/tests/unit/cli/test_cli_js.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass, and every existing codegen and `vtb js` test passes unchanged.

[^codegen]: repo:src/py/vertebra/build/codegen/_metadata.py::RouteCollector
