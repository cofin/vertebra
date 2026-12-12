---
type: Task
id: "native-websocket-routes:ch01:t07"
chapter_id: ch01-native-routes
title: Native adapter and close mapping
description: Add WebSocketRouteApp, an ASGI WebSocket callable that builds the handshake Request, stores the WebSocket in request.state, runs the precompiled invoker with guards and DI, and maps outcomes to HTTP denials or close codes.
status: draft
state: completed
priority: P1
verification_strategy: tdd
worksheet_format: full
depends_on: ["native-websocket-routes:ch01:t06"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/spec.md
  - src/py/vertebra/server/_websocket_routes.py
  - src/py/vertebra/server/_rsgi/_websocket.py
  - src/py/vertebra/framework/_websocket.py
  - src/py/vertebra/server/_handler_spec.py
files:
  - src/py/vertebra/server/_websocket_routes.py
  - src/py/tests/unit/server/test_websocket_route_app.py
tests:
  - src/py/tests/unit/server/test_websocket_route_app.py
estimated_loc: 230
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: c81611738
last_verified_at: "2026-12-11T12:30:00Z"
last_verified_commit: ff02dbd79
verification_evidence: "native WebSocket app and router suites 26 passed; ruff, mypy clean"
sources:
  - id: rsgi-ws
    resource: repo:src/py/vertebra/server/_rsgi/_websocket.py::RsgiWebSocketApp
    title: "ASGI WebSocket adapter pattern"
  - id: handler-spec
    resource: repo:src/py/vertebra/server/_handler_spec.py::HandlerSpec
    title: "Invoker, guards, and generator dependency teardown"
tags: [websocket, server, adapter]
---

## Objective & Scope Boundary

Add `WebSocketRouteApp` (chapter section 2.2) in the RSGI adapter pattern [^rsgi-ws]. Origin checks are t08 and connect tokens are t09; this task leaves a hook point before the invoker for both.

## Bounded Read Manifest

- `_websocket_routes.py`: router and match (t06).
- `_rsgi/_websocket.py`: `RsgiWebSocketApp.__call__` connect, abort, and finish handling.
- `framework/_websocket.py`: `WebSocket`, `WEBSOCKET_STATE_KEY`.
- `_handler_spec.py`: `HandlerSpec.invoker`, `is_async` [^handler-spec].

## Symbol & Signature Contracts

`__call__(scope, receive, send)` steps:

1. Read `websocket.connect`; any other first message returns without sending.
2. Build the handshake `Request.from_parts("GET", path_with_query, headers=scope["headers"], handler_id=handler_id("WEBSOCKET", route.path), tls=scope["scheme"] == "wss", path_params=raw_path_params, client=scope["client"])`.
3. Run `_admit(scope, send, request)`, an empty hook here; t08 and t09 fill it. A false return ends the call.
4. Build `WebSocket` with the match's converted `path_params`, `subprotocol_preference=entry.options.subprotocols`, `connect_token_parameter` from `entry.options.ws_security.connect_token_query_parameter` when `ws_security` is set (default `"connect_token"`), and the route's `type_encoders`. Store it in `request.state[WEBSOCKET_STATE_KEY]`.
5. Await or call `match.entry.spec.invoker(request)`. Guards and DI run inside it. Generator dependencies tear down when the invoker returns, which is when the connection ends.
6. Map outcomes with root `spec.md` section 2.4 through one private `_deny(scope, send, status, headers, close_code)` helper.

- Unexpected exceptions propagate unchanged. Route-level `exception_handlers` never run.
- All sessions run on the loop that calls `__call__`; the worker always uses the primary loop.

## Edge Cases & Error Semantics

| Case | Result |
| --- | --- |
| Guard raises `NotAuthorizedException` before accept | HTTP 401 with challenge headers and `cache-control: no-store` |
| Same without `websocket.http.response` | close `4401` |
| Handler returns without accepting | HTTP 403 |
| Handler returns after accept | close `1000` |
| `WebSocketException(4000, "bye")` after accept | close `4000`, `"bye"` |
| `HTTPException(400)` after accept | close `1008` |
| `RuntimeError` before accept | Raised from `__call__` |
| Generator dependency | Teardown runs after the handler returns or raises |

## Public-Seam Test Blueprint

Drive `WebSocketRouteApp` with queue-backed ASGI callables and real apps and routers.

| Test | Asserts |
| --- | --- |
| `test_handler_gets_socket_path_param_and_dependency` | Echo of `room_id` and a `TypeDependency` value |
| `test_guard_denial_maps_to_http_status` | 403 start event, `cache-control: no-store` |
| `test_guard_denial_without_extension_closes` | Parametrized 401 -> 4401, 403 -> 4403, 422 -> 1008, 503 -> 1011 |
| `test_return_without_accept_rejects_403` | HTTP 403 |
| `test_return_after_accept_closes_1000` | Close 1000 |
| `test_exceptions_after_accept_map_close_codes` | `WebSocketException` code and reason; `HTTPException` 1008 |
| `test_unexpected_exception_propagates` | Exception raised from `__call__` |
| `test_generator_dependency_spans_connection` | Teardown marker set only after the client disconnects |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/_websocket_routes.py src/py/tests/unit/server/test_websocket_route_app.py
uv run --no-sync ruff format --check src/py/vertebra/server/_websocket_routes.py src/py/tests/unit/server/test_websocket_route_app.py
uv run --no-sync mypy src/py/vertebra/server/_websocket_routes.py
uv run --no-sync pytest src/py/tests/unit/server/test_websocket_route_app.py src/py/tests/unit/server/test_websocket_router.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass.
- The module imports nothing from `worker.py` or `testing`.

## Notes & Discoveries

- The task's implementation landed in `6c258fc9f`; `c81611738` moves it to `server/_websocket_routes.py` and the renamed test file, so `commit` names the rename that holds the declared paths.

- The `AsgiWebSocketPeer` queue-backed ASGI double lives in the shared `tests/unit/server/_server_doubles.py`.

[^rsgi-ws]: repo:src/py/vertebra/server/_rsgi/_websocket.py::RsgiWebSocketApp
[^handler-spec]: repo:src/py/vertebra/server/_handler_spec.py::HandlerSpec
