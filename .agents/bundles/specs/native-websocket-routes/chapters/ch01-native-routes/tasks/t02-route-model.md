---
type: Task
id: "native-websocket-routes:ch01:t02"
chapter_id: ch01-native-routes
title: Route model and module-level decorator
description: Add WebSocketRouteOptions and Route.websocket, default the options for WEBSOCKET and WS routes, normalize WS, add the module-level websocket decorator, and validate decorator-registered handlers and options.
status: draft
state: completed
priority: P1
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-websocket-routes:ch01:t01"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/spec.md
  - src/py/vertebra/framework/_router.py
  - src/py/vertebra/framework/security/websocket.py
  - src/py/vertebra/framework/_websocket.py
files:
  - src/py/vertebra/framework/_router.py
  - src/py/tests/unit/framework/test_websocket_route_model.py
tests:
  - src/py/tests/unit/framework/test_websocket_route_model.py
estimated_loc: 200
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: 8e450b4ae
last_verified_at: "2026-12-11T12:30:00Z"
last_verified_commit: ff02dbd79
verification_evidence: "test_websocket_route_model.py with test_openapi_asyncapi_plugins.py 47 passed; ruff, mypy clean"
sources:
  - id: router
    resource: repo:src/py/vertebra/framework/_router.py::Route
    title: "Route struct, __post_init__, route() and get() decorators"
  - id: ws-security
    resource: repo:src/py/vertebra/framework/security/websocket.py::WebSocketSecurityConfig
    title: "connect_token_store, refresh_interval, snapshot_refresher"
tags: [websocket, routing, framework]
---

## Objective & Scope Boundary

Change the route model only [^router]. `Vertebra` storage is t03. Existing `Route(method="WEBSOCKET"|"WS")` callers keep working without options.

## Bounded Read Manifest

- `_router.py`: `Route` and `__post_init__`, `route()`, `get()`, `_compile_path_template`, `Router.register`, `Controller.get_routes`.
- `security/websocket.py`: `WebSocketSecurityConfig` fields [^ws-security].
- `framework/_websocket.py`: `WebSocket` (t01).

## Contracts & Edge Cases

- Add `WEBSOCKET_METHOD: Final = "WEBSOCKET"` and `WebSocketRouteOptions` (root section 2.2).
- Add `websocket: WebSocketRouteOptions | None = None` to `Route`. `__post_init__`:
  - Normalizes method `WS` (any case) to `WEBSOCKET`.
  - Sets `WebSocketRouteOptions()` when the method is `WEBSOCKET` and `websocket` is `None`.
  - Raises `ValueError` when `websocket` is set on a non-`WEBSOCKET` method.
- Add `is_servable_websocket_handler(handler)` (chapter section 2.2):
  - Unwraps `functools.partial` and bound methods, and resolves annotations with `inspect.signature(handler, eval_str=True)`. A resolution error means not servable.
  - Unwraps `X | None` and `Optional[X]` with `vertebra.framework.di._core.unwrap_optional_type`, the helper the DI registry's seed matching uses, so the framework layer imports nothing from `server`.
  - Compares the unwrapped annotation by identity with `vertebra.framework._websocket.WebSocket`, so Starlette and Litestar `WebSocket` annotations stay declarations.
- Import `WebSocketSecurityConfig` only under `TYPE_CHECKING`.
- Add `validate_websocket_options(options)`:
  - `ws_security` with `refresh_interval` or `snapshot_refresher` raises `ImproperConfigurationError` naming the field.
  - `ws_security` with `connect_token_store=None` raises `ImproperConfigurationError`.
- Module-level `websocket(path, **kwargs)`:
  - Takes the root section 2.2 keywords and builds one `Route` with `WebSocketRouteOptions`.
  - Appends it to `__vertebra_routes__` like `route()`.
  - Raises `TypeError` unless `is_servable_websocket_handler(handler)`.
  - Calls `validate_websocket_options`.
- `Route.__post_init__` rejects a `WEBSOCKET` path under `/__vertebra/ws/` with `ValueError`, for the decorator and direct construction alike. A `Route(...)` built directly runs only that path check, so sync and message-shaped handlers stay valid declarations.
- `Router.register` and `Controller.get_routes` pass WebSocket routes through with joined prefixes and merged guards and DI.

## Test Matrix

| Test | Asserts |
| --- | --- |
| `test_ws_method_normalizes_and_gets_default_options` | `Route(method="ws", ...)` has method `WEBSOCKET` and default options |
| `test_options_on_http_method_raise` | `ValueError` |
| `test_module_websocket_decorator_builds_route` | Options carry subprotocols, origins, receives, sends |
| `test_decorator_rejects_unservable_handlers` | Parametrized: sync handler, async handler without `WebSocket` |
| `test_option_validation_rejections` | Parametrized: reserved prefix, `refresh_interval`, `snapshot_refresher`, missing store |
| `test_direct_route_keeps_sync_declaration` | `Route(method="WS", handler=sync_fn)` is accepted |
| `test_servable_handler_detection` | Async with `WebSocket` and `WebSocket \| None` true; partial and bound method unwrap; a Starlette `WebSocket` annotation false |
| `test_router_and_controller_carry_websocket_routes` | Prefix joined; guards merged |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/_router.py src/py/tests/unit/framework/test_websocket_route_model.py
uv run --no-sync ruff format --check src/py/vertebra/framework/_router.py src/py/tests/unit/framework/test_websocket_route_model.py
uv run --no-sync mypy src/py/vertebra/framework/_router.py
uv run --no-sync pytest src/py/tests/unit/framework/test_websocket_route_model.py src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass, and the AsyncAPI realtime-route tests still pass.
- No behaviour change for routes with HTTP methods.

[^router]: repo:src/py/vertebra/framework/_router.py::Route
[^ws-security]: repo:src/py/vertebra/framework/security/websocket.py::WebSocketSecurityConfig
