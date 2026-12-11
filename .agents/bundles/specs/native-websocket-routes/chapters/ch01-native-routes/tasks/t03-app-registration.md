---
type: Task
id: "native-websocket-routes:ch01:t03"
chapter_id: ch01-native-routes
title: App registration and plugin notification
description: Store WEBSOCKET routes in Vertebra.websocket_routes outside the HTTP indexes, add Vertebra.websocket, keep DI binding, name collision checks, and receive_route plugin notification so SecurityPlugin stores a plan per WebSocket route.
status: draft
state: completed
priority: P1
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-websocket-routes:ch01:t02"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/spec.md
  - src/py/vertebra/framework/_app.py
  - src/py/vertebra/framework/_router.py
  - src/py/vertebra/framework/security/plugin.py
  - src/py/vertebra/build/codegen/_metadata.py
files:
  - src/py/vertebra/framework/_app.py
  - src/py/vertebra/build/codegen/_metadata.py
  - src/py/tests/unit/framework/test_websocket_routes.py
tests:
  - src/py/tests/unit/framework/test_websocket_routes.py
estimated_loc: 235
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: 15b488daa
last_verified_at: "2026-12-11T15:00:00Z"
last_verified_commit: 86f7cd8be
verification_evidence: "test_websocket_routes.py, test_websocket_route_model.py, test_app.py 162 passed; ruff, mypy clean"
sources:
  - id: app
    resource: repo:src/py/vertebra/framework/_app.py::Vertebra
    title: "add_route, route, get, _route, routes, name index"
  - id: security-plugin
    resource: repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin
    title: "receive_route stores plans by handler ID"
  - id: codegen
    resource: repo:src/py/vertebra/build/codegen/_metadata.py::RouteCollector
    title: "_collect_vertebra route iteration"
tags: [websocket, routing, framework, plugins]
---

## Objective & Scope Boundary

Meet R1, R2, and the registration half of R6 [^app]. Nothing dispatches yet. The seed providers are ch01:t05.

## Bounded Read Manifest

- `build/codegen/_metadata.py`: `RouteCollector._collect_vertebra`.
- `_app.py`: `__slots__`, `add_route`, `route`, `get`, `_route`, `routes`, `_routes_by_name`, `_check_route_name_collisions`, `register`, `mount` welcome-route removal.
- `_router.py`: `Route.websocket`, `validate_websocket_options`, `is_servable_websocket_handler` (t02).
- `security/plugin.py`: `receive_route`, `_routes_by_handler_id`, `_route_for_request` [^security-plugin].

## Contracts & Edge Cases

- `Vertebra.websocket(path, **kwargs)` mirrors module-level `websocket` (t02) and calls `add_route`.
- `add_route` branches on `route.method == "WEBSOCKET"`:
  - Keeps layer merging, DI registry binding, scope validation, the name index, and `receive_route` plugin calls.
  - Skips `_handler_index`, `_handlers`, `_route_layers`, `_routes`, and welcome-route removal.
  - Appends to `_websocket_routes`.
  - Stores the stamped `_wrap_registered_handler` wrapper, the same object HTTP routes keep in `_handlers`, in a new `_websocket_handlers: dict[int, Callable[..., Any]]` slot keyed by `handler_id("WEBSOCKET", path)`. ch01:t06 compiles that wrapper, never `route.handler`.
  - Rejects a duplicate WebSocket path on one app with `ImproperConfigurationError`.
  - Runs `validate_websocket_options` when the route carries `WebSocketRouteOptions` and its handler is servable, so a directly constructed `Route(method="WEBSOCKET", websocket=...)` gets the same `ws_security` checks as the decorators.
- `websocket_routes` returns `tuple[Route, ...]`. `websocket_handlers` returns a read-only `MappingProxyType` over `_websocket_handlers`.
- Name collisions with any HTTP or WebSocket route raise `RouteNameCollisionError`; `route_reverse` resolves WebSocket names.
- `SecurityPlugin.receive_route` sees each WebSocket route and stores its plan under `handler_id("WEBSOCKET", path)`. No `SecurityPlugin` edit.
- Routes from `Router`, `Controller`, and `route_handlers=[...]` take the same branch.
- WebSocket routes leave `app.routes`, with three visible effects that the changelog names:
  - The welcome page no longer lists them.
  - `TestRouter` answers 404 instead of 405 for an HTTP request to a WebSocket-only path.
  - `supervisor/_worker.py::_build_app_asgi_adapter` (`VERTEBRA_NATIVE=0`) builds its map from `app.routes`, so its unreachable `("WEBSOCKET", path)` entries disappear with no edit. It returns early for non-HTTP scopes, so native WebSocket routes are not served in that mode.
- `RouteCollector._collect_vertebra` iterates `(*app.routes, *app.websocket_routes)` so codegen keeps listing WebSocket routes after they leave `routes` [^codegen]. The existing message-shaped convention in `_from_websocket_handler` stays unchanged here; t04 adds `receives`/`sends`.
- Codegen and AsyncAPI tests register `Route(method="WEBSOCKET"|"WS")` directly and stay green.

## Test Matrix

| Test | Asserts |
| `test_direct_servable_route_validates_ws_security` | Direct servable route with `refresh_interval` or without a token store raises `ImproperConfigurationError`; a declaration with the same options registers |
| --- | --- |
| `test_app_websocket_registers_outside_http_indexes` | In `websocket_routes`; absent from `handler_index`, `routes`, `_handlers` |
| `test_legacy_route_constructor_lands_in_websocket_routes` | `Route(method="WS", handler=sync_fn)` stored with default options |
| `test_router_controller_and_route_handlers_join_app` | All three paths store WebSocket routes |
| `test_websocket_route_reaches_receive_route_plugins` | A `ReceiveRoutePlugin` sees method `WEBSOCKET` |
| `test_security_plugin_stores_plan_for_websocket_route` | `plugin._plan_for_request` on a handshake `Request` with the WebSocket handler ID returns a plan |
| `test_duplicate_websocket_path_rejected` | `ImproperConfigurationError` |
| `test_websocket_route_name_collides_with_http_name` | `RouteNameCollisionError` |
| `test_route_reverse_resolves_websocket_route` | `app.route_reverse("room", room_id=3) == "/rooms/3"` |
| `test_websocket_handler_wrapper_is_stored` | `app.websocket_handlers[handler_id("WEBSOCKET", "/rooms/{room_id:int}")]` carries `__vertebra_bound_route__`; the mapping rejects assignment |
| `test_codegen_still_lists_websocket_routes` | `RouteCollector().collect(app)` returns the WebSocket route with protocol `websocket` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/_app.py src/py/vertebra/build/codegen/_metadata.py src/py/tests/unit/framework/test_websocket_routes.py
uv run --no-sync ruff format --check src/py/vertebra/framework/_app.py src/py/vertebra/build/codegen/_metadata.py src/py/tests/unit/framework/test_websocket_routes.py
uv run --no-sync mypy src/py/vertebra/framework/_app.py src/py/vertebra/build/codegen/_metadata.py
uv run --no-sync pytest src/py/tests/unit/framework/test_websocket_routes.py src/py/tests/unit/framework/test_app.py src/py/tests/unit/build/codegen/test_codegen_typescript.py src/py/tests/unit/cli/test_cli_js.py src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass, and `test_app.py` passes.
- `handler_index` is unchanged for apps without `WEBSOCKET` routes.

## Notes & Discoveries

- WebSocket route layers stay in `_route_layers`, and `_refresh_bound_route_metadata` and `_register_plugin` replay cover `websocket_routes`, so application guards and plugins registered after construction reach WebSocket routes.
- `add_route` validates `ws_security` for directly constructed servable routes (`15b488daa`); declarations stay unvalidated because they are never served. `ad3c6e2ee` added the registration branch.

[^app]: repo:src/py/vertebra/framework/_app.py::Vertebra
[^security-plugin]: repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin
[^codegen]: repo:src/py/vertebra/build/codegen/_metadata.py::RouteCollector
