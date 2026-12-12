# Planner Notes: ch01-native-routes

## Files Written

- `spec.md` (root)
- `chapters/index.md`
- `chapters/ch01-native-routes/spec.md`
- `chapters/ch01-native-routes/tasks/t01-websocket-connection.md`
- `chapters/ch01-native-routes/tasks/t02-route-model.md`
- `chapters/ch01-native-routes/tasks/t03-app-registration.md`
- `chapters/ch01-native-routes/tasks/t04-codegen-collector.md`
- `chapters/ch01-native-routes/tasks/t05-request-seeds.md`
- `chapters/ch01-native-routes/tasks/t06-native-router.md`
- `chapters/ch01-native-routes/tasks/t07-native-adapter.md`
- `chapters/ch01-native-routes/tasks/t08-origin-policy.md`
- `chapters/ch01-native-routes/tasks/t09-connect-tokens.md`
- `chapters/ch01-native-routes/tasks/t10-bridge-native-first.md`
- `chapters/ch01-native-routes/tasks/t11-worker-startup.md`
- `chapters/ch01-native-routes/tasks/t12-reserved-batch-filter.md`
- `chapters/ch01-native-routes/tasks/t13-test-client-native.md`
- `chapters/ch01-native-routes/tasks/t14-asyncapi-openapi.md`
- `chapters/ch01-native-routes/tasks/t15-public-exports.md`
- `chapters/ch01-native-routes/tasks/t16-usage-docs.md`
- `chapters/ch01-native-routes/tasks/t17-reference-docs.md`
- `chapters/ch01-native-routes/tasks/t18-runtime-knowledge.md`
- `chapters/ch01-native-routes/tasks/t19-security-index-guard.md`

## Task Summaries

- `native-websocket-routes:ch01:t01`: `WebSocket` over ASGI receive and send, state keys, filtering of both connect-token subprotocol forms. About 235 LOC.
- `native-websocket-routes:ch01:t02`: `WebSocketRouteOptions`, `Route.websocket` defaults, `WS` normalization, module-level `websocket`, identity-based servable-handler check with `X | None` unwrapping, option validation. About 200 LOC.
- `native-websocket-routes:ch01:t03`: `websocket_routes` and stamped `_websocket_handlers` outside HTTP indexes, `Vertebra.websocket`, `receive_route` notification, codegen iteration over both lists. About 235 LOC.
- `native-websocket-routes:ch01:t04`: Codegen honours `receives`/`sends` and drops the connection, seeds, and DI markers from params. About 110 LOC.
- `native-websocket-routes:ch01:t05`: Seed types, app-registry providers, compile-time `bound_route.method` check, request-scope check, fallback `SecurityContext`/`Principal`/`AuthorizationSnapshot`. About 245 LOC.
- `native-websocket-routes:ch01:t06`: `WebSocketRouter` compiling stamped wrappers eagerly, with conflict checks. About 205 LOC.
- `native-websocket-routes:ch01:t07`: `WebSocketRouteApp` and close mapping. About 230 LOC.
- `native-websocket-routes:ch01:t08`: Origin policy with default-port normalization against the proxy-resolved host and scheme. About 175 LOC.
- `native-websocket-routes:ch01:t09`: Connect tokens bound to the full mounted path, accept-then-close failures, `from_jwt` principal re-resolved through the `SecurityPlugin` identity hooks, restrictions, fingerprint, `SecurityPlugin` 401 test. About 300 LOC.
- `native-websocket-routes:ch01:t10`: Bridge resolves native routes before mounts and the WSGI block, and drains native sessions. About 110 LOC.
- `native-websocket-routes:ch01:t11`: Worker builds the router after lifespans, `websocket` startup phase with lifespan unwind, nested probe. About 170 LOC.
- `native-websocket-routes:ch01:t12`: Pin that reserved operations arrive as one-request batches and bypass the single-root fast paths. About 45 LOC.
- `native-websocket-routes:ch01:t13`: Test client router at entry, match before mounts. About 190 LOC.
- `native-websocket-routes:ch01:t14`: AsyncAPI options and OpenAPI exclusion. About 110 LOC.
- `native-websocket-routes:ch01:t15`: Lazy exports. About 40 LOC.
- `native-websocket-routes:ch01:t16`: Routing, testing, and migration guides. About 210 LOC.
- `native-websocket-routes:ch01:t17`: Reference entries with import check. About 25 LOC.
- `native-websocket-routes:ch01:t18`: Three knowledge chapters. About 60 LOC.
- `native-websocket-routes:ch01:t19`: Defensive `_routes_by_app` entry for WebSocket routes. About 30 LOC.

## Root Spec Issues

- `_route_for_request` reads `getattr(request, "app", None)` first and returns the `_routes_by_app` lookup without fallback when an app is present. Native `Request` has no `app` attribute, so every request uses `_routes_by_handler_id`. t19 keeps WebSocket plans reachable if that changes.
- Planning confirmed that `dispatch_ws_op` sends every WebSocket and realtime operation as a one-request batch on the bridge, direct, and SHM backends, and the worker transport keeps one slot or submission per batch; t12 pins that the single-op route bypasses the fast paths.
- Existing tests register sync and message-shaped `Route(method="WEBSOCKET"|"WS")` handlers. The servable-handler rule keeps them as declarations, so they neither raise nor take over a covering mount.
- A probe at the plan commit confirmed that a provider with a bare non-seed class parameter raises `MissingProviderError` when the registry freezes. t05 pins that error for `WebSocket`.
- `supervisor/_worker.py::_build_app_asgi_adapter` returns for non-HTTP scopes, so `VERTEBRA_NATIVE=0` never served WebSocket routes.

## Open Questions

- The nested `Vertebra` probe in t11 passes, so nested mounts are supported (chapter section 2.4).
