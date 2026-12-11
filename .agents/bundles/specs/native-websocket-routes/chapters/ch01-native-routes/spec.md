---
type: Spec
flow_id: native-websocket-routes
title: Native WebSocket Routes
description: Register async WebSocket handlers on Vertebra apps, routers, and controllers, inject the connection and connect-token authorization as request seeds, enforce origin, guard, and connect-token checks, and serve the routes ahead of mounts in the worker and the test clients.
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
parent_flow: native-websocket-routes
chapter_id: ch01-native-routes
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: null
plan_revision: 3
plan_commit: fca54f3a7
last_verified_checkpoint: 6a59ad2b7
last_reviewed_commit: 050a41268
generated: { by: flow/0.40.0, at: 2026-12-11T00:00:00Z }
verified: []
sources:
  - id: app
    resource: repo:src/py/vertebra/framework/_app.py::Vertebra
    title: "Route registration, DI binding, plugin notification"
  - id: router
    resource: repo:src/py/vertebra/framework/_router.py::Route
    title: "Route struct, Router, Controller, module-level decorators"
  - id: registry
    resource: repo:src/py/vertebra/framework/di/_registry.py
    title: "Provider dependency resolution and _match_seed_key"
  - id: args
    resource: repo:src/py/vertebra/server/_args.py
    title: "_match_seed_annotation, _build_request_seeds, and the DIRegistrationError fallthrough"
  - id: handler-spec
    resource: repo:src/py/vertebra/server/_handler_spec.py
    title: "Compiled guards, parameter extraction, and DI invoker"
  - id: ws-bridge
    resource: repo:src/py/vertebra/server/_asgi/_ws_bridge.py::AsgiWebSocketRegistry
    title: "Bridge target resolution, security close, queues, and drain"
  - id: worker
    resource: repo:src/py/vertebra/server/worker.py::Worker
    title: "Registry construction, batch fast paths, and startup errors"
  - id: ws-security
    resource: repo:src/py/vertebra/framework/security/websocket.py
    title: "extract_websocket_handshake and WebSocketConnectAuthorization"
  - id: principal
    resource: repo:src/py/vertebra/framework/security/_principal.py::Principal
    title: "Principal.from_jwt and SecurityContext restrictions"
  - id: security-plugin
    resource: repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin
    title: "receive_route plans, route lookup fallback, cached SecurityContext"
  - id: codegen
    resource: repo:src/py/vertebra/build/codegen/_metadata.py::RouteCollector
    title: "_collect_vertebra and _from_websocket_handler"
  - id: test-client
    resource: repo:src/py/vertebra/testing/_client.py
    title: "_prepare_websocket_target and raise_server_exceptions"
  - id: upgrade-intercept
    resource: repo:src/rs/vertebra-http/src/response.rs
    title: "Rust upgrade interceptors that run before the worker bridge"
tags: [websocket, routing, security, di, testing]
---

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

This chapter delivers root requirements R1 to R11 and the native-route half of R14. It ships as the first stacked PR on top of the test-client PR.

### 1.2 Upstream Execution Baseline

| Fact | Evidence |
| --- | --- |
| `add_route` puts every route, `WEBSOCKET` included, into `handler_index`, `_handlers`, and `routes` | `Vertebra.add_route` [^app] |
| Tests and codegen register `Route(method="WEBSOCKET"|"WS")` with message-shaped and sync handlers | `test_codegen_typescript.py`, `test_cli_js.py`, `test_openapi_asyncapi_plugins.py`, `_from_websocket_handler` [^codegen] |
| A bare non-seed class annotation raises `DIRegistrationError` | `_args.py` handler plan compilation [^args] |
| Handler parameters reach non-seed registry providers only through an explicit `Dependency` marker | `_match_seed_annotation` [^args] |
| Provider parameters match only seed providers; a bare non-seed class raises `MissingProviderError` when the registry freezes | `_resolve_provider_dependencies`, `_match_seed_key` [^registry] |
| `WorkerStartupError.phase` is `Literal["import", "lifespan", "rsgi_init"]` | `server/_mounts.py` [^worker] |
| The `SecurityPlugin` `SecurityContext` provider returns a cached context from `request.state` | `SecurityPlugin._make_sync_context_provider` [^security-plugin] |
| `Principal.from_jwt` reads tenant, roles, and capabilities from claims | `Principal.from_jwt` [^principal] |
| Batch fast paths run before the per-request reserved-ID check when a batch holds more than one request | `Worker` batch processing [^worker] |
| Rust claims ingress LiveState prefixes, `/__vertebra/ws/`, and `ws_mounts` paths before forwarding | `try_intercept_upgrade` [^upgrade-intercept] |

### 1.3 Code Analysis & Interface Summary

| Area | Files | Tasks |
| --- | --- | --- |
| Connection object | `framework/_websocket.py` | t01 |
| Route model | `framework/_router.py` | t02 |
| Registration and providers | `framework/_app.py` | t03, t05 |
| Codegen | `build/codegen/_metadata.py` | t03, t04 |
| Request seeds | `server/_args.py` | t05 |
| Router, adapter, origin, connect tokens | `server/_websocket_routes.py`, `framework/security/websocket.py` | t06 to t09 |
| Bridge | `server/_asgi/_ws_bridge.py` | t10 |
| Worker | `server/worker.py`, `server/_mounts.py` | t11, t12 |
| Test client | `testing/_client.py` | t13 |
| AsyncAPI and OpenAPI | `framework/asyncapi.py`, `framework/openapi.py` | t14 |
| Exports | `framework/__init__.py`, `vertebra/__init__.py` | t15 |
| Docs and knowledge | `docs/usage/*.md`, `docs/reference/vertebra.md`, three knowledge chapters | t16 to t18 |
| `SecurityPlugin` app index | `framework/security/plugin.py` | t19 |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- `.agents/bundles/knowledge/domains/framework/routing-and-app.md`.
- `.agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md`.
- `.agents/bundles/knowledge/domains/server/worker-and-protocols.md`.
- `.agents/skills/python-framework/SKILL.md`.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

Root R1 to R11. Public signatures, close semantics, and the origin policy are in root `spec.md` sections 2.2, 2.4, and 2.5.

### 2.2 Internal Contracts

```python
WEBSOCKET_STATE_KEY: Final = "_vertebra_websocket"
WEBSOCKET_AUTHORIZATION_STATE_KEY: Final = "_vertebra_websocket_authorization"


def is_servable_websocket_handler(handler: Callable[..., Any]) -> bool: ...


class WebSocketRouteMatch(msgspec.Struct, frozen=True, gc=False):
    entry: _RouteEntry
    path: str
    raw_path_params: dict[str, str]
    path_params: dict[str, Any]


class WebSocketRouter:
    @classmethod
    def from_app(cls, app: Vertebra) -> "WebSocketRouter": ...
    def match(self, path: str) -> WebSocketRouteMatch | None: ...
    def __bool__(self) -> bool: ...


class WebSocketRouteApp:
    def __init__(self, match: WebSocketRouteMatch) -> None: ...
    async def __call__(self, scope: dict[str, Any], receive: AsgiReceive, send: AsgiSend) -> None: ...
```

- The two state keys live in `framework/_websocket.py` (t01).
- `is_servable_websocket_handler` lives in `framework/_router.py` (t02). It returns true for a coroutine function with a parameter whose annotation, after unwrapping `X | None`, is Vertebra's `WebSocket` class by identity.
- `Vertebra._websocket_handlers` (t03) maps `handler_id("WEBSOCKET", path)` to the stamped registration wrapper. The router compiles that wrapper.
- `WebSocketRouter.from_app` compiles every servable route's wrapper into a `HandlerSpec` and stores it on a `_RouteEntry` with the bound route, its `WebSocketRouteOptions`, the mount `root_path`, the `full_path`, and the security plugin and plan. A match holds that entry, the stripped path, and the raw and converted path params. Construction raises `ImproperConfigurationError` on any conflict or compile error.
- `from_app` attaches the owning app's `SecurityPlugin` and the plan it compiled (`SecurityPlugin._runtime_plan(app, handler_id)`), independent of plugin registration order.
- `WebSocketRouteApp` checks `Origin` against the `Host` header and scope scheme that the ingress has already resolved from trusted proxy headers; the test clients apply the same resolution in process.
- `WebSocketRouteApp` propagates unexpected exceptions. The bridge and the test session decide how to report them.

### 2.3 Caller -> Interface -> Collaborator Map

| Caller | Interface | Collaborator |
| --- | --- | --- |
| `Vertebra.add_route` | WebSocket branch | `_websocket_routes`, `_websocket_handlers`, app registry providers, `receive_route` plugins [^app] [^router] |
| `compile_handler_spec` | `_match_seed_annotation`, `bound_route.method` check | `WebSocket`, `WebSocketConnectAuthorization` providers on the app registry [^handler-spec] |
| `Worker` startup | `WebSocketRouter.from_app(self._app_obj)` | `AsgiWebSocketRegistry(websocket_router=...)` [^ws-bridge] |
| Test client entry | `WebSocketRouter.from_app(app)` | `_prepare_websocket_target` [^test-client] |
| `WebSocketRouteApp` | origin check, `extract_websocket_handshake`, `spec.invoker(request)` | `SecurityPlugin` guard via the cached `SecurityContext` [^ws-security] |

### 2.4 Nested Vertebra Mounts

`from_app` serves routes on the root app and walks live `Vertebra` objects in `app.mounts`, joining prefixes as `collect_realtime_mounts` does. The t11 `Worker`-level probe with a real nested `Vertebra` mount passes: `/api/chat` is served natively with `root_path` `/api`, so nested mounts are supported.

### 2.5 Edge-Case & Failure-Mode Matrix

Root `spec.md` section 2.6 lists every case with its task. Chapter-specific additions:

| Case | Expected behavior | Task |
| --- | --- | --- |
| HTTP route takes `socket: WebSocket` | `DIRegistrationError` naming WebSocket routes, at compile time (worker start or test-client entry) | t05 |
| Provider takes `TypeDependency[WebSocket]`, at route or app level | Resolved from the app registry provider | t05 |
| Provider takes a bare `socket: WebSocket` | `MissingProviderError` when the registry freezes | t05 |
| App `dependency_scopes` without `"request"` | `ImproperConfigurationError` at the first WebSocket registration | t05 |
| HTTP handler reaches `WebSocket` through a provider chain | `ImproperConfigurationError` at request time from the provider |
| No `SecurityPlugin`, handler takes `Principal` or `AuthorizationSnapshot` | Derived from the cached token context, else anonymous | t05 |
| App-level `TypeDependency` and app guard on a WebSocket route | Both apply, because the router compiles the stamped wrapper | t06 |
| Generator dependency on a WebSocket route | Set up before the handler, torn down when the connection ends | t07 |
| `SecurityPlugin` app with a custom `SecurityContext` provider | The plugin provider stays; the cached context still wins | t05 |
| `SecurityPlugin` without an authentication source | Its default provider returns the cached authenticated connect-token context, so restrictions and resolved authorization reach guards | t05, t09 |
| Plugin registered after the WebSocket routes | `RUNTIME_PLAN_OPT_KEY` survives the `opt` rebuild; the router reads the plan from the plugin | t09 |
| Direct `Route(method="WEBSOCKET", websocket=...)` with a servable handler | `ws_security` validated at registration | t03 |
| Native route with `include_in_schema=False` | No AsyncAPI channel; SSE routes and declarations keep theirs | t14 |
| Connect-token context with a `SecurityPlugin` | Runs `identity_resolver` and `authorization_resolver`, or `security_context_provider`, before caching; rejection closes `close_codes.unauthorized` | t09 |
| Connect-token context without a `SecurityPlugin` | Claims-derived principal | t09 |
| Connect token presented at another route | Tokens bind to the full mounted path; mismatch closes `4403` | t09 |
| Connect token with restrictions | `SecurityContext.restrictions` narrows `effective_authorization` | t09 |

### 2.6 Alternatives Considered

| Option | Depth / locality / adapters | Decision |
| --- | --- | --- |
| **New `state` parameter-plan kind or seed hook in `_build_request_seeds`** | A seed hook adds lookups to every HTTP request | Reject the hook |
| Providers on each WebSocket route registry | App-level providers cannot see them | Reject |
| **Seed types plus providers registered once on the app registry, `bound_route.method` check at compile time** | Reuses the `kind="di"` path; route and app providers depend on the connection through `TypeDependency` | Adopt |
| Lazy compile on first connect | Config errors surface mid-traffic | Reject |

### 2.7 Non-Goals / Out-of-Scope

- Root section 2.9 applies.
- `SecurityPlugin` lookup changes. `_route_for_request` falls back to `_routes_by_handler_id`, which `receive_route` fills; t19 only adds WebSocket routes to `_routes_by_app` as a defensive guard.
- CSRF plan changes. Handshakes are `GET`.

### 2.8 Failure Modes / Invariants

- Apps without servable WebSocket routes build no router and pass `websocket_router=None`.
- HTTP routes compile exactly as before; the new seed types affect only annotations that name them.
- The worker never compiles a handler after startup.

## 3. Documentation & OKF Knowledge Plan

[7/7 files documented]

- [x] `docs/usage/routing-and-handlers.md` (t16)
- [x] `docs/usage/testing.md` native-route section (t16)
- [x] `docs/usage/litestar-migration.md` (t16)
- [x] `docs/reference/vertebra.md` (t17)
- [x] `.agents/bundles/knowledge/domains/framework/routing-and-app.md` (t18)
- [x] `.agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md` (t18)
- [x] `.agents/bundles/knowledge/domains/server/worker-and-protocols.md` (t18)

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task |
| --- | --- |
| R1 | `native-websocket-routes:ch01:t02`, `native-websocket-routes:ch01:t03`, `native-websocket-routes:ch01:t15` |
| R2 | `native-websocket-routes:ch01:t02`, `native-websocket-routes:ch01:t03` |
| R3 | `native-websocket-routes:ch01:t01`, `native-websocket-routes:ch01:t05`, `native-websocket-routes:ch01:t06`, `native-websocket-routes:ch01:t07` |
| R4 | `native-websocket-routes:ch01:t08` |
| R5 | `native-websocket-routes:ch01:t05`, `native-websocket-routes:ch01:t09` |
| R6 | `native-websocket-routes:ch01:t03` (plan stored by `receive_route`), `native-websocket-routes:ch01:t09` (end-to-end 401), `native-websocket-routes:ch01:t19` (defensive index) |
| R7 | `native-websocket-routes:ch01:t10`, `native-websocket-routes:ch01:t11`, `native-websocket-routes:ch01:t13` |
| R8 | `native-websocket-routes:ch01:t02`, `native-websocket-routes:ch01:t06` |
| R9 | `native-websocket-routes:ch01:t10`, `native-websocket-routes:ch01:t11`, `native-websocket-routes:ch01:t12` |
| R10 | `native-websocket-routes:ch01:t13` |
| R11 | `native-websocket-routes:ch01:t03`, `native-websocket-routes:ch01:t04`, `native-websocket-routes:ch01:t14` |
| R14 | `native-websocket-routes:ch01:t16`, `native-websocket-routes:ch01:t17`, `native-websocket-routes:ch01:t18` |

## 5. Implementation Plan

Order: t01, t02, t03, then t04, t05, t14, t15, and t19 are independent. t06 to t11 follow t05 in sequence. t12 and t13 follow t11. Docs run last: t16 after t11, t13, t14, and t15; t17 after t15; t18 after t12 and t16.

- [x] [43c1aa8f] native-websocket-routes:ch01:t01 — `WebSocket` connection object (tasks/t01-websocket-connection.md)
- [x] [8e450b4a] native-websocket-routes:ch01:t02 — Route model and module-level decorator (tasks/t02-route-model.md)
- [x] [15b488da] native-websocket-routes:ch01:t03 — App registration and plugin notification (tasks/t03-app-registration.md)
- [x] [b715b893] native-websocket-routes:ch01:t04 — Codegen collects WebSocket routes (tasks/t04-codegen-collector.md)
- [x] [b6df8b32] native-websocket-routes:ch01:t05 — Request seeds and WebSocket providers (tasks/t05-request-seeds.md)
- [x] [c8161173] native-websocket-routes:ch01:t06 — Native router with eager compilation (tasks/t06-native-router.md)
- [x] [c8161173] native-websocket-routes:ch01:t07 — Native adapter and close mapping (tasks/t07-native-adapter.md)
- [x] [a78a02da] native-websocket-routes:ch01:t08 — Origin policy (tasks/t08-origin-policy.md)
- [x] [8589acb8] native-websocket-routes:ch01:t09 — Connect tokens and SecurityPlugin handshakes (tasks/t09-connect-tokens.md)
- [x] [cee55c29] native-websocket-routes:ch01:t10 — Bridge resolves native routes first (tasks/t10-bridge-native-first.md)
- [x] [e19c9598] native-websocket-routes:ch01:t11 — Worker builds the router at startup (tasks/t11-worker-startup.md)
- [x] [004043d0] native-websocket-routes:ch01:t12 — Reserved operations bypass batch fast paths (tasks/t12-reserved-batch-filter.md)
- [x] [6a59ad2b] native-websocket-routes:ch01:t13 — Test client reaches native routes (tasks/t13-test-client-native.md)
- [x] [86f7cd8b] native-websocket-routes:ch01:t14 — AsyncAPI channels and OpenAPI exclusion (tasks/t14-asyncapi-openapi.md)
- [x] [346fab62] native-websocket-routes:ch01:t15 — Public exports (tasks/t15-public-exports.md)
- [x] [a78a02da] native-websocket-routes:ch01:t16 — Usage docs for native routes (tasks/t16-usage-docs.md)
- [x] [5f60d582] native-websocket-routes:ch01:t17 — Reference docs (tasks/t17-reference-docs.md)
- [x] [ff02dbd7] native-websocket-routes:ch01:t18 — Runtime knowledge chapters (tasks/t18-runtime-knowledge.md)
- [x] [5d35d839] native-websocket-routes:ch01:t19 — SecurityPlugin index includes WebSocket routes (tasks/t19-security-index-guard.md)

**Chapter Recovery Checkpoint** (`< 60s`, Python only):

```bash
uv run --no-sync ruff check src/py/vertebra/framework/_websocket.py src/py/vertebra/framework/_router.py src/py/vertebra/framework/_app.py src/py/vertebra/server/_args.py src/py/vertebra/server/_websocket_routes.py src/py/vertebra/server/_asgi/_ws_bridge.py src/py/vertebra/server/worker.py src/py/vertebra/server/_mounts.py src/py/vertebra/build/codegen/_metadata.py src/py/vertebra/testing/_client.py src/py/vertebra/framework/security/plugin.py
uv run --no-sync mypy src/py/vertebra/framework/_websocket.py src/py/vertebra/server/_websocket_routes.py src/py/vertebra/server/_args.py src/py/vertebra/server/_mounts.py
uv run --no-sync pytest src/py/tests/unit/framework/test_websocket_connection.py src/py/tests/unit/framework/test_websocket_route_model.py src/py/tests/unit/framework/test_websocket_routes.py src/py/tests/unit/server/test_websocket_seeds.py src/py/tests/unit/server/test_websocket_router.py src/py/tests/unit/server/test_websocket_route_app.py src/py/tests/unit/server/test_websocket_route_origin.py src/py/tests/unit/server/test_websocket_route_security.py src/py/tests/unit/server/test_websocket_asgi.py src/py/tests/unit/server/test_worker_websocket_routes.py src/py/tests/unit/server/test_worker.py src/py/tests/unit/testing/test_client_websocket_routes.py src/py/tests/unit/build/codegen/test_codegen_typescript.py src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- State: completed. All 19 tasks are done; the recovery checkpoint passes (ruff, mypy, pyright clean; 245 passed, 1 skipped).
- Nested `Vertebra` mounts are supported: the worker probe serves `/api/chat` natively with `root_path` `/api`.
- Remaining: independent review, then ch02.

[^app]: repo:src/py/vertebra/framework/_app.py::Vertebra
[^router]: repo:src/py/vertebra/framework/_router.py::Route
[^registry]: repo:src/py/vertebra/framework/di/_registry.py
[^args]: repo:src/py/vertebra/server/_args.py
[^handler-spec]: repo:src/py/vertebra/server/_handler_spec.py
[^ws-bridge]: repo:src/py/vertebra/server/_asgi/_ws_bridge.py::AsgiWebSocketRegistry
[^worker]: repo:src/py/vertebra/server/worker.py::Worker
[^ws-security]: repo:src/py/vertebra/framework/security/websocket.py
[^principal]: repo:src/py/vertebra/framework/security/_principal.py::Principal
[^security-plugin]: repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin
[^codegen]: repo:src/py/vertebra/build/codegen/_metadata.py::RouteCollector
[^test-client]: repo:src/py/vertebra/testing/_client.py
[^upgrade-intercept]: repo:src/rs/vertebra-http/src/response.rs
