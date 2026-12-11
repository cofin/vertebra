---
type: Task
id: "native-websocket-routes:ch01:t05"
chapter_id: ch01-native-routes
title: Request seeds and WebSocket providers
description: Let WebSocket handlers receive WebSocket and WebSocketConnectAuthorization by bare annotation through providers registered once on the app registry, reject them on HTTP routes at compile time, let providers depend on them through TypeDependency, and add fallback security providers on WebSocket route registries.
status: draft
state: completed
priority: P1
verification_strategy: tdd
worksheet_format: full
depends_on: ["native-websocket-routes:ch01:t01", "native-websocket-routes:ch01:t03"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/spec.md
  - .agents/bundles/specs/native-websocket-routes/chapters/ch01-native-routes/spec.md
  - src/py/vertebra/server/_args.py
  - src/py/vertebra/framework/_app.py
  - src/py/vertebra/framework/di/_registry.py
  - src/py/vertebra/framework/security/plugin.py
files:
  - src/py/vertebra/server/_args.py
  - src/py/vertebra/framework/_app.py
  - src/py/vertebra/framework/security/plugin.py
  - src/py/tests/unit/server/test_websocket_seeds.py
tests:
  - src/py/tests/unit/server/test_websocket_seeds.py
estimated_loc: 245
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: b6df8b32c
last_verified_at: "2026-12-11T15:00:00Z"
last_verified_commit: 86f7cd8be
verification_evidence: "test_native_websocket_security.py and framework/security 697 passed; ruff, mypy, pyright clean"
sources:
  - id: args
    resource: repo:src/py/vertebra/server/_args.py
    title: "_FRAMEWORK_SEED_TYPES, _match_seed_annotation, _compile_handler_param_plans"
  - id: registry
    resource: repo:src/py/vertebra/framework/di/_registry.py
    title: "_resolve_provider_dependencies and _match_seed_key: provider params match seed providers only"
  - id: app
    resource: repo:src/py/vertebra/framework/_app.py::Vertebra
    title: "App dependency registry and route DI registry binding in add_route"
  - id: security-plugin
    resource: repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin
    title: "Request SecurityContext provider and its request.state cache"
tags: [websocket, di, seeds, security]
---

## Objective & Scope Boundary

Fix the injection gap: a bare `socket: WebSocket` parameter falls through `_match_seed_annotation` and raises `DIRegistrationError` [^args]. Handlers get the connection and the connect-token authorization by bare annotation. Providers get them through `TypeDependency[...]`, because provider parameters match only seed providers [^registry]. The adapter that fills `request.state` is ch01:t07 and ch01:t09.

## Bounded Read Manifest

- `_args.py`: `_FRAMEWORK_SEED_TYPES`, `_match_seed_annotation`, the seed branch of `_compile_handler_param_plans` that emits `kind="di"` when the type is in `route_registry.providers`, and its callers.
- `di/_registry.py`: `_resolve_provider_dependencies`, `_match_seed_key`, `scopes`, `register`.
- `_app.py`: `_build_app_registry`, `extend_dependencies`, the WebSocket branch of `add_route` (ch01:t03), and the route registry merge in `add_route` [^app].
- `security/plugin.py`: the `SecurityContext` provider setup and the `_SECURITY_CONTEXT_STATE_KEY` cache read [^security-plugin].

## Symbol & Signature Contracts

- `_args.py`:
  - Adds `WebSocket` and `WebSocketConnectAuthorization` to `_FRAMEWORK_SEED_TYPES`, so `_match_seed_annotation` recognizes bare and `X | None` annotations.
  - `_compile_handler_param_plans` gains keyword `bound_route: Route | None`. When a parameter matches one of the two types and `bound_route is None or bound_route.method != "WEBSOCKET"`, it raises `DIRegistrationError` saying the type is available only on WebSocket routes. Callers pass the bound route they already hold.
- `_app.py`, `_build_app_registry`, inside the existing `if "request" in registry.scopes:` block next to the request seeds:
  - Registers two non-seed providers once on the app registry: `Provider(_websocket_from_state, key=WebSocket, scope="request")` reading `request.state[WEBSOCKET_STATE_KEY]`, and `Provider(_connect_authorization_from_state, key=WebSocketConnectAuthorization, scope="request")` reading `request.state.get(WEBSOCKET_AUTHORIZATION_STATE_KEY)`.
  - Registering at build time means every route registry merged from the app registry, HTTP included, can freeze an app-level provider that takes `TypeDependency[WebSocket]`. `extend_dependencies` merges from the current registry, so the providers persist.
  - `_websocket_from_state` raises `ImproperConfigurationError` ("WebSocket is available only on WebSocket routes") when the state key is absent, which covers an HTTP handler that reaches the socket through a provider chain.
- `_app.py`, WebSocket branch of `add_route`: raises `ImproperConfigurationError` when `self._dependency_scopes` lacks `"request"`, naming the configured scopes.
- `_app.py`, WebSocket route registries only, merged into the route's dependencies before `merge(...).freeze()`, and only when the app registry's provider for the key is a seed (no `SecurityPlugin`):
  - `SecurityContext`: the cached context from `request.state`, else `SecurityContext()`.
  - `Principal`: the cached context's `principal`, else `Principal.anonymous()`.
  - `AuthorizationSnapshot`: the cached context's `effective_authorization`.
- HTTP route registries gain only the two unused request-scoped providers.

## Edge Cases & Error Semantics

| Case | Result |
| --- | --- |
| `socket: WebSocket` on a WebSocket route | Compiles as `kind="di"` |
| `socket: WebSocket` on an HTTP route | `DIRegistrationError` at compile time, which is worker start or test-client entry |
| Route-level provider `def rooms(socket: TypeDependency[WebSocket]) -> RoomService` | Resolves |
| HTTP handler depends on a provider that takes `TypeDependency[WebSocket]` | Registry freezes; the request fails with `ImproperConfigurationError` from `_websocket_from_state` |
| App-level request-scoped provider with `TypeDependency[WebSocket]` | Resolves for WebSocket handlers |
| Provider with bare `socket: WebSocket` | `MissingProviderError` ("Unmarked parameter 'socket' on provider ... add an explicit Dependency marker") when the registry freezes |
| `auth: WebSocketConnectAuthorization \| None` without `ws_security` | `None` |
| App with `dependency_scopes=("app", "handler")` | `ImproperConfigurationError` at the first WebSocket registration |
| `SecurityPlugin` installed | Its providers stay; the cached context wins |
| No `SecurityPlugin`, `principal: Principal` | Token principal or anonymous |
| HTTP routes without these annotations | Plans unchanged |

Connect-token contexts are built by ch01:t09. With a `SecurityPlugin` plan they pass through its `identity_resolver` and `authorization_resolver`, or its `security_context_provider`, before they are cached.

## Public-Seam Test Blueprint

Compile real handlers with `compile_handler_spec` on a real `Vertebra` app and invoke them with a handshake `Request` whose `state` holds a `WebSocket` built from queue-backed callables.

| Test | Asserts |
| --- | --- |
| `test_bare_websocket_parameter_is_injected` | Handler receives the same `WebSocket` object |
| `test_provider_can_depend_on_websocket` | Route-level provider with `TypeDependency[WebSocket]` sees the socket |
| `test_app_level_provider_can_depend_on_websocket` | App-registered request-scoped provider with `TypeDependency[WebSocket]` sees the socket |
| `test_provider_bare_websocket_parameter_is_rejected` | `MissingProviderError` naming the `socket` parameter |
| `test_connect_authorization_seed_optional_and_present` | `None`, then the stored authorization |
| `test_websocket_seed_on_http_route_raises_at_compile` | `DIRegistrationError` from `compile_handler_spec` names WebSocket routes |
| `test_websocket_route_requires_request_scope` | `ImproperConfigurationError` with custom scopes |
| `test_security_fallbacks_without_plugin` | `SecurityContext`, `Principal`, `AuthorizationSnapshot` from the cache and when empty |
| `test_security_plugin_providers_are_kept` | Plugin `SecurityContext` provider still resolves |
| `test_app_provider_on_websocket_registers_with_http_routes` | An app with an HTTP route and an app-level `TypeDependency[WebSocket]` provider constructs and serves the HTTP route |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/_args.py src/py/vertebra/framework/_app.py src/py/tests/unit/server/test_websocket_seeds.py
uv run --no-sync ruff format --check src/py/vertebra/server/_args.py src/py/vertebra/framework/_app.py src/py/tests/unit/server/test_websocket_seeds.py
uv run --no-sync mypy src/py/vertebra/server/_args.py src/py/vertebra/framework/_app.py
uv run --no-sync pytest src/py/tests/unit/server/test_websocket_seeds.py src/py/tests/unit/framework/test_router_di.py src/py/tests/unit/framework/test_vertebra_di.py src/py/tests/unit/framework/test_websocket_routes.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass, and `test_router_di.py` and `test_vertebra_di.py` pass unchanged.
- `_build_request_seeds` is unchanged, so HTTP requests do no extra work.

## Notes & Discoveries

- `_handler_spec.py` passes `bound_route=ctx.bound_route` to `_compile_handler_param_plans`; it is the only caller. `_app.py` imports `_SECURITY_CONTEXT_STATE_KEY` from `security.plugin`. A `SecurityPlugin` with no authentication source returns an authenticated `SecurityContext` cached on `request.state`, such as a consumed connect token with its restrictions and resolved authorization, and otherwise builds its default context from any DI-provided `Principal`; unauthenticated contexts cached by the plugin's policy guard are not reused, so they never add request headers or override a user `Principal` provider (`b6df8b32c`). `f81b406a6` added the seeds and providers.

[^args]: repo:src/py/vertebra/server/_args.py
[^registry]: repo:src/py/vertebra/framework/di/_registry.py
[^app]: repo:src/py/vertebra/framework/_app.py::Vertebra
[^security-plugin]: repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin
