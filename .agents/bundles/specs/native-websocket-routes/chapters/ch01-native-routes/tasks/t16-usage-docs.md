---
type: Task
id: "native-websocket-routes:ch01:t16"
chapter_id: ch01-native-routes
title: Usage docs for native routes
description: Document native WebSocket routes in the routing guide, cover native routes in the testing guide, and add a Litestar migration note, with every snippet run as a test.
status: draft
state: completed
priority: P2
verification_strategy: docs
worksheet_format: compact
depends_on: ["native-websocket-routes:ch01:t11", "native-websocket-routes:ch01:t13", "native-websocket-routes:ch01:t14", "native-websocket-routes:ch01:t15"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/spec.md
  - docs/usage/routing-and-handlers.md
  - docs/usage/testing.md
  - docs/usage/litestar-migration.md
files:
  - docs/usage/routing-and-handlers.md
  - docs/usage/testing.md
  - docs/usage/litestar-migration.md
tests: []
estimated_loc: 200
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: a78a02daf
last_verified_at: "2026-12-11T15:00:00Z"
last_verified_commit: 86f7cd8be
verification_evidence: "routing, testing, and migration snippets run; scan_public_docstrings --check-leaks passed"
sources:
  - id: routing-guide
    resource: repo:docs/usage/routing-and-handlers.md
    title: "Routing guide"
  - id: testing-guide
    resource: repo:docs/usage/testing.md
    title: "Testing guide, Testing WebSocket Endpoints"
  - id: upgrade-intercept
    resource: repo:src/rs/vertebra-http/src/response.rs
    title: "Paths the server claims before Python"
tags: [docs, websocket]
---

## Objective & Scope Boundary

Write the user-facing guide for ch01 [^routing-guide] [^testing-guide]. Public docs name no internal planning labels, agents, or private paths.

## Bounded Read Manifest

- The three target pages, their heading levels, and their snippet style.
- Root `spec.md` sections 2.2, 2.4, 2.5, and 2.6 for facts and numbers.

## Contracts & Edge Cases

`routing-and-handlers.md` gains a "WebSocket routes" section covering:

- The decorator, handler signature, `WebSocket` API, and the root section 2.2 example.
- DI and path params. Handlers take `socket: WebSocket` and `auth: WebSocketConnectAuthorization | None` by bare annotation. Providers take them with `TypeDependency[WebSocket]`; a bare provider parameter raises `MissingProviderError`. Using either type on an HTTP route fails at worker start or test-client entry. Generator dependencies stay open for the whole connection.
- Guards and `SecurityPlugin` policies; route-level `exception_handlers` and HTTP middleware do not apply.
- The origin policy table. The check uses `Host` and the scheme after `proxy_headers_config` resolves the forwarding hop, as for HTTP requests and in the test clients. Deployments whose public origin differs from what the proxy forwards set `allowed_origins`.
- Connect tokens: every `ws_security` denial, origin included, accepts then closes with `close_codes`. A token sent as a subprotocol (`wsct.` or `<query_param>.wsct.`) needs a route subprotocol the client also offers. Tokens bind to the route's full path, mount prefix included, passed as `route_name` when issuing. With a `SecurityPlugin`, the token principal goes through `identity_resolver` and `authorization_resolver`, or `security_context_provider`, and a rejection closes with `close_codes.unauthorized`; without one, the token claims are the identity.
- Precedence over mounts, including direct `Route(method="WEBSOCKET")` handlers that declare Vertebra's `WebSocket`, and routes on nested apps as the nested probe settled.
- Paths that never reach Python: ingress LiveState prefixes, `/__vertebra/ws/`, and `ws_mounts` paths [^upgrade-intercept].
- Limits: 10 s to accept, 64 queued frames each way, 30 s per inbound frame, `ws_config` max message size.
- Codegen and AsyncAPI with `receives`/`sends`; legacy `Route(method="WEBSOCKET")` declarations without a `WebSocket` parameter stay documentation-only.

`testing.md` "Testing WebSocket Endpoints" adds native routes, precedence, `raise_server_exceptions`, and the entry-time configuration error.

`litestar-migration.md` maps `@websocket` handlers to `@app.websocket`.

## Test Matrix

| Check | Asserts |
| --- | --- |
| Snippet run | Every new Python snippet runs under `uv run --no-sync python` with `SyncTestClient` assertions |
| Leak scan | `tools.docs.scan_public_docstrings --check-leaks` passes |

## Verification

```bash
uv run --no-sync python -m tools.docs.scan_public_docstrings --check-leaks
uv run --no-sync pytest src/py/tests/unit/testing/test_client_websocket_routes.py -q --tb=short
```

Run each new snippet once by piping it to `uv run --no-sync python -`.

## Acceptance Criteria

- Every number matches root `spec.md`.
- No page mentions planning labels, task IDs, or internal tooling.

## Notes & Discoveries

- The routing guide states the server limits from the ingress: 10 s handshake, 64 queued messages each way, 30 s per inbound message, 64 MiB default message size.
- The origin paragraph describes hop-aware forwarding resolution (`a78a02daf`); `677dcf094` added the guides.

[^routing-guide]: repo:docs/usage/routing-and-handlers.md
[^testing-guide]: repo:docs/usage/testing.md
[^upgrade-intercept]: repo:src/rs/vertebra-http/src/response.rs
