---
type: Spec
flow_id: testing-and-route-codegen
title: "In-Process TestClient, Explicit Route Identity, Typed Route Codegen, and Migration Docs"
description: "Deliver public in-process TestClient/AsyncTestClient (#254), explicit route names, route_reverse, Request.url_for, include_in_schema, typed routes.ts and @vertebra/client/router createRoutes (#281 + litestar-vite 0.35.0 parity), free-threaded 3.15t Docker recipe and sdist C-extension warning (#259), and the 0.6 to 0.11 migration guide (#253)."
status: stable
state: in_progress
has_chapters: false
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
plan_revision: 1
plan_commit: 85e8cb98
state_revision: 2
current_task: null
last_verified_checkpoint: 8cab29af
last_reviewed_commit: null
created_at: "2026-12-07T14:25:00Z"
updated_at: "2026-12-07T15:12:00Z"
generated: { by: flow/0.36.0, at: "2026-12-07T14:25:00Z" }
verified: []
tags:
  - testing
  - routing
  - codegen
  - typescript
  - docs
  - packaging
sources:
  - id: router
    resource: src/py/vertebra/framework/_router.py
    title: "Route, Router, Controller, and route decorators"
  - id: app
    resource: src/py/vertebra/framework/_app.py
    title: "Vertebra application container and route registration"
  - id: request-rs
    resource: src/rs/vertebra-py/src/request.rs
    title: "PyO3 Request class and batch iterator"
  - id: ts-router
    resource: src/ts/vertebra-client/src/router.ts
    title: "TypeScript client route URL helpers"
  - id: codegen-ts
    resource: src/py/vertebra/build/codegen/_typescript.py
    title: "TypeScript route and type code generator"
  - id: standalone
    resource: src/py/vertebra/build/packaging/standalone.py
    title: "Standalone and sidecar packaging builder"
  - id: testing-docs
    resource: docs/usage/testing.md
    title: "Testing usage documentation"
---

# In-Process TestClient, Explicit Route Identity, Typed Route Codegen, and Migration Docs (`testing-and-route-codegen`)

<!-- truth: start -->
- Covers GitHub issues `#254`, `#281`, `#259`, and `#253` plus `litestar-vite 0.35.0` route codegen parity stacked on `feat/hotfix-v011-bugs` (`85e8cb98`).
- `Route` and all route decorators accept `name: str | None = None` and `include_in_schema: bool = True`; duplicate names raise `RouteNameCollisionError` at registration in `Vertebra.add_route` [^router] [^app].
- `Vertebra.route_reverse(name, **params)` and `Request.url_for(name, **params)` validate/format typed segments, reject `.`/`..` traversal and bool-as-int, and raise `NoRouteMatchFoundException` on unknown or invalid parameters [^app] [^request-rs].
- `OpenAPISpecBuilder` and `OpenAPIGenerator` omit `include_in_schema=False` routes while `RouteCollector` honors registration-local `opt={"vertebra_route": "<exact name>"}` opt-in for `routes.ts` only [^codegen-ts].
- Generated `routes.ts` exports typed `RouteName`, `RouteParams`, `route()`, `wsUrl()`, and `createRoutes({ baseUrl })` passing `tsc --strict --noUncheckedIndexedAccess` including empty route tables, and `@vertebra/client/router` adds `createRoutes`, `:path` catch-all support, and `.`/`..` traversal rejection [^ts-router] [^codegen-ts].
- `vertebra.testing` provides in-process `TestClient`, `AsyncTestClient`, and `TestResponse` driving real handler compilation, DI scopes, guards, exception handlers, `before_send`, cookies, streaming/SSE, and app lifespan [^testing-docs].
- `vtb build --python-version 3.14t|3.15t` warns early on lockfile packages lacking pure-Python or free-threaded native wheels, paired with a multi-stage 3.15t Docker recipe and a `0.6 -> 0.11` migration guide [^standalone].
<!-- truth: end -->

## 1. Implementation Plan

- [x] [8cab29af] testing-and-route-codegen:t01 — Add public in-process vertebra.testing TestClient and AsyncTestClient (#254) (tasks/t01-in-process-test-client.md)
- [x] [c4013ef1] testing-and-route-codegen:t02 — Add Route name, include_in_schema, RouteNameCollisionError, route_reverse, and OpenAPI filtering (#281) (tasks/t02-route-name-reverse-openapi.md)
- [x] [a4adc64f] testing-and-route-codegen:t03 — Bind Request.url_for in vertebra-py with GC tracking and Worker batch binding (#281) (tasks/t03-request-url-for-pyo3.md)
- [x] [36fa1fcc] testing-and-route-codegen:t04 — Add createRoutes, catch-all path params, and traversal rejection in @vertebra/client/router (#281) (tasks/t04-ts-client-router-create-routes.md)
- [x] [056610bf] testing-and-route-codegen:t05 — Add free-threaded 3.15t sdist C-extension warning and Docker recipe (#259) (tasks/t05-freethreaded-sdist-warning-and-docker.md)
- [x] [df7829b7] testing-and-route-codegen:t06 — Emit typed route(), wsUrl(), createRoutes(), schema-hidden opt-in, and collision checks in codegen (#281) (tasks/t06-codegen-typed-routes-ts.md)
- [x] [5d4ffe00] testing-and-route-codegen:t07 — Write 0.6 to 0.11 migration guide and wire into docs navigation (#253) (tasks/t07-migration-guide-06-to-011.md)

[^router]: `src/py/vertebra/framework/_router.py` — Route, Router, Controller, and route decorators.
[^app]: `src/py/vertebra/framework/_app.py` — Vertebra application container and route registration.
[^request-rs]: `src/rs/vertebra-py/src/request.rs` — PyO3 Request class and batch iterator.
[^ts-router]: `src/ts/vertebra-client/src/router.ts` — TypeScript client route URL helpers.
[^codegen-ts]: `src/py/vertebra/build/codegen/_typescript.py` — TypeScript route and type code generator.
[^standalone]: `src/py/vertebra/build/packaging/standalone.py` — Standalone and sidecar packaging builder.
[^testing-docs]: `docs/usage/testing.md` — Testing usage documentation.
