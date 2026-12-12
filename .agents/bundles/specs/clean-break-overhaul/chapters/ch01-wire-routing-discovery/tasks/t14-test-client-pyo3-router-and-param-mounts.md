---
type: Task
id: "ch01:t14"
chapter_id: ch01-wire-routing-discovery
title: "Migrate TestClient routing, mounts, and WebSockets onto PyO3 Router with parameterized mounts and Litestar normalization"
description: "Replace server._route_matcher.RouteMatcher usage across testing/_client.py, testing/_mounts.py, and testing/_websocket.py with PyO3 vertebra._vertebra.Router, enforcing Litestar path normalization (#356) and parameterized mount path_params (#349)."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch01:t13"
read_set:
  - "src/py/vertebra/testing/_mounts.py:1-190"
  - "src/py/vertebra/testing/_client.py:45-100"
  - "src/py/vertebra/testing/_client.py:195-405"
  - "src/py/vertebra/testing/_websocket.py:1-140"
files:
  - src/py/vertebra/testing/_mounts.py
  - src/py/vertebra/testing/_client.py
  - src/py/vertebra/testing/_websocket.py
tests:
  - src/py/tests/unit/testing/test_client.py
  - src/py/tests/unit/testing/test_client_websocket_routes.py
estimated_loc: 200
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: ea60b4a6
sources:
  - id: core-router
    resource: "repo:src/rs/vertebra-core/src/router.rs::normalize_typed_path"
    title: "Shared Rust matchit Router and path syntax module"
  - id: py-route-matcher
    resource: "repo:src/py/vertebra/server/_route_matcher.py::RouteMatcher"
    title: "Python route matcher being replaced"
tags:
  - testing
  - router
  - mounts
  - normalization
  - python
completed_at: 2026-12-12T22:58:55Z
blocked_reason: null
---

# Task ch01:t14 — Migrate TestClient routing, mounts, and WebSockets onto PyO3 Router with parameterized mounts and Litestar normalization

## Objective & Scope Boundary

Remove every dependency on `vertebra.server._route_matcher` from `src/py/vertebra/testing/` so `TestClient` routes HTTP requests, mounted apps, and WebSockets through the native PyO3 `Router` (`vertebra._vertebra.Router`)[^core-router][^py-route-matcher]:

1. Replace `RouteMatcher`, `match_mount_prefix`, and `mount_takes_precedence` in `src/py/vertebra/testing/_mounts.py`, `src/py/vertebra/testing/_client.py`, and `src/py/vertebra/testing/_websocket.py` with `vertebra._vertebra.Router` and `normalize_request_path`.
2. Propagate parameterized mount prefix parameters (e.g. `/tenants/{tenant_id:int}` -> `scope["path_params"]["tenant_id"] == "42"` and `root_path == "/tenants/42"`, `#349`) for ASGI, WSGI, RSGI, and mounted `Vertebra` targets.
3. Preserve Litestar path normalization (`//` collapsed and trailing `/` folded on `path` while `raw_path` stays verbatim, `#356`) and custom HTTP methods (`PROPFIND`, `PURGE`, `#346`) through `TestClient`.

Write zero inline `#` comments in Python; use PEP 585/604 types and Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/testing/_mounts.py:1-190` — mount table matching (`match_mount_prefix`), `root_path` extraction, and child app dispatch.
- `src/py/vertebra/testing/_client.py:45-100`, `195-405` — `_route_matcher` imports, `RouteMatcher` construction, `mount_takes_precedence` check, request building, and response dispatch.
- `src/py/vertebra/testing/_websocket.py:1-140` — WebSocket mount lookup (`match_mount_prefix`) and route matching.

## Contracts & Edge Cases

- Build a native `Router` from the app's HTTP routes (`router.add_route(method, path, handler_id)`) and mounts (`router.add_mount(prefix, mount_idx)`), and a second `Router` (using `"GET"` method) for WebSocket routes and mounts in `_websocket.py`.
- When `match = router.resolve(method, raw_path)`:
  - `match.kind == "found"` and `not match.is_mount`: dispatch to `handler_id` with `dict(match.params)`.
  - `match.kind == "found"` and `match.is_mount`: compute concrete `root_path = normalized_path[:match.matched_prefix_len]` (using `""` when prefix is `"/"`), compute child path `normalized_path[match.matched_prefix_len:] or "/"`, and forward `dict(match.params)` into the mounted target's `path_params` (populating `scope["path_params"]` for ASGI mounts and `Request.path_params` for mounted `Vertebra` apps).
  - `match.kind == "method_not_allowed"`: return `405 Method Not Allowed` with `Allow: ", ".join(sorted(match.allowed_methods))` (preserving custom `405` exception handlers if registered).
  - `match.kind == "not_found"`: invoke `NotFoundException` handling (after checking app `discovery_documents` on `normalize_request_path(raw_path)` so discovery docs take precedence just like ingress).
- Keep `raw_path` untouched (`raw_path.encode("latin-1")` or original bytes) when constructing `Request.from_parts` and ASGI scopes, while `Request.path` and `scope["path"]` expose the normalized path (`#356`).
- Zero imports of `vertebra.server._route_matcher` remain anywhere in `src/py/vertebra/testing/`.

## Test Matrix

Extend `src/py/tests/unit/testing/test_client.py` and `src/py/tests/unit/testing/test_client_websocket_routes.py`:

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Parameterized ASGI mount (`#349`) | `app.mount("/tenants/{tenant_id:int}", asgi_app)` + `GET /tenants/42/orders` | ASGI receives `scope["root_path"] == "/tenants/42"`, `scope["path"] == "/orders"`, `scope["path_params"] == {"tenant_id": "42"}` |
| Parameterized mount non-int mismatch | `GET /tenants/abc/orders` | Returns `404` |
| Litestar path normalization (`#356`) | `GET /users//42/` | Route `/users/{id:int}` matches, `request.path == "/users/42"`, `request.raw_path == b"/users//42/"` |
| Explicit trailing slash route | `@get("/strict/", preserve_trailing_slash=True)` + `GET /strict//` | Matches `/strict/` route |
| Custom HTTP method (`#346`) | Custom `PROPFIND` route via `client.request("PROPFIND", "/dav/a")` | Handler sees `request.method == "PROPFIND"` |
| WebSocket route lookup | `GET /ws/rooms/99` via PyO3 `Router` | Matches room `99` without `_route_matcher` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/testing/_mounts.py src/py/vertebra/testing/_client.py src/py/vertebra/testing/_websocket.py src/py/tests/unit/testing/test_client.py src/py/tests/unit/testing/test_client_websocket_routes.py
uv run --no-sync mypy src/py/vertebra/testing/_mounts.py src/py/vertebra/testing/_client.py src/py/vertebra/testing/_websocket.py
uv run --no-sync pytest src/py/tests/unit/testing/test_client.py src/py/tests/unit/testing/test_client_websocket_routes.py src/py/tests/unit/testing/test_client_request_app.py -q --tb=short
```

## Acceptance Criteria

- Zero references to `server._route_matcher` or `RouteMatcher` remain in `src/py/vertebra/testing/`.
- Parameterized mounts populate `scope["path_params"]` and concrete `root_path`.
- Litestar path normalization and custom HTTP methods pass end-to-end through `TestClient`.
- All targeted pytest, Ruff, and Mypy checks pass.

## Notes & Discoveries

- `src/py/vertebra/_vertebra.pyi` does not yet expose `Router`, `RouteMatchResult`, or `normalize_request_path` stubs (deferred to `ch01:t19`); `src/py/vertebra/testing/_mounts.py` declares typed `Protocol` views and module-level bindings over `vertebra._vertebra` so `mypy --strict`, `pyright`, and `ruff` pass with zero inline `#` comments and without editing undeclared files.
- Full workspace `make lint` was skipped to avoid auto-fixing undeclared files and failing `stubtest` before `ch01:t19` updates `_vertebra.pyi`; targeted `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` (`212 passed` in targeted suites, `347 passed` across `src/py/tests/unit/testing/`) all exited `0`.
- `_BaseTestClient._dispatch_middleware_endpoint` now resolves `request.raw_path.decode("latin-1")` rather than `request.path` so explicit `preserve_trailing_slash=True` routes (for example `GET /strict//`) preserve trailing-slash semantics when application middleware is active.
- Nested `Vertebra` mounts forward per-request concrete `parent_root_path` and accumulated `parent_path_params` dynamically rather than relying solely on static template prefixes baked at compile time.
