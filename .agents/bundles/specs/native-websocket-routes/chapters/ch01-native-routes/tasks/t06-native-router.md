---
type: Task
id: "native-websocket-routes:ch01:t06"
chapter_id: ch01-native-routes
title: Native router with eager compilation
description: Add WebSocketRouter, which collects servable WebSocket routes from the root app and live nested Vertebra mounts, compiles every HandlerSpec at construction, rejects conflicts, and matches paths with typed params.
status: draft
state: completed
priority: P1
verification_strategy: tdd
worksheet_format: full
depends_on: ["native-websocket-routes:ch01:t05"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/chapters/ch01-native-routes/spec.md
  - src/py/vertebra/server/_handler_spec.py
  - src/py/vertebra/server/_realtime.py
  - src/py/vertebra/framework/_router.py
  - src/py/vertebra/framework/_app.py
files:
  - src/py/vertebra/server/_websocket_routes.py
  - src/py/tests/unit/server/test_websocket_router.py
tests:
  - src/py/tests/unit/server/test_websocket_router.py
estimated_loc: 205
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: c81611738
last_verified_at: "2026-12-11T12:30:00Z"
last_verified_commit: ff02dbd79
verification_evidence: "test_websocket_router.py 10 passed; ruff, mypy clean"
sources:
  - id: handler-spec
    resource: repo:src/py/vertebra/server/_handler_spec.py::compile_handler_spec
    title: "Guards, params, and DI invoker compilation"
  - id: realtime-collect
    resource: repo:src/py/vertebra/server/_realtime.py::collect_realtime_mounts
    title: "Nested Vertebra recursion and ingress-eligible LiveState prefixes"
  - id: router
    resource: repo:src/py/vertebra/framework/_router.py::Route
    title: "Route segments and path parameter extraction"
tags: [websocket, server, routing]
---

## Objective & Scope Boundary

Create `vertebra.server._websocket_routes` with `WebSocketRouteMatch` and `WebSocketRouter` (chapter section 2.2). The adapter is t07. Nested mount scope follows chapter section 2.4.

## Bounded Read Manifest

- `_handler_spec.py`: `compile_handler_spec`, `HandlerSpec.invoker`, `HandlerSpec.is_async` [^handler-spec].
- `_realtime.py`: `collect_realtime_mounts`, `ingress_eligible_mounts`, `_join_prefix` [^realtime-collect].
- `_router.py`: `Route.segments`, `_extract_params_from_segments`, `is_servable_websocket_handler` [^router].
- `_app.py`: `_websocket_handlers` (ch01:t03).

## Symbol & Signature Contracts

- `from_app(app)`:
  - Walks `app.websocket_routes`, then live `Vertebra` objects in `app.mounts`, joining prefixes. It skips string mounts and other targets.
  - Keeps only routes where `is_servable_websocket_handler(route.handler)` holds.
  - Compiles the stamped wrapper from `owning_app._websocket_handlers[handler_id("WEBSOCKET", route.path)]` (ch01:t03) with `compile_handler_spec`, never `route.handler`, so app and router DI, guards, and scope indexes apply. The `_RouteEntry` holds the spec, the bound route, its `WebSocketRouteOptions` (resolved once), `root_path`, `full_path`, and the security plugin and plan.
  - Raises `ImproperConfigurationError` when a full path equals or sits under an ingress-eligible LiveState prefix, or when two apps contribute the same full path.
  - Wraps any compile error in `ImproperConfigurationError` naming the route path.
- `match(path)`:
  - Tries more static segments first, then longer templates.
  - A typed param that fails to coerce is a non-match; the converted value is kept, so the adapter does not convert again.
  - Returns a `WebSocketRouteMatch` holding the entry, the stripped `path`, and the raw and converted path params.
- `__bool__` is false when no route was kept.

## Edge Cases & Error Semantics

| Case | Result |
| --- | --- |
| App with only declaration routes | Empty router; `bool(router)` false |
| `/rooms/lobby` and `/rooms/{name}` | `/rooms/lobby` wins |
| `/rooms/abc` for `{room_id:int}` | `None` |
| Route under `/live` with an ingress LiveState mount at `/live` | `ImproperConfigurationError` |
| Handler with an unresolvable parameter | `ImproperConfigurationError` from `from_app` |
| Nested `Vertebra` at `/api` with `/chat` | Match with `root_path="/api"`, `path="/chat"` |

## Public-Seam Test Blueprint

Use real `Vertebra` apps and real handlers; do not mock `compile_handler_spec`.

| Test | Asserts |
| --- | --- |
| `test_from_app_compiles_servable_routes_only` | Declaration route skipped; raw and converted params and the compiled spec on the match |
| `test_static_segments_beat_params` | Lobby route chosen |
| `test_typed_param_mismatch_is_not_a_match` | `None` |
| `test_nested_vertebra_route_root_path` | Entry `root_path` and `full_path`, stripped `path` |
| `test_ingress_live_state_prefix_conflict_raises` | `ImproperConfigurationError` |
| `test_duplicate_full_path_across_apps_raises` | `ImproperConfigurationError` |
| `test_compile_error_raises_at_construction` | `ImproperConfigurationError` names the path |
| `test_app_dependency_and_app_guard_reach_websocket_handler` | An app-level `TypeDependency` value reaches the handler, and an app guard that raises 403 runs before it |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/_websocket_routes.py src/py/tests/unit/server/test_websocket_router.py
uv run --no-sync ruff format --check src/py/vertebra/server/_websocket_routes.py src/py/tests/unit/server/test_websocket_router.py
uv run --no-sync mypy src/py/vertebra/server/_websocket_routes.py
uv run --no-sync pytest src/py/tests/unit/server/test_websocket_router.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass.
- `match` does no compilation and allocates only the returned struct and its parameter maps.

## Notes & Discoveries

- The task's implementation landed in `d8415131a`; `c81611738` moves it to `server/_websocket_routes.py` and the renamed test file, so `commit` names the rename that holds the declared paths.

- `WebSocketRouteMatch.path_params` holds converted values for `WebSocket.path_params`; `raw_path_params` keeps the matched strings for the handshake `Request`. The entry carries `full_path`, the connect-token route name, and the covering `SecurityPlugin`.

[^handler-spec]: repo:src/py/vertebra/server/_handler_spec.py::compile_handler_spec
[^realtime-collect]: repo:src/py/vertebra/server/_realtime.py::collect_realtime_mounts
[^router]: repo:src/py/vertebra/framework/_router.py::Route
