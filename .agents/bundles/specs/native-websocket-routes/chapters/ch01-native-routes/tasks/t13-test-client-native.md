---
type: Task
id: "native-websocket-routes:ch01:t13"
chapter_id: ch01-native-routes
title: Test client reaches native routes
description: Build WebSocketRouter at test-client entry and call its match before resolve_websocket_mount in websocket_connect, the same order the worker uses, driving matches through WebSocketRouteApp.
status: draft
state: completed
priority: P1
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-websocket-routes:ch01:t11"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/spec.md
  - src/py/vertebra/testing/_client.py
  - src/py/vertebra/testing/_websocket.py
  - src/py/vertebra/server/_websocket_routes.py
files:
  - src/py/vertebra/testing/_client.py
  - src/py/tests/unit/testing/test_client_websocket_routes.py
  - src/py/tests/unit/testing/test_client_proxy_headers.py
  - docs/usage/testing.md
tests:
  - src/py/tests/unit/testing/test_client_websocket_routes.py
  - src/py/tests/unit/testing/test_client_proxy_headers.py
estimated_loc: 190
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: 6a59ad2b7
last_verified_at: "2026-12-11T16:00:00Z"
last_verified_commit: 6a59ad2b7
verification_evidence: "tests/unit/testing 172 passed; proxy middleware suites 47 passed; ruff, mypy, pyright clean"
sources:
  - id: test-client
    resource: repo:src/py/vertebra/testing/_client.py::_BaseTestClient
    title: "_prepare_websocket_target, _refresh_tables_if_changed, lifecycle"
  - id: test-ws
    resource: repo:src/py/vertebra/testing/_websocket.py::resolve_websocket_mount
    title: "Mount walk and build_websocket_scope"
tags: [testing, websocket, test-client]
---

## Objective & Scope Boundary

Meet R10 [^test-client]. The production router and adapter do the work. The client resolves the target and builds the scope.

## Bounded Read Manifest

- `_client.py`: `__enter__`/`__aenter__`, `_refresh_tables_if_changed`, `_prepare_websocket_target`, both `websocket_connect` methods, `_raise_server_exceptions`.
- `_websocket.py`: `resolve_websocket_mount`, `build_websocket_scope` [^test-ws].

## Contracts & Edge Cases

- Client entry builds `WebSocketRouter.from_app(app)` for `Vertebra` apps after lifespans start. `ImproperConfigurationError` propagates from `__enter__`/`__aenter__` after the started lifespans unwind.
- The table signature counts `app.websocket_routes` and `app.mounts`; `_compile_tables` clears the router, and the next handshake rebuilds it, so a route or `Vertebra` mount added after entry is served.
- `_prepare_websocket_target` calls `router.match(path)` first. A match builds the scope with the match's stripped path and root path and returns `WebSocketRouteApp(match)`. No match falls through to `resolve_websocket_mount` unchanged.
- `raise_server_exceptions=True` re-raises an unexpected handler exception from the session. With `False`, the session reports HTTP 500 before accept or close `1011` after, matching the bridge.
- A native `GET` route at a path never claims a WebSocket; the existing test stays green.

## Test Matrix

| Test | Client | Asserts |
| --- | --- | --- |
| `test_websocket_routes_echo_with_path_param_and_di` | Sync | JSON echo carries `room_id` and the provider value |
| `test_async_websocket_routes_echo` | Async | Same, awaited |
| `test_native_route_beats_asgi_mount_at_same_path` | Sync | Native handler answers; mount still serves HTTP |
| `test_nested_vertebra_native_route` | Sync | `/api/chat` with `root_path == "/api"` |
| `test_guard_denial_http_and_close_code` | Sync | `WebSocketDenialError(403)`; with `extensions={}` close `4403` |
| `test_handler_exception_with_and_without_raise_server_exceptions` | Sync | Re-raised; then denial 500 or close 1011 |
| `test_router_conflict_raises_at_entry` | Sync | `ImproperConfigurationError` from `with SyncTestClient(app)` |
| `test_dependency_override_applies_to_websocket_route` | Sync | Override visible in the handler |
| `test_route_added_after_entry_is_served` | Sync | Parametrized: a root route and a `Vertebra` mount added inside the `with` block both answer |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/testing/_client.py src/py/tests/unit/testing/test_client_websocket_routes.py
uv run --no-sync ruff format --check src/py/vertebra/testing/_client.py src/py/tests/unit/testing/test_client_websocket_routes.py
uv run --no-sync mypy src/py/vertebra/testing/_client.py
uv run --no-sync pytest src/py/tests/unit/testing/test_client_websocket_routes.py src/py/tests/unit/testing/test_client.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass, and every existing `test_client.py` test passes.
- The client imports the router and adapter; it reimplements no guard, DI, or close mapping.

## Notes & Discoveries

- Without `raise_server_exceptions`, an exception before `accept()` raises `WebSocketDenialError(500)` (close code `1011`, reason `Internal Server Error`) when the scope advertises `websocket.http.response`, and `WebSocketDisconnect(1011)` otherwise, for native routes and mounts alike (`testing/_websocket.py`).
- Reusing one `Vertebra` app across sequential test clients fails DI after the first client closes the app DI context; HTTP handlers with dependencies fail the same way, so tests build a fresh app per client.
- Every WebSocket handshake, to a native route or an ASGI or RSGI mount, gets `proxy_headers_config` applied the way the server applies it before an upgrade: `_apply_trusted_proxy_headers` calls `ProxyHeadersMiddleware.resolve`. A trusted peer's scheme, `Host`, and client come from the forwarded hop; an untrusted peer loses proxy identity headers, plus forwarding headers under `strip_untrusted`.
- HTTP requests to mounts pass through `ProxyHeadersMiddleware`, and mounts receive `request.scheme` rather than the URL scheme, so ASGI mounts see the forwarded scheme.

[^test-client]: repo:src/py/vertebra/testing/_client.py::_BaseTestClient
[^test-ws]: repo:src/py/vertebra/testing/_websocket.py::resolve_websocket_mount
