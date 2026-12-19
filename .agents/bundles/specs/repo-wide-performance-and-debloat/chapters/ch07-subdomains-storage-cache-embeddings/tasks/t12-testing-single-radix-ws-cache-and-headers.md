---
type: Task
id: "ch07:t12"
chapter_id: ch07-subdomains-storage-cache-embeddings
title: "Eliminate duplicate TestClient radix lookup, cache WS routers, and index ResponseHeaders"
description: "Resolve the PyO3 Router once per TestClient HTTP request, cache precompiled WebSocket and mount Routers, index ResponseHeaders.get_all in O(1), and consolidate sync/async testing helpers (-700 LOC)."
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/testing/_common.py
  - src/py/vertebra/testing/_websocket.py
  - src/py/vertebra/testing/_mounts.py
  - src/py/vertebra/testing/_response.py
  - src/py/vertebra/testing/_sync.py
  - src/py/vertebra/testing/_async.py
files:
  - src/py/vertebra/testing/_common.py
  - src/py/vertebra/testing/_websocket.py
  - src/py/vertebra/testing/_mounts.py
  - src/py/vertebra/testing/_response.py
  - src/py/vertebra/testing/_sync.py
  - src/py/vertebra/testing/_async.py
tests:
  - src/py/tests/unit/testing/test_client.py
  - src/py/tests/unit/testing/test_client_websocket_routes.py
  - src/py/tests/unit/testing/test_client_request_app.py
  - src/py/tests/unit/testing/test_client_proxy_headers.py
  - src/py/tests/unit/testing/test_background_response_and_direct_submit.py
estimated_loc: -700
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: testing-common
    resource: repo:src/py/vertebra/testing/_common.py::_BaseTestClient
    title: "Duplicate _resolve_http radix lookup in _prepare_request and _dispatch_middleware_endpoint"
  - id: testing-ws
    resource: repo:src/py/vertebra/testing/_websocket.py::WebSocketTestRouter
    title: "Per-handshake PyO3 Router construction in _resolve_entry_root_prefix and _resolve_websocket_mount_recursive"
  - id: testing-mounts
    resource: repo:src/py/vertebra/testing/_mounts.py::CompiledTestMount
    title: "Per-call PyO3 Router construction during mount resolution"
  - id: testing-resp
    resource: repo:src/py/vertebra/testing/_response.py::ResponseHeaders
    title: "Linear scan in ResponseHeaders.get_all discarding __init__ grouped dict"
tags:
  - testing
  - routing
  - websocket
  - performance
  - debloat
---

# ch07:t12 — Eliminate duplicate TestClient radix lookup, cache WS routers, and index ResponseHeaders

## Objective & Scope Boundary

Speed up `SyncTestClient` and `AsyncTestClient` execution across the entire test suite by removing duplicate radix lookups, caching precompiled WebSocket and mount PyO3 `Router` instances, indexing `ResponseHeaders.get_all()` in O(1), and consolidating duplicated sync/async dispatch helpers (`~-700` LOC).

- **Single radix lookup per HTTP request (`_common.py`, `_sync.py`, `_async.py`)**[^testing-common]:
  - Thread the `_HttpResolution` already computed in `_prepare_request()` (when middleware does not rewrite `request.method` or `request.path`) directly into `_dispatch_middleware_endpoint()` (for example via a request-scoped slot or private dispatch state keyed by `(method, raw_path)`), falling back to `_resolve_http()` only if an app middleware mutated the request method or path before reaching the endpoint.
  - Cache compiled `ProxyHeadersMiddleware` on `_BaseTestClient` when `self._app.proxy_headers_config` is unchanged instead of re-instantiating `ProxyHeadersMiddleware(config)` per WebSocket upgrade.
- **Cached WebSocket & mount `Router()` instances (`_websocket.py`, `_mounts.py`)**[^testing-ws][^testing-mounts]:
  - Precompile and cache a `dict[str, Router]` for parameterized `root_path_template` prefixes on `WebSocketTestRouter` instead of constructing `Router()` inside `_resolve_entry_root_prefix()` on every handshake.
  - Precompile and cache child mount `Router` instances on `CompiledTestMount` / `WebSocketTestRouter` (for recursive nested `vertebra` mounts) instead of building a fresh `Router()` on every `_resolve_websocket_mount_recursive()` or mount lookup call.
- **O(1) indexed `ResponseHeaders` (`_response.py`)**[^testing-resp]:
  - Retain `_grouped: dict[str, tuple[str, ...]]` constructed in `ResponseHeaders.__init__` so `get_all(name)` returns `list(self._grouped.get(name.lower(), ()))` in O(1) instead of linearly scanning and lowercasing `self._pairs` on every lookup (such as `TestResponse.__init__`'s `get_all("set-cookie")`).
- **Non-breaking testing cleanup (`~-700` LOC)**:
  - Consolidate duplicated sync/async HTTP verb wrappers, body/header encoding, cookie propagation, and mount dispatch boilerplate across `_common.py`, `_sync.py`, `_async.py`, `_mounts.py`, and `_websocket.py` while keeping all public `SyncTestClient`, `AsyncTestClient`, `TestClient`, `TestResponse`, and `ResponseHeaders` signatures unchanged.

Out of scope: `testing/_ingress*.py`, `testing/_capture.py`, and `testing/fixtures.py`.

## Bounded Read Manifest

- `src/py/vertebra/testing/_common.py`
- `src/py/vertebra/testing/_websocket.py`
- `src/py/vertebra/testing/_mounts.py`
- `src/py/vertebra/testing/_response.py`
- `src/py/vertebra/testing/_sync.py`
- `src/py/vertebra/testing/_async.py`

## Contracts & Edge Cases

- **Middleware path/method rewrite accuracy**: If an application middleware rewrites `request.path` or `request.method` before calling `next`, `_dispatch_middleware_endpoint()` MUST detect the mismatch against the cached `(method, raw_path)` and re-run `_resolve_http()` so rewritten routes dispatch to the new target.
- **Dynamic route/mount registration**: `_refresh_tables_if_changed()` invalidates cached `_router`, `_websocket_router`, and compiled mount routers whenever `_table_signature` changes.
- **`ResponseHeaders.get_all()` return mutability**: `get_all(name)` still returns a fresh `list[str]` copy (so callers mutating the returned list cannot mutate `_grouped` tuples) in exact wire order, preserving case-insensitive lookups.
- **Nested parameterized WebSocket mounts**: Cached root-prefix and recursive mount routers preserve exact `root_path`, `stripped_path`, and `path_params` merging across multi-level mounted apps.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
|---|---|---|
| Single radix lookup | Spy `client._router.resolve` during GET request through app middleware | `resolve()` invoked once when path/method unchanged; re-invoked if middleware rewrites `request.path` |
| Cached WS & mount `Router()` | 10 WebSocket handshakes to parameterized nested mount | Zero per-handshake `Router()` allocations after initial compile; exact `path_params` and `root_path` preserved |
| O(1) `ResponseHeaders.get_all()` | Response with 50 headers including repeated `Set-Cookie` | `get_all("SET-COOKIE")` returns exact wire-order list copy from `_grouped`; mutating returned list does not affect subsequent calls |
| Full TestClient parity | All 5 testing unit test files | All sync/async HTTP, mount, proxy-header, background-response, and WebSocket assertions pass |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/testing/_common.py src/py/vertebra/testing/_websocket.py src/py/vertebra/testing/_mounts.py src/py/vertebra/testing/_response.py src/py/vertebra/testing/_sync.py src/py/vertebra/testing/_async.py
uv run --no-sync mypy src/py/vertebra/testing/_common.py src/py/vertebra/testing/_websocket.py src/py/vertebra/testing/_mounts.py src/py/vertebra/testing/_response.py src/py/vertebra/testing/_sync.py src/py/vertebra/testing/_async.py
uv run --no-sync pytest src/py/tests/unit/testing/test_client.py src/py/tests/unit/testing/test_client_websocket_routes.py src/py/tests/unit/testing/test_client_request_app.py src/py/tests/unit/testing/test_client_proxy_headers.py src/py/tests/unit/testing/test_background_response_and_direct_submit.py -q --tb=short
```

## Acceptance Criteria

- [ ] `_BaseTestClient` resolves the PyO3 `Router` once per HTTP request unless middleware rewrites method or path.
- [ ] `WebSocketTestRouter` and `CompiledTestMount` cache precompiled PyO3 `Router` instances instead of constructing them per handshake.
- [ ] `ResponseHeaders.get_all()` uses an O(1) indexed tuple map while returning fresh list copies.
- [ ] Net LOC across `testing/` drops by ~`-700` lines and Ruff, Mypy, and all 5 testing unit test suites pass.

[^testing-common]: `repo:src/py/vertebra/testing/_common.py::_BaseTestClient`
[^testing-ws]: `repo:src/py/vertebra/testing/_websocket.py::WebSocketTestRouter`
[^testing-mounts]: `repo:src/py/vertebra/testing/_mounts.py::CompiledTestMount`
[^testing-resp]: `repo:src/py/vertebra/testing/_response.py::ResponseHeaders`
