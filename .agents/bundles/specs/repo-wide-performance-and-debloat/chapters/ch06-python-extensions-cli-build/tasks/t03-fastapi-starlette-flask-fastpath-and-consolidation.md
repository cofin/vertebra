---
type: Task
id: "ch06:t03"
chapter_id: ch06-python-extensions-cli-build
title: "Optimize and consolidate FastAPI, Starlette, and Flask extensions"
description: "Remove FastAPI/Starlette unconditional parse_qsl, SimpleCookie, closures, double CORS, and 3.14t OrderedDict races; fix Flask WSGI dict crash, 10Hz busy-wait, threadpool-per-call, and cache TOCTOU (-20-33% LOC)."
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on:
  - "ch06:t01"
read_set:
  - src/py/vertebra/extensions/web/asgi_plugin.py
  - src/py/vertebra/extensions/web/asgi_mcp.py
  - src/py/vertebra/extensions/web/cache_codec.py
  - src/py/vertebra/extensions/web/cache_store.py
  - src/py/vertebra/extensions/web/sync_bridge.py
  - src/py/vertebra/extensions/web/wsgi_offload.py
  - src/py/vertebra/extensions/fastapi/fastpath.py
  - src/py/vertebra/extensions/fastapi/dependencies.py
  - src/py/vertebra/extensions/fastapi/plugin.py
  - src/py/vertebra/extensions/starlette/plugin.py
  - src/py/vertebra/extensions/starlette/store.py
  - src/py/vertebra/extensions/flask/fastpath.py
  - src/py/vertebra/extensions/flask/cache.py
  - src/py/vertebra/extensions/flask/channels.py
  - src/py/vertebra/extensions/flask/queues.py
  - src/py/vertebra/extensions/flask/sessions.py
files:
  - src/py/vertebra/extensions/fastapi/fastpath.py
  - src/py/vertebra/extensions/fastapi/dependencies.py
  - src/py/vertebra/extensions/fastapi/plugin.py
  - src/py/vertebra/extensions/fastapi/mcp.py
  - src/py/vertebra/extensions/fastapi/offload.py
  - src/py/vertebra/extensions/fastapi/store.py
  - src/py/vertebra/extensions/starlette/plugin.py
  - src/py/vertebra/extensions/starlette/store.py
  - src/py/vertebra/extensions/starlette/fastpath.py
  - src/py/vertebra/extensions/starlette/mcp.py
  - src/py/vertebra/extensions/starlette/offload.py
  - src/py/vertebra/extensions/flask/fastpath.py
  - src/py/vertebra/extensions/flask/cache.py
  - src/py/vertebra/extensions/flask/channels.py
  - src/py/vertebra/extensions/flask/sessions.py
  - src/py/vertebra/extensions/flask/queues.py
  - src/py/vertebra/extensions/flask/offload.py
  - src/py/vertebra/extensions/flask/plugin.py
  - src/py/vertebra/extensions/flask/mcp.py
tests:
  - src/py/tests/unit/extensions/fastapi/test_plugin.py
  - src/py/tests/unit/extensions/starlette/test_plugin.py
  - src/py/tests/unit/extensions/flask/test_plugin.py
estimated_loc: 680
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:59:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch06-spec
    resource: ../spec.md
    title: "Chapter 06 specification"
  - id: fastapi-fastpath
    resource: repo:src/py/vertebra/extensions/fastapi/fastpath.py
    title: "FastAPI unconditional query string parsing"
  - id: fastapi-deps
    resource: repo:src/py/vertebra/extensions/fastapi/dependencies.py
    title: "FastAPI SimpleCookie header parser"
  - id: fastapi-plugin
    resource: repo:src/py/vertebra/extensions/fastapi/plugin.py
    title: "FastAPI middleware closure and double CORS evaluation"
  - id: starlette-plugin
    resource: repo:src/py/vertebra/extensions/starlette/plugin.py
    title: "Starlette offload middleware closure and duplication"
  - id: starlette-store
    resource: repo:src/py/vertebra/extensions/starlette/store.py
    title: "Starlette unlocked OrderedDict 3.14t race"
  - id: flask-fastpath
    resource: repo:src/py/vertebra/extensions/flask/fastpath.py
    title: "Flask plain-WSGI dict crash and per-request converter dict copy"
  - id: flask-channels
    resource: repo:src/py/vertebra/extensions/flask/channels.py
    title: "Flask channels 10Hz polling timeout loop"
  - id: flask-cache
    resource: repo:src/py/vertebra/extensions/flask/cache.py
    title: "Flask cache ThreadPoolExecutor-per-call and has/add/get TOCTOU"
  - id: flask-queues
    resource: repo:src/py/vertebra/extensions/flask/queues.py
    title: "Flask queues ThreadPoolExecutor-per-call bridge"
tags:
  - fastapi
  - starlette
  - flask
  - fastpath
  - concurrency
  - debloat
---

# ch06:t03 — FastAPI, Starlette & Flask Consolidation

## Objective & Scope Boundary

Accelerate FastAPI, Starlette, and Flask hot paths, resolve all verified concurrency and correctness bugs, and consolidate shared ASGI/WSGI/cache/sync-bridge code onto `extensions/web/` from `ch06:t01` to hit `-20%` to `-33%` LOC across all three packages[^ch06-spec].

## Bounded Read Manifest

- Shared primitives built in `ch06:t01`: `src/py/vertebra/extensions/web/{asgi_plugin,asgi_mcp,cache_codec,cache_store,sync_bridge,wsgi_offload}.py`
- Target files listed in `files:` under `src/py/vertebra/extensions/{fastapi,starlette,flask}/`.

## Contracts & Edge Cases

1. **FastAPI fastpath & dependencies (`src/py/vertebra/extensions/fastapi/{fastpath,dependencies}.py`)**:
   - Add precomputed `needs_query` and `has_request_params` booleans on `CompiledRoute` and `CompiledDependantPlan` so routes without query/header/cookie parameters skip `parse_qsl` and `resolve_request_param_values` completely[^fastapi-fastpath].
   - Replace `http.cookies.SimpleCookie` in `parse_cookie_header` with a fast RFC-safe `;` / `=` splitter stripping optional outer double quotes while handling malformed pairs gracefully[^fastapi-deps].
2. **FastAPI & Starlette plugin/middleware (`src/py/vertebra/extensions/{fastapi,starlette}/{plugin,mcp,offload,store}.py`)**:
   - Delegate `FastAPIOffloadMiddleware`, `StarletteOffloadMiddleware`, lifespan wrapping, and MCP mounting to `src/py/vertebra/extensions/web/asgi_plugin.py` and `src/py/vertebra/extensions/web/asgi_mcp.py`, using `TrackedAsgiSend` to remove per-request `_tracked_send` closures[^fastapi-plugin][^starlette-plugin].
   - Gate Python CORS evaluation in `FastAPIOffloadMiddleware` when Rust offload is active and avoid evaluating CORS twice on streamed vs tuple responses[^fastapi-plugin].
   - Replace `src/py/vertebra/extensions/starlette/store.py::CacheStore` unlocked `OrderedDict` (3.14t C-list corruption race and duplicate local cache) with `src/py/vertebra/extensions/web/cache_store.py::LockedCacheStoreAdapter`, preserving `CacheStore`, `from_valkey`, `from_redis`, and `attach_cache_store`[^starlette-store].
3. **Flask fastpath, channels, queues & cache (`src/py/vertebra/extensions/flask/{fastpath,channels,queues,cache,sessions,offload,plugin,mcp}.py`)**:
   - Cache `param_converters_map: Mapping[str, str]` on Flask `CompiledRoute` to eliminate per-request `dict(compiled.param_converters)` copy[^flask-fastpath].
   - Handle plain WSGI `dict` in `_prepare_flask_kwargs` when `compiled.accepts_request` is `True` (build `Request` from environ or return `None` to fall back cleanly instead of crashing with missing `request` kwarg)[^flask-fastpath].
   - Replace `self._queue.get(timeout=0.1)` in `src/py/vertebra/extensions/flask/channels.py::_SubscriberIterator.__next__` with blocking `self._queue.get()`, ensuring `close()` evicts one item if full so the `None` wakeup sentinel is always delivered[^flask-channels].
   - Replace per-call `ThreadPoolExecutor(max_workers=1)` in `src/py/vertebra/extensions/flask/queues.py` and `src/py/vertebra/extensions/flask/cache.py` with `src/py/vertebra/extensions/web/sync_bridge.py::run_coro_sync`[^flask-queues][^flask-cache].
   - Back `src/py/vertebra/extensions/flask/cache.py::CacheBackend` with `src/py/vertebra/extensions/web/cache_store.py` and `src/py/vertebra/extensions/web/cache_codec.py`, and eliminate `has()` + `add()` / `has()` + `get()` TOCTOU races in `FlaskCachingBackend.add()` and `cached()` (use direct atomic `add()` and a `_MISS` sentinel on `get()`)[^flask-cache].
   - Delegate `src/py/vertebra/extensions/flask/offload.py` onto `src/py/vertebra/extensions/web/wsgi_offload.py`.

## Test Matrix

| Scenario | Assertion |
|---|---|
| FastAPI route with no query/header/cookie params | `parse_qsl` not called; response matches FastAPI semantics |
| FastAPI `parse_cookie_header` with quoted values, repeated `Cookie` headers, malformed tokens | Produces exact cookie dict without `SimpleCookie` |
| FastAPI & Starlette CORS under Rust offload active vs inactive | Single CORS header injection when Python handles it; zero duplicate CORS headers when Rust offload is active |
| Starlette `CacheStore` multi-threaded `get`/`set`/`delete`/eviction | No 3.14t `OrderedDict` race or lost invalidation |
| Flask `@vertebra_route` accepting `request: Request` invoked with plain WSGI `dict` | No `TypeError`; dispatches or falls back cleanly |
| Flask `ChannelsBackend.listen()` idle wait then `close()` | Wakes immediately on `close()` even when subscriber queue was full, with zero 10Hz polling |
| Flask `FlaskCachingBackend.add()` / `cached()` concurrent race & `None` caching | Atomic `add()` and single-RTT `cached()` preserve `None` values without TOCTOU |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/fastapi src/py/vertebra/extensions/starlette src/py/vertebra/extensions/flask
uv run --no-sync mypy src/py/vertebra/extensions/fastapi src/py/vertebra/extensions/starlette src/py/vertebra/extensions/flask
uv run --no-sync pytest src/py/tests/unit/extensions/fastapi/test_plugin.py src/py/tests/unit/extensions/starlette/test_plugin.py src/py/tests/unit/extensions/flask/test_plugin.py -q --tb=short
```

## Acceptance Criteria

- [ ] FastAPI skips `parse_qsl` on queryless routes, uses fast cookie parser, and emits zero double-CORS headers.
- [ ] Starlette `CacheStore` and Flask `CacheBackend` delegate to thread-safe `src/py/vertebra/extensions/web/cache_store.py`.
- [ ] Flask fixes plain-WSGI `dict` crash, 10Hz channel busy-wait, per-call `ThreadPoolExecutor`, and cache TOCTOU.
- [ ] Combined LOC across `fastapi/`, `starlette/`, and `flask/` decreases by `20-33%` with all plugin tests green.

[^ch06-spec]: `../spec.md`
[^fastapi-fastpath]: `src/py/vertebra/extensions/fastapi/fastpath.py`
[^fastapi-deps]: `src/py/vertebra/extensions/fastapi/dependencies.py`
[^fastapi-plugin]: `src/py/vertebra/extensions/fastapi/plugin.py`
[^starlette-plugin]: `src/py/vertebra/extensions/starlette/plugin.py`
[^starlette-store]: `src/py/vertebra/extensions/starlette/store.py`
[^flask-fastpath]: `src/py/vertebra/extensions/flask/fastpath.py`
[^flask-channels]: `src/py/vertebra/extensions/flask/channels.py`
[^flask-cache]: `src/py/vertebra/extensions/flask/cache.py`
[^flask-queues]: `src/py/vertebra/extensions/flask/queues.py`
