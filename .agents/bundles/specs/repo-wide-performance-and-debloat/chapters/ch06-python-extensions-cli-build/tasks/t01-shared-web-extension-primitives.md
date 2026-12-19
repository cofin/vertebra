---
type: Task
id: "ch06:t01"
chapter_id: ch06-python-extensions-cli-build
title: "Extract shared web extension primitives and optimize threadpool and WSGI fastpath"
description: "Cache sniffio cvar in web/threadpool.py, remove redundant Request/body copies in web/wsgi_fastpath.py, and extract shared web/{sync_bridge,cache_codec,cache_store,asgi_plugin,asgi_mcp,wsgi_offload}.py helpers."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/extensions/web/__init__.py
  - src/py/vertebra/extensions/web/threadpool.py
  - src/py/vertebra/extensions/web/wsgi_fastpath.py
  - src/py/vertebra/extensions/fastapi/plugin.py
  - src/py/vertebra/extensions/starlette/plugin.py
  - src/py/vertebra/extensions/starlette/store.py
  - src/py/vertebra/extensions/flask/cache.py
  - src/py/vertebra/extensions/flask/queues.py
files:
  - src/py/vertebra/extensions/web/__init__.py
  - src/py/vertebra/extensions/web/threadpool.py
  - src/py/vertebra/extensions/web/wsgi_fastpath.py
  - src/py/vertebra/extensions/web/sync_bridge.py
  - src/py/vertebra/extensions/web/cache_codec.py
  - src/py/vertebra/extensions/web/cache_store.py
  - src/py/vertebra/extensions/web/asgi_plugin.py
  - src/py/vertebra/extensions/web/asgi_mcp.py
  - src/py/vertebra/extensions/web/wsgi_offload.py
tests:
  - src/py/tests/unit/extensions/web/test_web_shared_primitives.py
estimated_loc: 460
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
  - id: web-threadpool
    resource: repo:src/py/vertebra/extensions/web/threadpool.py
    title: "ASGI threadpool sniffio per-call lookup"
  - id: web-wsgi
    resource: repo:src/py/vertebra/extensions/web/wsgi_fastpath.py
    title: "WsgiDirectRouteBase Request.from_parts and body copy overhead"
  - id: starlette-store
    resource: repo:src/py/vertebra/extensions/starlette/store.py
    title: "Starlette CacheStore unlocked OrderedDict pattern"
  - id: flask-cache
    resource: repo:src/py/vertebra/extensions/flask/cache.py
    title: "Flask cache framing codec and per-call ThreadPoolExecutor"
tags:
  - extensions
  - web
  - fastpath
  - concurrency
  - debloat
---

# ch06:t01 — Shared Web Extension Primitives

## Objective & Scope Boundary

Create the shared `extensions/web/` building blocks referenced by `ch06:t03` and `ch06:t04` and remove per-call overhead in `web/threadpool.py` and `web/wsgi_fastpath.py`[^ch06-spec]. Keep edits strictly inside `src/py/vertebra/extensions/web/` and its new unit test module. Do not edit downstream FastAPI, Starlette, Flask, or Django modules in this task.

## Bounded Read Manifest

- `src/py/vertebra/extensions/web/{__init__,threadpool,wsgi_fastpath,asgi_headers,fastpath_base,offload,state}.py`
- Read-only reference for shared extraction shapes: `extensions/fastapi/{plugin,mcp}.py`, `extensions/starlette/{plugin,mcp,store}.py`, `extensions/flask/{cache,queues,offload}.py`, `extensions/django/{cache,offload}.py`.

## Contracts & Edge Cases

Implement the contracts declared in Chapter 06 Section 2.2[^ch06-spec]:

1. **`web/threadpool.py`**: Cache `sniffio.current_async_library_cvar` inside `_resolve_anyio_bridge()` as a 4-tuple `(claim_worker_thread, backend_cls, threadlocals, sniffio_cvar)` instead of querying `sys.modules.get("sniffio")` per invocation[^web-threadpool]. Preserve fallback when `sniffio` is absent or loaded after module import (re-check once if `sniffio_cvar is None` only when `"sniffio" in sys.modules`).
2. **`web/wsgi_fastpath.py`**: In `WsgiDirectRouteBase.dispatch_async`, skip allocating `Request.from_parts` when a subclass does not require a `Request` handle or pass raw `(headers, body)` without copying `bytes` values already of exact type `bytes`; in `dispatch_wsgi` and `dispatch_async`, avoid copying `resp.body` via `bytes(resp.body)` when `type(resp.body) is bytes`[^web-wsgi].
3. **`web/sync_bridge.py`**: Provide `run_coro_sync[T](coro)` using `run_async(coro)` when no event loop is active, and a lazily initialized lock-guarded daemon `ThreadPoolExecutor(max_workers=4)` when called inside a running loop[^flask-cache]. Register an `atexit` shutdown hook so interpreter teardown does not hang.
4. **`web/cache_codec.py`**: Provide `encode_framed_value` and `decode_framed_value` supporting `"msgpack"`, `"json"`, and `"pickle"`, ASCII integer counters, optional `None` sentinel, and optional response encoder/decoder hooks[^flask-cache]. Reject pickled payloads whenever `serializer != "pickle"`.
5. **`web/cache_store.py`**: Provide `LockedCacheStoreAdapter` delegating local-only operations to `SyncCacheStore` / `AsyncCacheStore` and guarding remote-driver L1 `OrderedDict` operations (`get`, `set`, `delete`, `move_to_end`, `popitem`, invalidation) under a single `threading.Lock` so 3.14t threads never corrupt `OrderedDict` C-links[^starlette-store].
6. **`web/asgi_plugin.py`, `web/asgi_mcp.py`, `web/wsgi_offload.py`**: Provide `TrackedAsgiSend` (slotted callable tracking `started` and optional single-pass CORS injection with zero per-request closures), shared ASGI lifespan/offload/MCP mount helpers, and shared WSGI offload plan/evaluator helpers.

## Test Matrix

| Scenario | Assertion |
|---|---|
| `run_asgi_sync` under AnyIO with `sniffio` loaded | `sniffio` cvar resolved once and reset cleanly after sync callback returns or raises |
| `WsgiDirectRouteBase` `dispatch_async` / `dispatch_wsgi` with `bytes` body & headers | Preserves exact status/headers/body without redundant `bytes()` copy on `bytes` payloads |
| `run_coro_sync` inside and outside running asyncio loop | Executes cleanly without spawning a fresh `ThreadPoolExecutor` per call |
| `cache_codec` roundtrip (`msgpack`/`json`/`pickle`/int/`None`) | Rejects pickle payload when serializer is `msgpack` or `json` |
| `LockedCacheStoreAdapter` concurrent 8-thread `get`/`set`/`delete`/evict | Zero `RuntimeError` or corruption under multi-thread stress and 3.14t |
| `TrackedAsgiSend` single-pass CORS + `started` tracking | Appends CORS headers once on `http.response.start` and sets `started = True` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/web src/py/tests/unit/extensions/web/test_web_shared_primitives.py
uv run --no-sync mypy src/py/vertebra/extensions/web
uv run --no-sync pytest src/py/tests/unit/extensions/web/test_web_shared_primitives.py -q --tb=short
```

## Acceptance Criteria

- [ ] `web/threadpool.py` caches `sniffio_cvar` without per-call `sys.modules` lookups on hot path.
- [ ] `web/wsgi_fastpath.py` avoids redundant `Request.from_parts` and `bytes()` copies for `bytes` payloads/headers.
- [ ] All six shared `web/` modules (`sync_bridge`, `cache_codec`, `cache_store`, `asgi_plugin`, `asgi_mcp`, `wsgi_offload`) pass `ruff`, `mypy`, and unit/thread-safety tests.

[^ch06-spec]: `../spec.md`
[^web-threadpool]: `src/py/vertebra/extensions/web/threadpool.py`
[^web-wsgi]: `src/py/vertebra/extensions/web/wsgi_fastpath.py`
[^starlette-store]: `src/py/vertebra/extensions/starlette/store.py`
[^flask-cache]: `src/py/vertebra/extensions/flask/cache.py`
