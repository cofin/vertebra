---
type: Task
id: "ch03-testing-static-live-wasm:t01"
chapter_id: ch03-testing-static-live-wasm
title: "Mounted sub-app compilation, prefix dispatch, cookies, and lifespans in test clients"
description: "Add mounted sub-app resolution, segment-boundary longest-prefix HTTP dispatch, cookie forwarding, and LIFO mount lifespans to SyncTestClient and AsyncTestClient."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/testing/_client.py:78-196"
  - "src/py/vertebra/testing/_client.py:197-242"
  - "src/py/vertebra/testing/_client.py:343-381"
  - "src/py/vertebra/testing/_client.py:537-615"
  - "src/py/vertebra/testing/_client.py:753-805"
  - "src/py/vertebra/testing/_client.py:1183-1288"
  - "src/py/vertebra/testing/_client.py:1438-1493"
  - "src/py/vertebra/server/_mounts.py:105-134"
  - "src/py/vertebra/server/_asgi/_runner.py:66-197"
  - "src/py/vertebra/server/_wsgi/_adapter.py:109-153"
  - "src/py/vertebra/server/_rsgi/_adapter.py:27-78"
  - "src/py/vertebra/framework/_app.py:476-480"
  - "src/py/vertebra/framework/_app.py:1106-1136"
files:
  - src/py/vertebra/testing/_mounts.py
  - src/py/vertebra/testing/_client.py
tests:
  - src/py/tests/unit/testing/test_client.py
estimated_loc: 265
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-client
    resource: src/py/vertebra/testing/_client.py
    title: "In-process SyncTestClient and AsyncTestClient"
  - id: src-mounts
    resource: src/py/vertebra/server/_mounts.py
    title: "Lazy mount target resolution"
  - id: src-asgi-runner
    resource: src/py/vertebra/server/_asgi/_runner.py
    title: "AsgiLifespan and AsgiRunner"
tags:
  - testing
  - mounts
  - lifespan
  - asgi
completed_at: 2026-12-09T22:24:02Z
blocked_reason: null
---

# Task t01 — Mounted Sub-App Compilation, Prefix Dispatch, Cookies, and Lifespans

## Objective & Scope Boundary

Enable `SyncTestClient` and `AsyncTestClient` [^src-client] to dispatch HTTP requests to mounted sub-applications (`app.mounts`) and run mount lifespans when `run_lifespan=True`. Keep mount resolution, prefix matching, lifespan entry/exit, and protocol drivers encapsulated in a new internal module `src/py/vertebra/testing/_mounts.py`.

Out of scope for this task: WebSocket upgrade sessions (`t02`), production worker mount runners (`server/_mounts.py`), and `StaticFilesPlugin` (`t05`).

## Bounded Read Manifest

- `src/py/vertebra/testing/_client.py:78-196` — `_BaseTestClient` `__slots__`, `__init__`, `_compile_tables`, and `_refresh_tables_if_changed`.
- `src/py/vertebra/testing/_client.py:197-242` — `_prepare_request` URL resolution and `Request.from_parts` assembly.
- `src/py/vertebra/testing/_client.py:343-381` — `_dispatch_middleware_endpoint` routing inside the middleware pipeline.
- `src/py/vertebra/testing/_client.py:537-615` — `_dispatch_async` middleware and no-middleware fallback sequence.
- `src/py/vertebra/testing/_client.py:753-805` — `_dispatch_sync` middleware and no-middleware fallback sequence.
- `src/py/vertebra/testing/_client.py:1183-1288` — `SyncTestClient` context manager and `close()`.
- `src/py/vertebra/testing/_client.py:1438-1493` — `AsyncTestClient` async context manager and `aclose()`.
- `src/py/vertebra/server/_mounts.py:105-134` — `resolve_mount_target` contract [^src-mounts].
- `src/py/vertebra/server/_asgi/_runner.py:66-197` — `AsgiLifespan.startup()` return dict and `shutdown()` [^src-asgi-runner].
- `src/py/vertebra/server/_wsgi/_adapter.py:109-153` — `WsgiAdapter.handle_request` and `_apply_mount_prefix`.
- `src/py/vertebra/server/_rsgi/_adapter.py:27-78` — `RsgiAdapter` target resolution and `run_single` exception capture.
- `src/py/vertebra/framework/_app.py:476-480` — `Vertebra.mounts` property shape.
- `src/py/vertebra/framework/_app.py:1106-1136` — `Vertebra.mount` prefix normalization and lazy string specs.

## Symbol & Signature Contracts

### New module `src/py/vertebra/testing/_mounts.py`

1. `class CompiledTestMount(msgspec.Struct, frozen=True)`:
   - Fields: `prefix: str` (`""` for root or `"/sub"` without trailing slash), `target: Any` (resolved live object), `protocol: Literal["vertebra", "asgi", "wsgi", "rsgi"]`, `lifespan_state: dict[str, Any]`, `children: tuple[CompiledTestMount, ...] = ()`.
2. `def match_mount_prefix(path: str, prefix: str) -> str | None`:
   - If `prefix == ""`: return `path if path.startswith("/") else f"/{path}"`.
   - If `path == prefix`: return `"/"`.
   - If `path.startswith(f"{prefix}/")`: return `path[len(prefix):]`.
   - Otherwise return `None` (segment-boundary enforcement: `/api` never matches `/apiv2`).
3. `def compile_test_mounts(app: Vertebra, existing_mounts: Mapping[tuple[str, Any], CompiledTestMount] | None = None) -> tuple[CompiledTestMount, ...]`:
   - Iterate `app.mounts`.
   - Normalize `prefix` (`""` for root `"/"`, else leading `/` without trailing `/`).
   - Build cache key `(prefix, raw_target)` when `isinstance(raw_target, str)` or `(prefix, id(raw_target))` for live objects.
   - Reuse previously resolved `target` and `lifespan_state` from `existing_mounts` when present so lazy `"module:factory()"` specs are never invoked twice on table refresh.
   - Resolve new string specs once via `resolve_mount_target(raw_target, prefix=prefix or "/")`.
   - Classify `isinstance(target, Vertebra)` as `"vertebra"`; otherwise resolve protocol via `detect_interface(target)` when `protocol == "auto"`, or accept explicit `"asgi"`, `"wsgi"`, `"rsgi"`.
   - For `"vertebra"` mounts, recursively compile `target.mounts` once onto `children` (passing prior child map so child targets and `lifespan_state` dicts stay stable).
   - Sort longest `len(prefix)` first, preserving registration order on ties.
4. `def resolve_test_mount(mounts: Sequence[CompiledTestMount], path: str) -> tuple[CompiledTestMount, str] | None`:
   - Return the first `(mount, stripped_path)` where `match_mount_prefix(path, mount.prefix)` is not `None`.
5. `def parse_server_tuple(netloc: str, scheme: str) -> tuple[str, int]`:
   - Derive `(hostname, port)` from `urllib.parse.urlsplit(f"{scheme}://{netloc}")`.
   - Default hostname to `"testserver"` and port to `443` for `https`/`wss` or `80` otherwise.
6. `class MountLifespanManager`:
   - Tracks active mount lifespans entered by a test client (`_entries: list[tuple[Literal["vertebra", "asgi"], Any]]`).
   - `async def startup(self, mounts: Sequence[CompiledTestMount]) -> None`:
     - For `"vertebra"` mounts: call `await mount.target.startup()`, record `("vertebra", mount.target)`, and recursively start `mount.children`.
     - For `"asgi"` mounts: create `lifespan = AsgiLifespan(mount.target, state=mount.lifespan_state)`, run `started_state = await lifespan.startup()`, and call `mount.lifespan_state.update(started_state)` because `AsgiLifespan.__init__` shallow-copies `state`. Record `("asgi", lifespan)`.
     - If any mount fails startup, unwind already-recorded entries in reverse LIFO order before re-raising.
   - `async def shutdown(self) -> None`:
     - Pop entries in LIFO order and run `await lifespan.shutdown()` or `await sub_app.shutdown()`.
7. `async def dispatch_http_mount(mount: CompiledTestMount, request: Request, *, scheme: str, netloc: str, parent_root_path: str = "", raise_server_exceptions: bool) -> tuple[int, list[tuple[str, str]], bytes, list[bytes] | None]`:
   - Compute `full_root_path = f"{parent_root_path}{mount.prefix}"`.
   - When `parent_root_path` is non-empty, build `mount_request` via `Request.from_parts(...)` with path `f"{parent_root_path}{request.path}"` (plus `?{request.query}` when present), preserving method, headers, body, `tls=(scheme == "https")`, `client=request.client`, and `request_id=request.request_id`.
   - When `parent_root_path` is empty, reuse `request` directly as `mount_request`.
   - `"asgi"`: build `scope = mount_request.asgi_scope(full_root_path or None)`, set `scope["scheme"] = scheme`, `scope["server"] = parse_server_tuple(netloc, scheme)`, and `scope["state"] = mount.lifespan_state.copy()`. Drive `mount.target(scope, AsgiReceive(body=...), AsgiSend(...))` directly. Propagate unhandled exceptions when `raise_server_exceptions=True`, or map to `500` plain text when `False`.
   - `"wsgi"`: invoke `WsgiAdapter(mount.target, mount_prefix=full_root_path).handle_request(mount_request, server_name=host, server_port=port, url_scheme=scheme)`. Catch `Exception` and return `500` when `not raise_server_exceptions`, else re-raise.
   - `"rsgi"`: resolve `rsgi_target = getattr(mount.target, "__rsgi__", mount.target)` directly instead of calling `RsgiAdapter.run_single` (which swallows exceptions into `500`). Format `client_addr = f"{client[0]}:{client[1]}" if (client := mount_request.client) is not None else "127.0.0.1:0"`. Build `scope = mount_request.rsgi_scope(scheme=scheme, server=f"{host}:{port}", client=client_addr, root_path=full_root_path)` and `protocol = mount_request.rsgi_protocol()`. Call `res = rsgi_target(scope, protocol)` (awaiting if awaitable) and read `protocol.take_response()`. Re-raise exceptions when `raise_server_exceptions=True`, or return `(500, [("content-type", "text/plain")], b"Internal Server Error", None)` when `False`.

### Updates in `src/py/vertebra/testing/_client.py`

1. Add `"_compiled_mounts"`, `"_mount_lifespans"`, `"_nested_clients"`, `"_parent_root_path"`, and `"_request_authority"` to `_BaseTestClient.__slots__`.
2. Support internal `_parent_root_path: str = ""` and `_precompiled_mounts: tuple[CompiledTestMount, ...] | None = None` on `_BaseTestClient` (or a private helper constructor) for cached nested `"vertebra"` clients. Each cached nested client shares the parent's mutable `self._cookies`, inherits `self._raise_server_exceptions`, sets `run_lifespan=False`, accumulates `_parent_root_path = f"{self._parent_root_path}{mount.prefix}"`, and reuses `mount.children` without re-resolving mounts or losing started child `lifespan_state`.
3. Extend `_table_signature` from 3-tuple to 4-tuple `(len(self._app._handlers), len(self._app.discovery_documents), len(self._app.mounts), offload_active)`.
4. In `_compile_tables()`: compile `self._compiled_mounts = compile_test_mounts(self._app, self._mount_cache)` (or use `_precompiled_mounts` when bound as a nested client) and rebuild `self._nested_clients` for `"vertebra"` mounts.
5. Update `_prepare_request(...)` to return the 5-tuple `(method_upper, resolution, request, scheme, netloc)`, preserving per-request `(scheme, netloc)` from `_resolve_url`.
6. Update `_dispatch_async` and `_dispatch_sync` to accept `scheme: str` and `netloc: str` from `_prepare_request`.
7. In `_dispatch_async`, when `self._app_middleware_pipeline is not None`: store `self._request_authority[req_key] = (scheme, netloc)` before awaiting `self._app_middleware_pipeline(request)` and pop it in the `finally:` block alongside `self._pending_background.pop(req_key, None)`.
8. Dispatch matched mounts across all three `NotFoundMatch` (`not isinstance(resolution, RouteMatch)`) paths:
   - In `_dispatch_middleware_endpoint(self, request: Request)`: call `resolve_test_mount(self._compiled_mounts, request.path)`. On match, read `(scheme, netloc)` from `self._request_authority.get(request.request_id, (self._base_scheme, self._base_netloc))` and set `request.state["_vertebra_mount_matched"] = True`. Dispatch via the cached nested `"vertebra"` client or `dispatch_http_mount(...)` and return a native `Response` back through the middleware chain (joining any streaming chunks).
   - In `_dispatch_async` (no-middleware fast path): call `resolve_test_mount(self._compiled_mounts, request.path)`. On match, dispatch via the cached nested `"vertebra"` client (against `stripped_path` plus query, headers, body, and client) or `dispatch_http_mount(...)` and wrap through `self._build_test_response(...)` so `Set-Cookie` headers update `self._cookies`.
   - In `_dispatch_sync` (no-middleware fast path): perform the same mount dispatch using `run_coro` for async drivers and wrap through `self._build_test_response(...)`.
9. In `SyncTestClient.__enter__` / `close` and `AsyncTestClient.__aenter__` / `aclose`:
   - When `run_lifespan=True`: run `await self._app.startup()`, refresh tables (`self._refresh_tables_if_changed()`), then run `await self._mount_lifespans.startup(self._compiled_mounts)`. On error, unwind mount lifespans and call `await self._app.shutdown()`.
   - On exit/`close`/`aclose`: shut down `self._mount_lifespans` in reverse order before `await self._app.shutdown()`.

## Edge Cases & Error Semantics

- **Segment boundaries**: Mount `/api` must match `/api`, `/api/`, and `/api/users`, and must never match `/apiv2` or `/api-docs`.
- **Longest prefix precedence**: When both `/api` and `/api/v2` are mounted, `/api/v2/items` routes to `/api/v2` with `root_path="/api/v2"` and `path="/items"`.
- **Native route precedence**: An explicit route `@get("/api/health")` on the parent `Vertebra` app beats a `/api` mount for `GET /api/health`.
- **Lazy string mounts**: `app.mount("/lazy", "pkg.mod:create_app()", lazy=True)` resolves once during mount compilation; invalid module paths propagate `ImportError` / `ValueError`.
- **Mount lifespan unsupported**: An ASGI callable that ignores `"lifespan"` scope (like a minimal echo app) sets `AsgiLifespan.supported = False` without failing client entry.
- **Cookie persistence**: Cookies set by a mounted app via `Set-Cookie` persist in `client.cookies` and are forwarded on subsequent requests to both parent routes and mounted sub-apps.
- **Nested `Vertebra` mounts**: Multi-level mounts (`root -> /v1 -> /admin -> ASGI app`) preserve accumulated `root_path="/v1/admin"` and stripped `path`, run lifespans at every level, and populate child `scope["state"]`.
- **App middleware parity**: Mounted sub-apps dispatch cleanly when `Vertebra` has active middleware (`CORSConfig`, `SecurityPlugin`, `StaticFilesPlugin`, or custom middleware), running outer middleware around the mount response.
- **Per-request URL authority**: Absolute request URLs such as `https://api.example.test:8443/sub/info` forward `scheme="https"` and `server=("api.example.test", 8443)` to mounted sub-apps both with and without app middleware.
- **No inline `#` comments**: Follow repository Python conventions with Google-style docstrings only.

## Public-Seam Test Blueprint

In `src/py/tests/unit/testing/test_client.py`, add tests exercising `SyncTestClient` and `AsyncTestClient`:

1. Longest segment-boundary prefix matching (`/api` vs `/api/v2` vs `/apiv2` returning `404`), plus native route taking precedence over a mounted prefix.
2. ASGI mount `root_path` stripping (`/sub` -> `path="/"`, `/sub/items?x=1` -> `path="/items"`, `query_string=b"x=1"`), per-request `scope["scheme"]` and `scope["server"]` from absolute URLs, and `LiveStateTicketMount` `POST /_live/ticket`.
3. ASGI mount lifespan startup/shutdown ordering (LIFO teardown) and `scope["state"]` propagation when `run_lifespan=True` versus skipped when `run_lifespan=False`.
4. Multi-level nested `Vertebra` mounts (`root -> /v1 -> /admin -> ASGI app` with lifespan) verifying `root_path="/v1/admin"`, child `scope["state"]`, nested startup/shutdown hooks, and single lazy `"module:factory()"` invocation across repeated requests.
5. Mounted sub-apps dispatched on a `Vertebra` app with active app middleware (such as custom response-header middleware or `CORSConfig`) verifying middleware wrapping and mount response delivery.
6. WSGI and RSGI mounted sub-app dispatch (including RSGI client address forwarding) and `Set-Cookie` / `Cookie` round-trip propagation across mounted and root routes.
7. Unhandled exceptions across ASGI, WSGI, and RSGI mounts return `500` when `raise_server_exceptions=False` and re-raise when `raise_server_exceptions=True`.

## Verification

Run focused testing client tests, lint, and type checks:

```bash
uv run --no-sync pytest src/py/tests/unit/testing/test_client.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/testing src/py/tests/unit/testing/test_client.py
uv run --no-sync mypy src/py/vertebra/testing src/py/tests/unit/testing/test_client.py
uv run --no-sync pyright
```

## Acceptance Criteria

- [ ] `SyncTestClient` and `AsyncTestClient` dispatch mounted ASGI, WSGI, RSGI, lazy-string, and nested `Vertebra` apps via longest segment-boundary prefix matching, both with and without active app middleware.
- [ ] ASGI mounts receive stripped `path`, accumulated `root_path`, per-request URL-derived `scheme` and `server`, and updated lifespan `scope["state"]`.
- [ ] RSGI mounts forward client addresses and propagate unhandled exceptions when `raise_server_exceptions=True`.
- [ ] Mount lifespans enter on client context entry when `run_lifespan=True` and exit in reverse order on close.
- [ ] Cookies propagate bidirectionally between the client jar and mounted sub-apps.
- [ ] All verification commands exit `0` with zero inline `#` comments in touched Python files.

## Notes & Discoveries

- `SyncTestClient` is already renamed from `TestClient` by `ch01-naming-sweep`.
- `request.asgi_scope(mount.prefix or None)` already calls Rust `strip_root_path`, but hardcodes `scope["server"]` to `("127.0.0.1", 8000)`, so `dispatch_http_mount` overrides `scope["server"]` from `netloc` and `scheme` to preserve `LiveStateTicketMount._secure` checks.

[^src-client]: `src/py/vertebra/testing/_client.py` — In-process SyncTestClient and AsyncTestClient.
[^src-mounts]: `src/py/vertebra/server/_mounts.py` — Lazy mount target resolution.
[^src-asgi-runner]: `src/py/vertebra/server/_asgi/_runner.py` — AsgiLifespan and AsgiRunner.
