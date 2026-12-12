---
type: Task
id: "ch01:t17"
chapter_id: ch01-wire-routing-discovery
title: "Replace _with_route_content_type async wrapper, compile flattened mount specs with ancestor built-ins, wire raw_header/ResponseContentType in _dispatch.py and worker.py, and drop dead sizing env vars"
description: "Replace the _with_route_content_type async wrapper closure in _handler_spec.py with pure ResponseContentType metadata attachment, remove the base_is_async guard in _wrap_route_middleware_spec, forward spec.content_type.raw_header and spec.content_type to drive_native_batch and _await_async_item from both _dispatch.py and worker.py::_process_native_batch (#354), compile flattened Vertebra mount specs with full ancestor built-in/user middleware and Request prefix stripping, remove requests_discovery_document from _dispatch.py (#347, #348), migrate submit imports, and drop VERTEBRA_SLOT_SIZE/VERTEBRA_SLOTS/VERTEBRA_BATCH_SIZE."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch01:t16"
read_set:
  - "src/py/vertebra/server/_handler_spec.py:85-192"
  - "src/py/vertebra/server/_handler_spec.py:1054-1106"
  - "src/py/vertebra/server/_handler_spec.py:1230-1344"
  - "src/py/vertebra/server/_dispatch.py:1-160"
  - "src/py/vertebra/server/_dispatch.py:161-235"
  - "src/py/vertebra/server/_dispatch.py:405-505"
  - "src/py/vertebra/server/_dispatch.py:690-875"
  - "src/py/vertebra/server/_vertebra_mount.py:105-185"
  - "src/py/vertebra/server/worker.py:25-70"
  - "src/py/vertebra/server/worker.py:345-451"
  - "src/py/vertebra/server/worker.py:1104-1292"
  - "src/py/vertebra/server/worker.py:1960-1996"
  - "src/py/tests/unit/framework/test_response_content_type.py:251-294"
  - "src/py/tests/unit/server/test_worker_exceptions.py:105-135"
  - "src/py/tests/unit/server/test_worker_exceptions.py:233-260"
  - "src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py:281-320"
  - "src/py/tests/integration/server/test_server_nested_vertebra.py:110-298"
files:
  - src/py/vertebra/server/_handler_spec.py
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/worker.py
tests:
  - src/py/tests/unit/framework/test_response_content_type.py
  - src/py/tests/unit/server/test_dispatch.py
  - src/py/tests/unit/server/test_worker.py
  - src/py/tests/unit/server/test_worker_exceptions.py
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
  - src/py/tests/integration/server/test_server_nested_vertebra.py
estimated_loc: 255
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: ea60b4a6
sources:
  - id: py-handler-spec
    resource: "repo:src/py/vertebra/server/_handler_spec.py::compile_handler_table"
    title: "Handler spec compilation and media-type wrapping"
  - id: py-responses
    resource: "repo:src/py/vertebra/server/_responses.py::ResponseContentType"
    title: "Pre-encoded ResponseContentType metadata struct"
  - id: py-asgi-batch
    resource: "repo:src/rs/vertebra-py/src/asgi/batch.rs::drive_native_batch"
    title: "Native async batch driver with raw_header and content_type"
  - id: framework-app
    resource: "repo:src/py/vertebra/framework/_app.py::Vertebra"
    title: "Flattened route table source"
tags:
  - dispatch
  - worker
  - flattened-mounts
  - discovery
  - python
completed_at: 2026-12-12T23:17:31Z
blocked_reason: null
---

# Task ch01:t17 — Replace _with_route_content_type async wrapper, compile flattened mount specs with ancestor built-ins, wire raw_header/ResponseContentType in _dispatch.py and worker.py, and drop dead sizing env vars

## Objective & Scope Boundary

Complete the Python worker and dispatch convergence across `src/py/vertebra/server/{_handler_spec.py, _dispatch.py, worker.py}`:

1. **Remove `_with_route_content_type` Async Wrapper Closure (`#354`)**: Replace `_with_route_content_type` in `_handler_spec.py` with pure `ResponseContentType` metadata attachment (`_attach_route_content_type`) so sync routes keep `spec.content_type` while async routes incur zero Python wrapper coroutine frames; remove the `if not base_is_async:` guard in `_wrap_route_middleware_spec` (`src/py/vertebra/server/_handler_spec.py:1260`) so route middleware still applies `_apply_content_type` to async handlers[^py-handler-spec][^py-responses].
2. **Pass `spec.content_type.raw_header` and `spec.content_type` to `drive_native_batch` and `_await_async_item` in BOTH `_dispatch.py` and `worker.py`**: Update BOTH `src/py/vertebra/server/_dispatch.py::dispatch_batch` AND `src/py/vertebra/server/worker.py::_process_native_batch` to pass `spec.content_type.raw_header` (already pre-encoded by `_encode_content_type_header` in canonical `[name_len: u8][name][value_len: u16 LE][value]` wire format) and `spec.content_type` (`ResponseContentType`) to `drive_native_batch` (preserving the `not effective_ctx.type_encoders` check so custom `type_encoders` stay on `_await_async_item`), and pass `content_type=spec.content_type` to every `_await_async_item` call[^py-asgi-batch].
3. **Compile Flattened Mounted `Vertebra` Routes with Full Ancestor Chains**: Add `strip_mount_prefix(...)` and `compile_flattened_mount_spec(...)` in `src/py/vertebra/server/_dispatch.py`, co-located with `_compile_worker_middleware_pipeline`, `_WORKER_MW_BG_TASKS`, and `_WORKER_MW_SPECIAL` to avoid circular imports. Execute `leaf_spec` through `_compile_worker_middleware_pipeline` and compile every `MountAncestor`'s built-in (`build_builtin_middlewares(..., rust_offload_active=False)`), user middleware, and `ExceptionDispatchContext`. Insert flattened `HandlerSpec` entries into `compiled_handlers` in `src/py/vertebra/server/worker.py::_setup_runtime` BEFORE `has_async_handlers`, `has_sync_thread`, and `app_middleware_pipeline` are computed[^framework-app].
4. **Clean Up `_dispatch.py` Discovery, Submit Imports, and Dead Sizing Env Vars**:
   - Delete `requests_discovery_document` and the `_route_matcher` import from `_dispatch.py`, defining `_DISCOVERY_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})` locally and matching `hid == DISCOVERY_HANDLER_ID` directly in `partition_batch`.
   - Migrate `_dispatch.py` and `worker.py` to import `submit_response` and `submit_response_raw` from `vertebra.server._responses` instead of `vertebra._vertebra`.
   - Drop `VERTEBRA_SLOT_SIZE`, `VERTEBRA_SLOTS`, and `VERTEBRA_BATCH_SIZE` env var reads in `src/py/vertebra/server/worker.py::_setup_runtime`, calling `init_transport(mode=transport_mode)`.

Write zero inline `#` comments in Python; use PEP 585/604 types and Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/server/_handler_spec.py:85-192` — `HandlerSpec` (`content_type: ResponseContentType = _DEFAULT_CONTENT_TYPE`), `compile_handler_spec`, `compile_handler_table`.
- `src/py/vertebra/server/_handler_spec.py:1054-1106` — `_with_route_content_type` async wrapper closure to replace with pure metadata helper.
- `src/py/vertebra/server/_handler_spec.py:1230-1344` — `_wrap_route_middleware_spec` (`if not base_is_async:` at line 1260 and local `special_slot` / `bg_tasks` contextvar installation/unwrapping at lines 1296–1343).
- `src/py/vertebra/server/_dispatch.py:1-235` — imports (`submit_response`, `submit_response_raw`, `_route_matcher`), `requests_discovery_document`, `partition_batch`.
- `src/py/vertebra/server/_dispatch.py:405-505` — `dispatch_batch` async `drive_native_batch` item tuple assembly and `_await_async_item` calls.
- `src/py/vertebra/server/_dispatch.py:690-875` — `_compile_worker_middleware_pipeline`, `_run_worker_middleware_request`, `_WORKER_MW_BG_TASKS`, `_WORKER_MW_SPECIAL`.
- `src/py/vertebra/server/_vertebra_mount.py:105-185` — reference `MountedAppRunner.handle` (`Request.from_parts` without `root_path`, `path_params`, and `_WORKER_MW_BG_TASKS` / `_WORKER_MW_SPECIAL` clearing on exception fallback).
- `src/py/vertebra/server/worker.py:25-70` — imports from `vertebra._vertebra` (`submit_response`, `submit_response_raw`, `init_transport`).
- `src/py/vertebra/server/worker.py:345-451` — `_setup_runtime` (`VERTEBRA_SLOT_SIZE`, `VERTEBRA_SLOTS`, `VERTEBRA_BATCH_SIZE`, `compile_handler_table`, `app_middleware_pipeline`).
- `src/py/vertebra/server/worker.py:1104-1292` — `_process_native_batch` (`drive_native_batch` at lines 1182-1185 and `_await_async_item` at lines 1189-1226).
- `src/py/vertebra/server/worker.py:1960-1996` — `_resolve_app_middlewares` (built-in + user middleware assembly with `rust_offload_active=False`).
- `src/py/tests/unit/framework/test_response_content_type.py:251-294` — `test_worker_async_dispatch_returns_route_content_type` (asserts deleted `_with_route_content_type` `Response` wrapper; rewrite for 6-tuple contract).
- `src/py/tests/unit/server/test_worker_exceptions.py:105-135`, `233-260` — `fake_drive_native_batch` 4-tuple unpacking on `-> bytes` annotated async handlers.
- `src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py:281-320` — `fake_drive_native_batch` 4-tuple unpacking on `-> dict[str, bool]` annotated async handler.
- `src/py/tests/integration/server/test_server_nested_vertebra.py:110-298` — nested `Vertebra` integration fixtures (`zipped` with `compression_config`, `sub` with CORS/AllowedHosts/middleware/exception handlers/static files, nested `deep`, and 3-chunk unbuffered `/sub/stream` + `/zip/stream`).

## Symbol & Signature Contracts

### `src/py/vertebra/server/_handler_spec.py`

- Delete `_with_route_content_type` (removing the `_apply_async` / `_invoke_with_content_type` async wrapper closure completely).
- Add `_attach_route_content_type(spec: HandlerSpec, route: Route) -> HandlerSpec`:
  - Preserves the Litestar `route.media_type` / return-annotation resolution logic from `_with_route_content_type` lines 1064-1077, and also aligns with Litestar v3 `#5343` / `#5198` by unwrapping PEP 695 `typing.TypeAliasType` (`__value__`) in `_annotation_is_subclass` / `_annotation_admits_type` and inferring `text/plain` when a return annotation is `Literal[...]` whose arguments are all `str` (or `bytes`). Always returns `msgspec.structs.replace(spec, content_type=content_type)` without wrapping `spec.invoker`.
  - Keep `HandlerSpec.content_type: ResponseContentType = _DEFAULT_CONTENT_TYPE` (do NOT add a redundant `raw_content_type_header` field — callers read `spec.content_type.raw_header`, which `_encode_content_type_header` already pre-encodes in canonical `[name_len: u8][name][value_len: u16 LE][value]` wire format).
- Update `_wrap_route_middleware_spec` (`src/py/vertebra/server/_handler_spec.py:1260`):
  - Remove the `if not base_is_async:` guard so `_apply_content_type(raw, request.request_id, status_code, content_type, type_encoders)` runs for both sync and async handlers wrapped in route middleware.

### `src/py/vertebra/server/_dispatch.py`

- Replace `submit_response` and `submit_response_raw` imports from `vertebra._vertebra` with imports from `vertebra.server._responses`.
- Remove `from vertebra.server._route_matcher import _DISCOVERY_METHODS`; define `_DISCOVERY_METHODS: frozenset[str] = frozenset({"GET", "HEAD", "OPTIONS"})` locally.
- Import `DISCOVERY_HANDLER_ID` and `normalize_request_path` from `vertebra._vertebra`.
- Delete `requests_discovery_document` from `_dispatch.py` and `__all__`.
- Add `strip_mount_prefix(request: Request, prefix: str, child_app: Vertebra, *, handler_id: int | None = None, prior_root_path: str = "") -> tuple[Request, str]`:
  - Count non-empty path segments in `prefix` (`seg_count = len([s for s in prefix.strip("/").split("/") if s])`). Split `request.path.lstrip("/")` into segments to extract the concrete matched prefix (`concrete = "/" + "/".join(parts[:seg_count])` when `seg_count > 0` else `""`) and stripped child path (`stripped = "/" + "/".join(parts[seg_count:])` or `"/"` when no trailing segments remain), so `"/tenants/{tenant_id:int}"` strips `"/tenants/42/orders/9"` to `"/orders/9"` with `concrete = "/tenants/42"`.
  - Build a child `Request.from_parts(...)` matching live `src/rs/vertebra-py/src/request.rs:242-260` (which has NO `root_path` parameter and exposes `request.path_params`, NOT `raw_path_params`):
    - `Request.from_parts(request.method, f"{stripped}?{raw_query.decode('latin-1')}" if raw_query else stripped, body=request.body, request_id=request.request_id, handler_id=request.handler_id if handler_id is None else handler_id, headers=request.headers.asgi_items(), tls=request.scheme == "https", path_params=request.path_params or None, app=child_app, client=request.client, http_version=request.http_version)`
  - Compute `cumulative_root = f"{prior_root_path}{concrete}"`. When `cumulative_root` is non-empty, record `child.state["root_path"] = cumulative_root`. Return `(child, cumulative_root)`.
- Add `compile_flattened_mount_spec(entry: FlattenedMountRoute, *, resolve_middlewares: Callable[[Vertebra], tuple[MiddlewareCallable, ...]], build_exception_context: Callable[[Vertebra], ExceptionDispatchContext], executor: ThreadPoolExecutor | None = None, raise_server_exceptions: bool = False) -> HandlerSpec` (exported in `__all__`):
  - Leaf app is `leaf_app = entry.ancestors[-1].app`.
  - Resolve each ancestor's middleware stack via `resolve_middlewares(ancestor.app)` (calling `build_builtin_middlewares(..., rust_offload_active=False)` plus `ancestor.app.middleware` to preserve compression on `zipped`, CORS and AllowedHosts on `sub`, and user middleware on every ancestor) and each ancestor's `ExceptionDispatchContext` via `build_exception_context(ancestor.app)`.
  - Compile the leaf handler with `leaf_spec = compile_handler_spec(entry.child_callable, exception_context=leaf_ctx, raise_server_exceptions=raise_server_exceptions)`.
  - Determine whether prefix stripping and `Request` rebinding are required:
    - Required when ANY ancestor in `entry.ancestors` has non-empty resolved middlewares (built-in or user), custom `exception_handlers`, `before_send`/`after_exception` hooks, or custom `error_handler`; OR when the leaf handler inspects `Request`, `app`, or `State`.
    - When NOT required (for example a pure single-hop leaf handler `@get("/items/{item_id:int}") def item(item_id: int)` on a child app with zero built-in/user middleware and zero custom exception policy): return `leaf_spec` directly with zero `Request` construction overhead.
    - When required:
      1. Build `leaf_endpoint = _compile_worker_middleware_pipeline((), {entry.handler_id: leaf_spec}, leaf_ctx, executor)`. Raw returns (`str`, `bytes`, `dict`) run through `_apply_content_type` and `_coerce_middleware_response`, `sync_to_thread` leaves use `executor` (or `get_worker_executor()`), and leaf exceptions plus `leaf_ctx.before_send` execute normally. Streaming/special returns (`/sub/stream`, `/zip/stream`) emit `_WORKER_MW_SPECIAL` sentinels that ancestor CORS and compression middlewares inspect without buffering.
      2. Wrap `next_level = leaf_endpoint` from innermost ancestor to outermost ancestor (`for ancestor in reversed(entry.ancestors)`):
         - Build `level_pipeline = compile_middleware_chain(ancestor_mws, next_level) if ancestor_mws else next_level`.
         - Build an async step `async def _ancestor_step(req: Request, prior_root: str = "") -> Response`: calls `child_req, cumulative_root = strip_mount_prefix(req, ancestor.relative_prefix, ancestor.app, handler_id=entry.handler_id, prior_root_path=prior_root)` (setting `handler_id=entry.handler_id` so `leaf_endpoint` resolves `leaf_spec`), awaits `level_pipeline(child_req)` (forwarding `cumulative_root` to inner ancestor steps), and on `except Exception as exc:`:
           - Clears `_WORKER_MW_BG_TASKS.get()` (if not `None`) and `_WORKER_MW_SPECIAL.get()` (if not `None`), matching `src/py/vertebra/server/_vertebra_mount.py:171-176`.
           - Returns `cast("Response", await handle_exception_async(exc, child_req, ancestor_ctx, coerce_response=functools.partial(_coerce_middleware_response, type_encoders=ancestor_ctx.type_encoders, background_tasks=_WORKER_MW_BG_TASKS.get())))` so ancestor handlers (such as `sub_failure(request, exc)` on `sub_boom` and `sub_mwboom`) receive the stripped `Request` bound to `ancestor.app`.
      3. Wrap the outermost step in `async def _invoke_flattened(request: Request) -> Any`:
         - If `_WORKER_MW_SPECIAL.get() is not None` (root app has `app_middleware_pipeline` and `_run_worker_middleware_request` already installed `_WORKER_MW_SPECIAL` / `_WORKER_MW_BG_TASKS`): `return await outer_chain(request)` directly so root middleware (such as `root_mark`) observes the unstripped `request.path`, mutates the `Response` or streaming sentinel, and `_run_worker_middleware_request` unwraps and streams `special_raw` unbuffered.
         - If `_WORKER_MW_SPECIAL.get() is None` (root app has NO `app_middleware_pipeline`): install local `bg_tasks: list[Any] = []` and `special_slot: list[tuple[Response, Any, int]] = []` via `_WORKER_MW_BG_TASKS.set(bg_tasks)` and `_WORKER_MW_SPECIAL.set(special_slot)` in a `try ... finally` resetting both tokens (matching `_wrap_route_middleware_spec` at `src/py/vertebra/server/_handler_spec.py:1309-1337`):
           - Await `response: Any = await outer_chain(request)`.
           - If `special_slot and response is special_slot[-1][0]`: unwrap `sentinel_resp, special_raw, _ = special_slot[-1]` via `response = _merge_special_response_headers(special_raw, status_code=sentinel_resp.status, extra_headers=list(sentinel_resp.headers))` so `drive_native_batch` / `_await_async_item` dispatches streams unbuffered.
           - Else if `_is_background_response(response)`: coerce via `_coerce_middleware_response(response, request.request_id, status_code=leaf_spec.status_code, type_encoders=leaf_ctx.type_encoders, background_tasks=bg_tasks)`.
           - After resetting both tokens in `finally`, if `bg_tasks`: return `ensure_module("vertebra.framework.queues.background").BackgroundResponse(content=response, background=tuple(bg_tasks))`.
           - Return `response`.
      4. Return `HandlerSpec(has_params=leaf_spec.has_params, is_async=True, param_names=leaf_spec.param_names, invoker=_invoke_flattened, sync_to_thread=False, status_code=leaf_spec.status_code, content_type=_DEFAULT_CONTENT_TYPE, exception_context=None)` (keeping `_DEFAULT_CONTENT_TYPE` and `exception_context=None` so root dispatch does not double-apply leaf `content_type` or double-run leaf exception handlers).
- In `partition_batch`:
  - Check `if hid == DISCOVERY_HANDLER_ID:` explicitly: look up `_requested_document(request, discovery_documents)` using `normalize_request_path(request.path)`; append to `plan.discovery` if found, else `plan.unmatched` (404).
- In `dispatch_batch` async native batch assembly (`src/py/vertebra/server/_dispatch.py:426-492`):
  - Keep the existing `use_default_native = native_eligible and not has_custom_pipeline and not effective_ctx.type_encoders` check so routes with custom `type_encoders` continue using `_await_async_item` (`_apply_content_type`).
  - When `use_default_native`:
    - Read `ct = spec.content_type` and `raw_header = ct.raw_header`.
    - When `raw_header is not None or ct.encode is not None`: append `(req_id, coro, spec.status_code, request, raw_header, ct)` to `native_items`.
    - Otherwise (default JSON route with `raw_header is None and ct.encode is None`): keep the compact 4-tuple `(req_id, coro, spec.status_code, request)`.
  - On all three `_await_async_item(...)` calls (`src/py/vertebra/server/_dispatch.py:448-482`): pass `content_type=spec.content_type`.

### `src/py/vertebra/server/worker.py`

- Replace `submit_response` and `submit_response_raw` imports from `vertebra._vertebra` with imports from `vertebra.server._responses`.
- Remove `VERTEBRA_SLOT_SIZE`, `VERTEBRA_SLOTS`, and `VERTEBRA_BATCH_SIZE` env reads in `_setup_runtime` (`src/py/vertebra/server/worker.py:350-359`); call `init_transport(mode=transport_mode)`.
- In `_setup_runtime` (`src/py/vertebra/server/worker.py:362-398`), immediately after `compiled_handlers = compile_handler_table(...)` and BEFORE computing `has_async_handlers`, `has_sync_thread`, and `app_middleware_pipeline`:
  - Import `compile_flattened_mount_spec` from `vertebra.server._dispatch`.
  - When `isinstance(self._app_obj, Vertebra)`:
    - Call `_routes, _mounts, flattened = self._app_obj.ingress_route_table()`.
    - For each `flat_id, entry` in `flattened.items()`, compile via `compile_flattened_mount_spec(entry, resolve_middlewares=lambda app: _resolve_app_middlewares(app, rust_offload_active=False), build_exception_context=lambda app: _build_exception_context(app, getattr(app, "error_handler", None)), executor=None)` (letting `_compile_worker_middleware_pipeline` resolve `get_worker_executor()` lazily for any `sync_to_thread` leaf) and store `compiled_handlers[flat_id] = spec`.
- In `_process_native_batch` (`src/py/vertebra/server/worker.py:1147-1227`):
  - Apply the exact same `drive_native_batch` and `_await_async_item` forwarding as `_dispatch.py`:
    - Keep `if drive_native_enabled and not has_custom_pipeline and not effective_ctx.type_encoders:`.
    - When `spec.content_type.raw_header is not None or spec.content_type.encode is not None`: append `(req_id, coro, spec.status_code, req, spec.content_type.raw_header, spec.content_type)` to `async_native_items`; else append `(req_id, coro, spec.status_code, req)`.
    - Pass `content_type=spec.content_type` to all three `_await_async_item(...)` calls (lines 1191, 1203, and 1217).

## Edge Cases & Error Semantics

- Returning a `dict` from an async `-> str` route dispatched via `drive_native_batch` with `(req_id, coro, 200, req, raw_header, content_type)` invokes `content_type.encode(value, None)` -> raises `_UnrenderableMediaTypeError` -> returns HTTP `500` with `content-type: text/plain; charset=utf-8` (`#351`, `#354`).
- Returning a `str` from an async `-> str` route dispatched via `drive_native_batch` (both via `_dispatch.py` and `src/py/vertebra/server/worker.py::_process_native_batch`) applies `spec.content_type.raw_header` purely in Rust with ZERO Python wrapper coroutine frame (`#354`).
- Returning `None` from an async `MediaType.TEXT` route invokes `content_type.encode(None, None)` -> `b""` with `text/plain; charset=utf-8`, matching sync behavior.
- Async routes with route-level middleware (`_wrap_route_middleware_spec`) still apply `ResponseContentType` headers and body encoders now that the `if not base_is_async:` guard is removed.
- Nested `Vertebra` integration (`test_server_nested_vertebra.py`):
  - `zipped` (`/zip/big`) preserves `compression_config` (`content-encoding: gzip`/`br`).
  - `sub` preserves `cors_config`, `allowed_hosts_config`, `root_mark` (`x-root-mw: /sub/ping`), `sub_mark` (`x-sub-mw: /ping`), `sub_ping` (`"/ping"`), `sub_boom` and `sub_mwboom` (`sub_failure` -> `418` with `request.path` stripped and `request.app is sub`), `StaticFilesPlugin` assets, and `/sub/missing` (`sub_not_found` -> `404`).
  - Multi-level `/sub/deep/ping` preserves BOTH `sub` and `deep` middleware/CORS/AllowedHosts/exception policies in outer-to-inner order.
- Parameterized mount flattening (`/tenants/{tenant_id:int}` + `/orders/{order_id:int}`): `strip_mount_prefix` strips concrete `"/tenants/42"` by segment count (passing `path_params=request.path_params or None` without a `root_path` kwarg on `Request.from_parts`) so `request.path == "/orders/9"` and `request.state["root_path"] == "/tenants/42"`.
- Flattened streaming routes (`/sub/stream`, `/zip/stream`) work both with a root `app_middleware_pipeline` (reusing the outer `_WORKER_MW_SPECIAL` sentinel list) and without one (installing and unwrapping local `special_slot` and `bg_tasks` contextvars). Both paths deliver all 3 unbuffered chunks `[b"one", b"two", b"three"]` with ancestor CORS headers and without buffering compression.

## Public-Seam Test Blueprint

- Update existing `drive_native_batch` mock callers broken by 6-tuple emission for return-annotated async routes:
  - `src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py:294-312`: widen `driven` / `fake_drive_native_batch` to accept `4..=6` element tuples and unpack `req_id, coro, status_code, driven_req, *_ = driven[0]` (verifying the 5th element carries the compact `application/json` header).
  - `src/py/tests/unit/server/test_worker_exceptions.py:113-131`: widen `fake_drive_native_batch` to `Sequence[tuple[Any, ...]]` and unpack `req_id, coro, status, req, *_ = item` in both loops (lines 115 and 119).
  - `src/py/tests/unit/framework/test_response_content_type.py:259-293`: rewrite `test_worker_async_dispatch_returns_route_content_type` to assert `dispatch_batch` (and `worker._process_native_batch`) emits 6-tuples `(req_id, coro, 200, request, raw_header, content_type)` where awaiting `coro` returns the raw value (`"hi"`, `b"hi"`, `"a"`) with zero Python wrapper coroutine, `raw_header == _encode_content_type_header(expected_type)`, and running real Rust `drive_native_batch` submits the exact body and `("content-type", expected_type)` header.
- Extend `src/py/tests/unit/framework/test_response_content_type.py`:
  - Assert `_with_route_content_type` no longer exists on `vertebra.server._handler_spec`.
  - Verify async `-> str`, `MediaType.HTML`, `MediaType.TEXT` returning `None`, `MediaType.MESSAGEPACK` (with `type_encoders`), async routes with route middleware, and unrenderable `500` routes work across both `src/py/vertebra/server/_dispatch.py::dispatch_batch` and `src/py/vertebra/server/worker.py::_process_native_batch`.
- Extend `src/py/tests/unit/server/test_dispatch.py` and `test_worker.py`:
  - Verify `DISCOVERY_HANDLER_ID` batch request serves from `discovery_documents` (including `304 If-None-Match` with SHA-256 ETag) and `requests_discovery_document` is removed from `_dispatch.py`.
  - Verify `Worker._setup_runtime` calls `init_transport(mode=...)` with zero sizing kwargs and compiles flattened mounted `Vertebra` handlers into `compiled_handlers` prior to `app_middleware_pipeline` construction.
  - Verify `compile_flattened_mount_spec` works for `-> str` with ancestor middleware (`sub_mark` calling `response.append_header`), streaming returns both with and without root `app_middleware_pipeline`, `sync_to_thread` leaves, ancestor exception clearing of `_WORKER_MW_SPECIAL`/`_WORKER_MW_BG_TASKS`, and parameterized mount `request.state["root_path"] == "/tenants/42"`.
- Run `src/py/tests/integration/server/test_server_nested_vertebra.py` (embedded and SHM, against the `vertebra-server` binary built in `ch01:t16`) verifying flattened routes preserve root middleware, ancestor built-ins (`compression_config`, `cors_config`, `allowed_hosts_config`), child middleware, multi-level `/sub/deep`, 3-chunk unbuffered `/sub/stream` and `/zip/stream`, child exceptions, static files, child `404`, and `request.path` / `request.app`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_dispatch.py src/py/vertebra/server/worker.py src/py/tests/unit/framework/test_response_content_type.py src/py/tests/unit/server/test_worker_exceptions.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
uv run --no-sync mypy src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_dispatch.py src/py/vertebra/server/worker.py
uv run --no-sync pytest src/py/tests/unit/framework/test_response_content_type.py src/py/tests/unit/server/test_dispatch.py src/py/tests/unit/server/test_worker.py src/py/tests/unit/server/test_worker_exceptions.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py -q --tb=short
uv run --no-sync pytest src/py/tests/integration/server/test_server_nested_vertebra.py -q --tb=short
```

## Acceptance Criteria

- `_with_route_content_type` is deleted, `_attach_route_content_type` preserves `ResponseContentType` metadata without async wrapping, and `_wrap_route_middleware_spec` applies `_apply_content_type` to async routes.
- Both `src/py/vertebra/server/_dispatch.py::dispatch_batch` and `src/py/vertebra/server/worker.py::_process_native_batch` forward `spec.content_type.raw_header` + `spec.content_type` to `drive_native_batch` (preserving `not effective_ctx.type_encoders`) and `content_type=spec.content_type` to `_await_async_item`, and `test_worker_exceptions.py`, `test_dispatch_exceptions_and_guards.py`, and `test_response_content_type.py` pass against the 6-tuple contract.
- `strip_mount_prefix` and `compile_flattened_mount_spec` in `_dispatch.py` pass `path_params=request.path_params or None`, record concrete `root_path` in `child.state["root_path"]`, execute leaves through `_compile_worker_middleware_pipeline`, clear `_WORKER_MW_BG_TASKS` / `_WORKER_MW_SPECIAL` on ancestor exception fallback, handle local contextvars when root has no `app_middleware_pipeline`, and pass all `test_server_nested_vertebra.py` assertions including `/sub/stream` and `/zip/stream`.
- `requests_discovery_document` and `_route_matcher` imports are gone from `_dispatch.py`, `VERTEBRA_SLOT_SIZE`/`VERTEBRA_SLOTS`/`VERTEBRA_BATCH_SIZE` are gone from `worker.py`, and zero legacy submit imports remain in `_dispatch.py` or `worker.py`.
- All targeted Ruff, Mypy, unit, and nested integration tests pass.

## Notes & Discoveries

- Remember that `test_worker.py`, `test_worker_exceptions.py`, and `test_dispatch_exceptions_and_guards.py` monkeypatch `worker.submit_response`, `worker.submit_response_raw`, `_dispatch.submit_response`, and `_dispatch.submit_response_raw`; importing those delegates from `vertebra.server._responses` keeps every monkeypatch intact.
- Installed `litestar==2.25.0` returns `application/json` for `Literal["a", "b"]`, whereas `_attach_route_content_type` aligns with Litestar v3 `#5198` / `#5343` (inferring `text/plain; charset=utf-8` for all-`str`/`bytes` `Literal` and unwrapping PEP 695 `TypeAliasType`). `Literal["a", "b"]` was moved out of the Litestar 2.x parity case list into dedicated `test_literal_and_type_alias_content_type` coverage in `src/py/tests/unit/framework/test_response_content_type.py`.
- Until `ch01:t19` updates `src/py/vertebra/_vertebra.pyi`, `_dispatch.py` and `worker.py` bind `DISCOVERY_HANDLER_ID` / `normalize_request_path` via `cast("Any", _native_ext)` and cast 6-tuple `drive_native_batch` lists so mypy and pyright stay clean.
- Upstream `ch01:t16` caveat observed during verification: `test_server_nested_vertebra.py::test_nested_vertebra_http[embedded]`, `test_nested_vertebra_http[shm]`, and `test_mount_shadows_parent_catch_all_at_its_prefix` all pass (HTTP/1.1 + HTTP/2 when loopback proxy env vars are unset), while `test_mount_and_parent_routes_share_a_prefix` fails at `vertebra-server` startup with `Error: Conflict { with: "/{slug}" }` because `Vertebra.ingress_route_table()` (`src/py/vertebra/framework/_app.py`, owned by `ch01:t16`) flattens overlapping child routes (`GET /admin` and root-mounted `GET /{rest:path}`) alongside parent `GET /admin` and `GET /{slug}`. Recorded in `.agents/bundles/knowledge/domains/server/server-runtime-limitations.md`.
