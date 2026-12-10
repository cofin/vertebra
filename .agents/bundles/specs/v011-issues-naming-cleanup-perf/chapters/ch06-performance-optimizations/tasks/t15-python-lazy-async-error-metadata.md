---
type: Task
id: "ch06-performance-optimizations:t15"
chapter_id: ch06-performance-optimizations
title: "Defer _AsyncErrorStub and drop eager _guard_native_coro on default async native routes"
description: "Pass 4-tuple (req_id, coro, status_code, request) to drive_native_batch without _guard_native_coro when no custom pipeline or type_encoders apply, and attach static route error metadata to HandlerSpec for _await_async_item."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06-performance-optimizations:t07"
  - "ch06-performance-optimizations:t14"
read_set:
  - "src/py/vertebra/server/_handler_spec.py:84-145"
  - "src/py/vertebra/server/_dispatch.py:321-385"
  - "src/py/vertebra/server/worker.py:985-1025"
  - "src/py/vertebra/server/worker.py:1055-1070"
  - "src/py/vertebra/server/_responses.py:647-697"
  - "src/py/vertebra/server/_responses.py:766-836"
  - "src/py/vertebra/server/_exception_policy.py:57-90"
  - "src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py:280-320"
  - "src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py:350-420"
  - "src/py/tests/unit/server/test_exception_policy.py:820-860"
  - "src/py/tests/unit/server/test_worker_exceptions.py:105-145"
  - "src/py/tests/unit/server/test_worker_exceptions.py:225-266"
  - "src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py:430-460"
files:
  - src/py/vertebra/server/_handler_spec.py
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/worker.py
tests:
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
  - src/py/tests/unit/server/test_exception_policy.py
  - src/py/tests/unit/server/test_worker_exceptions.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
estimated_loc: 155
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-handler-spec
    resource: src/py/vertebra/server/_handler_spec.py
    title: "HandlerSpec compiled route metadata"
  - id: src-server-dispatch
    resource: src/py/vertebra/server/_dispatch.py
    title: "Request batch partitioning, middleware pipeline, and native dispatch"
  - id: src-server-worker
    resource: src/py/vertebra/server/worker.py
    title: "Worker batch loop and native async dispatch"
  - id: src-server-responses
    resource: src/py/vertebra/server/_responses.py
    title: "Lazy _format_default_native_error and _await_async_item"
  - id: src-exception-policy
    resource: src/py/vertebra/server/_exception_policy.py
    title: "ExceptionDispatchContext pipeline flags"
tags:
  - performance
  - dispatch
  - async
  - python
completed_at: 2026-12-10T01:14:45Z
blocked_reason: null
---

# Task t15: Defer `_AsyncErrorStub` and Drop Eager `_guard_native_coro` on Default Async Native Routes

## Objective & Scope Boundary

Complete `perf-13` (`REQ-18`) across `src/py/vertebra/server/_handler_spec.py` [^src-handler-spec], `src/py/vertebra/server/_dispatch.py` [^src-server-dispatch], and `src/py/vertebra/server/worker.py` [^src-server-worker]. Eliminate eager `_AsyncErrorStub` construction, `request.method`/`request.path` FFI reads, and `_guard_native_coro` wrappers on default async native routes while preserving exact error logs, status codes, `ValidationException.detail`, `type_encoders`, and `BatchSnapshot` drop behavior. Run after `t07` (shared files) and `t14` (Rust 4-tuple `drive_native_batch` lazy error delegation, which also follows `t11`).

## Bounded Read Manifest

- `src/py/vertebra/server/_handler_spec.py:84-145`: Inspect `HandlerSpec` fields and `compile_handler_spec` where `bound_route` is resolved.
- `src/py/vertebra/server/_dispatch.py:321-385`: Inspect `partitioned.async_native` scheduler check and `native_items`/`async_coros` loops.
- `src/py/vertebra/server/worker.py:985-1025`, `1055-1070`: Inspect `Worker._process_native_batch` building `async_native_items` and `async_coros`.
- `src/py/vertebra/server/_responses.py:647-697`, `766-836`: Inspect `_submit_background_response_async` and `_await_async_item` updated in `t14`.
- `src/py/vertebra/server/_exception_policy.py:57-90`: Confirm `ExceptionDispatchContext.__post_init__` excludes `type_encoders` from `has_custom_pipeline`.
- `src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py:280-320`, `350-420`, `src/py/tests/unit/server/test_exception_policy.py:820-860`, `src/py/tests/unit/server/test_worker_exceptions.py:105-145`, `225-266`, and `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py:430-460`: Inspect async exception, `_AsyncErrorStub`, and `fake_drive_native_batch` test harnesses.

## Symbol & Signature Contracts

Update `src/py/vertebra/server/_handler_spec.py` [^src-handler-spec]:

- Add two optional fields with defaults at the end of `HandlerSpec`:
  - `error_method: str | None = None`
  - `error_path: str | None = None`
- In `compile_handler_spec` (right after resolving `bound_route = _resolve_bound_route(handler, route)` around line 136):
  - When `bound_route is not None`, `bound_route.method` is a concrete HTTP verb (`bound_route.method != "ANY"`), and `"{" not in bound_route.path`, set `error_method=bound_route.method` and `error_path=bound_route.path` on `spec` via `msgspec.structs.replace`.

Update `src/py/vertebra/server/_dispatch.py` [^src-server-dispatch]:

- Update `native_items` annotation to `list[tuple[int, Any, int, Request]]`.
- Define the exact `drive_native_batch` eligibility rule in both the `if scheduler is None:` pre-check (`line 335`) and the dispatch loop (`line 354`):
  - `use_default_native = native_eligible and not effective_ctx.has_custom_pipeline and not effective_ctx.type_encoders`
  - Because `ExceptionDispatchContext.__post_init__` (`src/py/vertebra/server/_exception_policy.py:78-84`) [^src-exception-policy] excludes `type_encoders` from `has_custom_pipeline`, checking `not effective_ctx.type_encoders` guarantees routes with custom `type_encoders` route through `_await_async_item` so exception payloads use those encoders.
- In `dispatch_batch` (`lines 353-372`):
  - When `use_default_native` is `True`: append `(req_id, coro, spec.status_code, request)` directly to `native_items` with zero `request.method`/`request.path` FFI calls, zero `_AsyncErrorStub`, and zero `_guard_native_coro`. Rust `drive_native_batch` (`t14`) extracts `(method, path)` lazily only on failure or suspension.
  - Otherwise (`_await_async_item` path):
    - When `has_custom_pipeline` is `True`: pass `err_target=request`.
    - When `has_custom_pipeline` is `False` and `spec.error_method is not None and spec.error_path is not None`: pass `err_target=None, err_method=spec.error_method, err_path=spec.error_path` (zero FFI reads, zero `_AsyncErrorStub` on happy path, zero `BatchSnapshot` retention across `await`).
    - Otherwise (parameterized or raw `route=None` handler on `_await_async_item`): pass `err_target=_AsyncErrorStub(req_id, request.method, request.path)` so concrete path logging and immediate `Request` GC both hold.
- Remove unused `_guard_native_coro` import from `_dispatch.py` while keeping `_AsyncErrorStub` imported.

Update `src/py/vertebra/server/worker.py` [^src-server-worker]:

- Update `async_native_items` annotation at line 963 to `list[tuple[int, Any, int, Any]] | None = None`.
- In `Worker._process_native_batch` (`lines 997-1018`):
  - When `drive_native_enabled and not has_custom_pipeline and not effective_ctx.type_encoders`: append `(req_id, coro, spec.status_code, req)` directly to `async_native_items` with zero `_AsyncErrorStub` or `_guard_native_coro` overhead.
  - Otherwise: apply the identical `has_custom_pipeline` / static `spec.error_method` + `spec.error_path` / dynamic `_AsyncErrorStub` selection when appending `_await_async_item(...)`.
- Remove unused `_guard_native_coro` import from `worker.py` while keeping `_AsyncErrorStub` imported.

## Edge Cases & Error Semantics

- **Custom exception pipelines**: `exception_handlers`, `after_exception`, `before_send`, `debug=True`, and `error_handler` set `effective_ctx.has_custom_pipeline = True`. All of them pass the full `Request` into `_await_async_item`, preserving headers, method, path, and traceparent.
- **Custom `type_encoders` with default exception policy**: `ExceptionDispatchContext.__post_init__` leaves `has_custom_pipeline = False` when only `type_encoders` is configured. Checking `not effective_ctx.type_encoders` explicitly keeps those routes on `_await_async_item` so `HTTPException` extra payloads serialize with custom encoders rather than `_DEFAULT_EXCEPTION_CONTEXT`.
- **Synchronous invocation error before coroutine creation**: Exceptions raised synchronously inside `spec.invoker(request)` (`src/py/vertebra/server/_dispatch.py:349-352`, `src/py/vertebra/server/worker.py:989-996`) still pass the full `request` to `_submit_exception` identically.
- **No `BatchSnapshot` retention across `await`**: On `CoroStep.Yielded`, 4-tuple `drive_native_batch` copies `(&'static str, String)` before dropping `Request`. On `_await_async_item`, non-custom routes pass `err_target=None` with static strings or `_AsyncErrorStub`, keeping `weakref.ref(req)() is None` intact (`src/py/tests/unit/server/test_dispatch.py:639`).

## Public-Seam Test Blueprint

Update `src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py`:

- Update `test_native_batch_keeps_flat_invoker_and_maps_bare_async_http_exception` (`lines 282-318`): verify `fake_drive_native_batch` receives 4-tuple `(41, coro, 200, request)` carrying the raw handler coroutine (`coro.__qualname__ == missing.__qualname__`, no `_guard_native_coro` wrapper), and verify end-to-end real `drive_native_batch` maps `NotFoundException("gone")` to 404 JSON with zero error log records.
- Keep `test_unmapped_crash_submits_500_and_logs_once_with_request_context[await-async-item]` (`lines 352-417`) passing with `"GET"`, `"/boom"`, and `"request_id=9"` via lazy `HandlerSpec.error_method`/`error_path` (verifying zero eager `_AsyncErrorStub` allocation on successful static routes).
- Add a test verifying an async route with custom `type_encoders` (and default exception handlers) bypasses `drive_native_batch` and serializes custom types inside `HTTPException(extra=...)`.

Update `src/py/tests/unit/server/test_worker_exceptions.py`:

- Update `fake_drive_native_batch` (`lines 110-125`) to unpack 4-tuples `(req_id, coro, status, req)` and route raised `Exception` through `_format_default_native_error(exc, req_id, req.method, req.path)` so `test_hook_free_async_crash_is_guarded_inside_drive_native_batch` (`lines 227-265`) verifies exact 404/500 responses and `"/boom"` + `"request_id=33"` logging, and add an end-to-end test invoking real `drive_native_batch` without monkeypatching.

Update `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py`:

- Update `fake_drive_native_batch` (`lines 435-440`) to unpack `req_id, coro, status = item[:3]` cleanly for 4-tuple `async_native_items`.

Update `src/py/tests/unit/server/test_exception_policy.py`:

- Verify `_format_default_native_error(exc, request_id, method, path)` formats `HTTPException`, `ParamValidationError`, `PermissionDeniedError`, and generic `Exception` identically to `handle_exception_sync`, and verify `_normalize_validation_error` returns `"Validation failed"` when given a placeholder `"-"` stub.

## Verification

Run targeted dispatch, worker, exception, and hot-path tests, static checks, and the async batch microbenchmark:

```bash
uv run --no-sync pytest src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py src/py/tests/unit/server/test_exception_policy.py src/py/tests/unit/server/test_worker_exceptions.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_dispatch.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_dispatch.py src/py/vertebra/server/worker.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py src/py/tests/unit/server/test_exception_policy.py src/py/tests/unit/server/test_worker_exceptions.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
uv run --no-sync mypy src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_dispatch.py src/py/vertebra/server/worker.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py src/py/tests/unit/server/test_exception_policy.py src/py/tests/unit/server/test_worker_exceptions.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
uv run --no-sync pyright src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_dispatch.py src/py/vertebra/server/worker.py
uv run --no-sync python -c "from tools.benchmarks.micro import benchmark_dispatch_compiled_async_batch; print(benchmark_dispatch_compiled_async_batch(iterations=500))"
```

## Acceptance Criteria

- [ ] Default async native routes without `type_encoders` in `_dispatch.py` and `worker.py` pass `(req_id, coro, status_code, request)` directly to `drive_native_batch` with zero `_AsyncErrorStub` allocations, zero `request.method`/`request.path` FFI reads, and zero `_guard_native_coro` wrappers on the happy path.
- [ ] Static single-verb routes on `_await_async_item` use `HandlerSpec.error_method`/`error_path` with zero happy-path FFI calls or `_AsyncErrorStub` allocations while preserving exact `method`/`path` logs and `weakref.ref(req)() is None`.
- [ ] Routes with `effective_ctx.type_encoders` or `has_custom_pipeline` bypass unguarded `drive_native_batch` and preserve full encoder and hook behavior.
- [ ] All targeted pytest, Ruff, Mypy, and Pyright checks pass.

## Notes & Discoveries

- `benchmark_dispatch_compiled_async_batch` uses `@get("/bench/async")` with custom submit callbacks (`_await_async_item`), while production `Worker` uses `drive_native_batch`. Optimizing both paths eliminates happy-path error-stub overhead across benchmarks and production servers while keeping 100% log parity.

[^src-handler-spec]: `src/py/vertebra/server/_handler_spec.py` — HandlerSpec compiled route metadata.
[^src-server-dispatch]: `src/py/vertebra/server/_dispatch.py` — Request batch partitioning, middleware pipeline, and native dispatch.
[^src-server-worker]: `src/py/vertebra/server/worker.py` — Worker batch loop and native async dispatch.
[^src-server-responses]: `src/py/vertebra/server/_responses.py` — Lazy _format_default_native_error and _await_async_item.
[^src-exception-policy]: `src/py/vertebra/server/_exception_policy.py` — ExceptionDispatchContext pipeline flags.
