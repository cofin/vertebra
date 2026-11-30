---
type: Task
id: "ch03-exceptions-and-problem-details:t05"
chapter_id: ch03-exceptions-and-problem-details
title: "Precompiled guard bindings and centralized native catch-block handling in _dispatch.py"
description: "Precompile guard dependency and parameter bindings inside request DI scope, upgrade _AsyncErrorStub with method and path, apply before_send hooks on normal responses, and route all silent catch blocks in _dispatch.py through _exception_policy."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch03-exceptions-and-problem-details:t03"
  - "ch03-exceptions-and-problem-details:t04"
read_set:
  - "src/py/vertebra/server/_exception_policy.py:1-220"
  - "src/py/vertebra/framework/params.py::RequestParams"
  - "src/py/vertebra/framework/di/_context.py::DIContext"
  - "src/py/vertebra/server/_dispatch.py:124-215"
  - "src/py/vertebra/server/_dispatch.py:225-290"
  - "src/py/vertebra/server/_dispatch.py:390-575"
  - "src/py/vertebra/server/_dispatch.py:678-785"
  - "src/py/vertebra/server/_dispatch.py:956-1285"
  - "src/py/vertebra/server/_dispatch.py:1570-1670"
files:
  - src/py/vertebra/server/_dispatch.py
tests:
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
estimated_loc: 260
plan_revision: 1
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:04:00Z"
updated_at: "2026-11-30T17:04:00Z"
sources:
  - id: vtb-dispatch
    resource: "src/py/vertebra/server/_dispatch.py::compile_handler_spec"
    title: "Handler compilation, guard evaluation, and batch dispatch catch blocks"
  - id: research-dossier
    resource: ".agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md"
    title: "Five silent native catch blocks and guard precompilation findings"
tags:
  - dispatch
  - guards
  - exceptions
  - hot-path
commit: 448f508d
---

# Precompiled guard bindings and centralized native catch-block handling in _dispatch.py

## Objective & Scope Boundary

Eliminate per-request guard signature inspection in `src/py/vertebra/server/_dispatch.py` by precompiling guard dependency and parameter plans at handler compilation time and executing them inside the active `request` DI scope. Route `build_error_response`, `_invoke_sync_handler`, `_invoke_async_handler`, `_await_async_item`, and every silent catch block in `dispatch_batch` through `vertebra.server._exception_policy`, upgrade `_AsyncErrorStub` with `method` and `path`, and wire `before_send` hooks on normal responses without slowing down the default hook-free fast path.

**Out of scope**:
- `Worker.__init__` and `Worker._process_batch` catch blocks (owned by `t06`).
- Rust `drive_native_batch` / `log_app_exception` (owned by `ch04-vtb-run-logging-and-runtime`).

## Bounded Read Manifest

- `src/py/vertebra/server/_exception_policy.py:1-220` — `ExceptionDispatchContext`, `handle_exception_sync`, `handle_exception_async`, `apply_before_send_sync`, `apply_before_send_async`.
- `src/py/vertebra/framework/params.py::RequestParams` — `ParamDeclaration`, `compile_request_params`, and `RequestParams` from `ch02:t02`.
- `src/py/vertebra/framework/di/_context.py::DIContext` — `DIContext` and `solve_sync_fast` from `ch02:t04`.
- `src/py/vertebra/server/_dispatch.py:124-215` — `_AsyncErrorStub` and `HandlerSpec` (after `ch02:t07` removes legacy `_CompiledParamPlan`).
- `src/py/vertebra/server/_dispatch.py:225-290` — `compile_handler_spec` guard and parameter inspection loop.
- `src/py/vertebra/server/_dispatch.py:390-575` — compiled sync/async invokers and `build_error_response`.
- `src/py/vertebra/server/_dispatch.py:678-785` — `_invoke_sync_handler`, `_invoke_async_handler`, `_await_async_item`.
- `src/py/vertebra/server/_dispatch.py:956-1285` — `dispatch_batch` buffered and `async_mode=True` catch blocks.
- `src/py/vertebra/server/_dispatch.py:1570-1670` — legacy `_resolve_security_context_*` and `_enforce_guards_*`.

## Symbol & Signature Contracts

### Precompiled Guard Bindings (`src/py/vertebra/server/_dispatch.py`)

- **Structs `_GuardArg` & `_GuardPlan`**:
  ```python
  class _GuardArg(msgspec.Struct, frozen=True, gc=False):
      kind: Literal["request", "route", "state", "app", "security_context", "principal", "param", "di"]
      key: Any = None
      has_default: bool = False
      default: Any = None

  class _GuardPlan(msgspec.Struct, frozen=True, gc=False):
      guard: Callable[..., Any]
      is_security_guard: bool = False
      is_async: bool = False
      args: tuple[_GuardArg, ...] = ()
      security_ctx_di_key: Any = None
      principal_di_key: Any = None
  ```
- **Function `_compile_guard_plans(...) -> tuple[tuple[_GuardPlan, ...], list[ParamDeclaration], list[Any]]`**:
  - Runs ONCE inside `compile_handler_spec` (never per request) and aligns directly with `ch02:t07`'s `RequestParams` and `DIContext`.
  - For a `Guard` instance: pre-resolves whether `SecurityContext` or `Principal` exists in the route's `DIRegistry` (from `ch02`) and stores `security_ctx_di_key` / `principal_di_key` plus `is_async` when that provider's subgraph is async.
  - Accepted callable guard signatures:
    1. Zero-arg: `def guard() -> bool | None`.
    2. Litestar-style positional `(request)` or `(request, route)`: permitted even when unannotated, binding the first arg to `request` and the second to the bound `Route` / `HandlerInfo`.
    3. Typed framework seed annotations: `Request`, `Route`, `Vertebra`, `State`, `SecurityContext`, `Principal`.
    4. Explicit parameter markers (`FromPath`, `FromQuery`, `FromHeader`, `FromCookie`, `Parameter`): collected as `ParamDeclaration` entries and merged into the route's single `compile_request_params(...)` call so guard + provider + handler conflicts raise `ParamConflictError` at startup (REQ-07), with each `"param"` arg reading from the shared validated dict.
    5. Explicit DI markers (`Dependency`, `NamedDependency[T]`, `TypeDependency[T]`): validated against the route's `DIRegistry` (`app` or `request` scope only). Reject guards requesting `handler`-scoped providers at compile time with `DIScopeError` / `CaptiveDependencyError`.
    6. Any other unannotated parameter beyond positional `(request)` / `(request, route)` raises `ImproperConfigurationError` / `DIRegistrationError` at compile time.
  - Sets `has_async_guards = any(gp.is_async for gp in guard_plans)`.
- **Execution inside `request` DI scope**:
  - Replace per-request `inspect_callable_bindings(guard)` calls in `_enforce_guards_sync` and `_enforce_guards_async` with iteration over `tuple[_GuardPlan, ...]`.
  - Guards execute inside the `request`-scoped `DIContext` (or `DIContext.solve_sync_fast` on generator-free sync routes) using the route's shared `RequestParams` output. Dependencies resolved by a guard are reused by the route handler, and generator cleanups run on both success and rejection.
  - Returning `False` from a guard raises `PermissionDeniedError(f"Guard {guard_name} rejected request")` (subclassing `PermissionDeniedException` -> 403, zero traceback).

### `HandlerSpec`, `_AsyncErrorStub`, and Centralized Exception Handling

- **Upgrade `_AsyncErrorStub`**:
  ```python
  class _AsyncErrorStub(msgspec.Struct, frozen=True, gc=False):
      request_id: int
      method: str = "-"
      path: str = "-"
  ```
  - Copies `method` and `path` strings before `await` so `BatchSnapshot` stays unpinned across suspension while unmapped 500 logs and debug responses retain full request context.
- **Extend `HandlerSpec`**:
  - Remove `cache_hash=True` from `HandlerSpec` (`class HandlerSpec(msgspec.Struct, frozen=True, gc=False):`) because `ExceptionDispatchContext` contains mapping fields (`exception_handlers`, `type_encoders`) and zero callers hash `HandlerSpec`.
  - Add `exception_context: ExceptionDispatchContext | None = None` (built during `compile_handler_spec` from `bound_route.exception_handlers` plus `__vertebra_app_hooks__` attached by `Vertebra.add_route` in `t03`). Do NOT add a separate `has_async_exception_hooks` field on `HandlerSpec`; branch on `effective_ctx.has_async_exception_hooks` and `effective_ctx.has_async_before_send` instead.
- **Flattened `spec.invoker` & safe `drive_native_batch` dispatch**:
  - Keep `compile_handler_spec`'s `spec.invoker` completely flattened (no outer coroutine wrapper inside `compile_handler_spec`), preserving `assert coro.__qualname__ == handler.__qualname__` in `src/py/tests/unit/server/test_asgi.py:797`.
  - Restrict `use_drive_native` (`_dispatch.py:1162`) to `use_native_batch_submit and error_handler is None and getattr(scheduler, "size", 1) == 1 and not effective_ctx.has_custom_pipeline`. Whenever `exception_handlers`, `after_exception`, `before_send`, `debug=True`, or `error_handler` is active on either dispatch or route context, route async handlers through `_await_async_item` passing the real `request` (`err_target = request`) so custom handlers, hooks, and `create_debug_response` `Accept` negotiation receive full headers, query, path params, and body.
  - On the remaining hook-free, handler-free, `debug=False` `drive_native_batch` path, wrap `coro` only at the dispatch submission site with helper `_guard_native_coro(coro, _AsyncErrorStub(req_id, getattr(request, "method", "-"), getattr(request, "path", "-")), effective_ctx)` (reusable from `worker.py` in `t06`):
    ```python
    async def _guard_native_coro(
        coro: Any,
        stub: _AsyncErrorStub,
        ctx: ExceptionDispatchContext,
    ) -> Any:
        try:
            return await coro
        except Exception as exc:
            return await handle_exception_async(exc, stub, ctx, vr_cls=Response)
    ```
    This returns a `Response` directly to `drive_native_batch` (which natively serializes `Response` in `asgi.rs:2164`), ensuring bare `HTTPException` (4xx), `ParamValidationError`, `msgspec.ValidationError`, and unmapped 500 crashes follow `_exception_policy` without hitting Rust's 500-only fallback or double-logging via `log_app_exception`.
- **Centralize `build_error_response` and every catch block in `_dispatch.py`**:
  - Update `build_error_response(exc, request, error_handler=None, vr_cls=Response, *, exception_context=None)` to delegate to `handle_exception_sync(exc, request, resolved_ctx, vr_cls=vr_cls, coerce_response=_coerce_response)`.
  - Remove the premature `log.exception(...)` lines in `_invoke_sync_handler` (`689`) and `_invoke_async_handler` (`730`) so mapped `< 500` errors stop emitting tracebacks; route `_invoke_sync_handler` through `handle_exception_sync` and `_invoke_async_handler` through `handle_exception_async`.
  - Compute `dispatch_ctx = (exception_context or ExceptionDispatchContext()).with_overrides(error_handler=error_handler)` once per `dispatch_batch` call, and per-route `effective_ctx = dispatch_ctx.merge_route(spec.exception_context)`.
  - Route ALL previously silent catch blocks in `_dispatch.py` through `handle_exception_sync` / `handle_exception_async` with `effective_ctx`:
    - `_await_async_item` (`777-779`) -> `await handle_exception_async(...)`
    - `dispatch_batch` buffered async future/loop errors (`1020-1021`, `1026-1027`) -> `handle_exception_sync(...)`
    - `dispatch_batch` `async_mode=True` `sync_native` both branches (`1114-1116`, `1131-1133`) -> `handle_exception_sync(...)` (or schedule `handle_exception_async(...)` when `effective_ctx.has_async_exception_hooks` is `True`)
    - `dispatch_batch` `async_mode=True` `sync_thread` (`1155-1157`) -> `handle_exception_sync(...)` (or schedule `handle_exception_async(...)` when `effective_ctx.has_async_exception_hooks` is `True`)
    - `dispatch_batch` `async_mode=True` `async_native` pre-await invoker (`1171-1174`, `1187-1190`) -> `handle_exception_sync(...)` (or schedule `handle_exception_async(...)` when `effective_ctx.has_async_exception_hooks` is `True`)
    - `dispatch_batch` `async_mode=True` RSGI/WSGI fallback catch blocks (`1234-1236`, `1251-1253`, `1261-1263`) -> `handle_exception_async(...)` / `handle_exception_sync(...)`
  - Handle `partitioned.unmatched` consistently in BOTH buffered (`1064-1072`) and `async_mode=True` (`1265-1280`) paths:
    - Check whether `get_exception_handler(dispatch_ctx.exception_handlers, _SYNTHETIC_NOT_FOUND) is not None` (matching `404`, `NotFoundException`, `ClientException`, `HTTPException`, or `Exception`) or `bool(dispatch_ctx.before_send)` or `bool(dispatch_ctx.after_exception)`.
    - When true: route a synthetic `NotFoundException()` through `handle_exception_async` (scheduled in `async_mode=True`, or awaited on `loop` in buffered mode) when `dispatch_ctx.has_async_exception_hooks` is `True`, and through `handle_exception_sync` otherwise.
    - When false: keep the existing fast `404` `b"not found"` / `vr_cls.error(404, req_id)` path.
  - Accept optional `exception_context: ExceptionDispatchContext | None = None` parameter on `dispatch_batch(...)`.
  - When `effective_ctx.before_send` is non-empty, run `apply_before_send_async` (when `effective_ctx.has_async_before_send` is `True`) or `apply_before_send_sync` (otherwise) on successful responses before submission. When `before_send` is empty, preserve the raw fast path (`submit_batch_raw` / `submit_raw`) unchanged.

## Edge Cases & Error Semantics

- Sync route whose exception handler or `after_exception` hook is `async def`: happy path stays synchronous (`spec.is_async == False`), and when an exception is raised in `async_mode=True` with a `scheduler`/`loop`, dispatch schedules an async error task calling `handle_exception_async` and submitting the resulting response.
- Guard rejecting a request after resolving a `request`-scoped generator provider: generator teardown executes in `finally` before the 403 `Response` is submitted.
- `before_send` hook raising an exception on a normal response: caught and routed to `handle_exception_sync(..., run_before_send=False)` / `handle_exception_async(..., run_before_send=False)` so it cannot recurse infinitely.
- `dispatch_batch` called without `exception_context` and without `error_handler` (existing callers): constructs a default `ExceptionDispatchContext()` so `HTTPException` 4xx returns JSON without tracebacks and unmapped 500 crashes log once with full traceback.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Zero per-request guard signature inspection | Compiled route with custom callable guard invoked 5 times via `dispatch_batch` while monkeypatching `inspect.signature` to raise after compilation | All 5 requests succeed without calling `inspect.signature` per request |
| Guard `(request, route)`, `FromHeader`, & startup conflict | Callable guard accepting `(request, route)` and guard declaring `FromHeader[int]` matching vs conflicting with handler `FromHeader[str]` | `(request, route)` receives bound `Route`; matching header shares single extraction; conflicting header raises `ParamConflictError` at startup |
| Guard `handler`-scoped DI rejection | Guard requesting a `"handler"`-scoped DI provider | Raises `DIScopeError` / `CaptiveDependencyError` at `compile_handler_spec` |
| Guard + handler share `request`-scoped DI + generator teardown | Guard resolves `request`-scoped generator provider; test both allow and reject (`return False`) paths | Provider instantiated once per request (shared with handler when allowed) and generator cleanup runs on both allow and 403 rejection |
| Flattened `spec.invoker` + bare async `HTTPException` | `compile_handler_spec` on async route (`coro.__qualname__`) + bare async `NotFoundException` via `drive_native_batch` | `coro.__qualname__ == handler.__qualname__`; bare async 404 returns 404 JSON with 0 log records |
| `ParamValidationError` via `dispatch_batch` | Route with `Parameter(query="limit", le=10)` given `?limit=99` with default context and with `ProblemDetailsPlugin(enable_for_all_http_exceptions=True)` | Returns 400 JSON (or RFC 9457 `application/problem+json` 400) with 0 log records |
| Silent catch block regression: `_await_async_item` | Async native route raising `RuntimeError("boom")` in `dispatch_batch(async_mode=True)` | Submits 500 JSON; `caplog` has 1 `ERROR` record with `exc_info`, `method`, `path`, `request_id` |
| Silent catch block regression: `sync_native` (both native-batch and custom-submit branches) | Sync native route raising `RuntimeError("boom")` in `dispatch_batch(async_mode=True)` | Submits 500 JSON; `caplog` has 1 `ERROR` record with `exc_info` |
| Silent catch block regression: `sync_thread` | `sync_to_thread=True` route raising `RuntimeError("boom")` in `dispatch_batch(async_mode=True)` | Submits 500 JSON; `caplog` has 1 `ERROR` record with `exc_info` |
| Silent catch block regression: `async_native` pre-await invoker | Sync-to-coro async route whose guard/param extraction raises `RuntimeError("boom")` before returning coroutine | Submits 500 JSON; `caplog` has 1 `ERROR` record with `exc_info` |
| 4xx `HTTPException` & guard rejection zero traceback | Sync and async routes raising `NotFoundException("gone")` or failing guard (`403`) | Returns 404/403 JSON; `caplog` has 0 records |
| `before_send` normal + error responses | App with sync `before_send` + unrelated async exception handler | Sync `before_send` runs inline on 200 without event loop; header appears on 200 and 404; hook-free routes still use raw fast path |
| `partitioned.unmatched` 404 + `before_send` | Unknown `handler_id` in `dispatch_batch` (both buffered and `async_mode=True`) with sync/async 404 handler, `ProblemDetailsPlugin`, and `before_send` | Emits mapped 404 / RFC 9457 JSON with `before_send` header applied and 0 tracebacks |
| `debug=True` and hierarchical `exception_handlers` via `dispatch_batch` | Route override + `debug=True` async crash with `Accept: text/plain` | Route handler runs with real `Request`; debug `text/plain` traceback returned on unmapped 500 |

## Verification

- Initial: `uv run --no-sync pytest src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py -q` fails on silent catch blocks and per-request guard inspection.
- Final: `uv run --no-sync pytest src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -q && make lint-py` exits `0`.

## Acceptance Criteria

- [ ] Maps to `CH03-R5` (`REQ-09`).
- [ ] Guard bindings are precompiled once in `compile_handler_spec` and execute inside the request DI scope with zero per-request signature inspection.
- [ ] Every catch block in `src/py/vertebra/server/_dispatch.py` routes through `_exception_policy`, logging unmapped 500 crashes once with `method`/`path`/`request_id` and suppressing tracebacks for mapped `< 500` errors.
- [ ] `before_send` runs on both successful and error responses when configured without slowing down hook-free routes.
- [ ] Tests pass and `make lint-py` is clean.

## Notes & Discoveries

- Upgrading `_AsyncErrorStub` with `method: str` and `path: str` keeps `BatchSnapshot` completely unpinned across `await` while restoring request context in async error logs.
- `_GuardPlan.security_ctx_di_key` and `principal_di_key` are compiled and feed the route's DI key set, but `Guard` instances still resolve their `SecurityContext` through `_resolve_security_context_sync` / `_resolve_security_context_async`. Those helpers do dictionary lookups only, with zero signature inspection.
- Callable guards bind the first two parameters to `request` and `route` whenever they carry no DI marker, framework seed type, or explicit parameter marker, including annotated ones such as `request: Any`. This keeps existing one-argument guards working. A guard typed `SecurityContext` or `Principal` now receives that object instead of the request.
- A guard that asks for `Principal` with no default and no `| None` rejects an unauthenticated request with 403 instead of raising a 500.
- Guards with explicit parameter markers run after request parameter validation on the sync fast path, so a request that fails both returns 400. Guards without parameter markers keep running first.
- `before_send` skips handler results that `_is_potential_special_return` flags (tuples, streams, Arrow cursors, storage responses, foreign response objects) in `async_mode=True`; those keep their existing submission path.
- `_resolve_exception_context` memoizes merged contexts on object identity (512 entries, cleared when full) so routes with hooks do not rebuild a context per request.
- `_exception_policy._coerce_with_callback` calls `inspect.signature(coerce_response)` on every error response. The success path has zero signature inspection; the error path still has one call, owned by `t04`.
- The default `drive_native_batch` path now wraps each coroutine in `_guard_native_coro` and reads `request.method` and `request.path` per request. No benchmark was run for this change.
- Unmatched 404s reach app-level handlers and hooks only when the caller passes `exception_context` to `dispatch_batch`; `Worker` does that in `t06`.
- `handle_exception_sync` is the default for WSGI mount errors, so async exception handlers on that path run through `asyncio.run` on the calling thread.
- Verification ran with `.venv/bin/python -m pytest` and the `.venv/bin` linters because `uv run` could not write its cache in the sandbox. `make lint` was not run as a whole.
