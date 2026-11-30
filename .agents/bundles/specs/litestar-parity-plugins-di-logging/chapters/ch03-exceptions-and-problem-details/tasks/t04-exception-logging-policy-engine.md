---
type: Task
id: "ch03-exceptions-and-problem-details:t04"
chapter_id: ch03-exceptions-and-problem-details
title: "Single-source-of-truth exception logging policy and hook execution engine"
description: "Implement ExceptionDispatchContext, single-source-of-truth traceback classification, structured plain-traceback logging, and sync/async exception, after_exception, and before_send execution in vertebra.server._exception_policy."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-exceptions-and-problem-details:t01"
read_set:
  - "src/py/vertebra/framework/_exceptions.py:1-140"
  - "src/py/vertebra/framework/params.py::ParamValidationError"
  - "src/py/vertebra/server/_dispatch.py:540-622"
  - "src/py/vertebra/telemetry/otel.py:1-80"
  - "src/py/vertebra/_vertebra.pyi:354-392"
files:
  - src/py/vertebra/server/_exception_policy.py
tests:
  - src/py/tests/unit/server/test_exception_policy.py
estimated_loc: 245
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
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:02:00Z"
sources:
  - id: research-dossier
    resource: ".agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md"
    title: "Single-source-of-truth exception logging policy"
  - id: vtb-dispatch
    resource: "src/py/vertebra/server/_dispatch.py::build_error_response"
    title: "Existing error response coercion and legacy error_handler"
tags:
  - exceptions
  - logging-policy
  - hooks
  - server
commit: 713518f2
---

# Single-source-of-truth exception logging policy and hook execution engine

## Objective & Scope Boundary

Create `src/py/vertebra/server/_exception_policy.py` as the single centralized exception resolution, hook execution, and traceback logging engine for native Vertebra dispatch. Drive traceback suppression solely from `exception_handlers` and `ProblemDetailsConfig` mappings with zero duplicate `disable_stack_trace` lists.

**Out of scope**:
- Wiring `_exception_policy.py` into `_dispatch.py` and `worker.py` catch blocks (owned by `t05` and `t06`).
- CLI formatter or Rust `log_app_exception` changes (owned by `ch04-vtb-run-logging-and-runtime`).

## Bounded Read Manifest

- `src/py/vertebra/framework/_exceptions.py:1-140` — `HTTPException`, `ValidationException`, `WebSocketException`, `get_exception_handler`, `create_exception_response`, `create_debug_response`.
- `src/py/vertebra/framework/params.py::ParamValidationError` — `ParamValidationError` (`status_code = 400`, `errors: tuple[dict[str, Any], ...]`) from `ch02:t02`.
- `src/py/vertebra/server/_dispatch.py:540-622` — existing `build_error_response` legacy signature and `_coerce_response` coercion semantics.
- `src/py/vertebra/telemetry/otel.py:1-80` — active trace context lookup (when OpenTelemetry is active) for optional `trace_id`.
- `src/py/vertebra/_vertebra.pyi:354-392` — `Response` constructor and `request_id` attribute.

## Symbol & Signature Contracts

### Module `src/py/vertebra/server/_exception_policy.py`

- Logger: `log = logging.getLogger("vertebra.server.exceptions")`.
- **Struct `ExceptionDispatchContext(msgspec.Struct, frozen=True, gc=False)`**:
  ```python
  class ExceptionDispatchContext(msgspec.Struct, frozen=True, gc=False):
      exception_handlers: Mapping[int | type[Exception], ExceptionHandler] = msgspec.field(default_factory=dict)
      after_exception: tuple[AfterExceptionHookHandler, ...] = ()
      before_send: tuple[BeforeSendHookHandler, ...] = ()
      debug: bool = False
      error_handler: Callable[..., Any] | None = None
      type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None
      has_async_before_send: bool = False
      has_async_exception_hooks: bool = False
      has_custom_pipeline: bool = False
  ```
  - `__post_init__` computes all three boolean flags once via `msgspec.structs.force_setattr`:
    - `has_async_before_send`: `any(inspect.iscoroutinefunction(h) for h in self.before_send)`.
    - `has_async_exception_hooks`: `has_async_before_send` or any `inspect.iscoroutinefunction` across `self.exception_handlers.values()`, `self.after_exception`, or `self.error_handler`.
    - `has_custom_pipeline`: `bool(self.exception_handlers or self.after_exception or self.before_send or self.debug or self.error_handler)`.
  - Helper method `with_overrides(self, *, exception_handlers=..., after_exception=..., before_send=..., debug=..., error_handler=..., type_encoders=...) -> ExceptionDispatchContext`: returns a new `ExceptionDispatchContext` merging overrides while recomputing all three boolean flags.
  - Helper method `merge_route(self, route_ctx: ExceptionDispatchContext | None) -> ExceptionDispatchContext`: when `route_ctx is None`, returns `self`. Otherwise merges `route_ctx.exception_handlers` over `self.exception_handlers` and takes non-empty `after_exception`, `before_send`, `type_encoders`, and `debug or route_ctx.debug` while preserving `self.error_handler`.
- **Function `classify_exception_logging(...)`**:
  ```python
  type ExceptionLogMode = Literal["none", "summary", "traceback"]

  def classify_exception_logging(
      exc: Exception,
      *,
      status_code: int,
      matched_handler: ExceptionHandler | None,
  ) -> ExceptionLogMode
  ```
  - Rules (single source of truth):
    1. If `isinstance(exc, WebSocketException)`: return `"none"`.
    2. If `matched_handler is not None`:
       - If `status_code < 500`: return `"none"`.
       - If `getattr(matched_handler, "__vertebra_log_traceback__", False)`: return `"traceback"`.
       - Return `"summary"`.
    3. If `isinstance(exc, HTTPException)`:
       - If `status_code < 500`: return `"none"`.
       - Return `"traceback"`.
    4. Return `"traceback"`.
- **Function `log_exception_event(...)`**:
  ```python
  def log_exception_event(
      exc: Exception,
      request: Any,
      *,
      status_code: int,
      mode: ExceptionLogMode,
      logger: logging.Logger = log,
  ) -> None
  ```
  - Extracts `method = getattr(request, "method", "-")`, `path = getattr(request, "path", "-")`, `request_id = getattr(request, "request_id", 0)`, and optional `trace_id = _extract_trace_id(request)` (from active OTel span or `x-trace-id` / `traceparent` header when present).
  - `"none"`: returns immediately without logging.
  - `"summary"`: calls `logger.error("Handled %s %s -> %d (%s: %s) [request_id=%s%s]", method, path, status_code, type(exc).__qualname__, exc, request_id, trace_suffix)` with zero `exc_info`.
  - `"traceback"`: calls `logger.error("Unhandled exception in %s %s -> %d [request_id=%s%s]", method, path, status_code, request_id, trace_suffix, exc_info=(type(exc), exc, exc.__traceback__))`.
- **Hook runners**:
  - `apply_before_send_sync(response: Any, request: Any, hooks: Sequence[BeforeSendHookHandler], *, vr_cls: Any = Response) -> Any`
  - `async def apply_before_send_async(response: Any, request: Any, hooks: Sequence[BeforeSendHookHandler], *, vr_cls: Any = Response) -> Any`
  - Runs each `hook(response, request)` in registration order; if a hook returns a non-`None` value, coerces it into a `Response` (preserving `request_id`) and passes it to the next hook.
- **Centralized exception entrypoints**:
  - `handle_exception_sync(exc: Exception, request: Any, ctx: ExceptionDispatchContext | None = None, *, vr_cls: Any = Response, coerce_response: Callable[..., Any] | None = None, logger: logging.Logger = log, run_before_send: bool = True) -> Any`
  - `async def handle_exception_async(exc: Exception, request: Any, ctx: ExceptionDispatchContext | None = None, *, vr_cls: Any = Response, coerce_response: Callable[..., Any] | None = None, logger: logging.Logger = log, run_before_send: bool = True) -> Any`
  - Execution pipeline:
    1. Normalize validation errors when unmapped:
       - If `isinstance(exc, ParamValidationError)` and `get_exception_handler(ctx.exception_handlers, exc)` is `None`: wrap as `ValidationException(detail=str(exc), extra=list(exc.errors))`.
       - Else if `isinstance(exc, msgspec.ValidationError)` and `get_exception_handler(ctx.exception_handlers, exc)` is `None`: wrap as `ValidationException(detail=str(exc))`.
       - Both resolve as HTTP 400 and match `400`, `ValidationException`, or `HTTPException` handlers without 500 traceback noise.
    2. Look up `matched_handler = get_exception_handler(ctx.exception_handlers, effective_exc)`.
    3. Invoke `matched_handler(request, effective_exc)` (awaiting in async mode; if a coroutine is returned in sync mode and no event loop is running on the thread, run via `asyncio.run`). If `matched_handler` itself raises `secondary_exc`, log `secondary_exc` once with `exc_info` and fall back to default 500 response (`create_debug_response` when `ctx.debug` else 500 JSON), skipping double logging of the primary exception.
    4. If no `matched_handler` and `ctx.error_handler` is set: invoke legacy `ctx.error_handler(request, effective_exc)` (falling back to `(effective_exc, request)` on `TypeError` for backward compatibility). Treat legacy `error_handler` as a matched handler for status classification.
    5. If still unhandled: call `create_exception_response(request, effective_exc, debug=ctx.debug, type_encoders=ctx.type_encoders, vr_cls=vr_cls)`.
    6. Coerce returned value to `Response` (setting `request_id`) and read `status_code = int(getattr(response, "status", 500))`.
    7. Classify via `classify_exception_logging(effective_exc, status_code=status_code, matched_handler=effective_matched)` and emit via `log_exception_event(...)` ONCE.
    8. Run each hook in `ctx.after_exception` sequentially (`hook(effective_exc, request)`), catching and logging any hook failure with `logger.exception(...)` without discarding `response`.
    9. If `run_before_send` and `ctx.before_send`: apply `before_send` hooks, catching and logging any failure inside `before_send` on an error response so an infinite error loop cannot occur.
    10. Return final `Response`.

## Edge Cases & Error Semantics

- `ParamValidationError` (from `ch02:t02`) and `msgspec.ValidationError` match an explicit user handler registered for their exact type directly. Without an explicit handler, `ParamValidationError` wraps into `ValidationException(detail=str(exc), extra=list(exc.errors))` and `msgspec.ValidationError` wraps into `ValidationException(detail=str(exc))` so `ProblemDetailsPlugin(enable_for_all_http_exceptions=True)` renders RFC 9457 400 Problem Details with zero tracebacks.
- Secondary exception inside an `exception_handlers` callback logs the handler crash with `exc_info` and returns a 500 response (or debug response when `debug=True`), still executing `after_exception` hooks cleanly.
- `after_exception` hook raising an error must NOT alter the error response returned to the client and must NOT prevent subsequent `after_exception` hooks from running.
- `before_send` hook returning `None` leaves the response untouched; returning a modified `Response` replaces it and preserves `request_id` when `response.request_id == 0`.
- If `handle_exception_sync` receives a coroutine while an event loop is running on the current thread, close the coroutine (`coro.close()`). Log a clear `RuntimeError` diagnostic and return a 500 fallback rather than hanging or leaking an unawaited coroutine.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Mapped `< 500` client error | `NotFoundException("missing")` or custom `ValueError` mapped to 422 | Returns 404/422 response; `caplog` has 0 records |
| `WebSocketException` | `WebSocketException(code=4403, reason="denied")` | `classify_exception_logging` returns `"none"`; `caplog` has 0 records |
| Mapped `>= 500` domain error (default) | `UpstreamTimeoutError` mapped in `exception_handlers` returning 503 | Returns 503; `caplog` has 1 `ERROR` record with `method`, `path`, `503`, `UpstreamTimeoutError`, `request_id`, and `record.exc_info is None` |
| Mapped `>= 500` domain error (opted in) | Same handler wrapped with `log_traceback_opt_in(..., log_traceback=True)` | Returns 503; `caplog` has 1 `ERROR` record with non-null `record.exc_info` |
| Unmapped 500 crash | `RuntimeError("db down")` with no handler | Returns 500 JSON (or debug JSON when `debug=True`); `caplog` has 1 `ERROR` record with `record.exc_info` and `method`/`path`/`request_id`/`trace_id` |
| `ParamValidationError` default & Problem Details | Unmapped `ParamValidationError("bad limit", errors=({"loc": "query.limit", "msg": "too large"},))` with default context and with `ProblemDetailsPlugin(enable_for_all_http_exceptions=True)` | Returns 400 JSON carrying `extra` list (or RFC 9457 `application/problem+json` 400) with 0 log records |
| `msgspec.ValidationError` default handling | Unmapped `msgspec.ValidationError("bad int")` | Returns 400 JSON `{"status_code": 400, ...}` with 0 log records |
| Precomputed async hook flags | `ExceptionDispatchContext(exception_handlers={500: async_handler}, before_send=(sync_hook,))` | `has_async_before_send is False`, `has_async_exception_hooks is True`, `has_custom_pipeline is True` |
| `after_exception` ordering & isolation | Two hooks where first raises `RuntimeError` | Second hook still runs, error is logged, client still receives original mapped response |
| `before_send` mutation & chaining | Two hooks adding headers / replacing body | Final response contains both mutations and preserves `request_id` |
| Async exception handler & async hooks | `handle_exception_async` with `async def` handler, `after_exception`, and `before_send` | All awaited cleanly and final response returned |
| Secondary failure inside exception handler | Handler for `KeyError` raises `ZeroDivisionError` | Returns 500 fallback (or debug response), logs `ZeroDivisionError` with `exc_info` |

## Verification

- Initial: `uv run --no-sync pytest src/py/tests/unit/server/test_exception_policy.py -q` fails before `_exception_policy.py` exists.
- Final: `uv run --no-sync pytest src/py/tests/unit/server/test_exception_policy.py -q && make lint-py` exits `0`.

## Acceptance Criteria

- [ ] Maps to `CH03-R4` (`REQ-09`).
- [ ] Single-source-of-truth traceback suppression matches all five rows of the chapter logging matrix with zero separate `disable_stack_trace` config lists.
- [ ] Sync and async exception handlers, `after_exception`, and `before_send` hooks execute in order with failure isolation.
- [ ] All tests pass and `make lint-py` is clean.

## Notes & Discoveries

- Keeping `_exception_policy.py` separate from `_dispatch.py` avoids circular imports between framework exceptions and batch dispatch and keeps each module focused and unit-testable.
- Importing `vertebra.framework.params` before `vertebra.framework.di` currently triggers a pre-existing circular import (`params.py` -> `di._core` -> `di.__init__` -> `di._registry` -> `params.ParamDeclaration`). `_exception_policy.py` avoids triggering this cycle by resolving `ParamValidationError` lazily via `sys.modules.get("vertebra.framework.params")` after checking `isinstance(exc, msgspec.ValidationError)`.
- Running full `make lint-py` currently reports 11 pre-existing mypy errors in 4 unrelated test files outside `t04` scope (`test_openapi_asyncapi_plugins.py`, `test_hotpath_dispatch_and_freethreaded.py`, `test_runner.py`, `test_queue_worker_and_scheduler.py`). All 639 files under `src/py/vertebra` plus `src/py/tests/unit/server/test_exception_policy.py` pass `ruff check`, `ruff format --check`, `mypy`, `pyright`, `check_extras.py`, and `check_package_metadata.py` with zero errors.
