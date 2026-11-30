---
type: Chapter
flow_id: litestar-parity-plugins-di-logging
chapter_id: ch03-exceptions-and-problem-details
title: "HTTP Exceptions, Problem Details Plugin, and Dispatch Diagnostics"
description: "Implement the HTTPException hierarchy, hierarchical exception_handlers, built-in RFC 9457 ProblemDetailsPlugin, after_exception and before_send hooks, debug responses, precompiled guard bindings, single-source-of-truth traceback policy, and centralized logging across all five silent native catch blocks."
status: stable
state: completed
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch01-vertebra-app-plugins-and-cli
  - ch02-litestar3-di-and-params
replan_trigger: null
plan_revision: 1
plan_commit: a62dae6
state_revision: 1
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: 6d7a52db
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:02:00Z"
sources:
  - id: research-dossier
    resource: ".agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md"
    title: "Litestar Parity Research Dossier"
  - id: vtb-app
    resource: "src/py/vertebra/framework/_app.py::App"
    title: "Native application container, route registration, and lifecycle hooks"
  - id: vtb-router
    resource: "src/py/vertebra/framework/_router.py::Route"
    title: "Route, Router, and Controller hierarchical composition"
  - id: vtb-security
    resource: "src/py/vertebra/framework/security.py::PermissionDeniedError"
    title: "Security guard and PermissionDeniedError exception"
  - id: vtb-dispatch
    resource: "src/py/vertebra/server/_dispatch.py::build_error_response"
    title: "Native handler compilation, guard enforcement, and batch error dispatch"
  - id: vtb-worker
    resource: "src/py/vertebra/server/worker.py::Worker"
    title: "Worker loop native fast-path batch dispatch and error handling"
  - id: litestar-exc-pr
    resource: "https://github.com/litestar-org/litestar/pull/4610"
    title: "Litestar 3.0 PR #4610: Normalise exception handling"
tags:
  - exceptions
  - problem-details
  - rfc-9457
  - guards
  - dispatch
  - litestar-parity
---

# HTTP Exceptions, Problem Details Plugin, and Dispatch Diagnostics

<!-- truth: start -->
- Native Vertebra applications gain the Litestar-compatible `HTTPException` hierarchy, `WebSocketException`, hierarchical `exception_handlers` (exact status code then MRO across route, controller, router, and app), `after_exception` and `before_send` hooks, and plain-traceback `debug=True` responses without boxed Rich panels.[^litestar-exc-pr][^research-dossier]
- `PermissionDeniedError` subclasses both `PermissionDeniedException` and `PermissionError`, preserving existing security guard callers while participating in `HTTPException` 403 handling and RFC 9457 Problem Details.[^vtb-security]
- Built-in `ProblemDetailsPlugin` (`InitPlugin`), `ProblemDetailsConfig`, and `ProblemDetailsException` emit RFC 9457 `application/problem+json` payloads and register default handlers onto `AppConfig.exception_handlers` without overriding explicit user handlers.[^research-dossier]
- Exception mappings (`exception_handlers` and `ProblemDetailsConfig.exception_to_problem_detail_map`) drive traceback logging as the single source of truth. Mapped `< 500` errors and `WebSocketException` emit zero tracebacks. Mapped `>= 500` domain errors emit a one-line summary unless opted in, and unmapped 500 crashes log one plain Python traceback with request context.[^vtb-dispatch][^vtb-worker]
- Guard dependency and parameter bindings are precompiled during `compile_handler_spec` and run inside the request DI scope without per-request signature inspection. All five silent native catch blocks in `_dispatch.py` and `worker.py` route through the centralized exception policy.[^vtb-dispatch][^vtb-worker]
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Chapter Scope & Non-Goals

This chapter delivers root requirements `REQ-08` and `REQ-09` for the Python framework and native worker dispatch layers.

**In scope**:
- `HTTPException` base class, `ClientException`, `ServerException`, standard 4xx/5xx subclasses, `WebSocketException`, `WebSocketDisconnect`, `get_exception_handler`, `create_exception_response`, and `create_debug_response` in `src/py/vertebra/framework/_exceptions.py`.
- Aligning `PermissionDeniedError` in `src/py/vertebra/framework/security.py` with `PermissionDeniedException` (403) and `PermissionError`.
- Built-in RFC 9457 `ProblemDetailsException`, `ProblemDetailsConfig`, `create_problem_details_response`, and `ProblemDetailsPlugin(InitPlugin)` in `src/py/vertebra/framework/problem_details.py`, plus lazy re-exports in `vertebra.framework` and `vertebra`.
- Hierarchical `exception_handlers` merging on `Route`, `Router`, `Controller`, and `Vertebra`, plus `after_exception` and `before_send` hook storage from `AppConfig`.
- Single-source-of-truth exception logging policy and hook runner in `src/py/vertebra/server/_exception_policy.py`.
- Precompiled guard bindings inside request DI scope, upgraded `_AsyncErrorStub`, `before_send` response hooks, and fixing all five silent native hot-path catch blocks in `src/py/vertebra/server/_dispatch.py` and `src/py/vertebra/server/worker.py`.
- Updating OKF knowledge chapters (`routing-and-app.md`, `worker-and-protocols.md`) and user documentation (`docs/usage/routing-and-handlers.md`).

**Out of scope (owned by sibling chapters)**:
- `App` to `Vertebra` rename, `AppConfig` struct creation, and `InitPlugin` / `PluginRegistry` infrastructure (`ch01-vertebra-app-plugins-and-cli`).
- `Provider`, `DIRegistry`, `DIContext`, and unified `FromPath`/`FromQuery`/`FromHeader`/`FromCookie`/`JSONBody`/`MsgPackBody` parameter validation (`ch02-litestar3-di-and-params`).
- CLI logging flags, `StructuredFormatter`, `telemetry.LogHandler`, SHM/embedded worker logging bootstrap, Rust `tracing_subscriber` / `AccessLogger`, and PyO3 `log_app_exception` (`ch04-vtb-run-logging-and-runtime`).

### 1.2 Code Analysis & Seam Summary

| Area | Files Examined | Public Seam and Dependency Category |
| --- | --- | --- |
| Application & Hooks | `src/py/vertebra/framework/_app.py::App` | `Vertebra` consumes `AppConfig.exception_handlers`, `after_exception`, `before_send`, and `debug` from `ch01`; merges app-level `exception_handlers` into routes in `add_route`. |
| Routing Layers | `src/py/vertebra/framework/_router.py::Route` | `Route`, `Router`, `Controller`, and `@get/@post/@put/@delete/@patch` propagate `exception_handlers` inner-over-outer via `Route.with_context`. |
| Security Guards | `src/py/vertebra/framework/security.py::PermissionDeniedError` | `PermissionDeniedError` becomes a dual subclass of `PermissionDeniedException` and `PermissionError` so `SecurityContext.enforce` raises a 403 `HTTPException`. |
| Native Dispatch | `src/py/vertebra/server/_dispatch.py::compile_handler_spec` | Precompiles guard bindings (`_GuardPlan`) against `ch02` DI/params; routes `_await_async_item`, `_invoke_sync_handler`, `_invoke_async_handler`, and all `dispatch_batch` catch blocks through `_exception_policy.py`. |
| Worker Runtime | `src/py/vertebra/server/worker.py::Worker._process_batch` | Builds worker `ExceptionDispatchContext` from `Vertebra`; routes both silent catch blocks (`984-987`, `1035-1037`) through centralized exception handling. |
| Package Exports | `src/py/vertebra/framework/__init__.py`, `src/py/vertebra/__init__.py` | PEP 810 `__lazy_modules__` and PEP 562 lazy `_EXPORT_MAP` exports for exception classes and `ProblemDetailsPlugin`. |

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **CH03-R1 (`HTTPException` Hierarchy & `WebSocketException`)**: Provide `HTTPException(detail, status_code=500, headers=None, extra=None)`, `ClientException`, `ServerException`, standard 4xx/5xx subclasses, `WebSocketException(code=1000, reason="")`, `WebSocketDisconnect`, `get_exception_handler`, `create_exception_response`, and plain-traceback `create_debug_response` in `src/py/vertebra/framework/_exceptions.py`, and subclass `PermissionDeniedException` in `PermissionDeniedError`.
- **CH03-R2 (Built-in RFC 9457 `ProblemDetailsPlugin`)**: Provide `ProblemDetailsException`, `ProblemDetailsConfig`, `create_problem_details_response`, and `ProblemDetailsPlugin(InitPlugin)` in `src/py/vertebra/framework/problem_details.py` emitting `application/problem+json` payloads, supporting `enable_for_all_http_exceptions`, `exception_to_problem_detail_map`, `type_encoders`, `extra_headers`, and `log_traceback_for`, and expose all public exception and Problem Details symbols lazily from `vertebra.framework` and `vertebra`.
- **CH03-R3 (Hierarchical `exception_handlers` & `after_exception` / `before_send` Wiring)**: Support `exception_handlers` on `Vertebra`, `Router`, `Controller`, `Route`, and HTTP route decorators with inner-over-outer precedence, and capture plugin-mutated `exception_handlers`, `after_exception`, and `before_send` from `AppConfig` onto `Vertebra`.
- **CH03-R4 (Single-Source-of-Truth Exception Logging & Hook Engine)**: Implement `ExceptionDispatchContext`, `classify_exception_logging`, `log_exception_event`, `apply_before_send_sync`, `apply_before_send_async`, `handle_exception_sync`, and `handle_exception_async` in `src/py/vertebra/server/_exception_policy.py` with zero separate `disable_stack_trace` lists.
- **CH03-R5 (Precompiled Guard Bindings & `_dispatch.py` Catch-Block Fixes)**: Precompile guard dependency and parameter bindings once during `compile_handler_spec` and run guards inside the request DI scope with zero per-request signature inspection. Upgrade `_AsyncErrorStub` with `method` and `path`, run `before_send` on normal and error responses, and route every catch block in `src/py/vertebra/server/_dispatch.py` through `_exception_policy.py`.
- **CH03-R6 (`Worker` Exception Context & `_process_batch` Catch-Block Fixes)**: Build `ExceptionDispatchContext` in `Worker.__init__` from `Vertebra`, bypass `drive_native_batch` when custom exception handlers, hooks, or `debug=True` are active, and route both silent catch blocks in `Worker._process_batch` through the centralized exception policy.
- **CH03-R7 (Documentation & OKF Knowledge Alignment)**: Document `HTTPException`, hierarchical `exception_handlers`, `ProblemDetailsPlugin`, `after_exception`, `before_send`, precompiled guards, and single-source-of-truth traceback logging in OKF knowledge chapters and user docs.

### Concrete Contracts

#### Exception Hierarchy (`src/py/vertebra/framework/_exceptions.py`)

```python
type ExceptionHandler = Callable[[Any, Any], Any]
type ExceptionHandlersMap = dict[int | type[Exception], ExceptionHandler]
type AfterExceptionHookHandler = Callable[[Exception, Any], Any]
type BeforeSendHookHandler = Callable[[Any, Any], Any]
```

- `HTTPException(VertebraError)`: `status_code: int = 500`, `detail: str`, `headers: dict[str, str] | None`, `extra: dict[str, Any] | list[Any] | None`. When `detail` is `None` and no positional message is passed, `detail` defaults to `http.HTTPStatus(status_code).phrase` (falling back to `""` for non-standard status codes). Explicit `detail=""` is preserved. All JSON exception responses encode through `encode_json_bytes_with_encoders` in `vertebra.utils.serializers`.
- Subclasses:
  - `ClientException(HTTPException)` (`400`): `BadRequestException` (`400`), `ValidationException(BadRequestException)` (`400`), `NotAuthorizedException` (`401`), `PermissionDeniedException` (`403`), `NotFoundException` (`404`), `MethodNotAllowedException` (`405`), `NotAcceptableException` (`406`), `ConflictException` (`409`), `GoneException` (`410`), `LengthRequiredException` (`411`), `PreconditionFailedException` (`412`), `PayloadTooLargeException` (`413`), `UnsupportedMediaTypeException` (`415`), `UnprocessableEntityException` (`422`), `TooManyRequestsException` (`429`).
  - `ServerException(HTTPException)` (`500`): `InternalServerException` (`500`), `NotImplementedException` (`501`), `BadGatewayException` (`502`), `ServiceUnavailableException` (`503`), `GatewayTimeoutException` (`504`).
- `WebSocketException(VertebraError)`: `code: int = 1000`, `reason: str = ""` (with `detail` property/kwarg alias for `reason`), plus `WebSocketDisconnect(WebSocketException)`.
- `PermissionDeniedError(PermissionDeniedException, PermissionError)` in `src/py/vertebra/framework/security.py`: overrides `__new__` to forward a single positional message to `PermissionError.__new__` so keyword arguments (`detail=`, `headers=`, `extra=`) never trigger `OSError.__new__` `TypeError`.
- `get_exception_handler(exception_handlers, exc)`: checks `exc.status_code` first when `isinstance(exc, HTTPException)`, then walks `type(exc).__mro__` in order, returning `None` if unmatched.
- `log_traceback_opt_in(handler, *, log_traceback=True)`: stamps `__vertebra_log_traceback__ = bool(log_traceback)` on an exception handler callable so mapped `>= 500` domain errors can explicitly opt into full tracebacks.
- `create_debug_response(request, exc)`: formats stdlib `traceback.format_exception(type(exc), exc, exc.__traceback__)` (never Rich panels). Returns `text/plain; charset=utf-8` when `Accept` explicitly prefers `text/plain` over `application/json`, and `application/json` otherwise with keys `status_code`, `detail`, `exception_type`, `traceback`, and `request` (`method`, `path`, `request_id`).

#### RFC 9457 Problem Details (`src/py/vertebra/framework/problem_details.py`)

- `PROBLEM_DETAILS_MEDIA_TYPE = "application/problem+json"`.
- `ProblemDetailsException(HTTPException)`: accepts `detail: str = ""`, `status_code: int = 500`, `type_: str = "about:blank"`, `title: str | None = None`, `instance: str | None = None`, `headers: dict[str, str] | None = None`, `extra: dict[str, Any] | None = None`. `to_dict()` merges `extra` keys at the top level and writes authoritative RFC 9457 core members (`type`, `title`, `status`, plus optional `detail` and `instance`).
- `ProblemDetailsConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True)`: `enable_for_all_http_exceptions: bool = False`, `exception_to_problem_detail_map: dict[type[Exception], Callable[[Exception], ProblemDetailsException]]`, `type_encoders: dict[Any, Callable[[Any], Any]] | None = None`, `extra_headers: dict[str, str] | None = None`, `log_traceback_for: frozenset[type[Exception]] = frozenset()`.
- `ProblemDetailsPlugin(InitPlugin)`: implements `on_app_init(self, app_config: AppConfig) -> AppConfig` using `setdefault` so explicit user handlers in `app_config.exception_handlers` always take precedence.

#### Single-Source-of-Truth Logging Matrix (`src/py/vertebra/server/_exception_policy.py`)

| Exception Category | Matched Handler / Status | Log Output |
| --- | --- | --- |
| `WebSocketException` / `WebSocketDisconnect` | Any close code | None (zero traceback) |
| Mapped `< 500` or `ClientException` (`HTTPException` `< 500`, `PermissionDeniedError`, `ParamValidationError` -> 400, `msgspec.ValidationError` -> 400) | Handler matched or default `< 500` | None (zero traceback) |
| Explicitly mapped `>= 500` domain error (default) | Handler matched, `__vertebra_log_traceback__` falsy | Single-line `ERROR` summary (`method`, `path`, `status`, `exc_type`, `request_id`, optional `trace_id`), `exc_info=None` |
| Explicitly mapped `>= 500` domain error (opted in) | Handler matched, `__vertebra_log_traceback__` truthy | Single `ERROR` with plain Python `exc_info` and request context |
| Unmapped `500` crash or unmapped `ServerException` | No handler matched | Single `ERROR` with plain Python `exc_info` and request context (`method`, `path`, `request_id`, `status`, optional `trace_id`) |

### Task Dependency Architecture

```text
t01 (_exceptions.py, security.py, utils/serializers/{_json,__init__}.py)
 ├──> t02 (problem_details.py, framework/__init__.py, vertebra/__init__.py)
 ├──> t03 (_router.py, _app.py)
 └──> t04 (_exception_policy.py)
       ├── t03 + t04 ──> t05 (_dispatch.py: precompiled guards & catch blocks)
       └── t02 + t05 ──> t06 (worker.py: Worker exception context & catch blocks)
                          └──> t07 (OKF knowledge & user docs)
```

Every task edits a separate set of files; tasks `t02`, `t03`, and `t04` run concurrently after `t01`.

## 3. Documentation & OKF Knowledge Plan

- `[0/3 files documented]` Owned by `ch03-exceptions-and-problem-details:t07`:
  - `.agents/bundles/knowledge/domains/framework/routing-and-app.md`: document `HTTPException`, `WebSocketException`, hierarchical `exception_handlers`, `ProblemDetailsPlugin` / `ProblemDetailsConfig`, `after_exception`, and `before_send`.
  - `.agents/bundles/knowledge/domains/server/worker-and-protocols.md`: document `_exception_policy.py`, single-source-of-truth traceback suppression, precompiled guard bindings, and centralized catch-block handling in `_dispatch.py` and `worker.py`.
  - `docs/usage/routing-and-handlers.md`: add user-facing guides and runnable examples for `HTTPException`, hierarchical `exception_handlers`, RFC 9457 `ProblemDetailsPlugin`, `after_exception` / `before_send` hooks, and `debug=True`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Chapter / Task | Verification Strategy | Canonical Test / Doc Check |
| --- | --- | --- | --- |
| `CH03-R1` (`REQ-08`) | `ch03-exceptions-and-problem-details:t01` | `behavior_tdd` | `uv run --no-sync pytest src/py/tests/unit/framework/test_exceptions.py -q` |
| `CH03-R2` (`REQ-08`) | `ch03-exceptions-and-problem-details:t02` | `behavior_tdd` | `uv run --no-sync pytest src/py/tests/unit/framework/test_problem_details.py -q` |
| `CH03-R3` (`REQ-08`) | `ch03-exceptions-and-problem-details:t03` | `behavior_tdd` | `uv run --no-sync pytest src/py/tests/unit/framework/test_exception_handlers_hierarchy.py -q` |
| `CH03-R4` (`REQ-09`) | `ch03-exceptions-and-problem-details:t04` | `behavior_tdd` | `uv run --no-sync pytest src/py/tests/unit/server/test_exception_policy.py -q` |
| `CH03-R5` (`REQ-09`) | `ch03-exceptions-and-problem-details:t05` | `regression_tdd` | `uv run --no-sync pytest src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py -q` |
| `CH03-R6` (`REQ-09`) | `ch03-exceptions-and-problem-details:t06` | `regression_tdd` | `uv run --no-sync pytest src/py/tests/unit/server/test_worker_exceptions.py -q` |
| `CH03-R7` (`REQ-08`, `REQ-09`) | `ch03-exceptions-and-problem-details:t07` | `documentation_validation` | `make docs && make review-check` |

## 5. Implementation Plan

- [x] [713518f] `t01` — HTTPException hierarchy, WebSocketException, handler lookup, and debug response (`tasks/t01-http-websocket-exceptions.md`)
- [x] [713518f] `t02` — Built-in RFC 9457 ProblemDetailsPlugin, ProblemDetailsConfig, and lazy exports (`tasks/t02-problem-details-plugin.md`)
- [x] [713518f] `t03` — Hierarchical exception_handlers, after_exception, and before_send on routing and Vertebra (`tasks/t03-exception-handler-hierarchy-and-hooks.md`)
- [x] [713518f] `t04` — Single-source-of-truth exception logging policy and hook execution engine (`tasks/t04-exception-logging-policy-engine.md`)
- [x] [448f508] `t05` — Precompiled guard bindings and centralized native catch-block handling in _dispatch.py (`tasks/t05-precompiled-guards-and-dispatch-errors.md`)
- [x] [448f508] `t06` — Worker exception context wiring and _process_batch catch-block fixes (`tasks/t06-worker-exception-context-and-catch-blocks.md`)
- [x] [6d7a52d] `t07` — OKF knowledge chapters and user documentation for exceptions and Problem Details (`tasks/t07-exception-docs-and-okf-knowledge.md`)
- **Chapter Recovery Checkpoint**: `make lint-py && uv run --no-sync pytest src/py/tests/unit/framework/test_exceptions.py src/py/tests/unit/framework/test_problem_details.py src/py/tests/unit/framework/test_exception_handlers_hierarchy.py src/py/tests/unit/server/test_exception_policy.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py src/py/tests/unit/server/test_worker_exceptions.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -q && make docs`

## 6. Current State & Remaining Plan Snapshot

- Chapter state: `active` (`planning_status: complete`, `plan_revision: 1`, `plan_commit: a62dae6`).
- Completed tasks: `4 / 7` (`t01`–`t04` committed at `713518f2`).
- Current task: `ch03-exceptions-and-problem-details:t05`.
- Last reviewed commit: none.
- Remaining execution order: `t05` -> `t06` -> `t07`.

[^research-dossier]: `.agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md`
[^vtb-app]: `src/py/vertebra/framework/_app.py::App`
[^vtb-router]: `src/py/vertebra/framework/_router.py::Route`
[^vtb-security]: `src/py/vertebra/framework/security.py::PermissionDeniedError`
[^vtb-dispatch]: `src/py/vertebra/server/_dispatch.py::build_error_response`
[^vtb-worker]: `src/py/vertebra/server/worker.py::Worker`
[^litestar-exc-pr]: `https://github.com/litestar-org/litestar/pull/4610`
