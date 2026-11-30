---
type: Task
id: "ch03-exceptions-and-problem-details:t01"
chapter_id: ch03-exceptions-and-problem-details
title: "HTTPException hierarchy, WebSocketException, handler lookup, and debug response"
description: "Implement HTTPException and standard 4xx/5xx subclasses, WebSocketException, PermissionDeniedError dual inheritance, get_exception_handler, create_exception_response, and plain-traceback create_debug_response."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/typing.py:13-40"
  - "src/py/vertebra/framework/security.py:45-60"
  - "src/py/vertebra/framework/security.py:164-175"
  - "src/py/vertebra/_vertebra.pyi:253-315"
  - "src/py/vertebra/_vertebra.pyi:354-392"
  - "src/py/vertebra/utils/serializers/_json.py:120-200"
  - "src/py/vertebra/utils/serializers/__init__.py:1-92"
files:
  - src/py/vertebra/framework/_exceptions.py
  - src/py/vertebra/framework/security.py
  - src/py/vertebra/utils/serializers/_json.py
  - src/py/vertebra/utils/serializers/__init__.py
tests:
  - src/py/tests/unit/framework/test_exceptions.py
estimated_loc: 265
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
  - id: vtb-security
    resource: "src/py/vertebra/framework/security.py::PermissionDeniedError"
    title: "Existing PermissionDeniedError raised by SecurityContext.enforce"
  - id: litestar-exc-pr
    resource: "https://github.com/litestar-org/litestar/pull/4610"
    title: "Litestar 3.0 PR #4610 exception model"
tags:
  - exceptions
  - http-exception
  - websocket-exception
  - security
commit: 713518f2
---

# HTTPException hierarchy, WebSocketException, handler lookup, and debug response

## Objective & Scope Boundary

Create `src/py/vertebra/framework/_exceptions.py` with the Litestar-compatible `HTTPException` hierarchy, `WebSocketException`, `get_exception_handler` (status code then MRO lookup), `log_traceback_opt_in`, `create_exception_response`, and plain-traceback `create_debug_response`. Update `PermissionDeniedError` in `src/py/vertebra/framework/security.py` to inherit from both `PermissionDeniedException` and `PermissionError` so existing guard rejections carry HTTP 403 semantics without breaking `except PermissionError:` callers.

**Out of scope**:
- RFC 9457 `ProblemDetailsPlugin` and top-level `vertebra` / `vertebra.framework` lazy re-exports (owned by `t02`).
- Layer cascading on `Route`, `Router`, `Controller`, and `Vertebra` (owned by `t03`).
- Worker/dispatch exception logging policy and catch blocks (owned by `t04`, `t05`, `t06`).

## Bounded Read Manifest

- `src/py/vertebra/typing.py:13-40` — `VertebraError` base exception export.
- `src/py/vertebra/framework/security.py:45-60` — current `PermissionDeniedError` definition.
- `src/py/vertebra/framework/security.py:164-175` — `SecurityContext.enforce` call sites raising `PermissionDeniedError`.
- `src/py/vertebra/_vertebra.pyi:253-315` — `Request` properties (`method`, `path`, `headers`, `request_id`).
- `src/py/vertebra/_vertebra.pyi:354-392` — `Response` constructor signature (`status`, `body`, `headers`, `request_id`).
- `src/py/vertebra/utils/serializers/_json.py:120-200` — `encode_json_bytes` and `_normalize_supported_value` where `encode_json_bytes_with_encoders` belongs.
- `src/py/vertebra/utils/serializers/__init__.py:1-92` — public serializer re-exports and `__all__`.

## Symbol & Signature Contracts

### Module `src/py/vertebra/framework/_exceptions.py`

- **Type aliases** (PEP 695):
  ```python
  type ExceptionHandler = Callable[[Any, Any], Any]
  type ExceptionHandlersMap = dict[int | type[Exception], ExceptionHandler]
  type AfterExceptionHookHandler = Callable[[Exception, Any], Any]
  type BeforeSendHookHandler = Callable[[Any, Any], Any]
  ```
- **Class `HTTPException(VertebraError)`**:
  - Class attribute: `status_code: int = 500`.
  - Instance attributes: `status_code: int`, `detail: str`, `headers: dict[str, str] | None`, `extra: dict[str, Any] | list[Any] | None`.
  - Constructor:
    ```python
    def __init__(
        self,
        *args: Any,
        detail: str | None = None,
        status_code: int | None = None,
        headers: dict[str, str] | None = None,
        extra: dict[str, Any] | list[Any] | None = None,
    ) -> None
    ```
  - Resolves `resolved_status = self.status_code if status_code is None else int(status_code)`.
  - Resolves `resolved_detail`: uses explicit `detail` whenever `detail is not None` (preserving explicit `detail=""`). Otherwise uses `str(args[0])` when `args` is non-empty, or `_default_status_phrase(resolved_status)` via `http.HTTPStatus(resolved_status).phrase` (falling back to `""` on `ValueError`).
  - Copies `dict(headers)` when `headers is not None` to isolate caller mutation.
  - Calls `super().__init__(resolved_detail, *args[1:])` when `args` supplied the message or `super().__init__(resolved_detail)` otherwise.
  - `__repr__` returns `f"{type(self).__name__}(status_code={self.status_code}, detail={self.detail!r})"`.
- **Standard HTTP exception subclasses**:
  - `ClientException(HTTPException)` (`status_code = 400`)
    - `BadRequestException(ClientException)` (`400`)
    - `ValidationException(BadRequestException)` (`400`)
    - `NotAuthorizedException(ClientException)` (`401`)
    - `PermissionDeniedException(ClientException)` (`403`)
    - `NotFoundException(ClientException)` (`404`)
    - `MethodNotAllowedException(ClientException)` (`405`)
    - `NotAcceptableException(ClientException)` (`406`)
    - `ConflictException(ClientException)` (`409`)
    - `GoneException(ClientException)` (`410`)
    - `LengthRequiredException(ClientException)` (`411`)
    - `PreconditionFailedException(ClientException)` (`412`)
    - `PayloadTooLargeException(ClientException)` (`413`)
    - `UnsupportedMediaTypeException(ClientException)` (`415`)
    - `UnprocessableEntityException(ClientException)` (`422`)
    - `TooManyRequestsException(ClientException)` (`429`)
  - `ServerException(HTTPException)` (`status_code = 500`)
    - `InternalServerException(ServerException)` (`500`)
    - `NotImplementedException(ServerException)` (`501`)
    - `BadGatewayException(ServerException)` (`502`)
    - `ServiceUnavailableException(ServerException)` (`503`)
    - `GatewayTimeoutException(ServerException)` (`504`)
- **Class `WebSocketException(VertebraError)` & `WebSocketDisconnect(WebSocketException)`**:
  ```python
  class WebSocketException(VertebraError):
      code: int = 1000
      reason: str = ""

      def __init__(
          self,
          code: int = 1000,
          reason: str = "",
          *,
          detail: str | None = None,
      ) -> None
  ```
  - Sets `self.code = int(code)` and `self.reason = detail if detail is not None else reason`.
  - Exposes read-only property `detail -> str` returning `self.reason`.
  - `WebSocketDisconnect(WebSocketException)` inherits `code = 1000` and `reason = ""`.
- **Helper functions**:
  - `log_traceback_opt_in[F: ExceptionHandler](handler: F, *, log_traceback: bool = True) -> F`: sets `setattr(handler, "__vertebra_log_traceback__", bool(log_traceback))` and returns `handler`.
  - `get_exception_handler(exception_handlers: Mapping[int | type[Exception], ExceptionHandler], exc: Exception) -> ExceptionHandler | None`:
    1. If `isinstance(exc, HTTPException)` and `exc.status_code in exception_handlers`: return `exception_handlers[exc.status_code]`.
    2. For `cls` in `type(exc).__mro__`: if `cls in exception_handlers`: return `exception_handlers[cls]`.
    3. Return `None`.
  - `create_exception_response(request: Any, exc: Exception, *, debug: bool = False, type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None, vr_cls: Any = Response) -> Any`:
    - When `isinstance(exc, HTTPException)`: encodes `{"status_code": exc.status_code, "detail": exc.detail}` (adding `"extra": exc.extra` when `exc.extra is not None`) via `encode_json_bytes_with_encoders(payload, type_encoders)` from `vertebra.utils.serializers`. Merges `exc.headers` with default `("content-type", "application/json")` when no case-insensitive `content-type` header is present, and returns `vr_cls(status=exc.status_code, body=body, headers=headers, request_id=req_id)`.
    - When not an `HTTPException` and `debug=True`: delegates to `create_debug_response(request, exc, vr_cls=vr_cls)`.
    - Otherwise returns 500 JSON `{"status_code": 500, "detail": "Internal Server Error"}` with `content-type: application/json`.
  - `create_debug_response(request: Any, exc: Exception, *, vr_cls: Any = Response) -> Any`:
    - Formats traceback via `traceback.format_exception(type(exc), exc, exc.__traceback__)` (plain Python lines, zero Rich panel characters).
    - Inspects `Accept` header case-insensitively on `getattr(request, "headers", None)`.
    - When `text/plain` is requested without `application/json`, returns `text/plain; charset=utf-8` starting with `f"{method} {path} -> {status} {type(exc).__qualname__}: {exc}\n\n"` followed by the joined traceback lines.
    - Otherwise returns `application/json` containing `{"status_code": status, "detail": str(exc) or type(exc).__name__, "exception_type": type(exc).__qualname__, "traceback": lines, "request": {"method": method, "path": path, "request_id": req_id}}`.

### Modules `src/py/vertebra/utils/serializers/_json.py` & `__init__.py`

- Add `encode_json_bytes_with_encoders(data: Any, type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None) -> bytes` to `src/py/vertebra/utils/serializers/_json.py` and re-export it in `src/py/vertebra/utils/serializers/__init__.py` (`__all__`).
- When `not type_encoders`: delegates straight to `encode_json_bytes(data)` with zero extra encoder allocation.
- When `type_encoders` is non-empty: composes an `enc_hook` checking exact `type(value)` first, then walking `type(value).__mro__` in order, then delegating to `_normalize_supported_value(value)`. Encodes via `Encoder(enc_hook=hook).encode(data)` inside `_json.py` so zero other modules call `msgspec.json.*` directly (PY-05).

### Module `src/py/vertebra/framework/security.py`

- Update `PermissionDeniedError`:
  ```python
  class PermissionDeniedError(PermissionDeniedException, PermissionError):
      """Raised when a security guard rejects a principal or request."""

      def __new__(cls, *args: Any, **kwargs: Any) -> PermissionDeniedError:
          first_msg = args[0] if args else kwargs.get("detail", "Forbidden")
          return PermissionError.__new__(cls, first_msg)
  ```
- Keep `PermissionDeniedError` in `__all__` and preserve Python style rules (no inline `#` comments, Google docstrings, PEP 585/604/695 types).

## Edge Cases & Error Semantics

- Non-standard HTTP status codes (e.g. `HTTPException(status_code=499)`): `http.HTTPStatus(499)` raises `ValueError`; default `detail` cleanly falls back to `""` without raising.
- Explicit empty `detail=""`: `HTTPException(detail="", status_code=404)` preserves `self.detail == ""` rather than replacing it with `"Not Found"`, enabling RFC 9457 `ProblemDetailsException` to omit empty `"detail"` members.
- Custom `type_encoders` passed to `create_exception_response`: delegates to `encode_json_bytes_with_encoders` in `vertebra.utils.serializers` (exact type match then `type(value).__mro__`, then `_normalize_supported_value`) so `extra` containing custom domain objects serializes without direct `msgspec.json.*` calls outside `vertebra.utils.serializers`.
- `get_exception_handler` precedence: if both `404` and `NotFoundException` (or `HTTPException`) exist in `exception_handlers`, status code `404` wins for `NotFoundException`; if only `ClientException` and `Exception` exist, `ClientException` wins over `Exception` via MRO order.
- `PermissionDeniedError("denied")` and `PermissionDeniedError(detail="no role", headers={"X-Reason": "rbac"})` must both construct without `OSError.__new__` `TypeError`, satisfy `isinstance(err, PermissionError)` and `isinstance(err, HTTPException)`, and expose `err.status_code == 403`.
- Missing attributes on synthetic/stub `request` objects in `create_debug_response`: safely default `method="-"`, `path="-"`, `request_id=0`, and `headers=None`.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Default subclass status codes & phrases | Parametrized over all 20 4xx/5xx subclasses instantiated with no args | Exact HTTP status code and `HTTPStatus(code).phrase` detail |
| Custom detail, headers, extra, non-standard status | `HTTPException(detail="teapot", status_code=499, headers={"X-A": "1"}, extra={"k": "v"})` and `HTTPException(detail="", status_code=404)` | Attributes preserved; caller header dict mutation does not mutate exception; explicit `detail=""` stays `""` |
| `encode_json_bytes_with_encoders` & `type_encoders` | `create_exception_response` with custom exact-type and base-class `type_encoders` in `extra` | Exact type encoder beats base MRO encoder; fallback still encodes `UUID`/`datetime` |
| `WebSocketException` and `WebSocketDisconnect` | `WebSocketException(code=4403, reason="forbidden")` and `detail=` kwarg | `code == 4403`, `reason == "forbidden"`, `detail == "forbidden"` |
| `PermissionDeniedError` dual inheritance | `PermissionDeniedError("blocked")` and `PermissionDeniedError(detail="rbac", headers={"X-G": "1"})` | `isinstance` `PermissionError`, `PermissionDeniedException`, `HTTPException`; `status_code == 403` |
| `get_exception_handler` precedence | Map with `{404: h_code, NotFoundException: h_cls, ClientException: h_base, Exception: h_all}` | `404` beats `NotFoundException`; `BadRequestException` hits `ClientException`; `ValueError` hits `Exception`; empty map returns `None` |
| `create_exception_response` JSON & headers | `NotFoundException("missing", headers={"X-Id": "7"}, extra={"id": 7})` | Status `404`, `content-type: application/json`, body `{"status_code": 404, "detail": "missing", "extra": {"id": 7}}`, header `X-Id` present |
| `create_debug_response` JSON vs `text/plain` | Raised `RuntimeError("boom")` with `Accept: application/json` vs `Accept: text/plain` | Plain Python traceback lines (contains `Traceback (most recent call last):` and `RuntimeError: boom`, zero Rich box-drawing chars `╭`/`╰`/`│`) |
| `log_traceback_opt_in` marker | `log_traceback_opt_in(fn)` and `log_traceback_opt_in(fn, log_traceback=False)` | Sets `__vertebra_log_traceback__` boolean on callable and returns it |

## Verification

- Initial: `uv run --no-sync pytest src/py/tests/unit/framework/test_exceptions.py -q` fails before `_exceptions.py` exists.
- Final: `uv run --no-sync pytest src/py/tests/unit/framework/test_exceptions.py -q && make lint-py` exits `0`.

## Acceptance Criteria

- [x] Maps to `CH03-R1` (`REQ-08`).
- [x] All 20 standard 4xx/5xx `HTTPException` subclasses, `WebSocketException`, `WebSocketDisconnect`, `get_exception_handler`, `log_traceback_opt_in`, `create_exception_response`, and `create_debug_response` are implemented in `src/py/vertebra/framework/_exceptions.py`.
- [x] `PermissionDeniedError` subclasses `(PermissionDeniedException, PermissionError)` cleanly with keyword arguments supported.
- [x] `create_debug_response` renders plain Python tracebacks only (zero boxed Rich panels).
- [x] All tests in `src/py/tests/unit/framework/test_exceptions.py` pass and `make lint-py` is clean.

## Notes & Discoveries

- `PermissionError` derives from `OSError`, whose C `__new__` rejects arbitrary keyword arguments; overriding `__new__` on `PermissionDeniedError` prevents `TypeError` when callers pass `detail=`, `headers=`, or `extra=`.
- Repo-wide `make lint-py` passes Ruff check/format across all 996 files, `check_extras.py`, `check_package_metadata.py`, and targeted Mypy/Pyright with zero errors on all 5 owned files (`src/py/vertebra/framework/_exceptions.py`, `src/py/vertebra/framework/security.py`, `src/py/vertebra/utils/serializers/_json.py`, `src/py/vertebra/utils/serializers/__init__.py`, `src/py/tests/unit/framework/test_exceptions.py`), but repo-wide `mypy` currently reports 11 pre-existing errors in 4 unrelated test files outside this task's owned scope (`test_openapi_asyncapi_plugins.py`, `test_runner.py`, `test_hotpath_dispatch_and_freethreaded.py`, `test_queue_worker_and_scheduler.py`).
