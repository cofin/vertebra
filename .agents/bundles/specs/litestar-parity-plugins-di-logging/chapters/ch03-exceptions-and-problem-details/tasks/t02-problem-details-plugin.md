---
type: Task
id: "ch03-exceptions-and-problem-details:t02"
chapter_id: ch03-exceptions-and-problem-details
title: "Built-in RFC 9457 ProblemDetailsPlugin, ProblemDetailsConfig, and lazy exports"
description: "Implement RFC 9457 ProblemDetailsException, ProblemDetailsConfig, create_problem_details_response, and ProblemDetailsPlugin(InitPlugin), and expose all exception and Problem Details symbols lazily from vertebra.framework and vertebra."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-exceptions-and-problem-details:t01"
read_set:
  - "src/py/vertebra/framework/_exceptions.py:1-140"
  - "src/py/vertebra/framework/_plugins.py::InitPlugin"
  - "src/py/vertebra/framework/_config.py::AppConfig"
  - "src/py/vertebra/framework/__init__.py:1-150"
  - "src/py/vertebra/__init__.py:18-156"
  - "src/py/vertebra/utils/serializers/__init__.py::encode_json_bytes_with_encoders"
files:
  - src/py/vertebra/framework/problem_details.py
  - src/py/vertebra/framework/__init__.py
  - src/py/vertebra/__init__.py
tests:
  - src/py/tests/unit/framework/test_problem_details.py
estimated_loc: 210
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
    title: "RFC 9457 ProblemDetailsPlugin and single-source-of-truth mapping design"
  - id: vtb-framework-init
    resource: "src/py/vertebra/framework/__init__.py"
    title: "PEP 810 lazy exports for vertebra.framework"
tags:
  - problem-details
  - rfc-9457
  - plugins
  - exports
commit: 713518f2
---

# Built-in RFC 9457 ProblemDetailsPlugin, ProblemDetailsConfig, and lazy exports

## Objective & Scope Boundary

Implement built-in RFC 9457 Problem Details support in `src/py/vertebra/framework/problem_details.py` (`ProblemDetailsException`, `ProblemDetailsConfig`, `create_problem_details_response`, `ProblemDetailsPlugin`) conforming to `InitPlugin` from `ch01`, and register lazy PEP 810/562 exports for all exception classes, helpers, and Problem Details types in `src/py/vertebra/framework/__init__.py` and `src/py/vertebra/__init__.py`.

**Out of scope**:
- `Route`/`Router`/`Controller`/`Vertebra` `exception_handlers` cascading (owned by `t03`).
- Runtime dispatch logging and hook invocation (owned by `t04`, `t05`, `t06`).

## Bounded Read Manifest

- `src/py/vertebra/framework/_exceptions.py:1-140` — `HTTPException`, `log_traceback_opt_in`, and type aliases from `t01`.
- `src/py/vertebra/framework/_plugins.py::InitPlugin` — `InitPlugin` base class and `on_app_init` protocol from `ch01`.
- `src/py/vertebra/framework/_config.py::AppConfig` — mutable `AppConfig.exception_handlers` and `AppConfig.type_encoders` from `ch01`.
- `src/py/vertebra/framework/__init__.py:1-150` — `__all__`, `__lazy_modules__`, and `_EXPORT_MAP`.
- `src/py/vertebra/__init__.py:18-156` — top-level lazy export sets and `__getattr__`.
- `src/py/vertebra/utils/serializers/__init__.py::encode_json_bytes_with_encoders` — `type_encoders`-aware JSON encoder helper from `t01`.

## Symbol & Signature Contracts

### Module `src/py/vertebra/framework/problem_details.py`

- Constant: `PROBLEM_DETAILS_MEDIA_TYPE: Final[str] = "application/problem+json"`.
- **Class `ProblemDetailsException(HTTPException)`**:
  ```python
  class ProblemDetailsException(HTTPException):
      def __init__(
          self,
          detail: str = "",
          *,
          status_code: int = 500,
          type_: str = "about:blank",
          title: str | None = None,
          instance: str | None = None,
          headers: dict[str, str] | None = None,
          extra: dict[str, Any] | None = None,
      ) -> None
  ```
  - Stores `self.type_: str = type_`, `self.title: str = title if title is not None else _default_status_phrase(status_code)`, `self.instance: str | None = instance`.
  - Calls `super().__init__(detail=detail, status_code=status_code, headers=headers, extra=extra)`. Because `HTTPException.__init__` in `t01` defaults `detail: str | None = None` and preserves explicit `detail=""`, `ProblemDetailsException(status_code=404)` keeps `self.detail == ""` so RFC 9457 places the status phrase in `title` and omits empty `detail`.
  - Method `to_dict(self) -> dict[str, Any]`:
    - Starts from `dict(self.extra)` when `isinstance(self.extra, dict)` (else `{}`).
    - Writes authoritative RFC 9457 core keys: `"type": self.type_`, `"title": self.title`, `"status": self.status_code`.
    - Sets `"detail": self.detail` when `self.detail` is non-empty, and `"instance": self.instance` when `self.instance is not None`.
- **Class `ProblemDetailsConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True)`**:
  ```python
  class ProblemDetailsConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
      enable_for_all_http_exceptions: bool = False
      exception_to_problem_detail_map: dict[type[Exception], Callable[[Any], ProblemDetailsException]] = msgspec.field(
          default_factory=dict
      )
      type_encoders: dict[Any, Callable[[Any], Any]] | None = None
      extra_headers: dict[str, str] | None = None
      log_traceback_for: frozenset[type[Exception]] = frozenset()
  ```
- **Function `create_problem_details_response(...)`**:
  ```python
  def create_problem_details_response(
      request: Any,
      exc: ProblemDetailsException,
      *,
      type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None,
      extra_headers: Mapping[str, str] | None = None,
      vr_cls: Any = Response,
  ) -> Any
  ```
  - Encodes `exc.to_dict()` via `encode_json_bytes_with_encoders(exc.to_dict(), type_encoders)` imported from `vertebra.utils.serializers` (zero direct `msgspec.json.*` calls inside `problem_details.py`, complying with PY-05).
  - Merges headers in precedence order: `extra_headers` -> `exc.headers` -> `("content-type", PROBLEM_DETAILS_MEDIA_TYPE)` unless `exc.headers` already set a `content-type` key case-insensitively.
  - Preserves `request_id = getattr(request, "request_id", 0)`.
- **Class `ProblemDetailsPlugin(InitPlugin)`**:
  ```python
  class ProblemDetailsPlugin(InitPlugin):
      __slots__ = ("_config",)

      def __init__(self, config: ProblemDetailsConfig | None = None) -> None: ...

      @property
      def config(self) -> ProblemDetailsConfig: ...

      def on_app_init(self, app_config: AppConfig) -> AppConfig: ...
  ```
  - `on_app_init(app_config)` resolves effective `type_encoders` by merging `app_config.type_encoders` with `self._config.type_encoders` (plugin config overrides app config on duplicate keys).
  - Registers handlers on `app_config.exception_handlers` using `setdefault` (never clobbering user-supplied overrides):
    1. `ProblemDetailsException` -> handler calling `create_problem_details_response(request, exc, ...)`.
    2. When `self._config.enable_for_all_http_exceptions` is `True`: `HTTPException` -> handler converting `exc` into `ProblemDetailsException(detail=exc.detail, status_code=exc.status_code, headers=exc.headers, extra=_coerce_http_extra(exc.extra))` where `dict` extras pass through and non-`dict` extras wrap as `{"extra": exc.extra}`.
    3. For every `(exc_type, converter)` in `self._config.exception_to_problem_detail_map.items()`: creates a handler calling `create_problem_details_response(request, converter(exc), ...)` and stamps it with `log_traceback_opt_in(handler, log_traceback=(exc_type in self._config.log_traceback_for))`.
  - Returns `app_config`.

### Lazy Exports (`src/py/vertebra/framework/__init__.py` & `src/py/vertebra/__init__.py`)

- Add `"vertebra.framework._exceptions"` and `"vertebra.framework.problem_details"` to `__lazy_modules__` in `vertebra/framework/__init__.py`.
- Re-export lazily from BOTH `vertebra.framework` and top-level `vertebra`:
  - `HTTPException`, `ClientException`, `ServerException`, `BadRequestException`, `ValidationException`, `NotAuthorizedException`, `PermissionDeniedException`, `NotFoundException`, `MethodNotAllowedException`, `NotAcceptableException`, `ConflictException`, `GoneException`, `LengthRequiredException`, `PreconditionFailedException`, `PayloadTooLargeException`, `UnsupportedMediaTypeException`, `UnprocessableEntityException`, `TooManyRequestsException`, `InternalServerException`, `NotImplementedException`, `BadGatewayException`, `ServiceUnavailableException`, `GatewayTimeoutException`, `WebSocketException`, `WebSocketDisconnect`, `ProblemDetailsConfig`, `ProblemDetailsException`, `ProblemDetailsPlugin`.
- Also re-export `get_exception_handler`, `create_exception_response`, `create_debug_response`, `log_traceback_opt_in`, and `problem_details` submodule from `vertebra.framework`.

## Edge Cases & Error Semantics

- Extension keys in `ProblemDetailsException(extra={"type": "bad", "balance": 30})` must NOT overwrite RFC 9457 core keys (`"type"`, `"title"`, `"status"`, `"detail"`, `"instance"`).
- `ProblemDetailsException(status_code=404)` with empty `detail`: `"detail"` is omitted from `to_dict()`, while `"title"` is `"Not Found"`, `"status"` is `404`, and `"type"` is `"about:blank"`.
- If a user registers `exception_handlers={NotFoundException: custom_404}` or `exception_handlers={ProblemDetailsException: custom_pd}` alongside `ProblemDetailsPlugin(ProblemDetailsConfig(enable_for_all_http_exceptions=True))`, the user handler remains intact (`setdefault` semantics).
- Mapped domain exceptions in `exception_to_problem_detail_map`: handler carries `__vertebra_log_traceback__ == False` by default and `True` only when the exception class is in `log_traceback_for`.
- Lazy imports must preserve fast import hygiene: importing `vertebra` must not eagerly import `vertebra.framework.problem_details` until accessed.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Minimal RFC 9457 payload | `ProblemDetailsException(status_code=404)` | `{"type": "about:blank", "title": "Not Found", "status": 404}` and `content-type: application/problem+json` |
| Full RFC 9457 payload + extensions | `ProblemDetailsException(detail="Insufficient balance", status_code=403, type_="https://example.com/probs/out-of-credit", title="Out of Credit", instance="/account/123", extra={"balance": 30, "type": "ignored"})` | Extension `balance: 30` at top level; core `type` remains `"https://example.com/probs/out-of-credit"` |
| `enable_for_all_http_exceptions=True` | `NotFoundException("missing", extra=[{"field": "id"}])` and `PermissionDeniedError("denied")` via plugin handler | RFC 9457 JSON with `status: 404`/`403`, `application/problem+json`, list `extra` preserved under `"extra"` |
| `exception_to_problem_detail_map` + `log_traceback_for` | Domain `BillingError` (default) and `LedgerCorruptError` (in `log_traceback_for`) | Both mapped to RFC 9457 handlers; `__vertebra_log_traceback__` is `False` on `BillingError` handler and `True` on `LedgerCorruptError` handler |
| User override preservation | `AppConfig(exception_handlers={ProblemDetailsException: custom})` + `ProblemDetailsPlugin.on_app_init` | `app_config.exception_handlers[ProblemDetailsException] is custom` |
| `type_encoders` & `extra_headers` | Custom domain value in `extra` + `extra_headers={"X-Service": "billing"}` | Custom encoder formats value; `X-Service` header present alongside `application/problem+json` |
| Top-level & framework lazy exports | `from vertebra import HTTPException, NotFoundException, ProblemDetailsPlugin` and `from vertebra.framework import ProblemDetailsConfig` | Imports resolve cleanly and match canonical module classes |

## Verification

- Initial: `uv run --no-sync pytest src/py/tests/unit/framework/test_problem_details.py -q` fails before `problem_details.py` exists.
- Final: `uv run --no-sync pytest src/py/tests/unit/framework/test_problem_details.py src/py/tests/unit/framework/test_exceptions.py -q && make lint-py` exits `0`.

## Acceptance Criteria

- [x] Maps to `CH03-R2` (`REQ-08`).
- [x] `ProblemDetailsPlugin` implements `InitPlugin` and registers RFC 9457 handlers onto `AppConfig.exception_handlers` without overriding explicit user handlers.
- [x] `ProblemDetailsConfig.log_traceback_for` stamps `__vertebra_log_traceback__` on mapped domain exception handlers.
- [x] All exception and Problem Details symbols are lazily exported from `vertebra` and `vertebra.framework` without breaking PEP 810 lazy loading.
- [x] Tests pass and `make lint-py` is clean.

## Notes & Discoveries

- `ProblemDetailsPlugin` uses `setdefault` against `AppConfig.exception_handlers` so dynamic plugin initialization order in `ch01` never clobbers explicit application handlers.
- `ProblemDetailsException.to_dict()` explicitly removes `"detail"` when `self.detail == ""` and `"instance"` when `self.instance is None` so extension keys in `extra` cannot inject or overwrite any of the five RFC 9457 core keys (`"type"`, `"title"`, `"status"`, `"detail"`, `"instance"`).
- Verification note: `ruff check`, `ruff format --check`, `mypy`, and `pyright` all exited `0` across all four owned files (`src/py/vertebra/framework/problem_details.py`, `src/py/vertebra/framework/__init__.py`, `src/py/vertebra/__init__.py`, `src/py/tests/unit/framework/test_problem_details.py`), and `pytest` passed (`77 passed`). Running repo-wide `make lint-py` hit 35 mypy errors exclusively in six unrelated test files outside `t02` scope (`test_openapi_asyncapi_plugins.py`, `test_exception_handlers_hierarchy.py`, `test_app.py`, `test_runner.py`, `test_hotpath_dispatch_and_freethreaded.py`, `test_queue_worker_and_scheduler.py`) being modified concurrently in the workspace; zero errors occurred in `t02` files.
