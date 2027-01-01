"""Centralized exception resolution, traceback logging policy, and hook execution engine."""

import asyncio
import contextlib
import contextvars
import functools
import inspect
import logging
import sys
import threading
import types
import weakref
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, cast

import msgspec

from vertebra._vertebra import Request, Response, parse_traceparent
from vertebra.framework.exceptions import (
    AfterExceptionHookHandler,
    BeforeSendHookHandler,
    ExceptionHandler,
    HTTPException,
    ValidationException,
    WebSocketException,
    create_debug_response,
    create_exception_response,
    get_exception_handler,
)
from vertebra.framework.params.markers import ParamValidationError, parse_msgspec_error
from vertebra.telemetry.otel import TraceContext
from vertebra.utils.concurrency import run_async
from vertebra.utils.module_loader import import_module
from vertebra.utils.serializers import encode_json_bytes
from vertebra.utils.weak_cache import WeakIdentityCache

if TYPE_CHECKING:
    from vertebra.framework.exceptions import AsyncErrorStub

__all__ = (
    "ExceptionDispatchContext",
    "ExceptionLogMode",
    "apply_before_send_async",
    "apply_before_send_sync",
    "apply_direct_before_send_async",
    "apply_direct_before_send_sync",
    "apply_observation_before_send_async",
    "apply_observation_before_send_sync",
    "classify_exception_logging",
    "handle_exception_async",
    "handle_exception_sync",
    "has_async_direct_before_send",
    "is_awaitable_fast",
    "is_observation_before_send",
    "log",
    "log_exception_event",
    "mark_observation_before_send",
    "prepare_response_coercer",
)

type ExceptionLogMode = Literal["none", "summary", "traceback"]

log = logging.getLogger("vertebra.server.exceptions")

_LOG_TRACEBACK_ATTR: Final[str] = "__vertebra_log_traceback__"
_OBSERVATION_BEFORE_SEND_ATTR: Final[str] = "__vertebra_observation_only__"
_OBSERVATION_EMITS_HEADERS_ATTR: Final[str] = "__vertebra_observation_emits_headers__"
_NOTIFIED_LOCK: Final[threading.Lock] = threading.Lock()
_NOTIFIED_EXCEPTIONS: weakref.WeakSet[BaseException] = weakref.WeakSet()
_PREPARED_COERCERS: Final[WeakIdentityCache[bool, bool]] = WeakIdentityCache()
_DIRECT_COERCER_CACHE: Final[WeakIdentityCache[bool, bool]] = WeakIdentityCache()
_NONE_TYPE: Final[type[None]] = type(None)
_COROUTINE_TYPE: Final[type[Any]] = types.CoroutineType
_NON_AWAITABLE_TYPES: Final[frozenset[type[Any]]] = frozenset(
    (bool, _NONE_TYPE, Response, bytes, str, dict, list, int, float),
)
_IN_EXCEPTION_DISPATCH: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "_vertebra_in_exception_dispatch",
    default=False,
)


def is_awaitable_fast(value: Any) -> bool:
    """Return True when ``value`` is awaitable, fast-pathing common non-awaitable types."""
    val_type = type(value)
    if val_type in _NON_AWAITABLE_TYPES:
        return False
    if val_type is _COROUTINE_TYPE:
        return True
    return inspect.isawaitable(value)


def mark_observation_before_send[F: Callable[..., Any]](hook: F, *, emits_headers: bool = False) -> F:
    """Tag a ``before_send`` hook as observation-only so native batch fast paths stay enabled.

    Args:
        hook: The ``before_send`` hook callable to mark.
        emits_headers: Whether ``hook.on_direct_submit`` can return compact binary header bytes.

    Returns:
        The tagged ``hook`` instance.

    Raises:
        TypeError: If ``hook`` does not define a callable ``on_direct_submit`` method.
    """
    if not callable(getattr(hook, "on_direct_submit", None)):
        msg = "Observation-only before_send hooks must define a callable on_direct_submit(request, status) method"
        raise TypeError(msg)
    if not getattr(hook, _OBSERVATION_BEFORE_SEND_ATTR, False):
        setattr(hook, _OBSERVATION_BEFORE_SEND_ATTR, True)
    if emits_headers and not getattr(hook, _OBSERVATION_EMITS_HEADERS_ATTR, False):
        setattr(hook, _OBSERVATION_EMITS_HEADERS_ATTR, True)
    return hook


def is_observation_before_send(hook: Any) -> bool:
    """Return True when ``hook`` is tagged as an observation-only ``before_send`` hook."""
    return bool(getattr(hook, _OBSERVATION_BEFORE_SEND_ATTR, False))


class ExceptionDispatchContext(msgspec.Struct, frozen=True):
    """Precomputed exception handling, hook, and debug context for native request dispatch."""

    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] = msgspec.field(default_factory=dict)
    after_exception: tuple[AfterExceptionHookHandler, ...] = ()
    before_send: tuple[BeforeSendHookHandler, ...] = ()
    debug: bool = False
    error_handler: Callable[..., Any] | None = None
    type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None
    has_async_before_send: bool = False
    has_async_exception_hooks: bool = False
    has_custom_pipeline: bool = False
    mutating_before_send: tuple[BeforeSendHookHandler, ...] = ()
    observation_before_send: tuple[BeforeSendHookHandler, ...] = ()
    has_mutating_before_send: bool = False
    has_observation_before_send: bool = False
    has_header_emitting_observation_before_send: bool = False
    has_async_observation_before_send: bool = False
    direct_submit_hooks: tuple[Callable[..., Any], ...] = ()

    def __post_init__(self) -> None:
        mutating: list[BeforeSendHookHandler] = []
        observation: list[BeforeSendHookHandler] = []
        direct_submit: list[Callable[..., Any]] = []
        for hook in self.before_send:
            if is_observation_before_send(hook):
                observation.append(hook)
            else:
                mutating.append(hook)
            on_direct = getattr(hook, "on_direct_submit", None)
            if callable(on_direct):
                direct_submit.append(cast("Callable[..., Any]", on_direct))
        mutating_tuple = tuple(mutating)
        observation_tuple = tuple(observation)
        direct_submit_tuple = tuple(direct_submit)
        has_mutating = bool(mutating_tuple)
        has_observation = bool(observation_tuple)
        has_header_emitting_obs = any(
            bool(getattr(hook, _OBSERVATION_EMITS_HEADERS_ATTR, False)) for hook in observation_tuple
        )
        has_async_obs = any(
            _is_async_callable(getattr(hook, "on_direct_submit", hook)) or _is_async_callable(hook)
            for hook in observation_tuple
        )
        async_before = has_async_obs or any(_is_async_callable(hook) for hook in mutating_tuple)
        async_exc = (
            async_before
            or any(_is_async_callable(handler) for handler in self.exception_handlers.values())
            or any(_is_async_callable(hook) for hook in self.after_exception)
            or (self.error_handler is not None and _is_async_callable(self.error_handler))
        )
        custom = bool(
            self.exception_handlers
            or self.after_exception
            or has_mutating
            or has_async_obs
            or self.debug
            or self.error_handler is not None
        )
        msgspec.structs.force_setattr(self, "mutating_before_send", mutating_tuple)
        msgspec.structs.force_setattr(self, "observation_before_send", observation_tuple)
        msgspec.structs.force_setattr(self, "has_mutating_before_send", has_mutating)
        msgspec.structs.force_setattr(self, "has_observation_before_send", has_observation)
        msgspec.structs.force_setattr(self, "has_header_emitting_observation_before_send", has_header_emitting_obs)
        msgspec.structs.force_setattr(self, "has_async_observation_before_send", has_async_obs)
        msgspec.structs.force_setattr(self, "direct_submit_hooks", direct_submit_tuple)
        msgspec.structs.force_setattr(self, "has_async_before_send", async_before)
        msgspec.structs.force_setattr(self, "has_async_exception_hooks", async_exc)
        msgspec.structs.force_setattr(self, "has_custom_pipeline", custom)

    def merge_route(self, route_ctx: "ExceptionDispatchContext | None") -> "ExceptionDispatchContext":
        """Merge a route-scoped context over this context while preserving error_handler."""
        if route_ctx is None or (
            not route_ctx.exception_handlers
            and not route_ctx.after_exception
            and not route_ctx.before_send
            and not route_ctx.debug
            and not route_ctx.type_encoders
        ):
            return self
        if (
            not self.has_custom_pipeline
            and not self.has_observation_before_send
            and not self.type_encoders
            and route_ctx.error_handler is None
        ):
            return route_ctx
        merged_handlers: Mapping[int | type[Exception], ExceptionHandler] = (
            {**self.exception_handlers, **route_ctx.exception_handlers}
            if route_ctx.exception_handlers
            else self.exception_handlers
        )
        merged_after = route_ctx.after_exception or self.after_exception
        merged_before = route_ctx.before_send or self.before_send
        merged_encoders: Mapping[Any, Callable[[Any], Any]] | None
        if route_ctx.type_encoders:
            merged_encoders = (
                {**self.type_encoders, **route_ctx.type_encoders} if self.type_encoders else route_ctx.type_encoders
            )
        else:
            merged_encoders = self.type_encoders
        return ExceptionDispatchContext(
            exception_handlers=merged_handlers,
            after_exception=merged_after,
            before_send=merged_before,
            debug=self.debug or route_ctx.debug,
            error_handler=self.error_handler,
            type_encoders=merged_encoders,
        )


def classify_exception_logging(
    exc: Exception,
    *,
    status_code: int,
    matched_handler: ExceptionHandler | None,
) -> ExceptionLogMode:
    """Classify logging verbosity from exception type, HTTP status code, and matched handler."""
    if isinstance(exc, WebSocketException):
        return "none"
    if matched_handler is not None:
        if status_code < 500:
            return "none"
        if getattr(matched_handler, _LOG_TRACEBACK_ATTR, False):
            return "traceback"
        return "summary"
    if isinstance(exc, HTTPException):
        if status_code < 500:
            return "none"
        return "traceback"
    return "traceback"


def log_exception_event(
    exc: Exception,
    request: "Request | AsyncErrorStub",
    *,
    status_code: int,
    mode: ExceptionLogMode,
    logger: logging.Logger = log,
) -> None:
    """Emit structured exception diagnostics according to the classified log mode."""
    if mode == "none":
        return
    method, path, request_id, trace_suffix = _extract_request_context(request)
    if mode == "summary":
        logger.error(
            "Handled %s %s -> %d (%s: %s) [request_id=%s%s]",
            method,
            path,
            status_code,
            type(exc).__qualname__,
            exc,
            request_id,
            trace_suffix,
        )
        return
    logger.error(
        "Unhandled exception in %s %s -> %d [request_id=%s%s]",
        method,
        path,
        status_code,
        request_id,
        trace_suffix,
        exc_info=(type(exc), exc, exc.__traceback__),
    )


def apply_before_send_sync(
    response: Any,
    request: "Request | AsyncErrorStub",
    hooks: Sequence[BeforeSendHookHandler],
) -> Any:
    """Run before_send hooks sequentially in synchronous dispatch, preserving request_id."""
    if not hooks:
        return response
    req_id = request.request_id
    current = response
    for hook in hooks:
        current_req_id, current_status = _extract_before_send_meta(current, req_id)
        updated = hook(current, request)
        if is_awaitable_fast(updated):
            updated = _resolve_sync_awaitable(updated, "before_send hook")
        current = _finalize_before_send_step(current, updated, current_req_id, current_status)
    return current


async def apply_before_send_async(
    response: Any,
    request: "Request | AsyncErrorStub",
    hooks: Sequence[BeforeSendHookHandler],
) -> Any:
    """Run before_send hooks sequentially in asynchronous dispatch, preserving request_id."""
    if not hooks:
        return response
    req_id = request.request_id
    current = response
    for hook in hooks:
        current_req_id, current_status = _extract_before_send_meta(current, req_id)
        updated = hook(current, request)
        if is_awaitable_fast(updated):
            updated = await updated
        current = _finalize_before_send_step(current, updated, current_req_id, current_status)
    return current


def has_async_direct_before_send(hooks: Sequence[BeforeSendHookHandler]) -> bool:
    """Return True when any pre-send direct header hook in ``hooks`` is asynchronous."""
    for hook in hooks:
        direct_headers = getattr(hook, "on_direct_headers", None)
        if direct_headers is not None:
            if _is_async_callable(direct_headers):
                return True
            continue
        if getattr(hook, "on_direct_submit", None) is not None:
            continue
        if _is_async_callable(hook):
            return True
    return False


def apply_direct_before_send_sync(
    response: Any,
    request: "Request | AsyncErrorStub",
    hooks: Sequence[BeforeSendHookHandler],
) -> Any:
    """Run header-mutating before_send hooks on a direct-submit or streaming carrier synchronously.

    Hooks defining ``on_direct_headers`` run that non-finalizing callback (so spans or sessions
    remain open until completion). Other hooks defining ``on_direct_submit`` defer to completion.
    """
    if not hooks:
        return response
    req_id = request.request_id
    current = response
    for hook in hooks:
        current_req_id, current_status = _extract_before_send_meta(current, req_id)
        direct_headers = getattr(hook, "on_direct_headers", None)
        if direct_headers is not None:
            updated = direct_headers(current, request)
            if is_awaitable_fast(updated):
                updated = _resolve_sync_awaitable(updated, "before_send hook")
            current = _finalize_before_send_step(current, updated, current_req_id, current_status)
            continue
        if getattr(hook, "on_direct_submit", None) is not None:
            continue
        updated = hook(current, request)
        if is_awaitable_fast(updated):
            updated = _resolve_sync_awaitable(updated, "before_send hook")
        current = _finalize_before_send_step(current, updated, current_req_id, current_status)
    return current


async def apply_direct_before_send_async(
    response: Any,
    request: "Request | AsyncErrorStub",
    hooks: Sequence[BeforeSendHookHandler],
) -> Any:
    """Run header-mutating before_send hooks on a direct-submit or streaming carrier asynchronously."""
    if not hooks:
        return response
    req_id = request.request_id
    current = response
    for hook in hooks:
        current_req_id, current_status = _extract_before_send_meta(current, req_id)
        direct_headers = getattr(hook, "on_direct_headers", None)
        if direct_headers is not None:
            updated = direct_headers(current, request)
            if is_awaitable_fast(updated):
                updated = await updated
            current = _finalize_before_send_step(current, updated, current_req_id, current_status)
            continue
        if getattr(hook, "on_direct_submit", None) is not None:
            continue
        updated = hook(current, request)
        if is_awaitable_fast(updated):
            updated = await updated
        current = _finalize_before_send_step(current, updated, current_req_id, current_status)
    return current


def apply_observation_before_send_sync(
    request: "Request | AsyncErrorStub",
    status: int,
    hooks: Sequence[BeforeSendHookHandler],
) -> bytes | None:
    """Invoke observation-only ``before_send`` hooks without allocating a ``Response``.

    Calls each hook's unified ``on_direct_submit(request, status)`` callback and concatenates
    any returned compact binary header bytes for ``submit_batch_raw``.
    """
    if not hooks:
        return None
    single_header: bytes | None = None
    header_chunks: list[bytes] | None = None
    for hook in hooks:
        result = cast("Any", hook).on_direct_submit(request, status)
        if result is None:
            continue
        if is_awaitable_fast(result):
            result = _resolve_sync_awaitable(result, "before_send observation hook")
        if isinstance(result, bytes) and result:
            if single_header is None:
                single_header = result
            elif header_chunks is None:
                header_chunks = [single_header, result]
            else:
                header_chunks.append(result)
    if header_chunks is not None:
        return b"".join(header_chunks)
    return single_header


async def apply_observation_before_send_async(
    request: "Request | AsyncErrorStub",
    status: int,
    hooks: Sequence[BeforeSendHookHandler],
) -> bytes | None:
    """Invoke observation-only ``before_send`` hooks asynchronously without allocating a ``Response``.

    Calls each hook's unified ``on_direct_submit(request, status)`` callback and concatenates
    any returned compact binary header bytes for ``submit_batch_raw``.
    """
    if not hooks:
        return None
    single_header: bytes | None = None
    header_chunks: list[bytes] | None = None
    for hook in hooks:
        result = cast("Any", hook).on_direct_submit(request, status)
        if result is None:
            continue
        if is_awaitable_fast(result):
            result = await result
        if isinstance(result, bytes) and result:
            if single_header is None:
                single_header = result
            elif header_chunks is None:
                header_chunks = [single_header, result]
            else:
                header_chunks.append(result)
    if header_chunks is not None:
        return b"".join(header_chunks)
    return single_header


def handle_exception_sync(
    exc: Exception,
    request: "Request | AsyncErrorStub",
    ctx: ExceptionDispatchContext | None = None,
    *,
    coerce_response: Callable[..., Any] | None = None,
    logger: logging.Logger = log,
    run_before_send: bool = True,
) -> Any:
    """Resolve an exception synchronously, log once per policy, and run after_exception and before_send hooks."""
    resolved_ctx, reentrant_fallback = _enter_exception_dispatch(exc, request, ctx, logger=logger)
    if reentrant_fallback is not None:
        return reentrant_fallback

    token = _IN_EXCEPTION_DISPATCH.set(True)
    try:
        prepared = _prepare_exception_dispatch(exc, request, resolved_ctx)
        raw_response: Any = None
        effective_matched: ExceptionHandler | None = None
        already_logged = False

        if prepared.selected_handler is not None:
            try:
                raw_response = prepared.selected_handler(request, prepared.effective_exc)
                if is_awaitable_fast(raw_response):
                    raw_response = _resolve_sync_awaitable(raw_response, prepared.handler_label)
                if raw_response is not None:
                    effective_matched = prepared.selected_handler
            except Exception as secondary_exc:
                logger.exception(
                    "Exception handler failed in %s %s -> 500 [request_id=%s%s]",
                    *_extract_request_context(request),
                    exc_info=(type(secondary_exc), secondary_exc, secondary_exc.__traceback__),
                )
                raw_response = _safe_fallback_500(request, secondary_exc, debug=resolved_ctx.debug, logger=logger)
                already_logged = True

        response = _finalize_or_fallback_500(
            raw_response,
            prepared,
            request,
            effective_matched=effective_matched,
            already_logged=already_logged,
            coerce_response=coerce_response,
            logger=logger,
        )

        if resolved_ctx.after_exception and _claim_after_exception_notification(
            exc, prepared.collapsed, prepared.effective_exc
        ):
            for hook in resolved_ctx.after_exception:
                try:
                    hook_result = hook(prepared.effective_exc, request)
                    if is_awaitable_fast(hook_result):
                        _resolve_sync_awaitable(hook_result, "after_exception hook")
                except Exception:
                    logger.exception("after_exception hook failed for request %s", prepared.req_id)

        if run_before_send and resolved_ctx.before_send:
            for before_hook in resolved_ctx.before_send:
                try:
                    response = apply_before_send_sync(response, request, (before_hook,))
                except Exception:
                    logger.exception("before_send hook failed while handling exception for request %s", prepared.req_id)

        return response
    finally:
        _IN_EXCEPTION_DISPATCH.reset(token)


async def handle_exception_async(
    exc: Exception,
    request: "Request | AsyncErrorStub",
    ctx: ExceptionDispatchContext | None = None,
    *,
    coerce_response: Callable[..., Any] | None = None,
    logger: logging.Logger = log,
    run_before_send: bool = True,
) -> Any:
    """Resolve an exception asynchronously, log once per policy, and run after_exception and before_send hooks."""
    resolved_ctx, reentrant_fallback = _enter_exception_dispatch(exc, request, ctx, logger=logger)
    if reentrant_fallback is not None:
        return reentrant_fallback

    token = _IN_EXCEPTION_DISPATCH.set(True)
    try:
        prepared = _prepare_exception_dispatch(exc, request, resolved_ctx)
        raw_response: Any = None
        effective_matched: ExceptionHandler | None = None
        already_logged = False

        if prepared.selected_handler is not None:
            try:
                raw_response = prepared.selected_handler(request, prepared.effective_exc)
                if is_awaitable_fast(raw_response):
                    raw_response = await raw_response
                if raw_response is not None:
                    effective_matched = prepared.selected_handler
            except Exception as secondary_exc:
                logger.exception(
                    "Exception handler failed in %s %s -> 500 [request_id=%s%s]",
                    *_extract_request_context(request),
                    exc_info=(type(secondary_exc), secondary_exc, secondary_exc.__traceback__),
                )
                raw_response = _safe_fallback_500(request, secondary_exc, debug=resolved_ctx.debug, logger=logger)
                already_logged = True

        response = _finalize_or_fallback_500(
            raw_response,
            prepared,
            request,
            effective_matched=effective_matched,
            already_logged=already_logged,
            coerce_response=coerce_response,
            logger=logger,
        )

        if resolved_ctx.after_exception and _claim_after_exception_notification(
            exc, prepared.collapsed, prepared.effective_exc
        ):
            for hook in resolved_ctx.after_exception:
                try:
                    hook_result = hook(prepared.effective_exc, request)
                    if is_awaitable_fast(hook_result):
                        await hook_result
                except Exception:
                    logger.exception("after_exception hook failed for request %s", prepared.req_id)

        if run_before_send and resolved_ctx.before_send:
            for before_hook in resolved_ctx.before_send:
                try:
                    response = await apply_before_send_async(response, request, (before_hook,))
                except Exception:
                    logger.exception("before_send hook failed while handling exception for request %s", prepared.req_id)

        return response
    finally:
        _IN_EXCEPTION_DISPATCH.reset(token)


def prepare_response_coercer[F: Callable[..., Any]](callback: F) -> F:
    """Validate and pre-bind a response coercion callback's calling convention at definition time.

    The callback must bind two positional arguments ``(raw, request_id)`` and optionally accept
    ``status_code`` as an explicit keyword argument or via ``**kwargs``. Unsupported signatures
    raise ``TypeError`` immediately so hot-path exception dispatch performs no signature inspection.

    Args:
        callback: Response coercion callable to validate and register.

    Returns:
        The prepared callable ready for dispatch without runtime ``inspect.signature`` calls.

    Raises:
        TypeError: If ``callback`` is not callable or cannot bind ``(raw, request_id)`` with its
            resolved ``status_code`` calling convention.
    """
    if isinstance(callback, _PreparedResponseCoercer):
        return cast("F", callback)
    passes_status = _inspect_prepared_coercer(callback)
    target, is_bound = _coercer_cache_target(callback)
    if _PREPARED_COERCERS.set(target, is_bound, passes_status):
        return callback
    return cast("F", _PreparedResponseCoercer(callback, passes_status))


def _collapse_exception_group(exc: BaseException) -> BaseException:
    """Unwrap nested single-exception ``BaseExceptionGroup`` and ``ExceptionGroup`` wrappers."""
    current = exc
    while isinstance(current, BaseExceptionGroup) and len(current.exceptions) == 1:
        current = current.exceptions[0]
    return current


def _claim_after_exception_notification(*exceptions: BaseException) -> bool:
    """Record exception instances once so ``after_exception`` hooks fire at most once per exception."""
    with _NOTIFIED_LOCK:
        for item in exceptions:
            with contextlib.suppress(TypeError):
                if item in _NOTIFIED_EXCEPTIONS:
                    return False
        for item in exceptions:
            with contextlib.suppress(TypeError):
                _NOTIFIED_EXCEPTIONS.add(item)
        return True


def _is_async_callable(fn: Any) -> bool:
    """Return True when fn is a coroutine function or callable instance with async __call__."""
    if inspect.iscoroutinefunction(fn):
        return True
    if callable(fn) and not inspect.isclass(fn):
        return inspect.iscoroutinefunction(type(fn).__call__)
    return False


_DEFAULT_CONTEXT: Final[ExceptionDispatchContext] = ExceptionDispatchContext()


class _PreparedExceptionDispatch(msgspec.Struct, frozen=True):
    """Pre-resolved non-I/O exception metadata shared by sync and async exception pipelines."""

    ctx: ExceptionDispatchContext
    req_id: int
    collapsed: Exception
    effective_exc: Exception
    default_status: int
    selected_handler: Callable[..., Any] | None
    handler_label: str


def _extract_before_send_meta(current: Any, fallback_req_id: int) -> tuple[int, int]:
    """Return ``(request_id, status_code)`` preserved across a ``before_send`` hook step."""
    current_req_id = int(getattr(current, "request_id", 0) or 0) or fallback_req_id
    current_status = int(getattr(current, "status", 200) or 200)
    return current_req_id, current_status


def _finalize_before_send_step(current: Any, updated: Any, req_id: int, status_code: int) -> Any:
    """Coerce a non-None ``before_send`` hook result while preserving request_id and status."""
    if updated is None:
        return current
    return _default_coerce_response(updated, req_id, status_code=status_code, type_encoders=None)


def _prepare_exception_dispatch(
    exc: Exception,
    request: "Request | AsyncErrorStub",
    ctx: ExceptionDispatchContext | None,
) -> _PreparedExceptionDispatch:
    """Collapse, normalize, and match an exception handler without performing any I/O."""
    resolved_ctx = ctx if ctx is not None else _DEFAULT_CONTEXT
    req_id = request.request_id
    collapsed = _collapse_exception_group(exc)
    if not isinstance(collapsed, Exception):
        raise collapsed
    effective_exc = _normalize_validation_error(collapsed, resolved_ctx.exception_handlers, request=request)
    default_status = effective_exc.status_code if isinstance(effective_exc, HTTPException) else 500
    matched_handler = get_exception_handler(resolved_ctx.exception_handlers, effective_exc)
    if matched_handler is not None:
        selected_handler: Callable[..., Any] | None = matched_handler
        handler_label = "exception handler"
    elif resolved_ctx.error_handler is not None:
        selected_handler = resolved_ctx.error_handler
        handler_label = "error_handler"
    else:
        selected_handler = None
        handler_label = ""
    return _PreparedExceptionDispatch(
        ctx=resolved_ctx,
        req_id=req_id,
        collapsed=collapsed,
        effective_exc=effective_exc,
        default_status=default_status,
        selected_handler=selected_handler,
        handler_label=handler_label,
    )


def _enter_exception_dispatch(
    exc: Exception,
    request: "Request | AsyncErrorStub",
    ctx: ExceptionDispatchContext | None,
    *,
    logger: logging.Logger,
) -> tuple[ExceptionDispatchContext, Response | None]:
    """Collapse single-element exception groups and guard against re-entrant exception dispatch."""
    resolved_ctx = ctx if ctx is not None else _DEFAULT_CONTEXT
    collapsed = _collapse_exception_group(exc)
    if not isinstance(collapsed, Exception):
        raise collapsed
    if _IN_EXCEPTION_DISPATCH.get():
        method, path, request_id, trace_suffix = _extract_request_context(request)
        logger.error(
            "Re-entrant exception during exception handling in %s %s -> 500 [request_id=%s%s]",
            method,
            path,
            request_id,
            trace_suffix,
            exc_info=(type(collapsed), collapsed, collapsed.__traceback__),
        )
        return resolved_ctx, _safe_fallback_500(request, collapsed, debug=resolved_ctx.debug, logger=logger)
    return resolved_ctx, None


def _finalize_or_fallback_500(
    raw_response: Any,
    prepared: _PreparedExceptionDispatch,
    request: "Request | AsyncErrorStub",
    *,
    effective_matched: ExceptionHandler | None,
    already_logged: bool,
    coerce_response: Callable[..., Any] | None,
    logger: logging.Logger,
) -> Any:
    """Finalize an exception response, falling back to a safe 500 if coercion fails."""
    try:
        return _finalize_exception_response(
            raw_response,
            prepared,
            request,
            effective_matched=effective_matched,
            already_logged=already_logged,
            coerce_response=coerce_response,
            logger=logger,
        )
    except Exception as finalize_exc:
        if not already_logged:
            logger.exception(
                "Exception response coercion failed in %s %s -> 500 [request_id=%s%s]",
                *_extract_request_context(request),
                exc_info=(type(finalize_exc), finalize_exc, finalize_exc.__traceback__),
            )
        return _safe_fallback_500(request, finalize_exc, debug=prepared.ctx.debug, logger=logger)


def _finalize_exception_response(
    raw_response: Any,
    prepared: _PreparedExceptionDispatch,
    request: "Request | AsyncErrorStub",
    *,
    effective_matched: ExceptionHandler | None,
    already_logged: bool,
    coerce_response: Callable[..., Any] | None,
    logger: logging.Logger,
) -> Any:
    """Build the default response if needed, coerce it, and emit policy diagnostics once."""
    resolved_ctx = prepared.ctx
    effective_exc = prepared.effective_exc
    if raw_response is None:
        raw_response = create_exception_response(
            request,
            effective_exc,
            debug=resolved_ctx.debug,
            type_encoders=resolved_ctx.type_encoders,
        )
    response = _coerce_with_callback(
        raw_response,
        prepared.req_id,
        coerce_response=coerce_response,
        status_code=prepared.default_status,
        type_encoders=resolved_ctx.type_encoders,
    )
    if not already_logged:
        status_code = int(getattr(response, "status", 500))
        mode = classify_exception_logging(
            effective_exc,
            status_code=status_code,
            matched_handler=effective_matched,
        )
        log_exception_event(effective_exc, request, status_code=status_code, mode=mode, logger=logger)
    return response


def _normalize_validation_error(
    exc: Exception,
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler],
    *,
    request: "Request | AsyncErrorStub | None" = None,
) -> Exception:
    """Wrap unmapped ParamValidationError and msgspec.ValidationError into ValidationException."""
    if not isinstance(exc, msgspec.ValidationError):
        return exc
    if get_exception_handler(exception_handlers, exc) is not None:
        return exc
    detail = (
        f"Validation failed for {request.method} {request.path}"
        if request is not None and request.method and request.method != "-" and request.path and request.path != "-"
        else "Validation failed"
    )
    if isinstance(exc, ParamValidationError):
        raw_errors = list(exc.errors)
        if not raw_errors:
            raw_message = str(exc)
            if raw_message:
                raw_errors = [{"message": raw_message}]
        return ValidationException(
            detail=detail,
            status_code=int(exc.status_code),
            extra=raw_errors,
        )
    clean_message, key = parse_msgspec_error(str(exc))
    entry: dict[str, Any] = {"message": clean_message}
    if key is not None:
        entry["key"] = key
    return ValidationException(detail=detail, extra=[entry])


async def _await_any(awaitable: Any) -> Any:
    """Await a generic awaitable inside asyncio.run."""
    return await awaitable


def _has_running_event_loop() -> bool:
    """Return True when an asyncio event loop is currently running on this thread."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return False
    return True


def _resolve_sync_awaitable(awaitable: Any, label: str) -> Any:
    """Execute an awaitable in synchronous mode or close it with a clear RuntimeError if a loop is active."""
    if _has_running_event_loop():
        if inspect.iscoroutine(awaitable) or (hasattr(awaitable, "close") and callable(awaitable.close)):
            awaitable.close()
        msg = f"Async {label} returned a coroutine while an event loop is already running on the current thread"
        raise RuntimeError(msg)
    if inspect.iscoroutine(awaitable):
        return run_async(awaitable)
    return run_async(_await_any(awaitable))


def _safe_fallback_500(
    request: "Request | AsyncErrorStub",
    exc: Exception,
    *,
    debug: bool,
    logger: logging.Logger = log,
) -> Response:
    """Build a fallback 500 response, degrading to plain JSON when debug formatting fails."""
    if debug:
        try:
            return create_debug_response(request, exc)
        except Exception:
            logger.exception("Debug exception rendering failed for request %s", request.request_id)
    return _build_fallback_500(request)


def _build_fallback_500(request: "Request | AsyncErrorStub") -> Response:
    """Build a fallback 500 JSON response after secondary handler failure."""
    req_id = request.request_id
    body = encode_json_bytes({"status_code": 500, "detail": "Internal Server Error"})
    return Response(
        status=500,
        body=body,
        headers=[("content-type", "application/json")],
        request_id=req_id,
    )


class _PreparedResponseCoercer:
    """Fallback wrapper carrying pre-bound calling convention for non-weakrefable prepared coercers."""

    __slots__ = ("_callback", "passes_status")

    def __init__(self, callback: Callable[..., Any], passes_status: bool) -> None:
        self._callback = callback
        self.passes_status = passes_status

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self._callback(*args, **kwargs)


def _coercer_cache_target(callback: Callable[..., Any]) -> tuple[Any, bool]:
    """Return ``(cache_target, is_bound_method)`` using ``__func__`` for bound methods."""
    if isinstance(callback, types.MethodType):
        return callback.__func__, True
    return callback, False


def _inspect_prepared_coercer(callback: Any) -> bool:
    """Validate a prepared coercer's signature and return whether it accepts ``status_code``."""
    if not callable(callback):
        msg = f"Response coercer must be callable, got {type(callback).__name__}"
        raise TypeError(msg)
    try:
        sig = inspect.signature(callback)
    except ValueError as exc:
        msg = f"Response coercer {callback!r} has an unsupported signature"
        raise TypeError(msg) from exc
    params = sig.parameters
    status_param = params.get("status_code")
    has_var_kw = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())
    passes_status = (
        status_param is not None
        and status_param.kind in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    ) or has_var_kw
    if passes_status:
        sig.bind(object(), 0, status_code=200)
    else:
        sig.bind(object(), 0)
    return passes_status


def _inspect_direct_coercer(callback: Callable[..., Any]) -> bool:
    """Inspect a custom response coercer's signature to determine whether it accepts ``status_code``."""
    params = inspect.signature(callback).parameters
    status_param = params.get("status_code")
    if status_param is not None and status_param.kind is not inspect.Parameter.POSITIONAL_ONLY:
        return True
    return any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())


def _lookup_prepared_coercer(callback: Callable[..., Any]) -> bool | None:
    """Return the pre-bound ``passes_status`` flag for a prepared coercer, or ``None``."""
    if isinstance(callback, _PreparedResponseCoercer):
        return callback.passes_status
    target, is_bound = _coercer_cache_target(callback)
    return _PREPARED_COERCERS.get(target, is_bound)


def _lookup_prepared_partial(callback: functools.partial[Any]) -> bool | None:
    """Recognize prepared partials and partials wrapping prepared coercers without retaining request state."""
    direct = _lookup_prepared_coercer(callback)
    if direct is not None:
        return direct
    current: Any = callback
    while isinstance(current, functools.partial):
        if current.args or "status_code" in current.keywords:
            return None
        current = current.func
        matched = _lookup_prepared_coercer(current)
        if matched is not None:
            return matched
    return None


def _resolve_coercer_passes_status(coerce_response: Callable[..., Any]) -> bool:
    """Return whether ``coerce_response`` should be invoked with ``status_code``."""
    if isinstance(coerce_response, _PreparedResponseCoercer):
        return coerce_response.passes_status
    if isinstance(coerce_response, functools.partial):
        prepared = _lookup_prepared_partial(coerce_response)
        if prepared is not None:
            return prepared
    else:
        prepared = _lookup_prepared_coercer(coerce_response)
        if prepared is not None:
            return prepared

    target, is_bound = _coercer_cache_target(coerce_response)
    return _DIRECT_COERCER_CACHE.get_or_compute(
        target,
        is_bound,
        lambda: _inspect_direct_coercer(coerce_response),
    )


def _coerce_with_callback(
    raw: Any,
    request_id: int,
    *,
    coerce_response: Callable[..., Any] | None,
    status_code: int,
    type_encoders: Mapping[Any, Callable[[Any], Any]] | None,
) -> Any:
    """Coerce raw handler output into a Response using coerce_response when supplied."""
    if isinstance(raw, Response):
        if raw.request_id == 0 and request_id:
            raw.request_id = request_id
        return raw
    if coerce_response is not None:
        if _resolve_coercer_passes_status(coerce_response):
            coerced = coerce_response(raw, request_id, status_code=status_code)
        else:
            coerced = coerce_response(raw, request_id)
        if isinstance(coerced, Response) and coerced.request_id == 0 and request_id:
            coerced.request_id = request_id
        return coerced
    return _default_coerce_response(
        raw,
        request_id,
        status_code=status_code,
        type_encoders=type_encoders,
    )


class _MiddlewareCoercer(Protocol):
    """Protocol matching ``vertebra.server.responses.coercion._coerce_middleware_response``."""

    def __call__(
        self,
        raw: Any,
        request_id: int,
        *,
        status_code: int = 200,
        type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None,
        text_content_type: str | None = None,
    ) -> Response: ...


def _default_coerce_response(
    raw: Any,
    request_id: int,
    *,
    status_code: int,
    type_encoders: Mapping[Any, Callable[[Any], Any]] | None,
) -> Response:
    """Convert a Response, bytes, str, or JSON-serializable payload into a Response with request_id preserved."""
    coercer = cast(
        "_MiddlewareCoercer",
        import_module("vertebra.server.responses.coercion").coerce_middleware_response,
    )
    return coercer(
        raw,
        request_id,
        status_code=status_code,
        type_encoders=type_encoders,
        text_content_type="text/plain; charset=utf-8",
    )


def _extract_request_context(request: "Request | AsyncErrorStub") -> tuple[str, str, int, str]:
    """Extract (method, path, request_id, trace_suffix) for structured exception logging."""
    method = request.method or "-"
    path = request.path or "-"
    request_id = request.request_id
    trace_id = _extract_trace_id(request)
    trace_suffix = f" trace_id={trace_id}" if trace_id else ""
    return method, path, request_id, trace_suffix


def _extract_trace_id(request: "Request | AsyncErrorStub") -> str | None:
    """Extract an active trace identifier from Vertebra TraceContext, OpenTelemetry, or request headers."""
    active_ctx = TraceContext.current()
    if active_ctx is not None and active_ctx.trace_id:
        return active_ctx.trace_id
    otel_trace = sys.modules.get("opentelemetry.trace")
    if otel_trace is not None:
        get_current_span = getattr(otel_trace, "get_current_span", None)
        if callable(get_current_span):
            span = get_current_span()
            get_span_context = getattr(span, "get_span_context", None)
            if callable(get_span_context):
                span_ctx = get_span_context()
                raw_trace_id = getattr(span_ctx, "trace_id", 0)
                if isinstance(raw_trace_id, int) and raw_trace_id:
                    return f"{raw_trace_id:032x}"
                if isinstance(raw_trace_id, str) and raw_trace_id:
                    return raw_trace_id
    raw_attr = getattr(request, "trace_id", None)
    if isinstance(raw_attr, str) and raw_attr:
        return raw_attr
    headers = getattr(request, "headers", None)
    direct = _extract_header(headers, "x-trace-id")
    if direct:
        return direct
    traceparent = _extract_header(headers, "traceparent")
    if traceparent:
        parsed = parse_traceparent(traceparent)
        if parsed is not None and parsed[0]:
            return parsed[0]
    return None


def _extract_header(headers: Any, name: str) -> str:
    """Extract a header value case-insensitively from Headers, mappings, or pair sequences."""
    if headers is None or isinstance(headers, str | bytes | bytearray):
        return ""
    target = name.lower()
    items = headers.items() if hasattr(headers, "items") else headers
    if not hasattr(items, "__iter__"):
        return ""
    for item in items:
        if not isinstance(item, tuple) or len(item) != 2:
            continue
        key, value = item
        decoded_key = key.decode("latin-1") if isinstance(key, bytes | bytearray) else str(key)
        if decoded_key.lower() == target:
            decoded_value = value.decode("latin-1") if isinstance(value, bytes | bytearray) else str(value)
            if decoded_value:
                return decoded_value
    return ""
