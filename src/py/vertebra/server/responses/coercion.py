"""Convert handler results and apply response hooks before submission."""

import functools
import inspect
import logging
from collections.abc import AsyncIterable, Buffer, Callable, Coroutine, Mapping
from typing import TYPE_CHECKING, Any, Final, cast

import msgspec

from vertebra._vertebra import (
    RawJsonResponse,
    RawMsgPackResponse,
    Request,
    Response,
    TopicSubscription,
    submit_batch_raw,
)
from vertebra.framework.exceptions import (
    BeforeSendHookHandler,
    HTTPException,
    NotFoundException,
    ValidationException,
    get_exception_handler,
)
from vertebra.server.dispatch.exceptions import (
    ExceptionDispatchContext,
    apply_before_send_async,
    apply_before_send_sync,
    apply_observation_before_send_async,
    apply_observation_before_send_sync,
    handle_exception_async,
    handle_exception_sync,
    prepare_response_coercer,
)
from vertebra.server.responses.background import (
    _apply_background_overrides,
    _AsyncErrorStub,
    _await_stream_then_background,
    _await_with_completion,
    _invoke_on_complete,
    _is_queued_background_task,
    _notify_direct_submit_async,
    _notify_direct_submit_from_box,
    _run_after_special_dispatch,
    _run_background_tasks_async,
    _run_background_tasks_sync,
    _run_or_schedule_coro,
    _schedule_coros,
    _set_status_box,
)
from vertebra.server.responses.media import (
    _DEFAULT_JSON_ENCODE,
    _DIRECT_SUBMIT_TYPES,
    _JSON_CONTENT_TYPE_COMPACT,
    _PLAIN_RETURN_TYPES,
    _RAW_BUFFER_TYPES,
    ResponseContentType,
    TypeEncoders,
    _apply_content_type,
    _is_background_response,
    _is_potential_special_return,
    _is_streaming_storage_response,
    _normalize_header_pairs,
    _to_str_header_pairs,
)
from vertebra.server.responses.streaming import (
    _collect_async_stream_bytes,
    _collect_sync_stream_bytes,
    _dispatch_stream,
    _extract_streaming_response,
    _extract_unary_tuple_response,
    _is_async_storage_response,
    _is_response_tuple,
    _is_stream_body,
    _make_special_middleware_sentinel,
    _merge_special_response_headers,
)
from vertebra.server.routing.compiled import is_loaded_subclass
from vertebra.server.routing.direct import serialize_fastpath_special_result
from vertebra.utils._weak_cache import CopyOnWriteBoundedCache
from vertebra.utils.concurrency import run_async
from vertebra.utils.serializers import encode_json_bytes_with_encoders

if TYPE_CHECKING:
    from vertebra.framework.queues.background import BackgroundResponse
    from vertebra.framework.routing.router import Route
    from vertebra.server.loops import EventLoopPool

__all__ = (
    "_DEFAULT_EXCEPTION_CONTEXT",
    "_RETURN_KIND_BYTES",
    "_RETURN_KIND_CACHE",
    "_RETURN_KIND_CACHE_MAX",
    "_RETURN_KIND_DIRECT_SUBMIT",
    "_RETURN_KIND_OTHER",
    "_RETURN_KIND_PLAIN_JSON",
    "_RETURN_KIND_RESPONSE",
    "_RETURN_KIND_STR",
    "_await_async_item",
    "_build_route_exception_context",
    "_classify_return_type",
    "_coerce_middleware_response",
    "_coerce_response",
    "_combine_raw_headers",
    "_direct_submit_status",
    "_dispatch_special_return",
    "_dispatch_sync_native_result",
    "_format_default_native_error",
    "_has_custom_not_found",
    "_materialize_response",
    "_observe_native_coro",
    "_run_before_send_sync",
    "_runs_before_send",
    "_submit_coerced",
    "_submit_exception",
    "_submit_with_before_send",
    "submit_response",
    "submit_response_raw",
)
_RETURN_KIND_RESPONSE = 1

_RETURN_KIND_BYTES = 2

_RETURN_KIND_STR = 3

_RETURN_KIND_PLAIN_JSON = 4

_RETURN_KIND_DIRECT_SUBMIT = 5

_RETURN_KIND_OTHER = 6

_RETURN_KIND_CACHE_MAX = 512

_BASE_RETURN_KINDS: Final = {
    Response: _RETURN_KIND_RESPONSE,
    bytes: _RETURN_KIND_BYTES,
    bytearray: _RETURN_KIND_BYTES,
    memoryview: _RETURN_KIND_BYTES,
    str: _RETURN_KIND_STR,
    dict: _RETURN_KIND_PLAIN_JSON,
    list: _RETURN_KIND_PLAIN_JSON,
    int: _RETURN_KIND_PLAIN_JSON,
    float: _RETURN_KIND_PLAIN_JSON,
    bool: _RETURN_KIND_PLAIN_JSON,
    type(None): _RETURN_KIND_PLAIN_JSON,
}


_RETURN_KIND_CACHE: Final[CopyOnWriteBoundedCache[type[Any], int]] = CopyOnWriteBoundedCache(
    maxsize=_RETURN_KIND_CACHE_MAX,
)


def _compute_return_kind(raw_type: type[Any]) -> int:
    """Classify nominal types only. Dynamic response attributes need an instance check."""
    if issubclass(raw_type, _RAW_BUFFER_TYPES):
        return _RETURN_KIND_BYTES
    if issubclass(raw_type, str):
        return _RETURN_KIND_STR
    if issubclass(raw_type, Response):
        return _RETURN_KIND_RESPONSE
    if (
        issubclass(raw_type, _DIRECT_SUBMIT_TYPES)
        or is_loaded_subclass(raw_type, "vertebra.db.arrow", "ArrowCursor")
        or is_loaded_subclass(raw_type, "vertebra.storage.streaming", "StreamingStorageResponse")
    ):
        return _RETURN_KIND_DIRECT_SUBMIT
    return _RETURN_KIND_OTHER


def _classify_return_type(raw_type: type[Any]) -> int:
    """Classify a return value type using a lock-free CoW cache for identity-safe metaclasses."""
    meta: Any = type(raw_type)
    if meta is type:
        base_kind = _BASE_RETURN_KINDS.get(raw_type)
        if base_kind is not None:
            return base_kind
    elif meta.__hash__ is not type.__hash__ or meta.__eq__ is not type.__eq__:
        return _compute_return_kind(raw_type)
    cached = _RETURN_KIND_CACHE.get(raw_type)
    if cached is not None:
        return cached
    return _RETURN_KIND_CACHE.set(raw_type, _compute_return_kind(raw_type))


def _combine_raw_headers(base: bytes | None, extra: bytes | None) -> bytes | None:
    """Concatenate optional compact binary header frames for ``submit_batch_raw``."""
    if extra is None:
        return base
    if base is None:
        return extra
    return base + extra


async def _observe_native_coro(
    coro: Coroutine[Any, Any, Any],
    request: Request,
    default_status: int,
    hooks: tuple[BeforeSendHookHandler, ...],
) -> Any:
    """Await a native coroutine and invoke zero-header observation hooks with its resolved status."""
    try:
        raw = await coro
    except Exception as exc:
        if isinstance(exc, HTTPException):
            status = exc.status_code
        elif isinstance(exc, msgspec.ValidationError):
            status = ValidationException.status_code
        else:
            status = 500
        try:
            apply_observation_before_send_sync(request, status, hooks)
        except Exception:
            logging.getLogger(__name__).exception(
                "Observation before_send hook failed while handling error for request %s",
                request.request_id,
            )
        raise
    if isinstance(raw, Response):
        status = raw.status
    elif raw is None or type(raw) in _PLAIN_RETURN_TYPES:
        status = default_status
    else:
        status = _direct_submit_status(raw, default_status)
    apply_observation_before_send_sync(request, status, hooks)
    return raw


def _dispatch_sync_native_result(
    raw: Any,
    request: Request,
    req_id: int,
    status: int,
    content_type: ResponseContentType,
    effective_ctx: ExceptionDispatchContext,
    raw_batch: list[tuple[int, int, Any] | tuple[int, int, Any, bytes]],
    scheduler: "EventLoopPool | None",
    *,
    submit: Callable[[Any], None],
    submit_raw: Callable[..., None],
    submit_batch: Callable[[Any], None],
) -> None:
    """Submit a synchronous native handler result, keeping observation-only hooks on ``raw_batch``."""
    kind = _classify_return_type(type(raw))
    if (
        effective_ctx.has_mutating_before_send or effective_ctx.has_async_observation_before_send
    ) and _runs_before_send(raw):
        _submit_with_before_send(
            _apply_content_type(raw, req_id, status, content_type, effective_ctx.type_encoders),
            request,
            req_id,
            status,
            effective_ctx,
            submit,
            scheduler,
        )
        return
    obs_hooks = effective_ctx.observation_before_send
    if kind in (_RETURN_KIND_BYTES, _RETURN_KIND_STR):
        body = raw.encode("utf-8") if kind == _RETURN_KIND_STR else raw
        raw_header = content_type.raw_header
        if obs_hooks:
            raw_header = _combine_raw_headers(
                raw_header, apply_observation_before_send_sync(request, status, obs_hooks)
            )
        raw_batch.append((req_id, status, body) if raw_header is None else (req_id, status, body, raw_header))
        return
    if kind == _RETURN_KIND_RESPONSE:
        if raw.request_id == 0:
            raw.request_id = req_id
        if obs_hooks:
            submit(_run_before_send_sync(raw, request, effective_ctx))
        else:
            submit(raw)
        return
    if kind == _RETURN_KIND_DIRECT_SUBMIT or (kind == _RETURN_KIND_OTHER and _is_potential_special_return(raw)):
        if obs_hooks and _runs_before_send(raw):
            _submit_with_before_send(
                _apply_content_type(raw, req_id, status, content_type, effective_ctx.type_encoders),
                request,
                req_id,
                status,
                effective_ctx,
                submit,
                scheduler,
            )
            return
        if raw_batch:
            submit_batch(raw_batch)
            raw_batch.clear()
        if effective_ctx.before_send:
            status_box = [_direct_submit_status(raw, status)]
            direct_complete: Callable[[], None] | None = functools.partial(
                _notify_direct_submit_from_box, effective_ctx, request, status_box
            )
            on_status: Callable[[int], None] | None = functools.partial(_set_status_box, status_box)
            before_send_ctx: ExceptionDispatchContext | None = effective_ctx
            hook_request: Request | None = request
        else:
            direct_complete = None
            on_status = None
            before_send_ctx = None
            hook_request = None
        _submit_coerced(
            raw,
            req_id,
            submit,
            submit_raw,
            status_code=status,
            type_encoders=effective_ctx.type_encoders,
            scheduler=scheduler,
            on_complete=direct_complete,
            before_send_ctx=before_send_ctx,
            request=hook_request,
            on_status=on_status,
        )
        return
    body = content_type.encode_body(raw, effective_ctx.type_encoders)
    encoded_header = content_type.encoded_header
    if obs_hooks:
        obs_header = apply_observation_before_send_sync(request, status, obs_hooks)
        if obs_header is not None:
            encoded_header = encoded_header + obs_header
    raw_batch.append((req_id, status, body, encoded_header))


_DEFAULT_EXCEPTION_CONTEXT: Final[ExceptionDispatchContext] = ExceptionDispatchContext()

_SYNTHETIC_NOT_FOUND: Final[NotFoundException] = NotFoundException()


def submit_response(response: Response) -> None:
    """Submit a single native ``Response`` via ``submit_batch_raw``."""
    submit_batch_raw(cast("Any", (response,)))


def submit_response_raw(
    request_id: int,
    status: int,
    body: Buffer,
    headers_raw: Buffer | None = None,
) -> None:
    """Submit a single raw response tuple via ``submit_batch_raw``."""
    if headers_raw is not None:
        submit_batch_raw(((request_id, status, body, headers_raw),))
        return
    submit_batch_raw(((request_id, status, body),))


def _build_route_exception_context(
    bound_route: "Route | None",
    app_hooks: tuple[Any, Any, Any, Any] | None,
) -> ExceptionDispatchContext | None:
    """Build the route-scoped exception context from route handlers and app hooks, or None when both are empty."""
    handlers = bound_route.exception_handlers if bound_route is not None else None
    after_exception, before_send, debug, app_encoders = app_hooks if app_hooks is not None else ((), (), False, None)
    route_encoders = bound_route.type_encoders if bound_route is not None else None
    merged_encoders: dict[Any, Callable[[Any], Any]] | None
    if app_encoders and route_encoders:
        merged_encoders = {**app_encoders, **route_encoders}
    elif route_encoders:
        merged_encoders = dict(route_encoders)
    elif app_encoders:
        merged_encoders = dict(app_encoders)
    else:
        merged_encoders = None
    if not handlers and not after_exception and not before_send and not debug and not merged_encoders:
        return None
    return ExceptionDispatchContext(
        exception_handlers=dict(handlers) if handlers else {},
        after_exception=tuple(after_exception or ()),
        before_send=tuple(before_send or ()),
        debug=bool(debug),
        type_encoders=merged_encoders,
    )


def _has_custom_not_found(ctx: ExceptionDispatchContext) -> bool:
    """Return True when unmatched requests need the exception policy instead of the raw 404 fast path."""
    return (
        ctx.has_mutating_before_send
        or ctx.has_async_observation_before_send
        or bool(ctx.after_exception)
        or get_exception_handler(ctx.exception_handlers, _SYNTHETIC_NOT_FOUND) is not None
    )


def _materialize_response(
    raw: Any,
    request_id: int,
    status_code: int,
    type_encoders: TypeEncoders = None,
) -> Response:
    """Turn a handler return value into a Response carrying the headers the raw fast path would send."""
    if isinstance(raw, (*_RAW_BUFFER_TYPES, str, Response)) or _is_potential_special_return(raw):
        return _coerce_response(raw, request_id, status_code=status_code, type_encoders=type_encoders)
    body = encode_json_bytes_with_encoders(raw, type_encoders) if type_encoders else _DEFAULT_JSON_ENCODE(raw)
    return Response(
        status=status_code,
        body=body,
        headers=[("content-type", "application/json")],
        request_id=request_id,
    )


def _run_before_send_sync(response: Any, request: Request | _AsyncErrorStub, ctx: ExceptionDispatchContext) -> Any:
    """Run before_send hooks on a successful response, routing hook failures through the exception policy."""
    try:
        return apply_before_send_sync(response, request, ctx.before_send)
    except Exception as exc:
        return handle_exception_sync(
            exc,
            request,
            ctx,
            coerce_response=_coerce_response,
            run_before_send=False,
        )


async def _run_before_send_async(
    response: Any,
    request: Request | _AsyncErrorStub,
    ctx: ExceptionDispatchContext,
) -> Any:
    """Await before_send hooks on a successful response, routing hook failures through the exception policy."""
    try:
        return await apply_before_send_async(response, request, ctx.before_send)
    except Exception as exc:
        return await handle_exception_async(
            exc,
            request,
            ctx,
            coerce_response=_coerce_response,
            run_before_send=False,
        )


async def _submit_before_send_async(
    response: Any,
    request: Request | _AsyncErrorStub,
    ctx: ExceptionDispatchContext,
    submit: Callable[[Any], None],
    background_tasks: tuple[Any, ...] = (),
) -> None:
    """Await before_send hooks, submit the resulting response, and execute any deferred background tasks."""
    submit(await _run_before_send_async(response, request, ctx))
    if background_tasks:
        await _run_background_tasks_async(background_tasks)


def _submit_with_before_send(
    raw: Any,
    request: Request | _AsyncErrorStub,
    request_id: int,
    status_code: int,
    ctx: ExceptionDispatchContext,
    submit: Callable[[Any], None],
    scheduler: "EventLoopPool | None",
) -> None:
    """Materialize a successful response, run before_send inline or on the scheduler, and submit it."""
    if _is_background_response(raw):
        bg_tasks = raw.iter_tasks()
        response = _materialize_background_response(raw, request_id, status_code, ctx.type_encoders)
    else:
        bg_tasks = ()
        response = _materialize_response(raw, request_id, status_code, ctx.type_encoders)
    if ctx.has_async_before_send and scheduler is not None:
        _schedule_coros(scheduler, [_submit_before_send_async(response, request, ctx, submit, bg_tasks)])
        return
    submit(_run_before_send_sync(response, request, ctx))
    if bg_tasks:
        _run_background_tasks_sync(bg_tasks, scheduler=scheduler)


async def _submit_exception_async(
    exc: Exception,
    request: Request | _AsyncErrorStub,
    ctx: ExceptionDispatchContext,
    submit: Callable[[Any], None],
) -> None:
    """Resolve an exception through the async exception policy and submit the resulting response."""
    submit(await handle_exception_async(exc, request, ctx, coerce_response=_coerce_response))


def _submit_exception(
    exc: Exception,
    request: Request | _AsyncErrorStub,
    ctx: ExceptionDispatchContext,
    submit: Callable[[Any], None],
    scheduler: "EventLoopPool | None",
) -> None:
    """Submit the policy response for an exception, scheduling async handlers and hooks when configured."""
    if ctx.has_async_exception_hooks and scheduler is not None:
        _schedule_coros(scheduler, [_submit_exception_async(exc, request, ctx, submit)])
        return
    submit(handle_exception_sync(exc, request, ctx, coerce_response=_coerce_response))


def _format_default_native_error(
    exc: Exception,
    request_id: int,
    method: str = "-",
    path: str = "-",
) -> Response:
    """Format a default-policy error response lazily for an unhandled native coroutine exception."""
    stub = _AsyncErrorStub(request_id, method, path)
    response = handle_exception_sync(exc, stub, _DEFAULT_EXCEPTION_CONTEXT, coerce_response=_coerce_response)
    if isinstance(response, Response):
        return response
    return _coerce_response(response, request_id, status_code=500)


@prepare_response_coercer
def _coerce_response(
    raw: Any,
    request_id: int,
    *,
    status_code: int = 200,
    type_encoders: TypeEncoders = None,
) -> Response:
    """Turn a handler return value into a Response object."""
    if isinstance(raw, Response):
        if raw.request_id == 0:
            raw.request_id = request_id
        return raw
    if _is_background_response(raw):
        return _materialize_background_response(raw, request_id, status_code, type_encoders)
    if isinstance(raw, bytes):
        body = raw
    elif isinstance(raw, bytearray | memoryview):
        return Response.from_buffer(status_code, raw, None, request_id)
    elif isinstance(raw, str):
        body = raw.encode("utf-8")
    else:
        unary_tuple = _extract_unary_tuple_response(raw)
        if unary_tuple is not None:
            tup_status, tup_headers, tup_body = unary_tuple
            return Response(
                status=tup_status,
                body=tup_body,
                headers=tup_headers or None,
                request_id=request_id,
            )
        stream_match = _extract_streaming_response(raw, default_status=status_code)
        if stream_match is not None:
            st_status, st_byte_headers, st_body = stream_match
            str_headers = _to_str_header_pairs(st_byte_headers)
            if isinstance(st_body, AsyncIterable):
                collected = run_async(_collect_async_stream_bytes(st_body))
            else:
                collected = _collect_sync_stream_bytes(st_body)
            return Response(
                status=st_status,
                body=collected,
                headers=str_headers or None,
                request_id=request_id,
            )
        special = serialize_fastpath_special_result(raw, default_status=status_code)
        if special is not None:
            sp_status, sp_headers, sp_body = special
            sp_str_headers = _to_str_header_pairs(list(sp_headers)) if sp_headers else None
            if isinstance(sp_body, memoryview):
                return Response.from_buffer(sp_status, sp_body, sp_str_headers, request_id)
            return Response(status=sp_status, body=sp_body, headers=sp_str_headers, request_id=request_id)
        body = encode_json_bytes_with_encoders(raw, type_encoders) if type_encoders else _DEFAULT_JSON_ENCODE(raw)
    return Response(status=status_code, body=body, request_id=request_id)


@prepare_response_coercer
def _coerce_middleware_response(
    raw: Any,
    request_id: int,
    *,
    status_code: int = 200,
    type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None,
    background_tasks: list[Any] | None = None,
    text_content_type: str | None = None,
) -> Response:
    """Convert a middleware, exception, or before_send result into a Response while collecting background tasks."""
    if _is_background_response(raw):
        if background_tasks is not None:
            background_tasks.extend(raw.iter_tasks())
        effective_status = raw.status_code if raw.status_code is not None else status_code
        inner = _coerce_middleware_response(
            raw.content,
            request_id,
            status_code=effective_status,
            type_encoders=type_encoders,
            background_tasks=background_tasks,
            text_content_type=text_content_type,
        )
        return _apply_background_overrides(
            inner,
            status_code=raw.status_code,
            headers=raw.headers,
            request_id=request_id,
        )
    if isinstance(raw, Response):
        if raw.request_id == 0 and request_id:
            raw.request_id = request_id
        return raw
    if isinstance(raw, bytes):
        return Response(status=status_code, body=raw, request_id=request_id)
    if isinstance(raw, _RAW_BUFFER_TYPES):
        return Response.from_buffer(status_code, raw, None, request_id)
    if isinstance(raw, str):
        headers = [("content-type", text_content_type)] if text_content_type is not None else None
        return Response(status=status_code, body=raw.encode("utf-8"), headers=headers, request_id=request_id)
    if raw is None and status_code in {204, 304}:
        return Response(status=status_code, body=b"", request_id=request_id)
    unary_tuple = _extract_unary_tuple_response(raw)
    if unary_tuple is not None:
        tup_status, tup_headers, tup_body = unary_tuple
        return Response(status=tup_status, body=tup_body, headers=tup_headers or None, request_id=request_id)
    special = serialize_fastpath_special_result(raw, default_status=status_code)
    if special is not None:
        sp_status, sp_headers, sp_body = special
        sp_str_headers = _to_str_header_pairs(list(sp_headers)) if sp_headers else None
        if isinstance(sp_body, memoryview):
            return Response.from_buffer(sp_status, sp_body, sp_str_headers, request_id)
        return Response(status=sp_status, body=sp_body, headers=sp_str_headers, request_id=request_id)
    body = encode_json_bytes_with_encoders(raw, type_encoders)
    return Response(
        status=status_code,
        body=body,
        headers=[("content-type", "application/json")],
        request_id=request_id,
    )


def _direct_submit_status(raw: Any, default_status: int) -> int:
    """Resolve the HTTP status code for a streaming, Arrow, storage, background, or tuple direct-submit response."""
    if _is_background_response(raw):
        if raw.status_code is not None:
            return raw.status_code
        return _direct_submit_status(raw.content, default_status)
    if isinstance(raw, Response):
        return raw.status
    if isinstance(raw, (RawJsonResponse, RawMsgPackResponse)):
        return default_status if raw.status == 200 else raw.status
    if isinstance(raw, tuple):
        if _is_response_tuple(raw):
            body = raw[2]
            if isinstance(body, bytes | bytearray | memoryview | str | TopicSubscription) or _is_stream_body(body):
                return raw[0]
        return default_status
    if _is_streaming_storage_response(raw):
        return raw.effective_status
    if isinstance(raw, msgspec.Struct):
        if getattr(type(raw), "to_fastpath_tuple", None) is not None:
            status = getattr(raw, "status_code", None)
            if status is None:
                status = getattr(raw, "status", None)
            if isinstance(status, int):
                return status
        return default_status
    if isinstance(raw, _PLAIN_RETURN_TYPES) or raw is None:
        return default_status
    stream = _extract_streaming_response(raw, default_status=default_status)
    return stream[0] if stream is not None else default_status


def _materialize_background_response(
    raw: "BackgroundResponse",
    request_id: int,
    status_code: int,
    type_encoders: TypeEncoders = None,
) -> Response:
    """Materialize a ``BackgroundResponse`` inner payload with its status code and header overrides."""
    effective_status = raw.status_code if raw.status_code is not None else status_code
    response = _materialize_response(raw.content, request_id, effective_status, type_encoders)
    return _apply_background_overrides(
        response,
        status_code=raw.status_code,
        headers=raw.headers,
        request_id=request_id,
    )


def _submit_background_response_sync(
    raw: "BackgroundResponse",
    *,
    request_id: int,
    submit: Callable[[Any], None],
    status_code: int = 200,
    type_encoders: TypeEncoders = None,
    scheduler: "EventLoopPool | None" = None,
    stream_submitter: Callable[..., None] | None = None,
    on_complete: Callable[[], Any] | None = None,
    before_send_ctx: ExceptionDispatchContext | None = None,
    request: Request | _AsyncErrorStub | None = None,
    on_status: Callable[[int], None] | None = None,
) -> None:
    """Submit a ``BackgroundResponse`` inner payload first, then execute its deferred background tasks."""
    bg_tasks = raw.iter_tasks()
    effective_status = raw.status_code if raw.status_code is not None else status_code
    if raw.headers is None and not isinstance(raw.content, Response) and _is_potential_special_return(raw.content):
        special_outcome = _dispatch_special_return(
            raw.content,
            request_id,
            submit,
            status_code=effective_status,
            stream_submitter=stream_submitter,
            before_send_ctx=before_send_ctx,
            request=request,
            on_status=on_status,
            type_encoders=type_encoders,
        )
        if special_outcome is True:
            _invoke_on_complete(on_complete, scheduler=scheduler)
            _run_background_tasks_sync(bg_tasks, scheduler=scheduler)
            return
        if inspect.iscoroutine(special_outcome):
            target_coro = _await_stream_then_background(special_outcome, on_complete, bg_tasks)
            if scheduler is not None:
                _schedule_coros(scheduler, [target_coro])
                return
            _run_or_schedule_coro(target_coro)
            return
    response = _materialize_background_response(raw, request_id, status_code, type_encoders)
    submit(response)
    _invoke_on_complete(on_complete, scheduler=scheduler)
    _run_background_tasks_sync(bg_tasks, scheduler=scheduler)


async def _submit_background_response_async(
    raw: "BackgroundResponse",
    *,
    request_id: int,
    err_target: Request | _AsyncErrorStub | None,
    ctx: ExceptionDispatchContext,
    active_submit: Callable[[Any], None],
    status_code: int = 200,
    stream_submitter: Callable[..., None] | None = None,
    err_method: str = "-",
    err_path: str = "-",
) -> None:
    """Submit a ``BackgroundResponse`` inner response asynchronously, then await its deferred background tasks."""
    bg_tasks = raw.iter_tasks()
    effective_status = raw.status_code if raw.status_code is not None else status_code
    if ctx.before_send and _runs_before_send(raw.content):
        resolved_target = err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
        response = _materialize_background_response(raw, request_id, status_code, ctx.type_encoders)
        active_submit(await _run_before_send_async(response, resolved_target, ctx))
    elif raw.headers is None and not isinstance(raw.content, Response) and _is_potential_special_return(raw.content):
        resolved_target = err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
        if ctx.before_send:
            status_box = [_direct_submit_status(raw.content, effective_status)]
            on_status: Callable[[int], None] | None = functools.partial(_set_status_box, status_box)
            before_send_ctx: ExceptionDispatchContext | None = ctx
            hook_target: Request | _AsyncErrorStub | None = resolved_target
        else:
            status_box = None
            on_status = None
            before_send_ctx = None
            hook_target = None
        special_outcome = _dispatch_special_return(
            raw.content,
            request_id,
            active_submit,
            status_code=effective_status,
            stream_submitter=stream_submitter,
            before_send_ctx=before_send_ctx,
            request=hook_target,
            on_status=on_status,
            type_encoders=ctx.type_encoders,
        )
        if special_outcome is True:
            if status_box is not None:
                await _notify_direct_submit_async(
                    ctx,
                    resolved_target,
                    status_box[0],
                )
        elif inspect.iscoroutine(special_outcome):
            try:
                await special_outcome
            finally:
                if status_box is not None:
                    await _notify_direct_submit_async(
                        ctx,
                        resolved_target,
                        status_box[0],
                    )
        else:
            response = _materialize_background_response(raw, request_id, status_code, ctx.type_encoders)
            active_submit(response)
            if ctx.before_send:
                await _notify_direct_submit_async(ctx, resolved_target, response.status)
    else:
        response = _materialize_background_response(raw, request_id, status_code, ctx.type_encoders)
        active_submit(response)
        if ctx.before_send:
            resolved_target = (
                err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
            )
            await _notify_direct_submit_async(ctx, resolved_target, response.status)
    if bg_tasks:
        await _run_background_tasks_async(bg_tasks)


def _submit_coerced(
    raw: Any,
    request_id: int,
    submit: Callable[[Any], None],
    submit_raw: Callable[..., None] | None = None,
    *,
    status_code: int = 200,
    type_encoders: TypeEncoders = None,
    scheduler: "EventLoopPool | None" = None,
    stream_submitter: Callable[..., None] | None = None,
    on_complete: Callable[[], None] | None = None,
    before_send_ctx: ExceptionDispatchContext | None = None,
    request: Request | _AsyncErrorStub | None = None,
    on_status: Callable[[int], None] | None = None,
) -> None:
    """Submit a handler response using raw fastpath, progressive stream frames, or Py<Response> fallback."""
    raw_type = type(raw)
    if raw_type is dict or raw_type is list:
        if submit_raw is None:
            submit(_coerce_response(raw, request_id, status_code=status_code, type_encoders=type_encoders))
        else:
            submit_raw(
                request_id,
                status_code,
                encode_json_bytes_with_encoders(raw, type_encoders) if type_encoders else _DEFAULT_JSON_ENCODE(raw),
                _JSON_CONTENT_TYPE_COMPACT,
            )
        _invoke_on_complete(on_complete, scheduler=scheduler)
        return
    if submit_raw is not None:
        if isinstance(raw, _RAW_BUFFER_TYPES):
            submit_raw(request_id, status_code, raw)
            _invoke_on_complete(on_complete, scheduler=scheduler)
            return
        if isinstance(raw, str):
            submit_raw(request_id, status_code, raw.encode("utf-8"))
            _invoke_on_complete(on_complete, scheduler=scheduler)
            return
    if isinstance(raw, Response):
        if raw.request_id == 0:
            raw.request_id = request_id
        submit(raw)
        _invoke_on_complete(on_complete, scheduler=scheduler)
        return
    if _is_background_response(raw):
        _submit_background_response_sync(
            raw,
            request_id=request_id,
            submit=submit,
            type_encoders=type_encoders,
            status_code=status_code,
            scheduler=scheduler,
            stream_submitter=stream_submitter,
            on_complete=on_complete,
            before_send_ctx=before_send_ctx,
            request=request,
            on_status=on_status,
        )
        return

    special_outcome = _dispatch_special_return(
        raw,
        request_id,
        submit,
        status_code=status_code,
        stream_submitter=stream_submitter,
        before_send_ctx=before_send_ctx,
        request=request,
        on_status=on_status,
        type_encoders=type_encoders,
    )
    if special_outcome is True:
        _invoke_on_complete(on_complete, scheduler=scheduler)
        return
    if inspect.iscoroutine(special_outcome):
        target_coro = (
            _await_with_completion(special_outcome, on_complete) if on_complete is not None else special_outcome
        )
        if scheduler is not None:
            _schedule_coros(scheduler, [target_coro])
            return
        _run_or_schedule_coro(target_coro)
        return

    if submit_raw is not None:
        submit_raw(
            request_id,
            status_code,
            encode_json_bytes_with_encoders(raw, type_encoders) if type_encoders else _DEFAULT_JSON_ENCODE(raw),
            _JSON_CONTENT_TYPE_COMPACT,
        )
        _invoke_on_complete(on_complete, scheduler=scheduler)
        return

    submit(_coerce_response(raw, request_id, status_code=status_code, type_encoders=type_encoders))
    _invoke_on_complete(on_complete, scheduler=scheduler)


async def _await_async_item(
    coro: Coroutine[Any, Any, Any],
    request_id: int,
    err_target: Request | _AsyncErrorStub | None,
    active_submit: Callable[[Any], None],
    active_submit_raw: Callable[..., None] | None,
    status_code: int = 200,
    stream_submitter: Callable[..., None] | None = None,
    exception_context: ExceptionDispatchContext | None = None,
    *,
    err_method: str = "-",
    err_path: str = "-",
    content_type: ResponseContentType | None = None,
) -> None:
    """Await a pre-invoked handler coroutine and submit its response or policy error response."""
    ctx = exception_context if exception_context is not None else _DEFAULT_EXCEPTION_CONTEXT
    obs_hooks = ctx.observation_before_send
    has_mutating = ctx.has_mutating_before_send
    try:
        raw = await coro
        raw_type = type(raw)
        if (
            (raw_type is dict or raw_type is list)
            and not has_mutating
            and (content_type is None or content_type.raw is None)
        ):
            if active_submit_raw is not None:
                encoded = (
                    encode_json_bytes_with_encoders(raw, ctx.type_encoders)
                    if ctx.type_encoders
                    else _DEFAULT_JSON_ENCODE(raw)
                )
                header_bytes = _JSON_CONTENT_TYPE_COMPACT
                if obs_hooks:
                    resolved_target = (
                        err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
                    )
                    obs_headers = await apply_observation_before_send_async(resolved_target, status_code, obs_hooks)
                    if obs_headers is not None:
                        header_bytes = header_bytes + obs_headers
                active_submit_raw(request_id, status_code, encoded, header_bytes)
                return
            if obs_hooks:
                resolved_target = (
                    err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
                )
                response = _materialize_response(raw, request_id, status_code, ctx.type_encoders)
                active_submit(await _run_before_send_async(response, resolved_target, ctx))
                return
            active_submit(_coerce_response(raw, request_id, status_code=status_code, type_encoders=ctx.type_encoders))
            return
        if _is_background_response(raw):
            await _submit_background_response_async(
                raw,
                request_id=request_id,
                err_target=err_target,
                ctx=ctx,
                active_submit=active_submit,
                status_code=status_code,
                stream_submitter=stream_submitter,
                err_method=err_method,
                err_path=err_path,
            )
            return
        if (has_mutating or active_submit_raw is None) and content_type is not None and content_type.raw is not None:
            raw = _apply_content_type(raw, request_id, status_code, content_type, ctx.type_encoders)
        if has_mutating and _runs_before_send(raw):
            resolved_target = (
                err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
            )
            response = _materialize_response(raw, request_id, status_code, ctx.type_encoders)
            active_submit(await _run_before_send_async(response, resolved_target, ctx))
            return
        if isinstance(raw, Response):
            if raw.request_id == 0:
                raw.request_id = request_id
            if obs_hooks:
                resolved_target = (
                    err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
                )
                active_submit(await _run_before_send_async(raw, resolved_target, ctx))
                return
            active_submit(raw)
            return
        if active_submit_raw is not None:
            if isinstance(raw, _RAW_BUFFER_TYPES):
                obs_headers = None
                if obs_hooks:
                    resolved_target = (
                        err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
                    )
                    obs_headers = await apply_observation_before_send_async(resolved_target, status_code, obs_hooks)
                combined_hdr = _combine_raw_headers(
                    content_type.raw_header if content_type is not None else None,
                    obs_headers,
                )
                if combined_hdr is not None:
                    active_submit_raw(request_id, status_code, raw, combined_hdr)
                else:
                    active_submit_raw(request_id, status_code, raw)
                return
            if isinstance(raw, str):
                obs_headers = None
                if obs_hooks:
                    resolved_target = (
                        err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
                    )
                    obs_headers = await apply_observation_before_send_async(resolved_target, status_code, obs_hooks)
                combined_hdr = _combine_raw_headers(
                    content_type.raw_header if content_type is not None else None,
                    obs_headers,
                )
                encoded_str = raw.encode("utf-8")
                if combined_hdr is not None:
                    active_submit_raw(request_id, status_code, encoded_str, combined_hdr)
                else:
                    active_submit_raw(request_id, status_code, encoded_str)
                return
        if obs_hooks and _is_potential_special_return(raw) and _runs_before_send(raw):
            resolved_target = (
                err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
            )
            response = _materialize_response(raw, request_id, status_code, ctx.type_encoders)
            active_submit(await _run_before_send_async(response, resolved_target, ctx))
            return
        if ctx.before_send:
            resolved_special_target: Request | _AsyncErrorStub | None = (
                err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
            )
            status_box = [_direct_submit_status(raw, status_code)]
            on_status: Callable[[int], None] | None = functools.partial(_set_status_box, status_box)
            before_send_ctx: ExceptionDispatchContext | None = ctx
        else:
            resolved_special_target = None
            status_box = None
            on_status = None
            before_send_ctx = None
        special_outcome = _dispatch_special_return(
            raw,
            request_id,
            active_submit,
            status_code=status_code,
            stream_submitter=stream_submitter,
            before_send_ctx=before_send_ctx,
            request=resolved_special_target,
            on_status=on_status,
            type_encoders=ctx.type_encoders,
        )
        if special_outcome is True:
            if status_box is not None and resolved_special_target is not None:
                await _notify_direct_submit_async(ctx, resolved_special_target, status_box[0])
            return
        if inspect.iscoroutine(special_outcome):
            try:
                await special_outcome
            finally:
                if status_box is not None and resolved_special_target is not None:
                    await _notify_direct_submit_async(ctx, resolved_special_target, status_box[0])
            return
        if active_submit_raw is not None:
            encoded = (
                content_type.encode_body(raw, ctx.type_encoders)
                if content_type is not None
                else (
                    encode_json_bytes_with_encoders(raw, ctx.type_encoders)
                    if ctx.type_encoders
                    else _DEFAULT_JSON_ENCODE(raw)
                )
            )
            base_hdr = content_type.encoded_header if content_type is not None else _JSON_CONTENT_TYPE_COMPACT
            if obs_hooks:
                resolved_target = (
                    err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
                )
                obs_headers = await apply_observation_before_send_async(resolved_target, status_code, obs_hooks)
                if obs_headers is not None:
                    base_hdr = base_hdr + obs_headers
            active_submit_raw(request_id, status_code, encoded, base_hdr)
            return
        if obs_hooks:
            resolved_target = (
                err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
            )
            response = _materialize_response(raw, request_id, status_code, ctx.type_encoders)
            active_submit(await _run_before_send_async(response, resolved_target, ctx))
            return
        active_submit(_coerce_response(raw, request_id, status_code=status_code, type_encoders=ctx.type_encoders))
        if ctx.before_send:
            resolved_target = (
                err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
            )
            await _notify_direct_submit_async(ctx, resolved_target, _direct_submit_status(raw, status_code))
    except Exception as exc:
        resolved_target = err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
        active_submit(await handle_exception_async(exc, resolved_target, ctx, coerce_response=_coerce_response))


def _runs_before_send(raw: Any) -> bool:
    """Return True when before_send hooks apply to a successful handler result.

    Hooks run on every fully buffered result: a native response, a JSON or byte payload, a buffered
    response struct such as an HTMX fragment or Inertia page, and a ``BackgroundResponse`` wrapping a
    buffered payload. Streaming, Arrow, storage, and tuple results keep their direct submission path.
    """
    if _is_background_response(raw):
        return _runs_before_send(raw.content)
    if isinstance(raw, (Response, RawJsonResponse, RawMsgPackResponse)) or not _is_potential_special_return(raw):
        return True
    return isinstance(raw, msgspec.Struct) and not _is_streaming_storage_response(raw)


def _dispatch_special_return(
    raw: Any,
    request_id: int,
    submit: Callable[[Any], None],
    *,
    status_code: int = 200,
    stream_submitter: Callable[..., None] | None = None,
    before_send_ctx: ExceptionDispatchContext | None = None,
    request: Request | _AsyncErrorStub | None = None,
    on_status: Callable[[int], None] | None = None,
    apply_headers: bool = True,
    type_encoders: TypeEncoders = None,
) -> bool | Coroutine[Any, Any, None]:
    """Handle gRPC streams, Arrow, StreamingStorageResponse, BackgroundResponse, unary tuples, or sync/async streaming returns."""
    if _is_background_response(raw):
        bg_tasks = raw.iter_tasks()
        inner = raw.content
        eff_status = raw.status_code if raw.status_code is not None else status_code
        inner_sentinel = _make_special_middleware_sentinel(inner, request_id, status_code=eff_status)
        if inner_sentinel is not None or _is_async_storage_response(inner):
            if inner_sentinel is not None and raw.headers:
                base_hdrs = list(inner_sentinel.headers)
                base_hdrs.extend(_normalize_header_pairs(raw.headers))
                inner = _merge_special_response_headers(inner, status_code=eff_status, extra_headers=base_hdrs)
            dispatched = _dispatch_special_return(
                inner,
                request_id,
                submit,
                status_code=eff_status,
                stream_submitter=stream_submitter,
                before_send_ctx=before_send_ctx,
                request=request,
                on_status=on_status,
                apply_headers=apply_headers,
                type_encoders=type_encoders,
            )
            if inspect.iscoroutine(dispatched):
                return _run_after_special_dispatch(dispatched, bg_tasks)
        else:
            response = _materialize_background_response(raw, request_id, status_code, type_encoders)
            submit(response)
        if not bg_tasks:
            return True
        if any(
            _is_queued_background_task(task)
            or inspect.iscoroutinefunction(task)
            or (not inspect.isclass(task) and inspect.iscoroutinefunction(type(task).__call__))
            for task in bg_tasks
        ):
            return _run_background_tasks_async(bg_tasks)
        _run_background_tasks_sync(bg_tasks)
        return True
    return _dispatch_stream(
        raw,
        request_id,
        submit,
        status_code=status_code,
        stream_submitter=stream_submitter,
        before_send_ctx=before_send_ctx,
        request=request,
        on_status=on_status,
        apply_headers=apply_headers,
    )
