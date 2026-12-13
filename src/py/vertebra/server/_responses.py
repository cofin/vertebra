"""Response coercion, header and streaming helpers, special-return submission, and worker executor lifecycle."""

import asyncio
import contextlib
import dataclasses
import functools
import inspect
import logging
import re
import sys
import threading
from collections.abc import AsyncIterable, Buffer, Callable, Coroutine, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, Final, TypeGuard, cast

import msgspec

from vertebra._vertebra import (
    STREAM_FLAG_ERROR,
    STREAM_FLAG_FINAL,
    STREAM_FLAG_HEADERS_SENT,
    STREAM_FLAG_STREAMING,
    STREAM_FLAG_TRAILERS,
    GrpcResponseStream,
    RawJsonResponse,
    RawMsgPackResponse,
    Request,
    Response,
    TopicSubscription,
    submit_batch_raw,
    submit_stream_frame,
    submit_topic_subscription,
)
from vertebra._vertebra import (
    ArrowCursor as RustArrowCursor,
)
from vertebra.db.arrow import ArrowCursor
from vertebra.framework._exceptions import NotFoundException, _UnrenderableMediaTypeError, get_exception_handler
from vertebra.server._exception_policy import (
    ExceptionDispatchContext,
    apply_before_send_async,
    apply_before_send_sync,
    handle_exception_async,
    handle_exception_sync,
)
from vertebra.server._fastpath import serialize_fastpath_special_result
from vertebra.server._loops import spawn_loop_task
from vertebra.storage._streaming import StreamingStorageResponse
from vertebra.typing import UnsupportedBackendError
from vertebra.utils.serializers import (
    JSONSerializer,
    encode_json_bytes_with_encoders,
    encode_msgpack_bytes_with_encoders,
)

if TYPE_CHECKING:
    from vertebra.framework._router import Route
    from vertebra.framework.queues.background import BackgroundResponse, QueuedBackgroundTask
    from vertebra.server._loops import EventLoopPool

__all__ = (
    "ResponseContentType",
    "_apply_content_type",
    "_await_async_item",
    "_build_response_content_type",
    "_build_route_exception_context",
    "_classify_return_type",
    "_format_default_native_error",
    "_guard_native_coro",
    "_has_custom_not_found",
    "_media_type_content_type",
    "_submit_coerced",
    "_submit_exception",
    "_submit_with_before_send",
    "get_worker_executor",
    "shutdown_worker_executor",
    "submit_response",
    "submit_response_raw",
)

log = logging.getLogger(__name__)
_EXECUTOR_LOCK = threading.Lock()
_WORKER_EXECUTOR: ThreadPoolExecutor | None = None
_JSON_CONTENT_TYPE_COMPACT = b"\x0ccontent-type\x10\x00application/json"
_RAW_BUFFER_TYPES = (bytes, bytearray, memoryview)
_PLAIN_RETURN_TYPES: Final = (dict, list, bool, int, float, bytes, bytearray, memoryview, str, Response)
_DIRECT_SUBMIT_TYPES: Final = (
    RawJsonResponse,
    RawMsgPackResponse,
    ArrowCursor,
    RustArrowCursor,
    StreamingStorageResponse,
    TopicSubscription,
    GrpcResponseStream,
)
_DEFAULT_JSON_ENCODE: Final = JSONSerializer.default().encode_bytes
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


@functools.lru_cache(maxsize=_RETURN_KIND_CACHE_MAX)
def _cached_return_kind(raw_type: type[Any]) -> int:
    """Classify nominal types only. Dynamic response attributes need an instance check."""
    if issubclass(raw_type, _RAW_BUFFER_TYPES):
        return _RETURN_KIND_BYTES
    if issubclass(raw_type, str):
        return _RETURN_KIND_STR
    if issubclass(raw_type, Response):
        return _RETURN_KIND_RESPONSE
    if issubclass(raw_type, _DIRECT_SUBMIT_TYPES):
        return _RETURN_KIND_DIRECT_SUBMIT
    return _RETURN_KIND_OTHER


def _classify_return_type(raw_type: type[Any]) -> int:
    """Avoid invoking user metaclass equality and hash functions on response objects."""
    if type(raw_type) is not type:
        return _cached_return_kind.__wrapped__(raw_type)
    return _BASE_RETURN_KINDS.get(raw_type) or _cached_return_kind(cast("Any", raw_type))


_DEFAULT_EXCEPTION_CONTEXT: Final[ExceptionDispatchContext] = ExceptionDispatchContext()
_SYNTHETIC_NOT_FOUND: Final[NotFoundException] = NotFoundException()
_JSON_MEDIA_TYPE: Final = "application/json"
_JSON_MEDIA_TYPE_PATTERN: Final = re.compile(r"^application/(?:.+\+)?json")
_MSGPACK_MEDIA_TYPE: Final = "application/x-msgpack"
_TEXT_MEDIA_TYPE: Final = "text/plain"

type TypeEncoders = Mapping[Any, Callable[[Any], Any]] | None
type BodyEncoder = Callable[[Any, TypeEncoders], bytes]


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


class ResponseContentType(msgspec.Struct, frozen=True):
    """Route-level ``content-type`` headers and body encoder for plain handler results."""

    raw: str | None = None
    """Header value for ``str`` and byte results; ``None`` sends no ``content-type``."""
    raw_header: bytes | None = None
    """Compact-encoded ``raw`` header for the batched raw submit path."""
    encode: BodyEncoder | None = None
    """Body encoder for results other than ``str`` and bytes; ``None`` encodes them as JSON."""
    encoded_header: bytes = _JSON_CONTENT_TYPE_COMPACT
    """Compact-encoded header for results other than ``str`` and bytes."""

    def encode_body(self, raw: Any, type_encoders: TypeEncoders) -> bytes:
        """Encode a buffered result using the route format and effective application encoders."""
        if self.encode is not None:
            return self.encode(raw, type_encoders)
        if type_encoders:
            return encode_json_bytes_with_encoders(raw, type_encoders)
        return _DEFAULT_JSON_ENCODE(raw)


_DEFAULT_CONTENT_TYPE: Final = ResponseContentType()


def _encode_content_type_header(value: str) -> bytes:
    """Encode one ``content-type`` header in the compact raw-submit layout."""
    encoded = value.encode("latin-1")
    return b"\x0ccontent-type" + len(encoded).to_bytes(2, "little") + encoded


def _build_response_content_type(raw: str, encode: BodyEncoder | None = None) -> ResponseContentType:
    """Build route content types sending ``raw`` for every result.

    Args:
        raw: ``content-type`` value for every result.
        encode: Body encoder for results other than ``str`` and bytes, or ``None`` for the default JSON encoder.

    Returns:
        The route content types with their compact headers.
    """
    header = _encode_content_type_header(raw)
    return ResponseContentType(
        raw=raw,
        raw_header=header,
        encode=encode,
        encoded_header=_JSON_CONTENT_TYPE_COMPACT if encode is None else header,
    )


def _media_type_content_type(media_type: str) -> ResponseContentType:
    """Build route content types for a ``media_type``, choosing the body encoder Litestar 2.x uses.

    ``str`` results are sent UTF-8 encoded and byte results unchanged under every media type. Other
    results are encoded as MessagePack for ``application/x-msgpack`` and as JSON for ``application/json``
    and ``+json`` types. A ``text/*`` type sends falsy results as an empty body, and any other
    combination raises ``ImproperConfigurationError``. ``text/*`` headers carry a UTF-8 charset.

    Args:
        media_type: Route media type without parameters, such as ``text/html``.

    Returns:
        The route content types with their compact headers and body encoder.
    """
    encode: BodyEncoder
    if media_type == _MSGPACK_MEDIA_TYPE:
        encode = _encode_msgpack_body
    elif _JSON_MEDIA_TYPE_PATTERN.match(media_type):
        encode = encode_json_bytes_with_encoders
    elif media_type.startswith("text/"):
        resolved_content_type = f"{media_type}; charset=utf-8"
        encode = functools.partial(_encode_text_body, resolved_content_type)
        return _build_response_content_type(resolved_content_type, encode)
    else:
        encode = functools.partial(_reject_body, media_type)
    return _build_response_content_type(media_type, encode)


def _encode_msgpack_body(raw: Any, type_encoders: TypeEncoders) -> bytes:
    """Encode a handler result as MessagePack."""
    return encode_msgpack_bytes_with_encoders(raw, type_encoders)


def _encode_text_body(resolved_content_type: str, raw: Any, type_encoders: TypeEncoders) -> bytes:
    """Send a falsy result under a ``text/*`` media type as an empty body.

    Raises:
        _UnrenderableMediaTypeError: If the result is truthy.
    """
    if not raw:
        return b""
    return _reject_body(resolved_content_type, raw, type_encoders)


def _reject_body(resolved_content_type: str, raw: Any, type_encoders: TypeEncoders) -> bytes:
    """Reject a result the route media type cannot encode.

    Raises:
        _UnrenderableMediaTypeError: Always.
    """
    del type_encoders
    msg = f"unsupported media_type {resolved_content_type} for content {raw!r}"
    raise _UnrenderableMediaTypeError(msg, response_content_type=resolved_content_type)


def _apply_content_type(
    raw: Any,
    request_id: int,
    status_code: int,
    content_type: ResponseContentType,
    type_encoders: TypeEncoders = None,
) -> Any:
    """Return a plain handler result as a ``Response`` carrying the route content type.

    Args:
        raw: Handler return value.
        request_id: Request identifier stamped on a built ``Response``.
        status_code: Route status code.
        content_type: Route content types.
        type_encoders: Custom JSON type encoders for JSON-encoded results.

    Returns:
        A ``Response`` for ``str``, byte, and route-encoded results, otherwise ``raw`` unchanged.
    """
    raw_value = content_type.raw
    if raw_value is None:
        return raw
    if isinstance(raw, str):
        return Response(
            status=status_code,
            body=raw.encode("utf-8"),
            headers=[("content-type", raw_value)],
            request_id=request_id,
        )
    if isinstance(raw, bytes):
        return Response(status=status_code, body=raw, headers=[("content-type", raw_value)], request_id=request_id)
    if isinstance(raw, bytearray | memoryview):
        return Response.from_buffer(status_code, raw, [("content-type", raw_value)], request_id)
    encode = content_type.encode
    if (
        encode is not None
        and not isinstance(raw, Response)
        and not inspect.isgenerator(raw)
        and not _is_potential_special_return(raw)
    ):
        return Response(
            status=status_code,
            body=encode(raw, type_encoders),
            headers=[("content-type", raw_value)],
            request_id=request_id,
        )
    return raw


def get_worker_executor(min_workers: int = 32) -> ThreadPoolExecutor:
    """Return the lazily initialized worker-scoped ThreadPoolExecutor."""
    global _WORKER_EXECUTOR
    with _EXECUTOR_LOCK:
        if _WORKER_EXECUTOR is None:
            _WORKER_EXECUTOR = ThreadPoolExecutor(
                max_workers=max(1, min_workers),
                thread_name_prefix="vertebra-worker",
            )
        return _WORKER_EXECUTOR


def shutdown_worker_executor(wait: bool = True) -> None:
    """Atomically clear and shut down the cached worker-scoped ThreadPoolExecutor."""
    global _WORKER_EXECUTOR
    with _EXECUTOR_LOCK:
        pool = _WORKER_EXECUTOR
        _WORKER_EXECUTOR = None
    if pool is not None:
        pool.shutdown(wait=wait)


class _AsyncErrorStub(msgspec.Struct, frozen=True, gc=False):
    """Lightweight request metadata carrier avoiding BatchSnapshot retention across await."""

    request_id: int
    method: str = "-"
    path: str = "-"


def _schedule_coros(scheduler: "EventLoopPool", coros: list[Coroutine[Any, Any, Any]]) -> None:
    """Schedule coroutines onto an EventLoopPool with a single cross-thread wake."""
    if not coros:
        return
    scheduler.spawn_batch(coros)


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
        bool(ctx.before_send)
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


async def _guard_native_coro(
    coro: Any,
    stub: _AsyncErrorStub,
    ctx: ExceptionDispatchContext,
) -> Any:
    """Await a native-batch handler coroutine, converting exceptions into policy responses."""
    try:
        return await coro
    except Exception as exc:
        return await handle_exception_async(exc, stub, ctx)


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
                collected = asyncio.run(_collect_async_stream_bytes(st_body))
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
    if isinstance(raw, StreamingStorageResponse):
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


def _is_background_response(raw: Any) -> TypeGuard["BackgroundResponse"]:
    """Return True when ``raw`` is a ``BackgroundResponse`` without eagerly importing queues."""
    if not isinstance(raw, msgspec.Struct):
        return False
    bg_mod = sys.modules.get("vertebra.framework.queues.background")
    if bg_mod is None:
        return False
    bg_cls = getattr(bg_mod, "BackgroundResponse", None)
    return isinstance(bg_cls, type) and isinstance(raw, bg_cls)


def _is_queued_background_task(task: Any) -> TypeGuard["QueuedBackgroundTask"]:
    """Return True when ``task`` is a ``QueuedBackgroundTask`` without eagerly importing queues."""
    bg_mod = sys.modules.get("vertebra.framework.queues.background")
    if bg_mod is None:
        return False
    task_cls = getattr(bg_mod, "QueuedBackgroundTask", None)
    return isinstance(task_cls, type) and isinstance(task, task_cls)


def _apply_background_overrides(
    response: Response,
    *,
    status_code: int | None,
    headers: Mapping[str, str] | None,
    request_id: int,
) -> Response:
    """Apply optional ``BackgroundResponse`` status code and header overrides onto a materialized ``Response``."""
    if response.request_id == 0 and request_id:
        response.request_id = request_id
    if status_code is None and not headers:
        return response
    effective_status = status_code if status_code is not None else response.status
    existing = _to_str_header_pairs(response.headers)
    if headers:
        override_keys = {k.lower() for k in headers}
        merged = [(k, v) for k, v in existing if k.lower() not in override_keys]
        merged.extend((str(k), str(v)) for k, v in headers.items())
    else:
        if effective_status == response.status:
            return response
        merged = existing
    return Response(
        status=effective_status,
        body=response.body,
        headers=merged or None,
        request_id=response.request_id or request_id,
    )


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


def _run_or_schedule_coro(coro: Coroutine[Any, Any, Any]) -> None:
    """Run ``coro`` inline via ``asyncio.run`` or schedule it onto the active running event loop."""
    try:
        running_loop = asyncio.get_running_loop()
    except RuntimeError:
        asyncio.run(coro)
        return
    spawn_loop_task(running_loop, coro)


async def _await_coro_discard(awaitable: Any) -> None:
    """Await a generic awaitable and discard its return value."""
    await awaitable


async def _run_background_tasks_async(tasks: Sequence[Any]) -> None:
    """Execute deferred background callables sequentially after response submission, logging failures."""
    for task in tasks:
        try:
            result = task()
            if inspect.isawaitable(result):
                await result
        except Exception:
            log.exception("Background task %r failed after response submission", task)


async def _run_background_tail_async(
    first_awaitable: Any,
    first_task: Any,
    remaining_tasks: Sequence[Any],
) -> None:
    """Await an in-flight async background task and continue executing remaining deferred tasks sequentially."""
    try:
        await first_awaitable
    except Exception:
        log.exception("Background task %r failed after response submission", first_task)
    if remaining_tasks:
        await _run_background_tasks_async(remaining_tasks)


def _run_background_tasks_sync(
    tasks: Sequence[Any],
    *,
    scheduler: "EventLoopPool | None" = None,
    coro_runner: Callable[[Coroutine[Any, Any, Any]], Any] | None = None,
) -> None:
    """Execute deferred background callables after response submission in synchronous dispatch."""
    for idx, task in enumerate(tasks):
        try:
            if _is_queued_background_task(task):
                try:
                    task.run_sync()
                except UnsupportedBackendError:
                    result: Any = task()
                else:
                    continue
            else:
                result = task()
            if inspect.isawaitable(result):
                coro = _run_background_tail_async(result, task, tasks[idx + 1 :])
                if coro_runner is not None:
                    coro_runner(coro)
                elif scheduler is not None:
                    _schedule_coros(scheduler, [coro])
                else:
                    _run_or_schedule_coro(coro)
                return
        except Exception:
            log.exception("Background task %r failed after response submission", task)


async def _notify_direct_submit_tail_async(
    first_awaitable: Any,
    first_hook: Any,
    remaining_hooks: Sequence[Any],
    request: Request | _AsyncErrorStub,
    status_code: int,
) -> None:
    """Await an in-flight async ``on_direct_submit`` hook and continue notifying remaining hooks."""
    try:
        await first_awaitable
    except Exception:
        log.exception("on_direct_submit hook %r failed for request %s", first_hook, request.request_id)
    for hook in remaining_hooks:
        on_direct = getattr(hook, "on_direct_submit", None)
        if on_direct is None:
            continue
        try:
            result = on_direct(request, status_code)
            if inspect.isawaitable(result):
                await result
        except Exception:
            log.exception("on_direct_submit hook %r failed for request %s", hook, request.request_id)


async def _notify_direct_submit_async(
    ctx: ExceptionDispatchContext,
    request: Request | _AsyncErrorStub,
    status_code: int,
) -> None:
    """Notify ``before_send`` hooks on direct-submit completion, awaiting async hooks cleanly."""
    for hook in ctx.before_send:
        on_direct = getattr(hook, "on_direct_submit", None)
        if on_direct is None:
            continue
        try:
            result = on_direct(request, status_code)
            if inspect.isawaitable(result):
                await result
        except Exception:
            log.exception("on_direct_submit hook %r failed for request %s", hook, request.request_id)


def _notify_direct_submit(
    ctx: ExceptionDispatchContext,
    request: Request | _AsyncErrorStub,
    status_code: int,
    *,
    scheduler: "EventLoopPool | None" = None,
    coro_runner: Callable[[Coroutine[Any, Any, Any]], Any] | None = None,
) -> None:
    """Notify ``before_send`` hooks that opt into direct-submit completion cleanup."""
    for idx, hook in enumerate(ctx.before_send):
        on_direct = getattr(hook, "on_direct_submit", None)
        if on_direct is None:
            continue
        try:
            result = on_direct(request, status_code)
            if inspect.isawaitable(result):
                coro = _notify_direct_submit_tail_async(
                    result,
                    hook,
                    ctx.before_send[idx + 1 :],
                    request,
                    status_code,
                )
                if coro_runner is not None:
                    coro_runner(coro)
                elif scheduler is not None:
                    _schedule_coros(scheduler, [coro])
                else:
                    _run_or_schedule_coro(coro)
                return
        except Exception:
            log.exception("on_direct_submit hook %r failed for request %s", hook, request.request_id)


def _invoke_on_complete(
    on_complete: Callable[[], Any] | None,
    *,
    scheduler: "EventLoopPool | None" = None,
) -> None:
    """Invoke an optional completion callback, forwarding ``scheduler`` to ``_notify_direct_submit`` partials."""
    if on_complete is None:
        return
    if (
        scheduler is not None
        and isinstance(on_complete, functools.partial)
        and on_complete.func is _notify_direct_submit
        and "scheduler" not in on_complete.keywords
    ):
        on_complete(scheduler=scheduler)
        return
    res = on_complete()
    if inspect.isawaitable(res):
        coro = _await_coro_discard(res)
        if scheduler is not None:
            _schedule_coros(scheduler, [coro])
        else:
            _run_or_schedule_coro(coro)


async def _invoke_on_complete_async(on_complete: Callable[[], Any]) -> None:
    """Invoke a completion callback asynchronously, awaiting ``_notify_direct_submit`` partials directly."""
    if isinstance(on_complete, functools.partial) and on_complete.func is _notify_direct_submit:
        args = on_complete.args
        kwargs = on_complete.keywords
        ctx: ExceptionDispatchContext = args[0] if len(args) > 0 else kwargs["ctx"]
        req: Request | _AsyncErrorStub = args[1] if len(args) > 1 else kwargs["request"]
        st: int = args[2] if len(args) > 2 else kwargs["status_code"]
        await _notify_direct_submit_async(ctx, req, st)
        return
    res = on_complete()
    if inspect.isawaitable(res):
        await res


async def _await_with_completion(coro: Coroutine[Any, Any, Any], on_complete: Callable[[], Any]) -> None:
    """Await a streaming response coroutine and invoke ``on_complete`` when it finishes."""
    try:
        await coro
    finally:
        await _invoke_on_complete_async(on_complete)


async def _await_stream_then_background(
    coro: Coroutine[Any, Any, Any],
    on_complete: Callable[[], Any] | None,
    background_tasks: tuple[Any, ...],
) -> None:
    """Await a streaming inner response, invoke completion hooks, then execute deferred background tasks."""
    try:
        await coro
    finally:
        if on_complete is not None:
            await _invoke_on_complete_async(on_complete)
        if background_tasks:
            await _run_background_tasks_async(background_tasks)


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
        special_outcome = _dispatch_special_return(
            raw.content,
            request_id,
            active_submit,
            status_code=effective_status,
            stream_submitter=stream_submitter,
        )
        if special_outcome is True:
            if ctx.before_send:
                resolved_target = (
                    err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
                )
                await _notify_direct_submit_async(
                    ctx,
                    resolved_target,
                    _direct_submit_status(raw.content, effective_status),
                )
        elif inspect.iscoroutine(special_outcome):
            try:
                await special_outcome
            finally:
                if ctx.before_send:
                    resolved_target = (
                        err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
                    )
                    await _notify_direct_submit_async(
                        ctx,
                        resolved_target,
                        _direct_submit_status(raw.content, effective_status),
                    )
        else:
            response = _materialize_background_response(raw, request_id, status_code, ctx.type_encoders)
            active_submit(response)
            if ctx.before_send:
                resolved_target = (
                    err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
                )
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
                _DEFAULT_CONTENT_TYPE.encode_body(raw, type_encoders),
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
        )
        return

    special_outcome = _dispatch_special_return(
        raw,
        request_id,
        submit,
        status_code=status_code,
        stream_submitter=stream_submitter,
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
            request_id, status_code, _DEFAULT_CONTENT_TYPE.encode_body(raw, type_encoders), _JSON_CONTENT_TYPE_COMPACT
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
    try:
        raw = await coro
        raw_type = type(raw)
        if (
            (raw_type is dict or raw_type is list)
            and not ctx.before_send
            and (content_type is None or content_type.raw is None)
        ):
            if active_submit_raw is None:
                active_submit(
                    _coerce_response(raw, request_id, status_code=status_code, type_encoders=ctx.type_encoders)
                )
            else:
                encoded = (
                    encode_json_bytes_with_encoders(raw, ctx.type_encoders)
                    if ctx.type_encoders
                    else _DEFAULT_JSON_ENCODE(raw)
                )
                active_submit_raw(request_id, status_code, encoded, _JSON_CONTENT_TYPE_COMPACT)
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
        if content_type is not None and content_type.raw is not None:
            raw = _apply_content_type(raw, request_id, status_code, content_type, ctx.type_encoders)
        if ctx.before_send and _runs_before_send(raw):
            resolved_target = (
                err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
            )
            response = _materialize_response(raw, request_id, status_code, ctx.type_encoders)
            active_submit(await _run_before_send_async(response, resolved_target, ctx))
            return
        if active_submit_raw is not None:
            if isinstance(raw, _RAW_BUFFER_TYPES):
                active_submit_raw(request_id, status_code, raw)
                return
            if isinstance(raw, str):
                active_submit_raw(request_id, status_code, raw.encode("utf-8"))
                return
        if isinstance(raw, Response):
            if raw.request_id == 0:
                raw.request_id = request_id
            active_submit(raw)
            return
        special_outcome = _dispatch_special_return(
            raw,
            request_id,
            active_submit,
            status_code=status_code,
            stream_submitter=stream_submitter,
        )
        if special_outcome is True:
            if ctx.before_send:
                resolved_target = (
                    err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
                )
                await _notify_direct_submit_async(ctx, resolved_target, _direct_submit_status(raw, status_code))
            return
        if inspect.iscoroutine(special_outcome):
            try:
                await special_outcome
            finally:
                if ctx.before_send:
                    resolved_target = (
                        err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
                    )
                    await _notify_direct_submit_async(ctx, resolved_target, _direct_submit_status(raw, status_code))
            return
        if active_submit_raw is not None:
            encoded = (
                encode_json_bytes_with_encoders(raw, ctx.type_encoders)
                if ctx.type_encoders
                else _DEFAULT_JSON_ENCODE(raw)
            )
            active_submit_raw(request_id, status_code, encoded, _JSON_CONTENT_TYPE_COMPACT)
            if ctx.before_send:
                resolved_target = (
                    err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)
                )
                await _notify_direct_submit_async(ctx, resolved_target, status_code)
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


def _is_potential_special_return(raw: Any) -> bool:
    """Return True when a handler result may be a streaming, Arrow, storage, buffered struct, background, or tuple response."""
    if raw is None or isinstance(raw, _PLAIN_RETURN_TYPES):
        return False
    if isinstance(raw, _DIRECT_SUBMIT_TYPES):
        return True
    if isinstance(raw, msgspec.Struct):
        return _is_background_response(raw) or getattr(type(raw), "to_fastpath_tuple", None) is not None
    if dataclasses.is_dataclass(raw):
        return False
    return isinstance(raw, tuple | AsyncIterable) or hasattr(raw, "status_code") or hasattr(raw, "status")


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
    return isinstance(raw, msgspec.Struct) and not isinstance(raw, StreamingStorageResponse)


def _is_async_storage_response(raw: Any) -> bool:
    """Return True when raw is a StreamingStorageResponse backed by an unloaded AsyncObjectStore."""
    return (
        isinstance(raw, StreamingStorageResponse)
        and raw.data is None
        and raw.store is not None
        and type(raw.store).__name__ == "AsyncObjectStore"
    )


def _is_valid_response_headers(headers: Any) -> bool:
    """Return True if headers is None, a Mapping, or a 2-tuple header sequence."""
    if headers is None or isinstance(headers, Mapping):
        return True
    if isinstance(headers, Sequence) and not isinstance(headers, str | bytes | bytearray | memoryview):
        return all(
            isinstance(item, tuple | list)
            and len(item) == 2
            and isinstance(item[0], str | bytes)
            and isinstance(item[1], str | bytes)
            for item in headers
        )
    return False


def _normalize_header_pairs(headers: Any) -> list[tuple[bytes, bytes]]:
    """Normalize a mapping or header tuple sequence into raw latin-1 byte pairs."""
    if headers is None:
        return []
    pairs: list[tuple[bytes, bytes]] = []
    items = headers.items() if isinstance(headers, Mapping) else headers
    for k, v in items:
        kb = k if isinstance(k, bytes) else str(k).encode("latin-1")
        vb = v if isinstance(v, bytes) else str(v).encode("latin-1")
        pairs.append((kb, vb))
    return pairs


def _to_str_header_pairs(byte_pairs: list[tuple[bytes, bytes]]) -> list[tuple[str, str]]:
    """Convert raw byte header pairs into latin-1 string pairs for native Response."""
    return [(k.decode("latin-1"), v.decode("latin-1")) for k, v in byte_pairs]


def _is_stream_body(body: Any) -> bool:
    """Return True when body is an AsyncIterable or a non-scalar byte-chunk Iterable."""
    if isinstance(body, AsyncIterable):
        return True
    if isinstance(body, bytes | bytearray | memoryview | str | Mapping):
        return False
    if isinstance(body, Sequence):
        return len(body) == 0 or isinstance(body[0], bytes | bytearray | memoryview)
    return isinstance(body, Iterable)


def _is_response_tuple(raw: tuple[Any, ...]) -> TypeGuard[tuple[int, Any, Any]]:
    """Check the status and headers without touching the response body."""
    return (
        len(raw) == 3
        and isinstance(raw[0], int)
        and not isinstance(raw[0], bool)
        and 100 <= raw[0] <= 599
        and _is_valid_response_headers(raw[1])
    )


def _extract_streaming_response(
    raw: Any,
    *,
    default_status: int = 200,
) -> tuple[int, list[tuple[bytes, bytes]], AsyncIterable[Any] | Iterable[Any]] | None:
    """Extract (status, byte_headers, stream_body) when raw represents a streaming response."""
    if isinstance(raw, AsyncIterable):
        return default_status, [], raw
    if isinstance(raw, tuple):
        if _is_response_tuple(raw) and _is_stream_body(raw[2]):
            return raw[0], _normalize_header_pairs(raw[1]), raw[2]
        return None
    if not isinstance(
        raw,
        bytes
        | bytearray
        | memoryview
        | str
        | Mapping
        | Sequence
        | msgspec.Struct
        | Response
        | ArrowCursor
        | RustArrowCursor
        | RawJsonResponse
        | RawMsgPackResponse,
    ) and not dataclasses.is_dataclass(raw):
        raw_status = getattr(raw, "status_code", None)
        if raw_status is None:
            raw_status = getattr(raw, "status", None)
        if isinstance(raw_status, int) and not isinstance(raw_status, bool) and 100 <= raw_status <= 599:
            for attr_name in ("stream", "iterator", "body_iterator", "content", "body"):
                cand = getattr(raw, attr_name, None)
                if cand is not None and _is_stream_body(cand):
                    return raw_status, _normalize_header_pairs(getattr(raw, "headers", None)), cand
    return None


def _extract_unary_tuple_response(raw: Any) -> tuple[int, list[tuple[str, str]], bytes] | None:
    """Extract (status, str_headers, body_bytes) when raw is a unary (status, headers, bytes|str) tuple."""
    if not isinstance(raw, tuple) or not _is_response_tuple(raw):
        return None
    st, hdrs, body = raw
    if not isinstance(body, bytes | bytearray | memoryview | str):
        return None
    if isinstance(body, str):
        body_bytes = body.encode("utf-8")
    elif isinstance(body, bytes):
        body_bytes = body
    else:
        body_bytes = bytes(body)
    return st, _to_str_header_pairs(_normalize_header_pairs(hdrs)), body_bytes


def _coerce_stream_chunk(item: Any) -> bytes:
    """Coerce an emitted stream chunk into raw bytes."""
    if isinstance(item, bytes):
        return item
    if isinstance(item, bytearray | memoryview):
        return bytes(item)
    if isinstance(item, str):
        return item.encode("utf-8")
    encode_fn = getattr(item, "encode", None)
    if callable(encode_fn):
        encoded = encode_fn()
        if isinstance(encoded, bytes):
            return encoded
    return bytes(item)


def _collect_sync_stream_bytes(body_iter: Iterable[Any]) -> bytes:
    """Drain a synchronous byte iterable into a single bytes buffer for ``_coerce_response`` materialization."""
    iterator = iter(body_iter)
    close_fn = getattr(iterator, "close", None)
    try:
        return b"".join(_coerce_stream_chunk(item) for item in iterator)
    finally:
        if callable(close_fn):
            with contextlib.suppress(Exception):
                close_fn()


async def _collect_async_stream_bytes(body_iter: AsyncIterable[Any]) -> bytes:
    """Drain an asynchronous byte iterable into a single bytes buffer for ``_coerce_response`` materialization."""
    aiterator = aiter(body_iter)
    aclose_fn = getattr(aiterator, "aclose", None)
    try:
        parts = [_coerce_stream_chunk(item) async for item in aiterator]
        return b"".join(parts)
    finally:
        if callable(aclose_fn):
            with contextlib.suppress(Exception):
                res = aclose_fn()
                if inspect.isawaitable(res):
                    await res


def _stream_sync_iterable(
    request_id: int,
    status: int,
    headers: list[tuple[bytes, bytes]],
    body_iter: Iterable[Any],
    *,
    stream_submitter: Callable[..., None] | None = None,
) -> None:
    """Flush a synchronous byte iterable progressively via submit_stream_frame."""
    active_submit = submit_stream_frame if stream_submitter is None else stream_submitter
    iterator = iter(body_iter)
    close_fn = getattr(iterator, "close", None)
    try:
        active_submit(
            request_id,
            status,
            STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
            headers,
            b"",
        )
        for item in iterator:
            chunk = _coerce_stream_chunk(item)
            if chunk:
                active_submit(
                    request_id,
                    status,
                    STREAM_FLAG_STREAMING,
                    None,
                    chunk,
                )
        active_submit(
            request_id,
            status,
            STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL,
            None,
            b"",
        )
    except ConnectionResetError:
        return
    except Exception:
        log.exception("Streaming sync iterator error for request %s", request_id)
        with contextlib.suppress(ConnectionResetError):
            active_submit(
                request_id,
                status,
                STREAM_FLAG_STREAMING | STREAM_FLAG_ERROR,
                None,
                b"",
            )
    finally:
        if callable(close_fn):
            with contextlib.suppress(Exception):
                close_fn()


async def _stream_async_iterable(
    request_id: int,
    status: int,
    headers: list[tuple[bytes, bytes]],
    body_iter: AsyncIterable[Any],
    *,
    stream_submitter: Callable[..., None] | None = None,
) -> None:
    """Flush an asynchronous byte iterable progressively via submit_stream_frame.

    When the iterable exposes a non-empty ``trailers`` sequence of header pairs once
    iteration ends, the final frame carries those pairs with the trailers flag set.
    """
    active_submit = submit_stream_frame if stream_submitter is None else stream_submitter
    aiterator = aiter(body_iter)
    aclose_fn = getattr(aiterator, "aclose", None)
    headers_sent = False
    terminal_sent = False
    try:
        active_submit(
            request_id,
            status,
            STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
            headers,
            b"",
        )
        headers_sent = True
        async for item in aiterator:
            chunk = _coerce_stream_chunk(item)
            if chunk:
                active_submit(
                    request_id,
                    status,
                    STREAM_FLAG_STREAMING,
                    None,
                    chunk,
                )
        trailers = getattr(body_iter, "trailers", None)
        final_flags = STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL
        if trailers:
            final_flags |= STREAM_FLAG_TRAILERS
        active_submit(request_id, status, final_flags, list(trailers) if trailers else None, b"")
        terminal_sent = True
    except ConnectionResetError:
        return
    except asyncio.CancelledError:
        if headers_sent and not terminal_sent:
            with contextlib.suppress(ConnectionResetError):
                active_submit(
                    request_id,
                    status,
                    STREAM_FLAG_STREAMING | STREAM_FLAG_ERROR,
                    None,
                    b"",
                )
        raise
    except Exception:
        log.exception("Streaming async iterator error for request %s", request_id)
        if not terminal_sent:
            with contextlib.suppress(ConnectionResetError):
                active_submit(
                    request_id,
                    status,
                    STREAM_FLAG_STREAMING | STREAM_FLAG_ERROR,
                    None,
                    b"",
                )
    finally:
        if callable(aclose_fn):
            with contextlib.suppress(Exception):
                res = aclose_fn()
                if inspect.isawaitable(res):
                    await res


def _submit_fastpath_tuple(
    sp_status: int,
    sp_headers: Sequence[tuple[bytes, bytes]],
    sp_body: bytes | memoryview,
    request_id: int,
    submit: Callable[[Any], None],
) -> None:
    """Submit a pre-serialized (status, byte_headers, body_or_view) tuple."""
    sp_str_headers = _to_str_header_pairs(list(sp_headers)) if sp_headers else None
    if isinstance(sp_body, memoryview):
        submit(Response.from_buffer(sp_status, sp_body, sp_str_headers, request_id))
        return
    submit(
        Response(
            status=sp_status,
            body=sp_body,
            headers=sp_str_headers,
            request_id=request_id,
        )
    )


async def _submit_async_storage_response(
    resp: StreamingStorageResponse,
    request_id: int,
    submit: Callable[[Any], None] = submit_response,
) -> None:
    """Resolve an AsyncObjectStore-backed StreamingStorageResponse and submit its payload."""
    sp_status, sp_headers, sp_body = await resp.to_async_fastpath_tuple()
    _submit_fastpath_tuple(sp_status, sp_headers, sp_body, request_id, submit)


async def _run_after_special_dispatch(
    coro: Coroutine[Any, Any, None],
    bg_tasks: Sequence[Any],
) -> None:
    """Await a special response coroutine and execute trailing background tasks."""
    await coro
    if bg_tasks:
        await _run_background_tasks_async(bg_tasks)


def _merge_special_response_headers(
    raw: Any,
    *,
    status_code: int,
    extra_headers: list[tuple[bytes, bytes]],
) -> Any:
    """Attach status and header overrides onto a streaming or topic special return."""
    if type(raw) is GrpcResponseStream:
        return raw
    if type(raw) is TopicSubscription:
        return (status_code, extra_headers, raw) if extra_headers else raw
    if type(raw) is tuple and len(raw) == 3 and type(raw[2]) is TopicSubscription:
        _, orig_hdrs, subscription = raw
        merged = extra_headers or _normalize_header_pairs(orig_hdrs)
        return (status_code, merged, subscription)
    stream_match = _extract_streaming_response(raw, default_status=status_code)
    if stream_match is not None:
        _, orig_stream_hdrs, stream_body = stream_match
        merged_stream = extra_headers or orig_stream_hdrs
        return (status_code, merged_stream, stream_body)
    return raw


def _make_special_middleware_sentinel(
    raw: Any,
    request_id: int,
    *,
    status_code: int = 200,
) -> Response | None:
    """Return a lightweight Response placeholder when raw is a non-buffered special return."""
    if type(raw) is GrpcResponseStream or type(raw) is TopicSubscription:
        return Response(status=status_code, body=b"", request_id=request_id)
    if type(raw) is tuple and len(raw) == 3 and type(raw[2]) is TopicSubscription:
        hub_status, hub_headers, _ = raw
        if _is_response_tuple(raw):
            hdrs = _to_str_header_pairs(_normalize_header_pairs(hub_headers))
            return Response(status=hub_status, body=b"", headers=hdrs or None, request_id=request_id)
    stream_match = _extract_streaming_response(raw, default_status=status_code)
    if stream_match is not None:
        st_status, st_headers, _ = stream_match
        stream_hdrs = _to_str_header_pairs(st_headers) if st_headers else None
        return Response(status=st_status, body=b"", headers=stream_hdrs, request_id=request_id)
    return None


def _dispatch_special_return(
    raw: Any,
    request_id: int,
    submit: Callable[[Any], None],
    *,
    status_code: int = 200,
    stream_submitter: Callable[..., None] | None = None,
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
            )
            if inspect.iscoroutine(dispatched):
                return _run_after_special_dispatch(dispatched, bg_tasks)
        else:
            response = _materialize_background_response(raw, request_id, status_code)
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
    if type(raw) is GrpcResponseStream:
        if not raw.finished:
            raw.finish(13, "handler returned an unfinished stream")
        return True
    raw_type = type(raw)
    if raw_type is TopicSubscription:
        submit_topic_subscription(request_id, raw, status_code)
        return True
    if raw_type is tuple and len(raw) == 3 and type(raw[2]) is TopicSubscription:
        hub_status, hub_headers, subscription = raw
        if _is_response_tuple(raw):
            submit_topic_subscription(request_id, subscription, hub_status, _normalize_header_pairs(hub_headers))
            return True
    if _is_async_storage_response(raw):
        return _submit_async_storage_response(raw, request_id, submit)

    special = serialize_fastpath_special_result(raw, default_status=status_code)
    if special is not None:
        sp_status, sp_headers, sp_body = special
        _submit_fastpath_tuple(sp_status, sp_headers, sp_body, request_id, submit)
        return True

    unary_tuple = _extract_unary_tuple_response(raw)
    if unary_tuple is not None:
        tup_status, tup_headers, tup_body = unary_tuple
        submit(Response(status=tup_status, body=tup_body, headers=tup_headers or None, request_id=request_id))
        return True

    stream_match = _extract_streaming_response(raw, default_status=status_code)
    if stream_match is not None:
        st_status, st_headers, st_body = stream_match
        if isinstance(st_body, AsyncIterable):
            return _stream_async_iterable(
                request_id,
                st_status,
                st_headers,
                st_body,
                stream_submitter=stream_submitter,
            )
        _stream_sync_iterable(
            request_id,
            st_status,
            st_headers,
            st_body,
            stream_submitter=stream_submitter,
        )
        return True

    return False
