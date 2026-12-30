"""Encode tuple responses and submit synchronous and asynchronous streams."""

import asyncio
import contextlib
import dataclasses
import inspect
import logging
from collections.abc import AsyncIterable, Callable, Coroutine, Generator, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, TypeGuard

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
    Response,
    TopicSubscription,
    _is_shm_transport,
    _stream_is_closed,
    _stream_register_async,
    _stream_unregister,
    _stream_wait_credit,
    submit_stream_frame,
    submit_topic_subscription,
)
from vertebra._vertebra import ArrowCursor as RustArrowCursor
from vertebra.server.dispatch.exceptions import (
    ExceptionDispatchContext,
    apply_direct_before_send_async,
    apply_direct_before_send_sync,
    has_async_direct_before_send,
)
from vertebra.server.offload import _PENDING_STREAM
from vertebra.server.responses.background import _apply_background_overrides, _notify_direct_submit_async
from vertebra.server.responses.media import (
    _is_arrow_cursor,
    _is_background_response,
    _is_streaming_storage_response,
    _is_valid_response_headers,
    _normalize_header_pairs,
    _to_str_header_pairs,
)
from vertebra.server.routing.direct import serialize_fastpath_special_result

if TYPE_CHECKING:
    from vertebra._vertebra import Request
    from vertebra.framework.exceptions import _AsyncErrorStub
    from vertebra.storage.streaming import StreamingStorageResponse

__all__ = (
    "PendingStream",
    "_collect_async_stream_bytes",
    "_collect_sync_stream_bytes",
    "_dispatch_stream",
    "_extract_streaming_response",
    "_extract_unary_tuple_response",
    "_is_async_storage_response",
    "_is_response_tuple",
    "_is_stream_body",
    "_make_special_middleware_sentinel",
    "_merge_special_response_headers",
    "_stream_async_iterable",
    "_stream_sync_iterable",
    "submit_stream_frame",
)
_STREAM_SENTINEL_HEADER: Final[bytes] = b"x-vertebra-stream-sentinel"
log = logging.getLogger(__name__)


class PendingStream:
    """Per-request owner for deferred streaming responses, direct hooks, and background tasks across middleware.

    Endpoints and stream producers call ``mark`` or ``register_special`` to register a streaming
    payload and receive a sentinel ``Response`` carrying the internal marker header. Middleware
    layers may mutate or rebuild that response while keeping the marker header, replace it with
    another response, or raise. ``claim`` and ``abandon`` close every unconsumed synchronous or
    asynchronous generator and finalize recorded direct ``before_send`` hooks exactly once.
    """

    __slots__ = ("_entries", "_hook_contexts", "background_tasks")

    def __init__(self) -> None:
        self._entries: list[tuple[Response, Any, int]] | None = None
        self._hook_contexts: dict[int, list[tuple[ExceptionDispatchContext, Any]]] | None = None
        self.background_tasks: list[Any] = []

    @classmethod
    def current(cls) -> "PendingStream | None":
        """Return the active ``PendingStream`` in the current context, or ``None``."""
        return _PENDING_STREAM.get()

    @contextlib.contextmanager
    def activate(self) -> Generator["PendingStream"]:
        """Bind this ``PendingStream`` as the active contextvar owner for the enclosed block."""
        token = _PENDING_STREAM.set(self)
        try:
            yield self
        finally:
            _PENDING_STREAM.reset(token)

    def checkpoint(self) -> int:
        """Return the current entry depth so a nested layer can scope matching and abandonment."""
        return len(self._entries) if self._entries is not None else 0

    def has_entries(self, *, since: int = 0) -> bool:
        """Return True when one or more pending streams were registered at or after ``since``."""
        return self._entries is not None and len(self._entries) > since

    def mark(self, raw: Any, response: Response, *, status_code: int | None = None) -> Response:
        """Stamp ``response`` with this entry's sentinel marker, record ``raw``, and return ``response``."""
        self._stamp_marker(response, response)
        entry = (response, raw, response.status if status_code is None else status_code)
        if self._entries is None:
            self._entries = [entry]
        else:
            self._entries.append(entry)
        return response

    def register_special(
        self,
        raw: Any,
        request_id: int,
        *,
        status_code: int = 200,
    ) -> Response | None:
        """Convert a streaming or special handler result (including ``BackgroundResponse``) into a marked sentinel."""
        candidate = raw
        eff_status = status_code
        bg_headers: Any = None
        is_bg = _is_background_response(raw)
        if is_bg:
            candidate = raw.content
            if raw.status_code is not None:
                eff_status = raw.status_code
            bg_headers = raw.headers
        sentinel = _make_special_middleware_sentinel(candidate, request_id, status_code=eff_status)
        if sentinel is None:
            return None
        if is_bg:
            self.background_tasks.extend(raw.iter_tasks())
        if bg_headers:
            sentinel = _apply_background_overrides(
                sentinel,
                status_code=eff_status,
                headers=bg_headers,
                request_id=request_id,
            )
        return self.mark(candidate, sentinel, status_code=eff_status)

    def ensure_marker(self, response: Response, *, since: int = 0) -> None:
        """Ensure ``response`` carries the latest sentinel marker registered at or after ``since``."""
        entries = self._entries
        if entries is None or len(entries) <= since:
            return
        self._stamp_marker(response, entries[-1][0])

    def matches(self, response: Any, *, since: int = 0) -> bool:
        """Return True when ``response`` continues the latest pending stream registered at or after ``since``."""
        entries = self._entries
        if entries is None or len(entries) <= since:
            return False
        return self._is_continuation(response, entries[-1][0])

    def record_hook_context(self, ctx: ExceptionDispatchContext, request: Any, *, since: int = 0) -> None:
        """Associate ``(ctx, request)`` whose direct header hooks ran with the latest pending sentinel."""
        entries = self._entries
        if not ctx.before_send or entries is None or len(entries) <= since:
            return
        sentinel_resp = entries[-1][0]
        if self._hook_contexts is None:
            self._hook_contexts = {id(sentinel_resp): [(ctx, request)]}
        else:
            self._hook_contexts.setdefault(id(sentinel_resp), []).append((ctx, request))

    async def claim_for_dispatch(
        self,
        response: Any,
        *,
        since: int = 0,
    ) -> tuple[Any, list[tuple[ExceptionDispatchContext, Any]]] | None:
        """Claim a matching pending stream for direct dispatch, closing any earlier unused streams."""
        entries = self._entries
        if entries is None or len(entries) <= since or not self._is_continuation(response, entries[-1][0]):
            return None
        sentinel_resp, special_raw, _status = entries.pop()
        if len(entries) > since:
            await self.abandon(since=since, status_code=response.status)
        hook_entries = self._hook_contexts.pop(id(sentinel_resp), []) if self._hook_contexts is not None else []
        merged = _merge_special_response_headers(
            special_raw,
            status_code=response.status,
            extra_headers=list(response.headers),
        )
        return merged, hook_entries

    def unwrap_background(self, response: Any, request_id: int) -> Any:
        """Unwrap nested ``BackgroundResponse`` layers wrapping a ``Response``, collecting their tasks and overrides."""
        if not _is_background_response(response):
            return response
        layers: list[Any] = []
        inner: Any = response
        while _is_background_response(inner):
            layers.append(inner)
            inner = inner.content
        if not isinstance(inner, Response):
            return response
        for layer in layers:
            self.background_tasks.extend(layer.iter_tasks())
        for layer in reversed(layers):
            inner = _apply_background_overrides(
                inner,
                status_code=layer.status_code,
                headers=layer.headers,
                request_id=request_id,
            )
        return inner

    @staticmethod
    def status_code_for(response: Any) -> int:
        """Return the HTTP status code represented by ``response``, defaulting to 500."""
        if isinstance(response, Response):
            return response.status
        if _is_background_response(response) and response.status_code is not None:
            return response.status_code
        return 500

    async def claim(self, response: Any, *, since: int = 0) -> Any:
        """Claim a matching pending stream or abandon unconsumed streams and return ``response``."""
        claimed = await self.claim_for_dispatch(response, since=since)
        if claimed is not None:
            merged, _hook_entries = claimed
            return merged
        status_code = self.status_code_for(response)
        if self._entries is not None and len(self._entries) > since:
            await self.abandon(since=since, status_code=status_code)
        return self.strip_marker(response)

    async def close_streams(self, *, since: int = 0) -> list[Response]:
        """Close all pending stream iterables at or after ``since`` and return their sentinels."""
        entries = self._entries
        if entries is None or len(entries) <= since:
            return []
        abandoned = entries[since:]
        del entries[since:]
        sentinels: list[Response] = []
        for sentinel_resp, special_raw, _status in abandoned:
            await self._close_stream(special_raw)
            sentinels.append(sentinel_resp)
        return sentinels

    async def finalize_hooks(
        self,
        sentinels: Sequence[Response],
        status_code: int,
        *,
        already_finalized_ctx: ExceptionDispatchContext | None = None,
        already_finalized_req: Any = None,
    ) -> None:
        """Invoke ``on_direct_submit`` completion hooks for abandoned sentinels not yet finalized."""
        hook_contexts = self._hook_contexts
        if hook_contexts is None:
            return
        already_hooks = set(already_finalized_ctx.before_send) if already_finalized_ctx is not None else set()
        for sentinel_resp in sentinels:
            entries = hook_contexts.pop(id(sentinel_resp), [])
            for hook_ctx, hook_req in entries:
                if already_finalized_req is not None and hook_req is already_finalized_req and already_hooks:
                    remaining_hooks = tuple(h for h in hook_ctx.before_send if h not in already_hooks)
                    if not remaining_hooks:
                        continue
                    await _notify_direct_submit_async(
                        ExceptionDispatchContext(before_send=remaining_hooks),
                        hook_req,
                        status_code,
                    )
                    continue
                await _notify_direct_submit_async(hook_ctx, hook_req, status_code)

    async def abandon(
        self,
        *,
        since: int = 0,
        status_code: int = 500,
        already_finalized_ctx: ExceptionDispatchContext | None = None,
        already_finalized_req: Any = None,
    ) -> None:
        """Close all pending streams at or after ``since`` and finalize their recorded direct hooks."""
        sentinels = await self.close_streams(since=since)
        if sentinels:
            await self.finalize_hooks(
                sentinels,
                status_code,
                already_finalized_ctx=already_finalized_ctx,
                already_finalized_req=already_finalized_req,
            )

    @staticmethod
    def strip_marker(response: Any) -> Any:
        """Return ``response`` with any internal stream sentinel header removed."""
        if not isinstance(response, Response):
            return response
        raw_headers = response.headers
        if not any(name.lower() == _STREAM_SENTINEL_HEADER for name, _ in raw_headers):
            return response
        cleaned = [(name, val) for name, val in raw_headers if name.lower() != _STREAM_SENTINEL_HEADER]
        return Response(status=response.status, body=response.body, headers=cleaned, request_id=response.request_id)

    @staticmethod
    def build_error_target(
        hook_entries: Sequence[tuple[ExceptionDispatchContext, Any]],
    ) -> tuple[ExceptionDispatchContext | None, Any]:
        """Return ``(ctx, request)`` suitable for ``_notify_direct_error`` across one or more hook layers."""
        if not hook_entries:
            return None, None
        if len(hook_entries) == 1:
            return hook_entries[0]
        bound_hooks = tuple(
            _BoundDirectErrorHook(hook, req)
            for ctx, req in hook_entries
            for hook in ctx.before_send
            if getattr(hook, "on_direct_error", None) is not None
        )
        if not bound_hooks:
            return None, None
        return ExceptionDispatchContext(before_send=bound_hooks), hook_entries[-1][1]

    @staticmethod
    def _marker_value(sentinel_resp: Response) -> bytes:
        return f"{id(sentinel_resp):x}".encode("ascii")

    @classmethod
    def _stamp_marker(cls, response: Response, sentinel_resp: Response) -> None:
        marker = cls._marker_value(sentinel_resp)
        for name, val in response.headers:
            if name.lower() == _STREAM_SENTINEL_HEADER and val == marker:
                return
        response.append_header(_STREAM_SENTINEL_HEADER.decode("ascii"), marker.decode("ascii"))

    @classmethod
    def _is_continuation(cls, response: Any, sentinel_resp: Response) -> bool:
        if response is sentinel_resp:
            return True
        if not isinstance(response, Response) or len(response.body) != 0:
            return False
        if response.status != sentinel_resp.status and not (200 <= response.status < 300 and response.status != 204):
            return False
        marker = cls._marker_value(sentinel_resp)
        return any(name.lower() == _STREAM_SENTINEL_HEADER and value == marker for name, value in response.headers)

    @staticmethod
    async def _close_stream(special_raw: Any) -> None:
        stream_match = _extract_streaming_response(special_raw)
        target = stream_match[2] if stream_match is not None else special_raw
        aclose_fn = getattr(target, "aclose", None)
        if callable(aclose_fn):
            with contextlib.suppress(Exception):
                res = aclose_fn()
                if inspect.isawaitable(res):
                    await res
            return
        close_fn = getattr(target, "close", None)
        if callable(close_fn):
            with contextlib.suppress(Exception):
                close_fn()


class _BoundDirectErrorHook:
    """Adapter binding a ``before_send`` hook to its original request for multi-context stream error reporting."""

    __slots__ = ("_hook", "_request")

    def __init__(self, hook: Any, request: Any) -> None:
        self._hook = hook
        self._request = request

    def __call__(self, response: Any, _request: Any) -> Any:
        """Return ``response`` unchanged when evaluated as a callable hook."""
        return response

    def on_direct_error(self, _request: Any, exc: BaseException) -> None:
        """Forward ``on_direct_error`` to the wrapped hook with its bound request."""
        on_error = getattr(self._hook, "on_direct_error", None)
        if on_error is not None:
            on_error(self._request, exc)


def _is_async_storage_response(raw: Any) -> TypeGuard["StreamingStorageResponse"]:
    """Return True when raw is a StreamingStorageResponse backed by an unloaded AsyncObjectStore."""
    return (
        _is_streaming_storage_response(raw)
        and raw.data is None
        and raw.store is not None
        and type(raw.store).__name__ == "AsyncObjectStore"
    )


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
    if (
        not isinstance(
            raw,
            bytes
            | bytearray
            | memoryview
            | str
            | Mapping
            | Sequence
            | msgspec.Struct
            | Response
            | RustArrowCursor
            | RawJsonResponse
            | RawMsgPackResponse,
        )
        and not _is_arrow_cursor(raw)
        and not dataclasses.is_dataclass(raw)
    ):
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


def _notify_direct_error(
    ctx: ExceptionDispatchContext | None,
    request: "Request | _AsyncErrorStub | None",
    exc: BaseException,
) -> None:
    """Notify hooks opting into direct-submit error tracking when a stream fails."""
    if ctx is None or not ctx.before_send or request is None:
        return
    for hook in ctx.before_send:
        on_error = getattr(hook, "on_direct_error", None)
        if on_error is not None:
            with contextlib.suppress(Exception):
                on_error(request, exc)


def _apply_direct_headers_sync(
    request_id: int,
    status: int,
    headers: list[tuple[bytes, bytes]],
    before_send_ctx: ExceptionDispatchContext | None,
    request: "Request | _AsyncErrorStub | None",
) -> tuple[int, list[tuple[bytes, bytes]]]:
    """Run direct-submit header hooks synchronously before flushing stream headers."""
    if before_send_ctx is None or not before_send_ctx.before_send or request is None:
        return status, headers
    carrier = Response(
        status=status,
        body=b"",
        headers=_to_str_header_pairs(headers) or None,
        request_id=request_id,
    )
    updated = apply_direct_before_send_sync(carrier, request, before_send_ctx.before_send)
    return int(getattr(updated, "status", status)), _normalize_header_pairs(getattr(updated, "headers", None))


async def _apply_direct_headers_async(
    request_id: int,
    status: int,
    headers: list[tuple[bytes, bytes]],
    before_send_ctx: ExceptionDispatchContext | None,
    request: "Request | _AsyncErrorStub | None",
) -> tuple[int, list[tuple[bytes, bytes]]]:
    """Run direct-submit header hooks asynchronously before flushing stream headers."""
    if before_send_ctx is None or not before_send_ctx.before_send or request is None:
        return status, headers
    carrier = Response(
        status=status,
        body=b"",
        headers=_to_str_header_pairs(headers) or None,
        request_id=request_id,
    )
    updated = await apply_direct_before_send_async(carrier, request, before_send_ctx.before_send)
    return int(getattr(updated, "status", status)), _normalize_header_pairs(getattr(updated, "headers", None))


def _stream_sync_iterable(
    request_id: int,
    status: int,
    headers: list[tuple[bytes, bytes]],
    body_iter: Iterable[Any],
    *,
    stream_submitter: Callable[..., None] | None = None,
    before_send_ctx: ExceptionDispatchContext | None = None,
    request: "Request | _AsyncErrorStub | None" = None,
    on_status: Callable[[int], None] | None = None,
    apply_headers: bool = True,
) -> None:
    """Flush a synchronous byte iterable progressively via submit_stream_frame."""
    active_submit = submit_stream_frame if stream_submitter is None else stream_submitter
    if apply_headers:
        status, headers = _apply_direct_headers_sync(request_id, status, headers, before_send_ctx, request)
    if on_status is not None:
        on_status(status)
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
    except Exception as exc:
        log.exception("Streaming sync iterator error for request %s", request_id)
        _notify_direct_error(before_send_ctx, request, exc)
        if on_status is not None:
            on_status(500)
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


async def _stream_sync_iterable_with_async_headers(
    request_id: int,
    status: int,
    headers: list[tuple[bytes, bytes]],
    body_iter: Iterable[Any],
    *,
    stream_submitter: Callable[..., None] | None = None,
    before_send_ctx: ExceptionDispatchContext | None = None,
    request: "Request | _AsyncErrorStub | None" = None,
    on_status: Callable[[int], None] | None = None,
    apply_headers: bool = True,
) -> None:
    """Await async direct header hooks, then flush a synchronous byte iterable."""
    if apply_headers:
        status, headers = await _apply_direct_headers_async(request_id, status, headers, before_send_ctx, request)
    _stream_sync_iterable(
        request_id,
        status,
        headers,
        body_iter,
        stream_submitter=stream_submitter,
        before_send_ctx=before_send_ctx,
        request=request,
        on_status=on_status,
        apply_headers=False,
    )


async def _stream_async_iterable(
    request_id: int,
    status: int,
    headers: list[tuple[bytes, bytes]],
    body_iter: AsyncIterable[Any],
    *,
    stream_submitter: Callable[..., None] | None = None,
    before_send_ctx: ExceptionDispatchContext | None = None,
    request: "Request | _AsyncErrorStub | None" = None,
    on_status: Callable[[int], None] | None = None,
    apply_headers: bool = True,
) -> None:
    """Flush an asynchronous byte iterable progressively via submit_stream_frame.

    When the iterable exposes a non-empty ``trailers`` sequence of header pairs once
    iteration ends, the final frame carries those pairs with the trailers flag set.
    """
    active_submit = submit_stream_frame if stream_submitter is None else stream_submitter
    shm_flow = stream_submitter is None and _is_shm_transport()
    aiterator = aiter(body_iter)
    aclose_fn = getattr(aiterator, "aclose", None)
    headers_sent = False
    terminal_sent = False
    loop: asyncio.AbstractEventLoop | None = None
    registered = False
    try:
        if apply_headers:
            status, headers = await _apply_direct_headers_async(request_id, status, headers, before_send_ctx, request)
        if on_status is not None:
            on_status(status)
        if shm_flow:
            loop = asyncio.get_running_loop()
            task = asyncio.current_task(loop)
            _stream_register_async(request_id, loop, task)
            registered = True
        active_submit(
            request_id,
            status,
            STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
            headers,
            b"",
        )
        headers_sent = True
        while True:
            if registered and loop is not None:
                wait_fut = _stream_wait_credit(request_id, loop)
                if wait_fut is not None:
                    await wait_fut
            try:
                item = await aiterator.__anext__()
            except StopAsyncIteration:
                break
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
    except asyncio.CancelledError as exc:
        _notify_direct_error(before_send_ctx, request, exc)
        if on_status is not None:
            on_status(499)
        if headers_sent and not terminal_sent and not (registered and _stream_is_closed(request_id)):
            with contextlib.suppress(ConnectionResetError):
                active_submit(
                    request_id,
                    status,
                    STREAM_FLAG_STREAMING | STREAM_FLAG_ERROR,
                    None,
                    b"",
                )
        raise
    except Exception as exc:
        log.exception("Streaming async iterator error for request %s", request_id)
        _notify_direct_error(before_send_ctx, request, exc)
        if on_status is not None:
            on_status(500)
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
        if registered:
            with contextlib.suppress(Exception):
                _stream_unregister(request_id)
        if callable(aclose_fn):
            with contextlib.suppress(Exception):
                res = aclose_fn()
                if inspect.isawaitable(res):
                    await res


def _build_fastpath_response(
    sp_status: int,
    sp_headers: Sequence[tuple[bytes, bytes]],
    sp_body: bytes | memoryview,
    request_id: int,
) -> Response:
    """Build a native ``Response`` from a pre-serialized ``(status, byte_headers, body_or_view)`` tuple."""
    sp_str_headers = _to_str_header_pairs(list(sp_headers)) if sp_headers else None
    if isinstance(sp_body, memoryview):
        return Response.from_buffer(sp_status, sp_body, sp_str_headers, request_id)
    return Response(
        status=sp_status,
        body=sp_body,
        headers=sp_str_headers,
        request_id=request_id,
    )


def _submit_fastpath_tuple(
    sp_status: int,
    sp_headers: Sequence[tuple[bytes, bytes]],
    sp_body: bytes | memoryview,
    request_id: int,
    submit: Callable[[Any], None],
    *,
    before_send_ctx: ExceptionDispatchContext | None = None,
    request: "Request | _AsyncErrorStub | None" = None,
    on_status: Callable[[int], None] | None = None,
    apply_headers: bool = True,
) -> None:
    """Submit a pre-serialized (status, byte_headers, body_or_view) tuple after direct header hooks."""
    response = _build_fastpath_response(sp_status, sp_headers, sp_body, request_id)
    if apply_headers and before_send_ctx is not None and before_send_ctx.before_send and request is not None:
        response = apply_direct_before_send_sync(response, request, before_send_ctx.before_send)
    if on_status is not None:
        on_status(int(getattr(response, "status", sp_status)))
    submit(response)


async def _submit_response_with_async_direct_hooks(
    response: Response,
    submit: Callable[[Any], None],
    before_send_ctx: ExceptionDispatchContext,
    request: "Request | _AsyncErrorStub",
    on_status: Callable[[int], None] | None = None,
) -> None:
    """Run async direct header hooks on a buffered special ``Response`` and submit it."""
    updated = await apply_direct_before_send_async(response, request, before_send_ctx.before_send)
    if on_status is not None:
        on_status(int(getattr(updated, "status", response.status)))
    submit(updated)


async def _submit_topic_with_async_direct_hooks(
    subscription: TopicSubscription,
    response: Response,
    request_id: int,
    before_send_ctx: ExceptionDispatchContext,
    request: "Request | _AsyncErrorStub",
    on_status: Callable[[int], None] | None = None,
) -> None:
    """Run async direct header hooks on a topic-subscription carrier ``Response`` and submit."""
    updated = await apply_direct_before_send_async(response, request, before_send_ctx.before_send)
    final_status = int(getattr(updated, "status", response.status))
    final_headers = _normalize_header_pairs(getattr(updated, "headers", None))
    if on_status is not None:
        on_status(final_status)
    submit_topic_subscription(request_id, subscription, final_status, final_headers)


async def _submit_async_storage_response(
    resp: "StreamingStorageResponse",
    request_id: int,
    submit: Callable[[Any], None],
    *,
    before_send_ctx: ExceptionDispatchContext | None = None,
    request: "Request | _AsyncErrorStub | None" = None,
    on_status: Callable[[int], None] | None = None,
    apply_headers: bool = True,
) -> None:
    """Resolve an AsyncObjectStore-backed StreamingStorageResponse, run direct header hooks, and submit."""
    sp_status, sp_headers, sp_body = await resp.to_async_fastpath_tuple()
    response = _build_fastpath_response(sp_status, sp_headers, sp_body, request_id)
    if apply_headers and before_send_ctx is not None and before_send_ctx.before_send and request is not None:
        response = await apply_direct_before_send_async(response, request, before_send_ctx.before_send)
    if on_status is not None:
        on_status(int(getattr(response, "status", sp_status)))
    submit(response)


def _merge_special_response_headers(
    raw: Any,
    *,
    status_code: int,
    extra_headers: list[tuple[bytes, bytes]],
) -> Any:
    """Attach status and header overrides onto a streaming or topic special return."""
    filtered_extra = [(k, v) for k, v in extra_headers if k.lower() != _STREAM_SENTINEL_HEADER]
    if type(raw) is GrpcResponseStream:
        return raw
    if type(raw) is TopicSubscription:
        return (status_code, filtered_extra, raw) if filtered_extra else raw
    if type(raw) is tuple and len(raw) == 3 and type(raw[2]) is TopicSubscription:
        _, orig_hdrs, subscription = raw
        merged = filtered_extra or _normalize_header_pairs(orig_hdrs)
        return (status_code, merged, subscription)
    stream_match = _extract_streaming_response(raw, default_status=status_code)
    if stream_match is not None:
        _, orig_stream_hdrs, stream_body = stream_match
        merged_stream = filtered_extra or orig_stream_hdrs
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


def _dispatch_stream(
    raw: Any,
    request_id: int,
    submit: Callable[[Any], None],
    *,
    status_code: int = 200,
    stream_submitter: Callable[..., None] | None = None,
    before_send_ctx: ExceptionDispatchContext | None = None,
    request: "Request | _AsyncErrorStub | None" = None,
    on_status: Callable[[int], None] | None = None,
    apply_headers: bool = True,
) -> bool | Coroutine[Any, Any, None]:
    """Submit a stream, subscription or buffered tuple and report whether it was handled."""
    if type(raw) is GrpcResponseStream:
        if not raw.finished:
            raw.finish(13, "handler returned an unfinished stream")
        return True
    has_async_direct = (
        apply_headers
        and before_send_ctx is not None
        and bool(before_send_ctx.before_send)
        and request is not None
        and has_async_direct_before_send(before_send_ctx.before_send)
    )
    raw_type = type(raw)
    topic_match: tuple[int, list[tuple[bytes, bytes]] | None, TopicSubscription] | None = None
    if raw_type is TopicSubscription:
        topic_match = (status_code, None, raw)
    elif raw_type is tuple and len(raw) == 3 and type(raw[2]) is TopicSubscription and _is_response_tuple(raw):
        topic_match = (raw[0], _normalize_header_pairs(raw[1]), raw[2])
    if topic_match is not None:
        sub_status, sub_headers, subscription = topic_match
        if apply_headers and before_send_ctx is not None and before_send_ctx.before_send and request is not None:
            carrier = Response(
                status=sub_status,
                body=b"",
                headers=_to_str_header_pairs(sub_headers) if sub_headers else None,
                request_id=request_id,
            )
            if has_async_direct:
                return _submit_topic_with_async_direct_hooks(
                    subscription,
                    carrier,
                    request_id,
                    before_send_ctx,
                    request,
                    on_status=on_status,
                )
            updated = apply_direct_before_send_sync(carrier, request, before_send_ctx.before_send)
            final_status = int(getattr(updated, "status", sub_status))
            final_headers = _normalize_header_pairs(getattr(updated, "headers", None))
            if on_status is not None:
                on_status(final_status)
            submit_topic_subscription(request_id, subscription, final_status, final_headers)
            return True
        if on_status is not None:
            on_status(sub_status)
        if sub_headers is None:
            submit_topic_subscription(request_id, subscription, sub_status)
        else:
            submit_topic_subscription(request_id, subscription, sub_status, sub_headers)
        return True
    if _is_async_storage_response(raw):
        return _submit_async_storage_response(
            raw,
            request_id,
            submit,
            before_send_ctx=before_send_ctx,
            request=request,
            on_status=on_status,
            apply_headers=apply_headers,
        )

    special = serialize_fastpath_special_result(raw, default_status=status_code)
    if special is not None:
        sp_status, sp_headers, sp_body = special
        if has_async_direct and before_send_ctx is not None and request is not None:
            response = _build_fastpath_response(sp_status, sp_headers, sp_body, request_id)
            return _submit_response_with_async_direct_hooks(
                response,
                submit,
                before_send_ctx,
                request,
                on_status=on_status,
            )
        _submit_fastpath_tuple(
            sp_status,
            sp_headers,
            sp_body,
            request_id,
            submit,
            before_send_ctx=before_send_ctx,
            request=request,
            on_status=on_status,
            apply_headers=apply_headers,
        )
        return True

    unary_tuple = _extract_unary_tuple_response(raw)
    if unary_tuple is not None:
        tup_status, tup_headers, tup_body = unary_tuple
        response = Response(status=tup_status, body=tup_body, headers=tup_headers or None, request_id=request_id)
        if apply_headers and before_send_ctx is not None and before_send_ctx.before_send and request is not None:
            if has_async_direct:
                return _submit_response_with_async_direct_hooks(
                    response,
                    submit,
                    before_send_ctx,
                    request,
                    on_status=on_status,
                )
            response = apply_direct_before_send_sync(response, request, before_send_ctx.before_send)
        if on_status is not None:
            on_status(int(getattr(response, "status", tup_status)))
        submit(response)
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
                before_send_ctx=before_send_ctx,
                request=request,
                on_status=on_status,
                apply_headers=apply_headers,
            )
        if has_async_direct:
            return _stream_sync_iterable_with_async_headers(
                request_id,
                st_status,
                st_headers,
                st_body,
                stream_submitter=stream_submitter,
                before_send_ctx=before_send_ctx,
                request=request,
                on_status=on_status,
                apply_headers=apply_headers,
            )
        _stream_sync_iterable(
            request_id,
            st_status,
            st_headers,
            st_body,
            stream_submitter=stream_submitter,
            before_send_ctx=before_send_ctx,
            request=request,
            on_status=on_status,
            apply_headers=apply_headers,
        )
        return True

    return False
