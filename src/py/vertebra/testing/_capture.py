"""Capture native responses and streaming frames for in-process tests."""

from collections.abc import Coroutine
from typing import TYPE_CHECKING, Any, Protocol

import msgspec

from vertebra._vertebra import STREAM_FLAG_ERROR, STREAM_FLAG_HEADERS_SENT, Request, Response
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext
from vertebra.server.dispatch.handlers import HandlerSpec
from vertebra.server.responses import _apply_content_type, _to_str_header_pairs
from vertebra.testing._ingress import SOCKET_QUEUE_DEPTH, IngressRealtimeApp

if TYPE_CHECKING:
    pass

__all__ = (
    "_CapturedDirectResult",
    "_CoroRunner",
    "_ResponseCapture",
    "_apply_route_content_type",
    "_max_unread_frames",
)


def _apply_route_content_type(
    raw: Any,
    request: Request,
    spec: HandlerSpec,
    ctx: ExceptionDispatchContext,
) -> Any:
    """Return a plain handler result as a ``Response`` carrying the route ``content-type``."""
    return _apply_content_type(raw, request.request_id, spec.status_code, spec.content_type, ctx.type_encoders)


def _max_unread_frames(target: object) -> int | None:
    """Bound unread frames for ingress LiveState sockets the way the ingress send queue does."""
    return SOCKET_QUEUE_DEPTH if isinstance(target, IngressRealtimeApp) else None


class _CoroRunner(Protocol):
    """Callable executing a coroutine and returning its typed result."""

    def __call__[T](self, coro: Coroutine[Any, Any, T], /) -> T: ...


class _CapturedDirectResult(msgspec.Struct, frozen=True):
    """Synchronous direct-submit capture paired with an optional ``on_direct_submit`` status code."""

    capture: "_ResponseCapture"
    direct_status: int | None


class _ResponseCapture:
    """In-memory sink capturing direct-submitted native responses and progressive stream frames."""

    __slots__ = ("chunks", "errored", "headers", "response", "status")

    def __init__(self, default_status: int = 200) -> None:
        self.response: Response | None = None
        self.status: int = default_status
        self.headers: list[tuple[str, str]] = []
        self.chunks: list[bytes] = []
        self.errored: bool = False

    def submit_response(self, response: Response) -> None:
        """Record a materialized native ``Response``."""
        self.response = response

    def submit_frame(
        self,
        request_id: int,
        status: int,
        flags: int,
        headers: list[tuple[bytes, bytes]] | None,
        payload: bytes,
    ) -> None:
        """Record a progressive stream frame emitted by ``_stream_sync_iterable`` or ``_stream_async_iterable``."""
        del request_id
        self.status = status
        if flags & STREAM_FLAG_HEADERS_SENT and headers:
            self.headers.extend(_to_str_header_pairs(headers))
        if flags & STREAM_FLAG_ERROR:
            self.errored = True
        if payload:
            self.chunks.append(bytes(payload))
