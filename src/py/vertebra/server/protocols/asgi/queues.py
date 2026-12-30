"""ASGI receive and send callables with bounded streaming backpressure."""

import asyncio
import contextlib
from collections.abc import Buffer, Callable, Iterable
from typing import Any, cast

import msgspec

from vertebra._vertebra import (
    STREAM_FLAG_ERROR,
    STREAM_FLAG_FINAL,
    STREAM_FLAG_HEADERS_SENT,
    STREAM_FLAG_STREAMING,
    STREAM_FLAG_TRAILERS,
    EmptyAwaitable,
    encode_sse_message,
)

__all__ = (
    "DEFAULT_STREAM_HIGH_WATERMARK",
    "DEFAULT_STREAM_LOW_WATERMARK",
    "DEFAULT_STREAM_QUEUE_MAXSIZE",
    "AsgiProtocolError",
    "AsgiReceive",
    "AsgiResponse",
    "AsgiSend",
    "ChunkCallback",
    "StreamSubmitter",
)

DEFAULT_STREAM_QUEUE_MAXSIZE = 256
DEFAULT_STREAM_HIGH_WATERMARK = 192
DEFAULT_STREAM_LOW_WATERMARK = 64
_EMPTY_SEND_AWAITABLE = EmptyAwaitable()

ChunkCallback = Callable[[int, bytes], None]
type StreamSubmitter = Callable[[int, int, int, list[tuple[bytes, bytes]], bytes], None]


class AsgiProtocolError(RuntimeError):
    """Raised when an ASGI application violates the ASGI 3.0 state machine."""


class AsgiResponse(msgspec.Struct, frozen=True):
    """Collected HTTP response from an ASGI application."""

    status: int
    headers: list[tuple[str, str]]
    body: bytes | memoryview
    request_id: int = 0
    file_path: str | None = None
    trailers: list[tuple[bytes, bytes]] = msgspec.field(default_factory=list)
    zero_copy_buffer: memoryview | None = None
    raw_headers: list[tuple[bytes, bytes]] = msgspec.field(default_factory=list)


class AsgiReceive:
    """Single-body ASGI ``receive`` callable with disconnect waiting."""

    __slots__ = ("_body", "_body_sent", "_disconnect_event")

    def __init__(
        self,
        body: Buffer = b"",
        disconnect_event: asyncio.Event | None = None,
    ) -> None:
        self._body: bytes = bytes(body) if not isinstance(body, bytes) else body
        self._body_sent = False
        self._disconnect_event = disconnect_event

    async def __call__(self) -> dict[str, Any]:
        """Deliver http.request once, then wait for http.disconnect."""
        if not self._body_sent:
            self._body_sent = True
            return {
                "type": "http.request",
                "body": self._body,
                "more_body": False,
            }

        if self._disconnect_event is not None:
            await self._disconnect_event.wait()
        else:
            await asyncio.Future()
        return {"type": "http.disconnect"}


class AsgiSend:
    """Collects ``http.response.start``, ``http.response.body``, and wire extension events."""

    __slots__ = (
        "_body_chunks",
        "_complete",
        "_expects_trailers",
        "_file_path",
        "_headers",
        "_on_chunk",
        "_raw_headers",
        "_request_id",
        "_started",
        "_status",
        "_stream_closed",
        "_stream_submitter",
        "_streamed",
        "_trailers",
        "_zero_copy_buffers",
    )

    def __init__(
        self,
        request_id: int = 0,
        on_chunk: ChunkCallback | None = None,
        stream_submitter: StreamSubmitter | None = None,
    ) -> None:
        self._request_id = request_id
        self._on_chunk = on_chunk
        self._stream_submitter = stream_submitter
        self._started = False
        self._complete = False
        self._streamed = False
        self._stream_closed = False
        self._expects_trailers = False
        self._status = 200
        self._headers: list[tuple[str, str]] | None = None
        self._raw_headers: list[tuple[bytes, bytes]] = []
        self._body_chunks: list[bytes] = []
        self._zero_copy_buffers: list[memoryview] | None = None
        self._file_path: str | None = None
        self._trailers: list[tuple[bytes, bytes]] | None = None

    @property
    def started(self) -> bool:
        """Return True once http.response.start has been processed."""
        return self._started

    @property
    def complete(self) -> bool:
        """Return True once the final body chunk or file path has been processed."""
        return self._complete

    @property
    def streamed(self) -> bool:
        """Return True once progressive streaming frames have been emitted."""
        return self._streamed

    @property
    def raw_headers(self) -> list[tuple[bytes, bytes]]:
        """Return the raw byte HTTP header pairs without string decoding."""
        return self._raw_headers

    @property
    def response(self) -> AsgiResponse:
        """Build the final AsgiResponse once http.response.start has been received."""
        if not self._started:
            msg = "ASGI application did not send 'http.response.start' before completing"
            raise AsgiProtocolError(msg)
        decoded_headers = self._headers
        if decoded_headers is None:
            decoded_headers = [(k.decode("latin-1"), v.decode("latin-1")) for k, v in self._raw_headers]
            self._headers = decoded_headers
        trailers = self._trailers if self._trailers is not None else []
        zc_bufs = self._zero_copy_buffers
        if zc_bufs is not None and len(zc_bufs) == 1 and not self._body_chunks:
            zc_buf = zc_bufs[0]
            return AsgiResponse(
                status=self._status,
                headers=decoded_headers,
                body=zc_buf,
                request_id=self._request_id,
                file_path=self._file_path,
                trailers=trailers,
                zero_copy_buffer=zc_buf,
                raw_headers=self._raw_headers,
            )
        if zc_bufs:
            combined_parts = [*self._body_chunks, *(bytes(mv) for mv in zc_bufs)]
            body_bytes = b"".join(combined_parts)
        else:
            body_bytes = b"".join(self._body_chunks)
        return AsgiResponse(
            status=self._status,
            headers=decoded_headers,
            body=body_bytes,
            request_id=self._request_id,
            file_path=self._file_path,
            trailers=trailers,
            zero_copy_buffer=None,
            raw_headers=self._raw_headers,
        )

    def _handle_response_start(self, message: dict[str, Any]) -> EmptyAwaitable:
        if self._started:
            msg = "Duplicate 'http.response.start' message"
            raise AsgiProtocolError(msg)
        self._started = True
        self._status = int(message["status"])
        self._expects_trailers = bool(message.get("trailers", False))
        raw_headers: Iterable[tuple[bytes | str, bytes | str]] = message.get("headers", ())
        self._raw_headers = _encode_header_pairs(raw_headers)
        self._headers = None
        return _EMPTY_SEND_AWAITABLE

    def _handle_response_body(self, message: dict[str, Any]) -> EmptyAwaitable:
        self._assert_started("http.response.body")
        if self._complete:
            msg = "Received 'http.response.body' after response was already complete"
            raise AsgiProtocolError(msg)
        chunk: Buffer | None = message.get("body", b"")
        if chunk is None:
            raw = b""
        elif isinstance(chunk, bytes):
            raw = chunk
        else:
            raw = bytes(chunk)
        more_body: bool = bool(message.get("more_body", False))
        if raw and self._on_chunk is not None:
            self._on_chunk(self._request_id, raw)
        if self._stream_submitter is not None and (self._streamed or more_body or self._expects_trailers):
            self._flush_stream_chunk(raw, more_body=more_body)
            return _EMPTY_SEND_AWAITABLE
        if raw:
            self._body_chunks.append(raw)
        if not more_body:
            self._complete = True
        return _EMPTY_SEND_AWAITABLE

    def _handle_zerocopysend(self, message: dict[str, Any]) -> EmptyAwaitable:
        self._assert_started("http.response.zerocopysend")
        if self._complete:
            msg = "Received 'http.response.zerocopysend' after response was already complete"
            raise AsgiProtocolError(msg)
        buf = message.get("buffer", b"")
        more_body = bool(message.get("more_body", False))
        if self._stream_submitter is not None and (self._streamed or more_body or self._expects_trailers):
            raw_zc = bytes(memoryview(buf)) if buf else b""
            if raw_zc and self._on_chunk is not None:
                self._on_chunk(self._request_id, raw_zc)
            self._flush_stream_chunk(raw_zc, more_body=more_body)
            return _EMPTY_SEND_AWAITABLE
        if buf:
            mv = memoryview(buf)
            if self._zero_copy_buffers is None:
                self._zero_copy_buffers = [mv]
            else:
                self._zero_copy_buffers.append(mv)
            if self._on_chunk is not None:
                self._on_chunk(self._request_id, bytes(mv))
        if not more_body:
            self._complete = True
        return _EMPTY_SEND_AWAITABLE

    def _handle_trailers(self, message: dict[str, Any]) -> EmptyAwaitable:
        self._assert_started("http.response.trailers")
        raw_trailers: Iterable[tuple[bytes | str, bytes | str]] = message.get("headers", ())
        encoded = _encode_header_pairs(raw_trailers)
        if self._trailers is None:
            self._trailers = encoded
        else:
            self._trailers.extend(encoded)
        more_trailers = bool(message.get("more_trailers", False))
        if self._stream_submitter is not None and not more_trailers:
            if self._stream_closed:
                msg = "stream closed by peer"
                raise ConnectionResetError(msg)
            if not self._streamed:
                self._streamed = True
                try:
                    self._stream_submitter(
                        self._request_id,
                        self._status,
                        STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
                        list(self._raw_headers),
                        b"",
                    )
                except ConnectionResetError:
                    self._stream_closed = True
                    raise
            self._stream_closed = True
            self._complete = True
            trailer_pairs = list(self._trailers)
            self._trailers.clear()
            self._stream_submitter(
                self._request_id,
                self._status,
                STREAM_FLAG_STREAMING | STREAM_FLAG_TRAILERS | STREAM_FLAG_FINAL,
                trailer_pairs,
                b"",
            )
        return _EMPTY_SEND_AWAITABLE

    def _handle_sse(self, message: dict[str, Any]) -> EmptyAwaitable:
        self._assert_started("http.response.sse")
        if self._complete:
            msg = "Received 'http.response.sse' after response was already complete"
            raise AsgiProtocolError(msg)
        sse_chunk = encode_sse_message(message)
        more_body = bool(message.get("more_body", False))
        if sse_chunk and self._on_chunk is not None:
            self._on_chunk(self._request_id, sse_chunk)
        if self._stream_submitter is not None and (self._streamed or more_body or self._expects_trailers):
            self._flush_stream_chunk(sse_chunk, more_body=more_body)
            return _EMPTY_SEND_AWAITABLE
        if sse_chunk:
            self._body_chunks.append(sse_chunk)
        if not more_body:
            self._complete = True
        return _EMPTY_SEND_AWAITABLE

    def __call__(self, message: dict[str, Any]) -> EmptyAwaitable:
        """Process an outbound ASGI event dictionary."""
        msg_type: str = message["type"]
        if msg_type == "http.response.start":
            return self._handle_response_start(message)
        if msg_type == "http.response.body":
            return self._handle_response_body(message)
        if msg_type == "http.response.pathsend":
            self._assert_started(msg_type)
            self._file_path = str(message["path"])
            self._complete = True
            return _EMPTY_SEND_AWAITABLE
        if msg_type == "http.response.zerocopysend":
            return self._handle_zerocopysend(message)
        if msg_type == "http.response.trailers":
            return self._handle_trailers(message)
        if msg_type == "http.response.sse":
            return self._handle_sse(message)
        msg = f"Unexpected ASGI send message type: {msg_type!r}"
        raise AsgiProtocolError(msg)

    def send_raw_response(
        self,
        status: int,
        headers: Iterable[tuple[bytes | str, bytes | str]] | None = None,
        body: Buffer = b"",
    ) -> EmptyAwaitable:
        """Write status, headers, and body in a single call and return an immediately completed awaitable."""
        if self._started:
            msg = "Duplicate 'http.response.start' message"
            raise AsgiProtocolError(msg)
        self._started = True
        self._complete = True
        self._status = int(status)
        self._headers = None
        if headers:
            raw_pairs: list[tuple[bytes, bytes]] = []
            for pair in headers:
                k, v = pair
                if isinstance(k, bytes) and isinstance(v, bytes):
                    raw_pairs.append(cast("tuple[bytes, bytes]", pair))
                else:
                    kb = k if isinstance(k, bytes) else str(k).encode("latin-1")
                    vb = v if isinstance(v, bytes) else str(v).encode("latin-1")
                    raw_pairs.append((kb, vb))
            self._raw_headers = raw_pairs
        else:
            self._raw_headers = []
        if isinstance(body, memoryview):
            if body.nbytes > 0:
                if self._zero_copy_buffers is None:
                    self._zero_copy_buffers = [body]
                else:
                    self._zero_copy_buffers.append(body)
                if self._on_chunk is not None:
                    self._on_chunk(self._request_id, bytes(body))
        else:
            raw = body if isinstance(body, bytes) else bytes(body)
            if raw:
                self._body_chunks.append(raw)
                if self._on_chunk is not None:
                    self._on_chunk(self._request_id, raw)
        return _EMPTY_SEND_AWAITABLE

    def finish_stream(self, *, error: bool = False) -> None:
        """Emit a terminal final or error stream frame if progressive streaming is open."""
        if self._stream_submitter is None or not self._streamed or self._stream_closed:
            return
        self._stream_closed = True
        self._complete = True
        terminal_flag = STREAM_FLAG_ERROR if error else STREAM_FLAG_FINAL
        with contextlib.suppress(ConnectionResetError):
            self._stream_submitter(
                self._request_id,
                self._status,
                STREAM_FLAG_STREAMING | terminal_flag,
                [],
                b"",
            )

    def _flush_stream_chunk(self, chunk: bytes, *, more_body: bool) -> None:
        submitter = self._stream_submitter
        if submitter is None:
            msg = "stream_submitter is required for progressive stream flush"
            raise RuntimeError(msg)
        if self._stream_closed:
            msg = "stream closed by peer"
            raise ConnectionResetError(msg)
        if not self._streamed:
            self._streamed = True
            flags = STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT
            if not more_body:
                self._complete = True
                if not self._expects_trailers:
                    flags |= STREAM_FLAG_FINAL
                    self._stream_closed = True
            try:
                submitter(
                    self._request_id,
                    self._status,
                    flags,
                    list(self._raw_headers),
                    chunk,
                )
            except ConnectionResetError:
                self._stream_closed = True
                raise
            return

        if more_body:
            if not chunk:
                return
            try:
                submitter(
                    self._request_id,
                    self._status,
                    STREAM_FLAG_STREAMING,
                    [],
                    chunk,
                )
            except ConnectionResetError:
                self._stream_closed = True
                raise
            return

        self._complete = True
        if self._expects_trailers:
            if chunk:
                try:
                    submitter(
                        self._request_id,
                        self._status,
                        STREAM_FLAG_STREAMING,
                        [],
                        chunk,
                    )
                except ConnectionResetError:
                    self._stream_closed = True
                    raise
            return

        self._stream_closed = True
        submitter(
            self._request_id,
            self._status,
            STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL,
            [],
            chunk,
        )

    def _assert_started(self, msg_type: str) -> None:
        if not self._started:
            msg = f"Received {msg_type!r} before 'http.response.start'"
            raise AsgiProtocolError(msg)


def _encode_header_pairs(raw_headers: Iterable[tuple[bytes | str, bytes | str]]) -> list[tuple[bytes, bytes]]:
    byte_pairs: list[tuple[bytes, bytes]] = []
    for pair in raw_headers:
        k, v = pair
        if isinstance(k, bytes) and isinstance(v, bytes):
            byte_pairs.append(cast("tuple[bytes, bytes]", pair))
        else:
            kb = k if isinstance(k, bytes) else str(k).encode("latin-1")
            vb = v if isinstance(v, bytes) else str(v).encode("latin-1")
            byte_pairs.append((kb, vb))
    return byte_pairs
