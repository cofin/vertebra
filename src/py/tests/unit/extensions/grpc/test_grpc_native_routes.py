"""Unit tests for native GrpcResponseStream limits, pre-yield disconnect, and route parity."""

import asyncio
import struct
from collections.abc import AsyncIterator
from typing import Any

import pytest
from google.protobuf import wrappers_pb2

from vertebra._vertebra import (
    STREAM_FLAG_TRAILERS,
    GrpcResponseStream,
    Request,
    _set_stream_sink,
    init_transport,
)
from vertebra.extensions.grpc.framing import DEFAULT_MAX_MESSAGE_BYTES, decode_lpm_frames, encode_lpm_frame
from vertebra.framework.routing.grpc import grpc_stream_route, grpc_unary_route
from vertebra.utils.grpc import GrpcStatus


class _NativeSinkCapture:
    """Embedded stream sink recording frames and simulating peer disconnect."""

    def __init__(self) -> None:
        self.frames: list[tuple[int, dict[bytes, bytes], bytes]] = []
        self.accept = True

    def __call__(
        self,
        _req_id: int,
        _status: int,
        flags: int,
        headers: list[tuple[bytes, bytes]],
        body: bytes,
    ) -> bool:
        self.frames.append((flags, dict(headers), body))
        return self.accept

    @property
    def messages(self) -> list[bytes]:
        raw = b"".join(frame[2] for frame in self.frames if frame[2])
        if not raw:
            return []
        return decode_lpm_frames(raw, max_message_bytes=None)

    @property
    def trailers(self) -> dict[bytes, bytes] | None:
        ends = [frame[1] for frame in self.frames if frame[0] & STREAM_FLAG_TRAILERS]
        return ends[-1] if ends else None


@pytest.fixture
def native_capture() -> Any:
    """Install a fresh embedded stream sink for native route tests."""
    init_transport()
    capture = _NativeSinkCapture()
    _set_stream_sink(capture)
    yield capture
    _set_stream_sink(None)


def _native_request(
    payload: bytes,
    *,
    compressed: bool = False,
    headers: list[tuple[str, str]] | None = None,
    raw_body: bytes | None = None,
    request_id: int = 51,
) -> Request:
    req_headers = [("content-type", "application/grpc+proto"), ("te", "trailers")]
    if headers:
        req_headers.extend(headers)
    body = raw_body if raw_body is not None else encode_lpm_frame(payload, compressed=compressed)
    return Request.from_parts("POST", "/echo.Echo/Call", body, request_id, 1, req_headers)


def test_grpc_response_stream_unbounded_none_and_nonpositive_rejection(native_capture: _NativeSinkCapture) -> None:
    """Real GrpcResponseStream accepts > 4 MiB messages with None and rejects nonpositive caps."""
    large_payload = b"z" * (DEFAULT_MAX_MESSAGE_BYTES + 2048)
    stream = GrpcResponseStream(501, max_message_bytes=None)
    stream.reply(large_payload)
    assert stream.finished
    assert native_capture.messages == [large_payload]
    assert native_capture.trailers == {b"grpc-status": b"0"}

    bounded = GrpcResponseStream(502)
    with pytest.raises(ValueError, match="max_message_bytes"):
        bounded.send(large_payload)

    with pytest.raises(ValueError, match="max_message_bytes"):
        GrpcResponseStream(503, max_message_bytes=0)
    with pytest.raises(ValueError, match="max_message_bytes"):
        GrpcResponseStream(504, max_message_bytes=-5)
    with pytest.raises(ValueError, match="max_message_bytes"):
        GrpcResponseStream(505, max_message_bytes=True)
    with pytest.raises(ValueError, match="max_message_bytes"):
        GrpcResponseStream(506, max_message_bytes=False)


async def test_native_routes_accept_unbounded_none_request_and_response(native_capture: _NativeSinkCapture) -> None:
    """Native unary and stream routes accept > 4 MiB messages when max_message_bytes=None."""
    large_text = "m" * (DEFAULT_MAX_MESSAGE_BYTES + 1024)
    large_wire = wrappers_pb2.StringValue(value=large_text).SerializeToString()

    async def echo_unary(message: wrappers_pb2.StringValue, _request: Request) -> bytes:
        return bytes(wrappers_pb2.StringValue(value=message.value).SerializeToString())

    async def echo_stream(message: wrappers_pb2.StringValue, _request: Request) -> AsyncIterator[bytes]:
        yield bytes(wrappers_pb2.StringValue(value=message.value).SerializeToString())

    unary_route = grpc_unary_route(
        "/echo.Echo/LargeUnary", wrappers_pb2.StringValue, echo_unary, max_message_bytes=None
    )
    stream = await unary_route.handler(_native_request(large_wire, request_id=61))
    assert stream.finished
    assert native_capture.trailers == {b"grpc-status": b"0"}
    assert wrappers_pb2.StringValue.FromString(native_capture.messages[0]).value == large_text

    native_capture.frames.clear()
    stream_route = grpc_stream_route(
        "/echo.Echo/LargeStream", wrappers_pb2.StringValue, echo_stream, max_message_bytes=None
    )
    stream2 = await stream_route.handler(_native_request(large_wire, request_id=62))
    assert stream2.finished
    assert native_capture.trailers == {b"grpc-status": b"0"}
    assert wrappers_pb2.StringValue.FromString(native_capture.messages[0]).value == large_text

    with pytest.raises(ValueError, match="max_message_bytes"):
        grpc_unary_route("/echo.Echo/Bad", wrappers_pb2.StringValue, echo_unary, max_message_bytes=0)
    with pytest.raises(ValueError, match="max_message_bytes"):
        grpc_stream_route("/echo.Echo/Bad", wrappers_pb2.StringValue, echo_stream, max_message_bytes=-1)


async def test_native_stream_route_cancels_producer_before_first_yield_on_disconnect(
    native_capture: _NativeSinkCapture,
) -> None:
    """Arming _CloseWatch before awaiting the producer cancels idle producers before any item yields."""
    entered = asyncio.Event()
    blocker = asyncio.Event()
    closed_count = 0

    async def slow_producer(_message: wrappers_pb2.StringValue, _request: Request) -> AsyncIterator[bytes]:
        nonlocal closed_count
        entered.set()
        try:
            await blocker.wait()
            yield b"never-sent"
        finally:
            closed_count += 1

    route = grpc_stream_route(
        "/echo.Echo/Idle",
        wrappers_pb2.StringValue,
        slow_producer,
        close_poll_seconds=0.01,
    )
    req = _native_request(wrappers_pb2.StringValue(value="wait").SerializeToString(), request_id=71)
    task = asyncio.create_task(route.handler(req))
    await asyncio.wait_for(entered.wait(), 2.0)

    native_capture.accept = False
    stream = await asyncio.wait_for(task, 2.0)

    assert not task.cancelled()
    assert closed_count == 1
    assert stream.closed
    assert native_capture.messages == []
    assert native_capture.trailers is None


async def test_native_routes_return_internal_on_unhandled_exceptions_and_align_encoding(
    native_capture: _NativeSinkCapture,
) -> None:
    """Unhandled exceptions return redacted INTERNAL, and gzip encoding validation matches GrpcServiceRegistry."""

    async def unary_boom(_message: wrappers_pb2.StringValue, _request: Request) -> bytes:
        raise RuntimeError("secret-unary-password")

    async def stream_boom(_message: wrappers_pb2.StringValue, _request: Request) -> AsyncIterator[bytes]:
        for _ in ():
            yield b""
        raise RuntimeError("secret-stream-password")

    async def echo_ok(message: wrappers_pb2.StringValue, _request: Request) -> bytes:
        return bytes(wrappers_pb2.StringValue(value=f"ok:{message.value}").SerializeToString())

    unary_route = grpc_unary_route("/echo.Echo/Boom", wrappers_pb2.StringValue, unary_boom)
    await unary_route.handler(_native_request(wrappers_pb2.StringValue(value="x").SerializeToString(), request_id=81))
    assert native_capture.trailers == {b"grpc-status": b"13", b"grpc-message": b"internal%20server%20error"}

    native_capture.frames.clear()
    stream_route = grpc_stream_route("/echo.Echo/StreamBoom", wrappers_pb2.StringValue, stream_boom)
    await stream_route.handler(_native_request(wrappers_pb2.StringValue(value="x").SerializeToString(), request_id=82))
    assert native_capture.trailers == {b"grpc-status": b"13", b"grpc-message": b"internal%20server%20error"}

    ok_route = grpc_unary_route("/echo.Echo/Ok", wrappers_pb2.StringValue, echo_ok)
    payload = wrappers_pb2.StringValue(value="zip").SerializeToString()

    native_capture.frames.clear()
    await ok_route.handler(
        _native_request(payload, compressed=True, headers=[("grpc-encoding", "gzip")], request_id=83)
    )
    assert native_capture.trailers == {b"grpc-status": b"0"}
    assert wrappers_pb2.StringValue.FromString(native_capture.messages[0]).value == "ok:zip"

    native_capture.frames.clear()
    await ok_route.handler(_native_request(payload, compressed=True, request_id=84))
    assert native_capture.trailers is not None
    assert native_capture.trailers[b"grpc-status"] == str(int(GrpcStatus.UNIMPLEMENTED)).encode()

    native_capture.frames.clear()
    await ok_route.handler(_native_request(payload, headers=[("grpc-encoding", "snappy")], request_id=85))
    assert native_capture.trailers is not None
    assert native_capture.trailers[b"grpc-status"] == str(int(GrpcStatus.UNIMPLEMENTED)).encode()

    native_capture.frames.clear()
    await ok_route.handler(_native_request(b"", raw_body=struct.pack(">BI", 2, 0), request_id=86))
    assert native_capture.trailers is not None
    assert native_capture.trailers[b"grpc-status"] == str(int(GrpcStatus.INTERNAL)).encode()
