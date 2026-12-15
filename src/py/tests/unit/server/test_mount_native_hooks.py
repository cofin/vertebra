import asyncio
import gc
import threading
import weakref
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from vertebra._vertebra import RsgiMountProtocol, WsgiFileWrapper, WsgiMountCapture
from vertebra.server.protocols.wsgi.adapter import WsgiError

pytestmark = pytest.mark.anyio


async def test_wsgi_unary() -> None:
    capture = WsgiMountCapture()

    def app(environ: Any, start_response: Any) -> list[bytes]:
        start_response("201 Created", [("X-Custom", "abc")])
        return [b"a", b"b"]

    await asyncio.to_thread(capture.run, app, {})
    assert await capture.next_event() == ("unary", b"ab")
    assert capture.status == 201
    assert capture.headers == [(b"x-custom", b"abc")]


async def test_wsgi_file(tmp_path: Path) -> None:
    capture = WsgiMountCapture()
    path = tmp_path / "payload"
    path.write_bytes(b"123")
    with path.open("rb") as handle:

        def app(environ: Any, start_response: Any) -> Any:
            start_response("200 OK", [])
            return WsgiFileWrapper(handle)

        await asyncio.to_thread(capture.run, app, {})
        assert await capture.next_event() == ("file", str(path))
        assert handle.closed


async def test_wsgi_cancel_releases_full_queue() -> None:
    capture = WsgiMountCapture(capacity=1)
    full = threading.Event()
    closed = threading.Event()

    def app(environ: Any, start_response: Any) -> Iterator[bytes]:
        write = start_response("200 OK", [])
        try:
            write(b"first")
            yield b"second"
            full.set()
            yield b"blocked"
            pytest.fail("Producer advanced past cancellation")
        finally:
            closed.set()

    task = asyncio.create_task(asyncio.to_thread(capture.run, app, {}))
    try:
        assert await asyncio.wait_for(capture.next_event(), 5) == ("chunk", b"first")
        assert await asyncio.to_thread(full.wait, 5)
        assert not task.done()
    finally:
        capture.cancel()
        await asyncio.wait_for(task, 5)
    assert closed.is_set()


async def test_wsgi_base_exception() -> None:
    capture = WsgiMountCapture()

    def app(environ: Any, start_response: Any) -> list[bytes]:
        raise SystemExit

    await asyncio.to_thread(capture.run, app, {})
    kind, error = await capture.next_event()
    assert kind == "error"
    assert isinstance(error, WsgiError)
    assert isinstance(error.__cause__, SystemExit)


async def test_rsgi_unary_and_file_range(tmp_path: Path) -> None:
    path = tmp_path / "file"
    path.write_bytes(b"abc")
    proto = RsgiMountProtocol(b"input")
    assert await proto() == b"input"
    assert [chunk async for chunk in proto] == [b"input"]
    proto.response_empty(204, [])
    proto.response_str(200, [], "string")
    proto.response_bytes(200, [], b"bytes")
    proto.response_file(200, [], str(path))
    with pytest.raises(ValueError, match="less than"):
        proto.response_file_range(206, [], str(path), 1, 1)
    proto.response_file_range(206, [], str(path), 1, 3)
    proto.signal_exit()
    kind, response = await proto.next_event()
    assert kind == "unary"
    assert response.status == 206
    assert response.body == b"bc"


async def test_rsgi_stream_order_and_disconnect() -> None:
    proto = RsgiMountProtocol(b"", capacity=1)
    disconnected = asyncio.ensure_future(proto.client_disconnect())
    transport = proto.response_stream(202, [("x-test", "yes")])
    kind, response = await proto.next_event()
    assert kind == "stream"
    assert response.status == 202
    await transport.send_bytes(b"first")
    second = asyncio.ensure_future(transport.send_str("second"))
    assert not second.done()
    assert await proto.next_event() == ("chunk", b"first")
    await second
    error = RuntimeError("failure")
    proto.signal_exit(error)
    assert await proto.next_event() == ("chunk", b"second")
    assert await proto.next_event() == ("error", error)
    assert not disconnected.done()
    await transport.aclose()
    await disconnected
    with pytest.raises(ConnectionResetError):
        await transport.send_str("late")


async def test_wsgi_empty_yield_can_precede_start_response() -> None:
    """PEP 3333 permits delaying headers until the first nonempty body bytes."""
    capture = WsgiMountCapture()

    def app(environ: Any, start_response: Any) -> Iterator[bytes]:
        yield b""
        start_response("200 OK", [])
        yield b"body"

    await asyncio.to_thread(capture.run, app, {})
    assert await capture.next_event() == ("chunk", b"body")
    assert capture.status == 200
    assert await capture.next_event() == ("end", None)


@pytest.mark.parametrize("streaming", [True, False])
async def test_rsgi_cancelled_head_waiter_does_not_consume_response(streaming: bool) -> None:
    """A cancelled first read leaves the original head ahead of all stream data."""
    protocol = RsgiMountProtocol(b"", capacity=1)
    pending = asyncio.ensure_future(protocol.next_event())
    await asyncio.sleep(0)
    if streaming:
        transport = protocol.response_stream(200, [])
        await transport.send_bytes(b"chunk")
    else:
        protocol.response_bytes(200, [], b"body")
    protocol.signal_exit()
    assert pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending
    kind, head = await asyncio.wait_for(protocol.next_event(), 2)
    assert head.status == 200
    if streaming:
        assert kind == "stream"
        assert await protocol.next_event() == ("chunk", b"chunk")
        assert await protocol.next_event() == ("end", None)
    else:
        assert kind == "unary"
        assert head.body == b"body"


@pytest.mark.parametrize("streaming", [True, False])
async def test_rsgi_exit_error_releases_traceback(streaming: bool) -> None:
    """The queue exposes its terminal exception to cyclic garbage collection."""

    class Token:
        pass

    def raise_error() -> None:
        raise RuntimeError("failed")

    async def fail() -> weakref.ReferenceType[Token]:
        marker = Token()
        protocol = RsgiMountProtocol(b"")
        if streaming:
            transport = protocol.response_stream(200, [])
            assert transport is not None
            await protocol.next_event()
        try:
            raise_error()
        except RuntimeError as exc:
            protocol.signal_exit(exc)
        kind, error = await protocol.next_event()
        assert kind == "error"
        assert isinstance(error, RuntimeError)
        protocol.close()
        return weakref.ref(marker)

    token = await fail()
    gc.collect()
    assert token() is None


async def test_wsgi_cancelled_waiter_allows_retry_before_producer_starts() -> None:
    """Cancelling a pending read frees the single consumer slot without dropping the next event."""
    capture = WsgiMountCapture()
    reader = asyncio.ensure_future(capture.next_event())
    with pytest.raises(RuntimeError, match="already has a reader"):
        capture.next_event()
    assert reader.cancel()
    with pytest.raises(asyncio.CancelledError):
        await reader
    retry = capture.next_event()

    def app(environ: Any, start_response: Any) -> list[bytes]:
        start_response("200 OK", [])
        return [b"ok"]

    await asyncio.to_thread(capture.run, app, {})
    assert await asyncio.wait_for(retry, 2) == ("unary", b"ok")
