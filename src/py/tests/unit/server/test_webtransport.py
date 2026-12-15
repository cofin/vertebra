"""Unit tests for embedded HTTP/3 WebTransport Python session and stream bridges."""

import asyncio
from collections.abc import Callable
from typing import Any, Protocol, cast

import pytest

import vertebra._vertebra as _native
from vertebra.server import (
    WebTransportDispatcher,
    WebTransportRecvStream,
    WebTransportSendStream,
    WebTransportSession,
    WebTransportStream,
    register_webtransport_handler,
)
from vertebra.server.dispatch.batch import _WEBTRANSPORT_HANDLER_ID
from vertebra.server.realtime.webtransport import (
    activate_pending_webtransport_handler,
    has_pending_webtransport_handler,
)
from vertebra.server.worker import runner as worker_runner


class _SyntheticStreamPeer(Protocol):
    @property
    def stream_id(self) -> int: ...

    def push_data(self, data: bytes | bytearray | memoryview) -> None: ...

    def finish_input(self) -> None: ...

    def take_written(self) -> bytes: ...

    def is_finished(self) -> bool: ...

    def stop_error(self) -> int | None: ...

    def reset_error(self) -> int | None: ...


class _SyntheticSessionPeer(Protocol):
    def push_client_stream(self, stream_id: int = 8) -> _SyntheticStreamPeer: ...

    def pop_server_stream(self) -> _SyntheticStreamPeer | None: ...

    def push_client_uni_stream(self, stream_id: int = 10) -> _SyntheticStreamPeer: ...

    def pop_server_uni_stream(self) -> _SyntheticStreamPeer | None: ...

    def push_datagram(self, data: bytes | bytearray | memoryview) -> None: ...

    def pop_sent_datagram(self) -> bytes | None: ...

    def closed_info(self) -> tuple[bool, int | None, str | None]: ...

    def close_from_peer(self) -> None: ...


def _make_synthetic_pair(
    *,
    session_id: int = 4,
    path: str = "/wt?room=1",
    headers: list[tuple[bytes, bytes]] | None = None,
    submit_to_bridge: bool = False,
) -> tuple[Any, _SyntheticSessionPeer]:
    fn = cast(
        "Callable[[int, str, list[tuple[bytes, bytes]] | None, bool], tuple[Any, _SyntheticSessionPeer]]",
        vars(_native)["_synthetic_webtransport_pair"],
    )
    return fn(session_id, path, headers, submit_to_bridge)


def _init_inprocess_transport() -> None:
    fn = cast("Callable[[str], None]", vars(_native)["init_transport"])
    fn("inprocess")


@pytest.mark.parametrize(
    ("session_id", "path", "headers", "payload"),
    [
        (4, "/wt/echo?room=1", [(b"x-client", b"py")], b"hello-wt"),
        (12, "/wt/binary", [(b"origin", b"https://localhost")], b"\x00\x01\xfe\xff"),
    ],
)
def test_webtransport_session_and_stream_roundtrip(
    session_id: int,
    path: str,
    headers: list[tuple[bytes, bytes]],
    payload: bytes,
) -> None:
    """Verify WebTransportSession and WebTransportStream bidi and datagram operations."""

    async def _run() -> None:
        raw_session, peer = _make_synthetic_pair(
            session_id=session_id,
            path=path,
            headers=headers,
        )
        session = cast("WebTransportSession", raw_session)
        assert session.session_id == session_id
        assert session.path == path
        assert session.headers == headers

        client_stream_peer = peer.push_client_stream(8)
        client_stream_peer.push_data(payload)
        client_stream_peer.finish_input()

        accepted = await session.accept_bi()
        assert isinstance(accepted, WebTransportStream)
        assert accepted.stream_id == 8
        first_chunk = await accepted.recv(4)
        rest_chunk = await accepted.recv(64)
        eof_chunk = await accepted.recv(64)
        assert first_chunk + rest_chunk == payload
        assert eof_chunk == b""

        await accepted.send(bytearray(b"reply:" + payload))
        await accepted.finish()
        assert client_stream_peer.take_written() == b"reply:" + payload
        assert client_stream_peer.is_finished() is True

        outbound = await session.open_bi()
        outbound_peer = peer.pop_server_stream()
        assert outbound_peer is not None
        assert outbound.stream_id == outbound_peer.stream_id
        await outbound.send(memoryview(b"server-push"))
        await outbound.finish()
        assert outbound_peer.take_written() == b"server-push"
        assert outbound_peer.is_finished() is True

        peer.push_datagram(b"ping-dgram")
        assert await session.recv_datagram() == b"ping-dgram"

        dgram_view = memoryview(bytearray(b"pong-dgram"))
        session.send_datagram(dgram_view)
        assert peer.pop_sent_datagram() == b"pong-dgram"

        await session.close(1000, "done")
        assert peer.closed_info() == (True, 1000, "done")

    asyncio.run(_run())


def test_webtransport_closed_session_and_stream_errors() -> None:
    """Verify closed WebTransportSession and WebTransportStream raise ConnectionResetError."""

    async def _run() -> None:
        raw_session, peer = _make_synthetic_pair(session_id=20, path="/wt/closed")
        session = cast("WebTransportSession", raw_session)

        client_peer = peer.push_client_stream(12)
        stream = await session.accept_bi()
        await stream.finish()
        with pytest.raises(ConnectionResetError):
            await stream.send(b"after-finish")

        peer.close_from_peer()
        assert client_peer.is_finished() is True

        with pytest.raises(ConnectionResetError):
            await session.accept_bi()
        with pytest.raises(ConnectionResetError):
            await session.open_bi()
        with pytest.raises(ConnectionResetError):
            await session.recv_datagram()
        with pytest.raises(ConnectionResetError):
            session.send_datagram(b"after-close")
        with pytest.raises(ConnectionResetError):
            await stream.recv(16)
        with pytest.raises(ConnectionResetError):
            await stream.finish()

    asyncio.run(_run())


@pytest.mark.parametrize("use_native_register", [False, True])
def test_register_webtransport_handler_dispatches_through_batch_bridge(
    use_native_register: bool,
) -> None:
    """Verify BatchBridge dispatches WebTransportSession onto the registered event loop."""
    _init_inprocess_transport()

    async def _run() -> None:
        completed = asyncio.Event()
        observed_paths: list[str] = []

        async def _handler(session: WebTransportSession) -> None:
            observed_paths.append(session.path)
            stream = await session.accept_bi()
            data = await stream.recv(1024)
            await stream.send(b"echo:" + data)
            await stream.finish()
            dgram = await session.recv_datagram()
            session.send_datagram(memoryview(b"dg:" + dgram))
            await session.close(0, "ok")
            completed.set()

        try:
            if use_native_register:
                native_register = cast(
                    "Callable[[Any], None]",
                    vars(_native)["register_webtransport_handler"],
                )
                native_register(_handler)
            else:
                register_webtransport_handler(_handler)

            submitted, peer = _make_synthetic_pair(
                session_id=32,
                path="/wt/echo?id=9",
                submit_to_bridge=True,
            )
            assert submitted is True

            stream_peer = peer.push_client_stream(16)
            stream_peer.push_data(b"hello")
            stream_peer.finish_input()
            peer.push_datagram(b"pulse")

            await asyncio.wait_for(completed.wait(), timeout=2.0)
            assert observed_paths == ["/wt/echo?id=9"]
            assert stream_peer.take_written() == b"echo:hello"
            assert stream_peer.is_finished() is True
            assert peer.pop_sent_datagram() == b"dg:pulse"
            assert peer.closed_info() == (True, 0, "ok")
        finally:
            register_webtransport_handler(None)

    asyncio.run(_run())


def test_webtransport_dispatcher_routes_and_closes_unknown_paths() -> None:
    """Verify WebTransportDispatcher routes by path and closes unknown paths."""

    async def _run() -> None:
        dispatcher = WebTransportDispatcher()
        hits: list[str] = []

        @dispatcher.route("/wt/chat")
        async def _chat(session: WebTransportSession) -> None:
            hits.append(session.path)
            await session.close(0, "chat-done")

        chat_raw, chat_peer = _make_synthetic_pair(session_id=40, path="/wt/chat?room=7")
        await dispatcher(cast("WebTransportSession", chat_raw))
        assert hits == ["/wt/chat?room=7"]
        assert chat_peer.closed_info() == (True, 0, "chat-done")

        miss_raw, miss_peer = _make_synthetic_pair(session_id=44, path="/wt/missing")
        await dispatcher(cast("WebTransportSession", miss_raw))
        assert miss_peer.closed_info() == (True, 404, "Not Found")

    asyncio.run(_run())


def test_register_webtransport_handler_drops_gracefully_after_loop_closes() -> None:
    """Verify BatchBridge drops incoming sessions safely after the registered loop closes."""
    _init_inprocess_transport()
    loop = asyncio.new_event_loop()
    invoked: list[int] = []

    async def _handler(session: WebTransportSession) -> None:
        invoked.append(session.session_id)

    try:
        register_webtransport_handler(_handler, loop=loop)
        loop.close()

        submitted, peer = _make_synthetic_pair(
            session_id=60,
            path="/wt/after-close",
            submit_to_bridge=True,
        )
        assert submitted is True
        assert invoked == []
        assert peer.closed_info()[0] is False
    finally:
        register_webtransport_handler(None)


def test_register_webtransport_handler_rejects_non_callable() -> None:
    """Verify non-callable registration raises TypeError."""
    _init_inprocess_transport()
    native_register = cast(
        "Callable[[Any], None]",
        vars(_native)["register_webtransport_handler"],
    )
    with pytest.raises(TypeError):
        native_register("not-callable")
    with pytest.raises(TypeError):
        register_webtransport_handler(cast("Any", "not-callable"))


@pytest.mark.parametrize(
    ("stream_id", "payload", "stop_code", "reset_code"),
    [
        (10, b"uni-hello", 7, 19),
        (14, b"\x00\xfe\xffbin", 0, 42),
    ],
)
def test_webtransport_unidirectional_streams_roundtrip_and_controls(
    stream_id: int,
    payload: bytes,
    stop_code: int,
    reset_code: int,
) -> None:
    """Verify accept_uni, open_uni, stop_sending, and reset on WebTransport streams."""

    async def _run() -> None:
        raw_session, peer = _make_synthetic_pair(session_id=72, path="/wt/uni")
        session = cast("WebTransportSession", raw_session)

        client_uni_peer = peer.push_client_uni_stream(stream_id)
        client_uni_peer.push_data(payload)
        client_uni_peer.finish_input()

        recv_stream = await session.accept_uni()
        assert isinstance(recv_stream, WebTransportRecvStream)
        assert recv_stream.stream_id == stream_id
        assert await recv_stream.recv(64) == payload
        assert await recv_stream.recv(64) == b""
        await recv_stream.stop_sending(stop_code)
        assert client_uni_peer.stop_error() == stop_code

        send_stream = await session.open_uni()
        send_peer = peer.pop_server_uni_stream()
        assert isinstance(send_stream, WebTransportSendStream)
        assert send_peer is not None
        assert send_stream.stream_id == send_peer.stream_id
        await send_stream.send(memoryview(b"srv:" + payload))
        await send_stream.finish()
        assert send_peer.take_written() == b"srv:" + payload
        assert send_peer.is_finished() is True

        reset_stream = await session.open_uni()
        reset_peer = peer.pop_server_uni_stream()
        assert reset_peer is not None
        await reset_stream.reset(reset_code)
        assert reset_peer.reset_error() == reset_code
        assert reset_peer.is_finished() is True

        peer.close_from_peer()
        with pytest.raises(ConnectionResetError):
            await session.accept_uni()
        with pytest.raises(ConnectionResetError):
            await session.open_uni()

    asyncio.run(_run())


def test_register_webtransport_handler_deferred_activation() -> None:
    """Verify module-level WebTransport registration binds lazily onto worker loops."""
    _init_inprocess_transport()
    has_native_handler = cast("Callable[[], bool]", vars(_native)["_has_webtransport_handler"])
    loop = asyncio.new_event_loop()
    observed: list[tuple[int, str]] = []
    done = asyncio.Event()

    async def _handler(session: WebTransportSession) -> None:
        observed.append((session.session_id, session.path))
        await session.close(0, "deferred-ok")
        loop.call_soon_threadsafe(done.set)

    try:
        register_webtransport_handler(None)
        assert has_pending_webtransport_handler() is False
        assert has_native_handler() is False

        register_webtransport_handler(_handler)
        assert has_pending_webtransport_handler() is True
        assert has_native_handler() is False

        assert activate_pending_webtransport_handler(loop) is True
        assert has_native_handler() is True

        async def _drive() -> None:
            nonlocal done
            done = asyncio.Event()
            submitted, peer = _make_synthetic_pair(
                session_id=84,
                path="/wt/deferred",
                submit_to_bridge=True,
            )
            assert submitted is True
            await asyncio.wait_for(done.wait(), timeout=2.0)
            assert observed == [(84, "/wt/deferred")]
            assert peer.closed_info() == (True, 0, "deferred-ok")

        loop.run_until_complete(_drive())
    finally:
        register_webtransport_handler(None)
        assert has_pending_webtransport_handler() is False
        assert has_native_handler() is False
        loop.close()


def test_worker_reserved_request_routes_webtransport(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Worker reserved dispatch routes WEBTRANSPORT_HANDLER_ID to the SHM bridge."""
    assert _WEBTRANSPORT_HANDLER_ID in worker_runner._RESERVED_HANDLER_IDS
    routed: list[Any] = []
    monkeypatch.setattr(worker_runner, "_handle_webtransport_request", routed.append)

    worker = worker_runner.Worker.__new__(worker_runner.Worker)
    fake_req = type("_FakeReq", (), {"handler_id": _WEBTRANSPORT_HANDLER_ID})()
    fake_pool = cast("Any", object())
    worker._handle_reserved_request(fake_req, fake_pool)
    assert routed == [fake_req]
