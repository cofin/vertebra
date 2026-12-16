"""Tests for the native WebSocket connection object."""

import asyncio
from typing import Any

import pytest

from vertebra._vertebra import Request
from vertebra.framework.exceptions import WebSocketDisconnect, WebSocketException
from vertebra.framework.routing.websocket import WebSocket


class _Money:
    def __init__(self, cents: int) -> None:
        self.cents = cents


class _Peer:
    """Queue-backed ASGI receive and send pair standing in for the server session."""

    def __init__(self) -> None:
        self.inbound: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.sent: list[dict[str, Any]] = []

    async def receive(self) -> dict[str, Any]:
        return await self.inbound.get()

    async def send(self, message: dict[str, Any]) -> None:
        self.sent.append(message)


def _socket(
    peer: _Peer,
    *,
    offered: list[str] | None = None,
    preference: tuple[str, ...] = (),
    connect_token_parameter: str = "connect_token",
    type_encoders: dict[Any, Any] | None = None,
) -> WebSocket:
    request = Request.from_parts(
        "GET",
        "/rooms/7?limit=5&flag=",
        headers=[("cookie", "sid=abc"), ("cookie", 'theme="dark"; sid=other'), ("host", "app.test")],
        path_params={"room_id": "7"},
        client=("10.0.0.2", 4321),
    )
    scope: dict[str, Any] = {"type": "websocket", "subprotocols": offered or []}
    return WebSocket(
        scope,
        peer.receive,
        peer.send,
        request=request,
        path_params={"room_id": 7},
        subprotocol_preference=preference,
        connect_token_parameter=connect_token_parameter,
        type_encoders=type_encoders,
    )


@pytest.mark.anyio
async def test_accept_selects_first_preferred_offered_protocol() -> None:
    peer = _Peer()
    socket = _socket(peer, offered=["chat.v2", "chat.v1"], preference=("chat.v1", "chat.v2"))

    await socket.accept(headers=[("x-room", "7")])

    assert peer.sent == [{"type": "websocket.accept", "subprotocol": "chat.v1", "headers": [(b"x-room", b"7")]}]
    assert socket.accepted_subprotocol == "chat.v1"
    assert socket.connection_state == "connected"
    assert socket.path == "/rooms/7"
    assert socket.path_params == {"room_id": 7}
    assert socket.query_params == {"limit": "5", "flag": ""}
    assert socket.cookies == {"sid": "abc", "theme": "dark"}
    assert socket.client == ("10.0.0.2", 4321)
    assert socket.headers.get("host") == "app.test"


@pytest.mark.anyio
async def test_accept_without_offered_preference_selects_none() -> None:
    peer = _Peer()
    socket = _socket(peer, offered=["other"], preference=("chat.v1",))

    await socket.accept()

    assert "subprotocol" not in peer.sent[0]
    assert socket.accepted_subprotocol is None


@pytest.mark.parametrize("requested", ["chat.v9", "wsct.abc.def", "connect_token.wsct.abc.def"])
@pytest.mark.anyio
async def test_accept_rejects_unoffered_and_token_protocols(requested: str) -> None:
    peer = _Peer()
    socket = _socket(peer, offered=["chat.v1", "wsct.abc.def", "connect_token.wsct.abc.def"])

    with pytest.raises(ValueError, match="did not offer"):
        await socket.accept(requested)
    await socket.accept("chat.v1")
    with pytest.raises(RuntimeError):
        await socket.accept()


@pytest.mark.parametrize(
    ("parameter", "offered", "expected"),
    [
        ("connect_token", ["chat", "wsct.x.y", "connect_token.wsct.x.y"], ("chat",)),
        ("ticket", ["chat", "ticket.wsct.x.y", "connect_token.wsct.x.y"], ("chat", "connect_token.wsct.x.y")),
    ],
)
def test_subprotocols_hide_connect_token_items(parameter: str, offered: list[str], expected: tuple[str, ...]) -> None:
    socket = _socket(_Peer(), offered=offered, connect_token_parameter=parameter)

    assert socket.subprotocols == expected


@pytest.mark.parametrize(
    ("inbound", "expected"),
    [
        ({"type": "websocket.receive", "text": "hello"}, {"type": "websocket.receive", "text": "hello"}),
        ({"type": "websocket.receive", "bytes": b"\x01\x02"}, {"type": "websocket.receive", "bytes": b"\x01\x02"}),
        ({"type": "websocket.disconnect", "code": 1001, "reason": "away"}, None),
    ],
)
@pytest.mark.anyio
async def test_receive_returns_raw_frame_or_raises_disconnect(
    inbound: dict[str, Any],
    expected: dict[str, Any] | None,
) -> None:
    peer = _Peer()
    socket = _socket(peer)
    await socket.accept()
    peer.inbound.put_nowait(inbound)

    if expected is None:
        with pytest.raises(WebSocketDisconnect) as excinfo:
            await socket.receive()
        assert (excinfo.value.code, excinfo.value.reason) == (1001, "away")
        assert socket.connection_state == "closed"
    else:
        assert await socket.receive() == expected


@pytest.mark.anyio
async def test_receive_kinds_and_mismatch_codes() -> None:
    peer = _Peer()
    socket = _socket(peer)
    with pytest.raises(RuntimeError):
        await socket.receive_text()
    await socket.accept()
    for message in (
        {"type": "websocket.receive", "text": "hello"},
        {"type": "websocket.receive", "bytes": b"\x01"},
        {"type": "websocket.receive", "text": '{"a": 1}'},
        {"type": "websocket.receive", "bytes": b"[1, 2]"},
        {"type": "websocket.receive", "bytes": b"\x02"},
        {"type": "websocket.receive", "text": "x"},
        {"type": "websocket.receive", "text": "{bad"},
    ):
        peer.inbound.put_nowait(message)

    assert await socket.receive_text() == "hello"
    assert await socket.receive_bytes() == b"\x01"
    assert await socket.receive_json() == {"a": 1}
    assert await socket.receive_json() == [1, 2]
    with pytest.raises(WebSocketException) as text_mismatch:
        await socket.receive_text()
    with pytest.raises(WebSocketException) as bytes_mismatch:
        await socket.receive_bytes()
    with pytest.raises(WebSocketException) as bad_json:
        await socket.receive_json()

    assert (text_mismatch.value.code, text_mismatch.value.reason) == (1003, "Unsupported data")
    assert bytes_mismatch.value.code == 1003
    assert (bad_json.value.code, bad_json.value.reason) == (1007, "Invalid JSON")


@pytest.mark.anyio
async def test_disconnect_raises_and_iterators_stop() -> None:
    peer = _Peer()
    socket = _socket(peer)
    await socket.accept()
    peer.inbound.put_nowait({"type": "websocket.receive", "text": "[1]"})
    peer.inbound.put_nowait({"type": "websocket.receive", "text": "[2]"})
    peer.inbound.put_nowait({"type": "websocket.disconnect", "code": 4001, "reason": "bye"})

    received = [item async for item in socket.iter_json()]

    assert received == [[1], [2]]
    assert socket.connection_state == "closed"

    second = _socket(peer)
    await second.accept()
    peer.inbound.put_nowait({"type": "websocket.disconnect", "code": 1001, "reason": "away"})
    with pytest.raises(WebSocketDisconnect) as excinfo:
        await second.receive_text()
    assert (excinfo.value.code, excinfo.value.reason) == (1001, "away")


@pytest.mark.anyio
async def test_send_after_close_raises() -> None:
    peer = _Peer()
    closed_by_server = _socket(peer)
    await closed_by_server.accept()
    await closed_by_server.close(4000)
    with pytest.raises(WebSocketDisconnect) as server_closed:
        await closed_by_server.send_text("late")

    client_left = _socket(peer)
    await client_left.accept()
    peer.inbound.put_nowait({"type": "websocket.disconnect", "code": 1000})
    with pytest.raises(WebSocketDisconnect):
        await client_left.receive_bytes()
    with pytest.raises(WebSocketDisconnect) as gone:
        await client_left.send_json({"late": True})

    assert server_closed.value.code == 4000
    assert gone.value.code == 1006


@pytest.mark.anyio
async def test_close_before_and_after_accept() -> None:
    before = _Peer()
    rejected = _socket(before)
    await rejected.close(4003, "no")
    await rejected.close()

    after = _Peer()
    accepted = _socket(after)
    await accepted.accept()
    await accepted.close(1000, "é" * 100)
    await accepted.close()

    assert before.sent == [{"type": "websocket.close", "code": 4003, "reason": "no"}]
    assert after.sent[1]["type"] == "websocket.close"
    assert len(after.sent[1]["reason"].encode("utf-8")) <= 123
    assert len(after.sent) == 2
    assert accepted.connection_state == "closed"


@pytest.mark.anyio
async def test_send_json_uses_type_encoders() -> None:
    peer = _Peer()
    socket = _socket(peer, type_encoders={_Money: lambda value: f"${value.cents / 100:.2f}"})
    await socket.accept()

    await socket.send_json({"price": _Money(150)})
    await socket.send_text("plain")
    await socket.send_bytes(b"\x00")

    assert peer.sent[1:] == [
        {"type": "websocket.send", "text": '{"price":"$1.50"}'},
        {"type": "websocket.send", "text": "plain"},
        {"type": "websocket.send", "bytes": b"\x00"},
    ]
