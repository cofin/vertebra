"""Tests for running native WebSocket handlers through the ASGI adapter."""

import asyncio
from collections.abc import AsyncGenerator
from typing import Any

import pytest

from tests.unit.server._server_doubles import AsgiWebSocketPeer
from vertebra._vertebra import Request
from vertebra.framework._app import Vertebra
from vertebra.framework._exceptions import HTTPException, NotAuthorizedException, WebSocketException
from vertebra.framework._websocket import WebSocket
from vertebra.framework.di import Provider, TypeDependency
from vertebra.server._native_websocket import NativeWebSocketApp, NativeWebSocketRouter

pytestmark = pytest.mark.anyio


class _Greeting:
    def __init__(self, text: str) -> None:
        self.text = text


def _adapter(app: Vertebra, path: str) -> NativeWebSocketApp:
    matched = NativeWebSocketRouter.from_app(app).match(path)
    assert matched is not None
    return NativeWebSocketApp(matched)


async def test_handler_gets_socket_path_param_and_dependency() -> None:
    app = Vertebra(dependencies={_Greeting: Provider(lambda: _Greeting("hi"), key=_Greeting, scope="request")})

    @app.websocket("/rooms/{room_id:int}")
    async def room(socket: WebSocket, room_id: int, greeting: TypeDependency[_Greeting]) -> None:
        await socket.accept()
        message = await socket.receive_json()
        await socket.send_json(
            {"room": room_id, "greeting": greeting.text, "echo": message, "params": dict(socket.path_params)}
        )

    peer = AsgiWebSocketPeer("/rooms/7", query=b"x=1")
    peer.push_text('{"n": 1}')
    await peer.run(_adapter(app, "/rooms/7"))

    assert peer.types() == ["websocket.accept", "websocket.send", "websocket.close"]
    assert peer.sent[1]["text"] == '{"room":7,"greeting":"hi","echo":{"n":1},"params":{"room_id":7}}'
    assert peer.sent[2]["code"] == 1000


def _forbid(request: Request) -> None:
    raise HTTPException(status_code=403, detail="nope", headers={"X-Reason": "role"})


async def test_guard_denial_maps_to_http_status() -> None:
    app = Vertebra()

    @app.websocket("/chat", guards=[_forbid])
    async def chat(socket: WebSocket) -> None:
        await socket.accept()

    peer = AsgiWebSocketPeer("/chat")
    await peer.run(_adapter(app, "/chat"))

    start, body = peer.sent
    assert start["type"] == "websocket.http.response.start"
    assert start["status"] == 403
    assert (b"cache-control", b"no-store") in start["headers"]
    assert (b"x-reason", b"role") in start["headers"]
    assert body == {"type": "websocket.http.response.body", "body": b"", "more_body": False}


@pytest.mark.parametrize(("status", "code"), [(401, 4401), (403, 4403), (422, 1008), (503, 1011)])
async def test_guard_denial_without_extension_closes(status: int, code: int) -> None:
    def deny(request: Request) -> None:
        raise HTTPException(status_code=status)

    app = Vertebra()

    @app.websocket("/chat", guards=[deny])
    async def chat(socket: WebSocket) -> None:
        await socket.accept()

    peer = AsgiWebSocketPeer("/chat", http_response=False)
    await peer.run(_adapter(app, "/chat"))

    assert peer.sent == [{"type": "websocket.close", "code": code, "reason": ""}]


async def test_unauthorized_guard_keeps_challenge_headers() -> None:
    def challenge(request: Request) -> None:
        raise NotAuthorizedException(headers={"WWW-Authenticate": "Bearer"})

    app = Vertebra()

    @app.websocket("/chat", guards=[challenge])
    async def chat(socket: WebSocket) -> None:
        await socket.accept()

    peer = AsgiWebSocketPeer("/chat")
    await peer.run(_adapter(app, "/chat"))

    assert peer.sent[0]["status"] == 401
    assert (b"www-authenticate", b"Bearer") in peer.sent[0]["headers"]


async def test_return_without_accept_rejects_403() -> None:
    app = Vertebra()

    @app.websocket("/chat")
    async def chat(socket: WebSocket) -> None:
        return None

    with_extension = AsgiWebSocketPeer("/chat")
    await with_extension.run(_adapter(app, "/chat"))
    without_extension = AsgiWebSocketPeer("/chat", http_response=False)
    await without_extension.run(_adapter(app, "/chat"))

    assert with_extension.sent[0]["status"] == 403
    assert without_extension.sent == [{"type": "websocket.close", "code": 1000, "reason": ""}]


async def test_return_after_accept_closes_1000() -> None:
    app = Vertebra()

    @app.websocket("/chat")
    async def chat(socket: WebSocket) -> None:
        await socket.accept()

    peer = AsgiWebSocketPeer("/chat")
    await peer.run(_adapter(app, "/chat"))

    assert peer.sent[-1] == {"type": "websocket.close", "code": 1000, "reason": ""}


@pytest.mark.parametrize(
    ("error", "close"),
    [
        (WebSocketException(4000, "bye"), {"code": 4000, "reason": "bye"}),
        (HTTPException(status_code=400), {"code": 1008, "reason": ""}),
        (HTTPException(status_code=502), {"code": 1011, "reason": ""}),
    ],
)
async def test_exceptions_after_accept_map_close_codes(error: Exception, close: dict[str, Any]) -> None:
    app = Vertebra()

    @app.websocket("/chat")
    async def chat(socket: WebSocket) -> None:
        await socket.accept()
        raise error

    peer = AsgiWebSocketPeer("/chat")
    await peer.run(_adapter(app, "/chat"))

    assert peer.sent[-1] == {"type": "websocket.close", **close}


async def test_websocket_exception_before_accept() -> None:
    app = Vertebra()

    @app.websocket("/chat")
    async def chat(socket: WebSocket) -> None:
        raise WebSocketException(4001, "later")

    with_extension = AsgiWebSocketPeer("/chat")
    await with_extension.run(_adapter(app, "/chat"))
    without_extension = AsgiWebSocketPeer("/chat", http_response=False)
    await without_extension.run(_adapter(app, "/chat"))

    assert with_extension.sent[0]["status"] == 403
    assert without_extension.sent == [{"type": "websocket.close", "code": 4001, "reason": ""}]


async def test_unexpected_exception_propagates() -> None:
    app = Vertebra()

    @app.websocket("/chat")
    async def chat(socket: WebSocket) -> None:
        msg = "boom"
        raise RuntimeError(msg)

    peer = AsgiWebSocketPeer("/chat")
    with pytest.raises(RuntimeError, match="boom"):
        await peer.run(_adapter(app, "/chat"))

    assert peer.sent == []


async def test_generator_dependency_spans_connection() -> None:
    events: list[str] = []

    async def session() -> AsyncGenerator[_Greeting]:
        events.append("setup")
        yield _Greeting("session")
        events.append("teardown")

    app = Vertebra()

    @app.websocket("/chat", dependencies={_Greeting: Provider(session, key=_Greeting, scope="request")})
    async def chat(socket: WebSocket, greeting: TypeDependency[_Greeting]) -> None:
        await socket.accept()
        async for text in socket.iter_text():
            events.append(f"{greeting.text}:{text}")
            await socket.send_text("ack")

    peer = AsgiWebSocketPeer("/chat")
    peer.push_text("one")
    task = asyncio.create_task(peer.run(_adapter(app, "/chat")))
    await peer.wait_for("websocket.send")

    assert events == ["setup", "session:one"]

    peer.disconnect()
    await task

    assert events == ["setup", "session:one", "teardown"]


async def test_non_connect_first_message_returns_without_sending() -> None:
    app = Vertebra()

    @app.websocket("/chat")
    async def chat(socket: WebSocket) -> None:
        await socket.accept()

    peer = AsgiWebSocketPeer("/chat")
    peer.inbound.get_nowait()
    peer.disconnect()
    await peer.run(_adapter(app, "/chat"))

    assert peer.sent == []
