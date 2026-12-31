"""Tests for the WebSocket route model, decorator, and servable-handler rule."""

import functools
from datetime import timedelta
from typing import Any, cast

import msgspec
import pytest
from starlette.websockets import WebSocket as StarletteWebSocket

from vertebra.framework.routing.router import (
    Controller,
    Route,
    Router,
    WebSocketRouteOptions,
    get,
    is_servable_websocket_handler,
    websocket,
)
from vertebra.framework.routing.websocket import WebSocket
from vertebra.framework.security.websocket import MemoryWebSocketConnectTokenStore, WebSocketSecurityConfig
from vertebra.typing import ImproperConfigurationError


class ChatMessage(msgspec.Struct):
    text: str


class ChatReply(msgspec.Struct):
    text: str
    room_id: int


async def chat(socket: WebSocket, room_id: int) -> None:
    await socket.accept()


def _guard(*_: Any) -> None:
    return None


def _outer_guard(*_: Any) -> None:
    return None


@pytest.mark.parametrize("method", ["ws", "WS", "WebSocket", "WEBSOCKET"])
def test_ws_method_normalizes_and_gets_default_options(method: str) -> None:
    route = Route(method=method, path="/chat", handler=chat)

    assert route.method == "WEBSOCKET"
    assert route.websocket == WebSocketRouteOptions()


def test_options_on_http_method_raise() -> None:
    with pytest.raises(ValueError, match="WebSocket options"):
        Route(method="GET", path="/chat", handler=chat, websocket=WebSocketRouteOptions())


def test_module_websocket_decorator_builds_route() -> None:
    async def room(socket: WebSocket, room_id: int) -> None:
        return None

    decorated = websocket(
        "/rooms/{room_id:int}",
        name="room",
        subprotocols=("chat.v1",),
        allowed_origins=["https://app.test"],
        receives=ChatMessage,
        sends=ChatReply,
        guards=[_guard],
        tags=("chat",),
    )(room)
    (route,) = cast("Any", decorated).__vertebra_routes__

    assert decorated is room
    assert (route.method, route.path, route.name, route.guards, route.tags) == (
        "WEBSOCKET",
        "/rooms/{room_id:int}",
        "room",
        (_guard,),
        ("chat",),
    )
    assert route.websocket == WebSocketRouteOptions(
        subprotocols=("chat.v1",),
        allowed_origins=("https://app.test",),
        receives=ChatMessage,
        sends=ChatReply,
    )


def _sync_handler(socket: WebSocket) -> None:
    return None


async def _no_socket(room_id: int) -> None:
    return None


@pytest.mark.parametrize("handler", [_sync_handler, _no_socket])
def test_decorator_rejects_unservable_handlers(handler: Any) -> None:
    with pytest.raises(TypeError, match="annotated as WebSocket"):
        websocket("/chat")(handler)


_STORE = MemoryWebSocketConnectTokenStore()


async def _refresh(*_: Any) -> None:
    return None


@pytest.mark.parametrize(
    ("path", "security", "error", "match"),
    [
        ("/__vertebra/ws/chat", None, ValueError, "reserved"),
        (
            "/chat",
            WebSocketSecurityConfig(connect_token_store=_STORE, refresh_interval=timedelta(seconds=5)),
            ImproperConfigurationError,
            "refresh_interval",
        ),
        (
            "/chat",
            WebSocketSecurityConfig(connect_token_store=_STORE, snapshot_refresher=_refresh),
            ImproperConfigurationError,
            "snapshot_refresher",
        ),
        ("/chat", WebSocketSecurityConfig(), ImproperConfigurationError, "connect_token_store"),
    ],
)
def test_option_validation_rejections(
    path: str,
    security: WebSocketSecurityConfig | None,
    error: type[Exception],
    match: str,
) -> None:
    async def handler(socket: WebSocket) -> None:
        return None

    with pytest.raises(error, match=match):
        websocket(path, ws_security=security)(handler)


def test_direct_route_keeps_sync_declaration() -> None:
    def on_message(data: ChatMessage) -> ChatReply:
        return ChatReply(text=data.text, room_id=1)

    route = Route(method="WS", path="/legacy", handler=on_message)

    assert route.method == "WEBSOCKET"
    assert not is_servable_websocket_handler(route.handler)
    with pytest.raises(ValueError, match="reserved"):
        Route(method="WS", path="/__vertebra/ws/legacy", handler=on_message)


class _Service:
    async def handle(self, socket: WebSocket, room_id: int) -> None:
        return None


async def _optional_socket(socket: WebSocket | None = None) -> None:
    return None


async def _partial_target(prefix: str, socket: WebSocket) -> None:
    return None


async def _starlette_handler(socket: StarletteWebSocket) -> None:
    return None


@pytest.mark.parametrize(
    ("handler", "expected"),
    [
        (chat, True),
        (_optional_socket, True),
        (functools.partial(_partial_target, "x"), True),
        (_Service().handle, True),
        (_starlette_handler, False),
        (_sync_handler, False),
    ],
)
def test_servable_handler_detection(handler: Any, expected: bool) -> None:
    assert is_servable_websocket_handler(handler) is expected


def test_router_and_controller_carry_websocket_routes() -> None:
    @websocket("/chat", guards=[_guard], subprotocols=("chat.v1",))
    async def router_chat(socket: WebSocket) -> None:
        return None

    @get("/status")
    async def status() -> str:
        return "ok"

    class ChatController(Controller):
        path = "/ctrl"
        guards = (_outer_guard,)

        @websocket("/{room_id:int}")
        async def room(self, socket: WebSocket, room_id: int) -> None:
            return None

    router = Router("/api", route_handlers=[router_chat, status, ChatController], guards=[_outer_guard])
    by_path = {route.path: route for route in router.routes}

    assert by_path["/api/chat"].method == "WEBSOCKET"
    assert by_path["/api/chat"].guards == (_outer_guard, _guard)
    assert by_path["/api/chat"].websocket == WebSocketRouteOptions(subprotocols=("chat.v1",))
    assert by_path["/api/ctrl/{room_id:int}"].guards == (_outer_guard, _outer_guard)
    assert by_path["/api/ctrl/{room_id:int}"].websocket == WebSocketRouteOptions()
    assert by_path["/api/status"].websocket is None
