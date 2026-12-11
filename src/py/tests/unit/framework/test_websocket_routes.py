"""Tests for registering WebSocket routes on Vertebra apps."""

from datetime import timedelta
from typing import Any, cast

import pytest

from vertebra._vertebra import Request
from vertebra.build.codegen._metadata import RouteCollector
from vertebra.framework._app import Vertebra
from vertebra.framework._exceptions import RouteNameCollisionError
from vertebra.framework._router import Controller, Route, Router, WebSocketRouteOptions, get, handler_id, websocket
from vertebra.framework._websocket import WebSocket
from vertebra.framework.security.plugin import SecurityPlugin
from vertebra.framework.security.websocket import MemoryWebSocketConnectTokenStore, WebSocketSecurityConfig
from vertebra.typing import ImproperConfigurationError

_ROOM_PATH = "/rooms/{room_id:int}"


def _room_app() -> Vertebra:
    app = Vertebra()

    @app.websocket(_ROOM_PATH, name="room")
    async def room(socket: WebSocket, room_id: int) -> None:
        await socket.accept()

    return app


def test_app_websocket_registers_outside_http_indexes() -> None:
    app = _room_app()
    ws_id = handler_id("WEBSOCKET", _ROOM_PATH)

    assert [(route.method, route.path) for route in app.websocket_routes] == [("WEBSOCKET", _ROOM_PATH)]
    assert ws_id not in app.handler_index
    assert ws_id not in app._handlers
    assert app.routes == ()


def test_legacy_route_constructor_lands_in_websocket_routes() -> None:
    def on_message(data: dict[str, Any]) -> dict[str, Any]:
        return data

    app = Vertebra()
    app.register(Route(method="WS", path="/legacy", handler=on_message))

    (route,) = app.websocket_routes
    assert (route.method, route.websocket) == ("WEBSOCKET", WebSocketRouteOptions())
    assert app.routes == ()


def test_router_controller_and_route_handlers_join_app() -> None:
    @websocket("/router-chat")
    async def router_chat(socket: WebSocket) -> None:
        return None

    @websocket("/direct")
    async def direct(socket: WebSocket) -> None:
        return None

    class ChatController(Controller):
        path = "/ctrl"

        @websocket("/chat")
        async def chat(self, socket: WebSocket) -> None:
            return None

    app = Vertebra(route_handlers=[Router("/api", route_handlers=[router_chat]), ChatController, direct])

    assert sorted(route.path for route in app.websocket_routes) == ["/api/router-chat", "/ctrl/chat", "/direct"]
    assert app.routes == ()


class _RecordingPlugin:
    def __init__(self) -> None:
        self.methods: list[tuple[str, str]] = []

    def receive_route(self, route: Route) -> None:
        self.methods.append((route.method, route.path))


def test_websocket_route_reaches_receive_route_plugins() -> None:
    plugin = _RecordingPlugin()
    app = Vertebra(plugins=[plugin])

    @app.websocket("/chat")
    async def chat(socket: WebSocket) -> None:
        return None

    late = _RecordingPlugin()
    app.register(late)

    assert plugin.methods == [("WEBSOCKET", "/chat")]
    assert late.methods == [("WEBSOCKET", "/chat")]


def test_security_plugin_stores_plan_for_websocket_route() -> None:
    plugin = SecurityPlugin()
    app = Vertebra(plugins=[plugin])

    @app.websocket(_ROOM_PATH)
    async def room(socket: WebSocket, room_id: int) -> None:
        return None

    request = Request.from_parts("GET", "/rooms/3", handler_id=handler_id("WEBSOCKET", _ROOM_PATH))

    assert plugin._plan_for_request(request) is not None


def test_duplicate_websocket_path_rejected() -> None:
    app = _room_app()

    with pytest.raises(ImproperConfigurationError, match="Duplicate WebSocket route path"):

        @app.websocket(_ROOM_PATH)
        async def again(socket: WebSocket, room_id: int) -> None:
            return None


def test_websocket_route_name_collides_with_http_name() -> None:
    app = Vertebra()

    @app.get("/status", name="status")
    async def status() -> str:
        return "ok"

    with pytest.raises(RouteNameCollisionError):

        @app.websocket("/status-feed", name="status")
        async def feed(socket: WebSocket) -> None:
            return None


def test_route_reverse_resolves_websocket_route() -> None:
    assert _room_app().route_reverse("room", room_id=3) == "/rooms/3"


def test_websocket_handler_wrapper_is_stored() -> None:
    app = _room_app()
    handlers = app.websocket_handlers
    wrapper = handlers[handler_id("WEBSOCKET", _ROOM_PATH)]

    assert cast("Any", wrapper).__vertebra_bound_route__.path == _ROOM_PATH
    with pytest.raises(TypeError):
        cast("Any", handlers)[1] = wrapper


def test_codegen_still_lists_websocket_routes() -> None:
    app = _room_app()

    @get("/health")
    async def health() -> str:
        return "ok"

    app.register(health)
    by_protocol = {meta.protocol: meta for meta in RouteCollector().collect(app)}

    assert by_protocol["websocket"].path == _ROOM_PATH
    assert by_protocol["http"].path == "/health"


def test_public_websocket_names_resolve() -> None:
    import vertebra
    import vertebra.framework

    assert (vertebra.WebSocket, vertebra.WebSocketRouteOptions, vertebra.websocket) == (
        WebSocket,
        WebSocketRouteOptions,
        websocket,
    )
    assert (
        vertebra.framework.WebSocket,
        vertebra.framework.WebSocketRouteOptions,
        vertebra.framework.websocket,
    ) == (WebSocket, WebSocketRouteOptions, websocket)


def test_security_plugin_app_index_holds_websocket_route() -> None:
    @websocket(_ROOM_PATH)
    async def room(socket: WebSocket, room_id: int) -> None:
        return None

    plugin = SecurityPlugin()
    app = Vertebra(route_handlers=[room], plugins=[plugin])
    (route,) = app.websocket_routes

    assert plugin._routes_by_app[id(app)][handler_id("WEBSOCKET", _ROOM_PATH)] is route


@pytest.mark.parametrize(
    ("config", "message"),
    [
        pytest.param(
            WebSocketSecurityConfig(
                allowed_origins=("https://a.test",),
                connect_token_store=MemoryWebSocketConnectTokenStore(),
                refresh_interval=timedelta(seconds=30),
            ),
            "refresh_interval",
            id="refresh-interval",
        ),
        pytest.param(
            WebSocketSecurityConfig(allowed_origins=("https://a.test",)), "connect_token_store", id="no-token-store"
        ),
    ],
)
def test_direct_servable_route_validates_ws_security(config: WebSocketSecurityConfig, message: str) -> None:
    async def chat(socket: WebSocket) -> None:
        await socket.accept()

    def declaration(data: dict[str, Any]) -> dict[str, Any]:
        return data

    app = Vertebra()
    app.add_route(
        Route(
            method="WEBSOCKET",
            path="/declared",
            handler=declaration,
            websocket=WebSocketRouteOptions(ws_security=config),
        )
    )

    with pytest.raises(ImproperConfigurationError, match=message):
        app.add_route(
            Route(method="WEBSOCKET", path="/chat", handler=chat, websocket=WebSocketRouteOptions(ws_security=config))
        )
