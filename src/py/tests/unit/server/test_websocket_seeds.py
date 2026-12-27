"""Tests for injecting the WebSocket connection and connect-token authorization into handlers."""

import asyncio
import inspect
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from vertebra._vertebra import Request
from vertebra.di import DIRegistrationError, Provider, TypeDependency
from vertebra.framework.app import Vertebra
from vertebra.framework.routing.router import Route, handler_id
from vertebra.framework.routing.websocket import WEBSOCKET_AUTHORIZATION_STATE_KEY, WEBSOCKET_STATE_KEY, WebSocket
from vertebra.framework.security import Principal, SecurityContext, SecurityPlugin
from vertebra.framework.security.jwt import JWTAuthGuard
from vertebra.framework.security.plugin import _SECURITY_CONTEXT_STATE_KEY
from vertebra.framework.security.principal import AuthorizationSnapshot
from vertebra.framework.security.websocket import WebSocketConnectAuthorization
from vertebra.server.dispatch.handlers import compile_handler_spec
from vertebra.testing import SyncTestClient
from vertebra.typing import ImproperConfigurationError


class RoomService:
    def __init__(self, socket: WebSocket) -> None:
        self.socket = socket


def _make_rooms(socket: TypeDependency[WebSocket]) -> RoomService:
    return RoomService(socket)


async def _noop_receive() -> dict[str, Any]:
    return {"type": "websocket.disconnect", "code": 1000}


async def _noop_send(message: dict[str, Any]) -> None:
    return None


def _handshake(path: str = "/chat", route_path: str = "/chat") -> tuple[Request, WebSocket]:
    request = Request.from_parts("GET", path, handler_id=handler_id("WEBSOCKET", route_path))
    socket = WebSocket(
        {"type": "websocket", "subprotocols": []},
        _noop_receive,
        _noop_send,
        request=request,
        path_params={},
    )
    request.state[WEBSOCKET_STATE_KEY] = socket
    return request, socket


def _invoke(app: Vertebra, request: Request, route_path: str = "/chat") -> Any:
    spec = compile_handler_spec(app._websocket_handlers[handler_id("WEBSOCKET", route_path)])
    result = spec.invoker(request)
    if inspect.isawaitable(result):
        return asyncio.run(_await(result))
    return result


async def _await(awaitable: Any) -> Any:
    return await awaitable


def test_bare_websocket_parameter_is_injected() -> None:
    app = Vertebra()
    seen: list[WebSocket] = []

    @app.websocket("/chat")
    async def chat(socket: WebSocket) -> None:
        seen.append(socket)

    request, socket = _handshake()
    _invoke(app, request)

    assert seen == [socket]


def test_provider_can_depend_on_websocket() -> None:
    app = Vertebra()
    seen: list[RoomService] = []

    @app.websocket(
        "/chat",
        dependencies={RoomService: Provider(_make_rooms, key=RoomService, scope="request", sync_to_thread=False)},
    )
    async def chat(socket: WebSocket, rooms: TypeDependency[RoomService]) -> None:
        seen.append(rooms)

    request, socket = _handshake()
    _invoke(app, request)

    assert seen[0].socket is socket


def test_app_level_provider_can_depend_on_websocket() -> None:
    app = Vertebra(
        dependencies={RoomService: Provider(_make_rooms, key=RoomService, scope="request", sync_to_thread=False)}
    )
    seen: list[RoomService] = []

    @app.websocket("/chat")
    async def chat(socket: WebSocket, rooms: TypeDependency[RoomService]) -> None:
        seen.append(rooms)

    request, socket = _handshake()
    _invoke(app, request)

    assert seen[0].socket is socket


def test_provider_bare_websocket_parameter_is_rejected() -> None:
    def bad_rooms(socket: WebSocket) -> RoomService:
        return RoomService(socket)

    app = Vertebra()

    with pytest.raises(DIRegistrationError, match="socket"):

        @app.websocket(
            "/chat",
            dependencies={RoomService: Provider(bad_rooms, key=RoomService, scope="request", sync_to_thread=False)},
        )
        async def chat(socket: WebSocket, rooms: TypeDependency[RoomService]) -> None:
            return None


def _authorization() -> WebSocketConnectAuthorization:
    now = datetime.now(UTC)
    return WebSocketConnectAuthorization(
        token_id="tok",
        subject_id="user-1",
        security_epoch=0,
        route_name="/chat",
        origin=None,
        expires_at=now + timedelta(seconds=30),
    )


def test_connect_authorization_seed_optional_and_present() -> None:
    app = Vertebra()
    seen: list[WebSocketConnectAuthorization | None] = []

    @app.websocket("/chat")
    async def chat(socket: WebSocket, auth: WebSocketConnectAuthorization | None) -> None:
        seen.append(auth)

    request, _ = _handshake()
    _invoke(app, request)
    authorized, _ = _handshake()
    authorization = _authorization()
    authorized.state[WEBSOCKET_AUTHORIZATION_STATE_KEY] = authorization
    _invoke(app, authorized)

    assert seen == [None, authorization]


@pytest.mark.parametrize("annotation", [WebSocket, WebSocketConnectAuthorization])
def test_websocket_seed_on_http_route_raises_at_compile(annotation: type[Any]) -> None:
    async def handler(value: Any) -> None:
        return None

    handler.__annotations__["value"] = annotation
    app = Vertebra()
    app.register(Route(method="GET", path="/plain", handler=handler))

    with pytest.raises(DIRegistrationError, match="only on WebSocket routes"):
        compile_handler_spec(app._handlers[handler_id("GET", "/plain")])


def test_websocket_route_requires_request_scope() -> None:
    app = Vertebra(dependency_scopes=("app", "handler"))

    with pytest.raises(ImproperConfigurationError, match="'request' dependency scope"):

        @app.websocket("/chat")
        async def chat(socket: WebSocket) -> None:
            return None


def test_security_fallbacks_without_plugin() -> None:
    app = Vertebra()
    seen: list[tuple[SecurityContext, Principal[Any], AuthorizationSnapshot]] = []

    @app.websocket("/chat")
    async def chat(
        socket: WebSocket,
        context: SecurityContext,
        principal: Principal[Any],
        authorization: AuthorizationSnapshot,
    ) -> None:
        seen.append((context, principal, authorization))

    empty, _ = _handshake()
    _invoke(app, empty)
    cached_principal = Principal(subject="user-1", roles=frozenset({"member"}))
    snapshot = AuthorizationSnapshot(roles=frozenset({"member"}))
    cached = SecurityContext(principal=cached_principal, authorization=snapshot)
    tokened, _ = _handshake()
    tokened.state[_SECURITY_CONTEXT_STATE_KEY] = cached
    _invoke(app, tokened)

    anonymous_context, anonymous_principal, anonymous_authorization = seen[0]
    assert anonymous_context.principal is None
    assert not anonymous_principal.is_authenticated
    assert anonymous_authorization == AuthorizationSnapshot()
    assert seen[1] == (cached, cached_principal, snapshot)


def test_security_plugin_providers_are_kept() -> None:
    app = Vertebra(plugins=[SecurityPlugin(jwt_auth=JWTAuthGuard(secret="s" * 32))])
    seen: list[SecurityContext] = []

    @app.websocket("/chat")
    async def chat(socket: WebSocket, context: SecurityContext) -> None:
        seen.append(context)

    cached = SecurityContext(principal=Principal(subject="user-1"))
    request, _ = _handshake()
    request.state[_SECURITY_CONTEXT_STATE_KEY] = cached
    _invoke(app, request)

    assert seen == [cached]
    assert not app.dependency_registry.providers[SecurityContext].is_seed


def test_app_provider_on_websocket_registers_with_http_routes(caplog: pytest.LogCaptureFixture) -> None:
    app = Vertebra(
        dependencies={RoomService: Provider(_make_rooms, key=RoomService, scope="request", sync_to_thread=False)}
    )

    @app.get("/health")
    async def health() -> str:
        return "ok"

    @app.get("/rooms")
    async def rooms(service: TypeDependency[RoomService]) -> str:
        return "unreachable"

    with SyncTestClient(app, raise_server_exceptions=False) as client:
        assert client.get("/health").text == "ok"
        assert client.get("/rooms").status_code == 500

    assert "WebSocket is available only on WebSocket routes" in caplog.text
