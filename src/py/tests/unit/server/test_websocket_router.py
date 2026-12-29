"""Tests for native WebSocket routing, ASGI adaptation, Origin policy, and DI seeds."""

import asyncio
import inspect
from collections.abc import AsyncGenerator, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from tests._support.http import AsgiWebSocketPeer
from vertebra._vertebra import Request
from vertebra.di import DIRegistrationError, Provider, TypeDependency
from vertebra.framework.app import Vertebra
from vertebra.framework.exceptions import (
    HTTPException,
    NotAuthorizedException,
    PermissionDeniedException,
    WebSocketException,
)
from vertebra.framework.middleware.config import ProxyHeadersConfig
from vertebra.framework.realtime.auth import LiveStateTicketMount, RealtimeSession, WebViewOriginPolicy
from vertebra.framework.routing.router import Route, handler_id
from vertebra.framework.routing.websocket import WEBSOCKET_AUTHORIZATION_STATE_KEY, WEBSOCKET_STATE_KEY, WebSocket
from vertebra.framework.security import Principal, SecurityContext, SecurityPlugin
from vertebra.framework.security.jwt import JWTAuthGuard
from vertebra.framework.security.plugin import _SECURITY_CONTEXT_STATE_KEY
from vertebra.framework.security.principal import AuthorizationSnapshot
from vertebra.framework.security.websocket import WebSocketConnectAuthorization
from vertebra.server.dispatch.handlers import compile_handler_spec
from vertebra.server.dispatch.websocket import WebSocketRouteApp, WebSocketRouter
from vertebra.testing import SyncTestClient
from vertebra.typing import ImproperConfigurationError

_TRUSTED_PEER = ("10.0.0.5", 40000)
_UNTRUSTED_PEER = ("203.0.113.9", 40000)


async def _disconnected() -> dict[str, Any]:
    return {"type": "websocket.disconnect", "code": 1000}


async def _discard(message: dict[str, Any]) -> None:
    return None


def test_from_app_compiles_servable_routes_only() -> None:
    app = Vertebra()

    def legacy(data: dict[str, Any]) -> dict[str, Any]:
        return data

    app.register(Route(method="WS", path="/legacy", handler=legacy))

    assert not WebSocketRouter.from_app(app)

    @app.websocket("/rooms/{room_id:int}")
    async def room(socket: WebSocket, room_id: int) -> None:
        return None

    router = WebSocketRouter.from_app(app)
    matched = router.match("/rooms/12")

    assert router
    assert router.match("/legacy") is None
    assert matched is not None
    assert (matched.raw_path_params, matched.path_params) == ({"room_id": "12"}, {"room_id": 12})
    assert matched.entry.spec.is_async
    assert (matched.entry.root_path, matched.path) == ("", "/rooms/12")


def test_static_segments_beat_params() -> None:
    app = Vertebra()

    @app.websocket("/rooms/{name}")
    async def named(socket: WebSocket, name: str) -> None:
        return None

    @app.websocket("/rooms/lobby")
    async def lobby(socket: WebSocket) -> None:
        return None

    router = WebSocketRouter.from_app(app)
    lobby_match = router.match("/rooms/lobby")
    named_match = router.match("/rooms/kitchen")

    assert lobby_match is not None
    assert lobby_match.entry.route.path == "/rooms/lobby"
    assert named_match is not None
    assert named_match.raw_path_params == {"name": "kitchen"}


@pytest.mark.parametrize("path", ["/rooms/abc", "/rooms", "/rooms/1/extra"])
def test_typed_param_mismatch_is_not_a_match(path: str) -> None:
    app = Vertebra()

    @app.websocket("/rooms/{room_id:int}")
    async def room(socket: WebSocket, room_id: int) -> None:
        return None

    assert WebSocketRouter.from_app(app).match(path) is None


def test_nested_vertebra_route_root_path() -> None:
    api = Vertebra()

    @api.websocket("/chat")
    async def chat(socket: WebSocket) -> None:
        return None

    root = Vertebra()
    root.mount("/api", api)
    matched = WebSocketRouter.from_app(root).match("/api/chat")

    assert matched is not None
    assert (matched.entry.root_path, matched.entry.full_path, matched.path) == ("/api", "/api/chat", "/chat")


async def _no_session(headers: Mapping[str, str]) -> RealtimeSession | None:
    return None


async def _no_room(context: SecurityContext, topic: str) -> None:
    return None


def test_ingress_live_state_prefix_conflict_raises() -> None:
    app = Vertebra()
    app.mount(
        "/live",
        LiveStateTicketMount(
            audience="project",
            origins=WebViewOriginPolicy(tauri=True),
            authenticate=_no_session,
            resolve_room=_no_room,
        ),
    )

    @app.websocket("/live/feed")
    async def feed(socket: WebSocket) -> None:
        return None

    with pytest.raises(ImproperConfigurationError, match="LiveState prefix '/live'"):
        WebSocketRouter.from_app(app)


def test_duplicate_full_path_across_apps_raises() -> None:
    api = Vertebra()

    @api.websocket("/chat")
    async def nested_chat(socket: WebSocket) -> None:
        return None

    root = Vertebra()

    @root.websocket("/api/chat")
    async def root_chat(socket: WebSocket) -> None:
        return None

    root.mount("/api", api)

    with pytest.raises(ImproperConfigurationError, match="more than one application"):
        WebSocketRouter.from_app(root)


class _Unresolvable:
    pass


def test_compile_error_raises_at_construction() -> None:
    app = Vertebra()

    @app.websocket("/broken")
    async def broken(socket: WebSocket, missing: _Unresolvable) -> None:
        return None

    with pytest.raises(ImproperConfigurationError, match="'/broken' failed to compile"):
        WebSocketRouter.from_app(app)


class _Greeting:
    def __init__(self, text: str) -> None:
        self.text = text


def _invoke(router: WebSocketRouter, path: str, route_path: str) -> Any:
    matched = router.match(path)
    assert matched is not None
    request = Request.from_parts("GET", path, handler_id=handler_id("WEBSOCKET", route_path))
    request.state[WEBSOCKET_STATE_KEY] = WebSocket(
        {"type": "websocket"},
        _disconnected,
        _discard,
        request=request,
        path_params=matched.path_params,
    )
    result = matched.entry.spec.invoker(request)
    if inspect.isawaitable(result):
        return asyncio.run(_drain(result))
    return result


async def _drain(awaitable: Any) -> Any:
    return await awaitable


def test_app_dependency_and_app_guard_reach_websocket_handler() -> None:
    blocked: list[bool] = [False]
    seen: list[str] = []

    def app_guard(request: Request) -> None:
        if blocked[0]:
            raise PermissionDeniedException("blocked")

    app = Vertebra(
        dependencies={
            _Greeting: Provider(lambda: _Greeting("hello"), key=_Greeting, scope="request", sync_to_thread=False)
        },
        guards=[app_guard],
    )

    @app.websocket("/greet")
    async def greet(socket: WebSocket, greeting: TypeDependency[_Greeting]) -> None:
        seen.append(greeting.text)

    router = WebSocketRouter.from_app(app)
    _invoke(router, "/greet", "/greet")
    blocked[0] = True
    with pytest.raises(PermissionDeniedException):
        _invoke(router, "/greet", "/greet")

    assert seen == ["hello"]


class RoomService:
    """Service that depends on the active WebSocket connection."""

    def __init__(self, socket: WebSocket) -> None:
        self.socket = socket


def _make_rooms(socket: TypeDependency[WebSocket]) -> RoomService:
    return RoomService(socket)


def _adapter(app: Vertebra, path: str) -> WebSocketRouteApp:
    matched = WebSocketRouter.from_app(app).match(path)
    assert matched is not None
    return WebSocketRouteApp(matched)


def _forbid(request: Request) -> None:
    raise HTTPException(status_code=403, detail="nope", headers={"X-Reason": "role"})


def _origin_app(*, allowed_origins: Sequence[str] | None = None, proxy: ProxyHeadersConfig | None = None) -> Vertebra:
    app = Vertebra(proxy_headers_config=proxy)

    @app.websocket("/chat", allowed_origins=allowed_origins)
    async def chat(socket: WebSocket) -> None:
        await socket.accept()

    return app


async def _connect_origin(
    app: Vertebra,
    headers: Sequence[tuple[str, str]],
    *,
    scheme: str = "ws",
    http_response: bool = True,
    client: tuple[str, int] = _UNTRUSTED_PEER,
) -> AsgiWebSocketPeer:
    peer = AsgiWebSocketPeer("/chat", headers=headers, scheme=scheme, http_response=http_response, client=client)
    await peer.run(_adapter(app, "/chat"))
    return peer


def _accepted(peer: AsgiWebSocketPeer) -> bool:
    return peer.types()[0] == "websocket.accept"


def _handshake(path: str = "/chat", route_path: str = "/chat") -> tuple[Request, WebSocket]:
    request = Request.from_parts("GET", path, handler_id=handler_id("WEBSOCKET", route_path))
    socket = WebSocket(
        {"type": "websocket", "subprotocols": []},
        _disconnected,
        _discard,
        request=request,
        path_params={},
    )
    request.state[WEBSOCKET_STATE_KEY] = socket
    return request, socket


def _invoke_seed(app: Vertebra, request: Request, route_path: str = "/chat") -> Any:
    spec = compile_handler_spec(app._websocket_handlers[handler_id("WEBSOCKET", route_path)])
    result = spec.invoker(request)
    if inspect.isawaitable(result):
        return asyncio.run(_drain(result))
    return result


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


async def test_handler_gets_socket_path_param_and_dependency() -> None:
    app = Vertebra(
        dependencies={
            _Greeting: Provider(lambda: _Greeting("hi"), key=_Greeting, scope="request", sync_to_thread=False)
        }
    )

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


@pytest.mark.parametrize(
    ("origin", "host", "scheme"),
    [
        ("https://app.test", "app.test", "ws"),
        ("http://app.test", "app.test:80", "ws"),
        ("https://app.test", "app.test:443", "wss"),
        ("http://app.test:8000", "app.test:8000", "ws"),
        ("https://APP.Test", "app.TEST", "wss"),
    ],
)
async def test_same_origin_default_ports(origin: str, host: str, scheme: str) -> None:
    peer = await _connect_origin(_origin_app(), [("origin", origin), ("host", host)], scheme=scheme)

    assert _accepted(peer)


@pytest.mark.parametrize(
    ("origin", "host"),
    [
        ("https://evil.test", "app.test"),
        ("http://app.test:8001", "app.test:8000"),
        ("null", "app.test"),
        ("not a url", "app.test"),
    ],
)
async def test_cross_origin_rejected(origin: str, host: str) -> None:
    headers = [("origin", origin), ("host", host)]
    with_extension = await _connect_origin(_origin_app(), headers)
    without_extension = await _connect_origin(_origin_app(), headers, http_response=False)

    assert with_extension.sent[0]["status"] == 403
    assert (b"cache-control", b"no-store") in with_extension.sent[0]["headers"]
    assert without_extension.sent == [{"type": "websocket.close", "code": 4403, "reason": ""}]


async def test_missing_origin_passes_and_duplicate_fails() -> None:
    missing = await _connect_origin(_origin_app(), [("host", "app.test")])
    duplicate = await _connect_origin(
        _origin_app(),
        [("origin", "https://app.test"), ("origin", "https://app.test"), ("host", "app.test")],
    )

    assert _accepted(missing)
    assert duplicate.sent[0]["status"] == 403


@pytest.mark.parametrize("client", [_TRUSTED_PEER, _UNTRUSTED_PEER])
async def test_resolved_host_and_scheme_decide_behind_proxies(client: tuple[str, int]) -> None:
    app = _origin_app(proxy=ProxyHeadersConfig(trusted_hosts=("*",)))
    resolved = [
        ("origin", "https://public.example.com"),
        ("host", "public.example.com"),
        ("x-forwarded-host", "public.example.com, lb.internal"),
        ("x-forwarded-proto", "https"),
    ]
    unresolved = [("origin", "https://app.test"), ("host", "internal:8000"), ("x-forwarded-host", "app.test")]

    accepted = await _connect_origin(app, resolved, scheme="wss", client=client)
    refused = await _connect_origin(app, unresolved, client=client)

    assert _accepted(accepted)
    assert refused.sent[0]["status"] == 403


async def test_allowed_origins_override() -> None:
    app = _origin_app(allowed_origins=["https://portal.test"])

    listed = await _connect_origin(app, [("origin", "https://portal.test"), ("host", "api.test")])
    same_host = await _connect_origin(app, [("origin", "https://api.test"), ("host", "api.test")])
    missing = await _connect_origin(app, [("host", "api.test")])

    assert _accepted(listed)
    assert same_host.sent[0]["status"] == 403
    assert _accepted(missing)


def test_bare_websocket_parameter_is_injected() -> None:
    app = Vertebra()
    seen: list[WebSocket] = []

    @app.websocket("/chat")
    async def chat(socket: WebSocket) -> None:
        seen.append(socket)

    request, socket = _handshake()
    _invoke_seed(app, request)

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
    _invoke_seed(app, request)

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
    _invoke_seed(app, request)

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


def test_connect_authorization_seed_optional_and_present() -> None:
    app = Vertebra()
    seen: list[WebSocketConnectAuthorization | None] = []

    @app.websocket("/chat")
    async def chat(socket: WebSocket, auth: WebSocketConnectAuthorization | None) -> None:
        seen.append(auth)

    request, _ = _handshake()
    _invoke_seed(app, request)
    authorized, _ = _handshake()
    authorization = _authorization()
    authorized.state[WEBSOCKET_AUTHORIZATION_STATE_KEY] = authorization
    _invoke_seed(app, authorized)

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
    _invoke_seed(app, empty)
    cached_principal = Principal(subject="user-1", roles=frozenset({"member"}))
    snapshot = AuthorizationSnapshot(roles=frozenset({"member"}))
    cached = SecurityContext(principal=cached_principal, authorization=snapshot)
    tokened, _ = _handshake()
    tokened.state[_SECURITY_CONTEXT_STATE_KEY] = cached
    _invoke_seed(app, tokened)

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
    _invoke_seed(app, request)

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
