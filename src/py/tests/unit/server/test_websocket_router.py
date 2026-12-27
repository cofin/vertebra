"""Tests for matching request paths to native WebSocket routes."""

import asyncio
import inspect
from collections.abc import Mapping
from typing import Any

import pytest

from vertebra._vertebra import Request
from vertebra.di import Provider, TypeDependency
from vertebra.framework.app import Vertebra
from vertebra.framework.exceptions import PermissionDeniedException
from vertebra.framework.realtime.auth import LiveStateTicketMount, RealtimeSession, WebViewOriginPolicy
from vertebra.framework.routing.router import Route, handler_id
from vertebra.framework.routing.websocket import WEBSOCKET_STATE_KEY, WebSocket
from vertebra.framework.security import SecurityContext
from vertebra.server.dispatch.websocket import WebSocketRouter
from vertebra.typing import ImproperConfigurationError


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
