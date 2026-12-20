"""Tests for opening native WebSocket routes through the test clients."""

import sys
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from vertebra.framework.app import Vertebra
from vertebra.framework.di import Provider, TypeDependency
from vertebra.framework.exceptions import PermissionDeniedException, WebSocketDisconnect
from vertebra.framework.middleware.config import ProxyHeadersConfig
from vertebra.framework.routing.websocket import WebSocket
from vertebra.testing import AsyncTestClient, SyncTestClient, WebSocketDenialError
from vertebra.typing import ImproperConfigurationError


class Greeter:
    def greet(self, name: str) -> str:
        return f"hello {name}"


class StubGreeter(Greeter):
    def greet(self, name: str) -> str:
        return f"stub {name}"


def _room_app(greeter: type[Greeter] = Greeter) -> Vertebra:
    app = Vertebra(dependencies={Greeter: Provider(greeter, scope="app")})

    @app.websocket("/rooms/{room_id:int}")
    async def room(socket: WebSocket, room_id: int, greeter: TypeDependency[Greeter]) -> None:
        await socket.accept()
        message = await socket.receive_json()
        await socket.send_json({"room_id": room_id, "greeting": greeter.greet(message["name"])})

    return app


def test_websocket_routes_echo_with_path_param_and_di() -> None:
    with SyncTestClient(_room_app()) as client, client.websocket_connect("/rooms/7") as ws:
        ws.send_json({"name": "ada"})
        assert ws.receive_json() == {"room_id": 7, "greeting": "hello ada"}


async def test_async_websocket_routes_echo() -> None:
    async with AsyncTestClient(_room_app()) as client, client.websocket_connect("/rooms/9") as ws:
        await ws.send_json({"name": "grace"})
        assert await ws.receive_json() == {"room_id": 9, "greeting": "hello grace"}


def test_native_route_beats_asgi_mount_at_same_path() -> None:
    async def mounted(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            return
        if scope["type"] == "http":
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"mounted http"})
            return
        await receive()
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.send", "text": "mounted"})

    app = Vertebra()

    @app.websocket("/live/ws")
    async def native(socket: WebSocket) -> None:
        await socket.accept()
        await socket.send_text("native")

    app.mount("/live", mounted, protocol="asgi")

    with SyncTestClient(app) as client:
        with client.websocket_connect("/live/ws") as ws:
            assert ws.receive_text() == "native"
        with client.websocket_connect("/live/other") as ws:
            assert ws.receive_text() == "mounted"
        assert client.get("/live/ws").text == "mounted http"


def test_nested_vertebra_native_route() -> None:
    api = Vertebra()

    @api.websocket("/chat")
    async def chat(socket: WebSocket) -> None:
        await socket.accept()
        await socket.send_json({"root_path": socket.scope["root_path"], "path": socket.scope["path"]})

    root = Vertebra()
    root.mount("/api", api)

    with SyncTestClient(root) as client, client.websocket_connect("/api/chat") as ws:
        assert ws.receive_json() == {"root_path": "/api", "path": "/chat"}


def _deny() -> bool:
    msg = "members only"
    raise PermissionDeniedException(msg)


def test_guard_denial_http_and_close_code() -> None:
    app = Vertebra()

    @app.websocket("/private", guards=[_deny])
    async def private(socket: WebSocket) -> None:
        await socket.accept()

    with SyncTestClient(app) as client:
        with pytest.raises(WebSocketDenialError) as denial, client.websocket_connect("/private"):
            pass
        with pytest.raises(WebSocketDisconnect) as closed, client.websocket_connect("/private", extensions={}):
            pass

    assert denial.value.status_code == 403
    assert closed.value.code == 4403


def _boom_app(stage: str) -> Vertebra:
    app = Vertebra()

    @app.websocket("/boom")
    async def boom(socket: WebSocket) -> None:
        if stage == "post_accept":
            await socket.accept()
            await socket.receive_text()
        msg = "native boom"
        raise RuntimeError(msg)

    return app


@pytest.mark.parametrize("stage", ["pre_accept", "post_accept"])
def test_handler_exception_with_and_without_raise_server_exceptions(stage: str) -> None:
    raising = SyncTestClient(_boom_app(stage), raise_server_exceptions=True)
    with raising, pytest.raises(RuntimeError, match="native boom"), raising.websocket_connect("/boom") as ws:
        ws.send_text("go")
        ws.receive_text()

    quiet = SyncTestClient(_boom_app(stage))
    with quiet, pytest.raises(WebSocketDisconnect) as closed, quiet.websocket_connect("/boom") as ws:
        ws.send_text("go")
        ws.receive_text()
    without_extension = SyncTestClient(_boom_app(stage))
    with (
        without_extension,
        pytest.raises(WebSocketDisconnect) as plain,
        without_extension.websocket_connect("/boom", extensions={}) as ws,
    ):
        ws.send_text("go")
        ws.receive_text()

    assert closed.value.code == 1011
    assert plain.value.code == 1011
    assert not isinstance(plain.value, WebSocketDenialError)
    if stage == "pre_accept":
        assert isinstance(closed.value, WebSocketDenialError)
        assert closed.value.status_code == 500
    else:
        assert not isinstance(closed.value, WebSocketDenialError)


class _Unresolvable:
    pass


def test_router_conflict_raises_at_entry() -> None:
    shutdowns: list[str] = []
    app = Vertebra()

    @app.websocket("/broken")
    async def broken(socket: WebSocket, missing: _Unresolvable) -> None:
        return None

    @app.on_shutdown
    def stop() -> None:
        shutdowns.append("app")

    with pytest.raises(ImproperConfigurationError, match="'/broken' failed to compile"), SyncTestClient(app):
        pass

    assert shutdowns == ["app"]


def test_dependency_override_applies_to_websocket_route() -> None:
    with SyncTestClient(_room_app(StubGreeter)) as client, client.websocket_connect("/rooms/1") as ws:
        ws.send_json({"name": "lin"})
        assert ws.receive_json() == {"room_id": 1, "greeting": "stub lin"}


@pytest.mark.parametrize(("mount_prefix", "path"), [(None, "/late"), ("/api", "/api/late")])
def test_route_added_after_entry_is_served(mount_prefix: str | None, path: str) -> None:
    app = Vertebra()
    target = app if mount_prefix is None else Vertebra()

    with SyncTestClient(app) as client:

        @target.websocket("/late")
        async def late(socket: WebSocket) -> None:
            await socket.accept()
            await socket.send_text("late")

        if mount_prefix is not None:
            app.mount(mount_prefix, target)
        with client.websocket_connect(path) as ws:
            assert ws.receive_text() == "late"


def _origin_app(proxy: ProxyHeadersConfig | None) -> Vertebra:
    app = Vertebra(proxy_headers_config=proxy)

    @app.websocket("/chat")
    async def chat(socket: WebSocket) -> None:
        await socket.accept()
        await socket.send_text("ok")

    return app


@pytest.mark.parametrize(
    ("trusted_hosts", "forwarded_host", "accepted"),
    [
        pytest.param(("10.0.0.0/8",), "app.test, lb.internal", True, id="host-at-the-hop-past-trusted-proxies"),
        pytest.param(("10.0.0.0/8",), "lb.internal, app.test", False, id="hop-selection-is-positional"),
        pytest.param(("192.0.2.0/24",), "app.test, lb.internal", False, id="untrusted-peer"),
    ],
)
def test_client_applies_trusted_proxy_headers_like_the_ingress(
    trusted_hosts: tuple[str, ...], forwarded_host: str, accepted: bool
) -> None:
    app = _origin_app(ProxyHeadersConfig(trusted_hosts=trusted_hosts))
    headers = {
        "origin": "https://app.test",
        "x-forwarded-for": "198.51.100.1, 10.0.0.2",
        "x-forwarded-host": forwarded_host,
        "x-forwarded-proto": "http, https",
    }
    with SyncTestClient(app, base_url="http://internal:8000", client=("10.0.0.5", 40000)) as client:
        if accepted:
            with client.websocket_connect("/chat", headers=headers) as socket:
                assert socket.receive_text() == "ok"
        else:
            with pytest.raises(WebSocketDenialError) as denied, client.websocket_connect("/chat", headers=headers):
                pass
            assert denied.value.status_code == 403


_LAZY_MODULE_SOURCE = """
from vertebra.framework.app import Vertebra
from vertebra.framework.routing.websocket import WebSocket


def make_app() -> Vertebra:
    app = Vertebra()

    @app.websocket("/ws")
    async def echo(socket: WebSocket) -> None:
        await socket.accept()
        await socket.send_json({"root_path": socket.scope["root_path"], "path": socket.scope["path"]})

    return app
"""


def _echo_app() -> Vertebra:
    app = Vertebra()

    @app.websocket("/ws")
    async def echo(socket: WebSocket) -> None:
        await socket.accept()
        await socket.send_json({"root_path": socket.scope["root_path"], "path": socket.scope["path"]})

    return app


@pytest.fixture
def lazy_spec(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    name = f"lazy_ws_{uuid.uuid4().hex}"
    (tmp_path / f"{name}.py").write_text(_LAZY_MODULE_SOURCE, encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    yield f"{name}:make_app()"
    sys.modules.pop(name, None)


def _lazy_mount(spec: str) -> Vertebra:
    root = Vertebra()
    root.mount("/lazy", spec)
    return root


def _lazy_under_live(spec: str) -> Vertebra:
    sub = Vertebra()
    sub.mount("/lazy", spec)
    root = Vertebra()
    root.mount("/sub", sub)
    return root


def _lazy_at_root(spec: str) -> Vertebra:
    root = Vertebra()
    root.mount("/", spec)
    return root


def _lazy_root_under_a(spec: str) -> Vertebra:
    child = Vertebra()
    child.mount("/", spec)
    root = Vertebra()
    root.mount("/a", child)
    return root


def _live_only(spec: str) -> Vertebra:
    root = Vertebra()
    root.mount("/live", _echo_app())
    return root


@pytest.mark.parametrize(
    ("build", "path", "root_path"),
    [
        pytest.param(_lazy_mount, "/lazy/ws", "/lazy", id="lazy-mount"),
        pytest.param(_lazy_under_live, "/sub/lazy/ws", "/sub/lazy", id="lazy-under-live"),
        pytest.param(_lazy_at_root, "/ws", "", id="lazy-at-root"),
        pytest.param(_lazy_root_under_a, "/a/ws", "/a", id="root-mount-under-a"),
        pytest.param(_live_only, "/live/ws", "/live", id="live-only"),
    ],
)
def test_native_routes_on_lazy_mounts_are_served(
    lazy_spec: str, build: Callable[[str], Vertebra], path: str, root_path: str
) -> None:
    with SyncTestClient(build(lazy_spec)) as client, client.websocket_connect(path) as ws:
        assert ws.receive_json() == {"root_path": root_path, "path": "/ws"}


def test_lazy_route_conflicting_with_live_route_raises(lazy_spec: str) -> None:
    root = _lazy_mount(lazy_spec)

    @root.websocket("/lazy/ws")
    async def live(socket: WebSocket) -> None:
        await socket.accept()

    with (
        pytest.raises(ImproperConfigurationError, match="'/lazy/ws' is registered by more than one application"),
        SyncTestClient(root),
    ):
        pass


@pytest.mark.parametrize(
    ("request_path", "expected_room", "expected_raw_path"),
    [
        pytest.param("/ws/rooms/99", 99, "/ws/rooms/99", id="direct-room"),
        pytest.param("/ws//rooms/99/", 99, "/ws//rooms/99/", id="normalized-room"),
    ],
)
def test_websocket_route_lookup_via_pyo3_router(
    request_path: str,
    expected_room: int,
    expected_raw_path: str,
) -> None:
    """Verify native WebSocket routes resolve via PyO3 ``Router`` with normalized ``path`` and raw ``raw_path``."""
    app = Vertebra()

    @app.websocket("/ws/rooms/{room_id:int}")
    async def room(socket: WebSocket, room_id: int) -> None:
        await socket.accept()
        await socket.send_json(
            {
                "room_id": room_id,
                "path": socket.scope["path"],
                "raw_path": socket.scope["raw_path"].decode("latin-1"),
            }
        )

    with SyncTestClient(app) as client:
        with client.websocket_connect(request_path) as ws:
            assert ws.receive_json() == {
                "room_id": expected_room,
                "path": "/ws/rooms/99",
                "raw_path": expected_raw_path,
            }
        with pytest.raises(WebSocketDenialError) as denied, client.websocket_connect("/ws/rooms/not-int"):
            pass
        assert denied.value.status_code == 404


@pytest.mark.parametrize(
    ("request_path", "expected_scope"),
    [
        pytest.param(
            "/tenants/42/events",
            {"root_path": "/tenants/42", "path": "/events", "path_params": {"tenant_id": "42"}},
            id="param-asgi-ws-mount",
        ),
        pytest.param(
            "/tenants/abc/events",
            None,
            id="param-asgi-ws-mount-non-int-404",
        ),
    ],
)
def test_parameterized_websocket_mount_resolution(
    request_path: str,
    expected_scope: dict[str, Any] | None,
) -> None:
    """Verify parameterized ASGI WebSocket mounts forward concrete ``root_path`` and ``scope['path_params']``."""

    async def ws_mount(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            return
        await receive()
        await send({"type": "websocket.accept"})
        await send(
            {
                "type": "websocket.send",
                "text": (
                    f'{{"root_path":"{scope["root_path"]}",'
                    f'"path":"{scope["path"]}",'
                    f'"path_params":{{"tenant_id":"{scope["path_params"]["tenant_id"]}"}}}}'
                ),
            }
        )

    app = Vertebra()
    app.mount("/tenants/{tenant_id:int}", ws_mount, protocol="asgi")

    with SyncTestClient(app) as client:
        if expected_scope is None:
            with pytest.raises(WebSocketDenialError) as denied, client.websocket_connect(request_path):
                pass
            assert denied.value.status_code == 404
        else:
            with client.websocket_connect(request_path) as ws:
                assert ws.receive_json() == expected_scope


def test_websocket_router_and_mount_routers_cached_across_handshakes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify WebSocket and mount PyO3 ``Router`` and ``ProxyHeadersMiddleware`` are cached across handshakes."""
    import vertebra.testing._common as common_mod
    import vertebra.testing._mounts as mounts_mod
    import vertebra.testing._websocket as ws_mod
    from vertebra._vertebra import Router
    from vertebra.framework.middleware.builtin import ProxyHeadersMiddleware
    from vertebra.framework.middleware.config import ProxyHeadersConfig

    async def leaf_asgi_ws(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            return
        await receive()
        await send({"type": "websocket.accept"})
        await send(
            {
                "type": "websocket.send",
                "text": (
                    f'{{"root_path":"{scope["root_path"]}",'
                    f'"path":"{scope["path"]}",'
                    f'"tenant":"{scope["path_params"]["tenant_id"]}",'
                    f'"channel":"{scope["path_params"]["channel"]}"}}'
                ),
            }
        )

    nested_app = Vertebra()

    @nested_app.websocket("/rooms/{room_id:int}")
    async def room_ws(socket: WebSocket, room_id: int) -> None:
        await socket.accept()
        await socket.send_json(
            {
                "root_path": socket.scope["root_path"],
                "path": socket.scope["path"],
                "room_id": room_id,
                "tenant_id": socket.scope["path_params"]["tenant_id"],
            }
        )

    nested_app.mount("/live/{channel}", leaf_asgi_ws, protocol="asgi")

    root_app = Vertebra(proxy_headers_config=ProxyHeadersConfig(trusted_hosts=("127.0.0.1",)))
    root_app.mount("/tenants/{tenant_id:int}", nested_app)

    router_allocations = 0
    orig_router = Router

    def _counting_router() -> Any:
        nonlocal router_allocations
        router_allocations += 1
        return orig_router()

    proxy_mw_allocations = 0

    def _counting_proxy_mw(config: Any) -> ProxyHeadersMiddleware:
        nonlocal proxy_mw_allocations
        proxy_mw_allocations += 1
        return ProxyHeadersMiddleware(config)

    with SyncTestClient(root_app) as client:
        monkeypatch.setattr(ws_mod, "Router", _counting_router)
        monkeypatch.setattr(mounts_mod, "Router", _counting_router)
        monkeypatch.setattr(common_mod, "ProxyHeadersMiddleware", _counting_proxy_mw)

        for idx in range(1, 11):
            with client.websocket_connect(f"/tenants/{idx}/rooms/{idx * 10}") as ws:
                assert ws.receive_json() == {
                    "root_path": f"/tenants/{idx}",
                    "path": f"/rooms/{idx * 10}",
                    "room_id": idx * 10,
                    "tenant_id": str(idx),
                }
            with client.websocket_connect(f"/tenants/{idx}/live/ch-{idx}/stream") as ws:
                assert ws.receive_json() == {
                    "root_path": f"/tenants/{idx}/live/ch-{idx}",
                    "path": "/stream",
                    "tenant": str(idx),
                    "channel": f"ch-{idx}",
                }

        assert router_allocations == 0
        assert proxy_mw_allocations == 1


def test_dynamic_websocket_route_registration_invalidates_cached_routers() -> None:
    """Verify registering a new WebSocket route after initial handshakes invalidates cached WS routers."""
    app = Vertebra()

    @app.websocket("/first")
    async def first_ws(socket: WebSocket) -> None:
        await socket.accept()
        await socket.send_text("first")

    with SyncTestClient(app) as client:
        with client.websocket_connect("/first") as ws:
            assert ws.receive_text() == "first"

        @app.websocket("/second")
        async def second_ws(socket: WebSocket) -> None:
            await socket.accept()
            await socket.send_text("second")

        with client.websocket_connect("/second") as ws:
            assert ws.receive_text() == "second"
