"""Tests for serving native WebSocket routes from a worker."""

import asyncio
import struct
import sys
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from typing import Any

import pytest

from vertebra.framework.app import Vertebra
from vertebra.framework.routing.router import Route
from vertebra.framework.routing.websocket import WebSocket
from vertebra.server import worker
from vertebra.server.loops import EventLoopPool
from vertebra.server.mounts.spec import _instantiate_mount_runners
from vertebra.server.protocols.asgi.ws_bridge import OP_OPEN, OUT_TEXT, AsgiWebSocketRequest
from vertebra.server.protocols.detect import detect_interface
from vertebra.server.worker import Worker, WorkerStartupError
from vertebra.typing import ImproperConfigurationError


async def _root_asgi(scope: dict[str, Any], receive: Any, send: Any) -> None:
    if scope["type"] != "websocket":
        return
    await receive()
    await send({"type": "websocket.accept"})
    await send({"type": "websocket.send", "text": f"mount:{scope['path']}"})
    await send({"type": "websocket.close", "code": 1000})


def _open_text(
    monkeypatch: pytest.MonkeyPatch,
    app: Vertebra,
    path: str,
    mounts: Sequence[tuple[str, Any, str]],
) -> list[str]:
    frames: list[bytes] = []
    monkeypatch.setattr(worker.runner, "submit_response_raw", lambda *_args: None)
    monkeypatch.setattr(
        worker.runner, "submit_stream_frame", lambda _req_id, _status, _flags, _hdrs, body: frames.append(bytes(body))
    )
    pool = EventLoopPool(size=1)
    try:
        registry = Worker(app, max_batches=1)._build_asgi_websocket_registry(
            _instantiate_mount_runners(mounts, pool), {}
        )
        raw_path = path.encode("latin-1")
        host = b"127.0.0.1"
        body = (
            struct.pack("<BQBHH", OP_OPEN, 1, 0, 8000, len(host)) + host + struct.pack("<I", len(raw_path)) + raw_path
        )

        async def connect() -> None:
            await registry.handle(
                AsgiWebSocketRequest(
                    request_id=7,
                    path=path,
                    raw_path=raw_path,
                    raw_query=b"",
                    headers=[(b"host", b"127.0.0.1:8000")],
                    http_version="1.1",
                    tls=False,
                    client=("127.0.0.1", 50000),
                    body=body,
                )
            )
            for _ in range(20):
                await asyncio.sleep(0)
            await registry.close_all()

        asyncio.run(connect())
    finally:
        pool.stop()
    texts: list[str] = []
    for frame in frames:
        if frame and frame[0] == OUT_TEXT:
            (length,) = struct.unpack_from("<I", frame, 2)
            texts.append(frame[6 : 6 + length].decode())
    return texts


def test_worker_serves_native_route_over_asgi_mount(monkeypatch: pytest.MonkeyPatch) -> None:
    app = Vertebra()

    @app.websocket("/ws")
    async def native(socket: WebSocket) -> None:
        await socket.accept()
        await socket.send_text(f"native:{socket.path}")

    assert _open_text(monkeypatch, app, "/ws", [("", _root_asgi, "asgi")]) == ["native:/ws"]
    assert _open_text(monkeypatch, app, "/other", [("", _root_asgi, "asgi")]) == ["mount:/other"]


def test_worker_without_native_routes_passes_no_router(monkeypatch: pytest.MonkeyPatch) -> None:
    def declared(message: dict[str, Any]) -> None:
        return None

    app = Vertebra(route_handlers=[Route(path="/ws", handler=declared, method="WEBSOCKET")])

    assert _open_text(monkeypatch, app, "/ws", [("", _root_asgi, "asgi")]) == ["mount:/ws"]


class _Unresolvable:
    pass


def test_router_conflict_fails_startup_and_unwinds_lifespan(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runner, "get_batch", lambda _timeout: [])
    events: list[str] = []

    async def lifespan_asgi(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "lifespan":
            return
        await receive()
        events.append("startup")
        await send({"type": "lifespan.startup.complete"})
        await receive()
        events.append("shutdown")
        await send({"type": "lifespan.shutdown.complete"})

    app = Vertebra()

    @app.websocket("/broken")
    async def broken(socket: WebSocket, missing: _Unresolvable) -> None:
        return None

    app.mount("/legacy", lifespan_asgi)

    with pytest.raises(WorkerStartupError) as exc_info:
        Worker(app, max_batches=1).run()

    assert (exc_info.value.prefix, exc_info.value.phase) == ("/", "websocket")
    assert events == ["startup", "shutdown"]


def test_nested_vertebra_mount_probe(monkeypatch: pytest.MonkeyPatch) -> None:
    api = Vertebra()

    @api.websocket("/chat")
    async def chat(socket: WebSocket) -> None:
        await socket.accept()
        await socket.send_text(f"{socket.scope['root_path']}|{socket.path}")

    root = Vertebra()
    root.mount("/api", api)
    mounts = [(prefix, target, detect_interface(target)) for prefix, target, _protocol in root.mounts]

    assert _open_text(monkeypatch, root, "/api/chat", mounts) == ["/api|/api/chat"]


async def _echo_asgi(scope: dict[str, Any], receive: Any, send: Any) -> None:
    if scope["type"] != "websocket":
        return
    await receive()
    await send({"type": "websocket.accept"})
    await send({"type": "websocket.send", "text": f"asgi:{scope['root_path']}|{scope['path']}"})
    await send({"type": "websocket.close", "code": 1000})


def _echo_routes(app: Vertebra, *paths: str) -> Vertebra:
    for path in paths:

        @app.websocket(path)
        async def echo(socket: WebSocket) -> None:
            await socket.accept()
            await socket.send_text(f"native:{socket.scope['root_path']}|{socket.path}")

    return app


def _connect(monkeypatch: pytest.MonkeyPatch, root: Vertebra, path: str) -> tuple[list[int], list[str]]:
    """Start a worker for ``root`` and open one WebSocket at ``path`` through its registry.

    Returns:
        Raw reply statuses and text messages.
    """
    statuses: list[int] = []
    frames: list[bytes] = []
    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runner, "submit_response_raw", lambda _req_id, status, _body: statuses.append(status))
    monkeypatch.setattr(
        worker.runner, "submit_stream_frame", lambda _req_id, _status, _flags, _hdrs, body: frames.append(bytes(body))
    )
    app_worker = Worker(root, max_batches=1)
    runtime = app_worker._setup_runtime()
    try:
        app_worker._start_runtime_mounts(runtime)
        registry = app_worker._ws_bridge
        assert registry is not None
        raw_path = path.encode("latin-1")
        host = b"127.0.0.1"
        body = (
            struct.pack("<BQBHH", OP_OPEN, 1, 0, 8000, len(host)) + host + struct.pack("<I", len(raw_path)) + raw_path
        )

        async def connect() -> None:
            await registry.handle(
                AsgiWebSocketRequest(
                    request_id=7,
                    path=path,
                    raw_path=raw_path,
                    raw_query=b"",
                    headers=[(b"host", b"127.0.0.1:8000")],
                    http_version="1.1",
                    tls=False,
                    client=("127.0.0.1", 50000),
                    body=body,
                )
            )
            for _ in range(20):
                await asyncio.sleep(0)
            await registry.close_all()

        asyncio.run(connect())
    finally:
        app_worker._shutdown_runtime(runtime)
    texts: list[str] = []
    for frame in frames:
        if frame and frame[0] == OUT_TEXT:
            (length,) = struct.unpack_from("<I", frame, 2)
            texts.append(frame[6 : 6 + length].decode())
    return statuses, texts


_LAZY_WS_MODULE = """
from vertebra.framework.app import Vertebra
from vertebra.framework.routing.websocket import WebSocket

lazy_app = Vertebra()


@lazy_app.websocket("/ws")
async def echo(socket: WebSocket) -> None:
    await socket.accept()
    await socket.send_text(f"native:{socket.scope['root_path']}|{socket.path}")
"""


@pytest.fixture
def lazy_ws_module(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """Provide the name of an importable module whose ``lazy_app`` has a native WebSocket route."""
    name = "lazy_ws_targets_mod"
    (tmp_path / f"{name}.py").write_text(_LAZY_WS_MODULE, encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    sys.modules.pop(name, None)
    yield name
    sys.modules.pop(name, None)


def _nested_asgi_tree() -> Vertebra:
    sub = Vertebra()
    sub.mount("/asgi", _echo_asgi)
    root = Vertebra()
    root.mount("/", _echo_asgi, protocol="asgi")
    root.mount("/sub", sub)
    return root


def _nested_native_tree() -> Vertebra:
    root = Vertebra()
    root.mount("/sub", _echo_routes(Vertebra(), "/ws"))
    return root


def _slash_child_of_prefix_tree() -> Vertebra:
    a_app = Vertebra()
    a_app.mount("/", _echo_asgi, protocol="asgi")
    root = Vertebra()
    root.mount("/a", a_app)
    return root


def _slash_child_of_root_mount_tree() -> Vertebra:
    sub = _echo_routes(Vertebra(), "/live")
    sub.mount("/", _echo_asgi, protocol="asgi")
    root = Vertebra()
    root.mount("/", sub)
    return root


def _reused_app_tree() -> Vertebra:
    sub = Vertebra()
    sub.mount("/ws-asgi", _echo_asgi)
    root = Vertebra()
    root.mount("/a", sub)
    root.mount("/b", sub)
    return root


@pytest.mark.parametrize(
    ("build", "path", "expected"),
    [
        (_nested_asgi_tree, "/sub/asgi/ws", ([], ["asgi:/sub/asgi|/ws"])),
        (_nested_asgi_tree, "/sub/other", ([404], [])),
        (_nested_native_tree, "/sub/ws", ([], ["native:/sub|/sub/ws"])),
        (_slash_child_of_prefix_tree, "/a/ws", ([], ["asgi:/a|/ws"])),
        (_slash_child_of_root_mount_tree, "/ws", ([], ["asgi:|/ws"])),
        (_slash_child_of_root_mount_tree, "/live", ([], ["native:|/live"])),
        (_reused_app_tree, "/a/ws-asgi", ([], ["asgi:/a/ws-asgi|/"])),
        (_reused_app_tree, "/b/ws-asgi", ([], ["asgi:/b/ws-asgi|/"])),
    ],
    ids=[
        "nested-asgi-child",
        "blocked-remainder",
        "nested-native-route",
        "slash-child-of-prefix",
        "slash-child-of-root-mount",
        "native-route-beside-root-child",
        "reused-app-first-path",
        "reused-app-second-path",
    ],
)
def test_worker_serves_websockets_of_nested_mounts(
    monkeypatch: pytest.MonkeyPatch,
    build: Callable[[], Vertebra],
    path: str,
    expected: tuple[list[int], list[str]],
) -> None:
    """Children of mounted apps serve WebSockets under their joined prefixes; the rest of a mounted prefix 404s."""
    assert _connect(monkeypatch, build(), path) == expected


def test_worker_serves_native_websocket_route_of_lazy_mount(
    monkeypatch: pytest.MonkeyPatch, lazy_ws_module: str
) -> None:
    root = Vertebra()
    root.mount("/lazy", f"{lazy_ws_module}:lazy_app")

    assert _connect(monkeypatch, root, "/lazy/ws") == ([], ["native:/lazy|/lazy/ws"])


def test_worker_serves_the_last_of_two_top_level_root_websocket_mounts(monkeypatch: pytest.MonkeyPatch) -> None:
    """Two top-level ``/`` mounts declared in code resolve like HTTP: the last one serves WebSockets."""
    root = Vertebra()
    root.mount("/", _root_asgi, protocol="asgi")
    root.mount("/", _echo_asgi, protocol="asgi")

    assert _connect(monkeypatch, root, "/ws") == ([], ["asgi:|/ws"])


def _root_child_beside_root_mount() -> Vertebra:
    sub = Vertebra()
    sub.mount("/", _root_asgi, protocol="asgi")
    root = Vertebra()
    root.mount("/", _echo_asgi, protocol="asgi")
    root.mount("/", sub)
    return root


def _two_root_children() -> Vertebra:
    first, second = Vertebra(), Vertebra()
    first.mount("/", _echo_asgi, protocol="asgi")
    second.mount("/", _root_asgi, protocol="asgi")
    root = Vertebra()
    root.mount("/", first)
    root.mount("/", second)
    return root


@pytest.mark.parametrize(
    "build",
    [_root_child_beside_root_mount, _two_root_children],
    ids=["child-beside-top-level", "two-children"],
)
def test_worker_rejects_a_nested_root_websocket_target_beside_another(
    monkeypatch: pytest.MonkeyPatch,
    build: Callable[[], Vertebra],
) -> None:
    """A ``/`` child of a mounted app clashing with another ``/`` target fails startup and names both."""
    with pytest.raises(WorkerStartupError) as exc_info:
        _connect(monkeypatch, build(), "/")

    assert (exc_info.value.prefix, exc_info.value.phase) == ("/", "websocket")
    cause = exc_info.value.__cause__
    assert isinstance(cause, ImproperConfigurationError)
    assert "_echo_asgi" in str(cause)
    assert "_root_asgi" in str(cause)


@pytest.mark.parametrize(
    ("target_kind", "inherit_ws"),
    [
        ("vertebra", True),
        ("nested_vertebra", True),
        ("asgi", True),
        ("nested_asgi", True),
        ("vertebra", False),
        ("asgi", False),
    ],
    ids=[
        "mounted-vertebra-inherited",
        "nested-vertebra-inherited",
        "mounted-asgi-inherited",
        "nested-asgi-inherited",
        "mounted-vertebra-opt-out",
        "mounted-asgi-opt-out",
    ],
)
def test_root_websocket_middleware_wraps_mounted_targets(
    monkeypatch: pytest.MonkeyPatch,
    target_kind: str,
    inherit_ws: bool,
) -> None:
    """Root and parent ``websocket_middleware`` wrap mounted WebSocket handlers and ASGI targets in order."""
    trace: list[str] = []

    def asgi_factory(label: str) -> Any:
        def _factory(next_app: Any) -> Any:
            async def _wrapped(scope: dict[str, Any], receive: Any, send: Any) -> None:
                trace.append(label)
                state = dict(scope.get("state") or {})
                state[f"seen_{label}"] = True
                await next_app({**scope, "state": state}, receive, send)

            return _wrapped

        return _factory

    async def handshake_mw(request: Any, call_next: Any) -> Any:
        trace.append("handshake")
        request.state["role"] = "member"
        return await call_next()

    sub = Vertebra(websocket_middleware=[asgi_factory("parent")])
    child = Vertebra(websocket_middleware=[asgi_factory("child")])

    @child.websocket("/ws")
    async def child_ws(socket: WebSocket) -> None:
        await socket.accept()
        await socket.send_text(
            f"ws:{socket.scope['state'].get('role')}:{socket.scope['state'].get('seen_root')}:{socket.scope['state'].get('seen_parent')}"
        )

    @sub.websocket("/ws")
    async def sub_ws(socket: WebSocket) -> None:
        await socket.accept()
        await socket.send_text(
            f"ws:{socket.scope['state'].get('role')}:{socket.scope['state'].get('seen_root')}:{socket.scope['state'].get('seen_parent')}"
        )

    async def leaf_asgi_ws(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "websocket":
            return
        await receive()
        await send({"type": "websocket.accept"})
        state = scope.get("state") or {}
        await send(
            {
                "type": "websocket.send",
                "text": f"asgi:{state.get('role')}:{state.get('seen_root')}:{state.get('seen_parent')}",
            }
        )
        await send({"type": "websocket.close", "code": 1000})

    root = Vertebra(websocket_middleware=[asgi_factory("root"), handshake_mw])
    if target_kind == "vertebra":
        root.mount("/sub", sub, inherit_websocket_middleware=inherit_ws)
        connect_path = "/sub/ws"
        expected_trace = ["root", "handshake", "parent"] if inherit_ws else ["parent"]
        expected_text = "ws:member:True:True" if inherit_ws else "ws:None:None:True"
    elif target_kind == "nested_vertebra":
        sub.mount("/child", child)
        root.mount("/sub", sub)
        connect_path = "/sub/child/ws"
        expected_trace = ["root", "handshake", "parent", "child"]
        expected_text = "ws:member:True:True"
    elif target_kind == "asgi":
        root.mount("/sub", leaf_asgi_ws, protocol="asgi", inherit_websocket_middleware=inherit_ws)
        connect_path = "/sub/ws"
        expected_trace = ["root", "handshake"] if inherit_ws else []
        expected_text = "asgi:member:True:None" if inherit_ws else "asgi:None:None:None"
    else:
        sub.mount("/child", leaf_asgi_ws, protocol="asgi")
        root.mount("/sub", sub)
        connect_path = "/sub/child/ws"
        expected_trace = ["root", "handshake", "parent"]
        expected_text = "asgi:member:True:True"

    statuses, texts = _connect(monkeypatch, root, connect_path)
    assert statuses == []
    assert texts == [expected_text]
    assert trace == expected_trace
