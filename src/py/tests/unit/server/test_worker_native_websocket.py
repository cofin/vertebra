"""Tests for serving native WebSocket routes from a worker."""

import asyncio
import struct
from collections.abc import Sequence
from typing import Any

import pytest

from vertebra.framework._app import Vertebra
from vertebra.framework._router import Route
from vertebra.framework._websocket import WebSocket
from vertebra.server import worker
from vertebra.server._asgi._ws_bridge import OP_OPEN, OUT_TEXT, AsgiWebSocketRequest
from vertebra.server._loops import EventLoopPool
from vertebra.server._mounts import _instantiate_mount_runners
from vertebra.server._protocol import detect_interface
from vertebra.server.worker import Worker, WorkerStartupError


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
    monkeypatch.setattr(worker, "submit_response_raw", lambda *_args: None)
    monkeypatch.setattr(
        worker, "submit_stream_frame", lambda _req_id, _status, _flags, _hdrs, body: frames.append(bytes(body))
    )
    pool = EventLoopPool(size=1)
    try:
        registry = Worker(app, max_batches=1)._build_asgi_websocket_registry(_instantiate_mount_runners(mounts, pool))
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
    monkeypatch.setattr(worker, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker, "get_batch", lambda _timeout: [])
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
