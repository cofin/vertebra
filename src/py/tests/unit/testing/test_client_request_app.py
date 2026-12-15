"""Tests for ``request.app`` in handlers, middleware, exception handlers, and WebSocket routes under the test clients."""

import pytest

from vertebra import NextHandler, Vertebra, get
from vertebra._vertebra import Request, Response
from vertebra.framework.routing.websocket import WebSocket
from vertebra.testing import AsyncTestClient, SyncTestClient


class _Boom(Exception):
    pass


def _build_apps() -> tuple[Vertebra, Vertebra]:
    """Return a root app and the app mounted under it at ``/sub``, both labelling ``request.app``."""
    apps: dict[str, Vertebra] = {}

    def label(request: Request) -> str:
        return next((name for name, app in apps.items() if request.app is app), repr(request.app))

    async def root_mark(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        response.append_header("x-root-mw-app", label(request))
        return response

    async def sub_mark(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        response.append_header("x-sub-mw-app", label(request))
        return response

    def on_boom(request: Request, exc: _Boom) -> Response:
        return Response(500, label(request).encode(), [("content-type", "text/plain")], request.request_id)

    @get("/which")
    def root_which(request: Request) -> str:
        return label(request)

    @get("/which")
    def sub_which(request: Request) -> str:
        return label(request)

    @get("/boom")
    def sub_boom() -> str:
        raise _Boom

    root = Vertebra(route_handlers=[root_which], middleware=[root_mark])
    sub = Vertebra(route_handlers=[sub_which, sub_boom], middleware=[sub_mark], exception_handlers={_Boom: on_boom})

    @root.websocket("/ws")
    async def root_ws(socket: WebSocket) -> None:
        await socket.accept()
        await socket.send_text(label(socket.request))

    @sub.websocket("/ws")
    async def sub_ws(socket: WebSocket) -> None:
        await socket.accept()
        await socket.send_text(label(socket.request))

    root.mount("/sub", sub)
    apps.update(root=root, sub=sub)
    return root, sub


def test_request_app_is_the_serving_app_under_sync_client() -> None:
    root, _ = _build_apps()
    with SyncTestClient(root) as client:
        root_res = client.get("/which")
        sub_res = client.get("/sub/which")
        boom_res = client.get("/sub/boom")
        with client.websocket_connect("/ws") as ws:
            root_ws = ws.receive_text()
        with client.websocket_connect("/sub/ws") as ws:
            sub_ws = ws.receive_text()

    assert (root_res.text, root_res.headers.get("x-root-mw-app")) == ("root", "root")
    assert sub_res.text == "sub"
    assert sub_res.headers.get("x-root-mw-app") == "root"
    assert sub_res.headers.get("x-sub-mw-app") == "sub"
    assert (boom_res.status_code, boom_res.text) == (500, "sub")
    assert (root_ws, sub_ws) == ("root", "sub")


@pytest.mark.anyio
async def test_request_app_is_the_serving_app_under_async_client() -> None:
    root, _ = _build_apps()
    async with AsyncTestClient(root) as client:
        root_res = await client.get("/which")
        sub_res = await client.get("/sub/which")
        async with client.websocket_connect("/sub/ws") as ws:
            sub_ws = await ws.receive_text()

    assert (root_res.text, root_res.headers.get("x-root-mw-app")) == ("root", "root")
    assert (sub_res.text, sub_res.headers.get("x-sub-mw-app")) == ("sub", "sub")
    assert sub_ws == "sub"
