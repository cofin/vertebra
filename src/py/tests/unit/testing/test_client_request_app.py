"""Tests for ``request.app`` in handlers, middleware, exception handlers, and WebSocket routes under the test clients."""

from collections.abc import Callable, Iterable
from typing import Any

import pytest

from vertebra import Vertebra, get
from vertebra._vertebra import Request, Response
from vertebra.framework.middleware import NextHandler
from vertebra.framework.middleware.config import ProxyHeadersConfig
from vertebra.framework.routing.websocket import WebSocket
from vertebra.testing import AsyncTestClient, SyncTestClient
from vertebra.utils.serializers import encode_json_bytes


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


_TRUSTED_PEER = ("10.0.0.5", 40000)
_UNTRUSTED_PEER = ("203.0.113.9", 40000)
_FORWARDED = {
    "x-forwarded-for": "198.51.100.1, 10.0.0.2",
    "x-forwarded-host": "app.test, lb.internal",
    "x-forwarded-proto": "https, http",
}


def _fields(scheme: str, host: str | None, client: str, forwarded_host: str | None) -> bytes:
    return encode_json_bytes(
        {"scheme": scheme, "host": host, "client_ip": client.rsplit(":", 1)[0], "forwarded_host": forwarded_host}
    )


async def _asgi_echo(scope: dict[str, Any], receive: Any, send: Any) -> None:
    if scope["type"] == "lifespan":
        while True:
            message = await receive()
            await send({"type": f"{message['type']}.complete"})
            if message["type"] == "lifespan.shutdown":
                return
    headers = {bytes(name).decode(): bytes(value).decode() for name, value in scope["headers"]}
    client = scope.get("client")
    body = _fields(
        scope["scheme"],
        headers.get("host"),
        f"{client[0]}:{client[1]}" if client else "",
        headers.get("x-forwarded-host"),
    )
    await receive()
    if scope["type"] == "websocket":
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.send", "text": body.decode()})
        await send({"type": "websocket.close", "code": 1000})
        return
    await send({"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"application/json")]})
    await send({"type": "http.response.body", "body": body})


class _RsgiEcho:
    async def __rsgi__(self, scope: Any, protocol: Any) -> None:
        body = _fields(scope.scheme, scope.headers.get("host"), scope.client, scope.headers.get("x-forwarded-host"))
        if scope.proto == "ws":
            _reader, writer = await protocol.accept()
            await writer.write_str(body.decode())
            writer.close(1000)
            return
        await protocol.read()
        protocol.write_bytes(200, [("content-type", "application/json")], body)


def _wsgi_echo(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
    start_response("200 OK", [("content-type", "application/json")])
    return [
        _fields(
            environ["wsgi.url_scheme"],
            environ.get("HTTP_HOST"),
            environ.get("REMOTE_ADDR", ""),
            environ.get("HTTP_X_FORWARDED_HOST"),
        )
    ]


def _app() -> Vertebra:
    app = Vertebra(proxy_headers_config=ProxyHeadersConfig(trusted_hosts=("10.0.0.0/8",)))
    app.mount("/asgi", _asgi_echo, protocol="asgi")
    app.mount("/rsgi", _RsgiEcho(), protocol="rsgi")
    app.mount("/wsgi", _wsgi_echo, protocol="wsgi")
    return app


_SEEN_FROM_TRUSTED = {"host": "app.test", "client_ip": "198.51.100.1", "forwarded_host": "app.test, lb.internal"}
_SEEN_FROM_UNTRUSTED = {"host": "internal:8000", "client_ip": "203.0.113.9", "forwarded_host": None}


@pytest.mark.parametrize("mount", ["asgi", "rsgi"])
@pytest.mark.parametrize(
    ("peer", "trusted", "expected"),
    [
        pytest.param(_TRUSTED_PEER, True, _SEEN_FROM_TRUSTED, id="trusted"),
        pytest.param(_UNTRUSTED_PEER, False, _SEEN_FROM_UNTRUSTED, id="untrusted"),
    ],
)
def test_mount_websocket_sees_the_forwarded_view(
    mount: str, peer: tuple[str, int], trusted: bool, expected: dict[str, str | None]
) -> None:
    scheme = ("http" if mount == "rsgi" else "ws") + ("s" if trusted else "")
    with (
        SyncTestClient(_app(), base_url="http://internal:8000", client=peer) as client,
        client.websocket_connect(f"/{mount}/socket", headers=_FORWARDED) as socket,
    ):
        assert socket.receive_json() == {"scheme": scheme, **expected}


@pytest.mark.parametrize("mount", ["asgi", "rsgi", "wsgi"])
@pytest.mark.parametrize(
    ("peer", "expected"),
    [
        pytest.param(_TRUSTED_PEER, {"scheme": "https", **_SEEN_FROM_TRUSTED}, id="trusted"),
        pytest.param(_UNTRUSTED_PEER, {"scheme": "http", **_SEEN_FROM_UNTRUSTED}, id="untrusted"),
    ],
)
def test_mount_http_request_sees_the_forwarded_view(
    mount: str, peer: tuple[str, int], expected: dict[str, str]
) -> None:
    with SyncTestClient(_app(), base_url="http://internal:8000", client=peer) as client:
        response = client.get(f"/{mount}/page", headers=_FORWARDED)

    assert response.json() == expected
