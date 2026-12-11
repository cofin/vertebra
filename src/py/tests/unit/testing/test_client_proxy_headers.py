"""Tests for trusted proxy headers on requests the test clients send to mounted applications."""

from collections.abc import Callable, Iterable
from typing import Any

import msgspec
import pytest

from vertebra.framework._app import Vertebra
from vertebra.framework.middleware._config import ProxyHeadersConfig
from vertebra.testing import SyncTestClient

_TRUSTED_PEER = ("10.0.0.5", 40000)
_UNTRUSTED_PEER = ("203.0.113.9", 40000)
_FORWARDED = {
    "x-forwarded-for": "198.51.100.1, 10.0.0.2",
    "x-forwarded-host": "app.test, lb.internal",
    "x-forwarded-proto": "https, http",
}


def _fields(scheme: str, host: str | None, client: str, forwarded_host: str | None) -> bytes:
    return msgspec.json.encode(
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
            transport = await protocol.accept()
            await transport.send_str(body.decode())
            protocol.close(1000)
            return
        await protocol()
        protocol.response_bytes(200, [("content-type", "application/json")], body)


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
    ("peer", "expected"),
    [
        pytest.param(_TRUSTED_PEER, {"scheme": "wss", **_SEEN_FROM_TRUSTED}, id="trusted"),
        pytest.param(_UNTRUSTED_PEER, {"scheme": "ws", **_SEEN_FROM_UNTRUSTED}, id="untrusted"),
    ],
)
def test_mount_websocket_sees_the_forwarded_view(mount: str, peer: tuple[str, int], expected: dict[str, str]) -> None:
    with (
        SyncTestClient(_app(), base_url="http://internal:8000", client=peer) as client,
        client.websocket_connect(f"/{mount}/socket", headers=_FORWARDED) as socket,
    ):
        assert socket.receive_json() == expected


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
