"""Tests for the Origin policy of native WebSocket routes."""

from collections.abc import Sequence

import pytest

from tests.unit.server._server_doubles import AsgiWebSocketPeer
from vertebra.framework._app import Vertebra
from vertebra.framework._websocket import WebSocket
from vertebra.framework.middleware._config import ProxyHeadersConfig
from vertebra.server._native_websocket import NativeWebSocketApp, NativeWebSocketRouter

pytestmark = pytest.mark.anyio

_TRUSTED_PEER = ("10.0.0.5", 40000)
_UNTRUSTED_PEER = ("203.0.113.9", 40000)


def _app(*, allowed_origins: Sequence[str] | None = None, proxy: ProxyHeadersConfig | None = None) -> Vertebra:
    app = Vertebra(proxy_headers_config=proxy)

    @app.websocket("/chat", allowed_origins=allowed_origins)
    async def chat(socket: WebSocket) -> None:
        await socket.accept()

    return app


async def _connect(
    app: Vertebra,
    headers: Sequence[tuple[str, str]],
    *,
    scheme: str = "ws",
    http_response: bool = True,
    client: tuple[str, int] = _UNTRUSTED_PEER,
) -> AsgiWebSocketPeer:
    matched = NativeWebSocketRouter.from_app(app).match("/chat")
    assert matched is not None
    peer = AsgiWebSocketPeer("/chat", headers=headers, scheme=scheme, http_response=http_response, client=client)
    await peer.run(NativeWebSocketApp(matched))
    return peer


def _accepted(peer: AsgiWebSocketPeer) -> bool:
    return peer.types()[0] == "websocket.accept"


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
    peer = await _connect(_app(), [("origin", origin), ("host", host)], scheme=scheme)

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
    with_extension = await _connect(_app(), headers)
    without_extension = await _connect(_app(), headers, http_response=False)

    assert with_extension.sent[0]["status"] == 403
    assert (b"cache-control", b"no-store") in with_extension.sent[0]["headers"]
    assert without_extension.sent == [{"type": "websocket.close", "code": 4403, "reason": ""}]


async def test_missing_origin_passes_and_duplicate_fails() -> None:
    missing = await _connect(_app(), [("host", "app.test")])
    duplicate = await _connect(
        _app(),
        [("origin", "https://app.test"), ("origin", "https://app.test"), ("host", "app.test")],
    )

    assert _accepted(missing)
    assert duplicate.sent[0]["status"] == 403


async def test_trusted_forwarded_proto_normalizes_443() -> None:
    app = _app(proxy=ProxyHeadersConfig(trusted_hosts=("10.0.0.0/8",)))
    headers = [("origin", "https://app.test"), ("host", "app.test:443"), ("x-forwarded-proto", "http, https")]

    trusted = await _connect(app, headers, client=_TRUSTED_PEER)
    untrusted = await _connect(app, headers, client=_UNTRUSTED_PEER)

    assert _accepted(trusted)
    assert untrusted.sent[0]["status"] == 403


async def test_trusted_forwarded_host_replaces_host() -> None:
    app = _app(proxy=ProxyHeadersConfig(trusted_hosts=("10.0.0.0/8",)))
    headers = [("origin", "https://app.test"), ("host", "internal:8000"), ("x-forwarded-host", "app.test")]

    trusted = await _connect(app, headers, client=_TRUSTED_PEER)
    untrusted = await _connect(app, headers, client=_UNTRUSTED_PEER)
    without_proxy_config = await _connect(_app(), headers, client=_TRUSTED_PEER)

    assert _accepted(trusted)
    assert untrusted.sent[0]["status"] == 403
    assert without_proxy_config.sent[0]["status"] == 403


async def test_allowed_origins_override() -> None:
    app = _app(allowed_origins=["https://portal.test"])

    listed = await _connect(app, [("origin", "https://portal.test"), ("host", "api.test")])
    same_host = await _connect(app, [("origin", "https://api.test"), ("host", "api.test")])
    missing = await _connect(app, [("host", "api.test")])

    assert _accepted(listed)
    assert same_host.sent[0]["status"] == 403
    assert _accepted(missing)
