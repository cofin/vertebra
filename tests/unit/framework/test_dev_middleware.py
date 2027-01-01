"""Tests for development assets and HTML responses."""

import pkgutil
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest

from vertebra.framework import Vertebra
from vertebra.framework._welcome import WelcomePageRenderer
from vertebra.framework.frontend.dev import _CLIENT_SRC, HMR_BOOT_PATH, ASGIApp, DevMiddleware, HmrNotifier, TypeBridge


async def _asgi_send(message: dict[str, Any]) -> None:
    """Signature template for mocked ASGI send callables."""
    del message


async def _asgi_receive() -> dict[str, Any]:
    """Signature template for mocked ASGI receive callables."""
    return {"type": "http.request", "body": b"", "more_body": False}


@pytest.fixture
def type_bridge(tmp_path: Path) -> TypeBridge:
    (tmp_path / "types.d.ts").write_text("export type Foo = string;")
    return TypeBridge(tmp_path)


@pytest.fixture
def middleware(type_bridge: TypeBridge) -> DevMiddleware:
    app = AsyncMock(spec_set=ASGIApp)
    return DevMiddleware(app, type_bridge)


def test_invalidation_notifies_with_the_generated_version(type_bridge: TypeBridge) -> None:
    notifier = Mock(spec_set=HmrNotifier)
    DevMiddleware(AsyncMock(spec_set=ASGIApp), type_bridge, hmr_notifier=notifier)
    type_bridge.invalidate()
    notifier.notify_types_update.assert_called_once_with(version=type_bridge.version)


@pytest.mark.parametrize("path", ["/__vertebra/ws", "/__vertebra/ws/chat", "/chat"])
async def test_websockets_pass_through(type_bridge: TypeBridge, path: str) -> None:
    app, send, receive = AsyncMock(spec_set=ASGIApp), AsyncMock(spec=_asgi_send), AsyncMock(spec=_asgi_receive)
    scope = {"type": "websocket", "path": path}
    await DevMiddleware(app, type_bridge)(scope, receive, send)
    app.assert_awaited_once_with(scope, receive, send)
    send.assert_not_called()


@pytest.mark.parametrize(
    "req_path",
    ["/__vertebra/client/index.js", "/__vertebra/client/hmr.js"],
    ids=["client-index", "client-hmr"],
)
async def test_dev_middleware_serves_wheel_bundled_client_and_hmr_subpath(
    middleware: DevMiddleware,
    req_path: str,
) -> None:
    """DevMiddleware serves /__vertebra/client/index.js and /__vertebra/client/hmr.js from the wheel bundle."""
    send = AsyncMock(spec=_asgi_send)
    await middleware({"type": "http", "path": req_path}, AsyncMock(spec=_asgi_receive), send)
    sent = [c.args[0] for c in send.call_args_list]
    start = next(m for m in sent if m["type"] == "http.response.start")
    body = next(m for m in sent if m["type"] == "http.response.body")
    assert start["status"] == 200
    assert len(body["body"]) > 50


async def test_dev_middleware_injects_hmr_script_into_welcome_page(type_bridge: TypeBridge) -> None:
    """DevMiddleware injects the /__vertebra/hmr script into the WelcomePageRenderer HTML response."""
    app = Vertebra(debug=True)
    welcome_resp = WelcomePageRenderer.make_handler(app)()

    async def asgi_welcome_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        del scope, receive
        raw_headers = list(welcome_resp.headers)
        await send({"type": "http.response.start", "status": welcome_resp.status, "headers": raw_headers})
        await send({"type": "http.response.body", "body": bytes(welcome_resp.body), "more_body": False})

    dev_mw = DevMiddleware(asgi_welcome_app, type_bridge)
    send = AsyncMock(spec=_asgi_send)
    await dev_mw({"type": "http", "method": "GET", "path": "/"}, AsyncMock(spec=_asgi_receive), send)
    sent = [c.args[0] for c in send.call_args_list]
    start = next(m for m in sent if m["type"] == "http.response.start")
    body = next(m for m in sent if m["type"] == "http.response.body")
    assert start["status"] == 200
    assert (b"content-type", b"text/html; charset=utf-8") in start["headers"]
    assert HMR_BOOT_PATH.encode() in body["body"]
    assert b"VERTEBRA" in body["body"]


async def test_dev_middleware_serves_valibot_schemas_and_updates_version(
    tmp_path: Path,
) -> None:
    """DevMiddleware serves /__vertebra/schemas.valibot.ts and hashes it into TypeBridge.version."""
    bridge = TypeBridge(tmp_path)
    initial_version = bridge.version
    valibot_source = "import * as v from 'valibot';\nexport const PingSchema = v.object({});\n"
    (tmp_path / "schemas.valibot.ts").write_text(valibot_source, encoding="utf-8")
    bridge.invalidate()
    assert bridge.version != initial_version

    dev_mw = DevMiddleware(AsyncMock(spec_set=ASGIApp), bridge)
    send = AsyncMock(spec=_asgi_send)
    await dev_mw({"type": "http", "path": "/__vertebra/schemas.valibot.ts"}, AsyncMock(spec=_asgi_receive), send)
    sent = [c.args[0] for c in send.call_args_list]
    start = next(m for m in sent if m["type"] == "http.response.start")
    body = next(m for m in sent if m["type"] == "http.response.body")
    assert start["status"] == 200
    assert (b"content-type", b"application/typescript") in start["headers"]
    assert body["body"] == valibot_source.encode("utf-8")


async def test_dev_middleware_client_asset_oserror_falls_through_while_send_error_propagates(
    middleware: DevMiddleware,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """pkgutil.get_data OSError falls through to the next candidate, while send_response errors propagate."""
    attempts: list[str] = []

    def fake_get_data(package: str, resource: str) -> bytes | None:
        del package
        attempts.append(resource)
        if len(attempts) == 1:
            raise OSError("missing asset")
        return b"export const ok = true;\n"

    monkeypatch.setattr(pkgutil, "get_data", fake_get_data)

    send = AsyncMock(spec=_asgi_send)
    await middleware({"type": "http", "path": "/__vertebra/client/custom"}, AsyncMock(spec=_asgi_receive), send)
    sent = [c.args[0] for c in send.call_args_list]
    start = next(m for m in sent if m["type"] == "http.response.start")
    body = next(m for m in sent if m["type"] == "http.response.body")
    assert start["status"] == 200
    assert body["body"] == b"export const ok = true;\n"
    assert len(attempts) == 2

    attempts.clear()
    failing_send = AsyncMock(spec=_asgi_send, side_effect=RuntimeError("socket closed"))
    with pytest.raises(RuntimeError, match="socket closed"):
        await middleware(
            {"type": "http", "path": "/__vertebra/client/custom"}, AsyncMock(spec=_asgi_receive), failing_send
        )


@pytest.mark.parametrize("method", ["GET", "HEAD", "POST"])
async def test_boot_module(middleware: DevMiddleware, method: str) -> None:
    send = AsyncMock(spec=_asgi_send)
    await middleware({"type": "http", "path": HMR_BOOT_PATH, "method": method}, AsyncMock(spec=_asgi_receive), send)
    start, body = (call.args[0] for call in send.await_args_list)
    headers = dict(start["headers"])
    if method == "POST":
        assert start["status"] == 405
        assert headers[b"allow"] == b"GET, HEAD"
        return
    expected = b'import { initHotReload } from "/__vertebra/client/hmr/index.js";\ninitHotReload();\n'
    assert start["status"] == 200
    assert headers[b"cache-control"] == b"no-store"
    assert headers[b"content-type"] == b"application/javascript; charset=utf-8"
    assert int(headers[b"content-length"]) == len(expected)
    assert body["body"] == (expected if method == "GET" else b"")


@pytest.mark.parametrize("relative", ["/tmp/no.js", r"\tmp\file.js", "../dev.py", "bad\x00.js"])
async def test_client_asset_path_rejected_before_read(
    middleware: DevMiddleware, monkeypatch: pytest.MonkeyPatch, relative: str
) -> None:
    lookup = Mock(spec=pkgutil.get_data, side_effect=AssertionError("unexpected file read"))
    monkeypatch.setattr(pkgutil, "get_data", lookup)
    send = AsyncMock(spec=_asgi_send)
    await middleware({"type": "http", "path": f"/__vertebra/client/{relative}"}, AsyncMock(spec=_asgi_receive), send)
    assert send.await_args_list[0].args[0]["status"] == 403
    lookup.assert_not_called()


@pytest.mark.parametrize(
    ("method", "status", "encoding", "inject"),
    [
        ("GET", 200, b"identity", True),
        ("GET", 200, b"gzip", False),
        ("HEAD", 200, b"identity", False),
        ("GET", 204, b"identity", False),
        ("GET", 206, b"identity", False),
        ("GET", 304, b"identity", False),
    ],
)
async def test_html_injection_preserves_framing(
    type_bridge: TypeBridge, method: str, status: int, encoding: bytes, inject: bool
) -> None:
    headers = [
        (b"Content-Type", b"Text/Html; charset=utf-8"),
        (b"Content-Encoding", encoding),
        (b"Transfer-Encoding", b"chunked"),
        (b"Content-Length", b"21"),
        (b"ETag", b'"original"'),
        (b"set-cookie", b"first"),
        (b"set-cookie", b"second"),
    ]
    messages = [
        {"type": "http.response.start", "status": status, "headers": headers},
        {"type": "http.response.body", "body": b"<body>value</bo", "more_body": True},
        {"type": "http.response.body", "body": b"DY >"},
    ]
    send = AsyncMock(spec=_asgi_send)

    async def app(scope: dict[str, Any], receive: Any, emit: Any) -> None:
        for message in messages:
            await emit(message)
            if message is messages[0]:
                assert send.await_count == (0 if inject else 1)

    await DevMiddleware(app, type_bridge)(
        {"type": "http", "path": "/", "method": method}, AsyncMock(spec=_asgi_receive), send
    )
    sent = [call.args[0] for call in send.await_args_list]
    if not inject:
        assert sent == messages
        return
    start, body = sent
    assert body["body"] == b'<body>value<script type="module" src="/__vertebra/hmr-boot.js"></script></boDY >'
    assert not body["more_body"]
    assert start["headers"] == [*headers[:2], *headers[-2:], (b"content-length", str(len(body["body"])).encode())]


async def test_oversized_html_stream_flushes_once(type_bridge: TypeBridge, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("vertebra.framework.frontend.dev._MAX_HTML_BYTES", 6)
    messages = [
        {"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"text/html")]},
        {"type": "http.response.body", "body": b"<body>", "more_body": True},
        {"type": "http.response.body", "body": b"x", "more_body": True},
        {"type": "http.response.body", "body": b"</body>"},
    ]
    send = AsyncMock(spec=_asgi_send)

    async def app(scope: dict[str, Any], receive: Any, emit: Any) -> None:
        for index, message in enumerate(messages):
            await emit(message)
            assert send.await_count == (0 if index < 2 else index + 1)

    await DevMiddleware(app, type_bridge)({"type": "http", "path": "/"}, AsyncMock(spec=_asgi_receive), send)
    assert [call.args[0] for call in send.await_args_list] == messages


def test_client_src_resolves_to_repo_ts_package_src() -> None:
    """_CLIENT_SRC resolves to <repo_root>/js/vertebra-client/src after moving dev.py into frontend/."""
    expected = (Path(__file__).resolve().parents[3] / "js" / "vertebra-client" / "src").resolve()
    assert expected == _CLIENT_SRC
    assert _CLIENT_SRC.is_dir()
