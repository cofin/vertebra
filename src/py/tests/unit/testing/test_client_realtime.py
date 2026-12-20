"""Unit tests for Vertebra TestClient WebSocket, SSE, streaming, and live-state realtime sessions."""

import asyncio
import time
from collections.abc import AsyncIterator, Iterator, Mapping
from typing import Any, Literal

import pytest

from tests.unit.testing.test_client_http import _CLIENT_MODES, _make_asgi_echo_app, _UnifiedClient
from vertebra import (
    Vertebra,
    get,
)
from vertebra._vertebra import Request, Response
from vertebra.framework.exceptions import WebSocketDisconnect
from vertebra.framework.realtime.auth import (
    LiveStatePlugin,
    LiveStateTicketMount,
    MemoryRealtimeTicketStore,
    RealtimeSession,
    WebViewOriginPolicy,
)
from vertebra.framework.realtime.live import LiveState, LiveStateRoom, StateDeltaFrame, StateOpcode
from vertebra.framework.security import Principal, SecurityContext
from vertebra.framework.security.websocket import WebSocketCloseCodes
from vertebra.testing import (
    AsyncTestClient,
    AsyncWebSocketTestSession,
    SyncTestClient,
    SyncWebSocketTestSession,
    WebSocketDenialError,
)
from vertebra.utils.serializers import encode_json_bytes


def _build_streaming_app(direct_notified: list[int]) -> Vertebra:
    """Construct an app with sync/async streaming and SSE endpoints."""

    class DirectHook:
        def __call__(self, response: Response, _request: Request) -> Response:
            return response

        def on_direct_submit(self, _request: Request, status_code: int) -> None:
            direct_notified.append(status_code)

    @get("/sync-lines")
    def sync_lines() -> Iterator[bytes]:
        yield b"alpha\n"
        yield b"beta\n"

    @get("/sync-sse")
    def sync_sse() -> tuple[int, list[tuple[str, str]], Iterator[bytes]]:
        def gen() -> Iterator[bytes]:
            yield b": keep-alive\n\n"
            yield b"id: 1\nevent: update\ndata: line-1\ndata: line-2\nretry: 1500\n\n"
            yield b"data: done\n\n"

        return 200, [("content-type", "text/event-stream")], gen()

    @get("/async-sse")
    async def async_sse() -> tuple[int, list[tuple[str, str]], AsyncIterator[bytes]]:
        async def agen() -> AsyncIterator[bytes]:
            await asyncio.sleep(0)
            yield b'data: {"step":1}\n\n'
            yield b'event: finish\ndata: {"step":2}\n\n'

        return 200, [("content-type", "text/event-stream")], agen()

    @get("/bare-async-gen")
    async def bare_async_gen() -> AsyncIterator[bytes]:
        yield b"part-1-"
        yield b"part-2"

    return Vertebra(
        route_handlers=[sync_lines, sync_sse, async_sse, bare_async_gen],
        before_send=[DirectHook()],
    )


@_CLIENT_MODES
async def test_client_streaming_and_sse_responses(mode: Literal["sync", "async"]) -> None:
    """Verify sync/async generator streaming and SSE parsing across both test clients."""
    direct_notified: list[int] = []
    app = _build_streaming_app(direct_notified)

    async with _UnifiedClient(mode, app) as client:
        lines_res = await client.get("/sync-lines")
        assert lines_res.content == b"alpha\nbeta\n"
        assert list(lines_res.iter_bytes()) == [b"alpha\n", b"beta\n"]
        assert list(lines_res.iter_bytes(chunk_size=4)) == [b"alph", b"a\nbe", b"ta\n"]
        assert list(lines_res.iter_lines()) == ["alpha", "beta"]

        sse_res = await client.get("/sync-sse")
        assert sse_res.headers["content-type"] == "text/event-stream"
        assert list(sse_res.iter_sse()) == [
            {"event": "update", "data": "line-1\nline-2", "id": "1", "retry": 1500},
            {"event": "message", "data": "done"},
        ]

        async_sse_res = await client.get("/async-sse")
        assert async_sse_res.status_code == 200
        assert async_sse_res.headers["content-type"] == "text/event-stream"
        assert list(async_sse_res.iter_sse()) == [
            {"event": "message", "data": '{"step":1}'},
            {"event": "finish", "data": '{"step":2}'},
        ]

        bare_res = await client.get("/bare-async-gen")
        assert bare_res.content == b"part-1-part-2"
        assert list(bare_res.iter_bytes()) == [b"part-1-", b"part-2"]

    assert direct_notified == [200, 200, 200, 200]


@_CLIENT_MODES
@pytest.mark.parametrize("path", ["/broken-sync-stream", "/broken-async-stream"])
async def test_client_stream_errors_surface_when_raise_server_exceptions_enabled(
    mode: Literal["sync", "async"],
    path: str,
) -> None:
    """Verify mid-stream sync and async generator errors surface when ``raise_server_exceptions=True``."""

    @get("/broken-sync-stream")
    def broken_sync_stream() -> Iterator[bytes]:
        yield b"part-1"
        msg = "sync stream failed"
        raise RuntimeError(msg)

    @get("/broken-async-stream")
    async def broken_async_stream() -> AsyncIterator[bytes]:
        yield b"part-1"
        msg = "async stream failed"
        raise RuntimeError(msg)

    app = Vertebra(route_handlers=[broken_sync_stream, broken_async_stream])

    async with _UnifiedClient(mode, app, raise_server_exceptions=False) as lenient:
        res = await lenient.get(path)
        assert res.status_code == 200
        assert res.content == b"part-1"

    async with _UnifiedClient(mode, app, raise_server_exceptions=True) as strict:
        with pytest.raises(RuntimeError, match="Streaming response terminated with an error"):
            await strict.get(path)


class _TicketLiveState(LiveState):
    """Minimal LiveState model for testing mounted ``LiveStateTicketMount`` HTTP ticket issuance."""

    title: str = "Mount Test"


def _build_live_state_ticket_app(*, allow_insecure_loopback: bool = False) -> Vertebra:
    """Build a ``Vertebra`` app mounting a ``LiveStateTicketMount`` at ``/_live``."""
    room = LiveStateRoom("team:doc", _TicketLiveState())

    async def authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
        if headers.get("authorization") != "Bearer test-token-placeholder":
            return None
        return RealtimeSession(Principal(subject="editor", tenant_id="team"), time.time() + 60.0)

    async def resolve_room(context: SecurityContext, topic: str) -> LiveStateRoom | None:
        if context.principal and context.principal.tenant_id == "team" and topic == "doc":
            return room
        return None

    mount = LiveStateTicketMount(
        audience="demo",
        origins=WebViewOriginPolicy(browser_origins=("https://app.example.test",)),
        authenticate=authenticate,
        resolve_room=resolve_room,
        store=MemoryRealtimeTicketStore(),
        allow_insecure_loopback=allow_insecure_loopback,
    )
    app = Vertebra()
    app.mount("/_live", mount)
    return app


@_CLIENT_MODES
async def test_client_live_state_ticket_mount_dispatch(mode: Literal["sync", "async"]) -> None:
    """Verify ``LiveStateTicketMount`` ``POST /_live/ticket`` honors per-request HTTPS and loopback security checks."""
    strict_app = _build_live_state_ticket_app(allow_insecure_loopback=False)
    auth_headers = {
        "origin": "https://app.example.test",
        "authorization": "Bearer test-token-placeholder",
    }

    async with _UnifiedClient(mode, strict_app) as client:
        denied = await client.post("/_live/ticket", headers=auth_headers, json={"topic": "doc"})
        assert denied.status_code == 403

        granted = await client.post(
            "https://api.example.test:8443/_live/ticket",
            headers=auth_headers,
            json={"topic": "doc"},
        )
        assert granted.status_code == 200
        assert isinstance(granted.json()["ticket"], str)
        assert granted.json()["ticket"]

    loopback_app = _build_live_state_ticket_app(allow_insecure_loopback=True)
    async with _UnifiedClient(mode, loopback_app, base_url="http://127.0.0.1:8000") as loopback_client:
        res = await loopback_client.post("/_live/ticket", headers=auth_headers, json={"topic": "doc"})
        assert res.status_code == 200
        assert res.json()["ticket"]


def _build_echo_websocket_app(
    *,
    seen_disconnects: list[dict[str, Any]] | None = None,
) -> Vertebra:
    """Build an app mounting a full-duplex ASGI WebSocket echo app at ``/ws``."""

    async def ws_asgi(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            while True:
                event = await receive()
                if event["type"] == "lifespan.startup":
                    scope["state"]["started"] = "yes"
                    await send({"type": "lifespan.startup.complete"})
                elif event["type"] == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return
        if scope["type"] != "websocket":
            await send({"type": "http.response.start", "status": 404, "headers": []})
            await send({"type": "http.response.body", "body": b""})
            return
        connect_event = await receive()
        assert connect_event["type"] == "websocket.connect"
        offered = list(scope.get("subprotocols", ()))
        selected = offered[0] if offered else None
        headers_dict = {k.decode("latin-1"): v.decode("latin-1") for k, v in scope.get("headers", ())}
        accept_msg: dict[str, Any] = {
            "type": "websocket.accept",
            "headers": [
                (b"x-ws-scheme", scope["scheme"].encode("latin-1")),
                (b"set-cookie", b"ws_session=accepted-cookie; Path=/"),
            ],
        }
        if selected is not None:
            accept_msg["subprotocol"] = selected
        await send(accept_msg)
        while True:
            event = await receive()
            if event["type"] == "websocket.disconnect":
                if seen_disconnects is not None:
                    seen_disconnects.append(dict(event))
                return
            if event.get("text") == "__scope__":
                payload = {
                    "scheme": scope["scheme"],
                    "path": scope["path"],
                    "root_path": scope["root_path"],
                    "query_string": scope["query_string"].decode("latin-1"),
                    "server": list(scope["server"]),
                    "client": list(scope["client"]) if scope["client"] is not None else None,
                    "subprotocols": offered,
                    "sec_websocket_protocol": headers_dict.get("sec-websocket-protocol"),
                    "cookie": headers_dict.get("cookie"),
                    "state": dict(scope.get("state", {})),
                }
                await send({"type": "websocket.send", "text": encode_json_bytes(payload).decode("utf-8")})
            elif event.get("text") == "__bytes_json__":
                await send({"type": "websocket.send", "bytes": encode_json_bytes({"from": "bytes"})})
            elif event.get("text") is not None:
                await send({"type": "websocket.send", "text": f"echo:{event['text']}"})
            elif event.get("bytes") is not None:
                await send({"type": "websocket.send", "bytes": b"bin:" + bytes(event["bytes"])})

    app = Vertebra()
    app.mount("/ws", ws_asgi, protocol="asgi")
    return app


@_CLIENT_MODES
@pytest.mark.parametrize("use_context", [True, False])
async def test_client_websocket_full_duplex_and_close(
    mode: Literal["sync", "async"],
    use_context: bool,
) -> None:
    """Verify full-duplex text/bytes/JSON, subprotocols, cookies, and close across sync and async clients."""
    seen_disconnects: list[dict[str, Any]] = []
    app = _build_echo_websocket_app(seen_disconnects=seen_disconnects)

    async def _exercise(client: _UnifiedClient) -> None:
        before_tasks = set(asyncio.all_tasks()) if mode == "async" else set()
        async with client.websocket_connect(
            "/ws/chat",
            subprotocols=("v1.proto", "v2.proto"),
            params={"room": "alpha"},
            cookies={"sid": "cookie-1"},
        ) as ws:
            expected_cls = SyncWebSocketTestSession if mode == "sync" else AsyncWebSocketTestSession
            assert isinstance(ws.session, expected_cls)
            assert ws.accepted_subprotocol == "v1.proto"
            assert ws.accepted_headers["x-ws-scheme"] == "ws"
            initial_closed = ws.closed
            assert not initial_closed
            assert client.cookies["ws_session"] == "accepted-cookie"

            await ws.send_text("hello")
            assert await ws.receive_text() == "echo:hello"

            await ws.send_bytes(b"\x01\x02")
            assert await ws.receive_bytes() == b"bin:\x01\x02"

            await ws.send_json({"ok": True, "count": 3})
            assert await ws.receive_text() == 'echo:{"ok":true,"count":3}'

            await ws.send_text("__bytes_json__")
            assert await ws.receive_json() == {"from": "bytes"}

            await ws.send_text("__scope__")
            scope_info = await ws.receive_json()
            assert scope_info["scheme"] == "ws"
            assert scope_info["path"] == "/chat"
            assert scope_info["root_path"] == "/ws"
            assert scope_info["query_string"] == "room=alpha"
            assert scope_info["subprotocols"] == ["v1.proto", "v2.proto"]
            assert scope_info["sec_websocket_protocol"] == "v1.proto, v2.proto"
            assert scope_info["cookie"] == "sid=cookie-1"

            await ws.send_bytes(b"raw")
            with pytest.raises(TypeError, match="bytes frame"):
                await ws.receive_text()

            await ws.send_text("text-only")
            with pytest.raises(TypeError, match="text frame"):
                await ws.receive_bytes()

            await ws.close(code=1001, reason="going-away")
            assert ws.closed
            assert ws.close_code == 1001
            assert ws.close_reason == "going-away"

        assert seen_disconnects[-1]["type"] == "websocket.disconnect"
        assert seen_disconnects[-1]["code"] == 1001
        if mode == "async":
            assert set(asyncio.all_tasks()) == before_tasks

    if use_context:
        async with _UnifiedClient(mode, app) as client:
            await _exercise(client)
    else:
        client = _UnifiedClient(mode, app)
        try:
            await _exercise(client)
        finally:
            client.shutdown_pool()


@pytest.mark.parametrize(
    ("base_url", "connect_url", "expected_scheme", "expected_server"),
    [
        ("http://testserver", "/ws/ping", "ws", ["testserver", 80]),
        ("https://secure.example.test", "/ws/ping", "wss", ["secure.example.test", 443]),
        ("http://testserver", "ws://direct.example.test:9001/ws/ping", "ws", ["direct.example.test", 9001]),
        ("http://testserver", "wss://direct.example.test:9443/ws/ping", "wss", ["direct.example.test", 9443]),
    ],
)
def test_websocket_scheme_and_server_resolution(
    base_url: str,
    connect_url: str,
    expected_scheme: str,
    expected_server: list[Any],
) -> None:
    """Verify ``http``/``https`` base URLs map to ``ws``/``wss`` and explicit ``ws``/``wss`` URLs pass through."""
    app = _build_echo_websocket_app()
    with SyncTestClient(app, base_url=base_url) as client, client.websocket_connect(connect_url) as ws:
        ws.send_text("__scope__")
        scope_info = ws.receive_json()
        assert scope_info["scheme"] == expected_scheme
        assert scope_info["server"] == expected_server


def _build_nested_websocket_app() -> Vertebra:
    """Build a nested ``root -> /v1 -> /ws`` app with ASGI lifespan state on the leaf WebSocket mount."""

    async def leaf_ws(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            while True:
                event = await receive()
                if event["type"] == "lifespan.startup":
                    scope["state"]["db_ready"] = True
                    await send({"type": "lifespan.startup.complete"})
                elif event["type"] == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return
        await receive()
        await send({"type": "websocket.accept"})
        await send(
            {
                "type": "websocket.send",
                "text": encode_json_bytes(
                    {
                        "root_path": scope["root_path"],
                        "path": scope["path"],
                        "state": dict(scope["state"]),
                    }
                ).decode("utf-8"),
            }
        )
        await receive()

    v1_app = Vertebra()
    v1_app.mount("/ws", leaf_ws, protocol="asgi")
    root_app = Vertebra()
    root_app.mount("/v1", v1_app)
    return root_app


@_CLIENT_MODES
async def test_nested_websocket_mount_root_path_and_state(mode: Literal["sync", "async"]) -> None:
    """Verify nested ``root -> /v1 -> /ws`` accumulates ``root_path='/v1/ws'`` and preserves lifespan state."""
    app = _build_nested_websocket_app()
    async with _UnifiedClient(mode, app) as client, client.websocket_connect("/v1/ws/stream") as ws:
        info = await ws.receive_json()
        assert info == {"root_path": "/v1/ws", "path": "/stream", "state": {"db_ready": True}}


@_CLIENT_MODES
@pytest.mark.parametrize("status_code", [401, 403])
async def test_client_websocket_http_denial_and_cookies(
    mode: Literal["sync", "async"],
    status_code: int,
) -> None:
    """Verify pre-upgrade ``websocket.http.response.*`` denial raises ``WebSocketDenialError`` and updates cookies."""

    async def denying_ws(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            return
        await receive()
        await send(
            {
                "type": "websocket.http.response.start",
                "status": status_code,
                "headers": [
                    (b"content-type", b"text/plain"),
                    (b"set-cookie", f"denial_marker={status_code}; Path=/".encode("latin-1")),
                ],
            }
        )
        await send({"type": "websocket.http.response.body", "body": b"deny:", "more_body": True})
        await send({"type": "websocket.http.response.body", "body": str(status_code).encode("ascii")})

    app = Vertebra()
    app.mount("/deny", denying_ws, protocol="asgi")

    async with _UnifiedClient(mode, app) as client:
        before_tasks = set(asyncio.all_tasks()) if mode == "async" else set()
        with pytest.raises(WebSocketDenialError) as exc_info:
            async with client.websocket_connect("/deny/room"):
                pass
        denial = exc_info.value
        assert denial.status_code == status_code
        assert denial.body == f"deny:{status_code}".encode("ascii")
        assert denial.response.status_code == status_code
        assert denial.response.text == f"deny:{status_code}"
        assert denial.headers["content-type"] == "text/plain"
        assert client.cookies["denial_marker"] == str(status_code)
        if mode == "async":
            assert set(asyncio.all_tasks()) == before_tasks


@_CLIENT_MODES
@pytest.mark.parametrize("close_code", [4401, 4403, 1013])
@pytest.mark.parametrize("stage", ["pre_accept", "post_accept"])
async def test_client_websocket_close_code_preservation(
    mode: Literal["sync", "async"],
    close_code: int,
    stage: str,
) -> None:
    """Verify pre-accept and post-accept custom close codes preserve ``4401``, ``4403``, and ``1013``."""

    async def closing_ws(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            return
        await receive()
        if stage == "pre_accept":
            await send({"type": "websocket.close", "code": close_code, "reason": f"pre-{close_code}"})
            return
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.send", "text": "before-close"})
        await send({"type": "websocket.close", "code": close_code, "reason": f"post-{close_code}"})

    app = Vertebra()
    app.mount("/close", closing_ws, protocol="asgi")

    async with _UnifiedClient(mode, app) as client:
        if stage == "pre_accept":
            with pytest.raises(WebSocketDisconnect) as exc_info:
                async with client.websocket_connect("/close/room"):
                    pass
            assert not isinstance(exc_info.value, WebSocketDenialError)
            assert exc_info.value.code == close_code
            assert exc_info.value.reason == f"pre-{close_code}"
        else:
            async with client.websocket_connect("/close/room") as ws:
                assert await ws.receive_text() == "before-close"
                with pytest.raises(WebSocketDisconnect) as exc_info:
                    await ws.receive_text()
                assert exc_info.value.code == close_code
                assert exc_info.value.reason == f"post-{close_code}"
                assert ws.close_code == close_code
                assert ws.close_reason == f"post-{close_code}"
                assert ws.closed


def _build_live_state_mount(*, epoch_state: dict[str, bool] | None = None) -> LiveStateTicketMount:
    """Build a ``LiveStateTicketMount`` for topic ``doc`` with explicit ``WebSocketCloseCodes``.

    Args:
        epoch_state: Mutable flag map; ``{"unavailable": True}`` makes the epoch lookup raise.

    Returns:
        The configured mount.
    """
    room = LiveStateRoom("team:doc", _TicketLiveState())

    async def authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
        if headers.get("authorization") != "Bearer test-token-placeholder":
            return None
        return RealtimeSession(
            Principal(subject="editor", tenant_id="team"),
            time.time() + 60.0,
            security_epoch=1,
        )

    async def resolve_room(context: SecurityContext, topic: str) -> LiveStateRoom | None:
        if context.principal and context.principal.tenant_id == "team" and topic == "doc":
            return room
        return None

    def current_epoch(subject: str) -> int:
        del subject
        if epoch_state is not None and epoch_state.get("unavailable", False):
            msg = "epoch store unavailable"
            raise RuntimeError(msg)
        return 1

    return LiveStateTicketMount(
        audience="demo",
        origins=WebViewOriginPolicy(browser_origins=("https://app.example.test",)),
        authenticate=authenticate,
        resolve_room=resolve_room,
        store=MemoryRealtimeTicketStore(),
        current_security_epoch=current_epoch,
        close_codes=WebSocketCloseCodes(),
    )


def _build_live_state_ws_app(*, epoch_state: dict[str, bool] | None = None, via_plugin: bool = False) -> Vertebra:
    """Build a ``Vertebra`` app serving ``_build_live_state_mount()`` at ``/_live``.

    Args:
        epoch_state: Mutable flag map; ``{"unavailable": True}`` makes the epoch lookup raise.
        via_plugin: Register the mount through ``LiveStatePlugin`` instead of ``app.mount``.

    Returns:
        The configured application.
    """
    mount = _build_live_state_mount(epoch_state=epoch_state)
    if via_plugin:
        return Vertebra(plugins=[LiveStatePlugin(mount)])
    app = Vertebra()
    app.mount("/_live", mount)
    return app


@_CLIENT_MODES
@pytest.mark.parametrize("via_plugin", [False, True])
async def test_client_live_state_ticket_mount_websocket_end_to_end(
    mode: Literal["sync", "async"],
    via_plugin: bool,
) -> None:
    """Verify end-to-end ``LiveStateTicketMount`` ticket exchange, ``SYNC_REQUEST``/``SYNC_RESPONSE``, and denials."""
    epoch_state = {"unavailable": False}
    app = _build_live_state_ws_app(epoch_state=epoch_state, via_plugin=via_plugin)
    auth_headers = {
        "origin": "https://app.example.test",
        "authorization": "Bearer test-token-placeholder",
    }
    origin_headers = {"origin": "https://app.example.test"}

    async with _UnifiedClient(mode, app, base_url="https://api.example.test") as client:
        before_tasks = set(asyncio.all_tasks()) if mode == "async" else set()
        ticket_res = await client.post("/_live/ticket", headers=auth_headers, json={"topic": "doc"})
        assert ticket_res.status_code == 200
        ticket = ticket_res.json()["ticket"]

        async with client.websocket_connect(
            "/_live/doc",
            headers=origin_headers,
            subprotocols=("vertebra.livestate.v1", f"vertebra.ticket.{ticket}"),
        ) as ws:
            assert ws.accepted_subprotocol == "vertebra.livestate.v1"
            await ws.send_bytes(StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=0).encode())
            reply = StateDeltaFrame.decode(await ws.receive_bytes())
            assert reply.opcode == StateOpcode.SYNC_RESPONSE

        ticket_for_outage_res = await client.post("/_live/ticket", headers=auth_headers, json={"topic": "doc"})
        assert ticket_for_outage_res.status_code == 200
        outage_ticket = ticket_for_outage_res.json()["ticket"]
        epoch_state["unavailable"] = True

        with pytest.raises(WebSocketDisconnect) as unavailable_close:
            async with client.websocket_connect(
                "/_live/doc",
                headers=origin_headers,
                subprotocols=("vertebra.livestate.v1", f"vertebra.ticket.{outage_ticket}"),
                extensions={},
            ):
                pass
        assert unavailable_close.value.code == 1013
        if mode == "async":
            assert set(asyncio.all_tasks()) == before_tasks


@_CLIENT_MODES
@pytest.mark.parametrize("via_plugin", [False, True])
@pytest.mark.parametrize(
    ("headers", "extensions", "exc_cls", "expected"),
    [
        ({"origin": "https://app.example.test"}, None, WebSocketDenialError, 401),
        ({"origin": "https://app.example.test"}, {}, WebSocketDisconnect, 4401),
        ({"origin": "https://evil.example.test"}, None, WebSocketDenialError, 403),
        ({"origin": "https://evil.example.test"}, {}, WebSocketDisconnect, 4403),
    ],
    ids=["missing_ticket_http", "missing_ticket_close", "bad_origin_http", "bad_origin_close"],
)
async def test_client_live_state_ticket_mount_websocket_denials(
    mode: Literal["sync", "async"],
    via_plugin: bool,
    headers: dict[str, str],
    extensions: dict[str, Any] | None,
    exc_cls: type[Exception],
    expected: int,
) -> None:
    """Verify ``LiveStateTicketMount`` rejects missing tickets and disallowed origins via HTTP or close code."""
    app = _build_live_state_ws_app(via_plugin=via_plugin)
    ws_kwargs: dict[str, Any] = {"headers": headers}
    if extensions is not None:
        ws_kwargs["extensions"] = extensions
    async with _UnifiedClient(mode, app, base_url="https://api.example.test") as client:
        before_tasks = set(asyncio.all_tasks()) if mode == "async" else set()
        with pytest.raises(exc_cls) as err:
            async with client.websocket_connect("/_live/doc", **ws_kwargs):
                pass
        exc_obj: Any = err.value
        actual = exc_obj.status_code if isinstance(exc_obj, WebSocketDenialError) else exc_obj.code
        assert actual == expected
        if mode == "async":
            assert set(asyncio.all_tasks()) == before_tasks


def test_sync_client_nested_live_state_plugin_mount() -> None:
    """Verify a nested ``LiveStatePlugin`` mount binds tickets to the full ``/api/_live`` root, not ``/_live``."""
    mount = _build_live_state_mount()
    outer = Vertebra()
    outer.mount("/_live", mount)
    outer.mount("/api", Vertebra(plugins=[LiveStatePlugin(mount)]))
    auth_headers = {
        "origin": "https://app.example.test",
        "authorization": "Bearer test-token-placeholder",
    }
    origin_headers = {"origin": "https://app.example.test"}

    with SyncTestClient(outer, base_url="https://api.example.test") as client:
        ticket_res = client.post("/api/_live/ticket", headers=auth_headers, json={"topic": "doc"})
        assert ticket_res.status_code == 200
        ticket_subprotocols = ("vertebra.livestate.v1", f"vertebra.ticket.{ticket_res.json()['ticket']}")

        with client.websocket_connect("/api/_live/doc", headers=origin_headers, subprotocols=ticket_subprotocols) as ws:
            assert ws.accepted_subprotocol == "vertebra.livestate.v1"
            ws.send_bytes(StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=0).encode())
            reply = StateDeltaFrame.decode(ws.receive_bytes())
            assert reply.opcode == StateOpcode.SYNC_RESPONSE

        with (
            pytest.raises(WebSocketDenialError) as reused,
            client.websocket_connect("/api/_live/doc", headers=origin_headers, subprotocols=ticket_subprotocols),
        ):
            pass
        assert reused.value.status_code == 401

        root_tickets = [
            client.post("/_live/ticket", headers=auth_headers, json={"topic": "doc"}).json()["ticket"] for _ in range(2)
        ]
        with (
            pytest.raises(WebSocketDenialError) as cross_mount,
            client.websocket_connect(
                "/api/_live/doc",
                headers=origin_headers,
                subprotocols=("vertebra.livestate.v1", f"vertebra.ticket.{root_tickets[0]}"),
            ),
        ):
            pass
        assert cross_mount.value.status_code == 401

        with client.websocket_connect(
            "/_live/doc",
            headers=origin_headers,
            subprotocols=("vertebra.livestate.v1", f"vertebra.ticket.{root_tickets[1]}"),
        ) as root_ws:
            assert root_ws.accepted_subprotocol == "vertebra.livestate.v1"


async def _asgi_sse_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
    """ASGI app streaming two SSE events across two ``http.response.body`` messages."""
    if scope["type"] != "http":
        return
    await receive()
    await send(
        {
            "type": "http.response.start",
            "status": 200,
            "headers": [(b"content-type", b"text/event-stream")],
        }
    )
    await send({"type": "http.response.body", "body": b"event: tick\ndata: 1\n\n", "more_body": True})
    await send({"type": "http.response.body", "body": b"data: 2\n\n", "more_body": False})


def _build_mounted_sse_app() -> Vertebra:
    """Build a root app mounting an ASGI SSE app at ``/events`` and a nested ``Vertebra`` SSE app at ``/sub``."""

    @get("/tick")
    async def tick() -> tuple[int, list[tuple[str, str]], AsyncIterator[bytes]]:
        async def gen() -> AsyncIterator[bytes]:
            yield b"event: tick\ndata: 1\n\n"
            yield b"data: 2\n\n"

        return 200, [("content-type", "text/event-stream")], gen()

    app = Vertebra()
    app.mount("/events", _asgi_sse_app, protocol="asgi")
    app.mount("/sub", Vertebra(route_handlers=[tick]))
    return app


_MOUNTED_SSE_EVENTS = [{"event": "tick", "data": "1"}, {"event": "message", "data": "2"}]


@_CLIENT_MODES
@pytest.mark.parametrize("path", ["/events/stream", "/sub/tick"])
async def test_client_mounted_sse_responses(mode: Literal["sync", "async"], path: str) -> None:
    """Verify ``iter_sse()`` reads every event from mounted ASGI and nested ``Vertebra`` SSE responses."""
    async with _UnifiedClient(mode, _build_mounted_sse_app()) as client:
        res = await client.get(path)
        assert res.status_code == 200
        assert res.headers["content-type"] == "text/event-stream"
        assert list(res.iter_sse()) == _MOUNTED_SSE_EVENTS


@pytest.mark.parametrize("prefix", ["/", "/api"])
def test_native_route_serves_http_while_covering_asgi_mount_serves_websocket(prefix: str) -> None:
    """Verify a native ``GET`` route wins over an ASGI mount for HTTP while the mount receives the WebSocket."""

    async def ws_path_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "websocket":
            return
        await receive()
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.send", "text": encode_json_bytes({"path": scope["path"]}).decode()})
        await receive()

    native_path = prefix.rstrip("/") + "/status"
    app = Vertebra()

    @app.get(native_path)
    def native_status() -> dict[str, str]:
        return {"served_by": "native"}

    app.mount(prefix, ws_path_app, protocol="asgi")

    with SyncTestClient(app) as client:
        res = client.get(native_path)
        assert res.status_code == 200
        assert res.json() == {"served_by": "native"}
        with client.websocket_connect(native_path) as ws:
            assert ws.receive_json() == {"path": "/status"}


def test_websocket_cookie_forwarding_and_unmatched_404() -> None:
    """Verify client cookie jar forwarding into ``scope['headers']`` and 404 denial on unmatched paths."""
    app = _build_echo_websocket_app()

    @app.get("/login")
    def login() -> Response:
        resp = Response(200, b"ok")
        resp.append_header("set-cookie", "jar_token=from-http; Path=/")
        return resp

    with SyncTestClient(app) as client:
        assert client.get("/login").status_code == 200
        with client.websocket_connect("/ws/session", cookies={"extra": "ws-only"}) as ws:
            ws.send_text("__scope__")
            cookie_header = ws.receive_json()["cookie"]
            assert "jar_token=from-http" in cookie_header
            assert "extra=ws-only" in cookie_header

        with pytest.raises(WebSocketDenialError) as missing, client.websocket_connect("/no-such-ws"):
            pass
        assert missing.value.status_code == 404
        assert missing.value.body == b"Not Found"


@pytest.mark.parametrize("stage", ["pre_accept", "post_accept"])
@pytest.mark.parametrize("raise_server_exceptions", [True, False])
def test_sync_client_websocket_server_exception_propagation(stage: str, raise_server_exceptions: bool) -> None:
    """Verify pre-accept and post-accept ASGI exceptions honor ``raise_server_exceptions``."""

    async def crashing_ws(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            return
        await receive()
        if stage == "pre_accept":
            msg = "ws pre-accept boom"
            raise RuntimeError(msg)
        await send({"type": "websocket.accept"})
        await receive()
        msg = "ws post-accept boom"
        raise RuntimeError(msg)

    app = Vertebra()
    app.mount("/boom", crashing_ws, protocol="asgi")

    with SyncTestClient(app, raise_server_exceptions=raise_server_exceptions) as client:
        if stage == "pre_accept":
            if raise_server_exceptions:
                with pytest.raises(RuntimeError, match="ws pre-accept boom"), client.websocket_connect("/boom/ws"):
                    pass
            else:
                with pytest.raises(WebSocketDisconnect) as exc_info, client.websocket_connect("/boom/ws"):
                    pass
                assert exc_info.value.code == 1011
                assert exc_info.value.reason == "Internal Server Error"
        else:
            with client.websocket_connect("/boom/ws") as ws:
                ws.send_text("trigger")
                if raise_server_exceptions:
                    with pytest.raises(RuntimeError, match="ws post-accept boom"):
                        ws.receive_text()
                else:
                    with pytest.raises(WebSocketDisconnect) as exc_info:
                        ws.receive_text()
                    assert exc_info.value.code == 1011
                    assert exc_info.value.reason == "Internal Server Error"


async def test_sync_client_websocket_connect_inside_running_loop_raises() -> None:
    """Verify calling ``SyncTestClient.websocket_connect`` inside an active event loop raises ``RuntimeError``."""
    app = _build_echo_websocket_app()
    client = SyncTestClient(app)
    with pytest.raises(RuntimeError, match="AsyncTestClient"), client.websocket_connect("/ws/chat"):
        pass


async def test_websocket_post_accept_server_close_sets_state_before_receive() -> None:
    """Verify post-accept server close updates close_code/closed and rejects send_* without calling receive_*."""
    server_closed = asyncio.Event()

    async def closing_ws(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            return
        await receive()
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.close", "code": 4401, "reason": "session-revoked"})
        server_closed.set()

    app = Vertebra()
    app.mount("/ws", closing_ws, protocol="asgi")

    async with AsyncTestClient(app) as client, client.websocket_connect("/ws/room") as ws:
        await asyncio.wait_for(server_closed.wait(), timeout=1.0)
        assert ws.closed is True
        assert ws.close_code == 4401
        assert ws.close_reason == "session-revoked"
        with pytest.raises(WebSocketDisconnect) as exc_info:
            await ws.send_text("too-late")
        assert exc_info.value.code == 4401
        assert exc_info.value.reason == "session-revoked"

    assert ws.close_code == 4401
    assert ws.close_reason == "session-revoked"


def test_websocket_mount_resolution_blocks_fallback_past_longer_wsgi_mount() -> None:
    """Verify a longer WSGI mount denies WebSocket upgrades with 404 instead of falling through to shorter ASGI."""

    def wsgi_app(environ: dict[str, Any], start_response: Any) -> list[bytes]:
        del environ
        start_response("200 OK", [("Content-Type", "text/plain")])
        return [b"wsgi"]

    app = Vertebra()
    app.mount("/api", _make_asgi_echo_app("ws-api"), protocol="asgi")
    app.mount("/api/legacy", wsgi_app, protocol="wsgi")

    with SyncTestClient(app) as client:
        with pytest.raises(WebSocketDenialError) as exc_info, client.websocket_connect("/api/legacy/ws"):
            pass
        assert exc_info.value.status_code == 404


class _RsgiWebSocketEchoApp:
    """RSGI app answering HTTP with a label and echoing WebSocket frames.

    WebSocket paths: ``/deny`` closes before accepting with HTTP 401, ``/ignore`` returns
    without accepting, and every other path sends its scope as JSON, upper-cases text,
    echoes bytes, and closes with ``4001`` after ``"bye"``.
    """

    def __init__(self, label: str) -> None:
        self._label = label

    async def __rsgi__(self, scope: Any, protocol: Any) -> None:
        if scope.proto != "ws":
            protocol.response_str(200, [("content-type", "text/plain")], self._label)
            return
        if scope.path == "/deny":
            protocol.close(401)
            return
        if scope.path == "/ignore":
            return
        transport = await protocol.accept()
        scope_fields = {
            "label": self._label,
            "proto": scope.proto,
            "rsgi_version": scope.rsgi_version,
            "path": scope.path,
            "root_path": scope.root_path,
            "query_string": scope.query_string,
            "scheme": scope.scheme,
            "client": scope.client,
            "authority": scope.authority,
        }
        await transport.send_str(encode_json_bytes(scope_fields).decode())
        while True:
            message = await transport.receive()
            if message.kind == 0:
                return
            if message.kind == 1:
                await transport.send_bytes(message.data)
                continue
            if message.data == "bye":
                protocol.close(4001)
                return
            await transport.send_str(message.data.upper())


def _build_rsgi_websocket_app(layout: str) -> Vertebra:
    """Build an app serving ``_RsgiWebSocketEchoApp`` under ``layout``.

    Args:
        layout: ``"prefix"`` mounts at ``/rsgi``, ``"nested"`` at ``/outer`` + ``/rsgi``,
            ``"shadow"`` at ``/api/rsgi`` over an ASGI mount at ``/api``, and ``"root"`` at ``/``.

    Returns:
        The configured application.
    """
    app = Vertebra()
    if layout == "prefix":
        app.mount("/rsgi", _RsgiWebSocketEchoApp("rsgi"), protocol="rsgi")
    elif layout == "nested":
        inner = Vertebra()
        inner.mount("/rsgi", _RsgiWebSocketEchoApp("rsgi"), protocol="rsgi")
        app.mount("/outer", inner)
    elif layout == "shadow":
        app.mount("/api", _make_asgi_echo_app("ws-api"), protocol="asgi")
        app.mount("/api/rsgi", _RsgiWebSocketEchoApp("rsgi"), protocol="rsgi")
    else:
        app.mount("/", _RsgiWebSocketEchoApp("rsgi"), protocol="rsgi")
    return app


_RSGI_WS_LAYOUTS = [("prefix", "/rsgi"), ("nested", "/outer/rsgi"), ("shadow", "/api/rsgi"), ("root", "")]


@_CLIENT_MODES
@pytest.mark.parametrize(("layout", "root_path"), _RSGI_WS_LAYOUTS)
async def test_client_rsgi_mount_websocket(
    mode: Literal["sync", "async"],
    layout: str,
    root_path: str,
) -> None:
    """Verify ``websocket_connect`` reaches RSGI mounts with an RSGI ``ws`` scope, frame echo, and close codes."""
    app = _build_rsgi_websocket_app(layout)
    async with _UnifiedClient(mode, app, base_url="https://api.example.test", client=("10.1.2.3", 4567)) as client:
        assert (await client.get(f"{root_path}/plain")).text == "rsgi"
        async with client.websocket_connect(f"{root_path}/room?x=1") as ws:
            assert await ws.receive_json() == {
                "label": "rsgi",
                "proto": "ws",
                "rsgi_version": "1.6",
                "path": "/room",
                "root_path": root_path,
                "query_string": "x=1",
                "scheme": "wss",
                "client": "10.1.2.3:4567",
                "authority": "api.example.test",
            }
            await ws.send_text("hello")
            assert await ws.receive_text() == "HELLO"
            await ws.send_bytes(b"\x00\x01")
            assert await ws.receive_bytes() == b"\x00\x01"
            await ws.send_text("bye")
            with pytest.raises(WebSocketDisconnect) as closed:
                await ws.receive_text()
            assert closed.value.code == 4001

        async with client.websocket_connect(f"{root_path}/room") as ws:
            await ws.receive_json()
            await ws.close()


@_CLIENT_MODES
@pytest.mark.parametrize(("layout", "root_path"), _RSGI_WS_LAYOUTS)
@pytest.mark.parametrize(("denied_path", "status"), [("/deny", 401), ("/ignore", 403)])
async def test_client_rsgi_mount_websocket_denials(
    mode: Literal["sync", "async"],
    layout: str,
    root_path: str,
    denied_path: str,
    status: int,
) -> None:
    """Verify RSGI mounts reject pre-accept close and ignored WebSocket upgrades with expected HTTP statuses."""
    app = _build_rsgi_websocket_app(layout)
    async with _UnifiedClient(mode, app, base_url="https://api.example.test", client=("10.1.2.3", 4567)) as client:
        with pytest.raises(WebSocketDenialError) as denial:
            async with client.websocket_connect(f"{root_path}{denied_path}"):
                pass
        assert denial.value.status_code == status


@pytest.mark.parametrize("prefix", ["/", "/api"])
def test_native_route_serves_http_while_covering_rsgi_mount_serves_websocket(prefix: str) -> None:
    """Verify a native ``GET`` route wins over an RSGI mount for HTTP while the mount receives the WebSocket."""
    native_path = prefix.rstrip("/") + "/status"
    app = Vertebra()

    @app.get(native_path)
    def native_status() -> dict[str, str]:
        return {"served_by": "native"}

    app.mount(prefix, _RsgiWebSocketEchoApp("rsgi"), protocol="rsgi")

    with SyncTestClient(app) as client:
        res = client.get(native_path)
        assert res.json() == {"served_by": "native"}
        with client.websocket_connect(native_path) as ws:
            assert ws.receive_json()["path"] == "/status"


async def test_websocket_handshake_timeout_cancels_server_task() -> None:
    """Verify hung ASGI WebSocket handshakes time out with TimeoutError and cancel the server task cleanly."""
    cancelled = False

    async def hung_ws(scope: dict[str, Any], receive: Any, send: Any) -> None:
        nonlocal cancelled
        del send
        if scope["type"] == "lifespan":
            return
        await receive()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled = True
            raise

    app = Vertebra()
    app.mount("/hang", hung_ws, protocol="asgi")

    async with AsyncTestClient(app) as client:
        before_tasks = set(asyncio.all_tasks())
        with pytest.raises(TimeoutError):
            async with client.websocket_connect("/hang/ws", handshake_timeout=0.05):
                pass
        assert cancelled is True
        assert set(asyncio.all_tasks()) == before_tasks
