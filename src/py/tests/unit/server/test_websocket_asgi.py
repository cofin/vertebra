"""Unit tests for the Python ASGI WebSocket session and pre-upgrade http.response rejection."""

import asyncio
import json
import struct
import threading
from typing import Any

import pytest

from vertebra._vertebra import (
    STREAM_FLAG_FINAL,
    STREAM_FLAG_STREAMING,
    _set_stream_sink,
    init_transport,
    submit_stream_frame,
)
from vertebra.framework.app import Vertebra
from vertebra.framework.exceptions import WebSocketDisconnect as RouteWebSocketDisconnect
from vertebra.framework.routing.websocket import WebSocket
from vertebra.server.dispatch.websocket import WebSocketRouter
from vertebra.server.protocols.asgi._websocket import (
    WebSocketDisconnect,
    WebSocketHandshakeResult,
    run_asgi_websocket,
)
from vertebra.server.protocols.asgi.ws_bridge import (
    _SESSION_OWNERS,
    _SESSION_OWNERS_LOCK,
    CHUNK_FLAG_FINAL,
    FLAG_FINAL,
    FLAG_HEADERS_SENT,
    OP_BINARY,
    OP_CLOSE,
    OP_OPEN,
    OP_TEXT,
    OUT_BINARY,
    OUT_CLOSE,
    OUT_TEXT,
    AsgiWebSocketRegistry,
    AsgiWebSocketRequest,
    AsgiWebSocketTarget,
)
from vertebra.server.protocols.rsgi import RsgiWebSocketApp


def test_websocket_disconnect_exception_attributes() -> None:
    """Verify WebSocketDisconnect stores close code and reason."""
    err = WebSocketDisconnect(code=1008, reason="policy violation")
    assert err.code == 1008
    assert err.reason == "policy violation"


async def test_asgi_websocket_accepts_subprotocol_and_exchanges_frames() -> None:
    """Verify standard websocket.connect -> websocket.accept -> receive/send -> close."""
    incoming: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=16)
    outgoing: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=16)
    handshake_future: asyncio.Future[WebSocketHandshakeResult] = asyncio.get_running_loop().create_future()

    async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        assert scope["type"] == "websocket"
        connect_msg = await receive()
        assert connect_msg["type"] == "websocket.connect"
        await send(
            {
                "type": "websocket.accept",
                "subprotocol": "chat.v1",
                "headers": [(b"x-session", b"abc")],
            }
        )
        msg = await receive()
        assert msg == {"type": "websocket.receive", "text": "ping"}
        await send({"type": "websocket.send", "text": "pong"})
        await send({"type": "websocket.close", "code": 1000, "reason": "done"})

    await incoming.put({"type": "websocket.receive", "text": "ping"})
    await incoming.put({"type": "websocket.disconnect", "code": 1000})

    scope: dict[str, Any] = {
        "type": "websocket",
        "path": "/ws",
        "subprotocols": ["chat.v1"],
        "headers": [],
    }

    await run_asgi_websocket(
        app,
        scope,
        incoming=incoming,
        outgoing=outgoing,
        handshake_future=handshake_future,
    )

    decision = await handshake_future
    assert decision.accepted is True
    assert decision.subprotocol == "chat.v1"
    assert decision.headers == [(b"x-session", b"abc")]

    sent_frame = await outgoing.get()
    assert sent_frame == {"type": "websocket.send", "text": "pong"}
    close_frame = await outgoing.get()
    assert close_frame == {"type": "websocket.close", "code": 1000, "reason": "done"}


async def test_asgi_websocket_pre_upgrade_http_response_rejection() -> None:
    """Verify websocket.http.response.start + body rejects handshake with custom status and body."""
    incoming: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=16)
    outgoing: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=16)
    handshake_future: asyncio.Future[WebSocketHandshakeResult] = asyncio.get_running_loop().create_future()

    async def rejecting_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        del scope
        msg = await receive()
        assert msg["type"] == "websocket.connect"
        await send(
            {
                "type": "websocket.http.response.start",
                "status": 403,
                "headers": [(b"content-type", b"application/json")],
            }
        )
        await send(
            {
                "type": "websocket.http.response.body",
                "body": b'{"error":"unauthorized"}',
                "more_body": False,
            }
        )

    scope: dict[str, Any] = {
        "type": "websocket",
        "path": "/ws/private",
        "headers": [],
        "extensions": {"websocket.http.response": {}},
    }

    await run_asgi_websocket(
        rejecting_app,
        scope,
        incoming=incoming,
        outgoing=outgoing,
        handshake_future=handshake_future,
    )

    decision = await handshake_future
    assert decision.accepted is False
    assert decision.status == 403
    assert decision.body == b'{"error":"unauthorized"}'


def _pack_open(
    conn_id: int, raw_path: bytes, *, secure: bool = False, host: str = "127.0.0.1", port: int = 8080
) -> bytes:
    host_bytes = host.encode("utf-8")
    return (
        struct.pack("<BQBHH", OP_OPEN, conn_id, int(secure), port, len(host_bytes))
        + host_bytes
        + struct.pack("<I", len(raw_path))
        + raw_path
    )


def _decode_out_stream(chunks: list[bytes]) -> list[tuple[int, bytes | tuple[int, str]]]:
    buf = b"".join(chunks)
    pos = 0
    out: list[tuple[int, bytes | tuple[int, str]]] = []
    pending_kind = 0
    pending_data: list[bytes] = []
    while pos < len(buf):
        kind = buf[pos]
        if kind in (OUT_TEXT, OUT_BINARY):
            flags = buf[pos + 1]
            (length,) = struct.unpack_from("<I", buf, pos + 2)
            pos += 6
            payload = buf[pos : pos + length]
            pos += length
            is_final = bool(flags & CHUNK_FLAG_FINAL)
            if pending_kind == 0 and is_final:
                out.append((kind, payload))
            else:
                pending_kind = kind
                pending_data.append(payload)
                if is_final:
                    out.append((pending_kind, b"".join(pending_data)))
                    pending_kind = 0
                    pending_data.clear()
        elif kind == OUT_CLOSE:
            code, reason_len = struct.unpack_from("<HH", buf, pos + 1)
            pos += 5
            reason = buf[pos : pos + reason_len].decode("utf-8")
            pos += reason_len
            out.append((OUT_CLOSE, (code, reason)))
        else:
            msg = f"unexpected record kind {kind}"
            raise AssertionError(msg)
    return out


async def test_ws_bridge_scope_chunking_mount_routing_and_shutdown() -> None:
    """Verify AsgiWebSocketRegistry propagates scope metadata, chunked frames, mounts, and shutdown."""
    raw_replies: list[tuple[int, int, bytes]] = []
    rejections: list[tuple[int, int, list[tuple[bytes, bytes]], bytes]] = []
    stream_frames: list[tuple[int, int, int, list[tuple[bytes | str, bytes | str]] | None, bytes]] = []
    captured_scopes: list[dict[str, Any]] = []
    disconnected: list[tuple[int, str]] = []

    async def sub_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        captured_scopes.append(scope)
        connect = await receive()
        assert connect == {"type": "websocket.connect"}
        await send(
            {
                "type": "websocket.accept",
                "subprotocol": "chat.v2",
                "headers": [(b"x-mounted", b"1")],
            }
        )
        msg1 = await receive()
        await send({"type": "websocket.send", "text": msg1["text"].upper()})
        msg2 = await receive()
        await send({"type": "websocket.send", "bytes": msg2["bytes"]})
        disc = await receive()
        disconnected.append((disc["code"], disc.get("reason", "")))

    registry = AsgiWebSocketRegistry(
        mounted_targets=[
            ("/sub", AsgiWebSocketTarget(app=sub_app, root_path="/sub", lifespan_state={"env": "test"})),
        ],
        submit_raw=lambda req_id, status, body: raw_replies.append((req_id, status, body)),
        submit_rejection=lambda req_id, status, hdrs, body: rejections.append((req_id, status, hdrs, body)),
        submit_stream=lambda req_id, status, flags, hdrs, body: stream_frames.append(
            (req_id, status, flags, list(hdrs) if hdrs is not None else None, bytes(body))
        ),
    )

    await registry.handle(
        AsgiWebSocketRequest(
            request_id=1,
            path="/missing",
            raw_path=b"/missing",
            raw_query=b"",
            headers=[],
            http_version="1.1",
            tls=False,
            client=("198.51.100.7", 40001),
            body=_pack_open(10, b"/missing"),
        )
    )
    assert rejections == [(1, 404, [], b"Not Found")]

    await registry.handle(
        AsgiWebSocketRequest(
            request_id=2,
            path="/sub/room%20a",
            raw_path=b"/sub/room%20a",
            raw_query=b"token=abc",
            headers=[(b"sec-websocket-protocol", b"chat.v1, chat.v2")],
            http_version="2",
            tls=False,
            client=("203.0.113.9", 51234),
            body=_pack_open(20, b"/sub/room%20a", secure=True, host="10.0.0.5", port=8443),
        )
    )
    assert registry.active_count == 1
    assert stream_frames[0][0] == 2
    assert stream_frames[0][1] == 101
    assert stream_frames[0][2] & FLAG_HEADERS_SENT
    assert stream_frames[0][3] == [(b"x-mounted", b"1"), (b"sec-websocket-protocol", b"chat.v2")]

    scope = captured_scopes[0]
    assert scope["scheme"] == "wss"
    assert scope["http_version"] == "2"
    assert scope["root_path"] == "/sub"
    assert scope["path"] == "/room a"
    assert scope["raw_path"] == b"/room%20a"
    assert scope["query_string"] == b"token=abc"
    assert scope["client"] == ("203.0.113.9", 51234)
    assert scope["server"] == ("10.0.0.5", 8443)
    assert scope["subprotocols"] == ["chat.v1", "chat.v2"]
    assert scope["state"] == {"env": "test"}

    await registry.handle(
        AsgiWebSocketRequest(
            request_id=3,
            path="/sub/room%20a",
            raw_path=b"/sub/room%20a",
            raw_query=b"",
            headers=[],
            http_version="2",
            tls=True,
            client=None,
            body=struct.pack("<BQB", OP_TEXT, 20, 0) + b"hel",
        )
    )
    await registry.handle(
        AsgiWebSocketRequest(
            request_id=4,
            path="/sub/room%20a",
            raw_path=b"/sub/room%20a",
            raw_query=b"",
            headers=[],
            http_version="2",
            tls=True,
            client=None,
            body=struct.pack("<BQB", OP_TEXT, 20, CHUNK_FLAG_FINAL) + b"lo",
        )
    )
    large_payload = b"z" * (40 * 1024)
    await registry.handle(
        AsgiWebSocketRequest(
            request_id=5,
            path="/sub/room%20a",
            raw_path=b"/sub/room%20a",
            raw_query=b"",
            headers=[],
            http_version="2",
            tls=True,
            client=None,
            body=struct.pack("<BQB", OP_BINARY, 20, CHUNK_FLAG_FINAL) + large_payload,
        )
    )
    await registry.handle(
        AsgiWebSocketRequest(
            request_id=6,
            path="/sub/room%20a",
            raw_path=b"/sub/room%20a",
            raw_query=b"",
            headers=[],
            http_version="2",
            tls=True,
            client=None,
            body=struct.pack("<BQH", OP_CLOSE, 20, 1000) + b"bye",
        )
    )
    await registry.close_all()

    assert [status for _, status, _ in raw_replies] == [204, 204, 204, 204]
    assert disconnected == [(1000, "bye")]
    assert stream_frames[-1][2] & FLAG_FINAL
    decoded = _decode_out_stream([frame[4] for frame in stream_frames[1:]])
    assert decoded == [(OUT_TEXT, b"HELLO"), (OUT_BINARY, large_payload)]
    assert registry.active_count == 0


async def test_ws_bridge_preupgrade_rejection_and_starlette_app() -> None:
    """Verify AsgiWebSocketRegistry drives a real Starlette WebSocket app and pre-upgrade rejection."""
    starlette_apps = pytest.importorskip("starlette.applications")
    starlette_routing = pytest.importorskip("starlette.routing")

    async def ws_endpoint(websocket: Any) -> None:
        if websocket.query_params.get("deny") == "1":
            await websocket.send_denial_response(
                pytest.importorskip("starlette.responses").JSONResponse({"error": "no"}, status_code=401)
            )
            return
        await websocket.accept()
        data = await websocket.receive_text()
        await websocket.send_text(f"echo:{data}")
        await websocket.close(code=1000, reason="ok")

    app = starlette_apps.Starlette(routes=[starlette_routing.WebSocketRoute("/ws", ws_endpoint)])
    rejections: list[tuple[int, int, list[tuple[bytes, bytes]], bytes]] = []
    stream_frames: list[tuple[int, int, int, bytes]] = []

    registry = AsgiWebSocketRegistry(
        root_target=AsgiWebSocketTarget(app=app),
        submit_raw=lambda _id, _s, _b: None,
        submit_rejection=lambda req_id, status, hdrs, body: rejections.append((req_id, status, hdrs, body)),
        submit_stream=lambda req_id, status, flags, _hdrs, body: stream_frames.append(
            (req_id, status, flags, bytes(body))
        ),
    )

    await registry.handle(
        AsgiWebSocketRequest(
            request_id=10,
            path="/ws",
            raw_path=b"/ws",
            raw_query=b"deny=1",
            headers=[],
            http_version="1.1",
            tls=False,
            client=("127.0.0.1", 12345),
            body=_pack_open(100, b"/ws"),
        )
    )
    assert len(rejections) == 1
    assert rejections[0][1] == 401
    assert rejections[0][3] == b'{"error":"no"}'

    await registry.handle(
        AsgiWebSocketRequest(
            request_id=11,
            path="/ws",
            raw_path=b"/ws",
            raw_query=b"",
            headers=[],
            http_version="1.1",
            tls=False,
            client=("127.0.0.1", 12346),
            body=_pack_open(101, b"/ws"),
        )
    )
    await registry.handle(
        AsgiWebSocketRequest(
            request_id=12,
            path="/ws",
            raw_path=b"/ws",
            raw_query=b"",
            headers=[],
            http_version="1.1",
            tls=False,
            client=None,
            body=struct.pack("<BQB", OP_TEXT, 101, CHUNK_FLAG_FINAL) + b"ping",
        )
    )
    await registry.close_all()
    decoded = _decode_out_stream([frame[3] for frame in stream_frames[1:]])
    assert decoded == [(OUT_TEXT, b"echo:ping"), (OUT_CLOSE, (1000, "ok"))]


class _RsgiEchoSocket:
    """RSGI app rejecting ``/deny`` with 401 and otherwise echoing upper-cased text until ``"bye"``."""

    async def __rsgi__(self, scope: Any, protocol: Any) -> None:
        if scope.path == "/deny":
            protocol.close(401)
            return
        transport = await protocol.accept()
        await transport.send_str(
            json.dumps(
                {
                    "proto": scope.proto,
                    "http_version": scope.http_version,
                    "path": scope.path,
                    "root_path": scope.root_path,
                    "query_string": scope.query_string,
                    "scheme": scope.scheme,
                    "client": scope.client,
                    "server": scope.server,
                }
            )
        )
        while True:
            message = await transport.receive()
            if message.kind == 0:
                return
            if message.data == "bye":
                protocol.close(4001)
                return
            await transport.send_str(message.data.upper())


def _ws_request(request_id: int, path: bytes, body: bytes, *, query: bytes = b"") -> AsgiWebSocketRequest:
    return AsgiWebSocketRequest(
        request_id=request_id,
        path=path.decode("latin-1"),
        raw_path=path,
        raw_query=query,
        headers=[(b"host", b"api.example.test")],
        http_version="2",
        tls=True,
        client=("203.0.113.9", 51234),
        body=body,
    )


async def test_ws_bridge_serves_rsgi_mount_websocket_protocol() -> None:
    """Verify an RSGI mount registered as ``RsgiWebSocketApp`` handles rejection, scope, echo, and close codes."""
    raw_replies: list[tuple[int, int, bytes]] = []
    rejections: list[tuple[int, int, list[tuple[bytes, bytes]], bytes]] = []
    stream_frames: list[tuple[int, int, int, bytes]] = []

    registry = AsgiWebSocketRegistry(
        mounted_targets=[("/rsgi", AsgiWebSocketTarget(app=RsgiWebSocketApp(_RsgiEchoSocket()), root_path="/rsgi"))],
        submit_raw=lambda req_id, status, body: raw_replies.append((req_id, status, body)),
        submit_rejection=lambda req_id, status, hdrs, body: rejections.append((req_id, status, hdrs, body)),
        submit_stream=lambda req_id, status, flags, hdrs, body: stream_frames.append(
            (req_id, status, flags, bytes(body))
        ),
    )

    await registry.handle(_ws_request(1, b"/rsgi/deny", _pack_open(10, b"/rsgi/deny")))
    assert rejections == [(1, 401, [], b"")]
    assert registry.active_count == 0

    await registry.handle(
        _ws_request(2, b"/rsgi/room%20a", _pack_open(20, b"/rsgi/room%20a", host="10.0.0.5", port=8443), query=b"q=1")
    )
    assert stream_frames[0][:2] == (2, 101)
    assert stream_frames[0][2] & FLAG_HEADERS_SENT
    await registry.handle(_ws_request(3, b"/rsgi/room%20a", struct.pack("<BQB", OP_TEXT, 20, CHUNK_FLAG_FINAL) + b"hi"))
    await registry.handle(
        _ws_request(4, b"/rsgi/room%20a", struct.pack("<BQB", OP_TEXT, 20, CHUNK_FLAG_FINAL) + b"bye")
    )
    await registry.close_all()

    assert [status for _, status, _ in raw_replies] == [204, 204]
    decoded = _decode_out_stream([frame[3] for frame in stream_frames[1:]])
    scope_kind, scope_json = decoded[0]
    assert scope_kind == OUT_TEXT
    assert isinstance(scope_json, bytes)
    assert json.loads(scope_json) == {
        "proto": "ws",
        "http_version": "2",
        "path": "/room a",
        "root_path": "/rsgi",
        "query_string": "q=1",
        "scheme": "wss",
        "client": "203.0.113.9:51234",
        "server": "10.0.0.5:8443",
    }
    assert decoded[1:] == [(OUT_TEXT, b"HI"), (OUT_CLOSE, (4001, ""))]
    assert stream_frames[-1][2] & FLAG_FINAL
    assert registry.active_count == 0


@pytest.mark.parametrize(
    ("path", "expected_status"),
    [("/api/legacy/ws", 404), ("/api/legacy", 404), ("/api/legacyx/ws", 101), ("/api/ws", 101)],
)
async def test_ws_bridge_blocked_prefix_denies_instead_of_falling_through(path: str, expected_status: int) -> None:
    """Verify a blocked WSGI mount prefix answers 404 rather than reaching the shorter ASGI mount it shadows."""
    rejections: list[tuple[int, int]] = []
    stream_statuses: list[int] = []

    async def api_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        await receive()
        await send({"type": "websocket.accept"})
        await receive()

    registry = AsgiWebSocketRegistry(
        mounted_targets=[("/api", AsgiWebSocketTarget(app=api_app, root_path="/api"))],
        blocked_prefixes=["/api/legacy"],
        submit_raw=lambda _req_id, _status, _body: None,
        submit_rejection=lambda req_id, status, _hdrs, _body: rejections.append((req_id, status)),
        submit_stream=lambda _req_id, status, _flags, _hdrs, _body: stream_statuses.append(status),
    )
    raw_path = path.encode("latin-1")
    await registry.handle(_ws_request(1, raw_path, _pack_open(1, raw_path)))
    await registry.close_all()

    if expected_status == 404:
        assert rejections == [(1, 404)]
        assert stream_statuses == []
    else:
        assert rejections == []
        assert stream_statuses[0] == 101


class _BridgeRecorder:
    def __init__(self) -> None:
        self.rejections: list[tuple[int, int]] = []
        self.replies: list[tuple[int, int]] = []
        self.statuses: list[int] = []
        self.frames: list[bytes] = []

    def registry(self, app: Vertebra, **kwargs: Any) -> AsgiWebSocketRegistry:
        return AsgiWebSocketRegistry(
            websocket_router=WebSocketRouter.from_app(app),
            submit_raw=lambda req_id, status, _body: self.replies.append((req_id, status)),
            submit_rejection=lambda req_id, status, _hdrs, _body: self.rejections.append((req_id, status)),
            submit_stream=self._stream,
            **kwargs,
        )

    def _stream(self, _req_id: int, status: int, _flags: int, _hdrs: Any, body: bytes) -> None:
        self.statuses.append(status)
        if status != 101 or body:
            self.frames.append(bytes(body))

    def records(self) -> list[tuple[int, bytes | tuple[int, str]]]:
        return _decode_out_stream(self.frames)


async def _open(registry: AsgiWebSocketRegistry, request_id: int, path: bytes) -> None:
    await registry.handle(_ws_request(request_id, path, _pack_open(request_id, path)))


async def _settle(condition: Any) -> None:
    for _ in range(200):
        if condition():
            return
        await asyncio.sleep(0.005)


def _native_app(seen: list[Any]) -> Vertebra:
    app = Vertebra()

    @app.websocket("/ws")
    async def native(socket: WebSocket) -> None:
        await socket.accept()
        seen.append(("native", socket.path))
        await socket.send_text("native")

    return app


async def _mount_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
    await receive()
    await send({"type": "websocket.accept"})
    await send({"type": "websocket.send", "text": f"mount:{scope['root_path']}{scope['path']}"})
    await send({"type": "websocket.close", "code": 1000})


async def test_native_route_beats_covering_asgi_mount() -> None:
    """Verify a native route is served ahead of an ASGI target covering the same path."""
    seen: list[Any] = []
    recorder = _BridgeRecorder()
    registry = recorder.registry(_native_app(seen), root_target=AsgiWebSocketTarget(app=_mount_app))

    await _open(registry, 1, b"/ws")
    await _settle(lambda: (OUT_CLOSE, (1000, "")) in recorder.records())

    assert seen == [("native", "/ws")]
    assert recorder.records() == [(OUT_TEXT, b"native"), (OUT_CLOSE, (1000, ""))]


@pytest.mark.parametrize(("path", "expected"), [(b"/legacy/ws", 101), (b"/legacy/other", 404)])
async def test_native_route_under_wsgi_prefix_is_served(path: bytes, expected: int) -> None:
    """Verify a native route under a blocked WSGI prefix is served while its siblings are denied."""
    app = Vertebra()

    @app.websocket("/legacy/ws")
    async def legacy(socket: WebSocket) -> None:
        await socket.accept()

    recorder = _BridgeRecorder()
    registry = recorder.registry(app, blocked_prefixes=["/legacy"])

    await _open(registry, 1, path)
    await registry.close_all()

    if expected == 404:
        assert recorder.rejections == [(1, 404)]
    else:
        assert recorder.statuses[0] == 101


async def test_unmatched_path_falls_back_to_mounts() -> None:
    """Verify a path no native route matches reaches the mount target."""
    recorder = _BridgeRecorder()
    registry = recorder.registry(
        _native_app([]),
        mounted_targets=[("/chat", AsgiWebSocketTarget(app=_mount_app, root_path="/chat"))],
    )

    await _open(registry, 1, b"/chat/room")
    await _settle(lambda: (OUT_CLOSE, (1000, "")) in recorder.records())

    assert recorder.records() == [(OUT_TEXT, b"mount:/chat/room"), (OUT_CLOSE, (1000, ""))]


async def test_native_handler_exception_after_accept_closes_1011() -> None:
    """Verify an error raised after accept closes the connection with 1011."""
    app = Vertebra()

    @app.websocket("/boom")
    async def boom(socket: WebSocket) -> None:
        await socket.accept()
        msg = "handler failed"
        raise RuntimeError(msg)

    recorder = _BridgeRecorder()
    registry = recorder.registry(app)

    await _open(registry, 1, b"/boom")
    await _settle(lambda: bool(recorder.records()))

    assert recorder.statuses[0] == 101
    assert [record for record in recorder.records() if record[0] == OUT_CLOSE] == [(OUT_CLOSE, (1011, ""))]


async def test_close_all_drains_native_session() -> None:
    """Verify shutdown delivers a 1001 disconnect to a waiting native handler."""
    codes: list[int] = []
    app = Vertebra()

    @app.websocket("/wait")
    async def wait(socket: WebSocket) -> None:
        await socket.accept()
        try:
            await socket.receive_text()
        except RouteWebSocketDisconnect as exc:
            codes.append(exc.code)

    recorder = _BridgeRecorder()
    registry = recorder.registry(app)

    await _open(registry, 1, b"/wait")
    assert registry.active_count == 1
    await registry.close_all()

    assert codes == [1001]
    assert registry.active_count == 0


async def _echo_until_disconnect(_scope: dict[str, Any], receive: Any, send: Any) -> None:
    await receive()
    await send({"type": "websocket.accept"})
    while (await receive())["type"] != "websocket.disconnect":
        pass


async def _accept_and_close(_scope: dict[str, Any], receive: Any, send: Any) -> None:
    await receive()
    await send({"type": "websocket.accept"})
    await send({"type": "websocket.close", "code": 4000, "reason": "done"})


@pytest.mark.parametrize(
    ("app", "client_closes", "expected_records"),
    [
        (_echo_until_disconnect, True, []),
        (_accept_and_close, False, [(OUT_CLOSE, (4000, "done"))]),
    ],
)
async def test_session_end_submits_final_streaming_frame_through_native_transport(
    app: Any, client_closes: bool, expected_records: list[Any]
) -> None:
    """Verify every session end reaches the native stream transport as a final streaming frame."""
    init_transport()
    delivered: list[tuple[int, int, bytes]] = []

    def sink(req_id: int, _status: int, flags: int, _headers: Any, body: bytes) -> bool:
        delivered.append((req_id, flags, bytes(body)))
        return True

    _set_stream_sink(sink)
    try:
        registry = AsgiWebSocketRegistry(
            root_target=AsgiWebSocketTarget(app=app),
            submit_raw=lambda _req_id, _status, _body: None,
            submit_rejection=lambda _req_id, _status, _hdrs, _body: None,
            submit_stream=submit_stream_frame,
        )
        await _open(registry, 7, b"/ws")
        if client_closes:
            await registry.handle(_ws_request(8, b"/ws", struct.pack("<BQH", OP_CLOSE, 7, 1000)))
        await _settle(lambda: any(flags & STREAM_FLAG_FINAL for _, flags, _ in delivered))
        await registry.close_all()
    finally:
        _set_stream_sink(None)

    assert {req_id for req_id, _, _ in delivered} == {7}
    assert all(flags & STREAM_FLAG_STREAMING for _, flags, _ in delivered)
    assert [bool(flags & STREAM_FLAG_FINAL) for _, flags, _ in delivered][-1:] == [True]
    assert _decode_out_stream([body for _, _, body in delivered[1:]]) == expected_records
    assert registry.active_count == 0


async def test_frame_polled_by_another_registry_reaches_the_session_owner() -> None:
    """Verify a frame received by a registry that did not open the session is served on the owner's loop."""
    app = Vertebra()

    @app.websocket("/ws")
    async def echo(socket: WebSocket) -> None:
        await socket.accept()
        await socket.send_text(f"echo:{await socket.receive_text()}")
        await socket.close()

    owner_recorder = _BridgeRecorder()
    owner = owner_recorder.registry(app)
    receiver_recorder = _BridgeRecorder()
    receiver = receiver_recorder.registry(app)
    owner_loop = asyncio.new_event_loop()
    owner_thread = threading.Thread(target=owner_loop.run_forever, daemon=True)
    owner_thread.start()
    try:
        asyncio.run_coroutine_threadsafe(_open(owner, 1, b"/ws"), owner_loop).result(timeout=5.0)
        await receiver.handle(_ws_request(2, b"/ws", struct.pack("<BQB", OP_TEXT, 1, CHUNK_FLAG_FINAL) + b"hi"))
        await _settle(lambda: (OUT_CLOSE, (1000, "")) in owner_recorder.records())
    finally:
        asyncio.run_coroutine_threadsafe(owner.close_all(), owner_loop).result(timeout=5.0)
        owner_loop.call_soon_threadsafe(owner_loop.stop)
        owner_thread.join(timeout=5.0)
        owner_loop.close()

    assert owner_recorder.records() == [(OUT_TEXT, b"echo:hi"), (OUT_CLOSE, (1000, ""))]
    assert owner_recorder.replies == [(2, 204)]
    assert receiver_recorder.replies == []


def _make_echo_registry(replies: list[tuple[int, int, bytes]] | None = None) -> AsgiWebSocketRegistry:
    return AsgiWebSocketRegistry(
        root_target=AsgiWebSocketTarget(app=_echo_until_disconnect),
        submit_raw=(
            (lambda req_id, status, body: replies.append((req_id, status, body)))
            if replies is not None
            else (lambda _req_id, _status, _body: None)
        ),
        submit_rejection=lambda _req_id, _status, _hdrs, _body: None,
        submit_stream=lambda _req_id, _status, _flags, _hdrs, _body: None,
    )


class _ForwardBehaviorRegistry(AsgiWebSocketRegistry):
    def __init__(self, mode: str, started: threading.Event | None = None) -> None:
        super().__init__(
            root_target=AsgiWebSocketTarget(app=_echo_until_disconnect),
            submit_raw=lambda _req_id, _status, _body: None,
            submit_rejection=lambda _req_id, _status, _hdrs, _body: None,
            submit_stream=lambda _req_id, _status, _flags, _hdrs, _body: None,
        )
        self._mode = mode
        self._started = started

    async def handle(self, req: AsgiWebSocketRequest) -> None:
        del req
        if self._mode == "cancel_remote":
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
            await asyncio.sleep(0)
            return
        if self._mode == "runtime_error":
            await asyncio.sleep(0)
            msg = "Event loop is closed"
            raise RuntimeError(msg)
        if self._mode == "block":
            if self._started is not None:
                self._started.set()
            await asyncio.Event().wait()


@pytest.mark.parametrize(("conn_id", "teardown"), [(7, "drop"), (8, "close_all")])
async def test_stale_session_teardown_preserves_reused_conn_id_owner(conn_id: int, teardown: str) -> None:
    """Verify stale `_drop_session` and `close_all` calls do not evict a new owner reusing `conn_id`."""
    registry_a = _make_echo_registry()
    registry_b = _make_echo_registry()
    loop = asyncio.get_running_loop()
    dropped = None
    try:
        await _open(registry_a, conn_id, b"/ws")
        await _open(registry_b, conn_id, b"/ws")
        if teardown == "drop":
            dropped = registry_a._drop_session(conn_id)
        else:
            await registry_a.close_all()
        with _SESSION_OWNERS_LOCK:
            owner = _SESSION_OWNERS.get(conn_id)
        assert owner is not None
        assert owner[0] is registry_b
        assert owner[1] is loop
    finally:
        if dropped is not None:
            dropped.incoming.put_nowait({"type": "websocket.disconnect", "code": 1000})
        await registry_a.close_all()
        await registry_b.close_all()
    with _SESSION_OWNERS_LOCK:
        assert conn_id not in _SESSION_OWNERS


async def test_stale_session_teardown_preserves_same_registry_on_different_loop() -> None:
    """Verify teardown checks both registry and loop identity before removing `_SESSION_OWNERS`."""
    registry = _make_echo_registry()
    conn_id = 15
    other_loop = asyncio.new_event_loop()
    dropped = None
    try:
        await _open(registry, conn_id, b"/ws")
        with _SESSION_OWNERS_LOCK:
            _SESSION_OWNERS[conn_id] = (registry, other_loop)
        dropped = registry._drop_session(conn_id)
        with _SESSION_OWNERS_LOCK:
            assert _SESSION_OWNERS.get(conn_id) == (registry, other_loop)
    finally:
        with _SESSION_OWNERS_LOCK:
            if _SESSION_OWNERS.get(conn_id) == (registry, other_loop):
                _SESSION_OWNERS.pop(conn_id, None)
        if dropped is not None:
            dropped.incoming.put_nowait({"type": "websocket.disconnect", "code": 1000})
        await registry.close_all()
        other_loop.close()


@pytest.mark.parametrize(("conn_id", "teardown"), [(9, "drop"), (10, "close_all")])
async def test_matching_owner_teardown_releases_session_owner(conn_id: int, teardown: str) -> None:
    """Verify matching `_drop_session` and `close_all` calls remove `conn_id` from `_SESSION_OWNERS`."""
    registry = _make_echo_registry()
    loop = asyncio.get_running_loop()
    dropped = None
    try:
        await _open(registry, conn_id, b"/ws")
        with _SESSION_OWNERS_LOCK:
            assert _SESSION_OWNERS.get(conn_id) == (registry, loop)
        if teardown == "drop":
            dropped = registry._drop_session(conn_id)
        else:
            await registry.close_all()
        with _SESSION_OWNERS_LOCK:
            assert conn_id not in _SESSION_OWNERS
    finally:
        if dropped is not None:
            dropped.incoming.put_nowait({"type": "websocket.disconnect", "code": 1000})
        await registry.close_all()


async def _drain_loop_tasks() -> None:
    current = asyncio.current_task()
    pending = [task for task in asyncio.all_tasks() if task is not current]
    for task in pending:
        task.cancel()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)


@pytest.mark.parametrize(("mode", "conn_id"), [("cancel_remote", 11), ("runtime_error", 12), ("closed_loop", 13)])
async def test_forward_submits_410_on_remote_cancellation_or_runtime_error(mode: str, conn_id: int) -> None:
    """Verify `_forward` answers 410 cleanly when the remote loop cancels or raises `RuntimeError`."""
    replies: list[tuple[int, int, bytes]] = []
    receiver = _make_echo_registry(replies)
    remote_registry = _ForwardBehaviorRegistry(mode)
    remote_loop = asyncio.new_event_loop()
    remote_thread: threading.Thread | None = None
    if mode == "closed_loop":
        remote_loop.close()
    else:
        remote_thread = threading.Thread(target=remote_loop.run_forever, daemon=True)
        remote_thread.start()
    req = _ws_request(100 + conn_id, b"/ws", struct.pack("<BQB", OP_TEXT, conn_id, CHUNK_FLAG_FINAL) + b"ping")
    with _SESSION_OWNERS_LOCK:
        _SESSION_OWNERS[conn_id] = (remote_registry, remote_loop)
    try:
        await receiver.handle(req)
    finally:
        with _SESSION_OWNERS_LOCK:
            if _SESSION_OWNERS.get(conn_id) == (remote_registry, remote_loop):
                _SESSION_OWNERS.pop(conn_id, None)
        if remote_thread is not None:
            asyncio.run_coroutine_threadsafe(_drain_loop_tasks(), remote_loop).result(timeout=5.0)
            remote_loop.call_soon_threadsafe(remote_loop.stop)
            remote_thread.join(timeout=5.0)
            remote_loop.close()

    assert replies == [(100 + conn_id, 410, b"")]


async def test_forward_propagates_local_task_cancellation() -> None:
    """Verify cancelling the local task awaiting `_forward` propagates `asyncio.CancelledError`."""
    replies: list[tuple[int, int, bytes]] = []
    receiver = _make_echo_registry(replies)
    started = threading.Event()
    remote_registry = _ForwardBehaviorRegistry("block", started=started)
    remote_loop = asyncio.new_event_loop()
    remote_thread = threading.Thread(target=remote_loop.run_forever, daemon=True)
    remote_thread.start()
    conn_id = 14
    req = _ws_request(114, b"/ws", struct.pack("<BQB", OP_TEXT, conn_id, CHUNK_FLAG_FINAL) + b"ping")
    with _SESSION_OWNERS_LOCK:
        _SESSION_OWNERS[conn_id] = (remote_registry, remote_loop)
    try:
        task = asyncio.create_task(receiver.handle(req))
        assert await asyncio.to_thread(started.wait, 5.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        with _SESSION_OWNERS_LOCK:
            if _SESSION_OWNERS.get(conn_id) == (remote_registry, remote_loop):
                _SESSION_OWNERS.pop(conn_id, None)
        asyncio.run_coroutine_threadsafe(_drain_loop_tasks(), remote_loop).result(timeout=5.0)
        remote_loop.call_soon_threadsafe(remote_loop.stop)
        remote_thread.join(timeout=5.0)
        remote_loop.close()

    assert replies == []


async def test_ws_bridge_accepts_empty_tuple_headers_on_data_frames() -> None:
    """AsgiWebSocketRegistry handles OP_TEXT/OP_BINARY/OP_CLOSE with empty tuple headers after OP_OPEN."""
    replies: list[tuple[int, int, bytes]] = []
    stream_frames: list[tuple[int, int, int, Any, bytes]] = []
    received_headers: list[list[tuple[bytes, bytes]]] = []

    async def echo_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        received_headers.append(list(scope["headers"]))
        connect = await receive()
        assert connect["type"] == "websocket.connect"
        await send({"type": "websocket.accept"})
        msg = await receive()
        assert msg == {"type": "websocket.receive", "text": "hello"}
        await send({"type": "websocket.send", "text": "echo:hello"})
        disc = await receive()
        assert disc["type"] == "websocket.disconnect"

    registry = AsgiWebSocketRegistry(
        root_target=AsgiWebSocketTarget(app=echo_app),
        submit_raw=lambda req_id, status, body: replies.append((req_id, status, body)),
        submit_rejection=lambda req_id, status, _hdrs, body: replies.append((req_id, status, body)),
        submit_stream=lambda req_id, status, flags, hdrs, chunk: stream_frames.append(
            (req_id, status, flags, hdrs, chunk)
        ),
    )

    open_req = AsgiWebSocketRequest(
        request_id=201,
        path="/ws",
        raw_path=b"/ws",
        raw_query=b"",
        headers=[(b"x-handshake", b"present")],
        http_version="1.1",
        tls=False,
        client=("127.0.0.1", 1234),
        body=_pack_open(77, b"/ws"),
    )
    text_req = AsgiWebSocketRequest(
        request_id=202,
        path="/",
        raw_path=b"",
        raw_query=b"",
        headers=(),
        http_version="1.1",
        tls=False,
        client=None,
        body=struct.pack("<BQB", OP_TEXT, 77, CHUNK_FLAG_FINAL) + b"hello",
    )
    close_req = AsgiWebSocketRequest(
        request_id=203,
        path="/",
        raw_path=b"",
        raw_query=b"",
        headers=(),
        http_version="1.1",
        tls=False,
        client=None,
        body=struct.pack("<BQH", OP_CLOSE, 77, 1000),
    )

    await registry.handle(open_req)
    await registry.handle(text_req)
    await registry.handle(close_req)
    await registry.close_all()

    assert received_headers == [[(b"x-handshake", b"present")]]
    assert (202, 204, b"") in replies
    assert (203, 204, b"") in replies
