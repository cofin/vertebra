# Testing WebSocket Endpoints

`websocket_connect` opens native WebSocket routes registered with
`@app.websocket`, including routes on nested `Vertebra` mounts, and drives
mounted ASGI and RSGI apps and `LiveStateTicketMount` / `LiveStatePlugin`.
Native routes run through the same router and handler adapter as the server,
so guards, dependencies, origin checks, and connect tokens behave the same in
tests. A native WebSocket route matches before any mount, so a route at
`/live/ws` answers upgrades even with an ASGI app mounted at `/live`; HTTP
requests to that path still reach the mount.

ASGI apps receive an in-process `websocket` scope; RSGI apps receive an RSGI
2.0 `ws` scope and WebSocket protocol, the same ones the server provides. A
WebSocket URL raises `WebSocketDenialError` with status `404` when no native
route or ASGI or RSGI mount covers it, or when the longest matching mount is a
WSGI app. Native HTTP routes are never WebSocket targets: a native HTTP route
path under an ASGI or RSGI mount prefix serves HTTP requests from the native
route and WebSocket requests from that mount.

Entering the client builds the native WebSocket routes, so a route whose
dependencies cannot resolve, or that conflicts with another route, raises
`ImproperConfigurationError` from `with SyncTestClient(app)` after the started
lifespans shut down. Routes registered after entry are picked up on the next
`websocket_connect`.

```python
import pytest

from vertebra import Vertebra, WebSocket
from vertebra.framework.exceptions import WebSocketDisconnect
from vertebra.testing import SyncTestClient, WebSocketDenialError


def build_app() -> Vertebra:
    app = Vertebra()

    @app.websocket("/echo/{name}")
    async def echo(socket: WebSocket, name: str) -> None:
        await socket.accept()
        async for text in socket.iter_text():
            if text == "boom":
                raise RuntimeError("handler failed")
            await socket.send_text(f"{name}: {text}")

    @app.websocket("/broken")
    async def broken(socket: WebSocket) -> None:
        raise RuntimeError("failed before accept")

    return app


def test_native_websocket_route() -> None:
    with SyncTestClient(build_app()) as client:
        with client.websocket_connect("/echo/ada") as ws:
            ws.send_text("hi")
            assert ws.receive_text() == "ada: hi"
            ws.send_text("boom")
            with pytest.raises(WebSocketDisconnect) as closed:
                ws.receive_text()
            assert closed.value.code == 1011
        with pytest.raises(WebSocketDenialError) as denied:
            with client.websocket_connect("/broken"):
                pass
        assert denied.value.status_code == 500


def test_native_websocket_route_raises_server_errors() -> None:
    with SyncTestClient(build_app(), raise_server_exceptions=True) as client:
        with pytest.raises(RuntimeError, match="failed before accept"):
            with client.websocket_connect("/broken"):
                pass
```

With `raise_server_exceptions=True`, an unexpected handler exception propagates
out of the session. With the default `False`, the client reports what the
server sends: HTTP `500` (`WebSocketDenialError`, close code `1011`) before
`accept()`, or close `1011` after it. Without the `websocket.http.response`
extension (`extensions={}`), a failure before `accept()` closes with `1011`
instead.

An RSGI 2.0 app that calls `protocol.close(status)` before `accept()` rejects the
upgrade with HTTP `status` (`403` unless it is a 4xx or 5xx code), and one that
returns without accepting is rejected with `403`; both raise
`WebSocketDenialError`. After `accept()`, `(reader, writer)` exchange messages
and `writer.close(code)` closes with that WebSocket close code (default `1000`):

```python
import pytest

from vertebra import Vertebra
from vertebra.testing import SyncTestClient, WebSocketDenialError


class EchoSocket:
    async def __rsgi__(self, scope, protocol) -> None:
        if scope.path == "/private":
            protocol.close(401)
            return
        reader, writer = await protocol.accept()
        message = await reader.read()
        await writer.write_str(f"{scope.path}:{message.data}")
        writer.close()


def test_rsgi_websocket_mount() -> None:
    app = Vertebra()
    app.mount("/rsgi", EchoSocket(), protocol="rsgi")

    with SyncTestClient(app) as client:
        with client.websocket_connect("/rsgi/room") as ws:
            ws.send_text("hi")
            assert ws.receive_text() == "/room:hi"
        with pytest.raises(WebSocketDenialError) as denied:
            with client.websocket_connect("/rsgi/private"):
                pass
        assert denied.value.status_code == 401
```

Open in-process WebSocket sessions with
`client.websocket_connect(...)`. `SyncTestClient.websocket_connect` yields a
`SyncWebSocketTestSession`, and `AsyncTestClient.websocket_connect` yields an
`AsyncWebSocketTestSession`:

- **Frame helpers**: Call `send_text`, `send_bytes`, `send_json`,
  `receive_text`, `receive_bytes`, `receive_json`, and `close` (all awaited on
  `AsyncWebSocketTestSession`). Receive helpers accept `timeout=` (default `5.0`
  seconds).
- **Subprotocol negotiation and handshake metadata**: Pass `subprotocols=(...)`
  and inspect `ws.accepted_subprotocol`, `ws.accepted_headers`, `ws.close_code`,
  `ws.close_reason`, and `ws.closed`. Any `Set-Cookie` headers sent during
  acceptance or denial update the client cookie jar.
- **HTTP upgrade denials**: When a route is unmatched or the server rejects the
  upgrade via `websocket.http.response.start`, `websocket_connect` raises
  `WebSocketDenialError` (a `WebSocketDisconnect` subclass) exposing
  `status_code`, `response`, `headers`, and `body`.
- **Close codes**: When the server closes before or after accepting, the session
  raises `WebSocketDisconnect` carrying the server close `code` and `reason`.
  Vertebra's WebSocket security and realtime auth layers use `4401` for
  unauthenticated sessions, `4403` for unauthorized topics or rejected origins,
  and `1013` when upstream token verification is temporarily unavailable.
- **Denial style**: The default scope advertises the `websocket.http.response`
  extension, so `LiveStateTicketMount` denies a missing ticket or a rejected
  origin with HTTP `401`/`403` (`WebSocketDenialError`), matching the ingress
  rejections that happen before the upgrade. Pass a mapping without that key,
  such as `extensions={}`, to make it close with `4401`/`4403`
  (`WebSocketDisconnect`) instead.

```python
from typing import Any
import pytest
from vertebra import Vertebra
from vertebra.framework.exceptions import WebSocketDisconnect
from vertebra.testing import (
    AsyncTestClient,
    SyncTestClient,
    WebSocketDenialError,
)


async def echo_ws_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
    if scope["type"] == "lifespan":
        while True:
            event = await receive()
            if event["type"] == "lifespan.startup":
                await send({"type": "lifespan.startup.complete"})
            elif event["type"] == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return
    headers = dict(scope.get("headers", ()))
    if headers.get(b"authorization") != b"Bearer test-token-placeholder":
        await send(
            {"type": "websocket.close", "code": 4401, "reason": "unauthenticated"}
        )
        return
    requested = scope.get("subprotocols", [])
    chosen = "vertebra.echo.v1" if "vertebra.echo.v1" in requested else None
    await send({"type": "websocket.accept", "subprotocol": chosen})
    while True:
        event = await receive()
        if event["type"] == "websocket.disconnect":
            return
        if "text" in event:
            await send({"type": "websocket.send", "text": event["text"]})


def test_sync_websocket_session() -> None:
    app = Vertebra()
    app.mount("/ws", echo_ws_app, protocol="asgi")

    with SyncTestClient(app) as client:
        with client.websocket_connect(
            "/ws/chat",
            subprotocols=("vertebra.echo.v1",),
            headers={"authorization": "Bearer test-token-placeholder"},
        ) as ws:
            assert ws.accepted_subprotocol == "vertebra.echo.v1"
            ws.send_json({"hello": "vertebra"})
            assert ws.receive_json() == {"hello": "vertebra"}

        with pytest.raises(WebSocketDisconnect) as exc_info:
            with client.websocket_connect("/ws/chat"):
                pass
        assert exc_info.value.code == 4401

        with pytest.raises(WebSocketDenialError) as denial:
            with client.websocket_connect("/unknown"):
                pass
        assert denial.value.status_code == 404


async def test_async_websocket_session() -> None:
    app = Vertebra()
    app.mount("/ws", echo_ws_app, protocol="asgi")

    async with AsyncTestClient(app) as client:
        async with client.websocket_connect(
            "/ws/chat",
            subprotocols=("vertebra.echo.v1",),
            headers={"authorization": "Bearer test-token-placeholder"},
        ) as ws:
            await ws.send_text("ping")
            assert await ws.receive_text() == "ping"
```

See [Testing LiveState Sockets](livestate.md) for the ticket flow and
`StateDeltaFrame` exchanges against `LiveStatePlugin`.
