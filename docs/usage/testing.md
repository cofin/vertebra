# Testing

Test Vertebra applications in `pytest` without opening network sockets.
`vertebra.testing` provides `SyncTestClient` and `AsyncTestClient`, driving the
compiled dispatch pipeline, dependency injection scopes, guards, exception
handlers, `before_send` hooks, cookies, streaming responses, mounted
sub-applications, ASGI WebSocket sessions, and app lifespan.

## Synchronous Testing with SyncTestClient

Use `SyncTestClient` (or `create_test_client`) as a context manager to run
`app.startup()` on entry, dispatch requests through the real pipeline, and run
`app.shutdown()` on exit on one shared event loop:

```python
from vertebra import Controller, NamedDependency, Provider, Vertebra, get
from vertebra.testing import SyncTestClient


class OrderRepo:
    def fetch_status(self, order_id: int) -> str:
        return "paid"


class OrderController(Controller):
    path = "/orders"
    dependencies = {"repo": Provider(OrderRepo, scope="app")}

    @get("/{order_id:int}", name="orders.detail")
    def get_order(
        self, order_id: int, repo: NamedDependency[OrderRepo]
    ) -> dict[str, int | str]:
        return {"order_id": order_id, "status": repo.fetch_status(order_id)}


def test_order_endpoint() -> None:
    app = Vertebra(route_handlers=[OrderController])
    with SyncTestClient(app) as client:
        response = client.get("/orders/7")
        assert response.status_code == 200
        assert response.json() == {"order_id": 7, "status": "paid"}

        missing = client.get("/orders/not-an-int")
        assert missing.status_code == 404
```

One app can serve several clients in turn, and a client can be entered again
after it exits: each entry starts a new lifespan with fresh app-scoped
dependencies.

## Asynchronous Testing with AsyncTestClient

Use `AsyncTestClient` (or `create_async_test_client`) inside `pytest` async
tests with `anyio` so handlers, async DI providers, and lifespan hooks execute
directly on your test event loop:

```python
import pytest
from vertebra import Vertebra, get
from vertebra.testing import AsyncTestClient


@get("/items/{item_id:int}")
async def get_item(item_id: int) -> dict[str, int]:
    return {"item_id": item_id}


@pytest.mark.anyio
async def test_async_client() -> None:
    app = Vertebra(route_handlers=[get_item])
    async with AsyncTestClient(app) as client:
        response = await client.get("/items/42")
        assert response.is_success
        assert response.json() == {"item_id": 42}
```

## Lifespan and Dependency Overrides

Entering `SyncTestClient` or `AsyncTestClient` runs `on_startup` hooks and closes
resources with `on_shutdown` on exit (`run_lifespan=False` disables this).
Pass test doubles through `Vertebra(dependencies=...)` to override providers:

```python
from vertebra import Provider, State, TypeDependency, Vertebra, get
from vertebra.testing import create_test_client


class Mailer:
    def send(self, recipient: str) -> str:
        return f"queued:{recipient}"


class StubMailer(Mailer):
    def send(self, recipient: str) -> str:
        return f"stub:{recipient}"


@get("/notify/{user}")
def notify(
    user: str, mailer: TypeDependency[Mailer], state: State
) -> dict[str, object]:
    return {"sent": mailer.send(user), "ready": state["ready"]}


def test_lifespan_and_di_override() -> None:
    app = Vertebra(
        route_handlers=[notify],
        dependencies={Mailer: Provider(StubMailer, scope="app")},
    )

    @app.on_startup
    def boot() -> None:
        app.state["ready"] = True

    with create_test_client(app) as client:
        res = client.get("/notify/ada")
        assert res.json() == {"sent": "stub:ada", "ready": True}
```

## Cookies, Headers, and Reverse URLs

Each client maintains a cookie jar updated automatically from `Set-Cookie`
headers (including `Max-Age=0` deletions), and binds the application to every
native `Request` so `request.url_for(...)` works inside handlers:

```python
from vertebra import FromCookie, Vertebra, get, post
from vertebra._vertebra import Request, Response
from vertebra.testing import SyncTestClient


@post("/login")
def login() -> Response:
    return Response(
        200,
        b"ok",
        headers=[("set-cookie", "session=tok-1; Path=/")],
    )


@get("/me", name="users.me")
def me(
    request: Request,
    session: FromCookie[str] = "",
) -> dict[str, str]:
    return {"session": session, "self": request.url_for("users.me")}


def test_cookies_and_url_for() -> None:
    app = Vertebra(route_handlers=[login, me])
    with SyncTestClient(app) as client:
        login_res = client.post("/login")
        assert login_res.cookies == {"session": "tok-1"}
        assert client.get("/me").json() == {
            "session": "tok-1",
            "self": "/me",
        }
```

## Error Handling and Server Exceptions

By default (`raise_server_exceptions=False`), exceptions route through custom
`exception_handlers`, `ProblemDetailsPlugin`, `after_exception`, and
`before_send` hooks. Set `raise_server_exceptions=True` to propagate unexpected
server exceptions directly to `pytest`:

```python
import pytest
from vertebra import ProblemDetailsConfig, ProblemDetailsPlugin, Vertebra, get
from vertebra.testing import SyncTestClient


@get("/boom")
def boom() -> str:
    raise RuntimeError("boom")


def test_error_handling_modes() -> None:
    app = Vertebra(
        route_handlers=[boom],
        plugins=[
            ProblemDetailsPlugin(
                ProblemDetailsConfig(enable_for_all_http_exceptions=True)
            )
        ],
    )
    with SyncTestClient(app) as client:
        assert client.get("/missing").status_code == 404
        assert client.get("/boom").status_code == 500

    with SyncTestClient(app, raise_server_exceptions=True) as strict_client:
        with pytest.raises(RuntimeError, match="boom"):
            strict_client.get("/boom")
```

## Streaming and Server-Sent Events

Generator and async-generator handlers stream frames into `TestResponse`,
exposing `.content`, `.iter_bytes()`, `.iter_lines()`, and `.iter_sse()`:

```python
from collections.abc import AsyncIterator
import pytest
from vertebra import Vertebra, get
from vertebra.testing import AsyncTestClient


@get("/events")
async def events() -> tuple[int, list[tuple[str, str]], AsyncIterator[bytes]]:
    async def stream() -> AsyncIterator[bytes]:
        yield b"event: tick\ndata: 1\n\n"
        yield b"data: 2\n\n"

    return 200, [("content-type", "text/event-stream")], stream()


@pytest.mark.anyio
async def test_sse_stream() -> None:
    app = Vertebra(route_handlers=[events])
    async with AsyncTestClient(app) as client:
        response = await client.get("/events")
        assert list(response.iter_sse()) == [
            {"event": "tick", "data": "1"},
            {"event": "message", "data": "2"},
        ]
```

## Testing Mounted Sub-Applications

`SyncTestClient` and `AsyncTestClient` dispatch requests into mounted `Vertebra`,
ASGI, WSGI, and RSGI sub-applications registered with `app.mount(...)` using the
same rules as the server runtime:

- **Segment-boundary prefix matching**: A mount at `/admin` matches `/admin`
  (dispatched as `/`) and `/admin/users` (dispatched as `/users`), never sibling
  paths such as `/admin2`. Longer prefixes win over shorter ones, and native
  routes registered on the parent app take precedence over mounts.
- **Lazy string mounts**: Import specs such as `"myapp.admin:create_app()"` or
  `"myapp.legacy:wsgi_app"` resolve once per client and are cached across
  subsequent requests.
- **Nested `Vertebra` apps**: Sub-applications can mount further sub-apps; each
  layer strips its own prefix and accumulates `root_path`.
- **Mount lifespans**: Entering `SyncTestClient` or `AsyncTestClient` with the
  default `run_lifespan=True` starts mounted `Vertebra` and ASGI lifespans
  (including nested mounts) before dispatching requests and shuts them down on
  exit, preserving each mount's lifespan state.
- **Shared cookie jar**: `Set-Cookie` headers returned by mounted
  sub-applications update the client cookie jar and are sent on follow-up
  requests to both native and mounted routes.
- **Proxy headers**: With `proxy_headers_config`, a client address (`client=`)
  in `trusted_hosts` gets the forwarded `Host`, scheme, and client address on
  every request and WebSocket handshake, mounted ones included, as it would
  behind the server. Other peers keep the raw values and lose forwarding
  headers when `strip_untrusted` is set.
- **Mounted streams and SSE**: Streamed and SSE responses from mounted ASGI
  apps and nested `Vertebra` apps are buffered into `TestResponse`, and
  `iter_sse()` reads every event. The client waits for the app to finish the
  response, so tests must use finite streams.

```python
from vertebra import FromCookie, Vertebra, get, post
from vertebra._vertebra import Response
from vertebra.testing import SyncTestClient


@post("/session")
def start_admin_session() -> Response:
    return Response(
        200,
        b"ok",
        headers=[("set-cookie", "admin_tok=test-token-placeholder; Path=/")],
    )


@get("/status")
def admin_status(admin_tok: FromCookie[str] = "") -> dict[str, object]:
    return {"ready": admin_app.state.get("booted", False), "token": admin_tok}


admin_app = Vertebra(route_handlers=[start_admin_session, admin_status])


@admin_app.on_startup
def boot_admin() -> None:
    admin_app.state["booted"] = True


def test_mounted_vertebra_sub_app() -> None:
    root_app = Vertebra()
    root_app.mount("/admin", admin_app)

    with SyncTestClient(root_app) as client:
        assert client.get("/admin2/status").status_code == 404
        assert client.post("/admin/session").status_code == 200
        res = client.get("/admin/status")
        assert res.status_code == 200
        assert res.json() == {
            "ready": True,
            "token": "test-token-placeholder",
        }
```

## Testing WebSocket Endpoints

`websocket_connect` opens native WebSocket routes registered with
`@app.websocket`, including routes on nested `Vertebra` mounts, and drives
mounted ASGI and RSGI apps and `LiveStateTicketMount` / `LiveStatePlugin`.
Native routes run through the same router and handler adapter as the server,
so guards, dependencies, origin checks, and connect tokens behave the same in
tests. A native WebSocket route matches before any mount, so a route at
`/live/ws` answers upgrades even with an ASGI app mounted at `/live`; HTTP
requests to that path still reach the mount.

ASGI apps receive an in-process `websocket` scope; RSGI apps receive an RSGI
1.6 `ws` scope and WebSocket protocol, the same ones the server provides. A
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
from vertebra.framework import WebSocketDisconnect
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

An RSGI app that calls `protocol.close(status)` before `accept()` rejects the
upgrade with HTTP `status` (`403` unless it is a 4xx or 5xx code), and one that
returns without accepting is rejected with `403`; both raise
`WebSocketDenialError`. After `accept()`, `close(code)` closes with that
WebSocket close code (default `1000`):

```python
import pytest

from vertebra import Vertebra
from vertebra.testing import SyncTestClient, WebSocketDenialError


class EchoSocket:
    async def __rsgi__(self, scope, protocol) -> None:
        if scope.path == "/private":
            protocol.close(401)
            return
        transport = await protocol.accept()
        message = await transport.receive()
        await transport.send_str(f"{scope.root_path}{scope.path}:{message.data}")
        protocol.close()


def test_rsgi_websocket_mount() -> None:
    app = Vertebra()
    app.mount("/rsgi", EchoSocket(), protocol="rsgi")

    with SyncTestClient(app) as client:
        with client.websocket_connect("/rsgi/room") as ws:
            ws.send_text("hi")
            assert ws.receive_text() == "/rsgi/room:hi"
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
from vertebra.framework import WebSocketDisconnect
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


@pytest.mark.anyio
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

### Testing LiveState Sockets

Register `LiveStatePlugin` and use an HTTPS `base_url` so the ticket route
accepts the request. POST to the ticket route, then open the socket with the
ticket subprotocol and exchange `StateDeltaFrame` frames. By default the test
client runs the mount's ASGI socket path, which consumes tickets from the
mount's `store` rather than the ingress grant table. To test the path the
Vertebra server serves, see
[Testing LiveState through the ingress path](#testing-livestate-through-the-ingress-path).

```python
import time
from collections.abc import Mapping

from vertebra import Vertebra
from vertebra.framework.live import (
    LiveState,
    LiveStateRoom,
    StateDeltaFrame,
    StateOpcode,
)
from vertebra.framework.realtime_auth import (
    LiveStatePlugin,
    LiveStateTicketMount,
    MemoryRealtimeTicketStore,
    RealtimeSession,
    WebViewOriginPolicy,
)
from vertebra.framework.security import Principal, SecurityContext
from vertebra.testing import SyncTestClient


class DocState(LiveState):
    title: str = "Draft"


room = LiveStateRoom("team:doc", DocState())


async def authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
    if headers.get("authorization") != "Bearer test-token-placeholder":
        return None
    return RealtimeSession(
        Principal(subject="editor", tenant_id="team"),
        time.time() + 60.0,
    )


async def resolve_room(
    context: SecurityContext, topic: str
) -> LiveStateRoom | None:
    principal = context.principal
    if principal and principal.tenant_id == "team" and topic == "doc":
        return room
    return None


def test_live_state_ticket_and_socket() -> None:
    mount = LiveStateTicketMount(
        audience="demo",
        origins=WebViewOriginPolicy(browser_origins=("https://app.example.test",)),
        authenticate=authenticate,
        resolve_room=resolve_room,
        store=MemoryRealtimeTicketStore(),
    )
    app = Vertebra(plugins=[LiveStatePlugin(mount)])
    origin = {"origin": "https://app.example.test"}

    with SyncTestClient(app, base_url="https://api.example.test") as client:
        ticket_res = client.post(
            "/_live/ticket",
            headers={**origin, "authorization": "Bearer test-token-placeholder"},
            json={"topic": "doc"},
        )
        assert ticket_res.status_code == 200
        ticket = ticket_res.json()["ticket"]

        with client.websocket_connect(
            "/_live/doc",
            headers=origin,
            subprotocols=("vertebra.livestate.v1", f"vertebra.ticket.{ticket}"),
        ) as ws:
            assert ws.accepted_subprotocol == "vertebra.livestate.v1"
            request = StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=0)
            ws.send_bytes(request.encode())
            reply = StateDeltaFrame.decode(ws.receive_bytes())
            assert reply.opcode == StateOpcode.SYNC_RESPONSE
```

#### Testing LiveState through the ingress path

Pass `realtime_transport="ingress"` to `SyncTestClient` or `AsyncTestClient`
to serve LiveState sockets the way the Vertebra server does. Inside the client
context the mount sends ticket grants to an in-process grant table, and each
upgrade passes the server's admission checks in the server's order: transport,
origin, ticket offer, then the ticket grant or socket credentials. A denied
upgrade raises `WebSocketDenialError` with status 401 or 403 and
`cache-control: no-store`. The worker side of every socket runs the production
open, frame, recheck, and close operations, and room publications fan out to
every socket of the room, the sender included.

The ingress closes a socket with these codes:

| Code | When |
| --- | --- |
| `1001` | The test client exits with the socket open |
| `1003` | The client sends a text frame |
| `1007` | The client sends a malformed binary frame |
| `1008` | The session expired, or a recheck denied the socket |
| `1012` | The worker no longer knows the socket |
| `1013` | The socket fell more than 1024 room publications behind (see below) |

The test transport runs no recheck timer. Call `recheck_realtime_sockets()`
(awaited on `AsyncTestClient`) to run one recheck over every open socket; it
returns the number of sockets it closed. Outside ingress mode, or outside the
client context, it raises `RuntimeError`. In ingress mode, `websocket_connect()`
also raises `RuntimeError` until the client context is entered.

Each socket applies the server's backpressure. Once the test holds 64 frames
unread, the socket's sends wait for the test to receive one. Room publications
then buffer behind the socket, up to 1024. One more publication makes the
socket lag, and the test reads the queued frames followed by a close with
`1013`. A test that keeps receiving while the room publishes never lags. A
recheck or client exit does not wait on a socket whose queue is full; that
socket closes after the test reads its queued frames.

```python
import time
from collections.abc import Mapping

import pytest

from vertebra import Vertebra
from vertebra.framework import WebSocketDisconnect
from vertebra.framework.live import (
    LiveState,
    LiveStateRoom,
    StateDeltaFrame,
    StateOpcode,
)
from vertebra.framework.realtime_auth import (
    LiveStatePlugin,
    LiveStateTicketMount,
    RealtimeSession,
    WebViewOriginPolicy,
)
from vertebra.framework.security import Principal, SecurityContext
from vertebra.testing import SyncTestClient


class DocState(LiveState):
    title: str = "Draft"


room = LiveStateRoom("team:doc", DocState())
revoked: set[str] = set()


async def authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
    if headers.get("authorization") != "Bearer test-token-placeholder":
        return None
    return RealtimeSession(
        Principal(subject="editor", tenant_id="team"),
        time.time() + 60.0,
    )


async def resolve_room(
    context: SecurityContext, topic: str
) -> LiveStateRoom | None:
    principal = context.principal
    if principal and principal.subject not in revoked and topic == "doc":
        return room
    return None


def test_live_state_through_the_ingress() -> None:
    mount = LiveStateTicketMount(
        audience="demo",
        origins=WebViewOriginPolicy(browser_origins=("https://app.example.test",)),
        authenticate=authenticate,
        resolve_room=resolve_room,
    )
    app = Vertebra(plugins=[LiveStatePlugin(mount)])
    origin = {"origin": "https://app.example.test"}

    with SyncTestClient(
        app, base_url="https://api.example.test", realtime_transport="ingress"
    ) as client:
        ticket = client.post(
            "/_live/ticket",
            headers={**origin, "authorization": "Bearer test-token-placeholder"},
            json={"topic": "doc"},
        ).json()["ticket"]

        with client.websocket_connect(
            "/_live/doc",
            headers=origin,
            subprotocols=("vertebra.livestate.v1", f"vertebra.ticket.{ticket}"),
        ) as ws:
            request = StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=0)
            ws.send_bytes(request.encode())
            reply = StateDeltaFrame.decode(ws.receive_bytes())
            assert reply.opcode == StateOpcode.SYNC_RESPONSE

            revoked.add("editor")
            assert client.recheck_realtime_sockets() == 1
            with pytest.raises(WebSocketDisconnect) as closed:
                ws.receive_bytes()
            assert closed.value.code == 1008
```

Limits of the test transport:

- Expiry checks read the mount's `clock`, so a test can move time with an
  injected clock. A session that expires while the socket is open closes at
  the socket's next event or recheck.
- The transport treats the server as bound to a loopback address. A plain
  `ws://` upgrade passes only when the mount sets `allow_insecure_loopback=True`.
- It denies upgrades with HTTP statuses only and needs the
  `websocket.http.response` extension. With `extensions={}`, opening a
  LiveState socket raises `ValueError` when the client sets
  `raise_server_exceptions=True`; otherwise the socket closes with `1011`.
- Room publications reach sockets through `LiveStateTicketMount.publish` and
  the frames rooms return. Code that calls `pubsub_publish` directly is not
  delivered.
- A LiveState mount at the application root keeps the ASGI path, as it does on
  the server.

## Loading JSON and YAML Fixtures

Load test seed data from `.json`, `.jsonl`, `.yaml`, or `.yml` files with
`open_fixture_sync`, `open_fixture_async`, `load_fixture`, and
`load_fixture_async`. JSON files decode via `msgspec.json`; YAML requires
`PyYAML`. Pass `type=` to decode directly into typed `msgspec.Struct` models:

```python
from pathlib import Path
import msgspec
import pytest
from vertebra.testing import (
    load_fixture,
    load_fixture_async,
    open_fixture_async,
    open_fixture_sync,
)


class AccountFixture(msgspec.Struct, frozen=True):
    email: str
    active: bool


def test_sync_fixtures(fixtures_dir: Path) -> None:
    raw = open_fixture_sync(fixtures_dir, "accounts")
    accounts = load_fixture(
        fixtures_dir,
        "accounts",
        type=list[AccountFixture],
        strict=True,
    )
    assert len(accounts) == len(raw)


@pytest.mark.anyio
async def test_async_fixtures(fixtures_dir: Path) -> None:
    raw = await open_fixture_async(fixtures_dir, "accounts")
    accounts = await load_fixture_async(
        fixtures_dir,
        "accounts",
        type=list[AccountFixture],
    )
    assert len(accounts) == len(raw)
```

## In-Memory Backends for Fast Tests

- **Dependency overrides**: Pass test doubles via `Vertebra(dependencies=...)`
  or `DIRegistry.merge({...})`.
- **Object storage**: Call `SyncObjectStore.from_memory()` or
  `AsyncObjectStore.from_memory()` for zero-disk storage tests.
- **Queues**: Configure `QueuePlugin(QueueBackendSettings(kind="memory"))` for
  in-memory background job tests.
- **SQLite**: Use `SyncSQLiteDriver(SQLiteConfig(path=":memory:"))` for
  isolated SQL schema and query tests.
