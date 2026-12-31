# Testing LiveState Sockets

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
from vertebra.framework.realtime.live import (
    LiveState,
    LiveStateRoom,
    StateDeltaFrame,
    StateOpcode,
)
from vertebra.framework.realtime.auth import (
    LiveStatePlugin,
    LiveStateTicketMount,
    RealtimeSession,
    WebViewOriginPolicy,
)
from vertebra.framework.security import Principal, SecurityContext
from vertebra.framework.security.websocket import MemoryWebSocketConnectTokenStore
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
        store=MemoryWebSocketConnectTokenStore(),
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
            subprotocols=("vertebra.livestate.v1", ticket),
        ) as ws:
            assert ws.accepted_subprotocol == "vertebra.livestate.v1"
            request = StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=0)
            ws.send_bytes(request.encode())
            reply = StateDeltaFrame.decode(ws.receive_bytes())
            assert reply.opcode == StateOpcode.SYNC_RESPONSE
```

## Testing LiveState through the ingress path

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
from vertebra.framework.exceptions import WebSocketDisconnect
from vertebra.framework.realtime.live import (
    LiveState,
    LiveStateRoom,
    StateDeltaFrame,
    StateOpcode,
)
from vertebra.framework.realtime.auth import (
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
            subprotocols=("vertebra.livestate.v1", ticket),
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
