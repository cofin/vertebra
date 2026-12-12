# Testing LiveState Sockets

Register `LiveStatePlugin` and use an HTTPS `base_url` so the ticket route
accepts the request. POST to the ticket route, then open the socket with the
ticket subprotocol and exchange `StateDeltaFrame` frames. The test client runs
the mount's ASGI socket path, which consumes tickets from the mount's `store`
rather than the ingress grant table.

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
