"""Verify the test clients drive LiveState sockets through the in-process ingress transport."""

import asyncio
import hashlib
import threading
import time
from collections.abc import Mapping
from typing import Any

import pytest

from vertebra.framework import Vertebra
from vertebra.framework._exceptions import WebSocketDisconnect
from vertebra.framework.live import LiveState, LiveStateRoom, StateDeltaFrame, StateOpcode
from vertebra.framework.realtime_auth import (
    LIVE_STATE_PROTOCOL,
    LiveStatePlugin,
    LiveStateTicketMount,
    MemoryRealtimeTicketStore,
    RealtimeSession,
    WebViewOriginPolicy,
)
from vertebra.framework.security import Principal, SecurityContext
from vertebra.testing import AsyncTestClient, SyncTestClient, WebSocketDenialError
from vertebra.testing._ingress import SOCKET_QUEUE_DEPTH, IngressRealtimeHarness

ORIGIN = "https://app.test"
TICKET_HEADERS = {"Origin": ORIGIN, "Authorization": "Bearer verified"}


class Document(LiveState):
    """A room with one typed field."""

    title: str = "Draft"


class Policy:
    """Room policy the test can revoke."""

    def __init__(self) -> None:
        self.room = LiveStateRoom("team:document", Document())
        self.allowed = True

    async def resolve(self, context: SecurityContext, topic: str) -> LiveStateRoom | None:
        principal = context.principal
        if self.allowed and topic == "document" and principal is not None and principal.tenant_id == "team":
            return self.room
        return None


async def _authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
    if headers.get("authorization") != "Bearer verified":
        return None
    return RealtimeSession(Principal(subject="editor", tenant_id="team"), time.time() + 60)


def _mount(policy: Policy, store: MemoryRealtimeTicketStore | None = None) -> LiveStateTicketMount:
    return LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(browser_origins=(ORIGIN,)),
        authenticate=_authenticate,
        resolve_room=policy.resolve,
        store=store,
    )


def _app(policy: Policy, store: MemoryRealtimeTicketStore | None = None) -> tuple[Vertebra, LiveStateTicketMount]:
    mount = _mount(policy, store)
    return Vertebra(plugins=[LiveStatePlugin(mount, prefix="/_live")]), mount


def _offer(ticket: str) -> list[str]:
    return [LIVE_STATE_PROTOCOL, f"vertebra.ticket.{ticket}"]


def _sync_request() -> bytes:
    return StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=0).encode()


def _ticket(client: SyncTestClient, url: str = "/_live/ticket") -> str:
    response = client.post(url, headers=TICKET_HEADERS, json={"topic": "document"})
    assert response.status_code == 200
    ticket: str = response.json()["ticket"]
    return ticket


def test_ingress_mode_ticket_socket_sync_exchange() -> None:
    """A ticket from the HTTP route opens an ingress socket that answers a sync request."""
    app, _mount = _app(Policy())
    with SyncTestClient(app, base_url="https://testserver", realtime_transport="ingress") as client:
        ticket = _ticket(client)
        with client.websocket_connect("/_live/document", subprotocols=_offer(ticket), headers={"Origin": ORIGIN}) as ws:
            assert ws.accepted_subprotocol == LIVE_STATE_PROTOCOL
            ws.send_bytes(_sync_request())
            assert StateDeltaFrame.decode(ws.receive_bytes()).opcode == StateOpcode.SYNC_RESPONSE


@pytest.mark.anyio
async def test_async_ingress_mode_ticket_socket_sync_exchange() -> None:
    """The async client opens the same ingress socket and exchanges a sync request."""
    app, _mount = _app(Policy())
    async with AsyncTestClient(app, base_url="https://testserver", realtime_transport="ingress") as client:
        response = await client.post("/_live/ticket", headers=TICKET_HEADERS, json={"topic": "document"})
        ticket = response.json()["ticket"]
        async with client.websocket_connect(
            "/_live/document", subprotocols=_offer(ticket), headers={"Origin": ORIGIN}
        ) as ws:
            assert ws.accepted_subprotocol == LIVE_STATE_PROTOCOL
            await ws.send_bytes(_sync_request())
            assert StateDeltaFrame.decode(await ws.receive_bytes()).opcode == StateOpcode.SYNC_RESPONSE


def test_ingress_mode_reused_ticket_is_401() -> None:
    """A ticket opens one socket; the second upgrade with it is denied 401."""
    app, _mount = _app(Policy())
    with SyncTestClient(app, base_url="https://testserver", realtime_transport="ingress") as client:
        ticket = _ticket(client)
        with client.websocket_connect("/_live/document", subprotocols=_offer(ticket), headers={"Origin": ORIGIN}):
            pass
        with (
            pytest.raises(WebSocketDenialError) as denied,
            client.websocket_connect("/_live/document", subprotocols=_offer(ticket), headers={"Origin": ORIGIN}),
        ):
            pass
    assert denied.value.status_code == 401
    assert denied.value.headers["cache-control"] == "no-store"


def test_ingress_mode_insecure_without_loopback_opt_in_is_403() -> None:
    """A plain ``ws://`` upgrade is denied 403 when the mount does not allow insecure loopback."""
    app, _mount = _app(Policy())
    with SyncTestClient(app, base_url="http://testserver", realtime_transport="ingress") as client:
        ticket = _ticket(client, "https://testserver/_live/ticket")
        with (
            pytest.raises(WebSocketDenialError) as denied,
            client.websocket_connect("/_live/document", subprotocols=_offer(ticket), headers={"Origin": ORIGIN}),
        ):
            pass
    assert denied.value.status_code == 403


def test_ingress_mode_recheck_closes_revoked_socket() -> None:
    """A recheck after revocation closes the socket with 1008 and reports one closed socket."""
    policy = Policy()
    app, _mount = _app(policy)
    with SyncTestClient(app, base_url="https://testserver", realtime_transport="ingress") as client:
        ticket = _ticket(client)
        with client.websocket_connect("/_live/document", subprotocols=_offer(ticket), headers={"Origin": ORIGIN}) as ws:
            assert client.recheck_realtime_sockets() == 0
            policy.allowed = False
            assert client.recheck_realtime_sockets() == 1
            with pytest.raises(WebSocketDisconnect) as closed:
                ws.receive_bytes()
    assert closed.value.code == 1008


def test_ingress_mode_nested_plugin_mount() -> None:
    """A LiveState plugin on a nested app is served through the ingress at its joined prefix."""
    inner, _mount = _app(Policy())
    app = Vertebra()
    app.mount("/api", inner)
    with SyncTestClient(app, base_url="https://testserver", realtime_transport="ingress") as client:
        ticket = _ticket(client, "/api/_live/ticket")
        with client.websocket_connect(
            "/api/_live/document", subprotocols=_offer(ticket), headers={"Origin": ORIGIN}
        ) as ws:
            ws.send_bytes(_sync_request())
            assert StateDeltaFrame.decode(ws.receive_bytes()).opcode == StateOpcode.SYNC_RESPONSE


def test_publish_from_another_thread_reaches_waiting_socket(monkeypatch: pytest.MonkeyPatch) -> None:
    """A publication made on another thread's loop is delivered on the client loop's thread."""
    delivered_on: list[int] = []
    deliver = IngressRealtimeHarness._deliver

    def recording_deliver(harness: IngressRealtimeHarness, topic: str, payload: bytes) -> None:
        delivered_on.append(threading.get_ident())
        deliver(harness, topic, payload)

    monkeypatch.setattr(IngressRealtimeHarness, "_deliver", recording_deliver)
    policy = Policy()
    app, mount = _app(policy)
    with SyncTestClient(app, base_url="https://testserver", realtime_transport="ingress") as client:
        ticket = _ticket(client)
        with client.websocket_connect("/_live/document", subprotocols=_offer(ticket), headers={"Origin": ORIGIN}) as ws:
            publisher = threading.Thread(target=asyncio.run, args=(mount.publish(policy.room.channel, b"elsewhere"),))
            runner = client._runner
            assert runner is not None
            runner.get_loop().call_soon_threadsafe(publisher.start)
            received = ws.receive_bytes(timeout=1.0)
            publisher.join()
    assert delivered_on == [threading.get_ident()]
    assert received == b"elsewhere"


def test_recheck_requires_ingress_mode() -> None:
    """The sync recheck needs ingress mode inside the client context, and unknown transports fail."""
    app, _mount = _app(Policy())
    with SyncTestClient(app) as client, pytest.raises(RuntimeError, match="ingress"):
        client.recheck_realtime_sockets()
    with pytest.raises(RuntimeError, match="ingress"):
        SyncTestClient(app, realtime_transport="ingress").recheck_realtime_sockets()
    transport: Any = "rsgi"
    with pytest.raises(ValueError, match="realtime_transport"):
        SyncTestClient(app, realtime_transport=transport)


@pytest.mark.anyio
async def test_async_recheck_requires_ingress_mode() -> None:
    """The async recheck needs ingress mode inside the client context."""
    app, _mount = _app(Policy())
    async with AsyncTestClient(app) as client:
        with pytest.raises(RuntimeError, match="ingress"):
            await client.recheck_realtime_sockets()
    with pytest.raises(RuntimeError, match="ingress"):
        await AsyncTestClient(app, realtime_transport="ingress").recheck_realtime_sockets()


def test_ingress_mode_leaves_mount_detached_after_exit() -> None:
    """After an ingress client exits, an ASGI client stores tickets in the mount's own store."""
    store = MemoryRealtimeTicketStore()
    app, _mount = _app(Policy(), store)
    with SyncTestClient(app, base_url="https://testserver", realtime_transport="ingress") as client:
        _ticket(client)
    with SyncTestClient(app, base_url="https://testserver") as client:
        ticket = _ticket(client)
    digest = hashlib.sha256(ticket.encode("ascii")).digest()
    grant = asyncio.run(
        store.consume(digest, audience="project", mount="/_live", origin=ORIGIN, topic="document", now=time.time())
    )
    assert grant is not None


def test_failed_ingress_open_leaves_mount_usable_over_asgi() -> None:
    """An ingress client that fails to open releases the mount, so a default client still opens sockets."""
    mount = _mount(Policy())
    app = Vertebra()
    app.mount("/a", mount)
    app.mount("/b", mount)
    with (
        pytest.raises(ValueError, match="one prefix"),
        SyncTestClient(app, base_url="https://testserver", realtime_transport="ingress"),
    ):
        pass
    with SyncTestClient(app, base_url="https://testserver") as client:
        ticket = _ticket(client, "/a/ticket")
        with client.websocket_connect("/a/document", subprotocols=_offer(ticket), headers={"Origin": ORIGIN}) as ws:
            ws.send_bytes(_sync_request())
            assert StateDeltaFrame.decode(ws.receive_bytes()).opcode == StateOpcode.SYNC_RESPONSE


def test_ingress_websocket_needs_entered_client() -> None:
    """A sync ingress-mode client opens no socket before its context is entered."""
    app, _mount = _app(Policy())
    client = SyncTestClient(app, base_url="https://testserver", realtime_transport="ingress")
    with pytest.raises(RuntimeError, match="ingress"), client.websocket_connect("/_live/document"):
        pass


@pytest.mark.anyio
async def test_async_ingress_websocket_needs_entered_client() -> None:
    """An async ingress-mode client opens no socket before its context is entered."""
    app, _mount = _app(Policy())
    client = AsyncTestClient(app, base_url="https://testserver", realtime_transport="ingress")
    with pytest.raises(RuntimeError, match="ingress"):
        async with client.websocket_connect("/_live/document"):
            pass


def test_ingress_mode_root_mount_keeps_asgi_path() -> None:
    """A LiveState mount at the application root stays on its ASGI path in ingress mode."""
    policy = Policy()
    mount = _mount(policy)
    app = Vertebra()
    app.mount("/", mount)
    with SyncTestClient(app, base_url="https://testserver", realtime_transport="ingress") as client:
        ticket = _ticket(client, "/ticket")
        with client.websocket_connect("/document", subprotocols=_offer(ticket), headers={"Origin": ORIGIN}) as ws:
            assert mount._ingress_prefix is None
            ws.send_bytes(_sync_request())
            assert StateDeltaFrame.decode(ws.receive_bytes()).opcode == StateOpcode.SYNC_RESPONSE


async def _async_ticket(client: AsyncTestClient) -> str:
    response = await client.post("/_live/ticket", headers=TICKET_HEADERS, json={"topic": "document"})
    assert response.status_code == 200
    ticket: str = response.json()["ticket"]
    return ticket


@pytest.mark.anyio
async def test_stalled_reader_lags_behind_room_and_closes_1013() -> None:
    """A test that stops reading fills the socket queue, falls behind the room, and gets the queued frames then 1013."""
    policy = Policy()
    app, mount = _app(policy)
    payloads = [index.to_bytes(2, "little") for index in range(3000)]
    received: list[bytes] = []
    async with AsyncTestClient(app, base_url="https://testserver", realtime_transport="ingress") as client:
        ticket = await _async_ticket(client)
        async with client.websocket_connect(
            "/_live/document", subprotocols=_offer(ticket), headers={"Origin": ORIGIN}
        ) as ws:
            for payload in payloads:
                await mount.publish(policy.room.channel, payload)
                await asyncio.sleep(0)
            with pytest.raises(WebSocketDisconnect) as closed:
                while True:
                    received.append(await ws.receive_bytes(timeout=1.0))
    assert closed.value.code == 1013
    assert received == payloads[: SOCKET_QUEUE_DEPTH + 1]


@pytest.mark.anyio
async def test_reading_socket_keeps_up_with_room() -> None:
    """A test that keeps reading receives every room publication in order without lagging."""
    policy = Policy()
    app, mount = _app(policy)
    payloads = [index.to_bytes(2, "little") for index in range(3000)]
    async with AsyncTestClient(app, base_url="https://testserver", realtime_transport="ingress") as client:
        ticket = await _async_ticket(client)
        async with client.websocket_connect(
            "/_live/document", subprotocols=_offer(ticket), headers={"Origin": ORIGIN}
        ) as ws:

            async def read_all() -> list[bytes]:
                return [await ws.receive_bytes(timeout=1.0) for _ in payloads]

            reader = asyncio.ensure_future(read_all())
            for payload in payloads:
                await mount.publish(policy.room.channel, payload)
                await asyncio.sleep(0)
            assert await reader == payloads


@pytest.mark.parametrize("raise_server_exceptions", [True, False])
def test_ingress_socket_without_http_response_extension(raise_server_exceptions: bool) -> None:
    """Without ``websocket.http.response`` an ingress socket raises ``ValueError`` or closes ``1011``."""
    app, _mount = _app(Policy())
    with SyncTestClient(
        app,
        base_url="https://testserver",
        realtime_transport="ingress",
        raise_server_exceptions=raise_server_exceptions,
    ) as client:
        expected: type[Exception] = ValueError if raise_server_exceptions else WebSocketDisconnect
        with (
            pytest.raises(expected) as failed,
            client.websocket_connect("/_live/document", subprotocols=_offer(_ticket(client)), extensions={}),
        ):
            pass
    if not raise_server_exceptions:
        assert isinstance(failed.value, WebSocketDisconnect)
        assert failed.value.code == 1011
