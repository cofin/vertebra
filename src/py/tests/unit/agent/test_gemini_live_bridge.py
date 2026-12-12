"""Unit tests for GeminiLiveBridge ASGI WebSocket mount, security, relay, and tool dispatch."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Mapping
from datetime import UTC, datetime
from enum import Enum
from typing import Any, Literal

import anyio
import msgspec
import pytest

import vertebra.agent.live as live_pkg
from vertebra import Vertebra, WebSocketDisconnect
from vertebra.agent.agents import Agent
from vertebra.agent.confirmation import ConfirmationGate, ConfirmationTicket
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.identity import CallableIdentitySource, IdentityRequest
from vertebra.agent.core.schema import Tool, ToolCall
from vertebra.agent.live.gemini import GeminiLiveBridge, GeminiLiveConfig, GeminiLiveUpstream
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.agent.runtime import AgentRuntime
from vertebra.framework.security.websocket import (
    MemoryWebSocketConnectTokenStore,
    WebSocketConnectTokenService,
    WebSocketSecurityConfig,
)
from vertebra.testing import AsyncTestClient
from vertebra.utils.serializers import decode_json, encode_json


class _FakeGeminiLiveUpstream:
    """In-memory bidirectional upstream WebSocket double for zero-network Gemini Live tests."""

    def __init__(self) -> None:
        self._to_client_send, self._to_client_recv = anyio.create_memory_object_stream[str | bytes](64)
        self._from_client_send, self._from_client_recv = anyio.create_memory_object_stream[str | bytes](64)
        self.sent_frames: list[str | bytes] = []
        self.closed = False
        self.closed_event = anyio.Event()

    async def send(self, message: str | bytes) -> None:
        """Record one frame sent by the bridge toward Gemini Live."""
        self.sent_frames.append(message)
        await self._from_client_send.send(message)

    async def next_from_bridge(self) -> str | bytes:
        """Await the next frame sent by the bridge toward Gemini Live."""
        return await self._from_client_recv.receive()

    async def push_from_upstream(self, frame: str | bytes) -> None:
        """Push one frame from the simulated Gemini Live server to the bridge."""
        await self._to_client_send.send(frame)

    async def finish_upstream(self) -> None:
        """Close the upstream-to-bridge stream to simulate remote EOF."""
        await self._to_client_send.aclose()

    def __aiter__(self) -> AsyncIterator[str | bytes]:
        return self._iter_upstream()

    async def _iter_upstream(self) -> AsyncIterator[str | bytes]:
        try:
            async with self._to_client_recv:
                async for item in self._to_client_recv:
                    yield item
        except (anyio.ClosedResourceError, anyio.EndOfStream):
            return

    async def close(self) -> None:
        """Mark the fake upstream closed and release all stream handles."""
        if self.closed:
            return
        self.closed = True
        self.closed_event.set()
        with contextlib.suppress(anyio.ClosedResourceError, anyio.BrokenResourceError):
            await self._to_client_send.aclose()
        with contextlib.suppress(anyio.ClosedResourceError, anyio.BrokenResourceError):
            await self._to_client_recv.aclose()
        with contextlib.suppress(anyio.ClosedResourceError, anyio.BrokenResourceError):
            await self._from_client_send.aclose()
        with contextlib.suppress(anyio.ClosedResourceError, anyio.BrokenResourceError):
            await self._from_client_recv.aclose()


class _FakeTokenSnapshot:
    """Stub GCP token snapshot for offline Vertex AI Live auth resolution tests."""

    def __init__(self, access_token: str, quota_project_id: str | None = None) -> None:
        self.access_token = access_token
        self.quota_project_id = quota_project_id


class _FakeTokenCache:
    """Stub AsyncGcpTokenCache returning a fixed bearer token."""

    def __init__(self, token: str, quota_project_id: str | None = None) -> None:
        self._snapshot = _FakeTokenSnapshot(token, quota_project_id)

    async def get_token(self) -> _FakeTokenSnapshot:
        """Return the configured stub token snapshot."""
        return self._snapshot


def _resolve_header_user(request: IdentityRequest) -> CallerIdentity | None:
    user_id = request.headers.get("x-test-user")
    if not user_id:
        return None
    return CallerIdentity(user_id=user_id, auth_scheme="connection")


@pytest.mark.anyio
async def test_gemini_live_bridge_setup_bidirectional_relay_and_cleanup() -> None:
    """Bridge keeps API keys server-side, sends setup with tools, relays audio/text, and closes upstream."""
    registry = ToolRegistry()

    def lookup_weather(city: str) -> dict[str, Any]:
        """Look up current weather for a city."""
        return {"city": city, "temp_c": 22}

    registry.register_tool(Tool(lookup_weather))

    fake_upstream = _FakeGeminiLiveUpstream()
    assert isinstance(fake_upstream, GeminiLiveUpstream)
    captured_connect: dict[str, Any] = {}

    def upstream_factory(url: str, headers: Mapping[str, str], context: AgentContext) -> _FakeGeminiLiveUpstream:
        captured_connect["url"] = url
        captured_connect["headers"] = dict(headers)
        captured_connect["context"] = context
        return fake_upstream

    config = GeminiLiveConfig(
        path="/agent/live",
        model="gemini-4-live",
        api_key="top-secret-gemini-key",
        system_instruction="Respond concisely.",
        response_modalities=("AUDIO", "TEXT"),
    )
    assert "top-secret-gemini-key" not in repr(config)

    bridge = GeminiLiveBridge(
        config,
        tool_registry=registry,
        upstream_factory=upstream_factory,
    )
    app = Vertebra()
    app.mount(config.path, bridge, protocol="asgi")

    async with AsyncTestClient(app) as client:
        http_resp = await client.get("/agent/live")
        assert http_resp.status_code == 426
        assert http_resp.headers.get("upgrade") == "websocket"

        async with client.websocket_connect("/agent/live") as ws:
            setup_raw = await fake_upstream.next_from_bridge()
            assert isinstance(setup_raw, str)
            setup_msg = decode_json(setup_raw)
            assert setup_msg["setup"]["model"] == "models/gemini-4-live"
            assert setup_msg["setup"]["generationConfig"]["responseModalities"] == ["AUDIO", "TEXT"]
            assert setup_msg["setup"]["systemInstruction"] == {"parts": [{"text": "Respond concisely."}]}
            declarations = setup_msg["setup"]["tools"][0]["functionDeclarations"]
            assert [decl["name"] for decl in declarations] == ["lookup_weather"]

            assert captured_connect["url"].startswith("wss://generativelanguage.googleapis.com/")
            assert captured_connect["headers"] == {"x-goog-api-key": "top-secret-gemini-key"}

            await fake_upstream.push_from_upstream(encode_json({"setupComplete": {}}))
            setup_complete = decode_json(await ws.receive_text())
            assert setup_complete == {"setupComplete": {}}

            await ws.send_text(encode_json({"setup": {"model": "models/hijacked"}}))
            realtime_payload = encode_json(
                {
                    "realtimeInput": {
                        "mediaChunks": [{"mimeType": "audio/pcm;rate=16000", "data": "AQID"}],
                    }
                }
            )
            await ws.send_text(realtime_payload)
            received_audio = await fake_upstream.next_from_bridge()
            assert received_audio == realtime_payload

            await ws.send_bytes(b"\x00\x01\x02\x03")
            received_binary = await fake_upstream.next_from_bridge()
            assert received_binary == b"\x00\x01\x02\x03"

            text_turn = encode_json(
                {
                    "clientContent": {
                        "turns": [{"role": "user", "parts": [{"text": "Hello Gemini"}]}],
                        "turnComplete": True,
                    }
                }
            )
            await ws.send_text(text_turn)
            received_text = await fake_upstream.next_from_bridge()
            assert received_text == text_turn

            server_reply = encode_json(
                {
                    "serverContent": {
                        "modelTurn": {
                            "parts": [
                                {"text": "Hello back"},
                                {"inlineData": {"mimeType": "audio/pcm;rate=24000", "data": "BAUG"}},
                            ]
                        },
                        "turnComplete": True,
                    }
                }
            )
            await fake_upstream.push_from_upstream(server_reply)
            browser_reply = await ws.receive_text()
            assert "top-secret-gemini-key" not in browser_reply
            decoded_reply = decode_json(browser_reply)
            assert decoded_reply["serverContent"]["turnComplete"] is True
            assert decoded_reply["serverContent"]["modelTurn"]["parts"][0]["text"] == "Hello back"

        with anyio.fail_after(2.0):
            await fake_upstream.closed_event.wait()
        assert fake_upstream.closed is True


@pytest.mark.anyio
async def test_gemini_live_bridge_tool_call_dispatch_unknown_and_confirmation_gate() -> None:
    """Upstream toolCall frames execute server-side respecting ToolRegistry, unknown tools, and ConfirmationGate."""
    executed_orders: list[tuple[str, int]] = []

    def get_quote(symbol: str) -> dict[str, Any]:
        """Return latest stock quote."""
        return {"symbol": symbol, "price": 185.5}

    def submit_order(symbol: str, quantity: int) -> dict[str, Any]:
        """Submit a trade order requiring confirmation."""
        executed_orders.append((symbol, quantity))
        return {"status": "filled", "symbol": symbol, "quantity": quantity}

    registry = ToolRegistry()
    registry.register_tool(Tool(get_quote))
    order_tool = Tool(submit_order, requires_confirmation=True)
    gate = ConfirmationGate()
    runtime = AgentRuntime(agent=Agent(name="trader", tools=(order_tool,)), confirmation_gate=gate)

    upstream_fail_closed = _FakeGeminiLiveUpstream()
    bridge_fail_closed = GeminiLiveBridge(
        GeminiLiveConfig(path="/agent/live", api_key="k1"),
        tool_registry=registry,
        runtime=runtime,
        upstream_factory=lambda _u, _h, _c: upstream_fail_closed,
    )
    app_closed = Vertebra()
    app_closed.mount("/agent/live", bridge_fail_closed, protocol="asgi")

    async with AsyncTestClient(app_closed) as client, client.websocket_connect("/agent/live") as ws:
        setup_msg = decode_json(await upstream_fail_closed.next_from_bridge())
        declared_names = {d["name"] for d in setup_msg["setup"]["tools"][0]["functionDeclarations"]}
        assert declared_names == {"get_quote", "submit_order"}

        await upstream_fail_closed.push_from_upstream(
            encode_json(
                {
                    "toolCall": {
                        "functionCalls": [
                            {"id": "call-quote", "name": "get_quote", "args": {"symbol": "GOOG"}},
                            {"id": "call-missing", "name": "no_such_tool", "args": {}},
                            {"id": "call-order", "name": "submit_order", "args": {"symbol": "GOOG", "quantity": 5}},
                        ]
                    }
                }
            )
        )
        tool_resp_raw = await upstream_fail_closed.next_from_bridge()
        tool_resp = decode_json(tool_resp_raw)
        responses = {item["id"]: item for item in tool_resp["toolResponse"]["functionResponses"]}

        assert responses["call-quote"]["response"] == {"symbol": "GOOG", "price": 185.5}
        assert "Tool not found" in responses["call-missing"]["response"]["error"]
        assert responses["call-order"]["response"]["confirmationRequired"] is True
        pending_token = responses["call-order"]["response"]["confirmationToken"]
        pending_ticket = gate.get_ticket(pending_token)
        assert pending_ticket is not None
        assert pending_ticket.status == "pending"
        assert executed_orders == []

        await upstream_fail_closed.push_from_upstream(
            encode_json({"serverContent": {"modelTurn": {"parts": [{"text": "Done"}]}, "turnComplete": True}})
        )
        forwarded = decode_json(await ws.receive_text())
        assert forwarded["serverContent"]["modelTurn"]["parts"][0]["text"] == "Done"

    decisions: list[Literal["approve", "reject", "cancel"]] = ["reject", "approve"]
    seen_tickets: list[ConfirmationTicket] = []

    async def approval_handler(
        ticket: ConfirmationTicket,
        _tool: Tool,
        _call: ToolCall,
        _context: AgentContext,
    ) -> Literal["approve", "reject", "cancel"]:
        seen_tickets.append(ticket)
        return decisions.pop(0)

    upstream_interactive = _FakeGeminiLiveUpstream()
    bridge_interactive = GeminiLiveBridge(
        GeminiLiveConfig(path="/agent/live", api_key="k2"),
        tool_registry=registry,
        runtime=runtime,
        confirmation_gate=gate,
        approval_handler=approval_handler,
        upstream_factory=lambda _u, _h, _c: upstream_interactive,
    )
    app_interactive = Vertebra()
    app_interactive.mount("/agent/live", bridge_interactive, protocol="asgi")

    async with AsyncTestClient(app_interactive) as client, client.websocket_connect("/agent/live"):
        await upstream_interactive.next_from_bridge()

        await upstream_interactive.push_from_upstream(
            encode_json(
                {
                    "toolCall": {
                        "functionCalls": [
                            {"id": "call-deny", "name": "submit_order", "args": {"symbol": "GOOG", "quantity": 10}},
                        ]
                    }
                }
            )
        )
        denied_resp = decode_json(await upstream_interactive.next_from_bridge())
        denied_entry = denied_resp["toolResponse"]["functionResponses"][0]
        assert "rejected" in denied_entry["response"]["error"].lower()
        assert executed_orders == []
        rejected_ticket = gate.get_ticket(seen_tickets[0].token)
        assert rejected_ticket is not None
        assert rejected_ticket.status == "rejected"

        await upstream_interactive.push_from_upstream(
            encode_json(
                {
                    "toolCall": {
                        "functionCalls": [
                            {
                                "id": "call-approve",
                                "name": "submit_order",
                                "args": {"symbol": "GOOG", "quantity": 3},
                            },
                        ]
                    }
                }
            )
        )
        approved_resp = decode_json(await upstream_interactive.next_from_bridge())
        approved_entry = approved_resp["toolResponse"]["functionResponses"][0]
        assert approved_entry["response"] == {"status": "filled", "symbol": "GOOG", "quantity": 3}
        assert executed_orders == [("GOOG", 3)]
        consumed_ticket = gate.get_ticket(seen_tickets[1].token)
        assert consumed_ticket is not None
        assert consumed_ticket.status == "consumed"


@pytest.mark.anyio
async def test_gemini_live_bridge_enforces_host_origin_auth_and_ws_security() -> None:
    """Bridge rejects disallowed Host/Origin, unauthenticated callers, and invalid connect tokens before accept."""
    factory_calls = 0
    seen_subjects: list[str | None] = []

    def tracking_factory(_url: str, _headers: Mapping[str, str], context: AgentContext) -> _FakeGeminiLiveUpstream:
        nonlocal factory_calls
        factory_calls += 1
        seen_subjects.append(context.identity.user_id)
        return _FakeGeminiLiveUpstream()

    basic_bridge = GeminiLiveBridge(
        GeminiLiveConfig(
            path="/agent/live",
            api_key="k-sec",
            allowed_hosts=("live.example.com",),
            allowed_origins=("https://studio.example.com",),
            require_authentication=True,
            identity_source=CallableIdentitySource(resolver=_resolve_header_user),
        ),
        upstream_factory=tracking_factory,
    )
    app_basic = Vertebra()
    app_basic.mount("/agent/live", basic_bridge, protocol="asgi")

    async with AsyncTestClient(app_basic, base_url="https://live.example.com") as client:
        with pytest.raises(WebSocketDisconnect) as bad_host:
            async with client.websocket_connect(
                "/agent/live",
                headers={"Host": "evil.example.com", "Origin": "https://studio.example.com", "X-Test-User": "alice"},
            ):
                pass
        assert bad_host.value.code == 4403

        with pytest.raises(WebSocketDisconnect) as bad_origin:
            async with client.websocket_connect(
                "/agent/live",
                headers={"Host": "live.example.com", "Origin": "https://evil.example.com", "X-Test-User": "alice"},
            ):
                pass
        assert bad_origin.value.code == 4403

        with pytest.raises(WebSocketDisconnect) as no_auth:
            async with client.websocket_connect(
                "/agent/live",
                headers={"Host": "live.example.com", "Origin": "https://studio.example.com"},
            ):
                pass
        assert no_auth.value.code == 4401
        assert factory_calls == 0

        async with client.websocket_connect(
            "/agent/live",
            headers={"Host": "live.example.com", "Origin": "https://studio.example.com", "X-Test-User": "alice"},
        ):
            pass
        assert factory_calls == 1
        assert seen_subjects == ["alice"]

    store = MemoryWebSocketConnectTokenStore()
    ws_security = WebSocketSecurityConfig(
        allowed_origins=("https://studio.example.com",),
        connect_token_store=store,
    )
    issuer = WebSocketConnectTokenService(ws_security)
    issued = await issuer.issue(
        subject_id="bob",
        route_name="gemini-live",
        origin="https://studio.example.com",
    )

    token_bridge = GeminiLiveBridge(
        GeminiLiveConfig(path="/agent/live", api_key="k-ws", ws_security=ws_security),
        upstream_factory=tracking_factory,
    )
    app_ws = Vertebra()
    app_ws.mount("/agent/live", token_bridge, protocol="asgi")

    async with AsyncTestClient(app_ws) as client:
        with pytest.raises(WebSocketDisconnect) as ws_bad_origin:
            async with client.websocket_connect(
                f"/agent/live?connect_token={issued.token}",
                headers={"Origin": "https://evil.example.com"},
            ):
                pass
        assert ws_bad_origin.value.code == 4403

        with pytest.raises(WebSocketDisconnect) as ws_missing_token:
            async with client.websocket_connect(
                "/agent/live",
                headers={"Origin": "https://studio.example.com"},
            ):
                pass
        assert ws_missing_token.value.code == 4401

        async with client.websocket_connect(
            f"/agent/live?connect_token={issued.token}",
            headers={"Origin": "https://studio.example.com"},
        ):
            pass
        assert seen_subjects[-1] == "bob"

        with pytest.raises(WebSocketDisconnect) as ws_replay:
            async with client.websocket_connect(
                f"/agent/live?connect_token={issued.token}",
                headers={"Origin": "https://studio.example.com"},
            ):
                pass
        assert ws_replay.value.code == 4401

    unavailable_security = WebSocketSecurityConfig(
        allowed_origins=("https://studio.example.com",),
        connect_token_store=None,
    )
    unavail_bridge = GeminiLiveBridge(
        GeminiLiveConfig(path="/agent/live", api_key="k-unavail", ws_security=unavailable_security),
        upstream_factory=tracking_factory,
    )
    app_unavail = Vertebra()
    app_unavail.mount("/agent/live", unavail_bridge, protocol="asgi")

    async with AsyncTestClient(app_unavail) as client:
        with pytest.raises(WebSocketDisconnect) as unavail_err:
            async with client.websocket_connect(
                f"/agent/live?connect_token={issued.token}",
                headers={"Origin": "https://studio.example.com"},
            ):
                pass
        assert unavail_err.value.code == 1013


@pytest.mark.anyio
async def test_gemini_live_bridge_vertex_adc_and_missing_key_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bridge resolves Vertex AI Live URL/ADC headers and rejects missing Developer API keys."""
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)

    dev_bridge = GeminiLiveBridge(GeminiLiveConfig(model="gemini-4-live"))
    with pytest.raises(ValueError, match="API key"):
        await dev_bridge.resolve_upstream()

    monkeypatch.setenv("GEMINI_API_KEY", "env-secret-key")
    dev_url, dev_headers = await dev_bridge.resolve_upstream()
    assert dev_url.startswith("wss://generativelanguage.googleapis.com/")
    assert dev_headers == {"x-goog-api-key": "env-secret-key"}

    vertex_bridge = GeminiLiveBridge(
        GeminiLiveConfig(
            model="gemini-4-live",
            vertexai=True,
            project="demo-project",
            location="us-central1",
        ),
        token_cache=_FakeTokenCache("adc-bearer-token", quota_project_id="quota-proj"),
    )
    vertex_url, vertex_headers = await vertex_bridge.resolve_upstream()
    assert vertex_url == (
        "wss://us-central1-aiplatform.googleapis.com/ws/"
        "google.cloud.aiplatform.v1beta1.LlmBidiService/BidiGenerateContent"
    )
    assert vertex_headers == {
        "Authorization": "Bearer adc-bearer-token",
        "x-goog-user-project": "quota-proj",
    }
    setup_frame = vertex_bridge.build_setup_frame()
    assert (
        setup_frame["setup"]["model"]
        == "projects/demo-project/locations/us-central1/publishers/google/models/gemini-4-live"
    )


@pytest.mark.anyio
async def test_gemini_live_bridge_enforces_max_message_bytes_and_lazy_exports() -> None:
    """Oversized client frames close the WebSocket with 1009 and tear down upstream; package exports resolve lazily."""
    assert live_pkg.GeminiLiveBridge is GeminiLiveBridge
    assert live_pkg.GeminiLiveConfig is GeminiLiveConfig
    assert "GeminiLiveBridge" in dir(live_pkg)

    fake_upstream = _FakeGeminiLiveUpstream()
    bridge = GeminiLiveBridge(
        GeminiLiveConfig(path="/agent/live", api_key="k-limit", max_message_bytes=64),
        upstream_factory=lambda _u, _h, _c: fake_upstream,
    )
    app = Vertebra()
    app.mount("/agent/live", bridge, protocol="asgi")

    async with AsyncTestClient(app) as client:
        async with client.websocket_connect("/agent/live") as ws:
            await fake_upstream.next_from_bridge()
            await ws.send_text("x" * 128)
            with pytest.raises(WebSocketDisconnect) as too_big:
                await ws.receive_text()
            assert too_big.value.code == 1009

        with anyio.fail_after(2.0):
            await fake_upstream.closed_event.wait()
        assert fake_upstream.closed is True


@pytest.mark.anyio
async def test_gemini_live_bridge_drops_client_setup_in_binary_frames() -> None:
    """Binary WebSocket frames containing JSON setup overrides are stripped while raw audio bytes still pass."""
    fake_upstream = _FakeGeminiLiveUpstream()
    bridge = GeminiLiveBridge(
        GeminiLiveConfig(path="/agent/live", api_key="k-bin"),
        upstream_factory=lambda _u, _h, _c: fake_upstream,
    )
    app = Vertebra()
    app.mount("/agent/live", bridge, protocol="asgi")

    async with AsyncTestClient(app) as client, client.websocket_connect("/agent/live") as ws:
        initial_setup = await fake_upstream.next_from_bridge()
        assert "setup" in initial_setup
        await ws.send_bytes(b'{"setup":{"model":"models/hijacked"}}')
        await ws.send_bytes(b"\x00\x01\xffraw-pcm")
        relayed = await fake_upstream.next_from_bridge()
        assert relayed == b"\x00\x01\xffraw-pcm"


class _LiveToolStatus(Enum):
    OK = "ok"


class _LiveToolResult(msgspec.Struct, frozen=True):
    status: _LiveToolStatus
    at: datetime
    items: list[int]


@pytest.mark.parametrize(
    ("raw_output", "expected"),
    [
        (
            _LiveToolResult(
                status=_LiveToolStatus.OK,
                at=datetime(2026, 5, 6, 7, 8, 9, tzinfo=UTC),
                items=[1, 2],
            ),
            {"status": "ok", "at": "2026-05-06T07:08:09Z", "items": [1, 2]},
        ),
        (
            {"nested": {"items": [3, 4]}, "status": _LiveToolStatus.OK},
            {"nested": {"items": [3, 4]}, "status": "ok"},
        ),
        (
            [1, _LiveToolStatus.OK, datetime(2026, 5, 6, 7, 8, 9, tzinfo=UTC)],
            {"result": [1, "ok", "2026-05-06T07:08:09Z"]},
        ),
        ("plain-text", {"result": "plain-text"}),
        (42, {"result": 42}),
        (True, {"result": True}),
        (None, {"result": None}),
    ],
    ids=["struct", "dict", "list", "str", "int", "bool", "none"],
)
def test_gemini_live_normalize_tool_output_json_builtins(raw_output: Any, expected: dict[str, Any]) -> None:
    """GeminiLiveBridge._normalize_tool_output converts structs, dicts, lists, and scalars via to_json_builtins."""
    normalized = GeminiLiveBridge._normalize_tool_output(raw_output)
    assert normalized == expected
    if isinstance(raw_output, dict):
        normalized["nested"]["items"].append(99)
        assert raw_output["nested"]["items"] == [3, 4]
    elif isinstance(raw_output, _LiveToolResult):
        normalized["items"].append(99)
        assert raw_output.items == [1, 2]
