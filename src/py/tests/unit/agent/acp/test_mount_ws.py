"""In-process WebSocket and HTTP mount tests for ACPMount via SyncTestClient and AsyncTestClient."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from typing import Any

import pytest

from vertebra import Vertebra, WebSocketDisconnect
from vertebra.agent.acp.models import ACP_RESOURCE_NOT_FOUND, ACPConfig
from vertebra.agent.agents import Agent, AgentMessage
from vertebra.agent.core.context import CallerIdentity
from vertebra.agent.core.identity import CallableIdentitySource, IdentityRequest
from vertebra.agent.core.schema import Tool
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.agent.runtime import AgentRuntime, ModelDelta
from vertebra.agent.sessions import MemorySessionStore
from vertebra.framework.security.websocket import (
    MemoryWebSocketConnectTokenStore,
    WebSocketConnectTokenService,
    WebSocketSecurityConfig,
)
from vertebra.testing import AsyncTestClient, SyncTestClient
from vertebra.utils.serializers import decode_json, encode_json


class _CountingProvider:
    """Provider replying with turn count so multi-turn persistence across reconnects is observable."""

    def __init__(self) -> None:
        self.calls = 0

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: Any = None,
    ) -> AsyncIterator[ModelDelta]:
        _ = (tools, system_instruction, context)
        self.calls += 1
        user_turns = sum(1 for msg in messages if msg.role == "user")
        yield ModelDelta(event_type="delta", text=f"reply-turn-{user_turns}")


def test_acp_mount_http_returns_426_and_sync_ws_roundtrip() -> None:
    """Plain HTTP GET /acp returns 426; anonymous WS isolates sessions and authenticated WS reconnects cleanly."""
    provider = _CountingProvider()

    def resolve_header_user(request: IdentityRequest) -> CallerIdentity | None:
        user_id = request.headers.get("x-test-user")
        if not user_id:
            return None
        return CallerIdentity(user_id=user_id, auth_scheme="connection")

    app = Vertebra(
        plugins=[
            AgentPlugin(
                AgentPluginConfig(
                    runtime=AgentRuntime(agent=Agent(name="ws-agent"), model_provider=provider),
                    session_store=MemorySessionStore(),
                    acp=ACPConfig(
                        path="/acp",
                        agent_name="ws-agent",
                        identity_source=CallableIdentitySource(resolver=resolve_header_user),
                    ),
                )
            )
        ]
    )

    with SyncTestClient(app) as client:
        http_resp = client.get("/acp")
        assert http_resp.status_code == 426
        assert http_resp.headers.get("upgrade") == "websocket"

        with client.websocket_connect("/acp") as anon_ws1:
            anon_ws1.send_text(
                encode_json({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}})
            )
            init = decode_json(anon_ws1.receive_text())
            assert init["result"]["protocolVersion"] == 1
            assert init["result"]["agentInfo"]["name"] == "ws-agent"

            anon_ws1.send_text(
                encode_json({"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {"cwd": "/repo"}})
            )
            anon_session_id = decode_json(anon_ws1.receive_text())["result"]["sessionId"]

            anon_ws1.send_text(
                encode_json(
                    {
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "session/prompt",
                        "params": {"sessionId": anon_session_id, "prompt": [{"type": "text", "text": "hello"}]},
                    }
                )
            )
            chunk = decode_json(anon_ws1.receive_text())
            assert chunk["method"] == "session/update"
            assert chunk["params"]["update"]["content"]["text"] == "reply-turn-1"
            done = decode_json(anon_ws1.receive_text())
            assert done["id"] == 3
            assert done["result"]["stopReason"] == "end_turn"

        with client.websocket_connect("/acp") as anon_ws2:
            anon_ws2.send_text(
                encode_json({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}})
            )
            assert decode_json(anon_ws2.receive_text())["result"]["protocolVersion"] == 1

            anon_ws2.send_text(
                encode_json(
                    {
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "session/load",
                        "params": {"sessionId": anon_session_id, "cwd": "/repo"},
                    }
                )
            )
            denied = decode_json(anon_ws2.receive_text())
            assert denied["id"] == 2
            assert denied["error"]["code"] == ACP_RESOURCE_NOT_FOUND

        with client.websocket_connect("/acp", headers={"X-Test-User": "alice"}) as ws1:
            ws1.send_text(
                encode_json({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}})
            )
            assert decode_json(ws1.receive_text())["result"]["protocolVersion"] == 1

            ws1.send_text(encode_json({"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {"cwd": "/repo"}}))
            session_id = decode_json(ws1.receive_text())["result"]["sessionId"]

            ws1.send_text(
                encode_json(
                    {
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "session/prompt",
                        "params": {"sessionId": session_id, "prompt": [{"type": "text", "text": "hello"}]},
                    }
                )
            )
            assert decode_json(ws1.receive_text())["params"]["update"]["content"]["text"] == "reply-turn-1"
            assert decode_json(ws1.receive_text())["result"]["stopReason"] == "end_turn"

        with client.websocket_connect("/acp", headers={"X-Test-User": "alice"}) as ws2:
            ws2.send_text(
                encode_json({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}})
            )
            assert decode_json(ws2.receive_text())["result"]["protocolVersion"] == 1

            ws2.send_text(
                encode_json(
                    {
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "session/load",
                        "params": {"sessionId": session_id, "cwd": "/repo"},
                    }
                )
            )
            replayed_user = decode_json(ws2.receive_text())
            replayed_agent = decode_json(ws2.receive_text())
            loaded = decode_json(ws2.receive_text())
            assert replayed_user["params"]["update"]["sessionUpdate"] == "user_message_chunk"
            assert replayed_agent["params"]["update"]["sessionUpdate"] == "agent_message_chunk"
            assert loaded["id"] == 2

            ws2.send_text(
                encode_json(
                    {
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "session/prompt",
                        "params": {"sessionId": session_id, "prompt": [{"type": "text", "text": "second"}]},
                    }
                )
            )
            chunk2 = decode_json(ws2.receive_text())
            assert chunk2["params"]["update"]["content"]["text"] == "reply-turn-2"
            assert decode_json(ws2.receive_text())["result"]["stopReason"] == "end_turn"


@pytest.mark.anyio
async def test_acp_mount_ws_security_origin_and_single_use_connect_token() -> None:
    """ACPMount enforces allowed origins (4403) and single-use WebSocketConnectTokenService tokens (4401)."""
    store = MemoryWebSocketConnectTokenStore()
    ws_security = WebSocketSecurityConfig(
        allowed_origins=("https://app.example.com",),
        connect_token_store=store,
    )
    issuer = WebSocketConnectTokenService(ws_security)
    issued = await issuer.issue(
        subject_id="alice",
        route_name="acp",
        origin="https://app.example.com",
    )

    app = Vertebra(
        plugins=[
            AgentPlugin(
                AgentPluginConfig(
                    runtime=AgentRuntime(agent=Agent(name="sec-acp"), model_provider=_CountingProvider()),
                    acp=ACPConfig(path="/acp", agent_name="sec-acp", ws_security=ws_security),
                )
            )
        ]
    )

    async with AsyncTestClient(app) as client:
        with pytest.raises(WebSocketDisconnect) as bad_origin:
            async with client.websocket_connect(
                f"/acp?connect_token={issued.token}",
                headers={"Origin": "https://evil.example.com"},
            ):
                pass
        assert bad_origin.value.code == 4403

        with pytest.raises(WebSocketDisconnect) as missing_token:
            async with client.websocket_connect(
                "/acp",
                headers={"Origin": "https://app.example.com"},
            ):
                pass
        assert missing_token.value.code == 4401

        async with client.websocket_connect(
            f"/acp?connect_token={issued.token}",
            headers={"Origin": "https://app.example.com"},
        ) as ws:
            await ws.send_text(
                encode_json({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}})
            )
            init = decode_json(await ws.receive_text())
            assert init["result"]["protocolVersion"] == 1

        with pytest.raises(WebSocketDisconnect) as replay_err:
            async with client.websocket_connect(
                f"/acp?connect_token={issued.token}",
                headers={"Origin": "https://app.example.com"},
            ):
                pass
        assert replay_err.value.code == 4401
