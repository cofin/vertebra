"""In-process WebSocket and HTTP mount tests for ACPMount via SyncTestClient and AsyncTestClient."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from typing import Any

import anyio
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


def _resolve_test_user(request: IdentityRequest) -> CallerIdentity | None:
    user_id = request.headers.get("x-test-user")
    if not user_id:
        return None
    return CallerIdentity(user_id=user_id, auth_scheme="connection")


def _parse_sse_data_events(body: str) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for block in body.split("\n\n"):
        data_lines = [line[5:].lstrip() for line in block.splitlines() if line.startswith("data:")]
        if data_lines:
            events.append(decode_json("\n".join(data_lines)))
    return events


@pytest.mark.anyio
async def test_acp_http_transport_full_lifecycle_and_sse_stream() -> None:
    """When enable_http_transport=True, ACPMount serves JSON-RPC POST, GET SSE updates, and DELETE close."""
    provider = _CountingProvider()
    app = Vertebra(
        plugins=[
            AgentPlugin(
                AgentPluginConfig(
                    runtime=AgentRuntime(agent=Agent(name="http-acp"), model_provider=provider),
                    session_store=MemorySessionStore(),
                    acp=ACPConfig(
                        path="/acp",
                        agent_name="http-acp",
                        enable_http_transport=True,
                        identity_source=CallableIdentitySource(resolver=_resolve_test_user),
                    ),
                )
            )
        ]
    )

    async with AsyncTestClient(app) as client:
        auth_headers = {"X-Test-User": "alice"}
        init_resp = await client.post(
            "/acp",
            headers=auth_headers,
            content=encode_json({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}}),
        )
        assert init_resp.status_code == 200
        init_body = init_resp.json()
        assert init_body["id"] == 1
        assert init_body["result"]["protocolVersion"] == 1
        assert init_body["result"]["agentInfo"]["name"] == "http-acp"
        http_session_id = init_resp.headers.get("acp-session-id")
        assert http_session_id

        session_headers = {**auth_headers, "ACP-Session-Id": http_session_id}
        new_resp = await client.post(
            "/acp",
            headers=session_headers,
            content=encode_json({"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {"cwd": "/repo"}}),
        )
        assert new_resp.status_code == 200
        assert new_resp.headers.get("acp-session-id") == http_session_id
        acp_session_id = new_resp.json()["result"]["sessionId"]
        assert acp_session_id

        sse_result: dict[str, Any] = {}

        async def collect_sse() -> None:
            resp = await client.get(
                "/acp",
                headers={**session_headers, "Accept": "text/event-stream"},
            )
            sse_result["status"] = resp.status_code
            sse_result["content_type"] = resp.headers.get("content-type", "")
            sse_result["session_header"] = resp.headers.get("acp-session-id")
            sse_result["text"] = resp.text

        async with anyio.create_task_group() as tg:
            tg.start_soon(collect_sse)
            await anyio.sleep(0.02)

            prompt_resp = await client.post(
                "/acp",
                headers=session_headers,
                content=encode_json(
                    {
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "session/prompt",
                        "params": {
                            "sessionId": acp_session_id,
                            "prompt": [{"type": "text", "text": "hello over http"}],
                        },
                    }
                ),
            )
            assert prompt_resp.status_code == 200
            assert prompt_resp.headers.get("acp-session-id") == http_session_id
            assert prompt_resp.json()["result"]["stopReason"] == "end_turn"

            list_resp = await client.post(
                "/acp",
                headers=session_headers,
                content=encode_json({"jsonrpc": "2.0", "id": 4, "method": "session/list", "params": {}}),
            )
            assert list_resp.status_code == 200
            listed_ids = [entry["sessionId"] for entry in list_resp.json()["result"]["sessions"]]
            assert acp_session_id in listed_ids

            notif_resp = await client.post(
                "/acp",
                headers=session_headers,
                content=encode_json(
                    {
                        "jsonrpc": "2.0",
                        "method": "session/cancel",
                        "params": {"sessionId": acp_session_id},
                    }
                ),
            )
            assert notif_resp.status_code == 202
            assert notif_resp.headers.get("acp-session-id") == http_session_id

            close_resp = await client.post(
                "/acp",
                headers=session_headers,
                content=encode_json(
                    {
                        "jsonrpc": "2.0",
                        "id": 5,
                        "method": "session/close",
                        "params": {"sessionId": acp_session_id},
                    }
                ),
            )
            assert close_resp.status_code == 200
            assert close_resp.json()["result"] == {}

            after_close_list = await client.post(
                "/acp",
                headers=session_headers,
                content=encode_json({"jsonrpc": "2.0", "id": 6, "method": "session/list", "params": {}}),
            )
            assert after_close_list.status_code == 200
            assert after_close_list.json()["result"]["sessions"] == []

            delete_resp = await client.delete("/acp", headers=session_headers)
            assert delete_resp.status_code == 204

        assert sse_result["status"] == 200
        assert "text/event-stream" in sse_result["content_type"]
        assert sse_result["session_header"] == http_session_id
        sse_events = _parse_sse_data_events(sse_result["text"])
        assert any(
            event.get("method") == "session/update"
            and event.get("params", {}).get("sessionId") == acp_session_id
            and event.get("params", {}).get("update", {}).get("content", {}).get("text") == "reply-turn-1"
            for event in sse_events
        )

        gone_resp = await client.post(
            "/acp",
            headers=session_headers,
            content=encode_json({"jsonrpc": "2.0", "id": 7, "method": "session/list", "params": {}}),
        )
        assert gone_resp.status_code == 404
        assert gone_resp.json()["error"]["code"] == ACP_RESOURCE_NOT_FOUND


@pytest.mark.anyio
async def test_acp_http_transport_enforces_host_origin_auth_and_owner_isolation() -> None:
    """HTTP transport enforces allowed_hosts (403), allowed_origins (403), auth (401), and owner isolation."""
    app = Vertebra(
        plugins=[
            AgentPlugin(
                AgentPluginConfig(
                    runtime=AgentRuntime(agent=Agent(name="secure-http-acp"), model_provider=_CountingProvider()),
                    session_store=MemorySessionStore(),
                    acp=ACPConfig(
                        path="/acp",
                        agent_name="secure-http-acp",
                        enable_http_transport=True,
                        allowed_hosts=("api.example.com",),
                        allowed_origins=("https://app.example.com",),
                        require_authentication=True,
                        identity_source=CallableIdentitySource(resolver=_resolve_test_user),
                    ),
                )
            )
        ]
    )

    init_payload = encode_json({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}})

    async with AsyncTestClient(app, base_url="https://api.example.com") as client:
        bad_host = await client.post(
            "/acp",
            headers={"Host": "evil.example.com", "Origin": "https://app.example.com", "X-Test-User": "alice"},
            content=init_payload,
        )
        assert bad_host.status_code == 403

        bad_origin = await client.post(
            "/acp",
            headers={"Host": "api.example.com", "Origin": "https://evil.example.com", "X-Test-User": "alice"},
            content=init_payload,
        )
        assert bad_origin.status_code == 403

        unauth = await client.post(
            "/acp",
            headers={"Host": "api.example.com", "Origin": "https://app.example.com"},
            content=init_payload,
        )
        assert unauth.status_code == 401

        alice_headers = {"Host": "api.example.com", "Origin": "https://app.example.com", "X-Test-User": "alice"}
        alice_init = await client.post("/acp", headers=alice_headers, content=init_payload)
        assert alice_init.status_code == 200
        alice_token = alice_init.headers["acp-session-id"]

        bob_headers = {
            "Host": "api.example.com",
            "Origin": "https://app.example.com",
            "X-Test-User": "bob",
            "ACP-Session-Id": alice_token,
        }
        hijack_post = await client.post(
            "/acp",
            headers=bob_headers,
            content=encode_json({"jsonrpc": "2.0", "id": 2, "method": "session/list", "params": {}}),
        )
        assert hijack_post.status_code == 404

        hijack_sse = await client.get("/acp", headers={**bob_headers, "Accept": "text/event-stream"})
        assert hijack_sse.status_code == 404

        hijack_delete = await client.delete("/acp", headers=bob_headers)
        assert hijack_delete.status_code == 404


@pytest.mark.anyio
async def test_acp_http_transport_isolates_unauthenticated_callers() -> None:
    """Unauthenticated HTTP callers receive isolated per-session owners and cannot view each other's sessions."""
    app = Vertebra(
        plugins=[
            AgentPlugin(
                AgentPluginConfig(
                    runtime=AgentRuntime(agent=Agent(name="anon-http-acp"), model_provider=_CountingProvider()),
                    session_store=MemorySessionStore(),
                    acp=ACPConfig(
                        path="/acp",
                        agent_name="anon-http-acp",
                        enable_http_transport=True,
                        require_authentication=False,
                    ),
                )
            )
        ]
    )

    init_payload = encode_json({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}})

    async with AsyncTestClient(app) as client:
        uninit_resp = await client.post(
            "/acp",
            content=encode_json({"jsonrpc": "2.0", "id": 9, "method": "session/list", "params": {}}),
        )
        assert uninit_resp.status_code == 200
        assert uninit_resp.json()["error"]["code"] == -32600

        init_a = await client.post("/acp", content=init_payload)
        assert init_a.status_code == 200
        token_a = init_a.headers["acp-session-id"]

        new_a = await client.post(
            "/acp",
            headers={"ACP-Session-Id": token_a},
            content=encode_json({"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {"cwd": "/repo"}}),
        )
        assert new_a.status_code == 200
        sid_a = new_a.json()["result"]["sessionId"]

        init_b = await client.post("/acp", content=init_payload)
        assert init_b.status_code == 200
        token_b = init_b.headers["acp-session-id"]
        assert token_b != token_a

        list_b = await client.post(
            "/acp",
            headers={"ACP-Session-Id": token_b},
            content=encode_json({"jsonrpc": "2.0", "id": 2, "method": "session/list", "params": {}}),
        )
        assert list_b.status_code == 200
        assert list_b.json()["result"]["sessions"] == []

        load_a_from_b = await client.post(
            "/acp",
            headers={"ACP-Session-Id": token_b},
            content=encode_json(
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "session/load",
                    "params": {"sessionId": sid_a, "cwd": "/repo"},
                }
            ),
        )
        assert load_a_from_b.status_code == 200
        assert load_a_from_b.json()["error"]["code"] == ACP_RESOURCE_NOT_FOUND


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("raw_body", "expected_code"),
    [
        (b"{not-valid-json", -32700),
        (b"   ", -32700),
        (b'[{"jsonrpc":"2.0","id":1,"method":"initialize"}]', -32600),
        (b'{"jsonrpc":"2.0","id":null,"method":"initialize"}', -32600),
        (b'{"jsonrpc":"2.0","id":true,"method":"initialize"}', -32600),
        (b'{"jsonrpc":"1.0","id":1,"method":"initialize"}', -32600),
        (b'{"jsonrpc":"2.0","id":1}', -32600),
    ],
)
async def test_acp_http_transport_rejects_malformed_jsonrpc_envelopes(
    raw_body: bytes,
    expected_code: int,
) -> None:
    """Invalid JSON, batch arrays, null/bool IDs, and malformed envelopes return HTTP 400 with JSON-RPC error."""
    app = Vertebra(
        plugins=[
            AgentPlugin(
                AgentPluginConfig(
                    runtime=AgentRuntime(agent=Agent(name="val-http-acp"), model_provider=_CountingProvider()),
                    acp=ACPConfig(path="/acp", enable_http_transport=True),
                )
            )
        ]
    )

    async with AsyncTestClient(app) as client:
        resp = await client.post("/acp", content=raw_body)
        assert resp.status_code == 400
        assert resp.json()["error"]["code"] == expected_code


@pytest.mark.anyio
@pytest.mark.parametrize("method", ["PUT", "PATCH"])
async def test_acp_http_transport_rejects_unsupported_methods_with_405(method: str) -> None:
    """Unsupported HTTP methods return 405 Method Not Allowed with an Allow header."""
    app = Vertebra(
        plugins=[
            AgentPlugin(
                AgentPluginConfig(
                    runtime=AgentRuntime(agent=Agent(name="meth-http-acp"), model_provider=_CountingProvider()),
                    acp=ACPConfig(path="/acp", enable_http_transport=True),
                )
            )
        ]
    )

    async with AsyncTestClient(app) as client:
        resp = await client.request(method, "/acp")
        assert resp.status_code == 405
        assert "POST" in (resp.headers.get("allow") or "")


@pytest.mark.anyio
async def test_acp_http_transport_enforces_max_message_bytes_and_get_accept_headers() -> None:
    """Oversized POST payloads return 413; GET requires text/event-stream (406) and session header (400)."""
    app = Vertebra(
        plugins=[
            AgentPlugin(
                AgentPluginConfig(
                    runtime=AgentRuntime(agent=Agent(name="limit-http-acp"), model_provider=_CountingProvider()),
                    acp=ACPConfig(path="/acp", enable_http_transport=True, max_message_bytes=128),
                )
            )
        ]
    )

    async with AsyncTestClient(app) as client:
        oversized = encode_json(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {"protocolVersion": 1, "padding": "x" * 256},
            }
        )
        too_large = await client.post("/acp", content=oversized)
        assert too_large.status_code == 413

        bad_accept = await client.get("/acp", headers={"Accept": "application/json"})
        assert bad_accept.status_code == 406

        missing_sse_session = await client.get("/acp", headers={"Accept": "text/event-stream"})
        assert missing_sse_session.status_code == 400

        missing_delete_session = await client.delete("/acp")
        assert missing_delete_session.status_code == 400
