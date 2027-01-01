"""In-process WebSocket and HTTP mount tests for ACPMount via SyncTestClient and AsyncTestClient."""

import asyncio
import hashlib
import math
from collections.abc import AsyncIterator, Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

import vertebra.agent.acp.routes as acp_routes_mod
from vertebra import Vertebra
from vertebra.agent.acp.connection import InMemoryACPTransport, create_memory_acp_pair
from vertebra.agent.acp.models import (
    ACP_RESOURCE_NOT_FOUND,
    ACPClientCapabilities,
    ACPConfig,
    ACPFilesystemCapabilities,
    ACPImplementationInfo,
)
from vertebra.agent.acp.routes import ACPMount
from vertebra.agent.acp.service import ACPConnectionStateSnapshot, ACPService
from vertebra.agent.acp.sessions import MemoryACPSessionIndex
from vertebra.agent.agents import Agent, AgentMessage
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.identity import CallableIdentitySource, IdentityRequest
from vertebra.agent.core.schema import Tool
from vertebra.agent.core.sse import SseStreamBroker
from vertebra.agent.core.sse_cache import CacheSseStreamBroker
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.agent.runtime import AgentRuntime, ModelDelta
from vertebra.agent.sessions import MemorySessionStore
from vertebra.cache import AsyncCacheStore
from vertebra.framework.exceptions import WebSocketDisconnect
from vertebra.framework.security.websocket import (
    MemoryWebSocketConnectTokenStore,
    WebSocketConnectTokenService,
    WebSocketSecurityConfig,
)
from vertebra.testing import AsyncTestClient, SyncTestClient
from vertebra.utils.concurrency import TaskGroup, move_on_after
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

        async with TaskGroup() as tg:
            tg.start_soon(collect_sse)
            await asyncio.sleep(0.02)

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

    open_hosts_app = Vertebra(
        plugins=[
            AgentPlugin(
                AgentPluginConfig(
                    runtime=AgentRuntime(agent=Agent(name="open-host-acp"), model_provider=_CountingProvider()),
                    session_store=MemorySessionStore(),
                    acp=ACPConfig(
                        path="/acp",
                        agent_name="open-host-acp",
                        enable_http_transport=True,
                        allowed_hosts=(),
                    ),
                )
            )
        ]
    )
    async with AsyncTestClient(open_hosts_app, base_url="https://api.example.com") as client:
        comma_host = await client.post(
            "/acp",
            headers={"Host": "api.example.com, evil.example.com"},
            content=init_payload,
        )
        assert comma_host.status_code == 403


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


def _build_shared_acp_worker(
    *,
    cache_url: str | None,
    session_store: MemorySessionStore,
    session_index: MemoryACPSessionIndex,
    provider: _CountingProvider,
    http_session_ttl_seconds: float = 3600.0,
) -> tuple[Vertebra, ACPMount]:
    service = ACPService(
        runtime=AgentRuntime(agent=Agent(name="shared-http-acp"), model_provider=provider),
        config=ACPConfig(
            path="/acp",
            agent_name="shared-http-acp",
            enable_http_transport=True,
            cache_url=cache_url,
            http_session_ttl_seconds=http_session_ttl_seconds,
            identity_source=CallableIdentitySource(resolver=_resolve_test_user),
        ),
        session_store=session_store,
        session_index=session_index,
    )
    mount = ACPMount(service)
    app = Vertebra()
    app.mount("/acp", mount, protocol="asgi")
    return app, mount


def _parse_sse_blocks(body: str) -> list[tuple[str, dict[str, Any]]]:
    parsed: list[tuple[str, dict[str, Any]]] = []
    for block in body.split("\n\n"):
        event_id = ""
        data_lines: list[str] = []
        for line in block.splitlines():
            if line.startswith("id:"):
                event_id = line[3:].strip()
            elif line.startswith("data:"):
                data_lines.append(line[5:].lstrip())
        if data_lines:
            parsed.append((event_id, decode_json("\n".join(data_lines))))
    return parsed


async def _read_sse_events_once(
    mount: ACPMount,
    *,
    headers: Mapping[str, str],
    min_events: int = 1,
) -> list[tuple[str, dict[str, Any]]]:
    raw_headers = [(k.lower().encode("latin-1"), v.encode("latin-1")) for k, v in headers.items()]
    scope: dict[str, Any] = {
        "type": "http",
        "method": "GET",
        "path": "/acp",
        "raw_path": b"/acp",
        "headers": raw_headers,
    }
    disconnect = asyncio.Event()
    chunks: list[bytes] = []
    status_holder: list[int] = []

    async def receive() -> dict[str, Any]:
        await disconnect.wait()
        return {"type": "http.disconnect"}

    async def send(message: Mapping[str, Any]) -> None:
        msg_type = message.get("type")
        if msg_type == "http.response.start":
            status_holder.append(int(message["status"]))
        elif msg_type == "http.response.body":
            body = bytes(message.get("body") or b"")
            if body:
                chunks.append(body)
                if len(_parse_sse_blocks(b"".join(chunks).decode("utf-8"))) >= min_events:
                    disconnect.set()
            if not message.get("more_body", False):
                disconnect.set()

    async with move_on_after(5.0):
        await mount(scope, receive, send)
    assert status_holder == [200]
    return _parse_sse_blocks(b"".join(chunks).decode("utf-8"))


@pytest.mark.parametrize(
    ("cache_url", "ttl_seconds", "should_fail"),
    [
        (None, 3600.0, False),
        ("memory://", 60.0, False),
        ("file:///tmp/acp-cache-test", 0.5, False),
        ("http://unsupported.example", 60.0, True),
        ("invalid-url", 60.0, True),
        ("memory://", 0.0, True),
        ("memory://", -5.0, True),
        ("memory://", math.nan, True),
        ("memory://", math.inf, True),
    ],
)
def test_acp_config_cache_url_and_http_session_ttl_validation(
    cache_url: str | None,
    ttl_seconds: float,
    should_fail: bool,
) -> None:
    """ACPConfig validates cache_url schemes and requires positive finite http_session_ttl_seconds."""
    if should_fail:
        with pytest.raises(ValueError):
            ACPConfig(cache_url=cache_url, http_session_ttl_seconds=ttl_seconds)
        return
    cfg = ACPConfig(cache_url=cache_url, http_session_ttl_seconds=ttl_seconds)
    assert cfg.cache_url == cache_url
    assert cfg.http_session_ttl_seconds == ttl_seconds


@pytest.mark.parametrize("initialized", [False, True])
async def test_acp_service_connection_state_snapshot_and_restore_seam(initialized: bool) -> None:
    """build_connection restores state snapshots without bypassing -32600 for uninitialized connections."""
    service = ACPService(
        runtime=AgentRuntime(agent=Agent(name="seam-acp"), model_provider=_CountingProvider()),
    )
    observed: list[ACPConnectionStateSnapshot] = []
    client_transport, server_transport = create_memory_acp_pair()

    async def on_state_change(snapshot: ACPConnectionStateSnapshot) -> None:
        observed.append(snapshot)

    restored = ACPConnectionStateSnapshot(
        initialized=initialized,
        client_capabilities=ACPClientCapabilities(
            fs=ACPFilesystemCapabilities(read_text_file=True),
            terminal=True,
        ),
        client_info=ACPImplementationInfo(name="peer-cli", version="2.0.0"),
    )
    conn = service.build_connection(
        server_transport,
        initial_state=restored,
        on_state_change=on_state_change,
    )
    before = service.get_connection_state(conn)
    assert before is not None
    assert before.initialized is initialized
    assert before.client_capabilities.fs.read_text_file is True
    assert before.client_capabilities.terminal is True
    assert before.client_info == ACPImplementationInfo(name="peer-cli", version="2.0.0")

    assert conn._on_request is not None
    if not initialized:
        with pytest.raises(Exception, match="initialized"):
            await conn._on_request("session/list", {})
        await conn._on_request(
            "initialize",
            {
                "protocolVersion": 1,
                "clientCapabilities": {"fs": {"writeTextFile": True}},
                "clientInfo": {"name": "fresh-cli", "version": "1.0.0"},
            },
        )
        after = service.get_connection_state(conn)
        assert after is not None
        assert after.initialized is True
        assert after.client_capabilities.fs.write_text_file is True
        assert after.client_info == ACPImplementationInfo(name="fresh-cli", version="1.0.0")
        assert len(observed) == 1
        assert observed[0] == after
    else:
        listed = await conn._on_request("session/list", {})
        assert listed == {"sessions": []}
        assert observed == []

    await conn.aclose()
    assert isinstance(client_transport, InMemoryACPTransport)
    await client_transport.aclose()


@pytest.mark.parametrize("cache_url", [None, "memory://"])
async def test_acp_mount_cache_url_memory_and_default_process_local(cache_url: str | None) -> None:
    """Default cache_url=None keeps process-local state; cache_url='memory://' hashes keys and isolates workers."""
    shared_store = MemorySessionStore()
    shared_index = MemoryACPSessionIndex()
    provider = _CountingProvider()
    app_a, mount_a = _build_shared_acp_worker(
        cache_url=cache_url,
        session_store=shared_store,
        session_index=shared_index,
        provider=provider,
    )
    app_b, mount_b = _build_shared_acp_worker(
        cache_url=cache_url,
        session_store=shared_store,
        session_index=shared_index,
        provider=provider,
    )

    async with AsyncTestClient(app_a) as client_a, AsyncTestClient(app_b) as client_b:
        if cache_url is None:
            assert mount_a._http_session_store is None
            assert type(mount_a._sse_broker) is SseStreamBroker
        else:
            assert isinstance(mount_a._http_session_store, AsyncCacheStore)
            assert mount_a._http_session_store.key_prefix == "vtb:acp:http:"
            assert isinstance(mount_a._sse_broker, CacheSseStreamBroker)
            assert mount_a._sse_broker.key_prefix == "vtb:acp:sse:"

        init_resp = await client_a.post(
            "/acp",
            headers={"X-Test-User": "alice"},
            content=encode_json({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}}),
        )
        assert init_resp.status_code == 200
        token = init_resp.headers["acp-session-id"]

        if cache_url == "memory://":
            digest = hashlib.sha256(token.encode("utf-8")).hexdigest()
            assert mount_a._http_session_store is not None
            assert await mount_a._http_session_store.get(digest) is not None
            assert await mount_a._http_session_store.get(token) is None

        peer_resp = await client_b.post(
            "/acp",
            headers={"X-Test-User": "alice", "ACP-Session-Id": token},
            content=encode_json({"jsonrpc": "2.0", "id": 2, "method": "session/list", "params": {}}),
        )
        assert peer_resp.status_code == 404
        assert mount_b._http_sessions == {}


@pytest.mark.parametrize("cache_kind", ["file", "sqlite"])
async def test_acp_mount_shared_http_sessions_and_sse_resume_across_workers(
    cache_kind: str,
    tmp_path: Path,
) -> None:
    """Two ACPMount workers sharing cache_url route POST/GET/SSE-resume across instances and survive worker A shutdown."""
    cache_url = f"file://{tmp_path}" if cache_kind == "file" else f"sqlite:///{tmp_path / 'acp.sqlite'}"
    shared_store = MemorySessionStore()
    shared_index = MemoryACPSessionIndex()
    provider = _CountingProvider()
    app_a, mount_a = _build_shared_acp_worker(
        cache_url=cache_url,
        session_store=shared_store,
        session_index=shared_index,
        provider=provider,
    )
    app_b, mount_b = _build_shared_acp_worker(
        cache_url=cache_url,
        session_store=shared_store,
        session_index=shared_index,
        provider=provider,
    )

    alice_headers = {"X-Test-User": "alice"}
    async with AsyncTestClient(app_b) as client_b:
        async with AsyncTestClient(app_a) as client_a:
            init_resp = await client_a.post(
                "/acp",
                headers=alice_headers,
                content=encode_json(
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "initialize",
                        "params": {
                            "protocolVersion": 1,
                            "clientCapabilities": {"fs": {"readTextFile": True}, "terminal": True},
                            "clientInfo": {"name": "multi-worker-client", "version": "1.2.3"},
                        },
                    }
                ),
            )
            assert init_resp.status_code == 200
            http_session_id = init_resp.headers["acp-session-id"]
            assert mount_b._http_sessions == {}

            session_headers = {**alice_headers, "ACP-Session-Id": http_session_id}
            new_resp = await client_b.post(
                "/acp",
                headers=session_headers,
                content=encode_json({"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {"cwd": "/repo"}}),
            )
            assert new_resp.status_code == 200
            acp_session_id = new_resp.json()["result"]["sessionId"]
            assert http_session_id in mount_b._http_sessions

            restored_conn = mount_b._http_sessions[http_session_id].connection
            restored_state = mount_b.service.get_connection_state(restored_conn)
            assert restored_state is not None
            assert restored_state.initialized is True
            assert restored_state.client_capabilities.fs.read_text_file is True
            assert restored_state.client_capabilities.terminal is True
            assert restored_state.client_info == ACPImplementationInfo(name="multi-worker-client", version="1.2.3")

            prompt_1 = await client_a.post(
                "/acp",
                headers=session_headers,
                content=encode_json(
                    {
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "session/prompt",
                        "params": {
                            "sessionId": acp_session_id,
                            "prompt": [{"type": "text", "text": "turn one"}],
                        },
                    }
                ),
            )
            assert prompt_1.status_code == 200
            assert prompt_1.json()["result"]["stopReason"] == "end_turn"

            events_first = await _read_sse_events_once(
                mount_b,
                headers={**session_headers, "Accept": "text/event-stream"},
                min_events=1,
            )
            turn_1_event = next(
                (event_id, payload)
                for event_id, payload in events_first
                if payload.get("method") == "session/update"
                and payload.get("params", {}).get("update", {}).get("content", {}).get("text") == "reply-turn-1"
            )
            first_event_id = turn_1_event[0]
            assert first_event_id

            prompt_2 = await client_a.post(
                "/acp",
                headers=session_headers,
                content=encode_json(
                    {
                        "jsonrpc": "2.0",
                        "id": 4,
                        "method": "session/prompt",
                        "params": {
                            "sessionId": acp_session_id,
                            "prompt": [{"type": "text", "text": "turn two"}],
                        },
                    }
                ),
            )
            assert prompt_2.status_code == 200

            events_resumed = await _read_sse_events_once(
                mount_b,
                headers={**session_headers, "Accept": "text/event-stream", "Last-Event-ID": first_event_id},
                min_events=1,
            )
            resumed_texts = [
                payload.get("params", {}).get("update", {}).get("content", {}).get("text")
                for _, payload in events_resumed
            ]
            assert "reply-turn-2" in resumed_texts
            assert "reply-turn-1" not in resumed_texts

            bob_headers = {"X-Test-User": "bob", "ACP-Session-Id": http_session_id}
            assert (
                await client_b.post(
                    "/acp",
                    headers=bob_headers,
                    content=encode_json({"jsonrpc": "2.0", "id": 5, "method": "session/list", "params": {}}),
                )
            ).status_code == 404
            assert (
                await client_b.get("/acp", headers={**bob_headers, "Accept": "text/event-stream"})
            ).status_code == 404
            assert (await client_b.delete("/acp", headers=bob_headers)).status_code == 404

        after_a_shutdown = await client_b.post(
            "/acp",
            headers={**alice_headers, "ACP-Session-Id": http_session_id},
            content=encode_json({"jsonrpc": "2.0", "id": 6, "method": "session/list", "params": {}}),
        )
        assert after_a_shutdown.status_code == 200
        assert any(item["sessionId"] == acp_session_id for item in after_a_shutdown.json()["result"]["sessions"])
        assert mount_a._shared_closed is True


@pytest.mark.parametrize("invalidation_mode", ["delete", "ttl_expiry"])
async def test_acp_mount_shared_http_sessions_delete_and_ttl_expiry_reject_on_both_workers(
    invalidation_mode: str,
    tmp_path: Path,
) -> None:
    """DELETE or TTL expiry invalidates shared HTTP sessions across both worker instances with 404."""
    cache_url = f"file://{tmp_path}"
    ttl_seconds = 0.05 if invalidation_mode == "ttl_expiry" else 60.0
    shared_store = MemorySessionStore()
    shared_index = MemoryACPSessionIndex()
    provider = _CountingProvider()
    app_a, _ = _build_shared_acp_worker(
        cache_url=cache_url,
        session_store=shared_store,
        session_index=shared_index,
        provider=provider,
        http_session_ttl_seconds=ttl_seconds,
    )
    app_b, _ = _build_shared_acp_worker(
        cache_url=cache_url,
        session_store=shared_store,
        session_index=shared_index,
        provider=provider,
        http_session_ttl_seconds=ttl_seconds,
    )

    alice_headers = {"X-Test-User": "alice"}
    async with AsyncTestClient(app_a) as client_a, AsyncTestClient(app_b) as client_b:
        init_resp = await client_a.post(
            "/acp",
            headers=alice_headers,
            content=encode_json({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}}),
        )
        assert init_resp.status_code == 200
        http_session_id = init_resp.headers["acp-session-id"]
        session_headers = {**alice_headers, "ACP-Session-Id": http_session_id}

        warm_b = await client_b.post(
            "/acp",
            headers=session_headers,
            content=encode_json({"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {"cwd": "/repo"}}),
        )
        assert warm_b.status_code == 200

        if invalidation_mode == "delete":
            del_resp = await client_b.delete("/acp", headers=session_headers)
            assert del_resp.status_code == 204
        else:
            await asyncio.sleep(0.08)

        for client in (client_a, client_b):
            post_gone = await client.post(
                "/acp",
                headers=session_headers,
                content=encode_json({"jsonrpc": "2.0", "id": 3, "method": "session/list", "params": {}}),
            )
            assert post_gone.status_code == 404
            assert post_gone.json()["error"]["code"] == ACP_RESOURCE_NOT_FOUND

            sse_gone = await client.get("/acp", headers={**session_headers, "Accept": "text/event-stream"})
            assert sse_gone.status_code == 404

            del_gone = await client.delete("/acp", headers=session_headers)
            assert del_gone.status_code == 404


async def test_acp_mount_shared_http_session_refreshes_local_conn_state_across_workers(tmp_path: Path) -> None:
    """Worker A refreshes its cached local session state from the shared store after Worker B authenticates."""
    cache_url = f"sqlite:///{tmp_path / 'acp_auth.sqlite'}"
    shared_store = MemorySessionStore()
    shared_index = MemoryACPSessionIndex()
    provider = _CountingProvider()

    class _StaticAuthHandler:
        async def authenticate(
            self,
            method_id: str,
            params: Mapping[str, Any],
            context: AgentContext,
        ) -> CallerIdentity | None:
            _ = (method_id, params)
            return context.identity

    def _build_auth_worker() -> tuple[Vertebra, ACPMount]:
        service = ACPService(
            runtime=AgentRuntime(agent=Agent(name="auth-http-acp"), model_provider=provider),
            config=ACPConfig(
                path="/acp",
                agent_name="auth-http-acp",
                enable_http_transport=True,
                require_authentication=True,
                cache_url=cache_url,
                identity_source=CallableIdentitySource(resolver=_resolve_test_user),
            ),
            session_store=shared_store,
            session_index=shared_index,
            auth_handler=_StaticAuthHandler(),
        )
        mount = ACPMount(service)
        app = Vertebra()
        app.mount("/acp", mount, protocol="asgi")
        return app, mount

    app_a, mount_a = _build_auth_worker()
    app_b, mount_b = _build_auth_worker()
    alice_headers = {"X-Test-User": "alice"}

    async with AsyncTestClient(app_a) as client_a, AsyncTestClient(app_b) as client_b:
        init_resp = await client_a.post(
            "/acp",
            headers=alice_headers,
            content=encode_json(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": 1,
                        "clientInfo": {"name": "client-v1", "version": "1.0.0"},
                    },
                }
            ),
        )
        assert init_resp.status_code == 200
        http_session_id = init_resp.headers["acp-session-id"]
        session_headers = {**alice_headers, "ACP-Session-Id": http_session_id}

        local_conn_a = mount_a._http_sessions[http_session_id].connection
        mount_a.service._connection_states[local_conn_a].authenticated = False

        auth_resp = await client_b.post(
            "/acp",
            headers=session_headers,
            content=encode_json({"jsonrpc": "2.0", "id": 2, "method": "authenticate", "params": {"methodId": "test"}}),
        )
        assert auth_resp.status_code == 200
        assert auth_resp.json()["result"] == {"authenticated": True}
        assert http_session_id in mount_b._http_sessions

        reinit_b = await client_b.post(
            "/acp",
            headers=session_headers,
            content=encode_json(
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": 1,
                        "clientInfo": {"name": "client-v2", "version": "2.0.0"},
                        "clientCapabilities": {"terminal": True},
                    },
                }
            ),
        )
        assert reinit_b.status_code == 200

        new_resp = await client_a.post(
            "/acp",
            headers=session_headers,
            content=encode_json({"jsonrpc": "2.0", "id": 4, "method": "session/new", "params": {"cwd": "/repo"}}),
        )
        assert new_resp.status_code == 200
        assert "sessionId" in new_resp.json()["result"]
        refreshed_state = mount_a.service.get_connection_state(local_conn_a)
        assert refreshed_state is not None
        assert refreshed_state.authenticated is True
        assert refreshed_state.client_capabilities.terminal is True
        assert refreshed_state.client_info == ACPImplementationInfo(name="client-v2", version="2.0.0")


async def test_acp_mount_evicts_expired_local_http_sessions_before_capacity_503(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Expired local HTTP sessions are evicted on capacity pressure instead of wedging with HTTP 503."""
    monkeypatch.setattr(acp_routes_mod, "_MAX_HTTP_SESSIONS", 1)
    service = ACPService(
        runtime=AgentRuntime(agent=Agent(name="ttl-acp"), model_provider=_CountingProvider()),
        config=ACPConfig(enable_http_transport=True, http_session_ttl_seconds=1.0),
    )
    mount = ACPMount(service)
    app = Vertebra()
    app.mount("/acp", mount, protocol="asgi")

    async with AsyncTestClient(app) as client:
        init_1 = await client.post(
            "/acp",
            content=encode_json({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}}),
        )
        assert init_1.status_code == 200
        token_1 = init_1.headers["acp-session-id"]

        blocked = await client.post(
            "/acp",
            content=encode_json({"jsonrpc": "2.0", "id": 2, "method": "initialize", "params": {"protocolVersion": 1}}),
        )
        assert blocked.status_code == 503

        mount._http_sessions[token_1].last_accessed -= 10.0
        init_2 = await client.post(
            "/acp",
            content=encode_json({"jsonrpc": "2.0", "id": 3, "method": "initialize", "params": {"protocolVersion": 1}}),
        )
        assert init_2.status_code == 200
        assert token_1 not in mount._http_sessions
        assert init_2.headers["acp-session-id"] in mount._http_sessions


@pytest.mark.parametrize("accept_header", ["text/event-stream;q=0", "application/json, text/event-stream; q=0.0"])
async def test_acp_mount_rejects_sse_accept_with_zero_quality(accept_header: str) -> None:
    """ACPMount rejects GET SSE requests when text/event-stream has q=0."""
    service = ACPService(
        runtime=AgentRuntime(agent=Agent(name="q0-acp"), model_provider=_CountingProvider()),
        config=ACPConfig(enable_http_transport=True),
    )
    mount = ACPMount(service)
    app = Vertebra()
    app.mount("/acp", mount, protocol="asgi")

    async with AsyncTestClient(app) as client:
        resp = await client.get("/acp", headers={"Accept": accept_header, "ACP-Session-Id": "missing"})
        assert resp.status_code == 406


@pytest.mark.parametrize(
    ("raw_body", "expected_code", "expected_message"),
    [
        (b"", -32700, "Parse error"),
        (b"[{", -32700, "Parse error"),
        (b"[]", -32600, "JSON-RPC batch requests are not supported by ACP"),
        (b'"str"', -32600, "Invalid Request"),
        (b'{"jsonrpc":"1.0","id":1,"method":"initialize"}', -32600, "Invalid Request: jsonrpc must be '2.0'"),
        (b'{"jsonrpc":"2.0","id":1}', -32600, "Invalid Request: missing method"),
        (
            b'{"jsonrpc":"2.0","id":null,"method":"initialize"}',
            -32600,
            "Invalid Request: request id must be a string or integer",
        ),
        (
            b'{"jsonrpc":"2.0","id":true,"method":"initialize"}',
            -32600,
            "Invalid Request: request id must be a string or integer",
        ),
        (
            b'{"jsonrpc":"2.0","id":1,"method":"initialize","params":[]}',
            -32602,
            "Invalid params: expected JSON object",
        ),
    ],
)
def test_acp_mount_parse_http_post_request_preserves_error_contracts(
    raw_body: bytes,
    expected_code: int,
    expected_message: str,
) -> None:
    """ACPMount._parse_http_post_request preserves exact JSON-RPC error codes and messages."""
    parsed = ACPMount._parse_http_post_request(raw_body)
    assert isinstance(parsed, tuple)
    assert parsed == (400, 1 if expected_code == -32602 else None, expected_code, expected_message)
