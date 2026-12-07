"""Comprehensive integration and unit tests for A2A 1.0 protocol, SSE streaming, signing, and bridges."""

import socket
from collections.abc import AsyncGenerator, AsyncIterable
from typing import Any, cast

import anyio
import pytest
from a2a.utils import errors as a2a_errors

from tests.unit._wire import StubRequester
from vertebra._vertebra import HttpResponse
from vertebra.agent.a2a import (
    A2AConfig,
    A2AHttpHandler,
    A2AService,
    AgentCard,
    AgentCardSigner,
    AgentInterface,
    AgentSkill,
    Artifact,
    DataPart,
    FileContent,
    FilePart,
    Message,
    PushNotificationConfig,
    PushNotificationDispatcher,
    Task,
    TaskStatus,
    TaskStatusUpdateEvent,
    TextPart,
)
from vertebra.agent.a2a.models import AgentProvider
from vertebra.agent.a2a.sdk import A2ABindingsConfig, A2ACall, A2ARequestHandler, _validate_a2a_version_headers
from vertebra.agent.a2a.task_cache import CacheA2ATaskStore
from vertebra.agent.bridges import A2AAgentBridge, MCPToolBridge, mcp_service_to_a2a
from vertebra.agent.core.context import AgentContext, CallerIdentity, LoweredHeaders
from vertebra.agent.core.schema import tool
from vertebra.agent.core.sse_cache import CacheSseStreamBroker
from vertebra.agent.mcp import MCPConfig, MCPCore, ToolRegistry
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.cache import SyncCacheStore
from vertebra.telemetry.otel import TraceContext
from vertebra.typing import FrozenCamelizedStruct
from vertebra.utils.serializers import decode_json, encode_json_bytes


def test_a2a_1_0_models_camel_case_wire_roundtrip_and_card_validation() -> None:
    """Verify A2A 1.0 models serialize to camelCase and validate interface path bindings."""
    text_part = TextPart(text="Hello A2A")
    file_part = FilePart(file=FileContent(uri="file:///tmp/doc.txt", mime_type="text/plain"))
    data_part = DataPart(data={"temperature": 0.7})

    msg = Message(
        message_id="msg-101",
        role="user",
        parts=(text_part, file_part, data_part),
        context_id="ctx-42",
        metadata={"priority": "high"},
    )
    msg_bytes = encode_json_bytes(msg)
    msg_dict = decode_json(msg_bytes)

    assert msg_dict["messageId"] == "msg-101"
    assert msg_dict["contextId"] == "ctx-42"
    assert msg_dict["parts"][0]["kind"] == "text"
    assert msg_dict["parts"][1]["file"]["mimeType"] == "text/plain"
    assert msg_dict["parts"][2]["data"]["temperature"] == 0.7

    artifact = Artifact(
        artifact_id="art-202",
        parts=(text_part,),
        name="Summary",
        description="Summary artifact",
    )
    status = TaskStatus(state="working", message=msg)
    task = Task(task_id="task-303", status=status, artifacts=(artifact,), owner_id="tenant-a:user-1")
    task_dict = decode_json(encode_json_bytes(task))

    assert task_dict["taskId"] == "task-303"
    assert task_dict["status"]["state"] == "working"
    assert task_dict["artifacts"][0]["artifactId"] == "art-202"
    assert isinstance(msg, FrozenCamelizedStruct)
    assert isinstance(task, FrozenCamelizedStruct)
    assert isinstance(text_part, FrozenCamelizedStruct)
    assert "metadata" not in decode_json(encode_json_bytes(text_part))

    valid_card = _sample_card("/a2a")
    valid_card.validate_for_path("/a2a")
    valid_card.validate_for_path("a2a")

    proxy_card = AgentCard(
        name="proxy-agent",
        supported_interfaces=(
            AgentInterface(
                url="https://gateway.example.com/agents/v1/a2a",
                protocol_binding="JSONRPC",
                protocol_version="1.0",
            ),
        ),
    )
    proxy_card.validate_for_path("/a2a")

    invalid_binding_card = AgentCard(
        name="grpc-agent",
        supported_interfaces=(
            AgentInterface(
                url="http://localhost:8000/a2a",
                protocol_binding="GRPC",
                protocol_version="1.0",
            ),
        ),
    )
    with pytest.raises(ValueError, match="no supportedInterfaces with JSONRPC 1.0"):
        invalid_binding_card.validate_for_path("/a2a")

    mismatch_path_card = AgentCard(
        name="other-agent",
        supported_interfaces=(
            AgentInterface(
                url="http://localhost:8000/other-endpoint",
                protocol_binding="JSONRPC",
                protocol_version="1.0",
            ),
        ),
    )
    with pytest.raises(ValueError, match="no supportedInterfaces with JSONRPC 1.0"):
        mismatch_path_card.validate_for_path("/a2a")


def test_agent_card_jws_signing_and_tamper_rejection() -> None:
    """Verify RFC 7515 JWS HS256 signing and constant-time tamper rejection."""
    card = _sample_card()
    secret = "test-secret-signing-key-12345"

    signed_card = AgentCardSigner.sign(card, secret)
    assert len(signed_card.signatures) == 1
    sig = signed_card.signatures[0]
    assert sig.protected
    assert sig.signature

    assert AgentCardSigner.verify(signed_card, secret) is True
    assert AgentCardSigner.verify(signed_card, "wrong-secret-key") is False

    tampered_skill = AgentSkill(
        id="summarize",
        name="Tampered Summarizer",
        description="Tampered description",
    )
    tampered_card = AgentCard(
        name=signed_card.name,
        description=signed_card.description,
        version=signed_card.version,
        supported_interfaces=signed_card.supported_interfaces,
        capabilities=signed_card.capabilities,
        skills=(tampered_skill,),
        signatures=signed_card.signatures,
    )
    assert AgentCardSigner.verify(tampered_card, secret) is False


def test_agent_card_signature_bytes_are_stable() -> None:
    """Verify a fixed card and secret produce the recorded JWS header, payload, and signature bytes."""
    card = _sample_card()
    secret = "test-secret-signing-key-12345"

    assert AgentCardSigner.canonical_payload_bytes(card) == (
        b'{"capabilities":{},"description":"A2A test agent","name":"test-agent",'
        b'"skills":[{"description":"Summarizes text into bullet points",'
        b'"examples":["Summarize the latest quarterly report"],"id":"summarize","name":"Summarizer",'
        b'"tags":["nlp","text"]}],'
        b'"supportedInterfaces":[{"protocolBinding":"JSONRPC","protocolVersion":"1.0",'
        b'"url":"http://localhost:8000/a2a"}],"version":"1.0"}'
    )

    signature = AgentCardSigner.sign(card, secret).signatures[0]
    assert signature.protected == "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpPU0UifQ"
    assert signature.signature == "KojK80QH1-adE2u5VLEROtF5wb4LGEnYj-VRtKzx6fA"
    assert AgentCard(name="default-version").to_dict()["version"] == "1.0"


@pytest.mark.anyio
async def test_a2a_http_handler_agent_card_etag_304_and_rust_discovery() -> None:
    """Verify GET /.well-known/agent-card.json returns ETag, supports 304, and populates discovery cache."""
    card = _sample_card()
    service = A2AService(config=A2AConfig(agent_card=card))
    handler = A2AHttpHandler(service)

    status, headers, body = await handler.handle_request("GET", "/.well-known/agent-card.json", {}, b"")
    assert status == 200
    assert headers["A2A-Version"] == "1.0"
    assert headers["Content-Type"] == "application/json"
    assert "ETag" in headers
    etag = headers["ETag"]
    assert isinstance(body, bytes)
    assert decode_json(body)["name"] == "test-agent"

    status_304, _, body_304 = await handler.handle_request(
        "GET",
        "/.well-known/agent-card.json",
        {"if-none-match": etag},
        b"",
    )
    assert status_304 == 304
    assert body_304 == b""

    cleaned_etag = etag.strip('"')
    weak_etag = f"W/{cleaned_etag}"
    status_weak, _, _ = await handler.handle_request(
        "GET",
        "/.well-known/agent-card.json",
        {"if-none-match": weak_etag},
        b"",
    )
    assert status_weak == 304

    document = handler.discovery_document()
    assert document is not None
    assert document.path == "/.well-known/agent-card.json"
    assert document.body == card.to_json_bytes()
    assert document.etag == etag


@pytest.mark.anyio
async def test_a2a_agent_card_auto_interfaces_and_dynamic_request_url() -> None:
    """Verify AgentCard auto-populates JSONRPC 1.0 interface and resolves URL dynamically from request headers."""
    skill = AgentSkill(
        id="order-lookup",
        name="Order Lookup",
        description="Query order status.",
    )
    card = AgentCard(
        name="OrderSupportAgent",
        description="Resolves order status and shipment inquiries.",
        skills=(skill,),
    )
    assert card.supported_interfaces == ()
    assert card.has_explicit_interfaces() is False

    service = A2AService(A2AConfig(path="/a2a", agent_card=card))
    handler = A2AHttpHandler(service)

    status, headers, body = await handler.handle_request(
        "GET",
        "/.well-known/agent-card.json",
        {
            "Host": "agents.example.com",
            "X-Forwarded-Proto": "https",
        },
        b"",
    )
    assert status == 200
    assert "Vary" in headers
    assert isinstance(body, bytes)
    payload = decode_json(body)
    assert payload["name"] == "OrderSupportAgent"
    assert payload["supportedInterfaces"] == [
        {
            "url": "https://agents.example.com/a2a",
            "protocolBinding": "JSONRPC",
            "protocolVersion": "1.0",
        }
    ]

    status_fwd, _, body_fwd = await handler.handle_request(
        "GET",
        "/.well-known/agent-card.json",
        {"Forwarded": 'for=192.0.2.60;proto=https;host="mesh.internal.example:8443"'},
        b"",
    )
    assert status_fwd == 200
    assert isinstance(body_fwd, bytes)
    payload_fwd = decode_json(body_fwd)
    assert payload_fwd["supportedInterfaces"][0]["url"] == "https://mesh.internal.example:8443/a2a"

    assert handler.discovery_document() is None

    static_base_service = A2AService(
        A2AConfig(
            path="/a2a",
            base_url="https://static.agents.example.com",
            agent_card=card,
        )
    )
    static_base_handler = A2AHttpHandler(static_base_service)
    static_document = static_base_handler.discovery_document()
    assert static_document is not None
    assert decode_json(static_document.body)["supportedInterfaces"][0]["url"] == "https://static.agents.example.com/a2a"


@pytest.mark.anyio
async def test_a2a_message_send_get_list_and_owner_scoped_cancel() -> None:
    """Verify message/send, tasks/get, tasks/list, and owner isolation on cancellation."""
    card = _sample_card()
    service = A2AService(config=A2AConfig(agent_card=card))

    ctx_alice = AgentContext(identity=CallerIdentity(tenant_id="tenant-a", user_id="alice"))
    ctx_bob = AgentContext(identity=CallerIdentity(tenant_id="tenant-b", user_id="bob"))

    send_payload = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "1",
            "method": "message/send",
            "params": {
                "message": {
                    "messageId": "msg-alice-1",
                    "role": "user",
                    "parts": [{"kind": "text", "text": "Task for Alice"}],
                },
            },
        }
    )

    resp_bytes = await service.handle_payload(send_payload, context=ctx_alice)
    resp = decode_json(resp_bytes)
    assert "result" in resp
    task_id = resp["result"]["taskId"]
    assert resp["result"]["status"]["state"] == "completed"

    bob_get = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "2",
            "method": "tasks/get",
            "params": {"taskId": task_id},
        }
    )
    bob_get_resp = decode_json(await service.handle_payload(bob_get, context=ctx_bob))
    assert "error" in bob_get_resp
    assert bob_get_resp["error"]["code"] == -32001

    bob_cancel = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "3",
            "method": "tasks/cancel",
            "params": {"taskId": task_id},
        }
    )
    bob_cancel_resp = decode_json(await service.handle_payload(bob_cancel, context=ctx_bob))
    assert "error" in bob_cancel_resp
    assert bob_cancel_resp["error"]["code"] == -32001

    alice_get = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "4",
            "method": "tasks/get",
            "params": {"taskId": task_id},
        }
    )
    alice_get_resp = decode_json(await service.handle_payload(alice_get, context=ctx_alice))
    assert alice_get_resp["result"]["taskId"] == task_id

    alice_cancel = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "5",
            "method": "tasks/cancel",
            "params": {"taskId": task_id},
        }
    )
    alice_cancel_resp = decode_json(await service.handle_payload(alice_cancel, context=ctx_alice))
    assert "error" in alice_cancel_resp
    assert alice_cancel_resp["error"]["code"] == -32002

    unknown_cancel = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "6",
            "method": "tasks/cancel",
            "params": {"taskId": "nonexistent-task"},
        }
    )
    unknown_resp = decode_json(await service.handle_payload(unknown_cancel, context=ctx_alice))
    assert unknown_resp["error"]["code"] == -32001


@pytest.mark.anyio
async def test_a2a_message_stream_and_tasks_resubscribe_sse_replay() -> None:
    """Verify SSE streaming for message/stream and Last-Event-ID event replay via tasks/resubscribe."""
    card = _sample_card()

    async def _stepped_executor(
        msg: Message,
        context_id: str | None,
        task_id: str,
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        artifact = Artifact(
            artifact_id="art-stream-1",
            parts=(TextPart(text="Generated report"),),
            name="Report",
        )
        reply = Message(
            message_id="msg-final-1",
            role="agent",
            parts=(TextPart(text="Execution complete"),),
            task_id=task_id,
            context_id=context_id,
        )
        status = TaskStatus(state="completed", message=reply)
        return status, (artifact,)

    service = A2AService(config=A2AConfig(agent_card=card), executor=_stepped_executor)
    handler = A2AHttpHandler(service)
    ctx = AgentContext(identity=CallerIdentity(tenant_id="tenant-a", user_id="alice"))

    stream_req = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "s1",
            "method": "message/stream",
            "params": {
                "taskId": "task-stream-001",
                "message": {
                    "messageId": "msg-stream-in",
                    "role": "user",
                    "parts": [{"kind": "text", "text": "Run stepped task"}],
                },
            },
        }
    )

    status_code, headers, stream_body = await handler.handle_request(
        "POST",
        "/a2a",
        {"content-type": "application/json"},
        stream_req,
        context=ctx,
    )
    assert status_code == 200
    assert headers["Content-Type"] == "text/event-stream"
    assert isinstance(stream_body, AsyncIterable)

    events: list[dict[str, Any]] = []
    first_event_id: str = ""

    async for chunk in stream_body:
        lines = chunk.decode("utf-8").strip().splitlines()
        event_dict: dict[str, str] = {}
        for line in lines:
            if line.startswith("id: "):
                event_dict["id"] = line[4:]
            elif line.startswith("event: "):
                event_dict["event"] = line[7:]
            elif line.startswith("data: "):
                event_dict["data"] = line[6:]
        if "data" in event_dict:
            parsed_data = decode_json(event_dict["data"])
            events.append(parsed_data)
            if not first_event_id and "id" in event_dict:
                first_event_id = event_dict["id"]

    assert len(events) >= 3
    assert events[0]["status"]["state"] == "working"
    assert events[1]["artifact"]["artifactId"] == "art-stream-1"
    assert events[-1]["status"]["state"] == "completed"

    resubscribe_req = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "r1",
            "method": "tasks/resubscribe",
            "params": {
                "taskId": "task-stream-001",
                "lastEventId": first_event_id,
            },
        }
    )

    _, _, replay_body = await handler.handle_request(
        "POST",
        "/a2a",
        {"content-type": "application/json"},
        resubscribe_req,
        context=ctx,
    )
    assert isinstance(replay_body, AsyncIterable)

    replayed_events: list[dict[str, Any]] = []
    async for chunk in replay_body:
        for line in chunk.decode("utf-8").strip().splitlines():
            if line.startswith("data: "):
                replayed_events.append(decode_json(line[6:]))

    assert len(replayed_events) >= 2
    assert replayed_events[-1]["status"]["state"] == "completed"


@pytest.mark.anyio
async def test_a2a_push_notification_crud_delivery_and_ssrf_guard(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify push notification configuration CRUD and SSRF rejection."""
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, *_args, **_kwargs: [
            (
                socket.AF_INET,
                socket.SOCK_STREAM,
                6,
                "",
                ("169.254.169.254" if host == "169.254.169.254" else "93.184.216.34", port or 443),
            )
        ],
    )
    card = _sample_card()
    service = A2AService(config=A2AConfig(agent_card=card, allow_insecure_webhooks=False))
    ctx = AgentContext(identity=CallerIdentity(tenant_id="tenant-a", user_id="alice"))

    create_task_payload = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "1",
            "method": "message/send",
            "params": {
                "taskId": "task-push-01",
                "message": {
                    "messageId": "m1",
                    "role": "user",
                    "parts": [{"kind": "text", "text": "start"}],
                },
            },
        }
    )
    await service.handle_payload(create_task_payload, context=ctx)

    ssrf_payload = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "2",
            "method": "tasks/pushNotificationConfig/set",
            "params": {
                "taskId": "task-push-01",
                "config": {"url": "http://169.254.169.254/latest/meta-data/"},
            },
        }
    )
    ssrf_resp = decode_json(await service.handle_payload(ssrf_payload, context=ctx))
    assert "error" in ssrf_resp
    assert ssrf_resp["error"]["code"] == -32602

    valid_payload = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "3",
            "method": "tasks/pushNotificationConfig/set",
            "params": {
                "taskId": "task-push-01",
                "config": {
                    "url": "https://webhook.example.com/a2a-notify",
                    "token": "secret-bearer-token",
                },
            },
        }
    )
    valid_resp = decode_json(await service.handle_payload(valid_payload, context=ctx))
    assert valid_resp["result"]["status"] == "configured"

    get_payload = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "4",
            "method": "tasks/pushNotificationConfig/get",
            "params": {"taskId": "task-push-01"},
        }
    )
    get_resp = decode_json(await service.handle_payload(get_payload, context=ctx))
    assert get_resp["result"]["url"] == "https://webhook.example.com/a2a-notify"
    assert get_resp["result"]["token"] == "secret-bearer-token"

    list_payload = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "5",
            "method": "tasks/pushNotificationConfig/list",
            "params": {"taskId": "task-push-01"},
        }
    )
    list_resp = decode_json(await service.handle_payload(list_payload, context=ctx))
    assert len(list_resp["result"]["configs"]) == 1

    delete_payload = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "6",
            "method": "tasks/pushNotificationConfig/delete",
            "params": {"taskId": "task-push-01"},
        }
    )
    del_resp = decode_json(await service.handle_payload(delete_payload, context=ctx))
    assert del_resp["result"]["deleted"] is True


@pytest.mark.anyio
async def test_bidirectional_mcp_and_a2a_bridges_preserve_trace_context() -> None:
    """Verify MCP -> A2AAgentBridge -> MCPToolBridge -> MCP preserves unified trace context."""
    mcp_service = MCPCore(config=MCPConfig(server_name="native-mcp"))

    @tool(name="echo_uppercase", description="Converts input text to uppercase")
    def echo_uppercase(prompt: str) -> str:
        return prompt.upper()

    mcp_service.registry.register_tool(echo_uppercase)

    a2a_service = A2AAgentBridge.from_mcp_service(
        mcp_service,
        base_url="http://localhost:8000",
        path="/a2a",
        name="bridged-agent",
    )
    assert a2a_service.config.agent_card is not None
    assert len(a2a_service.config.agent_card.skills) >= 1

    helper_a2a = mcp_service_to_a2a(mcp_service, base_url="http://localhost:8000", path="/a2a")
    assert helper_a2a.config.agent_card is not None

    bridged_tools = MCPToolBridge.from_a2a_service(a2a_service, prefix="remote")
    assert len(bridged_tools) == 1
    target_tool = bridged_tools[0]
    assert target_tool.name == "remote_echo_uppercase"

    root_trace = TraceContext.generate()
    TraceContext.set_current(root_trace)

    res = await target_tool.invoke({"prompt": "vertebra rocks"})
    assert res is not None
    assert res.get("status", {}).get("state") == "completed"

    spans = mcp_service.telemetry.span_exporter.get_spans()
    assert len(spans) > 0
    for span in spans:
        assert span.trace_id == root_trace.trace_id


@pytest.mark.anyio
async def test_a2a_skill_card_projects_from_toolspec_exposure() -> None:
    """A2AHttpHandler and AgentPlugin project AgentCard skills strictly from ToolSpec entries with 'a2a' in exposure."""
    registry = ToolRegistry()

    @tool(
        name="a2a_visible_tool",
        title="Visible A2A Skill",
        description="Projected into A2A agent card",
        exposure=frozenset({"mcp", "a2a"}),
    )
    def a2a_visible_tool(query: str) -> str:
        return query

    @tool(
        name="mcp_private_tool",
        description="Excluded from A2A agent card",
        exposure=frozenset({"mcp"}),
    )
    def mcp_private_tool(query: str) -> str:
        return query

    registry.register_tool(a2a_visible_tool)
    registry.register_tool(mcp_private_tool)

    card = _sample_card()
    service = A2AService(config=A2AConfig(agent_card=card))
    handler = A2AHttpHandler(service, registry=registry)

    status, _, body = await handler.handle_request("GET", "/.well-known/agent-card.json", {}, b"")
    assert status == 200
    assert isinstance(body, bytes)
    card_doc = decode_json(body)
    skill_ids = [s["id"] for s in card_doc["skills"]]
    assert "a2a_visible_tool" in skill_ids
    assert "mcp_private_tool" not in skill_ids

    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=MCPConfig(server_name="dual-agent"),
            a2a=A2AConfig(agent_card=AgentCard(name="DualAgent", description="Dual protocol")),
        )
    )
    assert isinstance(plugin.mcp_service, MCPCore)
    assert type(plugin.mcp_service) is MCPCore
    assert isinstance(plugin.mcp_registry, ToolRegistry)
    assert type(plugin.mcp_registry) is ToolRegistry
    plugin.mcp_registry.register_tool(a2a_visible_tool)
    plugin.mcp_registry.register_tool(mcp_private_tool)
    assert plugin.a2a_service is not None
    resolved_plugin_card = plugin.a2a_service.resolve_agent_card()
    assert resolved_plugin_card is not None
    plugin_skill_ids = [s.id for s in resolved_plugin_card.skills]
    assert "a2a_visible_tool" in plugin_skill_ids
    assert "mcp_private_tool" not in plugin_skill_ids


@pytest.mark.anyio
@pytest.mark.parametrize("stream_method", ["message/stream", "tasks/resubscribe"])
@pytest.mark.parametrize("abort_mode", ["aclose", "exception"])
async def test_a2a_stream_cleanup_releases_broker_subscriptions_on_abort(
    stream_method: str,
    abort_mode: str,
) -> None:
    """Verify interrupted stream_message and stream_resubscribe release broker state in finally."""
    card = _sample_card()
    released_gate = anyio.Event()

    async def _slow_executor(
        msg: Message,
        context_id: str | None,
        task_id: str,
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        await released_gate.wait()
        reply = Message(
            message_id="msg-late",
            role="agent",
            parts=(TextPart(text="done"),),
            task_id=task_id,
            context_id=context_id,
        )
        return TaskStatus(state="completed", message=reply), ()

    service = A2AService(config=A2AConfig(agent_card=card), executor=_slow_executor)
    ctx = AgentContext(identity=CallerIdentity(tenant_id="tenant-a", user_id="alice"))
    task_id = f"task-abort-{stream_method.replace('/', '-')}-{abort_mode}"

    if stream_method == "message/stream":
        stream_iter = service.stream_message(
            {
                "taskId": task_id,
                "message": {
                    "messageId": "m-abort",
                    "role": "user",
                    "parts": [{"kind": "text", "text": "abort mid-stream"}],
                },
            },
            context=ctx,
        )
    else:
        working_task = Task(
            task_id=task_id,
            status=TaskStatus(state="working"),
            owner_id="tenant-a:alice",
        )
        service.task_store.save(working_task, "tenant-a:alice")
        first_published = service._publish_event(
            task_id,
            TaskStatusUpdateEvent(task_id=task_id, status=working_task.status, final=False),
        )
        service._publish_event(
            task_id,
            TaskStatusUpdateEvent(task_id=task_id, status=working_task.status, final=False),
        )
        stream_iter = service.stream_resubscribe(
            {"taskId": task_id, "lastEventId": first_published.id},
            context=ctx,
        )

    async_gen = cast("AsyncGenerator[Any, None]", stream_iter.__aiter__())
    try:
        first_frame = await async_gen.__anext__()
        assert first_frame.event == "status"
        assert task_id in service.stream_broker.active_stream_ids()

        if abort_mode == "aclose":
            await async_gen.aclose()
        else:
            with pytest.raises(RuntimeError, match="consumer boom"):
                try:
                    raise RuntimeError("consumer boom")
                finally:
                    await async_gen.aclose()
    finally:
        released_gate.set()

    assert task_id not in service.stream_broker.active_stream_ids()
    assert service.stream_broker.active_stream_ids() == ()


@pytest.mark.parametrize(
    ("webhook_url", "resolved_ips"),
    [
        ("https://rebind.example.com/hook", ["127.0.0.1"]),
        ("https://rebind.example.com/hook", ["169.254.169.254"]),
        ("https://rebind.example.com/hook", ["10.0.0.5"]),
        ("https://rebind.example.com/hook", ["::1"]),
        ("https://rebind.example.com/hook", ["93.184.216.34", "10.0.0.5"]),
    ],
    ids=["loopback-v4", "metadata-link-local", "rfc1918", "loopback-v6", "mixed-public-private"],
)
def test_a2a_push_dispatcher_rejects_internal_and_mixed_dns_records(
    monkeypatch: pytest.MonkeyPatch,
    webhook_url: str,
    resolved_ips: list[str],
) -> None:
    """Verify validate_webhook_url resolves DNS and rejects any internal or mixed address."""
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, *_args, **_kwargs: [
            (
                socket.AF_INET6 if ":" in ip else socket.AF_INET,
                socket.SOCK_STREAM,
                6,
                "",
                (ip, port or 443),
            )
            for ip in resolved_ips
        ],
    )
    dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=False)
    with pytest.raises(ValueError):
        dispatcher.validate_webhook_url(webhook_url)


@pytest.mark.anyio
async def test_a2a_push_dispatcher_sends_to_validated_url_and_blocks_dns_rebinding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify dispatch posts to the validated hostname URL and, with no DNS cache, rejects a swap to a private IP."""
    current_ips = ["93.184.216.34"]
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, *_args, **_kwargs: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, port or 443)) for ip in current_ips
        ],
    )
    webhook = StubRequester(lambda *_: HttpResponse(202, content=b'{"ok": true}'))
    dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=webhook, dns_ttl_seconds=0)
    dispatcher.set_config(
        "task-pin-1",
        PushNotificationConfig(url="https://webhook.example.com/hooks/a2a", token="test-token-placeholder"),
        "tenant-a:alice",
    )

    event = TaskStatusUpdateEvent(
        task_id="task-pin-1",
        status=TaskStatus(state="completed"),
        final=True,
    )
    await dispatcher.dispatch("task-pin-1", event)

    assert len(webhook.calls) == 1
    method, url, headers, _ = webhook.calls[0]
    assert (method, url) == ("POST", "https://webhook.example.com/hooks/a2a")
    assert dict(headers)["Authorization"] == "Bearer test-token-placeholder"
    assert "Host" not in dict(headers)

    current_ips[:] = ["169.254.169.254"]
    with pytest.raises(ValueError, match="disallowed IP"):
        await dispatcher.dispatch("task-pin-1", event)
    assert len(webhook.calls) == 1


def _sample_card(route_path: str = "/a2a") -> AgentCard:
    interface = AgentInterface(
        url=f"http://localhost:8000{route_path}",
        protocol_binding="JSONRPC",
        protocol_version="1.0",
    )
    skill = AgentSkill(
        id="summarize",
        name="Summarizer",
        description="Summarizes text into bullet points",
        tags=("nlp", "text"),
        examples=("Summarize the latest quarterly report",),
    )
    return AgentCard(
        name="test-agent",
        description="A2A test agent",
        version="1.0",
        supported_interfaces=(interface,),
        skills=(skill,),
    )


@pytest.mark.parametrize("bad_url", ["sqlite:///local.db", "postgresql://user:pass@localhost/db", "not-a-url"])
def test_a2a_config_rejects_invalid_and_sql_cache_urls(bad_url: str) -> None:
    """Verify A2AConfig raises ValueError for unsupported or SQL cache URL schemes."""
    with pytest.raises(ValueError, match="Unsupported cache URL scheme"):
        A2AConfig(cache_url=bad_url)


@pytest.mark.anyio
async def test_a2a_distributed_cache_stores_cross_worker_resubscribe_and_close() -> None:
    """Verify CacheA2ATaskStore, cache-backed PushNotificationDispatcher, and CacheSseStreamBroker across workers."""
    shared_sync = SyncCacheStore("memory://")
    card = _sample_card("/a2a")

    worker1 = A2AService(
        config=A2AConfig(agent_card=card, allow_insecure_webhooks=True),
        task_store=CacheA2ATaskStore(shared_sync),
        push_dispatcher=PushNotificationDispatcher(allow_insecure_webhooks=True, store=shared_sync),
        stream_broker=CacheSseStreamBroker(shared_sync),
    )
    worker2 = A2AService(
        config=A2AConfig(agent_card=card, allow_insecure_webhooks=True),
        task_store=CacheA2ATaskStore(shared_sync),
        push_dispatcher=PushNotificationDispatcher(allow_insecure_webhooks=True, store=shared_sync),
        stream_broker=CacheSseStreamBroker(shared_sync),
    )

    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    bob = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="t2"))

    send_resp = await worker1.handle_payload(
        encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "message/send",
                "params": {
                    "taskId": "task-dist-001",
                    "message": {
                        "messageId": "m-dist-1",
                        "role": "user",
                        "parts": [{"kind": "text", "text": "hello cross worker"}],
                    },
                },
            }
        ),
        context=alice,
    )
    send_data = decode_json(send_resp)
    assert send_data["result"]["taskId"] == "task-dist-001"
    assert send_data["result"]["status"]["state"] == "completed"

    push_set_resp = await worker1.handle_payload(
        encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tasks/pushNotificationConfig/set",
                "params": {
                    "taskId": "task-dist-001",
                    "config": {"url": "http://127.0.0.1:9999/webhook", "token": "test-token-placeholder"},
                },
            }
        ),
        context=alice,
    )
    assert decode_json(push_set_resp)["result"]["status"] == "configured"

    get_w2 = decode_json(
        await worker2.handle_payload(
            encode_json_bytes(
                {"jsonrpc": "2.0", "id": 3, "method": "tasks/get", "params": {"taskId": "task-dist-001"}}
            ),
            context=alice,
        )
    )
    assert get_w2["result"]["taskId"] == "task-dist-001"
    assert get_w2["result"]["status"]["state"] == "completed"

    push_get_w2 = decode_json(
        await worker2.handle_payload(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tasks/pushNotificationConfig/get",
                    "params": {"taskId": "task-dist-001"},
                }
            ),
            context=alice,
        )
    )
    assert push_get_w2["result"]["url"] == "http://127.0.0.1:9999/webhook"

    tenant_reject = decode_json(
        await worker2.handle_payload(
            encode_json_bytes(
                {"jsonrpc": "2.0", "id": 5, "method": "tasks/get", "params": {"taskId": "task-dist-001"}}
            ),
            context=bob,
        )
    )
    assert tenant_reject["error"]["code"] == -32001

    replayed: list[dict[str, Any]] = []
    async for frame in worker2.stream_resubscribe(
        {"taskId": "task-dist-001", "lastEventId": "evt-1"},
        context=alice,
    ):
        replayed.append(decode_json(frame.data))
    assert len(replayed) == 1
    assert replayed[0]["status"]["state"] == "completed"

    worker1.task_store.save(
        Task(
            task_id="task-dist-001",
            status=TaskStatus(state="working"),
            owner_id="t1:alice",
        ),
        "t1:alice",
    )
    assert worker2.task_store.get("task-dist-001", "t1:alice").status.state == "completed"

    stream_init = decode_json(
        await worker1.handle_payload(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 6,
                    "method": "message/stream",
                    "params": {
                        "taskId": "task-dist-002",
                        "message": {
                            "messageId": "m-dist-2",
                            "role": "user",
                            "parts": [{"kind": "text", "text": "cancel me"}],
                        },
                    },
                }
            ),
            context=alice,
        )
    )
    assert stream_init["result"]["status"]["state"] == "working"

    cancel_w2 = decode_json(
        await worker2.handle_payload(
            encode_json_bytes(
                {"jsonrpc": "2.0", "id": 7, "method": "tasks/cancel", "params": {"taskId": "task-dist-002"}}
            ),
            context=alice,
        )
    )
    assert cancel_w2["result"]["status"]["state"] == "canceled"

    auto_a2a = A2AService(config=A2AConfig(agent_card=card, cache_url="memory://"))
    assert isinstance(auto_a2a.task_store, CacheA2ATaskStore)
    assert isinstance(auto_a2a.stream_broker, CacheSseStreamBroker)
    await auto_a2a.aclose()
    assert auto_a2a._owned_sync_cache is None

    worker1.close()
    worker2.close()
    shared_sync.close()


@pytest.mark.anyio
async def test_handle_decoded_matches_handle_payload() -> None:
    """Answer an already decoded 0.3 request or batch with the bytes the raw body path returns."""
    service = A2AService()
    owner = AgentContext(identity=CallerIdentity(tenant_id="t", user_id="alice"))
    sent = await service.handle_message_send(
        {"message": {"messageId": "m-1", "role": "user", "parts": [{"kind": "text", "text": "hi"}]}}, owner
    )
    single = {"jsonrpc": "2.0", "id": 1, "method": "tasks/get", "params": {"taskId": sent["taskId"]}}
    batch = [single, {"jsonrpc": "2.0", "id": 2, "method": "tasks/get", "params": {"taskId": "missing"}}]
    for request in (single, batch):
        raw = await service.handle_payload(encode_json_bytes(request), owner)
        assert await service.handle_decoded(request, owner) == raw
    await service.aclose()


class _CountingCache(SyncCacheStore):
    """In-memory cache that counts writes to owner index keys."""

    def __init__(self) -> None:
        super().__init__("memory://")
        self.owner_writes = 0

    def set(self, key: str, value: Any, *args: Any, **kwargs: Any) -> Any:
        if ":owner:" in key:
            self.owner_writes += 1
        return super().set(key, value, *args, **kwargs)


def test_cache_task_store_owner_index_is_bounded_and_written_once() -> None:
    """Write the owner index once per new task and keep at most max_tasks ids in it."""
    cache = _CountingCache()
    store = CacheA2ATaskStore(store=cache, max_tasks=3)
    for index in range(5):
        task = Task(task_id=f"task-{index}", status=TaskStatus(state="working"))
        store.save(task, "alice")
        store.save(task, "alice")
    assert cache.owner_writes == 5
    assert [task.task_id for task in store.owned_tasks("alice")] == ["task-2", "task-3", "task-4"]
    assert not store.blocking_io
    store.close()
    cache.close()


@pytest.mark.anyio
async def test_blocking_task_store_runs_off_the_event_loop() -> None:
    """Call a store that does network I/O from a worker thread inside async handlers."""
    import threading

    from vertebra.agent.a2a.tasks import A2ATaskStore

    reads: list[int] = []

    class NetworkStore(A2ATaskStore):
        blocking_io = True

        def get(self, task_id: str, owner_id: str) -> Task:
            reads.append(threading.get_ident())
            return super().get(task_id, owner_id)

    service = A2AService(task_store=NetworkStore())
    owner = AgentContext(identity=CallerIdentity(tenant_id="t", user_id="alice"))
    sent = await service.handle_message_send(
        {"message": {"messageId": "m-1", "role": "user", "parts": [{"kind": "text", "text": "hi"}]}}, owner
    )
    reads.clear()
    assert (await service.handle_tasks_get({"taskId": sent["taskId"]}, owner))["taskId"] == sent["taskId"]
    assert reads and threading.get_ident() not in reads
    await service.aclose()


class _CountingSigner:
    """Card signer that counts how often the card is built and signed."""

    def __init__(self) -> None:
        self.calls = 0

    def __call__(self, card: Any) -> Any:
        self.calls += 1
        return card


def _signed_card_handler(registry: ToolRegistry | None = None) -> tuple[A2AHttpHandler, _CountingSigner]:
    from vertebra.agent.a2a.sdk import A2ABindingsConfig

    signer = _CountingSigner()
    service = A2AService(A2AConfig(agent_card=_sample_card(), base_url="https://agent.test"), tool_registry=registry)
    return A2AHttpHandler(service, registry=registry, bindings=A2ABindingsConfig(card_signer=signer)), signer


@pytest.mark.anyio
async def test_card_is_built_once_per_origin() -> None:
    """Build and sign the public card once for repeated GETs from one origin."""
    handler, signer = _signed_card_handler()
    bodies = {(await handler.handle_request("GET", "/.well-known/agent-card.json", {}, b""))[2] for _ in range(100)}
    assert len(bodies) == 1
    assert signer.calls == 1


@pytest.mark.anyio
async def test_matching_if_none_match_skips_the_build() -> None:
    """Answer a matching conditional GET with 304 from the memo."""
    handler, signer = _signed_card_handler()
    status, response_headers, _ = await handler.handle_request("GET", "/.well-known/agent-card.json", {}, b"")
    assert status == 200
    status, revalidated, body = await handler.handle_request(
        "GET", "/.well-known/agent-card.json", {"If-None-Match": f"W/{response_headers['ETag']}"}, b""
    )
    assert (status, body) == (304, b"")
    assert revalidated["ETag"] == response_headers["ETag"]
    assert signer.calls == 1


@pytest.mark.anyio
async def test_registry_change_refreshes_the_card() -> None:
    """Rebuild the card with a new body and ETag after an A2A tool is registered."""
    registry = ToolRegistry()
    handler, _ = _signed_card_handler(registry)
    _, first_headers, first = await handler.handle_request("GET", "/.well-known/agent-card.json", {}, b"")

    @tool(name="late_skill", description="Registered after the first GET", exposure=frozenset({"a2a"}))
    def late_skill(query: str) -> str:
        return query

    registry.register_tool(late_skill)
    _, second_headers, second = await handler.handle_request("GET", "/.well-known/agent-card.json", {}, b"")
    assert isinstance(first, bytes) and isinstance(second, bytes)
    assert second != first and second_headers["ETag"] != first_headers["ETag"]
    assert "late_skill" in [skill["id"] for skill in decode_json(second)["skills"]]


@pytest.mark.anyio
async def test_card_memo_is_bounded_by_origin(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep at most 64 origins, dropping the least recently used one."""
    service = A2AService(A2AConfig(agent_card=_sample_card()))
    handler = A2AHttpHandler(service)
    builds: list[object] = []
    resolve = service.resolve_agent_card

    def counting(*args: Any, **kwargs: Any) -> Any:
        builds.append(kwargs.get("headers"))
        return resolve(*args, **kwargs)

    monkeypatch.setattr(service, "resolve_agent_card", counting)
    for index in range(70):
        await handler.handle_request("GET", "/.well-known/agent-card.json", {"Host": f"h{index}.test"}, b"")
    assert len(builds) == 70
    await handler.handle_request("GET", "/.well-known/agent-card.json", {"Host": "h69.test"}, b"")
    assert len(builds) == 70
    await handler.handle_request("GET", "/.well-known/agent-card.json", {"Host": "h0.test"}, b"")
    assert len(builds) == 71


@pytest.mark.parametrize("bad_url", ["javascript:alert(1)", "ftp://example.com/a2a", "file:///etc/passwd", "http://"])
def test_a2a_card_and_provider_reject_non_http_urls(bad_url: str) -> None:
    """AgentInterface, AgentProvider, and AgentCard base_url reject non-http(s) URL schemes."""
    with pytest.raises(ValueError):
        AgentInterface(url=bad_url, protocol_binding="JSONRPC")
    with pytest.raises(ValueError):
        AgentProvider(organization="Org", url=bad_url)
    with pytest.raises(ValueError):
        AgentCard(name="agent").resolve_for_request(base_url=bad_url)


def test_a2a_version_header_validation_checks_all_values_and_truncates() -> None:
    """Duplicate or comma-separated invalid A2A-Version values fail with reflected value capped at 64 chars."""
    long_ver = "9" * 120
    with pytest.raises(a2a_errors.VersionNotSupportedError) as exc_info:
        _validate_a2a_version_headers({"A2A-Version": f"1.0, {long_ver}"})
    assert "9" * 64 in str(exc_info.value)
    assert "9" * 65 not in str(exc_info.value)

    dup = LoweredHeaders.from_pairs([("A2A-Version", "1.0"), ("A2A-Version", "2.0")])
    with pytest.raises(a2a_errors.VersionNotSupportedError):
        _validate_a2a_version_headers(dup)


def test_a2a_resolve_agent_card_and_bridge_deduplicate_skills_by_id() -> None:
    """Duplicate skill IDs on AgentCard and A2AAgentBridge.from_mcp_service collapse keeping first-seen order."""
    card = AgentCard(
        name="dup",
        skills=(
            AgentSkill(id="search", name="First"),
            AgentSkill(id="search", name="Duplicate"),
            AgentSkill(id="summarize", name="Summarize"),
        ),
    )
    service = A2AService(config=A2AConfig(agent_card=card))
    resolved = service.resolve_agent_card()
    assert resolved is not None
    assert [(s.id, s.name) for s in resolved.skills] == [("search", "First"), ("summarize", "Summarize")]

    mcp_core = MCPCore()

    @tool(name="lookup", description="Lookup item")
    def lookup_tool(q: str) -> str:
        return q

    mcp_core.registry.register_tool(lookup_tool)
    fake_controller = type("Ctrl", (), {"to_agent_skill": lambda self: AgentSkill(id="lookup", name="SkillLookup")})()
    mcp_core.registry.skill_controllers["lookup"] = fake_controller
    bridged = A2AAgentBridge.from_mcp_service(mcp_core)
    assert bridged.config.agent_card is not None
    assert [(s.id, s.name) for s in bridged.config.agent_card.skills] == [("lookup", "SkillLookup")]


@pytest.mark.anyio
async def test_a2a_extended_card_rejects_conflicting_path_and_param_tenant() -> None:
    """GetExtendedAgentCard rejects conflicting URL path tenant and params.tenant with InvalidParamsError."""
    card = AgentCard(name="tenant-agent")
    service = A2AService(config=A2AConfig(agent_card=card, extended_card=card))
    handler = A2ARequestHandler(service, options=A2ABindingsConfig())
    caller = AgentContext(CallerIdentity(user_id="alice", tenant_id="tenant-a"))
    call = A2ACall(headers={"A2A-Version": "1.0"}, transport="JSONRPC", context=caller, tenant="tenant-a")
    with pytest.raises(a2a_errors.InvalidParamsError, match="Conflicting tenant selectors"):
        await handler.extended_card(call, field_tenant="tenant-b")
