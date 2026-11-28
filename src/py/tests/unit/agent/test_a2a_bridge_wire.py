"""Exercise outbound A2A skills against official generated wire types."""

from typing import Any

import httpx
import pytest
from a2a.types import a2a_pb2 as proto
from google.protobuf.json_format import MessageToDict, ParseDict

from vertebra.agent.a2a.models import AgentCard, AgentInterface, AgentSkill, DataPart, Message
from vertebra.agent.bridges.a2a import A2AAgentBridge
from vertebra.agent.bridges.mcp import a2a_card_to_mcp_tools
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.agent.mcp.service import MCPCore
from vertebra.telemetry.otel import TraceContext
from vertebra.utils.serializers import decode_json


@pytest.mark.anyio
async def test_inbound_bridge_dispatch_obeys_a2a_exposure() -> None:
    """Apply the advertised A2A allowlist to named and default execution."""
    calls: list[str] = []

    async def mcp_only() -> str:
        calls.append("mcp")
        return "private"

    async def a2a_only() -> str:
        calls.append("a2a")
        return "public"

    registry = ToolRegistry()
    registry.register_tool(Tool(mcp_only, name="a_mcp", exposure=("mcp",)))
    registry.register_tool(Tool(a2a_only, name="z_a2a", exposure=("a2a",)))
    service = A2AAgentBridge.from_mcp_service(MCPCore(registry=registry))
    try:
        denied = await service.send_message(
            Message(message_id="deny", role="user", parts=(DataPart(data={"tool": "a_mcp"}),))
        )
        fallback = await service.send_message(Message(message_id="use", role="user", parts=(DataPart(data={}),)))
        assert denied.status.state == "failed"
        assert fallback.status.state == "completed" and fallback.artifacts
        assert calls == ["a2a"]
    finally:
        await service.aclose()


@pytest.mark.anyio
@pytest.mark.parametrize("variant", ["task", "message"])
async def test_remote_a2a_bridge_uses_generated_protobuf_message(variant: str) -> None:
    """Configured discovery, trace, and message parts reach an unmodified ProtoJSON parser."""
    endpoint = "https://other-agent.example/rpc/custom"
    card = AgentCard(
        name="Inventory",
        skills=(AgentSkill(id="stock", name="Check stock"),),
        supported_interfaces=(
            AgentInterface(url="https://other-agent.example/rest", protocol_binding="HTTP+JSON"),
            AgentInterface(url=endpoint, tenant="inventory"),
        ),
    )
    trace = TraceContext.generate()
    task = proto.Task(id="task-1", context_id="ctx-1", status=proto.TaskStatus(state=proto.TASK_STATE_COMPLETED))
    message = proto.Message(role=proto.ROLE_AGENT, message_id="reply", parts=[proto.Part(text="In stock")])
    wire = MessageToDict(proto.SendMessageResponse(**{variant: task if variant == "task" else message}))

    def handle(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == endpoint
        assert request.headers["a2a-version"] == "1.0"
        assert request.headers["traceparent"] == trace.format()
        body = decode_json(request.content)
        assert body["jsonrpc"] == "2.0"
        assert body["method"] == "SendMessage"
        request_proto = ParseDict(body["params"], proto.SendMessageRequest())
        assert request_proto.tenant == "inventory"
        assert request_proto.message.role == proto.ROLE_USER
        assert request_proto.message.context_id == "ctx-1"
        assert request_proto.message.message_id
        assert request_proto.message.metadata["skill_id"] == "stock"
        assert [part.WhichOneof("content") for part in request_proto.message.parts] == ["text", "data"]
        assert request_proto.message.parts[0].text == "Check stock"
        assert MessageToDict(request_proto.message.parts[1])["data"] == {"quantity": 2}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": wire})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        (tool,) = a2a_card_to_mcp_tools(card, client=client, prefix="remote")
        assert tool.name == "remote_stock"
        result = await tool.invoke(
            {"prompt": "Check stock", "context_id": "ctx-1", "data": {"quantity": 2}},
            context=AgentContext(trace_context=trace),
        )

    assert result == wire[variant]


@pytest.mark.anyio
async def test_remote_a2a_bridge_preserves_explicit_legacy_callback() -> None:
    """The compatibility dialect retains the existing slash method and flattened response."""
    card = AgentCard(name="Inventory", skills=(AgentSkill(id="stock", name="Check stock"),))
    result = {"status": {"state": "completed"}}

    async def transport(request: dict[str, Any], headers: dict[str, str]) -> dict[str, Any]:
        assert "A2A-Version" not in headers
        assert request["method"] == "message/send"
        assert request["params"]["contextId"] == "legacy-ctx"
        assert request["params"]["message"]["role"] == "user"
        assert request["params"]["message"]["parts"] == [{"kind": "text", "text": "Hello"}]
        return {"result": result}

    (tool,) = a2a_card_to_mcp_tools(card, transport, dialect="legacy")
    assert await tool.invoke({"prompt": "Hello", "context_id": "legacy-ctx"}) == result


@pytest.mark.anyio
async def test_remote_a2a_bridge_validates_identifier_before_unwrapping() -> None:
    """A response for a different operation cannot be consumed by this MCP tool."""
    card = AgentCard(name="Inventory", skills=(AgentSkill(id="stock", name="Check stock"),))

    async def transport(request: dict[str, Any], headers: dict[str, str]) -> dict[str, Any]:
        assert request["method"] == "SendMessage"
        assert headers["A2A-Version"] == "1.0"
        return {"jsonrpc": "2.0", "id": "other-call", "result": {"task": {"id": "other-task"}}}

    (tool,) = a2a_card_to_mcp_tools(card, transport)
    with pytest.raises(ValueError, match="Invalid A2A JSON-RPC response"):
        await tool.invoke({"prompt": "Hello"})
