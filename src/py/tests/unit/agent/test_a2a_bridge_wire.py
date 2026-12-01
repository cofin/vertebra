"""Exercise outbound A2A skills against official generated wire types."""

import sys
from typing import Any

import pytest
from a2a.types import a2a_pb2 as proto
from google.protobuf.json_format import MessageToDict, ParseDict

from tests.unit._wire import StubRequester, WireRequest, WireResponse, WireServer
from vertebra.agent.a2a.models import AgentCard, AgentInterface, AgentSkill, DataPart, Message
from vertebra.agent.bridges.a2a import A2AAgentBridge
from vertebra.agent.bridges.mcp import MCPToolBridge, a2a_card_to_mcp_tools
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.agent.mcp.service import MCPCore
from vertebra.telemetry.otel import TraceContext
from vertebra.utils.http_client import AsyncHttpClient, HttpResponse
from vertebra.utils.serializers import decode_json, encode_json_bytes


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
    response = proto.SendMessageResponse(task=task) if variant == "task" else proto.SendMessageResponse(message=message)
    wire = MessageToDict(response)

    def handle(method: str, url: str, headers: list[tuple[str, str]], content: bytes) -> HttpResponse:
        received = {name.lower(): value for name, value in headers}
        assert method == "POST"
        assert url == endpoint
        assert received["a2a-version"] == "1.0"
        assert received["traceparent"] == trace.format()
        body = decode_json(content)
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
        return HttpResponse(200, content=encode_json_bytes({"jsonrpc": "2.0", "id": body["id"], "result": wire}))

    (tool,) = a2a_card_to_mcp_tools(card, client=StubRequester(handle), prefix="remote")
    assert tool.name == "remote_stock"
    result = await tool.invoke(
        {"prompt": "Check stock", "context_id": "ctx-1", "data": {"quantity": 2}},
        context=AgentContext(trace_context=trace),
    )

    assert result == wire[variant]


@pytest.mark.anyio
async def test_remote_a2a_bridge_sends_v03_slash_method() -> None:
    """The 0.3 dialect sends the slash method and returns the flattened response."""
    card = AgentCard(name="Inventory", skills=(AgentSkill(id="stock", name="Check stock"),))
    result = {"status": {"state": "completed"}}

    async def transport(request: dict[str, Any], headers: dict[str, str]) -> dict[str, Any]:
        assert "A2A-Version" not in headers
        assert request["method"] == "message/send"
        assert request["params"]["contextId"] == "v03-ctx"
        assert request["params"]["message"]["role"] == "user"
        assert request["params"]["message"]["parts"] == [{"kind": "text", "text": "Hello"}]
        return {"result": result}

    (tool,) = a2a_card_to_mcp_tools(card, transport, dialect="0.3")
    assert await tool.invoke({"prompt": "Hello", "context_id": "v03-ctx"}) == result


@pytest.mark.parametrize("dialect", ["0.2", "1.1", "v03", ""])
def test_remote_a2a_bridge_rejects_unknown_dialect(dialect: Any) -> None:
    """Only the exact option values "1.0" and "0.3" select a bridge dialect."""
    card = AgentCard(name="Inventory", skills=(AgentSkill(id="stock", name="Check stock"),))

    async def transport(request: dict[str, Any], headers: dict[str, str]) -> dict[str, Any]:
        return {"result": {}}

    with pytest.raises(ValueError, match="Unknown A2A bridge dialect"):
        a2a_card_to_mcp_tools(card, transport, dialect=dialect)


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


def _v03_card(url: str) -> AgentCard:
    return AgentCard(
        name="Inventory",
        skills=(AgentSkill(id="stock", name="Check stock"), AgentSkill(id="price", name="Check price")),
        supported_interfaces=(AgentInterface(url=url, protocol_version="0.3"),),
    )


_V03_CARD = _v03_card("https://other-agent.example/rpc")


def _v03_reply(request: WireRequest) -> WireResponse:
    body = decode_json(request.body)
    skill = body["params"]["message"]["metadata"]["skill_id"]
    payload = encode_json_bytes({"jsonrpc": "2.0", "id": body["id"], "result": {"skill": skill}})
    return WireResponse(headers=(("Content-Type", "application/json"),), chunks=(payload,))


@pytest.mark.anyio
async def test_tool_bridge_instance_pools_one_client_across_tools() -> None:
    """Every tool of one bridge sends through one native client that ``aclose`` closes."""
    async with WireServer(_v03_reply) as server:
        bridge = MCPToolBridge(_v03_card(f"{server.url}/rpc"), prefix="remote", dialect="0.3")
        assert [tool.name for tool in bridge.tools] == ["remote_stock", "remote_price"]
        results = [await bridge.tools[index % 2].invoke({"prompt": "Hello"}) for index in range(8)]
        assert results == [{"skill": skill} for skill in ("stock", "price") * 4]
        pooled = server.connections
        assert 1 <= pooled < 8
        await bridge.aclose()
        await server.wait_disconnect()
        await bridge.aclose()
        assert await bridge.tools[0].invoke({"prompt": "Hello"}) == {"skill": "stock"}
        assert server.connections == pooled + 1
        await bridge.aclose()


@pytest.mark.anyio
async def test_tool_bridge_context_manager_closes_owned_client() -> None:
    """Leaving the bridge context closes its owned client."""
    async with WireServer(_v03_reply) as server:
        async with MCPToolBridge(_v03_card(f"{server.url}/rpc"), dialect="0.3") as bridge:
            await bridge.tools[0].invoke({"prompt": "Hello"})
        await server.wait_disconnect()


@pytest.mark.anyio
@pytest.mark.parametrize("source", ["client", "transport"])
async def test_tool_bridge_instance_creates_no_client_for_caller_supplied_io(source: str) -> None:
    """An injected client stays open after ``aclose`` and a custom transport needs no client."""

    async def transport(request: dict[str, Any], headers: dict[str, str]) -> dict[str, Any]:
        return {"result": {"skill": request["params"]["message"]["metadata"]["skill_id"]}}

    async with WireServer(_v03_reply) as server:
        injected = AsyncHttpClient(trust_env=False)
        options: dict[str, Any] = {"client": injected} if source == "client" else {"transport": transport}
        async with MCPToolBridge(_v03_card(f"{server.url}/rpc"), dialect="0.3", **options) as bridge:
            assert await bridge.tools[1].invoke({"prompt": "Hello"}) == {"skill": "price"}
        assert not injected.closed
    assert server.connections == (1 if source == "client" else 0)


@pytest.mark.parametrize("build", [MCPToolBridge.from_agent_card, a2a_card_to_mcp_tools])
def test_remote_tool_functions_require_transport_or_client(build: Any) -> None:
    """A function that returns bare tools cannot own a pooled client."""
    with pytest.raises(ValueError, match=r"Pass transport= or client=, or use MCPToolBridge\(card\)"):
        build(_V03_CARD)


@pytest.mark.anyio
async def test_tool_bridge_needs_no_optional_http_package(monkeypatch: pytest.MonkeyPatch) -> None:
    """The owned transport works with ``httpx`` and ``httpx2`` blocked."""
    monkeypatch.setitem(sys.modules, "httpx", None)
    monkeypatch.setitem(sys.modules, "httpx2", None)
    async with WireServer(_v03_reply) as server, MCPToolBridge(_v03_card(f"{server.url}/rpc"), dialect="0.3") as bridge:
        assert await bridge.tools[0].invoke({"prompt": "Hello"}) == {"skill": "stock"}
