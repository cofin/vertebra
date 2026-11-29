"""Exercise outbound A2A skills against official generated wire types."""

import sys
from typing import Any

import httpx2
import pytest
from a2a.types import a2a_pb2 as proto
from google.protobuf.json_format import MessageToDict, ParseDict

from vertebra.agent.a2a.models import AgentCard, AgentInterface, AgentSkill, DataPart, Message
from vertebra.agent.bridges.a2a import A2AAgentBridge
from vertebra.agent.bridges.mcp import MCPToolBridge, a2a_card_to_mcp_tools
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.agent.mcp.service import MCPCore
from vertebra.telemetry.otel import TraceContext
from vertebra.utils.module_loader import MissingDependencyError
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

    def handle(request: httpx2.Request) -> httpx2.Response:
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
        return httpx2.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": wire})

    async with httpx2.AsyncClient(transport=httpx2.MockTransport(handle)) as client:
        (tool,) = a2a_card_to_mcp_tools(card, client=client, prefix="remote")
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


_V03_CARD = AgentCard(
    name="Inventory",
    skills=(AgentSkill(id="stock", name="Check stock"), AgentSkill(id="price", name="Check price")),
    supported_interfaces=(AgentInterface(url="https://other-agent.example/rpc", protocol_version="0.3"),),
)


def _v03_reply(request: httpx2.Request) -> httpx2.Response:
    body = decode_json(request.content)
    skill = body["params"]["message"]["metadata"]["skill_id"]
    return httpx2.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": {"skill": skill}})


def _pool_recorder(monkeypatch: pytest.MonkeyPatch) -> list[httpx2.AsyncClient]:
    """Route every client the bridge constructs to the 0.3 responder and record each one."""
    created: list[httpx2.AsyncClient] = []
    construct = httpx2.AsyncClient

    def build(**options: Any) -> httpx2.AsyncClient:
        client = construct(transport=httpx2.MockTransport(_v03_reply), **options)
        created.append(client)
        return client

    monkeypatch.setattr(httpx2, "AsyncClient", build)
    return created


@pytest.mark.anyio
async def test_tool_bridge_instance_pools_one_client_across_tools(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every tool of one bridge sends through one pooled client that ``aclose`` closes."""
    created = _pool_recorder(monkeypatch)
    bridge = MCPToolBridge(_V03_CARD, prefix="remote", dialect="0.3")
    assert [tool.name for tool in bridge.tools] == ["remote_stock", "remote_price"]
    assert created == []

    results = [await bridge.tools[index % 2].invoke({"prompt": "Hello"}) for index in range(5)]
    assert results == [{"skill": skill} for skill in ("stock", "price", "stock", "price", "stock")]
    (pooled,) = created
    assert not pooled.is_closed

    await bridge.aclose()
    assert pooled.is_closed
    await bridge.aclose()
    assert len(created) == 1

    assert await bridge.tools[0].invoke({"prompt": "Hello"}) == {"skill": "stock"}
    assert len(created) == 2
    await bridge.aclose()
    assert created[1].is_closed


@pytest.mark.anyio
async def test_tool_bridge_context_manager_closes_owned_client(monkeypatch: pytest.MonkeyPatch) -> None:
    """Leaving the bridge context closes its pooled client."""
    created = _pool_recorder(monkeypatch)
    async with MCPToolBridge(_V03_CARD, dialect="0.3") as bridge:
        await bridge.tools[0].invoke({"prompt": "Hello"})
        assert not created[0].is_closed
    assert len(created) == 1 and created[0].is_closed


@pytest.mark.anyio
@pytest.mark.parametrize("source", ["client", "transport"])
async def test_tool_bridge_instance_creates_no_client_for_caller_supplied_io(
    monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    """An injected client stays open after ``aclose`` and a custom transport needs no client."""

    async def transport(request: dict[str, Any], headers: dict[str, str]) -> dict[str, Any]:
        return {"result": {"skill": request["params"]["message"]["metadata"]["skill_id"]}}

    async with httpx2.AsyncClient(transport=httpx2.MockTransport(_v03_reply)) as injected:
        created = _pool_recorder(monkeypatch)
        options: dict[str, Any] = {"client": injected} if source == "client" else {"transport": transport}
        async with MCPToolBridge(_V03_CARD, dialect="0.3", **options) as bridge:
            assert await bridge.tools[1].invoke({"prompt": "Hello"}) == {"skill": "price"}
        assert created == []
        assert not injected.is_closed


@pytest.mark.parametrize("build", [MCPToolBridge.from_agent_card, a2a_card_to_mcp_tools])
def test_remote_tool_functions_require_transport_or_client(build: Any) -> None:
    """A function that returns bare tools cannot own a pooled client."""
    with pytest.raises(ValueError, match=r"Pass transport= or client=, or use MCPToolBridge\(card\)"):
        build(_V03_CARD)


@pytest.mark.anyio
async def test_tool_bridge_names_httpx2_extra_when_library_is_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without the HTTP library the first call reports the extra to install."""
    bridge = MCPToolBridge(_V03_CARD, dialect="0.3")
    monkeypatch.setitem(sys.modules, "httpx2", None)
    with pytest.raises(MissingDependencyError, match="httpx2"):
        await bridge.tools[0].invoke({"prompt": "Hello"})
