"""Exercise outbound A2A skills against official generated wire types."""

import sys
from collections.abc import AsyncGenerator, Mapping
from typing import Any, Literal, cast

import pytest
from a2a.compat.v0_3 import a2a_v0_3_pb2 as proto_v03
from a2a.types import a2a_pb2 as proto
from google.protobuf.json_format import MessageToDict, ParseDict

import vertebra.agent.bridges.a2a as a2a_bridge_mod
from tests.unit._wire import StubRequester, WireRequest, WireResponse, WireServer
from vertebra.agent.a2a.config import A2AConfig
from vertebra.agent.a2a.models import (
    AgentCard,
    AgentInterface,
    AgentSkill,
    Artifact,
    DataPart,
    FileContent,
    FilePart,
    Message,
    Task,
    TaskStatus,
    TextPart,
)
from vertebra.agent.a2a.policy import DisallowedAction, FileUriPolicy, FileUriPolicyError
from vertebra.agent.a2a.service import A2AService
from vertebra.agent.agents import Agent
from vertebra.agent.bridges import A2AClient, DiscoveredA2ATools, a2a_to_tools, agent_to_a2a, mcp_service_to_a2a
from vertebra.agent.bridges.a2a import A2AAgentBridge
from vertebra.agent.bridges.mcp import MCPToolBridge, a2a_card_to_mcp_tools
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool, tool
from vertebra.agent.mcp.models import MCPConfig
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.runtime import AgentRuntime, TurnRequest, TurnResponse
from vertebra.telemetry.otel import TraceContext
from vertebra.utils.http_client import AsyncHttpClient, HttpResponse
from vertebra.utils.serializers import decode_json, encode_json_bytes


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


async def test_remote_a2a_bridge_sends_v03_slash_method() -> None:
    """The 0.3 dialect sends the slash method and returns the flattened response."""
    card = AgentCard(name="Inventory", skills=(AgentSkill(id="stock", name="Check stock"),))
    result = {"status": {"state": "completed"}}

    async def transport(request: dict[str, Any], headers: dict[str, str]) -> dict[str, Any]:
        assert "A2A-Version" not in headers
        wire = decode_json(encode_json_bytes(request))
        assert wire["method"] == "message/send"
        assert wire["params"]["contextId"] == "v03-ctx"
        assert wire["params"]["message"]["role"] == "user"
        assert wire["params"]["message"]["parts"] == [{"kind": "text", "text": "Hello"}]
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


async def test_tool_bridge_context_manager_closes_owned_client() -> None:
    """Leaving the bridge context closes its owned client."""
    async with WireServer(_v03_reply) as server:
        async with MCPToolBridge(_v03_card(f"{server.url}/rpc"), dialect="0.3") as bridge:
            await bridge.tools[0].invoke({"prompt": "Hello"})
        await server.wait_disconnect()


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


async def test_tool_bridge_needs_no_optional_http_package(monkeypatch: pytest.MonkeyPatch) -> None:
    """The owned transport works with ``httpx`` and ``httpx2`` blocked."""
    monkeypatch.setitem(sys.modules, "httpx", None)
    monkeypatch.setitem(sys.modules, "httpx2", None)
    async with WireServer(_v03_reply) as server, MCPToolBridge(_v03_card(f"{server.url}/rpc"), dialect="0.3") as bridge:
        assert await bridge.tools[0].invoke({"prompt": "Hello"}) == {"skill": "stock"}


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


class _StubInteractionsTransport:
    def __init__(self, task_response: Task) -> None:
        self.sent_messages: list[Message] = []
        self._task_response = task_response

    async def send_message(self, message: Message) -> Task:
        self.sent_messages.append(message)
        return self._task_response


class _StaticTurnRuntime(AgentRuntime):
    def __init__(self, reply_text: str) -> None:
        super().__init__()
        self._reply_text = reply_text
        self.requests: list[TurnRequest] = []

    async def run_turn(
        self,
        request: TurnRequest,
        *,
        context: AgentContext | None = None,
        extra_tools: Any = (),
        approval_handler: Any = None,
    ) -> TurnResponse:
        del context, extra_tools, approval_handler
        self.requests.append(request)
        return TurnResponse(
            turn_id=request.turn_id or "t-1",
            session_id=request.session_id or "s-1",
            agent_name="bounded-agent",
            text=self._reply_text,
            status="completed",
        )


@pytest.mark.parametrize(
    ("target_mode", "action", "expect_error"),
    [
        ("card_with_skills", DisallowedAction.PLACEHOLDER, False),
        ("card_without_skills", DisallowedAction.PLACEHOLDER, False),
        ("url_string", DisallowedAction.DROP, False),
        ("interactions_transport", DisallowedAction.REJECT, True),
    ],
)
async def test_a2a_to_tools_card_url_interactions_and_file_uri_policy(
    target_mode: str,
    action: DisallowedAction,
    expect_error: bool,
) -> None:
    """Outbound a2a_to_tools supports cards, URLs, and InteractionsAPITransport while enforcing FileUriPolicy."""
    policy = FileUriPolicy.allow_prefixes("https://cdn.example.com/public/", disallowed_action=action)
    captured_requests: list[dict[str, Any]] = []

    async def jsonrpc_transport(payload: dict[str, Any], headers: dict[str, str]) -> dict[str, Any]:
        _ = headers
        captured_requests.append(payload)
        return {
            "jsonrpc": "2.0",
            "id": payload["id"],
            "result": {
                "task": {
                    "id": "remote-task-1",
                    "status": {"state": "TASK_STATE_COMPLETED"},
                    "artifacts": [
                        {
                            "artifactId": "art-1",
                            "parts": [
                                {"url": "https://cdn.example.com/public/ok.txt"},
                                {"url": "http://169.254.169.254/latest/meta-data/"},
                            ],
                        }
                    ],
                }
            },
        }

    interactions = _StubInteractionsTransport(
        Task(
            task_id="inter-1",
            status=TaskStatus(state="completed"),
            artifacts=(
                Artifact(
                    artifact_id="art-inter",
                    parts=(
                        FilePart(file=FileContent(uri="https://cdn.example.com/public/report.pdf")),
                        FilePart(file=FileContent(uri="file:///etc/passwd")),
                    ),
                ),
            ),
        )
    )

    if target_mode == "card_with_skills":
        card = AgentCard(
            name="Analyzer",
            skills=(AgentSkill(id="analyze", name="Analyze"),),
            supported_interfaces=(AgentInterface(url="https://remote.example.com/a2a"),),
        )
        tools = a2a_to_tools(card, transport=jsonrpc_transport, file_uri_policy=policy, prefix="ext")
        assert [t.name for t in tools] == ["ext_analyze"]
    elif target_mode == "card_without_skills":
        card = AgentCard(
            name="My Helper Agent!",
            supported_interfaces=(AgentInterface(url="https://remote.example.com/a2a"),),
        )
        tools = a2a_to_tools(card, transport=jsonrpc_transport, file_uri_policy=policy)
        assert [t.name for t in tools] == ["my_helper_agent"]
    elif target_mode == "url_string":
        tools = a2a_to_tools(
            "https://remote.example.com/a2a",
            transport=jsonrpc_transport,
            file_uri_policy=policy,
            name="remote_runner",
        )
        assert [t.name for t in tools] == ["remote_runner"]
    else:
        card = AgentCard(name="LiveAgent", skills=(AgentSkill(id="ask", name="Ask"),))
        tools = a2a_to_tools(card, transport=interactions, file_uri_policy=policy)
        assert [t.name for t in tools] == ["ask"]

    if expect_error:
        with pytest.raises(FileUriPolicyError):
            await tools[0].invoke(
                {
                    "prompt": "Check attachment",
                    "file_uris": ["file:///etc/shadow"],
                }
            )
        assert interactions.sent_messages == []

        allowed_tools = a2a_to_tools(
            AgentCard(name="LiveAgent", skills=(AgentSkill(id="ask", name="Ask"),)),
            transport=interactions,
            file_uri_policy=FileUriPolicy.allow_prefixes(
                "https://cdn.example.com/public/",
                disallowed_action=DisallowedAction.PLACEHOLDER,
            ),
        )
        res = await allowed_tools[0].invoke(
            {
                "prompt": "Read safe link",
                "file_uris": ["https://cdn.example.com/public/input.txt"],
            }
        )
        assert res["artifacts"][0]["parts"][0]["file"]["uri"] == "https://cdn.example.com/public/report.pdf"
        assert res["artifacts"][0]["parts"][1] == {"kind": "text", "text": "[File URI blocked by policy]"}
    else:
        res = await tools[0].invoke(
            {
                "prompt": "Inspect",
                "data": {"nested": {"file_uri": "http://127.0.0.1:8080/admin"}},
                "file_uris": ["https://cdn.example.com/public/doc.md", "file:///etc/passwd"],
            }
        )
        sent_parts = captured_requests[0]["params"]["message"]["parts"]
        if action == DisallowedAction.PLACEHOLDER:
            assert sent_parts[1]["data"] == {"nested": {"file_uri": "[File URI blocked by policy]"}}
            assert sent_parts[2]["url"] == "https://cdn.example.com/public/doc.md"
            assert sent_parts[3]["text"] == "[File URI blocked by policy]"
            assert res["artifacts"][0]["parts"][0]["url"] == "https://cdn.example.com/public/ok.txt"
            assert res["artifacts"][0]["parts"][1]["url"] == "[File URI blocked by policy]"
        else:
            assert sent_parts[1]["data"] == {"nested": {}}
            assert [p.get("url") for p in sent_parts if "url" in p] == ["https://cdn.example.com/public/doc.md"]
            assert res["artifacts"][0]["parts"][0]["url"] == "https://cdn.example.com/public/ok.txt"
            assert "url" not in res["artifacts"][0]["parts"][1]


@pytest.mark.parametrize(
    "bad_url",
    [
        "ftp://remote.example.com/a2a",
        "https://user:pass@remote.example.com/a2a",
        "https://remote.example.com/a2a\n",
        "https://remote.example.com/a 2 a",
    ],
)
def test_a2a_to_tools_rejects_invalid_endpoint_urls(bad_url: str) -> None:
    """a2a_to_tools rejects non-HTTP(S), userinfo, whitespace, and control-char URLs."""
    with pytest.raises(ValueError):
        a2a_to_tools(bad_url)


async def test_agent_to_a2a_enforces_bounded_store_and_file_uri_policy() -> None:
    """agent_to_a2a forwards max_tasks, task_ttl_seconds, and fail-closed FileUriPolicy."""
    runtime = _StaticTurnRuntime("ok")
    service = agent_to_a2a(
        Agent(name="bounded-agent"),
        runtime=runtime,
        max_tasks=25,
        task_ttl_seconds=120,
        file_uri_policy=FileUriPolicy(disallowed_action=DisallowedAction.PLACEHOLDER),
    )
    try:
        assert service.config.max_tasks == 25
        assert service.config.task_ttl_seconds == 120
        task = await service.send_message(
            Message(
                message_id="msg-policy",
                role="user",
                parts=(FilePart(file=FileContent(uri="file:///etc/passwd")),),
            )
        )
        assert task.status.state == "completed"
        assert runtime.requests[0].prompt == "[File URI blocked by policy]"
    finally:
        await service.aclose()


@pytest.mark.parametrize(
    "private_url",
    [
        "http://127.0.0.1:8080/a2a",
        "http://169.254.169.254/latest/meta-data/",
        "http://localhost:8080/a2a",
        "https://service.internal/a2a",
    ],
)
async def test_a2a_to_tools_blocks_private_endpoints_by_default_and_supports_aclose(private_url: str) -> None:
    """a2a_to_tools rejects private/loopback URLs unless opted in and returns a closable DiscoveredA2ATools."""
    with pytest.raises(ValueError):
        a2a_to_tools(private_url)

    tools = a2a_to_tools(private_url, allow_private_endpoints=True)
    assert isinstance(tools, DiscoveredA2ATools)
    async with tools as ctx_tools:
        assert len(ctx_tools) == 1
    await tools.aclose()


async def test_a2a_to_tools_sets_http_client_address_policy_public_by_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """a2a_to_tools constructs AsyncHttpClient with address_policy='public' by default and 'private' when opted in."""
    captured_kwargs: list[dict[str, Any]] = []

    class _FakeResp:
        def __init__(self, payload: dict[str, Any]) -> None:
            self.content = encode_json_bytes(payload)

        def raise_for_status(self) -> None:
            return None

    class _SpyAsyncHttpClient:
        def __init__(self, **kwargs: Any) -> None:
            captured_kwargs.append(dict(kwargs))

        async def request(
            self,
            _method: str,
            _url: str,
            *,
            headers: Mapping[str, str] | None = None,
            body: bytes | None = None,
            timeout_s: float | None = None,
        ) -> _FakeResp:
            _ = (headers, timeout_s)
            req_doc = decode_json(body or b"{}")
            return _FakeResp({"jsonrpc": "2.0", "id": req_doc["id"], "result": {"ok": True}})

        def close(self) -> None:
            return None

    monkeypatch.setattr(a2a_bridge_mod, "AsyncHttpClient", _SpyAsyncHttpClient)

    async with a2a_to_tools("https://agent.example.com/a2a") as public_tools:
        res_public = await public_tools[0].invoke({"prompt": "hi"})
        assert res_public == {"ok": True}

    async with a2a_to_tools("http://127.0.0.1:8080/a2a", allow_private_endpoints=True) as private_tools:
        res_private = await private_tools[0].invoke({"prompt": "hi"})
        assert res_private == {"ok": True}

    assert captured_kwargs == [
        {"follow_redirects": False, "address_policy": "public"},
        {"follow_redirects": False, "address_policy": "private"},
    ]


class _FakeHttpStream:
    def __init__(
        self,
        *,
        status: int = 200,
        content_type: str = "text/event-stream; charset=utf-8",
        batches: list[list[tuple[str | None, str]]] | None = None,
        body: bytes = b"",
    ) -> None:
        self.status = status
        self._headers = {"content-type": content_type}
        self._batches = list(batches or [])
        self._body = body
        self.closed = False

    def header(self, name: str, default: str | None = None) -> str | None:
        return self._headers.get(name.lower(), default)

    async def next_events(self) -> list[tuple[str | None, str]] | None:
        if not self._batches:
            return None
        return self._batches.pop(0)

    async def read(self) -> bytes:
        return self._body

    def close(self) -> None:
        self.closed = True


class _FakeStreamingClient:
    def __init__(self, stream: _FakeHttpStream) -> None:
        self._stream = stream
        self.calls: list[tuple[str, str, dict[str, str], bytes]] = []
        self.closed = False

    async def stream(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        body: bytes | None = None,
        timeout_s: float | None = None,
    ) -> _FakeHttpStream:
        _ = timeout_s
        self.calls.append((method, url, dict(headers or {}), body or b""))
        return self._stream

    def close(self) -> None:
        self.closed = True


@pytest.mark.parametrize(
    ("target_kind", "dialect_opt", "binding_opt", "expected_dialect", "expected_binding", "expected_endpoint"),
    [
        ("card_v10", "auto", "auto", "1.0", "JSONRPC", "https://agent.example.com/a2a"),
        ("card_v03_rpc", "auto", "auto", "0.3", "JSONRPC", "https://agent.example.com/v03/rpc"),
        ("card_v03_rest", "auto", "auto", "0.3", "HTTP+JSON", "https://agent.example.com/v03"),
        ("dual_card", "auto", "auto", "1.0", "JSONRPC", "https://agent.example.com/v1"),
        ("dual_card", "0.3", "auto", "0.3", "JSONRPC", "https://agent.example.com/v03/rpc"),
        ("dual_card", "0.3", "HTTP+JSON", "0.3", "HTTP+JSON", "https://agent.example.com/v03"),
        ("raw_v03_rest", "auto", "auto", "0.3", "HTTP+JSON", "https://agent.example.com"),
        ("raw_v03_rest", "auto", "JSONRPC", "0.3", "JSONRPC", "https://agent.example.com/rpc"),
        ("raw_v03_empty_supported", "auto", "auto", "0.3", "HTTP+JSON", "https://agent.example.com"),
        ("url_str", "auto", "auto", "1.0", "JSONRPC", "https://agent.example.com/url"),
    ],
)
async def test_a2a_client_auto_detects_dialect_binding_and_version_header(
    target_kind: str,
    dialect_opt: Literal["auto", "1.0", "0.3"],
    binding_opt: Literal["auto", "JSONRPC", "HTTP+JSON"],
    expected_dialect: Literal["1.0", "0.3"],
    expected_binding: Literal["JSONRPC", "HTTP+JSON"],
    expected_endpoint: str,
) -> None:
    """A2AClient resolves dialect, binding, endpoint, and A2A-Version header across card shapes."""
    target: AgentCard | dict[str, Any] | str
    if target_kind == "card_v10":
        target = AgentCard(
            name="V10",
            supported_interfaces=(
                AgentInterface(url="https://agent.example.com/a2a", protocol_binding="JSONRPC", protocol_version="1.0"),
            ),
        )
    elif target_kind == "card_v03_rpc":
        target = AgentCard(
            name="V03Rpc",
            supported_interfaces=(
                AgentInterface(
                    url="https://agent.example.com/v03/rpc", protocol_binding="JSONRPC", protocol_version="0.3.0"
                ),
            ),
        )
    elif target_kind == "card_v03_rest":
        target = AgentCard(
            name="V03Rest",
            supported_interfaces=(
                AgentInterface(
                    url="https://agent.example.com/v03", protocol_binding="HTTP+JSON", protocol_version="0.3.0"
                ),
            ),
        )
    elif target_kind == "dual_card":
        target = AgentCard(
            name="Dual",
            supported_interfaces=(
                AgentInterface(url="https://agent.example.com/v1", protocol_binding="JSONRPC", protocol_version="1.0"),
                AgentInterface(
                    url="https://agent.example.com/v03/rpc", protocol_binding="JSONRPC", protocol_version="0.3.0"
                ),
                AgentInterface(
                    url="https://agent.example.com/v03", protocol_binding="HTTP+JSON", protocol_version="0.3.0"
                ),
            ),
        )
    elif target_kind == "raw_v03_rest":
        target = {
            "name": "EnterpriseAgent",
            "protocolVersion": "0.3.0",
            "url": "https://agent.example.com",
            "preferredTransport": "HTTP+JSON",
            "additionalInterfaces": [{"url": "https://agent.example.com/rpc", "transport": "JSONRPC"}],
            "skills": [{"id": "search", "name": "Search"}],
        }
    elif target_kind == "raw_v03_empty_supported":
        target = {
            "name": "EnterpriseAgent",
            "protocolVersion": "0.3.0",
            "url": "https://agent.example.com",
            "preferredTransport": "HTTP+JSON",
            "supportedInterfaces": [],
        }
    else:
        target = "https://agent.example.com/url"

    captured_headers: list[dict[str, str]] = []

    def handler(_method: str, _url: str, headers: list[tuple[str, str]], body: bytes) -> HttpResponse:
        captured_headers.append({k.lower(): v for k, v in headers})
        if expected_binding == "HTTP+JSON":
            return HttpResponse(200, content=encode_json_bytes({"task": {"id": "t-1"}}))
        req_id = decode_json(body)["id"]
        return HttpResponse(200, content=encode_json_bytes({"jsonrpc": "2.0", "id": req_id, "result": {"id": "t-1"}}))

    client = A2AClient(
        target,
        dialect=dialect_opt,
        protocol_binding=binding_opt,
        client=StubRequester(handler),
    )
    assert client.dialect == expected_dialect
    assert client.protocol_binding == expected_binding
    assert client.endpoint == expected_endpoint

    result = await client.send_message(Message(message_id="m-1", role="user", parts=(TextPart(text="hello"),)))
    assert result == {"id": "t-1"}
    assert captured_headers[0]["a2a-version"] == expected_dialect


@pytest.mark.parametrize("envelope_key", ["task", "message", "msg"])
async def test_a2a_client_v03_rest_send_message_protojson_and_policy(envelope_key: str) -> None:
    """HTTP+JSON 0.3.0 send_message emits ProtoJSON payloads, mirrors extensions, unwraps envelopes, and sanitizes URIs."""
    policy = FileUriPolicy.allow_prefixes(
        "https://cdn.example.com/public/",
        disallowed_action=DisallowedAction.PLACEHOLDER,
    )
    seen: list[tuple[str, str, dict[str, str], bytes]] = []

    def handler(method: str, url: str, headers: list[tuple[str, str]], body: bytes) -> HttpResponse:
        seen.append((method, url, {k.lower(): v for k, v in headers}, body))
        return HttpResponse(
            200,
            content=encode_json_bytes(
                {
                    envelope_key: {
                        "id": "v03-resp",
                        "content": [
                            {"file": {"fileWithUri": "https://cdn.example.com/public/out.pdf"}},
                            {"file": {"fileWithUri": "file:///etc/passwd"}},
                        ],
                    }
                }
            ),
        )

    card = {
        "name": "EnterpriseAgent",
        "protocolVersion": "0.3.0",
        "url": "https://agent.example.com/",
        "preferredTransport": "HTTP+JSON",
    }
    client = A2AClient(
        card,
        headers={"A2A-Extensions": "urn:ext:alpha", "Authorization": "Bearer test-token-placeholder"},
        client=StubRequester(handler),
        file_uri_policy=policy,
    )
    msg = Message(
        message_id="msg-v03",
        role="user",
        context_id="ctx-1",
        task_id="task-1",
        extensions=("urn:ext:alpha",),
        reference_task_ids=("ref-ignored",),
        parts=(
            TextPart(text="hello"),
            DataPart(data={"query": "status"}),
            FilePart(
                file=FileContent(
                    uri="https://cdn.example.com/public/doc.pdf",
                    mime_type="application/pdf",
                    filename="doc.pdf",
                )
            ),
            FilePart(file=FileContent(uri="file:///etc/shadow")),
            FilePart(file=FileContent(data="YWJj", mime_type="text/plain", filename="note.txt")),
        ),
    )

    result = await client.send_message(msg)
    assert len(seen) == 1
    method, url, req_headers, req_body = seen[0]
    assert method == "POST"
    assert url == "https://agent.example.com/v1/message:send"
    assert req_headers["a2a-version"] == "0.3"
    assert req_headers["x-a2a-extensions"] == "urn:ext:alpha"
    assert req_headers["content-type"] == "application/json"
    assert req_headers["accept"] == "application/json"

    sent_body = decode_json(req_body)
    assert "referenceTaskIds" not in sent_body["message"]
    assert sent_body["message"]["role"] == "ROLE_USER"
    assert sent_body["message"]["contextId"] == "ctx-1"
    assert sent_body["message"]["taskId"] == "task-1"
    assert sent_body["message"]["extensions"] == ["urn:ext:alpha"]
    assert sent_body["message"]["content"] == [
        {"text": "hello"},
        {"data": {"data": {"query": "status"}}},
        {
            "file": {
                "fileWithUri": "https://cdn.example.com/public/doc.pdf",
                "mimeType": "application/pdf",
                "name": "doc.pdf",
            }
        },
        {"text": "[File URI blocked by policy]"},
        {"file": {"fileWithBytes": "YWJj", "mimeType": "text/plain", "name": "note.txt"}},
    ]
    parsed = ParseDict(sent_body, proto_v03.SendMessageRequest())
    assert parsed.request.message_id == "msg-v03"

    assert result["id"] == "v03-resp"
    assert result["content"][0]["file"]["fileWithUri"] == "https://cdn.example.com/public/out.pdf"
    assert result["content"][1]["file"]["fileWithUri"] == "[File URI blocked by policy]"


async def test_a2a_client_v03_jsonrpc_headers_and_omits_null_context_id() -> None:
    """JSON-RPC 0.3 sends A2A-Version, mirrors X-A2A-Extensions, and omits null contextId."""
    seen: list[tuple[dict[str, str], bytes]] = []

    def handler(_method: str, _url: str, headers: list[tuple[str, str]], body: bytes) -> HttpResponse:
        seen.append(({k.lower(): v for k, v in headers}, body))
        req_id = decode_json(body)["id"]
        return HttpResponse(200, content=encode_json_bytes({"jsonrpc": "2.0", "id": req_id, "result": {"ok": True}}))

    client = A2AClient(
        AgentCard(
            name="V03Rpc",
            supported_interfaces=(
                AgentInterface(
                    url="https://agent.example.com/rpc", protocol_binding="JSONRPC", protocol_version="0.3.0"
                ),
            ),
        ),
        headers={"A2A-Extensions": "urn:ext:rpc"},
        client=StubRequester(handler),
    )
    res = await client.send_message(Message(message_id="m-rpc", role="user", parts=(TextPart(text="ping"),)))
    assert res == {"ok": True}
    assert seen[0][0]["a2a-version"] == "0.3"
    assert seen[0][0]["x-a2a-extensions"] == "urn:ext:rpc"
    params = decode_json(seen[0][1])["params"]
    assert "contextId" not in params


async def test_a2a_client_v10_rest_uses_tenant_path_and_a2a_content_type() -> None:
    """HTTP+JSON 1.0 uses /{tenant}/message:send and application/a2a+json."""
    seen: list[tuple[str, dict[str, str]]] = []

    def handler(_method: str, url: str, headers: list[tuple[str, str]], _body: bytes) -> HttpResponse:
        seen.append((url, {k.lower(): v for k, v in headers}))
        return HttpResponse(200, content=encode_json_bytes({"task": {"id": "v10-t1"}}))

    client = A2AClient(
        AgentCard(
            name="V10Rest",
            supported_interfaces=(
                AgentInterface(
                    url="https://agent.example.com/a2a",
                    protocol_binding="HTTP+JSON",
                    protocol_version="1.0",
                    tenant="acme/prod",
                ),
            ),
        ),
        client=StubRequester(handler),
    )
    res = await client.send_message(Message(message_id="m-v10", role="user", parts=(TextPart(text="hi"),)))
    assert res == {"id": "v10-t1"}
    assert seen[0][0] == "https://agent.example.com/a2a/acme%2Fprod/message:send"
    assert seen[0][1]["content-type"] == "application/a2a+json"
    assert seen[0][1]["a2a-version"] == "1.0"


async def test_a2a_client_v03_rest_stream_yields_sanitized_events_and_closes() -> None:
    """HTTP+JSON 0.3.0 stream_message parses SSE batches, sanitizes URIs, and closes stream in finally."""
    policy = FileUriPolicy.allow_prefixes(
        "https://cdn.example.com/public/",
        disallowed_action=DisallowedAction.PLACEHOLDER,
    )
    batches: list[list[tuple[str | None, str]]] = [
        [
            ("message", '{"task": {"id": "t-1"}}'),
            ("message", '{"statusUpdate": {"taskId": "t-1", "status": {"state": "TASK_STATE_WORKING"}}}'),
        ],
        [
            (
                "message",
                '{"artifactUpdate": {"artifact": {"parts": [{"file": {"fileWithUri": "file:///etc/passwd"}}]}}, "extra": "ok"}',
            ),
            ("message", ""),
        ],
    ]
    fake_stream = _FakeHttpStream(batches=batches)
    streaming_client = _FakeStreamingClient(fake_stream)
    card = {
        "name": "EnterpriseAgent",
        "protocolVersion": "0.3.0",
        "url": "https://agent.example.com",
        "preferredTransport": "HTTP+JSON",
    }
    client = A2AClient(
        card,
        headers={"A2A-Extensions": "urn:ext:stream"},
        client=cast("Any", streaming_client),
        file_uri_policy=policy,
    )

    events = [
        event
        async for event in client.stream_message(Message(message_id="s-1", role="user", parts=(TextPart(text="go"),)))
    ]
    assert len(events) == 3
    assert events[0] == {"task": {"id": "t-1"}}
    assert events[1]["statusUpdate"]["taskId"] == "t-1"
    assert events[2]["artifactUpdate"]["artifact"]["parts"][0]["file"]["fileWithUri"] == "[File URI blocked by policy]"
    assert fake_stream.closed is True
    assert streaming_client.closed is False

    method, url, headers, body = streaming_client.calls[0]
    assert method == "POST"
    assert url == "https://agent.example.com/v1/message:stream"
    assert headers["A2A-Version"] == "0.3"
    assert headers["X-A2A-Extensions"] == "urn:ext:stream"
    assert headers["Accept"] == "text/event-stream"
    assert decode_json(body)["message"]["role"] == "ROLE_USER"

    early_stream = _FakeHttpStream(
        batches=[
            [("message", '{"task": {"id": "t-a"}}')],
            [("message", '{"task": {"id": "t-b"}}')],
        ]
    )
    early_client = A2AClient(card, client=cast("Any", _FakeStreamingClient(early_stream)))
    gen = cast(
        "AsyncGenerator[dict[str, Any], None]",
        early_client.stream_message(Message(message_id="s-2", role="user", parts=(TextPart(text="stop"),))),
    )
    try:
        first = await anext(gen)
        assert first == {"task": {"id": "t-a"}}
    finally:
        await gen.aclose()
    assert early_stream.closed is True


@pytest.mark.parametrize(
    ("status", "content_type", "body", "match"),
    [
        (400, "application/json", b'{"error":"bad request"}', "400"),
        (200, "application/json", b'{"task":{"id":"t-1"}}', "200"),
    ],
)
async def test_a2a_client_stream_errors_close_stream(
    status: int,
    content_type: str,
    body: bytes,
    match: str,
) -> None:
    """Non-2xx or non-SSE responses on /v1/message:stream close the stream and raise ValueError with status."""
    fake_stream = _FakeHttpStream(status=status, content_type=content_type, body=body)
    client = A2AClient(
        {
            "name": "EnterpriseAgent",
            "protocolVersion": "0.3.0",
            "url": "https://agent.example.com",
            "preferredTransport": "HTTP+JSON",
        },
        client=cast("Any", _FakeStreamingClient(fake_stream)),
    )
    with pytest.raises(ValueError, match=match):
        async for _ in client.stream_message(Message(message_id="s-err", role="user", parts=(TextPart(text="x"),))):
            pass
    assert fake_stream.closed is True


async def test_a2a_client_stream_requires_streaming_client() -> None:
    """stream_message raises TypeError when given an AsyncHttpRequester without stream()."""
    client = A2AClient(
        "https://agent.example.com/a2a",
        client=StubRequester(lambda _method, _url, _headers, _body: HttpResponse(200, content=b"{}")),
    )
    with pytest.raises(TypeError, match="stream\\(\\)"):
        async for _ in client.stream_message(Message(message_id="s-no", role="user", parts=(TextPart(text="x"),))):
            pass


async def test_a2a_to_tools_raw_v03_rest_card_and_cleanup(monkeypatch: pytest.MonkeyPatch) -> None:
    """a2a_to_tools projects raw 0.3.0 HTTP+JSON card skills, sends A2A-Version 0.3, and closes owned clients."""
    closed_count = 0
    seen_calls: list[tuple[str, str, dict[str, str], dict[str, Any]]] = []

    class _FakeResp:
        def __init__(self, payload: dict[str, Any]) -> None:
            self.content = encode_json_bytes(payload)

        def raise_for_status(self) -> None:
            return None

    class _SpyClient:
        def __init__(self, **_kwargs: Any) -> None:
            pass

        async def request(
            self,
            method: str,
            url: str,
            *,
            headers: Mapping[str, str] | None = None,
            body: bytes | None = None,
            timeout_s: float | None = None,
        ) -> _FakeResp:
            _ = timeout_s
            seen_calls.append((method, url, dict(headers or {}), decode_json(body or b"{}")))
            return _FakeResp({"task": {"id": "skill-task-1"}})

        def close(self) -> None:
            nonlocal closed_count
            closed_count += 1

    monkeypatch.setattr(a2a_bridge_mod, "AsyncHttpClient", _SpyClient)

    raw_card = {
        "name": "EnterpriseAgent",
        "protocolVersion": "0.3.0",
        "url": "https://agent.example.com",
        "preferredTransport": "HTTP+JSON",
        "skills": [{"id": "lookup_doc", "name": "Lookup Doc", "description": "Fetch docs"}],
    }
    async with a2a_to_tools(raw_card, prefix="ent") as tools:
        assert [t.name for t in tools] == ["ent_lookup_doc"]
        result = await tools[0].invoke({"prompt": "Find policy"})
        assert result == {"id": "skill-task-1"}

    assert closed_count == 1
    assert len(seen_calls) == 1
    method, url, headers, body = seen_calls[0]
    assert method == "POST"
    assert url == "https://agent.example.com/v1/message:send"
    assert headers["A2A-Version"] == "0.3"
    assert body["message"]["role"] == "ROLE_USER"
    assert body["message"]["content"] == [{"text": "Find policy"}]


def test_a2a_client_validation_errors() -> None:
    """A2AClient rejects private endpoints by default, unknown options, and invalid target types."""
    with pytest.raises(ValueError, match="public hostname"):
        A2AClient("http://localhost:8080/a2a")
    private_client = A2AClient("http://localhost:8080/a2a", allow_private_endpoints=True)
    assert private_client.endpoint == "http://localhost:8080/a2a"
    with pytest.raises(ValueError, match="dialect"):
        A2AClient("https://agent.example.com/a2a", dialect=cast("Any", "2.0"))
    with pytest.raises(ValueError, match="protocol binding"):
        A2AClient("https://agent.example.com/a2a", protocol_binding=cast("Any", "GRPC"))
    with pytest.raises(TypeError, match="Expected AgentCard"):
        A2AClient(cast("Any", 12345))
