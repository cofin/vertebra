"""Unit tests for direct agent bridges (agent_to_a2a, agent_to_mcp, mcp_to_tools, discover_mcp_tools)."""

import asyncio
import base64
import sys
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Sequence
from typing import Any, cast

import pytest

import vertebra.agent as agent_pkg
import vertebra.agent.bridges as bridges_pkg
import vertebra.agent.bridges.mcp as bridges_mcp_mod
from vertebra.agent import (
    Agent,
    AgentContext,
    AgentGroup,
    AgentMessage,
    AgentRuntime,
    AgentStreamFrame,
    CallerIdentity,
    ModelDelta,
    Tool,
    TurnRequest,
    TurnResponse,
)
from vertebra.agent.a2a.models import AgentCard, AgentSkill, DataPart, Message, TextPart
from vertebra.agent.a2a.tasks import A2ATaskStore
from vertebra.agent.bridges import agent_to_a2a, agent_to_mcp, discover_mcp_tools, mcp_to_tools, workflow_to_mcp
from vertebra.agent.bridges.a2a import A2AClient as DirectA2AClient
from vertebra.agent.bridges.acp import acp_to_tools
from vertebra.agent.bridges.mcp import a2a_card_to_mcp_tools
from vertebra.agent.confirmation import ConfirmationTicket
from vertebra.agent.core.context import ProgressReporter
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp import MCPCore
from vertebra.agent.mcp.client import MAX_OUTPUT_SCHEMA_CHARS, MCPStreamableHttpClient
from vertebra.agent.mcp.controllers import PromptController, SkillController, mcp_tool, prompt
from vertebra.agent.mcp.models import (
    UI_MIME_TYPE,
    BlobContent,
    MCPConfig,
    MCPHttpRequest,
    PromptMessage,
    ResourceEntry,
    ResourceLinkContent,
    TextContent,
    ToolCallOutput,
)
from vertebra.agent.mcp.skills import Skill, SkillCatalog
from vertebra.agent.providers.types import BinaryPart, FileUriPart
from vertebra.agent.providers.types import TextPart as ProviderTextPart
from vertebra.agent.runtime import ToolApprovalHandler
from vertebra.agent.workflow import Edge, RequestInput, Workflow, WorkflowContext, WorkflowEngine, node
from vertebra.typing import MissingDependencyError


class _StaticModelProvider:
    """Minimal ModelProvider double yielding static text deltas and recording incoming messages."""

    def __init__(self, reply: str) -> None:
        self.reply = reply
        self.seen_messages: list[list[AgentMessage]] = []
        self.seen_contexts: list[AgentContext | None] = []

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[ModelDelta]:
        _ = tools, system_instruction
        self.seen_messages.append(list(messages))
        self.seen_contexts.append(context)
        yield ModelDelta(event_type="delta", text=self.reply)


class _StubRuntime(AgentRuntime):
    """AgentRuntime double returning a pre-baked TurnResponse and capturing inputs."""

    def __init__(self, response: TurnResponse) -> None:
        super().__init__()
        self._response = response
        self.requests: list[TurnRequest] = []
        self.contexts: list[AgentContext | None] = []

    async def run_turn(
        self,
        request: TurnRequest,
        *,
        context: AgentContext | None = None,
        extra_tools: Sequence[Tool] = (),
        approval_handler: ToolApprovalHandler | None = None,
    ) -> TurnResponse:
        del extra_tools, approval_handler
        self.requests.append(request)
        self.contexts.append(context)
        return self._response


class _OpsSkillController(SkillController):
    """Sample SkillController exposing one tool and one prompt."""

    skill_id = "ops"
    skill_name = "Operations"
    description = "Run operational checks"
    tags = ("ops", "health")
    examples = ("Check cluster health",)

    @mcp_tool(name="check_health", description="Inspect service health")
    def check_health(self) -> str:
        return "healthy"

    @prompt(name="incident_brief", description="Draft an incident summary")
    def incident_brief(self) -> list[PromptMessage]:
        return [PromptMessage(role="user", content=TextContent(text="Summarize incident"))]


class _NotesPromptController(PromptController):
    """Sample PromptController exposing one prompt."""

    prefix = "notes"

    @prompt(name="daily", description="Daily status prompt")
    def daily(self) -> list[PromptMessage]:
        return [PromptMessage(role="user", content=TextContent(text="Daily update"))]


class _FakeRemoteMCPClient:
    """In-memory remote MCP client double supporting list_tools and call_tool."""

    def __init__(
        self,
        pages: list[dict[str, Any]],
        responses: dict[str, Any],
    ) -> None:
        self._pages = pages
        self._responses = responses
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.list_cursors: list[str | None] = []
        self.include_output_schemas: list[bool | None] = []

    async def list_tools(
        self,
        cursor: str | None = None,
        *,
        include_output_schema: bool | None = None,
    ) -> dict[str, Any]:
        self.list_cursors.append(cursor)
        self.include_output_schemas.append(include_output_schema)
        index = 0 if cursor is None else int(cursor)
        return self._pages[index]

    async def call_tool(self, name: str, arguments: dict[str, Any] | None = None) -> Any:
        args = dict(arguments or {})
        self.calls.append((name, args))
        return self._responses[name]


def test_bridge_exports_present_in_bridges_subpackage() -> None:
    """Direct bridge helpers are exported on ``vertebra.agent.bridges`` rather than flat on ``vertebra.agent``."""
    assert "bridges" in agent_pkg.__all__
    assert agent_pkg.bridges is bridges_pkg
    for symbol in ("agent_to_a2a", "agent_to_mcp", "mcp_to_tools", "discover_mcp_tools"):
        assert symbol in bridges_pkg.__all__
        assert getattr(bridges_pkg, symbol) is not None
        assert symbol not in agent_pkg.__all__


@pytest.mark.parametrize("module_name", ["vertebra.agent.a2a.sdk", "google.protobuf.json_format"])
async def test_a2a_client_exported_and_mcp_bridge_install_hint(
    monkeypatch: pytest.MonkeyPatch,
    module_name: str,
) -> None:
    """A2AClient resolves from vertebra.agent.bridges and missing SDK modules report a2a-sdk[signing]>=1.4.1."""
    assert "A2AClient" in bridges_pkg.__all__
    assert bridges_pkg.A2AClient is DirectA2AClient

    async def unused_transport(payload: dict[str, Any], headers: dict[str, str]) -> dict[str, Any]:
        _ = payload, headers
        raise AssertionError("Transport must not be called when the A2A SDK dependency is missing")

    card = AgentCard(
        name="RemoteAgent",
        skills=(AgentSkill(id="echo", name="Echo", description="Echo input"),),
    )
    tools = a2a_card_to_mcp_tools(
        card,
        transport=unused_transport,
        endpoint="https://agent.example.test/rpc",
        dialect="1.0",
    )
    assert len(tools) == 1
    monkeypatch.setitem(sys.modules, module_name, None)
    with pytest.raises(MissingDependencyError) as exc_info:
        await tools[0].invoke({"prompt": "hello"})
    assert exc_info.value.hint is not None
    assert "a2a-sdk[signing]>=1.4.1" in exc_info.value.hint


async def test_agent_to_a2a_builds_card_deduplicates_skills_and_executes_turns() -> None:
    """agent_to_a2a projects Agent skills/tools into JSONRPC + HTTP+JSON interfaces and runs turns."""

    @tool(name="lookup_order", title="Lookup Order", description="Look up an order by ID")
    def lookup_order(order_id: str) -> str:
        return f"order:{order_id}"

    @tool(name="ops", description="Duplicate tool matching controller skill_id")
    def duplicate_ops() -> str:
        return "dup"

    skill_doc = Skill.build(
        "refund-policy",
        "Handle refund requests",
        title="Refund Policy",
        tags=("billing", "refunds"),
        body="Refund steps",
    )
    agent = Agent(
        name="support-agent",
        description="Customer support specialist",
        tools=(lookup_order, duplicate_ops),
        skills=(_OpsSkillController(), skill_doc),
    )
    provider = _StaticModelProvider("Order 42 is shipped.")
    task_store = A2ATaskStore()

    service = agent_to_a2a(
        agent,
        path="/a2a/support",
        base_url="https://agents.example.com",
        model_provider=provider,
        task_store=task_store,
        tenant_header="X-Org-Tenant",
        agent_card_route_opt={"exclude_from_auth": True, "card_tag": "support"},
    )
    try:
        assert service.task_store is task_store
        assert service.config.tenant_header == "X-Org-Tenant"
        assert service.config.agent_card_route_opt == {"exclude_from_auth": True, "card_tag": "support"}
        card = service.config.agent_card
        assert card is not None
        assert card.name == "support-agent"
        assert card.description == "Customer support specialist"
        assert [(iface.protocol_binding, iface.protocol_version, iface.url) for iface in card.supported_interfaces] == [
            ("JSONRPC", "1.0", "https://agents.example.com/a2a/support"),
            ("HTTP+JSON", "1.0", "https://agents.example.com/a2a/support"),
        ]
        assert [(s.id, s.name) for s in card.skills] == [
            ("ops", "Operations"),
            ("refund-policy", "Refund Policy"),
            ("lookup_order", "Lookup Order"),
        ]
        assert card.skills[1].tags == ("billing", "refunds")

        task = await service.send_message(
            Message(
                message_id="msg-1",
                role="user",
                context_id="sess-9",
                parts=(TextPart(text="Where is order 42?"), DataPart(data={"order_id": "42"})),
            )
        )
        assert task.status.state == "completed"
        assert len(task.artifacts) == 1
        assert isinstance(task.artifacts[0].parts[0], TextPart)
        assert task.artifacts[0].parts[0].text == "Order 42 is shipped."
        assert len(provider.seen_messages) == 1
        user_msg = provider.seen_messages[0][0]
        assert "Where is order 42?" in user_msg.text_content
        assert '"order_id":"42"' in user_msg.text_content
    finally:
        await service.aclose()


@pytest.mark.parametrize("enable_rest", [True, False])
async def test_agent_to_a2a_enable_rest_toggle(enable_rest: bool) -> None:
    """agent_to_a2a includes HTTP+JSON in supported_interfaces only when enable_rest is True."""
    agent = Agent(name="rest-toggle-agent", description="Rest toggle check")
    service = agent_to_a2a(
        agent,
        path="/a2a/toggle",
        base_url="https://agents.example.com",
        model_provider=_StaticModelProvider("ok"),
        enable_rest=enable_rest,
    )
    try:
        assert service.config.enable_rest is enable_rest
        card = service.config.agent_card
        assert card is not None
        expected = [
            ("JSONRPC", "1.0", "https://agents.example.com/a2a/toggle"),
        ]
        if enable_rest:
            expected.append(("HTTP+JSON", "1.0", "https://agents.example.com/a2a/toggle"))
        assert [
            (iface.protocol_binding, iface.protocol_version, iface.url) for iface in card.supported_interfaces
        ] == expected
    finally:
        await service.aclose()


async def test_agent_to_a2a_agent_group_deduplication_and_context_builders() -> None:
    """agent_to_a2a deduplicates skills across AgentGroup members and supports sync/async context_builder."""

    @tool(name="shared_search", description="First search")
    def search_one(q: str) -> str:
        return q

    @tool(name="shared_search", description="Second search")
    def search_two(q: str) -> str:
        return q

    @tool(name="summarize", description="Summarize findings")
    def summarize(text: str) -> str:
        return text

    group = AgentGroup(
        name="research-team",
        agents=(
            Agent(
                name="researcher",
                tools=(search_one,),
                skills=(AgentSkill(id="web", name="Web Research", description="Search web"),),
            ),
            Agent(
                name="writer",
                tools=(search_two, summarize),
                skills=(AgentSkill(id="web", name="Duplicate Web", description="Ignored"),),
            ),
        ),
    )

    sync_provider = _StaticModelProvider("Sync reply")

    def sync_builder(ctx: AgentContext | None, msg: Message) -> AgentContext:
        _ = ctx
        return AgentContext(CallerIdentity(user_id=f"sync:{msg.message_id}", tenant_id="acme", auth_scheme="jwt"))

    async_provider = _StaticModelProvider("Async reply")

    async def async_builder(ctx: AgentContext | None, msg: Message) -> AgentContext:
        _ = ctx
        return AgentContext(CallerIdentity(user_id=f"async:{msg.message_id}", tenant_id="beta", auth_scheme="jwt"))

    sync_service = agent_to_a2a(group, model_provider=sync_provider, context_builder=sync_builder)
    async_service = agent_to_a2a(group, model_provider=async_provider, context_builder=async_builder)
    try:
        card = sync_service.config.agent_card
        assert card is not None
        assert card.name == "research-team"
        assert card.supported_interfaces == ()
        assert [(s.id, s.name) for s in card.skills] == [
            ("web", "Web Research"),
            ("shared_search", "shared_search"),
            ("summarize", "summarize"),
        ]

        await sync_service.send_message(Message(message_id="m-sync", role="user", parts=(TextPart(text="Find docs"),)))
        assert sync_provider.seen_contexts[0] is not None
        assert sync_provider.seen_contexts[0].identity.user_id == "sync:m-sync"
        assert sync_provider.seen_contexts[0].identity.tenant_id == "acme"

        await async_service.send_message(
            Message(message_id="m-async", role="user", parts=(TextPart(text="Draft report"),))
        )
        assert async_provider.seen_contexts[0] is not None
        assert async_provider.seen_contexts[0].identity.user_id == "async:m-async"
        assert async_provider.seen_contexts[0].identity.tenant_id == "beta"
    finally:
        await sync_service.aclose()
        await async_service.aclose()


@pytest.mark.parametrize(
    ("turn_status", "expected_state"),
    [
        ("confirmation_required", "input-required"),
        ("error", "failed"),
        ("budget_exceeded", "failed"),
        ("cancelled", "canceled"),
    ],
)
async def test_agent_to_a2a_maps_non_completed_turn_statuses(turn_status: Any, expected_state: str) -> None:
    """agent_to_a2a maps confirmation_required to input-required and failure/cancel states accurately."""
    ticket = (
        ConfirmationTicket(token="tok-123", call_id="call-1", tool_name="delete_db", arguments={})
        if turn_status == "confirmation_required"
        else None
    )
    stub_runtime = _StubRuntime(
        TurnResponse(
            turn_id="t-1",
            session_id="s-1",
            agent_name="guard-agent",
            text="Awaiting confirmation" if turn_status == "confirmation_required" else "",
            status=turn_status,
            confirmation_ticket=ticket,
        )
    )
    agent = Agent(name="guard-agent")
    service = agent_to_a2a(agent, runtime=stub_runtime)
    try:
        task = await service.send_message(
            Message(message_id="msg-status", role="user", context_id="s-1", parts=(TextPart(text="Proceed"),))
        )
        assert task.status.state == expected_state
        assert stub_runtime.requests[0].session_id == "s-1"
        assert stub_runtime.requests[0].turn_id == task.task_id
        if turn_status == "confirmation_required":
            assert task.status.message is not None
            assert task.status.message.metadata == {"confirmation_token": "tok-123"}
    finally:
        await service.aclose()


async def test_agent_to_mcp_registers_controllers_skills_and_deduplicated_tools() -> None:
    """agent_to_mcp registers SkillController/PromptController entries, SkillCatalog, and deduplicated tools."""

    @tool(name="check_health", description="Agent duplicate of controller tool")
    def duplicate_health() -> str:
        return "agent-dup"

    @tool(name="echo_msg", description="Echo message")
    def echo_msg(text: str) -> str:
        return f"echo:{text}"

    @tool(name="echo_msg", description="Second agent duplicate echo")
    def duplicate_echo(text: str) -> str:
        return f"dup:{text}"

    skill_a = Skill.build("deploy", "Deployment checklist", body="Step 1")
    skill_b = Skill.build("deploy", "Duplicate deployment checklist", body="Step 2")

    group = AgentGroup(
        name="platform-team",
        agents=(
            Agent(
                name="sre",
                description="SRE agent",
                tools=(duplicate_health, echo_msg),
                skills=(_OpsSkillController, skill_a),
            ),
            Agent(
                name="scribe",
                tools=(duplicate_echo,),
                skills=(_NotesPromptController(), skill_b),
            ),
        ),
    )

    core = agent_to_mcp(group, path="/mcp/platform")
    try:
        assert core.config.server_name == "platform-team"
        assert core.config.path == "/mcp/platform"
        assert [t.name for t in core.registry.list_tools()] == ["check_health", "echo_msg"]
        health_tool = core.registry.get_tool("check_health")
        assert health_tool is not None
        assert await health_tool.invoke({}) == "healthy"
        echo_tool = core.registry.get_tool("echo_msg")
        assert echo_tool is not None
        assert await echo_tool.invoke({"text": "ok"}) == "echo:ok"
        assert sorted(p.name for p in core.registry.list_prompts()) == ["incident_brief", "notes_daily"]
        assert core.skill_catalog is not None
        loaded = core.skill_catalog.get_skill("deploy")
        assert loaded is not None
        assert loaded.body == "Step 1"
    finally:
        await core.aclose()


async def test_agent_to_mcp_uses_explicit_config_and_skill_catalog() -> None:
    """agent_to_mcp preserves explicit MCPConfig and populates a caller-provided SkillCatalog."""
    existing_catalog = SkillCatalog((Skill.build("base", "Base skill", body="Base"),))
    extra_skill = Skill.build("extra", "Extra skill", body="Extra")
    agent = Agent(name="solo", description="Solo agent", skills=(extra_skill,))
    custom_cfg = MCPConfig(server_name="custom-srv", path="/custom")

    core = agent_to_mcp(agent, config=custom_cfg, skill_catalog=existing_catalog)
    try:
        assert core.config is custom_cfg
        assert core.skill_catalog is existing_catalog
        assert sorted(s.name for s in existing_catalog.list_skills()) == ["base", "extra"]
    finally:
        await core.aclose()


async def test_mcp_to_tools_filters_app_only_for_core_and_remote_clients() -> None:
    """mcp_to_tools filters SEP-1865 app-only tools unless include_app_only=True and unpacks remote results."""
    core = MCPCore()

    @tool(name="public_calc", description="Visible model tool")
    def public_calc(x: int) -> int:
        return x * 2

    @tool(
        name="ui_widget_action",
        description="App-only UI action",
        meta={"ui": {"resourceUri": "ui://widget", "visibility": ["app"]}},
    )
    def ui_widget_action() -> str:
        return "ui"

    @tool(name="a2a_private", description="A2A only tool", exposure=("a2a",))
    def a2a_private() -> str:
        return "a2a"

    core.registry.register_tool(public_calc)
    core.registry.register_tool(ui_widget_action)
    core.registry.register_tool(a2a_private)

    try:
        default_core_tools = mcp_to_tools(core)
        assert [t.name for t in default_core_tools] == ["public_calc"]
        all_core_tools = mcp_to_tools(core, include_app_only=True)
        assert [t.name for t in all_core_tools] == ["public_calc", "ui_widget_action"]
    finally:
        await core.aclose()

    remote = _FakeRemoteMCPClient(
        pages=[],
        responses={
            "sum_values": {"structuredContent": {"total": 7}, "content": [{"type": "text", "text": "7"}]},
            "greet": {"content": [{"type": "text", "text": "Hello Ada"}]},
            "multi_text": {"content": [{"type": "text", "text": "line 1"}, {"type": "text", "text": "line 2"}]},
            "failing": {"isError": True, "content": [{"type": "text", "text": "bad input"}]},
            "app_only": {"content": [{"type": "text", "text": "hidden"}]},
        },
    )
    descriptors = [
        {
            "name": "sum_values",
            "title": "Sum Values",
            "description": "Add values",
            "inputSchema": {"type": "object", "properties": {"a": {"type": "integer"}, "b": {"type": "integer"}}},
            "outputSchema": {"type": "object", "properties": {"total": {"type": "integer"}}},
            "annotations": {"readOnlyHint": True, "idempotentHint": True},
        },
        {"name": "greet", "description": "Greet a person", "inputSchema": {"type": "object", "properties": {}}},
        {"name": "multi_text", "description": "Multiple text blocks"},
        {"name": "failing", "description": "Returns tool error"},
        {
            "name": "app_only",
            "description": "App frame only",
            "_meta": {"ui": {"resourceUri": "ui://panel", "visibility": ["app"]}},
        },
    ]

    visible = mcp_to_tools(remote, tools=descriptors)
    assert [t.name for t in visible] == ["sum_values", "greet", "multi_text", "failing"]
    sum_tool = visible[0]
    assert sum_tool.title == "Sum Values"
    assert sum_tool.output_schema is None
    assert sum_tool.spec.annotations.read_only is True
    assert sum_tool.spec.annotations.idempotent is True

    visible_with_schema = mcp_to_tools(remote, tools=descriptors, include_output_schema=True)
    assert visible_with_schema[0].output_schema == {"type": "object", "properties": {"total": {"type": "integer"}}}

    assert await sum_tool.invoke({"a": 3, "b": 4}) == {"total": 7}
    assert await visible[1].invoke({"who": "Ada"}) == "Hello Ada"
    assert await visible[2].invoke({}) == "line 1\nline 2"
    assert await visible[3].invoke({}) == {"isError": True, "content": [{"type": "text", "text": "bad input"}]}
    assert remote.calls == [
        ("sum_values", {"a": 3, "b": 4}),
        ("greet", {"who": "Ada"}),
        ("multi_text", {}),
        ("failing", {}),
    ]

    with_app = mcp_to_tools(remote, tools=descriptors, include_app_only=True)
    assert [t.name for t in with_app] == ["sum_values", "greet", "multi_text", "failing", "app_only"]
    assert with_app[-1].meta == {"ui": {"resourceUri": "ui://panel", "visibility": ["app"]}}
    assert await with_app[-1].invoke({}) == "hidden"


async def test_discover_mcp_tools_paginates_client_and_connects_by_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """discover_mcp_tools lists tools from an existing client or URL string and invokes them."""
    fake_client = _FakeRemoteMCPClient(
        pages=[
            {
                "tools": [{"name": "page_one", "description": "First page"}],
                "nextCursor": "1",
            },
            {
                "tools": [
                    {"name": "page_two", "description": "Second page"},
                    {
                        "name": "hidden_app",
                        "description": "App only",
                        "_meta": {"ui": {"visibility": ["app"]}},
                    },
                ],
            },
        ],
        responses={
            "page_one": {"content": [{"type": "text", "text": "one"}]},
            "page_two": {"structuredContent": {"page": 2}},
        },
    )

    tools_from_client = await discover_mcp_tools(cast("MCPStreamableHttpClient", fake_client))
    assert [t.name for t in tools_from_client] == ["page_one", "page_two"]
    assert fake_client.list_cursors == [None, "1"]
    assert await tools_from_client[0].invoke({}) == "one"
    assert await tools_from_client[1].invoke({}) == {"page": 2}

    seen_auth: list[str | None] = []
    server_core = MCPCore(config=MCPConfig(server_name="wire-mcp", hide_app_only_tools=False))

    @tool(name="remote_ping", description="Ping remote MCP")
    def remote_ping(msg: str) -> dict[str, str]:
        return {"pong": msg}

    @tool(
        name="remote_app_only",
        description="App only remote tool",
        meta={"ui": {"resourceUri": "ui://panel", "visibility": ["app"]}},
    )
    def remote_app_only() -> str:
        return "app"

    server_core.registry.register_resource(
        ResourceEntry(uri="ui://panel", name="panel", description="UI panel", mimeType=UI_MIME_TYPE)
    )
    server_core.registry.register_tool(remote_ping)
    server_core.registry.register_tool(remote_app_only)

    async def in_process_transport(url: str, headers: dict[str, str], body: bytes) -> tuple[int, dict[str, str], bytes]:
        _ = url
        lower = {k.lower(): v for k, v in headers.items()}
        seen_auth.append(lower.get("authorization"))
        resp = await server_core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=headers, body=body))
        return resp.status, resp.headers, resp.body

    ui_caps = {"extensions": {"io.modelcontextprotocol/ui": {"mimeTypes": [UI_MIME_TYPE]}}}
    created_clients: list[MCPStreamableHttpClient] = []

    def _client_factory(
        base_url: str,
        *,
        bearer_token: str | None = None,
        timeout_s: float = 30.0,
        include_output_schema: bool = False,
        max_output_schema_chars: int = MAX_OUTPUT_SCHEMA_CHARS,
    ) -> MCPStreamableHttpClient:
        client = MCPStreamableHttpClient(
            base_url,
            bearer_token=bearer_token,
            timeout_s=timeout_s,
            transport=in_process_transport,
            client_capabilities=ui_caps,
            include_output_schema=include_output_schema,
            max_output_schema_chars=max_output_schema_chars,
        )
        created_clients.append(client)
        return client

    monkeypatch.setattr(bridges_mcp_mod, "MCPStreamableHttpClient", _client_factory)

    try:
        url_tools = await discover_mcp_tools("https://mcp.example.test/mcp", bearer_token="secret-tok", timeout_s=15.0)
        assert len(created_clients) == 1
        assert created_clients[0].base_url == "https://mcp.example.test/mcp"
        assert created_clients[0].bearer_token == "secret-tok"
        assert created_clients[0].timeout_s == 15.0
        assert [t.name for t in url_tools] == ["remote_ping"]
        assert await url_tools[0].invoke({"msg": "hello"}) == {"pong": "hello"}
        assert seen_auth == ["Bearer secret-tok", "Bearer secret-tok"]

        async with MCPStreamableHttpClient(
            "https://mcp.example.test/mcp",
            bearer_token="secret-tok",
            transport=in_process_transport,
            client_capabilities=ui_caps,
        ) as client:
            all_tools = await discover_mcp_tools(client, include_app_only=True)
            assert [t.name for t in all_tools] == ["remote_app_only", "remote_ping"]
    finally:
        for created in created_clients:
            await created.aclose()
        await server_core.aclose()


async def test_discover_mcp_tools_stops_on_oscillating_cursors_page_cap_and_closes_owned_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """discover_mcp_tools terminates on oscillating cursors, enforces page cap, and exposes cleanup for URL clients."""

    class _OscillatingCursorClient:
        def __init__(self) -> None:
            self.seen_cursors: list[str | None] = []
            self.closed = False

        async def list_tools(
            self,
            cursor: str | None = None,
            *,
            include_output_schema: bool | None = None,
        ) -> dict[str, Any]:
            _ = include_output_schema
            self.seen_cursors.append(cursor)
            if cursor is None:
                return {"tools": [{"name": "t0", "description": "Zero"}], "nextCursor": "a"}
            if cursor == "a":
                return {"tools": [{"name": "t1", "description": "One"}], "nextCursor": "b"}
            return {"tools": [{"name": "t2", "description": "Two"}], "nextCursor": "a"}

        async def aclose(self) -> None:
            self.closed = True

    oscillating = _OscillatingCursorClient()
    discovered = await discover_mcp_tools(cast("MCPStreamableHttpClient", oscillating))
    assert [t.name for t in discovered] == ["t0", "t1", "t2"]
    assert oscillating.seen_cursors == [None, "a", "b"]
    await discovered.aclose()
    assert oscillating.closed is False

    class _RunawayCursorClient:
        def __init__(self) -> None:
            self.calls = 0

        async def list_tools(
            self,
            cursor: str | None = None,
            *,
            include_output_schema: bool | None = None,
        ) -> dict[str, Any]:
            _ = cursor, include_output_schema
            self.calls += 1
            return {
                "tools": [{"name": f"t_{self.calls}", "description": "Paged"}],
                "nextCursor": f"cursor-{self.calls}",
            }

    monkeypatch.setattr(bridges_mcp_mod, "_MAX_DISCOVERY_PAGES", 3)
    runaway = _RunawayCursorClient()
    capped = await discover_mcp_tools(cast("MCPStreamableHttpClient", runaway))
    assert runaway.calls == 3
    assert [t.name for t in capped] == ["t_1", "t_2", "t_3"]

    created: list[Any] = []

    class _OwnedFakeClient:
        def __init__(
            self,
            base_url: str,
            *,
            bearer_token: str | None = None,
            timeout_s: float = 30.0,
            include_output_schema: bool = False,
            max_output_schema_chars: int = MAX_OUTPUT_SCHEMA_CHARS,
        ) -> None:
            _ = base_url, bearer_token, timeout_s, include_output_schema, max_output_schema_chars
            self.closed_count = 0
            created.append(self)

        async def list_tools(
            self,
            cursor: str | None = None,
            *,
            include_output_schema: bool | None = None,
        ) -> dict[str, Any]:
            _ = cursor, include_output_schema
            if len(created) == 1:
                return {"tools": [{"name": "owned_tool", "description": "Owned"}]}
            return {"tools": []}

        async def aclose(self) -> None:
            self.closed_count += 1

    monkeypatch.setattr(bridges_mcp_mod, "MCPStreamableHttpClient", _OwnedFakeClient)

    async with await discover_mcp_tools("https://mcp.example.test/mcp") as owned_tools:
        assert [t.name for t in owned_tools] == ["owned_tool"]
        assert created[0].closed_count == 0
    assert created[0].closed_count == 1
    await owned_tools.aclose()
    assert created[0].closed_count == 1

    empty_tools = await discover_mcp_tools("https://mcp.example.test/mcp")
    assert empty_tools == []
    assert created[1].closed_count == 1


class _ScriptedToolProvider:
    def __init__(self) -> None:
        self._step = 0

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[ModelDelta]:
        _ = messages, tools, system_instruction, context
        self._step += 1
        if self._step == 1:
            yield ModelDelta(event_type="delta", text="Thinking...")
            yield ModelDelta(
                event_type="tool_call",
                call_id="c-1",
                tool_name="ping_tool",
                arguments={"msg": "hi"},
            )
        else:
            yield ModelDelta(event_type="delta", text="Final answer")


class _MultimodalStreamRuntime(AgentRuntime):
    async def stream_turn(
        self,
        request: TurnRequest,
        *,
        context: AgentContext | None = None,
        on_complete: Callable[[TurnResponse], Any] | None = None,
        extra_tools: Sequence[Tool] = (),
        approval_handler: ToolApprovalHandler | None = None,
    ) -> AsyncGenerator[AgentStreamFrame]:
        _ = context, extra_tools, approval_handler
        response = TurnResponse(
            turn_id=request.turn_id or "turn-mm",
            session_id=request.session_id or "sess-mm",
            agent_name="mm-agent",
            text="See attached",
            messages=(
                AgentMessage(
                    role="assistant",
                    content=(
                        ProviderTextPart(text="See attached"),
                        BinaryPart(data=b"png-bytes", mime_type="image/png"),
                        BinaryPart(data=b"wav-bytes", mime_type="audio/wav"),
                        BinaryPart(data=b"raw-bytes", mime_type="application/octet-stream"),
                        FileUriPart(
                            uri="https://cdn.example.com/chart.pdf",
                            mime_type="application/pdf",
                            filename="chart.pdf",
                        ),
                    ),
                ),
            ),
            status="completed",
        )
        if on_complete is not None:
            await on_complete(response)
        yield AgentStreamFrame(turn_id=response.turn_id, event_type="done", agent_name=response.agent_name)


@pytest.mark.parametrize("target_kind", ["agent", "group", "multimodal"])
async def test_agent_to_mcp_single_tool_mode_progress_and_multimodal(target_kind: str) -> None:
    """agent_to_mcp keeps catalog default, validates mode, and exposes tool mode with progress & multimodal blocks."""

    @tool(name="ping_tool", description="Ping")
    def ping_tool(msg: str) -> str:
        return f"pong:{msg}"

    solo = Agent(name="solo_agent", description="Solo assistant", tools=(ping_tool,))
    with pytest.raises(ValueError, match="Unknown agent_to_mcp mode"):
        agent_to_mcp(solo, mode=cast("Any", "invalid"))

    catalog_core = agent_to_mcp(solo)
    assert [t.name for t in catalog_core.registry.list_tools()] == ["ping_tool"]
    await catalog_core.aclose()

    if target_kind == "agent":
        core = agent_to_mcp(
            solo,
            mode="tool",
            tool_name="run_solo",
            model_provider=_ScriptedToolProvider(),
        )
        expected_tool = "run_solo"
    elif target_kind == "group":
        group = AgentGroup(name="team_group", agents=(solo,))
        core = agent_to_mcp(
            group,
            mode="tool",
            model_provider=_ScriptedToolProvider(),
        )
        expected_tool = "team_group"
    else:
        core = agent_to_mcp(
            solo,
            mode="tool",
            runtime=_MultimodalStreamRuntime(agent=solo),
        )
        expected_tool = "solo_agent"

    try:
        assert [t.name for t in core.registry.list_tools()] == [expected_tool]
        tool_obj = core.registry.get_tool(expected_tool)
        assert tool_obj is not None
        progress_events: list[dict[str, Any]] = []

        async def _collect_progress(payload: dict[str, Any]) -> None:
            progress_events.append(payload)

        ctx = AgentContext(progress_reporter=ProgressReporter(callback=_collect_progress, progress_token="tok-prog"))
        result = await tool_obj.invoke({"prompt": "Run task"}, context=ctx)
        assert isinstance(result, ToolCallOutput)
        if target_kind == "multimodal":
            assert result.content[0] == TextContent(text="See attached")
            assert result.content[1] == BlobContent(
                type="image",
                data=base64.b64encode(b"png-bytes").decode("ascii"),
                mimeType="image/png",
            )
            assert result.content[2] == BlobContent(
                type="audio",
                data=base64.b64encode(b"wav-bytes").decode("ascii"),
                mimeType="audio/wav",
            )
            assert result.content[3] == BlobContent(
                type="blob",
                data=base64.b64encode(b"raw-bytes").decode("ascii"),
                mimeType="application/octet-stream",
            )
            assert result.content[4] == ResourceLinkContent(
                uri="https://cdn.example.com/chart.pdf",
                name="chart.pdf",
                description="application/pdf",
            )
        else:
            messages = [ev.get("message", "") for ev in progress_events]
            assert any(m.startswith("step") for m in messages)
            assert "tool_call:ping_tool" in messages
            assert "tool_result:ping_tool" in messages
            assert "done" in messages
            assert result.content[0] == TextContent(text="Thinking...Final answer")
            assert result.structuredContent is not None
            assert result.structuredContent["status"] == "completed"
    finally:
        await core.aclose()


@pytest.mark.parametrize("use_existing_engine", [False, True])
async def test_workflow_to_mcp_progress_request_input_pause_and_resume(use_existing_engine: bool) -> None:
    """workflow_to_mcp emits per-run progress, handles RequestInput pause/resume, multimodal outputs, and errors."""

    @node(name="ask_approval")
    async def ask_approval(ctx: WorkflowContext, value: Any) -> Any:
        if "int-1" not in ctx.resume_inputs:
            return RequestInput(interrupt_id="int-1", message="Approve?", payload={"value": value})
        return {"approved": ctx.resume_inputs["int-1"]}

    @node(name="produce_output")
    async def produce_output(ctx: WorkflowContext, value: Any) -> Any:
        _ = ctx, value
        return [
            ProviderTextPart(text="Workflow done"),
            BinaryPart(data=b"wf-img", mime_type="image/png"),
            FileUriPart(uri="https://cdn.example.com/out.txt", filename="out.txt"),
        ]

    wf = Workflow(
        name="approval_flow",
        edges=(Edge(source=ask_approval, target=produce_output),),
    )
    engine = WorkflowEngine() if use_existing_engine else None
    core = workflow_to_mcp(wf, engine=engine, tool_name="run_approval_flow")
    try:
        wf_tool = core.registry.get_tool("run_approval_flow")
        assert wf_tool is not None
        progress_events: list[dict[str, Any]] = []

        async def _on_progress(payload: dict[str, Any]) -> None:
            progress_events.append(payload)

        ctx = AgentContext(progress_reporter=ProgressReporter(callback=_on_progress, progress_token="wf-tok"))
        paused = await wf_tool.invoke({"input": "draft"}, context=ctx)
        assert isinstance(paused, ToolCallOutput)
        assert paused.isError is False
        assert paused.structuredContent is not None
        assert paused.structuredContent["status"] == "paused"
        run_id = paused.structuredContent["run_id"]
        assert paused.structuredContent["pending_interrupts"][0]["interrupt_id"] == "int-1"
        assert any(ev.get("message") == "ask_approval:paused" for ev in progress_events)

        resumed = await wf_tool.invoke(
            {"run_id": run_id, "interrupt_id": "int-1", "response": True},
            context=ctx,
        )
        assert isinstance(resumed, ToolCallOutput)
        assert resumed.isError is False
        assert resumed.content[0] == TextContent(text="Workflow done")
        assert isinstance(resumed.content[1], BlobContent)
        assert resumed.content[1].type == "image"
        assert resumed.content[2] == ResourceLinkContent(
            uri="https://cdn.example.com/out.txt",
            name="out.txt",
            description=None,
        )
        assert any(ev.get("message") == "produce_output:completed" for ev in progress_events)
    finally:
        await core.aclose()

    @node(name="explode")
    async def explode(ctx: WorkflowContext, value: Any) -> Any:
        _ = ctx, value
        raise RuntimeError("boom")

    failing_wf = Workflow(name="failing_flow", nodes=(explode,))
    failing_core = workflow_to_mcp(failing_wf)
    try:
        fail_tool = failing_core.registry.get_tool("failing_flow")
        assert fail_tool is not None
        fail_res = await fail_tool.invoke({})
        assert isinstance(fail_res, ToolCallOutput)
        assert fail_res.isError is True
    finally:
        await failing_core.aclose()


async def test_acp_to_tools_shields_close_session_on_cancellation() -> None:
    """Cancelling an ephemeral acp_to_tools call still completes client.close_session under shield_cleanup."""
    prompt_started = asyncio.Event()
    never_done = asyncio.Event()
    closed_sessions: list[str] = []

    class _FakeACPClient:
        async def new_session(self, cwd: str) -> dict[str, str]:
            _ = cwd
            return {"sessionId": "ephemeral-1"}

        async def prompt(self, session_id: str, prompt: str, *, on_update: Any = None) -> dict[str, str]:
            _ = session_id, prompt, on_update
            prompt_started.set()
            await never_done.wait()
            return {"stopReason": "end_turn"}

        async def close_session(self, session_id: str) -> None:
            loop = asyncio.get_running_loop()
            tick: asyncio.Future[None] = loop.create_future()
            loop.call_soon(tick.set_result, None)
            await tick
            closed_sessions.append(session_id)

    tools = acp_to_tools(cast("Any", _FakeACPClient()), cwd="/repo")
    task = asyncio.create_task(tools[0].invoke({"prompt": "work"}))
    await prompt_started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert closed_sessions == ["ephemeral-1"]
