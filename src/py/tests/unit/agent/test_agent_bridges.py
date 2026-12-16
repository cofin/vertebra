"""Unit tests for direct agent bridges (agent_to_a2a, agent_to_mcp, mcp_to_tools, discover_mcp_tools)."""

from collections.abc import AsyncIterator, Sequence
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
    CallerIdentity,
    MCPCore,
    ModelDelta,
    Tool,
    TurnRequest,
    TurnResponse,
    agent_to_a2a,
    agent_to_mcp,
    discover_mcp_tools,
    mcp_to_tools,
)
from vertebra.agent.a2a.models import AgentSkill, DataPart, Message, TextPart
from vertebra.agent.a2a.tasks import A2ATaskStore
from vertebra.agent.confirmation import ConfirmationTicket
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp.client import MCPStreamableHttpClient
from vertebra.agent.mcp.controllers import PromptController, SkillController, mcp_tool, prompt
from vertebra.agent.mcp.models import UI_MIME_TYPE, MCPConfig, MCPHttpRequest, PromptMessage, ResourceEntry, TextContent
from vertebra.agent.mcp.skills import Skill, SkillCatalog
from vertebra.agent.runtime import ToolApprovalHandler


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

    async def list_tools(self, cursor: str | None = None) -> dict[str, Any]:
        self.list_cursors.append(cursor)
        index = 0 if cursor is None else int(cursor)
        return self._pages[index]

    async def call_tool(self, name: str, arguments: dict[str, Any] | None = None) -> Any:
        args = dict(arguments or {})
        self.calls.append((name, args))
        return self._responses[name]


def test_bridge_exports_present_in_bridges_and_agent_root() -> None:
    """All new direct bridge helpers are re-exported from vertebra.agent.bridges and vertebra.agent."""
    for symbol in ("agent_to_a2a", "agent_to_mcp", "mcp_to_tools", "discover_mcp_tools"):
        assert symbol in bridges_pkg.__all__
        assert symbol in agent_pkg.__all__
        assert getattr(bridges_pkg, symbol) is getattr(agent_pkg, symbol)


@pytest.mark.anyio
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
        assert "Where is order 42?" in user_msg.content
        assert '"order_id":"42"' in user_msg.content
    finally:
        await service.aclose()


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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
    assert sum_tool.output_schema == {"type": "object", "properties": {"total": {"type": "integer"}}}
    assert sum_tool.spec.annotations.read_only is True
    assert sum_tool.spec.annotations.idempotent is True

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


@pytest.mark.anyio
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
    ) -> MCPStreamableHttpClient:
        client = MCPStreamableHttpClient(
            base_url,
            bearer_token=bearer_token,
            timeout_s=timeout_s,
            transport=in_process_transport,
            client_capabilities=ui_caps,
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


@pytest.mark.anyio
async def test_discover_mcp_tools_stops_on_oscillating_cursors_page_cap_and_closes_owned_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """discover_mcp_tools terminates on oscillating cursors, enforces page cap, and exposes cleanup for URL clients."""

    class _OscillatingCursorClient:
        def __init__(self) -> None:
            self.seen_cursors: list[str | None] = []
            self.closed = False

        async def list_tools(self, cursor: str | None = None) -> dict[str, Any]:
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

        async def list_tools(self, cursor: str | None = None) -> dict[str, Any]:
            _ = cursor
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
        ) -> None:
            _ = base_url, bearer_token, timeout_s
            self.closed_count = 0
            created.append(self)

        async def list_tools(self, cursor: str | None = None) -> dict[str, Any]:
            _ = cursor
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
