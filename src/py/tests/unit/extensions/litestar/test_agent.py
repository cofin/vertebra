"""Unit tests for the Litestar AgentPlugin host adapter."""

from collections.abc import AsyncIterator, Sequence
from types import SimpleNamespace
from typing import Any

import pytest
from a2a.server.agent_execution import AgentExecutor
from a2a.types import AgentCapabilities as ProtoAgentCapabilities
from a2a.types import AgentCard as ProtoAgentCard
from a2a.types import AgentInterface as ProtoAgentInterface
from litestar import Litestar, get
from litestar.testing import TestClient
from litestar_mcp import A2AConfig as LitestarA2AConfig
from litestar_mcp import LitestarA2A, LitestarMCP
from litestar_mcp import MCPConfig as LitestarMCPConfig

from vertebra.agent.a2a import A2AConfig, FileUriPolicy
from vertebra.agent.agents import AgentMessage
from vertebra.agent.confirmation import CacheConfirmationStore
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.hooks import BaseRuntimeHook
from vertebra.agent.mcp import MCPConfig
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.agent.runtime import AgentRuntime, GenerationOptions, ModelDelta
from vertebra.agent.sessions import BufferedSessionStore, MemorySessionStore
from vertebra.agent.workflow import Edge, Workflow, WorkflowContext, node
from vertebra.agent.workflow_store import CacheWorkflowCheckpointStore
from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.extensions.litestar.agent import on_litestar_app_init
from vertebra.extensions.litestar.mcp import create_mcp_plugin


@pytest.mark.anyio
@pytest.mark.parametrize("mcp_mode", ["disabled", "real_litestar_mcp", "duck_typed_writable", "duck_typed_readonly"])
async def test_litestar_agent_extension_forwards_hooks_options_and_shutdown(mcp_mode: str) -> None:
    """on_litestar_app_init registers shutdown hooks without MCP, populates state, and duck-types litestar-mcp."""
    events: list[str] = []

    class TrackingHook(BaseRuntimeHook):
        def __init__(self, name: str) -> None:
            self.name = name

    class TrackingProvider:
        async def aclose(self) -> None:
            events.append("provider:aclose")

        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            yield ModelDelta(event_type="delta", text="ok")

    class TrackingBufferedStore(BufferedSessionStore):
        async def flush(self, session_id: str | None = None, *, owner: str | None = None) -> None:
            events.append("session_store:flush")
            await super().flush(session_id, owner=owner)

    @node
    async def step_one(ctx: WorkflowContext, seed: Any) -> str:
        return f"done:{seed}"

    @node
    async def step_two(ctx: WorkflowContext, prior: str) -> str:
        return prior

    wf = Workflow("litestar_wf", (Edge(source=step_one, target=step_two),))
    wf_cache = AsyncCacheStore("memory://", key_prefix="vtb:test:ls_wf:")
    confirm_cache = SyncCacheStore("memory://")
    wf_store = CacheWorkflowCheckpointStore(wf_cache, key_prefix="vtb:test:ls_wf:")
    confirm_store = CacheConfirmationStore(confirm_cache)
    backing_sessions = MemorySessionStore()
    buffered_sessions = TrackingBufferedStore(backing_sessions)

    hook_primary = TrackingHook("primary")
    hook_mcp = TrackingHook("mcp")
    provider = TrackingProvider()

    @get("/ping", opt={"mcp_tool": "ping_tool"})
    async def ping_handler() -> dict[str, str]:
        """Health ping tool."""
        return {"status": "ok"}

    class DuckTypedWritableMCP(LitestarMCP):
        def __init__(self) -> None:
            super().__init__(LitestarMCPConfig(name="duck-mcp", tasks=False))
            self.hooks: list[Any] = [hook_mcp]
            self.generation_options: GenerationOptions | None = GenerationOptions(temperature=0.3, max_tokens=64)
            self.service_tier: str | None = "priority"

    class DuckTypedReadOnlyMCP(LitestarMCP):
        def __init__(self) -> None:
            super().__init__(LitestarMCPConfig(name="duck-ro-mcp", tasks=False))
            self._hooks: tuple[Any, ...] = (hook_mcp,)
            self.runtime = SimpleNamespace(
                hooks=[],
                generation_options=GenerationOptions(temperature=0.5),
                service_tier="flex",
            )

        @property
        def hooks(self) -> tuple[Any, ...]:
            return self._hooks

    try:
        mcp_cfg = None if mcp_mode == "disabled" else MCPConfig(server_name="litestar-agent-mcp")
        plugin = AgentPlugin(
            AgentPluginConfig(
                mcp=mcp_cfg,
                runtime=AgentRuntime(model_provider=provider),
                session_store=buffered_sessions,
                hooks=(hook_primary,),
                workflows=(wf,),
                workflow_store=wf_store,
                confirmation_store=confirm_store,
            )
        )
        await buffered_sessions.save("anonymous", "ls-sess", [AgentMessage(role="user", content="hello")])

        if mcp_mode == "disabled":
            plugins: list[Any] = [plugin]
            host_mcp: Any = None
        elif mcp_mode == "real_litestar_mcp":
            host_mcp = create_mcp_plugin(name="litestar-agent-mcp", enable_tasks=False)
            plugins = [host_mcp, plugin]
        elif mcp_mode == "duck_typed_writable":
            host_mcp = DuckTypedWritableMCP()
            plugins = [host_mcp, plugin]
        else:
            host_mcp = DuckTypedReadOnlyMCP()
            plugins = [host_mcp, plugin]

        app = Litestar(route_handlers=[ping_handler], plugins=plugins)
        assert app.on_shutdown.count(plugin.chat_controller.aclose) == 1
        assert app.on_shutdown.count(plugin.runtime.aclose) == 1
        assert app.on_shutdown.index(plugin.chat_controller.aclose) < app.on_shutdown.index(plugin.runtime.aclose)

        on_litestar_app_init(plugin, SimpleNamespace(on_shutdown=app.on_shutdown, state={}))
        assert app.on_shutdown.count(plugin.chat_controller.aclose) == 1
        assert app.on_shutdown.count(plugin.runtime.aclose) == 1

        assert app.state["workflow_store"] is wf_store
        assert app.state["workflow_engine"] is plugin.workflow_engine
        assert app.state["confirmation_store"] is confirm_store

        if mcp_mode in ("duck_typed_writable", "duck_typed_readonly"):
            assert plugin.runtime.hooks == (hook_primary, hook_mcp)
            assert app.state["agent_hooks"] == (hook_primary, hook_mcp)
            assert app.state["agent_generation_options"] is not None
            if mcp_mode == "duck_typed_writable":
                assert host_mcp.hooks == [hook_mcp, hook_primary]
                assert app.state["agent_service_tier"] == "priority"
            else:
                assert host_mcp.runtime.hooks == [hook_primary, hook_mcp]
                assert app.state["agent_service_tier"] == "flex"
        else:
            assert plugin.runtime.hooks == (hook_primary,)
            assert app.state["agent_hooks"] == (hook_primary,)

        with TestClient(app=app) as client:
            resp = client.get("/ping")
            assert resp.status_code == 200

        assert events == ["session_store:flush", "provider:aclose"]
        flushed = await backing_sessions.load("anonymous", "ls-sess")
        assert flushed is not None
        assert [m.content for m in flushed] == ["hello"]
    finally:
        await wf_cache.aclose()
        confirm_cache.close()


@pytest.mark.parametrize("use_custom_policy", [False, True], ids=["default-fail-closed", "custom-allow-prefixes"])
def test_litestar_extension_forwards_a2a_file_uri_policy(use_custom_policy: bool) -> None:
    """on_litestar_app_init records a2a_file_uri_policy in app state and forwards it to duck-typed LitestarA2A."""
    policy = FileUriPolicy.allow_prefixes("https://cdn.example.com/") if use_custom_policy else None
    a2a_cfg = A2AConfig(file_uri_policy=policy)

    class NoopExecutor(AgentExecutor):
        async def execute(self, context: Any, event_queue: Any) -> None:
            return None

        async def cancel(self, context: Any, event_queue: Any) -> None:
            return None

    class DuckTypedWritableA2A(LitestarA2A):
        def __init__(self) -> None:
            super().__init__(
                ProtoAgentCard(
                    name="host-agent",
                    description="host",
                    version="1.0",
                    capabilities=ProtoAgentCapabilities(),
                    default_input_modes=["text/plain"],
                    default_output_modes=["text/plain"],
                    supported_interfaces=[
                        ProtoAgentInterface(
                            url="https://agents.example.com/host-a2a",
                            protocol_binding="JSONRPC",
                            protocol_version="1.0",
                        )
                    ],
                ),
                NoopExecutor(),
                LitestarA2AConfig(
                    path="/host-a2a",
                    agent_card_path="/.well-known/host-agent-card.json",
                    enable_http_json=False,
                ),
            )
            self.file_uri_policy: FileUriPolicy | None = None

    class DuckTypedReadOnlyA2A(LitestarA2A):
        def __init__(self) -> None:
            super().__init__(
                ProtoAgentCard(
                    name="ro-agent",
                    description="ro",
                    version="1.0",
                    capabilities=ProtoAgentCapabilities(),
                    default_input_modes=["text/plain"],
                    default_output_modes=["text/plain"],
                    supported_interfaces=[
                        ProtoAgentInterface(
                            url="https://agents.example.com/ro-a2a",
                            protocol_binding="JSONRPC",
                            protocol_version="1.0",
                        )
                    ],
                ),
                NoopExecutor(),
                LitestarA2AConfig(
                    path="/ro-a2a",
                    agent_card_path="/.well-known/ro-agent-card.json",
                    enable_http_json=False,
                ),
            )

        @property
        def file_uri_policy(self) -> FileUriPolicy | None:
            return None

    host_writable = DuckTypedWritableA2A()
    host_readonly = DuckTypedReadOnlyA2A()
    plugin = AgentPlugin(AgentPluginConfig(mcp=None, a2a=a2a_cfg))

    @get("/health")
    async def health() -> dict[str, str]:
        """Health check."""
        return {"ok": "true"}

    app = Litestar(route_handlers=[health], plugins=[host_writable, host_readonly, plugin])
    expected_policy = policy if policy is not None else FileUriPolicy()
    assert app.state["a2a_file_uri_policy"] == expected_policy
    assert host_writable.file_uri_policy == expected_policy
    assert host_readonly.file_uri_policy is None
