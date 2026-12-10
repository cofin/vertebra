"""Unit tests for ACPService lifecycle, streaming updates, permissions, modes, MCP policy, and client tools."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from typing import Any

import anyio
import pytest

from vertebra.agent.acp.client import ACPClient
from vertebra.agent.acp.connection import ACPProtocolError, create_memory_acp_pair
from vertebra.agent.acp.models import (
    ACP_UNSUPPORTED_PROTOCOL_VERSION,
    ACPConfig,
    ACPMCPServerConfig,
    ACPMCPServerPolicy,
    ACPPermissionOutcome,
    ACPPermissionRequest,
    ACPSessionUpdate,
)
from vertebra.agent.acp.service import ACPService, plan_tree_to_acp_entries
from vertebra.agent.agents import Agent, AgentGroup, AgentMessage
from vertebra.agent.core.schema import Tool, tool
from vertebra.agent.mcp.skills import Skill, SkillCatalog
from vertebra.agent.planning import PlanNode, PlanTree
from vertebra.agent.runtime import AgentRuntime, ModelDelta
from vertebra.agent.sessions import MemorySessionStore
from vertebra.telemetry.genai import GenAiUsage


class _ScriptedProvider:
    """Deterministic scripted ModelProvider yielding predefined ModelDelta batches per call."""

    def __init__(self, turns: Sequence[Sequence[ModelDelta]]) -> None:
        self._turns = [list(batch) for batch in turns]
        self.seen_tools: list[list[str]] = []

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: Any = None,
    ) -> AsyncIterator[ModelDelta]:
        _ = (messages, system_instruction, context)
        self.seen_tools.append([item.name for item in tools])
        batch = self._turns.pop(0) if self._turns else [ModelDelta(event_type="delta", text="done")]
        for delta in batch:
            yield delta


class _FakeFilesystem:
    """In-memory ACPFilesystemHandler for testing client-delegated fs/* tools."""

    def __init__(self, files: dict[str, str]) -> None:
        self.files = dict(files)

    async def read_text_file(self, path: str, *, line: int | None = None, limit: int | None = None) -> str:
        _ = (line, limit)
        return self.files[path]

    async def write_text_file(self, path: str, content: str) -> None:
        self.files[path] = content


@pytest.mark.anyio
async def test_acp_service_initialize_session_lifecycle_and_streaming() -> None:
    """ACPService negotiates v1, streams thoughts/chunks/tools, and supports list, load, resume, fork, close."""

    @tool(name="lookup_schema")
    def lookup_schema(table: str) -> dict[str, str]:
        return {"table": table, "columns": "id,email"}

    provider = _ScriptedProvider(
        [
            [
                ModelDelta(event_type="thought", text="Checking users table"),
                ModelDelta(
                    event_type="tool_call",
                    call_id="call-1",
                    tool_name="lookup_schema",
                    arguments={"table": "users"},
                ),
            ],
            [
                ModelDelta(event_type="delta", text="Found columns: id,email"),
                ModelDelta(event_type="usage", usage=GenAiUsage(input_tokens=12, output_tokens=8, thought_tokens=4)),
            ],
        ]
    )
    architect = Agent(name="architect", description="Designs schemas", tools=(lookup_schema,))
    builder = Agent(name="builder", description="Applies migrations", tools=())
    group = AgentGroup(name="db-team", agents=(architect, builder), default_agent="architect")
    skills = SkillCatalog(skills=(Skill(name="migrate", description="Plan a database migration", body="Use safe DDL"),))
    runtime = AgentRuntime(agent=group, model_provider=provider)
    service = ACPService(
        runtime=runtime,
        config=ACPConfig(agent_name="vertebra-db", available_models=("gemini-2.5-pro", "gemini-2.5-flash")),
        session_store=MemorySessionStore(),
        skill_catalog=skills,
    )

    client_t, server_t = create_memory_acp_pair()
    updates: list[ACPSessionUpdate] = []

    async with anyio.create_task_group() as tg:
        tg.start_soon(service.serve_connection, server_t)
        async with ACPClient(client_t) as client:
            with pytest.raises(ACPProtocolError) as bad_ver:
                await client.initialize(protocol_version=0)
            assert bad_ver.value.code == ACP_UNSUPPORTED_PROTOCOL_VERSION

            init = await client.initialize()
            assert init["protocolVersion"] == 1
            assert init["agentInfo"]["name"] == "vertebra-db"
            assert init["agentCapabilities"]["loadSession"] is True

            session = await client.new_session("/workspace")
            sid = session["sessionId"]
            assert session["modes"]["currentModeId"] == "architect"
            assert {m["id"] for m in session["modes"]["availableModes"]} == {"architect", "builder"}
            assert session["configOptions"][0]["id"] == "model"

            prompt_res = await client.prompt(sid, "Inspect users table", on_update=updates.append)
            assert prompt_res["stopReason"] == "end_turn"
            assert prompt_res["usage"]["inputTokens"] == 12
            assert prompt_res["usage"]["outputTokens"] == 8

            kinds = [item.session_update for item in updates]
            assert "agent_thought_chunk" in kinds
            assert "tool_call" in kinds
            assert "tool_call_update" in kinds
            assert "agent_message_chunk" in kinds

            await client.set_mode(sid, "builder")
            cfg_res = await client.set_config_option(sid, "model", "gemini-2.5-flash")
            assert cfg_res["configOptions"][0]["currentValue"] == "gemini-2.5-flash"

            listed = await client.list_sessions(cwd="/workspace")
            assert len(listed["sessions"]) == 1
            assert listed["sessions"][0]["sessionId"] == sid

            replayed: list[ACPSessionUpdate] = []
            loaded = await client.load_session(sid, "/workspace", on_update=replayed.append)
            assert loaded["sessionId"] == sid
            assert loaded["modes"]["currentModeId"] == "builder"
            assert any(item.session_update == "user_message_chunk" for item in replayed)
            assert any(item.session_update == "agent_message_chunk" for item in replayed)

            resumed = await client.resume_session(sid, "/workspace")
            assert resumed["sessionId"] == sid

            forked = await client.fork_session(sid)
            assert forked["sessionId"] != sid
            listed_after_fork = await client.list_sessions(limit=1)
            assert len(listed_after_fork["sessions"]) == 1
            assert "nextCursor" in listed_after_fork

            await client.close_session(forked["sessionId"])
            await client.close_session(sid)
            assert (await client.list_sessions())["sessions"] == []


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("decision", "expected_executed", "expected_stop"),
    [
        ("allow_once", True, "end_turn"),
        ("reject_once", False, "end_turn"),
        ("cancelled", False, "cancelled"),
    ],
    ids=["approve", "reject", "cancel"],
)
async def test_acp_service_mid_turn_permission_gate(
    decision: str,
    expected_executed: bool,
    expected_stop: str,
) -> None:
    """Destructive tools trigger session/request_permission backed by ConfirmationGate."""
    executed: list[str] = []

    @tool(name="drop_table", requires_confirmation=True)
    def drop_table(name: str) -> str:
        executed.append(name)
        return f"dropped:{name}"

    provider = _ScriptedProvider(
        [
            [ModelDelta(event_type="tool_call", call_id="c1", tool_name="drop_table", arguments={"name": "tmp"})],
            [ModelDelta(event_type="delta", text="finished")],
        ]
    )
    runtime = AgentRuntime(agent=Agent(name="ops", tools=(drop_table,)), model_provider=provider)
    service = ACPService(runtime=runtime, config=ACPConfig(agent_name="ops-agent"))
    seen_requests: list[ACPPermissionRequest] = []

    def handle_permission(req: ACPPermissionRequest) -> ACPPermissionOutcome:
        seen_requests.append(req)
        if decision == "cancelled":
            return ACPPermissionOutcome(outcome="cancelled")
        return ACPPermissionOutcome(outcome="selected", option_id=decision)

    client_t, server_t = create_memory_acp_pair()
    async with anyio.create_task_group() as tg:
        tg.start_soon(service.serve_connection, server_t)
        async with ACPClient(client_t, permission_handler=handle_permission) as client:
            await client.initialize()
            sid = (await client.new_session("/workspace"))["sessionId"]
            result = await client.prompt(sid, "Drop tmp")
            assert result["stopReason"] == expected_stop

    assert len(seen_requests) == 1
    assert seen_requests[0].tool_call["title"] == "drop_table"
    assert bool(executed) is expected_executed


@pytest.mark.anyio
async def test_acp_service_client_fs_tools_and_fail_closed_mcp_policy() -> None:
    """ACPService synthesizes client fs tools when enabled and blocks disallowed/private mcpServers."""
    provider = _ScriptedProvider(
        [
            [
                ModelDelta(
                    event_type="tool_call",
                    call_id="fs-1",
                    tool_name="client_fs_read_text_file",
                    arguments={"path": "README.md"},
                )
            ],
            [
                ModelDelta(
                    event_type="tool_call",
                    call_id="fs-2",
                    tool_name="client_fs_write_text_file",
                    arguments={"path": "OUT.md", "content": "updated"},
                )
            ],
            [ModelDelta(event_type="delta", text="File updated")],
        ]
    )
    runtime = AgentRuntime(agent=Agent(name="editor"), model_provider=provider)
    service = ACPService(
        runtime=runtime,
        config=ACPConfig(
            expose_client_tools=True,
            mcp_server_policy=ACPMCPServerPolicy(
                allow_http=True, allow_stdio=False, allowed_hosts=("mcp.example.com",)
            ),
        ),
    )
    fake_fs = _FakeFilesystem({"README.md": "hello world"})

    def approve_all(_req: ACPPermissionRequest) -> ACPPermissionOutcome:
        return ACPPermissionOutcome(outcome="selected", option_id="allow_once")

    client_t, server_t = create_memory_acp_pair()
    async with anyio.create_task_group() as tg:
        tg.start_soon(service.serve_connection, server_t)
        async with ACPClient(client_t, permission_handler=approve_all, filesystem_handler=fake_fs) as client:
            await client.initialize()

            with pytest.raises(ACPProtocolError) as stdio_err:
                await client.new_session(
                    "/workspace",
                    mcp_servers=(ACPMCPServerConfig(name="local", type="stdio", command="echo"),),
                )
            assert stdio_err.value.code == -32602

            with pytest.raises(ACPProtocolError) as ssrf_err:
                await client.new_session(
                    "/workspace",
                    mcp_servers=(ACPMCPServerConfig(name="bad", type="http", url="http://127.0.0.1:9999/mcp"),),
                )
            assert ssrf_err.value.code == -32602

            sid = (await client.new_session("/workspace"))["sessionId"]
            res = await client.prompt(sid, "Read README.md and write OUT.md")
            assert res["stopReason"] == "end_turn"
            assert fake_fs.files["OUT.md"] == "updated"
            assert "client_fs_read_text_file" in provider.seen_tools[0]
            assert "client_fs_write_text_file" in provider.seen_tools[0]


def test_plan_tree_to_acp_entries_maps_statuses() -> None:
    """PlanTree nodes project cleanly to ACP plan entries."""
    tree = PlanTree()
    tree.add_node(PlanNode(id="s1", title="Audit", description="Audit schema", status="completed"))
    tree.add_node(PlanNode(id="s2", title="Apply", description="Apply DDL", status="running"))
    tree.add_node(PlanNode(id="s3", title="Verify", description="Verify rows", status="pending"))
    entries = plan_tree_to_acp_entries(tree)
    assert [(e.content, e.status) for e in entries] == [
        ("Audit schema", "completed"),
        ("Apply DDL", "in_progress"),
        ("Verify rows", "pending"),
    ]
