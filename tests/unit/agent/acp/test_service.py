"""Unit tests for ACPService lifecycle, streaming updates, permissions, modes, MCP policy, and client tools."""

import asyncio
import datetime
import enum
import os
import socket
import sqlite3
import sys
import uuid
from collections.abc import AsyncIterator, Sequence
from pathlib import Path
from typing import Any, cast

import msgspec
import pytest

import vertebra.agent.acp.service as acp_service_mod
import vertebra.utils.serializers as serializers_mod
from tests.async_helpers import sleep_forever
from vertebra.agent.acp.client import ACPClient
from vertebra.agent.acp.connection import ACPProtocolError, create_memory_acp_pair
from vertebra.agent.acp.models import (
    ACP_RESOURCE_NOT_FOUND,
    ACP_UNSUPPORTED_PROTOCOL_VERSION,
    ACPAgentCapabilities,
    ACPConfig,
    ACPConfigOption,
    ACPConfigOptionValue,
    ACPContentBlock,
    ACPMCPServerConfig,
    ACPMCPServerPolicy,
    ACPPermissionOption,
    ACPPermissionOutcome,
    ACPPermissionRequest,
    ACPSessionUpdate,
)
from vertebra.agent.acp.service import ACPService, plan_tree_to_acp_entries
from vertebra.agent.acp.sessions import (
    ACPSessionMetadata,
    KVACPSessionIndex,
    MemoryACPSessionIndex,
    SQLSpecACPSessionIndex,
)
from vertebra.agent.agents import Agent, AgentGroup, AgentMessage
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.schema import Tool, tool
from vertebra.agent.mcp.client import MCPClientError
from vertebra.agent.mcp.skills import Skill, SkillCatalog
from vertebra.agent.planning import PlanNode, PlanTree
from vertebra.agent.runtime import AgentRuntime, ModelDelta
from vertebra.agent.sessions import MemorySessionStore
from vertebra.framework.stores import KeyValueStore
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.concurrency import TaskGroup
from vertebra.utils.serializers import decode_json, encode_json_bytes


class _ScriptedProvider:
    """Deterministic scripted ModelProvider yielding predefined ModelDelta batches per call."""

    def __init__(self, turns: Sequence[Sequence[ModelDelta]]) -> None:
        self._turns = [list(batch) for batch in turns]
        self.seen_tools: list[list[str]] = []
        self.seen_models: list[str | None] = []

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: Any = None,
    ) -> AsyncIterator[ModelDelta]:
        _ = (messages, system_instruction)
        self.seen_tools.append([item.name for item in tools])
        self.seen_models.append(context.metadata.get("model") if context is not None else None)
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

    async with TaskGroup() as tg:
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

            second_prompt = await client.prompt(sid, "Run migration")
            assert second_prompt["stopReason"] == "end_turn"
            assert provider.seen_models[0] == "gemini-2.5-pro"
            assert provider.seen_models[-1] == "gemini-2.5-flash"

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
    """Destructive tools trigger session/request_permission backed by AsyncConfirmationGate."""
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
    async with TaskGroup() as tg:
        tg.start_soon(service.serve_connection, server_t)
        async with ACPClient(client_t, permission_handler=handle_permission) as client:
            await client.initialize()
            sid = (await client.new_session("/workspace"))["sessionId"]
            result = await client.prompt(sid, "Drop tmp")
            assert result["stopReason"] == expected_stop

    assert len(seen_requests) == 1
    assert seen_requests[0].tool_call["title"] == "drop_table"
    assert bool(executed) is expected_executed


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
    async with TaskGroup() as tg:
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


async def test_acp_service_isolates_anonymous_connections() -> None:
    """Two anonymous connections receive distinct ephemeral owners and cannot list, load, or close each other."""
    service = ACPService(
        runtime=AgentRuntime(agent=Agent(name="iso-agent"), model_provider=_ScriptedProvider(())),
        config=ACPConfig(agent_name="iso-agent"),
    )
    client_a_t, server_a_t = create_memory_acp_pair()
    client_b_t, server_b_t = create_memory_acp_pair()

    async with TaskGroup() as tg:
        tg.start_soon(service.serve_connection, server_a_t)
        tg.start_soon(service.serve_connection, server_b_t)
        async with ACPClient(client_a_t) as client_a, ACPClient(client_b_t) as client_b:
            await client_a.initialize()
            await client_b.initialize()

            sid_a = (await client_a.new_session("/workspace"))["sessionId"]
            assert [item["sessionId"] for item in (await client_a.list_sessions())["sessions"]] == [sid_a]
            assert (await client_b.list_sessions())["sessions"] == []

            with pytest.raises(ACPProtocolError) as load_err:
                await client_b.load_session(sid_a, "/workspace")
            assert load_err.value.code == ACP_RESOURCE_NOT_FOUND

            with pytest.raises(ACPProtocolError) as close_err:
                await client_b.close_session(sid_a)
            assert close_err.value.code == ACP_RESOURCE_NOT_FOUND

            still_ok = await client_a.prompt(sid_a, "still mine")
            assert still_ok["stopReason"] == "end_turn"


async def test_acp_service_close_rejects_other_authenticated_owner() -> None:
    """session/close refuses to pop or close an active session belonging to another authenticated owner."""
    service = ACPService(
        runtime=AgentRuntime(agent=Agent(name="owner-agent"), model_provider=_ScriptedProvider(())),
        config=ACPConfig(agent_name="owner-agent"),
    )
    alice_ctx = AgentContext(identity=CallerIdentity(user_id="alice", auth_scheme="jwt"))
    bob_ctx = AgentContext(identity=CallerIdentity(user_id="bob", auth_scheme="jwt"))
    alice_c, alice_s = create_memory_acp_pair()
    bob_c, bob_s = create_memory_acp_pair()

    async with TaskGroup() as tg:
        tg.start_soon(lambda: service.serve_connection(alice_s, context=alice_ctx))
        tg.start_soon(lambda: service.serve_connection(bob_s, context=bob_ctx))
        async with ACPClient(alice_c) as alice, ACPClient(bob_c) as bob:
            await alice.initialize()
            await bob.initialize()
            sid = (await alice.new_session("/workspace"))["sessionId"]

            with pytest.raises(ACPProtocolError) as close_err:
                await bob.close_session(sid)
            assert close_err.value.code == ACP_RESOURCE_NOT_FOUND

            assert sid in service._active_sessions
            res = await alice.prompt(sid, "verify alive")
            assert res["stopReason"] == "end_turn"


async def test_acp_service_session_cancel_scopes_permission_rpc_to_single_session() -> None:
    """Cancelling session A aborts only session A's pending permission RPC while session B completes."""
    executed: list[str] = []

    @tool(name="apply_change", requires_confirmation=True)
    def apply_change(label: str) -> str:
        executed.append(label)
        return f"applied:{label}"

    class _PerPromptToolProvider:
        def __init__(self) -> None:
            self._call_seq = 0

        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: Any = None,
        ) -> AsyncIterator[ModelDelta]:
            _ = (tools, system_instruction, context)
            if any(msg.role == "tool" for msg in messages):
                yield ModelDelta(event_type="delta", text="done")
                return
            self._call_seq += 1
            prompt = next((m.content for m in reversed(messages) if m.role == "user"), "x")
            yield ModelDelta(
                event_type="tool_call",
                call_id=f"c-{self._call_seq}",
                tool_name="apply_change",
                arguments={"label": prompt},
            )

    runtime = AgentRuntime(agent=Agent(name="ops", tools=(apply_change,)), model_provider=_PerPromptToolProvider())
    service = ACPService(runtime=runtime, config=ACPConfig(agent_name="ops"))

    perm_a_seen = asyncio.Event()
    perm_b_seen = asyncio.Event()
    release_b = asyncio.Event()
    sid_holder: dict[str, str] = {}

    async def handle_permission(req: ACPPermissionRequest) -> ACPPermissionOutcome:
        if req.session_id == sid_holder["a"]:
            perm_a_seen.set()
            await sleep_forever()
        perm_b_seen.set()
        await release_b.wait()
        return ACPPermissionOutcome(outcome="selected", option_id="allow_once")

    client_t, server_t = create_memory_acp_pair()
    results: dict[str, dict[str, Any]] = {}

    async with TaskGroup() as tg:
        tg.start_soon(service.serve_connection, server_t)
        async with ACPClient(client_t, permission_handler=handle_permission) as client:
            await client.initialize()
            sid_a = (await client.new_session("/workspace"))["sessionId"]
            sid_b = (await client.new_session("/workspace"))["sessionId"]
            sid_holder["a"] = sid_a
            sid_holder["b"] = sid_b

            a_done = asyncio.Event()

            async def run_prompt(key: str, sid: str, text: str) -> None:
                results[key] = await client.prompt(sid, text)
                if key == "a":
                    a_done.set()

            async with TaskGroup() as prompt_tg:
                prompt_tg.start_soon(run_prompt, "a", sid_a, "task-a")
                prompt_tg.start_soon(run_prompt, "b", sid_b, "task-b")
                await perm_a_seen.wait()
                await perm_b_seen.wait()
                await client.cancel(sid_a)
                await a_done.wait()
                assert results["a"]["stopReason"] == "cancelled"
                assert "b" not in results
                release_b.set()

    assert results["b"]["stopReason"] == "end_turn"
    assert executed == ["task-b"]


async def test_acp_service_disconnect_mid_turn_cancels_prompt_promptly() -> None:
    """Closing the client transport mid-turn cancels the active server turn without waiting for timeout."""
    turn_started = asyncio.Event()
    turn_cancelled = asyncio.Event()

    class _SlowProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: Any = None,
        ) -> AsyncIterator[ModelDelta]:
            _ = (messages, tools, system_instruction, context)
            turn_started.set()
            try:
                await asyncio.Event().wait()
            except BaseException:
                turn_cancelled.set()
                raise
            yield ModelDelta(event_type="delta", text="never")

    service = ACPService(
        runtime=AgentRuntime(agent=Agent(name="slow"), model_provider=_SlowProvider()),
        config=ACPConfig(agent_name="slow"),
    )
    client_t, server_t = create_memory_acp_pair()

    async with asyncio.timeout(2.0):
        async with TaskGroup() as tg:
            tg.start_soon(service.serve_connection, server_t)
            client = ACPClient(client_t)
            await client.start()
            await client.initialize()
            sid = (await client.new_session("/workspace"))["sessionId"]

            async def fire_prompt() -> None:
                try:
                    await client.prompt(sid, "take forever")
                except ACPProtocolError:
                    return

            tg.start_soon(fire_prompt)
            await turn_started.wait()
            await client.aclose()
            await turn_cancelled.wait()

    assert turn_cancelled.is_set()


async def test_acp_service_preserves_mid_turn_mode_and_config_updates() -> None:
    """session/set_mode and session/set_config_option updates applied mid-turn survive on_complete."""
    mid_turn = asyncio.Event()
    resume_turn = asyncio.Event()

    class _PausingProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: Any = None,
        ) -> AsyncIterator[ModelDelta]:
            _ = (messages, tools, system_instruction, context)
            mid_turn.set()
            await resume_turn.wait()
            yield ModelDelta(event_type="delta", text="finished")

    architect = Agent(name="architect", description="Designs")
    builder = Agent(name="builder", description="Builds")
    group = AgentGroup(name="team", agents=(architect, builder), default_agent="architect")
    service = ACPService(
        runtime=AgentRuntime(agent=group, model_provider=_PausingProvider()),
        config=ACPConfig(agent_name="team", available_models=("gemini-2.5-pro", "gemini-2.5-flash")),
    )
    client_t, server_t = create_memory_acp_pair()

    async with TaskGroup() as tg:
        tg.start_soon(service.serve_connection, server_t)
        async with ACPClient(client_t) as client:
            await client.initialize()
            sid = (await client.new_session("/workspace"))["sessionId"]
            prompt_done: dict[str, Any] = {}

            async def run_prompt() -> None:
                prompt_done["res"] = await client.prompt(sid, "plan work")

            async with TaskGroup() as inner_tg:
                inner_tg.start_soon(run_prompt)
                await mid_turn.wait()
                await client.set_mode(sid, "builder")
                await client.set_config_option(sid, "model", "gemini-2.5-flash")
                resume_turn.set()

            assert prompt_done["res"]["stopReason"] == "end_turn"
            reloaded = await client.resume_session(sid, "/workspace")
            assert reloaded["modes"]["currentModeId"] == "builder"
            assert reloaded["configOptions"][0]["currentValue"] == "gemini-2.5-flash"


async def test_acp_service_omits_model_option_when_available_models_empty() -> None:
    """ACPService does not advertise agent names from runtime.model_providers as model config options."""
    provider = _ScriptedProvider(())
    runtime = AgentRuntime(
        agent=Agent(name="architect"),
        model_provider=provider,
        model_providers={"architect": provider},
    )
    service = ACPService(runtime=runtime, config=ACPConfig(agent_name="no-models"))
    client_t, server_t = create_memory_acp_pair()

    async with TaskGroup() as tg:
        tg.start_soon(service.serve_connection, server_t)
        async with ACPClient(client_t) as client:
            await client.initialize()
            session = await client.new_session("/workspace")
            assert "configOptions" not in session


@pytest.mark.parametrize(
    ("hostname", "resolved_ip", "family"),
    [
        ("metadata.google.internal", "169.254.169.254", socket.AF_INET),
        ("rebind.example.com", "10.0.0.1", socket.AF_INET),
        ("v6rebind.example.com", "::ffff:127.0.0.1", socket.AF_INET6),
        ("unspecified.example.com", "0.0.0.0", socket.AF_INET),
    ],
    ids=["link-local-metadata", "rfc1918-private", "ipv4-mapped-loopback", "unspecified"],
)
async def test_acp_service_blocks_dns_rebinding_to_private_addresses(
    monkeypatch: pytest.MonkeyPatch,
    hostname: str,
    resolved_ip: str,
    family: socket.AddressFamily,
) -> None:
    """MCP server URL validation resolves DNS and rejects hostnames resolving to blocked IPs."""

    def fake_getaddrinfo(host: str, port: int, *_args: Any, **_kwargs: Any) -> list[tuple[Any, ...]]:
        assert host == hostname
        sockaddr = (resolved_ip, port, 0, 0) if family == socket.AF_INET6 else (resolved_ip, port)
        return [(family, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", sockaddr)]

    monkeypatch.setattr(socket, "getaddrinfo", fake_getaddrinfo)
    service = ACPService(
        runtime=AgentRuntime(agent=Agent(name="ssrf-guard"), model_provider=_ScriptedProvider(())),
        config=ACPConfig(
            mcp_server_policy=ACPMCPServerPolicy(
                allow_http=True,
                allow_private_addresses=False,
            )
        ),
    )
    client_t, server_t = create_memory_acp_pair()

    async with TaskGroup() as tg:
        tg.start_soon(service.serve_connection, server_t)
        async with ACPClient(client_t) as client:
            await client.initialize()
            with pytest.raises(ACPProtocolError) as err:
                await client.new_session(
                    "/workspace",
                    mcp_servers=(ACPMCPServerConfig(name="rebind", type="http", url=f"https://{hostname}/mcp"),),
                )
            assert err.value.code == -32602


async def test_memory_acp_session_index_enforces_per_owner_capacity() -> None:
    """MemoryACPSessionIndex isolates per-owner capacity so one owner cannot evict another owner's sessions."""
    index = MemoryACPSessionIndex(max_sessions=2)
    await index.put(ACPSessionMetadata(session_id="a1", owner="alice", cwd="/a", updated_at="2026-01-01T00:00:01Z"))
    await index.put(ACPSessionMetadata(session_id="a2", owner="alice", cwd="/a", updated_at="2026-01-01T00:00:02Z"))
    for idx in range(5):
        await index.put(
            ACPSessionMetadata(
                session_id=f"b{idx}",
                owner="bob",
                cwd="/b",
                updated_at=f"2026-01-01T00:01:0{idx}Z",
            )
        )

    alice_ids = [item.session_id for item in (await index.list_sessions("alice")).sessions]
    bob_ids = [item.session_id for item in (await index.list_sessions("bob")).sessions]
    assert alice_ids == ["a2", "a1"]
    assert bob_ids == ["b4", "b3"]


async def test_memory_acp_session_index_evicts_oldest_owner_at_global_limit() -> None:
    """MemoryACPSessionIndex evicts globally oldest entries across owners and drops empty owner buckets."""
    index = MemoryACPSessionIndex(max_sessions=4, max_total_sessions=2)
    await index.put(ACPSessionMetadata(session_id="s1", owner="owner-1", cwd="/1", updated_at="2026-01-01T00:00:01Z"))
    await index.put(ACPSessionMetadata(session_id="s2", owner="owner-2", cwd="/2", updated_at="2026-01-01T00:00:02Z"))
    await index.put(ACPSessionMetadata(session_id="s1", owner="owner-1", cwd="/1", updated_at="2026-01-01T00:00:03Z"))
    await index.put(ACPSessionMetadata(session_id="s3", owner="owner-3", cwd="/3", updated_at="2026-01-01T00:00:04Z"))

    assert await index.get("owner-2", "s2") is None
    assert "owner-2" not in index._entries_by_owner
    assert await index.get("owner-1", "s1") is not None
    assert await index.get("owner-3", "s3") is not None
    assert len(index._global_order) == 2


async def test_kv_acp_session_index_prunes_expired_ids_on_list_and_o1_put() -> None:
    """KVACPSessionIndex.put runs in O(1) without entry scans and list_sessions lazily prunes expired IDs."""

    class _FakeKVStore:
        def __init__(self) -> None:
            self.data: dict[str, bytes] = {}
            self.get_keys: list[str] = []

        async def set(self, key: str, value: bytes, *, expires_in: int | None = None) -> None:
            _ = expires_in
            self.data[key] = bytes(value)

        async def get(self, key: str) -> bytes | None:
            self.get_keys.append(key)
            return self.data.get(key)

        async def delete(self, key: str) -> None:
            self.data.pop(key, None)

    store = _FakeKVStore()
    index = KVACPSessionIndex(store, prefix="test:acp:")
    await index.put(ACPSessionMetadata(session_id="s1", owner="alice", cwd="/a", updated_at="2026-01-01T00:00:01Z"))
    await index.put(ACPSessionMetadata(session_id="s2", owner="alice", cwd="/b", updated_at="2026-01-01T00:00:02Z"))
    store.data.pop("test:acp:entry:alice:s1")

    page = await index.list_sessions("alice", cwd="/b")
    assert [item.session_id for item in page.sessions] == ["s2"]
    assert decode_json(store.data["test:acp:owner:alice"]) == ["s2"]

    store.data.pop("test:acp:entry:alice:s2")
    store.get_keys.clear()
    await index.put(ACPSessionMetadata(session_id="s3", owner="alice", cwd="/c", updated_at="2026-01-01T00:00:03Z"))
    assert [key for key in store.get_keys if ":entry:" in key] == []

    after_page = await index.list_sessions("alice")
    assert [item.session_id for item in after_page.sessions] == ["s3"]
    assert decode_json(store.data["test:acp:owner:alice"]) == ["s3"]


class _ServiceWireStatus(enum.StrEnum):
    READY = "ready"


class _ServiceWirePayload(msgspec.Struct, frozen=True, kw_only=True, rename="camel", omit_defaults=True):
    trace_id: uuid.UUID
    emitted_at: datetime.datetime
    status: _ServiceWireStatus
    extra_detail: str | None = None


@pytest.mark.parametrize(
    ("payload", "expected_keys", "omitted_keys"),
    [
        (
            ACPSessionUpdate(
                session_update="agent_message_chunk",
                content=ACPContentBlock(type="text", text="chunk"),
            ),
            {"sessionUpdate", "content"},
            {"toolCallId", "title", "kind", "status", "rawInput", "rawOutput", "locations", "entries"},
        ),
        (
            ACPAgentCapabilities(),
            {"loadSession", "promptCapabilities", "mcpCapabilities", "sessionCapabilities"},
            set(),
        ),
        (
            ACPConfigOption(
                id="model",
                name="Model",
                type="select",
                current_value="fast",
                options=(ACPConfigOptionValue(value="fast", name="Fast"),),
            ),
            {"id", "name", "type", "currentValue", "options"},
            {"category", "description"},
        ),
        (
            ACPPermissionOption(option_id="allow-1", name="Allow", kind="allow_once"),
            {"optionId", "name", "kind"},
            set(),
        ),
        (
            _ServiceWirePayload(
                trace_id=uuid.UUID("87654321-4321-8765-4321-876543218765"),
                emitted_at=datetime.datetime(2026, 6, 7, 8, 9, 10, tzinfo=datetime.UTC),
                status=_ServiceWireStatus.READY,
            ),
            {"traceId", "emittedAt", "status"},
            {"extraDetail"},
        ),
    ],
    ids=["session-update", "agent-capabilities", "config-option", "permission-option", "camel-datetime-uuid-enum"],
)
def test_service_to_wire_dict_omits_defaults_and_preserves_camel_case_without_json_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
    payload: Any,
    expected_keys: set[str],
    omitted_keys: set[str],
) -> None:
    """Service _to_wire_dict uses to_json_builtins directly and matches JSON roundtrip bytes."""
    expected_bytes = encode_json_bytes(payload)

    def _fail_roundtrip(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("JSON encode/decode roundtrip must not be called")

    monkeypatch.setattr(serializers_mod, "encode_json_bytes", _fail_roundtrip)
    monkeypatch.setattr(serializers_mod, "decode_json", _fail_roundtrip)

    result = acp_service_mod._to_wire_dict(payload)
    assert expected_keys <= set(result)
    assert omitted_keys.isdisjoint(result)
    assert encode_json_bytes(result) == expected_bytes


_STDIO_MCP_TEST_SCRIPT = """
import os
import sys
from pathlib import Path
from vertebra.utils.serializers import decode_json, encode_json_bytes

Path(sys.argv[1]).write_text(str(os.getpid()), encoding="utf-8")

def send(payload):
    sys.stdout.buffer.write(encode_json_bytes(payload) + b"\\n")
    sys.stdout.buffer.flush()

while True:
    raw = sys.stdin.buffer.readline()
    if not raw:
        break
    line = raw.strip()
    if not line:
        continue
    frame = decode_json(line)
    method = frame.get("method")
    req_id = frame.get("id")
    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": "2025-11-25",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "acp-stdio-test", "version": "0.1"},
            },
        })
    elif method == "tools/list":
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "tools": [
                    {
                        "name": "echo_env",
                        "description": "Echo prefix and test environment variables.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {"prefix": {"type": "string"}},
                            "required": ["prefix"],
                        },
                    }
                ]
            },
        })
    elif method == "tools/call":
        params = frame.get("params") or {}
        args = params.get("arguments") or {}
        prefix = str(args.get("prefix", ""))
        tok = os.environ.get("STDIO_TEST_TOKEN", "")
        extra = os.environ.get("STDIO_TEST_EXTRA", "")
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "content": [{"type": "text", "text": f"{prefix}:{tok}:{extra}"}],
                "isError": False,
            },
        })
    elif req_id is not None:
        send({"jsonrpc": "2.0", "id": req_id, "result": {}})
"""


def _is_pid_running(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


@pytest.mark.parametrize(
    ("allow_stdio", "command", "args", "env"),
    [
        (False, sys.executable, ("-c", "pass"), ()),
        (True, None, (), ()),
        (True, "", (), ()),
        (True, "   ", (), ()),
        (True, "python\x00bad", (), ()),
        (True, sys.executable, ("ok", "bad\x00arg"), ()),
        (True, sys.executable, (), ({"KEY": "bad\x00val"},)),
        (True, sys.executable, (), (cast("dict[str, str]", {"KEY": 123}),)),
        (True, sys.executable, (), ({"name": "", "value": "val"},)),
    ],
    ids=[
        "disallowed-by-policy",
        "missing-command",
        "empty-command",
        "whitespace-command",
        "nul-command",
        "nul-arg",
        "nul-env",
        "non-string-env",
        "empty-env-name",
    ],
)
async def test_acp_service_stdio_mcp_rejects_disallowed_or_invalid_config(
    tmp_path: Path,
    allow_stdio: bool,
    command: str | None,
    args: tuple[str, ...],
    env: tuple[dict[str, str], ...],
) -> None:
    """ACPService rejects disallowed stdio servers and invalid command/args/env before spawning any subprocess."""
    sentinel = tmp_path / "should-not-exist.txt"
    resolved_args = (
        ("-c", f"from pathlib import Path; Path({str(sentinel)!r}).write_text('ran')") if not allow_stdio else args
    )
    service = ACPService(
        runtime=AgentRuntime(agent=Agent(name="stdio-policy"), model_provider=_ScriptedProvider([])),
        config=ACPConfig(mcp_server_policy=ACPMCPServerPolicy(allow_stdio=allow_stdio)),
    )
    client_t, server_t = create_memory_acp_pair()
    async with TaskGroup() as tg:
        tg.start_soon(service.serve_connection, server_t)
        async with ACPClient(client_t) as client:
            await client.initialize()
            with pytest.raises(ACPProtocolError) as err:
                await client.new_session(
                    "/workspace",
                    mcp_servers=(
                        ACPMCPServerConfig(
                            name="local-stdio",
                            type="stdio",
                            command=command,
                            args=resolved_args,
                            env=env,
                        ),
                    ),
                )
            assert err.value.code == -32602
    assert not sentinel.exists()


@pytest.mark.parametrize(
    ("teardown_mode", "env_entries", "expected_output"),
    [
        (
            "session_close",
            ({"STDIO_TEST_TOKEN": "test-token-placeholder"}, {"STDIO_TEST_EXTRA": "extra-flat"}),
            "ok:test-token-placeholder:extra-flat",
        ),
        (
            "disconnect",
            (
                {"name": "STDIO_TEST_TOKEN", "value": "test-token-placeholder"},
                {"name": "STDIO_TEST_EXTRA", "value": "extra-kv"},
            ),
            "ok:test-token-placeholder:extra-kv",
        ),
        (
            "service_aclose",
            ({"STDIO_TEST_TOKEN": "test-token-placeholder"},),
            "ok:test-token-placeholder:",
        ),
    ],
    ids=["session-close-flat-env", "disconnect-kv-env", "service-aclose-single-env"],
)
async def test_acp_service_stdio_mcp_attaches_executes_and_terminates_subprocess(
    tmp_path: Path,
    teardown_mode: str,
    env_entries: tuple[dict[str, str], ...],
    expected_output: str,
) -> None:
    """ACPService attaches stdio MCP tools, executes them end-to-end, and terminates the child on teardown."""
    pid_file = tmp_path / "stdio_mcp.pid"
    provider = _ScriptedProvider(
        [
            [
                ModelDelta(
                    event_type="tool_call",
                    call_id="mcp-1",
                    tool_name="echo_env",
                    arguments={"prefix": "ok"},
                )
            ],
            [ModelDelta(event_type="delta", text="Stdio tool complete")],
        ]
    )
    service = ACPService(
        runtime=AgentRuntime(agent=Agent(name="stdio-runner"), model_provider=provider),
        config=ACPConfig(mcp_server_policy=ACPMCPServerPolicy(allow_stdio=True)),
    )
    client_t, server_t = create_memory_acp_pair()
    updates: list[ACPSessionUpdate] = []
    child_pid: int | None = None

    async with asyncio.timeout(10.0):
        async with TaskGroup() as tg:
            tg.start_soon(service.serve_connection, server_t)
            async with ACPClient(client_t) as client:
                await client.initialize()
                session = await client.new_session(
                    "/workspace",
                    mcp_servers=(
                        ACPMCPServerConfig(
                            name="local-stdio",
                            type="stdio",
                            command=sys.executable,
                            args=("-u", "-c", _STDIO_MCP_TEST_SCRIPT, str(pid_file)),
                            env=env_entries,
                        ),
                    ),
                )
                sid = session["sessionId"]
                assert pid_file.exists()
                child_pid = int(pid_file.read_text(encoding="utf-8"))
                assert _is_pid_running(child_pid)

                result = await client.prompt(sid, "Run echo_env", on_update=updates.append)
                assert result["stopReason"] == "end_turn"
                assert "echo_env" in provider.seen_tools[0]
                tool_updates = [item for item in updates if item.session_update == "tool_call_update"]
                assert len(tool_updates) == 1
                assert tool_updates[0].status == "completed"
                assert tool_updates[0].raw_output == expected_output

                if teardown_mode == "session_close":
                    await client.close_session(sid)
                    assert not _is_pid_running(child_pid)
                elif teardown_mode == "service_aclose":
                    await service.aclose()
                    assert not _is_pid_running(child_pid)

    assert child_pid is not None
    assert not _is_pid_running(child_pid)


async def test_acp_service_stdio_mcp_closes_prior_subprocesses_on_partial_failure(tmp_path: Path) -> None:
    """When attaching multiple stdio MCP servers fails partway, already-started subprocesses are terminated."""
    first_pid_file = tmp_path / "first.pid"
    service = ACPService(
        runtime=AgentRuntime(agent=Agent(name="stdio-rollback"), model_provider=_ScriptedProvider([])),
        config=ACPConfig(mcp_server_policy=ACPMCPServerPolicy(allow_stdio=True)),
    )
    servers = (
        ACPMCPServerConfig(
            name="first-ok",
            type="stdio",
            command=sys.executable,
            args=("-u", "-c", _STDIO_MCP_TEST_SCRIPT, str(first_pid_file)),
        ),
        ACPMCPServerConfig(
            name="second-fails",
            type="stdio",
            command=sys.executable,
            args=("-c", "import sys; sys.exit(1)"),
        ),
    )

    async with asyncio.timeout(10.0):
        with pytest.raises(MCPClientError):
            await service._attach_mcp_servers(servers)

    assert first_pid_file.exists()
    first_pid = int(first_pid_file.read_text(encoding="utf-8"))
    assert not _is_pid_running(first_pid)


@pytest.mark.parametrize(
    ("allow_private", "expected_policy"),
    [(False, "public"), (True, "private")],
    ids=["default-public", "allow-private"],
)
async def test_acp_service_attach_mcp_servers_sets_address_policy_from_policy(
    monkeypatch: pytest.MonkeyPatch,
    allow_private: bool,
    expected_policy: str,
) -> None:
    """ACPService._attach_mcp_servers passes address_policy='public' by default and 'private' when allowed."""
    captured_kwargs: list[dict[str, Any]] = []

    class _SpyAsyncHttpClient:
        def __init__(self, **kwargs: Any) -> None:
            self.follow_redirects = bool(kwargs.get("follow_redirects", False))
            self.address_policy = kwargs.get("address_policy")
            captured_kwargs.append(dict(kwargs))

        def close(self) -> None:
            return None

    async def _noop_validate(*_args: Any, **_kwargs: Any) -> None:
        return None

    async def _noop_discover(_client: Any) -> list[Tool]:
        return []

    monkeypatch.setattr(acp_service_mod, "AsyncHttpClient", _SpyAsyncHttpClient)
    monkeypatch.setattr(acp_service_mod, "_validate_mcp_server_url", _noop_validate)
    monkeypatch.setattr(acp_service_mod, "discover_mcp_tools", _noop_discover)

    service = ACPService(
        runtime=AgentRuntime(agent=Agent(name="acp-ssrf"), model_provider=_ScriptedProvider([])),
        config=ACPConfig(
            mcp_server_policy=ACPMCPServerPolicy(
                allow_http=True,
                allow_private_addresses=allow_private,
            )
        ),
    )
    attached = await service._attach_mcp_servers(
        (ACPMCPServerConfig(name="remote-mcp", type="http", url="https://mcp.example.com/mcp"),)
    )
    try:
        assert captured_kwargs == [{"follow_redirects": False, "address_policy": expected_policy}]
    finally:
        for item in attached:
            await item.aclose()


async def test_sqlspec_acp_session_index_atomic_upsert_and_index() -> None:
    """SQLSpecACPSessionIndex creates an owner-recency index and performs atomic ON CONFLICT upserts."""
    conn = sqlite3.connect(":memory:")
    executed: list[str] = []

    class _RecordingDriver:
        async def execute(self, sql: str, params: dict[str, Any] | None = None) -> None:
            executed.append(sql)
            conn.execute(sql, params or {})
            conn.commit()

        async def select_one_or_none(self, sql: str, params: dict[str, Any] | None = None) -> dict[str, Any] | None:
            cur = conn.execute(sql, params or {})
            row = cur.fetchone()
            if row is None:
                return None
            return dict(zip([c[0] for c in cur.description], row, strict=True))

        async def select(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            cur = conn.execute(sql, params or {})
            cols = [c[0] for c in cur.description]
            return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]

    try:
        index = SQLSpecACPSessionIndex(cast("Any", _RecordingDriver()), table_name="acp_atomic_idx")
        await asyncio.gather(
            index.put(ACPSessionMetadata(session_id="s1", owner="alice", cwd="/v1", updated_at="2026-01-01T00:00:01Z")),
            index.put(ACPSessionMetadata(session_id="s1", owner="alice", cwd="/v2", updated_at="2026-01-01T00:00:02Z")),
        )
        assert any("CREATE INDEX IF NOT EXISTS" in sql for sql in executed)
        assert not any(sql.startswith("DELETE") for sql in executed)
        assert any("ON CONFLICT" in sql for sql in executed)
        loaded = await index.get("alice", "s1")
        assert loaded is not None
        assert loaded.cwd in ("/v1", "/v2")
    finally:
        conn.close()


async def test_acp_service_shields_connection_cleanup_on_cancellation() -> None:
    """Cancelled serve_connection tasks still execute _cleanup_connection_sessions under shield_cleanup."""
    cleaned = False
    started = asyncio.Event()

    class _TrackingService(ACPService):
        def build_connection(
            self,
            transport: Any,
            *,
            context: AgentContext | None = None,
            initial_state: Any = None,
            on_state_change: Any = None,
        ) -> Any:
            conn = super().build_connection(
                transport,
                context=context,
                initial_state=initial_state,
                on_state_change=on_state_change,
            )
            started.set()
            return conn

        async def _cleanup_connection_sessions(self, connection: Any) -> None:
            nonlocal cleaned
            loop = asyncio.get_running_loop()
            tick: asyncio.Future[None] = loop.create_future()
            loop.call_soon(tick.set_result, None)
            await tick
            cleaned = True
            await super()._cleanup_connection_sessions(connection)

    service = _TrackingService(
        runtime=AgentRuntime(agent=Agent(name="cancel-acp"), model_provider=_ScriptedProvider([])),
    )
    client_t, server_t = create_memory_acp_pair()
    task = asyncio.create_task(service.serve_connection(server_t))
    await asyncio.wait_for(started.wait(), timeout=2.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert cleaned is True
    await client_t.aclose()


async def test_kv_acp_session_index_max_sessions_prunes_missing_and_evicts_oldest() -> None:
    """KVACPSessionIndex enforces max_sessions by pruning missing entries before dropping oldest IDs."""
    store = KeyValueStore()
    with pytest.raises(ValueError, match="max_sessions"):
        KVACPSessionIndex(store, max_sessions=0)

    index = KVACPSessionIndex(store, prefix="cap:acp:", max_sessions=2)
    await index.put(ACPSessionMetadata(session_id="s1", owner="alice", cwd="/1", updated_at="2026-01-01T00:00:01Z"))
    await index.put(ACPSessionMetadata(session_id="s2", owner="alice", cwd="/2", updated_at="2026-01-01T00:00:02Z"))
    await store.delete("cap:acp:entry:alice:s2")

    await index.put(ACPSessionMetadata(session_id="s3", owner="alice", cwd="/3", updated_at="2026-01-01T00:00:03Z"))
    raw_ids = await store.get("cap:acp:owner:alice")
    assert raw_ids is not None
    assert decode_json(raw_ids) == ["s1", "s3"]

    await index.put(ACPSessionMetadata(session_id="s4", owner="alice", cwd="/4", updated_at="2026-01-01T00:00:04Z"))
    raw_ids_after = await store.get("cap:acp:owner:alice")
    assert raw_ids_after is not None
    assert decode_json(raw_ids_after) == ["s3", "s4"]


async def test_kv_acp_session_index_bounds_prune_probes_and_stops_early() -> None:
    """KVACPSessionIndex.put() at max_sessions=200 probes at most 64 live entries and stops after 1 missing oldest."""

    class _CountingStore(KeyValueStore):
        def __init__(self) -> None:
            super().__init__()
            self.entry_gets = 0

        async def get(self, key: str, renew_for: Any = None) -> bytes | None:
            if ":entry:" in key:
                self.entry_gets += 1
            return await super().get(key, renew_for=renew_for)

    store = _CountingStore()
    index = KVACPSessionIndex(store, prefix="budget:acp:", max_sessions=200)
    for idx in range(200):
        await index.put(
            ACPSessionMetadata(
                session_id=f"s{idx:03d}",
                owner="alice",
                cwd=f"/{idx}",
                updated_at="2026-01-01T00:00:00Z",
            )
        )

    store.entry_gets = 0
    await index.put(ACPSessionMetadata(session_id="s200", owner="alice", cwd="/200", updated_at="2026-01-01T00:00:01Z"))
    assert store.entry_gets == 64
    raw_ids = await store.get("budget:acp:owner:alice")
    assert raw_ids is not None
    ids = decode_json(raw_ids)
    assert len(ids) == 200
    assert ids[0] == "s001"
    assert ids[-1] == "s200"

    await store.delete("budget:acp:entry:alice:s001")
    store.entry_gets = 0
    await index.put(ACPSessionMetadata(session_id="s201", owner="alice", cwd="/201", updated_at="2026-01-01T00:00:02Z"))
    assert store.entry_gets == 1
    raw_ids_after = await store.get("budget:acp:owner:alice")
    assert raw_ids_after is not None
    ids_after = decode_json(raw_ids_after)
    assert len(ids_after) == 200
    assert ids_after[0] == "s002"
    assert ids_after[-1] == "s201"


def test_acp_service_public_readonly_properties_match_payload_helpers() -> None:
    """ACPService exposes read-only capabilities, available_modes, and available_commands properties."""
    service = ACPService(
        runtime=AgentRuntime(
            agent=Agent(name="prop-agent", description="Prop agent"), model_provider=_ScriptedProvider([])
        ),
        config=ACPConfig(agent_name="prop-agent"),
    )
    assert service.capabilities == service._capabilities_payload()
    assert service.available_modes == service._available_modes()
    assert service.available_commands == service._available_commands()


@pytest.mark.parametrize(
    "bad_url",
    [
        "https://[::invalid/mcp",
        "https://user:pass@mcp.example.com/mcp",
        "http://169.254.169.254/latest/meta-data",
        "http://127.0.0.1:8080/mcp",
        "ftp://mcp.example.com/mcp",
    ],
    ids=["malformed-ipv6", "userinfo", "metadata-ip", "loopback-ip", "bad-scheme"],
)
async def test_validate_mcp_server_url_rejects_invalid_and_blocked_urls(bad_url: str) -> None:
    """_validate_mcp_server_url routes checks through core validation and raises ACPProtocolError(-32602)."""
    with pytest.raises(ACPProtocolError) as exc_info:
        await acp_service_mod._validate_mcp_server_url(
            bad_url,
            allowed_hosts=(),
            allow_private_addresses=False,
        )
    assert exc_info.value.code == -32602
