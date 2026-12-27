"""Unit tests for MCPCore tool dispatch, guards, confirmation gates, MRTR, and output formatting."""

import asyncio
import dataclasses
import datetime
import sqlite3
from collections.abc import AsyncGenerator, Generator, Mapping, Sequence
from pathlib import Path
from typing import Annotated, Any

import msgspec
import pytest

from tests._support.http import post_mcp, rpc_payload, stateless_mcp_request
from vertebra.agent.agents import Agent
from vertebra.agent.confirmation import AsyncConfirmationGate, SyncConfirmationGate
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
    current_agent_context,
    freeze_request_meta,
)
from vertebra.agent.core.guards import (
    BudgetExceededError,
    RateLimitExceededError,
    RequireRoles,
    TokenBucketGuard,
)
from vertebra.agent.core.jsonrpc import (
    INVALID_PARAMS,
    METHOD_NOT_FOUND,
    JSONRPCException,
)
from vertebra.agent.core.schema import SchemaBuilder, Tool, ToolTaskSupport, tool
from vertebra.agent.mcp import (
    CONFIRMATION_CONTEXT_KEY,
    CONFIRMATION_REQUIRED,
    CONFIRMATION_TOKEN_META_KEY,
    PERMISSION_DENIED,
    RATE_LIMITED,
    AsyncSkillSource,
    BlobContent,
    CacheMRTRStore,
    MCPConfig,
    MCPCore,
    MCPHttpHandler,
    MCPHttpRequest,
    MCPSkillsConfig,
    MRTRManager,
    PromptArgument,
    PromptMessage,
    Skill,
    SkillCatalog,
    SkillController,
    SkillFile,
    SkillIntegrityError,
    TextContent,
    ToolCallOutput,
    ToolRegistry,
    confirm_tool_call,
    mcp_tool,
)
from vertebra.agent.mcp._core.base import CONFIRMED_ACTION_CONTEXT_KEY
from vertebra.agent.mcp.client import MCPStreamableHttpClient
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, MCP_SESSION_PROTOCOL_VERSION
from vertebra.agent.mcp.protocol import MCP_HTTP_ACCEPT, stateless_request_meta
from vertebra.agent.mcp.skills_binding import SkillsBinding
from vertebra.agent.mcp.tasks import MCPTaskConfig, MCPTaskStore
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.agent.runtime import AgentRuntime, ModelDelta, TurnRequest
from vertebra.cache import AsyncCacheStore
from vertebra.di import (
    Dependency,
    DIContext,
    DIRegistry,
    NamedDependency,
    Provider,
    TypeDependency,
)
from vertebra.extensions.sqlspec import SQLSpecPlugin
from vertebra.extensions.sqlspec.adapters.sqlite import SQLiteSyncConfig, SQLiteSyncDriver
from vertebra.framework import Vertebra
from vertebra.typing import FrozenBaseStruct
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.validation import FrozenDict


async def test_mcp_service_tools_list_and_call() -> None:
    """Verify tool registration, tools/list pagination, and tools/call invocation with structured output."""
    service = MCPCore()

    @tool(name="calc_add", description="Add two integers")
    def add(a: int, b: int) -> int:
        return a + b

    @tool(name="get_media", description="Return binary media")
    def media() -> BlobContent:
        return BlobContent(type="blob", data="YmluYXJ5", mimeType="application/octet-stream")

    @dataclasses.dataclass
    class UserProfile:
        name: str
        role: str

    @tool(name="get_profile", description="Return user profile struct")
    def profile() -> UserProfile:
        return UserProfile(name="Alice", role="Admin")

    service.registry.register_tool(add)
    service.registry.register_tool(media)
    service.registry.register_tool(profile)

    tools_res = (await rpc_payload(service, "tools/list", context=AgentContext()))["result"]
    assert len(tools_res["tools"]) == 3
    tool_names = [t["name"] for t in tools_res["tools"]]
    assert "calc_add" in tool_names
    assert "get_media" in tool_names
    assert "get_profile" in tool_names

    add_res = (await rpc_payload(service, "tools/call", {"name": "calc_add", "arguments": {"a": 10, "b": 25}}))[
        "result"
    ]
    assert add_res["isError"] is False
    assert add_res["content"][0]["text"] == "35"

    media_res = (await rpc_payload(service, "tools/call", {"name": "get_media", "arguments": {}}))["result"]
    assert media_res["content"][0]["type"] == "blob"
    assert media_res["content"][0]["data"] == "YmluYXJ5"

    prof_res = (await rpc_payload(service, "tools/call", {"name": "get_profile", "arguments": {}}))["result"]
    assert prof_res["structuredContent"] == {"name": "Alice", "role": "Admin"}

    txt = TextContent(text="hello")
    blob = BlobContent(data="YmluYXJ5")
    arg = PromptArgument(name="topic")
    msg = PromptMessage(role="user", content=txt)
    frozen_items: tuple[object, ...] = (txt, blob, arg, msg)
    for item in frozen_items:
        assert isinstance(item, FrozenBaseStruct)
        assert isinstance(hash(item), int)


async def test_mcp_tool_call_requires_approved_confirmation_token() -> None:
    """A confirmation-gated tool runs only with an approved ticket issued for that tool."""
    gate = AsyncConfirmationGate()
    service = MCPCore(confirmation_gate=gate)
    calls: list[str] = []

    @tool(name="drop_workspace", description="Drop a workspace", requires_confirmation=True)
    def drop_workspace(workspace_id: str) -> str:
        calls.append(workspace_id)
        return f"dropped:{workspace_id}"

    @tool(name="archive_workspace", description="Archive a workspace", requires_confirmation=True)
    def archive_workspace(workspace_id: str) -> str:
        calls.append(f"archive:{workspace_id}")
        return f"archived:{workspace_id}"

    service.registry.register_tool(drop_workspace)
    service.registry.register_tool(archive_workspace)

    with pytest.raises(JSONRPCException) as first:
        await service.handle_tool_call({"name": "drop_workspace", "arguments": {"workspace_id": "w1"}})
    assert first.value.error.code == CONFIRMATION_REQUIRED
    assert first.value.error.data["tool"] == "drop_workspace"
    token = first.value.error.data["confirmationToken"]
    assert calls == []

    with pytest.raises(JSONRPCException) as unapproved:
        await service.handle_tool_call(
            {
                "name": "drop_workspace",
                "arguments": {"workspace_id": "w1"},
                "_meta": {CONFIRMATION_TOKEN_META_KEY: token},
            }
        )
    assert unapproved.value.error.code == CONFIRMATION_REQUIRED
    assert calls == []

    assert await gate.approve(token) is True
    with pytest.raises(JSONRPCException) as wrong_tool:
        await service.handle_tool_call(
            {
                "name": "archive_workspace",
                "arguments": {"workspace_id": "w1"},
                "_meta": {CONFIRMATION_TOKEN_META_KEY: token},
            }
        )
    assert wrong_tool.value.error.code == CONFIRMATION_REQUIRED
    assert calls == []

    with pytest.raises(JSONRPCException) as wrong_arguments:
        await service.handle_tool_call(
            {
                "name": "drop_workspace",
                "arguments": {"workspace_id": "w2"},
                "_meta": {CONFIRMATION_TOKEN_META_KEY: token},
            }
        )
    assert wrong_arguments.value.error.code == CONFIRMATION_REQUIRED
    assert calls == []

    result = await service.handle_tool_call(
        {"name": "drop_workspace", "arguments": {"workspace_id": "w1"}, "_meta": {CONFIRMATION_TOKEN_META_KEY: token}}
    )
    assert result["content"][0]["text"] == "dropped:w1"
    assert calls == ["w1"]

    consumed = await gate.get_ticket(token)
    assert consumed is not None
    assert consumed.status == "consumed"

    with pytest.raises(JSONRPCException) as replayed:
        await service.handle_tool_call(
            {
                "name": "drop_workspace",
                "arguments": {"workspace_id": "w1"},
                "_meta": {CONFIRMATION_TOKEN_META_KEY: token},
            }
        )
    assert replayed.value.error.code == CONFIRMATION_REQUIRED
    assert replayed.value.error.data["confirmationToken"] != token
    assert calls == ["w1"]


async def test_mcp_confirmation_rejects_approval_by_another_owner() -> None:
    """A failed approval by another owner changes no gate state and leaves the call blocked."""
    gate = AsyncConfirmationGate()
    service = MCPCore(confirmation_gate=gate)
    calls: list[str] = []

    @tool(name="drop_workspace", description="Drop a workspace", requires_confirmation=True)
    def drop_workspace(workspace_id: str) -> str:
        calls.append(workspace_id)
        return f"dropped:{workspace_id}"

    service.registry.register_tool(drop_workspace)
    alice = AgentContext(identity=CallerIdentity(user_id="alice"))
    call = {"name": "drop_workspace", "arguments": {"workspace_id": "w1"}}

    with pytest.raises(JSONRPCException) as first:
        await service.handle_tool_call(call, context=alice)
    token = first.value.error.data["confirmationToken"]
    ticket = await gate.get_ticket(token)
    assert ticket is not None
    assert ticket.owner_id == "default:alice"

    assert await gate.approve(token) is False
    assert await gate.reject(token) is False
    assert await gate.approve(token, owner_id="default:mallory") is False
    ticket_after = await gate.get_ticket(token)
    assert ticket_after is not None
    assert ticket_after.status == "pending"
    assert await gate.is_approved(token, owner_id="default:alice") is False

    with pytest.raises(JSONRPCException) as blocked:
        await service.handle_tool_call({**call, "_meta": {CONFIRMATION_TOKEN_META_KEY: token}}, context=alice)
    assert blocked.value.error.code == CONFIRMATION_REQUIRED
    assert calls == []


def test_confirmation_gate_rejects_unknown_tokens() -> None:
    """Approving or rejecting an unknown token fails without recording the token."""
    gate = SyncConfirmationGate()
    assert gate.approve("unknown-token") is False
    assert gate.is_approved("unknown-token") is False
    assert gate.reject("unknown-token") is False
    assert gate.get_ticket("unknown-token") is None


class _Inner(msgspec.Struct):
    when: datetime.datetime
    label: str


class _Report(msgspec.Struct):
    count: int
    inner: _Inner


async def test_struct_tool_output_encodes_once_and_text_matches_structured() -> None:
    """A Struct result yields structured content equal to its builtins and text equal to its JSON."""
    result = _Report(count=2, inner=_Inner(when=datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=datetime.UTC), label="x"))
    core = MCPCore()

    @tool(name="get_report")
    def get_report() -> _Report:
        return result

    core.registry.register_tool(get_report)
    output = (await rpc_payload(core, "tools/call", {"name": "get_report", "arguments": {}}))["result"]
    assert output["structuredContent"] == decode_json(encode_json_bytes(result))
    assert decode_json(output["content"][0]["text"].encode()) == output["structuredContent"]


def _sync_pred_one_arg(arguments: dict[str, Any]) -> bool:
    return not bool(arguments.get("dry_run", False))


def _sync_pred_two_args(arguments: dict[str, Any], context: AgentContext | None) -> bool:
    is_admin = context is not None and "admin" in context.identity.roles
    return not bool(arguments.get("dry_run", False)) and not is_admin


async def _async_pred_one_arg(arguments: dict[str, Any]) -> bool:
    await asyncio.sleep(0)
    return not bool(arguments.get("dry_run", False))


async def _async_pred_two_args(arguments: dict[str, Any], context: AgentContext | None) -> bool:
    await asyncio.sleep(0)
    is_admin = context is not None and "admin" in context.identity.roles
    return not bool(arguments.get("dry_run", False)) and not is_admin


@pytest.mark.parametrize(
    ("predicate", "arguments", "roles", "expected"),
    [
        pytest.param(_sync_pred_one_arg, {"dry_run": True}, (), False, id="sync-1arg-dry-run"),
        pytest.param(_sync_pred_one_arg, {"dry_run": False}, (), True, id="sync-1arg-mutating"),
        pytest.param(_sync_pred_two_args, {"dry_run": False}, ("admin",), False, id="sync-2arg-admin-bypass"),
        pytest.param(_sync_pred_two_args, {"dry_run": False}, ("viewer",), True, id="sync-2arg-viewer-confirm"),
        pytest.param(_async_pred_one_arg, {"dry_run": True}, (), False, id="async-1arg-dry-run"),
        pytest.param(_async_pred_one_arg, {"dry_run": False}, (), True, id="async-1arg-mutating"),
        pytest.param(_async_pred_two_args, {"dry_run": False}, ("admin",), False, id="async-2arg-admin-bypass"),
        pytest.param(_async_pred_two_args, {"dry_run": False}, ("viewer",), True, id="async-2arg-viewer-confirm"),
    ],
)
async def test_conditional_requires_confirmation_predicates_and_serialization(
    predicate: Any,
    arguments: dict[str, Any],
    roles: tuple[str, ...],
    expected: bool,
) -> None:
    """Verify sync/async 1-arg and 2-arg confirmation predicates across Tool, decorators, controllers, routes, and runtime."""
    ctx = AgentContext(CallerIdentity(user_id="alice", tenant_id="t1", roles=roles, auth_scheme="jwt"))

    @tool(name="purge_records", description="Purge records", requires_confirmation=predicate)
    def purge_records(dry_run: bool = False) -> str:
        return f"purged:{dry_run}"

    assert purge_records.spec.requires_confirmation is True
    assert type(purge_records.spec.requires_confirmation) is bool
    assert b'"requires_confirmation":true' in encode_json_bytes(purge_records.spec)
    assert await purge_records.should_confirm(arguments, ctx) is expected

    class OpsController(SkillController):
        @mcp_tool(name="ctrl_purge", description="Controller purge", requires_confirmation=predicate)
        def ctrl_purge(self, dry_run: bool = False) -> str:
            return f"ctrl:{dry_run}"

    ctrl_tool = OpsController().get_tools()[0]
    assert ctrl_tool.spec.requires_confirmation is True
    assert await ctrl_tool.should_confirm(arguments, ctx) is expected

    reg = ToolRegistry()
    reg.register_tool(purge_records)
    reg.register_route_handler(
        lambda dry_run=False: f"route:{dry_run}",
        opt={
            "mcp_tool": "route_purge",
            "mcp_description": "Route purge",
            "mcp_requires_confirmation": predicate,
        },
    )
    route_tool = reg.get_tool("route_purge")
    assert isinstance(route_tool, Tool)
    assert route_tool.spec.requires_confirmation is True
    assert await route_tool.should_confirm(arguments, ctx) is expected

    class _SingleCallModel:
        def __init__(self) -> None:
            self.calls = 0

        async def stream_chat(
            self,
            messages: Any,
            tools: Any,
            instruction: str,
            *,
            context: Any = None,
        ) -> Any:
            _ = (messages, tools, instruction, context)
            self.calls += 1
            if self.calls == 1:
                yield ModelDelta(
                    event_type="tool_call",
                    call_id="c1",
                    tool_name="purge_records",
                    arguments=dict(arguments),
                )
            else:
                yield ModelDelta(event_type="delta", text="done")

    gate = AsyncConfirmationGate()
    runtime = AgentRuntime(
        agent=Agent(name="ops", tools=(purge_records,)),
        model_provider=_SingleCallModel(),
        confirmation_gate=gate,
    )
    run_result = await runtime.run_turn(TurnRequest(prompt="purge"), context=ctx)
    if expected:
        assert run_result.status == "confirmation_required"
        assert run_result.confirmation_ticket is not None
    else:
        assert run_result.status == "completed"
        assert run_result.text == "done"


class _ArgumentApprovalGate(AsyncConfirmationGate):
    """Confirmation gate that also accepts a pre-shared approval value carried in the tool arguments."""

    async def consume_call_approval(
        self,
        token: str | None,
        *,
        tool_name: str,
        arguments: Mapping[str, Any],
        owner_id: str | None = None,
        scope: tuple[str, str, str] | None = None,
    ) -> bool:
        if arguments.get("approval") == "pre-approved":
            return True
        return await super().consume_call_approval(
            token, tool_name=tool_name, arguments=arguments, owner_id=owner_id, scope=scope
        )


async def test_mcp_gate_approval_precedes_elicitation_and_marks_the_execution_context() -> None:
    """A gate approval runs the tool without an elicitation round, and every confirmed call carries the context marker."""
    markers: dict[str, Any] = {}

    def _record(label: str) -> str:
        ctx = current_agent_context()
        markers[label] = None if ctx is None else ctx.metadata.get(CONFIRMATION_CONTEXT_KEY)
        return label

    @tool(name="deploy_release", description="Deploy a release", requires_confirmation=True)
    def deploy_release(version: str, approval: str = "") -> str:
        _ = approval
        return _record(version)

    @tool(name="list_releases", description="List releases")
    def list_releases() -> str:
        return _record("list")

    registry = ToolRegistry()
    registry.register_tool(deploy_release)
    registry.register_tool(list_releases)
    core = MCPCore(registry=registry, config=MCPConfig(continuation=None), confirmation_gate=_ArgumentApprovalGate())
    alice = AgentContext(CallerIdentity(user_id="alice", tenant_id="t1", auth_scheme="jwt"))
    elicit_meta = stateless_request_meta(capabilities={"elicitation": {"form": {}}})

    async def _call(request_id: int, name: str, arguments: dict[str, Any], **extra: Any) -> dict[str, Any]:
        response = await post_mcp(
            core,
            {
                "jsonrpc": "2.0",
                "id": request_id,
                "method": "tools/call",
                "params": {"name": name, "arguments": arguments, "_meta": elicit_meta, **extra},
            },
            headers={
                "Accept": MCP_HTTP_ACCEPT,
                "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
                "Mcp-Method": "tools/call",
                "Mcp-Name": name,
            },
            context=alice,
        )
        result: dict[str, Any] = decode_json(response.body)["result"]
        return result

    pre_approved = await _call(1, "deploy_release", {"version": "1.0", "approval": "pre-approved"})
    challenge = await _call(2, "deploy_release", {"version": "2.0"})
    accepted = await _call(
        3,
        "deploy_release",
        {"version": "2.0"},
        requestState=challenge["requestState"],
        inputResponses={"confirm": {"action": "accept", "content": {"confirm": True}}},
    )
    unconfirmed = await _call(4, "list_releases", {})

    assert challenge["resultType"] == "input_required"
    assert [result["content"][0]["text"] for result in (pre_approved, accepted, unconfirmed)] == ["1.0", "2.0", "list"]
    assert markers == {"1.0": True, "2.0": True, "list": None}
    assert CONFIRMATION_CONTEXT_KEY not in alice.metadata


async def test_mcp_stateless_single_round_trip_mrtr_confirmation_and_dry_run_bypass() -> None:
    """Verify dry-runs skip confirmation and stateless elicitation executes on accept in one round trip."""
    executed: list[dict[str, Any]] = []

    @tool(
        name="deploy_release",
        description="Deploy a release",
        requires_confirmation=lambda args: not bool(args.get("dry_run", False)),
    )
    def deploy_release(version: str, dry_run: bool = False) -> dict[str, Any]:
        payload = {"version": version, "dry_run": dry_run}
        executed.append(payload)
        return payload

    registry = ToolRegistry()
    registry.register_tool(deploy_release)
    core = MCPCore(registry=registry, config=MCPConfig(continuation=None))
    alice = AgentContext(CallerIdentity(user_id="alice", tenant_id="t1", auth_scheme="jwt"))
    bob = AgentContext(CallerIdentity(user_id="bob", tenant_id="t1", auth_scheme="jwt"))

    dry_headers, dry_body = stateless_mcp_request(
        "tools/call",
        params={"name": "deploy_release", "arguments": {"version": "1.0", "dry_run": True}},
        request_id=1,
    )
    dry_resp = await post_mcp(core, dry_body, headers=dry_headers, context=alice)
    assert dry_resp.status == 200
    assert decode_json(dry_resp.body)["result"]["structuredContent"] == {"version": "1.0", "dry_run": True}
    assert len(executed) == 1

    no_elicit_headers, no_elicit_body = stateless_mcp_request(
        "tools/call",
        params={"name": "deploy_release", "arguments": {"version": "2.0", "dry_run": False}},
        request_id=2,
    )
    no_elicit_resp = await post_mcp(core, no_elicit_body, headers=no_elicit_headers, context=alice)
    assert no_elicit_resp.status == 200
    no_elicit_payload = decode_json(no_elicit_resp.body)
    assert no_elicit_payload["error"]["code"] == CONFIRMATION_REQUIRED
    assert len(executed) == 1

    elicit_meta = stateless_request_meta(capabilities={"elicitation": {"form": {}}})
    call_params = {
        "name": "deploy_release",
        "arguments": {"version": "2.0", "dry_run": False},
        "_meta": elicit_meta,
    }
    elicit_headers = {
        "Accept": MCP_HTTP_ACCEPT,
        "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
        "Mcp-Method": "tools/call",
        "Mcp-Name": "deploy_release",
    }
    challenge_resp = await post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": call_params},
        headers=elicit_headers,
        context=alice,
    )
    assert challenge_resp.status == 200
    challenge_result = decode_json(challenge_resp.body)["result"]
    assert challenge_result["resultType"] == "input_required"
    assert challenge_result["inputRequests"]["confirm"]["method"] == "elicitation/create"
    request_state = challenge_result["requestState"]
    assert len(executed) == 1

    tampered_resp = await post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                **call_params,
                "arguments": {"version": "9.9", "dry_run": False},
                "requestState": request_state,
                "inputResponses": {"confirm": {"action": "accept", "content": {"confirm": True}}},
            },
        },
        headers=elicit_headers,
        context=alice,
    )
    assert decode_json(tampered_resp.body)["error"]["code"] == INVALID_PARAMS

    wrong_owner_resp = await post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                **call_params,
                "requestState": request_state,
                "inputResponses": {"confirm": {"action": "accept", "content": {"confirm": True}}},
            },
        },
        headers=elicit_headers,
        context=bob,
    )
    assert decode_json(wrong_owner_resp.body)["error"]["code"] == INVALID_PARAMS
    assert len(executed) == 1

    accept_resp = await post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {
                **call_params,
                "requestState": request_state,
                "inputResponses": {"confirm": {"action": "accept", "content": {"confirm": True}}},
            },
        },
        headers=elicit_headers,
        context=alice,
    )
    assert accept_resp.status == 200
    assert decode_json(accept_resp.body)["result"]["structuredContent"] == {"version": "2.0", "dry_run": False}
    assert len(executed) == 2

    decline_challenge = await post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": call_params},
        headers=elicit_headers,
        context=alice,
    )
    decline_state = decode_json(decline_challenge.body)["result"]["requestState"]
    decline_resp = await post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 8,
            "method": "tools/call",
            "params": {
                **call_params,
                "requestState": decline_state,
                "inputResponses": {"confirm": {"action": "accept", "content": {"confirm": False}}},
            },
        },
        headers=elicit_headers,
        context=alice,
    )
    assert decode_json(decline_resp.body)["error"]["code"] == CONFIRMATION_REQUIRED
    assert len(executed) == 2

    cancel_challenge = await post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 9, "method": "tools/call", "params": call_params},
        headers=elicit_headers,
        context=alice,
    )
    cancel_state = decode_json(cancel_challenge.body)["result"]["requestState"]
    cancel_resp = await post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": {
                **call_params,
                "requestState": cancel_state,
                "inputResponses": {"confirm": {"action": "cancel"}},
            },
        },
        headers=elicit_headers,
        context=alice,
    )
    assert decode_json(cancel_resp.body)["error"]["code"] == CONFIRMATION_REQUIRED
    assert len(executed) == 2


async def test_mcp_confirmation_predicate_requires_bool_and_accept_requires_confirm_true(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify non-bool confirmation predicates raise TypeError, accept without confirm=True fails, and sessionless posts fall back."""
    ran: list[str] = []

    def _buggy_predicate(args: dict[str, Any]) -> Any:
        if args.get("path", "").startswith("/prod"):
            return True
        return None

    @tool(name="delete_path", description="Delete path", requires_confirmation=_buggy_predicate)
    async def delete_path(path: str) -> str:
        ran.append(path)
        return path

    @tool(name="strict_delete", description="Strict confirm", requires_confirmation=True)
    async def strict_delete(target: str) -> str:
        ran.append(target)
        return target

    core = MCPCore(config=MCPConfig(server_name="confirm-strict", confirmation_timeout_seconds=15.0))
    core.registry.register_tool(delete_path)
    core.registry.register_tool(strict_delete)

    with pytest.raises(TypeError, match="must return bool"):
        await delete_path.should_confirm({"path": "/tmp/x"})
    assert ran == []

    elicit_caps: dict[str, Any] = {"elicitation": {"form": {}}}
    caller = AgentContext(
        session_id="sess-no-sse",
        metadata={
            "mcp_session_id": "sess-no-sse",
            "mcp_client_capabilities": elicit_caps,
            "mcp_stateless_mode": False,
        },
    )
    with caplog.at_level("WARNING", logger="vertebra.agent.mcp.service"):
        challenge_raw = await core.handle_payload(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 10,
                    "method": "tools/call",
                    "params": {"name": "strict_delete", "arguments": {"target": "row-1"}},
                }
            ),
            caller,
        )
    assert challenge_raw is not None
    challenge = decode_json(challenge_raw)
    assert "requestState" in challenge["result"]
    assert challenge["result"]["inputRequests"]["confirm"]["params"]["requestedSchema"]["required"] == ["confirm"]
    assert any("ephemeral MCP continuation manager" in rec.message for rec in caplog.records)

    missing_confirm_raw = await core.handle_payload(
        encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": {
                    "name": "strict_delete",
                    "arguments": {"target": "row-1"},
                    "requestState": challenge["result"]["requestState"],
                    "inputResponses": {"confirm": {"action": "accept", "content": {}}},
                },
            }
        ),
        caller,
    )
    assert missing_confirm_raw is not None
    missing_confirm = decode_json(missing_confirm_raw)
    assert "error" in missing_confirm
    assert ran == []
    await core.aclose()


async def test_mcp_tool_exception_is_redacted_and_output_schema_checked() -> None:
    """Unexpected tool exceptions return generic text, and object outputSchema validates dict output."""
    core = MCPCore()

    @tool(name="explode")
    def explode() -> str:
        raise RuntimeError("sensitive internal database dsn")

    def bad_object_tool() -> Any:
        return "not-an-object"

    core.registry.register_tool(explode)
    core.registry.register_tool(
        Tool(
            bad_object_tool, name="bad_obj", output_schema={"type": "object", "properties": {"ok": {"type": "boolean"}}}
        )
    )

    err_res = (await rpc_payload(core, "tools/call", {"name": "explode", "arguments": {}}))["result"]
    assert err_res["isError"] is True
    assert err_res["content"] == [{"type": "text", "text": "Tool execution failed"}]
    assert "sensitive" not in err_res["content"][0]["text"]

    mismatch_res = (await rpc_payload(core, "tools/call", {"name": "bad_obj", "arguments": {}}))["result"]
    assert mismatch_res["isError"] is True
    assert "structuredContent" not in mismatch_res
    await core.aclose()


@pytest.mark.parametrize("block_type", ["text", "image", "audio", "resource", "resource_link"])
async def test_format_tool_output_skips_structured_content_for_raw_blocks_and_errors(block_type: str) -> None:
    """tools/call omits structuredContent for error results and raw MCP content-block dicts."""
    core = MCPCore()

    @tool(name="raw_block")
    def raw_block() -> dict[str, str]:
        return {"type": block_type, "text": "hello"}

    @tool(name="err_result")
    def err_result() -> ToolCallOutput:
        return ToolCallOutput(
            content=(TextContent(text='{"status":"bad"}'),),
            structuredContent={"status": "bad"},
            isError=True,
        )

    @tool(name="ok_result")
    def ok_result() -> dict[str, str]:
        return {"status": "ok"}

    core.registry.register_tool(raw_block)
    core.registry.register_tool(err_result)
    core.registry.register_tool(ok_result)

    block_output = (await rpc_payload(core, "tools/call", {"name": "raw_block", "arguments": {}}))["result"]
    assert "structuredContent" not in block_output

    error_output = (await rpc_payload(core, "tools/call", {"name": "err_result", "arguments": {}}))["result"]
    assert error_output["isError"] is True
    assert "structuredContent" not in error_output

    ok_output = (await rpc_payload(core, "tools/call", {"name": "ok_result", "arguments": {}}))["result"]
    assert ok_output["structuredContent"] == {"status": "ok"}


@pytest.mark.parametrize("promoted", [False, True], ids=["sync", "promoted-task"])
async def test_mcp_tool_guards_execute_once_with_token_bucket(promoted: bool) -> None:
    """A capacity-1 TokenBucketGuard is evaluated once per tools/call and rejects the second call with -32005."""
    core = MCPCore()
    bucket = TokenBucketGuard(rate_per_second=0.0, capacity=1.0)
    invocations: list[str] = []

    @tool(name="limited_op", guards=(bucket,))
    async def limited_op(item: str) -> str:
        invocations.append(item)
        return f"done:{item}"

    core.registry.register_tool(limited_op)
    ctx = AgentContext(identity=CallerIdentity(user_id="ana", tenant_id="t1"))
    meta: dict[str, Any] = {"io.modelcontextprotocol/task": True} if promoted else {}

    first_raw = await core.handle_payload(
        encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "limited_op", "arguments": {"item": "alpha"}, "_meta": meta},
            }
        ),
        context=ctx,
    )
    assert first_raw is not None
    first_parsed = decode_json(first_raw)
    assert "result" in first_parsed
    if promoted:
        task_id = first_parsed["result"]["task"]["taskId"]
        completed = await core.task_store.wait_for_result(task_id, owner_id="t1:ana", timeout_s=2)
        assert completed.result is not None
        assert completed.result["content"][0]["text"] == "done:alpha"
    else:
        assert first_parsed["result"]["content"][0]["text"] == "done:alpha"
    assert invocations == ["alpha"]

    second_raw = await core.handle_payload(
        encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "limited_op", "arguments": {"item": "beta"}, "_meta": meta},
            }
        ),
        context=ctx,
    )
    assert second_raw is not None
    second_parsed = decode_json(second_raw)
    assert second_parsed["error"]["code"] == RATE_LIMITED
    assert second_parsed["error"]["data"]["tool"] == "limited_op"
    assert "Rate limit exceeded" in second_parsed["error"]["data"]["reason"]
    assert invocations == ["alpha"]
    tasks_for_owner, _ = await core.task_store.list_for_owner("t1:ana")
    assert len(tasks_for_owner) == (1 if promoted else 0)


def _litestar_style_guard(connection: Any, route_handler: Any) -> None:
    _ = (connection, route_handler)


async def _budget_guard(ctx: AgentContext) -> None:
    _ = ctx
    msg = "Turn budget exhausted"
    raise BudgetExceededError(msg)


async def _rate_guard(ctx: AgentContext) -> None:
    _ = ctx
    msg = "Burst quota exceeded"
    raise RateLimitExceededError(msg)


@pytest.mark.parametrize("promoted", [False, True], ids=["sync", "promoted-task"])
@pytest.mark.parametrize(
    ("guard_factory", "expected_code", "expected_reason"),
    [
        (lambda: RequireRoles("admin"), PERMISSION_DENIED, "Caller lacks any required role"),
        (lambda: _litestar_style_guard, PERMISSION_DENIED, "Guard requires an HTTP connection"),
        (lambda: _rate_guard, RATE_LIMITED, "Burst quota exceeded"),
        (lambda: _budget_guard, RATE_LIMITED, "Turn budget exhausted"),
    ],
    ids=["role-denied", "two-arg-no-conn", "rate-limit", "budget-exceeded"],
)
async def test_mcp_tool_guard_errors_map_to_typed_codes_before_confirmation_and_promotion(
    promoted: bool,
    guard_factory: Any,
    expected_code: int,
    expected_reason: str,
) -> None:
    """Guard failures return -32004 or -32005 before issuing confirmation tickets or creating tasks."""
    gate = AsyncConfirmationGate()
    core = MCPCore(confirmation_gate=gate)
    executed: list[str] = []

    @tool(name="guarded_mutator", requires_confirmation=True, guards=(guard_factory(),))
    def guarded_mutator() -> str:
        executed.append("ran")
        return "ok"

    core.registry.register_tool(guarded_mutator)
    viewer = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="t1", roles=("viewer",)))
    meta: dict[str, Any] = {"io.modelcontextprotocol/task": True} if promoted else {}

    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={"MCP-Protocol-Version": "2025-11-25"},
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 9,
                    "method": "tools/call",
                    "params": {"name": "guarded_mutator", "arguments": {}, "_meta": meta},
                }
            ),
            context=viewer,
        )
    )
    assert resp.status == 200
    parsed = decode_json(resp.body)
    assert parsed["error"]["code"] == expected_code
    assert parsed["error"]["data"]["tool"] == "guarded_mutator"
    assert expected_reason in parsed["error"]["data"]["reason"]
    assert executed == []
    tasks_for_viewer, _ = await core.task_store.list_for_owner("t1:bob")
    assert tasks_for_viewer == []


async def test_mcp_blob_precheck_rejects_oversized_base64() -> None:
    """Binary media payloads exceeding max_blob_bytes fail before base64 decoding."""
    core = MCPCore(config=MCPConfig(max_blob_bytes=4))

    def big_image() -> BlobContent:
        return BlobContent(type="image", data="QUJDREVGRw==", mimeType="image/png")

    core.registry.register_tool(Tool(big_image, name="big_image", description="Returns oversized blob"))
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={
                "MCP-Protocol-Version": "2026-07-28",
                "Mcp-Method": "tools/call",
                "Mcp-Name": "big_image",
                "Accept": MCP_HTTP_ACCEPT,
            },
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {"name": "big_image", "arguments": {}, "_meta": stateless_request_meta()},
                }
            ),
        )
    )
    assert resp.status == 200
    assert b"max_blob_bytes" in resp.body
    await core.aclose()


async def test_mcp_core_native_di_resolution_lifo_teardown_and_tasks() -> None:
    """MCPCore resolves request/handler/app DI bindings, runs LIFO teardown, rejects spoofing, and works in tasks."""
    events: list[str] = []

    class AppConfig:
        def __init__(self, env: str) -> None:
            self.env = env

    class RequestDB:
        def __init__(self, user: str) -> None:
            self.user = user

    def make_app_cfg() -> AppConfig:
        events.append("app:enter")
        return AppConfig("prod")

    def make_request_db(ctx: TypeDependency[AgentContext]) -> Generator[RequestDB]:
        events.append("req:enter")
        try:
            yield RequestDB(ctx.identity.user_id or "anon")
        finally:
            events.append("req:exit")

    async def make_handler_token() -> AsyncGenerator[str]:
        events.append("handler:enter")
        try:
            yield "tok-42"
        finally:
            events.append("handler:exit")

    registry = DIRegistry(
        "mcp-core-di",
        [
            Provider(make_app_cfg, key=AppConfig, scope="app", sync_to_thread=False),
            Provider(make_request_db, key=RequestDB, scope="request"),
            Provider(make_handler_token, key="token", scope="handler"),
        ],
    )

    @mcp_tool(name="di_query")
    async def di_query(
        q: str,
        cfg: TypeDependency[AppConfig],
        db: TypeDependency[RequestDB],
        token: NamedDependency[str],
        reg: DIRegistry,
        di_ctx: DIContext,
    ) -> dict[str, Any]:
        events.append(f"tool:{q}")
        return {
            "q": q,
            "env": cfg.env,
            "user": db.user,
            "token": token,
            "has_reg": isinstance(reg, DIRegistry),
            "scope": di_ctx.scope,
        }

    core = MCPCore()
    core.bind_di(registry)
    core.registry.register_tool(di_query)

    listed = (await rpc_payload(core, "tools/list"))["result"]["tools"]
    assert list(listed[0]["inputSchema"]["properties"].keys()) == ["q"]

    caller = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    call_res = await rpc_payload(core, "tools/call", {"name": "di_query", "arguments": {"q": "hello"}}, context=caller)
    assert call_res["result"]["structuredContent"] == {
        "q": "hello",
        "env": "prod",
        "user": "alice",
        "token": "tok-42",
        "has_reg": True,
        "scope": "handler",
    }
    assert events == ["app:enter", "req:enter", "handler:enter", "tool:hello", "handler:exit", "req:exit"]

    spoof_res = await rpc_payload(
        core,
        "tools/call",
        {"name": "di_query", "arguments": {"q": "bad", "token": "forged"}},
        context=caller,
    )
    assert spoof_res["error"]["code"] == INVALID_PARAMS
    assert events == ["app:enter", "req:enter", "handler:enter", "tool:hello", "handler:exit", "req:exit"]

    task_res = await rpc_payload(
        core,
        "tools/call",
        {
            "name": "di_query",
            "arguments": {"q": "bg"},
            "_meta": {"io.modelcontextprotocol/task": True},
        },
        context=caller,
    )
    task_id = task_res["result"]["task"]["taskId"]
    completed = await core.task_store.wait_for_result(task_id, owner_id="t1:alice", timeout_s=2)
    assert completed.result is not None
    assert completed.result["structuredContent"]["q"] == "bg"
    assert completed.result["structuredContent"]["user"] == "alice"
    assert events[-4:] == ["req:enter", "handler:enter", "tool:bg", "handler:exit"] or events[-5:] == [
        "req:enter",
        "handler:enter",
        "tool:bg",
        "handler:exit",
        "req:exit",
    ]
    await core.aclose()


async def test_agent_plugin_native_mount_binds_app_di_registry() -> None:
    """AgentPlugin._mount_native_protocols binds app.dependency_registry and app.dependency_context to MCPCore."""

    class Greeter:
        def greet(self, who: str) -> str:
            return f"hi {who}"

    @mcp_tool(name="say_hi")
    def say_hi(who: str, greeter: Annotated[Greeter, Dependency(Greeter)]) -> str:
        return greeter.greet(who)

    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig()), tools=[say_hi])
    app = Vertebra(
        dependencies={Greeter: Provider(Greeter, key=Greeter, scope="app")},
        plugins=[plugin],
    )
    assert plugin.mcp_service is not None
    assert plugin.mcp_service._di_registry is app.dependency_registry
    assert plugin.mcp_service._app_di_context is app.dependency_context

    res = await rpc_payload(plugin.mcp_service, "tools/call", {"name": "say_hi", "arguments": {"who": "ada"}})
    assert res["result"]["content"][0]["text"] == "hi ada"
    await plugin.mcp_service.aclose()


async def test_frozen_agent_context_meta_and_fork_preservation() -> None:
    """params._meta is deeply frozen onto execution and task contexts without mutating the caller context."""
    deep: dict[str, Any] = {"leaf": [1, 2]}
    current = deep
    for idx in range(250):
        nested: dict[str, Any] = {"lvl": idx}
        current["child"] = nested
        current = nested
    frozen_deep = freeze_request_meta(deep)
    assert isinstance(frozen_deep, FrozenDict)
    assert frozen_deep["leaf"] == (1, 2)
    with pytest.raises(TypeError):
        frozen_deep["x"] = 1

    observed: list[Any] = []

    @tool(name="inspect_meta")
    def inspect_meta(context: AgentContext) -> dict[str, Any]:
        observed.append(context.meta)
        assert isinstance(context.meta, FrozenDict)
        assert isinstance(context.meta["tags"], tuple)
        assert isinstance(context.meta["nested"], FrozenDict)
        assert context.fork().meta is context.meta
        with pytest.raises(TypeError):
            cast_meta: Any = context.meta
            cast_meta["mutated"] = True
        return {"trace": context.meta["trace"], "tags": list(context.meta["tags"])}

    core = MCPCore()
    core.registry.register_tool(inspect_meta)
    caller = AgentContext(identity=CallerIdentity(user_id="u1", tenant_id="t1"))
    assert caller.meta is None

    res = await rpc_payload(
        core,
        "tools/call",
        {
            "name": "inspect_meta",
            "arguments": {},
            "_meta": {"trace": "abc", "tags": ["a", "b"], "nested": {"k": [1, 2]}},
        },
        context=caller,
    )
    assert res["result"]["structuredContent"] == {"trace": "abc", "tags": ["a", "b"]}
    assert caller.meta is None
    assert len(observed) == 1

    task_res = await rpc_payload(
        core,
        "tools/call",
        {
            "name": "inspect_meta",
            "arguments": {},
            "_meta": {"trace": "bg-trace", "tags": ["t"], "nested": {"k": []}, "io.modelcontextprotocol/task": True},
        },
        context=caller,
    )
    task_id = task_res["result"]["task"]["taskId"]
    completed = await core.task_store.wait_for_result(task_id, owner_id="t1:u1", timeout_s=2)
    assert completed.result is not None
    assert completed.result["structuredContent"] == {"trace": "bg-trace", "tags": ["t"]}
    assert caller.meta is None
    await core.aclose()


async def test_imperative_confirm_tool_call_with_async_mrtr_store_and_task_promotion() -> None:
    """Imperative confirm_tool_call drives async MRTR confirmation and propagates confirmed_action to tasks."""
    cache = AsyncCacheStore("memory://")
    manager = MRTRManager(
        signing_key=b"s" * 32,
        store=CacheMRTRStore(cache),
        namespace="confirm-test",
    )
    executed: list[str] = []

    @tool(name="purge_records")
    async def purge_records(target: str) -> Any:
        prompt = confirm_tool_call(f"Purge {target}?", confirmation_id=f"purge:{target}")
        if prompt is not None:
            return prompt
        ctx = current_agent_context()
        assert ctx is not None
        assert ctx.metadata.get(CONFIRMED_ACTION_CONTEXT_KEY) == f"purge:{target}"
        executed.append(target)
        return {"purged": target}

    core = MCPCore(config=MCPConfig(continuation=manager))
    core.registry.register_tool(purge_records)
    caller = AgentContext(
        identity=CallerIdentity(user_id="alice", tenant_id="t1"),
        metadata={
            "mcp_stateless_mode": True,
            "mcp_client_capabilities": {"elicitation": {"form": {}}},
        },
    )

    first = await core.handle_tool_call({"name": "purge_records", "arguments": {"target": "logs"}}, context=caller)
    assert first["resultType"] == "input_required"
    assert "requestState" in first
    assert first["inputRequests"]["confirm"]["method"] == "elicitation/create"
    assert executed == []

    second = await core.handle_tool_call(
        {
            "name": "purge_records",
            "arguments": {"target": "logs"},
            "requestState": first["requestState"],
            "inputResponses": {"confirm": {"action": "accept", "content": {"confirm": True}}},
        },
        context=caller,
    )
    assert second["structuredContent"] == {"purged": "logs"}
    assert executed == ["logs"]

    declined_first = await core.handle_tool_call(
        {"name": "purge_records", "arguments": {"target": "audit"}}, context=caller
    )
    with pytest.raises(JSONRPCException) as decline_exc:
        await core.handle_tool_call(
            {
                "name": "purge_records",
                "arguments": {"target": "audit"},
                "requestState": declined_first["requestState"],
                "inputResponses": {"confirm": {"action": "decline"}},
            },
            context=caller,
        )
    assert decline_exc.value.error.code == CONFIRMATION_REQUIRED
    assert executed == ["logs"]

    task_core = MCPCore(config=MCPConfig(continuation=manager, session_task_dialect=True))
    task_core.registry.register_tool(purge_records)
    session_caller = AgentContext(
        identity=CallerIdentity(user_id="alice", tenant_id="t1"),
        metadata={"mcp_client_capabilities": {"elicitation": {"form": {}}}},
    )
    first_task_round = await task_core.handle_tool_call(
        {"name": "purge_records", "arguments": {"target": "bg-logs"}},
        context=session_caller,
    )
    assert first_task_round["resultType"] == "input_required"
    promoted_res = await task_core.handle_tool_call(
        {
            "name": "purge_records",
            "arguments": {"target": "bg-logs"},
            "_meta": {"io.modelcontextprotocol/task": True},
            "requestState": first_task_round["requestState"],
            "inputResponses": {"confirm": {"action": "accept", "content": {"confirm": True}}},
        },
        context=session_caller,
    )
    task_id = promoted_res["task"]["taskId"]
    completed_task = await task_core.task_store.wait_for_result(task_id, owner_id="t1:alice", timeout_s=2)
    assert completed_task.result is not None
    assert completed_task.result["structuredContent"] == {"purged": "bg-logs"}
    assert executed == ["logs", "bg-logs"]

    await task_core.aclose()
    await core.aclose()
    await cache.aclose()


async def test_closure_local_di_type_dependency_stripped_from_schema_and_resolved() -> None:
    """Closure-local and function-local TypeDependency annotations are stripped from inputSchema and resolved via DI."""

    def make_closure_tool() -> tuple[type[Any], Any]:
        class ClosureSvc:
            def __init__(self, prefix: str) -> None:
                self.prefix = prefix

            def format(self, text: str) -> str:
                return f"{self.prefix}:{text}"

        def closure_tool(text: "str", svc: "TypeDependency[ClosureSvc]") -> "str":
            assert isinstance(svc, ClosureSvc)
            return svc.format(text)

        return ClosureSvc, closure_tool

    closure_svc_cls, closure_fn = make_closure_tool()

    class LocalSvc:
        def __init__(self, suffix: str) -> None:
            self.suffix = suffix

        def tag(self, text: str) -> str:
            return f"{text}:{self.suffix}"

    @mcp_tool(name="local_svc_tool")
    def local_svc_tool(text: "str", svc: "TypeDependency[LocalSvc]") -> "str":
        return svc.tag(text)

    class _CallableHelper:
        def __call__(self, value: int) -> int:
            return value + 1

    assert SchemaBuilder.resolve_callable_hints(_CallableHelper()) == {"value": int, "return": int}

    registry = DIRegistry(
        "mcp-local-svc",
        [
            Provider(lambda: closure_svc_cls("closure"), key=closure_svc_cls, scope="app", sync_to_thread=False),
            Provider(lambda: LocalSvc("local"), key=LocalSvc, scope="app", sync_to_thread=False),
        ],
    )

    core = MCPCore()
    core.bind_di(registry)
    core.registry.register_tool(Tool(closure_fn, name="closure_svc_tool"))
    core.registry.register_tool(local_svc_tool)

    try:
        listed = (await rpc_payload(core, "tools/list"))["result"]["tools"]
        by_name = {entry["name"]: entry for entry in listed}
        assert list(by_name["closure_svc_tool"]["inputSchema"]["properties"].keys()) == ["text"]
        assert list(by_name["local_svc_tool"]["inputSchema"]["properties"].keys()) == ["text"]

        closure_res = await rpc_payload(
            core,
            "tools/call",
            {"name": "closure_svc_tool", "arguments": {"text": "alpha"}},
        )
        assert closure_res["result"]["content"][0]["text"] == "closure:alpha"

        local_res = await rpc_payload(
            core,
            "tools/call",
            {"name": "local_svc_tool", "arguments": {"text": "beta"}},
        )
        assert local_res["result"]["content"][0]["text"] == "beta:local"
    finally:
        await core.aclose()


@pytest.mark.parametrize("use_instance", [False, True], ids=["unresolved-return", "callable-instance"])
async def test_tool_preserves_resolvable_dependency_hints(use_instance: bool) -> None:
    """A forward reference to an injected parameter stays private and resolves at dispatch."""

    class Service:
        def format(self, text: str) -> str:
            return f"bound:{text}"

    def handler(text: str, svc: "TypeDependency[Service]") -> str:
        return svc.format(text)

    handler.__annotations__["return"] = "MissingReturnType"

    class Handler:
        def __call__(self, text: str, svc: "TypeDependency[Service]") -> str:
            return svc.format(text)

    target = Tool(Handler() if use_instance else handler, name="format")
    assert target.input_schema["properties"] == {"text": {"type": "string"}}
    assert target.input_schema["required"] == ["text"]

    core = MCPCore()
    core.bind_di(DIRegistry("mcp-hints", [Provider(Service, key=Service, scope="app")]))
    core.registry.register_tool(target)
    try:
        response = await rpc_payload(core, "tools/call", {"name": "format", "arguments": {"text": "ok"}})
        assert response["result"]["content"][0]["text"] == "bound:ok"
    finally:
        await core.aclose()


def test_freeze_request_meta_handles_tuples_sets_dags_and_rejects_cycles() -> None:
    """freeze_request_meta deeply freezes tuples and sets, allows shared DAG nodes, and rejects cyclic graphs."""
    shared = {"flag": [1, 2]}
    payload: dict[str, Any] = {
        "tuple_nested": ({"k": [3, 4]}, [{"m": 5}]),
        "tags": {"alpha", "beta"},
        "first": shared,
        "second": shared,
    }
    frozen = freeze_request_meta(payload)
    assert isinstance(frozen, FrozenDict)
    assert isinstance(frozen["tuple_nested"], tuple)
    assert isinstance(frozen["tuple_nested"][0], FrozenDict)
    assert frozen["tuple_nested"][0]["k"] == (3, 4)
    assert isinstance(frozen["tuple_nested"][1], tuple)
    assert isinstance(frozen["tuple_nested"][1][0], FrozenDict)
    assert frozen["tuple_nested"][1][0]["m"] == 5
    assert isinstance(frozen["tags"], frozenset)
    assert frozen["tags"] == frozenset({"alpha", "beta"})
    assert frozen["first"] == FrozenDict({"flag": (1, 2)})
    assert frozen["second"] == FrozenDict({"flag": (1, 2)})

    with pytest.raises(TypeError):
        frozen["tuple_nested"][0]["k"] = "mutated"

    cyclic_dict: dict[str, Any] = {}
    cyclic_dict["self"] = cyclic_dict
    with pytest.raises(ValueError, match="Cyclic reference in request metadata"):
        freeze_request_meta(cyclic_dict)

    cyclic_list: list[Any] = []
    cyclic_list.append(cyclic_list)
    with pytest.raises(ValueError, match="Cyclic reference in request metadata"):
        freeze_request_meta({"items": cyclic_list})

    holder: dict[str, Any] = {}
    holder["loop"] = (holder,)
    with pytest.raises(ValueError, match="Cyclic reference in request metadata"):
        freeze_request_meta(holder)


async def test_mcp_skills_catalog_and_integrity_error() -> None:
    """Verify progressive skill disclosure, directory reading, and SHA-256 integrity verification."""
    skill = Skill.build(
        name="oracle-expert",
        description="Oracle DB skills",
        body="# Oracle Expert Skill\nInstructions here.",
        files={
            "SKILL.md": "# Oracle Expert Skill\nInstructions here.",
            "references/cheatsheet.txt": "SQL*Plus commands",
        },
        frontmatter={"name": "oracle-expert", "tags": ["oracle", "db"]},
    )
    catalog = SkillCatalog(skills=[skill])
    service = MCPCore(skill_catalog=catalog)

    ctx = AgentContext()
    skills_list = (await rpc_payload(service, "skills/list", context=ctx))["result"]
    assert len(skills_list["skills"]) == 1
    assert skills_list["skills"][0]["name"] == "oracle-expert"

    skill_get = (await rpc_payload(service, "skills/get", {"name": "oracle-expert"}, context=ctx))["result"]
    assert skill_get["skill"]["name"] == "oracle-expert"
    assert "references/cheatsheet.txt" in skill_get["skill"]["files"]

    dir_read = (await rpc_payload(service, "resources/directory/read", {"uri": "skill://oracle-expert"}, context=ctx))[
        "result"
    ]
    assert "SKILL.md" in dir_read["files"]

    file_read = (
        await rpc_payload(
            service, "resources/read", {"uri": "skill://oracle-expert/references/cheatsheet.txt"}, context=ctx
        )
    )["result"]
    assert file_read["contents"][0]["text"] == "SQL*Plus commands"

    tampered_file = skill.files["references/cheatsheet.txt"]
    bad_file = type(tampered_file)(
        path=tampered_file.path,
        digest="sha256:0000000000000000000000000000000000000000000000000000000000000000",
        size_bytes=tampered_file.size_bytes,
        mime_type=tampered_file.mime_type,
        content_bytes=b"tampered content",
    )
    tampered_skill = Skill(
        name=skill.name,
        description=skill.description,
        body=skill.body,
        files={"references/cheatsheet.txt": bad_file},
    )
    bad_catalog = SkillCatalog(skills=[tampered_skill])
    with pytest.raises(SkillIntegrityError):
        await bad_catalog.read_file("skill://oracle-expert/references/cheatsheet.txt")


async def test_mcp_skills_read_file_and_client_methods() -> None:
    """MCPCore exposes SEP-2640 skills/read_file and MCPStreamableHttpClient supports read_skill_file and set_logging_level."""
    skill = Skill.build(
        "deploy",
        "Deployment playbook",
        body="# Deploy\nRun checks.",
        files={"SKILL.md": "# Deploy\nRun checks.", "notes/check.txt": "all good"},
    )
    catalog = SkillCatalog([skill])
    core = MCPCore(config=MCPConfig(skills_enabled=True, logging=True), skill_catalog=catalog)

    async def in_memory_transport(_url: str, headers: dict[str, str], body: bytes) -> tuple[int, dict[str, str], bytes]:
        resp = await core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=headers, body=body))
        return resp.status, resp.headers, resp.body

    ctx = AgentContext()
    res_by_name = (
        await rpc_payload(core, "skills/read_file", {"name": "deploy", "path": "notes/check.txt"}, context=ctx)
    )["result"]
    assert res_by_name["contents"][0]["text"] == "all good"
    res_by_uri = (await rpc_payload(core, "skills/read_file", {"uri": "skill://deploy/SKILL.md"}, context=ctx))[
        "result"
    ]
    assert "Run checks." in res_by_uri["contents"][0]["text"]

    trav_res = await rpc_payload(core, "skills/read_file", {"name": "deploy", "path": "../secret.txt"}, context=ctx)
    assert trav_res["error"]["code"] == INVALID_PARAMS

    client = MCPStreamableHttpClient("https://mcp.example.com/mcp", mode="session", transport=in_memory_transport)
    read_res = await client.read_skill_file("deploy", "notes/check.txt")
    assert read_res["contents"][0]["text"] == "all good"
    log_res = await client.set_logging_level("warning")
    assert isinstance(log_res, dict)
    with pytest.raises(ValueError, match="Invalid MCP log level"):
        await client.set_logging_level("verbose")

    await core.aclose()


class _TenantAsyncSkillSource:
    def __init__(self) -> None:
        self._skills_by_tenant: dict[str, list[Skill]] = {
            "acme": [
                Skill.from_content(
                    "---\nname: acme-runbook\ndescription: Acme ops\n---\nAcme instructions",
                    files={"notes/ops.txt": "acme-only"},
                )
            ],
            "globex": [
                Skill.from_content(
                    "---\nname: globex-runbook\ndescription: Globex ops\n---\nGlobex instructions",
                    files={"notes/ops.txt": "globex-only"},
                )
            ],
        }

    async def list_skills(self, context: AgentContext | None) -> Sequence[Skill]:
        tenant = context.identity.tenant_id if context is not None else "default"
        return list(self._skills_by_tenant.get(tenant, ()))

    async def get_skill(self, context: AgentContext | None, name: str) -> Skill | None:
        for skill in await self.list_skills(context):
            if skill.name == name:
                return skill
        return None

    async def read_file(self, context: AgentContext | None, skill: Skill, file: SkillFile) -> bytes:
        del context, skill
        assert file.content_bytes is not None
        return file.content_bytes


async def test_mcp_core_dynamic_async_skill_source_per_request_isolation_and_well_known() -> None:
    """Dynamic AsyncSkillSource serves per-tenant skills in session/stateless modes and is omitted from well-known."""
    source = _TenantAsyncSkillSource()
    assert isinstance(source, AsyncSkillSource)
    catalog = SkillCatalog.from_config(MCPSkillsConfig(paths=(), sources=(source,)))
    assert catalog.has_dynamic_sources is True

    core = MCPCore(config=MCPConfig(skills_enabled=True), skill_catalog=catalog)
    handler = MCPHttpHandler(core)
    assert handler.well_known()["skills"] == []

    acme_ctx = AgentContext(identity=CallerIdentity(user_id="u1", tenant_id="acme"))
    globex_ctx = AgentContext(identity=CallerIdentity(user_id="u2", tenant_id="globex"))

    acme_list = (await rpc_payload(core, "skills/list", context=acme_ctx))["result"]["skills"]
    globex_list = (await rpc_payload(core, "skills/list", context=globex_ctx))["result"]["skills"]
    assert [s["name"] for s in acme_list] == ["acme-runbook"]
    assert [s["name"] for s in globex_list] == ["globex-runbook"]

    acme_read = (
        await rpc_payload(
            core,
            "skills/read_file",
            {"name": "acme-runbook", "path": "notes/ops.txt"},
            context=acme_ctx,
        )
    )["result"]
    assert acme_read["contents"][0]["text"] == "acme-only"

    cross_get = await rpc_payload(core, "skills/get", {"name": "acme-runbook"}, context=globex_ctx)
    assert cross_get["error"]["code"] == INVALID_PARAMS

    acme_res = (await rpc_payload(core, "resources/list", context=acme_ctx))["result"]["resources"]
    assert any(r["uri"] == "skill://acme-runbook/notes/ops.txt" for r in acme_res)
    assert not any("globex-runbook" in r["uri"] for r in acme_res)

    acme_dir = (await rpc_payload(core, "resources/directory/read", {"uri": "skill://acme-runbook"}, context=acme_ctx))[
        "result"
    ]["files"]
    assert "notes/ops.txt" in acme_dir

    binding = SkillsBinding(catalog)
    stateless_acme = (await binding.list_skills({}, acme_ctx))["skills"]
    stateless_globex = (await binding.list_skills({}, globex_ctx))["skills"]
    assert [entry["frontmatter"]["name"] for entry in stateless_acme] == ["acme-runbook"]
    assert [entry["frontmatter"]["name"] for entry in stateless_globex] == ["globex-runbook"]
    stateless_read = await binding.read_resource({"uri": "skill://globex-runbook/notes/ops.txt"}, globex_ctx)
    assert stateless_read["contents"][0]["text"] == "globex-only"

    await core.aclose()


async def test_mcp_tool_is_error_and_output_schema_mismatch_rollback_sqlspec_session(
    tmp_path: Path,
) -> None:
    """ToolCallOutput(isError=True) and outputSchema mismatch set response_status=500 inside DIContext and roll back SQLSpec."""
    db_path = tmp_path / "mcp_rollback.db"
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("CREATE TABLE items (name TEXT NOT NULL)")
        conn.commit()
    finally:
        conn.close()

    observed_statuses: list[int | None] = []

    def track_status(di_ctx: DIContext) -> Generator[str]:
        try:
            yield "tracked"
        finally:
            observed_statuses.append(di_ctx.response_status)

    @mcp_tool(name="insert_error")
    def insert_error(
        session: Annotated[SQLiteSyncDriver, Dependency("db_session")],
        _tracker: Annotated[str, Dependency("status_tracker")],
    ) -> ToolCallOutput:
        session.begin()
        session.execute("INSERT INTO items (name) VALUES (?)", ("rolled-back-error",))
        return ToolCallOutput(content=(TextContent(text="domain error"),), isError=True)

    def insert_bad_schema(
        session: Annotated[SQLiteSyncDriver, Dependency("db_session")],
        _tracker: Annotated[str, Dependency("status_tracker")],
    ) -> Any:
        session.begin()
        session.execute("INSERT INTO items (name) VALUES (?)", ("rolled-back-schema",))
        return "not-an-object"

    @mcp_tool(name="insert_ok")
    def insert_ok(
        session: Annotated[SQLiteSyncDriver, Dependency("db_session")],
        _tracker: Annotated[str, Dependency("status_tracker")],
    ) -> dict[str, bool]:
        session.begin()
        session.execute("INSERT INTO items (name) VALUES (?)", ("committed-ok",))
        return {"ok": True}

    sql_config = SQLiteSyncConfig(
        connection_config={"database": str(db_path)},
        extension_config={"vertebra": {"commit_mode": "autocommit", "session_key": "db_session"}},
        share_pool=False,
    )
    agent_plugin = AgentPlugin(
        AgentPluginConfig(mcp=MCPConfig(server_name="sqlspec-rollback-test")),
        tools=[
            insert_error,
            Tool(
                insert_bad_schema,
                name="insert_bad_schema",
                output_schema={"type": "object", "properties": {"ok": {"type": "boolean"}}},
            ),
            insert_ok,
        ],
    )
    app = Vertebra(
        dependencies={"status_tracker": Provider(track_status, key="status_tracker", scope="request")},
        plugins=[SQLSpecPlugin(config=sql_config), agent_plugin],
    )
    assert agent_plugin.mcp_service is not None

    try:
        err_res = await rpc_payload(agent_plugin.mcp_service, "tools/call", {"name": "insert_error", "arguments": {}})
        assert err_res["result"]["isError"] is True

        schema_res = await rpc_payload(
            agent_plugin.mcp_service, "tools/call", {"name": "insert_bad_schema", "arguments": {}}
        )
        assert schema_res["result"]["isError"] is True

        ok_res = await rpc_payload(agent_plugin.mcp_service, "tools/call", {"name": "insert_ok", "arguments": {}})
        assert ok_res["result"]["isError"] is False
        assert ok_res["result"]["structuredContent"] == {"ok": True}

        assert observed_statuses == [500, 500, None]
    finally:
        await app.shutdown()

    verify_conn = sqlite3.connect(db_path)
    try:
        rows = verify_conn.execute("SELECT name FROM items ORDER BY name").fetchall()
    finally:
        verify_conn.close()
    assert rows == [("committed-ok",)]


async def test_mcp_tool_di_bindings_cached_and_invalidated_on_provider_change(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated DI tool calls reuse cached bindings and invalidate when registry providers change."""
    registry = DIRegistry("mcp-cache", ())
    registry.register(Provider(lambda: "hello", key="greeting", scope="app", sync_to_thread=False))
    core = MCPCore(di_registry=registry)

    @tool(name="greet")
    def greet(name: str, greeting: Annotated[str, Dependency("greeting")]) -> str:
        return f"{greeting}, {name}"

    core.registry.register_tool(greet)

    resolve_calls = 0
    original_resolve = DIRegistry.resolve_callable_bindings

    def _counting_resolve(self: DIRegistry, *args: Any, **kwargs: Any) -> Any:
        nonlocal resolve_calls
        if args and args[0] is greet.fn:
            resolve_calls += 1
        return original_resolve(self, *args, **kwargs)

    monkeypatch.setattr(DIRegistry, "resolve_callable_bindings", _counting_resolve)

    first = await core.handle_tool_call({"name": "greet", "arguments": {"name": "world"}})
    second = await core.handle_tool_call({"name": "greet", "arguments": {"name": "again"}})
    assert first["content"][0]["text"] == "hello, world"
    assert second["content"][0]["text"] == "hello, again"
    assert resolve_calls == 1

    registry.register(Provider(lambda: "v2", key="extra", scope="request", sync_to_thread=False))
    third = await core.handle_tool_call({"name": "greet", "arguments": {"name": "rebuilt"}})
    assert third["content"][0]["text"] == "hello, rebuilt"
    assert resolve_calls == 2
    await core.aclose()


@pytest.mark.parametrize(
    ("protocol_version", "stateless", "expect_execution"),
    [
        (MCP_SESSION_PROTOCOL_VERSION, False, True),
        (MCP_PROTOCOL_VERSION, True, False),
        (MCP_PROTOCOL_VERSION, False, False),
        ("2025-06-18", False, False),
        ("2025-03-26", False, False),
    ],
)
async def test_tools_list_execution_task_support_by_protocol_version(
    protocol_version: str,
    stateless: bool,
    expect_execution: bool,
) -> None:
    """Emit execution.taskSupport only on 2025-11-25 without mutating cached projections."""
    core = MCPCore(MCPConfig())
    task_modes: dict[str, ToolTaskSupport | None] = {
        "plain_tool": None,
        "forbidden_tool": "forbidden",
        "optional_tool": "optional",
        "required_tool": "required",
    }
    for name, mode in task_modes.items():

        def _make_fn(tool_name: str) -> Any:
            def _fn() -> str:
                return tool_name

            return _fn

        core.registry.register_tool(tool(name=name, task_support=mode)(_make_fn(name)))

    cached_before = {
        name: core.registry.project_mcp_tool(spec, apps_enabled=False)
        for name in task_modes
        if (spec := core.registry.get_spec(name)) is not None
    }
    for cached in cached_before.values():
        assert "execution" not in cached

    context = AgentContext(
        metadata={
            "mcp_protocol_version": protocol_version,
            "mcp_stateless_mode": stateless,
        }
    )
    try:
        raw = await core.handle_payload(
            encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}),
            context=context,
        )
        assert raw is not None
        listing = decode_json(raw)["result"]
        by_name = {item["name"]: item for item in listing["tools"]}
        for name, mode in task_modes.items():
            if expect_execution and mode is not None:
                assert by_name[name]["execution"] == {"taskSupport": mode}
            else:
                assert "execution" not in by_name[name]
        for name in task_modes:
            spec = core.registry.get_spec(name)
            assert spec is not None
            assert "execution" not in core.registry.project_mcp_tool(spec, apps_enabled=False)
    finally:
        await core.aclose()


@pytest.mark.parametrize(
    "task_request",
    [
        {"task": {"ttl": 5_000}},
        {"_meta": {"io.modelcontextprotocol/task": True}},
    ],
    ids=["params-task", "legacy-meta"],
)
async def test_tools_call_task_promotion_preserves_meta_when_context_is_none(
    task_request: dict[str, Any],
) -> None:
    """Promoting a tool task with context=None preserves frozen request _meta for the task execution."""
    core = MCPCore(MCPConfig())
    observed: list[Any] = []

    @tool(name="meta_task", task_support="optional")
    async def meta_task(context: AgentContext) -> str:
        observed.append(context.meta)
        return str(context.meta["trace"]) if context.meta is not None else "missing"

    core.registry.register_tool(meta_task)
    base_meta = dict(task_request.get("_meta", {}))
    params: dict[str, Any] = {
        "name": "meta_task",
        "arguments": {},
        "_meta": {**base_meta, "trace": "anon-trace"},
    }
    if "task" in task_request:
        params["task"] = task_request["task"]
    try:
        res = await core.handle_tool_call(params, context=None)
        task_id = res["task"]["taskId"]
        completed = await core.task_store.wait_for_result(task_id, owner_id=None, timeout_s=2)
        assert completed.status == "completed"
        assert completed.result is not None
        assert completed.result["content"][0]["text"] == "anon-trace"
        assert len(observed) == 1
        assert isinstance(observed[0], FrozenDict)
        assert observed[0]["trace"] == "anon-trace"
    finally:
        await core.aclose()


@pytest.mark.parametrize(
    ("task_support", "expect_task_ok"),
    [
        (None, False),
        ("forbidden", False),
        ("optional", True),
        ("required", True),
    ],
)
async def test_tools_call_params_task_support_matrix(
    task_support: ToolTaskSupport | None,
    expect_task_ok: bool,
) -> None:
    """Enforce params.task eligibility, max_ttl_ms clamping, and METHOD_NOT_FOUND rules."""
    store = MCPTaskStore(config=MCPTaskConfig(default_ttl_ms=5_000, max_ttl_ms=10_000))
    core = MCPCore(MCPConfig(), task_store=store)
    executions: list[str] = []

    @tool(name="work", task_support=task_support)
    async def work(label: str) -> str:
        executions.append(label)
        return f"done:{label}"

    core.registry.register_tool(work)
    caller = AgentContext(identity=CallerIdentity(tenant_id="t1", user_id="alice"))
    try:
        if expect_task_ok:
            res = await core.handle_tool_call(
                {"name": "work", "arguments": {"label": "ok"}, "task": {"ttl": 5_000}},
                context=caller,
            )
            assert res["task"]["ttl"] == 5_000
            done = await core.task_store.wait_for_result(res["task"]["taskId"], owner_id="t1:alice", timeout_s=2)
            assert done.status == "completed"

            clamped = await core.handle_tool_call(
                {"name": "work", "arguments": {"label": "cap"}, "task": {"ttl": 999_999}},
                context=caller,
            )
            assert clamped["task"]["ttl"] == 10_000
            await core.task_store.wait_for_result(clamped["task"]["taskId"], owner_id="t1:alice", timeout_s=2)
        else:
            with pytest.raises(JSONRPCException) as exc_info:
                await core.handle_tool_call(
                    {"name": "work", "arguments": {"label": "no"}, "task": {"ttl": 5_000}},
                    context=caller,
                )
            assert exc_info.value.error.code == METHOD_NOT_FOUND
            assert executions == []
    finally:
        await core.aclose()


@pytest.mark.parametrize(
    "bad_task",
    [
        "invalid",
        ["ttl"],
        123,
        False,
        {"ttl": 0},
        {"ttl": -1},
        {"ttl": True},
        {"ttl": "10"},
    ],
)
async def test_tools_call_params_task_rejects_invalid_payload(bad_task: Any) -> None:
    """Reject non-object params.task and non-positive or non-int task.ttl with INVALID_PARAMS."""
    core = MCPCore(MCPConfig())

    @tool(name="opt_work", task_support="optional")
    async def opt_work() -> str:
        return "ok"

    core.registry.register_tool(opt_work)
    caller = AgentContext(identity=CallerIdentity(tenant_id="t1", user_id="alice"))
    try:
        with pytest.raises(JSONRPCException) as exc_info:
            await core.handle_tool_call({"name": "opt_work", "arguments": {}, "task": bad_task}, context=caller)
        assert exc_info.value.error.code == INVALID_PARAMS
    finally:
        await core.aclose()


@pytest.mark.parametrize(
    ("params", "run_inline", "metadata_inline", "expect_code"),
    [
        ({"name": "req_work", "arguments": {}}, False, False, METHOD_NOT_FOUND),
        ({"name": "req_work", "arguments": {}, "task": None}, False, False, METHOD_NOT_FOUND),
        ({"name": "req_work", "arguments": {}}, True, False, None),
        ({"name": "req_work", "arguments": {}}, False, True, None),
        ({"name": "req_work", "arguments": {}, "task": {"ttl": 5_000}}, True, False, None),
    ],
)
async def test_tools_call_required_task_and_inline_bypass(
    params: dict[str, Any],
    run_inline: bool,
    metadata_inline: bool,
    expect_code: int | None,
) -> None:
    """Require params.task for task_support='required' unless running inline."""
    core = MCPCore(MCPConfig())

    @tool(name="req_work", task_support="required")
    async def req_work() -> str:
        return "inline-ok"

    core.registry.register_tool(req_work)
    caller = AgentContext(
        identity=CallerIdentity(tenant_id="t1", user_id="alice"),
        metadata={"_mcp_run_inline": True} if metadata_inline else {},
    )
    try:
        if expect_code is not None:
            with pytest.raises(JSONRPCException) as exc_info:
                await core.handle_tool_call(params, context=caller, _run_inline=run_inline)
            assert exc_info.value.error.code == expect_code
        else:
            res = await core.handle_tool_call(params, context=caller, _run_inline=run_inline)
            assert res["content"][0]["text"] == "inline-ok"
            assert "task" not in res
    finally:
        await core.aclose()


@pytest.mark.parametrize(
    ("task_support", "expect_code"),
    [
        ("forbidden", METHOD_NOT_FOUND),
        (None, None),
    ],
)
async def test_tools_call_legacy_task_meta_respects_forbidden(
    task_support: ToolTaskSupport | None,
    expect_code: int | None,
) -> None:
    """Reject legacy task _meta on forbidden tools while keeping unannotated tools working."""
    core = MCPCore(MCPConfig())

    @tool(name="legacy_work", task_support=task_support)
    async def legacy_work() -> str:
        return "legacy-ok"

    core.registry.register_tool(legacy_work)
    caller = AgentContext(identity=CallerIdentity(tenant_id="t1", user_id="alice"))
    params = {"name": "legacy_work", "arguments": {}, "_meta": {"io.modelcontextprotocol/task": True}}
    try:
        if expect_code is not None:
            with pytest.raises(JSONRPCException) as exc_info:
                await core.handle_tool_call(params, context=caller)
            assert exc_info.value.error.code == expect_code
        else:
            res = await core.handle_tool_call(params, context=caller)
            assert res["task"]["taskId"]
            done = await core.task_store.wait_for_result(res["task"]["taskId"], owner_id="t1:alice", timeout_s=2)
            assert done.status == "completed"
    finally:
        await core.aclose()
