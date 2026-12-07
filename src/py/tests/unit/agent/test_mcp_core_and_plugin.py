"""Conformance tests for MCP core dispatch, registry, confirmations, plugin routing, and agent context."""

import asyncio
import dataclasses
import datetime
import inspect
import io
from collections.abc import AsyncIterator, Mapping
from types import SimpleNamespace
from typing import Any, cast

import anyio
import msgspec
import pytest
from flask import Flask
from litestar.testing import create_test_client
from starlette.requests import Request as StarletteRequest

from tests.unit.agent._sse import python_stream
from vertebra._vertebra import Request as NativeRequest
from vertebra.agent.a2a.config import A2AConfig
from vertebra.agent.a2a.service import A2AService
from vertebra.agent.agents import Agent
from vertebra.agent.confirmation import ConfirmationGate
from vertebra.agent.controller import ConfirmationDecisionRequest
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
    LoweredHeaders,
    bind_agent_context,
    current_agent_context,
    reset_agent_context,
)
from vertebra.agent.core.guards import (
    GuardProtocol,
    PermissionDeniedError,
    RequireRoles,
    authorize,
)
from vertebra.agent.core.identity import CallableIdentitySource, MtlsIdentitySource
from vertebra.agent.core.jsonrpc import (
    INVALID_PARAMS,
    METHOD_NOT_FOUND,
    JSONRPCException,
)
from vertebra.agent.core.schema import SchemaDigestCache, Tool, tool
from vertebra.agent.core.sse_cache import CacheSseStreamBroker
from vertebra.agent.mcp import (
    CONFIRMATION_CONTEXT_KEY,
    CONFIRMATION_REQUIRED,
    CONFIRMATION_TOKEN_META_KEY,
    HEADER_MISMATCH,
    SESSION_ONLY_METHODS,
    UNSUPPORTED_PROTOCOL_VERSION,
    BlobContent,
    MCPConfig,
    MCPCore,
    MCPHttpHandler,
    MCPHttpRequest,
    MCPHttpResponse,
    MCPInputRequest,
    MCPInputRequired,
    MCPTaskStore,
    PromptArgument,
    PromptEntry,
    PromptMessage,
    ResourceEntry,
    ResourceTemplateEntry,
    Skill,
    SkillCatalog,
    SkillController,
    SkillIntegrityError,
    TaskLookupError,
    TextContent,
    ToolCallOutput,
    ToolRegistry,
    WebMCPConfig,
    build_webmcp_manifest,
    decode_mcp_header_value,
    encode_mcp_header_value,
    mcp_tool,
    prompt,
    render_webmcp_manifest_json,
    resource,
)
from vertebra.agent.mcp.auth import MCPAuthPolicy, OAuthServerMetadata
from vertebra.agent.mcp.client import MCP_NAME_FIELDS, MCPStreamableHttpClient
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION
from vertebra.agent.mcp.mrtr import CONTINUATION_CONTEXT_KEY
from vertebra.agent.mcp.protocol import MCP_HTTP_ACCEPT, stateless_request_meta
from vertebra.agent.mcp.routes import AsgiMCPApp, WsgiMCPApp
from vertebra.agent.mcp.sessions import CacheMCPSessionStore
from vertebra.agent.mcp.stdio import run_stdio_server
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.agent.runtime import AgentRuntime, ModelDelta, TurnRequest
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.extensions.django.mcp import attach_mcp_routes as attach_django_mcp
from vertebra.extensions.flask.mcp import attach_mcp_routes as attach_flask_mcp
from vertebra.extensions.starlette.mcp import mount_mcp_routes as mount_starlette_mcp
from vertebra.framework import Vertebra, get
from vertebra.framework._app import _make_handler_id
from vertebra.framework._plugins import InitPlugin, ReceiveRoutePlugin
from vertebra.framework.di import DIContext, Provider, TypeDependency
from vertebra.framework.security import AuthenticatedPrincipal
from vertebra.server._handler_spec import compile_handler_spec
from vertebra.typing import FrozenBaseStruct
from vertebra.utils.serializers import decode_json, encode_json_bytes


def _stateless_request(
    method: str,
    *,
    params: dict[str, Any] | None = None,
    request_id: int | None = 1,
) -> tuple[dict[str, str], bytes]:
    fields = dict(params or {})
    fields["_meta"] = {**stateless_request_meta(), **fields.get("_meta", {})}
    headers = {"Accept": MCP_HTTP_ACCEPT, "MCP-Protocol-Version": MCP_PROTOCOL_VERSION, "Mcp-Method": method}
    name_field = MCP_NAME_FIELDS.get(method)
    if name_field is not None and isinstance(fields.get(name_field), str):
        headers["Mcp-Name"] = fields[name_field]
    frame: dict[str, Any] = {"jsonrpc": "2.0", "method": method, "params": fields}
    if request_id is not None:
        frame["id"] = request_id
    return headers, encode_json_bytes(frame)


async def _post_mcp(
    core: MCPCore,
    body: bytes | dict[str, Any],
    *,
    headers: dict[str, str] | None = None,
    context: AgentContext | None = None,
) -> MCPHttpResponse:
    supplied = headers or {}
    raw = body if isinstance(body, bytes) else encode_json_bytes(body)
    decoded = decode_json(raw)
    version = supplied.get("MCP-Protocol-Version", MCP_PROTOCOL_VERSION)
    if (
        version == MCP_PROTOCOL_VERSION
        and isinstance(decoded, dict)
        and decoded.get("method") != "notifications/initialized"
    ):
        defaults, raw = _stateless_request(
            decoded["method"], params=decoded.get("params"), request_id=decoded.get("id")
        )
        supplied = {**defaults, **supplied}
    return await core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=supplied, body=raw, context=context))


async def _rpc_payload(
    core: MCPCore,
    method: str,
    params: dict[str, Any] | None = None,
    *,
    context: AgentContext | None = None,
    request_id: int = 1,
) -> dict[str, Any]:
    """Encode a JSON-RPC frame, dispatch it through ``MCPCore.handle_payload``, and decode the reply."""
    frame: dict[str, Any] = {"jsonrpc": "2.0", "id": request_id, "method": method}
    if params is not None:
        frame["params"] = params
    raw = await core.handle_payload(encode_json_bytes(frame), context=context)
    assert raw is not None
    return cast("dict[str, Any]", decode_json(raw))


@pytest.mark.anyio
async def test_mcp_core_discover_and_removed_2024_methods() -> None:
    """Verify server/discover 2026-07-28 metadata and -32601 rejection on removed 2024-11-05 methods."""
    core = MCPCore(config=MCPConfig(server_name="test-mcp", server_version="1.2.3"))
    discover_resp = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 1, "method": "server/discover", "params": {}},
        headers={"MCP-Protocol-Version": "2026-07-28", "Mcp-Method": "server/discover"},
    )
    assert isinstance(discover_resp, MCPHttpResponse)
    assert discover_resp.status == 200
    discover_res = decode_json(discover_resp.body)["result"]
    assert "2026-07-28" in discover_res["supportedVersions"]
    assert discover_res["_meta"]["io.modelcontextprotocol/serverInfo"] == {"name": "test-mcp", "version": "1.2.3"}
    assert discover_res["resultType"] == "complete"
    assert discover_res["ttlMs"] == 60000
    assert discover_res["cacheScope"] == "public"


@pytest.mark.parametrize(
    "removed_method",
    ("initialize", "ping", "logging/setLevel", "resources/subscribe", "resources/unsubscribe"),
)
@pytest.mark.anyio
async def test_mcp_core_rejects_removed_2024_methods(removed_method: str) -> None:
    """Verify server/discover 2026-07-28 mode rejects session-only methods with -32601."""
    core = MCPCore(config=MCPConfig(server_name="test-mcp", server_version="1.2.3"))
    resp = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 99, "method": removed_method, "params": {}},
        headers={"MCP-Protocol-Version": "2026-07-28"},
    )
    assert resp.status == 404
    assert decode_json(resp.body)["error"]["code"] == METHOD_NOT_FOUND


@pytest.mark.parametrize("protocol_version", ["2026-07-28", "2025-11-25", "2025-06-18"])
@pytest.mark.anyio
async def test_mcp_tasks_result_removed_across_all_protocol_versions(protocol_version: str) -> None:
    """Verify tasks/result is absent from SESSION_ONLY_METHODS/MCP_NAME_FIELDS and returns -32601 everywhere."""
    assert "tasks/result" not in SESSION_ONLY_METHODS
    assert "tasks/result" not in MCP_NAME_FIELDS
    core = MCPCore(config=MCPConfig(server_name="test-mcp", server_version="1.2.3"))
    resp = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 100, "method": "tasks/result", "params": {"taskId": "t1"}},
        headers={"MCP-Protocol-Version": protocol_version},
    )
    assert resp.status == (404 if protocol_version == "2026-07-28" else 200)
    assert decode_json(resp.body)["error"]["code"] == METHOD_NOT_FOUND


@pytest.mark.anyio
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

    tools_res = (await _rpc_payload(service, "tools/list", context=AgentContext()))["result"]
    assert len(tools_res["tools"]) == 3
    tool_names = [t["name"] for t in tools_res["tools"]]
    assert "calc_add" in tool_names
    assert "get_media" in tool_names
    assert "get_profile" in tool_names

    add_res = (await _rpc_payload(service, "tools/call", {"name": "calc_add", "arguments": {"a": 10, "b": 25}}))[
        "result"
    ]
    assert add_res["isError"] is False
    assert add_res["content"][0]["text"] == "35"

    media_res = (await _rpc_payload(service, "tools/call", {"name": "get_media", "arguments": {}}))["result"]
    assert media_res["content"][0]["type"] == "blob"
    assert media_res["content"][0]["data"] == "YmluYXJ5"

    prof_res = (await _rpc_payload(service, "tools/call", {"name": "get_profile", "arguments": {}}))["result"]
    assert prof_res["structuredContent"] == {"name": "Alice", "role": "Admin"}

    txt = TextContent(text="hello")
    blob = BlobContent(data="YmluYXJ5")
    arg = PromptArgument(name="topic")
    msg = PromptMessage(role="user", content=txt)
    assert isinstance(txt, FrozenBaseStruct) and isinstance(hash(txt), int)
    assert isinstance(blob, FrozenBaseStruct) and isinstance(hash(blob), int)
    assert isinstance(arg, FrozenBaseStruct) and isinstance(hash(arg), int)
    assert isinstance(msg, FrozenBaseStruct) and isinstance(hash(msg), int)


@pytest.mark.anyio
async def test_mcp_service_resources_and_templates() -> None:
    """Verify static resources, URI templates, subscription, and change notification."""
    service = MCPCore()
    res = ResourceEntry(
        uri="file:///config.json",
        name="config",
        description="Configuration file",
        mimeType="application/json",
        reader=lambda: '{"mode": "test"}',
    )
    tmpl = ResourceTemplateEntry(
        uriTemplate="file:///logs/{date}",
        name="logs",
        description="Daily logs",
        mimeType="text/plain",
        reader=lambda date: f"Logs for {date}",
    )
    service.registry.register_resource(res)
    service.registry.register_resource_template(tmpl)

    ctx = AgentContext()
    list_res = (await _rpc_payload(service, "resources/list", context=ctx))["result"]
    assert len(list_res["resources"]) == 1
    assert list_res["resources"][0]["uri"] == "file:///config.json"

    read_res = (await _rpc_payload(service, "resources/read", {"uri": "file:///config.json"}, context=ctx))["result"]
    assert read_res["contents"][0]["text"] == '{"mode": "test"}'

    tmpl_list = (await _rpc_payload(service, "resources/templates/list", context=ctx))["result"]
    assert len(tmpl_list["resourceTemplates"]) == 1

    tmpl_read = (await _rpc_payload(service, "resources/read", {"uri": "file:///logs/2026-10-22"}, context=ctx))[
        "result"
    ]
    assert tmpl_read["contents"][0]["text"] == "Logs for 2026-10-22"
    assert tmpl_read["_meta"]["resultType"] == "resources/read"


@pytest.mark.anyio
async def test_mcp_service_prompts_list_and_get() -> None:
    """Verify prompt template registration, prompts/list, and prompts/get instantiation."""
    service = MCPCore()
    entry = PromptEntry(
        name="sql_review",
        description="Review SQL query",
        arguments=(PromptArgument(name="query", description="SQL query string", required=True),),
        getter=lambda query: [PromptMessage(role="user", content=TextContent(text=f"Please review SQL: {query}"))],
    )
    service.registry.register_prompt(entry)

    ctx = AgentContext()
    p_list = (await _rpc_payload(service, "prompts/list", context=ctx))["result"]
    assert len(p_list["prompts"]) == 1
    assert p_list["prompts"][0]["name"] == "sql_review"

    p_get = (
        await _rpc_payload(
            service, "prompts/get", {"name": "sql_review", "arguments": {"query": "SELECT 1"}}, context=ctx
        )
    )["result"]
    assert len(p_get["messages"]) == 1
    assert "SELECT 1" in p_get["messages"][0]["content"]["text"]


@pytest.mark.anyio
async def test_mcp_http_handler_conformance_and_negative_cases() -> None:
    """Verify MCPCore.handle and MCPHttpHandler headers validation, ETag 304 caching, and Origin validation."""
    core = MCPCore(config=MCPConfig(allowed_origins=("https://app.example.com",)))
    handler = MCPHttpHandler(core)

    default_core = MCPCore()
    cross_origin_default = await _post_mcp(
        default_core,
        b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}',
        headers={"Origin": "https://evil.example.com", "Host": "api.example.com"},
    )
    assert cross_origin_default.status == 403

    same_origin_default = await _post_mcp(
        default_core,
        b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}',
        headers={"Origin": "https://api.example.com", "Host": "api.example.com"},
    )
    assert same_origin_default.status == 200

    async def _hpost(headers: dict[str, str], body: bytes) -> tuple[int, dict[str, str], bytes]:
        status, resp_headers, resp_body = await handler.handle_request("POST", "/mcp", headers, body)
        assert isinstance(resp_body, bytes)
        return status, resp_headers, resp_body

    disallowed_status, _, _ = await _hpost(
        {"Origin": "https://evil.example.com"},
        b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}',
    )
    assert disallowed_status == 403

    proto_status, _, proto_body = await _hpost(
        {"Origin": "https://app.example.com", "MCP-Protocol-Version": "2025-01-01"},
        b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}',
    )
    assert proto_status == 400
    assert decode_json(proto_body)["error"]["code"] == UNSUPPORTED_PROTOCOL_VERSION

    meta_proto_resp = await _post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/list",
            "params": {"_meta": {"io.modelcontextprotocol/protocolVersion": "2024-11-05"}},
        },
        headers={"Origin": "https://app.example.com"},
    )
    assert meta_proto_resp.status == 400
    assert decode_json(meta_proto_resp.body)["error"]["code"] == HEADER_MISMATCH

    method_status, _, method_body = await _hpost(
        {"Origin": "https://app.example.com", "Mcp-Method": "tools/list"},
        b'{"jsonrpc":"2.0","id":1,"method":"prompts/list"}',
    )
    assert method_status == 400
    assert decode_json(method_body)["error"]["code"] == HEADER_MISMATCH

    name_status, _, name_body = await _hpost(
        {"Origin": "https://app.example.com", "Mcp-Method": "prompts/get", "Mcp-Name": "wrong_name"},
        b'{"jsonrpc":"2.0","id":1,"method":"prompts/get","params":{"name":"correct_name"}}',
    )
    assert name_status == 400
    assert decode_json(name_body)["error"]["code"] == HEADER_MISMATCH

    encoded_non_ascii = encode_mcp_header_value("тест")
    assert decode_mcp_header_value(encoded_non_ascii) == "тест"

    get_status, get_headers, _ = await handler.handle_request("GET", "/mcp", {}, b"")
    assert get_status == 405
    assert "POST" in get_headers.get("Allow", "")

    notif_resp = await _post_mcp(
        core, b'{"jsonrpc":"2.0","method":"notifications/initialized"}', headers={"Origin": "https://app.example.com"}
    )
    assert notif_resp.status == 202
    assert notif_resp.body == b""

    batch_resp = await _post_mcp(
        core, b'[{"jsonrpc":"2.0","id":1,"method":"tools/list"}]', headers={"Origin": "https://app.example.com"}
    )
    assert batch_resp.status == 400

    discovery_headers, discovery_body = _stateless_request("server/discover")
    discover_status, discover_headers, _ = await _hpost(
        {**discovery_headers, "Origin": "https://app.example.com"},
        discovery_body,
    )
    assert discover_status == 200
    etag = discover_headers.get("ETag")
    assert etag is not None

    _, new_id_body = _stateless_request("server/discover", request_id=2)
    not_mod_status, _, not_mod_body = await _hpost(
        {**discovery_headers, "Origin": "https://app.example.com", "If-None-Match": etag},
        new_id_body,
    )
    assert not_mod_status == 304
    assert not_mod_body == b""

    @tool(name="admin_only", description="Admin tool", guards=(RequireRoles("admin"),))
    def admin_only() -> str:
        return "secret-ok"

    core.registry.register_tool(admin_only)
    spec = core.registry.get_spec("admin_only")
    assert spec is not None
    viewer_ctx = AgentContext(identity=CallerIdentity(user_id="bob", roles=("viewer",)))
    with pytest.raises(PermissionDeniedError):
        await authorize(viewer_ctx, spec)

    admin_ctx = AgentContext(identity=CallerIdentity(user_id="alice", roles=("admin",)))
    await authorize(admin_ctx, spec)


@pytest.mark.anyio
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
    skills_list = (await _rpc_payload(service, "skills/list", context=ctx))["result"]
    assert len(skills_list["skills"]) == 1
    assert skills_list["skills"][0]["name"] == "oracle-expert"

    skill_get = (await _rpc_payload(service, "skills/get", {"name": "oracle-expert"}, context=ctx))["result"]
    assert skill_get["skill"]["name"] == "oracle-expert"
    assert "references/cheatsheet.txt" in skill_get["skill"]["files"]

    dir_read = (await _rpc_payload(service, "resources/directory/read", {"uri": "skill://oracle-expert"}, context=ctx))[
        "result"
    ]
    assert "SKILL.md" in dir_read["files"]

    file_read = (
        await _rpc_payload(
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


@pytest.mark.anyio
async def test_mcp_controllers_prompt_and_skill() -> None:
    """Verify PromptController instructions injection and SkillController tool/resource binding."""

    class SecurityCheckGuard(GuardProtocol):
        async def check(self, context: Any) -> None:
            if context is None or not getattr(context, "is_authenticated", False):
                raise PermissionDeniedError("Authentication required")

    class AdminTools(SkillController):
        prefix = "admin"
        instructions = "Act strictly as an administrator."
        tags = ("admin", "ops")

        @prompt(name="diagnose", description="Run system diagnosis")
        def diagnose(self, target: str) -> list[PromptMessage]:
            return [PromptMessage(role="user", content=TextContent(text=f"Diagnose {target}"))]

        @tool(name="reboot", description="Reboot target machine")
        def reboot(self, target: str) -> str:
            return f"Rebooted {target}"

        @resource(uri="admin://logs", name="admin_logs", description="Admin logs")
        def logs(self) -> str:
            return "system log entries"

    ctrl = AdminTools()
    reg = ToolRegistry()
    reg.register_controller(ctrl)

    prompts = reg.list_prompts()
    assert len(prompts) == 1
    assert prompts[0].name == "admin_diagnose"
    assert prompts[0].getter is not None
    instantiated = await prompts[0].getter(target="db-node-1")
    assert len(instantiated) == 1
    assert "Act strictly as an administrator." in instantiated[0].content.text
    assert "Diagnose db-node-1" in instantiated[0].content.text

    tools = reg.list_tools()
    assert len(tools) == 1
    assert tools[0].name == "reboot"
    tool_out = await tools[0].invoke({"target": "node-42"})
    assert tool_out == "Rebooted node-42"

    resources = reg.list_resources()
    assert len(resources) == 1
    assert resources[0].uri == "admin://logs"

    skill_spec = ctrl.to_agent_skill()
    assert skill_spec["id"] == "admin"
    assert "admin" in skill_spec["tags"]


@pytest.mark.anyio
async def test_mcp_tasks_store_and_async_promotion() -> None:
    """Verify MCPTaskStore lifecycle, owner isolation, input resumption, and tools/call async promotion."""
    store = MCPTaskStore()
    task = await store.create(tool_name="long_operation", owner_id="tenant-1:user-a")
    assert task.status == "working"

    fetched = await store.get(task.task_id, owner_id="tenant-1:user-a")
    assert fetched.task_id == task.task_id

    with pytest.raises(TaskLookupError):
        await store.get(task.task_id, owner_id="tenant-2:user-b")

    await store.require_input(task.task_id, {"auth_code": {"type": "string"}})
    waiting_input = await store.get(task.task_id, owner_id="tenant-1:user-a")
    assert waiting_input.status == "input_required"

    resumed = await store.submit_input(task.task_id, owner_id="tenant-1:user-a", inputs={"auth_code": "999888"})
    assert resumed.status == "working"

    completed = await store.complete(task.task_id, {"status": "ok", "processed": 100})
    assert completed.status == "completed"
    assert completed.is_terminal is True
    assert completed.result == {"status": "ok", "processed": 100}

    service = MCPCore(task_store=store)

    @tool(name="async_report", description="Generate complex report")
    def report(name: str) -> str:
        return f"Report {name}"

    service.registry.register_tool(report)

    identity = CallerIdentity(user_id="user-a", tenant_id="tenant-1")
    ctx = AgentContext(identity=identity)

    promoted_res = (
        await _rpc_payload(
            service,
            "tools/call",
            {
                "name": "async_report",
                "arguments": {"name": "Q3"},
                "_meta": {"io.modelcontextprotocol/task": True},
            },
            context=ctx,
        )
    )["result"]
    assert "task" in promoted_res
    async_task_id = promoted_res["task"]["taskId"]
    assert async_task_id.startswith("task_")


@pytest.mark.anyio
async def test_mcp_tool_call_requires_approved_confirmation_token() -> None:
    """A confirmation-gated tool runs only with an approved ticket issued for that tool."""
    gate = ConfirmationGate()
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

    assert gate.approve(token) is True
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

    consumed = gate.get_ticket(token)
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


@pytest.mark.anyio
async def test_mcp_confirmation_rejects_approval_by_another_owner() -> None:
    """A failed approval by another owner changes no gate state and leaves the call blocked."""
    gate = ConfirmationGate()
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
    ticket = gate.get_ticket(token)
    assert ticket is not None
    assert ticket.owner_id == "default:alice"

    assert gate.approve(token) is False
    assert gate.reject(token) is False
    assert gate.approve(token, owner_id="default:mallory") is False
    ticket_after = gate.get_ticket(token)
    assert ticket_after is not None
    assert ticket_after.status == "pending"
    assert gate.is_approved(token, owner_id="default:alice") is False

    with pytest.raises(JSONRPCException) as blocked:
        await service.handle_tool_call({**call, "_meta": {CONFIRMATION_TOKEN_META_KEY: token}}, context=alice)
    assert blocked.value.error.code == CONFIRMATION_REQUIRED
    assert calls == []


def test_confirmation_gate_rejects_unknown_tokens() -> None:
    """Approving or rejecting an unknown token fails without recording the token."""
    gate = ConfirmationGate()
    assert gate.approve("unknown-token") is False
    assert gate.is_approved("unknown-token") is False
    assert gate.reject("unknown-token") is False
    assert gate.get_ticket("unknown-token") is None


@pytest.mark.anyio
async def test_agent_plugin_mcp_confirmation_uses_runtime_gate() -> None:
    """AgentPlugin approvals through the chat controller unlock MCP confirmation tickets."""
    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="confirm-mcp")))
    assert plugin.mcp_service is not None

    @tool(name="purge_cache", description="Purge the cache", requires_confirmation=True)
    def purge_cache() -> str:
        return "purged"

    plugin.mcp_service.registry.register_tool(purge_cache)
    with pytest.raises(JSONRPCException) as exc_info:
        await plugin.mcp_service.handle_tool_call({"name": "purge_cache", "arguments": {}})
    token = exc_info.value.error.data["confirmationToken"]

    decision = await plugin.chat_controller.decide_confirmation(token, ConfirmationDecisionRequest(decision="approve"))
    assert decision == {"status": "ok", "decision": "approve", "token": token}

    result = await plugin.mcp_service.handle_tool_call(
        {"name": "purge_cache", "arguments": {}, "_meta": {CONFIRMATION_TOKEN_META_KEY: token}}
    )
    assert result["content"][0]["text"] == "purged"


_CALC_ADD_CALL = {
    "jsonrpc": "2.0",
    "id": 7,
    "method": "tools/call",
    "params": {"name": "calc_add", "arguments": {"a": 1, "b": 2}},
}


@pytest.mark.anyio
@pytest.mark.parametrize(
    "payload",
    [
        {
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": {"params": {"name": "calc_add", "arguments": {"a": 1, "b": 2}}},
        },
        {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"arguments": {"a": 1, "b": 2}}},
        [_CALC_ADD_CALL],
    ],
    ids=["nested-params", "missing-name", "batch-body"],
)
async def test_mcp_http_handler_rejects_mcp_name_without_body_name(payload: object) -> None:
    """An Mcp-Name header with no matching body name, or on a batch body, is rejected before the tool runs."""
    service = MCPCore()
    calls: list[tuple[int, int]] = []

    @tool(name="calc_add", description="Add two integers")
    def add(a: int, b: int) -> int:
        calls.append((a, b))
        return a + b

    service.registry.register_tool(add)
    handler = MCPHttpHandler(service)
    status, _, raw = await handler.handle_request(
        "POST",
        "/mcp",
        {"Mcp-Method": "tools/call", "Mcp-Name": "other"},
        encode_json_bytes(payload),
    )
    assert status == 400
    assert isinstance(raw, bytes)
    decoded = decode_json(raw)
    assert decoded["error"]["code"] == HEADER_MISMATCH
    assert calls == []


@pytest.mark.anyio
async def test_guarded_skill_controller_and_agent_plugin_preserve_webmcp_and_guards() -> None:
    """SkillController guards wrap @mcp_tool methods while preserving webmcp, and AgentPlugin route opt['mcp_tool'] preserves schema and webmcp."""

    class RequireAuthGuard(GuardProtocol):
        async def __call__(self, ctx: AgentContext) -> None:
            await self.check(ctx)

        async def check(self, context: Any) -> None:
            if context is None or not getattr(getattr(context, "identity", None), "user_id", None):
                raise PermissionDeniedError("Authentication required")

    class GuardedOps(SkillController):
        guards = (RequireAuthGuard(),)

        @mcp_tool(
            name="guarded_web_ping",
            description="Guarded browser ping",
            webmcp=True,
            requires_confirmation=True,
            annotations={"readOnlyHint": True},
        )
        def guarded_web_ping(self, target: str) -> str:
            return f"pong:{target}"

    class _OptRoute:
        opt = {"mcp_tool": "opt_route_echo", "webmcp": True, "mcp_requires_confirmation": True}

        @staticmethod
        def fn(text: str, count: int = 1) -> str:
            """Repeat text count times."""
            return text * count

    class _FakeAppConfig:
        route_handlers = [_OptRoute()]

    plugin = AgentPlugin(AgentPluginConfig())
    plugin.mcp_registry.register_controller(GuardedOps())
    plugin.on_app_init(_FakeAppConfig())

    manifest = build_webmcp_manifest(plugin.mcp_registry, WebMCPConfig())
    assert [t.name for t in manifest.tools] == ["guarded_web_ping", "opt_route_echo"]

    echo_tool = plugin.mcp_registry.get_tool("opt_route_echo")
    assert echo_tool is not None
    assert echo_tool.webmcp is True
    assert echo_tool.requires_confirmation is True
    assert "text" in echo_tool.input_schema.get("properties", {})

    ping_tool = plugin.mcp_registry.get_tool("guarded_web_ping")
    assert ping_tool is not None
    assert ping_tool.webmcp is True
    assert ping_tool.requires_confirmation is True
    assert ping_tool.annotations == {"readOnlyHint": True}

    with pytest.raises(PermissionDeniedError, match="Authentication required"):
        await ping_tool.invoke({"target": "edge"})

    authed_ctx = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    assert await ping_tool.invoke({"target": "edge"}, context=authed_ctx) == "pong:edge"


@pytest.mark.anyio
async def test_native_app_agent_plugin_routes_through_mcp_core_and_unifies_well_known() -> None:
    """Native Vertebra + AgentPlugin enforces MCPCore 2026-07-28 HTTP semantics and shares canonical /.well-known/mcp.json across all mounts."""
    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=MCPConfig(server_name="native-mcp", server_version="2.1.0"),
        )
    )
    assert plugin.mcp_service is not None

    @tool(name="echo_val", description="Echo value")
    def echo_val(val: str) -> str:
        return val

    plugin.mcp_registry.register_tool(echo_val)

    app = Vertebra()
    plugin.mount_native(app)
    route_map = {(r.method.upper(), r.path): r.handler for r in app.routes}

    get_wk = route_map[("GET", "/.well-known/mcp.json")]

    async def request(method: str, *, body: bytes = b"", headers: dict[str, str]) -> Any:
        request = NativeRequest.from_parts(method, "/mcp", body, headers=list(headers.items()))
        return await compile_handler_spec(route_map[(method, "/mcp")]).invoker(request)

    discovery_headers, discovery_body = _stateless_request("server/discover")
    status_disc, headers_disc, body_disc = await request("POST", body=discovery_body, headers=discovery_headers)
    assert status_disc == 200
    assert "ETag" in headers_disc
    assert "2026-07-28" in decode_json(body_disc)["result"]["supportedVersions"]

    status_origin, _, _ = await request(
        "POST",
        body=b'{"jsonrpc":"2.0","id":2,"method":"tools/list"}',
        headers={"Origin": "https://evil.example.com", "Host": "api.example.com"},
    )
    assert status_origin == 403

    status_get, headers_get, _ = await request("GET", headers={})
    assert status_get == 405
    assert "POST" in headers_get.get("Allow", "")

    notification_headers, notification_body = _stateless_request("notifications/cancelled", request_id=None)
    status_notif, _, body_notif = await request("POST", body=notification_body, headers=notification_headers)
    assert status_notif == 202
    assert body_notif == b""

    _, _, native_wk_body = get_wk(NativeRequest.from_parts("GET", "/.well-known/mcp.json"))
    native_wk = decode_json(native_wk_body)
    expected_keys = {"protocolVersion", "mcp_version", "server", "serverInfo", "endpoint", "tools", "skills"}
    assert set(native_wk.keys()) == expected_keys
    assert native_wk["protocolVersion"] == "2026-07-28"
    assert native_wk["tools"] == ["echo_val"]

    st_app = SimpleNamespace(routes=[], state=SimpleNamespace())
    mount_starlette_mcp(
        st_app,
        registry=plugin.mcp_registry,
        config=MCPConfig(server_name="st-mcp", server_version="1.0.0"),
    )
    st_wk_route = next(r for r in st_app.routes if r.path == "/.well-known/mcp.json")
    st_wk_resp = await st_wk_route.endpoint(SimpleNamespace())
    st_wk_doc = decode_json(st_wk_resp.body if hasattr(st_wk_resp, "body") else st_wk_resp)
    assert set(st_wk_doc.keys()) == expected_keys
    assert st_wk_doc["protocolVersion"] == "2026-07-28"

    flask_views: dict[str, Any] = {}

    class _DummyFlask:
        view_functions = flask_views
        extensions: dict[str, Any] = {}

        def add_url_rule(self, _rule: str, endpoint: str, view_func: Any, methods: list[str] | None = None) -> None:
            flask_views[endpoint] = view_func

    attach_flask_mcp(_DummyFlask(), config=MCPConfig(server_name="fl-mcp"))
    fl_wk_bytes, fl_wk_status, _ = flask_views["vertebra_mcp_well_known"]()
    assert fl_wk_status == 200
    fl_wk_doc = decode_json(fl_wk_bytes)
    assert set(fl_wk_doc.keys()) == expected_keys
    assert fl_wk_doc["protocolVersion"] == "2026-07-28"

    _, dj_static = attach_django_mcp([], config=MCPConfig(server_name="dj-mcp"))
    dj_wk_doc = decode_json(bytes(dj_static["/.well-known/mcp.json"].body))
    assert set(dj_wk_doc.keys()) == expected_keys
    assert dj_wk_doc["protocolVersion"] == "2026-07-28"


@pytest.mark.anyio
async def test_webmcp_manifest_projects_strictly_from_toolspec_exposure() -> None:
    """WebMCP manifest projects strictly from ToolSpec exposure ('webmcp'), emitting title, outputSchema, and consequentialHint."""

    class _DbToolProvider:
        def operations(self) -> Mapping[str, Any]:
            return {"run_sql": self.run_sql}

        def confirmation_reason(self, operation_name: str, arguments: Mapping[str, Any]) -> str | None:
            return None

        async def run_sql(self, sql: str) -> list[dict[str, Any]]:
            return [{"sql": sql}]

    reg = ToolRegistry()
    reg.register_provider(_DbToolProvider())

    @tool(name="server_only_tool", description="Server-only tool")
    def server_only_tool(x: int) -> int:
        return x

    @tool(
        name="browser_delete_item",
        title="Delete Item",
        description="Delete an item from the browser context",
        webmcp=True,
        requires_confirmation=True,
        annotations={"readOnlyHint": False},
    )
    def browser_delete_item(item_id: str) -> dict[str, bool]:
        return {"deleted": True}

    reg.register_tool(server_only_tool)
    reg.register_tool(browser_delete_item)

    manifest = build_webmcp_manifest(reg, WebMCPConfig())
    assert [t.name for t in manifest.tools] == ["browser_delete_item"]
    descriptor = manifest.tools[0]
    assert descriptor.title == "Delete Item"
    assert descriptor.output_schema is not None
    assert descriptor.output_schema.get("type") == "object"
    assert descriptor.requires_confirmation is True
    assert descriptor.annotations.get("consequentialHint") is True

    raw_json = decode_json(render_webmcp_manifest_json(reg, WebMCPConfig()))
    tool_json = raw_json["tools"][0]
    assert tool_json["title"] == "Delete Item"
    assert tool_json["outputSchema"]["type"] == "object"
    assert tool_json["annotations"]["consequentialHint"] is True

    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=MCPConfig(server_name="webmcp-host", webmcp=WebMCPConfig(enabled=True)),
        )
    )
    plugin.mcp_registry.register_tool(server_only_tool)
    plugin.mcp_registry.register_tool(browser_delete_item)
    app = Vertebra()
    plugin.mount_native(app)
    route_map = {(r.method.upper(), r.path): r.handler for r in app.routes}
    assert ("GET", "/.well-known/webmcp.json") in route_map
    _, _, webmcp_body = route_map[("GET", "/.well-known/webmcp.json")](
        NativeRequest.from_parts("GET", "/.well-known/webmcp.json")
    )
    webmcp_doc = decode_json(webmcp_body)
    assert [t["name"] for t in webmcp_doc["tools"]] == ["browser_delete_item"]
    assert webmcp_doc["tools"][0]["title"] == "Delete Item"
    assert webmcp_doc["tools"][0]["annotations"]["consequentialHint"] is True


@pytest.mark.anyio
@pytest.mark.parametrize("entrypoint", ["handle", "handle_payload"])
@pytest.mark.parametrize("user_id", ["ana", None])
async def test_mcp_core_binds_agent_context(entrypoint: str, user_id: str | None) -> None:
    """HTTP and raw payload dispatch bind identity and restore their caller's context."""
    core = MCPCore()

    @tool(name="whoami")
    def whoami() -> str:
        ctx = AgentContext.current()
        assert ctx is not None
        return str(ctx.identity.user_id)

    core.registry.register_tool(whoami)
    body = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "whoami"}})
    context = AgentContext(identity=CallerIdentity(user_id=user_id)) if user_id else None
    outer = AgentContext(identity=CallerIdentity(user_id="outer"))
    token = bind_agent_context(outer)
    try:
        payload: bytes | None
        if entrypoint == "handle":
            response = await _post_mcp(core, body, context=context)
            payload = response.body
        else:
            payload = await core.handle_payload(body, context=context)
        assert payload is not None
        assert decode_json(payload)["result"]["content"][0]["text"] == str(user_id)
        assert AgentContext.current() is outer
    finally:
        reset_agent_context(token)
    assert AgentContext.current() is None


@pytest.mark.anyio
async def test_mcp_task_cancel_stops_execution() -> None:
    """Promoted tasks own cancellation state and cannot complete after cancellation."""
    core = MCPCore()
    started = anyio.Event()
    stopped = anyio.Event()
    contexts: list[AgentContext] = []
    task_handles: list[asyncio.Task[Any]] = []

    @tool(name="waiting")
    async def waiting() -> str:
        context = AgentContext.current()
        assert context is not None
        contexts.append(context)
        current = asyncio.current_task()
        assert current is not None
        task_handles.append(current)
        started.set()
        try:
            await anyio.Event().wait()
        finally:
            stopped.set()
        return "unexpected"

    core.registry.register_tool(waiting)
    owner = AgentContext(identity=CallerIdentity(user_id="ana"), metadata={"request": 1})
    promoted = await core.handle_payload(
        encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "waiting", "_meta": {"io.modelcontextprotocol/task": True}},
            }
        ),
        context=owner,
    )
    assert promoted is not None
    task_id = decode_json(promoted)["result"]["task"]["taskId"]
    with anyio.fail_after(2):
        await started.wait()
    assert contexts[0] is not owner
    assert contexts[0].identity is owner.identity
    assert contexts[0].metadata == owner.metadata
    assert contexts[0].metadata is not owner.metadata
    assert contexts[0].cancellation_token is not owner.cancellation_token
    denied = await core.handle_payload(
        encode_json_bytes({"jsonrpc": "2.0", "id": 2, "method": "tasks/cancel", "params": {"taskId": task_id}}),
        context=AgentContext(identity=CallerIdentity(user_id="other")),
    )
    assert denied is not None and "error" in decode_json(denied)
    assert not contexts[0].cancellation_token.is_cancelled
    anonymous_list = await core.handle_payload(encode_json_bytes({"jsonrpc": "2.0", "id": 5, "method": "tasks/list"}))
    assert anonymous_list is not None
    assert decode_json(anonymous_list)["result"]["tasks"] == []
    cancelled = await core.handle_payload(
        encode_json_bytes({"jsonrpc": "2.0", "id": 3, "method": "tasks/cancel", "params": {"taskId": task_id}}),
        context=owner,
    )
    assert cancelled is not None and decode_json(cancelled)["result"]["task"]["status"] == "cancelled"
    with anyio.fail_after(2):
        await stopped.wait()
        with pytest.raises(asyncio.CancelledError):
            await task_handles[0]
    assert contexts[0].cancellation_token.is_cancelled
    assert not owner.cancellation_token.is_cancelled
    record = await core.task_store.get(task_id, owner_id="default:ana")
    assert record.status == "cancelled"
    assert await core.task_store.complete(task_id, {"content": []}) is record
    assert await core.task_store.fail(task_id, {"message": "late"}) is record


@pytest.mark.anyio
@pytest.mark.parametrize("method", ["tasks/get", "tasks/update", "tasks/cancel"])
async def test_mcp_task_anonymous_requests_rejected(method: str) -> None:
    """Anonymous callers cannot inspect, update, or cancel a bound promoted task."""
    core = MCPCore()
    started = anyio.Event()
    gate = anyio.Event()

    @tool(name="waiting")
    async def waiting() -> str:
        started.set()
        await gate.wait()
        return "done"

    core.registry.register_tool(waiting)
    owner = AgentContext(identity=CallerIdentity(user_id="ana"))
    promoted = await core.handle_payload(
        encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "waiting", "_meta": {"io.modelcontextprotocol/task": True}},
            }
        ),
        context=owner,
    )
    assert promoted is not None
    task_id = decode_json(promoted)["result"]["task"]["taskId"]
    with anyio.fail_after(2):
        await started.wait()
    try:
        anonymous = await core.handle_payload(
            encode_json_bytes({"jsonrpc": "2.0", "id": 4, "method": method, "params": {"taskId": task_id}})
        )
        assert anonymous is not None
        assert decode_json(anonymous)["error"]["code"] == -32602
    finally:
        gate.set()


@pytest.mark.anyio
async def test_mcp_promoted_task_inherits_bound_identity() -> None:
    """A completed promoted tool observes its caller identity through the bound context."""
    core = MCPCore()

    @tool(name="whoami")
    def whoami() -> str:
        context = AgentContext.current()
        assert context is not None
        return str(context.identity.user_id)

    core.registry.register_tool(whoami)
    response = await core.handle_payload(
        encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "whoami", "_meta": {"io.modelcontextprotocol/task": True}},
            }
        ),
        context=AgentContext(identity=CallerIdentity(user_id="ana")),
    )
    assert response is not None
    task_id = decode_json(response)["result"]["task"]["taskId"]
    result = await core.task_store.wait_for_result(task_id, owner_id="default:ana", timeout_s=2)
    assert result.owner_id == "default:ana"
    assert result.result is not None
    assert result.result["content"][0]["text"] == "ana"


@pytest.mark.anyio
@pytest.mark.parametrize("surface", ["asgi", "starlette"])
@pytest.mark.parametrize(
    "identity_case,expected",
    [
        ("user", "ana|None|None"),
        ("anonymous", "None|None|None"),
        ("trusted", "None|None|CN=svc"),
        ("untrusted", "None|None|None"),
        ("custom", "erin|None|None"),
    ],
)
async def test_mcp_adapters_propagate_agent_context(surface: str, identity_case: str, expected: str) -> None:
    """ASGI and Starlette adapters preserve authenticated state and explicit proxy policies."""
    config = MCPConfig()
    if identity_case in ("trusted", "untrusted"):
        config = MCPConfig(
            trust_proxy_identity=True, identity_source=MtlsIdentitySource(trusted_proxies=("10.0.0.0/8",))
        )
    elif identity_case == "custom":
        config = MCPConfig(
            trust_proxy_identity=True,
            identity_source=CallableIdentitySource(
                resolver=lambda request: CallerIdentity(user_id=request.headers.get("x-user"))
            ),
        )
    core = MCPCore(config=config)

    @tool(name="whoami")
    def whoami(context: AgentContext) -> str:
        return f"{context.identity.user_id}|{context.identity.email}|{context.identity.client_cert_subject}"

    core.registry.register_tool(whoami)
    app = AsgiMCPApp(core)
    body = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "whoami"}})
    scope: dict[str, Any] = {
        "type": "http",
        "method": "POST",
        "path": "/mcp",
        "headers": [
            (b"content-type", b"application/json"),
            (b"mcp-protocol-version", b"2025-11-25"),
            (b"x-goog-authenticated-user-email", b"ana@example.com"),
            (b"x-vertebra-mtls-subject", b"CN=svc"),
            (b"x-user", b"erin"),
        ],
        "client": ("203.0.113.9" if identity_case == "untrusted" else "10.0.0.5", 1),
    }
    if identity_case == "user":
        scope["user"] = SimpleNamespace(id="ana", roles=["admin"])

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": body, "more_body": False}

    if surface == "starlette":
        response = await app.handle_starlette_request(StarletteRequest(scope, receive))
        payload = response.body
    else:
        messages: list[dict[str, Any]] = []

        async def send(message: dict[str, Any]) -> None:
            messages.append(message)

        await app(scope, receive, send)
        assert messages[0]["status"] == 200
        payload = messages[-1]["body"]
    assert decode_json(payload)["result"]["content"][0]["text"] == expected


@pytest.mark.parametrize("surface", ["wsgi", "flask", "duck-request"])
def test_mcp_wsgi_adapters_propagate_agent_context(surface: str) -> None:
    """WSGI and Flask adapters use immediate-peer metadata and authenticated WSGI users."""
    config = MCPConfig(trust_proxy_identity=True, identity_source=MtlsIdentitySource(trusted_proxies=("10.0.0.0/8",)))
    core = MCPCore(config=config)

    @tool(name="whoami")
    def whoami(context: AgentContext) -> str:
        return f"{context.identity.user_id}|{context.identity.client_cert_subject}"

    core.registry.register_tool(whoami)
    app = WsgiMCPApp(core)
    body = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "whoami"}})
    if surface == "wsgi":
        response = app(
            {
                "REQUEST_METHOD": "POST",
                "PATH_INFO": "/mcp",
                "REMOTE_USER": "carol",
                "HTTP_MCP_PROTOCOL_VERSION": "2025-11-25",
                "REMOTE_ADDR": "10.0.0.5",
                "HTTP_X_VERTEBRA_MTLS_SUBJECT": "CN=svc",
                "wsgi.input": io.BytesIO(body),
            },
            lambda status, headers: None,
        )
        payload = b"".join(response)
        expected = "carol|CN=svc"
    elif surface == "flask":
        flask = Flask(__name__)
        with flask.test_request_context(
            "/mcp",
            method="POST",
            data=body,
            headers={"x-vertebra-mtls-subject": "CN=svc", "MCP-Protocol-Version": "2025-11-25"},
            environ_overrides={"REMOTE_ADDR": "10.0.0.5", "REMOTE_USER": "carol"},
        ):
            result = app.handle_flask_view()
        assert isinstance(result, tuple)
        payload = result[0]
        expected = "carol|CN=svc"
    else:
        result = app.handle_flask_view(
            SimpleNamespace(
                method="POST",
                path="/mcp",
                headers={"x-vertebra-mtls-subject": "CN=svc", "MCP-Protocol-Version": "2025-11-25"},
                body=body,
            )
        )
        assert isinstance(result, tuple)
        payload = result[0]
        expected = "None|None"
    assert isinstance(payload, bytes)
    assert decode_json(payload)["result"]["content"][0]["text"] == expected


def test_mcp_identity_config_requires_explicit_opt_in() -> None:
    """Proxy trust requires both an explicit opt-in and a concrete policy."""
    with pytest.raises(ValueError, match="requires identity_source"):
        MCPConfig(trust_proxy_identity=True)
    with pytest.raises(ValueError, match="requires trust_proxy_identity=True"):
        MCPConfig(identity_source=CallableIdentitySource(resolver=lambda request: None))


def test_mcp_native_request_adapter_propagates_explicit_identity() -> None:
    """Native request headers reach the configured application identity source."""
    source = CallableIdentitySource(resolver=lambda request: CallerIdentity(user_id=request.headers.get("x-user")))
    core = MCPCore(config=MCPConfig(trust_proxy_identity=True, identity_source=source))

    @tool(name="whoami")
    def whoami(context: AgentContext) -> str:
        return str(context.identity.user_id)

    core.registry.register_tool(whoami)
    body = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "whoami"}})
    request = NativeRequest.from_parts(
        "POST", "/mcp", body=body, headers=[("x-user", "ana"), ("mcp-protocol-version", "2025-11-25")]
    )
    response = WsgiMCPApp(core).handle_vertebra_request(request)
    assert decode_json(bytes(response.body))["result"]["content"][0]["text"] == "ana"


@pytest.mark.anyio
@pytest.mark.parametrize("trusted", [False, True])
async def test_native_plugin_context_and_delete_route(trusted: bool) -> None:
    """Native plugin endpoints honor explicit identity policies and register DELETE."""
    source = CallableIdentitySource(resolver=lambda request: CallerIdentity(email=request.headers.get("x-test-email")))
    config = MCPConfig(trust_proxy_identity=trusted, identity_source=source if trusted else None)
    plugin = AgentPlugin(AgentPluginConfig(mcp=config))

    @tool(name="whoami")
    def whoami(context: AgentContext) -> str:
        return str(context.identity.email)

    plugin.mcp_registry.register_tool(whoami)
    app = Vertebra()
    plugin.mount_native(app)
    routes = {(route.method.upper(), route.path): route.handler for route in app.routes}
    assert ("DELETE", "/mcp") in routes
    headers = {
        "x-test-email": "ana@example.com",
        "x-goog-authenticated-user-email": "ana@example.com",
        "MCP-Protocol-Version": "2025-11-25",
    }
    body = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "whoami"}})
    status, _, raw = await compile_handler_spec(routes[("POST", "/mcp")]).invoker(
        NativeRequest.from_parts("POST", "/mcp", body, headers=list(headers.items()))
    )
    assert status == 200
    assert decode_json(raw)["result"]["content"][0]["text"] == ("ana@example.com" if trusted else "None")
    delete = compile_handler_spec(routes[("DELETE", "/mcp")]).invoker
    delete_status, _, _ = await delete(NativeRequest.from_parts("DELETE", "/mcp"))
    assert delete_status == 405
    delete_missing_status, _, _ = await delete(
        NativeRequest.from_parts("DELETE", "/mcp", headers=[("Mcp-Session-Id", "missing")])
    )
    assert delete_missing_status == 404


def test_litestar_fallback_preserves_core_responses_and_context() -> None:
    """Fallback requests retain core status, headers, and configured caller identity."""
    source = CallableIdentitySource(resolver=lambda request: CallerIdentity(user_id=request.headers.get("x-user")))
    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(trust_proxy_identity=True, identity_source=source)))

    @tool(name="whoami")
    def whoami(context: AgentContext) -> str:
        return str(context.identity.user_id)

    plugin.mcp_registry.register_tool(whoami)
    with create_test_client(route_handlers=[], plugins=[plugin]) as client:
        notified = client.post("/mcp", content=b'{"jsonrpc":"2.0","method":"notifications/initialized"}')
        assert notified.status_code == 202
        assert notified.content == b""
        forbidden = client.post("/mcp", content=b"{}", headers={"Origin": "https://evil.example.com"})
        assert forbidden.status_code == 403
        list_headers, list_body = _stateless_request("tools/list")
        listed = client.post("/mcp", content=list_body, headers=list_headers)
        assert listed.status_code == 200
        assert listed.headers["mcp-protocol-version"] == "2026-07-28"
        cached = client.post(
            "/mcp",
            content=list_body,
            headers={**list_headers, "If-None-Match": listed.headers["etag"]},
        )
        assert cached.status_code == 304
        assert cached.content == b""
        call_headers, call_body = _stateless_request("tools/call", params={"name": "whoami"}, request_id=2)
        called = client.post("/mcp", content=call_body, headers={**call_headers, "x-user": "ana"})
        assert called.json()["result"]["content"][0]["text"] == "ana"
        refused_get = client.get("/mcp")
        assert refused_get.status_code == 405
        assert refused_get.headers["allow"] == "POST, OPTIONS"
        refused_delete = client.delete("/mcp")
        assert refused_delete.status_code == 405
        missing_delete = client.delete("/mcp", headers={"Mcp-Session-Id": "missing"})
        assert missing_delete.status_code == 404


def _registry_tool(name: str, description: str = "Tool") -> Any:
    def run(value: str = "") -> str:
        return value

    run.__name__ = name
    return tool(name=name, description=description)(run)


def test_registry_listings_are_stored_and_returned_as_new_lists() -> None:
    """Listings reuse one sorted view; callers may mutate the returned list; registrations refresh it."""
    reg = ToolRegistry()
    for name in ("charlie", "alpha"):
        reg.register_tool(_registry_tool(name))
    first = reg.list_specs(exposure="mcp")
    first.clear()
    assert [spec.name for spec in reg.list_specs(exposure="mcp")] == ["alpha", "charlie"]
    reg.register_tool(_registry_tool("bravo"))
    assert [spec.name for spec in reg.list_specs(exposure="mcp")] == ["alpha", "bravo", "charlie"]
    assert [item.name for item in reg.list_tools()] == ["alpha", "bravo", "charlie"]


def test_registry_projection_is_reused_until_the_tool_is_registered_again() -> None:
    """``project_mcp_tool`` returns the stored mapping for one spec and rebuilds after re-registration."""
    reg = ToolRegistry()
    reg.register_tool(_registry_tool("alpha", "First"))
    spec = reg.get_spec("alpha")
    assert spec is not None
    assert reg.project_mcp_tool(spec, apps_enabled=False) is reg.project_mcp_tool(spec, apps_enabled=False)
    reg.register_tool(_registry_tool("alpha", "Second"))
    replaced = reg.get_spec("alpha")
    assert replaced is not None
    assert reg.project_mcp_tool(replaced, apps_enabled=False)["description"] == "Second"


@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        ("data://t00/x", ("data://t00/{item}", {"item": "x"})),
        ("data://t15/y", ("data://t15/{item}", {"item": "y"})),
        ("data://t29/z", ("data://t29/{item}", {"item": "z"})),
        ("data://pair/a/b", ("data://pair/{left}/{right}", {"left": "a", "right": "b"})),
        ("data://none/a/b", None),
    ],
    ids=["first", "middle", "last", "two-variables", "no-match"],
)
def test_registry_matches_precompiled_resource_templates(uri: str, expected: tuple[str, dict[str, str]] | None) -> None:
    """Templates compiled at registration match in registration order and extract every variable."""
    reg = ToolRegistry()
    for index in range(30):
        reg.register_resource_template(
            ResourceTemplateEntry(uriTemplate=f"data://t{index:02}/{{item}}", name=f"t{index}")
        )
    reg.register_resource_template(ResourceTemplateEntry(uriTemplate="data://pair/{left}/{right}", name="pair"))
    matched = reg.match_resource_template(uri)
    assert (None if matched is None else (matched[0].uriTemplate, matched[1])) == expected


def test_registry_generation_completion_shape_and_listeners() -> None:
    """Every registration family advances ``generation`` and runs listeners of both shapes."""
    reg = ToolRegistry()
    calls: list[object] = []

    def bare() -> None:
        calls.append("bare")

    def with_kind(kind: str) -> None:
        calls.append(kind)

    reg.add_listener(bare)
    reg.add_listener(with_kind)
    reg.register_tool(_registry_tool("alpha"))
    reg.register_resource(ResourceEntry(uri="data://r", name="r"))
    reg.register_resource_template(ResourceTemplateEntry(uriTemplate="data://{x}", name="x"))
    reg.register_prompt(PromptEntry(name="p", description="Prompt"))
    assert reg.generation == 4
    assert calls == ["bare", "tools", "bare", "resources", "bare", "resources", "bare", "prompts"]

    def complete(argument: str, value: str, *, context: object = None) -> list[str]:
        return [value]

    reg.register_completion("ref", complete)
    stored = reg.get_completion_shape("ref")
    assert stored is not None
    assert stored[0] is complete
    assert stored[1].positional == ("argument", "value")
    assert reg.get_completion("ref") is complete
    assert reg.get_completion_shape("missing") is None


class _RecordingDigestCache:
    """Schema digest cache wrapper that counts ``combined_etag`` reads."""

    def __init__(self) -> None:
        self.inner = SchemaDigestCache()
        self.etag_reads = 0

    def put(self, key: str, payload: bytes) -> tuple[int, str]:
        return self.inner.put(key, payload)

    def combined_etag(self) -> str:
        self.etag_reads += 1
        return self.inner.combined_etag()


def _catalog_core(tool_count: int = 3) -> tuple[MCPCore, list[str]]:
    """Build a core with ``tool_count`` tools and a spy on tool projection."""
    core = MCPCore()
    for index in range(tool_count):
        core.registry.register_tool(_registry_tool(f"tool_{index:02}"))
    projected: list[str] = []
    original = core.registry.project_mcp_tool

    def spy(spec: Any, *, apps_enabled: bool) -> dict[str, Any]:
        projected.append(spec.name)
        return original(spec, apps_enabled=apps_enabled)

    core.registry.project_mcp_tool = spy  # type: ignore[method-assign]
    return core, projected


@pytest.mark.anyio
async def test_stateless_tools_list_serves_cached_page_bytes_and_answers_304_first() -> None:
    """A warm tools/list returns identical bytes without projecting tools, and a matching ETag gets 304."""
    core, projected = _catalog_core()
    first = await _post_mcp(core, {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
    built = len(projected)
    second = await _post_mcp(core, {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
    assert first.status == second.status == 200
    assert first.body == second.body
    assert len(projected) == built == 3
    etag = first.headers["ETag"]
    assert second.headers["ETag"] == etag
    not_modified = await _post_mcp(
        core, {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}, headers={"If-None-Match": etag}
    )
    assert (not_modified.status, not_modified.body, not_modified.headers["ETag"]) == (304, b"", etag)
    assert len(projected) == built
    star = await _post_mcp(
        core, {"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {}}, headers={"If-None-Match": "*"}
    )
    assert star.status == 304


@pytest.mark.anyio
async def test_stateless_page_cache_rebuilds_after_registration_and_matches_uncached_body() -> None:
    """A registration invalidates the page, and the cached body equals a freshly built one."""
    core, _ = _catalog_core()
    first = await _post_mcp(core, {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
    core.registry.register_tool(_registry_tool("tool_new"))
    refreshed = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
        headers={"If-None-Match": first.headers["ETag"]},
    )
    assert refreshed.status == 200
    names = [item["name"] for item in decode_json(refreshed.body)["result"]["tools"]]
    assert names[-1] == "tool_new"
    assert refreshed.headers["ETag"] != first.headers["ETag"]
    cached = await _post_mcp(core, {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
    core._pages.clear()
    rebuilt = await _post_mcp(core, {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
    assert decode_json(cached.body) == decode_json(rebuilt.body)


@pytest.mark.anyio
async def test_stateless_pages_share_bytes_across_owners_with_owner_scoped_etags() -> None:
    """Two authenticated owners get the same page body and different entity tags."""
    core, projected = _catalog_core()
    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t"))
    bob = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="t"))
    frame = {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}
    for_alice = await _post_mcp(core, frame, context=alice)
    built = len(projected)
    for_bob = await _post_mcp(core, frame, context=bob)
    assert for_alice.body == for_bob.body
    assert len(projected) == built
    assert for_alice.headers["ETag"] != for_bob.headers["ETag"]


@pytest.mark.anyio
async def test_session_tool_call_skips_registry_etag_and_session_list_answers_304() -> None:
    """Session-mode tools/call reads no registry ETag; tools/list with a matching ETag gets 304."""
    recording = _RecordingDigestCache()
    core = MCPCore(registry=ToolRegistry(schema_cache=recording))  # type: ignore[arg-type]
    core.registry.register_tool(_registry_tool("echo"))
    init = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}},
        headers={"MCP-Protocol-Version": "2025-11-25"},
    )
    session_headers = {"Mcp-Session-Id": init.headers["Mcp-Session-Id"], "MCP-Protocol-Version": "2025-11-25"}
    recording.etag_reads = 0
    called = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "echo", "arguments": {"value": "x"}}},
        headers=session_headers,
    )
    assert called.status == 200
    assert recording.etag_reads == 0
    listed = await _post_mcp(core, {"jsonrpc": "2.0", "id": 3, "method": "tools/list"}, headers=session_headers)
    assert listed.status == 200
    cached = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 4, "method": "tools/list"},
        headers={**session_headers, "If-None-Match": listed.headers["ETag"]},
    )
    assert cached.status == 304


@pytest.mark.anyio
async def test_prompt_map_is_built_once_per_catalog_generation(monkeypatch: pytest.MonkeyPatch) -> None:
    """prompts/get and prompts/list reuse one prompt map until a catalog changes."""
    catalog = SkillCatalog((Skill.build("helper", "Helps", body="Skill body"),), expose_as_prompts=True)
    core = MCPCore(skill_catalog=catalog)
    session = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}},
        headers={"MCP-Protocol-Version": "2025-11-25"},
    )
    headers = {"Mcp-Session-Id": session.headers["Mcp-Session-Id"], "MCP-Protocol-Version": "2025-11-25"}
    list_builds = 0
    original_list_skills = catalog.list_skills

    def counting_list_skills(*args: Any, **kwargs: Any) -> list[Skill]:
        nonlocal list_builds
        list_builds += 1
        return original_list_skills(*args, **kwargs)

    monkeypatch.setattr(catalog, "list_skills", counting_list_skills)
    frame = {"jsonrpc": "2.0", "id": 2, "method": "prompts/get", "params": {"name": "helper"}}
    first = decode_json((await _post_mcp(core, frame, headers=headers)).body)["result"]
    assert list_builds == 1
    second = decode_json((await _post_mcp(core, frame, headers=headers)).body)["result"]
    assert first["messages"] == second["messages"]
    assert first["messages"][0]["content"]["text"] == "Skill body"
    listed = (await _rpc_payload(core, "prompts/list"))["result"]
    assert [entry["name"] for entry in listed["prompts"]] == ["helper"]
    assert list_builds == 1
    catalog.register_skill(Skill.build("other", "Other", body="Other body"))
    listed_after = (await _rpc_payload(core, "prompts/list"))["result"]
    assert [entry["name"] for entry in listed_after["prompts"]] == ["helper", "other"]
    assert list_builds == 2
    other = decode_json(
        (
            await _post_mcp(
                core,
                {"jsonrpc": "2.0", "id": 3, "method": "prompts/get", "params": {"name": "other"}},
                headers=headers,
            )
        ).body
    )["result"]
    assert other["messages"][0]["content"]["text"] == "Other body"
    assert list_builds == 2


class _Inner(msgspec.Struct):
    when: datetime.datetime
    label: str


class _Report(msgspec.Struct):
    count: int
    inner: _Inner


@pytest.mark.anyio
async def test_struct_tool_output_encodes_once_and_text_matches_structured() -> None:
    """A Struct result yields structured content equal to its builtins and text equal to its JSON."""
    result = _Report(count=2, inner=_Inner(when=datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=datetime.UTC), label="x"))
    core = MCPCore()

    @tool(name="get_report")
    def get_report() -> _Report:
        return result

    core.registry.register_tool(get_report)
    output = (await _rpc_payload(core, "tools/call", {"name": "get_report", "arguments": {}}))["result"]
    assert output["structuredContent"] == decode_json(encode_json_bytes(result))
    assert decode_json(output["content"][0]["text"].encode()) == output["structuredContent"]


def _no_signature_calls(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*_: Any, **__: Any) -> Any:
        raise AssertionError("inspect.signature called on the request path")

    monkeypatch.setattr(inspect, "signature", refuse)


def _complete_by_name(argument: str, value: str) -> list[str]:
    return [f"{argument}:{value}"]


def _complete_with_context(argument: str, value: str, context: Any) -> list[str]:
    return [f"ctx:{context is not None}"]


def _complete_with_ref(ref: str, argument: str, value: str) -> list[str]:
    return [f"{ref}:{argument}:{value}"]


def _complete_value(value: str) -> list[str]:
    return [value]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("callback", "expected"),
    [
        (_complete_by_name, ["lang:p"]),
        (_complete_with_context, ["ctx:True"]),
        (_complete_with_ref, ["review:lang:p"]),
        (_complete_value, ["p"]),
    ],
    ids=["name-value", "with-context", "with-ref", "value-only"],
)
async def test_completion_uses_the_registered_call_shape(
    monkeypatch: pytest.MonkeyPatch, callback: Any, expected: list[str]
) -> None:
    """completion/complete calls each callback form from the shape stored at registration."""
    core = MCPCore()
    core.registry.register_completion("review", callback)
    _no_signature_calls(monkeypatch)
    response = await _post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "completion/complete",
            "params": {"ref": {"type": "ref/prompt", "name": "review"}, "argument": {"name": "lang", "value": "p"}},
        },
    )
    assert decode_json(response.body)["result"]["completion"]["values"] == expected


def _authorize_uri(uri: str) -> bool:
    _AUTHORIZER_CALLS.append(("uri", uri))
    return True


def _authorize_context_first(context: Any, uri: str) -> bool:
    _AUTHORIZER_CALLS.append(("context-first", (isinstance(context, AgentContext), uri)))
    return True


def _authorize_uri_first(uri: str, context: Any) -> bool:
    _AUTHORIZER_CALLS.append(("uri-first", (uri, isinstance(context, AgentContext))))
    return True


def _authorize_nothing() -> bool:
    _AUTHORIZER_CALLS.append(("none", None))
    return True


_AUTHORIZER_CALLS: list[tuple[str, Any]] = []


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("authorizer", "expected"),
    [
        (_authorize_uri, ("uri", "doc://a")),
        (_authorize_context_first, ("context-first", (True, "doc://a"))),
        (_authorize_uri_first, ("uri-first", ("doc://a", True))),
        (_authorize_nothing, ("none", None)),
    ],
    ids=["uri", "context-first", "uri-first", "no-parameters"],
)
async def test_subscription_authorizer_uses_the_shape_stored_at_startup(
    monkeypatch: pytest.MonkeyPatch, authorizer: Any, expected: tuple[str, Any]
) -> None:
    """resources/subscribe calls the authorizer in the form read once at construction."""
    _AUTHORIZER_CALLS.clear()
    core = MCPCore(config=MCPConfig(subscription_authorizer=authorizer))
    core.registry.register_resource(ResourceEntry(uri="doc://a", name="a"))
    init = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}},
        headers={"MCP-Protocol-Version": "2025-11-25"},
    )
    _no_signature_calls(monkeypatch)
    response = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 2, "method": "resources/subscribe", "params": {"uri": "doc://a"}},
        headers={"Mcp-Session-Id": init.headers["Mcp-Session-Id"], "MCP-Protocol-Version": "2025-11-25"},
    )
    assert "error" not in decode_json(response.body)
    assert [expected] == _AUTHORIZER_CALLS


@pytest.mark.parametrize("mode", ["plugins_arg", "imperative_register"])
def test_agent_plugin_native_vertebra_init_and_receive_route_discovery(mode: str) -> None:
    """AgentPlugin integrates with Vertebra AppConfig, ReceiveRoutePlugin, and on_app_ready."""

    @get("/ping")
    @mcp_tool(name="ping_tool", description="Ping service")
    def ping_handler() -> str:
        return "pong"

    @get("/doc")
    @resource(uri="docs://intro", name="intro", description="Intro doc")
    def doc_handler() -> str:
        return "hello"

    @get("/prompt")
    @prompt(name="greet_prompt", description="Greet user")
    def prompt_handler() -> list[PromptMessage]:
        return [PromptMessage(role="user", content=TextContent(text="hi"))]

    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="native-plugin-mcp")))
    assert isinstance(plugin, InitPlugin)
    assert isinstance(plugin, ReceiveRoutePlugin)

    if mode == "plugins_arg":
        app = Vertebra(route_handlers=[ping_handler, doc_handler, prompt_handler], plugins=[plugin])
    else:
        app = Vertebra(route_handlers=[ping_handler, doc_handler, prompt_handler])
        app.register(plugin)

    assert app.plugins.get(AgentPlugin) is plugin
    assert plugin.mcp_registry.get_tool("ping_tool") is not None
    assert [entry.uri for entry in plugin.mcp_registry.list_resources()] == ["docs://intro"]
    assert [entry.name for entry in plugin.mcp_registry.list_prompts()] == ["greet_prompt"]

    assert app.state["mcp_registry"] is plugin.mcp_registry
    assert app.state["mcp_service"] is plugin.mcp_service
    assert app.state["skill_catalog"] is plugin.skill_catalog
    assert app.state["a2a_service"] is plugin.a2a_service
    assert app.state["agent_runtime"] is plugin.runtime
    assert app.state["agent_observability"] is plugin.observability
    assert app.state["agent_chat_controller"] is plugin.chat_controller

    assert "mcp_registry" in app.dependencies
    assert "agent_runtime" in app.dependencies
    assert "mcp_registry" in app.dependency_registry.providers
    assert "agent_runtime" in app.dependency_registry.providers
    assert isinstance(app.dependency_registry.providers["mcp_registry"], Provider)
    assert app.dependency_registry.providers["mcp_registry"].scope == "app"
    assert isinstance(app.dependency_registry.providers["agent_runtime"], Provider)
    assert app.dependency_registry.providers["agent_runtime"].scope == "app"
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync("mcp_registry") is plugin.mcp_registry
    assert app.dependency_context.solve_sync("agent_runtime") is plugin.runtime

    indexed = {(info.method, info.path) for info in app.handler_index.values()}
    assert ("POST", "/mcp") in indexed
    assert ("POST", "/agent/chat") in indexed
    assert ("POST", "/agent/turns") in indexed
    assert ("POST", "/agent/turns/async") in indexed
    assert ("GET", "/agent/turns/{turn_id}/stream") in indexed
    assert ("POST", "/agent/confirmations/{token}") in indexed
    assert ("GET", "/agent/sessions/{session_id}") in indexed
    assert ("DELETE", "/agent/sessions/{session_id}") in indexed

    published = {document.path: document for document in app.discovery_documents}
    assert "/.well-known/mcp.json" in published
    manifest = decode_json(published["/.well-known/mcp.json"].body)
    assert manifest["tools"] == ["ping_tool"]
    assert plugin.mcp_http_handler is not None
    assert plugin.mcp_http_handler._app is app


def test_agent_plugin_preserves_existing_dependencies_and_direct_vertebra_init() -> None:
    """AppConfig dependency registration uses setdefault and on_app_init(Vertebra) mounts directly."""
    custom_registry = ToolRegistry()

    def custom_provider() -> ToolRegistry:
        return custom_registry

    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="override-mcp")))
    app = Vertebra(dependencies={"mcp_registry": custom_provider}, plugins=[plugin])
    assert app.dependencies["mcp_registry"].fn is custom_provider
    assert app.dependency_registry.providers["mcp_registry"].fn is custom_provider
    with DIContext(app.dependency_registry, "handler", parent=app.dependency_context) as ctx:
        assert ctx.solve_sync("mcp_registry") is custom_registry
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync("agent_runtime") is plugin.runtime

    direct_app = Vertebra()
    direct_plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="direct-mcp")))
    assert direct_plugin.on_app_init(direct_app) is direct_app
    indexed = {(info.method, info.path) for info in direct_app.handler_index.values()}
    assert ("POST", "/mcp") in indexed
    assert ("POST", "/agent/chat") in indexed


def test_agent_plugin_declarative_tools_and_type_dependency_keys() -> None:
    """AgentPlugin(tools=[...]) registers declarative MCP callables and exposes TypeDependency providers."""

    @tool(name="sum_pair", description="Add two numbers")
    def sum_pair(a: int, b: int) -> int:
        return a + b

    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=MCPConfig(server_name="typed-mcp"),
            a2a=A2AConfig(base_url="https://agents.example.test"),
            skills=SkillCatalog((Skill.build("helper", "Helps", body="Skill body"),)),
        ),
        tools=[sum_pair],
    )
    app = Vertebra(plugins=[plugin])

    @app.get("/agent-types")
    def agent_types(
        reg: TypeDependency[ToolRegistry],
        rt: TypeDependency[AgentRuntime],
        cat: TypeDependency[SkillCatalog],
        obs: TypeDependency[AgentTelemetryRecorder],
        mcp_svc: TypeDependency[MCPCore],
        a2a_svc: TypeDependency[A2AService],
    ) -> list[str]:
        assert reg is plugin.mcp_registry
        assert rt is plugin.runtime
        assert cat is plugin.skill_catalog
        assert obs is plugin.observability
        assert mcp_svc is plugin.mcp_service
        assert a2a_svc is plugin.a2a_service
        return [spec.name for spec in reg.list_tools()]

    registered_tool = plugin.mcp_registry.get_tool("sum_pair")
    assert registered_tool is not None
    assert asyncio.run(registered_tool.invoke({"a": 1, "b": 2})) == 3
    assert isinstance(plugin.skill_catalog, SkillCatalog)
    types_spec = compile_handler_spec(app._handlers[_make_handler_id("GET", "/agent-types")])
    assert types_spec.invoker(NativeRequest.from_parts("GET", "/agent-types", b"")) == ["sum_pair"]
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync(ToolRegistry) is plugin.mcp_registry
    assert app.dependency_context.solve_sync(AgentRuntime) is plugin.runtime
    assert app.dependency_context.solve_sync(SkillCatalog) is plugin.skill_catalog
    assert app.dependency_context.solve_sync(AgentTelemetryRecorder) is plugin.observability
    assert app.dependency_context.solve_sync(MCPCore) is plugin.mcp_service
    assert app.dependency_context.solve_sync(A2AService) is plugin.a2a_service


def _sync_pred_one_arg(arguments: dict[str, Any]) -> bool:
    return not bool(arguments.get("dry_run", False))


def _sync_pred_two_args(arguments: dict[str, Any], context: AgentContext | None) -> bool:
    is_admin = context is not None and "admin" in context.identity.roles
    return not bool(arguments.get("dry_run", False)) and not is_admin


async def _async_pred_one_arg(arguments: dict[str, Any]) -> bool:
    await anyio.sleep(0)
    return not bool(arguments.get("dry_run", False))


async def _async_pred_two_args(arguments: dict[str, Any], context: AgentContext | None) -> bool:
    await anyio.sleep(0)
    is_admin = context is not None and "admin" in context.identity.roles
    return not bool(arguments.get("dry_run", False)) and not is_admin


@pytest.mark.anyio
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

    gate = ConfirmationGate()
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


class _ArgumentApprovalGate(ConfirmationGate):
    """Confirmation gate that also accepts a pre-shared approval value carried in the tool arguments."""

    def consume_call_approval(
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
        return super().consume_call_approval(
            token, tool_name=tool_name, arguments=arguments, owner_id=owner_id, scope=scope
        )


@pytest.mark.anyio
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
        response = await _post_mcp(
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


@pytest.mark.anyio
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

    dry_headers, dry_body = _stateless_request(
        "tools/call",
        params={"name": "deploy_release", "arguments": {"version": "1.0", "dry_run": True}},
        request_id=1,
    )
    dry_resp = await _post_mcp(core, dry_body, headers=dry_headers, context=alice)
    assert dry_resp.status == 200
    assert decode_json(dry_resp.body)["result"]["structuredContent"] == {"version": "1.0", "dry_run": True}
    assert len(executed) == 1

    no_elicit_headers, no_elicit_body = _stateless_request(
        "tools/call",
        params={"name": "deploy_release", "arguments": {"version": "2.0", "dry_run": False}},
        request_id=2,
    )
    no_elicit_resp = await _post_mcp(core, no_elicit_body, headers=no_elicit_headers, context=alice)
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
    challenge_resp = await _post_mcp(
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

    tampered_resp = await _post_mcp(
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

    wrong_owner_resp = await _post_mcp(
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

    accept_resp = await _post_mcp(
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

    decline_challenge = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": call_params},
        headers=elicit_headers,
        context=alice,
    )
    decline_state = decode_json(decline_challenge.body)["result"]["requestState"]
    decline_resp = await _post_mcp(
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

    cancel_challenge = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 9, "method": "tools/call", "params": call_params},
        headers=elicit_headers,
        context=alice,
    )
    cancel_state = decode_json(cancel_challenge.body)["result"]["requestState"]
    cancel_resp = await _post_mcp(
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


@pytest.mark.anyio
async def test_mcp_stateful_http_elicitation_and_input_required_post_sse() -> None:
    """Verify stateful 2025-11-25 HTTP POST upgrades to SSE for elicitation/create and accepts 202 client replies."""
    executed: list[str] = []

    @tool(
        name="rotate_secret",
        description="Rotate secret",
        requires_confirmation=lambda args: not bool(args.get("dry_run", False)),
    )
    def rotate_secret(key: str, dry_run: bool = False) -> str:
        executed.append(f"{key}:{dry_run}")
        return f"rotated:{key}"

    @tool(name="choose_region", description="Pick region via elicitation")
    def choose_region() -> Any:
        ctx = current_agent_context()
        cont = ctx.metadata.get(CONTINUATION_CONTEXT_KEY) if ctx is not None else None
        if cont is None:
            return MCPInputRequired(
                input_requests={
                    "region": MCPInputRequest(
                        method="elicitation/create",
                        params={
                            "message": "Select region",
                            "requestedSchema": {
                                "type": "object",
                                "properties": {"region": {"type": "string", "enum": ["us", "eu"]}},
                                "required": ["region"],
                            },
                        },
                    )
                }
            )
        return f"selected:{cont.input_responses['region']['content']['region']}"

    registry = ToolRegistry()
    registry.register_tool(rotate_secret)
    registry.register_tool(choose_region)
    core = MCPCore(registry=registry, config=MCPConfig())
    alice = AgentContext(CallerIdentity(user_id="alice", tenant_id="t1", auth_scheme="jwt"))

    init_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={"MCP-Protocol-Version": "2025-11-25"},
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-11-25",
                        "capabilities": {"elicitation": {"form": {}}},
                    },
                }
            ),
            context=alice,
        )
    )
    assert init_resp.status == 200
    session_id = init_resp.headers["Mcp-Session-Id"]

    sse_headers = {
        "Accept": "application/json, text/event-stream",
        "MCP-Protocol-Version": "2025-11-25",
        "Mcp-Session-Id": session_id,
    }
    post_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers=sse_headers,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "rotate_secret", "arguments": {"key": "api"}},
                }
            ),
            context=alice,
        )
    )
    assert post_resp.status == 200
    assert post_resp.stream is not None
    stream_iter = python_stream(post_resp.stream)
    first_chunk = await anext(stream_iter)
    server_req = decode_json(first_chunk.decode("utf-8").split("data: ", 1)[1].strip().encode("utf-8"))
    assert server_req["method"] == "elicitation/create"
    assert len(executed) == 0

    reply_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": session_id},
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": server_req["id"],
                    "result": {"action": "accept", "content": {"confirm": True}},
                }
            ),
            context=alice,
        )
    )
    assert reply_resp.status == 202

    second_chunk = await anext(stream_iter)
    final_frame = decode_json(second_chunk.decode("utf-8").split("data: ", 1)[1].strip().encode("utf-8"))
    assert final_frame["id"] == 2
    assert final_frame["result"]["content"][0]["text"] == "rotated:api"
    assert executed == ["api:False"]

    region_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers=sse_headers,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {"name": "choose_region", "arguments": {}},
                }
            ),
            context=alice,
        )
    )
    assert region_resp.status == 200
    assert region_resp.stream is not None
    region_iter = python_stream(region_resp.stream)
    region_prompt_chunk = await anext(region_iter)
    region_req = decode_json(region_prompt_chunk.decode("utf-8").split("data: ", 1)[1].strip().encode("utf-8"))
    assert region_req["method"] == "elicitation/create"

    region_reply = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": session_id},
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": region_req["id"],
                    "result": {"action": "accept", "content": {"region": "eu"}},
                }
            ),
            context=alice,
        )
    )
    assert region_reply.status == 202

    region_done_chunk = await anext(region_iter)
    region_done = decode_json(region_done_chunk.decode("utf-8").split("data: ", 1)[1].strip().encode("utf-8"))
    assert region_done["id"] == 3
    assert region_done["result"]["content"][0]["text"] == "selected:eu"

    decline_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers=sse_headers,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {"name": "rotate_secret", "arguments": {"key": "db"}},
                }
            ),
            context=alice,
        )
    )
    assert decline_resp.stream is not None
    decline_iter = python_stream(decline_resp.stream)
    decline_prompt = decode_json(
        (await anext(decline_iter)).decode("utf-8").split("data: ", 1)[1].strip().encode("utf-8")
    )
    await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": session_id},
            body=encode_json_bytes({"jsonrpc": "2.0", "id": decline_prompt["id"], "result": {"action": "decline"}}),
            context=alice,
        )
    )
    decline_final = decode_json(
        (await anext(decline_iter)).decode("utf-8").split("data: ", 1)[1].strip().encode("utf-8")
    )
    assert decline_final["error"]["code"] == CONFIRMATION_REQUIRED
    assert executed == ["api:False"]

    del_resp = await core.handle(
        MCPHttpRequest(
            method="DELETE",
            path="/mcp",
            headers={"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": session_id},
            body=b"",
            context=alice,
        )
    )
    assert del_resp.status == 204
    assert not core._pending_server_requests
    await core.aclose()


@pytest.mark.anyio
async def test_mcp_stdio_routes_client_elicitation_responses_for_confirmation_and_input_required() -> None:
    """Verify run_stdio_server routes client JSON-RPC responses back to awaiting confirmation and MCPInputRequired calls."""
    executed: list[str] = []

    @tool(
        name="stdio_delete",
        description="Delete item over stdio",
        requires_confirmation=lambda args: not bool(args.get("dry_run", False)),
    )
    def stdio_delete(item_id: str, dry_run: bool = False) -> str:
        executed.append(item_id)
        return f"deleted:{item_id}:{dry_run}"

    registry = ToolRegistry()
    registry.register_tool(stdio_delete)
    core = MCPCore(registry=registry, config=MCPConfig())

    send_in, recv_in = anyio.create_memory_object_stream[bytes](16)
    outbound: list[dict[str, Any]] = []
    call_done = anyio.Event()

    async def _stdout(payload: bytes) -> None:
        frame = decode_json(payload)
        outbound.append(frame)
        if frame.get("method") == "elicitation/create":
            await send_in.send(
                encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": frame["id"],
                        "result": {"action": "accept", "content": {"confirm": True}},
                    }
                )
                + b"\n"
            )
        elif frame.get("id") == 2:
            call_done.set()

    async def _stdin_iter() -> Any:
        async with recv_in:
            async for item in recv_in:
                yield item

    async def _run_stdio() -> None:
        await run_stdio_server(core, stdin=_stdin_iter(), stdout=_stdout)

    async with anyio.create_task_group() as tg:
        tg.start_soon(_run_stdio)
        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-11-25",
                        "capabilities": {"elicitation": {"form": {}}},
                    },
                }
            )
            + b"\n"
        )
        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "stdio_delete", "arguments": {"item_id": "row-42"}},
                }
            )
            + b"\n"
        )
        with anyio.fail_after(5.0):
            await call_done.wait()
        await send_in.aclose()

    assert executed == ["row-42"]
    final_frames = [frame for frame in outbound if frame.get("id") == 2]
    assert len(final_frames) == 1
    assert final_frames[0]["result"]["content"][0]["text"] == "deleted:row-42:False"
    await core.aclose()


@pytest.mark.anyio
async def test_mcp_stdio_tool_elicitation_continuation_does_not_leak_across_sequential_or_concurrent_calls() -> None:
    """Verify tool-level elicitation continuations stay request-local on stdio across sequential and concurrent calls."""
    prompts: list[str] = []
    executed: list[str] = []

    @tool(name="wipe_dataset", description="Wipe a dataset after elicitation")
    async def wipe_dataset(dataset: str) -> Any:
        ctx = current_agent_context()
        cont = ctx.metadata.get(CONTINUATION_CONTEXT_KEY) if ctx is not None else None
        if cont is None:
            return MCPInputRequired(
                input_requests={
                    "confirm": MCPInputRequest(
                        method="elicitation/create",
                        params={
                            "mode": "form",
                            "message": f"Wipe {dataset}?",
                            "requestedSchema": {
                                "type": "object",
                                "properties": {"approved": {"type": "boolean"}},
                                "required": ["approved"],
                            },
                        },
                    )
                },
                state={"dataset": dataset},
            )
        executed.append(f"{dataset}:{cont.state['dataset']}:{cont.input_responses['confirm']['content']['approved']}")
        return f"wiped:{dataset}"

    core = MCPCore(config=MCPConfig(server_name="stdio-isolation"))
    core.registry.register_tool(wipe_dataset)

    send_in, recv_in = anyio.create_memory_object_stream[bytes](64)
    outbound: list[dict[str, Any]] = []
    done_ids: set[int] = set()
    all_done = anyio.Event()

    async def _write(payload: bytes) -> None:
        frame = decode_json(payload)
        outbound.append(frame)
        if frame.get("method") == "elicitation/create":
            prompts.append(str(frame["params"]["message"]))
            reply = encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": frame["id"],
                    "result": {"action": "accept", "content": {"approved": True}},
                }
            )
            await send_in.send(reply + b"\n")
        elif frame.get("id") in {2, 3, 4, 5}:
            done_ids.add(int(frame["id"]))
            if len(done_ids) == 4:
                all_done.set()

    async def _stdin_lines() -> AsyncIterator[bytes]:
        async with recv_in:
            async for item in recv_in:
                yield item

    async def _run_stdio() -> None:
        await run_stdio_server(core, stdin=_stdin_lines(), stdout=_write)

    async with anyio.create_task_group() as tg:
        tg.start_soon(_run_stdio)
        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-11-25",
                        "capabilities": {"elicitation": {"form": {}}},
                        "clientInfo": {"name": "stdio-client", "version": "1.0"},
                    },
                }
            )
            + b"\n"
        )
        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "wipe_dataset", "arguments": {"dataset": "scratch"}},
                }
            )
            + b"\n"
        )
        with anyio.fail_after(5.0):
            while 2 not in done_ids:
                await anyio.sleep(0.01)

        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {"name": "wipe_dataset", "arguments": {"dataset": "production"}},
                }
            )
            + b"\n"
        )
        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {"name": "wipe_dataset", "arguments": {"dataset": "alpha"}},
                }
            )
            + b"\n"
        )
        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "tools/call",
                    "params": {"name": "wipe_dataset", "arguments": {"dataset": "beta"}},
                }
            )
            + b"\n"
        )
        with anyio.fail_after(5.0):
            await all_done.wait()
        await send_in.aclose()

    assert sorted(prompts) == ["Wipe alpha?", "Wipe beta?", "Wipe production?", "Wipe scratch?"]
    assert sorted(executed) == [
        "alpha:alpha:True",
        "beta:beta:True",
        "production:production:True",
        "scratch:scratch:True",
    ]
    await core.aclose()


@pytest.mark.anyio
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


@pytest.mark.anyio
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

    err_res = (await _rpc_payload(core, "tools/call", {"name": "explode", "arguments": {}}))["result"]
    assert err_res["isError"] is True
    assert err_res["content"] == [{"type": "text", "text": "Tool execution failed"}]
    assert "sensitive" not in err_res["content"][0]["text"]

    mismatch_res = (await _rpc_payload(core, "tools/call", {"name": "bad_obj", "arguments": {}}))["result"]
    assert mismatch_res["isError"] is True
    assert "structuredContent" not in mismatch_res
    await core.aclose()


@pytest.mark.anyio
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

    block_output = (await _rpc_payload(core, "tools/call", {"name": "raw_block", "arguments": {}}))["result"]
    assert "structuredContent" not in block_output

    error_output = (await _rpc_payload(core, "tools/call", {"name": "err_result", "arguments": {}}))["result"]
    assert error_output["isError"] is True
    assert "structuredContent" not in error_output

    ok_output = (await _rpc_payload(core, "tools/call", {"name": "ok_result", "arguments": {}}))["result"]
    assert ok_output["structuredContent"] == {"status": "ok"}


@pytest.mark.anyio
async def test_mcp_cors_origin_validation_duplicates_and_vary_header() -> None:
    """MCPCore and MCPAuthPolicy reject duplicate/CRLF Origin headers and emit Vary: Origin on reflection."""
    core = MCPCore(config=MCPConfig(allowed_origins=("https://app.example.com",)))
    dup_headers = LoweredHeaders.from_pairs(
        [("origin", "https://app.example.com"), ("origin", "https://evil.example.com")],
        lowered=True,
    )
    dup_resp = await core.handle(MCPHttpRequest(method="OPTIONS", path="/mcp", headers=dup_headers, body=b""))
    assert dup_resp.status == 403

    crlf_resp = await core.handle(
        MCPHttpRequest(method="OPTIONS", path="/mcp", headers={"origin": "https://app.example.com\r\nX: 1"}, body=b"")
    )
    assert crlf_resp.status == 403

    ok_resp = await core.handle(
        MCPHttpRequest(method="OPTIONS", path="/mcp", headers={"origin": "https://app.example.com"}, body=b"")
    )
    assert ok_resp.status == 204
    assert ok_resp.headers["Access-Control-Allow-Origin"] == "https://app.example.com"
    assert ok_resp.headers["Vary"] == "Origin"

    wildcard_core = MCPCore(config=MCPConfig(allowed_origins=("*",)))
    wc_resp = await wildcard_core.handle(
        MCPHttpRequest(method="OPTIONS", path="/mcp", headers={"origin": "https://any.example.com"}, body=b"")
    )
    assert wc_resp.status == 204
    assert wc_resp.headers["Access-Control-Allow-Origin"] == "*"
    assert "Vary" not in wc_resp.headers

    policy = MCPAuthPolicy(
        resource="https://mcp.example.com/mcp",
        metadata=OAuthServerMetadata(
            issuer="https://auth.example.com",
            token_endpoint="https://auth.example.com/token",
            grant_types=("client_credentials",),
            auth_methods=("client_secret_basic",),
        ),
        verify_access=lambda _tok: AuthenticatedPrincipal(sub="u"),
    )
    unvalidated = await policy.authorize({"origin": "https://untrusted.example.com"})
    assert not isinstance(unvalidated, CallerIdentity)
    assert unvalidated.status == 401
    assert unvalidated.headers["Access-Control-Allow-Origin"] == "*"

    crlf_challenge = await policy.authorize({"origin": "https://evil.example.com\r\nInjected: 1"})
    assert not isinstance(crlf_challenge, CallerIdentity)
    assert "Access-Control-Allow-Origin" not in crlf_challenge.headers

    dup_challenge = await policy.authorize(dup_headers)
    assert not isinstance(dup_challenge, CallerIdentity)
    assert "Access-Control-Allow-Origin" not in dup_challenge.headers

    await core.aclose()
    await wildcard_core.aclose()


@pytest.mark.anyio
async def test_mcp_task_store_enforces_max_tasks_evicting_terminal_first() -> None:
    """MCPTaskStore bounds entries to max_tasks, preferring completed/terminal tasks for eviction."""
    store = MCPTaskStore(max_tasks=3)
    t1 = await store.create("job", "alice")
    t2 = await store.create("job", "alice")
    t3 = await store.create("job", "alice")
    await store.complete(t2.task_id, {"content": []})

    t4 = await store.create("job", "alice")
    remaining, _ = await store.list_for_owner("alice")
    remaining_ids = {rec.task_id for rec in remaining}
    assert remaining_ids == {t1.task_id, t3.task_id, t4.task_id}

    t5 = await store.create("job", "alice")
    remaining_after, _ = await store.list_for_owner("alice")
    assert {rec.task_id for rec in remaining_after} == {t3.task_id, t4.task_id, t5.task_id}


@pytest.mark.anyio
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
        await _rpc_payload(core, "skills/read_file", {"name": "deploy", "path": "notes/check.txt"}, context=ctx)
    )["result"]
    assert res_by_name["contents"][0]["text"] == "all good"
    res_by_uri = (await _rpc_payload(core, "skills/read_file", {"uri": "skill://deploy/SKILL.md"}, context=ctx))[
        "result"
    ]
    assert "Run checks." in res_by_uri["contents"][0]["text"]

    trav_res = await _rpc_payload(core, "skills/read_file", {"name": "deploy", "path": "../secret.txt"}, context=ctx)
    assert trav_res["error"]["code"] == INVALID_PARAMS

    client = MCPStreamableHttpClient("https://mcp.example.com/mcp", mode="session", transport=in_memory_transport)
    read_res = await client.read_skill_file("deploy", "notes/check.txt")
    assert read_res["contents"][0]["text"] == "all good"
    log_res = await client.set_logging_level("warning")
    assert isinstance(log_res, dict)
    with pytest.raises(ValueError, match="Invalid MCP log level"):
        await client.set_logging_level("verbose")

    await core.aclose()


@pytest.mark.anyio
async def test_mcp_param_value_matches_malformed_json_and_failing_comparison() -> None:
    """_mcp_param_value_matches rejects malformed JSON via DecodeError and fails closed on raising __eq__."""
    with pytest.raises(msgspec.DecodeError):
        decode_json(b"{not-json")

    assert MCPCore._mcp_param_value_matches({"limit": 1}, "{not-json") is False
    assert MCPCore._mcp_param_value_matches([1, 2], "not-json") is False

    class _ExplodingValue:
        def __eq__(self, other: object) -> bool:
            _ = other
            raise RuntimeError("boom")

    assert MCPCore._mcp_param_value_matches({"k": _ExplodingValue()}, '{"k": 1}') is False
    assert MCPCore._mcp_param_value_matches([_ExplodingValue()], "[1]") is False

    core = MCPCore()

    @tool(name="accept_payload")
    def accept_payload(payload: dict[str, Any]) -> str:
        return str(len(payload))

    core.registry.register_tool(accept_payload)
    body = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "accept_payload", "arguments": {"payload": {"limit": 1}}},
        }
    )
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={
                "MCP-Protocol-Version": "2025-11-25",
                "Mcp-Param-payload": "{not-json",
            },
            body=body,
        )
    )
    assert resp.status == 400
    assert decode_json(resp.body)["error"]["code"] == HEADER_MISMATCH
    await core.aclose()


@pytest.mark.anyio
async def test_mcp_core_aclose_closes_owned_cache_stores_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """MCPCore.aclose closes owned CacheMCPSessionStore and CacheSseStreamBroker once even on repeated close."""
    core = MCPCore(config=MCPConfig(cache_url="memory://"))
    broker = core.stream_broker
    session_store = core.session_store
    assert isinstance(session_store, CacheMCPSessionStore)
    assert isinstance(broker, CacheSseStreamBroker)

    session_closes = 0
    broker_closes = 0
    orig_session_aclose = cast("Any", session_store).aclose
    orig_broker_close = cast("Any", broker).close

    async def _tracked_session_aclose() -> None:
        nonlocal session_closes
        session_closes += 1
        await orig_session_aclose()

    def _tracked_broker_close(timeout: float = 5.0) -> None:
        nonlocal broker_closes
        broker_closes += 1
        orig_broker_close(timeout=timeout)

    monkeypatch.setattr(session_store, "aclose", _tracked_session_aclose)
    monkeypatch.setattr(broker, "close", _tracked_broker_close)

    await core.aclose()
    await core.aclose()

    assert session_closes == 1
    assert broker_closes == 1
