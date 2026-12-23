"""Conformance tests for MCP notifications, resource subscriptions, skills, UI extensions, completions, and cache."""

import base64
import hashlib
import random
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, cast

import pytest
from fastapi import FastAPI
from flask import Flask
from litestar import Litestar
from litestar.testing import TestClient as LitestarTestClient
from starlette.applications import Starlette
from starlette.testclient import TestClient as StarletteTestClient

from tests.unit.agent._sse import python_stream
from vertebra._vertebra import Request as NativeRequest
from vertebra.agent.a2a.models import PushNotificationConfig, Task, TaskStatus
from vertebra.agent.a2a.push import PushNotificationDispatcher
from vertebra.agent.a2a.task_cache import CacheA2ATaskStore
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.jsonrpc import (
    INVALID_PARAMS,
    METHOD_NOT_FOUND,
)
from vertebra.agent.core.schema import tool
from vertebra.agent.core.sse import SseFrame
from vertebra.agent.core.sse_cache import CacheSseStreamBroker
from vertebra.agent.mcp import (
    PERMISSION_DENIED,
    SESSION_CAPACITY_EXHAUSTED,
    SKILLS_EXTENSION,
    UI_EXTENSION,
    UI_MIME_TYPE,
    MCPConfig,
    MCPCore,
    MCPHttpRequest,
    MCPHttpResponse,
    MCPIcon,
    MCPSessionStore,
    MCPSkillsConfig,
    MCPTaskStore,
    PromptEntry,
    PromptMessage,
    ResourceEntry,
    ResourceTemplateEntry,
    Skill,
    SkillAccessError,
    SkillCatalog,
    SkillController,
    SkillFile,
    SkillIntegrityError,
    TaskLookupError,
    TextContent,
    ToolRegistry,
    build_webmcp_manifest,
    mcp_resource,
    mcp_tool,
)
from vertebra.agent.mcp.client import mcp_request_headers
from vertebra.agent.mcp.protocol import CLIENT_CAPABILITIES_META, stateless_request_meta
from vertebra.agent.mcp.routes import build_well_known_mcp_document
from vertebra.agent.mcp.sessions import CacheMCPSessionStore
from vertebra.agent.mcp.skills import (
    _EXPORT_SOURCE_MAX_SKILL_MD_BYTES,
    SKILL_EXPORT_MAX_ARCHIVE_BYTES,
    SKILL_EXPORT_MAX_DESCRIPTION_LEN,
    SKILL_EXPORT_MAX_FILES,
    SKILL_EXPORT_MAX_NAME_LEN,
    SKILL_EXPORT_MAX_SKILL_MD_CHARS,
    FilesystemSkillSource,
    SkillZipExportEntry,
    SkillZipExportResult,
    export_skill_zips,
    parse_skill_frontmatter,
)
from vertebra.agent.mcp.skills_binding import SkillsBinding
from vertebra.agent.mcp.task_binding import MCP_TASKS_EXTENSION, TasksBinding
from vertebra.agent.mcp.tasks import CacheMCPTaskStore
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.cache.keys import resolve_relative_key_prefix
from vertebra.extensions.django.cache import CacheBackend as DjangoCacheBackend
from vertebra.extensions.django.mcp import attach_mcp_routes as attach_django_mcp
from vertebra.extensions.django.mcp import dispatch_mcp_request as dispatch_django_mcp
from vertebra.extensions.fastapi.mcp import mount_mcp_routes as mount_fastapi_mcp
from vertebra.extensions.flask.cache import FlaskCachingBackend
from vertebra.extensions.flask.mcp import attach_mcp_routes as attach_flask_mcp
from vertebra.extensions.starlette.mcp import mount_mcp_routes as mount_starlette_mcp
from vertebra.framework.app import Vertebra
from vertebra.framework.queues.base import QueueBackendSettings
from vertebra.framework.queues.service import QueueService
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json_bytes


def _stateless_wire(
    payload: dict[str, Any], *, capabilities: dict[str, Any] | None = None
) -> tuple[dict[str, str], dict[str, Any]]:
    params = dict(payload.get("params", {}))
    received = dict(params.get("_meta", {}))
    params["_meta"] = {**stateless_request_meta(capabilities=capabilities), **received}
    frame = {**payload, "params": params}
    return mcp_request_headers(frame), frame


def _skills_list_wire(identifier: int = 1) -> tuple[dict[str, str], dict[str, Any]]:
    return _stateless_wire({"jsonrpc": "2.0", "id": identifier, "method": "skills/list"})


async def _post_mcp(
    core: MCPCore,
    payload: dict[str, Any],
    *,
    headers: dict[str, str] | None = None,
    context: AgentContext | None = None,
) -> MCPHttpResponse:
    if headers is not None and headers.get("MCP-Protocol-Version") == "2026-07-28":
        required, payload = _stateless_wire(payload)
        headers = {**required, **headers}
    return await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers=headers or {},
            body=encode_json_bytes(payload),
            context=context,
        )
    )


def _decode_sse_json(chunk: bytes) -> dict[str, Any]:
    lines = [line[len("data: ") :] for line in chunk.decode("utf-8").splitlines() if line.startswith("data: ")]
    return dict(decode_json("\n".join(lines).encode("utf-8")))


async def _init_session(
    core: MCPCore,
    *,
    context: AgentContext | None = None,
    version: str = "2025-11-25",
    capabilities: dict[str, Any] | None = None,
) -> str:
    params: dict[str, Any] = {"protocolVersion": version}
    if capabilities is not None:
        params["capabilities"] = capabilities
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=context,
            body=encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": params}),
        )
    )
    assert resp.status == 200
    return resp.headers["Mcp-Session-Id"]


async def test_mcp_list_changed_logging_and_progress_notifications() -> None:
    """Registry listeners, level-gated MCPCore.log, and POST/session progress notifications deliver frames."""
    zero_arg_calls: list[str] = []
    kind_calls: list[str] = []

    core = MCPCore(config=MCPConfig(default_log_level="warning"))
    core.registry.add_listener(lambda: zero_arg_calls.append("mutated"))
    core.registry.add_listener(kind_calls.append)

    @tool(name="slow_tool")
    async def slow_tool(ctx: AgentContext) -> str:
        await ctx.progress_reporter.report(1, total=2, message="halfway")
        await ctx.progress_reporter.report(2, total=2, message="done")
        return "finished"

    sid = await _init_session(core)
    sse_resp = await core.handle(
        MCPHttpRequest(
            method="GET",
            path="/mcp",
            headers={"Accept": "text/event-stream", "Mcp-Session-Id": sid},
        )
    )
    assert sse_resp.stream is not None

    core.registry.register_tool(slow_tool)
    core.registry.register_resource(ResourceEntry(uri="doc://1", name="Doc1", reader=lambda: "text"))
    core.registry.register_prompt(PromptEntry(name="p1", description="Prompt1", getter=list))

    assert len(zero_arg_calls) == 3
    assert kind_calls == ["tools", "resources", "prompts"]

    list_changed_methods = [_decode_sse_json(await anext(python_stream(sse_resp.stream)))["method"] for _ in range(3)]
    assert list_changed_methods == [
        "notifications/tools/list_changed",
        "notifications/resources/list_changed",
        "notifications/prompts/list_changed",
    ]

    assert await core.log("info", "ignored-below-default") == 0
    assert await core.log("warning", {"detail": "warn-msg"}, logger="mcp.test") == 1
    log_evt = _decode_sse_json(await anext(python_stream(sse_resp.stream)))
    assert log_evt["method"] == "notifications/message"
    assert log_evt["params"] == {"level": "warning", "data": {"detail": "warn-msg"}, "logger": "mcp.test"}

    set_level_resp = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 10, "method": "logging/setLevel", "params": {"level": "error"}},
        headers={"Mcp-Session-Id": sid},
    )
    assert set_level_resp.status == 200
    assert await core.log("warning", "suppressed-after-setlevel") == 0
    assert await core.log("error", "delivered-error") == 1
    assert _decode_sse_json(await anext(python_stream(sse_resp.stream)))["params"]["data"] == "delivered-error"

    session_prog_resp = await _post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 11,
            "method": "tools/call",
            "params": {"name": "slow_tool", "_meta": {"progressToken": "tok-sess"}},
        },
        headers={"Mcp-Session-Id": sid, "Accept": "application/json"},
    )
    assert session_prog_resp.status == 200
    assert decode_json(session_prog_resp.body)["result"]["content"][0]["text"] == "finished"
    p1 = _decode_sse_json(await anext(python_stream(sse_resp.stream)))
    p2 = _decode_sse_json(await anext(python_stream(sse_resp.stream)))
    assert p1["method"] == "notifications/progress"
    assert p1["params"] == {"progressToken": "tok-sess", "progress": 1, "total": 2, "message": "halfway"}
    assert p2["params"]["progress"] == 2
    await _aclose(sse_resp.stream)

    post_sse_resp = await _post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tools/call",
            "params": {"name": "slow_tool", "_meta": {"progressToken": "tok-post"}},
        },
        headers={"MCP-Protocol-Version": "2026-07-28", "Accept": "application/json, text/event-stream"},
    )
    assert post_sse_resp.status == 200
    assert post_sse_resp.headers["Content-Type"] == "text/event-stream"
    assert post_sse_resp.stream is not None
    post_frames = [_decode_sse_json(chunk) async for chunk in python_stream(post_sse_resp.stream)]
    assert len(post_frames) == 3
    assert post_frames[0]["method"] == "notifications/progress"
    assert post_frames[0]["params"]["progressToken"] == "tok-post"
    assert post_frames[1]["method"] == "notifications/progress"
    assert post_frames[2]["id"] == 12
    assert post_frames[2]["result"]["content"][0]["text"] == "finished"

    disabled_tools_core = MCPCore(config=MCPConfig(tools_enabled=False, logging=False))
    disabled_sid = await _init_session(disabled_tools_core)
    disabled_stream_resp = await disabled_tools_core.handle(
        MCPHttpRequest(
            method="GET",
            path="/mcp",
            headers={"Accept": "text/event-stream", "Mcp-Session-Id": disabled_sid},
        )
    )
    assert disabled_stream_resp.stream is not None
    disabled_tools_core.registry.register_tool(slow_tool)
    assert await disabled_tools_core.log("emergency", "ignored-when-logging-disabled") == 0
    await _aclose(disabled_stream_resp.stream)


async def test_mcp_resource_subscriptions_fanout_cleanup_and_listen() -> None:
    """Authorized resources/subscribe, notify_resource_updated, cleanup, and 2026-07-28 subscriptions/listen work."""
    now_mono = [100.0]
    store = MCPSessionStore(ttl_seconds=10.0, clock=lambda: now_mono[0])

    async def _authorizer(uri: str, ctx: AgentContext | None) -> bool:
        if uri == "doc://forbidden":
            return False
        if uri == "doc://explode":
            raise RuntimeError("auth backend failure")
        return True

    skill = Skill.build("guide", "Guide", body="# Guide", files={"SKILL.md": "# Guide"})
    catalog = SkillCatalog(skills=[skill])
    core = MCPCore(
        config=MCPConfig(subscription_authorizer=_authorizer, sse_heartbeat_seconds=5.0),
        session_store=store,
        skill_catalog=catalog,
    )
    core.registry.register_resource(ResourceEntry(uri="doc://allowed", name="Allowed", reader=lambda: "ok"))
    core.registry.register_resource(ResourceEntry(uri="doc://forbidden", name="Forbidden", reader=lambda: "no"))
    core.registry.register_resource(ResourceEntry(uri="doc://explode", name="Explode", reader=lambda: "boom"))
    core.registry.register_resource_template(
        ResourceTemplateEntry(uriTemplate="item://{item_id}", name="Item", reader=lambda item_id: item_id)
    )

    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    sid = await _init_session(core, context=alice)
    get_resp = await core.handle(
        MCPHttpRequest(
            method="GET",
            path="/mcp",
            context=alice,
            headers={"Accept": "text/event-stream", "Mcp-Session-Id": sid},
        )
    )
    assert get_resp.stream is not None

    async def _post_alice(req_id: int, method: str, params: dict[str, Any], sess_id: str = sid) -> MCPHttpResponse:
        return await core.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                context=alice,
                headers={"Mcp-Session-Id": sess_id},
                body=encode_json_bytes({"jsonrpc": "2.0", "id": req_id, "method": method, "params": params}),
            )
        )

    for valid_uri in ("doc://allowed", "item://42", "skill://guide/SKILL.md"):
        sub_resp = await _post_alice(2, "resources/subscribe", {"uri": valid_uri})
        assert sub_resp.status == 200
        assert "error" not in decode_json(sub_resp.body)

    missing_resp = await _post_alice(3, "resources/subscribe", {"uri": "doc://missing"})
    assert decode_json(missing_resp.body)["error"]["code"] == INVALID_PARAMS

    listen_406 = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 5, "method": "subscriptions/listen", "params": {}},
        headers={"MCP-Protocol-Version": "2026-07-28", "Accept": "application/json"},
    )
    assert listen_406.status == 406

    listen_resp = await _post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 6,
            "method": "subscriptions/listen",
            "params": {"notifications": {"resourceSubscriptions": ["doc://allowed"], "toolsListChanged": True}},
        },
        headers={"MCP-Protocol-Version": "2026-07-28"},
    )
    assert listen_resp.status == 200
    assert listen_resp.stream is not None
    listen_init = _decode_sse_json(await anext(python_stream(listen_resp.stream)))
    assert listen_init["method"] == "notifications/subscriptions/acknowledged"
    sub_id = listen_init["params"]["_meta"]["io.modelcontextprotocol/subscriptionId"]
    assert sub_id == 6

    delivered = await core.notify_resource_updated("doc://allowed")
    assert delivered == 2

    session_notif = _decode_sse_json(await anext(python_stream(get_resp.stream)))
    assert session_notif == {
        "jsonrpc": "2.0",
        "method": "notifications/resources/updated",
        "params": {"uri": "doc://allowed"},
    }
    listen_notif = _decode_sse_json(await anext(python_stream(listen_resp.stream)))
    assert listen_notif["method"] == "notifications/resources/updated"
    assert listen_notif["params"]["uri"] == "doc://allowed"
    assert listen_notif["params"]["_meta"]["io.modelcontextprotocol/subscriptionId"] == sub_id

    @tool(name="listen_added")
    def listen_added() -> str:
        return "ok"

    core.registry.register_tool(listen_added)
    _ = await anext(python_stream(get_resp.stream))
    listen_lc = _decode_sse_json(await anext(python_stream(listen_resp.stream)))
    assert listen_lc["method"] == "notifications/tools/list_changed"
    assert listen_lc["params"]["_meta"]["io.modelcontextprotocol/subscriptionId"] == sub_id

    await _aclose(listen_resp.stream)
    assert not core._listen_registrations

    unsub_resp = await _post_alice(7, "resources/unsubscribe", {"uri": "item://42"})
    assert decode_json(unsub_resp.body)["result"] == {}
    unsub_again = await _post_alice(8, "resources/unsubscribe", {"uri": "item://42"})
    assert decode_json(unsub_again.body)["result"] == {}
    assert await core.notify_resource_updated("item://42") == 0

    del_resp = await core.handle(
        MCPHttpRequest(method="DELETE", path="/mcp", context=alice, headers={"Mcp-Session-Id": sid})
    )
    assert del_resp.status == 204
    await _aclose(get_resp.stream)
    assert await core.notify_resource_updated("doc://allowed") == 0

    sid_ttl = await _init_session(core, context=alice)
    ttl_stream_resp = await core.handle(
        MCPHttpRequest(
            method="GET",
            path="/mcp",
            context=alice,
            headers={"Accept": "text/event-stream", "Mcp-Session-Id": sid_ttl},
        )
    )
    assert ttl_stream_resp.stream is not None
    await _post_alice(9, "resources/subscribe", {"uri": "doc://allowed"}, sess_id=sid_ttl)
    now_mono[0] = 120.0
    assert await core.notify_resource_updated("doc://allowed") == 0
    await _aclose(ttl_stream_resp.stream)


@pytest.mark.parametrize("denied_uri", ["doc://forbidden", "doc://explode"])
async def test_mcp_resource_subscribe_denied_uris(denied_uri: str) -> None:
    """Resource subscription enforces resource authorization and fails closed on authorizer errors."""
    alice = AgentContext(identity=CallerIdentity(user_id="alice"))

    async def _authorizer(uri: str, ctx: AgentContext | None) -> bool:
        _ = ctx
        if uri == "doc://forbidden":
            return False
        if uri == "doc://explode":
            raise RuntimeError("auth backend failure")
        return True

    core = MCPCore(config=MCPConfig(subscription_authorizer=_authorizer))
    core.registry.register_resource(ResourceEntry(uri="doc://forbidden", name="forb", reader=lambda: "secret"))
    core.registry.register_resource(ResourceEntry(uri="doc://explode", name="boom", reader=lambda: "boom"))
    sid = await _init_session(core, context=alice)
    denied_resp = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 4, "method": "resources/subscribe", "params": {"uri": denied_uri}},
        headers={"Mcp-Session-Id": sid},
        context=alice,
    )
    assert decode_json(denied_resp.body)["error"]["code"] == PERMISSION_DENIED


async def test_mcp_resource_subscription_limits_and_disabled_flag() -> None:
    """Enforce max_subscriptions_per_session and resource_subscriptions=False gating."""
    limited_core = MCPCore(config=MCPConfig(max_subscriptions_per_session=2))
    for uri in ("doc://1", "doc://2", "doc://3"):
        limited_core.registry.register_resource(ResourceEntry(uri=uri, name=uri, reader=lambda val=uri: val))
    sid = await _init_session(limited_core)

    for uri in ("doc://1", "doc://2"):
        resp = await _post_mcp(
            limited_core,
            {"jsonrpc": "2.0", "id": 1, "method": "resources/subscribe", "params": {"uri": uri}},
            headers={"Mcp-Session-Id": sid},
        )
        assert "error" not in decode_json(resp.body)

    over_limit = await _post_mcp(
        limited_core,
        {"jsonrpc": "2.0", "id": 2, "method": "resources/subscribe", "params": {"uri": "doc://3"}},
        headers={"Mcp-Session-Id": sid},
    )
    assert decode_json(over_limit.body)["error"]["code"] == SESSION_CAPACITY_EXHAUSTED

    disabled_core = MCPCore(config=MCPConfig(resource_subscriptions=False))
    disabled_core.registry.register_resource(ResourceEntry(uri="doc://1", name="doc1", reader=lambda: "1"))
    disc = await _post_mcp(
        disabled_core,
        {"jsonrpc": "2.0", "id": 3, "method": "server/discover"},
        headers={"MCP-Protocol-Version": "2026-07-28"},
    )
    assert decode_json(disc.body)["result"]["capabilities"]["resources"]["subscribe"] is False


@pytest.mark.parametrize("method", ["resources/subscribe", "resources/unsubscribe"])
async def test_mcp_resource_subscriptions_disabled_rejects_methods(method: str) -> None:
    """Reject subscription methods with -32601 when resource_subscriptions=False."""
    disabled_core = MCPCore(config=MCPConfig(resource_subscriptions=False))
    disabled_core.registry.register_resource(ResourceEntry(uri="doc://1", name="doc1", reader=lambda: "1"))
    disabled_sid = await _init_session(disabled_core)
    err_resp = await _post_mcp(
        disabled_core,
        {"jsonrpc": "2.0", "id": 4, "method": method, "params": {"uri": "doc://1"}},
        headers={"Mcp-Session-Id": disabled_sid},
    )
    assert decode_json(err_resp.body)["error"]["code"] == METHOD_NOT_FOUND


@pytest.mark.parametrize("raw_value", ["none", "config", "catalog"])
def test_skill_catalog_coerce_accepts_valid_inputs(tmp_path: Path, raw_value: str) -> None:
    """SkillCatalog.coerce handles None, MCPSkillsConfig, and existing SkillCatalog instances."""
    if raw_value == "none":
        assert SkillCatalog.coerce(None) is None
        return
    if raw_value == "config":
        skill_dir = tmp_path / "db-tuner"
        skill_dir.mkdir()
        (skill_dir / "SKILL.md").write_text("---\nname: db-tuner\ndescription: Tune SQL\n---\nBody\n", encoding="utf-8")
        coerced = SkillCatalog.coerce(MCPSkillsConfig(paths=(tmp_path,)))
        assert isinstance(coerced, SkillCatalog)
        assert [s.name for s in coerced.list_skills()] == ["db-tuner"]
        return
    existing = SkillCatalog([Skill.build("alpha", "Alpha desc", body="Alpha body")])
    assert SkillCatalog.coerce(existing) is existing


@pytest.mark.parametrize("bad_value", ["not-a-config", 42, ["skill"]])
def test_skill_catalog_coerce_rejects_invalid_types(bad_value: Any) -> None:
    """SkillCatalog.coerce fails loud with TypeError on unsupported inputs."""
    with pytest.raises(TypeError, match="MCPSkillsConfig"):
        SkillCatalog.coerce(bad_value)


@pytest.mark.parametrize("lookup", ["alpha-ops", "skill://alpha-ops", "skill://alpha-ops/SKILL.md"])
def test_skill_catalog_filtering_uri_lookup_unregister_and_refresh(tmp_path: Path, lookup: str) -> None:
    """SkillCatalog supports tag/query filtering, skill:// lookup forms, listeners, unregister, and refresh."""
    alpha_dir = tmp_path / "alpha-ops"
    alpha_dir.mkdir()
    (alpha_dir / "SKILL.md").write_text(
        '---\nname: alpha-ops\ntitle: "Alpha Operations"\ndescription: "Run Oracle playbooks"\ntags: [oracle, ops]\n---\nAlpha instructions\n',
        encoding="utf-8",
    )
    beta_dir = tmp_path / "beta-docs"
    beta_dir.mkdir()
    (beta_dir / "SKILL.md").write_text(
        '---\nname: beta-docs\ntitle: "Beta Writer"\ndescription: "Write guides"\ntags: [oracle]\n---\nBeta instructions\n',
        encoding="utf-8",
    )

    catalog = SkillCatalog.from_config(MCPSkillsConfig(paths=(tmp_path,)))
    listener_calls: list[int] = []
    catalog.add_listener(lambda: listener_calls.append(1))

    resolved = catalog.get_skill(lookup)
    assert resolved is not None
    assert resolved.name == "alpha-ops"
    assert resolved.title == "Alpha Operations"
    assert catalog.get_skill("skill://alpha-ops/references/other.md") is None

    assert [s.name for s in catalog.list_skills(tags=["oracle"])] == ["alpha-ops", "beta-docs"]
    assert [s.name for s in catalog.list_skills(tags=["oracle", "ops"])] == ["alpha-ops"]
    assert [s.name for s in catalog.list_skills(query="writer")] == ["beta-docs"]
    assert [s.name for s in catalog.list_skills(query="PLAYBOOKS")] == ["alpha-ops"]

    entry_uris = [e.uri for e in catalog.resource_entries()]
    assert "skill://alpha-ops/SKILL.md" in entry_uris

    assert catalog.refresh() is False
    assert listener_calls == []

    (alpha_dir / "SKILL.md").write_text(
        '---\nname: alpha-ops\ntitle: "Alpha Operations"\ndescription: "Updated Oracle playbooks"\ntags: [oracle, ops]\n---\nUpdated instructions\n',
        encoding="utf-8",
    )
    assert catalog.refresh() is True
    assert len(listener_calls) == 1
    refreshed = catalog.get_skill("alpha-ops")
    assert refreshed is not None
    assert refreshed.description == "Updated Oracle playbooks"

    manual = Skill.build("manual-one", "Manual skill", body="Manual body", files={"SKILL.md": "Manual body"})
    catalog.register_skill(manual)
    assert len(listener_calls) == 2
    removed = catalog.unregister_skill("manual-one")
    assert removed is not None
    assert removed.name == "manual-one"
    assert catalog.unregister_skill("manual-one") is None
    assert len(listener_calls) == 3


async def test_mcp_skills_extension_pagination_blobs_prompts_and_notifications(tmp_path: Path) -> None:
    """MCPCore exposes io.modelcontextprotocol/skills, binary PNG blobs, skill prompts, and list_changed SSE."""
    png_bytes = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x01"
    skill_dir = tmp_path / "vision-skill"
    (skill_dir / "assets").mkdir(parents=True)
    (skill_dir / "SKILL.md").write_text(
        '---\nname: vision-skill\ntitle: "Vision Helper"\ndescription: "Inspect images"\ntags: [vision, ui]\n---\nUse vision steps.\n',
        encoding="utf-8",
    )
    (skill_dir / "assets" / "logo.png").write_bytes(png_bytes)

    extra_skills = [
        Skill.build(
            f"extra-{idx:03d}",
            f"Extra skill {idx}",
            body=f"Body {idx}",
            tags=("batch",),
        )
        for idx in range(55)
    ]
    catalog = SkillCatalog.from_config(
        MCPSkillsConfig(paths=(tmp_path,), expose_as_prompts=True, list_changed=True, directory_read=True)
    )
    for item in extra_skills:
        catalog.register_skill(item)

    core = MCPCore(skill_catalog=catalog)
    core.registry.register_prompt(
        PromptEntry(
            name="vision-skill",
            description="Explicit prompt override",
            getter=lambda: [PromptMessage(role="user", content=TextContent(text="Explicit prompt wins"))],
        )
    )

    stateless_headers = {"MCP-Protocol-Version": "2026-07-28"}
    disc_resp = await _post_mcp(
        core, {"jsonrpc": "2.0", "id": 1, "method": "server/discover"}, headers=stateless_headers
    )
    caps = decode_json(disc_resp.body)["result"]["capabilities"]
    assert "skills" not in caps
    assert caps["extensions"][SKILLS_EXTENSION] == {"directoryRead": True}

    page1_resp = await _post_mcp(core, {"jsonrpc": "2.0", "id": 2, "method": "skills/list"}, headers=stateless_headers)
    page1 = decode_json(page1_resp.body)["result"]
    assert len(page1["skills"]) == 50
    next_cursor = page1["nextCursor"]

    page2_resp = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 3, "method": "skills/list", "params": {"cursor": next_cursor}},
        headers=stateless_headers,
    )
    page2 = decode_json(page2_resp.body)["result"]
    assert len(page2["skills"]) == 6
    assert "nextCursor" not in page2
    assert page2["resultType"] == "complete"
    assert page2["skills"][-1]["uri"] == "skill://vision-skill/SKILL.md"

    session_sid = await _init_session(core)
    filtered_resp = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 4, "method": "skills/list", "params": {"tags": ["vision"], "query": "Helper"}},
        headers={"Mcp-Session-Id": session_sid},
    )
    filtered_skills = decode_json(filtered_resp.body)["result"]["skills"]
    assert [s["name"] for s in filtered_skills] == ["vision-skill"]
    assert filtered_skills[0]["title"] == "Vision Helper"

    ctx = AgentContext()
    res_list = await core._handle_resources_list({"cursor": page2["skills"][-1].get("unused")}, ctx)
    res_uris = [r["uri"] for r in res_list["resources"]]
    assert any(u.startswith("skill://") for u in res_uris)
    tmpl_list = await core._handle_resources_templates_list(None, ctx)
    assert any(t["uriTemplate"] == "skill://{name}/{path}" for t in tmpl_list["resourceTemplates"])

    png_read = await core._handle_resources_read({"uri": "skill://vision-skill/assets/logo.png"}, ctx)
    png_content = png_read["contents"][0]
    assert png_content["mimeType"] == "image/png"
    assert "text" not in png_content
    assert base64.b64decode(png_content["blob"]) == png_bytes

    skill_prompt_get = await core._handle_prompts_get({"name": "extra-001"}, ctx)
    assert skill_prompt_get["messages"][0]["content"]["text"] == "Body 1"

    override_prompt_get = await core._handle_prompts_get({"name": "vision-skill"}, ctx)
    assert override_prompt_get["messages"][0]["content"]["text"] == "Explicit prompt wins"

    sid = await _init_session(core)
    sse_resp = await core.handle(
        MCPHttpRequest(
            method="GET",
            path="/mcp",
            headers={"Accept": "text/event-stream", "Mcp-Session-Id": sid},
        )
    )
    assert sse_resp.stream is not None
    try:
        (skill_dir / "SKILL.md").write_text(
            '---\nname: vision-skill\ntitle: "Vision Helper v2"\ndescription: "Inspect images"\ntags: [vision]\n---\nUpdated vision steps.\n',
            encoding="utf-8",
        )
        assert catalog.refresh() is True
        first_evt = decode_json(
            (await anext(python_stream(sse_resp.stream))).decode("utf-8").split("data: ", 1)[1].strip()
        )
        second_evt = decode_json(
            (await anext(python_stream(sse_resp.stream))).decode("utf-8").split("data: ", 1)[1].strip()
        )
        assert {first_evt["method"], second_evt["method"]} == {
            "notifications/skills/list_changed",
            "notifications/resources/list_changed",
        }
    finally:
        await _aclose(sse_resp.stream)

    restricted_core = MCPCore(
        skill_catalog=MCPSkillsConfig(paths=(tmp_path,), directory_read=False),
    )
    restricted_caps = (await restricted_core._handle_discover(None, ctx))["capabilities"]
    assert "directoryRead" not in restricted_caps["extensions"][SKILLS_EXTENSION]
    with pytest.raises(SkillAccessError):
        assert restricted_core.skill_catalog is not None
        restricted_core.skill_catalog.read_directory("skill://vision-skill")
    dir_resp = await _post_mcp(
        restricted_core,
        {"jsonrpc": "2.0", "id": 9, "method": "resources/directory/read", "params": {"uri": "skill://vision-skill"}},
        headers=stateless_headers,
    )
    assert decode_json(dir_resp.body)["error"]["code"] == METHOD_NOT_FOUND


@pytest.mark.parametrize("bad_case", ["dangling", "flat-dangling", "non-ui-scheme", "wrong-mime"])
def test_mcp_apps_validate_ui_links_rejects_broken_configs(bad_case: str) -> None:
    """MCPCore.validate() and ToolRegistry.validate_ui_links raise ImproperConfigurationError on invalid UI links."""
    core = MCPCore()
    if bad_case == "dangling":

        @tool(name="t_dangling", meta={"ui": {"resourceUri": "ui://app/missing.html"}})
        def t_dangling() -> str:
            return "x"

        core.registry.register_tool(t_dangling)
    elif bad_case == "flat-dangling":

        @tool(name="t_flat", meta={"ui/resourceUri": "ui://app/missing-flat.html"})
        def t_flat() -> str:
            return "x"

        core.registry.register_tool(t_flat)
    elif bad_case == "non-ui-scheme":

        @tool(name="t_http", meta={"ui": {"resourceUri": "https://evil.example/widget.html"}})
        def t_http() -> str:
            return "x"

        core.registry.register_tool(t_http)
    else:
        core.registry.register_resource(
            ResourceEntry(uri="ui://app/plain.html", name="plain", mimeType="text/plain", reader=lambda: "<div/>")
        )

        @tool(name="t_wrong_mime", meta={"ui": {"resourceUri": "ui://app/plain.html"}})
        def t_wrong_mime() -> str:
            return "x"

        core.registry.register_tool(t_wrong_mime)

    with pytest.raises(ImproperConfigurationError):
        core.validate()


async def test_mcp_apps_projection_app_only_filtering_etag_and_webmcp() -> None:
    """SEP-1865 UI metadata flows through tools/resources/templates/ETag, filters app-only tools, and excludes WebMCP."""

    class DashboardController(SkillController):
        @mcp_resource(
            "ui://app/dashboard.html",
            name="dashboard_ui",
            title="Live Dashboard",
            mime_type=UI_MIME_TYPE,
            icons=[MCPIcon(src="https://cdn.example/dash.png", mimeType="image/png", sizes=("64x64",))],
            meta={"ui": {"prefersBorder": True}},
        )
        def dashboard_ui(self) -> str:
            return "<html>dashboard</html>"

        @mcp_resource(
            "ui://app/item/{item_id}.html",
            name="item_ui",
            title="Item View",
            mime_type=UI_MIME_TYPE,
            meta={"ui": {"csp": {"frameDomains": []}}},
        )
        def item_ui(self, item_id: str) -> str:
            return f"<html>{item_id}</html>"

        @mcp_tool(
            name="refresh_dashboard",
            title="Refresh Dashboard",
            webmcp=True,
            ui_resource_uri="ui://app/dashboard.html",
            ui_visibility=["app"],
        )
        def refresh_dashboard(self) -> str:
            return "refreshed"

        @mcp_tool(
            name="open_dashboard",
            title="Open Dashboard",
            webmcp=True,
            ui_resource_uri="ui://app/dashboard.html",
            ui_visibility=["model", "app"],
        )
        def open_dashboard(self) -> str:
            return "opened"

    core = MCPCore()
    core.registry.register_controller(DashboardController())
    etag_before = core.registry.etag()
    core.validate()

    @tool(
        name="open_dashboard",
        title="Open Dashboard",
        webmcp=True,
        meta={"ui": {"resourceUri": "ui://app/dashboard.html", "visibility": ["model", "app"], "rev": 2}},
    )
    def open_dashboard_v2() -> str:
        return "opened"

    temp_reg = ToolRegistry()
    temp_reg.register_controller(DashboardController())
    temp_reg.register_tool(open_dashboard_v2)
    assert temp_reg.etag() != etag_before

    no_ui_tools = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
        headers={"MCP-Protocol-Version": "2026-07-28"},
    )
    assert [t["name"] for t in decode_json(no_ui_tools.body)["result"]["tools"]] == ["open_dashboard"]
    assert "ui" not in decode_json(no_ui_tools.body)["result"]["tools"][0].get("_meta", {})

    stateless_ui_tools = await _post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/list",
            "params": {
                "_meta": {
                    "io.modelcontextprotocol/clientCapabilities": {
                        "extensions": {UI_EXTENSION: {"mimeTypes": [UI_MIME_TYPE]}}
                    }
                }
            },
        },
        headers={"MCP-Protocol-Version": "2026-07-28"},
    )
    assert [t["name"] for t in decode_json(stateless_ui_tools.body)["result"]["tools"]] == [
        "open_dashboard",
        "refresh_dashboard",
    ]
    assert (
        decode_json(stateless_ui_tools.body)["result"]["tools"][0]["_meta"]["ui"]["resourceUri"]
        == "ui://app/dashboard.html"
    )

    app_only_call = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "refresh_dashboard"}},
        headers={"MCP-Protocol-Version": "2026-07-28"},
    )
    assert decode_json(app_only_call.body)["error"]["code"] == INVALID_PARAMS
    visible_call = await _post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "refresh_dashboard",
                "_meta": {CLIENT_CAPABILITIES_META: {"extensions": {UI_EXTENSION: {"mimeTypes": [UI_MIME_TYPE]}}}},
            },
        },
        headers={"MCP-Protocol-Version": "2026-07-28"},
    )
    assert decode_json(visible_call.body)["result"]["content"][0]["text"] == "refreshed"

    ui_sid = await _init_session(core, capabilities={"extensions": {UI_EXTENSION: {}}})
    session_ui_list = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 4, "method": "tools/list", "params": {}},
        headers={"Mcp-Session-Id": ui_sid},
    )
    assert [t["name"] for t in decode_json(session_ui_list.body)["result"]["tools"]] == [
        "open_dashboard",
        "refresh_dashboard",
    ]

    ctx = AgentContext()
    show_all_core = MCPCore(config=MCPConfig(hide_app_only_tools=False, ui_mime_types=()))
    show_all_core.registry.register_controller(DashboardController())
    show_all_disc = await show_all_core._handle_discover(None, ctx)
    assert UI_EXTENSION not in show_all_disc["capabilities"].get("extensions", {})
    assert [t["name"] for t in (await show_all_core._handle_tools_list(None, ctx))["tools"]] == [
        "open_dashboard",
        "refresh_dashboard",
    ]

    res_list = await core._handle_resources_list(None, ctx)
    assert res_list["resources"][0]["title"] == "Live Dashboard"
    assert res_list["resources"][0]["icons"] == [
        {"src": "https://cdn.example/dash.png", "mimeType": "image/png", "sizes": ["64x64"]}
    ]
    assert res_list["resources"][0]["_meta"] == {"ui": {"prefersBorder": True}}

    res_read = await core._handle_resources_read({"uri": "ui://app/dashboard.html"}, ctx)
    assert res_read["contents"][0]["_meta"] == {"ui": {"prefersBorder": True}}

    tmpl_list = await core._handle_resources_templates_list(None, ctx)
    assert tmpl_list["resourceTemplates"][0]["title"] == "Item View"
    assert tmpl_list["resourceTemplates"][0]["_meta"] == {"ui": {"csp": {"frameDomains": []}}}

    manifest = build_webmcp_manifest(core.registry)
    assert [t.name for t in manifest.tools] == ["open_dashboard"]
    seq_manifest = build_webmcp_manifest([t.spec for t in core.registry.list_tools()])
    assert [t.name for t in seq_manifest.tools] == ["open_dashboard"]


@pytest.mark.parametrize(
    ("skill_names", "expected"),
    [
        (None, []),
        ([], []),
        (["zeta", "alpha", "zeta"], ["alpha", "zeta"]),
    ],
)
def test_build_well_known_mcp_document_emits_sorted_skills(
    skill_names: list[str] | None,
    expected: list[str],
) -> None:
    """Verify build_well_known_mcp_document always includes deduplicated sorted skills."""
    doc = build_well_known_mcp_document(MCPConfig(server_name="wk-test"), skill_names=skill_names)
    assert doc["skills"] == expected


def _build_demo_skills_config(tmp_path: Path) -> MCPSkillsConfig:
    skill_dir = tmp_path / "triage"
    skill_dir.mkdir(parents=True, exist_ok=True)
    (skill_dir / "SKILL.md").write_text(
        "---\nname: triage\ntitle: Triage Skill\ndescription: Run triage\n---\n# Triage\nRun triage.\n",
        encoding="utf-8",
    )
    return MCPSkillsConfig(paths=(tmp_path,))


async def test_agent_plugin_native_and_litestar_skills_and_ui_validation(tmp_path: Path) -> None:
    """Verify AgentPlugin wires SkillCatalog, well-known skills, and mount-time ui:// validation."""
    skills_cfg = _build_demo_skills_config(tmp_path)

    native_app = Vertebra()

    @mcp_tool(name="ping_native")
    def ping_native() -> str:
        return "pong"

    native_plugin = AgentPlugin(AgentPluginConfig(skills=skills_cfg))
    native_plugin.mcp_registry.register_tool(ping_native)
    native_plugin.mount_native(native_app)
    assert native_plugin.mcp_service is not None
    native_skills = await native_plugin.mcp_service._handle_skills_list(None, AgentContext())
    assert [s["name"] for s in native_skills["skills"]] == ["triage"]

    broken_native_app = Vertebra()

    @mcp_tool(name="broken_native", ui_resource_uri="ui://missing/view.html")
    def broken_native() -> str:
        return "fail"

    broken_native_plugin = AgentPlugin(AgentPluginConfig(skills=skills_cfg))
    broken_native_plugin.mcp_registry.register_tool(broken_native)
    with pytest.raises(ImproperConfigurationError, match="ui://missing/view.html"):
        broken_native_plugin.mount_native(broken_native_app)

    ls_plugin = AgentPlugin(AgentPluginConfig(skills=skills_cfg))
    ls_app = Litestar(route_handlers=[], plugins=[ls_plugin])
    with LitestarTestClient(app=ls_app) as client:
        wk_resp = client.get("/.well-known/mcp.json")
        assert wk_resp.status_code == 200
        assert wk_resp.json()["skills"] == ["triage"]

        headers, frame = _skills_list_wire()
        skills_resp = client.post("/mcp", headers=headers, json=frame)
        assert skills_resp.status_code == 200
        assert [s["uri"] for s in skills_resp.json()["result"]["skills"]] == ["skill://triage/SKILL.md"]

    broken_ls_plugin = AgentPlugin(AgentPluginConfig(skills=skills_cfg))

    @mcp_tool(name="broken_ls", ui_resource_uri="ui://missing/ls.html")
    def broken_ls() -> str:
        return "fail"

    broken_ls_plugin.mcp_registry.register_tool(broken_ls)
    with pytest.raises(ImproperConfigurationError, match="ui://missing/ls.html"):
        Litestar(route_handlers=[], plugins=[broken_ls_plugin])


@pytest.mark.parametrize("use_fastapi", [False, True])
def test_starlette_and_fastapi_mount_skills_well_known_and_ui_validation(tmp_path: Path, use_fastapi: bool) -> None:
    """Verify Starlette and FastAPI mount_mcp_routes wire SkillCatalog, well-known skills, and UI validation."""
    skills_cfg = _build_demo_skills_config(tmp_path)
    app = FastAPI() if use_fastapi else Starlette()
    mount_fn = mount_fastapi_mcp if use_fastapi else mount_starlette_mcp
    mount_fn(app, skills=skills_cfg)

    with StarletteTestClient(app) as client:
        wk_resp = client.get("/.well-known/mcp.json")
        assert wk_resp.status_code == 200
        assert wk_resp.json()["skills"] == ["triage"]

        headers, frame = _skills_list_wire()
        skills_resp = client.post("/mcp", headers=headers, json=frame)
        assert skills_resp.status_code == 200
        assert [s["uri"] for s in skills_resp.json()["result"]["skills"]] == ["skill://triage/SKILL.md"]

    bad_app = FastAPI() if use_fastapi else Starlette()
    bad_registry = ToolRegistry()

    @mcp_tool(name="broken_asgi", ui_resource_uri="ui://missing/asgi.html")
    def broken_asgi() -> str:
        return "fail"

    bad_registry.register_tool(broken_asgi)
    with pytest.raises(ImproperConfigurationError, match="ui://missing/asgi.html"):
        mount_fn(bad_app, registry=bad_registry, skills=skills_cfg)


def test_flask_and_django_mount_skills_well_known_and_ui_validation(tmp_path: Path) -> None:
    """Verify Flask and Django mounts expose skills, emit well-known skill lists, and validate ui:// links."""
    skills_cfg = _build_demo_skills_config(tmp_path)

    flask_app = Flask(__name__)
    attach_flask_mcp(flask_app, skills=skills_cfg)
    with flask_app.test_client() as client:
        wk_resp = client.get("/.well-known/mcp.json")
        assert wk_resp.status_code == 200
        assert decode_json(wk_resp.data)["skills"] == ["triage"]

        headers, frame = _skills_list_wire()
        skills_resp = client.post("/mcp", headers=headers, json=frame)
        assert skills_resp.status_code == 200
        assert [s["uri"] for s in decode_json(skills_resp.data)["result"]["skills"]] == ["skill://triage/SKILL.md"]

    bad_flask_app = Flask(__name__)

    @mcp_tool(name="broken_flask", ui_resource_uri="ui://missing/flask.html")
    def broken_flask() -> str:
        return "fail"

    bad_flask_app.view_functions["broken_flask"] = broken_flask
    with pytest.raises(ImproperConfigurationError, match="ui://missing/flask.html"):
        attach_flask_mcp(bad_flask_app, skills=skills_cfg)

    dj_registry, dj_static = attach_django_mcp([], skills=skills_cfg)
    assert decode_json(dj_static["/.well-known/mcp.json"].body)["skills"] == ["triage"]
    headers, frame = _skills_list_wire()
    dj_resp = dispatch_django_mcp(
        dj_registry,
        NativeRequest.from_parts(
            "POST",
            "/mcp",
            headers=list(headers.items()),
            body=encode_json_bytes(frame),
        ),
    )
    assert dj_resp.status == 200
    assert [s["uri"] for s in decode_json(bytes(dj_resp.body))["result"]["skills"]] == ["skill://triage/SKILL.md"]

    standalone_dj_reg = ToolRegistry()
    headers, frame = _skills_list_wire(2)
    direct_resp = dispatch_django_mcp(
        standalone_dj_reg,
        NativeRequest.from_parts(
            "POST",
            "/mcp",
            headers=list(headers.items()),
            body=encode_json_bytes(frame),
        ),
        skills=skills_cfg,
    )
    assert direct_resp.status == 200
    assert [s["uri"] for s in decode_json(bytes(direct_resp.body))["result"]["skills"]] == ["skill://triage/SKILL.md"]

    @mcp_tool(name="broken_django", ui_resource_uri="ui://missing/django.html")
    def broken_django() -> str:
        return "fail"

    with pytest.raises(ImproperConfigurationError, match="ui://missing/django.html"):
        attach_django_mcp([broken_django], skills=skills_cfg)

    bad_standalone_dj_reg = ToolRegistry()
    bad_standalone_dj_reg.register_tool(broken_django)
    with pytest.raises(ImproperConfigurationError, match="ui://missing/django.html"):
        dispatch_django_mcp(bad_standalone_dj_reg, b"{}", skills=skills_cfg)


async def _aclose(stream: Any) -> None:
    """Close an async SSE stream iterator."""
    await stream.aclose()


async def test_mcp_completions_capability_sync_async_pagination_and_unknown_ref() -> None:
    """Verify completions capability discovery, sync/async providers, 100-item truncation, and unknown refs."""
    registry = ToolRegistry()

    def _sync_prompt_complete(arg_name: str, arg_value: str) -> list[str]:
        assert arg_name == "language"
        return [item for item in ("python", "perl", "pascal") if item.startswith(arg_value)]

    async def _async_resource_complete(arg_name: str, arg_value: str) -> dict[str, Any]:
        assert arg_name == "path"
        return {"values": [f"{arg_value}/a.txt", f"{arg_value}/b.txt"], "total": 2, "hasMore": False}

    def _large_complete(arg_name: str, arg_value: str) -> list[str]:
        _ = (arg_name, arg_value)
        return [f"item-{idx}" for idx in range(150)]

    registry.register_completion("review_prompt", _sync_prompt_complete)
    registry.register_completion("file:///{path}", _async_resource_complete)
    registry.register_completion("large_prompt", _large_complete)

    core = MCPCore(registry=registry)

    discover_resp = await _post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 1, "method": "server/discover", "params": {}},
        headers={"MCP-Protocol-Version": "2026-07-28"},
    )
    assert decode_json(discover_resp.body)["result"]["capabilities"]["completions"] == {}

    sync_resp = await _post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "completion/complete",
            "params": {
                "ref": {"type": "ref/prompt", "name": "review_prompt"},
                "argument": {"name": "language", "value": "p"},
            },
        },
        headers={"MCP-Protocol-Version": "2026-07-28"},
    )
    sync_comp = decode_json(sync_resp.body)["result"]["completion"]
    assert sync_comp == {"values": ["python", "perl", "pascal"], "total": 3, "hasMore": False}

    async_resp = await _post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "completion/complete",
            "params": {
                "ref": {"type": "ref/resource", "uri": "file:///{path}"},
                "argument": {"name": "path", "value": "docs"},
            },
        },
        headers={"MCP-Protocol-Version": "2026-07-28"},
    )
    async_comp = decode_json(async_resp.body)["result"]["completion"]
    assert async_comp == {"values": ["docs/a.txt", "docs/b.txt"], "total": 2, "hasMore": False}

    large_resp = await _post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 4,
            "method": "completion/complete",
            "params": {
                "ref": {"type": "ref/prompt", "name": "large_prompt"},
                "argument": {"name": "item", "value": ""},
            },
        },
        headers={"MCP-Protocol-Version": "2026-07-28"},
    )
    large_comp = decode_json(large_resp.body)["result"]["completion"]
    assert len(large_comp["values"]) == 100
    assert large_comp["total"] == 150
    assert large_comp["hasMore"] is True

    missing_resp = await _post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 5,
            "method": "completion/complete",
            "params": {
                "ref": {"type": "ref/prompt", "name": "unknown_prompt"},
                "argument": {"name": "x", "value": "y"},
            },
        },
        headers={"MCP-Protocol-Version": "2026-07-28"},
    )
    assert decode_json(missing_resp.body)["error"]["code"] == INVALID_PARAMS


async def test_mcp_task_store_ttl_pruning_and_queue_service_dispatch_cancellation() -> None:
    """Verify MCPTaskStore injected-clock TTL pruning and QueueService task dispatch/cancellation."""
    now = [1000.0]
    qs = QueueService(QueueBackendSettings(kind="memory"))
    store = MCPTaskStore(queue_service=qs, _clock=lambda: now[0])

    short_task = await store.create(tool_name="ephemeral", owner_id="t1:u1", ttl_ms=500)
    long_task = await store.create(tool_name="durable", owner_id="t1:u1", ttl_ms=5000)

    now[0] = 1000.5
    assert await store.prune_expired() == 1
    with pytest.raises(TaskLookupError):
        await store.get(short_task.task_id, owner_id="t1:u1")
    remaining, _ = await store.list_for_owner("t1:u1")
    assert [t.task_id for t in remaining] == [long_task.task_id]

    core = MCPCore(MCPConfig(task_promoter=lambda *_: True), task_store=store)
    core.register_binding(TasksBinding(store, cancel_execution=core.cancel_task_execution).binding())
    stateless_headers = {"MCP-Protocol-Version": "2026-07-28"}
    declared_tasks: dict[str, Any] = {CLIENT_CAPABILITIES_META: {"extensions": {MCP_TASKS_EXTENSION: {}}}}
    executed: list[str] = []

    @tool(name="queued_job", description="Run via QueueService")
    async def queued_job(label: str) -> str:
        executed.append(label)
        return f"done:{label}"

    core.registry.register_tool(queued_job)
    ctx = AgentContext(identity=CallerIdentity(user_id="u1", tenant_id="t1"))

    async def queue_job(identifier: int, label: str) -> str:
        result = await _post_mcp(
            core,
            {
                "jsonrpc": "2.0",
                "id": identifier,
                "method": "tools/call",
                "params": {"name": "queued_job", "arguments": {"label": label}, "_meta": declared_tasks},
            },
            headers=stateless_headers,
            context=ctx,
        )
        created = decode_json(result.body)["result"]
        assert created["resultType"] == "task"
        return str(created["taskId"])

    task_id = await queue_job(10, "alpha")
    assert (await store.get(task_id, "t1:u1")).status == "working"
    assert executed == []

    await qs.drain_once()
    completed = await store.get(task_id, "t1:u1")
    assert completed.status == "completed"
    assert completed.result is not None
    assert completed.result["content"][0]["text"] == "done:alpha"
    assert executed == ["alpha"]

    cancelled_id = await queue_job(11, "beta")
    cancelled = await _post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tasks/cancel",
            "params": {"taskId": cancelled_id, "_meta": declared_tasks},
        },
        headers=stateless_headers,
        context=ctx,
    )
    assert decode_json(cancelled.body)["result"]["resultType"] == "complete"
    await qs.drain_once()
    assert (await store.get(cancelled_id, "t1:u1")).status == "cancelled"
    assert executed == ["alpha"]


@pytest.mark.parametrize("bad_url", ["ftp://example.com/cache", "not-a-url"])
async def test_mcp_config_rejects_invalid_cache_urls(bad_url: str) -> None:
    """Verify MCPConfig raises ValueError for unsupported cache URL schemes."""
    with pytest.raises(ValueError, match="Unsupported cache URL scheme"):
        MCPConfig(cache_url=bad_url)


@pytest.mark.parametrize("sql_url", ["sqlite:///local.db", "postgresql://user:pass@localhost/db"])
async def test_mcp_config_accepts_sql_cache_urls(sql_url: str) -> None:
    """Verify MCPConfig accepts SQL cache URL schemes supported by vertebra.cache."""
    cfg = MCPConfig(cache_url=sql_url)
    assert cfg.cache_url == sql_url


async def test_mcp_distributed_cache_stores_cross_worker_and_aclose() -> None:
    """Verify CacheMCPSessionStore, CacheMCPTaskStore, and CacheSseStreamBroker across two MCPCore workers."""
    shared_async = AsyncCacheStore("memory://")
    shared_sync = SyncCacheStore("memory://")

    worker1 = MCPCore(
        session_store=CacheMCPSessionStore(shared_async, default_ttl=600.0),
        task_store=CacheMCPTaskStore(shared_async),
        stream_broker=CacheSseStreamBroker(shared_sync),
    )
    worker2 = MCPCore(
        session_store=CacheMCPSessionStore(shared_async, default_ttl=600.0),
        task_store=CacheMCPTaskStore(shared_async),
        stream_broker=CacheSseStreamBroker(shared_sync),
    )

    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    bob = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="t2"))

    init_resp = await _post_mcp(
        worker1, {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}, context=alice
    )
    assert init_resp.status == 200
    sid = init_resp.headers["Mcp-Session-Id"]

    ping_w2 = await _post_mcp(
        worker2,
        {"jsonrpc": "2.0", "id": 2, "method": "ping", "params": {}},
        headers={"Mcp-Session-Id": sid, "MCP-Protocol-Version": "2025-11-25"},
        context=alice,
    )
    assert ping_w2.status == 200
    assert decode_json(ping_w2.body)["result"] == {}

    cross_tenant_ping = await _post_mcp(
        worker2,
        {"jsonrpc": "2.0", "id": 3, "method": "ping", "params": {}},
        headers={"Mcp-Session-Id": sid, "MCP-Protocol-Version": "2025-11-25"},
        context=bob,
    )
    assert cross_tenant_ping.status == 404

    task = await worker1.task_store.create("report", owner_id="t1:alice")
    await worker1.task_store.complete(task.task_id, {"content": [{"type": "text", "text": "ok"}], "isError": False})
    fetched_w2 = await worker2.task_store.get(task.task_id, "t1:alice")
    assert fetched_w2.status == "completed"
    regressed = await worker2.task_store.cancel(task.task_id, "t1:alice", reason="late cancel")
    assert regressed.status == "completed"
    with pytest.raises(TaskLookupError):
        await worker2.task_store.get(task.task_id, "t2:bob")

    worker1.stream_broker.publish(sid, SseFrame(id="evt-1", event="message", data='{"seq":1}'))
    worker1.stream_broker.publish(sid, SseFrame(id="evt-2", event="message", data='{"seq":2}'))

    sse_resp = await worker2.handle(
        MCPHttpRequest(
            method="GET",
            path="/mcp",
            context=alice,
            headers={
                "Accept": "text/event-stream",
                "Mcp-Session-Id": sid,
                "MCP-Protocol-Version": "2025-11-25",
                "Last-Event-ID": "evt-1",
            },
        )
    )
    assert sse_resp.status == 200
    assert sse_resp.stream is not None
    chunk = await anext(python_stream(sse_resp.stream))
    assert b"id: evt-2" in chunk
    assert b'{"seq":2}' in chunk
    await _aclose(sse_resp.stream)

    auto_core = MCPCore(config=MCPConfig(cache_url="memory://"))
    assert isinstance(auto_core.session_store, CacheMCPSessionStore)
    assert isinstance(auto_core.task_store, CacheMCPTaskStore)
    assert isinstance(auto_core.stream_broker, CacheSseStreamBroker)
    await auto_core.aclose()
    assert auto_core._owned_async_cache is None
    assert auto_core._owned_sync_cache is None

    await worker1.aclose()
    await worker2.aclose()
    await shared_async.aclose()
    shared_sync.close()


@pytest.mark.parametrize(
    ("store_prefix", "requested_prefix", "owns_store", "expected"),
    [
        pytest.param("app:mcp:task:", "app:mcp:task:", True, "", id="owned-store-returns-empty"),
        pytest.param("app:mcp:task:", "app:mcp:task:", False, "", id="matching-injected-prefix-returns-empty"),
        pytest.param("app:", "app:mcp:task:", False, "mcp:task:", id="partial-injected-prefix-strips-overlap"),
        pytest.param("vtb:cache:", "app:mcp:task:", False, "app:mcp:task:", id="unrelated-prefix-preserves-isolation"),
    ],
)
def test_resolve_relative_key_prefix_rules(
    store_prefix: str,
    requested_prefix: str,
    owns_store: bool,
    expected: str,
) -> None:
    """Verify resolve_relative_key_prefix avoids double prefixing while isolating unrelated shared stores."""
    store = SyncCacheStore("memory://", key_prefix=store_prefix)
    try:
        assert store.key_prefix == store_prefix
        assert resolve_relative_key_prefix(store, requested_prefix, owns_store=owns_store) == expected
    finally:
        store.close()


async def test_cache_wrappers_store_single_prefixed_keys_and_isolate_shared_stores() -> None:
    """Verify MCP/A2A/SSE/Flask/Django cache wrappers never double-prefix keys and preserve shared-store isolation."""
    task_store_owned = CacheMCPTaskStore(cache_url="memory://", key_prefix="app:mcp:task:")
    created_task = await task_store_owned.create("report", owner_id="alice")
    assert task_store_owned._store._state is not None
    owned_driver_keys = {task_store_owned._store._driver_key(k) for k in task_store_owned._store._state.entries}
    assert f"app:mcp:task:item:{created_task.task_id}" in owned_driver_keys
    assert not any("app:mcp:task:app:mcp:task:" in k for k in owned_driver_keys)
    await task_store_owned.aclose()

    matching_async = AsyncCacheStore("memory://", key_prefix="app:mcp:task:")
    task_store_injected = CacheMCPTaskStore(matching_async, key_prefix="app:mcp:task:")
    injected_task = await task_store_injected.create("report", owner_id="alice")
    assert matching_async._state is not None
    injected_driver_keys = {matching_async._driver_key(k) for k in matching_async._state.entries}
    assert f"app:mcp:task:item:{injected_task.task_id}" in injected_driver_keys
    assert not any("app:mcp:task:app:mcp:task:" in k for k in injected_driver_keys)
    await matching_async.aclose()

    parent_async = AsyncCacheStore("memory://", key_prefix="app:")
    task_store_partial = CacheMCPTaskStore(parent_async, key_prefix="app:mcp:task:")
    partial_task = await task_store_partial.create("report", owner_id="alice")
    assert parent_async._state is not None
    partial_driver_keys = {parent_async._driver_key(k) for k in parent_async._state.entries}
    assert f"app:mcp:task:item:{partial_task.task_id}" in partial_driver_keys
    await parent_async.aclose()

    session_store_owned = CacheMCPSessionStore(cache_url="memory://", key_prefix="app:mcp:session:")
    session = await session_store_owned.create(protocol_version="2025-11-25", owner_id="alice")
    assert session_store_owned._store._state is not None
    session_driver_keys = {session_store_owned._store._driver_key(k) for k in session_store_owned._store._state.entries}
    assert f"app:mcp:session:item:{session.session_id}" in session_driver_keys
    assert not any("app:mcp:session:app:mcp:session:" in k for k in session_driver_keys)
    await session_store_owned.aclose()

    a2a_store = CacheA2ATaskStore(cache_url="memory://", key_prefix="app:a2a:task:")
    sample_task = Task(
        task_id="a2a-t1",
        context_id="ctx-1",
        status=TaskStatus(state="submitted"),
    )
    a2a_store.save(sample_task, owner_id="alice")
    assert a2a_store._store._state is not None
    a2a_driver_keys = {a2a_store._store._driver_key(k) for k in a2a_store._store._state.entries}
    assert "app:a2a:task:item:a2a-t1" in a2a_driver_keys
    assert not any("app:a2a:task:app:a2a:task:" in k for k in a2a_driver_keys)
    a2a_store.close()

    push_dispatcher = PushNotificationDispatcher(
        cache_url="memory://",
        key_prefix="app:a2a:push:",
        allow_insecure_webhooks=True,
    )
    push_dispatcher.set_config(
        "a2a-t1",
        PushNotificationConfig(url="http://127.0.0.1:8080/hook"),
        owner_id="alice",
    )
    assert push_dispatcher._store is not None
    assert push_dispatcher._store._state is not None
    push_driver_keys = {push_dispatcher._store._driver_key(k) for k in push_dispatcher._store._state.entries}
    assert "app:a2a:push:item:a2a-t1" in push_driver_keys
    assert not any("app:a2a:push:app:a2a:push:" in k for k in push_driver_keys)
    push_dispatcher.close()

    sse_broker = CacheSseStreamBroker(cache_url="memory://", key_prefix="app:sse:")
    sse_broker.publish("s1", SseFrame(id="e1", event="message", data='{"ok":1}'))
    assert sse_broker._store._state is not None
    sse_driver_keys = {sse_broker._store._driver_key(k) for k in sse_broker._store._state.entries}
    assert sse_driver_keys
    assert all(k.startswith("app:sse:") for k in sse_driver_keys)
    assert not any("app:sse:app:sse:" in k for k in sse_driver_keys)
    sse_broker.close()

    flask_cache = FlaskCachingBackend.factory(
        Flask(__name__),
        {"CACHE_KEY_PREFIX": "app:flask:", "CACHE_DEFAULT_TIMEOUT": 60},
        [],
        {},
    )
    assert flask_cache.set("k1", {"v": 1}) is True
    assert flask_cache.get("k1") == {"v": 1}
    assert flask_cache._store._state is not None
    flask_driver_keys = {flask_cache._store._driver_key(k) for k in flask_cache._store._state.entries}
    assert "app:flask:k1" in flask_driver_keys
    assert not any("app:flask:app:flask:" in k for k in flask_driver_keys)
    flask_cache.clear()
    assert flask_cache.get("k1") is None

    django_cache = DjangoCacheBackend("memory://", {"KEY_PREFIX": "appdjango", "TIMEOUT": 60})
    django_cache.set("k1", {"v": 1})
    assert django_cache.get("k1") == {"v": 1}
    assert django_cache._sync_store._state is not None
    django_driver_keys = {django_cache._sync_store._driver_key(k) for k in django_cache._sync_store._state.entries}
    assert "appdjango:1:k1" in django_driver_keys
    assert not any("appdjangoappdjango" in k for k in django_driver_keys)
    django_cache.close()

    shared_generic = AsyncCacheStore("memory://")
    shared_tasks = CacheMCPTaskStore(shared_generic, key_prefix="app:mcp:task:")
    shared_sessions = CacheMCPSessionStore(shared_generic, key_prefix="app:mcp:session:")
    t_shared = await shared_tasks.create("ping", owner_id="alice")
    s_shared = await shared_sessions.create(protocol_version="2025-11-25", owner_id="alice")
    assert shared_generic._state is not None
    assert f"app:mcp:task:item:{t_shared.task_id}" in shared_generic._state.entries
    assert f"app:mcp:session:item:{s_shared.session_id}" in shared_generic._state.entries
    assert (await shared_tasks.get(t_shared.task_id, "alice")).task_id == t_shared.task_id
    assert (await shared_sessions.get(s_shared.session_id, "alice")) is not None
    await shared_generic.aclose()

    public_prefix_store = type("PublicPrefixStore", (), {"key_prefix": "svc:mcp:"})()
    assert resolve_relative_key_prefix(public_prefix_store, "svc:mcp:task:", owns_store=False) == "task:"
    assert resolve_relative_key_prefix(public_prefix_store, "svc:mcp:", owns_store=False) == ""
    assert resolve_relative_key_prefix(public_prefix_store, "other:task:", owns_store=False) == "other:task:"


def test_parse_skill_frontmatter_rejects_yaml_aliases() -> None:
    """YAML anchor aliases in SKILL.md frontmatter are rejected without expansion."""
    doc = "---\nbase: &a\n  - x\n  - y\nexpanded: [*a, *a]\n---\nBody text\n"
    meta, body = parse_skill_frontmatter(doc)
    assert meta == {}
    assert body == "Body text\n"


@pytest.mark.parametrize(
    "bad_uri",
    [
        "skill://demo/SKILL.md?query=1",
        "skill://demo/SKILL.md#frag",
        "skill://demo/bad\x00name.md",
        "skill://demo/bad\nname.md",
        "skill://demo/sub\\file.md",
    ],
)
async def test_skill_catalog_rejects_reserved_and_control_uri_chars(bad_uri: str) -> None:
    """SkillCatalog rejects control characters, query strings, fragments, and backslashes in URIs."""
    catalog = SkillCatalog([Skill.build("demo", "Demo skill", body="Hello")])
    assert catalog.get_skill(bad_uri) is None
    assert catalog.get_file_descriptor(bad_uri) is None
    with pytest.raises(SkillAccessError):
        catalog.read_directory(bad_uri)
    with pytest.raises(SkillAccessError):
        await catalog.read_file(bad_uri)


def test_filesystem_skill_source_ignores_symlinked_files_and_dirs(tmp_path: Path) -> None:
    """FilesystemSkillSource skips symlinked files and directories outside the skill root."""
    outside = tmp_path / "secret.txt"
    outside.write_text("top-secret", encoding="utf-8")
    root = tmp_path / "skills"
    skill_dir = root / "safe"
    skill_dir.mkdir(parents=True)
    (skill_dir / "SKILL.md").write_text("---\nname: safe\ndescription: ok\n---\nBody", encoding="utf-8")
    (skill_dir / "leak.txt").symlink_to(outside)

    skills = FilesystemSkillSource([root]).load_skills()
    assert len(skills) == 1
    assert "leak.txt" not in skills[0].files


@pytest.mark.parametrize("bad_uri", [None, 123, ["skill://demo/SKILL.md"]])
async def test_skills_binding_authorizers_fail_closed_on_non_string_uri(bad_uri: Any) -> None:
    """SkillsBinding resource authorization helpers return False for non-string URI values."""
    binding = SkillsBinding(SkillCatalog([Skill.build("demo", "Demo", body="Body")]))
    ctx = AgentContext()
    assert await binding.can_read_resource(bad_uri, ctx) is False
    assert await binding.can_read_slug_resource(bad_uri, ctx) is False


@pytest.mark.parametrize("bad_path", ["", "/abs.md", "../escape.md", "sub/../up.md", "a//b.md", "bad?q=1"])
def test_skill_file_from_content_rejects_invalid_path(bad_path: str) -> None:
    """SkillFile.from_content rejects empty, absolute, traversal, and malformed paths."""
    with pytest.raises(ValueError, match="path|Path|Invalid"):
        SkillFile.from_content(bad_path, "x")


async def test_skill_from_content_async_source_shadowing_duplicates_and_integrity(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Skill/SkillFile.from_content, FilesystemSkillSource async methods, duplicate/shadowing, and digest checks."""
    sf = SkillFile.from_content("docs/guide.md", "hello", skill_name="alpha")
    assert sf.path == "docs/guide.md"
    assert sf.size_bytes == 5
    assert sf.digest.startswith("sha256:")
    assert sf.content_bytes == b"hello"

    built_empty_body = Skill.build("minimal", "Minimal skill")
    assert built_empty_body.body == ""

    skill_md = "---\nname: alpha\ndescription: Alpha skill\ntags:\n  - ops\n---\nRunbook body"
    parsed = Skill.from_content(skill_md, files={"docs/guide.md": sf, "extra.txt": b"data"})
    assert parsed.name == "alpha"
    assert parsed.description == "Alpha skill"
    assert parsed.body == "Runbook body"
    assert parsed.tags == ("ops",)
    assert set(parsed.files.keys()) == {"SKILL.md", "docs/guide.md", "extra.txt"}

    with pytest.raises(ValueError, match="SKILL.md"):
        Skill.from_content(skill_md, files={"SKILL.md": "override"})
    with pytest.raises(ValueError, match="name"):
        Skill.from_content("---\ndescription: Missing name\n---\nBody")
    with pytest.raises(ValueError, match="description"):
        Skill.from_content("---\nname: no-desc\n---\nBody")

    fs_root = tmp_path / "fs_skills"
    fs_dir = fs_root / "fs-skill"
    fs_dir.mkdir(parents=True)
    (fs_dir / "SKILL.md").write_text("---\nname: fs-skill\ndescription: Disk skill\n---\nDisk body", encoding="utf-8")
    (fs_dir / "ref.txt").write_text("disk-ref", encoding="utf-8")
    fs_source = FilesystemSkillSource([fs_root])
    async_fs_skills = await fs_source.list_skills(None)
    assert [s.name for s in async_fs_skills] == ["fs-skill"]
    fetched_fs = await fs_source.get_skill(None, "fs-skill")
    assert fetched_fs is not None
    assert await fs_source.read_file(None, fetched_fs, fetched_fs.files["ref.txt"]) == b"disk-ref"

    class _DupAsyncSource:
        async def list_skills(self, context: AgentContext | None) -> list[Skill]:
            del context
            return [Skill.build("dup", "One"), Skill.build("dup", "Two")]

        async def get_skill(self, context: AgentContext | None, name: str) -> Skill | None:
            del context, name
            return None

        async def read_file(self, context: AgentContext | None, skill: Skill, file: SkillFile) -> bytes:
            del context, skill, file
            return b""

    dup_catalog = SkillCatalog(sources=[_DupAsyncSource()])
    with pytest.raises(ImproperConfigurationError, match="duplicate"):
        await dup_catalog.alist_skills(AgentContext())

    class _ShadowSource:
        def __init__(self, desc: str, payload: bytes, *, tamper: bool = False) -> None:
            self._desc = desc
            self._payload = payload
            self._tamper = tamper
            self._file = SkillFile(
                path="lazy.txt",
                digest=SkillFile.from_content("lazy.txt", payload).digest,
                size_bytes=len(payload),
                mime_type="text/plain",
                content_bytes=None,
            )
            self._skill = Skill(
                name="shared",
                description=desc,
                body="body",
                files={"lazy.txt": self._file},
            )

        async def list_skills(self, context: AgentContext | None) -> list[Skill]:
            del context
            return [self._skill]

        async def get_skill(self, context: AgentContext | None, name: str) -> Skill | None:
            del context
            return self._skill if name == "shared" else None

        async def read_file(self, context: AgentContext | None, skill: Skill, file: SkillFile) -> bytes:
            del context, skill, file
            return b"corrupted" if self._tamper else self._payload

    s1 = _ShadowSource("first", b"ok-bytes")
    s2 = _ShadowSource("second", b"other")
    shadow_catalog = SkillCatalog(sources=[s1, s2])
    with caplog.at_level("WARNING"):
        listed = await shadow_catalog.alist_skills(AgentContext())
    assert len(listed) == 1
    assert listed[0].description == "first"
    assert "shadowed" in caplog.text
    assert await shadow_catalog.aread_file(AgentContext(), "skill://shared/lazy.txt") == b"ok-bytes"

    tampered_catalog = SkillCatalog(sources=[_ShadowSource("bad", b"ok-bytes", tamper=True)])
    with pytest.raises(SkillIntegrityError):
        await tampered_catalog.aread_file(AgentContext(), "skill://shared/lazy.txt")

    notified: list[str] = []
    shadow_catalog.add_listener(notified.append)
    prev_gen = shadow_catalog.generation
    shadow_catalog.notify_list_changed()
    assert shadow_catalog.generation == prev_gen + 1
    assert notified == ["skills"]


async def test_hybrid_skill_catalog_loads_static_sources_alongside_manual_and_async_sources() -> None:
    """Hybrid SkillCatalog loads static SyncSkillSource entries when manual skills and AsyncSkillSource are combined."""
    manual_only = Skill.build("manual-only", "Manual skill", body="Manual body")
    manual_override = Skill.build("shared-name", "Manual override", body="Manual wins")
    static_only = Skill.build("static-only", "Static source skill", body="Static body", files={"note.txt": "static"})
    static_shadowed = Skill.build("shared-name", "Static shadowed", body="Static loses")
    async_only = Skill.build("async-only", "Async source skill", body="Async body", files={"dyn.txt": "dynamic"})
    async_shadowed = Skill.build("shared-name", "Async shadowed", body="Async loses")

    class _StaticSource:
        def load_skills(self) -> list[Skill]:
            return [static_only, static_shadowed]

    class _DynamicAsyncSource:
        async def list_skills(self, context: AgentContext | None) -> list[Skill]:
            del context
            return [async_only, async_shadowed]

        async def get_skill(self, context: AgentContext | None, name: str) -> Skill | None:
            del context
            if name == "async-only":
                return async_only
            if name == "shared-name":
                return async_shadowed
            return None

        async def read_file(self, context: AgentContext | None, skill: Skill, file: SkillFile) -> bytes:
            del context, skill
            return file.content_bytes or b""

    catalog = SkillCatalog(
        skills=[manual_only, manual_override],
        sources=[_StaticSource(), _DynamicAsyncSource()],
    )

    assert [s.name for s in catalog.list_skills()] == ["manual-only", "shared-name", "static-only"]
    static_loaded = catalog.get_skill("static-only")
    assert static_loaded is not None
    assert static_loaded.description == "Static source skill"
    shared_sync = catalog.get_skill("shared-name")
    assert shared_sync is not None
    assert shared_sync.description == "Manual override"

    ctx = AgentContext()
    async_listed = await catalog.alist_skills(ctx)
    assert [(s.name, s.description) for s in async_listed] == [
        ("async-only", "Async source skill"),
        ("manual-only", "Manual skill"),
        ("shared-name", "Manual override"),
        ("static-only", "Static source skill"),
    ]
    fetched_static = await catalog.aget_skill(ctx, "static-only")
    assert fetched_static is not None
    assert fetched_static.body == "Static body"
    fetched_shared = await catalog.aget_skill(ctx, "shared-name")
    assert fetched_shared is not None
    assert fetched_shared.description == "Manual override"
    fetched_async = await catalog.aget_skill(ctx, "async-only")
    assert fetched_async is not None
    assert fetched_async.body == "Async body"
    assert await catalog.aread_file(ctx, "skill://static-only/note.txt") == b"static"
    assert await catalog.aread_file(ctx, "skill://async-only/dyn.txt") == b"dynamic"


@pytest.mark.parametrize("bad_path", ["../secret.txt", "/abs/path.txt", "sub/../escape.txt", "a//b.txt"])
def test_skill_build_rejects_invalid_relative_paths(bad_path: str) -> None:
    """Skill.build rejects traversal, absolute, and empty-segment relative file paths."""
    with pytest.raises(ValueError, match="Path traversal|Invalid skill file relative path"):
        Skill.build("safe-skill", "desc", files={bad_path: b"nope"})


async def test_skill_build_validates_relative_paths_and_filesystem_skips_dot_dirs(tmp_path: Path) -> None:
    """FilesystemSkillSource skips dot-directories/dot-files and rejects reads escaping its root."""
    mismatched = SkillFile.from_content("actual.txt", b"data")
    with pytest.raises(ValueError, match="does not match mapping key"):
        Skill.build("safe-skill", "desc", files={"other.txt": mismatched})

    skills_root = tmp_path / "skills"
    skill_dir = skills_root / "repo-skill"
    skill_dir.mkdir(parents=True)
    (skill_dir / "SKILL.md").write_text("---\nname: repo-skill\ndescription: Clean skill\n---\n\n# Body\n")
    (skill_dir / "notes.txt").write_text("visible")
    (skill_dir / ".env").write_text("SECRET=1")
    git_dir = skill_dir / ".git"
    git_dir.mkdir()
    (git_dir / "config").write_text("[core]\n")
    hidden_sub = skill_dir / ".hidden" / "nested"
    hidden_sub.mkdir(parents=True)
    (hidden_sub / "secret.txt").write_text("hidden")
    outside = tmp_path / "outside.txt"
    outside.write_text("nope")

    source = FilesystemSkillSource([skills_root])
    loaded = source.load_skills()
    assert len(loaded) == 1
    skill = loaded[0]
    assert set(skill.files.keys()) == {"SKILL.md", "notes.txt"}
    assert all(not d.startswith(".") for d in skill.directories)

    outside_file = SkillFile(path="outside.txt", digest="sha256:00", size_bytes=4, real_path=str(outside))
    dotdot_file = SkillFile(
        path="notes.txt",
        digest="sha256:00",
        size_bytes=4,
        real_path=str(skill_dir / ".." / ".." / "outside.txt"),
    )
    with pytest.raises(SkillAccessError, match="escapes configured root"):
        await source.read_file(None, skill, outside_file)
    with pytest.raises(SkillAccessError, match="escapes configured root"):
        await source.read_file(None, skill, dotdot_file)

    catalog = SkillCatalog()

    def _worker(idx: int) -> None:
        for step in range(20):
            s = Skill.build(f"s-{idx}-{step}", "desc", body="b")
            catalog.register_skill(s)
            _ = catalog.list_skills()
            _ = catalog.get_skill(s.name)
            catalog.unregister_skill(s.name)

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(_worker, i) for i in range(4)]
        for fut in futures:
            fut.result()
    assert catalog.list_skills() == []


async def test_static_filesystem_skill_reads_route_through_rooted_file_and_reject_symlink_root(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Static FilesystemSkillSource reads route through _read_rooted_file and fail when base root becomes a symlink."""
    skills_root = tmp_path / "skills"
    skill_dir = skills_root / "rooted-skill"
    skill_dir.mkdir(parents=True)
    (skill_dir / "SKILL.md").write_text("---\nname: rooted-skill\ndescription: Rooted\n---\n\n# Body\n")
    (skill_dir / "notes.txt").write_text("hello-rooted")

    source = FilesystemSkillSource([skills_root])
    catalog = SkillCatalog(sources=(source,))
    calls: list[str] = []
    orig_read_rooted = source._read_rooted_file

    def _spy_read_rooted(real_path: str, size_bytes: int) -> bytes:
        calls.append(real_path)
        return orig_read_rooted(real_path, size_bytes)

    monkeypatch.setattr(source, "_read_rooted_file", _spy_read_rooted)
    uri = "skill://rooted-skill/notes.txt"
    skill = catalog.get_skill("rooted-skill")
    assert skill is not None
    descriptor = skill.files["notes.txt"]

    assert await catalog.read_file(uri) == b"hello-rooted"
    assert await catalog.read_descriptor(uri, descriptor) == b"hello-rooted"
    assert await catalog.aread_descriptor(None, uri, skill, descriptor, source=None) == b"hello-rooted"
    assert len(calls) == 3

    assert catalog.refresh() is False
    refreshed = catalog.get_skill("rooted-skill")
    assert refreshed is not None
    refreshed_desc = refreshed.files["notes.txt"]
    assert await catalog.read_file(uri) == b"hello-rooted"
    assert await catalog.read_descriptor(uri, refreshed_desc) == b"hello-rooted"
    assert await catalog.aread_descriptor(None, uri, refreshed, refreshed_desc, source=None) == b"hello-rooted"
    assert len(calls) == 6

    moved_root = tmp_path / "moved_skills"
    skills_root.rename(moved_root)
    skills_root.symlink_to(moved_root, target_is_directory=True)

    with pytest.raises(SkillAccessError, match="escapes configured root"):
        await catalog.read_file(uri)
    with pytest.raises(SkillAccessError, match="escapes configured root"):
        await catalog.read_descriptor(uri, refreshed_desc)
    with pytest.raises(SkillAccessError, match="escapes configured root"):
        await catalog.aread_descriptor(None, uri, refreshed, refreshed_desc, source=None)


class _StaticSkillSource:
    def __init__(self, skills: list[Skill]) -> None:
        self._skills = skills

    def load_skills(self) -> list[Skill]:
        return list(self._skills)


class _AsyncOnlySkillSource:
    def __init__(self, skills: list[Skill]) -> None:
        self._skills = skills

    async def list_skills(self, context: AgentContext | None) -> list[Skill]:
        del context
        return list(self._skills)

    async def get_skill(self, context: AgentContext | None, name: str) -> Skill | None:
        del context
        for skill in self._skills:
            if skill.name == name:
                return skill
        return None

    async def read_file(self, context: AgentContext | None, skill: Skill, file: SkillFile) -> bytes:
        del context, skill
        return file.content_bytes or b""


def _write_disk_skill(
    root: Path,
    dir_name: str,
    *,
    name: str | None = None,
    description: str = "Valid skill description",
    body: str = "Instructions.",
    extra_files: dict[str, bytes | str] | None = None,
) -> Path:
    skill_dir = root / dir_name
    skill_dir.mkdir(parents=True, exist_ok=True)
    fm_name = dir_name if name is None else name
    (skill_dir / "SKILL.md").write_text(
        f"---\nname: {fm_name}\ndescription: {description}\n---\n\n{body}\n",
        encoding="utf-8",
    )
    for rel_path, content in (extra_files or {}).items():
        file_path = skill_dir / rel_path
        file_path.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(content, bytes):
            file_path.write_bytes(content)
        else:
            file_path.write_text(content, encoding="utf-8")
    return skill_dir


def _build_valid_skill(
    name: str = "valid-skill",
    *,
    description: str = "Valid skill description",
    body: str = "Instructions.",
    extra_files: dict[str, bytes | str | SkillFile] | None = None,
    resource_path: str | None = None,
    manifest_complete: bool = True,
) -> Skill:
    skill_md = f"---\nname: {name}\ndescription: {description}\n---\n\n{body}\n"
    built_files: dict[str, SkillFile] = {
        "SKILL.md": SkillFile.from_content("SKILL.md", skill_md),
    }
    for rel_path, item in (extra_files or {}).items():
        built_files[rel_path] = item if isinstance(item, SkillFile) else SkillFile.from_content(rel_path, item)
    return Skill(
        name=name,
        description=description,
        body=body,
        files=built_files,
        frontmatter={"name": name, "description": description},
        resource_path=resource_path or name,
        manifest_complete=manifest_complete,
    )


@pytest.mark.parametrize("bad_entry", ["", "   ", "\t\n"])
def test_exclude_skills_rejects_blank_entries(tmp_path: Path, bad_entry: str) -> None:
    """MCPSkillsConfig, FilesystemSkillSource, and export_skill_zips reject blank exclude_skills entries."""
    with pytest.raises(ValueError, match="non-empty strings"):
        MCPSkillsConfig(exclude_skills=(bad_entry,))
    with pytest.raises(ValueError, match="non-empty strings"):
        FilesystemSkillSource([tmp_path], exclude_skills=(bad_entry,))
    with pytest.raises(ValueError, match="non-empty strings"):
        export_skill_zips(tmp_path, tmp_path / "out", exclude_skills=(bad_entry,))


def test_exclude_skills_rejects_bare_string(tmp_path: Path) -> None:
    """Passing a bare string instead of a sequence fails loudly."""
    with pytest.raises(TypeError, match="sequence of skill names"):
        FilesystemSkillSource([tmp_path], exclude_skills="alpha")
    with pytest.raises(TypeError, match="sequence of skill names"):
        MCPSkillsConfig(exclude_skills=cast("Any", "alpha"))


async def test_exclude_skills_filters_filesystem_and_custom_sources_uniformly(tmp_path: Path) -> None:
    """Exclusions apply by both directory name and frontmatter name across filesystem, sync, and async sources."""
    skills_root = tmp_path / "skills"
    _write_disk_skill(skills_root, "keep-dir", name="keep-fs")
    _write_disk_skill(skills_root, "skip-by-dir", name="renamed-fs")
    _write_disk_skill(skills_root, "other-dir", name="skip-by-fm")

    sync_source = _StaticSkillSource(
        [
            _build_valid_skill("keep-sync", resource_path="group/keep-sync"),
            _build_valid_skill("skip-sync-fm", resource_path="group/other-sync"),
            _build_valid_skill("renamed-sync", resource_path="group/skip-sync-dir"),
        ]
    )
    async_source = _AsyncOnlySkillSource(
        [
            _build_valid_skill("keep-async", resource_path="team/keep-async"),
            _build_valid_skill("skip-async-fm", resource_path="team/other-async"),
            _build_valid_skill("renamed-async", resource_path="team/skip-async-dir"),
        ]
    )

    config = MCPSkillsConfig(
        paths=(skills_root,),
        sources=(sync_source, async_source),
        exclude_skills=(
            "  skip-by-dir  ",
            "skip-by-fm",
            "skip-sync-fm",
            "skip-sync-dir",
            "skip-async-fm",
            "skip-async-dir",
        ),
    )
    assert config.exclude_skills == (
        "skip-by-dir",
        "skip-by-fm",
        "skip-sync-fm",
        "skip-sync-dir",
        "skip-async-fm",
        "skip-async-dir",
    )

    fs_source = FilesystemSkillSource([skills_root], exclude_skills=("skip-by-dir", "skip-by-fm"))
    assert [s.name for s in fs_source.load_skills()] == ["keep-fs"]

    catalog = SkillCatalog.from_config(config)
    assert [s.name for s in catalog.list_skills()] == ["keep-fs", "keep-sync"]
    assert [s.name for s in await catalog.alist_skills()] == ["keep-async", "keep-fs", "keep-sync"]
    assert await catalog.aget_skill(None, "skip-async-fm") is None
    assert await catalog.aget_skill(None, "renamed-async") is None
    assert await catalog.aget_skill(None, "keep-async") is not None
    catalog.refresh()
    assert [s.name for s in catalog.list_skills()] == ["keep-fs", "keep-sync"]


def test_export_skill_zips_reproducible_overwrite_and_exclude(tmp_path: Path) -> None:
    """export_skill_zips creates deterministic ZIPs, honors exclusions, and enforces force overwrite."""
    skills_root = tmp_path / "skills"
    _write_disk_skill(
        skills_root,
        "alpha-skill",
        description="Alpha helper",
        extra_files={"notes/guide.txt": "alpha guide", "refs/data.json": '{"ok": true}'},
    )
    _write_disk_skill(skills_root, "skip-dir", name="skip-dir-fm")
    _write_disk_skill(skills_root, "other-dir", name="skip-fm")
    _write_disk_skill(skills_root, "beta-skill", description="Beta helper")

    out_one = tmp_path / "out_one"
    out_two = tmp_path / "out_two"

    first = export_skill_zips(
        skills_root,
        out_one,
        exclude_skills=("skip-dir", "skip-fm"),
    )
    assert isinstance(first, SkillZipExportResult)
    assert first.output_dir == out_one
    assert first.excluded == ("skip-dir", "skip-fm")
    assert [entry.name for entry in first.skills] == ["alpha-skill", "beta-skill"]

    alpha_entry = first.skills[0]
    assert isinstance(alpha_entry, SkillZipExportEntry)
    assert alpha_entry.path == out_one / "alpha-skill.zip"
    assert alpha_entry.file_count == 3
    raw_zip = alpha_entry.path.read_bytes()
    assert alpha_entry.archive_bytes == len(raw_zip)
    assert alpha_entry.sha256 == hashlib.sha256(raw_zip).hexdigest()

    with zipfile.ZipFile(alpha_entry.path, "r") as zf:
        assert zf.namelist() == ["SKILL.md", "notes/guide.txt", "refs/data.json"]
        assert zf.read("notes/guide.txt") == b"alpha guide"
        for info in zf.infolist():
            assert info.date_time == (1980, 1, 1, 0, 0, 0)
            assert info.external_attr == 0o644 << 16

    serialized = first.to_dict()
    assert serialized["output_dir"] == str(out_one)
    assert serialized["excluded"] == ["skip-dir", "skip-fm"]
    assert serialized["skills"][0]["path"] == str(out_one / "alpha-skill.zip")

    second = export_skill_zips(
        str(skills_root),
        out_two,
        exclude_skills=("skip-dir", "skip-fm"),
    )
    assert [entry.sha256 for entry in second.skills] == [entry.sha256 for entry in first.skills]

    with pytest.raises(FileExistsError, match="already exists"):
        export_skill_zips(skills_root, out_one, exclude_skills=("skip-dir", "skip-fm"))

    overwritten = export_skill_zips(
        skills_root,
        out_one,
        exclude_skills=("skip-dir", "skip-fm"),
        force=True,
    )
    assert [entry.sha256 for entry in overwritten.skills] == [entry.sha256 for entry in first.skills]


def test_export_skill_zips_source_types_and_output_file_error(tmp_path: Path) -> None:
    """export_skill_zips supports SkillCatalog and SyncSkillSource and rejects AsyncSkillSource or file output."""
    skill = _build_valid_skill("alpha", extra_files={"extra.txt": "payload"})
    catalog = SkillCatalog(skills=(skill,))
    sync_source = _StaticSkillSource([skill])
    async_source = _AsyncOnlySkillSource([skill])

    cat_result = export_skill_zips(catalog, tmp_path / "cat_out")
    sync_result = export_skill_zips(sync_source, tmp_path / "sync_out")
    assert cat_result.skills[0].sha256 == sync_result.skills[0].sha256

    with pytest.raises(TypeError, match="AsyncSkillSource"):
        export_skill_zips(async_source, tmp_path / "async_out")

    output_file = tmp_path / "not_a_dir.zip"
    output_file.write_bytes(b"existing")
    with pytest.raises(ValueError, match="not a directory"):
        export_skill_zips(sync_source, output_file)

    dangling_output = tmp_path / "dangling_out"
    dangling_output.symlink_to(tmp_path / "missing_dir")
    with pytest.raises(ValueError, match="not a directory"):
        export_skill_zips(sync_source, dangling_output)


@pytest.mark.parametrize(
    "bad_name",
    [
        "Uppercase",
        "has_underscore",
        "-leading-hyphen",
        "trailing-hyphen-",
        "a" * (SKILL_EXPORT_MAX_NAME_LEN + 1),
        "",
    ],
)
def test_export_skill_zips_rejects_invalid_names_all_or_nothing(tmp_path: Path, bad_name: str) -> None:
    """Invalid skill names abort before writing any archive."""
    out_dir = tmp_path / "out"
    source = _StaticSkillSource([_build_valid_skill("aaa-valid"), _build_valid_skill(bad_name)])
    with pytest.raises(ValueError, match="Invalid skill name"):
        export_skill_zips(source, out_dir)
    assert not list(out_dir.glob("*.zip")) if out_dir.exists() else True


@pytest.mark.parametrize(
    "bad_description",
    [
        "",
        "   ",
        "d" * (SKILL_EXPORT_MAX_DESCRIPTION_LEN + 1),
    ],
)
def test_export_skill_zips_rejects_invalid_descriptions_all_or_nothing(tmp_path: Path, bad_description: str) -> None:
    """Empty or over-limit descriptions abort before writing any archive."""
    out_dir = tmp_path / "out"
    source = _StaticSkillSource(
        [_build_valid_skill("aaa-valid"), _build_valid_skill("bad-desc", description=bad_description)]
    )
    with pytest.raises(ValueError, match="description"):
        export_skill_zips(source, out_dir)
    assert not out_dir.exists()


@pytest.mark.parametrize(
    "case",
    [
        "skill_md_too_long",
        "too_many_files",
        "archive_too_large",
        "missing_skill_md",
        "invalid_utf8_skill_md",
        "incomplete_manifest",
        "duplicate_name",
    ],
)
def test_export_skill_zips_rejects_bundle_bounds_all_or_nothing(tmp_path: Path, case: str) -> None:
    """Bundle size, file count, encoding, manifest, and uniqueness failures write zero archives."""
    out_dir = tmp_path / "out"
    valid = _build_valid_skill("aaa-valid")
    if case == "skill_md_too_long":
        bad = _build_valid_skill("bad-md", body="x" * (SKILL_EXPORT_MAX_SKILL_MD_CHARS + 1))
        skills = [valid, bad]
        pattern = str(SKILL_EXPORT_MAX_SKILL_MD_CHARS)
    elif case == "too_many_files":
        extras: dict[str, bytes | str | SkillFile] = {f"f{i}.txt": "ok" for i in range(SKILL_EXPORT_MAX_FILES)}
        bad = _build_valid_skill("bad-files", extra_files=extras)
        skills = [valid, bad]
        pattern = f"1 to {SKILL_EXPORT_MAX_FILES}"
    elif case == "archive_too_large":
        blob = random.Random(0).randbytes(SKILL_EXPORT_MAX_ARCHIVE_BYTES + 65_536)
        bad = _build_valid_skill("bad-size", extra_files={"blob.bin": blob})
        skills = [valid, bad]
        pattern = str(SKILL_EXPORT_MAX_ARCHIVE_BYTES)
    elif case == "missing_skill_md":
        bad = Skill.build("missing-md", "desc", files={"notes.txt": "hi"})
        skills = [valid, bad]
        pattern = "missing required SKILL.md"
    elif case == "invalid_utf8_skill_md":
        bad = Skill(
            name="bad-utf8",
            description="desc",
            body="",
            files={"SKILL.md": SkillFile.from_content("SKILL.md", b"\xff\xfe\x00")},
        )
        skills = [valid, bad]
        pattern = "not valid UTF-8"
    elif case == "incomplete_manifest":
        bad = _build_valid_skill("incomplete", manifest_complete=False)
        skills = [valid, bad]
        pattern = "incomplete manifest"
    else:
        skills = [valid, _build_valid_skill("aaa-valid", resource_path="alt/aaa-valid")]
        pattern = "Duplicate skill name"

    with pytest.raises(ValueError, match=pattern):
        export_skill_zips(_StaticSkillSource(skills), out_dir)
    assert not out_dir.exists()


@pytest.mark.parametrize(
    "bad_rel_path",
    [
        "../escape.txt",
        "/abs/escape.txt",
        "dir\\escape.txt",
        "dir/../escape.txt",
    ],
)
def test_export_skill_zips_rejects_traversal_paths_all_or_nothing(tmp_path: Path, bad_rel_path: str) -> None:
    """Path traversal and non-POSIX relative entries abort before writing any archive."""
    out_dir = tmp_path / "out"
    digest = f"sha256:{hashlib.sha256(b'x').hexdigest()}"
    bad_file = SkillFile(path=bad_rel_path, digest=digest, size_bytes=1, content_bytes=b"x")
    bad_skill = Skill(
        name="bad-path",
        description="desc",
        body="",
        files={
            "SKILL.md": SkillFile.from_content("SKILL.md", "---\nname: bad-path\ndescription: desc\n---\n"),
            bad_rel_path: bad_file,
        },
    )
    with pytest.raises(ValueError):
        export_skill_zips(_StaticSkillSource([_build_valid_skill("aaa-valid"), bad_skill]), out_dir)
    assert not out_dir.exists()


@pytest.mark.parametrize(
    "symlink_kind",
    ["source_root", "skill_dir", "skill_md", "companion_file", "nested_companion", "real_path"],
)
def test_export_skill_zips_rejects_symlinks_all_or_nothing(tmp_path: Path, symlink_kind: str) -> None:
    """Symlinked roots, directories, files, and real_path descriptors abort before writing any archive."""
    skills_root = tmp_path / "skills"
    out_dir = tmp_path / "out"
    outside = tmp_path / "outside"
    outside.mkdir()
    outside_file = outside / "secret.txt"
    outside_file.write_text("secret", encoding="utf-8")

    _write_disk_skill(skills_root, "aaa-valid")

    if symlink_kind == "source_root":
        link_root = tmp_path / "skills-link"
        link_root.symlink_to(skills_root, target_is_directory=True)
        with pytest.raises(ValueError, match="Symlink"):
            export_skill_zips(link_root, out_dir)
    elif symlink_kind == "skill_dir":
        target_dir = outside / "linked-skill"
        _write_disk_skill(outside, "linked-skill")
        (skills_root / "linked-skill").symlink_to(target_dir, target_is_directory=True)
        with pytest.raises(ValueError, match="Symlink"):
            export_skill_zips(skills_root, out_dir)
    elif symlink_kind == "skill_md":
        bad_dir = skills_root / "bad-md-link"
        bad_dir.mkdir()
        (bad_dir / "SKILL.md").symlink_to(outside_file)
        with pytest.raises(ValueError, match="Symlink"):
            export_skill_zips(skills_root, out_dir)
    elif symlink_kind == "companion_file":
        bad_dir = _write_disk_skill(skills_root, "bad-comp-link")
        (bad_dir / "notes.txt").symlink_to(outside_file)
        with pytest.raises(ValueError, match="Symlink"):
            export_skill_zips(skills_root, out_dir)
    elif symlink_kind == "nested_companion":
        bad_dir = _write_disk_skill(skills_root, "bad-nested-link")
        nested = bad_dir / "refs"
        nested.mkdir()
        (nested / "secret.txt").symlink_to(outside_file)
        with pytest.raises(ValueError, match="Symlink"):
            export_skill_zips(skills_root, out_dir)
    else:
        link_file = tmp_path / "linked.txt"
        link_file.symlink_to(outside_file)
        digest = f"sha256:{hashlib.sha256(b'secret').hexdigest()}"
        bad_skill = Skill(
            name="bad-real-path",
            description="desc",
            body="",
            files={
                "SKILL.md": SkillFile.from_content("SKILL.md", "---\nname: bad-real-path\ndescription: desc\n---\n"),
                "linked.txt": SkillFile(path="linked.txt", digest=digest, size_bytes=6, real_path=str(link_file)),
            },
        )
        with pytest.raises(ValueError, match="Symlink"):
            export_skill_zips(_StaticSkillSource([_build_valid_skill("aaa-valid"), bad_skill]), out_dir)

    assert not out_dir.exists()


def test_export_skill_zips_detects_digest_mismatch_on_disk(tmp_path: Path) -> None:
    """Modified on-disk skill files fail export digest verification before writing archives."""
    skills_root = tmp_path / "skills"
    skill_dir = _write_disk_skill(skills_root, "tampered", extra_files={"notes.txt": "original"})
    source = FilesystemSkillSource([skills_root])
    catalog = SkillCatalog(sources=(source,))
    (skill_dir / "notes.txt").write_text("tampered!", encoding="utf-8")

    out_dir = tmp_path / "out"
    with pytest.raises(ValueError, match="Digest mismatch"):
        export_skill_zips(catalog, out_dir)
    assert not out_dir.exists()


@pytest.mark.parametrize("with_symlinks", [False, True], ids=["plain", "with-symlinks"])
def test_skill_walkers_prune_excluded_categories_and_nested_skills_uniformly(
    tmp_path: Path,
    with_symlinks: bool,
) -> None:
    """FilesystemSkillSource and export_skill_zips visit the same directories and skip excluded subtrees."""
    skills_root = tmp_path / "skills"
    outside = tmp_path / "outside.txt"
    outside.write_text("secret", encoding="utf-8")

    _write_disk_skill(skills_root / "keep-cat", "keep-skill")
    outer_dir = _write_disk_skill(skills_root / "keep-cat", "outer-skill")
    _write_disk_skill(outer_dir / "examples", "inner-skill")
    nested_excluded = _write_disk_skill(skills_root / "skip-cat", "nested-skill")
    skip_dir = _write_disk_skill(skills_root / "keep-cat", "skip-dir")
    skip_fm_dir = _write_disk_skill(skills_root / "keep-cat", "skip-fm-dir", name="skip-fm")
    _write_disk_skill(skip_fm_dir / "nested", "deep-skill")

    if with_symlinks:
        (nested_excluded / "secret.txt").symlink_to(outside)
        (skip_dir / "secret.txt").symlink_to(outside)
        (skip_fm_dir / "nested" / "secret.txt").symlink_to(outside)

    excludes = ("skip-cat", "skip-dir", "skip-fm")
    fs_source = FilesystemSkillSource([skills_root], exclude_skills=excludes)
    loaded_names = sorted(skill.name for skill in fs_source.load_skills())
    assert loaded_names == ["inner-skill", "keep-skill", "outer-skill"]

    out_dir = tmp_path / "out"
    result = export_skill_zips(skills_root, out_dir, exclude_skills=excludes)
    assert [entry.name for entry in result.skills] == ["inner-skill", "keep-skill", "outer-skill"]
    assert result.excluded == ("skip-cat", "skip-dir", "skip-fm")


def test_export_skill_zips_rejects_oversized_undigested_on_disk_file(tmp_path: Path) -> None:
    """export_skill_zips rejects an undigested on-disk SkillFile exceeding read_limit instead of truncating."""
    big_path = tmp_path / "big.txt"
    big_path.write_bytes(b"a" * (_EXPORT_SOURCE_MAX_SKILL_MD_BYTES + 1))
    undigested = SkillFile(
        path="big.txt",
        digest="",
        size_bytes=0,
        mime_type="text/plain",
        real_path=str(big_path),
    )
    skill = _build_valid_skill("oversized-undigested", extra_files={"big.txt": undigested})
    out_dir = tmp_path / "out"
    with pytest.raises(ValueError, match="exceeds maximum readable size"):
        export_skill_zips(_StaticSkillSource([skill]), out_dir)
    assert not out_dir.exists()
