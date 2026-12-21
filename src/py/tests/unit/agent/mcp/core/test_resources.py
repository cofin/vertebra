"""Unit tests for MCPCore resources, templates, prompts, and argument completion."""

from typing import Any, cast

import pytest

from tests._support.http import forbid_signature_calls, post_mcp, rpc_payload
from tests.unit.agent._sse import python_stream
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
)
from vertebra.agent.mcp import (
    MCPConfig,
    MCPCore,
    MCPHttpRequest,
    PromptArgument,
    PromptEntry,
    PromptMessage,
    ResourceEntry,
    ResourceTemplateEntry,
    Skill,
    SkillCatalog,
    TextContent,
)
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION
from vertebra.agent.mcp.protocol import MCP_HTTP_ACCEPT, stateless_request_meta
from vertebra.utils.serializers import decode_json, encode_json_bytes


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
    list_res = (await rpc_payload(service, "resources/list", context=ctx))["result"]
    assert len(list_res["resources"]) == 1
    assert list_res["resources"][0]["uri"] == "file:///config.json"

    read_res = (await rpc_payload(service, "resources/read", {"uri": "file:///config.json"}, context=ctx))["result"]
    assert read_res["contents"][0]["text"] == '{"mode": "test"}'

    tmpl_list = (await rpc_payload(service, "resources/templates/list", context=ctx))["result"]
    assert len(tmpl_list["resourceTemplates"]) == 1

    tmpl_read = (await rpc_payload(service, "resources/read", {"uri": "file:///logs/2026-10-22"}, context=ctx))[
        "result"
    ]
    assert tmpl_read["contents"][0]["text"] == "Logs for 2026-10-22"
    assert tmpl_read["_meta"]["resultType"] == "resources/read"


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
    p_list = (await rpc_payload(service, "prompts/list", context=ctx))["result"]
    assert len(p_list["prompts"]) == 1
    assert p_list["prompts"][0]["name"] == "sql_review"

    p_get = (
        await rpc_payload(
            service, "prompts/get", {"name": "sql_review", "arguments": {"query": "SELECT 1"}}, context=ctx
        )
    )["result"]
    assert len(p_get["messages"]) == 1
    assert "SELECT 1" in p_get["messages"][0]["content"]["text"]


async def test_prompt_map_is_built_once_per_catalog_generation(monkeypatch: pytest.MonkeyPatch) -> None:
    """prompts/get and prompts/list reuse one prompt map until a catalog changes."""
    catalog = SkillCatalog((Skill.build("helper", "Helps", body="Skill body"),), expose_as_prompts=True)
    core = MCPCore(skill_catalog=catalog)
    session = await post_mcp(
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
    first = decode_json((await post_mcp(core, frame, headers=headers)).body)["result"]
    assert list_builds == 1
    second = decode_json((await post_mcp(core, frame, headers=headers)).body)["result"]
    assert first["messages"] == second["messages"]
    assert first["messages"][0]["content"]["text"] == "Skill body"
    listed = (await rpc_payload(core, "prompts/list"))["result"]
    assert [entry["name"] for entry in listed["prompts"]] == ["helper"]
    assert list_builds == 1
    catalog.register_skill(Skill.build("other", "Other", body="Other body"))
    listed_after = (await rpc_payload(core, "prompts/list"))["result"]
    assert [entry["name"] for entry in listed_after["prompts"]] == ["helper", "other"]
    assert list_builds == 2
    other = decode_json(
        (
            await post_mcp(
                core,
                {"jsonrpc": "2.0", "id": 3, "method": "prompts/get", "params": {"name": "other"}},
                headers=headers,
            )
        ).body
    )["result"]
    assert other["messages"][0]["content"]["text"] == "Other body"
    assert list_builds == 2


def _complete_by_name(argument: str, value: str) -> list[str]:
    return [f"{argument}:{value}"]


def _complete_with_context(argument: str, value: str, context: Any) -> list[str]:
    return [f"ctx:{context is not None}"]


def _complete_with_ref(ref: str, argument: str, value: str) -> list[str]:
    return [f"{ref}:{argument}:{value}"]


def _complete_value(value: str) -> list[str]:
    return [value]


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
    forbid_signature_calls(monkeypatch)
    response = await post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "completion/complete",
            "params": {"ref": {"type": "ref/prompt", "name": "review"}, "argument": {"name": "lang", "value": "p"}},
        },
    )
    assert decode_json(response.body)["result"]["completion"]["values"] == expected


async def test_mcp_prompts_get_sanitizes_unexpected_exceptions() -> None:
    """Unexpected prompt getter exceptions are logged and surfaced as a generic error message."""
    core = MCPCore()

    def broken_prompt() -> list[PromptMessage]:
        raise RuntimeError("secret-db-password-leak")

    core.registry.register_prompt(PromptEntry(name="broken", description="Broken", getter=broken_prompt))
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={
                "MCP-Protocol-Version": "2026-07-28",
                "Mcp-Method": "prompts/get",
                "Mcp-Name": "broken",
                "Accept": MCP_HTTP_ACCEPT,
            },
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "prompts/get",
                    "params": {"name": "broken", "arguments": {}, "_meta": stateless_request_meta()},
                }
            ),
        )
    )
    assert b"Prompt rendering failed" in resp.body
    assert b"secret-db-password-leak" not in resp.body
    await core.aclose()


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
    init = await post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}},
        headers={"MCP-Protocol-Version": "2025-11-25"},
    )
    forbid_signature_calls(monkeypatch)
    response = await post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 2, "method": "resources/subscribe", "params": {"uri": "doc://a"}},
        headers={"Mcp-Session-Id": init.headers["Mcp-Session-Id"], "MCP-Protocol-Version": "2025-11-25"},
    )
    assert "error" not in decode_json(response.body)
    assert [expected] == _AUTHORIZER_CALLS


async def test_stateless_subscription_acknowledges_requested_notifications_and_closes_with_result() -> None:
    """A native stateless listener acknowledges first, filters updates, and closes cleanly."""
    core = MCPCore()
    core.registry.register_resource(ResourceEntry(uri="docs://public", name="public", reader=lambda: "hey"))
    body = {
        "jsonrpc": "2.0",
        "id": 7,
        "method": "subscriptions/listen",
        "params": {
            "_meta": stateless_request_meta(),
            "notifications": {"resourceSubscriptions": ["docs://public", "docs://missing"]},
        },
    }
    response = await core.handle(
        MCPHttpRequest(
            headers={
                "Accept": MCP_HTTP_ACCEPT,
                "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
                "Mcp-Method": "subscriptions/listen",
            },
            body=encode_json_bytes(body),
        )
    )
    assert response.status == 200
    stream = python_stream(response.stream)
    within = "io.modelcontextprotocol/subscriptionId"

    def decode_frame(raw: bytes) -> dict[str, Any]:
        assert raw.startswith(b"data: ")
        return cast("dict[str, Any]", decode_json(raw.removeprefix(b"data: ").strip()))

    assert decode_frame(await anext(stream)) == {
        "jsonrpc": "2.0",
        "method": "notifications/subscriptions/acknowledged",
        "params": {"_meta": {within: 7}, "notifications": {"resourceSubscriptions": ["docs://public"]}},
    }
    assert await core.notify_resource_updated("docs://missing") == 0
    assert await core.notify_resource_updated("docs://public") == 1
    notification = decode_frame(await anext(stream))
    assert notification["method"] == "notifications/resources/updated"
    assert notification["params"]["_meta"][within] == 7
    await core.aclose()
    completion = decode_frame(await anext(stream))
    assert completion["id"] == 7
    assert completion["result"]["resultType"] == "complete"
    assert completion["result"]["_meta"][within] == 7
    with pytest.raises(StopAsyncIteration):
        await anext(stream)


async def test_subscriptions_listen_identical_error_for_missing_and_cross_owner_tasks_and_filter_cap() -> None:
    """subscriptions/listen returns identical 400/-32602 for missing and cross-owner taskIds and enforces caps."""
    core = MCPCore(config=MCPConfig(max_subscriptions_per_session=2))
    alice = AgentContext(CallerIdentity(user_id="alice"))
    bob = AgentContext(CallerIdentity(user_id="bob"))
    task = await core.task_store.create("job", owner_id=alice.identity.owner_key())

    listen_headers = {
        "MCP-Protocol-Version": "2026-07-28",
        "Mcp-Method": "subscriptions/listen",
        "Accept": MCP_HTTP_ACCEPT,
    }
    missing_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=bob,
            headers=listen_headers,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "subscriptions/listen",
                    "params": {"notifications": {"taskIds": ["task_missing"]}, "_meta": stateless_request_meta()},
                }
            ),
        )
    )
    cross_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=bob,
            headers=listen_headers,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "subscriptions/listen",
                    "params": {"notifications": {"taskIds": [task.task_id]}, "_meta": stateless_request_meta()},
                }
            ),
        )
    )
    assert missing_resp.status == 400
    assert cross_resp.status == 400
    assert missing_resp.body == cross_resp.body

    over_cap = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=alice,
            headers=listen_headers,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "subscriptions/listen",
                    "params": {
                        "notifications": {"resourceUris": ["file:///1", "file:///2", "file:///3"]},
                        "_meta": stateless_request_meta(),
                    },
                }
            ),
        )
    )
    assert over_cap.status == 400
    assert b"max_subscriptions_per_session" in over_cap.body
    await core.aclose()
