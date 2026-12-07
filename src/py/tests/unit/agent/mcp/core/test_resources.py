"""Unit tests for MCPCore resources, templates, prompts, and argument completion."""

from typing import Any

import pytest

from tests.unit.agent.mcp._doubles import (
    _no_signature_calls,
    _post_mcp,
    _rpc_payload,
)
from vertebra.agent.core.context import (
    AgentContext,
)
from vertebra.agent.mcp import (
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
from vertebra.agent.mcp.protocol import MCP_HTTP_ACCEPT, stateless_request_meta
from vertebra.utils.serializers import decode_json, encode_json_bytes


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


@pytest.mark.anyio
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
