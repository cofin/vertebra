"""Unit tests for MCPCore stateless subscriptions/listen and subscription authorization."""

from typing import Any, cast

import pytest

from tests.unit.agent._sse import python_stream
from tests.unit.agent.mcp._doubles import (
    _no_signature_calls,
    _post_mcp,
)
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
)
from vertebra.agent.mcp import (
    MCPConfig,
    MCPCore,
    MCPHttpRequest,
    ResourceEntry,
)
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION
from vertebra.agent.mcp.protocol import MCP_HTTP_ACCEPT, stateless_request_meta
from vertebra.utils.serializers import decode_json, encode_json_bytes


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


@pytest.mark.anyio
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


@pytest.mark.anyio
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
