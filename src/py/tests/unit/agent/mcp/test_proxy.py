"""Canonical unit tests for MCP ProxyDispatcher pagination, TaskGroup fan-out, and direct in-process RPC."""

import asyncio
from collections.abc import Mapping
from typing import Any

import pytest

from vertebra.agent.core.context import AgentContext
from vertebra.agent.mcp.proxy import ProxyDispatcher, ProxyMount, _CoreProxyBackend, install_proxy_mount
from vertebra.agent.mcp.server import MCPServer
from vertebra.agent.mcp.transports.memory import InMemoryMCPTransport


async def test_proxy_dispatcher_does_not_truncate_local_catalogs_at_50_items() -> None:
    """Verify ProxyDispatcher exhausts local catalog cursors across tools, resources, templates, and prompts."""
    host = MCPServer("host")
    upstream = MCPServer("upstream")

    for idx in range(75):
        host.tool(name=f"local_tool_{idx:03d}")(lambda i=idx: f"tool-{i}")
        uri = f"mem://local/item-{idx:03d}"
        host.resource(uri, name=f"local_res_{idx:03d}")(lambda u=uri: f"body:{u}")
        tmpl = f"mem://local/tmpl-{idx:03d}/{{item_id}}"
        host.resource(tmpl, name=f"local_tmpl_{idx:03d}")(lambda item_id, t=tmpl: f"{t}:{item_id}")
        host.prompt(name=f"local_prompt_{idx:03d}")(lambda i=idx: f"prompt {i}")

    @upstream.tool()
    def remote_ping() -> str:
        """Respond from upstream."""
        return "pong"

    @upstream.resource("mem://remote/status")
    def remote_status() -> str:
        """Read upstream status."""
        return "ok"

    @upstream.resource("mem://remote/items/{item_id}")
    def remote_item(item_id: str) -> str:
        """Read upstream template item."""
        return item_id

    @upstream.prompt()
    def remote_greet() -> str:
        """Render upstream greeting."""
        return "hi"

    install_proxy_mount(host, upstream, namespace="up")

    async with InMemoryMCPTransport(host) as client:
        all_tools: list[str] = []
        cursor: str | None = None
        while True:
            page = await client.list_tools(cursor=cursor)
            all_tools.extend(item["name"] for item in page["tools"])
            cursor = page.get("nextCursor")
            if not cursor:
                break
        assert len(all_tools) == 76
        assert "local_tool_074" in all_tools
        assert "up_remote_ping" in all_tools

        all_resources: list[str] = []
        cursor = None
        while True:
            page = await client.list_resources(cursor=cursor)
            all_resources.extend(item["uri"] for item in page["resources"])
            cursor = page.get("nextCursor")
            if not cursor:
                break
        assert len(all_resources) == 76
        assert "mem://local/item-074" in all_resources
        assert "mem://up/remote/status" in all_resources

        all_templates: list[str] = []
        cursor = None
        while True:
            page = await client.list_resource_templates(cursor=cursor)
            all_templates.extend(item["uriTemplate"] for item in page["resourceTemplates"])
            cursor = page.get("nextCursor")
            if not cursor:
                break
        assert len(all_templates) == 76
        assert "mem://local/tmpl-074/{item_id}" in all_templates
        assert "mem://up/remote/items/{item_id}" in all_templates

        all_prompts: list[str] = []
        cursor = None
        while True:
            page = await client.list_prompts(cursor=cursor)
            all_prompts.extend(item["name"] for item in page["prompts"])
            cursor = page.get("nextCursor")
            if not cursor:
                break
        assert len(all_prompts) == 76
        assert "local_prompt_074" in all_prompts
        assert "up_remote_greet" in all_prompts


async def test_proxy_dispatcher_fans_out_mounted_backends_concurrently() -> None:
    """Verify ProxyDispatcher.list_tools runs mounted backends concurrently inside TaskGroup."""
    entered = 0
    both_entered = asyncio.Event()

    class _BarrierBackend:
        def __init__(self, tool_name: str) -> None:
            self._tool_name = tool_name

        async def list_tools(self, context: AgentContext | None) -> list[dict[str, Any]]:
            nonlocal entered
            entered += 1
            if entered == 2:
                both_entered.set()
            async with asyncio.timeout(2.0):
                await both_entered.wait()
            return [{"name": self._tool_name, "inputSchema": {"type": "object", "properties": {}}}]

        async def call_tool(self, name: str, arguments: dict[str, Any], context: AgentContext | None) -> Any:
            return {"content": [{"type": "text", "text": name}], "isError": False}

        async def list_resources(self, context: AgentContext | None) -> list[dict[str, Any]]:
            return []

        async def list_resource_templates(self, context: AgentContext | None) -> list[dict[str, Any]]:
            return []

        async def read_resource(self, uri: str, context: AgentContext | None) -> Any:
            return {"contents": []}

        async def list_prompts(self, context: AgentContext | None) -> list[dict[str, Any]]:
            return []

        async def get_prompt(self, name: str, arguments: dict[str, Any], context: AgentContext | None) -> Any:
            return {"messages": []}

        async def complete(
            self, ref: Mapping[str, Any], argument: Mapping[str, Any], context: AgentContext | None
        ) -> dict[str, Any] | None:
            return None

        def get_item_tags(self, kind: Any, key: str, item: Mapping[str, Any] | None = None) -> frozenset[str]:
            return frozenset()

        async def aclose(self) -> None:
            return None

    host = MCPServer("host")
    dispatcher = ProxyDispatcher(
        (
            ProxyMount(_BarrierBackend("alpha"), namespace="a"),
            ProxyMount(_BarrierBackend("beta"), namespace="b"),
        )
    )
    host._composable_core.attach_proxy_dispatcher(dispatcher)

    result = await dispatcher.list_tools(host._composable_core, {}, AgentContext())
    names = [item["name"] for item in result["tools"]]
    assert names == ["a_alpha", "b_beta"]


async def test_core_proxy_backend_rpc_dispatches_in_process_without_json_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify _CoreProxyBackend._rpc invokes _dispatch_request directly and bypasses handle_payload JSON."""
    upstream = MCPServer("upstream")

    @upstream.tool()
    def add(a: int, b: int) -> int:
        """Add two integers."""
        return a + b

    async def _fail_handle_payload(*_args: Any, **_kwargs: Any) -> bytes | None:
        raise AssertionError("handle_payload should not be called for in-process _CoreProxyBackend._rpc")

    monkeypatch.setattr(upstream.core, "handle_payload", _fail_handle_payload)

    backend = _CoreProxyBackend(upstream.core, server=upstream)
    tools = await backend.list_tools(AgentContext())
    assert [tool["name"] for tool in tools] == ["add"]

    reply = await backend.call_tool("add", {"a": 19, "b": 23}, AgentContext())
    assert reply["isError"] is False
    assert reply["content"][0]["text"] == "42"
