"""Unit tests for MCP registry lifecycle, tags, transforms, server mounting, proxy, and OpenAPI import."""

import inspect
import math
import socket
from collections.abc import AsyncIterator, Buffer, Mapping, Sequence
from contextlib import asynccontextmanager
from typing import Annotated, Any, cast

import pytest

import vertebra.agent.mcp.openapi as openapi_mod
from tests._support.http import init_mcp_session, rpc_payload, stateless_mcp_request
from vertebra.agent.core.guards import PermissionDeniedError
from vertebra.agent.core.jsonrpc import INVALID_PARAMS
from vertebra.agent.core.schema import Tool, ToolAnnotations, tool
from vertebra.agent.mcp import (
    PERMISSION_DENIED,
    MCPContext,
    MCPHttpRequest,
    MCPMiddleware,
    MCPServer,
    MCPStreamableHttpClient,
)
from vertebra.agent.mcp.client import MCPClientError
from vertebra.agent.mcp.models import ResourceTemplateEntry
from vertebra.agent.mcp.openapi import (
    OpenAPISecurityError,
    infer_openapi_annotations,
    resolve_openapi_refs,
    validate_outbound_url,
)
from vertebra.agent.mcp.proxy import MCPProxyServer, create_proxy_server
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.transforms import (
    NamespaceTransform,
    PromptsAsTools,
    ResourcesAsTools,
    ToolTransform,
    _compile_templates,
)
from vertebra.agent.mcp.validator import validate_mcp_readiness
from vertebra.di import Dependency, DIRegistry, Provider
from vertebra.utils.http_client import HttpResponse
from vertebra.utils.serializers import decode_json, encode_json_bytes


async def test_registry_unregister_enable_disable_tags_etag_and_list_changed() -> None:
    """Unregister, enable/disable, and tag filters update listings, reject calls, invalidate ETag, and notify."""
    server = MCPServer("lifecycle-srv")
    events: list[str] = []
    server.registry.add_listener(events.append)

    @server.tool(tags={"public", "math"})
    def add(a: int, b: int) -> int:
        """Add two numbers."""
        return a + b

    @server.tool(tags={"admin", "danger"})
    def wipe(target: str) -> str:
        """Wipe a target."""
        return f"wiped:{target}"

    @server.resource("cfg://public", tags={"public"})
    def public_cfg() -> str:
        return "mode=prod"

    @server.resource("cfg://items/{item_id}", tags={"admin"})
    def admin_item(item_id: str) -> str:
        return f"secret:{item_id}"

    @server.prompt(tags={"admin"})
    def audit(scope: str) -> str:
        return f"Audit {scope}"

    assert server.registry.tags == frozenset({"public", "math", "admin", "danger"})
    assert server.registry.get_tags("tool", "add") == frozenset({"public", "math"})
    assert server.registry.get_tags("resource", "cfg://public") == frozenset({"public"})
    assert server.registry.get_tags("resource", "cfg://items/{item_id}") == frozenset({"admin"})
    assert server.registry.get_tags("prompt", "audit") == frozenset({"admin"})

    with pytest.raises(TypeError, match="collection of strings"):
        server.registry.register_tool(lambda: "x", tags=cast("Any", "bad-str"))

    sid = await init_mcp_session(server.core)
    stream = await server.core.open_session_stream(sid, owner_id=None)

    etag_initial = server.registry.etag()
    events.clear()

    assert server.disable("tool", "wipe") is True
    assert server.disable("tool", "wipe") is False
    assert events == ["tools"]
    etag_disabled_tool = server.registry.etag()
    assert etag_disabled_tool != etag_initial
    assert server.registry.is_enabled("tool", "wipe") is False

    tools_list = await rpc_payload(server.core, "tools/list")
    assert [t["name"] for t in tools_list["result"]["tools"]] == ["add"]

    disabled_call = await rpc_payload(server.core, "tools/call", {"name": "wipe", "arguments": {"target": "db"}})
    assert disabled_call["error"]["code"] == INVALID_PARAMS

    assert server.enable("tool", "wipe") is True
    assert server.registry.etag() == etag_initial
    assert events == ["tools", "tools"]
    enabled_call = await rpc_payload(server.core, "tools/call", {"name": "wipe", "arguments": {"target": "db"}})
    assert enabled_call["result"]["content"][0]["text"] == "wiped:db"

    events.clear()
    assert server.disable(tags={"admin"}) is True
    assert set(events) == {"tools", "resources", "prompts"}
    assert server.registry.etag() != etag_initial

    assert [t["name"] for t in (await rpc_payload(server.core, "tools/list"))["result"]["tools"]] == ["add"]
    assert (await rpc_payload(server.core, "resources/templates/list"))["result"]["resourceTemplates"] == []
    assert (await rpc_payload(server.core, "prompts/list"))["result"]["prompts"] == []

    tmpl_read_err = await rpc_payload(server.core, "resources/read", {"uri": "cfg://items/42"})
    assert tmpl_read_err["error"]["code"] == INVALID_PARAMS
    prompt_get_err = await rpc_payload(server.core, "prompts/get", {"name": "audit", "arguments": {"scope": "all"}})
    assert prompt_get_err["error"]["code"] == INVALID_PARAMS

    assert server.enable(tags={"admin"}) is True
    assert server.registry.etag() == etag_initial
    tmpl_read_ok = await rpc_payload(server.core, "resources/read", {"uri": "cfg://items/42"})
    assert tmpl_read_ok["result"]["contents"][0]["text"] == "secret:42"
    prompt_get_ok = await rpc_payload(server.core, "prompts/get", {"name": "audit", "arguments": {"scope": "all"}})
    assert prompt_get_ok["result"]["messages"][0]["content"]["text"] == "Audit all"

    events.clear()
    assert server.unregister_tool("wipe") is True
    assert server.unregister_tool("wipe") is False
    assert server.unregister_resource("cfg://public") is True
    assert server.unregister_resource("cfg://items/{item_id}") is True
    assert server.unregister_resource("cfg://missing") is False
    assert server.unregister_prompt("audit") is True
    assert server.unregister_prompt("audit") is False
    assert events == ["tools", "resources", "resources", "prompts"]
    assert server.registry.etag() != etag_initial

    assert [t["name"] for t in (await rpc_payload(server.core, "tools/list"))["result"]["tools"]] == ["add"]
    assert (await rpc_payload(server.core, "resources/list"))["result"]["resources"] == []
    assert (await rpc_payload(server.core, "prompts/list"))["result"]["prompts"] == []

    server.core.close_session_stream(sid)
    frames = [chunk.decode("utf-8") async for chunk in cast("AsyncIterator[bytes]", stream)]
    joined = "".join(frames)
    assert "notifications/tools/list_changed" in joined
    assert "notifications/resources/list_changed" in joined
    assert "notifications/prompts/list_changed" in joined


async def test_registry_tag_filters_restrict_listing_and_invocation() -> None:
    """Registry-level and query-level include_tags/exclude_tags filter listings and block excluded dispatch."""
    server = MCPServer("tagged-srv")

    @server.tool(tags={"public", "read"})
    def ping() -> str:
        return "pong"

    @server.tool(tags={"internal", "write"})
    def reset() -> str:
        return "reset"

    @server.tool(tags={"public", "deprecated"})
    def legacy() -> str:
        return "old"

    assert [t.name for t in server.registry.list_tools(include_tags={"public"})] == ["legacy", "ping"]
    assert [t.name for t in server.registry.list_tools(include_tags={"public"}, exclude_tags={"deprecated"})] == [
        "ping"
    ]

    etag_before = server.registry.etag()
    server.registry.set_tag_filters(include_tags={"public"}, exclude_tags={"deprecated"})
    assert server.registry.etag() != etag_before

    listed = await rpc_payload(server.core, "tools/list")
    assert [t["name"] for t in listed["result"]["tools"]] == ["ping"]

    blocked = await rpc_payload(server.core, "tools/call", {"name": "reset", "arguments": {}})
    assert blocked["error"]["code"] == INVALID_PARAMS
    blocked_legacy = await rpc_payload(server.core, "tools/call", {"name": "legacy", "arguments": {}})
    assert blocked_legacy["error"]["code"] == INVALID_PARAMS


async def test_tool_transform_rename_defaults_hidden_args_tags_and_result_transform() -> None:
    """ToolTransform renames tools, overrides descriptions, hides/defaults args, edits tags, and transforms results."""
    server = MCPServer("transform-srv")
    events: list[str] = []
    server.registry.add_listener(events.append)

    @server.tool(tags={"search", "beta"})
    def query_docs(q: str, tenant_id: str, limit: int = 5) -> dict[str, Any]:
        """Original query tool."""
        return {"q": q, "tenant": tenant_id, "limit": limit}

    @server.tool(tags={"internal"})
    def debug_dump() -> str:
        return "secret-dump"

    etag_before = server.registry.etag()
    events.clear()

    async def _decorate_result(payload: dict[str, Any]) -> dict[str, Any]:
        return {**payload, "decorated": True}

    t1 = ToolTransform(
        "query_docs",
        rename="search_docs",
        title="Search Documentation",
        description="Search tenant-scoped documents.",
        hide_args=("tenant_id",),
        default_args={"tenant_id": "acme-prod", "limit": 20},
        add_tags={"v2"},
        remove_tags={"beta"},
        result_transform=_decorate_result,
    )
    t2 = ToolTransform(exclude_tags={"internal"})
    server.add_transform(t1).add_transform(t2)

    assert "tools" in events
    assert server.registry.etag() != etag_before
    assert server.registry.get_tags("tool", "search_docs") == frozenset({"search", "v2"})

    listed = await rpc_payload(server.core, "tools/list")
    tools = listed["result"]["tools"]
    assert [item["name"] for item in tools] == ["search_docs"]
    schema = tools[0]["inputSchema"]
    assert tools[0]["title"] == "Search Documentation"
    assert tools[0]["description"] == "Search tenant-scoped documents."
    assert "tenant_id" not in schema["properties"]
    assert schema["properties"]["limit"]["default"] == 20
    assert schema["required"] == ["q"]

    call_ok = await rpc_payload(server.core, "tools/call", {"name": "search_docs", "arguments": {"q": "mcp"}})
    assert call_ok["result"]["structuredContent"] == {
        "q": "mcp",
        "tenant": "acme-prod",
        "limit": 20,
        "decorated": True,
    }

    spoof_err = await rpc_payload(
        server.core,
        "tools/call",
        {"name": "search_docs", "arguments": {"q": "mcp", "tenant_id": "other-tenant"}},
    )
    assert spoof_err["error"]["code"] == INVALID_PARAMS

    assert server.remove_transform(t2) is True
    listed_after = await rpc_payload(server.core, "tools/list")
    assert [item["name"] for item in listed_after["result"]["tools"]] == ["debug_dump", "search_docs"]


@pytest.mark.parametrize(
    ("uri", "namespace", "expected"),
    [
        ("catalog://summary", "inv", "catalog://inv/summary"),
        ("catalog://items/{id}", "inv", "catalog://inv/items/{id}"),
        ("file:///etc/hosts", "inv", "file:///inv/etc/hosts"),
        ("urn:widget:42", "inv", "urn:inv/widget:42"),
        ("plain/path", "inv", "inv/plain/path"),
    ],
)
def test_namespace_transform_uri_roundtrip(uri: str, namespace: str, expected: str) -> None:
    """NamespaceTransform namespaces and un-namespaces all URI forms losslessly."""
    namespaced = NamespaceTransform.namespace_uri(uri, namespace)
    assert namespaced == expected
    assert NamespaceTransform.strip_namespace_uri(namespaced, namespace) == uri
    assert NamespaceTransform.strip_namespace_uri(uri, "other") is None


async def test_namespace_transform_prefixes_all_families_and_rewrites_ui_links() -> None:
    """NamespaceTransform prefixes tools, prompts, resources, templates, and SEP-1865 ui:// links."""
    server = MCPServer("ui-srv")

    @server.resource("ui://widget", mime_type="text/html;profile=mcp-app")
    def widget_html() -> str:
        return "<div>Widget</div>"

    @server.tool(ui_resource_uri="ui://widget")
    def show_widget() -> str:
        return "shown"

    @server.resource("data://items/{item_id}")
    def get_item(item_id: str) -> str:
        return f"item:{item_id}"

    @server.prompt
    def welcome(user: str) -> str:
        return f"Hello {user}"

    server.add_transform(NamespaceTransform("billing", separator="."))
    server.core.validate()

    tools = (await rpc_payload(server.core, "tools/list"))["result"]["tools"]
    assert [t["name"] for t in tools] == ["billing.show_widget"]

    resources = (await rpc_payload(server.core, "resources/list"))["result"]["resources"]
    assert [r["uri"] for r in resources] == ["ui://billing/widget"]

    templates = (await rpc_payload(server.core, "resources/templates/list"))["result"]["resourceTemplates"]
    assert [t["uriTemplate"] for t in templates] == ["data://billing/items/{item_id}"]

    read_tmpl = await rpc_payload(server.core, "resources/read", {"uri": "data://billing/items/sku-9"})
    assert read_tmpl["result"]["contents"][0]["text"] == "item:sku-9"

    prompts = (await rpc_payload(server.core, "prompts/list"))["result"]["prompts"]
    assert [p["name"] for p in prompts] == ["billing.welcome"]


async def test_resources_as_tools_and_prompts_as_tools() -> None:
    """ResourcesAsTools and PromptsAsTools expose resources, templates, and prompts as callable MCP tools."""
    server = MCPServer("tool-only-compat")

    @server.resource("doc://readme", description="Project readme")
    def readme() -> str:
        return "# Hello"

    @server.resource("doc://bytes", mime_type="application/octet-stream")
    def raw_bytes() -> bytes:
        return b"abc"

    @server.resource("doc://pages/{slug}")
    def page(slug: str) -> str:
        return f"page:{slug}"

    @server.prompt(description="Draft greeting")
    def greet(name: str, ctx: MCPContext) -> str:
        return f"Hi {name} (authed={ctx.identity.is_authenticated})"

    server.add_transform(ResourcesAsTools(keep_resources=False)).add_transform(PromptsAsTools(keep_prompts=False))

    assert (await rpc_payload(server.core, "resources/list"))["result"]["resources"] == []
    assert (await rpc_payload(server.core, "prompts/list"))["result"]["prompts"] == []

    tools = (await rpc_payload(server.core, "tools/list"))["result"]["tools"]
    assert sorted(t["name"] for t in tools) == ["get_prompt", "list_prompts", "list_resources", "read_resource"]

    res_list = await rpc_payload(server.core, "tools/call", {"name": "list_resources", "arguments": {}})
    res_data = res_list["result"]["structuredContent"]
    assert [r["uri"] for r in res_data["resources"]] == ["doc://bytes", "doc://readme"]
    assert [t["uriTemplate"] for t in res_data["resourceTemplates"]] == ["doc://pages/{slug}"]

    read_static = await rpc_payload(
        server.core, "tools/call", {"name": "read_resource", "arguments": {"uri": "doc://readme"}}
    )
    assert read_static["result"]["structuredContent"] == {
        "uri": "doc://readme",
        "mimeType": "text/plain",
        "text": "# Hello",
    }

    read_blob = await rpc_payload(
        server.core, "tools/call", {"name": "read_resource", "arguments": {"uri": "doc://bytes"}}
    )
    assert read_blob["result"]["structuredContent"]["blob"] == "YWJj"

    read_tmpl = await rpc_payload(
        server.core, "tools/call", {"name": "read_resource", "arguments": {"uri": "doc://pages/intro"}}
    )
    assert read_tmpl["result"]["structuredContent"]["text"] == "page:intro"

    missing_res = await rpc_payload(
        server.core, "tools/call", {"name": "read_resource", "arguments": {"uri": "doc://missing"}}
    )
    assert missing_res["error"]["code"] == INVALID_PARAMS

    prompt_list = await rpc_payload(server.core, "tools/call", {"name": "list_prompts", "arguments": {}})
    assert [p["name"] for p in prompt_list["result"]["structuredContent"]["prompts"]] == ["greet"]

    got_prompt = await rpc_payload(
        server.core,
        "tools/call",
        {"name": "get_prompt", "arguments": {"name": "greet", "arguments": {"name": "Ada"}}},
    )
    assert got_prompt["result"]["structuredContent"]["messages"] == [
        {"role": "user", "content": {"type": "text", "text": "Hi Ada (authed=False)"}}
    ]

    missing_prompt = await rpc_payload(
        server.core,
        "tools/call",
        {"name": "get_prompt", "arguments": {"name": "missing"}},
    )
    assert missing_prompt["error"]["code"] == INVALID_PARAMS


async def test_mcp_server_mount_namespaced_nested_tag_filtered_and_lifespans() -> None:
    """MCPServer.mount composes nested servers, namespaces completions/URIs, filters tags, and runs lifespans."""
    lifecycle: list[str] = []

    @asynccontextmanager
    async def leaf_lifespan(_srv: MCPServer) -> AsyncIterator[dict[str, str]]:
        lifecycle.append("start:leaf")
        try:
            yield {"token": "leaf-secret"}
        finally:
            lifecycle.append("stop:leaf")

    @asynccontextmanager
    async def root_lifespan(_srv: MCPServer) -> AsyncIterator[dict[str, str]]:
        lifecycle.append("start:root")
        try:
            yield {"token": "root-secret"}
        finally:
            lifecycle.append("stop:root")

    leaf = MCPServer("leaf", lifespan=leaf_lifespan)

    @leaf.tool(tags={"public"})
    async def leaf_token(ctx: MCPContext) -> str:
        return str(ctx.lifespan["token"])

    @leaf.tool(tags={"private"})
    def hidden_tool() -> str:
        return "hidden"

    @leaf.resource("store://item/{item_id}", tags={"public"})
    def store_item(item_id: str) -> str:
        return f"val:{item_id}"

    @leaf.prompt(tags={"public"})
    def ask(topic: str) -> str:
        return f"Explain {topic}"

    @leaf.completion("ask")
    def complete_ask(arg_name: str, value: str) -> list[str]:
        return [c for c in ("alpha", "alpine", "beta") if c.startswith(value)]

    mid = MCPServer("mid")
    mid.mount(leaf, namespace="leaf", include_tags={"public"})

    root = MCPServer("root", lifespan=root_lifespan)
    events: list[str] = []
    root.registry.add_listener(events.append)

    @root.tool
    async def root_token(ctx: MCPContext) -> str:
        return str(ctx.lifespan["token"])

    etag_before = root.registry.etag()
    events.clear()
    root.mount(mid, namespace="mid")
    assert root.registry.etag() != etag_before
    assert set(events) == {"tools", "resources", "prompts"}

    with pytest.raises(ValueError, match="onto itself"):
        root.mount(root)

    async with root:
        tools = (await rpc_payload(root.core, "tools/list"))["result"]["tools"]
        assert [t["name"] for t in tools] == ["mid_leaf_leaf_token", "root_token"]

        leaf_res = await rpc_payload(root.core, "tools/call", {"name": "mid_leaf_leaf_token", "arguments": {}})
        assert leaf_res["result"]["content"][0]["text"] == "leaf-secret"

        root_res = await rpc_payload(root.core, "tools/call", {"name": "root_token", "arguments": {}})
        assert root_res["result"]["content"][0]["text"] == "root-secret"

        read_res = await rpc_payload(root.core, "resources/read", {"uri": "store://mid/leaf/item/99"})
        assert read_res["result"]["contents"][0]["text"] == "val:99"

        prompt_res = await rpc_payload(
            root.core, "prompts/get", {"name": "mid_leaf_ask", "arguments": {"topic": "mcp"}}
        )
        assert prompt_res["result"]["messages"][0]["content"]["text"] == "Explain mcp"

        comp_res = await rpc_payload(
            root.core,
            "completion/complete",
            {
                "ref": {"type": "ref/prompt", "name": "mid_leaf_ask"},
                "argument": {"name": "topic", "value": "al"},
            },
        )
        assert comp_res["result"]["completion"]["values"] == ["alpha", "alpine"]

    assert lifecycle == ["start:root", "start:leaf", "stop:leaf", "stop:root"]


async def test_mcp_server_mount_as_proxy_runs_child_middleware_and_reflects_live_updates() -> None:
    """MCPServer.mount(..., as_proxy=True) forwards live calls through child middleware and sees dynamic updates."""
    observed: list[str] = []

    class _AuditMiddleware(MCPMiddleware):
        async def on_call_tool(self, context: MCPContext, params: dict[str, Any], call_next: Any) -> Any:
            observed.append(str(params.get("name")))
            return await call_next(context, params)

    sub = MCPServer("sub-srv", middleware=(_AuditMiddleware(),))

    @sub.tool(tags={"exposed"})
    def echo(text: str) -> str:
        return f"sub:{text}"

    @sub.tool(tags={"secret"})
    def secret_op() -> str:
        return "top-secret"

    host = MCPServer("host-srv")
    host_events: list[str] = []
    host.registry.add_listener(host_events.append)
    etag_before = host.registry.etag()

    host.mount(sub, namespace="sub", as_proxy=True, include_tags={"exposed"})
    assert host.registry.etag() != etag_before
    assert set(host_events) == {"tools", "resources", "prompts"}

    first_list = await rpc_payload(host.core, "tools/list")
    assert [t["name"] for t in first_list["result"]["tools"]] == ["sub_echo"]

    call_ok = await rpc_payload(host.core, "tools/call", {"name": "sub_echo", "arguments": {"text": "hi"}})
    assert call_ok["result"]["content"][0]["text"] == "sub:hi"
    assert observed == ["echo"]

    blocked = await rpc_payload(host.core, "tools/call", {"name": "sub_secret_op", "arguments": {}})
    assert blocked["error"]["code"] == INVALID_PARAMS

    @sub.tool(tags={"exposed"})
    def added_later() -> str:
        return "live"

    second_list = await rpc_payload(host.core, "tools/list")
    assert [t["name"] for t in second_list["result"]["tools"]] == ["sub_added_later", "sub_echo"]


async def test_mcp_server_as_proxy_forwards_server_core_client_and_url() -> None:
    """MCPServer.as_proxy forwards tools, resources, templates, and prompts across server, core, client, and URL targets."""
    upstream = MCPServer("upstream")

    @upstream.tool
    def multiply(a: int, b: int) -> int:
        """Multiply integers."""
        return a * b

    @upstream.resource("data://status")
    def status() -> str:
        return "green"

    @upstream.resource("data://nodes/{node_id}")
    def node(node_id: str) -> str:
        return f"node:{node_id}"

    @upstream.prompt
    def summarize(topic: str) -> str:
        return f"Summary of {topic}"

    proxy = MCPServer.as_proxy(upstream, namespace="up")
    assert isinstance(proxy, MCPProxyServer)
    assert proxy.name == "upstream-proxy"
    assert proxy.namespace == "up"

    tools_hdrs, tools_body = stateless_mcp_request("tools/list")
    tools_http = await proxy.core.handle(
        MCPHttpRequest(method="POST", path="/mcp", headers=tools_hdrs, body=tools_body)
    )
    assert tools_http.status == 200
    assert [t["name"] for t in decode_json(tools_http.body)["result"]["tools"]] == ["up_multiply"]

    call_hdrs, call_body = stateless_mcp_request(
        "tools/call", params={"name": "up_multiply", "arguments": {"a": 6, "b": 7}}
    )
    call_http = await proxy.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=call_hdrs, body=call_body))
    assert call_http.status == 200
    assert decode_json(call_http.body)["result"]["content"][0]["text"] == "42"

    unprefixed = await rpc_payload(proxy.core, "tools/call", {"name": "multiply", "arguments": {"a": 2, "b": 3}})
    assert unprefixed["error"]["code"] == INVALID_PARAMS

    res_list = await rpc_payload(proxy.core, "resources/list")
    assert [r["uri"] for r in res_list["result"]["resources"]] == ["data://up/status"]

    read_static = await rpc_payload(proxy.core, "resources/read", {"uri": "data://up/status"})
    assert read_static["result"]["contents"][0] == {
        "uri": "data://up/status",
        "mimeType": "text/plain",
        "text": "green",
    }

    read_tmpl = await rpc_payload(proxy.core, "resources/read", {"uri": "data://up/nodes/n1"})
    assert read_tmpl["result"]["contents"][0]["uri"] == "data://up/nodes/n1"
    assert read_tmpl["result"]["contents"][0]["text"] == "node:n1"

    bad_uri = await rpc_payload(proxy.core, "resources/read", {"uri": "data://status"})
    assert bad_uri["error"]["code"] == INVALID_PARAMS

    prompt_list = await rpc_payload(proxy.core, "prompts/list")
    assert [p["name"] for p in prompt_list["result"]["prompts"]] == ["up_summarize"]

    prompt_get = await rpc_payload(proxy.core, "prompts/get", {"name": "up_summarize", "arguments": {"topic": "proxy"}})
    assert prompt_get["result"]["messages"][0]["content"]["text"] == "Summary of proxy"

    core_proxy = create_proxy_server(upstream.core)
    core_call = await rpc_payload(core_proxy.core, "tools/call", {"name": "multiply", "arguments": {"a": 3, "b": 5}})
    assert core_call["result"]["content"][0]["text"] == "15"

    class _FakeUpstreamClient:
        def __init__(self) -> None:
            self.calls: list[tuple[str, Any]] = []

        async def list_tools(self, cursor: str | None = None) -> dict[str, Any]:
            if cursor is None:
                return {
                    "tools": [{"name": "ping", "description": "Ping", "inputSchema": {"type": "object"}}],
                    "nextCursor": "p2",
                }
            return {"tools": [{"name": "pong", "description": "Pong", "inputSchema": {"type": "object"}}]}

        async def call_tool(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
            self.calls.append((name, arguments))
            if name == "boom":
                raise MCPClientError("upstream boom", code=INVALID_PARAMS)
            return {"content": [{"type": "text", "text": f"ok:{name}"}], "isError": False}

        async def list_resources(self) -> dict[str, Any]:
            return {"resources": [{"uri": "mem://a", "name": "a", "description": "", "mimeType": "text/plain"}]}

        async def read_resource(self, uri: str) -> dict[str, Any]:
            return {"contents": [{"uri": uri, "mimeType": "text/plain", "text": f"body:{uri}"}]}

        async def list_prompts(self) -> dict[str, Any]:
            return {"prompts": [{"name": "hello", "description": "Hi", "arguments": []}]}

        async def get_prompt(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
            return {"description": "Hi", "messages": [{"role": "user", "content": {"type": "text", "text": name}}]}

    fake_client = _FakeUpstreamClient()
    client_proxy = MCPServer.as_proxy(fake_client, name="offline-proxy", namespace="ext")
    assert [t["name"] for t in (await rpc_payload(client_proxy.core, "tools/list"))["result"]["tools"]] == [
        "ext_ping",
        "ext_pong",
    ]
    client_call = await rpc_payload(client_proxy.core, "tools/call", {"name": "ext_ping", "arguments": {"x": 1}})
    assert client_call["result"]["content"][0]["text"] == "ok:ping"
    assert fake_client.calls == [("ping", {"x": 1})]
    client_err = await rpc_payload(client_proxy.core, "tools/call", {"name": "ext_boom", "arguments": {}})
    assert client_err["error"]["code"] == INVALID_PARAMS
    assert "upstream boom" in client_err["error"]["message"]

    client_res = await rpc_payload(client_proxy.core, "resources/read", {"uri": "mem://ext/a"})
    assert client_res["result"]["contents"][0] == {
        "uri": "mem://ext/a",
        "mimeType": "text/plain",
        "text": "body:mem://a",
    }
    client_pr = await rpc_payload(client_proxy.core, "prompts/get", {"name": "ext_hello", "arguments": {}})
    assert client_pr["result"]["messages"][0]["content"]["text"] == "hello"

    async def _in_memory_http_transport(
        url: str, headers: dict[str, str], body: bytes
    ) -> tuple[int, dict[str, str], bytes]:
        resp = await upstream.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=headers, body=body))
        return resp.status, dict(resp.headers), resp.body

    url_proxy = MCPServer.as_proxy(
        "https://remote.example.test/mcp",
        transport=_in_memory_http_transport,
    )
    async with url_proxy:
        url_call = await rpc_payload(url_proxy.core, "tools/call", {"name": "multiply", "arguments": {"a": 8, "b": 9}})
        assert url_call["result"]["content"][0]["text"] == "72"

    http_client_proxy = MCPServer.as_proxy(
        MCPStreamableHttpClient("https://remote.example.test/mcp", transport=_in_memory_http_transport)
    )
    hc_call = await rpc_payload(
        http_client_proxy.core, "tools/call", {"name": "multiply", "arguments": {"a": 4, "b": 5}}
    )
    assert hc_call["result"]["content"][0]["text"] == "20"

    with pytest.raises(ValueError, match="Invalid upstream MCP proxy URL"):
        MCPServer.as_proxy("ftp://invalid.example.test/mcp")
    with pytest.raises(TypeError, match="Unsupported MCP proxy target"):
        MCPServer.as_proxy(12345)


def _sample_openapi_spec() -> dict[str, Any]:
    return {
        "openapi": "3.1.0",
        "info": {"title": "Pets API", "version": "2.0.0", "description": "Manage pets."},
        "components": {
            "parameters": {
                "TraceHeader": {
                    "name": "X-Trace-Id",
                    "in": "header",
                    "required": False,
                    "schema": {"type": "string"},
                }
            },
            "schemas": {
                "PetInput": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string"},
                        "nickname": {"type": "string", "nullable": True},
                        "parent": {"$ref": "#/components/schemas/PetNode"},
                    },
                    "required": ["name"],
                },
                "PetNode": {
                    "type": "object",
                    "properties": {
                        "id": {"type": "string"},
                        "next": {"$ref": "#/components/schemas/PetNode"},
                    },
                },
            },
            "requestBodies": {
                "CreatePetBody": {
                    "required": True,
                    "description": "Pet payload",
                    "content": {
                        "application/json": {
                            "schema": {"$ref": "#/components/schemas/PetInput"},
                        }
                    },
                }
            },
        },
        "paths": {
            "/pets": {
                "get": {
                    "operationId": "listPets",
                    "summary": "List pets",
                    "tags": ["pets", "read"],
                    "parameters": [
                        {"name": "limit", "in": "query", "required": False, "schema": {"type": "integer"}},
                        {"$ref": "#/components/parameters/TraceHeader"},
                    ],
                },
                "post": {
                    "operationId": "createPet",
                    "summary": "Create pet",
                    "tags": ["pets", "write"],
                    "requestBody": {"$ref": "#/components/requestBodies/CreatePetBody"},
                },
            },
            "/pets/{pet_id}": {
                "parameters": [
                    {"name": "pet_id", "in": "path", "required": True, "schema": {"type": "string"}},
                ],
                "put": {
                    "operationId": "replacePet",
                    "tags": ["pets", "write"],
                    "requestBody": {"$ref": "#/components/requestBodies/CreatePetBody"},
                },
                "patch": {
                    "operationId": "patchPet",
                    "tags": ["pets", "write"],
                },
                "delete": {
                    "operationId": "deletePet",
                    "tags": ["pets", "danger"],
                },
                "head": {
                    "operationId": "checkPet",
                    "tags": ["pets", "read"],
                },
            },
        },
    }


@pytest.mark.parametrize(
    ("method", "expected"),
    [
        ("GET", ToolAnnotations(read_only=True, destructive=False, idempotent=True)),
        ("HEAD", ToolAnnotations(read_only=True, destructive=False, idempotent=True)),
        ("PUT", ToolAnnotations(read_only=False, idempotent=True)),
        ("DELETE", ToolAnnotations(read_only=False, destructive=True, idempotent=True)),
        ("POST", ToolAnnotations(read_only=False)),
        ("PATCH", ToolAnnotations(read_only=False)),
    ],
)
def test_openapi_infer_annotations(method: str, expected: ToolAnnotations) -> None:
    """infer_openapi_annotations maps HTTP verbs to canonical MCP behavioral hints."""
    assert infer_openapi_annotations(method) == expected


async def test_from_openapi_refs_params_body_annotations_and_filters() -> None:
    """MCPServer.from_openapi resolves cyclic $refs, maps path/query/header/body, infers hints, and filters ops."""
    recorded: list[tuple[str, str, dict[str, str], bytes | None]] = []

    class _FakeHttpResponse:
        def __init__(self, status: int, body: bytes, headers: Mapping[str, str] | None = None) -> None:
            self.status = status
            self.body = body
            self.headers = dict(headers or {"content-type": "application/json"})

    class _FakeHttpClient:
        async def request(
            self,
            method: str,
            url: str,
            *,
            headers: Mapping[str, str] | None = None,
            body: Any = None,
            timeout_s: float | None = None,
        ) -> _FakeHttpResponse:
            raw_body = bytes(body) if body is not None else None
            recorded.append((method, url, dict(headers or {}), raw_body))
            if method == "DELETE":
                return _FakeHttpResponse(404, b'{"error":"not found"}')
            return _FakeHttpResponse(
                200,
                encode_json_bytes(
                    {"method": method, "url": url, "received": decode_json(raw_body) if raw_body else None}
                ),
            )

    def _public_dns(_host: str, _port: int) -> list[str]:
        return ["93.184.216.34"]

    spec_json = encode_json_bytes(_sample_openapi_spec())
    server = MCPServer.from_openapi(
        spec_json,
        base_url="https://api.example.com/v1",
        allowed_hosts=("api.example.com",),
        headers={"Authorization": "Bearer static-tok"},
        http_client=cast("Any", _FakeHttpClient()),
        dns_resolver=_public_dns,
        exclude_operations=("patchPet",),
    )

    assert server.name == "Pets API"
    assert server.version == "2.0.0"
    assert server.instructions == "Manage pets."

    tools = (await rpc_payload(server.core, "tools/list"))["result"]["tools"]
    by_name = {t["name"]: t for t in tools}
    assert set(by_name) == {"checkPet", "createPet", "deletePet", "listPets", "replacePet"}
    assert by_name["listPets"]["annotations"] == {
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
    }
    assert by_name["deletePet"]["annotations"] == {
        "readOnlyHint": False,
        "destructiveHint": True,
        "idempotentHint": True,
    }
    assert by_name["replacePet"]["annotations"] == {"readOnlyHint": False, "idempotentHint": True}
    assert by_name["createPet"]["annotations"] == {"readOnlyHint": False}

    body_schema = by_name["createPet"]["inputSchema"]["properties"]["body"]
    assert body_schema["properties"]["nickname"]["type"] == ["string", "null"]
    assert body_schema["properties"]["parent"]["properties"]["next"] == {"type": "object"}

    list_res = await rpc_payload(
        server.core,
        "tools/call",
        {"name": "listPets", "arguments": {"limit": 10, "X-Trace-Id": "tr-1"}},
    )
    assert list_res["result"]["structuredContent"]["url"] == "https://api.example.com/v1/pets?limit=10"
    assert recorded[-1][2]["Authorization"] == "Bearer static-tok"
    assert recorded[-1][2]["X-Trace-Id"] == "tr-1"

    create_res = await rpc_payload(
        server.core,
        "tools/call",
        {"name": "createPet", "arguments": {"body": {"name": "Mochi"}}},
    )
    assert create_res["result"]["structuredContent"]["received"] == {"name": "Mochi"}
    assert recorded[-1][2]["Content-Type"] == "application/json"

    put_res = await rpc_payload(
        server.core,
        "tools/call",
        {"name": "replacePet", "arguments": {"pet_id": "cat?x=1", "body": {"name": "Escaped"}}},
    )
    assert put_res["result"]["structuredContent"]["url"] == "https://api.example.com/v1/pets/cat%3Fx%3D1"

    del_res = await rpc_payload(server.core, "tools/call", {"name": "deletePet", "arguments": {"pet_id": "p-1"}})
    assert del_res["result"]["isError"] is True
    assert "HTTP 404" in del_res["result"]["content"][0]["text"]

    crlf_err = await rpc_payload(
        server.core,
        "tools/call",
        {"name": "listPets", "arguments": {"X-Trace-Id": "bad\r\nInjected: 1"}},
    )
    assert crlf_err["error"]["code"] == INVALID_PARAMS

    with pytest.raises(ValueError, match="External OpenAPI"):
        resolve_openapi_refs({"$ref": "https://evil.example.com/schema.json"}, {})

    with pytest.raises(ValueError, match="OpenAPI 3.x is required"):
        MCPServer.from_openapi({"swagger": "2.0", "paths": {}}, base_url="https://api.example.com")


@pytest.mark.parametrize(
    ("url", "allowed_hosts", "dns_ips"),
    [
        ("file:///etc/passwd", (), None),
        ("ftp://api.example.com/data", (), None),
        ("https://user:pass@api.example.com/v1", (), None),
        ("http://127.0.0.1:8080/v1", (), None),
        ("http://localhost:8000/v1", (), None),
        ("http://sub.localhost/v1", (), None),
        ("http://metadata.google.internal/computeMetadata/v1", (), None),
        ("http://169.254.169.254/latest/meta-data", (), None),
        ("http://10.0.0.1/internal", (), None),
        ("http://172.16.0.5/internal", (), None),
        ("http://192.168.1.10/internal", (), None),
        ("http://100.64.0.1/cgnat", (), None),
        ("http://[::1]:8080/v1", (), None),
        ("http://[::ffff:127.0.0.1]/v1", (), None),
        ("http://2130706433/v1", (), None),
        ("https://evil.example.com/v1", ("api.example.com",), ("93.184.216.34",)),
        ("https://rebind.example.com/v1", ("rebind.example.com",), ("10.0.0.9",)),
        ("https://rebind-meta.example.com/v1", ("rebind-meta.example.com",), ("169.254.169.254",)),
    ],
)
async def test_openapi_ssrf_and_allowed_hosts_fail_closed(
    url: str,
    allowed_hosts: tuple[str, ...],
    dns_ips: tuple[str, ...] | None,
) -> None:
    """validate_outbound_url rejects disallowed schemes, private/metadata IPs, DNS rebinds, and unlisted hosts."""
    resolver = (lambda _h, _p: list(dns_ips)) if dns_ips is not None else None
    with pytest.raises(OpenAPISecurityError) as exc_info:
        await validate_outbound_url(
            url,
            allowed_hosts=allowed_hosts,
            allow_private_addresses=False,
            dns_resolver=resolver,
        )
    assert isinstance(exc_info.value, PermissionDeniedError)
    assert isinstance(exc_info.value, ValueError)


async def test_from_openapi_blocks_outbound_request_before_transport_and_honors_allow_private(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """from_openapi rejects SSRF/host violations via MCP PERMISSION_DENIED before invoking transport."""
    called: list[str] = []

    def _spy_transport(
        method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> tuple[int, dict[str, str], bytes]:
        called.append(url)
        return 200, {"content-type": "application/json"}, b'{"ok":true}'

    minimal_spec = {
        "openapi": "3.1.0",
        "info": {"title": "Probe", "version": "1.0.0"},
        "paths": {"/ping": {"get": {"operationId": "ping"}}},
    }

    def _private_getaddrinfo(host: str, port: int, *_args: Any, **_kwargs: Any) -> list[Any]:
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("10.20.30.40", port))]

    monkeypatch.setattr(socket, "getaddrinfo", _private_getaddrinfo)

    blocked_server = MCPServer.from_openapi(
        minimal_spec,
        base_url="https://internal.example.test",
        allowed_hosts=("internal.example.test",),
        allow_private_addresses=False,
        transport=_spy_transport,
    )
    denied = await rpc_payload(blocked_server.core, "tools/call", {"name": "ping", "arguments": {}})
    assert denied["error"]["code"] == PERMISSION_DENIED
    assert called == []

    allowed_private = MCPServer.from_openapi(
        minimal_spec,
        base_url="http://127.0.0.1:8080",
        allowed_hosts=("127.0.0.1:*",),
        allow_private_addresses=True,
        transport=_spy_transport,
    )
    ok_resp = await rpc_payload(allowed_private.core, "tools/call", {"name": "ping", "arguments": {}})
    assert ok_resp["result"]["structuredContent"] == {"ok": True}
    assert called == ["http://127.0.0.1:8080/ping"]


async def test_proxy_mount_composition_openapi_include_filters_and_guarded_resource_tool() -> None:
    """Mounting an MCPProxyServer, OpenAPI include_operations/tag filters, and guarded ResourcesAsTools work cleanly."""
    remote = MCPServer("remote-origin")

    @remote.tool
    def compute(n: int) -> int:
        return n * 2

    @remote.resource("kv://secret", guards=(lambda _ctx: (_ for _ in ()).throw(PermissionDeniedError("denied")),))
    def guarded_secret() -> str:
        return "hidden"

    remote.add_transform(ResourcesAsTools())
    guarded_res = await rpc_payload(
        remote.core, "tools/call", {"name": "read_resource", "arguments": {"uri": "kv://secret"}}
    )
    assert guarded_res["error"]["code"] == PERMISSION_DENIED

    proxy = MCPServer.as_proxy(remote, namespace="rem")
    gateway = MCPServer("gateway")
    gateway.mount(proxy, namespace="gw")

    gw_tools = (await rpc_payload(gateway.core, "tools/list"))["result"]["tools"]
    assert "gw_rem_compute" in {t["name"] for t in gw_tools}
    gw_call = await rpc_payload(gateway.core, "tools/call", {"name": "gw_rem_compute", "arguments": {"n": 21}})
    assert gw_call["result"]["content"][0]["text"] == "42"

    assert gateway.registry.enable_tool("missing") is False
    assert gateway.registry.disable_tool("missing") is False
    assert gateway.registry.enable_resource("kv://missing") is False
    assert gateway.registry.disable_resource("kv://missing") is False
    assert gateway.registry.enable_prompt("missing") is False
    assert gateway.registry.disable_prompt("missing") is False

    filtered_openapi = MCPServer.from_openapi(
        _sample_openapi_spec(),
        base_url="https://api.example.com",
        include_operations=("GET /pets", "deletePet"),
        include_tags=("read",),
        dns_resolver=lambda _h, _p: ["93.184.216.34"],
        transport=lambda _m, _u, _h, _b: (200, {"content-type": "application/json"}, b'{"items":[]}'),
    )
    filtered_names = [t["name"] for t in (await rpc_payload(filtered_openapi.core, "tools/list"))["result"]["tools"]]
    assert filtered_names == ["listPets"]
    assert filtered_openapi.registry.get_tags("tool", "listPets") == frozenset({"pets", "read"})


async def test_openapi_reads_content_attribute_from_native_http_response() -> None:
    """from_openapi reads .content from HttpResponse-shaped objects when .body is absent."""

    class _ContentOnlyResponse:
        status = 200
        headers = {"content-type": "application/json"}
        content = b'{"pet":"fido"}'

    class _FakeClient:
        async def request(
            self,
            method: str,
            url: str,
            *,
            headers: Mapping[str, str] | Sequence[tuple[str, str]] | None = None,
            body: Buffer | None = None,
            timeout_s: float | None = None,
        ) -> HttpResponse:
            del method, url, headers, body, timeout_s
            return cast("HttpResponse", _ContentOnlyResponse())

    minimal_spec = {
        "openapi": "3.1.0",
        "info": {"title": "Native", "version": "1.0.0"},
        "paths": {"/pet": {"get": {"operationId": "getPet"}}},
    }
    server = MCPServer.from_openapi(
        minimal_spec,
        base_url="https://api.example.com",
        http_client=_FakeClient(),
        dns_resolver=lambda _h, _p: ["93.184.216.34"],
    )
    res = await rpc_payload(server.core, "tools/call", {"name": "getPet", "arguments": {}})
    assert res["result"]["structuredContent"] == {"pet": "fido"}


async def test_client_proxy_enforces_include_and_exclude_tags_on_direct_call() -> None:
    """Remote client proxy populates upstream tag metadata on demand before direct tool execution."""

    class _TaggedRemoteClient:
        async def list_tools(self) -> dict[str, Any]:
            return {
                "tools": [
                    {"name": "public_tool", "inputSchema": {"type": "object"}, "_meta": {"tags": ["public"]}},
                    {"name": "admin_tool", "inputSchema": {"type": "object"}, "_meta": {"tags": ["admin"]}},
                ]
            }

        async def call_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
            del arguments
            return {"content": [{"type": "text", "text": f"called:{name}"}]}

    include_proxy = MCPServer.as_proxy(_TaggedRemoteClient(), include_tags={"public"})
    ok_call = await rpc_payload(include_proxy.core, "tools/call", {"name": "public_tool", "arguments": {}})
    assert ok_call["result"]["content"][0]["text"] == "called:public_tool"
    denied_include = await rpc_payload(include_proxy.core, "tools/call", {"name": "admin_tool", "arguments": {}})
    assert "error" in denied_include

    exclude_proxy = MCPServer.as_proxy(_TaggedRemoteClient(), exclude_tags={"admin"})
    denied_exclude = await rpc_payload(exclude_proxy.core, "tools/call", {"name": "admin_tool", "arguments": {}})
    assert "error" in denied_exclude
    allowed_exclude = await rpc_payload(exclude_proxy.core, "tools/call", {"name": "public_tool", "arguments": {}})
    assert allowed_exclude["result"]["content"][0]["text"] == "called:public_tool"


@pytest.mark.parametrize(
    "bad_id",
    [".", "..", "%2e", "%2e%2e", "../admin", "a/b", "a\\b", "id\x00x"],
)
async def test_openapi_rejects_path_traversal_segments_before_dispatch(bad_id: str) -> None:
    """OpenAPI path parameters equal to dot-segments or containing slashes fail with ToolArgumentError before dispatch."""
    called: list[str] = []

    def _spy_transport(
        _method: str, url: str, _headers: Mapping[str, str], _body: bytes | None
    ) -> tuple[int, dict[str, str], bytes]:
        called.append(url)
        return 200, {"content-type": "application/json"}, b'{"ok":true}'

    server = MCPServer.from_openapi(
        _sample_openapi_spec(),
        base_url="https://api.example.com/v1",
        allowed_hosts=("api.example.com",),
        dns_resolver=lambda _h, _p: ["93.184.216.34"],
        transport=_spy_transport,
    )
    resp = await rpc_payload(
        server.core,
        "tools/call",
        {"name": "deletePet", "arguments": {"pet_id": bad_id}},
    )
    assert resp["error"]["code"] == INVALID_PARAMS
    assert called == []


async def test_openapi_owned_public_client_skips_os_dns_and_transforms_and_validator_checks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OpenAPI skips redundant OS DNS for owned public client, transforms escape templates and keep DI/sync_to_thread, and validator rejects non-finite bounds."""
    dns_calls: list[tuple[str, int]] = []

    def _spy_os_dns(host: str, port: int) -> tuple[str, ...]:
        dns_calls.append((host, port))
        return ("93.184.216.34",)

    monkeypatch.setattr(openapi_mod, "resolve_os_host_ips", _spy_os_dns)

    await validate_outbound_url("https://api.example.com/v1/pets", skip_os_dns=True)
    assert dns_calls == []

    await validate_outbound_url("https://api.example.com/v1/pets", skip_os_dns=False)
    assert dns_calls == [("api.example.com", 443)]

    compiled = _compile_templates(
        {
            "file://app.v1/[cfg]/{id}": ResourceTemplateEntry(
                uriTemplate="file://app.v1/[cfg]/{id}",
                name="cfg",
            )
        }
    )
    pattern = compiled[0][0]
    assert pattern.match("file://app.v1/[cfg]/abc") is not None
    assert pattern.match("file://appXv1/c/abc") is None

    registry = DIRegistry("mcp-transform-di", ())
    registry.register(Provider(lambda: "hi", key="prefix", scope="app", sync_to_thread=False))

    @tool(name="greet_di", sync_to_thread=True)
    def greet_di(name: str, secret: str, prefix: Annotated[str, Dependency("prefix")]) -> str:
        return f"{prefix}:{name}:{secret}"

    transform = ToolTransform(
        "greet_di",
        hide_args=("secret",),
        default_args={"secret": "hidden-default"},
        result_transform=lambda val: f"{val}!",
    )
    server = MCPServer("di-transform-srv")
    server.registry.register_tool(greet_di)
    server.add_transform(transform)

    core = MCPCore(registry=server.registry, di_registry=registry)
    transformed_tool = server.registry.effective_catalog().tools["greet_di"][1]
    assert transformed_tool._sync_to_thread is True
    res = await rpc_payload(core, "tools/call", {"name": "greet_di", "arguments": {"name": "world"}})
    assert res["result"]["isError"] is False
    assert res["result"]["content"][0]["text"] == "hi:world:hidden-default!"

    bad_server = MCPServer("bad-bounds-srv")
    bad_tool = Tool(
        lambda x: x,
        name="bad_bounds",
        description="Tool with non-finite schema bounds",
        input_schema={
            "type": "object",
            "properties": {
                "a": {"type": "number", "minimum": math.nan},
                "b": {"type": "number", "maximum": math.inf},
                "c": {"type": "number", "multipleOf": -math.inf},
                "d": {"type": "number", "exclusiveMinimum": math.nan},
            },
        },
    )
    bad_server.registry.register_tool(bad_tool)
    report = validate_mcp_readiness(bad_server)
    bound_errors = [f for f in report.findings if f.code == "schema.invalid_numeric_bound"]
    assert len(bound_errors) == 4


_InjectedPrefix = Annotated[str, Dependency("prefix")]


async def test_validator_accepts_huge_int_bounds_and_transform_preserves_kwargs_di_param() -> None:
    """Validator accepts 10**400 integer bounds without OverflowError, and ToolTransform supports a DI param named kwargs."""
    huge_server = MCPServer("huge-bounds-srv")
    huge_server.registry.register_tool(
        Tool(
            lambda x: x,
            name="huge_bounds",
            description="Tool with huge integer schema bounds",
            input_schema={
                "type": "object",
                "properties": {
                    "ok": {"type": "integer", "minimum": -(10**400), "maximum": 10**400},
                    "inverted": {"type": "integer", "minimum": 10**400, "maximum": 10**400 - 1},
                },
            },
        )
    )
    report = validate_mcp_readiness(huge_server)
    bound_findings = [f for f in report.findings if f.code == "schema.invalid_numeric_bound"]
    assert len(bound_findings) == 1
    assert "inverted" in bound_findings[0].message
    assert "minimum > maximum" in bound_findings[0].message

    di_registry = DIRegistry("mcp-kwargs-di", ())
    di_registry.register(Provider(lambda: "cfg", key="prefix", scope="app", sync_to_thread=False))

    @tool(name="with_kwargs_dep")
    def with_kwargs_dep(name: str, hidden: str, kwargs: "_InjectedPrefix") -> str:
        return f"{kwargs}:{name}:{hidden}"

    server = MCPServer("kwargs-di-srv")
    server.registry.register_tool(with_kwargs_dep)
    server.add_transform(ToolTransform("with_kwargs_dep", hide_args=("hidden",), default_args={"hidden": "ok"}))

    transformed = server.registry.effective_catalog().tools["with_kwargs_dep"][1]
    sig = inspect.signature(transformed.fn)
    assert "kwargs" in sig.parameters
    assert "_kwargs" in sig.parameters
    assert sig.parameters["kwargs"].annotation == _InjectedPrefix

    core = MCPCore(registry=server.registry, di_registry=di_registry)
    try:
        res = await rpc_payload(core, "tools/call", {"name": "with_kwargs_dep", "arguments": {"name": "item"}})
        assert res["result"]["isError"] is False
        assert res["result"]["content"][0]["text"] == "cfg:item:ok"
    finally:
        await core.aclose()
