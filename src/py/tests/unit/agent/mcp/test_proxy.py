"""Unit tests for MCP proxy backends, normalizers, tag filters, and multi-mount dispatch."""

import asyncio
import base64
from collections.abc import Mapping
from typing import Any, cast

import msgspec
import pytest

from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.jsonrpc import INTERNAL_ERROR, INVALID_PARAMS, JSONRPCException
from vertebra.agent.core.schema import IconDescriptor, ToolAnnotations, ToolSpec, tool
from vertebra.agent.mcp.client import MCPClientError
from vertebra.agent.mcp.models import (
    MCPConfig,
    MCPIcon,
    PromptArgument,
    PromptEntry,
    PromptMessage,
    ResourceEntry,
    ResourceTemplateEntry,
    TextContent,
    ToolCallOutput,
)
from vertebra.agent.mcp.proxy import (
    MCPProxyServer,
    ProxyDispatcher,
    ProxyMount,
    _accepts_cursor_arg,
    _ClientProxyBackend,
    _CoreProxyBackend,
    _extract_page_items,
    _extract_wire_tags,
    _fork_upstream_context,
    _normalize_get_prompt_result,
    _normalize_prompt_item,
    _normalize_read_resource_result,
    _normalize_resource_item,
    _normalize_template_item,
    _normalize_tool_call_result,
    _normalize_tool_item,
    _resolve_proxy_target,
    create_proxy_server,
    install_proxy_mount,
)
from vertebra.agent.mcp.server import MCPServer
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.transports.memory import InMemoryMCPTransport
from vertebra.utils.serializers import decode_json, encode_json_bytes


class _DuckTool(msgspec.Struct):
    name: str
    description: str = "duck tool"
    input_schema: dict[str, Any] | None = None


class _DuckResource(msgspec.Struct):
    uri: str
    name: str = "duck-res"
    description: str = "duck resource"
    mime_type: str = "text/markdown"


class _DuckTemplate(msgspec.Struct):
    uri_template: str
    name: str = "duck-tpl"
    description: str = "duck template"
    mime_type: str = "application/json"


class _DuckPrompt(msgspec.Struct):
    name: str
    description: str = "duck prompt"
    arguments: tuple[dict[str, Any], ...] = ()


class _DuckCallResult(msgspec.Struct):
    content: list[Any]
    is_error: bool = False
    structured_content: dict[str, Any] | None = None


class _AttrPage(msgspec.Struct):
    tools: list[Any]
    next_cursor: str | None = None


class _MinimalClient:
    """Duck-typed client implementing only the required list_tools and call_tool methods."""

    def __init__(self, tools: list[dict[str, Any]] | None = None) -> None:
        self._tools = tools or []
        self.closed = False

    def list_tools(self) -> list[dict[str, Any]]:
        """Return synchronous tool list without accepting a cursor."""
        return list(self._tools)

    def call_tool(self, name: str, arguments: dict[str, Any] | None = None) -> Any:
        """Return a plain value synchronously."""
        return {"tool": name, "args": arguments or {}}

    def aclose(self) -> None:
        """Synchronous close hook."""
        self.closed = True


class _RichAsyncClient:
    """Async duck-typed client supporting pagination, errors, resources, prompts, and completions."""

    def __init__(
        self,
        *,
        tool_pages: dict[str | None, Any] | None = None,
        resource_pages: dict[str | None, Any] | None = None,
        template_pages: dict[str | None, Any] | None = None,
        prompt_pages: dict[str | None, Any] | None = None,
        tool_results: dict[str, Any] | None = None,
        resource_results: dict[str, Any] | None = None,
        prompt_results: dict[str, Any] | None = None,
        completion_result: Any = None,
        error: MCPClientError | None = None,
    ) -> None:
        self._tool_pages = tool_pages or {None: {"tools": []}}
        self._resource_pages = resource_pages or {None: {"resources": []}}
        self._template_pages = template_pages or {None: {"resourceTemplates": []}}
        self._prompt_pages = prompt_pages or {None: {"prompts": []}}
        self._tool_results = tool_results or {}
        self._resource_results = resource_results or {}
        self._prompt_results = prompt_results or {}
        self._completion_result = completion_result
        self._error = error
        self.closed = False
        self.list_tools_calls = 0

    async def list_tools(self, cursor: str | None = None) -> Any:
        """Return paged tools or raise configured MCPClientError."""
        self.list_tools_calls += 1
        if self._error is not None:
            raise self._error
        return self._tool_pages.get(cursor, {"tools": []})

    async def call_tool(self, name: str, arguments: dict[str, Any] | None = None) -> Any:
        """Return configured tool output or raise."""
        if self._error is not None:
            raise self._error
        if name not in self._tool_results:
            raise MCPClientError(f"Unknown upstream tool: {name}", code=INVALID_PARAMS)
        res = self._tool_results[name]
        return res(arguments or {}) if callable(res) else res

    async def list_resources(self, cursor: str | None = None) -> Any:
        """Return paged resources."""
        return self._resource_pages.get(cursor, {"resources": []})

    async def list_resource_templates(self, cursor: str | None = None) -> Any:
        """Return paged resource templates."""
        return self._template_pages.get(cursor, {"resourceTemplates": []})

    async def read_resource(self, uri: str) -> Any:
        """Return configured resource content or raise."""
        if self._error is not None:
            raise self._error
        if uri not in self._resource_results:
            raise MCPClientError(f"Missing resource {uri}", code=INVALID_PARAMS)
        return self._resource_results[uri]

    async def list_prompts(self, cursor: str | None = None) -> Any:
        """Return paged prompts."""
        return self._prompt_pages.get(cursor, {"prompts": []})

    async def get_prompt(self, name: str, arguments: dict[str, Any] | None = None) -> Any:
        """Return configured prompt result or raise."""
        _ = arguments
        if self._error is not None:
            raise self._error
        if name not in self._prompt_results:
            raise MCPClientError(f"Missing prompt {name}", code=INVALID_PARAMS)
        return self._prompt_results[name]

    async def complete(self, ref: dict[str, Any], argument: dict[str, Any]) -> Any:
        """Return configured completion result or raise."""
        _ = (ref, argument)
        if self._error is not None:
            raise self._error
        return self._completion_result

    async def aclose(self) -> None:
        """Mark async client closed."""
        self.closed = True


class _StubCore:
    """Minimal MCPCore stub returning scripted raw JSON-RPC payloads for _CoreProxyBackend."""

    def __init__(
        self, responses: list[bytes | None], *, resources_enabled: bool = True, prompts_enabled: bool = True
    ) -> None:
        self.config = MCPConfig(
            server_name="stub-core",
            resources_enabled=resources_enabled,
            prompts_enabled=prompts_enabled,
        )
        self._responses = list(responses)
        self.registry = MCPServer("stub-reg").registry

    async def handle_payload(self, frame: bytes, *, context: AgentContext | None = None) -> bytes | None:
        """Pop the next scripted raw JSON-RPC response."""
        _ = (frame, context)
        return self._responses.pop(0) if self._responses else None

    async def _dispatch_request(self, req: Any, context: AgentContext, *, stateless: bool = False) -> Any:
        """Pop and decode the next scripted JSON-RPC response for in-process proxy dispatch."""
        _ = (req, context, stateless)
        raw = self._responses.pop(0) if self._responses else None
        return None if raw is None else decode_json(raw)


def test_resolve_proxy_target_variants_and_errors() -> None:
    """_resolve_proxy_target resolves MCPServer, MCPCore, HTTP URLs, duck clients, and rejects invalid inputs."""
    server = MCPServer("alpha")
    backend, default_name, upstream = _resolve_proxy_target(server)
    assert isinstance(backend, _CoreProxyBackend)
    assert default_name == "alpha-proxy"
    assert upstream is server

    core = MCPCore(config=MCPConfig(server_name="beta"))
    core_backend, core_name, core_upstream = _resolve_proxy_target(core)
    assert isinstance(core_backend, _CoreProxyBackend)
    assert core_name == "beta-proxy"
    assert core_upstream is None

    http_backend, http_name, http_upstream = _resolve_proxy_target(
        "https://mcp.example.test/rpc",
        bearer_token="tok-1",
        headers={"X-Custom": "1"},
        timeout_s=5.0,
    )
    assert isinstance(http_backend, _ClientProxyBackend)
    assert http_name == "mcp.example.test-proxy"
    assert http_upstream is None

    duck_backend, duck_name, _ = _resolve_proxy_target(_MinimalClient())
    assert isinstance(duck_backend, _ClientProxyBackend)
    assert duck_name == "mcp-proxy"

    with pytest.raises(TypeError, match="Unsupported MCP proxy target"):
        _resolve_proxy_target(12345)


@pytest.mark.parametrize("bad_url", ["ftp://example.com/mcp", "not-a-url", "https:///missing-host"])
def test_resolve_proxy_target_rejects_invalid_url(bad_url: str) -> None:
    """_resolve_proxy_target rejects non-HTTP and malformed upstream proxy URLs."""
    with pytest.raises(ValueError, match="Invalid upstream MCP proxy URL"):
        _resolve_proxy_target(bad_url)


def test_fork_upstream_context_and_wire_tags() -> None:
    """_fork_upstream_context strips session transport metadata and _extract_wire_tags reads tags or _meta.tags."""
    empty_ctx = _fork_upstream_context(None)
    assert empty_ctx.metadata == {}

    src = AgentContext(
        identity=CallerIdentity(user_id="alice", tenant_id="acme"),
        turn_id="turn-1",
        metadata={
            "mcp_session_id": "s1",
            "mcp_stateless_mode": True,
            "mcp_http_transport": "sse",
            "mcp_response_etag": "e1",
            "tenant_flag": "keep",
        },
    )
    forked = _fork_upstream_context(src)
    assert forked.identity == src.identity
    assert forked.turn_id == "turn-1"
    assert forked.metadata == {"tenant_flag": "keep"}

    assert _extract_wire_tags(None) == frozenset()
    assert _extract_wire_tags({"tags": ["Public", "Read"]}) == frozenset({"Public", "Read"})
    assert _extract_wire_tags({"tags": "not-a-collection", "_meta": {"tags": ["internal"]}}) == frozenset({"internal"})
    assert _extract_wire_tags({"_meta": {"tags": "ignored"}}) == frozenset()


def test_normalizers_and_page_extractors() -> None:
    """Tool, resource, template, prompt, and result normalizers cover Mapping, model, duck, and invalid inputs."""
    core = MCPServer("norm").core

    assert _accepts_cursor_arg(lambda cursor=None: cursor) is True
    assert _accepts_cursor_arg(lambda: None) is False
    assert _accepts_cursor_arg(cast("Any", 42)) is False

    assert _extract_page_items({"tools": [{"name": "a"}], "nextCursor": "c2"}, "tools") == ([{"name": "a"}], "c2")
    assert _extract_page_items([{"name": "b"}], "tools") == ([{"name": "b"}], None)
    assert _extract_page_items(_AttrPage(tools=[{"name": "c"}], next_cursor="c3"), "tools") == ([{"name": "c"}], "c3")
    assert _extract_page_items(object(), "tools") == ((), None)

    assert _normalize_tool_item({"name": ""}) is None
    assert _normalize_tool_item({"name": "t1", "input_schema": {"type": "object"}}) == {
        "name": "t1",
        "inputSchema": {"type": "object"},
    }
    spec = ToolSpec(
        name="t2",
        title="T2",
        description="desc",
        input_schema={"type": "object"},
        output_schema={"type": "string"},
        annotations=ToolAnnotations(read_only=True),
        icons=(IconDescriptor(src="https://example.test/icon.png"),),
        meta={"owner": "qa"},
    )
    norm_spec = _normalize_tool_item(spec)
    assert norm_spec is not None
    assert norm_spec["outputSchema"] == {"type": "string"}
    assert norm_spec["annotations"]["readOnlyHint"] is True
    assert norm_spec["icons"][0]["src"] == "https://example.test/icon.png"
    assert norm_spec["_meta"] == {"owner": "qa"}

    @tool(name="decorated_t", description="d")
    def _decorated(x: str = "") -> str:
        return x

    assert _normalize_tool_item(_decorated) is not None
    assert _normalize_tool_item(_DuckTool(name="duck", input_schema={"type": "object"})) == {
        "name": "duck",
        "description": "duck tool",
        "inputSchema": {"type": "object"},
    }
    assert _normalize_tool_item(object()) is None

    assert _normalize_resource_item({"uri": ""}) is None
    assert _normalize_resource_item({"uri": "file:///a"}) == {"uri": "file:///a"}
    res_entry = ResourceEntry(
        uri="file:///b",
        name="b",
        title="B",
        description="d",
        mimeType="text/plain",
        icons=(MCPIcon(src="https://example.test/r.png"),),
        meta={"k": "v"},
    )
    norm_res = _normalize_resource_item(res_entry)
    assert norm_res is not None
    assert norm_res["title"] == "B"
    assert norm_res["_meta"] == {"k": "v"}
    assert _normalize_resource_item(_DuckResource(uri="file:///c")) is not None
    assert _normalize_resource_item(object()) is None

    assert _normalize_template_item({"uriTemplate": ""}) is None
    assert _normalize_template_item({"uri_template": "item://{id}"}) == {
        "uri_template": "item://{id}",
        "uriTemplate": "item://{id}",
    }
    tpl_entry = ResourceTemplateEntry(
        uriTemplate="doc://{slug}",
        name="doc",
        title="Doc",
        description="d",
        mimeType="text/plain",
        icons=(MCPIcon(src="https://example.test/t.png"),),
        meta={"m": 1},
    )
    norm_tpl = _normalize_template_item(tpl_entry)
    assert norm_tpl is not None
    assert norm_tpl["title"] == "Doc"
    assert _normalize_template_item(_DuckTemplate(uri_template="x://{id}")) is not None
    assert _normalize_template_item(object()) is None

    assert _normalize_prompt_item({"name": ""}) is None
    assert _normalize_prompt_item({"name": "p1"}) == {"name": "p1"}
    prompt_entry = PromptEntry(
        name="p2",
        title="P2",
        description="d",
        arguments=(PromptArgument(name="topic", description="t", required=True),),
        icons=(MCPIcon(src="https://example.test/p.png"),),
        meta={"p": 1},
    )
    norm_prompt = _normalize_prompt_item(prompt_entry)
    assert norm_prompt is not None
    assert norm_prompt["arguments"][0]["name"] == "topic"
    assert _normalize_prompt_item(_DuckPrompt(name="p3")) is not None
    assert _normalize_prompt_item(object()) is None

    assert _normalize_tool_call_result(
        core, {"content": [{"type": "text", "text": "ok"}], "isError": True, "structuredContent": {"a": 1}}
    ) == {"content": [{"type": "text", "text": "ok"}], "isError": True, "structuredContent": {"a": 1}}
    tco = ToolCallOutput(content=(TextContent(text="out"),), isError=False)
    assert _normalize_tool_call_result(core, tco)["isError"] is False
    duck_call = _normalize_tool_call_result(
        core,
        _DuckCallResult(
            content=[{"type": "text", "text": "a"}, TextContent(text="b")],
            is_error=True,
            structured_content={"k": 2},
        ),
    )
    assert duck_call["isError"] is True
    assert duck_call["structuredContent"] == {"k": 2}
    assert _normalize_tool_call_result(core, "plain-text")["isError"] is False

    mount = ProxyMount(_ClientProxyBackend(_MinimalClient()), namespace="ns")
    assert _normalize_read_resource_result(
        {"contents": ["skip-non-mapping", {"uri": "mem://doc", "text": "hi"}, {"text": "fallback-uri"}]},
        requested_uri="mem://ns/doc",
        mount=mount,
    )["contents"] == [
        {"uri": "mem://ns/doc", "text": "hi"},
        {"uri": "mem://ns/doc", "text": "fallback-uri"},
    ]
    blob_res = _normalize_read_resource_result(memoryview(b"abc"), requested_uri="mem://bin", mount=mount)
    assert blob_res["contents"][0]["blob"] == base64.b64encode(b"abc").decode("ascii")
    assert (
        _normalize_read_resource_result("hello", requested_uri="mem://txt", mount=mount)["contents"][0]["text"]
        == "hello"
    )

    prompt_res = _normalize_get_prompt_result(
        core,
        {
            "description": "greet",
            "messages": [
                PromptMessage(role="user", content=TextContent(text="hi")),
                {"role": "assistant", "content": {"type": "text", "text": "yo"}},
            ],
        },
    )
    assert prompt_res["description"] == "greet"
    assert len(prompt_res["messages"]) == 2
    coerced_res = _normalize_get_prompt_result(core, "plain prompt text")
    assert len(coerced_res["messages"]) == 1


async def test_core_proxy_backend_rpc_errors_disabled_flags_and_pagination() -> None:
    """_CoreProxyBackend handles disabled capabilities, pagination cycle breaking, and malformed RPC frames."""
    disabled_stub = _StubCore([], resources_enabled=False, prompts_enabled=False)
    disabled_backend = _CoreProxyBackend(cast("Any", disabled_stub))
    assert await disabled_backend.list_resources(None) == []
    assert await disabled_backend.list_resource_templates(None) == []
    assert await disabled_backend.list_prompts(None) == []
    assert disabled_backend.get_item_tags("tool", "missing", {"tags": ["ops"]}) == frozenset({"ops"})
    await disabled_backend.aclose()

    paged_stub = _StubCore(
        [
            encode_json_bytes({"jsonrpc": "2.0", "id": "1", "result": {"tools": [{"name": "a"}], "nextCursor": "c1"}}),
            encode_json_bytes({"jsonrpc": "2.0", "id": "2", "result": {"tools": [{"name": "b"}], "nextCursor": "c1"}}),
        ]
    )
    paged_backend = _CoreProxyBackend(cast("Any", paged_stub))
    assert [t["name"] for t in await paged_backend.list_tools(None)] == ["a", "b"]

    none_reply_backend = _CoreProxyBackend(cast("Any", _StubCore([None])))
    assert await none_reply_backend.call_tool("x", {}, None) == {}

    non_mapping_backend = _CoreProxyBackend(cast("Any", _StubCore([encode_json_bytes([1, 2, 3])])))
    with pytest.raises(JSONRPCException) as exc_list:
        await non_mapping_backend.call_tool("x", {}, None)
    assert exc_list.value.error.code == INTERNAL_ERROR

    bool_code_backend = _CoreProxyBackend(
        cast(
            "Any",
            _StubCore([encode_json_bytes({"jsonrpc": "2.0", "id": "1", "error": {"code": True, "message": "bad"}})]),
        )
    )
    with pytest.raises(JSONRPCException) as exc_bool:
        await bool_code_backend.call_tool("x", {}, None)
    assert exc_bool.value.error.code == INTERNAL_ERROR

    str_err_backend = _CoreProxyBackend(
        cast("Any", _StubCore([encode_json_bytes({"jsonrpc": "2.0", "id": "1", "error": "raw-failure"})]))
    )
    with pytest.raises(JSONRPCException) as exc_str:
        await str_err_backend.call_tool("x", {}, None)
    assert exc_str.value.error.code == INTERNAL_ERROR
    assert exc_str.value.error.message == "raw-failure"


async def test_client_proxy_backend_missing_methods_errors_pagination_and_close() -> None:
    """_ClientProxyBackend handles missing optional methods, MCPClientError mapping, pagination, tag caching, and close."""
    minimal = _MinimalClient(tools=[{"name": "ping", "tags": ["public"]}])
    owned_backend = _ClientProxyBackend(minimal, owns_client=True)

    assert await owned_backend.list_resources(None) == []
    assert await owned_backend.list_resource_templates(None) == []
    assert await owned_backend.list_prompts(None) == []
    assert await owned_backend.complete({"type": "ref/prompt", "name": "p"}, {"name": "a", "value": ""}, None) is None

    with pytest.raises(JSONRPCException) as res_err:
        await owned_backend.read_resource("mem://x", None)
    assert res_err.value.error.code == INVALID_PARAMS

    with pytest.raises(JSONRPCException) as prm_err:
        await owned_backend.get_prompt("p", {}, None)
    assert prm_err.value.error.code == INVALID_PARAMS

    await owned_backend.ensure_item_tags("tool", "ping", None)
    assert owned_backend.get_item_tags("tool", "ping") == frozenset({"public"})
    await owned_backend.ensure_item_tags("tool", "ping", None)

    await owned_backend.aclose()
    assert minimal.closed is True

    paged_client = _RichAsyncClient(
        tool_pages={
            None: {"tools": [{"name": "t1", "tags": ["allow"]}, {"name": ""}], "nextCursor": "p2"},
            "p2": {"tools": [{"name": "t2", "tags": ["deny"]}], "nextCursor": "p2"},
        },
        resource_pages={None: {"resources": [{"uri": "mem://r1", "tags": ["allow"]}]}},
        template_pages={None: {"resourceTemplates": [{"uriTemplate": "mem://item/{id}", "tags": ["allow"]}]}},
        prompt_pages={None: {"prompts": [{"name": "p1", "tags": ["allow"]}]}},
    )
    paged_backend = _ClientProxyBackend(paged_client, owns_client=True)
    await paged_backend.ensure_item_tags("resource", "mem://r1", None)
    await paged_backend.ensure_item_tags("resource_template", "mem://item/{id}", None)
    await paged_backend.ensure_item_tags("prompt", "p1", None)
    assert paged_backend.get_item_tags("resource", "mem://r1") == frozenset({"allow"})
    assert [t["name"] for t in await paged_backend.list_tools(None)] == ["t1", "t2"]
    await paged_backend.aclose()
    assert paged_client.closed is True


@pytest.mark.parametrize(
    ("method_name", "args"),
    [
        ("list_tools", (None,)),
        ("call_tool", ("t", {}, None)),
        ("read_resource", ("mem://a", None)),
        ("get_prompt", ("p", {}, None)),
        ("complete", ({"type": "ref/prompt", "name": "p"}, {"name": "a", "value": ""}, None)),
    ],
    ids=["list_tools", "call_tool", "read_resource", "get_prompt", "complete"],
)
async def test_client_proxy_backend_maps_mcp_client_error(method_name: str, args: tuple[Any, ...]) -> None:
    """_ClientProxyBackend maps codeless MCPClientError to INTERNAL_ERROR and keeps unowned clients open."""
    failing_client = _RichAsyncClient(error=MCPClientError("upstream down", code=None, data={"retry": True}))
    failing_backend = _ClientProxyBackend(failing_client, owns_client=False)
    method = getattr(failing_backend, method_name)
    with pytest.raises(JSONRPCException) as exc_info:
        await method(*args)
    assert exc_info.value.error.code == INTERNAL_ERROR
    assert exc_info.value.error.data == {"retry": True}
    await failing_backend.aclose()
    assert failing_client.closed is False


async def test_proxy_dispatcher_multi_mount_failover_tag_filters_and_completions() -> None:
    """ProxyDispatcher exercises multi-mount failover, tag filtering, stateless meta deferral, and completions."""
    client_one = _RichAsyncClient(
        tool_pages={None: {"tools": [{"name": "shared", "tags": ["blocked"]}, {"name": "first_only", "tags": ["ok"]}]}},
        resource_pages={None: {"resources": [{"uri": "mem://r1", "name": "r1", "tags": ["ok"]}]}},
        template_pages={None: {"resourceTemplates": [{"uriTemplate": "mem://t/{id}", "name": "t1", "tags": ["ok"]}]}},
        prompt_pages={None: {"prompts": [{"name": "p1", "tags": ["ok"]}]}},
        tool_results={"first_only": {"content": [{"type": "text", "text": "from-1"}], "isError": False}},
        resource_results={},
        prompt_results={},
        completion_result=None,
    )
    client_two = _RichAsyncClient(
        tool_pages={None: {"tools": [{"name": "second_only", "tags": ["ok"]}]}},
        resource_pages={None: {"resources": [{"uri": "mem://r2", "name": "r2", "tags": ["ok"]}]}},
        prompt_pages={None: {"prompts": [{"name": "p2", "tags": ["ok"]}]}},
        tool_results={"second_only": {"content": [{"type": "text", "text": "from-2"}], "isError": False}},
        resource_results={"mem://r2": "second-resource"},
        prompt_results={"p2": "second-prompt"},
        completion_result={"completion": {"values": ["v1"], "hasMore": False}},
    )

    proxy = create_proxy_server(client_one, name="gateway", exclude_tags=("blocked",))
    assert isinstance(proxy, MCPProxyServer)
    assert proxy.upstream_target is client_one
    assert proxy.namespace is None
    assert proxy.separator == "_"

    mount_two = install_proxy_mount(proxy, client_two, include_tags=("ok",))
    assert mount_two.namespace is None

    core = proxy._composable_core
    dispatcher = cast("ProxyDispatcher", core._proxy_dispatcher)
    assert len(dispatcher.mounts) == 2

    ctx = AgentContext(metadata={"mcp_stateless_mode": True})
    listed = await dispatcher.list_tools(core, None, ctx)
    assert [t["name"] for t in listed["tools"]] == ["first_only", "second_only"]

    deferred = await dispatcher.call_tool(
        core,
        {"name": "second_only", "arguments": {}},
        ctx,
        defer_stateless_meta=True,
    )
    assert deferred["content"][0]["text"] == "from-2"

    with pytest.raises(JSONRPCException) as missing_name:
        await dispatcher.call_tool(core, {}, ctx)
    assert missing_name.value.error.code == INVALID_PARAMS

    with pytest.raises(JSONRPCException) as unknown_tool:
        await dispatcher.call_tool(core, {"name": "shared"}, ctx)
    assert unknown_tool.value.error.code == INVALID_PARAMS

    resources = await dispatcher.list_resources(core, None, ctx)
    assert sorted(r["uri"] for r in resources["resources"]) == ["mem://r1", "mem://r2"]
    templates = await dispatcher.list_resource_templates(core, None, ctx)
    assert len(templates["resourceTemplates"]) == 1

    read_res = await dispatcher.read_resource(core, {"uri": "mem://r2"}, ctx)
    assert read_res["contents"][0]["text"] == "second-resource"

    with pytest.raises(JSONRPCException) as missing_uri:
        await dispatcher.read_resource(core, {}, ctx)
    assert missing_uri.value.error.code == INVALID_PARAMS

    with pytest.raises(JSONRPCException) as not_found_uri:
        await dispatcher.read_resource(core, {"uri": "mem://unknown"}, ctx)
    assert not_found_uri.value.error.code == INVALID_PARAMS

    prompts = await dispatcher.list_prompts(core, None, ctx)
    assert sorted(p["name"] for p in prompts["prompts"]) == ["p1", "p2"]
    prompt_res = await dispatcher.get_prompt(core, {"name": "p2"}, ctx)
    assert len(prompt_res["messages"]) == 1

    with pytest.raises(JSONRPCException) as missing_prompt_name:
        await dispatcher.get_prompt(core, None, ctx)
    assert missing_prompt_name.value.error.code == INVALID_PARAMS

    with pytest.raises(JSONRPCException) as not_found_prompt:
        await dispatcher.get_prompt(core, {"name": "missing"}, ctx)
    assert not_found_prompt.value.error.code == INVALID_PARAMS

    comp_prompt = await dispatcher.complete(
        core,
        {"ref": {"type": "ref/prompt", "name": "p2"}, "argument": {"name": "arg", "value": "v"}},
        ctx,
    )
    assert comp_prompt["completion"]["values"] == ["v1"]

    comp_res = await dispatcher.complete(
        core,
        {"ref": {"type": "ref/resource", "uri": "mem://r2"}, "argument": {"name": "id", "value": "1"}},
        ctx,
    )
    assert comp_res["completion"]["values"] == ["v1"]

    await dispatcher.aclose()


@pytest.mark.parametrize(
    "bad_comp_params",
    [
        None,
        {"ref": "bad", "argument": {}},
        {"ref": {"type": "ref/prompt"}, "argument": {"name": "a", "value": ""}},
    ],
    ids=["none", "non_mapping_ref", "missing_prompt_name"],
)
async def test_proxy_dispatcher_complete_rejects_invalid_params(bad_comp_params: Any) -> None:
    """ProxyDispatcher.complete rejects missing or malformed completion reference parameters."""
    proxy = create_proxy_server(_RichAsyncClient(), name="gateway")
    core = proxy._composable_core
    dispatcher = cast("ProxyDispatcher", core._proxy_dispatcher)
    try:
        with pytest.raises(JSONRPCException) as comp_err:
            await dispatcher.complete(core, bad_comp_params, AgentContext())
        assert comp_err.value.error.code == INVALID_PARAMS
    finally:
        await dispatcher.aclose()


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


async def test_core_proxy_backend_calls_required_task_tool_inline() -> None:
    """_CoreProxyBackend.call_tool executes task_support='required' tools inline without mutating caller."""
    upstream = MCPServer("upstream-tasks")

    @upstream.tool(task_support="required")
    async def must_task(value: str) -> str:
        return f"inline:{value}"

    caller = AgentContext(metadata={"caller_tag": "keep"})
    backend = _CoreProxyBackend(upstream.core, server=upstream)
    reply = await backend.call_tool("must_task", {"value": "ok"}, caller)
    assert reply["isError"] is False
    assert reply["content"][0]["text"] == "inline:ok"
    assert "task" not in reply
    assert "_mcp_run_inline" not in caller.metadata
    await upstream.core.aclose()


async def test_core_proxy_normalizes_nested_raw_in_struct_and_snapshots_mounts_on_add_mount() -> None:
    """_CoreProxyBackend normalizes msgspec.Raw nested inside Structs and ProxyDispatcher snapshots mounts."""

    class _Envelope(msgspec.Struct, frozen=True):
        label: str
        payload: msgspec.Raw

    class _StructCore:
        config = MCPConfig(server_name="struct-core")
        registry = MCPServer("struct-reg").registry

        async def _dispatch_request(self, _req: Any, _ctx: AgentContext, *, stateless: bool = False) -> dict[str, Any]:
            _ = stateless
            return {"jsonrpc": "2.0", "id": "1", "result": _Envelope(label="ok", payload=msgspec.Raw(b'{"n":7}'))}

    backend = _CoreProxyBackend(cast("Any", _StructCore()))
    normalized = await backend._rpc("custom/get", {}, AgentContext())
    assert normalized == {"label": "ok", "payload": {"n": 7}}

    entered = asyncio.Event()
    release = asyncio.Event()

    class _SlowBackend:
        def __init__(self, tool_name: str, *, gate: bool = False) -> None:
            self._tool_name = tool_name
            self._gate = gate

        async def list_tools(self, _context: AgentContext | None) -> list[dict[str, Any]]:
            if self._gate:
                entered.set()
                await release.wait()
            return [{"name": self._tool_name, "inputSchema": {"type": "object"}}]

        def get_item_tags(self, _kind: Any, _key: str, _item: Mapping[str, Any] | None = None) -> frozenset[str]:
            return frozenset()

        async def aclose(self) -> None:
            return None

    host = MCPServer("snap-host")
    dispatcher = ProxyDispatcher((ProxyMount(cast("Any", _SlowBackend("first", gate=True)), namespace="a"),))
    host._composable_core.attach_proxy_dispatcher(dispatcher)

    list_task = asyncio.create_task(dispatcher.list_tools(host._composable_core, {}, AgentContext()))
    await asyncio.wait_for(entered.wait(), timeout=2.0)
    dispatcher.add_mount(ProxyMount(cast("Any", _SlowBackend("second")), namespace="b"))
    release.set()

    first_res = await asyncio.wait_for(list_task, timeout=2.0)
    assert [item["name"] for item in first_res["tools"]] == ["a_first"]

    second_res = await dispatcher.list_tools(host._composable_core, {}, AgentContext())
    assert [item["name"] for item in second_res["tools"]] == ["a_first", "b_second"]
