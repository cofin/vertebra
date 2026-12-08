"""Public MCP extension registry and Apps capability contracts."""

from collections.abc import Mapping
from typing import Any

import pytest

from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.guards import RequireRoles
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp import MCPCore
from vertebra.agent.mcp.extensions import ExtensionBinding, ExtensionMethod, MCPExtensionRegistry
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, UI_EXTENSION, UI_MIME_TYPE, MCPHttpRequest, ResourceEntry
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.utils.serializers import decode_json, encode_json_bytes

TEST_EXTENSION = "com.example/policy"


async def inspect_request(params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
    """Return input and verified identity from the transport adapter."""
    return {"caller": context.identity.user_id, "value": params.get("value")}


@pytest.mark.anyio
async def test_binding_is_frozen_and_negotiates_per_request() -> None:
    """Use only the declared revision, methods and current caller's peer settings."""
    advertised: dict[str, Any] = {"revision": "2026-07-28", "features": {"poll": ["visible"]}}
    methods: dict[str, ExtensionMethod] = {"example/inspect": inspect_request}
    binding = ExtensionBinding(
        identifier=TEST_EXTENSION,
        revision="2026-07-28",
        source="https://example.com/spec/2026-07-28",
        advertised_settings=advertised,
        methods=methods,
        experimental=True,
    )
    registry = MCPExtensionRegistry().with_binding(binding)
    advertised["features"]["poll"].append("mutated")
    methods.clear()
    view = registry.advertised_capabilities(MCP_PROTOCOL_VERSION)
    assert view[TEST_EXTENSION]["features"] == {"poll": ["visible"]}
    view[TEST_EXTENSION]["features"]["poll"].append("mutated-again")
    assert registry.advertised_capabilities(MCP_PROTOCOL_VERSION)[TEST_EXTENSION]["features"] == {"poll": ["visible"]}
    assert registry.advertised_capabilities("2025-11-25") == {}
    assert registry.resolve_method("example/inspect", MCP_PROTOCOL_VERSION, {}) is None
    assert (
        registry.resolve_method(
            "example/inspect", MCP_PROTOCOL_VERSION, {"extensions": {TEST_EXTENSION: {"revision": "later"}}}
        )
        is None
    )
    handler = registry.resolve_method(
        "example/inspect", MCP_PROTOCOL_VERSION, {"extensions": {TEST_EXTENSION: {"revision": "2026-07-28"}}}
    )
    assert handler is inspect_request
    assert await inspect_request({"value": 42}, AgentContext()) == {"caller": None, "value": 42}


def test_rejects_core_collisions_and_metadata_only_experiments() -> None:
    """Reject adapter registrations that would shadow native operations or only advertise a draft."""

    def create(
        *, identifier: str = TEST_EXTENSION, methods: Mapping[str, Any], experimental: bool = False
    ) -> ExtensionBinding:
        return ExtensionBinding(
            identifier=identifier,
            revision="2026-07-28",
            source="https://example.com/spec/2026-07-28",
            methods=methods,
            experimental=experimental,
        )

    with pytest.raises(ValueError, match="core"):
        create(methods={"tools/call": inspect_request})
    with pytest.raises(ValueError, match="implementation"):
        create(experimental=True, methods={})
    binding = create(methods={"example/inspect": inspect_request})
    registry = MCPExtensionRegistry().with_binding(binding)
    with pytest.raises(ValueError, match="identifier"):
        registry.with_binding(binding)
    with pytest.raises(ValueError, match="method"):
        registry.with_binding(create(identifier="com.example/second", methods={"example/inspect": inspect_request}))
    assert registry.reserved_capability_id(UI_EXTENSION)


def test_apps_tools_use_negotiated_canonical_metadata_and_keep_text_fallback() -> None:
    """Project Apps metadata when a peer can render it and enforce a common visibility policy."""
    registry = ToolRegistry()
    assert registry.apps_binding() is None
    assert registry.apps_binding((UI_MIME_TYPE,)) is not None
    registry.register_resource(
        ResourceEntry(uri="ui://dashboard/main", name="dashboard", mimeType="text/html; profile=mcp-app")
    )

    @tool(
        meta={"ui/resourceUri": "ui://dashboard/main", "com.example/trace": True},
    )
    def open_dashboard() -> str:
        return "Dashboard is available"

    @tool(
        meta={"ui": {"resourceUri": "ui://dashboard/main", "visibility": ["app"]}},
    )
    def refresh_dashboard() -> str:
        return "Dashboard was refreshed"

    standard = registry.register_tool(open_dashboard).spec
    app_only = registry.register_tool(refresh_dashboard).spec
    registry.validate_ui_links()
    resource = registry.get_resource("ui://dashboard/main")
    assert resource is not None and resource.mimeType == UI_MIME_TYPE
    binding = registry.apps_binding()
    assert binding is not None
    extensions = MCPExtensionRegistry().with_binding(binding)
    assert extensions.advertised_capabilities(MCP_PROTOCOL_VERSION) == {UI_EXTENSION: {"mimeTypes": [UI_MIME_TYPE]}}
    assert not extensions.active_bindings(MCP_PROTOCOL_VERSION, {"extensions": {UI_EXTENSION: {}}})
    assert not extensions.active_bindings(
        MCP_PROTOCOL_VERSION, {"extensions": {UI_EXTENSION: {"mimeTypes": ["text/html"]}}}
    )
    assert extensions.active_bindings(
        MCP_PROTOCOL_VERSION, {"extensions": {UI_EXTENSION: {"mimeTypes": [UI_MIME_TYPE]}}}
    ) == (binding,)
    assert extensions.active_bindings("2025-11-25", {"extensions": {UI_EXTENSION: {}}}) == (binding,)
    assert registry.apps_binding(()) is None

    assert registry.project_mcp_tool(standard, apps_enabled=False)["_meta"] == {"com.example/trace": True}
    assert registry.project_mcp_tool(standard, apps_enabled=True)["_meta"] == {
        "ui": {"resourceUri": "ui://dashboard/main"},
        "com.example/trace": True,
    }
    assert registry.mcp_tool_visible(standard, apps_enabled=False)
    assert not registry.mcp_tool_visible(app_only, apps_enabled=False)
    assert registry.mcp_tool_visible(app_only, apps_enabled=True)
    assert not registry.mcp_tool_visible(app_only, apps_enabled=True, audience="model")
    assert registry.mcp_tool_visible(app_only, apps_enabled=True, audience="app")


async def rpc(
    core: MCPCore,
    method: str,
    params: dict[str, Any],
    client_capabilities: dict[str, Any],
    context: AgentContext,
) -> dict[str, Any]:
    """Send an official stateless MCP request to the native transport."""
    headers = {
        "Accept": "application/json, text/event-stream",
        "Content-Type": "application/json",
        "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
        "Mcp-Method": method,
    }
    if method in {"tools/call", "resources/read"}:
        headers["Mcp-Name"] = params["name" if method == "tools/call" else "uri"]
    request = MCPHttpRequest(
        method="POST",
        path="/mcp",
        body=encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": method,
                "params": {
                    **params,
                    "_meta": {
                        "io.modelcontextprotocol/protocolVersion": MCP_PROTOCOL_VERSION,
                        "io.modelcontextprotocol/clientCapabilities": client_capabilities,
                    },
                },
            }
        ),
        headers=headers,
        context=context,
    )
    response = await core.handle(request)
    return dict(decode_json(response.body))


@pytest.mark.anyio
async def test_native_apps_tools_list_and_dispatch_share_policy_and_guards() -> None:
    """Negotiate Apps per request and retain native tool authorization."""
    core = MCPCore()
    core.registry.register_resource(
        ResourceEntry(
            uri="ui://dashboard/main",
            name="dashboard",
            mimeType=UI_MIME_TYPE,
            reader=lambda: "<!doctype html><html><title>Dashboard</title></html>",
        )
    )
    calls = 0

    @tool(meta={"ui": {"resourceUri": "ui://dashboard/main"}})
    def open_dashboard() -> str:
        return "Dashboard is available"

    @tool(
        guards=(RequireRoles("editor"),),
        meta={"ui": {"resourceUri": "ui://dashboard/main", "visibility": ["app"]}},
    )
    def refresh_dashboard() -> str:
        nonlocal calls
        calls += 1
        return "Dashboard was refreshed"

    core.registry.register_tool(open_dashboard)
    core.registry.register_tool(refresh_dashboard)
    core.validate()
    peer = {"extensions": {UI_EXTENSION: {"mimeTypes": [UI_MIME_TYPE]}}}
    editor = AgentContext(identity=CallerIdentity(user_id="alice", roles=("editor",)))
    model = editor.fork()
    model.metadata["mcp_app_audience"] = "model"
    guest = AgentContext(identity=CallerIdentity(user_id="guest"))
    fallback = (await rpc(core, "tools/list", {}, {}, editor))["result"]["tools"]
    assert [item["name"] for item in fallback] == ["open_dashboard"]
    assert "ui" not in fallback[0].get("_meta", {})
    listed = (await rpc(core, "tools/list", {}, peer, editor))["result"]["tools"]
    assert [item["name"] for item in listed] == ["open_dashboard", "refresh_dashboard"]
    assert listed[1]["_meta"]["ui"]["resourceUri"] == "ui://dashboard/main"
    assert len((await rpc(core, "tools/list", {}, peer, model))["result"]["tools"]) == 1

    call = {"name": "refresh_dashboard"}
    assert "error" in await rpc(core, "tools/call", call, {}, editor)
    assert "error" in await rpc(core, "tools/call", call, peer, model)
    assert "error" in await rpc(core, "tools/call", call, peer, guest)
    assert calls == 0
    allowed = await rpc(core, "tools/call", call, peer, editor)
    assert allowed["result"]["content"][0]["text"] == "Dashboard was refreshed"
    assert calls == 1
    resource = await rpc(core, "resources/read", {"uri": "ui://dashboard/main"}, peer, editor)
    assert resource["result"]["contents"][0]["mimeType"] == UI_MIME_TYPE
    await core.aclose()


@pytest.mark.anyio
async def test_native_dispatch_uses_only_the_current_peers_extension_admission() -> None:
    """Expose an installed adapter and require its exact revision on every call."""
    core = MCPCore()
    binding = ExtensionBinding(
        identifier=TEST_EXTENSION,
        revision="2026-07-28",
        source="https://example.com/spec/2026-07-28",
        methods={"example/inspect": inspect_request},
        experimental=True,
    )
    core.register_binding(binding)
    with pytest.raises(ValueError, match="reserved|binding"):
        core.register_extension(UI_EXTENSION, {"mimeTypes": [UI_MIME_TYPE]})
    caller = AgentContext(identity=CallerIdentity(user_id="alice"))
    discovery = await rpc(core, "server/discover", {}, {}, caller)
    assert discovery["result"]["capabilities"]["extensions"][TEST_EXTENSION] == {"revision": "2026-07-28"}
    assert UI_EXTENSION not in discovery["result"]["capabilities"]["extensions"]
    assert "error" in await rpc(core, "example/inspect", {"value": 1}, {}, caller)
    unknown_revision = {"extensions": {TEST_EXTENSION: {"revision": "later"}}}
    assert "error" in await rpc(core, "example/inspect", {"value": 1}, unknown_revision, caller)
    known = {"extensions": {TEST_EXTENSION: {"revision": "2026-07-28"}}}
    allowed = await rpc(core, "example/inspect", {"value": 42}, known, caller)
    assert allowed["result"]["caller"] == "alice"
    assert allowed["result"]["value"] == 42
    assert "error" in await rpc(core, "example/inspect", {"value": 1}, {}, caller)
    await core.aclose()
