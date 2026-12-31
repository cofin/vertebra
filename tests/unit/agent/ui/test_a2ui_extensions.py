"""Unit tests for A2UI v1.0 MCP and A2A protocol extensions coexisting with SEP-1865."""

from typing import Any

import pytest

from vertebra.agent.a2a.config import A2AConfig
from vertebra.agent.a2a.models import A2ASendOptions, AgentCapabilities, AgentCard, Message, TaskStatus, TextPart
from vertebra.agent.a2a.service import A2AService
from vertebra.agent.a2a.signing import AgentCardSigner
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp.context import MCPContext
from vertebra.agent.mcp.models import (
    CAPABILITY_REQUIRED,
    MCP_PROTOCOL_VERSION,
    MCP_SESSION_PROTOCOL_VERSION,
    UI_EXTENSION,
    UI_MIME_TYPE,
    MCPConfig,
    MCPHttpRequest,
    ResourceEntry,
)
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.ui import (
    A2UI_A2A_EXTENSION,
    A2UI_BASIC_CATALOG_ID,
    A2UI_DEFAULT_CATALOG_ID,
    A2UI_MCP_EXTENSION,
    A2UI_MIME_TYPE,
    A2UI_RENDERER_DATA_MODEL_KEY,
    A2UI_STANDARD_CATALOG_IDS,
    A2UI_URI_PREFIX,
    A2AAgentExtension,
    Card,
    ExtendedAgentCapabilities,
    Surface,
    Text,
    a2ui_artifact,
    a2ui_data_part,
    get_renderer_data_model,
    supports_a2ui_capability,
    validate_a2ui_peer_settings,
    with_a2ui_capabilities,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json_bytes


async def _stateless_rpc(
    core: MCPCore,
    method: str,
    params: dict[str, Any],
    *,
    client_capabilities: dict[str, Any] | None = None,
    context: AgentContext | None = None,
) -> tuple[int, dict[str, Any]]:
    headers = {
        "Accept": "application/json, text/event-stream",
        "Content-Type": "application/json",
        "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
        "Mcp-Method": method,
    }
    if method == "tools/call":
        headers["Mcp-Name"] = str(params["name"])
    elif method == "resources/read":
        headers["Mcp-Name"] = str(params["uri"])

    merged_meta = dict(params.get("_meta") or {})
    merged_meta["io.modelcontextprotocol/protocolVersion"] = MCP_PROTOCOL_VERSION
    merged_meta["io.modelcontextprotocol/clientCapabilities"] = client_capabilities or {}

    payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": method,
        "params": {**params, "_meta": merged_meta},
    }
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers=headers,
            body=encode_json_bytes(payload),
            context=context or AgentContext(identity=CallerIdentity(user_id="alice")),
        )
    )
    return resp.status, dict(decode_json(resp.body))


async def _init_session(
    core: MCPCore,
    *,
    capabilities: dict[str, Any] | None = None,
    context: AgentContext | None = None,
) -> tuple[str, dict[str, Any]]:
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={
                "Content-Type": "application/json",
                "MCP-Protocol-Version": MCP_SESSION_PROTOCOL_VERSION,
            },
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": MCP_SESSION_PROTOCOL_VERSION,
                        "capabilities": capabilities or {},
                        "clientInfo": {"name": "a2ui-client", "version": "1.0"},
                    },
                }
            ),
            context=context or AgentContext(identity=CallerIdentity(user_id="alice")),
        )
    )
    assert resp.status == 200
    session_id = resp.headers["Mcp-Session-Id"]
    return session_id, dict(decode_json(resp.body))


async def _session_rpc(
    core: MCPCore,
    session_id: str,
    method: str,
    params: dict[str, Any],
    *,
    context: AgentContext | None = None,
) -> tuple[int, dict[str, Any]]:
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={
                "Content-Type": "application/json",
                "MCP-Protocol-Version": MCP_SESSION_PROTOCOL_VERSION,
                "Mcp-Session-Id": session_id,
            },
            body=encode_json_bytes({"jsonrpc": "2.0", "id": 2, "method": method, "params": params}),
            context=context or AgentContext(identity=CallerIdentity(user_id="alice")),
        )
    )
    return resp.status, dict(decode_json(resp.body))


def test_a2ui_constants_and_peer_capability_validation() -> None:
    """A2UI v1.0 wire constants match the specification and validate peer capability shapes."""
    assert A2UI_MCP_EXTENSION == "org.a2ui/ui"
    assert A2UI_MIME_TYPE == "application/a2ui+json"
    assert A2UI_A2A_EXTENSION == "https://a2ui.org/a2a-extension/a2ui/v1.0"
    assert A2UI_URI_PREFIX == "a2ui://"
    assert A2UI_DEFAULT_CATALOG_ID == "https://a2ui.org/catalogs/standard/v1.0"

    assert supports_a2ui_capability({"extensions": {A2UI_MCP_EXTENSION: {}}}) is True
    assert supports_a2ui_capability({"extensions": {A2UI_MCP_EXTENSION: {"mimeTypes": [A2UI_MIME_TYPE]}}}) is True
    assert (
        supports_a2ui_capability(
            {"extensions": {A2UI_MCP_EXTENSION: {"supportedCatalogIds": [A2UI_DEFAULT_CATALOG_ID]}}}
        )
        is True
    )
    assert (
        supports_a2ui_capability(
            {
                "extensions": {
                    A2UI_MCP_EXTENSION: {"rendererCapabilities": {"supportedCatalogIds": [A2UI_DEFAULT_CATALOG_ID]}}
                }
            }
        )
        is True
    )
    assert supports_a2ui_capability({"extensions": {A2UI_MCP_EXTENSION: {"mimeTypes": ["text/html"]}}}) is False
    assert supports_a2ui_capability({"extensions": {A2UI_MCP_EXTENSION: {"version": "2.0"}}}) is False
    assert supports_a2ui_capability({"extensions": {A2UI_MCP_EXTENSION: {"supportedCatalogIds": []}}}) is False
    assert supports_a2ui_capability({"extensions": {UI_EXTENSION: {"mimeTypes": [UI_MIME_TYPE]}}}) is False
    assert supports_a2ui_capability({}) is False


async def test_mcp_capability_negotiation_and_a2ui_resource_read() -> None:
    """MCP advertises org.a2ui/ui alongside SEP-1865 and serves a2ui:// application/a2ui+json resources."""
    core = MCPCore()
    surface = Surface(
        id="flight_card",
        root=Card(id="root", title="Flights", children=(Text(id="summary", text="2 nonstop options"),)),
    )
    core.registry.register_resource(
        ResourceEntry(
            uri="a2ui://flights/card",
            name="flights_a2ui",
            mimeType="application/a2ui+json",
            reader=surface.to_a2ui_json,
        )
    )
    core.registry.register_resource(
        ResourceEntry(
            uri="ui://flights/card",
            name="flights_sep",
            mimeType=UI_MIME_TYPE,
            reader=surface.to_sep1865_html,
        )
    )
    core.validate()

    disc_status, disc = await _stateless_rpc(core, "server/discover", {})
    assert disc_status == 200
    disc_exts = disc["result"]["capabilities"]["extensions"]
    assert UI_EXTENSION in disc_exts
    assert A2UI_MCP_EXTENSION in disc_exts
    assert disc_exts[A2UI_MCP_EXTENSION]["mimeTypes"] == [A2UI_MIME_TYPE]
    assert disc_exts[A2UI_MCP_EXTENSION]["supportedCatalogIds"] == [A2UI_DEFAULT_CATALOG_ID]

    _sid, init_body = await _init_session(
        core,
        capabilities={"extensions": {A2UI_MCP_EXTENSION: {"mimeTypes": [A2UI_MIME_TYPE]}}},
    )
    init_exts = init_body["result"]["capabilities"]["extensions"]
    assert UI_EXTENSION in init_exts
    assert A2UI_MCP_EXTENSION in init_exts

    read_status, read_body = await _stateless_rpc(
        core,
        "resources/read",
        {"uri": "a2ui://flights/card"},
        client_capabilities={"extensions": {A2UI_MCP_EXTENSION: {"mimeTypes": [A2UI_MIME_TYPE]}}},
    )
    assert read_status == 200
    content = read_body["result"]["contents"][0]
    assert content["uri"] == "a2ui://flights/card"
    assert content["mimeType"] == A2UI_MIME_TYPE
    messages = decode_json(content["text"])
    assert messages[0]["createSurface"]["surfaceId"] == "flight_card"
    assert messages[1]["updateComponents"]["surfaceId"] == "flight_card"

    bad_core = MCPCore()
    bad_core.registry.register_resource(
        ResourceEntry(uri="a2ui://bad/mime", name="bad", mimeType="text/plain", reader=lambda: "{}")
    )
    with pytest.raises(ImproperConfigurationError, match="application/a2ui\\+json"):
        bad_core.validate()

    await core.aclose()
    await bad_core.aclose()


@pytest.mark.parametrize(
    ("client_caps", "expect_sep", "expect_a2ui"),
    [
        ({}, False, False),
        ({"extensions": {UI_EXTENSION: {"mimeTypes": [UI_MIME_TYPE]}}}, True, False),
        ({"extensions": {A2UI_MCP_EXTENSION: {"mimeTypes": [A2UI_MIME_TYPE]}}}, False, True),
        (
            {
                "extensions": {
                    UI_EXTENSION: {"mimeTypes": [UI_MIME_TYPE]},
                    A2UI_MCP_EXTENSION: {"mimeTypes": [A2UI_MIME_TYPE]},
                }
            },
            True,
            True,
        ),
    ],
    ids=["plain", "sep1865-only", "a2ui-only", "dual-both"],
)
async def test_simultaneous_a2ui_and_sep1865_tool_meta_coexistence(
    client_caps: dict[str, Any],
    expect_sep: bool,
    expect_a2ui: bool,
) -> None:
    """Simultaneous _meta['org.a2ui/ui'] and _meta['ui'] coexist without overwriting either key."""
    core = MCPCore()
    core.registry.register_resource(
        ResourceEntry(uri="ui://dash/main", name="dash_html", mimeType=UI_MIME_TYPE, reader=lambda: "<html></html>")
    )
    core.registry.register_resource(
        ResourceEntry(uri="a2ui://dash/main", name="dash_a2ui", mimeType=A2UI_MIME_TYPE, reader=lambda: "[]")
    )

    @tool(
        name="open_dash",
        meta={
            "ui": {"resourceUri": "ui://dash/main"},
            A2UI_MCP_EXTENSION: {"resourceUri": "a2ui://dash/main", "surfaceId": "dash_main"},
            "com.example/keep": "preserved",
        },
    )
    def open_dash() -> str:
        return "Dashboard opened"

    core.registry.register_tool(open_dash)
    core.validate()

    status, body = await _stateless_rpc(core, "tools/list", {}, client_capabilities=client_caps)
    assert status == 200
    listed_tool = body["result"]["tools"][0]
    tool_meta = listed_tool["_meta"]
    assert tool_meta["com.example/keep"] == "preserved"
    assert ("ui" in tool_meta) is expect_sep
    assert (A2UI_MCP_EXTENSION in tool_meta) is expect_a2ui
    if expect_sep:
        assert tool_meta["ui"]["resourceUri"] == "ui://dash/main"
    if expect_a2ui:
        assert tool_meta[A2UI_MCP_EXTENSION]["resourceUri"] == "a2ui://dash/main"
        assert tool_meta[A2UI_MCP_EXTENSION]["surfaceId"] == "dash_main"

    await core.aclose()


@pytest.mark.parametrize("location", ["nested_meta", "direct_meta", "arguments"])
async def test_renderer_data_model_extraction_without_breaking_schema_validation(location: str) -> None:
    """A2UI rendererDataModel is exposed on AgentContext and MCPContext without failing tool schema checks."""
    core = MCPCore(config=MCPConfig(a2ui_enabled=True))
    captured: dict[str, Any] = {}

    @tool(name="book_flight")
    def book_flight(flight_id: str, ctx: MCPContext, **extra: Any) -> dict[str, Any]:
        captured["from_metadata"] = ctx.metadata.get(A2UI_RENDERER_DATA_MODEL_KEY)
        captured["from_helper"] = get_renderer_data_model(ctx)
        captured["extra"] = dict(extra)
        return {"booked": flight_id, "seat": (captured["from_helper"] or {}).get("seat")}

    core.registry.register_tool(book_flight)
    model_payload = {"seat": "14A", "passenger": {"name": "Ada"}}
    params: dict[str, Any] = {"name": "book_flight", "arguments": {"flight_id": "LH458"}}
    if location == "nested_meta":
        params["_meta"] = {A2UI_MCP_EXTENSION: {"rendererDataModel": model_payload}}
    elif location == "direct_meta":
        params["_meta"] = {"rendererDataModel": model_payload}
    else:
        params["arguments"] = {"flight_id": "LH458", "rendererDataModel": model_payload}

    a2ui_caps = {"extensions": {A2UI_MCP_EXTENSION: {"mimeTypes": [A2UI_MIME_TYPE]}}}
    caller = AgentContext(identity=CallerIdentity(user_id="ada"))
    status, body = await _stateless_rpc(core, "tools/call", params, client_capabilities=a2ui_caps, context=caller)
    assert status == 200
    assert "error" not in body
    assert body["result"]["structuredContent"] == {"booked": "LH458", "seat": "14A"}
    assert captured["from_metadata"] == model_payload
    assert captured["from_helper"] == model_payload
    assert "rendererDataModel" not in captured["extra"]
    assert A2UI_RENDERER_DATA_MODEL_KEY not in caller.metadata

    captured.clear()
    plain_status, plain_body = await _stateless_rpc(
        core,
        "tools/call",
        params,
        client_capabilities={},
    )
    assert plain_status == 200
    assert plain_body["result"]["structuredContent"] == {"booked": "LH458", "seat": None}
    assert captured["from_metadata"] is None
    assert captured["from_helper"] is None

    await core.aclose()


@pytest.mark.parametrize(
    "tool_name",
    ["a2ui_action", "a2ui_error", "a2ui_call_function", "a2ui_function_response"],
)
async def test_reserved_a2ui_tools_require_accepted_capability_across_both_mcp_eras(tool_name: str) -> None:
    """Reserved app-only a2ui_* tools reject non-A2UI peers with -32021 (2026-07-28) and -32602 (2025-11-25)."""
    core = MCPCore()

    @tool(name=tool_name)
    def reserved_handler(action: str = "click") -> str:
        return f"handled:{tool_name}:{action}"

    core.registry.register_tool(reserved_handler)

    stateless_status, stateless_err = await _stateless_rpc(
        core,
        "tools/call",
        {"name": tool_name, "arguments": {"action": "submit"}},
        client_capabilities={},
    )
    assert stateless_status == 400
    assert stateless_err["error"]["code"] == CAPABILITY_REQUIRED
    assert A2UI_MCP_EXTENSION in stateless_err["error"]["data"]["requiredCapabilities"]["extensions"]

    plain_sid, _ = await _init_session(core, capabilities={})
    session_status, session_err = await _session_rpc(
        core,
        plain_sid,
        "tools/call",
        {"name": tool_name, "arguments": {"action": "submit"}},
    )
    assert session_status == 200
    assert session_err["error"]["code"] == -32602

    plain_list_status, plain_list = await _stateless_rpc(core, "tools/list", {}, client_capabilities={})
    assert plain_list_status == 200
    assert tool_name not in [item["name"] for item in plain_list["result"]["tools"]]

    a2ui_caps = {"extensions": {A2UI_MCP_EXTENSION: {"mimeTypes": [A2UI_MIME_TYPE]}}}
    ok_list_status, ok_list = await _stateless_rpc(core, "tools/list", {}, client_capabilities=a2ui_caps)
    assert ok_list_status == 200
    assert tool_name in [item["name"] for item in ok_list["result"]["tools"]]

    ok_status, ok_body = await _stateless_rpc(
        core,
        "tools/call",
        {"name": tool_name, "arguments": {"action": "submit"}},
        client_capabilities=a2ui_caps,
    )
    assert ok_status == 200
    assert ok_body["result"]["content"][0]["text"] == f"handled:{tool_name}:submit"

    model_ctx = AgentContext(identity=CallerIdentity(user_id="alice"), metadata={"mcp_app_audience": "model"})
    model_status, model_list = await _stateless_rpc(
        core, "tools/list", {}, client_capabilities=a2ui_caps, context=model_ctx
    )
    assert model_status == 200
    assert tool_name not in [item["name"] for item in model_list["result"]["tools"]]

    a2ui_sid, _ = await _init_session(core, capabilities=a2ui_caps)
    ok_sess_status, ok_sess_body = await _session_rpc(
        core,
        a2ui_sid,
        "tools/call",
        {"name": tool_name, "arguments": {"action": "go"}},
    )
    assert ok_sess_status == 200
    assert ok_sess_body["result"]["content"][0]["text"] == f"handled:{tool_name}:go"

    await core.aclose()


async def test_a2a_agent_card_extension_and_a2ui_datapart_emission() -> None:
    """A2AService advertises A2UI v1.0 in AgentCard.capabilities.extensions and emits application/a2ui+json DataParts."""
    base_card = AgentCard(name="TravelAgent", description="Flight booking agent")

    default_service = A2AService(config=A2AConfig(agent_card=base_card))
    default_resolved = default_service.resolve_agent_card(base_url="https://agents.example.test")
    assert default_resolved is not None
    assert "extensions" not in default_resolved.to_dict()["capabilities"]

    captured_meta: dict[str, Any] = {}
    surface = Surface(
        id="itinerary",
        root=Card(id="root", title="Itinerary", children=(Text(id="leg", text="SFO -> LHR"),)),
        data_model={"flight": "BA286"},
    )

    async def executor(message: Message, context_id: str | None, task_id: str) -> tuple[TaskStatus, tuple[Any, ...]]:
        _ = message, context_id, task_id
        ctx = AgentContext.current()
        if ctx is not None:
            captured_meta["model"] = ctx.metadata.get(A2UI_RENDERER_DATA_MODEL_KEY)
        artifact = a2ui_artifact(surface, artifact_id="ui-itinerary", name="Itinerary Surface")
        return TaskStatus(state="completed"), (artifact,)

    a2ui_service = A2AService(
        config=A2AConfig(
            agent_card=base_card,
            base_url="https://agents.example.test",
            card_secret="test-signing-secret-at-least-32-bytes",
        ),
        executor=executor,
        a2ui_enabled=True,
        a2ui_catalog_ids=(A2UI_DEFAULT_CATALOG_ID,),
        a2ui_accept_inline_catalogs=True,
    )
    try:
        resolved_card = a2ui_service.resolve_agent_card()
        assert resolved_card is not None
        assert AgentCardSigner.verify(resolved_card, "test-signing-secret-at-least-32-bytes") is True

        card_dict = resolved_card.to_dict()
        extensions = card_dict["capabilities"]["extensions"]
        assert len(extensions) == 1
        assert extensions[0]["uri"] == A2UI_A2A_EXTENSION
        assert extensions[0]["params"]["supportedCatalogIds"] == [A2UI_DEFAULT_CATALOG_ID]
        assert extensions[0]["params"]["acceptInlineCatalogs"] is True
        assert A2UI_MIME_TYPE in card_dict["defaultOutputModes"]

        single_part = a2ui_data_part(surface)
        assert single_part.media_type == A2UI_MIME_TYPE
        assert single_part.metadata == {"mimeType": A2UI_MIME_TYPE}
        assert isinstance(single_part.data, list)
        assert single_part.data[0]["createSurface"]["surfaceId"] == "itinerary"

        task = await a2ui_service.send_message(
            Message(
                message_id="msg-a2ui-1",
                role="user",
                parts=(TextPart(text="Show my flight"),),
                metadata={"a2uiRendererDataModel": {"currency": "USD"}},
            ),
            options=A2ASendOptions(),
        )
        assert task.status.state == "completed"
        assert captured_meta["model"] == {"currency": "USD"}
        assert len(task.artifacts) == 1
        emitted_artifact = task.artifacts[0]
        assert emitted_artifact.artifact_id == "ui-itinerary"
        assert emitted_artifact.extensions == (A2UI_A2A_EXTENSION,)
        assert len(emitted_artifact.parts) == 3
        for part in emitted_artifact.parts:
            assert part.kind == "data"
            assert part.media_type == A2UI_MIME_TYPE
            assert part.metadata is not None
            assert part.metadata["mimeType"] == A2UI_MIME_TYPE
    finally:
        await default_service.aclose()
        await a2ui_service.aclose()


@pytest.mark.parametrize(
    ("settings", "expected"),
    [
        ({"supportedCatalogIds": [A2UI_DEFAULT_CATALOG_ID]}, True),
        ({"supportedCatalogIds": [A2UI_BASIC_CATALOG_ID]}, True),
        ({"supportedCatalogIds": ["org.a2ui/basic/v1.0"]}, True),
        ({"supportedCatalogIds": ["https://custom.example/catalog/v1.json"]}, True),
        ({"supportedCatalogIds": [], "acceptInlineCatalogs": True}, True),
        ({"supportedCatalogIds": []}, False),
        ({"supportedCatalogIds": ["not-a-uri"]}, False),
        ({"supportedCatalogIds": ["   "]}, False),
        ({"supportedCatalogIds": ["javascript:alert(1)"]}, False),
        ({"supportedCatalogIds": [A2UI_DEFAULT_CATALOG_ID], "acceptInlineCatalogs": "false"}, False),
    ],
)
def test_a2ui_catalog_ids_and_peer_settings_validation(settings: dict[str, Any], expected: bool) -> None:
    """Standard catalog constants are unified and peer catalog settings validate URIs and inline toggles."""
    assert A2UI_DEFAULT_CATALOG_ID in A2UI_STANDARD_CATALOG_IDS
    assert A2UI_BASIC_CATALOG_ID in A2UI_STANDARD_CATALOG_IDS
    assert validate_a2ui_peer_settings(settings) is expected


def test_with_a2ui_capabilities_replaces_existing_a2ui_extension() -> None:
    """with_a2ui_capabilities updates existing A2UI extensions with explicit overrides while keeping others."""
    other_ext = A2AAgentExtension(uri="https://example.test/ext/v1", description="Other", required=False)
    stale_a2ui = A2AAgentExtension(
        uri=A2UI_A2A_EXTENSION,
        description="Stale",
        required=False,
        params={"supportedCatalogIds": [A2UI_DEFAULT_CATALOG_ID], "acceptInlineCatalogs": False},
    )
    existing = ExtendedAgentCapabilities(
        streaming=True,
        push_notifications=True,
        extended_card=False,
        extensions=(other_ext, stale_a2ui),
    )

    updated = with_a2ui_capabilities(
        existing,
        catalog_ids=(A2UI_BASIC_CATALOG_ID, "https://custom.example/catalog.json"),
        accept_inline_catalogs=True,
        required=True,
    )
    assert updated.streaming is True
    assert updated.push_notifications is True
    assert len(updated.extensions) == 2
    assert updated.extensions[0] == other_ext
    replaced = updated.extensions[1]
    assert replaced.uri == A2UI_A2A_EXTENSION
    assert replaced.required is True
    assert replaced.params == {
        "supportedCatalogIds": [A2UI_BASIC_CATALOG_ID, "https://custom.example/catalog.json"],
        "acceptInlineCatalogs": True,
    }

    plain_updated = with_a2ui_capabilities(
        AgentCapabilities(streaming=False, push_notifications=False, extended_card=True),
        catalog_ids=(A2UI_BASIC_CATALOG_ID,),
        accept_inline_catalogs=False,
        required=True,
    )
    assert plain_updated.extended_card is True
    assert len(plain_updated.extensions) == 1
    assert plain_updated.extensions[0].params == {
        "supportedCatalogIds": [A2UI_BASIC_CATALOG_ID],
        "acceptInlineCatalogs": False,
    }


def test_a2ui_artifact_forwards_metadata_and_pins_mime_type() -> None:
    """a2ui_artifact forwards caller metadata to inner DataParts and prevents mimeType spoofing."""
    surface = Surface(
        id="meta_surface",
        root=Card(id="root", title="Meta", children=(Text(id="note", text="hello"),)),
        data_model={"ok": True},
    )
    artifact = a2ui_artifact(
        surface,
        artifact_id="art-meta",
        metadata={"mimeType": "text/html", "traceId": "trace-42", "surfaceVersion": 2},
    )
    assert artifact.metadata == {
        "mimeType": A2UI_MIME_TYPE,
        "traceId": "trace-42",
        "surfaceVersion": 2,
    }
    assert len(artifact.parts) == 3
    for part in artifact.parts:
        assert part.media_type == A2UI_MIME_TYPE
        assert part.metadata == {
            "mimeType": A2UI_MIME_TYPE,
            "traceId": "trace-42",
            "surfaceVersion": 2,
        }


def test_t09_typed_payloads_exact_reserved_names_and_resource_uris() -> None:
    """Typed msgspec payloads match mappings, custom prefixed tools are not reserved, and URIs are validated."""
    import msgspec

    from vertebra.agent.core.schema import extract_a2ui_resource_uris as shared_extract
    from vertebra.agent.ui.a2ui import (
        extract_a2a_a2ui_metadata,
        extract_a2ui_resource_uris,
        extract_renderer_data_model,
        is_reserved_a2ui_tool,
    )

    class _A2UIMetaStruct(msgspec.Struct, rename="camel"):
        resource_uri: str | None = None
        resource_uris: list[str] | None = None

    class _ToolMetaStruct(msgspec.Struct):
        a2ui: _A2UIMetaStruct | None = msgspec.field(name=A2UI_MCP_EXTENSION, default=None)

    class _RendererParamsStruct(msgspec.Struct, rename="camel"):
        meta: dict[str, Any] = msgspec.field(name="_meta")

    class _A2AMetaStruct(msgspec.Struct, rename="camel"):
        a2ui_renderer_capabilities: dict[str, Any] | None = None
        a2ui_renderer_data_model: dict[str, Any] | None = None

    assert extract_a2ui_resource_uris is shared_extract
    assert is_reserved_a2ui_tool("a2ui_action") is True
    assert is_reserved_a2ui_tool("a2ui_error") is True
    assert is_reserved_a2ui_tool("a2ui_call_function") is True
    assert is_reserved_a2ui_tool("a2ui_function_response") is True
    assert is_reserved_a2ui_tool("a2ui_report") is False

    typed_meta = _ToolMetaStruct(
        a2ui=_A2UIMetaStruct(
            resource_uri="a2ui://dash/main",
            resource_uris=["a2ui://dash/main", "a2ui://dash/detail"],
        )
    )
    assert extract_a2ui_resource_uris(typed_meta) == ("a2ui://dash/main", "a2ui://dash/detail")
    assert extract_a2ui_resource_uris({A2UI_MCP_EXTENSION: "a2ui://scalar/view"}) == ("a2ui://scalar/view",)
    assert extract_a2ui_resource_uris(
        {"org.a2ui/resourceUri": "a2ui://flat/one", "a2ui/resourceUri": "a2ui://flat/two"}
    ) == (
        "a2ui://flat/one",
        "a2ui://flat/two",
    )
    assert extract_a2ui_resource_uris(None) == ()

    with pytest.raises(ValueError):
        extract_a2ui_resource_uris({A2UI_MCP_EXTENSION: {"resourceUris": "a2ui://not-a-list"}})
    with pytest.raises(ValueError):
        extract_a2ui_resource_uris({A2UI_MCP_EXTENSION: {"resourceUris": ["a2ui://ok", "https://bad.example"]}})
    with pytest.raises(ValueError):
        extract_a2ui_resource_uris({A2UI_MCP_EXTENSION: {"resourceUri": "a2ui://has space"}})

    model, from_args = extract_renderer_data_model(
        _RendererParamsStruct(meta={A2UI_MCP_EXTENSION: {"rendererDataModel": {"k": 1}}})
    )
    assert model == {"k": 1}
    assert from_args is False

    caps, a2a_model = extract_a2a_a2ui_metadata(
        _A2AMetaStruct(a2ui_renderer_capabilities={"version": "1.0"}, a2ui_renderer_data_model={"x": 2})
    )
    assert caps == {"version": "1.0"}
    assert a2a_model == {"x": 2}

    assert validate_a2ui_peer_settings({"supportedCatalogIds": ["urn:example:catalog:v1"]}) is True
    assert validate_a2ui_peer_settings({"supportedCatalogIds": ["https://[bad-authority/cat"]}) is False
    assert validate_a2ui_peer_settings({"supportedCatalogIds": ["https://example.com:notaport/cat"]}) is False


async def test_t10_t11_exact_tool_visibility_and_full_a2ui_link_validation() -> None:
    """Custom a2ui_report works unnegotiated; reserved tools require negotiation; all A2UI URIs are validated."""
    from vertebra.agent.core.schema import Tool
    from vertebra.agent.mcp.registry import ToolRegistry
    from vertebra.agent.mcp.registry.catalog import has_a2ui_surface_for, mcp_tool_visible_for, validate_ui_links_for
    from vertebra.agent.mcp.validator import validate_mcp_readiness
    from vertebra.typing import ImproperConfigurationError

    registry = ToolRegistry()

    async def a2ui_report(topic: str) -> str:
        return f"report:{topic}"

    async def a2ui_action(name: str) -> str:
        return f"action:{name}"

    registry.register_tool(Tool(a2ui_report, name="a2ui_report"))
    assert has_a2ui_surface_for(registry) is False
    report_spec = registry.get_spec("a2ui_report")
    assert report_spec is not None
    assert mcp_tool_visible_for(report_spec, apps_enabled=False, audience="model", a2ui_enabled=False) is True

    core = MCPCore(registry=registry)
    _, listed = await _stateless_rpc(core, "tools/list", {})
    assert [t["name"] for t in listed["result"]["tools"]] == ["a2ui_report"]

    _, called = await _stateless_rpc(core, "tools/call", {"name": "a2ui_report", "arguments": {"topic": "q1"}})
    assert "error" not in called

    registry.register_tool(Tool(a2ui_action, name="a2ui_action"))
    assert has_a2ui_surface_for(registry) is True
    action_spec = registry.get_spec("a2ui_action")
    assert action_spec is not None
    assert mcp_tool_visible_for(action_spec, apps_enabled=False, audience="model", a2ui_enabled=True) is False
    assert mcp_tool_visible_for(action_spec, apps_enabled=False, audience="app", a2ui_enabled=False) is False
    assert mcp_tool_visible_for(action_spec, apps_enabled=False, audience="app", a2ui_enabled=True) is True

    _, unnegotiated = await _stateless_rpc(core, "tools/call", {"name": "a2ui_action", "arguments": {"name": "go"}})
    assert "error" in unnegotiated

    scalar_registry = ToolRegistry()

    async def scalar_tool() -> str:
        return "ok"

    scalar_registry.register_tool(
        Tool(scalar_tool, name="scalar_tool", meta={A2UI_MCP_EXTENSION: "a2ui://views/scalar"})
    )
    assert has_a2ui_surface_for(scalar_registry) is True

    from vertebra.agent.mcp.models import ResourceTemplateEntry

    link_registry = ToolRegistry()
    link_registry.register_resource(
        ResourceEntry(uri="a2ui://views/static", name="static", mimeType=A2UI_MIME_TYPE, reader=lambda: "{}")
    )
    link_registry.register_resource_template(
        ResourceTemplateEntry(
            uriTemplate="a2ui://views/items/{item_id}",
            name="items",
            mimeType=A2UI_MIME_TYPE,
            reader=lambda item_id: "{}",
        )
    )
    link_registry.register_tool(
        Tool(
            scalar_tool,
            name="mixed_ok",
            meta={
                A2UI_MCP_EXTENSION: {
                    "resourceUri": "a2ui://views/static",
                    "resourceUris": ["a2ui://views/static", "a2ui://views/items/42"],
                }
            },
        )
    )
    validate_ui_links_for(link_registry)
    ok_report = validate_mcp_readiness(MCPCore(registry=link_registry))
    assert not [f for f in ok_report.findings if f.code.startswith("a2ui.")]

    missing_second = ToolRegistry()
    missing_second.register_resource(
        ResourceEntry(uri="a2ui://views/static", name="static", mimeType=A2UI_MIME_TYPE, reader=lambda: "{}")
    )
    missing_second.register_tool(
        Tool(
            scalar_tool,
            name="missing_second",
            meta={A2UI_MCP_EXTENSION: {"resourceUris": ["a2ui://views/static", "a2ui://views/missing"]}},
        )
    )
    with pytest.raises(ImproperConfigurationError, match="missing"):
        validate_ui_links_for(missing_second)
    missing_report = validate_mcp_readiness(MCPCore(registry=missing_second))
    assert any(f.code == "a2ui.missing_resource" for f in missing_report.findings)

    malformed_reg = ToolRegistry()
    malformed_reg.register_tool(
        Tool(
            scalar_tool,
            name="malformed_links",
            meta={A2UI_MCP_EXTENSION: {"resourceUris": ["a2ui://views/static", "http://bad.example"]}},
        )
    )
    with pytest.raises(ImproperConfigurationError):
        validate_ui_links_for(malformed_reg)
    malformed_report = validate_mcp_readiness(MCPCore(registry=malformed_reg))
    assert any(f.code == "a2ui.invalid_resource_uri" for f in malformed_report.findings)
