"""Unit tests for native msgspec dual Surface builder, UAX #31 ID validation, and SEP-1865 HTML fallback."""

import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import msgspec
import pytest

from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.mcp.models import (
    MCP_PROTOCOL_VERSION,
    UI_EXTENSION,
    UI_MIME_TYPE,
    MCPHttpRequest,
)
from vertebra.agent.mcp.server import MCPServer
from vertebra.agent.ui import (
    A2UI_DEFAULT_CATALOG_ID,
    A2UI_MCP_EXTENSION,
    A2UI_MIME_TYPE,
    Button,
    Card,
    Column,
    Form,
    FormField,
    Metric,
    Row,
    Surface,
    TabItem,
    Table,
    Tabs,
    Text,
    path_ref,
    resolve_binding,
    resolve_json_pointer,
    sanitize_url,
    validate_component_id,
)
from vertebra.utils.serializers import decode_json, encode_json_bytes


def test_surface_builder_emits_a2ui_v1_envelopes_for_all_ten_components() -> None:
    """All ten native msgspec UI primitives emit valid A2UI v1.0 create/update/delete envelopes."""
    surface = Surface(
        id="ops_dashboard",
        title="Operations Overview",
        send_data_model=True,
        theme={"accent": "#0969da"},
        data_model={
            "heading": "Live Cluster Metrics",
            "latency_ms": 14.2,
            "selected_region": "us-central1",
        },
        root=Card(
            id="main_card",
            title=path_ref("/heading"),
            subtitle="Real-time telemetry",
            children=(
                Row(
                    id="kpi_row",
                    gap="12px",
                    children=(
                        Metric(
                            id="latency_kpi",
                            label="P99 Latency",
                            value=path_ref("/latency_ms"),
                            unit="ms",
                            delta="-1.8ms",
                        ),
                        Column(
                            id="summary_col",
                            children=(
                                Text(id="status_text", text="All regions healthy", variant="subheading"),
                                Button(
                                    id="refresh_btn",
                                    label="Refresh",
                                    action="refresh_metrics",
                                    action_context={"region": path_ref("/selected_region")},
                                    href="https://status.example.test/live",
                                ),
                            ),
                        ),
                    ),
                ),
                Tabs(
                    id="detail_tabs",
                    active_tab=0,
                    tabs=(
                        TabItem(
                            id="nodes_tab",
                            label="Nodes",
                            content=Table(
                                id="nodes_table",
                                caption="Active Workers",
                                columns=("Node", "Status"),
                                rows=(("worker-1", "ready"), ("worker-2", "ready")),
                            ),
                        ),
                        TabItem(
                            id="actions_tab",
                            label="Actions",
                            content=Form(
                                id="scale_form",
                                action="scale_cluster",
                                submit_label="Apply Scale",
                                fields=(
                                    FormField(
                                        id="replicas_field",
                                        name="replicas",
                                        label="Replicas",
                                        field_type="number",
                                        value=4,
                                        required=True,
                                    ),
                                ),
                                children=(Text(id="scale_note", text="Applies immediately", variant="caption"),),
                            ),
                        ),
                    ),
                ),
            ),
        ),
    )

    assert isinstance(surface, msgspec.Struct)
    messages = surface.to_a2ui_messages()
    assert len(messages) == 3

    create_msg = messages[0]
    assert create_msg["version"] == "1.0"
    assert create_msg["createSurface"] == {
        "surfaceId": "ops_dashboard",
        "catalogId": A2UI_DEFAULT_CATALOG_ID,
        "rootId": "main_card",
        "sendDataModel": True,
        "theme": {"accent": "#0969da"},
    }

    update_msg = messages[1]
    assert update_msg["version"] == "1.0"
    assert update_msg["updateComponents"]["surfaceId"] == "ops_dashboard"
    assert update_msg["updateComponents"]["rootId"] == "main_card"
    by_id = {comp["id"]: comp for comp in update_msg["updateComponents"]["components"]}
    assert set(by_id.keys()) == {
        "main_card",
        "kpi_row",
        "latency_kpi",
        "summary_col",
        "status_text",
        "refresh_btn",
        "detail_tabs",
        "nodes_table",
        "scale_form",
        "scale_note",
    }
    assert by_id["main_card"]["component"] == "Card"
    assert by_id["main_card"]["title"] == {"@path": "/heading"}
    assert by_id["kpi_row"]["component"] == "Row"
    assert by_id["summary_col"]["component"] == "Column"
    assert by_id["status_text"]["component"] == "Text"
    assert by_id["latency_kpi"]["component"] == "Metric"
    assert by_id["latency_kpi"]["value"] == {"@path": "/latency_ms"}
    assert by_id["nodes_table"]["component"] == "Table"
    assert by_id["nodes_table"]["columns"] == ["Node", "Status"]
    assert by_id["scale_form"]["component"] == "Form"
    assert by_id["scale_form"]["action"] == {"name": "scale_cluster"}
    assert by_id["refresh_btn"]["component"] == "Button"
    assert by_id["refresh_btn"]["action"] == {
        "name": "refresh_metrics",
        "context": {"region": {"@path": "/selected_region"}},
    }
    assert by_id["detail_tabs"]["component"] == "Tabs"
    assert len(by_id["detail_tabs"]["tabItems"]) == 2
    assert by_id["detail_tabs"]["children"] == ["nodes_table", "scale_form"]

    data_msg = messages[2]
    assert data_msg == {
        "version": "1.0",
        "updateDataModel": {
            "surfaceId": "ops_dashboard",
            "path": "",
            "value": {
                "heading": "Live Cluster Metrics",
                "latency_ms": 14.2,
                "selected_region": "us-central1",
            },
        },
    }

    roundtripped = decode_json(surface.to_a2ui_json())
    assert roundtripped == messages
    assert surface.delete_surface_message() == {
        "version": "1.0",
        "deleteSurface": {"surfaceId": "ops_dashboard"},
    }


@pytest.mark.parametrize(
    "bad_id",
    ["row-label", "", "1leading", "bad id", "dot.name", "slash/name", "colon:id"],
)
def test_invalid_uax31_component_and_surface_ids_rejected(bad_id: str) -> None:
    """UAX #31 identifier validation rejects hyphens, empty strings, leading digits, and whitespace."""
    with pytest.raises(ValueError, match="UAX #31"):
        validate_component_id(bad_id)

    with pytest.raises(ValueError, match="UAX #31"):
        Text(id=bad_id, text="invalid")

    with pytest.raises(ValueError, match="UAX #31"):
        Surface(id=bad_id, root=Text(id="ok_root", text="ok"))


@pytest.mark.parametrize("valid_id", ["root", "row_label", "_internal_1", "café"])
def test_valid_uax31_component_ids_accepted(valid_id: str) -> None:
    """Valid UAX #31 identifiers including underscores and Unicode XID letters are accepted."""
    assert validate_component_id(valid_id) == valid_id
    node = Text(id=valid_id, text="ok")
    assert node.id == valid_id


def test_duplicate_component_ids_rejected_by_surface() -> None:
    """Surface eagerly rejects duplicate explicit component identifiers in the tree."""
    with pytest.raises(ValueError, match="Duplicate A2UI component id"):
        Surface(
            id="dup_surface",
            root=Column(
                id="root",
                children=(
                    Text(id="shared_id", text="first"),
                    Text(id="shared_id", text="second"),
                ),
            ),
        )


@pytest.mark.parametrize(
    ("raw_url", "expected"),
    [
        ("javascript:alert(1)", None),
        ("JaVaScRiPt:alert(1)", None),
        ("java\tscript:alert(1)", None),
        ("data:text/html,<script>alert(1)</script>", None),
        ("vbscript:msgbox(1)", None),
        ("//evil.example.com/phish", None),
        ("https://example.com/safe?a=1", "https://example.com/safe?a=1"),
        ("/internal/dashboard", "/internal/dashboard"),
        ("#section_1", "#section_1"),
    ],
)
def test_sanitize_url_neutralizes_unsafe_schemes(raw_url: str, expected: str | None) -> None:
    """URL sanitization drops script/data/protocol-relative schemes and retains safe targets."""
    assert sanitize_url(raw_url) == expected


def test_sep1865_html_fallback_escapes_xss_payloads_and_neutralizes_urls() -> None:
    """to_sep1865_html() HTML-escapes all user text/attributes and neutralizes unsafe URLs and CSS."""
    xss = '<script>alert("xss")</script>'
    attr_breakout = '" onmouseover="alert(1)'

    surface = Surface(
        id="xss_surface",
        title=f"Report {xss}",
        data_model={
            "title": f"Bound {xss}",
            "metric_val": f"<b>99</b> {attr_breakout}",
            "bad_href": "javascript:alert(document.cookie)",
        },
        root=Card(
            id="root_card",
            title=path_ref("/title"),
            subtitle=attr_breakout,
            children=(
                Row(
                    id="unsafe_gap_row",
                    gap="0;}</style><script>alert(1)</script>",
                    children=(
                        Text(id="body_text", text=xss),
                        Metric(id="kpi", label=xss, value=path_ref("/metric_val")),
                        Button(
                            id="bad_link_btn",
                            label=f"Click {xss}",
                            action=attr_breakout,
                            href=path_ref("/bad_href"),
                        ),
                        Button(
                            id="safe_link_btn",
                            label="Docs",
                            href="https://docs.example.test/guide",
                        ),
                    ),
                ),
                Table(
                    id="data_tbl",
                    caption=xss,
                    columns=(f"Col {xss}", "Note"),
                    rows=((xss, attr_breakout),),
                ),
                Form(
                    id="user_form",
                    action=attr_breakout,
                    submit_label=f"Save {xss}",
                    fields=(
                        FormField(
                            name='field"name',
                            label=xss,
                            value=attr_breakout,
                            placeholder=xss,
                        ),
                    ),
                ),
                Tabs(
                    id="xss_tabs",
                    tabs=(TabItem(id="tab_one", label=xss, content=Text(id="tab_body", text=attr_breakout)),),
                ),
            ),
        ),
    )

    rendered = surface.to_sep1865_html()
    assert rendered.startswith("<!DOCTYPE html>")
    assert "<script>" not in rendered.lower()
    assert "javascript:" not in rendered.lower()
    assert 'onmouseover="alert(1)"' not in rendered
    assert "&lt;script&gt;alert(&quot;xss&quot;)&lt;/script&gt;" in rendered
    assert 'href="https://docs.example.test/guide"' in rendered
    assert "style=" not in rendered


def test_surface_builder_has_zero_pydantic_dependency() -> None:
    """Importing vertebra.agent.ui and serializing a Surface never imports pydantic."""
    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[4])
    code = (
        "import sys\n"
        "from vertebra.agent.ui import Surface, Card, Text, Metric, Button\n"
        "s = Surface(id='clean', root=Card(id='root', title='Clean', children=(Text(id='t', text='hi'),)))\n"
        "assert 'createSurface' in s.to_a2ui_json()\n"
        "assert '<!DOCTYPE html>' in s.to_sep1865_html()\n"
        "assert 'pydantic' not in sys.modules\n"
    )
    subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        env=env,
        check=True,
        timeout=60,
    )


async def test_mcp_server_tool_ui_registers_dual_a2ui_and_sep1865_resources() -> None:
    """@mcp.tool(ui=Surface.template(...)) registers both a2ui:// and ui:// resources and binds both _meta keys."""
    mcp = MCPServer("travel-mcp")

    flight_template = Surface.template(
        "a2ui://flights/results",
        Card(
            id="flight_card",
            title="Flight Search Results",
            children=(
                Metric(id="best_price", label="Lowest Fare", value="$450"),
                Button(id="book_now", label="Book", action="book_flight"),
            ),
        ),
        data_model={"currency": "USD"},
    )

    @mcp.tool(ui=flight_template)
    def search_flights(origin: str, destination: str) -> dict[str, Any]:
        """Search available flights."""
        return {"origin": origin, "destination": destination, "count": 2}

    mcp.core.validate()

    a2ui_res = mcp.registry.get_resource("a2ui://flights/results")
    sep_res = mcp.registry.get_resource("ui://flights/results")
    assert a2ui_res is not None
    assert a2ui_res.mimeType == A2UI_MIME_TYPE
    assert sep_res is not None
    assert sep_res.mimeType == UI_MIME_TYPE

    async def _call_stateless(
        method: str,
        params: dict[str, Any],
        caps: dict[str, Any],
    ) -> dict[str, Any]:
        headers = {
            "Accept": "application/json, text/event-stream",
            "Content-Type": "application/json",
            "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
            "Mcp-Method": method,
        }
        if method == "resources/read":
            headers["Mcp-Name"] = str(params["uri"])
        resp = await mcp.core.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                headers=headers,
                body=encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": method,
                        "params": {
                            **params,
                            "_meta": {
                                "io.modelcontextprotocol/protocolVersion": MCP_PROTOCOL_VERSION,
                                "io.modelcontextprotocol/clientCapabilities": caps,
                            },
                        },
                    }
                ),
                context=AgentContext(identity=CallerIdentity(user_id="alice")),
            )
        )
        assert resp.status == 200
        return dict(decode_json(resp.body))

    dual_caps = {
        "extensions": {
            UI_EXTENSION: {"mimeTypes": [UI_MIME_TYPE]},
            A2UI_MCP_EXTENSION: {"mimeTypes": [A2UI_MIME_TYPE]},
        }
    }
    listed = await _call_stateless("tools/list", {}, dual_caps)
    tool_entry = listed["result"]["tools"][0]
    assert tool_entry["name"] == "search_flights"
    assert tool_entry["_meta"]["ui"]["resourceUri"] == "ui://flights/results"
    assert tool_entry["_meta"][A2UI_MCP_EXTENSION]["resourceUri"] == "a2ui://flights/results"
    assert tool_entry["_meta"][A2UI_MCP_EXTENSION]["surfaceId"] == "flights_results"

    read_a2ui = await _call_stateless("resources/read", {"uri": "a2ui://flights/results"}, dual_caps)
    a2ui_item = read_a2ui["result"]["contents"][0]
    assert a2ui_item["mimeType"] == A2UI_MIME_TYPE
    a2ui_messages = decode_json(a2ui_item["text"])
    assert a2ui_messages[0]["createSurface"]["surfaceId"] == "flights_results"

    read_sep = await _call_stateless("resources/read", {"uri": "ui://flights/results"}, dual_caps)
    sep_item = read_sep["result"]["contents"][0]
    assert sep_item["mimeType"] == UI_MIME_TYPE
    assert "Flight Search Results" in sep_item["text"]
    assert "$450" in sep_item["text"]

    await mcp.shutdown()


@pytest.mark.parametrize(
    ("pointer", "data_model", "expected_pointer", "expected_binding"),
    [
        ("", {"": "empty-key", "a": 1}, {"": "empty-key", "a": 1}, {"": "empty-key", "a": 1}),
        ("/", {"": "empty-key", "a": 1}, "empty-key", "empty-key"),
        ("/", {"a": 1}, None, ""),
        ("/a", {"": "empty-key", "a": 1}, 1, 1),
    ],
)
def test_rfc6901_root_and_empty_key_pointer_resolution(
    pointer: str,
    data_model: dict[str, Any],
    expected_pointer: Any,
    expected_binding: Any,
) -> None:
    """RFC 6901 '' returns the root data model while '/' resolves the empty-string member key."""
    assert resolve_json_pointer(pointer, data_model) == expected_pointer
    assert resolve_binding(path_ref(pointer), data_model) == expected_binding


def test_html_fallback_emits_button_flex_tabs_and_form_field_attributes() -> None:
    """HTML fallback renders button disabled/action_context, flex align/justify, inactive tab hidden, and FormField attrs."""
    surface = Surface(
        id="attr_surface",
        data_model={"region": "eu-west1", "tab_note": "Panel 2"},
        root=Row(
            id="outer_row",
            gap="16px",
            align="center",
            justify="between",
            children=(
                Column(
                    id="inner_col",
                    align="stretch",
                    children=(
                        Button(
                            id="disabled_btn",
                            label="Submit",
                            action="submit_job",
                            action_context={"region": path_ref("/region"), "attempt": 2},
                            disabled=True,
                        ),
                        Button(
                            id="disabled_link",
                            label="External",
                            action="open_docs",
                            action_context={"source": "docs"},
                            href="https://docs.example.test/ref",
                            disabled=True,
                        ),
                    ),
                ),
                Tabs(
                    id="view_tabs",
                    active_tab=0,
                    tabs=(
                        TabItem(id="first_tab", label="First", content=Text(id="first_body", text="Active")),
                        TabItem(
                            id="second_tab",
                            label="Second",
                            content=Text(id="second_body", text=path_ref("/tab_note")),
                        ),
                    ),
                ),
                Form(
                    id="cfg_form",
                    action="save_cfg",
                    fields=(
                        FormField(
                            id="count_field",
                            name="count",
                            label="Count",
                            field_type="number",
                            value=1,
                            disabled=True,
                            min=0,
                            max=10,
                            pattern="[0-9]+",
                        ),
                        FormField(
                            id="notes_field",
                            name="notes",
                            field_type="textarea",
                            disabled=True,
                        ),
                        FormField(
                            id="tier_field",
                            name="tier",
                            field_type="select",
                            options=("free", "pro"),
                            disabled=True,
                        ),
                    ),
                ),
            ),
        ),
    )

    rendered = surface.to_sep1865_html()
    assert 'style="gap:16px;align-items:center;justify-content:space-between"' in rendered
    assert 'style="align-items:stretch"' in rendered
    assert 'data-a2ui-id="disabled_btn" data-a2ui-component="Button" class="vtb-btn vtb-btn-primary"' in rendered
    assert 'data-a2ui-action="submit_job"' in rendered
    assert 'data-a2ui-action-context="{&quot;region&quot;:&quot;eu-west1&quot;,&quot;attempt&quot;:2}"' in rendered
    assert 'disabled aria-disabled="true">Submit</button>' in rendered
    assert 'href="https://docs.example.test/ref"' in rendered
    assert (
        'data-a2ui-action-context="{&quot;source&quot;:&quot;docs&quot;}" aria-disabled="true">External</a>' in rendered
    )
    assert '<div role="tabpanel" class="vtb-tab-panel" data-a2ui-tab-id="first_tab">' in rendered
    assert '<div role="tabpanel" class="vtb-tab-panel" data-a2ui-tab-id="second_tab" hidden>' in rendered
    assert 'name="count" value="1" disabled min="0" max="10" pattern="[0-9]+">' in rendered
    assert '<textarea name="notes" disabled></textarea>' in rendered
    assert '<select name="tier" disabled>' in rendered

    messages = surface.to_a2ui_messages()
    form_comp = next(c for c in messages[1]["updateComponents"]["components"] if c["id"] == "cfg_form")
    count_wire = form_comp["fields"][0]
    assert count_wire["disabled"] is True
    assert count_wire["min"] == 0
    assert count_wire["max"] == 10
    assert count_wire["pattern"] == "[0-9]+"


def test_t12_surface_template_resets_inherited_settings_and_form_action_context() -> None:
    """Surface.template overrides inherited catalog_id and send_data_model and Form supports action_context."""
    custom_catalog = "https://custom.example/catalog/v1.json"
    original = Surface(
        id="orig_surface",
        catalog_id=custom_catalog,
        send_data_model=True,
        root=Form(
            id="intake_form",
            action="submit_intake",
            action_context={"tenant": "acme", "region": path_ref("/region")},
            fields=(FormField(name="email", label="Email", field_type="email"),),
        ),
    )

    inherited = Surface.template("a2ui://forms/inherited", original)
    assert inherited.surface.catalog_id == custom_catalog
    assert inherited.surface.send_data_model is True
    assert inherited.fallback_uri == "ui://forms/inherited"

    reset = Surface.template(
        "a2ui://forms/reset",
        original,
        catalog_id=A2UI_DEFAULT_CATALOG_ID,
        send_data_model=False,
    )
    create_msg = reset.surface.to_a2ui_messages()[0]["createSurface"]
    assert create_msg["catalogId"] == A2UI_DEFAULT_CATALOG_ID
    assert "sendDataModel" not in create_msg
    assert original.catalog_id == custom_catalog
    assert original.send_data_model is True

    fresh = Surface.template("a2ui://forms/fresh", Text(id="hi", text="hello"))
    assert fresh.surface.catalog_id == A2UI_DEFAULT_CATALOG_ID
    assert fresh.surface.send_data_model is False

    form_msgs = original.to_a2ui_messages()
    form_wire = form_msgs[1]["updateComponents"]["components"][0]
    assert form_wire["action"] == {
        "name": "submit_intake",
        "context": {"tenant": "acme", "region": {"@path": "/region"}},
    }
