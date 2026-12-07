"""Unit tests for agent provider tools, MCP UI metadata decorators, and agent module import order."""

import subprocess
import sys
from collections.abc import Mapping
from typing import Any, cast

import pytest

from vertebra.agent.core.schema import (
    Tool,
    ToolArgumentError,
    tool,
)
from vertebra.agent.mcp.controllers import mcp_resource, mcp_tool, resource
from vertebra.agent.mcp.models import MCPIcon
from vertebra.agent.tools import build_tools


class _TypedToolProvider:
    """Engine-free operations with resolved method types and observable effects."""

    def __init__(self) -> None:
        self.policy_calls: list[dict[str, Any]] = []
        self.calls: list[dict[str, Any]] = []

    def operations(self) -> dict[str, Any]:
        return {"records": self.records}

    def confirmation_reason(self, operation_name: str, arguments: Mapping[str, Any]) -> None:
        self.policy_calls.append(dict(arguments))

    async def records(
        self, sql: "str", params: "dict[str, list[int]] | None" = None, limit: "int" = 10
    ) -> dict[str, Any]:
        """Read typed records with a bounded default."""
        result = {"sql": sql, "params": params, "limit": limit}
        self.calls.append(result)
        return result


@pytest.mark.anyio
async def test_provider_tools_resolve_schemas_and_validate_before_policy() -> None:
    """Original bound method schemas drive public validation and canonical defaults."""
    provider = _TypedToolProvider()
    tool = build_tools(provider)["records"]
    schema = tool.input_schema
    assert schema["required"] == ["sql"]
    assert set(schema["properties"]) == {"sql", "params", "limit", "confirmation_token"}
    assert schema["properties"]["sql"] == {"type": "string"}
    assert schema["properties"]["limit"]["type"] == "integer"
    assert schema["properties"]["limit"]["default"] == 10
    assert {"type": "object", "additionalProperties": {"type": "array", "items": {"type": "integer"}}} in schema[
        "properties"
    ]["params"]["anyOf"]
    assert await tool.invoke({"sql": "SELECT 1", "params": {"ids": (1, 2)}}) == {
        "sql": "SELECT 1",
        "params": {"ids": [1, 2]},
        "limit": 10,
    }
    assert provider.policy_calls == provider.calls


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("arguments", "pointer"),
    [
        ({}, "/sql"),
        ({"sql": 3}, "/sql"),
        ({"sql": "SELECT 1", "params": {"ids": ["bad"]}}, "/params"),
    ],
    ids=["missing-sql", "non-str-sql", "invalid-param-ids"],
)
async def test_provider_tools_reject_invalid_arguments_before_policy(
    arguments: dict[str, Any],
    pointer: str,
) -> None:
    """Invalid provider arguments fail validation with JSON pointer details before policy or invocation."""
    provider = _TypedToolProvider()
    tool = build_tools(provider)["records"]
    with pytest.raises(ToolArgumentError) as exc:
        await tool.invoke(arguments)
    assert exc.value.pointer == pointer
    assert provider.policy_calls == []
    assert provider.calls == []


@pytest.mark.parametrize("reserved", ["context", "confirmation_token"])
def test_provider_tools_reject_reserved_parameters(reserved: str) -> None:
    """Provider control names cannot collide with bridge-owned arguments."""

    class Provider(_TypedToolProvider):
        def operations(self) -> dict[str, Any]:
            return {"collision": context_operation if reserved == "context" else token_operation}

    async def context_operation(context: str) -> str:
        return context

    async def token_operation(confirmation_token: str) -> str:
        return confirmation_token

    with pytest.raises(ValueError, match=reserved):
        build_tools(Provider())


@pytest.mark.parametrize("parameter_kind", ["positional-only", "var-positional", "var-keyword"])
def test_provider_registration_rejects_unsupported_parameter_kinds(parameter_kind: str) -> None:
    """Provider schemas require named fields that Tool.invoke can validate and inject safely."""

    async def positional_only(sql: str, /) -> str:
        return sql

    async def var_positional(*values: str) -> str:
        return ",".join(values)

    async def var_keyword(sql: str, **options: Any) -> str:
        return sql

    class Provider(_TypedToolProvider):
        def operations(self) -> dict[str, Any]:
            return {
                "unsupported": {
                    "positional-only": positional_only,
                    "var-positional": var_positional,
                    "var-keyword": var_keyword,
                }[parameter_kind]
            }

    with pytest.raises(ValueError, match="named parameters"):
        build_tools(Provider())


@pytest.mark.anyio
async def test_provider_tools_preserve_keyword_only_defaults() -> None:
    """Named keyword-only operation fields keep their defaults and validation."""

    class Provider:
        def __init__(self) -> None:
            self.policy_calls: list[dict[str, Any]] = []

        def operations(self) -> dict[str, Any]:
            return {"records": self.records}

        def confirmation_reason(self, operation_name: str, arguments: Mapping[str, Any]) -> None:
            self.policy_calls.append(dict(arguments))

        async def records(self, sql: str, *, limit: int = 10) -> dict[str, Any]:
            return {"sql": sql, "limit": limit}

    provider = Provider()
    tool = build_tools(provider)["records"]
    assert await tool.invoke({"sql": "SELECT 1"}) == {"sql": "SELECT 1", "limit": 10}
    assert provider.policy_calls == [{"sql": "SELECT 1", "limit": 10}]
    with pytest.raises(ToolArgumentError) as exc:
        await tool.invoke({"sql": "SELECT 1", "limit": "invalid"})
    assert exc.value.pointer == "/limit"
    assert len(provider.policy_calls) == 1


def test_ui_metadata_models_and_decorators() -> None:
    """MCPIcon serialization and SEP-1865 UI decorator fields merge cleanly into ToolSpec and resource descriptors."""
    full_icon = MCPIcon(src="https://cdn.example/icon.svg", mimeType="image/svg+xml", sizes=("32x32", "any"))
    assert full_icon.to_mcp_dict() == {
        "src": "https://cdn.example/icon.svg",
        "mimeType": "image/svg+xml",
        "sizes": ["32x32", "any"],
    }
    assert MCPIcon("https://cdn.example/minimal.png").to_mcp_dict() == {"src": "https://cdn.example/minimal.png"}

    @mcp_tool(
        name="dash_action",
        meta={"custom": "v1"},
        ui_resource_uri="ui://app/dashboard.html",
        ui_visibility=("model", "app"),
    )
    def dash_action(item_id: str) -> str:
        return item_id

    dash_tool = Tool(dash_action)
    assert dash_tool.spec.meta == {
        "custom": "v1",
        "ui": {"resourceUri": "ui://app/dashboard.html", "visibility": ["model", "app"]},
    }

    @mcp_tool(name="no_vis", ui_resource_uri="ui://app/no-vis.html", ui_visibility=[])
    def no_vis() -> str:
        return "ok"

    assert Tool(no_vis).spec.meta == {"ui": {"resourceUri": "ui://app/no-vis.html"}}

    @tool(name="direct_meta", meta={"trace": True})
    def direct_meta() -> str:
        return "ok"

    assert direct_meta.spec.meta == {"trace": True}

    @mcp_resource(
        "ui://app/dashboard.html",
        title="Dashboard",
        mime_type="text/html;profile=mcp-app",
        icons=[full_icon],
        meta={"ui": {"prefersBorder": True}},
    )
    def read_dash() -> str:
        return "<div/>"

    @resource(
        "ui://app/item/{item_id}",
        title="Item",
        mime_type="text/html;profile=mcp-app",
        icons=[{"src": "https://cdn.example/item.png", "sizes": ("16x16",)}],
        meta={"x": 2},
    )
    def read_item(item_id: str) -> str:
        return item_id

    dash_meta = cast("Any", read_dash)._mcp_resource
    assert dash_meta["title"] == "Dashboard"
    assert dash_meta["icons"] == (full_icon,)
    assert dash_meta["meta"] == {"ui": {"prefersBorder": True}}

    item_meta = cast("Any", read_item)._mcp_resource
    assert item_meta["title"] == "Item"
    assert item_meta["icons"] == (MCPIcon(src="https://cdn.example/item.png", sizes=("16x16",)),)
    assert item_meta["meta"] == {"x": 2}


@pytest.mark.parametrize("bad_visibility", [["robot"], ["model", "robot"], "app"])
def test_mcp_tool_rejects_invalid_ui_visibility(bad_visibility: Any) -> None:
    """Invalid SEP-1865 ui_visibility tokens raise ValueError at decoration time."""
    with pytest.raises(ValueError, match="ui_visibility"):
        mcp_tool(ui_visibility=bad_visibility)


@pytest.mark.parametrize(
    "import_order",
    [
        ("vertebra.agent.planning", "vertebra.agent.workflow"),
        ("vertebra.agent.workflow", "vertebra.agent.planning"),
        ("vertebra.agent", "vertebra.agent.agents", "vertebra.agent.planning", "vertebra.agent.workflow"),
    ],
)
def test_agent_planning_and_workflow_fresh_interpreter_import_order(import_order: tuple[str, ...]) -> None:
    """Verify planning and workflow import cleanly in any order in a fresh interpreter."""
    imports_stmt = "; ".join(f"import {mod}" for mod in import_order)
    code = (
        f"{imports_stmt}; "
        "from vertebra.agent.planning import PlanNode, PlanTree; "
        "from vertebra.agent.workflow import Workflow; "
        "tree = PlanTree(root_id='root'); "
        "tree.add_node(PlanNode(id='step1', title='Step 1')); "
        "wf = tree.to_workflow(); "
        "assert isinstance(wf, Workflow); "
        "assert 'step1' in wf.steps"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr
