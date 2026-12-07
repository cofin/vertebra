"""Unit tests for agent provider tools, MCP UI metadata decorators, and agent module import order."""

import subprocess
import sys
from collections.abc import Mapping
from typing import Annotated, Any, cast

import pytest

from vertebra.agent.core.schema import (
    SchemaBuilder,
    Tool,
    ToolArgumentError,
    strip_docstring_sections,
    tool,
)
from vertebra.agent.mcp.controllers import mcp_resource, mcp_tool, prompt, resource
from vertebra.agent.mcp.models import MCPIcon
from vertebra.agent.tools import build_tools
from vertebra.framework.di import Dependency, DIContext, DIRegistry, NamedDependency, TypeDependency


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


@pytest.mark.anyio
async def test_schema_builder_strips_native_di_annotations_and_rejects_spoofing() -> None:
    """Native DI markers and DI container types are stripped from inputSchema and rejected if spoofed."""

    class Service:
        pass

    assert SchemaBuilder.is_stripped_annotation(TypeDependency[Service]) is True
    assert SchemaBuilder.is_stripped_annotation(NamedDependency[Service]) is True
    assert SchemaBuilder.is_stripped_annotation(Annotated[Service, Dependency("svc")]) is True
    assert SchemaBuilder.is_stripped_annotation(DIRegistry) is True
    assert SchemaBuilder.is_stripped_annotation(DIContext) is True
    assert SchemaBuilder.is_stripped_annotation(DIRegistry | None) is True
    assert SchemaBuilder.is_stripped_annotation("DIContext") is True
    assert SchemaBuilder.is_stripped_annotation(str) is False

    def query_items(
        q: str,
        svc: TypeDependency[Service],
        named_svc: NamedDependency[Service],
        explicit: Annotated[Service, Dependency("custom_svc")],
        registry: DIRegistry,
        di_ctx: DIContext,
    ) -> str:
        return f"{q}:{type(svc).__name__}:{type(named_svc).__name__}:{type(explicit).__name__}:{registry is not None}:{di_ctx is not None}"

    tool_obj = Tool(query_items, name="query_items")
    assert list(tool_obj.input_schema["properties"].keys()) == ["q"]
    assert tool_obj.input_schema.get("required") == ["q"]

    for spoof_key in ("svc", "named_svc", "explicit", "registry", "di_ctx"):
        with pytest.raises(ToolArgumentError) as exc_info:
            await tool_obj.call({"q": "ok", spoof_key: "forged"})
        assert exc_info.value.param_name == spoof_key


def test_strip_docstring_sections_and_tool_prompt_descriptions() -> None:
    """strip_docstring_sections removes Google, NumPy, and Sphinx sections from tool and prompt docstrings."""
    google_doc = """Search catalog records.

    Returns matching entries with scores.

    Args:
        query: Search expression.

    Returns:
        List of matching items.
    """
    numpy_doc = """Compute totals.

    Parameters
    ----------
    values : list[int]
        Input numbers.
    """
    sphinx_doc = """Fetch user profile.

    :param user_id: Identifier of the user.
    :returns: Serialized profile.
    """

    assert strip_docstring_sections(google_doc) == "Search catalog records.\n\nReturns matching entries with scores."
    assert strip_docstring_sections(numpy_doc) == "Compute totals."
    assert strip_docstring_sections(sphinx_doc) == "Fetch user profile."
    assert strip_docstring_sections(None) == ""

    @mcp_tool()
    def search_fn(query: str) -> str:
        """Run a full-text search.

        Args:
            query: Search text.
        """
        return query

    @prompt()
    def review_prompt(code: str) -> str:
        """Review code for correctness.

        :param code: Source snippet.
        """
        return code

    search_tool = Tool(search_fn)
    assert search_tool.description == "Run a full-text search."
    assert cast("Any", search_fn)._mcp_tool_meta["description"] == "Run a full-text search."
    assert cast("Any", review_prompt)._mcp_prompt["description"] == "Review code for correctness."
