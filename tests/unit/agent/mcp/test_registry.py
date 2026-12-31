"""Unit tests for MCP ToolRegistry listings, projections, templates, controllers, and listeners."""

from typing import Any

import pytest

from tests._support.http import registry_tool
from vertebra.agent.core.guards import (
    GuardProtocol,
    PermissionDeniedError,
)
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp import (
    MCPConfig,
    MCPCore,
    PromptEntry,
    PromptMessage,
    ResourceEntry,
    ResourceTemplateEntry,
    SkillController,
    TextContent,
    ToolRegistry,
    infer_http_method_annotations,
    mcp_tool,
    prompt,
    resource,
)
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.framework.routing.router import Route, Router


async def test_mcp_controllers_prompt_and_skill() -> None:
    """Verify PromptController instructions injection and SkillController tool/resource binding."""

    class SecurityCheckGuard(GuardProtocol):
        async def check(self, context: Any) -> None:
            if context is None or not getattr(context, "is_authenticated", False):
                raise PermissionDeniedError("Authentication required")

    class AdminTools(SkillController):
        prefix = "admin"
        instructions = "Act strictly as an administrator."
        tags = ("admin", "ops")

        @prompt(name="diagnose", description="Run system diagnosis")
        def diagnose(self, target: str) -> list[PromptMessage]:
            return [PromptMessage(role="user", content=TextContent(text=f"Diagnose {target}"))]

        @tool(name="reboot", description="Reboot target machine")
        def reboot(self, target: str) -> str:
            return f"Rebooted {target}"

        @resource(uri="admin://logs", name="admin_logs", description="Admin logs")
        def logs(self) -> str:
            return "system log entries"

    ctrl = AdminTools()
    reg = ToolRegistry()
    reg.register_controller(ctrl)

    prompts = reg.list_prompts()
    assert len(prompts) == 1
    assert prompts[0].name == "admin_diagnose"
    assert prompts[0].getter is not None
    instantiated = await prompts[0].getter(target="db-node-1")
    assert len(instantiated) == 1
    assert "Act strictly as an administrator." in instantiated[0].content.text
    assert "Diagnose db-node-1" in instantiated[0].content.text

    tools = reg.list_tools()
    assert len(tools) == 1
    assert tools[0].name == "reboot"
    tool_out = await tools[0].invoke({"target": "node-42"})
    assert tool_out == "Rebooted node-42"

    resources = reg.list_resources()
    assert len(resources) == 1
    assert resources[0].uri == "admin://logs"

    skill_spec = ctrl.to_agent_skill()
    assert skill_spec["id"] == "admin"
    assert "admin" in skill_spec["tags"]


def test_registry_listings_are_stored_and_returned_as_new_lists() -> None:
    """Listings reuse one sorted view; callers may mutate the returned list; registrations refresh it."""
    reg = ToolRegistry()
    for name in ("charlie", "alpha"):
        reg.register_tool(registry_tool(name))
    first = reg.list_specs(exposure="mcp")
    first.clear()
    assert [spec.name for spec in reg.list_specs(exposure="mcp")] == ["alpha", "charlie"]
    reg.register_tool(registry_tool("bravo"))
    assert [spec.name for spec in reg.list_specs(exposure="mcp")] == ["alpha", "bravo", "charlie"]
    assert [item.name for item in reg.list_tools()] == ["alpha", "bravo", "charlie"]


def test_registry_projection_is_reused_until_the_tool_is_registered_again() -> None:
    """``project_mcp_tool`` returns the stored mapping for one spec and rebuilds after re-registration."""
    reg = ToolRegistry()
    reg.register_tool(registry_tool("alpha", "First"))
    spec = reg.get_spec("alpha")
    assert spec is not None
    assert reg.project_mcp_tool(spec, apps_enabled=False) is reg.project_mcp_tool(spec, apps_enabled=False)
    reg.register_tool(registry_tool("alpha", "Second"))
    replaced = reg.get_spec("alpha")
    assert replaced is not None
    assert reg.project_mcp_tool(replaced, apps_enabled=False)["description"] == "Second"


@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        ("data://t00/x", ("data://t00/{item}", {"item": "x"})),
        ("data://t15/y", ("data://t15/{item}", {"item": "y"})),
        ("data://t29/z", ("data://t29/{item}", {"item": "z"})),
        ("data://pair/a/b", ("data://pair/{left}/{right}", {"left": "a", "right": "b"})),
        ("data://none/a/b", None),
        ("data://v1.0/items+all/abc", ("data://v1.0/items+all/{item}", {"item": "abc"})),
        ("data://v1X0/items+all/abc", None),
        ("data://v1.0/itemssall/abc", None),
        ("data://a[0]/b(1)?c/id42", ("data://a[0]/b(1)?c/{id}", {"id": "id42"})),
        ("data://a0/b1c/id42", None),
    ],
    ids=[
        "first",
        "middle",
        "last",
        "two-variables",
        "no-match",
        "literal-dot-plus-match",
        "literal-dot-rejects-wildcard",
        "literal-plus-rejects-quantifier",
        "literal-brackets-parens-question-match",
        "literal-metachars-reject-unmatched",
    ],
)
def test_registry_matches_precompiled_resource_templates(uri: str, expected: tuple[str, dict[str, str]] | None) -> None:
    """Templates compiled at registration match in registration order and escape literal regex characters."""
    reg = ToolRegistry()
    for index in range(30):
        reg.register_resource_template(
            ResourceTemplateEntry(uriTemplate=f"data://t{index:02}/{{item}}", name=f"t{index}")
        )
    reg.register_resource_template(ResourceTemplateEntry(uriTemplate="data://pair/{left}/{right}", name="pair"))
    reg.register_resource_template(ResourceTemplateEntry(uriTemplate="data://v1.0/items+all/{item}", name="escaped-dp"))
    reg.register_resource_template(ResourceTemplateEntry(uriTemplate="data://a[0]/b(1)?c/{id}", name="escaped-meta"))
    matched = reg.match_resource_template(uri)
    assert (None if matched is None else (matched[0].uriTemplate, matched[1])) == expected


def test_registry_generation_completion_shape_and_listeners() -> None:
    """Every registration family advances ``generation`` and runs listeners of both shapes."""
    reg = ToolRegistry()
    calls: list[object] = []

    def bare() -> None:
        calls.append("bare")

    def with_kind(kind: str) -> None:
        calls.append(kind)

    reg.add_listener(bare)
    reg.add_listener(with_kind)
    reg.register_tool(registry_tool("alpha"))
    reg.register_resource(ResourceEntry(uri="data://r", name="r"))
    reg.register_resource_template(ResourceTemplateEntry(uriTemplate="data://{x}", name="x"))
    reg.register_prompt(PromptEntry(name="p", description="Prompt"))
    assert reg.generation == 4
    assert calls == ["bare", "tools", "bare", "resources", "bare", "resources", "bare", "prompts"]

    def complete(argument: str, value: str, *, context: object = None) -> list[str]:
        return [value]

    reg.register_completion("ref", complete)
    stored = reg.get_completion_shape("ref")
    assert stored is not None
    assert stored[0] is complete
    assert stored[1].positional == ("argument", "value")
    assert reg.get_completion("ref") is complete
    assert reg.get_completion_shape("missing") is None


@pytest.mark.parametrize(
    ("handler", "expected"),
    [
        (
            Route(method="GET", path="/items", handler=lambda: None),
            {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True},
        ),
        (
            Route(method="HEAD", path="/items", handler=lambda: None),
            {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True},
        ),
        (Route(method="PUT", path="/items/1", handler=lambda: None), {"readOnlyHint": False, "idempotentHint": True}),
        (
            Route(method="DELETE", path="/items/1", handler=lambda: None),
            {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": True},
        ),
        (Route(method="POST", path="/items", handler=lambda: None), {"readOnlyHint": False}),
        (Route(method="PATCH", path="/items/1", handler=lambda: None), {"readOnlyHint": False}),
        (
            type("LitestarMulti", (), {"http_methods": {"GET", "HEAD"}})(),
            {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True},
        ),
        (type("LitestarMixed", (), {"http_methods": {"GET", "POST"}})(), {}),
    ],
)
def test_infer_http_method_annotations(handler: Any, expected: dict[str, bool]) -> None:
    """infer_http_method_annotations derives default MCP behavioral hints from HTTP methods."""
    assert infer_http_method_annotations(handler) == expected


def test_registry_annotation_precedence_config_toggle_and_recursive_routers() -> None:
    """Route handler registration applies annotation precedence, config toggles, and recursive router traversal."""

    @mcp_tool(name="delete_item", annotations={"destructiveHint": False, "openWorldHint": True})
    def delete_item(item_id: str) -> str:
        """Delete an item.

        Args:
            item_id: Identifier to remove.
        """
        return item_id

    route = Route(
        method="DELETE",
        path="/items/{item_id}",
        handler=delete_item,
        opt={
            "mcp_tool": {"annotations": {"idempotentHint": False}},
            "mcp_annotations": {"openWorldHint": False},
            "mcp_read_only": True,
        },
    )

    inner_router = Router(path="/v1", route_handlers=[route])
    outer_router = Router(path="/api", route_handlers=[inner_router])

    reg = ToolRegistry()
    reg.register_routes([outer_router])
    spec = reg.get_spec("delete_item")
    assert spec is not None
    assert spec.description == "Delete an item."
    assert spec.annotations.read_only is True
    assert spec.annotations.destructive is False
    assert spec.annotations.idempotent is False
    assert spec.annotations.open_world is False

    @mcp_tool(name="list_items")
    def list_items() -> list[str]:
        return []

    get_route = Route(method="GET", path="/items", handler=list_items)
    disabled_core = MCPCore(config=MCPConfig(infer_http_method_annotations=False))
    disabled_core.registry.register_route_handler(get_route)
    disabled_spec = disabled_core.registry.get_spec("list_items")
    assert disabled_spec is not None
    assert disabled_spec.annotations.to_mcp_dict() == {}

    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(infer_http_method_annotations=False)))
    assert plugin.mcp_registry.infer_http_method_annotations is False

    class _NestedContainer:
        def __init__(self, children: list[Any]) -> None:
            self.routes = children

    leaf_container = _NestedContainer([get_route])
    cyclic_container = _NestedContainer([leaf_container])
    leaf_container.routes.append(cyclic_container)

    enabled_reg = ToolRegistry()
    enabled_reg.register_routes([cyclic_container])
    enabled_spec = enabled_reg.get_spec("list_items")
    assert enabled_spec is not None
    assert enabled_spec.annotations.to_mcp_dict() == {
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
    }


def test_mcp_tool_task_support_metadata_validation_and_etag() -> None:
    """@mcp_tool validates task_support eagerly and ToolRegistry.etag tracks task_support changes."""

    @mcp_tool(name="long_job", task_support="optional")
    def long_job(payload: str) -> str:
        return payload

    long_job_any: Any = long_job
    assert long_job_any._mcp_tool_meta["task_support"] == "optional"

    invalid_mode: Any = "bad"
    with pytest.raises(ValueError, match="task_support"):
        mcp_tool(name="bad_job", task_support=invalid_mode)

    def sample(payload: str) -> str:
        return payload

    reg = ToolRegistry()
    reg.register_tool(tool(name="job", task_support=None)(sample))
    etag_none = reg.etag()

    reg.register_tool(tool(name="job", task_support="optional")(sample))
    etag_optional = reg.etag()
    assert etag_optional != etag_none

    reg.register_tool(tool(name="job", task_support="required")(sample))
    etag_required = reg.etag()
    assert etag_required != etag_optional
    assert etag_required != etag_none
