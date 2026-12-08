"""Unit tests for MCP ToolRegistry listings, projections, templates, controllers, and listeners."""

from typing import Any

import pytest

from tests.unit.agent.mcp._doubles import (
    _registry_tool,
)
from vertebra.agent.core.guards import (
    GuardProtocol,
    PermissionDeniedError,
)
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp import (
    PromptEntry,
    PromptMessage,
    ResourceEntry,
    ResourceTemplateEntry,
    SkillController,
    TextContent,
    ToolRegistry,
    prompt,
    resource,
)


@pytest.mark.anyio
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
        reg.register_tool(_registry_tool(name))
    first = reg.list_specs(exposure="mcp")
    first.clear()
    assert [spec.name for spec in reg.list_specs(exposure="mcp")] == ["alpha", "charlie"]
    reg.register_tool(_registry_tool("bravo"))
    assert [spec.name for spec in reg.list_specs(exposure="mcp")] == ["alpha", "bravo", "charlie"]
    assert [item.name for item in reg.list_tools()] == ["alpha", "bravo", "charlie"]


def test_registry_projection_is_reused_until_the_tool_is_registered_again() -> None:
    """``project_mcp_tool`` returns the stored mapping for one spec and rebuilds after re-registration."""
    reg = ToolRegistry()
    reg.register_tool(_registry_tool("alpha", "First"))
    spec = reg.get_spec("alpha")
    assert spec is not None
    assert reg.project_mcp_tool(spec, apps_enabled=False) is reg.project_mcp_tool(spec, apps_enabled=False)
    reg.register_tool(_registry_tool("alpha", "Second"))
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
    ],
    ids=["first", "middle", "last", "two-variables", "no-match"],
)
def test_registry_matches_precompiled_resource_templates(uri: str, expected: tuple[str, dict[str, str]] | None) -> None:
    """Templates compiled at registration match in registration order and extract every variable."""
    reg = ToolRegistry()
    for index in range(30):
        reg.register_resource_template(
            ResourceTemplateEntry(uriTemplate=f"data://t{index:02}/{{item}}", name=f"t{index}")
        )
    reg.register_resource_template(ResourceTemplateEntry(uriTemplate="data://pair/{left}/{right}", name="pair"))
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
    reg.register_tool(_registry_tool("alpha"))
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
