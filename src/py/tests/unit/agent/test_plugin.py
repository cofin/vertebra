"""Unit tests for AgentPlugin dual-host mounting, WebMCP manifest, and skill catalogs."""

from pathlib import Path
from typing import Any

import pytest

from vertebra.agent import (
    A2AConfig,
    AgentCard,
    AgentPlugin,
    AgentPluginConfig,
    Tool,
)
from vertebra.agent.core.schema import ToolAnnotations, ToolSpec
from vertebra.agent.mcp import MCPConfig
from vertebra.agent.mcp.controllers import SkillController
from vertebra.agent.mcp.skills import MCPSkillsConfig, SkillCatalog
from vertebra.agent.mcp.webmcp import build_webmcp_manifest
from vertebra.framework._app import Vertebra


@pytest.mark.anyio
async def test_agent_plugin_dual_host_mounting() -> None:
    """Verify AgentPlugin mounting on native Vertebra and Litestar route discovery."""
    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=MCPConfig(server_name="test_plugin_mcp"),
            a2a=A2AConfig(agent_card=AgentCard(name="PluginAgent")),
            agent_base_path="/agent",
        )
    )

    native_app = Vertebra()
    plugin.mount_native(native_app)

    routes = [r.path for r in native_app.routes]
    assert "/.well-known/mcp.json" in routes
    assert "/mcp" in routes
    assert "/.well-known/agent-card.json" in routes
    assert "/a2a" in routes
    assert "/agent/chat" in routes
    assert "/agent/turns" in routes

    class DummyLitestarAppConfig:
        def __init__(self) -> None:
            self.state: dict[str, Any] = {}
            self.dependencies: dict[str, Any] = {}
            self.route_handlers: list[Any] = []

    class SampleSkill(SkillController):
        """Discovered SkillController registering domain skills."""

        def get_tools(self) -> list[Tool]:
            return [Tool(name="skill_action", description="Action tool", fn=lambda: "done")]

    dummy_config = DummyLitestarAppConfig()
    dummy_config.route_handlers.append(SampleSkill)

    plugin.on_app_init(dummy_config)

    assert dummy_config.state["mcp_service"] is not None
    assert dummy_config.state["a2a_service"] is not None
    assert dummy_config.state["agent_runtime"] is not None
    assert plugin.mcp_registry.get_tool("skill_action") is not None


def test_webmcp_manifest_uses_to_webmcp_dict_and_preserves_consequential_precedence() -> None:
    """build_webmcp_manifest delegates to ToolAnnotations.to_webmcp_dict and preserves consequentialHint precedence."""

    def dangerous_action(target: str) -> str:
        return target

    confirm_tool = Tool(
        dangerous_action,
        name="confirm_action",
        webmcp=True,
        requires_confirmation=True,
        annotations={"readOnlyHint": False, "consequentialHint": False, "customHint": "kept"},
    )
    consequential_spec = ToolSpec(
        name="consequential_action",
        description="High-impact action",
        annotations=ToolAnnotations(destructive=True, consequential=True),
        exposure=frozenset({"webmcp"}),
        requires_confirmation=False,
    )
    consequential_tool = Tool(
        dangerous_action,
        spec=consequential_spec,
        annotations={"consequentialHint": False, "customHint": "extra"},
    )
    plain_spec = ToolSpec(
        name="plain_action",
        description="Read-only action",
        annotations=ToolAnnotations(read_only=True, idempotent=True),
        exposure=frozenset({"webmcp"}),
        requires_confirmation=False,
    )

    manifest = build_webmcp_manifest([confirm_tool, consequential_tool, plain_spec])
    by_name = {desc.name: desc for desc in manifest.tools}

    assert by_name["confirm_action"].annotations["consequentialHint"] is True
    assert by_name["confirm_action"].annotations["customHint"] == "kept"
    assert by_name["consequential_action"].annotations["consequentialHint"] is True
    assert by_name["consequential_action"].annotations["customHint"] == "extra"
    assert by_name["plain_action"].annotations == plain_spec.annotations.to_webmcp_dict(
        requires_confirmation=plain_spec.requires_confirmation
    )


def test_skill_catalog_from_config_uses_resolved_paths(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SkillCatalog.from_config resolves skill search paths through MCPSkillsConfig.resolved_paths."""
    skill_dir = tmp_path / "custom-skills" / "demo"
    skill_dir.mkdir(parents=True)
    (skill_dir / "SKILL.md").write_text("---\nname: demo\ndescription: Demo skill\n---\nBody\n", encoding="utf-8")
    monkeypatch.setenv("VERTEBRA_APP_ROOT", str(tmp_path))

    config = MCPSkillsConfig(paths=("custom-skills",))
    assert config.resolved_paths() == (tmp_path / "custom-skills",)

    calls: list[tuple[Path, ...]] = []
    original = MCPSkillsConfig.resolved_paths

    def tracked(self: MCPSkillsConfig) -> tuple[Path, ...]:
        result = original(self)
        calls.append(result)
        return result

    monkeypatch.setattr(MCPSkillsConfig, "resolved_paths", tracked)
    catalog = SkillCatalog.from_config(config)

    assert calls == [(tmp_path / "custom-skills",)]
    loaded = catalog.get_skill("demo")
    assert loaded is not None
    assert loaded.description == "Demo skill"
