"""Consolidated ``vtb ai`` CLI group for embedding models, MCP, A2A, ACP, export, and stdio bridging."""

import click

from vertebra.cli.ai.a2a import a2a, a2a_card, a2a_send
from vertebra.cli.ai.acp import acp, acp_connect
from vertebra.cli.ai.bot import bot, bot_dev, bot_inspect, bot_verify
from vertebra.cli.ai.bridge import bridge, run_stdio_bridge
from vertebra.cli.ai.export import export, export_aistudio
from vertebra.cli.ai.mcp import (
    call_mcp_tool,
    export_tool_spec,
    inspect_mcp,
    install_mcp,
    is_litestar_mcp_app,
    list_mcp_resources,
    list_mcp_skills,
    list_mcp_tools,
    mcp,
    validate_mcp,
)
from vertebra.cli.ai.models import (
    ModelBundleManifest,
    ModelFileEntry,
    list_models,
    models,
    pull_model,
    stage_model,
    warm_model,
)
from vertebra.cli.plugin_registry import VertebraGroup

__all__ = (
    "ModelBundleManifest",
    "ModelFileEntry",
    "a2a",
    "a2a_card",
    "a2a_send",
    "acp",
    "acp_connect",
    "ai",
    "bot",
    "bot_dev",
    "bot_inspect",
    "bot_verify",
    "bridge",
    "call_mcp_tool",
    "export",
    "export_aistudio",
    "export_tool_spec",
    "inspect_mcp",
    "install_mcp",
    "is_litestar_mcp_app",
    "list_mcp_resources",
    "list_mcp_skills",
    "list_mcp_tools",
    "list_models",
    "mcp",
    "models",
    "pull_model",
    "run_stdio_bridge",
    "stage_model",
    "validate_mcp",
    "warm_model",
)


@click.group(cls=VertebraGroup)
def ai() -> None:
    """AI embedding model management, Model Context Protocol (MCP), Agent-to-Agent (A2A), ACP, and export tooling."""


ai.add_command(models)
ai.add_command(mcp)
ai.add_command(a2a)
ai.add_command(acp)
ai.add_command(bot)
ai.add_command(bridge)
ai.add_command(export)
