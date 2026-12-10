"""Consolidated ``vtb ai`` CLI group for embedding models, MCP, A2A, and stdio bridging."""

from __future__ import annotations

import click

from vertebra.cli.ai.a2a import a2a, a2a_card, a2a_send
from vertebra.cli.ai.acp import acp, acp_connect
from vertebra.cli.ai.bridge import bridge, run_stdio_bridge
from vertebra.cli.ai.mcp import (
    export_tool_spec,
    is_litestar_mcp_app,
    list_mcp_resources,
    list_mcp_skills,
    list_mcp_tools,
    mcp,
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
    "bridge",
    "export_tool_spec",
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
    "warm_model",
)


@click.group(cls=VertebraGroup)
def ai() -> None:
    """AI embedding model management, Model Context Protocol (MCP), Agent-to-Agent (A2A), and ACP tooling."""


ai.add_command(models)
ai.add_command(mcp)
ai.add_command(a2a)
ai.add_command(acp)
ai.add_command(bridge)
