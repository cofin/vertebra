"""Consolidated ``vtb ai`` CLI group for inspecting, calling, sending, bridging, installing, exporting, and managing models."""

import click

from vertebra.cli.ai.bridge import bridge, run_stdio_bridge
from vertebra.cli.ai.call import call
from vertebra.cli.ai.export import export
from vertebra.cli.ai.inspect import inspect
from vertebra.cli.ai.install import install
from vertebra.cli.ai.models import (
    ModelBundleManifest,
    ModelFileEntry,
    list_models,
    models,
    pull_model,
    stage_model,
    warm_model,
)
from vertebra.cli.ai.send import send
from vertebra.cli.plugin_registry import VertebraGroup

__all__ = (
    "ModelBundleManifest",
    "ModelFileEntry",
    "ai",
    "bridge",
    "call",
    "export",
    "inspect",
    "install",
    "list_models",
    "models",
    "pull_model",
    "run_stdio_bridge",
    "send",
    "stage_model",
    "warm_model",
)


@click.group(cls=VertebraGroup)
def ai() -> None:
    """AI surface inspection, tool calling, agent messaging, stdio bridging, host install, export, and models."""


ai.add_command(inspect)
ai.add_command(call)
ai.add_command(send)
ai.add_command(bridge)
ai.add_command(install)
ai.add_command(export)
ai.add_command(models)
