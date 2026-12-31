"""Consolidated ``vtb ai`` CLI group with lazy submodule loading."""

import sys
import types
from typing import TYPE_CHECKING, Any

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.cli.ai._helpers import (
        adapter_dev_loop_supported,
        collect_mcp_tools,
        find_mcp_target,
        flatten_exception_leaves,
        run_bot_dev_loops,
        verify_bot_adapters,
    )
    from vertebra.cli.ai.commands import (
        ai,
        bridge,
        call,
        export,
        install,
        run_stdio_bridge,
    )
    from vertebra.cli.ai.inspect import inspect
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

__all__ = (
    "ModelBundleManifest",
    "ModelFileEntry",
    "adapter_dev_loop_supported",
    "ai",
    "bridge",
    "call",
    "collect_mcp_tools",
    "export",
    "find_mcp_target",
    "flatten_exception_leaves",
    "inspect",
    "install",
    "list_models",
    "models",
    "pull_model",
    "run_bot_dev_loops",
    "run_stdio_bridge",
    "send",
    "stage_model",
    "verify_bot_adapters",
    "warm_model",
)

__lazy_modules__ = [
    "vertebra.cli.ai._helpers",
    "vertebra.cli.ai.commands",
    "vertebra.cli.ai.inspect",
    "vertebra.cli.ai.models",
    "vertebra.cli.ai.send",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "ModelBundleManifest": ("vertebra.cli.ai.models", "ModelBundleManifest"),
    "ModelFileEntry": ("vertebra.cli.ai.models", "ModelFileEntry"),
    "adapter_dev_loop_supported": ("vertebra.cli.ai._helpers", "adapter_dev_loop_supported"),
    "ai": ("vertebra.cli.ai.commands", "ai"),
    "bridge": ("vertebra.cli.ai.commands", "bridge"),
    "call": ("vertebra.cli.ai.commands", "call"),
    "collect_mcp_tools": ("vertebra.cli.ai._helpers", "collect_mcp_tools"),
    "export": ("vertebra.cli.ai.commands", "export"),
    "find_mcp_target": ("vertebra.cli.ai._helpers", "find_mcp_target"),
    "flatten_exception_leaves": ("vertebra.cli.ai._helpers", "flatten_exception_leaves"),
    "inspect": ("vertebra.cli.ai.inspect", "inspect"),
    "install": ("vertebra.cli.ai.commands", "install"),
    "list_models": ("vertebra.cli.ai.models", "list_models"),
    "models": ("vertebra.cli.ai.models", "models"),
    "pull_model": ("vertebra.cli.ai.models", "pull_model"),
    "run_bot_dev_loops": ("vertebra.cli.ai._helpers", "run_bot_dev_loops"),
    "run_stdio_bridge": ("vertebra.cli.ai.commands", "run_stdio_bridge"),
    "send": ("vertebra.cli.ai.send", "send"),
    "stage_model": ("vertebra.cli.ai.models", "stage_model"),
    "verify_bot_adapters": ("vertebra.cli.ai._helpers", "verify_bot_adapters"),
    "warm_model": ("vertebra.cli.ai.models", "warm_model"),
}

_SHADOWED_COMMANDS: frozenset[str] = frozenset({"inspect", "models", "send"})

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)


class _AiCliModule(types.ModuleType):
    """Keep Click commands bound on the package when identically named submodules finish loading."""

    def __setattr__(self, name: str, value: Any) -> None:
        if (
            name in _SHADOWED_COMMANDS
            and isinstance(value, types.ModuleType)
            and value.__name__ == f"{__name__}.{name}"
        ):
            super().__setattr__(name, getattr(value, name))
            return
        super().__setattr__(name, value)


sys.modules[__name__].__class__ = _AiCliModule
