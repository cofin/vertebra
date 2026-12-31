"""Command line interface for Vertebra."""

from pathlib import Path
from typing import TYPE_CHECKING, Any

import click

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.cli.plugin_registry import (
        CLIPlugin,
        CLIPluginProtocol,
        VertebraEnv,
        VertebraExtensionGroup,
        VertebraGroup,
    )

    cli: VertebraExtensionGroup

__all__ = (
    "CLIPlugin",
    "CLIPluginProtocol",
    "VertebraEnv",
    "VertebraExtensionGroup",
    "VertebraGroup",
    "cli",
)

_PLUGIN_EXPORTS: dict[str, tuple[str, str]] = {
    "CLIPlugin": ("vertebra.cli.plugin_registry", "CLIPlugin"),
    "CLIPluginProtocol": ("vertebra.cli.plugin_registry", "CLIPluginProtocol"),
    "VertebraEnv": ("vertebra.cli.plugin_registry", "VertebraEnv"),
    "VertebraExtensionGroup": ("vertebra.cli.plugin_registry", "VertebraExtensionGroup"),
    "VertebraGroup": ("vertebra.cli.plugin_registry", "VertebraGroup"),
}


_LAZY_SUBCOMMANDS: dict[str, tuple[str, str]] = {
    "ai": ("vertebra.cli.ai", "ai"),
    "build": ("vertebra.cli.build", "build"),
    "convert": ("vertebra.cli.convert", "convert"),
    "db": ("vertebra.cli.db", "db"),
    "dev": ("vertebra.cli.dev", "dev"),
    "doctor": ("vertebra.cli.doctor", "doctor"),
    "info": ("vertebra.cli.inspect_cmd", "info"),
    "init": ("vertebra.cli.init", "init"),
    "js": ("vertebra.cli.js", "js"),
    "queues": ("vertebra.cli.queues", "queues"),
    "routes": ("vertebra.cli.inspect_cmd", "routes"),
    "run": ("vertebra.cli.run", "run"),
    "schema": ("vertebra.cli.inspect_cmd", "schema"),
    "shell": ("vertebra.cli.inspect_cmd", "shell"),
}


def _build_cli() -> Any:
    """Build the root Click extension group with lazy subcommand loading."""
    vertebra_mod = ensure_module("vertebra")
    plugin_registry = ensure_module("vertebra.cli.plugin_registry")

    @click.group(
        cls=plugin_registry.VertebraExtensionGroup,
        name="cli",
        lazy_subcommands=_LAZY_SUBCOMMANDS,
    )
    @click.option(
        "--app",
        "app_path",
        default=None,
        help="Application import path in MODULE:ATTR format",
    )
    @click.option(
        "--app-dir",
        "app_dir",
        type=click.Path(exists=True, file_okay=False, path_type=Path),
        default=None,
        help="Directory added to sys.path for application discovery",
    )
    @click.version_option(
        version=vertebra_mod.__version__,
        package_name="vertebra-core",
        prog_name="vertebra",
    )
    def root_cli(app_path: str | None = None, app_dir: Path | None = None) -> None:
        """HTTP/gRPC server, web framework, database drivers, object storage, and asset bundler for Python."""
        _ = (app_path, app_dir)

    return root_cli


def __getattr__(name: str) -> Any:
    """Lazy-load CLI group and plugin registry exports to prevent circular imports."""
    if name == "cli":
        value = _build_cli()
        globals()["cli"] = value
        return value
    target = _PLUGIN_EXPORTS.get(name)
    if target is not None:
        module_path, attr_name = target
        value = getattr(ensure_module(module_path), attr_name)
        globals()[name] = value
        return value
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


def __dir__() -> list[str]:
    """Return public export symbols and module globals for dir()."""
    return sorted(set(__all__) | set(globals().keys()))


if __name__ == "__main__":
    __getattr__("cli")()
