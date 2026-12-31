"""SQLSpec backend integration for the unified ``vtb db`` Click command group."""

import os
import sys
import threading
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import click

from vertebra.cli.db import register_db_backend
from vertebra.cli.plugin_registry import (
    VertebraGroup,
    config_option_callback,
    ensure_cli_state_dict,
    find_app_plugin,
    resolve_env_from_context,
    validate_config_option_callback,
)
from vertebra.typing import MissingDependencyError

try:
    from sqlspec.exceptions import MissingDependencyError as SQLSpecMissingDependencyError
    from sqlspec.utils.config_tools import discover_config_from_pyproject, resolve_config_sync
except ImportError as exc:
    raise MissingDependencyError(
        "sqlspec",
        install_package="sqlspec",
    ) from exc

try:
    from sqlspec.cli import add_migration_commands
except (ImportError, SQLSpecMissingDependencyError) as exc:
    raise MissingDependencyError(
        "sqlspec[cli]",
        install_package="sqlspec[cli]",
    ) from exc

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.native import SQLSpecPlugin

__all__ = (
    "get_sqlspec_plugin",
    "prepare_sqlspec_cli_context",
    "register_sqlspec_cli",
    "sqlspec_group",
)

_SYS_PATH_LOCK = threading.Lock()


class _SQLSpecCLIGroup(VertebraGroup):
    """Click group accepting ``aliases`` on ``command()`` and routing alias names."""

    def __init__(
        self,
        name: str | None = None,
        commands: dict[str, click.Command] | Sequence[click.Command] | None = None,
        **attrs: Any,
    ) -> None:
        """Initialize the group and command alias table."""
        self._command_aliases: dict[str, str] = {}
        super().__init__(name=name, commands=commands, **attrs)

    def command(self, *args: Any, **kwargs: Any) -> Any:
        """Pop ``aliases`` before delegating to ``VertebraGroup.command`` and record alias mappings."""
        raw_aliases = kwargs.pop("aliases", None)
        aliases: tuple[str, ...] = (
            tuple(alias for alias in raw_aliases if isinstance(alias, str) and alias)
            if isinstance(raw_aliases, Sequence) and not isinstance(raw_aliases, (str, bytes))
            else ()
        )
        result = super().command(*args, **kwargs)
        if not aliases:
            return result
        if isinstance(result, click.Command):
            if result.name is not None:
                for alias in aliases:
                    self._command_aliases[alias] = result.name
            return result

        def _register_with_aliases(func: Callable[..., Any]) -> click.Command:
            cmd: click.Command = result(func)
            if cmd.name is not None:
                for alias in aliases:
                    self._command_aliases[alias] = cmd.name
            return cmd

        return _register_with_aliases

    def get_command(self, ctx: click.Context, cmd_name: str) -> click.Command | None:
        """Resolve registered command aliases before delegating to ``VertebraGroup.get_command``."""
        canonical = self._command_aliases.get(cmd_name, cmd_name)
        return super().get_command(ctx, canonical)


def get_sqlspec_plugin(app: Any) -> "SQLSpecPlugin | None":
    """Return the registered ``SQLSpecPlugin`` attached to ``app``, or ``None`` if absent."""
    return cast(
        "SQLSpecPlugin | None",
        find_app_plugin(
            app,
            module_path="vertebra.extensions.sqlspec.native",
            class_name="SQLSpecPlugin",
            state_key="sqlspec_plugin",
        ),
    )


def _resolve_config_paths(raw_paths: str) -> list[Any]:
    """Resolve comma-separated SQLSpec config import paths into a flat list of config instances."""
    cwd = str(Path.cwd())
    with _SYS_PATH_LOCK:
        cwd_added = False
        if cwd not in sys.path:
            sys.path.insert(0, cwd)
            cwd_added = True
        try:
            configs: list[Any] = []
            for segment in raw_paths.split(","):
                cleaned = segment.strip()
                if not cleaned:
                    continue
                resolved: Any = resolve_config_sync(cleaned)
                if isinstance(resolved, Sequence) and not isinstance(resolved, (str, bytes)):
                    configs.extend(resolved)
                else:
                    configs.append(resolved)
            return configs
        finally:
            if cwd_added and cwd in sys.path:
                sys.path.remove(cwd)


def prepare_sqlspec_cli_context(ctx: click.Context) -> None:
    """Populate Click state with SQLSpec configs from ``--config``, app plugin, env, or ``pyproject.toml``."""
    env = resolve_env_from_context(ctx)
    state = ensure_cli_state_dict(ctx)
    if env is not None:
        state["app"] = env

    config_path = state.get("config_path") or os.environ.get("SQLSPEC_CONFIG")
    if isinstance(config_path, str) and config_path.strip():
        state["configs"] = _resolve_config_paths(config_path)
        return

    if state.get("configs"):
        return

    if env is not None:
        plugin = get_sqlspec_plugin(env.app)
        if plugin is not None:
            state["configs"] = list(plugin.config)
            return

    discovered_path = discover_config_from_pyproject()
    if isinstance(discovered_path, str) and discovered_path.strip():
        state["configs"] = _resolve_config_paths(discovered_path)
        return

    state["configs"] = []


@click.group(cls=_SQLSpecCLIGroup, name="db")
def sqlspec_group() -> None:
    """Manage SQLSpec database migrations."""
    prepare_sqlspec_cli_context(click.get_current_context())


def _configure_sqlspec_group(group: click.Group) -> None:
    """Attach standalone config options and mount all SQLSpec migration commands."""
    group.params.extend(
        [
            click.Option(
                ["--config", "-c"],
                help="Dotted or colon path to SQLSpec config(s) or factory callable (env: SQLSPEC_CONFIG)",
                required=False,
                default=None,
                type=str,
                envvar="SQLSPEC_CONFIG",
                expose_value=False,
                callback=config_option_callback,
            ),
            click.Option(
                ["--validate-config"],
                is_flag=True,
                default=False,
                help="Validate configuration before executing migrations",
                expose_value=False,
                callback=validate_config_option_callback,
            ),
        ]
    )
    add_migration_commands(cast("Any", group))


def register_sqlspec_cli(cli: click.Group) -> None:
    """Register the SQLSpec backend on the unified ``db`` group of ``cli``."""
    register_db_backend(cli, "sqlspec")


_configure_sqlspec_group(cast("click.Group", sqlspec_group))
