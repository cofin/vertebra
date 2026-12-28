"""Native ``vtb sqlspec`` Click command group wrapping SQLSpec migration commands."""

import sys
import threading
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import click
from click.core import ParameterSource

from vertebra.cli.plugin_registry import VertebraEnv, VertebraGroup
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import ensure_module

try:
    from sqlspec.cli import add_migration_commands
    from sqlspec.utils.config_tools import discover_config_from_pyproject, resolve_config_sync
except ImportError as exc:
    raise MissingDependencyError(
        "sqlspec",
        install_package="sqlspec",
    ) from exc

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.native import SQLSpecPlugin

__all__ = (
    "get_sqlspec_plugin",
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
    if app is None:
        return None
    sqlspec_plugin_cls = ensure_module("vertebra.extensions.sqlspec.native").SQLSpecPlugin

    plugins = getattr(app, "plugins", None)
    if plugins is not None and hasattr(plugins, "get"):
        try:
            found = plugins.get(sqlspec_plugin_cls)
            if isinstance(found, sqlspec_plugin_cls):
                return cast("SQLSpecPlugin", found)
        except KeyError:
            pass
    state = getattr(app, "state", None)
    if isinstance(state, Mapping):
        candidate = state.get("sqlspec_plugin")
        if isinstance(candidate, sqlspec_plugin_cls):
            return cast("SQLSpecPlugin", candidate)
    return None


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


@click.group(cls=_SQLSpecCLIGroup, name="sqlspec")
def sqlspec_group() -> None:
    """Manage SQLSpec database migrations."""
    ctx = click.get_current_context()
    env = _resolve_env_from_context(ctx)
    state = _ensure_cli_state_dict(ctx)
    if env is not None:
        state["app"] = env

    config_path = state.get("config_path")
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


def _ensure_cli_state_dict(ctx: click.Context) -> dict[str, Any]:
    """Normalize ``ctx.obj`` into a mutable dictionary while preserving any attached ``VertebraEnv``."""
    current = ctx.obj
    if isinstance(current, dict):
        return current
    state: dict[str, Any] = {}
    if current is not None:
        state["app"] = current
    ctx.obj = state
    return state


def _config_option_callback(ctx: click.Context, param: click.Parameter, value: str | None) -> str | None:
    """Store explicit ``--config`` / ``SQLSPEC_CONFIG`` overrides on the Click context dictionary."""
    if value is None or not value.strip():
        return None
    state = _ensure_cli_state_dict(ctx)
    source = ctx.get_parameter_source(param.name or "config") if hasattr(ctx, "get_parameter_source") else None
    current_source = state.get("config_source")
    if source == ParameterSource.ENVIRONMENT and current_source == ParameterSource.COMMANDLINE:
        return value
    state["config_path"] = value
    state["config_source"] = source
    return value


def _validate_config_option_callback(ctx: click.Context, _param: click.Parameter, value: bool) -> bool:
    """Store ``--validate-config`` on the Click context dictionary when enabled."""
    if value:
        state = _ensure_cli_state_dict(ctx)
        state["validate_config"] = True
    return value


def _resolve_env_from_context(ctx: click.Context) -> VertebraEnv | None:
    """Locate a ``VertebraEnv`` on ``ctx`` or its root Click context, if present."""
    for candidate_ctx in (ctx, ctx.find_root()):
        obj = candidate_ctx.obj
        if isinstance(obj, VertebraEnv):
            return obj
        if isinstance(obj, dict):
            nested = obj.get("app")
            if isinstance(nested, VertebraEnv):
                return nested
    return None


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
                callback=_config_option_callback,
            ),
            click.Option(
                ["--validate-config"],
                is_flag=True,
                default=False,
                help="Validate configuration before executing migrations",
                expose_value=False,
                callback=_validate_config_option_callback,
            ),
        ]
    )
    add_migration_commands(cast("Any", group))


def register_sqlspec_cli(cli: click.Group) -> None:
    """Mount ``sqlspec_group`` on ``cli`` as ``sqlspec`` and as ``db`` when unused."""
    if "sqlspec" not in cli.commands:
        cli.add_command(sqlspec_group, name="sqlspec")
    if "db" not in cli.commands:
        cli.add_command(sqlspec_group, name="db")


_configure_sqlspec_group(cast("click.Group", sqlspec_group))
