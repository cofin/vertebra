"""Native ``vtb db`` Click command group wrapping Advanced Alchemy migrations and shell."""

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, cast

import click
from click.core import ParameterSource

from vertebra.cli.plugin_registry import VertebraEnv, VertebraGroup
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import ensure_module, import_optional

try:
    from advanced_alchemy.cli import add_migration_commands
except ImportError as exc:
    raise MissingDependencyError(
        "advanced-alchemy",
        install_package="advanced-alchemy",
    ) from exc

if TYPE_CHECKING:
    from vertebra.extensions.alchemy.native import AlchemyPlugin

__all__ = (
    "db_group",
    "get_alchemy_plugin",
    "register_alchemy_cli",
)


def get_alchemy_plugin(app: Any) -> "AlchemyPlugin | None":
    """Return the registered ``AlchemyPlugin`` attached to ``app``, or ``None`` if absent."""
    if app is None:
        return None
    alchemy_plugin_cls = ensure_module("vertebra.extensions.alchemy.native").AlchemyPlugin

    plugins = getattr(app, "plugins", None)
    if plugins is not None and hasattr(plugins, "get"):
        try:
            found = plugins.get(alchemy_plugin_cls)
            if isinstance(found, alchemy_plugin_cls):
                return cast("AlchemyPlugin", found)
        except KeyError:
            pass
    state = getattr(app, "state", None)
    if isinstance(state, Mapping):
        candidate = state.get("alchemy_plugin")
        if isinstance(candidate, alchemy_plugin_cls):
            return cast("AlchemyPlugin", candidate)
    return None


@click.group(cls=VertebraGroup, name="db")
def db_group() -> None:
    """Manage SQLAlchemy database migrations, fixtures, and interactive shell."""
    import_optional("vertebra.extensions.sqlalchemy.alembic")
    ctx = click.get_current_context()
    env = _resolve_env_from_context(ctx)
    state = _ensure_cli_state_dict(ctx)
    if env is not None:
        state["app"] = env
        plugin = get_alchemy_plugin(env.app)
        if plugin is not None and not state.get("configs"):
            state["configs"] = list(plugin.config)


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
    """Store explicit ``--config`` / ``ALCHEMY_CONFIG`` overrides on the Click context dictionary."""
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


def _configure_db_group(group: click.Group) -> None:
    """Attach standalone config options and mount all Advanced Alchemy migration commands."""
    group.params.extend(
        [
            click.Option(
                ["--config", "-c"],
                help="Dotted or colon path to SQLAlchemy config(s) or factory callable (env: ALCHEMY_CONFIG)",
                required=False,
                default=None,
                type=str,
                envvar="ALCHEMY_CONFIG",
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
    add_migration_commands(group)


def register_alchemy_cli(cli: click.Group) -> None:
    """Mount ``db_group`` on ``cli`` as ``db``."""
    cli.add_command(db_group, name="db")


_configure_db_group(cast("click.Group", db_group))
