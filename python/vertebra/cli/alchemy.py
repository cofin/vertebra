"""Advanced Alchemy backend integration for the unified ``vtb db`` Click command group."""

import os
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
from vertebra.utils.module_loader import import_optional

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
    "prepare_alchemy_cli_context",
    "register_alchemy_cli",
)


def get_alchemy_plugin(app: Any) -> "AlchemyPlugin | None":
    """Return the registered ``AlchemyPlugin`` attached to ``app``, or ``None`` if absent."""
    return cast(
        "AlchemyPlugin | None",
        find_app_plugin(
            app,
            module_path="vertebra.extensions.alchemy.native",
            class_name="AlchemyPlugin",
            state_key="alchemy_plugin",
        ),
    )


def prepare_alchemy_cli_context(ctx: click.Context) -> None:
    """Populate Click state with Advanced Alchemy configs from the app plugin or env."""
    import_optional("vertebra.extensions.sqlalchemy.alembic")
    env = resolve_env_from_context(ctx)
    state = ensure_cli_state_dict(ctx)
    if not state.get("config_path"):
        env_cfg = os.environ.get("ALCHEMY_CONFIG", "").strip()
        if env_cfg:
            state["config_path"] = env_cfg
    if env is not None:
        state["app"] = env
        if not state.get("config_path") and not state.get("configs"):
            plugin = get_alchemy_plugin(env.app)
            if plugin is not None:
                state["configs"] = list(plugin.config)


@click.group(cls=VertebraGroup, name="db")
def db_group() -> None:
    """Manage SQLAlchemy database migrations, fixtures, and interactive shell."""
    prepare_alchemy_cli_context(click.get_current_context())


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
    add_migration_commands(group)


def register_alchemy_cli(cli: click.Group) -> None:
    """Register the Alchemy backend on the unified ``db`` group of ``cli`` without overwriting."""
    register_db_backend(cli, "alchemy")


_configure_db_group(cast("click.Group", db_group))
