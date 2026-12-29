"""Native ``vtb db`` Click command group wrapping Advanced Alchemy migrations and shell."""

from typing import TYPE_CHECKING, Any, cast

import click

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


@click.group(cls=VertebraGroup, name="db")
def db_group() -> None:
    """Manage SQLAlchemy database migrations, fixtures, and interactive shell."""
    import_optional("vertebra.extensions.sqlalchemy.alembic")
    ctx = click.get_current_context()
    env = resolve_env_from_context(ctx)
    state = ensure_cli_state_dict(ctx)
    if env is not None:
        state["app"] = env
        plugin = get_alchemy_plugin(env.app)
        if plugin is not None and not state.get("configs"):
            state["configs"] = list(plugin.config)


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
    """Mount ``db_group`` on ``cli`` as ``db``."""
    cli.add_command(db_group, name="db")


_configure_db_group(cast("click.Group", db_group))
