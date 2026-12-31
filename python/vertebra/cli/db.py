"""Unified ``vtb db`` Click command group routing between SQLSpec and Advanced Alchemy backends."""

import contextlib
import os
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any, Literal, cast

import click

from vertebra.cli.errors import EXIT_CONFIG_ERROR, CLIError
from vertebra.cli.plugin_registry import (
    VertebraGroup,
    app_options,
    command_app_options_provided,
    config_option_callback,
    resolve_command_env,
    resolve_env_from_context,
    validate_config_option_callback,
)
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "DBBackend",
    "DatabaseCLIGroup",
    "create_db_group",
    "db",
    "register_db_backend",
)

type DBBackend = Literal["sqlspec", "alchemy"]

_VALID_BACKENDS: frozenset[str] = frozenset({"sqlspec", "alchemy"})


def _backend_option_callback(ctx: click.Context, _param: click.Parameter, value: str | None) -> str | None:
    """Store an explicit ``--backend`` selection on the Click context."""
    if value is not None and value.strip():
        ctx.meta["_vertebra_db_backend"] = value.strip().lower()
    return value


def _detect_app_backends(app: Any) -> set[DBBackend]:
    """Detect SQLSpec and Alchemy plugins attached to ``app`` without eagerly importing optional stacks."""
    detected: set[DBBackend] = set()
    if app is None:
        return detected
    compiled_mod = ensure_module("vertebra.server.routing.compiled")
    state = getattr(app, "state", None)
    if isinstance(state, Mapping):
        if "sqlspec_plugin" in state or "sqlspec" in state:
            detected.add("sqlspec")
        if "alchemy_plugin" in state:
            detected.add("alchemy")
    plugins = getattr(app, "plugins", None)
    if plugins is not None and isinstance(plugins, Iterable):
        for plugin in plugins:
            if compiled_mod.is_loaded_instance(plugin, "vertebra.extensions.sqlspec.native", "SQLSpecPlugin"):
                detected.add("sqlspec")
            elif compiled_mod.is_loaded_instance(plugin, "vertebra.extensions.alchemy.native", "AlchemyPlugin"):
                detected.add("alchemy")
    return detected


def _detect_standalone_backends(project_dir: Path | None = None) -> set[DBBackend]:
    """Detect standalone SQLSpec or Advanced Alchemy config via environment variables or ``pyproject.toml``."""
    detected: set[DBBackend] = set()
    if os.environ.get("SQLSPEC_CONFIG", "").strip():
        detected.add("sqlspec")
    if os.environ.get("ALCHEMY_CONFIG", "").strip() or os.environ.get("ADVANCED_ALCHEMY_CONNECTION_STRING", "").strip():
        detected.add("alchemy")
    pyproject_path = (project_dir or Path.cwd()) / "pyproject.toml"
    if pyproject_path.is_file():
        tomllib_mod = ensure_module("tomllib")
        with contextlib.suppress(OSError, tomllib_mod.TOMLDecodeError):
            data = tomllib_mod.loads(pyproject_path.read_text(encoding="utf-8"))
            tool = data.get("tool")
            if isinstance(tool, dict):
                sqlspec_sec = tool.get("sqlspec")
                if isinstance(sqlspec_sec, dict) and sqlspec_sec.get("config"):
                    detected.add("sqlspec")
                alchemy_sec = tool.get("advanced-alchemy")
                if isinstance(alchemy_sec, dict) and (
                    alchemy_sec.get("config") or alchemy_sec.get("connection_string")
                ):
                    detected.add("alchemy")
    return detected


def _load_backend_group(backend: DBBackend) -> click.Group:
    """Lazily load the concrete Click group for ``backend``."""
    if backend == "sqlspec":
        return cast("click.Group", ensure_module("vertebra.cli.sqlspec").sqlspec_group)
    return cast("click.Group", ensure_module("vertebra.cli.alchemy").db_group)


def _has_command_app_override(ctx: click.Context) -> bool:
    """Return True when command-level ``--app`` or ``--app-dir`` overrides root app discovery."""
    return ctx.meta.get("_vertebra_cmd_app_path") is not None or ctx.meta.get("_vertebra_cmd_app_dir") is not None


def _resolve_db_command_env(ctx: click.Context) -> Any:
    """Resolve ``VertebraEnv`` for ``ctx``, loading command-level overrides without clobbering CLI state."""
    if ctx.meta.get("_vertebra_cmd_env_resolved") is ctx:
        resolved = resolve_env_from_context(ctx)
        if resolved is not None:
            return resolved
    existing_state = dict(ctx.obj) if isinstance(ctx.obj, dict) else None
    env = resolve_command_env(ctx)
    if existing_state is not None:
        existing_state["app"] = env
        ctx.obj = existing_state
    return env


def _prepare_backend_context(ctx: click.Context, backend: DBBackend) -> None:
    """Populate Click state for ``backend`` before invoking a delegated database subcommand."""
    if backend == "sqlspec":
        ensure_module("vertebra.cli.sqlspec").prepare_sqlspec_cli_context(ctx)
        return
    ensure_module("vertebra.cli.alchemy").prepare_alchemy_cli_context(ctx)


class DatabaseCLIGroup(VertebraGroup):
    """Unified ``vtb db`` Click group routing commands to SQLSpec or Advanced Alchemy."""

    def __init__(
        self,
        name: str | None = "db",
        commands: "dict[str, click.Command] | None" = None,
        *,
        backends: Iterable[DBBackend] = (),
        **attrs: Any,
    ) -> None:
        """Initialize the unified database CLI group with optional pre-registered backends."""
        super().__init__(name=name, commands=commands, **attrs)
        self._registered_backends: set[DBBackend] = set(backends)

    @property
    def registered_backends(self) -> frozenset[DBBackend]:
        """Return the set of database backends explicitly registered on this group."""
        return frozenset(self._registered_backends)

    def register_backend(self, backend: DBBackend) -> None:
        """Record ``backend`` on this group without overwriting other registered backends."""
        self._registered_backends.add(backend)

    def __copy__(self) -> "DatabaseCLIGroup":
        """Shallow-copy the group with an isolated ``_registered_backends`` set."""
        cls = type(self)
        cloned = cls.__new__(cls)
        cloned.__dict__.update(self.__dict__)
        cloned.commands = dict(self.commands)
        cloned._registered_backends = set(self._registered_backends)
        return cloned

    def _merge_state_from(self, other: click.Group) -> None:
        """Merge registered backend state from a context-scoped group copy."""
        if isinstance(other, DatabaseCLIGroup):
            self._registered_backends.update(other._registered_backends)

    def resolve_backend(self, ctx: click.Context, *, allow_none: bool = False) -> DBBackend | None:
        """Resolve the active database backend from ``--backend``, app plugins, or standalone config.

        Raises:
            CLIError: When ``allow_none`` is False and either zero or multiple backends match.
        """
        explicit = ctx.meta.get("_vertebra_db_backend") or ctx.params.get("backend")
        if explicit is None:
            env_backend = os.environ.get("VERTEBRA_DB_BACKEND", "").strip().lower()
            explicit = env_backend or None
        if isinstance(explicit, str) and explicit:
            lowered = explicit.lower()
            if lowered not in _VALID_BACKENDS:
                raise CLIError(
                    f"Unsupported database backend {explicit!r}.",
                    hint="Expected 'sqlspec' or 'alchemy'.",
                    exit_code=EXIT_CONFIG_ERROR,
                )
            return cast("DBBackend", lowered)

        if _has_command_app_override(ctx):
            env = _resolve_db_command_env(ctx)
            candidates: set[DBBackend] = _detect_app_backends(env.app)
        else:
            env = resolve_env_from_context(ctx)
            if env is None and command_app_options_provided(ctx):
                env = _resolve_db_command_env(ctx)

            candidates = set(self._registered_backends)
            if env is not None:
                candidates.update(_detect_app_backends(env.app))

        if len(candidates) == 1:
            return next(iter(candidates))
        if len(candidates) > 1:
            if allow_none:
                return None
            raise CLIError(
                "Both SQLSpec and Alchemy database backends are registered on this application.",
                hint="Pass --backend sqlspec or --backend alchemy (or set VERTEBRA_DB_BACKEND).",
                exit_code=EXIT_CONFIG_ERROR,
            )

        standalone = _detect_standalone_backends(env.cwd if env is not None else None)
        if len(standalone) == 1:
            return next(iter(standalone))
        if len(standalone) > 1:
            if allow_none:
                return None
            raise CLIError(
                "Both SQLSpec and Alchemy database configurations were detected.",
                hint="Pass --backend sqlspec or --backend alchemy (or set VERTEBRA_DB_BACKEND).",
                exit_code=EXIT_CONFIG_ERROR,
            )

        if allow_none:
            return None
        raise CLIError(
            "No database backend could be detected.",
            hint=(
                "Attach SQLSpecPlugin or AlchemyPlugin to your app, configure [tool.sqlspec] or "
                "[tool.advanced-alchemy], or pass --backend sqlspec|alchemy."
            ),
            exit_code=EXIT_CONFIG_ERROR,
        )

    def list_commands(self, ctx: click.Context) -> list[str]:
        """List subcommands for the resolved backend, or an empty list when none or ambiguous."""
        backend = self.resolve_backend(ctx, allow_none=True)
        if backend is None:
            return sorted(super().list_commands(ctx))
        target_group = _load_backend_group(backend)
        return sorted(set(super().list_commands(ctx)) | set(target_group.list_commands(ctx)))

    def get_command(self, ctx: click.Context, cmd_name: str) -> click.Command | None:
        """Resolve ``cmd_name`` on the active database backend group."""
        local_cmd = super().get_command(ctx, cmd_name)
        if local_cmd is not None:
            return local_cmd
        backend = self.resolve_backend(ctx, allow_none=False)
        if backend is None:
            return None
        ctx.meta["_vertebra_db_resolved_backend"] = backend
        target_group = _load_backend_group(backend)
        return target_group.get_command(ctx, cmd_name)

    def format_help(self, ctx: click.Context, formatter: click.HelpFormatter) -> None:
        """Render help text, noting backend selection when no single backend is active."""
        super().format_help(ctx, formatter)
        backend = self.resolve_backend(ctx, allow_none=True)
        if backend is None:
            with formatter.section("Backends"):
                formatter.write_text(
                    "Pass --backend sqlspec or --backend alchemy (or attach SQLSpecPlugin / AlchemyPlugin "
                    "to your application) to list and run migration commands."
                )


def create_db_group(*, backends: Iterable[DBBackend] = ()) -> DatabaseCLIGroup:
    """Construct the unified ``vtb db`` Click group with shared backend and config options."""

    @click.group(cls=DatabaseCLIGroup, name="db", backends=backends)
    @app_options
    @click.option(
        "--backend",
        "backend",
        type=click.Choice(["sqlspec", "alchemy"], case_sensitive=False),
        default=None,
        envvar="VERTEBRA_DB_BACKEND",
        expose_value=False,
        is_eager=True,
        callback=_backend_option_callback,
        help="Database migration backend (auto-detected when a single plugin or config is active).",
    )
    @click.option(
        "--config",
        "-c",
        help="Dotted or colon path to database config(s) or factory callable.",
        required=False,
        default=None,
        type=str,
        expose_value=False,
        callback=config_option_callback,
    )
    @click.option(
        "--validate-config",
        is_flag=True,
        default=False,
        help="Validate configuration before executing migrations.",
        expose_value=False,
        callback=validate_config_option_callback,
    )
    def _db_group() -> None:
        """Manage database migrations, fixtures, and interactive shell."""
        ctx = click.get_current_context()
        if _has_command_app_override(ctx) or (
            resolve_env_from_context(ctx) is None and command_app_options_provided(ctx)
        ):
            _resolve_db_command_env(ctx)
        resolved = ctx.meta.get("_vertebra_db_resolved_backend")
        if resolved not in _VALID_BACKENDS:
            resolved = cast("DatabaseCLIGroup", ctx.command).resolve_backend(ctx, allow_none=False)
        if resolved is not None:
            _prepare_backend_context(ctx, cast("DBBackend", resolved))

    return _db_group


def register_db_backend(cli: click.Group, backend: DBBackend) -> DatabaseCLIGroup:
    """Mount or update the unified ``db`` group on ``cli`` with ``backend`` registered."""
    existing = cli.commands.get("db")
    if isinstance(existing, DatabaseCLIGroup):
        existing.register_backend(backend)
        return existing
    group = create_db_group(backends=(backend,))
    if existing is None:
        cli.add_command(group, name="db")
    return group


db: DatabaseCLIGroup = create_db_group()
