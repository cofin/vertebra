"""Pluggable CLI extension registry, VertebraEnv discovery, and CLIPluginProtocol support."""

import contextlib
import copy
import functools
import importlib.metadata
import inspect
import logging
import os
import re
import sys
import weakref
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import click
import msgspec
from click.core import ParameterSource

from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import (
    ensure_module,
    parse_factory_expression,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from vertebra.cli.errors import CLIError
    from vertebra.framework.plugins import CLIPlugin, CLIPluginProtocol
    from vertebra.supervisor.integration import (
        ensure_vertebra_integration,
        enter_app_server_lifespan,
    )
    from vertebra.supervisor.integration import extract_offload_config_json as extract_offload_config_json

__all__ = (
    "AUTODISCOVER_PATHS",
    "CLIPlugin",
    "CLIPluginProtocol",
    "VertebraEnv",
    "VertebraExtensionGroup",
    "VertebraGroup",
    "app_options",
    "command_app_options_provided",
    "config_option_callback",
    "discover_entry_point_commands",
    "ensure_cli_state_dict",
    "ensure_vertebra_integration",
    "enter_app_server_lifespan",
    "find_app_plugin",
    "register_app_cli_plugins",
    "resolve_cli_app_dir",
    "resolve_cli_app_path",
    "resolve_command_env",
    "resolve_env_from_context",
    "validate_config_option_callback",
)

logger = logging.getLogger(__name__)

AUTODISCOVER_PATHS: tuple[str, ...] = (
    "app.py",
    "application.py",
    "asgi.py",
    "wsgi.py",
    "app/__init__.py",
    "application/__init__.py",
)

_AUTODISCOVER_ATTRS: tuple[str, ...] = (
    "app",
    "application",
    "create_app",
    "make_app",
)

_APP_SPLIT_RE = re.compile(r":(?![\\/])")
_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "CLIPlugin": ("vertebra.framework.plugins", "CLIPlugin"),
    "CLIPluginProtocol": ("vertebra.framework.plugins", "CLIPluginProtocol"),
    "ensure_vertebra_integration": ("vertebra.supervisor.integration", "ensure_vertebra_integration"),
    "enter_app_server_lifespan": ("vertebra.supervisor.integration", "enter_app_server_lifespan"),
}

_CLI_PLUGINS_GROUP = "vertebra.cli.plugins"
_APP_CLI_PLUGIN_SPECS: tuple[tuple[str, str, str, str, str], ...] = (
    (
        "alchemy",
        "vertebra.extensions.alchemy.native",
        "AlchemyPlugin",
        "vertebra.cli.alchemy",
        "register_alchemy_cli",
    ),
    (
        "sqlspec",
        "vertebra.extensions.sqlspec.native",
        "SQLSpecPlugin",
        "vertebra.cli.sqlspec",
        "register_sqlspec_cli",
    ),
)


class VertebraEnv(msgspec.Struct, frozen=True):
    """Resolved application environment injected into CLI commands and plugins."""

    app_path: str
    app: Any
    cwd: Path
    host: str | None = None
    port: int | None = None
    debug: bool = False
    pdb: bool = False
    is_app_factory: bool = False

    @classmethod
    def resolve_app_path(
        cls,
        app_path: str | None = None,
        app_dir: Path | None = None,
    ) -> str | None:
        """Resolve an application ``module:attr`` import path from explicit arg, env, pyproject.toml, or autodiscovery."""
        if app_path and app_path.strip():
            return app_path.strip()

        for env_key in ("VERTEBRA_APP", "LITESTAR_APP", "FLASK_APP"):
            env_val = os.environ.get(env_key, "").strip()
            if env_val:
                return env_val

        cwd = (app_dir or Path.cwd()).resolve()
        pyproject_app = _read_pyproject_app_path(cwd)
        if pyproject_app:
            return pyproject_app

        return _autodiscover_app_path(cwd)

    @classmethod
    def from_env(
        cls,
        app_path: str | None = None,
        app_dir: Path | None = None,
        *,
        native: bool = True,
    ) -> "VertebraEnv":
        """Load the target application and assemble a ``VertebraEnv``."""
        cwd = (app_dir or Path.cwd()).resolve()
        cwd_str = str(cwd)
        if cwd_str not in sys.path:
            sys.path.insert(0, cwd_str)

        resolved_path = cls.resolve_app_path(app_path, cwd)
        if not resolved_path:
            raise _config_cli_error(
                "Could not resolve application import path.",
                hint=(
                    "Pass --app MODULE:ATTR, set VERTEBRA_APP, LITESTAR_APP, or FLASK_APP, "
                    "or configure [tool.vertebra] app in pyproject.toml."
                ),
            )

        integration = ensure_module("vertebra.supervisor.integration")
        try:
            app, normalized_path, is_factory = integration._load_env_app(resolved_path, cwd)
        except ImproperConfigurationError as exc:
            raise _config_cli_error(str(exc)) from exc
        integration.ensure_vertebra_integration(app, native=native)
        debug_flag = bool(getattr(app, "debug", False)) or os.environ.get("LITESTAR_DEBUG") == "1"
        pdb_flag = bool(getattr(app, "pdb_on_exception", False)) or os.environ.get("LITESTAR_PDB") == "1"
        raw_port = os.environ.get("VERTEBRA_PORT") or os.environ.get("LITESTAR_PORT")
        port_val = int(raw_port) if raw_port and raw_port.isdigit() else None
        host_val = os.environ.get("VERTEBRA_HOST") or os.environ.get("LITESTAR_HOST")
        return cls(
            app_path=normalized_path,
            app=app,
            cwd=cwd,
            host=host_val,
            port=port_val,
            debug=debug_flag,
            pdb=pdb_flag,
            is_app_factory=is_factory,
        )


class VertebraGroup(click.Group):
    """Click group that injects ``app``, ``env``, and ``ctx`` into plugin command callbacks."""

    _is_vertebra_cli: bool = True
    group_class: type[click.Group] | type[type] | None = None

    def __init__(
        self,
        name: str | None = None,
        commands: "dict[str, click.Command] | Sequence[click.Command] | None" = None,
        **attrs: Any,
    ) -> None:
        """Initialize the VertebraGroup and wrap any initial commands for argument injection."""
        super().__init__(name=name, commands=commands, **attrs)
        self._registered_plugins: dict[int, weakref.ref[Any]] = {}
        self._registered_unweakrefable_plugins: list[Any] = []
        self._loaded_entry_point_groups: set[str] = set()
        for cmd in self.commands.values():
            self._wrap_command_tree(cmd)

    def add_command(self, cmd: click.Command, name: str | None = None) -> None:
        """Register a Click command or subgroup and enable ``app`` / ``env`` callback injection."""
        self._wrap_command_tree(cmd)
        super().add_command(cmd, name=name)

    def _wrap_command_tree(self, cmd: click.Command) -> None:
        if isinstance(cmd, click.Group):
            if cmd.callback is not None:
                cmd.callback = _inject_cli_args(cmd.callback, command_params=cmd.params)
            for sub in cmd.commands.values():
                self._wrap_command_tree(sub)
        elif cmd.callback is not None:
            cmd.callback = _inject_cli_args(cmd.callback, command_params=cmd.params)


VertebraGroup.group_class = VertebraGroup


class VertebraExtensionGroup(VertebraGroup):
    """Root ``vtb`` Click group that lazily loads subcommands, ``VertebraEnv``, and ``CLIPluginProtocol`` plugins."""

    _LAZY_SUBCOMMANDS: Mapping[str, tuple[str, str]] = {}

    def __init__(
        self,
        name: str | None = None,
        commands: "dict[str, click.Command] | Sequence[click.Command] | None" = None,
        *,
        lazy_subcommands: Mapping[str, tuple[str, str]] | None = None,
        **attrs: Any,
    ) -> None:
        """Initialize the root extension group."""
        super().__init__(name=name, commands=commands, **attrs)
        self._lazy_subcommands: dict[str, tuple[str, str]] = dict(
            lazy_subcommands if lazy_subcommands is not None else self._LAZY_SUBCOMMANDS
        )
        self._entry_points_loaded: bool = False

    def make_context(
        self,
        info_name: str | None,
        args: list[str],
        parent: click.Context | None = None,
        **extra: Any,
    ) -> click.Context:
        """Create the Click context without eagerly importing user application code."""
        ctx = super().make_context(info_name, args, parent, **extra)
        self._ensure_entry_points()
        return ctx

    def list_commands(self, ctx: click.Context) -> list[str]:
        """Return all registered, lazy, and context-scoped app plugin command names."""
        self._prepare(ctx)
        names = set(super().list_commands(ctx)) | set(self._lazy_subcommands.keys())
        app_group = ctx.meta.get("_vertebra_app_group")
        if isinstance(app_group, click.Group):
            names.update(app_group.commands.keys())
        env = ctx.obj if isinstance(ctx.obj, VertebraEnv) else None
        if env is not None and _is_flask_application(env.app):
            names.update(_collect_flask_cli_commands(env.app).keys())
        return sorted(names)

    def get_command(self, ctx: click.Context, cmd_name: str) -> click.Command | None:
        """Look up ``cmd_name`` lazily, deferring app loading until an app plugin or Flask command is needed."""
        self._ensure_entry_points()
        cmd = super().get_command(ctx, cmd_name)
        if cmd is None:
            lazy_target = self._lazy_subcommands.get(cmd_name)
            if lazy_target is not None:
                module_path, attr_name = lazy_target
                loaded = getattr(ensure_module(module_path), attr_name)
                self.add_command(loaded, name=cmd_name)
                cmd = self.commands.get(cmd_name)
        if cmd is not None:
            if isinstance(cmd, click.Group):
                self._prepare(ctx)
                app_group = ctx.meta.get("_vertebra_app_group")
                if isinstance(app_group, click.Group):
                    scoped_cmd = app_group.commands.get(cmd_name)
                    if isinstance(scoped_cmd, click.Group):
                        cloned_groups = cast(
                            "dict[str, click.Group]",
                            ctx.meta.setdefault("_vertebra_cloned_groups", {}),
                        )
                        if cloned_groups.get(cmd_name) is not scoped_cmd:
                            merged = copy.copy(cmd)
                            merged.commands = {**scoped_cmd.commands, **cmd.commands}
                            merge_state = getattr(merged, "_merge_state_from", None)
                            if callable(merge_state):
                                merge_state(scoped_cmd)
                            app_group.commands[cmd_name] = merged
                            cloned_groups[cmd_name] = merged
                            return merged
                        return scoped_cmd
            return cmd

        self._prepare(ctx)
        app_group = ctx.meta.get("_vertebra_app_group")
        if isinstance(app_group, click.Group):
            plugin_cmd = app_group.commands.get(cmd_name)
            if plugin_cmd is not None:
                return plugin_cmd

        env = ctx.obj if isinstance(ctx.obj, VertebraEnv) else None
        if env is not None and _is_flask_application(env.app):
            flask_cmd = _collect_flask_cli_commands(env.app).get(cmd_name)
            if flask_cmd is not None:
                return _wrap_flask_command(flask_cmd, env.app)

        app_load_error = ctx.meta.get("_vertebra_app_load_error")
        if isinstance(app_load_error, Exception):
            target = cast("str | None", ctx.meta.get("_vertebra_app_load_target"))
            raise _app_load_cli_error(target, app_load_error) from app_load_error
        return None

    def format_help(self, ctx: click.Context, formatter: click.HelpFormatter) -> None:
        """Prepare plugins when an application is discoverable and format CLI help output."""
        self._prepare(ctx)
        super().format_help(ctx, formatter)

    def _ensure_entry_points(self) -> None:
        if not self._entry_points_loaded:
            self._entry_points_loaded = True
            discover_entry_point_commands(self)

    def _get_or_create_app_group(self, ctx: click.Context) -> VertebraGroup:
        existing = ctx.meta.get("_vertebra_app_group")
        if isinstance(existing, VertebraGroup):
            return existing
        scoped = VertebraGroup(name=self.name)
        scoped._is_vertebra_cli = self._is_vertebra_cli
        cloned_groups: dict[str, click.Group] = {}
        for cmd_name, cmd in self.commands.items():
            if isinstance(cmd, click.Group):
                cloned = copy.copy(cmd)
                cloned.commands = dict(cmd.commands)
                scoped.commands[cmd_name] = cloned
                cloned_groups[cmd_name] = cloned
        ctx.meta["_vertebra_app_group"] = scoped
        ctx.meta["_vertebra_cloned_groups"] = cloned_groups
        return scoped

    def _prepare(self, ctx: click.Context) -> None:
        self._ensure_entry_points()

        env: VertebraEnv | None = ctx.obj if isinstance(ctx.obj, VertebraEnv) else None
        if env is not None:
            ctx.meta["_vertebra_app_load_error"] = None
            ctx.meta["_vertebra_app_load_target"] = None
            register_app_cli_plugins(self._get_or_create_app_group(ctx), env.app)
            return

        if ctx.meta.get("_vertebra_prepared"):
            return
        ctx.meta["_vertebra_prepared"] = True
        ctx.meta["_vertebra_app_load_error"] = None
        ctx.meta["_vertebra_app_load_target"] = None

        app_path = cast("str | None", ctx.params.get("app_path"))
        app_dir = cast("Path | None", ctx.params.get("app_dir"))
        candidate_path = VertebraEnv.resolve_app_path(app_path, app_dir)
        if candidate_path is not None:
            try:
                env = VertebraEnv.from_env(candidate_path, app_dir)
                ctx.obj = env
            except Exception as exc:
                ctx.meta["_vertebra_app_load_error"] = exc
                ctx.meta["_vertebra_app_load_target"] = candidate_path
                logger.debug("Deferred application load error for %r: %s", candidate_path, exc, exc_info=True)

        if env is not None:
            register_app_cli_plugins(self._get_or_create_app_group(ctx), env.app)


def discover_entry_point_commands(
    cli_group: click.Group,
    *,
    group: str = "vertebra.cli",
) -> list[str]:
    """Load and attach Click commands or hooks exposed via Python package entry points."""
    registered: list[str] = []
    loaded_groups: set[str] | None
    if isinstance(cli_group, VertebraGroup):
        loaded_groups = cli_group._loaded_entry_point_groups
    elif hasattr(cli_group, "__dict__"):
        loaded_groups = cli_group.__dict__.setdefault("_loaded_entry_point_groups", set())
    else:
        loaded_groups = None

    if loaded_groups is not None:
        if group in loaded_groups:
            return registered
        loaded_groups.add(group)

    try:
        eps = importlib.metadata.entry_points(group=group)
    except Exception:
        logger.debug("Failed to query entry points for group %r", group, exc_info=True)
        return registered

    reserved_lazy: Mapping[str, tuple[str, str]] = (
        cli_group._lazy_subcommands if isinstance(cli_group, VertebraExtensionGroup) else {}
    )
    for ep in eps:
        try:
            loaded = ep.load()
            if isinstance(loaded, click.Command):
                cmd_name = loaded.name or ep.name
                if cmd_name not in cli_group.commands and cmd_name not in reserved_lazy:
                    cli_group.add_command(loaded, name=cmd_name)
                    registered.append(cmd_name)
            elif callable(getattr(loaded, "on_cli_init", None)):
                loaded.on_cli_init(cli_group)
                registered.append(ep.name)
            elif callable(loaded):
                result = loaded(cli_group)
                if isinstance(result, click.Command):
                    cmd_name = result.name or ep.name
                    if cmd_name not in cli_group.commands and cmd_name not in reserved_lazy:
                        cli_group.add_command(result, name=cmd_name)
                registered.append(ep.name)
        except Exception as exc:
            logger.warning("Failed to load CLI entry-point plugin %r from group %r: %s", ep.name, group, exc)
            logger.debug("Entry-point plugin %r load traceback", ep.name, exc_info=True)
    return registered


def _plugin_tracking_containers(cli_group: click.Group) -> tuple[dict[int, weakref.ref[Any]], list[Any]]:
    if isinstance(cli_group, VertebraGroup):
        return cli_group._registered_plugins, cli_group._registered_unweakrefable_plugins
    if hasattr(cli_group, "__dict__"):
        weak_map = cast(
            "dict[int, weakref.ref[Any]]",
            cli_group.__dict__.setdefault("_registered_plugins", {}),
        )
        fallback = cast(
            "list[Any]",
            cli_group.__dict__.setdefault("_registered_unweakrefable_plugins", []),
        )
        return weak_map, fallback
    return {}, []


def _is_plugin_tracked(plugin: Any, weak_map: dict[int, weakref.ref[Any]], fallback: list[Any]) -> bool:
    ref = weak_map.get(id(plugin))
    if ref is not None and ref() is plugin:
        return True
    return any(existing is plugin for existing in fallback)


def _track_plugin(plugin: Any, weak_map: dict[int, weakref.ref[Any]], fallback: list[Any]) -> None:
    obj_id = id(plugin)

    def _discard(dead_ref: weakref.ref[Any]) -> None:
        if weak_map.get(obj_id) is dead_ref:
            weak_map.pop(obj_id, None)

    try:
        weak_map[obj_id] = weakref.ref(plugin, _discard)
    except TypeError:
        fallback.append(plugin)


def register_app_cli_plugins(cli_group: click.Group, app: Any) -> list[str]:
    """Invoke ``on_cli_init(cli_group)`` on any plugin attached to a Vertebra or host-framework application."""
    activated: list[str] = []
    if app is None:
        return activated

    weak_set, fallback = _plugin_tracking_containers(cli_group)
    integration = ensure_module("vertebra.supervisor.integration")

    for plugin in integration._collect_app_plugins(app):
        if _is_plugin_tracked(plugin, weak_set, fallback):
            continue
        hook = getattr(plugin, "on_cli_init", None)
        if callable(hook):
            _track_plugin(plugin, weak_set, fallback)
            hook(cli_group)
            activated.append(type(plugin).__name__)
        elif _register_builtin_app_cli_plugin(cli_group, plugin):
            _track_plugin(plugin, weak_set, fallback)
            activated.append(type(plugin).__name__)
    return activated


def _register_builtin_app_cli_plugin(cli_group: click.Group, plugin: Any) -> bool:
    """Mount built-in CLI command groups for recognized application plugins."""
    compiled_mod = ensure_module("vertebra.server.routing.compiled")
    for ep_name, plugin_mod, plugin_cls_name, cli_mod, cli_attr in _APP_CLI_PLUGIN_SPECS:
        if not compiled_mod.is_loaded_instance(plugin, plugin_mod, plugin_cls_name):
            continue
        registrar = _resolve_cli_plugin_entry_point(ep_name)
        if registrar is None:
            registrar = getattr(ensure_module(cli_mod), cli_attr)
        registrar(cli_group)
        return True
    return False


def _is_flask_application(app: Any) -> bool:
    return bool(ensure_module("vertebra.supervisor.integration").is_flask_app(app))


def _resolve_cli_plugin_entry_point(name: str) -> "Callable[[click.Group], Any] | None":
    """Return a callable entry point for ``name`` in ``vertebra.cli.plugins``, if registered."""
    try:
        eps = importlib.metadata.entry_points(group=_CLI_PLUGINS_GROUP)
    except ImportError:
        return None
    for ep in eps:
        if ep.name != name:
            continue
        try:
            loaded = ep.load()
        except ImportError:
            return None
        if callable(loaded):
            return cast("Callable[[click.Group], Any]", loaded)
    return None


def app_options[F: Callable[..., Any]](func: F) -> F:
    """Attach shared ``--app`` and ``--app-dir`` options to a Click command.

    Values passed on the command take precedence over root-level flags,
    ``VERTEBRA_APP``, ``[tool.vertebra].app``, and autodiscovery.
    """
    decorated = click.option(
        "--app-dir",
        "app_dir",
        type=click.Path(exists=True, file_okay=False, path_type=Path),
        default=None,
        expose_value=False,
        is_eager=True,
        callback=_store_command_app_dir,
        help="Directory added to sys.path for application discovery",
    )(func)
    return click.option(
        "--app",
        "app_path",
        default=None,
        expose_value=False,
        is_eager=True,
        callback=_store_command_app_path,
        help="Application import path in MODULE:ATTR format",
    )(decorated)


def command_app_options_provided(ctx: click.Context) -> bool:
    """Return True when ``--app`` or ``--app-dir`` was explicitly supplied at command or root level."""
    if ctx.meta.get("_vertebra_cmd_app_path") is not None or ctx.meta.get("_vertebra_cmd_app_dir") is not None:
        return True
    root_ctx = ctx.find_root()
    return root_ctx.params.get("app_path") is not None or root_ctx.params.get("app_dir") is not None


def resolve_command_env(ctx: click.Context) -> VertebraEnv:
    """Resolve or load ``VertebraEnv`` for ``ctx``, honoring command-level ``@app_options`` overrides."""
    env = _resolve_context_env(ctx)
    if env is not None:
        return env
    return _require_context_env(ctx)


def resolve_cli_app_dir(ctx: click.Context | None = None) -> Path | None:
    """Resolve the active ``--app-dir`` from command-level options or root CLI parameters."""
    active_ctx = ctx or click.get_current_context(silent=True)
    if active_ctx is None:
        return None
    cmd_dir = active_ctx.meta.get("_vertebra_cmd_app_dir")
    if isinstance(cmd_dir, Path):
        return cmd_dir
    root_ctx = active_ctx.find_root()
    root_dir = root_ctx.params.get("app_dir")
    return root_dir if isinstance(root_dir, Path) else None


def resolve_cli_app_path(
    explicit_app: str | None = None,
    *,
    ctx: click.Context | None = None,
) -> str:
    """Resolve the target ``module:attr`` string from a positional argument, ``--app``, env, or autodiscovery."""
    active_ctx = ctx or click.get_current_context(silent=True)
    app_dir_opt = resolve_cli_app_dir(active_ctx)
    if app_dir_opt is not None:
        resolved_dir = str(app_dir_opt.resolve())
        if resolved_dir not in sys.path:
            sys.path.insert(0, resolved_dir)

    if explicit_app and explicit_app.strip():
        target = explicit_app.strip()
        _validate_cli_app_target_syntax(target)
        return target

    app_path_opt: str | None = None
    if active_ctx is not None:
        cmd_app_path = active_ctx.meta.get("_vertebra_cmd_app_path")
        if isinstance(cmd_app_path, str) and cmd_app_path.strip():
            target = cmd_app_path.strip()
            _validate_cli_app_target_syntax(target)
            return target
        if app_dir_opt is None:
            if isinstance(active_ctx.obj, VertebraEnv):
                return active_ctx.obj.app_path
            root_ctx = active_ctx.find_root()
            if isinstance(root_ctx.obj, VertebraEnv):
                return root_ctx.obj.app_path
        root_ctx = active_ctx.find_root()
        raw_root_path = root_ctx.params.get("app_path")
        if isinstance(raw_root_path, str) and raw_root_path.strip():
            app_path_opt = raw_root_path.strip()

    resolved = VertebraEnv.resolve_app_path(app_path_opt, app_dir_opt)
    if resolved:
        _validate_cli_app_target_syntax(resolved)
        return resolved

    raise _config_cli_error(
        "Missing application import path.",
        hint=(
            "Pass APP (e.g. 'vtb run myapp:app'), '--app MODULE:ATTR', set VERTEBRA_APP, LITESTAR_APP, or FLASK_APP, "
            "or configure [tool.vertebra] app in pyproject.toml."
        ),
    )


def _inject_cli_args(
    func: "Callable[..., Any]",
    *,
    command_params: "Sequence[click.Parameter] | None" = None,
) -> "Callable[..., Any]":
    if getattr(func, "__vertebra_cli_wrapped__", False):
        return func

    try:
        sig = inspect.signature(func)
    except (TypeError, ValueError):
        return func

    click_param_names = {p.name for p in (command_params or ())}
    needs_app = "app" in sig.parameters and "app" not in click_param_names
    needs_env = "env" in sig.parameters and "env" not in click_param_names
    needs_ctx = "ctx" in sig.parameters and "ctx" not in click_param_names
    if not (needs_app or needs_env or needs_ctx):
        return func

    @click.pass_context
    @functools.wraps(func)
    def wrapped(ctx: click.Context, /, *args: Any, **kwargs: Any) -> Any:
        env = _resolve_context_env(ctx)
        if needs_app and "app" not in kwargs:
            if env is None:
                env = _require_context_env(ctx)
            kwargs["app"] = env.app
        if needs_env and "env" not in kwargs:
            if env is None:
                env = _require_context_env(ctx)
            kwargs["env"] = env
        if needs_ctx and "ctx" not in kwargs:
            kwargs["ctx"] = ctx
        return func(*args, **kwargs)

    cast("Any", wrapped).__vertebra_cli_wrapped__ = True
    return wrapped


def _store_command_app_path(ctx: click.Context, _param: click.Parameter, value: str | None) -> None:
    if value is not None:
        ctx.meta["_vertebra_cmd_app_path"] = value
        ctx.meta.pop("_vertebra_cmd_env_resolved", None)


def _store_command_app_dir(ctx: click.Context, _param: click.Parameter, value: Path | None) -> None:
    if value is not None:
        ctx.meta["_vertebra_cmd_app_dir"] = value
        ctx.meta.pop("_vertebra_cmd_env_resolved", None)


def _resolve_context_env(ctx: click.Context) -> VertebraEnv | None:
    has_cmd_override = (
        ctx.meta.get("_vertebra_cmd_app_path") is not None or ctx.meta.get("_vertebra_cmd_app_dir") is not None
    )
    if has_cmd_override and ctx.meta.get("_vertebra_cmd_env_resolved") is not ctx:
        return None
    for candidate_ctx in (ctx, ctx.find_root()):
        obj = candidate_ctx.obj
        if callable(obj):
            with contextlib.suppress(Exception):
                obj = obj()
                candidate_ctx.obj = obj
        if isinstance(obj, VertebraEnv):
            return obj
        if obj is not None and hasattr(obj, "app") and hasattr(obj, "app_path"):
            return VertebraEnv(
                app_path=str(getattr(obj, "app_path", "")),
                app=getattr(obj, "app", None),
                cwd=getattr(obj, "cwd", Path.cwd()),
                host=getattr(obj, "host", None),
                port=getattr(obj, "port", None),
                debug=bool(getattr(obj, "debug", False)),
                pdb=bool(getattr(obj, "pdb", False)),
                is_app_factory=bool(getattr(obj, "is_app_factory", False)),
            )
    return None


def _config_cli_error(message: str, *, hint: str | None = None) -> "CLIError":
    """Build a ``CLIError`` with ``EXIT_CONFIG_ERROR`` without eagerly importing ``vertebra.cli.errors``."""
    errors_mod = ensure_module("vertebra.cli.errors")
    return cast("CLIError", errors_mod.CLIError(message, hint=hint, exit_code=errors_mod.EXIT_CONFIG_ERROR))


def _app_load_cli_error(target: str | None, exc: Exception) -> "CLIError":
    """Build a consistent ``CLIError`` for application discovery or import failures."""
    return _config_cli_error(f"Failed to load application {target!r}: {exc}")


def _require_context_env(ctx: click.Context) -> VertebraEnv:
    root_ctx = ctx.find_root()
    cmd_app_path = cast("str | None", ctx.meta.get("_vertebra_cmd_app_path"))
    cmd_app_dir = cast("Path | None", ctx.meta.get("_vertebra_cmd_app_dir"))
    app_path = cmd_app_path or cast("str | None", root_ctx.params.get("app_path"))
    app_dir = cmd_app_dir or cast("Path | None", root_ctx.params.get("app_dir"))
    resolved = VertebraEnv.resolve_app_path(app_path, app_dir)
    errors_mod = ensure_module("vertebra.cli.errors")
    try:
        env = VertebraEnv.from_env(app_path, app_dir)
    except errors_mod.CLIError:
        raise
    except Exception as exc:
        raise _app_load_cli_error(app_path or resolved, exc) from exc
    if cmd_app_path is None and cmd_app_dir is None:
        root_ctx.obj = env
    else:
        ctx.meta["_vertebra_cmd_env_resolved"] = ctx
    ctx.obj = env
    return env


def _read_pyproject_app_path(project_dir: Path) -> str | None:
    pyproject_path = project_dir / "pyproject.toml"
    if not pyproject_path.is_file():
        return None
    tomllib_mod = ensure_module("tomllib")
    with contextlib.suppress(OSError, tomllib_mod.TOMLDecodeError):
        data = tomllib_mod.loads(pyproject_path.read_text(encoding="utf-8"))
        tool = data.get("tool")
        if isinstance(tool, dict):
            for section_key in ("vertebra", "vtb", "litestar", "flask"):
                sec = tool.get(section_key)
                if isinstance(sec, dict):
                    app_val = sec.get("app")
                    if isinstance(app_val, str) and app_val.strip():
                        return app_val.strip()
    return None


def _autodiscover_app_path(project_dir: Path) -> str | None:
    for rel_path in AUTODISCOVER_PATHS:
        candidate = project_dir / rel_path
        if not candidate.is_file():
            continue
        module_name = rel_path.split("/", 1)[0] if rel_path.endswith("/__init__.py") else candidate.stem
        source = candidate.read_text(encoding="utf-8", errors="ignore")
        top_level_names = _extract_top_level_names(source)
        for attr in _AUTODISCOVER_ATTRS:
            if attr in top_level_names:
                return f"{module_name}:{attr}"
    return None


def _extract_top_level_names(source: str) -> set[str]:
    """Return top-level assigned variable and function names declared in ``source``."""
    ast_mod = ensure_module("ast")
    try:
        tree = ast_mod.parse(source)
    except SyntaxError:
        fallback: set[str] = set()
        for line in source.splitlines():
            if not line or line[0].isspace():
                continue
            for attr in _AUTODISCOVER_ATTRS:
                if line.startswith((f"{attr} =", f"{attr}:", f"def {attr}(", f"async def {attr}(")):
                    fallback.add(attr)
        return fallback
    names: set[str] = set()
    for node in tree.body:
        if isinstance(node, (ast_mod.FunctionDef, ast_mod.AsyncFunctionDef)):
            names.add(node.name)
        elif isinstance(node, ast_mod.Assign):
            for target in node.targets:
                if isinstance(target, ast_mod.Name):
                    names.add(target.id)
        elif isinstance(node, ast_mod.AnnAssign) and isinstance(node.target, ast_mod.Name):
            names.add(node.target.id)
    return names


def _validate_cli_app_target_syntax(raw_target: str) -> None:
    """Validate optional ``:attr`` factory syntax without eagerly importing or executing the target module."""
    parts = _APP_SPLIT_RE.split(raw_target, maxsplit=1)
    if len(parts) < 2 or not parts[1].strip():
        return
    try:
        parse_factory_expression(parts[1].strip())
    except ValueError as exc:
        raise _config_cli_error(
            f"Unsupported application reference {parts[1].strip()!r} in {raw_target!r}: {exc}"
        ) from exc


def _collect_flask_cli_commands(app: Any) -> dict[str, click.Command]:
    """Collect custom ``app.cli.commands`` and registered ``Blueprint`` CLI commands from a Flask app."""
    commands: dict[str, click.Command] = {}
    cli_group = getattr(app, "cli", None)
    raw_commands = getattr(cli_group, "commands", None)
    if isinstance(raw_commands, Mapping):
        commands.update(
            {
                name: cmd
                for name, cmd in raw_commands.items()
                if isinstance(name, str) and isinstance(cmd, click.Command)
            }
        )

    blueprints = getattr(app, "blueprints", None)
    if isinstance(blueprints, Mapping):
        for bp_name, bp in blueprints.items():
            bp_cli = getattr(bp, "cli", None)
            if not isinstance(bp_cli, click.Command):
                continue
            cli_group_name = getattr(bp, "cli_group", None)
            if cli_group_name is None:
                bp_cmds = getattr(bp_cli, "commands", None)
                if isinstance(bp_cmds, Mapping):
                    for sub_name, sub_cmd in bp_cmds.items():
                        if (
                            isinstance(sub_name, str)
                            and isinstance(sub_cmd, click.Command)
                            and sub_name not in commands
                        ):
                            commands[sub_name] = sub_cmd
            else:
                group_name = (
                    cli_group_name if isinstance(cli_group_name, str) else getattr(bp_cli, "name", None) or str(bp_name)
                )
                if group_name not in commands:
                    commands[group_name] = bp_cli
    return commands


def _wrap_flask_command(cmd: click.Command, app: Any) -> click.Command:
    """Return a shallow copy of ``cmd`` whose ``invoke`` executes inside ``app.app_context()``."""
    wrapped = copy.copy(cmd)
    cmd_type = type(cmd)

    def _invoke_with_app_context(ctx: click.Context) -> Any:
        with app.app_context():
            return cmd_type.invoke(wrapped, ctx)

    object.__setattr__(wrapped, "invoke", _invoke_with_app_context)
    return wrapped


def ensure_cli_state_dict(ctx: click.Context) -> dict[str, Any]:
    """Normalize ``ctx.obj`` into a mutable dictionary while preserving any attached ``VertebraEnv``."""
    current = ctx.obj
    if isinstance(current, dict):
        return current
    state: dict[str, Any] = {}
    if current is not None:
        state["app"] = current
    ctx.obj = state
    return state


def resolve_env_from_context(ctx: click.Context) -> VertebraEnv | None:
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


def config_option_callback(ctx: click.Context, param: click.Parameter, value: str | None) -> str | None:
    """Store explicit ``--config`` or envvar overrides on the Click context dictionary."""
    if value is None or not value.strip():
        return None
    state = ensure_cli_state_dict(ctx)
    source = ctx.get_parameter_source(param.name or "config") if hasattr(ctx, "get_parameter_source") else None
    current_source = state.get("config_source")
    if source == ParameterSource.ENVIRONMENT and current_source == ParameterSource.COMMANDLINE:
        return value
    state["config_path"] = value
    state["config_source"] = source
    return value


def validate_config_option_callback(ctx: click.Context, _param: click.Parameter, value: bool) -> bool:
    """Store ``--validate-config`` on the Click context dictionary when enabled."""
    if value:
        state = ensure_cli_state_dict(ctx)
        state["validate_config"] = True
    return value


def find_app_plugin(app: Any, *, module_path: str, class_name: str, state_key: str) -> Any:
    """Return the registered plugin instance matching ``module_path.class_name`` from ``app`` or ``app.state``."""
    if app is None:
        return None
    plugin_cls = getattr(ensure_module(module_path), class_name)
    plugins = getattr(app, "plugins", None)
    if plugins is not None and hasattr(plugins, "get"):
        try:
            found = plugins.get(plugin_cls)
            if isinstance(found, plugin_cls):
                return found
        except KeyError:
            pass
    state = getattr(app, "state", None)
    if isinstance(state, Mapping):
        candidate = state.get(state_key)
        if isinstance(candidate, plugin_cls):
            return candidate
    return None


def __getattr__(name: str) -> Any:
    """Lazily resolve re-exported plugin and supervisor integration symbols."""
    target = _LAZY_EXPORTS.get(name)
    if target is not None:
        module_path, attr_name = target
        value = getattr(ensure_module(module_path), attr_name)
        globals()[name] = value
        return value
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)
