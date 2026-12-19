"""Pluggable CLI extension registry, VertebraEnv discovery, and CLIPluginProtocol support."""

import ast
import contextlib
import copy
import functools
import importlib.metadata
import importlib.util
import inspect
import logging
import os
import re
import sys
import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import click
import msgspec

from vertebra.cli.errors import EXIT_CONFIG_ERROR, CLIError
from vertebra.framework.app import Vertebra
from vertebra.framework.plugins import CLIPlugin, CLIPluginProtocol
from vertebra.server.realtime.sessions import collect_realtime_mounts, ingress_eligible_mounts
from vertebra.server.routing.compiled import _is_loaded_instance
from vertebra.utils.module_loader import (
    ensure_module,
    import_module,
    import_optional,
    parse_factory_expression,
    resolve_app,
)
from vertebra.utils.serializers import decode_json, encode_json
from vertebra.utils.type_guards import is_coroutine_callable

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Sequence

__all__ = (
    "AUTODISCOVER_PATHS",
    "CLIPlugin",
    "CLIPluginProtocol",
    "VertebraEnv",
    "VertebraExtensionGroup",
    "VertebraGroup",
    "app_options",
    "command_app_options_provided",
    "discover_entry_point_commands",
    "ensure_vertebra_integration",
    "enter_app_server_lifespan",
    "register_app_cli_plugins",
    "resolve_cli_app_dir",
    "resolve_cli_app_path",
    "resolve_command_env",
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
_DEFERRED_LAUNCH_COMMANDS: frozenset[str] = frozenset({"run", "dev"})
_INSTANCE_ATTRS: tuple[str, ...] = ("app", "application")
_FACTORY_ATTRS: tuple[str, ...] = ("create_app", "make_app")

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
            raise CLIError(
                "Could not resolve application import path.",
                hint=(
                    "Pass --app MODULE:ATTR, set VERTEBRA_APP, LITESTAR_APP, or FLASK_APP, "
                    "or configure [tool.vertebra] app in pyproject.toml."
                ),
                exit_code=EXIT_CONFIG_ERROR,
            )

        app, normalized_path, is_factory = _load_env_app(resolved_path, cwd)
        ensure_vertebra_integration(app, native=native)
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
        self._registered_plugin_ids: set[int] = set()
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
    """Root ``vtb`` Click group that lazily loads ``VertebraEnv`` and activates ``CLIPluginProtocol`` plugins."""

    def __init__(
        self,
        name: str | None = None,
        commands: "dict[str, click.Command] | Sequence[click.Command] | None" = None,
        **attrs: Any,
    ) -> None:
        """Initialize the root extension group."""
        super().__init__(name=name, commands=commands, **attrs)
        self._prepared: bool = False
        self._entry_points_loaded: bool = False
        self._app_load_error: Exception | None = None
        self._app_load_target: str | None = None

    def make_context(
        self,
        info_name: str | None,
        args: list[str],
        parent: click.Context | None = None,
        **extra: Any,
    ) -> click.Context:
        """Create the Click context and prepare entry-point and application CLI plugins."""
        ctx = super().make_context(info_name, args, parent, **extra)
        if self._should_defer_app_load(ctx):
            self._ensure_entry_points()
        else:
            self._prepare(ctx)
        return ctx

    def list_commands(self, ctx: click.Context) -> list[str]:
        """Prepare plugins and return all registered command names, including Flask ``app.cli`` commands."""
        self._prepare(ctx)
        names = set(super().list_commands(ctx))
        env = ctx.obj if isinstance(ctx.obj, VertebraEnv) else None
        if env is not None and _is_flask_app(env.app):
            names.update(_collect_flask_cli_commands(env.app).keys())
        return sorted(names)

    def get_command(self, ctx: click.Context, cmd_name: str) -> click.Command | None:
        """Prepare plugins and look up ``cmd_name``, falling back to Flask ``app.cli`` / ``Blueprint`` commands."""
        if cmd_name in _DEFERRED_LAUNCH_COMMANDS:
            self._ensure_entry_points()
            deferred = super().get_command(ctx, cmd_name)
            if deferred is not None:
                return deferred
        self._prepare(ctx)
        cmd = super().get_command(ctx, cmd_name)
        if cmd is not None:
            return cmd
        env = ctx.obj if isinstance(ctx.obj, VertebraEnv) else None
        if env is not None and _is_flask_app(env.app):
            flask_cmd = _collect_flask_cli_commands(env.app).get(cmd_name)
            if flask_cmd is not None:
                return _wrap_flask_command(flask_cmd, env.app)
        if self._app_load_error is not None:
            raise _app_load_cli_error(self._app_load_target, self._app_load_error) from self._app_load_error
        return None

    def format_help(self, ctx: click.Context, formatter: click.HelpFormatter) -> None:
        """Prepare plugins and format CLI help output."""
        self._prepare(ctx)
        super().format_help(ctx, formatter)

    def _ensure_entry_points(self) -> None:
        if not self._entry_points_loaded:
            self._entry_points_loaded = True
            discover_entry_point_commands(self)

    def _should_defer_app_load(self, ctx: click.Context) -> bool:
        return bool(ctx.args) and ctx.args[0] in _DEFERRED_LAUNCH_COMMANDS

    def _prepare(self, ctx: click.Context) -> None:
        self._ensure_entry_points()

        env: VertebraEnv | None = ctx.obj if isinstance(ctx.obj, VertebraEnv) else None
        if env is not None:
            self._prepared = True
            self._app_load_error = None
            self._app_load_target = None
            register_app_cli_plugins(self, env.app)
            return

        if ctx.meta.get("_vertebra_prepared"):
            return
        self._prepared = True
        ctx.meta["_vertebra_prepared"] = True
        self._app_load_error = None
        self._app_load_target = None

        app_path = cast("str | None", ctx.params.get("app_path"))
        app_dir = cast("Path | None", ctx.params.get("app_dir"))
        candidate_path = VertebraEnv.resolve_app_path(app_path, app_dir)
        if candidate_path is not None:
            try:
                env = VertebraEnv.from_env(candidate_path, app_dir)
                ctx.obj = env
            except Exception as exc:
                self._app_load_error = exc
                self._app_load_target = candidate_path
                logger.debug("Deferred application load error for %r: %s", candidate_path, exc, exc_info=True)

        if env is not None:
            register_app_cli_plugins(self, env.app)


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

    for ep in eps:
        try:
            loaded = ep.load()
            if isinstance(loaded, click.Command):
                cmd_name = loaded.name or ep.name
                if cmd_name not in cli_group.commands:
                    cli_group.add_command(loaded, name=cmd_name)
                    registered.append(cmd_name)
            elif isinstance(loaded, CLIPluginProtocol) or hasattr(loaded, "on_cli_init"):
                loaded.on_cli_init(cli_group)
                registered.append(ep.name)
            elif callable(loaded):
                result = loaded(cli_group)
                if isinstance(result, click.Command):
                    cmd_name = result.name or ep.name
                    if cmd_name not in cli_group.commands:
                        cli_group.add_command(result, name=cmd_name)
                registered.append(ep.name)
        except Exception as exc:
            logger.warning("Failed to load CLI entry-point plugin %r from group %r: %s", ep.name, group, exc)
            logger.debug("Entry-point plugin %r load traceback", ep.name, exc_info=True)
    return registered


def register_app_cli_plugins(cli_group: click.Group, app: Any) -> list[str]:
    """Invoke ``on_cli_init(cli_group)`` on any plugin attached to a Vertebra or host-framework application."""
    activated: list[str] = []
    if app is None:
        return activated

    seen_ids: set[int]
    if isinstance(cli_group, VertebraGroup):
        seen_ids = cli_group._registered_plugin_ids
    elif hasattr(cli_group, "__dict__"):
        seen_ids = cli_group.__dict__.setdefault("_registered_plugin_ids", set())
    else:
        seen_ids = set()

    for plugin in _collect_app_plugins(app):
        plugin_id = id(plugin)
        if plugin_id in seen_ids:
            continue
        handled = _register_builtin_app_cli_plugin(cli_group, plugin)
        hook = getattr(plugin, "on_cli_init", None)
        if callable(hook):
            seen_ids.add(plugin_id)
            hook(cli_group)
            activated.append(type(plugin).__name__)
        elif handled:
            seen_ids.add(plugin_id)
            activated.append(type(plugin).__name__)
    return activated


def _register_builtin_app_cli_plugin(cli_group: click.Group, plugin: Any) -> bool:
    """Mount built-in CLI command groups for recognized application plugins."""
    for ep_name, plugin_mod, plugin_cls_name, cli_mod, cli_attr in _APP_CLI_PLUGIN_SPECS:
        if not _is_loaded_instance(plugin, plugin_mod, plugin_cls_name):
            continue
        registrar = _resolve_cli_plugin_entry_point(ep_name)
        if registrar is None:
            registrar = getattr(ensure_module(cli_mod), cli_attr)
        registrar(cli_group)
        return True
    return False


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


def ensure_vertebra_integration(app: Any, *, native: bool = True) -> Any:
    """Automatically attach and finalize ``VertebraPlugin`` on supported host-framework applications."""
    if app is None:
        return None

    if isinstance(app, Vertebra):
        for _prefix, mounted_app, _protocol in app.mounts:
            if isinstance(mounted_app, str):
                continue
            ensure_vertebra_integration(mounted_app, native=native)
        return app

    cls_name = type(app).__name__
    mod_name = getattr(type(app), "__module__", "") or ""

    if cls_name == "Litestar" or mod_name.startswith("litestar"):
        _ensure_litestar_integration(app, native=native)
    elif (
        cls_name == "FastAPI"
        or mod_name.startswith("fastapi")
        or (hasattr(app, "dependency_overrides") and hasattr(app, "routes") and hasattr(app, "router"))
    ):
        _ensure_fastapi_integration(app, native=native)
    elif (
        cls_name == "Starlette"
        or mod_name.startswith("starlette")
        or (hasattr(app, "user_middleware") and hasattr(app, "routes") and hasattr(app, "state"))
    ):
        _ensure_starlette_integration(app, native=native)
    elif _is_django_app(app, cls_name, mod_name):
        _ensure_django_integration(app, native=native)
    elif not _is_quart_app(app, cls_name, mod_name) and (
        cls_name == "Flask"
        or mod_name == "flask"
        or mod_name.startswith("flask.")
        or (hasattr(app, "url_map") and hasattr(app, "view_functions"))
    ):
        _ensure_flask_integration(app, native=native)

    return app


@contextlib.contextmanager
def enter_app_server_lifespan(
    app_or_path: Any,
    *,
    app_path: str | None = None,
    app_dir: Path | None = None,
    native: bool = True,
    on_app_resolved: "Callable[[Any], None] | None" = None,
) -> "Generator[str | None]":
    """Enter registered ``server_lifespan`` context managers and yield ``VERTEBRA_OFFLOAD_CONFIG`` JSON.

    ``on_app_resolved`` receives the resolved application once its framework lifespans are entered,
    immediately before the offload JSON is yielded.
    """
    resolved_app: Any = None
    resolved_path: str | None = app_path
    if isinstance(app_or_path, str):
        base_dir = (app_dir or Path.cwd()).resolve()
        base_dir_str = str(base_dir)
        if base_dir_str not in sys.path:
            sys.path.insert(0, base_dir_str)
        resolved_app, resolved_path, _ = _load_env_app(app_or_path, base_dir)
    else:
        resolved_app = app_or_path

    if resolved_app is None:
        yield os.environ.get("VERTEBRA_OFFLOAD_CONFIG")
        return

    ensure_vertebra_integration(resolved_app, native=native)

    with contextlib.ExitStack() as stack:
        _enter_framework_lifespans(stack, resolved_app, app_path=resolved_path)
        offload_json = _extract_offload_config_json(resolved_app) or os.environ.get("VERTEBRA_OFFLOAD_CONFIG")
        if isinstance(resolved_app, Vertebra):
            offload_json = _attach_frontend_policy(resolved_app, offload_json)
            offload_json = _attach_realtime_mounts(resolved_app, offload_json)
        prev_offload = os.environ.get("VERTEBRA_OFFLOAD_CONFIG")
        if isinstance(offload_json, str) and offload_json:
            os.environ["VERTEBRA_OFFLOAD_CONFIG"] = offload_json
        try:
            if on_app_resolved is not None:
                on_app_resolved(resolved_app)
            yield offload_json if isinstance(offload_json, str) and offload_json else None
        finally:
            if prev_offload is None:
                os.environ.pop("VERTEBRA_OFFLOAD_CONFIG", None)
            else:
                os.environ["VERTEBRA_OFFLOAD_CONFIG"] = prev_offload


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

    raise CLIError(
        "Missing application import path.",
        hint=(
            "Pass APP (e.g. 'vtb run myapp:app'), '--app MODULE:ATTR', set VERTEBRA_APP, LITESTAR_APP, or FLASK_APP, "
            "or configure [tool.vertebra] app in pyproject.toml."
        ),
        exit_code=EXIT_CONFIG_ERROR,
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


def _app_load_cli_error(target: str | None, exc: Exception) -> CLIError:
    """Build a consistent ``CLIError`` for application discovery or import failures."""
    return CLIError(
        f"Failed to load application {target!r}: {exc}",
        exit_code=EXIT_CONFIG_ERROR,
    )


def _require_context_env(ctx: click.Context) -> VertebraEnv:
    root_ctx = ctx.find_root()
    cmd_app_path = cast("str | None", ctx.meta.get("_vertebra_cmd_app_path"))
    cmd_app_dir = cast("Path | None", ctx.meta.get("_vertebra_cmd_app_dir"))
    app_path = cmd_app_path or cast("str | None", root_ctx.params.get("app_path"))
    app_dir = cmd_app_dir or cast("Path | None", root_ctx.params.get("app_dir"))
    resolved = VertebraEnv.resolve_app_path(app_path, app_dir)
    try:
        env = VertebraEnv.from_env(app_path, app_dir)
    except CLIError:
        raise
    except Exception as exc:
        raise _app_load_cli_error(app_path or resolved, exc) from exc
    if cmd_app_path is None and cmd_app_dir is None:
        root_ctx.obj = env
    else:
        ctx.meta["_vertebra_cmd_env_resolved"] = ctx
    ctx.obj = env
    return env


def _collect_app_plugins(app: Any) -> list[Any]:
    collected: list[Any] = []
    plugins_attr = getattr(app, "plugins", None)
    if plugins_attr is not None:
        cli_plugins = getattr(plugins_attr, "cli", None)
        if cli_plugins is not None:
            collected.extend(cli_plugins)
        else:
            raw = getattr(plugins_attr, "plugins", plugins_attr)
            if isinstance(raw, (list, tuple, set, frozenset)):
                collected.extend(raw)

    state = getattr(app, "state", None)
    state_plugin = _get_state_attr(state, "vertebra_plugin")
    if state_plugin is not None and state_plugin not in collected:
        collected.append(state_plugin)

    mounts = getattr(app, "mounts", None)
    if isinstance(mounts, (list, tuple)):
        for entry in mounts:
            if isinstance(entry, tuple) and len(entry) >= 2 and not isinstance(entry[1], str):
                collected.extend(_collect_app_plugins(entry[1]))

    return collected


def _ensure_litestar_integration(app: Any, *, native: bool) -> None:
    plugin_mod = import_optional("vertebra.extensions.litestar.plugin")
    if plugin_mod is None:
        return
    plugin_cls = plugin_mod.VertebraPlugin

    state = getattr(app, "state", None)
    plugin = _get_state_attr(state, "vertebra_plugin")
    if not isinstance(plugin, plugin_cls):
        for candidate in _collect_app_plugins(app):
            if isinstance(candidate, plugin_cls):
                plugin = candidate
                break
    if not isinstance(plugin, plugin_cls) and native:
        plugin = plugin_cls()
        if state is not None:
            _set_state_attr(state, "vertebra_config", plugin.config)
            _set_state_attr(state, "vertebra_plugin", plugin)
    if isinstance(plugin, plugin_cls) and native:
        plugin.ensure_finalized(app)


def _ensure_fastapi_integration(app: Any, *, native: bool) -> None:
    plugin_mod = import_optional("vertebra.extensions.fastapi.plugin")
    if plugin_mod is None:
        return
    plugin_cls = plugin_mod.VertebraPlugin

    state = getattr(app, "state", None)
    plugin = _get_state_attr(state, "vertebra_plugin")
    if not isinstance(plugin, plugin_cls) and native:
        plugin = plugin_cls(app)
    elif isinstance(plugin, plugin_cls) and native:
        plugin.ensure_finalized(app)


def _ensure_starlette_integration(app: Any, *, native: bool) -> None:
    plugin_mod = import_optional("vertebra.extensions.starlette.plugin")
    if plugin_mod is None:
        return
    plugin_cls = plugin_mod.VertebraPlugin

    state = getattr(app, "state", None)
    plugin = _get_state_attr(state, "vertebra_plugin")
    if not isinstance(plugin, plugin_cls) and native:
        plugin = plugin_cls(app)
    elif isinstance(plugin, plugin_cls) and native:
        plugin.ensure_finalized(app)


def _is_quart_app(app: Any, cls_name: str, mod_name: str) -> bool:
    """Return True when ``app`` is a Quart ASGI application rather than a Flask WSGI app."""
    if cls_name == "Quart" or mod_name == "quart" or mod_name.startswith("quart."):
        return True
    if _is_loaded_instance(app, "quart", "Quart"):
        return True
    return bool(
        hasattr(app, "url_map")
        and hasattr(app, "view_functions")
        and (is_coroutine_callable(app) or is_coroutine_callable(getattr(app, "asgi_app", None)))
    )


def _is_django_app(app: Any, cls_name: str, mod_name: str) -> bool:
    """Return True when ``app`` is a Django WSGIHandler, ASGIHandler, or Vertebra-wrapped Django handler."""
    if getattr(app, "__vertebra_django_plugin__", None) is not None:
        return True
    if cls_name in {"WSGIHandler", "ASGIHandler"} and (not mod_name or mod_name.startswith("django.")):
        return True
    if mod_name.startswith("django.core.handlers."):
        return True
    return _is_loaded_instance(app, "django.core.handlers.wsgi", "WSGIHandler") or _is_loaded_instance(
        app, "django.core.handlers.asgi", "ASGIHandler"
    )


def _ensure_django_integration(app: Any, *, native: bool) -> None:
    """Attach or reuse a Django ``VertebraPlugin`` so middleware offloads export for ``vtb run``."""
    config_mod = import_optional("vertebra.extensions.django.config")
    plugin_mod = import_optional("vertebra.extensions.django.plugin")
    if config_mod is None or plugin_mod is None:
        return
    config_cls = config_mod.VertebraConfig
    plugin_cls = plugin_mod.VertebraPlugin

    plugin = getattr(app, "__vertebra_django_plugin__", None)
    if not isinstance(plugin, plugin_cls):
        django_apps_mod = sys.modules.get("django.apps")
        apps_registry = getattr(django_apps_mod, "apps", None) if django_apps_mod is not None else None
        if apps_registry is not None and getattr(apps_registry, "ready", False):
            with contextlib.suppress(LookupError, Exception):
                app_cfg = apps_registry.get_app_config("vertebra_django")
                candidate = getattr(app_cfg, "plugin", None)
                if isinstance(candidate, plugin_cls):
                    plugin = candidate

    django_conf_mod = sys.modules.get("django.conf")
    django_settings = getattr(django_conf_mod, "settings", None) if django_conf_mod is not None else None
    settings_configured = django_settings is not None and bool(getattr(django_settings, "configured", False))

    if not isinstance(plugin, plugin_cls) and settings_configured:
        candidate = getattr(django_settings, "_vertebra_plugin", None)
        if isinstance(candidate, plugin_cls):
            plugin = candidate

    if not isinstance(plugin, plugin_cls) and native and settings_configured:
        raw_cfg = getattr(django_settings, "VERTEBRA", None)
        cfg: Any
        if raw_cfg is not None and isinstance(raw_cfg, config_cls):
            cfg = raw_cfg
        elif raw_cfg is not None:
            cfg = config_cls(**dict(raw_cfg))
        else:
            cfg = config_cls()
        root_urlconf = getattr(django_settings, "ROOT_URLCONF", None)
        if cfg.root_urlconf is None and isinstance(root_urlconf, str) and root_urlconf:
            cfg = msgspec.structs.replace(cfg, root_urlconf=root_urlconf)
        plugin = plugin_cls(settings=django_settings, config=cfg)

    if isinstance(plugin, plugin_cls):
        with contextlib.suppress(AttributeError, TypeError):
            app.__vertebra_django_plugin__ = plugin


def _ensure_flask_integration(app: Any, *, native: bool) -> None:
    flask_ext = import_optional("vertebra.extensions.flask")
    if flask_ext is None:
        return
    if native:
        ensure_fn = getattr(flask_ext, "ensure_vertebra_integration", None)
        if callable(ensure_fn):
            ensure_fn(app)
            return
    plugin_cls = getattr(flask_ext, "VertebraPlugin", None)
    state_cls = getattr(flask_ext, "FlaskPluginState", None)
    extensions = getattr(app, "extensions", None)
    existing_state = extensions.get("vertebra") if isinstance(extensions, Mapping) else None
    existing_plugin = getattr(app, "vertebra", None)
    already_attached = (
        (isinstance(state_cls, type) and isinstance(existing_state, state_cls))
        or (isinstance(plugin_cls, type) and isinstance(existing_state, plugin_cls))
        or (isinstance(plugin_cls, type) and isinstance(existing_plugin, plugin_cls))
    )
    if not already_attached and native and isinstance(plugin_cls, type):
        plugin_cls(app)


def _enter_framework_lifespans(
    stack: contextlib.ExitStack,
    app: Any,
    *,
    app_path: str | None = None,
) -> None:
    if isinstance(app, Vertebra):
        stack.enter_context(app.lifespan())
        for _prefix, mounted_app, _protocol in app.mounts:
            if isinstance(mounted_app, str):
                continue
            _enter_framework_lifespans(stack, mounted_app, app_path=app_path)
        return

    cls_name = type(app).__name__
    mod_name = getattr(type(app), "__module__", "") or ""
    if cls_name == "Litestar" or mod_name.startswith("litestar"):
        plugin_mod = import_optional("vertebra.extensions.litestar.plugin")
        if plugin_mod is not None:
            stack.enter_context(plugin_mod.enter_litestar_server_lifespan(app, app_path=app_path))
        return
    if cls_name == "FastAPI" or mod_name.startswith("fastapi"):
        plugin_mod = import_optional("vertebra.extensions.fastapi.plugin")
        if plugin_mod is not None:
            stack.enter_context(plugin_mod.enter_fastapi_server_lifespan(app))
        return
    if cls_name == "Starlette" or mod_name.startswith("starlette"):
        plugin_mod = import_optional("vertebra.extensions.starlette.plugin")
        if plugin_mod is not None:
            stack.enter_context(plugin_mod.enter_starlette_server_lifespan(app))
        return

    lifespan_fn = getattr(app, "lifespan", None)
    if callable(lifespan_fn):
        with contextlib.suppress(TypeError):
            cm = lifespan_fn()
            if hasattr(cm, "__enter__"):
                stack.enter_context(cast("contextlib.AbstractContextManager[Any]", cm))


def _attach_frontend_policy(app: Vertebra, raw: str | None) -> str | None:
    policy = app.cross_origin_isolation
    key = "cross_origin_isolation"
    if policy.mode == "off" and (raw is None or key not in raw):
        return raw
    config = decode_json(raw) if raw else {}
    if not isinstance(config, dict):
        msg = "Vertebra offload configuration must be a JSON object"
        raise ValueError(msg)
    if policy.mode == "off":
        config.pop(key, None)
    else:
        config[key] = policy
    return encode_json(config)


def _attach_realtime_mounts(app: Vertebra, raw: str | None) -> str | None:
    """Add one ``realtime_mounts`` entry per mounted ``LiveStateTicketMount`` to the offload JSON.

    A mount at the root prefix ``/`` gets no entry and keeps serving its tickets and sockets over ASGI.

    Raises:
        ValueError: When the offload configuration is not a JSON object or two mounts share a prefix.
    """
    collected = collect_realtime_mounts(app.mounts)
    found = ingress_eligible_mounts(collected)
    if len(found) < len(collected):
        logger.info(
            "LiveState mount at the root prefix '/' is served over ASGI, not the Vertebra ingress, "
            "because the ingress routes realtime sockets by a non-root path prefix"
        )
    if not found:
        return raw
    prefixes = [prefix for prefix, _mount in found]
    duplicate = next((prefix for prefix in prefixes if prefixes.count(prefix) > 1), None)
    if duplicate is not None:
        msg = f"Two LiveState mounts use the prefix {duplicate}"
        raise ValueError(msg)
    config = decode_json(raw) if raw else {}
    if not isinstance(config, dict):
        msg = "Vertebra offload configuration must be a JSON object"
        raise ValueError(msg)
    config["realtime_mounts"] = [mount.ingress_config(prefix) for prefix, mount in found]
    return encode_json(config)


def _extract_offload_config_json(app: Any) -> str | None:
    if isinstance(app, Vertebra):
        native_offload = app._vertebra_offload_config_json
        if isinstance(native_offload, str) and native_offload:
            return native_offload
        for _prefix, mounted_app, _protocol in app.mounts:
            if isinstance(mounted_app, str):
                continue
            nested = _extract_offload_config_json(mounted_app)
            if nested:
                return nested
        return None

    state = getattr(app, "state", None)
    offload_json = _get_state_attr(state, "vertebra_offload_config_json")
    if isinstance(offload_json, str) and offload_json:
        return offload_json

    extensions = getattr(app, "extensions", None)
    flask_plugin = extensions.get("vertebra") if isinstance(extensions, dict) else getattr(app, "vertebra", None)
    if flask_plugin is not None:
        bundle = getattr(flask_plugin, "offload_bundle", None)
        to_json_fn = getattr(bundle, "to_server_config_json", None)
        if callable(to_json_fn):
            rendered = to_json_fn()
            if isinstance(rendered, str) and rendered:
                return rendered

    django_plugin = getattr(app, "__vertebra_django_plugin__", None)
    if django_plugin is not None:
        bundle = getattr(django_plugin, "offload_bundle", None)
        to_json_fn = getattr(bundle, "to_server_config_json", None)
        if callable(to_json_fn):
            rendered = to_json_fn()
            if isinstance(rendered, str) and rendered:
                return rendered

    direct_offload = getattr(app, "__vertebra_offload_config_json__", None)
    if isinstance(direct_offload, str) and direct_offload:
        return direct_offload

    cls_name = type(app).__name__
    mod_name = getattr(type(app), "__module__", "") or ""
    if _is_django_app(app, cls_name, mod_name):
        django_conf_mod = sys.modules.get("django.conf")
        django_settings = getattr(django_conf_mod, "settings", None) if django_conf_mod is not None else None
        if django_settings is not None and getattr(django_settings, "configured", False):
            settings_offload = getattr(django_settings, "_vertebra_offload_config_json", None)
            if isinstance(settings_offload, str) and settings_offload:
                return settings_offload
        django_apps_mod = sys.modules.get("django.apps")
        apps_registry = getattr(django_apps_mod, "apps", None) if django_apps_mod is not None else None
        if apps_registry is not None and getattr(apps_registry, "ready", False):
            with contextlib.suppress(LookupError, Exception):
                app_cfg = apps_registry.get_app_config("vertebra_django")
                cfg_plugin = getattr(app_cfg, "plugin", None)
                bundle = getattr(cfg_plugin, "offload_bundle", None)
                to_json_fn = getattr(bundle, "to_server_config_json", None)
                if callable(to_json_fn):
                    rendered = to_json_fn()
                    if isinstance(rendered, str) and rendered:
                        return rendered

    return None


def _get_state_attr(state: Any, key: str) -> Any:
    if state is None:
        return None
    if isinstance(state, dict):
        return state.get(key)
    if hasattr(state, "get"):
        with contextlib.suppress(Exception):
            val = state.get(key)
            if val is not None:
                return val
    return getattr(state, key, None)


def _set_state_attr(state: Any, key: str, value: Any) -> None:
    if isinstance(state, dict):
        state[key] = value
        return
    try:
        setattr(state, key, value)
    except (AttributeError, TypeError):
        if hasattr(state, "__setitem__"):
            state[key] = value


def _read_pyproject_app_path(project_dir: Path) -> str | None:
    pyproject_path = project_dir / "pyproject.toml"
    if not pyproject_path.is_file():
        return None
    with contextlib.suppress(OSError, tomllib.TOMLDecodeError):
        data = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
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
    try:
        tree = ast.parse(source)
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
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            names.add(node.name)
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    names.add(target.id)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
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
        raise CLIError(
            f"Unsupported application reference {parts[1].strip()!r} in {raw_target!r}: {exc}",
            exit_code=EXIT_CONFIG_ERROR,
        ) from exc


def _is_flask_app(candidate: Any) -> bool:
    """Return True when ``candidate`` is a Flask WSGI application rather than a Quart ASGI app."""
    if candidate is None or isinstance(candidate, type):
        return False
    cls_name = type(candidate).__name__
    mod_name = getattr(type(candidate), "__module__", "") or ""
    if _is_quart_app(candidate, cls_name, mod_name):
        return False
    return bool(
        cls_name == "Flask"
        or mod_name == "flask"
        or mod_name.startswith("flask.")
        or (hasattr(candidate, "url_map") and hasattr(candidate, "view_functions"))
    )


def _load_module_from_file(file_path: Path) -> Any:
    """Load a Python module from ``file_path``, restoring ``sys.modules`` cleanly on execution failure."""
    resolved_file = file_path.resolve()
    flask_cli_mod = import_optional("flask.cli")
    prepare_import = getattr(flask_cli_mod, "prepare_import", None)
    module_name = str(prepare_import(str(resolved_file))) if callable(prepare_import) else resolved_file.stem
    existing = sys.modules.get(module_name)
    if existing is not None:
        existing_file = getattr(existing, "__file__", None)
        if existing_file is not None and Path(existing_file).resolve() == resolved_file:
            return existing
        spec = importlib.util.spec_from_file_location(module_name, str(resolved_file))
        if spec is None or spec.loader is None:
            raise CLIError(
                f"Could not load application module from {resolved_file}.",
                exit_code=EXIT_CONFIG_ERROR,
            )
        module = importlib.util.module_from_spec(spec)
        had_prev = module_name in sys.modules
        prev_mod = sys.modules.get(module_name)
        sys.modules[module_name] = module
        try:
            spec.loader.exec_module(module)
        except BaseException:
            if had_prev:
                sys.modules[module_name] = cast("Any", prev_mod)
            else:
                sys.modules.pop(module_name, None)
            raise
        return module
    return import_module(module_name)


def _invoke_callable_factory(
    factory: "Callable[..., Any]",
    *,
    args: tuple[Any, ...] = (),
    kwargs: dict[str, Any] | None = None,
    target_label: str,
) -> Any:
    """Invoke a factory supporting zero-arg, defaulted, explicit-literal, and Flask ``ScriptInfo`` signatures."""
    call_kwargs = kwargs or {}
    if args or call_kwargs:
        return factory(*args, **call_kwargs)
    try:
        return factory()
    except TypeError as zero_arg_exc:
        try:
            sig = inspect.signature(factory)
        except (TypeError, ValueError):
            sig = None
        if sig is not None:
            required = [
                param
                for param in sig.parameters.values()
                if param.default is inspect.Parameter.empty
                and param.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
            ]
            if len(required) == 1 and required[0].name in {"info", "script_info"}:
                flask_cli = import_optional("flask.cli")
                script_info_cls = getattr(flask_cli, "ScriptInfo", None)
                if callable(script_info_cls):
                    return factory(script_info_cls(app_import_path=target_label))
        raise CLIError(
            f"Failed to invoke application factory {target_label!r}: {zero_arg_exc}",
            hint=f"Pass explicit arguments such as {target_label}(...) if the factory requires parameters.",
            exit_code=EXIT_CONFIG_ERROR,
        ) from zero_arg_exc


def _is_callable_defaulted_factory(target: Any) -> bool:
    """Return True when ``target`` is a synchronous function/method whose parameters all have defaults or take ScriptInfo."""
    if not (inspect.isfunction(target) or inspect.ismethod(target)):
        return False
    unwrapped = inspect.unwrap(target)
    if (
        inspect.iscoroutinefunction(target)
        or inspect.iscoroutinefunction(unwrapped)
        or inspect.isgeneratorfunction(unwrapped)
        or inspect.isasyncgenfunction(unwrapped)
    ):
        return False
    try:
        sig = inspect.signature(target)
    except (TypeError, ValueError):
        return False
    required = [
        param
        for param in sig.parameters.values()
        if param.default is inspect.Parameter.empty
        and param.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    ]
    if not required:
        return True
    return len(required) == 1 and required[0].name in {"info", "script_info"}


def _resolve_from_loaded_module(module: Any, attr_expr: str | None, *, raw_target: str) -> tuple[Any, str, bool]:
    """Resolve an application instance or factory from an already-loaded module."""
    mod_name = str(getattr(module, "__name__", raw_target))
    if attr_expr is None:
        for attr_name in _INSTANCE_ATTRS:
            candidate = getattr(module, attr_name, None)
            if candidate is not None and not isinstance(candidate, type) and not inspect.isfunction(candidate):
                return candidate, f"{mod_name}:{attr_name}", False
        flask_matches = [
            (key, val) for key, val in vars(module).items() if not key.startswith("_") and _is_flask_app(val)
        ]
        if len(flask_matches) == 1:
            attr_name, app_obj = flask_matches[0]
            return app_obj, f"{mod_name}:{attr_name}", False
        if len(flask_matches) > 1:
            raise CLIError(
                f"Detected multiple Flask applications in module {mod_name!r}.",
                hint=f"Specify the attribute explicitly using '{mod_name}:NAME'.",
                exit_code=EXIT_CONFIG_ERROR,
            )
        for attr_name in _FACTORY_ATTRS:
            factory = getattr(module, attr_name, None)
            if callable(factory) and not isinstance(factory, type):
                label = f"{mod_name}:{attr_name}"
                return _invoke_callable_factory(factory, target_label=label), label, True
        raise CLIError(
            f"Failed to find an application or factory in module {mod_name!r}.",
            hint=f"Specify '{mod_name}:app' or '{mod_name}:create_app'.",
            exit_code=EXIT_CONFIG_ERROR,
        )

    attr_name, explicit_call, call_args, call_kwargs = parse_factory_expression(attr_expr)
    if not hasattr(module, attr_name):
        msg = f"module {mod_name!r} has no attribute {attr_name!r}"
        raise AttributeError(msg)
    target = getattr(module, attr_name)
    resolved_label = f"{mod_name}:{attr_expr}"
    if explicit_call:
        if not callable(target):
            raise CLIError(
                f"Application factory target is not callable: {resolved_label!r}",
                exit_code=EXIT_CONFIG_ERROR,
            )
        return (
            _invoke_callable_factory(target, args=call_args, kwargs=call_kwargs, target_label=resolved_label),
            resolved_label,
            True,
        )
    if _is_callable_defaulted_factory(target):
        return _invoke_callable_factory(target, target_label=resolved_label), resolved_label, True
    return target, resolved_label, False


def _load_env_app(raw_target: str, base_dir: Path) -> tuple[Any, str, bool]:
    """Load an application from a dotted import target, bare module name, or ``.py`` file path."""
    parts = _APP_SPLIT_RE.split(raw_target, maxsplit=1)
    module_target = parts[0].strip()
    attr_expr = parts[1].strip() if len(parts) > 1 and parts[1].strip() else None

    candidate_file = Path(module_target)
    if not candidate_file.is_absolute():
        candidate_file = base_dir / candidate_file
    is_file_target = (module_target.endswith(".py") or "/" in module_target or "\\" in module_target) and (
        candidate_file.is_file()
    )
    if is_file_target:
        module = _load_module_from_file(candidate_file)
        return _resolve_from_loaded_module(module, attr_expr, raw_target=raw_target)

    if attr_expr is None:
        if (
            (base_dir / f"{module_target}.py").is_file()
            and "." not in module_target
            and module_target not in sys.modules
        ):
            module = _load_module_from_file(base_dir / f"{module_target}.py")
        else:
            module = import_module(module_target)
        return _resolve_from_loaded_module(module, None, raw_target=raw_target)

    local_py = base_dir / f"{module_target}.py"
    if "." not in module_target and local_py.is_file():
        existing = sys.modules.get(module_target)
        existing_file = getattr(existing, "__file__", None) if existing is not None else None
        if existing is None or (existing_file is not None and Path(existing_file).resolve() != local_py.resolve()):
            module = _load_module_from_file(local_py)
            return _resolve_from_loaded_module(module, attr_expr, raw_target=raw_target)

    app, is_factory = resolve_app(raw_target)
    if not is_factory and _is_callable_defaulted_factory(app):
        app = _invoke_callable_factory(app, target_label=raw_target)
        is_factory = True
    return app, raw_target, is_factory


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
